package api

import (
	"context"
	"errors"

	hookrelayv1 "github.com/AzizGharbi07/hookrelay/gen/proto/hookrelay/v1"
	"github.com/AzizGharbi07/hookrelay/internal/circuitbreaker"
	"github.com/AzizGharbi07/hookrelay/internal/signing"
	"github.com/AzizGharbi07/hookrelay/internal/storage"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// GRPCServer implements hookrelayv1.WebhookServiceServer on top of Service.
type GRPCServer struct {
	hookrelayv1.UnimplementedWebhookServiceServer
	svc *Service
}

// NewGRPCServer constructs a configured *grpc.Server with OTel tracing, bearer auth, health, and reflection.
func NewGRPCServer(svc *Service) *grpc.Server {
	srv := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.UnaryInterceptor(authUnaryInterceptor(svc)),
	)
	hookrelayv1.RegisterWebhookServiceServer(srv, &GRPCServer{svc: svc})

	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, hs)

	reflection.Register(srv)
	return srv
}

func authUnaryInterceptor(svc *Service) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod == "/grpc.health.v1.Health/Check" ||
			info.FullMethod == "/grpc.health.v1.Health/Watch" ||
			info.FullMethod == "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo" ||
			info.FullMethod == "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo" {
			return handler(ctx, req)
		}

		var rawKey string
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if vals := md.Get("authorization"); len(vals) > 0 {
				rawKey = extractBearer(vals[0])
			}
		}
		tenant, _, err := svc.Authenticate(ctx, rawKey)
		if err != nil {
			return nil, mapGRPCError(err)
		}
		return handler(context.WithValue(ctx, tenantCtxKey, tenant), req)
	}
}

func (g *GRPCServer) CreateEndpoint(ctx context.Context, req *hookrelayv1.CreateEndpointRequest) (*hookrelayv1.CreateEndpointResponse, error) {
	ep, keyOnce, err := g.svc.CreateEndpoint(ctx, tenantFromCtx(ctx), req.GetUrl(), int(req.GetMaxRetries()), int(req.GetTimeoutMs()))
	if err != nil {
		return nil, mapGRPCError(err)
	}
	return &hookrelayv1.CreateEndpointResponse{
		Endpoint:       toProtoEndpoint(ep),
		SigningKeyOnce: keyOnce,
	}, nil
}

func (g *GRPCServer) GetEndpoint(ctx context.Context, req *hookrelayv1.GetEndpointRequest) (*hookrelayv1.GetEndpointResponse, error) {
	ep, err := g.svc.GetEndpoint(ctx, tenantFromCtx(ctx), req.GetId())
	if err != nil {
		return nil, mapGRPCError(err)
	}
	return &hookrelayv1.GetEndpointResponse{Endpoint: toProtoEndpoint(ep)}, nil
}

func (g *GRPCServer) ListEndpoints(ctx context.Context, req *hookrelayv1.ListEndpointsRequest) (*hookrelayv1.ListEndpointsResponse, error) {
	eps, err := g.svc.ListEndpoints(ctx, tenantFromCtx(ctx), int(req.GetLimit()), int(req.GetOffset()))
	if err != nil {
		return nil, mapGRPCError(err)
	}
	out := make([]*hookrelayv1.Endpoint, 0, len(eps))
	for _, ep := range eps {
		out = append(out, toProtoEndpoint(ep))
	}
	return &hookrelayv1.ListEndpointsResponse{Endpoints: out}, nil
}

func (g *GRPCServer) RotateEndpointSecret(ctx context.Context, req *hookrelayv1.RotateEndpointSecretRequest) (*hookrelayv1.RotateEndpointSecretResponse, error) {
	ep, keyOnce, err := g.svc.RotateEndpointSecret(ctx, tenantFromCtx(ctx), req.GetId())
	if err != nil {
		return nil, mapGRPCError(err)
	}
	var rotatedAt *timestamppb.Timestamp
	if ep.SecretRotatedAt != nil {
		rotatedAt = timestamppb.New(*ep.SecretRotatedAt)
	}
	return &hookrelayv1.RotateEndpointSecretResponse{
		Endpoint:       toProtoEndpoint(ep),
		SigningKeyOnce: keyOnce,
		RotatedAt:      rotatedAt,
	}, nil
}

func (g *GRPCServer) PublishEvent(ctx context.Context, req *hookrelayv1.PublishEventRequest) (*hookrelayv1.PublishEventResponse, error) {
	ev, dedup, err := g.svc.PublishEvent(ctx, tenantFromCtx(ctx), req.GetEndpointId(), req.GetEventType(), req.GetIdempotencyKey(), req.GetPayloadJson())
	if err != nil {
		return nil, mapGRPCError(err)
	}
	return &hookrelayv1.PublishEventResponse{
		Event:        toProtoEvent(ev),
		Deduplicated: dedup,
	}, nil
}

func (g *GRPCServer) GetDelivery(ctx context.Context, req *hookrelayv1.GetDeliveryRequest) (*hookrelayv1.GetDeliveryResponse, error) {
	ev, atts, err := g.svc.GetDelivery(ctx, tenantFromCtx(ctx), req.GetId())
	if err != nil {
		return nil, mapGRPCError(err)
	}
	outAtts := make([]*hookrelayv1.DeliveryAttempt, 0, len(atts))
	for _, a := range atts {
		outAtts = append(outAtts, &hookrelayv1.DeliveryAttempt{
			Id:              a.ID,
			EventId:         a.EventID.String(),
			AttemptNumber:   int32(a.AttemptNumber), // #nosec G115 -- bounded retry count
			StatusCode:      int32(a.StatusCode),    // #nosec G115 -- HTTP status code
			LatencyMs:       int32(a.LatencyMS),     // #nosec G115 -- bounded timeout ms
			ResponseSnippet: a.ResponseSnippet,
			ErrorMessage:    a.ErrorMessage,
			CreatedAt:       timestamppb.New(a.CreatedAt),
		})
	}
	return &hookrelayv1.GetDeliveryResponse{Event: toProtoEvent(ev), Attempts: outAtts}, nil
}

func (g *GRPCServer) ListDeliveries(ctx context.Context, req *hookrelayv1.ListDeliveriesRequest) (*hookrelayv1.ListDeliveriesResponse, error) {
	evs, err := g.svc.ListDeliveries(ctx, tenantFromCtx(ctx), req.GetEndpointId(), req.GetStatus(), int(req.GetLimit()), int(req.GetOffset()))
	if err != nil {
		return nil, mapGRPCError(err)
	}
	out := make([]*hookrelayv1.Event, 0, len(evs))
	for _, ev := range evs {
		out = append(out, toProtoEvent(ev))
	}
	return &hookrelayv1.ListDeliveriesResponse{Deliveries: out}, nil
}

func (g *GRPCServer) ListDLQ(ctx context.Context, req *hookrelayv1.ListDLQRequest) (*hookrelayv1.ListDLQResponse, error) {
	entries, err := g.svc.ListDLQ(ctx, tenantFromCtx(ctx), req.GetOnlyUnreplayed(), int(req.GetLimit()), int(req.GetOffset()))
	if err != nil {
		return nil, mapGRPCError(err)
	}
	out := make([]*hookrelayv1.DLQEntry, 0, len(entries))
	for _, e := range entries {
		out = append(out, toProtoDLQ(e))
	}
	return &hookrelayv1.ListDLQResponse{Entries: out}, nil
}

func (g *GRPCServer) ReplayDLQ(ctx context.Context, req *hookrelayv1.ReplayDLQRequest) (*hookrelayv1.ReplayDLQResponse, error) {
	entry, ev, err := g.svc.ReplayDLQ(ctx, tenantFromCtx(ctx), req.GetEventId())
	if err != nil {
		return nil, mapGRPCError(err)
	}
	return &hookrelayv1.ReplayDLQResponse{Entry: toProtoDLQ(entry), Event: toProtoEvent(ev)}, nil
}

func (g *GRPCServer) ReplayDLQBulk(ctx context.Context, req *hookrelayv1.ReplayDLQBulkRequest) (*hookrelayv1.ReplayDLQBulkResponse, error) {
	evs, err := g.svc.ReplayDLQBulk(ctx, tenantFromCtx(ctx), req.GetEndpointId(), int(req.GetLimit()))
	if err != nil {
		return nil, mapGRPCError(err)
	}
	ids := make([]string, 0, len(evs))
	for _, ev := range evs {
		ids = append(ids, ev.ID.String())
	}
	return &hookrelayv1.ReplayDLQBulkResponse{
		ReplayedCount: int32(len(ids)), // #nosec G115 -- clamped <= 100
		EventIds:      ids,
	}, nil
}

func (g *GRPCServer) GetCircuitState(ctx context.Context, req *hookrelayv1.GetCircuitStateRequest) (*hookrelayv1.GetCircuitStateResponse, error) {
	snap, err := g.svc.GetCircuitState(ctx, tenantFromCtx(ctx), req.GetEndpointId())
	if err != nil {
		return nil, mapGRPCError(err)
	}
	var st hookrelayv1.CircuitState
	switch snap.State {
	case circuitbreaker.StateHalfOpen:
		st = hookrelayv1.CircuitState_CIRCUIT_STATE_HALF_OPEN
	case circuitbreaker.StateOpen:
		st = hookrelayv1.CircuitState_CIRCUIT_STATE_OPEN
	default:
		st = hookrelayv1.CircuitState_CIRCUIT_STATE_CLOSED
	}
	var openedUntil *timestamppb.Timestamp
	if !snap.OpenedUntil.IsZero() {
		openedUntil = timestamppb.New(snap.OpenedUntil)
	}
	return &hookrelayv1.GetCircuitStateResponse{
		EndpointId:           snap.EndpointID,
		State:                st,
		ConsecutiveFailures:  int32(snap.ConsecutiveFailures),  // #nosec G115 -- small counter
		ConsecutiveSuccesses: int32(snap.ConsecutiveSuccesses), // #nosec G115 -- small counter
		OpenedUntil:          openedUntil,
	}, nil
}

func toProtoEndpoint(ep storage.Endpoint) *hookrelayv1.Endpoint {
	return &hookrelayv1.Endpoint{
		Id:         ep.ID.String(),
		TenantId:   ep.TenantID.String(),
		Url:        ep.URL,
		KeyHint:    signing.MaskSecret(ep.SigningCurrent),
		MaxRetries: int32(ep.MaxRetries), // #nosec G115 -- bounded 1..20
		TimeoutMs:  int32(ep.TimeoutMS),  // #nosec G115 -- bounded 100..30000
		Enabled:    ep.Enabled,
		CreatedAt:  timestamppb.New(ep.CreatedAt),
		UpdatedAt:  timestamppb.New(ep.UpdatedAt),
	}
}

func toProtoEvent(ev storage.Event) *hookrelayv1.Event {
	return &hookrelayv1.Event{
		Id:             ev.ID.String(),
		TenantId:       ev.TenantID.String(),
		EndpointId:     ev.EndpointID.String(),
		EventType:      ev.EventType,
		IdempotencyKey: ev.IdempotencyKey,
		PayloadJson:    []byte(ev.Payload),
		Status:         ev.Status,
		Attempts:       int32(ev.Attempts),    // #nosec G115 -- bounded retry count
		MaxAttempts:    int32(ev.MaxAttempts), // #nosec G115 -- bounded 1..20
		LastError:      ev.LastError,
		NextAttemptAt:  timestamppb.New(ev.NextAttemptAt),
		CreatedAt:      timestamppb.New(ev.CreatedAt),
		UpdatedAt:      timestamppb.New(ev.UpdatedAt),
	}
}

func toProtoDLQ(e storage.DLQEntry) *hookrelayv1.DLQEntry {
	var replayed *timestamppb.Timestamp
	if e.ReplayedAt != nil {
		replayed = timestamppb.New(*e.ReplayedAt)
	}
	return &hookrelayv1.DLQEntry{
		Id:          e.ID.String(),
		EventId:     e.EventID.String(),
		TenantId:    e.TenantID.String(),
		EndpointId:  e.EndpointID.String(),
		Reason:      e.Reason,
		ReplayCount: int32(e.ReplayCount), // #nosec G115 -- small counter
		ReplayedAt:  replayed,
		CreatedAt:   timestamppb.New(e.CreatedAt),
	}
}

func mapGRPCError(err error) error {
	switch {
	case errors.Is(err, ErrUnauthorized):
		return status.Error(codes.Unauthenticated, "unauthorized")
	case errors.Is(err, ErrRateLimited):
		return status.Error(codes.ResourceExhausted, "rate limit exceeded")
	case errors.Is(err, ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, storage.ErrNotFound):
		return status.Error(codes.NotFound, "not found")
	default:
		return status.Error(codes.Internal, "internal server error")
	}
}
