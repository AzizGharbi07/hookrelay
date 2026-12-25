package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/AzizGharbi07/hookrelay/internal/circuitbreaker"
	"github.com/AzizGharbi07/hookrelay/internal/observability"
	"github.com/AzizGharbi07/hookrelay/internal/queue"
	"github.com/AzizGharbi07/hookrelay/internal/ratelimit"
	"github.com/AzizGharbi07/hookrelay/internal/security"
	"github.com/AzizGharbi07/hookrelay/internal/signing"
	"github.com/AzizGharbi07/hookrelay/internal/storage"
	"github.com/google/uuid"
)

var (
	// ErrInvalidArgument signals client validation errors (HTTP 400 / gRPC InvalidArgument).
	ErrInvalidArgument = errors.New("invalid argument")
	// ErrUnauthorized signals missing or invalid bearer API keys (HTTP 401 / gRPC Unauthenticated).
	ErrUnauthorized = errors.New("unauthorized")
	// ErrRateLimited signals per-tenant rate limit exhaustion (HTTP 429 / gRPC ResourceExhausted).
	ErrRateLimited = errors.New("rate limit exceeded")
)

// RateLimitError carries retry metadata for HTTP 429 responses.
type RateLimitError struct {
	Result ratelimit.Result
}

func (e RateLimitError) Error() string { return ErrRateLimited.Error() }
func (e RateLimitError) Unwrap() error { return ErrRateLimited }

// Service implements shared domain operations backing both HTTP/REST and gRPC APIs.
type Service struct {
	store          storage.Store
	queue          queue.Queue
	limiter        ratelimit.Limiter
	breaker        circuitbreaker.Breaker
	ssrfPolicy     security.SSRFPolicy
	metrics        *observability.Metrics
	logger         *slog.Logger
	defaultRetries int
	defaultTimeout time.Duration
	replayTol      time.Duration
}

// ServiceOptions configures Service.
type ServiceOptions struct {
	Store          storage.Store
	Queue          queue.Queue
	Limiter        ratelimit.Limiter
	Breaker        circuitbreaker.Breaker
	SSRFPolicy     security.SSRFPolicy
	Metrics        *observability.Metrics
	Logger         *slog.Logger
	DefaultRetries int
	DefaultTimeout time.Duration
	ReplayTol      time.Duration
}

// NewService constructs a Service.
func NewService(opts ServiceOptions) *Service {
	if opts.DefaultRetries <= 0 {
		opts.DefaultRetries = 5
	}
	if opts.DefaultTimeout <= 0 {
		opts.DefaultTimeout = 10 * time.Second
	}
	if opts.ReplayTol <= 0 {
		opts.ReplayTol = 5 * time.Minute
	}
	if opts.Metrics == nil {
		opts.Metrics = observability.NewMetrics()
	}
	if opts.Logger == nil {
		opts.Logger = observability.NewLogger("ingest-api", "info", nil)
	}
	return &Service{
		store:          opts.Store,
		queue:          opts.Queue,
		limiter:        opts.Limiter,
		breaker:        opts.Breaker,
		ssrfPolicy:     opts.SSRFPolicy,
		metrics:        opts.Metrics,
		logger:         opts.Logger,
		defaultRetries: opts.DefaultRetries,
		defaultTimeout: opts.DefaultTimeout,
		replayTol:      opts.ReplayTol,
	}
}

// Authenticate validates a raw bearer API key and enforces per-tenant ingest rate limiting.
func (s *Service) Authenticate(ctx context.Context, rawKey string) (storage.Tenant, ratelimit.Result, error) {
	if strings.TrimSpace(rawKey) == "" {
		return storage.Tenant{}, ratelimit.Result{}, ErrUnauthorized
	}
	hash := security.HashAPIKey(rawKey)
	tenant, err := s.store.GetTenantByAPIKeyHash(ctx, hash)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return storage.Tenant{}, ratelimit.Result{}, ErrUnauthorized
		}
		return storage.Tenant{}, ratelimit.Result{}, err
	}

	var rlRes ratelimit.Result
	if s.limiter != nil {
		rlRes, err = s.limiter.Allow(ctx, "ingest:"+tenant.ID.String(), tenant.RateLimitRPS, tenant.RateLimitBurst)
		if err != nil {
			s.logger.Warn("ingest rate limiter error, failing open", "error", err)
		} else if !rlRes.Allowed {
			s.metrics.RateLimited.WithLabelValues("ingest").Inc()
			return tenant, rlRes, RateLimitError{Result: rlRes}
		}
	}
	return tenant, rlRes, nil
}

// CreateEndpoint validates URL against SSRF policy, generates a signing key, and persists the endpoint.
func (s *Service) CreateEndpoint(ctx context.Context, tenant storage.Tenant, rawURL string, maxRetries, timeoutMS int) (storage.Endpoint, string, error) {
	if _, err := s.ssrfPolicy.ValidateURLAndResolve(ctx, rawURL); err != nil {
		return storage.Endpoint{}, "", fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	if maxRetries <= 0 {
		maxRetries = s.defaultRetries
	}
	if maxRetries > 20 {
		return storage.Endpoint{}, "", fmt.Errorf("%w: max_retries must be <= 20", ErrInvalidArgument)
	}
	if timeoutMS <= 0 {
		timeoutMS = int(s.defaultTimeout.Milliseconds())
	}
	if timeoutMS < 100 || timeoutMS > 30000 {
		return storage.Endpoint{}, "", fmt.Errorf("%w: timeout_ms must be between 100 and 30000", ErrInvalidArgument)
	}

	signingKey, err := signing.GenerateSecret()
	if err != nil {
		return storage.Endpoint{}, "", err
	}

	ep, err := s.store.CreateEndpoint(ctx, storage.Endpoint{
		TenantID:       tenant.ID,
		URL:            strings.TrimSpace(rawURL),
		SigningCurrent: signingKey,
		MaxRetries:     maxRetries,
		TimeoutMS:      timeoutMS,
		Enabled:        true,
	})
	if err != nil {
		return storage.Endpoint{}, "", err
	}
	return ep, signingKey, nil
}

// GetEndpoint returns one tenant-owned endpoint.
func (s *Service) GetEndpoint(ctx context.Context, tenant storage.Tenant, idStr string) (storage.Endpoint, error) {
	id, err := uuid.Parse(strings.TrimSpace(idStr))
	if err != nil {
		return storage.Endpoint{}, fmt.Errorf("%w: invalid endpoint id", ErrInvalidArgument)
	}
	return s.store.GetEndpoint(ctx, tenant.ID, id)
}

// ListEndpoints returns paginated endpoints for tenant.
func (s *Service) ListEndpoints(ctx context.Context, tenant storage.Tenant, limit, offset int) ([]storage.Endpoint, error) {
	return s.store.ListEndpoints(ctx, tenant.ID, limit, offset)
}

// RotateEndpointSecret generates a new signing key while retaining the previous key for dual verification.
func (s *Service) RotateEndpointSecret(ctx context.Context, tenant storage.Tenant, idStr string) (storage.Endpoint, string, error) {
	id, err := uuid.Parse(strings.TrimSpace(idStr))
	if err != nil {
		return storage.Endpoint{}, "", fmt.Errorf("%w: invalid endpoint id", ErrInvalidArgument)
	}
	newKey, err := signing.GenerateSecret()
	if err != nil {
		return storage.Endpoint{}, "", err
	}
	ep, err := s.store.RotateEndpointSecret(ctx, tenant.ID, id, newKey, time.Now().UTC())
	if err != nil {
		return storage.Endpoint{}, "", err
	}
	return ep, newKey, nil
}

// PublishEvent persists an idempotent event and enqueues it on NATS JetStream if newly created.
func (s *Service) PublishEvent(ctx context.Context, tenant storage.Tenant, endpointIDStr, eventType, idemKey string, payload []byte) (storage.Event, bool, error) {
	epID, err := uuid.Parse(strings.TrimSpace(endpointIDStr))
	if err != nil {
		return storage.Event{}, false, fmt.Errorf("%w: invalid endpoint_id", ErrInvalidArgument)
	}
	eventType = strings.TrimSpace(eventType)
	if eventType == "" {
		return storage.Event{}, false, fmt.Errorf("%w: event_type is required", ErrInvalidArgument)
	}
	if len(payload) == 0 || !json.Valid(payload) {
		return storage.Event{}, false, fmt.Errorf("%w: payload must be valid JSON", ErrInvalidArgument)
	}
	if len(payload) > 256*1024 {
		return storage.Event{}, false, fmt.Errorf("%w: payload exceeds 256 KiB", ErrInvalidArgument)
	}

	ep, err := s.store.GetEndpoint(ctx, tenant.ID, epID)
	if err != nil {
		return storage.Event{}, false, err
	}
	if !ep.Enabled {
		return storage.Event{}, false, fmt.Errorf("%w: endpoint is disabled", ErrInvalidArgument)
	}

	idemKey = strings.TrimSpace(idemKey)
	if idemKey == "" {
		idemKey = uuid.NewString()
	}

	ev, created, err := s.store.CreateEvent(ctx, storage.Event{
		TenantID:       tenant.ID,
		EndpointID:     ep.ID,
		EventType:      eventType,
		IdempotencyKey: idemKey,
		Payload:        json.RawMessage(payload),
		Status:         storage.StatusPending,
		MaxAttempts:    ep.MaxRetries,
		NextAttemptAt:  time.Now().UTC(),
	})
	if err != nil {
		return storage.Event{}, false, err
	}

	if created {
		s.metrics.EventsIngested.WithLabelValues(tenant.Name, "accepted").Inc()
		if err := s.queue.PublishDelivery(ctx, queue.DeliveryMessage{
			EventID:    ev.ID.String(),
			TenantID:   tenant.ID.String(),
			EndpointID: ep.ID.String(),
		}); err != nil {
			return storage.Event{}, false, fmt.Errorf("enqueue delivery: %w", err)
		}
	} else {
		s.metrics.EventsIngested.WithLabelValues(tenant.Name, "deduplicated").Inc()
	}
	return ev, !created, nil
}

// GetDelivery returns one event and its delivery attempts.
func (s *Service) GetDelivery(ctx context.Context, tenant storage.Tenant, eventIDStr string) (storage.Event, []storage.DeliveryAttempt, error) {
	id, err := uuid.Parse(strings.TrimSpace(eventIDStr))
	if err != nil {
		return storage.Event{}, nil, fmt.Errorf("%w: invalid delivery id", ErrInvalidArgument)
	}
	return s.store.GetEvent(ctx, tenant.ID, id)
}

// ListDeliveries lists deliveries for tenant.
func (s *Service) ListDeliveries(ctx context.Context, tenant storage.Tenant, endpointIDStr, status string, limit, offset int) ([]storage.Event, error) {
	filter := storage.DeliveryFilter{
		Status: strings.TrimSpace(status),
		Limit:  limit,
		Offset: offset,
	}
	if strings.TrimSpace(endpointIDStr) != "" {
		id, err := uuid.Parse(strings.TrimSpace(endpointIDStr))
		if err != nil {
			return nil, fmt.Errorf("%w: invalid endpoint_id filter", ErrInvalidArgument)
		}
		filter.EndpointID = &id
	}
	return s.store.ListDeliveries(ctx, tenant.ID, filter)
}

// ListDLQ returns DLQ entries for tenant.
func (s *Service) ListDLQ(ctx context.Context, tenant storage.Tenant, onlyUnreplayed bool, limit, offset int) ([]storage.DLQEntry, error) {
	return s.store.ListDLQ(ctx, tenant.ID, onlyUnreplayed, limit, offset)
}

// ReplayDLQ resets one dead-lettered event and re-publishes it to NATS JetStream.
func (s *Service) ReplayDLQ(ctx context.Context, tenant storage.Tenant, eventIDStr string) (storage.DLQEntry, storage.Event, error) {
	id, err := uuid.Parse(strings.TrimSpace(eventIDStr))
	if err != nil {
		return storage.DLQEntry{}, storage.Event{}, fmt.Errorf("%w: invalid event_id", ErrInvalidArgument)
	}
	entry, ev, err := s.store.ReplayDLQ(ctx, tenant.ID, id)
	if err != nil {
		return storage.DLQEntry{}, storage.Event{}, err
	}
	if err := s.queue.PublishDelivery(ctx, queue.DeliveryMessage{
		EventID:     ev.ID.String(),
		TenantID:    tenant.ID.String(),
		EndpointID:  ev.EndpointID.String(),
		ReplayCount: entry.ReplayCount,
	}); err != nil {
		return storage.DLQEntry{}, storage.Event{}, fmt.Errorf("re-enqueue event: %w", err)
	}
	return entry, ev, nil
}

// ReplayDLQBulk replays unreplayed DLQ entries up to limit.
func (s *Service) ReplayDLQBulk(ctx context.Context, tenant storage.Tenant, endpointIDStr string, limit int) ([]storage.Event, error) {
	var epID *uuid.UUID
	if strings.TrimSpace(endpointIDStr) != "" {
		id, err := uuid.Parse(strings.TrimSpace(endpointIDStr))
		if err != nil {
			return nil, fmt.Errorf("%w: invalid endpoint_id", ErrInvalidArgument)
		}
		epID = &id
	}
	events, err := s.store.ReplayDLQBulk(ctx, tenant.ID, epID, limit)
	if err != nil {
		return nil, err
	}
	for _, ev := range events {
		if err := s.queue.PublishDelivery(ctx, queue.DeliveryMessage{
			EventID:     ev.ID.String(),
			TenantID:    tenant.ID.String(),
			EndpointID:  ev.EndpointID.String(),
			ReplayCount: int(time.Now().UnixNano() & 0xfffffff),
		}); err != nil {
			return nil, fmt.Errorf("re-enqueue event %s: %w", ev.ID, err)
		}
	}
	return events, nil
}

// GetCircuitState returns the circuit breaker snapshot for a tenant-owned endpoint.
func (s *Service) GetCircuitState(ctx context.Context, tenant storage.Tenant, endpointIDStr string) (circuitbreaker.Snapshot, error) {
	ep, err := s.GetEndpoint(ctx, tenant, endpointIDStr)
	if err != nil {
		return circuitbreaker.Snapshot{}, err
	}
	if s.breaker == nil {
		return circuitbreaker.Snapshot{EndpointID: ep.ID.String(), State: circuitbreaker.StateClosed}, nil
	}
	return s.breaker.Snapshot(ctx, ep.ID.String())
}

// VerifySignature verifies an HMAC signature header using one or more candidate keys.
func (s *Service) VerifySignature(keys []string, header string, payload []byte) error {
	return signing.Verify(keys, header, payload, time.Now().UTC(), s.replayTol)
}

// Ready checks store and queue readiness.
func (s *Service) Ready(ctx context.Context) error {
	if err := s.store.Ping(ctx); err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	if err := s.queue.Ping(); err != nil {
		return fmt.Errorf("nats: %w", err)
	}
	return nil
}
