package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	hookrelayv1 "github.com/AzizGharbi07/hookrelay/gen/proto/hookrelay/v1"
	"github.com/AzizGharbi07/hookrelay/internal/circuitbreaker"
	"github.com/AzizGharbi07/hookrelay/internal/observability"
	"github.com/AzizGharbi07/hookrelay/internal/queue"
	"github.com/AzizGharbi07/hookrelay/internal/ratelimit"
	"github.com/AzizGharbi07/hookrelay/internal/security"
	"github.com/AzizGharbi07/hookrelay/internal/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
)

func newTestAPI(t *testing.T, rps float64, burst int) (*Service, string) {
	t.Helper()
	st := storage.NewMemoryStore()
	q := queue.NewMemoryQueue(32)
	lim := ratelimit.NewMemoryLimiter(nil)
	cb := circuitbreaker.NewMemoryBreaker(circuitbreaker.Config{FailureThreshold: 3, Cooldown: 10 * time.Second}, nil)

	rawKey, err := security.GenerateAPIKey()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.EnsureTenant(context.Background(), "acme", security.HashAPIKey(rawKey), rps, burst); err != nil {
		t.Fatal(err)
	}

	svc := NewService(ServiceOptions{
		Store:      st,
		Queue:      q,
		Limiter:    lim,
		Breaker:    cb,
		SSRFPolicy: security.SSRFPolicy{AllowPrivateTargets: true},
		Metrics:    observability.NewMetrics(),
		Logger:     observability.NewLogger("test", "error", bytes.NewBuffer(nil)),
	})
	return svc, rawKey
}

func TestHTTPEndpointsIdempotencyAndRateLimit(t *testing.T) {
	svc, rawKey := newTestAPI(t, 100, 100)
	h := NewHTTPHandler(svc)

	// Unauthenticated request rejected.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/endpoints", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	// Create endpoint.
	body := bytes.NewBufferString(`{"url":"https://example.com/hook","max_retries":3,"timeout_ms":2000}`)
	req = httptest.NewRequest(http.MethodPost, "/api/v1/endpoints", body)
	req.Header.Set("Authorization", "Bearer "+rawKey)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create endpoint expected 201, got %d: %s", rec.Code, rec.Body.String())
	}
	var epResp struct {
		Endpoint       EndpointView `json:"endpoint"`
		SigningKeyOnce string       `json:"signing_key_once"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &epResp)
	if epResp.SigningKeyOnce == "" || epResp.Endpoint.KeyHint == "" {
		t.Fatalf("expected signing_key_once and masked key_hint")
	}

	// Publish event twice with same Idempotency-Key -> 202 then 200.
	evJSON := `{"endpoint_id":"` + epResp.Endpoint.ID + `","event_type":"order.paid","payload":{"amount":42}}`
	req1 := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewBufferString(evJSON))
	req1.Header.Set("Authorization", "Bearer "+rawKey)
	req1.Header.Set("Idempotency-Key", "idem-abc")
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("first publish expected 202, got %d: %s", rec1.Code, rec1.Body.String())
	}

	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewBufferString(evJSON))
	req2.Header.Set("Authorization", "Bearer "+rawKey)
	req2.Header.Set("Idempotency-Key", "idem-abc")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("duplicate publish expected 200, got %d: %s", rec2.Code, rec2.Body.String())
	}

	// Rate limit check with tight burst.
	rlSvc, rlKey := newTestAPI(t, 0.1, 1)
	rlH := NewHTTPHandler(rlSvc)
	for i := range 2 {
		rr := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/api/v1/endpoints", nil)
		r.Header.Set("Authorization", "Bearer "+rlKey)
		rlH.ServeHTTP(rr, r)
		if i == 0 && rr.Code != http.StatusOK {
			t.Fatalf("first call expected 200, got %d", rr.Code)
		}
		if i == 1 && (rr.Code != http.StatusTooManyRequests || rr.Header().Get("Retry-After") == "") {
			t.Fatalf("second call expected 429 with Retry-After, got %d", rr.Code)
		}
	}
}

func TestGRPCServiceEndToEnd(t *testing.T) {
	svc, rawKey := newTestAPI(t, 100, 100)
	lis := bufconn.Listen(1024 * 1024)
	srv := NewGRPCServer(svc)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	client := hookrelayv1.NewWebhookServiceClient(conn)
	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+rawKey))

	created, err := client.CreateEndpoint(ctx, &hookrelayv1.CreateEndpointRequest{
		Url:        "https://example.com/grpc-hook",
		MaxRetries: 4,
		TimeoutMs:  3000,
	})
	if err != nil {
		t.Fatalf("CreateEndpoint failed: %v", err)
	}
	if created.GetSigningKeyOnce() == "" {
		t.Fatal("expected signing_key_once")
	}

	rot, err := client.RotateEndpointSecret(ctx, &hookrelayv1.RotateEndpointSecretRequest{Id: created.GetEndpoint().GetId()})
	if err != nil {
		t.Fatalf("RotateEndpointSecret failed: %v", err)
	}
	if rot.GetSigningKeyOnce() == created.GetSigningKeyOnce() {
		t.Fatal("expected rotated key to differ")
	}

	pub, err := client.PublishEvent(ctx, &hookrelayv1.PublishEventRequest{
		EndpointId:     created.GetEndpoint().GetId(),
		EventType:      "user.created",
		IdempotencyKey: "grpc-idem-1",
		PayloadJson:    []byte(`{"user":"alice"}`),
	})
	if err != nil || pub.GetDeduplicated() {
		t.Fatalf("PublishEvent failed: dedup=%v err=%v", pub.GetDeduplicated(), err)
	}

	cb, err := client.GetCircuitState(ctx, &hookrelayv1.GetCircuitStateRequest{EndpointId: created.GetEndpoint().GetId()})
	if err != nil || cb.GetState() != hookrelayv1.CircuitState_CIRCUIT_STATE_CLOSED {
		t.Fatalf("expected CLOSED circuit, got %v (err=%v)", cb.GetState(), err)
	}
}
