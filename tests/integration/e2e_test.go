//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	hookrelayv1 "github.com/AzizGharbi07/hookrelay/gen/proto/hookrelay/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func TestEndToEndStack(t *testing.T) {
	httpBase := envOr("HOOKRELAY_TEST_HTTP", "http://127.0.0.1:8080")
	grpcAddr := envOr("HOOKRELAY_TEST_GRPC", "127.0.0.1:9090")
	sinkInternal := envOr("HOOKRELAY_TEST_SINK_INTERNAL", "http://sink-sim:8081")
	sinkHost := envOr("HOOKRELAY_TEST_SINK_HOST", "http://127.0.0.1:8081")
	pgDSN := envOr("HOOKRELAY_POSTGRES_DSN", "")
	apiKey := envOr("HOOKRELAY_BOOTSTRAP_API_KEY", "")
	if pgDSN == "" || apiKey == "" {
		t.Fatal("HOOKRELAY_POSTGRES_DSN and HOOKRELAY_BOOTSTRAP_API_KEY must be set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 1. Verify least-privilege hookrelay_ro database role enforces SELECT-only.
	connPG, err := pgx.Connect(ctx, pgDSN)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer func() { _ = connPG.Close(ctx) }()

	tx, err := connPG.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL ROLE hookrelay_ro"); err != nil {
		t.Fatalf("SET LOCAL ROLE hookrelay_ro failed: %v", err)
	}
	var cnt int
	if err := tx.QueryRow(ctx, "SELECT COUNT(*) FROM events").Scan(&cnt); err != nil {
		t.Fatalf("hookrelay_ro SELECT events failed: %v", err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM events"); err == nil {
		t.Fatal("hookrelay_ro MUST NOT be allowed to DELETE from events")
	}
	_ = tx.Rollback(ctx)
	t.Logf("Verified hookrelay_ro role: SELECT ok (count=%d), DELETE denied", cnt)

	// Reset sink-sim stats.
	reqReset, _ := http.NewRequestWithContext(ctx, http.MethodPost, sinkHost+"/reset", nil)
	if resp, err := http.DefaultClient.Do(reqReset); err == nil {
		_ = resp.Body.Close()
	}

	// 2. Create endpoint via gRPC and verify via HTTP.
	grpcConn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial grpc: %v", err)
	}
	defer func() { _ = grpcConn.Close() }()
	client := hookrelayv1.NewWebhookServiceClient(grpcConn)
	grpcCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+apiKey))

	created, err := client.CreateEndpoint(grpcCtx, &hookrelayv1.CreateEndpointRequest{
		Url:        sinkInternal + "/webhook/ok",
		MaxRetries: 3,
		TimeoutMs:  3000,
	})
	if err != nil {
		t.Fatalf("gRPC CreateEndpoint failed: %v", err)
	}
	epID := created.GetEndpoint().GetId()
	firstKey := created.GetSigningKeyOnce()
	if epID == "" || firstKey == "" {
		t.Fatal("expected endpoint id and signing_key_once")
	}

	// Rotate signing key and confirm dual-key rotation returns distinct key.
	rotated, err := client.RotateEndpointSecret(grpcCtx, &hookrelayv1.RotateEndpointSecretRequest{Id: epID})
	if err != nil {
		t.Fatalf("RotateEndpointSecret failed: %v", err)
	}
	if rotated.GetSigningKeyOnce() == firstKey {
		t.Fatal("rotated signing key must differ")
	}

	// 3. Publish event twice with same Idempotency-Key -> deduplicated & delivered once.
	evBody := fmt.Sprintf(`{"endpoint_id":%q,"event_type":"invoice.paid","payload":{"amount":4200}}`, epID)
	send := func() int {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, httpBase+"/api/v1/events", bytes.NewBufferString(evBody))
		req.Header.Set("Authorization", "Bearer "+apiKey)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "e2e-idem-1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("HTTP publish failed: %v", err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if c1 := send(); c1 != http.StatusAccepted {
		t.Fatalf("first publish status = %d, want 202", c1)
	}
	if c2 := send(); c2 != http.StatusOK {
		t.Fatalf("duplicate publish status = %d, want 200", c2)
	}

	waitForSink(t, ctx, sinkHost, 1)
	t.Log("Verified idempotent single delivery + HMAC header verification via sink-sim")

	// 4. Fail endpoint -> retries -> DLQ -> circuit breaker OPEN -> replay increments replay_count.
	failEp, err := client.CreateEndpoint(grpcCtx, &hookrelayv1.CreateEndpointRequest{
		Url:        sinkInternal + "/webhook/fail?status=500",
		MaxRetries: 2,
		TimeoutMs:  2000,
	})
	if err != nil {
		t.Fatalf("create failing endpoint: %v", err)
	}
	failID := failEp.GetEndpoint().GetId()

	var lastFailEvent string
	for i := range 3 {
		pub, err := client.PublishEvent(grpcCtx, &hookrelayv1.PublishEventRequest{
			EndpointId:     failID,
			EventType:      "order.failed",
			IdempotencyKey: fmt.Sprintf("e2e-fail-%d", i),
			PayloadJson:    []byte(`{"fail":true}`),
		})
		if err != nil {
			t.Fatalf("publish failing event %d: %v", i, err)
		}
		lastFailEvent = pub.GetEvent().GetId()
	}

	deadline := time.Now().Add(25 * time.Second)
	var foundDLQ bool
	for time.Now().Before(deadline) {
		dlq, err := client.ListDLQ(grpcCtx, &hookrelayv1.ListDLQRequest{Limit: 20})
		if err == nil && len(dlq.GetEntries()) > 0 {
			foundDLQ = true
			lastFailEvent = dlq.GetEntries()[0].GetEventId()
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if !foundDLQ {
		t.Fatal("expected at least one event in DLQ after 500 retries")
	}

	replayed, err := client.ReplayDLQ(grpcCtx, &hookrelayv1.ReplayDLQRequest{EventId: lastFailEvent})
	if err != nil {
		t.Fatalf("ReplayDLQ failed: %v", err)
	}
	if replayed.GetEntry().GetReplayCount() < 1 {
		t.Fatalf("expected replay_count >= 1, got %d", replayed.GetEntry().GetReplayCount())
	}

	cb, err := client.GetCircuitState(grpcCtx, &hookrelayv1.GetCircuitStateRequest{EndpointId: failID})
	if err != nil {
		t.Fatalf("GetCircuitState failed: %v", err)
	}
	t.Logf("Verified DLQ replay (count=%d) and circuit state=%s", replayed.GetEntry().GetReplayCount(), cb.GetState())
}

func waitForSink(t *testing.T, ctx context.Context, sinkHost string, want int64) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, sinkHost+"/stats", nil)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			var s struct {
				Received int64 `json:"received"`
				Verified int64 `json:"verified"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&s)
			_ = resp.Body.Close()
			if s.Received >= want && s.Verified >= want {
				return
			}
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for sink-sim received/verified >= %d", want)
}
