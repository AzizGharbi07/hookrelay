package worker

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AzizGharbi07/hookrelay/internal/circuitbreaker"
	"github.com/AzizGharbi07/hookrelay/internal/observability"
	"github.com/AzizGharbi07/hookrelay/internal/queue"
	"github.com/AzizGharbi07/hookrelay/internal/ratelimit"
	"github.com/AzizGharbi07/hookrelay/internal/retry"
	"github.com/AzizGharbi07/hookrelay/internal/security"
	"github.com/AzizGharbi07/hookrelay/internal/signing"
	"github.com/AzizGharbi07/hookrelay/internal/storage"
)

type fakeTask struct {
	msg     queue.DeliveryMessage
	acked   atomic.Bool
	nacked  atomic.Bool
	termed  atomic.Bool
	lastNak atomic.Int64
}

func (f *fakeTask) Message() queue.DeliveryMessage { return f.msg }
func (f *fakeTask) Ack() error                     { f.acked.Store(true); return nil }
func (f *fakeTask) Term() error                    { f.termed.Store(true); return nil }
func (f *fakeTask) NakWithDelay(d time.Duration) error {
	f.nacked.Store(true)
	f.lastNak.Store(int64(d))
	return nil
}

func setupWorker(t *testing.T, ssrf security.SSRFPolicy, failThresh int) (*Worker, *storage.MemoryStore, *queue.MemoryQueue, *circuitbreaker.MemoryBreaker) {
	t.Helper()
	st := storage.NewMemoryStore()
	q := queue.NewMemoryQueue(32)
	lim := ratelimit.NewMemoryLimiter(nil)
	cb := circuitbreaker.NewMemoryBreaker(circuitbreaker.Config{
		FailureThreshold: failThresh,
		Cooldown:         5 * time.Second,
	}, nil)
	w := New(st, q, lim, cb, observability.NewMetrics(), nil, Config{
		Concurrency: 2,
		RetryPolicy: retry.Policy{BaseDelay: 10 * time.Millisecond, MaxDelay: 100 * time.Millisecond, MaxAttempts: 3},
		SSRFPolicy:  ssrf,
		CircuitCool: 5 * time.Second,
	})
	return w, st, q, cb
}

func TestWorkerDeliversWithValidHMACSignature(t *testing.T) {
	key, _ := signing.GenerateSecret()
	var verified atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sig := r.Header.Get(signing.HeaderSignature)
		if err := signing.Verify([]string{key}, sig, body, time.Now(), 5*time.Minute); err == nil {
			verified.Store(true)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	w, st, _, _ := setupWorker(t, security.SSRFPolicy{AllowPrivateTargets: true}, 5)
	ctx := context.Background()
	tenant, _ := st.EnsureTenant(ctx, "t1", "h1", 100, 100)
	ep, _ := st.CreateEndpoint(ctx, storage.Endpoint{TenantID: tenant.ID, URL: srv.URL, SigningCurrent: key, MaxRetries: 3, TimeoutMS: 2000, Enabled: true})
	ev, _, _ := st.CreateEvent(ctx, storage.Event{
		TenantID: tenant.ID, EndpointID: ep.ID, EventType: "ping", IdempotencyKey: "k1",
		Payload: json.RawMessage(`{"hello":"world"}`), MaxAttempts: 3,
	})

	task := &fakeTask{msg: queue.DeliveryMessage{EventID: ev.ID.String(), TenantID: tenant.ID.String(), EndpointID: ep.ID.String()}}
	w.HandleTask(ctx, task)

	if !task.acked.Load() || !verified.Load() {
		t.Fatalf("expected acked & HMAC verified: acked=%v verified=%v", task.acked.Load(), verified.Load())
	}
	got, atts, _ := st.GetEvent(ctx, tenant.ID, ev.ID)
	if got.Status != storage.StatusDelivered || len(atts) != 1 || atts[0].StatusCode != 200 {
		t.Fatalf("unexpected event state: status=%s attempts=%d", got.Status, len(atts))
	}
}

func TestWorkerRetryThenDLQAndCircuitBreaker(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	w, st, q, cb := setupWorker(t, security.SSRFPolicy{AllowPrivateTargets: true}, 2)
	ctx := context.Background()
	tenant, _ := st.EnsureTenant(ctx, "t1", "h1", 100, 100)
	ep, _ := st.CreateEndpoint(ctx, storage.Endpoint{TenantID: tenant.ID, URL: srv.URL, SigningCurrent: "whsec_test", MaxRetries: 2, TimeoutMS: 2000, Enabled: true})
	ev, _, _ := st.CreateEvent(ctx, storage.Event{
		TenantID: tenant.ID, EndpointID: ep.ID, EventType: "fail", IdempotencyKey: "k2",
		Payload: json.RawMessage(`{"x":1}`), MaxAttempts: 2,
	})

	t1 := &fakeTask{msg: queue.DeliveryMessage{EventID: ev.ID.String(), TenantID: tenant.ID.String(), EndpointID: ep.ID.String()}}
	w.HandleTask(ctx, t1)
	if !t1.nacked.Load() {
		t.Fatal("expected attempt 1 to be nacked for retry")
	}

	t2 := &fakeTask{msg: t1.msg}
	w.HandleTask(ctx, t2)
	if !t2.acked.Load() {
		t.Fatal("expected attempt 2 (max) to ack after moving to DLQ")
	}
	if len(q.DLQMessages()) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(q.DLQMessages()))
	}
	snap, _ := cb.Snapshot(ctx, ep.ID.String())
	if snap.State != circuitbreaker.StateOpen {
		t.Fatalf("expected circuit breaker OPEN after 2 failures, got %s", snap.State)
	}

	// Next event should be deferred without burning attempt budget.
	ev2, _, _ := st.CreateEvent(ctx, storage.Event{
		TenantID: tenant.ID, EndpointID: ep.ID, EventType: "fail", IdempotencyKey: "k3",
		Payload: json.RawMessage(`{"x":2}`), MaxAttempts: 2,
	})
	t3 := &fakeTask{msg: queue.DeliveryMessage{EventID: ev2.ID.String(), TenantID: tenant.ID.String(), EndpointID: ep.ID.String()}}
	w.HandleTask(ctx, t3)
	if !t3.nacked.Load() {
		t.Fatal("expected open circuit to defer task via NakWithDelay")
	}
	got2, atts2, _ := st.GetEvent(ctx, tenant.ID, ev2.ID)
	if got2.Attempts != 0 || len(atts2) != 0 {
		t.Fatalf("open circuit must not burn attempts: attempts=%d", got2.Attempts)
	}
}

func TestWorkerTerminal4xxGoesStraightToDLQ(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	w, st, q, _ := setupWorker(t, security.SSRFPolicy{AllowPrivateTargets: true}, 5)
	ctx := context.Background()
	tenant, _ := st.EnsureTenant(ctx, "t1", "h1", 100, 100)
	ep, _ := st.CreateEndpoint(ctx, storage.Endpoint{TenantID: tenant.ID, URL: srv.URL, SigningCurrent: "whsec_test", MaxRetries: 5, TimeoutMS: 2000, Enabled: true})
	ev, _, _ := st.CreateEvent(ctx, storage.Event{
		TenantID: tenant.ID, EndpointID: ep.ID, EventType: "bad", IdempotencyKey: "k4",
		Payload: json.RawMessage(`{}`), MaxAttempts: 5,
	})

	task := &fakeTask{msg: queue.DeliveryMessage{EventID: ev.ID.String(), TenantID: tenant.ID.String(), EndpointID: ep.ID.String()}}
	w.HandleTask(ctx, task)
	if !task.acked.Load() || len(q.DLQMessages()) != 1 {
		t.Fatalf("expected immediate DLQ on 400: acked=%v dlq=%d", task.acked.Load(), len(q.DLQMessages()))
	}
}

func TestWorkerSSRFBlockRoutesToDLQ(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	// Production default SSRF policy blocks loopback.
	w, st, q, _ := setupWorker(t, security.SSRFPolicy{AllowHTTPTargets: true}, 5)
	ctx := context.Background()
	tenant, _ := st.EnsureTenant(ctx, "t1", "h1", 100, 100)
	ep, _ := st.CreateEndpoint(ctx, storage.Endpoint{TenantID: tenant.ID, URL: srv.URL, SigningCurrent: "whsec_test", MaxRetries: 5, TimeoutMS: 2000, Enabled: true})
	ev, _, _ := st.CreateEvent(ctx, storage.Event{
		TenantID: tenant.ID, EndpointID: ep.ID, EventType: "ssrf", IdempotencyKey: "k5",
		Payload: json.RawMessage(`{}`), MaxAttempts: 5,
	})

	task := &fakeTask{msg: queue.DeliveryMessage{EventID: ev.ID.String(), TenantID: tenant.ID.String(), EndpointID: ep.ID.String()}}
	w.HandleTask(ctx, task)
	if !task.acked.Load() || len(q.DLQMessages()) != 1 || q.DLQMessages()[0].Reason != "ssrf_blocked" {
		t.Fatalf("expected ssrf_blocked DLQ: acked=%v dlq=%v", task.acked.Load(), q.DLQMessages())
	}
}
