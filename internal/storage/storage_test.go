package storage

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestMemoryStoreIdempotencyAndDLQReplay(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()

	tenant, err := st.EnsureTenant(ctx, "acme", "hash-1", 50, 100)
	if err != nil {
		t.Fatal(err)
	}
	other, err := st.EnsureTenant(ctx, "other", "hash-2", 50, 100)
	if err != nil {
		t.Fatal(err)
	}

	ep, err := st.CreateEndpoint(ctx, Endpoint{
		TenantID:       tenant.ID,
		URL:            "https://example.com/hook",
		SigningCurrent: "whsec_initial",
		MaxRetries:     3,
		TimeoutMS:      5000,
		Enabled:        true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Cross-tenant isolation check.
	if _, err := st.GetEndpoint(ctx, other.ID, ep.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected tenant isolation ErrNotFound, got %v", err)
	}

	// Idempotent event insert.
	ev1, created1, err := st.CreateEvent(ctx, Event{
		TenantID:       tenant.ID,
		EndpointID:     ep.ID,
		EventType:      "order.created",
		IdempotencyKey: "idem-123",
		Payload:        json.RawMessage(`{"id":1}`),
		MaxAttempts:    3,
	})
	if err != nil || !created1 {
		t.Fatalf("expected first event created: created=%v err=%v", created1, err)
	}
	ev2, created2, err := st.CreateEvent(ctx, Event{
		TenantID:       tenant.ID,
		EndpointID:     ep.ID,
		EventType:      "order.created",
		IdempotencyKey: "idem-123",
		Payload:        json.RawMessage(`{"id":1}`),
		MaxAttempts:    3,
	})
	if err != nil || created2 || ev2.ID != ev1.ID {
		t.Fatalf("expected idempotent dedup: created=%v id1=%s id2=%s err=%v", created2, ev1.ID, ev2.ID, err)
	}

	// DLQ + replay flow.
	_, err = st.MoveEventToDLQ(ctx, DeliveryAttempt{
		EventID:       ev1.ID,
		TenantID:      tenant.ID,
		EndpointID:    ep.ID,
		AttemptNumber: 3,
		StatusCode:    500,
	}, "max attempts exceeded")
	if err != nil {
		t.Fatal(err)
	}

	entries, err := st.ListDLQ(ctx, tenant.ID, true, 10, 0)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 unreplayed DLQ entry, got %d (%v)", len(entries), err)
	}

	replayed, updated, err := st.ReplayDLQ(ctx, tenant.ID, ev1.ID)
	if err != nil {
		t.Fatal(err)
	}
	if replayed.ReplayCount != 1 || updated.Status != StatusPending || updated.Attempts != 0 {
		t.Fatalf("unexpected replay state: count=%d status=%s attempts=%d", replayed.ReplayCount, updated.Status, updated.Attempts)
	}

	// Rotate secret preserves previous.
	rot, err := st.RotateEndpointSecret(ctx, tenant.ID, ep.ID, "whsec_rotated", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if rot.SigningPrevious != "whsec_initial" || rot.SigningCurrent != "whsec_rotated" {
		t.Fatalf("unexpected secret rotation state")
	}
}
