package queue

import (
	"context"
	"testing"
	"time"
)

func TestMemoryQueuePublishConsumeAndDLQ(t *testing.T) {
	q := NewMemoryQueue(16)
	defer q.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	got := make(chan DeliveryMessage, 1)
	done := make(chan error, 1)
	go func() {
		done <- q.ConsumeDeliveries(ctx, "test-consumer", 2, func(_ context.Context, task DeliveryTask) {
			got <- task.Message()
			_ = task.Ack()
		})
	}()

	want := DeliveryMessage{EventID: "ev-1", TenantID: "t-1", EndpointID: "ep-1"}
	if err := q.PublishDelivery(ctx, want); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-got:
		if msg.EventID != want.EventID {
			t.Fatalf("got EventID=%q, want %q", msg.EventID, want.EventID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for delivery message")
	}

	if err := q.PublishDLQ(ctx, DLQMessage{EventID: "ev-1", Reason: "500"}); err != nil {
		t.Fatal(err)
	}
	if len(q.DLQMessages()) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(q.DLQMessages()))
	}

	cancel()
	<-done
}
