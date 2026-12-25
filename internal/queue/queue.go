package queue

import (
	"context"
	"time"
)

// DeliveryMessage represents a queued webhook delivery job.
type DeliveryMessage struct {
	EventID     string `json:"event_id"`
	TenantID    string `json:"tenant_id"`
	EndpointID  string `json:"endpoint_id"`
	ReplayCount int    `json:"replay_count,omitempty"`
	TraceParent string `json:"traceparent,omitempty"`
	TraceState  string `json:"tracestate,omitempty"`
}

// DLQMessage represents a dead-letter notification published to HOOKRELAY_DLQ.
type DLQMessage struct {
	EventID    string    `json:"event_id"`
	TenantID   string    `json:"tenant_id"`
	EndpointID string    `json:"endpoint_id"`
	Reason     string    `json:"reason"`
	OccurredAt time.Time `json:"occurred_at"`
}

// DeliveryTask wraps an in-flight delivery message with explicit ack controls.
type DeliveryTask interface {
	Message() DeliveryMessage
	Ack() error
	NakWithDelay(delay time.Duration) error
	Term() error
}

// Handler processes one DeliveryTask.
type Handler func(ctx context.Context, task DeliveryTask)

// Queue abstracts NATS JetStream delivery and DLQ streams.
type Queue interface {
	Ping() error
	Close()
	PublishDelivery(ctx context.Context, msg DeliveryMessage) error
	PublishDLQ(ctx context.Context, msg DLQMessage) error
	ConsumeDeliveries(ctx context.Context, consumerName string, concurrency int, handler Handler) error
}
