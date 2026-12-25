package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

const (
	// StreamDeliveries holds pending and retrying webhook delivery jobs.
	StreamDeliveries = "HOOKRELAY_DELIVERIES"
	// StreamDLQ holds terminal dead-lettered webhook notifications.
	StreamDLQ = "HOOKRELAY_DLQ"
)

// NATSQueue implements Queue using NATS JetStream WorkQueue + DLQ streams.
type NATSQueue struct {
	nc *nats.Conn
	js jetstream.JetStream
}

// NewNATSQueue connects to NATS and idempotently provisions JetStream streams.
func NewNATSQueue(ctx context.Context, url string) (*NATSQueue, error) {
	nc, err := nats.Connect(
		url,
		nats.Name("hookrelay"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(500*time.Millisecond),
	)
	if err != nil {
		return nil, fmt.Errorf("connect nats %q: %w", url, err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("init jetstream: %w", err)
	}

	q := &NATSQueue{nc: nc, js: js}
	if err := q.ensureStreams(ctx); err != nil {
		nc.Close()
		return nil, err
	}
	return q, nil
}

func (n *NATSQueue) ensureStreams(ctx context.Context) error {
	_, err := n.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       StreamDeliveries,
		Subjects:   []string{"deliveries.>"},
		Retention:  jetstream.WorkQueuePolicy,
		Storage:    jetstream.FileStorage,
		MaxAge:     7 * 24 * time.Hour,
		Duplicates: 2 * time.Minute,
	})
	if err != nil {
		return fmt.Errorf("provision %s stream: %w", StreamDeliveries, err)
	}
	_, err = n.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       StreamDLQ,
		Subjects:   []string{"dlq.>"},
		Retention:  jetstream.LimitsPolicy,
		Storage:    jetstream.FileStorage,
		MaxAge:     7 * 24 * time.Hour,
		Duplicates: 2 * time.Minute,
	})
	if err != nil {
		return fmt.Errorf("provision %s stream: %w", StreamDLQ, err)
	}
	return nil
}

// Ping verifies NATS connection status.
func (n *NATSQueue) Ping() error {
	if !n.nc.IsConnected() {
		return errors.New("nats disconnected")
	}
	return nil
}

// Close drains and closes the NATS connection.
func (n *NATSQueue) Close() {
	if n.nc != nil {
		_ = n.nc.Drain()
		n.nc.Close()
	}
}

// PublishDelivery publishes a delivery message with OTel trace context and dedup Msg-Id.
func (n *NATSQueue) PublishDelivery(ctx context.Context, msg DeliveryMessage) error {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	if msg.TraceParent == "" {
		msg.TraceParent = carrier.Get("traceparent")
	}
	if msg.TraceState == "" {
		msg.TraceState = carrier.Get("tracestate")
	}

	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal delivery message: %w", err)
	}

	subject := fmt.Sprintf("deliveries.%s.%s", msg.TenantID, msg.EndpointID)
	natsMsg := nats.NewMsg(subject)
	natsMsg.Data = body
	natsMsg.Header.Set("Nats-Msg-Id", fmt.Sprintf("%s-%d", msg.EventID, msg.ReplayCount))
	if msg.TraceParent != "" {
		natsMsg.Header.Set("traceparent", msg.TraceParent)
	}
	if msg.TraceState != "" {
		natsMsg.Header.Set("tracestate", msg.TraceState)
	}

	if _, err := n.js.PublishMsg(ctx, natsMsg); err != nil {
		return fmt.Errorf("publish delivery %s: %w", msg.EventID, err)
	}
	return nil
}

// PublishDLQ publishes a dead-letter notification to HOOKRELAY_DLQ.
func (n *NATSQueue) PublishDLQ(ctx context.Context, msg DLQMessage) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal dlq message: %w", err)
	}
	subject := fmt.Sprintf("dlq.%s.%s", msg.TenantID, msg.EndpointID)
	natsMsg := nats.NewMsg(subject)
	natsMsg.Data = body
	natsMsg.Header.Set("Nats-Msg-Id", fmt.Sprintf("dlq-%s-%d", msg.EventID, msg.OccurredAt.UnixNano()))
	if _, err := n.js.PublishMsg(ctx, natsMsg); err != nil {
		return fmt.Errorf("publish dlq %s: %w", msg.EventID, err)
	}
	return nil
}

type natsTask struct {
	raw jetstream.Msg
	msg DeliveryMessage
}

func (t *natsTask) Message() DeliveryMessage           { return t.msg }
func (t *natsTask) Ack() error                         { return t.raw.Ack() }
func (t *natsTask) NakWithDelay(d time.Duration) error { return t.raw.NakWithDelay(d) }
func (t *natsTask) Term() error                        { return t.raw.Term() }

// ConsumeDeliveries creates/reuses a durable pull consumer and dispatches messages across a bounded worker pool.
// MaxDeliver is set to -1 because hookrelay tracks attempts in PostgreSQL so rate-limit/circuit requeues
// never prematurely drop a message.
func (n *NATSQueue) ConsumeDeliveries(ctx context.Context, consumerName string, concurrency int, handler Handler) error {
	if concurrency < 1 {
		concurrency = 1
	}
	consumer, err := n.js.CreateOrUpdateConsumer(ctx, StreamDeliveries, jetstream.ConsumerConfig{
		Durable:       consumerName,
		AckPolicy:     jetstream.AckExplicitPolicy,
		FilterSubject: "deliveries.>",
		MaxDeliver:    -1,
		AckWait:       30 * time.Second,
		MaxAckPending: concurrency * 4,
	})
	if err != nil {
		return fmt.Errorf("create consumer %q: %w", consumerName, err)
	}

	jobs := make(chan jetstream.Msg, concurrency*2)
	var wg sync.WaitGroup
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for m := range jobs {
				var dm DeliveryMessage
				if err := json.Unmarshal(m.Data(), &dm); err != nil {
					_ = m.Term()
					continue
				}
				carrier := propagation.MapCarrier{}
				if tp := m.Headers().Get("traceparent"); tp != "" {
					carrier.Set("traceparent", tp)
				} else if dm.TraceParent != "" {
					carrier.Set("traceparent", dm.TraceParent)
				}
				if ts := m.Headers().Get("tracestate"); ts != "" {
					carrier.Set("tracestate", ts)
				} else if dm.TraceState != "" {
					carrier.Set("tracestate", dm.TraceState)
				}
				msgCtx := otel.GetTextMapPropagator().Extract(ctx, carrier)
				handler(msgCtx, &natsTask{raw: m, msg: dm})
			}
		}()
	}

	for {
		if ctx.Err() != nil {
			close(jobs)
			wg.Wait()
			return nil
		}
		batch, err := consumer.Fetch(concurrency, jetstream.FetchMaxWait(500*time.Millisecond))
		if err != nil {
			if ctx.Err() != nil {
				close(jobs)
				wg.Wait()
				return nil
			}
			continue
		}
		for m := range batch.Messages() {
			select {
			case jobs <- m:
			case <-ctx.Done():
				_ = m.Nak()
				close(jobs)
				wg.Wait()
				return nil
			}
		}
	}
}

var _ Queue = (*NATSQueue)(nil)
