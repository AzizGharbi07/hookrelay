package queue

import (
	"context"
	"sync"
	"time"
)

type memoryTask struct {
	msg    DeliveryMessage
	q      *MemoryQueue
	acked  bool
	nacked bool
	termed bool
	mu     sync.Mutex
}

func (t *memoryTask) Message() DeliveryMessage { return t.msg }

func (t *memoryTask) Ack() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.acked = true
	return nil
}

func (t *memoryTask) NakWithDelay(delay time.Duration) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nacked = true
	t.q.requeue(t.msg, delay)
	return nil
}

func (t *memoryTask) Term() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.termed = true
	return nil
}

// MemoryQueue is an in-process Queue implementation for unit and worker tests.
type MemoryQueue struct {
	mu          sync.Mutex
	ch          chan DeliveryMessage
	dlq         []DLQMessage
	requeueHist []time.Duration
	closed      bool
}

// NewMemoryQueue creates a buffered MemoryQueue.
func NewMemoryQueue(buffer int) *MemoryQueue {
	if buffer < 16 {
		buffer = 128
	}
	return &MemoryQueue{ch: make(chan DeliveryMessage, buffer)}
}

func (m *MemoryQueue) Ping() error { return nil }

func (m *MemoryQueue) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.closed {
		m.closed = true
		close(m.ch)
	}
}

func (m *MemoryQueue) PublishDelivery(_ context.Context, msg DeliveryMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return context.Canceled
	}
	m.ch <- msg
	return nil
}

func (m *MemoryQueue) requeue(msg DeliveryMessage, delay time.Duration) {
	m.mu.Lock()
	m.requeueHist = append(m.requeueHist, delay)
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return
	}
	if delay <= 0 {
		m.ch <- msg
		return
	}
	go func() {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		<-timer.C
		m.mu.Lock()
		defer m.mu.Unlock()
		if !m.closed {
			m.ch <- msg
		}
	}()
}

func (m *MemoryQueue) PublishDLQ(_ context.Context, msg DLQMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dlq = append(m.dlq, msg)
	return nil
}

// DLQMessages returns a snapshot of DLQ messages published to MemoryQueue.
func (m *MemoryQueue) DLQMessages() []DLQMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]DLQMessage, len(m.dlq))
	copy(out, m.dlq)
	return out
}

// ConsumeDeliveries spawns concurrency workers until ctx is cancelled.
func (m *MemoryQueue) ConsumeDeliveries(ctx context.Context, _ string, concurrency int, handler Handler) error {
	if concurrency < 1 {
		concurrency = 1
	}
	var wg sync.WaitGroup
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case msg, ok := <-m.ch:
					if !ok {
						return
					}
					handler(ctx, &memoryTask{msg: msg, q: m})
				}
			}
		}()
	}
	<-ctx.Done()
	wg.Wait()
	return nil
}

var _ Queue = (*MemoryQueue)(nil)
