package circuitbreaker

import (
	"context"
	"sync"
	"time"
)

type entry struct {
	state                State
	consecutiveFailures  int
	consecutiveSuccesses int
	halfOpenProbes       int
	openedUntil          time.Time
}

// MemoryBreaker is a thread-safe in-process circuit breaker for unit tests and local mode.
type MemoryBreaker struct {
	cfg   Config
	nowFn func() time.Time
	mu    sync.Mutex
	items map[string]*entry
}

// NewMemoryBreaker constructs a MemoryBreaker with optional clock injection.
func NewMemoryBreaker(cfg Config, nowFn func() time.Time) *MemoryBreaker {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &MemoryBreaker{
		cfg:   cfg.withDefaults(),
		nowFn: nowFn,
		items: make(map[string]*entry),
	}
}

func (m *MemoryBreaker) getOrCreate(id string) *entry {
	e, ok := m.items[id]
	if !ok {
		e = &entry{state: StateClosed}
		m.items[id] = e
	}
	return e
}

func (m *MemoryBreaker) transition(endpointID string, e *entry, to State) {
	if e.state == to {
		return
	}
	from := e.state
	e.state = to
	if m.cfg.OnTransition != nil {
		m.cfg.OnTransition(endpointID, from, to)
	}
}

// Allow decides whether a delivery attempt to endpointID is permitted right now.
func (m *MemoryBreaker) Allow(_ context.Context, endpointID string) (State, bool, error) {
	now := m.nowFn()
	var notify func()

	m.mu.Lock()
	e := m.getOrCreate(endpointID)
	switch e.state {
	case StateClosed:
		m.mu.Unlock()
		return StateClosed, true, nil
	case StateOpen:
		if now.Before(e.openedUntil) {
			m.mu.Unlock()
			return StateOpen, false, nil
		}
		from := e.state
		e.state = StateHalfOpen
		e.halfOpenProbes = 1
		e.consecutiveSuccesses = 0
		if m.cfg.OnTransition != nil {
			notify = func() { m.cfg.OnTransition(endpointID, from, StateHalfOpen) }
		}
		m.mu.Unlock()
		if notify != nil {
			notify()
		}
		return StateHalfOpen, true, nil
	case StateHalfOpen:
		if e.halfOpenProbes < m.cfg.HalfOpenMaxProbes {
			e.halfOpenProbes++
			m.mu.Unlock()
			return StateHalfOpen, true, nil
		}
		m.mu.Unlock()
		return StateHalfOpen, false, nil
	default:
		m.mu.Unlock()
		return StateClosed, true, nil
	}
}

// RecordSuccess updates circuit state after a 2xx delivery.
func (m *MemoryBreaker) RecordSuccess(_ context.Context, endpointID string) (State, error) {
	m.mu.Lock()
	e := m.getOrCreate(endpointID)
	prev := e.state
	e.consecutiveFailures = 0
	if e.state == StateHalfOpen {
		e.consecutiveSuccesses++
		if e.consecutiveSuccesses >= m.cfg.SuccessThreshold {
			e.state = StateClosed
			e.consecutiveSuccesses = 0
			e.halfOpenProbes = 0
			e.openedUntil = time.Time{}
		}
	}
	next := e.state
	m.mu.Unlock()

	if prev != next && m.cfg.OnTransition != nil {
		m.cfg.OnTransition(endpointID, prev, next)
	}
	return next, nil
}

// RecordFailure updates circuit state after a retryable delivery failure.
func (m *MemoryBreaker) RecordFailure(_ context.Context, endpointID string) (State, error) {
	now := m.nowFn()
	m.mu.Lock()
	e := m.getOrCreate(endpointID)
	prev := e.state
	e.consecutiveSuccesses = 0
	e.consecutiveFailures++

	if e.state == StateHalfOpen || e.consecutiveFailures >= m.cfg.FailureThreshold {
		e.state = StateOpen
		e.halfOpenProbes = 0
		e.openedUntil = now.Add(m.cfg.Cooldown)
	}
	next := e.state
	m.mu.Unlock()

	if prev != next && m.cfg.OnTransition != nil {
		m.cfg.OnTransition(endpointID, prev, next)
	}
	return next, nil
}

// Snapshot returns the current state snapshot for endpointID.
func (m *MemoryBreaker) Snapshot(_ context.Context, endpointID string) (Snapshot, error) {
	now := m.nowFn()
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.getOrCreate(endpointID)
	state := e.state
	if state == StateOpen && !now.Before(e.openedUntil) {
		state = StateHalfOpen
	}
	return Snapshot{
		EndpointID:           endpointID,
		State:                state,
		ConsecutiveFailures:  e.consecutiveFailures,
		ConsecutiveSuccesses: e.consecutiveSuccesses,
		OpenedUntil:          e.openedUntil,
	}, nil
}

// Ensure compile-time interface conformance (and silence unused transition helper check).
var _ Breaker = (*MemoryBreaker)(nil)
var _ = (*MemoryBreaker).transition
