package circuitbreaker

import (
	"context"
	"time"
)

// State represents the state of an endpoint circuit breaker.
type State string

const (
	StateClosed   State = "closed"
	StateHalfOpen State = "half_open"
	StateOpen     State = "open"
)

// Numeric returns a Prometheus-friendly gauge encoding (0=closed, 1=half_open, 2=open).
func (s State) Numeric() float64 {
	switch s {
	case StateClosed:
		return 0
	case StateHalfOpen:
		return 1
	case StateOpen:
		return 2
	default:
		return 0
	}
}

// Config configures circuit breaker transition thresholds.
type Config struct {
	FailureThreshold  int
	Cooldown          time.Duration
	HalfOpenMaxProbes int
	SuccessThreshold  int
	OnTransition      func(endpointID string, from, to State)
}

func (c Config) withDefaults() Config {
	if c.FailureThreshold < 1 {
		c.FailureThreshold = 5
	}
	if c.Cooldown <= 0 {
		c.Cooldown = 15 * time.Second
	}
	if c.HalfOpenMaxProbes < 1 {
		c.HalfOpenMaxProbes = 2
	}
	if c.SuccessThreshold < 1 {
		c.SuccessThreshold = 2
	}
	return c
}

// Snapshot captures the observable state of a single endpoint circuit breaker.
type Snapshot struct {
	EndpointID           string
	State                State
	ConsecutiveFailures  int
	ConsecutiveSuccesses int
	OpenedUntil          time.Time
}

// Breaker protects failing webhook endpoints from thundering retries.
type Breaker interface {
	Allow(ctx context.Context, endpointID string) (State, bool, error)
	RecordSuccess(ctx context.Context, endpointID string) (State, error)
	RecordFailure(ctx context.Context, endpointID string) (State, error)
	Snapshot(ctx context.Context, endpointID string) (Snapshot, error)
}
