package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"
)

type bucket struct {
	tokens     float64
	lastRefill time.Time
}

// MemoryLimiter is a thread-safe in-process token-bucket limiter for unit tests and local mode.
type MemoryLimiter struct {
	mu      sync.Mutex
	buckets map[string]*bucket
	nowFn   func() time.Time
}

// NewMemoryLimiter constructs a MemoryLimiter using the optional clock function.
func NewMemoryLimiter(nowFn func() time.Time) *MemoryLimiter {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &MemoryLimiter{
		buckets: make(map[string]*bucket),
		nowFn:   nowFn,
	}
}

// Allow consumes one token if available or reports RetryAfter until the next token refills.
func (m *MemoryLimiter) Allow(_ context.Context, key string, ratePerSec float64, burst int) (Result, error) {
	if burst < 1 {
		burst = 1
	}
	if ratePerSec <= 0 {
		ratePerSec = 1
	}

	now := m.nowFn()
	m.mu.Lock()
	defer m.mu.Unlock()

	b, ok := m.buckets[key]
	if !ok {
		b = &bucket{tokens: float64(burst), lastRefill: now}
		m.buckets[key] = b
	}

	elapsed := now.Sub(b.lastRefill).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(float64(burst), b.tokens+elapsed*ratePerSec)
		b.lastRefill = now
	}

	if b.tokens >= 1 {
		b.tokens--
		return Result{
			Allowed:   true,
			Remaining: int(math.Floor(b.tokens)),
			Limit:     burst,
		}, nil
	}

	needed := 1 - b.tokens
	retryAfter := time.Duration((needed / ratePerSec) * float64(time.Second))
	if retryAfter < time.Millisecond {
		retryAfter = time.Millisecond
	}
	return Result{
		Allowed:    false,
		Remaining:  0,
		RetryAfter: retryAfter,
		Limit:      burst,
	}, nil
}
