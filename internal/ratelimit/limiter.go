package ratelimit

import (
	"context"
	"time"
)

// Result describes a token-bucket rate-limit decision.
type Result struct {
	Allowed    bool
	Remaining  int
	RetryAfter time.Duration
	Limit      int
}

// Limiter enforces per-key token-bucket rate limits.
type Limiter interface {
	Allow(ctx context.Context, key string, ratePerSec float64, burst int) (Result, error)
}
