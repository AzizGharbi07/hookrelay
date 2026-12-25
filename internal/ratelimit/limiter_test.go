package ratelimit

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMemoryLimiterBurstAndRefill(t *testing.T) {
	now := time.Unix(1735000000, 0)
	lim := NewMemoryLimiter(func() time.Time { return now })
	ctx := context.Background()

	for i := range 3 {
		res, err := lim.Allow(ctx, "tenant-a", 2, 3)
		if err != nil {
			t.Fatalf("attempt %d err: %v", i, err)
		}
		if !res.Allowed {
			t.Fatalf("attempt %d expected allowed", i)
		}
	}

	res, err := lim.Allow(ctx, "tenant-a", 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	if res.Allowed {
		t.Fatal("expected 4th immediate request to be throttled")
	}
	if res.RetryAfter < 450*time.Millisecond || res.RetryAfter > 550*time.Millisecond {
		t.Fatalf("unexpected RetryAfter: %s", res.RetryAfter)
	}

	// Advance 500ms -> 1 token refilled at 2 rps.
	now = now.Add(500 * time.Millisecond)
	res, err = lim.Allow(ctx, "tenant-a", 2, 3)
	if err != nil || !res.Allowed {
		t.Fatalf("expected request after refill to succeed: allowed=%v err=%v", res.Allowed, err)
	}
}

func TestMemoryLimiterConcurrentSafety(t *testing.T) {
	lim := NewMemoryLimiter(nil)
	ctx := context.Background()
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := lim.Allow(ctx, "shared", 0.001, 5)
			if err != nil {
				t.Errorf("Allow error: %v", err)
				return
			}
			if res.Allowed {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := allowed.Load(); got != 5 {
		t.Fatalf("allowed = %d, want exactly 5", got)
	}
}

func BenchmarkMemoryLimiter(b *testing.B) {
	lim := NewMemoryLimiter(nil)
	ctx := context.Background()
	b.ResetTimer()
	for range b.N {
		_, _ = lim.Allow(ctx, "bench-tenant", 1_000_000, 1_000_000)
	}
}
