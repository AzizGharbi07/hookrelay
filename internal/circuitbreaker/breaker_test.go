package circuitbreaker

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestMemoryBreakerLifecycle(t *testing.T) {
	now := time.Unix(1735000000, 0)
	var transitions []string
	var mu sync.Mutex

	cb := NewMemoryBreaker(Config{
		FailureThreshold:  3,
		Cooldown:          10 * time.Second,
		HalfOpenMaxProbes: 2,
		SuccessThreshold:  2,
		OnTransition: func(_ string, from, to State) {
			mu.Lock()
			transitions = append(transitions, string(from)+"->"+string(to))
			mu.Unlock()
		},
	}, func() time.Time { return now })

	ctx := context.Background()
	ep := "ep-1"

	// Closed allows calls until threshold reached.
	if st, ok, _ := cb.Allow(ctx, ep); !ok || st != StateClosed {
		t.Fatalf("expected closed/allowed, got %s/%v", st, ok)
	}
	_, _ = cb.RecordFailure(ctx, ep)
	_, _ = cb.RecordFailure(ctx, ep)
	st, _ := cb.RecordFailure(ctx, ep)
	if st != StateOpen {
		t.Fatalf("expected open after 3 failures, got %s", st)
	}

	// Open rejects calls during cooldown.
	if st, ok, _ := cb.Allow(ctx, ep); ok || st != StateOpen {
		t.Fatalf("expected open/rejected, got %s/%v", st, ok)
	}

	// After cooldown, half-open allows bounded probes (2 max).
	now = now.Add(11 * time.Second)
	if st, ok, _ := cb.Allow(ctx, ep); !ok || st != StateHalfOpen {
		t.Fatalf("probe 1 expected half_open/allowed, got %s/%v", st, ok)
	}
	if st, ok, _ := cb.Allow(ctx, ep); !ok || st != StateHalfOpen {
		t.Fatalf("probe 2 expected half_open/allowed, got %s/%v", st, ok)
	}
	if st, ok, _ := cb.Allow(ctx, ep); ok || st != StateHalfOpen {
		t.Fatalf("probe 3 expected half_open/rejected, got %s/%v", st, ok)
	}

	// Two successes close the breaker.
	_, _ = cb.RecordSuccess(ctx, ep)
	st, _ = cb.RecordSuccess(ctx, ep)
	if st != StateClosed {
		t.Fatalf("expected closed after 2 successes, got %s", st)
	}

	// Re-open and verify half-open failure immediately re-opens.
	for range 3 {
		_, _ = cb.RecordFailure(ctx, ep)
	}
	now = now.Add(11 * time.Second)
	_, ok, _ := cb.Allow(ctx, ep)
	if !ok {
		t.Fatal("expected probe allowed after second cooldown")
	}
	if st, _ := cb.RecordFailure(ctx, ep); st != StateOpen {
		t.Fatalf("expected immediate reopen on half-open failure, got %s", st)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(transitions) < 4 {
		t.Fatalf("expected at least 4 transitions, got %v", transitions)
	}
}
