package retry

import (
	"errors"
	"math/rand"
	"net/http"
	"testing"
	"time"
)

func TestClassifyHTTPStatus(t *testing.T) {
	cases := []struct {
		name   string
		status int
		err    error
		want   Decision
	}{
		{"200 ok", 200, nil, DecisionSuccess},
		{"204 no content", 204, nil, DecisionSuccess},
		{"network err", 0, errors.New("dial timeout"), DecisionRetryable},
		{"408 timeout", 408, nil, DecisionRetryable},
		{"429 rate limit", 429, nil, DecisionRetryable},
		{"500 internal", 500, nil, DecisionRetryable},
		{"503 unavailable", 503, nil, DecisionRetryable},
		{"400 bad request", 400, nil, DecisionTerminal},
		{"404 not found", 404, nil, DecisionTerminal},
		{"422 unprocessable", 422, nil, DecisionTerminal},
	}
	for _, tc := range cases {
		if got := ClassifyHTTPStatus(tc.status, tc.err); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestNextDelayBoundsAndOverflowSafety(t *testing.T) {
	p := Policy{BaseDelay: 100 * time.Millisecond, MaxDelay: 2 * time.Second, MaxAttempts: 5}
	rng := rand.New(rand.NewSource(42))
	now := time.Unix(1735000000, 0)

	d1 := p.NextDelay(1, "", now, rng)
	if d1 < 50*time.Millisecond || d1 > 100*time.Millisecond {
		t.Fatalf("attempt 1 delay out of bounds: %s", d1)
	}
	d2 := p.NextDelay(2, "", now, rng)
	if d2 < 100*time.Millisecond || d2 > 200*time.Millisecond {
		t.Fatalf("attempt 2 delay out of bounds: %s", d2)
	}
	dHigh := p.NextDelay(1000, "", now, rng)
	if dHigh < time.Second || dHigh > 2*time.Second {
		t.Fatalf("attempt 1000 delay out of bounds: %s", dHigh)
	}
}

func TestNextDelayHonorsRetryAfter(t *testing.T) {
	p := Policy{BaseDelay: 100 * time.Millisecond, MaxDelay: 5 * time.Second, MaxAttempts: 5}
	now := time.Unix(1735000000, 0).UTC()

	if got := p.NextDelay(1, "3", now, nil); got != 3*time.Second {
		t.Fatalf("delta-seconds Retry-After: got %s, want 3s", got)
	}
	if got := p.NextDelay(1, "60", now, nil); got != 5*time.Second {
		t.Fatalf("clamped Retry-After: got %s, want 5s", got)
	}
	httpDate := now.Add(4 * time.Second).Format(http.TimeFormat)
	if got := p.NextDelay(1, httpDate, now, nil); got != 4*time.Second {
		t.Fatalf("HTTP-date Retry-After: got %s, want 4s", got)
	}
}
