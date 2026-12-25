package retry

import (
	"math"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Decision classifies a delivery attempt outcome.
type Decision string

const (
	DecisionSuccess   Decision = "success"
	DecisionRetryable Decision = "retryable"
	DecisionTerminal  Decision = "terminal"
)

// Policy configures exponential backoff with jitter.
type Policy struct {
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	MaxAttempts int
}

// ClassifyHTTPStatus determines whether an attempt succeeded, should be retried,
// or failed permanently (4xx excluding 408/429).
func ClassifyHTTPStatus(status int, err error) Decision {
	if err != nil {
		return DecisionRetryable
	}
	switch {
	case status >= 200 && status < 300:
		return DecisionSuccess
	case status == http.StatusRequestTimeout, status == http.StatusTooManyRequests, status >= 500:
		return DecisionRetryable
	case status >= 400 && status < 500:
		return DecisionTerminal
	default:
		return DecisionRetryable
	}
}

// RetryReason returns a low-cardinality label for Prometheus metrics.
func RetryReason(status int, err error) string {
	if err != nil {
		return "network_error"
	}
	switch {
	case status == http.StatusTooManyRequests:
		return "http_429"
	case status == http.StatusRequestTimeout:
		return "http_408"
	case status >= 500:
		return "http_5xx"
	default:
		return "other"
	}
}

// NextDelay computes the backoff delay for the 1-indexed failed attempt,
// honoring Retry-After (delta-seconds or HTTP-date) clamped to MaxDelay.
func (p Policy) NextDelay(attempt int, retryAfterHeader string, now time.Time, rng *rand.Rand) time.Duration {
	base := p.BaseDelay
	if base <= 0 {
		base = 250 * time.Millisecond
	}
	maxDelay := p.MaxDelay
	if maxDelay < base {
		maxDelay = base
	}
	if attempt < 1 {
		attempt = 1
	}

	if d, ok := parseRetryAfter(retryAfterHeader, now); ok {
		if d > maxDelay {
			return maxDelay
		}
		if d > 0 {
			return d
		}
	}

	// Overflow-safe exponential cap: min(MaxDelay, BaseDelay * 2^(attempt-1)).
	exp := float64(attempt - 1)
	if exp > 30 {
		exp = 30
	}
	capFloat := float64(base) * math.Pow(2, exp)
	if capFloat > float64(maxDelay) || math.IsInf(capFloat, 0) || math.IsNaN(capFloat) {
		capFloat = float64(maxDelay)
	}
	capDur := time.Duration(capFloat)

	// Equal jitter in [cap/2, cap] avoids thundering herds while keeping predictable progression.
	half := capDur / 2
	if half <= 0 {
		return capDur
	}
	var frac float64
	if rng != nil {
		frac = rng.Float64()
	} else {
		frac = rand.Float64() // #nosec G404 -- non-cryptographic jitter
	}
	return half + time.Duration(frac*float64(capDur-half))
}

func parseRetryAfter(header string, now time.Time) (time.Duration, bool) {
	v := strings.TrimSpace(header)
	if v == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(v); err == nil {
		if secs < 0 {
			return 0, true
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(v); err == nil {
		d := t.Sub(now)
		if d < 0 {
			return 0, true
		}
		return d, true
	}
	return 0, false
}
