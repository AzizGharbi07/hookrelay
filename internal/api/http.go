package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/AzizGharbi07/hookrelay/internal/signing"
	"github.com/AzizGharbi07/hookrelay/internal/storage"
	"github.com/AzizGharbi07/hookrelay/internal/version"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type ctxKey string

const tenantCtxKey ctxKey = "hookrelay_tenant"

func tenantFromCtx(ctx context.Context) storage.Tenant {
	t, _ := ctx.Value(tenantCtxKey).(storage.Tenant)
	return t
}

// EndpointView is the safe external representation (never leaks raw signing keys).
type EndpointView struct {
	ID              string     `json:"id"`
	TenantID        string     `json:"tenant_id"`
	URL             string     `json:"url"`
	KeyHint         string     `json:"key_hint"`
	MaxRetries      int        `json:"max_retries"`
	TimeoutMS       int        `json:"timeout_ms"`
	Enabled         bool       `json:"enabled"`
	SecretRotatedAt *time.Time `json:"secret_rotated_at,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

func toEndpointView(ep storage.Endpoint) EndpointView {
	return EndpointView{
		ID:              ep.ID.String(),
		TenantID:        ep.TenantID.String(),
		URL:             ep.URL,
		KeyHint:         signing.MaskSecret(ep.SigningCurrent),
		MaxRetries:      ep.MaxRetries,
		TimeoutMS:       ep.TimeoutMS,
		Enabled:         ep.Enabled,
		SecretRotatedAt: ep.SecretRotatedAt,
		CreatedAt:       ep.CreatedAt,
		UpdatedAt:       ep.UpdatedAt,
	}
}

// EventView represents an event in HTTP responses.
type EventView struct {
	ID             string          `json:"id"`
	TenantID       string          `json:"tenant_id"`
	EndpointID     string          `json:"endpoint_id"`
	EventType      string          `json:"event_type"`
	IdempotencyKey string          `json:"idempotency_key"`
	Payload        json.RawMessage `json:"payload"`
	Status         string          `json:"status"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	LastError      string          `json:"last_error,omitempty"`
	NextAttemptAt  time.Time       `json:"next_attempt_at"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

func toEventView(ev storage.Event) EventView {
	return EventView{
		ID:             ev.ID.String(),
		TenantID:       ev.TenantID.String(),
		EndpointID:     ev.EndpointID.String(),
		EventType:      ev.EventType,
		IdempotencyKey: ev.IdempotencyKey,
		Payload:        ev.Payload,
		Status:         ev.Status,
		Attempts:       ev.Attempts,
		MaxAttempts:    ev.MaxAttempts,
		LastError:      ev.LastError,
		NextAttemptAt:  ev.NextAttemptAt,
		CreatedAt:      ev.CreatedAt,
		UpdatedAt:      ev.UpdatedAt,
	}
}

// AttemptView represents a delivery attempt in HTTP responses.
type AttemptView struct {
	ID              int64     `json:"id"`
	EventID         string    `json:"event_id"`
	AttemptNumber   int       `json:"attempt_number"`
	StatusCode      int       `json:"status_code"`
	LatencyMS       int       `json:"latency_ms"`
	ResponseSnippet string    `json:"response_snippet,omitempty"`
	ErrorMessage    string    `json:"error_message,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

// DLQView represents a dead-letter entry in HTTP responses.
type DLQView struct {
	ID          string     `json:"id"`
	EventID     string     `json:"event_id"`
	TenantID    string     `json:"tenant_id"`
	EndpointID  string     `json:"endpoint_id"`
	Reason      string     `json:"reason"`
	ReplayCount int        `json:"replay_count"`
	ReplayedAt  *time.Time `json:"replayed_at,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
}

func toDLQView(e storage.DLQEntry) DLQView {
	return DLQView{
		ID:          e.ID.String(),
		EventID:     e.EventID.String(),
		TenantID:    e.TenantID.String(),
		EndpointID:  e.EndpointID.String(),
		Reason:      e.Reason,
		ReplayCount: e.ReplayCount,
		ReplayedAt:  e.ReplayedAt,
		CreatedAt:   e.CreatedAt,
	}
}

// NewHTTPHandler constructs the REST API http.Handler with auth, rate limiting, and security headers.
func NewHTTPHandler(svc *Service) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "version": version.Version})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := svc.Ready(r.Context()); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready", "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(svc.metrics.Registry, promhttp.HandlerOpts{}))

	mux.HandleFunc("POST /api/v1/verify-signature", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Keys      []string `json:"keys"`
			Signature string   `json:"signature"`
			Payload   string   `json:"payload"`
		}
		if err := decodeJSON(r, &req); err != nil {
			writeErr(w, err)
			return
		}
		err := svc.VerifySignature(req.Keys, req.Signature, []byte(req.Payload))
		if err != nil {
			writeJSON(w, http.StatusOK, map[string]any{"valid": false, "reason": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"valid": true})
	})

	authed := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			rawKey := extractBearer(r.Header.Get("Authorization"))
			tenant, rlRes, err := svc.Authenticate(r.Context(), rawKey)
			if rlRes.Limit > 0 {
				w.Header().Set("X-RateLimit-Limit", strconv.Itoa(rlRes.Limit))
				w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(rlRes.Remaining))
			}
			if err != nil {
				var rle RateLimitError
				if errors.As(err, &rle) {
					secs := int(rle.Result.RetryAfter.Seconds())
					if secs < 1 {
						secs = 1
					}
					w.Header().Set("Retry-After", strconv.Itoa(secs))
				}
				writeErr(w, err)
				return
			}
			ctx := context.WithValue(r.Context(), tenantCtxKey, tenant)
			h(w, r.WithContext(ctx))
		}
	}

	mux.HandleFunc("POST /api/v1/endpoints", authed(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			URL        string `json:"url"`
			MaxRetries int    `json:"max_retries"`
			TimeoutMS  int    `json:"timeout_ms"`
		}
		if err := decodeJSON(r, &req); err != nil {
			writeErr(w, err)
			return
		}
		ep, keyOnce, err := svc.CreateEndpoint(r.Context(), tenantFromCtx(r.Context()), req.URL, req.MaxRetries, req.TimeoutMS)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{
			"endpoint":         toEndpointView(ep),
			"signing_key_once": keyOnce,
		})
	}))

	mux.HandleFunc("GET /api/v1/endpoints", authed(func(w http.ResponseWriter, r *http.Request) {
		limit, offset := parsePagination(r)
		eps, err := svc.ListEndpoints(r.Context(), tenantFromCtx(r.Context()), limit, offset)
		if err != nil {
			writeErr(w, err)
			return
		}
		views := make([]EndpointView, 0, len(eps))
		for _, ep := range eps {
			views = append(views, toEndpointView(ep))
		}
		writeJSON(w, http.StatusOK, map[string]any{"endpoints": views})
	}))

	mux.HandleFunc("GET /api/v1/endpoints/{id}", authed(func(w http.ResponseWriter, r *http.Request) {
		ep, err := svc.GetEndpoint(r.Context(), tenantFromCtx(r.Context()), r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"endpoint": toEndpointView(ep)})
	}))

	mux.HandleFunc("POST /api/v1/endpoints/{id}/rotate-secret", authed(func(w http.ResponseWriter, r *http.Request) {
		ep, keyOnce, err := svc.RotateEndpointSecret(r.Context(), tenantFromCtx(r.Context()), r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"endpoint":         toEndpointView(ep),
			"signing_key_once": keyOnce,
			"rotated_at":       ep.SecretRotatedAt,
		})
	}))

	mux.HandleFunc("GET /api/v1/endpoints/{id}/circuit", authed(func(w http.ResponseWriter, r *http.Request) {
		snap, err := svc.GetCircuitState(r.Context(), tenantFromCtx(r.Context()), r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"endpoint_id":           snap.EndpointID,
			"state":                 snap.State,
			"consecutive_failures":  snap.ConsecutiveFailures,
			"consecutive_successes": snap.ConsecutiveSuccesses,
			"opened_until":          snap.OpenedUntil,
		})
	}))

	mux.HandleFunc("POST /api/v1/events", authed(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			EndpointID     string          `json:"endpoint_id"`
			EventType      string          `json:"event_type"`
			IdempotencyKey string          `json:"idempotency_key"`
			Payload        json.RawMessage `json:"payload"`
		}
		if err := decodeJSON(r, &req); err != nil {
			writeErr(w, err)
			return
		}
		idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		if idemKey == "" {
			idemKey = req.IdempotencyKey
		}
		ev, dedup, err := svc.PublishEvent(r.Context(), tenantFromCtx(r.Context()), req.EndpointID, req.EventType, idemKey, req.Payload)
		if err != nil {
			writeErr(w, err)
			return
		}
		status := http.StatusAccepted
		if dedup {
			status = http.StatusOK
		}
		writeJSON(w, status, map[string]any{"event": toEventView(ev), "deduplicated": dedup})
	}))

	mux.HandleFunc("GET /api/v1/deliveries", authed(func(w http.ResponseWriter, r *http.Request) {
		limit, offset := parsePagination(r)
		q := r.URL.Query()
		evs, err := svc.ListDeliveries(r.Context(), tenantFromCtx(r.Context()), q.Get("endpoint_id"), q.Get("status"), limit, offset)
		if err != nil {
			writeErr(w, err)
			return
		}
		views := make([]EventView, 0, len(evs))
		for _, ev := range evs {
			views = append(views, toEventView(ev))
		}
		writeJSON(w, http.StatusOK, map[string]any{"deliveries": views})
	}))

	mux.HandleFunc("GET /api/v1/deliveries/{id}", authed(func(w http.ResponseWriter, r *http.Request) {
		ev, atts, err := svc.GetDelivery(r.Context(), tenantFromCtx(r.Context()), r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		attViews := make([]AttemptView, 0, len(atts))
		for _, a := range atts {
			attViews = append(attViews, AttemptView{
				ID:              a.ID,
				EventID:         a.EventID.String(),
				AttemptNumber:   a.AttemptNumber,
				StatusCode:      a.StatusCode,
				LatencyMS:       a.LatencyMS,
				ResponseSnippet: a.ResponseSnippet,
				ErrorMessage:    a.ErrorMessage,
				CreatedAt:       a.CreatedAt,
			})
		}
		writeJSON(w, http.StatusOK, map[string]any{"event": toEventView(ev), "attempts": attViews})
	}))

	mux.HandleFunc("GET /api/v1/dlq", authed(func(w http.ResponseWriter, r *http.Request) {
		limit, offset := parsePagination(r)
		onlyUnreplayed := strings.EqualFold(r.URL.Query().Get("only_unreplayed"), "true")
		entries, err := svc.ListDLQ(r.Context(), tenantFromCtx(r.Context()), onlyUnreplayed, limit, offset)
		if err != nil {
			writeErr(w, err)
			return
		}
		views := make([]DLQView, 0, len(entries))
		for _, e := range entries {
			views = append(views, toDLQView(e))
		}
		writeJSON(w, http.StatusOK, map[string]any{"entries": views})
	}))

	mux.HandleFunc("POST /api/v1/dlq/{event_id}/replay", authed(func(w http.ResponseWriter, r *http.Request) {
		entry, ev, err := svc.ReplayDLQ(r.Context(), tenantFromCtx(r.Context()), r.PathValue("event_id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"entry": toDLQView(entry), "event": toEventView(ev)})
	}))

	mux.HandleFunc("POST /api/v1/dlq/replay-bulk", authed(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			EndpointID string `json:"endpoint_id"`
			Limit      int    `json:"limit"`
		}
		if r.Body != nil && r.ContentLength != 0 {
			if err := decodeJSON(r, &req); err != nil {
				writeErr(w, err)
				return
			}
		}
		evs, err := svc.ReplayDLQBulk(r.Context(), tenantFromCtx(r.Context()), req.EndpointID, req.Limit)
		if err != nil {
			writeErr(w, err)
			return
		}
		ids := make([]string, 0, len(evs))
		for _, ev := range evs {
			ids = append(ids, ev.ID.String())
		}
		writeJSON(w, http.StatusOK, map[string]any{"replayed_count": len(ids), "event_ids": ids})
	}))

	return withSecurityHeaders(mux)
}

func withSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

func extractBearer(hdr string) string {
	parts := strings.SplitN(strings.TrimSpace(hdr), " ", 2)
	if len(parts) == 2 && strings.EqualFold(parts[0], "bearer") {
		return strings.TrimSpace(parts[1])
	}
	return ""
}

func parsePagination(r *http.Request) (int, int) {
	limit := 50
	offset := 0
	if v, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && v > 0 {
		if v > 100 {
			v = 100
		}
		limit = v
	}
	if v, err := strconv.Atoi(r.URL.Query().Get("offset")); err == nil && v >= 0 {
		offset = v
	}
	return limit, offset
}

func decodeJSON(r *http.Request, dst any) error {
	defer func() { _ = r.Body.Close() }()
	dec := json.NewDecoder(io.LimitReader(r.Body, 512*1024))
	if err := dec.Decode(dst); err != nil {
		return errors.Join(ErrInvalidArgument, err)
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrUnauthorized):
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
	case errors.Is(err, ErrRateLimited):
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "rate limit exceeded"})
	case errors.Is(err, ErrInvalidArgument):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	case errors.Is(err, storage.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
	}
}
