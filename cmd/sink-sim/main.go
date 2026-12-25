package main

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AzizGharbi07/hookrelay/internal/signing"
)

type stats struct {
	received  atomic.Int64
	verified  atomic.Int64
	failed    atomic.Int64
	sigFailed atomic.Int64
	mu        sync.Mutex
	lastID    string
}

func main() {
	addr := envOr("SINK_ADDR", ":8081")
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "sink-sim")
	st := &stats{}
	rngMu := sync.Mutex{}
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	record := func(r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 512*1024))
		_ = r.Body.Close()
		st.received.Add(1)
		if id := r.Header.Get(signing.HeaderWebhookID); id != "" {
			st.mu.Lock()
			st.lastID = id
			st.mu.Unlock()
		}
		if key := r.URL.Query().Get("verify_key"); key != "" {
			keys := strings.Split(key, ",")
			if err := signing.Verify(keys, r.Header.Get(signing.HeaderSignature), body, time.Now().UTC(), 5*time.Minute); err == nil {
				st.verified.Add(1)
			} else {
				st.sigFailed.Add(1)
			}
		} else if r.Header.Get(signing.HeaderSignature) != "" {
			st.verified.Add(1)
		}
	}

	mux.HandleFunc("POST /webhook/ok", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"accepted":true}`))
	})

	mux.HandleFunc("POST /webhook/fail", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		st.failed.Add(1)
		code := http.StatusInternalServerError
		if q := r.URL.Query().Get("status"); q != "" {
			if parsed, err := strconv.Atoi(q); err == nil && parsed >= 400 && parsed <= 599 {
				code = parsed
			}
		}
		w.WriteHeader(code)
		_, _ = w.Write([]byte(`{"error":"simulated failure"}`))
	})

	mux.HandleFunc("POST /webhook/flaky", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		failRate := 0.5
		if q := r.URL.Query().Get("fail_rate"); q != "" {
			if parsed, err := strconv.ParseFloat(q, 64); err == nil && parsed >= 0 && parsed <= 1 {
				failRate = parsed
			}
		}
		rngMu.Lock()
		roll := rng.Float64()
		rngMu.Unlock()
		if roll < failRate {
			st.failed.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"flaky failure"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"accepted":true}`))
	})

	mux.HandleFunc("POST /webhook/slow", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		ms := 250
		if q := r.URL.Query().Get("delay_ms"); q != "" {
			if parsed, err := strconv.Atoi(q); err == nil && parsed >= 0 && parsed <= 10000 {
				ms = parsed
			}
		}
		time.Sleep(time.Duration(ms) * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"accepted":true}`))
	})

	mux.HandleFunc("POST /webhook/ratelimit", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		st.failed.Add(1)
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"slow down"}`))
	})

	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		st.mu.Lock()
		last := st.lastID
		st.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"received":           st.received.Load(),
			"verified":           st.verified.Load(),
			"failed":             st.failed.Load(),
			"signature_failures": st.sigFailed.Load(),
			"last_webhook_id":    last,
		})
	})

	mux.HandleFunc("POST /reset", func(w http.ResponseWriter, _ *http.Request) {
		st.received.Store(0)
		st.verified.Store(0)
		st.failed.Store(0)
		st.sigFailed.Store(0)
		st.mu.Lock()
		st.lastID = ""
		st.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	logger.Info("sink-sim listening", "addr", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("sink-sim failed", "error", err)
		os.Exit(1)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
