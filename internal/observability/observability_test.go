package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func TestNewMetricsRegistersExpectedFamilies(t *testing.T) {
	m := NewMetrics()
	m.EventsIngested.WithLabelValues("t1", "accepted").Inc()
	m.Deliveries.WithLabelValues("success", HTTPClass(200)).Inc()
	m.DeliveryDuration.Observe(0.042)
	m.Retries.WithLabelValues("http_5xx").Inc()
	m.DLQ.WithLabelValues("max_attempts").Inc()
	m.RateLimited.WithLabelValues("ingest").Inc()
	m.CircuitState.WithLabelValues("ep-1").Set(2)
	m.CircuitTransitions.WithLabelValues("closed", "open").Inc()

	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather() error: %v", err)
	}
	seen := make(map[string]bool, len(families))
	for _, f := range families {
		seen[f.GetName()] = true
	}
	want := []string{
		"hookrelay_events_ingested_total",
		"hookrelay_deliveries_total",
		"hookrelay_delivery_duration_seconds",
		"hookrelay_retries_total",
		"hookrelay_dlq_total",
		"hookrelay_rate_limited_total",
		"hookrelay_circuit_state",
		"hookrelay_circuit_transitions_total",
	}
	for _, name := range want {
		if !seen[name] {
			t.Errorf("missing metric family %q", name)
		}
	}
}

func TestLoggerWithTraceIncludesIDs(t *testing.T) {
	var buf bytes.Buffer
	base := NewLogger("ingest-api", "debug", &buf)

	tid, _ := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	sid, _ := trace.SpanIDFromHex("0102030405060708")
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
	}))

	LoggerWithTrace(ctx, base).Info("hello")

	var row map[string]any
	if err := json.Unmarshal(buf.Bytes(), &row); err != nil {
		t.Fatalf("invalid json log: %v (%s)", err, buf.String())
	}
	if row["trace_id"] != tid.String() || row["span_id"] != sid.String() {
		t.Fatalf("missing trace/span IDs in log: %v", row)
	}
}

func TestInitTracingNoop(t *testing.T) {
	shutdown, err := InitTracing(context.Background(), "ingest-api", "0.1.0", "")
	if err != nil {
		t.Fatalf("InitTracing() error: %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown() error: %v", err)
	}
}

func TestHTTPClass(t *testing.T) {
	cases := map[int]string{
		0:   "network_error",
		-1:  "network_error",
		200: "2xx",
		204: "2xx",
		302: "3xx",
		400: "4xx",
		429: "4xx",
		500: "5xx",
		503: "5xx",
	}
	for code, want := range cases {
		if got := HTTPClass(code); got != want {
			t.Errorf("HTTPClass(%d) = %q, want %q", code, got, want)
		}
	}
}
