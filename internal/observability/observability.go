package observability

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// NewLogger builds a structured JSON slog.Logger configured with the given level.
func NewLogger(serviceName, level string, out io.Writer) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	handler := slog.NewJSONHandler(out, &slog.HandlerOptions{Level: lvl})
	return slog.New(handler).With("service", serviceName)
}

// LoggerWithTrace returns a logger enriched with OpenTelemetry trace/span IDs if present.
func LoggerWithTrace(ctx context.Context, base *slog.Logger) *slog.Logger {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return base
	}
	return base.With(
		"trace_id", sc.TraceID().String(),
		"span_id", sc.SpanID().String(),
	)
}

// InitTracing configures OpenTelemetry tracing. When otlpEndpoint is empty,
// a noop provider is registered so tests and local runs incur zero overhead.
func InitTracing(ctx context.Context, serviceName, version, otlpEndpoint string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	if strings.TrimSpace(otlpEndpoint) == "" {
		otel.SetTracerProvider(noop.NewTracerProvider())
		return func(context.Context) error { return nil }, nil
	}

	endpoint := strings.TrimPrefix(strings.TrimPrefix(otlpEndpoint, "http://"), "https://")
	exporter, err := otlptracegrpc.New(
		ctx,
		otlptracegrpc.WithEndpoint(endpoint),
		otlptracegrpc.WithInsecure(),
	)
	if err != nil {
		return nil, fmt.Errorf("create otlp trace exporter: %w", err)
	}

	res, err := resource.New(
		ctx,
		resource.WithAttributes(
			semconv.ServiceName(serviceName),
			semconv.ServiceVersion(version),
		),
	)
	if err != nil {
		_ = exporter.Shutdown(ctx)
		return nil, fmt.Errorf("create otel resource: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)

	return func(shutdownCtx context.Context) error {
		ctx, cancel := context.WithTimeout(shutdownCtx, 5*time.Second)
		defer cancel()
		return tp.Shutdown(ctx)
	}, nil
}

// Metrics holds all Prometheus metrics on an isolated Registry.
type Metrics struct {
	Registry *prometheus.Registry

	EventsIngested     *prometheus.CounterVec
	Deliveries         *prometheus.CounterVec
	DeliveryDuration   prometheus.Histogram
	Retries            *prometheus.CounterVec
	DLQ                *prometheus.CounterVec
	RateLimited        *prometheus.CounterVec
	CircuitState       *prometheus.GaugeVec
	CircuitTransitions *prometheus.CounterVec
}

// NewMetrics constructs and registers all hookrelay Prometheus metrics.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		Registry: reg,
		EventsIngested: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_events_ingested_total",
			Help: "Total webhook events accepted or deduplicated by the ingest API.",
		}, []string{"tenant", "result"}),
		Deliveries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_deliveries_total",
			Help: "Total webhook delivery attempts by outcome and HTTP status class.",
		}, []string{"status", "http_class"}),
		DeliveryDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "hookrelay_delivery_duration_seconds",
			Help:    "Outbound webhook HTTP delivery latency in seconds.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}),
		Retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_retries_total",
			Help: "Total webhook retries scheduled by reason.",
		}, []string{"reason"}),
		DLQ: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_dlq_total",
			Help: "Total webhook events routed to the dead-letter queue by reason.",
		}, []string{"reason"}),
		RateLimited: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_rate_limited_total",
			Help: "Total requests or deliveries throttled by the token-bucket rate limiter.",
		}, []string{"scope"}),
		CircuitState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "hookrelay_circuit_state",
			Help: "Current circuit breaker state per endpoint (0=closed, 1=half_open, 2=open).",
		}, []string{"endpoint_id"}),
		CircuitTransitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_circuit_transitions_total",
			Help: "Total circuit breaker state transitions.",
		}, []string{"from", "to"}),
	}

	reg.MustRegister(
		m.EventsIngested,
		m.Deliveries,
		m.DeliveryDuration,
		m.Retries,
		m.DLQ,
		m.RateLimited,
		m.CircuitState,
		m.CircuitTransitions,
	)

	return m
}

// HTTPClass buckets an HTTP status code into 2xx/3xx/4xx/5xx/network_error.
func HTTPClass(status int) string {
	switch {
	case status <= 0:
		return "network_error"
	case status < 300:
		return "2xx"
	case status < 400:
		return "3xx"
	case status < 500:
		return "4xx"
	default:
		return "5xx"
	}
}
