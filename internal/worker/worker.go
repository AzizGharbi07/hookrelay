package worker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/AzizGharbi07/hookrelay/internal/circuitbreaker"
	"github.com/AzizGharbi07/hookrelay/internal/observability"
	"github.com/AzizGharbi07/hookrelay/internal/queue"
	"github.com/AzizGharbi07/hookrelay/internal/ratelimit"
	"github.com/AzizGharbi07/hookrelay/internal/retry"
	"github.com/AzizGharbi07/hookrelay/internal/security"
	"github.com/AzizGharbi07/hookrelay/internal/signing"
	"github.com/AzizGharbi07/hookrelay/internal/storage"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
)

const maxSnippetBytes = 1024

// Config holds delivery worker runtime settings.
type Config struct {
	Concurrency    int
	ConsumerName   string
	RetryPolicy    retry.Policy
	SSRFPolicy     security.SSRFPolicy
	CircuitCool    time.Duration
	DefaultTimeout time.Duration
	NowFn          func() time.Time
}

// Worker consumes delivery jobs from Queue, signs payloads, enforces SSRF/rate-limit/circuit-breaker
// guards, executes HTTP POST deliveries, and schedules retries or DLQ moves.
type Worker struct {
	store   storage.Store
	queue   queue.Queue
	limiter ratelimit.Limiter
	breaker circuitbreaker.Breaker
	metrics *observability.Metrics
	logger  *slog.Logger
	client  *http.Client
	cfg     Config

	rngMu sync.Mutex
	rng   *rand.Rand
}

// New constructs a Worker with a DNS-pinned SSRF-safe HTTP client.
func New(
	store storage.Store,
	q queue.Queue,
	limiter ratelimit.Limiter,
	breaker circuitbreaker.Breaker,
	metrics *observability.Metrics,
	logger *slog.Logger,
	cfg Config,
) *Worker {
	if cfg.Concurrency < 1 {
		cfg.Concurrency = 8
	}
	if cfg.ConsumerName == "" {
		cfg.ConsumerName = "hookrelay-delivery-workers"
	}
	if cfg.DefaultTimeout <= 0 {
		cfg.DefaultTimeout = 10 * time.Second
	}
	if cfg.CircuitCool <= 0 {
		cfg.CircuitCool = 15 * time.Second
	}
	if cfg.NowFn == nil {
		cfg.NowFn = time.Now
	}
	if metrics == nil {
		metrics = observability.NewMetrics()
	}
	if logger == nil {
		logger = observability.NewLogger("delivery-worker", "info", io.Discard)
	}

	return &Worker{
		store:   store,
		queue:   q,
		limiter: limiter,
		breaker: breaker,
		metrics: metrics,
		logger:  logger,
		client:  security.NewSafeHTTPClient(cfg.DefaultTimeout, cfg.SSRFPolicy),
		cfg:     cfg,
		rng:     rand.New(rand.NewSource(time.Now().UnixNano())), // #nosec G404 -- non-cryptographic jitter
	}
}

// Run blocks until ctx is cancelled, consuming delivery tasks concurrently.
func (w *Worker) Run(ctx context.Context) error {
	return w.queue.ConsumeDeliveries(ctx, w.cfg.ConsumerName, w.cfg.Concurrency, w.HandleTask)
}

// HandleTask executes the full reliability pipeline for a single delivery job.
func (w *Worker) HandleTask(ctx context.Context, task queue.DeliveryTask) {
	msg := task.Message()
	tr := otel.Tracer("hookrelay/worker")
	ctx, span := tr.Start(ctx, "webhook.deliver")
	defer span.End()

	span.SetAttributes(
		attribute.String("hookrelay.event_id", msg.EventID),
		attribute.String("hookrelay.endpoint_id", msg.EndpointID),
	)
	log := observability.LoggerWithTrace(ctx, w.logger)

	evID, err := uuid.Parse(msg.EventID)
	if err != nil {
		_ = task.Term()
		return
	}

	ev, err := w.store.GetEventForDelivery(ctx, evID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			_ = task.Ack()
			return
		}
		log.Error("load event failed", "event_id", msg.EventID, "error", err)
		_ = task.NakWithDelay(time.Second)
		return
	}

	if ev.Status == storage.StatusDelivered || ev.Status == storage.StatusDeadLetter {
		_ = task.Ack()
		return
	}

	ep, err := w.store.GetEndpointForDelivery(ctx, ev.EndpointID)
	if err != nil {
		log.Error("load endpoint failed", "endpoint_id", ev.EndpointID.String(), "error", err)
		_ = task.Ack()
		return
	}
	if !ep.Enabled {
		_ = task.Ack()
		return
	}

	// 1. Circuit breaker guard (does not consume retry budget when OPEN).
	cbState, allowed, err := w.breaker.Allow(ctx, ep.ID.String())
	if err != nil {
		log.Warn("circuit breaker check failed, failing open", "error", err)
		allowed = true
	} else {
		w.metrics.CircuitState.WithLabelValues(ep.ID.String()).Set(cbState.Numeric())
	}
	if !allowed {
		delay := w.cfg.CircuitCool / 2
		if delay < 200*time.Millisecond {
			delay = 200 * time.Millisecond
		}
		w.metrics.Retries.WithLabelValues("circuit_open").Inc()
		log.Info("delivery deferred by open circuit", "endpoint_id", ep.ID.String(), "delay_ms", delay.Milliseconds())
		_ = task.NakWithDelay(delay)
		return
	}

	// 2. Per-tenant Redis token-bucket rate limit (does not consume retry budget).
	tenant, err := w.store.GetTenantByID(ctx, ev.TenantID)
	if err == nil && w.limiter != nil {
		res, lerr := w.limiter.Allow(ctx, tenant.ID.String(), tenant.RateLimitRPS, tenant.RateLimitBurst)
		if lerr != nil {
			log.Warn("rate limiter check failed, failing open", "error", lerr)
		} else if !res.Allowed {
			w.metrics.RateLimited.WithLabelValues("delivery").Inc()
			delay := res.RetryAfter
			if delay < 50*time.Millisecond {
				delay = 50 * time.Millisecond
			}
			_ = task.NakWithDelay(delay)
			return
		}
	}

	// 3. Execute signed outbound HTTP POST.
	attemptNum := ev.Attempts + 1
	maxAttempts := ev.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = w.cfg.RetryPolicy.MaxAttempts
	}
	if maxAttempts < 1 {
		maxAttempts = 5
	}

	now := w.cfg.NowFn()
	sigHeader := signing.Sign(ep.SigningCurrent, now, ev.Payload)

	reqCtx := ctx
	var cancel context.CancelFunc
	if ep.TimeoutMS > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, time.Duration(ep.TimeoutMS)*time.Millisecond)
	} else {
		reqCtx, cancel = context.WithTimeout(ctx, w.cfg.DefaultTimeout)
	}
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, ep.URL, bytes.NewReader(ev.Payload))
	if err != nil {
		w.routeToDLQ(ctx, task, storage.DeliveryAttempt{
			EventID:       ev.ID,
			TenantID:      ev.TenantID,
			EndpointID:    ep.ID,
			AttemptNumber: attemptNum,
			ErrorMessage:  err.Error(),
		}, "invalid_url")
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "HookRelay/1.0")
	req.Header.Set(signing.HeaderWebhookID, ev.ID.String())
	req.Header.Set(signing.HeaderTimestamp, strconv.FormatInt(now.Unix(), 10))
	req.Header.Set(signing.HeaderSignature, sigHeader)
	otel.GetTextMapPropagator().Inject(reqCtx, propagation.HeaderCarrier(req.Header))

	start := time.Now()
	resp, doErr := w.client.Do(req)
	latency := time.Since(start)
	w.metrics.DeliveryDuration.Observe(latency.Seconds())

	statusCode := 0
	var snippet string
	var retryAfter string
	if resp != nil {
		statusCode = resp.StatusCode
		retryAfter = resp.Header.Get("Retry-After")
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxSnippetBytes))
		snippet = string(body)
		_ = resp.Body.Close()
	}

	errMsg := ""
	if doErr != nil {
		errMsg = doErr.Error()
	}
	att := storage.DeliveryAttempt{
		EventID:         ev.ID,
		TenantID:        ev.TenantID,
		EndpointID:      ep.ID,
		AttemptNumber:   attemptNum,
		StatusCode:      statusCode,
		LatencyMS:       int(latency.Milliseconds()),
		ResponseSnippet: snippet,
		ErrorMessage:    errMsg,
	}

	// SSRF block is terminal — never retry an unsafe destination.
	if errors.Is(doErr, security.ErrSSRFBlocked) {
		w.metrics.Deliveries.WithLabelValues("blocked", observability.HTTPClass(0)).Inc()
		w.routeToDLQ(ctx, task, att, "ssrf_blocked")
		return
	}

	decision := retry.ClassifyHTTPStatus(statusCode, doErr)
	span.SetAttributes(
		attribute.Int("http.response.status_code", statusCode),
		attribute.String("hookrelay.decision", string(decision)),
	)

	switch decision {
	case retry.DecisionSuccess:
		if st, cerr := w.breaker.RecordSuccess(ctx, ep.ID.String()); cerr == nil {
			w.metrics.CircuitState.WithLabelValues(ep.ID.String()).Set(st.Numeric())
		}
		if err := w.store.RecordAttemptAndUpdateEvent(ctx, att, storage.StatusDelivered, now, ""); err != nil {
			log.Error("record success failed", "event_id", ev.ID.String(), "error", err)
			_ = task.NakWithDelay(time.Second)
			return
		}
		w.metrics.Deliveries.WithLabelValues("success", observability.HTTPClass(statusCode)).Inc()
		_ = task.Ack()

	case retry.DecisionTerminal:
		w.metrics.Deliveries.WithLabelValues("terminal", observability.HTTPClass(statusCode)).Inc()
		w.routeToDLQ(ctx, task, att, "http_4xx_terminal")

	default: // Retryable
		if st, cerr := w.breaker.RecordFailure(ctx, ep.ID.String()); cerr == nil {
			w.metrics.CircuitState.WithLabelValues(ep.ID.String()).Set(st.Numeric())
		}
		if attemptNum >= maxAttempts {
			w.metrics.Deliveries.WithLabelValues("dlq", observability.HTTPClass(statusCode)).Inc()
			w.routeToDLQ(ctx, task, att, "max_attempts_exceeded")
			return
		}

		delay := w.nextBackoff(attemptNum, retryAfter, now)
		reason := retry.RetryReason(statusCode, doErr)
		w.metrics.Deliveries.WithLabelValues("retry", observability.HTTPClass(statusCode)).Inc()
		w.metrics.Retries.WithLabelValues(reason).Inc()

		if err := w.store.RecordAttemptAndUpdateEvent(ctx, att, storage.StatusRetrying, now.Add(delay), errMsgOrStatus(errMsg, statusCode)); err != nil {
			log.Error("record retry failed", "event_id", ev.ID.String(), "error", err)
		}
		_ = task.NakWithDelay(delay)
	}
}

func (w *Worker) nextBackoff(attempt int, retryAfter string, now time.Time) time.Duration {
	w.rngMu.Lock()
	defer w.rngMu.Unlock()
	return w.cfg.RetryPolicy.NextDelay(attempt, retryAfter, now, w.rng)
}

func (w *Worker) routeToDLQ(ctx context.Context, task queue.DeliveryTask, att storage.DeliveryAttempt, reason string) {
	if _, err := w.store.MoveEventToDLQ(ctx, att, reason); err != nil {
		w.logger.Error("move to dlq failed", "event_id", att.EventID.String(), "error", err)
		_ = task.NakWithDelay(time.Second)
		return
	}
	w.metrics.DLQ.WithLabelValues(reason).Inc()
	_ = w.queue.PublishDLQ(ctx, queue.DLQMessage{
		EventID:    att.EventID.String(),
		TenantID:   att.TenantID.String(),
		EndpointID: att.EndpointID.String(),
		Reason:     reason,
		OccurredAt: w.cfg.NowFn().UTC(),
	})
	_ = task.Ack()
}

func errMsgOrStatus(errMsg string, status int) string {
	if errMsg != "" {
		return errMsg
	}
	return "http " + strconv.Itoa(status)
}
