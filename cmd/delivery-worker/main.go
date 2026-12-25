package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AzizGharbi07/hookrelay/internal/circuitbreaker"
	"github.com/AzizGharbi07/hookrelay/internal/config"
	"github.com/AzizGharbi07/hookrelay/internal/observability"
	"github.com/AzizGharbi07/hookrelay/internal/queue"
	"github.com/AzizGharbi07/hookrelay/internal/ratelimit"
	"github.com/AzizGharbi07/hookrelay/internal/retry"
	"github.com/AzizGharbi07/hookrelay/internal/security"
	"github.com/AzizGharbi07/hookrelay/internal/storage"
	"github.com/AzizGharbi07/hookrelay/internal/version"
	"github.com/AzizGharbi07/hookrelay/internal/worker"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load("delivery-worker")
	if err != nil {
		return err
	}
	logger := observability.NewLogger(cfg.ServiceName, cfg.LogLevel, os.Stdout)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := observability.InitTracing(ctx, cfg.ServiceName, version.Version, cfg.OTLPEndpoint)
	if err != nil {
		return fmt.Errorf("init tracing: %w", err)
	}
	defer func() { _ = shutdownTrace(context.Background()) }()

	metrics := observability.NewMetrics()

	pgStore, err := storage.NewPostgresStore(ctx, cfg.PostgresDSN)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pgStore.Close()

	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	defer func() { _ = rdb.Close() }()

	nq, err := queue.NewNATSQueue(ctx, cfg.NATSURL)
	if err != nil {
		return fmt.Errorf("connect nats jetstream: %w", err)
	}
	defer nq.Close()

	limiter := ratelimit.NewRedisLimiter(rdb, "")
	breaker := circuitbreaker.NewRedisBreaker(rdb, circuitbreaker.Config{
		FailureThreshold:  cfg.CircuitFailThresh,
		Cooldown:          cfg.CircuitCooldown,
		HalfOpenMaxProbes: cfg.CircuitHalfOpenMax,
		SuccessThreshold:  cfg.CircuitSuccessThres,
		OnTransition: func(epID string, from, to circuitbreaker.State) {
			metrics.CircuitTransitions.WithLabelValues(string(from), string(to)).Inc()
			metrics.CircuitState.WithLabelValues(epID).Set(to.Numeric())
		},
	}, "")

	w := worker.New(pgStore, nq, limiter, breaker, metrics, logger, worker.Config{
		Concurrency:  cfg.WorkerConcurrency,
		ConsumerName: cfg.NATSConsumerName,
		RetryPolicy: retry.Policy{
			BaseDelay:   cfg.RetryBaseDelay,
			MaxDelay:    cfg.RetryMaxDelay,
			MaxAttempts: cfg.DefaultMaxRetries,
		},
		SSRFPolicy: security.SSRFPolicy{
			AllowPrivateTargets: cfg.AllowPrivateTargets,
			AllowHTTPTargets:    cfg.AllowHTTPTargets,
			AllowedCIDRs:        cfg.AllowedCIDRs,
		},
		CircuitCool:    cfg.CircuitCooldown,
		DefaultTimeout: cfg.DefaultTimeout,
	})

	opsMux := http.NewServeMux()
	opsMux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode(map[string]string{"status": "ok", "version": version.Version})
	})
	opsMux.HandleFunc("GET /readyz", func(rw http.ResponseWriter, r *http.Request) {
		if err := pgStore.Ping(r.Context()); err != nil {
			http.Error(rw, err.Error(), http.StatusServiceUnavailable)
			return
		}
		if err := nq.Ping(); err != nil {
			http.Error(rw, err.Error(), http.StatusServiceUnavailable)
			return
		}
		rw.WriteHeader(http.StatusOK)
	})
	opsMux.Handle("GET /metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))

	opsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           opsMux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("worker metrics/health server starting", "addr", cfg.MetricsAddr)
		if err := opsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("ops server failed", "error", err)
		}
	}()

	logger.Info("delivery worker started", "concurrency", cfg.WorkerConcurrency, "consumer", cfg.NATSConsumerName)
	if err := w.Run(ctx); err != nil {
		logger.Error("worker stopped with error", "error", err)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = opsSrv.Shutdown(shutdownCtx)
	return nil
}
