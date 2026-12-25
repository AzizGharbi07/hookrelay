package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AzizGharbi07/hookrelay/internal/api"
	"github.com/AzizGharbi07/hookrelay/internal/circuitbreaker"
	"github.com/AzizGharbi07/hookrelay/internal/config"
	"github.com/AzizGharbi07/hookrelay/internal/observability"
	"github.com/AzizGharbi07/hookrelay/internal/queue"
	"github.com/AzizGharbi07/hookrelay/internal/ratelimit"
	"github.com/AzizGharbi07/hookrelay/internal/security"
	"github.com/AzizGharbi07/hookrelay/internal/storage"
	"github.com/AzizGharbi07/hookrelay/internal/version"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

func main() {
	cfg, err := config.Load("ingest-api")
	if err != nil {
		panic(err)
	}
	logger := observability.NewLogger(cfg.ServiceName, cfg.LogLevel, os.Stdout)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := observability.InitTracing(ctx, cfg.ServiceName, version.Version, cfg.OTLPEndpoint)
	if err != nil {
		logger.Error("init tracing failed", "error", err)
		os.Exit(1)
	}
	defer func() { _ = shutdownTrace(context.Background()) }()

	metrics := observability.NewMetrics()

	pgStore, err := storage.NewPostgresStore(ctx, cfg.PostgresDSN)
	if err != nil {
		logger.Error("connect postgres failed", "error", err)
		os.Exit(1)
	}
	defer pgStore.Close()

	if cfg.AutoMigrate {
		if err := pgStore.Migrate(ctx); err != nil {
			logger.Error("run database migrations failed", "error", err)
			os.Exit(1)
		}
		logger.Info("database migrations applied")
	}

	if cfg.BootstrapAPIKey != "" {
		hash := security.HashAPIKey(cfg.BootstrapAPIKey)
		t, err := pgStore.EnsureTenant(ctx, cfg.BootstrapTenant, hash, cfg.DefaultTenantRPS, cfg.DefaultTenantBurst)
		if err != nil {
			logger.Error("seed bootstrap tenant failed", "error", err)
			os.Exit(1)
		}
		logger.Info("bootstrap tenant ready", "tenant", t.Name, "tenant_id", t.ID.String())
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	defer func() { _ = rdb.Close() }()
	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Warn("redis ping failed at startup", "error", err)
	}

	nq, err := queue.NewNATSQueue(ctx, cfg.NATSURL)
	if err != nil {
		logger.Error("connect nats jetstream failed", "error", err)
		os.Exit(1)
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

	svc := api.NewService(api.ServiceOptions{
		Store:   pgStore,
		Queue:   nq,
		Limiter: limiter,
		Breaker: breaker,
		SSRFPolicy: security.SSRFPolicy{
			AllowPrivateTargets: cfg.AllowPrivateTargets,
			AllowHTTPTargets:    cfg.AllowHTTPTargets,
			AllowedCIDRs:        cfg.AllowedCIDRs,
		},
		Metrics:        metrics,
		Logger:         logger,
		DefaultRetries: cfg.DefaultMaxRetries,
		DefaultTimeout: cfg.DefaultTimeout,
		ReplayTol:      cfg.ReplayTolerance,
	})

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.NewHTTPHandler(svc),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))
	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           metricsMux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Error("listen grpc failed", "addr", cfg.GRPCAddr, "error", err)
		os.Exit(1)
	}
	grpcSrv := api.NewGRPCServer(svc)

	go func() {
		logger.Info("http server starting", "addr", cfg.HTTPAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "error", err)
			stop()
		}
	}()
	go func() {
		logger.Info("metrics server starting", "addr", cfg.MetricsAddr)
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server failed", "error", err)
		}
	}()
	go func() {
		logger.Info("grpc server starting", "addr", cfg.GRPCAddr)
		if err := grpcSrv.Serve(grpcLis); err != nil {
			logger.Error("grpc server failed", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down ingest-api")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	grpcSrv.GracefulStop()
	_ = httpSrv.Shutdown(shutdownCtx)
	_ = metricsSrv.Shutdown(shutdownCtx)
}
