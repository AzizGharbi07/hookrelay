package config

import (
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds runtime configuration for hookrelay services.
type Config struct {
	ServiceName string
	Environment string
	LogLevel    string

	HTTPAddr    string
	GRPCAddr    string
	MetricsAddr string

	PostgresDSN string
	AutoMigrate bool

	RedisAddr     string
	RedisPassword string
	RedisDB       int

	NATSURL          string
	NATSConsumerName string

	OTLPEndpoint string

	AllowPrivateTargets bool
	AllowHTTPTargets    bool
	AllowedCIDRs        []netip.Prefix

	DefaultMaxRetries   int
	DefaultTimeout      time.Duration
	RetryBaseDelay      time.Duration
	RetryMaxDelay       time.Duration
	ReplayTolerance     time.Duration
	WorkerConcurrency   int
	CircuitFailThresh   int
	CircuitCooldown     time.Duration
	CircuitHalfOpenMax  int
	CircuitSuccessThres int

	DefaultTenantRPS   float64
	DefaultTenantBurst int
	BootstrapAPIKey    string
	BootstrapTenant    string
}

// Load reads Config from environment variables with safe production defaults.
func Load(serviceName string) (Config, error) {
	cfg := Config{
		ServiceName:         envStr("HOOKRELAY_SERVICE_NAME", serviceName),
		Environment:         envStr("HOOKRELAY_ENV", "production"),
		LogLevel:            envStr("HOOKRELAY_LOG_LEVEL", "info"),
		HTTPAddr:            envStr("HOOKRELAY_HTTP_ADDR", ":8080"),
		GRPCAddr:            envStr("HOOKRELAY_GRPC_ADDR", ":9090"),
		MetricsAddr:         envStr("HOOKRELAY_METRICS_ADDR", ":9091"),
		PostgresDSN:         envStr("HOOKRELAY_POSTGRES_DSN", ""),
		AutoMigrate:         envBool("HOOKRELAY_AUTO_MIGRATE", true),
		RedisAddr:           envStr("HOOKRELAY_REDIS_ADDR", "localhost:6379"),
		RedisPassword:       envStr("HOOKRELAY_REDIS_PASSWORD", ""),
		RedisDB:             envInt("HOOKRELAY_REDIS_DB", 0),
		NATSURL:             envStr("HOOKRELAY_NATS_URL", "nats://localhost:4222"),
		NATSConsumerName:    envStr("HOOKRELAY_NATS_CONSUMER", "hookrelay-delivery-workers"),
		OTLPEndpoint:        envStr("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		AllowPrivateTargets: envBool("HOOKRELAY_ALLOW_PRIVATE_TARGETS", false),
		AllowHTTPTargets:    envBool("HOOKRELAY_ALLOW_HTTP_TARGETS", false),
		DefaultMaxRetries:   envInt("HOOKRELAY_DEFAULT_MAX_RETRIES", 5),
		DefaultTimeout:      envDuration("HOOKRELAY_DEFAULT_TIMEOUT", 10*time.Second),
		RetryBaseDelay:      envDuration("HOOKRELAY_RETRY_BASE_DELAY", 250*time.Millisecond),
		RetryMaxDelay:       envDuration("HOOKRELAY_RETRY_MAX_DELAY", 30*time.Second),
		ReplayTolerance:     envDuration("HOOKRELAY_REPLAY_TOLERANCE", 5*time.Minute),
		WorkerConcurrency:   envInt("HOOKRELAY_WORKER_CONCURRENCY", 16),
		CircuitFailThresh:   envInt("HOOKRELAY_CIRCUIT_FAILURE_THRESHOLD", 5),
		CircuitCooldown:     envDuration("HOOKRELAY_CIRCUIT_COOLDOWN", 15*time.Second),
		CircuitHalfOpenMax:  envInt("HOOKRELAY_CIRCUIT_HALF_OPEN_MAX_PROBES", 2),
		CircuitSuccessThres: envInt("HOOKRELAY_CIRCUIT_SUCCESS_THRESHOLD", 2),
		DefaultTenantRPS:    envFloat("HOOKRELAY_DEFAULT_TENANT_RPS", 100),
		DefaultTenantBurst:  envInt("HOOKRELAY_DEFAULT_TENANT_BURST", 200),
		BootstrapAPIKey:     envStr("HOOKRELAY_BOOTSTRAP_API_KEY", ""),
		BootstrapTenant:     envStr("HOOKRELAY_BOOTSTRAP_TENANT", "default"),
	}

	cidrs := envStr("HOOKRELAY_ALLOWED_CIDRS", "")
	if cidrs != "" {
		for _, raw := range strings.Split(cidrs, ",") {
			trimmed := strings.TrimSpace(raw)
			if trimmed == "" {
				continue
			}
			prefix, err := netip.ParsePrefix(trimmed)
			if err != nil {
				return Config{}, fmt.Errorf("invalid HOOKRELAY_ALLOWED_CIDRS entry %q: %w", trimmed, err)
			}
			cfg.AllowedCIDRs = append(cfg.AllowedCIDRs, prefix)
		}
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks invariants across configuration fields.
func (c Config) Validate() error {
	if c.DefaultMaxRetries < 1 || c.DefaultMaxRetries > 20 {
		return fmt.Errorf("DefaultMaxRetries must be between 1 and 20, got %d", c.DefaultMaxRetries)
	}
	if c.DefaultTimeout <= 0 {
		return fmt.Errorf("DefaultTimeout must be positive, got %s", c.DefaultTimeout)
	}
	if c.RetryBaseDelay <= 0 || c.RetryMaxDelay < c.RetryBaseDelay {
		return fmt.Errorf("invalid retry delays: base=%s max=%s", c.RetryBaseDelay, c.RetryMaxDelay)
	}
	if c.ReplayTolerance <= 0 {
		return fmt.Errorf("ReplayTolerance must be positive, got %s", c.ReplayTolerance)
	}
	if c.WorkerConcurrency < 1 || c.WorkerConcurrency > 512 {
		return fmt.Errorf("WorkerConcurrency must be between 1 and 512, got %d", c.WorkerConcurrency)
	}
	if c.CircuitFailThresh < 1 {
		return fmt.Errorf("CircuitFailThresh must be >= 1, got %d", c.CircuitFailThresh)
	}
	if c.CircuitCooldown <= 0 {
		return fmt.Errorf("CircuitCooldown must be positive, got %s", c.CircuitCooldown)
	}
	if c.CircuitHalfOpenMax < 1 || c.CircuitSuccessThres < 1 {
		return fmt.Errorf("circuit half-open/success thresholds must be >= 1")
	}
	if c.DefaultTenantRPS <= 0 || c.DefaultTenantBurst < 1 {
		return fmt.Errorf("invalid tenant rate limit: rps=%v burst=%d", c.DefaultTenantRPS, c.DefaultTenantBurst)
	}
	if c.RedisDB < 0 {
		return fmt.Errorf("RedisDB must be >= 0, got %d", c.RedisDB)
	}
	return nil
}

func envStr(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	parsed, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return parsed
}

func envInt(key string, fallback int) int {
	v, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return parsed
}

func envFloat(key string, fallback float64) float64 {
	v, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	parsed, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func envDuration(key string, fallback time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	parsed, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return parsed
}
