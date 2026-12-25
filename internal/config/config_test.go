package config

import (
	"testing"
	"time"
)

func TestLoadDefaultsAreSafe(t *testing.T) {
	cfg, err := Load("ingest-api")
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.ServiceName != "ingest-api" {
		t.Fatalf("ServiceName = %q, want ingest-api", cfg.ServiceName)
	}
	if cfg.AllowPrivateTargets {
		t.Fatal("AllowPrivateTargets must default to false")
	}
	if cfg.AllowHTTPTargets {
		t.Fatal("AllowHTTPTargets must default to false")
	}
	if cfg.BootstrapAPIKey != "" {
		t.Fatal("BootstrapAPIKey must default to empty")
	}
	if cfg.HTTPAddr != ":8080" || cfg.GRPCAddr != ":9090" || cfg.MetricsAddr != ":9091" {
		t.Fatalf("unexpected default addrs: http=%s grpc=%s metrics=%s", cfg.HTTPAddr, cfg.GRPCAddr, cfg.MetricsAddr)
	}
}

func TestLoadParsesCIDRsAndOverrides(t *testing.T) {
	t.Setenv("HOOKRELAY_ALLOWED_CIDRS", "10.0.0.0/8, 172.16.0.0/12")
	t.Setenv("HOOKRELAY_DEFAULT_TIMEOUT", "3s")
	t.Setenv("HOOKRELAY_WORKER_CONCURRENCY", "32")
	t.Setenv("HOOKRELAY_ALLOW_PRIVATE_TARGETS", "true")

	cfg, err := Load("delivery-worker")
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if len(cfg.AllowedCIDRs) != 2 {
		t.Fatalf("AllowedCIDRs len = %d, want 2", len(cfg.AllowedCIDRs))
	}
	if cfg.DefaultTimeout != 3*time.Second {
		t.Fatalf("DefaultTimeout = %s, want 3s", cfg.DefaultTimeout)
	}
	if cfg.WorkerConcurrency != 32 {
		t.Fatalf("WorkerConcurrency = %d, want 32", cfg.WorkerConcurrency)
	}
	if !cfg.AllowPrivateTargets {
		t.Fatal("AllowPrivateTargets = false, want true")
	}
}

func TestLoadRejectsInvalidCIDR(t *testing.T) {
	t.Setenv("HOOKRELAY_ALLOWED_CIDRS", "not-a-cidr")
	if _, err := Load("ingest-api"); err == nil {
		t.Fatal("expected error for invalid CIDR")
	}
}

func TestValidateRejectsBadBounds(t *testing.T) {
	cfg, err := Load("ingest-api")
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	cfg.RetryBaseDelay = 10 * time.Second
	cfg.RetryMaxDelay = 1 * time.Second
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when RetryMaxDelay < RetryBaseDelay")
	}
}
