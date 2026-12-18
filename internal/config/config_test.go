package config

import (
	"testing"
	"time"
)

var configEnvKeys = []string{
	"HTTP_ADDR", "METRICS_ADDR", "LOG_LEVEL", "DATABASE_URL", "REDIS_URL", "RABBITMQ_URL",
	"S3_ENDPOINT", "S3_REGION", "S3_BUCKET", "S3_ACCESS_KEY", "S3_SECRET_KEY",
	"AUTH_HMAC_SECRET", "SHUTDOWN_TIMEOUT",
}

func clearConfigEnv(t *testing.T) {
	t.Helper()
	for _, key := range configEnvKeys {
		t.Setenv(key, "")
	}
}

func TestLoadDefaults(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("AUTH_HMAC_SECRET", "test-secret")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want :8080", cfg.HTTPAddr)
	}
	if cfg.DatabaseURL == "" || cfg.RedisURL == "" || cfg.RabbitMQURL == "" {
		t.Errorf("dependency URLs must have defaults: %+v", cfg)
	}
	if cfg.S3Endpoint != "http://localhost:7070" {
		t.Errorf("S3Endpoint = %q, want local VersityGW endpoint", cfg.S3Endpoint)
	}
	if cfg.ShutdownTimeout != 10*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 10s", cfg.ShutdownTimeout)
	}
	if cfg.MetricsAddr != "" {
		t.Errorf("MetricsAddr = %q, want empty so process defaults apply", cfg.MetricsAddr)
	}
	if got := ResolveMetricsAddr(cfg.MetricsAddr, DefaultAPIMetricsAddr); got != "127.0.0.1:9090" {
		t.Errorf("API metrics address = %q, want 127.0.0.1:9090", got)
	}
	if got := ResolveMetricsAddr(cfg.MetricsAddr, DefaultWorkerMetricsAddr); got != "127.0.0.1:9091" {
		t.Errorf("worker metrics address = %q, want 127.0.0.1:9091", got)
	}
}

func TestLoadRequiresAuthSecret(t *testing.T) {
	clearConfigEnv(t)

	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want error for missing AUTH_HMAC_SECRET")
	}
}

func TestLoadOverrides(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("AUTH_HMAC_SECRET", "test-secret")
	t.Setenv("HTTP_ADDR", ":9090")
	t.Setenv("METRICS_ADDR", "127.0.0.1:9191")
	t.Setenv("SHUTDOWN_TIMEOUT", "3s")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.HTTPAddr != ":9090" {
		t.Errorf("HTTPAddr = %q, want :9090", cfg.HTTPAddr)
	}
	if cfg.ShutdownTimeout != 3*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 3s", cfg.ShutdownTimeout)
	}
	if got := ResolveMetricsAddr(cfg.MetricsAddr, DefaultAPIMetricsAddr); got != "127.0.0.1:9191" {
		t.Errorf("metrics address = %q, want METRICS_ADDR override", got)
	}
}

func TestLoadRejectsInvalidDuration(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("AUTH_HMAC_SECRET", "test-secret")
	t.Setenv("SHUTDOWN_TIMEOUT", "soon")

	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want error for invalid SHUTDOWN_TIMEOUT")
	}
}
