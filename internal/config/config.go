package config

import (
	"errors"
	"fmt"
	"os"
	"time"
)

const (
	// DefaultAPIMetricsAddr is the loopback metrics listener for the API process.
	DefaultAPIMetricsAddr = "127.0.0.1:9090"
	// DefaultWorkerMetricsAddr is the loopback metrics listener for the worker process.
	DefaultWorkerMetricsAddr = "127.0.0.1:9091"
)

// Config holds the runtime configuration for the executable slice services.
// Defaults target the local Docker Compose stack; environment variables override them.
type Config struct {
	HTTPAddr        string
	MetricsAddr     string
	LogLevel        string
	DatabaseURL     string
	RedisURL        string
	RabbitMQURL     string
	S3Endpoint      string
	S3Region        string
	S3Bucket        string
	S3AccessKey     string
	S3SecretKey     string
	AuthHMACSecret  string
	ShutdownTimeout time.Duration
}

// Load reads configuration from the environment, applying local defaults.
// AUTH_HMAC_SECRET has no default and must be supplied explicitly.
func Load() (Config, error) {
	shutdownTimeout, err := durationEnv("SHUTDOWN_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		HTTPAddr:        stringEnv("HTTP_ADDR", ":8080"),
		MetricsAddr:     os.Getenv("METRICS_ADDR"),
		LogLevel:        stringEnv("LOG_LEVEL", "info"),
		DatabaseURL:     stringEnv("DATABASE_URL", "postgres://offline_sync:offline_sync@localhost:5432/offline_sync?sslmode=disable"),
		RedisURL:        stringEnv("REDIS_URL", "redis://localhost:6379/0"),
		RabbitMQURL:     stringEnv("RABBITMQ_URL", "amqp://offline_sync:offline_sync@localhost:5672/"),
		S3Endpoint:      stringEnv("S3_ENDPOINT", "http://localhost:7070"),
		S3Region:        stringEnv("S3_REGION", "us-east-1"),
		S3Bucket:        stringEnv("S3_BUCKET", "offline-sync"),
		S3AccessKey:     stringEnv("S3_ACCESS_KEY", "offline_sync"),
		S3SecretKey:     stringEnv("S3_SECRET_KEY", "offline_sync_secret"),
		AuthHMACSecret:  os.Getenv("AUTH_HMAC_SECRET"),
		ShutdownTimeout: shutdownTimeout,
	}

	if cfg.AuthHMACSecret == "" {
		return Config{}, errors.New("AUTH_HMAC_SECRET is required")
	}

	return cfg, nil
}

// ResolveMetricsAddr returns the configured METRICS_ADDR or the per-process
// fallback. API and worker use distinct loopback defaults so both can run
// locally at once.
func ResolveMetricsAddr(configured, fallback string) string {
	if configured != "" {
		return configured
	}
	return fallback
}

func stringEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func durationEnv(key string, fallback time.Duration) (time.Duration, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return value, nil
}
