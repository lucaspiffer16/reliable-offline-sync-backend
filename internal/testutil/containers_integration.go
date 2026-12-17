//go:build integration

package testutil

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// StartPostgres starts a postgres:18-alpine container and returns its DSN.
// Integration tests require a running Docker daemon and fail clearly otherwise.
func StartPostgres(t *testing.T) string {
	t.Helper()
	ctx := context.Background()

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:18-alpine",
			ExposedPorts: []string{"5432/tcp"},
			Env: map[string]string{
				"POSTGRES_DB":       "offline_sync",
				"POSTGRES_USER":     "offline_sync",
				"POSTGRES_PASSWORD": "offline_sync",
			},
			WaitingFor: wait.ForListeningPort("5432/tcp").WithStartupTimeout(60 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("start postgres container (Docker daemon required): %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("terminate postgres container: %v", err)
		}
	})

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatalf("postgres container host: %v", err)
	}
	port, err := container.MappedPort(ctx, "5432/tcp")
	if err != nil {
		t.Fatalf("postgres container port: %v", err)
	}
	return fmt.Sprintf("postgres://offline_sync:offline_sync@%s/offline_sync?sslmode=disable",
		net.JoinHostPort(host, port.Port()))
}

// RedisContainer is a started Redis test container that can be stopped and
// restarted to simulate Redis outages. Docker may assign a new host port on
// restart, so Start refreshes URL.
type RedisContainer struct {
	URL       string
	container testcontainers.Container
}

// Stop stops the Redis container, keeping it for a later Start.
func (r *RedisContainer) Stop(ctx context.Context) error {
	timeout := 10 * time.Second
	return r.container.Stop(ctx, &timeout)
}

// Start starts a previously stopped Redis container and refreshes URL.
func (r *RedisContainer) Start(ctx context.Context) error {
	if err := r.container.Start(ctx); err != nil {
		return err
	}
	host, err := r.container.Host(ctx)
	if err != nil {
		return fmt.Errorf("redis container host after restart: %w", err)
	}
	port, err := r.container.MappedPort(ctx, "6379/tcp")
	if err != nil {
		return fmt.Errorf("redis container port after restart: %w", err)
	}
	r.URL = fmt.Sprintf("redis://%s/0", net.JoinHostPort(host, port.Port()))
	return nil
}

// StartRedis starts a redis:8.6.10-alpine container and returns a handle with
// its URL and stop/start controls. Integration tests require Docker.
func StartRedis(t *testing.T) *RedisContainer {
	t.Helper()
	ctx := context.Background()

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "redis:8.6.10-alpine",
			ExposedPorts: []string{"6379/tcp"},
			WaitingFor:   wait.ForLog("Ready to accept connections").WithStartupTimeout(60 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("start redis container (Docker daemon required): %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("terminate redis container: %v", err)
		}
	})

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatalf("redis container host: %v", err)
	}
	port, err := container.MappedPort(ctx, "6379/tcp")
	if err != nil {
		t.Fatalf("redis container port: %v", err)
	}
	return &RedisContainer{
		URL:       fmt.Sprintf("redis://%s/0", net.JoinHostPort(host, port.Port())),
		container: container,
	}
}
