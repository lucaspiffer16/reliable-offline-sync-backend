package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/auth"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/config"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/httpapi"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/logging"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/provision"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/queue"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/redis"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/storage"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpull"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpush"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/uploads"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "api:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	logger, err := logging.New(cfg.LogLevel)
	if err != nil {
		return err
	}
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	redisClient, err := redis.NewClient(cfg.RedisURL)
	if err != nil {
		return err
	}
	defer func() { _ = redisClient.Close() }()

	s3Client := storage.NewS3Client(storage.Config{
		Endpoint:  cfg.S3Endpoint,
		Region:    cfg.S3Region,
		AccessKey: cfg.S3AccessKey,
		SecretKey: cfg.S3SecretKey,
	})
	objectStore := storage.NewStore(s3Client, cfg.S3Bucket)
	{
		ensureCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		if err := objectStore.EnsureBucket(ensureCtx); err != nil {
			logger.Warn("object storage bucket not ready; uploads may fail until it exists", "bucket", cfg.S3Bucket, "error", err)
		}
		cancel()
	}

	var mediaPublisher uploads.Publisher
	if conn, err := queue.Dial(cfg.RabbitMQURL); err != nil {
		logger.Warn("rabbitmq unavailable; upload confirmation will return 503", "error", err)
	} else {
		defer func() { _ = conn.Close() }()
		pub, err := queue.NewPublisher(conn)
		if err != nil {
			logger.Warn("rabbitmq publisher unavailable; upload confirmation will return 503", "error", err)
		} else {
			defer func() { _ = pub.Close() }()
			mediaPublisher = pub
		}
	}

	expectedVersion, err := provision.LatestVersion()
	if err != nil {
		return err
	}
	secret := []byte(cfg.AuthHMACSecret)
	tenantResolver := postgres.NewTenantResolver(pool, expectedVersion)
	handler := httpapi.NewHandler(httpapi.Deps{
		Ping: func(ctx context.Context) error {
			return postgres.Ping(ctx, pool)
		},
		Verifier:      auth.NewVerifier(secret),
		ResolveTenant: tenantResolver.Resolve,
		Puller:        syncpull.NewService(pool, secret),
		Pusher:        syncpush.NewService(pool, redisClient),
		Uploader:      uploads.NewService(pool, objectStore, mediaPublisher, redisClient),
	})
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe()
	}()
	logger.Info("api listening", "addr", cfg.HTTPAddr)

	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	logger.Info("api stopped")
	return nil
}
