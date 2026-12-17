package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/config"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/logging"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/queue"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/redis"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/storage"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "worker:", err)
		os.Exit(1)
	}
}

// run wires the worker dependencies. The media consumer loop is implemented in
// a later sub-issue; this scaffold only proves the entrypoint and client wiring.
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

	conn, err := queue.Dial(cfg.RabbitMQURL)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	_ = storage.NewS3Client(storage.Config{
		Endpoint:  cfg.S3Endpoint,
		Region:    cfg.S3Region,
		AccessKey: cfg.S3AccessKey,
		SecretKey: cfg.S3SecretKey,
	})

	logger.Info("worker scaffold ready; media consumer not implemented yet",
		"queue", queue.MediaQueue, "dlq", queue.MediaDLQ)
	<-ctx.Done()
	return nil
}
