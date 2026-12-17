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
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/media"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/queue"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/storage"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "worker:", err)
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

	conn, err := queue.Dial(cfg.RabbitMQURL)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	publisher, err := queue.NewPublisher(conn)
	if err != nil {
		return err
	}
	defer func() { _ = publisher.Close() }()

	s3Client := storage.NewS3Client(storage.Config{
		Endpoint:  cfg.S3Endpoint,
		Region:    cfg.S3Region,
		AccessKey: cfg.S3AccessKey,
		SecretKey: cfg.S3SecretKey,
	})
	objectStore := storage.NewStore(s3Client, cfg.S3Bucket)

	worker := media.NewWorker(pool, objectStore, publisher, media.DefaultConfig())
	logger.Info("media worker consuming",
		"queue", queue.MediaQueue, "retry_queue", queue.MediaRetryQueue, "dlq", queue.MediaDLQ)
	return worker.Run(ctx, conn)
}
