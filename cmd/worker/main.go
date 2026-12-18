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

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/config"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/logging"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/media"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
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

	metricsRecorder := metrics.New()
	worker := media.NewWorker(pool, objectStore, publisher, media.DefaultConfig())
	worker.SetMetrics(metricsRecorder)
	metricsAddr := config.ResolveMetricsAddr(cfg.MetricsAddr, config.DefaultWorkerMetricsAddr)
	metricsSrv := &http.Server{
		Addr:              metricsAddr,
		Handler:           metricsRecorder.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	workerCtx, cancelWorker := context.WithCancel(ctx)
	defer cancelWorker()
	workerErrCh := make(chan error, 1)
	go func() {
		workerErrCh <- worker.Run(workerCtx, conn)
	}()
	metricsErrCh := make(chan error, 1)
	go func() {
		metricsErrCh <- metricsSrv.ListenAndServe()
	}()
	logger.Info("media worker consuming",
		"queue", queue.MediaQueue, "retry_queue", queue.MediaRetryQueue, "dlq", queue.MediaDLQ)
	logger.Info("metrics listening", "addr", metricsAddr)

	var runErr error
	select {
	case err := <-workerErrCh:
		runErr = err
	case err := <-metricsErrCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf("metrics server: %w", err)
		}
		cancelWorker()
		if err := <-workerErrCh; runErr == nil {
			runErr = err
		}
	case <-ctx.Done():
		cancelWorker()
		runErr = <-workerErrCh
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) && runErr == nil {
		runErr = fmt.Errorf("shutdown metrics: %w", err)
	}
	logger.Info("media worker stopped")
	return runErr
}
