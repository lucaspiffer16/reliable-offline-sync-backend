package media

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/queue"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/storage"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/tenant"
)

// ObjectStore is the storage subset the worker needs.
type ObjectStore interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key, contentType string, body []byte) error
}

// Publisher routes retries and DLQ envelopes.
type Publisher interface {
	PublishRetry(ctx context.Context, body []byte, delay time.Duration) error
	PublishDLQ(ctx context.Context, body []byte) error
}

// Worker consumes media.process, generates thumbnails, and routes retries/DLQ.
type Worker struct {
	pool    *pgxpool.Pool
	store   ObjectStore
	pub     Publisher
	cfg     Config
	metrics *metrics.Metrics
}

// NewWorker creates a media worker with retry configuration.
func NewWorker(pool *pgxpool.Pool, store ObjectStore, pub Publisher, cfg Config) *Worker {
	return &Worker{pool: pool, store: store, pub: pub, cfg: cfg.normalized()}
}

// SetMetrics attaches observability recorders to the worker. A nil recorder
// disables metric updates and queue sampling.
func (w *Worker) SetMetrics(m *metrics.Metrics) {
	w.metrics = m
}

// Run consumes media.process until ctx is cancelled or the channel closes.
// Deliveries are acknowledged manually after processing.
func (w *Worker) Run(ctx context.Context, conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open consumer channel: %w", err)
	}
	defer func() { _ = ch.Close() }()
	if err := queue.EnsureTopology(ch); err != nil {
		return err
	}
	if err := ch.Qos(1, 0, false); err != nil {
		return fmt.Errorf("set consumer qos: %w", err)
	}
	deliveries, err := ch.Consume(queue.MediaQueue, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume %s: %w", queue.MediaQueue, err)
	}
	if w.metrics != nil {
		runCtx, cancel := context.WithCancel(ctx)
		monitorDone := make(chan struct{})
		go func() {
			defer close(monitorDone)
			w.monitorQueues(runCtx, conn)
		}()
		defer func() {
			cancel()
			<-monitorDone
		}()
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("media deliveries channel closed")
			}
			if err := w.HandleMessage(ctx, d.Body); err != nil {
				slog.Error("media job handling failed; requeueing", "error", err)
				_ = d.Nack(false, true)
				continue
			}
			if err := d.Ack(false); err != nil {
				slog.Warn("ack media job failed", "error", err)
			}
		}
	}
}

// HandleMessage processes one job envelope and routes its terminal outcome.
// Returning nil means the delivery should be acknowledged.
func (w *Worker) HandleMessage(ctx context.Context, body []byte) (retErr error) {
	start := time.Now()
	defer func() {
		if w.metrics == nil {
			return
		}
		if retErr != nil {
			w.metrics.RecordMediaJobOutcome("error")
		}
		w.metrics.ObserveMediaJobDuration(time.Since(start))
	}()

	var job Job
	if err := json.Unmarshal(body, &job); err != nil ||
		job.RecordUID == "" || job.FileKey == "" ||
		tenant.ValidateSlug(job.TenantID) != nil {
		return w.failAndDLQ(ctx, Job{}, 0, ReasonMalformedJob, false)
	}

	attempt := job.Attempt + 1
	status, found, err := w.loadAssetStatus(ctx, job)
	if err != nil {
		return w.handleTransient(ctx, job, attempt, ReasonPostgresUnavailable)
	}
	if !found {
		return w.failAndDLQ(ctx, job, attempt, ReasonAssetNotFound, false)
	}
	switch status {
	case StatusReady, StatusFailed:
		w.metrics.RecordMediaJobOutcome("noop")
		return nil
	case StatusAuthorized:
		return w.failAndDLQ(ctx, job, attempt, ReasonAssetNotValidated, false)
	case StatusValidated, StatusProcessing:
	default:
		return w.failAndDLQ(ctx, job, attempt, ReasonAssetNotValidated, false)
	}

	if err := w.markProcessing(ctx, job); err != nil {
		return w.handleTransient(ctx, job, attempt, ReasonPostgresUnavailable)
	}

	data, err := w.store.Get(ctx, job.FileKey)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return w.handleTransient(ctx, job, attempt, ReasonObjectNotFound)
		}
		return w.handleTransient(ctx, job, attempt, ReasonStorageUnavailable)
	}

	img, format, err := DecodeImage(data)
	if err != nil {
		return w.failAndDLQ(ctx, job, attempt, ReasonImageDecodeFailed, true)
	}
	thumb, contentType, err := EncodeThumbnail(img, format)
	if err != nil {
		return w.failAndDLQ(ctx, job, attempt, ReasonImageEncodeFailed, true)
	}
	derivedKey, err := DerivedThumbnailKey(job.FileKey)
	if err != nil {
		return w.failAndDLQ(ctx, job, attempt, ReasonInvalidFileKey, true)
	}
	if err := w.store.Put(ctx, derivedKey, contentType, thumb); err != nil {
		return w.handleTransient(ctx, job, attempt, ReasonStorageUnavailable)
	}
	if err := w.markReady(ctx, job, derivedKey); err != nil {
		return w.handleTransient(ctx, job, attempt, ReasonPostgresUnavailable)
	}
	slog.Info("audit event",
		"event", "media_ready",
		"tenant", job.TenantID,
		"record_uid", job.RecordUID,
		"file_key", job.FileKey,
		"derived_key", derivedKey)
	w.metrics.RecordMediaJobOutcome("ready")
	return nil
}

func (w *Worker) handleTransient(ctx context.Context, job Job, attempt int, cause string) error {
	if attempt >= w.cfg.MaxAttempts {
		slog.Warn("media job retry budget exhausted",
			"tenant", job.TenantID, "record_uid", job.RecordUID, "file_key", job.FileKey,
			"attempt", attempt, "cause", cause)
		return w.failAndDLQ(ctx, job, attempt, ReasonRetryExhausted, true)
	}
	delay := w.retryDelay(attempt)
	next := job
	next.Attempt = attempt
	payload, err := json.Marshal(next)
	if err != nil {
		return fmt.Errorf("encode retry job: %w", err)
	}
	if w.pub == nil {
		return errors.New("media publisher is not configured")
	}
	if err := w.pub.PublishRetry(ctx, payload, delay); err != nil {
		return fmt.Errorf("publish retry: %w", err)
	}
	w.metrics.RecordMediaRetry(cause)
	w.metrics.RecordMediaJobOutcome("retry")
	slog.Warn("media job transient failure; retry scheduled",
		"tenant", job.TenantID, "record_uid", job.RecordUID, "file_key", job.FileKey,
		"attempt", attempt, "cause", cause, "delay", delay)
	return nil
}

func (w *Worker) failAndDLQ(ctx context.Context, job Job, attempt int, reason string, markFailed bool) error {
	if markFailed {
		if err := w.markFailed(ctx, job, reason); err != nil {
			slog.Error("mark media asset failed", "file_key", job.FileKey, "error", err)
		}
	}
	env := DLQEnvelope{
		TenantID:  job.TenantID,
		RecordUID: job.RecordUID,
		FileKey:   job.FileKey,
		Attempt:   attempt,
		Reason:    reason,
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("encode dlq envelope: %w", err)
	}
	if w.pub == nil {
		return errors.New("media publisher is not configured")
	}
	if err := w.pub.PublishDLQ(ctx, payload); err != nil {
		return fmt.Errorf("publish dlq: %w", err)
	}
	w.metrics.RecordDLQPlacement(env.Reason)
	w.metrics.RecordMediaJobOutcome("dlq")
	slog.Warn("audit event",
		"event", "dlq_placed",
		"tenant", env.TenantID,
		"record_uid", env.RecordUID,
		"file_key", env.FileKey,
		"attempt", env.Attempt,
		"reason", env.Reason)
	return nil
}

func (w *Worker) monitorQueues(ctx context.Context, conn *amqp.Connection) {
	w.sampleQueueMetrics(ctx, conn)
	ticker := time.NewTicker(w.cfg.MetricsInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.sampleQueueMetrics(ctx, conn)
		}
	}
}

func (w *Worker) sampleQueueMetrics(ctx context.Context, conn *amqp.Connection) {
	if w.metrics == nil {
		return
	}
	depths, err := queue.QueueDepths(conn, queue.MediaQueue, queue.MediaRetryQueue, queue.MediaDLQ)
	if err != nil {
		slog.Warn("sample rabbitmq queue depth failed", "error", err)
	} else {
		for name, depth := range depths {
			w.metrics.SetQueueDepth(name, depth)
		}
	}
	if w.pool == nil {
		return
	}
	age, err := w.queuedAssetAgeSeconds(ctx)
	if err != nil {
		slog.Warn("sample media queue age failed", "error", err)
		return
	}
	w.metrics.SetQueueAge(queue.MediaQueue, age)
}

func (w *Worker) queuedAssetAgeSeconds(ctx context.Context) (float64, error) {
	rows, err := w.pool.Query(ctx, `SELECT tenant_id FROM public.tenants WHERE status = 'active' ORDER BY tenant_id`)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
			return 0, nil
		}
		return 0, fmt.Errorf("list tenants for queue age: %w", err)
	}
	tenantIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, fmt.Errorf("collect tenants for queue age: %w", err)
	}
	maxAge := 0.0
	for _, tenantID := range tenantIDs {
		var age float64
		err := postgres.TenantTx(ctx, w.pool, tenantID, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, `
				SELECT COALESCE(EXTRACT(EPOCH FROM (now() - MIN(queued_at)))::double precision, 0)
				FROM media_assets
				WHERE processing_status IN ('validated', 'processing') AND queued_at IS NOT NULL`).Scan(&age)
		})
		if err != nil {
			return 0, fmt.Errorf("query queue age for tenant %q: %w", tenantID, err)
		}
		if age > maxAge {
			maxAge = age
		}
	}
	return maxAge, nil
}

func (w *Worker) retryDelay(attempt int) time.Duration {
	idx := attempt - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(w.cfg.RetryDelays) {
		idx = len(w.cfg.RetryDelays) - 1
	}
	delay := w.cfg.RetryDelays[idx]
	if w.cfg.Jitter > 0 {
		factor := 1 + (rand.Float64()*2-1)*w.cfg.Jitter
		delay = time.Duration(float64(delay) * factor)
	}
	if delay <= 0 {
		delay = time.Millisecond
	}
	return delay
}

func (w *Worker) loadAssetStatus(ctx context.Context, job Job) (string, bool, error) {
	var status string
	err := postgres.TenantTx(ctx, w.pool, job.TenantID, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx,
			`SELECT processing_status FROM media_assets WHERE file_key = $1 AND record_uid = $2`,
			job.FileKey, job.RecordUID).Scan(&status)
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return status, true, nil
}

func (w *Worker) markProcessing(ctx context.Context, job Job) error {
	return postgres.TenantTx(ctx, w.pool, job.TenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			UPDATE media_assets
			SET processing_status = 'processing', processing_failure_reason = NULL, updated_at = now()
			WHERE file_key = $1 AND record_uid = $2
			  AND processing_status IN ('validated', 'processing')`,
			job.FileKey, job.RecordUID)
		return err
	})
}

func (w *Worker) markFailed(ctx context.Context, job Job, reason string) error {
	return postgres.TenantTx(ctx, w.pool, job.TenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			UPDATE media_assets
			SET processing_status = 'failed', processing_failure_reason = $3, updated_at = now()
			WHERE file_key = $1 AND record_uid = $2
			  AND processing_status IN ('validated', 'processing')`,
			job.FileKey, job.RecordUID, reason)
		return err
	})
}

func (w *Worker) markReady(ctx context.Context, job Job, derivedKey string) error {
	return postgres.TenantTx(ctx, w.pool, job.TenantID, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE media_assets
			SET processing_status = 'ready',
			    processing_failure_reason = NULL,
			    derived_keys = jsonb_build_object('thumbnail', $3::text),
			    updated_at = now()
			WHERE file_key = $1 AND record_uid = $2`,
			job.FileKey, job.RecordUID, derivedKey)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("media asset %q missing during ready update", job.FileKey)
		}
		return nil
	})
}
