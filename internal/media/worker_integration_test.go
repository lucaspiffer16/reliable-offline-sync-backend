//go:build integration

package media_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/media"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/provision"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/queue"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/storage"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/testutil"
)

const workerBucket = "offline-sync"

type workerEnv struct {
	t     *testing.T
	ctx   context.Context
	pool  *pgxpool.Pool
	conn  *amqp.Connection
	pub   *queue.Publisher
	store *storage.Store
}

func newWorkerEnv(t *testing.T) *workerEnv {
	t.Helper()
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, testutil.StartPostgres(t))
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)

	conn, err := queue.Dial(testutil.StartRabbitMQ(t))
	if err != nil {
		t.Fatalf("dial rabbitmq: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	pub, err := queue.NewPublisher(conn)
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	t.Cleanup(func() { _ = pub.Close() })

	endpoint, accessKey, secretKey := testutil.StartVersityGW(t)
	s3Client := storage.NewS3Client(storage.Config{
		Endpoint:  endpoint,
		Region:    "us-east-1",
		AccessKey: accessKey,
		SecretKey: secretKey,
	})
	store := storage.NewStore(s3Client, workerBucket)
	if err := store.EnsureBucket(ctx); err != nil {
		t.Fatalf("ensure bucket: %v", err)
	}
	prov := provision.New(pool)
	for _, slug := range []string{"acme", "globex"} {
		if err := prov.ProvisionTenant(ctx, slug); err != nil {
			t.Fatalf("ProvisionTenant(%q): %v", slug, err)
		}
	}
	return &workerEnv{t: t, ctx: ctx, pool: pool, conn: conn, pub: pub, store: store}
}

func (e *workerEnv) startWorker(cfg media.Config) context.CancelFunc {
	e.t.Helper()
	worker := media.NewWorker(e.pool, e.store, e.pub, cfg)
	ctx, cancel := context.WithCancel(e.ctx)
	errCh := make(chan error, 1)
	go func() {
		errCh <- worker.Run(ctx, e.conn)
	}()
	e.t.Cleanup(func() {
		cancel()
		select {
		case err := <-errCh:
			if err != nil && !errors.Is(err, context.Canceled) {
				e.t.Logf("worker stopped with error: %v", err)
			}
		case <-time.After(3 * time.Second):
			e.t.Log("worker did not stop within timeout")
		}
	})
	return cancel
}

func (e *workerEnv) insertAsset(tenantID, recordUID, fileKey, contentType string, size int64) {
	e.t.Helper()
	err := postgres.TenantTx(e.ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(e.ctx, `
			INSERT INTO media_assets (
				file_key, record_uid, original_name, content_type, size_bytes,
				processing_status, authorization_expires_at, confirmed_at, queued_at
			) VALUES ($1, $2, 'photo.png', $3, $4, 'validated',
			          now() + interval '10 minutes', now(), now())`,
			fileKey, recordUID, contentType, size)
		return err
	})
	if err != nil {
		e.t.Fatalf("insert asset %s: %v", fileKey, err)
	}
}

type workerAssetState struct {
	status      string
	reason      string
	derivedKeys string
}

func (e *workerEnv) asset(tenantID, fileKey string) workerAssetState {
	e.t.Helper()
	var state workerAssetState
	err := postgres.TenantTx(e.ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		return tx.QueryRow(e.ctx, `
			SELECT processing_status, COALESCE(processing_failure_reason, ''), derived_keys::text
			FROM media_assets WHERE file_key = $1`, fileKey).Scan(
			&state.status, &state.reason, &state.derivedKeys)
	})
	if err != nil {
		e.t.Fatalf("load asset %s: %v", fileKey, err)
	}
	return state
}

func (e *workerEnv) waitAsset(tenantID, fileKey string, check func(workerAssetState) bool) workerAssetState {
	e.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var last workerAssetState
	for time.Now().Before(deadline) {
		last = e.asset(tenantID, fileKey)
		if check(last) {
			return last
		}
		time.Sleep(50 * time.Millisecond)
	}
	e.t.Fatalf("asset %s did not reach expected state; last = %+v", fileKey, last)
	return last
}

func (e *workerEnv) publishJob(tenantID, recordUID, fileKey string) {
	e.t.Helper()
	payload, err := json.Marshal(media.Job{TenantID: tenantID, RecordUID: recordUID, FileKey: fileKey})
	if err != nil {
		e.t.Fatalf("encode job: %v", err)
	}
	if err := e.pub.PublishMedia(e.ctx, payload); err != nil {
		e.t.Fatalf("publish job: %v", err)
	}
}

func (e *workerEnv) nextDLQ() media.DLQEnvelope {
	e.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ch, err := e.conn.Channel()
		if err != nil {
			e.t.Fatalf("open dlq channel: %v", err)
		}
		msg, ok, err := ch.Get(queue.MediaDLQ, true)
		_ = ch.Close()
		if err != nil {
			e.t.Fatalf("get dlq message: %v", err)
		}
		if !ok {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		var env media.DLQEnvelope
		if err := json.Unmarshal(msg.Body, &env); err != nil {
			e.t.Fatalf("decode dlq envelope: %v (%s)", err, msg.Body)
		}
		return env
	}
	e.t.Fatal("no DLQ message arrived within timeout")
	return media.DLQEnvelope{}
}

func (e *workerEnv) queueDepth(name string) int {
	e.t.Helper()
	ch, err := e.conn.Channel()
	if err != nil {
		e.t.Fatalf("open inspect channel: %v", err)
	}
	defer func() { _ = ch.Close() }()
	q, err := ch.QueueInspect(name)
	if err != nil {
		e.t.Fatalf("queue inspect %s: %v", name, err)
	}
	return q.Messages
}

func workerTestPNG(t *testing.T, width, height int) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			img.Set(x, y, color.NRGBA{R: 10, G: uint8(x), B: uint8(y), A: 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func TestMediaWorkerIntegration(t *testing.T) {
	env := newWorkerEnv(t)
	cfg := media.Config{
		MaxAttempts: 3,
		RetryDelays: []time.Duration{20 * time.Millisecond, 40 * time.Millisecond},
		Jitter:      0,
	}
	env.startWorker(cfg)

	imageData := workerTestPNG(t, 400, 200)
	originalKey := "tenant_acme/orders/ord_1/original/01ABC/photo.png"
	derivedKey := "tenant_acme/orders/ord_1/derived/01ABC/photo.png"

	t.Run("success creates ready asset and idempotent thumbnail", func(t *testing.T) {
		env.insertAsset("acme", "ord_1", originalKey, "image/png", int64(len(imageData)))
		if err := env.store.Put(env.ctx, originalKey, "image/png", imageData); err != nil {
			t.Fatalf("put original: %v", err)
		}
		env.publishJob("acme", "ord_1", originalKey)

		state := env.waitAsset("acme", originalKey, func(s workerAssetState) bool {
			return s.status == media.StatusReady
		})
		var derived map[string]string
		if err := json.Unmarshal([]byte(state.derivedKeys), &derived); err != nil {
			t.Fatalf("decode derived_keys: %v", err)
		}
		if derived["thumbnail"] != derivedKey {
			t.Errorf("derived_keys = %v, want thumbnail %s", derived, derivedKey)
		}
		thumb, err := env.store.Get(env.ctx, derivedKey)
		if err != nil {
			t.Fatalf("get thumbnail: %v", err)
		}
		img, format, err := image.Decode(bytes.NewReader(thumb))
		if err != nil || format != "png" {
			t.Fatalf("decode thumbnail format=%q err=%v", format, err)
		}
		if bounds := img.Bounds(); bounds.Dx() != 256 || bounds.Dy() != 128 {
			t.Errorf("thumbnail bounds = %v, want 256x128", bounds)
		}

		// Replaying the job after ready is an idempotent no-op.
		env.publishJob("acme", "ord_1", originalKey)
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) && env.queueDepth(queue.MediaQueue) > 0 {
			time.Sleep(25 * time.Millisecond)
		}
		time.Sleep(100 * time.Millisecond)
		if state := env.asset("acme", originalKey); state.status != media.StatusReady {
			t.Errorf("ready asset changed after replay: %+v", state)
		}
		if env.queueDepth(queue.MediaDLQ) != 0 {
			t.Errorf("replay unexpectedly placed a DLQ message")
		}
	})

	t.Run("transient failures retry with backoff then DLQ", func(t *testing.T) {
		missingKey := "tenant_acme/orders/ord_2/original/01DEF/photo.png"
		env.insertAsset("acme", "ord_2", missingKey, "image/png", 100)
		env.publishJob("acme", "ord_2", missingKey)

		state := env.waitAsset("acme", missingKey, func(s workerAssetState) bool {
			return s.status == media.StatusFailed
		})
		if state.reason != media.ReasonRetryExhausted {
			t.Errorf("failure reason = %q, want %q", state.reason, media.ReasonRetryExhausted)
		}
		dlq := env.nextDLQ()
		if dlq.TenantID != "acme" || dlq.RecordUID != "ord_2" || dlq.FileKey != missingKey ||
			dlq.Attempt != 3 || dlq.Reason != media.ReasonRetryExhausted {
			t.Errorf("dlq envelope = %+v", dlq)
		}
		if env.queueDepth(queue.MediaRetryQueue) != 0 {
			t.Errorf("retry queue not empty after exhaustion")
		}
	})

	t.Run("poison image goes straight to DLQ", func(t *testing.T) {
		poisonKey := "tenant_acme/orders/ord_3/original/01GHI/broken.jpg"
		poisonData := []byte("this is not an image")
		env.insertAsset("acme", "ord_3", poisonKey, "image/jpeg", int64(len(poisonData)))
		if err := env.store.Put(env.ctx, poisonKey, "image/jpeg", poisonData); err != nil {
			t.Fatalf("put poison original: %v", err)
		}
		env.publishJob("acme", "ord_3", poisonKey)

		state := env.waitAsset("acme", poisonKey, func(s workerAssetState) bool {
			return s.status == media.StatusFailed
		})
		if state.reason != media.ReasonImageDecodeFailed {
			t.Errorf("failure reason = %q, want %q", state.reason, media.ReasonImageDecodeFailed)
		}
		dlq := env.nextDLQ()
		if dlq.TenantID != "acme" || dlq.RecordUID != "ord_3" || dlq.FileKey != poisonKey ||
			dlq.Attempt != 1 || dlq.Reason != media.ReasonImageDecodeFailed {
			t.Errorf("dlq envelope = %+v", dlq)
		}
		if env.queueDepth(queue.MediaRetryQueue) != 0 {
			t.Errorf("poison job entered retry queue")
		}
	})
}
