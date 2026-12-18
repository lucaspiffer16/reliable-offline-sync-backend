//go:build integration

package media_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/auth"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/httpapi"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/media"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/provision"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/queue"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/storage"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpull"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/testutil"
)

const workerBucket = "offline-sync"

type workerEnv struct {
	t       *testing.T
	ctx     context.Context
	pool    *pgxpool.Pool
	conn    *amqp.Connection
	pub     *queue.Publisher
	store   *storage.Store
	metrics *metrics.Metrics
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
	return &workerEnv{t: t, ctx: ctx, pool: pool, conn: conn, pub: pub, store: store, metrics: metrics.New()}
}

func (e *workerEnv) startWorker(cfg media.Config) context.CancelFunc {
	e.t.Helper()
	worker := media.NewWorker(e.pool, e.store, e.pub, cfg)
	worker.SetMetrics(e.metrics)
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
		MaxAttempts:     3,
		RetryDelays:     []time.Duration{time.Second, 800 * time.Millisecond},
		Jitter:          0,
		MetricsInterval: 25 * time.Millisecond,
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

	t.Run("crash after derived write before metadata update is idempotent", func(t *testing.T) {
		recordUID := "ord_crash"
		originalKey := "tenant_acme/orders/ord_crash/original/01CRASH/photo.png"
		derivedKey := "tenant_acme/orders/ord_crash/derived/01CRASH/photo.png"
		env.insertAsset("acme", recordUID, originalKey, "image/png", int64(len(imageData)))
		if err := env.store.Put(env.ctx, originalKey, "image/png", imageData); err != nil {
			t.Fatalf("put original: %v", err)
		}
		err := postgres.TenantTx(env.ctx, env.pool, "acme", func(tx pgx.Tx) error {
			if _, err := tx.Exec(env.ctx, `CREATE SEQUENCE ready_fail_seq`); err != nil {
				return err
			}
			if _, err := tx.Exec(env.ctx, `
				CREATE FUNCTION fail_ready_update() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					IF NEW.processing_status = 'ready' THEN
						PERFORM nextval('tenant_acme.ready_fail_seq');
						RAISE EXCEPTION 'injected metadata update failure';
					END IF;
					RETURN NEW;
				END $$`); err != nil {
				return err
			}
			_, err := tx.Exec(env.ctx, `
				CREATE TRIGGER fail_ready_update_trg BEFORE UPDATE ON media_assets
				FOR EACH ROW EXECUTE FUNCTION fail_ready_update()`)
			return err
		})
		if err != nil {
			t.Fatalf("install ready fail trigger: %v", err)
		}

		env.publishJob("acme", recordUID, originalKey)

		// Wait until the worker has written the derived object and failed the
		// metadata update, simulating a crash between storage write and DB update.
		deadline := time.Now().Add(5 * time.Second)
		failedUpdate := false
		for time.Now().Before(deadline) {
			var called bool
			if err := env.pool.QueryRow(env.ctx, `SELECT is_called FROM tenant_acme.ready_fail_seq`).Scan(&called); err == nil && called {
				failedUpdate = true
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !failedUpdate {
			t.Fatal("worker never attempted metadata update while trigger was active")
		}
		firstThumb, err := env.store.Get(env.ctx, derivedKey)
		if err != nil {
			t.Fatalf("derived object missing after failed update: %v", err)
		}

		err = postgres.TenantTx(env.ctx, env.pool, "acme", func(tx pgx.Tx) error {
			for _, stmt := range []string{
				`DROP TRIGGER fail_ready_update_trg ON media_assets`,
				`DROP FUNCTION fail_ready_update()`,
				`DROP SEQUENCE ready_fail_seq`,
			} {
				if _, err := tx.Exec(env.ctx, stmt); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("drop ready fail trigger: %v", err)
		}

		state := env.waitAsset("acme", originalKey, func(s workerAssetState) bool {
			return s.status == media.StatusReady
		})
		var derived map[string]string
		if err := json.Unmarshal([]byte(state.derivedKeys), &derived); err != nil {
			t.Fatalf("decode derived_keys: %v", err)
		}
		if len(derived) != 1 || derived["thumbnail"] != derivedKey {
			t.Errorf("derived_keys = %v, want only thumbnail %s", derived, derivedKey)
		}
		secondThumb, err := env.store.Get(env.ctx, derivedKey)
		if err != nil {
			t.Fatalf("get redelivered thumbnail: %v", err)
		}
		if !bytes.Equal(firstThumb, secondThumb) {
			t.Error("redelivered worker overwrote derived key with different bytes")
		}
		if depth := env.queueDepth(queue.MediaDLQ); depth != 0 {
			t.Errorf("crash/retry left %d DLQ messages, want 0", depth)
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

	t.Run("metrics expose job outcomes and queue age/depth", func(t *testing.T) {
		queuedKey := "tenant_acme/orders/ord_metrics/original/01METRIC/photo.png"
		env.insertAsset("acme", "ord_metrics", queuedKey, "image/png", 100)
		if err := postgres.TenantTx(env.ctx, env.pool, "acme", func(tx pgx.Tx) error {
			_, err := tx.Exec(env.ctx, `
				UPDATE media_assets
				SET queued_at = now() - interval '5 minutes'
				WHERE file_key = $1`, queuedKey)
			return err
		}); err != nil {
			t.Fatalf("age queued asset: %v", err)
		}

		deadline := time.Now().Add(5 * time.Second)
		var body string
		for time.Now().Before(deadline) {
			body = scrapeWorkerMetricsBody(t, env.metrics)
			if age, ok := workerMetricValue(body, `media_queue_age_seconds{queue="media.process"}`); ok && age >= 299 {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		for _, want := range []string{
			`media_jobs_total{outcome="ready"} 2`,
			`media_jobs_total{outcome="noop"} 1`,
			`media_jobs_total{outcome="retry"} 3`,
			`media_jobs_total{outcome="dlq"} 2`,
			`media_dlq_placements_total{reason="RETRY_EXHAUSTED"} 1`,
			`media_dlq_placements_total{reason="IMAGE_DECODE_FAILED"} 1`,
			`media_retries_total{cause="OBJECT_NOT_FOUND"} 2`,
			`media_retries_total{cause="POSTGRES_UNAVAILABLE"} 1`,
			`media_queue_depth{queue="media.process"}`,
			`media_queue_depth{queue="media.process.retry"}`,
			`media_queue_depth{queue="media.process.dlq"}`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("metrics missing %q\n%s", want, body)
			}
		}
		age, ok := workerMetricValue(body, `media_queue_age_seconds{queue="media.process"}`)
		if !ok || age < 299 {
			t.Errorf("queue age = %v (found=%v), want ~300s\n%s", age, ok, body)
		}
		if count, ok := workerMetricValue(body, "media_job_duration_seconds_count"); !ok || count < 8 {
			t.Errorf("media job duration count = %v (found=%v), want >= 8", count, ok)
		}
	})
}

func scrapeWorkerMetricsBody(t *testing.T, m *metrics.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics scrape status = %d, want 200", rec.Code)
	}
	return rec.Body.String()
}

func workerMetricValue(body, sample string) (float64, bool) {
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, sample+" ") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return 0, false
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			return 0, false
		}
		return value, true
	}
	return 0, false
}

// Reconnect storm: with the worker stopped, jobs accumulate while API endpoints
// stay responsive; starting the worker drains the backlog to ready.
func TestMediaWorkerReconnectStormIntegration(t *testing.T) {
	env := newWorkerEnv(t)
	const tenantID = "acme"
	const jobs = 5
	secret := []byte("storm-secret")
	expectedVersion, err := provision.LatestVersion()
	if err != nil {
		t.Fatalf("provision.LatestVersion: %v", err)
	}
	handler := httpapi.NewHandler(httpapi.Deps{
		Ping:          func(ctx context.Context) error { return postgres.Ping(ctx, env.pool) },
		Verifier:      auth.NewVerifier(secret),
		ResolveTenant: postgres.NewTenantResolver(env.pool, expectedVersion).Resolve,
		Puller:        syncpull.NewService(env.pool, secret),
	})

	imageData := workerTestPNG(t, 120, 80)
	fileKeys := make([]string, 0, jobs)
	for i := 0; i < jobs; i++ {
		recordUID := fmt.Sprintf("ord_storm_%d", i)
		fileKey := fmt.Sprintf("tenant_acme/orders/%s/original/01STORM%d/photo.png", recordUID, i)
		env.insertAsset(tenantID, recordUID, fileKey, "image/png", int64(len(imageData)))
		if err := env.store.Put(env.ctx, fileKey, "image/png", imageData); err != nil {
			t.Fatalf("put storm original %d: %v", i, err)
		}
		env.publishJob(tenantID, recordUID, fileKey)
		fileKeys = append(fileKeys, fileKey)
	}
	if depth := env.queueDepth(queue.MediaQueue); depth < jobs {
		t.Fatalf("queue depth with worker stopped = %d, want at least %d", depth, jobs)
	}

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("healthz during backlog = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}
	token, err := auth.Sign(secret, auth.Claims{
		Subject: "user_1",
		Tenant:  tenantID,
		Expiry:  time.Now().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("auth.Sign: %v", err)
	}
	since := url.Values{"since": {syncpull.FormatTimestamp(time.Now().UTC().Add(-time.Minute))}}
	req := httptest.NewRequest(http.MethodGet, "/sync?"+since.Encode(), nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("pull sync during backlog = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}

	env.startWorker(media.Config{
		MaxAttempts: 3,
		RetryDelays: []time.Duration{20 * time.Millisecond, 40 * time.Millisecond},
		Jitter:      0,
	})
	for _, fileKey := range fileKeys {
		state := env.waitAsset(tenantID, fileKey, func(s workerAssetState) bool {
			return s.status == media.StatusReady
		})
		if state.status != media.StatusReady {
			t.Errorf("storm asset %s status = %q, want ready", fileKey, state.status)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && env.queueDepth(queue.MediaQueue) > 0 {
		time.Sleep(25 * time.Millisecond)
	}
	if depth := env.queueDepth(queue.MediaQueue); depth != 0 {
		t.Errorf("media.process depth after drain = %d, want 0", depth)
	}
	if depth := env.queueDepth(queue.MediaDLQ); depth != 0 {
		t.Errorf("media.process.dlq depth after drain = %d, want 0", depth)
	}
}
