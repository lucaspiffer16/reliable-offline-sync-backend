//go:build integration

package httpapi_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	goredis "github.com/redis/go-redis/v9"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/auth"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/httpapi"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/media"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/provision"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/queue"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/redis"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/storage"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/testutil"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/uploads"
)

const uploadBucket = "offline-sync"

type uploadEnv struct {
	t        *testing.T
	ctx      context.Context
	pool     *pgxpool.Pool
	prov     *provision.Provisioner
	rdb      *goredis.Client
	conn     *amqp.Connection
	pub      *queue.Publisher
	store    *storage.Store
	service  *uploads.Service
	handler  http.Handler
	secret   []byte
	mediaURL string
	metrics  *metrics.Metrics
}

func newUploadEnv(t *testing.T) *uploadEnv {
	t.Helper()
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, testutil.StartPostgres(t))
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)

	redisC := testutil.StartRedis(t)
	rdb, err := redis.NewClient(redisC.URL)
	if err != nil {
		t.Fatalf("create redis client: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	rabbitURL := testutil.StartRabbitMQ(t)
	conn, err := queue.Dial(rabbitURL)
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
	store := storage.NewStore(s3Client, uploadBucket)
	if err := store.EnsureBucket(ctx); err != nil {
		t.Fatalf("ensure bucket: %v", err)
	}

	prov := provision.New(pool)
	secret := []byte("upload-integration-secret")
	recorder := metrics.New()
	service := uploads.NewService(pool, store, pub, rdb)
	service.SetMetrics(recorder)
	env := &uploadEnv{
		t: t, ctx: ctx, pool: pool, prov: prov, rdb: rdb, conn: conn,
		pub: pub, store: store, service: service, secret: secret, mediaURL: endpoint, metrics: recorder,
	}
	env.rebuildHandler()
	return env
}

func (e *uploadEnv) rebuildHandler() {
	e.t.Helper()
	expectedVersion, err := provision.LatestVersion()
	if err != nil {
		e.t.Fatalf("provision.LatestVersion: %v", err)
	}
	resolver := postgres.NewTenantResolver(e.pool, expectedVersion)
	e.handler = httpapi.NewHandler(httpapi.Deps{
		Ping:          func(ctx context.Context) error { return postgres.Ping(ctx, e.pool) },
		Verifier:      auth.NewVerifier(e.secret),
		ResolveTenant: resolver.Resolve,
		Uploader:      e.service,
		Metrics:       e.metrics,
	})
}

func (e *uploadEnv) provisionTenant(slug string) {
	e.t.Helper()
	if err := e.prov.ProvisionTenant(e.ctx, slug); err != nil {
		e.t.Fatalf("ProvisionTenant(%q): %v", slug, err)
	}
}

func (e *uploadEnv) seedOrder(tenantID, uid string) {
	e.t.Helper()
	err := postgres.TenantTx(e.ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(e.ctx, `
			INSERT INTO orders (uid, version, status, payload)
			VALUES ($1, 1, 'confirmed', '{}'::jsonb)`, uid)
		return err
	})
	if err != nil {
		e.t.Fatalf("seed order %s/%s: %v", tenantID, uid, err)
	}
}

func (e *uploadEnv) token(tenantID string) string {
	e.t.Helper()
	token, err := auth.Sign(e.secret, auth.Claims{
		Subject: "user_1",
		Tenant:  tenantID,
		Expiry:  time.Now().Add(time.Hour).Unix(),
	})
	if err != nil {
		e.t.Fatalf("auth.Sign: %v", err)
	}
	return token
}

func (e *uploadEnv) post(target, tenantID, body string, withAuth bool) *httptest.ResponseRecorder {
	e.t.Helper()
	req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if withAuth {
		req.Header.Set("Authorization", "Bearer "+e.token(tenantID))
	}
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func (e *uploadEnv) get(target, tenantID string) *httptest.ResponseRecorder {
	e.t.Helper()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("Authorization", "Bearer "+e.token(tenantID))
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func (e *uploadEnv) execTenant(tenantID, query string, args ...any) {
	e.t.Helper()
	err := postgres.TenantTx(e.ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(e.ctx, query, args...)
		return err
	})
	if err != nil {
		e.t.Fatalf("exec tenant %s: %v", tenantID, err)
	}
}

type uploadAssetRow struct {
	status        string
	failureReason string
	checksum      string
	confirmedAt   *time.Time
	queuedAt      *time.Time
	derivedKeys   string
	authorization time.Time
}

func (e *uploadEnv) asset(tenantID, fileKey string) uploadAssetRow {
	e.t.Helper()
	var row uploadAssetRow
	err := postgres.TenantTx(e.ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		return tx.QueryRow(e.ctx, `
			SELECT processing_status, COALESCE(processing_failure_reason, ''), COALESCE(checksum, ''),
			       confirmed_at, queued_at, derived_keys::text, authorization_expires_at
			FROM media_assets WHERE file_key = $1`, fileKey).Scan(
			&row.status, &row.failureReason, &row.checksum,
			&row.confirmedAt, &row.queuedAt, &row.derivedKeys, &row.authorization)
	})
	if err != nil {
		e.t.Fatalf("load asset %s: %v", fileKey, err)
	}
	return row
}

func (e *uploadEnv) queueDepth(name string) int {
	e.t.Helper()
	ch, err := e.conn.Channel()
	if err != nil {
		e.t.Fatalf("open queue inspect channel: %v", err)
	}
	defer func() { _ = ch.Close() }()
	q, err := ch.QueueInspect(name)
	if err != nil {
		e.t.Fatalf("queue inspect %s: %v", name, err)
	}
	return q.Messages
}

type uploadJobBody struct {
	TenantID  string `json:"tenant_id"`
	RecordUID string `json:"record_uid"`
	FileKey   string `json:"file_key"`
	Attempt   int    `json:"attempt"`
}

func (e *uploadEnv) getMediaJob() (uploadJobBody, bool) {
	e.t.Helper()
	ch, err := e.conn.Channel()
	if err != nil {
		e.t.Fatalf("open get channel: %v", err)
	}
	defer func() { _ = ch.Close() }()
	msg, ok, err := ch.Get(queue.MediaQueue, true)
	if err != nil {
		e.t.Fatalf("get media job: %v", err)
	}
	if !ok {
		return uploadJobBody{}, false
	}
	var job uploadJobBody
	if err := json.Unmarshal(msg.Body, &job); err != nil {
		e.t.Fatalf("decode media job: %v (%s)", err, msg.Body)
	}
	return job, true
}

type uploadAuthorizeResponse struct {
	Uploads []struct {
		FileKey      string `json:"file_key"`
		UploadURL    string `json:"upload_url"`
		ExpiresAt    string `json:"expires_at"`
		MaxSizeBytes int64  `json:"max_size_bytes"`
		ContentType  string `json:"content_type"`
	} `json:"uploads"`
}

type uploadErrorResponse struct {
	Code    string `json:"code"`
	Reason  string `json:"reason"`
	FileKey string `json:"file_key"`
}

func decodeUploadJSON[T any](t *testing.T, rec *httptest.ResponseRecorder, wantStatus int) T {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("status = %d, want %d (body %s)", rec.Code, wantStatus, rec.Body.String())
	}
	var out T
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode body: %v (%s)", err, rec.Body.String())
	}
	return out
}

func (e *uploadEnv) authorize(tenantID, recordUID string, files []map[string]any) *httptest.ResponseRecorder {
	e.t.Helper()
	payload, err := json.Marshal(map[string]any{"record_uid": recordUID, "files": files})
	if err != nil {
		e.t.Fatalf("encode authorize: %v", err)
	}
	return e.post("/uploads/authorize", tenantID, string(payload), true)
}

func (e *uploadEnv) authorizeOne(tenantID, recordUID, name, contentType string, data []byte, checksum string) (string, string) {
	e.t.Helper()
	file := map[string]any{
		"name":         name,
		"content_type": contentType,
		"size_bytes":   len(data),
	}
	if checksum != "" {
		file["checksum"] = checksum
	}
	rec := e.authorize(tenantID, recordUID, []map[string]any{file})
	resp := decodeUploadJSON[uploadAuthorizeResponse](e.t, rec, http.StatusCreated)
	if len(resp.Uploads) != 1 {
		e.t.Fatalf("uploads = %d, want 1", len(resp.Uploads))
	}
	return resp.Uploads[0].FileKey, resp.Uploads[0].UploadURL
}

func (e *uploadEnv) putObject(uploadURL, contentType string, data []byte) int {
	e.t.Helper()
	req, err := http.NewRequestWithContext(e.ctx, http.MethodPut, uploadURL, bytes.NewReader(data))
	if err != nil {
		e.t.Fatalf("build put request: %v", err)
	}
	req.Header.Set("Content-Type", contentType)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatalf("put object: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func (e *uploadEnv) confirm(tenantID, recordUID, fileKey, checksum string) *httptest.ResponseRecorder {
	e.t.Helper()
	body := map[string]any{"record_uid": recordUID, "file_key": fileKey}
	if checksum != "" {
		body["checksum"] = checksum
	}
	payload, err := json.Marshal(body)
	if err != nil {
		e.t.Fatalf("encode confirm: %v", err)
	}
	return e.post("/uploads/confirm", tenantID, string(payload), true)
}

func sha256Checksum(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func testPNG(t *testing.T, width, height int) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			img.Set(x, y, color.NRGBA{R: uint8(x * 5), G: uint8(y * 7), B: 90, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func TestUploadPipelineIntegration(t *testing.T) {
	env := newUploadEnv(t)
	env.provisionTenant("acme")
	env.provisionTenant("globex")
	env.seedOrder("acme", "ord_upload")
	env.seedOrder("acme", "ord_other")
	env.seedOrder("globex", "ord_globex")

	imageData := testPNG(t, 40, 20)
	imageChecksum := sha256Checksum(imageData)

	t.Run("authorize scoping presign and validation", func(t *testing.T) {
		rec := env.authorize("acme", "ord_upload", []map[string]any{{
			"name": "photo.png", "content_type": "image/png", "size_bytes": len(imageData), "checksum": imageChecksum,
		}})
		resp := decodeUploadJSON[uploadAuthorizeResponse](t, rec, http.StatusCreated)
		if len(resp.Uploads) != 1 {
			t.Fatalf("uploads = %d", len(resp.Uploads))
		}
		up := resp.Uploads[0]
		keyPattern := regexp.MustCompile(`^tenant_acme/orders/ord_upload/original/[0-9A-Z]{26}/photo\.png$`)
		if !keyPattern.MatchString(up.FileKey) {
			t.Errorf("file_key = %q", up.FileKey)
		}
		if !strings.Contains(up.UploadURL, "X-Amz-Expires=600") || !strings.Contains(up.UploadURL, "X-Amz-Signature=") {
			t.Errorf("upload_url missing short-lived signature: %s", up.UploadURL)
		}
		if !strings.Contains(up.UploadURL, "/offline-sync/"+up.FileKey) {
			t.Errorf("upload_url not scoped to key: %s", up.UploadURL)
		}
		if up.MaxSizeBytes != uploads.MaxFileBytes || up.ContentType != "image/png" {
			t.Errorf("upload metadata = %+v", up)
		}
		expires, err := time.Parse(time.RFC3339Nano, up.ExpiresAt)
		if err != nil {
			t.Fatalf("parse expires_at: %v", err)
		}
		row := env.asset("acme", up.FileKey)
		if row.status != uploads.StatusAuthorized {
			t.Errorf("status = %q, want authorized", row.status)
		}
		if delta := expires.Sub(row.authorization); delta < -2*time.Second || delta > 2*time.Second {
			t.Errorf("expires_at delta = %v, want ~10m authorization window", delta)
		}

		statusRec := env.get("/uploads/status?record_uid=ord_upload&file_key="+up.FileKey, "acme")
		statusResp := decodeUploadJSON[map[string]any](t, statusRec, http.StatusOK)
		if statusResp["processing_status"] != uploads.StatusAuthorized {
			t.Errorf("status resp = %v", statusResp)
		}
		if derived, ok := statusResp["derived_keys"].(map[string]any); !ok || len(derived) != 0 {
			t.Errorf("derived_keys = %#v, want empty object", statusResp["derived_keys"])
		}
		if _, exists := statusResp["processing_failure_reason"]; exists {
			t.Errorf("unexpected failure reason: %v", statusResp)
		}

		// Unknown record and cross-tenant records fail closed.
		rec = env.authorize("acme", "ord_missing", []map[string]any{{
			"name": "photo.png", "content_type": "image/png", "size_bytes": 10,
		}})
		errResp := decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusNotFound)
		if errResp.Code != "RECORD_NOT_FOUND" {
			t.Errorf("missing record code = %q", errResp.Code)
		}
		rec = env.authorize("globex", "ord_upload", []map[string]any{{
			"name": "photo.png", "content_type": "image/png", "size_bytes": 10,
		}})
		errResp = decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusNotFound)
		if errResp.Code != "RECORD_NOT_FOUND" {
			t.Errorf("cross-tenant record code = %q", errResp.Code)
		}

		// File validation reasons.
		manyFiles := make([]map[string]any, 0, uploads.MaxFiles+1)
		for i := 0; i < uploads.MaxFiles+1; i++ {
			manyFiles = append(manyFiles, map[string]any{
				"name": fmt.Sprintf("f%d.png", i), "content_type": "image/png", "size_bytes": 10,
			})
		}
		validationCases := []struct {
			name   string
			files  []map[string]any
			reason string
		}{
			{"too many", manyFiles, uploads.ReasonTooManyFiles},
			{"mime", []map[string]any{{"name": "a.gif", "content_type": "image/gif", "size_bytes": 10}}, uploads.ReasonMIMETypeNotAllowed},
			{"empty size", []map[string]any{{"name": "a.png", "content_type": "image/png", "size_bytes": 0}}, uploads.ReasonFileTooLarge},
			{"oversize", []map[string]any{{"name": "a.png", "content_type": "image/png", "size_bytes": uploads.MaxFileBytes + 1}}, uploads.ReasonFileTooLarge},
			{"checksum", []map[string]any{{"name": "a.png", "content_type": "image/png", "size_bytes": 10, "checksum": "sha256:short"}}, uploads.ReasonInvalidChecksum},
		}
		for _, tc := range validationCases {
			rec := env.authorize("acme", "ord_upload", tc.files)
			errResp := decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusUnprocessableEntity)
			if errResp.Code != "UPLOAD_VALIDATION_FAILED" || errResp.Reason != tc.reason {
				t.Errorf("%s: response = %+v, want reason %s", tc.name, errResp, tc.reason)
			}
		}
		rec = env.post("/uploads/authorize", "acme", `{"record_uid":"ord_upload","files":[{"name":"a.png"}]}`, true)
		errResp = decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusBadRequest)
		if errResp.Code != "INVALID_REQUEST" {
			t.Errorf("shape error code = %q", errResp.Code)
		}
	})

	t.Run("authorize requires authentication", func(t *testing.T) {
		rec := env.post("/uploads/authorize", "acme", `{"record_uid":"ord_upload","files":[]}`, false)
		errResp := decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusUnauthorized)
		if errResp.Code != "UNAUTHENTICATED" {
			t.Errorf("code = %q", errResp.Code)
		}
	})

	t.Run("presigned content type is enforced", func(t *testing.T) {
		fileKey, uploadURL := env.authorizeOne("acme", "ord_other", "typed.png", "image/png", imageData, "")
		if code := env.putObject(uploadURL, "image/jpeg", imageData); code >= 200 && code < 300 {
			t.Errorf("PUT with wrong Content-Type succeeded with %d, want storage rejection", code)
		}
		rec := env.confirm("acme", "ord_other", fileKey, "")
		errResp := decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusUnprocessableEntity)
		if errResp.Reason != uploads.ReasonObjectNotFound || errResp.FileKey != fileKey {
			t.Errorf("confirm after rejected PUT = %+v", errResp)
		}
	})

	t.Run("confirm validation failures", func(t *testing.T) {
		var logs bytes.Buffer
		oldLogger := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
		defer slog.SetDefault(oldLogger)

		// Missing object -> failed asset and no queued job.
		fileKey, _ := env.authorizeOne("acme", "ord_upload", "missing.png", "image/png", imageData, "")
		before := env.queueDepth(queue.MediaQueue)
		rec := env.confirm("acme", "ord_upload", fileKey, "")
		errResp := decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusUnprocessableEntity)
		if errResp.Code != "UPLOAD_VALIDATION_FAILED" || errResp.Reason != uploads.ReasonObjectNotFound || errResp.FileKey != fileKey {
			t.Errorf("missing object confirm = %+v", errResp)
		}
		row := env.asset("acme", fileKey)
		if row.status != uploads.StatusFailed || row.failureReason != uploads.ReasonObjectNotFound {
			t.Errorf("asset after failed confirm = %+v", row)
		}
		if after := env.queueDepth(queue.MediaQueue); after != before {
			t.Errorf("queue depth changed from %d to %d", before, after)
		}

		// Expired authorization leaves state unchanged.
		expiredKey, _ := env.authorizeOne("acme", "ord_upload", "expired.png", "image/png", imageData, "")
		env.execTenant("acme", `UPDATE media_assets SET authorization_expires_at = now() - interval '1 minute' WHERE file_key = $1`, expiredKey)
		rec = env.confirm("acme", "ord_upload", expiredKey, "")
		errResp = decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusUnprocessableEntity)
		if errResp.Reason != uploads.ReasonAuthorizationExpired {
			t.Errorf("expired confirm reason = %q", errResp.Reason)
		}
		if row := env.asset("acme", expiredKey); row.status != uploads.StatusAuthorized {
			t.Errorf("expired asset status = %q, want authorized", row.status)
		}

		// Size mismatch.
		sizeKey, sizeURL := env.authorizeOne("acme", "ord_upload", "size.png", "image/png", make([]byte, 10), "")
		if code := env.putObject(sizeURL, "image/png", imageData); code < 200 || code >= 300 {
			t.Fatalf("PUT valid object status = %d", code)
		}
		rec = env.confirm("acme", "ord_upload", sizeKey, "")
		errResp = decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusUnprocessableEntity)
		if errResp.Reason != uploads.ReasonSizeMismatch {
			t.Errorf("size mismatch reason = %q", errResp.Reason)
		}

		// Checksum mismatch on confirmation.
		badSum := "sha256:" + strings.Repeat("0", 64)
		sumKey, sumURL := env.authorizeOne("acme", "ord_upload", "sum.png", "image/png", imageData, "")
		if code := env.putObject(sumURL, "image/png", imageData); code < 200 || code >= 300 {
			t.Fatalf("PUT checksum object status = %d", code)
		}
		rec = env.confirm("acme", "ord_upload", sumKey, badSum)
		errResp = decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusUnprocessableEntity)
		if errResp.Reason != uploads.ReasonChecksumMismatch {
			t.Errorf("checksum mismatch reason = %q", errResp.Reason)
		}
		if row := env.asset("acme", sumKey); row.status != uploads.StatusFailed {
			t.Errorf("checksum asset status = %q, want failed", row.status)
		}

		// Cross-record and cross-tenant lookups are not found.
		rec = env.confirm("acme", "ord_other", sumKey, "")
		errResp = decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusNotFound)
		if errResp.Code != "UPLOAD_NOT_FOUND" {
			t.Errorf("cross-record confirm code = %q", errResp.Code)
		}
		rec = env.confirm("globex", "ord_upload", sumKey, "")
		errResp = decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusNotFound)
		if errResp.Code != "UPLOAD_NOT_FOUND" {
			t.Errorf("cross-tenant confirm code = %q", errResp.Code)
		}
		rec = env.get("/uploads/status?record_uid=ord_upload&file_key="+sumKey, "globex")
		errResp = decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusNotFound)
		if errResp.Code != "UPLOAD_NOT_FOUND" {
			t.Errorf("cross-tenant status code = %q", errResp.Code)
		}
		if logText := logs.String(); !strings.Contains(logText, `"event":"upload_validation_rejected"`) ||
			!strings.Contains(logText, `"reason":"OBJECT_NOT_FOUND"`) {
			t.Errorf("validation rejection audit event missing from logs: %s", logText)
		}
	})

	t.Run("confirm success idempotency job and marker", func(t *testing.T) {
		fileKey, uploadURL := env.authorizeOne("acme", "ord_upload", "photo.png", "image/png", imageData, imageChecksum)
		if code := env.putObject(uploadURL, "image/png", imageData); code < 200 || code >= 300 {
			t.Fatalf("PUT object status = %d", code)
		}
		before := env.queueDepth(queue.MediaQueue)
		rec := env.confirm("acme", "ord_upload", fileKey, imageChecksum)
		body := decodeUploadJSON[map[string]any](t, rec, http.StatusAccepted)
		if body["record_uid"] != "ord_upload" || body["file_key"] != fileKey || body["processing_status"] != uploads.StatusValidated {
			t.Errorf("confirm body = %v", body)
		}
		row := env.asset("acme", fileKey)
		if row.status != uploads.StatusValidated || row.confirmedAt == nil || row.queuedAt == nil || row.checksum != imageChecksum {
			t.Errorf("validated asset row = %+v", row)
		}

		job, ok := env.getMediaJob()
		if !ok {
			t.Fatal("expected media job on media.process")
		}
		if job.TenantID != "acme" || job.RecordUID != "ord_upload" || job.FileKey != fileKey || job.Attempt != 0 {
			t.Errorf("job = %+v", job)
		}
		if after := env.queueDepth(queue.MediaQueue); after != before {
			t.Errorf("queue depth after job = %d, want %d", after, before)
		}

		markerKey := fmt.Sprintf("t:%s:upload:file:%s:%s", "acme", "ord_upload", fileKey)
		raw, err := env.rdb.Get(env.ctx, markerKey).Bytes()
		if err != nil {
			t.Fatalf("read redis marker %s: %v", markerKey, err)
		}
		var marker map[string]any
		if err := json.Unmarshal(raw, &marker); err != nil {
			t.Fatalf("decode marker: %v", err)
		}
		if marker["processing_status"] != uploads.StatusValidated || marker["checksum"] != imageChecksum || marker["queued_at"] == nil {
			t.Errorf("marker = %v", marker)
		}
		if ttl := env.rdb.TTL(env.ctx, markerKey).Val(); ttl <= 0 || ttl > uploads.UploadMarkerTTL {
			t.Errorf("marker ttl = %v", ttl)
		}

		// Identical replay returns current status and never enqueues again.
		rec = env.confirm("acme", "ord_upload", fileKey, imageChecksum)
		body = decodeUploadJSON[map[string]any](t, rec, http.StatusAccepted)
		if body["processing_status"] != uploads.StatusValidated {
			t.Errorf("replay body = %v", body)
		}
		if _, ok := env.getMediaJob(); ok {
			t.Fatal("replay enqueued a second media job")
		}

		// Different checksum on a confirmed asset is rejected without state change.
		rec = env.confirm("acme", "ord_upload", fileKey, "sha256:"+strings.Repeat("f", 64))
		errResp := decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusUnprocessableEntity)
		if errResp.Reason != uploads.ReasonChecksumMismatch || errResp.FileKey != fileKey {
			t.Errorf("different checksum replay = %+v", errResp)
		}
		if row := env.asset("acme", fileKey); row.status != uploads.StatusValidated {
			t.Errorf("asset changed after mismatched replay: %+v", row)
		}

		// Status endpoint reports derived keys once ready and failed reasons.
		env.execTenant("acme", `UPDATE media_assets SET processing_status = 'ready', derived_keys = '{"thumbnail":"derived-key"}'::jsonb WHERE file_key = $1`, fileKey)
		statusRec := env.get("/uploads/status?record_uid=ord_upload&file_key="+fileKey, "acme")
		statusResp := decodeUploadJSON[map[string]any](t, statusRec, http.StatusOK)
		if statusResp["processing_status"] != uploads.StatusReady {
			t.Errorf("status = %v", statusResp)
		}
		derived, _ := statusResp["derived_keys"].(map[string]any)
		if derived["thumbnail"] != "derived-key" {
			t.Errorf("derived_keys = %v", derived)
		}

		failedKey, _ := env.authorizeOne("acme", "ord_upload", "fail.png", "image/png", imageData, "")
		env.confirm("acme", "ord_upload", failedKey, "")
		statusRec = env.get("/uploads/status?record_uid=ord_upload&file_key="+failedKey, "acme")
		statusResp = decodeUploadJSON[map[string]any](t, statusRec, http.StatusOK)
		if statusResp["processing_status"] != uploads.StatusFailed || statusResp["processing_failure_reason"] != uploads.ReasonObjectNotFound {
			t.Errorf("failed status = %v", statusResp)
		}
	})

	t.Run("unconfirmed upload remains untrusted", func(t *testing.T) {
		fileKey, uploadURL := env.authorizeOne("acme", "ord_upload", "orphan.png", "image/png", imageData, imageChecksum)
		if code := env.putObject(uploadURL, "image/png", imageData); code < 200 || code >= 300 {
			t.Fatalf("PUT orphan object status = %d", code)
		}
		before := env.queueDepth(queue.MediaQueue)
		row := env.asset("acme", fileKey)
		if row.status != uploads.StatusAuthorized || row.confirmedAt != nil || row.queuedAt != nil {
			t.Errorf("unconfirmed asset row = %+v, want authorized without confirm/queue", row)
		}
		statusRec := env.get("/uploads/status?record_uid=ord_upload&file_key="+fileKey, "acme")
		statusResp := decodeUploadJSON[map[string]any](t, statusRec, http.StatusOK)
		if statusResp["processing_status"] != uploads.StatusAuthorized {
			t.Errorf("unconfirmed status = %v, want authorized", statusResp)
		}
		if _, exists := statusResp["processing_failure_reason"]; exists {
			t.Errorf("unconfirmed asset has failure reason: %v", statusResp)
		}
		if derived, ok := statusResp["derived_keys"].(map[string]any); !ok || len(derived) != 0 {
			t.Errorf("unconfirmed derived_keys = %#v, want empty", statusResp["derived_keys"])
		}
		if after := env.queueDepth(queue.MediaQueue); after != before {
			t.Errorf("queue depth changed for unconfirmed upload: %d -> %d", before, after)
		}
		derivedKey, err := media.DerivedThumbnailKey(fileKey)
		if err != nil {
			t.Fatalf("DerivedThumbnailKey: %v", err)
		}
		if _, err := env.store.Get(env.ctx, derivedKey); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("unconfirmed upload has derived object err=%v, want ErrNotFound", err)
		}
	})

	t.Run("expired bearer rejected and fresh token succeeds", func(t *testing.T) {
		body := `{"record_uid":"ord_upload","files":[{"name":"auth.png","content_type":"image/png","size_bytes":10}]}`
		expiredToken, err := auth.Sign(env.secret, auth.Claims{
			Subject: "user_1",
			Tenant:  "acme",
			Expiry:  time.Now().Add(-time.Hour).Unix(),
		})
		if err != nil {
			t.Fatalf("sign expired token: %v", err)
		}
		req := httptest.NewRequest(http.MethodPost, "/uploads/authorize", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+expiredToken)
		rec := httptest.NewRecorder()
		env.handler.ServeHTTP(rec, req)
		errResp := decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusUnauthorized)
		if errResp.Code != "UNAUTHENTICATED" {
			t.Errorf("expired token code = %q, want UNAUTHENTICATED", errResp.Code)
		}
		rec = env.post("/uploads/authorize", "acme", body, true)
		decodeUploadJSON[uploadAuthorizeResponse](t, rec, http.StatusCreated)
	})

	t.Run("metrics record upload validation outcomes", func(t *testing.T) {
		before := scrapeMetricsBody(t, env.metrics)
		passedBefore := metricValue(t, before, "upload_validation_passed_total")
		mimeBefore := metricValue(t, before, `upload_validation_failed_total{reason="MIME_TYPE_NOT_ALLOWED"}`)
		missingBefore := metricValue(t, before, `upload_validation_failed_total{reason="OBJECT_NOT_FOUND"}`)

		rec := env.authorize("acme", "ord_upload", []map[string]any{{
			"name": "metrics.gif", "content_type": "image/gif", "size_bytes": 10,
		}})
		errResp := decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusUnprocessableEntity)
		if errResp.Reason != uploads.ReasonMIMETypeNotAllowed {
			t.Fatalf("authorize reason = %q, want %q", errResp.Reason, uploads.ReasonMIMETypeNotAllowed)
		}
		fileKey, _ := env.authorizeOne("acme", "ord_upload", "metrics.png", "image/png", imageData, "")
		rec = env.confirm("acme", "ord_upload", fileKey, "")
		errResp = decodeUploadJSON[uploadErrorResponse](t, rec, http.StatusUnprocessableEntity)
		if errResp.Reason != uploads.ReasonObjectNotFound {
			t.Fatalf("confirm reason = %q, want %q", errResp.Reason, uploads.ReasonObjectNotFound)
		}

		after := scrapeMetricsBody(t, env.metrics)
		if delta := metricValue(t, after, "upload_validation_passed_total") - passedBefore; delta != 1 {
			t.Errorf("upload_validation_passed_total delta = %v, want 1", delta)
		}
		if delta := metricValue(t, after, `upload_validation_failed_total{reason="MIME_TYPE_NOT_ALLOWED"}`) - mimeBefore; delta != 1 {
			t.Errorf("MIME_TYPE_NOT_ALLOWED delta = %v, want 1", delta)
		}
		if delta := metricValue(t, after, `upload_validation_failed_total{reason="OBJECT_NOT_FOUND"}`) - missingBefore; delta != 1 {
			t.Errorf("OBJECT_NOT_FOUND delta = %v, want 1", delta)
		}
	})
}
