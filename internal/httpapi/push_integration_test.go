//go:build integration

package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/auth"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/httpapi"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/provision"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/redis"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpull"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpush"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/testutil"
)

type pushEnv struct {
	t       *testing.T
	ctx     context.Context
	pool    *pgxpool.Pool
	prov    *provision.Provisioner
	rdb     *goredis.Client
	redisC  *testutil.RedisContainer
	service *syncpush.Service
	handler http.Handler
	secret  []byte
	metrics *metrics.Metrics
}

func newPushEnv(t *testing.T) *pushEnv {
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

	prov := provision.New(pool)
	secret := []byte("push-integration-secret")
	recorder := metrics.New()
	service := syncpush.NewService(pool, rdb)
	service.SetMetrics(recorder)
	env := &pushEnv{
		t: t, ctx: ctx, pool: pool, prov: prov, rdb: rdb, redisC: redisC,
		service: service, secret: secret, metrics: recorder,
	}
	env.handler = env.buildHandler()
	t.Cleanup(func() { _ = env.rdb.Close() })
	return env
}

func (e *pushEnv) buildHandler() http.Handler {
	e.t.Helper()
	expectedVersion, err := provision.LatestVersion()
	if err != nil {
		e.t.Fatalf("provision.LatestVersion: %v", err)
	}
	resolver := postgres.NewTenantResolver(e.pool, expectedVersion)
	return httpapi.NewHandler(httpapi.Deps{
		Ping:          func(ctx context.Context) error { return postgres.Ping(ctx, e.pool) },
		Verifier:      auth.NewVerifier(e.secret),
		ResolveTenant: resolver.Resolve,
		Puller:        syncpull.NewService(e.pool, e.secret),
		Pusher:        e.service,
		Metrics:       e.metrics,
	})
}

func (e *pushEnv) reconnectRedis() {
	e.t.Helper()
	if e.rdb != nil {
		_ = e.rdb.Close()
	}
	rdb, err := redis.NewClient(e.redisC.URL)
	if err != nil {
		e.t.Fatalf("create redis client after restart: %v", err)
	}
	e.rdb = rdb
	e.service = syncpush.NewService(e.pool, rdb)
	e.service.SetMetrics(e.metrics)
	e.handler = e.buildHandler()
	e.waitRedis()
}

func (e *pushEnv) provisionTenant(slug string) {
	e.t.Helper()
	if err := e.prov.ProvisionTenant(e.ctx, slug); err != nil {
		e.t.Fatalf("ProvisionTenant(%q): %v", slug, err)
	}
}

func (e *pushEnv) token(tenantID string) string {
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

func (e *pushEnv) dbNow() time.Time {
	e.t.Helper()
	var now time.Time
	if err := e.pool.QueryRow(e.ctx, "SELECT now()").Scan(&now); err != nil {
		e.t.Fatalf("query now(): %v", err)
	}
	return now.UTC()
}

func (e *pushEnv) seedOrder(tenantID, uid string, version int64, status, payload string, updatedAt time.Time) {
	e.t.Helper()
	err := postgres.TenantTx(e.ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(e.ctx, `
			INSERT INTO orders (uid, version, status, payload, created_at, updated_at)
			VALUES ($1, $2, $3, $4::jsonb, $5, $5)`,
			uid, version, status, payload, updatedAt)
		return err
	})
	if err != nil {
		e.t.Fatalf("seed order %s/%s: %v", tenantID, uid, err)
	}
}

func (e *pushEnv) seedTombstone(tenantID, uid string, deletedAt time.Time) {
	e.t.Helper()
	err := postgres.TenantTx(e.ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(e.ctx, `INSERT INTO tombstones (uid, deleted_at) VALUES ($1, $2)`, uid, deletedAt)
		return err
	})
	if err != nil {
		e.t.Fatalf("seed tombstone %s/%s: %v", tenantID, uid, err)
	}
}

func (e *pushEnv) post(target, tenantID, body, idempotencyKey string) *httptest.ResponseRecorder {
	e.t.Helper()
	req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+e.token(tenantID))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-Id", "ignored_tenant")
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func (e *pushEnv) get(target, tenantID string) *httptest.ResponseRecorder {
	e.t.Helper()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("Authorization", "Bearer "+e.token(tenantID))
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

type pushRegisterBody struct {
	RequestID string               `json:"request_id"`
	Results   []syncpush.UIDResult `json:"results"`
	ExpiresAt string               `json:"expires_at"`
}

type pushCommitBody struct {
	RequestID         string   `json:"request_id"`
	Status            string   `json:"status"`
	CommittedUIDs     []string `json:"committed_uids"`
	AlreadySyncedUIDs []string `json:"already_synced_uids"`
}

func decodePushRegister(t *testing.T, rec *httptest.ResponseRecorder) pushRegisterBody {
	t.Helper()
	checkStatus(t, rec, http.StatusOK)
	var body pushRegisterBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode register body: %v (%s)", err, rec.Body.String())
	}
	return body
}

func decodePushCommit(t *testing.T, rec *httptest.ResponseRecorder) pushCommitBody {
	t.Helper()
	checkStatus(t, rec, http.StatusOK)
	var body pushCommitBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode commit body: %v (%s)", err, rec.Body.String())
	}
	return body
}

func resultsByUID(results []syncpush.UIDResult) map[string]syncpush.UIDResult {
	out := make(map[string]syncpush.UIDResult, len(results))
	for _, result := range results {
		out[result.UID] = result
	}
	return out
}

func (e *pushEnv) getOrder(tenantID, uid string) (bool, int64, string, string, string) {
	e.t.Helper()
	var (
		exists  bool
		version int64
		status  string
		payload string
		lastReq string
	)
	err := postgres.TenantTx(e.ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		err := tx.QueryRow(e.ctx, `
			SELECT version, status, payload::text, COALESCE(last_request_id, '')
			FROM orders WHERE uid = $1`, uid).Scan(&version, &status, &payload, &lastReq)
		if err == pgx.ErrNoRows {
			return nil
		}
		if err != nil {
			return err
		}
		exists = true
		return nil
	})
	if err != nil {
		e.t.Fatalf("get order %s/%s: %v", tenantID, uid, err)
	}
	return exists, version, status, payload, lastReq
}

func (e *pushEnv) getSyncRequest(tenantID, requestID string) (bool, string, []string) {
	e.t.Helper()
	var (
		exists    bool
		hash      string
		committed []string
	)
	err := postgres.TenantTx(e.ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		var raw []byte
		err := tx.QueryRow(e.ctx, `
			SELECT payload_hash, committed_uids::text FROM sync_requests WHERE request_id = $1`,
			requestID).Scan(&hash, &raw)
		if err == pgx.ErrNoRows {
			return nil
		}
		if err != nil {
			return err
		}
		exists = true
		return json.Unmarshal(raw, &committed)
	})
	if err != nil {
		e.t.Fatalf("get sync_request %s/%s: %v", tenantID, requestID, err)
	}
	return exists, hash, committed
}

type markerOp struct {
	PayloadHash string          `json:"payload_hash"`
	State       string          `json:"state"`
	Result      json.RawMessage `json:"result"`
	ExpiresAt   string          `json:"expires_at"`
}

type markerDoc struct {
	Register *markerOp `json:"register"`
	Commit   *markerOp `json:"commit"`
}

type uidMarkerDoc struct {
	Status    string `json:"status"`
	RequestID string `json:"request_id"`
	Reason    string `json:"reason"`
	ExpiresAt string `json:"expires_at"`
}

func (e *pushEnv) marker(key string) markerDoc {
	e.t.Helper()
	raw, err := e.rdb.Get(e.ctx, key).Bytes()
	if err != nil {
		e.t.Fatalf("get redis key %q: %v", key, err)
	}
	var doc markerDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		e.t.Fatalf("decode redis key %q: %v", key, err)
	}
	return doc
}

func (e *pushEnv) uidMarker(key string) uidMarkerDoc {
	e.t.Helper()
	raw, err := e.rdb.Get(e.ctx, key).Bytes()
	if err != nil {
		e.t.Fatalf("get redis uid key %q: %v", key, err)
	}
	var doc uidMarkerDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		e.t.Fatalf("decode redis uid key %q: %v", key, err)
	}
	return doc
}

func (e *pushEnv) ttl(key string) time.Duration {
	e.t.Helper()
	dur, err := e.rdb.TTL(e.ctx, key).Result()
	if err != nil {
		e.t.Fatalf("ttl %q: %v", key, err)
	}
	return dur
}

func (e *pushEnv) waitRedis() {
	e.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if err := e.rdb.Ping(e.ctx).Err(); err == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	e.t.Fatal("redis did not become reachable")
}

func TestSyncPushIntegration(t *testing.T) {
	env := newPushEnv(t)

	t.Run("register commit replay and mismatch", func(t *testing.T) {
		env.provisionTenant("push")
		base := env.dbNow()
		env.seedOrder("push", "ord_existing", 2, "confirmed", `{"n":1}`, base.Add(-time.Hour))
		env.seedTombstone("push", "ord_tomb", base.Add(-time.Hour))

		registerBody := `{"request_id":"req_1","device_id":"dev_1","uids":["ord_new","ord_existing","ord_tomb"]}`
		_, registerFP, err := syncpush.ParseRegisterRequest([]byte(registerBody), "req_1")
		if err != nil {
			t.Fatalf("ParseRegisterRequest: %v", err)
		}
		rec := env.post("/sync/batches/register", "push", registerBody, "req_1")
		reg := decodePushRegister(t, rec)
		if reg.RequestID != "req_1" || len(reg.Results) != 3 {
			t.Fatalf("register response = %+v", reg)
		}
		byUID := resultsByUID(reg.Results)
		if byUID["ord_new"].Status != syncpush.StatusAccepted {
			t.Errorf("ord_new = %+v", byUID["ord_new"])
		}
		if byUID["ord_existing"].Status != syncpush.StatusAlreadySynced {
			t.Errorf("ord_existing = %+v", byUID["ord_existing"])
		}
		if byUID["ord_tomb"].Status != syncpush.StatusRejected || byUID["ord_tomb"].Reason != syncpush.ReasonUIDDeleted {
			t.Errorf("ord_tomb = %+v", byUID["ord_tomb"])
		}
		expiresAt, err := time.Parse(syncpush.TimeFormat, reg.ExpiresAt)
		if err != nil {
			t.Fatalf("expires_at %q: %v", reg.ExpiresAt, err)
		}
		if expiresAt.Before(base.Add(23*time.Hour)) || expiresAt.After(base.Add(25*time.Hour)) {
			t.Errorf("expires_at = %v, want about 24h after %v", expiresAt, base)
		}

		reqKey := "t:push:sync:req:req_1"
		doc := env.marker(reqKey)
		if doc.Register == nil || doc.Register.State != "complete" || doc.Register.PayloadHash != registerFP {
			t.Fatalf("register marker = %+v", doc.Register)
		}
		if ttl := env.ttl(reqKey); ttl < 23*time.Hour || ttl > 25*time.Hour {
			t.Errorf("request marker ttl = %v, want ~24h", ttl)
		}
		var storedResult pushRegisterBody
		if err := json.Unmarshal(doc.Register.Result, &storedResult); err != nil {
			t.Fatalf("decode stored register result: %v", err)
		}
		if storedResult.RequestID != "req_1" || storedResult.ExpiresAt != reg.ExpiresAt || len(storedResult.Results) != 3 {
			t.Errorf("stored register result = %+v", storedResult)
		}
		uidNew := env.uidMarker("t:push:sync:uid:ord_new")
		if uidNew.Status != syncpush.StatusAccepted || uidNew.RequestID != "req_1" || uidNew.ExpiresAt != reg.ExpiresAt {
			t.Errorf("ord_new uid marker = %+v", uidNew)
		}
		if ttl := env.ttl("t:push:sync:uid:ord_new"); ttl < 23*time.Hour || ttl > 25*time.Hour {
			t.Errorf("uid marker ttl = %v, want ~24h", ttl)
		}
		uidTomb := env.uidMarker("t:push:sync:uid:ord_tomb")
		if uidTomb.Status != syncpush.StatusRejected || uidTomb.Reason != syncpush.ReasonUIDDeleted {
			t.Errorf("ord_tomb uid marker = %+v", uidTomb)
		}

		// Identical register replay returns the stored response.
		replayRec := env.post("/sync/batches/register", "push", registerBody, "req_1")
		checkStatus(t, replayRec, http.StatusOK)
		if replayRec.Body.String() != rec.Body.String() {
			t.Errorf("register replay body = %s, want %s", replayRec.Body.String(), rec.Body.String())
		}
		// Same request_id with a different register payload is reused.
		mismatch := `{"request_id":"req_1","device_id":"dev_1","uids":["ord_new"]}`
		checkErrorCode(t, env.post("/sync/batches/register", "push", mismatch, "req_1"),
			http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED")
		checkErrorCode(t, env.post("/sync/batches/register", "push", registerBody, "other_key"),
			http.StatusBadRequest, "INVALID_REQUEST")

		commitBody := `{"request_id":"req_1","records":[{"uid":"ord_new","version":0,"payload":{"total":149.9,"customer_id":"cus_1"}}]}`
		_, commitFP, err := syncpush.ParseCommitRequest([]byte(commitBody), "req_1")
		if err != nil {
			t.Fatalf("ParseCommitRequest: %v", err)
		}
		commitRec := env.post("/sync/batches/commit", "push", commitBody, "req_1")
		committed := decodePushCommit(t, commitRec)
		if committed.Status != syncpush.CommitStatusCommitted ||
			len(committed.CommittedUIDs) != 1 || committed.CommittedUIDs[0] != "ord_new" ||
			len(committed.AlreadySyncedUIDs) != 0 {
			t.Fatalf("commit response = %+v", committed)
		}
		exists, version, status, payload, lastReq := env.getOrder("push", "ord_new")
		if !exists || version != 1 || status != "confirmed" || lastReq != "req_1" {
			t.Errorf("ord_new row exists=%v version=%d status=%q last_request=%q", exists, version, status, lastReq)
		}
		var payloadMap map[string]any
		if err := json.Unmarshal([]byte(payload), &payloadMap); err != nil || payloadMap["customer_id"] != "cus_1" {
			t.Errorf("ord_new payload = %s (err %v)", payload, err)
		}
		ok, hash, committedUIDs := env.getSyncRequest("push", "req_1")
		if !ok || hash != commitFP || len(committedUIDs) != 1 || committedUIDs[0] != "ord_new" {
			t.Errorf("sync_requests row ok=%v hash=%q uids=%v", ok, hash, committedUIDs)
		}
		doc = env.marker(reqKey)
		if doc.Commit == nil || doc.Commit.State != "complete" || doc.Commit.PayloadHash != commitFP {
			t.Errorf("commit marker = %+v", doc.Commit)
		}
		if doc.Register == nil || doc.Register.State != "complete" {
			t.Errorf("register marker lost after commit: %+v", doc.Register)
		}
		var storedCommit struct {
			CommittedUIDs []string `json:"committed_uids"`
		}
		if err := json.Unmarshal(doc.Commit.Result, &storedCommit); err != nil || len(storedCommit.CommittedUIDs) != 1 {
			t.Errorf("stored commit result = %+v (err %v)", storedCommit, err)
		}
		if synced := env.ttl("t:push:sync:synced:orders:ord_new"); synced < 6*24*time.Hour || synced > 8*24*time.Hour {
			t.Errorf("synced marker ttl = %v, want ~7d", synced)
		}
		val, err := env.rdb.Get(env.ctx, "t:push:sync:synced:orders:ord_new").Result()
		if err != nil || val != "1" {
			t.Errorf("synced marker value = %q err=%v, want 1", val, err)
		}

		// Identical commit replay returns replayed with the stored UIDs and no version bump.
		replayCommit := env.post("/sync/batches/commit", "push", commitBody, "req_1")
		replayed := decodePushCommit(t, replayCommit)
		if replayed.Status != syncpush.CommitStatusReplayed ||
			len(replayed.CommittedUIDs) != 1 || replayed.CommittedUIDs[0] != "ord_new" ||
			len(replayed.AlreadySyncedUIDs) != 0 {
			t.Errorf("commit replay = %+v", replayed)
		}
		_, version, _, _, _ = env.getOrder("push", "ord_new")
		if version != 1 {
			t.Errorf("ord_new version after replay = %d, want 1", version)
		}
		// Same request_id with a changed commit payload is reused.
		changedCommit := `{"request_id":"req_1","records":[{"uid":"ord_new","version":1,"payload":{"total":1}}]}`
		checkErrorCode(t, env.post("/sync/batches/commit", "push", changedCommit, "req_1"),
			http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED")
		_, version, _, _, _ = env.getOrder("push", "ord_new")
		if version != 1 {
			t.Errorf("ord_new version after mismatched commit = %d, want 1", version)
		}

		// Commit without registration.
		unregistered := `{"request_id":"req_unreg","records":[{"uid":"ord_new","version":1,"payload":{"x":1}}]}`
		unregRec := env.post("/sync/batches/commit", "push", unregistered, "req_unreg")
		checkErrorCode(t, unregRec, http.StatusUnprocessableEntity, "UID_NOT_REGISTERED")
		var uidErr struct {
			UID string `json:"uid"`
		}
		if err := json.Unmarshal(unregRec.Body.Bytes(), &uidErr); err != nil || uidErr.UID != "ord_new" {
			t.Errorf("uid not registered body = %s err=%v", unregRec.Body.String(), err)
		}

		// Commit of a rejected (tombstoned) UID is not registered.
		rejectedReg := `{"request_id":"req_rej","device_id":"dev_1","uids":["ord_tomb"]}`
		rejected := decodePushRegister(t, env.post("/sync/batches/register", "push", rejectedReg, "req_rej"))
		if len(rejected.Results) != 1 || rejected.Results[0].Status != syncpush.StatusRejected {
			t.Fatalf("rejected register = %+v", rejected)
		}
		rejectedCommit := `{"request_id":"req_rej","records":[{"uid":"ord_tomb","version":0,"payload":{"x":1}}]}`
		checkErrorCode(t, env.post("/sync/batches/commit", "push", rejectedCommit, "req_rej"),
			http.StatusUnprocessableEntity, "UID_NOT_REGISTERED")
	})

	t.Run("version conflicts roll back the whole batch", func(t *testing.T) {
		env.provisionTenant("conf")
		base := env.dbNow()
		registerBody := `{"request_id":"req_c","device_id":"dev_1","uids":["ord_good","ord_stale","ord_deleted","ord_missing"]}`
		reg := decodePushRegister(t, env.post("/sync/batches/register", "conf", registerBody, "req_c"))
		for _, result := range reg.Results {
			if result.Status != syncpush.StatusAccepted {
				t.Fatalf("register result = %+v, want all accepted", result)
			}
		}
		// State changes after registration, as with concurrent devices or web edits.
		env.seedOrder("conf", "ord_stale", 4, "approved", `{"n":"server"}`, base)
		env.seedTombstone("conf", "ord_deleted", base)

		commitBody := `{"request_id":"req_c","records":[
			{"uid":"ord_good","version":0,"payload":{"n":1}},
			{"uid":"ord_stale","version":3,"payload":{"n":2}},
			{"uid":"ord_deleted","version":0,"payload":{"n":3}},
			{"uid":"ord_missing","version":2,"payload":{"n":4}}
		]}`
		rec := env.post("/sync/batches/commit", "conf", commitBody, "req_c")
		checkErrorCode(t, rec, http.StatusConflict, "VERSION_CONFLICT")
		var conflict struct {
			Code            string                   `json:"code"`
			UID             string                   `json:"uid"`
			ExpectedVersion int64                    `json:"expected_version"`
			ReceivedVersion int64                    `json:"received_version"`
			CurrentRecord   *syncpush.ConflictRecord `json:"current_record"`
			Conflicts       []syncpush.Conflict      `json:"conflicts"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &conflict); err != nil {
			t.Fatalf("decode conflict: %v", err)
		}
		if conflict.UID != "ord_stale" || conflict.ExpectedVersion != 4 || conflict.ReceivedVersion != 3 {
			t.Errorf("top-level conflict = %+v", conflict)
		}
		if conflict.CurrentRecord == nil || conflict.CurrentRecord.UID != "ord_stale" ||
			conflict.CurrentRecord.Version != 4 || conflict.CurrentRecord.Status != "approved" {
			t.Errorf("current_record = %+v", conflict.CurrentRecord)
		}
		if len(conflict.Conflicts) != 3 {
			t.Fatalf("conflicts = %+v, want 3", conflict.Conflicts)
		}
		wantReasons := []string{
			syncpush.ConflictReasonVersion,
			syncpush.ConflictReasonDeleted,
			syncpush.ConflictReasonMissingBase,
		}
		for i, want := range wantReasons {
			if conflict.Conflicts[i].Reason != want {
				t.Errorf("conflict[%d].reason = %q, want %q", i, conflict.Conflicts[i].Reason, want)
			}
		}
		if conflict.Conflicts[0].CurrentRecord == nil || conflict.Conflicts[0].CurrentRecord.Version != 4 {
			t.Errorf("version conflict current_record = %+v", conflict.Conflicts[0].CurrentRecord)
		}
		if conflict.Conflicts[1].CurrentRecord != nil || conflict.Conflicts[2].CurrentRecord != nil {
			t.Errorf("deleted/missing conflicts must have null current_record: %+v", conflict.Conflicts)
		}

		// Full rollback: the valid insert before the conflicts must not exist.
		if exists, _, _, _, _ := env.getOrder("conf", "ord_good"); exists {
			t.Error("ord_good was committed despite conflict; batch must roll back")
		}
		if exists, _, _, _, _ := env.getOrder("conf", "ord_missing"); exists {
			t.Error("ord_missing was committed despite MISSING_BASE_VERSION")
		}
		_, version, status, _, _ := env.getOrder("conf", "ord_stale")
		if version != 4 || status != "approved" {
			t.Errorf("ord_stale changed to version=%d status=%q, want unchanged 4/approved", version, status)
		}
		if ok, _, _ := env.getSyncRequest("conf", "req_c"); ok {
			t.Error("sync_requests row inserted for failed commit")
		}
		doc := env.marker("t:conf:sync:req:req_c")
		if doc.Commit != nil {
			t.Errorf("commit in-progress marker not released: %+v", doc.Commit)
		}
		if doc.Register == nil || doc.Register.State != "complete" {
			t.Errorf("register marker missing after conflict: %+v", doc.Register)
		}
	})

	t.Run("update paths preserve status and increment version", func(t *testing.T) {
		env.provisionTenant("upd")
		base := env.dbNow()
		reg := decodePushRegister(t, env.post("/sync/batches/register", "upd",
			`{"request_id":"req_u","device_id":"dev_1","uids":["ord_upd","ord_keep"]}`, "req_u"))
		if len(reg.Results) != 2 {
			t.Fatalf("register = %+v", reg)
		}
		env.seedOrder("upd", "ord_upd", 4, "approved", `{"n":"old"}`, base)
		env.seedOrder("upd", "ord_keep", 1, "approved", `{"n":"old"}`, base)

		commitBody := `{"request_id":"req_u","records":[
			{"uid":"ord_upd","version":4,"status":"shipped","payload":{"n":"new1"}},
			{"uid":"ord_keep","version":1,"payload":{"n":"new2"}}
		]}`
		committed := decodePushCommit(t, env.post("/sync/batches/commit", "upd", commitBody, "req_u"))
		if committed.Status != syncpush.CommitStatusCommitted || len(committed.CommittedUIDs) != 2 {
			t.Fatalf("commit = %+v", committed)
		}
		_, version, status, _, lastReq := env.getOrder("upd", "ord_upd")
		if version != 5 || status != "shipped" || lastReq != "req_u" {
			t.Errorf("ord_upd version=%d status=%q last_request=%q, want 5/shipped/req_u", version, status, lastReq)
		}
		_, version, status, _, lastReq = env.getOrder("upd", "ord_keep")
		if version != 2 || status != "approved" || lastReq != "req_u" {
			t.Errorf("ord_keep version=%d status=%q last_request=%q, want 2/approved/req_u", version, status, lastReq)
		}
	})

	t.Run("expired UID registration marker is rejected", func(t *testing.T) {
		env.provisionTenant("exp")
		decodePushRegister(t, env.post("/sync/batches/register", "exp",
			`{"request_id":"req_exp","device_id":"dev_1","uids":["ord_exp"]}`, "req_exp"))
		key := "t:exp:sync:uid:ord_exp"
		marker := env.uidMarker(key)
		marker.ExpiresAt = "2000-01-01T00:00:00.000000Z"
		raw, err := json.Marshal(marker)
		if err != nil {
			t.Fatalf("marshal marker: %v", err)
		}
		if err := env.rdb.Set(env.ctx, key, raw, syncpush.UIDMarkerTTL).Err(); err != nil {
			t.Fatalf("overwrite uid marker: %v", err)
		}
		checkErrorCode(t, env.post("/sync/batches/commit", "exp",
			`{"request_id":"req_exp","records":[{"uid":"ord_exp","version":0,"payload":{"n":1}}]}`, "req_exp"),
			http.StatusUnprocessableEntity, "UID_NOT_REGISTERED")
		if exists, _, _, _, _ := env.getOrder("exp", "ord_exp"); exists {
			t.Error("ord_exp committed with expired registration")
		}
	})

	t.Run("tenant isolation for push markers and schemas", func(t *testing.T) {
		env.provisionTenant("talpha")
		env.provisionTenant("tbeta")
		for _, tenantID := range []string{"talpha", "tbeta"} {
			register := decodePushRegister(t, env.post("/sync/batches/register", tenantID,
				`{"request_id":"req_shared","device_id":"dev_1","uids":["ord_shared"]}`, "req_shared"))
			if len(register.Results) != 1 || register.Results[0].Status != syncpush.StatusAccepted {
				t.Fatalf("%s register = %+v", tenantID, register)
			}
		}
		for _, tenantID := range []string{"talpha", "tbeta"} {
			committed := decodePushCommit(t, env.post("/sync/batches/commit", tenantID,
				`{"request_id":"req_shared","records":[{"uid":"ord_shared","version":0,"payload":{"tenant":"`+tenantID+`"}}]}`, "req_shared"))
			if committed.Status != syncpush.CommitStatusCommitted {
				t.Fatalf("%s commit = %+v", tenantID, committed)
			}
			if exists, _, _, _, _ := env.getOrder(tenantID, "ord_shared"); !exists {
				t.Errorf("%s ord_shared missing", tenantID)
			}
		}
		for _, tenantID := range []string{"talpha", "tbeta"} {
			doc := env.marker("t:" + tenantID + ":sync:req:req_shared")
			if doc.Commit == nil || doc.Commit.State != "complete" {
				t.Errorf("%s commit marker = %+v", tenantID, doc.Commit)
			}
		}
	})
}

func TestSyncPushConcurrentRequestIntegration(t *testing.T) {
	env := newPushEnv(t)
	env.provisionTenant("conc")
	decodePushRegister(t, env.post("/sync/batches/register", "conc",
		`{"request_id":"req_p","device_id":"dev_1","uids":["ord_conc"]}`, "req_p"))

	// Hold an exclusive table lock so the first commit blocks mid-transaction
	// after acquiring the Redis in-progress marker.
	conn, err := env.pool.Acquire(env.ctx)
	if err != nil {
		t.Fatalf("acquire conn: %v", err)
	}
	tx, err := conn.Begin(env.ctx)
	if err != nil {
		conn.Release()
		t.Fatalf("begin lock tx: %v", err)
	}
	if _, err := tx.Exec(env.ctx, `LOCK TABLE tenant_conc.orders IN ACCESS EXCLUSIVE MODE`); err != nil {
		_ = tx.Rollback(env.ctx)
		conn.Release()
		t.Fatalf("lock orders: %v", err)
	}

	body := `{"request_id":"req_p","records":[{"uid":"ord_conc","version":0,"payload":{"n":1}}]}`
	token := env.token("conc")
	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/sync/batches/commit", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "req_p")
		rec := httptest.NewRecorder()
		env.handler.ServeHTTP(rec, req)
		firstDone <- rec
	}()

	deadline := time.Now().Add(5 * time.Second)
	inProgress := false
	for time.Now().Before(deadline) {
		raw, err := env.rdb.Get(env.ctx, "t:conc:sync:req:req_p").Bytes()
		if err == nil {
			var doc markerDoc
			if json.Unmarshal(raw, &doc) == nil && doc.Commit != nil && doc.Commit.State == "in_progress" {
				inProgress = true
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !inProgress {
		_ = tx.Rollback(env.ctx)
		conn.Release()
		t.Fatalf("first commit never acquired in-progress marker; result=%v", <-firstDone)
	}

	// Concurrent duplicate waits or is rejected; with the handler blocked it
	// must report REQUEST_IN_PROGRESS without touching the canonical row.
	checkErrorCode(t, env.post("/sync/batches/commit", "conc", body, "req_p"),
		http.StatusConflict, "REQUEST_IN_PROGRESS")
	changed := `{"request_id":"req_p","records":[{"uid":"ord_conc","version":0,"payload":{"n":2}}]}`
	checkErrorCode(t, env.post("/sync/batches/commit", "conc", changed, "req_p"),
		http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED")

	if err := tx.Rollback(env.ctx); err != nil {
		t.Fatalf("rollback lock tx: %v", err)
	}
	conn.Release()

	first := <-firstDone
	committed := decodePushCommit(t, first)
	if committed.Status != syncpush.CommitStatusCommitted ||
		len(committed.CommittedUIDs) != 1 || committed.CommittedUIDs[0] != "ord_conc" {
		t.Fatalf("first commit = %+v", committed)
	}
	replayed := decodePushCommit(t, env.post("/sync/batches/commit", "conc", body, "req_p"))
	if replayed.Status != syncpush.CommitStatusReplayed || len(replayed.CommittedUIDs) != 1 {
		t.Errorf("replay after completion = %+v", replayed)
	}
	_, version, _, _, _ := env.getOrder("conc", "ord_conc")
	if version != 1 {
		t.Errorf("ord_conc version = %d, want 1", version)
	}
}

func TestSyncPushRedisOutageIntegration(t *testing.T) {
	env := newPushEnv(t)
	env.provisionTenant("outage")
	base := env.dbNow()
	env.seedOrder("outage", "ord_existing", 1, "confirmed", `{"n":1}`, base.Add(-time.Hour))
	env.seedTombstone("outage", "ord_tomb", base.Add(-time.Hour))

	if err := env.redisC.Stop(env.ctx); err != nil {
		t.Fatalf("stop redis: %v", err)
	}

	// Registration and commit fall back to PostgreSQL while Redis is down.
	registerBody := `{"request_id":"req_out","device_id":"dev_1","uids":["ord_new","ord_existing","ord_tomb"]}`
	reg := decodePushRegister(t, env.post("/sync/batches/register", "outage", registerBody, "req_out"))
	byUID := resultsByUID(reg.Results)
	if byUID["ord_new"].Status != syncpush.StatusAccepted ||
		byUID["ord_existing"].Status != syncpush.StatusAlreadySynced ||
		byUID["ord_tomb"].Status != syncpush.StatusRejected {
		t.Errorf("fallback register results = %+v", reg.Results)
	}
	commitBody := `{"request_id":"req_out","records":[{"uid":"ord_new","version":0,"payload":{"n":7}}]}`
	committed := decodePushCommit(t, env.post("/sync/batches/commit", "outage", commitBody, "req_out"))
	if committed.Status != syncpush.CommitStatusCommitted ||
		len(committed.CommittedUIDs) != 1 || committed.CommittedUIDs[0] != "ord_new" {
		t.Fatalf("fallback commit = %+v", committed)
	}
	if exists, version, _, _, _ := env.getOrder("outage", "ord_new"); !exists || version != 1 {
		t.Errorf("ord_new exists=%v version=%d, want true/1", exists, version)
	}
	if ok, _, uids := env.getSyncRequest("outage", "req_out"); !ok || len(uids) != 1 || uids[0] != "ord_new" {
		t.Errorf("sync_requests ok=%v uids=%v", ok, uids)
	}
	replayed := decodePushCommit(t, env.post("/sync/batches/commit", "outage", commitBody, "req_out"))
	if replayed.Status != syncpush.CommitStatusReplayed ||
		len(replayed.CommittedUIDs) != 1 || replayed.CommittedUIDs[0] != "ord_new" {
		t.Errorf("fallback replay = %+v", replayed)
	}
	if _, version, _, _, _ := env.getOrder("outage", "ord_new"); version != 1 {
		t.Errorf("ord_new version after fallback replay = %d, want 1", version)
	}

	// Pull sync continues during the Redis outage.
	since := url.Values{"since": {syncpull.FormatTimestamp(base)}}
	pullRec := env.get("/sync?"+since.Encode(), "outage")
	checkStatus(t, pullRec, http.StatusOK)
	var pull struct {
		Records []struct {
			UID string `json:"uid"`
		} `json:"records"`
	}
	if err := json.Unmarshal(pullRec.Body.Bytes(), &pull); err != nil {
		t.Fatalf("decode pull: %v", err)
	}
	foundNew := false
	for _, record := range pull.Records {
		if record.UID == "ord_new" {
			foundNew = true
		}
	}
	if !foundNew {
		t.Errorf("pull during redis outage missing ord_new: %s", pullRec.Body.String())
	}

	// Restart Redis and reconcile: markers are rebuilt from PostgreSQL.
	if err := env.redisC.Start(env.ctx); err != nil {
		t.Fatalf("start redis: %v", err)
	}
	env.reconnectRedis()
	if err := env.service.ReconcileTenant(env.ctx, "outage"); err != nil {
		t.Fatalf("ReconcileTenant: %v", err)
	}
	doc := env.marker("t:outage:sync:req:req_out")
	if doc.Commit == nil || doc.Commit.State != "complete" {
		t.Fatalf("rebuilt commit marker = %+v", doc.Commit)
	}
	var stored struct {
		CommittedUIDs []string `json:"committed_uids"`
	}
	if err := json.Unmarshal(doc.Commit.Result, &stored); err != nil || len(stored.CommittedUIDs) != 1 {
		t.Errorf("rebuilt commit result = %+v (err %v)", stored, err)
	}
	for _, uid := range []string{"ord_new", "ord_existing"} {
		val, err := env.rdb.Get(env.ctx, "t:outage:sync:synced:orders:"+uid).Result()
		if err != nil || val != "1" {
			t.Errorf("rebuilt synced marker %s = %q err=%v", uid, val, err)
		}
	}
	afterReconcile := decodePushCommit(t, env.post("/sync/batches/commit", "outage", commitBody, "req_out"))
	if afterReconcile.Status != syncpush.CommitStatusReplayed || len(afterReconcile.CommittedUIDs) != 1 {
		t.Errorf("replay after reconcile = %+v", afterReconcile)
	}
	if _, version, _, _, _ := env.getOrder("outage", "ord_new"); version != 1 {
		t.Errorf("ord_new version after reconcile replay = %d, want 1", version)
	}

	// Register with Redis up, then lose Redis before commit: commit still
	// succeeds via PostgreSQL registration reconstruction.
	reg2 := decodePushRegister(t, env.post("/sync/batches/register", "outage",
		`{"request_id":"req_up","device_id":"dev_1","uids":["ord_up"]}`, "req_up"))
	if len(reg2.Results) != 1 || reg2.Results[0].Status != syncpush.StatusAccepted {
		t.Fatalf("req_up register = %+v", reg2)
	}
	if err := env.redisC.Stop(env.ctx); err != nil {
		t.Fatalf("stop redis second time: %v", err)
	}
	commitUp := `{"request_id":"req_up","records":[{"uid":"ord_up","version":0,"payload":{"n":8}}]}`
	upResult := decodePushCommit(t, env.post("/sync/batches/commit", "outage", commitUp, "req_up"))
	if upResult.Status != syncpush.CommitStatusCommitted || len(upResult.CommittedUIDs) != 1 {
		t.Fatalf("commit with redis down after registration = %+v", upResult)
	}
	if exists, version, _, _, _ := env.getOrder("outage", "ord_up"); !exists || version != 1 {
		t.Errorf("ord_up exists=%v version=%d, want true/1", exists, version)
	}
	if err := env.redisC.Start(env.ctx); err != nil {
		t.Fatalf("start redis second time: %v", err)
	}
	env.reconnectRedis()
	if err := env.service.ReconcileTenant(env.ctx, "outage"); err != nil {
		t.Fatalf("ReconcileTenant second time: %v", err)
	}
	doc = env.marker("t:outage:sync:req:req_up")
	if doc.Commit == nil || doc.Commit.State != "complete" {
		t.Errorf("rebuilt req_up marker = %+v", doc.Commit)
	}
	if val, err := env.rdb.Get(env.ctx, "t:outage:sync:synced:orders:ord_up").Result(); err != nil || val != "1" {
		t.Errorf("rebuilt ord_up synced marker = %q err=%v", val, err)
	}
	if ok, _, uids := env.getSyncRequest("outage", "req_up"); !ok || len(uids) != 1 || uids[0] != "ord_up" {
		t.Errorf("req_up sync_requests row ok=%v uids=%v", ok, uids)
	}
	upReplay := decodePushCommit(t, env.post("/sync/batches/commit", "outage", commitUp, "req_up"))
	if upReplay.Status != syncpush.CommitStatusReplayed ||
		len(upReplay.CommittedUIDs) != 1 || upReplay.CommittedUIDs[0] != "ord_up" {
		t.Errorf("req_up replay after reconcile = %+v", upReplay)
	}
	if _, version, _, _, _ := env.getOrder("outage", "ord_up"); version != 1 {
		t.Errorf("ord_up version after reconcile replay = %d, want 1", version)
	}
}
