//go:build integration

package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/httpapi"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpush"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/testutil"
)

func tenantExec(t *testing.T, ctx context.Context, pool *pgxpool.Pool, tenantID, query string, args ...any) {
	t.Helper()
	if err := postgres.TenantTx(ctx, pool, tenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, query, args...)
		return err
	}); err != nil {
		t.Fatalf("exec tenant %s: %v", tenantID, err)
	}
}

// Redis records the register/commit markers, then PostgreSQL commit fails:
// the request must not be reported durable and the commit marker must not
// remain complete; the same request_id commits exactly once after recovery.
func TestFailureMatrixPostgresCommitFailureIntegration(t *testing.T) {
	env := newPushEnv(t)
	env.provisionTenant("pgfail")

	registerBody := `{"request_id":"req_pgfail","device_id":"dev_1","uids":["ord_pgfail"]}`
	reg := decodePushRegister(t, env.post("/sync/batches/register", "pgfail", registerBody, "req_pgfail"))
	if len(reg.Results) != 1 || reg.Results[0].Status != syncpush.StatusAccepted {
		t.Fatalf("register = %+v, want accepted", reg)
	}
	doc := env.marker("t:pgfail:sync:req:req_pgfail")
	if doc.Register == nil || doc.Register.State != "complete" {
		t.Fatalf("register marker not written before commit: %+v", doc.Register)
	}
	if marker := env.uidMarker("t:pgfail:sync:uid:ord_pgfail"); marker.Status != syncpush.StatusAccepted || marker.RequestID != "req_pgfail" {
		t.Fatalf("uid marker before commit = %+v", marker)
	}

	tenantExec(t, env.ctx, env.pool, "pgfail", `
		CREATE OR REPLACE FUNCTION fail_order_insert() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.uid = 'ord_pgfail' THEN
				RAISE EXCEPTION 'injected postgres commit failure';
			END IF;
			RETURN NEW;
		END $$`)
	tenantExec(t, env.ctx, env.pool, "pgfail", `
		CREATE TRIGGER fail_order_insert_trg BEFORE INSERT ON orders
		FOR EACH ROW EXECUTE FUNCTION fail_order_insert()`)

	commitBody := `{"request_id":"req_pgfail","records":[{"uid":"ord_pgfail","version":0,"payload":{"n":1}}]}`
	rec := env.post("/sync/batches/commit", "pgfail", commitBody, "req_pgfail")
	checkErrorCode(t, rec, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")

	doc = env.marker("t:pgfail:sync:req:req_pgfail")
	if doc.Commit != nil {
		t.Errorf("commit marker survived failed PostgreSQL commit: %+v", doc.Commit)
	}
	if exists, _, _, _, _ := env.getOrder("pgfail", "ord_pgfail"); exists {
		t.Error("ord_pgfail exists despite failed commit")
	}
	if ok, _, _ := env.getSyncRequest("pgfail", "req_pgfail"); ok {
		t.Error("sync_requests row exists despite failed commit")
	}

	tenantExec(t, env.ctx, env.pool, "pgfail", `DROP TRIGGER fail_order_insert_trg ON orders`)
	tenantExec(t, env.ctx, env.pool, "pgfail", `DROP FUNCTION fail_order_insert()`)

	committed := decodePushCommit(t, env.post("/sync/batches/commit", "pgfail", commitBody, "req_pgfail"))
	if committed.Status != syncpush.CommitStatusCommitted ||
		len(committed.CommittedUIDs) != 1 || committed.CommittedUIDs[0] != "ord_pgfail" {
		t.Fatalf("retry commit = %+v, want committed ord_pgfail", committed)
	}
	exists, version, _, _, _ := env.getOrder("pgfail", "ord_pgfail")
	if !exists || version != 1 {
		t.Errorf("ord_pgfail after retry exists=%v version=%d, want true/1", exists, version)
	}
	if ok, _, uids := env.getSyncRequest("pgfail", "req_pgfail"); !ok || len(uids) != 1 || uids[0] != "ord_pgfail" {
		t.Errorf("sync_requests after retry ok=%v uids=%v", ok, uids)
	}
	doc = env.marker("t:pgfail:sync:req:req_pgfail")
	if doc.Commit == nil || doc.Commit.State != "complete" {
		t.Errorf("commit marker after retry = %+v, want complete", doc.Commit)
	}
	replayed := decodePushCommit(t, env.post("/sync/batches/commit", "pgfail", commitBody, "req_pgfail"))
	if replayed.Status != syncpush.CommitStatusReplayed || len(replayed.CommittedUIDs) != 1 {
		t.Errorf("replay after recovery = %+v", replayed)
	}
	if _, version, _, _, _ := env.getOrder("pgfail", "ord_pgfail"); version != 1 {
		t.Errorf("ord_pgfail version after replay = %d, want 1", version)
	}
}

// PostgreSQL is authoritative when Redis markers drift or are lost: replaying
// a committed request still returns replayed without a version bump and
// reconciliation rebuilds the missing markers.
func TestFailureMatrixMarkerDriftIntegration(t *testing.T) {
	env := newPushEnv(t)
	env.provisionTenant("drift")

	decodePushRegister(t, env.post("/sync/batches/register", "drift",
		`{"request_id":"req_drift","device_id":"dev_1","uids":["ord_drift"]}`, "req_drift"))
	commitBody := `{"request_id":"req_drift","records":[{"uid":"ord_drift","version":0,"payload":{"n":1}}]}`
	committed := decodePushCommit(t, env.post("/sync/batches/commit", "drift", commitBody, "req_drift"))
	if committed.Status != syncpush.CommitStatusCommitted {
		t.Fatalf("commit = %+v, want committed", committed)
	}

	deleteMarkers := func() {
		keys := []string{
			"t:drift:sync:req:req_drift",
			"t:drift:sync:uid:ord_drift",
			"t:drift:sync:synced:orders:ord_drift",
		}
		if err := env.rdb.Del(env.ctx, keys...).Err(); err != nil {
			t.Fatalf("delete redis markers: %v", err)
		}
	}

	// Simulated drift: canonical commit exists in PostgreSQL but Redis lost
	// every marker. Replay must be answered from PostgreSQL and restore markers.
	deleteMarkers()
	replayed := decodePushCommit(t, env.post("/sync/batches/commit", "drift", commitBody, "req_drift"))
	if replayed.Status != syncpush.CommitStatusReplayed ||
		len(replayed.CommittedUIDs) != 1 || replayed.CommittedUIDs[0] != "ord_drift" {
		t.Fatalf("replay with missing markers = %+v, want replayed", replayed)
	}
	if _, version, _, _, _ := env.getOrder("drift", "ord_drift"); version != 1 {
		t.Errorf("ord_drift version after drift replay = %d, want 1", version)
	}
	doc := env.marker("t:drift:sync:req:req_drift")
	if doc.Commit == nil || doc.Commit.State != "complete" {
		t.Errorf("commit marker not restored by replay: %+v", doc.Commit)
	}
	if val, err := env.rdb.Get(env.ctx, "t:drift:sync:synced:orders:ord_drift").Result(); err != nil || val != "1" {
		t.Errorf("synced marker after replay = %q err=%v, want 1", val, err)
	}

	// Reconciliation also rebuilds missing markers from PostgreSQL alone.
	deleteMarkers()
	if err := env.service.ReconcileTenant(env.ctx, "drift"); err != nil {
		t.Fatalf("ReconcileTenant: %v", err)
	}
	doc = env.marker("t:drift:sync:req:req_drift")
	if doc.Commit == nil || doc.Commit.State != "complete" {
		t.Errorf("commit marker after reconcile = %+v, want complete", doc.Commit)
	}
	if val, err := env.rdb.Get(env.ctx, "t:drift:sync:synced:orders:ord_drift").Result(); err != nil || val != "1" {
		t.Errorf("synced marker after reconcile = %q err=%v, want 1", val, err)
	}
	replayed = decodePushCommit(t, env.post("/sync/batches/commit", "drift", commitBody, "req_drift"))
	if replayed.Status != syncpush.CommitStatusReplayed || len(replayed.CommittedUIDs) != 1 {
		t.Errorf("replay after reconcile = %+v", replayed)
	}
	if _, version, _, _, _ := env.getOrder("drift", "ord_drift"); version != 1 {
		t.Errorf("ord_drift version after reconcile replay = %d, want 1", version)
	}
}

// A concurrent duplicate registration reports REQUEST_IN_PROGRESS, a changed
// payload reuses the request_id, and the completed request replays stored results.
func TestFailureMatrixConcurrentRegisterIntegration(t *testing.T) {
	env := newPushEnv(t)
	env.provisionTenant("regconc")

	conn, err := env.pool.Acquire(env.ctx)
	if err != nil {
		t.Fatalf("acquire conn: %v", err)
	}
	tx, err := conn.Begin(env.ctx)
	if err != nil {
		conn.Release()
		t.Fatalf("begin lock tx: %v", err)
	}
	if _, err := tx.Exec(env.ctx, `LOCK TABLE tenant_regconc.orders IN ACCESS EXCLUSIVE MODE`); err != nil {
		_ = tx.Rollback(env.ctx)
		conn.Release()
		t.Fatalf("lock orders: %v", err)
	}

	body := `{"request_id":"req_regconc","device_id":"dev_1","uids":["ord_regconc"]}`
	token := env.token("regconc")
	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/sync/batches/register", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "req_regconc")
		rec := httptest.NewRecorder()
		env.handler.ServeHTTP(rec, req)
		firstDone <- rec
	}()

	deadline := time.Now().Add(5 * time.Second)
	inProgress := false
	for time.Now().Before(deadline) {
		raw, err := env.rdb.Get(env.ctx, "t:regconc:sync:req:req_regconc").Bytes()
		if err == nil {
			var doc markerDoc
			if json.Unmarshal(raw, &doc) == nil && doc.Register != nil && doc.Register.State == "in_progress" {
				inProgress = true
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !inProgress {
		_ = tx.Rollback(env.ctx)
		conn.Release()
		t.Fatalf("first register never acquired in-progress marker; result=%v", <-firstDone)
	}

	checkErrorCode(t, env.post("/sync/batches/register", "regconc", body, "req_regconc"),
		http.StatusConflict, "REQUEST_IN_PROGRESS")
	changed := `{"request_id":"req_regconc","device_id":"dev_1","uids":["ord_regconc_other"]}`
	checkErrorCode(t, env.post("/sync/batches/register", "regconc", changed, "req_regconc"),
		http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED")

	if err := tx.Rollback(env.ctx); err != nil {
		t.Fatalf("rollback lock tx: %v", err)
	}
	conn.Release()

	first := <-firstDone
	reg := decodePushRegister(t, first)
	if len(reg.Results) != 1 || reg.Results[0].UID != "ord_regconc" || reg.Results[0].Status != syncpush.StatusAccepted {
		t.Fatalf("first register = %+v", reg)
	}
	replay := env.post("/sync/batches/register", "regconc", body, "req_regconc")
	checkStatus(t, replay, http.StatusOK)
	if replay.Body.String() != first.Body.String() {
		t.Errorf("register replay = %s, want %s", replay.Body.String(), first.Body.String())
	}
}

// Two devices submit the same order: the stale device receives the current
// record and version conflict without overwriting; submitting the current
// version increments the canonical version to 2.
func TestFailureMatrixTwoDeviceConflictIntegration(t *testing.T) {
	env := newPushEnv(t)
	env.provisionTenant("devices")

	reg := decodePushRegister(t, env.post("/sync/batches/register", "devices",
		`{"request_id":"req_dev_b","device_id":"dev_b","uids":["ord_shared"]}`, "req_dev_b"))
	if len(reg.Results) != 1 || reg.Results[0].Status != syncpush.StatusAccepted {
		t.Fatalf("device B register = %+v, want accepted", reg)
	}
	// Device A commits version 0->1 before Device B's stale commit arrives.
	env.seedOrder("devices", "ord_shared", 1, "confirmed", `{"device":"A"}`, env.dbNow())

	staleBody := `{"request_id":"req_dev_b","records":[{"uid":"ord_shared","version":0,"payload":{"device":"B-stale"}}]}`
	staleRec := env.post("/sync/batches/commit", "devices", staleBody, "req_dev_b")
	checkErrorCode(t, staleRec, http.StatusConflict, "VERSION_CONFLICT")
	var conflict struct {
		UID             string                   `json:"uid"`
		ExpectedVersion int64                    `json:"expected_version"`
		ReceivedVersion int64                    `json:"received_version"`
		CurrentRecord   *syncpush.ConflictRecord `json:"current_record"`
		Conflicts       []syncpush.Conflict      `json:"conflicts"`
	}
	if err := json.Unmarshal(staleRec.Body.Bytes(), &conflict); err != nil {
		t.Fatalf("decode conflict: %v", err)
	}
	if conflict.UID != "ord_shared" || conflict.ExpectedVersion != 1 || conflict.ReceivedVersion != 0 {
		t.Errorf("conflict = %+v", conflict)
	}
	if conflict.CurrentRecord == nil || conflict.CurrentRecord.UID != "ord_shared" ||
		conflict.CurrentRecord.Version != 1 || conflict.CurrentRecord.Status != "confirmed" {
		t.Errorf("current_record = %+v", conflict.CurrentRecord)
	}
	if len(conflict.Conflicts) != 1 || conflict.Conflicts[0].Reason != syncpush.ConflictReasonVersion {
		t.Errorf("conflicts = %+v", conflict.Conflicts)
	}
	_, version, status, payload, _ := env.getOrder("devices", "ord_shared")
	if version != 1 || status != "confirmed" || !strings.Contains(payload, `"device": "A"`) {
		t.Errorf("stale commit overwrote canonical row: version=%d status=%q payload=%s", version, status, payload)
	}

	resolvedBody := `{"request_id":"req_dev_b","records":[{"uid":"ord_shared","version":1,"payload":{"device":"B"}}]}`
	resolved := decodePushCommit(t, env.post("/sync/batches/commit", "devices", resolvedBody, "req_dev_b"))
	if resolved.Status != syncpush.CommitStatusCommitted ||
		len(resolved.CommittedUIDs) != 1 || resolved.CommittedUIDs[0] != "ord_shared" {
		t.Fatalf("resolved commit = %+v, want committed", resolved)
	}
	exists, version, status, payload, lastReq := env.getOrder("devices", "ord_shared")
	if !exists || version != 2 || status != "confirmed" || lastReq != "req_dev_b" {
		t.Errorf("resolved row exists=%v version=%d status=%q last_req=%q, want true/2/confirmed/req_dev_b",
			exists, version, status, lastReq)
	}
	if !strings.Contains(payload, `"device": "B"`) {
		t.Errorf("resolved payload = %s, want device B", payload)
	}
}

// GET /healthz degrades to 503 while PostgreSQL is down and recovers after
// restart; Redis and storage are not needed for liveness.
func TestFailureMatrixHealthDegradationIntegration(t *testing.T) {
	pgC := testutil.StartPostgresContainer(t)
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, pgC.DSN)
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)
	handler := func(p *pgxpool.Pool) http.Handler {
		return httpapi.NewHandler(httpapi.Deps{
			Ping: func(ctx context.Context) error { return postgres.Ping(ctx, p) },
		})
	}
	callHealth := func(h http.Handler) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		return rec
	}

	checkStatus(t, callHealth(handler(pool)), http.StatusOK)

	if err := pgC.Stop(ctx); err != nil {
		t.Fatalf("stop postgres: %v", err)
	}
	checkErrorCode(t, callHealth(handler(pool)), http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")

	if err := pgC.Start(ctx); err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	pool.Close()
	pool, err = postgres.NewPool(ctx, pgC.DSN)
	if err != nil {
		t.Fatalf("create pool after restart: %v", err)
	}
	t.Cleanup(pool.Close)
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if err := postgres.Ping(ctx, pool); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := postgres.Ping(ctx, pool); err != nil {
		t.Fatalf("postgres not healthy after restart: %v", err)
	}
	checkStatus(t, callHealth(handler(pool)), http.StatusOK)
}
