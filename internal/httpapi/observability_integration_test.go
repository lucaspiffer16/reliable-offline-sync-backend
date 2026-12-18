//go:build integration

package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpull"
)

func scrapeMetricsBody(t *testing.T, m *metrics.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics scrape status = %d, want 200", rec.Code)
	}
	return rec.Body.String()
}

func metricValue(t *testing.T, body, sample string) float64 {
	t.Helper()
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, sample+" ") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("unexpected metric line %q", line)
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			t.Fatalf("parse metric line %q: %v", line, err)
		}
		return value
	}
	t.Fatalf("metric sample %q not found in body:\n%s", sample, body)
	return 0
}

// End-to-end integration smoke for the accepted Prometheus signals exposed by
// the API process: sync latency, conflicts, PostgreSQL commit failures,
// reconciliation drift, RESYNC_REQUIRED, and API status counters.
func TestObservabilityMetricsIntegration(t *testing.T) {
	env := newPushEnv(t)
	env.provisionTenant("obs")

	since := url.Values{"since": {syncpull.FormatTimestamp(time.Now().UTC().Add(-time.Hour))}}
	checkStatus(t, env.get("/sync?"+since.Encode(), "obs"), http.StatusOK)
	checkErrorCode(t, env.get("/sync?since=2000-01-01T00:00:00.000000Z", "obs"),
		http.StatusGone, "RESYNC_REQUIRED")

	registerBody := `{"request_id":"req_obs_ok","device_id":"dev_1","uids":["ord_obs_ok"]}`
	reg := decodePushRegister(t, env.post("/sync/batches/register", "obs", registerBody, "req_obs_ok"))
	if len(reg.Results) != 1 {
		t.Fatalf("register = %+v", reg)
	}
	commitBody := `{"request_id":"req_obs_ok","records":[{"uid":"ord_obs_ok","version":0,"payload":{"n":1}}]}`
	committed := decodePushCommit(t, env.post("/sync/batches/commit", "obs", commitBody, "req_obs_ok"))
	if committed.Status != "committed" {
		t.Fatalf("commit = %+v", committed)
	}

	decodePushRegister(t, env.post("/sync/batches/register", "obs",
		`{"request_id":"req_obs_conf","device_id":"dev_1","uids":["ord_obs_conf"]}`, "req_obs_conf"))
	env.seedOrder("obs", "ord_obs_conf", 1, "confirmed", `{"n":1}`, env.dbNow())
	checkErrorCode(t, env.post("/sync/batches/commit", "obs",
		`{"request_id":"req_obs_conf","records":[{"uid":"ord_obs_conf","version":0,"payload":{"n":2}}]}`,
		"req_obs_conf"), http.StatusConflict, "VERSION_CONFLICT")

	decodePushRegister(t, env.post("/sync/batches/register", "obs",
		`{"request_id":"req_obs_fail","device_id":"dev_1","uids":["ord_obs_fail"]}`, "req_obs_fail"))
	tenantExec(t, env.ctx, env.pool, "obs", `
		CREATE OR REPLACE FUNCTION fail_obs_order_insert() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.uid = 'ord_obs_fail' THEN
				RAISE EXCEPTION 'injected observability postgres failure';
			END IF;
			RETURN NEW;
		END $$`)
	tenantExec(t, env.ctx, env.pool, "obs", `
		CREATE TRIGGER fail_obs_order_insert_trg BEFORE INSERT ON orders
		FOR EACH ROW EXECUTE FUNCTION fail_obs_order_insert()`)
	checkErrorCode(t, env.post("/sync/batches/commit", "obs",
		`{"request_id":"req_obs_fail","records":[{"uid":"ord_obs_fail","version":0,"payload":{"n":3}}]}`,
		"req_obs_fail"), http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
	tenantExec(t, env.ctx, env.pool, "obs", `DROP TRIGGER fail_obs_order_insert_trg ON orders`)
	tenantExec(t, env.ctx, env.pool, "obs", `DROP FUNCTION fail_obs_order_insert()`)

	// Canonical state has one committed request and two orders. Remove those
	// three markers so reconciliation observes full drift and repairs it.
	if err := env.rdb.Del(env.ctx,
		"t:obs:sync:req:req_obs_ok",
		"t:obs:sync:synced:orders:ord_obs_ok",
		"t:obs:sync:synced:orders:ord_obs_conf",
	).Err(); err != nil {
		t.Fatalf("delete markers: %v", err)
	}
	if err := env.service.ReconcileTenant(env.ctx, "obs"); err != nil {
		t.Fatalf("ReconcileTenant: %v", err)
	}

	body := scrapeMetricsBody(t, env.metrics)
	for _, want := range []string{
		`http_requests_total{method="GET",route="/sync",status="200"} 1`,
		`http_requests_total{method="GET",route="/sync",status="410"} 1`,
		`sync_request_duration_seconds_count{operation="pull",outcome="success"} 1`,
		`sync_request_duration_seconds_count{operation="pull",outcome="error"} 1`,
		`sync_resync_required_total 1`,
		`sync_commit_requests_total{outcome="committed"} 1`,
		`sync_commit_requests_total{outcome="conflict"} 1`,
		`sync_commit_requests_total{outcome="error"} 1`,
		`sync_conflict_records_total{reason="VERSION_CONFLICT"} 1`,
		`sync_pg_commit_attempts_total 3`,
		`sync_pg_commit_failures_total 1`,
		`sync_reconciliation_runs_total{outcome="ok"} 1`,
		`sync_reconciliation_drift_markers 3`,
		`sync_reconciliation_drift_ratio 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q\n%s", want, body)
		}
	}

	if err := env.service.ReconcileTenant(env.ctx, "obs"); err != nil {
		t.Fatalf("ReconcileTenant second run: %v", err)
	}
	body = scrapeMetricsBody(t, env.metrics)
	for _, want := range []string{
		`sync_reconciliation_runs_total{outcome="ok"} 2`,
		`sync_reconciliation_drift_markers 0`,
		`sync_reconciliation_drift_ratio 0`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics after clean reconcile missing %q\n%s", want, body)
		}
	}
}
