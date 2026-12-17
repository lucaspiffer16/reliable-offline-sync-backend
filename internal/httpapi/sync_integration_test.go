//go:build integration

package httpapi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/auth"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/httpapi"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/provision"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpull"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/testutil"
)

const integrationSecret = "integration-secret"

type testEnv struct {
	t       *testing.T
	ctx     context.Context
	pool    *pgxpool.Pool
	prov    *provision.Provisioner
	handler http.Handler
	secret  []byte
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, testutil.StartPostgres(t))
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)

	prov := provision.New(pool)
	expectedVersion, err := provision.LatestVersion()
	if err != nil {
		t.Fatalf("provision.LatestVersion: %v", err)
	}
	secret := []byte(integrationSecret)
	resolver := postgres.NewTenantResolver(pool, expectedVersion)
	handler := httpapi.NewHandler(httpapi.Deps{
		Ping:          func(ctx context.Context) error { return postgres.Ping(ctx, pool) },
		Verifier:      auth.NewVerifier(secret),
		ResolveTenant: resolver.Resolve,
		Puller:        syncpull.NewService(pool, secret),
	})
	return &testEnv{t: t, ctx: ctx, pool: pool, prov: prov, handler: handler, secret: secret}
}

func (e *testEnv) provisionTenant(slug string) {
	e.t.Helper()
	if err := e.prov.ProvisionTenant(e.ctx, slug); err != nil {
		e.t.Fatalf("ProvisionTenant(%q): %v", slug, err)
	}
}

func (e *testEnv) token(tenantID, subject string, expiry time.Time) string {
	e.t.Helper()
	token, err := auth.Sign(e.secret, auth.Claims{
		Subject: subject,
		Tenant:  tenantID,
		Expiry:  expiry.Unix(),
	})
	if err != nil {
		e.t.Fatalf("auth.Sign: %v", err)
	}
	return token
}

func (e *testEnv) dbNow() time.Time {
	e.t.Helper()
	var now time.Time
	if err := e.pool.QueryRow(e.ctx, "SELECT now()").Scan(&now); err != nil {
		e.t.Fatalf("query now(): %v", err)
	}
	return now.UTC()
}

func (e *testEnv) seedOrder(tenantID, uid string, version int64, status, payload string, updatedAt time.Time) {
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

func (e *testEnv) seedTombstone(tenantID, uid string, deletedAt time.Time) {
	e.t.Helper()
	err := postgres.TenantTx(e.ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(e.ctx, `INSERT INTO tombstones (uid, deleted_at) VALUES ($1, $2)`, uid, deletedAt)
		return err
	})
	if err != nil {
		e.t.Fatalf("seed tombstone %s/%s: %v", tenantID, uid, err)
	}
}

func (e *testEnv) execTenant(tenantID, query string, args ...any) {
	e.t.Helper()
	err := postgres.TenantTx(e.ctx, e.pool, tenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(e.ctx, query, args...)
		return err
	})
	if err != nil {
		e.t.Fatalf("exec tenant %s: %v", tenantID, err)
	}
}

func (e *testEnv) execControl(query string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(e.ctx, query, args...); err != nil {
		e.t.Fatalf("exec control: %v", err)
	}
}

func (e *testEnv) request(target, token string, headers map[string]string) *httptest.ResponseRecorder {
	e.t.Helper()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

type recordBody struct {
	UID       string         `json:"uid"`
	Version   int64          `json:"version"`
	Status    string         `json:"status"`
	Payload   map[string]any `json:"payload"`
	UpdatedAt string         `json:"updated_at"`
}

type tombstoneBody struct {
	UID       string `json:"uid"`
	DeletedAt string `json:"deleted_at"`
}

type pullBody struct {
	Cursor        string          `json:"cursor"`
	Records       []recordBody    `json:"records"`
	Tombstones    []tombstoneBody `json:"tombstones"`
	HasMore       bool            `json:"has_more"`
	NextPageToken string          `json:"next_page_token"`
}

type snapshotBody struct {
	Cursor        string       `json:"cursor"`
	Snapshot      bool         `json:"snapshot"`
	Records       []recordBody `json:"records"`
	HasMore       bool         `json:"has_more"`
	NextPageToken string       `json:"next_page_token"`
}

func decodePull(t *testing.T, rec *httptest.ResponseRecorder) (pullBody, map[string]json.RawMessage) {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode raw body: %v", err)
	}
	var body pullBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode pull body: %v", err)
	}
	return body, raw
}

func decodeSnapshot(t *testing.T, rec *httptest.ResponseRecorder) (snapshotBody, map[string]json.RawMessage) {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode raw body: %v", err)
	}
	var body snapshotBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode snapshot body: %v", err)
	}
	return body, raw
}

func recordUIDs(records []recordBody) []string {
	uids := make([]string, 0, len(records))
	for _, record := range records {
		uids = append(uids, record.UID)
	}
	return uids
}

func tombstoneUIDs(tombstones []tombstoneBody) []string {
	uids := make([]string, 0, len(tombstones))
	for _, tombstone := range tombstones {
		uids = append(uids, tombstone.UID)
	}
	return uids
}

func checkCursor(t *testing.T, cursor string) time.Time {
	t.Helper()
	parsed, err := time.Parse(syncpull.TimeFormat, cursor)
	if err != nil {
		t.Fatalf("cursor %q is not RFC3339 microsecond UTC: %v", cursor, err)
	}
	if !strings.HasSuffix(cursor, "Z") || syncpull.FormatTimestamp(parsed) != cursor {
		t.Fatalf("cursor %q is not canonical microsecond Z format", cursor)
	}
	return parsed.UTC()
}

func checkStatus(t *testing.T, rec *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status = %d, want %d (body %s)", rec.Code, want, rec.Body.String())
	}
}

func checkErrorCode(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantCode string) {
	t.Helper()
	checkStatus(t, rec, wantStatus)
	var body struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if body.Code != wantCode {
		t.Fatalf("code = %q, want %q (body %s)", body.Code, wantCode, rec.Body.String())
	}
}

func tamperToken(token string) string {
	body, sig, ok := strings.Cut(token, ".")
	if !ok {
		return token + "tampered"
	}
	if strings.HasPrefix(body, "A") {
		body = "B" + body[1:]
	} else {
		body = "A" + body[1:]
	}
	return body + "." + sig
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func TestSyncPullPostgresIntegration(t *testing.T) {
	env := newTestEnv(t)

	t.Run("window overlap tombstones and indexes", func(t *testing.T) {
		env.provisionTenant("pull")
		base := env.dbNow()
		env.seedOrder("pull", "ord_overlap", 1, "confirmed", `{"n":1}`, base.Add(-30*time.Second))
		env.seedOrder("pull", "ord_old", 1, "confirmed", `{"n":2}`, base.Add(-61*time.Second))
		env.seedOrder("pull", "ord_current", 3, "approved", `{"n":3}`, base)
		env.seedOrder("pull", "ord_future", 1, "confirmed", `{"n":4}`, base.Add(time.Hour))
		env.seedTombstone("pull", "ord_tomb_overlap", base.Add(-30*time.Second))
		env.seedTombstone("pull", "ord_tomb_old", base.Add(-61*time.Second))

		rows, err := env.pool.Query(env.ctx, `
			SELECT indexname FROM pg_indexes
			WHERE schemaname = 'tenant_pull' AND tablename IN ('orders', 'tombstones')`)
		if err != nil {
			t.Fatalf("query indexes: %v", err)
		}
		var indexes []string
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				t.Fatalf("scan index: %v", err)
			}
			indexes = append(indexes, name)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatalf("iterate indexes: %v", err)
		}
		for _, want := range []string{"orders_updated_at_uid_idx", "tombstones_deleted_at_uid_idx"} {
			if !contains(indexes, want) {
				t.Errorf("index %s missing; found %v", want, indexes)
			}
		}

		token := env.token("pull", "user_1", time.Now().Add(time.Hour))
		values := url.Values{"since": {syncpull.FormatTimestamp(base)}}
		page, raw := decodePull(t, env.request("/sync?"+values.Encode(), token, nil))
		checkCursor(t, page.Cursor)
		if got := recordUIDs(page.Records); len(got) != 2 || got[0] != "ord_overlap" || got[1] != "ord_current" {
			t.Errorf("records = %v, want [ord_overlap ord_current]", got)
		}
		if got := tombstoneUIDs(page.Tombstones); len(got) != 1 || got[0] != "ord_tomb_overlap" {
			t.Errorf("tombstones = %v, want [ord_tomb_overlap]", got)
		}
		if page.HasMore {
			t.Error("has_more = true, want false")
		}
		if _, ok := raw["next_page_token"]; ok {
			t.Error("final page must not include next_page_token")
		}
		current := page.Records[1]
		if current.Version != 3 || current.Status != "approved" || current.Payload["n"] != float64(3) {
			t.Errorf("record = %+v", current)
		}
		if current.UpdatedAt != syncpull.FormatTimestamp(base) {
			t.Errorf("updated_at = %q, want %q", current.UpdatedAt, syncpull.FormatTimestamp(base))
		}

		// Re-pulling with the issued cursor re-delivers rows in the 60s overlap.
		values = url.Values{"since": {page.Cursor}}
		again, _ := decodePull(t, env.request("/sync?"+values.Encode(), token, nil))
		gotRecords := recordUIDs(again.Records)
		if !contains(gotRecords, "ord_overlap") || !contains(gotRecords, "ord_current") {
			t.Errorf("overlap pull records = %v, want ord_overlap and ord_current", gotRecords)
		}
		if contains(gotRecords, "ord_old") || contains(gotRecords, "ord_future") {
			t.Errorf("overlap pull leaked out-of-window rows: %v", gotRecords)
		}
		gotTombstones := tombstoneUIDs(again.Tombstones)
		if !contains(gotTombstones, "ord_tomb_overlap") || len(gotTombstones) != 1 {
			t.Errorf("overlap pull tombstones = %v, want [ord_tomb_overlap]", gotTombstones)
		}
	})

	t.Run("pagination and validation errors", func(t *testing.T) {
		env.provisionTenant("page")
		base := env.dbNow()
		for i := 1; i <= 5; i++ {
			env.seedOrder("page", fmt.Sprintf("ord_%d", i), 1, "confirmed", fmt.Sprintf(`{"n":%d}`, i),
				base.Add(-time.Duration(6-i)*time.Second))
		}
		for i := 1; i <= 3; i++ {
			env.seedTombstone("page", fmt.Sprintf("tomb_%d", i), base.Add(-time.Duration(10-i)*time.Second))
		}
		token := env.token("page", "user_1", time.Now().Add(time.Hour))
		values := url.Values{
			"since": {syncpull.FormatTimestamp(base.Add(-30 * time.Second))},
			"limit": {"2"},
		}
		page1, raw1 := decodePull(t, env.request("/sync?"+values.Encode(), token, nil))
		checkCursor(t, page1.Cursor)
		if got := recordUIDs(page1.Records); len(got) != 2 || got[0] != "ord_1" || got[1] != "ord_2" {
			t.Errorf("page1 records = %v, want [ord_1 ord_2]", got)
		}
		if got := tombstoneUIDs(page1.Tombstones); len(got) != 2 || got[0] != "tomb_1" || got[1] != "tomb_2" {
			t.Errorf("page1 tombstones = %v, want [tomb_1 tomb_2]", got)
		}
		if !page1.HasMore || page1.NextPageToken == "" {
			t.Fatalf("page1 has_more=%v token=%q, want has_more and token", page1.HasMore, page1.NextPageToken)
		}
		if _, ok := raw1["next_page_token"]; !ok {
			t.Error("page1 raw body missing next_page_token")
		}

		page2, _ := decodePull(t, env.request("/sync?page_token="+url.QueryEscape(page1.NextPageToken), token, nil))
		if page2.Cursor != page1.Cursor {
			t.Errorf("page2 cursor = %q, want fixed cursor %q", page2.Cursor, page1.Cursor)
		}
		if got := recordUIDs(page2.Records); len(got) != 2 || got[0] != "ord_3" || got[1] != "ord_4" {
			t.Errorf("page2 records = %v, want [ord_3 ord_4]", got)
		}
		if got := tombstoneUIDs(page2.Tombstones); len(got) != 1 || got[0] != "tomb_3" {
			t.Errorf("page2 tombstones = %v, want [tomb_3]", got)
		}
		if !page2.HasMore || page2.NextPageToken == "" {
			t.Fatalf("page2 has_more=%v token=%q, want has_more and token", page2.HasMore, page2.NextPageToken)
		}

		page3, raw3 := decodePull(t, env.request("/sync?page_token="+url.QueryEscape(page2.NextPageToken), token, nil))
		if page3.Cursor != page1.Cursor {
			t.Errorf("page3 cursor = %q, want fixed cursor %q", page3.Cursor, page1.Cursor)
		}
		if got := recordUIDs(page3.Records); len(got) != 1 || got[0] != "ord_5" {
			t.Errorf("page3 records = %v, want [ord_5]", got)
		}
		if len(page3.Tombstones) != 0 {
			t.Errorf("page3 tombstones = %v, want empty", tombstoneUIDs(page3.Tombstones))
		}
		if page3.HasMore || page3.NextPageToken != "" {
			t.Errorf("page3 has_more=%v token=%q, want final page", page3.HasMore, page3.NextPageToken)
		}
		if _, ok := raw3["next_page_token"]; ok {
			t.Error("final page raw body includes next_page_token")
		}

		seen := map[string]int{}
		for _, page := range []pullBody{page1, page2, page3} {
			for _, uid := range recordUIDs(page.Records) {
				seen[uid]++
			}
		}
		if len(seen) != 5 {
			t.Errorf("records across pages = %v, want 5 unique", seen)
		}
		for uid, count := range seen {
			if count != 1 {
				t.Errorf("record %s appeared %d times across pages, want 1", uid, count)
			}
		}

		// Page token cannot be combined with since/limit or tampered with.
		mixed := url.Values{"page_token": {page1.NextPageToken}, "since": {syncpull.FormatTimestamp(base)}}
		checkErrorCode(t, env.request("/sync?"+mixed.Encode(), token, nil), http.StatusBadRequest, "INVALID_PAGE_TOKEN")
		mixed = url.Values{"page_token": {page1.NextPageToken}, "limit": {"2"}}
		checkErrorCode(t, env.request("/sync?"+mixed.Encode(), token, nil), http.StatusBadRequest, "INVALID_PAGE_TOKEN")
		checkErrorCode(t, env.request("/sync?page_token="+url.QueryEscape(tamperToken(page1.NextPageToken)), token, nil),
			http.StatusBadRequest, "INVALID_PAGE_TOKEN")
		otherUser := env.token("page", "user_2", time.Now().Add(time.Hour))
		checkErrorCode(t, env.request("/sync?page_token="+url.QueryEscape(page1.NextPageToken), otherUser, nil),
			http.StatusBadRequest, "INVALID_PAGE_TOKEN")
		checkErrorCode(t, env.request("/sync/snapshot?page_token="+url.QueryEscape(page1.NextPageToken), token, nil),
			http.StatusBadRequest, "INVALID_PAGE_TOKEN")

		checkErrorCode(t, env.request("/sync", token, nil), http.StatusBadRequest, "INVALID_REQUEST")
		checkErrorCode(t, env.request("/sync?since=not-a-timestamp", token, nil), http.StatusBadRequest, "INVALID_REQUEST")
		future := syncpull.FormatTimestamp(env.dbNow().Add(10 * time.Second))
		checkErrorCode(t, env.request("/sync?since="+url.QueryEscape(future), token, nil), http.StatusBadRequest, "INVALID_REQUEST")
		for _, limit := range []string{"0", "501", "abc"} {
			values := url.Values{"since": {syncpull.FormatTimestamp(base)}, "limit": {limit}}
			checkErrorCode(t, env.request("/sync?"+values.Encode(), token, nil), http.StatusBadRequest, "INVALID_REQUEST")
		}

		expired := syncpull.FormatTimestamp(base.Add(-91 * 24 * time.Hour))
		rec := env.request("/sync?since="+url.QueryEscape(expired), token, nil)
		checkStatus(t, rec, http.StatusGone)
		var resync struct {
			Code          string `json:"code"`
			Reason        string `json:"reason"`
			RetentionDays int    `json:"retention_days"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resync); err != nil {
			t.Fatalf("decode resync body: %v", err)
		}
		if resync.Code != "RESYNC_REQUIRED" || resync.Reason != "CURSOR_EXPIRED" || resync.RetentionDays != syncpull.DefaultRetentionDays {
			t.Errorf("resync body = %+v", resync)
		}
	})

	t.Run("snapshot pagination and live records only", func(t *testing.T) {
		env.provisionTenant("snap")
		base := env.dbNow()
		for i := 1; i <= 5; i++ {
			env.seedOrder("snap", fmt.Sprintf("ord_s%d", i), 1, "confirmed", fmt.Sprintf(`{"n":%d}`, i),
				base.Add(-time.Duration(6-i)*time.Second))
		}
		env.seedTombstone("snap", "tomb_s1", base.Add(-30*time.Second))
		token := env.token("snap", "user_1", time.Now().Add(time.Hour))

		page1, raw1 := decodeSnapshot(t, env.request("/sync/snapshot?limit=2", token, nil))
		checkCursor(t, page1.Cursor)
		if !page1.Snapshot {
			t.Error("snapshot = false, want true")
		}
		if _, ok := raw1["tombstones"]; ok {
			t.Error("snapshot response must not include tombstones")
		}
		if got := recordUIDs(page1.Records); len(got) != 2 || got[0] != "ord_s1" || got[1] != "ord_s2" {
			t.Errorf("snapshot page1 records = %v, want [ord_s1 ord_s2]", got)
		}
		if !page1.HasMore || page1.NextPageToken == "" {
			t.Fatalf("snapshot page1 has_more=%v token=%q", page1.HasMore, page1.NextPageToken)
		}

		page2, _ := decodeSnapshot(t, env.request("/sync/snapshot?page_token="+url.QueryEscape(page1.NextPageToken), token, nil))
		if page2.Cursor != page1.Cursor {
			t.Errorf("snapshot page2 cursor = %q, want %q", page2.Cursor, page1.Cursor)
		}
		if got := recordUIDs(page2.Records); len(got) != 2 || got[0] != "ord_s3" || got[1] != "ord_s4" {
			t.Errorf("snapshot page2 records = %v, want [ord_s3 ord_s4]", got)
		}
		if !page2.HasMore || page2.NextPageToken == "" {
			t.Fatalf("snapshot page2 has_more=%v token=%q", page2.HasMore, page2.NextPageToken)
		}

		page3, raw3 := decodeSnapshot(t, env.request("/sync/snapshot?page_token="+url.QueryEscape(page2.NextPageToken), token, nil))
		if page3.Cursor != page1.Cursor {
			t.Errorf("snapshot page3 cursor = %q, want %q", page3.Cursor, page1.Cursor)
		}
		if got := recordUIDs(page3.Records); len(got) != 1 || got[0] != "ord_s5" {
			t.Errorf("snapshot page3 records = %v, want [ord_s5]", got)
		}
		if page3.HasMore || page3.NextPageToken != "" {
			t.Errorf("snapshot page3 has_more=%v token=%q, want final page", page3.HasMore, page3.NextPageToken)
		}
		if _, ok := raw3["next_page_token"]; ok {
			t.Error("final snapshot page raw body includes next_page_token")
		}

		checkErrorCode(t, env.request("/sync/snapshot?since=2026-04-15T10:00:00Z", token, nil),
			http.StatusBadRequest, "INVALID_REQUEST")
		checkErrorCode(t, env.request("/sync/snapshot?limit=0", token, nil),
			http.StatusBadRequest, "INVALID_REQUEST")
		mixed := url.Values{"page_token": {page1.NextPageToken}, "limit": {"2"}}
		checkErrorCode(t, env.request("/sync/snapshot?"+mixed.Encode(), token, nil),
			http.StatusBadRequest, "INVALID_PAGE_TOKEN")
		checkErrorCode(t, env.request("/sync/snapshot?page_token="+url.QueryEscape(tamperToken(page1.NextPageToken)), token, nil),
			http.StatusBadRequest, "INVALID_PAGE_TOKEN")
		otherUser := env.token("snap", "user_2", time.Now().Add(time.Hour))
		checkErrorCode(t, env.request("/sync/snapshot?page_token="+url.QueryEscape(page1.NextPageToken), otherUser, nil),
			http.StatusBadRequest, "INVALID_PAGE_TOKEN")
	})

	t.Run("snapshot row updated after cursor drops out", func(t *testing.T) {
		env.provisionTenant("snapdrop")
		base := env.dbNow()
		env.seedOrder("snapdrop", "ord_d1", 1, "confirmed", `{"n":1}`, base.Add(-3*time.Second))
		env.seedOrder("snapdrop", "ord_d2", 1, "confirmed", `{"n":2}`, base.Add(-2*time.Second))
		env.seedOrder("snapdrop", "ord_d3", 1, "confirmed", `{"n":3}`, base.Add(-1*time.Second))
		token := env.token("snapdrop", "user_1", time.Now().Add(time.Hour))

		page1, _ := decodeSnapshot(t, env.request("/sync/snapshot?limit=1", token, nil))
		cursor := checkCursor(t, page1.Cursor)
		if got := recordUIDs(page1.Records); len(got) != 1 || got[0] != "ord_d1" {
			t.Fatalf("snapshot page1 records = %v, want [ord_d1]", got)
		}
		if !page1.HasMore || page1.NextPageToken == "" {
			t.Fatalf("snapshot page1 has_more=%v token=%q", page1.HasMore, page1.NextPageToken)
		}

		moved := cursor.Add(time.Microsecond)
		env.execTenant("snapdrop", `UPDATE orders SET updated_at = $1 WHERE uid = 'ord_d2'`, moved)
		page2, _ := decodeSnapshot(t, env.request("/sync/snapshot?page_token="+url.QueryEscape(page1.NextPageToken), token, nil))
		if got := recordUIDs(page2.Records); len(got) != 1 || got[0] != "ord_d3" {
			t.Errorf("snapshot page2 records = %v, want [ord_d3] with ord_d2 dropped out", got)
		}
		if page2.HasMore {
			t.Error("snapshot page2 has_more = true, want false")
		}

		time.Sleep(5 * time.Millisecond)
		values := url.Values{"since": {syncpull.FormatTimestamp(cursor)}}
		incremental, _ := decodePull(t, env.request("/sync?"+values.Encode(), token, nil))
		found := false
		for _, record := range incremental.Records {
			if record.UID == "ord_d2" {
				found = true
				if record.UpdatedAt != syncpull.FormatTimestamp(moved) {
					t.Errorf("ord_d2 updated_at = %q, want %q", record.UpdatedAt, syncpull.FormatTimestamp(moved))
				}
			}
		}
		if !found {
			t.Errorf("incremental sync records = %v, want ord_d2 delivered after cursor", recordUIDs(incremental.Records))
		}
	})

	t.Run("auth and tenant isolation", func(t *testing.T) {
		for _, slug := range []string{"alpha", "beta", "inactive_t", "drift"} {
			env.provisionTenant(slug)
		}
		base := env.dbNow()
		env.seedOrder("alpha", "ord_a", 1, "confirmed", `{"tenant":"alpha"}`, base.Add(-10*time.Second))
		env.seedOrder("beta", "ord_b", 1, "confirmed", `{"tenant":"beta"}`, base.Add(-10*time.Second))
		since := url.Values{"since": {syncpull.FormatTimestamp(base.Add(-30 * time.Second))}}
		target := "/sync?" + since.Encode()

		checkErrorCode(t, env.request(target, "", nil), http.StatusUnauthorized, "UNAUTHENTICATED")
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.Header.Set("Authorization", "Bearer malformed")
		rec := httptest.NewRecorder()
		env.handler.ServeHTTP(rec, req)
		checkErrorCode(t, rec, http.StatusUnauthorized, "UNAUTHENTICATED")

		expired := env.token("alpha", "user_1", time.Now().Add(-time.Hour))
		checkErrorCode(t, env.request(target, expired, nil), http.StatusUnauthorized, "UNAUTHENTICATED")
		wrongSecret, err := auth.Sign([]byte("wrong-secret"), auth.Claims{
			Subject: "user_1", Tenant: "alpha", Expiry: time.Now().Add(time.Hour).Unix(),
		})
		if err != nil {
			t.Fatalf("auth.Sign wrong secret: %v", err)
		}
		checkErrorCode(t, env.request(target, wrongSecret, nil), http.StatusUnauthorized, "UNAUTHENTICATED")

		unknown := env.token("unknown_tenant", "user_1", time.Now().Add(time.Hour))
		checkErrorCode(t, env.request(target, unknown, nil), http.StatusForbidden, "FORBIDDEN")

		alphaToken := env.token("alpha", "user_1", time.Now().Add(time.Hour))
		alphaPage, _ := decodePull(t, env.request(target, alphaToken, map[string]string{"X-Tenant-Id": "beta"}))
		if got := recordUIDs(alphaPage.Records); len(got) != 1 || got[0] != "ord_a" {
			t.Errorf("alpha records = %v, want [ord_a] ignoring X-Tenant-Id", got)
		}
		betaToken := env.token("beta", "user_1", time.Now().Add(time.Hour))
		betaPage, _ := decodePull(t, env.request(target, betaToken, nil))
		if got := recordUIDs(betaPage.Records); len(got) != 1 || got[0] != "ord_b" {
			t.Errorf("beta records = %v, want [ord_b]", got)
		}

		env.execControl(`UPDATE public.tenants SET status = 'inactive' WHERE tenant_id = 'inactive_t'`)
		inactiveToken := env.token("inactive_t", "user_1", time.Now().Add(time.Hour))
		checkErrorCode(t, env.request(target, inactiveToken, nil), http.StatusForbidden, "FORBIDDEN")

		env.execControl(`DELETE FROM tenant_drift.goose_db_version`)
		driftToken := env.token("drift", "user_1", time.Now().Add(time.Hour))
		checkErrorCode(t, env.request(target, driftToken, nil), http.StatusForbidden, "FORBIDDEN")
	})
}
