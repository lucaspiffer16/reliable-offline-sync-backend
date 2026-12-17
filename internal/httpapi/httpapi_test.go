package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/auth"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpull"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/tenant"
)

func TestHealthzOK(t *testing.T) {
	handler := NewHandler(Deps{Ping: func(context.Context) error { return nil }})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body["status"] != "ok" {
		t.Errorf("body = %v, want status ok", body)
	}
}

func TestHealthzDependencyUnavailable(t *testing.T) {
	handler := NewHandler(Deps{Ping: func(context.Context) error { return errors.New("postgres down") }})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body["code"] != "DEPENDENCY_UNAVAILABLE" {
		t.Errorf("body = %v, want code DEPENDENCY_UNAVAILABLE", body)
	}
}

func TestHealthzRejectsNonGET(t *testing.T) {
	handler := NewHandler(Deps{Ping: func(context.Context) error { return nil }})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/healthz", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
}

const testSecret = "test-secret"

type stubPuller struct {
	pullPage     syncpull.PullPage
	pullErr      error
	snapshotPage syncpull.SnapshotPage
	snapshotErr  error

	gotSubject   string
	gotTenant    string
	gotPullQuery syncpull.PullQuery
	gotSnapQuery syncpull.SnapshotQuery
	calls        int
}

func (s *stubPuller) Pull(_ context.Context, subject, tenantID string, q syncpull.PullQuery) (syncpull.PullPage, error) {
	s.calls++
	s.gotSubject = subject
	s.gotTenant = tenantID
	s.gotPullQuery = q
	return s.pullPage, s.pullErr
}

func (s *stubPuller) Snapshot(_ context.Context, subject, tenantID string, q syncpull.SnapshotQuery) (syncpull.SnapshotPage, error) {
	s.calls++
	s.gotSubject = subject
	s.gotTenant = tenantID
	s.gotSnapQuery = q
	return s.snapshotPage, s.snapshotErr
}

func mintToken(t *testing.T, secret, subject, tenantID string, expiry time.Time) string {
	t.Helper()
	token, err := auth.Sign([]byte(secret), auth.Claims{
		Subject: subject,
		Tenant:  tenantID,
		Expiry:  expiry.Unix(),
	})
	if err != nil {
		t.Fatalf("auth.Sign: %v", err)
	}
	return token
}

func newTestHandler(puller Puller, resolve TenantResolver) http.Handler {
	return NewHandler(Deps{
		Ping:          func(context.Context) error { return nil },
		Verifier:      auth.NewVerifier([]byte(testSecret)),
		ResolveTenant: resolve,
		Puller:        puller,
	})
}

func TestSyncAuthAndTenantRejections(t *testing.T) {
	stub := &stubPuller{}
	resolverErr := error(nil)
	var resolved string
	resolve := func(_ context.Context, tenantID string) error {
		resolved = tenantID
		return resolverErr
	}
	handler := newTestHandler(stub, resolve)
	validToken := mintToken(t, testSecret, "user_1", "alpha", time.Now().Add(time.Hour))

	tests := []struct {
		name       string
		authHeader string
		wantStatus int
		wantCode   string
	}{
		{name: "missing header", authHeader: "", wantStatus: http.StatusUnauthorized, wantCode: "UNAUTHENTICATED"},
		{name: "malformed scheme", authHeader: "Token " + validToken, wantStatus: http.StatusUnauthorized, wantCode: "UNAUTHENTICATED"},
		{name: "malformed token", authHeader: "Bearer not-a-token", wantStatus: http.StatusUnauthorized, wantCode: "UNAUTHENTICATED"},
		{name: "expired token", authHeader: "Bearer " + mintToken(t, testSecret, "user_1", "alpha", time.Now().Add(-time.Hour)), wantStatus: http.StatusUnauthorized, wantCode: "UNAUTHENTICATED"},
		{name: "wrong secret", authHeader: "Bearer " + mintToken(t, "other-secret", "user_1", "alpha", time.Now().Add(time.Hour)), wantStatus: http.StatusUnauthorized, wantCode: "UNAUTHENTICATED"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/sync?since=2026-04-15T10:00:00Z", nil)
			if tt.authHeader != "" {
				req.Header.Set("Authorization", tt.authHeader)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			assertErrorCode(t, rec, tt.wantCode)
		})
	}

	t.Run("unknown or inactive tenant", func(t *testing.T) {
		resolverErr = tenant.ErrForbidden
		t.Cleanup(func() { resolverErr = nil })
		req := httptest.NewRequest(http.MethodGet, "/sync?since=2026-04-15T10:00:00Z", nil)
		req.Header.Set("Authorization", "Bearer "+validToken)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
		assertErrorCode(t, rec, "FORBIDDEN")
	})

	t.Run("tenant resolution dependency failure", func(t *testing.T) {
		resolverErr = errors.New("postgres down")
		t.Cleanup(func() { resolverErr = nil })
		req := httptest.NewRequest(http.MethodGet, "/sync?since=2026-04-15T10:00:00Z", nil)
		req.Header.Set("Authorization", "Bearer "+validToken)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", rec.Code)
		}
		assertErrorCode(t, rec, "DEPENDENCY_UNAVAILABLE")
	})

	if stub.calls != 0 {
		t.Errorf("puller called %d times on rejected requests, want 0", stub.calls)
	}
	if resolved != "alpha" {
		t.Errorf("resolved tenant = %q, want alpha from token", resolved)
	}
}

func TestSyncUsesTokenTenantAndResponseShape(t *testing.T) {
	cursor := time.Date(2026, 4, 15, 10, 5, 0, 123456000, time.UTC)
	updatedAt := time.Date(2026, 4, 15, 10, 3, 10, 5000000, time.UTC)
	deletedAt := time.Date(2026, 4, 15, 10, 2, 0, 0, time.UTC)
	stub := &stubPuller{pullPage: syncpull.PullPage{
		Cursor: cursor,
		Records: []syncpull.Record{{
			UID:       "ord_1",
			Version:   7,
			Status:    "confirmed",
			Payload:   []byte(`{"total":149.9}`),
			UpdatedAt: updatedAt,
		}},
		Tombstones:    []syncpull.Tombstone{{UID: "ord_old", DeletedAt: deletedAt}},
		HasMore:       true,
		NextPageToken: "token_next",
	}}
	handler := newTestHandler(stub, func(context.Context, string) error { return nil })
	token := mintToken(t, testSecret, "user_1", "alpha", time.Now().Add(time.Hour))

	req := httptest.NewRequest(http.MethodGet, "/sync?since=2026-04-15T10:00:00Z&limit=2", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Tenant-Id", "beta")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}
	if stub.gotTenant != "alpha" || stub.gotSubject != "user_1" {
		t.Errorf("puller got tenant=%q subject=%q, want alpha/user_1", stub.gotTenant, stub.gotSubject)
	}
	if stub.gotPullQuery.Limit != 2 {
		t.Errorf("limit = %d, want 2", stub.gotPullQuery.Limit)
	}

	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	var gotCursor string
	if err := json.Unmarshal(body["cursor"], &gotCursor); err != nil {
		t.Fatalf("decode cursor: %v", err)
	}
	if gotCursor != "2026-04-15T10:05:00.123456Z" {
		t.Errorf("cursor = %q, want microsecond UTC format", gotCursor)
	}
	var records []recordResponse
	if err := json.Unmarshal(body["records"], &records); err != nil {
		t.Fatalf("decode records: %v", err)
	}
	if len(records) != 1 || records[0].UID != "ord_1" || records[0].Version != 7 || records[0].Status != "confirmed" {
		t.Errorf("records = %+v", records)
	}
	if records[0].UpdatedAt != "2026-04-15T10:03:10.005000Z" {
		t.Errorf("updated_at = %q", records[0].UpdatedAt)
	}
	var tombstones []tombstoneResponse
	if err := json.Unmarshal(body["tombstones"], &tombstones); err != nil {
		t.Fatalf("decode tombstones: %v", err)
	}
	if len(tombstones) != 1 || tombstones[0].UID != "ord_old" || tombstones[0].DeletedAt != "2026-04-15T10:02:00.000000Z" {
		t.Errorf("tombstones = %+v", tombstones)
	}
	var hasMore bool
	if err := json.Unmarshal(body["has_more"], &hasMore); err != nil || !hasMore {
		t.Errorf("has_more = %v (err %v), want true", hasMore, err)
	}
	var nextToken string
	if err := json.Unmarshal(body["next_page_token"], &nextToken); err != nil || nextToken != "token_next" {
		t.Errorf("next_page_token = %q (err %v), want token_next", nextToken, err)
	}
}

func TestSnapshotResponseShape(t *testing.T) {
	cursor := time.Date(2026, 4, 15, 10, 5, 0, 0, time.UTC)
	stub := &stubPuller{snapshotPage: syncpull.SnapshotPage{
		Cursor: cursor,
		Records: []syncpull.Record{{
			UID:       "ord_1",
			Version:   1,
			Status:    "confirmed",
			Payload:   []byte(`{"total":1}`),
			UpdatedAt: cursor,
		}},
		HasMore: false,
	}}
	handler := newTestHandler(stub, func(context.Context, string) error { return nil })
	token := mintToken(t, testSecret, "user_1", "alpha", time.Now().Add(time.Hour))

	req := httptest.NewRequest(http.MethodGet, "/sync/snapshot?limit=10", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}
	if stub.gotSnapQuery.Limit != 10 {
		t.Errorf("limit = %d, want 10", stub.gotSnapQuery.Limit)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	var snapshot bool
	if err := json.Unmarshal(body["snapshot"], &snapshot); err != nil || !snapshot {
		t.Errorf("snapshot = %v (err %v), want true", snapshot, err)
	}
	if _, ok := body["tombstones"]; ok {
		t.Error("snapshot response must not include tombstones")
	}
	var hasMore bool
	if err := json.Unmarshal(body["has_more"], &hasMore); err != nil || hasMore {
		t.Errorf("has_more = %v (err %v), want false", hasMore, err)
	}
	if _, ok := body["next_page_token"]; ok {
		t.Error("final snapshot page must not include next_page_token")
	}
}

func TestSyncErrorMapping(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		wantStatus  int
		wantCode    string
		wantRetDays float64
	}{
		{name: "invalid page token", err: syncpull.ErrInvalidPageToken, wantStatus: http.StatusBadRequest, wantCode: "INVALID_PAGE_TOKEN"},
		{name: "invalid request", err: syncpull.ErrInvalidRequest, wantStatus: http.StatusBadRequest, wantCode: "INVALID_REQUEST"},
		{name: "resync required", err: &syncpull.ResyncRequiredError{RetentionDays: 90}, wantStatus: http.StatusGone, wantCode: "RESYNC_REQUIRED", wantRetDays: 90},
		{name: "dependency failure", err: errors.New("postgres down"), wantStatus: http.StatusServiceUnavailable, wantCode: "DEPENDENCY_UNAVAILABLE"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &stubPuller{pullErr: tt.err}
			handler := newTestHandler(stub, func(context.Context, string) error { return nil })
			token := mintToken(t, testSecret, "user_1", "alpha", time.Now().Add(time.Hour))
			req := httptest.NewRequest(http.MethodGet, "/sync?since=2026-04-15T10:00:00Z", nil)
			req.Header.Set("Authorization", "Bearer "+token)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			assertErrorCode(t, rec, tt.wantCode)
			if tt.wantRetDays != 0 {
				var body struct {
					Reason        string  `json:"reason"`
					RetentionDays float64 `json:"retention_days"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					t.Fatalf("decode body: %v", err)
				}
				if body.Reason != "CURSOR_EXPIRED" || body.RetentionDays != tt.wantRetDays {
					t.Errorf("body = %+v, want reason CURSOR_EXPIRED retention_days %v", body, tt.wantRetDays)
				}
			}
		})
	}
}

func TestSyncInvalidQueryDoesNotCallPuller(t *testing.T) {
	stub := &stubPuller{}
	handler := newTestHandler(stub, func(context.Context, string) error { return nil })
	token := mintToken(t, testSecret, "user_1", "alpha", time.Now().Add(time.Hour))

	req := httptest.NewRequest(http.MethodGet, "/sync", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	assertErrorCode(t, rec, "INVALID_REQUEST")
	if stub.calls != 0 {
		t.Errorf("puller called %d times, want 0", stub.calls)
	}
}

func assertErrorCode(t *testing.T, rec *httptest.ResponseRecorder, want string) {
	t.Helper()
	var body struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body %q: %v", rec.Body.String(), err)
	}
	if body.Code != want {
		t.Errorf("code = %q, want %q", body.Code, want)
	}
}
