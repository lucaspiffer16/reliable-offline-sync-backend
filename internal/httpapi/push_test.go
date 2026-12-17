package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/auth"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpush"
)

type stubPusher struct {
	registerResp  syncpush.RegisterResponse
	registerErr   error
	commitResp    syncpush.CommitResponse
	commitErr     error
	gotTenant     string
	gotRegister   syncpush.RegisterRequest
	gotRegisterFP string
	gotCommit     syncpush.CommitRequest
	gotCommitFP   string
	registerCalls int
	commitCalls   int
}

func (s *stubPusher) Register(_ context.Context, tenantID string, req syncpush.RegisterRequest, fingerprint string) (syncpush.RegisterResponse, error) {
	s.registerCalls++
	s.gotTenant = tenantID
	s.gotRegister = req
	s.gotRegisterFP = fingerprint
	return s.registerResp, s.registerErr
}

func (s *stubPusher) Commit(_ context.Context, tenantID string, req syncpush.CommitRequest, fingerprint string) (syncpush.CommitResponse, error) {
	s.commitCalls++
	s.gotTenant = tenantID
	s.gotCommit = req
	s.gotCommitFP = fingerprint
	return s.commitResp, s.commitErr
}

func newPushTestHandler(pusher Pusher) http.Handler {
	return NewHandler(Deps{
		Ping:          func(context.Context) error { return nil },
		Verifier:      auth.NewVerifier([]byte(testSecret)),
		ResolveTenant: func(context.Context, string) error { return nil },
		Pusher:        pusher,
	})
}

func pushRequest(t *testing.T, handler http.Handler, target, body, idempotencyKey string) *httptest.ResponseRecorder {
	t.Helper()
	token := mintToken(t, testSecret, "user_1", "alpha", time.Now().Add(time.Hour))
	req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-Id", "beta")
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestPushRegisterResponseAndTenant(t *testing.T) {
	expires := time.Date(2026, 4, 16, 10, 0, 0, 0, time.UTC)
	stub := &stubPusher{registerResp: syncpush.RegisterResponse{
		RequestID: "req_1",
		Results: []syncpush.UIDResult{
			{UID: "ord_a", Status: syncpush.StatusAccepted},
			{UID: "ord_t", Status: syncpush.StatusRejected, Reason: syncpush.ReasonUIDDeleted},
		},
		ExpiresAt: expires,
	}}
	handler := newPushTestHandler(stub)
	body := `{"request_id":"req_1","device_id":"dev_1","uids":["ord_a","ord_t"]}`
	rec := pushRequest(t, handler, "/sync/batches/register", body, "req_1")

	assertPushStatus(t, rec, http.StatusOK)
	if stub.registerCalls != 1 || stub.gotTenant != "alpha" {
		t.Fatalf("register calls=%d tenant=%q, want 1/alpha", stub.registerCalls, stub.gotTenant)
	}
	if stub.gotRegister.RequestID != "req_1" || stub.gotRegister.DeviceID != "dev_1" || len(stub.gotRegister.UIDs) != 2 {
		t.Errorf("register req = %+v", stub.gotRegister)
	}
	if len(stub.gotRegisterFP) != 64 {
		t.Errorf("fingerprint = %q, want 64 hex chars", stub.gotRegisterFP)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if string(raw["request_id"]) != `"req_1"` {
		t.Errorf("request_id = %s", raw["request_id"])
	}
	if string(raw["expires_at"]) != `"2026-04-16T10:00:00.000000Z"` {
		t.Errorf("expires_at = %s", raw["expires_at"])
	}
	var results []syncpush.UIDResult
	if err := json.Unmarshal(raw["results"], &results); err != nil {
		t.Fatalf("decode results: %v", err)
	}
	if len(results) != 2 || results[1].Status != syncpush.StatusRejected || results[1].Reason != syncpush.ReasonUIDDeleted {
		t.Errorf("results = %+v", results)
	}
}

func TestPushCommitResponseShapes(t *testing.T) {
	tests := []struct {
		name     string
		response syncpush.CommitResponse
		want     string
	}{
		{
			name: "committed",
			response: syncpush.CommitResponse{
				RequestID:         "req_1",
				Status:            syncpush.CommitStatusCommitted,
				CommittedUIDs:     []string{"ord_a"},
				AlreadySyncedUIDs: []string{},
			},
			want: `"status":"committed"`,
		},
		{
			name: "replayed",
			response: syncpush.CommitResponse{
				RequestID:     "req_1",
				Status:        syncpush.CommitStatusReplayed,
				CommittedUIDs: []string{"ord_a"},
			},
			want: `"status":"replayed"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &stubPusher{commitResp: tt.response}
			handler := newPushTestHandler(stub)
			body := `{"request_id":"req_1","records":[{"uid":"ord_a","version":0,"payload":{"a":1}}]}`
			rec := pushRequest(t, handler, "/sync/batches/commit", body, "req_1")
			assertPushStatus(t, rec, http.StatusOK)
			if stub.commitCalls != 1 || stub.gotTenant != "alpha" {
				t.Fatalf("commit calls=%d tenant=%q, want 1/alpha", stub.commitCalls, stub.gotTenant)
			}
			if stub.gotCommit.Records[0].UID != "ord_a" || string(stub.gotCommit.Records[0].Payload) != `{"a":1}` {
				t.Errorf("commit req = %+v", stub.gotCommit)
			}
			raw := rec.Body.String()
			if !strings.Contains(raw, tt.want) {
				t.Errorf("body %s missing %s", raw, tt.want)
			}
			if !strings.Contains(raw, `"already_synced_uids":[]`) || !strings.Contains(raw, `"committed_uids":["ord_a"]`) {
				t.Errorf("body %s missing array fields", raw)
			}
		})
	}
}

func TestPushValidationRejectsBeforePusher(t *testing.T) {
	tests := []struct {
		name       string
		target     string
		body       string
		key        string
		wantStatus int
		wantCode   string
	}{
		{name: "register missing key", target: "/sync/batches/register", body: `{"request_id":"r","uids":["a"]}`, wantStatus: 400, wantCode: "INVALID_REQUEST"},
		{name: "register key mismatch", target: "/sync/batches/register", body: `{"request_id":"r","uids":["a"]}`, key: "x", wantStatus: 400, wantCode: "INVALID_REQUEST"},
		{name: "register malformed", target: "/sync/batches/register", body: `{`, key: "r", wantStatus: 400, wantCode: "INVALID_REQUEST"},
		{name: "register duplicate uids", target: "/sync/batches/register", body: `{"request_id":"r","uids":["a","a"]}`, key: "r", wantStatus: 400, wantCode: "INVALID_REQUEST"},
		{name: "commit missing key", target: "/sync/batches/commit", body: `{"request_id":"r","records":[{"uid":"a","version":0,"payload":{}}]}`, wantStatus: 400, wantCode: "INVALID_REQUEST"},
		{name: "commit unknown field", target: "/sync/batches/commit", body: `{"request_id":"r","records":[{"uid":"a","version":0,"payload":{},"x":1}]}`, key: "r", wantStatus: 400, wantCode: "INVALID_REQUEST"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &stubPusher{}
			handler := newPushTestHandler(stub)
			rec := pushRequest(t, handler, tt.target, tt.body, tt.key)
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			assertErrorCode(t, rec, tt.wantCode)
			if stub.registerCalls != 0 || stub.commitCalls != 0 {
				t.Errorf("pusher called register=%d commit=%d, want 0", stub.registerCalls, stub.commitCalls)
			}
		})
	}
}

func TestPushPayloadTooLarge(t *testing.T) {
	big := strings.Repeat("a", syncpush.MaxBodyBytes+1)
	body := `{"request_id":"r","records":[{"uid":"a","version":0,"payload":{"x":"` + big + `"}}]}`
	stub := &stubPusher{}
	handler := newPushTestHandler(stub)
	rec := pushRequest(t, handler, "/sync/batches/commit", body, "r")
	checkPushError(t, rec, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE")
	if stub.commitCalls != 0 {
		t.Errorf("commit called %d times, want 0", stub.commitCalls)
	}
}

func TestPushErrorMapping(t *testing.T) {
	conflictErr := &syncpush.ConflictError{Conflicts: []syncpush.Conflict{
		{
			UID:             "ord_a",
			ExpectedVersion: 4,
			ReceivedVersion: 3,
			Reason:          syncpush.ConflictReasonVersion,
			CurrentRecord:   &syncpush.ConflictRecord{UID: "ord_a", Version: 4, Status: "approved"},
		},
		{
			UID:             "ord_b",
			ExpectedVersion: 0,
			ReceivedVersion: 0,
			Reason:          syncpush.ConflictReasonDeleted,
		},
	}}
	tests := []struct {
		name       string
		err        error
		target     string
		wantStatus int
		wantCode   string
	}{
		{name: "idempotency reused register", err: syncpush.ErrIdempotencyKeyReused, target: "/sync/batches/register", wantStatus: 422, wantCode: "IDEMPOTENCY_KEY_REUSED"},
		{name: "idempotency reused commit", err: syncpush.ErrIdempotencyKeyReused, target: "/sync/batches/commit", wantStatus: 422, wantCode: "IDEMPOTENCY_KEY_REUSED"},
		{name: "uid not registered", err: &syncpush.UidNotRegisteredError{UID: "ord_x"}, target: "/sync/batches/commit", wantStatus: 422, wantCode: "UID_NOT_REGISTERED"},
		{name: "request in progress", err: syncpush.ErrRequestInProgress, target: "/sync/batches/commit", wantStatus: 409, wantCode: "REQUEST_IN_PROGRESS"},
		{name: "conflict", err: conflictErr, target: "/sync/batches/commit", wantStatus: 409, wantCode: "VERSION_CONFLICT"},
		{name: "dependency unavailable", err: errors.New("postgres down"), target: "/sync/batches/commit", wantStatus: 503, wantCode: "DEPENDENCY_UNAVAILABLE"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &stubPusher{registerErr: tt.err, commitErr: tt.err}
			handler := newPushTestHandler(stub)
			body := `{"request_id":"r","uids":["a"]}`
			target := tt.target
			if target == "/sync/batches/commit" {
				body = `{"request_id":"r","records":[{"uid":"a","version":0,"payload":{}}]}`
			}
			rec := pushRequest(t, handler, target, body, "r")
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			assertErrorCode(t, rec, tt.wantCode)
			if tt.name == "uid not registered" {
				var body struct {
					UID string `json:"uid"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					t.Fatalf("decode body: %v", err)
				}
				if body.UID != "ord_x" {
					t.Errorf("uid = %q, want ord_x", body.UID)
				}
			}
			if tt.name == "conflict" {
				var body struct {
					Code            string                   `json:"code"`
					UID             string                   `json:"uid"`
					ExpectedVersion int64                    `json:"expected_version"`
					ReceivedVersion int64                    `json:"received_version"`
					CurrentRecord   *syncpush.ConflictRecord `json:"current_record"`
					Conflicts       []syncpush.Conflict      `json:"conflicts"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					t.Fatalf("decode conflict body: %v", err)
				}
				if body.UID != "ord_a" || body.ExpectedVersion != 4 || body.ReceivedVersion != 3 {
					t.Errorf("top-level conflict fields = %+v", body)
				}
				if body.CurrentRecord == nil || body.CurrentRecord.Version != 4 || body.CurrentRecord.Status != "approved" {
					t.Errorf("current_record = %+v", body.CurrentRecord)
				}
				if len(body.Conflicts) != 2 || body.Conflicts[0].Reason != syncpush.ConflictReasonVersion ||
					body.Conflicts[1].Reason != syncpush.ConflictReasonDeleted || body.Conflicts[1].CurrentRecord != nil {
					t.Errorf("conflicts = %+v", body.Conflicts)
				}
			}
		})
	}
}

func TestPushRequiresAuth(t *testing.T) {
	stub := &stubPusher{}
	handler := newPushTestHandler(stub)
	for _, target := range []string{"/sync/batches/register", "/sync/batches/commit"} {
		req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(`{}`))
		req.Header.Set("Idempotency-Key", "r")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		checkPushError(t, rec, http.StatusUnauthorized, "UNAUTHENTICATED")
	}
	if stub.registerCalls != 0 || stub.commitCalls != 0 {
		t.Errorf("pusher called without auth")
	}
}

var _ Pusher = (*stubPusher)(nil)

func checkPushError(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantCode string) {
	t.Helper()
	assertPushStatus(t, rec, wantStatus)
	assertErrorCode(t, rec, wantCode)
}

func assertPushStatus(t *testing.T, rec *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status = %d, want %d (body %s)", rec.Code, want, rec.Body.String())
	}
}
