package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/auth"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/uploads"
)

type stubUploader struct {
	authorizeResp uploads.AuthorizeResponse
	authorizeErr  error
	confirmResp   uploads.ConfirmResponse
	confirmErr    error
	statusResp    uploads.StatusResponse
	statusErr     error

	gotTenant     string
	gotAuthorize  uploads.AuthorizeRequest
	gotConfirm    uploads.ConfirmRequest
	gotStatusRec  string
	gotStatusKey  string
	authorizeCall int
	confirmCall   int
	statusCall    int
}

func (s *stubUploader) Authorize(_ context.Context, tenantID string, req uploads.AuthorizeRequest) (uploads.AuthorizeResponse, error) {
	s.authorizeCall++
	s.gotTenant = tenantID
	s.gotAuthorize = req
	return s.authorizeResp, s.authorizeErr
}

func (s *stubUploader) Confirm(_ context.Context, tenantID string, req uploads.ConfirmRequest) (uploads.ConfirmResponse, error) {
	s.confirmCall++
	s.gotTenant = tenantID
	s.gotConfirm = req
	return s.confirmResp, s.confirmErr
}

func (s *stubUploader) Status(_ context.Context, tenantID, recordUID, fileKey string) (uploads.StatusResponse, error) {
	s.statusCall++
	s.gotTenant = tenantID
	s.gotStatusRec = recordUID
	s.gotStatusKey = fileKey
	return s.statusResp, s.statusErr
}

func newUploadTestHandler(uploader Uploader) http.Handler {
	return NewHandler(Deps{
		Ping:          func(context.Context) error { return nil },
		Verifier:      auth.NewVerifier([]byte(testSecret)),
		ResolveTenant: func(context.Context, string) error { return nil },
		Uploader:      uploader,
	})
}

func uploadRequest(t *testing.T, handler http.Handler, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if method != http.MethodGet {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "Bearer "+mintToken(t, testSecret, "user_1", "alpha", time.Now().Add(time.Hour)))
	req.Header.Set("X-Tenant-Id", "beta")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestUploadAuthorizeResponse(t *testing.T) {
	expires := time.Date(2026, 4, 15, 10, 10, 0, 500000000, time.UTC)
	stub := &stubUploader{authorizeResp: uploads.AuthorizeResponse{Uploads: []uploads.AuthorizedUpload{{
		FileKey:      "tenant_alpha/orders/ord_1/original/01ABC/photo.jpg",
		UploadURL:    "http://storage.example/bucket/key?X-Amz-Signature=abc",
		ExpiresAt:    expires,
		MaxSizeBytes: uploads.MaxFileBytes,
		ContentType:  "image/jpeg",
	}}}}
	handler := newUploadTestHandler(stub)
	body := `{"record_uid":"ord_1","files":[{"name":"photo.jpg","content_type":"image/jpeg","size_bytes":5242880}]}`
	rec := uploadRequest(t, handler, http.MethodPost, "/uploads/authorize", body)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body %s)", rec.Code, rec.Body.String())
	}
	if stub.authorizeCall != 1 || stub.gotTenant != "alpha" {
		t.Fatalf("authorize calls=%d tenant=%q", stub.authorizeCall, stub.gotTenant)
	}
	if stub.gotAuthorize.RecordUID != "ord_1" || len(stub.gotAuthorize.Files) != 1 ||
		stub.gotAuthorize.Files[0].ContentType != "image/jpeg" || stub.gotAuthorize.Files[0].SizeBytes != uploads.MaxFileBytes {
		t.Errorf("got authorize req = %+v", stub.gotAuthorize)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	var items []map[string]any
	if err := json.Unmarshal(raw["uploads"], &items); err != nil {
		t.Fatalf("decode uploads: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("uploads = %v", items)
	}
	item := items[0]
	if item["file_key"] != "tenant_alpha/orders/ord_1/original/01ABC/photo.jpg" {
		t.Errorf("file_key = %v", item["file_key"])
	}
	if item["upload_url"] != "http://storage.example/bucket/key?X-Amz-Signature=abc" {
		t.Errorf("upload_url = %v", item["upload_url"])
	}
	if item["expires_at"] != "2026-04-15T10:10:00.500000Z" {
		t.Errorf("expires_at = %v", item["expires_at"])
	}
	if item["max_size_bytes"] != float64(uploads.MaxFileBytes) || item["content_type"] != "image/jpeg" {
		t.Errorf("item = %v", item)
	}
}

func TestUploadAuthorizeErrors(t *testing.T) {
	body := `{"record_uid":"ord_1","files":[{"name":"photo.jpg","content_type":"image/jpeg","size_bytes":10}]}`
	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
		wantReason string
	}{
		{"invalid", uploads.ErrInvalidRequest, http.StatusBadRequest, "INVALID_REQUEST", ""},
		{"record missing", uploads.ErrRecordNotFound, http.StatusNotFound, "RECORD_NOT_FOUND", ""},
		{"validation", &uploads.ValidationError{Reason: uploads.ReasonTooManyFiles}, http.StatusUnprocessableEntity, "UPLOAD_VALIDATION_FAILED", uploads.ReasonTooManyFiles},
		{"dependency", uploads.ErrDependencyUnavailable, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &stubUploader{authorizeErr: tt.err}
			rec := uploadRequest(t, newUploadTestHandler(stub), http.MethodPost, "/uploads/authorize", body)
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (%s)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			var resp map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if resp["code"] != tt.wantCode {
				t.Errorf("code = %v, want %s", resp["code"], tt.wantCode)
			}
			if tt.wantReason != "" && resp["reason"] != tt.wantReason {
				t.Errorf("reason = %v, want %s", resp["reason"], tt.wantReason)
			}
			if _, hasKey := resp["file_key"]; hasKey {
				t.Errorf("unexpected file_key in %v", resp)
			}
		})
	}
}

func TestUploadConfirmHandlers(t *testing.T) {
	stub := &stubUploader{confirmResp: uploads.ConfirmResponse{
		RecordUID:        "ord_1",
		FileKey:          "tenant_alpha/orders/ord_1/original/01ABC/photo.jpg",
		ProcessingStatus: uploads.StatusValidated,
	}}
	handler := newUploadTestHandler(stub)
	body := `{"record_uid":"ord_1","file_key":"tenant_alpha/orders/ord_1/original/01ABC/photo.jpg"}`
	rec := uploadRequest(t, handler, http.MethodPost, "/uploads/confirm", body)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (%s)", rec.Code, rec.Body.String())
	}
	if stub.gotTenant != "alpha" || stub.gotConfirm.RecordUID != "ord_1" || stub.gotConfirm.FileKey == "" {
		t.Errorf("confirm call = tenant %q req %+v", stub.gotTenant, stub.gotConfirm)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp["processing_status"] != uploads.StatusValidated || resp["record_uid"] != "ord_1" {
		t.Errorf("resp = %v", resp)
	}

	stub.confirmErr = &uploads.ValidationError{Reason: uploads.ReasonChecksumMismatch, FileKey: "fk"}
	rec = uploadRequest(t, handler, http.MethodPost, "/uploads/confirm", body)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("validation status = %d, want 422", rec.Code)
	}
	resp = map[string]any{}
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp["code"] != "UPLOAD_VALIDATION_FAILED" || resp["reason"] != uploads.ReasonChecksumMismatch || resp["file_key"] != "fk" {
		t.Errorf("validation resp = %v", resp)
	}

	stub.confirmErr = uploads.ErrUploadNotFound
	rec = uploadRequest(t, handler, http.MethodPost, "/uploads/confirm", body)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("not found status = %d, want 404", rec.Code)
	}
	resp = map[string]any{}
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp["code"] != "UPLOAD_NOT_FOUND" {
		t.Errorf("not found resp = %v", resp)
	}
}

func TestUploadStatusHandler(t *testing.T) {
	stub := &stubUploader{statusResp: uploads.StatusResponse{
		RecordUID:        "ord_1",
		FileKey:          "fk",
		ProcessingStatus: uploads.StatusReady,
		DerivedKeys:      map[string]string{"thumbnail": "derived.jpg"},
	}}
	handler := newUploadTestHandler(stub)
	rec := uploadRequest(t, handler, http.MethodGet, "/uploads/status?record_uid=ord_1&file_key=fk", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp["processing_status"] != uploads.StatusReady {
		t.Errorf("resp = %v", resp)
	}
	if _, exists := resp["processing_failure_reason"]; exists {
		t.Errorf("unexpected failure reason in %v", resp)
	}
	derived, _ := resp["derived_keys"].(map[string]any)
	if derived["thumbnail"] != "derived.jpg" {
		t.Errorf("derived_keys = %v", resp["derived_keys"])
	}
	if stub.gotTenant != "alpha" || stub.gotStatusRec != "ord_1" || stub.gotStatusKey != "fk" {
		t.Errorf("status args tenant=%q rec=%q key=%q", stub.gotTenant, stub.gotStatusRec, stub.gotStatusKey)
	}

	stub.statusResp = uploads.StatusResponse{
		RecordUID:               "ord_1",
		FileKey:                 "fk",
		ProcessingStatus:        uploads.StatusFailed,
		ProcessingFailureReason: uploads.ReasonChecksumMismatch,
	}
	rec = uploadRequest(t, handler, http.MethodGet, "/uploads/status?record_uid=ord_1&file_key=fk", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("failed status = %d, want 200", rec.Code)
	}
	resp = map[string]any{}
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp["processing_failure_reason"] != uploads.ReasonChecksumMismatch {
		t.Errorf("failed resp = %v", resp)
	}
	if rawKeys, ok := resp["derived_keys"].(map[string]any); !ok || len(rawKeys) != 0 {
		t.Errorf("derived_keys = %#v, want empty object", resp["derived_keys"])
	}

	rec = uploadRequest(t, handler, http.MethodGet, "/uploads/status?record_uid=ord_1", "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing params status = %d, want 400", rec.Code)
	}
	stub.statusErr = uploads.ErrUploadNotFound
	rec = uploadRequest(t, handler, http.MethodGet, "/uploads/status?record_uid=ord_1&file_key=other", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("not found status = %d, want 404", rec.Code)
	}
}

func TestUploadEndpointsRequireAuth(t *testing.T) {
	handler := newUploadTestHandler(&stubUploader{})
	for _, tc := range []struct{ method, target, body string }{
		{http.MethodPost, "/uploads/authorize", "{}"},
		{http.MethodPost, "/uploads/confirm", "{}"},
		{http.MethodGet, "/uploads/status?record_uid=o&file_key=k", ""},
	} {
		req := httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s %s status = %d, want 401", tc.method, tc.target, rec.Code)
		}
	}
}

func TestUploadInvalidJSONAndOversizedBody(t *testing.T) {
	stub := &stubUploader{}
	handler := newUploadTestHandler(stub)
	rec := uploadRequest(t, handler, http.MethodPost, "/uploads/authorize", `{"record_uid":`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid json status = %d, want 400", rec.Code)
	}
	big := strings.Repeat("a", uploads.MaxBodyBytes+10)
	rec = uploadRequest(t, handler, http.MethodPost, "/uploads/authorize", big)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized status = %d, want 413", rec.Code)
	}
	if stub.authorizeCall != 0 {
		t.Errorf("authorize called %d times, want 0", stub.authorizeCall)
	}
	var resp map[string]string
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp["code"] != "PAYLOAD_TOO_LARGE" {
		t.Errorf("oversized code = %q", resp["code"])
	}
}
