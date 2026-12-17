package httpapi

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/auth"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/uploads"
)

// Uploader executes upload authorization, confirmation, and status reads for
// a validated caller.
type Uploader interface {
	Authorize(ctx context.Context, tenantID string, req uploads.AuthorizeRequest) (uploads.AuthorizeResponse, error)
	Confirm(ctx context.Context, tenantID string, req uploads.ConfirmRequest) (uploads.ConfirmResponse, error)
	Status(ctx context.Context, tenantID, recordUID, fileKey string) (uploads.StatusResponse, error)
}

type uploadDTO struct {
	FileKey      string `json:"file_key"`
	UploadURL    string `json:"upload_url"`
	ExpiresAt    string `json:"expires_at"`
	MaxSizeBytes int64  `json:"max_size_bytes"`
	ContentType  string `json:"content_type"`
}

type authorizeResponseDTO struct {
	Uploads []uploadDTO `json:"uploads"`
}

type confirmResponseDTO struct {
	RecordUID        string `json:"record_uid"`
	FileKey          string `json:"file_key"`
	ProcessingStatus string `json:"processing_status"`
}

type uploadStatusResponseDTO struct {
	RecordUID               string            `json:"record_uid"`
	FileKey                 string            `json:"file_key"`
	ProcessingStatus        string            `json:"processing_status"`
	ProcessingFailureReason string            `json:"processing_failure_reason,omitempty"`
	DerivedKeys             map[string]string `json:"derived_keys"`
}

type uploadValidationErrorDTO struct {
	Code    string `json:"code"`
	Reason  string `json:"reason"`
	FileKey string `json:"file_key,omitempty"`
}

func authorizeUploadHandler(uploader Uploader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		claims, ok := auth.ClaimsFromContext(r.Context())
		if !ok {
			writeErrorCode(w, http.StatusUnauthorized, "UNAUTHENTICATED")
			return
		}
		body, ok := readUploadBody(w, r)
		if !ok {
			return
		}
		req, err := uploads.ParseAuthorizeRequest(body)
		if err != nil {
			writeUploadError(w, err)
			return
		}
		if uploader == nil {
			writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
			return
		}
		resp, err := uploader.Authorize(r.Context(), claims.Tenant, req)
		if err != nil {
			writeUploadError(w, err)
			return
		}
		items := make([]uploadDTO, 0, len(resp.Uploads))
		for _, item := range resp.Uploads {
			items = append(items, uploadDTO{
				FileKey:      item.FileKey,
				UploadURL:    item.UploadURL,
				ExpiresAt:    uploads.FormatTimestamp(item.ExpiresAt),
				MaxSizeBytes: item.MaxSizeBytes,
				ContentType:  item.ContentType,
			})
		}
		writeJSON(w, http.StatusCreated, authorizeResponseDTO{Uploads: items})
	}
}

func confirmUploadHandler(uploader Uploader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		claims, ok := auth.ClaimsFromContext(r.Context())
		if !ok {
			writeErrorCode(w, http.StatusUnauthorized, "UNAUTHENTICATED")
			return
		}
		body, ok := readUploadBody(w, r)
		if !ok {
			return
		}
		req, err := uploads.ParseConfirmRequest(body)
		if err != nil {
			writeUploadError(w, err)
			return
		}
		if uploader == nil {
			writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
			return
		}
		resp, err := uploader.Confirm(r.Context(), claims.Tenant, req)
		if err != nil {
			writeUploadError(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, confirmResponseDTO{
			RecordUID:        resp.RecordUID,
			FileKey:          resp.FileKey,
			ProcessingStatus: resp.ProcessingStatus,
		})
	}
}

func uploadStatusHandler(uploader Uploader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		claims, ok := auth.ClaimsFromContext(r.Context())
		if !ok {
			writeErrorCode(w, http.StatusUnauthorized, "UNAUTHENTICATED")
			return
		}
		recordUID := r.URL.Query().Get("record_uid")
		fileKey := r.URL.Query().Get("file_key")
		if recordUID == "" || fileKey == "" {
			writeErrorCode(w, http.StatusBadRequest, "INVALID_REQUEST")
			return
		}
		if uploader == nil {
			writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
			return
		}
		resp, err := uploader.Status(r.Context(), claims.Tenant, recordUID, fileKey)
		if err != nil {
			writeUploadError(w, err)
			return
		}
		derived := resp.DerivedKeys
		if derived == nil {
			derived = map[string]string{}
		}
		writeJSON(w, http.StatusOK, uploadStatusResponseDTO{
			RecordUID:               resp.RecordUID,
			FileKey:                 resp.FileKey,
			ProcessingStatus:        resp.ProcessingStatus,
			ProcessingFailureReason: resp.ProcessingFailureReason,
			DerivedKeys:             derived,
		})
	}
}

func readUploadBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, uploads.MaxBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeErrorCode(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE")
			return nil, false
		}
		writeErrorCode(w, http.StatusBadRequest, "INVALID_REQUEST")
		return nil, false
	}
	return body, true
}

func writeUploadError(w http.ResponseWriter, err error) {
	var validation *uploads.ValidationError
	switch {
	case errors.Is(err, uploads.ErrInvalidRequest):
		writeErrorCode(w, http.StatusBadRequest, "INVALID_REQUEST")
	case errors.Is(err, uploads.ErrRecordNotFound):
		writeErrorCode(w, http.StatusNotFound, "RECORD_NOT_FOUND")
	case errors.Is(err, uploads.ErrUploadNotFound):
		writeErrorCode(w, http.StatusNotFound, "UPLOAD_NOT_FOUND")
	case errors.As(err, &validation):
		writeJSON(w, http.StatusUnprocessableEntity, uploadValidationErrorDTO{
			Code:    "UPLOAD_VALIDATION_FAILED",
			Reason:  validation.Reason,
			FileKey: validation.FileKey,
		})
	case errors.Is(err, uploads.ErrDependencyUnavailable):
		slog.Error("upload dependency unavailable", "error", err)
		writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
	default:
		slog.Error("upload request failed", "error", err)
		writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
	}
}
