// Package uploads implements presigned upload authorization, confirmation
// validation, status reads, and immutable attachment binding.
package uploads

import (
	"errors"
	"fmt"
	"time"
)

const (
	// MaxFiles is the maximum files per upload authorization request.
	MaxFiles = 5
	// MaxFileBytes is the maximum size of one original image (5 MiB).
	MaxFileBytes int64 = 5 * 1024 * 1024
	// MaxBodyBytes is the maximum upload control-plane request body (2 MiB).
	MaxBodyBytes = 2 << 20
	// AuthorizationTTL is the presigned URL and authorization lifetime.
	AuthorizationTTL = 10 * time.Minute
	// UploadMarkerTTL is the Redis upload confirmation marker lifetime.
	UploadMarkerTTL = 24 * time.Hour
	// TimeFormat is UTC RFC 3339 with microsecond precision and a Z suffix.
	TimeFormat = "2006-01-02T15:04:05.000000Z"
)

const (
	// StatusAuthorized is the initial untrusted asset state.
	StatusAuthorized = "authorized"
	// StatusValidated marks a confirmed upload waiting for processing.
	StatusValidated = "validated"
	// StatusProcessing marks an asset a worker has started.
	StatusProcessing = "processing"
	// StatusReady marks an asset whose thumbnail was stored and recorded.
	StatusReady = "ready"
	// StatusFailed marks a terminal failure.
	StatusFailed = "failed"
)

const (
	// ReasonTooManyFiles rejects authorizations above the per-request file cap.
	ReasonTooManyFiles = "TOO_MANY_FILES"
	// ReasonMIMETypeNotAllowed rejects unsupported content types.
	ReasonMIMETypeNotAllowed = "MIME_TYPE_NOT_ALLOWED"
	// ReasonFileTooLarge rejects zero, negative, or over-limit sizes.
	ReasonFileTooLarge = "FILE_TOO_LARGE"
	// ReasonInvalidChecksum rejects malformed checksum syntax.
	ReasonInvalidChecksum = "INVALID_CHECKSUM"
	// ReasonAuthorizationExpired rejects confirmation after the authorization TTL.
	ReasonAuthorizationExpired = "AUTHORIZATION_EXPIRED"
	// ReasonObjectNotFound rejects confirmation when the object is absent.
	ReasonObjectNotFound = "OBJECT_NOT_FOUND"
	// ReasonSizeMismatch rejects actual sizes that differ from the authorized size.
	ReasonSizeMismatch = "SIZE_MISMATCH"
	// ReasonChecksumMismatch rejects checksum mismatches.
	ReasonChecksumMismatch = "CHECKSUM_MISMATCH"
	// ReasonValidationFailed is the fallback for a recorded validation failure
	// with no stored reason.
	ReasonValidationFailed = "VALIDATION_FAILED"
)

var (
	// ErrInvalidRequest maps to 400 INVALID_REQUEST.
	ErrInvalidRequest = errors.New("invalid request")
	// ErrRecordNotFound maps to 404 RECORD_NOT_FOUND.
	ErrRecordNotFound = errors.New("record not found")
	// ErrUploadNotFound maps to 404 UPLOAD_NOT_FOUND.
	ErrUploadNotFound = errors.New("upload not found")
	// ErrDependencyUnavailable maps to 503 DEPENDENCY_UNAVAILABLE.
	ErrDependencyUnavailable = errors.New("dependency unavailable")
)

// ValidationError maps to 422 UPLOAD_VALIDATION_FAILED with a reason and,
// for confirm/status lookups, the offending file key.
type ValidationError struct {
	Reason  string
	FileKey string
}

func (e *ValidationError) Error() string {
	if e.FileKey != "" {
		return fmt.Sprintf("upload validation failed for %q: %s", e.FileKey, e.Reason)
	}
	return fmt.Sprintf("upload validation failed: %s", e.Reason)
}

// AuthorizeFile is one requested upload file.
type AuthorizeFile struct {
	Name        string
	ContentType string
	SizeBytes   int64
	Checksum    *string
}

// AuthorizeRequest is a validated POST /uploads/authorize body.
type AuthorizeRequest struct {
	RecordUID string
	Files     []AuthorizeFile
}

// AuthorizedUpload describes one issued presigned PUT.
type AuthorizedUpload struct {
	FileKey      string
	UploadURL    string
	ExpiresAt    time.Time
	MaxSizeBytes int64
	ContentType  string
}

// AuthorizeResponse is the POST /uploads/authorize response.
type AuthorizeResponse struct {
	Uploads []AuthorizedUpload
}

// ConfirmRequest is a validated POST /uploads/confirm body. Checksum is empty
// when absent.
type ConfirmRequest struct {
	RecordUID string
	FileKey   string
	Checksum  string
}

// ConfirmResponse is the POST /uploads/confirm response.
type ConfirmResponse struct {
	RecordUID        string
	FileKey          string
	ProcessingStatus string
}

// StatusResponse is the GET /uploads/status response.
type StatusResponse struct {
	RecordUID               string
	FileKey                 string
	ProcessingStatus        string
	ProcessingFailureReason string
	DerivedKeys             map[string]string
}

// FormatTimestamp renders a timestamp in the slice's canonical wire format.
func FormatTimestamp(t time.Time) string {
	return t.UTC().Format(TimeFormat)
}
