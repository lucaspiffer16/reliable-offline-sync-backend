// Package syncpush implements two-phase idempotent outbound push sync:
// UID registration, atomic payload commit with optimistic version checks,
// PostgreSQL-authoritative idempotency, and best-effort Redis markers with
// PostgreSQL fallback and reconciliation.
package syncpush

import (
	"errors"
	"fmt"
	"time"
)

const (
	// MaxBatchRecords is the maximum number of records in one commit body.
	MaxBatchRecords = 500
	// MaxBatchUIDs is the maximum number of UIDs in one registration body.
	MaxBatchUIDs = 500
	// MaxBodyBytes is the maximum push request body size (2 MiB).
	MaxBodyBytes = 2 << 20
	// RequestMarkerTTL is the request idempotency marker lifetime.
	RequestMarkerTTL = 24 * time.Hour
	// UIDMarkerTTL is the UID registration marker lifetime.
	UIDMarkerTTL = 24 * time.Hour
	// SyncedMarkerTTL is the short-lived synced UID marker lifetime.
	SyncedMarkerTTL = 7 * 24 * time.Hour
	// inProgressMarkerTTL bounds a crashed in-progress request marker so
	// retries are not blocked for the full request TTL.
	inProgressMarkerTTL = 60 * time.Second
	// TimeFormat is UTC RFC 3339 with microsecond precision and a Z suffix.
	TimeFormat = "2006-01-02T15:04:05.000000Z"
)

const (
	// StatusAccepted marks a UID eligible for phase 2 commit.
	StatusAccepted = "accepted"
	// StatusAlreadySynced marks a UID whose canonical order already exists.
	StatusAlreadySynced = "already_synced"
	// StatusRejected marks a UID rejected during registration.
	StatusRejected = "rejected"
	// ReasonUIDDeleted marks a UID present in tombstones.
	ReasonUIDDeleted = "UID_DELETED"
	// ReasonUIDRejected marks an otherwise invalid or unauthorized UID.
	ReasonUIDRejected = "UID_REJECTED"
	// CommitStatusCommitted is the first successful commit response status.
	CommitStatusCommitted = "committed"
	// CommitStatusReplayed is the idempotent replay response status.
	CommitStatusReplayed = "replayed"
	// ConflictReasonDeleted marks a commit against a tombstoned UID.
	ConflictReasonDeleted = "RECORD_DELETED"
	// ConflictReasonVersion marks a stale record version.
	ConflictReasonVersion = "VERSION_CONFLICT"
	// ConflictReasonMissingBase marks an update sent for a missing record.
	ConflictReasonMissingBase = "MISSING_BASE_VERSION"
)

var (
	// ErrInvalidRequest maps to 400 INVALID_REQUEST.
	ErrInvalidRequest = errors.New("invalid request")
	// ErrIdempotencyKeyReused maps to 422 IDEMPOTENCY_KEY_REUSED.
	ErrIdempotencyKeyReused = errors.New("idempotency key reused with different payload")
	// ErrRequestInProgress maps to 409 REQUEST_IN_PROGRESS.
	ErrRequestInProgress = errors.New("request in progress")
)

// UidNotRegisteredError maps to 422 UID_NOT_REGISTERED with the offending UID.
type UidNotRegisteredError struct {
	UID string
}

func (e *UidNotRegisteredError) Error() string {
	return fmt.Sprintf("uid %q has no valid accepted registration", e.UID)
}

// ConflictRecord is the current canonical record returned with a conflict.
type ConflictRecord struct {
	UID     string `json:"uid"`
	Version int64  `json:"version"`
	Status  string `json:"status"`
}

// Conflict describes one record conflict inside a rejected commit batch.
type Conflict struct {
	UID             string          `json:"uid"`
	ExpectedVersion int64           `json:"expected_version"`
	ReceivedVersion int64           `json:"received_version"`
	Reason          string          `json:"reason"`
	CurrentRecord   *ConflictRecord `json:"current_record"`
}

// ConflictError maps to 409 VERSION_CONFLICT and rolls back the whole batch.
type ConflictError struct {
	Conflicts []Conflict
}

func (e *ConflictError) Error() string {
	if len(e.Conflicts) == 0 {
		return "version conflict"
	}
	first := e.Conflicts[0]
	return fmt.Sprintf("conflict on uid %q: %s", first.UID, first.Reason)
}

// RegisterRequest is a validated POST /sync/batches/register body.
type RegisterRequest struct {
	RequestID string
	DeviceID  string
	UIDs      []string
}

// UIDResult is one per-UID registration outcome.
type UIDResult struct {
	UID    string `json:"uid"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

// RegisterResponse is the phase 1 response.
type RegisterResponse struct {
	RequestID string
	Results   []UIDResult
	ExpiresAt time.Time
}

// CommitRecord is one record in a commit batch.
type CommitRecord struct {
	UID     string
	Version int64
	Status  string
	Payload []byte
}

// CommitRequest is a validated POST /sync/batches/commit body.
type CommitRequest struct {
	RequestID string
	Records   []CommitRecord
}

// CommitResponse is the phase 2 response.
type CommitResponse struct {
	RequestID         string
	Status            string
	CommittedUIDs     []string
	AlreadySyncedUIDs []string
}

// FormatTimestamp renders a timestamp in the slice's canonical wire format.
func FormatTimestamp(t time.Time) string {
	return t.UTC().Format(TimeFormat)
}

// ParseTimestamp parses an RFC 3339 timestamp into UTC.
func ParseTimestamp(raw string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, err
	}
	return parsed.UTC(), nil
}
