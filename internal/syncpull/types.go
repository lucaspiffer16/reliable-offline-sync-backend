// Package syncpull implements cursor-based pull sync and full-resync snapshot
// reads against the tenant PostgreSQL schema, plus their stateless page
// tokens and query validation.
package syncpull

import (
	"errors"
	"fmt"
	"time"
)

const (
	// DefaultLimit is the default per-collection page size.
	DefaultLimit = 100
	// MaxLimit is the maximum per-collection page size.
	MaxLimit = 500
	// DefaultRetentionDays is the tombstone retention default from ADR 0010.
	DefaultRetentionDays = 90
	// DefaultRetention is the tombstone retention window.
	DefaultRetention = DefaultRetentionDays * 24 * time.Hour
	// OverlapWindow is the fixed overlap before since from ADR 0013.
	OverlapWindow = 60 * time.Second
	// PageTokenTTL bounds page token lifetime.
	PageTokenTTL = 15 * time.Minute
	// FutureCursorSkew is the allowed future skew for client-supplied since.
	FutureCursorSkew = 5 * time.Second
	// TimeFormat is UTC RFC 3339 with microsecond precision and a Z suffix.
	TimeFormat = "2006-01-02T15:04:05.000000Z"
)

var (
	// ErrInvalidRequest maps to 400 INVALID_REQUEST.
	ErrInvalidRequest = errors.New("invalid request")
	// ErrInvalidPageToken maps to 400 INVALID_PAGE_TOKEN.
	ErrInvalidPageToken = errors.New("invalid page token")
)

// ResyncRequiredError maps to 410 RESYNC_REQUIRED.
type ResyncRequiredError struct {
	RetentionDays int
}

func (e *ResyncRequiredError) Error() string {
	return fmt.Sprintf("cursor predates %d-day tombstone retention", e.RetentionDays)
}

// Record is a live canonical order returned by pull sync or snapshot.
type Record struct {
	UID       string
	Version   int64
	Status    string
	Payload   []byte
	UpdatedAt time.Time
}

// Tombstone is an explicit deletion marker returned by pull sync.
type Tombstone struct {
	UID       string
	DeletedAt time.Time
}

// PullPage is the result of one incremental pull request.
type PullPage struct {
	Cursor        time.Time
	Records       []Record
	Tombstones    []Tombstone
	HasMore       bool
	NextPageToken string
}

// SnapshotPage is the result of one full-resync snapshot page.
type SnapshotPage struct {
	Cursor        time.Time
	Records       []Record
	HasMore       bool
	NextPageToken string
}

// PullQuery is a validated GET /sync query.
type PullQuery struct {
	PageToken string
	Since     time.Time
	Limit     int
}

// SnapshotQuery is a validated GET /sync/snapshot query.
type SnapshotQuery struct {
	PageToken string
	Limit     int
}

// ParseTimestamp parses an RFC 3339 cursor or timestamp into UTC.
func ParseTimestamp(raw string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, err
	}
	return parsed.UTC(), nil
}

// FormatTimestamp renders a timestamp as UTC RFC 3339 with microsecond
// precision and a Z suffix.
func FormatTimestamp(t time.Time) string {
	return t.UTC().Format(TimeFormat)
}
