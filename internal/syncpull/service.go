package syncpull

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
)

// Service executes cursor-based pull sync and snapshot reads against the
// tenant PostgreSQL schema.
type Service struct {
	pool          *pgxpool.Pool
	codec         *TokenCodec
	retention     time.Duration
	retentionDays int
}

// NewService creates a pull sync service using the shared PostgreSQL pool and
// page token secret.
func NewService(pool *pgxpool.Pool, secret []byte) *Service {
	return &Service{
		pool:          pool,
		codec:         NewTokenCodec(secret),
		retention:     DefaultRetention,
		retentionDays: DefaultRetentionDays,
	}
}

type pullState struct {
	tenantID      string
	subject       string
	cursor        time.Time
	low           time.Time
	limit         int
	recordsPos    position
	tombstonesPos position
}

// Pull executes GET /sync for the authenticated subject and tenant.
func (s *Service) Pull(ctx context.Context, subject, tenantID string, q PullQuery) (PullPage, error) {
	if q.PageToken != "" {
		return s.pullFromToken(ctx, subject, tenantID, q.PageToken)
	}
	if q.Limit < 1 || q.Limit > MaxLimit {
		return PullPage{}, ErrInvalidRequest
	}
	var page PullPage
	err := postgres.TenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		dbNow, err := queryNow(ctx, tx)
		if err != nil {
			return err
		}
		low, err := validateSince(q.Since, dbNow, s.retention, s.retentionDays)
		if err != nil {
			return err
		}
		state := &pullState{
			tenantID: tenantID,
			subject:  subject,
			cursor:   dbNow,
			low:      low,
			limit:    q.Limit,
		}
		page, err = s.fetchPullPage(ctx, tx, state, dbNow)
		return err
	})
	if err != nil {
		return PullPage{}, err
	}
	return page, nil
}

func (s *Service) pullFromToken(ctx context.Context, subject, tenantID, token string) (PullPage, error) {
	data, err := s.codec.open(token)
	if err != nil {
		return PullPage{}, err
	}
	if data.Mode != modePull || data.Tenant != tenantID || data.Subject != subject || data.LowMicro == nil {
		return PullPage{}, ErrInvalidPageToken
	}
	var page PullPage
	err = postgres.TenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		dbNow, err := queryNow(ctx, tx)
		if err != nil {
			return err
		}
		if err := validateToken(data, modePull, tenantID, subject, dbNow, s.retention); err != nil {
			return err
		}
		state := &pullState{
			tenantID:      tenantID,
			subject:       subject,
			cursor:        time.UnixMicro(data.CursorMicro).UTC(),
			low:           time.UnixMicro(*data.LowMicro).UTC(),
			limit:         data.Limit,
			recordsPos:    data.Records,
			tombstonesPos: data.Tombstones,
		}
		page, err = s.fetchPullPage(ctx, tx, state, dbNow)
		return err
	})
	if err != nil {
		return PullPage{}, err
	}
	return page, nil
}

func (s *Service) fetchPullPage(ctx context.Context, tx pgx.Tx, state *pullState, dbNow time.Time) (PullPage, error) {
	var (
		records     = []Record{}
		tombstones  = []Tombstone{}
		recordsMore bool
		tombMore    bool
	)
	if !state.recordsPos.Done {
		var err error
		records, recordsMore, err = queryRecordsWindow(ctx, tx, state.low, state.cursor, state.recordsPos, state.limit)
		if err != nil {
			return PullPage{}, fmt.Errorf("query orders window: %w", err)
		}
		state.recordsPos = recordPosition(records, recordsMore)
	}
	if !state.tombstonesPos.Done {
		var err error
		tombstones, tombMore, err = queryTombstonesWindow(ctx, tx, state.low, state.cursor, state.tombstonesPos, state.limit)
		if err != nil {
			return PullPage{}, fmt.Errorf("query tombstones window: %w", err)
		}
		state.tombstonesPos = tombstonePosition(tombstones, tombMore)
	}

	hasMore := recordsMore || tombMore
	page := PullPage{
		Cursor:     state.cursor,
		Records:    records,
		Tombstones: tombstones,
		HasMore:    hasMore,
	}
	if hasMore {
		token, err := s.sealPullToken(state, dbNow)
		if err != nil {
			return PullPage{}, fmt.Errorf("seal page token: %w", err)
		}
		page.NextPageToken = token
	}
	return page, nil
}

type snapshotState struct {
	tenantID   string
	subject    string
	cursor     time.Time
	limit      int
	recordsPos position
}

// Snapshot executes GET /sync/snapshot for the authenticated subject and
// tenant. Only live records are returned; tombstones never appear.
func (s *Service) Snapshot(ctx context.Context, subject, tenantID string, q SnapshotQuery) (SnapshotPage, error) {
	if q.PageToken != "" {
		return s.snapshotFromToken(ctx, subject, tenantID, q.PageToken)
	}
	if q.Limit < 1 || q.Limit > MaxLimit {
		return SnapshotPage{}, ErrInvalidRequest
	}
	var page SnapshotPage
	err := postgres.TenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		dbNow, err := queryNow(ctx, tx)
		if err != nil {
			return err
		}
		state := &snapshotState{
			tenantID: tenantID,
			subject:  subject,
			cursor:   dbNow,
			limit:    q.Limit,
		}
		page, err = s.fetchSnapshotPage(ctx, tx, state, dbNow)
		return err
	})
	if err != nil {
		return SnapshotPage{}, err
	}
	return page, nil
}

func (s *Service) snapshotFromToken(ctx context.Context, subject, tenantID, token string) (SnapshotPage, error) {
	data, err := s.codec.open(token)
	if err != nil {
		return SnapshotPage{}, err
	}
	if data.Mode != modeSnapshot || data.Tenant != tenantID || data.Subject != subject {
		return SnapshotPage{}, ErrInvalidPageToken
	}
	var page SnapshotPage
	err = postgres.TenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		dbNow, err := queryNow(ctx, tx)
		if err != nil {
			return err
		}
		if err := validateToken(data, modeSnapshot, tenantID, subject, dbNow, s.retention); err != nil {
			return err
		}
		state := &snapshotState{
			tenantID:   tenantID,
			subject:    subject,
			cursor:     time.UnixMicro(data.CursorMicro).UTC(),
			limit:      data.Limit,
			recordsPos: data.Records,
		}
		page, err = s.fetchSnapshotPage(ctx, tx, state, dbNow)
		return err
	})
	if err != nil {
		return SnapshotPage{}, err
	}
	return page, nil
}

func (s *Service) fetchSnapshotPage(ctx context.Context, tx pgx.Tx, state *snapshotState, dbNow time.Time) (SnapshotPage, error) {
	records := []Record{}
	more := false
	if !state.recordsPos.Done {
		var err error
		records, more, err = querySnapshotRecords(ctx, tx, state.cursor, state.recordsPos, state.limit)
		if err != nil {
			return SnapshotPage{}, fmt.Errorf("query snapshot records: %w", err)
		}
		state.recordsPos = recordPosition(records, more)
	}
	page := SnapshotPage{
		Cursor:  state.cursor,
		Records: records,
		HasMore: more,
	}
	if more {
		token, err := s.sealSnapshotToken(state, dbNow)
		if err != nil {
			return SnapshotPage{}, fmt.Errorf("seal page token: %w", err)
		}
		page.NextPageToken = token
	}
	return page, nil
}

func (s *Service) sealPullToken(state *pullState, issuedAt time.Time) (string, error) {
	lowMicro := state.low.UnixMicro()
	return s.codec.seal(tokenData{
		Version:     tokenVersion,
		Mode:        modePull,
		Tenant:      state.tenantID,
		Subject:     state.subject,
		CursorMicro: state.cursor.UnixMicro(),
		LowMicro:    &lowMicro,
		Limit:       state.limit,
		ExpiryMicro: issuedAt.Add(PageTokenTTL).UnixMicro(),
		Records:     state.recordsPos,
		Tombstones:  state.tombstonesPos,
	})
}

func (s *Service) sealSnapshotToken(state *snapshotState, issuedAt time.Time) (string, error) {
	return s.codec.seal(tokenData{
		Version:     tokenVersion,
		Mode:        modeSnapshot,
		Tenant:      state.tenantID,
		Subject:     state.subject,
		CursorMicro: state.cursor.UnixMicro(),
		Limit:       state.limit,
		ExpiryMicro: issuedAt.Add(PageTokenTTL).UnixMicro(),
		Records:     state.recordsPos,
	})
}

func queryNow(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("capture sync cursor: %w", err)
	}
	return now.UTC(), nil
}

func recordPosition(records []Record, more bool) position {
	if !more {
		return position{Done: true}
	}
	last := records[len(records)-1]
	return position{TimeMicro: last.UpdatedAt.UTC().UnixMicro(), UID: last.UID}
}

func tombstonePosition(tombstones []Tombstone, more bool) position {
	if !more {
		return position{Done: true}
	}
	last := tombstones[len(tombstones)-1]
	return position{TimeMicro: last.DeletedAt.UTC().UnixMicro(), UID: last.UID}
}

func queryRecordsWindow(ctx context.Context, tx pgx.Tx, low, cursor time.Time, pos position, limit int) ([]Record, bool, error) {
	rows, err := tx.Query(ctx, `
		SELECT uid, version, status, payload::text, updated_at
		FROM orders
		WHERE updated_at > $1
		  AND updated_at <= $2
		  AND (updated_at, uid) > ($3, $4)
		ORDER BY updated_at, uid
		LIMIT $5`,
		low, cursor, time.UnixMicro(pos.TimeMicro).UTC(), pos.UID, limit+1)
	if err != nil {
		return nil, false, err
	}
	return scanRecords(rows, limit)
}

func querySnapshotRecords(ctx context.Context, tx pgx.Tx, cursor time.Time, pos position, limit int) ([]Record, bool, error) {
	rows, err := tx.Query(ctx, `
		SELECT uid, version, status, payload::text, updated_at
		FROM orders
		WHERE updated_at <= $1
		  AND (updated_at, uid) > ($2, $3)
		ORDER BY updated_at, uid
		LIMIT $4`,
		cursor, time.UnixMicro(pos.TimeMicro).UTC(), pos.UID, limit+1)
	if err != nil {
		return nil, false, err
	}
	return scanRecords(rows, limit)
}

func scanRecords(rows pgx.Rows, limit int) ([]Record, bool, error) {
	defer rows.Close()
	records := make([]Record, 0, limit)
	for rows.Next() {
		var record Record
		var payload string
		if err := rows.Scan(&record.UID, &record.Version, &record.Status, &payload, &record.UpdatedAt); err != nil {
			return nil, false, err
		}
		record.Payload = []byte(payload)
		record.UpdatedAt = record.UpdatedAt.UTC()
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	more := false
	if len(records) > limit {
		records = records[:limit]
		more = true
	}
	return records, more, nil
}

func queryTombstonesWindow(ctx context.Context, tx pgx.Tx, low, cursor time.Time, pos position, limit int) ([]Tombstone, bool, error) {
	rows, err := tx.Query(ctx, `
		SELECT uid, deleted_at
		FROM tombstones
		WHERE deleted_at > $1
		  AND deleted_at <= $2
		  AND (deleted_at, uid) > ($3, $4)
		ORDER BY deleted_at, uid
		LIMIT $5`,
		low, cursor, time.UnixMicro(pos.TimeMicro).UTC(), pos.UID, limit+1)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	tombstones := make([]Tombstone, 0, limit)
	for rows.Next() {
		var tombstone Tombstone
		if err := rows.Scan(&tombstone.UID, &tombstone.DeletedAt); err != nil {
			return nil, false, err
		}
		tombstone.DeletedAt = tombstone.DeletedAt.UTC()
		tombstones = append(tombstones, tombstone)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	more := false
	if len(tombstones) > limit {
		tombstones = tombstones[:limit]
		more = true
	}
	return tombstones, more, nil
}
