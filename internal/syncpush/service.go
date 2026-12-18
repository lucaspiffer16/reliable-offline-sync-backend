package syncpush

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
)

// Service implements two-phase idempotent push sync against the tenant
// PostgreSQL schema with best-effort Redis markers.
type Service struct {
	pool    *pgxpool.Pool
	markers *markerStore
	metrics *metrics.Metrics
}

// NewService creates a push sync service. A nil Redis client disables Redis
// markers and uses PostgreSQL fallback behavior for every request.
func NewService(pool *pgxpool.Pool, client *goredis.Client) *Service {
	return &Service{pool: pool, markers: newMarkerStore(client)}
}

// SetMetrics attaches observability recorders to the service. A nil recorder
// disables metric updates.
func (s *Service) SetMetrics(m *metrics.Metrics) {
	s.metrics = m
}

type registerStored struct {
	RequestID string      `json:"request_id"`
	Results   []UIDResult `json:"results"`
	ExpiresAt string      `json:"expires_at"`
}

func encodeRegisterResponse(resp RegisterResponse) ([]byte, error) {
	results := resp.Results
	if results == nil {
		results = []UIDResult{}
	}
	return json.Marshal(registerStored{
		RequestID: resp.RequestID,
		Results:   results,
		ExpiresAt: FormatTimestamp(resp.ExpiresAt),
	})
}

func decodeRegisterResponse(raw []byte) (RegisterResponse, error) {
	var stored registerStored
	if err := json.Unmarshal(raw, &stored); err != nil {
		return RegisterResponse{}, err
	}
	if stored.RequestID == "" {
		return RegisterResponse{}, errors.New("stored register result missing request_id")
	}
	expiresAt, err := ParseTimestamp(stored.ExpiresAt)
	if err != nil {
		return RegisterResponse{}, fmt.Errorf("stored register expires_at: %w", err)
	}
	results := stored.Results
	if results == nil {
		results = []UIDResult{}
	}
	return RegisterResponse{RequestID: stored.RequestID, Results: results, ExpiresAt: expiresAt}, nil
}

// Register executes phase 1 UID registration.
func (s *Service) Register(ctx context.Context, tenantID string, req RegisterRequest, fingerprint string) (RegisterResponse, error) {
	redisOK := s.markers != nil
	var acquired bool
	if redisOK {
		outcome, stored, err := s.markers.begin(ctx, tenantID, req.RequestID, opRegister, fingerprint)
		if err != nil {
			redisOK = false
			slog.Warn("redis unavailable during register; using postgres fallback",
				"tenant", tenantID, "request_id", req.RequestID, "error", err)
		} else {
			switch outcome {
			case beginReplay:
				resp, err := decodeRegisterResponse(stored)
				if err == nil {
					return resp, nil
				}
				slog.Warn("stored register marker unreadable; recomputing",
					"tenant", tenantID, "request_id", req.RequestID, "error", err)
			case beginMismatch:
				return RegisterResponse{}, ErrIdempotencyKeyReused
			case beginInProgress:
				return RegisterResponse{}, ErrRequestInProgress
			case beginAcquired:
				acquired = true
			}
		}
	}

	resp, dbNow, err := s.computeRegister(ctx, tenantID, req)
	if err != nil {
		if acquired {
			_ = s.markers.release(ctx, tenantID, req.RequestID, opRegister, fingerprint)
		}
		return RegisterResponse{}, fmt.Errorf("register batch: %w", err)
	}
	resp.ExpiresAt = dbNow.Add(RequestMarkerTTL)

	if redisOK && s.markers != nil {
		if err := s.cacheRegister(ctx, tenantID, req, fingerprint, resp); err != nil {
			if acquired {
				_ = s.markers.release(ctx, tenantID, req.RequestID, opRegister, fingerprint)
			}
			slog.Warn("cache register markers failed",
				"tenant", tenantID, "request_id", req.RequestID, "error", err)
		}
	}
	return resp, nil
}

func (s *Service) computeRegister(ctx context.Context, tenantID string, req RegisterRequest) (RegisterResponse, time.Time, error) {
	var resp RegisterResponse
	var dbNow time.Time
	err := postgres.TenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		var err error
		dbNow, err = queryNow(ctx, tx)
		if err != nil {
			return err
		}
		tombstones, err := queryUIDSet(ctx, tx, `SELECT uid FROM tombstones WHERE uid = ANY($1)`, req.UIDs)
		if err != nil {
			return fmt.Errorf("query tombstones: %w", err)
		}
		orders, err := queryUIDSet(ctx, tx, `SELECT uid FROM orders WHERE uid = ANY($1)`, req.UIDs)
		if err != nil {
			return fmt.Errorf("query orders: %w", err)
		}
		results := make([]UIDResult, 0, len(req.UIDs))
		for _, uid := range req.UIDs {
			switch {
			case tombstones[uid]:
				results = append(results, UIDResult{UID: uid, Status: StatusRejected, Reason: ReasonUIDDeleted})
			case orders[uid]:
				results = append(results, UIDResult{UID: uid, Status: StatusAlreadySynced})
			default:
				results = append(results, UIDResult{UID: uid, Status: StatusAccepted})
			}
		}
		resp = RegisterResponse{RequestID: req.RequestID, Results: results}
		return nil
	})
	return resp, dbNow, err
}

func (s *Service) cacheRegister(ctx context.Context, tenantID string, req RegisterRequest, fingerprint string, resp RegisterResponse) error {
	raw, err := encodeRegisterResponse(resp)
	if err != nil {
		return err
	}
	markers := make(map[string]uidMarker, len(resp.Results))
	for _, result := range resp.Results {
		markers[result.UID] = uidMarker{
			Status:    result.Status,
			RequestID: req.RequestID,
			Reason:    result.Reason,
			ExpiresAt: FormatTimestamp(resp.ExpiresAt),
		}
	}
	if err := s.markers.setUIDMarkers(ctx, tenantID, markers); err != nil {
		return err
	}
	return s.markers.complete(ctx, tenantID, req.RequestID, opRegister, fingerprint, raw, resp.ExpiresAt)
}

type commitTxOutcome struct {
	response      CommitResponse
	committed     []string
	dbNow         time.Time
	markersUsable bool
}

// Commit executes phase 2 atomic payload commit with optimistic version checks.
func (s *Service) Commit(ctx context.Context, tenantID string, req CommitRequest, fingerprint string) (resp CommitResponse, retErr error) {
	defer func() {
		if s.metrics == nil {
			return
		}
		s.metrics.RecordCommitOutcome(classifyCommitOutcome(resp, retErr))
		var conflictErr *ConflictError
		if errors.As(retErr, &conflictErr) {
			for _, conflict := range conflictErr.Conflicts {
				s.metrics.RecordConflict(conflict.Reason)
			}
		}
	}()

	redisOK := s.markers != nil
	var acquired bool
	if redisOK {
		outcome, stored, err := s.markers.begin(ctx, tenantID, req.RequestID, opCommit, fingerprint)
		if err != nil {
			redisOK = false
			slog.Warn("redis unavailable during commit; using postgres fallback",
				"tenant", tenantID, "request_id", req.RequestID, "error", err)
		} else {
			switch outcome {
			case beginReplay:
				committed, err := decodeCommitStored(stored)
				if err == nil {
					return replayResponse(req.RequestID, committed), nil
				}
				slog.Warn("stored commit marker unreadable; using postgres idempotency",
					"tenant", tenantID, "request_id", req.RequestID, "error", err)
			case beginMismatch:
				return CommitResponse{}, ErrIdempotencyKeyReused
			case beginInProgress:
				return CommitResponse{}, ErrRequestInProgress
			case beginAcquired:
				acquired = true
			}
		}
	}

	s.metrics.RecordPGCommitAttempt()
	out, err := s.commitTx(ctx, tenantID, req, fingerprint, redisOK && s.markers != nil)
	if err != nil {
		if isPGCommitFailure(err) {
			s.metrics.RecordPGCommitFailure()
		}
		if acquired && s.markers != nil {
			_ = s.markers.release(ctx, tenantID, req.RequestID, opCommit, fingerprint)
		}
		var conflictErr *ConflictError
		if errors.As(err, &conflictErr) {
			slog.Warn("sync commit conflict rejected",
				"tenant", tenantID, "request_id", req.RequestID, "conflicts", len(conflictErr.Conflicts))
		}
		return CommitResponse{}, err
	}

	if out.markersUsable && s.markers != nil {
		if err := s.cacheCommit(ctx, tenantID, req.RequestID, fingerprint, out.committed, out.dbNow.Add(RequestMarkerTTL)); err != nil {
			slog.Warn("cache commit markers failed",
				"tenant", tenantID, "request_id", req.RequestID, "error", err)
		}
	}
	return out.response, nil
}

func (s *Service) commitTx(ctx context.Context, tenantID string, req CommitRequest, fingerprint string, markersUsable bool) (commitTxOutcome, error) {
	out := commitTxOutcome{markersUsable: markersUsable}
	err := postgres.TenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx,
			`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
			"sync_commit:"+tenantID+":"+req.RequestID); err != nil {
			return fmt.Errorf("lock sync request: %w", err)
		}
		dbNow, err := queryNow(ctx, tx)
		if err != nil {
			return err
		}
		out.dbNow = dbNow

		storedHash, committedUIDs, found, err := loadSyncRequest(ctx, tx, req.RequestID)
		if err != nil {
			return err
		}
		if found {
			if storedHash != fingerprint {
				return ErrIdempotencyKeyReused
			}
			out.committed = committedUIDs
			out.response = replayResponse(req.RequestID, committedUIDs)
			return nil
		}

		redisFailed, err := s.validateRegistration(ctx, tx, tenantID, req, dbNow, out.markersUsable)
		if redisFailed {
			out.markersUsable = false
		}
		if err != nil {
			return err
		}

		uids := recordUIDs(req)
		current, err := lockOrders(ctx, tx, uids)
		if err != nil {
			return err
		}
		tombstones, err := queryUIDSet(ctx, tx, `SELECT uid FROM tombstones WHERE uid = ANY($1)`, uids)
		if err != nil {
			return fmt.Errorf("query tombstones: %w", err)
		}

		committed := []string{}
		alreadySynced := []string{}
		conflicts := []Conflict{}
		for _, rec := range req.Records {
			if tombstones[rec.UID] {
				conflicts = append(conflicts, Conflict{
					UID:             rec.UID,
					ExpectedVersion: 0,
					ReceivedVersion: rec.Version,
					Reason:          ConflictReasonDeleted,
					CurrentRecord:   nil,
				})
				continue
			}
			cur, exists := current[rec.UID]
			if exists {
				if cur.lastRequestID == req.RequestID {
					alreadySynced = append(alreadySynced, rec.UID)
					continue
				}
				if cur.version == rec.Version {
					if rec.Status != "" {
						_, err = tx.Exec(ctx, `
							UPDATE orders
							SET payload = $2::jsonb, status = $3, version = version + 1,
							    updated_at = now(), last_request_id = $4
							WHERE uid = $1`, rec.UID, string(rec.Payload), rec.Status, req.RequestID)
					} else {
						_, err = tx.Exec(ctx, `
							UPDATE orders
							SET payload = $2::jsonb, version = version + 1,
							    updated_at = now(), last_request_id = $3
							WHERE uid = $1`, rec.UID, string(rec.Payload), req.RequestID)
					}
					if err != nil {
						return fmt.Errorf("update order %q: %w", rec.UID, err)
					}
					committed = append(committed, rec.UID)
					continue
				}
				conflicts = append(conflicts, Conflict{
					UID:             rec.UID,
					ExpectedVersion: cur.version,
					ReceivedVersion: rec.Version,
					Reason:          ConflictReasonVersion,
					CurrentRecord: &ConflictRecord{
						UID:     rec.UID,
						Version: cur.version,
						Status:  cur.status,
					},
				})
				continue
			}
			if rec.Version == 0 {
				status := rec.Status
				if status == "" {
					status = "confirmed"
				}
				_, err = tx.Exec(ctx, `
					INSERT INTO orders (uid, version, status, payload, last_request_id, created_at, updated_at)
					VALUES ($1, 1, $2, $3::jsonb, $4, now(), now())`,
					rec.UID, status, string(rec.Payload), req.RequestID)
				if err != nil {
					return fmt.Errorf("insert order %q: %w", rec.UID, err)
				}
				committed = append(committed, rec.UID)
				continue
			}
			conflicts = append(conflicts, Conflict{
				UID:             rec.UID,
				ExpectedVersion: 0,
				ReceivedVersion: rec.Version,
				Reason:          ConflictReasonMissingBase,
				CurrentRecord:   nil,
			})
		}
		if len(conflicts) > 0 {
			return &ConflictError{Conflicts: conflicts}
		}

		committedJSON, err := json.Marshal(committed)
		if err != nil {
			return fmt.Errorf("encode committed_uids: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO sync_requests (request_id, payload_hash, committed_uids, response_status)
			VALUES ($1, $2, $3::jsonb, 'committed')`,
			req.RequestID, fingerprint, string(committedJSON)); err != nil {
			return fmt.Errorf("insert sync_requests: %w", err)
		}
		out.committed = committed
		out.response = CommitResponse{
			RequestID:         req.RequestID,
			Status:            CommitStatusCommitted,
			CommittedUIDs:     committed,
			AlreadySyncedUIDs: alreadySynced,
		}
		return nil
	})
	if err != nil {
		return commitTxOutcome{}, err
	}
	return out, nil
}

func (s *Service) validateRegistration(ctx context.Context, tx pgx.Tx, tenantID string, req CommitRequest, dbNow time.Time, useMarkers bool) (bool, error) {
	if useMarkers && s.markers != nil {
		uids := recordUIDs(req)
		markers, err := s.markers.getUIDMarkers(ctx, tenantID, uids)
		if err == nil {
			for i, uid := range uids {
				marker := markers[i]
				if marker == nil || marker.Status != StatusAccepted || marker.RequestID != req.RequestID {
					return false, &UidNotRegisteredError{UID: uid}
				}
				expiresAt, parseErr := ParseTimestamp(marker.ExpiresAt)
				if parseErr != nil || !expiresAt.After(dbNow) {
					return false, &UidNotRegisteredError{UID: uid}
				}
			}
			return false, nil
		}
		slog.Warn("redis unavailable during commit registration check; reconstructing from postgres",
			"tenant", tenantID, "request_id", req.RequestID, "error", err)
		return true, validateRegistrationPG(ctx, tx, req)
	}
	return false, validateRegistrationPG(ctx, tx, req)
}

func validateRegistrationPG(ctx context.Context, tx pgx.Tx, req CommitRequest) error {
	uids := recordUIDs(req)
	tombstones, err := queryUIDSet(ctx, tx, `SELECT uid FROM tombstones WHERE uid = ANY($1)`, uids)
	if err != nil {
		return fmt.Errorf("query tombstones: %w", err)
	}
	rows, err := tx.Query(ctx, `SELECT uid, COALESCE(last_request_id, '') FROM orders WHERE uid = ANY($1)`, uids)
	if err != nil {
		return fmt.Errorf("query orders: %w", err)
	}
	defer rows.Close()
	lastRequest := make(map[string]string)
	for rows.Next() {
		var uid, last string
		if err := rows.Scan(&uid, &last); err != nil {
			return err
		}
		lastRequest[uid] = last
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, uid := range uids {
		if tombstones[uid] {
			return &UidNotRegisteredError{UID: uid}
		}
		if last, exists := lastRequest[uid]; exists && last != req.RequestID {
			return &UidNotRegisteredError{UID: uid}
		}
	}
	return nil
}

func (s *Service) cacheCommit(ctx context.Context, tenantID, requestID, fingerprint string, committed []string, expiresAt time.Time) error {
	raw, err := json.Marshal(commitStored{CommittedUIDs: nonNilStrings(committed)})
	if err != nil {
		return err
	}
	if err := s.markers.complete(ctx, tenantID, requestID, opCommit, fingerprint, raw, expiresAt); err != nil {
		return err
	}
	return s.markers.writeSyncedMarkers(ctx, tenantID, committed)
}

func decodeCommitStored(raw []byte) ([]string, error) {
	var stored commitStored
	if err := json.Unmarshal(raw, &stored); err != nil {
		return nil, err
	}
	return nonNilStrings(stored.CommittedUIDs), nil
}

func replayResponse(requestID string, committed []string) CommitResponse {
	return CommitResponse{
		RequestID:         requestID,
		Status:            CommitStatusReplayed,
		CommittedUIDs:     nonNilStrings(committed),
		AlreadySyncedUIDs: []string{},
	}
}

func classifyCommitOutcome(resp CommitResponse, err error) string {
	if err == nil {
		if resp.Status == CommitStatusReplayed {
			return "replayed"
		}
		return "committed"
	}
	var conflictErr *ConflictError
	var notRegistered *UidNotRegisteredError
	switch {
	case errors.As(err, &conflictErr):
		return "conflict"
	case errors.As(err, &notRegistered),
		errors.Is(err, ErrIdempotencyKeyReused),
		errors.Is(err, ErrRequestInProgress),
		errors.Is(err, ErrInvalidRequest):
		return "rejected"
	default:
		return "error"
	}
}

func isPGCommitFailure(err error) bool {
	return err != nil && classifyCommitOutcome(CommitResponse{}, err) == "error"
}

type orderState struct {
	version       int64
	status        string
	lastRequestID string
}

func lockOrders(ctx context.Context, tx pgx.Tx, uids []string) (map[string]orderState, error) {
	rows, err := tx.Query(ctx, `
		SELECT uid, version, status, COALESCE(last_request_id, '')
		FROM orders
		WHERE uid = ANY($1)
		ORDER BY uid
		FOR UPDATE`, uids)
	if err != nil {
		return nil, fmt.Errorf("lock orders: %w", err)
	}
	defer rows.Close()
	orders := make(map[string]orderState, len(uids))
	for rows.Next() {
		var uid string
		var state orderState
		if err := rows.Scan(&uid, &state.version, &state.status, &state.lastRequestID); err != nil {
			return nil, err
		}
		orders[uid] = state
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return orders, nil
}

func loadSyncRequest(ctx context.Context, tx pgx.Tx, requestID string) (string, []string, bool, error) {
	var hash string
	var raw []byte
	err := tx.QueryRow(ctx, `
		SELECT payload_hash, committed_uids::text
		FROM sync_requests
		WHERE request_id = $1`, requestID).Scan(&hash, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil, false, nil
	}
	if err != nil {
		return "", nil, false, fmt.Errorf("query sync_requests: %w", err)
	}
	var committed []string
	if err := json.Unmarshal(raw, &committed); err != nil {
		return "", nil, false, fmt.Errorf("decode committed_uids: %w", err)
	}
	return hash, nonNilStrings(committed), true, nil
}

func queryNow(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("capture server time: %w", err)
	}
	return now.UTC(), nil
}

func queryUIDSet(ctx context.Context, tx pgx.Tx, query string, uids []string) (map[string]bool, error) {
	found, err := queryUIDList(ctx, tx, query, uids)
	if err != nil {
		return nil, err
	}
	set := make(map[string]bool, len(found))
	for _, uid := range found {
		set[uid] = true
	}
	return set, nil
}

func queryUIDList(ctx context.Context, tx pgx.Tx, query string, args ...any) ([]string, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var uids []string
	for rows.Next() {
		var uid string
		if err := rows.Scan(&uid); err != nil {
			return nil, err
		}
		uids = append(uids, uid)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return uids, nil
}

func recordUIDs(req CommitRequest) []string {
	uids := make([]string, len(req.Records))
	for i, record := range req.Records {
		uids[i] = record.UID
	}
	return uids
}

type reconcileRequest struct {
	requestID string
	hash      string
	committed []string
	createdAt time.Time
}

// ReconcileTenant rebuilds missing Redis request markers from sync_requests
// and missing synced-UID markers from orders for one tenant.
func (s *Service) ReconcileTenant(ctx context.Context, tenantID string) error {
	if s.markers == nil {
		return nil
	}
	var dbNow time.Time
	var requests []reconcileRequest
	var orderUIDs []string
	err := postgres.TenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		var err error
		dbNow, err = queryNow(ctx, tx)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT request_id, payload_hash, committed_uids::text, created_at
			FROM sync_requests
			WHERE created_at > $1 AND response_status = 'committed'
			ORDER BY created_at`, dbNow.Add(-RequestMarkerTTL))
		if err != nil {
			return fmt.Errorf("query sync_requests: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var item reconcileRequest
			var raw []byte
			if err := rows.Scan(&item.requestID, &item.hash, &raw, &item.createdAt); err != nil {
				return err
			}
			var committed []string
			if err := json.Unmarshal(raw, &committed); err != nil {
				return fmt.Errorf("decode committed_uids for %q: %w", item.requestID, err)
			}
			item.committed = nonNilStrings(committed)
			item.createdAt = item.createdAt.UTC()
			requests = append(requests, item)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		orderUIDs, err = queryUIDList(ctx, tx, `SELECT uid FROM orders ORDER BY uid`)
		if err != nil {
			return fmt.Errorf("query orders: %w", err)
		}
		return nil
	})
	if err != nil {
		s.metrics.RecordReconciliationError()
		return fmt.Errorf("reconcile tenant %q: %w", tenantID, err)
	}
	missing := 0
	for _, item := range requests {
		expiresAt := item.createdAt.Add(RequestMarkerTTL)
		inserted, err := s.markers.ensureCommitMarker(ctx, tenantID, item.requestID, item.hash, item.committed, expiresAt, expiresAt.Sub(dbNow))
		if err != nil {
			s.metrics.RecordReconciliationError()
			return fmt.Errorf("rebuild request marker %q: %w", item.requestID, err)
		}
		if inserted {
			missing++
		}
	}
	missingSynced, err := s.markers.ensureSyncedMarkers(ctx, tenantID, orderUIDs)
	if err != nil {
		s.metrics.RecordReconciliationError()
		return fmt.Errorf("rebuild synced markers: %w", err)
	}
	missing += missingSynced
	s.metrics.RecordReconciliation(missing, len(requests)+len(orderUIDs))
	return nil
}
