package uploads

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"path"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/media"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/postgres"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/storage"
)

// Publisher enqueues validated media jobs.
type Publisher interface {
	PublishMedia(ctx context.Context, body []byte) error
}

// Service implements upload authorization, confirmation, and status reads.
type Service struct {
	pool      *pgxpool.Pool
	store     storage.ObjectStore
	publisher Publisher
	markers   *markerStore
	metrics   *metrics.Metrics
}

// NewService creates an upload service. A nil Redis client disables markers;
// a nil publisher makes valid confirmation fail with DEPENDENCY_UNAVAILABLE
// while leaving the asset validated for retry.
func NewService(pool *pgxpool.Pool, store storage.ObjectStore, publisher Publisher, client *goredis.Client) *Service {
	return &Service{
		pool:      pool,
		store:     store,
		publisher: publisher,
		markers:   newMarkerStore(client),
	}
}

// SetMetrics attaches observability recorders to the service. A nil recorder
// disables metric updates.
func (s *Service) SetMetrics(m *metrics.Metrics) {
	s.metrics = m
}

// Authorize validates the target record and requested files, inserts
// authorized media_assets rows, and returns single-key presigned PUT URLs.
func (s *Service) Authorize(ctx context.Context, tenantID string, req AuthorizeRequest) (resp AuthorizeResponse, retErr error) {
	defer func() {
		if s.metrics == nil {
			return
		}
		var validation *ValidationError
		switch {
		case retErr == nil:
			s.metrics.RecordUploadValidationPassed()
		case errors.As(retErr, &validation):
			s.metrics.RecordUploadValidationFailed(validation.Reason)
		}
	}()
	err := postgres.TenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM orders WHERE uid = $1)`, req.RecordUID).Scan(&exists); err != nil {
			return fmt.Errorf("check record exists: %w", err)
		}
		if !exists {
			return ErrRecordNotFound
		}
		if len(req.Files) > MaxFiles {
			return &ValidationError{Reason: ReasonTooManyFiles}
		}

		type preparedFile struct {
			name        string
			contentType string
			sizeBytes   int64
			checksum    *string
		}
		files := make([]preparedFile, 0, len(req.Files))
		for _, file := range req.Files {
			contentType, ok := CanonicalContentType(file.ContentType)
			if !ok {
				return &ValidationError{Reason: ReasonMIMETypeNotAllowed}
			}
			if file.SizeBytes <= 0 || file.SizeBytes > MaxFileBytes {
				return &ValidationError{Reason: ReasonFileTooLarge}
			}
			if file.Checksum != nil && !ValidChecksum(*file.Checksum) {
				return &ValidationError{Reason: ReasonInvalidChecksum}
			}
			files = append(files, preparedFile{
				name:        file.Name,
				contentType: contentType,
				sizeBytes:   file.SizeBytes,
				checksum:    file.Checksum,
			})
		}

		var dbNow time.Time
		if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&dbNow); err != nil {
			return fmt.Errorf("capture server time: %w", err)
		}
		expiresAt := dbNow.UTC().Add(AuthorizationTTL)

		uploads := make([]AuthorizedUpload, 0, len(files))
		for _, file := range files {
			uploadID, err := newULID()
			if err != nil {
				return fmt.Errorf("generate upload id: %w", err)
			}
			key := fmt.Sprintf("tenant_%s/orders/%s/original/%s/%s",
				tenantID, req.RecordUID, uploadID, sanitizeName(file.name))
			uploadURL, err := s.store.PresignPut(ctx, key, file.contentType, AuthorizationTTL)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrDependencyUnavailable, err)
			}
			var checksumArg *string
			if file.checksum != nil {
				value := *file.checksum
				checksumArg = &value
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO media_assets (
					file_key, record_uid, original_name, content_type, size_bytes,
					checksum, processing_status, authorization_expires_at
				) VALUES ($1, $2, $3, $4, $5, $6, 'authorized', $7)`,
				key, req.RecordUID, file.name, file.contentType, file.sizeBytes, checksumArg, expiresAt); err != nil {
				return fmt.Errorf("insert media asset: %w", err)
			}
			uploads = append(uploads, AuthorizedUpload{
				FileKey:      key,
				UploadURL:    uploadURL,
				ExpiresAt:    expiresAt,
				MaxSizeBytes: MaxFileBytes,
				ContentType:  file.contentType,
			})
		}
		resp = AuthorizeResponse{Uploads: uploads}
		return nil
	})
	if err != nil {
		return AuthorizeResponse{}, err
	}
	return resp, nil
}

type assetRow struct {
	status                 string
	failureReason          string
	checksum               *string
	authorizationExpiresAt time.Time
	confirmedAt            *time.Time
	queuedAt               *time.Time
	sizeBytes              int64
}

// Confirm validates a completed direct upload and enqueues media processing
// exactly once per asset.
func (s *Service) Confirm(ctx context.Context, tenantID string, req ConfirmRequest) (ConfirmResponse, error) {
	var (
		out               ConfirmResponse
		validationFailure string
		publishNeeded     bool
		markerStatus      string
		markerChecksum    *string
		markerQueuedAt    *time.Time
	)

	err := postgres.TenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		var row assetRow
		err := tx.QueryRow(ctx, `
			SELECT processing_status, COALESCE(processing_failure_reason, ''), checksum,
			       authorization_expires_at, confirmed_at, queued_at, size_bytes
			FROM media_assets
			WHERE file_key = $1 AND record_uid = $2
			FOR UPDATE`,
			req.FileKey, req.RecordUID).Scan(
			&row.status, &row.failureReason, &row.checksum,
			&row.authorizationExpiresAt, &row.confirmedAt, &row.queuedAt, &row.sizeBytes)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrUploadNotFound
		}
		if err != nil {
			return fmt.Errorf("load media asset: %w", err)
		}
		markerStatus = row.status
		markerChecksum = row.checksum
		markerQueuedAt = row.queuedAt

		fail := func(reason string) error {
			if _, err := tx.Exec(ctx, `
				UPDATE media_assets
				SET processing_status = 'failed', processing_failure_reason = $3, updated_at = now()
				WHERE file_key = $1 AND record_uid = $2`,
				req.FileKey, req.RecordUID, reason); err != nil {
				return fmt.Errorf("mark media asset failed: %w", err)
			}
			validationFailure = reason
			return nil
		}

		switch row.status {
		case StatusFailed:
			if row.confirmedAt == nil {
				// Validation previously failed; no state change.
				validationFailure = row.failureReason
				if validationFailure == "" {
					validationFailure = ReasonValidationFailed
				}
				return nil
			}
			if checksumMismatch(req.Checksum, row.checksum) {
				validationFailure = ReasonChecksumMismatch
				return nil
			}
			out = ConfirmResponse{RecordUID: req.RecordUID, FileKey: req.FileKey, ProcessingStatus: row.status}

		case StatusValidated, StatusProcessing, StatusReady:
			if checksumMismatch(req.Checksum, row.checksum) {
				validationFailure = ReasonChecksumMismatch
				return nil
			}
			if row.status == StatusValidated && row.queuedAt == nil {
				publishNeeded = true
			}
			out = ConfirmResponse{RecordUID: req.RecordUID, FileKey: req.FileKey, ProcessingStatus: row.status}

		case StatusAuthorized:
			var dbNow time.Time
			if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&dbNow); err != nil {
				return fmt.Errorf("capture server time: %w", err)
			}
			if dbNow.UTC().After(row.authorizationExpiresAt) {
				validationFailure = ReasonAuthorizationExpired
				return nil
			}

			effectiveChecksum := ""
			if row.checksum != nil {
				effectiveChecksum = *row.checksum
			}
			if req.Checksum != "" {
				if effectiveChecksum != "" && effectiveChecksum != req.Checksum {
					return fail(ReasonChecksumMismatch)
				}
				effectiveChecksum = req.Checksum
			}

			info, err := s.store.Head(ctx, req.FileKey)
			if errors.Is(err, storage.ErrNotFound) {
				return fail(ReasonObjectNotFound)
			}
			if err != nil {
				return fmt.Errorf("%w: head object: %v", ErrDependencyUnavailable, err)
			}
			if info.Size <= 0 || info.Size > MaxFileBytes || info.Size != row.sizeBytes {
				return fail(ReasonSizeMismatch)
			}
			if _, ok := CanonicalContentType(info.ContentType); !ok {
				return fail(ReasonMIMETypeNotAllowed)
			}
			if effectiveChecksum != "" {
				data, err := s.store.Get(ctx, req.FileKey)
				if errors.Is(err, storage.ErrNotFound) {
					return fail(ReasonObjectNotFound)
				}
				if err != nil {
					return fmt.Errorf("%w: read object: %v", ErrDependencyUnavailable, err)
				}
				sum := sha256.Sum256(data)
				if "sha256:"+hex.EncodeToString(sum[:]) != effectiveChecksum {
					return fail(ReasonChecksumMismatch)
				}
			}

			var checksumArg *string
			if effectiveChecksum != "" {
				value := effectiveChecksum
				checksumArg = &value
			}
			if _, err := tx.Exec(ctx, `
				UPDATE media_assets
				SET processing_status = 'validated',
				    processing_failure_reason = NULL,
				    confirmed_at = now(),
				    checksum = COALESCE(checksum, $3::text),
				    updated_at = now()
				WHERE file_key = $1 AND record_uid = $2`,
				req.FileKey, req.RecordUID, checksumArg); err != nil {
				return fmt.Errorf("mark media asset validated: %w", err)
			}
			publishNeeded = row.queuedAt == nil
			out = ConfirmResponse{RecordUID: req.RecordUID, FileKey: req.FileKey, ProcessingStatus: StatusValidated}
			markerStatus = StatusValidated
			markerChecksum = checksumArg
			markerQueuedAt = nil

		default:
			return fmt.Errorf("unknown media asset status %q", row.status)
		}
		return nil
	})
	if err != nil {
		return ConfirmResponse{}, err
	}

	if validationFailure != "" {
		s.metrics.RecordUploadValidationFailed(validationFailure)
		slog.Warn("audit event",
			"event", "upload_validation_rejected",
			"tenant", tenantID,
			"record_uid", req.RecordUID,
			"file_key", req.FileKey,
			"reason", validationFailure)
		return ConfirmResponse{}, &ValidationError{Reason: validationFailure, FileKey: req.FileKey}
	}
	s.metrics.RecordUploadValidationPassed()

	if publishNeeded {
		if s.publisher == nil {
			return ConfirmResponse{}, fmt.Errorf("%w: media publisher not configured", ErrDependencyUnavailable)
		}
		payload, err := json.Marshal(media.Job{
			TenantID:  tenantID,
			RecordUID: req.RecordUID,
			FileKey:   req.FileKey,
		})
		if err != nil {
			return ConfirmResponse{}, fmt.Errorf("encode media job: %w", err)
		}
		if err := s.publisher.PublishMedia(ctx, payload); err != nil {
			slog.Warn("publish media job failed; asset remains validated",
				"tenant", tenantID, "file_key", req.FileKey, "error", err)
			return ConfirmResponse{}, fmt.Errorf("%w: publish media job: %v", ErrDependencyUnavailable, err)
		}
		if err := postgres.TenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `
				UPDATE media_assets
				SET queued_at = now(), updated_at = now()
				WHERE file_key = $1 AND record_uid = $2 AND queued_at IS NULL`,
				req.FileKey, req.RecordUID); err != nil {
				return fmt.Errorf("set queued_at: %w", err)
			}
			return tx.QueryRow(ctx, `
				SELECT processing_status, queued_at, checksum
				FROM media_assets WHERE file_key = $1 AND record_uid = $2`,
				req.FileKey, req.RecordUID).Scan(&out.ProcessingStatus, &markerQueuedAt, &markerChecksum)
		}); err != nil {
			return ConfirmResponse{}, err
		}
		markerStatus = out.ProcessingStatus
	}

	if s.markers != nil {
		marker := uploadMarker{Checksum: markerChecksum, ProcessingStatus: markerStatus}
		if markerQueuedAt != nil {
			value := FormatTimestamp(*markerQueuedAt)
			marker.QueuedAt = &value
		}
		if err := s.markers.set(ctx, tenantID, req.RecordUID, req.FileKey, marker); err != nil {
			slog.Warn("write upload confirmation marker failed",
				"tenant", tenantID, "file_key", req.FileKey, "error", err)
		}
	}

	slog.Info("audit event",
		"event", "upload_confirmed",
		"tenant", tenantID,
		"record_uid", req.RecordUID,
		"file_key", req.FileKey,
		"processing_status", out.ProcessingStatus)
	return out, nil
}

// Status reads the tenant-scoped processing state of one media asset.
func (s *Service) Status(ctx context.Context, tenantID, recordUID, fileKey string) (StatusResponse, error) {
	var resp StatusResponse
	err := postgres.TenantTx(ctx, s.pool, tenantID, func(tx pgx.Tx) error {
		var (
			status        string
			failureReason string
			derivedRaw    []byte
		)
		err := tx.QueryRow(ctx, `
			SELECT processing_status, COALESCE(processing_failure_reason, ''), derived_keys::text
			FROM media_assets
			WHERE file_key = $1 AND record_uid = $2`,
			fileKey, recordUID).Scan(&status, &failureReason, &derivedRaw)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrUploadNotFound
		}
		if err != nil {
			return fmt.Errorf("load media asset status: %w", err)
		}
		derived := map[string]string{}
		if len(derivedRaw) > 0 {
			if err := json.Unmarshal(derivedRaw, &derived); err != nil {
				return fmt.Errorf("decode derived_keys: %w", err)
			}
			if derived == nil {
				derived = map[string]string{}
			}
		}
		if status != StatusFailed {
			failureReason = ""
		}
		resp = StatusResponse{
			RecordUID:               recordUID,
			FileKey:                 fileKey,
			ProcessingStatus:        status,
			ProcessingFailureReason: failureReason,
			DerivedKeys:             derived,
		}
		return nil
	})
	if err != nil {
		return StatusResponse{}, err
	}
	return resp, nil
}

func checksumMismatch(requested string, stored *string) bool {
	if requested == "" || stored == nil || *stored == "" {
		return false
	}
	return requested != *stored
}

func sanitizeName(name string) string {
	name = strings.ReplaceAll(name, "\\", "/")
	name = path.Base(name)
	var b strings.Builder
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := strings.TrimLeft(b.String(), ".")
	if out == "" {
		return "file"
	}
	if len(out) > 128 {
		ext := path.Ext(out)
		if len(ext) > 16 {
			ext = ""
		}
		out = out[:128-len(ext)] + ext
	}
	return out
}

const ulidAlphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

func newULID() (string, error) {
	var entropy [10]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", err
	}
	ms := uint64(time.Now().UnixMilli())
	n := new(big.Int).SetUint64(ms)
	n.Lsh(n, 80)
	n.Or(n, new(big.Int).SetBytes(entropy[:]))
	const alphabetLen = int64(len(ulidAlphabet))
	mod := big.NewInt(alphabetLen)
	out := make([]byte, 26)
	for i := len(out) - 1; i >= 0; i-- {
		rem := new(big.Int).Mod(n, mod)
		out[i] = ulidAlphabet[rem.Int64()]
		n.Div(n, mod)
	}
	return string(out), nil
}
