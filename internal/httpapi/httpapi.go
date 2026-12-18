package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/auth"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpull"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpush"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/tenant"
)

// Pinger checks canonical PostgreSQL availability for the health endpoint.
type Pinger func(ctx context.Context) error

// TenantResolver validates that the token's tenant is active and migrated to
// the binary's expected schema version.
type TenantResolver func(ctx context.Context, tenantID string) error

// Puller executes pull sync and snapshot reads for a validated caller.
type Puller interface {
	Pull(ctx context.Context, subject, tenantID string, q syncpull.PullQuery) (syncpull.PullPage, error)
	Snapshot(ctx context.Context, subject, tenantID string, q syncpull.SnapshotQuery) (syncpull.SnapshotPage, error)
}

// Pusher executes two-phase push sync for a validated caller.
type Pusher interface {
	Register(ctx context.Context, tenantID string, req syncpush.RegisterRequest, fingerprint string) (syncpush.RegisterResponse, error)
	Commit(ctx context.Context, tenantID string, req syncpush.CommitRequest, fingerprint string) (syncpush.CommitResponse, error)
}

// Deps wires the API router dependencies.
type Deps struct {
	Ping          Pinger
	Verifier      *auth.Verifier
	ResolveTenant TenantResolver
	Puller        Puller
	Pusher        Pusher
	Uploader      Uploader
	Metrics       *metrics.Metrics
}

// NewHandler builds the API router.
func NewHandler(deps Deps) http.Handler {
	r := chi.NewRouter()
	if deps.Metrics != nil {
		r.Use(metricsMiddleware(deps.Metrics))
	}
	r.Use(middleware.Recoverer)
	r.Get("/healthz", healthHandler(deps.Ping, deps.Metrics))
	r.Group(func(r chi.Router) {
		r.Use(authenticate(deps.Verifier, deps.ResolveTenant))
		r.Get("/sync", pullHandler(deps.Puller, deps.Metrics))
		r.Get("/sync/snapshot", snapshotHandler(deps.Puller))
		r.Post("/sync/batches/register", registerHandler(deps.Pusher))
		r.Post("/sync/batches/commit", commitHandler(deps.Pusher))
		r.Post("/uploads/authorize", authorizeUploadHandler(deps.Uploader))
		r.Post("/uploads/confirm", confirmUploadHandler(deps.Uploader))
		r.Get("/uploads/status", uploadStatusHandler(deps.Uploader))
	})
	return r
}

func authenticate(verifier *auth.Verifier, resolve TenantResolver) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token, ok := bearerToken(r.Header)
			if !ok {
				writeErrorCode(w, http.StatusUnauthorized, "UNAUTHENTICATED")
				return
			}
			claims, err := verifier.Verify(token)
			if err != nil {
				writeErrorCode(w, http.StatusUnauthorized, "UNAUTHENTICATED")
				return
			}
			if resolve == nil {
				writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
				return
			}
			if err := resolve(r.Context(), claims.Tenant); err != nil {
				if errors.Is(err, tenant.ErrForbidden) {
					writeErrorCode(w, http.StatusForbidden, "FORBIDDEN")
					return
				}
				slog.Error("tenant resolution failed", "tenant", claims.Tenant, "error", err)
				writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
				return
			}
			next.ServeHTTP(w, r.WithContext(auth.WithClaims(r.Context(), claims)))
		})
	}
}

func bearerToken(header http.Header) (string, bool) {
	values := header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	fields := strings.Fields(values[0])
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return "", false
	}
	return fields[1], true
}

func pullHandler(puller Puller, m *metrics.Metrics) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		claims, ok := auth.ClaimsFromContext(r.Context())
		if !ok {
			writeErrorCode(w, http.StatusUnauthorized, "UNAUTHENTICATED")
			return
		}
		query, err := syncpull.ParsePullQuery(r.URL.Query())
		if err != nil {
			var resync *syncpull.ResyncRequiredError
			if errors.As(err, &resync) {
				m.RecordResyncRequired()
			}
			writeSyncError(w, err)
			return
		}
		page, err := puller.Pull(r.Context(), claims.Subject, claims.Tenant, query)
		if err != nil {
			var resync *syncpull.ResyncRequiredError
			if errors.As(err, &resync) {
				m.RecordResyncRequired()
			}
			writeSyncError(w, err)
			return
		}
		writePullResponse(w, page)
	}
}

func snapshotHandler(puller Puller) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		claims, ok := auth.ClaimsFromContext(r.Context())
		if !ok {
			writeErrorCode(w, http.StatusUnauthorized, "UNAUTHENTICATED")
			return
		}
		query, err := syncpull.ParseSnapshotQuery(r.URL.Query())
		if err != nil {
			writeSyncError(w, err)
			return
		}
		page, err := puller.Snapshot(r.Context(), claims.Subject, claims.Tenant, query)
		if err != nil {
			writeSyncError(w, err)
			return
		}
		writeSnapshotResponse(w, page)
	}
}

func registerHandler(pusher Pusher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		claims, ok := auth.ClaimsFromContext(r.Context())
		if !ok {
			writeErrorCode(w, http.StatusUnauthorized, "UNAUTHENTICATED")
			return
		}
		body, ok := readPushBody(w, r)
		if !ok {
			return
		}
		keys := r.Header.Values("Idempotency-Key")
		if len(keys) != 1 {
			writeErrorCode(w, http.StatusBadRequest, "INVALID_REQUEST")
			return
		}
		req, fingerprint, err := syncpush.ParseRegisterRequest(body, keys[0])
		if err != nil {
			writePushError(w, err)
			return
		}
		if pusher == nil {
			writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
			return
		}
		resp, err := pusher.Register(r.Context(), claims.Tenant, req, fingerprint)
		if err != nil {
			writePushError(w, err)
			return
		}
		results := resp.Results
		if results == nil {
			results = []syncpush.UIDResult{}
		}
		writeJSON(w, http.StatusOK, registerResponseDTO{
			RequestID: resp.RequestID,
			Results:   results,
			ExpiresAt: syncpush.FormatTimestamp(resp.ExpiresAt),
		})
	}
}

func commitHandler(pusher Pusher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		claims, ok := auth.ClaimsFromContext(r.Context())
		if !ok {
			writeErrorCode(w, http.StatusUnauthorized, "UNAUTHENTICATED")
			return
		}
		body, ok := readPushBody(w, r)
		if !ok {
			return
		}
		keys := r.Header.Values("Idempotency-Key")
		if len(keys) != 1 {
			writeErrorCode(w, http.StatusBadRequest, "INVALID_REQUEST")
			return
		}
		req, fingerprint, err := syncpush.ParseCommitRequest(body, keys[0])
		if err != nil {
			writePushError(w, err)
			return
		}
		if pusher == nil {
			writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
			return
		}
		resp, err := pusher.Commit(r.Context(), claims.Tenant, req, fingerprint)
		if err != nil {
			writePushError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, commitResponseDTO{
			RequestID:         resp.RequestID,
			Status:            resp.Status,
			CommittedUIDs:     nonNilStrings(resp.CommittedUIDs),
			AlreadySyncedUIDs: nonNilStrings(resp.AlreadySyncedUIDs),
		})
	}
}

func readPushBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, syncpush.MaxBodyBytes)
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

type registerResponseDTO struct {
	RequestID string               `json:"request_id"`
	Results   []syncpush.UIDResult `json:"results"`
	ExpiresAt string               `json:"expires_at"`
}

type commitResponseDTO struct {
	RequestID         string   `json:"request_id"`
	Status            string   `json:"status"`
	CommittedUIDs     []string `json:"committed_uids"`
	AlreadySyncedUIDs []string `json:"already_synced_uids"`
}

type conflictResponseDTO struct {
	Code            string                   `json:"code"`
	UID             string                   `json:"uid"`
	ExpectedVersion int64                    `json:"expected_version"`
	ReceivedVersion int64                    `json:"received_version"`
	CurrentRecord   *syncpush.ConflictRecord `json:"current_record"`
	Conflicts       []syncpush.Conflict      `json:"conflicts"`
}

func writePushError(w http.ResponseWriter, err error) {
	var notRegistered *syncpush.UidNotRegisteredError
	var conflictErr *syncpush.ConflictError
	switch {
	case errors.Is(err, syncpush.ErrInvalidRequest):
		writeErrorCode(w, http.StatusBadRequest, "INVALID_REQUEST")
	case errors.Is(err, syncpush.ErrIdempotencyKeyReused):
		writeErrorCode(w, http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED")
	case errors.Is(err, syncpush.ErrRequestInProgress):
		writeErrorCode(w, http.StatusConflict, "REQUEST_IN_PROGRESS")
	case errors.As(err, &notRegistered):
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{
			"code": "UID_NOT_REGISTERED",
			"uid":  notRegistered.UID,
		})
	case errors.As(err, &conflictErr):
		if len(conflictErr.Conflicts) == 0 {
			writeErrorCode(w, http.StatusConflict, "VERSION_CONFLICT")
			return
		}
		first := conflictErr.Conflicts[0]
		writeJSON(w, http.StatusConflict, conflictResponseDTO{
			Code:            "VERSION_CONFLICT",
			UID:             first.UID,
			ExpectedVersion: first.ExpectedVersion,
			ReceivedVersion: first.ReceivedVersion,
			CurrentRecord:   first.CurrentRecord,
			Conflicts:       conflictErr.Conflicts,
		})
	default:
		slog.Error("push sync request failed", "error", err)
		writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
	}
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

type recordResponse struct {
	UID       string          `json:"uid"`
	Version   int64           `json:"version"`
	Status    string          `json:"status"`
	Payload   json.RawMessage `json:"payload"`
	UpdatedAt string          `json:"updated_at"`
}

type tombstoneResponse struct {
	UID       string `json:"uid"`
	DeletedAt string `json:"deleted_at"`
}

type pullResponse struct {
	Cursor        string              `json:"cursor"`
	Records       []recordResponse    `json:"records"`
	Tombstones    []tombstoneResponse `json:"tombstones"`
	HasMore       bool                `json:"has_more"`
	NextPageToken string              `json:"next_page_token,omitempty"`
}

type snapshotResponse struct {
	Cursor        string           `json:"cursor"`
	Snapshot      bool             `json:"snapshot"`
	Records       []recordResponse `json:"records"`
	HasMore       bool             `json:"has_more"`
	NextPageToken string           `json:"next_page_token,omitempty"`
}

func writePullResponse(w http.ResponseWriter, page syncpull.PullPage) {
	records := make([]recordResponse, 0, len(page.Records))
	for _, record := range page.Records {
		records = append(records, recordResponse{
			UID:       record.UID,
			Version:   record.Version,
			Status:    record.Status,
			Payload:   json.RawMessage(record.Payload),
			UpdatedAt: syncpull.FormatTimestamp(record.UpdatedAt),
		})
	}
	tombstones := make([]tombstoneResponse, 0, len(page.Tombstones))
	for _, tombstone := range page.Tombstones {
		tombstones = append(tombstones, tombstoneResponse{
			UID:       tombstone.UID,
			DeletedAt: syncpull.FormatTimestamp(tombstone.DeletedAt),
		})
	}
	writeJSON(w, http.StatusOK, pullResponse{
		Cursor:        syncpull.FormatTimestamp(page.Cursor),
		Records:       records,
		Tombstones:    tombstones,
		HasMore:       page.HasMore,
		NextPageToken: page.NextPageToken,
	})
}

func writeSnapshotResponse(w http.ResponseWriter, page syncpull.SnapshotPage) {
	records := make([]recordResponse, 0, len(page.Records))
	for _, record := range page.Records {
		records = append(records, recordResponse{
			UID:       record.UID,
			Version:   record.Version,
			Status:    record.Status,
			Payload:   json.RawMessage(record.Payload),
			UpdatedAt: syncpull.FormatTimestamp(record.UpdatedAt),
		})
	}
	writeJSON(w, http.StatusOK, snapshotResponse{
		Cursor:        syncpull.FormatTimestamp(page.Cursor),
		Snapshot:      true,
		Records:       records,
		HasMore:       page.HasMore,
		NextPageToken: page.NextPageToken,
	})
}

func writeSyncError(w http.ResponseWriter, err error) {
	var resync *syncpull.ResyncRequiredError
	switch {
	case errors.Is(err, syncpull.ErrInvalidPageToken):
		writeErrorCode(w, http.StatusBadRequest, "INVALID_PAGE_TOKEN")
	case errors.Is(err, syncpull.ErrInvalidRequest):
		writeErrorCode(w, http.StatusBadRequest, "INVALID_REQUEST")
	case errors.As(err, &resync):
		writeJSON(w, http.StatusGone, map[string]any{
			"code":           "RESYNC_REQUIRED",
			"reason":         "CURSOR_EXPIRED",
			"retention_days": resync.RetentionDays,
		})
	default:
		slog.Error("sync request failed", "error", err)
		writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
	}
}

func healthHandler(ping Pinger, m *metrics.Metrics) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		if err := ping(ctx); err != nil {
			m.RecordHealthCheck(false)
			writeErrorCode(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
			return
		}
		m.RecordHealthCheck(true)
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}
}

func writeErrorCode(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]string{"code": code})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
