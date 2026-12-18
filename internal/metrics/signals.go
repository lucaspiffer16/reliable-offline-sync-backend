package metrics

import (
	"net/http"
	"time"
)

var (
	syncLatencyBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 7, 10, 30}
	mediaJobBuckets    = []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120}
)

// Metrics groups the accepted sync, upload, media, reconciliation, and HTTP
// signals exposed on the loopback /metrics listener. A nil *Metrics is a no-op
// recorder so tests and callers that do not configure observability are safe.
type Metrics struct {
	registry *Registry

	httpRequests              *CounterVec
	healthChecks              *CounterVec
	syncRequestDuration       *HistogramVec
	syncCommitRequests        *CounterVec
	syncConflictRecords       *CounterVec
	syncPGCommitAttempts      *Counter
	syncPGCommitFailures      *Counter
	syncResyncRequired        *Counter
	reconciliationDriftRatio  *Gauge
	reconciliationDriftMarker *Gauge
	reconciliationRuns        *CounterVec
	uploadValidationPassed    *Counter
	uploadValidationFailed    *CounterVec
	mediaJobs                 *CounterVec
	mediaJobDuration          *Histogram
	mediaRetries              *CounterVec
	mediaDLQPlacements        *CounterVec
	mediaQueueDepth           *GaugeVec
	mediaQueueAge             *GaugeVec
}

// New creates a fresh metrics registry with all domain signals registered.
func New() *Metrics {
	reg := NewRegistry()
	return &Metrics{
		registry: reg,
		httpRequests: reg.NewCounterVec(
			"http_requests_total",
			"Total HTTP requests handled by the API.",
			"method", "route", "status",
		),
		healthChecks: reg.NewCounterVec(
			"health_checks_total",
			"Total GET /healthz checks by outcome.",
			"outcome",
		),
		syncRequestDuration: reg.NewHistogramVec(
			"sync_request_duration_seconds",
			"Sync request latency by operation and outcome.",
			syncLatencyBuckets,
			"operation", "outcome",
		),
		syncCommitRequests: reg.NewCounterVec(
			"sync_commit_requests_total",
			"Total push commit requests by outcome.",
			"outcome",
		),
		syncConflictRecords: reg.NewCounterVec(
			"sync_conflict_records_total",
			"Total record conflicts rejected during push commit, by reason.",
			"reason",
		),
		syncPGCommitAttempts: reg.NewCounter(
			"sync_pg_commit_attempts_total",
			"Total push commit attempts reaching the PostgreSQL commit transaction.",
		),
		syncPGCommitFailures: reg.NewCounter(
			"sync_pg_commit_failures_total",
			"Total push commit attempts failing due to PostgreSQL commit errors.",
		),
		syncResyncRequired: reg.NewCounter(
			"sync_resync_required_total",
			"Total pull sync requests rejected with RESYNC_REQUIRED.",
		),
		reconciliationDriftRatio: reg.NewGauge(
			"sync_reconciliation_drift_ratio",
			"Fraction of expected Redis markers missing in the last reconciliation run.",
		),
		reconciliationDriftMarker: reg.NewGauge(
			"sync_reconciliation_drift_markers",
			"Number of missing Redis markers repaired in the last reconciliation run.",
		),
		reconciliationRuns: reg.NewCounterVec(
			"sync_reconciliation_runs_total",
			"Total reconciliation runs by outcome.",
			"outcome",
		),
		uploadValidationPassed: reg.NewCounter(
			"upload_validation_passed_total",
			"Total upload authorize and confirm validation decisions that passed.",
		),
		uploadValidationFailed: reg.NewCounterVec(
			"upload_validation_failed_total",
			"Total upload validation rejections by reason.",
			"reason",
		),
		mediaJobs: reg.NewCounterVec(
			"media_jobs_total",
			"Total media job handling outcomes.",
			"outcome",
		),
		mediaJobDuration: reg.NewHistogram(
			"media_job_duration_seconds",
			"Media job handling duration from delivery to terminal outcome.",
			mediaJobBuckets,
		),
		mediaRetries: reg.NewCounterVec(
			"media_retries_total",
			"Total media retry jobs scheduled by cause.",
			"cause",
		),
		mediaDLQPlacements: reg.NewCounterVec(
			"media_dlq_placements_total",
			"Total media jobs placed on the DLQ by reason.",
			"reason",
		),
		mediaQueueDepth: reg.NewGaugeVec(
			"media_queue_depth",
			"RabbitMQ queue depth sampled by the media worker.",
			"queue",
		),
		mediaQueueAge: reg.NewGaugeVec(
			"media_queue_age_seconds",
			"Age in seconds of the oldest media asset awaiting processing.",
			"queue",
		),
	}
}

// Handler serves the Prometheus text exposition on GET /metrics.
func (m *Metrics) Handler() http.Handler {
	if m == nil {
		return http.NotFoundHandler()
	}
	return m.registry.Handler()
}

// ObserveHTTPRequest counts one API request by method, route pattern, and
// status code.
func (m *Metrics) ObserveHTTPRequest(method, route string, status int) {
	if m == nil {
		return
	}
	m.httpRequests.Inc(method, route, formatStatus(status))
}

// ObserveSyncRequest records one sync endpoint latency sample.
func (m *Metrics) ObserveSyncRequest(operation string, success bool, duration time.Duration) {
	if m == nil {
		return
	}
	outcome := "error"
	if success {
		outcome = "success"
	}
	m.syncRequestDuration.Observe(duration.Seconds(), operation, outcome)
}

// RecordResyncRequired counts one RESYNC_REQUIRED response.
func (m *Metrics) RecordResyncRequired() {
	if m == nil {
		return
	}
	m.syncResyncRequired.Inc()
}

// RecordCommitOutcome counts one push commit request outcome.
func (m *Metrics) RecordCommitOutcome(outcome string) {
	if m == nil {
		return
	}
	m.syncCommitRequests.Inc(outcome)
}

// RecordConflict counts one rejected conflict record reason.
func (m *Metrics) RecordConflict(reason string) {
	if m == nil {
		return
	}
	m.syncConflictRecords.Inc(reason)
}

// RecordPGCommitAttempt counts one commit attempt that reached PostgreSQL.
func (m *Metrics) RecordPGCommitAttempt() {
	if m == nil {
		return
	}
	m.syncPGCommitAttempts.Inc()
}

// RecordPGCommitFailure counts one PostgreSQL commit failure.
func (m *Metrics) RecordPGCommitFailure() {
	if m == nil {
		return
	}
	m.syncPGCommitFailures.Inc()
}

// RecordReconciliation records one successful reconciliation run and its drift.
func (m *Metrics) RecordReconciliation(driftMarkers, totalMarkers int) {
	if m == nil {
		return
	}
	ratio := 0.0
	if totalMarkers > 0 {
		ratio = float64(driftMarkers) / float64(totalMarkers)
	}
	m.reconciliationDriftMarker.Set(float64(driftMarkers))
	m.reconciliationDriftRatio.Set(ratio)
	m.reconciliationRuns.Inc("ok")
}

// RecordReconciliationError counts one failed reconciliation run.
func (m *Metrics) RecordReconciliationError() {
	if m == nil {
		return
	}
	m.reconciliationRuns.Inc("error")
}

// RecordUploadValidationPassed counts one passed upload validation decision.
func (m *Metrics) RecordUploadValidationPassed() {
	if m == nil {
		return
	}
	m.uploadValidationPassed.Inc()
}

// RecordUploadValidationFailed counts one rejected upload validation decision.
func (m *Metrics) RecordUploadValidationFailed(reason string) {
	if m == nil {
		return
	}
	m.uploadValidationFailed.Inc(reason)
}

// RecordHealthCheck counts one /healthz outcome.
func (m *Metrics) RecordHealthCheck(ok bool) {
	if m == nil {
		return
	}
	if ok {
		m.healthChecks.Inc("ok")
		return
	}
	m.healthChecks.Inc("unavailable")
}

// RecordMediaJobOutcome counts one media job outcome.
func (m *Metrics) RecordMediaJobOutcome(outcome string) {
	if m == nil {
		return
	}
	m.mediaJobs.Inc(outcome)
}

// ObserveMediaJobDuration records one media job handling duration.
func (m *Metrics) ObserveMediaJobDuration(duration time.Duration) {
	if m == nil {
		return
	}
	m.mediaJobDuration.Observe(duration.Seconds())
}

// RecordMediaRetry counts one scheduled media retry by cause.
func (m *Metrics) RecordMediaRetry(cause string) {
	if m == nil {
		return
	}
	m.mediaRetries.Inc(cause)
}

// RecordDLQPlacement counts one media job placed on the DLQ by reason.
func (m *Metrics) RecordDLQPlacement(reason string) {
	if m == nil {
		return
	}
	m.mediaDLQPlacements.Inc(reason)
}

// SetQueueDepth sets the sampled depth for one queue.
func (m *Metrics) SetQueueDepth(queue string, depth int) {
	if m == nil {
		return
	}
	if depth < 0 {
		depth = 0
	}
	m.mediaQueueDepth.Set(float64(depth), queue)
}

// SetQueueAge sets the sampled age in seconds for one queue.
func (m *Metrics) SetQueueAge(queue string, seconds float64) {
	if m == nil {
		return
	}
	if seconds < 0 {
		seconds = 0
	}
	m.mediaQueueAge.Set(seconds, queue)
}

func formatStatus(status int) string {
	if status < 100 || status > 999 {
		return "0"
	}
	return string([]byte{
		byte('0' + status/100),
		byte('0' + (status/10)%10),
		byte('0' + status%10),
	})
}
