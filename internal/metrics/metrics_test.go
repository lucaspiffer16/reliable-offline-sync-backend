package metrics_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
)

func TestRegistryExposition(t *testing.T) {
	reg := metrics.NewRegistry()
	counter := reg.NewCounter("requests_total", "Requests\nwith \\ help")
	counter.Add(3)
	gauge := reg.NewGauge("queue_depth", "Queue depth")
	gauge.Set(4.5)
	hist := reg.NewHistogram("latency_seconds", "Latency", []float64{0.1, 0.5, 1})
	hist.Observe(0.25)
	hist.Observe(0.25)
	hist.Observe(2)

	vec := reg.NewCounterVec("http_requests_total", "HTTP requests", "method", "status")
	vec.Inc("POST", "201")
	vec.Add(2, "GET", "200")

	hvec := reg.NewHistogramVec("job_duration_seconds", "Job duration", []float64{1, 2}, "outcome")
	hvec.Observe(0.5, "ready")
	hvec.Observe(1.5, "dlq")

	escaped := reg.NewCounterVec("notes_total", "Escaped labels", "note")
	escaped.Inc("a\"b\\c\nd")

	var buf bytes.Buffer
	if err := reg.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	want := strings.Join([]string{
		`# HELP http_requests_total HTTP requests`,
		`# TYPE http_requests_total counter`,
		`http_requests_total{method="GET",status="200"} 2`,
		`http_requests_total{method="POST",status="201"} 1`,
		`# HELP job_duration_seconds Job duration`,
		`# TYPE job_duration_seconds histogram`,
		`job_duration_seconds_bucket{outcome="dlq",le="1"} 0`,
		`job_duration_seconds_bucket{outcome="dlq",le="2"} 1`,
		`job_duration_seconds_bucket{outcome="dlq",le="+Inf"} 1`,
		`job_duration_seconds_sum{outcome="dlq"} 1.5`,
		`job_duration_seconds_count{outcome="dlq"} 1`,
		`job_duration_seconds_bucket{outcome="ready",le="1"} 1`,
		`job_duration_seconds_bucket{outcome="ready",le="2"} 1`,
		`job_duration_seconds_bucket{outcome="ready",le="+Inf"} 1`,
		`job_duration_seconds_sum{outcome="ready"} 0.5`,
		`job_duration_seconds_count{outcome="ready"} 1`,
		`# HELP latency_seconds Latency`,
		`# TYPE latency_seconds histogram`,
		`latency_seconds_bucket{le="0.1"} 0`,
		`latency_seconds_bucket{le="0.5"} 2`,
		`latency_seconds_bucket{le="1"} 2`,
		`latency_seconds_bucket{le="+Inf"} 3`,
		`latency_seconds_sum 2.5`,
		`latency_seconds_count 3`,
		`# HELP notes_total Escaped labels`,
		`# TYPE notes_total counter`,
		`notes_total{note="a\"b\\c\nd"} 1`,
		`# HELP queue_depth Queue depth`,
		`# TYPE queue_depth gauge`,
		`queue_depth 4.5`,
		`# HELP requests_total Requests\nwith \\ help`,
		`# TYPE requests_total counter`,
		`requests_total 3`,
		``,
	}, "\n")
	if got := buf.String(); got != want {
		t.Errorf("exposition mismatch\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
}

func TestRegistryHandler(t *testing.T) {
	m := metrics.New()
	m.RecordHealthCheck(true)
	handler := m.Handler()

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Errorf("Content-Type = %q", got)
	}
	if !strings.Contains(rec.Body.String(), `health_checks_total{outcome="ok"} 1`) {
		t.Errorf("body missing health counter: %s", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d, want 405", rec.Code)
	}
	if allow := rec.Header().Get("Allow"); allow != "GET, HEAD" {
		t.Errorf("Allow = %q, want GET, HEAD", allow)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/other", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("other path status = %d, want 404", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodHead, "/metrics", nil))
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("HEAD status=%d body=%q, want 200 empty", rec.Code, rec.Body.String())
	}
}

func TestSignalsAndNilReceiverAreSafe(t *testing.T) {
	var nilMetrics *metrics.Metrics
	nilMetrics.ObserveHTTPRequest("GET", "/sync", 200)
	nilMetrics.ObserveSyncRequest("pull", true, 0)
	nilMetrics.RecordResyncRequired()
	nilMetrics.RecordCommitOutcome("committed")
	nilMetrics.RecordConflict("VERSION_CONFLICT")
	nilMetrics.RecordPGCommitAttempt()
	nilMetrics.RecordPGCommitFailure()
	nilMetrics.RecordReconciliation(1, 10)
	nilMetrics.RecordReconciliationError()
	nilMetrics.RecordUploadValidationPassed()
	nilMetrics.RecordUploadValidationFailed("OBJECT_NOT_FOUND")
	nilMetrics.RecordHealthCheck(false)
	nilMetrics.RecordMediaJobOutcome("ready")
	nilMetrics.ObserveMediaJobDuration(0)
	nilMetrics.RecordMediaRetry("STORAGE_UNAVAILABLE")
	nilMetrics.RecordDLQPlacement("IMAGE_DECODE_FAILED")
	nilMetrics.SetQueueDepth("media.process", 2)
	nilMetrics.SetQueueAge("media.process", 1.5)

	m := metrics.New()
	m.ObserveHTTPRequest("GET", "/sync", 503)
	m.ObserveSyncRequest("pull", false, 0)
	m.RecordResyncRequired()
	m.RecordCommitOutcome("conflict")
	m.RecordConflict("VERSION_CONFLICT")
	m.RecordPGCommitAttempt()
	m.RecordPGCommitFailure()
	m.RecordReconciliation(2, 200)
	m.RecordReconciliationError()
	m.RecordUploadValidationPassed()
	m.RecordUploadValidationFailed("SIZE_MISMATCH")
	m.RecordHealthCheck(false)
	m.RecordMediaJobOutcome("dlq")
	m.ObserveMediaJobDuration(0)
	m.RecordMediaRetry("POSTGRES_UNAVAILABLE")
	m.RecordDLQPlacement("RETRY_EXHAUSTED")
	m.SetQueueDepth("media.process", 3)
	m.SetQueueAge("media.process", 90)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`http_requests_total{method="GET",route="/sync",status="503"} 1`,
		`health_checks_total{outcome="unavailable"} 1`,
		`sync_request_duration_seconds_count{operation="pull",outcome="error"} 1`,
		`sync_commit_requests_total{outcome="conflict"} 1`,
		`sync_conflict_records_total{reason="VERSION_CONFLICT"} 1`,
		`sync_pg_commit_attempts_total 1`,
		`sync_pg_commit_failures_total 1`,
		`sync_resync_required_total 1`,
		`sync_reconciliation_drift_markers 2`,
		`sync_reconciliation_drift_ratio 0.01`,
		`sync_reconciliation_runs_total{outcome="error"} 1`,
		`sync_reconciliation_runs_total{outcome="ok"} 1`,
		`upload_validation_passed_total 1`,
		`upload_validation_failed_total{reason="SIZE_MISMATCH"} 1`,
		`media_jobs_total{outcome="dlq"} 1`,
		`media_job_duration_seconds_count 1`,
		`media_retries_total{cause="POSTGRES_UNAVAILABLE"} 1`,
		`media_dlq_placements_total{reason="RETRY_EXHAUSTED"} 1`,
		`media_queue_depth{queue="media.process"} 3`,
		`media_queue_age_seconds{queue="media.process"} 90`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics body missing %q\n%s", want, body)
		}
	}
}

func TestConcurrentObservations(t *testing.T) {
	reg := metrics.NewRegistry()
	counter := reg.NewCounter("concurrent_total", "Concurrent increments")
	hist := reg.NewHistogram("concurrent_seconds", "Concurrent observations", []float64{0.1, 1})
	vec := reg.NewCounterVec("concurrent_vec_total", "Concurrent vector", "kind")

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				counter.Inc()
				hist.Observe(0.05)
				vec.Inc("a")
				var buf bytes.Buffer
				if err := reg.WritePrometheus(&buf); err != nil {
					t.Errorf("WritePrometheus during concurrent updates: %v", err)
				}
			}
		}()
	}
	wg.Wait()

	var buf bytes.Buffer
	if err := reg.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	body := buf.String()
	for _, want := range []string{
		`concurrent_total 400`,
		`concurrent_seconds_count 400`,
		`concurrent_vec_total{kind="a"} 400`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics body missing %q\n%s", want, body)
		}
	}
}
