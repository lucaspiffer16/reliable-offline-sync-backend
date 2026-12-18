package media

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
)

type fakePublisher struct {
	retryBodies [][]byte
	retryDelays []time.Duration
	dlqBodies   [][]byte
}

func (f *fakePublisher) PublishRetry(_ context.Context, body []byte, delay time.Duration) error {
	f.retryBodies = append(f.retryBodies, append([]byte(nil), body...))
	f.retryDelays = append(f.retryDelays, delay)
	return nil
}

func (f *fakePublisher) PublishDLQ(_ context.Context, body []byte) error {
	f.dlqBodies = append(f.dlqBodies, append([]byte(nil), body...))
	return nil
}

func TestHandleMessageRoutesMalformedJobToDLQ(t *testing.T) {
	pub := &fakePublisher{}
	worker := NewWorker(nil, nil, pub, DefaultConfig())

	cases := [][]byte{
		[]byte("not-json"),
		[]byte(`{"tenant_id":"Bad Slug","record_uid":"ord_1","file_key":"k"}`),
		[]byte(`{"tenant_id":"acme","record_uid":"","file_key":"k"}`),
		[]byte(`{"tenant_id":"acme","record_uid":"ord_1","file_key":""}`),
	}
	for _, body := range cases {
		if err := worker.HandleMessage(context.Background(), body); err != nil {
			t.Fatalf("HandleMessage(%s): %v", body, err)
		}
	}
	if len(pub.dlqBodies) != len(cases) {
		t.Fatalf("dlq messages = %d, want %d", len(pub.dlqBodies), len(cases))
	}
	for i, raw := range pub.dlqBodies {
		var env DLQEnvelope
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("decode dlq %d: %v", i, err)
		}
		if env.Reason != ReasonMalformedJob {
			t.Errorf("dlq %d reason = %q, want %q", i, env.Reason, ReasonMalformedJob)
		}
	}
}

func TestHandleMessageDLQEmitsAuditEvent(t *testing.T) {
	var logs bytes.Buffer
	oldLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(oldLogger) })

	pub := &fakePublisher{}
	worker := NewWorker(nil, nil, pub, DefaultConfig())
	if err := worker.HandleMessage(context.Background(), []byte("not-json")); err != nil {
		t.Fatalf("HandleMessage: %v", err)
	}
	text := logs.String()
	if !strings.Contains(text, `"event":"dlq_placed"`) ||
		!strings.Contains(text, `"reason":"MALFORMED_JOB"`) {
		t.Errorf("DLQ audit event missing from logs: %s", text)
	}
}

type failingPublisher struct{}

func (failingPublisher) PublishRetry(context.Context, []byte, time.Duration) error {
	return errors.New("retry publish failed")
}

func (failingPublisher) PublishDLQ(context.Context, []byte) error {
	return errors.New("dlq publish failed")
}

func scrapeWorkerMetrics(t *testing.T, m *metrics.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics scrape status = %d, want 200", rec.Code)
	}
	return rec.Body.String()
}

func TestHandleMessageRecordsDLQMetrics(t *testing.T) {
	m := metrics.New()
	worker := NewWorker(nil, nil, &fakePublisher{}, DefaultConfig())
	worker.SetMetrics(m)
	if err := worker.HandleMessage(context.Background(), []byte("not-json")); err != nil {
		t.Fatalf("HandleMessage: %v", err)
	}
	body := scrapeWorkerMetrics(t, m)
	for _, want := range []string{
		`media_jobs_total{outcome="dlq"} 1`,
		`media_dlq_placements_total{reason="MALFORMED_JOB"} 1`,
		`media_job_duration_seconds_count 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q\n%s", want, body)
		}
	}
}

func TestHandleMessageRecordsErrorMetricWhenDLQPublishFails(t *testing.T) {
	m := metrics.New()
	worker := NewWorker(nil, nil, failingPublisher{}, DefaultConfig())
	worker.SetMetrics(m)
	if err := worker.HandleMessage(context.Background(), []byte("not-json")); err == nil {
		t.Fatal("HandleMessage error = nil, want DLQ publish error")
	}
	body := scrapeWorkerMetrics(t, m)
	if !strings.Contains(body, `media_jobs_total{outcome="error"} 1`) {
		t.Errorf("error outcome missing\n%s", body)
	}
	if strings.Contains(body, `media_dlq_placements_total{reason="MALFORMED_JOB"} 1`) {
		t.Errorf("dlq placement recorded despite publish failure\n%s", body)
	}
}
