package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/auth"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/metrics"
	"github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/internal/syncpull"
)

func scrapeMetrics(t *testing.T, m *metrics.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics scrape status = %d, want 200", rec.Code)
	}
	return rec.Body.String()
}

func TestMetricsMiddlewareRecordsSyncAndAPIStatus(t *testing.T) {
	m := metrics.New()
	stub := &stubPuller{pullPage: syncpull.PullPage{Cursor: time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)}}
	handler := NewHandler(Deps{
		Ping:          func(context.Context) error { return nil },
		Verifier:      auth.NewVerifier([]byte(testSecret)),
		ResolveTenant: func(context.Context, string) error { return nil },
		Puller:        stub,
		Metrics:       m,
	})
	token := mintToken(t, testSecret, "user_1", "alpha", time.Now().Add(time.Hour))

	req := httptest.NewRequest(http.MethodGet, "/sync?since=2026-12-17T09:00:00Z", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("sync status = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}

	body := scrapeMetrics(t, m)
	for _, want := range []string{
		`http_requests_total{method="GET",route="/sync",status="200"} 1`,
		`sync_request_duration_seconds_bucket{operation="pull",outcome="success",le="10"} 1`,
		`sync_request_duration_seconds_bucket{operation="pull",outcome="success",le="+Inf"} 1`,
		`sync_request_duration_seconds_count{operation="pull",outcome="success"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q\n%s", want, body)
		}
	}

	// Unmatched paths are counted with a bounded route label.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/missing", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing route status = %d, want 404", rec.Code)
	}
	body = scrapeMetrics(t, m)
	if !strings.Contains(body, `http_requests_total{method="GET",route="unmatched",status="404"} 1`) {
		t.Errorf("unmatched route not counted\n%s", body)
	}
}

func TestAPIRouterDoesNotExposeMetrics(t *testing.T) {
	handler := NewHandler(Deps{Ping: func(context.Context) error { return nil }})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("API /metrics status = %d, want 404 (metrics is served on the separate listener)", rec.Code)
	}
}

func TestMetricsResyncRequiredAndHealthOutcomes(t *testing.T) {
	m := metrics.New()
	stub := &stubPuller{pullErr: &syncpull.ResyncRequiredError{RetentionDays: 90}}
	handler := NewHandler(Deps{
		Ping:          func(context.Context) error { return errors.New("postgres down") },
		Verifier:      auth.NewVerifier([]byte(testSecret)),
		ResolveTenant: func(context.Context, string) error { return nil },
		Puller:        stub,
		Metrics:       m,
	})
	token := mintToken(t, testSecret, "user_1", "alpha", time.Now().Add(time.Hour))

	req := httptest.NewRequest(http.MethodGet, "/sync?since=2026-12-17T09:00:00Z", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusGone {
		t.Fatalf("resync status = %d, want 410", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("healthz status = %d, want 503", rec.Code)
	}

	body := scrapeMetrics(t, m)
	for _, want := range []string{
		`http_requests_total{method="GET",route="/sync",status="410"} 1`,
		`http_requests_total{method="GET",route="/healthz",status="503"} 1`,
		`sync_request_duration_seconds_count{operation="pull",outcome="error"} 1`,
		`sync_resync_required_total 1`,
		`health_checks_total{outcome="unavailable"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q\n%s", want, body)
		}
	}
}
