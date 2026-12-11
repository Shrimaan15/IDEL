package telemetry

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsExposeRequiredLedgerSignalsInPrometheusText(t *testing.T) {
	metrics := NewMetrics()
	metrics.Observe("POST", "/v1/journal-entries", http.StatusCreated)
	metrics.ObserveRequestDuration("POST", "/v1/journal-entries", 20*time.Millisecond)
	metrics.ObservePostingLatency(12 * time.Millisecond)
	metrics.ObserveIdempotencyOutcome("stale_takeover")
	metrics.ObserveShadowDiff("mismatch")
	metrics.ObserveInvariantFailure()

	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	response := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("metrics endpoint returned %d", response.Code)
	}
	if contentType := response.Header().Get("Content-Type"); !strings.Contains(contentType, "text/plain") {
		t.Fatalf("metrics content type = %q, want Prometheus text format", contentType)
	}
	for _, metric := range []string{
		"ledger_http_requests_total{",
		"ledger_http_request_duration_seconds_bucket{",
		"ledger_posting_latency_seconds_bucket{",
		`ledger_idempotency_outcomes_total{outcome="stale_takeover"}`,
		`ledger_shadow_diffs_total{result="mismatch"}`,
		"ledger_invariant_check_failures_total ",
	} {
		if !strings.Contains(response.Body.String(), metric) {
			t.Errorf("Prometheus exposition omitted %q", metric)
		}
	}
}
