package telemetry

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	registry          *prometheus.Registry
	requests          *prometheus.CounterVec
	requestDuration   *prometheus.HistogramVec
	postingLatency    prometheus.Histogram
	postings          *prometheus.CounterVec
	shadowRuns        *prometheus.CounterVec
	shadowDiffs       *prometheus.CounterVec
	idempotency       *prometheus.CounterVec
	replays           prometheus.Counter
	invariantFailures prometheus.Counter
}

func NewMetrics() *Metrics {
	registry := prometheus.NewRegistry()
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ledger_http_requests_total",
		Help: "Total number of HTTP requests served.",
	}, []string{"method", "route", "status"})
	requestDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ledger_http_request_duration_seconds",
		Help:    "HTTP request duration in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "route"})
	postingLatency := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "ledger_posting_latency_seconds",
		Help:    "Time spent executing a ledger posting operation.",
		Buckets: prometheus.DefBuckets,
	})
	postings := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ledger_posting_requests_total",
		Help: "Posting requests by outcome.",
	}, []string{"outcome"})
	shadowRuns := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ledger_shadow_runs_total",
		Help: "Sampled shadow runs by outcome.",
	}, []string{"outcome"})
	shadowDiffs := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ledger_shadow_diffs_total",
		Help: "Shadow calculation results.",
	}, []string{"result"})
	idempotency := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ledger_idempotency_outcomes_total",
		Help: "Idempotency claim outcomes.",
	}, []string{"outcome"})
	replays := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ledger_idempotency_replays_total",
		Help: "Completed idempotent responses replayed.",
	})
	invariantFailures := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ledger_invariant_check_failures_total",
		Help: "Ledger invariant verification failures.",
	})
	registry.MustRegister(
		requests, requestDuration, postingLatency, postings, shadowRuns, shadowDiffs,
		idempotency, replays, invariantFailures,
		prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	return &Metrics{
		registry:          registry,
		requests:          requests,
		requestDuration:   requestDuration,
		postingLatency:    postingLatency,
		postings:          postings,
		shadowRuns:        shadowRuns,
		shadowDiffs:       shadowDiffs,
		idempotency:       idempotency,
		replays:           replays,
		invariantFailures: invariantFailures,
	}
}

func (m *Metrics) Observe(method, route string, status int) {
	m.requests.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
}

func (m *Metrics) ObserveRequestDuration(method, route string, duration time.Duration) {
	m.requestDuration.WithLabelValues(method, route).Observe(duration.Seconds())
}

func (m *Metrics) ObservePostingLatency(duration time.Duration) {
	m.postingLatency.Observe(duration.Seconds())
}

func (m *Metrics) ObservePosting(outcome string) {
	m.postings.WithLabelValues(outcome).Inc()
}

func (m *Metrics) ObserveShadow(outcome string) {
	m.shadowRuns.WithLabelValues(outcome).Inc()
}

func (m *Metrics) ObserveShadowDiff(result string) {
	switch result {
	case "match", "mismatch", "error":
		m.shadowDiffs.WithLabelValues(result).Inc()
	}
}

func (m *Metrics) ObserveIdempotencyOutcome(outcome string) {
	switch outcome {
	case "miss", "hit_replayed", "conflict_inflight", "conflict_payload_mismatch", "stale_takeover":
		m.idempotency.WithLabelValues(outcome).Inc()
	}
}

func (m *Metrics) ObserveReplay() {
	m.replays.Inc()
	m.ObserveIdempotencyOutcome("hit_replayed")
}

func (m *Metrics) ObserveInvariantFailure() {
	m.invariantFailures.Inc()
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
