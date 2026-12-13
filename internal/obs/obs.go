// Package obs holds the process-wide logger and Prometheus metrics.
package obs

import (
	"log/slog"
	"os"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// NewLogger returns a JSON slog logger at the given level.
func NewLogger(level string) *slog.Logger {
	var l slog.Level
	switch strings.ToLower(level) {
	case "debug":
		l = slog.LevelDebug
	case "warn":
		l = slog.LevelWarn
	case "error":
		l = slog.LevelError
	default:
		l = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}

// Latency buckets from 1ms to ~5min.
var latencyBuckets = prometheus.ExponentialBucketsRange(0.001, 300, 20)

// Metrics is the full set of instruments. Label cardinality is bounded by tenant count,
// which is acceptable at this scale; a large deployment would drop tenant labels from
// histograms and keep them on counters only.
type Metrics struct {
	Registry *prometheus.Registry

	IngestEvents   *prometheus.CounterVec   // source, outcome (enqueued|duplicate|ignored|rejected|conflict)
	IngestLatency  *prometheus.HistogramVec // source
	AdmissionDrops *prometheus.CounterVec   // tenant, reason (rate_limited|shed)

	QueueDepth     *prometheus.GaugeVec // queue
	QueueOldestAge *prometheus.GaugeVec // queue (seconds)
	DLQDepth       *prometheus.GaugeVec // tenant
	DLQOldestAge   *prometheus.GaugeVec // tenant (seconds)
	QueueFenced    *prometheus.CounterVec

	ApplyOutcomes *prometheus.CounterVec   // queue, outcome (applied|noop|stale|tombstone)
	ApplyLatency  *prometheus.HistogramVec // queue (receive→ack per batch)
	TypeConflicts *prometheus.CounterVec   // tenant, attr
	ApplyFailures *prometheus.CounterVec   // queue

	ProjectorRows     prometheus.Counter
	ProjectorBatch    prometheus.Histogram
	ProjectorLag      prometheus.Histogram // PG change → CH insert
	Freshness         prometheus.Histogram // ingest receipt → visible in CH
	ProjectorBacklog  prometheus.Gauge
	ProjectorFailures prometheus.Counter

	ClassifyWait     *prometheus.HistogramVec // tenant: pending → dispatched
	ClassifyEndToEnd *prometheus.HistogramVec // tenant: ingested → classified
	ClassifyItems    *prometheus.CounterVec   // tenant, outcome (done|cache_hit|skipped_budget|failed|stale)
	ClassifyBacklog  *prometheus.GaugeVec     // tenant
	LLMTokens        *prometheus.CounterVec   // tenant, direction
	LLMCostUSD       *prometheus.CounterVec   // tenant
	LLMCallLatency   prometheus.Histogram
}

func NewMetrics() *Metrics {
	r := prometheus.NewRegistry()
	r.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	f := factory{r}
	return &Metrics{
		Registry:       r,
		IngestEvents:   f.counterVec("tributary_ingest_events_total", "Ingested events by source and outcome.", "source", "outcome"),
		IngestLatency:  f.histVec("tributary_ingest_seconds", "Ingest request latency.", "source"),
		AdmissionDrops: f.counterVec("tributary_admission_drops_total", "Requests refused by admission control.", "tenant", "reason"),

		QueueDepth:     f.gaugeVec("tributary_queue_depth", "Messages waiting per queue.", "queue"),
		QueueOldestAge: f.gaugeVec("tributary_queue_oldest_age_seconds", "Age of the oldest message per queue.", "queue"),
		DLQDepth:       f.gaugeVec("tributary_dlq_depth", "Dead-lettered messages per tenant.", "tenant"),
		DLQOldestAge:   f.gaugeVec("tributary_dlq_oldest_age_seconds", "Age of the oldest dead letter per tenant.", "tenant"),
		QueueFenced:    f.counterVec("tributary_queue_fenced_total", "Ack/Nack rejected because the receipt expired (zombie consumer).", "queue", "op"),

		ApplyOutcomes: f.counterVec("tributary_apply_outcomes_total", "Apply outcomes.", "queue", "outcome"),
		ApplyLatency:  f.histVec("tributary_apply_batch_seconds", "Receive→ack latency per group batch.", "queue"),
		TypeConflicts: f.counterVec("tributary_attr_type_conflicts_total", "Attribute values whose observed type differs from the registry.", "tenant", "attr"),
		ApplyFailures: f.counterVec("tributary_apply_failures_total", "Apply batches that failed and were nacked.", "queue"),

		ProjectorRows:     f.counter("tributary_projector_rows_total", "Rows written to ClickHouse."),
		ProjectorBatch:    f.hist("tributary_projector_batch_rows", "Rows per ClickHouse insert.", prometheus.ExponentialBuckets(1, 2, 14)),
		ProjectorLag:      f.hist("tributary_projector_lag_seconds", "Postgres change → ClickHouse insert.", latencyBuckets),
		Freshness:         f.hist("tributary_freshness_seconds", "Ingest receipt → visible in ClickHouse.", latencyBuckets),
		ProjectorBacklog:  f.gauge("tributary_projector_backlog", "Dirty records awaiting projection."),
		ProjectorFailures: f.counter("tributary_projector_failures_total", "Failed projection batches."),

		ClassifyWait:     f.histVec("tributary_classify_wait_seconds", "Pending → dispatched to a provider.", "tenant"),
		ClassifyEndToEnd: f.histVec("tributary_classify_e2e_seconds", "Ingest receipt → classified.", "tenant"),
		ClassifyItems:    f.counterVec("tributary_classify_items_total", "Classification outcomes.", "tenant", "outcome"),
		ClassifyBacklog:  f.gaugeVec("tributary_classify_backlog", "Records pending classification.", "tenant"),
		LLMTokens:        f.counterVec("tributary_llm_tokens_total", "LLM tokens.", "tenant", "direction"),
		LLMCostUSD:       f.counterVec("tributary_llm_cost_usd_total", "LLM spend in USD.", "tenant"),
		LLMCallLatency:   f.hist("tributary_llm_call_seconds", "Provider call latency.", latencyBuckets),
	}
}

type factory struct{ r *prometheus.Registry }

func (f factory) counterVec(n, h string, l ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Name: n, Help: h}, l)
	f.r.MustRegister(c)
	return c
}
func (f factory) counter(n, h string) prometheus.Counter {
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: n, Help: h})
	f.r.MustRegister(c)
	return c
}
func (f factory) gaugeVec(n, h string, l ...string) *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: n, Help: h}, l)
	f.r.MustRegister(g)
	return g
}
func (f factory) gauge(n, h string) prometheus.Gauge {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Name: n, Help: h})
	f.r.MustRegister(g)
	return g
}
func (f factory) histVec(n, h string, l ...string) *prometheus.HistogramVec {
	x := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: n, Help: h, Buckets: latencyBuckets}, l)
	f.r.MustRegister(x)
	return x
}
func (f factory) hist(n, h string, b []float64) prometheus.Histogram {
	x := prometheus.NewHistogram(prometheus.HistogramOpts{Name: n, Help: h, Buckets: b})
	f.r.MustRegister(x)
	return x
}
