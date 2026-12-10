// Package observability exposes bounded, process-local metrics. No labels contain
// customer identifiers, addresses, endpoints, SQL text or credentials.
package observability

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const prefix = "ton_webhooks_"

type Metrics struct {
	Registry                      *prometheus.Registry
	registerer                    prometheus.Registerer
	delivery                      *prometheus.CounterVec
	httpDuration                  *prometheus.HistogramVec
	operations                    *prometheus.CounterVec
	scans                         *prometheus.HistogramVec
	exclusions                    *prometheus.CounterVec
	sql                           *prometheus.HistogramVec
	resident, addresses, pressure prometheus.Gauge
	slots                         *prometheus.GaugeVec
	retries                       prometheus.Counter
	mu                            sync.RWMutex
	leader, stateUp, sourceUp     bool
	stateAt, sourceAt             time.Time
	state                         *State
	source                        Source
	desc                          map[string]*prometheus.Desc
}

type Group struct {
	Stream    string `json:"stream"`
	Status    string `json:"status"`
	Reason    string `json:"reason"`
	Blocked   string `json:"blocked"`
	Suspended bool   `json:"suspended"`
	Count     int64  `json:"count"`
}
type Stream struct {
	Stream        string  `json:"stream"`
	Pending       int64   `json:"pending"`
	Bytes         int64   `json:"bytes"`
	PendingSince  float64 `json:"pending_since"`
	DueSince      float64 `json:"due_since"`
	Unleased      int64   `json:"unleased"`
	UnleasedSince float64 `json:"unleased_since"`
	ActiveNext    *int64  `json:"active_next"`
	RetainedNext  *int64  `json:"retained_next"`
}

// State contains only aggregates, never customer data or payloads.
type State struct {
	Groups        []Group  `json:"groups"`
	Streams       []Stream `json:"streams"`
	OutboxPending int64    `json:"outbox_pending"`
	OutboxSince   float64  `json:"outbox_since"`
}
type Source struct {
	Head, PostgresHead, Earliest int32
	KVHead                       *int32
}

func New(network, role string, enabled bool) *Metrics {
	m := &Metrics{Registry: prometheus.NewRegistry(), desc: map[string]*prometheus.Desc{}}
	r := prometheus.WrapRegistererWith(prometheus.Labels{"network": network, "role": role}, m.Registry)
	m.registerer = r
	r.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	gauge := func(name, help string) prometheus.Gauge {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: prefix + name, Help: help})
		r.MustRegister(g)
		return g
	}
	gauge("delivery_enabled", "Whether this process permits delivery and test requests.").Set(boolValue(enabled))
	m.resident = gauge("resident_subscriptions", "Subscriptions currently resident in this worker.")
	m.addresses = gauge("resident_addresses", "Unique addresses in this worker's routing index.")
	m.pressure = gauge("scan_admission_paused", "Whether new scans are paused by storage pressure or a failed pressure check.")
	m.slots = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: prefix + "worker_slots", Help: "Running jobs and configured capacity by slot class."}, []string{"class", "kind"})
	m.delivery = prometheus.NewCounterVec(prometheus.CounterOpts{Name: prefix + "http_attempts_total", Help: "Observed HTTP attempts including retries; not unique deliveries or billing."}, []string{"stream", "outcome", "http_class"})
	m.httpDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: prefix + "http_duration_seconds", Help: "HTTP attempt duration including response drain.", Buckets: []float64{.01, .05, .1, .5, 1, 3, 5, 10, 15, 20}}, []string{"stream"})
	m.operations = prometheus.NewCounterVec(prometheus.CounterOpts{Name: prefix + "worker_operations_total", Help: "Worker store and maintenance operation outcomes. Replayed writes are not unique ACKs."}, []string{"operation", "outcome"})
	m.scans = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: prefix + "scan_duration_seconds", Help: "Complete worker scan passes, including page accumulation.", Buckets: []float64{.01, .05, .1, .5, 1, 3, 5, 10, 15}}, []string{"stream", "mode", "outcome"})
	m.exclusions = prometheus.NewCounterVec(prometheus.CounterOpts{Name: prefix + "jetton_exclusions_total", Help: "Observed jetton exclusions; includes rereads and is not a unique transfer count."}, []string{"reason"})
	m.sql = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: prefix + "sql_duration_seconds", Help: "SQL roundtrip duration; commit on the service pool includes synchronous replication wait. No SQL text or arguments exported.", Buckets: []float64{.001, .005, .01, .05, .1, .25, .5, 1, 3, 5, 10}}, []string{"pool", "operation", "outcome"})
	m.retries = prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "result_write_retries_total", Help: "Retries of an idempotent attempt result write without repeating HTTP."})
	r.MustRegister(m.slots, m.delivery, m.httpDuration, m.operations, m.scans, m.exclusions, m.sql, m.retries)
	m.describeCluster()
	r.MustRegister(m)
	return m
}
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{MaxRequestsInFlight: 2, Timeout: 5 * time.Second})
}
func boolValue(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
func bounded(v string, allowed ...string) string {
	for _, a := range allowed {
		if v == a {
			return v
		}
	}
	return "other"
}
func stream(v string) string { return bounded(v, "transactions", "jetton_transfers", "test") }
func outcome(err error) string {
	if err == nil {
		return "ok"
	}
	var p *pgconn.PgError
	if errors.As(err, &p) {
		switch p.Code {
		case "55P03":
			return "lock_timeout"
		case "57014":
			return "timeout"
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "error"
}
func (m *Metrics) Operation(op, result string) {
	if m != nil {
		m.operations.WithLabelValues(bounded(op, "claim", "renew", "checkpoint", "work_batch", "reserve", "apply_result", "save_pending", "source_state", "cleanup", "retention", "leadership", "state_sample"), bounded(result, "ok", "error", "stale", "not_due", "lock_timeout", "timeout", "canceled")).Inc()
	}
}
func (m *Metrics) ErrorOperation(op string, err error) { m.Operation(op, outcome(err)) }
func (m *Metrics) RetryResult() {
	if m != nil {
		m.retries.Inc()
	}
}
func (m *Metrics) Delivery(s string, status int, code string, err error, d time.Duration) {
	if m == nil {
		return
	}
	result := "http_error"
	class := "none"
	if status >= 100 && status < 600 {
		class = []string{"", "1xx", "2xx", "3xx", "4xx", "5xx"}[status/100]
	}
	switch {
	case err != nil:
		result = "internal_error"
	case status >= 200 && status < 300:
		result = "success"
	case status == 0:
		result = bounded(code, "connection_error", "timeout", "blocked", "proxy_unavailable", "internal_error")
	}
	m.delivery.WithLabelValues(stream(s), result, class).Inc()
	m.httpDuration.WithLabelValues(stream(s)).Observe(d.Seconds())
}
func (m *Metrics) Scan(s string, shared bool, result string, d time.Duration) {
	if m == nil {
		return
	}
	mode := "solo"
	if shared {
		mode = "shared"
	}
	m.scans.WithLabelValues(stream(s), mode, bounded(result, "ready", "source_not_ready", "source_data_unavailable", "error")).Observe(d.Seconds())
}
func (m *Metrics) Exclusion(reason string) {
	if m != nil {
		m.exclusions.WithLabelValues(bounded(reason, "receiver_failed", "sender_failed", "message_address_mismatch", "unsupported_sender_protocol", "sender_wallet_mismatch", "unrecognized_transfer", "unrecognized_wallet", "wallet_ownership_mismatch")).Inc()
	}
}

var classes = []string{"live_scan", "backfill_scan", "live_http", "backfill_http"}

func (m *Metrics) WorkerState(resident, addresses int, running, capacity [4]int, pressure bool) {
	if m == nil {
		return
	}
	m.resident.Set(float64(resident))
	m.addresses.Set(float64(addresses))
	m.pressure.Set(boolValue(pressure))
	for n, c := range classes {
		m.slots.WithLabelValues(c, "running").Set(float64(running[n]))
		m.slots.WithLabelValues(c, "capacity").Set(float64(capacity[n]))
	}
}
func (m *Metrics) Leader(v bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.leader = v
	if !v {
		m.state = nil
		m.stateAt = time.Time{}
		m.sourceAt = time.Time{}
		m.sourceUp = false
		m.stateUp = false
	}
}
func (m *Metrics) StateSample(s State, err error) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stateUp = err == nil
	if err == nil {
		m.state = &s
		m.stateAt = time.Now()
	}
}
func (m *Metrics) SourceSample(s Source, err error) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sourceUp = err == nil
	if err == nil {
		m.source = s
		m.sourceAt = time.Now()
	}
}
func reason(v string) string {
	return bounded(v, "", "manual", "endpoint_failing", "endpoint_gone", "payload_too_large", "source_data_unavailable", "history_unavailable", "source_not_ready")
}
func sqlOperation(sql string) string {
	fields := strings.Fields(sql)
	if len(fields) == 0 {
		return "other"
	}
	return bounded(strings.ToLower(fields[0]), "select", "with", "update", "insert", "delete", "begin", "commit", "rollback", "set")
}
