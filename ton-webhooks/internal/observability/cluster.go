package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"time"
)

func (m *Metrics) describeCluster() {
	for name, help := range map[string]string{
		"maintenance_leader":             "Whether this worker currently holds maintenance leadership.",
		"state_sample_success":           "Whether the latest service-state sample succeeded (leader only).",
		"state_sample_timestamp_seconds": "Unix time of the last successful service-state sample (leader only).",
		"source_probe_success":           "Whether the latest leader source bounds probe succeeded.",
		"source_probe_timestamp_seconds": "Unix time of the last successful source bounds probe.",
		"source_head_mc_seqno":           "Effective ready masterchain head, bounded by PostgreSQL and Kvrocks.",
		"source_postgres_head_mc_seqno":  "Finalized PostgreSQL masterchain head.",
		"source_kvrocks_head_mc_seqno":   "Watermark of the selected Kvrocks node; absent in PostgreSQL-only mode.",
		"source_earliest_mc_seqno":       "Earliest available masterchain block.",
		"outbox_pending":                 "Unacknowledged control events, including currently leased events.",
		"outbox_oldest_age_seconds":      "Age of the oldest unacknowledged control event.",
	} {
		m.desc[name] = prometheus.NewDesc(prefix+name, help, nil, nil)
	}
	m.desc["subscriptions"] = prometheus.NewDesc(prefix+"subscriptions", "Subscription counts, including paused, suspended and expired subscriptions.", []string{"stream", "status", "reason", "blocked_reason", "suspended"}, nil)
	for name, help := range map[string]string{
		"pending_batches": "Saved batches across all subscription states.", "pending_bytes": "Saved body bytes across all subscription states.",
		"pending_oldest_age_seconds":      "Age of the oldest saved batch, including paused subscriptions.",
		"delivery_due_oldest_age_seconds": "Overdue age of the oldest active, unsuspended batch eligible for retry.",
		"unleased_subscriptions":          "Active, unsuspended subscriptions eligible for work without a valid lease; scheduled retries are excluded.",
		"unleased_oldest_age_seconds":     "Age since the oldest unleased eligible subscription last became eligible.",
		"delivery_lag_blocks":             "Maximum scan lag from durable active, unsuspended cursors; empty in-memory progress may lag by a checkpoint interval.",
		"retention_headroom_blocks":       "Minimum next required block minus hot boundary for nonexpired subscriptions, using pending end where present. Includes paused/suspended subscriptions.",
	} {
		m.desc[name] = prometheus.NewDesc(prefix+name, help, []string{"stream"}, nil)
	}
}
func (m *Metrics) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range m.desc {
		ch <- d
	}
}
func unix(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UnixNano()) / 1e9
}
func age(now, since float64) float64 {
	if since == 0 {
		return 0
	}
	return max(0, now-since)
}
func (m *Metrics) Collect(ch chan<- prometheus.Metric) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	put := func(name string, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(m.desc[name], prometheus.GaugeValue, v, labels...)
	}
	put("maintenance_leader", boolValue(m.leader))
	if !m.leader {
		return
	}
	put("state_sample_success", boolValue(m.stateUp))
	put("state_sample_timestamp_seconds", unix(m.stateAt))
	put("source_probe_success", boolValue(m.sourceUp))
	put("source_probe_timestamp_seconds", unix(m.sourceAt))
	if !m.sourceAt.IsZero() {
		put("source_head_mc_seqno", float64(m.source.Head))
		put("source_postgres_head_mc_seqno", float64(m.source.PostgresHead))
		put("source_earliest_mc_seqno", float64(m.source.Earliest))
		if m.source.KVHead != nil {
			put("source_kvrocks_head_mc_seqno", float64(*m.source.KVHead))
		}
	}
	if m.state == nil {
		return
	}
	s := m.state
	now := unix(time.Now())
	put("outbox_pending", float64(s.OutboxPending))
	put("outbox_oldest_age_seconds", age(now, s.OutboxSince))
	// Several unknown reasons can normalize to the same bounded label set.
	groups := map[[5]string]int64{}
	for _, g := range s.Groups {
		suspended := "false"
		if g.Suspended {
			suspended = "true"
		}
		key := [5]string{stream(g.Stream), bounded(g.Status, "active", "paused", "expired"), reason(g.Reason), reason(g.Blocked), suspended}
		groups[key] += g.Count
	}
	for labels, count := range groups {
		put("subscriptions", float64(count), labels[:]...)
	}
	for _, s := range s.Streams {
		label := stream(s.Stream)
		for n, v := range map[string]float64{"pending_batches": float64(s.Pending), "pending_bytes": float64(s.Bytes), "pending_oldest_age_seconds": age(now, s.PendingSince), "delivery_due_oldest_age_seconds": age(now, s.DueSince), "unleased_subscriptions": float64(s.Unleased), "unleased_oldest_age_seconds": age(now, s.UnleasedSince)} {
			put(n, v, label)
		}
		if !m.sourceAt.IsZero() {
			if s.ActiveNext != nil {
				put("delivery_lag_blocks", max(0, float64(m.source.Head)-float64(*s.ActiveNext)+1), label)
			}
			if s.RetainedNext != nil {
				put("retention_headroom_blocks", float64(*s.RetainedNext)-float64(m.source.Earliest), label)
			}
		}
	}
}
