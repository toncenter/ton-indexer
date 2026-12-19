package observability

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	return w.Body.String()
}
func TestMetricsPrivacyAndOutcomes(t *testing.T) {
	m := New("mainnet", "worker", true)
	m.Delivery("transactions", 204, "", nil, time.Second)
	m.Delivery("jetton_transfers", 0, "proxy_unavailable", nil, time.Second)
	m.Delivery("test", 503, "", nil, time.Second)
	m.Delivery("secret-address", 0, "secret-url", nil, time.Second)
	m.ErrorOperation("reserve", &pgconn.PgError{Code: "55P03", Message: "secret-sql"})
	m.Operation("apply_result", "stale")
	m.Exclusion("secret-wallet")
	tracer := m.Tracer("service")
	ctx := tracer.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "commit /* secret-sql */", Args: []any{"secret-owner"}})
	tracer.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: context.DeadlineExceeded})
	raw := scrape(t, m)
	for _, want := range []string{
		`http_attempts_total{http_class="2xx",network="mainnet",outcome="success",role="worker",stream="transactions"} 1`,
		`http_attempts_total{http_class="none",network="mainnet",outcome="proxy_unavailable",role="worker",stream="jetton_transfers"} 1`,
		`operation="reserve",outcome="lock_timeout"`, `operation="apply_result",outcome="stale"`,
		`sql_duration_seconds_count{network="mainnet",operation="commit",outcome="timeout",pool="service",role="worker"} 1`,
	} {
		if !strings.Contains(raw, want) {
			t.Fatal("missing metric", want, raw)
		}
	}
	if strings.Contains(raw, "secret-") {
		t.Fatal("unbounded/customer label exported")
	}
}
func TestClusterSamplesFreshnessAndLeadership(t *testing.T) {
	m := New("testnet", "worker", false)
	next := int64(100)
	state := State{Groups: []Group{{Stream: "transactions", Status: "paused", Reason: "manual", Count: 2}}, Streams: []Stream{{Stream: "transactions", Pending: 1, Bytes: 42, PendingSince: float64(time.Now().Add(-time.Hour).Unix()), ActiveNext: &next, RetainedNext: &next}}, OutboxPending: 1}
	m.Leader(true)
	m.StateSample(state, nil)
	m.SourceSample(Source{Head: 105, PostgresHead: 110, Earliest: 90, StateHead: 105}, nil)
	raw := scrape(t, m)
	for _, want := range []string{`ton_webhooks_source_state_head_mc_seqno{network="testnet",role="worker"} 105`, `ton_webhooks_delivery_enabled{network="testnet",role="worker"} 0`, `delivery_lag_blocks{network="testnet",role="worker",stream="transactions"} 6`, `retention_headroom_blocks{network="testnet",role="worker",stream="transactions"} 10`, `delivery_due_oldest_age_seconds{network="testnet",role="worker",stream="transactions"} 0`} {
		if !strings.Contains(raw, want) {
			t.Fatal(want, raw)
		}
	}
	before := m.stateAt
	m.StateSample(State{}, errors.New("offline"))
	m.SourceSample(Source{}, errors.New("offline"))
	if m.stateAt != before || m.state.Streams[0].Bytes != 42 {
		t.Fatal("failure replaced last good sample")
	}
	raw = scrape(t, m)
	for _, name := range []string{"state_sample_success", "source_probe_success"} {
		if !strings.Contains(raw, `ton_webhooks_`+name+`{network="testnet",role="worker"} 0`) {
			t.Fatal(raw)
		}
	}
	m.Leader(false)
	raw = scrape(t, m)
	if strings.Contains(raw, "ton_webhooks_pending_bytes") || strings.Contains(raw, "ton_webhooks_source_head_mc_seqno") {
		t.Fatal("follower exported stale cluster state")
	}
	m.Leader(true)
	raw = scrape(t, m)
	if !strings.Contains(raw, `state_sample_timestamp_seconds{network="testnet",role="worker"} 0`) {
		t.Fatal("new leader inherited old freshness")
	}
}
func TestConcurrentObservationAndScrape(t *testing.T) {
	m := New("mainnet", "worker", true)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 30 {
				m.Leader(true)
				m.StateSample(State{}, nil)
				m.SourceSample(Source{Head: 100}, nil)
				m.Delivery("transactions", 200, "", nil, time.Millisecond)
				scrape(t, m)
				m.Leader(false)
			}
		})
	}
	wg.Wait()
}
