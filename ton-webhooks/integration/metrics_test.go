//go:build integration

package integration

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/observability"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
)

func metricsText(t *testing.T, m *observability.Metrics) string {
	t.Helper()
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	return w.Body.String()
}
func TestStateMetricsEligibilityAndPendingEnd(t *testing.T) {
	f := newServiceFixture(t)
	a := f.create(t, "due")
	g := f.active(t, a)
	storeOK(t, f.s.SavePending(f.ctx, g, pending(g, "due")))
	b := f.create(t, "backoff")
	gb := f.active(t, b)
	storeOK(t, f.s.SavePending(f.ctx, gb, pending(gb, "backoff")))
	paused := f.create(t, "paused")
	gp := f.active(t, paused)
	storeOK(t, f.s.SavePending(f.ctx, gp, pending(gp, "paused")))
	_, err := f.s.Pause(f.ctx, ref(paused))
	storeOK(t, err)
	cmd := createCommand("suspended-owner", "suspended")
	s, err := f.s.CreatePaused(f.ctx, cmd)
	storeOK(t, err)
	gs := f.active(t, s)
	storeOK(t, f.s.SavePending(f.ctx, gs, pending(gs, "suspended")))
	storeOK(t, f.s.SetSuspended(f.ctx, "suspended-owner", true))
	expired := f.create(t, "expired")
	f.exec(t, "update subscriptions set status='expired' where id=$1", expired.ID)
	f.exec(t, "update leases set worker_id=null,lease_until=null")
	f.exec(t, "update subscriptions set status_changed_at=now()-interval '10 minutes'")
	f.exec(t, "update delivery_state set updated_at=now()-interval '10 minutes'")
	f.exec(t, "update pending_batches set created_at=now()-interval '1 hour',next_attempt_at=now()-interval '5 minutes'")
	f.exec(t, "update pending_batches set next_attempt_at=now()+interval '1 hour' where subscription_id=$1", b.ID)
	f.exec(t, "update outbox set created_at=now()-interval '20 minutes'")
	expectedOutbox := f.count(t, "select count(*) from outbox where acked_at is null")
	state, err := f.s.MetricsState(f.ctx, domain.Mainnet)
	storeOK(t, err)
	if len(state.Streams) != 1 {
		t.Fatal(state)
	}
	v := state.Streams[0]
	if v.Pending != 4 || v.Bytes == 0 || v.Unleased != 1 || v.ActiveNext == nil || *v.ActiveNext != 100 || v.RetainedNext == nil || *v.RetainedNext != 106 || state.OutboxPending != int64(expectedOutbox) {
		t.Fatalf("bad aggregates: %+v %+v", v, state)
	}
	now := float64(time.Now().Unix())
	if now-v.DueSince < 299 || now-v.DueSince > 305 || now-v.PendingSince < 3599 || now-v.UnleasedSince < 299 {
		t.Fatal("wrong eligibility age", v)
	}
	// Pending age remains visible while no subscription is eligible for sending.
	f.exec(t, "update subscriptions set status='paused' where status='active'")
	state, err = f.s.MetricsState(f.ctx, domain.Mainnet)
	storeOK(t, err)
	v = state.Streams[0]
	if v.DueSince != 0 || v.Unleased != 0 || v.ActiveNext != nil || v.Pending != 4 {
		t.Fatal(v)
	}
	m := observability.New("mainnet", "worker", true)
	m.Leader(true)
	m.StateSample(state, nil)
	// Scraping uses the cached sample even when all database connections are busy.
	var release []func()
	for range f.pool.Config().MaxConns {
		conn, err := f.pool.Acquire(f.ctx)
		storeOK(t, err)
		release = append(release, conn.Release)
	}
	defer func() {
		for _, fn := range release {
			fn()
		}
	}()
	raw := metricsText(t, m)
	for _, secret := range []string{a.ID, paused.ID, "suspended-owner", "example.com", string(fixtureAccount)} {
		if strings.Contains(raw, secret) {
			t.Fatal("customer data in metrics", secret)
		}
	}
	for _, fn := range release {
		fn()
	}
	release = nil
	empty, err := f.s.MetricsState(f.ctx, domain.Testnet)
	storeOK(t, err)
	if len(empty.Groups) != 0 || len(empty.Streams) != 0 {
		t.Fatal("cross-network subscription metrics")
	}
}
func TestDisabledWorkerDoesNotBlockMaintenanceLeadership(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	rf.useHot(t)
	c := f.create(t, "metrics-disabled")
	rf.exec(t, "update _ton_hot_cold_split set seqno=102")
	reader := newAvailableReader(rf)
	m := observability.New("mainnet", "worker", false)
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: reader, Sender: proxySender(t), Network: domain.Mainnet, ID: "metrics", Metrics: m, Enabled: func() bool { return false }})
	// Wait for the monitor tick. Disabled workers must not hold the maintenance
	// lock and prevent enabled workers from sweeping retention during a rollout.
	time.Sleep(5500 * time.Millisecond)
	leader, err := f.s.TryMaintenanceLeader(f.ctx, domain.Mainnet)
	storeOK(t, err)
	if leader == nil {
		t.Fatal("disabled worker held maintenance leadership")
	}
	leader.Close()
	if f.get(t, c).Status != "paused" || reader.opens.Load() != 0 {
		t.Fatal("disabled worker changed state or opened source")
	}
	raw := metricsText(t, m)
	if !strings.Contains(raw, `delivery_enabled{network="mainnet",role="worker"} 0`) || strings.Contains(raw, "ton_webhooks_pending_bytes") {
		t.Fatal(raw)
	}
	stop()
}

func TestLeaderReportsSourceFailureWithoutLosingState(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	f.create(t, "metrics-source")
	reader := newAvailableReader(rf)
	m := observability.New("mainnet", "worker", true)
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: reader, Sender: proxySender(t), Network: domain.Mainnet, ID: "metrics-source", Metrics: m, Enabled: func() bool { return true }})
	eventually(t, func() bool {
		return strings.Contains(metricsText(t, m), `source_probe_success{network="mainnet",role="worker"} 1`)
	})
	reader.offline.Store(true)
	eventually(t, func() bool {
		return strings.Contains(metricsText(t, m), `source_probe_success{network="mainnet",role="worker"} 0`)
	})
	if !strings.Contains(metricsText(t, m), `state_sample_success{network="mainnet",role="worker"} 1`) {
		t.Fatal("source outage removed service state")
	}
	stop()
	if strings.Contains(metricsText(t, m), "ton_webhooks_pending_bytes") {
		t.Fatal("stopped leader exports stale state")
	}
}

func TestWorkerObservesRealDelivery(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	c := f.create(t, "metrics-send")
	// The normal fixture receiver returns 204 through the real proxy.
	f.exec(t, "update subscriptions set url=$1 where id=$2", realEndpoint(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }), c.ID)
	_, err := f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	m := observability.New("mainnet", "worker", true)
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: proxySender(t), Network: domain.Mainnet, ID: "metrics-delivery", Metrics: m, Enabled: func() bool { return true }})
	eventually(t, func() bool {
		return strings.Contains(metricsText(t, m), `http_attempts_total{http_class="2xx",network="mainnet",outcome="success",role="worker",stream="transactions"} 1`)
	})
	eventually(t, func() bool { return f.count(t, "select count(*) from delivery_log where result='succeeded'") > 0 })
	stop()
	raw := metricsText(t, m)
	if !strings.Contains(raw, `operation="apply_result",outcome="ok"`) || !strings.Contains(raw, `outcome="ready",role="worker",stream="transactions"`) {
		t.Fatal("missing scan/persistence observation", raw)
	}
	// The sampler respects cancellation and returns no partial successful state.
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	_, err = f.s.MetricsState(ctx, domain.Mainnet)
	if err == nil {
		t.Fatal("canceled sample succeeded")
	}
}

func TestRunningMetricsListeners(t *testing.T) {
	client := &http.Client{Timeout: time.Second}
	for _, role := range []struct{ name, port, role string }{{"API_METRICS", "18484", "api"}, {"WORKER_METRICS", "18485", "worker"}} {
		response, err := client.Get("http://" + testAddress(role.name, role.port) + "/metrics")
		storeOK(t, err)
		raw, err := io.ReadAll(response.Body)
		response.Body.Close()
		storeOK(t, err)
		if response.StatusCode != 200 || !strings.Contains(string(raw), `pool_max_connections{network="mainnet",pool="service",role="`+role.role+`"}`) {
			t.Fatal(role, response.StatusCode, string(raw))
		}
	}
}
