//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
)

func TestServiceOutagesDoNotExpireEndpointFailures(t *testing.T) {
	// "few": the day passed during a worker outage, so the endpoint was barely tried.
	for _, scenario := range []string{"proxy", "few", "disabled", "endpoint"} {
		t.Run(scenario, func(t *testing.T) {
			f := newServiceFixture(t)
			c := f.create(t, scenario)
			g := f.active(t, c)
			p := pending(g, scenario)
			storeOK(t, f.s.SavePending(f.ctx, g, p))
			f.exec(t, "update delivery_state set failing_since=clock_timestamp()-interval '25 hours'")
			f.exec(t, "update pending_batches set next_attempt_at=clock_timestamp(),consecutive_failures=$1", store.FailuresBeforePause-1)
			failingSince := f.get(t, c).FailingSince
			if scenario == "disabled" {
				storeOK(t, f.s.Release(f.ctx, g))
				rf := newReaderFixture(t)
				sender := senderFunc(func(context.Context, store.Attempt) (store.Result, error) {
					t.Error("disabled worker sent HTTP")
					return store.Result{}, nil
				})
				stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "disabled", Enabled: func() bool { return false }})
				time.Sleep(1200 * time.Millisecond)
				stop()
			} else {
				if scenario == "few" {
					f.exec(t, "update pending_batches set next_attempt_at=clock_timestamp()-interval '2 hours',consecutive_failures=0")
				}
				a, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
				storeOK(t, err)
				result := store.Result{StatusCode: 503}
				if scenario == "proxy" {
					result = store.Result{ErrorCode: "proxy_unavailable"}
				}
				storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, result))
			}
			s := f.get(t, c)
			want := "active"
			if scenario == "endpoint" {
				want = "paused"
			}
			if s.Status != want || s.Pending == nil {
				t.Fatal("outage attributed to endpoint", scenario, s)
			}
			if scenario == "proxy" && (s.FailingSince == nil || !s.FailingSince.Equal(*failingSince) || f.count(t, "select consecutive_failures from pending_batches") != store.FailuresBeforePause-1) {
				t.Fatal("proxy outage changed the endpoint failure cycle", s)
			}
		})
	}
}
