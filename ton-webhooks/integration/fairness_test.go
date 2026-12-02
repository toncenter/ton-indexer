//go:build integration

package integration

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
)

func TestWorkerServesMoreSubscriptionsThanResidentLimit(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	for n := 0; n < 3; n++ {
		c := f.create(t, fmt.Sprint(n))
		g := f.active(t, c)
		storeOK(t, f.s.SavePending(f.ctx, g, pending(g, fmt.Sprintf("fair-%d", n))))
	}
	f.exec(t, "update leases set worker_id=null,lease_until=null")
	var deliveries atomic.Int32
	sender := senderFunc(func(context.Context, store.Attempt) (store.Result, error) {
		deliveries.Add(1)
		return store.Result{StatusCode: 204}, nil
	})
	b := worker.DefaultBudgets()
	b.MaxSubscriptions = 1
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "fair", Enabled: func() bool { return true }, Budgets: b})
	defer stop()
	deadline := time.Now().Add(18 * time.Second)
	for time.Now().Before(deadline) {
		if f.count(t, "select count(*) from pending_batches") == 0 {
			if deliveries.Load() != 3 {
				t.Fatal("unexpected delivery count", deliveries.Load())
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("resident limit starved queued subscriptions", deliveries.Load())
}

func TestClaimSkipsPendingWaitingForRetry(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "backoff")
	g := f.active(t, c)
	storeOK(t, f.s.SavePending(f.ctx, g, pending(g, "backoff")))
	storeOK(t, f.s.Release(f.ctx, g))
	f.exec(t, "update pending_batches set next_attempt_at=clock_timestamp()+interval '1 hour'")
	claims, err := f.s.ClaimNetwork(f.ctx, "backoff", 1, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	if len(claims) != 0 {
		t.Fatal("claimed a subscription waiting for its retry")
	}
	f.exec(t, "update pending_batches set next_attempt_at=clock_timestamp()")
	claims, err = f.s.ClaimNetwork(f.ctx, "backoff", 1, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	if len(claims) != 1 {
		t.Fatal("due retry was not claimed")
	}
}
