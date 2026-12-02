//go:build integration

package integration

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
)

func TestWorkerRetriesACKWithoutRepeatingHTTP(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	c := f.create(t, "ack-lock")
	g := f.active(t, c)
	storeOK(t, f.s.SavePending(f.ctx, g, pending(g, "ack-retry")))
	storeOK(t, f.s.Release(f.ctx, g))
	var calls atomic.Int32
	sender := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
		calls.Add(1)
		tx, err := f.pool.Begin(ctx)
		if err != nil {
			return store.Result{}, err
		}
		if _, err = tx.Exec(ctx, "select id from owners where id='alice' for update"); err != nil {
			_ = tx.Rollback(ctx)
			return store.Result{}, err
		}
		// Longer than Store's 250 ms lock timeout: the first ACK write fails.
		time.AfterFunc(800*time.Millisecond, func() { _ = tx.Rollback(context.Background()) })
		return store.Result{StatusCode: 204}, nil
	})
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "ack-retry", Enabled: func() bool { return true }})
	eventually(t, func() bool { return f.get(t, c).Pending == nil })
	stop()
	if calls.Load() != 1 || f.get(t, c).Cursor != complete(105) {
		t.Fatal("ACK retry repeated HTTP or lost cursor", calls.Load())
	}
}
