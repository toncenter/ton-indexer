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

func TestWorkerShutdownFinishesHTTPAndACK(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	c := f.create(t, "shutdown")
	g := f.active(t, c)
	storeOK(t, f.s.SavePending(f.ctx, g, pending(g, "drain")))
	storeOK(t, f.s.Release(f.ctx, g))
	started := make(chan context.Context, 1)
	finish := make(chan struct{})
	sender := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
		started <- ctx
		select {
		case <-finish:
			return store.Result{StatusCode: 204}, nil
		case <-ctx.Done():
			return store.Result{}, ctx.Err()
		}
	})
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	w := &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "drain", Enabled: func() bool { return true }}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	var sending context.Context
	select {
	case sending = <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP not started")
	}
	cancel()
	select {
	case <-sending.Done():
		t.Fatal("shutdown canceled an in-flight request")
	case <-time.After(100 * time.Millisecond):
	}
	close(finish)
	select {
	case err := <-done:
		storeOK(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not drain")
	}
	state := f.get(t, c)
	if state.Pending != nil || state.Cursor != complete(105) {
		t.Fatal("graceful shutdown lost HTTP acknowledgement", state)
	}
}
