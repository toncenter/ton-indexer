//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

func TestExternalPreparationDoesNotLockOwner(t *testing.T) {
	for _, operation := range []string{"create", "resume", "patch"} {
		t.Run(operation, func(t *testing.T) {
			f := newServiceFixture(t)
			peer := f.create(t, "peer")
			g := f.active(t, peer)
			target := f.create(t, "target")
			started, release := make(chan struct{}), make(chan struct{})
			block := func() error {
				close(started)
				select {
				case <-release:
					return nil
				case <-f.ctx.Done():
					return f.ctx.Err()
				}
			}
			done := make(chan error, 1)
			defer func() { close(release); storeOK(t, <-done) }()
			go func() {
				var err error
				switch operation {
				case "create":
					c := createCommand("alice", "external-create")
					c.ResolveStart = func(context.Context) (store.StartPosition, error) { return store.StartPosition{MCSeqno: 100}, block() }
					_, err = f.s.CreatePaused(f.ctx, c)
				case "resume":
					r := ref(target)
					r.ResolveEarliest = func(context.Context) (*int32, error) { n := int32(100); return &n, block() }
					_, err = f.s.Resume(f.ctx, r)
				case "patch":
					_, err = f.s.Patch(f.ctx, ref(target), true, func(s store.Subscription) (store.SubscriptionConfig, error) {
						c := s.Config
						c.URL = "https://example.com/new"
						return c, nil
					}, block)
				}
				done <- err
			}()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("preparation did not start")
			}
			// Slow client DNS or source reads must not hold a service connection.
			if n := f.pool.Stat().AcquiredConns(); n != 0 {
				t.Fatalf("preparation holds %d service connections", n)
			}
			p := pending(g, "peer-progress")
			storeOK(t, f.s.SavePending(f.ctx, g, p))
			a, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
			storeOK(t, err)
			storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 204}))
		})
	}
}
