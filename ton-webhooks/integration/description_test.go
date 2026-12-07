//go:build integration

package integration

import (
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

func TestDescriptionKeepsScanGuardAndAddressSnapshot(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "description")
	g := f.active(t, c)
	states, err := f.s.WorkBatch(f.ctx, []store.Guard{g}, nil)
	storeOK(t, err)
	snapshot := states[c.ID].Snapshot
	var progress store.ScanProgress
	progress.Observe(g, time.Now())
	storeOK(t, progress.Advance(g, complete(102)))
	changed, err := f.s.Patch(f.ctx, ref(c), false, func(s store.Subscription) (store.SubscriptionConfig, error) {
		cfg := s.Config
		cfg.Description = "new label"
		return cfg, nil
	}, nil)
	storeOK(t, err)
	if changed.Subscription.ConfigVersion != g.ConfigVersion || changed.Subscription.Config.Description != "new label" {
		t.Fatal("description changed routing version or was not saved")
	}
	states, err = f.s.WorkBatch(f.ctx, []store.Guard{g}, map[string]*store.Snapshot{c.ID: snapshot})
	storeOK(t, err)
	state := states[c.ID]
	progress.Observe(state.Guard, time.Now())
	if &state.Snapshot.Addresses[0] != &snapshot.Addresses[0] || progress.Cursor() != complete(102) {
		t.Fatal("description invalidated address cache or empty progress")
	}
	storeOK(t, f.s.SavePending(f.ctx, g, pending(g, "unchanged-guard")))
}
