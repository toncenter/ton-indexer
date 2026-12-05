//go:build integration

package integration

import (
	"fmt"
	"testing"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

func TestRetentionLeaderAndMultiBatchSweep(t *testing.T) {
	f := newServiceFixture(t)
	leader, err := f.s.TryMaintenanceLeader(f.ctx, domain.Mainnet)
	storeOK(t, err)
	if leader == nil {
		t.Fatal("no leader")
	}
	other, err := f.s.TryMaintenanceLeader(f.ctx, domain.Mainnet)
	storeOK(t, err)
	if other != nil {
		other.Close()
		t.Fatal("two maintenance leaders")
	}
	leader.Close()
	// Closing a socket does not wait for PostgreSQL to process Terminate and
	// release the session lock. A contender may need the next polling attempt.
	eventually(t, func() bool {
		leader, err = f.s.TryMaintenanceLeader(f.ctx, domain.Mainnet)
		storeOK(t, err)
		return leader != nil
	})
	defer leader.Close()
	storeOK(t, leader.Check(f.ctx))
	for n := 0; n < 130; n++ {
		cmd := createCommand(fmt.Sprint(n), "retention")
		_, err = f.s.CreatePaused(f.ctx, cmd)
		storeOK(t, err)
	}
	after, err := f.s.SweepRetention(f.ctx, domain.Mainnet, 101, 103, 10, "")
	storeOK(t, err)
	if after != "" || f.count(t, "select count(*) from subscriptions where status='expired'") != 130 {
		t.Fatal("sweep stopped at first batch", after)
	}
}
