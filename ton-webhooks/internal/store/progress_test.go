package store

import (
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

func TestPostponedCheckpointWaitsFullInterval(t *testing.T) {
	start := domain.Cursor{Network: domain.Mainnet, EventType: domain.Transactions, MCSeqno: 10, BlockComplete: true}
	g := Guard{SubscriptionID: "s", WorkerID: "w", LeaseToken: 1, ConfigVersion: 1, ExpectedCursor: start}
	now := time.Unix(1000, 0)
	var p ScanProgress
	p.Observe(g, now)
	to := start
	to.MCSeqno = 20
	if err := p.Advance(g, to); err != nil {
		t.Fatal(err)
	}
	if _, due := p.Due(now.Add(CheckpointInterval - time.Millisecond)); due {
		t.Fatal("due before the interval")
	}
	later := now.Add(CheckpointInterval)
	cp, due := p.Due(later)
	if !due || cp.To != to || cp.Guard != g {
		t.Fatal("not due after the interval", cp, due)
	}
	// Not applied (for example, a pending batch exists): no retry on the next tick.
	p.Postpone(later)
	if _, due := p.Due(later.Add(50 * time.Millisecond)); due {
		t.Fatal("rejected checkpoint retried on the next tick")
	}
	if _, due := p.Due(later.Add(CheckpointInterval)); !due {
		t.Fatal("postponed checkpoint never retried")
	}
}
