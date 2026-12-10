package worker

import (
	"errors"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
)

// Independent queues reserve capacity for live work while historical scans and
// slow retries remain bounded. A scan slot includes discovery, decode and save.
type Budgets struct {
	MaxSubscriptions                                 int
	LiveScans, BackfillScans, LiveHTTP, BackfillHTTP int
	LiveRows, BackfillRows                           int
	BackfillLag                                      int
	MaxPendingBytes                                  int64
	// EndpointHTTP and OwnerHTTP bound concurrent attempts per origin and per
	// owner, so neither one slow origin nor one owner with many origins can
	// hold every HTTP slot.
	EndpointHTTP, OwnerHTTP int
}

func DefaultBudgets() Budgets {
	return Budgets{MaxSubscriptions: 64, LiveScans: 1, BackfillScans: 1, LiveHTTP: 4, BackfillHTTP: 1,
		LiveRows: 128, BackfillRows: 64,
		BackfillLag: 32, MaxPendingBytes: 1 << 30, EndpointHTTP: 2, OwnerHTTP: 2}
}

func (b Budgets) Validate() error {
	for _, n := range []int{b.MaxSubscriptions, b.LiveScans, b.BackfillScans, b.LiveHTTP, b.BackfillHTTP, b.EndpointHTTP, b.OwnerHTTP, b.LiveRows, b.BackfillRows, b.BackfillLag} {
		if n < 1 {
			return errors.New("worker budgets must be positive")
		}
	}
	if b.LiveRows > 1000 || b.BackfillRows > 1000 || b.MaxPendingBytes < 1 {
		return errors.New("invalid source or storage budgets")
	}
	return nil
}
func (b Budgets) sourceLimits(backfill bool) source.Limits {
	l := source.Limits{MaxRows: b.LiveRows, MaxDuration: source.MaxSnapshotDuration}
	if backfill {
		l.MaxRows = b.BackfillRows
	}
	return l
}
