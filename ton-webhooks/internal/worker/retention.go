package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/observability"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

// Independent of delivery slots and lease renewals: a source outage must not
// hold up saved-body retries. Failure to read bounds never means data expiry.
func (w *Worker) monitor(ctx context.Context) {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	after := ""
	var cleanup, sample time.Time
	var leader *store.MaintenanceLeader
	defer func() {
		w.Metrics.Leader(false)
		if leader != nil {
			leader.Close()
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if !w.enabled() {
			if leader != nil {
				leader.Close()
				leader = nil
			}
			w.Metrics.Leader(false)
			continue
		}
		probe, done := context.WithTimeout(ctx, time.Second)
		if leader != nil && leader.Check(probe) != nil {
			leader.Close()
			leader = nil
		}
		if leader == nil {
			var err error
			leader, err = w.Store.TryMaintenanceLeader(probe, w.Network)
			w.observe("leadership", err)
		}
		done()
		w.Metrics.Leader(leader != nil)
		if leader == nil {
			continue
		}
		if w.Metrics != nil && !time.Now().Before(sample) {
			sample = time.Now().Add(30 * time.Second)
			state, err := w.Store.MetricsState(ctx, w.Network)
			w.Metrics.StateSample(state, err)
			w.observe("state_sample", err)
		}
		if !time.Now().Before(cleanup) {
			cleanup = time.Now().Add(time.Minute)
			job, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := w.Store.Cleanup(job)
			w.observe("cleanup", err)
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Warn("webhook cleanup failed")
			}
		}
		job, cancel := context.WithTimeout(ctx, 5*time.Second)
		s, err := w.Reader.Open(job, w.Network, domain.Transactions, source.Limits{MaxRows: 1, MaxDuration: 5 * time.Second})
		var b source.Bounds
		if err == nil {
			b = s.Bounds()
			closeCtx, done := context.WithTimeout(context.Background(), time.Second)
			err = s.Close(closeCtx)
			done()
		}
		w.Metrics.SourceSample(observability.Source{Head: b.HeadMCSeqno, PostgresHead: b.PostgresHeadMCSeqno, Earliest: b.MinAvailableMCSeqno, StateHead: b.StateHeadMCSeqno}, err)
		if err == nil {
			w.head.Store(int64(b.HeadMCSeqno))
			var next string
			next, err = w.Store.SweepRetention(job, w.Network, b.MinAvailableMCSeqno, b.HeadMCSeqno, w.RetentionWarningBlocks, after)
			w.observe("retention", err)
			after = next // includes batches committed before a later timeout
			if err != nil && ctx.Err() == nil {
				slog.Warn("retention sweep failed")
			}
		}
		cancel()
	}
}
