package crud

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const statePollInterval = 100 * time.Millisecond

type stateWatermark struct {
	value     int32
	epoch     string
	sampledAt time.Time
}

type stateReplica struct {
	pool    *pgxpool.Pool
	role    string
	primary atomic.Pointer[stateWatermark]
	cancel  context.CancelFunc
	done    chan struct{}
}

func newStateReplica(primary, replica *pgxpool.Pool, role string) *stateReplica {
	ctx, cancel := context.WithCancel(context.Background())
	r := &stateReplica{pool: replica, role: role, cancel: cancel, done: make(chan struct{})}
	go r.pollPrimary(ctx, primary)
	return r
}

func (r *stateReplica) close() {
	r.cancel()
	<-r.done
	r.pool.Close()
}

func (r *stateReplica) pollPrimary(ctx context.Context, pool *pgxpool.Pool) {
	defer close(r.done)
	ticker := time.NewTicker(statePollInterval)
	defer ticker.Stop()
	for {
		probe, cancel := context.WithTimeout(ctx, statePollInterval)
		w := &stateWatermark{sampledAt: time.Now()}
		err := pool.QueryRow(probe, `SELECT value, writer_epoch::text FROM _ton_state_watermark WHERE id=1`).Scan(&w.value, &w.epoch)
		cancel()
		if err != nil {
			w = nil
		}
		r.primary.Store(w)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Allow one poll to finish, but never keep a sample if polling stalls.
func (r *stateReplica) watermark() *stateWatermark {
	w := r.primary.Load()
	if w == nil || time.Since(w.sampledAt) >= 2*statePollInterval {
		return nil
	}
	return w
}

// HAProxy can pick a different replica for each connection. Check the snapshot
// that will serve the page against the latest sample, even after a pool wait.
func (r *stateReplica) snapshot(ctx context.Context, opts pgx.TxOptions) pgx.Tx {
	if r.watermark() == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	tx, err := r.pool.BeginTx(ctx, opts)
	if err != nil {
		return nil
	}
	var value int32
	var epoch string
	err = tx.QueryRow(ctx, `SELECT w.value, w.writer_epoch::text
		FROM _ton_state_watermark w JOIN ton_db_version v USING (id)
		WHERE w.id=1 AND v.major=1 AND v.minor=4 AND v.role=$1`, r.role).Scan(&value, &epoch)
	w := r.watermark()
	if err != nil || w == nil || epoch != w.epoch || value < w.value {
		closeStateSnapshot(tx)
		return nil
	}
	return tx
}
