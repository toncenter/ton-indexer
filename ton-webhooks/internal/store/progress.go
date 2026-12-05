package store

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/jackc/pgx/v5"
	"slices"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

func (s *Postgres) SavePending(ctx context.Context, g Guard, p Pending) error {
	if p.DeliveryID == "" || len(p.Body) == 0 || p.EventCount <= 0 {
		return ErrInvalid
	}
	if err := forward(g.ExpectedCursor, p.CursorTo); err != nil {
		return err
	}
	from, err := encodeCursor(g.ExpectedCursor)
	if err != nil {
		return err
	}
	to, err := encodeCursor(p.CursorTo)
	if err != nil {
		return err
	}
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	r, err := s.workerRow(ctx, tx, g)
	if err != nil {
		return err
	}
	if err = r.scanGuard(g); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `insert into pending_batches(subscription_id,config_version,webhook_id,from_cursor,to_cursor,body,event_count,body_bytes) values($1::uuid,$2,$3,$4,$5,$6,$7,$8)`, g.SubscriptionID, g.ConfigVersion, p.DeliveryID, from, to, p.Body, p.EventCount, len(p.Body))
	if err != nil {
		return err
	}
	if err = clearBlocked(ctx, tx, r); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Checkpoint skips stale guards. A failed SQL chunk does not stop later chunks.
// Only returned positions have committed; all others must be re-read or retried.
// This may persist progress read before a source outage, so it never changes
// source diagnostics or emits readiness events.
func (s *Postgres) Checkpoint(ctx context.Context, checkpoints []Checkpoint) ([]Checkpoint, error) {
	checkpoints = slices.Clone(checkpoints)
	slices.SortFunc(checkpoints, func(a, b Checkpoint) int {
		if a.Guard.SubscriptionID < b.Guard.SubscriptionID {
			return -1
		}
		if a.Guard.SubscriptionID > b.Guard.SubscriptionID {
			return 1
		}
		return 0
	})
	for i, c := range checkpoints {
		if err := forward(c.Guard.ExpectedCursor, c.To); err != nil {
			return nil, err
		}
		if i > 0 && c.Guard.SubscriptionID == checkpoints[i-1].Guard.SubscriptionID {
			return nil, ErrInvalid
		}
	}
	var out []Checkpoint
	var failures []error
	for start := 0; start < len(checkpoints); start += BatchSize {
		applied, err := s.checkpointBatch(ctx, checkpoints[start:min(start+BatchSize, len(checkpoints))])
		if err != nil {
			failures = append(failures, err)
		} else {
			out = append(out, applied...)
		}
	}
	return out, errors.Join(failures...)
}
func (s *Postgres) checkpointBatch(ctx context.Context, checkpoints []Checkpoint) ([]Checkpoint, error) {
	type input struct {
		ID      string          `json:"id"`
		Worker  string          `json:"worker"`
		Token   int64           `json:"token"`
		Version int64           `json:"version"`
		From    json.RawMessage `json:"from_cursor"`
		To      json.RawMessage `json:"to_cursor"`
	}
	ids := make([]string, len(checkpoints))
	inputs := make([]input, len(checkpoints))
	for i, c := range checkpoints {
		from, err := encodeCursor(c.Guard.ExpectedCursor)
		if err != nil {
			return nil, err
		}
		to, err := encodeCursor(c.To)
		if err != nil {
			return nil, err
		}
		ids[i] = c.Guard.SubscriptionID
		inputs[i] = input{ids[i], c.Guard.WorkerID, c.Guard.LeaseToken, c.Guard.ConfigVersion, from, to}
	}
	raw, err := json.Marshal(inputs)
	if err != nil {
		return nil, err
	}
	tx, err := s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	ids, err = lockBatch(ctx, tx, ids, false)
	if err != nil {
		return nil, err
	}
	// Locks were acquired by earlier statements. Check current guards and persist
	// previously verified empty progress, independently of source readiness.
	rows, err := tx.Query(ctx, `with eligible as materialized (
 select s.id,g.to_cursor from
 jsonb_to_recordset($2::jsonb) as g(id uuid,worker text,token bigint,version bigint,from_cursor jsonb,to_cursor jsonb)
 join subscriptions s on s.id=g.id join owners o on o.id=s.owner
 join delivery_state d on d.subscription_id=s.id join leases l on l.subscription_id=s.id
 where s.id=any($1::uuid[]) and s.status='active' and not o.suspended
 and s.config_version=g.version and d.cursor=g.from_cursor and l.worker_id=g.worker and l.lease_token=g.token
 and l.lease_until>clock_timestamp() and not exists(select 1 from pending_batches p where p.subscription_id=s.id)
 ) update delivery_state d set cursor=e.to_cursor,updated_at=clock_timestamp()
 from eligible e where d.subscription_id=e.id returning d.subscription_id::text`, ids, raw)
	if err != nil {
		return nil, err
	}
	applied, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	saved := make(map[string]bool, len(applied))
	for _, id := range applied {
		saved[id] = true
	}
	var out []Checkpoint
	for _, c := range checkpoints {
		if saved[c.Guard.SubscriptionID] {
			out = append(out, c)
		}
	}
	return out, nil
}

// ScanProgress is worker-local empty progress, never an API cursor. It performs
// no writes per block. The worker sends Due checkpoints in bounded batches and
// calls Observe with the resulting persisted state after a successful commit.
type ScanProgress struct {
	guard        Guard
	scan         domain.Cursor
	checkpointAt time.Time
	initialized  bool
}

func (p *ScanProgress) Observe(g Guard, now time.Time) {
	if !p.initialized || p.guard != g {
		p.guard, p.scan, p.checkpointAt, p.initialized = g, g.ExpectedCursor, now, true
	}
}
func (p *ScanProgress) Advance(g Guard, to domain.Cursor) error {
	if !p.initialized || p.guard != g {
		return ErrStale
	}
	if err := forward(p.scan, to); err != nil {
		return err
	}
	p.scan = to
	return nil
}

// Postpone delays the next checkpoint by a full interval. The worker calls it
// when a due checkpoint was not applied: a pending batch or a changed guard
// rejects it until the next ACK or refresh, which would otherwise retry it on
// every scheduler tick.
func (p *ScanProgress) Postpone(now time.Time) { p.checkpointAt = now }
func (p *ScanProgress) Cursor() domain.Cursor  { return p.scan }
func (p *ScanProgress) Due(now time.Time) (Checkpoint, bool) {
	return Checkpoint{p.guard, p.scan}, p.initialized && p.scan != p.guard.ExpectedCursor && !now.Before(p.checkpointAt.Add(CheckpointInterval))
}
func (p *ScanProgress) Guard() Guard { return p.guard }
