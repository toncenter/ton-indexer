package store

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

// Lock each entire level before moving to the next: owners, subscriptions,
// leases. Renew only touches leases, and never tries to acquire an earlier lock.
func lockBatch(ctx context.Context, tx pgx.Tx, ids []string, skip bool) ([]string, error) {
	suffix := ""
	if skip {
		suffix = " skip locked"
	}
	owners, err := tx.Query(ctx, `select id from owners where id in (select owner from subscriptions where id=any($1::uuid[])) order by id for share`+suffix, ids)
	if err != nil {
		return nil, err
	}
	ownerIDs, err := pgx.CollectRows(owners, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	subs, err := tx.Query(ctx, `select id::text from subscriptions where id=any($1::uuid[]) and owner=any($2::text[]) order by id for update`+suffix, ids, ownerIDs)
	if err != nil {
		return nil, err
	}
	ids, err = pgx.CollectRows(subs, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	leases, err := tx.Query(ctx, `select subscription_id::text from leases where subscription_id=any($1::uuid[]) order by subscription_id for update`+suffix, ids)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(leases, pgx.RowTo[string])
}

// ClaimNetwork serves both streams in the same ordered queue, starting after a
// subscription ID and wrapping around so repeated claims rotate fairly.
func (s *Postgres) ClaimNetwork(ctx context.Context, worker string, limit int, ttl time.Duration, network domain.Network, after string) ([]Claim, error) {
	if network != domain.Mainnet && network != domain.Testnet || worker == "" || limit < 1 || limit > BatchSize || !validTTL(ttl) {
		return nil, ErrInvalid
	}
	var out []Claim
	wrap := after != ""
	for len(out) < limit {
		batch, last, more, err := s.claimBatch(ctx, worker, limit-len(out), ttl, after, network)
		if err != nil {
			return out, err
		}
		out = append(out, batch...)
		if !more {
			if wrap {
				after, wrap = "", false
				continue
			}
			break
		}
		after = last
	}
	return out, nil
}
func (s *Postgres) claimBatch(ctx context.Context, worker string, limit int, ttl time.Duration, after string, network domain.Network) ([]Claim, string, bool, error) {
	tx, err := s.begin(ctx)
	if err != nil {
		return nil, "", false, err
	}
	defer rollback(tx)
	// A pending batch waiting for its retry has nothing to do yet; holding it
	// would only take a resident slot. It becomes claimable when due.
	rows, err := tx.Query(ctx, `select s.id::text from subscriptions s join owners o on o.id=s.owner join leases l on l.subscription_id=s.id
 where s.status='active' and not o.suspended and (l.lease_until is null or l.lease_until<=clock_timestamp())
 and not exists(select 1 from pending_batches p where p.subscription_id=s.id and p.next_attempt_at>clock_timestamp())
 and ($1::uuid is null or s.id>$1::uuid) and s.network=$3 order by s.id limit $2`, nilUUID(after), BatchSize, network)
	if err != nil {
		return nil, "", false, err
	}
	candidates, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, "", false, err
	}
	if len(candidates) == 0 {
		return nil, "", false, nil
	}
	last, more := candidates[len(candidates)-1], len(candidates) == BatchSize
	ids, err := lockBatch(ctx, tx, candidates, true)
	if err != nil {
		return nil, "", false, err
	}
	// Fresh statement after all locks; no cursor/status from candidate discovery
	// is reused. Load only the fields required for the returned worker guards.
	rows, err = tx.Query(ctx, `with eligible as (
 select s.id from subscriptions s join owners o on o.id=s.owner join leases l on l.subscription_id=s.id
 where s.id=any($1::uuid[]) and s.status='active' and not o.suspended
 and (l.lease_until is null or l.lease_until<=clock_timestamp()) order by s.id limit $4
 ) update leases l set worker_id=$2,lease_token=l.lease_token+1,lease_until=clock_timestamp()+$3*interval '1 second'
 from eligible e,subscriptions s,delivery_state d where l.subscription_id=e.id and s.id=e.id and d.subscription_id=e.id
 returning l.subscription_id::text,s.config_version,d.cursor,l.lease_token,l.lease_until`, ids, worker, durationSeconds(ttl), limit)
	if err != nil {
		return nil, "", false, err
	}
	var out []Claim
	for rows.Next() {
		var c Claim
		var cursor []byte
		c.Guard.WorkerID = worker
		if err = rows.Scan(&c.Guard.SubscriptionID, &c.Guard.ConfigVersion, &cursor, &c.Guard.LeaseToken, &c.LeaseUntil); err != nil {
			rows.Close()
			return nil, "", false, err
		}
		c.Guard.ExpectedCursor, err = decodeCursor(cursor)
		if err != nil {
			rows.Close()
			return nil, "", false, err
		}
		out = append(out, c)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, "", false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, "", false, err
	}
	slices.SortFunc(out, func(a, b Claim) int { return strings.Compare(a.Guard.SubscriptionID, b.Guard.SubscriptionID) })
	return out, last, more, nil
}
func nilUUID(id string) any {
	if id == "" {
		return nil
	}
	return id
}
func sortedGuards(guards []Guard) ([]Guard, error) {
	out := slices.Clone(guards)
	slices.SortFunc(out, func(a, b Guard) int {
		if a.SubscriptionID < b.SubscriptionID {
			return -1
		}
		if a.SubscriptionID > b.SubscriptionID {
			return 1
		}
		return 0
	})
	for i, g := range out {
		if g.WorkerID == "" || g.LeaseToken <= 0 || i > 0 && g.SubscriptionID == out[i-1].SubscriptionID {
			return nil, ErrInvalid
		}
	}
	return out, nil
}

// A failed chunk is rolled back; later chunks still run. Returned leases are
// committed even if another chunk failed. Callers must honor this partial result.
//
// A chunk mixes owners. When a lease in it stays locked past lock_timeout, by
// a slow command of its owner, the chunk is retried without the locked rows:
// that lease waits for the next renewal, the others are not held back. The
// first attempt still waits, because the worker's own short writes lock the
// leases of busy subscriptions all the time; skipping those at once would
// let their leases expire.
func (s *Postgres) Renew(ctx context.Context, guards []Guard, ttl time.Duration) ([]Claim, error) {
	if !validTTL(ttl) {
		return nil, ErrInvalid
	}
	guards, err := sortedGuards(guards)
	if err != nil {
		return nil, err
	}
	var out []Claim
	var failures []error
	for start := 0; start < len(guards); start += BatchSize {
		chunk := guards[start:min(start+BatchSize, len(guards))]
		batch, e := s.renewBatch(ctx, chunk, ttl, false)
		var pg *pgconn.PgError
		if errors.As(e, &pg) && pg.Code == "55P03" {
			batch, e = s.renewBatch(ctx, chunk, ttl, true)
		}
		if e != nil {
			failures = append(failures, e)
		} else {
			out = append(out, batch...)
		}
	}
	return out, errors.Join(failures...)
}
func (s *Postgres) renewBatch(ctx context.Context, guards []Guard, ttl time.Duration, skip bool) ([]Claim, error) {
	tx, err := s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	ids := make([]string, len(guards))
	workers := make([]string, len(guards))
	tokens := make([]int64, len(guards))
	byID := make(map[string]Guard, len(guards))
	for i, g := range guards {
		ids[i], workers[i], tokens[i] = g.SubscriptionID, g.WorkerID, g.LeaseToken
		byID[g.SubscriptionID] = g
	}
	lock := `select subscription_id::text from leases where subscription_id=any($1::uuid[]) order by subscription_id for update`
	if skip {
		lock += " skip locked"
	}
	rows, err := tx.Query(ctx, lock, ids)
	if err != nil {
		return nil, err
	}
	locked, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	// Only the rows locked above: the update must not wait for a skipped one.
	rows, err = tx.Query(ctx, `update leases l set lease_until=clock_timestamp()+$4*interval '1 second'
 from unnest($1::uuid[],$2::text[],$3::bigint[]) as g(id,worker,token)
 where l.subscription_id=g.id and l.subscription_id=any($5::uuid[]) and l.worker_id=g.worker and l.lease_token=g.token and l.lease_until>clock_timestamp()
 returning l.subscription_id::text,l.lease_until`, ids, workers, tokens, durationSeconds(ttl), locked)
	if err != nil {
		return nil, err
	}
	var out []Claim
	for rows.Next() {
		var id string
		var c Claim
		if err = rows.Scan(&id, &c.LeaseUntil); err != nil {
			rows.Close()
			return nil, err
		}
		c.Guard = byID[id]
		out = append(out, c)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b Claim) int { return strings.Compare(a.Guard.SubscriptionID, b.Guard.SubscriptionID) })
	return out, nil
}
func (s *Postgres) Release(ctx context.Context, g Guard) error {
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	r, err := s.workerRow(ctx, tx, g)
	if err != nil {
		return err
	}
	if r.leaseWorker == nil || *r.leaseWorker != g.WorkerID || r.token != g.LeaseToken {
		return ErrStale
	}
	if _, err = tx.Exec(ctx, `update leases set worker_id=null,lease_until=null where subscription_id=$1::uuid`, g.SubscriptionID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
