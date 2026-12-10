package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

// CheckRetention visits bounded ID windows, including paused and suspended
// subscriptions. A skipped lock is retried on the next sweep. State is read in
// a fresh statement after owner/subscription/lease locks, as with worker CAS.
// A subscription with a live lease is not expired here: its worker may have
// scanned empty blocks past the saved cursor and not saved them yet. The
// worker itself expires it when the next block it reads has left hot storage.
func (s *Postgres) CheckRetention(ctx context.Context, network domain.Network, earliest, head int32, warningBlocks int, after string) (string, error) {
	if earliest < 0 || head < earliest || warningBlocks < 0 || network != domain.Mainnet && network != domain.Testnet {
		return "", ErrInvalid
	}
	tx, err := s.begin(ctx)
	if err != nil {
		return after, err
	}
	defer rollback(tx)
	rows, err := tx.Query(ctx, `select id::text from subscriptions where network=$1 and status<>'expired' and ($2::uuid is null or id>$2::uuid) order by id limit $3`, network, nilUUID(after), BatchSize)
	if err != nil {
		return after, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return after, err
	}
	next := ""
	if len(ids) == BatchSize {
		next = ids[len(ids)-1]
	}
	ids, err = lockBatch(ctx, tx, ids, true)
	if err != nil {
		return after, err
	}
	_, err = tx.Exec(ctx, `with positions as materialized (
 select s.id,s.owner,p.subscription_id is not null as prepared,
 exists(select 1 from leases l where l.subscription_id=s.id and l.lease_until>clock_timestamp()) as leased,
 (coalesce(p.to_cursor,d.cursor)->>'mc_seqno')::bigint + case when (coalesce(p.to_cursor,d.cursor)->>'block_complete')::boolean then 1 else 0 end as next_mc
 from subscriptions s join delivery_state d on d.subscription_id=s.id left join pending_batches p on p.subscription_id=s.id
 where s.id=any($1::uuid[]) and s.status<>'expired'
 ), expired as (
 update subscriptions s set status='expired',status_reason='history_unavailable',status_changed_at=clock_timestamp(),updated_at=clock_timestamp()
 from positions p where s.id=p.id and not p.prepared and not p.leased and p.next_mc<$2 returning s.id,s.owner
 ), diagnostics as (
 update delivery_state d set blocked_reason=null,last_error='{"code":"history_unavailable"}'::jsonb,updated_at=clock_timestamp()
 from expired e where d.subscription_id=e.id
 ), warnings as (
 update delivery_state d set last_retention_warning_at=clock_timestamp()
 from positions p where d.subscription_id=p.id and (p.prepared or p.next_mc >= $2)
 and p.next_mc <= $3 and p.next_mc-$2 <= $4
 and (d.last_retention_warning_at is null or d.last_retention_warning_at<=clock_timestamp()-interval '1 hour')
 returning d.subscription_id
 ) insert into outbox(owner,subscription_id,kind,payload)
 select e.owner,e.id,'status_changed',jsonb_build_object('status','expired','reason','history_unavailable') from expired e
 union all
 select p.owner,p.id,'retention_at_risk',jsonb_build_object('next_mc_seqno',p.next_mc,'earliest_mc_seqno',$2::integer,'head_mc_seqno',$3::integer,'pending',p.prepared)
 from positions p join warnings w on w.subscription_id=p.id`, ids, earliest, head, warningBlocks)
	if err != nil {
		return after, err
	}
	if err = tx.Commit(ctx); err != nil {
		return after, err
	}
	return next, nil
}

// Drain expired rows in short transactions for at most four seconds per sweep.
// All tables get a turn; a large log backlog cannot starve other cleanup.
// Pending batches have no TTL. An outbox event that nobody acknowledged within
// seven days is dropped: without a consumer the table would grow forever.
func (s *Postgres) Cleanup(ctx context.Context) error {
	until := time.Now().Add(4 * time.Second)
	for {
		deleted, err := s.cleanupBatch(ctx)
		if err != nil {
			return err
		}
		if deleted == 0 || !time.Now().Before(until) {
			return nil
		}
	}
}

func (s *Postgres) cleanupBatch(ctx context.Context) (int64, error) {
	tx, err := s.begin(ctx)
	if err != nil {
		return 0, err
	}
	defer rollback(tx)
	var deleted int64
	for _, q := range []string{
		`delete from delivery_log where id in(select id from delivery_log where attempted_at<clock_timestamp()-interval '7 days' order by attempted_at limit 1000 for update skip locked)`,
		`delete from outbox where id in(select id from outbox where acked_at<clock_timestamp()-interval '7 days' order by acked_at limit 1000 for update skip locked)`,
		// Unordered: a sort would read every expired row for each batch of a large backlog.
		`delete from outbox where id in(select id from outbox where acked_at is null and created_at<clock_timestamp()-interval '7 days' limit 1000 for update skip locked)`,
		`delete from idempotency_keys where (owner,method,path,key) in(select owner,method,path,key from idempotency_keys where expires_at<=clock_timestamp() order by expires_at limit 1000 for update skip locked)`,
	} {
		tag, err := tx.Exec(ctx, q)
		if err != nil {
			return 0, err
		}
		deleted += tag.RowsAffected()
	}
	return deleted, tx.Commit(ctx)
}
