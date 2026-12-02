package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/observability"
)

// MetricsState scans only subscription/lease state, pending metadata and the
// unacknowledged outbox. No address sets, payloads or delivery-log scans. One
// statement gives a consistent snapshot; the deadline includes pool acquisition.
func (s *Postgres) MetricsState(ctx context.Context, network domain.Network) (observability.State, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var raw []byte
	err := s.pool.QueryRow(ctx, `with state as materialized (
 select s.event_type as stream,s.status::text,coalesce(s.status_reason,'') as reason,
 coalesce(d.blocked_reason,'') as blocked,o.suspended,
 p.subscription_id is not null as pending,coalesce(p.body_bytes,0) as bytes,p.created_at as pending_since,
 s.status='active' and not o.suspended as active,
 s.status='active' and not o.suspended and (p.next_attempt_at is null or p.next_attempt_at<=statement_timestamp()) as eligible,
 l.lease_until is null or l.lease_until<=statement_timestamp() as unleased,
 coalesce(p.next_attempt_at,p.created_at) as due_since,
 greatest(s.status_changed_at,d.updated_at,l.lease_until,p.next_attempt_at) as unleased_since,
 (d.cursor->>'mc_seqno')::bigint+case when (d.cursor->>'block_complete')::boolean then 1 else 0 end as active_next,
 (coalesce(p.to_cursor,d.cursor)->>'mc_seqno')::bigint+case when (coalesce(p.to_cursor,d.cursor)->>'block_complete')::boolean then 1 else 0 end as retained_next
 from subscriptions s join owners o on o.id=s.owner join delivery_state d on d.subscription_id=s.id
 join leases l on l.subscription_id=s.id left join pending_batches p on p.subscription_id=s.id
 where s.network=$1
 ), groups as (
 select stream,status,reason,blocked,suspended,count(*) as count from state group by 1,2,3,4,5
 ), streams as (
 select stream,count(*) filter(where pending) as pending,coalesce(sum(bytes),0) as bytes,
 coalesce(extract(epoch from min(pending_since)),0) as pending_since,
 coalesce(extract(epoch from min(due_since) filter(where eligible and pending)),0) as due_since,
 count(*) filter(where eligible and unleased) as unleased,
 coalesce(extract(epoch from min(unleased_since) filter(where eligible and unleased)),0) as unleased_since,
 min(active_next) filter(where active) as active_next,
 min(retained_next) filter(where status<>'expired') as retained_next
 from state group by stream
 ), queue as (select count(*) as pending,coalesce(extract(epoch from min(created_at)),0) as since from outbox where acked_at is null)
 select jsonb_build_object('groups',coalesce((select jsonb_agg(g) from groups g),'[]'::jsonb),
 'streams',coalesce((select jsonb_agg(s) from streams s),'[]'::jsonb),
 'outbox_pending',queue.pending,'outbox_since',queue.since) from queue`, network).Scan(&raw)
	if err != nil {
		return observability.State{}, err
	}
	var state observability.State
	err = json.Unmarshal(raw, &state)
	return state, err
}
