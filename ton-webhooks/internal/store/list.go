package store

import (
	"context"
	"github.com/jackc/pgx/v5"
)

// List uses one snapshot and one set-based query, excluding bodies and secrets.
func (s *Postgres) List(ctx context.Context, owner, after string, limit int) ([]Subscription, error) {
	if owner == "" {
		return nil, ErrInvalid
	}
	return s.ListSubscriptions(ctx, owner, "", after, limit)
}

// An empty owner selects all owners for the private administrative API.
func (s *Postgres) ListSubscriptions(ctx context.Context, owner, status, after string, limit int) ([]Subscription, error) {
	if limit < 1 || limit > 101 || status != "" && status != "active" && status != "paused" && status != "expired" {
		return nil, ErrInvalid
	}
	rows, err := s.pool.Query(ctx, `select s.id::text,s.owner,s.network,s.event_type,s.start_mc_seqno,s.config_version,s.url,s.description,s.filters,s.max_events,s.max_bytes,s.address_count,s.status::text,coalesce(s.status_reason,''),o.suspended,d.cursor,coalesce(d.blocked_reason,''),d.failing_since,d.last_success_at,s.created_at,s.updated_at,s.status_changed_at,d.last_error,d.last_retention_warning_at,
 p.webhook_id,p.from_cursor,p.to_cursor,p.event_count,p.body_bytes,p.attempt,p.next_attempt_at
 from subscriptions s join owners o on o.id=s.owner join delivery_state d on d.subscription_id=s.id left join pending_batches p on p.subscription_id=s.id
 where ($1='' or s.owner=$1) and ($2::uuid is null or s.id>$2::uuid) and ($4='' or s.status::text=$4) order by s.id limit $3`, owner, nilUUID(after), limit, status)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Subscription, error) {
		var r Subscription
		var cursor, from, to []byte
		var id *string
		var count, attempt *int
		var size *int64
		var p Pending
		err := row.Scan(&r.ID, &r.OwnerID, &r.Network, &r.EventType, &r.StartMCSeqno, &r.ConfigVersion, &r.Config.URL, &r.Config.Description, &r.Config.Filters, &r.Config.MaxEvents, &r.Config.MaxBytes, &r.AddressCount, &r.Status, &r.StatusReason, &r.Suspended, &cursor, &r.BlockedReason, &r.FailingSince, &r.LastSuccessAt, &r.CreatedAt, &r.UpdatedAt, &r.StatusChangedAt, &r.LastError, &r.LastRetentionWarningAt, &id, &from, &to, &count, &size, &attempt, &p.NextAttemptAt)
		if err != nil {
			return r, err
		}
		r.Cursor, err = decodeCursor(cursor)
		if err != nil {
			return r, err
		}
		if id != nil {
			p.DeliveryID = *id
			p.EventCount = *count
			p.BodyBytes = *size
			p.Attempt = *attempt
			p.FromCursor, err = decodeCursor(from)
			if err != nil {
				return r, err
			}
			p.CursorTo, err = decodeCursor(to)
			r.Pending = &p
		}
		return r, err
	})
}
