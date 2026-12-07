package store

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

func quota(ctx context.Context, tx pgx.Tx, owner Owner, extraSubscriptions, extraAddresses int) error {
	var subscriptions, addresses int64
	if err := tx.QueryRow(ctx, `select count(*),coalesce(sum(address_count),0) from subscriptions where owner=$1`, owner.ID).Scan(&subscriptions, &addresses); err != nil {
		return err
	}
	if extraSubscriptions > 0 && subscriptions+int64(extraSubscriptions) > int64(owner.MaxSubscriptions) || extraAddresses > 0 && addresses+int64(extraAddresses) > int64(owner.MaxAddresses) {
		return ErrQuota
	}
	return nil
}
func (s *Postgres) CreatePaused(ctx context.Context, c CreateSubscription) (CreatedSubscription, error) {
	if c.IdempotencyKey == "" || len(c.Addresses) > 1000 {
		return CreatedSubscription{}, ErrInvalid
	}
	if err := validateConfig(&c.Config); err != nil {
		return CreatedSubscription{}, err
	}
	addrs, err := addresses(c.Addresses)
	if err != nil {
		return CreatedSubscription{}, err
	}
	start := c.StartMCSeqno
	var position *StartPosition
	prepare := func() error {
		if c.ResolveStart != nil {
			p, err := c.ResolveStart(ctx)
			if err != nil {
				return err
			}
			start, position = p.MCSeqno, &p
		}
		return nil
	}
	return command(ctx, s, c.Owner.ID, "POST", "/api/webhooks/v1/subscriptions", Idempotency{c.IdempotencyKey, c.RequestHash}, true, 201, func(tx pgx.Tx, suspended bool) (CreatedSubscription, error) {
		out := CreatedSubscription{SourcePosition: position}
		if err := s.admit(ctx, tx); err != nil {
			return out, err
		}
		if err := quota(ctx, tx, c.Owner, 1, len(addrs)); err != nil {
			return out, err
		}
		cursor := domain.Cursor{Network: c.Network, EventType: c.EventType, MCSeqno: start - 1, BlockComplete: true}
		if start < 0 {
			return out, ErrInvalid
		}
		raw, err := encodeCursor(cursor)
		if err != nil {
			return out, err
		}
		if err = tx.QueryRow(ctx, "select uuidv7()::text").Scan(&out.ID); err != nil {
			return out, err
		}
		secret, err := newSecret()
		if err != nil {
			return out, err
		}
		encrypted, err := s.seal(secret, "secret:"+out.ID)
		if err != nil {
			return out, err
		}
		_, err = tx.Exec(ctx, `insert into subscriptions(id,owner,network,event_type,url,description,filters,max_events,max_bytes,start_mc_seqno,secret_enc,address_count) values($1::uuid,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`, out.ID, c.Owner.ID, c.Network, c.EventType, c.Config.URL, c.Config.Description, c.Config.Filters, c.Config.MaxEvents, c.Config.MaxBytes, start, encrypted, len(addrs))
		if err != nil {
			return out, err
		}
		if _, err = tx.Exec(ctx, `insert into delivery_state(subscription_id,cursor) values($1::uuid,$2)`, out.ID, raw); err != nil {
			return out, err
		}
		if _, err = tx.Exec(ctx, `insert into leases(subscription_id) values($1::uuid)`, out.ID); err != nil {
			return out, err
		}
		if _, err = tx.Exec(ctx, `insert into subscription_addresses select $1::uuid,unnest($2::bytea[])`, out.ID, addrs); err != nil {
			return out, err
		}
		if err = emit(ctx, tx, c.Owner.ID, out.ID, "subscription_created", map[string]any{"network": c.Network, "stream": c.EventType, "start_mc_seqno": start, "suspended": suspended}); err != nil {
			return out, err
		}
		r, err := readRow(ctx, tx, out.ID, c.Owner.ID, false)
		if err != nil {
			return out, err
		}
		out.StartMCSeqno, out.Secret, out.Subscription = start, publicSecret(secret), r.Subscription
		return out, nil
	}, prepare)
}

// Patch merges omitted fields under the same lock as config_version and the
// pending boundary; apply must perform no external I/O. Optional (nil) prepare
// runs before the transaction and is skipped for a stored idempotent result.
func (s *Postgres) Patch(ctx context.Context, ref SubscriptionRef, requirePaused bool, apply func(Subscription) (SubscriptionConfig, error), prepare func() error) (Change, error) {
	return command(ctx, s, ref.OwnerID, "PATCH", subPath(ref.SubscriptionID, ""), ref.Idempotency, false, 200, func(tx pgx.Tx, _ bool) (Change, error) {
		r, err := lockedRef(ctx, tx, ref)
		if err != nil {
			return Change{}, err
		}
		if requirePaused && r.Status != "paused" {
			return Change{}, ErrConflict
		}
		c, err := apply(r.Subscription)
		if err != nil {
			return Change{}, err
		}
		if err = validateConfig(&c); err != nil {
			return Change{}, err
		}
		oldFilters, err := canonicalJSON(r.Config.Filters)
		if err != nil {
			return Change{}, err
		}
		routingChanged := r.Config.URL != c.URL || !bytes.Equal(oldFilters, c.Filters) || r.Config.MaxEvents != c.MaxEvents || r.Config.MaxBytes != c.MaxBytes
		if routingChanged && r.Status != "paused" {
			return Change{}, ErrConflict
		}
		if routingChanged || r.Config.Description != c.Description {
			_, err = tx.Exec(ctx, `update subscriptions set url=$2,description=$3,filters=$4,max_events=$5,max_bytes=$6,config_version=config_version+case when $7 then 1 else 0 end,updated_at=clock_timestamp() where id=$1::uuid`, r.ID, c.URL, c.Description, c.Filters, c.MaxEvents, c.MaxBytes, routingChanged)
			if err != nil {
				return Change{}, err
			}
			if r.Config.URL != c.URL {
				if _, err = tx.Exec(ctx, `update leases set worker_id=null,lease_until=null,lease_token=lease_token+1 where subscription_id=$1::uuid`, r.ID); err != nil {
					return Change{}, err
				}
			}
		}
		return changed(ctx, tx, r)
	}, prepare)
}

// ChangeAddresses is allowed in paused and active. An active worker cannot save
// a scan made with the previous set: batch and empty-progress commits compare
// config_version under the same subscription row lock, and the worker then
// reloads the snapshot and rescans from the saved cursor.
func (s *Postgres) ChangeAddresses(ctx context.Context, ref SubscriptionRef, owner Owner, c AddressChange) (Change, error) {
	if owner.ID != ref.OwnerID || len(c.Add)+len(c.Remove) > 10000 {
		return Change{}, ErrInvalid
	}
	add, err := addresses(c.Add)
	if err != nil {
		return Change{}, err
	}
	remove, err := addresses(c.Remove)
	if err != nil {
		return Change{}, err
	}
	for _, a := range add {
		if _, ok := slices.BinarySearchFunc(remove, a, bytes.Compare); ok {
			return Change{}, ErrInvalid
		}
	}
	return command(ctx, s, ref.OwnerID, "PATCH", subPath(ref.SubscriptionID, "/addresses"), ref.Idempotency, false, 200, func(tx pgx.Tx, _ bool) (Change, error) {
		r, err := lockedRef(ctx, tx, ref)
		if err != nil {
			return Change{}, err
		}
		if r.Status == "expired" {
			return Change{}, ErrConflict
		}
		deleted, err := tx.Exec(ctx, `delete from subscription_addresses where subscription_id=$1::uuid and address=any($2::bytea[])`, r.ID, remove)
		if err != nil {
			return Change{}, err
		}
		inserted, err := tx.Exec(ctx, `insert into subscription_addresses select $1::uuid,unnest($2::bytea[]) on conflict do nothing`, r.ID, add)
		if err != nil {
			return Change{}, err
		}
		delta := int(inserted.RowsAffected() - deleted.RowsAffected())
		if delta > 0 {
			if err := s.admit(ctx, tx); err != nil {
				return Change{}, err
			}
		}
		if err = quota(ctx, tx, owner, 0, delta); err != nil {
			return Change{}, err
		}
		if inserted.RowsAffected()+deleted.RowsAffected() > 0 {
			if _, err = tx.Exec(ctx, `update subscriptions set address_count=address_count+$2,config_version=config_version+1,updated_at=clock_timestamp() where id=$1::uuid`, r.ID, delta); err != nil {
				return Change{}, err
			}
		}
		out, err := changed(ctx, tx, r)
		out.Added, out.Removed = int(inserted.RowsAffected()), int(deleted.RowsAffected())
		return out, err
	}, nil)
}
func (s *Postgres) Pause(ctx context.Context, ref SubscriptionRef) (Change, error) {
	return s.setActive(ctx, ref, false)
}
func (s *Postgres) Resume(ctx context.Context, ref SubscriptionRef) (Change, error) {
	return s.setActive(ctx, ref, true)
}
func (s *Postgres) setActive(ctx context.Context, ref SubscriptionRef, active bool) (Change, error) {
	action := "pause"
	if active {
		action = "resume"
	}
	return command(ctx, s, ref.OwnerID, "POST", subPath(ref.SubscriptionID, "/"+action), ref.Idempotency, false, 200, func(tx pgx.Tx, _ bool) (Change, error) {
		r, err := lockedRef(ctx, tx, ref)
		if err != nil {
			return Change{}, err
		}
		if r.Status == "expired" {
			return Change{}, ErrConflict
		}
		if active && r.Status == "paused" {
			next := int64(r.Cursor.MCSeqno)
			if r.Cursor.BlockComplete {
				next++
			}
			if r.Pending == nil && ref.EarliestMCSeqno != nil && next < int64(*ref.EarliestMCSeqno) {
				if err = statusChange(ctx, tx, r, "expired", "history_unavailable"); err != nil {
					return Change{}, err
				}
				out, err := changed(ctx, tx, r)
				if err != nil {
					return out, err
				}
				return out, ErrStartTooOld
			}
			if err = statusChange(ctx, tx, r, "active", ""); err != nil {
				return Change{}, err
			}
			if _, err = tx.Exec(ctx, `update delivery_state set failing_since=null,updated_at=clock_timestamp() where subscription_id=$1::uuid`, r.ID); err != nil {
				return Change{}, err
			}
			if _, err = tx.Exec(ctx, `update pending_batches set consecutive_failures=0,next_attempt_at=null where subscription_id=$1::uuid`, r.ID); err != nil {
				return Change{}, err
			}
		} else if !active && r.Status == "active" {
			if err = statusChange(ctx, tx, r, "paused", "manual"); err != nil {
				return Change{}, err
			}
		}
		return changed(ctx, tx, r)
	}, func() error {
		if !active || ref.ResolveEarliest == nil {
			return nil
		}
		// A hint only: the command re-reads the state under its locks.
		sub, err := s.Get(ctx, ref.OwnerID, ref.SubscriptionID)
		if err != nil {
			return err
		}
		if sub.Status == "paused" && sub.Pending == nil {
			ref.EarliestMCSeqno, err = ref.ResolveEarliest(ctx)
		}
		return err
	})
}
func (s *Postgres) Delete(ctx context.Context, ref SubscriptionRef) error {
	_, err := command(ctx, s, ref.OwnerID, "DELETE", subPath(ref.SubscriptionID, ""), ref.Idempotency, false, 204, func(tx pgx.Tx, _ bool) (struct{}, error) {
		r, err := lockedRef(ctx, tx, ref)
		if errors.Is(err, ErrNotFound) {
			return struct{}{}, nil
		}
		if err != nil {
			return struct{}{}, err
		}
		if err = emit(ctx, tx, r.OwnerID, r.ID, "subscription_deleted", map[string]any{"network": r.Network, "stream": r.EventType}); err != nil {
			return struct{}{}, err
		}
		_, err = tx.Exec(ctx, "delete from subscriptions where id=$1::uuid", r.ID)
		return struct{}{}, err
	}, nil)
	return err
}
func (s *Postgres) RotateSecret(ctx context.Context, ref SubscriptionRef, key string) (string, error) {
	if key == "" {
		return "", ErrInvalid
	}
	ref.Idempotency.Key = key
	return command(ctx, s, ref.OwnerID, "POST", subPath(ref.SubscriptionID, "/rotate-secret"), ref.Idempotency, false, 200, func(tx pgx.Tx, _ bool) (string, error) {
		r, err := lockedRef(ctx, tx, ref)
		if err != nil {
			return "", err
		}
		raw, err := newSecret()
		if err != nil {
			return "", err
		}
		encrypted, err := s.seal(raw, "secret:"+r.ID)
		if err != nil {
			return "", err
		}
		_, err = tx.Exec(ctx, `update subscriptions set secret_enc=$2,updated_at=clock_timestamp() where id=$1::uuid`, r.ID, encrypted)
		return publicSecret(raw), err
	}, nil)
}
func (s *Postgres) SetSuspended(ctx context.Context, owner string, suspended bool) error {
	_, err := command(ctx, s, owner, "POST", "/admin/owners/suspend", Idempotency{}, true, 200, func(tx pgx.Tx, old bool) (struct{}, error) {
		if old == suspended {
			return struct{}{}, nil
		}
		if _, err := tx.Exec(ctx, "update owners set suspended=$2 where id=$1", owner, suspended); err != nil {
			return struct{}{}, err
		}
		kind := "owner_unsuspended"
		if suspended {
			kind = "owner_suspended"
		}
		return struct{}{}, emit(ctx, tx, owner, "", kind, map[string]bool{"suspended": suspended})
	}, nil)
	return err
}

// DeleteOwner cancels the owner's current subscriptions. The owner row remains
// so an administrative suspension also applies to future creates.
func (s *Postgres) DeleteOwner(ctx context.Context, owner string) (int, error) {
	return command(ctx, s, owner, "DELETE", "/admin/owners", Idempotency{}, true, 204, func(tx pgx.Tx, _ bool) (int, error) {
		rows, err := tx.Query(ctx, "select id::text from subscriptions where owner=$1 order by id", owner)
		if err != nil {
			return 0, err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return 0, err
		}
		locked, err := lockBatch(ctx, tx, ids, false)
		if err != nil {
			return 0, err
		}
		if len(locked) != len(ids) {
			return 0, ErrConflict
		}
		_, err = tx.Exec(ctx, `insert into outbox(owner,subscription_id,kind,payload)
  select owner,id,'subscription_deleted',jsonb_build_object('network',network,'stream',event_type)
  from subscriptions where id=any($1::uuid[])`, locked)
		if err != nil {
			return 0, err
		}
		_, err = tx.Exec(ctx, "delete from subscriptions where owner=$1", owner)
		return len(ids), err
	}, nil)
}
