package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// WorkBatch is a read-only scheduling snapshot, never permission to send or
// commit progress. Mutations still take locks and compare the complete Guard.
// Versions and addresses come from the same snapshot; unchanged address slices
// are immutable and reused. No secrets or pending bodies are loaded here.
type Work struct {
	Guard         Guard
	Owner         string
	Snapshot      *Snapshot
	PendingID     string
	TargetURL     string
	NextAttemptAt *time.Time
	BlockedReason string
}

func (s *Postgres) WorkBatch(ctx context.Context, guards []Guard, cached map[string]*Snapshot) (map[string]Work, error) {
	if len(guards) > BatchSize {
		return nil, ErrInvalid
	}
	ids := make([]string, len(guards))
	wanted := make(map[string]Guard, len(guards))
	for j, g := range guards {
		ids[j] = g.SubscriptionID
		wanted[g.SubscriptionID] = g
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	rows, err := tx.Query(ctx, `select s.id::text,s.owner,l.worker_id,l.lease_token,s.config_version,d.cursor,
 s.url,s.description,s.filters,s.max_events,s.max_bytes,s.address_count,
 coalesce(d.blocked_reason,''),coalesce(p.webhook_id,''),p.next_attempt_at
 from subscriptions s join owners o on o.id=s.owner join delivery_state d on d.subscription_id=s.id
 join leases l on l.subscription_id=s.id left join pending_batches p on p.subscription_id=s.id
 where s.id=any($1::uuid[]) and s.status='active' and not o.suspended and l.lease_until>clock_timestamp()
 order by s.id`, ids)
	if err != nil {
		return nil, err
	}
	out := make(map[string]Work, len(guards))
	counts := map[string]int{}
	for rows.Next() {
		var w Work
		var config SubscriptionConfig
		var raw []byte
		var count int
		err = rows.Scan(&w.Guard.SubscriptionID, &w.Owner, &w.Guard.WorkerID, &w.Guard.LeaseToken, &w.Guard.ConfigVersion, &raw,
			&config.URL, &config.Description, &config.Filters, &config.MaxEvents, &config.MaxBytes, &count,
			&w.BlockedReason, &w.PendingID, &w.NextAttemptAt)
		if err != nil {
			rows.Close()
			return nil, err
		}
		w.Guard.ExpectedCursor, err = decodeCursor(raw)
		if err != nil {
			rows.Close()
			return nil, err
		}
		old := wanted[w.Guard.SubscriptionID]
		if old.WorkerID != w.Guard.WorkerID || old.LeaseToken != w.Guard.LeaseToken {
			continue
		}
		w.Snapshot = &Snapshot{Guard: w.Guard, Config: config}
		w.TargetURL = config.URL
		out[w.Guard.SubscriptionID] = w
		counts[w.Guard.SubscriptionID] = count
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	var load []string
	for _, id := range ids {
		w, ok := out[id]
		if !ok {
			continue
		}
		c := cached[id]
		if c != nil && c.Guard.ConfigVersion == w.Guard.ConfigVersion && c.Guard.WorkerID == w.Guard.WorkerID && c.Guard.LeaseToken == w.Guard.LeaseToken {
			w.Snapshot.Addresses = c.Addresses
		} else if w.PendingID != "" {
			w.Snapshot = nil // pending delivery needs no address set or source
		} else {
			w.Snapshot.Addresses = make([]string, 0, counts[id])
			load = append(load, id)
		}
		out[id] = w
	}
	if len(load) > 0 {
		// Routing needs a set, not a globally sorted million-row stream. Avoid
		// forcing a disk sort; API address pagination retains its own ordering.
		rows, err = tx.Query(ctx, `select subscription_id::text,address from subscription_addresses where subscription_id=any($1::uuid[])`, load)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			var b []byte
			if err = rows.Scan(&id, &b); err != nil {
				rows.Close()
				return nil, err
			}
			w := out[id]
			w.Snapshot.Addresses = append(w.Snapshot.Addresses, addressString(b))
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, tx.Commit(ctx)
}

// deliverablePendingBytes sums the batches that are being delivered. A paused
// or expired subscription, or one of a suspended owner, keeps its batch until
// resume or deletion; counting it would let abandoned subscriptions stop scans
// and admissions for every owner indefinitely.
const deliverablePendingBytes = `select coalesce(sum(p.body_bytes),0)::bigint from pending_batches p
 join subscriptions s on s.id=p.subscription_id join owners o on o.id=s.owner
 where s.status='active' and not o.suspended`

// A soft service-wide admission watermark over deliverable batches. Already
// saved batches always keep retrying. Concurrent workers can overshoot by their
// bounded in-flight scans; disk reserve must also accommodate a complete,
// arbitrarily large event and the batches of inactive subscriptions.
func (s *Postgres) PendingBytes(ctx context.Context) (int64, error) {
	var size int64
	err := s.pool.QueryRow(ctx, deliverablePendingBytes).Scan(&size)
	return size, err
}

func (s *Postgres) admit(ctx context.Context, tx pgx.Tx) error {
	if s.maxPendingBytes == 0 {
		return nil
	}
	var size int64
	if err := tx.QueryRow(ctx, deliverablePendingBytes).Scan(&size); err != nil {
		return err
	}
	if size >= s.maxPendingBytes {
		return ErrCapacity
	}
	return nil
}
