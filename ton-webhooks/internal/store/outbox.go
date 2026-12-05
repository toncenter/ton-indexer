package store

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

func (s *Postgres) ClaimOutbox(ctx context.Context, limit int) ([]OutboxEvent, error) {
	if limit < 1 || limit > BatchSize {
		return nil, ErrInvalid
	}
	tx, err := s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	rows, err := tx.Query(ctx, `with selected as (select id from outbox where acked_at is null and (claim_until is null or claim_until<=clock_timestamp()) order by id limit $1 for update skip locked)
 update outbox o set claim_token=uuidv7(),claim_until=clock_timestamp()+interval '60 seconds' from selected s where o.id=s.id returning o.id::text,o.owner,o.subscription_id::text,o.kind,o.payload,o.claim_token::text,o.claim_until`, limit)
	if err != nil {
		return nil, err
	}
	var out []OutboxEvent
	for rows.Next() {
		var e OutboxEvent
		if err = rows.Scan(&e.ID, &e.OwnerID, &e.SubscriptionID, &e.Kind, &e.Payload, &e.ClaimToken, &e.ClaimUntil); err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, e)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	// UPDATE RETURNING does not promise the order of the candidate CTE.
	slices.SortFunc(out, func(a, b OutboxEvent) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}

// ACK is idempotent for the same token. Expired, replaced and foreign tokens do
// not acknowledge an event. There is no global last-id watermark.
func (s *Postgres) AckOutbox(ctx context.Context, acks []OutboxAck) ([]string, error) {
	if len(acks) > BatchSize {
		return nil, ErrInvalid
	}
	acks = slices.Clone(acks)
	slices.SortFunc(acks, func(a, b OutboxAck) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	tx, err := s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	var out []string
	for _, a := range acks {
		var id string
		err = tx.QueryRow(ctx, `update outbox set acked_at=coalesce(acked_at,clock_timestamp()) where id=$1::uuid and claim_token=$2::uuid and (acked_at is not null or claim_until>clock_timestamp()) returning id::text`, a.ID, a.Token).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}
