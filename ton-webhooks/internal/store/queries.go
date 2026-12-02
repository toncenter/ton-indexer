package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
)

// The version and page come from one statement snapshot.
func (s *Postgres) Addresses(ctx context.Context, ref SubscriptionRef, after string, limit int) ([]string, int64, error) {
	if limit < 1 || limit > 10001 {
		return nil, 0, ErrInvalid
	}
	var cursor []byte
	if after != "" {
		a, err := addresses([]string{after})
		if err != nil {
			return nil, 0, err
		}
		cursor = a[0]
	}
	var version int64
	var values [][]byte
	err := s.pool.QueryRow(ctx, `select s.config_version,array(select a.address from subscription_addresses a where a.subscription_id=s.id and ($3::bytea is null or a.address>$3) order by a.address limit $4) from subscriptions s where s.id=$1::uuid and s.owner=$2`, ref.SubscriptionID, ref.OwnerID, cursor, limit).Scan(&version, &values)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	out := make([]string, 0, len(values))
	for _, v := range values {
		out = append(out, addressString(v))
	}
	return out, version, err
}
func (s *Postgres) HasAddress(ctx context.Context, ref SubscriptionRef, address string) (bool, error) {
	a, err := addresses([]string{address})
	if err != nil {
		return false, err
	}
	var found bool
	err = s.pool.QueryRow(ctx, `select exists(select 1 from subscription_addresses a where a.subscription_id=s.id and a.address=$3) from subscriptions s where s.id=$1::uuid and s.owner=$2`, ref.SubscriptionID, ref.OwnerID, a[0]).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	return found, err
}

type LogPosition struct {
	At time.Time
	ID int64
}
type LogEntry struct {
	Position LogPosition `json:"-"`
	contract.DeliveryLog
}

func (s *Postgres) Logs(ctx context.Context, ref SubscriptionRef, result, webhook string, after LogPosition, limit int) ([]LogEntry, error) {
	if limit < 1 || limit > 101 || result != "" && result != "failed" && result != "succeeded" {
		return nil, ErrInvalid
	}
	// Owner identity is immutable; the second query also scopes every log row.
	if _, err := s.Get(ctx, ref.OwnerID, ref.SubscriptionID); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `select id,attempted_at,webhook_id,stream,attempt,from_cursor,to_cursor,events,bytes,result,http_status,duration_ms,error,response_excerpt,applied_to_state from delivery_log where subscription_id=$1::uuid and owner=$2 and attempted_at>=clock_timestamp()-interval '7 days' and ($3='' or ($3='succeeded' and result='succeeded') or ($3='failed' and result<>'succeeded')) and ($4='' or webhook_id=$4) and ($5::bigint=0 or (attempted_at,id)<($6,$5)) order by attempted_at desc,id desc limit $7`, ref.SubscriptionID, ref.OwnerID, result, webhook, after.ID, after.At, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (LogEntry, error) {
		var l LogEntry
		var from, to []byte
		if err := row.Scan(&l.Position.ID, &l.AttemptedAt, &l.WebhookID, &l.Stream, &l.Attempt, &from, &to, &l.Events, &l.Bytes, &l.Result, &l.HTTPStatus, &l.DurationMS, &l.Error, &l.ResponseExcerpt, &l.Applied); err != nil {
			return l, err
		}
		l.Position.At = l.AttemptedAt
		c, err := decodeCursor(from)
		if err != nil {
			return l, err
		}
		l.FromCursor, err = c.Encode()
		if err != nil {
			return l, err
		}
		c, err = decodeCursor(to)
		if err != nil {
			return l, err
		}
		l.Cursor, err = c.Encode()
		return l, err
	})
}
