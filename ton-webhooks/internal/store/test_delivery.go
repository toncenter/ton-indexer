package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
)

type TestResponse = contract.TestResponse

// The reservation commits before HTTP. A replay never sends again, including
// after an API crash: the recorded result remains unknown until completion.
func (s *Postgres) ReserveTest(ctx context.Context, ref SubscriptionRef) (TestResponse, Attempt, error) {
	var attempt Attempt
	response, err := command(ctx, s, ref.OwnerID, "POST", subPath(ref.SubscriptionID, "/test"), ref.Idempotency, false, 200, func(tx pgx.Tx, _ bool) (TestResponse, error) {
		r, err := lockedRef(ctx, tx, ref)
		if err != nil {
			return TestResponse{}, err
		}
		if r.Suspended {
			return TestResponse{}, ErrSuspended
		}
		if r.Status != "paused" {
			return TestResponse{}, ErrConflict
		}
		var busy, recent bool
		err = tx.QueryRow(ctx, `select exists(select 1 from delivery_log where subscription_id=$1::uuid and completed_at is null and reserved_until>clock_timestamp()) or exists(select 1 from subscription_tests where subscription_id=$1::uuid and reserved_until>clock_timestamp()), exists(select 1 from subscription_tests where subscription_id=$1::uuid and started_at>clock_timestamp()-interval '10 seconds')`, r.ID).Scan(&busy, &recent)
		if err != nil {
			return TestResponse{}, err
		}
		if busy {
			return TestResponse{}, ErrConflict
		}
		if recent {
			return TestResponse{}, ErrRateLimited
		}
		err = tx.QueryRow(ctx, `insert into subscription_tests(subscription_id,token,started_at,reserved_until) values($1::uuid,uuidv7(),clock_timestamp(),clock_timestamp()+interval '15 seconds') on conflict(subscription_id) do update set token=excluded.token,started_at=excluded.started_at,reserved_until=excluded.reserved_until returning token::text`, r.ID).Scan(&attempt.ID)
		if err != nil {
			return TestResponse{}, err
		}
		attempt.DeliveryID = "test_" + attempt.ID
		attempt.TargetURL = r.Config.URL
		attempt.SigningSecret, err = s.open(r.secret, "secret:"+r.ID)
		if err != nil {
			return TestResponse{}, err
		}
		attempt.Body, err = json.Marshal(contract.WebhookTest{Type: "webhook.test", Timestamp: r.now.UTC(), Data: contract.TestData{SubscriptionID: r.ID, Network: r.Network, Stream: r.EventType}})
		return TestResponse{WebhookID: attempt.DeliveryID, Result: "unknown"}, err
	}, nil)
	return response, attempt, err
}
func (s *Postgres) CanSendTest(ctx context.Context, ref SubscriptionRef, a Attempt) error {
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err = lockOwner(ctx, tx, ref.OwnerID, false, false); err != nil {
		return err
	}
	r, err := lockedRef(ctx, tx, ref)
	if err != nil {
		return err
	}
	if r.Suspended {
		return ErrSuspended
	}
	if r.Status != "paused" || r.Config.URL != a.TargetURL {
		return ErrConflict
	}
	var valid bool
	err = tx.QueryRow(ctx, `select exists(select 1 from subscription_tests where subscription_id=$1::uuid and token=$2::uuid and reserved_until>clock_timestamp())`, r.ID, a.ID).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return ErrConflict
	}
	return tx.Commit(ctx)
}
func (s *Postgres) FinishTest(ctx context.Context, ref SubscriptionRef, a Attempt, result Result) (TestResponse, error) {
	out := TestResponse{WebhookID: a.DeliveryID, Result: "http_error"}
	ms := result.Duration.Milliseconds()
	out.DurationMS = &ms
	if result.StatusCode != 0 {
		out.HTTPStatus = &result.StatusCode
	}
	if result.ErrorCode != "" {
		out.Result = result.ErrorCode
		code := result.ErrorCode
		out.Error = &code
	} else if result.StatusCode >= 200 && result.StatusCode < 300 {
		out.Result = "succeeded"
	} else {
		code := "http_error"
		out.Error = &code
	}
	// This updates only the test slot/idempotent response, even if a concurrent
	// resume, delete, suspend or URL change happened during HTTP.
	_, err := command(ctx, s, ref.OwnerID, "", "", Idempotency{}, false, 200, func(tx pgx.Tx, _ bool) (struct{}, error) {
		if _, err := tx.Exec(ctx, `update subscription_tests set reserved_until=null where subscription_id=$1::uuid and token=$2::uuid`, ref.SubscriptionID, a.ID); err != nil {
			return struct{}{}, err
		}
		if ref.Idempotency.Key == "" {
			return struct{}{}, nil
		}
		path := subPath(ref.SubscriptionID, "/test")
		var encrypted []byte
		err := tx.QueryRow(ctx, `select response_enc from idempotency_keys where owner=$1 and method='POST' and path=$2 and key=$3 and request_hash=$4 and expires_at>clock_timestamp()`, ref.OwnerID, path, ref.Idempotency.Key, ref.Idempotency.RequestHash[:]).Scan(&encrypted)
		if errors.Is(err, pgx.ErrNoRows) {
			return struct{}{}, nil
		}
		if err != nil {
			return struct{}{}, err
		}
		scopeBytes, _ := json.Marshal([]string{ref.OwnerID, "POST", path, ref.Idempotency.Key})
		scope := "idempotency:" + string(scopeBytes)
		raw, err := s.open(encrypted, scope)
		if err != nil {
			return struct{}{}, err
		}
		var previous TestResponse
		if err = json.Unmarshal(raw, &previous); err != nil {
			return struct{}{}, err
		}
		if previous.WebhookID != a.DeliveryID {
			return struct{}{}, nil
		}
		raw, err = json.Marshal(out)
		if err != nil {
			return struct{}{}, err
		}
		encrypted, err = s.seal(raw, scope)
		if err != nil {
			return struct{}{}, err
		}
		_, err = tx.Exec(ctx, `update idempotency_keys set response_enc=$4 where owner=$1 and method='POST' and path=$2 and key=$3`, ref.OwnerID, path, ref.Idempotency.Key, encrypted)
		return struct{}{}, err
	}, nil)
	return out, err
}

const TestTimeout = 15 * time.Second
