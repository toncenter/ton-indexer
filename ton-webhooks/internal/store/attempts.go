package store

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

func clearBlocked(ctx context.Context, tx pgx.Tx, r *row) error {
	if r.BlockedReason == "" {
		return nil
	}
	if _, err := tx.Exec(ctx, `update delivery_state set blocked_reason=null,last_error=null,updated_at=clock_timestamp() where subscription_id=$1::uuid`, r.ID); err != nil {
		return err
	}
	return emit(ctx, tx, r.OwnerID, r.ID, "source_ready", map[string]any{})
}
func (s *Postgres) ReserveAttempt(ctx context.Context, g Guard, deliveryID string) (Attempt, error) {
	var out Attempt
	tx, err := s.begin(ctx)
	if err != nil {
		return out, err
	}
	defer rollback(tx)
	r, err := s.workerRow(ctx, tx, g)
	if err != nil {
		return out, err
	}
	if !r.held(g) || r.Status != "active" || r.Suspended || r.Pending == nil || r.Pending.DeliveryID != deliveryID {
		return out, ErrStale
	}
	var due bool
	err = tx.QueryRow(ctx, `select (p.next_attempt_at is null or p.next_attempt_at<=clock_timestamp()) and not exists(select 1 from subscription_tests t where t.subscription_id=p.subscription_id and t.reserved_until>clock_timestamp()) and not exists(select 1 from delivery_log l where l.subscription_id=p.subscription_id and l.webhook_id=p.webhook_id and l.lease_token=$2 and l.completed_at is null and l.reserved_until>clock_timestamp()) from pending_batches p where p.subscription_id=$1::uuid`, r.ID, g.LeaseToken).Scan(&due)
	if err != nil {
		return out, err
	}
	if !due {
		return out, ErrNotDue
	}
	secret, err := s.open(r.secret, "secret:"+r.ID)
	if err != nil {
		return out, err
	}
	out.SigningSecret = secret
	if err = tx.QueryRow(ctx, `update pending_batches set attempt=attempt+1 where subscription_id=$1::uuid returning attempt`, r.ID).Scan(&out.Number); err != nil {
		return out, err
	}
	var id int64
	err = tx.QueryRow(ctx, `insert into delivery_log(subscription_id,owner,worker_id,attempted_at,reserved_until,webhook_id,stream,attempt,lease_token,from_cursor,to_cursor,events,bytes)
 select p.subscription_id,$2,$3,clock_timestamp(),clock_timestamp()+interval '15 seconds',p.webhook_id,$4,p.attempt,$5,p.from_cursor,p.to_cursor,p.event_count,p.body_bytes from pending_batches p where p.subscription_id=$1::uuid returning id`, r.ID, r.OwnerID, g.WorkerID, r.EventType, g.LeaseToken).Scan(&id)
	if err != nil {
		return out, err
	}
	if err = tx.QueryRow(ctx, "select body from pending_batches where subscription_id=$1::uuid", r.ID).Scan(&out.Body); err != nil {
		return Attempt{}, err
	}
	out.ID, out.DeliveryID, out.TargetURL = strconv.FormatInt(id, 10), deliveryID, r.Config.URL
	if err = tx.Commit(ctx); err != nil {
		return Attempt{}, err
	}
	return out, nil
}
func safeSnippet(value string) string {
	value = strings.ToValidUTF8(value, "")
	value = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return -1
		}
		return r
	}, value)
	if len(value) > 512 {
		value = value[:512]
		for !utf8.ValidString(value) {
			value = value[:len(value)-1]
		}
	}
	return value
}
func validError(code string) bool {
	if len(code) > 64 {
		return false
	}
	for _, r := range code {
		if r != '_' && (r < 'a' || r > 'z') && (r < '0' || r > '9') {
			return false
		}
	}
	return true
}

// endpoint_failing needs a day since the first failure and at least this many
// failed attempts. The retry schedule makes more within the first day, so the
// deadline governs; the count keeps worker/proxy outages, which suppress
// attempts, from pausing an endpoint that was barely tried.
const FailuresBeforePause = 20

func retryDelay(failures int, status int, retryAfter time.Duration) time.Duration {
	schedule := []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute}
	d := time.Duration(float64(schedule[min(max(failures-1, 0), len(schedule)-1)]) * (0.8 + rand.Float64()*0.4))
	if status == 429 || status == 502 || status == 503 || status == 504 {
		d = max(d, min(max(retryAfter, 0), 10*time.Minute))
	}
	return d
}
func (s *Postgres) ApplyResult(ctx context.Context, g Guard, attemptID string, result Result) error {
	id, err := strconv.ParseInt(attemptID, 10, 64)
	if err != nil || id <= 0 || !validError(result.ErrorCode) || result.StatusCode != 0 && (result.StatusCode < 100 || result.StatusCode > 599) || result.Duration < 0 {
		return ErrInvalid
	}
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	// The durable reservation remains available after DELETE for diagnostic logs.
	var owner, subscription, worker, webhook string
	var token int64
	err = tx.QueryRow(ctx, `select owner,subscription_id::text,worker_id,lease_token,webhook_id from delivery_log where id=$1`, id).Scan(&owner, &subscription, &worker, &token, &webhook)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrStale
	}
	if err != nil {
		return err
	}
	if subscription != g.SubscriptionID || worker != g.WorkerID || token != g.LeaseToken {
		return ErrStale
	}
	if _, err = lockOwner(ctx, tx, owner, false, false); err != nil {
		return err
	}
	r, err := readRow(ctx, tx, subscription, owner, true)
	if errors.Is(err, ErrNotFound) {
		r = nil
	} else if err != nil {
		return err
	}
	var completed *time.Time
	var previouslyApplied bool
	var attempt int
	if err = tx.QueryRow(ctx, `select completed_at,attempt,applied_to_state from delivery_log where id=$1 for update`, id).Scan(&completed, &attempt, &previouslyApplied); err != nil {
		return err
	}
	if completed != nil {
		if err = tx.Commit(ctx); err != nil {
			return err
		}
		if !previouslyApplied {
			return ErrStale
		}
		return nil
	}
	if r != nil {
		if err = tx.QueryRow(ctx, "select clock_timestamp()").Scan(&r.now); err != nil {
			return err
		}
	}
	applied := r != nil && r.held(g) && r.Pending != nil && r.Pending.DeliveryID == webhook
	if applied {
		var current int
		if err = tx.QueryRow(ctx, "select attempt from pending_batches where subscription_id=$1::uuid", subscription).Scan(&current); err != nil {
			return err
		}
		// A persisted batch can only acknowledge its own starting position;
		// a pending row that disagrees with the cursor is never applied.
		applied = current == attempt && r.Pending.FromCursor == r.Cursor && forward(r.Cursor, r.Pending.CursorTo) == nil
	}
	success := result.StatusCode >= 200 && result.StatusCode < 300
	outcome := "connection_error"
	if result.StatusCode != 0 {
		outcome = "http_error"
	} else if result.ErrorCode == "timeout" || result.ErrorCode == "blocked" {
		outcome = result.ErrorCode
	}
	if success {
		outcome = "succeeded"
	}
	snippet := safeSnippet(result.ResponseSnippet)
	if success {
		snippet = ""
	}
	_, err = tx.Exec(ctx, `update delivery_log set completed_at=clock_timestamp(),result=$2,http_status=nullif($3,0),duration_ms=$4,error=nullif($5,''),response_excerpt=nullif($6,''),applied_to_state=$7 where id=$1`, id, outcome, result.StatusCode, min(result.Duration.Milliseconds(), int64(2147483647)), result.ErrorCode, snippet, applied)
	if err != nil {
		return err
	}
	if applied {
		if success {
			to, e := encodeCursor(r.Pending.CursorTo)
			if e != nil {
				return e
			}
			if _, err = tx.Exec(ctx, `update delivery_state set cursor=$2,failing_since=null,last_error=null,last_success_at=clock_timestamp(),updated_at=clock_timestamp() where subscription_id=$1::uuid`, r.ID, to); err != nil {
				return err
			}
			if err = clearBlocked(ctx, tx, r); err != nil {
				return err
			}

			if _, err = tx.Exec(ctx, "delete from pending_batches where subscription_id=$1::uuid", r.ID); err != nil {
				return err
			}
		} else if result.ErrorCode == "proxy_unavailable" || result.ErrorCode == "internal_error" {
			// Not an endpoint outcome: the failure cycle and backoff stay as they were.
			if _, err = tx.Exec(ctx, `update pending_batches set next_attempt_at=clock_timestamp()+interval '5 seconds' where subscription_id=$1::uuid`, r.ID); err != nil {
				return err
			}
		} else {
			failure, _ := json.Marshal(map[string]any{"code": result.ErrorCode, "http_status": result.StatusCode})
			if _, err = tx.Exec(ctx, `update delivery_state set failing_since=coalesce(failing_since,clock_timestamp()),last_error=$2,updated_at=clock_timestamp() where subscription_id=$1::uuid`, r.ID, failure); err != nil {
				return err
			}
			var count int
			if err = tx.QueryRow(ctx, `update pending_batches set consecutive_failures=consecutive_failures+1 where subscription_id=$1::uuid returning consecutive_failures`, r.ID).Scan(&count); err != nil {
				return err
			}
			delay := retryDelay(count, result.StatusCode, result.RetryAfter)
			if _, err = tx.Exec(ctx, `update pending_batches set next_attempt_at=clock_timestamp()+$2*interval '1 second' where subscription_id=$1::uuid`, r.ID, durationSeconds(delay)); err != nil {
				return err
			}
			reason := ""
			switch result.StatusCode {
			case 410:
				reason = "endpoint_gone"
			case 413:
				reason = "payload_too_large"
			}
			if reason == "" && count >= FailuresBeforePause && r.FailingSince != nil && !r.FailingSince.After(r.now.Add(-24*time.Hour)) {
				reason = "endpoint_failing"
			}
			if reason != "" {
				if err = statusChange(ctx, tx, r, "paused", reason); err != nil {
					return err
				}
			}
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	if !applied {
		return ErrStale
	}
	return nil
}
