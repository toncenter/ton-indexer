package store

import (
	"context"
	"encoding/json"
)

// SourceState records readiness without changing the persisted cursor. A stale
// scan cannot overwrite a newer config, a pending delivery or its diagnostics.
// An empty reason reports a fresh successful read, not a checkpoint of old work.
func (s *Postgres) SourceState(ctx context.Context, g Guard, reason string) error {
	if reason != "" && reason != "source_not_ready" && reason != "source_data_unavailable" && reason != "history_unavailable" {
		return ErrInvalid
	}
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	r, err := s.workerRow(ctx, tx, g)
	if err != nil {
		return err
	}
	if err = r.scanGuard(g); err != nil {
		return err
	}
	if reason == "" {
		if err = clearBlocked(ctx, tx, r); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	raw, _ := json.Marshal(map[string]string{"code": reason})
	if reason == "source_not_ready" {
		if r.BlockedReason == reason {
			return tx.Commit(ctx)
		}
		_, err = tx.Exec(ctx, `update delivery_state set blocked_reason=$2,last_error=$3,updated_at=clock_timestamp() where subscription_id=$1::uuid`, r.ID, reason, raw)
		if err == nil {
			err = emit(ctx, tx, r.OwnerID, r.ID, "source_blocked", map[string]string{"reason": reason})
		}
	} else {
		state := "paused"
		if reason == "history_unavailable" {
			state = "expired"
		}
		if err = statusChange(ctx, tx, r, state, reason); err == nil {
			_, err = tx.Exec(ctx, `update delivery_state set blocked_reason=null,last_error=$2,updated_at=clock_timestamp() where subscription_id=$1::uuid`, r.ID, raw)
		}
	}
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
