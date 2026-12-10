package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

// MaintenanceLeader holds a session lock on a dedicated pooled connection.
// It must be checked before each sweep and closed on shutdown or connection loss.
type MaintenanceLeader struct{ conn *pgxpool.Conn }

func (s *Postgres) TryMaintenanceLeader(ctx context.Context, network domain.Network) (*MaintenanceLeader, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	var locked bool
	err = conn.QueryRow(ctx, `select pg_try_advisory_lock(hashtext('ton-webhooks-maintenance'),hashtext($1))`, string(network)).Scan(&locked)
	if err != nil {
		// The server may have acquired the lock before the response was lost.
		(&MaintenanceLeader{conn: conn}).Close()
		return nil, err
	}
	if !locked {
		conn.Release()
		return nil, nil
	}
	return &MaintenanceLeader{conn: conn}, nil
}
func (l *MaintenanceLeader) Check(ctx context.Context) error { return l.conn.Ping(ctx) }
func (l *MaintenanceLeader) Close() {
	// Never return an advisory-locked session to the pool, even on failed unlock.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = l.conn.Hijack().Close(ctx)
}

// SweepRetention keeps its continuation across bounded passes. Each batch uses
// an independent short transaction; reaching the end starts the next sweep.
func (s *Postgres) SweepRetention(ctx context.Context, network domain.Network, earliest, head int32, warningBlocks int, after string) (string, error) {
	until := time.Now().Add(4 * time.Second)
	for {
		next, err := s.CheckRetention(ctx, network, earliest, head, warningBlocks, after)
		if err != nil {
			return after, err
		}
		after = next
		if after == "" || !time.Now().Before(until) {
			return after, nil
		}
	}
}
