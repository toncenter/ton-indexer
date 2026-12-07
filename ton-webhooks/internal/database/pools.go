package database

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

// OpenService uses its own ordinary PostgreSQL pool: no indexer codecs or routing.
func OpenService(ctx context.Context, dsn string, maxConns ...int) (*pgxpool.Pool, error) {
	return open(ctx, dsn, false, true, nil, maxConns...)
}
func OpenSource(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	return open(ctx, dsn, true, true, nil)
}

// NewSource configures a lazy pool so saved deliveries can run while the source
// is offline, including after a process restart.
func NewSource(ctx context.Context, dsn string, maxConns ...int) (*pgxpool.Pool, error) {
	return open(ctx, dsn, true, false, nil, maxConns...)
}

func OpenServiceTraced(ctx context.Context, dsn string, maxConns int, tracer pgx.QueryTracer) (*pgxpool.Pool, error) {
	return open(ctx, dsn, false, true, tracer, maxConns)
}
func NewSourceTraced(ctx context.Context, dsn string, maxConns int, tracer pgx.QueryTracer) (*pgxpool.Pool, error) {
	return open(ctx, dsn, true, false, tracer, maxConns)
}

func open(ctx context.Context, dsn string, source, ping bool, tracer pgx.QueryTracer, maxConns ...int) (*pgxpool.Pool, error) {
	c, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL configuration")
	}
	c.ConnConfig.Tracer = tracer
	c.MaxConns, c.MinConns = 4, 0
	if len(maxConns) > 0 && maxConns[0] != 0 {
		if maxConns[0] < 1 || maxConns[0] > 128 {
			return nil, errors.New("pool size must be 1..128")
		}
		c.MaxConns = int32(maxConns[0])
	}
	c.ConnConfig.ConnectTimeout = 5 * time.Second
	c.ConnConfig.RuntimeParams["statement_timeout"] = "5000"
	c.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = "10000"
	if source {
		c.ConnConfig.RuntimeParams["application_name"] = "ton-webhooks-source"
		c.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
		c.ConnConfig.RuntimeParams["jit"] = "off"
	} else {
		c.ConnConfig.RuntimeParams["application_name"] = "ton-webhooks-service"
		c.ConnConfig.RuntimeParams["synchronous_commit"] = "on"
	}
	c.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		var readOnly, sync string
		if err := conn.QueryRow(ctx, "select current_setting('transaction_read_only'), current_setting('synchronous_commit')").Scan(&readOnly, &sync); err != nil {
			return errors.New("cannot verify PostgreSQL session")
		}
		if source && readOnly != "on" {
			return errors.New("source session must be read-only")
		}
		if !source && (readOnly != "off" || sync != "on") {
			return errors.New("service session must be writable with synchronous_commit=on")
		}
		if source {
			return rowdata.RegisterTONTypes(ctx, conn)
		}
		return nil
	}
	// target_session_attrs also applies to reused connections. A former primary
	// can remain reachable after demotion; discard it before a new transaction.
	if validate := c.ConnConfig.ValidateConnect; validate != nil {
		c.BeforeAcquire = func(ctx context.Context, conn *pgx.Conn) bool {
			return validate(ctx, conn.PgConn()) == nil
		}
	}
	p, err := pgxpool.NewWithConfig(ctx, c)
	if err != nil {
		return nil, errors.New("cannot create PostgreSQL pool")
	}
	if ping {
		if err = p.Ping(ctx); err != nil {
			p.Close()
			return nil, errors.New("PostgreSQL unavailable or session settings rejected")
		}
	}
	return p, nil
}
