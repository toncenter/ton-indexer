// Package bootstrap contains the connection checks shared by the offline
// PostgreSQL 1.4 snapshot tools. Legacy metadata sources have no role.
package bootstrap

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

func Open(ctx context.Context, dsn string, readOnly bool, roles ...string) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("invalid PostgreSQL connection string")
	}
	if readOnly {
		cfg.RuntimeParams["default_transaction_read_only"] = "on"
	}
	cfg.RuntimeParams["jit"] = "off"
	cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if len(roles) == 0 {
		return conn, nil
	}
	var major, minor int
	var role string
	err = conn.QueryRow(ctx, "SELECT major, minor, role FROM ton_db_version WHERE id=1").Scan(&major, &minor, &role)
	if err == nil && (major != 1 || minor != 4 || !slices.Contains(roles, role)) {
		err = fmt.Errorf("expected PostgreSQL schema 1.4 (%s), got %d.%d (%s)", strings.Join(roles, " or "), major, minor, role)
	}
	if err == nil {
		err = rowdata.RegisterTONTypes(ctx, conn)
	}
	if err != nil {
		conn.Close(ctx)
		return nil, err
	}
	return conn, nil
}
