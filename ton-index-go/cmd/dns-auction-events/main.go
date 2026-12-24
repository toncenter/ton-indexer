package main

import (
	"context"
	"flag"
	"fmt"
	"log"

	"github.com/jackc/pgx/v5"
)

func openPG(ctx context.Context, dsn string, readOnly bool) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if readOnly {
		cfg.RuntimeParams["default_transaction_read_only"] = "on"
	}
	cfg.RuntimeParams["statement_timeout"] = "60s"
	cfg.RuntimeParams["jit"] = "off"
	cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
	return pgx.ConnectConfig(ctx, cfg)
}

func run(ctx context.Context, historyDSN, stateDSN string, dryRun bool) error {
	conn, err := openPG(ctx, historyDSN, dryRun)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	var role string
	if err := conn.QueryRow(ctx, "SELECT role FROM ton_db_version WHERE major=1 AND minor=4").Scan(&role); err != nil {
		return err
	}
	state := conn
	switch role {
	case "standalone":
		if stateDSN != "" {
			return fmt.Errorf("standalone includes state, omit -pg-state")
		}
	case "cold":
		if stateDSN == "" {
			return fmt.Errorf("-pg-state is required for cold")
		}
		state, err = openPG(ctx, stateDSN, true)
		if err != nil {
			return err
		}
		defer state.Close(ctx)
		if err := state.QueryRow(ctx, "SELECT role FROM ton_db_version WHERE major=1 AND minor=4 AND role='state'").Scan(&role); err != nil {
			return fmt.Errorf("expected a state database: %w", err)
		}
	default:
		return fmt.Errorf("expected standalone or cold history, got %s", role)
	}
	return replay(ctx, conn, state, dryRun)
}

func main() {
	history := flag.String("pg", "", "PostgreSQL DSN for standalone or cold with full history")
	state := flag.String("pg-state", "", "State PostgreSQL DSN for cold")
	dryRun := flag.Bool("dry-run", false, "Replay history without inserting events")
	flag.Parse()
	if *history == "" {
		log.Fatal("-pg is required")
	}
	if err := run(context.Background(), *history, *state, *dryRun); err != nil {
		log.Fatal(err)
	}
}
