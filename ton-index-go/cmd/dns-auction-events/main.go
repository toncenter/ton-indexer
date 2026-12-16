package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

const (
	keyPrefix = "ton-index:v1"
	kvBatch   = 100
	kvPause   = 200 * time.Millisecond
)

func openPG(ctx context.Context, dsn string) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse -pg: %w", err)
	}
	cfg.RuntimeParams["default_transaction_read_only"] = "on"
	cfg.RuntimeParams["statement_timeout"] = "60s"
	cfg.RuntimeParams["jit"] = "off"
	cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
	return pgx.ConnectConfig(ctx, cfg)
}

func main() {
	var pgDsn, kvrocksAddr, kvrocksPassword string
	var dryRun bool

	flag.StringVar(&pgDsn, "pg", "postgresql://localhost:5432", "PostgreSQL connection string with full transaction history")
	flag.StringVar(&kvrocksAddr, "kvrocks", "", "Kvrocks master address")
	flag.StringVar(&kvrocksPassword, "kvrocks-password", "", "Kvrocks password")
	flag.BoolVar(&dryRun, "dry-run", false, "Replay history without writing to Kvrocks")
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "Usage: dns-auction-events [flags]\n\nBackfill .ton DNS auction event records from PostgreSQL transaction history into Kvrocks.")
		flag.PrintDefaults()
	}
	flag.Parse()

	if kvrocksAddr == "" {
		log.Fatal("-kvrocks is required")
	}

	log.Printf("start: kvrocks=%s dry_run=%v", kvrocksAddr, dryRun)

	ctx := context.Background()
	client := redis.NewClient(&redis.Options{
		Addr:        kvrocksAddr,
		Password:    kvrocksPassword,
		ReadTimeout: 30 * time.Second,
	})
	defer client.Close()

	var dst redis.UniversalClient
	if !dryRun {
		dst = client
	}
	if err := run(ctx, client, dst, pgDsn); err != nil {
		log.Fatal(err)
	}
}
