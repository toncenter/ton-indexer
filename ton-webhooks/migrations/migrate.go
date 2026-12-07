package migrations

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed sql
var files embed.FS

const lockID = 827491833 // exclusive to the service DB, held until commit/rollback

func Run(ctx context.Context, pool *pgxpool.Pool) error {
	sql, err := fs.Sub(files, "sql")
	if err != nil {
		return err
	}
	return Apply(ctx, pool, sql)
}

// Apply serializes deployments and applies the complete pending set atomically.
// Initializing the ledger is itself idempotent.
func Apply(ctx context.Context, pool *pgxpool.Pool, files fs.FS) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return errors.New("cannot begin migration")
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if _, err = tx.Exec(ctx, "set local synchronous_commit = on"); err != nil {
		return errors.New("cannot configure migration durability")
	}
	if _, err = tx.Exec(ctx, "set local statement_timeout = '55s'"); err != nil {
		return errors.New("cannot configure migration timeout")
	}
	if _, err = tx.Exec(ctx, "select pg_advisory_xact_lock($1)", int64(lockID)); err != nil {
		return errors.New("cannot acquire migration lock")
	}
	var indexer bool
	if err = tx.QueryRow(ctx, "select to_regclass('public._ton_indexer_progress') is not null or to_regclass('public.transactions') is not null").Scan(&indexer); err != nil {
		return errors.New("cannot identify service database")
	}
	if indexer {
		return errors.New("refusing to migrate an indexer database; use a separate service database")
	}
	if _, err = tx.Exec(ctx, `create table if not exists public.webhook_schema_migrations (
		name text primary key, checksum text not null, applied_at timestamptz not null default now())`); err != nil {
		return errors.New("cannot initialize migration ledger")
	}
	names, err := fs.Glob(files, "*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	valid := regexp.MustCompile(`^[0-9]{4}_[a-z0-9_]+\.sql$`)
	known := make(map[string]string, len(names))
	for i, name := range names {
		if !valid.MatchString(name) || (i > 0 && name[:4] == names[i-1][:4]) {
			return fmt.Errorf("invalid migration filename: %s", name)
		}
		body, err := fs.ReadFile(files, name)
		if err != nil {
			return err
		}
		hash := sha256.Sum256(body)
		known[name] = hex.EncodeToString(hash[:])
	}
	rows, err := tx.Query(ctx, "select name, checksum from public.webhook_schema_migrations order by name")
	if err != nil {
		return errors.New("cannot read migration ledger")
	}
	applied := map[string]bool{}
	last := ""
	for rows.Next() {
		var name, checksum string
		if err := rows.Scan(&name, &checksum); err != nil {
			rows.Close()
			return err
		}
		if known[name] != checksum {
			rows.Close()
			return fmt.Errorf("missing or modified migration: %s", name)
		}
		applied[name], last = true, name
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return errors.New("cannot read migration ledger")
	}
	for _, name := range names {
		if applied[name] {
			continue
		}
		if name < last {
			return fmt.Errorf("out-of-order migration: %s", name)
		}
		body, err := fs.ReadFile(files, name)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, string(body), pgx.QueryExecModeSimpleProtocol); err != nil {
			return fmt.Errorf("migration %s failed", name)
		}
		if _, err = tx.Exec(ctx, "insert into public.webhook_schema_migrations(name,checksum) values ($1,$2)", name, known[name]); err != nil {
			return errors.New("cannot record migration")
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return errors.New("cannot commit migrations")
	}
	return nil
}

// Check verifies the complete embedded migration ledger without applying DDL.
// A process built for a different schema must not start accepting commands.
func Check(ctx context.Context, pool *pgxpool.Pool) error {
	names, err := fs.Glob(files, "sql/*.sql")
	if err != nil {
		return err
	}
	known := make(map[string]string, len(names))
	for _, name := range names {
		raw, err := files.ReadFile(name)
		if err != nil {
			return err
		}
		hash := sha256.Sum256(raw)
		known[name[len("sql/"):]] = hex.EncodeToString(hash[:])
	}
	rows, err := pool.Query(ctx, "select name,checksum from public.webhook_schema_migrations")
	if err != nil {
		return errors.New("migrations_required")
	}
	defer rows.Close()
	for rows.Next() {
		var name, checksum string
		if err = rows.Scan(&name, &checksum); err != nil {
			return err
		}
		if known[name] != checksum {
			return errors.New("migration_schema_mismatch")
		}
		delete(known, name)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(known) != 0 {
		return errors.New("migrations_required")
	}
	return nil
}
