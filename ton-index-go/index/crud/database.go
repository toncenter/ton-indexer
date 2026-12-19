package crud

import (
	"context"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

type DbClient struct {
	Pool      *pgxpool.Pool
	HotPool   *pgxpool.Pool
	StatePool *pgxpool.Pool
	singleHot bool
	Split     *SplitProvider
	Kvrocks   *KvrocksStore

	RouterUtimeMargin uint64
}

// SQLQueryer lets row scanners run on a pool connection or inside a snapshot.
type SQLQueryer = rowdata.SQLQueryer

// RegisterTONTypes registers only the primitive indexer types and their arrays.
// Consumers of finalized rows do not need action-classifier composite types.
func RegisterTONTypes(ctx context.Context, conn *pgx.Conn) error {
	return rowdata.RegisterTONTypes(ctx, conn)
}

func afterConnectRegisterTypes(ctx context.Context, conn *pgx.Conn) error {
	if err := RegisterTONTypes(ctx, conn); err != nil {
		return err
	}

	optional_type_names := []string{
		"peer_swap_details",
		"liquidity_vault_excess_details",
		"_peer_swap_details",
		"_liquidity_vault_excess_details",
	}
	for _, type_name := range optional_type_names {
		var regtype *string
		if err := conn.QueryRow(ctx, "select to_regtype($1)::text", type_name).Scan(&regtype); err != nil {
			return fmt.Errorf("failed to look up type '%s': %v", type_name, err)
		}
		if regtype == nil {
			continue
		}
		data_type, err := conn.LoadType(ctx, type_name)
		if err != nil {
			return fmt.Errorf("failed to load type '%s': %v", type_name, err)
		}
		conn.TypeMap().RegisterType(data_type)
	}
	return nil
}

type ServiceVersion struct {
	Major int32
	Minor int32
	Patch int32
}

func LoadVersion(pool *pgxpool.Pool) ServiceVersion {
	ctx := context.Background()
	query := `SELECT major, minor, patch as extra FROM ton_db_version where id = 1;`

	version := ServiceVersion{1, 2, 0}
	err := pool.QueryRow(ctx, query).Scan(&version.Major, &version.Minor, &version.Patch)
	if err != nil {
		log.Printf("Warning: Failed to load version: %v", err)
	}
	return version
}

func makePool(dsn string, maxconns int, minconns int) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if maxconns > 0 {
		config.MaxConns = int32(maxconns)
	}
	if minconns > 0 {
		config.MinConns = int32(minconns)
	}
	if config.ConnConfig.RuntimeParams == nil {
		config.ConnConfig.RuntimeParams = map[string]string{}
	}
	config.ConnConfig.RuntimeParams["jit"] = "off"
	config.HealthCheckPeriod = 60 * time.Second
	config.AfterConnect = afterConnectRegisterTypes
	return pgxpool.NewWithConfig(context.Background(), config)
}

func NewDbClient(dsn string, maxconns int, minconns int, kvrocks *KvrocksStore) (*DbClient, error) {
	pool, err := makePool(dsn, maxconns, minconns)
	if err != nil {
		return nil, fmt.Errorf("failed to create connection pool: %v", err)
	}
	if err = pool.Ping(context.Background()); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to ping database: %v", err)
	}
	return &DbClient{Pool: pool, StatePool: pool, Kvrocks: kvrocks}, nil
}

type DatabaseConfig struct {
	PG, Hot, State     string
	MaxConns, MinConns int
	SplitTTL           time.Duration
}

func (cfg DatabaseConfig) open(dsn string, roles ...string) (*pgxpool.Pool, string, error) {
	pool, err := makePool(dsn, cfg.MaxConns, cfg.MinConns)
	if err != nil {
		return nil, "", err
	}
	var major, minor int
	var role string
	err = pool.QueryRow(context.Background(), "SELECT major, minor, role FROM ton_db_version WHERE id=1").Scan(&major, &minor, &role)
	if err != nil {
		pool.Close()
		return nil, "", err
	}
	if major != 1 || minor != 4 || !slices.Contains(roles, role) {
		pool.Close()
		return nil, "", fmt.Errorf("expected schema 1.4 with role in %v, got %d.%d %s", roles, major, minor, role)
	}
	return pool, role, nil
}

func NewAPIClient(cfg DatabaseConfig, kvrocks *KvrocksStore) (*DbClient, error) {
	roles := []string{"standalone"}
	if cfg.Hot != "" {
		if cfg.State == "" {
			return nil, fmt.Errorf("-pg-hot requires -pg-state")
		}
		roles = []string{"cold"}
	} else if cfg.State != "" {
		roles = []string{"hot", "cold"}
	}

	pool, role, err := cfg.open(cfg.PG, roles...)
	if err != nil {
		return nil, fmt.Errorf("-pg: %w", err)
	}
	db := &DbClient{Pool: pool, StatePool: pool, singleHot: role == "hot", Kvrocks: kvrocks}
	if cfg.State != "" {
		db.StatePool, _, err = cfg.open(cfg.State, "state")
		if err != nil {
			db.Close()
			return nil, fmt.Errorf("-pg-state: %w", err)
		}
	}
	if cfg.Hot != "" {
		db.HotPool, _, err = cfg.open(cfg.Hot, "hot")
		if err != nil {
			db.Close()
			return nil, fmt.Errorf("-pg-hot: %w", err)
		}
		db.Split = newSplitProvider(db.HotPool, cfg.SplitTTL)
	}
	return db, nil
}

func (db *DbClient) Close() {
	if db.StatePool != nil && db.StatePool != db.Pool {
		db.StatePool.Close()
	}
	if db.HotPool != nil {
		db.HotPool.Close()
	}
	if db.Pool != nil {
		db.Pool.Close()
	}
}
