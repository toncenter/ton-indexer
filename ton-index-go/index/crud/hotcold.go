package crud

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type fedConns struct {
	db             *DbClient
	ctx            context.Context
	acquireTimeout time.Duration
	split          hotColdSplit
	federated      bool
	utimeMargin    uint64

	snapshot          bool
	txs               []pgx.Tx
	hotConn, coldConn *pgxpool.Conn // nil until first use
}

func (fc *fedConns) acquireContext() (context.Context, context.CancelFunc) {
	base := fc.ctx
	if base == nil {
		base = context.Background()
	}
	if fc.acquireTimeout > 0 {
		return context.WithTimeout(base, fc.acquireTimeout)
	}
	return context.WithCancel(base)
}

func (fc *fedConns) acquire(pool *pgxpool.Pool) (*pgxpool.Conn, error) {
	ctx, cancel := fc.acquireContext()
	defer cancel()
	conn, err := pool.Acquire(ctx)
	if err != nil || !fc.snapshot {
		return conn, err
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		conn.Release()
		return nil, err
	}
	fc.txs = append(fc.txs, tx)
	return conn, nil
}

func (fc *fedConns) hotContents(conn *pgxpool.Conn) bool {
	return fc.db.singleHot || conn == fc.hotConn
}

// cold returns the default-pool connection, acquiring it on first use.
func (fc *fedConns) cold() (*pgxpool.Conn, error) {
	if fc.coldConn == nil {
		c, err := fc.acquire(fc.db.Pool)
		if err != nil {
			return nil, err
		}
		fc.coldConn = c
	}
	return fc.coldConn, nil
}

// hot returns the hot-pool connection, or aliases cold in standalone mode.
func (fc *fedConns) hot() (*pgxpool.Conn, error) {
	if !fc.federated {
		return fc.cold()
	}
	if fc.hotConn == nil {
		c, err := fc.acquire(fc.db.HotPool)
		if err != nil {
			return nil, err
		}
		fc.hotConn = c
	}
	return fc.hotConn, nil
}

func (fc *fedConns) conn(cold bool) (*pgxpool.Conn, error) {
	if cold {
		return fc.cold()
	}
	return fc.hot()
}

func (fc *fedConns) connForSeqno(mcSeqno uint64) (*pgxpool.Conn, error) {
	return fc.conn(fc.coldForSeqno(mcSeqno))
}

func (fc *fedConns) coldForSeqno(mcSeqno uint64) bool {
	return fc.federated && mcSeqno < fc.split.Seqno
}

func (db *DbClient) acquireFed(ctx context.Context) (*fedConns, func(), error) {
	fc := &fedConns{db: db, ctx: ctx, federated: db.HotPool != nil}
	if fc.federated {
		split, err := db.Split.Split(ctx)
		if err != nil {
			return nil, nil, err
		}
		fc.split = split
	}
	fc.utimeMargin = db.RouterUtimeMargin
	release := func() {
		for _, tx := range fc.txs {
			ctx, cancel := fc.acquireContext()
			_ = tx.Rollback(ctx)
			cancel()
		}
		fc.txs = nil
		coldConn := fc.coldConn
		hotConn := fc.hotConn
		fc.coldConn = nil
		fc.hotConn = nil
		if coldConn != nil {
			coldConn.Release()
		}
		if hotConn != nil && hotConn != coldConn {
			hotConn.Release()
		}
	}
	return fc, release, nil
}

// hotThenCold checks hot first and consults cold when needed.
// mergeDesc controls partition order for ID pages; nil keeps point-lookup behavior.
// Hot errors degrade to cold-only; cold errors stay fatal because hot is partial.
func hotThenCold[T any, K comparable](fc *fedConns, expect int,
	fetch func(conn *pgxpool.Conn) ([]T, error),
	keyOf func(*T) K,
	mergeDesc *bool,
) ([]T, error) {
	hotConn, hotErr := fc.hot()
	var rows []T
	if hotErr == nil {
		rows, hotErr = fetch(hotConn)
	}
	if hotErr == nil && (!fc.federated || (expect >= 0 && len(rows) >= expect)) {
		return rows, nil
	}
	if !fc.federated {
		return nil, hotErr // single pool: nothing else to try
	}
	coldConn, err := fc.cold()
	if err != nil {
		return nil, err
	}
	coldRows, err := fetch(coldConn)
	if err != nil {
		return nil, err
	}
	if hotErr != nil {
		return coldRows, nil
	}
	if mergeDesc != nil {
		return concatPartitions(rows, coldRows, keyOf, *mergeDesc), nil
	}
	seen := make(map[K]bool, len(rows))
	for i := range rows {
		seen[keyOf(&rows[i])] = true
	}
	for i := range coldRows {
		if !seen[keyOf(&coldRows[i])] {
			rows = append(rows, coldRows[i])
		}
	}
	return rows, nil
}

// idSingleLeg reports whether an id lookup's window proves a single pool can  serve it completely
func idSingleLeg(w routeWindow, s hotColdSplit, utimeMarginSec uint64) (routeDecision, bool) {
	var start, end *uint64
	var coldFloor, hotFloor uint64
	if w.orderByNow {
		start, end = w.startUtime, w.endUtime
		coldFloor = s.Utime
		hotFloor = s.Utime + utimeMarginSec
	} else {
		start, end = w.startLt, w.endLt
		coldFloor = s.Lt
		hotFloor = s.Lt
	}
	if start != nil && *start >= hotFloor {
		return routeHot, true
	}
	if end != nil && *end < coldFloor {
		return routeCold, true
	}
	return routeCold, false
}

// Deeper pages use the normal router to avoid buffering more than this per database.
const idMergeMaxRows = 1000

// concatPartitions keeps each partition's SQL order and prefers hot copies.
// Cross-partition order is approximate: hot first for desc, cold first for asc.
func concatPartitions[T any, K comparable](hotRows, coldRows []T,
	keyOf func(*T) K, desc bool) []T {
	hotRows = dedupeFirst(hotRows, keyOf)
	coldRows = dedupeFirst(coldRows, keyOf)
	hotKeys := make(map[K]bool, len(hotRows))
	for i := range hotRows {
		hotKeys[keyOf(&hotRows[i])] = true
	}
	coldOnly := make([]T, 0, len(coldRows))
	for i := range coldRows {
		if !hotKeys[keyOf(&coldRows[i])] {
			coldOnly = append(coldOnly, coldRows[i])
		}
	}
	if desc {
		return append(hotRows, coldOnly...)
	}
	return append(coldOnly, hotRows...)
}

// dedupeFirst removes repeated keys without changing row order.
func dedupeFirst[T any, K comparable](rows []T, keyOf func(*T) K) []T {
	seen := make(map[K]bool, len(rows))
	out := make([]T, 0, len(rows))
	for i := range rows {
		k := keyOf(&rows[i])
		if !seen[k] {
			seen[k] = true
			out = append(out, rows[i])
		}
	}
	return out
}

func slicePage[T any](rows []T, offset, limit int) []T {
	if offset >= len(rows) {
		return []T{}
	}
	end := min(offset+limit, len(rows))
	return rows[offset:end]
}
