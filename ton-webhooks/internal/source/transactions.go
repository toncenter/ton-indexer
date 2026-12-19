package source

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/strict"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

type TransactionsReader struct {
	Pool      *pgxpool.Pool
	Network   domain.Network
	StatePool *pgxpool.Pool
}

type transactionSession struct {
	tx        pgx.Tx
	state     pgx.Tx // Shares tx in standalone.
	hot       bool
	bounds    Bounds
	network   domain.Network
	eventType domain.EventType
	limit     int
	ctx       context.Context
	cancel    context.CancelFunc
	closed    bool
}

var _ Reader = (*TransactionsReader)(nil)

func (r *TransactionsReader) Open(ctx context.Context, network domain.Network, eventType domain.EventType, limits Limits) (Session, error) {
	if (network != domain.Mainnet && network != domain.Testnet) || network != r.Network || eventType != domain.Transactions {
		return nil, domain.ErrCursorScope
	}
	s, err := openSnapshot(ctx, r.Pool, r.StatePool, network, eventType, limits)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func openSnapshot(ctx context.Context, pool, statePool *pgxpool.Pool, network domain.Network, eventType domain.EventType, limits Limits) (*transactionSession, error) {
	if pool == nil {
		return nil, errors.New("missing source pool")
	}
	if limits.MaxRows <= 0 || limits.MaxRows > 1000 || limits.MaxDuration <= 0 || limits.MaxDuration > MaxSnapshotDuration {
		return nil, errors.New("source limits require 1..1000 rows and a duration <= 10s")
	}
	ctx, cancel := context.WithTimeout(ctx, limits.MaxDuration)
	s := &transactionSession{network: network, eventType: eventType, limit: limits.MaxRows, ctx: ctx, cancel: cancel}
	opts := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	tx, err := pool.BeginTx(ctx, opts)
	if err != nil {
		cancel()
		return nil, err
	}
	s.tx = tx
	if err = s.readBounds(ctx, statePool, opts); err != nil {
		_ = s.Close(context.Background())
		return nil, fmt.Errorf("%w: source bounds unavailable: %w", strict.ErrSourceNotReady, err)
	}
	return s, nil
}

func (s *transactionSession) readBounds(ctx context.Context, statePool *pgxpool.Pool, opts pgx.TxOptions) error {
	b := &s.bounds
	const oldest = `(SELECT seqno FROM blocks
		WHERE workchain=-1 AND shard=-9223372036854775808
		  AND mc_block_seqno=seqno AND mc_block_seqno <= p.finalized_mc_seqno
		ORDER BY seqno LIMIT 1)`
	if statePool == nil {
		s.state = s.tx
		err := s.tx.QueryRow(ctx, `SELECT `+oldest+`, p.finalized_mc_seqno, w.value
			FROM ton_db_version v JOIN _ton_indexer_progress p USING (id)
			JOIN _ton_state_watermark w USING (id)
			WHERE v.id=1 AND v.major=1 AND v.minor=4 AND v.role='standalone'`).
			Scan(&b.MinAvailableMCSeqno, &b.PostgresHeadMCSeqno, &b.StateHeadMCSeqno)
		if err != nil {
			return err
		}
	} else {
		// Before the first split, hot starts at the oldest finalized MC block.
		err := s.tx.QueryRow(ctx, `SELECT coalesce(s.seqno, `+oldest+`), p.finalized_mc_seqno
			FROM ton_db_version v JOIN _ton_indexer_progress p USING (id)
			LEFT JOIN _ton_hot_cold_split s USING (id)
			WHERE v.id=1 AND v.major=1 AND v.minor=4 AND v.role='hot'`).
			Scan(&b.MinAvailableMCSeqno, &b.PostgresHeadMCSeqno)
		if err != nil {
			return err
		}
		state, err := statePool.BeginTx(ctx, opts)
		if err != nil {
			return err
		}
		s.state, s.hot = state, true
		err = state.QueryRow(ctx, `SELECT w.value FROM ton_db_version v JOIN _ton_state_watermark w USING (id)
			WHERE v.id=1 AND v.major=1 AND v.minor=4 AND v.role='state'`).Scan(&b.StateHeadMCSeqno)
		if err != nil {
			return err
		}
	}
	b.HeadMCSeqno = min(b.PostgresHeadMCSeqno, b.StateHeadMCSeqno)
	if b.MinAvailableMCSeqno < 0 || b.HeadMCSeqno < b.MinAvailableMCSeqno {
		return fmt.Errorf("invalid source range %d..%d", b.MinAvailableMCSeqno, b.HeadMCSeqno)
	}
	return nil
}

func (s *transactionSession) Bounds() Bounds { return s.bounds }

// Each call combines the session lifetime with the caller's cancellation.
func (s *transactionSession) callContext(parent context.Context) (context.Context, func(), error) {
	if s.closed {
		return nil, nil, errors.New("source snapshot is closed")
	}
	if err := s.ctx.Err(); err != nil {
		return nil, nil, err
	}
	deadline, _ := s.ctx.Deadline()
	ctx, cancel := context.WithDeadline(parent, deadline)
	stop := context.AfterFunc(s.ctx, cancel)
	return ctx, func() { stop(); cancel() }, nil
}

func (s *transactionSession) Close(ctx context.Context) error {
	if s.closed {
		return nil
	}
	s.closed = true
	s.cancel()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if s.hot {
		return errors.Join(rollback(ctx, s.state), rollback(ctx, s.tx))
	}
	return rollback(ctx, s.tx)
}

func rollback(ctx context.Context, tx pgx.Tx) error {
	err := tx.Rollback(ctx)
	if errors.Is(err, pgx.ErrTxClosed) {
		return nil
	}
	return err
}

// Discover visits at most one MC block and reads only routing fields. An extra
// row proves whether this page actually finishes the block. A missing block
// never counts as an empty block. Sessions must not be used concurrently.
func (s *transactionSession) Discover(parent context.Context, after domain.Cursor) (*Discovery, error) {
	if err := after.Validate(); err != nil {
		return nil, err
	}
	if after.Network != s.network || after.EventType != s.eventType {
		return nil, domain.ErrCursorScope
	}
	ctx, cancel, err := s.callContext(parent)
	if err != nil {
		return nil, err
	}
	defer cancel()
	d := &Discovery{owner: s, start: after, through: after, status: Ready}
	// Check rollback before availability, even for a completed cursor at head.
	if after.MCSeqno > s.bounds.HeadMCSeqno {
		d.status = NotReady
		d.reason = "head_behind_cursor"
		return d, nil
	}
	block := int64(after.MCSeqno)
	if after.BlockComplete {
		block++
	}
	if block > int64(s.bounds.HeadMCSeqno) {
		return d, nil
	}
	if block < int64(s.bounds.MinAvailableMCSeqno) {
		d.status = DataLoss
		d.reason = "cursor_before_hot_boundary"
		return d, nil
	}
	var exists bool
	err = s.tx.QueryRow(ctx, `select exists(select 1 from blocks where workchain=-1 and shard=-9223372036854775808 and seqno=$1 and mc_block_seqno=$1)`, int32(block)).Scan(&exists)
	if err != nil {
		return nil, err
	}
	if !exists {
		d.status = NotReady
		d.reason = "missing_mc_block"
		return d, nil
	}
	query := `select T.lt,T.hash,T.account,M.opcode,T.descr,M.tx_hash from transactions T
	left join messages M on M.mc_seqno=T.mc_block_seqno and M.tx_lt=T.lt and M.tx_hash=T.hash and M.direction='in'
	where T.mc_block_seqno=$1`
	if s.eventType == domain.JettonTransfers {
		query += ` and (M.opcode=395134233 or (M.tx_hash is null and T.descr='ord'))`
	}
	args := []any{int32(block)}
	if !after.BlockComplete {
		query += ` and (T.lt,T.hash)>($2,$3::text::tonhash)`
		args = append(args, int64(after.LT), base64.StdEncoding.EncodeToString(after.Hash[:]))
	}
	query += fmt.Sprintf(" order by T.lt,T.hash limit $%d", len(args)+1)
	args = append(args, s.limit+1)
	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var lt int64
		var hash models.HashType
		var account models.AccountAddress
		var opcode *int32
		var kind string
		var incomingHash *models.HashType
		if err = rows.Scan(&lt, &hash, &account, &opcode, &kind, &incomingHash); err != nil {
			return nil, err
		}
		if kind == "ord" && incomingHash == nil {
			return nil, fmt.Errorf("%w: missing incoming message", strict.ErrSourceNotReady)
		}
		raw, e := base64.StdEncoding.DecodeString(string(hash))
		if e != nil || len(raw) != 32 || lt < 0 {
			return nil, fmt.Errorf("%w: invalid transaction position", strict.ErrSourceNotReady)
		}
		c := TransactionCandidate{Account: account, Position: domain.Cursor{Network: s.network, EventType: s.eventType, MCSeqno: int32(block), LT: uint64(lt)}}
		copy(c.Position.Hash[:], raw)
		if opcode != nil {
			op := uint32(*opcode)
			c.Opcode = &op
		}
		if len(d.candidates) > 0 {
			cmp, _ := domain.Compare(d.candidates[len(d.candidates)-1].Position, c.Position)
			if cmp >= 0 {
				return nil, fmt.Errorf("%w: duplicate transaction/input", strict.ErrSourceNotReady)
			}
		}
		d.candidates = append(d.candidates, c)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(d.candidates) > s.limit {
		d.candidates = d.candidates[:s.limit]
		d.through = d.candidates[len(d.candidates)-1].Position
	} else {
		d.through = domain.Cursor{Network: s.network, EventType: s.eventType, MCSeqno: int32(block), BlockComplete: true}
	}
	return d, nil
}

func (s *transactionSession) Read(ctx context.Context, after domain.Cursor, filter TransactionFilter) (Page, error) {
	d, err := s.Discover(ctx, after)
	if err != nil {
		return Page{ScannedThrough: after, Status: NotReady}, err
	}
	return s.Materialize(ctx, d, filter)
}

// Materialize can be called for several filters against the same discovery.
// A failed dependency discards this page; its cursor stays at discovery.start.
func (s *transactionSession) Materialize(parent context.Context, d *Discovery, filter TransactionFilter) (Page, error) {
	if d == nil || d.owner != s {
		return Page{}, errors.New("discovery belongs to a different snapshot")
	}
	page := Page{ScannedThrough: d.start, Status: NotReady, Reason: d.reason}
	ctx, cancel, err := s.callContext(parent)
	if err != nil {
		return page, err
	}
	defer cancel()
	if d.status != Ready {
		page.Status = d.status
		return page, nil
	}
	accounts, err := normalizedSet(filter.Accounts, "filter account")
	if err != nil {
		return page, err
	}
	opcodes := make(map[uint32]bool, len(filter.Opcodes))
	for _, op := range filter.Opcodes {
		opcodes[op] = true
	}
	keys := []strict.TransactionKey{}
	selected := []TransactionCandidate{}
	for _, c := range d.candidates {
		if !accounts[c.Account] || (len(opcodes) > 0 && (c.Opcode == nil || !opcodes[*c.Opcode])) {
			continue
		}
		keys = append(keys, keyAt(c.Position))
		selected = append(selected, c)
	}
	txs, err := s.loadTransactions(ctx, keys)
	if err != nil {
		return sourceFailure(page, err)
	}
	var candidates []Candidate
	for _, c := range selected {
		t := txs[keyAt(c.Position).Hash]
		event := &TransactionEvent{ID: "tx:" + string(s.network) + ":" + string(t.Hash), Type: "transaction", MCSeqno: t.McSeqno, MatchedAddresses: []models.AccountAddress{t.Account}, Transaction: t}
		candidates = append(candidates, Candidate{Position: c.Position, Disposition: Ready, Transaction: t, Event: event})
	}
	return s.finishPage(ctx, d, candidates)
}
