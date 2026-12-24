package crud

import (
	"context"
	"encoding/base64"
	"errors"
	"math/big"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

const (
	opJettonTransfer           uint32 = 0x0f8a7ea5
	opJettonInternalTransfer   uint32 = 0x178d4519
	opHipoReceiveTokens        uint32 = 0x5445efee
	opJettonBurn               uint32 = 0x595f07bc
	opJettonBurnNotification   uint32 = 0x7bdd97de
	opStonfiV2BurnNotification uint32 = 0x297437cf
	opHipoBurnNotification     uint32 = 0x688b0213
	opBounceLegacy             uint32 = 0xffffffff
	opBounceNew                uint32 = 0xfffffffe
)

var errTraceNotFound = errors.New("trace not found")

// Grams are stored as numeric(38,0). A NULL field must stay distinct from zero.
type grams struct {
	*big.Int
}

func (g *grams) ScanText(src pgtype.Text) error {
	if !src.Valid {
		g.Int = nil
		return nil
	}
	n, ok := new(big.Int).SetString(src.String, 10)
	if !ok {
		return errors.New("invalid integer amount in balance changes")
	}
	g.Int = n
	return nil
}

type ShortMessage struct {
	Hash        *models.HashType
	BodyHash    *models.HashType
	Source      *models.AccountAddress
	Destination *models.AccountAddress
	Opcode      *models.OpcodeType
	Value       grams
	Direction   *string
	FwdFee      grams
	IhrFee      grams
	Bounced     *bool
	Body        *models.BytesType
	Transaction *ShortTransaction
}

type ShortTransaction struct {
	Hash                   models.HashType
	Account                models.AccountAddress
	TotalFees              grams
	Credit                 grams
	CreditDueFeesCollected grams
	Aborted                *bool
	Lt                     int64

	OutMsgs []*ShortMessage
	InMsg   *ShortMessage
}

type amounts map[models.AccountAddress]*big.Int

func (m amounts) at(addr models.AccountAddress) *big.Int {
	if m[addr] == nil {
		m[addr] = new(big.Int)
	}
	return m[addr]
}

func (m amounts) add(addr models.AccountAddress, amount grams) {
	if amount.Int != nil {
		total := m.at(addr)
		total.Add(total, amount.Int)
	}
}

func (m amounts) subtract(addr models.AccountAddress, amount grams) {
	if amount.Int != nil {
		total := m.at(addr)
		total.Sub(total, amount.Int)
	}
}

type BalanceChanges struct {
	Ton     amounts
	Fees    amounts
	Jettons map[models.AccountAddress]map[models.AccountAddress]*big.Int
}

func newBalanceChanges() *BalanceChanges {
	return &BalanceChanges{
		Ton:     make(amounts),
		Fees:    make(amounts),
		Jettons: make(map[models.AccountAddress]map[models.AccountAddress]*big.Int),
	}
}

func (v *BalanceChanges) addFees(addr models.AccountAddress, fee grams) {
	v.Fees.add(addr, fee)
	v.Ton.subtract(addr, fee)
}

func (v *BalanceChanges) addJetton(addr models.AccountAddress, jetton models.AccountAddress, value *big.Int, negate bool) {
	if _, ok := v.Jettons[addr]; !ok {
		v.Jettons[addr] = make(map[models.AccountAddress]*big.Int)
	}
	if _, ok := v.Jettons[addr][jetton]; !ok {
		v.Jettons[addr][jetton] = big.NewInt(0)
	}
	if negate {
		v.Jettons[addr][jetton].Sub(v.Jettons[addr][jetton], value)
	} else {
		v.Jettons[addr][jetton].Add(v.Jettons[addr][jetton], value)
	}
}

func (v *BalanceChanges) pruneZeroJettons() {
	for addr, jettons := range v.Jettons {
		for jetton, bal := range jettons {
			if bal.Sign() == 0 {
				delete(jettons, jetton)
			}
		}
		if len(jettons) == 0 {
			delete(v.Jettons, addr)
		}
	}
}

type walletInfo struct {
	address      models.AccountAddress
	owner        models.AccountAddress
	jettonMaster models.AccountAddress
}

type traceBounds struct {
	mcSeqnoStart *int32
	mcSeqnoEnd   int32
}

func isAborted(tx *ShortTransaction) bool {
	return tx.Aborted != nil && *tx.Aborted
}

func isBounced(msg *ShortMessage) bool {
	return msg.Bounced != nil && *msg.Bounced
}

// Postgres stores opcodes as signed int32 (0xffffffff arrives as -1), so
// comparisons normalize to uint32 first.
func isJettonCandidateTx(tx *ShortTransaction) bool {
	if tx == nil || isAborted(tx) || tx.InMsg == nil || tx.InMsg.Opcode == nil {
		return false
	}
	op := uint32(*tx.InMsg.Opcode)
	if isBounced(tx.InMsg) {
		return op == opBounceLegacy || op == opBounceNew
	}
	switch op {
	case opJettonTransfer, opJettonInternalTransfer, opHipoReceiveTokens, opJettonBurn:
		return true
	default:
		return false
	}
}

// Real TEP-74 transfers emit an internal transfer; proxy-TON wallets emit plain
// TON instead, so checking the outbound opcode skips pTON without an address list.
func hasOutboundInternalTransfer(tx *ShortTransaction) bool {
	for _, outMsg := range tx.OutMsgs {
		if outMsg.Destination == nil || outMsg.Opcode == nil {
			continue
		}
		if uint32(*outMsg.Opcode) == opJettonInternalTransfer {
			return true
		}
	}
	return false
}

// Reads only the TEP-74 prefix (op, query_id, amount) so truncated 256-bit
// bounced bodies and non-standard forward_payload layouts still decode.
func parseJettonAmount(body models.BytesType, bounced bool, op uint32) (uint32, *big.Int, bool) {
	raw, err := base64.StdEncoding.DecodeString(body.String())
	if err != nil {
		return 0, nil, false
	}
	c, err := cell.FromBOC(raw)
	if err != nil {
		return 0, nil, false
	}
	slice := c.BeginParse()

	loadedOp, err := slice.LoadUInt(32)
	if err != nil || uint32(loadedOp) != op {
		return 0, nil, false
	}

	origOp := op
	if bounced {
		if op == opBounceNew {
			slice, err = slice.LoadRef()
			if err != nil {
				return 0, nil, false
			}
		}
		innerOp, err := slice.LoadUInt(32)
		if err != nil {
			return 0, nil, false
		}
		origOp = uint32(innerOp)
	}

	if _, err := slice.LoadUInt(64); err != nil {
		return 0, nil, false
	}
	amount, err := slice.LoadBigCoins()
	if err != nil {
		return 0, nil, false
	}
	return origOp, amount, true
}

func applyJettonChanges(bc *BalanceChanges, tx *ShortTransaction, wallets map[models.AccountAddress]walletInfo) {
	if !isJettonCandidateTx(tx) || tx.InMsg.Body == nil {
		return
	}
	w, ok := wallets[tx.Account]
	if !ok || w.owner == "" || w.jettonMaster == "" {
		return
	}
	op := uint32(*tx.InMsg.Opcode)
	bounced := isBounced(tx.InMsg)
	if !bounced && op == opJettonTransfer && !hasOutboundInternalTransfer(tx) {
		return
	}
	origOp, amount, ok := parseJettonAmount(*tx.InMsg.Body, bounced, op)
	if !ok {
		return
	}
	if !bounced {
		switch op {
		case opJettonTransfer, opJettonBurn:
			bc.addJetton(w.owner, w.jettonMaster, amount, true)
		case opJettonInternalTransfer, opHipoReceiveTokens:
			bc.addJetton(w.owner, w.jettonMaster, amount, false)
		}
		return
	}
	switch origOp {
	case opJettonInternalTransfer, opJettonBurnNotification, opStonfiV2BurnNotification, opHipoBurnNotification:
		bc.addJetton(w.owner, w.jettonMaster, amount, false)
	}
}

// Transactions that collect storage due fees in the credit phase deduct them
// from credit while also including them in total_fees.
func applyTxCredit(bc *BalanceChanges, tx *ShortTransaction) {
	bc.Ton.add(tx.Account, tx.Credit)
	bc.Ton.add(tx.Account, tx.CreditDueFeesCollected)
}

// Subtracts an outbound internal message's value, ihr_fee (delivered into
// receiver credit when IHR is disabled), and fwd_fee from its sender.
func applyOutboundDebit(bc *BalanceChanges, sender models.AccountAddress, msg *ShortMessage) {
	bc.Ton.subtract(sender, msg.Value)
	bc.Ton.subtract(sender, msg.IhrFee)
	bc.addFees(sender, msg.FwdFee)
}

// Computes TON, fee, and jetton balance deltas for either a full trace
// (actionTxHashes empty) or a single action's transaction subset.
func computeBalanceChanges(
	txs map[models.HashType]*ShortTransaction,
	wallets map[models.AccountAddress]walletInfo,
	actionTxHashes []models.HashType,
) (*BalanceChanges, bool) {
	if len(txs) == 0 {
		return nil, false
	}
	bc := newBalanceChanges()

	if len(actionTxHashes) == 0 {
		for _, tx := range txs {
			bc.addFees(tx.Account, tx.TotalFees)
			applyTxCredit(bc, tx)
			for _, outMsg := range tx.OutMsgs {
				if outMsg.Destination == nil {
					continue
				}
				applyOutboundDebit(bc, tx.Account, outMsg)
			}
			applyJettonChanges(bc, tx, wallets)
		}
		bc.pruneZeroJettons()
		return bc, true
	}

	actionSet := make(map[models.HashType]*ShortTransaction, len(actionTxHashes))
	for _, h := range actionTxHashes {
		if tx, ok := txs[h]; ok {
			actionSet[h] = tx
		}
	}
	if len(actionSet) == 0 {
		return nil, false
	}

	outMsgByHash := make(map[models.HashType]*ShortMessage)
	for _, tx := range txs {
		for _, outMsg := range tx.OutMsgs {
			if outMsg.Destination != nil && outMsg.Hash != nil {
				outMsgByHash[*outMsg.Hash] = outMsg
			}
		}
	}

	var entryTx *ShortTransaction
	entryCount := 0
	for _, tx := range actionSet {
		var parentInAction bool
		if tx.InMsg != nil && tx.InMsg.Hash != nil {
			if outMsg := outMsgByHash[*tx.InMsg.Hash]; outMsg != nil {
				_, parentInAction = actionSet[outMsg.Transaction.Hash]
			}
		}
		if !parentInAction {
			entryTx = tx
			entryCount++
		}
	}

	// Skip the initiating transaction only when the action has a single entry node
	// whose parent exists in the trace (not a multi-branch forest or trace root).
	var skipInitTx *ShortTransaction
	if len(actionSet) > 1 && entryCount == 1 && entryTx.InMsg != nil && entryTx.InMsg.Hash != nil && outMsgByHash[*entryTx.InMsg.Hash] != nil {
		skipInitTx = entryTx
	}

	for _, tx := range actionSet {
		if tx == skipInitTx {
			continue
		}
		bc.addFees(tx.Account, tx.TotalFees)
		applyTxCredit(bc, tx)
		applyJettonChanges(bc, tx, wallets)

		if tx.InMsg != nil && tx.InMsg.Source != nil && tx.InMsg.Hash != nil {
			if outMsg := outMsgByHash[*tx.InMsg.Hash]; outMsg != nil {
				applyOutboundDebit(bc, outMsg.Transaction.Account, outMsg)
			}
		}
	}
	bc.pruneZeroJettons()
	return bc, true
}

func (fc *fedConns) calculateBalanceChanges(
	traceId models.HashType,
	bounds traceBounds,
	actionTxHashes []models.HashType,
	conn *pgxpool.Conn,
	settings models.RequestSettings,
) (*BalanceChanges, error) {
	txs, err := fetchTrace(traceId, bounds, conn, fc.hotContents(conn), settings)
	if err != nil {
		return nil, err
	}
	if len(txs) == 0 {
		return nil, errTraceNotFound
	}

	candidateSet := make(map[models.AccountAddress]struct{})
	for _, tx := range txs {
		if isJettonCandidateTx(tx) {
			candidateSet[tx.Account] = struct{}{}
		}
	}
	candidates := make([]models.AccountAddress, 0, len(candidateSet))
	for addr := range candidateSet {
		candidates = append(candidates, addr)
	}

	var state SQLQueryer = conn
	if len(candidates) > 0 && fc.db.StatePool != fc.db.Pool {
		tx, release, err := fc.db.stateSnapshot(settings)
		if err != nil {
			return nil, err
		}
		defer release()
		state = tx
	}
	wallets, err := checkJettonWallets(candidates, state, settings)
	if err != nil {
		return nil, err
	}

	res, ok := computeBalanceChanges(txs, wallets, actionTxHashes)
	if !ok {
		return nil, errTraceNotFound
	}
	return res, nil
}

func fetchTraceBounds(ctx context.Context, conn *pgxpool.Conn, traceId models.HashType) (traceBounds, bool, error) {
	var b traceBounds
	err := conn.QueryRow(
		ctx,
		`SELECT mc_seqno_start, mc_seqno_end FROM traces WHERE trace_id = $1 AND mc_seqno_end <= `+rowdata.FinalizedMC+` ORDER BY mc_seqno_end DESC LIMIT 1`,
		traceId,
	).Scan(&b.mcSeqnoStart, &b.mcSeqnoEnd)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return traceBounds{}, false, nil
		}
		return traceBounds{}, false, err
	}
	return b, true, nil
}

func checkJettonWallets(
	candidates []models.AccountAddress,
	conn SQLQueryer,
	settings models.RequestSettings,
) (map[models.AccountAddress]walletInfo, error) {
	res := make(map[models.AccountAddress]walletInfo, len(candidates))
	if len(candidates) == 0 {
		return res, nil
	}

	const query = `
		SELECT address, owner, jetton
		FROM jetton_wallets
		WHERE address = ANY($1::tonaddr[])`
	ctx, cancel := requestContext(settings)
	defer cancel()
	rows, err := conn.Query(ctx, query, candidates)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var w walletInfo
		if err := rows.Scan(&w.address, &w.owner, &w.jettonMaster); err != nil {
			return nil, err
		}
		res[w.address] = w
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return res, nil
}

func fetchTrace(
	traceId models.HashType,
	bounds traceBounds,
	conn *pgxpool.Conn,
	hot bool,
	settings models.RequestSettings,
) (map[models.HashType]*ShortTransaction, error) {
	query := `SELECT Tx.hash, Tx.account, Tx.lt, Tx.total_fees, Tx.credit, Tx.credit_due_fees_collected, Tx.aborted,
		M.msg_hash, M.source, M.destination, M.opcode, M.value, M.direction, M.fwd_fee, M.ihr_fee, M.bounced, M.body_hash, B.body
		FROM transactions Tx
		LEFT JOIN messages M ON M.tx_hash = Tx.hash AND M.tx_lt = Tx.lt AND M.mc_seqno = Tx.mc_block_seqno
			AND M.mc_seqno BETWEEN $2 AND $3` + rowdata.BodyJoin(hot) + `
		WHERE Tx.trace_id = $1 AND Tx.mc_block_seqno BETWEEN $2 AND $3`
	start := int32(0)
	if bounds.mcSeqnoStart != nil && *bounds.mcSeqnoStart > 0 && *bounds.mcSeqnoStart <= bounds.mcSeqnoEnd {
		start = int32(*bounds.mcSeqnoStart)
	}
	ctx, cancel := requestContext(settings)
	defer cancel()
	rows, err := conn.Query(ctx, query, traceId, start, bounds.mcSeqnoEnd)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	txs := make(map[models.HashType]*ShortTransaction)
	for rows.Next() {
		var (
			t = ShortTransaction{}
			m = ShortMessage{}
		)
		if err := rows.Scan(&t.Hash, &t.Account, &t.Lt, &t.TotalFees, &t.Credit, &t.CreditDueFeesCollected, &t.Aborted,
			&m.Hash, &m.Source, &m.Destination, &m.Opcode, &m.Value, &m.Direction, &m.FwdFee, &m.IhrFee, &m.Bounced, &m.BodyHash, &m.Body); err != nil {
			return nil, err
		}
		if m.BodyHash != nil && *m.BodyHash == parse.EmptyCellHash {
			m.Body = new(parse.EmptyCellBOC)
		}
		tx, ok := txs[t.Hash]
		if !ok {
			tx = &t
			txs[t.Hash] = tx
		}
		if m.Hash != nil && m.Direction != nil {
			msg := &m
			msg.Transaction = tx
			if *m.Direction == "out" {
				tx.OutMsgs = append(tx.OutMsgs, msg)
			} else {
				tx.InMsg = msg
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return txs, nil
}
