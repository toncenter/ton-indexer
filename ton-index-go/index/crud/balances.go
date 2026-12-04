package crud

import (
	"context"
	"encoding/base64"
	"errors"
	"math/big"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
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

type ShortMessage struct {
	Hash        *models.HashType
	BodyHash    *models.HashType
	Source      *models.AccountAddress
	Destination *models.AccountAddress
	Opcode      *models.OpcodeType
	Value       *int64
	Direction   *string
	FwdFee      *uint64
	IhrFee      *uint64
	Bounced     *bool
	Body        *models.BytesType
	Transaction *ShortTransaction
}

type ShortTransaction struct {
	Hash                   models.HashType
	Account                models.AccountAddress
	TotalFees              *int64
	Credit                 *int64
	CreditDueFeesCollected *int64
	Aborted                *bool
	Lt                     int64

	OutMsgs []*ShortMessage
	InMsg   *ShortMessage
}

type BalanceChanges struct {
	Value   map[models.AccountAddress]int64
	Fees    map[models.AccountAddress]int64
	Jettons map[models.AccountAddress]map[models.AccountAddress]*big.Int
}

func newBalanceChanges() *BalanceChanges {
	return &BalanceChanges{
		Value:   make(map[models.AccountAddress]int64),
		Fees:    make(map[models.AccountAddress]int64),
		Jettons: make(map[models.AccountAddress]map[models.AccountAddress]*big.Int),
	}
}

func (v *BalanceChanges) addValue(addr models.AccountAddress, value int64) {
	v.Value[addr] += value
}

func (v *BalanceChanges) addFees(addr models.AccountAddress, value int64) {
	v.Fees[addr] += value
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

func (v *BalanceChanges) getSummarizedBalanceChanges() map[models.AccountAddress]int64 {
	balances := make(map[models.AccountAddress]int64, len(v.Value)+len(v.Fees))
	for addr, value := range v.Value {
		balances[addr] = value
	}
	for addr, value := range v.Fees {
		balances[addr] -= value
	}
	return balances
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
	slice, err := c.BeginParse()
	if err != nil {
		return 0, nil, false
	}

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
	if tx.Credit != nil {
		bc.addValue(tx.Account, *tx.Credit)
	}
	if tx.CreditDueFeesCollected != nil {
		bc.addValue(tx.Account, *tx.CreditDueFeesCollected)
	}
}

// Subtracts an outbound internal message's value, ihr_fee (delivered into
// receiver credit when IHR is disabled), and fwd_fee from its sender.
func applyOutboundDebit(bc *BalanceChanges, sender models.AccountAddress, msg *ShortMessage) {
	if msg.Value != nil {
		bc.addValue(sender, -*msg.Value)
	}
	if msg.IhrFee != nil {
		bc.addValue(sender, -int64(*msg.IhrFee))
	}
	if msg.FwdFee != nil {
		bc.addFees(sender, int64(*msg.FwdFee))
	}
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
			if tx.TotalFees != nil {
				bc.addFees(tx.Account, *tx.TotalFees)
			}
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
		if tx.TotalFees != nil {
			bc.addFees(tx.Account, *tx.TotalFees)
		}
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

func CalculateBalanceChanges(
	traceId models.HashType,
	bounds traceBounds,
	actionTxHashes []models.HashType,
	conn *pgxpool.Conn,
	store *KvrocksStore,
	settings models.RequestSettings,
) (*BalanceChanges, error) {
	txs, err := fetchTrace(traceId, bounds, conn, store, settings)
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

	wallets, err := checkJettonWallets(candidates, conn, store, settings)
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
		`SELECT mc_seqno_start, mc_seqno_end FROM traces WHERE trace_id = $1 ORDER BY mc_seqno_end DESC LIMIT 1`,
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
	conn *pgxpool.Conn,
	store *KvrocksStore,
	settings models.RequestSettings,
) (map[models.AccountAddress]walletInfo, error) {
	res := make(map[models.AccountAddress]walletInfo, len(candidates))
	if len(candidates) == 0 {
		return res, nil
	}

	if store != nil {
		ctx, cancel := requestContext(settings)
		defer cancel()
		wallets, err := store.GetJettonWallets(ctx, candidates)
		if err != nil {
			return nil, err
		}
		for _, wallet := range wallets {
			res[wallet.Address] = walletInfo{
				address:      wallet.Address,
				owner:        wallet.Owner,
				jettonMaster: wallet.Jetton,
			}
		}
		return res, nil
	}

	const query = `
		SELECT address, owner, jetton
		FROM jetton_wallets
		WHERE address = ANY($1) AND NOT destroyed`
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
	store *KvrocksStore,
	settings models.RequestSettings,
) (map[models.HashType]*ShortTransaction, error) {
	var query string
	args := []any{traceId}
	hasBounds := bounds.mcSeqnoStart != nil && *bounds.mcSeqnoStart > 0 && *bounds.mcSeqnoStart <= bounds.mcSeqnoEnd

	msgJoin := `LEFT JOIN messages M ON M.tx_hash = Tx.hash AND M.tx_lt = Tx.lt AND M.mc_seqno = Tx.mc_block_seqno`
	if hasBounds {
		msgJoin += ` AND M.mc_seqno BETWEEN $2 AND $3`
	}

	if store != nil {
		query = `
		SELECT Tx.hash, Tx.account, Tx.lt, Tx.total_fees, Tx.credit, Tx.credit_due_fees_collected, Tx.aborted,
		M.msg_hash, M.source, M.destination, M.opcode, M.value, M.direction, M.fwd_fee, M.ihr_fee, M.bounced, M.body_hash
		FROM transactions Tx
		` + msgJoin + `
		WHERE Tx.trace_id = $1`
	} else {
		query = `
		SELECT Tx.hash, Tx.account, Tx.lt, Tx.total_fees, Tx.credit, Tx.credit_due_fees_collected, Tx.aborted,
		M.msg_hash, M.source, M.destination, M.opcode, M.value, M.direction, M.fwd_fee, M.ihr_fee, M.bounced, MC.body
		FROM transactions Tx
		` + msgJoin + `
		LEFT JOIN message_contents MC ON M.body_hash = MC.hash
		WHERE Tx.trace_id = $1`
	}
	if hasBounds {
		query += ` AND Tx.mc_block_seqno BETWEEN $2 AND $3`
		args = append(args, *bounds.mcSeqnoStart, bounds.mcSeqnoEnd)
	}

	ctx, cancel := requestContext(settings)
	defer cancel()
	rows, err := conn.Query(ctx, query, args...)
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
		if store != nil {
			if err := rows.Scan(&t.Hash, &t.Account, &t.Lt, &t.TotalFees, &t.Credit, &t.CreditDueFeesCollected, &t.Aborted,
				&m.Hash, &m.Source, &m.Destination, &m.Opcode, &m.Value, &m.Direction, &m.FwdFee, &m.IhrFee, &m.Bounced, &m.BodyHash); err != nil {
				return nil, err
			}
		} else {
			if err := rows.Scan(&t.Hash, &t.Account, &t.Lt, &t.TotalFees, &t.Credit, &t.CreditDueFeesCollected, &t.Aborted,
				&m.Hash, &m.Source, &m.Destination, &m.Opcode, &m.Value, &m.Direction, &m.FwdFee, &m.IhrFee, &m.Bounced, &m.Body); err != nil {
				return nil, err
			}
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

	if store != nil {
		hashes := make([]models.HashType, 0)
		candidateMsgs := make([]*ShortMessage, 0)
		for _, tx := range txs {
			if isJettonCandidateTx(tx) && tx.InMsg.BodyHash != nil {
				hashes = append(hashes, *tx.InMsg.BodyHash)
				candidateMsgs = append(candidateMsgs, tx.InMsg)
			}
		}
		if len(hashes) > 0 {
			bodyCtx, bodyCancel := requestContext(settings)
			defer bodyCancel()
			contents, err := store.GetMessageContents(bodyCtx, hashes)
			if err != nil {
				return nil, err
			}
			for _, msg := range candidateMsgs {
				if content, ok := contents[*msg.BodyHash]; ok {
					msg.Body = content.Body
				}
			}
		}
	}
	return txs, nil
}
