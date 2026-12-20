package crud

import (
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

const actionColumns = `A.trace_id, A.action_id, A.start_lt, A.end_lt, A.start_utime, A.end_utime,
		A.trace_end_lt, A.trace_end_utime, A.trace_mc_seqno_end, A.source, A.source_secondary,
		A.destination, A.destination_secondary, A.asset, A.asset_secondary, A.asset2, A.asset2_secondary, A.opcode, A.tx_hashes,
		A.type, A.payload, A.value, A.amount, A.success, 2 as finality,
		A.trace_external_hash, A.trace_external_hash_norm, A.value_extra_currencies,
		A.ancestor_type, ARRAY[]::text[]`

func queryActionsAccountsImpl(actions []models.Action, idxs []int, conn *pgxpool.Conn, settings models.RequestSettings) error {
	args := make([]any, 0, len(idxs)*3)
	placeholders := make([]string, len(idxs))
	byKey := make(map[actionKey]*models.Action, len(idxs))
	for j, i := range idxs {
		a := &actions[i]
		byKey[actionKey{*a.TraceId, a.ActionId, a.TraceMcSeqnoEnd}] = a
		n := len(args) + 1
		placeholders[j] = fmt.Sprintf("($%d,$%d,$%d)", n, n+1, n+2)
		args = append(args, a.TraceId, a.ActionId, a.TraceMcSeqnoEnd)
	}
	query := `SELECT trace_id, action_id, trace_mc_seqno_end, account
		FROM action_accounts WHERE trace_mc_seqno_end <= ` + rowdata.FinalizedMC +
		` AND (trace_id, action_id, trace_mc_seqno_end) IN (` + strings.Join(placeholders, ",") + ")"
	ctx, cancel := requestContext(settings)
	defer cancel()
	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key actionKey
		var account models.AccountAddress
		if err := rows.Scan(&key.traceId, &key.actionId, &key.seqnoEnd, &account); err != nil {
			return err
		}
		a := byKey[key]
		a.Accounts = append(a.Accounts, account)
	}
	return rows.Err()
}

type actionRow struct {
	*models.RawAction
	unreadable bool
}

func queryRawActionsImpl(query string, conn *pgxpool.Conn, settings models.RequestSettings, args ...any) ([]actionRow, error) {
	if settings.DebugRequest {
		log.Println("Debug query:", query, "Args:", args)
	}
	ctx, cancel := requestContext(settings)
	defer cancel()
	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var actions []actionRow
	for rows.Next() {
		action, err := parse.ScanRawAction(rows)
		if err != nil && !errors.Is(err, parse.ErrPayloadDecode) {
			return nil, err
		}
		if err != nil {
			log.Printf("failed to scan raw action: %v", err)
		}
		actions = append(actions, actionRow{RawAction: action, unreadable: err != nil})
	}
	return actions, rows.Err()
}

// Multiple actions may refer to the same transaction.
func attachActionTransactions(fc *fedConns, conn *pgxpool.Conn, actions []models.Action, idxs []int,
	settings models.RequestSettings, msgs *messageBatch) (bool, error) {
	byHash := make(map[models.HashType]*models.Transaction)
	for _, i := range idxs {
		for _, hash := range actions[i].TxHashes {
			byHash[hash] = nil
		}
	}
	if len(byHash) == 0 {
		return false, nil
	}
	hashes := make([]models.HashType, 0, len(byHash))
	for hash := range byHash {
		hashes = append(hashes, hash)
	}
	txs, err := fc.transactions(conn, settings, visibleTransactions+" and "+filterByArray("T.hash", hashes))
	if err != nil {
		return false, err
	}
	for i := range txs {
		byHash[txs[i].Hash] = &txs[i]
		msgs.addTransaction(&txs[i])
	}
	missing := false
	for _, i := range idxs {
		a := &actions[i]
		for _, hash := range a.TxHashes {
			tx := byHash[hash]
			if tx == nil {
				missing = true
				continue
			}
			a.Transactions = append(a.Transactions, tx)
		}
	}
	return missing, nil
}

// QueryActions keeps the non-cursor interface on the same history reader.
func (db *DbClient) QueryActions(req models.ActionRequest, settings models.RequestSettings) ([]models.Action, models.AddressBook, models.Metadata, error) {
	actions, book, metadata, _, err := db.QueryActionsV2(req, settings)
	return actions, book, metadata, err
}
