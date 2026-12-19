package strict

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

// SQLQueryer allows the shared scanners to run inside a caller-owned snapshot.
type SQLQueryer = rowdata.SQLQueryer

var ErrSourceNotReady = errors.New("source not ready")

type TransactionKey struct {
	MCSeqno int32
	LT      int64
	Hash    models.HashType
}

// StrictTransactions loads only the selected transactions. The caller must use
// one read-only REPEATABLE READ transaction for discovery and this loader.
// It neither routes to cold storage nor enriches address books or metadata.
// Message BOCs are returned verbatim without ton-marker decoding. Transaction
// and message rows share an atomic indexer commit; phase fields are not used
// to reconstruct the expected number of messages.
// A nil KV session selects PostgreSQL-only immutable payloads.
func StrictTransactions(ctx context.Context, db SQLQueryer, keys []TransactionKey, kv *StrictKVSession) ([]models.Transaction, error) {
	if len(keys) == 0 {
		return []models.Transaction{}, nil
	}
	if len(keys) > 1000 {
		return nil, errors.New("strict payload page exceeds 1000 rows")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	args := make([]any, 0, len(keys)*3)
	txClauses := make([]string, 0, len(keys))
	msgClauses := make([]string, 0, len(keys))
	maxMC := int32(0)
	for _, key := range keys {
		if key.MCSeqno < 0 || key.LT < 0 {
			return nil, errors.New("invalid transaction key")
		}
		maxMC = max(maxMC, key.MCSeqno)
		i := len(args) + 1
		txClauses = append(txClauses, fmt.Sprintf("(T.mc_block_seqno=$%d and T.lt=$%d and T.hash=$%d::text::tonhash)", i, i+1, i+2))
		msgClauses = append(msgClauses, fmt.Sprintf("(M.mc_seqno=$%d and M.tx_lt=$%d and M.tx_hash=$%d::text::tonhash)", i, i+1, i+2))
		args = append(args, key.MCSeqno, key.LT, string(key.Hash))
	}
	txQuery := "select " + rowdata.TransactionsColumns + " from transactions T where (" + strings.Join(txClauses, " or ") +
		") and T.mc_block_seqno <= " + rowdata.FinalizedMC + " order by T.mc_block_seqno,T.lt,T.hash"
	txs, err := rowdata.ScanTransactions(ctx, db, txQuery, args...)
	if err != nil {
		return nil, err
	}
	if len(txs) != len(keys) {
		return nil, fmt.Errorf("%w: missing transaction", ErrSourceNotReady)
	}
	type messageOwner struct {
		hash models.HashType
		lt   int64
	}
	indices := make(map[messageOwner]int, len(txs))
	for i := range txs {
		t := &txs[i]
		indices[messageOwner{t.Hash, t.Lt}] = i
	}
	messageWhere := strings.Join(msgClauses, " or ")
	query := `SELECT ` + rowdata.MessageColumns + `, NULL, NULL, NULL::tonhash, NULL::text, NULL::tonhash, NULL::text FROM messages M`
	if kv == nil {
		rows, err := db.Query(ctx, "SELECT role = 'hot' FROM ton_db_version WHERE id=1")
		if err != nil {
			return nil, err
		}
		hot, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[bool])
		if err != nil {
			return nil, err
		}
		query = rowdata.TransactionMessages(hot)
	}
	msgs, err := rowdata.QueryMessages(ctx, db, query+" where "+messageWhere+" order by M.tx_lt,M.msg_hash", args...)
	if err != nil {
		return nil, err
	}
	if kv != nil {
		hashes := make([]models.HashType, 0, len(msgs)*2)
		for _, m := range msgs {
			if m.BodyHash != nil {
				hashes = append(hashes, *m.BodyHash)
			}
			if m.InitStateHash != nil {
				hashes = append(hashes, *m.InitStateHash)
			}
		}
		contents, e := kv.messageContents(ctx, hashes)
		if e != nil {
			return nil, e
		}
		for i := range msgs {
			m := &msgs[i]
			if m.BodyHash != nil && contents[*m.BodyHash] != nil {
				c := *contents[*m.BodyHash]
				m.MessageContent = &c
			}
			if m.InitStateHash != nil && contents[*m.InitStateHash] != nil {
				c := *contents[*m.InitStateHash]
				m.InitState = &c
			}
		}
	}
	// Missing immutable bodies are a readiness failure.
	for _, m := range msgs {
		for _, part := range []struct {
			hash    *models.HashType
			content *models.MessageContent
		}{{m.BodyHash, m.MessageContent}, {m.InitStateHash, m.InitState}} {
			if part.hash != nil && (part.content == nil || part.content.Hash == nil || *part.content.Hash != *part.hash || part.content.Body == nil || *part.content.Body == "") {
				return nil, fmt.Errorf("%w: missing message content %s", ErrSourceNotReady, *part.hash)
			}
		}
	}
	for i := range msgs {
		m := &msgs[i]
		// A hash uniquely identifies a transaction; SQL already constrained mc/lt.
		if j, ok := indices[messageOwner{m.TxHash, m.TxLt}]; ok {
			t := &txs[j]
			switch m.Direction {
			case "in":
				if t.InMsg != nil {
					return nil, fmt.Errorf("%w: multiple incoming messages", ErrSourceNotReady)
				}
				t.InMsg = m
			case "out":
				t.OutMsgs = append(t.OutMsgs, m)
			default:
				return nil, fmt.Errorf("%w: invalid message direction", ErrSourceNotReady)
			}
		}
	}
	for i := range txs {
		t := &txs[i]
		// Tick/tock transactions have no incoming message. All ordinary ones do.
		if t.Descr.Type == "ord" && t.InMsg == nil {
			return nil, fmt.Errorf("%w: missing incoming message", ErrSourceNotReady)
		}
		sort.SliceStable(t.OutMsgs, func(a, b int) bool {
			if t.OutMsgs[a].CreatedLt == nil {
				return t.OutMsgs[b].CreatedLt != nil
			}
			if t.OutMsgs[b].CreatedLt == nil {
				return false
			}
			return *t.OutMsgs[a].CreatedLt < *t.OutMsgs[b].CreatedLt
		})
	}
	if kv != nil {
		if err = kv.Check(ctx, maxMC); err != nil {
			return nil, err
		}
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return txs, nil
}
