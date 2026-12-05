package strict

import (
	"context"
	"errors"
	"fmt"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
	"sort"
	"strings"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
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
	clauses := make([]string, 0, len(keys))
	maxMC := int32(0)
	for _, key := range keys {
		if key.MCSeqno < 0 || key.LT < 0 {
			return nil, errors.New("invalid transaction key")
		}
		maxMC = max(maxMC, key.MCSeqno)
		i := len(args) + 1
		clauses = append(clauses, fmt.Sprintf("(T.mc_block_seqno=$%d and T.lt=$%d and T.hash=$%d::text::tonhash)", i, i+1, i+2))
		args = append(args, key.MCSeqno, key.LT, string(key.Hash))
	}
	where := strings.Join(clauses, " or ")
	txs, err := rowdata.ScanTransactions(ctx, db, "select "+rowdata.TransactionsColumns+" from transactions T where "+where+" order by T.mc_block_seqno,T.lt,T.hash", args...)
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
	stateHashes := make([]models.HashType, 0, len(txs)*2)
	stateIDs := make([]string, 0, len(txs)*2)
	for i := range txs {
		t := &txs[i]
		indices[messageOwner{t.Hash, t.Lt}] = i
		stateHashes = append(stateHashes, t.AccountStateHashBefore, t.AccountStateHashAfter)
		stateIDs = append(stateIDs, string(t.AccountStateHashBefore), string(t.AccountStateHashAfter))
	}
	states := map[models.HashType]*models.AccountState{}
	if kv == nil {
		rows, e := rowdata.QueryAccountStates(ctx, db, `select S.hash,S.account,S.balance,S.balance_extra_currencies,S.account_status,S.frozen_hash,S.data_hash,S.code_hash from account_states S where S.hash=any($1::text[]::tonhash[])`, stateIDs)
		if e != nil {
			return nil, e
		}
		for i := range rows {
			states[rows[i].Hash] = &rows[i]
		}
	} else {
		states, err = kv.accountStates(ctx, stateHashes)
		if err != nil {
			return nil, err
		}
	}
	for i := range txs {
		t := &txs[i]
		if s := states[t.AccountStateHashBefore]; s != nil {
			t.AccountStateBefore = s
		}
		if s := states[t.AccountStateHashAfter]; s != nil {
			t.AccountStateAfter = s
		}
	}
	messageWhere := strings.ReplaceAll(strings.ReplaceAll(strings.ReplaceAll(where, "T.mc_block_seqno", "M.mc_seqno"), "T.lt", "M.tx_lt"), "T.hash", "M.tx_hash")
	query := `select M.tx_hash,M.tx_lt,M.msg_hash,M.direction,M.trace_id,M.source,M.destination,M.value,
	M.value_extra_currencies,M.fwd_fee,M.ihr_fee,M.extra_flags,M.created_lt,M.created_at,M.opcode,M.ihr_disabled,M.bounce,
	M.bounced,M.import_fee,M.body_hash,M.init_state_hash,M.msg_hash_norm,NULL,NULL,`
	if kv == nil {
		query += `B.hash,B.body,I.hash,I.body from messages M
		left join message_contents B on M.body_hash=B.hash left join message_contents I on M.init_state_hash=I.hash`
	} else {
		query += `NULL::tonhash,NULL::text,NULL::tonhash,NULL::text from messages M`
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
