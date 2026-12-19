package strict

import (
	"context"
	"fmt"
	"strings"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

// StrictJettonTransfers uses the v3 scanner with exact source keys, without
// pagination, routing or decoding custom/forward payloads. Call after resolving
// recognition: a missing selected row is a readiness failure.
func StrictJettonTransfers(ctx context.Context, db SQLQueryer, keys []TransactionKey) (map[models.HashType]*models.JettonTransfer, error) {
	out := map[models.HashType]*models.JettonTransfer{}
	if len(keys) == 0 {
		return out, nil
	}
	if len(keys) > 1000 {
		return nil, fmt.Errorf("strict jetton page exceeds 1000 rows")
	}
	args := make([]any, 0, len(keys)*3)
	clauses := make([]string, 0, len(keys))
	for _, k := range keys {
		if k.MCSeqno < 0 || k.LT < 0 {
			return nil, fmt.Errorf("invalid jetton transaction key")
		}
		i := len(args) + 1
		clauses = append(clauses, fmt.Sprintf("(T.mc_seqno=$%d and T.tx_lt=$%d and T.tx_hash=$%d::text::tonhash)", i, i+1, i+2))
		args = append(args, k.MCSeqno, k.LT, string(k.Hash))
	}
	columns := rowdata.JettonTransfersColumns
	rows, err := db.Query(ctx, "select "+columns+" from jetton_transfers T where "+strings.Join(clauses, " or "), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		t, err := parse.ScanJettonTransfer(rows)
		if err != nil {
			return nil, err
		}
		out[t.TransactionHash] = t
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, k := range keys {
		if t := out[k.Hash]; t == nil || t.TransactionLt != k.LT {
			return nil, fmt.Errorf("%w: missing jetton transfer", ErrSourceNotReady)
		}
	}
	return out, nil
}

type JettonOwnership struct {
	Address, Owner, Master models.AccountAddress
}

// StrictJettonOwnership reads current owners from the same snapshot as the state watermark.
func StrictJettonOwnership(ctx context.Context, db SQLQueryer, addresses []models.AccountAddress) (map[models.AccountAddress]JettonOwnership, error) {
	out := map[models.AccountAddress]JettonOwnership{}
	if len(addresses) == 0 {
		return out, nil
	}
	if len(addresses) > 2000 {
		return nil, fmt.Errorf("strict wallet page exceeds 2000 rows")
	}
	ids := make([]string, len(addresses))
	for i, a := range addresses {
		ids[i] = string(a)
	}
	rows, err := db.Query(ctx, `select address,coalesce(owner::text,''),coalesce(jetton::text,'') from jetton_wallets where address=any($1::text[]::tonaddr[]) and not destroyed`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var a, o, m models.AccountAddress
		if err = rows.Scan(&a, &o, &m); err != nil {
			return nil, err
		}
		for _, v := range []*models.AccountAddress{&a, &o, &m} {
			n, err := models.ParseAccountAddress(string(*v))
			if err != nil {
				return nil, fmt.Errorf("%w: incomplete wallet ownership", ErrSourceNotReady)
			}
			*v = *n
		}
		out[a] = JettonOwnership{a, o, m}
	}
	return out, rows.Err()
}
