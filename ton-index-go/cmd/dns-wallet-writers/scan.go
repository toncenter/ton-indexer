package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

type writerPayload struct {
	SchemaVersion  int    `json:"schema_version"`
	SourceMcSeqno  int32  `json:"source_mc_seqno"`
	NftItemAddress string `json:"nft_item_address"`
	Writer         string `json:"writer"`
	WriteLt        int64  `json:"write_lt,string"`
	WriteTxHash    string `json:"write_tx_hash"`
	WriteOp        string `json:"write_op"`
}

type snapshot map[string]*writerPayload

func loadItems(ctx context.Context, conn *pgx.Conn, roots []string, seqno int) (snapshot, error) {
	rows, err := conn.Query(ctx, `
        SELECT address::text, source_mc_seqno FROM nft_items
        WHERE NOT destroyed AND collection_address = ANY($1::tonaddr[])`, roots)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := snapshot{}
	for rows.Next() {
		var address string
		var height int
		if err := rows.Scan(&address, &height); err != nil {
			return nil, err
		}
		if height != seqno {
			return nil, fmt.Errorf("DNS item %s is from MC %d, expected snapshot at %d", address, height, seqno)
		}
		items[address] = nil
	}
	return items, rows.Err()
}

// Bound both partition keys. A cold archive can contain blocks above the snapshot.
const scanQuery = `
    SELECT m.mc_seqno, t.hash::text, t.lt, m.source::text, t.account::text, m.opcode, c.body::text
    FROM messages m
    JOIN transactions t ON t.hash=m.tx_hash AND t.lt=m.tx_lt AND t.mc_block_seqno=m.mc_seqno AND t.account=m.destination
    LEFT JOIN message_contents c ON m.opcode=$3 AND c.hash=m.body_hash
    WHERE m.mc_seqno BETWEEN $1 AND $2 AND t.mc_block_seqno BETWEEN $1 AND $2
      AND m.opcode IN ($3,$4) AND m.direction='in' AND m.source IS NOT NULL AND m.bounced IS NOT TRUE
      AND t.descr='ord' AND t.aborted IS FALSE AND t.compute_success IS TRUE`

func scan(ctx context.Context, conn *pgx.Conn, items snapshot, from, seqno int) error {
	const window = 1_000_000
	for start := from; start <= seqno; start += window {
		end := min(start+window-1, seqno)
		var count int
		err := conn.QueryRow(ctx, `
            SELECT count(DISTINCT seqno) FROM blocks
            WHERE workchain=-1 AND seqno=mc_block_seqno AND mc_block_seqno BETWEEN $1 AND $2
              AND seqno BETWEEN $1 AND $2`, start, end).Scan(&count)
		if err != nil {
			return err
		}
		if count == 0 && start == from {
			return fmt.Errorf("incomplete archive at MC %d..%d: no blocks, historical DNS writers are unknown", start, end)
		}
		if count != end-start+1 {
			return fmt.Errorf("incomplete archive at MC %d..%d: found %d blocks", start, end, count)
		}
		rows, err := conn.Query(ctx, scanQuery, start, end, opChangeDNSRecord, opEditContent)
		if err != nil {
			return err
		}
		var w writerPayload
		var op int
		var body *string
		tag, err := pgx.ForEachRow(rows, []any{&w.SourceMcSeqno, &w.WriteTxHash, &w.WriteLt, &w.Writer, &w.NftItemAddress, &op, &body}, func() error {
			items.consider(w, op, body)
			return nil
		})
		if err != nil {
			return err
		}
		log.Printf("MC %d..%d: checked %d operations", start, end, tag.RowsAffected())
	}
	return nil
}

func (items snapshot) consider(w writerPayload, op int, body *string) {
	prev, ok := items[w.NftItemAddress]
	if !ok || prev != nil && prev.WriteLt >= w.WriteLt {
		return
	}
	wc, id, _ := strings.Cut(w.Writer, ":")
	if _, err := strconv.ParseInt(wc, 10, 32); err != nil || len(id) != 64 {
		return
	}
	if _, err := hex.DecodeString(id); err != nil {
		return
	}
	w.SchemaVersion = 1
	switch op {
	case opEditContent:
		w.WriteOp = "edit_content"
	case opChangeDNSRecord:
		// A missing or undecodable body might change wallet. Keep this LT as
		// unresolved until a later confirmed write supersedes it.
		if body != nil {
			wallet, err := changesWalletKey(*body)
			if err == nil {
				if !wallet {
					return
				}
				w.WriteOp = "change_dns_record"
			}
		}
	default:
		return
	}
	items[w.NftItemAddress] = &w
}

func resolve(items snapshot) ([]writerPayload, error) {
	var result []writerPayload
	for _, w := range items {
		if w == nil {
			continue
		}
		if w.WriteOp == "" {
			return nil, fmt.Errorf("missing or invalid change_dns_record body at MC %d, tx %s", w.SourceMcSeqno, w.WriteTxHash)
		}
		result = append(result, *w)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].NftItemAddress < result[j].NftItemAddress })
	return result, nil
}

func writeJSON(path string, writers []writerPayload) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(f)
	for _, w := range writers {
		if err := enc.Encode(w); err != nil {
			f.Close()
			return err
		}
	}
	return f.Close()
}

func writeAll(ctx context.Context, conn *pgx.Conn, writers []writerPayload) (int64, error) {
	var applied int64
	err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		for batch := range slices.Chunk(writers, 1000) {
			data, err := json.Marshal(batch)
			if err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `
                INSERT INTO dns_wallet_writers AS w
                SELECT * FROM jsonb_populate_recordset(NULL::dns_wallet_writers,$1::jsonb)
                ON CONFLICT(nft_item_address) DO UPDATE SET
                    writer=excluded.writer, write_lt=excluded.write_lt, write_tx_hash=excluded.write_tx_hash,
                    write_op=excluded.write_op, source_mc_seqno=excluded.source_mc_seqno
                WHERE (w.source_mc_seqno,w.write_lt) <= (excluded.source_mc_seqno,excluded.write_lt)
                  AND w IS DISTINCT FROM excluded`, string(data))
			if err != nil {
				return err
			}
			applied += tag.RowsAffected()
		}
		return nil
	})
	return applied, err
}
