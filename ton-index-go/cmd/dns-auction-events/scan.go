package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

const itemTxQuery = `SELECT t.account::text, t.mc_block_seqno, t.hash::text, t.lt, t.now,
       coalesce(t.aborted, true), coalesce(t.compute_success, false),
       m.direction::text, m.source::text, m.destination::text,
       coalesce(m.value,0)::text, m.opcode, coalesce(m.bounced, false), m.body_hash::text
FROM transactions t
JOIN messages m
  ON m.tx_hash = t.hash AND m.tx_lt = t.lt AND m.mc_seqno = t.mc_block_seqno
WHERE t.account = ANY($1::tonaddr[])
AND t.mc_block_seqno <= COALESCE((SELECT finalized_mc_seqno FROM _ton_indexer_progress WHERE id=1), 2147483647)
ORDER BY t.account, t.lt, t.hash, m.direction, m.created_lt NULLS FIRST, m.msg_hash`

type tonItem struct {
	Address    string
	Collection string
	Params     networkParams
}

type itemTxRow struct {
	Account        string
	McSeqno        int32
	TxHash         string
	Lt             int64
	Now            *int64
	Aborted        bool
	ComputeSuccess bool
	Direction      string
	Source         *string
	Destination    *string
	Value          string
	Opcode         *int32
	Bounced        bool
	BodyHash       *string
}

func loadTonItems(ctx context.Context, state *pgx.Conn) ([]tonItem, error) {
	rows, err := state.Query(ctx, `SELECT address::text,collection_address::text FROM nft_items
        WHERE collection_address=ANY($1::tonaddr[]) ORDER BY address`, []string{mainnetTonCollection, testnetTonCollection})
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (tonItem, error) {
		var item tonItem
		if err := r.Scan(&item.Address, &item.Collection); err != nil {
			return item, err
		}
		item.Params, _ = paramsForCollection(item.Collection)
		return item, nil
	})
}

func fetchBatchTransactions(ctx context.Context, conn *pgx.Conn, batch []tonItem) (map[string][]replayTx, error) {
	addrs := make([]string, len(batch))
	for i, it := range batch {
		addrs[i] = it.Address
	}
	rows, err := conn.Query(ctx, itemTxQuery, addrs)
	if err != nil {
		return nil, fmt.Errorf("query transactions: %w", err)
	}
	rawRows, err := pgx.CollectRows(rows, pgx.RowToStructByPos[itemTxRow])
	if err != nil {
		return nil, fmt.Errorf("scan transactions: %w", err)
	}

	byItem := make(map[string][]replayTx, len(batch))
	type txKey struct {
		account string
		lt      int64
		hash    string
	}
	var lastKey txKey
	var curTx *replayTx

	for _, r := range rawRows {
		acc := strings.ToUpper(r.Account)
		k := txKey{account: acc, lt: r.Lt, hash: r.TxHash}
		if curTx == nil || k != lastKey {
			var now int64
			if r.Now != nil {
				now = int64(*r.Now)
			}
			byItem[acc] = append(byItem[acc], replayTx{
				McSeqno:        r.McSeqno,
				Hash:           r.TxHash,
				Lt:             uint64(r.Lt),
				Now:            now,
				Aborted:        r.Aborted,
				ComputeSuccess: r.ComputeSuccess,
			})
			txs := byItem[acc]
			curTx = &txs[len(txs)-1]
			lastKey = k
		}

		valStr := r.Value
		var op uint32
		if r.Opcode != nil {
			op = uint32(*r.Opcode)
		}

		if r.Direction == "in" {
			in := &replayInMsg{
				Value:   valStr,
				Opcode:  op,
				Bounced: r.Bounced,
			}
			if r.Source != nil {
				in.Source = strings.ToUpper(*r.Source)
			}
			if r.BodyHash != nil {
				in.BodyHash = *r.BodyHash
			}
			curTx.InMsg = in
		} else if r.Direction == "out" {
			out := replayOutMsg{
				Opcode: op,
				Value:  valStr,
			}
			if r.Destination != nil {
				out.Destination = strings.ToUpper(*r.Destination)
			}
			curTx.OutMsgs = append(curTx.OutMsgs, out)
		}
	}
	return byItem, nil
}

// collectNeededBodyHashes returns the body hashes of the items' deploy messages, which hold the first bidder.
func collectNeededBodyHashes(batch []tonItem, byItem map[string][]replayTx) []string {
	var hashes []string
	for _, it := range batch {
		for _, tx := range byItem[it.Address] {
			if isEffectiveTx(tx) && tx.InMsg.BodyHash != "" && strings.EqualFold(tx.InMsg.Source, it.Collection) {
				hashes = append(hashes, tx.InMsg.BodyHash)
				break
			}
		}
	}
	return hashes
}

func fetchBodies(ctx context.Context, conn *pgx.Conn, hashes []string) (map[string]string, error) {
	bodies := make(map[string]string, len(hashes))
	if len(hashes) == 0 {
		return bodies, nil
	}
	rows, err := conn.Query(ctx, `SELECT hash::text,body::text FROM message_contents WHERE hash=ANY($1::tonhash[])`, hashes)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var hash, body string
		if err := rows.Scan(&hash, &body); err != nil {
			return nil, err
		}
		bodies[hash] = body
	}
	return bodies, rows.Err()
}

func attachBodies(batch []tonItem, byItem map[string][]replayTx, bodies map[string]string) {
	for _, it := range batch {
		txs := byItem[it.Address]
		for i := range txs {
			if txs[i].InMsg != nil && txs[i].InMsg.BodyHash != "" {
				if body, ok := bodies[txs[i].InMsg.BodyHash]; ok {
					txs[i].InMsg.BodyB64 = body
				}
			}
		}
	}
}

func writeEventBatch(ctx context.Context, conn *pgx.Conn, events []models.DNSAuctionEvent) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}
	data, err := json.Marshal(events)
	if err != nil {
		return 0, err
	}
	result, err := conn.Exec(ctx, `INSERT INTO dns_auction_events
        (tx_hash, tx_lt, tx_now, mc_seqno, nft_item_address, claimed, released,
         bidder, bid_amount, opens, auction_end_time, outbid_address, refund_amount)
        SELECT (e->>'tx_hash')::tonhash, (e->>'tx_lt')::bigint, (e->>'utime')::bigint,
               (e->>'source_mc_seqno')::int, (e->>'nft_item_address')::tonaddr,
               e ? 'claim', e ? 'release', (e#>>'{bid,bidder}')::tonaddr,
               (e#>>'{bid,amount}')::numeric, e#>>'{bid,opens}', (e#>>'{bid,auction_end_time}')::bigint,
               (e#>>'{bid,outbid,address}')::tonaddr, (e#>>'{bid,outbid,amount}')::numeric
        FROM jsonb_array_elements($1::jsonb) AS r(e) ON CONFLICT (tx_hash) DO NOTHING`, string(data))
	return int(result.RowsAffected()), err
}

func replay(ctx context.Context, conn, state *pgx.Conn, dryRun bool) error {
	const batchSize = 100
	items, err := loadTonItems(ctx, state)
	if err != nil {
		return fmt.Errorf("load .ton items: %w", err)
	}
	log.Printf(".ton items total: %d", len(items))
	var (
		totalEvents  int
		totalApplied int
		totalSkipped int
		failedItems  int
	)

	for start := 0; start < len(items); start += batchSize {
		end := min(start+batchSize, len(items))
		batch := items[start:end]

		byItem, err := fetchBatchTransactions(ctx, conn, batch)
		if err != nil {
			return fmt.Errorf("batch %d-%d: %w", start, end, err)
		}
		neededHashes := collectNeededBodyHashes(batch, byItem)
		bodies, err := fetchBodies(ctx, conn, neededHashes)
		if err != nil {
			return fmt.Errorf("batch %d-%d bodies: %w", start, end, err)
		}
		attachBodies(batch, byItem, bodies)

		var batchEvents []models.DNSAuctionEvent
		for _, it := range batch {
			evs, err := replayItemTransactions(it.Address, it.Collection, it.Params, byItem[it.Address])
			if err != nil {
				failedItems++
				log.Printf("skip item %s: %v", it.Address, err)
				continue
			}
			batchEvents = append(batchEvents, evs...)
		}

		if !dryRun {
			applied, err := writeEventBatch(ctx, conn, batchEvents)
			if err != nil {
				return fmt.Errorf("batch %d-%d write: %w", start, end, err)
			}
			totalApplied += applied
			totalSkipped += len(batchEvents) - applied
		}
		totalEvents += len(batchEvents)
		if end%1000 == 0 || end == len(items) {
			log.Printf("processed %d/%d items: events=%d applied=%d skipped_existing=%d failed_items=%d",
				end, len(items), totalEvents, totalApplied, totalSkipped, failedItems)
		}
		if end < len(items) {
			time.Sleep(200 * time.Millisecond)
		}
	}

	log.Printf("done: items=%d events=%d applied=%d skipped_existing=%d failed_items=%d written=%v",
		len(items), totalEvents, totalApplied, totalSkipped, failedItems, !dryRun)
	if failedItems != 0 {
		return fmt.Errorf("%d items failed", failedItems)
	}
	return nil
}
