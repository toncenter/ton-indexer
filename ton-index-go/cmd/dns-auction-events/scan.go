package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

const itemTxQuery = `SELECT t.account::text, t.mc_block_seqno, t.hash::text, t.lt, t.now,
       coalesce(t.aborted, true), coalesce(t.compute_success, false),
       m.direction::text, m.source::text, m.destination::text,
       m.value, m.opcode, coalesce(m.bounced, false), m.body_hash::text
FROM transactions t
JOIN messages m
  ON m.tx_hash = t.hash AND m.tx_lt = t.lt AND m.mc_seqno = t.mc_block_seqno
WHERE t.account = ANY($1::tonaddr[])
ORDER BY t.account, t.lt, t.hash, m.direction, m.created_lt NULLS FIRST, m.msg_hash`

// Writes the row layout of the worker's kvrocks_set_indexed_once_script; a row hash that exists
// (a live record) wins.
var writeIfAbsentScript = redis.NewScript(`
local current = redis.call('HGET', KEYS[1], 'source_mc_seqno')
if current then
  return 0
end
redis.call('SET', KEYS[2], ARGV[2])
redis.call('ZADD', KEYS[3], 0, ARGV[3])
local fields = {
  'source_mc_seqno', ARGV[1],
  'first_seen_seqno', ARGV[1],
  'idx_count', '1',
  'idx_rev', '1',
  'idx_key_1', KEYS[3],
  'idx_member_1', ARGV[3],
}
if KEYS[4] and KEYS[4] ~= '' then
  redis.call('ZADD', KEYS[4], 0, ARGV[4])
  fields[6] = '2'
  fields[#fields + 1] = 'idx_key_2'
  fields[#fields + 1] = KEYS[4]
  fields[#fields + 1] = 'idx_member_2'
  fields[#fields + 1] = ARGV[4]
end
redis.call('HSET', KEYS[1], unpack(fields))
return 1
`)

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
	Now            *int32
	Aborted        bool
	ComputeSuccess bool
	Direction      string
	Source         *string
	Destination    *string
	Value          *int64
	Opcode         *int32
	Bounced        bool
	BodyHash       *string
}

func u64Key(v uint64) string {
	s := strconv.FormatUint(v, 10)
	if len(s) >= 20 {
		return s
	}
	return strings.Repeat("0", 20-len(s)) + s
}

func eventRowKey(txHash string) string {
	return keyPrefix + ":dns_auction_events:" + txHash
}

func eventPayloadKey(txHash string) string {
	return eventRowKey(txHash) + ":payload"
}

func itemIndexKey(item string) string {
	return keyPrefix + ":idx:dns_auction_events:nft_item:" + item + ":by_lt"
}

func bidderIndexKey(bidder string) string {
	return keyPrefix + ":idx:dns_auction_events:bidder:" + bidder + ":by_lt"
}

func loadTonItems(ctx context.Context, kv redis.UniversalClient) ([]tonItem, error) {
	seen := make(map[string]struct{})
	var items []tonItem
	for _, col := range tonCollections {
		key := keyPrefix + ":idx:nft_items:collection:" + col.root + ":by_index"
		log.Printf("loading .ton items of collection %s", col.root)
		loaded := 0
		for start := int64(0); ; start += 1000 {
			if start > 0 {
				time.Sleep(kvPause)
			}
			members, err := kv.ZRange(ctx, key, start, start+999).Result()
			if err != nil {
				return nil, fmt.Errorf("zrange %s: %w", key, err)
			}
			for _, member := range members {
				_, item, ok := strings.Cut(member, ":")
				if !ok || item == "" {
					return nil, fmt.Errorf("invalid member in %s: %q", key, member)
				}
				item = strings.ToUpper(item)
				if _, dup := seen[item]; dup {
					continue
				}
				seen[item] = struct{}{}
				items = append(items, tonItem{
					Address:    item,
					Collection: col.root,
					Params:     col.params,
				})
			}
			loaded += len(members)
			if len(members) < 1000 {
				break
			}
			if loaded%100000 == 0 {
				log.Printf("collection %s: %d items loaded", col.root, loaded)
			}
		}
		log.Printf("collection %s: %d items", col.root, loaded)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Address < items[j].Address })
	return items, nil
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

		var valStr string
		if r.Value != nil {
			valStr = strconv.FormatInt(*r.Value, 10)
		} else {
			valStr = "0"
		}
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

func fetchBodies(ctx context.Context, kv redis.UniversalClient, hashes []string) (map[string]string, error) {
	bodies := make(map[string]string, len(hashes))
	if len(hashes) == 0 {
		return bodies, nil
	}

	for start := 0; start < len(hashes); start += kvBatch {
		if start > 0 {
			time.Sleep(kvPause)
		}
		chunk := hashes[start:min(start+kvBatch, len(hashes))]
		keys := make([]string, len(chunk))
		for i, h := range chunk {
			keys[i] = keyPrefix + ":message_contents:" + h + ":payload"
		}
		vals, err := kv.MGet(ctx, keys...).Result()
		if err != nil {
			return nil, fmt.Errorf("mget message_contents: %w", err)
		}
		for i, v := range vals {
			s, ok := v.(string)
			if !ok || s == "" {
				continue
			}
			var mc struct {
				Body string `json:"body"`
			}
			if err := json.Unmarshal([]byte(s), &mc); err != nil {
				return nil, fmt.Errorf("decode message_contents %s: %w", chunk[i], err)
			}
			if mc.Body != "" {
				bodies[chunk[i]] = mc.Body
			}
		}
	}

	return bodies, nil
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

func writeEventBatch(ctx context.Context, dst redis.UniversalClient, events []models.DNSAuctionEvent) (applied int, skipped int, err error) {
	if dst == nil || len(events) == 0 {
		return applied, skipped, nil
	}

	for start := 0; start < len(events); start += kvBatch {
		chunk := events[start:min(start+kvBatch, len(events))]
		pipe := dst.Pipeline()
		cmds := make([]*redis.Cmd, 0, len(chunk))
		for _, ev := range chunk {
			data, err := json.Marshal(ev)
			if err != nil {
				return applied, skipped, fmt.Errorf("marshal event %s: %w", ev.TxHash, err)
			}
			ltStr := u64Key(ev.TxLt)
			keys := []string{
				eventRowKey(string(ev.TxHash)),
				eventPayloadKey(string(ev.TxHash)),
				itemIndexKey(string(ev.NftItemAddress)),
			}
			args := []interface{}{
				strconv.FormatInt(int64(ev.SourceMcSeqno), 10),
				string(data),
				ltStr + ":" + string(ev.TxHash),
			}
			if ev.Bid != nil {
				keys = append(keys, bidderIndexKey(string(ev.Bid.Bidder)))
				args = append(args, ltStr+":"+string(ev.NftItemAddress)+":"+string(ev.TxHash))
			}
			cmds = append(cmds, writeIfAbsentScript.EvalSha(ctx, pipe, keys, args...))
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return applied, skipped, fmt.Errorf("exec kvrocks write batch: %w", err)
		}
		for _, cmd := range cmds {
			n, err := cmd.Int()
			if err != nil {
				return applied, skipped, fmt.Errorf("read kvrocks write result: %w", err)
			}
			if n == 1 {
				applied++
			} else {
				skipped++
			}
		}
		time.Sleep(kvPause)
	}
	return applied, skipped, nil
}

func run(ctx context.Context, srcKV redis.UniversalClient, dstKV redis.UniversalClient, pgDsn string) error {
	items, err := loadTonItems(ctx, srcKV)
	if err != nil {
		return fmt.Errorf("load .ton items: %w", err)
	}
	log.Printf(".ton items total: %d", len(items))

	conn, err := openPG(ctx, pgDsn)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	if dstKV != nil {
		if err := writeIfAbsentScript.Load(ctx, dstKV).Err(); err != nil {
			return fmt.Errorf("load write script: %w", err)
		}
	}

	var (
		totalEvents  int
		totalApplied int
		totalSkipped int
		failedItems  int
	)

	for start := 0; start < len(items); start += kvBatch {
		end := min(start+kvBatch, len(items))
		batch := items[start:end]

		byItem, err := fetchBatchTransactions(ctx, conn, batch)
		if err != nil {
			return fmt.Errorf("batch %d-%d: %w", start, end, err)
		}
		neededHashes := collectNeededBodyHashes(batch, byItem)
		bodies, err := fetchBodies(ctx, srcKV, neededHashes)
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

		applied, skipped, err := writeEventBatch(ctx, dstKV, batchEvents)
		if err != nil {
			return fmt.Errorf("batch %d-%d write: %w", start, end, err)
		}
		totalEvents += len(batchEvents)
		totalApplied += applied
		totalSkipped += skipped

		if end%1000 == 0 || end == len(items) {
			log.Printf("processed %d/%d items: events=%d applied=%d skipped_existing=%d failed_items=%d",
				end, len(items), totalEvents, totalApplied, totalSkipped, failedItems)
		}
		if end < len(items) {
			time.Sleep(kvPause)
		}
	}

	log.Printf("done: items=%d events=%d applied=%d skipped_existing=%d failed_items=%d written=%v",
		len(items), totalEvents, totalApplied, totalSkipped, failedItems, dstKV != nil)
	return nil
}
