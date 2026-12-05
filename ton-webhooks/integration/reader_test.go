//go:build integration

package integration

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/strict"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/database"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/xssnick/tonutils-go/tvm/cell"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

var fixtureAccount = models.AccountAddress("0:" + strings.Repeat("00", 32))

type readerFixture struct {
	admin *pgx.Conn
	pool  *pgxpool.Pool
	ctx   context.Context
	kv    *redis.Client // optional fixture payload store; nil uses PostgreSQL
}

func newReaderFixture(t *testing.T) *readerFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	dsn := "postgres://postgres:fixture-source@" + testAddress("SOURCE", "18433") + "/source?sslmode=disable"
	server, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("webhooks_reader_%d", time.Now().UnixNano())
	if _, err = server.Exec(ctx, "create database "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = server.Exec(context.Background(), "drop database "+pgx.Identifier{name}.Sanitize()+" with (force)")
		_ = server.Close(context.Background())
	})
	admin, err := pgx.Connect(ctx, strings.Replace(dsn, "/source?", "/"+name+"?", 1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	schema, err := os.ReadFile("source.sql")
	if err != nil {
		t.Fatal(err)
	}
	sql := strings.Split(string(schema), "-- Dedicated RO")[0] + "\nGRANT SELECT ON ALL TABLES IN SCHEMA public TO webhook_reader;"
	if _, err = admin.Exec(ctx, sql); err != nil {
		t.Fatal(err)
	}
	pool, err := database.OpenSource(ctx, strings.Replace(sourceDSN(), "/source?", "/"+name+"?", 1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return &readerFixture{admin: admin, pool: pool, ctx: ctx}
}

func (f *readerFixture) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := f.admin.Exec(f.ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
}

// kvPool returns nil for PostgreSQL-only payloads.
func kvPool(t *testing.T, url string) *strict.StrictKVPool {
	t.Helper()
	if url == "" {
		return nil
	}
	p, err := strict.NewStrictKVPool(url, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func (f *readerFixture) session(t *testing.T, kvURL string, rows int) source.Session {
	t.Helper()
	r := &source.TransactionsReader{Pool: f.pool, Network: domain.Mainnet, KVPool: kvPool(t, kvURL)}
	s, err := r.Open(f.ctx, domain.Mainnet, domain.Transactions, source.Limits{MaxRows: rows, MaxDuration: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

func complete(mc int32) domain.Cursor {
	return domain.Cursor{Network: domain.Mainnet, EventType: domain.Transactions, MCSeqno: mc, BlockComplete: true}
}

func readPage(t *testing.T, s source.Session, c domain.Cursor, filter source.TransactionFilter) source.Page {
	t.Helper()
	p, err := s.Read(context.Background(), c, filter)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReaderPaginationAndFiltering(t *testing.T) {
	f := newReaderFixture(t)
	filter := source.TransactionFilter{Accounts: []models.AccountAddress{fixtureAccount, fixtureAccount}}
	c := complete(99)
	seen := map[string]bool{}
	var pages int
	for c.MCSeqno < 103 || !c.BlockComplete {
		s := f.session(t, "", 2)
		p := readPage(t, s, c, filter)
		_ = s.Close(f.ctx)
		if p.Status != source.Ready {
			t.Fatal(p.Status, p.Reason)
		}
		cmp, err := domain.Compare(c, p.ScannedThrough)
		if err != nil || cmp >= 0 {
			t.Fatal("cursor failed to advance", c, p, err)
		}
		if pages == 0 && (p.ScannedThrough.BlockComplete || p.ScannedThrough.LT != 1000) {
			t.Fatal("premature end of block", p)
		}
		if p.ScannedThrough.MCSeqno == 102 && len(p.Candidates) != 0 {
			t.Fatal("empty block has events")
		}
		for _, v := range p.Candidates {
			if seen[v.Event.ID] {
				t.Fatal("duplicate event", v.Event.ID)
			}
			seen[v.Event.ID] = true
			if v.Event.ID != "tx:mainnet:"+string(v.Transaction.Hash) || len(v.Event.MatchedAddresses) != 1 || v.Event.MatchedAddresses[0] != fixtureAccount {
				t.Fatal("unstable identity/match", v.Event)
			}
			if v.Transaction.AccountStateBefore.Account != nil {
				t.Fatal("expected hash-only state")
			}
		}
		pages++
		c = p.ScannedThrough
	}
	if len(seen) != 7 || pages != 6 {
		t.Fatalf("events/pages: %d/%d", len(seen), pages)
	}
	s := f.session(t, "", 2)
	for _, empty := range []source.TransactionFilter{{}, {Accounts: filter.Accounts, Opcodes: []uint32{0xffffffff}}} {
		p := readPage(t, s, complete(99), empty)
		if p.Status != source.Ready || len(p.Candidates) != 0 || p.ScannedThrough.BlockComplete || p.ScannedThrough.LT != 1000 {
			t.Fatal("filtered page lost scanned-through position", p)
		}
	}
	wrong := complete(99)
	wrong.Network = domain.Testnet
	if _, err := s.Discover(f.ctx, wrong); !errors.Is(err, domain.ErrCursorScope) {
		t.Fatal("accepted wrong network", err)
	}
}

func TestReaderBoundsWithoutPublishedSplit(t *testing.T) {
	f := newReaderFixture(t)
	f.exec(t, `delete from _ton_hot_cold_split;
		update _ton_indexer_progress set finalized_mc_seqno=101;
		insert into blocks(workchain,shard,seqno,mc_block_seqno) values (0,-9223372036854775808,5,98)`)

	s := f.session(t, "", 10)
	if b := s.Bounds(); b.MinAvailableMCSeqno != 100 || b.HeadMCSeqno != 101 {
		t.Fatalf("bounds without a published split: %+v", b)
	}
	f.exec(t, "insert into _ton_hot_cold_split(id,seqno) values (1,101)")
	page := readPage(t, s, complete(99), source.TransactionFilter{Accounts: []models.AccountAddress{fixtureAccount}})
	if page.Status != source.Ready || len(page.Candidates) != 5 || page.ScannedThrough != complete(100) {
		t.Fatalf("first retained block: %+v", page)
	}
	_ = s.Close(f.ctx)
	next := f.session(t, "", 10)
	if b := next.Bounds(); b.MinAvailableMCSeqno != 101 {
		t.Fatalf("published split must take precedence over retained blocks: %+v", b)
	}
	_ = next.Close(f.ctx)

	f.exec(t, "delete from _ton_hot_cold_split; update _ton_indexer_progress set finalized_mc_seqno=99")
	r := &source.TransactionsReader{Pool: f.pool, Network: domain.Mainnet}
	session, err := r.Open(f.ctx, domain.Mainnet, domain.Transactions, source.Limits{MaxRows: 10, MaxDuration: 5 * time.Second})
	if err == nil {
		_ = session.Close(f.ctx)
	}
	if !errors.Is(err, strict.ErrSourceNotReady) {
		t.Fatalf("expected source not ready with no retained finalized masterchain block, got %v", err)
	}
}

func TestReaderSnapshotBoundsAndCancellation(t *testing.T) {
	f := newReaderFixture(t)
	filter := source.TransactionFilter{Accounts: []models.AccountAddress{fixtureAccount}}
	s := f.session(t, "", 10)
	// Bounds already establish the snapshot. Later writes cannot enter it.
	f.exec(t, "delete from transactions where mc_block_seqno=100; update _ton_indexer_progress set finalized_mc_seqno=101; delete from blocks where seqno=100")
	p := readPage(t, s, complete(99), filter)
	if len(p.Candidates) != 5 || s.Bounds().HeadMCSeqno != 103 || s.Bounds().PostgresHeadMCSeqno != 103 || s.Bounds().KvrocksHeadMCSeqno != nil {
		t.Fatal("torn PostgreSQL snapshot", p)
	}
	_ = s.Close(f.ctx)
	next := f.session(t, "", 10)
	if next.Bounds().HeadMCSeqno != 101 {
		t.Fatal("used max(block seqno) instead of finalized progress")
	}
	p = readPage(t, next, complete(103), filter)
	if p.Status != source.NotReady || p.Reason != "head_behind_cursor" || p.ScannedThrough != complete(103) {
		t.Fatal("rewound after rollback", p)
	}
	p = readPage(t, next, complete(99), filter)
	if p.Status != source.NotReady || p.Reason != "missing_mc_block" || p.ScannedThrough != complete(99) {
		t.Fatal("missing block treated as empty", p)
	}
	p = readPage(t, next, complete(98), filter)
	if p.Status != source.DataLoss || p.ScannedThrough != complete(98) {
		t.Fatal("lost hot data not detected", p)
	}
	_ = next.Close(f.ctx)
	r := &source.TransactionsReader{Pool: f.pool, Network: domain.Mainnet}
	short, err := r.Open(f.ctx, domain.Mainnet, domain.Transactions, source.Limits{MaxRows: 2, MaxDuration: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer short.Close(context.Background())
	// Wait on the deadline, not a wall-clock sleep; no long-lived snapshot work.
	ctx, cancel := context.WithTimeout(f.ctx, 100*time.Millisecond)
	defer cancel()
	<-ctx.Done()
	if _, err = short.Discover(f.ctx, complete(99)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("session deadline ignored", err)
	}
	active := f.session(t, "", 10)
	ctx2, cancel2 := context.WithCancel(f.ctx)
	cancel2()
	if _, err = active.Discover(ctx2, complete(100)); err == nil {
		t.Fatal("caller cancellation ignored")
	}
}

func loadJSON(t *testing.T, path string, v any) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(b, v); err != nil {
		t.Fatal(err)
	}
}

// Preserve JSON integers verbatim; converting fixture LTs/amounts through float
// would make the test data subtly different from the captured source rows.
func (f *readerFixture) seedE0(t *testing.T) []models.HashType {
	t.Helper()
	var cases map[string]struct {
		Complete bool                       `json:"message_lists_complete"`
		Row      map[string]json.RawMessage `json:"row"`
	}
	loadJSON(t, "testdata/cases.json", &cases)
	hashes := map[models.HashType]bool{}
	for _, c := range cases {
		if !c.Complete {
			continue
		}
		for _, side := range []string{"sender", "receiver"} {
			raw := c.Row[side]
			if len(raw) == 0 || string(raw) == "null" {
				continue
			}
			f.exec(t, "insert into transactions select * from json_populate_record(null::transactions,$1::json) on conflict do nothing", string(raw))
			var row struct {
				Hash models.HashType `json:"hash"`
				MC   int32           `json:"mc_block_seqno"`
			}
			if err := json.Unmarshal(raw, &row); err != nil {
				t.Fatal(err)
			}
			hashes[row.Hash] = true
			f.exec(t, "insert into blocks(workchain,shard,seqno,mc_block_seqno) values(-1,-9223372036854775808,$1,$1) on conflict do nothing", row.MC)
			var msgs []json.RawMessage
			if err := json.Unmarshal(c.Row[side+"_messages"], &msgs); err != nil {
				t.Fatal(err)
			}
			for _, m := range msgs {
				f.exec(t, "insert into messages select * from json_populate_record(null::messages,$1::json) on conflict do nothing", string(m))
			}
		}
	}
	f.seedPGPayloads(t)
	f.exec(t, "update _ton_indexer_progress set finalized_mc_seqno=(select max(mc_block_seqno) from transactions)")
	result := make([]models.HashType, 0, len(hashes))
	for h := range hashes {
		result = append(result, h)
	}
	slices.Sort(result)
	return result
}

// Preserve numeric fixture fields while patching only the named columns.
func jsonWith(t *testing.T, raw json.RawMessage, changes map[string]any) json.RawMessage {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	for key, value := range changes {
		fields[key] = fixtureJSON(t, value)
	}
	return fixtureJSON(t, fields)
}

func fixtureJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func payloadKey(table, id string) string { return "ton-index:v1:" + table + ":" + id + ":payload" }

func (f *readerFixture) putPayload(t *testing.T, table, id string, raw json.RawMessage) {
	t.Helper()
	if string(raw) == "null" {
		return
	}
	if f.kv != nil {
		if err := f.kv.Set(f.ctx, payloadKey(table, id), string(raw), 0).Err(); err != nil {
			t.Fatal(err)
		}
		return
	}
	columns, selectColumns := "", "*"
	if table == "jetton_wallets" {
		// The fixture capture has no sequence-generated PostgreSQL id.
		selectColumns = "address,balance,owner,jetton,last_transaction_lt,code_hash,data_hash,mintless_is_claimed,mintless_amount,mintless_start_from,mintless_expire_at,destroyed"
		columns = "(" + selectColumns + ")"
	}
	f.exec(t, "insert into "+table+columns+" select "+selectColumns+" from json_populate_record(null::"+table+",$1::json) on conflict do nothing", string(raw))
}

func (f *readerFixture) deletePayload(t *testing.T, table, id string) {
	t.Helper()
	if f.kv != nil {
		if err := f.kv.Del(f.ctx, payloadKey(table, id)).Err(); err != nil {
			t.Fatal(err)
		}
		return
	}
	column, cast := "hash", "tonhash"
	if table == "jetton_wallets" {
		column, cast = "address", "tonaddr"
	}
	f.exec(t, "delete from "+table+" where "+column+"=$1::text::"+cast, id)
}

func (f *readerFixture) seedPGPayloads(t *testing.T) {
	t.Helper()
	var payloads map[string]json.RawMessage
	loadJSON(t, "testdata/payloads.json", &payloads)
	for key, raw := range payloads {
		for _, table := range []string{"account_states", "message_contents"} {
			if strings.HasPrefix(key, "ton-index:v1:"+table+":") {
				f.putPayload(t, table, "", raw)
			}
		}
	}
}

func kvClient(t *testing.T, name, port string) *redis.Client {
	t.Helper()
	kv := redis.NewClient(&redis.Options{Addr: testAddress(name, port)})
	t.Cleanup(func() { _ = kv.Close() })
	return kv
}
func seedKV(t *testing.T, kv *redis.Client, head int32) {
	t.Helper()
	ctx := context.Background()
	if err := kv.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	var payloads map[string]json.RawMessage
	loadJSON(t, "testdata/payloads.json", &payloads)
	for key, raw := range payloads {
		if string(raw) != "null" {
			if err := kv.Set(ctx, key, string(raw), 0).Err(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := kv.Set(ctx, strict.FinalizedWatermarkKey, head, 0).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestReaderMissingPayloadAndOpcode(t *testing.T) {
	f := newReaderFixture(t)
	f.seedE0(t)
	var mc int32
	var account models.AccountAddress
	var hash, body, init string
	var signed int32
	err := f.admin.QueryRow(f.ctx, `select t.mc_block_seqno,t.account::text,t.hash::text,m.body_hash::text,coalesce(m.init_state_hash::text,''),m.opcode
	from transactions t join messages m on m.tx_hash=t.hash and m.tx_lt=t.lt and m.mc_seqno=t.mc_block_seqno
	where m.direction='in' and m.opcode is not null and m.body_hash is not null order by m.init_state_hash nulls last limit 1`).Scan(&mc, &account, &hash, &body, &init, &signed)
	if err != nil {
		t.Fatal(err)
	}
	filter := source.TransactionFilter{Accounts: []models.AccountAddress{account}, Opcodes: []uint32{uint32(signed)}}
	start := complete(mc - 1)
	s := f.session(t, "", 100)
	d, err := s.Discover(f.ctx, start)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Candidates()) == 0 {
		t.Fatal("no routing candidates")
	}
	p, err := s.Materialize(f.ctx, d, filter)
	if err != nil || len(p.Candidates) == 0 {
		t.Fatal("opcode filter", p, err)
	}
	_ = s.Close(f.ctx)
	other := f.session(t, "", 100)
	if _, err = other.Materialize(f.ctx, d, filter); err == nil {
		t.Fatal("discovery accepted across snapshots")
	}
	_ = other.Close(f.ctx)
	for _, part := range []string{body, init} {
		if part == "" {
			continue
		}
		var saved string
		if err = f.admin.QueryRow(f.ctx, "select row_to_json(c)::text from message_contents c where hash=$1::text::tonhash", part).Scan(&saved); err != nil {
			t.Fatal(err)
		}
		snapshot := f.session(t, "", 100)
		discovery, err := snapshot.Discover(f.ctx, start)
		if err != nil {
			t.Fatal(err)
		}
		f.exec(t, "delete from message_contents where hash=$1::text::tonhash", part)
		oldPage, err := snapshot.Materialize(f.ctx, discovery, filter)
		_ = snapshot.Close(f.ctx)
		if err != nil || oldPage.Status != source.Ready {
			t.Fatal("payload escaped original snapshot", oldPage, err)
		}
		s = f.session(t, "", 100)
		p = readPage(t, s, start, filter)
		_ = s.Close(f.ctx)
		if p.Status != source.NotReady || p.ScannedThrough != start || len(p.Candidates) != 0 {
			t.Fatal("advanced past missing content", p)
		}
		// No need to load an unrelated subscription's missing bodies.
		s = f.session(t, "", 100)
		p = readPage(t, s, start, source.TransactionFilter{})
		_ = s.Close(f.ctx)
		if p.Status != source.Ready || !p.ScannedThrough.BlockComplete {
			t.Fatal("empty subscription loaded heavy data", p)
		}
		f.exec(t, "insert into message_contents select * from json_populate_record(null::message_contents,$1::json)", saved)
	}
	// A short incoming body (NULL opcode) never matches an opcode filter.
	f.exec(t, "update messages set opcode=null where tx_hash=$1::text::tonhash and direction='in'", hash)
	s = f.session(t, "", 100)
	p = readPage(t, s, start, filter)
	_ = s.Close(f.ctx)
	for _, c := range p.Candidates {
		if string(c.Transaction.Hash) == hash {
			t.Fatal("NULL opcode matched filter")
		}
	}
	// Preserve BOCs verbatim, including a truncated bounce payload, under
	// their actual immutable hashes.
	unknown := cell.BeginCell().MustStoreUInt(0xffffffff, 32).EndCell()
	unknownBOC := base64.StdEncoding.EncodeToString(unknown.ToBOC())
	unknownHash := base64.StdEncoding.EncodeToString(unknown.Hash())
	f.exec(t, "insert into message_contents(hash,body) values($1::text::tonhash,$2::text::tonbytes)", unknownHash, unknownBOC)
	f.exec(t, "update messages set body_hash=$1::text::tonhash where tx_hash=$2::text::tonhash and direction='in'", unknownHash, hash)
	// Also exercise signed SQL representation of the bounce opcode.
	f.exec(t, "update messages set opcode=-1 where tx_hash=$1::text::tonhash and direction='in'", hash)
	s = f.session(t, "", 100)
	p = readPage(t, s, start, source.TransactionFilter{Accounts: []models.AccountAddress{account}, Opcodes: []uint32{0xffffffff}})
	_ = s.Close(f.ctx)
	if p.Status != source.Ready || len(p.Candidates) == 0 {
		t.Fatal("unsigned bounce filter", p)
	}
	for _, c := range p.Candidates {
		if string(c.Transaction.Hash) == hash && string(*c.Transaction.InMsg.MessageContent.Body) != unknownBOC {
			t.Fatal("lost original unsupported BOC")
		}
	}
}

func TestReaderPinnedKvrocks(t *testing.T) {
	f := newReaderFixture(t)
	f.seedE0(t)
	kv := kvClient(t, "KV", "18666")
	second := kvClient(t, "KV2", "18667")
	var head int32
	if err := f.admin.QueryRow(f.ctx, "select finalized_mc_seqno from _ton_indexer_progress").Scan(&head); err != nil {
		t.Fatal(err)
	}
	seedKV(t, kv, head)
	seedKV(t, second, 100)
	url := "redis://" + testAddress("KV", "18666") + "/0"
	otherURL := "redis://" + testAddress("KV2", "18667") + "/0"
	filter := source.TransactionFilter{Accounts: []models.AccountAddress{fixtureAccount}}
	s := f.session(t, url, 10)
	if s.Bounds().HeadMCSeqno != head {
		t.Fatal("wrong selected node head")
	}
	// Killing connections forces a reconnect. The session must fail closed,
	// even though the node is immediately available at the same URL.
	if err := kv.Do(f.ctx, "CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes").Err(); err != nil {
		t.Fatal(err)
	}
	p := readPage(t, s, complete(99), filter)
	_ = s.Close(f.ctx)
	if p.Status != source.NotReady || p.ScannedThrough != complete(99) || len(p.Candidates) != 0 {
		t.Fatal("silently reconnected", p)
	}
	changed := f.session(t, otherURL, 10)
	if changed.Bounds().HeadMCSeqno != 100 || changed.Bounds().PostgresHeadMCSeqno != head || changed.Bounds().KvrocksHeadMCSeqno == nil || *changed.Bounds().KvrocksHeadMCSeqno != 100 {
		t.Fatal("reused another node watermark")
	}
	rebuilt := readPage(t, changed, complete(99), filter)
	if rebuilt.Status != source.Ready || len(rebuilt.Candidates) != 5 {
		t.Fatal("replacement failed to rebuild ready range", rebuilt)
	}
	p = readPage(t, changed, complete(101), filter)
	_ = changed.Close(f.ctx)
	if p.Status != source.NotReady || p.ScannedThrough != complete(101) {
		t.Fatal("advanced on lagging replacement", p)
	}
	s = f.session(t, url, 10)
	if err := kv.Set(f.ctx, strict.FinalizedWatermarkKey, 99, 0).Err(); err != nil {
		t.Fatal(err)
	}
	p = readPage(t, s, complete(99), source.TransactionFilter{})
	_ = s.Close(f.ctx)
	if p.Status != source.NotReady || p.ScannedThrough != complete(99) {
		t.Fatal("accepted watermark rollback for empty filter", p)
	}
	// The watermark is now behind the hot boundary: nothing is readable.
	behind := &source.TransactionsReader{Pool: f.pool, Network: domain.Mainnet, KVPool: kvPool(t, url)}
	session, err := behind.Open(f.ctx, domain.Mainnet, domain.Transactions, source.Limits{MaxRows: 10, MaxDuration: 5 * time.Second})
	if err == nil {
		_ = session.Close(f.ctx)
	}
	if !errors.Is(err, strict.ErrSourceNotReady) {
		t.Fatal("accepted a head behind the hot boundary", err)
	}
	if err := kv.Del(f.ctx, strict.FinalizedWatermarkKey).Err(); err != nil {
		t.Fatal(err)
	}
	r := &source.TransactionsReader{Pool: f.pool, Network: domain.Mainnet, KVPool: kvPool(t, url)}
	if _, err := r.Open(f.ctx, domain.Mainnet, domain.Transactions, source.Limits{MaxRows: 10, MaxDuration: 5 * time.Second}); !errors.Is(err, strict.ErrSourceNotReady) {
		t.Fatal("accepted missing watermark", err)
	}
	seedKV(t, kv, head)
	var mc int32
	var account models.AccountAddress
	var hash string
	if err := f.admin.QueryRow(f.ctx, `select t.mc_block_seqno,t.account::text,m.body_hash::text from transactions t join messages m on m.tx_hash=t.hash and m.tx_lt=t.lt and m.mc_seqno=t.mc_block_seqno where m.body_hash is not null limit 1`).Scan(&mc, &account, &hash); err != nil {
		t.Fatal(err)
	}
	// PostgreSQL still has this body; strict KV must not refill from it.
	if err := kv.Del(f.ctx, "ton-index:v1:message_contents:"+hash+":payload").Err(); err != nil {
		t.Fatal(err)
	}
	s = f.session(t, url, 100)
	p = readPage(t, s, complete(mc-1), source.TransactionFilter{Accounts: []models.AccountAddress{account}})
	_ = s.Close(f.ctx)
	if p.Status != source.NotReady || p.ScannedThrough != complete(mc-1) {
		t.Fatal("missing KV object silently refilled", p)
	}
}
