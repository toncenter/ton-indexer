//go:build integration

package integration

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
	"github.com/toncenter/ton-indexer/ton-index-go/index/strict"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/xssnick/tonutils-go/tvm/cell"
	"strings"
	"testing"
	"time"
)

type capturedTx struct {
	Hash    models.HashType       `json:"hash"`
	LT      int64                 `json:"lt"`
	MC      int32                 `json:"mc_block_seqno"`
	Account models.AccountAddress `json:"account"`
}
type jettonCase struct {
	Complete         bool                       `json:"message_lists_complete"`
	Expected         string                     `json:"expected"`
	Row              map[string]json.RawMessage `json:"row"`
	Wallets          map[string]json.RawMessage `json:"observed_latest_wallets"`
	Sender, Receiver capturedTx
	Transfer         struct {
		Source      models.AccountAddress `json:"source"`
		Destination models.AccountAddress `json:"destination"`
		Master      models.AccountAddress `json:"jetton_master_address"`
		Wallet      models.AccountAddress `json:"jetton_wallet_address"`
		Amount      json.Number           `json:"amount"`
	}
	Incoming struct {
		Hash      models.HashType  `json:"msg_hash"`
		Body      models.HashType  `json:"body_hash"`
		Init      *models.HashType `json:"init_state_hash"`
		CreatedLT int64            `json:"created_lt"`
	}
}

func loadJettonCases(t *testing.T) map[string]jettonCase {
	t.Helper()
	var cases map[string]jettonCase
	loadJSON(t, "testdata/cases.json", &cases)
	for n, c := range cases {
		for key, target := range map[string]any{"sender": &c.Sender, "receiver": &c.Receiver, "transfer": &c.Transfer, "incoming": &c.Incoming} {
			if err := json.Unmarshal(c.Row[key], target); err != nil {
				t.Fatal(err)
			}
		}
		cases[n] = c
	}
	return cases
}
func (f *readerFixture) seedJetton(t *testing.T, c jettonCase, kvURL string) {
	t.Helper()
	// Each case is isolated; incomplete captures stay incomplete. Never invent
	// missing on-chain messages or init BOCs just to make an eligible case pass.
	for _, side := range []string{"sender", "receiver"} {
		f.exec(t, "insert into transactions select * from json_populate_record(null::transactions,$1::json)", string(c.Row[side]))
		tx := c.Sender
		if side == "receiver" {
			tx = c.Receiver
		}
		f.exec(t, "insert into blocks(workchain,shard,seqno,mc_block_seqno,start_lt,end_lt) values(-1,-9223372036854775808,$1,$1,$2,$3) on conflict do nothing", tx.MC, tx.LT-1, tx.LT+1000)
		var msgs []json.RawMessage
		if c.Complete {
			if err := json.Unmarshal(c.Row[side+"_messages"], &msgs); err != nil {
				t.Fatal(err)
			}
		} else if side == "sender" {
			msgs = []json.RawMessage{c.Row["outgoing"]}
		} else {
			msgs = []json.RawMessage{c.Row["incoming"]}
		}
		for _, m := range msgs {
			f.exec(t, "insert into messages select * from json_populate_record(null::messages,$1::json) on conflict do nothing", string(m))
		}
	}
	if string(c.Row["transfer"]) != "null" {
		f.exec(t, "insert into jetton_transfers select * from json_populate_record(null::jetton_transfers,$1::json)", string(c.Row["transfer"]))
	}
	f.exec(t, "update _ton_indexer_progress set finalized_mc_seqno=$1", c.Receiver.MC)
	if kvURL != "" {
		f.kv = kvClient(t, "KV", "18666")
		seedKV(t, f.kv, c.Receiver.MC)
	} else {
		f.seedPGPayloads(t)
	}
	for key, raw := range c.Wallets {
		id := strings.TrimSuffix(strings.TrimPrefix(key, "ton-index:v1:jetton_wallets:"), ":payload")
		f.putPayload(t, "jetton_wallets", id, raw)
	}
}

func jettonStart(mc int32) domain.Cursor {
	c := complete(mc - 1)
	c.EventType = domain.JettonTransfers
	return c
}
func openJetton(t *testing.T, f *readerFixture, r *source.JettonTransfersReader, limit int) source.JettonSession {
	t.Helper()
	s, err := r.Open(f.ctx, domain.Mainnet, domain.JettonTransfers, source.Limits{MaxRows: limit, MaxDuration: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}
func readJetton(t *testing.T, f *readerFixture, r *source.JettonTransfersReader, c domain.Cursor, filter source.JettonFilter) source.Page {
	t.Helper()
	s := openJetton(t, f, r, 100)
	p, err := s.Read(f.ctx, c, filter)
	_ = s.Close(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func jettonEvents(p source.Page) []*source.JettonEvent {
	out := []*source.JettonEvent{}
	for _, c := range p.Candidates {
		if c.JettonEvent != nil {
			out = append(out, c.JettonEvent)
		}
	}
	return out
}
func fullJetton(t *testing.T, mode string, fixture ...string) (*readerFixture, jettonCase, *source.JettonTransfersReader, source.JettonFilter) {
	t.Helper()
	f := newReaderFixture(t)
	name := "no_notification"
	if len(fixture) > 0 {
		name = fixture[0]
	}
	c := loadJettonCases(t)[name]
	url := ""
	if mode == "kvrocks" {
		url = "redis://" + testAddress("KV", "18666") + "/0"
	}
	f.seedJetton(t, c, url)
	return f, c, &source.JettonTransfersReader{Pool: f.pool, Network: domain.Mainnet, KVPool: kvPool(t, url)}, source.JettonFilter{Accounts: []models.AccountAddress{c.Transfer.Source, c.Transfer.Destination}}
}

func TestJettonAmountRules(t *testing.T) {
	// Real historical samples exercise fee-on-transfer amounts even though
	// their original captures lack full sender messages/StateInit.
	cases := loadJettonCases(t)
	var payloads map[string]struct {
		Body string `json:"body"`
	}
	loadJSON(t, "testdata/payloads.json", &payloads)
	var decoded map[string]struct {
		Amount string `json:"amount"`
	}
	loadJSON(t, "testdata/decoded-bodies.json", &decoded)
	for _, mode := range []string{"postgres", "kvrocks"} {
		for _, name := range []string{"amount_difference_1", "amount_difference_2", "cross_block"} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				f, c, r, filter := fullJetton(t, mode)
				sample := cases[name]
				key := "ton-index:v1:message_contents:" + string(sample.Incoming.Body) + ":payload"
				amount, err := parse.JettonInternalAmount(payloads[key].Body)
				if err != nil || amount != decoded[key].Amount {
					t.Fatal(amount, err)
				}
				if strings.HasPrefix(name, "amount_difference") && amount == sample.Transfer.Amount.String() {
					t.Fatal("sample lacks amount difference")
				}
				// Synthetic source mutation, never altering the captured fixture files.
				f.exec(t, "update messages set body_hash=$1::text::tonhash where msg_hash=$2::text::tonhash", string(sample.Incoming.Body), string(c.Incoming.Hash))
				f.putPayload(t, "message_contents", string(sample.Incoming.Body), fixtureJSON(t, map[string]string{"hash": string(sample.Incoming.Body), "body": payloads[key].Body}))
				f.exec(t, "update jetton_transfers set amount=$1::numeric", sample.Transfer.Amount.String())
				p := readJetton(t, f, r, jettonStart(c.Receiver.MC), filter)
				events := jettonEvents(p)
				if p.Status != source.Ready || len(events) != 1 || events[0].JettonTransfer.Amount != amount {
					t.Fatal(p)
				}
				var rawAmount string
				storeOK(t, f.admin.QueryRow(f.ctx, "select amount::text from jetton_transfers where tx_hash=$1::text::tonhash", string(c.Sender.Hash)).Scan(&rawAmount))
				if rawAmount != sample.Transfer.Amount.String() {
					t.Fatal("webhook changed the source amount", rawAmount)
				}
			})
		}
	}
	for _, mode := range []string{"postgres", "kvrocks"} {
		t.Run(mode+"/malformed_header_fallback", func(t *testing.T) {
			f, c, r, filter := fullJetton(t, mode)
			// Contains an amount but lacks the rest of the classifier's header.
			body := cell.BeginCell().MustStoreUInt(0x178d4519, 32).MustStoreUInt(123, 64).MustStoreCoins(17).EndCell()
			h := base64.StdEncoding.EncodeToString(body.Hash())
			boc := base64.StdEncoding.EncodeToString(body.ToBOC())
			f.exec(t, "update messages set body_hash=$1::text::tonhash where msg_hash=$2::text::tonhash", h, string(c.Incoming.Hash))
			f.putPayload(t, "message_contents", h, fixtureJSON(t, map[string]string{"hash": h, "body": boc}))
			p := readJetton(t, f, r, jettonStart(c.Receiver.MC), filter)
			events := jettonEvents(p)
			if p.Status != source.Ready || len(events) != 1 || events[0].JettonTransfer.Amount != c.Transfer.Amount.String() {
				t.Fatal(p)
			}
		})
	}
}

func TestJettonDelayedReceiver(t *testing.T) {
	for _, delay := range []int32{1, 3} {
		for _, mode := range []string{"postgres", "kvrocks"} {
			t.Run(fmt.Sprintf("%s/N+%d", mode, delay), func(t *testing.T) {
				f, c, r, filter := fullJetton(t, mode)
				// Publish synthetic scheduling of a complete real chain: sender in N,
				// receiver in N+delay. Stored on-chain hashes and fixture files stay intact.
				const n int32 = 100
				f.exec(t, "update messages set mc_seqno=$1 where tx_hash=$2::text::tonhash", n, string(c.Sender.Hash))
				f.exec(t, "update jetton_transfers set mc_seqno=$1", n)
				f.exec(t, "update transactions set mc_block_seqno=$1 where hash=$2::text::tonhash", n, string(c.Sender.Hash))
				f.exec(t, "delete from messages where tx_hash=$1::text::tonhash", string(c.Receiver.Hash))
				f.exec(t, "delete from transactions where hash=$1::text::tonhash", string(c.Receiver.Hash))
				f.exec(t, "update _ton_indexer_progress set finalized_mc_seqno=$1", n)
				p := readJetton(t, f, r, jettonStart(n), filter)
				if p.Status != source.Ready || p.ScannedThrough.MCSeqno != n || len(jettonEvents(p)) != 0 {
					t.Fatal("sender generated early event", p)
				}
				cursor := p.ScannedThrough
				for mc := n + 1; mc < n+delay; mc++ {
					f.exec(t, "update _ton_indexer_progress set finalized_mc_seqno=$1", mc)
					p = readJetton(t, f, r, cursor, filter)
					if p.Status != source.Ready || len(jettonEvents(p)) != 0 || p.ScannedThrough.MCSeqno != mc {
						t.Fatal(p)
					}
					cursor = p.ScannedThrough
				}
				// A new reader instance with only the persisted cursor models a restart.
				token, err := cursor.Encode()
				if err != nil {
					t.Fatal(err)
				}
				cursor, err = domain.DecodeCursor(token, domain.Mainnet, domain.JettonTransfers)
				if err != nil {
					t.Fatal(err)
				}
				r = &source.JettonTransfersReader{Pool: f.pool, Network: domain.Mainnet, KVPool: r.KVPool}
				f.exec(t, "insert into transactions select * from json_populate_record(null::transactions,$1::json)", string(c.Row["receiver"]))
				var messages []json.RawMessage
				if err := json.Unmarshal(c.Row["receiver_messages"], &messages); err != nil {
					t.Fatal(err)
				}
				for _, raw := range messages {
					f.exec(t, "insert into messages select * from json_populate_record(null::messages,$1::json)", string(raw))
				}
				f.exec(t, "update transactions set mc_block_seqno=$1 where hash=$2::text::tonhash", n+delay, string(c.Receiver.Hash))
				f.exec(t, "update messages set mc_seqno=$1 where tx_hash=$2::text::tonhash", n+delay, string(c.Receiver.Hash))
				p = readJetton(t, f, r, cursor, filter)
				if p.ScannedThrough != cursor || len(jettonEvents(p)) != 0 {
					t.Fatal("receiver above head delivered", p)
				}
				f.exec(t, "update _ton_indexer_progress set finalized_mc_seqno=$1", n+delay)
				p = readJetton(t, f, r, cursor, filter)
				events := jettonEvents(p)
				if p.Status != source.Ready || len(events) != 1 || events[0].MCSeqno != n+delay || events[0].SenderTransaction.McSeqno != n {
					t.Fatal(p)
				}
				p = readJetton(t, f, r, p.ScannedThrough, filter)
				if len(jettonEvents(p)) != 0 {
					t.Fatal("duplicate after restart", p)
				}
			})
		}
	}
}

func TestJettonFailuresAndFilters(t *testing.T) {
	tests := []struct {
		name, sql string
		status    source.Disposition
		reason    string
	}{
		{"receiver_aborted", "update transactions set aborted=true where hash=$1::text::tonhash", source.Ready, "receiver_failed"},
		{"compute_failed", "update transactions set compute_success=false where hash=$1::text::tonhash", source.Ready, "receiver_failed"},
		{"compute_skipped", "update transactions set compute_skipped=true,compute_success=null where hash=$1::text::tonhash", source.Ready, "receiver_failed"},
		{"action_failed", "update transactions set action_success=false where hash=$1::text::tonhash", source.Ready, "receiver_failed"},
		{"bounced", "update messages set bounced=true where tx_hash=$1::text::tonhash and direction='in'", source.Ready, "receiver_failed"},
		{"missing_sender", "delete from transactions where hash=$2::text::tonhash and $1::text is not null", source.NotReady, "missing_sender_context"},
		{"missing_outgoing", "delete from messages where tx_hash=$2::text::tonhash and direction='out' and $1::text is not null", source.NotReady, "missing_sender_message"},
		{"unrecognized", "delete from jetton_transfers where tx_hash=$2::text::tonhash and $1::text is not null", source.Ready, "unrecognized_transfer"},
		{"sender_failed", "update transactions set aborted=true where hash=$2::text::tonhash and $1::text is not null", source.Ready, "sender_failed"},
		{"incomplete_raw_transfer", "update jetton_transfers set source=null where tx_hash=$2::text::tonhash and $1::text is not null", source.NotReady, "missing_transfer_routing"},
		{"unsupported_sender", "update messages set opcode=257 where tx_hash=$2::text::tonhash and direction='in' and $1::text is not null", source.Ready, "unsupported_sender_protocol"},
		{"burn", "update messages set opcode=1499400124 where tx_hash=$1::text::tonhash and direction='in'", source.Ready, ""},
		{"unsupported_receiver", "update messages set opcode=1234 where tx_hash=$1::text::tonhash and direction='in'", source.Ready, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f, c, r, filter := fullJetton(t, "postgres")
			args := []any{string(c.Receiver.Hash)}
			if strings.Contains(test.sql, "$2") {
				args = append(args, string(c.Sender.Hash))
			}
			f.exec(t, test.sql, args...)
			start := jettonStart(c.Receiver.MC)
			p := readJetton(t, f, r, start, filter)
			if p.Status != test.status || len(jettonEvents(p)) != 0 {
				t.Fatal(p)
			}
			if p.Status != source.Ready {
				if p.ScannedThrough != start || p.Reason != test.reason || len(p.Candidates) != 0 {
					t.Fatal(p)
				}
			} else if test.reason != "" {
				if len(p.Candidates) != 1 || p.Candidates[0].Reason != test.reason {
					t.Fatal(p)
				}
			}
		})
	}
	for _, mode := range []string{"postgres", "kvrocks"} {
		t.Run(mode+"/filters", func(t *testing.T) {
			f, c, r, _ := fullJetton(t, mode)
			start := jettonStart(c.Receiver.MC)
			for _, test := range []struct {
				dir      string
				accounts []models.AccountAddress
				masters  []models.AccountAddress
				count    int
			}{
				{"incoming", []models.AccountAddress{c.Transfer.Destination}, nil, 1},
				{"outgoing", []models.AccountAddress{c.Transfer.Source}, nil, 1},
				{"", []models.AccountAddress{c.Transfer.Source}, nil, 1},
				{"both", []models.AccountAddress{c.Transfer.Source, c.Transfer.Destination, c.Transfer.Source}, []models.AccountAddress{c.Transfer.Master}, 2},
				{"incoming", []models.AccountAddress{c.Transfer.Source}, nil, 0},
				{"outgoing", []models.AccountAddress{c.Transfer.Destination}, nil, 0},
				{"both", []models.AccountAddress{c.Transfer.Destination}, []models.AccountAddress{fixtureAccount}, 0},
				{"both", nil, nil, 0},
			} {
				p := readJetton(t, f, r, start, source.JettonFilter{Accounts: test.accounts, Direction: test.dir, Masters: test.masters})
				events := jettonEvents(p)
				if p.Status != source.Ready {
					t.Fatal(p)
				}
				if test.count == 0 {
					if len(events) != 0 {
						t.Fatal(events)
					}
				} else if len(events) != 1 || len(events[0].MatchedAddresses) != test.count {
					t.Fatal(events)
				}
			}
			// Empty/unrelated subscriptions do not load matching transactions' bodies.
			f.deletePayload(t, "message_contents", string(c.Incoming.Body))
			p := readJetton(t, f, r, start, source.JettonFilter{Accounts: []models.AccountAddress{fixtureAccount}})
			if p.Status != source.Ready || len(jettonEvents(p)) != 0 {
				t.Fatal("loaded unmatched payload", p)
			}
		})
	}
}

func TestJettonRequiredContext(t *testing.T) {
	for _, mode := range []string{"postgres", "kvrocks"} {
		for _, part := range []string{"body", "init", "sender_body", "sender_wallet", "receiver_wallet"} {
			t.Run(mode+"/"+part, func(t *testing.T) {
				name := "no_notification"
				if part == "init" {
					name = "jetton_wallet_v1"
				}
				f, c, r, filter := fullJetton(t, mode, name)
				start := jettonStart(c.Receiver.MC)
				var id, table string
				switch part {
				case "body":
					table = "message_contents"
					id = string(c.Incoming.Body)
				case "init":
					filter.Accounts = []models.AccountAddress{c.Transfer.Destination}
					if c.Incoming.Init == nil {
						t.Fatal("fixture lacks StateInit")
					}
					table = "message_contents"
					id = string(*c.Incoming.Init)
				case "sender_body":
					table = "message_contents"
					if err := f.admin.QueryRow(f.ctx, "select body_hash::text from messages where tx_hash=$1::text::tonhash and direction='in'", string(c.Sender.Hash)).Scan(&id); err != nil {
						t.Fatal(err)
					}
				case "sender_wallet":
					table = "jetton_wallets"
					id = string(c.Transfer.Wallet)
				case "receiver_wallet":
					table = "jetton_wallets"
					id = string(c.Receiver.Account)
				}
				// PG snapshot must retain pre-delete payload/ownership.
				s := openJetton(t, f, r, 100)
				d, err := s.Discover(f.ctx, start)
				if err != nil {
					t.Fatal(err)
				}
				f.deletePayload(t, table, id)
				selection, err := d.Filter(filter)
				if err != nil {
					t.Fatal(err)
				}
				old, err := s.Materialize(f.ctx, selection)
				_ = s.Close(f.ctx)
				if err != nil {
					t.Fatal(err)
				}
				if mode == "postgres" && (old.Status != source.Ready || len(jettonEvents(old)) != 1) {
					t.Fatal("escaped PG snapshot", old)
				}
				p := readJetton(t, f, r, start, filter)
				if table == "jetton_wallets" {
					if p.Status != source.Ready || len(jettonEvents(p)) != 0 || !p.ScannedThrough.BlockComplete || p.ScannedThrough.MCSeqno != c.Receiver.MC {
						t.Fatal("unrecognized wallet must be excluded", p)
					}
					return
				}
				if p.Status != source.NotReady || p.ScannedThrough != start || len(p.Candidates) != 0 || r.UnrecognizedTransfers() != 0 {
					t.Fatal("missing context skipped/fallback", p)
				}
			})
		}
	}
}

func TestJettonOwnershipAndSelfTransfer(t *testing.T) {
	for _, mode := range []string{"postgres", "kvrocks"} {
		for _, change := range []string{"newer_wallet", "wrong_owner", "wrong_master", "wrong_address", "destroyed", "self"} {
			t.Run(mode+"/"+change, func(t *testing.T) {
				f, c, r, filter := fullJetton(t, mode)
				want := 1
				changes := map[string]any{"last_transaction_lt": fmt.Sprint(c.Receiver.LT + 100000)}
				switch change {
				case "wrong_owner":
					changes["owner"] = fixtureAccount
					want = 0
				case "wrong_master":
					changes["jetton"] = fixtureAccount
					want = 0
				case "wrong_address":
					changes["address"] = fixtureAccount
					want = 0
				case "destroyed":
					changes["destroyed"] = true
					want = 0
				case "self":
					changes["owner"] = c.Transfer.Source
					f.exec(t, "update jetton_transfers set destination=source")
				}
				id := string(c.Receiver.Account)
				raw := jsonWith(t, c.Wallets[payloadKey("jetton_wallets", id)], changes)
				f.deletePayload(t, "jetton_wallets", id)
				f.putPayload(t, "jetton_wallets", id, raw)
				p := readJetton(t, f, r, jettonStart(c.Receiver.MC), filter)
				events := jettonEvents(p)
				if change == "wrong_address" && mode == "kvrocks" {
					if p.Status != source.NotReady {
						t.Fatal(p)
					}
					return
				}
				if p.Status != source.Ready || len(events) != want {
					t.Fatal(p)
				}
				if change == "self" && (len(events[0].MatchedAddresses) != 1 || events[0].MatchedAddresses[0] != c.Transfer.Source) {
					t.Fatal(events[0])
				}
			})
		}
	}
}

func TestJettonSenderRetention(t *testing.T) {
	for _, gone := range []bool{false, true} {
		t.Run(fmt.Sprint(gone), func(t *testing.T) {
			f, c, r, filter := fullJetton(t, "postgres")
			start := jettonStart(c.Receiver.MC)
			// Keep receiver inside hot while sender belongs to a preceding block.
			f.exec(t, "update transactions set mc_block_seqno=mc_block_seqno-1 where hash=$1::text::tonhash", string(c.Sender.Hash))
			f.exec(t, "update messages set mc_seqno=mc_seqno-1 where tx_hash=$1::text::tonhash", string(c.Sender.Hash))
			f.exec(t, "update jetton_transfers set mc_seqno=mc_seqno-1")
			f.exec(t, "update _ton_hot_cold_split set seqno=$1", c.Receiver.MC)
			if gone {
				f.exec(t, "delete from messages where tx_hash=$1::text::tonhash", string(c.Sender.Hash))
				f.exec(t, "delete from transactions where hash=$1::text::tonhash", string(c.Sender.Hash))
				// Created LT is older than every readable block's start, proving loss.
				f.exec(t, "update blocks set start_lt=$1 where mc_block_seqno>=$2", c.Incoming.CreatedLT+1, c.Receiver.MC)
			}
			p := readJetton(t, f, r, start, filter)
			if p.Status != source.DataLoss || p.ScannedThrough != start || len(p.Candidates) != 0 {
				t.Fatal(p)
			}
			if gone {
				// Overlapping shard LT ranges mean loss is NOT established.
				f.exec(t, "update blocks set start_lt=$1 where mc_block_seqno>=$2", c.Incoming.CreatedLT-1, c.Receiver.MC)
				p = readJetton(t, f, r, start, filter)
				if p.Status != source.NotReady || p.ScannedThrough != start {
					t.Fatal("guessed sender loss from MC split", p)
				}
			}
		})
	}
}

func TestJettonSessionAndKV(t *testing.T) {
	f, c, r, filter := fullJetton(t, "kvrocks")
	start := jettonStart(c.Receiver.MC)
	s := openJetton(t, f, r, 100)
	d, err := s.Discover(f.ctx, start)
	if err != nil {
		t.Fatal(err)
	}
	other := openJetton(t, f, r, 100)
	selection, err := d.Filter(filter)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = other.Materialize(f.ctx, selection); err == nil {
		t.Fatal("discovery crossed snapshots")
	}
	_ = other.Close(f.ctx)
	bad := start
	bad.EventType = domain.Transactions
	if _, err = s.Discover(f.ctx, bad); err != domain.ErrCursorScope {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(f.ctx)
	cancel()
	if _, err = s.Materialize(cancelled, selection); err == nil {
		t.Fatal("caller cancellation ignored")
	}
	for _, badFilter := range []source.JettonFilter{{Direction: "bad"}, {Accounts: []models.AccountAddress{"bad"}}, {Masters: []models.AccountAddress{"bad"}}} {
		if _, err = d.Filter(badFilter); err == nil {
			t.Fatal("bad filter accepted")
		}
	}
	kv := kvClient(t, "KV", "18666")
	if err = kv.Set(f.ctx, strict.FinalizedWatermarkKey, c.Receiver.MC-1, 0).Err(); err != nil {
		t.Fatal(err)
	}
	p, err := s.Materialize(f.ctx, selection)
	if err != nil || p.Status != source.NotReady || p.ScannedThrough != start || len(p.Candidates) != 0 {
		t.Fatal("accepted rolled-back KV", p, err)
	}
	_ = s.Close(f.ctx)
	if err = kv.Set(f.ctx, strict.FinalizedWatermarkKey, c.Receiver.MC, 0).Err(); err != nil {
		t.Fatal(err)
	}
	s = openJetton(t, f, r, 100)
	d, err = s.Discover(f.ctx, start)
	if err != nil {
		t.Fatal(err)
	}
	if err = kv.Do(f.ctx, "CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes").Err(); err != nil {
		t.Fatal(err)
	}
	selection, err = d.Filter(filter)
	if err != nil {
		t.Fatal(err)
	}
	p, err = s.Materialize(f.ctx, selection)
	if err != nil || p.Status != source.NotReady || p.ScannedThrough != start {
		t.Fatal("reconnected hidden KV", p, err)
	}
	_ = s.Close(f.ctx)
	// Missing KV wallet must not refill from a present PostgreSQL copy.
	for _, raw := range c.Wallets {
		var wallet struct{ Address, Owner, Jetton string }
		if err = json.Unmarshal(raw, &wallet); err != nil {
			t.Fatal(err)
		}
		f.exec(t, "insert into jetton_wallets(address,owner,jetton) values($1::text::tonaddr,$2::text::tonaddr,$3::text::tonaddr)", wallet.Address, wallet.Owner, wallet.Jetton)
	}
	if err = kv.Del(f.ctx, "ton-index:v1:jetton_wallets:"+string(c.Receiver.Account)+":payload").Err(); err != nil {
		t.Fatal(err)
	}
	p = readJetton(t, f, r, start, filter)
	if p.Status != source.Ready || len(jettonEvents(p)) != 0 || len(p.Candidates) != 1 || p.Candidates[0].Reason != "unrecognized_wallet" {
		t.Fatal("wallet refilled from PG", p)
	}
	// A new selected node has its own readiness boundary, even with the objects.
	second := kvClient(t, "KV2", "18667")
	seedKV(t, second, c.Receiver.MC-1)
	for key, raw := range c.Wallets {
		if err = second.Set(f.ctx, key, string(raw), 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	r2 := &source.JettonTransfersReader{Pool: f.pool, Network: domain.Mainnet, KVPool: kvPool(t, "redis://"+testAddress("KV2", "18667")+"/0")}
	p = readJetton(t, f, r2, start, filter)
	if p.ScannedThrough != start || len(jettonEvents(p)) != 0 {
		t.Fatal("ignored second node head", p)
	}
	if err = second.Set(f.ctx, strict.FinalizedWatermarkKey, c.Receiver.MC, 0).Err(); err != nil {
		t.Fatal(err)
	}
	p = readJetton(t, f, r2, start, filter)
	if p.Status != source.Ready || len(jettonEvents(p)) != 1 {
		t.Fatal(p)
	}
	done := p.ScannedThrough
	if err = second.Set(f.ctx, strict.FinalizedWatermarkKey, c.Receiver.MC-1, 0).Err(); err != nil {
		t.Fatal(err)
	}
	p = readJetton(t, f, r2, done, filter)
	if p.Status != source.NotReady || p.ScannedThrough != done {
		t.Fatal("rewound completed cursor", p)
	}
	if err = second.Del(f.ctx, strict.FinalizedWatermarkKey).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err = r2.Open(f.ctx, domain.Mainnet, domain.JettonTransfers, source.Limits{MaxRows: 100, MaxDuration: 5 * time.Second}); err == nil {
		t.Fatal("accepted missing watermark")
	}
}

func TestJettonPaginationAndAtomicPage(t *testing.T) {
	f, c, r, filter := fullJetton(t, "postgres")
	// Clone the captured chain with explicit synthetic identities and tied LTs.
	// This stresses raw-hash ordering and page boundaries without changing BOCs.
	for _, prefix := range []byte{0, 208, 255} {
		hash := func(suffix byte) string {
			b := make([]byte, 32)
			b[0] = prefix
			b[1] = suffix
			return base64.StdEncoding.EncodeToString(b)
		}
		sh, rh, mh := hash(1), hash(2), hash(3)
		for _, side := range []string{"sender", "receiver"} {
			th := sh
			if side == "receiver" {
				th = rh
			}
			raw := jsonWith(t, c.Row[side], map[string]any{"hash": th})
			f.exec(t, "insert into transactions select * from json_populate_record(null::transactions,$1::json)", string(raw))
			var msgs []json.RawMessage
			if err := json.Unmarshal(c.Row[side+"_messages"], &msgs); err != nil {
				t.Fatal(err)
			}
			for j, msg := range msgs {
				var msgID struct {
					Hash string `json:"msg_hash"`
				}
				if err := json.Unmarshal(msg, &msgID); err != nil {
					t.Fatal(err)
				}
				newHash := hash(byte(10 + j))
				if side == "receiver" {
					newHash = hash(byte(20 + j))
				}
				if msgID.Hash == string(c.Incoming.Hash) {
					newHash = mh
				}
				raw = jsonWith(t, msg, map[string]any{"tx_hash": th, "msg_hash": newHash})
				f.exec(t, "insert into messages select * from json_populate_record(null::messages,$1::json)", string(raw))
			}
		}
		raw := jsonWith(t, c.Row["transfer"], map[string]any{"tx_hash": sh})
		f.exec(t, "insert into jetton_transfers select * from json_populate_record(null::jetton_transfers,$1::json)", string(raw))
	}
	cursor := jettonStart(c.Receiver.MC)
	seen := map[string]bool{}
	pages := 0
	for !cursor.BlockComplete || cursor.MCSeqno < c.Receiver.MC {
		s := openJetton(t, f, r, 2)
		p, err := s.Read(f.ctx, cursor, filter)
		_ = s.Close(f.ctx)
		if err != nil || p.Status != source.Ready {
			t.Fatal(p, err)
		}
		if cmp, e := domain.Compare(cursor, p.ScannedThrough); e != nil || cmp >= 0 {
			t.Fatal("no scan progress", p, e)
		}
		for _, e := range jettonEvents(p) {
			if seen[e.ID] {
				t.Fatal("duplicate", e.ID)
			}
			seen[e.ID] = true
		}
		cursor = p.ScannedThrough
		pages++
	}
	if len(seen) != 4 || pages != 2 {
		t.Fatal("lost tied LT receivers", len(seen), pages)
	}
	// Missing mandatory payload must not publish partial events/cursor.
	f.deletePayload(t, "message_contents", string(c.Incoming.Body))
	start := jettonStart(c.Receiver.MC)
	p := readJetton(t, f, r, start, filter)
	if p.Status != source.NotReady || p.ScannedThrough != start || len(p.Candidates) != 0 {
		t.Fatal("partial successful page", p)
	}
}

func TestJettonLinkExclusions(t *testing.T) {
	for _, kind := range []string{"tick_tock", "sender_source", "receiver_destination", "duplicate_outgoing"} {
		t.Run(kind, func(t *testing.T) {
			f, c, r, filter := fullJetton(t, "postgres")
			start := jettonStart(c.Receiver.MC)
			switch kind {
			case "tick_tock":
				f.exec(t, "update transactions set descr='tick_tock' where hash=$1::text::tonhash", string(c.Sender.Hash))
				f.exec(t, "delete from messages where tx_hash=$1::text::tonhash and direction='in'", string(c.Sender.Hash))
			case "sender_source":
				f.exec(t, "update messages set source=$1::text::tonaddr where msg_hash=$2::text::tonhash and direction='out'", string(fixtureAccount), string(c.Incoming.Hash))
			case "receiver_destination":
				f.exec(t, "update messages set destination=$1::text::tonaddr where msg_hash=$2::text::tonhash and direction='in'", string(fixtureAccount), string(c.Incoming.Hash))
			case "duplicate_outgoing":
				raw := jsonWith(t, c.Row["outgoing"], map[string]any{"tx_hash": base64.StdEncoding.EncodeToString(make([]byte, 32))})
				f.exec(t, "insert into messages select * from json_populate_record(null::messages,$1::json)", string(raw))
			}
			s := openJetton(t, f, r, 100)
			p, err := s.Read(f.ctx, start, filter)
			if kind == "duplicate_outgoing" {
				if err == nil || p.ScannedThrough != start || len(p.Candidates) != 0 {
					t.Fatal(p, err)
				}
				return
			}
			if err != nil || p.Status != source.Ready || len(jettonEvents(p)) != 0 || len(p.Candidates) != 1 {
				t.Fatal(p, err)
			}
		})
	}
}
