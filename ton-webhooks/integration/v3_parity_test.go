//go:build integration && integration_v3

package integration

import (
	"bytes"
	"encoding/json"
	"github.com/toncenter/ton-indexer/ton-index-go/index/crud"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/delivery"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestReaderFullPayloadParity(t *testing.T) {
	f := newReaderFixture(t)
	hashes := f.seedE0(t)
	var head int32
	if err := f.admin.QueryRow(f.ctx, "select finalized_mc_seqno from _ton_indexer_progress").Scan(&head); err != nil {
		t.Fatal(err)
	}
	kv := kvClient(t, "KV", "18666")
	seedKV(t, kv, head)
	settings := models.RequestSettings{Timeout: 5 * time.Second, DefaultLimit: 100, MaxLimit: 100, NoAddressBook: true, NoMetadata: true}
	var pgJSON map[models.HashType][]byte
	for _, mode := range []string{"postgres", "kvrocks"} {
		t.Run(mode, func(t *testing.T) {
			var url string
			var restKV *crud.KvrocksStore
			if mode == "kvrocks" {
				url = "redis://" + testAddress("KV", "18666") + "/0"
				var err error
				restKV, err = crud.NewKvrocksStore(crud.KvrocksConfig{Addr: testAddress("KV", "18666")})
				if err != nil {
					t.Fatal(err)
				}
				defer restKV.Close()
			}
			// Oracle is the EXISTING public v3 path, not the new strict loader.
			db := crud.DbClient{Pool: f.pool, Kvrocks: restKV}
			want, book, err := db.QueryTransactions(models.TransactionsRequest{Hash: hashes}, settings)
			if err != nil || len(book) != 0 || len(want) != len(hashes) {
				t.Fatal("v3 oracle", err, len(want), len(hashes))
			}
			// Webhooks preserve raw BOCs and numeric opcodes without ton-marker
			// enrichment. Clear only those derived fields in the REST oracle.
			var decodedBodies int
			for _, tx := range want {
				for _, m := range append([]*models.Message{tx.InMsg}, tx.OutMsgs...) {
					if m == nil {
						continue
					}
					m.DecodedOpcode = nil
					if m.MessageContent != nil {
						if m.MessageContent.Decoded != nil {
							decodedBodies++
						}
						m.MessageContent.Decoded = nil
					}
				}
			}
			if decodedBodies == 0 {
				t.Fatal("fixture lacks decodable bodies to verify raw webhook payloads")
			}
			// v3 serializes transactions as a slice. Slice elements are addressable:
			// pointer-receiver marshalers (notably ShardId) must run just as in REST.
			oracleJSON, err := json.Marshal(want)
			if err != nil {
				t.Fatal(err)
			}
			var serialized []json.RawMessage
			if err = json.Unmarshal(oracleJSON, &serialized); err != nil {
				t.Fatal(err)
			}
			byHash := map[models.HashType][]byte{}
			var fullStates, hashStates, bodyCount, initCount int
			for index, expected := range want {
				s := f.session(t, url, 100)
				p := readPage(t, s, complete(expected.McSeqno-1), source.TransactionFilter{Accounts: []models.AccountAddress{expected.Account}})
				_ = s.Close(f.ctx)
				if p.Status != source.Ready {
					t.Fatal(p.Status, p.Reason)
				}
				var got *models.Transaction
				for _, c := range p.Candidates {
					if c.Transaction.Hash == expected.Hash {
						got = c.Transaction
					}
				}
				if got == nil {
					t.Fatal("missing fixture event", expected.Hash)
				}
				actual, _ := json.Marshal(got)
				baseline := serialized[index]
				if !bytes.Equal(actual, baseline) {
					offset := 0
					for offset < min(len(actual), len(baseline)) && actual[offset] == baseline[offset] {
						offset++
					}
					t.Fatalf("%s JSON differs at byte %d: got %.120s; want %.120s", expected.Hash, offset, actual[offset:], baseline[offset:])
				}
				byHash[got.Hash] = actual
				for _, state := range []*models.AccountState{got.AccountStateBefore, got.AccountStateAfter} {
					if state.Account == nil {
						hashStates++
					} else {
						fullStates++
					}
				}
				for _, m := range append([]*models.Message{got.InMsg}, got.OutMsgs...) {
					if m == nil {
						continue
					}
					if m.MessageContent != nil && m.MessageContent.Body != nil {
						bodyCount++
					}
					if m.InitState != nil {
						initCount++
					}
				}
			}
			if fullStates == 0 || hashStates == 0 || bodyCount == 0 || initCount == 0 {
				t.Fatal("fixture coverage missing", fullStates, hashStates, bodyCount, initCount)
			}
			if mode == "postgres" {
				pgJSON = byHash
			} else {
				for h, b := range byHash {
					if !bytes.Equal(b, pgJSON[h]) {
						t.Fatal("PG/KV JSON differs", h)
					}
				}
			}
			t.Logf("%d full transactions; states full/hash-only=%d/%d, bodies=%d, init=%d; %d REST-decoded bodies kept raw", len(want), fullStates, hashStates, bodyCount, initCount, decodedBodies)
		})
	}
}

func TestJettonFixtures(t *testing.T) {
	cases := loadJettonCases(t)
	names := make([]string, 0, len(cases))
	for n := range cases {
		names = append(names, n)
	}
	slices.Sort(names)
	for _, mode := range []string{"postgres", "kvrocks"} {
		for _, name := range names {
			t.Run(mode+"/"+name, func(t *testing.T) {
				f, c, r, _ := fullJetton(t, mode, name)
				account := c.Transfer.Destination
				if account == "" {
					account = fixtureAccount
				}
				// Target only the captured receiver: an earlier sender may itself
				// receive an internal_transfer whose upstream was not captured.
				start := domain.Cursor{Network: domain.Mainnet, EventType: domain.JettonTransfers, MCSeqno: c.Receiver.MC, LT: uint64(c.Receiver.LT - 1)}
				p := readJetton(t, f, r, start, source.JettonFilter{Accounts: []models.AccountAddress{account}})
				if !c.Complete {
					if p.Status == source.Ready && len(jettonEvents(p)) == 0 && len(p.Candidates) == 1 && p.Candidates[0].Reason == "unrecognized_wallet" {
						return // finalized wallet absence excludes even before payload loading
					}
					if p.Status != source.NotReady || p.ScannedThrough != start || len(p.Candidates) != 0 {
						t.Fatal("incomplete capture accepted", p)
					}
					return
				}
				if p.Status != source.Ready || !p.ScannedThrough.BlockComplete {
					t.Fatal(p)
				}
				events := jettonEvents(p)
				if strings.HasPrefix(c.Expected, "skip_") {
					if len(events) != 0 || len(p.Candidates) != 1 {
						t.Fatal(p)
					}
					reason := "unrecognized_transfer"
					if c.Expected == "skip_failed" {
						reason = "receiver_failed"
					}
					if p.Candidates[0].Reason != reason {
						t.Fatal(p.Candidates[0])
					}
					if reason == "unrecognized_transfer" && r.UnrecognizedTransfers() != 1 {
						t.Fatal("missing exclusion metric")
					}
					return
				}
				if len(events) != 1 {
					t.Fatal(p)
				}
				e := events[0]
				if e.ID != "jetton_transfer:mainnet:"+string(c.Receiver.Hash) || e.MCSeqno != c.Receiver.MC || e.SenderTransaction.Hash != c.Sender.Hash || e.ReceiverTransaction.InMsg.MsgHash != c.Incoming.Hash || e.ReceiverTransaction.Account != c.Receiver.Account {
					t.Fatal(e)
				}
				var decoded map[string]struct {
					Amount string `json:"amount"`
				}
				loadJSON(t, "testdata/decoded-bodies.json", &decoded)
				wantAmount := decoded["ton-index:v1:message_contents:"+string(c.Incoming.Body)+":payload"].Amount
				if e.JettonTransfer.Amount != wantAmount {
					t.Fatal(e.JettonTransfer.Amount, wantAmount)
				}
				// Compare complete sender/receiver JSON to the independently tested v3
				// transaction path. Transfer columns match REST except for the
				// classifier amount and omitted decoded enrichment.
				db := crud.DbClient{Pool: f.pool}
				if mode == "kvrocks" {
					var err error
					db.Kvrocks, err = crud.NewKvrocksStore(crud.KvrocksConfig{Addr: testAddress("KV", "18666")})
					if err != nil {
						t.Fatal(err)
					}
					defer db.Kvrocks.Close()
				}
				settings := models.RequestSettings{Timeout: 5 * time.Second, DefaultLimit: 100, MaxLimit: 100, NoAddressBook: true, NoMetadata: true}
				want, _, err := db.QueryTransactions(models.TransactionsRequest{Hash: []models.HashType{c.Sender.Hash, c.Receiver.Hash}}, settings)
				if err != nil {
					t.Fatal(err)
				}
				for _, tx := range want {
					for _, m := range append([]*models.Message{tx.InMsg}, tx.OutMsgs...) {
						if m != nil {
							m.DecodedOpcode = nil
							if m.MessageContent != nil {
								m.MessageContent.Decoded = nil
							}
						}
					}
				}
				got := []*models.Transaction{e.SenderTransaction, e.ReceiverTransaction}
				for i := range want {
					for _, tx := range got {
						if tx.Hash == want[i].Hash {
							a, _ := json.Marshal(&want[i])
							b, _ := json.Marshal(tx)
							if !bytes.Equal(a, b) {
								t.Fatal("transaction differs from v3", tx.Hash)
							}
						}
					}
				}
				rawTransfers, book, metadata, err := db.QueryJettonTransfers(models.JettonTransferRequest{}, settings)
				if err != nil || len(rawTransfers) != 1 || len(book) != 0 || len(metadata) != 0 {
					t.Fatal("raw v3 transfer oracle", err, len(rawTransfers))
				}
				rawTransfers[0].DecodedCustomPayload = nil
				rawTransfers[0].DecodedForwardPayload = nil
				if rawTransfers[0].Amount != c.Transfer.Amount.String() {
					t.Fatal("v3 source amount changed", rawTransfers[0].Amount)
				}
				rawTransfers[0].Amount = wantAmount
				expectedTransfer, _ := json.Marshal(&rawTransfers[0])
				actualTransfer, _ := json.Marshal(e.JettonTransfer)
				if !bytes.Equal(expectedTransfer, actualTransfer) {
					t.Fatal("full jetton transfer differs from v3 beyond amount")
				}
				if e.JettonTransfer.DecodedCustomPayload != nil || e.JettonTransfer.DecodedForwardPayload != nil {
					t.Fatal("unexpected enrichment")
				}
			})
		}
	}
}

func TestFullFixturePayloadAtEndpoint(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	hashes := rf.seedE0(t)
	// The oracle is the existing ton-index-go v3 model, serialized before the
	// webhook is built. Choose a captured transaction with body and account state.
	db := crud.DbClient{Pool: rf.pool}
	txs, _, err := db.QueryTransactions(models.TransactionsRequest{Hash: hashes}, models.RequestSettings{Timeout: 5 * time.Second, DefaultLimit: 100, MaxLimit: 100, NoAddressBook: true, NoMetadata: true})
	storeOK(t, err)
	var chosen *models.Transaction
	for i := range txs {
		tx := &txs[i]
		if tx.InMsg != nil && tx.InMsg.MessageContent != nil && (tx.AccountStateBefore.Balance != nil || tx.AccountStateAfter.Balance != nil) {
			chosen = tx
			break
		}
	}
	if chosen == nil {
		t.Fatal("fixture has no full transaction")
	}
	for _, m := range append([]*models.Message{chosen.InMsg}, chosen.OutMsgs...) {
		if m != nil {
			m.DecodedOpcode = nil
			if m.MessageContent != nil {
				m.MessageContent.Decoded = nil
			}
		}
	}
	want, err := json.Marshal(chosen)
	storeOK(t, err)
	received := make(chan receivedDelivery, 8)
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		received <- receivedDelivery{b, r.Header.Clone()}
		w.WriteHeader(204)
	})
	h := api.New(f.s, newAvailableReader(rf), api.Options{Network: domain.Mainnet, AllowHTTP: true, AllowPrivate: true})
	raw, _ := json.Marshal(map[string]any{"url": url, "event_type": "transactions", "start_mc_seqno": chosen.McSeqno, "addresses": []string{string(chosen.Account)}})
	status, result := apiCall(t, h, "POST", "/subscriptions", "alice", "full-payload", string(raw))
	if status != 201 {
		t.Fatal(status, string(result))
	}
	id := object(t, result)["subscription"].(map[string]any)["id"].(string)
	status, result = apiCall(t, h, "POST", "/subscriptions/"+id+"/resume", "alice", "", "")
	if status != 200 {
		t.Fatal(status, string(result))
	}
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: proxySender(t), Network: domain.Mainnet, ID: "full-payload", Enabled: func() bool { return true }})
	got := receive(t, received)
	stop()
	var batch delivery.Envelope
	storeOK(t, json.Unmarshal(got.Body, &batch))
	found := false
	for _, raw := range batch.Data.Events {
		var event struct {
			Transaction json.RawMessage `json:"transaction"`
		}
		storeOK(t, json.Unmarshal(raw, &event))
		var tx struct {
			Hash models.HashType `json:"hash"`
		}
		storeOK(t, json.Unmarshal(event.Transaction, &tx))
		if tx.Hash == chosen.Hash {
			found = true
			if !bytes.Equal(event.Transaction, want) {
				t.Fatal("endpoint payload differs from full v3 transaction")
			}
		}
	}
	if !found {
		t.Fatal("captured transaction missing from delivery")
	}
}
