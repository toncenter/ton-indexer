//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/contracttest"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/app"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/config"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/delivery"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
)

func mustAPI(t *testing.T, h http.Handler, method, path, key, body string, status int) []byte {
	t.Helper()
	code, b := apiCall(t, h, method, path, "alice", key, body)
	if code != status {
		t.Fatalf("%s %s: %d %s", method, path, code, b)
	}
	return b
}
func TestManagementAndImmutablePending(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	h := api.New(f.s, newAvailableReader(rf), api.Options{Network: domain.Mainnet, AllowHTTP: true, AllowPrivate: true, Sender: proxySender(t), DeliveryEnabled: func() bool { return true }})
	raw := `{"url":"http://endpoint/hook","event_type":"jetton_transfers","start_mc_seqno":100,"addresses":["` + string(fixtureAccount) + `","-1:` + strings.Repeat("00", 32) + `"]}`
	first := object(t, mustAPI(t, h, "POST", "/subscriptions", "create", raw, 201))
	sub := first["subscription"].(map[string]any)
	id := sub["id"].(string)
	path := "/subscriptions/" + id
	if sub["filters"].(map[string]any)["direction"] != "both" {
		t.Fatal(sub)
	}
	for _, filter := range []string{`{"in_msg_opcodes":[]}`, `{"direction":"invalid"}`, `{"jetton_masters":["bad"]}`, `{"direction":null}`} {
		mustAPI(t, h, "POST", "/subscriptions", "bad", strings.TrimSuffix(raw, "}")+`,"filters":`+filter+`}`, 400)
	}
	a := object(t, mustAPI(t, h, "GET", path+"/addresses?limit=1", "", "", 200))
	next := a["next"].(string)
	if a["addresses"].([]any)[0] != string(fixtureAccount) {
		t.Fatal(a)
	}
	b := object(t, mustAPI(t, h, "GET", path+"/addresses?after="+next, "", "", 200))
	if len(b["addresses"].([]any)) != 1 || b["next"] != nil || a["config_version"] != b["config_version"] {
		t.Fatal(b)
	}
	mustAPI(t, h, "GET", path+"/addresses/"+string(fixtureAccount), "", "", 200)
	mustAPI(t, h, "GET", path+"/addresses/0:"+strings.Repeat("FF", 32), "", "", 404)
	for _, route := range []struct{ method, suffix, body string }{{"PATCH", "", `{"description":"foreign"}`}, {"GET", "/addresses", ""}, {"GET", "/addresses/" + string(fixtureAccount), ""}, {"GET", "/logs", ""}, {"POST", "/rotate-secret", "{}"}, {"POST", "/test", "{}"}} {
		status, _ := apiCall(t, h, route.method, path+route.suffix, "bob", "key", route.body)
		if status != 404 {
			t.Fatal(route, status)
		}
	}
	mustAPI(t, h, "POST", path+"/resume", "", "", 200)
	desc := object(t, mustAPI(t, h, "PATCH", path, "desc", `{"description":"active description"}`, 200))
	if desc["subscription"].(map[string]any)["config_version"] != float64(1) {
		t.Fatal(desc)
	}
	mustAPI(t, h, "PATCH", path, "", `{"delivery_limits":{"max_events":500}}`, 409)
	claims, err := f.s.ClaimNetwork(f.ctx, "test", 1, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	g := claims[0].Guard
	p := pending(g, "immutable-jetton")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	attempt, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	mustAPI(t, h, "POST", path+"/pause", "", "", 200)
	patch := `{"filters":{"direction":"incoming","jetton_masters":[]},"delivery_limits":{"max_events":1},"url":"http://endpoint/changed"}`
	changed := mustAPI(t, h, "PATCH", path, "patch", patch, 200)
	boundary, _ := p.CursorTo.Encode()
	if object(t, changed)["effective_after_cursor"] != boundary {
		t.Fatal(string(changed))
	}
	mustAPI(t, h, "PATCH", path, "", `{"description":"later"}`, 200)
	if !bytes.Equal(changed, mustAPI(t, h, "PATCH", path, "patch", patch, 200)) {
		t.Fatal("PATCH replay recomputed response")
	}
	state, err := f.s.Get(f.ctx, "alice", id)
	storeOK(t, err)
	if state.Config.Description != "later" || state.Config.MaxBytes != 1048576 || state.Config.MaxEvents != 1 || state.Lease.Guard.LeaseToken == g.LeaseToken {
		t.Fatal(state)
	}
	if err = f.s.ApplyResult(f.ctx, g, attempt.ID, store.Result{StatusCode: 200}); !errors.Is(err, store.ErrStale) {
		t.Fatal("old URL ACK accepted", err)
	}
	var saved []byte
	storeOK(t, f.pool.QueryRow(f.ctx, "select body from pending_batches where subscription_id=$1::uuid", id).Scan(&saved))
	if !bytes.Equal(saved, p.Body) {
		t.Fatal("PATCH rewrote pending")
	}
	one := mustAPI(t, h, "POST", path+"/rotate-secret", "one", "", 200)
	two := mustAPI(t, h, "POST", path+"/rotate-secret", "two", "", 200)
	if bytes.Equal(one, two) || !bytes.Equal(one, mustAPI(t, h, "POST", path+"/rotate-secret", "one", "", 200)) {
		t.Fatal("rotation replay")
	}
	mustAPI(t, h, "POST", path+"/resume", "", "", 200)
	claims, err = f.s.ClaimNetwork(f.ctx, "new", 1, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	g = claims[0].Guard
	attempt, err = f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	if attempt.TargetURL != "http://endpoint/changed" || !bytes.Equal(attempt.Body, p.Body) || "whsec_"+base64.StdEncoding.EncodeToString(attempt.SigningSecret) != object(t, two)["secret"] {
		t.Fatal("retry did not use saved body/current endpoint and key")
	}
	storeOK(t, f.s.ApplyResult(f.ctx, g, attempt.ID, store.Result{StatusCode: 200}))
	logs := object(t, mustAPI(t, h, "GET", path+"/logs?limit=1&result=succeeded", "", "", 200))
	if len(logs["logs"].([]any)) != 1 || logs["next"] == nil {
		t.Fatal(logs)
	}
	token := logs["next"].(string)
	old := object(t, mustAPI(t, h, "GET", path+"/logs?result=succeeded&after="+token, "", "", 200))
	if old["logs"].([]any)[0].(map[string]any)["applied_to_state"] != false {
		t.Fatal("stale result hidden", old)
	}
	mustAPI(t, h, "GET", path+"/logs?result=failed&after="+token, "", "", 400)
	mustAPI(t, h, "GET", path+"/logs?result=oops", "", "", 400)
	mustAPI(t, h, "GET", path+"/logs?after="+next, "", "", 400)
	if strings.Contains(string(mustAPI(t, h, "GET", path+"/logs", "", "", 200)), "SigningSecret") {
		t.Fatal("secret leaked")
	}
}

func TestTestDeliveryAndSerialization(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	calls := make(chan receivedDelivery, 10)
	release := make(chan struct{})
	var block atomic.Bool
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		calls <- receivedDelivery{b, r.Header.Clone()}
		if block.Load() {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(413)
	})
	c := createCommand("alice", "test")
	c.Config.URL = url
	created, err := f.s.CreatePaused(f.ctx, c)
	storeOK(t, err)
	var enabled atomic.Bool
	enabled.Store(true)
	h := api.New(f.s, newAvailableReader(rf), api.Options{Network: domain.Mainnet, Sender: proxySender(t), DeliveryEnabled: enabled.Load})
	path := "/subscriptions/" + created.ID
	initial := f.get(t, created)
	response := mustAPI(t, h, "POST", path+"/test", "probe", "", 200)
	got := receive(t, calls)
	storeOK(t, contracttest.New(t).Webhook(got.Body, got.Header))
	if object(t, response)["http_status"] != float64(413) || object(t, got.Body)["type"] != "webhook.test" {
		t.Fatal(string(response), string(got.Body))
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(created.Secret, "whsec_"))
	storeOK(t, err)
	mac := hmac.New(sha256.New, key)
	mac.Write(append([]byte(got.Header.Get("webhook-id")+"."+got.Header.Get("webhook-timestamp")+"."), got.Body...))
	sig, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(got.Header.Get("webhook-signature"), "v1,"))
	storeOK(t, err)
	if !hmac.Equal(mac.Sum(nil), sig) {
		t.Fatal("test signature invalid")
	}
	if !bytes.Equal(response, mustAPI(t, h, "POST", path+"/test", "probe", "", 200)) || len(calls) != 0 {
		t.Fatal("test replay sent again")
	}
	state := f.get(t, created)
	if state.Cursor != initial.Cursor || state.StatusReason != initial.StatusReason || state.Pending != nil || state.FailingSince != nil || f.count(t, "select count(*) from delivery_log") != 0 {
		t.Fatal("test changed delivery state", state)
	}
	mustAPI(t, h, "POST", path+"/test", "too-fast", "", 429)
	enabled.Store(false)
	mustAPI(t, h, "POST", path+"/test", "disabled", "", 503)
	enabled.Store(true)
	storeOK(t, f.s.SetSuspended(f.ctx, "alice", true))
	mustAPI(t, h, "POST", path+"/test", "suspended", "", 403)
	storeOK(t, f.s.SetSuspended(f.ctx, "alice", false))
	g := f.active(t, created)
	p := pending(g, "real")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	a, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	mustAPI(t, h, "POST", path+"/test", "active", "", 409)
	mustAPI(t, h, "POST", path+"/pause", "", "", 200)
	mustAPI(t, h, "POST", path+"/test", "busy", "", 409)
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 503}))
	f.exec(t, "update subscription_tests set started_at=clock_timestamp()-interval '11 seconds'")
	block.Store(true)
	done := make(chan struct{})
	var testStatus int
	var testBody []byte
	go func() {
		defer close(done)
		testStatus, testBody = apiCall(t, h, "POST", path+"/test", "alice", "blocking", "")
	}()
	receive(t, calls)
	if object(t, mustAPI(t, h, "POST", path+"/test", "blocking", "", 200))["result"] != "unknown" {
		t.Fatal("unfinished test invented a result")
	}
	mustAPI(t, h, "POST", path+"/resume", "", "", 200)
	if _, err = f.s.ReserveAttempt(f.ctx, g, p.DeliveryID); !errors.Is(err, store.ErrNotDue) {
		t.Fatal("real delivery overlapped test", err)
	}
	close(release)
	<-done
	if testStatus != 200 || object(t, testBody)["http_status"] != float64(413) {
		t.Fatal(testStatus, string(testBody))
	}
	a, err = f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 200}))
	if f.get(t, created).Cursor != p.CursorTo {
		t.Fatal("test affected pending ACK")
	}
}

func adminCall(t *testing.T, h http.Handler, method, path, body string, status int) []byte {
	t.Helper()
	r := httptest.NewRequest(method, "http://private"+path, strings.NewReader(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != status {
		t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
	}
	return w.Body.Bytes()
}
func TestAdminAndOutbox(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "admin")
	h := api.NewAdmin(f.s)
	adminCall(t, h, "POST", "/admin/v1/owners/alice/suspend", "", 200)
	future := f.create(t, "future")
	if !f.get(t, c).Suspended || !f.get(t, future).Suspended {
		t.Fatal("suspension not inherited")
	}
	list := object(t, adminCall(t, h, "GET", "/admin/v1/subscriptions?owner=alice&status=paused&limit=1", "", 200))
	token := list["next"].(string)
	if list["subscriptions"].([]any)[0].(map[string]any)["owner"] != "alice" {
		t.Fatal(list)
	}
	adminCall(t, h, "GET", "/admin/v1/subscriptions?owner=bob&status=paused&after="+token, "", 400)
	next := object(t, adminCall(t, h, "GET", "/admin/v1/subscriptions?owner=alice&status=paused&after="+token, "", 200))
	if len(next["subscriptions"].([]any)) != 1 {
		t.Fatal(next)
	}
	adminCall(t, h, "POST", "/admin/v1/owners/alice/unsuspend", "", 200)
	if f.get(t, c).Suspended || f.get(t, c).Status != "paused" {
		t.Fatal("unsuspend changed status")
	}
	public := api.New(f.s, nil, api.Options{})
	r := httptest.NewRequest("POST", "http://public/admin/v1/owners/alice/suspend", nil)
	w := httptest.NewRecorder()
	public.ServeHTTP(w, r)
	if w.Code != 404 {
		t.Fatal("admin route on public handler")
	}
	adminCall(t, h, "DELETE", "/admin/v1/owners/alice", "", 204)
	adminCall(t, h, "DELETE", "/admin/v1/owners/alice", "", 204)
	if _, err := f.s.Get(f.ctx, "alice", c.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
	claim := object(t, adminCall(t, h, "POST", "/admin/v1/outbox/claim", `{"limit":64}`, 200))
	events := claim["events"].([]any)
	if len(events) < 6 {
		t.Fatal("deletion lost outbox", claim)
	}
	var acks []map[string]any
	for _, raw := range events {
		e := raw.(map[string]any)
		acks = append(acks, map[string]any{"id": e["id"], "claim_token": e["claim_token"]})
	}
	body, _ := json.Marshal(map[string]any{"events": acks})
	ack := adminCall(t, h, "POST", "/admin/v1/outbox/ack", string(body), 200)
	if !bytes.Equal(ack, adminCall(t, h, "POST", "/admin/v1/outbox/ack", string(body), 200)) {
		t.Fatal("outbox ACK not idempotent")
	}
	claim = object(t, adminCall(t, h, "POST", "/admin/v1/outbox/claim", "", 200))
	if len(claim["events"].([]any)) != 0 {
		t.Fatal(claim)
	}
}

func TestRetentionAndCleanup(t *testing.T) {
	f := newServiceFixture(t)
	paused := f.create(t, "paused")
	partial := f.create(t, "partial")
	completeSub := f.create(t, "complete")
	prepared := f.create(t, "prepared")
	g := f.active(t, prepared)
	p := pending(g, "retained")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	// A completed block 100 needs 101; a partial cursor still needs block 100.
	f.exec(t, `update delivery_state set cursor=jsonb_set(jsonb_set(cursor,'{mc_seqno}','100'),'{block_complete}','true') where subscription_id=$1::uuid`, completeSub.ID)
	raw, _ := json.Marshal(map[string]any{"version": 1, "network": "mainnet", "event_type": "transactions", "mc_seqno": 100, "block_complete": false, "lt": 1, "hash": make([]byte, 32)})
	f.exec(t, `update delivery_state set cursor=$2 where subscription_id=$1::uuid`, partial.ID, raw)
	storeOK(t, f.s.SetSuspended(f.ctx, "alice", true))
	_, err := f.s.CheckRetention(f.ctx, domain.Mainnet, 101, 200, 10, "")
	storeOK(t, err)
	if f.get(t, paused).Status != "expired" || f.get(t, partial).Status != "expired" || f.get(t, completeSub).Status != "paused" || f.get(t, prepared).Status != "active" || f.get(t, prepared).Pending == nil {
		t.Fatal("wrong expiry boundary")
	}
	if f.count(t, "select count(*) from outbox where kind='retention_at_risk'") != 2 {
		t.Fatal("missing warning")
	}
	_, err = f.s.CheckRetention(f.ctx, domain.Mainnet, 101, 200, 10, "")
	storeOK(t, err)
	if f.count(t, "select count(*) from outbox where kind='retention_at_risk'") != 2 {
		t.Fatal("repeated warning")
	}
	f.exec(t, "update delivery_state set last_retention_warning_at=clock_timestamp()-interval '2 hours'")
	_, err = f.s.CheckRetention(f.ctx, domain.Mainnet, 200, 201, 10, "")
	storeOK(t, err)
	if f.get(t, prepared).Pending == nil || f.get(t, prepared).Status != "active" {
		t.Fatal("pending expired")
	}
	storeOK(t, f.s.SetSuspended(f.ctx, "alice", false))
	a, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 200}))
	_, err = f.s.CheckRetention(f.ctx, domain.Mainnet, 200, 201, 10, "")
	storeOK(t, err)
	if f.get(t, prepared).Status != "active" {
		t.Fatal("the sweep expired a subscription that a worker holds")
	}
	storeOK(t, f.s.Release(f.ctx, g))
	_, err = f.s.CheckRetention(f.ctx, domain.Mainnet, 200, 201, 10, "")
	storeOK(t, err)
	if f.get(t, prepared).Status != "expired" {
		t.Fatal("next range did not expire after ACK")
	}
	// Cleanup never removes unacknowledged notifications.
	f.exec(t, `insert into outbox(owner,kind,payload) values('alice','status_changed','{"keep":true}')`)
	f.exec(t, "update delivery_log set attempted_at=clock_timestamp()-interval '8 days'")
	f.exec(t, "update idempotency_keys set expires_at=clock_timestamp()-interval '1 second'")
	f.exec(t, "update outbox set claim_token=uuidv7(),claim_until=clock_timestamp(),acked_at=clock_timestamp()-interval '8 days' where kind='subscription_created'")
	storeOK(t, f.s.Cleanup(f.ctx))
	if f.count(t, "select count(*) from delivery_log") != 0 || f.count(t, "select count(*) from idempotency_keys") != 0 || f.count(t, "select count(*) from outbox where kind='subscription_created'") != 0 || f.count(t, `select count(*) from outbox where payload @> '{"keep":true}'`) != 1 {
		t.Fatal("unsafe or missing cleanup")
	}
}

type countedJettons struct {
	source.JettonReader
	opens   atomic.Int32
	offline atomic.Bool
}

func (r *countedJettons) Open(ctx context.Context, n domain.Network, e domain.EventType, l source.Limits) (source.JettonSession, error) {
	r.opens.Add(1)
	if r.offline.Load() {
		return nil, errors.New("fixture jetton source offline")
	}
	return r.JettonReader.Open(ctx, n, e, l)
}

func TestJettonWorkerDelayedReceiptAnd413Recovery(t *testing.T) {
	f := newServiceFixture(t)
	rf, c, jr, _ := fullJetton(t, "standalone")
	// Synthetic publication schedule for a complete captured chain; no fixture
	// bytes/hashes are invented. Receiver is published only after sender was read.
	rf.exec(t, "update messages set mc_seqno=100 where tx_hash=$1::text::tonhash", string(c.Sender.Hash))
	rf.exec(t, "update transactions set mc_block_seqno=100 where hash=$1::text::tonhash", string(c.Sender.Hash))
	rf.exec(t, "update jetton_transfers set mc_seqno=100")
	rf.exec(t, "delete from messages where tx_hash=$1::text::tonhash", string(c.Receiver.Hash))
	rf.exec(t, "delete from transactions where hash=$1::text::tonhash", string(c.Receiver.Hash))
	rf.exec(t, "update _ton_indexer_progress set finalized_mc_seqno=100")
	reader := newAvailableReader(rf)
	jettons := &countedJettons{JettonReader: jr}
	failed := make(chan receivedDelivery, 5)
	success := make(chan receivedDelivery, 5)
	oldURL := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		failed <- receivedDelivery{b, r.Header.Clone()}
		w.WriteHeader(413)
	})
	newURL := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		success <- receivedDelivery{b, r.Header.Clone()}
		w.WriteHeader(204)
	})
	h := api.New(f.s, reader, api.Options{Network: domain.Mainnet, AllowHTTP: true, AllowPrivate: true})
	input := map[string]any{"url": oldURL, "event_type": "jetton_transfers", "start_mc_seqno": 100, "addresses": []string{string(c.Transfer.Source), string(c.Transfer.Destination)}, "filters": map[string]any{"direction": "both", "jetton_masters": []string{string(c.Transfer.Master)}}}
	raw, _ := json.Marshal(input)
	created := object(t, mustAPI(t, h, "POST", "/subscriptions", "live", string(raw), 201))["subscription"].(map[string]any)
	id := created["id"].(string)
	path := "/subscriptions/" + id
	mustAPI(t, h, "POST", path+"/resume", "", "", 200)
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: reader, Jettons: jettons, Sender: proxySender(t), Network: domain.Mainnet, ID: "jettons", Enabled: func() bool { return true }})
	eventually(t, func() bool { return jettons.opens.Load() >= 2 })
	state, err := f.s.Get(f.ctx, "alice", id)
	storeOK(t, err)
	if len(failed) != 0 || state.Pending != nil || state.BlockedReason != "" {
		t.Fatal("sender produced an early webhook or blocked subscription", state)
	}
	rf.exec(t, "insert into transactions select * from json_populate_record(null::transactions,$1::json)", string(c.Row["receiver"]))
	var messages []json.RawMessage
	storeOK(t, json.Unmarshal(c.Row["receiver_messages"], &messages))
	for _, m := range messages {
		rf.exec(t, "insert into messages select * from json_populate_record(null::messages,$1::json)", string(m))
	}
	rf.exec(t, "update transactions set mc_block_seqno=103 where hash=$1::text::tonhash", string(c.Receiver.Hash))
	rf.exec(t, "update messages set mc_seqno=103 where tx_hash=$1::text::tonhash", string(c.Receiver.Hash))
	rf.exec(t, "update _ton_indexer_progress set finalized_mc_seqno=103")
	first := receive(t, failed)
	storeOK(t, contracttest.New(t).Webhook(first.Body, first.Header))
	if err := contracttest.New(t).Schema("WebhookBody", bytes.Replace(first.Body, []byte(`"stream":"jetton_transfers"`), []byte(`"stream":"transactions"`), 1)); err == nil {
		t.Fatal("schema accepted jetton events in transaction stream")
	}
	eventually(t, func() bool {
		s, e := f.s.Get(f.ctx, "alice", id)
		return e == nil && s.StatusReason == "payload_too_large"
	})
	var batch delivery.Envelope
	storeOK(t, json.Unmarshal(first.Body, &batch))
	if batch.Data.Stream != domain.JettonTransfers || len(batch.Data.Events) != 1 {
		t.Fatal(string(first.Body))
	}
	var event struct {
		MCSeqno          int32    `json:"mc_seqno"`
		MatchedAddresses []string `json:"matched_addresses"`
		JettonTransfer   struct {
			Amount string `json:"amount"`
		} `json:"jetton_transfer"`
		SenderTransaction struct {
			Hash    string `json:"hash"`
			McSeqno int32  `json:"mc_block_seqno"`
		} `json:"sender_transaction"`
		ReceiverTransaction struct {
			Hash  string `json:"hash"`
			InMsg struct {
				MessageContent json.RawMessage `json:"message_content"`
			} `json:"in_msg"`
		} `json:"receiver_transaction"`
	}
	storeOK(t, json.Unmarshal(batch.Data.Events[0], &event))
	if event.MCSeqno != 103 || event.SenderTransaction.McSeqno != 100 || len(event.MatchedAddresses) != 2 || event.SenderTransaction.Hash != string(c.Sender.Hash) || event.ReceiverTransaction.Hash != string(c.Receiver.Hash) || event.ReceiverTransaction.InMsg.MessageContent == nil {
		t.Fatal("incomplete/wrong jetton event", event)
	}
	var fields map[string]json.RawMessage
	storeOK(t, json.Unmarshal(batch.Data.Events[0], &fields))
	if _, present := fields["receipt"]; present || event.JettonTransfer.Amount == "" {
		t.Fatal("unexpected jetton payload shape", string(batch.Data.Events[0]))
	}
	// A new catch-up subscription must materialize exactly the same event.
	input["url"] = newURL
	raw, _ = json.Marshal(input)
	historical := object(t, mustAPI(t, h, "POST", "/subscriptions", "catchup", string(raw), 201))["subscription"].(map[string]any)
	mustAPI(t, h, "POST", "/subscriptions/"+historical["id"].(string)+"/resume", "", "", 200)
	historicalDelivery := receive(t, success)
	var historicalBatch delivery.Envelope
	storeOK(t, json.Unmarshal(historicalDelivery.Body, &historicalBatch))
	if len(historicalBatch.Data.Events) != 1 || !bytes.Equal(batch.Data.Events[0], historicalBatch.Data.Events[0]) {
		t.Fatal("live/catchup event mismatch")
	}
	// Changing filters/addresses/limits cannot rewrite an existing 413 batch.
	patch, _ := json.Marshal(map[string]any{"url": newURL, "filters": map[string]any{"direction": "outgoing", "jetton_masters": []string{string(fixtureAccount)}}, "delivery_limits": map[string]int{"max_events": 1, "max_bytes": 1024}})
	mustAPI(t, h, "PATCH", path, "", string(patch), 200)
	mustAPI(t, h, "PATCH", path+"/addresses", "", `{"remove":["`+string(c.Transfer.Source)+`","`+string(c.Transfer.Destination)+`"]}`, 200)
	// Source disappears before retry. Stored bytes remain sufficient.
	reader.offline.Store(true)
	jettons.offline.Store(true)
	mustAPI(t, h, "POST", path+"/resume", "", "", 200)
	retry := receive(t, success)
	if !bytes.Equal(retry.Body, first.Body) || retry.Header.Get("webhook-id") != first.Header.Get("webhook-id") {
		t.Fatal("413 recovery rebuilt batch")
	}
	eventually(t, func() bool {
		s, e := f.s.Get(f.ctx, "alice", id)
		return e == nil && s.Pending == nil && s.Cursor.MCSeqno == 103 && s.Cursor.BlockComplete
	})
	stop()
	logs := object(t, mustAPI(t, h, "GET", path+"/logs?result=failed", "", "", 200))
	if len(logs["logs"].([]any)) != 1 || logs["logs"].([]any)[0].(map[string]any)["http_status"] != float64(413) {
		t.Fatal(logs)
	}
}

func TestJettonSourceLossPausesWithoutSkipping(t *testing.T) {
	f := newServiceFixture(t)
	rf, c, jr, _ := fullJetton(t, "hot")
	// The receiver is still retained, while its mandatory sender context is not.
	rf.exec(t, "update transactions set mc_block_seqno=mc_block_seqno-1 where hash=$1::text::tonhash", string(c.Sender.Hash))
	rf.exec(t, "update messages set mc_seqno=mc_seqno-1 where tx_hash=$1::text::tonhash", string(c.Sender.Hash))
	rf.exec(t, "update jetton_transfers set mc_seqno=mc_seqno-1")
	rf.exec(t, "update _ton_hot_cold_split set seqno=$1", c.Receiver.MC)
	input := createCommand("alice", "lost")
	input.EventType = domain.JettonTransfers
	input.StartMCSeqno = c.Receiver.MC
	input.Addresses = []string{string(c.Transfer.Destination)}
	input.Config.Filters = json.RawMessage(`{"direction":"incoming","jetton_masters":[]}`)
	sub, err := f.s.CreatePaused(f.ctx, input)
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(sub))
	storeOK(t, err)
	jettons := &countedJettons{JettonReader: jr}
	jettons.offline.Store(true)
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Jettons: jettons, Sender: proxySender(t), Network: domain.Mainnet, ID: "loss", Enabled: func() bool { return true }})
	eventually(t, func() bool { return f.get(t, sub).BlockedReason == "source_not_ready" })
	jettons.offline.Store(false)
	eventually(t, func() bool { return f.get(t, sub).StatusReason == "source_data_unavailable" })
	stop()
	s := f.get(t, sub)
	if s.Status != "paused" || s.BlockedReason != "" || s.Cursor != jettonStart(c.Receiver.MC) || s.Pending != nil || f.count(t, "select count(*) from delivery_log") != 0 || f.count(t, "select count(*) from outbox where kind='source_blocked'") != 1 {
		t.Fatal("lost dependency was skipped or reported as history expiry", s)
	}
}

func TestRuntimeAdminPortAndRetentionMonitor(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	rf.useHot(t)
	c := f.create(t, "monitor")
	storeOK(t, f.s.SetSuspended(f.ctx, "alice", true))
	reader := newAvailableReader(rf)
	reader.offline.Store(true)
	// Paused and suspended subscriptions are not claimed by the delivery loop.
	// Only the independent monitor can notice their lost next block.
	rf.exec(t, "update _ton_hot_cold_split set seqno=102")
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: reader, Sender: proxySender(t), Network: domain.Mainnet, ID: "monitor", RetentionWarningBlocks: 10, Enabled: func() bool { return true }})
	eventually(t, func() bool { return reader.opens.Load() > 0 })
	if f.get(t, c).Status != "paused" {
		t.Fatal("source outage caused expiry")
	}
	reader.offline.Store(false)
	eventually(t, func() bool { return f.get(t, c).Status == "expired" })
	stop()
	freePort := func() string {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		storeOK(t, e)
		addr := l.Addr().String()
		l.Close()
		return addr
	}
	public, private, metrics := freePort(), freePort(), freePort()
	cfg := config.Config{Role: "api", Network: domain.Mainnet, ServiceDSN: f.pool.Config().ConnString(), SourceDSN: rf.pool.Config().ConnString(), StateDSN: rf.state.pool.Config().ConnString(), EncryptionKey: f.key, EgressProxyURL: "http://" + testAddress("PROXY", "18475"), Listen: public, AdminListen: private, MetricsListen: metrics, DependencyTimeout: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx, cfg) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			storeOK(t, err)
		case <-time.After(6 * time.Second):
			t.Error("runtime failed to stop")
		}
	})
	client := &http.Client{Timeout: time.Second}
	eventually(t, func() bool {
		r, e := client.Get("http://" + public + "/readyz")
		if e != nil {
			return false
		}
		defer r.Body.Close()
		return r.StatusCode == 200
	})
	for _, check := range []struct {
		addr, path string
		code       int
	}{{public, "/admin/v1/subscriptions", 404}, {private, "/admin/v1/subscriptions?owner=alice&status=expired", 200}, {private, "/api/webhooks/v1/subscriptions", 404}, {public, "/metrics", 404}, {private, "/metrics", 404}, {metrics, "/metrics", 200}, {metrics, "/admin/v1/subscriptions", 404}} {
		response, err := client.Get("http://" + check.addr + check.path)
		storeOK(t, err)
		raw, _ := io.ReadAll(response.Body)
		response.Body.Close()
		if response.StatusCode != check.code {
			t.Fatal(check, string(raw))
		}
		if check.code == 200 && check.addr == private && len(object(t, raw)["subscriptions"].([]any)) != 1 {
			t.Fatal(string(raw))
		}
	}
}
