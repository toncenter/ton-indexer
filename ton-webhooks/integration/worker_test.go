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
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/app"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/config"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/contracttest"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/database"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/delivery"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type availableReader struct {
	source.Reader
	offline atomic.Bool
	opens   atomic.Int32
}

func (r *availableReader) Open(ctx context.Context, n domain.Network, e domain.EventType, l source.Limits) (source.Session, error) {
	r.opens.Add(1)
	if r.offline.Load() {
		return nil, errors.New("fixture source offline")
	}
	return r.Reader.Open(ctx, n, e, l)
}
func newAvailableReader(f *readerFixture) *availableReader {
	return &availableReader{Reader: &source.TransactionsReader{Pool: f.pool, Network: domain.Mainnet}}
}
func apiCall(t *testing.T, h http.Handler, method, path, owner, key, body string) (int, []byte) {
	t.Helper()
	r := httptest.NewRequest(method, "http://api/api/webhooks/v1"+path, strings.NewReader(body))
	if owner != "" {
		r.Header.Set("X-Owner-Id", owner)
		r.Header.Set("X-Max-Webhook-Subscriptions", "10")
		r.Header.Set("X-Max-Webhook-Addresses", "10")
	}
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	validator := contracttest.New(t)
	if err := validator.Response(r, w.Code, w.Body.Bytes()); err != nil {
		t.Fatalf("%s %s response violates OpenAPI: %v", method, path, err)
	}
	if w.Code < 300 && body != "" {
		if err := validator.Request(r, []byte(body)); err != nil {
			t.Fatalf("accepted %s %s request violates OpenAPI: %v", method, path, err)
		}
	}
	return w.Code, w.Body.Bytes()
}
func object(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var out map[string]any
	storeOK(t, json.Unmarshal(raw, &out))
	return out
}
func TestAPILifecycleAndStableIdempotency(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	reader := newAvailableReader(rf)
	h := api.New(f.s, reader, api.Options{Network: domain.Mainnet, AllowHTTP: true, AllowPrivate: true})
	raw := `{"url":"http://endpoint/webhook","event_type":"transactions","addresses":["` + string(fixtureAccount) + `"],"filters":{"in_msg_opcodes":["0xA","0x0000000a"]},"start_mc_seqno":"latest"}`
	status, first := apiCall(t, h, "POST", "/subscriptions", "alice", "create", raw)
	if status != 201 {
		t.Fatal(status, string(first))
	}
	created := object(t, first)
	s := created["subscription"].(map[string]any)
	id := s["id"].(string)
	if s["start_mc_seqno"] != float64(104) || s["status"] != "paused" || s["address_count"] != float64(1) || created["secret"] == nil {
		t.Fatal(s)
	}
	reader.offline.Store(true)
	opens := reader.opens.Load()
	status, replay := apiCall(t, h, "POST", "/subscriptions", "alice", "create", raw)
	if status != 201 || !bytes.Equal(first, replay) || reader.opens.Load() != opens {
		t.Fatal("create replay consulted source or changed response", status, string(replay))
	}
	status, b := apiCall(t, h, "POST", "/subscriptions", "alice", "create", strings.Replace(raw, "latest", "100", 1))
	if status != 400 {
		t.Fatal("numeric string accepted", status, string(b))
	}
	status, b = apiCall(t, h, "POST", "/subscriptions", "alice", "new", raw)
	if status != 503 {
		t.Fatal(status, string(b))
	}
	status, b = apiCall(t, h, "GET", "/subscriptions/"+id, "bob", "", "")
	if status != 404 {
		t.Fatal("cross-owner access", status, string(b))
	}
	status, b = apiCall(t, h, "GET", "/subscriptions", "", "", "")
	if status != 401 {
		t.Fatal(status, string(b))
	}
	status, b = apiCall(t, h, "GET", "/subscriptions/"+id, "alice", "", "")
	if status != 200 {
		t.Fatal(status, string(b))
	}
	if object(t, b)["delivery"].(map[string]any)["head"] != nil || strings.Contains(string(b), "secret") || strings.Contains(string(b), "lease_token") {
		t.Fatal("resource leaks internals/pretends source is ready", string(b))
	}
	reader.offline.Store(false)
	status, b = apiCall(t, h, "PATCH", "/subscriptions/"+id+"/addresses", "alice", "patch", `{"remove":["`+string(fixtureAccount)+`"]}`)
	if status != 200 || object(t, b)["removed"] != float64(1) {
		t.Fatal(status, string(b))
	}
	patchResponse := bytes.Clone(b)
	status, b = apiCall(t, h, "POST", "/subscriptions/"+id+"/resume", "alice", "resume", "")
	if status != 200 || object(t, b)["start_mc_seqno"] != float64(104) {
		t.Fatal(status, string(b))
	}
	resumeResponse := bytes.Clone(b)
	// Address changes are accepted in active; a no-op keeps the version.
	status, b = apiCall(t, h, "PATCH", "/subscriptions/"+id+"/addresses", "alice", "", `{"add":[]}`)
	if status != 200 || object(t, b)["added"] != float64(0) || object(t, b)["config_version"] != object(t, patchResponse)["config_version"] {
		t.Fatal("active no-op address change", status, string(b))
	}
	status, b = apiCall(t, h, "PATCH", "/subscriptions/"+id+"/addresses", "alice", "patch", `{"remove":["`+string(fixtureAccount)+`"]}`)
	if status != 200 || !bytes.Equal(patchResponse, b) {
		t.Fatal("idempotent mutation changed boundary/counts", status, string(b))
	}
	status, b = apiCall(t, h, "POST", "/subscriptions/"+id+"/pause", "alice", "", `{}`)
	if status != 200 || object(t, b)["status"] != "paused" {
		t.Fatal(status, string(b))
	}
	reader.offline.Store(true)
	opens = reader.opens.Load()
	status, b = apiCall(t, h, "POST", "/subscriptions/"+id+"/resume", "alice", "resume", "")
	if status != 200 || !bytes.Equal(b, resumeResponse) || reader.opens.Load() != opens {
		t.Fatal("resume replay consulted source or changed response", status, string(b))
	}
	reader.offline.Store(false)
	for _, start := range []string{`null`, `"100"`, `100.5`, `{}`, `"earliest"`, `105`} {
		candidate := strings.Replace(raw, `"latest"`, start, 1)
		status, b = apiCall(t, h, "POST", "/subscriptions", "alice", "bad-"+start, candidate)
		if status != 400 {
			t.Fatal(start, status, string(b))
		}
	}
	status, b = apiCall(t, h, "POST", "/subscriptions", "alice", "old", strings.Replace(raw, `"latest"`, `99`, 1))
	if status != 409 || object(t, b)["error"].(map[string]any)["code"] != "start_too_old" {
		t.Fatal(status, string(b))
	}
	status, b = apiCall(t, h, "POST", "/subscriptions", "alice", "numeric", strings.Replace(raw, `"latest"`, `100`, 1))
	if status != 201 || object(t, b)["subscription"].(map[string]any)["start_mc_seqno"] != float64(100) {
		t.Fatal(status, string(b))
	}
	status, b = apiCall(t, h, "GET", "/subscriptions?limit=1", "alice", "", "")
	if status != 200 {
		t.Fatal(status, string(b))
	}
	list := object(t, b)
	token := list["next"].(string)
	if len(list["subscriptions"].([]any)) != 1 {
		t.Fatal(list)
	}
	status, b = apiCall(t, h, "GET", "/subscriptions?after="+token, "bob", "", "")
	if status != 400 {
		t.Fatal("pagination token crossed owner", status, string(b))
	}
	status, b = apiCall(t, h, "GET", "/subscriptions?after="+token, "alice", "", "")
	if status != 200 || len(object(t, b)["subscriptions"].([]any)) != 1 {
		t.Fatal(status, string(b))
	}
	for n := 0; n < 2; n++ {
		status, b = apiCall(t, h, "DELETE", "/subscriptions/"+id, "alice", "", "")
		if status != 204 {
			t.Fatal(status, string(b))
		}
	}
}

type receivedDelivery struct {
	Body   []byte
	Header http.Header
}

func realEndpoint(t *testing.T, handler func(http.ResponseWriter, *http.Request)) string {
	t.Helper()
	server := httptest.NewUnstartedServer(http.HandlerFunc(handler))
	_ = server.Listener.Close()
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	storeOK(t, err)
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)
	host := "host.docker.internal"
	if os.Getenv("WEBHOOKS_TEST_CONTAINER") == "1" {
		host = "ton-webhooks-tests"
	}
	return "http://" + net.JoinHostPort(host, strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)) + "/webhook"
}
func proxySender(t *testing.T) *delivery.HTTP {
	t.Helper()
	host := testAddress("PROXY", "18475")
	sender, err := delivery.NewHTTP("http://" + host)
	storeOK(t, err)
	t.Cleanup(sender.Close)
	return sender
}
func receive(t *testing.T, ch <-chan receivedDelivery) receivedDelivery {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(8 * time.Second):
		t.Fatal("endpoint did not receive delivery")
		return receivedDelivery{}
	}
}
func eventually(t *testing.T, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("state transition did not complete")
}
func runWorker(t *testing.T, w *worker.Worker) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	var stopped atomic.Bool
	stop := func() {
		if stopped.Swap(true) {
			return
		}
		cancel()
		select {
		case err := <-done:
			storeOK(t, err)
		case <-time.After(25 * time.Second):
			t.Error("worker failed to drain HTTP and ACK before stopping")
		}
	}
	t.Cleanup(stop)
	return stop
}

type crashSender struct {
	delivery.Sender
	cancel context.CancelFunc
}

func (s crashSender) Send(ctx context.Context, a store.Attempt) (store.Result, error) {
	_, _ = s.Sender.Send(ctx, a)
	s.cancel()
	// Model losing the HTTP result on a hard crash, not graceful SIGTERM.
	return store.Result{}, context.Canceled
}

func TestWorkerHTTPThenCrashReplaysPendingWithoutSource(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	reader := newAvailableReader(rf)
	received := make(chan receivedDelivery, 16)
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		received <- receivedDelivery{body, r.Header.Clone()}
		w.WriteHeader(204)
	})
	c := createCommand("alice", "crash")
	c.Config.URL = url
	c.Config.MaxEvents = 2
	created, err := f.s.CreatePaused(f.ctx, c)
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(created))
	storeOK(t, err)
	sender := proxySender(t)
	ctx, cancel := context.WithCancel(f.ctx)
	w := &worker.Worker{Store: f.s, Reader: reader, Sender: crashSender{sender, cancel}, Network: domain.Mainnet, ID: "before-crash", Enabled: func() bool { return true }}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	first := receive(t, received)
	storeOK(t, contracttest.New(t).Webhook(first.Body, first.Header))
	select {
	case err := <-done:
		storeOK(t, err)
	case <-time.After(6 * time.Second):
		t.Fatal("crashed worker did not exit")
	}
	state := f.get(t, created)
	if state.Cursor != complete(99) || state.Pending == nil {
		t.Fatal("crash incorrectly acknowledged", state)
	}
	var stored []byte
	storeOK(t, f.pool.QueryRow(f.ctx, "select body from pending_batches where subscription_id=$1::uuid", created.ID).Scan(&stored))
	if !bytes.Equal(stored, first.Body) {
		t.Fatal("HTTP bytes differ from committed pending")
	}
	// The outcome of the first request is unknown, so its reservation stays
	// open and the next worker waits for it. Let those 15 seconds pass.
	f.exec(t, "update delivery_log set reserved_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid and completed_at is null", created.ID)
	reader.offline.Store(true)
	opens := reader.opens.Load()
	w = &worker.Worker{Store: f.s, Reader: reader, Sender: sender, Network: domain.Mainnet, ID: "after-crash", Enabled: func() bool { return true }}
	stop := runWorker(t, w)
	second := receive(t, received)
	if !bytes.Equal(first.Body, second.Body) || first.Header.Get("webhook-id") != second.Header.Get("webhook-id") {
		t.Fatal("retry changed persisted bytes/ID")
	}
	// At the time of the pending request no source read is needed.
	if reader.opens.Load() != opens {
		t.Fatal("source read before pending delivery")
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(created.Secret, "whsec_"))
	storeOK(t, err)
	sig, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(second.Header.Get("webhook-signature"), "v1,"))
	storeOK(t, err)
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(append([]byte(second.Header.Get("webhook-id")+"."+second.Header.Get("webhook-timestamp")+"."), second.Body...))
	if !hmac.Equal(mac.Sum(nil), sig) {
		t.Fatal("endpoint signature invalid")
	}
	eventually(t, func() bool { return f.get(t, created).Pending == nil })
	ack := f.get(t, created).Cursor
	if ack.BlockComplete || ack.MCSeqno != 100 || ack.LT != 1000 {
		t.Fatal("wrong partial ACK", ack)
	}
	reader.offline.Store(false)
	third := receive(t, received)
	var batch delivery.Envelope
	storeOK(t, json.Unmarshal(third.Body, &batch))
	from, _ := ack.Encode()
	if batch.Data.FromCursor != from {
		t.Fatal("next batch did not continue at ACK", batch.Data)
	}
	stop()
}

func TestRetryPausesAndFreshFailureDeadline(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	reader := newAvailableReader(rf)
	received := make(chan receivedDelivery, 16)
	var status atomic.Int32
	status.Store(503)
	release := make(chan struct{})
	var hold atomic.Bool
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		received <- receivedDelivery{b, r.Header.Clone()}
		if hold.Load() {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(int(status.Load()))
	})
	c := createCommand("alice", "retry")
	c.Config.URL = url
	created, err := f.s.CreatePaused(f.ctx, c)
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(created))
	storeOK(t, err)
	w := &worker.Worker{Store: f.s, Reader: reader, Sender: proxySender(t), Network: domain.Mainnet, ID: "retry", Enabled: func() bool { return true }}
	stop := runWorker(t, w)
	first := receive(t, received)
	eventually(t, func() bool {
		s := f.get(t, created)
		return s.FailingSince != nil && s.Pending != nil && s.Pending.NextAttemptAt != nil
	})
	p := f.get(t, created).Pending
	if p.NextAttemptAt.Before(time.Now().Add(110 * time.Second)) {
		t.Fatal("Retry-After ignored", p)
	}
	status.Store(413)
	f.exec(t, "update pending_batches set next_attempt_at=clock_timestamp() where subscription_id=$1::uuid", created.ID)
	second := receive(t, received)
	if !bytes.Equal(first.Body, second.Body) {
		t.Fatal("retry repacked payload")
	}
	eventually(t, func() bool { return f.get(t, created).StatusReason == "payload_too_large" })
	if f.get(t, created).Pending == nil {
		t.Fatal("413 lost pending")
	}
	status.Store(204)
	hold.Store(true)
	h := api.New(f.s, reader, api.Options{Network: domain.Mainnet, AllowHTTP: true, AllowPrivate: true})
	code, raw := apiCall(t, h, "PATCH", "/subscriptions/"+created.ID+"/addresses", "alice", "pending-addresses", `{"remove":["`+string(fixtureAccount)+`"]}`)
	expected, _ := f.get(t, created).Pending.CursorTo.Encode()
	if code != 200 || object(t, raw)["effective_after_cursor"] != expected {
		t.Fatal("PATCH did not use prepared boundary", code, string(raw))
	}
	reader.offline.Store(true)
	opens := reader.opens.Load()
	code, raw = apiCall(t, h, "POST", "/subscriptions/"+created.ID+"/resume", "alice", "", "")
	if code != 200 || reader.opens.Load() != opens {
		t.Fatal("resume with pending consulted unavailable source", code, string(raw))
	}
	receive(t, received)
	f.exec(t, "update delivery_state set failing_since=clock_timestamp()-interval '24 hours 1 second' where subscription_id=$1::uuid", created.ID)
	time.Sleep(1100 * time.Millisecond)
	if f.get(t, created).Status != "active" {
		t.Fatal("paused without a fresh endpoint failure")
	}
	close(release)
	eventually(t, func() bool { return f.get(t, created).Pending == nil })
	if f.get(t, created).Status != "active" {
		t.Fatal("successful recovery incorrectly paused")
	}
	stop()
}

func TestRealProxyBlocksPrivateTargets(t *testing.T) {
	sender := proxySender(t)
	for _, url := range []string{"http://127.0.0.1:8080/hook", "https://127.0.0.1:8080/hook"} {
		result, err := sender.Send(context.Background(), store.Attempt{DeliveryID: "private", TargetURL: url, Body: []byte(`{}`), SigningSecret: make([]byte, 32)})
		storeOK(t, err)
		if result.ErrorCode != "blocked" || result.StatusCode != 0 {
			t.Fatal(url, result)
		}
	}
}

func TestRuntimeStartsWithSourceOffline(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "startup")
	g := f.active(t, c)
	received := make(chan receivedDelivery, 2)
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		received <- receivedDelivery{b, r.Header.Clone()}
		w.WriteHeader(204)
	})
	f.exec(t, "update subscriptions set url=$2 where id=$1::uuid", c.ID, url)
	p := pending(g, "startup")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	storeOK(t, f.s.Release(f.ctx, g))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	storeOK(t, err)
	addr := listener.Addr().String()
	_ = listener.Close()
	proxy := "http://" + testAddress("PROXY", "18475")
	cfg := config.Config{Role: "worker", Network: domain.Mainnet, ServiceDSN: f.pool.Config().ConnString(), SourceDSN: "postgres://nobody:unused@127.0.0.1:1/offline?sslmode=disable", EncryptionKey: f.key, EgressProxyURL: proxy, DeliveryEnabled: true, Listen: addr, DependencyTimeout: time.Second}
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
	got := receive(t, received)
	if !bytes.Equal(got.Body, p.Body) {
		t.Fatal("startup changed pending")
	}
	eventually(t, func() bool { return f.get(t, c).Pending == nil })
	response, err := http.Get("http://" + addr + "/readyz")
	storeOK(t, err)
	defer response.Body.Close()
	if response.StatusCode != 200 {
		t.Fatal("runtime not ready without source")
	}
}

func TestSourceStateAndScopeGuards(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "source")
	g := f.active(t, c)
	storeOK(t, f.s.SourceState(f.ctx, g, "source_not_ready"))
	storeOK(t, f.s.SourceState(f.ctx, g, "source_not_ready"))
	if f.count(t, "select count(*) from outbox where kind='source_blocked' and payload->>'reason'='source_not_ready'") != 1 || f.count(t, "select count(*) from outbox where kind='source_not_ready'") != 0 {
		t.Fatal("wrong source event name, reason or duplicate transition")
	}
	storeOK(t, f.s.SourceState(f.ctx, g, ""))
	storeOK(t, f.s.SourceState(f.ctx, g, ""))
	if f.get(t, c).BlockedReason != "" || f.count(t, "select count(*) from outbox where kind='source_ready'") != 1 {
		t.Fatal("source remained blocked")
	}
	stale := g
	stale.ConfigVersion++
	if err := f.s.SourceState(f.ctx, stale, "history_unavailable"); !errors.Is(err, store.ErrStale) {
		t.Fatal(err)
	}
	storeOK(t, f.s.SourceState(f.ctx, g, "history_unavailable"))
	if f.get(t, c).Status != "expired" || f.get(t, c).Cursor != complete(99) {
		t.Fatal("retention moved cursor")
	}
	for _, scope := range []struct {
		network domain.Network
		stream  domain.EventType
	}{{domain.Testnet, domain.Transactions}, {domain.Mainnet, domain.JettonTransfers}} {
		cmd := createCommand("alice", string(scope.network)+string(scope.stream))
		cmd.Network = scope.network
		cmd.EventType = scope.stream
		sub, err := f.s.CreatePaused(f.ctx, cmd)
		storeOK(t, err)
		_, err = f.s.Resume(f.ctx, ref(sub))
		storeOK(t, err)
	}
	claims, err := f.s.ClaimNetwork(f.ctx, "mainnet", 64, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	if len(claims) != 1 || claims[0].Guard.ExpectedCursor.Network != domain.Mainnet || claims[0].Guard.ExpectedCursor.EventType != domain.JettonTransfers {
		t.Fatal("worker claimed wrong network", claims)
	}
	// Lazy pool configuration does not dial an unavailable source.
	pool, err := database.NewSource(f.ctx, "postgres://nobody:unused@127.0.0.1:1/offline?sslmode=disable")
	storeOK(t, err)
	pool.Close()
}

type heldReader struct {
	source.Reader
	selected       atomic.Bool
	ready, release chan struct{}
}
type heldSession struct {
	source.Session
	ready, release chan struct{}
}

func (r *heldReader) Open(ctx context.Context, n domain.Network, e domain.EventType, l source.Limits) (source.Session, error) {
	s, err := r.Reader.Open(ctx, n, e, l)
	if err != nil {
		return nil, err
	}
	if r.selected.CompareAndSwap(false, true) {
		return &heldSession{s, r.ready, r.release}, nil
	}
	return s, nil
}
func (s *heldSession) Materialize(ctx context.Context, d *source.Discovery, f source.TransactionFilter) (source.Page, error) {
	p, err := s.Session.Materialize(ctx, d, f)
	close(s.ready)
	select {
	case <-s.release:
		return p, err
	case <-ctx.Done():
		return source.Page{}, ctx.Err()
	}
}
func TestWorkerDiscardsScanAfterPausedAddressChange(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	reader := &heldReader{Reader: newAvailableReader(rf), ready: make(chan struct{}), release: make(chan struct{})}
	c := f.create(t, "patch-scan")
	_, err := f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: reader, Sender: proxySender(t), Network: domain.Mainnet, ID: "patch-scan", Enabled: func() bool { return true }})
	select {
	case <-reader.ready:
	case <-time.After(5 * time.Second):
		t.Fatal("scan not started")
	}
	_, err = f.s.Pause(f.ctx, ref(c))
	storeOK(t, err)
	_, err = f.s.ChangeAddresses(f.ctx, ref(c), createCommand("alice", "").Owner, store.AddressChange{Remove: []string{string(fixtureAccount)}})
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	close(reader.release)
	time.Sleep(1500 * time.Millisecond)
	stop()
	state := f.get(t, c)
	if state.Pending != nil || state.Cursor != complete(99) || state.ConfigVersion != 2 || f.count(t, "select count(*) from delivery_log") != 0 {
		t.Fatal("stale address snapshot produced a pending/checkpoint", state)
	}
}

func TestWorkerAppliesActiveAddressChanges(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	reader := &heldReader{Reader: newAvailableReader(rf), ready: make(chan struct{}), release: make(chan struct{})}
	received := make(chan receivedDelivery, 16)
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		received <- receivedDelivery{body, r.Header.Clone()}
		w.WriteHeader(204)
	})
	c := createCommand("alice", "active-patch-scan")
	c.Config.URL = url
	created, err := f.s.CreatePaused(f.ctx, c)
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(created))
	storeOK(t, err)
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: reader, Sender: proxySender(t), Network: domain.Mainnet, ID: "active-patch", Enabled: func() bool { return true }})
	defer stop()
	select {
	case <-reader.ready:
	case <-time.After(5 * time.Second):
		t.Fatal("scan not started")
	}
	owner := createCommand("alice", "").Owner
	// No pause: the scan that started with the previous set must be discarded.
	change, err := f.s.ChangeAddresses(f.ctx, ref(created), owner, store.AddressChange{Remove: []string{string(fixtureAccount)}})
	storeOK(t, err)
	if change.Subscription.Status != "active" || change.EffectiveAfter != complete(99) {
		t.Fatal(change)
	}
	close(reader.release)
	time.Sleep(1500 * time.Millisecond)
	state := f.get(t, created)
	if state.Pending != nil || state.Cursor != complete(99) || state.ConfigVersion != 2 || f.count(t, "select count(*) from delivery_log") != 0 {
		t.Fatal("stale address snapshot produced a pending/checkpoint", state)
	}
	select {
	case r := <-received:
		t.Fatal("delivered with a stale address set", string(r.Body))
	default:
	}
	// An address added while active is applied after effective_after_cursor,
	// including blocks the subscription has not delivered yet.
	change, err = f.s.ChangeAddresses(f.ctx, ref(created), owner, store.AddressChange{Add: []string{string(fixtureAccount)}})
	storeOK(t, err)
	if change.Subscription.Status != "active" || change.EffectiveAfter != complete(99) {
		t.Fatal(change)
	}
	first := receive(t, received)
	var batch delivery.Envelope
	storeOK(t, json.Unmarshal(first.Body, &batch))
	from, _ := complete(99).Encode()
	if batch.Data.FromCursor != from || batch.Data.ConfigVersion != 3 || len(batch.Data.Events) == 0 {
		t.Fatal("active address change was not applied from its boundary", batch.Data)
	}
	stop()
}

func TestWorkerEmptyCheckpointAndDeliveryGate(t *testing.T) {
	f := newServiceFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f.ctx = ctx
	rf := newReaderFixture(t)
	reader := newAvailableReader(rf)
	c := createCommand("alice", "empty")
	c.Addresses = nil
	created, err := f.s.CreatePaused(f.ctx, c)
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(created))
	storeOK(t, err)
	var enabled atomic.Bool
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: reader, Sender: proxySender(t), Network: domain.Mainnet, ID: "empty", Enabled: enabled.Load})
	time.Sleep(1100 * time.Millisecond)
	if reader.opens.Load() != 0 {
		t.Fatal("disabled worker read source")
	}
	enabled.Store(true)
	// A fifth Open proves that the first four blocks have finished scanning.
	eventually(t, func() bool { return reader.opens.Load() >= 5 })
	reader.offline.Store(true)
	eventually(t, func() bool { return f.get(t, created).BlockedReason == "source_not_ready" })
	failure := bytes.Clone(f.get(t, created).LastError)
	if f.get(t, created).Cursor != complete(99) {
		t.Fatal("empty progress committed per block")
	}
	deadline := time.Now().Add(33 * time.Second)
	for time.Now().Before(deadline) && f.get(t, created).Cursor != complete(103) {
		time.Sleep(100 * time.Millisecond)
	}
	state := f.get(t, created)
	if state.Cursor != complete(103) || f.count(t, "select count(*) from pending_batches") != 0 {
		t.Fatal("empty checkpoint did not commit independently")
	}
	if state.BlockedReason != "source_not_ready" || !bytes.Equal(state.LastError, failure) || f.count(t, "select count(*) from outbox where kind='source_ready'") != 0 {
		t.Fatal("checkpoint reported recovery without a successful source read", state)
	}
	if f.count(t, "select count(*) from outbox where kind='source_blocked'") != 1 {
		t.Fatal("checkpoint caused duplicate source outage events")
	}
	reader.offline.Store(false)
	eventually(t, func() bool { return f.get(t, created).BlockedReason == "" })
	stop()
	state = f.get(t, created)
	if state.Cursor != complete(103) || len(state.LastError) != 0 || f.count(t, "select count(*) from outbox where kind='source_ready'") != 1 {
		t.Fatal("fresh successful read did not recover exactly once", state)
	}
}
