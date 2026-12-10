package delivery

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

func TestBatchExactBytesAndOversizedEvent(t *testing.T) {
	g := store.Guard{SubscriptionID: "subscription", ConfigVersion: 2, ExpectedCursor: domain.Cursor{Network: domain.Mainnet, EventType: domain.Transactions, MCSeqno: 99, BlockComplete: true}}
	page := source.Page{Status: source.Ready, ScannedThrough: g.ExpectedCursor}
	page.ScannedThrough.MCSeqno = 101
	for n := 1; n <= 3; n++ {
		p := domain.Cursor{Network: domain.Mainnet, EventType: domain.Transactions, MCSeqno: 101, LT: uint64(n)}
		p.Hash[31] = byte(n)
		page.Candidates = append(page.Candidates, source.Candidate{Position: p, Disposition: source.Ready, Event: &source.TransactionEvent{ID: "событие<&>" + strconv.Itoa(n), Type: "transaction", MCSeqno: 101, Transaction: &models.Transaction{}}})
	}
	config := store.SubscriptionConfig{MaxEvents: 2, MaxBytes: 1 << 20}
	now := time.Unix(1700000000, 0)
	first, err := build(g, config, page, 105, now)
	if err != nil {
		t.Fatal(err)
	}
	if first.EventCount != 2 || first.CursorTo != page.Candidates[1].Position {
		t.Fatal(first)
	}
	config.MaxEvents = 500
	config.MaxBytes = len(first.Body)
	exact, err := build(g, config, page, 105, now)
	if err != nil || !bytes.Equal(exact.Body, first.Body) {
		t.Fatal("actual byte limit differs from payload", err)
	}
	config.MaxBytes--
	smaller, err := build(g, config, page, 105, now)
	if err != nil || smaller.EventCount != 1 {
		t.Fatal("one byte must split the prefix", smaller, err)
	}
	var envelope Envelope
	if err = json.Unmarshal(first.Body, &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Data.Range.FromMCSeqno != 100 || !envelope.Data.Range.Partial || len(envelope.Data.Events) != 2 {
		t.Fatal(envelope)
	}
	config.MaxBytes = 1 << 20
	all, err := build(g, config, page, 105, now)
	if err != nil || all.CursorTo != page.ScannedThrough {
		t.Fatal("final event must include empty tail", err)
	}
	// A single event larger than the target stays whole, including its UTF-8 data.
	page.Candidates = page.Candidates[:1]
	page.Candidates[0].Event.ID = strings.Repeat("я", 1<<20)
	config.MaxBytes = 1024
	large, err := build(g, config, page, 105, now)
	if err != nil || len(large.Body) < 2<<20 || large.EventCount != 1 {
		t.Fatal("large event was truncated", err)
	}
	if err = json.Unmarshal(large.Body, &envelope); err != nil {
		t.Fatal(err)
	}
	var event source.TransactionEvent
	_ = json.Unmarshal(envelope.Data.Events[0], &event)
	if event.ID != page.Candidates[0].Event.ID {
		t.Fatal("payload content changed")
	}
	page.Candidates = nil
	empty, err := build(g, config, page, 105, now)
	if err != nil || empty.EventCount != 0 || empty.Body != nil {
		t.Fatal(empty, err)
	}
}

func build(g store.Guard, config store.SubscriptionConfig, page source.Page, head int32, now time.Time) (store.Pending, error) {
	var events Events
	if err := events.Add(page.Candidates); err != nil {
		return store.Pending{}, err
	}
	return Build(g, config, &events, page.ScannedThrough, head, now)
}

func TestEventsFullAcrossPages(t *testing.T) {
	page := func(lt uint64, id string) []source.Candidate {
		p := domain.Cursor{Network: domain.Mainnet, EventType: domain.Transactions, MCSeqno: 101, LT: lt}
		return []source.Candidate{{Position: p, Disposition: source.Excluded}, {Position: p, Disposition: source.Ready, Event: &source.TransactionEvent{ID: id, Transaction: &models.Transaction{}}}}
	}
	var events Events
	config := store.SubscriptionConfig{MaxEvents: 2, MaxBytes: 1 << 20}
	if err := events.Add(page(1, "a")); err != nil || events.Full(config) {
		t.Fatal("one event filled a two-event batch", err)
	}
	if err := events.Add(page(2, "b")); err != nil || !events.Full(config) || len(events.raw) != 2 {
		t.Fatal("exclusions counted or second page lost", err, len(events.raw))
	}
	config = store.SubscriptionConfig{MaxEvents: 500, MaxBytes: events.size}
	if !events.Full(config) {
		t.Fatal("byte target ignored")
	}
}

func TestHTTPSenderSignsPersistedBytesUsesProxyAndNeverRedirects(t *testing.T) {
	var proxyCalls atomic.Int32
	bodies := make(chan []byte, 8)
	headers := make(chan http.Header, 8)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyCalls.Add(1)
		raw, _ := io.ReadAll(r.Body)
		bodies <- raw
		headers <- r.Header.Clone()
		if r.URL.Host != "unresolvable.invalid" {
			t.Error("proxy did not receive original target", r.URL)
		}
		w.Header().Set("Location", "http://unresolvable.invalid/redirected")
		w.WriteHeader(302)
	}))
	defer proxy.Close()
	t.Setenv("NO_PROXY", "*")
	sender, err := NewHTTP(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	key := bytes.Repeat([]byte{1}, 32)
	a := store.Attempt{DeliveryID: "msg_persisted", TargetURL: "http://unresolvable.invalid/hook", Body: []byte("{\"message\":\"привет\"}\n"), SigningSecret: key}
	result, err := sender.Send(context.Background(), a)
	if err != nil || result.StatusCode != 302 || proxyCalls.Load() != 1 {
		t.Fatal("redirect followed or proxy bypassed", result, err)
	}
	h := <-headers
	if !bytes.Equal(<-bodies, a.Body) || h.Get("webhook-id") != a.DeliveryID {
		t.Fatal("persisted delivery changed")
	}
	signatures := strings.Fields(h.Get("webhook-signature"))
	if len(signatures) != 1 {
		t.Fatal("expected a single signature", signatures)
	}
	sig, e := base64.StdEncoding.DecodeString(strings.TrimPrefix(signatures[0], "v1,"))
	if e != nil {
		t.Fatal(e)
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(append([]byte(a.DeliveryID+"."+h.Get("webhook-timestamp")+"."), a.Body...))
	if !hmac.Equal(sig, mac.Sum(nil)) {
		t.Fatal("signature does not cover ID/timestamp/exact bytes")
	}
	time.Sleep(time.Second)
	_, err = sender.Send(context.Background(), a)
	if err != nil {
		t.Fatal(err)
	}
	second := <-headers
	if second.Get("webhook-timestamp") == h.Get("webhook-timestamp") || second.Get("webhook-signature") == h.Get("webhook-signature") || !bytes.Equal(<-bodies, a.Body) {
		t.Fatal("retry headers/body contract")
	}
	proxy.Close()
	result, err = sender.Send(context.Background(), a)
	if err != nil || result.StatusCode != 0 || result.ErrorCode != "proxy_unavailable" {
		t.Fatal("proxy outage fell back to direct connection", result, err)
	}
	if sender.client.Timeout != 15*time.Second {
		t.Fatal("HTTP timeout contract")
	}
}
func TestHTTPFailuresRetryAfterAndBoundedExcerpt(t *testing.T) {
	now := time.Date(2026, 10, 28, 0, 0, 0, 0, time.UTC)
	for raw, want := range map[string]time.Duration{"": 0, "-1": 0, "abc": 0, "12": 12 * time.Second, "7200": time.Hour, "184467440737095516160": time.Hour, now.Add(2 * time.Hour).Format(http.TimeFormat): time.Hour, now.Add(-time.Minute).Format(http.TimeFormat): 0, now.Add(25 * time.Second).Format(http.TimeFormat): 25 * time.Second} {
		if got := RetryAfter(raw, now); got != want {
			t.Fatalf("%q: %s != %s", raw, got, want)
		}
	}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/denied":
			w.Header().Set("X-Smokescreen-Error", "denied")
			w.WriteHeader(403)
		case "/slow":
			<-r.Context().Done()
		case "/odd":
			w.WriteHeader(600)
		default:
			w.Header().Set("Retry-After", "180")
			w.WriteHeader(503)
			_, _ = io.WriteString(w, strings.Repeat("x", 10000))
		}
	}))
	defer proxy.Close()
	sender, err := NewHTTP(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	a := store.Attempt{DeliveryID: "msg", TargetURL: "http://endpoint/retry", Body: []byte(`{}`), SigningSecret: make([]byte, 32)}
	result, err := sender.Send(context.Background(), a)
	if err != nil || result.RetryAfter != 3*time.Minute || len(result.ResponseSnippet) != 512 {
		t.Fatal(result, err)
	}
	a.TargetURL = "http://endpoint/denied"
	result, err = sender.Send(context.Background(), a)
	if err != nil || result.ErrorCode != "blocked" || result.StatusCode != 0 {
		t.Fatal(result, err)
	}
	a.TargetURL = "https://endpoint/denied"
	result, err = sender.Send(context.Background(), a)
	if err != nil || result.ErrorCode != "proxy_unavailable" {
		t.Fatal("CONNECT proxy fixture should reject tunnel", result, err)
	}
	a.TargetURL = "http://endpoint/odd"
	result, err = sender.Send(context.Background(), a)
	if err != nil || result.ErrorCode != "connection_error" || result.StatusCode != 0 {
		t.Fatal("status outside 100-599 must be a connection error", result, err)
	}
	a.TargetURL = "http://endpoint/slow"
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	result, err = sender.Send(ctx, a)
	if err != nil || result.ErrorCode != "timeout" {
		t.Fatal(result, err)
	}
}

func TestHTTPSConnectWithVerifiedCertificate(t *testing.T) {
	received := make(chan []byte, 1)
	endpoint := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Error("HTTP/2 was not negotiated through CONNECT")
		}
		b, _ := io.ReadAll(r.Body)
		received <- b
		w.WriteHeader(204)
	}))
	endpoint.EnableHTTP2 = true
	endpoint.StartTLS()
	defer endpoint.Close()
	var connects atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			t.Error("HTTPS request did not use CONNECT")
			w.WriteHeader(400)
			return
		}
		upstream, err := net.Dial("tcp", r.Host)
		if err != nil {
			w.WriteHeader(502)
			return
		}
		client, buffer, err := w.(http.Hijacker).Hijack()
		if err != nil {
			_ = upstream.Close()
			return
		}
		connects.Add(1)
		_, _ = buffer.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n")
		_ = buffer.Flush()
		go func() { _, _ = io.Copy(upstream, client); _ = upstream.Close() }()
		_, _ = io.Copy(client, upstream)
		_ = client.Close()
	}))
	defer proxy.Close()
	sender, err := NewHTTP(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	roots := x509.NewCertPool()
	roots.AddCert(endpoint.Certificate())
	sender.transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	a := store.Attempt{DeliveryID: "tls", TargetURL: endpoint.URL, Body: []byte(`{"full":"payload"}`), SigningSecret: make([]byte, 32)}
	result, err := sender.Send(context.Background(), a)
	if err != nil || result.StatusCode != 204 || connects.Load() != 1 || !bytes.Equal(<-received, a.Body) {
		t.Fatal(result, err)
	}
}

func TestConnectTimeoutCountsAgainstEndpoint(t *testing.T) {
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		client, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		if r.Host == "dead:443" {
			// Still dialing the endpoint: no CONNECT response yet.
			_, _ = io.Copy(io.Discard, client)
		}
		_ = client.Close()
	}))
	defer proxy.Close()
	sender, err := NewHTTP(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	a := store.Attempt{DeliveryID: "connect", TargetURL: "https://dead/hook", Body: []byte(`{}`), SigningSecret: make([]byte, 32)}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	result, err := sender.Send(ctx, a)
	if err != nil || result.ErrorCode != "timeout" {
		t.Fatal("unanswered CONNECT was blamed on the proxy", result, err)
	}
	a.TargetURL = "https://closed/hook"
	result, err = sender.Send(context.Background(), a)
	if err != nil || result.ErrorCode != "proxy_unavailable" {
		t.Fatal("proxy closed the socket before a tunnel existed", result, err)
	}
}

func TestHTTPSenderReusesConnectionWithResponseBody(t *testing.T) {
	var connections atomic.Int32
	proxy := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, strings.Repeat("ok", 1000))
	}))
	proxy.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	proxy.Start()
	defer proxy.Close()
	sender, err := NewHTTP(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	a := store.Attempt{DeliveryID: "reuse", TargetURL: "http://endpoint/hook", Body: []byte(`{}`), SigningSecret: make([]byte, 32)}
	for i := 0; i < 3; i++ {
		result, err := sender.Send(context.Background(), a)
		if err != nil || result.StatusCode != 200 {
			t.Fatal(result, err)
		}
	}
	if connections.Load() != 1 {
		t.Fatalf("successful response body prevented keep-alive: %d connections", connections.Load())
	}
}
