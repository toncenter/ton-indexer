package api

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
)

func TestStrictInput(t *testing.T) {
	for _, raw := range []string{`null`, `[]`, `{} {}`, `{"url":null}`, `{"url":"a","url":"b"}`, `{"unknown":1}`, `{"delivery_limits":{"max_events":null}}`, `{"filters":{"in_msg_opcodes":null}}`} {
		var in createRequest
		if err := decode([]byte(raw), &in); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	var in createRequest
	if err := decode([]byte(`{"url":"https://example.com","start_mc_seqno":"latest"}`), &in); err != nil {
		t.Fatal(err)
	}
	filters, err := normalizeFilters(json.RawMessage(`{"in_msg_opcodes":["0xA","0x0000000a","0xffffffff"]}`))
	if err != nil || string(filters) != `{"in_msg_opcodes":["0x0000000a","0xffffffff"]}` {
		t.Fatal(string(filters), err)
	}
	for _, raw := range []string{`{"direction":"both"}`, `{"in_msg_opcodes":["0x100000000"]}`, `{"in_msg_opcodes":[5]}`} {
		if _, err := normalizeFilters(json.RawMessage(raw)); err == nil {
			t.Fatal(raw)
		}
	}
	for _, ip := range []string{"127.0.0.1", "::1", "10.0.0.1", "100.64.0.1", "169.254.169.254", "::ffff:127.0.0.1", "2001:db8::1", "198.18.0.1", "64:ff9b::7f00:1"} {
		if publicIP(netip.MustParseAddr(ip)) {
			t.Fatal("private/reserved address accepted", ip)
		}
	}
	for _, raw := range []string{"http://example.com", "https://user:password@example.com", "https://example.com/#fragment", "https://example.com:99999"} {
		if _, err := endpoint(raw, false); err == nil {
			t.Fatal(raw)
		}
	}
}

func TestNestingDepth(t *testing.T) {
	nested := func(depth int) []byte {
		return []byte(`{"add":` + strings.Repeat("[", depth) + strings.Repeat("]", depth) + `}`)
	}
	var in contract.ChangeAddressesRequest
	if err := decode(nested(maxJSONDepth+1), &in); err == nil {
		t.Fatal("accepted a body nested deeper than the limit")
	}
	// A body as large as the request limit is rejected without recursing
	// through it: unbounded recursion would overflow the goroutine stack.
	if err := decode(nested(1<<20), &in); err == nil {
		t.Fatal("accepted a deeply nested body")
	}
	if err := decode([]byte(`{"filters":{"in_msg_opcodes":["0x1"]},"delivery_limits":{"max_events":1}}`), &createRequest{}); err != nil {
		t.Fatal(err)
	}
}

// Bodies of unauthenticated requests are never read.
func TestOwnerBeforeBody(t *testing.T) {
	h := New(nil, nil, Options{})
	id := "01900000-0000-7000-8000-000000000000"
	body := `{"add":` + strings.Repeat("[", 1<<20) + `}`
	for _, c := range []struct{ method, path string }{
		{"PATCH", "/api/webhooks/v1/subscriptions/" + id + "/addresses"},
		{"PATCH", "/api/webhooks/v1/subscriptions/" + id},
		{"POST", "/api/webhooks/v1/subscriptions/" + id + "/pause"},
		{"POST", "/api/webhooks/v1/subscriptions/" + id + "/rotate-secret"},
		{"POST", "/api/webhooks/v1/subscriptions/" + id + "/test"},
		{"DELETE", "/api/webhooks/v1/subscriptions/" + id},
	} {
		read := false
		r := httptest.NewRequest(c.method, c.path, &flagReader{r: strings.NewReader(body), read: &read})
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 401 || read {
			t.Fatalf("%s %s: status %d, body read %v", c.method, c.path, w.Code, read)
		}
	}
	r := httptest.NewRequest("PATCH", "/api/webhooks/v1/subscriptions/"+id+"/addresses", strings.NewReader(body))
	r.Header.Set("X-Owner-Id", "alice")
	r.Header.Set("X-Max-Webhook-Subscriptions", "3")
	r.Header.Set("X-Max-Webhook-Addresses", "300")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 400 {
		t.Fatalf("deeply nested body: status %d", w.Code)
	}
	// The admin listener has no public routes and keeps answering 404.
	w = httptest.NewRecorder()
	NewAdmin(nil).ServeHTTP(w, httptest.NewRequest("GET", "/api/webhooks/v1/subscriptions", nil))
	if w.Code != 404 {
		t.Fatalf("admin listener: status %d", w.Code)
	}
}

type flagReader struct {
	r    io.Reader
	read *bool
}

func (f *flagReader) Read(p []byte) (int, error) {
	*f.read = true
	return f.r.Read(p)
}
