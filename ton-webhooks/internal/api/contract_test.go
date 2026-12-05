package api

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/contracttest"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

// Persisted idempotency hashes outlive a deploy. Generated field ordering may
// change, but normalized fields, omissions and default values must not.
func TestGeneratedRequestsPreserveIdempotencyHash(t *testing.T) {
	maxEvents, maxBytes := 500, 1048576
	for _, tc := range []struct {
		name     string
		value    any
		previous string
	}{
		{"create", createRequest{URL: "https://example.com/hook", EventType: domain.Transactions, Filters: json.RawMessage(`{"in_msg_opcodes":[]}`), Addresses: []string{}, Start: json.RawMessage(`"latest"`), Limits: contract.DeliveryLimitsInput{MaxEvents: &maxEvents, MaxBytes: &maxBytes}}, `{"url":"https://example.com/hook","description":"","event_type":"transactions","filters":{"in_msg_opcodes":[]},"addresses":[],"start_mc_seqno":"latest","delivery_limits":{"max_events":500,"max_bytes":1048576}}`},
		{"patch", patchRequest{Description: new(""), Filters: json.RawMessage(`{}`), Limits: &contract.DeliveryLimitsInput{MaxEvents: &maxEvents}}, `{"description":"","filters":{},"delivery_limits":{"max_events":500}}`},
		{"addresses", contract.ChangeAddressesRequest{Add: []string{}, Remove: []string{}}, `{"add":[],"remove":[]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.value)
			if err != nil {
				t.Fatal(err)
			}
			got, err := store.CanonicalRequestHash(raw)
			if err != nil {
				t.Fatal(err)
			}
			want, err := store.CanonicalRequestHash([]byte(tc.previous))
			if err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Fatalf("normalized command changed: %s", raw)
			}
		})
	}
}

func TestGeneratedParameterErrorsKeepAPIContract(t *testing.T) {
	h := New(nil, nil, Options{})
	for _, methodPath := range []struct{ method, path string }{
		{"POST", "/api/webhooks/v1/subscriptions"}, // Missing required Idempotency-Key.
		{"GET", "/api/webhooks/v1/subscriptions?limit=invalid"},
	} {
		for _, owner := range []string{"", "alice"} {
			r := httptest.NewRequest(methodPath.method, methodPath.path, nil)
			if owner != "" {
				r.Header.Set("X-Owner-Id", owner)
				r.Header.Set("X-Max-Webhook-Subscriptions", "3")
				r.Header.Set("X-Max-Webhook-Addresses", "300")
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			expected := 400
			if owner == "" {
				expected = 401
			}
			if w.Code != expected {
				t.Fatalf("%s owner=%q: status %d", methodPath.path, owner, w.Code)
			}
			if err := contracttest.New(t).Response(r, w.Code, w.Body.Bytes()); err != nil {
				t.Fatal(err)
			}
		}
	}
}
