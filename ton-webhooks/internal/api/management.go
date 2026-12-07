package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

type patchRequest = contract.PatchSubscriptionRequest

func (h *Handler) PatchSubscription(w http.ResponseWriter, r *http.Request, id contract.SubscriptionID, params contract.PatchSubscriptionParams) {
	var in patchRequest
	if err := body(w, r, &in); err != nil {
		fail(w, err)
		return
	}
	var err error
	if in.URL != nil {
		*in.URL, err = endpoint(*in.URL, h.options.AllowHTTP)
		if err != nil {
			fail(w, err)
			return
		}
	}
	// Normalize only supplied fields before hashing. An empty filter is resolved
	// against the immutable stream inside the command, after idempotency replay.
	if len(in.Filters) > 0 {
		var fields map[string]json.RawMessage
		if err = decode(in.Filters, &fields); err != nil {
			fail(w, err)
			return
		}
		if len(fields) > 0 {
			kind := domain.JettonTransfers
			if _, ok := fields["in_msg_opcodes"]; ok {
				kind = domain.Transactions
			}
			in.Filters, err = subscriptionFilters(kind, in.Filters)
			if err != nil {
				fail(w, err)
				return
			}
		} else {
			in.Filters = json.RawMessage(`{}`)
		}
	}
	if in.Limits != nil && (in.Limits.MaxEvents != nil && (*in.Limits.MaxEvents < 1 || *in.Limits.MaxEvents > 500) || in.Limits.MaxBytes != nil && (*in.Limits.MaxBytes < 1024 || *in.Limits.MaxBytes > 1048576)) {
		fail(w, store.ErrInvalid)
		return
	}
	ref, _, err := h.ref(r, id, in)
	if err != nil {
		fail(w, err)
		return
	}
	out, err := h.store.Patch(r.Context(), ref, in.URL != nil || len(in.Filters) > 0 || in.Limits != nil, func(s store.Subscription) (store.SubscriptionConfig, error) {
		c := s.Config
		if in.URL != nil {
			c.URL = *in.URL
		}
		if in.Description != nil {
			c.Description = *in.Description
		}
		if len(in.Filters) > 0 {
			var err error
			c.Filters, err = subscriptionFilters(s.EventType, in.Filters)
			if err != nil {
				return c, err
			}
		}
		if in.Limits != nil {
			if in.Limits.MaxEvents != nil {
				c.MaxEvents = *in.Limits.MaxEvents
			}
			if in.Limits.MaxBytes != nil {
				c.MaxBytes = *in.Limits.MaxBytes
			}
		}
		return c, nil
	}, func() error {
		if in.URL == nil || h.options.AllowPrivate {
			return nil
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		return publicEndpoint(ctx, *in.URL)
	})
	if err != nil {
		fail(w, err)
		return
	}
	effective, _ := out.EffectiveAfter.Encode()
	write(w, 200, contract.PatchSubscriptionResponse{Subscription: resource(out.Subscription, nil), EffectiveAfterCursor: effective})
}
func emptyBody(w http.ResponseWriter, r *http.Request) error {
	if r.ContentLength != 0 {
		return body(w, r, &contract.EmptyCommand{})
	}
	return nil
}
func (h *Handler) RotateSecret(w http.ResponseWriter, r *http.Request, id contract.SubscriptionID, params contract.RotateSecretParams) {
	if err := emptyBody(w, r); err != nil {
		fail(w, err)
		return
	}
	ref, _, err := h.ref(r, id, struct{}{})
	if err != nil {
		fail(w, err)
		return
	}
	secret, err := h.store.RotateSecret(r.Context(), ref, ref.Idempotency.Key)
	if err != nil {
		fail(w, err)
		return
	}
	write(w, 200, contract.RotateSecretResponse{Secret: secret})
}
func pageLimit(r *http.Request, def, max int) (int, error) {
	n := def
	var err error
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err = strconv.Atoi(v)
	}
	if err != nil || n < 1 || n > max {
		return 0, store.ErrInvalid
	}
	return n, nil
}

func queryValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
func boundedLimit(value *int, def, max int) (int, error) {
	n := def
	if value != nil {
		n = *value
	}
	if n < 1 || n > max {
		return 0, store.ErrInvalid
	}
	return n, nil
}

// Tokens are scoped to the owner/resource and filters. They are positions,
// never authorization: every underlying query independently checks ownership.
func pageToken(scope string, value any) string {
	raw, _ := json.Marshal(struct {
		Scope string
		Value any
	}{scope, value})
	return base64.RawURLEncoding.EncodeToString(raw)
}
func readToken(token, scope string, out any) error {
	if token == "" {
		return nil
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil {
		return store.ErrInvalid
	}
	var p struct {
		Scope string
		Value json.RawMessage
	}
	if json.Unmarshal(raw, &p) != nil || p.Scope != scope || len(p.Value) == 0 || string(p.Value) == "null" || json.Unmarshal(p.Value, out) != nil {
		return store.ErrInvalid
	}
	return nil
}
func (h *Handler) ListAddresses(w http.ResponseWriter, r *http.Request, id contract.SubscriptionID, params contract.ListAddressesParams) {
	ref, _, err := h.ref(r, id, struct{}{})
	if err != nil {
		fail(w, err)
		return
	}
	limit, err := boundedLimit(params.Limit, 1000, 10000)
	if err != nil {
		fail(w, err)
		return
	}
	scope := ref.OwnerID + "\x00" + ref.SubscriptionID + "\x00addresses"
	after := ""
	if err = readToken(queryValue(params.After), scope, &after); err != nil {
		fail(w, err)
		return
	}
	if queryValue(params.After) != "" {
		a, e := normalizeAddresses([]string{after})
		if e != nil {
			fail(w, e)
			return
		}
		after = a[0]
	}
	list, version, err := h.store.Addresses(r.Context(), ref, after, limit+1)
	if err != nil {
		fail(w, err)
		return
	}
	var next *string
	if len(list) > limit {
		list = list[:limit]
		next = new(pageToken(scope, list[len(list)-1]))
	}
	write(w, 200, contract.ListAddressesResponse{Addresses: list, ConfigVersion: version, Next: next})
}
func (h *Handler) GetAddress(w http.ResponseWriter, r *http.Request, id contract.SubscriptionID, address contract.AddressInput) {
	ref, _, err := h.ref(r, id, struct{}{})
	if err != nil {
		fail(w, err)
		return
	}
	a, err := normalizeAddresses([]string{address})
	if err != nil {
		fail(w, err)
		return
	}
	found, err := h.store.HasAddress(r.Context(), ref, a[0])
	if err == nil && !found {
		err = store.ErrNotFound
	}
	if err != nil {
		fail(w, err)
		return
	}
	write(w, 200, contract.AddressResponse{Address: a[0]})
}
func (h *Handler) ListLogs(w http.ResponseWriter, r *http.Request, id contract.SubscriptionID, params contract.ListLogsParams) {
	ref, _, err := h.ref(r, id, struct{}{})
	if err != nil {
		fail(w, err)
		return
	}
	limit, err := boundedLimit(params.Limit, 50, 100)
	if err != nil {
		fail(w, err)
		return
	}
	result, webhook := queryValue(params.Result), queryValue(params.WebhookID)
	scope := ref.OwnerID + "\x00" + ref.SubscriptionID + "\x00logs\x00" + result + "\x00" + webhook
	var after store.LogPosition
	if err = readToken(queryValue(params.After), scope, &after); err != nil {
		fail(w, err)
		return
	}
	if queryValue(params.After) != "" && (after.ID <= 0 || after.At.IsZero()) {
		fail(w, store.ErrInvalid)
		return
	}
	list, err := h.store.Logs(r.Context(), ref, result, webhook, after, limit+1)
	if err != nil {
		fail(w, err)
		return
	}
	var next *string
	if len(list) > limit {
		list = list[:limit]
		next = new(pageToken(scope, list[len(list)-1].Position))
	}
	entries := make([]contract.DeliveryLog, 0, len(list))
	for _, entry := range list {
		entries = append(entries, entry.DeliveryLog)
	}
	write(w, 200, contract.ListLogsResponse{Logs: entries, Next: next})
}
