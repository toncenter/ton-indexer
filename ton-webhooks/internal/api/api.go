// Package api exposes the subscription lifecycle. The trusted
// owner headers must be supplied by the gateway; standalone mode is explicit.
package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/delivery"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/observability"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

type Options struct {
	Metrics                 *observability.Metrics
	Network                 domain.Network
	DefaultOwner            store.Owner
	AllowHTTP, AllowPrivate bool
	Sender                  delivery.Sender
	DeliveryEnabled         func() bool
}
type Handler struct {
	store   *store.Postgres
	reader  source.Reader
	options Options
	mux     *http.ServeMux
	public  bool // serves /api/webhooks/v1 to owners; the admin handler does not
}

var _ contract.ServerInterface = (*Handler)(nil)

func New(s *store.Postgres, r source.Reader, o Options) *Handler {
	h := &Handler{store: s, reader: r, options: o, mux: http.NewServeMux(), public: true}
	registerDocs(h.mux)
	contract.HandlerWithOptions(h, contract.StdHTTPServerOptions{
		BaseRouter: h.mux,
		ErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, _ error) {
			if _, err := h.owner(r); err != nil {
				fail(w, err)
				return
			}
			fail(w, store.ErrInvalid)
		},
	})
	return h
}
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Require the owner before any handler reads a request body. Handlers
	// still resolve the owner themselves; this only rejects earlier.
	if h.public && strings.HasPrefix(r.URL.Path, "/api/webhooks/v1/") {
		if _, err := h.owner(r); err != nil {
			fail(w, err)
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	h.mux.ServeHTTP(w, r.WithContext(ctx))
}
func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if v != nil {
		_ = json.NewEncoder(w).Encode(v)
	}
}

type fault struct {
	code    string
	status  int
	details *contract.ErrorDetails
}

func (e *fault) Error() string { return e.code }
func fail(w http.ResponseWriter, err error) {
	f := &fault{code: "internal_error", status: 500}
	switch {
	case errors.As(err, &f):
	case errors.Is(err, store.ErrInvalid):
		f = &fault{code: "invalid_argument", status: 400}
	case errors.Is(err, store.ErrNotFound):
		f = &fault{code: "not_found", status: 404}
	case errors.Is(err, store.ErrConflict):
		f = &fault{code: "conflict", status: 409}
	case errors.Is(err, store.ErrStartTooOld):
		f = &fault{code: "start_too_old", status: 409}
	case errors.Is(err, store.ErrQuota):
		f = &fault{code: "limit_exceeded", status: 422}
	case errors.Is(err, store.ErrSuspended):
		f = &fault{code: "suspended", status: 403}
	case errors.Is(err, store.ErrRateLimited):
		f = &fault{code: "rate_limited", status: 429}
	case errors.Is(err, store.ErrCapacity):
		w.Header().Set("Retry-After", "5")
		f = &fault{code: "storage_pressure", status: 503}
	}
	write(w, f.status, contract.ErrorResponse{Error: contract.Error{Code: f.code, Message: strings.ReplaceAll(f.code, "_", " "), Details: f.details}})
}
func (h *Handler) owner(r *http.Request) (store.Owner, error) {
	if h.options.DefaultOwner.ID != "" {
		return h.options.DefaultOwner, nil
	}
	id := strings.TrimSpace(r.Header.Get("X-Owner-Id"))
	if id == "" {
		return store.Owner{}, &fault{code: "unauthorized", status: 401}
	}
	a, e1 := strconv.Atoi(r.Header.Get("X-Max-Webhook-Subscriptions"))
	b, e2 := strconv.Atoi(r.Header.Get("X-Max-Webhook-Addresses"))
	if e1 != nil || e2 != nil || a < 0 || b < 0 {
		return store.Owner{}, store.ErrInvalid
	}
	return store.Owner{ID: id, MaxSubscriptions: a, MaxAddresses: b}, nil
}
func (h *Handler) bounds(ctx context.Context) (*source.Bounds, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	s, err := h.reader.Open(ctx, h.options.Network, domain.Transactions, source.Limits{MaxRows: 1, MaxDuration: 5 * time.Second})
	if err != nil {
		return nil, &fault{code: "source_not_ready", status: 503}
	}
	b := s.Bounds()
	closeCtx, done := context.WithTimeout(context.Background(), time.Second)
	defer done()
	if err = s.Close(closeCtx); err != nil {
		return nil, &fault{code: "source_not_ready", status: 503}
	}
	return &b, nil
}

type createRequest = contract.CreateSubscriptionRequest

func (h *Handler) CreateSubscription(w http.ResponseWriter, r *http.Request, params contract.CreateSubscriptionParams) {
	owner, err := h.owner(r)
	if err != nil {
		fail(w, err)
		return
	}
	var in createRequest
	if err = body(w, r, &in); err != nil {
		fail(w, err)
		return
	}
	if (in.EventType != domain.Transactions && in.EventType != domain.JettonTransfers) || len(in.Addresses) > 1000 || params.IdempotencyKey == "" {
		if len(in.Addresses) > 1000 {
			fail(w, store.ErrQuota)
		} else {
			fail(w, store.ErrInvalid)
		}
		return
	}
	in.URL, err = endpoint(in.URL, h.options.AllowHTTP)
	if err != nil {
		fail(w, err)
		return
	}
	in.Addresses, err = normalizeAddresses(in.Addresses)
	if err != nil {
		fail(w, err)
		return
	}
	in.Filters, err = subscriptionFilters(in.EventType, in.Filters)
	if err != nil {
		fail(w, err)
		return
	}
	n := int64(0)
	var startText string
	latest := json.Unmarshal(in.Start, &startText) == nil && startText == "latest"
	if latest {
		in.Start = json.RawMessage(`"latest"`)
	}
	if !latest {
		n, err = strconv.ParseInt(string(in.Start), 10, 32)
		if err != nil || n < 0 {
			fail(w, store.ErrInvalid)
			return
		}
	}
	maxEvents, maxBytes := 500, 1048576
	if in.Limits.MaxEvents != nil {
		maxEvents = *in.Limits.MaxEvents
	}
	if in.Limits.MaxBytes != nil {
		maxBytes = *in.Limits.MaxBytes
	}
	if maxEvents < 1 || maxEvents > 500 || maxBytes < 1024 || maxBytes > 1048576 {
		fail(w, store.ErrInvalid)
		return
	}
	in.Limits.MaxEvents = &maxEvents
	in.Limits.MaxBytes = &maxBytes
	raw, _ := json.Marshal(in)
	hash, err := store.CanonicalRequestHash(raw)
	if err != nil {
		fail(w, err)
		return
	}
	out, err := h.store.CreatePaused(r.Context(), store.CreateSubscription{Owner: owner, IdempotencyKey: params.IdempotencyKey, RequestHash: hash, Network: h.options.Network, EventType: in.EventType, Config: store.SubscriptionConfig{URL: in.URL, Description: in.Description, Filters: in.Filters, MaxEvents: maxEvents, MaxBytes: maxBytes}, Addresses: in.Addresses, ResolveStart: func(ctx context.Context) (store.StartPosition, error) {
		if !h.options.AllowPrivate {
			dns, done := context.WithTimeout(ctx, 2*time.Second)
			err := publicEndpoint(dns, in.URL)
			done()
			if err != nil {
				return store.StartPosition{}, err
			}
		}
		b, err := h.bounds(ctx)
		if err != nil {
			return store.StartPosition{}, err
		}
		start := n
		if latest {
			start = int64(b.HeadMCSeqno) + 1
		}
		if start < int64(b.MinAvailableMCSeqno) {
			return store.StartPosition{}, &fault{code: "start_too_old", status: 409, details: &contract.ErrorDetails{EarliestMCSeqno: &b.MinAvailableMCSeqno}}
		}
		if start > int64(b.HeadMCSeqno)+1 || start > math.MaxInt32 {
			return store.StartPosition{}, store.ErrInvalid
		}
		return store.StartPosition{MCSeqno: int32(start), HeadMCSeqno: b.HeadMCSeqno, MinAvailableMCSeqno: b.MinAvailableMCSeqno}, nil
	}})
	if err != nil {
		fail(w, err)
		return
	}
	var b *source.Bounds
	if p := out.SourcePosition; p != nil {
		b = &source.Bounds{HeadMCSeqno: p.HeadMCSeqno, MinAvailableMCSeqno: p.MinAvailableMCSeqno}
	}
	write(w, 201, contract.CreateSubscriptionResponse{Subscription: resource(out.Subscription, b), Secret: out.Secret})
}
func (h *Handler) ref(r *http.Request, id string, payload any) (store.SubscriptionRef, store.Owner, error) {
	o, err := h.owner(r)
	if err != nil {
		return store.SubscriptionRef{}, o, err
	}
	if !uuid(id) {
		return store.SubscriptionRef{}, o, store.ErrInvalid
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return store.SubscriptionRef{}, o, err
	}
	hash, err := store.CanonicalRequestHash(raw)
	return store.SubscriptionRef{OwnerID: o.ID, SubscriptionID: id, Idempotency: store.Idempotency{Key: r.Header.Get("Idempotency-Key"), RequestHash: hash}}, o, err
}
func (h *Handler) GetSubscription(w http.ResponseWriter, r *http.Request, id contract.SubscriptionID) {
	ref, _, err := h.ref(r, id, struct{}{})
	if err != nil {
		fail(w, err)
		return
	}
	s, err := h.store.Get(r.Context(), ref.OwnerID, ref.SubscriptionID)
	if err != nil {
		fail(w, err)
		return
	}
	b, _ := h.bounds(r.Context())
	write(w, 200, resource(s, b))
}
func (h *Handler) ListSubscriptions(w http.ResponseWriter, r *http.Request, params contract.ListSubscriptionsParams) {
	o, err := h.owner(r)
	if err != nil {
		fail(w, err)
		return
	}
	limit, err := boundedLimit(params.Limit, 50, 100)
	if err != nil {
		fail(w, store.ErrInvalid)
		return
	}
	after := ""
	if token := queryValue(params.After); token != "" {
		raw, e := base64.RawURLEncoding.Strict().DecodeString(token)
		parts := strings.Split(string(raw), "\x00")
		if e != nil || len(parts) != 2 || parts[0] != o.ID || !uuid(parts[1]) {
			fail(w, store.ErrInvalid)
			return
		}
		after = parts[1]
	}
	subs, err := h.store.List(r.Context(), o.ID, after, limit+1)
	if err != nil {
		fail(w, err)
		return
	}
	var next *string
	if len(subs) > limit {
		subs = subs[:limit]
		next = new(base64.RawURLEncoding.EncodeToString([]byte(o.ID + "\x00" + subs[len(subs)-1].ID)))
	}
	b, _ := h.bounds(r.Context())
	out := make([]contract.Subscription, 0, len(subs))
	for _, s := range subs {
		out = append(out, resource(s, b))
	}
	write(w, 200, contract.ListSubscriptionsResponse{Subscriptions: out, Next: next})
}
func (h *Handler) ChangeAddresses(w http.ResponseWriter, r *http.Request, id contract.SubscriptionID, params contract.ChangeAddressesParams) {
	var in contract.ChangeAddressesRequest
	if err := body(w, r, &in); err != nil {
		fail(w, err)
		return
	}
	if len(in.Add)+len(in.Remove) > 10000 {
		fail(w, store.ErrQuota)
		return
	}
	var err error
	in.Add, err = normalizeAddresses(in.Add)
	if err != nil {
		fail(w, err)
		return
	}
	in.Remove, err = normalizeAddresses(in.Remove)
	if err != nil {
		fail(w, err)
		return
	}
	ref, owner, err := h.ref(r, id, in)
	if err != nil {
		fail(w, err)
		return
	}
	out, err := h.store.ChangeAddresses(r.Context(), ref, owner, store.AddressChange{Add: in.Add, Remove: in.Remove})
	if err != nil {
		fail(w, err)
		return
	}
	effective, _ := out.EffectiveAfter.Encode()
	write(w, 200, contract.ChangeAddressesResponse{AddressCount: out.Subscription.AddressCount, Added: int64(out.Added), Removed: int64(out.Removed), ConfigVersion: out.Subscription.ConfigVersion, EffectiveAfterCursor: effective})
}
func (h *Handler) PauseSubscription(w http.ResponseWriter, r *http.Request, id contract.SubscriptionID, params contract.PauseSubscriptionParams) {
	h.active(w, r, id, false)
}
func (h *Handler) ResumeSubscription(w http.ResponseWriter, r *http.Request, id contract.SubscriptionID, params contract.ResumeSubscriptionParams) {
	h.active(w, r, id, true)
}
func (h *Handler) active(w http.ResponseWriter, r *http.Request, id string, active bool) {
	// Commands accept an empty body or {} only.
	if r.ContentLength != 0 {
		if err := body(w, r, &contract.EmptyCommand{}); err != nil {
			fail(w, err)
			return
		}
	}
	ref, _, err := h.ref(r, id, struct{}{})
	if err != nil {
		fail(w, err)
		return
	}
	var out store.Change
	var earliest *int32
	if active {
		ref.ResolveEarliest = func(ctx context.Context) (*int32, error) {
			b, err := h.bounds(ctx)
			if err != nil {
				return nil, nil
			}
			earliest = &b.MinAvailableMCSeqno
			return earliest, nil
		}
		out, err = h.store.Resume(r.Context(), ref)
	} else {
		out, err = h.store.Pause(r.Context(), ref)
	}
	if errors.Is(err, store.ErrStartTooOld) && earliest != nil {
		err = &fault{code: "start_too_old", status: 409, details: &contract.ErrorDetails{EarliestMCSeqno: earliest}}
	}
	if err != nil {
		fail(w, err)
		return
	}
	write(w, 200, resource(out.Subscription, nil))
}
func (h *Handler) DeleteSubscription(w http.ResponseWriter, r *http.Request, id contract.SubscriptionID, params contract.DeleteSubscriptionParams) {
	if r.ContentLength != 0 {
		if err := body(w, r, &contract.EmptyCommand{}); err != nil {
			fail(w, err)
			return
		}
	}
	ref, _, err := h.ref(r, id, struct{}{})
	if err == nil {
		err = h.store.Delete(r.Context(), ref)
	}
	if err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(204)
}
