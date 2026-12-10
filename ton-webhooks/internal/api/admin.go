package api

import (
	"net/http"

	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

// NewAdmin must be bound to a separate, private listener. No public owner
// headers grant access to these routes.
func NewAdmin(s *store.Postgres) http.Handler {
	h := &Handler{store: s, mux: http.NewServeMux()}
	h.mux.HandleFunc("POST /admin/v1/owners/{owner}/suspend", func(w http.ResponseWriter, r *http.Request) { h.suspend(w, r, true) })
	h.mux.HandleFunc("POST /admin/v1/owners/{owner}/unsuspend", func(w http.ResponseWriter, r *http.Request) { h.suspend(w, r, false) })
	h.mux.HandleFunc("DELETE /admin/v1/owners/{owner}", h.deleteOwner)
	h.mux.HandleFunc("GET /admin/v1/subscriptions", h.adminList)
	h.mux.HandleFunc("POST /admin/v1/outbox/claim", h.claimOutbox)
	h.mux.HandleFunc("POST /admin/v1/outbox/ack", h.ackOutbox)
	return h
}
func (h *Handler) suspend(w http.ResponseWriter, r *http.Request, value bool) {
	if err := emptyBody(w, r); err != nil {
		fail(w, err)
		return
	}
	if err := h.store.SetSuspended(r.Context(), r.PathValue("owner"), value); err != nil {
		fail(w, err)
		return
	}
	write(w, 200, map[string]any{"owner": r.PathValue("owner"), "suspended": value})
}
func (h *Handler) deleteOwner(w http.ResponseWriter, r *http.Request) {
	if err := emptyBody(w, r); err != nil {
		fail(w, err)
		return
	}
	if _, err := h.store.DeleteOwner(r.Context(), r.PathValue("owner")); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(204)
}
func (h *Handler) adminList(w http.ResponseWriter, r *http.Request) {
	limit, err := pageLimit(r, 50, 100)
	if err != nil {
		fail(w, err)
		return
	}
	owner, status := r.URL.Query().Get("owner"), r.URL.Query().Get("status")
	scope := "admin\x00" + owner + "\x00" + status
	after := ""
	if err = readToken(r.URL.Query().Get("after"), scope, &after); err != nil {
		fail(w, err)
		return
	}
	if r.URL.Query().Get("after") != "" && !uuid(after) {
		fail(w, store.ErrInvalid)
		return
	}
	subs, err := h.store.ListSubscriptions(r.Context(), owner, status, after, limit+1)
	if err != nil {
		fail(w, err)
		return
	}
	var next any
	if len(subs) > limit {
		subs = subs[:limit]
		next = pageToken(scope, subs[len(subs)-1].ID)
	}
	type adminSubscription struct {
		contract.Subscription
		Owner string `json:"owner"`
	}
	out := make([]adminSubscription, 0, len(subs))
	for _, s := range subs {
		out = append(out, adminSubscription{Subscription: resource(s, nil), Owner: s.OwnerID})
	}
	write(w, 200, map[string]any{"subscriptions": out, "next": next})
}
func (h *Handler) claimOutbox(w http.ResponseWriter, r *http.Request) {
	in := struct {
		Limit int `json:"limit"`
	}{Limit: store.BatchSize}
	if r.ContentLength != 0 {
		if err := body(w, r, &in); err != nil {
			fail(w, err)
			return
		}
	}
	events, err := h.store.ClaimOutbox(r.Context(), in.Limit)
	if err != nil {
		fail(w, err)
		return
	}
	out := make([]map[string]any, 0, len(events))
	for _, e := range events {
		out = append(out, map[string]any{"id": e.ID, "kind": e.Kind, "owner": e.OwnerID, "subscription_id": e.SubscriptionID, "payload": e.Payload, "claim_token": e.ClaimToken, "claim_until": e.ClaimUntil})
	}
	write(w, 200, map[string]any{"events": out})
}
func (h *Handler) ackOutbox(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Events []struct {
			ID    string `json:"id"`
			Token string `json:"claim_token"`
		} `json:"events"`
	}
	if err := body(w, r, &in); err != nil {
		fail(w, err)
		return
	}
	acks := make([]store.OutboxAck, 0, len(in.Events))
	for _, e := range in.Events {
		if !uuid(e.ID) || !uuid(e.Token) {
			fail(w, store.ErrInvalid)
			return
		}
		acks = append(acks, store.OutboxAck{ID: e.ID, Token: e.Token})
	}
	ids, err := h.store.AckOutbox(r.Context(), acks)
	if err != nil {
		fail(w, err)
		return
	}
	if ids == nil {
		ids = []string{}
	}
	write(w, 200, map[string]any{"acked": ids})
}
