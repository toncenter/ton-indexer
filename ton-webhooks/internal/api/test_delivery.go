package api

import (
	"context"
	"net/http"
	"time"

	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

func (h *Handler) TestSubscription(w http.ResponseWriter, r *http.Request, id contract.SubscriptionID, params contract.TestSubscriptionParams) {
	if err := emptyBody(w, r); err != nil {
		fail(w, err)
		return
	}
	ref, _, err := h.ref(r, id, struct{}{})
	if err != nil {
		fail(w, err)
		return
	}
	// The external restore barrier also gates diagnostic deliveries.
	if h.options.DeliveryEnabled == nil || !h.options.DeliveryEnabled() || h.options.Sender == nil {
		if _, err := h.store.Get(r.Context(), ref.OwnerID, ref.SubscriptionID); err != nil {
			fail(w, err)
			return
		}
		fail(w, &fault{code: "delivery_disabled", status: 503})
		return
	}
	response, a, err := h.store.ReserveTest(r.Context(), ref)
	if err != nil {
		fail(w, err)
		return
	}
	if a.ID == "" {
		write(w, 200, response)
		return
	}
	result := store.Result{ErrorCode: "cancelled"}
	err = h.store.CanSendTest(r.Context(), ref, a)
	if err == nil && h.options.DeliveryEnabled() {
		ctx, cancel := context.WithTimeout(r.Context(), store.TestTimeout)
		started := time.Now()
		result, err = h.options.Sender.Send(ctx, a)
		h.options.Metrics.Delivery("test", result.StatusCode, result.ErrorCode, err, time.Since(started))
		cancel()
		if err != nil {
			result = store.Result{ErrorCode: "internal_error"}
		}
	}
	finish, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	response, finishErr := h.store.FinishTest(finish, ref, a, result)
	if err != nil {
		fail(w, err)
		return
	}
	if finishErr != nil {
		fail(w, finishErr)
		return
	}
	write(w, 200, response)
}
