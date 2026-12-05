package delivery

import (
	"context"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

// Sender signs and sends persisted bytes through the configured egress proxy.
// It must not re-query events or reassemble a payload.
type Sender interface {
	Send(context.Context, store.Attempt) (store.Result, error)
}
