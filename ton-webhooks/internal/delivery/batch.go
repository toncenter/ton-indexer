package delivery

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"

	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

type Envelope = contract.EventBatch
type Batch = contract.Batch
type ScanRange = contract.ScanRange

// Events are a batch's payloads in cursor order, each marshaled once. A
// multi-page scan appends pages until Full; Build then selects the prefix.
type Events struct {
	raw       []json.RawMessage
	positions []domain.Cursor
	size      int
}

// Add appends the payload of every candidate that carries one. Exclusions have
// none; the scanned position still proves that the batch covers them.
func (e *Events) Add(candidates []source.Candidate) error {
	for _, c := range candidates {
		var event any
		switch {
		case c.Event != nil:
			event = c.Event
		case c.JettonEvent != nil:
			event = c.JettonEvent
		default:
			continue
		}
		raw, err := json.Marshal(event)
		if err != nil {
			return err
		}
		e.raw = append(e.raw, raw)
		e.positions = append(e.positions, c.Position)
		e.size += len(raw)
	}
	return nil
}

// Full reports that another page cannot join the batch. The envelope is not
// counted: at most one extra page is read, and Build trims the prefix exactly.
func (e *Events) Full(config store.SubscriptionConfig) bool {
	return len(e.raw) >= config.MaxEvents || e.size >= config.MaxBytes
}

// Build sizes actual UTF-8 JSON including its envelope. It selects a prefix and
// leaves the remainder for another scan; one oversized event is always complete.
// through is the last scanned position; it ends a batch that takes every event.
func Build(g store.Guard, config store.SubscriptionConfig, events *Events, through domain.Cursor, head int32, now time.Time) (store.Pending, error) {
	if config.MaxEvents < 1 || config.MaxBytes < 1 {
		return store.Pending{}, errors.New("invalid batch input")
	}
	if events == nil || len(events.raw) == 0 {
		return store.Pending{}, nil
	}
	from, err := g.ExpectedCursor.Encode()
	if err != nil {
		return store.Pending{}, err
	}
	first := g.ExpectedCursor.MCSeqno
	if g.ExpectedCursor.BlockComplete {
		first++
	}
	envelope := Envelope{Type: "events.batch", Timestamp: now.UTC(), Data: Batch{SubscriptionID: g.SubscriptionID, Network: g.ExpectedCursor.Network, Stream: g.ExpectedCursor.EventType, ConfigVersion: g.ConfigVersion, FromCursor: from, Range: ScanRange{FromMCSeqno: first}, HeadMCSeqno: head, Events: []json.RawMessage{}}}
	setEnd := func(to domain.Cursor) error {
		token, e := to.Encode()
		if e != nil {
			return e
		}
		envelope.Data.Cursor = token
		envelope.Data.Range.ToMCSeqno = to.MCSeqno
		envelope.Data.Range.Partial = !to.BlockComplete
		return nil
	}
	selected, size := 0, 0
	var to domain.Cursor
	for i, raw := range events.raw {
		if i >= config.MaxEvents {
			break
		}
		candidate := events.positions[i]
		if i == len(events.raw)-1 {
			candidate = through
		}
		if err = setEnd(candidate); err != nil {
			return store.Pending{}, err
		}
		wrapper, e := json.Marshal(envelope)
		if e != nil {
			return store.Pending{}, e
		}
		nextSize := size + len(raw)
		if i > 0 {
			nextSize++
		}
		if i > 0 && len(wrapper)+nextSize > config.MaxBytes {
			break
		}
		selected, size, to = i+1, nextSize, candidate
		if len(wrapper)+size > config.MaxBytes {
			break
		}
	}
	if err = setEnd(to); err != nil {
		return store.Pending{}, err
	}
	envelope.Data.Events = events.raw[:selected]
	body, err := json.Marshal(envelope)
	if err != nil {
		return store.Pending{}, err
	}
	id := make([]byte, 16)
	if _, err = rand.Read(id); err != nil {
		return store.Pending{}, err
	}
	return store.Pending{DeliveryID: "msg_" + base64.RawURLEncoding.EncodeToString(id), Body: body, CursorTo: to, EventCount: selected}, nil
}
