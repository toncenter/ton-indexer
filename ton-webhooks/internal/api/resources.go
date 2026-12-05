package api

import (
	"encoding/base64"
	"strconv"

	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func resource(s store.Subscription, b *source.Bounds) contract.Subscription {
	cursor, _ := s.Cursor.Encode()
	d := contract.DeliveryState{
		Cursor: cursor, PreparedThroughCursor: cursor,
		Position:      contract.Position{MCSeqno: s.Cursor.MCSeqno, BlockComplete: s.Cursor.BlockComplete},
		BlockedReason: nullable(s.BlockedReason), FailingSince: s.FailingSince,
		LastSuccessAt: s.LastSuccessAt,
	}
	if len(s.LastError) != 0 {
		d.LastError = &s.LastError
	}
	if !s.Cursor.BlockComplete {
		d.Position.Lt = new(strconv.FormatUint(s.Cursor.LT, 10))
		d.Position.Hash = new(base64.StdEncoding.EncodeToString(s.Cursor.Hash[:]))
	}
	if p := s.Pending; p != nil {
		from, _ := p.FromCursor.Encode()
		d.PreparedThroughCursor, _ = p.CursorTo.Encode()
		d.Pending = &contract.Pending{WebhookID: p.DeliveryID, FromCursor: from, Cursor: d.PreparedThroughCursor, Events: p.EventCount, Bytes: p.BodyBytes, Attempt: p.Attempt}
		d.NextAttemptAt = p.NextAttemptAt
	}
	if b != nil {
		d.Head = &contract.Head{MCSeqno: b.HeadMCSeqno}
		d.EarliestMCSeqno = &b.MinAvailableMCSeqno
	}
	return contract.Subscription{
		ID: s.ID, Network: s.Network, EventType: s.EventType,
		URL: s.Config.URL, Description: s.Config.Description, Filters: s.Config.Filters,
		DeliveryLimits: contract.DeliveryLimits{MaxEvents: s.Config.MaxEvents, MaxBytes: s.Config.MaxBytes},
		StartMCSeqno:   s.StartMCSeqno, ConfigVersion: s.ConfigVersion,
		Status: s.Status, StatusReason: nullable(s.StatusReason), StatusChangedAt: s.StatusChangedAt,
		Suspended: s.Suspended, AddressCount: s.AddressCount,
		CreatedAt: s.CreatedAt, UpdatedAt: s.UpdatedAt, Delivery: d,
	}
}
