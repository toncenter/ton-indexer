// Package store implements atomic state transitions in the separate service DB.
// Inputs are normalized internal commands, not HTTP request DTOs.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

var (
	ErrNotFound    = errors.New("subscription not found")
	ErrConflict    = errors.New("state or idempotency conflict")
	ErrQuota       = errors.New("owner quota exceeded")
	ErrStale       = errors.New("stale worker state or lease")
	ErrInvalid     = errors.New("invalid store command")
	ErrStartTooOld = errors.New("next position is outside hot history")
	ErrNotDue      = errors.New("delivery is not due")
	ErrSuspended   = errors.New("owner is suspended")
	ErrRateLimited = errors.New("test delivery is rate limited")
	ErrCapacity    = errors.New("storage admission watermark reached")
)

const BatchSize = 64

// MaxDescriptionLength bounds a subscription description in characters.
const MaxDescriptionLength = 256
const CheckpointInterval = 30 * time.Second

type Guard struct {
	SubscriptionID string
	WorkerID       string
	ConfigVersion  int64
	LeaseToken     int64
	ExpectedCursor domain.Cursor
}
type Claim struct {
	Guard      Guard
	LeaseUntil time.Time
}
type Pending struct {
	FromCursor    domain.Cursor
	BodyBytes     int64
	Attempt       int
	NextAttemptAt *time.Time
	DeliveryID    string
	Body          []byte `json:"-"`
	CursorTo      domain.Cursor
	EventCount    int
}
type Attempt struct {
	ID            string
	DeliveryID    string
	Number        int
	Body          []byte
	TargetURL     string
	SigningSecret []byte
}
type Result struct {
	StatusCode      int
	ErrorCode       string // sanitized category, never upstream text
	RetryAfter      time.Duration
	Duration        time.Duration
	ResponseSnippet string // sanitized and capped again before persistence
}
type Owner struct {
	ID                             string
	MaxSubscriptions, MaxAddresses int
}
type SubscriptionConfig struct {
	URL, Description    string
	Filters             json.RawMessage
	MaxEvents, MaxBytes int
}
type Idempotency struct {
	Key         string
	RequestHash [32]byte
}
type CreateSubscription struct {
	Owner          Owner
	IdempotencyKey string
	RequestHash    [32]byte // normalized client input, BEFORE resolving latest
	Network        domain.Network
	EventType      domain.EventType
	StartMCSeqno   int32
	// Optional lazy resolution runs only after checking the idempotency record.
	ResolveStart func(context.Context) (StartPosition, error)
	Config       SubscriptionConfig
	Addresses    []string
}
type SubscriptionRef struct {
	OwnerID, SubscriptionID string
	ExpectedConfigVersion   int64 // zero means no client-side version precondition
	Idempotency             Idempotency
	// Resume checks retention when the source supplied a trustworthy boundary.
	EarliestMCSeqno *int32
	ResolveEarliest func(context.Context) (*int32, error)
}
type Subscription struct {
	CreatedAt, UpdatedAt, StatusChangedAt time.Time
	LastError                             json.RawMessage
	LastRetentionWarningAt                *time.Time
	ID, OwnerID                           string
	Network                               domain.Network
	EventType                             domain.EventType
	StartMCSeqno                          int32
	ConfigVersion                         int64
	Config                                SubscriptionConfig
	AddressCount                          int64
	Status, StatusReason                  string
	Suspended                             bool
	Cursor                                domain.Cursor
	Pending                               *Pending
	BlockedReason                         string
	FailingSince, LastSuccessAt           *time.Time
	Lease                                 Claim
}

// StartPosition is persisted with the idempotent create response.
type StartPosition struct{ MCSeqno, HeadMCSeqno, MinAvailableMCSeqno int32 }

type CreatedSubscription struct {
	SourcePosition *StartPosition
	ID             string
	StartMCSeqno   int32
	Secret         string
	Subscription   Subscription
}
type Change struct {
	Subscription   Subscription
	EffectiveAfter domain.Cursor
	Added, Removed int
}
type AddressChange struct{ Add, Remove []string }
type Snapshot struct {
	Guard     Guard
	Config    SubscriptionConfig
	Addresses []string
}
type Checkpoint struct {
	Guard Guard
	To    domain.Cursor
}
type OutboxEvent struct {
	ID, OwnerID, Kind, ClaimToken string
	SubscriptionID                *string
	Payload                       json.RawMessage
	ClaimUntil                    time.Time
}
type OutboxAck struct{ ID, Token string }
