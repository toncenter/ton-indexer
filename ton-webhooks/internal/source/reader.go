// Package source reads bounded finalized snapshots without cold fallback.
package source

import (
	"context"
	"time"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

type Bounds struct {
	MinAvailableMCSeqno, HeadMCSeqno int32
	PostgresHeadMCSeqno              int32  `json:"-"`
	KvrocksHeadMCSeqno               *int32 `json:"-"`
}

type Disposition string

const (
	Ready    Disposition = "ready"
	Excluded Disposition = "excluded"
	NotReady Disposition = "source_not_ready"
	DataLoss Disposition = "source_data_unavailable"
)

type Candidate struct {
	Position            domain.Cursor // receiver transaction for jetton_transfers
	Disposition         Disposition
	Reason              string
	Transaction         *models.Transaction
	JettonTransfer      *models.JettonTransfer
	ReceiverTransaction *models.Transaction
	Event               *TransactionEvent
	JettonEvent         *JettonEvent
}

type Page struct {
	Candidates     []Candidate
	ScannedThrough domain.Cursor
	// Status applies to scanning, not an individual excluded candidate. Never
	// advance past a missing dependency. No rows alone does not complete a block.
	Status Disposition
	Reason string
}

const MaxSnapshotDuration = 10 * time.Second

type Limits struct {
	MaxRows     int
	MaxDuration time.Duration
}
type Reader interface {
	// Open pins one read-only snapshot and, when enabled, one Kvrocks node.
	Open(context.Context, domain.Network, domain.EventType, Limits) (Session, error)
}
type Session interface {
	Bounds() Bounds
	Read(context.Context, domain.Cursor, TransactionFilter) (Page, error)
	Discover(context.Context, domain.Cursor) (*Discovery, error)
	Materialize(context.Context, *Discovery, TransactionFilter) (Page, error)
	Close(context.Context) error
}

// Accounts are normalized before matching. No addresses means no matches.
type TransactionFilter struct {
	Accounts []models.AccountAddress
	Opcodes  []uint32 // unsigned wire bits, including 0xffffffff for bounce
}

type TransactionEvent = contract.TransactionEvent

type TransactionCandidate struct {
	Position domain.Cursor
	Account  models.AccountAddress
	Opcode   *uint32
}

// Discovery is owned by its snapshot. Its private copy prevents callers from
// advancing through positions that were never checked by the reader.
type Discovery struct {
	owner          *transactionSession
	start, through domain.Cursor
	status         Disposition
	reason         string
	candidates     []TransactionCandidate
}

func (d *Discovery) Candidates() []TransactionCandidate {
	r := append([]TransactionCandidate(nil), d.candidates...)
	for i := range r {
		if r[i].Opcode != nil {
			op := *r[i].Opcode
			r[i].Opcode = &op
		}
	}
	return r
}

// Select narrows materialization, never the range proved by discovery. Indices
// refer to Candidates, preserving their original order and snapshot ownership.
func (d *Discovery) Select(indices []int) *Discovery {
	out := *d
	out.candidates = make([]TransactionCandidate, 0, len(indices))
	for _, i := range indices {
		out.candidates = append(out.candidates, d.candidates[i])
	}
	return &out
}
