package domain

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"math"

	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
)

// Network and stream values are defined by the public schema. Keep aliases
// here so cursor/store logic uses the same enums without a second definition.
type Network = contract.Network
type EventType = contract.Stream

const (
	Mainnet         = contract.Mainnet
	Testnet         = contract.Testnet
	Transactions    = contract.Transactions
	JettonTransfers = contract.JettonTransfers
)

var ErrCursor = errors.New("invalid cursor")
var ErrCursorScope = errors.New("cursor network or event type mismatch")

// Cursor is an exclusive scan position. A complete block sorts after every
// transaction in that block. Complete block -1 is the initial position for start=0.
// Hash is the raw 256-bit value, never its base64 representation.
type Cursor struct {
	Network       Network
	EventType     EventType
	MCSeqno       int32
	BlockComplete bool
	LT            uint64
	Hash          [32]byte
}

func (c Cursor) Validate() error {
	if (c.Network != Mainnet && c.Network != Testnet) ||
		(c.EventType != Transactions && c.EventType != JettonTransfers) ||
		c.MCSeqno < -1 || c.LT > math.MaxInt64 ||
		(c.MCSeqno == -1 && !c.BlockComplete) ||
		(c.BlockComplete && (c.LT != 0 || c.Hash != [32]byte{})) {
		return ErrCursor
	}
	return nil
}

func Compare(a, b Cursor) (int, error) {
	if err := a.Validate(); err != nil {
		return 0, err
	}
	if err := b.Validate(); err != nil {
		return 0, err
	}
	if a.Network != b.Network || a.EventType != b.EventType {
		return 0, ErrCursorScope
	}
	if a.MCSeqno < b.MCSeqno {
		return -1, nil
	}
	if a.MCSeqno > b.MCSeqno {
		return 1, nil
	}
	if a.BlockComplete != b.BlockComplete {
		if a.BlockComplete {
			return 1, nil
		}
		return -1, nil
	}
	if a.LT < b.LT {
		return -1, nil
	}
	if a.LT > b.LT {
		return 1, nil
	}
	return bytes.Compare(a.Hash[:], b.Hash[:]), nil
}

// Encode emits v1: "WH", version, network, event type, complete flag, int32 MC,
// followed by uint64 LT and 32 raw hash bytes only for a partial block.
// This token is opaque to API clients and is not a lexicographically sortable key.
func (c Cursor) Encode() (string, error) {
	if err := c.Validate(); err != nil {
		return "", err
	}
	b := make([]byte, 10, 50)
	copy(b, "WH")
	b[2], b[3], b[4] = 1, 1, 1
	if c.Network == Testnet {
		b[3] = 2
	}
	if c.EventType == JettonTransfers {
		b[4] = 2
	}
	binary.BigEndian.PutUint32(b[6:10], uint32(c.MCSeqno))
	if c.BlockComplete {
		b[5] = 1
	} else {
		b = binary.BigEndian.AppendUint64(b, c.LT)
		b = append(b, c.Hash[:]...)
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func DecodeCursor(token string, network Network, eventType EventType) (Cursor, error) {
	var c Cursor
	if len(token) != 14 && len(token) != 67 {
		return c, ErrCursor
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || base64.RawURLEncoding.EncodeToString(b) != token || len(b) < 10 ||
		string(b[:2]) != "WH" || b[2] != 1 || b[3] < 1 || b[3] > 2 || b[4] < 1 || b[4] > 2 || b[5] > 1 {
		return c, ErrCursor
	}
	c.Network, c.EventType = Mainnet, Transactions
	if b[3] == 2 {
		c.Network = Testnet
	}
	if b[4] == 2 {
		c.EventType = JettonTransfers
	}
	c.MCSeqno, c.BlockComplete = int32(binary.BigEndian.Uint32(b[6:10])), b[5] == 1
	if c.BlockComplete {
		if len(b) != 10 {
			return Cursor{}, ErrCursor
		}
	} else {
		if len(b) != 50 {
			return Cursor{}, ErrCursor
		}
		c.LT = binary.BigEndian.Uint64(b[10:18])
		copy(c.Hash[:], b[18:])
	}
	if err := c.Validate(); err != nil {
		return Cursor{}, err
	}
	if c.Network != network || c.EventType != eventType {
		return Cursor{}, ErrCursorScope
	}
	return c, nil
}
