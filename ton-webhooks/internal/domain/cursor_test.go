package domain

import (
	"encoding/base64"
	"errors"
	"math"
	"testing"
)

func TestCursorRoundTripAndOrder(t *testing.T) {
	positions := []Cursor{
		{Mainnet, Transactions, -1, true, 0, [32]byte{}},
		{Mainnet, Transactions, 0, false, 0, [32]byte{}},
		{Mainnet, Transactions, 0, false, 0, [32]byte{255}},
		{Mainnet, Transactions, 0, false, math.MaxInt64, [32]byte{}},
		{Mainnet, Transactions, 0, true, 0, [32]byte{}},
		{Mainnet, Transactions, math.MaxInt32, true, 0, [32]byte{}},
	}
	for i, c := range positions {
		token, err := c.Encode()
		if err != nil {
			t.Fatal(err)
		}
		got, err := DecodeCursor(token, Mainnet, Transactions)
		if err != nil || got != c {
			t.Fatalf("round trip %d: %+v %v", i, got, err)
		}
		for j, other := range positions {
			cmp, err := Compare(c, other)
			if err != nil || (i < j && cmp >= 0) || (i == j && cmp != 0) || (i > j && cmp <= 0) {
				t.Fatalf("order %d,%d: %d %v", i, j, cmp, err)
			}
		}
		for _, scope := range []Cursor{{Network: Testnet, EventType: Transactions}, {Network: Mainnet, EventType: JettonTransfers}} {
			if _, err := DecodeCursor(token, scope.Network, scope.EventType); !errors.Is(err, ErrCursorScope) {
				t.Fatal("accepted wrong scope")
			}
		}
	}
	for _, network := range []Network{Mainnet, Testnet} {
		for _, event := range []EventType{Transactions, JettonTransfers} {
			c := Cursor{Network: network, EventType: event, MCSeqno: 1, BlockComplete: true}
			s, _ := c.Encode()
			got, err := DecodeCursor(s, network, event)
			if got != c || err != nil {
				t.Fatal(got, err)
			}
		}
	}
}

func TestRejectMalformedCursor(t *testing.T) {
	c := Cursor{Network: Mainnet, EventType: Transactions, MCSeqno: 100, BlockComplete: true}
	s, _ := c.Encode()
	for _, bad := range []string{"", s + "=", s + "\n", "!!" + s[2:], s[:len(s)-1]} {
		if _, err := DecodeCursor(bad, Mainnet, Transactions); err == nil {
			t.Fatal("accepted malformed token")
		}
	}
	raw, _ := base64.RawURLEncoding.DecodeString(s)
	for _, mutation := range []struct {
		offset int
		value  byte
	}{{0, 0}, {2, 2}, {3, 0}, {3, 3}, {4, 3}, {5, 0}, {5, 2}} {
		b := append([]byte(nil), raw...)
		b[mutation.offset] = mutation.value
		if _, err := DecodeCursor(base64.RawURLEncoding.EncodeToString(b), Mainnet, Transactions); err == nil {
			t.Fatal("accepted invalid layout", mutation)
		}
	}
	for _, change := range []func(*Cursor){
		func(c *Cursor) { c.MCSeqno = -2 }, func(c *Cursor) { c.Network = "unknown" }, func(c *Cursor) { c.EventType = "other" },
		func(c *Cursor) { c.Hash[0] = 1 }, func(c *Cursor) { c.LT = 1 },
		func(c *Cursor) { c.BlockComplete = false; c.MCSeqno = -1 },
		func(c *Cursor) { c.BlockComplete = false; c.LT = math.MaxUint64 },
	} {
		bad := c
		change(&bad)
		if _, err := bad.Encode(); err == nil {
			t.Fatal("accepted out-of-range cursor", bad)
		}
	}
}

func FuzzCursorDecode(f *testing.F) {
	s, _ := (Cursor{Network: Mainnet, EventType: Transactions, BlockComplete: true}).Encode()
	f.Add(s)
	f.Add("")
	f.Fuzz(func(t *testing.T, token string) {
		c, err := DecodeCursor(token, Mainnet, Transactions)
		if err != nil {
			return
		}
		encoded, err := c.Encode()
		if err != nil || encoded != token {
			t.Fatal("noncanonical cursor accepted")
		}
	})
}
