//go:build integration

package integration

import (
	"testing"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
)

func TestJettonSelectionWithUnknownRouting(t *testing.T) {
	f, c, reader, filter := fullJetton(t, "standalone")
	f.exec(t, "delete from jetton_transfers")
	f.exec(t, "update messages set source=null, bounced=null where direction='in' and tx_hash=$1::text::tonhash", string(c.Receiver.Hash))
	start := jettonStart(c.Receiver.MC)
	s := openJetton(t, f, reader, 100)
	d, err := s.Discover(f.ctx, start)
	storeOK(t, err)
	if candidates := d.Candidates(); len(candidates) != 1 || candidates[0].RoutingComplete {
		t.Fatal("expected one unidentified transfer", candidates)
	}
	subscribed, err := d.Filter(filter)
	storeOK(t, err)
	empty, err := d.Filter(source.JettonFilter{})
	storeOK(t, err)
	for _, selection := range []source.JettonSelection{subscribed, d.Select([]int{0})} {
		page, err := s.Materialize(f.ctx, selection)
		storeOK(t, err)
		if page.Status != source.NotReady || page.ScannedThrough != start || page.Reason != "missing_receiver_status" {
			t.Fatal("advanced past an unresolved transfer", page)
		}
	}
	for _, selection := range []source.JettonSelection{empty, d.Select(nil)} {
		page, err := s.Materialize(f.ctx, selection)
		storeOK(t, err)
		if page.Status != source.Ready || !page.ScannedThrough.BlockComplete || page.ScannedThrough.MCSeqno != c.Receiver.MC || len(page.Candidates) != 0 {
			t.Fatal("unselected transfer blocked an empty subscription", page)
		}
	}
}

// A successful ordinary receiver can accept the opcode without being a jetton
// wallet. The sender-controlled transfer destination must not pin that owner's
// cursor after the block and ownership index are finalized.
func TestJettonUnrecognizedReceiverCannotBlockOwner(t *testing.T) {
	for _, mode := range []string{"standalone", "hot"} {
		t.Run(mode, func(t *testing.T) {
			f, c, r, _ := fullJetton(t, mode)
			f.deletePayload(t, "jetton_wallets", string(c.Receiver.Account))
			filter := source.JettonFilter{Accounts: []models.AccountAddress{c.Transfer.Destination}, Direction: "incoming"}
			for attempt := 0; attempt < 2; attempt++ {
				p := readJetton(t, f, r, jettonStart(c.Receiver.MC), filter)
				if p.Status != source.Ready || !p.ScannedThrough.BlockComplete || p.ScannedThrough.MCSeqno != c.Receiver.MC || len(jettonEvents(p)) != 0 {
					t.Fatalf("finalized non-wallet pins victim cursor: %+v", p)
				}
			}
		})
	}
}

func TestJettonColdSenderOnlyBlocksMatchingOwners(t *testing.T) {
	for _, mode := range []string{"standalone", "hot"} {
		t.Run(mode, func(t *testing.T) {
			f, c, r, _ := fullJetton(t, mode)
			f.exec(t, "delete from messages where tx_hash=$1::text::tonhash", string(c.Sender.Hash))
			f.exec(t, "delete from transactions where hash=$1::text::tonhash", string(c.Sender.Hash))
			f.exec(t, "delete from jetton_transfers")
			f.exec(t, "delete from blocks where mc_block_seqno < $1", c.Receiver.MC)
			f.exec(t, "update blocks set start_lt=$1", c.Incoming.CreatedLT+1)
			for _, filter := range []source.JettonFilter{
				{Accounts: []models.AccountAddress{fixtureAccount}},
				{Accounts: []models.AccountAddress{c.Transfer.Destination}, Direction: "outgoing"},
				{Accounts: []models.AccountAddress{c.Transfer.Source}, Direction: "incoming"},
				{Accounts: []models.AccountAddress{c.Transfer.Destination}, Masters: []models.AccountAddress{fixtureAccount}},
			} {
				p := readJetton(t, f, r, jettonStart(c.Receiver.MC), filter)
				if p.Status != source.Ready || p.ScannedThrough.MCSeqno != c.Receiver.MC || len(jettonEvents(p)) != 0 {
					t.Fatal("unrelated filter blocked by cold sender", p)
				}
			}
			for _, owner := range []models.AccountAddress{c.Transfer.Source, c.Transfer.Destination} {
				p := readJetton(t, f, r, jettonStart(c.Receiver.MC), source.JettonFilter{Accounts: []models.AccountAddress{owner}})
				if p.Status != source.DataLoss || p.ScannedThrough != jettonStart(c.Receiver.MC) {
					t.Fatal("matching owner silently skipped missing sender payload", p)
				}
			}
		})
	}
}
