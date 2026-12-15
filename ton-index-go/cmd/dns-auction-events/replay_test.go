package main

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type v3Tx struct {
	Account      string `json:"account"`
	Hash         string `json:"hash"`
	Lt           string `json:"lt"`
	Now          int64  `json:"now"`
	McBlockSeqno int32  `json:"mc_block_seqno"`
	Description  struct {
		Aborted   bool `json:"aborted"`
		ComputePh struct {
			Success bool `json:"success"`
		} `json:"compute_ph"`
	} `json:"description"`
	InMsg *struct {
		Source         *string `json:"source"`
		Value          *string `json:"value"`
		Opcode         *string `json:"opcode"`
		Bounced        bool    `json:"bounced"`
		MessageContent *struct {
			Body string `json:"body"`
		} `json:"message_content"`
	} `json:"in_msg"`
	OutMsgs []struct {
		Destination *string `json:"destination"`
		Value       *string `json:"value"`
		Opcode      *string `json:"opcode"`
	} `json:"out_msgs"`
}

func parseHexOpcode(s *string) uint32 {
	if s == nil || *s == "" {
		return 0
	}
	v, err := strconv.ParseInt(*s, 0, 64)
	if err != nil {
		return 0
	}
	return uint32(v)
}

func loadV3Fixture(t *testing.T, name string) (string, []replayTx) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	var txs []v3Tx
	if err := json.Unmarshal(raw, &txs); err != nil {
		t.Fatalf("unmarshal fixture %s: %v", name, err)
	}
	if len(txs) == 0 {
		t.Fatalf("empty fixture %s", name)
	}
	out := make([]replayTx, 0, len(txs))
	for _, tx := range txs {
		lt, err := strconv.ParseUint(tx.Lt, 10, 64)
		if err != nil {
			t.Fatalf("parse lt %q: %v", tx.Lt, err)
		}
		rtx := replayTx{
			McSeqno:        tx.McBlockSeqno,
			Hash:           tx.Hash,
			Lt:             lt,
			Now:            tx.Now,
			Aborted:        tx.Description.Aborted,
			ComputeSuccess: tx.Description.ComputePh.Success,
		}
		if tx.InMsg != nil {
			in := &replayInMsg{
				Opcode:  parseHexOpcode(tx.InMsg.Opcode),
				Bounced: tx.InMsg.Bounced,
			}
			if tx.InMsg.Source != nil {
				in.Source = *tx.InMsg.Source
			}
			if tx.InMsg.Value != nil {
				in.Value = *tx.InMsg.Value
			}
			if tx.InMsg.MessageContent != nil {
				in.BodyB64 = tx.InMsg.MessageContent.Body
			}
			rtx.InMsg = in
		}
		for _, o := range tx.OutMsgs {
			om := replayOutMsg{Opcode: parseHexOpcode(o.Opcode)}
			if o.Destination != nil {
				om.Destination = *o.Destination
			}
			if o.Value != nil {
				om.Value = *o.Value
			}
			rtx.OutMsgs = append(rtx.OutMsgs, om)
		}
		out = append(out, rtx)
	}
	return txs[0].Account, out
}

func TestReplayRealItemHistories(t *testing.T) {
	mainnetParams, ok := paramsForCollection(mainnetTonCollection)
	if !ok {
		t.Fatal("missing mainnet params")
	}

	type checkEvent struct {
		idx        int
		txHash     string
		txLt       uint64
		utime      int64
		mcSeqno    int32
		hasClaim   bool
		hasRelease bool
		bidder     string
		bidAmount  string
		bidOpens   string
		bidEndTime int64
		outbidAddr string
		outbidAmt  string
		hasBid     bool
	}

	tests := []struct {
		name      string
		fixture   string
		wantCount int
		checks    []checkEvent
	}{
		{
			name:      "88BDC2CC_bids_claims_and_releases",
			fixture:   "88BDC2CC.json",
			wantCount: 24,
			checks: []checkEvent{
				{
					idx: 0, txHash: "8Hec8nJ2Tk6uOQ4IvpNlgFWe2q9JJAZ6yhuiDXJFuZU=", txLt: 34048858000005, utime: 1672328402, mcSeqno: 26166589,
					hasBid: true, bidder: "0:F30E48DD241420E09C03A4C1FA823FD88492C7B4A03A9B3C23C34800CEB91606",
					bidAmount: "5862467000", bidOpens: "deploy", bidEndTime: 1672328402 + 354300,
				},
				{
					idx: 1, txHash: "z4+zuh9C46dzK5Y2KZiuaIwEPL6JXprdie7HroVYZbg=", txLt: 34156980000003, utime: 1672684707, mcSeqno: 26266146,
					hasClaim: true,
				},
				{
					idx: 2, txHash: "7Nl6aSBHCYjarBGQ5vtSpm5Ji70QQiGbrmih2m5kl58=", txLt: 52582441000003, utime: 1736035217, mcSeqno: 43633294,
					hasRelease: true,
					hasBid:     true, bidder: "0:BCA3D159C0EA5797EDC926437D779F2A236C57DF40649FECF5B37F5F6BDD39BF",
					bidAmount: "1000000000", bidOpens: "release", bidEndTime: 1736035217 + 604800,
				},
				{
					idx: 21, txHash: "9J/bnOe/IKVr2lzHVG4TOpAOGu1DAcWpnv5VdYk9IJg=",
					txLt: 52834835000001, utime: 1736666709, mcSeqno: 43872930,
					hasBid: true, bidder: "0:6540EEDC059E667A3F8475C718251D2FF5514348A622838E0AFB2610B85C43F2",
					bidAmount: "4886683878", bidEndTime: 1736666709 + 3600,
					outbidAddr: "0:7108EB2D3D6BC80036DA61805AA468707D164211952E8B9A763841475346BFC1", outbidAmt: "4653984646",
				},
				{
					idx: 22, txHash: "Ie/VipzBCoEW2fGsNOWrp6drsDTLH1H04w8osgvxOR8=", txLt: 64122209000003, utime: 1764419937,
					hasClaim: true,
				},
				{
					idx: 23, txHash: "t82hC/6tR0Kh/4gis7ejVJrgLYHDUGI9oFwCRTwv98U=", txLt: 120073139000040, utime: 1796043101,
					hasRelease: true,
					hasBid:     true, bidder: "0:0C293593D25DBB037AE4A160D69977ADFBA3ED96BA043661EDD617ACB79E1684",
					bidAmount: "1000000000", bidOpens: "release", bidEndTime: 1796043101 + 604800,
				},
			},
		},
		{
			name:      "AC0A9CCE_claim_without_fill_up",
			fixture:   "AC0A9CCE.json",
			wantCount: 2,
			checks: []checkEvent{
				{
					idx: 0, txHash: "wHcX//rYUC/qVcjYXO3nW1oMz88IXTvXWwxMfjdy070=", txLt: 120708998000016, utime: 1796297183, mcSeqno: 109409971,
					hasBid: true, bidder: "0:201934596C24402BAA237B7E10C536B9548F8242EC4B7ECF8A071E418EFFE671",
					bidAmount: "997201731", bidOpens: "deploy", bidEndTime: 1796297183 + 3600,
				},
				{
					idx: 1, txHash: "et41BbL9Ig7tGfDM+kWcNCQPiDzmtW52PZP03+bHYAE=", txLt: 120718724000012, utime: 1796301069,
					hasClaim: true,
				},
			},
		},
		{
			name:      "EBB5B2FA_transfers_then_release_without_payout",
			fixture:   "EBB5B2FA.json",
			wantCount: 3,
			checks: []checkEvent{
				{
					idx: 0, txHash: "Run2jSk0TkPBX9/DyfrE82bG4YcWY4GJA2wvCPqkE+M=", txLt: 46867646000001, utime: 1717371140, mcSeqno: 38182437,
					hasBid: true, bidder: "0:964283278C4622BCD381E3B58F37E08617264181C6288007E9F6F942D0FF80FC",
					bidAmount: "4983557200", bidOpens: "deploy", bidEndTime: 1717371140 + 3600,
				},
				{
					idx: 1, txHash: "M2ArxQAi4Ro34uem3T1xO2Bhr7+I1ldte/eMWmk3PIE=", txLt: 46874892000001, utime: 1717404754,
					hasClaim: true,
				},
				{
					idx: 2, txHash: "OudMV9zW0JKXL+FR4pcYBKzGvB1T4Lfo+05aZAelk/g=", txLt: 65805552000003, utime: 1768431436,
					hasRelease: true,
					hasBid:     true, bidder: "0:26AF50BCBAC17CF6FB853F499D4F56657E77FA3A56180ACBC059EFE3D6390AE3",
					bidAmount: "1000000000", bidOpens: "release", bidEndTime: 1768431436 + 604800,
				},
			},
		},
		{
			name:      "519437F4_release_with_payout_bid_and_failed_bid",
			fixture:   "519437F4.json",
			wantCount: 4,
			checks: []checkEvent{
				{
					idx: 0, txHash: "fKJwx/QtP4xBpVu/99RRW0O3T8NlGmma8fH8tkQ001Q=", txLt: 33622829000005, utime: 1670929057, mcSeqno: 25770379,
					hasBid: true, bidder: "0:E49F645F3B1FFC7F1343ADA1DE66228424C7A827D20CD4D6E8EB1B3EFE09AF93",
					bidAmount: "65580287000", bidOpens: "deploy", bidEndTime: 1670929057 + 404400,
				},
				{
					idx: 1, txHash: "giDnBDyDYbCLUBL4OLO7U2TCYmJ0SsZYyYskM8BLn04=", txLt: 40642372000003, utime: 1693742100,
					hasClaim: true,
				},
				{
					idx: 2, txHash: "p7DZQRUsrIGCtqDn9Ra7cmXcdERf3gjV8zmpOeOHWSs=", txLt: 71229001000003, utime: 1776484407,
					hasRelease: true,
					hasBid:     true, bidder: "0:1F00019339E0D0A100FBB145D137510527498C05B78C9B3370044BD3C7E7AEBA",
					bidAmount: "10000000000", bidOpens: "release", bidEndTime: 1776484407 + 604800,
				},
				{
					idx: 3, txLt: 72732293000003, utime: 1777087731,
					hasBid: true, bidder: "0:AA6A152603FE70567821E9E4A2671155C9996386B28BC16AF134C6A49F1B2D01",
					bidAmount: "10500000000", bidEndTime: 1777087731 + 3600,
					outbidAddr: "0:1F00019339E0D0A100FBB145D137510527498C05B78C9B3370044BD3C7E7AEBA", outbidAmt: "10000000000",
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			itemAddr, txs := loadV3Fixture(t, tc.fixture)
			events, err := replayItemTransactions(itemAddr, mainnetTonCollection, mainnetParams, txs)
			if err != nil {
				t.Fatalf("replayItemTransactions: %v", err)
			}
			if len(events) != tc.wantCount {
				t.Fatalf("event count = %d, want %d", len(events), tc.wantCount)
			}
			for _, ck := range tc.checks {
				ev := events[ck.idx]
				if ev.SchemaVersion != 1 {
					t.Errorf("ev[%d].SchemaVersion = %d, want 1", ck.idx, ev.SchemaVersion)
				}
				if ck.txHash != "" && string(ev.TxHash) != ck.txHash {
					t.Errorf("ev[%d].TxHash = %q, want %q", ck.idx, ev.TxHash, ck.txHash)
				}
				if ck.txLt != 0 && ev.TxLt != ck.txLt {
					t.Errorf("ev[%d].TxLt = %d, want %d", ck.idx, ev.TxLt, ck.txLt)
				}
				if ck.utime != 0 && ev.Utime != ck.utime {
					t.Errorf("ev[%d].Utime = %d, want %d", ck.idx, ev.Utime, ck.utime)
				}
				if ck.mcSeqno != 0 && ev.SourceMcSeqno != ck.mcSeqno {
					t.Errorf("ev[%d].SourceMcSeqno = %d, want %d", ck.idx, ev.SourceMcSeqno, ck.mcSeqno)
				}
				if (ev.Claim != nil) != ck.hasClaim {
					t.Fatalf("ev[%d].Claim present = %v, want %v", ck.idx, ev.Claim != nil, ck.hasClaim)
				}
				if (ev.Release != nil) != ck.hasRelease {
					t.Fatalf("ev[%d].Release present = %v, want %v", ck.idx, ev.Release != nil, ck.hasRelease)
				}
				if (ev.Bid != nil) != ck.hasBid {
					t.Fatalf("ev[%d].Bid present = %v, want %v", ck.idx, ev.Bid != nil, ck.hasBid)
				}
				if ck.hasBid {
					if string(ev.Bid.Bidder) != ck.bidder {
						t.Errorf("ev[%d].Bid.Bidder = %q, want %q", ck.idx, ev.Bid.Bidder, ck.bidder)
					}
					if ev.Bid.Amount != ck.bidAmount {
						t.Errorf("ev[%d].Bid.Amount = %q, want %q", ck.idx, ev.Bid.Amount, ck.bidAmount)
					}
					if ev.Bid.Opens != ck.bidOpens {
						t.Errorf("ev[%d].Bid.Opens = %q, want %q", ck.idx, ev.Bid.Opens, ck.bidOpens)
					}
					if ev.Bid.AuctionEndTime == nil || *ev.Bid.AuctionEndTime != ck.bidEndTime {
						t.Errorf("ev[%d].Bid.AuctionEndTime = %v, want %d", ck.idx, ev.Bid.AuctionEndTime, ck.bidEndTime)
					}
					if ck.outbidAddr != "" {
						if ev.Bid.Outbid == nil {
							t.Fatalf("ev[%d].Bid.Outbid is nil", ck.idx)
						}
						if string(ev.Bid.Outbid.Address) != ck.outbidAddr || ev.Bid.Outbid.Amount != ck.outbidAmt {
							t.Errorf("ev[%d].Bid.Outbid = %+v, want {%s %s}", ck.idx, ev.Bid.Outbid, ck.outbidAddr, ck.outbidAmt)
						}
					} else if ev.Bid.Outbid != nil {
						t.Errorf("ev[%d].Bid.Outbid = %+v, want nil", ck.idx, ev.Bid.Outbid)
					}
				}
			}
		})
	}
}

func makeDeployBodyB64(t *testing.T, rawAddr string) string {
	t.Helper()
	addr, err := address.ParseRawAddr(rawAddr)
	if err != nil {
		t.Fatalf("parse raw addr %s: %v", rawAddr, err)
	}
	c := cell.BeginCell().MustStoreAddr(addr).EndCell()
	return base64.StdEncoding.EncodeToString(c.ToBOC())
}

func TestReplaySyntheticEdgeCases(t *testing.T) {
	itemAddr := "0:1111111111111111111111111111111111111111111111111111111111111111"
	alice := "0:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	bob := "0:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
	testnetParams, ok := paramsForCollection(testnetTonCollection)
	if !ok {
		t.Fatal("missing testnet params")
	}

	txs := []replayTx{
		{
			McSeqno: 100, Hash: "tx_deploy", Lt: 10, Now: 1750000000, ComputeSuccess: true,
			InMsg: &replayInMsg{
				Source: testnetTonCollection, Value: "997000000", Opcode: 0,
				BodyB64: makeDeployBodyB64(t, alice),
			},
		},
		{
			McSeqno: 101, Hash: "tx_refund", Lt: 20, Now: 1750000010, ComputeSuccess: true,
			InMsg: &replayInMsg{Source: testnetTonCollection, Value: "1000000000", Opcode: 0},
		},
		{
			McSeqno: 102, Hash: "tx_bounced", Lt: 25, Now: 1750000020, ComputeSuccess: true,
			InMsg: &replayInMsg{Source: bob, Value: "2000000000", Opcode: 0, Bounced: true},
		},
		{
			McSeqno: 103, Hash: "tx_bid", Lt: 30, Now: 1750000050, ComputeSuccess: true,
			InMsg:   &replayInMsg{Source: bob, Value: "2000000000", Opcode: 0},
			OutMsgs: []replayOutMsg{{Opcode: opOutbidNotification, Destination: alice, Value: "997000000"}},
		},
		{
			McSeqno: 104, Hash: "tx_op0_after", Lt: 40, Now: 1750000200, ComputeSuccess: true,
			InMsg: &replayInMsg{Source: bob, Value: "100000000", Opcode: 0},
		},
		{
			McSeqno: 200, Hash: "tx_forfeit", Lt: 50, Now: 1750000050 + 31622401, ComputeSuccess: true,
			InMsg:   &replayInMsg{Source: alice, Value: "1000000000", Opcode: opDNSBalanceRelease},
			OutMsgs: []replayOutMsg{{Opcode: 0x370fec51, Destination: testnetTonCollection, Value: "990000000"}},
		},
	}

	events, err := replayItemTransactions(itemAddr, testnetTonCollection, testnetParams, txs)
	if err != nil {
		t.Fatalf("replayItemTransactions: %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("got %d events, want 3", len(events))
	}
	if events[0].SchemaVersion != 1 || events[0].Bid == nil || events[0].Bid.Opens != "deploy" || *events[0].Bid.AuctionEndTime != 1750000060 {
		t.Fatalf("unexpected deploy event: %+v", events[0])
	}
	if events[1].SchemaVersion != 1 || events[1].Bid == nil || *events[1].Bid.AuctionEndTime != 1750000110 || events[1].Bid.Outbid == nil {
		t.Fatalf("unexpected bid event: %+v", events[1])
	}
	f := events[2]
	if f.SchemaVersion != 1 || f.Claim == nil || f.Release == nil {
		t.Fatalf("unexpected forfeit event: %+v", f)
	}
	wantForfeitEnd := int64((1750000050 + 31622401) + 300)
	if f.Bid == nil || string(f.Bid.Bidder) != alice || f.Bid.Opens != "release" || *f.Bid.AuctionEndTime != wantForfeitEnd {
		t.Fatalf("unexpected forfeit bid: %+v", f.Bid)
	}
}
