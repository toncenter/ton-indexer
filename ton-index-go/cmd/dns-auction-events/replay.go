package main

import (
	"encoding/base64"
	"fmt"
	"strings"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

const (
	mainnetTonCollection = "0:B774D95EB20543F186C06B371AB88AD704F7E256130CAF96189368A7D0CB6CCF"
	testnetTonCollection = "0:E33ED33A42EB2032059F97D90C706F8400BB256D32139CA707F1564AD699C7DD"

	opOutbidNotification uint32 = 0x557cea20
	opDNSBalanceRelease  uint32 = 0x4ed14b65
)

type networkParams struct {
	StartDuration int64
	EndDuration   int64
	Prolongation  int64
	RampStart     int64
	OneMonth      int64
}

func (p networkParams) deployDuration(now int64) int64 {
	months := (now - p.RampStart) / p.OneMonth
	if months < 0 {
		months = 0
	}
	if months > 12 {
		months = 12
	}
	return p.StartDuration - (p.StartDuration-p.EndDuration)*months/12
}

var tonCollections = []struct {
	root   string
	params networkParams
}{
	{
		root: mainnetTonCollection,
		params: networkParams{
			StartDuration: 604800,
			EndDuration:   3600,
			Prolongation:  3600,
			RampStart:     1659171600,
			OneMonth:      2592000,
		},
	},
	{
		root: testnetTonCollection,
		params: networkParams{
			StartDuration: 300,
			EndDuration:   60,
			Prolongation:  60,
			RampStart:     1659171600,
			OneMonth:      2592000,
		},
	},
}

func paramsForCollection(collection string) (networkParams, bool) {
	col := strings.ToUpper(collection)
	for _, entry := range tonCollections {
		if entry.root == col {
			return entry.params, true
		}
	}
	return networkParams{}, false
}

type replayInMsg struct {
	Source   string
	Value    string
	Opcode   uint32
	Bounced  bool
	BodyHash string
	BodyB64  string
}

type replayOutMsg struct {
	Opcode      uint32
	Destination string
	Value       string
}

type replayTx struct {
	McSeqno        int32
	Hash           string
	Lt             uint64
	Now            int64
	Aborted        bool
	ComputeSuccess bool
	InMsg          *replayInMsg
	OutMsgs        []replayOutMsg
}

type replayAuction struct {
	maxBidAddr   string
	maxBidAmount string
	endTime      int64
}

func decodeDeployBidder(bodyB64 string) (string, error) {
	if bodyB64 == "" {
		return "", fmt.Errorf("empty deploy body")
	}
	boc, err := base64.StdEncoding.DecodeString(bodyB64)
	if err != nil {
		return "", fmt.Errorf("decode deploy body base64: %w", err)
	}
	c, err := cell.FromBOC(boc)
	if err != nil {
		return "", fmt.Errorf("parse deploy body BOC: %w", err)
	}
	addr, err := c.BeginParse().LoadAddr()
	if err != nil {
		return "", fmt.Errorf("load deploy bidder address: %w", err)
	}
	if addr == nil || addr.IsAddrNone() {
		return "", fmt.Errorf("deploy bidder is addr_none")
	}
	return fmt.Sprintf("%d:%X", addr.Workchain(), addr.Data()), nil
}

func isEffectiveTx(tx replayTx) bool {
	return !tx.Aborted && tx.ComputeSuccess && tx.InMsg != nil && tx.InMsg.Source != "" && !tx.InMsg.Bounced
}

// replayItemTransactions applies the nft-item.fc auction rules to an item's transactions in lt order
// and returns one record per transaction with a claim, release or bid.
func replayItemTransactions(itemAddr, collectionAddr string, params networkParams, txs []replayTx) ([]models.DNSAuctionEvent, error) {
	itemAddr = strings.ToUpper(itemAddr)
	collectionAddr = strings.ToUpper(collectionAddr)

	var (
		events      []models.DNSAuctionEvent
		initialized bool
		cur         *replayAuction
	)

	for _, tx := range txs {
		if !isEffectiveTx(tx) {
			continue
		}
		in := tx.InMsg
		src := strings.ToUpper(in.Source)
		op := in.Opcode
		now := tx.Now

		var outbid *replayOutMsg
		for i := range tx.OutMsgs {
			if tx.OutMsgs[i].Opcode == opOutbidNotification {
				outbid = &tx.OutMsgs[i]
				break
			}
		}

		if src == collectionAddr {
			if !initialized {
				initialized = true
				bidder, err := decodeDeployBidder(in.BodyB64)
				if err != nil {
					return nil, fmt.Errorf("item %s deploy tx %s: %w", itemAddr, tx.Hash, err)
				}
				endTime := now + params.deployDuration(now)
				cur = &replayAuction{
					maxBidAddr:   bidder,
					maxBidAmount: in.Value,
					endTime:      endTime,
				}
				events = append(events, models.DNSAuctionEvent{
					SchemaVersion:  1,
					SourceMcSeqno:  tx.McSeqno,
					TxHash:         models.HashType(tx.Hash),
					TxLt:           tx.Lt,
					Utime:          now,
					NftItemAddress: models.AccountAddress(itemAddr),
					Bid: &models.DNSAuctionEventBid{
						Bidder:         models.AccountAddress(bidder),
						Amount:         in.Value,
						Opens:          "deploy",
						AuctionEndTime: &endTime,
					},
				})
			}
			// Already-initialized messages from the collection refund the sender and emit no auction event.
			continue
		}

		if op == 0 {
			if cur != nil && now <= cur.endTime {
				cur.maxBidAddr = src
				cur.maxBidAmount = in.Value
				if delta := params.Prolongation - (cur.endTime - now); delta > 0 {
					cur.endTime += delta
				}
				endTime := cur.endTime
				bid := &models.DNSAuctionEventBid{
					Bidder:         models.AccountAddress(src),
					Amount:         in.Value,
					AuctionEndTime: &endTime,
				}
				if outbid != nil {
					bid.Outbid = &models.DNSAuctionEventOutbid{
						Address: models.AccountAddress(strings.ToUpper(outbid.Destination)),
						Amount:  outbid.Value,
					}
				}
				events = append(events, models.DNSAuctionEvent{
					SchemaVersion:  1,
					SourceMcSeqno:  tx.McSeqno,
					TxHash:         models.HashType(tx.Hash),
					TxLt:           tx.Lt,
					Utime:          now,
					NftItemAddress: models.AccountAddress(itemAddr),
					Bid:            bid,
				})
			}
			continue
		}

		var (
			claimEv   *struct{}
			releaseEv *struct{}
			bidEv     *models.DNSAuctionEventBid
		)

		if cur != nil && now > cur.endTime {
			claimEv = &struct{}{}
			cur = nil
		}

		if op == opDNSBalanceRelease {
			releaseEv = &struct{}{}
			endTime := now + params.StartDuration
			cur = &replayAuction{
				maxBidAddr:   src,
				maxBidAmount: in.Value,
				endTime:      endTime,
			}
			bidEv = &models.DNSAuctionEventBid{
				Bidder:         models.AccountAddress(src),
				Amount:         in.Value,
				Opens:          "release",
				AuctionEndTime: &endTime,
			}
		}

		if claimEv != nil || releaseEv != nil || bidEv != nil {
			events = append(events, models.DNSAuctionEvent{
				SchemaVersion:  1,
				SourceMcSeqno:  tx.McSeqno,
				TxHash:         models.HashType(tx.Hash),
				TxLt:           tx.Lt,
				Utime:          now,
				NftItemAddress: models.AccountAddress(itemAddr),
				Claim:          claimEv,
				Release:        releaseEv,
				Bid:            bidEv,
			})
		}
	}

	return events, nil
}
