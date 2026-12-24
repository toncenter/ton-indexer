package crud

import (
	"context"
	"encoding/base64"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

type dnsCursorKind uint8

const (
	dnsOwnerCursor dnsCursorKind = iota
	dnsAuctionCursor
	dnsBidCursor
)

// A missing last_fill_up_time sorts after all timestamps.
const dnsMissingFillUpSortKey = "18446744073709551615"

type dnsCursor struct {
	value uint64
	item  models.AccountAddress
	hash  models.HashType
}

func (c dnsCursor) encode() string {
	member := fmt.Sprintf("%020d:%s", c.value, c.item)
	if c.hash != "" {
		member += ":" + string(c.hash)
	}
	return base64.RawURLEncoding.EncodeToString([]byte(member))
}

func decodeDNSCursor(after *string, kind dnsCursorKind) (*dnsCursor, error) {
	if after == nil || *after == "" {
		return nil, nil
	}
	bad := models.IndexError{Code: 422, Message: "invalid after cursor"}
	raw, err := base64.RawURLEncoding.DecodeString(*after)
	if err != nil {
		return nil, bad
	}
	key, item, ok := strings.Cut(string(raw), ":")
	if !ok || len(key) != 20 {
		return nil, bad
	}
	value, err := strconv.ParseUint(key, 10, 64)
	missingFillUp := kind == dnsOwnerCursor && value == math.MaxUint64
	if err != nil || (value > math.MaxInt64 && !missingFillUp) {
		return nil, bad
	}
	c := dnsCursor{value: value}
	if kind == dnsBidCursor {
		i := strings.LastIndexByte(item, ':')
		if i < 0 {
			return nil, bad
		}
		hash, err := models.ParseHashType(item[i+1:])
		if err != nil {
			return nil, bad
		}
		c.hash = *hash
		item = item[:i]
	}
	addr, err := models.ParseAccountAddressStruct(item)
	if err != nil || addr.Kind != models.AddressStd {
		return nil, bad
	}
	c.item = models.AccountAddress(addr.String())
	// Accept only the canonical address and hash formats emitted by the API.
	if c.encode() != *after {
		return nil, bad
	}
	return &c, nil
}

func dnsRecordAddressList(records []models.DNSRecord) []models.AccountAddress {
	addr_list := []models.AccountAddress{}
	for _, r := range records {
		addr_list = append(addr_list, r.NftItemAddress)
		if r.NftItemOwner != nil {
			addr_list = append(addr_list, *r.NftItemOwner)
		}
		if r.Wallet != nil {
			addr_list = append(addr_list, *r.Wallet)
		}
		if r.NextResolver != nil {
			addr_list = append(addr_list, *r.NextResolver)
		}
		if r.Auction != nil && r.Auction.MaxBidAddress != nil {
			addr_list = append(addr_list, *r.Auction.MaxBidAddress)
		}
	}
	return addr_list
}

const dnsWriterIsOwner = `EXISTS (SELECT 1 FROM dns_wallet_writers w
	WHERE w.nft_item_address = d.nft_item_address AND w.writer = d.nft_item_owner)`

func (db *DbClient) QueryDNSRecords(req models.DNSRecordsRequest, settings models.RequestSettings) ([]models.DNSRecord, models.AddressBook, *string, error) {
	lim_req := req.GetLimitParams()
	ctx, cancel_ctx := context.WithTimeout(context.Background(), settings.Timeout)
	defer cancel_ctx()

	after, err := decodeDNSCursor(req.After, dnsOwnerCursor)
	if err != nil {
		return nil, nil, nil, err
	}
	conn, releaseConn, err := db.stateSnapshot(settings)
	if err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer releaseConn()

	var limit_query string
	limit := int32(settings.DefaultLimit)
	if len(req.NftItemAddress) == 0 {
		limit_query, err = limitQuery(lim_req, settings)
		if err != nil {
			return nil, nil, nil, err
		}
		if lim_req.Limit != nil {
			limit = max(1, *lim_req.Limit)
		}
	}

	selfAssigned := "NULL::boolean"
	if settings.DnsSelfAssignedOnly {
		selfAssigned = "(d.nft_item_owner = d.dns_wallet) IS TRUE AND " + dnsWriterIsOwner
	}
	baseSelect := `SELECT d.nft_item_address, d.nft_item_owner, d.domain, d.dns_next_resolver,
		d.dns_wallet, d.dns_site_adnl, d.dns_storage_bag_id,
		d.last_fill_up_time,
		COALESCE(n.real_owner IS NOT NULL AND n.owner_address IS NOT NULL AND n.real_owner != n.owner_address, false) AS on_sale,
		d.max_bid_address, d.max_bid_amount::text, d.auction_end_time, ` + selfAssigned

	var query string
	var args []interface{}
	switch {
	case req.WalletAddress != nil:
		query = baseSelect + `
        FROM dns_entries d
        LEFT JOIN nft_items n ON n.address = d.nft_item_address AND NOT n.destroyed
        WHERE d.dns_wallet = $1 AND NOT d.destroyed
        ORDER BY LENGTH(d.domain), d.domain ASC, d.nft_item_address ASC ` + limit_query
		args = []interface{}{req.WalletAddress}
	case req.Domain != nil:
		query = baseSelect + `
        FROM dns_entries d
        LEFT JOIN nft_items n ON n.address = d.nft_item_address AND NOT n.destroyed
        WHERE d.domain = $1 AND NOT d.destroyed
        ORDER BY LENGTH(d.domain), d.domain ASC, d.nft_item_address ASC ` + limit_query
		args = []interface{}{req.Domain}
	case req.Owner != nil:
		query = baseSelect + `
        FROM dns_entries d
        JOIN nft_items n ON n.address = d.nft_item_address AND NOT n.destroyed
        WHERE n.real_owner = $1 AND NOT d.destroyed`
		args = []interface{}{req.Owner}
		if after != nil {
			query += ` AND (COALESCE(d.last_fill_up_time, ` + dnsMissingFillUpSortKey + `), d.nft_item_address) > ($2::numeric, $3::tonaddr)`
			args = append(args, strconv.FormatUint(after.value, 10), after.item)
		}
		query += `
        ORDER BY COALESCE(d.last_fill_up_time, ` + dnsMissingFillUpSortKey + `) ASC, d.nft_item_address ASC ` + limit_query
	case len(req.NftItemAddress) > 0:
		args = []interface{}{tonaddrArrayParam(req.NftItemAddress)}
		query = baseSelect + `
        FROM dns_entries d
        LEFT JOIN nft_items n ON n.address = d.nft_item_address AND NOT n.destroyed
        WHERE d.nft_item_address = ANY($1::tonaddr[]) AND NOT d.destroyed ORDER BY d.nft_item_address`
	default:
		return nil, nil, nil, models.IndexError{Code: 422, Message: "one of wallet, domain, owner, or nft_item_address is required"}
	}

	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer rows.Close()

	records := []models.DNSRecord{}
	for rows.Next() {
		var record models.DNSRecord
		var maxBidAddress *models.AccountAddress
		var maxBidAmount *string
		var auctionEndTime *int64
		if err := rows.Scan(&record.NftItemAddress, &record.NftItemOwner, &record.Domain,
			&record.NextResolver, &record.Wallet, &record.SiteAdnl, &record.StorageBagID,
			&record.LastFillUpTime, &record.OnSale,
			&maxBidAddress, &maxBidAmount, &auctionEndTime, &record.SelfAssigned); err != nil {
			return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		if maxBidAddress != nil && auctionEndTime != nil {
			record.Auction = &models.DNSRecordAuction{
				MaxBidAddress:  maxBidAddress,
				MaxBidAmount:   maxBidAmount,
				AuctionEndTime: auctionEndTime,
			}
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}

	var nextCursor *string
	if req.Owner != nil && int32(len(records)) == limit && len(records) > 0 {
		last := records[len(records)-1]
		key := dnsCursor{value: math.MaxUint64, item: last.NftItemAddress}
		if last.LastFillUpTime != nil {
			key.value = uint64(*last.LastFillUpTime)
		}
		cursor := key.encode()
		nextCursor = &cursor
	}

	book := models.AddressBook{}
	if !settings.NoAddressBook {
		addr_list := dnsRecordAddressList(records)
		if len(addr_list) > 0 {
			book, err = QueryAddressBookImpl(addr_list, conn, settings)
			if err != nil {
				return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
	}

	return records, book, nextCursor, nil
}

func dnsRecordsToAuctions(records []models.DNSAuctionRecord, now int64) []models.DNSAuction {
	auctions := make([]models.DNSAuction, 0, len(records))
	for _, r := range records {
		if r.MaxBidAddress == nil || r.AuctionEndTime == nil {
			continue
		}
		auctions = append(auctions, models.DNSAuction{
			NftItemAddress: r.NftItemAddress,
			Domain:         r.Domain,
			MaxBidAddress:  r.MaxBidAddress,
			MaxBidAmount:   r.MaxBidAmount,
			AuctionEndTime: r.AuctionEndTime,
			LastFillUpTime: r.LastFillUpTime,
			Finished:       now > *r.AuctionEndTime,
		})
	}
	return auctions
}

func dnsAuctionAddressList(auctions []models.DNSAuction) []models.AccountAddress {
	addr_list := []models.AccountAddress{}
	for _, a := range auctions {
		addr_list = append(addr_list, a.NftItemAddress)
		if a.MaxBidAddress != nil {
			addr_list = append(addr_list, *a.MaxBidAddress)
		}
	}
	return addr_list
}

// Include each item's metadata and its collection when available.
func dnsAuctionMetadataAddressList(auctions []models.DNSAuction) []models.AccountAddress {
	addr_list := []models.AccountAddress{}
	for _, a := range auctions {
		addr_list = append(addr_list, a.NftItemAddress)
		if a.NftItem != nil && a.NftItem.CollectionAddress != nil {
			addr_list = append(addr_list, *a.NftItem.CollectionAddress)
		}
	}
	return addr_list
}

func attachAuctionNFTItemsPg(auctions []models.DNSAuction, conn SQLQueryer, settings models.RequestSettings) error {
	addresses := []models.AccountAddress{}
	seen := map[models.AccountAddress]struct{}{}
	for _, a := range auctions {
		if _, ok := seen[a.NftItemAddress]; ok {
			continue
		}
		seen[a.NftItemAddress] = struct{}{}
		addresses = append(addresses, a.NftItemAddress)
	}
	if len(addresses) == 0 {
		return nil
	}

	item_req := models.NFTItemRequest{Address: addresses}
	limit := int32(len(addresses))
	item_req.Limit = &limit
	query, args, err := buildNFTItemsQuery(item_req, settings)
	if err != nil {
		return models.IndexError{Code: 500, Message: err.Error()}
	}
	items, err := queryNFTItemsWithCollectionsImpl(query, conn, settings, args...)
	if err != nil {
		return err
	}
	byAddr := make(map[models.AccountAddress]*models.NFTItem, len(items))
	for i := range items {
		byAddr[items[i].Address] = &items[i]
	}
	for i := range auctions {
		if item, ok := byAddr[auctions[i].NftItemAddress]; ok {
			auctions[i].NftItem = item
		}
	}
	return nil
}

func (db *DbClient) QueryDNSAuctions(req models.DNSAuctionsRequest, settings models.RequestSettings) ([]models.DNSAuction, models.AddressBook, models.Metadata, *string, error) {
	lim_req := req.GetLimitParams()
	ctx, cancel_ctx := context.WithTimeout(context.Background(), settings.Timeout)
	defer cancel_ctx()

	after, err := decodeDNSCursor(req.After, dnsAuctionCursor)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	conn, releaseConn, err := db.stateSnapshot(settings)
	if err != nil {
		return nil, nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer releaseConn()

	limit_query, err := limitQuery(lim_req, settings)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	limit := int32(settings.DefaultLimit)
	if lim_req.Limit != nil {
		limit = max(1, *lim_req.Limit)
	}

	now := time.Now().Unix()
	query := `SELECT nft_item_address, domain, max_bid_address, max_bid_amount::text, auction_end_time, last_fill_up_time
        FROM dns_entries
        WHERE max_bid_address IS NOT NULL AND auction_end_time IS NOT NULL AND NOT destroyed`
	args := []interface{}{}
	if req.Bidder != nil {
		args = append(args, req.Bidder)
		query += fmt.Sprintf(` AND max_bid_address = $%d`, len(args))
	}
	switch req.State {
	case "won":
		args = append(args, now)
		query += fmt.Sprintf(` AND auction_end_time < $%d`, len(args))
	case "bidding":
		args = append(args, now)
		query += fmt.Sprintf(` AND auction_end_time >= $%d`, len(args))
	}
	if after != nil {
		query += fmt.Sprintf(` AND (auction_end_time, nft_item_address) > ($%d, $%d::tonaddr)`, len(args)+1, len(args)+2)
		args = append(args, int64(after.value), after.item)
	}
	query += `
		ORDER BY auction_end_time ASC, nft_item_address ASC ` + limit_query

	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return nil, nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer rows.Close()

	records := []models.DNSAuctionRecord{}
	for rows.Next() {
		var record models.DNSAuctionRecord
		if err := rows.Scan(&record.NftItemAddress, &record.Domain, &record.MaxBidAddress,
			&record.MaxBidAmount, &record.AuctionEndTime, &record.LastFillUpTime); err != nil {
			return nil, nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	auctions := dnsRecordsToAuctions(records, now)

	var next_cursor *string
	if int32(len(records)) == limit && len(records) > 0 {
		last := records[len(records)-1]
		if last.AuctionEndTime != nil {
			cursor := dnsCursor{value: uint64(*last.AuctionEndTime), item: last.NftItemAddress}.encode()
			next_cursor = &cursor
		}
	}

	if req.IncludeNftItems != nil && *req.IncludeNftItems {
		if err := attachAuctionNFTItemsPg(auctions, conn, settings); err != nil {
			return nil, nil, nil, nil, err
		}
	}

	book := models.AddressBook{}
	if !settings.NoAddressBook {
		addr_list := dnsAuctionAddressList(auctions)
		if len(addr_list) > 0 {
			book, err = QueryAddressBookImpl(addr_list, conn, settings)
			if err != nil {
				return nil, nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
	}

	metadata := models.Metadata{}
	if !settings.NoMetadata {
		meta_addr_list := dnsAuctionMetadataAddressList(auctions)
		if len(meta_addr_list) > 0 {
			metadata, err = QueryMetadataImpl(meta_addr_list, conn, settings)
			if err != nil {
				return nil, nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
	}

	return auctions, book, metadata, next_cursor, nil
}

type dnsEntrySummary struct {
	sourceMC       int32
	domain         string
	lastFillUpTime *int64
	auctionEndTime *int64
}

type groupedDNSAuction struct {
	auctionID      models.HashType
	startUtime     int64
	auctionEndTime *int64
	bids           []models.DNSAuctionEvent
	maxBidAddress  models.AccountAddress
	maxBidAmount   string
	claimedUtime   *int64
	claimedTxHash  *models.HashType
	forfeited      bool
	closed         bool
}

// Group an item's immutable auction event records into discrete auctions in lt order.
// A transaction carrying claim + release + bid closes the prior auction as forfeited
// before opening the next one.
func groupDNSItemAuctions(events []models.DNSAuctionEvent) []groupedDNSAuction {
	if len(events) == 0 {
		return nil
	}
	ordered := make([]models.DNSAuctionEvent, len(events))
	copy(ordered, events)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].TxLt != ordered[j].TxLt {
			return ordered[i].TxLt < ordered[j].TxLt
		}
		return ordered[i].TxHash < ordered[j].TxHash
	})

	auctions := make([]groupedDNSAuction, 0, 2)
	curIdx := -1
	for _, ev := range ordered {
		if ev.Claim != nil {
			if curIdx >= 0 {
				cur := &auctions[curIdx]
				if ev.Release != nil {
					cur.forfeited = true
				} else {
					ut := ev.Utime
					h := ev.TxHash
					cur.claimedUtime = &ut
					cur.claimedTxHash = &h
				}
				cur.closed = true
				curIdx = -1
			}
		} else if ev.Release != nil && curIdx >= 0 {
			auctions[curIdx].forfeited = true
			auctions[curIdx].closed = true
			curIdx = -1
		}

		if ev.Bid != nil {
			if ev.Bid.Opens != "" || curIdx < 0 {
				if curIdx >= 0 {
					auctions[curIdx].closed = true
				}
				auctions = append(auctions, groupedDNSAuction{
					auctionID:  ev.TxHash,
					startUtime: ev.Utime,
				})
				curIdx = len(auctions) - 1
			}
			cur := &auctions[curIdx]
			cur.bids = append(cur.bids, ev)
			cur.maxBidAddress = ev.Bid.Bidder
			cur.maxBidAmount = ev.Bid.Amount
			if ev.Bid.AuctionEndTime != nil {
				end := *ev.Bid.AuctionEndTime
				cur.auctionEndTime = &end
			}
		}
	}

	return auctions
}

func buildDNSAuctionParticipation(
	item models.AccountAddress,
	a groupedDNSAuction,
	entry *dnsEntrySummary,
	participant models.AccountAddress,
	now int64,
) (models.DNSAuctionParticipation, models.HashType, bool) {
	pBidsCount := 0
	lastIdx := -1
	for i, ev := range a.bids {
		if ev.Bid != nil && ev.Bid.Bidder == participant {
			pBidsCount++
			lastIdx = i
		}
	}
	if pBidsCount == 0 {
		return models.DNSAuctionParticipation{}, "", false
	}

	if !a.closed && entry != nil && entry.auctionEndTime != nil && entry.sourceMC >= a.bids[len(a.bids)-1].SourceMcSeqno {
		a.auctionEndTime = entry.auctionEndTime
	}

	lastBid := a.bids[lastIdx]
	var outbidUtime *int64
	var refundAmount *string
	for _, later := range a.bids[lastIdx+1:] {
		if later.Bid != nil && later.Bid.Outbid != nil && later.Bid.Outbid.Address == participant {
			ut := later.Utime
			amt := later.Bid.Outbid.Amount
			outbidUtime = &ut
			refundAmount = &amt
			break
		}
	}

	isWinner := participant == a.maxBidAddress
	var status string
	switch {
	case a.forfeited:
		if isWinner {
			status = "forfeited"
		} else {
			status = "lost"
		}
	case a.claimedTxHash != nil:
		if isWinner {
			status = "claimed"
		} else {
			status = "lost"
		}
	default:
		// Contract auction_complete = now() > auction_end_time (nft-item.fc:155).
		ended := a.closed || (a.auctionEndTime != nil && now > *a.auctionEndTime)
		if ended {
			if isWinner {
				status = "won"
			} else {
				status = "lost"
			}
		} else {
			if isWinner {
				status = "leading"
			} else {
				status = "outbid"
			}
		}
	}

	var domain string
	var lastFillUpTime *int64
	if entry != nil {
		domain = entry.domain
		lastFillUpTime = entry.lastFillUpTime
	}

	return models.DNSAuctionParticipation{
		AuctionId:      a.auctionID,
		NftItemAddress: item,
		Domain:         domain,
		StartUtime:     a.startUtime,
		AuctionEndTime: a.auctionEndTime,
		BidsCount:      len(a.bids),
		MaxBidAddress:  a.maxBidAddress,
		MaxBidAmount:   a.maxBidAmount,
		LastFillUpTime: lastFillUpTime,
		ClaimedUtime:   a.claimedUtime,
		ClaimedTxHash:  a.claimedTxHash,
		Participant: models.DNSAuctionParticipant{
			Status:        status,
			BidsCount:     pBidsCount,
			LastBidAmount: lastBid.Bid.Amount,
			LastBidUtime:  lastBid.Utime,
			LastBidTxHash: lastBid.TxHash,
			OutbidUtime:   outbidUtime,
			RefundAmount:  refundAmount,
		},
	}, lastBid.TxHash, true
}

func dnsAuctionParticipationAddressList(auctions []models.DNSAuctionParticipation, participant *models.AccountAddress) []models.AccountAddress {
	addrList := []models.AccountAddress{}
	if participant != nil && len(auctions) > 0 {
		addrList = append(addrList, *participant)
	}
	for _, a := range auctions {
		addrList = append(addrList, a.NftItemAddress)
		if a.MaxBidAddress != "" {
			addrList = append(addrList, a.MaxBidAddress)
		}
	}
	return addrList
}

type dnsBidKey struct {
	Finalized int32
	LT        int64
	Item      models.AccountAddress
	Hash      models.HashType
}

func (k dnsBidKey) cursor() *dnsCursor {
	return &dnsCursor{value: uint64(k.LT), item: k.Item, hash: k.Hash}
}

func loadDNSAuctions(ctx context.Context, conn SQLQueryer, items []string, participant models.AccountAddress, byBid map[models.HashType]groupedDNSAuction) error {
	rows, err := conn.Query(ctx, `SELECT nft_item_address, tx_hash, tx_lt, tx_now, mc_seqno, claimed, released,
		bidder, bid_amount::text, COALESCE(opens,''), auction_end_time, outbid_address, refund_amount::text
		FROM dns_auction_events WHERE nft_item_address=ANY($1::tonaddr[]) AND mc_seqno <= `+rowdata.FinalizedMC, items)
	if err != nil {
		return err
	}
	defer rows.Close()
	events := make(map[models.AccountAddress][]models.DNSAuctionEvent)
	for rows.Next() {
		var e models.DNSAuctionEvent
		var claimed, released bool
		var bidder, outbid *models.AccountAddress
		var amount, refund *string
		var bid models.DNSAuctionEventBid
		if err := rows.Scan(&e.NftItemAddress, &e.TxHash, &e.TxLt, &e.Utime, &e.SourceMcSeqno, &claimed, &released,
			&bidder, &amount, &bid.Opens, &bid.AuctionEndTime, &outbid, &refund); err != nil {
			return err
		}
		if claimed {
			e.Claim = &struct{}{}
		}
		if released {
			e.Release = &struct{}{}
		}
		if bidder != nil {
			bid.Bidder, bid.Amount = *bidder, *amount
			if outbid != nil {
				bid.Outbid = &models.DNSAuctionEventOutbid{Address: *outbid, Amount: *refund}
			}
			e.Bid = &bid
		}
		events[e.NftItemAddress] = append(events[e.NftItemAddress], e)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, history := range events {
		for _, auction := range groupDNSItemAuctions(history) {
			for _, ev := range slices.Backward(auction.bids) {
				if ev.Bid.Bidder == participant {
					byBid[ev.TxHash] = auction
					break
				}
			}
		}
	}
	return nil
}

type dnsParticipationRow struct {
	key     dnsBidKey
	auction groupedDNSAuction
}

// Only the last bid by this participant represents an auction. Load each item's
// full history once so repeated bids on opposite sides of a cursor stay grouped.
func (db *DbClient) dnsBidPage(ctx context.Context, participant models.AccountAddress, after *dnsCursor, limit int, settings models.RequestSettings) ([]dnsParticipationRow, error) {
	fc, release, err := db.historySnapshot(settings)
	if err != nil {
		return nil, err
	}
	defer release()
	conn, err := fc.hot()
	if err != nil {
		return nil, err
	}
	page := make([]dnsParticipationRow, 0, limit)
	byBid := make(map[models.HashType]groupedDNSAuction)
	loaded := make(map[models.AccountAddress]bool)
	batch := min(500, max(64, limit*2))
	for len(page) < limit {
		query := `SELECT f.finalized_mc_seqno,tx_lt,nft_item_address,tx_hash
			FROM dns_auction_events JOIN _ton_indexer_progress f ON f.id=1
			WHERE bidder=$1 AND mc_seqno <= f.finalized_mc_seqno`
		args := []any{participant, batch}
		if after != nil {
			query += ` AND (tx_lt,nft_item_address,tx_hash)<($3,$4,$5)`
			args = append(args, int64(after.value), after.item, after.hash)
		}
		rows, err := conn.Query(ctx, query+` ORDER BY tx_lt DESC,nft_item_address DESC,tx_hash DESC LIMIT $2`, args...)
		if err != nil {
			return nil, err
		}
		keys, err := pgx.CollectRows(rows, pgx.RowToStructByPos[dnsBidKey])
		if err != nil {
			return nil, err
		}
		var items []string
		for _, k := range keys {
			if !loaded[k.Item] {
				items = append(items, string(k.Item))
				loaded[k.Item] = true
			}
		}
		if len(items) > 0 {
			if err := loadDNSAuctions(ctx, conn, items, participant, byBid); err != nil {
				return nil, err
			}
		}
		for _, k := range keys {
			if auction, ok := byBid[k.Hash]; ok {
				page = append(page, dnsParticipationRow{k, auction})
				if len(page) == limit {
					return page, nil
				}
			}
		}
		if len(keys) < batch {
			break
		}
		after = keys[len(keys)-1].cursor()
	}
	return page, nil
}

func (db *DbClient) QueryDNSAuctionParticipation(req models.DNSAuctionParticipationRequest, settings models.RequestSettings) ([]models.DNSAuctionParticipation, models.AddressBook, *string, error) {
	ctx, cancel := requestContext(settings)
	defer cancel()
	if _, err := limitQuery(req.GetLimitParams(), settings); err != nil {
		return nil, nil, nil, err
	}
	limit := pageLimit(req.GetLimitParams(), settings)
	after, err := decodeDNSCursor(req.After, dnsBidCursor)
	if err != nil {
		return nil, nil, nil, err
	}
	page, err := db.dnsBidPage(ctx, *req.Participant, after, limit+1, settings)
	if err != nil {
		return nil, nil, nil, err
	}
	var next *string
	if len(page) > limit {
		page = page[:limit]
		cursor := page[limit-1].key.cursor().encode()
		next = &cursor
	}
	book := models.AddressBook{}
	auctions := make([]models.DNSAuctionParticipation, 0, len(page))
	if len(page) == 0 {
		return auctions, book, nil, nil
	}
	conn, release, err := db.stateSnapshot(settings)
	if err != nil {
		return nil, nil, nil, err
	}
	defer release()
	items := make([]string, len(page))
	for i, row := range page {
		items[i] = string(row.key.Item)
	}
	rows, err := conn.Query(ctx, `SELECT nft_item_address,domain,last_fill_up_time,source_mc_seqno,
		CASE WHEN source_mc_seqno <= $2 THEN auction_end_time END
		FROM dns_entries WHERE nft_item_address=ANY($1::tonaddr[]) AND NOT destroyed`, items, page[0].key.Finalized)
	if err != nil {
		return nil, nil, nil, err
	}
	defer rows.Close()
	entries := make(map[models.AccountAddress]*dnsEntrySummary)
	for rows.Next() {
		var item models.AccountAddress
		var entry dnsEntrySummary
		if err := rows.Scan(&item, &entry.domain, &entry.lastFillUpTime, &entry.sourceMC, &entry.auctionEndTime); err != nil {
			return nil, nil, nil, err
		}
		entries[item] = &entry
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, err
	}
	now := time.Now().Unix()
	for _, row := range page {
		part, _, _ := buildDNSAuctionParticipation(row.key.Item, row.auction, entries[row.key.Item], *req.Participant, now)
		auctions = append(auctions, part)
	}
	if !settings.NoAddressBook {
		book, err = QueryAddressBookImpl(dnsAuctionParticipationAddressList(auctions, req.Participant), conn, settings)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	return auctions, book, next, nil
}
