package crud

import (
	"context"
	"encoding/base64"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

// DNS lex cursors are raw index members "{20-digit zero-padded u64}:{nft_item_address}"
// in URL-safe base64. Used by both /dns/activeAuctions (auction_end_time) and /dns/records?owner= (last_fill_up_time).
func encodeDNSAuctionCursorMember(member string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(member))
}

func encodeDNSAuctionCursor(sortValue int64, item models.AccountAddress) string {
	return encodeDNSAuctionCursorMember(padDecimalString(strconv.FormatInt(sortValue, 10), 20) + ":" + string(item))
}

const dnsMissingFillUpSortKey = "18446744073709551615"

func decodeDNSAuctionCursor(cursor string) (string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return "", fmt.Errorf("invalid after cursor")
	}
	member := string(raw)
	if len(member) < 22 || member[20] != ':' {
		return "", fmt.Errorf("invalid after cursor")
	}
	for _, c := range member[:20] {
		if c < '0' || c > '9' {
			return "", fmt.Errorf("invalid after cursor")
		}
	}
	return member, nil
}

// DNS auction participation cursors are raw bidder-index members
// "{20-digit zero-padded lt}:{nft_item_address}:{tx_hash}" in URL-safe base64.
func parseDNSBidderMember(member string) (string, string, error) {
	if len(member) < 24 || member[20] != ':' {
		return "", "", fmt.Errorf("invalid bidder index member")
	}
	if _, err := strconv.ParseUint(member[:20], 10, 64); err != nil {
		return "", "", fmt.Errorf("invalid bidder index member")
	}
	rest := member[21:]
	lastColon := strings.LastIndexByte(rest, ':')
	if lastColon <= 0 || lastColon >= len(rest)-1 {
		return "", "", fmt.Errorf("invalid bidder index member")
	}
	return rest[:lastColon], rest[lastColon+1:], nil
}

func decodeDNSBidderCursor(cursor string) (string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return "", fmt.Errorf("invalid after cursor")
	}
	member := string(raw)
	if _, _, err := parseDNSBidderMember(member); err != nil {
		return "", fmt.Errorf("invalid after cursor")
	}
	return member, nil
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

func (db *DbClient) QueryDNSRecords(req models.DNSRecordsRequest, settings models.RequestSettings) ([]models.DNSRecord, models.AddressBook, *string, error) {
	lim_req := req.GetLimitParams()
	ctx, cancel_ctx := context.WithTimeout(context.Background(), settings.Timeout)
	defer cancel_ctx()

	if db.Kvrocks != nil {
		records, nextCursor, err := db.Kvrocks.QueryDNSRecords(ctx, req, settings)
		if err != nil {
			if idxErr, ok := err.(models.IndexError); ok {
				return nil, nil, nil, idxErr
			}
			return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		book := models.AddressBook{}
		if !settings.NoAddressBook {
			book, err = db.queryKvrocksAddressBook(dnsRecordAddressList(records), settings)
			if err != nil {
				return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
		return records, book, nextCursor, nil
	}

	conn, releaseConn, err := acquireConnForRequest(db.Pool, settings)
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

	baseSelect := `SELECT d.nft_item_address, d.nft_item_owner, d.domain, d.dns_next_resolver,
		d.dns_wallet, d.dns_site_adnl, d.dns_storage_bag_id,
		d.last_fill_up_time,
		COALESCE(n.real_owner IS NOT NULL AND n.owner_address IS NOT NULL AND n.real_owner != n.owner_address, false) AS on_sale,
		d.max_bid_address, d.max_bid_amount::text, d.auction_end_time`

	var query string
	var args []interface{}
	switch {
	case req.WalletAddress != nil:
		query = baseSelect + `
        FROM dns_entries d
        LEFT JOIN nft_items n ON n.address = d.nft_item_address AND NOT n.destroyed
        WHERE d.dns_wallet = $1 AND NOT d.destroyed
        ORDER BY LENGTH(d.domain), d.domain ASC ` + limit_query
		args = []interface{}{req.WalletAddress}
	case req.Domain != nil:
		query = baseSelect + `
        FROM dns_entries d
        LEFT JOIN nft_items n ON n.address = d.nft_item_address AND NOT n.destroyed
        WHERE d.domain = $1 AND NOT d.destroyed
        ORDER BY LENGTH(d.domain), d.domain ASC ` + limit_query
		args = []interface{}{req.Domain}
	case req.Owner != nil:
		query = baseSelect + `
        FROM dns_entries d
        JOIN nft_items n ON n.address = d.nft_item_address AND NOT n.destroyed
        WHERE n.real_owner = $1 AND NOT d.destroyed`
		args = []interface{}{req.Owner}
		if req.After != nil && *req.After != "" {
			member, err := decodeDNSAuctionCursor(*req.After)
			if err != nil {
				return nil, nil, nil, models.IndexError{Code: 422, Message: err.Error()}
			}
			query += fmt.Sprintf(` AND (COALESCE(d.last_fill_up_time, `+dnsMissingFillUpSortKey+`), d.nft_item_address::text) > ($%d::numeric, $%d)`, len(args)+1, len(args)+2)
			args = append(args, member[:20], member[21:])
		}
		query += `
        ORDER BY COALESCE(d.last_fill_up_time, ` + dnsMissingFillUpSortKey + `) ASC, d.nft_item_address ASC ` + limit_query
	case len(req.NftItemAddress) > 0:
		filterStr := filterByArray("d.nft_item_address", req.NftItemAddress)
		query = baseSelect + `
        FROM dns_entries d
        LEFT JOIN nft_items n ON n.address = d.nft_item_address AND NOT n.destroyed
        WHERE ` + filterStr + ` AND NOT d.destroyed`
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
			&maxBidAddress, &maxBidAmount, &auctionEndTime); err != nil {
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
		lastTime := dnsMissingFillUpSortKey
		if last.LastFillUpTime != nil {
			lastTime = strconv.FormatInt(*last.LastFillUpTime, 10)
		}
		cursor := encodeDNSAuctionCursorMember(padDecimalString(lastTime, 20) + ":" + string(last.NftItemAddress))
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

// Drop stale index hits whose payload no longer contains an auction.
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
			Finished:       *r.AuctionEndTime <= now,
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

func attachAuctionNFTItemsPg(auctions []models.DNSAuction, conn *pgxpool.Conn, settings models.RequestSettings) error {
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

	// Validate the cursor up front so a malformed value is a 422 on both backends.
	if req.After != nil && *req.After != "" {
		if _, err := decodeDNSAuctionCursor(*req.After); err != nil {
			return nil, nil, nil, nil, models.IndexError{Code: 422, Message: err.Error()}
		}
	}

	if db.Kvrocks != nil {
		auctions, next_cursor, err := db.Kvrocks.QueryDNSAuctions(ctx, req, settings)
		if err != nil {
			if idxErr, ok := err.(models.IndexError); ok {
				return nil, nil, nil, nil, idxErr
			}
			return nil, nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		book := models.AddressBook{}
		if !settings.NoAddressBook {
			book, err = db.queryKvrocksAddressBook(dnsAuctionAddressList(auctions), settings)
			if err != nil {
				return nil, nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
		metadata := models.Metadata{}
		if !settings.NoMetadata {
			metadata, err = QueryMetadataImplKvrocks(dnsAuctionMetadataAddressList(auctions), settings, db.Kvrocks)
			if err != nil {
				return nil, nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
		return auctions, book, metadata, next_cursor, nil
	}

	conn, releaseConn, err := acquireConnForRequest(db.Pool, settings)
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
		query += fmt.Sprintf(` AND auction_end_time <= $%d`, len(args))
	case "bidding":
		args = append(args, now)
		query += fmt.Sprintf(` AND auction_end_time > $%d`, len(args))
	}
	if req.After != nil && *req.After != "" {
		member, err := decodeDNSAuctionCursor(*req.After)
		if err != nil {
			return nil, nil, nil, nil, models.IndexError{Code: 422, Message: err.Error()}
		}
		cursorEndTime, err := strconv.ParseInt(member[:20], 10, 64)
		if err != nil {
			return nil, nil, nil, nil, models.IndexError{Code: 422, Message: "invalid after cursor"}
		}
		query += fmt.Sprintf(` AND (auction_end_time, nft_item_address::text) > ($%d, $%d)`, len(args)+1, len(args)+2)
		args = append(args, cursorEndTime, member[21:])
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

	// Cursor advances over the raw fetched page (pre settle-race filtering) so dropped rows can't stall pagination.
	var next_cursor *string
	if int32(len(records)) == limit && len(records) > 0 {
		last := records[len(records)-1]
		if last.AuctionEndTime != nil {
			cursor := encodeDNSAuctionCursor(*last.AuctionEndTime, last.NftItemAddress)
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
func groupDNSItemAuctions(events []models.DNSAuctionEvent, entry *dnsEntrySummary) []groupedDNSAuction {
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

	if len(auctions) > 0 && !auctions[len(auctions)-1].closed && entry != nil && entry.auctionEndTime != nil {
		end := *entry.auctionEndTime
		auctions[len(auctions)-1].auctionEndTime = &end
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

func (db *DbClient) QueryDNSAuctionParticipation(req models.DNSAuctionParticipationRequest, settings models.RequestSettings) ([]models.DNSAuctionParticipation, models.AddressBook, *string, error) {
	ctx, cancelCtx := context.WithTimeout(context.Background(), settings.Timeout)
	defer cancelCtx()

	if req.After != nil && *req.After != "" {
		if _, err := decodeDNSBidderCursor(*req.After); err != nil {
			return nil, nil, nil, models.IndexError{Code: 422, Message: err.Error()}
		}
	}

	if db.Kvrocks == nil {
		return nil, nil, nil, models.IndexError{Code: 501, Message: "/api/v3/dns/auctions requires -kvrocks or -kvrocks-sentinels"}
	}

	auctions, nextCursor, err := db.Kvrocks.QueryDNSAuctionParticipation(ctx, req, settings)
	if err != nil {
		if idxErr, ok := err.(models.IndexError); ok {
			return nil, nil, nil, idxErr
		}
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}

	book := models.AddressBook{}
	if !settings.NoAddressBook {
		book, err = db.queryKvrocksAddressBook(dnsAuctionParticipationAddressList(auctions, req.Participant), settings)
		if err != nil {
			return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
		}
	}

	return auctions, book, nextCursor, nil
}
