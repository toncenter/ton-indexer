package models

type DNSRecordAuction struct {
	MaxBidAddress  *AccountAddress `json:"max_bid_address"`
	MaxBidAmount   *string         `json:"max_bid_amount"`
	AuctionEndTime *int64          `json:"auction_end_time,string"`
} // @name DNSRecordAuction

type DNSRecord struct {
	NftItemAddress AccountAddress    `json:"nft_item_address"`
	NftItemOwner   *AccountAddress   `json:"nft_item_owner"`
	Domain         string            `json:"domain"`
	NextResolver   *AccountAddress   `json:"dns_next_resolver"`
	Wallet         *AccountAddress   `json:"dns_wallet"`
	SiteAdnl       *string           `json:"dns_site_adnl"`
	StorageBagID   *string           `json:"dns_storage_bag_id"`
	LastFillUpTime *int64            `json:"last_fill_up_time,string"`
	OnSale         bool              `json:"on_sale"`
	Auction        *DNSRecordAuction `json:"auction"`
	SelfAssigned   *bool             `json:"self_assigned,omitempty"` // owner == wallet == last wallet writer; only with -dns-self-assigned-only
} // @name DNSRecord

type DNSAuctionRecord struct {
	NftItemAddress AccountAddress  `json:"nft_item_address"`
	Domain         string          `json:"domain"`
	MaxBidAddress  *AccountAddress `json:"max_bid_address"`
	MaxBidAmount   *string         `json:"max_bid_amount"`
	AuctionEndTime *int64          `json:"auction_end_time,string"`
	LastFillUpTime *int64          `json:"last_fill_up_time,string"`
} // @name DNSAuctionRecord

type DNSAuction struct {
	NftItemAddress AccountAddress  `json:"nft_item_address"`
	Domain         string          `json:"domain"`
	MaxBidAddress  *AccountAddress `json:"max_bid_address"`
	MaxBidAmount   *string         `json:"max_bid_amount"`
	AuctionEndTime *int64          `json:"auction_end_time,string"`
	LastFillUpTime *int64          `json:"last_fill_up_time,string"`
	Finished       bool            `json:"finished"`
	NftItem        *NFTItem        `json:"nft_item,omitempty"`
} // @name DNSAuction

type DNSAuctionParticipant struct {
	Status        string   `json:"status"`
	BidsCount     int      `json:"bids_count"`
	LastBidAmount string   `json:"last_bid_amount"`
	LastBidUtime  int64    `json:"last_bid_utime,string"`
	LastBidTxHash HashType `json:"last_bid_tx_hash"`
	OutbidUtime   *int64   `json:"outbid_utime,string"`
	RefundAmount  *string  `json:"refund_amount"`
} // @name DNSAuctionParticipant

type DNSAuctionParticipation struct {
	AuctionId      HashType              `json:"auction_id"`
	NftItemAddress AccountAddress        `json:"nft_item_address"`
	Domain         string                `json:"domain"`
	StartUtime     int64                 `json:"start_utime,string"`
	AuctionEndTime *int64                `json:"auction_end_time,string"`
	BidsCount      int                   `json:"bids_count"`
	MaxBidAddress  AccountAddress        `json:"max_bid_address"`
	MaxBidAmount   string                `json:"max_bid_amount"`
	LastFillUpTime *int64                `json:"last_fill_up_time,string"`
	ClaimedUtime   *int64                `json:"claimed_utime,string"`
	ClaimedTxHash  *HashType             `json:"claimed_tx_hash"`
	Participant    DNSAuctionParticipant `json:"participant"`
} // @name DNSAuctionParticipation

type DNSAuctionEventOutbid struct {
	Address AccountAddress `json:"address"`
	Amount  string         `json:"amount"`
}

type DNSAuctionEventBid struct {
	Bidder         AccountAddress         `json:"bidder"`
	Amount         string                 `json:"amount"`
	Opens          string                 `json:"opens,omitempty"`
	AuctionEndTime *int64                 `json:"auction_end_time,string,omitempty"`
	Outbid         *DNSAuctionEventOutbid `json:"outbid,omitempty"`
}

type DNSAuctionEvent struct {
	SchemaVersion  int            `json:"schema_version"`
	SourceMcSeqno  int32          `json:"source_mc_seqno"`
	TxHash         HashType       `json:"tx_hash"`
	TxLt           uint64         `json:"tx_lt,string"`
	Utime          int64          `json:"utime,string"`
	NftItemAddress AccountAddress `json:"nft_item_address"`
	// Empty objects: the API needs only whether the transaction claimed or released the item.
	Claim   *struct{}           `json:"claim,omitempty"`
	Release *struct{}           `json:"release,omitempty"`
	Bid     *DNSAuctionEventBid `json:"bid,omitempty"`
}
