tolk 1.5.0

struct (0x370fec51) AuctionFillUpWithQuery {
    query_id: uint64;
}

struct (0x370fec51) AuctionFillUpNoQuery {}

struct (0x4ed14b65) DnsReleaseBalanceWithQuery {
    query_id: uint64;
}

struct (0x4ed14b65) DnsReleaseBalanceNoQuery {}

struct (0x1a0b9d51) DnsEditContent {
    query_id: uint64;
    content: cell;
}

type AllowedMessage = AuctionFillUpWithQuery | DnsReleaseBalanceWithQuery | DnsEditContent

// AuctionFillUpNoQuery and DnsReleaseBalanceNoQuery can't join AllowedMessage
// (they share opcodes with their WithQuery twins); forceAbiExport keeps them
// visible to the C++ generator.

contract DnsMessages {
    incomingMessages: AllowedMessage
    forceAbiExport: AuctionFillUpNoQuery | DnsReleaseBalanceNoQuery
}
