# Provides shared failure, numeric, Telemint item, and TON DNS collection helpers.
export fn is_teleitem(addr, item) = (
    item != null
    and lookup telemint_item(addr) != null
    and is_telemint_item(addr, item.index, item.collection_address)
)

export fn min(a, b) = a if a < b else b

export fn tx_failed(x) = tx_aborted(x) ?? false

export fn any_failed(x) = x.failed or tx_failed(x)

export fn is_dns_collection(addr) = account(addr) in ["0:B774D95EB20543F186C06B371AB88AD704F7E256130CAF96189368A7D0CB6CCF", "0:E33ED33A42EB2032059F97D90C706F8400BB256D32139CA707F1564AD699C7DD"]

export fn is_dns_item(nft) = nft != null and is_dns_collection(nft.collection_address)
