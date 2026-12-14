# This file holds helpers shared by the matcher specs.
export fn is_teleitem(addr) = lookup telemint_item(addr) != null

export fn min(a, b) = a if a < b else b

export fn tx_failed(x) = tx_aborted(x) ?? false

# The block failure flag or an aborted transaction; tx_failed alone reads only the abort.
export fn any_failed(x) = x.failed or tx_failed(x)

# The .ton collections, mainnet then testnet.
export fn is_dns_collection(addr) = account(addr) in ["0:B774D95EB20543F186C06B371AB88AD704F7E256130CAF96189368A7D0CB6CCF", "0:E33ED33A42EB2032059F97D90C706F8400BB256D32139CA707F1564AD699C7DD"]

# The .ton item code hashes, mainnet then testnet.
export fn is_dns_item(nft) = nft != null and (nft.code_hash in ["i1/8nr/TkGTY1fVuRlnIJrt1k5I/XKSHKL5NYK9vUfk=", "Pwq5JTFwyGqu6/6rst4LwtNbTIVKmOo33Czf/ej06BE="] or is_dns_collection(nft.collection_address))
