SELECT DISTINCT account
FROM nft_item_states FINAL
WHERE existing = true AND ifNull(owner, '') = {owner:String}
ORDER BY account;
