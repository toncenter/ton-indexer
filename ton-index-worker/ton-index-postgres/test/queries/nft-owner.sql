SELECT DISTINCT account
FROM public.nft_item_states
WHERE existing IS TRUE AND owner IS NOT NULL AND owner = $1::tonaddr
ORDER BY account;
