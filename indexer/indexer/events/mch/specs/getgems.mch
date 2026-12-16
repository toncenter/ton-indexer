# GetGems purchases cover direct seller payouts and finish or stop payout siblings.

matcher getgems_nft_purchase {
    produces nft_purchase
    shape    getgems_proxy_insert

    btype nft_transfer @nft where (.is_purchase) {
        -> { maybe btype ton_transfer @payout where (.destination == nft.data.real_prev_owner) }
        <- maybe peek btype ton_transfer where (.comment in ["finish", "stop"]) -> { maybe peek btype ton_transfer @sib_payout where (.destination == nft.data.real_prev_owner) }
    }

    # The sibling payout takes precedence when both payout forms match.
    reject when nft.failed
    require seller_payout = sib_payout ?? payout
    out {
        nft_address:              nft.data.nft.address
        collection_address:       nft.data.nft.collection.address
        nft_index:                nft.data.nft.index
        prev_owner:               nft.data.prev_owner
        new_owner:                nft.data.new_owner
        query_id:                 nft.data.query_id
        forward_amount:           nft.data.forward_amount
        response_destination:     nft.data.response_destination
        custom_payload:           nft.data.custom_payload
        forward_payload:          nft.data.forward_payload
        payout_amount:            seller_payout.data.value
        payout_comment_encrypted: seller_payout.data.encrypted
        payout_comment_encoded:   seller_payout.data.comment_encoded
        payout_comment:           seller_payout.data.comment
        price:                    nft.data.price
        real_prev_owner:          nft.data.real_prev_owner
        marketplace_address:      nft.data.marketplace_address
    }
}
