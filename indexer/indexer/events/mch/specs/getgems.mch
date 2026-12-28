# GetGems purchases cover direct seller payouts and finish or stop payout siblings.

import "lib/getgems.mch"

fn is_seller_payout(leg, nft) = (
    leg.data.destination == nft.data.real_prev_owner
    and leg.data.source == nft.data.prev_owner
    and (get(nft.data, "auction_purchase") != true or leg.msg.msg_hash == get(nft.data, "auction_payout_hash"))
)

matcher getgems_nft_purchase {
    produces nft_purchase

    btype nft_transfer @nft where (.is_purchase) {
        -> { maybe btype ton_transfer @payout where (is_seller_payout(., nft)) }
        <- maybe peek any @cmd where ((.msg.opcode == 0 and .comment in ["finish", "stop"]) or .msg.opcode in [2, -210522907]) -> { maybe btype ton_transfer @sib_payout where (is_seller_payout(., nft)) }
    }

    # The sibling payout takes precedence when both payout forms match.
    reject when nft.failed
    let cmd_auction = getgems_auction(cmd.msg.destination) if cmd != null and cmd.btype == "call_contract" else null
    let cmd_ver = getgems_auction_version(cmd_auction.code_hash) if cmd_auction != null else null
    let cmd_ok = (
        cmd == null
        or (cmd.btype == "ton_transfer" and (cmd.data.comment in ["finish", "stop"]))
        or (cmd.btype == "call_contract" and (
            (cmd.data.opcode == 2 and cmd_ver == 3)
            or (cmd.data.opcode == 0xF373ACE5 and cmd_ver == 4)
        ))
    )
    let valid_sib = sib_payout if cmd_ok else null
    require seller_payout = valid_sib ?? payout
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
        price:                    get(nft.data, "price")
        real_prev_owner:          nft.data.real_prev_owner
        marketplace_address:      nft.data.marketplace_address
    }
}
