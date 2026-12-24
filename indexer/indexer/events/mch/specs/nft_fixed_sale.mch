# A fixed-price sale of one NFT. The sale's StateInit hash proves its code and
# terms, coming from a deploy in the same trace or from account data.

import "lib/common.mch"

opcode FixedSaleBuy         = 0x474D0001
opcode FixedSaleChangePrice = 0x474D0002
opcode FixedSaleCancel      = 0x474D0003

matcher nft_fixed_sale_create {
    produces nft_fixed_sale_create

    # A listing starts when the sale accepts the NFT; the sale may deploy in this trace or earlier.
    # A top-up carrying the same StateInit can reach a sale deployed earlier.
    btype nft_transfer @deposit
      <- maybe peek any @wallet
        -> { maybe peek btype ton_transfer @deploy where (.destination == deposit.data.new_owner and .msg.transaction.orig_status in ["nonexist", "uninit"] and state_init(.) != null) }

    # A pending trace cannot read a sale deployed in the same trace from tier-2 state.
    let stored = lookup nft_fixed_sale(deposit.data.new_owner)
    let sale   = nft_fixed_sale_init(deploy) ?? stored
    # A refused deposit sends the NFT back; an unpaid or invalid one aborts.
    reject when sale == null or not nft_ownership_accepted(deposit)
    reject when account(deposit.data.nft.address) != sale.nft
    out {
        source:         account(deposit.data.prev_owner)
        destination:    account(deposit.data.new_owner)
        seller:         sale.seller
        amount:         null
        nft_address:    sale.nft
        nft_collection: account(deposit.data.nft.collection.address)
        nft_index:      deposit.data.nft.index
        query_id:       deposit.data.query_id
        full_price:     amount(sale.initial_price)
        fee_amount:     amount(muldiv(sale.initial_price, sale.fee_bps, 10000))
        fee_address:    sale.fee_address
    }
}

matcher nft_fixed_sale_update {
    produces nft_fixed_sale_update
    include_bounces false

    op FixedSaleChangePrice @update as FixedSaleChangePrice where (.source != null)

    require sale  = lookup nft_fixed_sale(update.msg.destination)
    require price = update.body.price
    reject when update.msg.source != sale.seller
    let nft = lookup nft_item(sale.nft)
    failed when tx_failed(update)
    out {
        source:         sale.seller
        destination:    update.msg.destination
        amount:         null
        nft_address:    sale.nft
        nft_collection: account(nft.collection_address)
        nft_index:      nft.index
        full_price:     amount(price)
        fee_amount:     amount(muldiv(price, sale.fee_bps, 10000))
        fee_address:    sale.fee_address
    }
}

matcher nft_fixed_sale_purchase {
    produces nft_fixed_sale_purchase

    # The sale pays the seller before it sweeps the rest to the fee address.
    op FixedSaleBuy @buy where (.source != null)
      -> { btype ton_transfer @payout
         ; btype nft_transfer @onward
         ; peek btype ton_transfer @fee }

    require sale = lookup nft_fixed_sale(buy.msg.destination)
    let sale_address = buy.msg.destination
    reject when payout.msg.destination != sale.seller or fee.msg.destination != sale.fee_address
    reject when account(onward.data.prev_owner) != sale_address or account(onward.data.nft.address) != sale.nft
    # The NFT goes on non-bounceable, so a rejected transfer leaves it with the sale.
    failed when onward.failed
    out {
        source:         sale.seller
        destination:    account(onward.data.new_owner)
        buyer:          buy.msg.source
        escrow:         sale_address
        amount:         amount(payout.msg.value)
        nft_address:    sale.nft
        nft_collection: account(onward.data.nft.collection.address)
        nft_index:      onward.data.nft.index
        query_id:       onward.data.query_id
        price:          amount(payout.msg.value)
        fee_amount:     amount(muldiv(payout.msg.value, sale.fee_bps, 10000))
        fee_address:    sale.fee_address
    }
}

matcher nft_fixed_sale_cancel {
    produces nft_fixed_sale_cancel
    include_bounces false

    op FixedSaleCancel @cancel where (.source != null)
      -> maybe btype nft_transfer @back where (.prev_owner == cancel.data.destination and .new_owner == cancel.data.source)

    require sale = lookup nft_fixed_sale(cancel.msg.destination)
    reject when cancel.msg.source != sale.seller
    let nft = lookup nft_item(sale.nft)
    failed when tx_failed(cancel) or (back.failed ?? false)
    out {
        source:         sale.seller
        destination:    cancel.msg.destination
        amount:         null
        nft_address:    sale.nft
        nft_collection: account(nft.collection_address)
        nft_index:      nft.index
    }
}
