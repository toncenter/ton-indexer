# Matches NFT ownership transfers, including GetGems sale and auction purchases.

import "lib/common.mch"
import "lib/getgems.mch"
import "lib/opcodes.mch"
opcode NftTransfer          = 0x5FCC3D14
matcher nft_transfer {
    produces        nft_transfer
    shape           nft_transfer_parent_absorb
    include_excess  false
    include_bounces false

    op NftTransfer @transfer as NftTransfer {
        -> {
            maybe op NftOwnershipAssigned
            ; maybe op Excess
        }
        <- maybe peek any @funding_parent
    }

    reject when transfer.body == null
    require nft = nft_transfer_data(account(transfer.msg.transaction.account))
    let new_owner = account(transfer.body.new_owner)
    # prev_owner is the transfer sender: the ownership_assigned body is sender-controlled
    let prev_owner = account(transfer.msg.source) ?? addr_none()
    let rd = account(transfer.body.response_destination)
    let parent_acct = funding_parent.msg.transaction.account
    let buy_command = (
        funding_parent.btype == "call_contract"
        and funding_parent.msg.opcode == 2
        and funding_parent.msg.destination == transfer.msg.source
        and funding_parent.msg.source != null
        and not (funding_parent.msg.bounced ?? false)
        and not any_failed(funding_parent)
        and not any_failed(transfer)
    )
    let owner_match = (funding_parent.btype == "ton_transfer" or buy_command) and account(funding_parent.msg.source) == new_owner
    let sale = getgems_sale(parent_acct)
    let auction = getgems_auction(parent_acct)
    let have_sale = owner_match and sale != null
    let have_auc = (
        not have_sale and auction != null
        and auction.last_member != null
        and account(auction.last_member) == new_owner
        and auction.last_bid > 0
    )
    let pd_nft = account(sale.nft_address) if have_sale else account(auction.nft_addr)
    let real_owner = (account(sale.nft_owner_address) ?? addr_none()) if have_sale else (account(auction.nft_owner) ?? addr_none())
    let is_purchase = (have_sale or have_auc) and pd_nft == nft.address and real_owner != new_owner
    let is_auc_purchase = is_purchase and have_auc
    # Auctions send marketplace fee and royalty before the seller's proceeds, so select the latest TON payout.
    let payments = stable_sort_by(out_messages(funding_parent) as m => 0 - (m.created_lt ?? 0)) if is_auc_purchase else []
    let proceeds = find(payments as m => (m.opcode == null or m.opcode == 0) and account(m.destination) == real_owner)
    # Fixprice v4r1 disables TON purchases when full_price is zero.
    let sale_price = null if (getgems_sale_version(sale.code_hash) == 4 and sale.full_price == 0) else amount(sale.full_price)
    failed when any_failed(transfer)
    out {
        is_purchase:          is_purchase
        prev_owner:           prev_owner
        new_owner:            new_owner
        query_id:             transfer.body.query_id
        forward_amount:       amount(transfer.body.forward_amount)
        response_destination: rd if rd != addr_none() else null
        custom_payload:       b64(transfer.body.custom_payload)
        forward_payload:      b64(transfer.body.forward_payload)
        nft:                  nft
        marketplace_address?: ((account(sale.marketplace_address) ?? addr_none()) if have_sale else (account(auction.mp_addr) ?? addr_none())) if is_purchase else null
        price?:               (sale_price if have_sale else amount(auction.last_bid)) if is_purchase else null
        real_prev_owner?:     real_owner if is_purchase else null
        auction_purchase:     is_auc_purchase
        auction_payout_hash:  proceeds.msg_hash
        sale_buy_command?:    true if is_purchase and have_sale and buy_command else null
    }
}
