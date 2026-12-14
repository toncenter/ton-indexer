# Matches TON DNS first bids, purchases, record changes, renewals, deletions, content edits, and balance releases.
import "lib/common.mch"
import "lib/opcodes.mch"

predicate single_contract_deploy

matcher dns_first_bid {
    produces       auction_bid
    include_excess false

    btype ton_transfer @payment where (.msg.opcode == 0)
      -> pred single_contract_deploy @deploy

    reject when not is_dns_collection(payment.msg.destination) or any_failed(payment)
    reject when any_failed(deploy)

    let item_addr = deploy.msg.transaction.account
    let item = lookup nft_item(item_addr)
    # The item records the deploy message value as its first bid.
    out {
        amount:         amount(deploy.msg.value)
        bidder:         payment.msg.source
        auction:        account(item_addr)
        nft_address:    account(item_addr)
        nft_item_index: item.index if item != null else null
        nft_collection: account(item.collection_address) if item != null else account(payment.msg.destination)
    }
}

matcher dns_purchase {
    produces dns_purchase

    op AuctionFillUp @anchor as AuctionFillUpMessage
      <- peek btype call_contract @purchase_parent

    let buyer = purchase_parent.msg.source ?? addr_none()
    let nft = lookup nft_item(anchor.msg.source)
    reject when not is_dns_item(nft)
    failed when tx_failed(purchase_parent)
    out {
        nft_address:              anchor.msg.source
        collection_address:       account(nft.collection_address)
        nft_index:                nft.index
        prev_owner:               null
        new_owner:                buyer
        query_id:                 anchor.body.query_id
        forward_amount:           null
        response_destination:     null
        custom_payload:           null
        forward_payload:          null
        payout_amount:            amount(anchor.msg.value)
        payout_comment_encrypted: null
        payout_comment_encoded:   null
        payout_comment:           null
        price:                    amount(anchor.msg.value)
        real_prev_owner:          null
        marketplace_address:      null
    }
}

opcode ChangeDnsRecord = 0x4eb1f0f9

matcher change_dns {
    produces change_dns | renew_dns | delete_dns

    op ChangeDnsRecord @dns as ChangeDnsRecordMessage -> maybe op Bounce

    let nft = lookup nft_item(dns.msg.destination)
    reject when nft == null
    failed when any_failed(dns)
    produces switch {
        when dns.body.has_value => change_dns out {
            source:               dns.msg.source
            destination:          dns.msg.destination
            key:                  dns.body.key
            value:                dns.body.value
            collection_address?:  account(nft.collection_address)
        }
        # A missing value with a key below 2^32 renews the DNS record.
        # dns.ton.org renews with 224 zero bits followed by its 32-bit query id.
        when hex(dns.body.key, 32) < "0000000000000000000000000000000000000000000000000000000100000000" => renew_dns out {
            source:               dns.msg.source
            destination:          dns.msg.destination
            collection_address?:  account(nft.collection_address)
        }
        else => delete_dns out {
            source:               dns.msg.source
            destination:          dns.msg.destination
            key:                  dns.body.key
            collection_address?:  account(nft.collection_address)
        }
    }
}

opcode DnsEditContent = 0x1a0b9d51

matcher dns_edit_content {
    produces dns_edit_content

    op DnsEditContent @edit -> maybe op Bounce

    let nft = lookup nft_item(edit.msg.destination)
    reject when not is_dns_item(nft)
    failed when any_failed(edit)
    out {
        source:              edit.msg.source
        destination:         edit.msg.destination
        collection_address?: account(nft.collection_address)
    }
}

opcode DnsReleaseBalance = 0x4ed14b65

matcher dns_release {
    produces dns_release

    op DnsReleaseBalance @anchor as DnsReleaseBalanceMessage
      -> maybe op DnsReleaseBalance @payout

    let nft = lookup nft_item(anchor.msg.destination)
    reject when not is_dns_item(nft)
    failed when any_failed(anchor)
    out {
        query_id:      anchor.body.query_id
        nft_address:   anchor.msg.destination
        nft_collection: account(nft.collection_address)
        nft_index:     nft.index
        source:        anchor.msg.source
        value:         amount(anchor.msg.value)
        prev_owner:    payout.msg.destination if payout != null else null
        payout_amount: amount(payout.msg.value) if payout != null else null
    }
}
