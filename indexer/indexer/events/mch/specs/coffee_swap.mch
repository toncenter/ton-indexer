# Coffee swaps cover successful pool hops and terminal jetton or native payouts.

import "lib/common.mch"
import "lib/leg.mch"
import "lib/opcodes.mch"

opcode CoffeeSwapNative          = 0xc0ffee00
opcode CoffeeSwapInternal        = 0xc0ffee20
opcode CoffeeSwapSuccessfulEvent = 0xc0ffee30

rule swap_chain = or {
                      op CoffeeSwapInternal -> log op CoffeeSwapSuccessfulEvent @peer_event as CoffeeSwapEvent -> maybe $swap_chain
                      op CoffeePayoutInternal @exit_payout as CoffeePayoutInternal -> {
                          maybe or {
                              btype jetton_transfer @exit_out
                              op CoffeePayout @exit_out
                          }
                          ; maybe op CoffeeNotification @exit_notif
                      }
                  }

matcher coffee_swap {
    produces jetton_swap

    op CoffeeSwapInternal @swap {
        -> {
            log op CoffeeSwapSuccessfulEvent @event as CoffeeSwapEvent
            ; or {
                  $swap_chain
                  op CoffeePayoutInternal @payout as CoffeePayoutInternal
                  -> {
                         maybe or {
                             btype jetton_transfer @out_transfer
                             op CoffeePayout @out_transfer
                         }
                         ; maybe op CoffeeNotification @out_notif
                     }
              }
        }
        <- xor {
               op CoffeeSwapNative @in_transfer as CoffeeSwapNative
               btype jetton_transfer @in_transfer
           }
    }

    require po = first(exit_payout) ?? payout
    require ol = first(exit_out) ?? out_transfer ?? first(exit_notif) ?? out_notif
    let li = leg(in_transfer)
    let ton_payout = ol.btype != "jetton_transfer" and ol.data.opcode == 0xc0ffee32
    let ton_notif  = ol.btype != "jetton_transfer" and ol.data.opcode == 0xc0ffee36
    reject when event.body == null or any(peer_event.body as e => e == null)
    reject when li.is_ton and in_transfer.body == null
    reject when (ton_payout or ton_notif) and po.body == null
    # Standalone CoffeeNotification carries no amount and replaces CoffeePayout only for native TON payouts to the recipient.
    reject when ton_notif and (ol.msg.destination != (account(po.body.recipient) ?? addr_none()) or any(out_messages(po) as m => m.opcode == 0x0f8a7ea5))

    let lo = leg(ol) if ol.btype == "jetton_transfer" else (
        ton_leg(amount(po.body.amount), po.msg.source, account(po.body.recipient) ?? addr_none()) if ton_payout
        else ton_leg(amount(po.body.amount), ol.msg.source, ol.msg.destination))
    let bodies = concat([event.body], peer_event.body)
    let peer_assets = map(peer_event.body as e => asset_of(e.asset))
    let hops = zip(zip(map(bodies, "amount_in"), map(bodies, "amount_out")),
                   zip(concat([asset_of(event.body.asset)], peer_assets), concat(peer_assets, [lo.asset])))

    # Native TON payouts are non-bounceable, so only failed jetton payouts or failed inputs mark the swap failed.
    failed when (ol.btype == "jetton_transfer" and ol.failed) or any_failed(in_transfer)
    out {
        dex:               "coffee"
        sender:            li.source
        source_asset:      li.asset
        destination_asset: lo.asset
        dex_incoming_transfer: {
            asset:                     li.asset
            amount:                    amount(in_transfer.body.amount) if li.is_ton else li.amount
            source:                    li.source
            source_jetton_wallet:      li.source_wallet
            destination:               li.destination
            destination_jetton_wallet: li.destination_wallet
        }
        dex_outgoing_transfer: {
            asset:                     lo.asset
            amount:                    lo.amount
            source:                    lo.source
            source_jetton_wallet:      lo.source_wallet
            destination:               lo.destination
            destination_jetton_wallet: lo.destination_wallet
        }
        peer_swaps: map(hops as h => {
                        in:  { asset: first(last(h)), amount: amount(first(first(h))) }
                        out: { asset: last(last(h)),  amount: amount(last(first(h))) }
                    }) if len(peer_event) > 0 else []
        referral_amount:  null
        referral_address: null
    }
}
