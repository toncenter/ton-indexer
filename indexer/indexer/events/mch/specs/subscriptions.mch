# Wallet plugin subscriptions cover recurring payments and plugin destruction.
import "lib/common.mch"

opcode Request              = 0x706C7567
opcode Response             = 0xF06C7567
opcode Payment              = 0x73756273
opcode WalletPluginDestruct = 0x64737472

matcher subscribe {
    produces subscribe

    op Response @resp {
        -> { op Payment @pay }
        <- maybe op Request @req as SubscriptionPaymentRequest
    }

    # Subscription payments are non-bounceable by default, so an aborted non-bounceable payment still delivers TON.
    failed when any_failed(pay) and (pay.msg.bounce ?? false)
    out {
        subscriber:       resp.msg.source
        subscription:     resp.msg.destination
        beneficiary:      pay.msg.destination
        amount:           amount(pay.msg.value)
        requested_amount: amount(req.body.grams) if req != null else null
    }
}

fn is_wallet_v4(addr) = (
    lookup code_hash(addr) in [
        "ZN1UgFUixb6KnbWc6gEFzPDQh4bKeb64y3nogKjXMi0=",
        "/rX/aCDi/w2Ug+fg1iyBfYRniftK5YDIeIZtlZ2r1cA=",
    ]
)

matcher unsubscribe {
    produces unsubscribe

    op WalletPluginDestruct @destruct -> { many[0..] op WalletPluginDestruct @responses }

    let n = len(responses)
    # Single-message dstr into Wallet V4 from a non-V4 sender goes from plugin to wallet.
    let dst_is_v4 = is_wallet_v4(destruct.msg.destination) if n == 0 else false
    let single_from_plugin = dst_is_v4 and not is_wallet_v4(destruct.msg.source)
    let r0 = first(responses) if n >= 1 else null
    let r1 = last(responses) if n == 2 else null
    let b_is_0 = r0 != null and r0.msg.destination == destruct.msg.source
    let b_is_1 = r1 != null and r1.msg.destination == destruct.msg.source
    let v4_child = r1.msg.destination if b_is_0 else (r0.msg.destination if b_is_1 else null)
    # Beneficiary-initiated V1 cancel forwards dstr to both the Wallet V4 subscriber and back to beneficiary.
    let two_child_v1 = n == 2 and v4_child != null and is_wallet_v4(v4_child)

    failed when any_failed(destruct)
    out {
        subscriber: (
            destruct.msg.destination if single_from_plugin
            else v4_child if two_child_v1
            else destruct.msg.source
        )
        subscription: destruct.msg.source if single_from_plugin else destruct.msg.destination
        beneficiary: (
            null if single_from_plugin
            else destruct.msg.source if two_child_v1
            else r0.msg.destination if n >= 1
            else null
        )
    }
}
