# Matches DeDust V2 liquidity position fee claims with up to two payout legs.

import "lib/leg.mch"
import "lib/opcodes.mch"

opcode ClaimPositionFees            = 0x5652f1df
opcode ClaimAvailableFees           = 0x25f19752
opcode DedustV2PayoutPositionFees   = 0x29ff1bcf

fn pool_asset(item) = null if item == null else (ton_asset() if item.is_ton else asset(item.address))

matcher dedust_v2_claim_fees {
    produces dedust_v2_claim_fees

    op ClaimPositionFees @claim
      -> op ClaimAvailableFees
        -> op DedustV2PayoutPositionFees @payout_fees as DedustV2PayoutPositionFees
          -> { maybe or {
                         op PayoutMessage @ton_1 as PayoutMessage
                         btype jetton_transfer @jt_1
                     }
             ; maybe or {
                         op PayoutMessage @ton_2 as PayoutMessage
                         btype jetton_transfer @jt_2
                     } }

    # Pool lookup miss routes the legs by fee amount.
    let pool   = lookup dedust_pool(claim.msg.destination)
    let pool_x = pool_asset(at(pool.assets, 0)) if pool != null else null
    let pool_y = pool_asset(at(pool.assets, 1)) if pool != null else null
    let has_pool = pool_x != null and pool_y != null

    let l1 = leg(jt_1 ?? ton_1)
    let a_1     = jt_1.data.amount.value ?? ton_1.body.amount

    let l2 = leg(jt_2 ?? ton_2)
    let a_2     = jt_2.data.amount.value ?? ton_2.body.amount

    let xf     = payout_fees.body.x_fees
    let yf     = payout_fees.body.y_fees
    let lx_amt = l1 if a_1 == xf else (l2 if a_2 == xf else null)
    let ly_amt = l1 if (a_1 != xf and a_1 == yf) else (l2 if (not (a_2 == xf and a_1 != xf) and a_2 == yf) else null)
    let lx = (l1 if (l1 != null and l1.asset == pool_x) else (l2 if (l2 != null and l2.asset == pool_x) else null)) if has_pool else lx_amt
    let ly = (l1 if (l1 != null and l1.asset == pool_y) else (l2 if (l2 != null and l2.asset == pool_y) else null)) if has_pool else ly_amt

    out {
        dex:                 "dedust_v2"
        sender:              claim.msg.source
        pool:                claim.msg.destination
        position:            payout_fees.msg.source
        owner:               account(payout_fees.body.owner)
        amount_x:            amount(xf)
        amount_y:            amount(yf)
        asset_x:             pool_x if has_pool else lx.asset
        asset_y:             pool_y if has_pool else ly.asset
        user_wallet_x:       lx.destination_wallet
        user_wallet_y:       ly.destination_wallet
        dex_wallet_x:        lx.source
        dex_wallet_y:        ly.source
        dex_jetton_wallet_x: lx.source_wallet
        dex_jetton_wallet_y: ly.source_wallet
    }
}
