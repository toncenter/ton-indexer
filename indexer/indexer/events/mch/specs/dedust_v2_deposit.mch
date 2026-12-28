# DeDust V2 deposit flow has final, rejected, and partial matches; a rejected join with no refund leg belongs outside this matcher.

import "lib/common.mch"
import "lib/leg.mch"
import "lib/opcodes.mch"

opcode DedustV2CreditAsset     = 0xdc5ddba1
opcode DedustV2JoinLiquidity   = 0x25251ee0
opcode DedustV2DepositEvent    = 0x35df2e12
opcode DedustV2CreditLiquidity = 0x855afcbd

fn pool_asset(item) = null if item == null else (ton_asset() if item.is_ton else asset(item.address))

# Direct-mint carrier: a jetton master mints straight into the pool's jetton wallet with a deposit notify.
fn valid_direct_mint(internal, notify, credit, join, jw, side_asset) = (
    jw != null
    and account(jw.owner) == join.msg.destination
    and notify.msg.destination == join.msg.destination
    and internal.msg.destination == notify.msg.source
    and internal.msg.source == account(jw.jetton)
    and credit.msg.source == join.msg.destination
    and credit.msg.destination == join.msg.source
    and side_asset != null
    and asset(jw.jetton) == side_asset
    and internal.body.amount == notify.body.jetton_amount
    and notify.body.jetton_amount == credit.body.amount
    and not any_failed(internal)
    and not any_failed(notify)
    and not any_failed(credit)
)

rule dv2_deposit_carrier = xor {
                               op DedustV2PayNative @carrier
                               btype jetton_transfer @carrier
                           }

rule dv2_credit_parent =
    op DedustV2CreditAsset @credit
        <- xor {
               op DedustV2PayNative @carrier
               btype jetton_transfer @carrier
               op JettonNotify @mint_notify <- op JettonInternalTransfer @mint_internal
           }

matcher dedust_v2_deposit_final {
    produces        dedust_v2_deposit_liquidity
    include_excess  false

    op DedustV2JoinLiquidity @join as DedustV2JoinLiquidity {
        -> {
            maybe log op DedustV2DepositEvent @event as DedustV2DepositEvent
            ; maybe op DedustV2CreditLiquidity
            ; maybe btype jetton_transfer @refund_jt_1
            ; maybe btype jetton_transfer @refund_jt_2
            ; maybe op PayoutMessage @refund_ton
        }
        <- $dv2_credit_parent
    }

    parse credit        as DedustV2CreditAsset
    parse carrier       as DedustV2PayNative
    parse mint_notify   as JettonNotify
    parse mint_internal as JettonInternalTransfer
    parse refund_ton    as PayoutMessage

    require pool = lookup dedust_pool(join.msg.destination)
    reject when event == null

    let initiator   = account(join.body.initiator)
    let is_x        = credit.body.is_x
    let pool_x      = pool_asset(at(pool.assets, 0))
    let pool_y      = pool_asset(at(pool.assets, 1))
    let direct_mint = mint_notify != null
    let jetton_in   = carrier != null and carrier.btype == "jetton_transfer"

    let mint_jw = lookup jetton_wallet(mint_notify.msg.source) if direct_mint else null
    reject when direct_mint and not valid_direct_mint(mint_internal, mint_notify, credit, join, mint_jw, pool_x if is_x else pool_y)

    let l = leg(carrier)
    let leg_asset  = asset(mint_jw.jetton) if direct_mint else l.asset
    let leg_wallet = null if direct_mint else l.source_wallet

    let carrier_cell = (parse? carrier.data.forward_payload as DedustV2PayJetton).payment_payload if jetton_in else ((parse? tail_unwrap(mint_notify.body.forward_payload_cell) as DedustV2PayJetton).payment_payload if direct_mint else carrier.body.payment_payload)
    let payload      = parse? carrier_cell as DedustV2DepositPayload
    reject when direct_mint and payload == null

    reject when refund_jt_1 != null and refund_jt_1.data.receiver != initiator
    reject when refund_jt_2 != null and refund_jt_2.data.receiver != initiator
    reject when refund_ton != null and refund_ton.msg.destination != initiator

    let jetton_excesses = concat(
        [[refund_jt_1.data.asset, refund_jt_1.data.amount]] if refund_jt_1 != null else [],
        [[refund_jt_2.data.asset, refund_jt_2.data.amount]] if refund_jt_2 != null else [])
    let ton_excesses    = [[ton_asset(), amount(refund_ton.body.amount)]] if refund_ton != null else []

    out {
        dex:              "dedust_v2"
        sender:           initiator
        pool:             join.msg.destination
        deposit_contract: join.msg.source
        amount_1:         amount(event.body.amount_x_in)
        asset_1:          (leg_asset if is_x else null) ?? pool_x
        sender_wallet_1:  leg_wallet if is_x else null
        amount_2:         amount(event.body.amount_y_in)
        asset_2:          (null if is_x else leg_asset) ?? pool_y
        sender_wallet_2:  null if is_x else leg_wallet
        target_amount_1:  amount(payload.amount_x)
        target_amount_2:  amount(payload.amount_y)
        lp_tokens_minted: amount(event.body.liquidity)
        vault_excesses:   concat(jetton_excesses, ton_excesses)
    }
}

matcher dedust_v2_deposit_rejected {
    produces        dedust_v2_deposit_liquidity
    include_excess  false

    op DedustV2JoinLiquidity @join as DedustV2JoinLiquidity {
        -> {
            maybe btype jetton_transfer @refund_jt_1
            ; maybe btype jetton_transfer @refund_jt_2
            ; maybe op PayoutMessage @refund_ton
            ; maybe log op DedustV2DepositEvent @event
            ; maybe op Excess
        }
        <- $dv2_credit_parent
    }

    parse credit        as DedustV2CreditAsset
    parse carrier       as DedustV2PayNative
    parse mint_notify   as JettonNotify
    parse mint_internal as JettonInternalTransfer
    parse refund_ton    as PayoutMessage

    require pool = lookup dedust_pool(join.msg.destination)
    reject when event != null

    let initiator   = account(join.body.initiator)
    let is_x        = credit.body.is_x
    let pool_x      = pool_asset(at(pool.assets, 0))
    let pool_y      = pool_asset(at(pool.assets, 1))
    let direct_mint = mint_notify != null
    let jetton_in   = carrier != null and carrier.btype == "jetton_transfer"

    let mint_jw = lookup jetton_wallet(mint_notify.msg.source) if direct_mint else null
    reject when direct_mint and not valid_direct_mint(mint_internal, mint_notify, credit, join, mint_jw, pool_x if is_x else pool_y)

    let l = leg(carrier)
    let leg_asset  = asset(mint_jw.jetton) if direct_mint else l.asset
    let leg_wallet = null if direct_mint else l.source_wallet

    let carrier_cell = (parse? carrier.data.forward_payload as DedustV2PayJetton).payment_payload if jetton_in else ((parse? tail_unwrap(mint_notify.body.forward_payload_cell) as DedustV2PayJetton).payment_payload if direct_mint else carrier.body.payment_payload)
    let payload      = parse? carrier_cell as DedustV2DepositPayload
    reject when direct_mint and payload == null

    reject when refund_jt_1 != null and refund_jt_1.data.receiver != initiator
    reject when refund_jt_2 != null and refund_jt_2.data.receiver != initiator
    reject when refund_ton != null and refund_ton.msg.destination != initiator

    let jetton_excesses = concat(
        [[refund_jt_1.data.asset, refund_jt_1.data.amount]] if refund_jt_1 != null else [],
        [[refund_jt_2.data.asset, refund_jt_2.data.amount]] if refund_jt_2 != null else [])
    let ton_excesses    = [[ton_asset(), amount(refund_ton.body.amount)]] if refund_ton != null else []
    let excesses        = concat(jetton_excesses, ton_excesses)
    reject when len(excesses) == 0

    failed when true

    out {
        dex:              "dedust_v2"
        sender:           initiator
        pool:             join.msg.destination
        deposit_contract: join.msg.source
        amount_1:         amount(join.body.amount_x)
        asset_1:          (leg_asset if is_x else null) ?? pool_x
        sender_wallet_1:  leg_wallet if is_x else null
        amount_2:         amount(join.body.amount_y)
        asset_2:          (null if is_x else leg_asset) ?? pool_y
        sender_wallet_2:  null if is_x else leg_wallet
        target_amount_1:  amount(payload.amount_x)
        target_amount_2:  amount(payload.amount_y)
        lp_tokens_minted: null
        vault_excesses:   excesses
    }
}

matcher dedust_v2_deposit_partial {
    produces        dedust_v2_deposit_liquidity_partial
    include_excess  false

    op DedustV2CreditAsset @credit as DedustV2CreditAsset {
        -> { maybe op Excess ; maybe peek op DedustV2JoinLiquidity @joining }
        <- $dv2_deposit_carrier
    }

    parse carrier as DedustV2PayNative
    # A credit that triggers the join belongs to the final or rejected match.
    reject when joining != null

    let is_x      = credit.body.is_x

    let l = leg(carrier)
    let leg_amount = amount(credit.body.amount)

    out {
        dex:              "dedust_v2"
        sender:           l.source
        pool:             credit.msg.source
        deposit_contract: credit.msg.destination
        amount_1:         leg_amount if is_x else null
        asset_1:          l.asset if is_x else null
        sender_wallet_1:  l.source_wallet if is_x else null
        amount_2:         null if is_x else leg_amount
        asset_2:          null if is_x else l.asset
        sender_wallet_2:  null if is_x else l.source_wallet
        lp_tokens_minted: null
    }
}
