# Tonco liquidity covers deposits, pool deployment, and withdrawals; withdrawal exit code 201 counts as a successful payout.

import "lib/common.mch"
import "lib/opcodes.mch"
opcode ToncoAccountV3AddLiquidity      = 0x3ebe5431
opcode ToncoPoolV3FundAccount          = 0x4468de77
opcode ToncoPoolV3MinAndRefund         = 0x81702ef8
opcode ToncoPoolV3StartBurn            = 0x530b5f2c
opcode ToncoPositionNftV3PositionBurn  = 0x46ca335a
opcode ToncoPoolV3Burn                 = 0xd73ac09d
opcode ToncoRouterV3CreatePool         = 0x2e3034ef
opcode ToncoPoolV3Init                 = 0x441c39ed
matcher tonco_deposit_liquidity {
    produces tonco_deposit_liquidity

    op ToncoAccountV3AddLiquidity @add_liquidity as ToncoAccountV3AddLiquidity {
        -> {
            maybe op ToncoPoolV3MinAndRefund
                -> { maybe op ToncoRouterV3PayTo
                        -> { maybe or {
                                 btype jetton_transfer @excess_1 where (not .has_internal_transfer) -> { maybe op PTonTransfer }
                                 btype jetton_transfer @excess_1 where (.has_internal_transfer)
                             }
                           ; maybe or {
                                 btype jetton_transfer @excess_2 where (not .has_internal_transfer) -> { maybe op PTonTransfer }
                                 btype jetton_transfer @excess_2 where (.has_internal_transfer)
                             } }
                   ; btype nft_mint @nft_mint
                   ; maybe op Excess }
        }
        <- op ToncoPoolV3FundAccount <- or {
                                            op JettonNotify <- op PTonTransfer
                                            btype jetton_transfer
                                        }
    }

    reject when add_liquidity.body == null
    require r = tonco_deposit_liquidity_data(add_liquidity, excess_1, excess_2, nft_mint)
    let is_first = add_liquidity.body.new_amount0 > 0
    out {
        sender:            r.sender
        pool:              add_liquidity.msg.source
        account_contract:  add_liquidity.msg.destination
        position_amount_1: amount(add_liquidity.body.new_enough0)
        position_amount_2: amount(add_liquidity.body.new_enough1)
        lp_tokens_minted:  r.lp_tokens_minted
        tick_lower:        add_liquidity.body.tick_lower
        tick_upper:        add_liquidity.body.tick_upper
        nft_index:         r.nft_index
        nft_address:       nft_mint.data.address if nft_mint != null else null
        amount_1:          r.sent_amount if is_first else null
        asset_1:           r.first_asset if is_first else r.second_asset
        sender_wallet_1:   r.sender_wallet if is_first else null
        amount_2:          null if is_first else r.sent_amount
        asset_2:           r.second_asset if is_first else r.first_asset
        sender_wallet_2:   null if is_first else r.sender_wallet
        excesses:          r.excesses
    }
}


matcher tonco_deploy_pool {
    produces tonco_deploy_pool

    op ToncoRouterV3CreatePool @create as ToncoRouterV3CreatePool
      -> op ToncoPoolV3Init @init as ToncoPoolV3Init
        -> maybe op Excess

    reject when create.body == null or init.body == null
    let create_m0 = account(create.body.minters.ref.jetton0_minter)
    let create_m1 = account(create.body.minters.ref.jetton1_minter)
    let init_m0 = account(init.body.minters.ref.jetton0_minter) if init.body.minters != null else null
    let init_m1 = account(init.body.minters.ref.jetton1_minter) if init.body.minters != null else null
    # The router sorts the pool's token pair by address hash before emitting PoolV3Init.
    let swapped = init_m0 != null and init_m0 == create_m1 and init_m1 == create_m0
    failed when tx_failed(init)
    out {
        deployer:              create.msg.source
        router:                create.msg.destination
        pool:                  init.msg.destination
        jetton0_router_wallet: account(create.body.jetton_wallet1) if swapped else account(create.body.jetton_wallet0)
        jetton1_router_wallet: account(create.body.jetton_wallet0) if swapped else account(create.body.jetton_wallet1)
        jetton0_minter:        init_m0 if init_m0 != null else create_m0
        jetton1_minter:        init_m1 if init_m1 != null else create_m1
        tick_spacing:          init.body.tick_spacing if init.body.set_spacing else create.body.tick_spacing
        initial_price_x96:     init.body.initial_price_x96 if init.body.set_price else create.body.initial_price_x96
        protocol_fee:          init.body.protocol_fee
        lp_fee_base:           init.body.lp_fee_base
        lp_fee_current:        init.body.lp_fee_current
        pool_active:           init.body.pool_active
    }
}



matcher tonco_withdraw_liquidity {
    produces tonco_withdraw_liquidity

    op ToncoPoolV3StartBurn @start_burn as ToncoPoolV3StartBurn
      -> op ToncoPositionNftV3PositionBurn @position_burn as ToncoPositionNftV3PositionBurn
        -> op ToncoPoolV3Burn @pool_burn as ToncoPoolV3Burn
          -> op ToncoRouterV3PayTo @pay_to as ToncoRouterV3PayTo
            -> { maybe or {
                     btype jetton_transfer @payout_1 where (not .has_internal_transfer) -> { maybe op PTonTransfer }
                     btype jetton_transfer @payout_1 where (.has_internal_transfer)
                 }
               ; maybe or {
                     btype jetton_transfer @payout_2 where (not .has_internal_transfer) -> { maybe op PTonTransfer }
                     btype jetton_transfer @payout_2 where (.has_internal_transfer)
                 } }


    require pos = lookup nft_item(position_burn.msg.destination)
    reject when account(pos.owner_address) != account(position_burn.body.nft_owner)
    reject when account(pos.collection_address) != start_burn.msg.destination
    reject when start_burn.msg.source != account(position_burn.body.nft_owner)
    require r = tonco_withdraw_payouts(pay_to, pay_to.body, payout_1, payout_2)
    failed when (
        (pay_to.body.exit_code != 0 and pay_to.body.exit_code != 201)
        or (payout_1 != null and any_failed(payout_1))
        or (payout_2 != null and any_failed(payout_2))
    )
    out {
        sender:              account(position_burn.body.nft_owner)
        pool:                start_burn.msg.destination
        burned_nft_index:    pool_burn.body.burned_index if pool_burn.body.burned_index != 0 else start_burn.body.burned_index
        burned_nft_address:  position_burn.msg.destination
        liquidity_burnt:     amount(start_burn.body.liquidity_to_burn)
        tick_lower:          start_burn.body.tick_lower
        tick_upper:          start_burn.body.tick_upper
        amount1_out:         r.amount1_out
        asset1_out:          r.asset1_out
        dex_wallet_1:        r.dex_wallet_1
        dex_jetton_wallet_1: r.dex_jetton_wallet_1
        wallet1:             r.wallet1
        amount2_out:         r.amount2_out
        asset2_out:          r.asset2_out
        dex_wallet_2:        r.dex_wallet_2
        dex_jetton_wallet_2: r.dex_jetton_wallet_2
        wallet2:             r.wallet2
    }
}
