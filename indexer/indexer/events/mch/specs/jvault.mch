# Matches JVault stake wallet flows for deposits, withdrawals, reward claims, and withdrawal requests.

import "lib/common.mch"
import "lib/opcodes.mch"

opcode JVaultReceiveJettons        = 0xD68A4AC1
opcode JVaultRequestUpdateRewards  = 0xF5C5BAA3
opcode JVaultUpdateRewards         = 0xAE9307CE
opcode JVaultRequestUpdateReferrer = 0x55C35B40
opcode JVaultUpdateReferrer        = 0x076EE4E0
opcode JVaultSetData               = 0x383411EA
opcode JVaultStakeCancel           = 0x9EADA1D9
opcode JVaultUnstakeJettons        = 0x499A9262
opcode JVaultUnstakeRequest        = 0x0168D4B7
opcode JVaultClaim                 = 0x78D9F109
opcode JVaultSendClaimedRewards    = 0x44BC1FE3

rule jvault_referrals = or {
                            op JVaultRequestUpdateReferrer -> maybe $jvault_referrals
                            op JVaultUpdateReferrer -> maybe $jvault_referrals
                        }

matcher jvault_stake {
    produces jvault_stake

    btype jetton_transfer @transfer
      -> { op JVaultReceiveJettons @receive
             -> or {
                    op JVaultRequestUpdateRewards @request
                      -> { maybe $jvault_referrals ; op JVaultUpdateRewards }
                    op JVaultStakeCancel @cancel
                      -> maybe btype jetton_transfer
                }
         ; maybe op JVaultSetData }
    reject when cancel == null and request == null
    failed when receive.failed
    failed when cancel != null
    failed when (request != null) and request.failed
    out {
        sender:        account(transfer.data.sender)
        sender_wallet: account(transfer.data.sender_wallet)
        asset:         transfer.data.asset
        stake_wallet:  receive.msg.destination
        staking_pool:  receive.msg.source
        staked_amount: transfer.data.desired_amount.value
        period:        parse! transfer.data.forward_payload as JVaultStakePeriodPayload.stake_period
    }
}

matcher jvault_unstake {
    produces jvault_unstake

    op JVaultUnstakeJettons @unstake as JVaultUnstakeJettons
      -> maybe ( op JVaultRequestUpdateRewards @request
                   -> { maybe $jvault_referrals
                      ; maybe btype ton_transfer @fee
                      ; btype jetton_transfer @withdraw
                      ; op JVaultUpdateRewards } )
    let assets = lookup jvault_assets(unstake.msg.destination)
    let early  = request == null or withdraw == null
    reject when assets == null
    reject when assets.asset == null
    reject when (not early) and (assets.asset != withdraw.data.asset)
    failed when early
    failed when (not early) and (unstake.failed or request.failed or withdraw.failed)
    out {
        sender:            unstake.msg.source
        stake_wallet:      unstake.msg.destination
        staking_pool:      request.msg.destination if not early else assets.staking_pool
        unstaked_amount:   withdraw.data.amount if not early else unstake.body.jettons_to_unstake
        requested_amount:  unstake.body.jettons_to_unstake
        unstake_fee_taken: (fee.msg.value ?? 0) if not early else null
        asset:             withdraw.data.asset if not early else assets.asset
        jvault_asset:      assets.jvault_asset
        exit_code:         null if not early else exit_code(unstake)
    }
}

matcher jvault_claim {
    produces jvault_claim

    op JVaultClaim @claim as JVaultClaim
      -> op JVaultSendClaimedRewards @send
           -> {
                  many btype jetton_transfer @withdraw
                ; many[0..] op JettonTransfer @raw_withdraw
                ; op JVaultUpdateRewards
              }
    # Raw JettonTransfer children under send are unindexed (reject) or failed before completing as jetton_transfer (fail).
    reject when any(raw_withdraw as t => not any_failed(t))
    failed when any_failed(claim) or any_failed(send) or any(withdraw as t => t.failed) or any(raw_withdraw as t => any_failed(t))
    out {
        sender:          claim.msg.source
        stake_wallet:    claim.msg.destination
        staking_pool:    send.msg.destination
        claimed_jettons: map(withdraw as t => t.data.asset)
        claimed_amounts: map(withdraw as t => t.data.desired_amount.value if t.data.has_internal_transfer else t.data.amount.value)
    }
}

matcher jvault_unstake_request {
    produces jvault_unstake_request

    op JVaultUnstakeRequest @request_anchor as JVaultUnstakeRequest
      -> maybe ( op JVaultRequestUpdateRewards @request
                   -> { maybe $jvault_referrals ; op JVaultUpdateRewards } )
    let assets = lookup jvault_assets(request_anchor.msg.destination)
    let early  = request == null
    reject when assets == null
    reject when early and assets.asset == null
    failed when early
    failed when (not early) and (request_anchor.failed or request.failed)
    out {
        sender:           request_anchor.msg.source
        stake_wallet:     request_anchor.msg.destination
        staking_pool:     assets.staking_pool if early else request.msg.destination
        requested_amount: request_anchor.body.jettons_to_unstake
        asset:            assets.asset
        jvault_asset:     assets.jvault_asset
        exit_code:        exit_code(request_anchor) if early else null
    }
}
