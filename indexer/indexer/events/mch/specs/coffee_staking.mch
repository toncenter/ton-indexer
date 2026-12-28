# Coffee staking matchers cover deposits, position withdrawals, and reward claims.
import "lib/common.mch"

opcode CoffeeStakingDeposit             = 0xF9471134
opcode CoffeeStakingPositionWithdraw    = 0xCB03BFAF
opcode CoffeeStakingClaimRewards        = 0xB30C7310

matcher coffee_staking_deposit {
    produces coffee_staking_deposit

    btype jetton_transfer @transfer
      -> op CoffeeStakingDeposit @pool_call
        -> { maybe log op CoffeeStakingDeposit
           ; btype nft_mint @nft }

    out {
        source:              transfer.data.sender
        user_jetton_wallet:  transfer.data.sender_wallet
        pool_jetton_wallet:  transfer.data.receiver_wallet
        pool:                pool_call.msg.destination
        value:               amount(transfer.data.amount)
        minted_item_address: nft.data.address
        minted_item_index:   nft.data.index
        asset:               transfer.data.asset
    }
}

matcher coffee_staking_withdraw {
    produces coffee_staking_withdraw

    op CoffeeStakingPositionWithdraw @withdraw_1
      -> op CoffeeStakingPositionWithdraw @withdraw_2 as CoffeeStakingPositionWithdraw2
        -> { op CoffeeStakingPositionWithdraw @withdraw_3 as CoffeeStakingPositionWithdraw3
               -> btype jetton_transfer @transfer
           ; maybe log op CoffeeStakingPositionWithdraw }

    failed when any_failed(transfer)
    out {
        source:             transfer.data.receiver
        pool:               withdraw_2.msg.destination
        asset:              transfer.data.asset
        amount:             transfer.data.amount
        user_jetton_wallet: transfer.data.receiver_wallet
        pool_jetton_wallet: transfer.data.sender_wallet
        nft_address:        withdraw_1.msg.destination
        nft_index:          withdraw_2.body.nft_id
        points:             withdraw_2.body.points ?? 0
    }
}

matcher coffee_staking_claim_rewards {
    produces coffee_staking_claim_rewards

    op CoffeeStakingClaimRewards @claim as CoffeeStakingClaimRewards
      -> { btype jetton_transfer @transfer
         ; maybe log op CoffeeStakingClaimRewards }

    failed when any_failed(transfer)
    out {
        admin:                   claim.msg.source
        recipient:               transfer.data.receiver
        pool:                    claim.msg.destination
        asset:                   transfer.data.asset
        amount:                  transfer.data.amount
        pool_jetton_wallet:      transfer.data.sender_wallet
        recipient_jetton_wallet: transfer.data.receiver_wallet
    }
}
