package crud

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
)

// legacyActionColumns is the column list ScanLegacyRawAction reads.
const legacyActionColumns = `A.trace_id, A.action_id, A.start_lt, A.end_lt, A.start_utime, A.end_utime,
		A.trace_end_lt, A.trace_end_utime, A.trace_mc_seqno_end, A.source, A.source_secondary,
		A.destination, A.destination_secondary, A.asset, A.asset_secondary, A.asset2, A.asset2_secondary, A.opcode, A.tx_hashes,
		A.type, (A.ton_transfer_data).content, (A.ton_transfer_data).encrypted, A.value, A.amount,
		(A.jetton_transfer_data).response_destination, (A.jetton_transfer_data).forward_amount, (A.jetton_transfer_data).query_id,
		(A.jetton_transfer_data).custom_payload, (A.jetton_transfer_data).forward_payload, (A.jetton_transfer_data).comment,
		(A.jetton_transfer_data).is_encrypted_comment, (A.nft_transfer_data).is_purchase, (A.nft_transfer_data).price,
		(A.nft_transfer_data).query_id, (A.nft_transfer_data).custom_payload, (A.nft_transfer_data).forward_payload,
		(A.nft_transfer_data).forward_amount, (A.nft_transfer_data).response_destination, (A.nft_transfer_data).nft_item_index, (A.nft_transfer_data).marketplace, (A.nft_transfer_data).real_prev_owner,
		(A.nft_transfer_data).marketplace_address,
		(A.nft_transfer_data).payout_amount,
		(A.nft_transfer_data).payout_comment_encrypted,
		(A.nft_transfer_data).payout_comment_encoded,
		(A.nft_transfer_data).payout_comment,
		(A.nft_transfer_data).royalty_amount,
		(A.nft_listing_data).nft_item_index,
		(A.nft_listing_data).full_price,
		(A.nft_listing_data).marketplace_fee,
		(A.nft_listing_data).royalty_amount,
		(A.nft_listing_data).mp_fee_factor,
		(A.nft_listing_data).mp_fee_base,
		(A.nft_listing_data).royalty_fee_base,
		(A.nft_listing_data).max_bid,
		(A.nft_listing_data).min_bid,
		(A.nft_listing_data).marketplace_fee_address,
		(A.nft_listing_data).royalty_address,
		(A.nft_listing_data).marketplace,
		(A.jetton_swap_data).dex, (A.jetton_swap_data).sender, ((A.jetton_swap_data).dex_incoming_transfer).amount,
		((A.jetton_swap_data).dex_incoming_transfer).asset, ((A.jetton_swap_data).dex_incoming_transfer).source,
		((A.jetton_swap_data).dex_incoming_transfer).destination, ((A.jetton_swap_data).dex_incoming_transfer).source_jetton_wallet,
		((A.jetton_swap_data).dex_incoming_transfer).destination_jetton_wallet, ((A.jetton_swap_data).dex_outgoing_transfer).amount,
		((A.jetton_swap_data).dex_outgoing_transfer).asset, ((A.jetton_swap_data).dex_outgoing_transfer).source,
		((A.jetton_swap_data).dex_outgoing_transfer).destination, ((A.jetton_swap_data).dex_outgoing_transfer).source_jetton_wallet,
		((A.jetton_swap_data).dex_outgoing_transfer).destination_jetton_wallet, (A.jetton_swap_data).peer_swaps,
		(A.jetton_swap_data).min_out_amount,
		(A.change_dns_record_data).key, (A.change_dns_record_data).value_schema, (A.change_dns_record_data).value,
		(A.change_dns_record_data).flags, (A.nft_mint_data).nft_item_index,
		(A.dex_withdraw_liquidity_data).dex,
		(A.dex_withdraw_liquidity_data).amount1,
		(A.dex_withdraw_liquidity_data).amount2,
		(A.dex_withdraw_liquidity_data).asset1_out,
		(A.dex_withdraw_liquidity_data).asset2_out,
		(A.dex_withdraw_liquidity_data).user_jetton_wallet_1,
		(A.dex_withdraw_liquidity_data).user_jetton_wallet_2,
		(A.dex_withdraw_liquidity_data).dex_jetton_wallet_1,
		(A.dex_withdraw_liquidity_data).dex_jetton_wallet_2,
		(A.dex_withdraw_liquidity_data).lp_tokens_burnt,
		(A.dex_withdraw_liquidity_data).burned_nft_index,
		(A.dex_withdraw_liquidity_data).burned_nft_address,
		(A.dex_withdraw_liquidity_data).tick_lower,
		(A.dex_withdraw_liquidity_data).tick_upper,
		(A.dex_deposit_liquidity_data).dex,
		(A.dex_deposit_liquidity_data).amount1,
		(A.dex_deposit_liquidity_data).amount2,
		(A.dex_deposit_liquidity_data).asset1,
		(A.dex_deposit_liquidity_data).asset2,
		(A.dex_deposit_liquidity_data).user_jetton_wallet_1,
		(A.dex_deposit_liquidity_data).user_jetton_wallet_2,
		(A.dex_deposit_liquidity_data).lp_tokens_minted,
		(A.dex_deposit_liquidity_data).target_asset_1,
		(A.dex_deposit_liquidity_data).target_asset_2,
		(A.dex_deposit_liquidity_data).target_amount_1,
		(A.dex_deposit_liquidity_data).target_amount_2,
		(A.dex_deposit_liquidity_data).vault_excesses,
		(A.dex_deposit_liquidity_data).tick_lower,
		(A.dex_deposit_liquidity_data).tick_upper,
		(A.dex_deposit_liquidity_data).nft_index,
		(A.dex_deposit_liquidity_data).nft_address,
		(A.staking_data).provider,
		(A.staking_data).ts_nft,
		(A.staking_data).tokens_burnt,
		(A.staking_data).tokens_minted,
		A.success,
		2 as finality,
		A.trace_external_hash,
		A.trace_external_hash_norm,
		A.value_extra_currencies,
		(A.multisig_create_order_data).query_id,
		(A.multisig_create_order_data).order_seqno,
		(A.multisig_create_order_data).is_created_by_signer,
		(A.multisig_create_order_data).is_signed_by_creator,
		(A.multisig_create_order_data).creator_index,
		(A.multisig_create_order_data).expiration_date,
		(A.multisig_create_order_data).order_boc,
		(A.multisig_approve_data).signer_index,
		(A.multisig_approve_data).exit_code,
		(A.multisig_execute_data).query_id,
		(A.multisig_execute_data).order_seqno,
		(A.multisig_execute_data).expiration_date,
		(A.multisig_execute_data).approvals_num,
		(A.multisig_execute_data).signers_hash,
		(A.multisig_execute_data).order_boc,
		(A.vesting_send_message_data).query_id,
		(A.vesting_send_message_data).message_boc,
		(A.vesting_add_whitelist_data).query_id,
		(A.vesting_add_whitelist_data).accounts_added,
		(A.evaa_supply_data).sender_jetton_wallet,
		(A.evaa_supply_data).recipient_jetton_wallet,
		(A.evaa_supply_data).master_jetton_wallet,
		(A.evaa_supply_data).master,
		(A.evaa_supply_data).asset_id,
		(A.evaa_supply_data).is_ton,
		(A.evaa_withdraw_data).recipient_jetton_wallet,
		(A.evaa_withdraw_data).master_jetton_wallet,
		(A.evaa_withdraw_data).master,
		(A.evaa_withdraw_data).fail_reason,
		(A.evaa_withdraw_data).asset_id,
		(A.evaa_liquidate_data).fail_reason,
		(A.evaa_liquidate_data).debt_amount,
		(A.evaa_liquidate_data).asset_id,
		(A.jvault_claim_data).claimed_jettons,
		(A.jvault_claim_data).claimed_amounts,
		(A.jvault_stake_data).period,
		(A.jvault_stake_data).minted_stake_jettons,
		(A.jvault_stake_data).stake_wallet,
		(A.tonco_deploy_pool_data).jetton0_router_wallet,
		(A.tonco_deploy_pool_data).jetton1_router_wallet,
		(A.tonco_deploy_pool_data).jetton0_minter,
		(A.tonco_deploy_pool_data).jetton1_minter,
		(A.tonco_deploy_pool_data).tick_spacing,
		(A.tonco_deploy_pool_data).initial_price_x96,
		(A.tonco_deploy_pool_data).protocol_fee,
		(A.tonco_deploy_pool_data).lp_fee_base,
		(A.tonco_deploy_pool_data).lp_fee_current,
		(A.tonco_deploy_pool_data).pool_active,
		(A.coffee_create_pool_data).amount_1,
		(A.coffee_create_pool_data).amount_2,
		(A.coffee_create_pool_data).initiator_1,
		(A.coffee_create_pool_data).initiator_2,
		(A.coffee_create_pool_data).provided_asset,
		(A.coffee_create_pool_data).lp_tokens_minted,
		(A.coffee_create_pool_data).pool_creator_contract,
		(A.coffee_staking_deposit_data).minted_item_address,
		(A.coffee_staking_deposit_data).minted_item_index,
		(A.coffee_staking_withdraw_data).nft_address,
		(A.coffee_staking_withdraw_data).nft_index,
		(A.coffee_staking_withdraw_data).points,
		(A.layerzero_send_data).send_request_id,
		(A.layerzero_send_data).msglib_manager,
		(A.layerzero_send_data).msglib,
		(A.layerzero_send_data).uln,
		(A.layerzero_send_data).native_fee,
		(A.layerzero_send_data).zro_fee,
		(A.layerzero_send_data).endpoint,
		(A.layerzero_send_data).channel,
		(A.layerzero_packet_data).src_oapp,
		(A.layerzero_packet_data).dst_oapp,
		(A.layerzero_packet_data).src_eid,
		(A.layerzero_packet_data).dst_eid,
		(A.layerzero_packet_data).nonce,
		(A.layerzero_packet_data).guid,
		(A.layerzero_packet_data).message,
		(A.layerzero_dvn_verify_data).nonce,
		(A.layerzero_dvn_verify_data).status,
		(A.layerzero_dvn_verify_data).dvn,
		(A.layerzero_dvn_verify_data).proxy,
		(A.layerzero_dvn_verify_data).uln,
		(A.layerzero_dvn_verify_data).uln_connection,
		(A.cocoon_worker_payout_data).payout_type,
		(A.cocoon_worker_payout_data).query_id,
		(A.cocoon_worker_payout_data).new_tokens,
		(A.cocoon_worker_payout_data).worker_state,
		(A.cocoon_worker_payout_data).worker_tokens,
		(A.cocoon_proxy_payout_data).query_id,
		(A.cocoon_proxy_charge_data).query_id,
		(A.cocoon_proxy_charge_data).new_tokens_used,
		(A.cocoon_proxy_charge_data).expected_address,
		(A.cocoon_client_top_up_data).query_id,
		(A.cocoon_register_proxy_data).query_id,
		(A.cocoon_unregister_proxy_data).query_id,
		(A.cocoon_unregister_proxy_data).seqno,
		(A.cocoon_client_register_data).query_id,
		(A.cocoon_client_register_data).nonce,
		(A.cocoon_client_change_secret_hash_data).query_id,
		(A.cocoon_client_change_secret_hash_data).new_secret_hash,
		(A.cocoon_client_request_refund_data).query_id,
		(A.cocoon_client_request_refund_data).via_wallet,
		(A.cocoon_grant_refund_data).query_id,
		(A.cocoon_grant_refund_data).new_tokens_used,
		(A.cocoon_grant_refund_data).expected_address,
		(A.cocoon_client_increase_stake_data).query_id,
		(A.cocoon_client_increase_stake_data).new_stake,
		(A.cocoon_client_withdraw_data).query_id,
		(A.cocoon_client_withdraw_data).withdraw_amount,
		A.extra,
		A.ancestor_type,
		ARRAY[]::text[]`

const legacyActionsQuery = `select ` + legacyActionColumns + `
	from actions as A
	join unnest($1::tonhash[], $2::tonhash[], $3::int[]) as K(trace_id, action_id, mc)
	on A.trace_id = K.trace_id and A.action_id = K.action_id and A.trace_mc_seqno_end = K.mc
	where A.trace_mc_seqno_end = any($3::int[])`

type legacyActionKey struct {
	traceID  models.HashType
	actionID models.HashType
	mcSeqno  int32
}

func legacyKeyOf(a *models.RawAction) legacyActionKey {
	return legacyActionKey{*a.TraceId, a.ActionId, a.TraceMcSeqnoEnd}
}

// resolveLegacyActions replaces the placeholders at the pending indexes of actions with
// the rows read by one follow-up query, keeping the page order. A placeholder whose row is
// gone is dropped.
func resolveLegacyActions(ctx context.Context, conn *pgxpool.Conn, actions []models.RawAction, pending []int) ([]models.RawAction, error) {
	if len(pending) == 0 {
		return actions, nil
	}
	traceIDs := make([]string, len(pending))
	actionIDs := make([]string, len(pending))
	mcSeqnos := make([]int32, len(pending))
	for n, i := range pending {
		key := legacyKeyOf(&actions[i])
		traceIDs[n], actionIDs[n], mcSeqnos[n] = string(key.traceID), string(key.actionID), key.mcSeqno
	}
	rows, err := conn.Query(ctx, legacyActionsQuery, pgx.QueryExecModeDescribeExec, traceIDs, actionIDs, mcSeqnos)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	found := make(map[legacyActionKey]models.RawAction, len(pending))
	for rows.Next() {
		act, err := parse.ScanLegacyRawAction(rows)
		if err != nil {
			return nil, err
		}
		found[legacyKeyOf(act)] = *act
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("legacy actions: %w", err)
	}

	res := make([]models.RawAction, 0, len(actions))
	next := 0
	for i := range actions {
		if next < len(pending) && pending[next] == i {
			next++
			if act, ok := found[legacyKeyOf(&actions[i])]; ok {
				res = append(res, act)
			}
			continue
		}
		res = append(res, actions[i])
	}
	return res, nil
}
