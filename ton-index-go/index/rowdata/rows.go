// Package rowdata shares primitive SQL scans and immutable payload decoding.
// It has no enrichment, routing or native ton-marker dependency.
package rowdata

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
)

type SQLQueryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

const TransactionsColumns = `T.account, T.hash, T.lt, T.block_workchain, T.block_shard, T.block_seqno, T.mc_block_seqno, T.trace_id,
	T.prev_trans_hash, T.prev_trans_lt, T.now, T.orig_status, T.end_status, T.total_fees, T.total_fees_extra_currencies,
	T.account_state_hash_before, T.account_state_hash_after, T.descr, T.aborted, T.destroyed, T.credit_first, T.is_tock,
	T.installed, T.storage_fees_collected, T.storage_fees_due, T.storage_status_change, T.credit_due_fees_collected, T.credit,
	T.credit_extra_currencies, T.compute_skipped, T.skipped_reason, T.compute_success, T.compute_msg_state_used, T.compute_account_activated,
	T.compute_gas_fees, T.compute_gas_used, T.compute_gas_limit, T.compute_gas_credit, T.compute_mode, T.compute_exit_code, T.compute_exit_arg,
	T.compute_vm_steps, T.compute_vm_init_state_hash, T.compute_vm_final_state_hash, T.action_success, T.action_valid, T.action_no_funds,
	T.action_status_change, T.action_total_fwd_fees, T.action_total_action_fees, T.action_result_code, T.action_result_arg,
	T.action_tot_actions, T.action_spec_actions, T.action_skipped_actions, T.action_msgs_created, T.action_action_list_hash,
	T.action_tot_msg_size_cells, T.action_tot_msg_size_bits, T.bounce, T.bounce_msg_size_cells, T.bounce_msg_size_bits,
	T.bounce_req_fwd_fees, T.bounce_msg_fees, T.bounce_fwd_fees, T.split_info_cur_shard_pfx_len, T.split_info_acc_split_depth,
	T.split_info_this_addr, T.split_info_sibling_addr, false as emulated, 2 as finality`
const JettonTransfersColumns = `T.tx_hash, T.tx_lt, T.tx_now, T.tx_aborted, T.query_id,
		T.amount, coalesce(T.source::text, '') as source, coalesce(T.destination::text, '') as destination, coalesce(T.jetton_wallet_address::text, '') as jetton_wallet_address, coalesce(T.jetton_master_address::text, '') as jetton_master_address, T.response_destination, T.custom_payload,
		T.forward_ton_amount, T.forward_payload, T.trace_id`

func RegisterTONTypes(ctx context.Context, conn *pgx.Conn) error {
	text_type_names := []string{
		"tonaddr",
		"tonhash",
		"tonbytes",
	}
	for _, type_name := range text_type_names {
		var oid uint32
		err := conn.QueryRow(ctx, "select $1::text::regtype::oid", type_name).Scan(&oid)
		if err != nil {
			return fmt.Errorf("failed to load type '%s': %v", type_name, err)
		}
		conn.TypeMap().RegisterType(&pgtype.Type{Name: type_name, OID: oid, Codec: &pgtype.TextFormatOnlyCodec{Codec: pgtype.TextCodec{}}})
	}

	data_type_names := []string{
		"_tonaddr",
		"_tonhash",
		"_tonbytes",
	}
	for _, name := range data_type_names {
		t, err := conn.LoadType(ctx, name)
		if err != nil {
			return err
		}
		conn.TypeMap().RegisterType(t)
	}
	return nil
}

func ScanTransactions(ctx context.Context, conn SQLQueryer, query string, args ...any) ([]models.Transaction, error) {
	txs := []models.Transaction{}
	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer rows.Close()

	for rows.Next() {
		if tx, err := parse.ScanTransaction(rows); err == nil {
			txs = append(txs, *tx)
		} else {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
	}
	if rows.Err() != nil {
		return nil, models.IndexError{Code: 500, Message: rows.Err().Error()}
	}
	return txs, nil
}

func QueryAccountStates(ctx context.Context, conn SQLQueryer, query string, args ...any) ([]models.AccountState, error) {
	acsts := []models.AccountState{}
	{
		rows, err := conn.Query(ctx, query, args...)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		defer rows.Close()

		for rows.Next() {
			if acst, err := parse.ScanAccountState(rows); err == nil {
				acsts = append(acsts, *acst)
			} else {
				return nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
		if rows.Err() != nil {
			return nil, models.IndexError{Code: 500, Message: rows.Err().Error()}
		}
	}
	return acsts, nil
}

func QueryMessages(ctx context.Context, conn SQLQueryer, query string, args ...any) ([]models.Message, error) {
	msgs := []models.Message{}
	{
		rows, err := conn.Query(ctx, query, args...)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		defer rows.Close()

		for rows.Next() {
			msg, err := parse.ScanMessageWithContent(rows)
			if err != nil {
				return nil, models.IndexError{Code: 500, Message: err.Error()}
			}
			msgs = append(msgs, *msg)
		}
		if rows.Err() != nil {
			return nil, models.IndexError{Code: 500, Message: rows.Err().Error()}
		}
	}

	return msgs, nil
}

func DecodeMessageContents(payloads map[string]string) (map[models.HashType]*models.MessageContent, error) {
	res := make(map[models.HashType]*models.MessageContent, len(payloads))
	for id, payload := range payloads {
		var row struct {
			Hash models.HashType   `json:"hash"`
			Body *models.BytesType `json:"body"`
		}
		if err := json.Unmarshal([]byte(payload), &row); err != nil {
			return nil, fmt.Errorf("decode message_contents %s: %w", id, err)
		}
		hash := row.Hash
		res[hash] = &models.MessageContent{Hash: &hash, Body: row.Body}
	}
	return res, nil
}

func DecodeAccountStates(payloads map[string]string) (map[models.HashType]*models.AccountState, error) {
	res := make(map[models.HashType]*models.AccountState, len(payloads))
	for id, payload := range payloads {
		var row struct {
			Hash                   models.HashType        `json:"hash"`
			Account                *models.AccountAddress `json:"account"`
			Balance                *string                `json:"balance"`
			BalanceExtraCurrencies map[string]string      `json:"balance_extra_currencies"`
			AccountStatus          *string                `json:"account_status"`
			FrozenHash             *models.HashType       `json:"frozen_hash"`
			DataHash               *models.HashType       `json:"data_hash"`
			CodeHash               *models.HashType       `json:"code_hash"`
		}
		if err := json.Unmarshal([]byte(payload), &row); err != nil {
			return nil, fmt.Errorf("decode account_states %s: %w", id, err)
		}
		res[row.Hash] = &models.AccountState{
			Hash:                   row.Hash,
			Account:                row.Account,
			Balance:                row.Balance,
			BalanceExtraCurrencies: row.BalanceExtraCurrencies,
			AccountStatus:          row.AccountStatus,
			FrozenHash:             row.FrozenHash,
			DataHash:               row.DataHash,
			CodeHash:               row.CodeHash,
		}
	}
	return res, nil
}

func DecodeJettonWallet(id string, payload string) (models.JettonWallet, error) {
	var row struct {
		Address           models.AccountAddress `json:"address"`
		Balance           string                `json:"balance"`
		Owner             models.AccountAddress `json:"owner"`
		Jetton            models.AccountAddress `json:"jetton"`
		LastTransactionLt int64                 `json:"last_transaction_lt,string"`
		CodeHash          *models.HashType      `json:"code_hash"`
		DataHash          *models.HashType      `json:"data_hash"`
		MintlessIsClaimed *bool                 `json:"mintless_is_claimed"`
		MintlessAmount    *string               `json:"mintless_amount"`
		MintlessStartFrom *int64                `json:"mintless_start_from"`
		MintlessExpireAt  *int64                `json:"mintless_expire_at"`
		CustomPayloadURI  []string              `json:"custom_payload_api_uri"`
	}
	if err := json.Unmarshal([]byte(payload), &row); err != nil {
		return models.JettonWallet{}, fmt.Errorf("decode jetton_wallets %s: %w", id, err)
	}
	res := models.JettonWallet{
		Address:           row.Address,
		Balance:           row.Balance,
		Owner:             row.Owner,
		Jetton:            row.Jetton,
		LastTransactionLt: row.LastTransactionLt,
		CodeHash:          row.CodeHash,
		DataHash:          row.DataHash,
	}
	if row.MintlessIsClaimed != nil && !*row.MintlessIsClaimed && row.MintlessAmount != nil {
		res.MintlessInfo = &models.JettonWalletMintlessInfo{
			IsClaimed:           row.MintlessIsClaimed,
			Amount:              row.MintlessAmount,
			StartFrom:           row.MintlessStartFrom,
			ExpireAt:            row.MintlessExpireAt,
			CustomPayloadApiUri: row.CustomPayloadURI,
		}
	}
	return res, nil
}

func PayloadDestroyed(id string, table string, payload string) (bool, error) {
	var row struct {
		Destroyed bool `json:"destroyed"`
	}
	if err := json.Unmarshal([]byte(payload), &row); err != nil {
		return false, fmt.Errorf("decode %s %s destroyed flag: %w", table, id, err)
	}
	return row.Destroyed, nil
}
