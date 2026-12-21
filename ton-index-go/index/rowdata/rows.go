// Package rowdata shares primitive SQL scans.
// It has no enrichment, routing or native ton-marker dependency.
package rowdata

import (
	"context"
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
	T.split_info_this_addr, T.split_info_sibling_addr, false as emulated, 2 as finality,
	T.account_state_balance_before, T.account_state_balance_extra_currencies_before, T.account_state_status_before,
	T.account_state_frozen_hash_before, T.account_state_data_hash_before, T.account_state_code_hash_before,
	T.account_state_balance_after, T.account_state_balance_extra_currencies_after, T.account_state_status_after,
	T.account_state_frozen_hash_after, T.account_state_data_hash_after, T.account_state_code_hash_after`

const JettonTransfersColumns = `T.tx_hash, T.tx_lt, T.tx_now, T.tx_aborted, T.query_id,
		T.amount, coalesce(T.source::text, '') as source, coalesce(T.destination::text, '') as destination, coalesce(T.jetton_wallet_address::text, '') as jetton_wallet_address, coalesce(T.jetton_master_address::text, '') as jetton_master_address, T.response_destination, T.custom_payload,
		T.forward_ton_amount, T.forward_payload, T.trace_id`

func RegisterTONTypes(ctx context.Context, conn *pgx.Conn) error {
	const version = "1.0"
	rows, err := conn.Query(ctx, `
		SELECT t.typname, t.oid, t.typarray
		FROM pg_extension e
		JOIN pg_depend d ON d.refclassid = 'pg_extension'::regclass AND d.refobjid = e.oid
		                AND d.classid = 'pg_type'::regclass AND d.deptype = 'e'
		JOIN pg_type t ON t.oid = d.objid AND t.typnamespace = e.extnamespace
		WHERE e.extname = 'pgton' AND e.extversion = $1 AND e.extnamespace = 'public'::regnamespace
		  AND t.typtype = 'b' AND (t.typname, t.typlen) IN (('tonhash', 32), ('tonaddr', -1), ('tonbytes', -1))`, version)
	if err != nil {
		return fmt.Errorf("load pgton types: %w", err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var name string
		var oid, arrayOID uint32
		if err := rows.Scan(&name, &oid, &arrayOID); err != nil {
			return err
		}
		elem := &pgtype.Type{Name: name, OID: oid, Codec: &pgtype.TextFormatOnlyCodec{Codec: pgtype.TextCodec{}}}
		conn.TypeMap().RegisterType(elem)
		conn.TypeMap().RegisterType(&pgtype.Type{Name: "_" + name, OID: arrayOID, Codec: &pgtype.ArrayCodec{ElementType: elem}})
		count++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count != 3 {
		return fmt.Errorf("expected pgton %s with native tonaddr, tonhash and tonbytes in public", version)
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
