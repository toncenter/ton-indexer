package crud

import (
	"context"
	"fmt"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
	"log"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/detect"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
)

func buildAccountStatesQuery(account_req models.AccountRequest, settings models.RequestSettings) (string, error) {
	clmn_query_default := `A.account, A.hash, A.balance, A.balance_extra_currencies, A.account_status, A.frozen_hash, A.last_trans_hash, A.last_trans_lt, A.data_hash, A.code_hash, `
	clmn_query := clmn_query_default + `A.data_boc, A.code_boc, C.methods`
	from_query := `latest_account_states as A left join contract_methods as C on A.code_hash = C.code_hash`
	filter_list := []string{}
	filter_query := ``
	orderby_query := ``

	// build query
	if v := account_req.AccountAddress; v != nil {
		f_str := ``
		f_str = filterByArray("A.account", v)
		if len(f_str) > 0 {
			filter_list = append(filter_list, f_str)
		}
	}
	if v := account_req.CodeHash; v != nil {
		f_str := ``
		f_str = filterByArray("A.code_hash", v)
		if len(f_str) > 0 {
			filter_list = append(filter_list, f_str)
		}
	}
	if v := account_req.IncludeBOC; v != nil && !*v {
		clmn_query = clmn_query_default + `NULL, NULL, C.methods`
	}

	if len(filter_list) > 0 {
		filter_query = ` where ` + strings.Join(filter_list, " and ")
	}
	query := `select ` + clmn_query
	query += ` from ` + from_query
	query += filter_query
	query += orderby_query
	query += ` limit 1000`
	// log.Println(query)
	return query, nil
}

func queryAccountStatesImpl(query string, conn *pgxpool.Conn, settings models.RequestSettings) ([]models.AccountState, error) {
	ctx, cancel := context.WithTimeout(context.Background(), settings.Timeout)
	defer cancel()
	return queryAccountStatesContext(ctx, conn, query)
}

func queryAccountStatesContext(ctx context.Context, conn SQLQueryer, query string, args ...any) ([]models.AccountState, error) {
	return rowdata.QueryAccountStates(ctx, conn, query, args...)
}

func queryAccountStateFullImpl(query string, conn *pgxpool.Conn, settings models.RequestSettings) ([]models.AccountStateFull, error) {
	acsts := []models.AccountStateFull{}
	{
		ctx, cancel_ctx := context.WithTimeout(context.Background(), settings.Timeout)
		defer cancel_ctx()
		rows, err := conn.Query(ctx, query)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		// select {
		// case <-ctx.Done():
		// 	return nil, fmt.Errorf("query timeout %v", settings.Timeout)
		// default:
		// }
		defer rows.Close()

		for rows.Next() {
			if acst, err := parse.ScanAccountStateFull(rows); err == nil {
				acsts = append(acsts, *acst)
			} else {
				return nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
		if rows.Err() != nil {
			return nil, models.IndexError{Code: 500, Message: rows.Err().Error()}
		}
		if err := detect.MarkAccountStates(acsts); err != nil {
			methodIds := make([]string, len(acsts))
			for i, t := range acsts {
				if t.ContractMethods != nil {
					methodIds[i] = strings.Join(strings.Fields(fmt.Sprint(*t.ContractMethods)), ",")
				} else {
					methodIds[i] = "nil"
				}
			}
			log.Printf("Error marking account states with method ids %v: %v", methodIds, err)
		}
	}
	return acsts, nil
}

func queryTopAccountBalancesImpl(query string, conn *pgxpool.Conn, settings models.RequestSettings) ([]models.AccountBalance, error) {
	acsts := []models.AccountBalance{}
	{
		ctx, cancel_ctx := context.WithTimeout(context.Background(), settings.Timeout)
		defer cancel_ctx()
		rows, err := conn.Query(ctx, query)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		defer rows.Close()

		for rows.Next() {
			if acst, err := parse.ScanAccountBalance(rows); err == nil {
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

func (db *DbClient) QueryAccountStates(
	account_req models.AccountRequest,
	settings models.RequestSettings,
) ([]models.AccountStateFull, models.AddressBook, models.Metadata, error) {
	if db.Kvrocks != nil {
		ctx, cancel_ctx := context.WithTimeout(context.Background(), settings.Timeout)
		defer cancel_ctx()
		res, err := db.Kvrocks.QueryAccountStates(ctx, account_req, settings)
		if err != nil {
			return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		addr_list := []models.AccountAddress{}
		for _, t := range res {
			if t.AccountAddress != nil {
				addr_list = append(addr_list, *t.AccountAddress)
			}
		}
		book, metadata, err := db.queryKvrocksEnrichment(addr_list, settings)
		if err != nil {
			return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		return res, book, metadata, nil
	}

	query, err := buildAccountStatesQuery(account_req, settings)
	if settings.DebugRequest {
		log.Println("Debug query:", query)
	}
	if err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}

	// read data
	conn, releaseConn, err := acquireConnForRequest(db.Pool, settings)
	if err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer releaseConn()

	res, err := queryAccountStateFullImpl(query, conn, settings)
	if err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}

	book := models.AddressBook{}
	metadata := models.Metadata{}
	addr_list := []models.AccountAddress{}
	for _, t := range res {
		if t.AccountAddress != nil {
			addr_list = append(addr_list, *t.AccountAddress)
		}
	}
	if len(addr_list) > 0 {
		if !settings.NoAddressBook {
			book, err = QueryAddressBookImpl(addr_list, conn, settings)
			if err != nil {
				return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
		if !settings.NoMetadata {
			metadata, err = QueryMetadataImpl(addr_list, conn, settings)
			if err != nil {
				return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
	}

	return res, book, metadata, nil
}

func (db *DbClient) QueryWalletStates(
	account_req models.AccountRequest,
	settings models.RequestSettings,
) ([]models.WalletState, models.AddressBook, models.Metadata, error) {
	// include_boc controls the accountStates response. Wallet parsing always
	// needs the data BOC, even though WalletState never returns the BOC itself.
	account_req.IncludeBOC = new(true)
	states, book, metadata, err := db.QueryAccountStates(account_req, settings)
	if err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	res := []models.WalletState{}
	for _, state := range states {
		loc, err := parse.ParseWalletState(state)
		if err != nil {
			return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		res = append(res, *loc)
	}
	return res, book, metadata, nil
}

// Publications are retained on hot even after the corresponding messages
// have aged out. Standalone installations use the same table in the main pool.
func (db *DbClient) FillPQKeysPublished(wallets []models.WalletState, settings models.RequestSettings) error {
	if len(wallets) == 0 {
		return nil
	}
	pool := db.HotPool
	if pool == nil {
		pool = db.Pool
	}
	ctx, cancel := requestContext(settings)
	defer cancel()
	addresses := make([]string, len(wallets))
	for i := range wallets {
		addresses[i] = string(wallets[i].AccountAddress)
		wallets[i].PQKeysPublished = false
	}
	// Return only matching positions. EXISTS stops at the first publication
	// even if a wallet has published many times.
	rows, err := pool.Query(ctx, `SELECT a.pos - 1 FROM unnest($1::tonaddr[]) WITH ORDINALITY AS a(wallet, pos)
		WHERE EXISTS (SELECT 1 FROM pq_key_publications p WHERE p.wallet = a.wallet)`, addresses)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var i int
		if err := rows.Scan(&i); err != nil {
			return err
		}
		wallets[i].PQKeysPublished = true
	}
	return rows.Err()
}

func (db *DbClient) QueryTopAccountBalances(req models.TopAccountsByBalanceRequest, settings models.RequestSettings) ([]models.AccountBalance, error) {
	if db.Kvrocks != nil {
		ctx, cancel_ctx := context.WithTimeout(context.Background(), settings.Timeout)
		defer cancel_ctx()
		res, err := db.Kvrocks.QueryTopAccountBalances(ctx, req, settings)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		return res, nil
	}

	lim_req := req.GetLimitParams()
	limit_query, err := limitQuery(lim_req, settings)
	if err != nil {
		return nil, err
	}
	query := `select account, balance from latest_account_states order by balance desc` + limit_query

	// read data
	conn, releaseConn, err := acquireConnForRequest(db.Pool, settings)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer releaseConn()

	res, err := queryTopAccountBalancesImpl(query, conn, settings)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	return res, nil
}
