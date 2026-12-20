package crud

import (
	"context"
	"log"
	"strings"

	"github.com/toncenter/ton-indexer/ton-index-go/index/detect"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

func buildAccountStatesQuery(req models.AccountRequest, walletOnly bool) string {
	bocs := "NULL, NULL"
	from := `latest_account_states A LEFT JOIN contract_methods C ON A.code_hash = C.code_hash`
	if walletOnly {
		bocs = "A.data_boc, NULL"
	} else if req.IncludeBOC == nil || *req.IncludeBOC {
		bocs = "A.data_boc, B.code_boc"
		from += ` LEFT JOIN account_codes B ON A.code_hash = B.code_hash`
	}
	query := `SELECT A.account, A.hash, A.balance, A.balance_extra_currencies, A.account_status,
		A.frozen_hash, A.last_trans_hash, A.last_trans_lt, A.data_hash, A.code_hash, ` +
		bocs + `, C.methods FROM ` + from
	var filters []string
	if f := filterByArray("A.account", req.AccountAddress); f != "" {
		filters = append(filters, f)
	}
	if f := filterByArray("A.code_hash", req.CodeHash); f != "" {
		filters = append(filters, f)
	}
	if len(filters) > 0 {
		query += " WHERE " + strings.Join(filters, " AND ")
	}
	if len(req.AccountAddress) > 1 {
		query += " ORDER BY A.account"
	}
	return query + " LIMIT 1000"
}

func queryAccountStateFullImpl(query string, conn SQLQueryer, settings models.RequestSettings) ([]models.AccountStateFull, error) {
	ctx, cancel := requestContext(settings)
	defer cancel()
	rows, err := conn.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := []models.AccountStateFull{}
	for rows.Next() {
		state, err := parse.ScanAccountStateFull(rows)
		if err != nil {
			return nil, err
		}
		states = append(states, *state)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return states, detect.MarkAccountStates(states)
}

func queryTopAccountBalancesImpl(query string, conn SQLQueryer, settings models.RequestSettings) ([]models.AccountBalance, error) {
	ctx, cancel := requestContext(settings)
	defer cancel()
	rows, err := conn.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	balances := []models.AccountBalance{}
	for rows.Next() {
		balance, err := parse.ScanAccountBalance(rows)
		if err != nil {
			return nil, err
		}
		balances = append(balances, *balance)
	}
	return balances, rows.Err()
}

func (db *DbClient) QueryAccountStates(req models.AccountRequest, settings models.RequestSettings) ([]models.AccountStateFull, models.AddressBook, models.Metadata, error) {
	return db.queryAccountStates(req, settings, false)
}

func (db *DbClient) queryAccountStates(
	account_req models.AccountRequest,
	settings models.RequestSettings,
	walletOnly bool,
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

	query := buildAccountStatesQuery(account_req, walletOnly)
	if settings.DebugRequest {
		log.Println("Debug query:", query)
	}
	conn, releaseConn, err := db.stateSnapshot(settings)
	if err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer releaseConn()

	res, err := queryAccountStateFullImpl(query, conn, settings)
	if err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}

	addr_list := []models.AccountAddress{}
	for _, t := range res {
		if t.AccountAddress != nil {
			addr_list = append(addr_list, *t.AccountAddress)
		}
	}
	book, metadata, err := enrichState(conn, uniqueAccountAddresses(addr_list), settings)
	return res, book, metadata, err
}

func (db *DbClient) QueryWalletStates(
	account_req models.AccountRequest,
	settings models.RequestSettings,
) ([]models.WalletState, models.AddressBook, models.Metadata, error) {
	// include_boc controls the accountStates response. Wallet parsing always
	// needs the data BOC, even though WalletState never returns the BOC itself.
	account_req.IncludeBOC = new(true)
	states, book, metadata, err := db.queryAccountStates(account_req, settings, true)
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
		WHERE EXISTS (SELECT 1 FROM pq_key_publications p WHERE p.wallet = a.wallet AND p.mc_seqno <= `+rowdata.FinalizedMC+`)`, addresses)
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
	query := `select account, balance from latest_account_states order by balance desc, account` + limit_query

	// read data
	conn, releaseConn, err := db.stateSnapshot(settings)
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
