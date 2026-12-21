package crud

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"slices"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

// messageFilterExists builds an EXISTS subquery for the message-level filters
func messageFilterExists(req models.TransactionsRequest, args *[]any) string {
	msg_filters := []string{}
	if v := req.Direction; v != nil {
		*args = append(*args, *v)
		msg_filters = append(msg_filters, fmt.Sprintf("M.direction = $%d", len(*args)))
	}
	if v := req.MessageHash; len(v) > 0 {
		msg_filters = append(msg_filters, fmt.Sprintf("(%s or %s)",
			filterByArray("M.msg_hash", v), filterByArray("M.msg_hash_norm", v)))
	}
	if v := req.Source; v != nil {
		msg_filters = append(msg_filters, fmt.Sprintf("M.source = '%s'", v.FilterString()))
	}
	if v := req.Destination; v != nil {
		msg_filters = append(msg_filters, fmt.Sprintf("M.destination = '%s'", v.FilterString()))
	}
	if v := req.BodyHash; v != nil {
		msg_filters = append(msg_filters, fmt.Sprintf("M.body_hash = '%s'", v.FilterString()))
	}
	if v := req.Opcode; v != nil {
		msg_filters = append(msg_filters, fmt.Sprintf("M.opcode = %d", *v))
	}
	if len(msg_filters) == 0 {
		return ""
	}
	return "exists (select 1 from messages as M where M.tx_hash = T.hash and M.tx_lt = T.lt and M.mc_seqno = T.mc_block_seqno and " +
		strings.Join(msg_filters, " and ") + ")"
}

const visibleTransactions = `select ` + rowdata.TransactionsColumns +
	` from transactions T where T.mc_block_seqno <= ` + rowdata.FinalizedMC

func (fc *fedConns) transactions(conn *pgxpool.Conn, settings models.RequestSettings, query string, args ...any) ([]models.Transaction, error) {
	ctx, cancel := requestContext(settings)
	defer cancel()
	if settings.DebugRequest {
		log.Println("Debug query:", query)
	}
	txs, err := rowdata.ScanTransactions(ctx, conn, query, args...)
	if err != nil || len(txs) == 0 {
		return txs, err
	}

	owners := make(map[txKey]*models.Transaction, len(txs))
	hashes := make([]string, len(txs))
	seqnos := make([]int32, 0, len(txs))
	for i := range txs {
		tx := &txs[i]
		owners[txMergeKey(tx)] = tx
		hashes[i] = string(tx.Hash)
		seqnos = append(seqnos, tx.McSeqno)
	}
	slices.Sort(seqnos)
	seqnos = slices.Compact(seqnos)
	msgSQL := rowdata.TransactionMessages(fc.hotContents(conn)) +
		` WHERE M.tx_hash = ANY($1::tonhash[]) AND M.mc_seqno = ANY($2::int[]) ORDER BY M.created_lt NULLS FIRST, M.msg_hash`
	msgs, err := rowdata.QueryMessages(ctx, conn, msgSQL, hashes, seqnos)
	if err != nil {
		return nil, err
	}
	for i := range msgs {
		m := &msgs[i]
		tx := owners[txKey{m.TxHash, m.TxLt}]
		if tx == nil {
			continue
		}
		if m.Direction == "in" {
			tx.InMsg = m
		} else {
			tx.OutMsgs = append(tx.OutMsgs, m)
		}
	}
	return txs, nil
}

func markTransactionMessages(txs []models.Transaction) {
	msgs := make(messageBatch, 0, len(txs))
	for i := range txs {
		msgs.addTransaction(&txs[i])
	}
	msgs.mark()
}

func queryAdjacentTransactionsImpl(req models.AdjacentTransactionRequest, conn *pgxpool.Conn, settings models.RequestSettings) ([]models.HashType, error) {
	ctx, cancel := requestContext(settings)
	defer cancel()
	query := `SELECT M2.tx_hash FROM messages M1 JOIN messages M2
		ON M1.msg_hash = M2.msg_hash AND M1.direction != M2.direction
		WHERE M1.tx_hash = $1 AND M1.mc_seqno <= ` + rowdata.FinalizedMC + ` AND M2.mc_seqno <= ` + rowdata.FinalizedMC
	args := []any{req.Hash}
	if req.Direction != nil && (*req.Direction == "in" || *req.Direction == "out") {
		args = append(args, *req.Direction)
		query += " AND M1.direction = $2"
	}
	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[models.HashType])
}

func collectAddressesFromTransactions(addr_list map[models.AccountAddress]bool, tx *models.Transaction) {
	addr_list[tx.Account] = true
	if tx.InMsg != nil {
		if v := tx.InMsg.Source; v != nil {
			addr_list[*v] = true
		}
	}
	for idx := range tx.OutMsgs {
		if v := tx.OutMsgs[idx].Destination; v != nil {
			addr_list[*v] = true
		}
	}
}

// txQueryParts holds the shared pieces of a transactions listing query.
type txQueryParts struct {
	filterList []string
	args       []any
	orderBy    string
	orderByNow bool
}

func transactionsQueryParts(req models.TransactionsRequest, sortOrder string) txQueryParts {
	utime_req := req.GetUtimeParams()
	lt_req := req.GetLtParams()

	filter_list := []string{}
	args := []any{}

	orderByNow := false
	if v := utime_req.StartUtime; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("T.now >= %d", *v))
		orderByNow = true
	}
	if v := utime_req.EndUtime; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("T.now <= %d", *v))
		orderByNow = true
	}
	if v := lt_req.StartLt; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("T.lt >= %d", *v))
	}
	if v := lt_req.EndLt; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("T.lt <= %d", *v))
	}

	if v := req.Workchain; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("T.block_workchain = %d", *v))
	}
	if v := req.Shard; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("T.block_shard = %d", *v))
	}
	if v := req.Seqno; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("T.block_seqno = %d", *v))
	}
	if len(req.Hash) > 0 {
		filter_list = append(filter_list, filterByArray("T.hash", req.Hash))
	}
	if v := req.McSeqno; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("T.mc_block_seqno = %d", *v))
	}

	accountFirst := false
	if v := req.Account; len(v) > 0 {
		if len(v) == 1 {
			filter_list = append(filter_list, fmt.Sprintf("T.account = '%s'", v[0].FilterString()))
			accountFirst = true
		} else {
			filter_list = append(filter_list, filterByArray("T.account", v))
		}
	}
	if v := req.Lt; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("T.lt = %d", *v))
	}

	if msg_filter := messageFilterExists(req, &args); len(msg_filter) > 0 {
		filter_list = append(filter_list, msg_filter)
	}

	var orderby_query string
	switch {
	case len(req.Hash) > 0:
		orderby_query = " order by T.hash " + sortOrder
	case accountFirst && orderByNow:
		orderby_query = fmt.Sprintf(" order by account %s, T.now %s, T.lt %s", sortOrder, sortOrder, sortOrder)
	case accountFirst:
		orderby_query = fmt.Sprintf(" order by account %s, T.lt %s", sortOrder, sortOrder)
	case orderByNow:
		orderby_query = fmt.Sprintf(" order by T.now %s, T.lt %s, account %s", sortOrder, sortOrder, sortOrder)
	default:
		orderby_query = fmt.Sprintf(" order by T.lt %s, account %s", sortOrder, sortOrder)
	}

	return txQueryParts{filterList: filter_list, args: args, orderBy: orderby_query, orderByNow: orderByNow}
}

func buildTransactionsOffsetQuery(p txQueryParts, offset, limit int) string {
	filter_query := ``
	if len(p.filterList) > 0 {
		filter_query = ` and ` + strings.Join(p.filterList, " and ")
	}
	limit_query := fmt.Sprintf(" limit %d offset %d", max(1, limit), max(0, offset))
	return visibleTransactions + filter_query + p.orderBy + limit_query
}

// Message filters can return the same transaction more than once.
type txKey struct {
	hash models.HashType
	lt   int64
}

func txMergeKey(t *models.Transaction) txKey {
	return txKey{t.Hash, int64(t.Lt)}
}

// Match PostgreSQL's byte order for tonhash when merging two pages.
func sortTransactionsByHash(txs []models.Transaction, desc bool) error {
	if len(txs) < 2 {
		return nil
	}
	keys := make(map[models.HashType][]byte, len(txs))
	for i := range txs {
		h := txs[i].Hash
		raw, err := models.ParseHashBytes(string(h))
		if err != nil {
			return err
		}
		keys[h] = raw
	}
	sort.Slice(txs, func(i, j int) bool {
		if desc {
			i, j = j, i
		}
		return bytes.Compare(keys[txs[i].Hash], keys[txs[j].Hash]) < 0
	})
	return nil
}

// txOrderKey returns the row's non-null router sort key.
func txOrderKey(orderByNow bool) func(*models.Transaction) *uint64 {
	if orderByNow {
		return func(t *models.Transaction) *uint64 {
			v := uint64(t.Now)
			return &v
		}
	}
	return func(t *models.Transaction) *uint64 {
		v := uint64(t.Lt)
		return &v
	}
}

// queryTransactionsRouted returns one router-served page plus the side it came from.
func queryTransactionsRouted(
	fc *fedConns,
	req models.TransactionsRequest,
	parts txQueryParts,
	sortOrder string,
	offset, limit int,
	fetch func(query string, conn *pgxpool.Conn) ([]models.Transaction, error),
) ([]models.Transaction, bool, error) {
	query := buildTransactionsOffsetQuery(parts, offset, limit)

	// Standalone (single pool): read cold directly, one query, no classification.
	dec := routeCold
	var floor uint64
	if fc.federated {
		w := routeWindow{
			startLt:    req.StartLt,
			endLt:      req.EndLt,
			startUtime: (*uint64)(req.StartUtime),
			endUtime:   (*uint64)(req.EndUtime),
			orderByNow: parts.orderByNow,
			sortDesc:   sortOrder == "desc",
		}
		dec = classifyRoute(w, fc.split, fc.utimeMargin)

		// Verify against the same floor classifyRoute used.
		floor = fc.split.Lt
		if parts.orderByNow {
			floor = fc.split.Utime + fc.utimeMargin
		}
	}

	return routedPage(fc, dec,
		func(conn *pgxpool.Conn) ([]models.Transaction, error) { return fetch(query, conn) },
		txOrderKey(parts.orderByNow), limit, floor)
}

func (db *DbClient) transactionBook(txs []models.Transaction, settings models.RequestSettings) (models.AddressBook, error) {
	if settings.NoAddressBook {
		return models.AddressBook{}, nil
	}
	addresses := make(map[models.AccountAddress]bool)
	for i := range txs {
		collectAddressesFromTransactions(addresses, &txs[i])
	}
	list := make([]models.AccountAddress, 0, len(addresses))
	for addr := range addresses {
		list = append(list, addr)
	}
	return db.QueryAddressBookByAddresses(list, settings)
}

func (db *DbClient) QueryTransactions(
	req models.TransactionsRequest,
	settings models.RequestSettings,
) ([]models.Transaction, models.AddressBook, error) {
	lim_req := req.GetLimitParams()
	sortOrder := "desc"
	if v := lim_req.Sort; v != nil {
		var serr error
		sortOrder, serr = getSortOrder(*v)
		if serr != nil {
			return nil, nil, serr
		}
	}
	limit := int32(settings.DefaultLimit)
	if lim_req.Limit != nil {
		limit = max(1, *lim_req.Limit)
		if limit > int32(settings.MaxLimit) {
			return nil, nil, models.IndexError{Code: 422, Message: fmt.Sprintf("limit is not allowed: %d > %d", limit, settings.MaxLimit)}
		}
	}

	fc, release, err := db.historySnapshot(settings)
	if err != nil {
		return nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()

	offset := 0
	if lim_req.Offset != nil {
		offset = int(max(0, *lim_req.Offset))
	}
	parts := transactionsQueryParts(req, sortOrder)
	fetch := func(query string, conn *pgxpool.Conn) ([]models.Transaction, error) {
		return fc.transactions(conn, settings, query, parts.args...)
	}

	var txs []models.Transaction
	switch {
	case req.McSeqno != nil:
		conn, cerr := fc.connForSeqno(uint64(*req.McSeqno))
		if cerr != nil {
			return nil, nil, models.IndexError{Code: 500, Message: cerr.Error()}
		}
		exists, eerr := queryBlockExists(*req.McSeqno, conn, settings)
		if eerr != nil {
			return nil, nil, eerr
		}
		if !exists {
			return nil, nil, models.IndexError{Code: 404, Message: fmt.Sprintf("masterchain block %d not found", *req.McSeqno)}
		}
		txs, err = fetch(buildTransactionsOffsetQuery(parts, offset, int(limit)), conn)
	case fc.federated && len(req.Hash) > 0:
		query := buildTransactionsOffsetQuery(parts, 0, len(req.Hash))
		txs, err = hotThenCold(fc, len(req.Hash),
			func(conn *pgxpool.Conn) ([]models.Transaction, error) { return fetch(query, conn) },
			txMergeKey, nil)
		if err == nil {
			err = sortTransactionsByHash(txs, sortOrder == "desc")
			txs = slicePage(txs, offset, int(limit))
		}
	case fc.federated && len(req.MessageHash) > 0 && offset+int(limit) <= idMergeMaxRows:
		w := routeWindow{
			startLt: req.StartLt, endLt: req.EndLt,
			startUtime: (*uint64)(req.StartUtime), endUtime: (*uint64)(req.EndUtime),
			orderByNow: parts.orderByNow, sortDesc: sortOrder == "desc",
		}
		if dec, ok := idSingleLeg(w, fc.split, fc.utimeMargin); ok {
			query := buildTransactionsOffsetQuery(parts, offset, int(limit))
			txs, _, err = routedPage(fc, dec,
				func(conn *pgxpool.Conn) ([]models.Transaction, error) { return fetch(query, conn) },
				txOrderKey(parts.orderByNow), int(limit), 0)
		} else {
			query := buildTransactionsOffsetQuery(parts, 0, offset+int(limit))
			txs, err = hotThenCold(fc, -1,
				func(conn *pgxpool.Conn) ([]models.Transaction, error) { return fetch(query, conn) },
				txMergeKey, &w.sortDesc)
			txs = slicePage(txs, offset, int(limit))
		}
	default:
		txs, _, err = queryTransactionsRouted(fc, req, parts, sortOrder, offset, int(limit), fetch)
	}
	release()
	if err != nil {
		return nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	markTransactionMessages(txs)
	book, err := db.transactionBook(txs, settings)
	return txs, book, err
}

func (db *DbClient) QueryAdjacentTransactions(
	req models.AdjacentTransactionRequest,
	settings models.RequestSettings,
) ([]models.Transaction, models.AddressBook, error) {
	fc, release, err := db.historySnapshot(settings)
	if err != nil {
		return nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()

	txs, err := hotThenCold(fc, -1,
		func(conn *pgxpool.Conn) ([]models.Transaction, error) {
			hashes, err := queryAdjacentTransactionsImpl(req, conn, settings)
			if err != nil || len(hashes) == 0 {
				return nil, err
			}
			query := visibleTransactions + " and " + filterByArray("T.hash", hashes)
			return fc.transactions(conn, settings, query)
		}, txMergeKey, nil)
	release()
	if err != nil {
		return nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	if len(txs) == 0 {
		return nil, nil, models.IndexError{Code: 404, Message: "adjacent transactions not found"}
	}
	sort.Slice(txs, func(i, j int) bool { return txs[i].Lt < txs[j].Lt })
	markTransactionMessages(txs)
	book, err := db.transactionBook(txs, settings)
	return txs, book, err
}

func (db *DbClient) QueryTransactionsExternalHashes(ctx context.Context, txIDs []models.HashType,
	settings models.RequestSettings) ([]models.HashType, error) {

	if len(txIDs) == 0 {
		return nil, nil
	}

	fc, release, err := db.acquireFedForRequest(settings)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()

	stringTxIDs := make([]string, len(txIDs))
	for i, hash := range txIDs {
		stringTxIDs[i] = string(hash)
	}

	query := `
	        SELECT DISTINCT tr.external_hash
	        FROM traces tr
	        INNER JOIN transactions tx ON tr.trace_id = tx.trace_id
	        WHERE tx.hash = ANY($1::tonhash[])
	        AND tr.external_hash IS NOT NULL
			AND tx.mc_block_seqno <= ` + rowdata.FinalizedMC + ` AND tr.mc_seqno_end <= ` + rowdata.FinalizedMC

	// point lookup by tx id: a tx may be hot or cold-only, consult both and dedupe
	fetch := func(conn *pgxpool.Conn) ([]models.HashType, error) {
		qctx, cancel := context.WithTimeout(context.Background(), settings.Timeout)
		defer cancel()
		rows, err := conn.Query(qctx, query, stringTxIDs)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		defer rows.Close()
		var out []models.HashType
		for rows.Next() {
			var hash string
			if err := rows.Scan(&hash); err != nil {
				return nil, models.IndexError{Code: 500, Message: err.Error()}
			}
			out = append(out, models.HashType(hash))
		}
		if err := rows.Err(); err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		return out, nil
	}
	return hotThenCold(fc, -1, fetch,
		func(h *models.HashType) models.HashType { return *h },
		nil)
}
