package crud

import (
	"fmt"
	"log"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

const tracesColumns = `E.trace_id, E.external_hash, E.mc_seqno_start, E.mc_seqno_end,
			   E.start_lt, E.start_utime, E.end_lt, E.end_utime,
			   E.msg_count, E.tx_count`

// tracesBaseFilters builds the request filters shared by trace queries.
// Split bounds and limits are added by each query shape.
func tracesBaseFilters(req models.TracesRequest) []string {
	utime_req := req.GetUtimeParams()
	lt_req := req.GetLtParams()
	filter_list := []string{"E.mc_seqno_end <= " + rowdata.FinalizedMC}

	if v := utime_req.StartUtime; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("E.end_utime >= %d", *v))
	}
	if v := utime_req.EndUtime; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("E.end_utime <= %d", *v))
	}

	if v := lt_req.StartLt; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("E.end_lt >= %d", *v))
	}
	if v := lt_req.EndLt; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("E.end_lt <= %d", *v))
	}

	// account → EXISTS over transactions
	if v := req.AccountAddress; v != nil && v.IsAddressStd() {
		filter_list = append(filter_list,
			fmt.Sprintf(`EXISTS (
				SELECT 1
				FROM transactions AS T
				WHERE T.trace_id = E.trace_id AND T.mc_block_seqno BETWEEN E.mc_seqno_start AND E.mc_seqno_end
				  AND T.account = '%s'
			)`, v.FilterString()))
	}

	// transaction hashes → EXISTS over transactions
	if v := req.TransactionHash; v != nil {
		if cond := filterByArray("T.hash", v); len(cond) > 0 {
			filter_list = append(filter_list,
				fmt.Sprintf(`EXISTS (
					SELECT 1
					FROM transactions AS T
					WHERE T.trace_id = E.trace_id AND T.mc_block_seqno BETWEEN E.mc_seqno_start AND E.mc_seqno_end
					  AND %s
				)`, cond))
		}
	}

	// message hashes → EXISTS over messages (either raw or normalized)
	if v := req.MessageHash; len(v) > 0 {
		cond := fmt.Sprintf("(%s OR %s)",
			filterByArray("M.msg_hash", v),
			filterByArray("M.msg_hash_norm", v),
		)
		filter_list = append(filter_list,
			fmt.Sprintf(`EXISTS (
				SELECT 1
				FROM messages AS M
				WHERE M.trace_id = E.trace_id AND M.mc_seqno BETWEEN E.mc_seqno_start AND E.mc_seqno_end
				  AND %s
			)`, cond))
	}

	// Trace filters

	if v := req.TraceId; v != nil {
		if cond := filterByArray("E.trace_id", v); len(cond) > 0 {
			filter_list = append(filter_list, cond)
		}
	}
	if v := req.McSeqno; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("E.mc_seqno_end = %d", *v))
	}
	return filter_list
}

// buildTracesOffsetQuery builds one page without hot/cold seam bounds.
func buildTracesOffsetQuery(req models.TracesRequest, sortOrder string, offset, limit int,
	orderByNow bool) string {

	filter_query := ` where ` + strings.Join(tracesBaseFilters(req), " and ")
	orderby_query := fmt.Sprintf(" order by E.end_lt %s, E.trace_id %s", sortOrder, sortOrder)
	if orderByNow {
		orderby_query = fmt.Sprintf(" order by E.end_utime %s, E.trace_id %s", sortOrder, sortOrder)
	}
	limit_query := fmt.Sprintf(" limit %d offset %d", max(1, limit), max(0, offset))
	return `select ` + tracesColumns + ` from traces as E` + filter_query + orderby_query + limit_query
}

func queryTraces(query string, conn *pgxpool.Conn, settings models.RequestSettings) ([]models.Trace, error) {
	traces := []models.Trace{}
	ctx, cancel := requestContext(settings)
	defer cancel()
	rows, err := conn.Query(ctx, query)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer rows.Close()
	for rows.Next() {
		trace, err := parse.ScanTrace(rows)
		if err != nil {
			return nil, err
		}
		trace.Transactions = make(map[models.HashType]*models.Transaction)
		traces = append(traces, *trace)
	}
	return traces, rows.Err()
}

// Traces prefer the lt axis; utime is used only when no lt bound is present.
func tracesOrderByNow(req models.TracesRequest) bool {
	return (req.StartUtime != nil || req.EndUtime != nil) && req.StartLt == nil && req.EndLt == nil
}

// traceOrderKey returns nil for incomplete traces, forcing cold fallback during
// hot-page verification.
func traceOrderKey(orderByNow bool) func(*models.Trace) *uint64 {
	if orderByNow {
		return func(t *models.Trace) *uint64 {
			if t.EndUtime == nil {
				return nil
			}
			v := uint64(*t.EndUtime)
			return &v
		}
	}
	return func(t *models.Trace) *uint64 { return t.EndLt }
}

func tracesHasIdFilter(req models.TracesRequest) bool {
	return len(req.TraceId) > 0 || len(req.TransactionHash) > 0 || len(req.MessageHash) > 0
}

func traceMergeKey(t *models.Trace, byTime bool) (tracePageKey, error) {
	id, err := models.ParseHashBytes(string(*t.TraceId))
	if err != nil {
		return tracePageKey{}, err
	}
	key := tracePageKey{traceRowID: traceRowID{traceID: string(id), height: t.McSeqnoEnd}}
	if end := traceOrderKey(byTime)(t); end != nil {
		key.traceEnd = *end
	}
	return key, nil
}

func (db *DbClient) QueryTraces(
	req models.TracesRequest,
	settings models.RequestSettings,
) ([]models.Trace, models.AddressBook, models.Metadata, error) {
	lim_req := req.GetLimitParams()

	sortOrder := "desc"
	if v := lim_req.Sort; v != nil {
		var err error
		sortOrder, err = getSortOrder(*v)
		if err != nil {
			return nil, nil, nil, err
		}
	}

	limit := int32(settings.DefaultLimit)
	if lim_req.Limit != nil {
		limit = max(1, *lim_req.Limit)
		if limit > int32(settings.MaxLimit) {
			return nil, nil, nil, models.IndexError{Code: 422, Message: fmt.Sprintf("limit is not allowed: %d > %d", limit, settings.MaxLimit)}
		}
	}

	fc, release, err := db.historySnapshot(settings)
	if err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()
	page := tracePageRequest{
		seqno: req.McSeqno, limit: int(limit), byID: tracesHasIdFilter(req),
		window: routeWindow{
			startLt: req.StartLt, endLt: req.EndLt,
			startUtime: (*uint64)(req.StartUtime), endUtime: (*uint64)(req.EndUtime),
			orderByNow: tracesOrderByNow(req), sortDesc: sortOrder == "desc",
		},
	}
	if lim_req.Offset != nil {
		page.offset = int(max(0, *lim_req.Offset))
	}
	fetch := func(conn *pgxpool.Conn, offset, limit int) ([]models.Trace, error) {
		query := buildTracesOffsetQuery(req, sortOrder, offset, limit, page.window.orderByNow)
		if settings.DebugRequest {
			log.Println("Debug query:", query)
		}
		return queryTraces(query, conn, settings)
	}

	var traces []models.Trace
	var addresses map[models.AccountAddress]bool
	for {
		rows, err := readTracePage(fc, page, settings, fetch, traceMergeKey, traceOrderKey(page.window.orderByNow))
		if err != nil {
			return nil, nil, nil, err
		}
		traces = make([]models.Trace, len(rows))
		sources := pageSources{}
		for i, row := range rows {
			traces[i] = *row.value
			sources[row.conn] = append(sources[row.conn], i)
		}
		addresses = make(map[models.AccountAddress]bool)
		retry := false
		for conn, idxs := range sources {
			missing, err := fc.enrichTraces(conn, traces, idxs, req, settings, addresses)
			if err != nil {
				return nil, nil, nil, err
			}
			if missing && conn == fc.hotConn {
				retry = true
				break
			}
		}
		if !retry {
			break
		}
		// Rotation removed part of a trace. Re-read the entire page at the archive frontier.
		page.archiveOnly = true
	}
	release()

	var msgs messageBatch
	for i := range traces {
		trace := &traces[i]
		for _, tx := range trace.Transactions {
			msgs.addTransaction(tx)
		}
		if len(trace.TransactionsOrder) > 0 {
			root, err := parse.AssembleTraceTxsFromMap(&trace.TransactionsOrder, &trace.Transactions)
			trace.Trace = root
			if err != nil && trace.Warning == "" {
				trace.Warning = err.Error()
			}
		}
	}
	msgs.mark()
	book, metadata, err := db.enrichHistoryPage(addresses, settings)
	return traces, book, metadata, err
}

func (fc *fedConns) enrichTraces(conn *pgxpool.Conn, traces []models.Trace, idxs []int, req models.TracesRequest,
	settings models.RequestSettings, addresses map[models.AccountAddress]bool) (bool, error) {
	byID := make(map[models.HashType][]*models.Trace, len(idxs))
	ids := make([]models.HashType, 0, len(idxs))
	for _, i := range idxs {
		trace := &traces[i]
		if settings.MaxTraceTransactions > 0 && trace.TraceMeta.Transactions > int64(settings.MaxTraceTransactions) {
			trace.IsIncomplete = true
			trace.Warning = "trace is too large"
			continue
		}
		id := *trace.TraceId
		byID[id] = append(byID[id], trace)
		ids = append(ids, id)
		if req.IncludeActions {
			trace.Actions = &[]*models.Action{}
		}
	}
	if len(ids) == 0 {
		return false, nil
	}

	query := visibleTransactions + " and " + filterByArray("T.trace_id", ids) + " order by T.trace_id, T.lt, T.account"
	txs, err := fc.transactions(conn, settings, query)
	if err != nil {
		return false, err
	}
	for i := range txs {
		tx := &txs[i]
		for _, trace := range byID[*tx.TraceId] {
			if tx.McSeqno < trace.McSeqnoStart || tx.McSeqno > trace.McSeqnoEnd {
				continue
			}
			trace.TransactionsOrder = append(trace.TransactionsOrder, tx.Hash)
			trace.Transactions[tx.Hash] = tx
			collectAddressesFromTransactions(addresses, tx)
		}
	}
	for _, i := range idxs {
		trace := &traces[i]
		if !trace.IsIncomplete && int64(len(trace.Transactions)) < trace.TraceMeta.Transactions {
			if conn == fc.hotConn {
				return true, nil
			}
			trace.IsIncomplete = true
			trace.Warning = "some transactions are outside the available history"
		}
	}
	if req.IncludeActions {
		query := "select " + actionColumns + " from actions A where A.trace_mc_seqno_end <= " + rowdata.FinalizedMC +
			" and " + filterByArray("A.trace_id", ids) + `
			and A.type = ANY($1) and not (A.ancestor_type && $1::varchar[])
			order by A.trace_id, A.start_lt, A.end_lt, A.action_id`
		raw, err := queryRawActionsImpl(query, conn, settings, req.SupportedActionTypes)
		if err != nil {
			return false, err
		}
		for i := range raw {
			if raw[i].unreadable {
				continue
			}
			a := raw[i].RawAction
			for _, trace := range byID[*a.TraceId] {
				if trace.McSeqnoEnd != a.TraceMcSeqnoEnd {
					continue
				}
				parse.CollectAddressesFromAction(&addresses, a)
				action, err := parse.ParseRawAction(a)
				if err != nil {
					return false, err
				}
				*trace.Actions = append(*trace.Actions, action)
			}
		}
	}
	return false, nil
}
