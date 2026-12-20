package crud

import (
	"fmt"
	"strings"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"

	"github.com/jackc/pgx/v5/pgxpool"
)

func (db *DbClient) QueryActionsV2(
	req models.ActionRequest,
	settings models.RequestSettings,
) ([]models.Action, models.AddressBook, models.Metadata, *string, error) {
	if req.InitiatedByAccount != nil && (req.AccountAddress == nil || len(*req.AccountAddress) == 0) {
		return nil, nil, nil, nil, models.IndexError{Code: 422, Message: "account is required when initiated_by_account is set"}
	}
	if len(req.SupportedActionTypes) == 0 {
		req.SupportedActionTypes = []string{"latest"}
	}
	req.SupportedActionTypes = models.ExpandActionTypeShortcuts(req.SupportedActionTypes)

	lim_req := req.GetLimitParams()
	sortOrder := "desc"
	if v := lim_req.Sort; v != nil {
		var serr error
		sortOrder, serr = getSortOrder(*v)
		if serr != nil {
			return nil, nil, nil, nil, serr
		}
	}
	offset := 0
	if lim_req.Offset != nil {
		offset = int(max(0, *lim_req.Offset))
	}
	limit := int32(settings.DefaultLimit)
	if lim_req.Limit != nil {
		limit = max(1, *lim_req.Limit)
		if limit > int32(settings.MaxLimit) {
			return nil, nil, nil, nil, models.IndexError{Code: 422, Message: fmt.Sprintf("limit is not allowed: %d > %d", limit, settings.MaxLimit)}
		}
	}

	parts := actionsQueryPartsV2(req, sortOrder)
	w := routeWindow{
		startLt:    req.StartLt,
		endLt:      req.EndLt,
		startUtime: (*uint64)(req.StartUtime),
		endUtime:   (*uint64)(req.EndUtime),
		orderByNow: parts.orderKey == "utime",
		sortDesc:   sortOrder == "desc",
	}
	if req.Cursor != nil {
		cur, cerr := decodeActionsCursor(*req.Cursor)
		if cerr != nil {
			return nil, nil, nil, nil, cerr
		}
		if offset > 0 {
			return nil, nil, nil, nil, models.IndexError{Code: 422, Message: "cursor and offset can not be used together"}
		}
		if cur.Utime != w.orderByNow || cur.Desc != w.sortDesc {
			return nil, nil, nil, nil, models.IndexError{Code: 422, Message: "cursor does not match the sort order or the time filter of the request"}
		}
		parts.applyCursor(cur)
		cur.narrowWindow(&w)
	}

	fc, release, err := db.historySnapshot(settings)
	if err != nil {
		return nil, nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()

	page := tracePageRequest{window: w, seqno: req.McSeqno, offset: offset, limit: int(limit), byID: actionsHasIdFilter(req)}
	fetch := func(conn *pgxpool.Conn, offset, limit int) ([]actionRow, error) {
		query := buildActionsOffsetQueryV2(parts, offset, limit)
		return queryRawActionsImpl(query, conn, settings, parts.args...)
	}

	var rows []tracePageRow[actionRow]
	var actions []models.Action
	var addresses map[models.AccountAddress]bool
	var msgs messageBatch
	for {
		rows, err = readTracePage(fc, page, settings, fetch, actionMergeKey, actionOrderKey(w.orderByNow))
		if err != nil {
			return nil, nil, nil, nil, err
		}
		actions = make([]models.Action, 0, len(rows))
		sources := pageSources{}
		addresses = make(map[models.AccountAddress]bool)
		for _, row := range rows {
			if row.value.unreadable {
				continue
			}
			raw := row.value.RawAction
			parse.CollectAddressesFromAction(&addresses, raw)
			action, err := parse.ParseRawAction(raw)
			if err != nil {
				return nil, nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
			}
			sources[row.conn] = append(sources[row.conn], len(actions))
			actions = append(actions, *action)
		}
		msgs = nil
		retry := false
		for conn, idxs := range sources {
			if req.IncludeAccounts != nil && *req.IncludeAccounts {
				if err := queryActionsAccountsImpl(actions, idxs, conn, settings); err != nil {
					return nil, nil, nil, nil, err
				}
			}
			if req.IncludeTransactions != nil && *req.IncludeTransactions {
				missing, err := attachActionTransactions(fc, conn, actions, idxs, settings, &msgs)
				if err != nil {
					return nil, nil, nil, nil, err
				}
				if missing && conn == fc.hotConn {
					retry = true
					break
				}
			}
		}
		if !retry {
			break
		}
		page.archiveOnly = true
	}
	release()

	var nextCursor *string
	// Advance over every SQL row, including a page with no decodable payloads.
	if n := len(rows); n == int(limit) && n > 0 {
		cur, cerr := actionsCursorAfter(rows[n-1].value.RawAction, w.orderByNow, w.sortDesc)
		var token string
		if cerr == nil {
			token, cerr = cur.encode()
		}
		if cerr != nil {
			return nil, nil, nil, nil, models.IndexError{Code: 500, Message: cerr.Error()}
		}
		nextCursor = &token
	}

	msgs.mark()
	book, metadata, err := db.enrichHistoryPage(addresses, settings)
	return actions, book, metadata, nextCursor, err
}

func actionsHasIdFilter(req models.ActionRequest) bool {
	return len(req.ActionId) > 0 || len(req.TraceId) > 0 ||
		len(req.TransactionHash) > 0 || len(req.MessageHash) > 0
}

type actionKey struct {
	traceId  models.HashType
	actionId models.HashType
	seqnoEnd int32
}

func actionMergeKey(a *actionRow, byTime bool) (tracePageKey, error) {
	cursor, err := actionsCursorAfter(a.RawAction, byTime, false)
	if err != nil {
		return tracePageKey{}, err
	}
	return tracePageKey{
		traceRowID: traceRowID{traceID: string(cursor.TraceId[:]), actionID: string(cursor.ActionId[:]), height: a.TraceMcSeqnoEnd},
		traceEnd:   uint64(cursor.TraceEnd), actionEnd: uint64(cursor.End), unreadable: a.unreadable,
	}, nil
}

// A damaged row cannot prove that hot has a full readable page.
func actionOrderKey(orderByNow bool) func(*actionRow) *uint64 {
	return func(a *actionRow) *uint64 {
		if a.unreadable {
			return nil
		}
		v := uint64(a.TraceEndLt)
		if orderByNow {
			v = uint64(a.TraceEndUtime)
		}
		return &v
	}
}

func actionsQueryPartsV2(req models.ActionRequest, sort_order string) actionsQueryParts {
	utime_req := req.GetUtimeParams()
	lt_req := req.GetLtParams()

	clmn_query := actionColumns
	from_query := `actions as A`
	filter_list := []string{"A.trace_mc_seqno_end <= " + rowdata.FinalizedMC}
	orderby_query := ``
	var order_cols []string
	args := []any{req.SupportedActionTypes}
	// time
	order_by_now := false
	join_accounts := req.AccountAddress != nil && len(*req.AccountAddress) > 0
	if v := utime_req.StartUtime; v != nil {
		field := "A.trace_end_utime"
		if join_accounts {
			field = "AA.trace_end_utime"
		}
		filter_list = append(filter_list, fmt.Sprintf("%s >= %d", field, *v))
		order_by_now = true
	}
	if v := utime_req.EndUtime; v != nil {
		field := "A.trace_end_utime"
		if join_accounts {
			field = "AA.trace_end_utime"
		}
		filter_list = append(filter_list, fmt.Sprintf("%s <= %d", field, *v))
		order_by_now = true
	}
	if v := lt_req.StartLt; v != nil {
		field := "A.trace_end_lt"
		if join_accounts {
			field = "AA.trace_end_lt"
		}
		filter_list = append(filter_list, fmt.Sprintf("%s >= %d", field, *v))
	}
	if v := lt_req.EndLt; v != nil {
		field := "A.trace_end_lt"
		if join_accounts {
			field = "AA.trace_end_lt"
		}
		filter_list = append(filter_list, fmt.Sprintf("%s <= %d", field, *v))
	}
	if v := req.AccountAddress; join_accounts && v != nil {
		filter_str := fmt.Sprintf("AA.account = '%s'::tonaddr", v.FilterString())
		filter_list = append(filter_list, filter_str, "AA.trace_mc_seqno_end <= "+rowdata.FinalizedMC)
		if v := req.InitiatedByAccount; v != nil {
			exists_clause := `exists (select 1 from transactions as root where root.hash = AA.trace_id and root.mc_block_seqno <= AA.trace_mc_seqno_end and root.account = AA.account)`
			if !*v {
				exists_clause = "not " + exists_clause
			}
			filter_list = append(filter_list, exists_clause)
		}

		action_accounts_from := `action_accounts as AA`
		if trace_filter := filterByArray("trace_id", req.TraceId); len(trace_filter) > 0 {
			// Limit action_accounts before the lateral join for account+trace_id.
			action_accounts_from = fmt.Sprintf("(select * from action_accounts where %s) as AA", trace_filter)
		}
		from_query = action_accounts_from + ` join lateral (
				select *
				from actions as A
				where A.trace_id = AA.trace_id
					and A.action_id = AA.action_id
					and A.trace_mc_seqno_end = AA.trace_mc_seqno_end
				limit 1
			) as A on true`
		if order_by_now {
			clmn_query = `distinct on (AA.account, AA.trace_end_utime, AA.trace_id, AA.action_end_utime, AA.action_id) ` + actionColumns
		} else {
			clmn_query = `distinct on (AA.account, AA.trace_end_lt, AA.trace_id, AA.action_end_lt, AA.action_id) ` + actionColumns
		}
	}
	if v := req.TransactionHash; v != nil {
		filter_str := filterByArray("T.hash", v)
		if len(filter_str) > 0 {
			filter_list = append(filter_list, filter_str)
			from_query += ` join transactions as T on A.trace_id = T.trace_id and T.mc_block_seqno <= A.trace_mc_seqno_end and A.tx_hashes @> array[T.hash::tonhash]`
		}
		if len(filter_str) > 0 && !join_accounts {
			if order_by_now {
				clmn_query = `distinct on (A.trace_end_utime, A.trace_id, A.end_utime, A.action_id) ` + actionColumns
			} else {
				clmn_query = `distinct on (A.trace_end_lt, A.trace_id, A.end_lt, A.action_id) ` + actionColumns
			}
		}
	}
	if v := req.MessageHash; len(v) > 0 {
		filter_str := fmt.Sprintf("(%s or %s)", filterByArray("M.msg_hash", v), filterByArray("M.msg_hash_norm", v))
		filter_list = append(filter_list, filter_str)
		from_query += ` join messages as M on A.trace_id = M.trace_id and M.mc_seqno <= A.trace_mc_seqno_end and array[M.tx_hash::tonhash] <@ A.tx_hashes`
		if !join_accounts {
			if order_by_now {
				clmn_query = `distinct on (A.trace_end_utime, A.trace_id, A.end_utime, A.action_id) ` + actionColumns
			} else {
				clmn_query = `distinct on (A.trace_end_lt, A.trace_id, A.end_lt, A.action_id) ` + actionColumns
			}
		}
	}
	if v := req.IncludeActionTypes; len(v) > 0 {
		args = append(args, v)
		filter_list = append(filter_list, fmt.Sprintf("A.type = ANY($%d)", len(args)))
	}
	if v := req.ExcludeActionTypes; len(v) > 0 {
		args = append(args, v)
		filter_list = append(filter_list, fmt.Sprintf("NOT (A.type = ANY($%d))", len(args)))
	}
	if v := req.McSeqno; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("A.trace_mc_seqno_end = %d", *v))
	}
	if v := req.ActionId; v != nil {
		filter_str := filterByArray("A.action_id", v)
		if len(filter_str) > 0 {
			filter_list = append(filter_list, filter_str)
		}
	}
	if v := req.TraceId; v != nil {
		filter_str := filterByArray("A.trace_id", v)
		if len(filter_str) > 0 {
			filter_list = append(filter_list, filter_str)
		}
	}
	if join_accounts {
		if order_by_now {
			orderby_query = fmt.Sprintf(" order by AA.account %s, AA.trace_end_utime %s, AA.trace_id %s, AA.action_end_utime %s, AA.action_id %s",
				sort_order, sort_order, sort_order, sort_order, sort_order)
			order_cols = []string{"AA.trace_end_utime", "AA.trace_id", "AA.action_end_utime", "AA.action_id"}
		} else {
			orderby_query = fmt.Sprintf(" order by AA.account %s, AA.trace_end_lt %s, AA.trace_id %s, AA.action_end_lt %s, AA.action_id %s",
				sort_order, sort_order, sort_order, sort_order, sort_order)
			order_cols = []string{"AA.trace_end_lt", "AA.trace_id", "AA.action_end_lt", "AA.action_id"}
		}
	} else {
		if order_by_now {
			orderby_query = fmt.Sprintf(" order by A.trace_end_utime %s, A.trace_id %s, A.end_utime %s, A.action_id %s",
				sort_order, sort_order, sort_order, sort_order)
			order_cols = []string{"A.trace_end_utime", "A.trace_id", "A.end_utime", "A.action_id"}
		} else {
			orderby_query = fmt.Sprintf(" order by A.trace_end_lt %s, A.trace_id %s, A.end_lt %s, A.action_id %s",
				sort_order, sort_order, sort_order, sort_order)
			order_cols = []string{"A.trace_end_lt", "A.trace_id", "A.end_lt", "A.action_id"}
		}
	}
	filter_list = append(filter_list, "A.end_lt is not NULL")
	if v := req.IncludeActionTypes; len(v) == 0 {
		filter_list = append(filter_list, "A.type = ANY($1)")
	}
	filter_list = append(filter_list, "NOT(A.ancestor_type && $1::varchar[])")

	// trace_end_lt/utime is the sort axis the router classifies on.
	orderKey := "lt"
	if order_by_now {
		orderKey = "utime"
	}

	return actionsQueryParts{
		clmnQuery:  clmn_query,
		fromQuery:  from_query,
		filterList: filter_list,
		args:       args,
		orderBy:    orderby_query,
		orderCols:  order_cols,
		orderKey:   orderKey,
	}
}

// actionsQueryParts holds the shared pieces of an actions listing; orderKey names
// the sort axis ("lt" or "utime") the router classifies the request window on.
type actionsQueryParts struct {
	clmnQuery  string
	fromQuery  string
	filterList []string
	args       []any
	orderBy    string
	orderCols  []string
	orderKey   string
}

func buildActionsOffsetQueryV2(p actionsQueryParts, offset, limit int) string {
	filter_query := ` where ` + strings.Join(p.filterList, " and ")
	limit_query := fmt.Sprintf(" limit %d offset %d", max(1, limit), max(0, offset))
	return `select ` + p.clmnQuery + ` from ` + p.fromQuery + filter_query + p.orderBy + limit_query
}
