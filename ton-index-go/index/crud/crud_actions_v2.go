package crud

import (
	"fmt"
	"math"
	"strconv"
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

	parts := actionsQueryPartsV2(req, sortOrder, db.actionsRUM)
	w := routeWindow{
		startLt:    req.StartLt,
		endLt:      req.EndLt,
		startUtime: (*uint64)(req.StartUtime),
		endUtime:   (*uint64)(req.EndUtime),
		orderByNow: parts.orderByNow,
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
		p, window := parts, w
		if p.orderedAccount {
			if p.orderByNow && (w.startLt != nil || w.endLt != nil) {
				ok, err := p.narrowRUMTime(conn, settings, &window)
				if !ok || err != nil {
					return nil, err
				}
			}
			p.applyRUMOrder(window)
		}
		query := buildActionsOffsetQueryV2(p, offset, limit)
		return queryRawActionsImpl(query, conn, settings, p.args...)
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
			if !db.actionsRUM && req.IncludeAccounts != nil && *req.IncludeAccounts {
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

const actionAccountKey = `AA.trace_id = A.trace_id AND AA.action_id = A.action_id
	AND AA.trace_mc_seqno_end = A.trace_mc_seqno_end`

// The cursor and ORDER BY must use the same four columns on the driving table.
type actionsQueryParts struct {
	columns        string
	orderedAccount bool
	rumOrder       string
	fromQuery      string
	distinct       bool
	filterList     []string
	args           []any
	orderCols      []string
	orderByNow     bool
	sortOrder      string
	cursorEnd      *int64
}

func actionsQueryPartsV2(req models.ActionRequest, sortOrder string, useRUM bool) actionsQueryParts {
	p := actionsQueryParts{
		columns:    actionColumns,
		fromQuery:  "actions A",
		args:       []any{req.SupportedActionTypes},
		orderByNow: req.StartUtime != nil || req.EndUtime != nil,
		sortOrder:  sortOrder,
	}
	if useRUM && req.IncludeAccounts != nil && *req.IncludeAccounts {
		p.columns = actionFields + ", A.accounts"
	}
	axis := "lt"
	if p.orderByNow {
		axis = "utime"
	}
	alias, end := "A.", "A.end_"
	var filters []string
	if v := req.AccountAddress; useRUM && v != nil && *v != "" {
		address := fmt.Sprintf("'%s'::tonaddr", v.FilterString())
		if actionsHasIdFilter(req) || req.McSeqno != nil {
			filters = append(filters, "A.accounts @> ARRAY["+address+"]")
			if initiated := req.InitiatedByAccount; initiated != nil {
				filters = append(filters, fmt.Sprintf("(A.trace_root_account = %s) = %t", address, *initiated))
			}
		} else {
			role := "NULL"
			if initiated := req.InitiatedByAccount; initiated != nil {
				role = fmt.Sprint(*initiated)
			}
			if len(req.IncludeActionTypes) > 0 || len(req.ExcludeActionTypes) > 0 {
				p.args = append(p.args, rumActionTypes(req))
			}
			filters = append(filters, fmt.Sprintf("action_type_keys(A.accounts,A.trace_root_account,A.type) && action_filter_keys(%s,%s,$%d::varchar[])", address, role, len(p.args)))
			if p.orderByNow || req.StartLt != nil || req.EndLt != nil || req.Cursor != nil {
				// A narrow B-tree scan can reject unrelated rows before computing action_type_keys.
				filters = append(filters, "array_position(A.accounts,"+address+") IS NOT NULL")
			}
			p.orderedAccount = true
		}
	} else if v != nil && *v != "" {
		account := fmt.Sprintf("AA.account = '%s'::tonaddr", v.FilterString())
		if initiated := req.InitiatedByAccount; initiated != nil {
			account += fmt.Sprintf(" AND AA.is_trace_initiator = %t", *initiated)
		}
		if len(req.ActionId) != 0 || len(req.TransactionHash) != 0 || len(req.MessageHash) != 0 {
			// Keep the full-key lookup correlated so PostgreSQL can prune partitions for each action.
			filters = append(filters, "EXISTS (SELECT 1 FROM action_accounts AA WHERE "+account+" AND "+actionAccountKey+" OFFSET 0)")
		} else {
			alias, end = "AA.", "AA.action_end_"
			// Keep the ordered account scan on the outside. The full action key is unique.
			p.fromQuery = "action_accounts AA CROSS JOIN LATERAL (SELECT * FROM actions A WHERE " + actionAccountKey + " OFFSET 0) A"
			filters = append(filters, account)
		}
	}

	p.orderCols = []string{alias + "trace_end_" + axis, alias + "trace_id", end + axis, alias + "action_id"}
	filters = append(filters, alias+"trace_mc_seqno_end <= "+rowdata.FinalizedMC)
	if v := req.McSeqno; v != nil {
		filters = append(filters, fmt.Sprintf("%strace_mc_seqno_end = %d", alias, *v))
	}
	if v := req.StartUtime; v != nil {
		filters = append(filters, fmt.Sprintf("%strace_end_utime >= %s", alias, actionBound(uint64(*v), p.orderedAccount)))
	}
	if v := req.EndUtime; v != nil {
		filters = append(filters, fmt.Sprintf("%strace_end_utime <= %s", alias, actionBound(uint64(*v), p.orderedAccount)))
	}
	if v := req.StartLt; v != nil {
		if p.orderedAccount && p.orderByNow {
			// LT and utime are correlated. Keep LT as a residual test on the time-ordered scan.
			if *v > math.MaxInt64 {
				filters = append(filters, "FALSE")
			} else {
				filters = append(filters, fmt.Sprintf("int8ge(A.trace_end_lt, %d::bigint)", *v))
			}
		} else {
			filters = append(filters, fmt.Sprintf("%strace_end_lt >= %s", alias, actionBound(*v, p.orderedAccount)))
		}
	}
	if v := req.EndLt; v != nil {
		if p.orderedAccount && p.orderByNow {
			filters = append(filters, fmt.Sprintf("int8le(A.trace_end_lt, %d::bigint)", min(*v, math.MaxInt64)))
		} else {
			filters = append(filters, fmt.Sprintf("%strace_end_lt <= %s", alias, actionBound(*v, p.orderedAccount)))
		}
	}
	if len(req.TraceId) != 0 {
		filters = append(filters, filterByArray(alias+"trace_id", req.TraceId))
	}
	if len(req.ActionId) != 0 {
		filters = append(filters, filterByArray("A.action_id", req.ActionId))
	}

	// Explicit types override version support for the action itself, never for its ancestors.
	if !p.orderedAccount {
		types := 1
		if len(req.IncludeActionTypes) != 0 {
			p.args = append(p.args, req.IncludeActionTypes)
			types = len(p.args)
		}
		filters = append(filters, fmt.Sprintf("%stype = ANY($%d)", alias, types))
		if len(req.ExcludeActionTypes) != 0 {
			p.args = append(p.args, req.ExcludeActionTypes)
			filters = append(filters, fmt.Sprintf("NOT (%stype = ANY($%d))", alias, len(p.args)))
		}
	}
	filters = append(filters, "NOT (A.ancestor_type && $1::varchar[])")

	// Several matching transactions or both sides of one message can refer to the same action.
	if v := req.TransactionHash; len(v) != 0 {
		p.distinct = true
		p.fromQuery += ` JOIN transactions T ON T.trace_id = A.trace_id AND T.mc_block_seqno <= A.trace_mc_seqno_end
			AND T.hash = ANY(A.tx_hashes)`
		filters = append(filters, filterByArray("T.hash", v))
	}
	if v := req.MessageHash; len(v) != 0 {
		p.distinct = true
		p.fromQuery += ` JOIN messages M ON M.trace_id = A.trace_id AND M.mc_seqno <= A.trace_mc_seqno_end
			AND M.tx_hash = ANY(A.tx_hashes)`
		filters = append(filters, "("+filterByArray("M.msg_hash", v)+" OR "+filterByArray("M.msg_hash_norm", v)+")")
	}
	p.filterList = filters
	return p
}

func rumActionTypes(req models.ActionRequest) []string {
	types := req.SupportedActionTypes
	if len(req.IncludeActionTypes) > 0 {
		types = req.IncludeActionTypes
	}
	skip := make(map[string]bool, len(req.ExcludeActionTypes))
	for _, kind := range req.ExcludeActionTypes {
		skip[kind] = true
	}
	keys := make([]string, 0, len(types))
	for _, kind := range types {
		if !skip[kind] {
			keys = append(keys, kind)
			skip[kind] = true
		}
	}
	return keys
}

// RUM compares attached int8 values using same-type scan keys.
func actionBound(v uint64, rum bool) string {
	n := strconv.FormatUint(v, 10)
	if rum && v <= math.MaxInt64 {
		return n + "::bigint"
	}
	return n
}

// Narrow only the local scan. Actual LT and time predicates remain authoritative.
func (p *actionsQueryParts) narrowRUMTime(conn *pgxpool.Conn, settings models.RequestSettings, w *routeWindow) (bool, error) {
	const span = 1000000000
	first, last := uint64(0), uint64(math.MaxInt64)
	if w.startLt != nil {
		first = *w.startLt
	}
	if w.endLt != nil {
		last = min(last, *w.endLt)
	}
	if first > last {
		return false, nil
	}
	ctx, cancel := requestContext(settings)
	defer cancel()
	var lo, hi *int64
	const query = "SELECT min(lo), max(hi) FROM action_time_bounds WHERE bucket BETWEEN $1 AND $2"
	if err := conn.QueryRow(ctx, query, int64(first/span), int64(last/span)).Scan(&lo, &hi); err != nil {
		return false, err
	}
	if lo == nil || hi == nil {
		return false, nil
	}
	start, end := uint64(*lo), uint64(*hi)
	if w.startUtime != nil {
		start = max(start, *w.startUtime)
	}
	if w.endUtime != nil {
		end = min(end, *w.endUtime)
	}
	if start > end {
		return false, nil
	}
	w.startUtime, w.endUtime = &start, &end
	p.filterList = append(p.filterList, fmt.Sprintf("A.trace_end_utime BETWEEN %d::bigint AND %d::bigint", start, end))
	return true, nil
}

// Keep the exact cursor order after the distance expression, including all ties.
func (p *actionsQueryParts) applyRUMOrder(w routeWindow) {
	start, end := w.startLt, w.endLt
	if p.orderByNow {
		start, end = w.startUtime, w.endUtime
	}
	axis := p.orderCols[0]
	op, anchor := "<=|", int64(math.MaxInt64)
	if w.sortDesc {
		// Trace timestamps are uint32. A MaxInt64 origin loses seconds in float8 distances.
		if p.orderByNow {
			anchor = math.MaxUint32
		}
		if end != nil && *end <= math.MaxInt64 {
			anchor = int64(*end)
		}
		if p.cursorEnd != nil && *p.cursorEnd < 0 {
			p.filterList = append(p.filterList, "FALSE")
			return
		}
		if p.cursorEnd != nil {
			anchor = min(anchor, *p.cursorEnd)
		}
		p.filterList = append(p.filterList, fmt.Sprintf("%s <= %d::bigint", axis, anchor))
	} else {
		op, anchor = "|=>", 0
		if start != nil && *start <= math.MaxInt64 {
			anchor = int64(*start)
		}
		if p.cursorEnd != nil {
			anchor = max(anchor, *p.cursorEnd)
		}
		p.filterList = append(p.filterList, fmt.Sprintf("%s >= %d::bigint", axis, anchor))
		// RUM right-distance is infinite for equality. Include the whole boundary group.
		anchor--
	}
	p.rumOrder = fmt.Sprintf("%s %s (%d)::bigint, ", axis, op, anchor)
}

func buildActionsOffsetQueryV2(p actionsQueryParts, offset, limit int) string {
	order := strings.Join(p.orderCols, " "+p.sortOrder+", ") + " " + p.sortOrder
	columns := p.columns
	if p.distinct {
		columns = "DISTINCT ON (" + strings.Join(p.orderCols, ", ") + ") " + columns
	}
	return "SELECT " + columns + " FROM " + p.fromQuery +
		" WHERE " + strings.Join(p.filterList, " AND ") + " ORDER BY " + p.rumOrder + order +
		fmt.Sprintf(" LIMIT %d OFFSET %d", max(1, limit), max(0, offset))
}
