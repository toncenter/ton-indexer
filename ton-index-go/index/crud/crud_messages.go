package crud

import (
	"fmt"
	"log"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/detect"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

const messageOrderLtExpr = "COALESCE(M.created_lt, M.tx_lt)"

const messagesClmnQuery = `'' as tx_hash, ` + messageOrderLtExpr + ` as tx_lt, M.msg_hash, '' as direction, ` + rowdata.MessageFields + `,
	(array_agg(M.tx_hash ORDER BY M.tx_lt) FILTER (WHERE M.direction='in'))[1] as in_tx_hash,
	(array_agg(M.tx_hash ORDER BY M.tx_lt) FILTER (WHERE M.direction='out'))[1] as out_tx_hash,
	min(M.mc_seqno) as mc_seqno`

const messagesGroupBy = ` group by M.msg_hash, ` + messageOrderLtExpr + `, ` + rowdata.MessageFields

// msgQueryParts holds the shared pieces of a messages listing query.
type msgQueryParts struct {
	filterList []string
	args       []any
	orderBy    string
	outerOrder string
	orderByNow bool
}

func messagesQueryParts(req models.MessageRequest, sortOrder string) msgQueryParts {
	utime_req := req.GetUtimeParams()
	lt_req := req.GetLtParams()

	filter_list := []string{"M.mc_seqno <= " + rowdata.FinalizedMC}
	args := []any{}

	if v := req.Direction; v != nil {
		args = append(args, *v)
		filter_list = append(filter_list, fmt.Sprintf("M.direction = $%d", len(args)))
	}
	if v := req.Source; v != nil {
		if v.IsAddressNone() {
			filter_list = append(filter_list, "M.source is NULL")
		} else {
			filter_list = append(filter_list, fmt.Sprintf("M.source = '%s'", v.FilterString()))
		}
	}
	if v := req.Destination; v != nil {
		if v.IsAddressNone() {
			filter_list = append(filter_list, "M.destination is NULL")
		} else {
			filter_list = append(filter_list, fmt.Sprintf("M.destination = '%s'", v.FilterString()))
		}
	}
	if v := req.Opcode; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("M.opcode = %d", *v))
	}
	if v := req.MessageHash; v != nil {
		filter_str := fmt.Sprintf("(%s or %s)", filterByArray("M.msg_hash", v), filterByArray("M.msg_hash_norm", v))
		filter_list = append(filter_list, filter_str)
	}
	if v := req.BodyHash; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("M.body_hash = '%s'", v.FilterString()))
	}

	orderCol := messageOrderLtExpr
	orderByNow := false
	if v := utime_req.StartUtime; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("M.created_at >= %d", *v))
		orderCol = "M.created_at"
		orderByNow = true
	}
	if v := utime_req.EndUtime; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("M.created_at <= %d", *v))
		orderCol = "M.created_at"
		orderByNow = true
	}
	hasLtBounds := lt_req.StartLt != nil || lt_req.EndLt != nil
	if hasLtBounds {
		// Keep the public bounds semantics: external-in messages still do not
		// belong to created_lt windows. Compare K after excluding them so the
		// expression indexes can satisfy the same request efficiently.
		filter_list = append(filter_list, "M.created_lt is not NULL")
	}
	if v := lt_req.StartLt; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("%s >= %d", messageOrderLtExpr, *v))
	}
	if v := lt_req.EndLt; v != nil {
		filter_list = append(filter_list, fmt.Sprintf("%s <= %d", messageOrderLtExpr, *v))
	}
	if v := req.ExcludeExternals; v != nil && *v && !hasLtBounds {
		filter_list = append(filter_list, "M.created_lt is not NULL")
	}
	if v := req.OnlyExternals; v != nil && *v {
		filter_list = append(filter_list, "M.created_lt is NULL")
	}

	// Lead LT ordering with equality-constrained columns so each query shape
	// exactly matches one of the composite COALESCE(created_lt, tx_lt) indexes.
	orderCols := []string{}
	if !orderByNow {
		switch {
		case req.Destination != nil && req.Opcode != nil:
			orderCols = append(orderCols, "M.destination", "M.opcode")
		case req.Source != nil:
			orderCols = append(orderCols, "M.source")
		case req.Destination != nil:
			orderCols = append(orderCols, "M.destination")
		case req.Opcode != nil:
			orderCols = append(orderCols, "M.opcode")
		}
	}
	orderCols = append(orderCols, orderCol, "M.msg_hash")
	for i := range orderCols {
		orderCols[i] += " " + sortOrder
	}

	outerOrderCol := "M.tx_lt"
	if orderByNow {
		outerOrderCol = "M.created_at"
	}
	outerOrder := fmt.Sprintf(" order by %s %s, M.msg_hash %s", outerOrderCol, sortOrder, sortOrder)

	return msgQueryParts{
		filterList: filter_list,
		args:       args,
		orderBy:    " order by " + strings.Join(orderCols, ", "),
		outerOrder: outerOrder,
		orderByNow: orderByNow,
	}
}

func buildMessagesOffsetQuery(p msgQueryParts, offset, limit int, hot bool) string {
	page := `select ` + messagesClmnQuery + ` from messages M where ` + strings.Join(p.filterList, " and ") +
		messagesGroupBy + p.orderBy + fmt.Sprintf(" limit %d offset %d", max(1, limit), max(0, offset))
	return `select ` + rowdata.MessageColumns + `, M.in_tx_hash, M.out_tx_hash, ` + rowdata.ContentColumns +
		` from (` + page + `) M` + rowdata.ContentJoins(hot) + p.outerOrder
}

type messageBatch []*models.Message

func (msgs *messageBatch) addTransaction(tx *models.Transaction) {
	if tx.InMsg != nil {
		*msgs = append(*msgs, tx.InMsg)
	}
	*msgs = append(*msgs, tx.OutMsgs...)
}

func (msgs messageBatch) mark() {
	if len(msgs) == 0 {
		return
	}
	if err := detect.MarkMessagesByPtr(msgs); err != nil {
		hashes := make([]string, len(msgs))
		for i, msg := range msgs {
			hashes[i] = msg.MsgHash.String()
		}
		log.Printf("Error marking messages with hashes %v: %v", hashes, err)
	}
}

func markMessages(messages []models.Message) {
	if err := detect.MarkMessages(messages); err != nil {
		hashes := make([]string, 0, len(messages))
		for i := range messages {
			hashes = append(hashes, messages[i].MsgHash.String())
		}
		log.Printf("Error marking messages with hashes %v: %v", hashes, err)
	}
}

// messageOrderKey returns the actual page-order key selected into the hidden
// Message.TxLt slot. LT pages use COALESCE(created_lt, tx_lt), while utime
// pages continue to use created_at.
func messageOrderKey(orderByNow bool) func(*models.Message) *uint64 {
	if orderByNow {
		return func(m *models.Message) *uint64 {
			if m.CreatedAt == nil {
				return nil
			}
			v := uint64(*m.CreatedAt)
			return &v
		}
	}
	return func(m *models.Message) *uint64 {
		v := uint64(m.TxLt)
		return &v
	}
}

// trace_id distinguishes grouped rows when the same message appears in multiple traces.
type messageKey struct {
	msgHash  models.HashType
	orderKey int64
	traceId  models.HashType
}

func messageMergeKey(m *models.Message) messageKey {
	var tid models.HashType
	if m.TraceId != nil {
		tid = *m.TraceId
	}
	return messageKey{m.MsgHash, m.TxLt, tid}
}

func messageRouteWindow(req models.MessageRequest, parts msgQueryParts, sortOrder string) routeWindow {
	return routeWindow{
		startLt:    req.StartLt,
		endLt:      req.EndLt,
		startUtime: (*uint64)(req.StartUtime),
		endUtime:   (*uint64)(req.EndUtime),
		orderByNow: parts.orderByNow,
		sortDesc:   sortOrder == "desc",
	}
}

// queryMessagesRouted fetches one grouped page via the hot/cold router.
func queryMessagesRouted(
	fc *fedConns,
	req models.MessageRequest,
	parts msgQueryParts,
	sortOrder string,
	offset, limit int,
	settings models.RequestSettings,
) ([]models.Message, error) {
	w := messageRouteWindow(req, parts, sortOrder)
	idRoute, singleLeg := idSingleLeg(w, fc.split, fc.utimeMargin)
	byHash := fc.federated && len(req.MessageHash) > 0 && offset+limit <= idMergeMaxRows
	fetch := func(conn *pgxpool.Conn, offset, limit int) ([]models.Message, error) {
		page := parts
		if byHash && !singleLeg && conn == fc.hotConn {
			// Below the split hot may have kept only the receiving transaction.
			page.filterList = append(page.filterList, fmt.Sprintf("%s >= %d", messageOrderLtExpr, fc.split.Lt))
		}
		query := buildMessagesOffsetQuery(page, offset, limit, fc.hotContents(conn))
		if settings.DebugRequest {
			log.Println("Debug query:", query)
		}
		ctx, cancel := requestContext(settings)
		defer cancel()
		return rowdata.QueryMessages(ctx, conn, query, parts.args...)
	}

	if byHash {
		if singleLeg {
			msgs, _, err := routedPage(fc, idRoute,
				func(conn *pgxpool.Conn) ([]models.Message, error) { return fetch(conn, offset, limit) },
				messageOrderKey(parts.orderByNow), limit, 0)
			return msgs, err
		}

		desc := sortOrder == "desc"
		msgs, err := hotThenCold(fc, -1,
			func(conn *pgxpool.Conn) ([]models.Message, error) { return fetch(conn, 0, offset+limit) },
			messageMergeKey, &desc)
		if err != nil {
			return nil, err
		}
		return slicePage(msgs, offset, limit), nil
	}

	// Single pool: read cold directly, no classification.
	dec := routeCold
	var floor uint64
	if fc.federated {
		dec = classifyRoute(w, fc.split, fc.utimeMargin)

		// message_order_key >= split.Lt keeps the whole grouped message above the floor.
		floor = fc.split.Lt
		if parts.orderByNow {
			floor = fc.split.Utime + fc.utimeMargin
		}
	}

	msgs, _, err := routedPage(fc, dec,
		func(conn *pgxpool.Conn) ([]models.Message, error) { return fetch(conn, offset, limit) },
		messageOrderKey(parts.orderByNow), limit, floor)
	return msgs, err
}

func needsPostgresMessageEnrichment(settings models.RequestSettings) bool {
	return !settings.NoAddressBook || !settings.NoMetadata
}

func (db *DbClient) QueryMessages(
	req models.MessageRequest,
	settings models.RequestSettings,
) ([]models.Message, models.AddressBook, models.Metadata, error) {
	lim_req := req.GetLimitParams()
	sortOrder := "desc"
	if v := lim_req.Sort; v != nil {
		var serr error
		sortOrder, serr = getSortOrder(*v)
		if serr != nil {
			return nil, nil, nil, serr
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
			return nil, nil, nil, models.IndexError{Code: 422, Message: fmt.Sprintf("limit is not allowed: %d > %d", limit, settings.MaxLimit)}
		}
	}

	parts := messagesQueryParts(req, sortOrder)

	fc, release, err := db.acquireFedForRequest(settings)
	if err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()

	msgs, err := queryMessagesRouted(fc, req, parts, sortOrder, offset, int(limit), settings)
	if err != nil {
		return nil, nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	release()
	markMessages(msgs)

	book := models.AddressBook{}
	metadata := models.Metadata{}
	addr_list := []models.AccountAddress{}
	for _, m := range msgs {
		if m.Source != nil {
			addr_list = append(addr_list, *m.Source)
		}
		if m.Destination != nil {
			addr_list = append(addr_list, *m.Destination)
		}
	}
	if len(addr_list) > 0 && needsPostgresMessageEnrichment(settings) {
		book, err = db.QueryAddressBookByAddresses(addr_list, settings)
		if err != nil {
			return nil, nil, nil, err
		}
		metadata, err = db.QueryMetadataByAddresses(addr_list, settings)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	return msgs, book, metadata, nil
}
