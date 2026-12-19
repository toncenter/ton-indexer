package crud

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

// Traces and actions are published and partitioned by the block that ends the trace.
type tracePageRequest struct {
	window            routeWindow
	seqno             *int32
	offset, limit     int
	byID, archiveOnly bool
}

// Keep the actual source of each row. The split alone cannot identify it after
// a retry or an ID lookup when the two databases have different frontiers.
type pageSources map[*pgxpool.Conn][]int

type traceRowID struct {
	traceID, actionID string
	height            int32
}

// Use the raw hash bytes to match PostgreSQL's tonhash ordering.
type tracePageKey struct {
	traceRowID
	traceEnd, actionEnd uint64
}

func (k tracePageKey) compare(other tracePageKey) int {
	return cmp.Or(cmp.Compare(k.traceEnd, other.traceEnd), cmp.Compare(k.traceID, other.traceID),
		cmp.Compare(k.actionEnd, other.actionEnd), cmp.Compare(k.actionID, other.actionID))
}

type tracePageRow[T any] struct {
	key   tracePageKey
	conn  *pgxpool.Conn
	value *T
}

func mixedTracePage[T any](fc *fedConns, p tracePageRequest, fetch func(*pgxpool.Conn, int, int) ([]T, error),
	key func(*T, bool) (tracePageKey, error)) ([]T, pageSources, error) {
	read := func(conn *pgxpool.Conn) ([]tracePageRow[T], error) {
		rows, err := fetch(conn, 0, p.offset+p.limit)
		if err != nil {
			return nil, err
		}
		items := make([]tracePageRow[T], len(rows))
		for i := range rows {
			k, err := key(&rows[i], p.window.orderByNow)
			if err != nil {
				return nil, err
			}
			items[i] = tracePageRow[T]{k, conn, &rows[i]}
		}
		return items, nil
	}
	items, err := hotThenCold(fc, -1, read, func(r *tracePageRow[T]) traceRowID { return r.key.traceRowID }, nil)
	if err != nil {
		return nil, nil, err
	}
	// Either database may be ahead. Preserve the SQL order across the overlap.
	slices.SortStableFunc(items, func(a, b tracePageRow[T]) int {
		if p.window.sortDesc {
			return b.key.compare(a.key)
		}
		return a.key.compare(b.key)
	})
	items = slicePage(items, p.offset, p.limit)
	rows := make([]T, len(items))
	sources := pageSources{}
	for i, item := range items {
		rows[i] = *item.value
		sources[item.conn] = append(sources[item.conn], i)
	}
	return rows, sources, nil
}

func readTracePage[T any](fc *fedConns, p tracePageRequest, settings models.RequestSettings,
	fetch func(*pgxpool.Conn, int, int) ([]T, error), key func(*T, bool) (tracePageKey, error), order func(*T) *uint64,
) ([]T, pageSources, error) {
	if p.seqno != nil || p.archiveOnly || !fc.federated {
		cold := p.archiveOnly || p.seqno == nil || fc.coldForSeqno(uint64(*p.seqno))
		conn, err := fc.conn(cold)
		if err != nil {
			return nil, nil, err
		}
		if p.seqno != nil {
			exists, err := queryBlockExists(*p.seqno, conn, settings)
			if err != nil {
				return nil, nil, err
			}
			if !exists {
				return nil, nil, models.IndexError{Code: 404, Message: fmt.Sprintf("masterchain block %d not found", *p.seqno)}
			}
		}
		rows, err := fetch(conn, p.offset, p.limit)
		return rows, singleSource(conn, len(rows)), err
	}

	w := p.window
	dec := classifyRoute(w, fc.split, fc.utimeMargin)
	if p.byID && p.offset+p.limit <= idMergeMaxRows {
		side, single := idSingleLeg(w, fc.split, fc.utimeMargin)
		if !single {
			return mixedTracePage(fc, p, fetch, key)
		}
		dec = side
	}
	floor := fc.split.Lt
	if w.orderByNow {
		floor = fc.split.Utime + fc.utimeMargin
	}
	rows, cold, err := routedPage(fc, dec, func(conn *pgxpool.Conn) ([]T, error) {
		return fetch(conn, p.offset, p.limit)
	}, order, p.limit, floor)
	if err != nil {
		return nil, nil, err
	}
	conn := fc.hotConn
	if cold {
		conn = fc.coldConn
	}
	return rows, singleSource(conn, len(rows)), nil
}

func singleSource(conn *pgxpool.Conn, count int) pageSources {
	if count == 0 {
		return nil
	}
	idxs := make([]int, count)
	for i := range idxs {
		idxs[i] = i
	}
	return pageSources{conn: idxs}
}

func (db *DbClient) enrichHistoryPage(addresses map[models.AccountAddress]bool, settings models.RequestSettings) (models.AddressBook, models.Metadata, error) {
	list := make([]models.AccountAddress, 0, len(addresses))
	for addr := range addresses {
		list = append(list, addr)
	}
	book, err := db.QueryAddressBookByAddresses(list, settings)
	if err != nil {
		return nil, nil, err
	}
	metadata, err := db.QueryMetadataByAddresses(list, settings)
	return book, metadata, err
}
