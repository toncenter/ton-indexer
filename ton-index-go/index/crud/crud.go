package crud

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/url"
	"reflect"
	"strings"

	"github.com/toncenter/ton-indexer/ton-index-go/index/detect"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
	"github.com/toncenter/ton-indexer/ton-index-go/index/services"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func getSortOrder(order models.SortType) (string, error) {
	switch strings.ToLower(string(order)) {
	case "desc", "d":
		return "desc", nil
	case "asc", "a":
		return "asc", nil
	}
	return "", models.IndexError{Code: 422, Message: "wrong value for sort parameter"}
}

// query builders
func limitQuery(lim models.LimitParams, settings models.RequestSettings) (string, error) {
	query := ``
	if lim.Limit == nil {
		// set default value
		lim.Limit = new(int32)
		*lim.Limit = int32(settings.DefaultLimit)
	}
	if lim.Limit != nil {
		limit := max(1, *lim.Limit)
		if limit > int32(settings.MaxLimit) {
			return "", models.IndexError{Code: 422, Message: fmt.Sprintf("limit is not allowed: %d > %d", limit, settings.MaxLimit)}
		}
		query += fmt.Sprintf(" limit %d", limit)
	}
	if lim.Offset != nil {
		offset := max(0, *lim.Offset)
		query += fmt.Sprintf(" offset %d", offset)
	}
	return query, nil
}

func limitOnlyQuery(limit *int32, settings models.RequestSettings) (string, error) {
	return limitQuery(models.LimitParams{Limit: limit}, settings)
}

// limitOffsetQueryWithDefault is limitQuery with a per-endpoint default limit instead of the global one.
func limitOffsetQueryWithDefault(lim models.LimitParams, defaultLimit int32, settings models.RequestSettings) (string, error) {
	if lim.Limit == nil {
		d := defaultLimit
		lim.Limit = &d
	}
	return limitQuery(lim, settings)
}

func requestContext(settings models.RequestSettings) (context.Context, context.CancelFunc) {
	if settings.Timeout <= 0 {
		return context.WithCancel(context.Background())
	}
	return context.WithTimeout(context.Background(), settings.Timeout)
}

func acquireConnForRequest(pool *pgxpool.Pool, settings models.RequestSettings) (*pgxpool.Conn, func(), error) {
	ctx, cancel := requestContext(settings)
	conn, err := pool.Acquire(ctx)
	cancel()
	if err != nil {
		return nil, nil, err
	}
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		conn.Release()
	}
	return conn, release, nil
}

func (db *DbClient) acquireFedForRequest(settings models.RequestSettings) (*fedConns, func(), error) {
	ctx, cancel := requestContext(settings)
	fc, release, err := db.acquireFed(ctx)
	cancel()
	if err != nil {
		return nil, nil, err
	}
	fc.ctx = context.Background()
	fc.acquireTimeout = settings.Timeout
	return fc, release, nil
}

// Multi-statement history reads share one snapshot per selected database.
func (db *DbClient) historySnapshot(settings models.RequestSettings) (*fedConns, func(), error) {
	fc, release, err := db.acquireFedForRequest(settings)
	if err != nil {
		return nil, nil, err
	}
	fc.snapshot = true
	return fc, release, nil
}

func filterByArray[T any](clmn string, values []T) string {
	filter_list := []string{}
	filterStringIfaceType := reflect.TypeOf((*models.FilterStringInterface)(nil)).Elem()
	for _, x := range values {
		v := reflect.ValueOf(x)
		t := reflect.TypeOf(x)
		switch {
		case t.Implements(filterStringIfaceType):
			xx := v.Interface().(models.FilterStringInterface)
			filter_list = append(filter_list, fmt.Sprintf(`'%s'`, xx.FilterString()))
		case t.Kind() == reflect.String:
			if len(t.String()) > 0 {
				filter_list = append(filter_list, fmt.Sprintf("'%s'", t.String()))
			}
		default:
			filter_list = append(filter_list, fmt.Sprintf("'%v'", x))
		}
	}
	if len(filter_list) == 1 {
		return fmt.Sprintf("%s = %s", clmn, filter_list[0])
	}
	if len(filter_list) > 1 {
		vv_str := strings.Join(filter_list, ",")
		return fmt.Sprintf("%s in (%s)", clmn, vv_str)
	}
	return ``
}

func tonaddrArrayParam(addrList []models.AccountAddress) []string {
	result := make([]string, len(addrList))
	for i, addr := range addrList {
		if (&addr).IsAddressNone() {
			result[i] = "addr_none"
		} else {
			result[i] = string(addr)
		}
	}
	return result
}

func applyNsfwTransform(row models.TokenInfo) models.TokenInfo {
	if row.Extra == nil {
		return row
	}

	fields := []string{"_image_small", "_image_medium", "_image_big"}
	for _, field := range fields {
		blurredField := field + "_blur"
		if row.IsNsfw != nil && *row.IsNsfw {
			if value, exists := row.Extra[field]; exists {
				if imageURL, ok := value.(string); ok && imageURL != "" {
					if blurredURL, exists := row.Extra[blurredField]; exists {
						row.Extra[field] = blurredURL
					} else {
						row.Extra[field] = ""
					}
				}
			}
		}
		delete(row.Extra, blurredField)
	}
	return row
}

func applyMetadataImageTransforms(metadata models.Metadata) {
	for address, addressMetadata := range metadata {
		for i := range addressMetadata.TokenInfo {
			row := addressMetadata.TokenInfo[i]
			if row.Valid == nil || !*row.Valid || row.Type == nil || *row.Type == "jetton_wallets" {
				continue
			}
			addressMetadata.TokenInfo[i] = applyNsfwTransform(row)
		}
		metadata[address] = addressMetadata
	}
}

func QueryMetadataImpl(addr_list []models.AccountAddress, conn *pgxpool.Conn, settings models.RequestSettings) (models.Metadata, error) {
	if settings.UseCache {
		metadata, err := services.AddressInfoCacheClient.GetMetadata(addr_list)
		if err != nil {
			log.Println("Error getting metadata from cache: ", err)
		} else {
			applyMetadataImageTransforms(metadata)
			return metadata, nil
		}
	}
	token_info_map := map[models.AccountAddress][]models.TokenInfo{}

	ctx, cancel_ctx := context.WithTimeout(context.Background(), settings.Timeout)
	defer cancel_ctx()

	// Query jetton wallet information and get additional addresses to scan
	jetton_wallet_infos, additional_addrs, err := queryJettonWalletsTokenInfo(addr_list, conn, ctx)
	if err != nil {
		return nil, err
	}
	for addr, info := range jetton_wallet_infos {
		token_info_map[addr] = append(token_info_map[addr], info)
	}
	if len(additional_addrs) > 0 {
		addr_list = append(addr_list, additional_addrs...)
	}

	query := "select n.address, m.valid, 'nft_items' as type, m.name, m.symbol, m.description, m.image, m.extra, n.index from nft_items n left join address_metadata m on n.address = m.address and m.type = 'nft_items' where n.address = ANY($1::tonaddr[]) and not n.destroyed" +
		" union all " +
		"select c.address, m.valid, 'nft_collections' as type, m.name, m.symbol, m.description, m.image, m.extra, null as index from nft_collections c left join address_metadata m on c.address = m.address and m.type = 'nft_collections' where c.address = ANY($1::tonaddr[]) and not c.destroyed" +
		" union all " +
		"select j.address, m.valid, 'jetton_masters' as type, m.name, m.symbol, m.description, m.image, m.extra, null as index from jetton_masters j left join address_metadata m on j.address = m.address and m.type = 'jetton_masters'  where j.address = ANY($1::tonaddr[]) and not j.destroyed"

	rows, err := conn.Query(ctx, query, tonaddrArrayParam(addr_list))
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}

	defer rows.Close()

	tasks := []models.BackgroundTask{}

	for rows.Next() {
		var row models.TokenInfo
		err := rows.Scan(&row.Address, &row.Valid, &row.Type, &row.Name, &row.Symbol, &row.Description, &row.Image, &row.Extra, &row.NftIndex)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		if row.Valid == nil {
			data := map[string]interface{}{
				"address": row.Address,
				"type":    row.Type,
			}
			tasks = append(tasks, models.BackgroundTask{Type: "fetch_metadata", Data: data})
			token_info_map[row.Address] = append(token_info_map[row.Address], models.TokenInfo{
				Address:  row.Address,
				Type:     row.Type,
				NftIndex: row.NftIndex,
				Indexed:  false,
			})
		} else {
			row.Indexed = true
			row = applyNsfwTransform(row)

			if _, ok := token_info_map[row.Address]; !ok {
				token_info_map[row.Address] = []models.TokenInfo{}
			}
			if *row.Valid {
				token_info_map[row.Address] = append(token_info_map[row.Address], row)
			} else {
				token_info_map[row.Address] = append(token_info_map[row.Address], models.TokenInfo{
					Address:  row.Address,
					Indexed:  true,
					Valid:    row.Valid,
					Type:     row.Type,
					NftIndex: row.NftIndex,
				})
			}
		}
	}

	metadata := models.Metadata{}
	for addr, infos := range token_info_map {
		indexed := true
		for _, info := range infos {
			indexed = indexed && info.Indexed
		}
		metadata[addr] = models.AddressMetadata{
			TokenInfo: infos,
			IsIndexed: indexed,
		}
	}

	backgroundTaskManager := services.GetBackgroundTaskManager()
	if len(tasks) > 0 && backgroundTaskManager != nil {
		backgroundTaskManager.EnqueueTasksIfPossible(tasks)
	}
	return metadata, nil
}

func (db *DbClient) queryKvrocksEnrichment(addrList []models.AccountAddress, settings models.RequestSettings) (models.AddressBook, models.Metadata, error) {
	book := models.AddressBook{}
	metadata := models.Metadata{}
	var err error
	if len(addrList) == 0 {
		return book, metadata, nil
	}
	if !settings.NoAddressBook {
		book, err = QueryAddressBookImplKvrocks(addrList, db.Kvrocks, settings)
		if err != nil {
			return nil, nil, err
		}
	}
	if !settings.NoMetadata {
		metadata, err = QueryMetadataImplKvrocks(addrList, settings, db.Kvrocks)
		if err != nil {
			return nil, nil, err
		}
	}
	return book, metadata, nil
}

func (db *DbClient) queryKvrocksAddressBook(addrList []models.AccountAddress, settings models.RequestSettings) (models.AddressBook, error) {
	if len(addrList) == 0 || settings.NoAddressBook {
		return models.AddressBook{}, nil
	}
	return QueryAddressBookImplKvrocks(addrList, db.Kvrocks, settings)
}

func (db *DbClient) QueryAddressBookByAddresses(addrList []models.AccountAddress, settings models.RequestSettings) (models.AddressBook, error) {
	if len(addrList) == 0 || settings.NoAddressBook {
		return models.AddressBook{}, nil
	}
	if db == nil {
		return nil, models.IndexError{Code: 500, Message: "address book backend is not configured"}
	}

	addrSet := make(map[models.AccountAddress]struct{}, len(addrList))
	uniqueAddrList := make([]models.AccountAddress, 0, len(addrList))
	for _, addr := range addrList {
		if addr.IsAddressNone() {
			continue
		}
		if _, ok := addrSet[addr]; ok {
			continue
		}
		addrSet[addr] = struct{}{}
		uniqueAddrList = append(uniqueAddrList, addr)
	}
	if len(uniqueAddrList) == 0 {
		return models.AddressBook{}, nil
	}

	if db.Kvrocks != nil {
		return QueryAddressBookImplKvrocks(uniqueAddrList, db.Kvrocks, settings)
	}
	if db.StatePool == nil {
		return nil, models.IndexError{Code: 500, Message: "PostgreSQL address book backend is not configured"}
	}
	conn, releaseConn, err := acquireConnForRequest(db.StatePool, settings)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer releaseConn()
	return QueryAddressBookImpl(uniqueAddrList, conn, settings)
}

func SubstituteImgproxyBaseUrl(metadata *models.Metadata, base_url string) {
	proxied_fields := []string{"_image_small", "_image_medium", "_image_big"}

	for _, addr_meta := range *metadata {
		for _, tokenInfo := range addr_meta.TokenInfo {
			if tokenInfo.Image == nil || tokenInfo.Extra == nil {
				continue
			}

			for _, field := range proxied_fields {
				if val, exists := tokenInfo.Extra[field]; exists {
					if img_url, ok := val.(string); ok && img_url != "" && strings.HasPrefix(img_url, "/") {
						if result, err := url.JoinPath(base_url, img_url); err == nil {
							tokenInfo.Extra[field] = result
						} else {
							log.Printf("Error joining imgproxy base URL with image URL: %v", err)
						}
					}
				}
			}
		}
	}
}

func QueryAddressBookImpl(addr_list []models.AccountAddress, conn *pgxpool.Conn, settings models.RequestSettings) (models.AddressBook, error) {
	if settings.UseCache {
		book, err := services.AddressInfoCacheClient.GetAddressBook(addr_list)
		if err != nil {
			log.Println("Error getting address book from cache: ", err)
		} else {
			return book, nil
		}
	}
	book := models.AddressBook{}
	quote_addr_list := []string{}
	for _, item := range addr_list {
		quote_addr_list = append(quote_addr_list, fmt.Sprintf("'%s'", item.FilterString()))
	}

	// read address book first
	book_tmp := models.AddressBook{}
	addr_list_str := strings.Join(quote_addr_list, ",")
	{
		query := fmt.Sprintf(`SELECT las.account, las.code_hash, cm.methods
							FROM latest_account_states las
							LEFT JOIN contract_methods cm ON las.code_hash = cm.code_hash
							WHERE las.account IN (%s)`, addr_list_str)
		ctx, cancel_ctx := context.WithTimeout(context.Background(), settings.Timeout)
		defer cancel_ctx()
		rows, err := conn.Query(ctx, query)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		defer rows.Close()

		for rows.Next() {
			var account models.AccountAddress
			var code_hash *models.HashType
			var methods *[]uint32
			if err := rows.Scan(&account, &code_hash, &methods); err == nil {
				addr_str := models.GetAccountAddressFriendly(account, code_hash, settings.IsTestnet)

				// detect interfaces
				var interfaces []string
				if code_hash != nil || methods != nil {
					codeHashStr := ""
					if code_hash != nil {
						codeHashStr = code_hash.String()
					}
					var methodIDs []uint32
					if methods != nil {
						methodIDs = *methods
					}
					interfaces = detect.DetectInterface(codeHashStr, methodIDs)
				}

				interfacesPtr := &interfaces
				book_tmp[account] = models.AddressBookRow{
					UserFriendly: &addr_str,
					Domain:       nil,
					Interfaces:   interfacesPtr,
				}
			} else {
				return nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
		if rows.Err() != nil {
			return nil, models.IndexError{Code: 500, Message: rows.Err().Error()}
		}
	}

	// read dns entries
	{
		query := fmt.Sprintf(`select distinct on(nft_item_owner) nft_item_owner, domain from dns_entries
			where nft_item_owner in (%s)
			and nft_item_owner = dns_wallet
			and not destroyed
			order by nft_item_owner, length(domain)`, addr_list_str)
		ctx, cancel_ctx := context.WithTimeout(context.Background(), settings.Timeout)
		defer cancel_ctx()
		rows, err := conn.Query(ctx, query)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		defer rows.Close()

		for rows.Next() {
			var account models.AccountAddress
			var domain *string
			if err := rows.Scan(&account, &domain); err == nil {
				if book_rec, ok := book_tmp[account]; ok {
					book_rec.Domain = domain
					book_tmp[account] = book_rec
				}
			} else {
				return nil, models.IndexError{Code: 500, Message: err.Error()}
			}
		}
		if rows.Err() != nil {
			return nil, models.IndexError{Code: 500, Message: rows.Err().Error()}
		}
	}

	for _, addr := range addr_list {
		if rec, ok := book_tmp[addr]; ok {
			book[addr] = rec
		} else {
			addr_str := models.GetAccountAddressFriendly(addr, nil, settings.IsTestnet)
			emptyInterfaces := []string{}
			book[addr] = models.AddressBookRow{
				UserFriendly: &addr_str,
				Domain:       nil,
				Interfaces:   &emptyInterfaces,
			}
		}
	}
	return book, nil
}

func (db *DbClient) QueryMetadata(
	address_list []string,
	settings models.RequestSettings,
) (models.Metadata, error) {
	addr_list := []models.AccountAddress{}
	for _, addr := range address_list {
		addr_loc, err := models.ParseAccountAddress(addr)
		if err == nil && addr_loc != nil {
			addr_list = append(addr_list, *addr_loc)
		}
	}
	return db.QueryMetadataByAddresses(addr_list, settings)
}

func (db *DbClient) QueryMetadataByAddresses(
	addrList []models.AccountAddress,
	settings models.RequestSettings,
) (models.Metadata, error) {
	if len(addrList) == 0 || settings.NoMetadata {
		return models.Metadata{}, nil
	}
	if db == nil {
		return nil, models.IndexError{Code: 500, Message: "metadata backend is not configured"}
	}
	if db.Kvrocks != nil {
		return QueryMetadataImplKvrocks(addrList, settings, db.Kvrocks)
	}
	if db.StatePool == nil {
		return nil, models.IndexError{Code: 500, Message: "PostgreSQL metadata backend is not configured"}
	}
	conn, releaseConn, err := acquireConnForRequest(db.StatePool, settings)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer releaseConn()
	return QueryMetadataImpl(addrList, conn, settings)
}

func (db *DbClient) QueryAddressBook(
	address_list []string,
	settings models.RequestSettings,
) (models.GenericAddressBook, error) {
	addr_list := []models.AccountAddress{}
	mapping := map[string]models.AccountAddress{}
	for _, addr := range address_list {
		addr_loc, err := models.ParseAccountAddress(addr)
		if err == nil && addr_loc != nil {
			addr_list = append(addr_list, *addr_loc)
			mapping[addr] = *addr_loc
		} else {
			mapping[addr] = ""
		}
	}
	if db.Kvrocks != nil {
		book, err := QueryAddressBookImplKvrocks(addr_list, db.Kvrocks, settings)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}

		new_addr_book := models.GenericAddressBook{}
		for k, v := range mapping {
			if vv, ok := book[v]; ok {
				new_addr_book[k] = vv
			} else {
				emptyInterfaces := []string{}
				new_addr_book[k] = models.AddressBookRow{
					UserFriendly: nil,
					Domain:       nil,
					Interfaces:   &emptyInterfaces,
				}
			}
		}
		return new_addr_book, nil
	}
	conn, releaseConn, err := acquireConnForRequest(db.StatePool, settings)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer releaseConn()
	book, err := QueryAddressBookImpl(addr_list, conn, settings)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}

	new_addr_book := models.GenericAddressBook{}
	for k, v := range mapping {
		if vv, ok := book[v]; ok {
			new_addr_book[k] = vv
		} else {
			emptyInterfaces := []string{}
			new_addr_book[k] = models.AddressBookRow{
				UserFriendly: nil,
				Domain:       nil,
				Interfaces:   &emptyInterfaces,
			}
		}
	}
	return new_addr_book, nil
}

func (db *DbClient) QueryBalanceChanges(
	req models.BalanceChangesRequest,
	settings models.RequestSettings,
) (models.BalanceChangesResult, error) {
	if req.TraceId == nil && req.ActionId == nil {
		return models.BalanceChangesResult{}, models.IndexError{Code: 400, Message: "trace_id or action_id is required"}
	}

	fc, release, err := db.historySnapshot(settings)
	if err != nil {
		return models.BalanceChangesResult{}, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()

	ctx, cancelCtx := requestContext(settings)
	defer cancelCtx()

	attempt := func(conn *pgxpool.Conn, checkSplit bool) (*BalanceChanges, bool, error) {
		var traceId models.HashType
		var actionTxHashes []models.HashType

		if req.ActionId != nil {
			var actionId models.HashType
			var actionType *string
			query := `SELECT trace_id, action_id, type, tx_hashes FROM actions WHERE action_id = $1
				AND trace_mc_seqno_end <= ` + rowdata.FinalizedMC
			args := []any{*req.ActionId}
			if req.TraceId != nil {
				query += " AND trace_id = $2"
				args = append(args, *req.TraceId)
			}
			query += " ORDER BY trace_mc_seqno_end DESC LIMIT 1"
			if e := conn.QueryRow(ctx, query, args...).Scan(&traceId, &actionId, &actionType, &actionTxHashes); e != nil {
				if errors.Is(e, pgx.ErrNoRows) {
					return nil, false, nil
				}
				return nil, false, e
			}
			// A capped trace is stored as one unknown action without transactions; it covers the whole trace.
			if len(actionTxHashes) == 0 && (actionType == nil || *actionType != "unknown" || actionId != traceId) {
				return nil, false, nil
			}
		} else {
			traceId = *req.TraceId
		}

		bounds, found, e := fetchTraceBounds(ctx, conn, traceId)
		if e != nil || !found {
			return nil, false, e
		}
		if checkSplit && bounds.mcSeqnoStart != nil && *bounds.mcSeqnoStart > 0 && fc.coldForSeqno(uint64(*bounds.mcSeqnoStart)) {
			return nil, false, nil
		}

		res, e := fc.calculateBalanceChanges(traceId, bounds, actionTxHashes, conn, settings)
		if e != nil {
			if errors.Is(e, errTraceNotFound) {
				return nil, false, nil
			}
			return nil, false, e
		}
		return res, true, nil
	}

	var (
		targetChanges *BalanceChanges
		found         bool
	)
	hotConn, hotErr := fc.hot()
	if hotErr == nil {
		targetChanges, found, hotErr = attempt(hotConn, fc.federated)
	}
	if hotErr != nil && !fc.federated {
		return models.BalanceChangesResult{}, models.IndexError{Code: 500, Message: hotErr.Error()}
	}
	if (!found || hotErr != nil) && fc.federated {
		coldConn, cerr := fc.cold()
		if cerr != nil {
			return models.BalanceChangesResult{}, models.IndexError{Code: 500, Message: cerr.Error()}
		}
		targetChanges, found, err = attempt(coldConn, false)
		if err != nil {
			return models.BalanceChangesResult{}, models.IndexError{Code: 500, Message: err.Error()}
		}
	}
	if !found {
		return models.BalanceChangesResult{}, models.IndexError{Code: 404, Message: "trace or action not found"}
	}

	jettonChanges := make(map[models.AccountAddress]map[models.AccountAddress]string, len(targetChanges.Jettons))
	for accountAddress, jettons := range targetChanges.Jettons {
		jettonChanges[accountAddress] = make(map[models.AccountAddress]string, len(jettons))
		for jetton, balance := range jettons {
			jettonChanges[accountAddress][jetton] = balance.String()
		}
	}
	return models.BalanceChangesResult{
		Ton:     targetChanges.getSummarizedBalanceChanges(),
		Fees:    targetChanges.Fees,
		Jettons: jettonChanges,
	}, nil
}
