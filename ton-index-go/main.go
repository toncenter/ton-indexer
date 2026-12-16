package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/toncenter/ton-indexer/ton-index-go/index/crud"
	"github.com/toncenter/ton-indexer/ton-index-go/index/detect"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
	"github.com/toncenter/ton-indexer/ton-index-go/index/services"

	"github.com/toncenter/ton-indexer/ton-index-go/index/emulated"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/recover"
	"github.com/gofiber/fiber/v2/middleware/redirect"
	"github.com/gofiber/swagger"
	_ "github.com/toncenter/ton-indexer/ton-index-go/docs"
	"github.com/toncenter/ton-indexer/ton-index-go/index"
)

type Settings struct {
	PgDsn             string
	PgHotDsn          string
	PgMasterDsn       string
	TaskChannelSize   int
	MaxConns          int
	MinConns          int
	MasterMaxConns    int
	Bind              string
	InstanceName      string
	Prefork           bool
	MaxThreads        int
	Debug             bool
	Request           models.RequestSettings
	ImgProxyBaseUrl   string
	UseCache          bool
	CacheServiceUrl   string
	RouterUtimeMargin int64
}

func onlyOneOf(flags ...bool) bool {
	res := 0
	for _, v := range flags {
		if v {
			res += 1
		}
	}
	return res <= 1
}

func validateDirection(direction *string) error {
	if direction == nil {
		return nil
	}
	if *direction != "in" && *direction != "out" {
		return models.IndexError{Code: 422, Message: "direction should be one of: in, out"}
	}
	return nil
}

func validateTransactionsDirection(req models.TransactionsRequest) error {
	if err := validateDirection(req.Direction); err != nil {
		return err
	}
	if req.Direction != nil && len(req.MessageHash) == 0 && req.Opcode == nil {
		return models.IndexError{Code: 422, Message: "direction can be specified only with msg_hash or opcode"}
	}
	return nil
}

var actionTypeFilterRegexp = regexp.MustCompile(`^[A-Za-z0-9_.]+$`)
var nftIndexRegexp = regexp.MustCompile(`^[0-9]+$`)

func validateActionTypeFilter(values []string, paramName string) error {
	for _, value := range values {
		if len(value) == 0 {
			continue
		}
		if !actionTypeFilterRegexp.MatchString(value) {
			return models.IndexError{Code: 422, Message: fmt.Sprintf("%s contains invalid characters", paramName)}
		}
	}
	return nil
}

func validateNFTItemIndex(values []string) error {
	for _, value := range values {
		if len(value) == 0 {
			continue
		}
		if !nftIndexRegexp.MatchString(value) {
			return models.IndexError{Code: 422, Message: "index should contain digits only"}
		}
	}
	return nil
}

var pool *crud.DbClient
var masterPool *crud.DbClient
var settings Settings
var emulatedTracesRepository *emulated.EmulatedTracesRepository

//	@title			TON Index (Go)
//	@version		1.2.6
//	@description	TON Index collects data from a full node to PostgreSQL database and provides convenient API to an indexed blockchain.
//  @query.collection.format multi

//	@securitydefinitions.apikey APIKeyHeader
//	@in		header
//	@name	X-Api-Key
//	@securitydefinitions.apikey APIKeyQuery
//	@in		query
//	@name	api_key

// @summary		Get Masterchain Info
// @description	Get first and last indexed block
// @id	api_v3_get_masterchain_info
// @tags	blockchain
// @Accept       json
// @Produce      json
// @success		200	{object}	models.MasterchainInfo
// @failure		400	{object}	models.RequestError
// @router			/api/v3/masterchainInfo [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetMasterchainInfo(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	info, err := pool.QueryMasterchainInfo(request_settings)
	if err != nil {
		return err
	}
	return c.JSON(&info)
}

// @summary Get blocks
// @description Returns blocks by specified filters.
// @id api_v3_get_blocks
// @tags blockchain
// @Accept       json
// @Produce      json
// @success		200	{object}	models.BlocksResponse
// @failure		400	{object}	models.RequestError
// @param	workchain query int32 false "Block workchain."
// @param	shard query string false "Block shard id. Must be sent with *workchain*. Example: `8000000000000000`."
// @param	seqno query int32 false "Block block seqno. Must be sent with *workchain* and *shard*."
// @param   root_hash query string false "Block root hash."
// @param   file_hash query string false "Block file hash."
// @param	mc_seqno query int32 false "Masterchain block seqno"
// @param start_utime query int32 false "Query blocks with generation UTC timestamp **after** given timestamp." minimum(0)
// @param end_utime query int32 false "Query blocks with generation UTC timestamp **before** given timestamp." minimum(0)
// @param start_lt query int64 false "Query blocks with `lt >= start_lt`." minimum(0)
// @param end_lt query int64 false "Query blocks with `lt <= end_lt`." minimum(0)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param sort query string false "Sort results by UTC timestamp." Enums(asc, desc) default(desc)
// @router			/api/v3/blocks [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetBlocks(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)

	req := models.BlocksRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	blks, err := pool.QueryBlocks(req, request_settings)
	if err != nil {
		return err
	}
	// if len(blks) == 0 {
	// 	return models.IndexError{Code: 404, Message: "blocks not found"}
	// }

	blk_resp := models.BlocksResponse{Blocks: blks}
	return c.JSON(blk_resp)
}

// @summary Get masterchain block shard state
// @description Get masterchain block shard state. Same as /api/v2/shards.
// @id api_v3_get_masterchainBlockShardState
// @tags blockchain
// @Accept       json
// @Produce      json
// @success		200	{object}	models.TransactionsResponse
// @failure		400	{object}	models.RequestError
// @param	seqno query int32 true "Masterchain block seqno."
// @router			/api/v3/masterchainBlockShardState [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetShards(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)

	req := models.ShardsRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	blks, err := pool.QueryShards(req, request_settings)
	if err != nil {
		return err
	}
	if len(blks) == 0 {
		return models.IndexError{Code: 404, Message: "blocks not found"}
	}

	blk_resp := models.BlocksResponse{Blocks: blks}
	return c.JSON(blk_resp)
}

// @summary Get masterchain block shard state
//
//	@description Returns all worchain blocks, that appeared after previous masterchain block.
//
//		 **Note:** this method is not equivalent with [/api/v2/shards](https://toncenter.com/api/v2/#/blocks/get_shards_shards_get).
//
// @id api_v3_get_masterchainBlockShards
// @tags blockchain
// @Accept       json
// @Produce      json
// @success		200	{object}	models.TransactionsResponse
// @failure		400	{object}	models.RequestError
// @param	seqno query int32 true "Masterchain block seqno."
// @param   limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param   offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @router			/api/v3/masterchainBlockShards [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetShardsDiff(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.ShardsDiffRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	blk_req := models.BlocksRequest{}
	blk_req.McSeqno = &req.Seqno
	blk_req.Limit = req.Limit
	blk_req.Offset = req.Offset

	blks, err := pool.QueryBlocks(blk_req, request_settings)
	if err != nil {
		return err
	}
	if len(blks) == 0 {
		return models.IndexError{Code: 404, Message: "blocks not found"}
	}

	blk_resp := models.BlocksResponse{Blocks: blks}
	return c.JSON(blk_resp)
}

// @summary Get transactions
// @description Get transactions by specified filter.
// @id api_v3_get_transactions
// @tags blockchain
// @Accept       json
// @Produce      json
// @success		200	{object}	models.TransactionsResponse
// @failure		400	{object}	models.RequestError
// @param	workchain query int32 false "Block workchain."
// @param	shard query string false "Block shard id. Must be sent with *workchain*. Example: `8000000000000000`."
// @param	seqno query int32 false "Block block seqno. Must be sent with *workchain* and *shard*."
// @param	mc_seqno query int32 false "Masterchain block seqno."
// @param 	account	query []string false "List of account addresses to get transactions. Can be sent in hex, base64 or base64url form." collectionFormat(multi)
// @param exclude_account query []string false "Exclude transactions on specified account addresses." collectionFormat(multi)
// @param hash query string false "Transaction hash."
// @param lt query int64 false "Transaction lt."
// @param start_utime query int32 false "Query transactions with generation UTC timestamp **after** given timestamp." minimum(0)
// @param end_utime query int32 false "Query transactions with generation UTC timestamp **before** given timestamp." minimum(0)
// @param start_lt query int64 false "Query transactions with `lt >= start_lt`." minimum(0)
// @param end_lt query int64 false "Query transactions with `lt <= end_lt`." minimum(0)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param sort query string false "Sort transactions by lt." Enums(asc, desc) default(desc)
// @router			/api/v3/transactions [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetTransactions(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.TransactionsRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if err := validateTransactionsDirection(req); err != nil {
		return err
	}
	txs, book, err := pool.QueryTransactions(req, request_settings)
	if err != nil {
		return err
	}

	txs_resp := models.TransactionsResponse{Transactions: txs, AddressBook: book}
	return c.JSON(txs_resp)
}

// @summary Get pending transactions
// @description Get pending transactions by specified filter.
// @id api_v3_get_pending_transactions
// @tags blockchain
// @Accept       json
// @Produce      json
// @success		200	{object}	models.TransactionsResponse
// @failure		400	{object}	models.RequestError
// @param 	account	query []string false "List of account addresses to get transactions. Can be sent in hex, base64 or base64url form." collectionFormat(multi)
// @param trace_id query []string false "Find transactions by trace id."
// @router			/api/v3/pendingTransactions [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetPendingTransactions(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)

	tx_req := models.PendingTransactionRequest{}

	if err := c.QueryParser(&tx_req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if len(tx_req.Account) == 0 {
		return models.IndexError{Code: 422, Message: "at least 1 account address required"}
	}

	if emulatedTracesRepository == nil {
		return models.IndexError{Code: 500, Message: "emulatedTracesRepository is not initialized"}
	}

	var emulatedContext *crud.EmulatedTracesContext
	var err error
	if tx_req.Account != nil {
		emulatedContext, err = ContextByAccount(emulatedTracesRepository,
			tx_req.Account, true, true, false)
	} else if tx_req.TraceId != nil {
		emulatedContext, err = ContextByTraces(emulatedTracesRepository, tx_req.TraceId)
	} else {
		return models.IndexError{Code: 422, Message: "only one of account, trace_id should be specified"}
	}
	if err != nil {
		return err
	}
	txs, book, err := pool.QueryPendingTransactions(request_settings, emulatedContext)
	if err != nil {
		return err
	}

	txs_resp := models.TransactionsResponse{Transactions: txs, AddressBook: book}
	return c.JSON(txs_resp)
}

// @summary Get Adjacent Transactions
// @description Get parent and/or children for specified transaction.
// @id api_v3_get_adjacent_transactions
// @tags blockchain
// @Accept       json
// @Produce      json
// @success		200	{object}	models.TransactionsResponse
// @failure		400	{object}	models.RequestError
// @param hash query string false "Transaction hash."
// @param direction query string false "Direction of message." Enums(in, out)
// @router			/api/v3/adjacentTransactions [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetAdjacentTransactions(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.AdjacentTransactionRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	txs, book, err := pool.QueryAdjacentTransactions(req, request_settings)
	if err != nil {
		return err
	}
	// if len(txs) == 0 {
	// 	return models.IndexError{Code: 404, Message: "transactions not found"}
	// }

	txs_resp := models.TransactionsResponse{Transactions: txs, AddressBook: book}
	return c.JSON(txs_resp)
}

// @summary Get transactions by Masterchain block
// @description Returns transactions from masterchain block and from all shards.
// @id api_v3_get_transactions_by_masterchain_block
// @tags blockchain
// @Accept       json
// @Produce      json
// @success		200	{object}	models.TransactionsResponse
// @failure		400	{object}	models.RequestError
// @param	seqno query int32 true "Masterchain block seqno."
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param sort query string false "Sort transactions by lt." Enums(asc, desc) default(desc)
// @router			/api/v3/transactionsByMasterchainBlock [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetTransactionsByMasterchainBlock(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.TransactionsByMasterchainSeqnoRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	tx_req := models.TransactionsRequest{
		McSeqno: &req.Seqno,
		LimitParams: models.LimitParams{
			Limit:  req.Limit,
			Offset: req.Offset,
			Sort:   req.Sort,
		},
	}
	txs, book, err := pool.QueryTransactions(tx_req, request_settings)
	if err != nil {
		return err
	}
	// if len(txs) == 0 {
	// 	return models.IndexError{Code: 404, Message: "transactions not found"}
	// }

	txs_resp := models.TransactionsResponse{Transactions: txs, AddressBook: book}
	return c.JSON(txs_resp)
}

// @summary Get transactions by message
//
//	@description Get transactions whose inbound/outbound message has the specified hash. \
//	This endpoint returns list of Transaction objectssince collisions of message hashes can occur.
//
// @id api_v3_get_transactions_by_message
// @tags blockchain
// @Accept       json
// @Produce      json
// @success		200	{object}	models.TransactionsResponse
// @failure		400	{object}	models.RequestError
// @param msg_hash query string false "Message hash. Acceptable in hex, base64 and base64url forms."
// @param body_hash query string false "Hash of message body."
// @param opcode query string false "Opcode of message in hex or signed 32-bit decimal form."
// @param direction query string false "Direction of message." Enums(in, out)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// // @param sort query string false "Sort transactions by lt." Enums(asc, desc) default(desc)
// @router			/api/v3/transactionsByMessage [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetTransactionsByMessage(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.TransactionsRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if err := validateDirection(req.Direction); err != nil {
		return err
	}
	if req.BodyHash == nil && req.MessageHash == nil && req.Opcode == nil {
		return models.IndexError{Code: 422, Message: "at least one of msg_hash, body_hash, opcode should be specified"}
	}

	txs, book, err := pool.QueryTransactions(req, request_settings)
	if err != nil {
		return err
	}
	// if len(txs) == 0 {
	// 	return models.IndexError{Code: 404, Message: "transactions not found"}
	// }

	txs_resp := models.TransactionsResponse{Transactions: txs, AddressBook: book}
	return c.JSON(txs_resp)
}

// @summary Get messages
//
//	@description Get messages by specified filters.
//
// @id api_v3_get_messages
// @tags blockchain
// @Accept       json
// @Produce      json
// @success		200	{object}	models.MessagesResponse
// @failure		400	{object}	models.RequestError
// @param msg_hash query []string false "Message hash. Acceptable in hex, base64 and base64url forms." collectionFormat(multi)
// @param body_hash query string false "Hash of message body."
// @param source query string false "The source account address. Can be sent in hex, base64 or base64url form. Use value `null` to get external messages."
// @param destination query string false "The destination account address. Can be sent in hex, base64 or base64url form. Use value `null` to get log messages."
// @param opcode query string false "Opcode of message in hex or signed 32-bit decimal form."
// @param start_utime query int32 false "Query messages with `created_at >= start_utime`." minimum(0)
// @param end_utime query int32 false "Query messages with `created_at >= start_utime`." minimum(0)
// @param start_lt query int64 false "Query messages with `created_lt >= start_lt`." minimum(0)
// @param end_lt query int64 false "Query messages with `created_lt <= end_lt`." minimum(0)
// @param direction query string false "Direction of message." Enums(in, out)
// @param exclude_externals query bool false "Exclude external messages."
// @param only_externals query bool false "Return only external messages."
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param sort query string false "Sort messages by effective LT: `created_lt` for internal/external-out messages and the receiving transaction LT for external-in messages." Enums(asc, desc) default(desc)
// @router			/api/v3/messages [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetMessages(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.MessageRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if req.LegacyMessageHash != nil && len(req.LegacyMessageHash) > 0 {
		if req.MessageHash != nil && len(req.MessageHash) > 0 {
			return models.IndexError{Code: 422, Message: "cannot use both legacy and new message hashes"}
		}
		req.MessageHash = req.LegacyMessageHash
	}
	msgs, book, metadata, err := pool.QueryMessages(req, request_settings)
	if err != nil {
		return err
	}
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)
	// if len(msgs) == 0 {
	// 	return models.IndexError{Code: 404, Message: "messages not found"}
	// }

	msgs_resp := models.MessagesResponse{Messages: msgs, AddressBook: book, Metadata: metadata}
	return c.JSON(msgs_resp)
}

// @summary Address Book
//
// @description Query address book
//
// @id api_v3_get_address_book
// @tags accounts
// @Accept json
// @Produce json
// @success 200 {object} models.GenericAddressBook
// @failure 400 {object} models.RequestError
// @param address query []string true "List of addresses in any form to get address book. Max: 1024." collectionFormat(multi)
// @router /api/v3/addressBook [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetAddressBook(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.AddressBookRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if len(req.Address) == 0 {
		return models.IndexError{Code: 422, Message: "at least 1 address required"}
	}
	book, err := pool.QueryAddressBook(req.Address, request_settings)
	if err != nil {
		return err
	}
	return c.JSON(book)
}

// @summary Metadata
//
// @description Query address metadata
//
// @id api_v3_get_metadata
// @tags accounts
// @Accept json
// @Produce json
// @success 200 {object} models.Metadata
// @failure 400 {object} models.RequestError
// @param address query []string true "List of addresses in any form to get address metadata. Max: 1024." collectionFormat(multi)
// @router /api/v3/metadata [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetMetadata(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.AddressBookRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if len(req.Address) == 0 {
		return models.IndexError{Code: 422, Message: "at least 1 address required"}
	}
	metadata, err := pool.QueryMetadata(req.Address, request_settings)
	if err != nil {
		return err
	}
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)
	return c.JSON(metadata)
}

// @summary Get Account States
//
// @description Query account states
//
// @id api_v3_get_account_states
// @tags accounts
// @Accept json
// @Produce json
// @success 200 {object} models.AccountStatesResponse
// @failure 400 {object} models.RequestError
// @param address query []string true "List of addresses in any form. Maximum 1000 addresses allowed." collectionFormat(multi)
// @param include_boc query bool false "Include code and data BOCs. Default: true" default(true)
// @router /api/v3/accountStates [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetAccountStates(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)

	req := models.AccountRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if len(req.AccountAddress) == 0 {
		return models.IndexError{Code: 422, Message: "address of account is required"}
	}
	if req.IncludeBOC == nil {
		req.IncludeBOC = new(bool)
		*req.IncludeBOC = true
	}

	res, book, metadata, err := pool.QueryAccountStates(req, request_settings)
	if err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	// if len(res) == 0 {
	// 	return index.IndexError{Code: 404, Message: "account states not found"}
	// }
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)
	now := time.Now().Unix()
	for i := range res {
		if res[i].AccountAddress != nil {
			res[i].Suspended = models.IsSuspendedAddress(*res[i].AccountAddress, now, request_settings.IsTestnet)
		}
	}

	resp := models.AccountStatesResponse{Accounts: res, AddressBook: book, Metadata: metadata}
	return c.JSON(resp)
}

// @summary Get Wallet States
//
// @description Query wallet information. `pq_keys_published` indicates whether the address has published at least one valid pair of post-quantum reserve key commitments on this network.
//
// @id api_v3_get_wallet_states
// @tags accounts
// @Accept json
// @Produce json
// @success 200 {object} models.WalletStatesResponse
// @failure 400 {object} models.RequestError
// @param address query []string true "List of addresses in any form. Maximum 1000 addresses allowed." collectionFormat(multi)
// @router /api/v3/walletStates [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetWalletStates(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.AccountRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if len(req.AccountAddress) == 0 {
		return models.IndexError{Code: 422, Message: "address of account is required"}
	}

	res, book, metadata, err := pool.QueryWalletStates(req, request_settings)
	if err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if err := pool.FillPQKeysPublished(res, request_settings); err != nil {
		return models.IndexError{Code: 500, Message: err.Error()}
	}
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)
	now := time.Now().Unix()
	for i := range res {
		res[i].Suspended = models.IsSuspendedAddress(res[i].AccountAddress, now, request_settings.IsTestnet)
	}

	resp := models.WalletStatesResponse{Wallets: res, AddressBook: book, Metadata: metadata}
	return c.JSON(resp)
}

// @summary Get DNS Records
//
// @description Query DNS records by exactly one of `wallet`, `domain`, `owner`, or `nft_item_address`.
// @description Currently .ton and .t.me DNS are supported.
// @description `owner` also matches domains the owner listed for sale; its results sort by `last_fill_up_time` (soonest expiry first) and page with `after` and `next_cursor`.
//
// @id api_v3_get_dns_records
// @tags dns
// @Accept json
// @Produce json
// @success 200 {object} models.DNSRecordsResponse
// @failure 400 {object} models.RequestError
// @param wallet query string false "Wallet address in any form. DNS records that contain this address in wallet category will be returned."
// @param domain query string false "Domain name to search for. DNS records with this exact domain name will be returned."
// @param owner query string false "Real owner address in any form, including domains listed for sale."
// @param nft_item_address query []string false "DNS NFT item addresses in any form. Max: 1000." collectionFormat(multi)
// @param after query string false "Cursor from *next_cursor* of the previous page; only with *owner*, not with *offset*."
// @param limit query int32 false "Limit number of queried rows. Use with *after* (for *owner*) or *offset* to batch read." minimum(1) maximum(1000) default(100)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read. Not allowed together with *after*." minimum(0) default(0)
// @router /api/v3/dns/records [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetDNSRecords(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.DNSRecordsRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if req.WalletAddress != nil && len(*req.WalletAddress) == 0 {
		req.WalletAddress = nil
	}
	if req.Domain != nil && len(*req.Domain) == 0 {
		req.Domain = nil
	}
	if req.Owner != nil && len(*req.Owner) == 0 {
		req.Owner = nil
	}

	hasWallet := req.WalletAddress != nil
	hasDomain := req.Domain != nil
	hasOwner := req.Owner != nil
	hasItems := len(req.NftItemAddress) > 0

	filterCount := 0
	if hasWallet {
		filterCount++
	}
	if hasDomain {
		filterCount++
	}
	if hasOwner {
		filterCount++
	}
	if hasItems {
		filterCount++
	}
	if filterCount == 0 {
		return models.IndexError{Code: 422, Message: "one of wallet, domain, owner, or nft_item_address is required"}
	}
	if filterCount > 1 {
		return models.IndexError{Code: 422, Message: "provide only one of wallet, domain, owner, or nft_item_address"}
	}

	if hasWallet && !req.WalletAddress.IsAddressStd() {
		return models.IndexError{Code: 422, Message: "invalid wallet address"}
	}
	if hasOwner && !req.Owner.IsAddressStd() {
		return models.IndexError{Code: 422, Message: "invalid owner address"}
	}
	if hasItems {
		if len(req.NftItemAddress) > 1000 {
			return models.IndexError{Code: 422, Message: "at most 1000 nft_item_address values are allowed"}
		}
		for _, addr := range req.NftItemAddress {
			if !addr.IsAddressStd() {
				return models.IndexError{Code: 422, Message: "invalid nft_item_address"}
			}
		}
	}

	if req.After != nil && *req.After != "" {
		if !hasOwner {
			return models.IndexError{Code: 422, Message: "after is only supported with owner filter"}
		}
		if req.Offset != nil && *req.Offset > 0 {
			return models.IndexError{Code: 422, Message: "use either after or offset, not both"}
		}
	}

	res, book, nextCursor, err := pool.QueryDNSRecords(req, request_settings)
	if err != nil {
		return err
	}

	resp := models.DNSRecordsResponse{Records: res, AddressBook: book, NextCursor: nextCursor}
	return c.JSON(resp)
}

// @summary Get Active DNS Auctions
//
// @description Returns active or unclaimed DNS auctions sorted by `auction_end_time` ascending.
// @description With `bidder`, only auctions where that address is the current leading bidder.
// @description Use `bidding` for open auctions and `won` for ended but unclaimed auctions.
// @description Claimed auctions are no longer returned.
// @description Ordering for *bidding* and *all* can change between pages as auctions update; prefer larger limits.
// @description Set *include_nft_items* to include NFT details. Available NFT and collection metadata is returned separately.
//
// @id api_v3_get_dns_active_auctions
// @tags dns
// @Accept json
// @Produce json
// @success 200 {object} models.DNSAuctionsResponse
// @failure 400 {object} models.RequestError
// @param bidder query string false "Address of the current leading bidder; all auctions when omitted."
// @param state query string false "Filter by auction state." Enums(all, won, bidding) default(all)
// @param include_nft_items query bool false "Include NFT item details." default(false)
// @param after query string false "Opaque pagination cursor from *next_cursor* of the previous page. Returns rows strictly after it; preferred over *offset*."
// @param limit query int32 false "Maximum rows to return." minimum(1) maximum(1000) default(100)
// @param offset query int32 false "Rows to skip. Not allowed together with *after*." minimum(0) default(0)
// @router /api/v3/dns/activeAuctions [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetDNSAuctions(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.DNSAuctionsRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if req.Bidder != nil && len(*req.Bidder) == 0 {
		req.Bidder = nil
	}
	if req.Bidder != nil && !req.Bidder.IsAddressStd() {
		return models.IndexError{Code: 422, Message: "invalid bidder address"}
	}

	switch req.State {
	case "", "all", "won", "bidding":
	default:
		return models.IndexError{Code: 422, Message: "state must be one of: all, won, bidding"}
	}

	if req.After != nil && *req.After != "" && req.Offset != nil && *req.Offset > 0 {
		return models.IndexError{Code: 422, Message: "use either after or offset, not both"}
	}

	res, book, metadata, next_cursor, err := pool.QueryDNSAuctions(req, request_settings)
	if err != nil {
		return err
	}
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)

	resp := models.DNSAuctionsResponse{Auctions: res, AddressBook: book, Metadata: metadata, NextCursor: next_cursor}
	return c.JSON(resp)
}

// @summary Get DNS Auctions by Participant
//
// @description Returns the .ton DNS auctions in which `participant` placed a bid, first bids and releases included.
// @description One row per auction, sorted by the participant's last bid there, newest first; pages with `after` and `next_cursor`.
// @description Requires Kvrocks.
//
// @id api_v3_get_dns_auctions
// @tags dns
// @Accept json
// @Produce json
// @success 200 {object} models.DNSAuctionParticipationResponse
// @failure 400 {object} models.RequestError
// @param participant query string true "Participant address in any form."
// @param after query string false "Opaque pagination cursor from *next_cursor* of the previous page."
// @param limit query int32 false "Maximum rows to return." minimum(1) maximum(1000) default(100)
// @router /api/v3/dns/auctions [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetDNSAuctionParticipation(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.DNSAuctionParticipationRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if req.Participant == nil || !req.Participant.IsAddressStd() {
		return models.IndexError{Code: 422, Message: "participant address is required"}
	}

	res, book, nextCursor, err := pool.QueryDNSAuctionParticipation(req, request_settings)
	if err != nil {
		return err
	}

	resp := models.DNSAuctionParticipationResponse{Auctions: res, AddressBook: book, NextCursor: nextCursor}
	return c.JSON(resp)
}

// @summary Get Vesting Contracts
//
// @description Get vesting contracts by specified filters
//
// @id api_v3_get_vesting_contracts
// @tags vesting
// @Accept json
// @Produce json
// @success 200 {object} models.VestingContractsResponse
// @failure 400 {object} models.RequestError
// @param contract_address query []string false "Vesting contract address in any form. Max: 1000." collectionFormat(multi)
// @param wallet_address query []string false "Wallet address to filter by owner or sender. Max: 1000." collectionFormat(multi)
// @param check_whitelist query bool false "Check if wallet address is in whitelist." default(false)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @router /api/v3/vesting [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetVestingContracts(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.VestingContractsRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	res, book, err := pool.QueryVestingContracts(req, request_settings)
	if err != nil {
		return err
	}

	resp := models.VestingContractsResponse{VestingContracts: res, AddressBook: book}
	return c.JSON(resp)
}

// @summary Get NFT collections
//
// @description Get NFT collections by specified filters
//
// @id api_v3_get_nft_collections
// @tags nfts
// @Accept json
// @Produce json
// @success 200 {object} models.NFTCollectionsResponse
// @failure 400 {object} models.RequestError
// @param collection_address query []string false "Collection address in any form. Max: 1024." collectionFormat(multi)
// @param owner_address query []string false "Address of collection owner in any form. Max: 1024." collectionFormat(multi)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @router /api/v3/nft/collections [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetNFTCollections(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.NFTCollectionRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	res, book, metadata, err := pool.QueryNFTCollections(req, request_settings)
	if err != nil {
		return err
	}
	// if len(res) == 0 {
	// 	return models.IndexError{Code: 404, Message: "nft collections not found"}
	// }
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)

	resp := models.NFTCollectionsResponse{Collections: res, AddressBook: book, Metadata: metadata}
	return c.JSON(resp)
}

// @summary Get NFT items
//
// @description Get NFT items by specified filters
//
// @id api_v3_get_nft_items
// @tags nfts
// @Accept json
// @Produce json
// @success 200 {object} models.NFTItemsResponse
// @failure 400 {object} models.RequestError
// @param address query []string false "NFT item address in any form. Max: 1000." collectionFormat(multi)
// @param owner_address query []string false "Address of NFT item owner in any form. Max: 1000." collectionFormat(multi)
// @param collection_address query []string false "Collection address in any form."
// @param index query []string false "Index of item for given collection. Max: 1000." collectionFormat(multi)
// @param include_on_sale query bool false "Include nft on sales and auctions. Used only when owner_address is passed" default(false)
// @param sort_by_last_transaction_lt query bool false "Sort NFT items by last transaction lt descending. **Warning:** results may be inconsistent during pagination with limit and offset."
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @router /api/v3/nft/items [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetNFTItems(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.NFTItemRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if len(req.CollectionAddress) > 1 && len(req.OwnerAddress) != 1 {
		return models.IndexError{Code: 422, Message: "exact one owner_address required for multiple collection_address"}
	}

	res, book, metadata, err := pool.QueryNFTItems(req, request_settings)
	if err != nil {
		return err
	}
	// if len(res) == 0 {
	// 	return models.IndexError{Code: 404, Message: "nft items not found"}
	// }
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)

	resp := models.NFTItemsResponse{Items: res, AddressBook: book, Metadata: metadata}
	return c.JSON(resp)
}

// @summary Get NFT Transfers
//
// @description Get transfers of NFT items by specified filters
//
// @id api_v3_get_nft_transfers
// @tags nfts
// @Accept json
// @Produce json
// @success 200 {object} models.NFTTransfersResponse
// @failure 400 {object} models.RequestError
// @param owner_address query []string false "Address of NFT owner in any form. Max 1000" collectionFormat(multi)
// @param item_address query []string false "Address of NFT item in any form. Max: 1000." collectionFormat(multi)
// @param collection_address query string false "Collection address in any form."
// @param direction query string false "Direction of transfer." Enums(in, out)
// @param start_utime query int32 false "Query transactions with generation UTC timestamp **after** given timestamp." minimum(0)
// @param end_utime query int32 false "Query transactions with generation UTC timestamp **before** given timestamp." minimum(0)
// @param start_lt query int64 false "Query transactions with `lt >= start_lt`." minimum(0)
// @param end_lt query int64 false "Query transactions with `lt <= end_lt`." minimum(0)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param sort query string false "Sort transactions by lt." Enums(asc, desc) default(desc)
// @router /api/v3/nft/transfers [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetNFTTransfers(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.NFTTransferRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if addr_str := c.Query("address"); len(addr_str) > 0 && req.OwnerAddress == nil {
		addr_val, err := models.ParseAccountAddress(addr_str)
		if err == nil && addr_val != nil {
			req.OwnerAddress = []models.AccountAddress{*addr_val}
		}
	}
	if req.Direction != nil && *req.Direction == "both" {
		req.Direction = nil
	}
	res, book, metadata, err := pool.QueryNFTTransfers(req, request_settings)
	if err != nil {
		return err
	}
	// if len(res) == 0 {
	// 	return models.IndexError{Code: 404, Message: "nft transfers not found"}
	// }
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)

	resp := models.NFTTransfersResponse{Transfers: res, AddressBook: book, Metadata: metadata}
	return c.JSON(resp)
}

// @summary Get NFT Sales and Auctions
// @description Get GetGems NFT sales and auctions by sale/auction contract addresses
// @id api_v3_get_nft_sales
// @tags nfts
// @Accept json
// @Produce json
// @success 200 {object} models.NFTSalesResponse
// @failure 400 {object} models.RequestError
// @param address query []string true "Sale or auction contract address in any form. Max: 1000." collectionFormat(multi)
// @router /api/v3/nft/sales [get]
// @security APIKeyHeader
// @security APIKeyQuery
func GetNFTSales(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	var sales_req models.NFTSalesRequest

	if err := c.QueryParser(&sales_req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if len(sales_req.Address) == 0 {
		return models.IndexError{Code: 422, Message: "at least 1 address required"}
	}

	if len(sales_req.Address) > 1000 {
		return models.IndexError{Code: 422, Message: "maximum 1000 addresses allowed"}
	}

	sales, book, metadata, err := pool.QueryNFTSales(sales_req, request_settings)
	if err != nil {
		return err
	}

	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)
	resp := models.NFTSalesResponse{Sales: sales, AddressBook: book, Metadata: metadata}
	return c.JSON(resp)
}

// @summary Get Top Accounts By Balance
// @description Get list of accounts sorted descending by balance.
// @id api_v3_get_top_accounts_by_balance
// @tags stats
// @Accept       json
// @Produce      json
// @success		200	{object}	[]models.AccountBalance
// @failure		400	{object}	models.RequestError
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @router			/api/v3/topAccountsByBalance [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetTopAccountsByBalance(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.TopAccountsByBalanceRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	res, err := pool.QueryTopAccountBalances(req, request_settings)
	if err != nil {
		return err
	}
	return c.JSON(res)
}

// @summary Get Jetton Masters
//
// @description Get Jetton masters by specified filters
//
// @id api_v3_get_jetton_masters
// @tags jettons
// @Accept json
// @Produce json
// @success 200 {object} models.JettonMastersResponse
// @failure 400 {object} models.RequestError
// @param address query []string false "Jetton Master address in any form. Max: 1024." collectionFormat(multi)
// @param admin_address query []string false "Address of Jetton Master's admin in any form. Max: 1024." collectionFormat(multi)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @router /api/v3/jetton/masters [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetJettonMasters(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.JettonMasterRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	res, book, metadata, err := pool.QueryJettonMasters(req, request_settings)
	if err != nil {
		return err
	}
	// if len(res) == 0 {
	// 	return models.IndexError{Code: 404, Message: "jetton masters not found"}
	// }
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)

	resp := models.JettonMastersResponse{Masters: res, AddressBook: book, Metadata: metadata}
	return c.JSON(resp)
}

// @summary Get Jetton Wallets
//
// @description Get Jetton wallets by specified filters
//
// @id api_v3_get_jetton_wallets
// @tags jettons
// @Accept json
// @Produce json
// @success 200 {object} models.JettonWalletsResponse
// @failure 400 {object} models.RequestError
// @param address query []string false "Jetton wallet address in any form. Max: 1000." collectionFormat(multi)
// @param owner_address query []string false "Address of Jetton wallet's owner in any form. Max: 1000." collectionFormat(multi)
// @param jetton_address query []string false "Jetton Master in any form."
// @param exclude_zero_balance query bool false "Exclude jetton wallets with 0 balance."
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param sort query string false "Sort jetton wallets by balance. **Warning:** results may be inconsistent during the read with limit and offset." Enums(asc, desc)
// @router /api/v3/jetton/wallets [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetJettonWallets(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.JettonWalletRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if len(req.JettonAddress) > 1 && len(req.OwnerAddress) != 1 {
		return models.IndexError{Code: 422, Message: "exact one owner_address required for multiple jetton_address"}
	}

	res, book, metadata, err := pool.QueryJettonWallets(req, request_settings)
	if err != nil {
		return err
	}
	// if len(res) == 0 {
	// 	return models.IndexError{Code: 404, Message: "jetton wallets not found"}
	// }
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)

	resp := models.JettonWalletsResponse{Wallets: res, AddressBook: book, Metadata: metadata}
	return c.JSON(resp)
}

// @summary Get Jetton Transfers
//
// @description Get Jetton transfers by specified filters
//
// @id api_v3_get_jetton_transfers
// @tags jettons
// @Accept json
// @Produce json
// @success 200 {object} models.JettonTransfersResponse
// @failure 400 {object} models.RequestError
// @param owner_address query []string false "Address of jetton wallet owner in any form. Max 1000" collectionFormat(multi)
// @param jetton_wallet query []string false "Jetton wallet address in any form. Max: 1000." collectionFormat(multi)
// @param jetton_master query string false "Jetton master address in any form."
// @param direction query string false "Direction of transfer. *Note:* applied only with owner_address." Enums(in, out)
// @param start_utime query int32 false "Query transactions with generation UTC timestamp **after** given timestamp." minimum(0)
// @param end_utime query int32 false "Query transactions with generation UTC timestamp **before** given timestamp." minimum(0)
// @param start_lt query int64 false "Query transactions with `lt >= start_lt`." minimum(0)
// @param end_lt query int64 false "Query transactions with `lt <= end_lt`." minimum(0)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param sort query string false "Sort transactions by lt." Enums(asc, desc) default(desc)
// @router /api/v3/jetton/transfers [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetJettonTransfers(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.JettonTransferRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if addr_str := c.Query("address"); len(addr_str) > 0 && req.OwnerAddress == nil {
		addr_val, err := models.ParseAccountAddress(addr_str)
		if err == nil && addr_val != nil {
			req.OwnerAddress = []models.AccountAddress{*addr_val}
		}
	}
	if req.Direction != nil && *req.Direction == "both" {
		req.Direction = nil
	}
	res, book, metadata, err := pool.QueryJettonTransfers(req, request_settings)
	if err != nil {
		return err
	}
	// if len(res) == 0 {
	// 	return models.IndexError{Code: 404, Message: "jetton transfers not found"}
	// }
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)
	resp := models.JettonTransfersResponse{Transfers: res, AddressBook: book, Metadata: metadata}
	return c.JSON(resp)
}

// @summary Get Jetton Burns
//
// @description Get Jetton burns by specified filters
//
// @id api_v3_get_jetton_burns
// @tags jettons
// @Accept json
// @Produce json
// @success 200 {object} models.JettonBurnsResponse
// @failure 400 {object} models.RequestError
// @param address query []string false "Address of jetton wallet owner in any form. Max 1000" collectionFormat(multi)
// @param jetton_wallet query []string false "Jetton wallet address in any form. Max: 1000." collectionFormat(multi)
// @param jetton_master query string false "Jetton master address in any form."
// @param start_utime query int32 false "Query transactions with generation UTC timestamp **after** given timestamp." minimum(0)
// @param end_utime query int32 false "Query transactions with generation UTC timestamp **before** given timestamp." minimum(0)
// @param start_lt query int64 false "Query transactions with `lt >= start_lt`." minimum(0)
// @param end_lt query int64 false "Query transactions with `lt <= end_lt`." minimum(0)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param sort query string false "Sort transactions by lt." Enums(asc, desc) default(desc)
// @router /api/v3/jetton/burns [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetJettonBurns(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	burn_req := models.JettonBurnRequest{}

	if err := c.QueryParser(&burn_req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if addr_str := c.Query("address"); len(addr_str) > 0 && burn_req.OwnerAddress == nil {
		addr_val, err := models.ParseAccountAddress(addr_str)
		if err == nil && addr_val != nil {
			burn_req.OwnerAddress = []models.AccountAddress{*addr_val}
		}
	}
	res, book, metadata, err := pool.QueryJettonBurns(burn_req, request_settings)
	if err != nil {
		return err
	}
	// if len(res) == 0 {
	// 	return models.IndexError{Code: 404, Message: "jetton burns not found"}
	// }
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)

	resp := models.JettonBurnsResponse{Burns: res, AddressBook: book, Metadata: metadata}
	return c.JSON(resp)
}

// @summary Get Traces
// @description Get traces by specified filter.
// @id api_v3_get_traces
// @tags actions
// @Accept       json
// @Produce      json
// @success		200	{object}	models.TracesResponse
// @failure		400	{object}	models.RequestError
// @param account query string false "List of account addresses to get transactions. Can be sent in hex, base64 or base64url form."
// @param trace_id query []string false "Find trace by trace id."
// @param tx_hash query []string false "Find trace by transaction hash."
// @param msg_hash query []string false "Find trace by message hash."
// @param mc_seqno query int32 false "Query traces that was completed in masterchain block with given seqno"
// @param start_utime query int32 false "Query traces, which was finished **after** given timestamp." minimum(0)
// @param end_utime query int32 false "Query traces, which was finished **before** given timestamp." minimum(0)
// @param start_lt query int64 false "Query traces with `end_lt >= start_lt`." minimum(0)
// @param end_lt query int64 false "Query traces with `end_lt <= end_lt`." minimum(0)
// @param include_actions query bool false "Include trace actions." default(false)
// @param supported_action_types query []string false "Supported action types"
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param sort query string false "Sort traces by lt." Enums(asc, desc) default(desc)
// @router			/api/v3/traces [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetTraces(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.TracesRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if value_str, ok := ExtractParam(c, "X-Actions-Version", ""); ok {
		req.SupportedActionTypes = []string{value_str}
	}
	if len(req.SupportedActionTypes) == 0 {
		req.SupportedActionTypes = []string{"latest"}
	}

	if !onlyOneOf(req.AccountAddress != nil, req.TraceId != nil, len(req.TransactionHash) > 0, len(req.MessageHash) > 0) {
		return models.IndexError{Code: 422, Message: "only one of account, trace_id, tx_hash, msg_hash should be specified"}
	}

	if c.Path() == "/api/v3/events" {
		req.IncludeActions = true
	}
	req.SupportedActionTypes = models.ExpandActionTypeShortcuts(req.SupportedActionTypes)

	res, book, metadata, err := pool.QueryTraces(req, request_settings)
	if err != nil {
		return err
	}
	// if len(txs) == 0 {
	// 	return models.IndexError{Code: 404, Message: "transactions not found"}
	// }
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)

	if c.Path() == "/api/v3/events" {
		txs_resp := models.DeprecatedEventsResponse{Events: res, AddressBook: book, Metadata: metadata}
		return c.JSON(txs_resp)
	}
	txs_resp := models.TracesResponse{Traces: res, AddressBook: book, Metadata: metadata}
	return c.JSON(txs_resp)
}

// @summary Get Pending Traces
// @description Get traces by specified filter.
// @id api_v3_get_pending_traces
// @tags actions
// @Accept       json
// @Produce      json
// @success		200	{object}	models.TracesResponse
// @failure		400	{object}	models.RequestError
// @param account query string false "List of account addresses to get transactions. Can be sent in hex, base64 or base64url form."
// @param ext_msg_hash query []string false "Find trace by external hash"
// @router			/api/v3/pendingTraces [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetPendingTraces(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.PendingTracesRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if req.AccountAddress == nil && len(req.ExtMsgHash) == 0 {
		return models.IndexError{Code: 422, Message: "account or ext_msg_hash should be specified"}
	}

	if value_str, ok := ExtractParam(c, "X-Actions-Version", ""); ok {
		req.SupportedActionTypes = []string{value_str}
	}
	if len(req.SupportedActionTypes) == 0 {
		req.SupportedActionTypes = []string{"latest"}
	}

	if emulatedTracesRepository == nil {
		return models.IndexError{Code: 500, Message: "emulatedTracesRepository is not initialized"}
	}

	var emulatedContext *crud.EmulatedTracesContext
	var err error
	if req.AccountAddress != nil {
		emulatedContext, err = ContextByAccount(emulatedTracesRepository,
			[]models.AccountAddress{*req.AccountAddress}, false, false, false)
	} else if len(req.ExtMsgHash) > 0 {
		emulatedContext, err = ContextByExtMsgHash(emulatedTracesRepository, req.ExtMsgHash)
	} else {
		return models.IndexError{Code: 422, Message: "only one of account, trace_id should be specified"}
	}
	if err != nil {
		return err
	}
	req.SupportedActionTypes = models.ExpandActionTypeShortcuts(req.SupportedActionTypes)
	res, book, metadata, err := pool.QueryPendingTraces(request_settings, emulatedContext, req)
	if err != nil {
		return err
	}

	txs_resp := models.TracesResponse{Traces: res, AddressBook: book, Metadata: metadata}
	return c.JSON(txs_resp)
}

// @summary Get Actions
// @description Get actions by specified filter.
// @id api_v3_get_actions
// @tags actions
// @Accept       json
// @Produce      json
// @success		200	{object}	models.ActionsResponse
// @failure		400	{object}	models.RequestError
// @param account query string false "List of account addresses to get actions. Can be sent in hex, base64 or base64url form."
// @param tx_hash query []string false "Find actions by transaction hash."
// @param msg_hash query []string false "Find actions by message hash."
// @param action_id	query []string false "Find actions by the action_id." collectionFormat(multi)
// @param trace_id	query []string false "Find actions by the trace_id." collectionFormat(multi)
// @param mc_seqno query int32 false "Query actions of traces which was completed in masterchain block with given seqno"
// @param start_utime query int32 false "Query actions for traces with `trace_end_utime >= start_utime`." minimum(0)
// @param end_utime query int32 false "Query actions for traces with `trace_end_utime <= end_utime`." minimum(0)
// @param start_lt query int64 false "Query actions for traces with `trace_end_lt >= start_lt`." minimum(0)
// @param end_lt query int64 false "Query actions for traces with `trace_end_lt <= end_lt`." minimum(0)
// @param action_type query []string false "Include action types." Enums(call_contract, contract_deploy, ton_transfer, auction_bid, change_dns, dex_deposit_liquidity, dex_withdraw_liquidity, delete_dns, renew_dns, election_deposit, election_recover, jetton_burn, jetton_swap, jetton_transfer, jetton_mint, nft_mint, tick_tock, stake_deposit, stake_withdrawal, stake_withdrawal_request, subscribe, unsubscribe)
// @param exclude_action_type query []string false "Exclude action types." Enums(call_contract, contract_deploy, ton_transfer, auction_bid, change_dns, dex_deposit_liquidity, dex_withdraw_liquidity, delete_dns, renew_dns, election_deposit, election_recover, jetton_burn, jetton_swap, jetton_transfer, jetton_mint, nft_mint, tick_tock, stake_deposit, stake_withdrawal, stake_withdrawal_request, subscribe, unsubscribe)
// @param supported_action_types query []string false "Supported action types"
// @param include_accounts query bool false "Include accounts array for each action in response." default(false)
// @param include_transactions query bool false "Include `transactions_full` array with detailed transaction data for each action in response." default(false)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1000) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param cursor query string false "Continue after the page that returned this `next_cursor`. Send the same filters and sort; not combined with *offset*."
// @param sort query string false "Sort actions by lt." Enums(asc, desc) default(desc)
// @router			/api/v3/actions [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetActions(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	act_req := models.ActionRequest{}

	if err := c.QueryParser(&act_req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if err := validateActionTypeFilter(act_req.IncludeActionTypes, "action_type"); err != nil {
		return err
	}
	if err := validateActionTypeFilter(act_req.ExcludeActionTypes, "exclude_action_type"); err != nil {
		return err
	}

	if value_str, ok := ExtractParam(c, "X-Actions-Version", ""); ok {
		act_req.SupportedActionTypes = []string{value_str}
	}

	res, book, metadata, nextCursor, err := pool.QueryActionsV2(act_req, request_settings)
	if err != nil {
		return err
	}
	// if len(res) == 0 {
	// 	return models.IndexError{Code: 404, Message: "actions not found"}
	// }
	crud.SubstituteImgproxyBaseUrl(&metadata, settings.ImgProxyBaseUrl)

	resp := models.ActionsResponse{Actions: res, AddressBook: book, Metadata: metadata, NextCursor: nextCursor}
	return c.Status(200).JSON(resp)
}

// @summary Get Pending Actions
// @description Get actions by specified filter.
// @id api_v3_get_pending_actions
// @tags actions
// @Accept       json
// @Produce      json
// @success		200	{object}	models.ActionsResponse
// @failure		400	{object}	models.RequestError
// @param account query string false "List of account addresses to get actions. Can be sent in hex, base64 or base64url form."
// @param ext_msg_hash query []string false "Find actions by trace external hash"
// @param supported_action_types query []string false "Supported action types"
// @param include_transactions query bool false "Include `transactions_full` array with detailed transaction data for each action in response." default(false)
// @router			/api/v3/pendingActions [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetPendingActions(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	act_req := models.PendingActionsRequest{}

	if err := c.QueryParser(&act_req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if value_str, ok := ExtractParam(c, "X-Actions-Version", ""); ok {
		act_req.SupportedActionTypes = []string{value_str}
	}

	if len(act_req.SupportedActionTypes) == 0 {
		act_req.SupportedActionTypes = []string{"latest"}
	}

	if emulatedTracesRepository == nil {
		return models.IndexError{Code: 500, Message: "emulatedTracesRepository is not initialized"}
	}

	var emulatedContext *crud.EmulatedTracesContext
	var err error
	if act_req.AccountAddress != nil {
		emulatedContext, err = ActionContextByAccount(emulatedTracesRepository,
			[]models.AccountAddress{*act_req.AccountAddress})
		if err != nil {
			return err
		}
	} else if len(act_req.ExtMsgHash) > 0 {
		emulatedContext, err = ContextByExtMsgHash(emulatedTracesRepository, act_req.ExtMsgHash)
		if err != nil {
			return err
		}
	} else {
		return models.IndexError{Code: 422, Message: "account or ext_msg_hash should be specified"}
	}
	act_req.SupportedActionTypes = models.ExpandActionTypeShortcuts(act_req.SupportedActionTypes)
	res, book, metadata, err := pool.QueryPendingActions(request_settings, emulatedContext, act_req)
	if err != nil {
		return err
	}

	resp := models.ActionsResponse{Actions: res, AddressBook: book, Metadata: metadata}
	return c.Status(200).JSON(resp)
}

// @summary Get Multisigs
//
// @description Get multisig contracts by specified filters with associated orders
//
// @id api_v3_get_multisig_wallets
// @tags multisig
// @Accept json
// @Produce json
// @success 200 {object} models.MultisigResponse
// @failure 400 {object} models.RequestError
// @param address query []string false "Multisig contract address in any form. Max: 1024." collectionFormat(multi)
// @param wallet_address query []string false "Address of signer or proposer wallet in any form. Max: 1024." collectionFormat(multi)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1024) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param sort query string false "Sort multisigs by last_transaction_lt." Enums(asc, desc) default(desc)
// @param include_orders query bool false "Gather multisig orders" default(true)
// @router /api/v3/multisig/wallets [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetMultisigs(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.MultisigRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if len(req.Address) == 0 && len(req.WalletAddress) == 0 {
		return models.IndexError{Code: 422, Message: "At least one of address or wallet_address should be specified"}
	}

	res, book, err := pool.QueryMultisigs(req, request_settings)
	if err != nil {
		return err
	}

	resp := models.MultisigResponse{Multisigs: res, AddressBook: book}
	return c.JSON(resp)
}

// @summary Get Multisig Orders
//
// @description Get multisig orders by specified filters
//
// @id api_v3_get_multisig_orders
// @tags multisig
// @Accept json
// @Produce json
// @success 200 {object} models.MultisigOrderResponse
// @failure 400 {object} models.RequestError
// @param address query []string false "Order address in any form. Max: 1024." collectionFormat(multi)
// @param multisig_address query []string false "Address of corresponding multisig. Max: 1024." collectionFormat(multi)
// @param parse_actions query bool false "Parser order actions" default(false)
// @param limit query int32 false "Limit number of queried rows. Use with *offset* to batch read." minimum(1) maximum(1024) default(10)
// @param offset query int32 false "Skip first N rows. Use with *limit* to batch read." minimum(0) default(0)
// @param sort query string false "Sort orders by last_transaction_lt." Enums(asc, desc) default(desc)
// @router /api/v3/multisig/orders [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetMultisigOrders(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.MultisigOrderRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if len(req.Address) == 0 && len(req.MultisigAddress) == 0 {
		return models.IndexError{Code: 422, Message: "At least one of address or multisig_address should be specified"}
	}

	res, book, err := pool.QueryMultisigOrders(req, request_settings)
	if err != nil {
		return err
	}

	resp := models.MultisigOrderResponse{Orders: res, AddressBook: book}
	return c.JSON(resp)
}

// @summary Get Wallet Information
//
// @description Get wallet smart contract information. The following wallets are supported: `v1r1`, `v1r2`, `v1r3`, `v2r1`, `v2r2`, `v3r1`, `v3r2`, `v4r1`, `v4r2`, `v5beta`, `v5r1`, `tg-wallet`. In case the account is not a wallet error code 409 is returned.
//
// @id api_v3_get_wallet_information
// @tags api/v2
// @Accept json
// @Produce json
// @success 200 {object} models.V2WalletInformation
// @failure 400 {object} models.RequestError
// @param address query string true "Account address in any form."
// @param use_v2 query bool false "Use method from api/v2. Not recommended" default(true)
// @router /api/v3/walletInformation [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetV2WalletInformation(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	var acc_req models.V2AccountRequest
	if err := c.QueryParser(&acc_req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if acc_req.UseV2 == nil {
		acc_req.UseV2 = new(bool)
		*acc_req.UseV2 = false // change it to true to use v2 proxied method as default
	}

	if !acc_req.AccountAddress.IsAddressStd() {
		return models.IndexError{Code: 401, Message: "address of account is required"}
	}

	use_v2 := false
	use_fallback := false
	if acc_req.UseV2 != nil {
		use_v2 = *acc_req.UseV2
	}
	var res *models.V2WalletInformation
	if !use_v2 {
		account_req := models.AccountRequest{AccountAddress: []models.AccountAddress{acc_req.AccountAddress}}
		loc, _, _, err := pool.QueryWalletStates(account_req, request_settings)
		if err != nil {
			return err
		}
		if len(loc) == 0 {
			res = new(models.V2WalletInformation)
			res.Balance = "0"
			res.LastTransactionHash = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
			res.LastTransactionLt = "0"
			res.Status = "uninit"
		} else {
			info, err := models.WalletInformationFromV3(loc[0])
			if err != nil {
				// use_fallback = true
				return err
			} else if info == nil {
				// use_fallback = true
				return models.IndexError{Code: 409, Message: "not a wallet"}
			} else {
				res = info
			}
		}
	}

	if use_v2 || use_fallback {
		loc, err := index.GetV2WalletInformation(acc_req, request_settings)
		if err != nil {
			return err
		}
		res = loc
	}

	res.Suspended = models.IsSuspendedAddress(acc_req.AccountAddress, time.Now().Unix(), request_settings.IsTestnet)
	return c.Status(200).JSON(res)
}

// @summary Get Address Information
//
// @description Get smart contract information.
//
// @id api_v3_get_v2_addressInformation
// @tags api/v2
// @Accept json
// @Produce json
// @success 200 {object} models.V2AddressInformation
// @failure 400 {object} models.RequestError
// @param address query string true "Account address in any form."
// @param use_v2 query bool false "Use method from api/v2. Not recommended" default(true)
// @router /api/v3/addressInformation [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetV2AddressInformation(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	var acc_req models.V2AccountRequest
	if err := c.QueryParser(&acc_req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if acc_req.UseV2 == nil {
		acc_req.UseV2 = new(bool)
		*acc_req.UseV2 = false // change it to true to use v2 proxied method as default
	}
	if !acc_req.AccountAddress.IsAddressStd() {
		return models.IndexError{Code: 401, Message: "address of account is required"}
	}

	var res *models.V2AddressInformation
	if acc_req.UseV2 == nil || *acc_req.UseV2 {
		loc, err := index.GetV2AddressInformation(acc_req, request_settings)
		if err != nil {
			return err
		}
		res = loc
	} else {
		account_req := models.AccountRequest{AccountAddress: []models.AccountAddress{acc_req.AccountAddress}}
		loc, _, _, err := pool.QueryAccountStates(account_req, request_settings)
		if err != nil {
			return err
		}
		if len(loc) == 0 {
			res = new(models.V2AddressInformation)
			res.Balance = "0"
			res.LastTransactionHash = new(string)
			*res.LastTransactionHash = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
			res.LastTransactionLt = new(string)
			*res.LastTransactionLt = "0"
			res.Status = "uninit"
		} else {
			info, err := models.AddressInformationFromV3(loc[0])
			if err != nil {
				return err
			}
			res = info
		}
	}

	res.Suspended = models.IsSuspendedAddress(acc_req.AccountAddress, time.Now().Unix(), request_settings.IsTestnet)
	return c.Status(200).JSON(res)
}

// @summary Send Message
//
// @description Send an external message to the TON network.
//
// @id api_v3_post_v2_message
// @tags api/v2
// @Accept json
// @Produce json
// @success 200 {object} models.V2SendMessageResult
// @failure 400 {object} models.RequestError
// @param boc body models.V2SendMessageRequest true "Message in boc base64 format."
// @router /api/v3/message [post]
// @security		APIKeyHeader
// @security		APIKeyQuery
func PostV2SendMessage(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	var req models.V2SendMessageRequest
	if err := c.BodyParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if len(req.BOC) == 0 {
		return models.IndexError{Code: 401, Message: "boc is required"}
	}

	res, err := index.PostMessage(req, request_settings)
	if err != nil {
		return err
	}

	return c.Status(200).JSON(res)
}

// @summary Estimate Fee
//
// @description Estimate fees required for query processing. Fields body, init-code and init-data accepted in serialized format (b64-encoded).
//
// @id api_v3_post_v2_estimate_fee
// @tags api/v2
// @Accept json
// @Produce json
// @success 200 {object} models.V2EstimateFeeResult
// @failure 400 {object} models.RequestError
// @param request body models.V2EstimateFeeRequest true "Estimate fee request."
// @router /api/v3/estimateFee [post]
// @security		APIKeyHeader
// @security		APIKeyQuery
func PostV2EstimateFee(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	var req models.V2EstimateFeeRequest
	if err := c.BodyParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	res, err := index.PostEstimateFee(req, request_settings)
	if err != nil {
		return err
	}

	return c.Status(200).JSON(res)
}

// @summary Run Get-Method
// @description Run get method of smart contract. Stack supports only `num`, `cell` and `slice` types:
// @description ```
// @description [
// @description 	{
// @description 		"type": "num",
// @description 		"value": "0x12a"
// @description 	},
// @description 	{
// @description 		"type": "cell",
// @description 		"value": "te6..." // base64 encoded boc with cell
// @description 	},
// @description 	{
// @description 		"type": "slice",
// @description 		"value": "te6..." // base64 encoded boc with slice
// @description 	}
// @description ]
// @description ```
//
// @id api_v3_post_v2_rungetmethod
// @tags api/v2
// @Accept json
// @Produce json
// @success 200 {object} models.V2RunGetMethodRequest
// @failure 400 {object} models.RequestError
// @param request body models.V2RunGetMethodRequest true "Run Get-method request"
// @router /api/v3/runGetMethod [post]
// @security		APIKeyHeader
// @security		APIKeyQuery
func PostV2RunGetMethod(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	var req models.V2RunGetMethodRequest
	if err := c.BodyParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if !req.Address.IsAddressStd() {
		return models.IndexError{Code: 401, Message: "address is required"}
	}

	if len(req.Method) == 0 {
		return models.IndexError{Code: 401, Message: "method is required"}
	}

	res, err := index.PostRunGetMethod(req, request_settings)
	if err != nil {
		return err
	}

	return c.Status(200).JSON(res)
}

// // @summary Test method
// //
// //	@description Test method
// //
// // @id api_v3_get_test_method
// // @tags _debug
// // @Accept       json
// // @Produce      json
// // @success		200	{object}	models.MessagesResponse
// // @failure		400	{object}	models.RequestError
// // @param my_hash query []string false "Hash" collectionFormat(multi)
// // @param my_addr query []string false "Address" collectionFormat(multi)
// // @param my_shard query []string false "ShardId" collectionFormat(multi)
// // @router			/api/v3/__testMethod [get]
// // @security		APIKeyHeader
// // @security		APIKeyQuery
func GetTestMethod(c *fiber.Ctx) error {
	var test_req models.TestRequest
	if err := c.QueryParser(&test_req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	return c.Status(200).JSON(test_req)
}

func GetBalanceChanges(c *fiber.Ctx) error {
	request_settings := GetRequestSettings(c, &settings)
	req := models.BalanceChangesRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	res, err := pool.QueryBalanceChanges(req, request_settings)
	if err != nil {
		return err
	}
	return c.Status(200).JSON(res)
}

// @summary Decode Opcodes and Bodies
// @description Decode opcodes and message bodies. Opcodes can be in hex (with or without 0x prefix) or decimal format. Bodies should be in base64 or hex format.
// @id api_v3_get_decode
// @tags utils
// @Accept       json
// @Produce      json
// @success		200	{object}	models.DecodeResponse
// @failure		400	{object}	models.RequestError
// @param opcodes query []string false "List of opcodes to decode (hex or decimal)" collectionFormat(multi)
// @param bodies query []string false "List of message bodies to decode (base64 or hex)" collectionFormat(multi)
// @router			/api/v3/decode [get]
// @security		APIKeyHeader
// @security		APIKeyQuery
func GetDecode(c *fiber.Ctx) error {
	var req models.DecodeRequest
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if len(req.Opcodes) > 1000 {
		return models.IndexError{Code: 422, Message: "opcodes list exceeds maximum length of 1000"}
	}
	if len(req.Bodies) > 1000 {
		return models.IndexError{Code: 422, Message: "bodies list exceeds maximum length of 1000"}
	}

	return processDecode(c, req)
}

// @summary Decode Opcodes and Bodies
// @description Decode opcodes and message bodies. Opcodes can be in hex (with or without 0x prefix) or decimal format. Bodies should be in base64 or hex format. Use POST method for long parameters that may be truncated in GET requests.
// @id api_v3_post_decode
// @tags utils
// @Accept       json
// @Produce      json
// @success		200	{object}	models.DecodeResponse
// @failure		400	{object}	models.RequestError
// @param request body models.DecodeRequest true "Decode request"
// @router			/api/v3/decode [post]
// @security		APIKeyHeader
// @security		APIKeyQuery
func PostDecode(c *fiber.Ctx) error {
	var req models.DecodeRequest
	if err := c.BodyParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}

	if len(req.Opcodes) > 1000 {
		return models.IndexError{Code: 422, Message: "opcodes list exceeds maximum length of 1000"}
	}
	if len(req.Bodies) > 1000 {
		return models.IndexError{Code: 422, Message: "bodies list exceeds maximum length of 1000"}
	}

	return processDecode(c, req)
}

func processDecode(c *fiber.Ctx, req models.DecodeRequest) error {
	// parse opcodes from strings to uint32
	opcodes := make([]uint32, len(req.Opcodes))
	for i, opcodeStr := range req.Opcodes {
		opcodeStr = strings.TrimPrefix(opcodeStr, "0x")
		var opcode uint64
		var err error
		// try hex first
		if opcode, err = strconv.ParseUint(opcodeStr, 16, 32); err != nil {
			// try decimal
			if opcode, err = strconv.ParseUint(opcodeStr, 10, 32); err != nil {
				// try signed decimal
				if signedOpcode, err2 := strconv.ParseInt(opcodeStr, 10, 32); err2 == nil {
					opcodes[i] = uint32(signedOpcode)
					continue
				}
				return models.IndexError{Code: 422, Message: fmt.Sprintf("invalid opcode format at index %d: %s", i, opcodeStr)}
			}
		}
		opcodes[i] = uint32(opcode)
	}

	// bodies are already strings, just pass them through
	bodies := req.Bodies

	// call marker request
	decodedOpcodes, decodedBodies, err := detect.MarkerRequest(opcodes, bodies)
	if err != nil {
		return models.IndexError{Code: 500, Message: fmt.Sprintf("marker request failed: %v", err)}
	}

	// prepare response
	response := models.DecodeResponse{
		Opcodes: make([]string, len(decodedOpcodes)),
		Bodies:  make([]map[string]interface{}, len(decodedBodies)),
	}

	// fill opcodes, keep unknown as is
	copy(response.Opcodes, decodedOpcodes)

	// parse bodies json
	for i, decoded := range decodedBodies {
		if strings.HasPrefix(decoded, "unknown") {
			response.Bodies[i] = map[string]interface{}{"error": decoded}
		} else {
			var bodyMap map[string]interface{}
			if err := json.Unmarshal([]byte(decoded), &bodyMap); err != nil {
				response.Bodies[i] = map[string]interface{}{"failed_to_decode_json": decoded}
			} else {
				response.Bodies[i] = bodyMap
			}
		}
	}

	return c.Status(200).JSON(response)
}

func HealthCheck(c *fiber.Ctx) error {
	return c.Status(200).SendString("OK")
}

func ExtractParam(ctx *fiber.Ctx, header string, query string) (string, bool) {
	if val := ctx.GetReqHeaders()[header]; len(val) > 0 {
		return val[0], true
	}
	if val, ok := ctx.Queries()[query]; len(query) > 0 && ok {
		return val, true
	}
	return ``, false
}

func GetRequestSettings(c *fiber.Ctx, settings *Settings) models.RequestSettings {
	request_settings := settings.Request
	if value_str, ok := ExtractParam(c, "X-Debug-Request", "x_debug_request"); ok {
		if value, err := strconv.ParseBool(value_str); err == nil {
			request_settings.DebugRequest = value
		}
	}
	if value_str, ok := ExtractParam(c, "X-Timeout", "x_timeout"); ok {
		if value, err := strconv.ParseInt(value_str, 10, 32); err == nil {
			value = min(value, 3000)
			request_settings.Timeout = time.Duration(value) * time.Millisecond
		}
	}
	if value_str, ok := ExtractParam(c, "X-No-Address-Book", "x_no_address_book"); ok {
		if value, err := strconv.ParseBool(value_str); err == nil {
			request_settings.NoAddressBook = value
		}
	}
	if value_str, ok := ExtractParam(c, "X-No-Metadata", "x_no_metadata"); ok {
		if value, err := strconv.ParseBool(value_str); err == nil {
			request_settings.NoMetadata = value
		}
	}
	request_settings.UseCache = settings.UseCache
	return request_settings
}

func ErrorHandlerFunc(ctx *fiber.Ctx, err error) error {
	api_key, _ := ExtractParam(ctx, "X-Api-Key", "api_key")
	ip := ctx.IP()
	if ips := ctx.IPs(); len(ips) > 0 {
		ip = ips[0]
	}

	switch e := err.(type) {
	case models.IndexError:
		if e.Code != 404 && e.Code != 409 {
			err_msg := err.Error()
			err_msg = strings.ReplaceAll(err_msg, "\n", "\\n")
			log.Printf("Code: %d Path: %s IP: %s API Key: %s Queries: %v Body: %s Error: %s",
				e.Code, ctx.Path(), ip, api_key, ctx.Queries(), string(ctx.Body()), err_msg)
		}
		return ctx.Status(e.Code).JSON(e)
	default:
		var fiberErr *fiber.Error
		if errors.As(err, &fiberErr) && fiberErr != nil {
			if fiberErr.Code != fiber.StatusNotFound && fiberErr.Code != fiber.StatusMethodNotAllowed {
				err_msg := strings.ReplaceAll(fiberErr.Message, "\n", "\\n")
				log.Printf("Code: %d Path: %s IP: %s API Key: %s Queries: %v Body: %s Error: %s",
					fiberErr.Code, ctx.Path(), ip, api_key, ctx.Queries(), string(ctx.Body()), err_msg)
			}
			return ctx.Status(fiberErr.Code).JSON(models.IndexError{Code: fiberErr.Code, Message: fiberErr.Message})
		}
		log.Printf("Path: %s IP: %s API Key: %s Queries: %v Body: %s Error: %s", ctx.Path(), ip, api_key, ctx.Queries(), string(ctx.Body()), err.Error())
		resp := map[string]string{}
		resp["error"] = fmt.Sprintf("internal server error: %s", err.Error())
		return ctx.Status(fiber.StatusInternalServerError).JSON(resp)
	}
}

func ContextByAccount(repository *emulated.EmulatedTracesRepository, accounts []models.AccountAddress,
	emulated_only bool, filter_transactions bool, use_action_index bool) (
	*crud.EmulatedTracesContext, error) {

	if len(accounts) == 0 {
		return crud.NewEmptyContext(emulated_only), nil
	}
	emulated_context := crud.NewEmptyContext(emulated_only)
	var trace_ids []string
	for _, account := range accounts {

		var ids []string
		var err error
		if use_action_index {
			ids, err = repository.GetTraceIdsByAccount("_aai:" + account.String())
		} else {
			ids, err = repository.GetTraceIdsByAccount(account.String())
		}
		if err != nil {
			return nil, err
		}
		if ids != nil {
			trace_ids = append(trace_ids, ids...)
		}
	}
	raw_traces, err := repository.LoadRawTraces(trace_ids)
	if err != nil {
		return nil, err
	}
	err = emulated_context.FillFromRawData(raw_traces)
	if err != nil {
		return nil, err
	}
	if filter_transactions {
		err = emulated_context.FilterTransactionsByAccounts(accounts)
		if err != nil {
			return nil, err
		}
	}

	return emulated_context, err
}

func ActionContextByAccount(repository *emulated.EmulatedTracesRepository, accounts []models.AccountAddress) (
	*crud.EmulatedTracesContext, error) {
	if len(accounts) == 0 {
		return crud.NewEmptyContext(false), nil
	}
	emulated_context := crud.NewEmptyContext(false)
	actions := make(map[string][]string)
	trace_ids := make([]string, 0)
	for _, account := range accounts {
		res, err := repository.GetActionIdsByAccount(account.String())
		if err != nil {
			return nil, err
		}
		for k, v := range res {
			trace_ids = append(trace_ids, k)
			actions[k] = v
		}
	}
	raw_traces, err := repository.LoadRawTraces(trace_ids)
	if err != nil {
		return nil, err
	}
	err = emulated_context.FillFromRawData(raw_traces)
	if err != nil {
		return nil, err
	}
	emulated_context.FilterTraceActions(actions)
	return emulated_context, nil
}

func ContextByTraces(repository *emulated.EmulatedTracesRepository, trace_ids []models.HashType) (
	*crud.EmulatedTracesContext, error) {
	uniqueKeys := prepareHashes(trace_ids)
	if len(uniqueKeys) == 0 {
		return crud.NewEmptyContext(false), nil
	}
	raw_traces, err := repository.LoadRawTraces(uniqueKeys)
	if err != nil {
		return nil, err
	}
	emulated_context := crud.NewEmptyContext(false)
	err = emulated_context.FillFromRawData(raw_traces)
	return emulated_context, err
}

func ContextByExtMsgHash(repository *emulated.EmulatedTracesRepository, ext_msg_hashes []models.HashType) (
	*crud.EmulatedTracesContext, error) {
	uniqueKeys := prepareHashes(ext_msg_hashes)
	if len(uniqueKeys) == 0 {
		return crud.NewEmptyContext(false), nil
	}
	raw_traces, err := repository.LoadRawTracesByExtMsg(uniqueKeys)
	if err != nil {
		return nil, err
	}
	emulated_context := crud.NewEmptyContext(false)
	err = emulated_context.FillFromRawData(raw_traces)
	return emulated_context, err
}

func prepareHashes(hashes []models.HashType) []string {
	if len(hashes) == 0 {
		return nil
	}
	keys := make(map[string]struct{})
	for _, trace_id := range hashes {
		var trace_id_base64 string
		_, err := base64.StdEncoding.DecodeString(trace_id.String())
		if err != nil {
			b, err := hex.DecodeString(trace_id.String())
			if err != nil {
				log.Printf("Error decoding trace id: %s", err.Error())
				continue
			}
			trace_id_base64 = base64.StdEncoding.EncodeToString(b)
		} else {
			trace_id_base64 = trace_id.String()
		}
		keys[trace_id_base64] = struct{}{}
	}
	uniqueKeys := make([]string, 0, len(keys))
	for key := range keys {
		uniqueKeys = append(uniqueKeys, key)
	}
	return uniqueKeys
}

func parseStakingUtimeFilter(c *fiber.Ctx) (models.UtimeParams, error) {
	utimeReq := models.UtimeParams{}
	if err := c.QueryParser(&utimeReq); err != nil {
		return utimeReq, models.IndexError{Code: 422, Message: err.Error()}
	}
	if utimeReq.StartUtime != nil && utimeReq.EndUtime != nil && *utimeReq.StartUtime > *utimeReq.EndUtime {
		return utimeReq, models.IndexError{Code: 422, Message: "start_utime must be less than or equal to end_utime"}
	}
	return utimeReq, nil
}

// GetNominatorPool godoc
// @summary Get nominator pool
// @tags staking
// @id getNominatorPool
// @param pool query string true "Pool address in any form"
// @produce json
// @success 200 {object} models.NominatorPoolInfo
// @failure 400 {object} models.IndexError
// @failure 404 {object} models.IndexError
// @failure 422 {object} models.IndexError
// @failure 500 {object} models.IndexError
// @router /api/v3/staking/nominatorPools/pool [get]
func GetNominatorPool(c *fiber.Ctx) error {
	requestSettings := GetRequestSettings(c, &settings)
	req := models.NominatorPoolRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if req.Pool == nil {
		return models.IndexError{Code: 422, Message: "pool parameter is required"}
	}
	poolInfo, err := pool.GetPool(string(*req.Pool), requestSettings)
	if err != nil {
		return err
	}
	addrList := []models.AccountAddress{*req.Pool, poolInfo.ValidatorAddress}
	for _, nominator := range poolInfo.ActiveNominators {
		addr, err := models.ParseAccountAddress(nominator.Address)
		if err == nil && addr != nil {
			addrList = append(addrList, *addr)
		}
	}
	book, err := pool.QueryAddressBookByAddresses(addrList, requestSettings)
	if err != nil {
		return err
	}
	poolInfo.AddressBook = book

	return c.Status(200).JSON(poolInfo)
}

// GetNominatorPoolNominatorEvents godoc
// @summary Get nominator events from nominator pools
// @tags staking
// @id getNominatorPoolNominatorEvents
// @param pool query string true "Pool address in any form"
// @param nominator query string false "Nominator address in any form"
// @param start_utime query integer false "Query events with timestamp at or after given timestamp." minimum(0)
// @param end_utime query integer false "Query events with timestamp at or before given timestamp." minimum(0)
// @param limit query int32 false "Limit number of queried rows." minimum(1) maximum(1000) default(100)
// @produce json
// @success 200 {object} models.NominatorPoolEventsResponse
// @failure 422 {object} models.IndexError
// @failure 500 {object} models.IndexError
// @router /api/v3/staking/nominatorPools/nominatorEvents [get]
func GetNominatorPoolNominatorEvents(c *fiber.Ctx) error {
	requestSettings := GetRequestSettings(c, &settings)
	req := models.NominatorPoolEventsRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if req.Pool == nil {
		return models.IndexError{Code: 422, Message: "pool parameter is required"}
	}

	utimeReq, err := parseStakingUtimeFilter(c)
	if err != nil {
		return err
	}

	var nominatorAddr *string
	if req.Nominator != nil {
		value := string(*req.Nominator)
		nominatorAddr = &value
	}

	events, err := pool.GetNominatorPoolEvents(string(*req.Pool), nominatorAddr, utimeReq, req.Limit, requestSettings)
	if err != nil {
		return err
	}
	addrList := []models.AccountAddress{*req.Pool}
	if req.Nominator != nil {
		addrList = append(addrList, *req.Nominator)
	}
	for _, event := range events {
		addrList = append(addrList, event.PoolAddress, event.NominatorAddress)
	}
	book, err := pool.QueryAddressBookByAddresses(addrList, requestSettings)
	if err != nil {
		return err
	}

	return c.Status(200).JSON(models.NominatorPoolEventsResponse{
		StartUtime:  utimeReq.StartUtime,
		EndUtime:    utimeReq.EndUtime,
		Events:      events,
		AddressBook: book,
	})
}

// GetNominatorPoolNominator godoc
// @summary Get nominator positions in nominator pools
// @tags staking
// @id getNominatorPoolNominator
// @param nominator query string true "Nominator address in any form"
// @produce json
// @success 200 {object} models.NominatorPoolsResponse
// @failure 422 {object} models.IndexError
// @failure 500 {object} models.IndexError
// @router /api/v3/staking/nominatorPools/nominator [get]
func GetNominatorPoolNominator(c *fiber.Ctx) error {
	requestSettings := GetRequestSettings(c, &settings)
	req := models.NominatorRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if req.Nominator == nil {
		return models.IndexError{Code: 422, Message: "nominator parameter is required"}
	}
	pools, err := pool.GetNominatorPools(string(*req.Nominator), requestSettings)
	if err != nil {
		return err
	}
	addrList := []models.AccountAddress{*req.Nominator}
	for _, item := range pools {
		addrList = append(addrList, item.PoolAddress)
	}
	book, err := pool.QueryAddressBookByAddresses(addrList, requestSettings)
	if err != nil {
		return err
	}

	return c.Status(200).JSON(models.NominatorPoolsResponse{
		NominatorPools: pools,
		AddressBook:    book,
	})
}

// GetNominatorPoolNominatorRewards godoc
// @summary Get nominator rewards from a nominator pool
// @tags staking
// @id getNominatorPoolNominatorRewards
// @param nominator query string true "Nominator address in any form"
// @param pool query string true "Pool address in any form"
// @param start_utime query integer false "Query rewards with timestamp at or after given timestamp." minimum(0)
// @param end_utime query integer false "Query rewards with timestamp at or before given timestamp." minimum(0)
// @param limit query int32 false "Limit number of queried rows." minimum(1) maximum(1000) default(100)
// @produce json
// @success 200 {object} models.NominatorRewardsResponse
// @failure 422 {object} models.IndexError
// @failure 500 {object} models.IndexError
// @router /api/v3/staking/nominatorPools/nominatorRewards [get]
func GetNominatorPoolNominatorRewards(c *fiber.Ctx) error {
	requestSettings := GetRequestSettings(c, &settings)
	req := models.NominatorPoolNominatorRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if req.Nominator == nil || req.Pool == nil {
		return models.IndexError{Code: 422, Message: "nominator and pool parameters are required"}
	}

	utimeReq, err := parseStakingUtimeFilter(c)
	if err != nil {
		return err
	}

	rewards, err := pool.GetNominatorRewards(string(*req.Nominator), string(*req.Pool), utimeReq, req.Limit, requestSettings)
	if err != nil {
		return err
	}
	addrList := []models.AccountAddress{*req.Nominator, *req.Pool}
	book, err := pool.QueryAddressBookByAddresses(addrList, requestSettings)
	if err != nil {
		return err
	}
	rewards.AddressBook = book

	return c.Status(200).JSON(rewards)
}

// GetNominatorPoolValidatorEvents godoc
// @summary Get validator accounting events from nominator pools
// @tags staking
// @id getNominatorPoolValidatorEvents
// @param validator query string false "Validator address in any form"
// @param pool query string false "Pool address in any form"
// @param type query string false "Event type"
// @param start_utime query integer false "Query events with timestamp at or after given timestamp." minimum(0)
// @param end_utime query integer false "Query events with timestamp at or before given timestamp." minimum(0)
// @param limit query int32 false "Limit number of queried rows." minimum(1) maximum(1000) default(100)
// @produce json
// @success 200 {object} models.NominatorPoolValidatorEventsResponse
// @failure 422 {object} models.IndexError
// @failure 500 {object} models.IndexError
// @router /api/v3/staking/nominatorPools/validatorEvents [get]
func GetNominatorPoolValidatorEvents(c *fiber.Ctx) error {
	requestSettings := GetRequestSettings(c, &settings)
	req := models.NominatorPoolValidatorEventsRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if req.Validator == nil && req.Pool == nil {
		return models.IndexError{Code: 422, Message: "validator or pool parameter is required"}
	}

	utimeReq, err := parseStakingUtimeFilter(c)
	if err != nil {
		return err
	}

	var validatorAddr *string
	if req.Validator != nil {
		value := string(*req.Validator)
		validatorAddr = &value
	}
	var poolAddr *string
	if req.Pool != nil {
		value := string(*req.Pool)
		poolAddr = &value
	}

	events, err := pool.GetNominatorPoolValidatorEvents(validatorAddr, poolAddr, req.EventType, utimeReq, req.Limit, requestSettings)
	if err != nil {
		return err
	}
	addrList := []models.AccountAddress{}
	if req.Validator != nil {
		addrList = append(addrList, *req.Validator)
	}
	if req.Pool != nil {
		addrList = append(addrList, *req.Pool)
	}
	for _, event := range events {
		addrList = append(addrList, event.PoolAddress, event.ValidatorAddress)
	}
	book, err := pool.QueryAddressBookByAddresses(addrList, requestSettings)
	if err != nil {
		return err
	}

	return c.Status(200).JSON(models.NominatorPoolValidatorEventsResponse{
		StartUtime:  utimeReq.StartUtime,
		EndUtime:    utimeReq.EndUtime,
		Events:      events,
		AddressBook: book,
	})
}

// GetNominatorPoolValidatorRewards godoc
// @summary Get validator rewards from a nominator pool
// @tags staking
// @id getNominatorPoolValidatorRewards
// @param validator query string true "Validator address in any form"
// @param pool query string true "Pool address in any form"
// @param start_utime query integer false "Query rewards with timestamp at or after given timestamp." minimum(0)
// @param end_utime query integer false "Query rewards with timestamp at or before given timestamp." minimum(0)
// @param limit query int32 false "Limit number of queried rows." minimum(1) maximum(1000) default(100)
// @produce json
// @success 200 {object} models.NominatorPoolValidatorRewardsResponse
// @failure 422 {object} models.IndexError
// @failure 500 {object} models.IndexError
// @router /api/v3/staking/nominatorPools/validatorRewards [get]
func GetNominatorPoolValidatorRewards(c *fiber.Ctx) error {
	requestSettings := GetRequestSettings(c, &settings)
	req := models.NominatorPoolValidatorRewardsRequest{}

	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if req.Validator == nil || req.Pool == nil {
		return models.IndexError{Code: 422, Message: "validator and pool parameters are required"}
	}

	utimeReq, err := parseStakingUtimeFilter(c)
	if err != nil {
		return err
	}

	rewards, err := pool.GetNominatorPoolValidatorRewards(string(*req.Validator), string(*req.Pool), utimeReq, req.Limit, requestSettings)
	if err != nil {
		return err
	}
	addrList := []models.AccountAddress{*req.Validator, *req.Pool}
	book, err := pool.QueryAddressBookByAddresses(addrList, requestSettings)
	if err != nil {
		return err
	}
	rewards.AddressBook = book

	return c.Status(200).JSON(rewards)
}

func validateValidatorAddressFilters(stakeHolderAddress *models.AccountAddress, adnlAddress *string) error {
	if stakeHolderAddress != nil && adnlAddress != nil {
		return models.IndexError{Code: 422, Message: "provide either stake_holder_address or adnl_address, not both"}
	}
	return nil
}

// Embedding a full validator set runs two extra queries per row; past ~100 rows the request blows
// through the query deadline and dies with a 500, so reject oversized limits up front instead.
const maxEmbeddedSetLimit = 100

func validateEmbeddedSetLimit(includeSet bool, limit *int32, paramName string) error {
	if includeSet && limit != nil && *limit > maxEmbeddedSetLimit {
		return models.IndexError{
			Code:    422,
			Message: fmt.Sprintf("limit must not exceed %d when %s is true", maxEmbeddedSetLimit, paramName),
		}
	}
	return nil
}

func normalizeValidatorHashFilters(validatorPubkey *string, adnlAddress *string) error {
	if err := normalizeValidatorHashFilter("validator_pubkey", validatorPubkey); err != nil {
		return err
	}
	return normalizeValidatorHashFilter("adnl_address", adnlAddress)
}

func normalizeValidatorHashFilter(field string, value *string) error {
	if value == nil {
		return nil
	}
	bytes, err := models.ParseHashBytes(*value)
	if err != nil {
		return models.IndexError{
			Code:    422,
			Message: fmt.Sprintf("%s must be a 32-byte value in hex, base64 or base64url format", field),
		}
	}
	*value = strings.ToUpper(hex.EncodeToString(bytes))
	return nil
}

// GetValidatorEvents godoc
// @summary Get validator stake/recover events
// @tags validators
// @id getValidatorEvents
// @param stake_holder_address query string false "Stake holder address in any form"
// @param adnl_address query string false "ADNL address in hex, base64 or base64url form"
// @param validator_pubkey query string false "Validator public key in hex, base64 or base64url form"
// @param type query string false "Event type" Enums(stake_accepted, stake_rejected, stake_recovered)
// @param start_utime query integer false "Query events with timestamp at or after given timestamp." minimum(0)
// @param end_utime query integer false "Query events with timestamp at or before given timestamp." minimum(0)
// @param limit query int32 false "Limit number of queried rows." minimum(1) maximum(1000) default(10)
// @produce json
// @success 200 {object} models.ValidatorEventsResponse
// @failure 422 {object} models.IndexError
// @failure 500 {object} models.IndexError
// @router /api/v3/validators/events [get]
func GetValidatorEvents(c *fiber.Ctx) error {
	requestSettings := GetRequestSettings(c, &settings)
	req := models.ValidatorEventsRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if err := validateValidatorAddressFilters(req.StakeHolderAddress, req.AdnlAddress); err != nil {
		return err
	}
	if err := normalizeValidatorHashFilters(req.ValidatorPubkey, req.AdnlAddress); err != nil {
		return err
	}

	utimeReq, err := parseStakingUtimeFilter(c)
	if err != nil {
		return err
	}

	events, err := pool.QueryValidatorEvents(req, utimeReq, requestSettings)
	if err != nil {
		return err
	}
	addrList := []models.AccountAddress{}
	if req.StakeHolderAddress != nil {
		addrList = append(addrList, *req.StakeHolderAddress)
	}
	for _, event := range events {
		addrList = append(addrList, event.StakeHolderAddress)
	}
	book, err := pool.QueryAddressBookByAddresses(addrList, requestSettings)
	if err != nil {
		return err
	}
	return c.Status(200).JSON(models.ValidatorEventsResponse{
		StartUtime:  utimeReq.StartUtime,
		EndUtime:    utimeReq.EndUtime,
		Events:      events,
		AddressBook: book,
	})
}

// GetValidatorElections godoc
// @summary Get validator elections
// @tags validators
// @id getValidatorElections
// @param election_id query integer false "Election id"
// @param stake_holder_address query string false "Stake holder address in any form"
// @param adnl_address query string false "ADNL address in hex, base64 or base64url form"
// @param validator_pubkey query string false "Validator public key in hex, base64 or base64url form"
// @param return_participants query boolean false "Return election participants. If stake_holder_address, adnl_address or validator_pubkey is specified, returns only matching participants." default(false)
// @param finished query boolean false "Filter by finished flag"
// @param start_utime query integer false "Query elections with election_id at or after given value. For elections, start_utime is applied to election_id, not elect_close." minimum(0)
// @param end_utime query integer false "Query elections with election_id at or before given value. For elections, end_utime is applied to election_id, not elect_close." minimum(0)
// @param limit query int32 false "Limit number of queried rows. At most 100 when return_participants is true." minimum(1) maximum(1000) default(10)
// @produce json
// @success 200 {object} models.ValidatorElectionsResponse
// @failure 422 {object} models.IndexError
// @failure 500 {object} models.IndexError
// @router /api/v3/validators/elections [get]
func GetValidatorElections(c *fiber.Ctx) error {
	requestSettings := GetRequestSettings(c, &settings)
	req := models.ValidatorElectionsRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if err := validateValidatorAddressFilters(req.StakeHolderAddress, req.AdnlAddress); err != nil {
		return err
	}
	if err := normalizeValidatorHashFilters(req.ValidatorPubkey, req.AdnlAddress); err != nil {
		return err
	}
	includeParticipants := req.ReturnParticipants != nil && *req.ReturnParticipants
	if err := validateEmbeddedSetLimit(includeParticipants, req.Limit, "return_participants"); err != nil {
		return err
	}

	utimeReq, err := parseStakingUtimeFilter(c)
	if err != nil {
		return err
	}

	elections, err := pool.QueryValidatorElections(req, includeParticipants, utimeReq, requestSettings)
	if err != nil {
		return err
	}
	addrList := []models.AccountAddress{}
	if req.StakeHolderAddress != nil {
		addrList = append(addrList, *req.StakeHolderAddress)
	}
	for _, election := range elections {
		for _, participant := range election.Participants {
			addrList = append(addrList, participant.StakeHolderAddress)
		}
	}
	book, err := pool.QueryAddressBookByAddresses(addrList, requestSettings)
	if err != nil {
		return err
	}
	return c.Status(200).JSON(models.ValidatorElectionsResponse{Elections: elections, AddressBook: book})
}

// GetValidatorCycles godoc
// @summary Get validator cycles
// @description Cycle `min_stake`/`max_stake` are selected validators' true stake bounds. `min_stake_limit`/`max_stake_limit` are config17 election limits. When validators are returned, each validator's `max_factor` is the participant's raw declared factor (65536 = 1.0); the effective factor used to derive `stake` is min(max_factor, cycle `max_stake_factor`).
// @tags validators
// @id getValidatorCycles
// @param cycle_start query integer false "Validator cycle start time"
// @param election_id query integer false "Elector election id that produced the cycle"
// @param stake_holder_address query string false "Stake holder address in any form"
// @param adnl_address query string false "ADNL address in hex, base64 or base64url form"
// @param validator_pubkey query string false "Validator public key in hex, base64 or base64url form"
// @param return_validators query boolean false "Return validators in the set. If stake_holder_address, adnl_address or validator_pubkey is specified, returns only matching validators." default(false)
// @param start_utime query integer false "Query cycles with cycle_start at or after given timestamp." minimum(0)
// @param end_utime query integer false "Query cycles with cycle_start at or before given timestamp." minimum(0)
// @param limit query int32 false "Limit number of queried rows. At most 100 when return_validators is true." minimum(1) maximum(1000) default(10)
// @produce json
// @success 200 {object} models.ValidatorCyclesResponse
// @failure 422 {object} models.IndexError
// @failure 500 {object} models.IndexError
// @router /api/v3/validators/cycles [get]
func GetValidatorCycles(c *fiber.Ctx) error {
	requestSettings := GetRequestSettings(c, &settings)
	req := models.ValidatorCyclesRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if err := validateValidatorAddressFilters(req.StakeHolderAddress, req.AdnlAddress); err != nil {
		return err
	}
	if err := normalizeValidatorHashFilters(req.ValidatorPubkey, req.AdnlAddress); err != nil {
		return err
	}
	includeValidators := req.ReturnValidators != nil && *req.ReturnValidators
	if err := validateEmbeddedSetLimit(includeValidators, req.Limit, "return_validators"); err != nil {
		return err
	}

	utimeReq, err := parseStakingUtimeFilter(c)
	if err != nil {
		return err
	}

	cycles, err := pool.QueryValidatorCycles(req, includeValidators, utimeReq, requestSettings)
	if err != nil {
		return err
	}
	addrList := []models.AccountAddress{}
	if req.StakeHolderAddress != nil {
		addrList = append(addrList, *req.StakeHolderAddress)
	}
	for _, cycle := range cycles {
		for _, validator := range cycle.Validators {
			if validator.StakeHolderAddress != nil {
				addrList = append(addrList, *validator.StakeHolderAddress)
			}
			for _, complaint := range validator.Complaints {
				if complaint.StakeHolderAddress != nil {
					addrList = append(addrList, *complaint.StakeHolderAddress)
				}
				addrList = append(addrList, complaint.RewardAddress)
			}
		}
	}
	book, err := pool.QueryAddressBookByAddresses(addrList, requestSettings)
	if err != nil {
		return err
	}
	return c.Status(200).JSON(models.ValidatorCyclesResponse{Cycles: cycles, AddressBook: book})
}

// GetValidatorComplaints godoc
// @summary Get validator complaints
// @tags validators
// @id getValidatorComplaints
// @param cycle_start query integer false "Validator cycle start time"
// @param election_id query integer false "Elector election id"
// @param stake_holder_address query string false "Stake holder address in any form"
// @param adnl_address query string false "ADNL address in hex, base64 or base64url form"
// @param validator_pubkey query string false "Validator public key in hex, base64 or base64url form"
// @param start_utime query integer false "Query complaints with created_at at or after given timestamp." minimum(0)
// @param end_utime query integer false "Query complaints with created_at at or before given timestamp." minimum(0)
// @param limit query int32 false "Limit number of queried rows." minimum(1) maximum(1000) default(10)
// @produce json
// @success 200 {object} models.ValidatorComplaintsResponse
// @failure 422 {object} models.IndexError
// @failure 500 {object} models.IndexError
// @router /api/v3/validators/complaints [get]
func GetValidatorComplaints(c *fiber.Ctx) error {
	requestSettings := GetRequestSettings(c, &settings)
	req := models.ValidatorComplaintsRequest{}
	if err := c.QueryParser(&req); err != nil {
		return models.IndexError{Code: 422, Message: err.Error()}
	}
	if err := validateValidatorAddressFilters(req.StakeHolderAddress, req.AdnlAddress); err != nil {
		return err
	}
	if err := normalizeValidatorHashFilters(req.ValidatorPubkey, req.AdnlAddress); err != nil {
		return err
	}

	utimeReq, err := parseStakingUtimeFilter(c)
	if err != nil {
		return err
	}

	complaints, err := pool.QueryValidatorComplaints(req, utimeReq, requestSettings)
	if err != nil {
		return err
	}
	addrList := []models.AccountAddress{}
	if req.StakeHolderAddress != nil {
		addrList = append(addrList, *req.StakeHolderAddress)
	}
	for _, complaint := range complaints {
		if complaint.StakeHolderAddress != nil {
			addrList = append(addrList, *complaint.StakeHolderAddress)
		}
		addrList = append(addrList, complaint.RewardAddress)
	}
	book, err := pool.QueryAddressBookByAddresses(addrList, requestSettings)
	if err != nil {
		return err
	}
	return c.Status(200).JSON(models.ValidatorComplaintsResponse{Complaints: complaints, AddressBook: book})
}

func test() {
	// addr_str := "0QAvlUF6KtTT7R9/kmxOPULEMd+zbtVBZigkorOlGqWtzVky"
	// addr, err := address.ParseAddr(addr_str)
	// log.Println(addr, err)
}

func main() {
	test()
	var timeout_ms int
	var redis_dsn string
	var kvrocks_addr string
	var kvrocks_sentinels string
	var kvrocks_sentinel_master string
	var kvrocks_user string
	var kvrocks_password string
	var kvrocks_db int
	var kvrocks_replica_reads bool
	var kvrocks_staleness_blocks int64
	var kvrocks_replica_refresh_ms int64
	var hotcold_split_ttl_ms int64

	flag.StringVar(&settings.PgDsn, "pg", "postgresql://localhost:5432", "PostgreSQL connection string")
	flag.StringVar(&settings.PgHotDsn, "pg-hot", "",
		"PostgreSQL hot cluster connection string (optional; empty = standalone, serve everything from -pg)")
	flag.StringVar(&settings.PgMasterDsn, "pg-master", "", "PostgreSQL connection string with write access")
	flag.StringVar(&settings.Request.V2Endpoint, "v2", "", "TON HTTP API endpoint for proxied methods")
	flag.StringVar(&settings.Request.V2ApiKey, "v2-apikey", "", "API key for TON HTTP API endpoint")
	flag.StringVar(&settings.ImgProxyBaseUrl, "imgproxy-baseurl", "", "Imgproxy base URL")
	flag.Int64Var(&hotcold_split_ttl_ms, "hot-cold-split-ttl", 2000, "Hot/cold split-point cache TTL in milliseconds")
	flag.Int64Var(&settings.RouterUtimeMargin, "hotcold-router-utime-margin", 10, "Safety margin in seconds added to the utime split floor for hot-side routing")
	flag.IntVar(&settings.MaxConns, "maxconns", 100, "PostgreSQL max connections")
	flag.IntVar(&settings.MinConns, "minconns", 0, "PostgreSQL min connections")
	flag.IntVar(&settings.MasterMaxConns, "master-maxconns", 4, "PostgreSQL master max connections")
	flag.IntVar(&settings.TaskChannelSize, "task-channel-size", 5000, "Task channel size")
	flag.StringVar(&settings.Bind, "bind", ":8000", "Bind address")
	flag.StringVar(&settings.InstanceName, "name", "Go", "Instance name to show in Swagger UI")
	flag.BoolVar(&settings.Prefork, "prefork", false, "Prefork workers")
	flag.BoolVar(&settings.Request.IsTestnet, "testnet", false, "Use testnet address book")
	flag.BoolVar(&settings.Request.DnsSelfAssignedOnly, "dns-self-assigned-only", false, "Show only self-assigned DNS domains in the address book (Kvrocks only)")
	flag.BoolVar(&settings.Debug, "debug", false, "Run service in debug mode")
	flag.IntVar(&timeout_ms, "query-timeout", 3000, "Query timeout in milliseconds")
	flag.IntVar(&settings.Request.DefaultLimit, "default-limit", 100, "Default value for limit")
	flag.IntVar(&settings.Request.MaxLimit, "max-limit", 1000, "Maximum value for limit")
	flag.IntVar(&settings.Request.MaxTraceTransactions, "max-trace-txs", 4000, "Maximum number of transactions in trace")
	flag.IntVar(&settings.MaxThreads, "threads", 0, "Number of threads")
	flag.StringVar(&settings.CacheServiceUrl, "cache-service-url", "", "Cache service url")
	flag.StringVar(&redis_dsn, "redis", "", "Redis connection string")
	flag.StringVar(&kvrocks_addr, "kvrocks", "", "Kvrocks address or Redis URL for point-state reads")
	flag.StringVar(&kvrocks_sentinels, "kvrocks-sentinels", "", "Comma-separated Kvrocks Sentinel addresses")
	flag.StringVar(&kvrocks_sentinel_master, "kvrocks-sentinel-master", "", "Kvrocks Sentinel master name")
	flag.StringVar(&kvrocks_user, "kvrocks-user", "", "Kvrocks username")
	flag.StringVar(&kvrocks_password, "kvrocks-password", "", "Kvrocks password")
	flag.IntVar(&kvrocks_db, "kvrocks-db", 0, "Kvrocks database number")
	flag.BoolVar(&kvrocks_replica_reads, "kvrocks-replica-reads", false, "Read from Kvrocks replicas discovered via Sentinel")
	flag.Int64Var(&kvrocks_staleness_blocks, "kvrocks-staleness-blocks", 5, "Max watermark lag in masterchain blocks for a Kvrocks replica to serve reads")
	flag.Int64Var(&kvrocks_replica_refresh_ms, "kvrocks-replica-refresh-ms", 300, "Kvrocks replica discovery and freshness poll interval in milliseconds")
	flag.Parse()
	settings.Request.Timeout = time.Duration(timeout_ms) * time.Millisecond
	if settings.CacheServiceUrl != "" && settings.Request.DnsSelfAssignedOnly {
		log.Fatal("-dns-self-assigned-only cannot be combined with -cache-service-url")
	}
	if settings.Request.DnsSelfAssignedOnly && kvrocks_addr == "" && kvrocks_sentinels == "" {
		log.Fatal("-dns-self-assigned-only requires -kvrocks or -kvrocks-sentinels")
	}
	if settings.CacheServiceUrl == "" {
		settings.UseCache = false
	} else {
		log.Println("Metadata/AddressBook cache will be used")
		settings.UseCache = true
		services.InitCacheClient(settings.CacheServiceUrl)
	}
	if settings.MaxThreads > 0 {
		runtime.GOMAXPROCS(settings.MaxThreads)
	}

	var err error
	var kvrocks_store *crud.KvrocksStore
	if kvrocks_addr != "" || kvrocks_sentinels != "" {
		kvrocks_store, err = crud.NewKvrocksStore(crud.KvrocksConfig{
			Addr:               kvrocks_addr,
			SentinelAddrs:      crud.ParseKvrocksSentinelAddrs(kvrocks_sentinels),
			SentinelMasterName: kvrocks_sentinel_master,
			Username:           kvrocks_user,
			Password:           kvrocks_password,
			DB:                 kvrocks_db,
			ReplicaReads:       kvrocks_replica_reads,
			StalenessBlocks:    kvrocks_staleness_blocks,
			ReplicaRefresh:     time.Duration(kvrocks_replica_refresh_ms) * time.Millisecond,
		})
		if err != nil {
			log.Fatal(err)
			os.Exit(63)
		}
		defer kvrocks_store.Close()
		log.Println("Kvrocks point-state reads enabled")
	}

	pool, err = crud.NewDbClient(settings.PgDsn, settings.MaxConns, settings.MinConns, kvrocks_store)
	if err != nil {
		log.Fatal(err)
		os.Exit(63)
	}

	if len(settings.PgHotDsn) > 0 {
		err := pool.AttachHotPool(settings.PgHotDsn, settings.MaxConns, settings.MinConns,
			time.Millisecond*time.Duration(hotcold_split_ttl_ms))
		if err != nil {
			log.Fatal(err)
			os.Exit(63)
		}
	}

	routerUtimeMargin := settings.RouterUtimeMargin
	if routerUtimeMargin < 0 {
		routerUtimeMargin = 0
	}
	pool.RouterUtimeMargin = uint64(routerUtimeMargin)

	// get database version
	service_version := crud.LoadVersion(pool.Pool)

	// Load marketplace cache on startup
	if err = parse.LoadMarketplaceCache(pool.Pool); err != nil {
		log.Printf("Warning: Failed to load marketplace cache: %v", err)
	}
	emulatedTracesRepository, err = emulated.NewRepository(redis_dsn)
	if err != nil {
		log.Printf("Error creating emulated traces repository: %s", err.Error())
	}
	// web server
	config := fiber.Config{
		AppName:        "TON Index API",
		Concurrency:    256 * 1024,
		Prefork:        settings.Prefork,
		ErrorHandler:   ErrorHandlerFunc,
		ReadBufferSize: 1048576,
	}
	app := fiber.New(config)
	app.Use(recover.New())

	// converters
	fiber.SetParserDecoder(fiber.ParserConfig{
		IgnoreUnknownKeys: true,
		ParserType: []fiber.ParserType{
			{Customtype: models.HashType(""), Converter: models.HashConverter},
			{Customtype: models.AccountAddress(""), Converter: models.AccountAddressConverter},
			{Customtype: models.AccountAddressNullable(""), Converter: models.AccountAddressNullableConverter},
			{Customtype: models.ShardId(0), Converter: models.ShardIdConverter},
			{Customtype: models.OpcodeType(0), Converter: models.OpcodeTypeConverter},
			{Customtype: models.UtimeType(0), Converter: models.UtimeTypeConverter},
		},
		ZeroEmpty: true,
	})

	// endpoints
	app.Use("/api/v3/", func(c *fiber.Ctx) error {
		c.Accepts("application/json")
		start := time.Now()
		err := c.Next()
		stop := time.Now()
		c.Append("Server-timing", fmt.Sprintf("app;dur=%v", stop.Sub(start).String()))
		c.Append("X-API-Version", fmt.Sprintf("%d.%d.%d", service_version.Major, service_version.Minor, service_version.Patch))
		return err
	})

	// healthcheck
	app.Get("/healthcheck", HealthCheck)

	// masterchain info
	app.Get("/api/v3/masterchainInfo", GetMasterchainInfo)
	app.Get("/api/v3/masterchainBlockShardState", GetShards)
	app.Get("/api/v3/masterchainBlockShards", GetShardsDiff)

	// blocks
	app.Get("/api/v3/blocks", GetBlocks)

	// transactions
	app.Get("/api/v3/pendingTransactions", GetPendingTransactions)
	app.Get("/api/v3/transactions", GetTransactions)
	app.Get("/api/v3/transactionsByMasterchainBlock", GetTransactionsByMasterchainBlock)
	app.Get("/api/v3/transactionsByMessage", GetTransactionsByMessage)
	app.Get("/api/v3/adjacentTransactions", GetAdjacentTransactions)

	// messages
	app.Get("/api/v3/messages", GetMessages)

	// stats
	app.Get("/api/v3/topAccountsByBalance", GetTopAccountsByBalance)

	// account methods
	app.Get("/api/v3/addressBook", GetAddressBook)
	app.Get("/api/v3/metadata", GetMetadata)
	app.Get("/api/v3/accountStates", GetAccountStates)
	app.Get("/api/v3/walletStates", GetWalletStates)

	app.Get("/api/v3/dns/records", GetDNSRecords)
	app.Get("/api/v3/dns/activeAuctions", GetDNSAuctions)
	app.Get("/api/v3/dns/auctions", GetDNSAuctionParticipation)

	// vesting
	app.Get("/api/v3/vesting", GetVestingContracts)

	// nfts
	app.Get("/api/v3/nft/collections", GetNFTCollections)
	app.Get("/api/v3/nft/items", GetNFTItems)
	app.Get("/api/v3/nft/transfers", GetNFTTransfers)
	app.Get("/api/v3/nft/sales", GetNFTSales)

	// jettons
	app.Get("/api/v3/jetton/masters", GetJettonMasters)
	app.Get("/api/v3/jetton/wallets", GetJettonWallets)
	app.Get("/api/v3/jetton/transfers", GetJettonTransfers)
	app.Get("/api/v3/jetton/burns", GetJettonBurns)

	// multisig
	app.Get("/api/v3/multisig/wallets", GetMultisigs)
	app.Get("/api/v3/multisig/orders", GetMultisigOrders)

	// staking
	app.Get("/api/v3/staking/nominatorPools/pool", GetNominatorPool)
	app.Get("/api/v3/staking/nominatorPools/nominator", GetNominatorPoolNominator)
	app.Get("/api/v3/staking/nominatorPools/nominatorEvents", GetNominatorPoolNominatorEvents)
	app.Get("/api/v3/staking/nominatorPools/nominatorRewards", GetNominatorPoolNominatorRewards)
	app.Get("/api/v3/staking/nominatorPools/validatorEvents", GetNominatorPoolValidatorEvents)
	app.Get("/api/v3/staking/nominatorPools/validatorRewards", GetNominatorPoolValidatorRewards)
	app.Get("/api/v3/validators/events", GetValidatorEvents)
	app.Get("/api/v3/validators/elections", GetValidatorElections)
	app.Get("/api/v3/validators/cycles", GetValidatorCycles)
	app.Get("/api/v3/validators/complaints", GetValidatorComplaints)

	// actions
	app.Get("/api/v3/actions", GetActions)
	app.Get("/api/v3/traces", GetTraces)
	app.Get("/api/v3/events", GetTraces)

	app.Get("/api/v3/balanceChanges", GetBalanceChanges)
	app.Get("/api/v3/pendingTraces", GetPendingTraces)
	app.Get("/api/v3/pendingActions", GetPendingActions)

	// utils
	app.Get("/api/v3/decode", GetDecode)
	app.Post("/api/v3/decode", PostDecode)

	// api/v2 proxied
	app.Get("/api/v3/addressInformation", GetV2AddressInformation)
	app.Get("/api/v3/account", GetV2AddressInformation)
	app.Get("/api/v3/walletInformation", GetV2WalletInformation)
	app.Get("/api/v3/wallet", GetV2WalletInformation)
	app.Post("/api/v3/message", PostV2SendMessage)
	app.Post("/api/v3/runGetMethod", PostV2RunGetMethod)
	app.Post("/api/v3/estimateFee", PostV2EstimateFee)

	// test
	app.Get("/api/v3/__testMethod", GetTestMethod)

	// redirect
	app.Use(redirect.New(redirect.Config{
		Rules: map[string]string{
			"/": "/api/v3/index.html",
		},
		StatusCode: 301,
	}))

	// swagger
	var swagger_config = swagger.Config{
		Title:           "TON Index (" + settings.InstanceName + ") - Swagger UI",
		Layout:          "BaseLayout",
		DeepLinking:     true,
		TryItOutEnabled: true,
	}
	app.Get("/api/v3/*", swagger.New(swagger_config))
	app.Static("/", "./static")

	backgroundTaskManager, err := services.NewBackgroundTaskManager(settings.PgDsn, settings.TaskChannelSize,
		0, settings.MasterMaxConns)
	if err != nil {
		if len(settings.PgMasterDsn) == 0 {
			log.Printf("Error creating background task manager: %s", err.Error())
		} else {
			backgroundTaskManager, err = services.NewBackgroundTaskManager(settings.PgMasterDsn,
				settings.TaskChannelSize, 0, settings.MasterMaxConns)
			if err != nil {
				log.Printf("Error creating background task manager: %s", err.Error())
			}
		}
	}
	if backgroundTaskManager != nil {
		services.SetBackgroundTaskManager(backgroundTaskManager)
		backgroundTaskManager.Start(context.Background())
	}

	if err = parse.SetIsTestnet(settings.Request.IsTestnet); err != nil {
		log.Printf("Error setting IsTestnet: %s", err.Error())
	}
	err = app.Listen(settings.Bind)
	log.Fatal(err)
}
