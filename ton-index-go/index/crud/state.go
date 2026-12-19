package crud

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

func (db *DbClient) stateSnapshot(settings models.RequestSettings) (pgx.Tx, func(), error) {
	ctx, cancel := requestContext(settings)
	defer cancel()
	opts := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	if db.stateReplica != nil {
		if tx := db.stateReplica.snapshot(ctx, opts); tx != nil {
			return tx, func() { closeStateSnapshot(tx) }, nil
		}
	}
	tx, err := db.StatePool.BeginTx(ctx, opts)
	if err != nil {
		return nil, nil, err
	}
	return tx, func() { closeStateSnapshot(tx) }, nil
}

func closeStateSnapshot(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = tx.Rollback(ctx)
}

func (db *DbClient) enrichPage(addresses []models.AccountAddress, settings models.RequestSettings) (models.AddressBook, models.Metadata, error) {
	if len(addresses) == 0 || settings.NoAddressBook && settings.NoMetadata {
		return models.AddressBook{}, models.Metadata{}, nil
	}
	if db == nil || db.StatePool == nil && db.Kvrocks == nil {
		return nil, nil, models.IndexError{Code: 500, Message: "state backend is not configured"}
	}
	addresses = uniqueAccountAddresses(addresses)
	if len(addresses) == 0 {
		return models.AddressBook{}, models.Metadata{}, nil
	}
	if db.Kvrocks != nil {
		return db.queryKvrocksEnrichment(addresses, settings)
	}
	tx, release, err := db.stateSnapshot(settings)
	if err != nil {
		return nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()
	return enrichState(tx, addresses, settings)
}

func uniqueAccountAddresses(addresses []models.AccountAddress) []models.AccountAddress {
	seen := make(map[models.AccountAddress]bool, len(addresses))
	list := make([]models.AccountAddress, 0, len(addresses))
	for _, a := range addresses {
		if !a.IsAddressNone() && !seen[a] {
			seen[a] = true
			list = append(list, a)
		}
	}
	return list
}

func enrichState(conn SQLQueryer, addresses []models.AccountAddress, settings models.RequestSettings) (models.AddressBook, models.Metadata, error) {
	book, metadata := models.AddressBook{}, models.Metadata{}
	var err error
	if len(addresses) > 0 && !settings.NoAddressBook {
		book, err = QueryAddressBookImpl(addresses, conn, settings)
		if err != nil {
			return nil, nil, err
		}
	}
	if len(addresses) > 0 && !settings.NoMetadata {
		metadata, err = QueryMetadataImpl(addresses, conn, settings)
	}
	return book, metadata, err
}
