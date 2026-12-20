package crud

import (
	"context"
	"slices"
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
	if db != nil && db.Kvrocks != nil {
		return db.queryKvrocksEnrichment(uniqueAccountAddresses(addresses), settings)
	}
	return db.QueryEnrichment(addresses, addresses, settings)
}

// QueryEnrichment reads both sets from one snapshot. Jetton notifications
// include the wallet in the address book but omit it from metadata.
func (db *DbClient) QueryEnrichment(book, metadata []models.AccountAddress, settings models.RequestSettings) (models.AddressBook, models.Metadata, error) {
	sameAddresses := slices.Equal(book, metadata)
	book = uniqueAccountAddresses(book)
	if sameAddresses {
		metadata = book
	} else {
		metadata = uniqueAccountAddresses(metadata)
	}
	if (settings.NoAddressBook || len(book) == 0) && (settings.NoMetadata || len(metadata) == 0) {
		return models.AddressBook{}, models.Metadata{}, nil
	}
	if db == nil || db.StatePool == nil {
		return nil, nil, models.IndexError{Code: 500, Message: "state backend is not configured"}
	}
	tx, release, err := db.stateSnapshot(settings)
	if err != nil {
		return nil, nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()
	return readEnrichment(tx, book, metadata, settings)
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
	return readEnrichment(conn, addresses, addresses, settings)
}

func readEnrichment(conn SQLQueryer, bookAddresses, metadataAddresses []models.AccountAddress, settings models.RequestSettings) (models.AddressBook, models.Metadata, error) {
	book, metadata := models.AddressBook{}, models.Metadata{}
	var err error
	if len(bookAddresses) > 0 && !settings.NoAddressBook {
		book, err = QueryAddressBookImpl(bookAddresses, conn, settings)
		if err != nil {
			return nil, nil, err
		}
	}
	if len(metadataAddresses) > 0 && !settings.NoMetadata {
		metadata, err = QueryMetadataImpl(metadataAddresses, conn, settings)
	}
	return book, metadata, err
}
