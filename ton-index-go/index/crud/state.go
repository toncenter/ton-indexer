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
		if tx := db.freshReplica(ctx, opts); tx != nil {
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

// HAProxy may pick a different replica on every connection. Check W in
// the snapshot that will serve the page, including its address information.
func (db *DbClient) freshReplica(ctx context.Context, opts pgx.TxOptions) pgx.Tx {
	var watermark int32
	var epoch string
	err := db.StatePool.QueryRow(ctx, `SELECT value, writer_epoch::text FROM _ton_state_watermark WHERE id=1`).Scan(&watermark, &epoch)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	tx, err := db.stateReplica.BeginTx(ctx, opts)
	if err != nil {
		return nil
	}
	role := "state"
	if db.StatePool == db.Pool {
		role = "standalone"
	}
	var ready bool
	err = tx.QueryRow(ctx, `SELECT w.value >= $1 AND w.writer_epoch = $2::uuid AND
		v.major = 1 AND v.minor = 4 AND v.role = $3
		FROM _ton_state_watermark w JOIN ton_db_version v USING (id) WHERE w.id=1`,
		watermark, epoch, role).Scan(&ready)
	if err != nil || !ready {
		closeStateSnapshot(tx)
		return nil
	}
	return tx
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
