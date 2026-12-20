package crud

import (
	"fmt"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

type EnrichmentReader interface {
	QueryEnrichment(book, metadata []models.AccountAddress, settings models.RequestSettings) (models.AddressBook, models.Metadata, error)
	Close()
}

// Streaming and emulation read only state, including in split deployments.
func NewEnrichmentReader(cfg DatabaseConfig) (EnrichmentReader, error) {
	if cfg.PG == "" {
		if cfg.StateReplica != "" {
			return nil, fmt.Errorf("-pg-state-replica requires -pg")
		}
		return nil, nil
	}
	pool, role, err := cfg.open(cfg.PG, "standalone", "state")
	if err != nil {
		return nil, fmt.Errorf("-pg: %w", err)
	}
	db := &DbClient{StatePool: pool}
	if err := db.configureStateReplica(cfg, role); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}
