package source

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/strict"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

func keyAt(c domain.Cursor) strict.TransactionKey {
	return strict.TransactionKey{MCSeqno: c.MCSeqno, LT: int64(c.LT), Hash: models.HashType(base64.StdEncoding.EncodeToString(c.Hash[:]))}
}

func normalizedSet(values []models.AccountAddress, label string) (map[models.AccountAddress]bool, error) {
	out := make(map[models.AccountAddress]bool, len(values))
	for _, a := range values {
		n, err := models.ParseAccountAddress(string(a))
		if err != nil {
			return nil, fmt.Errorf("invalid %s: %w", label, err)
		}
		out[*n] = true
	}
	return out, nil
}

func uniqueKeys(keys []strict.TransactionKey) []strict.TransactionKey {
	seen := make(map[strict.TransactionKey]bool, len(keys))
	unique := make([]strict.TransactionKey, 0, len(keys))
	for _, k := range keys {
		if !seen[k] {
			unique = append(unique, k)
			seen[k] = true
		}
	}
	return unique
}

// Both readers load full transactions through the same bounded snapshot path.
// A jetton page can reference twice as many transactions as receiver positions.
func (s *transactionSession) loadTransactions(ctx context.Context, keys []strict.TransactionKey) (map[models.HashType]*models.Transaction, error) {
	keys = uniqueKeys(keys)
	out := make(map[models.HashType]*models.Transaction, len(keys))
	for start := 0; start < len(keys); start += 1000 {
		txs, err := strict.StrictTransactions(ctx, s.tx, keys[start:min(start+1000, len(keys))], s.kv)
		if err != nil {
			return nil, err
		}
		for i := range txs {
			out[txs[i].Hash] = &txs[i]
		}
	}
	return out, nil
}

func sourceFailure(page Page, err error) (Page, error) {
	if errors.Is(err, strict.ErrSourceNotReady) {
		page.Reason = err.Error()
		return page, nil
	}
	return page, err
}

func (s *transactionSession) checkReady(ctx context.Context, mc int32) error {
	if s.kv != nil {
		if err := s.kv.Check(ctx, mc); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// Publish events and cursor together, only after the final readiness check.
func (s *transactionSession) finishPage(ctx context.Context, d *Discovery, candidates []Candidate) (Page, error) {
	if err := s.checkReady(ctx, d.through.MCSeqno); err != nil {
		return sourceFailure(Page{ScannedThrough: d.start, Status: NotReady}, err)
	}
	return Page{Candidates: candidates, ScannedThrough: d.through, Status: Ready}, nil
}
