package crud

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

type walletStateKV struct {
	redis.UniversalClient
	payloads map[string]any
}

func (kv walletStateKV) MGet(_ context.Context, keys ...string) *redis.SliceCmd {
	values := make([]any, len(keys))
	for i, key := range keys {
		values[i] = kv.payloads[key]
	}
	return redis.NewSliceResult(values, nil)
}

func TestWalletStatesWithoutBOC(t *testing.T) {
	const address = "0:0000000000000000000000000000000000000000000000000000000000000001"
	store := &KvrocksStore{}
	store.client = walletStateKV{payloads: map[string]any{
		store.payloadKey("latest_account_states", address): `{
			"account":"` + address + `", "account_status":"active",
			"code_hash":"IINLe3KxEhR+Gy+0V7hOdNGjDwT3N9T2KmaOlVLSty8=",
			"data_boc":"te6ccgEBAQEAKwAAUYAAAAC///+IgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAg"
		}`,
	}}
	db := DbClient{Kvrocks: store}
	settings := models.RequestSettings{Timeout: time.Second, NoAddressBook: true, NoMetadata: true}
	req := models.AccountRequest{AccountAddress: []models.AccountAddress{address}, IncludeBOC: new(false)}

	wallets, _, _, err := db.QueryWalletStates(req, settings)
	if err != nil || len(wallets) != 1 {
		t.Fatalf("wallet states: %v, %v", wallets, err)
	}
	w := wallets[0]
	if !w.IsWallet || w.WalletType == nil || *w.WalletType != "wallet v5 r1" ||
		w.Seqno == nil || *w.Seqno != 1 || w.WalletId == nil || *w.WalletId != 2147483409 ||
		w.IsSignatureAllowed == nil || !*w.IsSignatureAllowed {
		t.Fatalf("expected decoded V5R1 wallet, got %+v", w)
	}

	accounts, _, _, err := db.QueryAccountStates(req, settings)
	if err != nil || len(accounts) != 1 || accounts[0].DataBoc != nil {
		t.Fatalf("accountStates must still honor include_boc=false: %v, %v", accounts, err)
	}
}
