package parse

import (
	"encoding/base64"
	"math/big"
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestJettonInternalAmount(t *testing.T) {
	// >64 bits, with address_none and an arbitrary forward payload. The
	// classifier reads only through forward_ton_amount, not that payload.
	want := "1329227995784915872903807060280344575"
	amount, _ := new(big.Int).SetString(want, 10)
	prefix := cell.BeginCell().MustStoreUInt(0x178d4519, 32).MustStoreUInt(0xffffffffffffffff, 64).MustStoreBigCoins(amount)
	truncated := base64.StdEncoding.EncodeToString(prefix.EndCell().ToBOC())
	full := prefix.MustStoreAddr(nil).MustStoreAddr(nil).MustStoreCoins(0).EndCell()
	got, err := JettonInternalAmount(base64.StdEncoding.EncodeToString(full.ToBOC()))
	if err != nil || got != want {
		t.Fatal(got, err)
	}
	for _, body := range []string{"invalid base64", base64.StdEncoding.EncodeToString([]byte{0, 1, 2}), truncated,
		base64.StdEncoding.EncodeToString(cell.BeginCell().MustStoreUInt(0xffffffff, 32).EndCell().ToBOC())} {
		if got, err := JettonInternalAmount(body); err == nil || got != "" {
			t.Fatal("accepted malformed header", got, err)
		}
	}
}
