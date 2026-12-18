package main

import (
	"crypto/sha256"
	"encoding/base64"
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

func record(key string) *string {
	hash := sha256.Sum256([]byte(key))
	c := cell.BeginCell().MustStoreUInt(opChangeDNSRecord, 32).MustStoreUInt(0, 64).MustStoreSlice(hash[:], 256).EndCell()
	body := base64.StdEncoding.EncodeToString(c.ToBOC())
	return &body
}

func TestLatestWalletWrite(t *testing.T) {
	items := snapshot{"item": nil}
	add := func(lt int64, op int, body *string) {
		items.consider(writerPayload{NftItemAddress: "item", Writer: mainnetRoots[0], WriteLt: lt}, op, body)
	}
	add(2, opChangeDNSRecord, record("wallet"))
	add(3, opChangeDNSRecord, record("site"))
	short := base64.StdEncoding.EncodeToString(cell.BeginCell().MustStoreUInt(opChangeDNSRecord, 32).EndCell().ToBOC())
	add(4, opChangeDNSRecord, &short)
	add(1, opEditContent, nil)
	items.consider(writerPayload{NftItemAddress: "item", Writer: "addr_none", WriteLt: 4}, opEditContent, nil)
	items.consider(writerPayload{NftItemAddress: "other", Writer: mainnetRoots[0], WriteLt: 4}, opEditContent, nil)
	got, err := resolve(items)
	if err != nil || len(got) != 1 || got[0].WriteLt != 2 || got[0].WriteOp != "change_dns_record" {
		t.Fatalf("writers %v, error %v", got, err)
	}
	broken := "invalid"
	for _, body := range []*string{nil, &broken} {
		add(5, opChangeDNSRecord, body)
		if _, err := resolve(items); err == nil {
			t.Fatal("accepted an ambiguous writer")
		}
		add(6, opEditContent, nil)
		add(4, opChangeDNSRecord, body)
		got, err = resolve(items)
		if err != nil || len(got) != 1 || got[0].WriteLt != 6 || got[0].WriteOp != "edit_content" {
			t.Fatalf("writers %v, error %v", got, err)
		}
		items["item"] = nil
	}
}
