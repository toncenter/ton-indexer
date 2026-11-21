package parse_test

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
)

// fakeRow hands the scan destinations to set instead of reading a database row.
type fakeRow struct {
	dest []any
	set  func(dest []any)
}

func (r *fakeRow) Scan(dest ...any) error {
	r.dest = dest
	if r.set != nil {
		r.set(dest)
	}
	return nil
}

// slot names a scan destination by its distance from a RawAction field: offset 0 is the
// field's own column, -1 the column before it.
type slot struct {
	field  func(*models.RawAction) any
	offset int
	value  any
}

func scanLegacy(t *testing.T, slots ...slot) (*models.RawAction, error) {
	t.Helper()
	probe := &fakeRow{}
	probed, err := parse.ScanLegacyRawAction(probe)
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	values := map[int]any{}
	for _, s := range slots {
		found := false
		for i, d := range probe.dest {
			if d == s.field(probed) {
				values[i+s.offset] = s.value
				found = true
			}
		}
		if !found {
			t.Fatal("field is not a scan destination")
		}
	}
	return parse.ScanLegacyRawAction(&fakeRow{set: func(dest []any) {
		for i, v := range values {
			reflect.ValueOf(dest[i]).Elem().Set(reflect.ValueOf(v))
		}
	}})
}

func int32Ptr(v int32) *int32    { return &v }
func int64Ptr(v int64) *int64    { return &v }
func uint64Ptr(v uint64) *uint64 { return &v }

func TestScanLegacyRawActionJvaultClaim(t *testing.T) {
	amounts := func(a *models.RawAction) any { return &a.JvaultClaimClaimedAmounts }
	for _, tc := range []struct {
		name         string
		jettons      []models.AccountAddress
		amounts      []string
		wantRewards  []models.RawActionAssetAmount
		wantUnpaired []models.AccountAddress
	}{
		{
			name:    "equal lengths pair up",
			jettons: []models.AccountAddress{rowAsset, rowDestSecondary},
			amounts: []string{"1", "2"},
			wantRewards: []models.RawActionAssetAmount{
				{Asset: rowAsset, Amount: "1"}, {Asset: rowDestSecondary, Amount: "2"},
			},
		},
		{
			name:         "unequal lengths leave no rewards and keep the addresses",
			jettons:      []models.AccountAddress{rowAsset},
			amounts:      []string{"1", "2"},
			wantUnpaired: []models.AccountAddress{rowAsset},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			act, err := scanLegacy(t,
				slot{field: amounts, offset: -1, value: tc.jettons},
				slot{field: amounts, value: tc.amounts})
			if err != nil {
				t.Fatalf("scan: %v", err)
			}
			if !act.Legacy {
				t.Error("Legacy is not set")
			}
			if !reflect.DeepEqual(act.JvaultClaimClaimedJettons, tc.wantRewards) {
				t.Errorf("rewards = %v, want %v", act.JvaultClaimClaimedJettons, tc.wantRewards)
			}
			if !reflect.DeepEqual(act.JvaultClaimUnpairedJettons, tc.wantUnpaired) {
				t.Errorf("unpaired = %v, want %v", act.JvaultClaimUnpairedJettons, tc.wantUnpaired)
			}
			if !reflect.DeepEqual(act.JvaultClaimClaimedAmounts, tc.amounts) {
				t.Errorf("amounts = %v, want %v", act.JvaultClaimClaimedAmounts, tc.amounts)
			}
		})
	}
}

func TestScanLegacyRawActionWidening(t *testing.T) {
	sendUln := func(a *models.RawAction) any { return &a.LayerzeroSendUln }
	packetDstOapp := func(a *models.RawAction) any { return &a.LayerzeroPacketDstOapp }
	packetMessage := func(a *models.RawAction) any { return &a.LayerzeroPacketMessage }
	approveSigner := func(a *models.RawAction) any { return &a.MultisigApproveSignerIndex }

	act, err := scanLegacy(t,
		slot{field: sendUln, offset: 1, value: uint64Ptr(1<<63 + 5)},
		slot{field: packetDstOapp, offset: 1, value: int32Ptr(30101)},
		slot{field: packetDstOapp, offset: 3, value: int64Ptr(7)},
		slot{field: packetMessage, offset: 1, value: int64Ptr(8)},
		slot{field: approveSigner, offset: 1, value: int32Ptr(13)},
	)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if act.LayerzeroSendNativeFee == nil || act.LayerzeroSendNativeFee.String() != "9223372036854775813" {
		t.Errorf("native fee = %v", act.LayerzeroSendNativeFee)
	}
	if act.LayerzeroSendZroFee != nil {
		t.Errorf("zro fee = %v, want nil", act.LayerzeroSendZroFee)
	}
	if act.LayerzeroPacketSrcEid == nil || *act.LayerzeroPacketSrcEid != 30101 || act.LayerzeroPacketDstEid != nil {
		t.Errorf("eids = %v %v", act.LayerzeroPacketSrcEid, act.LayerzeroPacketDstEid)
	}
	if act.LayerzeroPacketNonce == nil || *act.LayerzeroPacketNonce != 7 {
		t.Errorf("nonce = %v", act.LayerzeroPacketNonce)
	}
	if act.LayerzeroDvnVerifyNonce == nil || *act.LayerzeroDvnVerifyNonce != 8 {
		t.Errorf("dvn nonce = %v", act.LayerzeroDvnVerifyNonce)
	}
	if act.MultisigApproveExitCode == nil || *act.MultisigApproveExitCode != 13 {
		t.Errorf("exit code = %v", act.MultisigApproveExitCode)
	}
}

func TestScanLegacyRawActionNegativeValue(t *testing.T) {
	packetDstOapp := func(a *models.RawAction) any { return &a.LayerzeroPacketDstOapp }
	approveSigner := func(a *models.RawAction) any { return &a.MultisigApproveSignerIndex }
	for name, s := range map[string]slot{
		"src_eid":   {field: packetDstOapp, offset: 1, value: int32Ptr(-1)},
		"nonce":     {field: packetDstOapp, offset: 3, value: int64Ptr(-1)},
		"exit_code": {field: approveSigner, offset: 1, value: int32Ptr(-1)},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := scanLegacy(t, s); err == nil {
				t.Error("negative value scanned without an error")
			}
		})
	}
}

func TestLegacyJvaultClaimAddressesCollected(t *testing.T) {
	amounts := func(a *models.RawAction) any { return &a.JvaultClaimClaimedAmounts }
	act, err := scanLegacy(t,
		slot{field: amounts, offset: -1, value: []models.AccountAddress{rowAsset}},
		slot{field: amounts, value: []string{}})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	collected := map[models.AccountAddress]bool{}
	parse.CollectAddressesFromAction(&collected, act)
	if !collected[rowAsset] {
		t.Error("claimed jetton of a mismatched claim was not collected")
	}

	paired := &models.RawAction{Legacy: true, JvaultClaimClaimedJettons: []models.RawActionAssetAmount{{Asset: "", Amount: "1"}}}
	collected = map[models.AccountAddress]bool{}
	parse.CollectAddressesFromAction(&collected, paired)
	if !collected[""] {
		t.Error("empty claimed jetton of a paired claim was not collected")
	}
}

func TestScanLegacyRawActionNftEscrow(t *testing.T) {
	const (
		escrowSource      = models.AccountAddress("0:5555555555555555555555555555555555555555555555555555555555555555")
		escrowDestination = models.AccountAddress("0:6666666666666666666666666666666666666666666666666666666666666666")
		escrowItem        = models.AccountAddress("0:7777777777777777777777777777777777777777777777777777777777777777")
	)
	baseSlots := func(typ string) []slot {
		return []slot{
			{field: func(a *models.RawAction) any { return &a.Type }, value: typ},
			{field: func(a *models.RawAction) any { return &a.Source }, value: addrPtr(escrowSource)},
			{field: func(a *models.RawAction) any { return &a.SourceSecondary }, value: addrPtr(rowSourceSecondary)},
			{field: func(a *models.RawAction) any { return &a.Destination }, value: addrPtr(escrowDestination)},
			{field: func(a *models.RawAction) any { return &a.DestinationSecondary }, value: addrPtr(rowDestSecondary)},
			{field: func(a *models.RawAction) any { return &a.Amount }, value: strPtr("5000000000")},
			{field: func(a *models.RawAction) any { return &a.Asset }, value: addrPtr(rowAsset)},
			{field: func(a *models.RawAction) any { return &a.AssetSecondary }, value: addrPtr(escrowItem)},
			{field: func(a *models.RawAction) any { return &a.NFTListingNFTItemIndex }, value: strPtr("42")},
			{field: func(a *models.RawAction) any { return &a.NFTListingFullPrice }, value: strPtr("5000000000")},
			{field: func(a *models.RawAction) any { return &a.NFTListingMarketplaceFee }, value: strPtr("250000000")},
			{field: func(a *models.RawAction) any { return &a.NFTListingMarketplaceFeeAddress }, value: addrPtr(payloadMarketplace)},
			{field: func(a *models.RawAction) any { return &a.NFTTransferNFTItemIndex }, value: strPtr("43")},
			{field: func(a *models.RawAction) any { return &a.NFTTransferQueryId }, value: strPtr("99")},
			{field: func(a *models.RawAction) any { return &a.NFTTransferPrice }, value: strPtr("6000000000")},
		}
	}
	for _, tc := range []struct {
		typ        string
		wantIndex  string
		wantFields []string
	}{
		{"nft_offer_create", "42", []string{"buyer", "offer", "nft_item", "nft_collection", "nft_item_index", "amount", "price", "fee_amount", "fee_address"}},
		{"nft_offer_cancel", "42", []string{"buyer", "offer", "nft_item", "nft_collection", "nft_item_index", "refund_amount", "fee_amount", "fee_address"}},
		{"nft_offer_expire", "42", []string{"buyer", "offer", "nft_item", "nft_collection", "nft_item_index", "refund_amount"}},
		{"nft_offer_signed_cancel", "42", []string{"buyer", "offer", "nft_item", "nft_collection", "nft_item_index", "refund_amount"}},
		{"nft_offer_accept", "43", []string{"buyer", "seller", "recipient", "offer", "nft_item", "nft_collection", "nft_item_index", "query_id", "price", "fee_amount", "fee_address"}},
		{"nft_fixed_sale_create", "42", []string{"depositor", "seller", "sale", "nft_item", "nft_collection", "nft_item_index", "price", "fee_amount", "fee_address"}},
		{"nft_fixed_sale_update", "42", []string{"seller", "sale", "nft_item", "nft_collection", "nft_item_index", "price", "fee_amount", "fee_address"}},
		{"nft_fixed_sale_purchase", "43", []string{"buyer", "seller", "recipient", "sale", "nft_item", "nft_collection", "nft_item_index", "query_id", "price", "fee_amount", "fee_address"}},
		{"nft_fixed_sale_cancel", "42", []string{"seller", "sale", "nft_item", "nft_collection", "nft_item_index"}},
	} {
		t.Run(tc.typ, func(t *testing.T) {
			raw, err := scanLegacy(t, baseSlots(tc.typ)...)
			if err != nil {
				t.Fatalf("scan: %v", err)
			}
			got, err := parse.ParseRawAction(raw)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			b, err := json.Marshal(got.Details)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			var fields map[string]any
			if err := json.Unmarshal(b, &fields); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if len(fields) != len(tc.wantFields) {
				t.Fatalf("fields = %v, want keys %v", fields, tc.wantFields)
			}
			for _, k := range tc.wantFields {
				if fields[k] == nil {
					t.Errorf("field %q is nil", k)
				}
			}
			if fields["nft_item_index"] != tc.wantIndex {
				t.Errorf("nft_item_index = %v, want %q", fields["nft_item_index"], tc.wantIndex)
			}
		})
	}
}
