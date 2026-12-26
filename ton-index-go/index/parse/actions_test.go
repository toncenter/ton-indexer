package parse_test

import (
	"testing"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
)

const (
	rowSourceSecondary = models.AccountAddress("0:1111111111111111111111111111111111111111111111111111111111111111")
	rowDestSecondary   = models.AccountAddress("0:2222222222222222222222222222222222222222222222222222222222222222")
	rowAsset           = models.AccountAddress("0:3333333333333333333333333333333333333333333333333333333333333333")
	payloadMarketplace = models.AccountAddress("0:4444444444444444444444444444444444444444444444444444444444444444")
)

func addrPtr(a models.AccountAddress) *models.AccountAddress { return &a }

// TestDetailsReadRowColumn pins the details fields with no payload key: each reads
// the envelope column the engine wrote on the same row.
// Every case also fills the column that must not be read, with a different address.
func TestDetailsReadRowColumn(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  models.RawAction
		pick func(*models.Action) (*models.AccountAddress, bool)
		want *models.AccountAddress
	}{
		{
			name: "evaa_supply.sender_jetton_wallet from source_secondary",
			raw: models.RawAction{
				Type:                 "evaa_supply",
				SourceSecondary:      addrPtr(rowSourceSecondary),
				DestinationSecondary: addrPtr(rowDestSecondary),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(models.ActionDetailsEvaaSupply)
				return details.SenderJettonWallet, ok
			},
			want: addrPtr(rowSourceSecondary),
		},
		{
			name: "evaa_supply.sender_jetton_wallet stays null without source_secondary",
			raw: models.RawAction{
				Type:                 "evaa_supply",
				DestinationSecondary: addrPtr(rowDestSecondary),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(models.ActionDetailsEvaaSupply)
				return details.SenderJettonWallet, ok
			},
			want: nil,
		},
		{
			name: "coffee_create_pool.pool_creator_contract from destination_secondary",
			raw: models.RawAction{
				Type:                 "coffee_create_pool",
				SourceSecondary:      addrPtr(rowSourceSecondary),
				DestinationSecondary: addrPtr(rowDestSecondary),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(models.ActionDetailsCoffeeCreatePool)
				return details.PoolCreatorContract, ok
			},
			want: addrPtr(rowDestSecondary),
		},
		{
			name: "coffee_create_pool.pool_creator_contract stays null without destination_secondary",
			raw: models.RawAction{
				Type:            "coffee_create_pool",
				SourceSecondary: addrPtr(rowSourceSecondary),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(models.ActionDetailsCoffeeCreatePool)
				return details.PoolCreatorContract, ok
			},
			want: nil,
		},
		{
			name: "coffee_create_pool_creator.provided_asset from the row asset",
			raw: models.RawAction{
				Type:                 "coffee_create_pool_creator",
				DestinationSecondary: addrPtr(rowDestSecondary),
				Asset:                addrPtr(rowAsset),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(models.ActionDetailsCoffeeCreatePoolCreator)
				return details.ProvidedAsset, ok
			},
			want: addrPtr(rowAsset),
		},
		{
			name: "coffee_create_pool_creator.provided_asset stays null without a row asset",
			raw: models.RawAction{
				Type:                 "coffee_create_pool_creator",
				DestinationSecondary: addrPtr(rowDestSecondary),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(models.ActionDetailsCoffeeCreatePoolCreator)
				return details.ProvidedAsset, ok
			},
			want: nil,
		},
		{
			name: "coffee_create_pool_creator.asset1 from row asset2",
			raw: models.RawAction{
				Type:            "coffee_create_pool_creator",
				Asset:           addrPtr(rowAsset),
				Asset2:          addrPtr(rowSourceSecondary),
				Asset2Secondary: addrPtr(rowDestSecondary),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(models.ActionDetailsCoffeeCreatePoolCreator)
				return details.Asset1, ok
			},
			want: addrPtr(rowSourceSecondary),
		},
		{
			name: "coffee_create_pool_creator.asset2 from row asset2_secondary",
			raw: models.RawAction{
				Type:            "coffee_create_pool_creator",
				Asset:           addrPtr(rowAsset),
				Asset2:          addrPtr(rowSourceSecondary),
				Asset2Secondary: addrPtr(rowDestSecondary),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(models.ActionDetailsCoffeeCreatePoolCreator)
				return details.Asset2, ok
			},
			want: addrPtr(rowDestSecondary),
		},
		{
			name: "nft_put_on_sale.marketplace_address from the payload address",
			raw: models.RawAction{
				Type:                          "nft_put_on_sale",
				DestinationSecondary:          addrPtr(rowDestSecondary),
				NFTTransferMarketplaceAddress: addrPtr(payloadMarketplace),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(*models.ActionDetailsNftPutOnSale)
				return details.MarketplaceAddress, ok
			},
			want: addrPtr(payloadMarketplace),
		},
		{
			name: "nft_put_on_sale.marketplace_address stays null without the payload key",
			raw: models.RawAction{
				Type:                 "nft_put_on_sale",
				DestinationSecondary: addrPtr(rowDestSecondary),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(*models.ActionDetailsNftPutOnSale)
				return details.MarketplaceAddress, ok
			},
			want: nil,
		},
		{
			name: "nft_put_on_auction.marketplace_address from the payload address",
			raw: models.RawAction{
				Type:                          "nft_put_on_auction",
				DestinationSecondary:          addrPtr(rowDestSecondary),
				NFTTransferMarketplaceAddress: addrPtr(payloadMarketplace),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(*models.ActionDetailsNftPutOnAuction)
				return details.MarketplaceAddress, ok
			},
			want: addrPtr(payloadMarketplace),
		},
		{
			name: "nft_put_on_auction.marketplace_address stays null without the payload key",
			raw: models.RawAction{
				Type:                 "nft_put_on_auction",
				DestinationSecondary: addrPtr(rowDestSecondary),
			},
			pick: func(action *models.Action) (*models.AccountAddress, bool) {
				details, ok := action.Details.(*models.ActionDetailsNftPutOnAuction)
				return details.MarketplaceAddress, ok
			},
			want: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			action, err := parse.ParseRawAction(&tc.raw)
			if err != nil {
				t.Fatalf("ParseRawAction: %v", err)
			}
			got, ok := tc.pick(action)
			if !ok {
				t.Fatalf("details = %T", action.Details)
			}
			if !addrEqual(got, tc.want) {
				t.Errorf("got %s, want %s", addrString(got), addrString(tc.want))
			}
		})
	}
}

// TestNftAuctionMarketplaceNameFromPayloadAddress pins the auction name lookup to the
// payload address the API reports, rather than the row column the engine leaves unset.
func TestNftAuctionMarketplaceNameFromPayloadAddress(t *testing.T) {
	saved := parse.MarketplaceCache
	parse.MarketplaceCache = map[string]string{string(payloadMarketplace): "getgems"}
	t.Cleanup(func() { parse.MarketplaceCache = saved })

	raw := &models.RawAction{
		Type:                          "nft_put_on_auction",
		DestinationSecondary:          addrPtr(rowDestSecondary),
		NFTTransferMarketplaceAddress: addrPtr(payloadMarketplace),
	}
	action, err := parse.ParseRawAction(raw)
	if err != nil {
		t.Fatalf("ParseRawAction: %v", err)
	}
	details, ok := action.Details.(*models.ActionDetailsNftPutOnAuction)
	if !ok {
		t.Fatalf("details = %T", action.Details)
	}
	if details.Marketplace == nil || *details.Marketplace != "getgems" {
		t.Errorf("marketplace = %s, want getgems from the payload address", addrString(details.MarketplaceAddress))
	}
	if !addrEqual(details.MarketplaceAddress, addrPtr(payloadMarketplace)) {
		t.Errorf("marketplace_address = %s, want %s", addrString(details.MarketplaceAddress), payloadMarketplace)
	}
}

func strPtr(s string) *string { return &s }

func strString(s *string) string {
	if s == nil {
		return "null"
	}
	return *s
}

// TestLegacyRowSelectors pins the eight details fields whose source column depends on the
// Legacy flag. Each case fills every candidate column with a distinct value.
func TestLegacyRowSelectors(t *testing.T) {
	saved := parse.MarketplaceCache
	parse.MarketplaceCache = map[string]string{string(rowDestSecondary): "legacy-mp", string(payloadMarketplace): "payload-mp"}
	t.Cleanup(func() { parse.MarketplaceCache = saved })

	for _, tc := range []struct {
		name        string
		raw         models.RawAction
		pick        func(details any) string
		wantLegacy  string
		wantPayload string
	}{
		{
			name: "nft_put_on_sale.marketplace_address",
			raw: models.RawAction{Type: "nft_put_on_sale", DestinationSecondary: addrPtr(rowDestSecondary),
				NFTTransferMarketplaceAddress: addrPtr(payloadMarketplace)},
			pick: func(d any) string {
				details := d.(*models.ActionDetailsNftPutOnSale)
				return addrString(details.MarketplaceAddress) + " " + strString(details.Marketplace)
			},
			wantLegacy:  string(rowDestSecondary) + " payload-mp",
			wantPayload: string(payloadMarketplace) + " payload-mp",
		},
		{
			name: "nft_put_on_auction.marketplace_address and name",
			raw: models.RawAction{Type: "nft_put_on_auction", DestinationSecondary: addrPtr(rowDestSecondary),
				NFTTransferMarketplaceAddress: addrPtr(payloadMarketplace)},
			pick: func(d any) string {
				details := d.(*models.ActionDetailsNftPutOnAuction)
				return addrString(details.MarketplaceAddress) + " " + strString(details.Marketplace)
			},
			wantLegacy:  string(rowDestSecondary) + " legacy-mp",
			wantPayload: string(payloadMarketplace) + " payload-mp",
		},
		{
			name: "evaa_supply.sender_jetton_wallet",
			raw: models.RawAction{Type: "evaa_supply", SourceSecondary: addrPtr(rowSourceSecondary),
				EvaaSupplySenderJettonWallet: addrPtr(rowAsset)},
			pick: func(d any) string {
				return addrString(d.(models.ActionDetailsEvaaSupply).SenderJettonWallet)
			},
			wantLegacy:  string(rowAsset),
			wantPayload: string(rowSourceSecondary),
		},
		{
			name: "coffee_create_pool.pool_creator_contract",
			raw: models.RawAction{Type: "coffee_create_pool", DestinationSecondary: addrPtr(rowDestSecondary),
				CoffeeCreatePoolPoolCreatorContract: addrPtr(rowAsset)},
			pick: func(d any) string {
				return addrString(d.(models.ActionDetailsCoffeeCreatePool).PoolCreatorContract)
			},
			wantLegacy:  string(rowAsset),
			wantPayload: string(rowDestSecondary),
		},
		{
			name: "cocoon_client_increase_stake.new_stake",
			raw: models.RawAction{Type: "cocoon_client_increase_stake", Amount: strPtr("10"),
				CocoonClientIncreaseStakeNewStake: strPtr("20")},
			pick: func(d any) string {
				return strString(d.(models.ActionDetailsCocoonClientIncreaseStake).NewStake)
			},
			wantLegacy:  "20",
			wantPayload: "10",
		},
		{
			name: "cocoon_client_withdraw.withdraw_amount",
			raw: models.RawAction{Type: "cocoon_client_withdraw", Amount: strPtr("10"),
				CocoonClientWithdrawWithdrawAmount: strPtr("20")},
			pick: func(d any) string {
				return strString(d.(models.ActionDetailsCocoonClientWithdraw).WithdrawAmount)
			},
			wantLegacy:  "20",
			wantPayload: "10",
		},
		{
			name: "tgbtc_dkg_log_fallback.timestamp",
			raw: models.RawAction{Type: "tgbtc_dkg_log_fallback", Value: strPtr("111"),
				Extra: map[string]interface{}{"timestamp": "222"}},
			pick: func(d any) string {
				return strString(d.(*models.ActionDetailsDkgLogFallback).Timestamp)
			},
			wantLegacy:  "111",
			wantPayload: "222",
		},
		{
			name: "change_wallet_key.new_public_key",
			raw: models.RawAction{Type: "change_wallet_key",
				Extra: map[string]interface{}{"new_public_key": "old-key", "pubkey": "new-key"}},
			pick: func(d any) string {
				return strString(d.(models.ActionDetailsChangeWalletKey).NewPublicKey)
			},
			wantLegacy:  "old-key",
			wantPayload: "new-key",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, legacy := range []bool{true, false} {
				raw := tc.raw
				raw.Legacy = legacy
				action, err := parse.ParseRawAction(&raw)
				if err != nil {
					t.Fatalf("ParseRawAction: %v", err)
				}
				want := tc.wantPayload
				if legacy {
					want = tc.wantLegacy
				}
				if got := tc.pick(action.Details); got != want {
					t.Errorf("Legacy=%v: got %q, want %q", legacy, got, want)
				}
			}
		})
	}
}

func TestLegacyEvaaSupplySenderCollected(t *testing.T) {
	raw := &models.RawAction{EvaaSupplySenderJettonWallet: addrPtr(rowAsset)}
	for _, legacy := range []bool{true, false} {
		raw.Legacy = legacy
		collected := map[models.AccountAddress]bool{}
		parse.CollectAddressesFromAction(&collected, raw)
		if got := collected[rowAsset]; got != legacy {
			t.Errorf("Legacy=%v: sender collected = %v", legacy, got)
		}
	}
}

func addrEqual(got, want *models.AccountAddress) bool {
	if got == nil || want == nil {
		return got == want
	}
	return *got == *want
}

func addrString(a *models.AccountAddress) string {
	if a == nil {
		return "null"
	}
	return string(*a)
}

// TestJettonSwapMinOutAmount pins that any exchange with a known minimum returns it, zero included.
// The frozen baseline covers the rows without one.
func TestJettonSwapMinOutAmount(t *testing.T) {
	for _, dex := range []string{"stonfi", "stonfi_v2", "dedust", "dedust_v2", "tonco"} {
		action, err := parse.ParseRawAction(&models.RawAction{
			Type:                   "jetton_swap",
			JettonSwapDex:          strPtr(dex),
			JettonSwapMinOutAmount: strPtr("0"),
		})
		if err != nil {
			t.Fatal(err)
		}
		details, ok := action.Details.(*models.ActionDetailsToncoJettonSwap)
		if !ok || strString(details.MinOutAmount) != "0" {
			t.Errorf("%s: details = %+v, want min_out_amount 0", dex, action.Details)
		}
	}
}
