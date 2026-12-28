package parse

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

func TestParseRawActionStakeWithdrawalRequest(t *testing.T) {
	strPtr := func(s string) *string { return &s }
	addrPtr := func(s string) *models.AccountAddress {
		a := models.AccountAddress(s)
		return &a
	}

	stakeHolder := addrPtr("0:1111111111111111111111111111111111111111111111111111111111111111")
	pool := addrPtr("0:2222222222222222222222222222222222222222222222222222222222222222")
	payoutNft := addrPtr("0:3333333333333333333333333333333333333333333333333333333333333333")
	asset := addrPtr("0:4444444444444444444444444444444444444444444444444444444444444444")

	tests := []struct {
		name             string
		provider         *string
		amount           *string
		payoutNft        *models.AccountAddress
		tokensMinted     *string
		wantProvider     *string
		wantTokensBurnt  *string
		wantTokensMinted *string
	}{
		{
			name:            "liquid_staking",
			provider:        strPtr("liquid_staking"),
			amount:          strPtr("2500000000"),
			payoutNft:       payoutNft,
			wantProvider:    strPtr("liquid_staking"),
			wantTokensBurnt: strPtr("2500000000"),
		},
		{
			name:            "tonstakers_alias",
			provider:        strPtr("tonstakers"),
			amount:          strPtr("2500000000"),
			payoutNft:       payoutNft,
			wantProvider:    strPtr("liquid_staking"),
			wantTokensBurnt: strPtr("2500000000"),
		},
		{
			name:             "ethena",
			provider:         strPtr("ethena"),
			amount:           strPtr("199000000"),
			tokensMinted:     strPtr("250000000"),
			wantProvider:     strPtr("ethena"),
			wantTokensBurnt:  strPtr("199000000"),
			wantTokensMinted: strPtr("250000000"),
		},
		{
			name:         "nominator",
			provider:     strPtr("nominator"),
			amount:       strPtr("100000000"),
			wantProvider: strPtr("nominator"),
		},
		{
			name:   "nil_provider",
			amount: strPtr("100000000"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw := &models.RawAction{
				Type:                    "stake_withdrawal_request",
				Source:                  stakeHolder,
				Destination:             pool,
				Asset:                   asset,
				Amount:                  tc.amount,
				StakingDataProvider:     tc.provider,
				StakingDataTsNft:        tc.payoutNft,
				StakingDataTokensMinted: tc.tokensMinted,
			}

			act, err := ParseRawAction(raw)
			if err != nil {
				t.Fatalf("ParseRawAction() unexpected error: %v", err)
			}

			got, ok := act.Details.(*models.ActionDetailsWithdrawStakeRequest)
			if !ok {
				t.Fatalf("act.Details type = %T, want *models.ActionDetailsWithdrawStakeRequest", act.Details)
			}

			want := models.ActionDetailsWithdrawStakeRequest{
				Provider:     tc.wantProvider,
				StakeHolder:  stakeHolder,
				Pool:         pool,
				PayoutNft:    tc.payoutNft,
				Asset:        asset,
				TokensBurnt:  tc.wantTokensBurnt,
				TokensMinted: tc.wantTokensMinted,
			}
			if !reflect.DeepEqual(*got, want) {
				gotJSON, _ := json.Marshal(got)
				wantJSON, _ := json.Marshal(&want)
				t.Fatalf("details = %s, want %s", gotJSON, wantJSON)
			}
		})
	}
}
