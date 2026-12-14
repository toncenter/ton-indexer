package parse

import (
	"errors"
	"fmt"
	"math/big"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

// ErrNullPayload is returned by ScanRawAction together with the action's key columns when
// the stored payload is NULL.
var ErrNullPayload = errors.New("null action payload")

// ScanLegacyRawAction scans one row of the per-type column projection into a RawAction
// and marks it Legacy.
func ScanLegacyRawAction(row pgx.Row) (*models.RawAction, error) {
	var act models.RawAction
	var (
		exitCode       *int32
		claimedJettons []models.AccountAddress
		nativeFee      pgtype.Numeric
		zroFee         pgtype.Numeric
		srcEid         *int32
		dstEid         *int32
	)
	err := row.Scan(
		&act.TraceId,
		&act.ActionId,
		&act.StartLt,
		&act.EndLt,
		&act.StartUtime,
		&act.EndUtime,
		&act.TraceEndLt,
		&act.TraceEndUtime,
		&act.TraceMcSeqnoEnd,
		&act.Source,
		&act.SourceSecondary,
		&act.Destination,
		&act.DestinationSecondary,
		&act.Asset,
		&act.AssetSecondary,
		&act.Asset2,
		&act.Asset2Secondary,
		&act.Opcode,
		&act.TxHashes,
		&act.Type,
		&act.TonTransferContent,
		&act.TonTransferEncrypted,
		&act.Value,
		&act.Amount,
		&act.JettonTransferResponseDestination,
		&act.JettonTransferForwardAmount,
		&act.JettonTransferQueryId,
		&act.JettonTransferCustomPayload,
		&act.JettonTransferForwardPayload,
		&act.JettonTransferComment,
		&act.JettonTransferIsEncryptedComment,
		&act.NFTTransferIsPurchase,
		&act.NFTTransferPrice,
		&act.NFTTransferQueryId,
		&act.NFTTransferCustomPayload,
		&act.NFTTransferForwardPayload,
		&act.NFTTransferForwardAmount,
		&act.NFTTransferResponseDestination,
		&act.NFTTransferNFTItemIndex,
		&act.NFTTransferMarketplace,
		&act.NFTTransferRealPrevOwner,
		&act.NFTTransferMarketplaceAddress,
		&act.NFTTransferPayoutAmount,
		&act.NFTTransferPayoutCommentEncrypted,
		&act.NFTTransferPayoutCommentEncoded,
		&act.NFTTransferPayoutComment,
		&act.NFTTransferRoyaltyAmount,
		&act.NFTListingNFTItemIndex,
		&act.NFTListingFullPrice,
		&act.NFTListingMarketplaceFee,
		&act.NFTListingRoyaltyAmount,
		&act.NFTListingMarketplaceFeeFactor,
		&act.NFTListingMarketplaceFeeBase,
		&act.NFTListingRoyaltyFeeBase,
		&act.NFTListingMaxBid,
		&act.NFTListingMinBid,
		&act.NFTListingMarketplaceFeeAddress,
		&act.NFTListingRoyaltyAddress,
		&act.NFTListingMarketplace,
		&act.JettonSwapDex,
		&act.JettonSwapSender,
		&act.JettonSwapDexIncomingTransferAmount,
		&act.JettonSwapDexIncomingTransferAsset,
		&act.JettonSwapDexIncomingTransferSource,
		&act.JettonSwapDexIncomingTransferDestination,
		&act.JettonSwapDexIncomingTransferSourceJettonWallet,
		&act.JettonSwapDexIncomingTransferDestinationJettonWallet,
		&act.JettonSwapDexOutgoingTransferAmount,
		&act.JettonSwapDexOutgoingTransferAsset,
		&act.JettonSwapDexOutgoingTransferSource,
		&act.JettonSwapDexOutgoingTransferDestination,
		&act.JettonSwapDexOutgoingTransferSourceJettonWallet,
		&act.JettonSwapDexOutgoingTransferDestinationJettonWallet,
		&act.JettonSwapPeerSwaps,
		&act.JettonSwapMinOutAmount,
		&act.ChangeDNSRecordKey,
		&act.ChangeDNSRecordValueSchema,
		&act.ChangeDNSRecordValue,
		&act.ChangeDNSRecordFlags,
		&act.NFTMintNFTItemIndex,
		&act.DexWithdrawLiquidityDataDex,
		&act.DexWithdrawLiquidityDataAmount1,
		&act.DexWithdrawLiquidityDataAmount2,
		&act.DexWithdrawLiquidityDataAsset1Out,
		&act.DexWithdrawLiquidityDataAsset2Out,
		&act.DexWithdrawLiquidityDataUserJettonWallet1,
		&act.DexWithdrawLiquidityDataUserJettonWallet2,
		&act.DexWithdrawLiquidityDataDexJettonWallet1,
		&act.DexWithdrawLiquidityDataDexJettonWallet2,
		&act.DexWithdrawLiquidityDataLpTokensBurnt,
		&act.DexWithdrawLiquidityDataBurnedNFTIndex,
		&act.DexWithdrawLiquidityDataBurnedNFTAddress,
		&act.DexWithdrawLiquidityDataTickLower,
		&act.DexWithdrawLiquidityDataTickUpper,
		&act.DexDepositLiquidityDataDex,
		&act.DexDepositLiquidityDataAmount1,
		&act.DexDepositLiquidityDataAmount2,
		&act.DexDepositLiquidityDataAsset1,
		&act.DexDepositLiquidityDataAsset2,
		&act.DexDepositLiquidityDataUserJettonWallet1,
		&act.DexDepositLiquidityDataUserJettonWallet2,
		&act.DexDepositLiquidityDataLpTokensMinted,
		&act.DexDepositLiquidityDataTargetAsset1,
		&act.DexDepositLiquidityDataTargetAsset2,
		&act.DexDepositLiquidityDataTargetAmount1,
		&act.DexDepositLiquidityDataTargetAmount2,
		&act.DexDepositLiquidityDataVaultExcesses,
		&act.DexDepositLiquidityDataTickLower,
		&act.DexDepositLiquidityDataTickUpper,
		&act.DexDepositLiquidityDataNFTIndex,
		&act.DexDepositLiquidityDataNFTAddress,
		&act.StakingDataProvider,
		&act.StakingDataTsNft,
		&act.StakingDataTokensBurnt,
		&act.StakingDataTokensMinted,
		&act.Success,
		&act.Finality,
		&act.TraceExternalHash,
		&act.TraceExternalHashNorm,
		&act.ExtraCurrencies,
		&act.MultisigCreateOrderQueryId,
		&act.MultisigCreateOrderOrderSeqno,
		&act.MultisigCreateOrderIsCreatedBySigner,
		&act.MultisigCreateOrderIsSignedByCreator,
		&act.MultisigCreateOrderCreatorIndex,
		&act.MultisigCreateOrderExpirationDate,
		&act.MultisigCreateOrderOrderBoc,
		&act.MultisigApproveSignerIndex,
		&exitCode,
		&act.MultisigExecuteQueryId,
		&act.MultisigExecuteOrderSeqno,
		&act.MultisigExecuteExpirationDate,
		&act.MultisigExecuteApprovalsNum,
		&act.MultisigExecuteSignersHash,
		&act.MultisigExecuteOrderBoc,
		&act.VestingSendMessageQueryId,
		&act.VestingSendMessageMessageBoc,
		&act.VestingAddWhitelistQueryId,
		&act.VestingAddWhitelistAccountsAdded,
		&act.EvaaSupplySenderJettonWallet,
		&act.EvaaSupplyRecipientJettonWallet,
		&act.EvaaSupplyMasterJettonWallet,
		&act.EvaaSupplyMaster,
		&act.EvaaSupplyAssetId,
		&act.EvaaSupplyIsTon,
		&act.EvaaWithdrawRecipientJettonWallet,
		&act.EvaaWithdrawMasterJettonWallet,
		&act.EvaaWithdrawMaster,
		&act.EvaaWithdrawFailReason,
		&act.EvaaWithdrawAssetId,
		&act.EvaaLiquidateFailReason,
		&act.EvaaLiquidateDebtAmount,
		&act.EvaaLiquidateAssetId,
		&claimedJettons,
		&act.JvaultClaimClaimedAmounts,
		&act.JvaultStakePeriod,
		&act.JvaultStakeMintedStakeJettons,
		&act.JvaultStakeStakeWallet,
		&act.ToncoDeployPoolJetton0RouterWallet,
		&act.ToncoDeployPoolJetton1RouterWallet,
		&act.ToncoDeployPoolJetton0Minter,
		&act.ToncoDeployPoolJetton1Minter,
		&act.ToncoDeployPoolTickSpacing,
		&act.ToncoDeployPoolInitialPriceX96,
		&act.ToncoDeployPoolProtocolFee,
		&act.ToncoDeployPoolLpFeeBase,
		&act.ToncoDeployPoolLpFeeCurrent,
		&act.ToncoDeployPoolPoolActive,
		&act.CoffeeCreatePoolAmount1,
		&act.CoffeeCreatePoolAmount2,
		&act.CoffeeCreatePoolInitiator1,
		&act.CoffeeCreatePoolInitiator2,
		&act.CoffeeCreatePoolProvidedAsset,
		&act.CoffeeCreatePoolLpTokensMinted,
		&act.CoffeeCreatePoolPoolCreatorContract,
		&act.CoffeeStakingDepositMintedItemAddress,
		&act.CoffeeStakingDepositMintedItemIndex,
		&act.CoffeeStakingWithdrawNftAddress,
		&act.CoffeeStakingWithdrawNftIndex,
		&act.CoffeeStakingWithdrawPoints,
		&act.LayerzeroSendSendRequestId,
		&act.LayerzeroSendMsglibManager,
		&act.LayerzeroSendMsglib,
		&act.LayerzeroSendUln,
		&nativeFee,
		&zroFee,
		&act.LayerzeroSendEndpoint,
		&act.LayerzeroSendChannel,
		&act.LayerzeroPacketSrcOapp,
		&act.LayerzeroPacketDstOapp,
		&srcEid,
		&dstEid,
		&act.LayerzeroPacketNonce,
		&act.LayerzeroPacketGuid,
		&act.LayerzeroPacketMessage,
		&act.LayerzeroDvnVerifyNonce,
		&act.LayerzeroDvnVerifyStatus,
		&act.LayerzeroDvnVerifyDvn,
		&act.LayerzeroDvnVerifyProxy,
		&act.LayerzeroDvnVerifyUln,
		&act.LayerzeroDvnVerifyUlnConnection,
		&act.CocoonWorkerPayoutPayoutType,
		&act.CocoonWorkerPayoutQueryId,
		&act.CocoonWorkerPayoutNewTokens,
		&act.CocoonWorkerPayoutWorkerState,
		&act.CocoonWorkerPayoutWorkerTokens,
		&act.CocoonProxyPayoutQueryId,
		&act.CocoonProxyChargeQueryId,
		&act.CocoonProxyChargeNewTokensUsed,
		&act.CocoonProxyChargeExpectedAddress,
		&act.CocoonClientTopUpQueryId,
		&act.CocoonRegisterProxyQueryId,
		&act.CocoonUnregisterProxyQueryId,
		&act.CocoonUnregisterProxySeqno,
		&act.CocoonClientRegisterQueryId,
		&act.CocoonClientRegisterNonce,
		&act.CocoonClientChangeSecretHashQueryId,
		&act.CocoonClientChangeSecretHashNewSecretHash,
		&act.CocoonClientRequestRefundQueryId,
		&act.CocoonClientRequestRefundViaWallet,
		&act.CocoonGrantRefundQueryId,
		&act.CocoonGrantRefundNewTokensUsed,
		&act.CocoonGrantRefundExpectedAddress,
		&act.CocoonClientIncreaseStakeQueryId,
		&act.CocoonClientIncreaseStakeNewStake,
		&act.CocoonClientWithdrawQueryId,
		&act.CocoonClientWithdrawWithdrawAmount,
		&act.Extra,
		&act.AncestorType,
		&act.Accounts,
	)
	if err != nil {
		return nil, err
	}
	act.Legacy = true
	if err := convertLegacyFields(&act, exitCode, claimedJettons, nativeFee, zroFee, srcEid, dstEid); err != nil {
		return nil, fmt.Errorf("trace_id=%v action_id=%v: %w", act.TraceId, act.ActionId, err)
	}
	return &act, nil
}

func convertLegacyFields(act *models.RawAction, exitCode *int32, claimedJettons []models.AccountAddress,
	nativeFee, zroFee pgtype.Numeric, srcEid, dstEid *int32) error {
	var err error
	if act.MultisigApproveExitCode, err = toUint32("multisig exit_code", exitCode); err != nil {
		return err
	}
	if act.LayerzeroPacketSrcEid, err = toUint32("layerzero src_eid", srcEid); err != nil {
		return err
	}
	if act.LayerzeroPacketDstEid, err = toUint32("layerzero dst_eid", dstEid); err != nil {
		return err
	}
	if act.LayerzeroSendNativeFee, err = numericToBigInt("layerzero native_fee", nativeFee); err != nil {
		return err
	}
	if act.LayerzeroSendZroFee, err = numericToBigInt("layerzero zro_fee", zroFee); err != nil {
		return err
	}

	if len(claimedJettons) != len(act.JvaultClaimClaimedAmounts) {
		act.JvaultClaimUnpairedJettons = claimedJettons
		return nil
	}
	for i, jetton := range claimedJettons {
		act.JvaultClaimClaimedJettons = append(act.JvaultClaimClaimedJettons, models.RawActionAssetAmount{
			Asset:  jetton,
			Amount: act.JvaultClaimClaimedAmounts[i],
		})
	}
	return nil
}

func toUint32(field string, v *int32) (*uint32, error) {
	if v == nil {
		return nil, nil
	}
	if *v < 0 {
		return nil, fmt.Errorf("%s: negative value %d", field, *v)
	}
	u := uint32(*v)
	return &u, nil
}

func numericToBigInt(field string, n pgtype.Numeric) (*big.Int, error) {
	if !n.Valid {
		return nil, nil
	}
	if n.NaN || n.InfinityModifier != pgtype.Finite || n.Int == nil {
		return nil, fmt.Errorf("%s: non-finite numeric", field)
	}
	num := new(big.Int).Set(n.Int)
	if n.Exp > 0 {
		mul := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n.Exp)), nil)
		num.Mul(num, mul)
	} else if n.Exp < 0 {
		div := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(-n.Exp)), nil)
		rem := new(big.Int)
		num.DivMod(num, div, rem)
		if rem.Sign() != 0 {
			return nil, fmt.Errorf("%s: non-integer numeric", field)
		}
	}
	if num.Sign() < 0 {
		return nil, fmt.Errorf("%s: negative value %s", field, num.String())
	}
	return num, nil
}
