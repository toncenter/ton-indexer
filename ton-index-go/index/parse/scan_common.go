package parse

import (
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
)

// Parsing
func ParseBlockId(str string) (*models.BlockId, error) {
	str = strings.Trim(str, "()")
	parts := strings.Split(str, ",")
	var workchain int64
	var shard int64
	var seqno int64
	var err error
	if workchain, err = strconv.ParseInt(parts[0], 10, 32); err != nil {
		return nil, err
	}
	if shard, err = strconv.ParseInt(parts[1], 10, 64); err != nil {
		return nil, err
	}
	if seqno, err = strconv.ParseInt(parts[2], 10, 32); err != nil {
		return nil, err
	}
	return &models.BlockId{Workchain: int32(workchain), Shard: models.ShardId(shard), Seqno: int32(seqno)}, nil
}

func ParseBlockIdList(str string) ([]models.BlockId, error) {
	str = strings.Trim(str, "{}")

	var result []models.BlockId
	var start int
	for i, r := range str {
		switch r {
		case '(':
			start = i
		case ')':
			loc, err := ParseBlockId(str[start : i+1])
			if err != nil {
				return nil, err
			}
			result = append(result, *loc)
		}
	}
	return result, nil
}

// blockColumns are the blocks columns that ScanBlock reads, in its order.
var blockColumns = []string{
	"workchain", "shard", "seqno", "root_hash", "file_hash", "mc_block_seqno",
	"global_id", "version", "after_merge", "before_split", "after_split", "want_merge",
	"want_split", "key_block", "vert_seqno_incr", "flags", "gen_utime", "start_lt",
	"end_lt", "validator_list_hash_short", "gen_catchain_seqno", "min_ref_mc_seqno",
	"prev_key_block_seqno", "vert_seqno", "master_ref_seqno", "rand_seed", "created_by",
	"tx_count", "prev_blocks",
}

// BlockColumns returns the select list for ScanBlock, qualified with alias.
// The blocks table can have more columns than ScanBlock reads.
func BlockColumns(alias string) string {
	cols := make([]string, len(blockColumns))
	for i, col := range blockColumns {
		cols[i] = alias + "." + col
	}
	return strings.Join(cols, ", ")
}

// query to model
func ScanBlock(row pgx.Row) (*models.Block, error) {
	var blk models.Block
	var prev_blocks_str string
	var mcBlockSeqno int32
	err := row.Scan(&blk.Workchain, &blk.Shard, &blk.Seqno, &blk.RootHash,
		&blk.FileHash, &mcBlockSeqno, &blk.GlobalId, &blk.Version, &blk.AfterMerge,
		&blk.BeforeSplit, &blk.AfterSplit, &blk.WantMerge, &blk.WantSplit,
		&blk.KeyBlock, &blk.VertSeqnoIncr, &blk.Flags, &blk.GenUtime,
		&blk.StartLt, &blk.EndLt, &blk.ValidatorListHashShort,
		&blk.GenCatchainSeqno, &blk.MinRefMcSeqno, &blk.PrevKeyBlockSeqno,
		&blk.VertSeqno, &blk.MasterRefSeqno, &blk.RandSeed, &blk.CreatedBy,
		&blk.TxCount, &prev_blocks_str)
	if err != nil {
		return nil, err
	}
	blk.MasterchainBlockRef = models.BlockId{
		Workchain: -1,
		Shard:     models.ShardId(-9223372036854775808),
		Seqno:     mcBlockSeqno,
	}

	if prev_blocks, err := ParseBlockIdList(prev_blocks_str); err != nil {
		return nil, err
	} else {
		blk.PrevBlocks = prev_blocks
	}
	return &blk, nil
}

const EmptyCellHash models.HashType = "lqKW0iTyhcZ77pPDD4owkVfw2qNdxbh+QQt4YwoJz8c="
const EmptyCellBOC models.BytesType = "te6cckEBAQEAAgAAAEysuc0="

func messageContent(hash *models.HashType, content models.MessageContent) *models.MessageContent {
	if hash != nil && *hash == EmptyCellHash {
		return &models.MessageContent{Hash: hash, Body: new(EmptyCellBOC)}
	}
	if content.Hash == nil {
		return nil
	}
	return &content
}

func ScanMessageWithContent(row pgx.Row) (*models.Message, error) {
	var m models.Message
	var body models.MessageContent
	var init_state models.MessageContent

	err := row.Scan(&m.TxHash, &m.TxLt, &m.MsgHash, &m.Direction, &m.TraceId, &m.Source, &m.Destination,
		&m.Value, &m.ValueExtraCurrencies, &m.FwdFee, &m.IhrFee, &m.ExtraFlags, &m.CreatedLt, &m.CreatedAt, &m.Opcode,
		&m.IhrDisabled, &m.Bounce, &m.Bounced, &m.ImportFee, &m.BodyHash, &m.InitStateHash, &m.MsgHashNorm,
		&m.InMsgTxHash, &m.OutMsgTxHash, &body.Hash, &body.Body, &init_state.Hash, &init_state.Body)
	if err != nil {
		return nil, err
	}
	m.MessageContent = messageContent(m.BodyHash, body)
	m.InitState = messageContent(m.InitStateHash, init_state)
	return &m, nil
}

func ScanMessageContent(row pgx.Row) (*models.MessageContent, error) {
	var mc models.MessageContent
	err := row.Scan(&mc.Hash, &mc.Body)
	if err != nil {
		return nil, err
	}
	return &mc, nil
}

func ScanTrace(row pgx.Row) (*models.Trace, error) {
	var trace models.Trace
	err := row.Scan(&trace.TraceId, &trace.ExternalHash, &trace.McSeqnoStart, &trace.McSeqnoEnd,
		&trace.StartLt, &trace.StartUtime, &trace.EndLt, &trace.EndUtime,
		&trace.TraceMeta.TraceState, &trace.TraceMeta.Messages, &trace.TraceMeta.Transactions,
		&trace.TraceMeta.PendingMessages, &trace.TraceMeta.ClassificationState)

	if err != nil {
		return nil, err
	}
	return &trace, nil
}
func ScanTransaction(row pgx.Row) (*models.Transaction, error) {
	var t models.Transaction
	var before, after models.AccountState
	t.OutMsgs = []*models.Message{}

	var st models.StoragePhase
	var cr models.CreditPhase
	var co models.ComputePhase
	var ac models.ActionPhase
	var bo models.BouncePhase
	var sp models.SplitInfo
	var ms1 models.MsgSize
	var ms2 models.MsgSize

	err := row.Scan(&t.Account, &t.Hash, &t.Lt, &t.Workchain, &t.Shard, &t.Seqno,
		&t.McSeqno, &t.TraceId, &t.PrevTransHash, &t.PrevTransLt, &t.Now,
		&t.OrigStatus, &t.EndStatus, &t.TotalFees, &t.TotalFeesExtraCurrencies, &t.AccountStateHashBefore,
		&t.AccountStateHashAfter, &t.Descr.Type, &t.Descr.Aborted, &t.Descr.Destroyed,
		&t.Descr.CreditFirst, &t.Descr.IsTock, &t.Descr.Installed,
		&st.StorageFeesCollected, &st.StorageFeesDue, &st.StatusChange,
		&cr.DueFeesCollected, &cr.Credit, &cr.CreditExtraCurrencies,
		&co.IsSkipped, &co.Reason, &co.Success, &co.MsgStateUsed,
		&co.AccountActivated, &co.GasFees, &co.GasUsed, &co.GasLimit,
		&co.GasCredit, &co.Mode, &co.ExitCode, &co.ExitArg,
		&co.VmSteps, &co.VmInitStateHash, &co.VmFinalStateHash,
		&ac.Success, &ac.Valid, &ac.NoFunds, &ac.StatusChange, &ac.TotalFwdFees,
		&ac.TotalActionFees, &ac.ResultCode, &ac.ResultArg, &ac.TotActions,
		&ac.SpecActions, &ac.SkippedActions, &ac.MsgsCreated, &ac.ActionListHash,
		&ms1.Cells, &ms1.Bits,
		&bo.Type, &ms2.Cells, &ms2.Bits,
		&bo.ReqFwdFees, &bo.MsgFees, &bo.FwdFees,
		&sp.CurShardPfxLen, &sp.AccSplitDepth, &sp.ThisAddr, &sp.SiblingAddr, &t.Emulated, &t.Finality,
		&before.Balance, &before.BalanceExtraCurrencies, &before.AccountStatus, &before.FrozenHash, &before.DataHash, &before.CodeHash,
		&after.Balance, &after.BalanceExtraCurrencies, &after.AccountStatus, &after.FrozenHash, &after.DataHash, &after.CodeHash)

	if err != nil {
		return nil, err
	}

	// fix for incorrectly inserted data - gas_fees and gas_used were swapped
	if co.GasFees != nil && co.GasUsed != nil && *co.GasFees < *co.GasUsed {
		co.GasFees, co.GasUsed = co.GasUsed, co.GasFees
	}

	t.BlockRef = models.BlockId{Workchain: t.Workchain, Shard: t.Shard, Seqno: t.Seqno}
	before.Hash, after.Hash = t.AccountStateHashBefore, t.AccountStateHashAfter
	if before.AccountStatus != nil {
		before.Account = &t.Account
	}
	if after.AccountStatus != nil {
		after.Account = &t.Account
	}
	t.AccountStateBefore, t.AccountStateAfter = &before, &after

	if ms1.Cells != nil {
		ac.TotMsgSize = &ms1
	}

	if ms2.Cells != nil {
		bo.MsgSize = &ms2
	}

	if st.StatusChange != nil {
		t.Descr.StoragePh = &st
	}
	if cr.DueFeesCollected != nil || cr.Credit != nil || cr.CreditExtraCurrencies != nil {
		t.Descr.CreditPh = &cr
	}
	if co.IsSkipped != nil {
		t.Descr.ComputePh = &co
	}
	if ac.Success != nil {
		t.Descr.Action = &ac
	}
	if bo.Type != nil {
		t.Descr.Bounce = &bo
	}
	if sp.CurShardPfxLen != nil {
		t.Descr.SplitInfo = &sp
	}

	return &t, nil
}
