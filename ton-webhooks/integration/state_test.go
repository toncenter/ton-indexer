//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
	"github.com/toncenter/ton-indexer/ton-index-go/index/strict"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
)

func TestSourceRolesAndMissingWatermark(t *testing.T) {
	f := newReaderFixture(t)
	reject := func() {
		t.Helper()
		s, err := f.reader().Open(f.ctx, domain.Mainnet, domain.Transactions, source.Limits{MaxRows: 1, MaxDuration: time.Second})
		if s != nil {
			_ = s.Close(f.ctx)
		}
		if !errors.Is(err, strict.ErrSourceNotReady) {
			t.Fatal("expected unavailable source", err)
		}
		if f.pool.Stat().AcquiredConns() != 0 || f.stateDB().pool.Stat().AcquiredConns() != 0 {
			t.Fatal("failed open leaked a snapshot")
		}
	}
	f.exec(t, "UPDATE ton_db_version SET role='cold'")
	reject()
	f.useHot(t)
	f.exec(t, "UPDATE ton_db_version SET role='cold'")
	reject()
	f.exec(t, "UPDATE ton_db_version SET role='hot'")
	f.state.exec(t, "UPDATE ton_db_version SET role='standalone'")
	reject()
	f.state.exec(t, "UPDATE ton_db_version SET role='state'; UPDATE _ton_state_watermark SET value=99")
	reject()
	f.state.exec(t, "DELETE FROM _ton_state_watermark")
	reject()
	f.state.exec(t, "INSERT INTO _ton_state_watermark VALUES(1,104,gen_random_uuid())")
	s := f.session(t, 1)
	if b := s.Bounds(); b.HeadMCSeqno != 103 || b.StateHeadMCSeqno != 104 {
		t.Fatal("state ahead of history", b)
	}
}

func TestReaderExactAmounts(t *testing.T) {
	const maxGrams = "1329227995784915872903807060280344575"
	for _, mode := range []string{"standalone", "hot"} {
		t.Run(mode, func(t *testing.T) {
			f := newReaderFixture(t)
			if mode == "hot" {
				f.useHot(t)
			}
			f.exec(t, `UPDATE transactions SET total_fees=$1::text::numeric, compute_skipped=false,
				compute_gas_fees=0, compute_gas_used=9011, account_state_balance_after=0,
				account_state_status_after='active', compute_vm_final_state_hash=hash WHERE mc_block_seqno=101`, maxGrams)
			f.exec(t, `INSERT INTO messages(tx_hash,tx_lt,mc_seqno,msg_hash,direction,body_hash,value,fwd_fee,ihr_fee)
				SELECT hash,lt,mc_block_seqno,hash,'out',$1::text::tonhash,total_fees,18446744073709551616,9223372036854775808
				FROM transactions WHERE mc_block_seqno=101`, string(parse.EmptyCellHash))
			p := readPage(t, f.session(t, 10), complete(100), source.TransactionFilter{Accounts: []models.AccountAddress{fixtureAccount}})
			if p.Status != source.Ready || len(p.Candidates) != 1 {
				t.Fatal(p)
			}
			tx := p.Candidates[0].Transaction
			co := tx.Descr.ComputePh
			if tx.TotalFees != maxGrams || co == nil || co.GasFees == nil || *co.GasFees != "0" || co.GasUsed == nil || *co.GasUsed != 9011 {
				t.Fatalf("unexpected transaction: %s", fixtureJSON(t, tx))
			}
			const zeroHash = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
			if *co.VmInitStateHash != zeroHash || *co.VmFinalStateHash != tx.Hash || tx.TotalFeesExtraCurrencies == nil ||
				tx.AccountStateBefore.AccountStatus != nil || tx.AccountStateBefore.BalanceExtraCurrencies != nil ||
				*tx.AccountStateAfter.AccountStatus != "active" || tx.AccountStateAfter.BalanceExtraCurrencies == nil {
				t.Fatalf("unexpected compact fields: %s", fixtureJSON(t, tx))
			}
			m := tx.OutMsgs[0]
			if m.ValueExtraCurrencies == nil || *m.Value != maxGrams || *m.FwdFee != "18446744073709551616" || *m.IhrFee != "9223372036854775808" || m.ImportFee != nil {
				t.Fatalf("unexpected message: %s", fixtureJSON(t, m))
			}
		})
	}
}

func TestHotMessageContents(t *testing.T) {
	f := newReaderFixture(t)
	f.useHot(t)
	f.exec(t, `INSERT INTO messages(tx_hash,tx_lt,mc_seqno,msg_hash,direction,body_hash,init_state_hash,import_fee)
		SELECT hash,lt,mc_block_seqno,hash,'out',hash,$1::text::tonhash,1329227995784915872903807060280344575
		FROM transactions WHERE mc_block_seqno=101`, string(parse.EmptyCellHash))
	f.exec(t, `INSERT INTO message_contents_hot SELECT 100,hash,'AQID' FROM transactions WHERE mc_block_seqno=101`)
	read := func() source.Page {
		s := f.session(t, 10)
		defer s.Close(f.ctx)
		return readPage(t, s, complete(100), source.TransactionFilter{Accounts: []models.AccountAddress{fixtureAccount}})
	}
	if p := read(); p.Status != source.NotReady || p.ScannedThrough != complete(100) || len(p.Candidates) != 0 {
		t.Fatal("used a body from another block", p)
	}
	f.exec(t, "INSERT INTO message_contents_hot SELECT 101,hash,body FROM message_contents_hot")
	p := read()
	if p.Status != source.Ready || len(p.Candidates) != 1 {
		t.Fatal(p)
	}
	m := p.Candidates[0].Transaction.OutMsgs[0]
	if string(*m.MessageContent.Body) != "AQID" || *m.InitState.Body != parse.EmptyCellBOC ||
		*m.ImportFee != "1329227995784915872903807060280344575" {
		t.Fatal("incorrect raw message, empty cell or import fee", m)
	}
}

func TestWorkerStateRecovery(t *testing.T) {
	for _, mode := range []string{"standalone", "hot"} {
		t.Run(mode, func(t *testing.T) {
			f := newServiceFixture(t)
			rf := newReaderFixture(t)
			if mode == "hot" {
				rf.useHot(t)
			}
			state := rf.stateDB()
			state.exec(t, "UPDATE _ton_state_watermark SET value=101")
			sub := f.create(t, "state-recovery")
			_, err := f.s.Resume(f.ctx, ref(sub))
			storeOK(t, err)
			batches := make(chan []byte, 10)
			sender := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
				select {
				case batches <- a.Body:
					return store.Result{StatusCode: 200}, nil
				case <-ctx.Done():
					return store.Result{}, ctx.Err()
				}
			})
			start := func(id string) func() {
				return runWorker(t, &worker.Worker{Store: f.s, Reader: rf.reader(), Sender: sender,
					Network: domain.Mainnet, ID: id, Enabled: func() bool { return true }})
			}
			stop := start("before")
			eventually(t, func() bool { return f.get(t, sub).Cursor == complete(101) })
			stop()
			state.exec(t, "UPDATE _ton_state_watermark SET value=100, writer_epoch=gen_random_uuid()")
			stop = start("after")
			eventually(t, func() bool { return f.get(t, sub).BlockedReason == "source_not_ready" })
			if s := f.get(t, sub); s.Cursor != complete(101) || s.Pending != nil {
				t.Fatal("rollback changed durable cursor", s)
			}
			state.exec(t, "UPDATE _ton_state_watermark SET value=103")
			eventually(t, func() bool {
				s := f.get(t, sub)
				return s.Cursor == complete(103) && s.BlockedReason == "" && s.Pending == nil
			})
			stop()
			close(batches)
			seen := map[string]bool{}
			count := map[int32]int{}
			for batch := range batches {
				var body struct {
					Data struct{ Events []source.TransactionEvent }
				}
				storeOK(t, json.Unmarshal(batch, &body))
				for _, e := range body.Data.Events {
					if seen[e.ID] {
						t.Fatalf("repeated event %s", e.ID)
					}
					seen[e.ID] = true
					count[e.MCSeqno]++
				}
			}
			if len(seen) != 7 || count[100] != 5 || count[101] != 1 || count[103] != 1 {
				t.Fatal("incomplete delivery across rollback and restart", count)
			}
		})
	}
}
