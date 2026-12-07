//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/delivery"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
)

func TestWorkerAccumulatesPagesAcrossBlocks(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	// Clone the complete tick/tock fixture, 200 distinct transactions per block.
	rf.exec(t, `create temporary table template as select * from transactions limit 1`)
	rf.exec(t, `delete from transactions`)
	rf.exec(t, `insert into transactions select (jsonb_populate_record(null::transactions, to_jsonb(t) || jsonb_build_object('hash',encode(sha256(n::text::bytea),'base64'),'lt',n,'mc_block_seqno',100+(n-1)/200))).* from template t cross join generate_series(1,600) n`)
	cmd := createCommand("alice", "multi-page")
	cmd.Config.MaxEvents, cmd.Config.MaxBytes = 500, 1<<20
	c, err := f.s.CreatePaused(f.ctx, cmd)
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	batches := make(chan delivery.Envelope, 2)
	sender := senderFunc(func(_ context.Context, a store.Attempt) (store.Result, error) {
		var b delivery.Envelope
		if err := json.Unmarshal(a.Body, &b); err != nil {
			return store.Result{}, err
		}
		batches <- b
		return store.Result{StatusCode: 204}, nil
	})
	w := &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "pages", Enabled: func() bool { return true }}
	stop := runWorker(t, w)
	defer stop()
	seen := map[string]bool{}
	for n, count := range []int{500, 100} {
		select {
		case b := <-batches:
			if len(b.Data.Events) != count {
				t.Fatalf("batch %d: got %d events, want %d", n, len(b.Data.Events), count)
			}
			if n == 0 && (b.Data.Range.FromMCSeqno != 100 || b.Data.Range.ToMCSeqno != 102 || !b.Data.Range.Partial) {
				t.Fatal("incorrect cross-block range", b.Data.Range)
			}
			for _, raw := range b.Data.Events {
				var e struct {
					ID string `json:"id"`
				}
				storeOK(t, json.Unmarshal(raw, &e))
				if seen[e.ID] {
					t.Fatal("duplicate", e.ID)
				}
				seen[e.ID] = true
			}
		case <-time.After(8 * time.Second):
			t.Fatal("missing batch")
		}
	}
	eventually(t, func() bool { return f.get(t, c).Cursor == complete(103) })
	if len(seen) != 600 {
		t.Fatal("missing events", len(seen))
	}
}

func TestWorkerKeepsValidatedPrefixWhenLaterPageFails(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	rf.exec(t, `insert into messages(tx_hash,tx_lt,mc_seqno,msg_hash,direction,body_hash) select hash,lt,mc_block_seqno,hash,'out',hash from transactions where mc_block_seqno=101`)
	c := f.create(t, "prefix")
	_, err := f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	batches := make(chan delivery.Envelope, 4)
	sender := senderFunc(func(_ context.Context, a store.Attempt) (store.Result, error) {
		var b delivery.Envelope
		err := json.Unmarshal(a.Body, &b)
		if err != nil {
			return store.Result{}, err
		}
		batches <- b
		return store.Result{StatusCode: 204}, nil
	})
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "prefix", Enabled: func() bool { return true }})
	defer stop()
	var first delivery.Envelope
	select {
	case first = <-batches:
	case <-time.After(5 * time.Second):
		t.Fatal("ready prefix was not delivered")
	}
	if len(first.Data.Events) != 5 || first.Data.Range.ToMCSeqno != 100 {
		t.Fatal("advanced beyond failed page", first.Data.Range, len(first.Data.Events))
	}
	eventually(t, func() bool {
		return f.get(t, c).Cursor == complete(100) && f.get(t, c).BlockedReason == "source_not_ready"
	})
	rf.exec(t, `delete from messages where mc_seqno=101`)
	select {
	case b := <-batches:
		if len(b.Data.Events) != 2 {
			t.Fatal("lost or repeated events after repair", len(b.Data.Events))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("repaired page not delivered")
	}
	eventually(t, func() bool { return f.get(t, c).Cursor == complete(103) })
}
