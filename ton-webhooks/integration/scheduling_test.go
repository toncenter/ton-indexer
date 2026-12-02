//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/delivery"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
)

func TestWorkBatchVersionAndQueryCount(t *testing.T) {
	f := newServiceFixture(t)
	var subs []store.CreatedSubscription
	for n := 0; n < 16; n++ {
		c := f.create(t, fmt.Sprint(n))
		_, err := f.s.Resume(f.ctx, ref(c))
		storeOK(t, err)
		subs = append(subs, c)
	}
	claims, err := f.s.ClaimNetwork(f.ctx, "batch", 64, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	guards := make([]store.Guard, len(claims))
	for n, c := range claims {
		guards[n] = c.Guard
	}
	trace := &benchTrace{}
	p := benchPool(t, f.pool, trace)
	state, err := store.New(p, f.key)
	storeOK(t, err)
	storeOK(t, p.Ping(f.ctx))
	trace.count.Store(0)
	first, err := state.WorkBatch(f.ctx, guards, nil)
	storeOK(t, err)
	if len(first) != 16 || trace.count.Load() != 4 {
		t.Fatalf("initial snapshots: %d, queries %d", len(first), trace.count.Load())
	}
	cached := map[string]*store.Snapshot{}
	for id, w := range first {
		cached[id] = w.Snapshot
	}
	trace.count.Store(0)
	second, err := state.WorkBatch(f.ctx, guards, cached)
	storeOK(t, err)
	if trace.count.Load() != 3 {
		t.Fatalf("cached batch made %d queries", trace.count.Load())
	}
	for id, w := range second {
		if &w.Snapshot.Addresses[0] != &cached[id].Addresses[0] {
			t.Fatal("copied immutable address set")
		}
	}
	c := subs[0]
	_, err = f.s.Pause(f.ctx, ref(c))
	storeOK(t, err)
	other := "0:1111111111111111111111111111111111111111111111111111111111111111"
	_, err = f.s.ChangeAddresses(f.ctx, ref(c), createCommand("alice", "").Owner, store.AddressChange{Add: []string{other}})
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	updated, err := state.WorkBatch(f.ctx, guards, cached)
	storeOK(t, err)
	if updated[c.ID].Guard.ConfigVersion == cached[c.ID].Guard.ConfigVersion || len(updated[c.ID].Snapshot.Addresses) != 2 {
		t.Fatal("reused stale routing version")
	}
	stale := cached[c.ID].Guard
	if err = checkpointOne(f.s, f.ctx, stale, complete(103)); !errors.Is(err, store.ErrStale) {
		t.Fatal("stale empty scan committed", err)
	}
	f.exec(t, `update leases set lease_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid`, c.ID)
	expired, err := state.WorkBatch(f.ctx, guards, cached)
	storeOK(t, err)
	if _, ok := expired[c.ID]; ok {
		t.Fatal("expired lease admitted")
	}
}

func TestSharedTransactionsPartialCursorsAndFilters(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	var mu sync.Mutex
	got := map[string][]source.TransactionEvent{}
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		var e delivery.Envelope
		_ = json.NewDecoder(r.Body).Decode(&e)
		mu.Lock()
		for _, raw := range e.Data.Events {
			var event source.TransactionEvent
			_ = json.Unmarshal(raw, &event)
			got[e.Data.SubscriptionID] = append(got[e.Data.SubscriptionID], event)
		}
		mu.Unlock()
		w.WriteHeader(204)
	})
	var subs []store.CreatedSubscription
	for n := 0; n < 4; n++ {
		cmd := createCommand("alice", fmt.Sprint(n))
		cmd.Config.URL = url
		cmd.Config.MaxEvents = n + 1
		if n == 3 {
			cmd.Config.Filters = json.RawMessage(`{"in_msg_opcodes":["0xffffffff"]}`)
		}
		c, err := f.s.CreatePaused(f.ctx, cmd)
		storeOK(t, err)
		_, err = f.s.Resume(f.ctx, ref(c))
		storeOK(t, err)
		subs = append(subs, c)
	}
	budgets := worker.DefaultBudgets()
	budgets.LiveRows = 3
	budgets.BackfillRows = 3
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: proxySender(t), Network: domain.Mainnet, ID: "shared", Enabled: func() bool { return true }, Budgets: budgets})
	eventually(t, func() bool {
		for _, c := range subs[:3] {
			if f.get(t, c).Cursor != complete(103) {
				return false
			}
		}
		return true
	})
	stop()
	mu.Lock()
	defer mu.Unlock()
	for _, c := range subs[:3] {
		events := got[c.ID]
		if len(events) != 7 {
			t.Fatalf("partial scan duplicated/lost events: %d", len(events))
		}
		seen := map[string]bool{}
		for _, e := range events {
			if seen[e.ID] || !slices.Equal(e.MatchedAddresses, []models.AccountAddress{fixtureAccount}) || e.Transaction == nil {
				t.Fatal("incorrect routing", e)
			}
			seen[e.ID] = true
		}
	}
	if len(got[subs[3].ID]) != 0 {
		t.Fatal("opcode filter leaked events")
	}
}

func TestSharedJettonDirections(t *testing.T) {
	f := newServiceFixture(t)
	rf, c, jr, _ := fullJetton(t, "postgres")
	received := make(chan receivedDelivery, 8)
	url := realEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		received <- receivedDelivery{Body: b}
		w.WriteHeader(204)
	})
	expected := map[string][]byte{}
	for n, dir := range []string{"incoming", "outgoing", "both"} {
		cmd := createCommand("alice", fmt.Sprint(n))
		cmd.StartMCSeqno = c.Receiver.MC
		cmd.EventType = domain.JettonTransfers
		cmd.Config.URL = url
		cmd.Addresses = []string{string(c.Transfer.Source), string(c.Transfer.Destination)}
		cmd.Config.Filters = json.RawMessage(fmt.Sprintf(`{"direction":%q}`, dir))
		sub, err := f.s.CreatePaused(f.ctx, cmd)
		storeOK(t, err)
		_, err = f.s.Resume(f.ctx, ref(sub))
		storeOK(t, err)
		page := readJetton(t, rf, jr, jettonStart(c.Receiver.MC), source.JettonFilter{Accounts: []models.AccountAddress{c.Transfer.Source, c.Transfer.Destination}, Direction: dir})
		if len(page.Candidates) != 1 {
			t.Fatal("bad reference page", page)
		}
		expected[sub.ID], err = json.Marshal(page.Candidates[0].JettonEvent)
		storeOK(t, err)
	}
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Jettons: jr, Sender: proxySender(t), Network: domain.Mainnet, ID: "directions", Enabled: func() bool { return true }})
	for n := 0; n < 3; n++ {
		raw := receive(t, received)
		var e delivery.Envelope
		storeOK(t, json.Unmarshal(raw.Body, &e))
		if len(e.Data.Events) != 1 {
			t.Fatal("wrong jetton count")
		}
		want, ok := expected[e.Data.SubscriptionID]
		if !ok || !bytes.Equal(e.Data.Events[0], want) {
			t.Fatal("shared jetton differs from single-subscription reader", string(e.Data.Events[0]), string(want))
		}
		delete(expected, e.Data.SubscriptionID)
	}
	stop()
}

func TestPressureKeepsPendingAndIdempotency(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	cmd := createCommand("alice", "pressure")
	c, err := f.s.CreatePaused(f.ctx, cmd)
	storeOK(t, err)
	g := f.active(t, c)
	p := pending(g, "stored")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	storeOK(t, f.s.Release(f.ctx, g))
	limited, err := store.New(f.pool, f.key, 1)
	storeOK(t, err)
	replay, err := limited.CreatePaused(f.ctx, cmd)
	storeOK(t, err)
	if replay.ID != c.ID {
		t.Fatal("pressure broke idempotent replay")
	}
	if _, err = limited.CreatePaused(f.ctx, createCommand("alice", "new")); !errors.Is(err, store.ErrCapacity) {
		t.Fatal("new admission accepted", err)
	}
	h := api.New(limited, newAvailableReader(rf), api.Options{Network: domain.Mainnet, AllowHTTP: true, AllowPrivate: true})
	status, raw := apiCall(t, h, "POST", "/subscriptions", "alice", "pressure-api", `{"url":"https://example.com/hook","start_mc_seqno":100,"event_type":"transactions","addresses":[]}`)
	if status != 503 {
		t.Fatal(status, string(raw))
	}
	// An immutable preexisting batch is delivered even when source scans cannot
	// fit the watermark. Hold its ACK to observe that the new subscription stays put.
	newSub := f.create(t, "waiting")
	_, err = f.s.Resume(f.ctx, ref(newSub))
	storeOK(t, err)
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	sender := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
		if string(a.Body) != string(p.Body) {
			t.Error("changed stored body")
		}
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			return store.Result{StatusCode: 503}, nil
		case <-ctx.Done():
			return store.Result{}, ctx.Err()
		}
	})
	budgets := worker.DefaultBudgets()
	budgets.MaxPendingBytes = 1
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "pressure", Enabled: func() bool { return true }, Budgets: budgets})
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("pending blocked by pressure")
	}
	if state := f.get(t, newSub); state.Cursor != complete(99) || state.Pending != nil {
		t.Fatal("scan admitted under pressure", state)
	}
	// Finish the attempted delivery with a retryable failure before shutdown.
	close(release)
	stop()
	if f.get(t, c).Pending == nil {
		t.Fatal("failed delivery discarded pending")
	}
}

// Batches of paused subscriptions and suspended owners stay stored but do not
// count toward the watermark: they cannot stop scans and creates for others.
func TestInactivePendingDoesNotHoldAdmission(t *testing.T) {
	f := newServiceFixture(t)
	limited, err := store.New(f.pool, f.key, 1)
	storeOK(t, err)
	paused := f.create(t, "paused")
	g := f.active(t, paused)
	storeOK(t, f.s.SavePending(f.ctx, g, pending(g, "paused-batch")))
	storeOK(t, f.s.Release(f.ctx, g))
	if _, err = limited.CreatePaused(f.ctx, createCommand("bob", "blocked")); !errors.Is(err, store.ErrCapacity) {
		t.Fatal("active pending did not hold admission", err)
	}
	_, err = f.s.Pause(f.ctx, ref(paused))
	storeOK(t, err)
	size, err := limited.PendingBytes(f.ctx)
	storeOK(t, err)
	if size != 0 {
		t.Fatal("paused pending counted", size)
	}
	_, err = limited.CreatePaused(f.ctx, createCommand("bob", "after-pause"))
	storeOK(t, err)

	cmd := createCommand("carol", "suspended")
	suspended, err := f.s.CreatePaused(f.ctx, cmd)
	storeOK(t, err)
	g = f.active(t, suspended)
	storeOK(t, f.s.SavePending(f.ctx, g, pending(g, "suspended-batch")))
	storeOK(t, f.s.Release(f.ctx, g))
	storeOK(t, f.s.SetSuspended(f.ctx, "carol", true))
	_, err = limited.CreatePaused(f.ctx, createCommand("bob", "after-suspend"))
	storeOK(t, err)
	if f.count(t, "select count(*) from pending_batches") != 2 {
		t.Fatal("inactive batches were not kept")
	}
	// Resume makes the batch deliverable again, and it counts again.
	_, err = f.s.Resume(f.ctx, ref(paused))
	storeOK(t, err)
	if _, err = limited.CreatePaused(f.ctx, createCommand("bob", "after-resume")); !errors.Is(err, store.ErrCapacity) {
		t.Fatal("resumed pending did not hold admission", err)
	}
}

type senderFunc func(context.Context, store.Attempt) (store.Result, error)

func (s senderFunc) Send(ctx context.Context, a store.Attempt) (store.Result, error) {
	return s(ctx, a)
}

func TestWorkersKeepLeasesAndRecoverExpiredOwner(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	c := f.create(t, "failover")
	g := f.active(t, c)
	saved := pending(g, "same-id-after-failover")
	storeOK(t, f.s.SavePending(f.ctx, g, saved))
	storeOK(t, f.s.Release(f.ctx, g))
	started := make(chan struct{})
	finish := make(chan struct{})
	var first atomic.Bool
	old := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
		if first.CompareAndSwap(false, true) {
			close(started)
		}
		select {
		case <-finish:
			return store.Result{StatusCode: 204}, nil
		case <-ctx.Done():
			return store.Result{}, ctx.Err()
		}
	})
	b := worker.DefaultBudgets()
	b.MaxSubscriptions = 1
	stopOld := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: old, Network: domain.Mainnet, ID: "old-worker", Enabled: func() bool { return true }, Budgets: b})
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("old worker never sent")
	}
	other := f.create(t, "other-worker")
	_, err := f.s.Resume(f.ctx, ref(other))
	storeOK(t, err)
	delivered := make(chan store.Attempt, 20)
	newer := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
		delivered <- a
		return store.Result{StatusCode: 204}, nil
	})
	b.MaxSubscriptions = 2
	stopNew := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: newer, Network: domain.Mainnet, ID: "new-worker", Enabled: func() bool { return true }, Budgets: b})
	eventually(t, func() bool { return f.get(t, other).Cursor == complete(103) })
	var owner string
	storeOK(t, f.pool.QueryRow(f.ctx, `select worker_id from leases where subscription_id=$1::uuid`, c.ID).Scan(&owner))
	if owner != "old-worker" {
		t.Fatal("healthy lease rebalanced", owner)
	}
	// Expire both the lease and the crashed process's reserved attempt. A new
	// owner must replay saved bytes before looking at the now-unavailable source.
	f.exec(t, `update leases set lease_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid`, c.ID)
	f.exec(t, `update delivery_log set reserved_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid`, c.ID)
	f.exec(t, `update pending_batches set next_attempt_at=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid`, c.ID)
	eventually(t, func() bool { return f.get(t, c).Pending == nil })
	found := false
	for len(delivered) > 0 {
		a := <-delivered
		if a.DeliveryID == saved.DeliveryID {
			found = true
			if !bytes.Equal(a.Body, saved.Body) {
				t.Fatal("failover reserialized body")
			}
		}
	}
	if !found {
		t.Fatal("new worker did not replay pending")
	}
	close(finish)
	eventually(t, func() bool {
		return f.count(t, `select count(*) from delivery_log where subscription_id=$1::uuid and completed_at is not null and not applied_to_state`, c.ID) > 0
	})
	stopOld()
	stopNew()
}

func TestSlowOriginCannotOccupyAllLiveHTTP(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	// Claim ordered slow subscriptions before the healthy origin, so this does
	// not pass merely because the fast subscription happened to be served first.
	var slowRunning, slowPeak atomic.Int32
	finish := make(chan struct{})
	slow := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
		if a.TargetURL == "https://slow.example/hook" {
			n := slowRunning.Add(1)
			defer slowRunning.Add(-1)
			for old := slowPeak.Load(); n > old; old = slowPeak.Load() {
				if slowPeak.CompareAndSwap(old, n) {
					break
				}
			}
			select {
			case <-finish:
				return store.Result{StatusCode: 503}, nil
			case <-ctx.Done():
				return store.Result{}, ctx.Err()
			}
		}
		return store.Result{StatusCode: 204}, nil
	})
	for n := 0; n < 6; n++ {
		cmd := createCommand("alice", fmt.Sprint(n))
		cmd.Config.URL = "https://slow.example/hook"
		c, err := f.s.CreatePaused(f.ctx, cmd)
		storeOK(t, err)
		_, err = f.s.Resume(f.ctx, ref(c))
		storeOK(t, err)
	}
	// Another owner: the per-owner budget would otherwise also hold it back.
	healthy, err := f.s.CreatePaused(f.ctx, createCommand("bob", "healthy"))
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(healthy))
	storeOK(t, err)
	budgets := worker.DefaultBudgets()
	budgets.OwnerHTTP = budgets.LiveHTTP // isolate the per-origin limit
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: slow, Network: domain.Mainnet, ID: "origins", Enabled: func() bool { return true }, Budgets: budgets})
	// Slow attempts never finish here: the healthy origin must progress while
	// the slow one holds its whole per-origin budget, and never more.
	eventually(t, func() bool { return f.get(t, healthy).Cursor == complete(103) && slowPeak.Load() == 2 })
	time.Sleep(300 * time.Millisecond)
	if slowPeak.Load() != 2 {
		t.Fatal("origin concurrency was not bounded", slowPeak.Load())
	}
	close(finish)
	stop()
}

// One owner with slow endpoints on many origins holds at most its owner budget
// of HTTP slots; another owner keeps being delivered.
func TestSlowOwnerCannotOccupyAllLiveHTTP(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	var slowRunning, slowPeak atomic.Int32
	finish := make(chan struct{})
	sender := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
		if strings.HasSuffix(a.TargetURL, ".slow.example/hook") {
			n := slowRunning.Add(1)
			defer slowRunning.Add(-1)
			for old := slowPeak.Load(); n > old; old = slowPeak.Load() {
				if slowPeak.CompareAndSwap(old, n) {
					break
				}
			}
			select {
			case <-finish:
				return store.Result{StatusCode: 503}, nil
			case <-ctx.Done():
				return store.Result{}, ctx.Err()
			}
		}
		return store.Result{StatusCode: 204}, nil
	})
	// Distinct origins, so the per-origin limit does not apply.
	for n := 0; n < 6; n++ {
		cmd := createCommand("alice", fmt.Sprint(n))
		cmd.Config.URL = fmt.Sprintf("https://o%d.slow.example/hook", n)
		c, err := f.s.CreatePaused(f.ctx, cmd)
		storeOK(t, err)
		_, err = f.s.Resume(f.ctx, ref(c))
		storeOK(t, err)
	}
	healthy, err := f.s.CreatePaused(f.ctx, createCommand("bob", "healthy"))
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(healthy))
	storeOK(t, err)
	budgets := worker.DefaultBudgets()
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "owners", Enabled: func() bool { return true }, Budgets: budgets})
	eventually(t, func() bool {
		return f.get(t, healthy).Cursor == complete(103) && slowPeak.Load() == int32(budgets.OwnerHTTP)
	})
	time.Sleep(300 * time.Millisecond)
	if slowPeak.Load() != int32(budgets.OwnerHTTP) {
		t.Fatal("owner concurrency was not bounded", slowPeak.Load())
	}
	close(finish)
	stop()
}

func TestSharedMissingPayloadOnlyBlocksAffectedFilter(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	broken := "0:1111111111111111111111111111111111111111111111111111111111111111"
	rf.exec(t, `update transactions set account=$1::text::tonaddr where mc_block_seqno=100 and lt=1001`, broken)
	rf.exec(t, `insert into messages(tx_hash,tx_lt,mc_seqno,msg_hash,direction,body_hash) select hash,lt,mc_block_seqno,hash,'out',hash from transactions where lt=1001`)
	badCmd := createCommand("alice", "broken")
	badCmd.Addresses = []string{broken}
	bad, err := f.s.CreatePaused(f.ctx, badCmd)
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(bad))
	storeOK(t, err)
	good := f.create(t, "good")
	_, err = f.s.Resume(f.ctx, ref(good))
	storeOK(t, err)
	var count atomic.Int32
	sender := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
		var e delivery.Envelope
		if err := json.Unmarshal(a.Body, &e); err != nil {
			t.Error(err)
		}
		if e.Data.SubscriptionID != good.ID {
			t.Error("incomplete payload delivered")
		}
		count.Add(int32(len(e.Data.Events)))
		return store.Result{StatusCode: 204}, nil
	})
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "isolated", Enabled: func() bool { return true }})
	eventually(t, func() bool {
		return f.get(t, good).Cursor == complete(103) && f.get(t, bad).BlockedReason == "source_not_ready"
	})
	stop()
	if count.Load() != 6 || f.get(t, bad).Cursor != complete(99) {
		t.Fatal("shared failure leaked or skipped", count.Load(), f.get(t, bad))
	}
}

// Keep the real SQL/KV reader, but shorten the session's parent deadline and
// let a selected payload exhaust it. Every Materialize must use a new session.
type expiringPayloadReader struct {
	source.Reader
	t             *testing.T
	broken        models.AccountAddress
	recovered     atomic.Bool
	groupFailures atomic.Int32
	soloFailures  atomic.Int32
	goodEntered   chan struct{}
	goodRelease   chan struct{}
	goodOnce      sync.Once
}

type expiringPayloadSession struct {
	source.Session
	r      *expiringPayloadReader
	ctx    context.Context
	cancel context.CancelFunc
	called bool
}

func (r *expiringPayloadReader) Open(ctx context.Context, n domain.Network, e domain.EventType, l source.Limits) (source.Session, error) {
	if l.MaxRows == 1 { // retention monitor does not materialize payload
		return r.Reader.Open(ctx, n, e, l)
	}
	if l.MaxDuration != 10*time.Second {
		r.t.Errorf("worker snapshot timeout = %s, want 10s", l.MaxDuration)
	}
	job, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	s, err := r.Reader.Open(job, n, e, l)
	if err != nil {
		cancel()
		return nil, err
	}
	return &expiringPayloadSession{Session: s, r: r, ctx: job, cancel: cancel}, nil
}

func (s *expiringPayloadSession) Materialize(ctx context.Context, d *source.Discovery, f source.TransactionFilter) (source.Page, error) {
	if s.called {
		s.r.t.Error("materialize retried inside the old snapshot")
	}
	s.called = true
	bad, good := false, false
	for _, a := range f.Accounts {
		bad = bad || a == s.r.broken
		good = good || a == fixtureAccount
	}
	if bad && !s.r.recovered.Load() {
		if good {
			s.r.groupFailures.Add(1)
		} else {
			s.r.soloFailures.Add(1)
		}
		<-s.ctx.Done()
		// The underlying reader must reject its expired context too.
		p, err := s.Session.Materialize(ctx, d, f)
		if err == nil || p.ScannedThrough != complete(99) {
			s.r.t.Errorf("expired snapshot accepted payload or progress: %v, %v", p, err)
		}
		return p, err
	}
	if good && !bad {
		s.r.goodOnce.Do(func() {
			close(s.r.goodEntered)
			select {
			case <-s.r.goodRelease:
			case <-ctx.Done():
			}
		})
	}
	return s.Session.Materialize(ctx, d, f)
}

func (s *expiringPayloadSession) Close(ctx context.Context) error {
	defer s.cancel()
	return s.Session.Close(ctx)
}

func TestExpiredGroupRetriesFreshIndividualSnapshots(t *testing.T) {
	for _, kv := range []bool{false, true} {
		t.Run(fmt.Sprintf("kv=%t", kv), func(t *testing.T) {
			f := newServiceFixture(t)
			rf := newReaderFixture(t)
			broken := models.AccountAddress("0:1111111111111111111111111111111111111111111111111111111111111111")
			rf.exec(t, `update transactions set account=$1::text::tonaddr where mc_block_seqno=100 and lt=1001`, broken)
			base := &source.TransactionsReader{Pool: rf.pool, Network: domain.Mainnet}
			if kv {
				rf.kv = kvClient(t, "KV", "18666")
				seedKV(t, rf.kv, 103)
				base.KVPool = kvPool(t, "redis://"+testAddress("KV", "18666")+"/0")
			}
			r := &expiringPayloadReader{Reader: base, t: t, broken: broken, goodEntered: make(chan struct{}), goodRelease: make(chan struct{})}
			badCmd := createCommand("alice", "heavy")
			badCmd.Addresses = []string{string(broken)}
			bad, err := f.s.CreatePaused(f.ctx, badCmd)
			storeOK(t, err)
			good := f.create(t, "healthy")
			for _, c := range []store.CreatedSubscription{bad, good} {
				_, err = f.s.Resume(f.ctx, ref(c))
				storeOK(t, err)
			}
			var mu sync.Mutex
			delivered := map[string]int{}
			sender := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
				var envelope delivery.Envelope
				storeOK(t, json.Unmarshal(a.Body, &envelope))
				mu.Lock()
				delivered[envelope.Data.SubscriptionID] += len(envelope.Data.Events)
				mu.Unlock()
				return store.Result{StatusCode: 204}, nil
			})
			stop := runWorker(t, &worker.Worker{Store: f.s, Reader: r, Sender: sender, Network: domain.Mainnet, ID: "fresh-snapshots", Enabled: func() bool { return true }})
			select {
			case <-r.goodEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("healthy subscription never received its own snapshot")
			}
			if f.get(t, good).BlockedReason != "" {
				t.Error("group failure marked the healthy subscription blocked")
			}
			close(r.goodRelease)
			eventually(t, func() bool {
				return f.get(t, good).Cursor == complete(103) && r.soloFailures.Load() >= 2 && f.get(t, bad).BlockedReason == "source_not_ready"
			})
			if r.groupFailures.Load() != 1 || f.get(t, bad).Cursor != complete(99) {
				t.Fatal("failed group repeated or advanced its cursor", r.groupFailures.Load(), f.get(t, bad))
			}
			r.recovered.Store(true)
			// The one event and the following empty pages now share one batch.
			eventually(t, func() bool {
				return f.get(t, bad).Cursor == complete(103) && f.get(t, bad).BlockedReason == ""
			})
			stop()
			mu.Lock()
			defer mu.Unlock()
			if delivered[good.ID] != 6 || delivered[bad.ID] != 1 {
				t.Fatal("lost or duplicate events across isolated retries", delivered)
			}
			if n := f.count(t, `select count(*) from outbox where subscription_id=$1::uuid and kind in ('source_blocked','source_recovered')`, good.ID); n != 0 {
				t.Fatal("healthy subscription emitted source failure events", n)
			}
		})
	}
}

func TestMissingRoutingBehindCursorDoesNotBlockAdvancedSubscription(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	// The earlier subscription lacks an ordinary transaction's incoming message.
	// The other subscription already committed that prefix before the context loss.
	session := rf.session(t, "", 8)
	discovery, err := session.Discover(rf.ctx, complete(99))
	storeOK(t, err)
	pos := discovery.Candidates()[3].Position
	storeOK(t, session.Close(rf.ctx))
	rf.exec(t, `update transactions set descr='ord' where mc_block_seqno=100 and lt=1000`)
	early := f.create(t, "early")
	_, err = f.s.Resume(f.ctx, ref(early))
	storeOK(t, err)
	advanced := f.create(t, "advanced")
	g := f.active(t, advanced)

	storeOK(t, checkpointOne(f.s, f.ctx, g, pos))
	// active() may also have claimed the earlier subscription; release its lease.

	f.exec(t, `update leases set worker_id=null,lease_until=null`)
	var delivered atomic.Int32
	sender := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
		var e delivery.Envelope
		_ = json.Unmarshal(a.Body, &e)
		if e.Data.SubscriptionID != advanced.ID {
			t.Error("delivered incomplete prefix")
		}
		delivered.Add(int32(len(e.Data.Events)))
		return store.Result{StatusCode: 204}, nil
	})
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "range-isolation", Enabled: func() bool { return true }})
	eventually(t, func() bool {
		return f.get(t, advanced).Cursor == complete(103) && f.get(t, early).BlockedReason == "source_not_ready"
	})
	stop()
	if delivered.Load() != 3 || f.get(t, early).Cursor != complete(99) {
		t.Fatal("shared discovery coupled distinct prefixes")
	}
}

func TestResumeOverridesCachedRetryAfter(t *testing.T) {
	f := newServiceFixture(t)
	rf := newReaderFixture(t)
	c := f.create(t, "retry-control")
	_, err := f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	var attempt atomic.Int32
	bodies := make(chan store.Attempt, 8)
	sender := senderFunc(func(ctx context.Context, a store.Attempt) (store.Result, error) {
		bodies <- a
		if attempt.Add(1) == 1 {
			return store.Result{StatusCode: 503, RetryAfter: time.Hour}, nil
		}
		return store.Result{StatusCode: 204}, nil
	})
	stop := runWorker(t, &worker.Worker{Store: f.s, Reader: newAvailableReader(rf), Sender: sender, Network: domain.Mainnet, ID: "retry-control", Enabled: func() bool { return true }})
	eventually(t, func() bool {
		s := f.get(t, c)
		return s.Pending != nil && s.Pending.NextAttemptAt != nil && s.FailingSince != nil
	})
	// Allow the scheduler to cache the long deadline, then reset it through the
	// public lifecycle without changing URL/config or revoking the lease.
	time.Sleep(150 * time.Millisecond)
	_, err = f.s.Pause(f.ctx, ref(c))
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	eventually(t, func() bool { return f.get(t, c).Cursor == complete(103) })
	stop()
	first, second := <-bodies, <-bodies
	if first.DeliveryID != second.DeliveryID || !bytes.Equal(first.Body, second.Body) {
		t.Fatal("resume changed prepared delivery")
	}
}
