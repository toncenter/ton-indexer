//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/database"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
	"github.com/toncenter/ton-indexer/ton-webhooks/migrations"
)

type serviceFixture struct {
	ctx  context.Context
	pool *pgxpool.Pool
	s    *store.Postgres
	key  [32]byte
}

func storeOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func newServiceFixture(t *testing.T) *serviceFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	admin, err := pgx.Connect(ctx, serviceDSN())
	storeOK(t, err)
	name := fmt.Sprintf("webhooks_store_%d", time.Now().UnixNano())
	_, err = admin.Exec(ctx, "create database "+pgx.Identifier{name}.Sanitize())
	storeOK(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "drop database "+pgx.Identifier{name}.Sanitize()+" with (force)")
		_ = admin.Close(context.Background())
	})
	pool, err := database.OpenService(ctx, "postgres://postgres:fixture-service@"+testAddress("SERVICE", "18432")+"/"+name+"?sslmode=disable")
	storeOK(t, err)
	t.Cleanup(pool.Close)
	// Start from an empty migration ledger, then apply the migrations twice.
	storeOK(t, migrations.Apply(ctx, pool, fstest.MapFS{}))
	for i := 0; i < 2; i++ {
		storeOK(t, migrations.Run(ctx, pool))
	}
	f := &serviceFixture{ctx: ctx, pool: pool, key: sha256.Sum256([]byte("public fixture encryption key"))}
	f.s, err = store.New(pool, f.key)
	storeOK(t, err)
	return f
}
func (f *serviceFixture) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := f.pool.Exec(f.ctx, sql, args...)
	storeOK(t, err)
}
func (f *serviceFixture) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	storeOK(t, f.pool.QueryRow(f.ctx, sql, args...).Scan(&n))
	return n
}
func createCommand(owner, key string) store.CreateSubscription {
	return store.CreateSubscription{Owner: store.Owner{ID: owner, MaxSubscriptions: 1000, MaxAddresses: 10000}, IdempotencyKey: key, RequestHash: sha256.Sum256([]byte(key)), Network: domain.Mainnet, EventType: domain.Transactions, StartMCSeqno: 100, Config: store.SubscriptionConfig{URL: "https://example.com/hook", MaxEvents: 500, MaxBytes: 1048576, Filters: json.RawMessage(`{}`)}, Addresses: []string{string(fixtureAccount)}}
}
func (f *serviceFixture) create(t *testing.T, key string) store.CreatedSubscription {
	t.Helper()
	c, err := f.s.CreatePaused(f.ctx, createCommand("alice", key))
	storeOK(t, err)
	return c
}
func ref(c store.CreatedSubscription) store.SubscriptionRef {
	return store.SubscriptionRef{OwnerID: c.Subscription.OwnerID, SubscriptionID: c.ID}
}
func (f *serviceFixture) active(t *testing.T, c store.CreatedSubscription) store.Guard {
	t.Helper()
	_, err := f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	claims, err := f.s.ClaimNetwork(f.ctx, "worker", store.BatchSize, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	for _, claim := range claims {
		if claim.Guard.SubscriptionID == c.ID {
			return claim.Guard
		}
	}
	t.Fatal("subscription not claimed")
	return store.Guard{}
}
func nextCursor(g store.Guard, mc int32) domain.Cursor {
	c := g.ExpectedCursor
	c.MCSeqno = mc
	c.BlockComplete = true
	return c
}
func pending(g store.Guard, id string) store.Pending {
	return store.Pending{DeliveryID: id, Body: []byte("{ \"events\": [1], \"exact\": \"✓\" }\n"), EventCount: 1, CursorTo: nextCursor(g, 105)}
}
func (f *serviceFixture) get(t *testing.T, c store.CreatedSubscription) store.Subscription {
	t.Helper()
	v, err := f.s.Get(f.ctx, c.Subscription.OwnerID, c.ID)
	storeOK(t, err)
	return v
}

func TestStoreCreateQuotaAndIdempotency(t *testing.T) {
	f := newServiceFixture(t)
	c := createCommand("alice", "latest")
	canonical, err := store.CanonicalRequestHash([]byte(`{"start_mc_seqno":"latest","query_id":9007199254740993}`))
	storeOK(t, err)
	reordered, err := store.CanonicalRequestHash([]byte(`{ "query_id":9007199254740993, "start_mc_seqno":"latest" }`))
	storeOK(t, err)
	different, err := store.CanonicalRequestHash([]byte(`{"start_mc_seqno":"latest","query_id":9007199254740992}`))
	storeOK(t, err)
	if canonical != reordered || canonical == different {
		t.Fatal("request hash lost canonical ordering or integer precision")
	}
	c.RequestHash = canonical
	c.Owner.MaxSubscriptions = 1
	var resolutions atomic.Int32
	c.ResolveStart = func(context.Context) (store.StartPosition, error) {
		return store.StartPosition{MCSeqno: 100 + resolutions.Add(1)}, nil
	}
	results := make(chan store.CreatedSubscription, 2)
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); r, e := f.s.CreatePaused(f.ctx, c); results <- r; errs <- e }()
	}
	wg.Wait()
	close(results)
	close(errs)
	for e := range errs {
		storeOK(t, e)
	}
	var first store.CreatedSubscription
	for r := range results {
		if first.ID == "" {
			first = r
		} else if r.ID != first.ID || r.Secret != first.Secret || r.StartMCSeqno != first.StartMCSeqno {
			t.Fatal("idempotency mismatch")
		}
	}
	// Preparation runs outside the transaction, so a concurrent duplicate may
	// resolve the start too; only one result is stored and both receive it.
	resolved := resolutions.Load()
	if resolved < 1 || resolved > 2 || first.StartMCSeqno < 101 || first.StartMCSeqno > 100+resolved || first.Subscription.Status != "paused" || first.Subscription.StatusReason != "manual" {
		t.Fatal(first, resolved)
	}
	// A stored result is replayed without preparation.
	replayed := c
	replayed.ResolveStart = func(context.Context) (store.StartPosition, error) {
		t.Fatal("replay ran preparation")
		return store.StartPosition{}, nil
	}
	again, err := f.s.CreatePaused(f.ctx, replayed)
	storeOK(t, err)
	if again.ID != first.ID || again.Secret != first.Secret || again.StartMCSeqno != first.StartMCSeqno {
		t.Fatal("replay returned a different result")
	}
	if f.count(t, "select count(*) from subscriptions") != 1 || f.count(t, "select count(*) from leases where lease_token=0 and worker_id is null") != 1 || f.count(t, "select count(*) from outbox where kind='subscription_created'") != 1 {
		t.Fatal("non-atomic create")
	}
	c.RequestHash[0] ^= 1
	_, err = f.s.CreatePaused(f.ctx, c)
	if !errors.Is(err, store.ErrConflict) {
		t.Fatal(err)
	}
	// Different keys race for the final slot of a different owner.
	errorsCh := make(chan error, 2)
	for _, key := range []string{"one", "two"} {
		wg.Add(1)
		go func(key string) {
			defer wg.Done()
			c := createCommand("bob", key)
			c.Owner.MaxSubscriptions = 1
			_, e := f.s.CreatePaused(f.ctx, c)
			errorsCh <- e
		}(key)
	}
	wg.Wait()
	close(errorsCh)
	accepted, rejected := 0, 0
	for e := range errorsCh {
		if e == nil {
			accepted++
		} else if errors.Is(e, store.ErrQuota) {
			rejected++
		} else {
			t.Fatal(e)
		}
	}
	if accepted != 1 || rejected != 1 {
		t.Fatal(accepted, rejected)
	}
	var encrypted, answer []byte
	storeOK(t, f.pool.QueryRow(f.ctx, "select secret_enc from subscriptions where id=$1::uuid", first.ID).Scan(&encrypted))
	storeOK(t, f.pool.QueryRow(f.ctx, "select response_enc from idempotency_keys where owner='alice'").Scan(&answer))
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(first.Secret, "whsec_"))
	storeOK(t, err)
	if bytes.Contains(encrypted, raw) || bytes.Contains(answer, []byte(first.Secret)) {
		t.Fatal("plaintext secrets persisted")
	}
	wrong := f.key
	wrong[0] ^= 1
	other, err := store.New(f.pool, wrong)
	storeOK(t, err)
	c.RequestHash[0] ^= 1
	if _, err = other.CreatePaused(f.ctx, c); err == nil {
		t.Fatal("wrong encryption key accepted")
	}
	// Expired keys may create a new resource; live records retain the original.
	f.exec(t, "update idempotency_keys set expires_at=clock_timestamp()-interval '1 second' where owner='alice'")
	c.Owner.MaxSubscriptions = 2
	another, err := f.s.CreatePaused(f.ctx, c)
	storeOK(t, err)
	if another.ID == first.ID || resolutions.Load() != resolved+1 {
		t.Fatal("expired key reused old answer")
	}
}

func TestStoreOwnerSuspendAndAddressQuota(t *testing.T) {
	f := newServiceFixture(t)
	storeOK(t, f.s.SetSuspended(f.ctx, "alice", true))
	a := f.create(t, "a")
	b := f.create(t, "b")
	if !a.Subscription.Suspended {
		t.Fatal("create did not inherit suspension")
	}
	_, err := f.s.Resume(f.ctx, ref(a))
	storeOK(t, err)
	claims, err := f.s.ClaimNetwork(f.ctx, "worker", 10, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	if len(claims) != 0 {
		t.Fatal("claimed suspended owner")
	}
	_, err = f.s.Pause(f.ctx, ref(a))
	storeOK(t, err)
	owner := store.Owner{ID: "alice", MaxAddresses: 3}
	address := "0:" + strings.Repeat("11", 32)
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, c := range []store.CreatedSubscription{a, b} {
		wg.Add(1)
		go func(c store.CreatedSubscription) {
			defer wg.Done()
			_, e := f.s.ChangeAddresses(f.ctx, ref(c), owner, store.AddressChange{Add: []string{address}})
			results <- e
		}(c)
	}
	wg.Wait()
	close(results)
	ok, quota := 0, 0
	for e := range results {
		if e == nil {
			ok++
		} else if errors.Is(e, store.ErrQuota) {
			quota++
		} else {
			t.Fatal(e)
		}
	}
	if ok != 1 || quota != 1 || f.count(t, "select sum(address_count) from subscriptions") != 3 || f.count(t, "select count(*) from subscription_addresses") != 3 {
		t.Fatal("address quota bypass")
	}
	storeOK(t, f.s.SetSuspended(f.ctx, "alice", false))
	g := f.active(t, a)
	// Active subscriptions accept address changes without pause/resume.
	change, err := f.s.ChangeAddresses(f.ctx, ref(a), owner, store.AddressChange{Remove: []string{string(fixtureAccount)}})
	storeOK(t, err)
	if change.Removed != 1 || change.Subscription.Status != "active" || change.Subscription.ConfigVersion != g.ConfigVersion+1 || change.EffectiveAfter != g.ExpectedCursor {
		t.Fatal(change)
	}
	storeOK(t, f.s.SetSuspended(f.ctx, "alice", true))
	if err = checkpointOne(f.s, f.ctx, g, nextCursor(g, 100)); !errors.Is(err, store.ErrStale) {
		t.Fatal(err)
	}
	if f.count(t, "select count(*) from outbox where kind='owner_suspended'") != 2 {
		t.Fatal("missing suspend events")
	}
}

func TestStoreScanFencingAndWorkBatch(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "scan")
	g := f.active(t, c)
	initial, err := f.s.WorkBatch(f.ctx, []store.Guard{g}, nil)
	storeOK(t, err)
	cached := initial[c.ID].Snapshot
	if cached == nil || len(cached.Addresses) != 1 {
		t.Fatal(cached)
	}
	_, err = f.s.Pause(f.ctx, ref(c))
	storeOK(t, err)
	paused, err := f.s.WorkBatch(f.ctx, []store.Guard{g}, nil)
	storeOK(t, err)
	if len(paused) != 0 {
		t.Fatal("paused subscription admitted", paused)
	}
	change, err := f.s.ChangeAddresses(f.ctx, ref(c), createCommand("alice", "").Owner, store.AddressChange{Add: []string{"0:" + strings.Repeat("22", 32)}})
	storeOK(t, err)
	if change.Added != 1 || change.Subscription.ConfigVersion != g.ConfigVersion+1 || change.EffectiveAfter != g.ExpectedCursor {
		t.Fatal(change)
	}
	_, err = f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	if err = checkpointOne(f.s, f.ctx, g, nextCursor(g, 100)); !errors.Is(err, store.ErrStale) {
		t.Fatal("stale empty scan saved", err)
	}
	if err = f.s.SavePending(f.ctx, g, pending(g, "old-filter")); !errors.Is(err, store.ErrStale) {
		t.Fatal("stale payload saved", err)
	}
	updated, err := f.s.WorkBatch(f.ctx, []store.Guard{g}, map[string]*store.Snapshot{c.ID: cached})
	storeOK(t, err)
	fresh := updated[c.ID].Snapshot
	if fresh == nil || len(fresh.Addresses) != 2 || fresh.Guard.ConfigVersion != g.ConfigVersion+1 {
		t.Fatal("stale address snapshot", fresh)
	}
	again, err := f.s.WorkBatch(f.ctx, []store.Guard{fresh.Guard}, map[string]*store.Snapshot{c.ID: fresh})
	storeOK(t, err)
	if again[c.ID].Snapshot == nil || &again[c.ID].Snapshot.Addresses[0] != &fresh.Addresses[0] {
		t.Fatal("unchanged snapshot unnecessarily loaded")
	}
	g = fresh.Guard
	storeOK(t, f.s.SavePending(f.ctx, g, pending(g, "kept")))
	// A new worker snapshot needs only pending metadata, even when the address
	// set does not fit its budget. It must not load routing or reject delivery.
	saved, err := f.s.WorkBatch(f.ctx, []store.Guard{g}, nil)
	storeOK(t, err)
	if w := saved[c.ID]; w.PendingID != "kept" || w.TargetURL != cached.Config.URL || w.Snapshot != nil {
		t.Fatal("pending delivery depends on loading addresses", w)
	}
	_, err = f.s.Pause(f.ctx, ref(c))
	storeOK(t, err)
	change, err = f.s.ChangeAddresses(f.ctx, ref(c), createCommand("alice", "").Owner, store.AddressChange{Remove: fresh.Addresses})
	storeOK(t, err)
	if change.EffectiveAfter != nextCursor(g, 105) {
		t.Fatal("pending boundary lost", change)
	}
	// Set operations and no-op configuration preserve the version.
	same, err := f.s.ChangeAddresses(f.ctx, ref(c), createCommand("alice", "").Owner, store.AddressChange{Remove: fresh.Addresses})
	storeOK(t, err)
	if same.Subscription.ConfigVersion != change.Subscription.ConfigVersion || same.Removed != 0 {
		t.Fatal(same)
	}
}

func TestStoreActiveAddressChangeFencing(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "active-patch")
	g := f.active(t, c)
	initial, err := f.s.WorkBatch(f.ctx, []store.Guard{g}, nil)
	storeOK(t, err)
	cached := initial[c.ID].Snapshot
	if cached == nil || len(cached.Addresses) != 1 {
		t.Fatal(cached)
	}
	owner := createCommand("alice", "").Owner
	added := "0:" + strings.Repeat("33", 32)
	change, err := f.s.ChangeAddresses(f.ctx, ref(c), owner, store.AddressChange{Add: []string{added}})
	storeOK(t, err)
	if change.Added != 1 || change.Subscription.Status != "active" || change.Subscription.ConfigVersion != g.ConfigVersion+1 || change.EffectiveAfter != g.ExpectedCursor {
		t.Fatal(change)
	}
	// A scan made with the previous address set cannot be saved.
	if err = checkpointOne(f.s, f.ctx, g, nextCursor(g, 100)); !errors.Is(err, store.ErrStale) {
		t.Fatal("stale empty scan saved", err)
	}
	if err = f.s.SavePending(f.ctx, g, pending(g, "old-set")); !errors.Is(err, store.ErrStale) {
		t.Fatal("stale payload saved", err)
	}
	updated, err := f.s.WorkBatch(f.ctx, []store.Guard{g}, map[string]*store.Snapshot{c.ID: cached})
	storeOK(t, err)
	fresh := updated[c.ID].Snapshot
	if fresh == nil || len(fresh.Addresses) != 2 || fresh.Guard.ConfigVersion != g.ConfigVersion+1 || fresh.Guard.ExpectedCursor != g.ExpectedCursor {
		t.Fatal("active change was not reloaded", fresh)
	}
	g = fresh.Guard
	storeOK(t, f.s.SavePending(f.ctx, g, pending(g, "kept")))
	var before, after []byte
	storeOK(t, f.pool.QueryRow(f.ctx, "select body from pending_batches where subscription_id=$1::uuid", c.ID).Scan(&before))
	// With a pending batch the change starts after it and keeps its bytes.
	change, err = f.s.ChangeAddresses(f.ctx, ref(c), owner, store.AddressChange{Remove: []string{added}})
	storeOK(t, err)
	if change.Removed != 1 || change.Subscription.Status != "active" || change.EffectiveAfter != nextCursor(g, 105) {
		t.Fatal("pending boundary lost", change)
	}
	storeOK(t, f.pool.QueryRow(f.ctx, "select body from pending_batches where subscription_id=$1::uuid", c.ID).Scan(&after))
	if !bytes.Equal(before, after) {
		t.Fatal("active address change rewrote pending")
	}
	// The unchanged pending is still acknowledged under the current lease.
	a, err := f.s.ReserveAttempt(f.ctx, g, "kept")
	storeOK(t, err)
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 200}))
	if state := f.get(t, c); state.Pending != nil || state.Cursor != nextCursor(g, 105) || state.ConfigVersion != g.ConfigVersion+1 {
		t.Fatal("pending ACK after active address change", state)
	}
}

func TestStoreLeaseFencingAndRetryBytes(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "lease")
	g := f.active(t, c)
	p := pending(g, "stable-id")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	first, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	if _, err = f.s.ReserveAttempt(f.ctx, g, p.DeliveryID); !errors.Is(err, store.ErrNotDue) {
		t.Fatal("concurrent reservation", err)
	}
	f.exec(t, "update leases set lease_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid", c.ID)
	renewed, err := f.s.Renew(f.ctx, []store.Guard{g}, time.Minute)
	storeOK(t, err)
	if len(renewed) != 0 {
		t.Fatal("expired lease resurrected")
	}
	claims, err := f.s.ClaimNetwork(f.ctx, "replacement", 1, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	if len(claims) != 1 || claims[0].Guard.LeaseToken <= g.LeaseToken {
		t.Fatal(claims)
	}
	newer := claims[0].Guard
	// The request of the previous holder may still be on the wire: the new
	// holder waits for that attempt instead of sending a concurrent copy.
	if _, err = f.s.ReserveAttempt(f.ctx, newer, p.DeliveryID); !errors.Is(err, store.ErrNotDue) {
		t.Fatal("reserved over an open attempt of the previous lease", err)
	}
	// Its late result is only logged, and that ends the wait.
	if err = f.s.ApplyResult(f.ctx, g, first.ID, store.Result{StatusCode: 200}); !errors.Is(err, store.ErrStale) {
		t.Fatal(err)
	}
	second, err := f.s.ReserveAttempt(f.ctx, newer, p.DeliveryID)
	storeOK(t, err)
	if second.DeliveryID != first.DeliveryID || !bytes.Equal(first.Body, second.Body) || !bytes.Equal(second.Body, p.Body) || second.Number != 2 {
		t.Fatal("retry changed payload", second)
	}
	storeOK(t, f.s.ApplyResult(f.ctx, newer, second.ID, store.Result{StatusCode: 204}))
	storeOK(t, f.s.ApplyResult(f.ctx, newer, second.ID, store.Result{StatusCode: 204}))
	after := f.get(t, c)
	if after.Pending != nil || after.Cursor != p.CursorTo || after.LastSuccessAt == nil {
		t.Fatal(after)
	}
	if f.count(t, "select count(*) from delivery_log where applied_to_state") != 1 {
		t.Fatal("ACK accounting mismatch")
	}
	// Release does not reset the monotonically increasing token.
	storeOK(t, f.s.Release(f.ctx, newer))
	claims, err = f.s.ClaimNetwork(f.ctx, "third", 1, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	if len(claims) != 1 || claims[0].Guard.LeaseToken <= newer.LeaseToken {
		t.Fatal(claims)
	}
	if err = f.s.Release(f.ctx, newer); !errors.Is(err, store.ErrStale) {
		t.Fatal("stale release", err)
	}
}

func TestStoreInFlightPausePatchSuspendAndURL(t *testing.T) {
	for _, mode := range []string{"pause", "suspend", "filter", "url_roundtrip", "delete"} {
		t.Run(mode, func(t *testing.T) {
			f := newServiceFixture(t)
			c := f.create(t, mode)
			g := f.active(t, c)
			p := pending(g, "inflight")
			storeOK(t, f.s.SavePending(f.ctx, g, p))
			attempt, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
			storeOK(t, err)
			switch mode {
			case "suspend":
				storeOK(t, f.s.SetSuspended(f.ctx, "alice", true))
			case "delete":
				storeOK(t, f.s.Delete(f.ctx, ref(c)))
			default:
				_, err = f.s.Pause(f.ctx, ref(c))
				storeOK(t, err)
				if mode == "filter" {
					cfg := c.Subscription.Config
					cfg.Filters = json.RawMessage(`{"in_msg_opcodes":["0x12345678"]}`)
					_, err = f.s.Patch(f.ctx, ref(c), false, func(store.Subscription) (store.SubscriptionConfig, error) { return cfg, nil }, nil)
					storeOK(t, err)
				}
				if mode == "url_roundtrip" {
					cfg := c.Subscription.Config
					cfg.URL = "https://example.com/new"
					_, err = f.s.Patch(f.ctx, ref(c), false, func(store.Subscription) (store.SubscriptionConfig, error) { return cfg, nil }, nil)
					storeOK(t, err)
					_, err = f.s.Patch(f.ctx, ref(c), false, func(store.Subscription) (store.SubscriptionConfig, error) { return c.Subscription.Config, nil }, nil)
					storeOK(t, err)
				}
			}
			err = f.s.ApplyResult(f.ctx, g, attempt.ID, store.Result{StatusCode: 200})
			if mode == "url_roundtrip" || mode == "delete" {
				if !errors.Is(err, store.ErrStale) {
					t.Fatal(err)
				}
			} else {
				storeOK(t, err)
				if f.get(t, c).Pending != nil {
					t.Fatal("valid ACK rejected")
				}
			}
			if mode == "url_roundtrip" {
				current := f.get(t, c)
				if current.Lease.Guard.LeaseToken != g.LeaseToken+2 {
					t.Fatal(current.Lease)
				}
				ng := f.active(t, c)
				retry, err := f.s.ReserveAttempt(f.ctx, ng, p.DeliveryID)
				storeOK(t, err)
				if retry.TargetURL != c.Subscription.Config.URL || !bytes.Equal(retry.Body, p.Body) {
					t.Fatal(retry)
				}
			}
		})
	}
}

func TestStoreIdempotentMutationAndRotation(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "rotate")
	r := ref(c)
	r.Idempotency = store.Idempotency{Key: "addresses", RequestHash: sha256.Sum256([]byte("normalized addresses"))}
	patch := store.AddressChange{Add: []string{"0:" + strings.Repeat("44", 32)}}
	owner := createCommand("alice", "").Owner
	first, err := f.s.ChangeAddresses(f.ctx, r, owner, patch)
	storeOK(t, err)
	second, err := f.s.ChangeAddresses(f.ctx, r, owner, patch)
	storeOK(t, err)
	if second.Added != 1 || second.Subscription.ConfigVersion != first.Subscription.ConfigVersion || second.EffectiveAfter != first.EffectiveAfter {
		t.Fatal(second)
	}
	g := f.active(t, c)
	p := pending(g, "rotate")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	secret, err := f.s.RotateSecret(f.ctx, ref(c), "key")
	storeOK(t, err)
	same, err := f.s.RotateSecret(f.ctx, ref(c), "key")
	storeOK(t, err)
	if same != secret {
		t.Fatal("rotation replay changed secret")
	}
	latest, err := f.s.RotateSecret(f.ctx, ref(c), "different")
	storeOK(t, err)
	if latest == secret || latest == c.Secret {
		t.Fatal("rotation did not replace secret")
	}
	replay, err := f.s.RotateSecret(f.ctx, ref(c), "key")
	storeOK(t, err)
	if replay != secret {
		t.Fatal("old idempotency key lost its original result")
	}
	a, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	if len(a.SigningSecret) != 32 || "whsec_"+base64.StdEncoding.EncodeToString(a.SigningSecret) != latest {
		t.Fatal("new attempt did not use only the current secret, or replay reactivated an old key")
	}
	if !bytes.Equal(a.Body, p.Body) || a.DeliveryID != p.DeliveryID {
		t.Fatal("rotation changed pending")
	}
	// Rotate again while an attempt signed with the previous key is in flight.
	nextSecret, err := f.s.RotateSecret(f.ctx, ref(c), "third")
	storeOK(t, err)
	state := f.get(t, c)
	if nextSecret == latest || state.Cursor != g.ExpectedCursor || state.ConfigVersion != g.ConfigVersion || state.Lease.Guard.LeaseToken != g.LeaseToken {
		t.Fatal("rotation changed delivery state")
	}
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 200}))
	if f.get(t, c).Cursor != p.CursorTo {
		t.Fatal("rotation rejected an in-flight ACK")
	}
	g.ExpectedCursor = p.CursorTo
	next := pending(g, "after-rotation")
	next.CursorTo = nextCursor(g, 106)
	storeOK(t, f.s.SavePending(f.ctx, g, next))
	a, err = f.s.ReserveAttempt(f.ctx, g, next.DeliveryID)
	storeOK(t, err)
	if "whsec_"+base64.StdEncoding.EncodeToString(a.SigningSecret) != nextSecret {
		t.Fatal("attempt reused retired secret")
	}
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 200}))
}

func TestStoreFailureCycleAndRetention(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "fail")
	g := f.active(t, c)
	p := pending(g, "failed")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	a, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 503, RetryAfter: 10 * time.Hour, ResponseSnippet: strings.Repeat("é", 300) + "\x00"}))
	before := f.get(t, c)
	if before.FailingSince == nil || before.Pending == nil || before.Pending.Attempt != 1 || before.Pending.NextAttemptAt == nil {
		t.Fatal(before)
	}
	if delta := time.Until(*before.Pending.NextAttemptAt); delta < 9*time.Minute || delta > 11*time.Minute {
		t.Fatal("Retry-After cap", delta)
	}
	_, err = f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	same := f.get(t, c)
	if !same.FailingSince.Equal(*before.FailingSince) {
		t.Fatal("resume active reset failures")
	}
	f.exec(t, "update delivery_state set failing_since=clock_timestamp()-interval '25 hours' where subscription_id=$1::uuid", c.ID)
	f.exec(t, "update pending_batches set next_attempt_at=clock_timestamp(),consecutive_failures=$2 where subscription_id=$1::uuid", c.ID, store.FailuresBeforePause-2)
	a, err = f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 503}))
	if f.get(t, c).Status != "active" {
		t.Fatal("paused before enough failed attempts")
	}
	f.exec(t, "update pending_batches set next_attempt_at=clock_timestamp() where subscription_id=$1::uuid", c.ID)
	a, err = f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 503}))
	if f.get(t, c).StatusReason != "endpoint_failing" {
		t.Fatal("fresh failure did not enforce deadline")
	}
	_, err = f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	after := f.get(t, c)
	if after.FailingSince != nil || after.Pending.Attempt != 3 || after.Pending.NextAttemptAt != nil {
		t.Fatal(after)
	}
	a, err = f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 413}))
	after = f.get(t, c)
	if after.StatusReason != "payload_too_large" || after.Pending == nil {
		t.Fatal(after)
	}
	_, err = f.s.Pause(f.ctx, ref(c))
	storeOK(t, err)
	if f.get(t, c).StatusReason != "payload_too_large" {
		t.Fatal("pause erased reason")
	}
	r := ref(c)
	earliest := int32(200)
	r.EarliestMCSeqno = &earliest
	_, err = f.s.Resume(f.ctx, r)
	storeOK(t, err) // persisted pending survives hot eviction
	a, err = f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 200}))
	_, err = f.s.Pause(f.ctx, ref(c))
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, r)
	if !errors.Is(err, store.ErrStartTooOld) || f.get(t, c).Status != "expired" {
		t.Fatal(err)
	}
	if _, err = f.s.Resume(f.ctx, ref(c)); !errors.Is(err, store.ErrConflict) {
		t.Fatal(err)
	}
	if _, err = f.s.ChangeAddresses(f.ctx, ref(c), createCommand("alice", "").Owner, store.AddressChange{Add: []string{"0:" + strings.Repeat("44", 32)}}); !errors.Is(err, store.ErrConflict) {
		t.Fatal("expired subscription accepted an address change", err)
	}
	var excerpt string
	storeOK(t, f.pool.QueryRow(f.ctx, "select response_excerpt from delivery_log where id=$1::bigint", 1).Scan(&excerpt))
	if len(excerpt) > 512 || strings.ContainsRune(excerpt, 0) {
		t.Fatal("unsafe excerpt")
	}
}

func TestStoreRetentionLeavesLeasedSubscriptionToItsWorker(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "leased")
	f.active(t, c)
	idle := f.create(t, "idle")
	_, err := f.s.Resume(f.ctx, ref(idle))
	storeOK(t, err)
	f.exec(t, "update leases set worker_id=null,lease_until=null where subscription_id=$1::uuid", idle.ID)
	sweep := func() {
		t.Helper()
		_, err := f.s.CheckRetention(f.ctx, domain.Mainnet, 1000000, 1000001, 0, "")
		storeOK(t, err)
	}
	// The saved cursor of both is behind the hot boundary. The worker of the
	// leased one may have scanned further in memory; nobody reads the other.
	sweep()
	if f.get(t, c).Status != "active" || f.get(t, idle).Status != "expired" {
		t.Fatal("retention with a live lease", f.get(t, c).Status, f.get(t, idle).Status)
	}
	f.exec(t, "update leases set lease_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid", c.ID)
	sweep()
	after := f.get(t, c)
	if after.Status != "expired" || after.StatusReason != "history_unavailable" {
		t.Fatal("expired lease kept the subscription", after)
	}
	if f.count(t, "select count(*) from outbox where kind='status_changed' and payload->>'status'='expired'") != 2 {
		t.Fatal("expiry lost outbox")
	}
}

func TestStoreOutboxClaimsAndDeletion(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "export")
	g := f.active(t, c)
	p := pending(g, "accounted")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	a, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	storeOK(t, f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 200}))
	storeOK(t, f.s.Delete(f.ctx, ref(c)))
	if f.count(t, "select count(*) from outbox where kind='subscription_deleted'") != 1 {
		t.Fatal("DELETE lost outbox")
	}
	tx, err := f.pool.Begin(f.ctx)
	storeOK(t, err)
	defer tx.Rollback(context.Background())
	var late string
	storeOK(t, tx.QueryRow(f.ctx, `insert into outbox(owner,kind,payload) values('alice','late','{}') returning id::text`).Scan(&late))
	// A later ID commits and is ACKed while the earlier transaction is invisible.
	f.exec(t, `insert into outbox(owner,kind,payload) values('alice','early_commit','{}')`)
	var wg sync.WaitGroup
	results := make(chan []store.OutboxEvent, 2)
	errs := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); events, e := f.s.ClaimOutbox(f.ctx, 64); results <- events; errs <- e }()
	}
	wg.Wait()
	close(results)
	close(errs)
	for e := range errs {
		storeOK(t, e)
	}
	seen := map[string]bool{}
	var events []store.OutboxEvent
	for batch := range results {
		for _, e := range batch {
			if seen[e.ID] {
				t.Fatal("concurrent duplicate claim")
			}
			seen[e.ID] = true
			events = append(events, e)
		}
	}
	if len(events) < 4 {
		t.Fatal(events)
	}
	e := events[0]
	acked, err := f.s.AckOutbox(f.ctx, []store.OutboxAck{{ID: e.ID, Token: late}})
	storeOK(t, err)
	if len(acked) != 0 {
		t.Fatal("foreign token accepted")
	}
	f.exec(t, "update outbox set claim_until=clock_timestamp()-interval '1 second' where id=$1::uuid", e.ID)
	again, err := f.s.ClaimOutbox(f.ctx, 64)
	storeOK(t, err)
	if len(again) != 1 || again[0].ClaimToken == e.ClaimToken {
		t.Fatal(again)
	}
	acked, err = f.s.AckOutbox(f.ctx, []store.OutboxAck{{ID: e.ID, Token: e.ClaimToken}})
	storeOK(t, err)
	if len(acked) != 0 {
		t.Fatal("old token accepted")
	}
	token := again[0].ClaimToken
	for range 2 {
		acked, err = f.s.AckOutbox(f.ctx, []store.OutboxAck{{ID: e.ID, Token: token}})
		storeOK(t, err)
		if len(acked) != 1 {
			t.Fatal("ACK not idempotent")
		}
	}
	storeOK(t, tx.Commit(f.ctx))
	lateEvents, err := f.s.ClaimOutbox(f.ctx, 64)
	storeOK(t, err)
	if len(lateEvents) != 1 || lateEvents[0].ID != late {
		t.Fatal("late commit lost behind watermark", lateEvents)
	}
}

func TestStoreEmptyProgressAndBatchIsolation(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "progress")
	g := f.active(t, c)
	now := time.Now()
	var p store.ScanProgress
	p.Observe(g, now)
	for mc := int32(100); mc < 120; mc++ {
		storeOK(t, p.Advance(g, nextCursor(g, mc)))
	}
	if _, due := p.Due(now.Add(29 * time.Second)); due {
		t.Fatal("checkpoint per block")
	}
	checkpoint, due := p.Due(now.Add(30 * time.Second))
	if !due || checkpoint.Guard.ExpectedCursor != g.ExpectedCursor {
		t.Fatal(checkpoint)
	}
	if f.get(t, c).Cursor != g.ExpectedCursor {
		t.Fatal("in-memory progress persisted early")
	}
	var restarted store.ScanProgress
	restarted.Observe(g, now)
	if restarted.Cursor() != g.ExpectedCursor {
		t.Fatal("restart skipped uncommitted scan")
	}
	applied, err := f.s.Checkpoint(f.ctx, []store.Checkpoint{checkpoint})
	storeOK(t, err)
	if len(applied) != 1 || f.get(t, c).Cursor != checkpoint.To {
		t.Fatal(applied)
	}
	states, err := f.s.WorkBatch(f.ctx, []store.Guard{g}, nil)
	storeOK(t, err)
	fresh, ok := states[c.ID]
	if !ok {
		t.Fatal("checkpointed subscription missing from WorkBatch")
	}
	p.Observe(fresh.Guard, now.Add(30*time.Second))
	if p.Cursor() != checkpoint.To {
		t.Fatal("checkpoint did not reset baseline")
	}
	storeOK(t, p.Advance(fresh.Guard, nextCursor(g, 121)))
	// Empty prefix is included in the next pending's persisted from_cursor.
	payload := pending(fresh.Guard, "empty-prefix")
	payload.CursorTo = nextCursor(g, 122)
	storeOK(t, f.s.SavePending(f.ctx, p.Guard(), payload))
	if f.get(t, c).Pending.FromCursor != checkpoint.To {
		t.Fatal("pending skipped empty prefix")
	}
	changed := fresh.Guard
	changed.ConfigVersion++
	p.Observe(changed, now)
	if p.Cursor() != changed.ExpectedCursor {
		t.Fatal("stale progress survived config change")
	}
}

func TestStoreRenewSkipsOnlyLockedLease(t *testing.T) {
	f := newServiceFixture(t)
	// More than a chunk: a lease held in the first chunk, as by a slow command
	// of its owner, costs neither that chunk nor the next one their renewal.
	var guards []store.Guard
	for i := 0; i < store.BatchSize+1; i++ {
		c := f.create(t, fmt.Sprint(i))
		guards = append(guards, f.active(t, c))
	}
	slices.SortFunc(guards, func(a, b store.Guard) int { return strings.Compare(a.SubscriptionID, b.SubscriptionID) })
	tx, err := f.pool.Begin(f.ctx)
	storeOK(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(f.ctx, "select 1 from leases where subscription_id=$1::uuid for update", guards[0].SubscriptionID)
	storeOK(t, err)
	renewed, err := f.s.Renew(f.ctx, guards, 2*time.Minute)
	storeOK(t, err)
	if len(renewed) != len(guards)-1 {
		t.Fatal("one locked lease held back other renewals", len(renewed))
	}
	for _, c := range renewed {
		if c.Guard.SubscriptionID == guards[0].SubscriptionID {
			t.Fatal("renewed a lease locked by another transaction")
		}
	}
	storeOK(t, tx.Rollback(f.ctx))
	renewed, err = f.s.Renew(f.ctx, guards, time.Minute)
	storeOK(t, err)
	if len(renewed) != len(guards) {
		t.Fatal("unblocked renew incomplete")
	}
}

func TestStoreConcurrentScanAndPatch(t *testing.T) {
	f := newServiceFixture(t)
	for i := 0; i < 12; i++ {
		c := f.create(t, fmt.Sprint(i))
		g := f.active(t, c)
		to := nextCursor(g, 100)
		start := make(chan struct{})
		scanned := make(chan error, 1)
		patched := make(chan store.Change, 1)
		failed := make(chan error, 1)
		go func() { <-start; scanned <- checkpointOne(f.s, f.ctx, g, to) }()
		go func() {
			<-start
			_, e := f.s.Pause(f.ctx, ref(c))
			if e != nil {
				failed <- e
				return
			}
			change, e := f.s.ChangeAddresses(f.ctx, ref(c), createCommand("alice", "").Owner, store.AddressChange{Add: []string{"0:" + strings.Repeat("55", 32)}})
			if e != nil {
				failed <- e
				return
			}
			_, e = f.s.Resume(f.ctx, ref(c))
			if e != nil {
				failed <- e
				return
			}
			patched <- change
		}()
		close(start)
		scanErr := <-scanned
		var change store.Change
		select {
		case e := <-failed:
			t.Fatal(e)
		case change = <-patched:
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
		after := f.get(t, c)
		if scanErr == nil {
			if change.EffectiveAfter != to || after.Cursor != to {
				t.Fatal("successful scan not covered by PATCH boundary")
			}
		} else if errors.Is(scanErr, store.ErrStale) {
			if after.Cursor != g.ExpectedCursor || change.EffectiveAfter != g.ExpectedCursor {
				t.Fatal("rejected scan moved cursor")
			}
		} else {
			t.Fatal(scanErr)
		}
		if err := checkpointOne(f.s, f.ctx, g, nextCursor(g, 101)); !errors.Is(err, store.ErrStale) {
			t.Fatal("old scan survived complete pause/PATCH/resume", err)
		}
	}
}

func TestStoreAtomicACKRollbackAndRestart(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "atomic")
	g := f.active(t, c)
	p := pending(g, "rollback")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	a, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	// Force pending deletion to fail after cursor/log updates have run.
	f.exec(t, `create function reject_pending_delete() returns trigger language plpgsql as $$ begin raise exception 'injected delete failure'; end $$; create trigger reject_pending_delete before delete on pending_batches for each row execute function reject_pending_delete()`)
	if err = f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 200}); err == nil {
		t.Fatal("expected pending deletion failure")
	}
	current := f.get(t, c)
	if current.Cursor != g.ExpectedCursor || current.Pending == nil || current.LastSuccessAt != nil || f.count(t, "select count(*) from delivery_log where completed_at is not null") != 0 {
		t.Fatal("partial ACK commit", current)
	}
	f.exec(t, "drop trigger reject_pending_delete on pending_batches")
	// Re-open the Store with no in-memory state after a lost HTTP/ACK outcome.
	restarted, err := store.New(f.pool, f.key)
	storeOK(t, err)
	// The lease outlives the reservation of the lost attempt: both have ended.
	f.exec(t, "update leases set lease_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid", c.ID)
	f.exec(t, "update delivery_log set reserved_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid and completed_at is null", c.ID)
	claims, err := restarted.ClaimNetwork(f.ctx, "restart", 1, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	if len(claims) != 1 {
		t.Fatal(claims)
	}
	again, err := restarted.ReserveAttempt(f.ctx, claims[0].Guard, p.DeliveryID)
	storeOK(t, err)
	if !bytes.Equal(again.Body, a.Body) || again.DeliveryID != a.DeliveryID {
		t.Fatal("crash changed pending")
	}
	storeOK(t, restarted.ApplyResult(f.ctx, claims[0].Guard, again.ID, store.Result{StatusCode: 200}))
	if f.get(t, c).Cursor != p.CursorTo {
		t.Fatal("recovery failed")
	}
	// Expiry fences an old ACK concurrently with acquiring a new lease.
	c = f.create(t, "race")
	g = f.active(t, c)
	p = pending(g, "race")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	a, err = f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	f.exec(t, "update leases set lease_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid", c.ID)
	old := make(chan error, 1)
	go func() { old <- f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 200}) }()
	claims, err = f.s.ClaimNetwork(f.ctx, "new", 1, time.Minute, domain.Mainnet, "")
	storeOK(t, err)
	if len(claims) != 1 {
		t.Fatal(claims)
	}
	if err = <-old; !errors.Is(err, store.ErrStale) {
		t.Fatal(err)
	}
}

func TestStoreCheckpointContinuesAndChecksAllGuards(t *testing.T) {
	f := newServiceFixture(t)
	var cps []store.Checkpoint
	for i := 0; i < store.BatchSize+1; i++ {
		c := f.create(t, fmt.Sprint(i))
		g := f.active(t, c)
		cps = append(cps, store.Checkpoint{Guard: g, To: nextCursor(g, 100)})
	}
	slices.SortFunc(cps, func(a, b store.Checkpoint) int {
		return strings.Compare(a.Guard.SubscriptionID, b.Guard.SubscriptionID)
	})
	tx, err := f.pool.Begin(f.ctx)
	storeOK(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(f.ctx, "select 1 from subscriptions where id=$1::uuid for update", cps[0].Guard.SubscriptionID)
	storeOK(t, err)
	applied, err := f.s.Checkpoint(f.ctx, cps)
	if err == nil || len(applied) != 1 || applied[0].Guard != cps[len(cps)-1].Guard {
		t.Fatal("failed batch prevented independent checkpoint", len(applied), err)
	}
	storeOK(t, tx.Rollback(f.ctx))
	// Changed cursor, worker, token, configuration and expired lease reject writes.
	g := cps[0].Guard
	for _, mutate := range []func(*store.Guard){func(g *store.Guard) { g.ExpectedCursor.MCSeqno-- }, func(g *store.Guard) { g.WorkerID = "other" }, func(g *store.Guard) { g.LeaseToken++ }, func(g *store.Guard) { g.ConfigVersion++ }} {
		bad := g
		mutate(&bad)
		if err = checkpointOne(f.s, f.ctx, bad, cps[0].To); !errors.Is(err, store.ErrStale) {
			t.Fatal(err)
		}
	}
	f.exec(t, "update leases set lease_until=clock_timestamp()-interval '1 second' where subscription_id=$1::uuid", g.SubscriptionID)
	if err = checkpointOne(f.s, f.ctx, g, cps[0].To); !errors.Is(err, store.ErrStale) {
		t.Fatal(err)
	}
	// Both config and lease changes discard progress that only existed in memory.
	var progress store.ScanProgress
	progress.Observe(g, time.Now())
	storeOK(t, progress.Advance(g, cps[0].To))
	g.LeaseToken++
	progress.Observe(g, time.Now())
	if progress.Cursor() != g.ExpectedCursor {
		t.Fatal("new lease kept old scan progress")
	}
}

func TestStoreSuspendCreateAndOwnerDeletion(t *testing.T) {
	f := newServiceFixture(t)
	start := make(chan struct{})
	created := make(chan store.CreatedSubscription, 1)
	errs := make(chan error, 2)
	go func() {
		<-start
		c, e := f.s.CreatePaused(f.ctx, createCommand("alice", "concurrent"))
		created <- c
		errs <- e
	}()
	go func() { <-start; errs <- f.s.SetSuspended(f.ctx, "alice", true) }()
	close(start)
	storeOK(t, <-errs)
	storeOK(t, <-errs)
	c := <-created
	if !f.get(t, c).Suspended {
		t.Fatal("suspend/create race lost owner state")
	}
	n, err := f.s.DeleteOwner(f.ctx, "alice")
	storeOK(t, err)
	if n != 1 {
		t.Fatal(n)
	}
	if f.count(t, "select count(*) from leases") != 0 || f.count(t, "select count(*) from delivery_state") != 0 || f.count(t, "select count(*) from subscription_addresses") != 0 {
		t.Fatal("orphan state after owner deletion")
	}
	again := f.create(t, "new")
	if !again.Subscription.Suspended {
		t.Fatal("owner deletion removed suspension")
	}
	if f.count(t, "select count(*) from outbox where kind='subscription_deleted'") != 1 {
		t.Fatal("missing deletion event")
	}
}

func TestStoreForcesSynchronousCommit(t *testing.T) {
	f := newServiceFixture(t)
	f.exec(t, `create function require_sync_commit() returns trigger language plpgsql as $$begin if current_setting('synchronous_commit') <> 'on' then raise exception 'unsafe commit setting'; end if; if current_setting('transaction_isolation') <> 'read committed' then raise exception 'unexpected transaction snapshot'; end if; return new; end$$`)
	for _, table := range []string{"owners", "subscriptions", "subscription_addresses", "delivery_state", "leases", "pending_batches", "delivery_log", "idempotency_keys", "outbox"} {
		f.exec(t, "create trigger require_sync before insert or update on "+table+" for each row execute function require_sync_commit()")
	}
	config := f.pool.Config()
	config.ConnConfig.RuntimeParams["synchronous_commit"] = "off"
	config.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
	config.AfterConnect = nil
	pool, err := pgxpool.NewWithConfig(f.ctx, config)
	storeOK(t, err)
	defer pool.Close()
	s, err := store.New(pool, f.key)
	storeOK(t, err)
	f.s = s
	c := f.create(t, "durable")
	g := f.active(t, c)
	p := pending(g, "durable")
	storeOK(t, s.SavePending(f.ctx, g, p))
	a, err := s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	storeOK(t, s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 200}))
	events, err := s.ClaimOutbox(f.ctx, 64)
	storeOK(t, err)
	acks := make([]store.OutboxAck, 0, len(events))
	for _, e := range events {
		acks = append(acks, store.OutboxAck{ID: e.ID, Token: e.ClaimToken})
	}
	_, err = s.AckOutbox(f.ctx, acks)
	storeOK(t, err)
	var session string
	storeOK(t, pool.QueryRow(f.ctx, "show synchronous_commit").Scan(&session))
	if session != "off" {
		t.Fatal("test did not exercise override")
	}
}

func TestStoreUnknownAttemptAndLateSameLeaseResult(t *testing.T) {
	f := newServiceFixture(t)
	c := f.create(t, "unknown")
	g := f.active(t, c)
	p := pending(g, "unknown")
	storeOK(t, f.s.SavePending(f.ctx, g, p))
	a, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	if f.count(t, "select count(*) from delivery_log where result='unknown' and completed_at is null") != 1 {
		t.Fatal("reservation missing")
	}
	f.exec(t, "update delivery_log set reserved_until=clock_timestamp()-interval '1 second' where id=$1::bigint", a.ID)
	newer, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	if err = f.s.ApplyResult(f.ctx, g, a.ID, store.Result{StatusCode: 410}); !errors.Is(err, store.ErrStale) {
		t.Fatal("old attempt paused current delivery", err)
	}
	if f.get(t, c).Status != "active" {
		t.Fatal("stale response changed status")
	}
	storeOK(t, f.s.ApplyResult(f.ctx, g, newer.ID, store.Result{ErrorCode: "timeout"}))
	if f.count(t, "select count(*) from delivery_log where result='timeout' and applied_to_state") != 1 {
		t.Fatal("transport result category lost")
	}
	_, err = f.s.Pause(f.ctx, ref(c))
	storeOK(t, err)
	_, err = f.s.Resume(f.ctx, ref(c))
	storeOK(t, err)
	latest, err := f.s.ReserveAttempt(f.ctx, g, p.DeliveryID)
	storeOK(t, err)
	storeOK(t, f.s.ApplyResult(f.ctx, g, latest.ID, store.Result{StatusCode: 410}))
	if f.get(t, c).StatusReason != "endpoint_gone" || f.get(t, c).Pending == nil {
		t.Fatal("410 discarded pending")
	}
	if f.count(t, "select count(*) from delivery_log where result='http_error'") != 2 {
		t.Fatal("HTTP result category lost")
	}
}

// Test helper exercises the production batch checkpoint path and exposes a
// single rejected guard as ErrStale for the concurrency assertions above.
func checkpointOne(s *store.Postgres, ctx context.Context, g store.Guard, to domain.Cursor) error {
	applied, err := s.Checkpoint(ctx, []store.Checkpoint{{Guard: g, To: to}})
	if err != nil {
		return err
	}
	if len(applied) == 0 {
		return store.ErrStale
	}
	return nil
}
