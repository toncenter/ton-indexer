// Package worker connects shared finalized reads, durable state and HTTP delivery.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/delivery"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/observability"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

const leaseTTL = 60 * time.Second

// storeTimeout bounds one call to the service database. PostgreSQL applies
// statement_timeout only while it answers, and never to the COMMIT wait for a
// synchronous standby: without a deadline of its own the worker would hang for
// as long as a primary stays silent without closing its connections.
const storeTimeout = 10 * time.Second

type Worker struct {
	Store                  *store.Postgres
	Reader                 source.Reader
	Jettons                source.JettonReader
	Sender                 delivery.Sender
	Network                domain.Network
	ID                     string
	Enabled                func() bool
	RetentionWarningBlocks int
	Budgets                Budgets
	Metrics                *observability.Metrics
	head                   atomic.Int64
}
type item struct {
	guard                    store.Guard
	snapshot                 *store.Snapshot
	progress                 store.ScanProgress
	pendingID, blockedReason string
	endpoint, owner          string
	busy                     bool
	wake, scheduled, checked time.Time
	acquired                 time.Time
	solo                     bool // keep failed reads isolated until this cursor advances
}
type outcome struct {
	item item
	err  error
}
type jobResult struct {
	class    int
	outcomes []outcome
	head     int32
	endpoint string
	owner    string
}

func (w *Worker) enabled() bool { return w.Enabled != nil && w.Enabled() }

// bounded returns the context of one store call and its release. After a
// missed deadline the other pooled connections most likely lead to the same
// silent server; they are dropped rather than costing one timeout each.
func (w *Worker) bounded(ctx context.Context) (context.Context, func()) {
	call, cancel := context.WithTimeout(ctx, storeTimeout)
	return call, func() {
		if call.Err() != nil && ctx.Err() == nil {
			w.Store.Reset()
		}
		cancel()
	}
}

func (w *Worker) Run(ctx context.Context) error {
	if w.Store == nil || w.Reader == nil || w.Sender == nil || w.ID == "" {
		return errors.New("incomplete worker configuration")
	}
	if w.Budgets == (Budgets{}) {
		w.Budgets = DefaultBudgets()
	}
	b := w.Budgets
	if err := b.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w.head.Store(-1)
	index := newAddressIndex()
	items := map[string]*item{}
	capacities := [4]int{b.LiveScans, b.BackfillScans, b.LiveHTTP, b.BackfillHTTP}
	running := [4]int{}
	endpoints, owners := map[string]int{}, map[string]int{}
	results := make(chan jobResult, b.LiveScans+b.BackfillScans+b.LiveHTTP+b.BackfillHTTP)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
		job, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		for _, i := range items {
			_ = w.Store.Release(job, i.guard)
		}
	}()
	wg.Add(1)
	go func() { defer wg.Done(); w.monitor(ctx) }()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	var maintenance, renew, pressureCheck time.Time
	lastClaimed := ""
	pressure := true // fail closed for new scans until the service watermark is known
	drop := func(i *item) {
		call, done := w.bounded(ctx)
		_ = w.Store.Release(call, i.guard)
		done()
		delete(items, i.guard.SubscriptionID)
		index.remove(i.guard.SubscriptionID)
	}
	for {
		var now time.Time
		select {
		case <-ctx.Done():
			return nil
		case result := <-results:
			running[result.class]--
			if result.endpoint != "" {
				endpoints[result.endpoint]--
				if endpoints[result.endpoint] == 0 {
					delete(endpoints, result.endpoint)
				}
				owners[result.owner]--
				if owners[result.owner] == 0 {
					delete(owners, result.owner)
				}
			}
			if result.head >= 0 {
				w.head.Store(int64(result.head))
			}
			for _, r := range result.outcomes {
				id := r.item.guard.SubscriptionID
				if current := items[id]; current == nil || current.guard.LeaseToken != r.item.guard.LeaseToken {
					continue
				}
				v := r.item
				v.busy = false
				items[id] = &v
				if r.err != nil && !errors.Is(r.err, store.ErrStale) && !errors.Is(r.err, store.ErrNotDue) && ctx.Err() == nil {
					slog.Warn("worker operation failed", "subscription_id", id)
				}
			}
			now = time.Now()
		case now = <-tick.C:
		}
		if !now.Before(pressureCheck) {
			pressureCheck = now.Add(time.Second)
			call, done := w.bounded(ctx)
			size, err := w.Store.PendingBytes(call)
			done()
			next := err != nil || size >= b.MaxPendingBytes
			if next != pressure {
				slog.Info("webhook scan admission changed", "paused", next)
			}
			pressure = next
			index.RLock()
			addressCount := len(index.addresses)
			index.RUnlock()
			w.Metrics.WorkerState(len(items), addressCount, running, capacities, pressure)
		}
		if !now.Before(maintenance) {
			maintenance = now.Add(time.Second)
			if w.enabled() {
				space := min(store.BatchSize, b.MaxSubscriptions-len(items))
				var victim *item
				if space == 0 {
					for _, i := range items {
						if !i.busy && now.Sub(i.acquired) >= 5*time.Second && (victim == nil || i.acquired.Before(victim.acquired)) {
							victim = i
						}
					}
					if victim != nil {
						space = 1
					}
				}
				var claims []store.Claim
				var err error
				if space > 0 {
					call, done := w.bounded(ctx)
					claims, err = w.Store.ClaimNetwork(call, w.ID, space, leaseTTL, w.Network, lastClaimed)
					done()
				}
				if space > 0 {
					w.observe("claim", err)
				}
				if len(claims) > 0 && victim != nil {
					if victim.progress.Cursor() != victim.guard.ExpectedCursor {
						call, done := w.bounded(ctx)
						_, _ = w.Store.Checkpoint(call, []store.Checkpoint{{Guard: victim.guard, To: victim.progress.Cursor()}})
						done()
					}
					drop(victim)
				}
				for _, c := range claims {
					items[c.Guard.SubscriptionID] = &item{guard: c.Guard, acquired: now}
					lastClaimed = c.Guard.SubscriptionID
				}
				if err != nil && ctx.Err() == nil {
					slog.Warn("lease claim failed")
				}
			}
		}
		if !now.Before(renew) {
			renew = now.Add(15 * time.Second)
			guards := make([]store.Guard, 0, len(items))
			for _, i := range items {
				guards = append(guards, i.guard)
			}
			call, done := w.bounded(ctx)
			_, err := w.Store.Renew(call, guards, leaseTTL)
			done()
			w.observe("renew", err)
			if err != nil && ctx.Err() == nil {
				slog.Warn("lease renewal failed")
			}
		}
		var checkpoints []store.Checkpoint
		for _, i := range items {
			if !i.busy {
				if cp, due := i.progress.Due(now); due {
					checkpoints = append(checkpoints, cp)
					if len(checkpoints) == store.BatchSize {
						break
					}
				}
			}
		}
		if len(checkpoints) > 0 {
			call, done := w.bounded(ctx)
			applied, err := w.Store.Checkpoint(call, checkpoints)
			done()
			w.observe("checkpoint", err)
			saved := make(map[string]bool, len(applied))
			for _, cp := range applied {
				saved[cp.Guard.SubscriptionID] = true
				if i := items[cp.Guard.SubscriptionID]; i != nil {
					i.guard.ExpectedCursor = cp.To
					i.progress.Observe(i.guard, now)
				}
			}
			for _, cp := range checkpoints {
				if i := items[cp.Guard.SubscriptionID]; i != nil && !saved[cp.Guard.SubscriptionID] {
					i.progress.Postpone(now)
				}
			}
			if err != nil && ctx.Err() == nil {
				slog.Warn("empty progress checkpoint failed")
			}
		}
		ready := make([]*item, 0, len(items))
		for _, i := range items {
			if i.busy || now.Before(i.wake) {
				continue
			}
			if !w.enabled() {
				drop(i)
				continue
			}
			ready = append(ready, i)
		}
		// Refresh at most one SQL batch per tick, rotating even subscriptions
		// whose address/HTTP budget is full. A busy prefix cannot hide others.
		sort.Slice(ready, func(a, c int) bool {
			if ready[a].checked.Equal(ready[c].checked) {
				return ready[a].guard.SubscriptionID < ready[c].guard.SubscriptionID
			}
			return ready[a].checked.Before(ready[c].checked)
		})
		ready = ready[:min(len(ready), store.BatchSize)]
		if len(ready) == 0 {
			continue
		}
		refreshed := make([]*item, 0, len(ready))
		guards := make([]store.Guard, len(ready))
		cached := make(map[string]*store.Snapshot, len(ready))
		for n, i := range ready {
			i.checked = now
			guards[n] = i.guard
			if i.snapshot != nil {
				cached[i.guard.SubscriptionID] = i.snapshot
			}
		}
		call, done := w.bounded(ctx)
		states, err := w.Store.WorkBatch(call, guards, cached)
		done()
		w.observe("work_batch", err)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("worker snapshot refresh failed")
			}
			continue
		}
		for _, i := range ready {
			state, ok := states[i.guard.SubscriptionID]
			if !ok {
				drop(i)
				continue
			}
			i.guard = state.Guard
			i.progress.Observe(i.guard, now)
			i.pendingID = state.PendingID
			u, err := url.Parse(state.TargetURL)
			if err != nil {
				i.wake = now.Add(time.Second)
				continue
			}
			i.endpoint = u.Scheme + "://" + u.Host
			i.owner = state.Owner
			i.blockedReason = state.BlockedReason
			if state.Snapshot != nil {
				if err = index.set(state.Snapshot); err != nil {
					i.wake = now.Add(time.Second)
					continue
				}
				i.snapshot = state.Snapshot
			} else {
				index.remove(i.guard.SubscriptionID)
				i.snapshot = nil
			}
			if state.NextAttemptAt != nil && state.PendingID != "" && state.NextAttemptAt.After(now) {
				// Retry-After is not a cache TTL: pause/resume can reset it
				// without replacing the lease. Recheck control state promptly.
				i.wake = now.Add(time.Second)
				if state.NextAttemptAt.Before(i.wake) {
					i.wake = *state.NextAttemptAt
				}
				continue
			}
			refreshed = append(refreshed, i)
		}
		// Within the checked batch, give the oldest operation the next slot.
		sort.SliceStable(refreshed, func(a, b int) bool { return refreshed[a].scheduled.Before(refreshed[b].scheduled) })
		for _, i := range refreshed {
			if i.busy {
				continue
			}
			backfill := w.head.Load() < 0 || nextBlock(i.progress.Cursor()) < w.head.Load()-int64(b.BackfillLag)
			class := 0
			if backfill {
				class = 1
			}
			if i.pendingID != "" {
				class += 2
			}
			if running[class] >= capacities[class] {
				continue
			}
			if class >= 2 && (endpoints[i.endpoint] >= b.EndpointHTTP || owners[i.owner] >= b.OwnerHTTP) {
				continue
			}
			if class < 2 && pressure {
				continue
			}
			group := []item{}
			limits := b.sourceLimits(backfill)
			for _, candidate := range refreshed {
				if candidate.busy {
					continue
				}
				if class >= 2 && candidate != i {
					continue
				}
				// Identical starting positions avoid making an advanced cursor
				// depend on missing routing context behind it in the same block.
				if class < 2 && (candidate.pendingID != "" || candidate.progress.Cursor() != i.progress.Cursor()) {
					continue
				}
				if class < 2 && candidate != i && (i.solo || candidate.solo) {
					continue
				}
				candidate.busy = true
				candidate.scheduled = now
				group = append(group, *candidate)
				if len(group) == store.BatchSize {
					break
				}
			}
			running[class]++
			if class >= 2 {
				endpoints[i.endpoint]++
				owners[i.owner]++
			}
			wg.Add(1)
			go func(class int, group []item, limits source.Limits) {
				defer wg.Done()
				result := jobResult{class: class, head: -1}
				if class >= 2 {
					result.endpoint, result.owner = group[0].endpoint, group[0].owner
					result.outcomes = []outcome{w.send(ctx, group[0])}
				} else {
					started := time.Now()
					reads := w.readGroup(ctx, group, index, limits)
					scanResult := "ready"
					for _, r := range reads {
						if r.err != nil {
							scanResult = "error"
							break
						}
						if r.page.Status != source.Ready {
							scanResult = string(r.page.Status)
						}
					}
					w.Metrics.Scan(string(group[0].guard.ExpectedCursor.EventType), len(group) > 1, scanResult, time.Since(started))
					for _, i := range group {
						r := reads[i.guard.SubscriptionID]
						result.head = r.head
						if len(group) > 1 && (r.err != nil || r.page.Status != source.Ready) {
							// The union does not identify the affected subscription.
							// Confirm its state in a fresh, individual read first.
							i.solo = true
							i.wake = time.Time{}
							result.outcomes = append(result.outcomes, outcome{item: i})
							continue
						}
						result.outcomes = append(result.outcomes, w.applyPage(ctx, i, r))
					}
				}
				select {
				case results <- result:
				case <-ctx.Done():
				}
			}(class, group, limits)
		}
	}
}

func (w *Worker) send(ctx context.Context, i item) outcome {
	out := outcome{item: i}
	out.item.wake = time.Now().Add(time.Second)
	call, done := w.bounded(ctx)
	a, err := w.Store.ReserveAttempt(call, i.guard, i.pendingID)
	done()
	w.observe("reserve", err)
	if err != nil {
		out.err = err
		return out
	}
	if ctx.Err() != nil || !w.enabled() {
		return out
	}
	// Stop claiming/scanning immediately on shutdown, but let a reserved HTTP
	// exchange finish. Its result gets a separate bounded persistence window.
	sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), delivery.AttemptTimeout)
	started := time.Now()
	result, err := w.Sender.Send(sendCtx, a)
	w.Metrics.Delivery(string(i.guard.ExpectedCursor.EventType), result.StatusCode, result.ErrorCode, err, time.Since(started))
	cancel()
	if errors.Is(err, context.Canceled) {
		// The sender lost the outcome: the reservation stays unknown, as after a crash.
		return out
	}
	if err != nil {
		result = store.Result{ErrorCode: "internal_error"}
	}
	out.err = w.applyResult(context.WithoutCancel(ctx), i.guard, a.ID, result)
	w.observe("apply_result", out.err)
	out.item.wake = time.Time{}
	return out
}

// Retry the idempotent result write, never the HTTP request. This also resolves
// an ambiguous COMMIT: ApplyResult recognizes an already completed attempt.
func (w *Worker) applyResult(ctx context.Context, g store.Guard, attempt string, result store.Result) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		err := w.Store.ApplyResult(ctx, g, attempt, result)
		if err == nil || errors.Is(err, store.ErrStale) || errors.Is(err, store.ErrInvalid) || errors.Is(err, store.ErrNotFound) {
			return err
		}
		w.Metrics.RetryResult()
		select {
		case <-ctx.Done():
			return err
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (w *Worker) applyPage(ctx context.Context, i item, r readResult) outcome {
	out := outcome{item: i}
	out.item.wake = time.Now().Add(time.Second)
	if ctx.Err() != nil || !w.enabled() {
		return out
	}
	// One deadline for the store calls of this page: its state and its batch.
	ctx, done := w.bounded(ctx)
	defer done()
	page, head, err := r.page, r.head, r.err
	g := i.guard
	if err != nil || page.Status == source.NotReady {
		out.item.solo = true
		if i.blockedReason != "source_not_ready" {
			out.err = w.Store.SourceState(ctx, g, "source_not_ready")
			w.observe("source_state", out.err)
		}
		return out
	}
	if page.Status == source.DataLoss {
		out.item.solo = true
		reason := "source_data_unavailable"
		if page.Reason == "cursor_before_hot_boundary" {
			reason = "history_unavailable"
		}
		out.err = w.Store.SourceState(ctx, g, reason)
		w.observe("source_state", out.err)
		return out
	}
	if page.Status != source.Ready {
		out.err = errors.New("unexpected source disposition")
		return out
	}
	pending, err := delivery.Build(g, out.item.snapshot.Config, r.events, page.ScannedThrough, head, time.Now())
	if err != nil {
		out.err = err
		return out
	}
	if pending.EventCount > 0 {
		out.err = w.Store.SavePending(ctx, g, pending)
		w.observe("save_pending", out.err)
		if out.err == nil {
			out.item.solo = false
		}
		out.item.wake = time.Time{}
		return out
	}
	if page.ScannedThrough != out.item.progress.Cursor() {
		out.err = out.item.progress.Advance(g, page.ScannedThrough)
		if out.err == nil {
			out.item.solo = false
		}
		out.item.wake = time.Time{}
	}
	if out.item.blockedReason != "" && out.err == nil {
		out.err = w.Store.SourceState(ctx, g, "")
		w.observe("source_state", out.err)
	}
	return out
}

func (w *Worker) observe(op string, err error) {
	if errors.Is(err, store.ErrStale) {
		w.Metrics.Operation(op, "stale")
	} else if errors.Is(err, store.ErrNotDue) {
		w.Metrics.Operation(op, "not_due")
	} else {
		w.Metrics.ErrorOperation(op, err)
	}
}
