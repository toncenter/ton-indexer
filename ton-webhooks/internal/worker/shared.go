package worker

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/delivery"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
)

type routed struct {
	indices []int
	matched map[domain.Cursor][]models.AccountAddress
}
type readResult struct {
	page   source.Page
	head   int32
	err    error
	events *delivery.Events // payloads of every ready page so far
}

// Accumulate validated pages before saving a pending batch. Each page has its
// own snapshot; failed later pages cannot invalidate or advance a ready prefix.
// A bounded pass avoids holding sparse subscriptions indefinitely behind head.
func (w *Worker) readGroup(ctx context.Context, group []item, index *addressIndex, limits source.Limits) map[string]readResult {
	ctx, cancel := context.WithTimeout(ctx, source.MaxSnapshotDuration)
	defer cancel()
	out := make(map[string]readResult, len(group))
	active := slices.Clone(group)
	for pageNo := 0; pageNo < 64 && len(active) > 0 && ctx.Err() == nil; pageNo++ {
		pages := w.readPageGroup(ctx, active, index, limits)
		next := make([]item, 0, len(active))
		for _, i := range active {
			id := i.guard.SubscriptionID
			r := pages[id]
			previous, hadPrefix := out[id]
			if r.err != nil || r.page.Status != source.Ready {
				if !hadPrefix {
					out[id] = r
				}
				continue
			}
			r.events = previous.events
			if r.events == nil {
				r.events = &delivery.Events{}
			}
			if err := r.events.Add(r.page.Candidates); err != nil {
				out[id] = readResult{page: r.page, head: r.head, err: err}
				continue
			}
			out[id] = r
			through := r.page.ScannedThrough
			if r.events.Full(i.snapshot.Config) || through.BlockComplete && through.MCSeqno >= r.head ||
				!after(through, i.progress.Cursor()) || i.progress.Advance(i.guard, through) != nil {
				continue
			}
			next = append(next, i)
		}
		active = next
	}
	for _, i := range group {
		if _, ok := out[i.guard.SubscriptionID]; !ok {
			out[i.guard.SubscriptionID] = readResult{page: source.Page{Status: source.NotReady, ScannedThrough: i.progress.Cursor()}, head: -1, err: ctx.Err()}
		}
	}
	return out
}

// One discovery per common cursor/MC range. Heavy payloads are materialized once for
// the union. Any failure closes this snapshot; the scheduler retries members
// individually with fresh snapshots instead of reusing an exhausted session.
func (w *Worker) readPageGroup(ctx context.Context, group []item, index *addressIndex, limits source.Limits) (out map[string]readResult) {
	out = make(map[string]readResult, len(group))
	// The scheduler groups only identical cursors.
	start := group[0].progress.Cursor()
	members := map[string]item{}
	for _, i := range group {
		members[i.guard.SubscriptionID] = i
	}
	head := int32(-1)
	fail := func(err error) {
		for id, i := range members {
			out[id] = readResult{page: source.Page{Status: source.NotReady, ScannedThrough: i.progress.Cursor()}, head: head, err: err}
		}
	}
	var closeSession func(context.Context) error
	defer func() {
		if closeSession != nil {
			job, cancel := context.WithTimeout(context.Background(), time.Second)
			err := closeSession(job)
			cancel()
			if err != nil {
				fail(err)
			}
		}
	}()
	routes := map[string]*routed{}
	for id := range members {
		routes[id] = &routed{matched: map[domain.Cursor][]models.AccountAddress{}}
	}
	var materialize func([]int) (source.Page, error)
	if start.EventType == domain.Transactions {
		s, err := w.Reader.Open(ctx, w.Network, start.EventType, limits)
		if err != nil {
			fail(err)
			return
		}
		head, closeSession = s.Bounds().HeadMCSeqno, s.Close
		d, err := s.Discover(ctx, start)
		if err != nil {
			fail(err)
			return
		}
		candidates := d.Candidates()
		index.RLock()
		for n, c := range candidates {
			for _, entry := range index.addresses[string(c.Account)] {
				id, f := entry.id, entry.filter
				i, ok := members[id]
				if !ok || f.version != i.guard.ConfigVersion || !after(c.Position, i.progress.Cursor()) {
					continue
				}
				if len(f.opcodes) > 0 && (c.Opcode == nil || !f.opcodes[*c.Opcode]) {
					continue
				}
				routes[id].indices = append(routes[id].indices, n)
				routes[id].matched[c.Position] = []models.AccountAddress{c.Account}
			}
		}
		index.RUnlock()
		materialize = func(indices []int) (source.Page, error) {
			accounts := make([]models.AccountAddress, 0, len(indices))
			for _, n := range indices {
				accounts = append(accounts, candidates[n].Account)
			}
			return s.Materialize(ctx, d.Select(indices), source.TransactionFilter{Accounts: accounts})
		}
	} else {
		if w.Jettons == nil {
			fail(errors.New("jetton reader unavailable"))
			return
		}
		s, err := w.Jettons.Open(ctx, w.Network, start.EventType, limits)
		if err != nil {
			fail(err)
			return
		}
		head, closeSession = s.Bounds().HeadMCSeqno, s.Close
		d, err := s.Discover(ctx, start)
		if err != nil {
			fail(err)
			return
		}
		candidates := d.Candidates()
		index.RLock()
		for n, c := range candidates {
			if !c.RoutingComplete {
				for id, i := range members {
					if len(i.snapshot.Addresses) > 0 && after(c.Position, i.progress.Cursor()) {
						routes[id].indices = append(routes[id].indices, n)
					}
				}
				continue
			}
			for _, a := range [...]models.AccountAddress{c.Source, c.Destination} {
				for _, entry := range index.addresses[string(a)] {
					id, f := entry.id, entry.filter
					i, ok := members[id]
					if !ok || f.version != i.guard.ConfigVersion || !after(c.Position, i.progress.Cursor()) {
						continue
					}
					if !f.jettons.MatchesAddress(c, a) {
						continue
					}
					r := routes[id]
					if _, ok := r.matched[c.Position]; !ok {
						r.indices = append(r.indices, n)
					}
					if !slices.Contains(r.matched[c.Position], a) {
						r.matched[c.Position] = append(r.matched[c.Position], a)
					}
				}
			}
		}
		index.RUnlock()
		materialize = func(indices []int) (source.Page, error) {
			return s.Materialize(ctx, d.Select(indices))
		}
	}
	union := []int{}
	for _, r := range routes {
		union = append(union, r.indices...)
	}
	slices.Sort(union)
	union = slices.Compact(union)
	page, err := materialize(union)
	for _, i := range group {
		id := i.guard.SubscriptionID
		r := routes[id]
		p, e := page, err
		if p.Status == source.Ready && e == nil {
			selected := make([]source.Candidate, 0, len(r.indices))
			for _, c := range p.Candidates {
				matched, ok := r.matched[c.Position]
				// Exclusions with incomplete routing have no matched owner. They
				// carry no payload; the validated page still proves advancement.
				if !ok {
					continue
				}
				if c.JettonEvent != nil {
					event := *c.JettonEvent
					event.MatchedAddresses = slices.Clone(matched)
					slices.Sort(event.MatchedAddresses)
					c.JettonEvent = &event
				}
				selected = append(selected, c)
			}
			p.Candidates = selected
			if after(i.progress.Cursor(), p.ScannedThrough) {
				p.ScannedThrough = i.progress.Cursor()
			}
		} else {
			p.ScannedThrough = i.progress.Cursor()
		}
		out[id] = readResult{page: p, head: head, err: e}
	}
	return
}
