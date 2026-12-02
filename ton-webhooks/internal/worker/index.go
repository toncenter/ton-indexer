package worker

import (
	"encoding/json"
	"slices"
	"strconv"
	"sync"

	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/source"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/store"
)

type routingFilter struct {
	version int64
	opcodes map[uint32]bool
	jettons source.JettonRoutingFilter
}

// Same reverse-index approach as streaming v2, local to the leases of one
// worker. No clients, replay history, durable queue or balancing state.
type addressIndex struct {
	sync.RWMutex
	addresses map[string][]indexEntry
	snapshots map[string]*store.Snapshot
}
type indexEntry struct {
	id     string
	filter *routingFilter
}

func newAddressIndex() *addressIndex {
	return &addressIndex{addresses: map[string][]indexEntry{}, snapshots: map[string]*store.Snapshot{}}
}
func (x *addressIndex) remove(id string) {
	x.Lock()
	defer x.Unlock()
	x.removeLocked(id)
}
func (x *addressIndex) removeLocked(id string) {
	if old := x.snapshots[id]; old != nil {
		for _, a := range old.Addresses {
			x.addresses[a] = slices.DeleteFunc(x.addresses[a], func(e indexEntry) bool { return e.id == id })
			if len(x.addresses[a]) == 0 {
				delete(x.addresses, a)
			}
		}
	}
	delete(x.snapshots, id)
}
func (x *addressIndex) set(s *store.Snapshot) error {
	x.Lock()
	defer x.Unlock()
	id := s.Guard.SubscriptionID
	if old := x.snapshots[id]; old != nil && old.Guard.ConfigVersion == s.Guard.ConfigVersion && old.Guard.LeaseToken == s.Guard.LeaseToken && old.Guard.WorkerID == s.Guard.WorkerID {
		return nil
	}
	var raw struct {
		Opcodes   []string                `json:"in_msg_opcodes"`
		Masters   []models.AccountAddress `json:"jetton_masters"`
		Direction string                  `json:"direction"`
	}
	if err := json.Unmarshal(s.Config.Filters, &raw); err != nil {
		return err
	}
	jettons, err := source.NewJettonRoutingFilter(raw.Direction, raw.Masters)
	if err != nil {
		return err
	}
	f := &routingFilter{version: s.Guard.ConfigVersion, opcodes: map[uint32]bool{}, jettons: jettons}
	for _, op := range raw.Opcodes {
		v, err := strconv.ParseUint(op, 0, 32)
		if err != nil {
			return err
		}
		f.opcodes[uint32(v)] = true
	}
	x.removeLocked(id)
	x.snapshots[id] = s
	for _, a := range s.Addresses {
		x.addresses[a] = append(x.addresses[a], indexEntry{id, f})
	}
	return nil
}

func after(a, b domain.Cursor) bool { cmp, err := domain.Compare(a, b); return err == nil && cmp > 0 }
func nextBlock(c domain.Cursor) int64 {
	n := int64(c.MCSeqno)
	if c.BlockComplete {
		n++
	}
	return n
}
