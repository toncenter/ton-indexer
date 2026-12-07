//go:build integration

package integration

import (
	"strconv"
	"strings"
	"testing"

	"github.com/toncenter/ton-indexer/ton-index-go/index/strict"
)

func TestStrictKVPoolReusesConnectionsWithoutSnapshotReconnect(t *testing.T) {
	f := newReaderFixture(t)
	kv := kvClient(t, "KV", "18666")
	storeOK(t, kv.Set(f.ctx, strict.FinalizedWatermarkKey, 103, 0).Err())
	stats := func() int64 {
		raw, err := kv.Info(f.ctx, "stats").Result()
		storeOK(t, err)
		for _, line := range strings.Split(raw, "\n") {
			if value, ok := strings.CutPrefix(line, "total_connections_received:"); ok {
				n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
				storeOK(t, err)
				return n
			}
		}
		t.Fatal("connection count missing")
		return 0
	}
	clients := func() map[string]bool {
		raw, err := kv.ClientList(f.ctx).Result()
		storeOK(t, err)
		out := map[string]bool{}
		for _, line := range strings.Split(raw, "\n") {
			for _, field := range strings.Fields(line) {
				if id, ok := strings.CutPrefix(field, "id="); ok {
					out[id] = true
				}
			}
		}
		return out
	}
	beforeIDs, before := clients(), stats()
	pool, err := strict.NewStrictKVPool("redis://"+testAddress("KV", "18666")+"/0", 2)
	storeOK(t, err)
	defer pool.Close()
	first, err := pool.Open(f.ctx)
	storeOK(t, err)
	storeOK(t, first.Close())
	for n := 0; n < 5; n++ {
		s, err := pool.Open(f.ctx)
		storeOK(t, err)
		storeOK(t, first.Close())
		storeOK(t, s.Check(f.ctx, 103))
		storeOK(t, s.Close())
	}
	if got := stats() - before; got != 1 {
		t.Fatalf("six snapshots opened %d connections", got)
	}
	s, err := pool.Open(f.ctx)
	storeOK(t, err)
	for id := range clients() {
		if !beforeIDs[id] {
			storeOK(t, kv.ClientKillByFilter(f.ctx, "ID", id).Err())
		}
	}
	if err = s.Check(f.ctx, 103); err == nil {
		t.Fatal("lost snapshot connection reconnected")
	}
	storeOK(t, s.Close())
	next, err := pool.Open(f.ctx)
	storeOK(t, err)
	storeOK(t, next.Check(f.ctx, 103))
	storeOK(t, next.Close())
	if got := stats() - before; got != 2 {
		t.Fatalf("expected one replacement connection, got %d", got)
	}
	// A new checkout must observe the current watermark, even on the same socket.
	storeOK(t, kv.Set(f.ctx, strict.FinalizedWatermarkKey, 102, 0).Err())
	next, err = pool.Open(f.ctx)
	storeOK(t, err)
	defer next.Close()
	if next.Head() != 102 || next.Check(f.ctx, 103) == nil {
		t.Fatal("reused stale readiness")
	}
}

func TestStrictKVPoolReplacesDeadIdleConnection(t *testing.T) {
	f := newReaderFixture(t)
	kv := kvClient(t, "KV", "18666")
	storeOK(t, kv.Set(f.ctx, strict.FinalizedWatermarkKey, 103, 0).Err())
	pool, err := strict.NewStrictKVPool("redis://"+testAddress("KV", "18666")+"/0", 1)
	storeOK(t, err)
	defer pool.Close()
	s, err := pool.Open(f.ctx)
	storeOK(t, err)
	storeOK(t, s.Close())
	// A node restart or idle timeout closes the pooled socket between snapshots.
	storeOK(t, kv.Do(f.ctx, "CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes").Err())
	s, err = pool.Open(f.ctx)
	storeOK(t, err)
	defer s.Close()
	storeOK(t, s.Check(f.ctx, 103))
}
