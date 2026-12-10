//go:build integration

package integration

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/toncenter/ton-indexer/ton-index-go/index/strict"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/database"
)

func haContext(t *testing.T) context.Context {
	t.Helper()
	if os.Getenv("WEBHOOKS_TEST_HA") != "1" || os.Getenv("WEBHOOKS_TEST_CONTAINER") != "1" {
		t.Skip("requires isolated ha-compose.yml fixtures and explicit WEBHOOKS_TEST_HA=1")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func haEventually(t *testing.T, ctx context.Context, fn func() bool) {
	t.Helper()
	for !fn() {
		select {
		case <-ctx.Done():
			t.Fatal("HA fixture did not converge", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestHASentinelKeepsSnapshotsPinnedAcrossFailover(t *testing.T) {
	ctx := haContext(t)
	master := redis.NewClient(&redis.Options{Addr: "kv-ha-primary:6666"})
	replica := redis.NewClient(&redis.Options{Addr: "kv-ha-replica:6666"})
	defer master.Close()
	defer replica.Close()
	storeOK(t, replica.SlaveOf(ctx, "kv-ha-primary", "6666").Err())
	storeOK(t, master.Set(ctx, strict.FinalizedWatermarkKey, 103, 0).Err())
	unavailable, err := strict.NewStrictKVPoolWithSentinel("redis://kv-ha-primary:6666/0", 1, []string{"127.0.0.1:1"}, "kvrocks-ha")
	storeOK(t, err)
	if s, err := unavailable.Open(ctx); err == nil {
		s.Close()
		t.Fatal("silently fell back to the configured data host without Sentinel")
	}
	unavailable.Close()
	haEventually(t, ctx, func() bool {
		v, err := replica.Get(ctx, strict.FinalizedWatermarkKey).Int()
		return err == nil && v == 103
	})
	sentinel := redis.NewSentinelClient(&redis.Options{Addr: "sentinel-1:26379"})
	defer sentinel.Close()
	haEventually(t, ctx, func() bool {
		rows, err := sentinel.Replicas(ctx, "kvrocks-ha").Result()
		return err == nil && len(rows) == 1 && !strings.Contains(rows[0]["flags"], "down")
	})
	pool, err := strict.NewStrictKVPoolWithSentinel("redis://unused-address:1/0", 2,
		[]string{"127.0.0.1:1", "sentinel-1:26379", "sentinel-2:26379", "sentinel-3:26379"}, "kvrocks-ha")
	storeOK(t, err)
	defer pool.Close()
	active, err := pool.Open(ctx)
	storeOK(t, err)
	defer active.Close()
	idle, err := pool.Open(ctx)
	storeOK(t, err)
	storeOK(t, idle.Close())
	old, err := sentinel.GetMasterAddrByName(ctx, "kvrocks-ha").Result()
	storeOK(t, err)
	haEventually(t, ctx, func() bool {
		err := sentinel.Failover(ctx, "kvrocks-ha").Err()
		if err != nil && !strings.HasPrefix(err.Error(), "NOGOODSLAVE") {
			t.Fatal(err)
		}
		return err == nil
	})
	haEventually(t, ctx, func() bool {
		addr, err := sentinel.GetMasterAddrByName(ctx, "kvrocks-ha").Result()
		return err == nil && len(addr) == 2 && addr[0] != old[0]
	})
	if active.Check(ctx, 103) == nil {
		t.Fatal("old snapshot survived a master change")
	}
	storeOK(t, active.Close())
	storeOK(t, replica.Set(ctx, strict.FinalizedWatermarkKey, 104, 0).Err())
	var next *strict.StrictKVSession
	haEventually(t, ctx, func() bool {
		next, err = pool.Open(ctx)
		return err == nil
	})
	defer next.Close()
	if next.Head() != 104 {
		t.Fatal("reused an old-master idle connection", next.Head())
	}
	storeOK(t, next.Check(ctx, 104))
	// Destroy the pinned socket: even with a healthy Sentinel/new master, the
	// same snapshot must fail and only a fresh checkout may reconnect.
	storeOK(t, replica.Do(ctx, "CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes").Err())
	if next.Check(ctx, 104) == nil {
		t.Fatal("snapshot transparently reconnected")
	}
	storeOK(t, next.Close())
	var fresh *strict.StrictKVSession
	haEventually(t, ctx, func() bool {
		fresh, err = pool.Open(ctx)
		if err != nil {
			return false
		}
		if err = fresh.Check(ctx, 104); err != nil {
			fresh.Close()
			return false
		}
		return true
	})
	defer fresh.Close()
	// A regressed watermark still cannot satisfy an already committed cursor.
	storeOK(t, replica.Set(ctx, strict.FinalizedWatermarkKey, 102, 0).Err())
	if fresh.Check(ctx, 104) == nil {
		t.Fatal("accepted a regressed watermark")
	}
}

func TestHAPostgresSkipsStandbyAndReconnectsToPromotedNode(t *testing.T) {
	ctx := haContext(t)
	standby, err := pgx.Connect(ctx, "postgres://postgres:fixture-source@source-ha-replica:5432/source?sslmode=disable")
	storeOK(t, err)
	defer standby.Close(ctx)
	var recovery bool
	storeOK(t, standby.QueryRow(ctx, "select pg_is_in_recovery()").Scan(&recovery))
	if !recovery {
		t.Fatal("fixture must start as a real physical standby")
	}
	// A closed address, then a live standby, then the primary. The source role
	// is read-only on every node, which must not interfere with primary selection.
	dsn := "postgres://webhook_reader:fixture-reader@127.0.0.1:1,source-ha-replica:5432,source-db:5432/source?sslmode=disable&target_session_attrs=primary&connect_timeout=1"
	pool, err := database.OpenSource(ctx, dsn)
	storeOK(t, err)
	defer pool.Close()
	var oldPID int32
	var oldServer, readOnly string
	storeOK(t, pool.QueryRow(ctx, "select pg_backend_pid(),inet_server_addr()::text,current_setting('transaction_read_only')").Scan(&oldPID, &oldServer, &readOnly))
	if readOnly != "on" {
		t.Fatal("source lost read-only settings")
	}
	admin, err := pgx.Connect(ctx, "postgres://postgres:fixture-source@source-db:5432/source?sslmode=disable")
	storeOK(t, err)
	defer admin.Close(ctx)
	var promoted bool
	storeOK(t, standby.QueryRow(ctx, "select pg_promote(true,30)").Scan(&promoted))
	if !promoted {
		t.Fatal("replica promotion failed")
	}
	var killed bool
	storeOK(t, admin.QueryRow(ctx, "select pg_terminate_backend($1)", oldPID).Scan(&killed))
	if !killed {
		t.Fatal("fixture did not close the old connection")
	}
	var server string
	haEventually(t, ctx, func() bool {
		err := pool.QueryRow(ctx, "select inet_server_addr()::text,pg_is_in_recovery(),current_setting('transaction_read_only')").Scan(&server, &recovery, &readOnly)
		return err == nil && server != oldServer
	})
	if recovery || readOnly != "on" {
		t.Fatal("reconnected to wrong role or lost source read-only")
	}
	// The same routing works for a writable service/migration session.
	service, err := database.OpenService(ctx, strings.Replace(dsn, "webhook_reader:fixture-reader", "postgres:fixture-source", 1))
	storeOK(t, err)
	defer service.Close()
	storeOK(t, service.QueryRow(ctx, "show transaction_read_only").Scan(&readOnly))
	if readOnly != "off" {
		t.Fatal("service connected read-only")
	}
}
