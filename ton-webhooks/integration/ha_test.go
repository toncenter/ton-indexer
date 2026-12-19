//go:build integration

package integration

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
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
