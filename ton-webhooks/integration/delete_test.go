//go:build integration

package integration

import (
	"os"
	"testing"
	"time"
)

func TestDeleteMillionAddresses(t *testing.T) {
	if os.Getenv("WEBHOOKS_TEST_LARGE_DELETE") != "1" {
		t.Skip("explicit large-address deletion measurement")
	}
	f := newServiceFixture(t)
	c := f.create(t, "large-delete")
	f.exec(t, `insert into subscription_addresses select $1::uuid, decode('00'||lpad(to_hex(n),64,'0'),'hex') from generate_series(1,1000000) n`, c.ID)
	f.exec(t, `update subscriptions set address_count=1000001 where id=$1::uuid`, c.ID)
	started := time.Now()
	err := f.s.Delete(f.ctx, ref(c))
	t.Logf("DELETE with 1,000,001 addresses: %s, error: %v", time.Since(started), err)
	storeOK(t, err)
	if f.count(t, "select count(*) from subscription_addresses") != 0 {
		t.Fatal("cascade left addresses")
	}
}
