//go:build integration

package integration

import "testing"

func TestCleanupDrainsMultipleBatches(t *testing.T) {
	f := newServiceFixture(t)
	f.exec(t, `insert into outbox(owner,kind,payload,acked_at) select 'alice','status_changed','{}',clock_timestamp()-interval '8 days' from generate_series(1,3500)`)
	// Nobody consumed these: they expire by age, as acknowledged ones do.
	f.exec(t, `insert into outbox(owner,kind,payload,created_at) select 'alice','status_changed','{}',clock_timestamp()-interval '8 days' from generate_series(1,2500)`)
	f.exec(t, `insert into outbox(owner,kind,payload,created_at) values('alice','status_changed','{}',clock_timestamp()-interval '6 days')`)
	f.exec(t, `insert into outbox(owner,kind,payload) values('alice','status_changed','{}')`)
	storeOK(t, f.s.Cleanup(f.ctx))
	if n := f.count(t, "select count(*) from outbox where acked_at is null and created_at>clock_timestamp()-interval '7 days'"); n != 2 {
		t.Fatalf("cleanup removed a recent unacknowledged event: %d", n)
	}
	if n := f.count(t, "select count(*) from outbox"); n != 2 {
		t.Fatalf("cleanup left expired rows: %d", n)
	}
}
