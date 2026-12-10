//go:build integration

package integration

import "testing"

func TestOutboxClaimReturnsEventsInOrder(t *testing.T) {
	f := newServiceFixture(t)
	f.exec(t, `insert into outbox(owner,kind,payload) select 'alice','status_changed','{}' from generate_series(1,100)`)
	events, err := f.s.ClaimOutbox(f.ctx, 64)
	storeOK(t, err)
	if len(events) != 64 {
		t.Fatal("claim size", len(events))
	}
	for n := 1; n < len(events); n++ {
		if events[n].ID < events[n-1].ID {
			t.Fatal("unordered claim")
		}
	}
}
