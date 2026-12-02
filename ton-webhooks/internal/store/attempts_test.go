package store

import (
	"testing"
	"time"
)

func TestRetryDelayStaysWithinEightToTwelveMinutes(t *testing.T) {
	for _, failures := range []int{4, 5, 20} {
		for _, status := range []int{400, 500, 429, 502, 503, 504} {
			for _, hint := range []time.Duration{0, time.Hour} {
				delay := retryDelay(failures, status, hint)
				if delay < 8*time.Minute || delay > 12*time.Minute {
					t.Fatalf("failures=%d status=%d Retry-After=%s: delay %s outside 8–12 minutes", failures, status, hint, delay)
				}
			}
		}
	}
}

func TestRetryAfterCannotExtendEarlyRetryBeyondTenMinutes(t *testing.T) {
	for _, status := range []int{429, 502, 503, 504} {
		if delay := retryDelay(1, status, time.Hour); delay != 10*time.Minute {
			t.Fatalf("status=%d: delay %s, want 10 minutes", status, delay)
		}
	}
}
