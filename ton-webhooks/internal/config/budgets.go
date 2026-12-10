package config

import (
	"fmt"
	"strconv"

	"github.com/toncenter/ton-indexer/ton-webhooks/internal/worker"
)

func loadBudgets(c *Config, get func(string) string) error {
	c.WorkerBudgets = worker.DefaultBudgets()
	b := &c.WorkerBudgets
	c.ServicePoolSize, c.SourcePoolSize = 4, 4
	for _, v := range []struct {
		name   string
		target *int
		max    int
	}{
		{"SERVICE_POOL_SIZE", &c.ServicePoolSize, 128}, {"SOURCE_POOL_SIZE", &c.SourcePoolSize, 128},
		{"WORKER_MAX_SUBSCRIPTIONS", &b.MaxSubscriptions, 10000},
		{"LIVE_SCANS", &b.LiveScans, 32}, {"BACKFILL_SCANS", &b.BackfillScans, 32},
		{"LIVE_HTTP", &b.LiveHTTP, 128}, {"BACKFILL_HTTP", &b.BackfillHTTP, 128},
		{"ENDPOINT_HTTP", &b.EndpointHTTP, 128}, {"OWNER_HTTP", &b.OwnerHTTP, 128},
		{"LIVE_ROWS", &b.LiveRows, 1000}, {"BACKFILL_ROWS", &b.BackfillRows, 1000},
		{"BACKFILL_LAG_BLOCKS", &b.BackfillLag, 1000000},
	} {
		if raw := get("WEBHOOKS_" + v.name); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > v.max {
				return fmt.Errorf("WEBHOOKS_%s must be 1..%d", v.name, v.max)
			}
			*v.target = n
		}
	}
	if raw := get("WEBHOOKS_MAX_PENDING_BYTES"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 1 {
			return fmt.Errorf("WEBHOOKS_MAX_PENDING_BYTES must be positive int64")
		}
		b.MaxPendingBytes = n
	}
	if c.Role == "worker" && c.ServicePoolSize < 2 {
		return fmt.Errorf("WEBHOOKS_SERVICE_POOL_SIZE must be at least 2: maintenance leadership reserves one connection")
	}
	if c.Role == "worker" && c.SourcePoolSize < b.LiveScans+b.BackfillScans+1 {
		return fmt.Errorf("WEBHOOKS_SOURCE_POOL_SIZE must reserve a connection for monitoring in addition to live/backfill scan slots")
	}
	return b.Validate()
}
