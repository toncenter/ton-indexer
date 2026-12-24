# dns-auction-events

The v1.4 worker writes `.ton` auction events during indexing. Use this tool to
fill gaps in `dns_auction_events` by replaying item transactions. It requires
full transaction history and deploy message bodies in standalone or cold.
It reads item addresses from state and leaves existing events unchanged.

Build from `ton-index-go/` and test without writing.

```bash
go build -o dns-auction-events ./cmd/dns-auction-events

# Standalone
./dns-auction-events -pg "$PG" -dry-run

# Cold with a separate state database
./dns-auction-events -pg "$COLD_PG" -pg-state "$STATE_PG" -dry-run
```

Remove `-dry-run` to write. The tool processes 100 items per batch with
200 ms pauses. It uses finalized history when the frontier exists. For an
offline archive, finish loading all blocks first. To seed a new hot database,
finish the backfill in cold before running `init-hot-history.sh`.

The final log reports `items`, `events`, `applied`, `skipped_existing` and
`failed_items`. If any item fails, the command exits with an error. Successful
batches stay committed and you can rerun the command.
