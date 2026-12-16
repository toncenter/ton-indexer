# dns-auction-events

Backfills the `.ton` DNS auction records (`dns_auction_events` and their item and bidder indexes) in Kvrocks by
replaying each item's transactions from PostgreSQL. A record the worker already wrote stays as it is, so the tool can
run while the worker runs.

`-pg` points at the PostgreSQL that holds the full transaction history. The tool reads it read-only, 100 items per
batch with 200 ms pauses.

## Run

Build from `ton-index-go/`:

```bash
go build -o dns-auction-events ./cmd/dns-auction-events
```

Dry run first (no writes):

```bash
./dns-auction-events \
  -pg 'postgresql://user:pass@pg-host:5432/ton_index' \
  -kvrocks 'kvrocks-master:6666' \
  -kvrocks-password "$KVROCKS_PASSWORD" \
  -dry-run
```

Then run the same command without `-dry-run`.

## Check

The last log line is `done: items=... events=... applied=... skipped_existing=... failed_items=...`. Each failed item
has a `skip item <address>: <error>` line.
