SQL migrations for the separate service database go here, named `0001_name.sql`.
The runner creates its own checksum ledger. `0001_state.sql` creates the
complete v1 state: subscriptions, delivery, diagnostic-test reservations,
idempotency and outbox.
Applied SQL files are immutable; changes require another numbered migration.
Files run inside one transaction: do not include transaction control statements
or operations such as `CREATE INDEX CONCURRENTLY` that require autocommit.
