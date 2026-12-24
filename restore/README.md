# Back up and restore a standalone v1.4 database

Run from the repository root with the [standalone Compose stack](../docs/runbooks/docker-compose.md).
Use the PostgreSQL 19 tools in the running server container. Keep the dump
outside the database volume. For a transition from v1.3, reindex from scratch.

```sh
umask 077
mkdir -p private/dump
docker compose exec -T postgres sh -ec 'pg_dump -U "$POSTGRES_USER" -Fc "$POSTGRES_DB"' > private/dump/index.db
```

Restore into a new database on PostgreSQL 19 with pgton 1.0 installed.
The example leaves the running indexer on its original database.

```sh
docker compose exec -T postgres sh -ec 'createdb -U "$POSTGRES_USER" ton_index_restored'
docker compose exec -T postgres sh -ec 'pg_restore -U "$POSTGRES_USER" --exit-on-error --no-owner -d ton_index_restored' < private/dump/index.db
docker compose exec -T postgres sh -ec 'psql -U "$POSTGRES_USER" -d ton_index_restored -c "TABLE ton_db_version"'
```
