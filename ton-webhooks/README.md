# ton-webhooks

`ton-webhooks` delivers TON blockchain events to HTTP endpoints. A client
creates a subscription for one event type (`transactions` or
`jetton_transfers`) and a set of addresses. The service reads finalized data
from the indexer database and sends signed batches to the subscription URL.

Delivery is at-least-once and ordered within a subscription: the next batch is
not sent until the receiver acknowledges the current one with a `2xx`.

This document describes how to deploy and operate the service. The client API
is described by [api/openapi.yaml](api/openapi.yaml).

## Components

```text
clients ──> gateway (auth, quotas) ──> api ────┐
                                               ├──> service PostgreSQL 18
indexer history PostgreSQL ───────> worker ────┘
indexer state PostgreSQL (optional) ───┘ │
                                         └──> Smokescreen ──> subscriber endpoints
```

One binary runs three commands:

| Command | Purpose |
|---|---|
| `ton-webhooks api` | Client API `/api/webhooks/v1`, Swagger UI, private admin API `/admin/v1` on a separate listener |
| `ton-webhooks worker` | Reads the source, stores batches, delivers them, runs retention and cleanup |
| `ton-webhooks migrate` | Applies migrations to the service database |

External parts:

- **Service database**: a dedicated PostgreSQL 18 database. It stores
  subscriptions, addresses, cursors, the pending batch of each subscription,
  the delivery log and the outbox of management events.
- **Source** uses read-only PostgreSQL connections to the v1.4 indexer.
  Use the standalone database or the hot database with a separate state database.
- **Egress proxy**: [Smokescreen](https://github.com/stripe/smokescreen).
  Every outgoing webhook request goes through it; there is no direct fallback.
- **Gateway**: authenticates clients and tells the API who the owner is. See
  [Gateway and trust](#gateway-and-trust).

Mainnet and testnet are separate deployments with separate service databases,
roles, encryption keys and units. They can share one Smokescreen.

## Requirements

- Linux amd64 with systemd 249 or newer (for the provided playbooks).
- Go 1.26.3 to build. The service is pure Go and builds with `CGO_ENABLED=0`;
  native TON libraries are not needed.
- PostgreSQL 18 for the service database.
- Read-only access to the indexer databases.
- A host for Smokescreen with a working DNS resolver.

## Build

From the repository root:

```sh
# Plain Go build; the module uses ../ton-index-go.
(cd ton-webhooks && CGO_ENABLED=0 go build -trimpath -o ton-webhooks .)

# CMake target of an already configured build directory.
cmake --build build --target ton-webhooks

# Runtime image.
docker build --target webhooks -t ton-webhooks .
```

## Configuration

All settings are environment variables.

| Variable | Meaning |
|---|---|
| `WEBHOOKS_SERVICE_DSN` | Read-write DSN of the service database. Required by every command |
| `WEBHOOKS_SOURCE_DSN` | Read-only DSN for `standalone` or `hot`. Required by `api` and `worker` |
| `WEBHOOKS_STATE_DSN` | Read-only DSN for `state`. Required with `hot`. Omit with `standalone` |
| `WEBHOOKS_NETWORK` | `mainnet` or `testnet` |
| `WEBHOOKS_ENCRYPTION_KEY` | Base64 of 32 random bytes. Encrypts signing secrets in the service database |
| `WEBHOOKS_EGRESS_PROXY_URL` | HTTP(S) URL of Smokescreen. Required |
| `WEBHOOKS_DELIVERY_ENABLED` | Allows the worker to read the source and send webhooks. Default `false` |
| `WEBHOOKS_LISTEN` | Client API listener of `api`, health listener of `worker`. Default `127.0.0.1:8080` |
| `WEBHOOKS_ADMIN_LISTEN` | Private admin listener of `api`. Default `127.0.0.1:8081` |
| `WEBHOOKS_METRICS_LISTEN` | Private Prometheus listener. Default `127.0.0.1:8082` |
| `WEBHOOKS_RETENTION_WARNING_BLOCKS` | Distance to the oldest available source block that triggers a retention warning. Default `1000` |
| `WEBHOOKS_DEFAULT_OWNER` | Enables standalone mode with one owner; gateway headers are ignored |
| `WEBHOOKS_DEFAULT_MAX_SUBSCRIPTIONS`, `WEBHOOKS_DEFAULT_MAX_ADDRESSES` | Quotas of the standalone owner. Required in standalone mode |
| `WEBHOOKS_DEV_ALLOW_HTTP`, `WEBHOOKS_DEV_ALLOW_PRIVATE` | Development only: accept `http://` and private subscription URLs. Default `false` |

`WEBHOOKS_SERVICE_DSN`, `WEBHOOKS_SOURCE_DSN`, `WEBHOOKS_STATE_DSN` and
`WEBHOOKS_ENCRYPTION_KEY` can be read from a file: set `WEBHOOKS_<NAME>_FILE`
instead of the variable itself. The playbooks use this with systemd
credentials.

Capacity settings (prefix `WEBHOOKS_`):

| Variable | Default | Meaning |
|---|---:|---|
| `SERVICE_POOL_SIZE` / `SOURCE_POOL_SIZE` | 4 / 4 | Connections per pool per process. The worker requires at least two service connections. Each source pool needs one connection per scan slot and one for monitoring |
| `WORKER_MAX_SUBSCRIPTIONS` | 64 | Subscriptions one worker serves at a time. Subscriptions above the limit are served in turn |
| `LIVE_SCANS` / `BACKFILL_SCANS` | 1 / 1 | Parallel source reads for subscriptions near the head and for those catching up |
| `LIVE_HTTP` / `BACKFILL_HTTP` | 4 / 1 | Parallel deliveries of each class |
| `ENDPOINT_HTTP` | 2 | Parallel deliveries to one origin (scheme, host, port) |
| `OWNER_HTTP` | 2 | Parallel deliveries of one owner |
| `LIVE_ROWS` / `BACKFILL_ROWS` | 128 / 64 | Candidates read per page, at most 1000 |
| `BACKFILL_LAG_BLOCKS` | 32 | A subscription further than this from the head is served by the backfill slots |
| `MAX_PENDING_BYTES` | 1073741824 | Soft limit for the total size of stored undelivered batches of active subscriptions |

The playbooks set `WORKER_MAX_SUBSCRIPTIONS=1024`, `LIVE_HTTP=32`,
`BACKFILL_HTTP=8` and a worker service pool of 16; see
[Deployment with Ansible](#deployment-with-ansible). Keep `ENDPOINT_HTTP` and
`OWNER_HTTP` below `LIVE_HTTP`, so that one slow receiver or owner cannot take
every delivery slot.

A worker keeps the address sets of all subscriptions it serves in memory, and
there is no limit on their total size. Monitor the memory of the worker host.

## Databases

### Service database

- Use a dedicated database on PostgreSQL 18. Do not use the indexer database:
  `migrate` refuses to run in a database that looks like one.
- Create two roles. The migration role owns the schema. The runtime role gets
  only `SELECT`, `INSERT`, `UPDATE`, `DELETE` on tables and usage of
  sequences; grant them with `ALTER DEFAULT PRIVILEGES FOR ROLE <migration role>`
  so that later migrations stay covered.
- The service requires a read-write session with `synchronous_commit=on`. For
  a cluster, list every node in the DSN and add `target_session_attrs=primary`.
- Durability across a failover needs synchronous replication. While a
  synchronous standby is missing, commits wait. The worker bounds every
  database call with a 10 second deadline, then reconnects and retries;
  delivery stops until commits succeed.
- Run `ton-webhooks migrate` before starting a new version. `api` and `worker`
  never apply migrations, and `/readyz` fails until the migration ledger
  matches the binary.

### Source

- Create a separate role with `SELECT` on the indexer tables and
  `default_transaction_read_only=on`.
- For a cluster, list every node and add `target_session_attrs=primary`.

| Indexer layout | `WEBHOOKS_SOURCE_DSN` | `WEBHOOKS_STATE_DSN` |
|---|---|---|
| Standalone | standalone | unset |
| Hot with state, with or without an archive | hot | state |

Webhooks never read cold, including when the required history has already
rotated out of hot. A cold-only history source is unsupported. The owner
settings for the gateway are independent of the indexer layout.

Each page uses one read-only `REPEATABLE READ` snapshot per database.
History supplies the finalized height `F`. The state snapshot supplies the
watermark `W` and current jetton wallet owners. Scanning stops at `min(F, W)`.
Before hot publishes its first split, the oldest finalized masterchain block
defines the start of its range. Later the published split defines it.

If state is unavailable, the watermark is missing or either height falls
behind a saved cursor, the worker pauses new scans and retries with fresh
snapshots. The service keeps delivering saved batches. Once the source
recovers, scanning continues from the saved position within the retained range.

## Gateway and trust

Unless standalone mode is enabled, the API trusts these request headers:

| Header | Meaning |
|---|---|
| `X-Owner-Id` | Owner of the subscriptions. A request without it gets `401` |
| `X-Max-Webhook-Subscriptions` | Maximum number of subscriptions of this owner |
| `X-Max-Webhook-Addresses` | Maximum total number of addresses in all subscriptions of this owner |

The gateway must:

1. Authenticate the client. The OpenAPI document describes an `X-API-Key`
   header for this.
2. Remove the three headers from the client request and set its own values.
3. Limit the request rate. The service does not limit API requests.
4. Route `/api/webhooks/` to the API listener.

Anyone who can connect to the API listener directly can act as any owner, so
the listener must be reachable only by the gateway. The same holds for the
other listeners:

- The admin listener has no authentication. Never publish it.
- The metrics listener has no authentication.

The documentation paths can be published without authentication: `GET` and
`HEAD` of `/api/webhooks`, `/api/webhooks/`, `/api/webhooks/openapi.yaml`,
`/api/webhooks/swagger-ui.css` and `/api/webhooks/swagger-ui-bundle.js`.

For a single-tenant installation without a gateway, set
`WEBHOOKS_DEFAULT_OWNER` and both default quotas. The API then ignores the
headers and has no authentication of its own.

## Egress proxy

The service sends webhooks only through `WEBHOOKS_EGRESS_PROXY_URL` and does
not follow redirects. Smokescreen resolves the destination itself and refuses
private, loopback, link-local and its own addresses, which keeps subscription
URLs from reaching the internal network.

The playbook builds a pinned Smokescreen revision and runs it without any
allow-list exceptions. The unit allows `AF_NETLINK`: Smokescreen needs it to
find the addresses of the local interfaces.

The operating system does not stop the service user from connecting directly.
Add firewall rules if you need that guarantee.

## Deployment with Ansible

Two playbooks in the repository root deploy systemd services:
`deploy-smokescreen.yaml` and `deploy-webhooks.yaml`. They do not create
databases, roles or `pg_hba` rules; prepare those first as described in
[Databases](#databases).

### Inventory

[inventory.example.yml](../ansible/webhooks/inventory.example.yml) shows the
groups:

| Group | Hosts |
|---|---|
| `builder` | Exactly one Linux amd64 host that builds the binaries |
| `smokescreen` | The proxy host |
| `<stack_name>__webhooks` | Hosts that run `api` and `worker` |
| `<stack_name>__webhooks_migrations` | Exactly one host that runs migrations |

The SSH user needs `become`.

### Variables

[config.example.yml](../ansible/webhooks/config.example.yml) lists the
variables. The playbooks follow the `stack_name`, `deploy_path`,
`systemd_service_path` and `services.*` convention of the other root
playbooks. Derived names and port defaults are in
[defaults.yml](../ansible/webhooks/defaults.yml).

| Setting | Meaning |
|---|---|
| `services.webhooks.network` | `mainnet` or `testnet` |
| `services.webhooks.bind_ip`, `services.smokescreen.bind_ip` | Private IPv4 address of the host. The playbooks refuse a public address |
| `services.webhooks.service_postgres`, `source_postgres` | `hosts` (or one `host`), `port`, `database`, `user`, `sslmode`. The two must not be the same database |
| `services.webhooks.state_postgres` | Same fields as `source_postgres`. Configure only when `source_postgres` points to hot |
| `services.webhooks.egress_proxy_url` | `http://<host>:<port>` of Smokescreen |
| `services.webhooks.delivery_enabled` | Delivery gate. Default `false` |
| `services.webhooks.migration` | How migrations connect; see below |
| `services.webhooks.worker_max_subscriptions` | Default `1024` |
| `services.webhooks.live_http`, `backfill_http` | Defaults `32` and `8` |
| `services.webhooks.worker_service_pool_size` | Default `16` |
| `services.webhooks.api_port`, `admin_port`, `api_metrics_port`, `worker_health_port`, `worker_metrics_port` | Defaults `8080` to `8084` |
| `services.*.service_user`, `workdir`, `services.webhooks.config_path` | Service user, release directory and configuration directory |

The API, admin and metrics listeners bind to `bind_ip`. The worker health
listener binds to `127.0.0.1`.

PostgreSQL TLS: `sslmode` is `require`, `verify-ca` or `verify-full` (the
default). The verifying modes need the trusted PEM certificates in the
`certificate` field. `require` encrypts the connection without verifying the
server. Unencrypted connections are not accepted. Both DSNs get
`target_session_attrs=primary` and `connect_timeout=5`.

Migrations, `services.webhooks.migration.mode`:

- `peer`: the migration host is the primary of the service database. The
  binary runs as `os_user` and connects through the Unix socket in
  `socket_dir` as `user`. No password is needed.
- `dsn`: the migration host is any trusted host with access to the database.
  Supply the secret `webhooks_migration_dsn`. With `use_service_hosts: true`
  the hosts, database and TLS options come from `service_postgres`, and the
  DSN supplies only the password of `migration.user`.

### Secrets

Supply these as secret variables (Ansible Vault or the secret store of your
automation), never in the inventory or the repository:

| Variable | Value |
|---|---|
| `webhooks_service_password` | Password of the runtime role of the service database |
| `webhooks_source_password` | Password of the read-only source role |
| `webhooks_state_password` | Password of the read-only state role, required with `state_postgres` |
| `webhooks_encryption_key` | `openssl rand -base64 32`, generated once |
| `webhooks_migration_dsn` | Only for `migration.mode: dsn` |

On the host the secrets are root-only files passed to the processes with
systemd `LoadCredential`; the process environment holds only their paths.

Keep a protected copy of the encryption key together with the database
backups. Without the key the stored signing secrets cannot be decrypted. The
playbook refuses to replace an existing key: changing it is not a rotation.

### Run

Run from a Git checkout of the revision you want to deploy; the playbook
builds the current `HEAD`.

```sh
export ANSIBLE_CONFIG=ansible/webhooks/ansible.cfg
ansible-playbook -i inventory.yml -e @config.yml deploy-smokescreen.yaml
ansible-playbook -i inventory.yml -e @config.yml deploy-webhooks.yaml
```

`deploy-webhooks.yaml`:

1. Installs a pinned Go toolchain into its own directory on the builder and
   builds the binary from `ton-webhooks` and `ton-index-go`.
2. Installs the binary into `releases/<commit>`, writes the environment files,
   credentials and units `<stack_name>__webhooks_api` and
   `<stack_name>__webhooks_worker`.
3. Stops both services and applies the migrations.
4. Switches the `current` link, starts the services, then checks `/readyz` of
   both roles and both `/metrics` listeners.

If a migration fails, the playbook stops and the services stay down.

### After the first deployment

A successful `/readyz` proves the service database and migrations only.
While delivery is still disabled, check:

- creating a subscription with `"start_mc_seqno": "latest"` returns a block
  number, which shows that the API reads the source;
- that subscription is not visible to another owner;
- a `CONNECT` through Smokescreen to a public HTTPS host works, and one to an
  internal address is refused.

Then set `delivery_enabled: true`, deploy again and check:

- `ton_webhooks_maintenance_leader` is `1` on one worker,
  `ton_webhooks_source_probe_success` is `1` and
  `ton_webhooks_source_head_mc_seqno` grows;
- a test delivery (`POST .../test` on the paused subscription) reaches a
  receiver and its signature verifies.

### Update and rollback

An update is the same playbook run on a newer revision. Old binaries stay in
`releases/<commit>`.

To roll back, stop the worker and the API, point `current` to a release that
is compatible with the applied migrations, and start the services. The
migration ledger stores checksums, so an older binary refuses a database with
migrations it does not know. The database is never rolled back automatically.

After restoring the service database from a backup, start with
`delivery_enabled: false`. A backup can contain subscriptions that were
deleted later and old endpoint URLs. Enable delivery after reviewing them.

## Monitoring

`api` and `worker` serve Prometheus metrics at `GET /metrics` on
`WEBHOOKS_METRICS_LISTEN`. Every metric has `network` and `role` labels.
Owners, subscription IDs, addresses and URLs are never exported.

Scrape every API and worker process once and load the provided rules:

```yaml
rule_files:
  - /etc/prometheus/ton-indexer/ton-webhooks.rules.yml
scrape_configs:
  - job_name: ton_webhooks_mainnet
    scrape_interval: 15s
    static_configs:
      - targets: ["webhooks-api.example.net:8082", "webhooks-worker.example.net:8084"]
        labels:
          environment: mainnet
          service: ton-webhooks
```

The rules are in
[ton-webhooks.rules.yml](../monitoring/prometheus/ton-webhooks.rules.yml).
They aggregate by `environment` and `network`, so two service databases of the
same network need different `environment` values. The Ansible monitoring stack
of this repository installs the scrape job and the rules when
`prometheus_webhooks_targets` is set; see
[monitoring/prometheus/README.md](../monitoring/prometheus/README.md).

Alerts, all prefixed with `TonWebhooks`:

| Alert | Fires when | Look at |
|---|---|---|
| `TargetDown` | A scrape target is down for 2 minutes | Process, network, listener |
| `DeliveryDisabled` | Every worker has delivery disabled for 5 minutes | The delivery gate |
| `NoMaintenanceLeader` | A worker is enabled but none holds maintenance leadership for 2 minutes | Service database, worker loop |
| `StateSampleFailed` | The queue snapshot fails or is stale for 2 minutes | Service pool, SQL duration |
| `SourceUnavailable` | The source check fails or is stale for 2 minutes | History and state connections |
| `SourceBlocked` | Active subscriptions wait for source data for 5 minutes while the head is healthy | Missing payloads, blocked reasons |
| `SourceStalled` | The head does not move for 10 minutes | Indexer progress |
| `StateBehind` | State trails finalized history by more than 100 blocks for 5 minutes | State writer and PostgreSQL |
| `UnleasedBacklog` | A ready subscription has waited for a worker longer than 120 seconds, for 5 minutes | Worker capacity, locks |
| `DeliveryStalled` | A due batch has been overdue longer than 120 seconds, for 5 minutes | Worker, proxy, service database commits |
| `RetentionRisk` | A subscription is within 1000 blocks of the oldest available source block for 5 minutes | Catch-up speed, paused subscriptions |
| `OutboxStalled` | The oldest unacknowledged outbox event has been older than 5 minutes, for 5 minutes | The outbox consumer |
| `ScanAdmissionPaused` | New source reads are paused for 2 minutes | Stored batch volume, service database |
| `ProxyUnavailable` | Proxy failures are seen for 2 minutes | Smokescreen, network |
| `SlowCommit` | p99 commit time is above 250 ms for 5 minutes, with more than 20 commits | Synchronous replica, WAL |
| `EndpointErrors` | More than half of delivery attempts fail for 10 minutes, with more than 20 attempts | Delivery logs; can be one noisy receiver |

Queue metrics are exported only by the worker that holds maintenance
leadership. With delivery disabled no worker takes leadership, so those
metrics are absent, not zero.

Also monitor the disk of the service database and the memory of the worker
host. `MAX_PENDING_BYTES` does not measure free disk space.

## Operation

**Delivery gate.** With `WEBHOOKS_DELIVERY_ENABLED=false` the worker neither
reads the source nor sends requests. The API keeps working. Use it for the
first start and after a restore.

**Capacity.** One worker serves up to `WORKER_MAX_SUBSCRIPTIONS`
subscriptions and rotates the rest. Several workers of one network share
subscriptions through leases in the service database; a lease lasts 60
seconds and is renewed every 15, so the subscriptions of a crashed worker are
picked up within a minute. Maintenance (retention, cleanup, queue metrics)
runs in one worker at a time.

**Storage pressure.** When the stored undelivered batches of active
subscriptions exceed `MAX_PENDING_BYTES`, workers stop reading new ranges and
the API answers `503 storage_pressure` to requests that add subscriptions or
addresses. Deliveries, acknowledgements, pausing and removing addresses keep
working.

**Retention.** A subscription can only read blocks that the indexer still
keeps. When its next position leaves that range, it becomes `expired` and
cannot be resumed; the client creates a new one. A stored batch is still
delivered after its blocks are gone. `ton_webhooks_retention_headroom_blocks`
shows the smallest remaining distance.

**Cleanup.** Every minute the maintenance worker deletes delivery log rows
older than 7 days, expired idempotency records, and outbox events 7 days
after their acknowledgement or, if never acknowledged, 7 days after their
creation. Stored batches have no time limit.

**Shutdown.** On `SIGTERM` a worker starts nothing new, gives the current
HTTP attempt up to 15 seconds and its result up to 5 seconds, then releases
its leases. Allow at least 30 seconds before `SIGKILL`; the provided unit
allows 60. A killed worker can leave an attempt with an unknown result, which
is then delivered again.

## Client API and delivery

The API role serves Swagger UI at `/api/webhooks/` and the schema at
`/api/webhooks/openapi.yaml`. The schema covers every client method and the
webhook request itself.

A subscription is created paused with a `start_mc_seqno`: a masterchain block
number or `"latest"`. The client adds addresses and calls `resume`. `create`
and `rotate-secret` require an `Idempotency-Key` header; other commands accept
one.

### Request

`POST` to the subscription URL, JSON body, timeout 15 seconds.

| Header | Value |
|---|---|
| `webhook-id` | ID of the batch. The same for every retry |
| `webhook-timestamp` | Unix time of this attempt |
| `webhook-signature` | `v1,<base64 signature>` |
| `User-Agent` | `ton-webhooks/1` |

The signature follows
[Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md):
HMAC-SHA256 of `<webhook-id>.<webhook-timestamp>.<raw body>`. The key is the
subscription secret without the `whsec_` prefix, base64-decoded.

```python
import base64, hashlib, hmac

def verify(secret: str, headers: dict, body: bytes) -> bool:
    key = base64.b64decode(secret.removeprefix("whsec_"))
    signed = f'{headers["webhook-id"]}.{headers["webhook-timestamp"]}.'.encode() + body
    expected = base64.b64encode(hmac.new(key, signed, hashlib.sha256).digest()).decode()
    return hmac.compare_digest(headers["webhook-signature"], "v1," + expected)
```

Verify the raw bytes before parsing the JSON, and reject old timestamps.

### Responses and retries

| Response | Effect |
|---|---|
| `2xx` | The batch is acknowledged and the cursor advances |
| `410` | The subscription is paused with reason `endpoint_gone` |
| `413` | The subscription is paused with reason `payload_too_large` |
| Anything else, a timeout or a connection error | Retry |

Retries follow 5 seconds, 30 seconds, 2 minutes, then every 10 minutes, each
with ±20% jitter. `Retry-After` on `429`, `502`, `503` and `504` is honored up
to 10 minutes. A retry sends the same body and `webhook-id`; the timestamp and
signature are new.

A subscription is paused with reason `endpoint_failing` when an attempt fails,
the first failure of the series was at least 24 hours ago and there were at
least 20 failed attempts. A paused subscription keeps its batch and continues
from it after `resume`.

### Batches

A batch holds up to 500 events and about 1 MiB by default; a subscription can
lower both limits. An event is never split or truncated, so one large event
can exceed the byte limit. Events carry the full transaction models of the
indexer API v3; message bodies are raw BOCs and are not decoded.

Receivers should:

1. Store or process the batch durably before answering `2xx`.
2. Deduplicate by `events[].id`. Retries and re-created subscriptions can
   repeat events; `webhook-id` identifies exact retries only.
3. Process batches of one subscription in order if order matters. There is no
   order between subscriptions.

### Admin API

The admin listener serves:

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/admin/v1/owners/{owner}/suspend` | Stop deliveries of all current and future subscriptions of an owner |
| `POST` | `/admin/v1/owners/{owner}/unsuspend` | Lift the suspension |
| `DELETE` | `/admin/v1/owners/{owner}` | Cancel the subscriptions of an owner |
| `GET` | `/admin/v1/subscriptions` | Diagnostic list; filters `owner`, `status`, paging `limit`, `after` |
| `POST` | `/admin/v1/outbox/claim` | Take up to 64 management events for 60 seconds: `{"limit":64}` |
| `POST` | `/admin/v1/outbox/ack` | Acknowledge them: `{"events":[{"id":"…","claim_token":"…"}]}` |

The outbox records subscription creation and deletion, status changes
(including automatic pauses and expiry), source outages, owner suspension and
retention warnings. A consumer can use it to notify owners. A claimed event
that is not acknowledged is returned again after the claim expires. An event
that is never acknowledged is deleted 7 days after its creation, so the
consumer must run more often than that.

## Development

### Local stand

Docker with Compose v2 is required. From the repository root:

```sh
docker compose -f ton-webhooks/integration/compose.yml build --pull
docker compose -f ton-webhooks/integration/compose.yml up -d --no-build --wait
docker run --rm --name ton-webhooks-tests --network ton-webhooks-integration_default \
  -e WEBHOOKS_TEST_CONTAINER=1 -e WEBHOOKS_E2E_BIN=/usr/local/bin/ton-webhooks \
  -w /tests/ton-webhooks/integration \
  --entrypoint /usr/local/bin/webhooks-integration.test ton-webhooks-test-tools:local \
  -test.count=1 -test.v
docker compose -f ton-webhooks/integration/compose.yml down -v
```

The stand starts the service and source PostgreSQL databases, the
API, a worker, a test receiver and Smokescreen. It publishes ports on
localhost only: service PostgreSQL 18432, source PostgreSQL 18433,
API 18480, worker health 18481, receiver 18482, admin 18483,
metrics 18484 and 18485, Smokescreen 18475. All passwords and the key in the
Compose file are public fixtures, and the proxy exceptions for private
addresses exist only there.

### Tests

From `ton-webhooks`:

```sh
go vet ./...
go test -race ./...
go test -race -tags integration ./integration   # needs the stand
```

The comparison with the regular API v3 is a separate set that needs a built
`ton-marker`: `go test -race -tags integration,integration_v3 ./integration`.

The fixtures in `integration/testdata` are indexer rows captured read-only by
the scripts in `integration/capture`. Run `verify-fixtures.py` to check links
and content hashes. For a new diagnostic sample, install psycopg 3, configure
the usual libpq environment for standalone or hot, then run
`python3 integration/capture/capture.py --output <new-directory>`.
With hot, set `STATE_PG` to a separate state DSN. Use a password file for both
connections. The capture keeps the original fixture key format and includes
the current owners at capture time. Keep raw captures outside the repository.

The end-to-end runner builds the binaries and starts its own isolated stack
on free ports:

```sh
python3 ton-webhooks/e2e/run.py --runtime "$(mktemp -d)" --mode isolated
```

`--mode live` sends real testnet transactions and needs API keys and a funded
testnet wallet in `<runtime>/secrets.json`; the template is
[e2e/secrets.example.json](e2e/secrets.example.json).

The failover test promotes a PostgreSQL standby in a separate Compose project.
Stop the local stand first to release the published ports.

```sh
docker compose -p ton-webhooks-ha -f ton-webhooks/integration/compose.yml \
  -f ton-webhooks/integration/ha-compose.yml up -d --no-build --wait \
  service-db source-db source-ha-replica
```

Run the test inside that project's network with `WEBHOOKS_TEST_CONTAINER=1`,
`WEBHOOKS_TEST_HA=1` and `-test.run ^TestHAPostgres`. Recreate the project
before repeating the test to restore the original replication setup.

### Changing the API

Edit [api/openapi.yaml](api/openapi.yaml) first, then run `go generate ./api`
and update the handlers. `api/api.gen.go` is generated and committed; CI
fails if it is stale.

### Migrations

Migrations are numbered SQL files in `migrations/sql`. An applied file is
immutable: every change is a new file. Each file runs in one transaction.
