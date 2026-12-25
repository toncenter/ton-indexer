# TON Indexer

> [!NOTE]
> Version 1.4 uses PostgreSQL 19 with pgton 1.0. Start with empty databases and reindex from scratch. Only patch-level indexer upgrades are supported.

TON Indexer is a robust indexing system that extracts, transforms, and loads data from the TON blockchain into a PostgreSQL database. It enables efficient querying of blocks, transactions, messages, account states, NFTs, Jettons and Actions through a powerful API.

TON nodes store data in a RocksDB key-value store optimized for performance in specific use cases. However, RocksDB isn't well-suited for complex queries. TON Indexer bridges this gap by:
- Reading raw blockchain data from a local TON node's RocksDB.
- Parsing and transforming the data.
- Classifying transaction chains (traces) into Actions (such as DEX swaps, Multisig interactions and others).
- Persisting the data in a PostgreSQL database.

## Architecture Overview

TON Indexer stack consists of following services:
1. `postgres` - PostgreSQL server for primary storage for indexed blockchain data.
2. `index-api` - [Fiber](https://github.com/gofiber/fiber)-based server with convenient endpoints to access the database with REST API.
3. `index-worker` - TON Index worker to read and parse data from TON node database. Must run on the same machine as a functioning TON full node. With `--enable-classifier` it classifies completed traces in process and commits actions and account links in the same transaction as the block history. See [classifier operations](docs/runbooks/procedures/action-classifier.md) for explicit reclassification.
4. `run-migrations` -  Initializes the database schema and runs all required migrations.
5. `imgproxy` - Proxies images from Jetton and NFT metadata, optional service.
6. `emulate-task-emulator` - emulates trace for given external message and classifies it into Actions in process.
7. `emulate-api` - API for emulation services.

The API reads `address_metadata` from PostgreSQL. Continuous off-chain metadata
updates require a separate service. To copy existing metadata once, see the
[import procedure](docs/runbooks/procedures/shard-state-bootstrap.md#метаданные-адресов).

Webhook delivery of transactions and jetton transfers is a separate optional service deployed outside this stack: see [ton-webhooks](ton-webhooks/README.md).

> [!IMPORTANT]
> imgproxy fetches external images and can expose your IP address. Run it on a separate host and set `IMGPROXY_KEY` and `IMGPROXY_SALT`.

## Gramstat analytics

Gramstat is optional. Pass `--gramstat` to both `ton-index-postgres-migrate` and
`ton-index-postgres` to collect account deltas and deployments. You can also
[enable it after an archive import](docs/runbooks/procedures/full-history.md#gramstat).

See [Gramstat storage and metrics](https://github.com/1IxI1/gramstat/blob/main/docs/indexer/storage.md). For supply-chart/API work,
follow the [mainnet supply-chart contract](https://github.com/1IxI1/gramstat/blob/main/docs/metrics/supply.md): cumulative
burn correction before MC **103190382**, raw stored balance from that block onward,
and a burn-start marker at MC **30410593**.

## Getting started

### Prerequisites

- **Docker & Docker Compose v2** - [Installation guide](https://docs.docker.com/engine/install/)
- **Running TON Full Node** - Follow the [official TON documentation](https://docs.ton.org/participate/run-nodes/full-node)
- **Recommended hardware:** 
  * Database: 8 cores CPU, 64 GB RAM, 4 TB NVME SSD
  * Worker: 16 cores CPU, 128 GB RAM, 1 TB NVME SSD

### Setup Instructions

```bash
git clone --recursive --branch v1.4 https://github.com/toncenter/ton-indexer.git
cd ton-indexer

# Copy and configure the environment file
cp .env.example .env
nano .env   # Set TON_WORKER_FROM and other variables as needed

# Create a password for this new database
mkdir -p private
(umask 077 && openssl rand -hex 24 > private/postgres_password)

docker compose build
docker compose up -d --no-build --pull never
```

This starts one standalone PostgreSQL database, a one-shot migrator, one worker
and the API. A fresh start at `TON_WORKER_FROM` only populates state for accounts
touched since that block. For a full snapshot, archive import, optional profiles
or separate history and state databases see the [deployment guide](docs/deployment.md).

Once the stack is running, the REST API and interactive Swagger are available at `localhost:8081/`.

> **Production Tip:** PostgreSQL, the API, and other indexer services
> may run on separate machines. The index worker itself must run on the same
> machine as the TON full node because it reads the node database locally.

# FAQ

## How to point TON Index worker to existing PostgreSQL instance

Create an empty PostgreSQL 19 database with [pgton 1.0](ton-index-worker/pgton/README.md) installed on each server, including replicas. Set
the PostgreSQL host, port, database, user and password file in `.env`. With
the images built, run the migration once before starting the two services.

```bash
docker compose run --rm --no-deps run-migrations
docker compose up -d --no-deps --no-build --pull never index-worker index-api
```

## How to run TON Index worker independently

When using a remote PostgreSQL instance, you can run the index worker independently without service dependencies:

```bash
docker compose up -d --no-deps index-worker
```

This is useful when you want to:
- Run index worker with a remote PostgreSQL database
- Deploy index worker separately from other services
- Avoid unnecessary service dependencies in your deployment

## How to update Indexer

1. Ensure your current version only differs from the latest by patch version. Major/minor upgrades are not supported and require clean DB.

2. Update the source and build the images:

    ```bash
    git pull
    git submodule update --init --recursive
    docker compose build
    ```

3. Run the new version with `docker compose up -d --no-build --pull never`

4. Check logs:

   - `run-migrations` — to confirm schema migrations succeeded.
   - `index-worker` — to ensure indexing resumed without issues.

# License

TON Indexer is licensed under the **MIT License**.
