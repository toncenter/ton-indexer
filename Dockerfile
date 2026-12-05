# BUILD Stages
## build core functionality
FROM ubuntu:24.04 AS core-builder
RUN DEBIAN_FRONTEND=noninteractive TZ=Etc/UTC apt-get update -y && apt-get -y install tzdata && rm -rf /var/lib/{apt,dpkg,cache,log}/
RUN apt-get update -y \
    && apt-get install -y build-essential cmake clang-20 openssl libssl-dev zlib1g-dev \
                   gperf wget git curl ccache libcurl4-openssl-dev libmicrohttpd-dev liblz4-dev \
                   pkg-config libsecp256k1-dev libsodium-dev libhiredis-dev python3-dev libpq-dev \
                   automake libjemalloc-dev lsb-release software-properties-common gnupg \
                   autoconf libtool \
    && rm -rf /var/lib/{apt,dpkg,cache,log}/
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl gnupg lsb-release \
 && install -d /usr/share/postgresql-common/pgdg \
 && curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc \
      -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc \
 && . /etc/os-release \
 && echo "Types: deb" > /etc/apt/sources.list.d/pgdg.sources \
 && echo "URIs: https://apt.postgresql.org/pub/repos/apt" >> /etc/apt/sources.list.d/pgdg.sources \
 && echo "Suites: ${VERSION_CODENAME}-pgdg" >> /etc/apt/sources.list.d/pgdg.sources \
 && echo "Components: main" >> /etc/apt/sources.list.d/pgdg.sources \
 && echo "Signed-By: /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc" >> /etc/apt/sources.list.d/pgdg.sources \
 && apt-get update \
 && apt-get install -y --no-install-recommends \
      postgresql-18 \
      postgresql-server-dev-18 \
      postgresql-client-18 \
 && rm -rf /var/lib/apt/lists/*

COPY ton-index-worker/ /app/
# The mch engine generates its IR at build time from the indexer Python package.
COPY indexer/indexer/ /indexer/indexer/

WORKDIR /app/build
ENV CC=clang-20
ENV CXX=clang++-20
RUN touch /app/suppression_mappings.txt && cmake -DPGTON=1 -DCMAKE_BUILD_TYPE=Release -DPORTABLE=1 -DMCH_INDEXER_ROOT=/indexer .. && make -j$(nproc) ton-index-postgres ton-index-postgres-migrate ton-index-clickhouse ton-smc-scanner ton-dex-snapshots-backfill \
     ton-integrity-checker ton-trace-emulator ton-finalized-streamer ton-trace-task-emulator ton-marker-cli ton-marker-core ton-marker pgton


## Pure Go webhooks; native v3 parity tests run separately with integration_v3.
FROM golang:1.26.3 AS webhooks-builder
COPY ton-index-go/ /go/ton-index-go/
COPY ton-webhooks/ /go/ton-webhooks/
WORKDIR /go/ton-webhooks
RUN CGO_ENABLED=0 go build -trimpath -o /out/ton-webhooks . \
    && CGO_ENABLED=0 go build -trimpath -o /out/test-endpoint ./cmd/test-endpoint

FROM webhooks-builder AS webhooks-test-builder
RUN go test -race -tags integration -c -o /out/webhooks-integration.test ./integration
WORKDIR /go/ton-index-go
RUN go test -race ./index/strict ./index/rowdata ./index/parse ./index/models

## build index api service ton-index-go
FROM golang:trixie AS index-api-builder

RUN apt-get update -y \
    && apt install -y dnsutils libpq-dev libsecp256k1-dev libsodium-dev libhiredis-dev \
    && rm -rf /var/lib/{apt,dpkg,cache,log}/

RUN go install github.com/swaggo/swag/cmd/swag@latest

ADD ton-index-go/index/ /go/app/index/
ADD ton-index-go/main.go /go/app/main.go
ADD ton-index-go/go.mod /go/app/go.mod
ADD ton-index-go/go.sum /go/app/go.sum
COPY --from=core-builder /app/build/ton-marker/libton-marker* /usr/lib/
COPY --from=core-builder /app/ton-marker/src/wrapper.h /usr/local/include/wrapper.h
RUN cd /go/app && swag init && go build -o ton-index-go ./main.go


## build emulate api service ton-emulate-go
FROM golang:trixie AS emulate-api-builder

RUN apt-get update -y \
    && apt install -y dnsutils libpq-dev libsecp256k1-dev libsodium-dev libhiredis-dev \
    && rm -rf /var/lib/{apt,dpkg,cache,log}/

RUN go install github.com/swaggo/swag/cmd/swag@latest

ADD ton-index-go/ /go/ton-index-go/
ADD ton-emulate-go/models/ /go/app/models/
ADD ton-emulate-go/main.go /go/app/main.go
ADD ton-emulate-go/go.mod /go/app/go.mod
ADD ton-emulate-go/go.sum /go/app/go.sum
COPY --from=core-builder /app/build/ton-marker/libton-marker* /usr/lib/
COPY --from=core-builder /app/ton-marker/src/wrapper.h /usr/local/include/wrapper.h
RUN cd /go/app && swag init && go build -o ton-emulate-go ./main.go

## build metadata cache service ton-metadata-cache
FROM golang:trixie AS metadata-cache-builder

RUN apt-get update -y \
    && apt install -y dnsutils libpq-dev libsecp256k1-dev libsodium-dev libhiredis-dev \
    && rm -rf /var/lib/{apt,dpkg,cache,log}/

RUN go install github.com/swaggo/swag/cmd/swag@latest

ADD ton-index-go/ /go/ton-index-go/
ADD ton-metadata-cache/cache/ /go/app/cache/
ADD ton-metadata-cache/repl/ /go/app/repl/
ADD ton-metadata-cache/models/ /go/app/models/
ADD ton-metadata-cache/loader/ /go/app/loader/
ADD ton-metadata-cache/main.go /go/app/main.go
ADD ton-metadata-cache/db.go /go/app/db.go
ADD ton-metadata-cache/handler.go /go/app/handler.go
ADD ton-metadata-cache/go.mod /go/app/go.mod
ADD ton-metadata-cache/go.sum /go/app/go.sum
COPY --from=core-builder /app/build/ton-marker/libton-marker* /usr/lib/
COPY --from=core-builder /app/ton-marker/src/wrapper.h /usr/local/include/wrapper.h
RUN cd /go/app && go build -o ton-metadata-cache .


## build metadata fetcher service ton-metadata-fetcher
FROM golang:trixie AS metadata-fetcher-builder

ADD ton-metadata-fetcher/images.go /go/app/images.go
ADD ton-metadata-fetcher/ipfs.go /go/app/ipfs.go
ADD ton-metadata-fetcher/main.go /go/app/main.go
ADD ton-metadata-fetcher/overrides.go /go/app/overrides.go
ADD ton-metadata-fetcher/go.mod /go/app/go.mod
ADD ton-metadata-fetcher/go.sum /go/app/go.sum

WORKDIR /go/app
RUN go build -o ton-metadata-fetcher ./*.go


# IMAGE stages
## index worker service image
FROM ubuntu:24.04 AS index-worker
RUN DEBIAN_FRONTEND=noninteractive TZ=Etc/UTC apt-get update -y && apt-get -y install tzdata && rm -rf /var/lib/{apt,dpkg,cache,log}/
RUN apt-get update -y \
    && apt install -y dnsutils libpq5 libsecp256k1-1 libsodium23 libhiredis1.1.0 libcurl4 \
    && rm -rf /var/lib/{apt,dpkg,cache,log}/

COPY ton-index-worker/scripts/entrypoint.sh /app/entrypoint.sh
COPY --from=core-builder /app/build/ton-index-postgres/ton-index-postgres /usr/bin/ton-index-postgres
COPY --from=core-builder /app/build/ton-index-postgres/ton-index-postgres-migrate /usr/bin/ton-index-postgres-migrate
COPY --from=core-builder /app/build/ton-index-clickhouse/ton-index-clickhouse /usr/bin/ton-index-clickhouse
COPY --from=core-builder /app/build/ton-smc-scanner/ton-smc-scanner /usr/bin/ton-smc-scanner
COPY --from=core-builder /app/build/ton-dex-snapshots/ton-dex-snapshots-backfill /usr/bin/ton-dex-snapshots-backfill
COPY --from=core-builder /app/build/ton-integrity-checker/ton-integrity-checker /usr/bin/ton-integrity-checker
COPY --from=core-builder /app/build/ton-trace-emulator/ton-trace-emulator /usr/bin/ton-trace-emulator
COPY --from=core-builder /app/build/ton-trace-emulator/ton-finalized-streamer /usr/bin/ton-finalized-streamer
COPY --from=core-builder /app/build/ton-trace-task-emulator/ton-trace-task-emulator /usr/bin/ton-trace-task-emulator
COPY --from=core-builder /app/build/ton-marker/libton-marker* /usr/lib/
COPY --from=core-builder /app/build/ton-marker/ton-marker-cli /usr/bin/ton-marker-cli

ENTRYPOINT [ "/app/entrypoint.sh" ]


## index api service image
FROM ubuntu:24.04 AS index-api
RUN apt-get update \
    && apt install --yes dnsutils libpq5 libsecp256k1-1 libsodium23 libhiredis1.1.0 libcurl4 \
    && rm -rf /var/lib/{apt,dpkg,cache,log}/

COPY --from=core-builder /app/build/ton-marker/libton-marker* /usr/lib/
COPY --from=index-api-builder /go/app/ton-index-go /usr/local/bin/ton-index-go
COPY ton-index-go/entrypoint.sh /app/entrypoint.sh

ENTRYPOINT [ "/app/entrypoint.sh" ]


## emulate api service image
FROM ubuntu:24.04 AS emulate-api
RUN apt-get update \
    && apt install --yes curl dnsutils libpq5 libsecp256k1-1 libsodium23 libhiredis1.1.0 \
    && rm -rf /var/lib/{apt,dpkg,cache,log}/

COPY --from=core-builder /app/build/ton-marker/libton-marker* /usr/lib/
COPY --from=emulate-api-builder /go/app/ton-emulate-go /usr/local/bin/ton-emulate-go
COPY ton-emulate-go/entrypoint.sh /app/entrypoint.sh

ENTRYPOINT [ "/app/entrypoint.sh" ]

## metadata cache service image
FROM ubuntu:24.04 AS metadata-cache
RUN apt-get update \
    && apt install --yes curl dnsutils libpq5 libsecp256k1-1 libsodium23 libhiredis1.1.0 \
    && rm -rf /var/lib/{apt,dpkg,cache,log}/

COPY --from=core-builder /app/build/ton-marker/libton-marker* /usr/lib/
COPY --from=metadata-cache-builder /go/app/ton-metadata-cache /usr/local/bin/ton-metadata-cache
COPY ton-metadata-cache/entrypoint.sh /app/entrypoint.sh

ENTRYPOINT [ "/app/entrypoint.sh" ]


## metadata fetcher service image
FROM ubuntu:24.04 AS metadata-fetcher
RUN apt-get update && apt install --yes curl && rm -rf /var/lib/apt/lists/*

COPY --from=metadata-fetcher-builder /go/app/ton-metadata-fetcher /usr/local/bin/ton-metadata-fetcher
COPY ton-metadata-fetcher/entrypoint.sh /app/entrypoint.sh
COPY ton-metadata-fetcher/metadata_overrides.json /app/metadata_overrides.json

ENTRYPOINT [ "/app/entrypoint.sh" ]


## classifier service image
FROM python:3.12-trixie AS classifier
ADD indexer/requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements.txt
COPY indexer/ /app/
COPY indexer/files/* /app

WORKDIR /app
ENV C_FORCE_ROOT=1
ENTRYPOINT [ "/app/entrypoint.sh" ]


## pgton extension builder
FROM postgres:18-bookworm AS pgton-builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
         build-essential \
         cmake \
         postgresql-server-dev-18 \
    && rm -rf /var/lib/apt/lists/*
COPY ton-index-worker/cmake /app/cmake
COPY ton-index-worker/pgton /app/pgton
WORKDIR /app/build
RUN cmake -DCMAKE_BUILD_TYPE=Release ../pgton \
    && cmake --build . --target pgton


## webhook runtime; no native TON libraries
FROM ubuntu:24.04 AS webhooks
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home webhooks
COPY --from=webhooks-builder /out/ton-webhooks /usr/local/bin/
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/ton-webhooks"]

FROM webhooks AS webhooks-test-tools
COPY --from=webhooks-builder /out/test-endpoint /usr/local/bin/
COPY --from=webhooks-test-builder /out/webhooks-integration.test /usr/local/bin/
COPY ton-webhooks/integration/source.sql /tests/ton-webhooks/integration/source.sql
COPY ton-webhooks/integration/testdata /tests/ton-webhooks/integration/testdata
ENTRYPOINT ["/usr/local/bin/test-endpoint"]

## postgresql service image base
FROM postgres:18-bookworm AS postgres-pgton
COPY --from=pgton-builder /app/build/pgton.so /usr/lib/postgresql/18/lib/
COPY --from=pgton-builder /app/build/pgton.control /usr/share/postgresql/18/extension/
COPY ton-index-worker/pgton/pgton--0.1.sql /usr/share/postgresql/18/extension/
RUN chmod 0755 /usr/lib/postgresql/18/lib/pgton.so \
    && chmod 0644 /usr/share/postgresql/18/extension/pgton.control \
                   /usr/share/postgresql/18/extension/pgton--0.1.sql


## patroni postgresql service image
FROM postgres-pgton AS patroni-postgres
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
         python3 \
         python3-venv \
         ca-certificates \
         curl \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv /opt/patroni \
    && /opt/patroni/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/patroni/bin/pip install --no-cache-dir "patroni[etcd3]" psycopg2-binary \
    && ln -s /opt/patroni/bin/patroni /usr/local/bin/patroni \
    && ln -s /opt/patroni/bin/patronictl /usr/local/bin/patronictl


## postgresql service image
FROM postgres-pgton AS postgres
