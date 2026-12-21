#!/usr/bin/env bash
# Run the extension and its clients on an isolated PostgreSQL instance.
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
server=
cleanup() {
    if [[ -n $server ]]; then
        docker stop "$server" >/dev/null
        docker rm -v "$server" >/dev/null
    fi
    rm -f "$work/socket/.s.PGSQL.5432" "$work/socket/.s.PGSQL.5432.lock"
    rmdir "$work/socket" "$work"
}
mkdir -m 0777 "$work/socket"  # The parent is private. PostgreSQL runs as a different UID.
trap cleanup EXIT

builder=$(docker build -q --target pgton-builder .)
docker run --rm --network none --entrypoint sh "$builder" -ec '
    cmake --install .
    chown -R postgres /app/build /app/pgton
    gosu postgres ctest -R "^pgton$" --no-tests=error --output-on-failure
'

image=$(docker build -q --target postgres-pgton .)
server=$(docker run -d --network none --shm-size=256m -e POSTGRES_HOST_AUTH_METHOD=trust \
    --mount "type=bind,source=$work/socket,target=/socket" \
    "$image" postgres -c listen_addresses= -c unix_socket_directories=/var/run/postgresql,/socket \
    -c shared_buffers=256MB -c max_wal_size=2GB)
for i in {1..60}; do
    [[ $(docker inspect -f '{{.State.Running}}' "$server") == true ]] || break
    if docker exec "$server" sh -c 'test "$(cat /proc/1/comm)" = postgres &&
        pg_isready -q -h /socket -U postgres'; then
        python3 tests/pgton/contract.py "$work/socket" "$image" "$@"
        if [[ ${PGTON_TEST_GO:-0} == 1 ]]; then
            (cd ton-index-go && PGTON_TEST_DSN="host=$work/socket port=5432 dbname=postgres user=postgres" \
                go test -count=1 ./index/rowdata)
        fi
        exit 0
    fi
    sleep 1
done
docker logs --tail 20 "$server" >&2
exit 1
