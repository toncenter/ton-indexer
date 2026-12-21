#!/usr/bin/env bash
# Load a trusted fixed snapshot into a disposable instance of the specified image.
set -euo pipefail
image=$1
sample=$2
results=$3
work=$(mktemp -d)
mkdir -m 0777 "$work/socket"
server=$(docker run --rm -d --network none --shm-size=256m -e POSTGRES_HOST_AUTH_METHOD=trust \
    --mount "type=bind,source=$work/socket,target=/socket" \
    "$image" postgres -c listen_addresses= -c unix_socket_directories=/var/run/postgresql,/socket \
    -c shared_buffers=256MB)
cleanup() {
    docker stop "$server" >/dev/null
    rmdir "$work/socket" "$work"
}
trap cleanup EXIT
for i in {1..60}; do
    if docker exec "$server" sh -c 'test "$(cat /proc/1/comm)" = postgres && pg_isready -q -h /socket -U postgres'; then
        env -i PATH="$PATH" HOME="$HOME" PGHOST="$work/socket" PGPORT=5432 PGUSER=postgres PGDATABASE=postgres \
            python3 "$(dirname "$0")/storage.py" "$sample" --replay "$results"
        exit 0
    fi
    sleep 1
done
exit 1
