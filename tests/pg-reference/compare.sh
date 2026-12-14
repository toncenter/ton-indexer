#!/usr/bin/env bash
set -euo pipefail
a=${1:?first run}
b=${2:?second run}
for file in revision submodules binaries accounts requests; do
  cmp "$a/$file" "$b/$file"
done
# Compare logical rows separately from physical storage statistics.
for run in "$a" "$b"; do
  grep -q '^issues|0$' "$run/checks"
  grep -q '^rows|transactions|[1-9]' "$run/checks"
  test -s "$run/db.dump"
  test "$(find "$run" -maxdepth 1 -name 'state*.jsonl' | wc -l)" -eq 2
done
diff -u <(grep -v '^bytes|' "$a/checks") <(grep -v '^bytes|' "$b/checks")
for path in "$a"/state*.jsonl "$a"/*.json; do
  cmp "$path" "$b/${path##*/}"
done
echo "Equal logical rows, snapshots and API examples"
