# PGTON extension

The v1.4 release requires pgton on every PostgreSQL server, including replicas.
The current 0.1 implementation is the baseline for the changes below. The
[contract tests](../../tests/pgton/README.md) report its outstanding gaps.
Build a fresh database when changing an incompatible type representation.

## Value contract

| Type | Text input | Canonical output | Logical ordering |
| --- | --- | --- | --- |
| `tonhash` | Exactly 32 bytes in 64 hex digits or standard / URL-safe Base64, padded or unpadded | 44 characters of standard padded Base64 | Unsigned byte order, including webhook tie-breakers at the same LT |
| `tonaddr` | Raw address in one of the four forms below | Decimal numbers, uppercase hex | None, external, standard, variable. Within each kind compare signed workchain if present, bit length if present, then bytes |
| `tonbytes` | Standard Base64, including the empty string | Standard padded Base64 | Unsigned byte order with the shorter prefix first |

SQL `NULL`, `addr_none` and zero-length bytes are different values. Omit leading
zeroes in canonical decimal output. Hex data has exactly `ceil(bits / 4)` digits.
Unused low bits are zero. Base64 padding belongs at the end and unused bits must
be zero. The latter rules are targets for strict input validation in 1.0.

## Binary protocol

These bytes are externally visible in binary COPY, query parameters and results.
They exclude field sizes, COPY framing and internal PostgreSQL headers. Integers
use network byte order. Preserve this protocol if the on-disk layout changes.

| Value | Payload |
| --- | --- |
| `tonhash` | Exactly 32 raw bytes |
| `tonbytes` | Raw bytes, including zero bytes for an empty value |
| `addr_none` | Four bytes `80 00 00 00` |
| `ext$N:HEX` | `80 02`, unsigned 16-bit N, `ceil(N / 8)` bytes |
| `WC:HEX` | Signed 32-bit WC, 32 bytes |
| `var$WC:N:HEX` | `80 01`, unsigned 16-bit N, signed 32-bit WC, `ceil(N / 8)` bytes |

N is in 0..511. Standard addresses reserve WC `0x80000000` and prefixes
`0x8001` and `0x8002` for the tagged forms. Extended workchains such as
`-1001` are supported. The variable form has its own identity even at 256 bits.
The binary decoder rejects inconsistent sizes, invalid lengths and nonzero
unused bits. In particular, `ext$5:A8` has payload `80 02 00 05 A8`.

## SQL clients

Bind native parameters or cast the parameter to the column type, e.g.
`account = ANY($1::tonaddr[])` and `hash = $1::tonhash`. A driver that encodes
strings first can use `$1::text[]::tonhash[]`. Mixed operator families with
`text` and `varchar` are being retired. Clients must preserve byte ordering
when merging results or resuming a cursor. HTTP formats remain unchanged.

## Build extension

For the current 0.1 baseline, build against the installed PostgreSQL server.
* Install dependencies: `sudo apt update && sudo apt install postgresql-server-dev-all cmake`.
* Create build directory: `mkdir build && cd build`.
* Configure and build: `cmake -DPGTON=ON -DCMAKE_BUILD_TYPE=Release -GNinja .. && ninja pgton`.
* Install binaries: `cd build/ton-index-worker/pgton && sudo cmake --install .`.
* Run `ton-index-postgres-migrate --custom-types` on an empty database with the matching extension installed.
