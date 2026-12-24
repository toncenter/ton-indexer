# PGTON extension

TON Indexer 1.4 requires pgton 1.0 in the public schema for standalone,
hot, cold and state. Install the same build on each server, including replicas.
Start with an empty database when moving from 0.1, 0.2 or an old schema using domains.
See the [contract tests](../../tests/pgton/README.md).

## Value contract

| Type | Text input | Canonical output | Logical ordering |
| --- | --- | --- | --- |
| `tonhash` | Exactly 32 bytes in 64 hex digits or standard / URL-safe Base64, padded or unpadded | 44 characters of standard padded Base64 | Unsigned byte order, including webhook tie-breakers at the same LT |
| `tonaddr` | Raw address in one of the four forms below | Decimal numbers, uppercase hex | None, external, standard, variable. Within each kind compare signed workchain if present, bit length if present, then bytes |
| `tonbytes` | Standard Base64, including the empty string | Standard padded Base64 | Unsigned byte order with the shorter prefix first |

SQL `NULL`, `addr_none` and zero-length bytes are different values. Omit leading
zeroes in canonical decimal output. Hex data has exactly `ceil(bits / 4)` digits.
Unused low bits are zero. Base64 padding belongs at the end and unused bits must
be zero. A workchain is a signed decimal int32 with an optional minus sign.
Bit counts contain digits only. HTTP also accepts friendly addresses, `null`,
and hexadecimal hashes prefixed with `0x`. These aliases are normalized before SQL.

## Storage in 1.0

PostgreSQL loads `pgton-1.0.so`. Leave the previous shared library in place
while any database still uses an older extension. There is no in-place update.
Build a new database and reindex for 1.0.

A stored `tonhash` is 32 bytes with byte alignment. A `tonaddr` uses MAIN
storage so PostgreSQL can pack its short varlena header into one byte.
The first payload byte gives the kind in sort order.

| Tag | Payload after tag |
| --- | --- |
| 0 | No data (`addr_none`) |
| 1 | External bit length and bits |
| 2 | Standard WC below -1, then 32 bytes |
| 3 | Standard WC -1, only the 32 address bytes |
| 4 | Standard WC 0, only the 32 address bytes |
| 5 | Positive standard WC, then 32 bytes |
| 6 | Variable WC, bit length and bits |

Lengths are unsigned big-endian 16-bit integers. Stored workchains are big-endian
32-bit integers with the sign bit flipped. Each logical address has one encoding.
PostgreSQL bytea comparison and hash functions can operate directly on the payload.
The two common standard forms occupy 34 bytes in a table.

`tonbytes` has the storage and TOAST policy of bytea (EXTENDED).
Explicit casts in either direction preserve the bytes without decoding Base64.
The text format stays Base64.

## Sorting and B-tree indexes

`tonhash` sorts by an unsigned machine-word prefix in network byte order.
Ties use the full 32 bytes. If the prefix has too few distinct values,
PostgreSQL can switch to the full comparator for the rest of the sort.
`tonaddr` and `tonbytes` use PostgreSQL's bytea sort support. Address tags,
workchains and bit lengths are already in comparison order.

All three B-tree classes use `btequalimage`. Equal hashes have identical
bytes, and equal addresses and bodies have identical payloads after detoasting.
This lets PostgreSQL store one key with several row references. Keep that
invariant if the encoding or comparison rules change. For a multi-column
index, all key columns must support deduplication and the entire key must
repeat. The indexer still orders shared message bodies by the full hash
before inserting in cold and standalone databases.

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
`account = ANY($1::tonaddr[])` and `hash = $1::tonhash`. Mixed operator families with
`text` and `varchar` are unsupported. Clients must preserve byte ordering
when merging results or resuming a cursor. HTTP formats remain unchanged.

The worker prepares binary COPY for `message_contents_hot`, `message_contents`,
`latest_account_states`, `account_codes` and `contract_methods`. The scanner
uses the same state encoder. Column order and binary widths must agree with
the corresponding schema. An account timestamp is a PostgreSQL bigint,
and its MC seqno is an integer. Message BOCs include CRC32C. The classifier
receives the Base64 encoding of those bytes.

Go clients call `rowdata.RegisterTONTypes` on each source connection. The
connection's type map supplies the scalar and array OIDs. Binary results scan
into canonical model strings, a `[32]byte` hash or a raw `[]byte` body.
The raw body scan requires binary results. Use `models.BytesType` for HTTP
and other callers that need Base64 in either protocol format.

## Build extension

The extension requires PostgreSQL 18 or later to build. TON Indexer 1.4 uses
PostgreSQL 19. Build against the server major version on the target host.
From the repository root with PostgreSQL 19 server headers and CMake installed, run

```bash
cmake -S ton-index-worker/pgton -B build-pgton-19 -DCMAKE_BUILD_TYPE=Release \
  -DPG_CONFIG=/usr/lib/postgresql/19/bin/pg_config
cmake --build build-pgton-19
sudo cmake --install build-pgton-19
```

The migrator creates the extension before creating tables. If the migration
role lacks permission, have the database administrator run
`CREATE EXTENSION pgton WITH SCHEMA public VERSION '1.0'` first.
