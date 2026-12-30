#include "postgres.h"

// pgton--1.0.sql binds hashbytea, which first appears in PostgreSQL 18.
#if PG_VERSION_NUM < 180000
#error "pgton requires PostgreSQL 18 or later"
#endif

#include "common/base64.h"
#include "common/hashfn.h"
#include "fmgr.h"
#include "lib/hyperloglog.h"
#include "libpq/pqformat.h"
#include "port/pg_bswap.h"
#include "utils/builtins.h"
#include "utils/array.h"
#include "catalog/pg_type_d.h"
#include "utils/fmgrprotos.h"
#include "utils/memutils.h"
#include "utils/sortsupport.h"
#include "varatt.h"

PG_MODULE_MAGIC_EXT(.name = "pgton", .version = "1.0");

#define HASH_SIZE 32
#define HASH_BASE64_SIZE 44
#define MAX_BITS 511
#define NBYTES(bits) (((bits) + 7) / 8)
#define NDIGITS(bits) (((bits) + 3) / 4)

static bytea *
alloc_bytes(int len) {
    bytea *result = palloc(VARHDRSZ + len);
    SET_VARSIZE(result, VARHDRSZ + len);
    return result;
}

static bool
decode_hex(const char *src, int digits, uint8 *dst) {
    // Store nibble + 1 so zero rejects every unlisted byte.
    static const uint8 values[256] = {
        ['0'] = 1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
        ['A'] = 11, 12, 13, 14, 15, 16,
        ['a'] = 11, 12, 13, 14, 15, 16
    };
    for (int i = 0; i < digits; i += 2) {
        int high = values[(uint8) src[i]] - 1;
        int low = i + 1 < digits ? values[(uint8) src[i + 1]] - 1 : 0;
        if ((high | low) < 0) return false;
        dst[i / 2] = (high << 4) | low;
    }
    return true;
}

static void
encode_hex(const uint8 *src, int digits, char *dst) {
    static const char hex[] = "0123456789ABCDEF";
    for (int i = 0; i < digits / 2; i++) {
        dst[2 * i] = hex[src[i] >> 4];
        dst[2 * i + 1] = hex[src[i] & 15];
    }
    if (digits & 1) dst[digits - 1] = hex[src[digits / 2] >> 4];
    dst[digits] = '\0';
}

// pg_b64_decode accepts interior padding and nonzero trailing bits.
static bool
valid_base64_padding(const char *src, int len) {
    static const char alphabet[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    const char *pad;
    const char *last;
    int count;

    if (len % 4 != 0) return false;
    pad = memchr(src, '=', len);
    if (!pad) return true;
    count = len - (pad - src);
    if (count > 2 || src[len - 1] != '=') return false;
    last = strchr(alphabet, pad[-1]);
    return last && ((last - alphabet) & (count == 1 ? 3 : 15)) == 0;
}

static char *
encode_base64(const uint8 *data, int len) {
    int capacity = pg_b64_enc_len(len);
    char *result;
    int written;

    if (!AllocSizeIsValid((Size) capacity + 1))
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("base64 result is too large")));
    result = palloc(capacity + 1);
    written = pg_b64_encode(data, len, result, capacity);
    if (written < 0) elog(ERROR, "base64 encoding failed");
    result[written] = '\0';
    return result;
}

PG_FUNCTION_INFO_V1(tonhash_in);
PG_FUNCTION_INFO_V1(tonhash_out);
PG_FUNCTION_INFO_V1(tonhash_send);
PG_FUNCTION_INFO_V1(tonhash_recv);
PG_FUNCTION_INFO_V1(tonhash_hash);
PG_FUNCTION_INFO_V1(tonhash_hash_extended);
PG_FUNCTION_INFO_V1(tonhash_smaller);
PG_FUNCTION_INFO_V1(tonhash_larger);
PG_FUNCTION_INFO_V1(tonhash_cmp);
PG_FUNCTION_INFO_V1(tonhash_sortsupport);

static bool
decode_hash(const char *src, int len, uint8 *dst) {
    char normalized[HASH_BASE64_SIZE];

    if (len == HASH_SIZE * 2) return decode_hex(src, len, dst);
    if (len != HASH_BASE64_SIZE && len != HASH_BASE64_SIZE - 1) return false;
    if (len == HASH_BASE64_SIZE && src[len - 1] != '=') return false;
    if (len < HASH_BASE64_SIZE || memchr(src, '-', len) || memchr(src, '_', len)) {
        bool url = false;
        bool standard = false;
        for (int i = 0; i < len; ++i) {
            char c = src[i];
            if (c == '-' || c == '_') {
                url = true;
                c = c == '-' ? '+' : '/';
            } else if (c == '+' || c == '/') {
                standard = true;
            }
            normalized[i] = c;
        }
        if (standard && url) return false;
        normalized[HASH_BASE64_SIZE - 1] = '=';
        src = normalized;
    }
    return valid_base64_padding(src, HASH_BASE64_SIZE) &&
           pg_b64_decode(src, HASH_BASE64_SIZE, dst, HASH_SIZE) == HASH_SIZE;
}

Datum tonhash_in(PG_FUNCTION_ARGS) {
    const char *src = PG_GETARG_CSTRING(0);
    uint8 *hash = palloc(HASH_SIZE);

    if (!decode_hash(src, strlen(src), hash)) {
        pfree(hash);
        ereturn(fcinfo->context, (Datum) 0, (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                errmsg("%s", *src ? "invalid hex or base64 for type tonhash" :
                       "empty input is not allowed for type tonhash")));
    }
    PG_RETURN_POINTER(hash);
}

Datum tonhash_out(PG_FUNCTION_ARGS) {
    PG_RETURN_CSTRING(encode_base64((const uint8 *) PG_GETARG_POINTER(0), HASH_SIZE));
}

Datum tonhash_recv(PG_FUNCTION_ARGS) {
    StringInfo buf = (StringInfo) PG_GETARG_POINTER(0);
    void *hash;

    if (buf->len - buf->cursor != HASH_SIZE)
        ereport(ERROR, (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION), errmsg("expected 32 bytes for tonhash")));
    hash = palloc(HASH_SIZE);
    memcpy(hash, pq_getmsgbytes(buf, HASH_SIZE), HASH_SIZE);
    PG_RETURN_POINTER(hash);
}

Datum tonhash_send(PG_FUNCTION_ARGS) {
    bytea *result = alloc_bytes(HASH_SIZE);
    memcpy(VARDATA(result), PG_GETARG_POINTER(0), HASH_SIZE);
    PG_RETURN_BYTEA_P(result);
}

static int
compare_hashes(Datum x, Datum y, SortSupport ssup) {
    return memcmp(DatumGetPointer(x), DatumGetPointer(y), HASH_SIZE);
}

typedef struct {
    hyperLogLogState prefixes;
    int64 count;
} HashSortState;

static Datum
hash_abbrev(Datum value, SortSupport ssup) {
    HashSortState *state = ssup->ssup_extra;
    Datum prefix;

    memcpy(&prefix, DatumGetPointer(value), sizeof(prefix));
    if (state) {
        addHyperLogLog(&state->prefixes, DatumGetUInt32(hash_any((const uint8 *) &prefix, sizeof(prefix))));
        state->count++;
    }
    return DatumBigEndianToNative(prefix);
}

static bool
hash_abbrev_abort(int memtupcount, SortSupport ssup) {
    HashSortState *state = ssup->ssup_extra;
    double distinct;

    if (!state || state->count < 10000 || memtupcount < 10000) return false;
    distinct = estimateHyperLogLog(&state->prefixes);
    // Follow PostgreSQL's UUID heuristic for low-cardinality prefixes.
    if (distinct > 100000) {
        ssup->ssup_extra = NULL;
        return false;
    }
    return distinct < state->count / 2000.0;
}

Datum tonhash_sortsupport(PG_FUNCTION_ARGS) {
    SortSupport ssup = (SortSupport) PG_GETARG_POINTER(0);

    ssup->comparator = compare_hashes;
    if (ssup->abbreviate) {
        MemoryContext old = MemoryContextSwitchTo(ssup->ssup_cxt);
        HashSortState *state = palloc0(sizeof(*state));

        initHyperLogLog(&state->prefixes, 10);
        ssup->ssup_extra = state;
        ssup->comparator = ssup_datum_unsigned_cmp;
        ssup->abbrev_converter = hash_abbrev;
        ssup->abbrev_abort = hash_abbrev_abort;
        ssup->abbrev_full_comparator = compare_hashes;
        MemoryContextSwitchTo(old);
    }
    PG_RETURN_VOID();
}

static inline int
compare_hash_args(FunctionCallInfo fcinfo) {
    return compare_hashes(PG_GETARG_DATUM(0), PG_GETARG_DATUM(1), NULL);
}

#define HASH_OPERATOR(name, op) \
    PG_FUNCTION_INFO_V1(tonhash_##name); \
    Datum tonhash_##name(PG_FUNCTION_ARGS) { PG_RETURN_BOOL(compare_hash_args(fcinfo) op 0); }

HASH_OPERATOR(lt, <)
HASH_OPERATOR(le, <=)
HASH_OPERATOR(eq, ==)
HASH_OPERATOR(ne, !=)
HASH_OPERATOR(gt, >)
HASH_OPERATOR(ge, >=)

Datum tonhash_cmp(PG_FUNCTION_ARGS) {
    PG_RETURN_INT32(compare_hash_args(fcinfo));
}

Datum tonhash_smaller(PG_FUNCTION_ARGS) {
    PG_RETURN_DATUM(PG_GETARG_DATUM(compare_hash_args(fcinfo) <= 0 ? 0 : 1));
}

Datum tonhash_larger(PG_FUNCTION_ARGS) {
    PG_RETURN_DATUM(PG_GETARG_DATUM(compare_hash_args(fcinfo) >= 0 ? 0 : 1));
}

Datum tonhash_hash(PG_FUNCTION_ARGS) {
    return hash_any((const uint8 *) PG_GETARG_POINTER(0), HASH_SIZE);
}

Datum tonhash_hash_extended(PG_FUNCTION_ARGS) {
    return hash_any_extended((const uint8 *) PG_GETARG_POINTER(0), HASH_SIZE, PG_GETARG_INT64(1));
}

// The tag and big-endian fields form a lexicographic key. Only the wire
// representation uses the legacy 32-bit discriminators.
typedef enum {
    ADDR_NONE, ADDR_EXT, ADDR_NEGATIVE, ADDR_MASTER, ADDR_BASE, ADDR_POSITIVE, ADDR_VAR
} AddrTag;

#define WIRE_NONE 0x80000000U
#define WIRE_VAR  0x80010000U
#define WIRE_EXT  0x80020000U
#define WIRE_PREFIX 0xffff0000U
#define SIGN_BIT 0x80000000U

typedef struct {
    AddrTag tag;
    int32 wc;
    int bits;
    const uint8 *data;
} Address;

PG_FUNCTION_INFO_V1(tonaddr_in);
PG_FUNCTION_INFO_V1(tonaddr_out);
PG_FUNCTION_INFO_V1(tonaddr_send);
PG_FUNCTION_INFO_V1(ton_action_type_keys);
PG_FUNCTION_INFO_V1(tonaddr_recv);
PG_FUNCTION_INFO_V1(tonaddr_smaller);
PG_FUNCTION_INFO_V1(tonaddr_larger);

static inline void
write_u32(uint8 *dst, uint32 value) {
    uint32 raw = pg_hton32(value);
    memcpy(dst, &raw, sizeof(raw));
}

static inline uint32
read_u32(const uint8 *src) {
    uint32 raw;
    memcpy(&raw, src, sizeof(raw));
    return pg_ntoh32(raw);
}

static AddrTag
standard_tag(int32 wc) {
    if (wc == 0) return ADDR_BASE;
    if (wc == -1) return ADDR_MASTER;
    return wc < 0 ? ADDR_NEGATIVE : ADDR_POSITIVE;
}

static bool
valid_bits(const Address *addr) {
    int tail = addr->bits % 8;
    return tail == 0 || (addr->data[addr->bits / 8] & (0xff >> tail)) == 0;
}

static bool
has_wc(AddrTag tag) {
    return tag == ADDR_NEGATIVE || tag == ADDR_POSITIVE || tag == ADDR_VAR;
}

static bool
has_length(AddrTag tag) {
    return tag == ADDR_VAR || tag == ADDR_EXT;
}

static bytea *
pack_address(const Address *addr) {
    int size = NBYTES(addr->bits);
    int header = 1 + (has_wc(addr->tag) ? 4 : 0) + (has_length(addr->tag) ? 2 : 0);
    bytea *result = alloc_bytes(header + size);
    uint8 *dst = (uint8 *) VARDATA(result);

    *dst++ = addr->tag;
    if (has_wc(addr->tag)) {
        write_u32(dst, (uint32) addr->wc ^ SIGN_BIT);
        dst += 4;
    }
    if (has_length(addr->tag)) {
        *dst++ = addr->bits >> 8;
        *dst++ = addr->bits & 255;
    }
    if (size) memcpy(dst, addr->data, size);
    return result;
}

static Address
unpack_address(const void *packed) {
    const uint8 *data = (const uint8 *) VARDATA_ANY(packed);
    Address addr = {.tag = *data++};

    if (has_wc(addr.tag)) {
        addr.wc = (int32) (read_u32(data) ^ SIGN_BIT);
        data += 4;
    } else if (addr.tag == ADDR_MASTER) {
        addr.wc = -1;
    }
    if (has_length(addr.tag)) {
        addr.bits = (data[0] << 8) | data[1];
        data += 2;
    } else if (addr.tag != ADDR_NONE) {
        addr.bits = 256;
    }
    addr.data = data;
    return addr;
}

static bool
read_decimal(const char **cursor, bool allow_negative, int32 *value) {
    const char *s = *cursor;
    bool negative = allow_negative && *s == '-';
    uint32 limit = (uint32) PG_INT32_MAX + negative;
    uint32 n = 0;

    if (negative) ++s;
    if (*s < '0' || *s > '9') return false;
    do {
        unsigned digit = *s++ - '0';
        if (n > (limit - digit) / 10) return false;
        n = n * 10 + digit;
    } while (*s >= '0' && *s <= '9');
    if (*s != ':') return false;
    *value = (int32) (negative ? 0U - n : n);
    *cursor = s + 1;
    return true;
}

static bool
parse_address(const char *src, Address *addr, uint8 *data) {
    int32 bits;

    if (strcmp(src, "addr_none") == 0) return true;
    if (strncmp(src, "ext$", 4) == 0) {
        src += 4;
        addr->tag = ADDR_EXT;
    } else if (strncmp(src, "var$", 4) == 0) {
        src += 4;
        if (!read_decimal(&src, true, &addr->wc)) return false;
        addr->tag = ADDR_VAR;
    } else {
        uint32 prefix;
        if (!read_decimal(&src, true, &addr->wc)) return false;
        prefix = (uint32) addr->wc & WIRE_PREFIX;
        if ((uint32) addr->wc == WIRE_NONE || prefix == WIRE_EXT || prefix == WIRE_VAR) return false;
        addr->tag = standard_tag(addr->wc);
    }
    if (has_length(addr->tag)) {
        if (!read_decimal(&src, false, &bits) || bits > MAX_BITS) return false;
        addr->bits = bits;
    } else {
        addr->bits = 256;
    }
    addr->data = data;
    return strlen(src) == NDIGITS(addr->bits) && decode_hex(src, NDIGITS(addr->bits), data) &&
           valid_bits(addr);
}

Datum tonaddr_in(PG_FUNCTION_ARGS) {
    const char *src = PG_GETARG_CSTRING(0);
    Address addr = {0};
    uint8 data[NBYTES(MAX_BITS)];

    if (!parse_address(src, &addr, data))
        ereturn(fcinfo->context, (Datum) 0, (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                errmsg("%s", *src ? "invalid raw address for type tonaddr" :
                       "empty input is not allowed for type tonaddr")));
    PG_RETURN_POINTER(pack_address(&addr));
}

Datum tonaddr_out(PG_FUNCTION_ARGS) {
    void *packed = PG_GETARG_VARLENA_PP(0);
    Address addr = unpack_address(packed);
    int digits = NDIGITS(addr.bits);
    char *result;
    char *p;

    if (addr.tag == ADDR_NONE) {
        PG_FREE_IF_COPY(packed, 0);
        PG_RETURN_CSTRING(pstrdup("addr_none"));
    }
    p = result = palloc(digits + 24);
    if (addr.tag == ADDR_BASE) {
        *p++ = '0';
        *p++ = ':';
    } else if (addr.tag == ADDR_MASTER) {
        memcpy(p, "-1:", 3);
        p += 3;
    } else {
        if (has_length(addr.tag)) {
            memcpy(p, addr.tag == ADDR_VAR ? "var$" : "ext$", 4);
            p += 4;
        }
        if (addr.tag != ADDR_EXT) {
            p += pg_ltoa(addr.wc, p);
            *p++ = ':';
        }
        if (has_length(addr.tag)) {
            p += pg_ltoa(addr.bits, p);
            *p++ = ':';
        }
    }
    encode_hex(addr.data, digits, p);
    PG_FREE_IF_COPY(packed, 0);
    PG_RETURN_CSTRING(result);
}

static bool
decode_wire(const uint8 *src, int len, Address *addr) {
    uint32 tag;

    if (len < 4 || len > 8 + NBYTES(MAX_BITS)) return false;
    tag = read_u32(src);
    src += 4;
    len -= 4;
    if (tag == WIRE_NONE) return len == 0;
    if ((tag & WIRE_PREFIX) == WIRE_VAR || (tag & WIRE_PREFIX) == WIRE_EXT) {
        addr->bits = tag & 0xffff;
        if (addr->bits > MAX_BITS) return false;
        if ((tag & WIRE_PREFIX) == WIRE_VAR) {
            if (len < 4) return false;
            addr->wc = (int32) read_u32(src);
            src += 4;
            len -= 4;
            addr->tag = ADDR_VAR;
        } else {
            addr->tag = ADDR_EXT;
        }
    } else {
        addr->wc = (int32) tag;
        addr->tag = standard_tag(addr->wc);
        addr->bits = 256;
    }
    addr->data = src;
    return len == NBYTES(addr->bits) && valid_bits(addr);
}

Datum tonaddr_recv(PG_FUNCTION_ARGS) {
    StringInfo buf = (StringInfo) PG_GETARG_POINTER(0);
    int len = buf->len - buf->cursor;
    const uint8 *src = (const uint8 *) pq_getmsgbytes(buf, len);
    Address addr = {0};

    if (!decode_wire(src, len, &addr))
        ereport(ERROR, (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                errmsg("invalid binary representation for type tonaddr")));
    PG_RETURN_POINTER(pack_address(&addr));
}

static bytea *
address_wire(const void *packed, int extra) {
    Address addr = unpack_address(packed);
    int header = addr.tag == ADDR_VAR ? 8 : 4;
    int size = NBYTES(addr.bits);
    bytea *result = alloc_bytes(header + size + extra);
    uint8 *dst = (uint8 *) VARDATA(result);

    switch (addr.tag) {
        case ADDR_NONE:
            write_u32(dst, WIRE_NONE);
            break;
        case ADDR_EXT:
            write_u32(dst, WIRE_EXT | addr.bits);
            break;
        case ADDR_VAR:
            write_u32(dst, WIRE_VAR | addr.bits);
            write_u32(dst + 4, (uint32) addr.wc);
            break;
        default:
            write_u32(dst, (uint32) addr.wc);
    }
    memcpy(dst + header, addr.data, size);
    return result;
}

Datum tonaddr_send(PG_FUNCTION_ARGS) {
    void *packed = PG_GETARG_VARLENA_PP(0);
    bytea *result = address_wire(packed, 0);
    PG_FREE_IF_COPY(packed, 0);
    PG_RETURN_BYTEA_P(result);
}

// Same layout as tonaddr_send(account) || boolsend(account = root) || textsend(kind).
Datum ton_action_type_keys(PG_FUNCTION_ARGS) {
    ArrayType *accounts = PG_GETARG_ARRAYTYPE_P(0);
    const void *root = PG_GETARG_VARLENA_PP(1);
    const text *kind = PG_GETARG_TEXT_PP(2);
    int len = VARSIZE_ANY_EXHDR(kind);
    int n = ArrayGetNItems(ARR_NDIM(accounts), ARR_DIMS(accounts));
    int lb = 1;
    Datum *keys = palloc_array(Datum, n);
    bool *nulls = ARR_HASNULL(accounts) ? palloc_array(bool, n) : NULL;
    ArrayIterator iter = array_create_iterator(accounts, 0, NULL);
    Datum value;
    bool isnull;
    int i = 0;

    while (array_iterate(iter, &value, &isnull)) {
        if (nulls) nulls[i] = isnull;
        if (isnull) {
            keys[i++] = (Datum) 0;
            continue;
        }
        const void *addr = DatumGetPointer(value);
        bytea *key = address_wire(addr, len + 1);
        char *role = (char *) key + VARSIZE(key) - len - 1;
        *role = VARSIZE_ANY_EXHDR(addr) == VARSIZE_ANY_EXHDR(root) &&
                memcmp(VARDATA_ANY(addr), VARDATA_ANY(root), VARSIZE_ANY_EXHDR(root)) == 0;
        memcpy(role + 1, VARDATA_ANY(kind), len);
        keys[i++] = PointerGetDatum(key);
    }
    array_free_iterator(iter);
    PG_RETURN_ARRAYTYPE_P(construct_md_array(keys, nulls, 1, &n, &lb, BYTEAOID,
                                             -1, false, TYPALIGN_INT));
}

Datum tonaddr_smaller(PG_FUNCTION_ARGS) {
    int cmp = DatumGetInt32(byteacmp(fcinfo));
    PG_RETURN_DATUM(PG_GETARG_DATUM(cmp <= 0 ? 0 : 1));
}

Datum tonaddr_larger(PG_FUNCTION_ARGS) {
    int cmp = DatumGetInt32(byteacmp(fcinfo));
    PG_RETURN_DATUM(PG_GETARG_DATUM(cmp >= 0 ? 0 : 1));
}

PG_FUNCTION_INFO_V1(tonbytes_in);
PG_FUNCTION_INFO_V1(tonbytes_out);

Datum tonbytes_in(PG_FUNCTION_ARGS) {
    const char *src = PG_GETARG_CSTRING(0);
    int len = strlen(src);
    int capacity = pg_b64_dec_len(len);
    bytea *result = palloc(VARHDRSZ + capacity);
    int written = valid_base64_padding(src, len)
        ? pg_b64_decode(src, len, (uint8 *) VARDATA(result), capacity) : -1;

    if (written < 0) {
        pfree(result);
        ereturn(fcinfo->context, (Datum) 0, (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                errmsg("invalid base64 for type tonbytes")));
    }
    SET_VARSIZE(result, VARHDRSZ + written);
    PG_RETURN_BYTEA_P(result);
}

Datum tonbytes_out(PG_FUNCTION_ARGS) {
    void *packed = PG_GETARG_VARLENA_PP(0);
    char *result = encode_base64((const uint8 *) VARDATA_ANY(packed), VARSIZE_ANY_EXHDR(packed));

    PG_FREE_IF_COPY(packed, 0);
    PG_RETURN_CSTRING(result);
}
