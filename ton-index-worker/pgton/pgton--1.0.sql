CREATE TYPE tonhash;

CREATE FUNCTION tonhash_in(cstring)
   RETURNS tonhash
   AS 'MODULE_PATHNAME', 'tonhash_in'
   LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

CREATE FUNCTION tonhash_out(tonhash)
   RETURNS cstring
   AS 'MODULE_PATHNAME', 'tonhash_out'
   LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

CREATE FUNCTION tonhash_recv(internal)
   RETURNS tonhash
   AS 'MODULE_PATHNAME', 'tonhash_recv'
   LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

CREATE FUNCTION tonhash_send(tonhash)
   RETURNS bytea
   AS 'MODULE_PATHNAME', 'tonhash_send'
   LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;


CREATE TYPE tonhash (
   input = tonhash_in,
   output = tonhash_out,
   send = tonhash_send,
   receive = tonhash_recv,
   internallength = 32,
   alignment = char
);

CREATE FUNCTION tonhash_lt(tonhash, tonhash) RETURNS bool
   AS 'MODULE_PATHNAME', 'tonhash_lt' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonhash_le(tonhash, tonhash) RETURNS bool
   AS 'MODULE_PATHNAME', 'tonhash_le' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonhash_eq(tonhash, tonhash) RETURNS bool
   AS 'MODULE_PATHNAME', 'tonhash_eq' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonhash_ne(tonhash, tonhash) RETURNS bool
   AS 'MODULE_PATHNAME', 'tonhash_ne' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonhash_gt(tonhash, tonhash) RETURNS bool
   AS 'MODULE_PATHNAME', 'tonhash_gt' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonhash_ge(tonhash, tonhash) RETURNS bool
   AS 'MODULE_PATHNAME', 'tonhash_ge' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonhash_cmp(tonhash, tonhash) RETURNS int4
   AS 'MODULE_PATHNAME', 'tonhash_cmp' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonhash_sortsupport(internal) RETURNS void
   AS 'MODULE_PATHNAME', 'tonhash_sortsupport' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonhash_hash(tonhash) RETURNS int4
   AS 'MODULE_PATHNAME', 'tonhash_hash' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonhash_hash_extended(tonhash, int8) RETURNS int8
   AS 'MODULE_PATHNAME', 'tonhash_hash_extended' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

CREATE OPERATOR < (
   leftarg = tonhash, rightarg = tonhash, procedure = tonhash_lt,
   commutator = > , negator = >= ,
   restrict = scalarltsel, join = scalarltjoinsel
);
CREATE OPERATOR <= (
   leftarg = tonhash, rightarg = tonhash, procedure = tonhash_le,
   commutator = >= , negator = > ,
   restrict = scalarlesel, join = scalarlejoinsel
);
CREATE OPERATOR = (
   leftarg = tonhash, rightarg = tonhash, procedure = tonhash_eq,
   commutator = = , negator = <> ,
   hashes, merges,
   restrict = eqsel, join = eqjoinsel
);
CREATE OPERATOR <> (
   leftarg = tonhash, rightarg = tonhash, procedure = tonhash_ne,
   commutator = <> , negator = = ,
   restrict = neqsel, join = neqjoinsel
);
CREATE OPERATOR >= (
   leftarg = tonhash, rightarg = tonhash, procedure = tonhash_ge,
   commutator = <= , negator = < ,
   restrict = scalargesel, join = scalargejoinsel
);
CREATE OPERATOR > (
   leftarg = tonhash, rightarg = tonhash, procedure = tonhash_gt,
   commutator = < , negator = <= ,
   restrict = scalargtsel, join = scalargtjoinsel
);

CREATE OPERATOR CLASS tonhash_ops
    DEFAULT FOR TYPE tonhash USING btree AS
        OPERATOR        1       < ,
        OPERATOR        2       <= ,
        OPERATOR        3       = ,
        OPERATOR        4       >= ,
        OPERATOR        5       > ,
        FUNCTION        1       tonhash_cmp(tonhash, tonhash),
        FUNCTION        2       tonhash_sortsupport(internal),
        FUNCTION        4       pg_catalog.btequalimage(oid);

CREATE OPERATOR CLASS tonhash_hash_ops
    DEFAULT FOR TYPE tonhash USING hash AS
        OPERATOR        1       = ,
        FUNCTION        1       tonhash_hash(tonhash),
        FUNCTION        2       tonhash_hash_extended(tonhash, int8);

-- TonAddr type
CREATE TYPE tonaddr;

CREATE FUNCTION tonaddr_in(cstring)
   RETURNS tonaddr
   AS 'MODULE_PATHNAME', 'tonaddr_in'
   LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

CREATE FUNCTION tonaddr_out(tonaddr)
   RETURNS cstring
   AS 'MODULE_PATHNAME', 'tonaddr_out'
   LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

CREATE FUNCTION tonaddr_recv(internal)
   RETURNS tonaddr
   AS 'MODULE_PATHNAME', 'tonaddr_recv'
   LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

CREATE FUNCTION tonaddr_send(tonaddr)
   RETURNS bytea
   AS 'MODULE_PATHNAME', 'tonaddr_send'
   LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;


CREATE TYPE tonaddr (
   input = tonaddr_in,
   output = tonaddr_out,
   send = tonaddr_send,
   receive = tonaddr_recv,
   internallength = variable,
   storage = main,
   alignment = int4
);

-- Address storage is canonical and ordered bytewise, including signed workchains.
CREATE FUNCTION tonaddr_lt(tonaddr, tonaddr) RETURNS bool
   AS 'bytealt' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonaddr_le(tonaddr, tonaddr) RETURNS bool
   AS 'byteale' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonaddr_eq(tonaddr, tonaddr) RETURNS bool
   AS 'byteaeq' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonaddr_ne(tonaddr, tonaddr) RETURNS bool
   AS 'byteane' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonaddr_gt(tonaddr, tonaddr) RETURNS bool
   AS 'byteagt' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonaddr_ge(tonaddr, tonaddr) RETURNS bool
   AS 'byteage' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonaddr_cmp(tonaddr, tonaddr) RETURNS int4
   AS 'byteacmp' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonaddr_hash(tonaddr) RETURNS int4
   AS 'hashbytea' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonaddr_hash_extended(tonaddr, int8) RETURNS int8
   AS 'hashbyteaextended' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;

CREATE OPERATOR < (
   leftarg = tonaddr, rightarg = tonaddr, procedure = tonaddr_lt,
   commutator = > , negator = >= ,
   restrict = scalarltsel, join = scalarltjoinsel
);
CREATE OPERATOR <= (
   leftarg = tonaddr, rightarg = tonaddr, procedure = tonaddr_le,
   commutator = >= , negator = > ,
   restrict = scalarlesel, join = scalarlejoinsel
);
CREATE OPERATOR = (
   leftarg = tonaddr, rightarg = tonaddr, procedure = tonaddr_eq,
   commutator = = , negator = <> ,
   hashes, merges,
   restrict = eqsel, join = eqjoinsel
);
CREATE OPERATOR <> (
   leftarg = tonaddr, rightarg = tonaddr, procedure = tonaddr_ne,
   commutator = <> , negator = = ,
   restrict = neqsel, join = neqjoinsel
);
CREATE OPERATOR >= (
   leftarg = tonaddr, rightarg = tonaddr, procedure = tonaddr_ge,
   commutator = <= , negator = < ,
   restrict = scalargesel, join = scalargejoinsel
);
CREATE OPERATOR > (
   leftarg = tonaddr, rightarg = tonaddr, procedure = tonaddr_gt,
   commutator = < , negator = <= ,
   restrict = scalargtsel, join = scalargtjoinsel
);

CREATE OPERATOR CLASS tonaddr_ops
    DEFAULT FOR TYPE tonaddr USING btree AS
        OPERATOR        1       < ,
        OPERATOR        2       <= ,
        OPERATOR        3       = ,
        OPERATOR        4       >= ,
        OPERATOR        5       > ,
        FUNCTION        1       tonaddr_cmp(tonaddr, tonaddr),
        FUNCTION        2       pg_catalog.bytea_sortsupport(internal),
        FUNCTION        4       pg_catalog.btequalimage(oid);

CREATE OPERATOR CLASS tonaddr_hash_ops
    DEFAULT FOR TYPE tonaddr USING hash AS
        OPERATOR        1       = ,
        FUNCTION        1       tonaddr_hash(tonaddr),
        FUNCTION        2       tonaddr_hash_extended(tonaddr, int8);

-- TonBytes type
CREATE TYPE tonbytes;

CREATE FUNCTION tonbytes_in(cstring)
   RETURNS tonbytes
   AS 'MODULE_PATHNAME', 'tonbytes_in'
   LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

CREATE FUNCTION tonbytes_out(tonbytes)
   RETURNS cstring
   AS 'MODULE_PATHNAME', 'tonbytes_out'
   LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

CREATE FUNCTION tonbytes_recv(internal)
   RETURNS tonbytes
   AS 'bytearecv' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;

CREATE FUNCTION tonbytes_send(tonbytes)
   RETURNS bytea
   AS 'byteasend' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;


CREATE TYPE tonbytes (
   input = tonbytes_in,
   output = tonbytes_out,
   send = tonbytes_send,
   receive = tonbytes_recv,
   internallength = variable,
   storage = extended,
   alignment = int4
);

CREATE CAST (tonbytes AS bytea) WITHOUT FUNCTION;
CREATE CAST (bytea AS tonbytes) WITHOUT FUNCTION;

CREATE FUNCTION tonbytes_lt(tonbytes, tonbytes) RETURNS bool
   AS 'bytealt' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonbytes_le(tonbytes, tonbytes) RETURNS bool
   AS 'byteale' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonbytes_eq(tonbytes, tonbytes) RETURNS bool
   AS 'byteaeq' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonbytes_ne(tonbytes, tonbytes) RETURNS bool
   AS 'byteane' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonbytes_gt(tonbytes, tonbytes) RETURNS bool
   AS 'byteagt' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonbytes_ge(tonbytes, tonbytes) RETURNS bool
   AS 'byteage' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonbytes_cmp(tonbytes, tonbytes) RETURNS int4
   AS 'byteacmp' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonbytes_hash(tonbytes) RETURNS int4
   AS 'hashbytea' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;
CREATE FUNCTION tonbytes_hash_extended(tonbytes, int8) RETURNS int8
   AS 'hashbyteaextended' LANGUAGE internal IMMUTABLE STRICT PARALLEL SAFE;

CREATE OPERATOR < (
   leftarg = tonbytes, rightarg = tonbytes, procedure = tonbytes_lt,
   commutator = > , negator = >= ,
   restrict = scalarltsel, join = scalarltjoinsel
);
CREATE OPERATOR <= (
   leftarg = tonbytes, rightarg = tonbytes, procedure = tonbytes_le,
   commutator = >= , negator = > ,
   restrict = scalarlesel, join = scalarlejoinsel
);
CREATE OPERATOR = (
   leftarg = tonbytes, rightarg = tonbytes, procedure = tonbytes_eq,
   commutator = = , negator = <> ,
   hashes, merges,
   restrict = eqsel, join = eqjoinsel
);
CREATE OPERATOR <> (
   leftarg = tonbytes, rightarg = tonbytes, procedure = tonbytes_ne,
   commutator = <> , negator = = ,
   restrict = neqsel, join = neqjoinsel
);
CREATE OPERATOR >= (
   leftarg = tonbytes, rightarg = tonbytes, procedure = tonbytes_ge,
   commutator = <= , negator = < ,
   restrict = scalargesel, join = scalargejoinsel
);
CREATE OPERATOR > (
   leftarg = tonbytes, rightarg = tonbytes, procedure = tonbytes_gt,
   commutator = < , negator = <= ,
   restrict = scalargtsel, join = scalargtjoinsel
);

CREATE OPERATOR CLASS tonbytes_ops
    DEFAULT FOR TYPE tonbytes USING btree AS
        OPERATOR        1       < ,
        OPERATOR        2       <= ,
        OPERATOR        3       = ,
        OPERATOR        4       >= ,
        OPERATOR        5       > ,
        FUNCTION        1       tonbytes_cmp(tonbytes, tonbytes),
        FUNCTION        2       pg_catalog.bytea_sortsupport(internal),
        FUNCTION        4       pg_catalog.btequalimage(oid);

CREATE OPERATOR CLASS tonbytes_hash_ops
    DEFAULT FOR TYPE tonbytes USING hash AS
        OPERATOR        1       = ,
        FUNCTION        1       tonbytes_hash(tonbytes),
        FUNCTION        2       tonbytes_hash_extended(tonbytes, int8);

CREATE FUNCTION tonhash_smaller(tonhash, tonhash) RETURNS tonhash
   AS 'MODULE_PATHNAME', 'tonhash_smaller' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE AGGREGATE min(tonhash) (
   sfunc = tonhash_smaller, stype = tonhash, combinefunc = tonhash_smaller,
   sortop = <, parallel = safe
);

CREATE FUNCTION tonhash_larger(tonhash, tonhash) RETURNS tonhash
   AS 'MODULE_PATHNAME', 'tonhash_larger' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE AGGREGATE max(tonhash) (
   sfunc = tonhash_larger, stype = tonhash, combinefunc = tonhash_larger,
   sortop = >, parallel = safe
);

CREATE FUNCTION tonaddr_smaller(tonaddr, tonaddr) RETURNS tonaddr
   AS 'MODULE_PATHNAME', 'tonaddr_smaller' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE AGGREGATE min(tonaddr) (
   sfunc = tonaddr_smaller, stype = tonaddr, combinefunc = tonaddr_smaller,
   sortop = <, parallel = safe
);

CREATE FUNCTION tonaddr_larger(tonaddr, tonaddr) RETURNS tonaddr
   AS 'MODULE_PATHNAME', 'tonaddr_larger' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
CREATE AGGREGATE max(tonaddr) (
   sfunc = tonaddr_larger, stype = tonaddr, combinefunc = tonaddr_larger,
   sortop = >, parallel = safe
);
