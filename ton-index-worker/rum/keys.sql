CREATE FUNCTION action_type_keys(tonaddr[], tonaddr, varchar) RETURNS bytea[]
AS '$libdir/pgton-1.0', 'ton_action_type_keys'
LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

CREATE OR REPLACE FUNCTION action_filter_keys(tonaddr, boolean, varchar[]) RETURNS bytea[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE
 RETURN ARRAY(SELECT tonaddr_send($1) || boolsend(r) || textsend(t)
              FROM unnest($3) t CROSS JOIN (VALUES (false),(true)) roles(r)
              WHERE $2 IS NULL OR r=$2 ORDER BY 1);
