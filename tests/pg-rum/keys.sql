-- The compiled extractor must match the key format used by the API.
DO $$
DECLARE
    v record;
    expected bytea[];
BEGIN
    FOR v IN
        SELECT * FROM (VALUES
            (ARRAY[]::tonaddr[], 'addr_none'::tonaddr, ''::varchar),
            (ARRAY['ext$5:A8', NULL, 'addr_none', 'var$7:7:AC', 'ext$5:A8']::tonaddr[], 'ext$5:A8', 'тип'),
            (ARRAY[['addr_none', 'var$7:12:abc'], [NULL, 'ext$12:abc']]::tonaddr[], 'addr_none', 'x'),
            (array_fill('addr_none'::tonaddr, ARRAY[2048], ARRAY[0]), 'addr_none', repeat('z', 256)),
            (ARRAY[NULL]::tonaddr[], 'addr_none', 'type')
        ) AS cases(accounts, root, kind)
    LOOP
        expected := ARRAY(SELECT tonaddr_send(a) || boolsend(a = v.root) || textsend(v.kind)
                          FROM unnest(v.accounts) a);
        IF action_type_keys(v.accounts, v.root, v.kind::varchar) IS DISTINCT FROM expected THEN
            RAISE EXCEPTION 'action key encoding differs from SQL';
        END IF;
    END LOOP;

    IF action_type_keys(NULL, 'addr_none', 'x') IS NOT NULL OR
       action_type_keys(ARRAY[]::tonaddr[], NULL, 'x') IS NOT NULL OR
       action_type_keys(ARRAY[]::tonaddr[], 'addr_none', NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'action key extractor must be strict';
    END IF;
END $$;
