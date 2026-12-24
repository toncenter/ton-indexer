-- psql -X -d "$STATE_PG" -f import-marketplace-names.sql < names.csv
\set ON_ERROR_STOP on
BEGIN;
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM ton_db_version WHERE id = 1 AND major = 1 AND minor = 4
                   AND role IN ('state', 'standalone')) THEN
        RAISE EXCEPTION 'Expected a 1.4 state or standalone database';
    END IF;
END $$;

CREATE TEMP TABLE names_input (
    address tonaddr PRIMARY KEY,
    name text NOT NULL CHECK (btrim(name) <> '')
) ON COMMIT DROP;
\copy names_input (address, name) FROM pstdin WITH (FORMAT csv, HEADER MATCH)

INSERT INTO marketplace_names AS m (address, name)
SELECT address, name FROM names_input
ON CONFLICT (address) DO UPDATE SET name = excluded.name
WHERE m.name IS DISTINCT FROM excluded.name;
COMMIT;
