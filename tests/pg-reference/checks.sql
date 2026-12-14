-- Digest includes the complete logical rows (including BOCs), independent of insert order.
SELECT format($$
    SELECT 'rows', %L, count(*), md5(string_agg(h, '' ORDER BY h))
    FROM (SELECT md5((to_jsonb(t) - 'id')::text) AS h FROM %I t) digest$$, relname, relname)
FROM pg_class
WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r','p') AND NOT relispartition
  AND (left(relname,1) <> '_' OR relname = '_blocks_classified')
ORDER BY relname \gexec
SELECT 'bytes', coalesce(pg_partition_root(oid),oid)::regclass, sum(pg_table_size(oid)), sum(pg_indexes_size(oid))
FROM pg_class WHERE relnamespace='public'::regnamespace AND relkind='r' GROUP BY 2 ORDER BY 2;
SELECT 'mc', global_id, min(seqno), max(seqno), count(*) FROM blocks
WHERE workchain=-1 AND seqno BETWEEN :a AND :b GROUP BY global_id;
SELECT 'sample', account, hash, lt, account_state_hash_before, account_state_hash_after
FROM transactions ORDER BY lt, hash LIMIT 5;
SELECT 'issues', count(*) FROM _classifier_block_issues;
