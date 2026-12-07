-- Required psql variables: kv_head, window_blocks, candidate_limit.
-- Hot-only diagnostic capture. All relational context uses one snapshot.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '30s';
SET LOCAL lock_timeout = '2s';

WITH bounds AS MATERIALIZED (
    SELECT least(:kv_head, p.finalized_mc_seqno) AS head,
           p.finalized_mc_seqno AS pg_head, s.seqno AS earliest,
           now() AS observed_at
    FROM _ton_indexer_progress p CROSS JOIN _ton_hot_cold_split s
    WHERE p.id = 1 AND s.id = 1 AND p.finalized_mc_seqno >= 0 AND s.seqno >= 0
), receivers AS MATERIALIZED (
    SELECT i.*
    FROM messages i, bounds b
    WHERE i.mc_seqno BETWEEN greatest(b.earliest, b.head - :window_blocks) AND b.head
      AND i.direction = 'in' AND i.opcode = 395134233 -- 0x178d4519
    ORDER BY i.mc_seqno, i.tx_lt, i.tx_hash
    LIMIT :candidate_limit
), candidates AS (
    SELECT i AS incoming, o AS outgoing, r AS receiver, s AS sender, j AS transfer,
           (SELECT jsonb_agg(rm ORDER BY rm.direction, rm.msg_hash)
            FROM messages rm
            WHERE rm.tx_hash = r.hash AND rm.tx_lt = r.lt
              AND rm.mc_seqno = r.mc_block_seqno) AS receiver_messages,
           (SELECT jsonb_agg(sm ORDER BY sm.direction, sm.msg_hash)
            FROM messages sm
            WHERE sm.tx_hash = s.hash AND sm.tx_lt = s.lt
              AND sm.mc_seqno = s.mc_block_seqno) AS sender_messages
    FROM receivers i
    JOIN transactions r ON r.hash = i.tx_hash AND r.lt = i.tx_lt
                        AND r.mc_block_seqno = i.mc_seqno
    LEFT JOIN messages o ON o.msg_hash = i.msg_hash AND o.direction = 'out'
                        AND o.mc_seqno <= i.mc_seqno
    LEFT JOIN transactions s ON s.hash = o.tx_hash AND s.lt = o.tx_lt
                             AND s.mc_block_seqno = o.mc_seqno
    LEFT JOIN jetton_transfers j ON j.tx_hash = s.hash AND j.tx_lt = s.lt
                                AND j.mc_seqno = s.mc_block_seqno
)
SELECT jsonb_build_object(
    'bounds', (SELECT to_jsonb(b) || jsonb_build_object('kv_head', :kv_head,
                  'window_blocks', :window_blocks, 'candidate_limit', :candidate_limit)
               FROM bounds b),
    'candidates', coalesce((SELECT jsonb_agg(c ORDER BY (c.receiver).mc_block_seqno,
                                     (c.receiver).lt, (c.receiver).hash)
                           FROM candidates c), '[]'::jsonb)
);
COMMIT;
