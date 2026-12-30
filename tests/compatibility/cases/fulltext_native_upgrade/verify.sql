-- Only the SST written by the old binary.
SELECT ts, msg FROM t_fulltext_native_upgrade WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts, msg FROM t_fulltext_native_upgrade WHERE matches_term(msg, 'Error') ORDER BY ts;

INSERT INTO t_fulltext_native_upgrade VALUES
    (4, 'ERROR again'),
    (5, 'request done');

ADMIN FLUSH_TABLE('t_fulltext_native_upgrade');

SELECT index_type, count(*) AS blobs
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 't_fulltext_native_upgrade')
GROUP BY index_type
ORDER BY index_type;

-- The old SST is scanned without pruning; the new one is pruned by its native index.
SELECT ts, msg FROM t_fulltext_native_upgrade WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts, msg FROM t_fulltext_native_upgrade WHERE matches_term(msg, 'Error') ORDER BY ts;

SELECT ts, msg FROM t_fulltext_native_upgrade WHERE matches(msg, 'request -ok') ORDER BY ts;

-- Merges both SSTs into one with a native index.
ADMIN COMPACT_TABLE('t_fulltext_native_upgrade', 'strict_window', 'window=3600');

SELECT index_type, count(*) AS blobs
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 't_fulltext_native_upgrade')
GROUP BY index_type
ORDER BY index_type;

SELECT ts, msg FROM t_fulltext_native_upgrade WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts, msg FROM t_fulltext_native_upgrade WHERE matches_term(msg, 'Error') ORDER BY ts;

SELECT ts, msg FROM t_fulltext_native_upgrade WHERE matches(msg, 'request -ok') ORDER BY ts;

DROP TABLE t_fulltext_native_upgrade;
