-- The SST written by the old binary has an older bloom blob, or none that queries read.
SELECT meta_json LIKE '%"bloom_version":3%' AS is_current, count(*) AS ssts
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 't_fulltext_bloom_cjk')
  AND index_type = 'fulltext_bloom'
GROUP BY is_current
ORDER BY is_current;

SELECT ts, msg FROM t_fulltext_bloom_cjk WHERE msg @@ 'エラー' ORDER BY ts;

SELECT ts, msg FROM t_fulltext_bloom_cjk WHERE msg @@ '発生し' ORDER BY ts;

SELECT ts, msg FROM t_fulltext_bloom_cjk WHERE msg @@ '오류' ORDER BY ts;

SELECT ts, msg FROM t_fulltext_bloom_cjk WHERE msg @@ 'José' ORDER BY ts;

SELECT ts, msg FROM t_fulltext_bloom_cjk WHERE msg LIKE '%ーエラ%' ORDER BY ts;

SELECT ts, msg FROM t_fulltext_bloom_cjk WHERE msg @@ '日志' ORDER BY ts;

-- Rebuilds the old SST's index with the current bloom version.
ADMIN BUILD_INDEX('t_fulltext_bloom_cjk');

-- SQLNESS SLEEP 2s
SELECT meta_json LIKE '%"bloom_version":3%' AS is_current, count(*) AS ssts
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 't_fulltext_bloom_cjk')
  AND index_type = 'fulltext_bloom'
GROUP BY is_current
ORDER BY is_current;

SELECT ts, msg FROM t_fulltext_bloom_cjk WHERE msg @@ 'エラー' ORDER BY ts;

SELECT ts, msg FROM t_fulltext_bloom_cjk WHERE msg @@ '오류' ORDER BY ts;

SELECT ts, msg FROM t_fulltext_bloom_cjk WHERE msg @@ 'José' ORDER BY ts;

-- The rebuilt blob prunes the rows without the Hangul bigram.
-- SQLNESS REPLACE (?s).*("rows_fulltext_filtered":\d+).* ${1}
EXPLAIN ANALYZE VERBOSE SELECT ts, msg FROM t_fulltext_bloom_cjk WHERE msg @@ '오류';

DROP TABLE t_fulltext_bloom_cjk;
