SELECT index_type, count(*) AS blobs
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 't_fulltext_tantivy_rebuild')
GROUP BY index_type
ORDER BY index_type;

SELECT ts, msg FROM t_fulltext_tantivy_rebuild WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT count(*) FROM t_fulltext_tantivy_rebuild WHERE matches(msg, 'error -disk');

ADMIN BUILD_INDEX('t_fulltext_tantivy_rebuild');

-- The Tantivy blob is replaced by a native one.
SELECT index_type, count(*) AS blobs
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 't_fulltext_tantivy_rebuild')
GROUP BY index_type
ORDER BY index_type;

SELECT ts, msg FROM t_fulltext_tantivy_rebuild WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT count(*) FROM t_fulltext_tantivy_rebuild WHERE matches(msg, 'error -disk');

DROP TABLE t_fulltext_tantivy_rebuild;
