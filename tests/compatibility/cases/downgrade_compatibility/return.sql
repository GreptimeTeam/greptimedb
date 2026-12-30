-- The current binary reopens files written by both binaries, and a manifest that the
-- older binary checkpointed without the native index fields.
SELECT ts FROM t_fulltext_rollback WHERE matches_term(lower(msg), 'could not') ORDER BY ts;

SELECT ts FROM t_fulltext_rollback WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT count(*) FROM t_fulltext_rollback WHERE matches_term(lower(msg), 'could');

SELECT ts, msg FROM t_fulltext_native_downgrade WHERE matches_term(lower(msg), 'error') ORDER BY ts;

INSERT INTO t_fulltext_rollback VALUES (30, 'could not resolve');

ADMIN FLUSH_TABLE('t_fulltext_rollback');

-- No compaction merged the native-only file: one file from setup, ten from the
-- older binary, one from this flush.
SELECT count(*) FROM information_schema.ssts_manifest WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 't_fulltext_rollback');

-- The checkpoint dropped the native index of the setup file, so only this flush's file
-- is counted from postings.
-- SQLNESS REPLACE (?s).*("term_count":\{[^}]*\}).* ${1}
EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM t_fulltext_rollback WHERE matches_term(lower(msg), 'could');

ADMIN BUILD_INDEX('t_fulltext_rollback');

SELECT index_type, count(DISTINCT file_id) FROM information_schema.ssts_index_meta WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 't_fulltext_rollback') GROUP BY index_type;

SELECT ts FROM t_fulltext_rollback WHERE matches_term(lower(msg), 'could not') ORDER BY ts;

SELECT count(*) FROM t_fulltext_rollback WHERE matches_term(lower(msg), 'could');

-- Every file is counted from its rebuilt native positions.
-- SQLNESS REPLACE (?s).*("term_count":\{[^}]*\}).* ${1}
EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM t_fulltext_rollback WHERE matches_term(lower(msg), 'could not');
