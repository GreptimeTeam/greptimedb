SELECT ts, host, val FROM t_downgrade_compatibility ORDER BY ts, host;

SELECT ts, host, val FROM t_preserve_sequence_downgrade ORDER BY ts, host;

SELECT ts, host, f, d
FROM t_sst_float_field_encoding_downgrade
ORDER BY ts, host;

-- Older binaries don't recognize the bloom blob written by the current one and must
-- scan without pruning instead of probing it with their own tokens.
SELECT ts, msg FROM t_fulltext_bloom_v2_downgrade WHERE msg @@ 'hello_world' ORDER BY ts;

SELECT ts, msg FROM t_fulltext_bloom_v2_downgrade WHERE msg @@ '错误error日志' ORDER BY ts;

SHOW CREATE TABLE t_fulltext_native_downgrade;

-- Older binaries find no tantivy blob and scan without pruning.
SELECT ts, msg FROM t_fulltext_native_downgrade WHERE matches_term(lower(msg), 'error') ORDER BY ts;

SELECT ts, msg FROM t_fulltext_native_downgrade WHERE matches_term(msg, 'Error') ORDER BY ts;

SHOW CREATE TABLE t_fulltext_positions_downgrade;

SELECT ts FROM t_fulltext_positions_downgrade WHERE matches_term(lower(msg), 'could not') ORDER BY ts;

SELECT ts FROM t_fulltext_positions_downgrade WHERE matches_term(lower(msg), 'could') ORDER BY ts;

SELECT count(*) FROM t_fulltext_positions_downgrade WHERE matches_term(lower(msg), 'absent');

SELECT ts, span_id, ts_end FROM t_column_encoding_downgrade ORDER BY ts;

SELECT ts, label FROM t_inverted_segment_downgrade WHERE label = 'hit' ORDER BY ts;

-- Ten flushes on the older binary write Tantivy files next to the native-only file and
-- pass the default manifest checkpoint distance.
INSERT INTO t_fulltext_rollback VALUES (10, 'could not open');

ADMIN FLUSH_TABLE('t_fulltext_rollback');

INSERT INTO t_fulltext_rollback VALUES (11, 'error: disk full');

ADMIN FLUSH_TABLE('t_fulltext_rollback');

INSERT INTO t_fulltext_rollback VALUES (12, 'could not open');

ADMIN FLUSH_TABLE('t_fulltext_rollback');

INSERT INTO t_fulltext_rollback VALUES (13, 'error: disk full');

ADMIN FLUSH_TABLE('t_fulltext_rollback');

INSERT INTO t_fulltext_rollback VALUES (14, 'could not open');

ADMIN FLUSH_TABLE('t_fulltext_rollback');

INSERT INTO t_fulltext_rollback VALUES (15, 'error: disk full');

ADMIN FLUSH_TABLE('t_fulltext_rollback');

INSERT INTO t_fulltext_rollback VALUES (16, 'could not open');

ADMIN FLUSH_TABLE('t_fulltext_rollback');

INSERT INTO t_fulltext_rollback VALUES (17, 'error: disk full');

ADMIN FLUSH_TABLE('t_fulltext_rollback');

INSERT INTO t_fulltext_rollback VALUES (18, 'could not open');

ADMIN FLUSH_TABLE('t_fulltext_rollback');

INSERT INTO t_fulltext_rollback VALUES (19, 'error: disk full');

ADMIN FLUSH_TABLE('t_fulltext_rollback');

SELECT ts FROM t_fulltext_rollback WHERE matches_term(lower(msg), 'could not') ORDER BY ts;

SELECT ts FROM t_fulltext_rollback WHERE matches_term(lower(msg), 'error') ORDER BY ts;

-- The older binary compacts the native-only file and its own file into a Tantivy file.
INSERT INTO t_fulltext_native_downgrade VALUES (4, 'error: disk full');

ADMIN FLUSH_TABLE('t_fulltext_native_downgrade');

ADMIN COMPACT_TABLE('t_fulltext_native_downgrade');

SELECT count(*) FROM information_schema.ssts_manifest WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_name = 't_fulltext_native_downgrade');

SELECT ts, msg FROM t_fulltext_native_downgrade WHERE matches_term(lower(msg), 'error') ORDER BY ts;
