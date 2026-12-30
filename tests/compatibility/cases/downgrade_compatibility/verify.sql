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
