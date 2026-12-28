-- The SST written by the old version has no list of row groups with NaN, so it
-- keeps pruning as before and the NaN row is missing.
SELECT ts FROM t_float_nan_old WHERE v > 2 ORDER BY ts;

SELECT ts FROM t_float_neg_nan_old WHERE v < 0 ORDER BY ts;

SELECT count(*) AS total FROM t_float_nan_old;

-- Strict window compaction rewrites even a window with a single SST, using the new writer, which lists the row groups with NaN.
ADMIN COMPACT_TABLE('t_float_nan_old', 'strict_window', 'window=3600');

ADMIN COMPACT_TABLE('t_float_neg_nan_old', 'strict_window', 'window=3600');

SELECT ts FROM t_float_nan_old WHERE v > 2 ORDER BY ts;

SELECT ts FROM t_float_neg_nan_old WHERE v < 0 ORDER BY ts;

-- SSTs written by the new version return the NaN rows after a flush.
CREATE TABLE t_float_nan_new (ts TIMESTAMP TIME INDEX, k STRING PRIMARY KEY, v DOUBLE);

INSERT INTO t_float_nan_new VALUES (1000, 'a', 1.0), (2000, 'a', 'NaN'::DOUBLE), (3000, 'a', -1.0), (4000, 'a', '-NaN'::DOUBLE);

ADMIN FLUSH_TABLE('t_float_nan_new');

SELECT ts FROM t_float_nan_new WHERE v > 2 ORDER BY ts;

SELECT ts FROM t_float_nan_new WHERE v < 0 ORDER BY ts;

SELECT ts FROM t_float_nan_new WHERE v != 1.0 ORDER BY ts;
