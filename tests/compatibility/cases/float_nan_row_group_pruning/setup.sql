-- Written and flushed by the old version, so the SST has no list of row groups with NaN.
CREATE TABLE t_float_nan_old (ts TIMESTAMP TIME INDEX, k STRING PRIMARY KEY, v DOUBLE);

INSERT INTO t_float_nan_old VALUES (1000, 'a', 1.0), (2000, 'a', 'NaN'::DOUBLE), (3000, 'a', -1.0);

ADMIN FLUSH_TABLE('t_float_nan_old');

CREATE TABLE t_float_neg_nan_old (ts TIMESTAMP TIME INDEX, k STRING PRIMARY KEY, v DOUBLE);

INSERT INTO t_float_neg_nan_old VALUES (1000, 'a', 1.0), (2000, 'a', '-NaN'::DOUBLE), (3000, 'a', 3.0);

ADMIN FLUSH_TABLE('t_float_neg_nan_old');
