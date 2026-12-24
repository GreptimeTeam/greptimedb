-- NaN rows must match the same float filters before and after a flush (#10452).
-- NaN sorts above every other float and negative NaN below every other float.
CREATE TABLE prune_float_nan (ts TIMESTAMP TIME INDEX, k STRING PRIMARY KEY, v DOUBLE);

INSERT INTO prune_float_nan VALUES (1000, 'a', 1.0), (2000, 'a', 'NaN'::DOUBLE), (3000, 'a', -1.0);

SELECT ts FROM prune_float_nan WHERE v > 2 ORDER BY ts;

SELECT ts FROM prune_float_nan WHERE v = 'NaN'::DOUBLE ORDER BY ts;

SELECT ts FROM prune_float_nan WHERE v >= 'NaN'::DOUBLE ORDER BY ts;

ADMIN FLUSH_TABLE('prune_float_nan');

SELECT ts FROM prune_float_nan WHERE v > 2 ORDER BY ts;

SELECT ts FROM prune_float_nan WHERE v = 'NaN'::DOUBLE ORDER BY ts;

SELECT ts FROM prune_float_nan WHERE v >= 'NaN'::DOUBLE ORDER BY ts;

SELECT ts, v > 2 FROM prune_float_nan ORDER BY ts;

SELECT count(*) FROM prune_float_nan;

DROP TABLE prune_float_nan;

-- Negative NaN.
CREATE TABLE prune_float_neg_nan (ts TIMESTAMP TIME INDEX, k STRING PRIMARY KEY, v DOUBLE);

INSERT INTO prune_float_neg_nan VALUES (1000, 'a', 1.0), (2000, 'a', '-NaN'::DOUBLE), (3000, 'a', 3.0);

SELECT ts FROM prune_float_neg_nan WHERE v < 0 ORDER BY ts;

SELECT ts FROM prune_float_neg_nan WHERE v < -2 ORDER BY ts;

ADMIN FLUSH_TABLE('prune_float_neg_nan');

SELECT ts FROM prune_float_neg_nan WHERE v < 0 ORDER BY ts;

SELECT ts FROM prune_float_neg_nan WHERE v < -2 ORDER BY ts;

DROP TABLE prune_float_neg_nan;

-- != loses the NaN row when the other values in the row group are equal.
CREATE TABLE prune_float_nan_ne (ts TIMESTAMP TIME INDEX, k STRING PRIMARY KEY, v DOUBLE);

INSERT INTO prune_float_nan_ne VALUES (1000, 'a', 1.0), (2000, 'a', 'NaN'::DOUBLE);

SELECT ts FROM prune_float_nan_ne WHERE v != 1.0 ORDER BY ts;

ADMIN FLUSH_TABLE('prune_float_nan_ne');

SELECT ts FROM prune_float_nan_ne WHERE v != 1.0 ORDER BY ts;

DROP TABLE prune_float_nan_ne;

-- FLOAT columns behave like DOUBLE columns.
CREATE TABLE prune_float32_nan (ts TIMESTAMP TIME INDEX, k STRING PRIMARY KEY, v FLOAT);

INSERT INTO prune_float32_nan VALUES (1000, 'a', 1.0), (2000, 'a', 'NaN'::FLOAT), (3000, 'a', '-NaN'::FLOAT), (4000, 'a', -1.0);

SELECT ts FROM prune_float32_nan WHERE v > 2 ORDER BY ts;

SELECT ts FROM prune_float32_nan WHERE v < -2 ORDER BY ts;

SELECT ts FROM prune_float32_nan WHERE v = 'NaN'::FLOAT ORDER BY ts;

ADMIN FLUSH_TABLE('prune_float32_nan');

SELECT ts FROM prune_float32_nan WHERE v > 2 ORDER BY ts;

SELECT ts FROM prune_float32_nan WHERE v < -2 ORDER BY ts;

SELECT ts FROM prune_float32_nan WHERE v = 'NaN'::FLOAT ORDER BY ts;

DROP TABLE prune_float32_nan;

-- The filter that a top-k query builds while it runs must not drop the file with the first row.
CREATE TABLE prune_float_nan_topk (ts TIMESTAMP TIME INDEX, k STRING PRIMARY KEY, v DOUBLE);

INSERT INTO prune_float_nan_topk VALUES (1000, 'a', '-NaN'::DOUBLE), (2000, 'a', 5.0);

ADMIN FLUSH_TABLE('prune_float_nan_topk');

INSERT INTO prune_float_nan_topk VALUES (3000, 'a', 'NaN'::DOUBLE), (4000, 'a', 2.0);

ADMIN FLUSH_TABLE('prune_float_nan_topk');

SELECT ts FROM prune_float_nan_topk ORDER BY v DESC LIMIT 1;

SELECT ts FROM prune_float_nan_topk ORDER BY v ASC LIMIT 1;

DROP TABLE prune_float_nan_topk;

-- Files without NaN keep pruning float row groups as before.
CREATE TABLE prune_float_no_nan (ts TIMESTAMP TIME INDEX, k STRING PRIMARY KEY, v DOUBLE);

INSERT INTO prune_float_no_nan VALUES (1000, 'a', 1.0), (2000, 'a', 2.0), (3000, 'a', 3.0);

ADMIN FLUSH_TABLE('prune_float_no_nan');

SELECT ts FROM prune_float_no_nan WHERE v > 2 ORDER BY ts;

SELECT ts FROM prune_float_no_nan WHERE v < 2 ORDER BY ts;

SELECT ts FROM prune_float_no_nan WHERE v != 2.0 ORDER BY ts;

DROP TABLE prune_float_no_nan;
