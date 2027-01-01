-- Inverted-index range queries on float columns must preserve -NaN rows and
-- rows matched by -NaN query bounds after a flush.
--
-- Stored -NaN on a DOUBLE field with an inverted index (segment_row_count = 1
-- so each row lives in its own index segment, and -5.0 keeps the row group
-- alive through Parquet min/max pruning).
CREATE TABLE inv_float_neg_nan (
    ts TIMESTAMP TIME INDEX,
    v DOUBLE INVERTED INDEX
) WITH (
    'append_mode' = 'true',
    'index.inverted_index.segment_row_count' = '1'
);

INSERT INTO inv_float_neg_nan VALUES
    (1000, -5.0),
    (2000, '-NaN'::DOUBLE),
    (3000, 1.0),
    (4000, 10.0);

SELECT ts FROM inv_float_neg_nan WHERE v < 0.0 ORDER BY ts;

SELECT ts FROM inv_float_neg_nan WHERE v <= 0.0 ORDER BY ts;

SELECT ts FROM inv_float_neg_nan WHERE v IN ('-NaN'::DOUBLE, 1.0) AND v < 2.0 ORDER BY ts;

ADMIN FLUSH_TABLE('inv_float_neg_nan');

SELECT ts FROM inv_float_neg_nan WHERE v < 0.0 ORDER BY ts;

SELECT ts FROM inv_float_neg_nan WHERE v <= 0.0 ORDER BY ts;

SELECT ts FROM inv_float_neg_nan WHERE v IN ('-NaN'::DOUBLE, 1.0) AND v < 2.0 ORDER BY ts;

DROP TABLE inv_float_neg_nan;

-- Stored -NaN on a FLOAT (Float32) field with an inverted index.
CREATE TABLE inv_f32_neg_nan (
    ts TIMESTAMP TIME INDEX,
    v FLOAT INVERTED INDEX
) WITH (
    'append_mode' = 'true',
    'index.inverted_index.segment_row_count' = '1'
);

INSERT INTO inv_f32_neg_nan VALUES
    (1000, -5.0),
    (2000, '-NaN'::FLOAT),
    (3000, 1.0);

SELECT ts FROM inv_f32_neg_nan WHERE v < 0.0::FLOAT ORDER BY ts;

ADMIN FLUSH_TABLE('inv_f32_neg_nan');

SELECT ts FROM inv_f32_neg_nan WHERE v < 0.0::FLOAT ORDER BY ts;

DROP TABLE inv_f32_neg_nan;

-- Finite-only data queried with -NaN bounds (no NaN stored in the table).
CREATE TABLE inv_float_finite_only (
    ts TIMESTAMP TIME INDEX,
    v DOUBLE INVERTED INDEX
) WITH (
    'append_mode' = 'true',
    'index.inverted_index.segment_row_count' = '1'
);

INSERT INTO inv_float_finite_only VALUES
    (1000, 1.0),
    (2000, 2.0),
    (3000, 3.0);

SELECT ts FROM inv_float_finite_only WHERE v > '-NaN'::DOUBLE ORDER BY ts;

SELECT ts FROM inv_float_finite_only WHERE v >= '-NaN'::DOUBLE ORDER BY ts;

SELECT ts FROM inv_float_finite_only WHERE v BETWEEN '-NaN'::DOUBLE AND 2.0 ORDER BY ts;

SELECT ts FROM inv_float_finite_only WHERE v < 2.0 ORDER BY ts;

ADMIN FLUSH_TABLE('inv_float_finite_only');

SELECT ts FROM inv_float_finite_only WHERE v > '-NaN'::DOUBLE ORDER BY ts;

SELECT ts FROM inv_float_finite_only WHERE v >= '-NaN'::DOUBLE ORDER BY ts;

SELECT ts FROM inv_float_finite_only WHERE v BETWEEN '-NaN'::DOUBLE AND 2.0 ORDER BY ts;

SELECT ts FROM inv_float_finite_only WHERE v < 2.0 ORDER BY ts;

DROP TABLE inv_float_finite_only;
