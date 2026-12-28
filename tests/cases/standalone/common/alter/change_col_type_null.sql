-- A flushed STRING value that cannot cast to BIGINT reads back as NULL after
-- MODIFY COLUMN. The old Parquet null count must not prune the row group that
-- contains it.
CREATE TABLE change_col_type_null (ts TIMESTAMP TIME INDEX, s STRING NULL);

INSERT INTO change_col_type_null VALUES (1, 'abc'), (2, '123');

ADMIN FLUSH_TABLE('change_col_type_null');

ALTER TABLE change_col_type_null MODIFY COLUMN s BIGINT;

SELECT ts, s FROM change_col_type_null WHERE s IS NULL ORDER BY ts;

SELECT ts, s FROM change_col_type_null WHERE s IS NOT NULL ORDER BY ts;

SELECT ts, s FROM change_col_type_null ORDER BY ts;

DROP TABLE change_col_type_null;

-- A nullable TIMESTAMP(3) field widened to TIMESTAMP(9): the year-3000 value
-- overflows i64 nanoseconds and is converted to NULL by the compat cast.
CREATE TABLE change_col_type_ts_widen (
    ts TIMESTAMP TIME INDEX,
    t TIMESTAMP(3) NULL
);

INSERT INTO change_col_type_ts_widen
    VALUES (1, '2000-01-01 00:00:00'), (2, NULL), (3, '3000-01-01 00:00:00');

ADMIN FLUSH_TABLE('change_col_type_ts_widen');

ALTER TABLE change_col_type_ts_widen MODIFY COLUMN t TIMESTAMP(9);

SELECT ts, t FROM change_col_type_ts_widen WHERE t IS NULL ORDER BY ts;

SELECT ts, t FROM change_col_type_ts_widen WHERE t IS NOT NULL ORDER BY ts;

SELECT ts, t FROM change_col_type_ts_widen ORDER BY ts;

DROP TABLE change_col_type_ts_widen;

-- A nullable TIMESTAMP(3) field cast to INT: the year-3000 value overflows
-- i32 and becomes NULL, while the 1970 value remains a valid integer.
CREATE TABLE change_col_type_ts_int (
    ts TIMESTAMP TIME INDEX,
    t TIMESTAMP(3) NULL
);

INSERT INTO change_col_type_ts_int
    VALUES (1, '1970-01-01 00:00:01'), (2, NULL), (3, '3000-01-01 00:00:00');

ADMIN FLUSH_TABLE('change_col_type_ts_int');

ALTER TABLE change_col_type_ts_int MODIFY COLUMN t INT;

SELECT ts, t FROM change_col_type_ts_int WHERE t IS NULL ORDER BY ts;

SELECT ts, t FROM change_col_type_ts_int WHERE t IS NOT NULL ORDER BY ts;

SELECT ts, t FROM change_col_type_ts_int ORDER BY ts;

DROP TABLE change_col_type_ts_int;
