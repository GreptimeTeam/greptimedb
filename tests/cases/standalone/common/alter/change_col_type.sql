CREATE TABLE change_col_type_test(`id` INTEGER PRIMARY KEY, i INTEGER NULL, j TIMESTAMP TIME INDEX, k BOOLEAN);

INSERT INTO change_col_type_test VALUES (1, 1, 1, false), (2, 2, 2, true);

ALTER TABLE change_col_type_test MODIFY COLUMN "I" STRING;

ALTER TABLE change_col_type_test MODIFY COLUMN k DATE;

ALTER TABLE change_col_type_test MODIFY COLUMN id STRING;

ALTER TABLE change_col_type_test MODIFY COLUMN j STRING;

ALTER TABLE change_col_type_test MODIFY COLUMN I STRING;

SELECT * FROM change_col_type_test;

INSERT INTO change_col_type_test VALUES (3, "greptime", 3, true);

-- SQLNESS SORT_RESULT 3 1
SELECT * FROM change_col_type_test;

DESCRIBE change_col_type_test;

ALTER TABLE change_col_type_test MODIFY COLUMN I INTEGER;

-- SQLNESS SORT_RESULT 3 1
SELECT * FROM change_col_type_test;

DESCRIBE change_col_type_test;

DROP TABLE change_col_type_test;

CREATE TABLE ts_widen (host STRING, ts TIMESTAMP TIME INDEX);
INSERT INTO ts_widen VALUES ("a", "2024-01-01 00:00:01");

-- widen the time index unit: millisecond -> microsecond
ALTER TABLE ts_widen MODIFY COLUMN ts TIMESTAMP_US;
DESCRIBE ts_widen;

-- historical data is interpreted in the new unit
SELECT * FROM ts_widen ORDER BY ts;

-- predicate on the widened time index reads old-unit SST data correctly
SELECT * FROM ts_widen WHERE ts > '2024-01-01 00:00:01' ORDER BY ts;

SELECT * FROM ts_widen WHERE ts < '2024-01-01 00:00:01.000300' ORDER BY ts;

-- new writes can use sub-millisecond precision
INSERT INTO ts_widen VALUES ("b", "2024-01-01 00:00:01.000500");

-- filters see both the old-unit SST row and the new-unit memtable row correctly
SELECT * FROM ts_widen WHERE ts > '2024-01-01 00:00:01.000001' ORDER BY ts;

SELECT * FROM ts_widen WHERE ts > '2024-01-01 00:00:00.999999' ORDER BY ts;

-- narrowing the time index unit is rejected
ALTER TABLE ts_widen MODIFY COLUMN ts TIMESTAMP;

-- changing the time index to a non-timestamp type is rejected
ALTER TABLE ts_widen MODIFY COLUMN ts STRING;

DROP TABLE ts_widen;

-- Regression: predicates must filter old-unit SST rows exactly after the
-- widen; a dropped filter would return whole row groups.
CREATE TABLE ts_widen_multi (host STRING, ts TIMESTAMP TIME INDEX);
INSERT INTO ts_widen_multi VALUES
  ("a", "2024-01-01 00:00:00"), ("b", "2024-01-01 00:00:01"),
  ("c", "2024-01-01 00:00:02"), ("d", "2024-01-01 00:00:03"),
  ("e", "2024-01-01 00:00:04"), ("f", "2024-01-01 00:00:05"),
  ("g", "2024-01-01 00:00:06"), ("h", "2024-01-01 00:00:07"),
  ("i", "2024-01-01 00:00:08"), ("j", "2024-01-01 00:00:09");

-- force the rows into an SST written in the old (millisecond) unit
ADMIN FLUSH_TABLE('ts_widen_multi');

ALTER TABLE ts_widen_multi MODIFY COLUMN ts TIMESTAMP_US;

-- equality on the widened time index returns exactly one old-unit row
SELECT * FROM ts_widen_multi WHERE ts = '2024-01-01 00:00:07' ORDER BY ts;

SELECT * FROM ts_widen_multi WHERE ts != '2024-01-01 00:00:07' ORDER BY ts;

-- boundaries strictly between the stored seconds
SELECT * FROM ts_widen_multi WHERE ts > '2024-01-01 00:00:06.5' ORDER BY ts;

SELECT * FROM ts_widen_multi WHERE ts <= '2024-01-01 00:00:05.0005' ORDER BY ts;

-- BETWEEN must not fail or misfilter on old-unit rows
SELECT * FROM ts_widen_multi WHERE ts BETWEEN '2024-01-01 00:00:03' AND '2024-01-01 00:00:06.5' ORDER BY ts;

-- a large IN-list is not rewritten to OR; it must still filter exactly
SELECT * FROM ts_widen_multi WHERE ts IN (
  '2024-01-01 00:00:00', '2024-01-01 00:00:01', '2024-01-01 00:00:02',
  '2024-01-01 00:00:03', '2024-01-01 00:00:04', '2024-01-01 00:00:05',
  '2024-01-01 00:00:06', '2024-01-01 00:00:07', '2024-01-01 00:00:08',
  '2024-01-01 00:00:09', '2024-01-01 00:00:02.5'
) ORDER BY ts;

-- an IN-list literal that no millisecond row can equal matches nothing
SELECT * FROM ts_widen_multi WHERE ts IN ('2024-01-01 00:00:02', '2024-01-01 00:00:05.5', '2024-01-01 00:00:08') ORDER BY ts;

DROP TABLE ts_widen_multi;

CREATE TABLE ts_widen_part (host STRING, val DOUBLE, ts TIMESTAMP TIME INDEX)
PARTITION ON COLUMNS (ts) (
  ts < '2024-01-02 00:00:00',
  ts >= '2024-01-02 00:00:00'
);
INSERT INTO ts_widen_part VALUES ("a", 1, "2024-01-01 23:59:59.5");

-- widen the time index unit of a table partitioned on the time index
ALTER TABLE ts_widen_part MODIFY COLUMN ts TIMESTAMP_US;

-- historical data still routes/joins correctly
SELECT * FROM ts_widen_part ORDER BY ts;

-- new writes land in the right partition
INSERT INTO ts_widen_part VALUES ("b", 2, "2024-01-02 00:00:00.000250");
SELECT * FROM ts_widen_part ORDER BY ts;

-- force the rows into SSTs so scans read old-unit data through the widened
-- schema of a time-index-partitioned table (https://github.com/GreptimeTeam/greptimedb/issues/9747)
ADMIN FLUSH_TABLE('ts_widen_part');

SELECT * FROM ts_widen_part ORDER BY ts;

SELECT * FROM ts_widen_part WHERE ts >= '2024-01-02 00:00:00' ORDER BY ts;

SELECT * FROM ts_widen_part WHERE ts < '2024-01-02 00:00:00' ORDER BY ts;

DROP TABLE ts_widen_part;

CREATE TABLE ts_overflow (host STRING, ts TIMESTAMP TIME INDEX);
-- 3000-01-01 fits milliseconds but overflows nanoseconds (max ~2262-04-11).
INSERT INTO ts_overflow VALUES ("a", "3000-01-01 00:00:00");

-- widening to microseconds fits the data
ALTER TABLE ts_overflow MODIFY COLUMN ts TIMESTAMP_US;

DESCRIBE ts_overflow;

-- widening to nanoseconds would overflow the data: allowed, only logged
ALTER TABLE ts_overflow MODIFY COLUMN ts TIMESTAMP_NS;

DESCRIBE ts_overflow;

DROP TABLE ts_overflow;

-- Issue 9454: persisted partition bounds keep their original unit. Widening the
-- time index unit must be rejected before any region is altered when a persisted
-- bound overflows the new unit.
CREATE TABLE ts_bound_overflow (host STRING, ts TIMESTAMP TIME INDEX)
PARTITION ON COLUMNS (ts) (
  ts < '2024-01-01 00:00:00',
  ts >= '2024-01-01 00:00:00' AND ts < '3000-01-01 00:00:00',
  ts >= '3000-01-01 00:00:00'
);

INSERT INTO ts_bound_overflow VALUES ("a", "2024-06-01 12:00:00");

-- 3000-01-01 fits milliseconds but overflows nanoseconds, so the widening is
-- rejected before any region is altered.
-- SQLNESS REPLACE \d+\(\d+,\s+\d+\) REDACTED
ALTER TABLE ts_bound_overflow MODIFY COLUMN ts TIMESTAMP_NS;

-- The rejected ALTER leaves the schema and the stored data unchanged.
DESCRIBE ts_bound_overflow;

SELECT * FROM ts_bound_overflow ORDER BY ts;

-- Widening to microseconds keeps every persisted bound representable.
ALTER TABLE ts_bound_overflow MODIFY COLUMN ts TIMESTAMP_US;

DESCRIBE ts_bound_overflow;

SELECT * FROM ts_bound_overflow ORDER BY ts;

DROP TABLE ts_bound_overflow;

-- Filters after a type change that does not keep the value order.
CREATE TABLE change_order (ts TIMESTAMP TIME INDEX, n BIGINT NULL, s STRING NULL);

INSERT INTO change_order VALUES (1, 9, '10'), (2, 10, '9');

ADMIN flush_table('change_order');

ALTER TABLE change_order MODIFY COLUMN n STRING;

ALTER TABLE change_order MODIFY COLUMN s BIGINT;

SELECT ts, n FROM change_order WHERE n = '9';

SELECT ts, n FROM change_order WHERE n < '5';

SELECT ts, s FROM change_order WHERE s = 9;

DROP TABLE change_order;
