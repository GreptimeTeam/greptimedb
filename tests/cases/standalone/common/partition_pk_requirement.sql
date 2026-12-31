-- A deduplicating table (append_mode = 'false', the default) keys a row by its primary
-- keys plus its time index and deduplicates within a region. A partition expression may
-- therefore only read those columns: otherwise two writes of the same key can land in
-- different regions and both survive.

-- Rejected: a value column as the partition column.
CREATE TABLE region_dedup_probe (
    job STRING,
    ts TIMESTAMP(3) TIME INDEX,
    val DOUBLE,
    PRIMARY KEY (job)
)
PARTITION ON COLUMNS (val) (
    val < 0,
    val >= 0
);

-- Rejected: without primary keys, only the time index may be a partition column.
CREATE TABLE no_pk_probe (
    val DOUBLE,
    ts TIMESTAMP(3) TIME INDEX
)
PARTITION ON COLUMNS (val) (
    val < 0,
    val >= 0
);

-- Accepted: partition on a primary key column, so both writes share a region and the
-- second one replaces the first.
CREATE TABLE pk_partitioned (
    job STRING,
    ts TIMESTAMP(3) TIME INDEX,
    val DOUBLE,
    PRIMARY KEY (job)
)
PARTITION ON COLUMNS (job) (
    job < 'm',
    job >= 'm'
);

INSERT INTO pk_partitioned (job, ts, val) VALUES ('api', 60000, -1);

INSERT INTO pk_partitioned (job, ts, val) VALUES ('api', 60000, 1);

SELECT job, ts, val FROM pk_partitioned;

DROP TABLE pk_partitioned;

-- Accepted: partition on the time index.
CREATE TABLE ts_partitioned (
    job STRING,
    ts TIMESTAMP(3) TIME INDEX,
    val DOUBLE,
    PRIMARY KEY (job)
)
PARTITION ON COLUMNS (ts) (
    ts < '1970-01-02 00:00:00',
    ts >= '1970-01-02 00:00:00'
);

INSERT INTO ts_partitioned (job, ts, val) VALUES ('api', 60000, -1);

INSERT INTO ts_partitioned (job, ts, val) VALUES ('api', 60000, 1);

SELECT job, ts, val FROM ts_partitioned;

DROP TABLE ts_partitioned;

-- Accepted: an append-only table keeps duplicate rows, so it may partition on any column.
CREATE TABLE append_partitioned (
    job STRING,
    ts TIMESTAMP(3) TIME INDEX,
    val DOUBLE,
    PRIMARY KEY (job)
)
PARTITION ON COLUMNS (val) (
    val < 0,
    val >= 0
)
WITH (append_mode = 'true');

INSERT INTO append_partitioned (job, ts, val) VALUES ('api', 60000, -1);

INSERT INTO append_partitioned (job, ts, val) VALUES ('api', 60000, 1);

-- SQLNESS SORT_RESULT 2 1
SELECT job, ts, val FROM append_partitioned;

DROP TABLE append_partitioned;
