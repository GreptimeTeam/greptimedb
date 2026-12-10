CREATE TABLE adaptive_pk_small (
    pk INT PRIMARY KEY,
    v INT,
    ts TIMESTAMP TIME INDEX
);

INSERT INTO adaptive_pk_small VALUES
    (1, 10, 1000),
    (2, 20, 2000),
    (3, 30, 3000),
    (4, 40, 4000),
    (5, 50, 5000),
    (6, 60, 6000);

-- 1. Small ordered scan (< 8192 rows) without residual FilterExec:
--    Datanode Stage 1 shrinks leaf scan to P=1 and eliminates Stage 1 SortPreservingMergeExec.
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (metrics.*) REDACTED
-- SQLNESS REPLACE region=\d+\(\d+,\s+\d+\) region=REDACTED
-- SQLNESS REPLACE \\?"(dyn_filters|time_range|file_summary|max_part_range)\\?":.* "$1":REDACTED
EXPLAIN ANALYZE SELECT pk, v, ts FROM adaptive_pk_small ORDER BY ts DESC LIMIT 3;

SELECT pk, v, ts FROM adaptive_pk_small ORDER BY ts DESC LIMIT 3;

-- 2. Empty pruned time window on append-mode table: P=1, 0 ranges, 0 rows.
CREATE TABLE adaptive_append_small (
    host STRING,
    v INT,
    ts TIMESTAMP TIME INDEX
) WITH ('append_mode' = 'true');

INSERT INTO adaptive_append_small VALUES
    ('h1', 1, 1000),
    ('h2', 2, 2000),
    ('h1', 3, 3000),
    ('h2', 4, 4000);

-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (metrics.*) REDACTED
-- SQLNESS REPLACE region=\d+\(\d+,\s+\d+\) region=REDACTED
-- SQLNESS REPLACE \\?"(dyn_filters|time_range|file_summary|max_part_range)\\?":.* "$1":REDACTED
EXPLAIN ANALYZE SELECT host, v FROM adaptive_append_small WHERE ts > '2030-01-01 00:00:00';

SELECT host, v FROM adaptive_append_small WHERE ts > '2030-01-01 00:00:00';

-- 3. Small scan with residual FilterExec: leaf scan shrinks to P=1 ("count":1).
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (metrics.*) REDACTED
-- SQLNESS REPLACE region=\d+\(\d+,\s+\d+\) region=REDACTED
-- SQLNESS REPLACE \\?"(dyn_filters|time_range|file_summary|max_part_range)\\?":.* "$1":REDACTED
EXPLAIN ANALYZE SELECT pk, v FROM adaptive_pk_small WHERE v >= 30;

-- SQLNESS SORT_RESULT 3 1
SELECT pk, v FROM adaptive_pk_small WHERE v >= 30;

-- 4. SeriesScan (TQL PerSeries) is exempt from range-count shrinking and preserves hash distribution without RepartitionExec.
CREATE TABLE adaptive_series_t (
    val DOUBLE,
    ts TIMESTAMP TIME INDEX,
    k STRING PRIMARY KEY
);

INSERT INTO adaptive_series_t VALUES
    (1.0, 1000, 'a'),
    (2.0, 1000, 'b'),
    (3.0, 2000, 'a');

-- SQLNESS REPLACE (metrics.*) REDACTED
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE region=\d+\(\d+,\s+\d+\) region=REDACTED
-- SQLNESS REPLACE (Hash.*) REDACTED
-- SQLNESS REPLACE \\?"(dyn_filters|time_range|file_summary|max_part_range)\\?":.* "$1":REDACTED
TQL ANALYZE (0, 10, '5s') adaptive_series_t;

DROP TABLE adaptive_series_t;
DROP TABLE adaptive_append_small;
DROP TABLE adaptive_pk_small;
