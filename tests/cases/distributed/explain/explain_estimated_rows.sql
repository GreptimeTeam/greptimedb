CREATE TABLE est_fact (
    k STRING,
    v BIGINT,
    ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (k)
) WITH (append_mode = 'true');

INSERT INTO est_fact VALUES
    ('a', 5, 1000),
    ('b', 15, 2000),
    ('c', 25, 3000),
    ('d', 35, 4000);

ADMIN FLUSH_TABLE('est_fact');

CREATE TABLE est_dim (
    k STRING,
    label STRING,
    ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (k)
);

INSERT INTO est_dim VALUES
    ('b', 'two', 2000),
    ('d', 'four', 4000);

ADMIN FLUSH_TABLE('est_dim');

-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES datafusion.explain.show_statistics;

-- SQLNESS PROTOCOL MYSQL
SET datafusion.explain.show_statistics = true;

-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES datafusion.explain.show_statistics;

-- Static EXPLAIN with show_statistics enabled
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE region=\d+\(\d+,\s+\d+\) region=REDACTED
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS PROTOCOL MYSQL
EXPLAIN SELECT ts, v FROM est_fact LIMIT 2;

-- Subsequent ordinary SELECT in the same session succeeds cleanly without wire-option errors
-- SQLNESS PROTOCOL MYSQL
SELECT count(*) FROM est_fact WHERE v > 10;

-- Restore the shared MySQL connection option before finishing
-- SQLNESS PROTOCOL MYSQL
SET datafusion.explain.show_statistics = false;

-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES datafusion.explain.show_statistics;

-- EXPLAIN ANALYZE shows Exact and Inexact estimated_rows alongside output_rows
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers=\[[^\]]*\]) peers=[REDACTED]
-- SQLNESS REPLACE region=\d+\(\d+,\s+\d+\) region=REDACTED
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE "partition_count":\{[^}]*\}.*metrics=\[ "partition_count":REDACTED metrics=[
-- SQLNESS REPLACE metrics=\[output_rows:\s*(\d+),\s*elapsed_compute:\s*[^,\]]+,\s*(estimated_rows:\s*[^,\]]+,\s*)?[^\]]*\] metrics=[output_rows: $1, elapsed_compute: REDACTED, ${2}REDACTED]
-- SQLNESS REPLACE (greptime_exec_read_cost:[^]]*estimated_rows:\s*([^,\]]+),\s*) greptime_exec_read_cost: REDACTED, estimated_rows: $2
EXPLAIN ANALYZE SELECT ts, v FROM est_fact LIMIT 2;

-- EXPLAIN ANALYZE VERBOSE shows three-state Exact/Inexact/Absent on operators with metrics
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE region=\d+\(\d+,\s+\d+\) region=REDACTED
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE metrics=\[output_rows:\s*(\d+),\s*elapsed_compute:\s*[^,\]]+,\s*(estimated_rows:\s*[^,\]]+,\s*)?[^\]]*\] metrics=[output_rows: $1, elapsed_compute: REDACTED, ${2}REDACTED]
-- SQLNESS REPLACE \{?"partition_count":.* "partition_count":REDACTED
EXPLAIN ANALYZE VERBOSE SELECT ts, label FROM est_dim;

-- EXPLAIN ANALYZE FORMAT JSON keeps HashJoinExec left/right child order
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE "elapsed_compute":\d+ "elapsed_compute":0
-- SQLNESS REPLACE "memory_usage":\d+ "memory_usage":0
-- SQLNESS REPLACE "metrics":\{[^}]*\} "metrics":{}
-- SQLNESS REPLACE "param":"(?:\\.|[^"\\])*region=\d+\(\d+,\s+\d+\)(?:\\.|[^"\\])*" "param":"SCAN_REDACTED"
-- SQLNESS REPLACE "param":"peers=\[(?:\\.|[^"\\])*" "param":"MERGE_SCAN_REDACTED"
-- SQLNESS REPLACE "RoundRobinBatch\(\d+\)" "RoundRobinBatch(REDACTED)"
-- SQLNESS REPLACE "Hash\(\[([^\]]*)\],\s*\d+\)" "Hash([$1], REDACTED)"
EXPLAIN ANALYZE FORMAT JSON SELECT f.v, d.label FROM est_fact f INNER JOIN est_dim d ON f.k = d.k ORDER BY f.v;

-- EXPLAIN ANALYZE VERBOSE FORMAT JSON is accepted and emits absent precision explicitly
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE "elapsed_compute":\d+ "elapsed_compute":0
-- SQLNESS REPLACE "memory_usage":\d+ "memory_usage":0
-- SQLNESS REPLACE "metrics":\{[^}]*\} "metrics":{}
-- SQLNESS REPLACE "param":"(?:\\.|[^"\\])*region=\d+\(\d+,\s+\d+\)(?:\\.|[^"\\])*" "param":"SCAN_REDACTED"
-- SQLNESS REPLACE "param":"peers=\[(?:\\.|[^"\\])*" "param":"MERGE_SCAN_REDACTED"
-- SQLNESS REPLACE "RoundRobinBatch\(\d+\)" "RoundRobinBatch(REDACTED)"
EXPLAIN ANALYZE VERBOSE FORMAT JSON SELECT ts, label FROM est_dim;

-- PostgreSQL extended query protocol (Parse/Describe -> Bind/Execute) preserves FORMAT JSON
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE "elapsed_compute":\d+ "elapsed_compute":0
-- SQLNESS REPLACE "memory_usage":\d+ "memory_usage":0
-- SQLNESS REPLACE "metrics":\{[^}]*\} "metrics":{}
-- SQLNESS REPLACE "param":"(?:\\.|[^"\\])*region=\d+\(\d+,\s+\d+\)(?:\\.|[^"\\])*" "param":"SCAN_REDACTED"
-- SQLNESS REPLACE "param":"peers=\[(?:\\.|[^"\\])*" "param":"MERGE_SCAN_REDACTED"
-- SQLNESS REPLACE "RoundRobinBatch\(\d+\)" "RoundRobinBatch(REDACTED)"
-- SQLNESS PROTOCOL POSTGRES_EXTENDED
EXPLAIN ANALYZE VERBOSE FORMAT JSON SELECT ts, label FROM est_dim;

-- EmptyExec has no runtime metrics yet still reports Exact(0) in VERBOSE FORMAT JSON
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE "elapsed_compute":\d+ "elapsed_compute":0
-- SQLNESS REPLACE "memory_usage":\d+ "memory_usage":0
-- SQLNESS REPLACE "metrics":\{[^}]*\} "metrics":{}
EXPLAIN ANALYZE VERBOSE FORMAT JSON SELECT ts, v FROM est_fact WHERE false;

-- Invalid EXPLAIN ANALYZE format fails cleanly at planning time
EXPLAIN ANALYZE FORMAT GRAPHVIZ SELECT ts, v FROM est_fact;

DROP TABLE est_fact;
DROP TABLE est_dim;
