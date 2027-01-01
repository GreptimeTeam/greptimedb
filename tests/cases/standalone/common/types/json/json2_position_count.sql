CREATE TABLE json2_position_count (
    payload JSON2(max_auto_expanded_paths = 0, event.kind String),
    ts TIMESTAMP TIME INDEX
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO json2_position_count VALUES
    ('{"event":{"kind":"post"}}', 1), ('{"event":{"kind":"like"}}', 2), ('{}', 3);

ADMIN FLUSH_TABLE('json2_position_count');

INSERT INTO json2_position_count VALUES
    ('{"event":{"kind":"like"}}', 4), ('{"event":{"kind":"post"}}', 5),
    (NULL, 6), ('{"event":{"kind":"like"}}', 7);

SELECT to_low_cardinality(payload.event.kind) AS event, count(*) AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- Mixed input reads dictionaries too; memtable rows are counted from the scanned rows.
-- SQLNESS REPLACE (?m)^\|.*PositionCountExec.*$ PositionCountExec
-- SQLNESS REPLACE (?m)^\|.*AggregateExec:\s+mode=Partial.*$ Partial aggregate
-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT to_low_cardinality(payload.event.kind) AS event, count(*) AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

SELECT payload.event.kind AS event, count() AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

ADMIN FLUSH_TABLE('json2_position_count');

-- Group by value across both SSTs, preserving the NULL bucket.
SELECT payload.event.kind AS event, count() AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

SELECT to_low_cardinality(payload.event.kind) AS event, count(*) AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- Without the marker, the same SSTs retain the ordinary aggregate.
-- SQLNESS REPLACE (?m)^\|.*AggregateExec:\s+mode=Partial.*$ Partial aggregate
-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT payload.event.kind AS event, count(*) AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- Dictionary row counts only need the key, not the time index.
-- SQLNESS REPLACE (?m)^\|.*PositionCountExec.*$ PositionCountExec
-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"projection":\s*\["payload"\].*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan (payload only)
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT to_low_cardinality(payload.event.kind) AS event, count(*) AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- A nullable argument must not be treated as a row count.
SELECT to_low_cardinality(payload.event.kind) AS event, count(payload.event.kind) AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- An aggregate sharing the root must keep its ordinary scan.
-- SQLNESS REPLACE (?m)^\|.*AggregateExec:\s+mode=Partial.*$ Partial aggregate
-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT to_low_cardinality(payload.event.kind) AS event, count(payload.event.kind) AS n
FROM json2_position_count GROUP BY event;

-- A single aggregate must decode the key even when the scan returns a dictionary.
-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 1;

-- SQLNESS PROTOCOL MYSQL
SELECT to_low_cardinality(payload.event.kind) AS event, count(*) AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- Match the two flushed ranges so no repartition separates the scan and aggregate.
-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 2;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (?m)^\|.*dictionary_count_groups:\s*[1-9][0-9]*.*$ Dictionary page counts
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT to_low_cardinality(payload.event.kind) AS event, count(*) AS n
FROM json2_position_count GROUP BY event;

-- SQLNESS PROTOCOL MYSQL
SELECT to_low_cardinality(payload.event.kind) AS event, count(*) AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- A time predicate selects only part of each row group.
-- SQLNESS PROTOCOL MYSQL
SELECT to_low_cardinality(payload.event.kind) AS event, count(*) AS n
FROM json2_position_count
WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.002' AND ts < TIMESTAMP '1970-01-01 00:00:00.006'
GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 4;

-- SQLNESS PROTOCOL MYSQL
SELECT to_low_cardinality(payload.event.kind) AS event, max(ts) AS latest
FROM json2_position_count GROUP BY event ORDER BY latest DESC NULLS LAST LIMIT 2;

-- DISTINCT and FILTER must use their own aggregate semantics.
INSERT INTO json2_position_count VALUES ('{"event":{"kind":"like"}}', 7);

ADMIN FLUSH_TABLE('json2_position_count');

SELECT to_low_cardinality(payload.event.kind) AS event, count(DISTINCT ts) AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

SELECT to_low_cardinality(payload.event.kind) AS event, count(*) FILTER (WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.004') AS n
FROM json2_position_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

DROP TABLE json2_position_count;

-- Scalar calls preserve string and NULL values.
SELECT to_low_cardinality('post'), to_low_cardinality(NULL);

SELECT to_low_cardinality(42);

-- A path stored only in the remainder needs ordinary JSON extraction first.
CREATE TABLE json2_low_cardinality_remainder (
    payload JSON2(max_auto_expanded_paths = 0),
    ts TIMESTAMP TIME INDEX
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO json2_low_cardinality_remainder VALUES
    ('{"event":{"kind":"post"}}', 1), ('{}', 2), ('{"event":{"kind":"post"}}', 3);

ADMIN FLUSH_TABLE('json2_low_cardinality_remainder');

SELECT to_low_cardinality(json_get(payload, '$.event.kind')) AS event, count(*) AS n
FROM json2_low_cardinality_remainder GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

DROP TABLE json2_low_cardinality_remainder;

-- Ordinary string fields use the same scan and partial aggregate as JSON2 leaves.
CREATE TABLE low_cardinality_strings (
    host STRING,
    ts TIMESTAMP TIME INDEX
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO low_cardinality_strings VALUES ('post', 1), ('like', 2), (NULL, 3);

ADMIN FLUSH_TABLE('low_cardinality_strings');

INSERT INTO low_cardinality_strings VALUES ('like', 4), ('post', 5), (NULL, 6), ('like', 7);

-- No dictionary is built by the UDF before the second flush.
SELECT to_low_cardinality(host) AS event, count(*) AS n
FROM low_cardinality_strings GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- SQLNESS REPLACE (?m)^\|.*PositionCountExec.*$ PositionCountExec
-- SQLNESS REPLACE (?m)^\|.*AggregateExec:\s+mode=Partial.*$ Partial aggregate
-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT to_low_cardinality(host) AS event, count(*) AS n
FROM low_cardinality_strings GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

ADMIN FLUSH_TABLE('low_cardinality_strings');

SELECT host AS event, count(*) AS n
FROM low_cardinality_strings GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

SELECT to_low_cardinality(host) AS event, count(*) AS n
FROM low_cardinality_strings GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- SQLNESS REPLACE (?m)^\|.*PositionCountExec.*$ PositionCountExec
-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT to_low_cardinality(host) AS event, count(*) AS n
FROM low_cardinality_strings GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

SELECT to_low_cardinality(host) AS event, max(ts) AS latest
FROM low_cardinality_strings GROUP BY event ORDER BY latest DESC;

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 1;

-- SQLNESS PROTOCOL MYSQL
SELECT to_low_cardinality(host) AS event, count(*) AS n
FROM low_cardinality_strings GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- A scalar string field uses the same page counts as a nested string leaf.
-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 2;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (?m)^\|.*dictionary_count_groups:\s*[1-9][0-9]*.*$ Dictionary page counts
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT to_low_cardinality(host) AS event, count(*) AS n
FROM low_cardinality_strings GROUP BY event;

-- SQLNESS PROTOCOL MYSQL
SELECT to_low_cardinality(host) AS event, count(*) AS n
FROM low_cardinality_strings GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- A third chunk has 257 distinct strings, so Arrow must read it exactly once.
-- Both post and NULL also occur in the two directly counted chunks.
INSERT INTO low_cardinality_strings SELECT CAST(number AS STRING), number + 10 FROM numbers LIMIT 256;

INSERT INTO low_cardinality_strings VALUES ('post', 300), (NULL, 301);

ADMIN FLUSH_TABLE('low_cardinality_strings');

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 3;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (?m)^\|.*dictionary_count_groups:\s*2\b.*$ Two dictionary groups
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT to_low_cardinality(host) AS event, count(*) AS n
FROM low_cardinality_strings GROUP BY event;

-- SQLNESS PROTOCOL MYSQL
SELECT n, count(*) AS groups_at_count, sum(n) AS rows_at_count FROM (
    SELECT to_low_cardinality(host) AS event, count(*) AS n
    FROM low_cardinality_strings GROUP BY event
) GROUP BY n ORDER BY n;

-- SQLNESS PROTOCOL MYSQL
SELECT to_low_cardinality(host) AS event, count(*) AS n
FROM low_cardinality_strings GROUP BY event HAVING count(*) > 1 ORDER BY event NULLS LAST;

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 4;

DROP TABLE low_cardinality_strings;

-- Only the second region has a memtable. Both regions contribute to the same groups.
CREATE TABLE low_cardinality_regions (
    shard INT,
    host STRING,
    ts TIMESTAMP TIME INDEX
) PARTITION ON COLUMNS (shard) (
    shard < 1, shard >= 1
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO low_cardinality_regions VALUES
    (0, 'a', 1), (0, NULL, 2), (1, 'a', 3), (1, '', 4);

ADMIN FLUSH_TABLE('low_cardinality_regions');

INSERT INTO low_cardinality_regions VALUES (1, 'a', 5), (1, NULL, 6);

SELECT event IS NULL AS is_null, event, n FROM (
    SELECT to_low_cardinality(host) AS event, count(*) AS n
    FROM low_cardinality_regions GROUP BY event
) AS grouped ORDER BY n DESC, event ASC NULLS LAST;

-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT to_low_cardinality(host) AS event, count(*) AS n
FROM low_cardinality_regions GROUP BY event;

DROP TABLE low_cardinality_regions;

-- SeqScan must deduplicate overlapping timestamps across SSTs before counting.
CREATE TABLE json2_seq_count (
    payload JSON2(max_auto_expanded_paths = 0, event.kind String),
    ts TIMESTAMP TIME INDEX
) WITH ('append_mode' = 'false', 'sst_format' = 'flat');

INSERT INTO json2_seq_count VALUES
    ('{"event":{"kind":"old"}}', 1), ('{"event":{"kind":"like"}}', 2), ('{}', 3);
ADMIN FLUSH_TABLE('json2_seq_count');

INSERT INTO json2_seq_count VALUES
    ('{"event":{"kind":"post"}}', 1), ('{"event":{"kind":"post"}}', 4);
ADMIN FLUSH_TABLE('json2_seq_count');

SELECT payload.event.kind AS event, count(*) AS n
FROM json2_seq_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

SELECT to_low_cardinality(payload.event.kind) AS event, count(*) AS n
FROM json2_seq_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

-- SQLNESS REPLACE (?m)^\|.*PositionCountExec.*$ PositionCountExec
-- SQLNESS REPLACE (?m)^\|.*AggregateExec:\s+mode=Partial.*$ Partial aggregate
-- SQLNESS REPLACE (?m)^\|.*SeqScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary seq scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT to_low_cardinality(payload.event.kind) AS event, count(*) AS n
FROM json2_seq_count GROUP BY event ORDER BY n DESC, event ASC NULLS LAST;

DROP TABLE json2_seq_count;

-- One SST predates both fields. Defaults must match the dictionary scan schema.
CREATE TABLE low_cardinality_defaults (
    val INT,
    ts TIMESTAMP TIME INDEX
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO low_cardinality_defaults VALUES (1, 1), (2, 2);
ADMIN FLUSH_TABLE('low_cardinality_defaults');

ALTER TABLE low_cardinality_defaults ADD COLUMN host STRING;
ALTER TABLE low_cardinality_defaults ADD COLUMN zone STRING DEFAULT 'west';

INSERT INTO low_cardinality_defaults (val, ts, host, zone) VALUES
    (3, 3, 'node', 'west'), (4, 4, '', 'east');
ADMIN FLUSH_TABLE('low_cardinality_defaults');

SELECT k IS NULL AS is_null, k, n FROM (
    SELECT to_low_cardinality(host) AS k, count(*) AS n
    FROM low_cardinality_defaults GROUP BY k
) ORDER BY k ASC NULLS LAST;

SELECT to_low_cardinality(zone) AS k, count(*) AS n
FROM low_cardinality_defaults GROUP BY k ORDER BY k;

-- SQLNESS REPLACE (?m)^\|.*PositionCountExec.*$ PositionCountExec
-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"physical_field_overrides":.*Dictionary\(Int32,\s*Utf8\).*$ Dictionary scan
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT to_low_cardinality(zone) AS k, count(*) AS n
FROM low_cardinality_defaults GROUP BY k ORDER BY k;

DROP TABLE low_cardinality_defaults;

-- Group the same value across an integer SST and a string SST.
CREATE TABLE low_cardinality_modify (
    host INT,
    ts TIMESTAMP TIME INDEX
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO low_cardinality_modify VALUES (1, 1), (2, 2);
ADMIN FLUSH_TABLE('low_cardinality_modify');

ALTER TABLE low_cardinality_modify MODIFY COLUMN host STRING;
INSERT INTO low_cardinality_modify VALUES ('1', 3), ('node', 4);
ADMIN FLUSH_TABLE('low_cardinality_modify');

SELECT to_low_cardinality(host) AS k, count(*) AS n
FROM low_cardinality_modify GROUP BY k ORDER BY k;

DROP TABLE low_cardinality_modify;
