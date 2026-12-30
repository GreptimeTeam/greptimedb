-- The distributed materialized broadcast join of the query engine.
--
-- `SET experimental_dist_join = true` opts the session into the rewrite: the frontend reads
-- the small build side once, ships the materialized rows to the datanodes that own the probe
-- regions, and the join runs there. The rewrite is additionally gated by the region statistics that
-- the datanodes report in their heartbeats: every region of both candidate tables has to have
-- a non-zero reported size, and broadcasting the build table to the probe regions has to be
-- cheaper than reading the probe table itself.
--
-- The tables below are a partitioned fact table (the probe side, three regions) that is much
-- larger than the small build table (two regions), so that the cost heuristic favors the
-- rewrite as soon as the statistics are available. The join keys are duplicated on both sides,
-- a NULL key on both sides matches nothing, one key of each side has no partner, the residual
-- predicate rejects the pairs whose values sum to at most 105, and the probe predicate below
-- both prunes the third probe region and excludes a probe row that would otherwise match.
--
-- `dist_join_gen` is a tiny numbers table, only used to pad the probe table below.

CREATE TABLE dist_join_gen (n INT, ts TIMESTAMP TIME INDEX);

INSERT INTO dist_join_gen VALUES
    (0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8), (9, 9);

CREATE TABLE dist_join_probe (
    p_id INT,
    p_key INT,
    p_val INT,
    p_pad STRING,
    ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (p_id)
) PARTITION ON COLUMNS (p_id) (
    p_id < 100,
    p_id >= 100 AND p_id < 200,
    p_id >= 200
);

CREATE TABLE dist_join_build (
    b_id INT,
    b_key INT,
    b_val INT,
    ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (b_id)
) PARTITION ON COLUMNS (b_id) (
    b_id < 100,
    b_id >= 100
);

-- The rows of the join: the probe rows of key 10 join both rows of the duplicated build key
-- (601, 602 and 701, 702), the probe row of key 10 with value 100 is rejected by the residual
-- predicate (101, 102), key 20 joins across the two build partitions, key 30 has no build
-- partner, key 99 has no probe partner, the NULL keys match nothing, and the probe row 301 in
-- the third region matches too but is excluded by the probe predicate of the query below.
INSERT INTO dist_join_probe (p_id, p_key, p_val, p_pad, ts) VALUES
    (1, 10, 100, '', 1001),
    (2, 10, 600, '', 1002),
    (3, NULL, 700, '', 1003),
    (4, 20, 200, '', 1004),
    (5, 30, 30, '', 1005),
    (6, 10, 700, '', 1006),
    (301, 10, 800, '', 1007);

INSERT INTO dist_join_build (b_id, b_key, b_val, ts) VALUES
    (1, 10, 1, 2001),
    (2, 10, 2, 2002),
    (101, 20, 3, 2003),
    (102, 99, 4, 2004),
    (103, NULL, 5, 2005);

-- Padding of the third probe region: it makes the probe table larger than the whole build
-- table, the comparison of the cost heuristic. These rows join with no build row.
INSERT INTO dist_join_probe (p_id, p_key, p_val, p_pad, ts)
SELECT n1.n + n2.n * 10 + n3.n * 100 + 1000,
       -1,
       0,
       'padding-padding-padding-padding-padding',
       1
FROM dist_join_gen n1, dist_join_gen n2, dist_join_gen n3;

-- The region statistics are reported in the datanodes' heartbeats (every second in this
-- environment, and the metasrv flushes them on every heartbeat), so a heartbeat has to pass
-- after the inserts before the rewrite can see the sizes of the regions above.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS SLEEP 3s
SET experimental_dist_join = false;

-- Without the session opt-in the join keeps its plain distributed plan: both sides are read
-- with their own MergeScan and the join runs on the frontend.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
EXPLAIN SELECT p.p_id, p.p_key, p.p_val, b.b_id, b.b_key, b.b_val
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
ORDER BY p.p_val, p.p_id, b.b_val, b.b_id;

-- With the opt-in the build side is materialized on the frontend and broadcast to the probe
-- regions. Only an `EXPLAIN ANALYZE` runs the rewritten plan, so only it shows the materialized
-- build side; a plain `EXPLAIN` of the same query prints the plain distributed plan.
-- SQLNESS PROTOCOL MYSQL
SET experimental_dist_join = true;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (SeqScan:.*) SeqScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE VERBOSE SELECT p.p_id, p.p_key, p.p_val, b.b_id, b.b_key, b.b_val
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
ORDER BY p.p_val, p.p_id, b.b_val, b.b_id;

-- The rewritten plan returns the same rows as the plain one.
-- SQLNESS PROTOCOL MYSQL
SELECT p.p_id, p.p_key, p.p_val, b.b_id, b.b_key, b.b_val
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
ORDER BY p.p_val, p.p_id, b.b_val, b.b_id;

-- The two sides share the column name `ts`, and the sort below pushes a dynamic filter on
-- `b.ts` down. The broadcast stage publishes no remote dynamic filter, so no bound of `b.ts`
-- can be resolved to the `ts` of the probe side and drop the rows that join here.
-- SQLNESS PROTOCOL MYSQL
SELECT p.p_id, b.b_id, b.ts
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
ORDER BY b.ts DESC, p.p_id, b.b_id
LIMIT 5;

-- A volatile build side: the build rows carry `random()`, which a second evaluation of the scan
-- cannot reproduce. Materializing the build side on the frontend evaluates that scan exactly once
-- and ships the rows it produced to the probe regions, which is what makes the volatile value
-- safe here, so the rewrite has to apply to this shape as well. `random()` is never NULL, so
-- `b_noise_present` is always true and both statements stay deterministic.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (SeqScan:.*) SeqScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE VERBOSE SELECT p.p_id, p.p_key, p.p_val, b.b_id, b.b_key, b.b_val,
       b.b_noise IS NOT NULL AS b_noise_present
FROM dist_join_probe p INNER JOIN
     (SELECT b_id, b_key, b_val, random() AS b_noise FROM dist_join_build) b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
ORDER BY p.p_val, p.p_id, b.b_val, b.b_id;

-- The rewritten volatile join returns the same rows as the plain one.
-- SQLNESS PROTOCOL MYSQL
SELECT p.p_id, p.p_key, p.p_val, b.b_id, b.b_key, b.b_val,
       b.b_noise IS NOT NULL AS b_noise_present
FROM dist_join_probe p INNER JOIN
     (SELECT b_id, b_key, b_val, random() AS b_noise FROM dist_join_build) b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
ORDER BY p.p_val, p.p_id, b.b_val, b.b_id;

-- A build row reaches the query once per probe region that joins it, so a value the regions
-- receive from the frontend is the same in all of them and a value a region computes for itself
-- is not. The probe row below joins the two build rows of key 10 from the second probe region:
-- the probe rows `p_id` 2 and 6 belong to the region `p_id < 100`, `p_id` 101 belongs to the
-- region `100 <= p_id < 200` (the partitioning of the table above, not a runtime placement), and
-- the probe predicate keeps all three. The two build rows of key 10 therefore arrive from both
-- regions, and `COUNT(DISTINCT b_noise)` of each stays 1 exactly when the regions join the same
-- materialized value: two independent `random()` calls collide with probability zero.
-- SQLNESS PROTOCOL MYSQL
INSERT INTO dist_join_probe (p_id, p_key, p_val, p_pad, ts) VALUES
    (101, 10, 600, '', 1008);

-- The aggregate runs on the frontend over the rows of both probe regions, and the rewritten plan
-- keeps one `MaterializeExec` for the build side: two probe regions read it, so the count below
-- is a statement about a shared value, not about a single evaluation.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (SeqScan:.*) SeqScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE VERBOSE SELECT b.b_id, COUNT(*) AS probe_rows,
       COUNT(DISTINCT b.b_noise) AS distinct_noise
FROM dist_join_probe p INNER JOIN
     (SELECT b_id, b_key, b_val, random() AS b_noise FROM dist_join_build) b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
GROUP BY b.b_id
ORDER BY b.b_id;

-- Every matching probe row arrives, and the rows of one build row carry the same `b_noise` in
-- both probe regions: `probe_rows` counts the probe rows that joined the build row - two in the
-- first probe region and one in the second - and `distinct_noise` stays 1 for each of them.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_id, COUNT(*) AS probe_rows, COUNT(DISTINCT b.b_noise) AS distinct_noise
FROM dist_join_probe p INNER JOIN
     (SELECT b_id, b_key, b_val, random() AS b_noise FROM dist_join_build) b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
GROUP BY b.b_id
ORDER BY b.b_id;



-- A left outer join keeps the rows of the probe table, i.e. of the side the regions hold, so the
-- build table is the side that is materialized and broadcast. The probe rows of key 30 and of the
-- NULL key have no build partner: the region that holds them null-extends them exactly once,
-- while no row of the build table is appended once per region.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (SeqScan:.*) SeqScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE VERBOSE SELECT p.p_id, p.p_key, p.p_val, b.b_id, b.b_key, b.b_val
FROM dist_join_probe p LEFT JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
ORDER BY p.p_val, p.p_id, b.b_val, b.b_id;

-- The rewritten left outer join returns every probe row of the query once.
-- SQLNESS PROTOCOL MYSQL
SELECT p.p_id, p.p_key, p.p_val, b.b_id, b.b_key, b.b_val
FROM dist_join_probe p LEFT JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
ORDER BY p.p_val, p.p_id, b.b_val, b.b_id;

-- A right outer join keeps the rows of its right side, so the probe table has to be that side and
-- the small build table the left, materialized one. The result is the mirror image of the left
-- outer join above: the same probe rows once, with the unmatched ones null-extended on the build
-- side.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (SeqScan:.*) SeqScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE VERBOSE SELECT p.p_id, p.p_key, p.p_val, b.b_id, b.b_key, b.b_val
FROM dist_join_build b RIGHT JOIN dist_join_probe p
ON b.b_key = p.p_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
ORDER BY p.p_val, p.p_id, b.b_val, b.b_id;

-- The rewritten right outer join returns the rows of the plain right outer join.
-- SQLNESS PROTOCOL MYSQL
SELECT p.p_id, p.p_key, p.p_val, b.b_id, b.b_key, b.b_val
FROM dist_join_build b RIGHT JOIN dist_join_probe p
ON b.b_key = p.p_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200
ORDER BY p.p_val, p.p_id, b.b_val, b.b_id;

-- The group of key 10 below is unbalanced across the two probe regions and spans both of them:
-- the probe rows `p_id` 2 and 6 are in the region `p_id < 100` and join both build rows of key
-- 10 (601, 602 and 701, 702), while `p_id` 101 is in the region `100 <= p_id < 200` and joins the
-- same two build rows (601, 602). The six values sum to 3809, so AVG(p.p_val + b.b_val) is
-- 3809/6 = 634.8333333333334; averaging the two region averages instead would give 626.5.
--
-- Without the session opt-in the join runs on the frontend and the aggregate runs above it.
-- SQLNESS PROTOCOL MYSQL
SET experimental_dist_join = false;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (SeqScan:.*) SeqScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE VERBOSE SELECT b.b_key, AVG(p.p_val + b.b_val) AS avg_val
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, AVG(p.p_val + b.b_val) AS avg_val
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- Casting the naive 1002 ms probe timestamp to `Timestamp(ns, +08:00)` keeps its wall clock, so
-- `avg_hour` is 0 and the raw value is -28798998000000 ns rather than 1002000000 ns.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, AVG(p.p_val + b.b_val) AS avg_val, AVG(date_part('hour', p.ts_tz)) AS avg_hour,
       MIN(arrow_cast(p.ts_tz, 'Int64')) AS min_ns
FROM (SELECT p_id, p_key, p_val, arrow_cast(ts, 'Timestamp(Nanosecond, Some("+08:00"))') AS ts_tz FROM dist_join_probe) p
INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- The minimum probe timestamp of the group below is 1002 ms, and shifting it by 2^32 seconds
-- yields 2106-02-07 06:28:17.002. The interval seconds exceed the i32 seconds field of the
-- Substrait producer, so the aggregate must stay above the broadcast stage instead of letting
-- the regions narrow the interval and return a different timestamp.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, MIN(p.ts + INTERVAL '4294967296' SECOND) AS shifted_ts
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- With the opt-in the join is broadcast and the partial state aggregate runs in the regions
-- above the join, while the merge aggregate runs on the frontend over the state of both probe
-- regions: AVG is a steppable aggregate, so its lower state is absorbed into the remote join
-- template of the `MaterializeBroadcastJoin` stage.
-- SQLNESS PROTOCOL MYSQL
SET experimental_dist_join = true;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (SeqScan:.*) SeqScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE VERBOSE SELECT b.b_key, AVG(p.p_val + b.b_val) AS avg_val
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- The rewritten plan returns the same average as the plain one.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, AVG(p.p_val + b.b_val) AS avg_val
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- The rewritten plan returns the same `avg_val`, `avg_hour`, and `min_ns`: an hour can look
-- right while the raw timestamp value is wrong, so both are projected.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, AVG(p.p_val + b.b_val) AS avg_val, AVG(date_part('hour', p.ts_tz)) AS avg_hour,
       MIN(arrow_cast(p.ts_tz, 'Int64')) AS min_ns
FROM (SELECT p_id, p_key, p_val, arrow_cast(ts, 'Timestamp(Nanosecond, Some("+08:00"))') AS ts_tz FROM dist_join_probe) p
INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- With the opt-in the join still broadcasts but the aggregate stays on the frontend, so the
-- shifted timestamp is computed from the un-narrowed interval.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (partitioning=Hash.*) partitioning=REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (SeqScan:.*) SeqScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE VERBOSE SELECT b.b_key, MIN(p.ts + INTERVAL '4294967296' SECOND) AS shifted_ts
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- The rewritten plan returns the same shifted timestamp as the plain one.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, MIN(p.ts + INTERVAL '4294967296' SECOND) AS shifted_ts
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- The enabled left outer join null-extends the unmatched probe row `p_id` 1 to one NULL-key row
-- and splits the key 10 group into four joined rows in the first probe region and two in the
-- second, so the merged AVG and COUNT are 3809/6 = 634.8333333333334 and 6; the NULL key gives
-- NULL and 1.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, AVG(p.p_val + b.b_val) AS avg_val, COUNT(*) AS joined_rows
FROM dist_join_probe p LEFT JOIN dist_join_build b
ON p.p_key = b.b_key AND p.p_val + b.b_val > 105
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key
ORDER BY b.b_key NULLS LAST;

-- The `arrow_cast` of the literal timestamp below folds to one constant, so every probe row
-- carries the same `ts_tz`; `MIN` reports the timestamp itself, not only an hour that can look
-- right while the raw nanosecond value is wrong.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, AVG(date_part('hour', p.ts_tz)) AS avg_hour, MIN(p.ts_tz) AS min_ts_tz
FROM (SELECT p_id, p_key, p_val,
             arrow_cast('1970-01-01 08:00:01.002', 'Timestamp(Nanosecond, Some("+08:00"))') AS ts_tz
      FROM dist_join_probe) p
INNER JOIN dist_join_build b
ON p.p_key = b.b_key
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- The ordered aggregates sort by `p.p_val + b.b_val` and then `p.p_id`, a total order on the
-- group of key 10, so their results do not depend on the order the two probe regions deliver.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key,
       FIRST_VALUE(p.p_id ORDER BY p.p_val + b.b_val, p.p_id) AS first_id,
       LAST_VALUE(p.p_id ORDER BY p.p_val + b.b_val, p.p_id) AS last_id,
       ARRAY_AGG(p.p_id ORDER BY p.p_val + b.b_val, p.p_id) AS p_ids
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- The inner cast avoids parsing lowercase `utc` as a zone on the naive timestamp, so the test
-- isolates the exact timezone spelling `utc` during transport.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, MIN(arrow_cast(p.ts AT TIME ZONE 'UTC', 'Timestamp(Nanosecond, Some("utc"))')) AS min_utc
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, ARRAY_AGG(p.p_id ORDER BY p.ord, p.p_id) AS p_ids
FROM (SELECT p_id, p_key, p_val AS ord FROM dist_join_probe) p
INNER JOIN dist_join_build b
ON p.p_key = b.b_key
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key,
       AVG((CASE WHEN p.p_val > 650 THEN named_struct('v', p.p_val)
                 ELSE named_struct('v', CAST(0 AS INT)) END)['v'] + b.b_val) AS avg_val
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- Both probe regions contribute to the same group. Their partial states are not
-- interchangeable with the row-wise merger's inputs for these functions.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, ROUND(CORR(p.p_id, p.p_val), 5) AS r,
       APPROX_DISTINCT(p.p_id) AS ids,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY p.p_id) AS p50,
       PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY p.p_id) AS p90
FROM dist_join_probe p INNER JOIN dist_join_build b ON p.p_key = b.b_key
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- The dynamic index keeps the folded list in the plan. Reading the first
-- element on key 1 must retain its +08:00 zone and the full interval seconds.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key,
       AVG(date_part('hour', (make_array(
           arrow_cast('1970-01-01 08:00:01.002', 'Timestamp(Nanosecond, Some("+08:00"))'),
           arrow_cast('1970-01-01 09:00:01.002', 'Timestamp(Nanosecond, Some("+08:00"))')
       ))[b.b_id])) AS avg_hour,
       MIN(p.ts + (make_array(INTERVAL '4294967296' SECOND, INTERVAL '1' SECOND))[b.b_id]) AS shifted_ts
FROM dist_join_probe p INNER JOIN dist_join_build b ON p.p_key = b.b_key
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- The interval belongs to the join itself, so retrying just the join remotely
-- would still truncate its seconds to zero and lose all eight rows.
-- SQLNESS PROTOCOL MYSQL
SELECT COUNT(*) AS matches
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND p.ts + INTERVAL '4294967296' SECOND > b.ts + INTERVAL '1000' SECOND
WHERE p.p_id < 200 AND p.p_key = 10;

-- Decoding the folded struct as {c0: 0} instead of {v: 0} would require an
-- unsupported cast around the remote state function.
-- SQLNESS PROTOCOL MYSQL
SELECT b.b_key, MIN(named_struct('v', CAST(0 AS INT))) AS s
FROM dist_join_probe p INNER JOIN dist_join_build b ON p.p_key = b.b_key
WHERE p.p_id < 200 AND p.p_key = 10
GROUP BY b.b_key;

-- A bare join must pass type coercion even after aggregate pushdown is rejected.
-- SQLNESS PROTOCOL MYSQL
SELECT AVG(p.p_val + b.b_val) AS avg_val
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND (CASE WHEN p.p_val > 650 THEN named_struct('v', p.p_val)
                              ELSE named_struct('v', CAST(0 AS INT)) END)['v'] > b.b_val
WHERE p.p_id < 200 AND p.p_key = 10;

-- The same filter also needs preflight when there is no aggregate to split.
-- SQLNESS PROTOCOL MYSQL
SELECT p.p_id, b.b_id
FROM dist_join_probe p INNER JOIN dist_join_build b
ON p.p_key = b.b_key AND (CASE WHEN p.p_val > 650 THEN named_struct('v', p.p_val)
                              ELSE named_struct('v', CAST(0 AS INT)) END)['v'] > b.b_val
WHERE p.p_id < 200 AND p.p_key = 10
ORDER BY p.p_id, b.b_id;

DROP TABLE dist_join_probe;

DROP TABLE dist_join_build;

DROP TABLE dist_join_gen;
