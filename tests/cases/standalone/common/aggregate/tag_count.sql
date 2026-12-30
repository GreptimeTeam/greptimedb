CREATE TABLE tag_count (
    host STRING, ts TIMESTAMP TIME INDEX, PRIMARY KEY (host)
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO tag_count VALUES ('λ', 1), (NULL, 2), ('λ', 3);
ADMIN FLUSH_TABLE('tag_count');

INSERT INTO tag_count VALUES ('', 4), ('λ', 5), (NULL, 6);
ADMIN FLUSH_TABLE('tag_count');

-- Keep the partial aggregate directly above the two flushed ranges.
-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 2;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (?m)^\|.*dictionary_count_groups:\s*2\b.*$ Two counted row groups
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT host, count(*) FROM tag_count GROUP BY host;

-- SQLNESS PROTOCOL MYSQL
SELECT host IS NULL AS is_null, host, n FROM (
    SELECT host, count(*) AS n FROM tag_count GROUP BY host
) ORDER BY host NULLS LAST;

-- A nullable argument must exclude NULL rows.
-- SQLNESS PROTOCOL MYSQL
SELECT host, count(host) FROM tag_count GROUP BY host ORDER BY host NULLS LAST;

-- SQLNESS PROTOCOL MYSQL
SELECT host, count(*) FROM tag_count WHERE ts > 2 GROUP BY host ORDER BY host NULLS LAST;

-- An unflushed range must contribute to the same groups as the SSTs.
INSERT INTO tag_count VALUES ('λ', 300), (NULL, 301);

-- SQLNESS PROTOCOL MYSQL
SELECT host IS NULL AS is_null, host, count(*) AS n FROM tag_count
GROUP BY host ORDER BY host NULLS LAST;

-- The third SST exceeds the dictionary limit and shares two groups with the first two.
INSERT INTO tag_count SELECT CAST(number AS STRING), number + 10 FROM numbers LIMIT 256;
ADMIN FLUSH_TABLE('tag_count');

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 3;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (?m)^\|.*dictionary_count_groups:\s*2\b.*$ Two counted row groups
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT host, count(*) FROM tag_count GROUP BY host;

-- SQLNESS PROTOCOL MYSQL
SELECT n, count(*) AS groups_at_count FROM (
    SELECT host, count(*) AS n FROM tag_count GROUP BY host
) GROUP BY n ORDER BY n;

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 4;

DROP TABLE tag_count;
