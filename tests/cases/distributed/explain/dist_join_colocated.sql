-- Distinct scan names, different values under the same column name, and duplicate keys
-- at a range cut expose accidental single-region binding and dropped boundary matches.
CREATE TABLE colocated_l (a INT, v INT, ts TIMESTAMP TIME INDEX, PRIMARY KEY(a))
PARTITION ON COLUMNS (a) (a < 10, a >= 10 AND a < 20, a >= 20);
CREATE TABLE colocated_r (b INT, v INT, ts TIMESTAMP TIME INDEX, PRIMARY KEY(b))
PARTITION ON COLUMNS (b) (b < 10, b >= 10 AND b < 20, b >= 20);
INSERT INTO colocated_l VALUES (NULL, 1, 1), (9, 2, 2), (10, 3, 3), (10, 4, 4), (20, 5, 5);
INSERT INTO colocated_r VALUES (NULL, 6, 1), (9, 7, 2), (10, 8, 3), (10, 9, 4), (20, 10, 5);

-- SQLNESS PROTOCOL MYSQL
SET experimental_dist_join = true;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash\(.*) REDACTED
-- SQLNESS REPLACE (peers=\[.*?\]) peers
-- SQLNESS REPLACE (SeqScan:.*) SeqScan
-- SQLNESS REPLACE (UnorderedScan:.*) UnorderedScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE VERBOSE SELECT l.a, l.v AS lv, r.v AS rv FROM colocated_l l JOIN colocated_r r ON l.a = r.b;

-- SQLNESS PROTOCOL MYSQL
SELECT l.a, l.v AS lv, r.v AS rv FROM colocated_l l JOIN colocated_r r ON l.a = r.b ORDER BY 1, 2, 3;

-- SQLNESS PROTOCOL MYSQL
SELECT count(*), sum(l.v), sum(r.v) FROM colocated_l l JOIN colocated_r r ON l.a = r.b WHERE r.b = 10;

-- SQLNESS PROTOCOL MYSQL
SELECT count(*) FROM colocated_l l JOIN colocated_r r ON l.a = r.b WHERE l.a < 10 AND r.b >= 20;

-- SQLNESS PROTOCOL MYSQL
SET experimental_dist_join = false;
DROP TABLE colocated_l;
DROP TABLE colocated_r;
