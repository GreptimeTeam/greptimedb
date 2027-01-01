-- One fact region is larger than the dimension but the average over four
-- regions is smaller. Only the partition-only query can use the selected price.
CREATE TABLE priced_fact (
    shard INT NOT NULL, k INT NOT NULL, v BIGINT, ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (shard)
) PARTITION ON COLUMNS (shard) (
    shard < 1,
    shard >= 1 AND shard < 2,
    shard >= 2 AND shard < 3,
    shard >= 3
) ENGINE=mito WITH (append_mode = 'true');

CREATE TABLE priced_dim (
    k INT NOT NULL, w BIGINT, ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (k)
) ENGINE=mito WITH (append_mode = 'true');

INSERT INTO priced_fact
SELECT 0, number AS k, (number::BIGINT * 15485863) % 100000007, number AS ts
FROM numbers LIMIT 8192;

INSERT INTO priced_fact VALUES (1, 0, 1, 1), (2, 0, 1, 2), (3, 0, 1, 3);

INSERT INTO priced_dim
SELECT number AS k, (number::BIGINT * 32452843) % 100000007, number AS ts
FROM numbers LIMIT 4096;

ADMIN FLUSH_TABLE('priced_fact');

ADMIN FLUSH_TABLE('priced_dim');

-- Wait for the flushed sizes in the one-second test heartbeat.
-- SQLNESS SLEEP 3s
-- SQLNESS PROTOCOL MYSQL
SET experimental_dist_join = true;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash\(.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (UnorderedScan:.*) UnorderedScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE SELECT count(*), sum(f.v + d.w)
FROM priced_fact f JOIN priced_dim d ON f.k = d.k WHERE f.shard = 0;

-- The same region is selected, but the time window can discard most of it.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash\(.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (UnorderedScan:.*) UnorderedScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE SELECT count(*), sum(f.v + d.w)
FROM priced_fact f JOIN priced_dim d ON f.k = d.k WHERE f.shard = 0 AND f.ts < 128;

-- SQLNESS PROTOCOL MYSQL
SELECT count(*), sum(f.v + d.w)
FROM priced_fact f JOIN priced_dim d ON f.k = d.k WHERE f.shard = 0;

-- SQLNESS PROTOCOL MYSQL
SELECT count(*), sum(f.v + d.w)
FROM priced_fact f JOIN priced_dim d ON f.k = d.k WHERE f.shard = 0 AND f.ts < 128;

-- Selecting a cold pruned region does not broadcast the dimension (the selected
-- probe region is smaller) and does not reverse the orientation either (the
-- build side is priced from the whole fact table), so it keeps the frontend join.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (Hash\(.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (UnorderedScan:.*) UnorderedScan
-- SQLNESS REPLACE (metrics=.*) REDACTED
EXPLAIN ANALYZE SELECT count(*), sum(f.v + d.w)
FROM priced_fact f JOIN priced_dim d ON f.k = d.k WHERE f.shard = 1;

-- SQLNESS PROTOCOL MYSQL
SELECT count(*), sum(f.v + d.w)
FROM priced_fact f JOIN priced_dim d ON f.k = d.k WHERE f.shard = 1;

-- SQLNESS PROTOCOL MYSQL
SET experimental_dist_join = false;

DROP TABLE priced_fact;

DROP TABLE priced_dim;
