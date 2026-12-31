-- Both tables have four rows. Only the second dimension SST survives the time predicate.
CREATE TABLE bound_fact (fact_key STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, v BIGINT)
ENGINE=mito WITH (append_mode = 'true');

CREATE TABLE bound_dim (dim_key STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, weight BIGINT)
ENGINE=mito WITH (append_mode = 'true');

INSERT INTO bound_fact VALUES ('a', 1000, 10), ('b', 1001, 20), ('b', 1002, 30), ('c', 1003, 40);

ADMIN FLUSH_TABLE('bound_fact');

INSERT INTO bound_dim VALUES ('a', 1000, 1), ('b', 1001, 2), ('c', 1002, 3);

ADMIN FLUSH_TABLE('bound_dim');

INSERT INTO bound_dim VALUES ('b', 9000, 7);

ADMIN FLUSH_TABLE('bound_dim');

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 4;

-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES query.experimental_enable_join_scan_bounds;

-- The default plan keeps the original build input.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (peers=.*) peers=REDACTED
-- SQLNESS REPLACE (partitioning=.*) partitioning=REDACTED
EXPLAIN SELECT f.v, d.weight FROM bound_fact f JOIN bound_dim d
ON f.fact_key = d.dim_key WHERE d.ts >= 9000;

-- SQLNESS PROTOCOL MYSQL
SELECT f.v, d.weight FROM bound_fact f JOIN bound_dim d
ON f.fact_key = d.dim_key WHERE d.ts >= 9000 ORDER BY f.v;

-- SQLNESS PROTOCOL MYSQL
SET query.experimental_enable_join_scan_bounds = true;

-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES query.experimental_enable_join_scan_bounds;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (peers=.*) peers=REDACTED
-- SQLNESS REPLACE (partitioning=.*) partitioning=REDACTED
EXPLAIN SELECT f.v, d.weight FROM bound_fact f JOIN bound_dim d
ON f.fact_key = d.dim_key WHERE d.ts >= 9000;

-- SQLNESS PROTOCOL MYSQL
SELECT f.v, d.weight FROM bound_fact f JOIN bound_dim d
ON f.fact_key = d.dim_key WHERE d.ts >= 9000 ORDER BY f.v;

-- Altering the smaller right table changes its schema version metadata (`greptime:version`).
-- Swapping an unprojected `SELECT *` join must preserve the original join schema metadata.
CREATE TABLE bound_ver_l (lk STRING PRIMARY KEY, lts TIMESTAMP TIME INDEX, lv BIGINT)
ENGINE=mito WITH (append_mode = 'true');

CREATE TABLE bound_ver_r (rk STRING PRIMARY KEY, rts TIMESTAMP TIME INDEX, rw BIGINT)
ENGINE=mito WITH (append_mode = 'true');

INSERT INTO bound_ver_l VALUES ('a', 1000, 10), ('b', 1001, 20), ('b', 1002, 30), ('c', 1003, 40);

ADMIN FLUSH_TABLE('bound_ver_l');

INSERT INTO bound_ver_r VALUES ('a', 1000, 1), ('b', 1001, 2), ('c', 1002, 3);

ADMIN FLUSH_TABLE('bound_ver_r');

INSERT INTO bound_ver_r VALUES ('b', 9000, 7);

ADMIN FLUSH_TABLE('bound_ver_r');

ALTER TABLE bound_ver_r ADD COLUMN extra BIGINT;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (peers=.*) peers=REDACTED
-- SQLNESS REPLACE (partitioning=.*) partitioning=REDACTED
EXPLAIN SELECT * FROM bound_ver_l JOIN bound_ver_r
ON lk = rk WHERE rts >= 9000;

-- SQLNESS PROTOCOL MYSQL
SELECT * FROM bound_ver_l JOIN bound_ver_r
ON lk = rk WHERE rts >= 9000 ORDER BY lv;

-- Swapping an unequal-version `COUNT(*)` join must preserve the empty embedded join projection.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (peers=.*) peers=REDACTED
-- SQLNESS REPLACE (partitioning=.*) partitioning=REDACTED
EXPLAIN SELECT COUNT(*) FROM bound_ver_l JOIN bound_ver_r
ON lk = rk WHERE rts >= 9000;

-- SQLNESS PROTOCOL MYSQL
SELECT COUNT(*) FROM bound_ver_l JOIN bound_ver_r
ON lk = rk WHERE rts >= 9000;

-- A larger TopK limit above the CollectLeft threshold stays Partitioned and still reorders.
-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (peers=.*) peers=REDACTED
-- SQLNESS REPLACE (partitioning=.*) partitioning=REDACTED
EXPLAIN SELECT f.v, d.weight
FROM bound_fact f
RIGHT JOIN (
    SELECT dim_key, ts, weight
    FROM bound_dim
    WHERE ts >= 9000
    ORDER BY ts ASC
    LIMIT 200000
) d ON f.fact_key = d.dim_key;

-- SQLNESS PROTOCOL MYSQL
SELECT f.v, d.weight
FROM bound_fact f
RIGHT JOIN (
    SELECT dim_key, ts, weight
    FROM bound_dim
    WHERE ts >= 9000
    ORDER BY ts ASC
    LIMIT 200000
) d ON f.fact_key = d.dim_key
ORDER BY f.v;

-- SQLNESS PROTOCOL MYSQL
SET query.experimental_enable_join_scan_bounds = false;

DROP TABLE bound_ver_l;

DROP TABLE bound_ver_r;

DROP TABLE bound_fact;

DROP TABLE bound_dim;
