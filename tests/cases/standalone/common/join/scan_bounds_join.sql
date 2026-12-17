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
SHOW VARIABLES query.enable_join_scan_bounds;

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
SET query.enable_join_scan_bounds = true;

-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES query.enable_join_scan_bounds;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (peers=.*) peers=REDACTED
-- SQLNESS REPLACE (partitioning=.*) partitioning=REDACTED
EXPLAIN SELECT f.v, d.weight FROM bound_fact f JOIN bound_dim d
ON f.fact_key = d.dim_key WHERE d.ts >= 9000;

-- SQLNESS PROTOCOL MYSQL
SELECT f.v, d.weight FROM bound_fact f JOIN bound_dim d
ON f.fact_key = d.dim_key WHERE d.ts >= 9000 ORDER BY f.v;

-- SQLNESS PROTOCOL MYSQL
SET datafusion.optimizer.join_reordering = false;

-- SQLNESS PROTOCOL MYSQL
SHOW VARIABLES datafusion.optimizer.join_reordering;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (peers=.*) peers=REDACTED
-- SQLNESS REPLACE (partitioning=.*) partitioning=REDACTED
EXPLAIN SELECT f.v, d.weight FROM bound_fact f JOIN bound_dim d
ON f.fact_key = d.dim_key WHERE d.ts >= 9000;

-- SQLNESS PROTOCOL MYSQL
SET datafusion.optimizer.join_reordering = true;

-- SQLNESS PROTOCOL MYSQL
SET query.enable_join_scan_bounds = false;

DROP TABLE bound_fact;

DROP TABLE bound_dim;
