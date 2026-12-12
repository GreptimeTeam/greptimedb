CREATE TABLE p (ts TIMESTAMP(3) TIME INDEX, k STRING PRIMARY KEY, v BIGINT)
PARTITION ON COLUMNS (k) (k < 'm', k >= 'm')
ENGINE=mito WITH (append_mode='true');

INSERT INTO p VALUES (1,'a',10),(2,'a',NULL),(3,'z',30),(4,'z',40);

ADMIN FLUSH_TABLE('p');

-- IGNORE NULLS keeps the aggregate on the frontend, which needs no column from the scan.
SELECT COUNT(*), FIRST_VALUE(2) IGNORE NULLS FROM p WHERE true;

-- SQLNESS REPLACE (metrics.*) REDACTED
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (UnorderedScan):\s.*?"partition_count":\{[^}]*\},\s $1: REDACTED,
-- SQLNESS REPLACE ,\s"time_range".* REDACTED
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
EXPLAIN ANALYZE SELECT COUNT(*), FIRST_VALUE(2) IGNORE NULLS FROM p WHERE true;

SELECT COUNT(1), FIRST_VALUE(2) IGNORE NULLS FROM p WHERE v >= 30;

-- SQLNESS REPLACE (metrics.*) REDACTED
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (UnorderedScan):\s.*?"partition_count":\{[^}]*\},\s $1: REDACTED,
-- SQLNESS REPLACE ,\s"time_range".* REDACTED
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
EXPLAIN ANALYZE SELECT COUNT(1), FIRST_VALUE(2) IGNORE NULLS FROM p WHERE v >= 30;

SELECT COUNT(*), FIRST_VALUE(2) IGNORE NULLS FROM p WHERE EXISTS (SELECT 1 FROM p WHERE v > 35);

-- Each region now holds two SSTs and a memtable, so at least two column-less
-- batches per region cross MergeScan.
INSERT INTO p VALUES (5,'a',50),(6,'z',60);

ADMIN FLUSH_TABLE('p');

INSERT INTO p VALUES (7,'a',70),(8,'z',80);

SELECT COUNT(*), FIRST_VALUE(2) IGNORE NULLS FROM p WHERE true;

SELECT COUNT(*), FIRST_VALUE(2) IGNORE NULLS FROM p a CROSS JOIN p b WHERE true;

DROP TABLE p;

CREATE TABLE m_phys (ts TIMESTAMP TIME INDEX, v DOUBLE) ENGINE=metric WITH (physical_metric_table='');

CREATE TABLE m_log (ts TIMESTAMP TIME INDEX, v DOUBLE, k STRING PRIMARY KEY) ENGINE=metric WITH (on_physical_table='m_phys');

CREATE TABLE m_other (ts TIMESTAMP TIME INDEX, v DOUBLE, k STRING PRIMARY KEY) ENGINE=metric WITH (on_physical_table='m_phys');

INSERT INTO m_log (ts, v, k) VALUES (1, 10, 'a'), (2, 20, 'z'), (3, 30, 'z');

INSERT INTO m_other (ts, v, k) VALUES (1, 10, 'a');

ADMIN FLUSH_TABLE('m_phys');

-- The logical table's rows are selected by a table id filter the scan adds.
SELECT COUNT(*), FIRST_VALUE(2) IGNORE NULLS FROM m_log WHERE true;

DROP TABLE m_log;

DROP TABLE m_other;

DROP TABLE m_phys;
