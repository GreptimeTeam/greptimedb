-- A five-value tag `IN` stays one scan filter (no `FilterExec` above the stage 1 scan),
-- never matches a `NULL` tag, and sees those `NULL`s on both sides of the flush.

CREATE TABLE in_list_tag (
  host STRING,
  ts TIMESTAMP(9) TIME INDEX,
  v INTEGER,
  PRIMARY KEY (host)
);

INSERT INTO in_list_tag (host, ts, v) VALUES
    ('host1', 0, 1),
    ('host2', 1000000000, 2),
    ('host9', 2000000000, 3),
    (NULL, 3000000000, 4);

ADMIN flush_table('in_list_tag');

INSERT INTO in_list_tag (host, ts, v) VALUES
    ('host3', 0, 5),
    ('host10', 1000000000, 6),
    (NULL, 2000000000, 7);

SELECT host, v FROM in_list_tag
WHERE host IN ('host1', 'host2', 'host3', 'host4', 'host5')
ORDER BY v;

SELECT host, v FROM in_list_tag
WHERE host IS NULL
ORDER BY v;

-- SQLNESS REPLACE (metrics.*) REDACTED
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (-+) -
-- SQLNESS REPLACE (\s\s+) _
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE region=\d+\(\d+,\s+\d+\) region=REDACTED
-- SQLNESS REPLACE \\?"(dyn_filters|time_range|file_summary|max_part_range)\\?":.* "$1":REDACTED
EXPLAIN ANALYZE SELECT host, v FROM in_list_tag
WHERE host IN ('host1', 'host2', 'host3', 'host4', 'host5');

DROP TABLE in_list_tag;
