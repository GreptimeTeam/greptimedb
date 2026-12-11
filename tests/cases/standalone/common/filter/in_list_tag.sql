-- Tag `IN` list lower to an `InList` scan filter.
--
-- The lists below hold four or more values on purpose: DataFusion rewrites an
-- `IN` list of up to three items into `OR`, so a shorter list never reaches the
-- `InList` path this case covers. The plan must push the list into the scan
-- instead of leaving a `FilterExec` above it, and the rows must stay correct,
-- including a `NULL` value that an `IN` never matches.

CREATE TABLE in_list_tag (
  host STRING PRIMARY KEY,
  ts TIMESTAMP(9) TIME INDEX,
  v INTEGER,
);

INSERT INTO in_list_tag VALUES
    ('host1', 0, 1),
    ('host2', 1000000000, 2),
    ('host3', 2000000000, 3),
    ('host4', 3000000000, 4),
    ('host5', 4000000000, 5),
    ('host6', 5000000000, 6);

-- Five values, four of them present: the list stays an `InList` and is pushed
-- into the scan, so the plan carries no `FilterExec` for it.
-- SQLNESS REPLACE (RoundRobinBatch.*) REDACTED
-- SQLNESS REPLACE (peers.*) REDACTED
-- SQLNESS REPLACE (Hash.*) REDACTED
-- SQLNESS REPLACE (RepartitionExec:.*) RepartitionExec: REDACTED
EXPLAIN SELECT host, v FROM in_list_tag
WHERE host IN ('host1', 'host2', 'host3', 'host4', 'host9')
ORDER BY host;

SELECT host, v FROM in_list_tag
WHERE host IN ('host1', 'host2', 'host3', 'host4', 'host9')
ORDER BY host;

SELECT count(*) FROM in_list_tag
WHERE host IN ('host1', 'host2', 'host3', 'host5', 'host6', 'host9');

-- The same list against a nullable string column: the `NULL` row matches no
-- member and is excluded, while every listed value is returned.
CREATE TABLE in_list_nullable (
  ts TIMESTAMP(9) TIME INDEX,
  label STRING NULL,
  v INTEGER,
);

INSERT INTO in_list_nullable VALUES
    (0, 'tag1', 1),
    (1000000000, 'tag2', 2),
    (2000000000, NULL, 3),
    (3000000000, 'tag3', 4);

SELECT label, v FROM in_list_nullable
WHERE label IN ('tag1', 'tag2', 'tag4', 'tag5')
ORDER BY v;

DROP TABLE in_list_tag;
DROP TABLE in_list_nullable;
