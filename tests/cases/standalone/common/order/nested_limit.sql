-- An inner ORDER BY .. LIMIT keeps its rows across all partitions, not per partition.
-- Two flushed SSTs give the scan two partitions.
CREATE TABLE topn_repro (ts TIMESTAMP TIME INDEX, v BIGINT);

INSERT INTO topn_repro VALUES (0, 0), (1000, 1), (2000, 2), (3000, 3), (4000, 4);

ADMIN FLUSH_TABLE('topn_repro');

INSERT INTO topn_repro VALUES (100000, 100), (101000, 101), (102000, 102), (103000, 103), (104000, 104);

ADMIN FLUSH_TABLE('topn_repro');

SELECT ts, v FROM (SELECT ts, v FROM topn_repro ORDER BY ts DESC LIMIT 2) ORDER BY ts;

WITH latest AS (SELECT ts, v FROM topn_repro ORDER BY ts DESC LIMIT 2) SELECT count(*), sum(v) FROM latest;

SELECT * FROM (SELECT v, count(*) c FROM topn_repro GROUP BY v ORDER BY v DESC LIMIT 2) ORDER BY v;

SELECT v FROM (SELECT v FROM topn_repro UNION ALL SELECT v FROM topn_repro ORDER BY v DESC LIMIT 3) ORDER BY v;

DROP TABLE topn_repro;
