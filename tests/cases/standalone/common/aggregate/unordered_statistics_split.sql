CREATE TABLE unordered_statistics_split (
  host STRING PRIMARY KEY,
  ts TIMESTAMP(3) TIME INDEX,
  v BIGINT
) ENGINE=mito WITH (append_mode='true', 'memtable.type'='bulk');

INSERT INTO unordered_statistics_split VALUES ('a', 10000, 1), ('a', 15000, 2), ('a', 20000, 3);
ADMIN FLUSH_TABLE('unordered_statistics_split');

INSERT INTO unordered_statistics_split VALUES ('a', 2000, 4), ('a', 8000, 5);
ADMIN FLUSH_TABLE('unordered_statistics_split');

-- The predicate covers one SST and selects a single row from the other.
SELECT count(*), min(ts), max(ts) FROM unordered_statistics_split;
SELECT count(*), min(ts), max(ts) FROM unordered_statistics_split WHERE ts >= 5000;

-- Both extrema now come from memory. The repeated (host, ts) counts twice.
INSERT INTO unordered_statistics_split VALUES ('a', 1000, 6), ('a', 15000, 7), ('a', 30000, 8);
SELECT count(*) FROM unordered_statistics_split;
SELECT count(*), min(ts), max(ts) FROM unordered_statistics_split;
SELECT count(ts), min(ts), max(ts) FROM unordered_statistics_split WHERE ts >= 5000;

-- Only the second SST contributes, even though the memtable spans the window.
SELECT count(*), min(ts), max(ts) FROM unordered_statistics_split WHERE ts BETWEEN 2000 AND 8000;

SELECT count(*), min(ts), max(ts) FROM unordered_statistics_split WHERE ts >= 11000 AND ts < 14000;

DROP TABLE unordered_statistics_split;
