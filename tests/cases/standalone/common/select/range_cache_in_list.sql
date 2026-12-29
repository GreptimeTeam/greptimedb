CREATE TABLE range_cache_in_list (
    host STRING,
    label STRING,
    ts TIMESTAMP TIME INDEX,
    PRIMARY KEY (host)
);

INSERT INTO range_cache_in_list VALUES ('a', 'a', 1000), ('c', 'c', 2000), ('m', 'm', 3000);

ADMIN FLUSH_TABLE('range_cache_in_list');

-- The two lists display identically. Keep four entries so the IN survives optimization.
SELECT * FROM range_cache_in_list
WHERE host >= 'a' AND label IN ('a"), Utf8("b', 'c', 'm', 'k')
ORDER BY ts;

SELECT * FROM range_cache_in_list
WHERE host >= 'a' AND label IN ('a', 'b"), Utf8("c', 'm', 'k')
ORDER BY ts;

-- A tag-only predicate can be served directly from the scan.
SELECT * FROM range_cache_in_list
WHERE host IN ('a")), Dictionary(UInt32, Utf8("b', 'c', 'm', 'k')
ORDER BY ts;

SELECT * FROM range_cache_in_list
WHERE host IN ('a', 'b")), Dictionary(UInt32, Utf8("c', 'm', 'k')
ORDER BY ts;

DROP TABLE range_cache_in_list;
