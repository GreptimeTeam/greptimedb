DESC TABLE information_schema.node_caches;

DESC TABLE information_schema.ssts_cache;

CREATE TABLE cache_inspect_demo (
    host STRING PRIMARY KEY,
    ts TIMESTAMP TIME INDEX,
    val DOUBLE
) ENGINE=mito;

INSERT INTO cache_inspect_demo VALUES ('a', 1000, 1.0), ('b', 2000, 2.0);

ADMIN FLUSH_TABLE('cache_inspect_demo');

SELECT file_format, min_ts, max_ts, cached_size <= file_size AS data_valid,
       cached_index_size <= index_file_size AS index_valid
FROM information_schema.ssts_cache
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'public' AND table_name = 'cache_inspect_demo')
  AND max_ts >= '1970-01-01T00:00:02Z'
  AND min_ts < '1970-01-01T00:00:02Z';

SELECT count(*) FROM information_schema.ssts_cache WHERE region_id = 18446744073709551615;

SELECT count(*) FROM information_schema.node_caches WHERE cache_name = 'sst_meta' AND node_id = 18446744073709551615;

DROP TABLE cache_inspect_demo;
