CREATE TABLE cache_warmup_demo (
    host STRING PRIMARY KEY,
    ts TIMESTAMP TIME INDEX,
    val DOUBLE
) ENGINE=mito;

INSERT INTO cache_warmup_demo VALUES ('a', 1000, 1.0), ('b', 2000, 2.0);

ADMIN WARMUP_TABLE_CACHE('cache_warmup_demo');

ADMIN FLUSH_TABLE('cache_warmup_demo');

ADMIN WARMUP_TABLE_CACHE('public.cache_warmup_demo', 'start_time=1970-01-01T00:00:01Z,end_time=1970-01-01T00:00:02Z');

ADMIN WARMUP_TABLE_CACHE('cache_warmup_demo', 'start_time=1970-01-01T00:00:00Z');

DROP TABLE cache_warmup_demo;
