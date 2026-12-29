-- The current writer creates this table; the older reader never parses this DDL.
CREATE TABLE paths_downgrade (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths = 0, PATHS INDEX WITH (granularity='2'))
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

-- Two inserts and flushes leave two SST files; flushing alone writes no path index.
INSERT INTO paths_downgrade VALUES
    (1, '{"service":{"name":"api"},"status":200}'),
    (2, '{"service":{"name":"worker"},"status":500}'),
    (3, '{"service":{"name":"api"}}'),
    (4, '{"status":200}');
ADMIN FLUSH_TABLE('paths_downgrade');
INSERT INTO paths_downgrade VALUES
    (5, '{}'),
    (6, NULL),
    (7, '{"service":{"name":null}}');
ADMIN FLUSH_TABLE('paths_downgrade');

-- Compaction merges the two files and writes the dedicated path-set blob.
ADMIN COMPACT_TABLE('paths_downgrade', 'swcs', '86400');

-- Persist the writer's physical-index observation because setup output is not compared.
CREATE TABLE paths_writer_check (
    ts TIMESTAMP TIME INDEX,
    path_index_blobs BIGINT
);

INSERT INTO paths_writer_check
SELECT CAST(1 AS TIMESTAMP), CAST(COUNT(*) AS BIGINT)
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'json2_paths_index_downgrade' AND table_name = 'paths_downgrade')
  AND index_type = 'json_path' AND target_type = 'json_path_set';

ADMIN FLUSH_TABLE('paths_writer_check');
