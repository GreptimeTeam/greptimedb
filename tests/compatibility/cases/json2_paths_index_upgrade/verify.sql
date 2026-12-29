-- This table and its SST were written before PATHS INDEX existed.
SHOW CREATE TABLE paths_legacy;

SELECT ts, j.service.name AS name FROM paths_legacy ORDER BY ts;
SELECT ts FROM paths_legacy WHERE j.service.name = 'api' ORDER BY ts;
SELECT ts FROM paths_legacy WHERE j.service.name IS NOT NULL ORDER BY ts;
SELECT ts FROM paths_legacy WHERE j.service.name IS NULL ORDER BY ts;

-- Same rows and JSON2 layout settings; only the explicit index differs.
CREATE TABLE paths_indexed (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths = 0, PATHS INDEX WITH (granularity='2'))
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

-- Two inserts and flushes leave two SST files for SWCS to merge.
INSERT INTO paths_indexed VALUES
    (1, '{"service":{"name":"api"},"status":200}'),
    (2, '{"service":{"name":"worker"},"status":500}'),
    (3, '{"service":{"name":"api"}}'),
    (4, '{"status":200}');
ADMIN FLUSH_TABLE('paths_indexed');
INSERT INTO paths_indexed VALUES
    (5, '{}'),
    (6, NULL),
    (7, '{"service":{"name":null}}');
ADMIN FLUSH_TABLE('paths_indexed');

-- Flushing alone must not write the path-set blob.
SELECT COUNT(*) AS indexed_path_index_blobs
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'json2_paths_index_upgrade' AND table_name = 'paths_indexed')
  AND index_type = 'json_path' AND target_type = 'json_path_set';

ADMIN COMPACT_TABLE('paths_indexed', 'swcs', '86400');

-- SQLNESS ARG restart=true
SHOW CREATE TABLE paths_indexed;

-- Only the new table should have a dedicated path-set blob.
SELECT COUNT(*) AS legacy_path_index_blobs
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'json2_paths_index_upgrade' AND table_name = 'paths_legacy')
  AND index_type = 'json_path' AND target_type = 'json_path_set';

SELECT COUNT(*) AS indexed_path_index_blobs
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables
                  WHERE table_schema = 'json2_paths_index_upgrade' AND table_name = 'paths_indexed')
  AND index_type = 'json_path' AND target_type = 'json_path_set';

SELECT ts, j.service.name AS name FROM paths_indexed ORDER BY ts;
SELECT ts FROM paths_indexed WHERE j.service.name = 'api' ORDER BY ts;
SELECT ts FROM paths_indexed WHERE j.service.name IS NOT NULL ORDER BY ts;
SELECT ts FROM paths_indexed WHERE j.service.name IS NULL ORDER BY ts;
