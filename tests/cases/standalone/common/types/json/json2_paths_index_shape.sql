-- PATHS INDEX is a JSON2 option, independent of the service.name hint.
CREATE TABLE json2_paths_shape (
    ts TIMESTAMP TIME INDEX,
    attrs JSON2 (max_auto_expanded_paths = 0, service.name STRING, PATHS INDEX WITH (granularity = '2'))
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');
SHOW CREATE TABLE json2_paths_shape;

-- Match the column declaration rendered by SHOW CREATE.
CREATE TABLE json2_paths_shape_roundtrip (
    "ts" TIMESTAMP(3) NOT NULL,
    "attrs" JSON2 (max_auto_expanded_paths = 0, "service"."name" STRING, PATHS INDEX WITH (granularity = '2')) NULL,
    TIME INDEX ("ts")
) ENGINE=mito WITH ('append_mode' = 'true', 'sst_format' = 'flat');
SHOW CREATE TABLE json2_paths_shape_roundtrip;
CREATE TABLE json2_paths_shape_like LIKE json2_paths_shape;
SHOW CREATE TABLE json2_paths_shape_like;
CREATE TABLE json2_paths_plain (
    ts TIMESTAMP TIME INDEX,
    attrs JSON2 (max_auto_expanded_paths = 0, service.name STRING)
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');
SHOW CREATE TABLE json2_paths_plain;
-- Each indexed table has its own JSON_PATH row; the control has none.
SELECT table_name, column_name, index_name, index_type, greptime_index_type
FROM information_schema.statistics
WHERE table_schema = 'public' AND column_name = 'attrs'
  AND table_name IN ('json2_paths_shape', 'json2_paths_shape_roundtrip', 'json2_paths_shape_like', 'json2_paths_plain')
ORDER BY table_name, index_name;
-- The old experimental backend spelling must not be accepted.
CREATE TABLE json2_paths_old_syntax (
    ts TIMESTAMP TIME INDEX,
    attrs JSON2 (max_auto_expanded_paths = 0, service.name STRING) PATH INDEX USING BLOOM
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');
-- With two rows per segment, rows 3-4 are missing site.name entirely.
-- Row 4 contains JSON null, row 5 is SQL NULL, and row 8 has site.name JSON null.
-- Insert and flush two independent batches, so SWCS has two SST files to merge.
INSERT INTO json2_paths_shape VALUES
    (1, '{"service":{"name":"api"},"site":{"name":"east"}}'),
    (2, '{"service":{"name":"worker"},"site":{"name":"west"}}'),
    (3, '{"service":{"name":"api"},"other":"absent"}'),
    (4, '{"service":{"name":null},"other":"null"}');
ADMIN FLUSH_TABLE('json2_paths_shape');
INSERT INTO json2_paths_shape VALUES
    (5, NULL),
    (6, '{"service":{"name":"worker"},"site":{"name":"east"}}'),
    (7, '{"service":{"name":"api"},"site":{"name":"east"}}'),
    (8, '{"site":{"name":null}}');

-- Probe both hinted and unhinted paths from memtable and SST.
SELECT ts, attrs, json_get(attrs, '$.service.name', NULL::STRING) AS service,
       json_get(attrs, '$.site.name', NULL::STRING) AS site
FROM json2_paths_shape ORDER BY ts;
SELECT ts FROM json2_paths_shape WHERE json_get(attrs, '$.site.name', NULL::STRING) = 'east' ORDER BY ts;
SELECT ts FROM json2_paths_shape WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.003' AND ts <= TIMESTAMP '1970-01-01 00:00:00.006' AND json_get(attrs, '$.site.name', NULL::STRING) = 'east' ORDER BY ts;
SELECT ts FROM json2_paths_shape WHERE json_get(attrs, '$.service.name', NULL::STRING) = 'api' ORDER BY ts;

ADMIN FLUSH_TABLE('json2_paths_shape');

-- Flushing alone must not write the path-set blob; the two flushes leave two files.
SELECT COUNT(*) AS path_index_blobs
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'json2_paths_shape')
  AND index_type = 'json_path';
SELECT COUNT(*) AS sst_files, SUM(num_rows) AS rows
FROM information_schema.ssts_manifest
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'json2_paths_shape')
  AND visible = true;

SELECT ts, attrs, json_get(attrs, '$.service.name', NULL::STRING) AS service,
       json_get(attrs, '$.site.name', NULL::STRING) AS site
FROM json2_paths_shape ORDER BY ts;
SELECT ts FROM json2_paths_shape WHERE json_get(attrs, '$.site.name', NULL::STRING) = 'east' ORDER BY ts;
SELECT ts FROM json2_paths_shape WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.003' AND ts <= TIMESTAMP '1970-01-01 00:00:00.006' AND json_get(attrs, '$.site.name', NULL::STRING) = 'east' ORDER BY ts;
SELECT ts FROM json2_paths_shape WHERE json_get(attrs, '$.service.name', NULL::STRING) = 'api' ORDER BY ts;

ADMIN COMPACT_TABLE('json2_paths_shape', 'swcs', '86400');

-- Compaction merges the two files and writes one dedicated path-set blob.
SELECT COUNT(*) AS path_index_blobs
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'json2_paths_shape')
  AND index_type = 'json_path';
SELECT COUNT(*) AS sst_files, SUM(num_rows) AS rows
FROM information_schema.ssts_manifest
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'json2_paths_shape')
  AND visible = true;

SELECT ts, attrs, json_get(attrs, '$.service.name', NULL::STRING) AS service,
       json_get(attrs, '$.site.name', NULL::STRING) AS site
FROM json2_paths_shape ORDER BY ts;
SELECT ts FROM json2_paths_shape WHERE json_get(attrs, '$.site.name', NULL::STRING) = 'east' ORDER BY ts;
SELECT ts FROM json2_paths_shape WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.003' AND ts <= TIMESTAMP '1970-01-01 00:00:00.006' AND json_get(attrs, '$.site.name', NULL::STRING) = 'east' ORDER BY ts;
SELECT ts FROM json2_paths_shape WHERE json_get(attrs, '$.service.name', NULL::STRING) = 'api' ORDER BY ts;

-- Verify the dedicated blob and its header, not just the presence of an index file.
SELECT index_type, target_type, blob_size > 0 AS nonempty, meta_json
FROM information_schema.ssts_index_meta
WHERE table_id = (SELECT table_id FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'json2_paths_shape')
  AND index_type = 'json_path';

-- Insert the same rows independently into the no-index control.
INSERT INTO json2_paths_plain VALUES
    (1, '{"service":{"name":"api"},"site":{"name":"east"}}'), (2, '{"service":{"name":"worker"},"site":{"name":"west"}}'),
    (3, '{"service":{"name":"api"},"other":"absent"}'), (4, '{"service":{"name":null},"other":"null"}'),
    (5, NULL), (6, '{"service":{"name":"worker"},"site":{"name":"east"}}'),
    (7, '{"service":{"name":"api"},"site":{"name":"east"}}'), (8, '{"site":{"name":null}}');
ADMIN FLUSH_TABLE('json2_paths_plain');
SELECT ts FROM json2_paths_plain WHERE json_get(attrs, '$.site.name', NULL::STRING) = 'east' ORDER BY ts;
SELECT ts FROM json2_paths_plain WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.003' AND ts <= TIMESTAMP '1970-01-01 00:00:00.006' AND json_get(attrs, '$.site.name', NULL::STRING) = 'east' ORDER BY ts;
SELECT ts FROM json2_paths_plain WHERE json_get(attrs, '$.service.name', NULL::STRING) = 'api' ORDER BY ts;
DROP TABLE json2_paths_plain;
DROP TABLE json2_paths_shape_like;
DROP TABLE json2_paths_shape_roundtrip;
DROP TABLE json2_paths_shape;
