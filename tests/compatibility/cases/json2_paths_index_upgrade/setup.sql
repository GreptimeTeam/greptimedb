CREATE TABLE paths_legacy (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths = 0)
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO paths_legacy VALUES
    (1, '{"service":{"name":"api"},"status":200}'),
    (2, '{"service":{"name":"worker"},"status":500}'),
    (3, '{"service":{"name":"api"}}'),
    (4, '{"status":200}'),
    (5, '{}'),
    (6, NULL),
    (7, '{"service":{"name":null}}');

ADMIN FLUSH_TABLE('paths_legacy');
