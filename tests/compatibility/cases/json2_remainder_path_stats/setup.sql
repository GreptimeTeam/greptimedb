-- Automatic path expansion is disabled, so every dynamic path is stored in the
-- JSON2 remainder and no path is a materialized column.
CREATE TABLE t_json2_remainder_path_stats (
    ts TIMESTAMP TIME INDEX,
    host STRING,
    j JSON2(max_auto_expanded_paths = 0)
) WITH (
    'append_mode' = 'true'
);

INSERT INTO t_json2_remainder_path_stats VALUES
    ('2026-08-17 00:00:00+0000', 'host_a', '{"region": "eu", "level": 10, "profile": {"city": "Paris"}}'),
    ('2026-08-17 00:01:00+0000', 'host_b', '{"region": "us", "level": 20, "profile": {"city": "Berlin"}}'),
    ('2026-08-17 00:02:00+0000', 'host_c', '{"region": "eu", "level": 30}');

ADMIN FLUSH_TABLE('t_json2_remainder_path_stats');

-- The second SST also holds rows that omit the queried paths entirely.
INSERT INTO t_json2_remainder_path_stats VALUES
    ('2026-08-17 00:03:00+0000', 'host_d', '{"region": "us", "level": 40, "profile": {"city": "Tokyo"}}'),
    ('2026-08-17 00:04:00+0000', 'host_e', '{"level": 50}');

ADMIN FLUSH_TABLE('t_json2_remainder_path_stats');
