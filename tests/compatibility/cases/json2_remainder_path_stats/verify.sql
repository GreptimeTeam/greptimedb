-- Both old SSTs were written with every dynamic path in the JSON2 remainder and
-- without per-row-group path statistics in the file footer.
SELECT ts, host, j
FROM t_json2_remainder_path_stats
ORDER BY ts;

SELECT ts, host
FROM t_json2_remainder_path_stats
WHERE j.region = 'eu'
ORDER BY ts;

SELECT ts, host
FROM t_json2_remainder_path_stats
WHERE j.profile.city = 'Berlin'
ORDER BY ts;

SELECT ts, host
FROM t_json2_remainder_path_stats
WHERE j.level::BIGINT = 20
ORDER BY ts;

-- Missing paths read as NULL without dropping rows; absent values match nothing.
SELECT ts, host, j.profile.city AS city, j.profile.country AS country
FROM t_json2_remainder_path_stats
ORDER BY ts;

SELECT ts, host
FROM t_json2_remainder_path_stats
WHERE j.profile.city = 'Atlantis'
ORDER BY ts;

-- Scan SSTs that carry path statistics together with the old ones.
INSERT INTO t_json2_remainder_path_stats VALUES
    ('2026-08-17 00:05:00+0000', 'host_f', '{"region": "eu", "level": 60, "profile": {"city": "Oslo"}}'),
    ('2026-08-17 00:06:00+0000', 'host_g', '{"level": 70}');

ADMIN FLUSH_TABLE('t_json2_remainder_path_stats');

SELECT count(*) AS total FROM t_json2_remainder_path_stats;

SELECT ts, host
FROM t_json2_remainder_path_stats
WHERE j.region = 'eu'
ORDER BY ts;

SELECT ts, host
FROM t_json2_remainder_path_stats
WHERE j.profile.city = 'Berlin'
ORDER BY ts;
