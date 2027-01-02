CREATE TABLE join_time_bounds_probe (
  k STRING,
  ts TIMESTAMP(3) TIME INDEX,
  PRIMARY KEY (k)
);

CREATE TABLE join_time_bounds_history (
  k STRING,
  version_tag STRING,
  ts TIMESTAMP(3) TIME INDEX,
  PRIMARY KEY (k, version_tag)
);

INSERT INTO join_time_bounds_probe VALUES
  ('a', '2024-01-01 00:00:00.409'),
  ('b', '2024-01-01 00:00:00.409');

INSERT INTO join_time_bounds_history VALUES
  ('a', 'old', '2024-01-01 00:00:00.408'),
  ('a', 'tie1', '2024-01-01 00:00:00.409'),
  ('a', 'tie2', '2024-01-01 00:00:00.409'),
  ('a', 'future', '2024-01-01 00:00:00.410'),
  ('b', 'future', '2024-01-01 00:00:00.410');

-- Include all history up to the probe time, preserving unmatched probes.
SELECT p.k, p.ts AS probe_ts, h.ts AS history_ts, h.version_tag
FROM join_time_bounds_probe p
LEFT JOIN join_time_bounds_history h ON p.k = h.k AND h.ts <= p.ts
WHERE p.ts = '2024-01-01 00:00:00.409'
ORDER BY p.k, h.ts, h.version_tag;

-- Strictly newer history removes older rows but retains ties. For an unmatched
-- probe h.k and h.ts are NULL, so no newer row matches and NOT EXISTS is true.
SELECT p.k, p.ts AS probe_ts, h.ts AS history_ts, h.version_tag
FROM join_time_bounds_probe p
LEFT JOIN join_time_bounds_history h ON p.k = h.k AND h.ts <= p.ts
WHERE p.ts = '2024-01-01 00:00:00.409'
  AND NOT EXISTS (
    SELECT 1
    FROM join_time_bounds_history newer
    WHERE newer.k = h.k AND newer.ts > h.ts AND newer.ts <= p.ts
  )
ORDER BY p.k, h.ts, h.version_tag;

DROP TABLE join_time_bounds_probe;

DROP TABLE join_time_bounds_history;
