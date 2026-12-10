-- The same kind can have different dictionary keys across SSTs.
CREATE TABLE json2_group_counts (
    payload JSON2(max_auto_expanded_paths = 0, event.kind String),
    ts TIMESTAMP TIME INDEX
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO json2_group_counts VALUES
    ('{"event":{"kind":"post"},"extra":"present"}', 1),
    ('{"event":{"kind":"like"}}', 2),
    ('{}', 3);

ADMIN FLUSH_TABLE('json2_group_counts');

INSERT INTO json2_group_counts VALUES
    ('{"event":{"kind":"like"}}', 4),
    ('{"event":{"kind":"post"}}', 5),
    (NULL, 6),
    ('{"event":{"kind":"like"}}', 7);

SELECT payload.event.kind AS event, count(*) AS n, max(ts) AS latest, max(payload.event.kind) AS max_event
FROM json2_group_counts GROUP BY event ORDER BY event NULLS LAST;

ADMIN FLUSH_TABLE('json2_group_counts');

SELECT payload.event.kind AS event, count(*) AS n, max(ts) AS latest, max(payload.event.kind) AS max_event
FROM json2_group_counts GROUP BY event ORDER BY event NULLS LAST;

SELECT payload.event.kind AS event, count(*) AS n
FROM json2_group_counts GROUP BY event ORDER BY event NULLS LAST;

-- Keep the cast, partial group key and scan layout from the executed plan.
-- SQLNESS REPLACE (?m)^\|.*ProjectionExec:\s+expr=\[CAST\(json_get\([^\n]*?@0\s+AS\s+(Utf8View)\).*$ ProjectionExec: cast group key to $1
-- SQLNESS REPLACE (?m)^\|.*AggregateExec:\s+mode=Partial,\s+gby=\[(json_get\(payload@\d+,\s+\$\.event\.kind,\s+NULL\)).*$ AggregateExec: partial group by $1
-- SQLNESS REPLACE (?m)^\|.*UnorderedScan:.*"physical_field_overrides":\s*\{"payload":"Struct\(\\"event\\":\s*Struct\(\\"kind\\":\s*(Dictionary\(Int32,\s*Utf8\))\)\)"\}.*$ UnorderedScan: payload.event.kind as $1
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT payload.event.kind AS event, count(*) AS n
FROM json2_group_counts GROUP BY event ORDER BY event NULLS LAST;

-- Reading the sibling from the remainder must preserve its values and NULLs.
SELECT payload.event.kind AS event, count(payload.extra) AS with_extra
FROM json2_group_counts GROUP BY event ORDER BY event NULLS LAST;

DROP TABLE json2_group_counts;
