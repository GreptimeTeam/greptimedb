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

-- A dictionary hint cannot change the physical layout of a plain string leaf.
SELECT json_get(payload, '$.event.kind', arrow_cast(NULL, 'Dictionary(Int32, Utf8)'))
FROM json2_group_counts;

-- Invalid arity must also fail when every SST supports dictionary grouping.
SELECT json_get(payload, '$.event.kind', arrow_cast(NULL, 'Utf8View'), 1) AS k, count(*)
FROM json2_group_counts GROUP BY k ORDER BY k;

ADMIN FLUSH_TABLE('json2_group_counts');

SELECT json_get(payload, '$.event.kind', arrow_cast(NULL, 'Utf8View'), 1) AS k, count(*)
FROM json2_group_counts GROUP BY k ORDER BY k;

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

-- The aggregate reads the same JSON2 root, so the string plan must preserve sibling values and NULLs.
SELECT payload.event.kind AS event, count(payload.extra) AS with_extra
FROM json2_group_counts GROUP BY event ORDER BY event NULLS LAST;

-- Use one MySQL session so the partition setting reaches the executed plans.
-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 1;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (?m)^\|.*AggregateExec:\s+mode=(\w+),.*$ Grouping mode $1
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT payload.event.kind AS event, count(*) AS n
FROM json2_group_counts GROUP BY event;

-- SQLNESS PROTOCOL MYSQL
SET query.parallelism = 4;

-- SQLNESS PROTOCOL MYSQL
-- SQLNESS REPLACE (?m)^\|.*AggregateExec:\s+mode=(\w+),.*?lim=\[(\d+)\].*$ Grouping mode $1 with limit $2
-- SQLNESS REPLACE (?m)^[+|].*\n?
EXPLAIN ANALYZE VERBOSE SELECT payload.event.kind AS event, max(ts) AS latest
FROM json2_group_counts GROUP BY event ORDER BY latest DESC NULLS LAST LIMIT 10;

DROP TABLE json2_group_counts;
