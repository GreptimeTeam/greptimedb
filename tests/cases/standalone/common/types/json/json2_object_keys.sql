CREATE TABLE json2_object_keys (
    ts TIMESTAMP TIME INDEX,
    j JSON2,
    hinted JSON2 (max_auto_expanded_paths = 0, nested.x BIGINT)
) WITH ('append_mode' = 'true');

-- The expanded path and remainder share 'nested' in row 1.
-- In row 3, the hint fills in nested.x with null at write time.
INSERT INTO json2_object_keys VALUES
    (1, '{"tenant.id":"a","metadata.id":null,"nested":{"x":1}}', '{"nested":{"x":1,"y":2},"extra":null}'),
    (2, '{"tenant.id":"b","metadata.private":true}', '{"nested":{"x":2}}'),
    (3, '{}', '{}'),
    (4, NULL, NULL);

SELECT ts, json_object_keys(j) AS keys, json_object_keys(hinted) AS hinted_keys
FROM json2_object_keys ORDER BY ts;

-- The selected object can span expanded fields and the remainder.
SELECT ts, json_object_keys(j.nested) AS nested_keys,
       json_object_keys(hinted.nested) AS hinted_keys
FROM json2_object_keys ORDER BY ts;

ADMIN FLUSH_TABLE('json2_object_keys');

INSERT INTO json2_object_keys VALUES
    (5, '{"tenant.id":"a","metadata.env":"prod","nested":{}}', '{"other":1}'),
    (6, '{"tenant.id":"a","metadata.expired":true}', NULL);

-- Read nested keys from SST and memtable with a residual root predicate.
SELECT json_object_keys(j.nested) AS nested_keys
FROM json2_object_keys
WHERE j."tenant.id"::STRING = 'a' AND ts < 6
ORDER BY nested_keys;

-- Check that Mito receives both the nested key path and the literal dotted filter field.
-- SQLNESS REPLACE (?m)^.*Scan:\sregion=.*?"projection":\s(\[[^\]]*\]).*?"json_target_types":\s(\S+?),\s.*$ projection=$1 json_target_types=$2
-- SQLNESS REPLACE (?m)^[|+].*(?:\n|$)
EXPLAIN ANALYZE VERBOSE
SELECT json_object_keys(j.nested) AS nested_keys
FROM json2_object_keys
WHERE j."tenant.id"::STRING = 'a';

SELECT ts, json_object_keys(j) AS keys, json_object_keys(hinted) AS hinted_keys
FROM json2_object_keys ORDER BY ts;

ADMIN FLUSH_TABLE('json2_object_keys');

ADMIN COMPACT_TABLE('json2_object_keys', 'swcs', '86400');

SELECT ts, json_object_keys(j) AS keys, json_object_keys(hinted) AS hinted_keys
FROM json2_object_keys ORDER BY ts;

SELECT ts, json_object_keys(json_get(j, '$.nested')) AS nested_keys,
       json_object_keys(hinted.nested) AS hinted_keys
FROM json2_object_keys ORDER BY ts;

-- Dots are part of the key name. Only matching rows contribute keys.
SELECT DISTINCT key
FROM (
    SELECT unnest(json_object_keys(j)) AS key
    FROM json2_object_keys
    WHERE j."tenant.id"::STRING = 'a' AND ts < 6
)
WHERE starts_with(key, 'metadata.')
ORDER BY key;

DROP TABLE json2_object_keys;

CREATE TABLE nested_keys (ts TIMESTAMP TIME INDEX, j JSON2(max_auto_expanded_paths = 0), legacy JSON);

INSERT INTO nested_keys VALUES
    (1, '{"a":{"b":{"child":{"deep":1},"n":null}},"a.b":{"literal":1},"items":[{"item":2}]}', '{"a":{"b":{"x":1}}}'),
    (2, '{"a":{"b":{}}}', '{"a":{"b":{}}}'),
    (3, '{"a":{"b":"{}"}}', '{"a":{"b":"{}"}}'),
    (4, '{"a":{"b":[1]}}', NULL),
    (5, '{"a":{"b":null}}', NULL),
    (6, '{}', NULL),
    (7, NULL, NULL);

-- Only direct children are listed. A string containing JSON is still a scalar.
SELECT ts, json_object_keys(j.a.b) AS child_keys,
       json_object_keys(j."a.b") AS literal_keys,
       json_object_keys(legacy.a.b) AS legacy_keys
FROM nested_keys ORDER BY ts;

SELECT ts, json_object_keys(j.items[0]) AS item_keys
FROM nested_keys WHERE ts = 1;

SELECT ts, json_object_keys(json_get(j, '$')) AS root_keys
FROM nested_keys WHERE ts = 1;

-- The projected leaf and the full JSON2 column must agree on explicit null,
-- missing paths and SQL NULL, even when a key lookup requires the whole root.
SELECT ts FROM nested_keys
WHERE json_get(j, '$.a.b', NULL::bytea) IS NULL ORDER BY ts;

SELECT ts, json_object_keys(j) AS root_keys FROM nested_keys
WHERE json_get(j, '$.a.b', NULL::bytea) IS NULL ORDER BY ts;

DROP TABLE nested_keys;
