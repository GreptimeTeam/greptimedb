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

ADMIN FLUSH_TABLE('json2_object_keys');

INSERT INTO json2_object_keys VALUES
    (5, '{"tenant.id":"a","metadata.env":"prod","nested":{}}', '{"other":1}'),
    (6, '{"tenant.id":"a","metadata.expired":true}', NULL);

SELECT ts, json_object_keys(j) AS keys, json_object_keys(hinted) AS hinted_keys
FROM json2_object_keys ORDER BY ts;

ADMIN FLUSH_TABLE('json2_object_keys');

ADMIN COMPACT_TABLE('json2_object_keys', 'swcs', '86400');

SELECT ts, json_object_keys(j) AS keys, json_object_keys(hinted) AS hinted_keys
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
