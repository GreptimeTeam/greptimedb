-- The same documents start with an expanded leaf and a remainder-only layout.
CREATE TABLE json2_missing_keys (
    ts TIMESTAMP TIME INDEX,
    expanded JSON2,
    packed JSON2(max_auto_expanded_paths = 0)
) WITH ('append_mode' = 'true', 'sst_format' = 'flat');

INSERT INTO json2_missing_keys VALUES
    (1, NULL, NULL),
    (2, '{}', '{}'),
    (3, '{"a":null}', '{"a":null}'),
    (4, '{"a":1}', '{"a":1}');

SELECT ts, expanded, packed, json_object_keys(expanded) AS expanded_keys,
       json_object_keys(packed) AS packed_keys
FROM json2_missing_keys ORDER BY ts;

ADMIN FLUSH_TABLE('json2_missing_keys');

ALTER TABLE json2_missing_keys MODIFY COLUMN expanded JSON2(a BIGINT);
ALTER TABLE json2_missing_keys MODIFY COLUMN packed JSON2(a BIGINT);

-- Only new writes fill the missing hinted key with JSON null.
INSERT INTO json2_missing_keys VALUES (5, '{}', '{}');

SELECT ts, expanded, packed, json_object_keys(expanded) AS expanded_keys,
       json_object_keys(packed) AS packed_keys
FROM json2_missing_keys ORDER BY ts;

ADMIN FLUSH_TABLE('json2_missing_keys');

SELECT ts, expanded, packed, json_object_keys(expanded) AS expanded_keys,
       json_object_keys(packed) AS packed_keys
FROM json2_missing_keys ORDER BY ts;

SELECT ts, expanded.a AS x, packed.a AS y FROM json2_missing_keys ORDER BY ts;

ADMIN COMPACT_TABLE('json2_missing_keys', 'swcs', '86400');

SELECT ts, expanded, packed, json_object_keys(expanded) AS expanded_keys,
       json_object_keys(packed) AS packed_keys
FROM json2_missing_keys ORDER BY ts;

SELECT ts, expanded.a AS x, packed.a AS y FROM json2_missing_keys ORDER BY ts;

DROP TABLE json2_missing_keys;
