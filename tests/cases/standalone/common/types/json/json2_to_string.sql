CREATE TABLE json2_to_string (
    ts TIMESTAMP TIME INDEX,
    j JSON2,
    hinted JSON2 (max_auto_expanded_paths = 0, nested.x BIGINT),
    legacy JSON
) WITH ('append_mode' = 'true');

INSERT INTO json2_to_string VALUES
    (1, '{"a":{"b":1},"c":"x"}', '{"nested":{"x":1,"y":2},"extra":null}', '{"a":{"b":1},"c":"x"}'),
    (2, '{"arr":[1,true,null],"empty":{}}', '{"nested":{"x":2},"extra":"v"}', '{"arr":[1,true,null],"empty":{}}'),
    (3, NULL, NULL, NULL);

SELECT ts,
       json_to_string(j) AS j,
       json_to_string(hinted) AS hinted,
       json_to_string(legacy) AS legacy
FROM json2_to_string ORDER BY ts;

ADMIN FLUSH_TABLE('json2_to_string');

INSERT INTO json2_to_string VALUES
    (4, '{"mixed":"value","n":null}', '{"nested":{"x":3,"y":4}}', '{"mixed":"value","n":null}');

SELECT ts,
       json_to_string(j) AS j,
       json_to_string(hinted) AS hinted,
       json_to_string(legacy) AS legacy
FROM json2_to_string ORDER BY ts;

DROP TABLE json2_to_string;
