-- Expand one level of matches, not the JSON values they contain.
SELECT json_to_string(json_path_query(parse_json('[null,[1,2],3]'), '$[2,0,1,2]')) AS item;

SELECT json_to_string(json_path_query(parse_json('[]'), '$')) AS item;

SELECT json_to_string(json_path_query(parse_json('{}'), '$.missing')) AS item;

SELECT json_to_string(json_path_query(parse_json('{}'), 'strict $.missing == 1')) AS item;

-- Multiple set-returning expressions advance together and pad shorter results with SQL NULL.
SELECT json_to_string(json_path_query(parse_json('[1,2]'), '$[*]')) AS a,
       json_to_string(json_path_query(parse_json('[null]'), '$[*]')) AS b;

-- The matched object is usable directly by json_get.
SELECT json_get(json_path_query(parse_json('[{"name":"db"},{"name":"api"}]'), '$[*]'), '$.name') AS span_name;

SELECT json_to_string(json_path_query(parse_json('[1,2]'), 'strict $[0,2]')) AS item;

SELECT json_path_query(parse_json('[1]'), '$[*]', parse_json('[]'));

SELECT json_path_query(parse_json('[1]'), 2);

CREATE TABLE json_path_events (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, baseline BIGINT),
    lookup_path STRING,
    params JSON2
) WITH (append_mode='true');

INSERT INTO json_path_events VALUES
    (1, '{"baseline":3,"samples":[1,4,4,7]}', '$.samples[*] ? (@ > $.baseline && @ <= $max)', '{"max":5}'),
    (2, '{"baseline":2,"samples":[null,[1,2],3]}', '$.samples[*]', '{}'),
    (3, '{"baseline":1,"samples":[]}', '$.samples[*]', '{}'),
    (4, '{"baseline":6}', '$.baseline', '{}'),
    (5, NULL, '$', '{}'),
    (6, '{"baseline":7}', NULL, '{}'),
    (7, '{"baseline":8}', '$.baseline', NULL);

SELECT ts, json_to_string(json_path_query(j, lookup_path, params)) AS item
FROM json_path_events ORDER BY ts, item;

ADMIN FLUSH_TABLE('json_path_events');

SELECT ts, json_to_string(json_path_query(j, lookup_path, params)) AS item
FROM json_path_events ORDER BY ts, item;

-- A JSON null is a real binary value and counts as a row.
SELECT ts, count(item) AS n
FROM (SELECT ts, json_path_query(j, '$.samples[*]') AS item FROM json_path_events) AS expanded
GROUP BY ts ORDER BY ts;

-- Compose with other JSON functions and a scalar query on the same input.
SELECT ts, json_to_string(json_path_query_first(j, '$.baseline')) AS baseline,
       json_to_string(json_path_query(j, '$.samples[*] ? (@.type() == "number")')) AS sample
FROM json_path_events ORDER BY ts, sample;

DROP TABLE json_path_events;
