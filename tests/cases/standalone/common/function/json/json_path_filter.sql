-- The document and variables are independent JSON2 columns.
CREATE TABLE json_path_events (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, threshold BIGINT),
    params JSON2
) WITH (append_mode='true');

INSERT INTO json_path_events VALUES
    (1, '{"threshold":100,"spans":[{"name":"http.get","duration":101,"status":"error"},{"name":"http.put","duration":80,"status":"ok"},{"name":"db","duration":130,"status":"error"}]}', '{"min":90,"prefix":"http"}'),
    (2, '{"threshold":10,"spans":[{"name":"read","duration":40,"status":null},{"name":"write","duration":"unknown"}]}', '{"min":25,"prefix":"re"}'),
    (3, '{"threshold":1,"spans":[]}', '{}'),
    (4, '{"threshold":1,"spans":[{"name":"rpc","duration":2}]}', NULL),
    (5, NULL, '{"min":1}');

SELECT ts,
       json_to_string(json_path_query_array(j, '$.spans[*] ? (@.duration > $.threshold && @.status == "error").name')) AS failed,
       json_to_string(json_path_query_first(j, '$.spans[*] ? (@.duration >= $min && @.name starts with $prefix).name', params)) AS picked
FROM json_path_events ORDER BY ts;

ADMIN FLUSH_TABLE('json_path_events');

SELECT ts,
       json_to_string(json_path_query_array(j, '$.spans[*] ? (@.duration > $.threshold && @.status == "error").name')) AS failed,
       json_to_string(json_path_query_first(j, '$.spans[*] ? (@.duration >= $min && @.name starts with $prefix).name', params)) AS picked
FROM json_path_events ORDER BY ts;

-- Keep false and unknown as a single JSON item, not an empty sequence.
SELECT ts,
       json_to_string(json_path_query_array(j, '$.spans[*].duration > 100')) AS slow,
       json_to_string(json_path_query_first(j, 'exists($.spans[*] ? (@.status == null))')) AS has_null,
       json_to_string(json_path_query_array(j, '$.spans[*] ? ((@.duration < 0) is unknown).name')) AS non_numeric
FROM json_path_events ORDER BY ts;

SELECT ts FROM json_path_events
WHERE json_path_query_first(j, '$.spans[*] ? (@.name like_regex "^HTTP" flag "i")') IS NOT NULL
ORDER BY ts;

-- Ranges preserve duplicates. Recursive descent in lax mode visits the spans
-- array and its elements; strict mode requires an object for member access.
SELECT ts,
       json_to_string(json_path_query_array(j, '$.spans[last,0,1 to last].name')) AS ordered,
       json_to_string(json_path_query_array(j, '$.**.duration')) AS lax_durations,
       json_to_string(json_path_query_array(j, 'strict $.**{1 to 2}.duration')) AS strict_durations
FROM json_path_events ORDER BY ts;

SELECT json_to_string(json_path_query_first(j, '$.spans[$pos,0].name', parse_json('{"pos":1}'))) AS picked
FROM json_path_events WHERE ts = 1;

-- @ in a subscript refers to the enclosing filter candidate, not its values array.
SELECT json_to_string(json_path_query_array(
    parse_json('[{"pos":1,"values":[1,2]},{"pos":0,"values":[1,2]}]'),
    '$[*] ? (@.values[@.pos] == 2).pos'
)) AS positions;

SELECT json_to_string(json_path_query_array(parse_json('[1,2,3]'), '$[0.99999999999999999,1.8,-0.9]')) AS truncated_positions;

SELECT json_path_query_first(parse_json('[1,2]'), 'strict $[0,2]');

DROP TABLE json_path_events;

SELECT json_to_string(json_path_query_array(parse_json('[1,2,3,4,5]'), '$[*] ? (@ >= $min && @ <= $max)', parse_json('{"min":2,"max":4}'))) AS in_range;

SELECT json_path_query_first(parse_json('{}'), '$.a == $missing');

SELECT json_path_query_array(parse_json('{}'), '$', parse_json('[]'));

SELECT json_path_query_array(parse_json('{}'), '$.missing ? (@ > )');
