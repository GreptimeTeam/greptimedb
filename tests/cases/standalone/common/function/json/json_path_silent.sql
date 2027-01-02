-- A suppressed error ends the sequence, retaining only completed matches.
SELECT json_to_string(json_path_query_array(parse_json('[1,"bad",2]'), 'strict $[*].number().boolean()', parse_json('{}'), true)) AS items,
       json_to_string(json_path_query_first(parse_json('[1,"bad",2]'), 'strict $[*].number().boolean()', parse_json('{}'), true)) AS first_item,
       json_path_exists(parse_json('[1,"bad",2]'), 'strict $[*].number().boolean()', parse_json('{}'), true) AS strict_exists,
       json_path_exists(parse_json('[1,"bad",2]'), '$.number().boolean()', parse_json('{}'), true) AS lax_exists,
       json_path_match(parse_json('[1,"bad",2]'), 'strict $[*].number().boolean()', parse_json('{}'), true) AS truth;

SELECT json_to_string(json_path_query(parse_json('[null,2,3]'), 'strict $[1,0,1,4,2]', parse_json('{}'), true)) AS item;

-- A range is checked as a whole. A predicate error is still unknown (JSON null).
SELECT json_to_string(json_path_query_array(parse_json('[true]'), 'strict $[0 to 1]', parse_json('{}'), true)) AS invalid_range,
       json_to_string(json_path_query_array(parse_json('[true]'), 'strict $[0,1] == true', parse_json('{}'), true)) AS unknown_item,
       json_path_match(parse_json('[true,false]'), '$[*]', parse_json('{}'), true) AS multiple_items,
       json_path_match(parse_json('1'), '$', parse_json('{}'), true) AS not_boolean;

SELECT json_to_string(json_path_query_array(parse_json('1'), '1/0', parse_json('{}'), true)) AS no_items,
       json_path_query_first(parse_json('1'), '1/0', parse_json('{}'), true) IS NULL AS no_first,
       json_path_exists(parse_json('1'), '1/0', parse_json('{}'), true) IS NULL AS failed_exists,
       json_path_exists(parse_json('{}'), '$.x', parse_json('{}'), true) AS empty_exists;

-- Recursive descent tries the starting container separately from its children.
SELECT json_to_string(json_path_query_array(parse_json('[1,"bad",2]'), 'strict $.**.number()', parse_json('{}'), true)) AS child_prefix,
       json_path_exists(parse_json('{"x":"bad"}'), 'strict $.**.x.number()', parse_json('{}'), true) AS no_child;

-- False preserves errors. Invalid syntax, bindings and flag types never become empty results.
SELECT json_path_query_first(parse_json('[1]'), 'strict $[0,1]', parse_json('{}'), false);
SELECT json_path_match(parse_json('[1]'), '$', parse_json('{}'), false);
SELECT json_path_query_array(parse_json('{}'), '$[', parse_json('{}'), true);
SELECT json_path_query_array(parse_json('[1]'), '$[0,$missing]', parse_json('{}'), true);
SELECT json_path_exists(parse_json('{}'), '$', parse_json('[]'), true);
SELECT json_path_match(parse_json('{}'), '$', parse_json('{}'), 'true');
SELECT json_path_query_array(parse_json('{}'), '$', parse_json('{}'), NULL) IS NULL AS null_flag;

CREATE TABLE silent_paths (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0),
    params JSON2,
    quiet BOOLEAN
) WITH (append_mode='true');

INSERT INTO silent_paths VALUES
    (1, '{"a":[1,"bad",2]}', '{"start":0}', true),
    (2, '{"a":[1,0]}', '{"start":1}', false),
    (3, '{"a":[1]}', '{"start":0}', NULL),
    (4, '{"a":["bad",1]}', '{"start":0}', true),
    (5, '{"a":[1]}', NULL, true),
    (6, NULL, '{}', true);

SELECT ts, json_to_string(json_path_query_array(j, 'strict $.a[$start to last].number()', params, quiet)) AS items,
       json_path_exists(j, 'strict $.a[$start to last].number()', params, quiet) AS found,
       json_path_match(j, 'strict $.a[$start to last].number().boolean()', params, quiet) AS truth
FROM silent_paths ORDER BY ts;

ADMIN FLUSH_TABLE('silent_paths');

SELECT ts, json_to_string(json_path_query(j, 'strict $.a[$start to last].number()', params, quiet)) AS item
FROM silent_paths ORDER BY ts;

-- The flag is per row, even with a cached constant path.
SELECT json_path_exists(j, 'strict $.missing', params, quiet) FROM silent_paths;

DROP TABLE silent_paths;
