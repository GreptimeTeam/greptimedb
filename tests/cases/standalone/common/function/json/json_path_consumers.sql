-- One input matrix for all ten functions. No conversion below needs the
-- session, so the ordinary and _tz variants must agree, including on NULLs.
CREATE TABLE path_inputs (
    ts TIMESTAMP TIME INDEX,
    n INT,
    j JSON2(max_auto_expanded_paths=0, meta.active BOOLEAN),
    lookup_path STRING,
    params JSON2(max_auto_expanded_paths=0),
    quiet BOOLEAN
);

INSERT INTO path_inputs VALUES
    (1, 1, '{"meta":{"active":false}}', '$.meta.active', '{}', false),
    (2, 2, '{"meta":{"active":null}}', '$.meta.active', '{}', false),
    (3, 3, '{"meta":{}}', '$.meta.missing', '{}', true),
    (4, 4, '{"meta":{"active":true,"z":null}}', '$.meta.keyvalue().value', '{}', true),
    (5, 5, '{"days":["2024-02-29","bad","2024-03-01"]}', 'strict $.days[*].date()', '{}', true),
    (6, 6, '{"days":["bad"]}', '$.days[*].date()', '{}', true),
    (7, 7, '{"days":["bad"]}', '$.days[0].date() == $cut.date()', '{"cut":"2024-02-29"}', false),
    (8, 8, '{"days":["2024-02-29"]}', '$.days[0].date() == $cut.date()', '{"cut":"2024-02-29"}', false),
    (9, 9, '{"days":["2024-02-29"]}', '$.days[0].date() == $cut.date()', '{"cut":"2024-03-01"}', false),
    (10, 10, '{"a":[{"b":true},1,{"b":false}]}', 'strict $.a[*].keyvalue().value', '{}', true),
    (11, 11, '{"a":["x","y"]}', '$.a[last,0,last]', '{}', true),
    (12, 12, NULL, '$[', '{}', true),
    (13, 13, '{}', NULL, '{}', true),
    (14, 14, '{}', '$[', NULL, true),
    (15, 15, '{}', '$[', '{}', NULL);

-- The array and first columns distinguish [] / [null] and SQL NULL / JSON null.
-- An unknown predicate is still one item; a failed conversion is not.
CREATE VIEW path_results AS
SELECT n, json_to_string(json_path_query_array(j, lookup_path, params, quiet)) AS items,
       json_to_string(json_path_query_first(j, lookup_path, params, quiet)) AS first_item,
       json_path_exists(j, lookup_path, params, quiet) AS found,
       json_path_match(j, lookup_path, params, quiet) AS truth,
       json_to_string(json_path_query_array_tz(j, lookup_path, params, quiet)) AS items_tz,
       json_to_string(json_path_query_first_tz(j, lookup_path, params, quiet)) AS first_tz,
       json_path_exists_tz(j, lookup_path, params, quiet) AS found_tz,
       json_path_match_tz(j, lookup_path, params, quiet) AS truth_tz
FROM path_inputs;

SELECT * FROM path_results ORDER BY n;

SELECT n, json_to_string(json_path_query(j, lookup_path, params, quiet)) AS item,
       json_to_string(json_path_query_tz(j, lookup_path, params, quiet)) AS item_tz
FROM path_inputs ORDER BY n, item, item_tz;

ADMIN FLUSH_TABLE('path_inputs');

SELECT * FROM path_results ORDER BY n;

SELECT n, json_to_string(json_path_query(j, lookup_path, params, quiet)) AS item,
       json_to_string(json_path_query_tz(j, lookup_path, params, quiet)) AS item_tz
FROM path_inputs ORDER BY n, item, item_tz;

-- For paths without variables, both operators agree with the silent checks.
SELECT n, j @? lookup_path AS found, j @@ lookup_path AS truth
FROM path_inputs WHERE n BETWEEN 1 AND 6 OR n IN (10,11) ORDER BY n;

DROP VIEW path_results;
DROP TABLE path_inputs;

-- A shorter expansion pads with SQL NULL, distinct from a JSON null match.
SELECT json_to_string(json_path_query(parse_json('[1,2,3]'), '$[*]')) AS position_value,
       json_to_string(json_path_query_tz(parse_json('{"a":null,"b":false}'), '$.keyvalue().value')) AS member_value;

-- Test each expansion independently: an empty result must not emit a padded row.
SELECT count(*) FROM (SELECT json_path_query_tz(parse_json('{}'), '$.keyvalue()') AS item) t;
SELECT count(*) FROM (SELECT json_path_query_tz(parse_json('null'), '$.date()', parse_json('{}'), NULL) AS item) t;
SELECT count(*) FROM (SELECT json_path_query(parse_json('"bad"'), '$.date()', parse_json('{}'), true) AS item) t;
