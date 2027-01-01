-- Project only the requested member of each element. Preserve ordering,
-- duplicates, SQL NULL, JSON null, and literal keys containing dots.
CREATE TABLE path_fields (ts TIMESTAMP TIME INDEX, j JSON2(max_auto_expanded_paths=0, id BIGINT), lookup_path STRING)
WITH (append_mode='true');
INSERT INTO path_fields VALUES
    (1, '{"id":1,"a":[{"n":"one","z":7},{"aa":0,"n":"two"},{"n":"one"}]}', '$.a[*].n'),
    (2, '{"a":[{"n":""},{"a":0,"b":1,"n":"你好"},{"n":"a long string that does not fit in the short string encoding of a Variant"}]}', '$.a[*].n'),
    (3, '{"a":[]}', '$.a[*].n'), (4, '{}', NULL), (5, NULL, '$.a[*].n'),
    (6, '{"a.b":[{"c.d":"first"},{"c.d":"second"}]}', '$."a.b"[*]."c.d"');
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names FROM path_fields ORDER BY ts;
SELECT ts, json_to_string(json_path_query(j, '$.a[*].n')) AS name FROM path_fields ORDER BY ts, name;
ADMIN FLUSH_TABLE('path_fields');
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names FROM path_fields ORDER BY ts;
SELECT ts, json_to_string(json_path_query(j, '$.a[*].n')) AS name FROM path_fields ORDER BY ts, name;
SELECT ts, json_to_string(json_path_query_array(j, '$."a.b"[*]."c.d"')) AS names FROM path_fields ORDER BY ts;

-- Non-string values and shapes requiring lax unwrapping must still work.
INSERT INTO path_fields VALUES
    (7, '{"a":[{"n":null},{"n":true},{"n":2},{"n":1.5}]}', '$.a[*].n'),
    (8, '{"a":[{"n":"start"},{"m":"decoy"},{"n":"end"}]}', '$.a[*].n'),
    (9, '{"a":[{"n":["a","b"]},{"n":{"v":42}}]}', '$.a[*].n'),
    (10, '{"a":{"n":"wrapped"}}', '$.a[*].n'),
    (11, '{"a":[null,{},[ {"n":"nested"} ],42]}', '$.a[*].n'),
    (12, '{"a":null}', '$.a[*].n');
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names FROM path_fields ORDER BY ts;
SELECT ts, json_to_string(json_path_query(j, '$.a[*].n')) AS name FROM path_fields ORDER BY ts, name;
ADMIN FLUSH_TABLE('path_fields');
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names FROM path_fields ORDER BY ts;
SELECT ts, json_to_string(json_path_query(j, '$.a[*].n')) AS name FROM path_fields ORDER BY ts, name;
SELECT ts, json_to_string(json_path_query_array(j, lookup_path)) AS names FROM path_fields ORDER BY ts;
SELECT ts, json_to_string(json_path_query_array(j, 'strict $.a[*].n', parse_json('{}'), true)) AS names FROM path_fields ORDER BY ts;
SELECT json_path_query_array(j, 'strict $.a[*].n') FROM path_fields WHERE ts=8;
SELECT ts, json_to_string(json_path_query_array_tz(j, '$.a[*].n')) AS names FROM path_fields ORDER BY ts;
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n', parse_json('{}'), true)) AS names FROM path_fields ORDER BY ts;
-- Competing consumers must not see incomplete objects.
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names, json_to_string(json_path_query_array(j, '$.a[*].z')) AS z FROM path_fields WHERE ts=1;
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names, json_to_string(json_path_query_first(j, '$.a[0]')) AS obj FROM path_fields WHERE ts=1;
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names FROM path_fields WHERE j @? '$.a[*] ? (@.z == 7)';
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names, json_to_string(json_path_query_first(j, '$')) AS doc FROM path_fields WHERE ts=1;
-- Empty lists, SQL NULL and JSON null contribute different cardinalities.
SELECT count(json_path_query_array(j, '$.a[*].n')) AS collected FROM path_fields;
SELECT count(item) AS expanded FROM (SELECT json_path_query(j, '$.a[*].n') AS item FROM path_fields) t;
SELECT count(item) AS expanded_tz FROM (SELECT json_path_query_tz(j, '$.a[*].n') AS item FROM path_fields) t;
SELECT ts, json_to_string(json_path_query(j, '$.a[*].n')) AS item,
       json_to_string(json_path_query(parse_json('[1,2]'), '$[*]')) AS padded
FROM path_fields ORDER BY ts, padded, item;
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS collected,
       json_to_string(json_path_query(j, '$.a[*].n')) AS item FROM path_fields ORDER BY ts, item;
SELECT count(json_path_query_array(j, '$.a[*].n', NULL)) AS null_vars,
       count(json_path_query_array(j, '$.a[*].n', parse_json('{}'), NULL)) AS null_silent FROM path_fields;
DROP TABLE path_fields;

-- A single batch alternates direct output, partial failures, and shorter hits.
CREATE TABLE path_result (ts TIMESTAMP TIME INDEX, j JSON2(max_auto_expanded_paths=0)) WITH (append_mode='true');
INSERT INTO path_result VALUES
    (1, '{"a":[{"n":"one"},{"n":"one"}]}'), (2, '{"a":[{"n":"start"},{"n":null}]}'),
    (3, '{"a":[{"n":"short"}]}'), (4, '{"a":[{"n":"prefix"},{},{"n":false}]}'),
    (5, '{"a":[]}'), (6, NULL), (7, '{"a":[{"n":"last"}]}');
-- Sort at the client to keep the regional projection directly above the scan.
-- SQLNESS SORT_RESULT 3 1
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names FROM path_result;
SELECT ts, json_to_string(json_path_query(j, '$.a[*].n')) AS name FROM path_result ORDER BY ts, name;
ADMIN FLUSH_TABLE('path_result');
-- The newer layout stores a scalar under the previously unexpanded root.
ALTER TABLE path_result MODIFY COLUMN j JSON2(max_auto_expanded_paths=0, a STRING);
INSERT INTO path_result VALUES (8, '{"a":"not an object"}'), (9, '{}');
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names FROM path_result ORDER BY ts;
SELECT count(json_path_query_array(j, '$.a[*].n')) AS collected FROM path_result;
ADMIN FLUSH_TABLE('path_result');
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names FROM path_result ORDER BY ts;
SELECT ts, json_to_string(json_path_query(j, '$.a[*].n')) AS name FROM path_result ORDER BY ts, name;
-- SQLNESS SORT_RESULT 3 1
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS names FROM path_result;
-- SQLNESS SORT_RESULT 3 1
SELECT ts, json_to_string(json_path_query_array_tz(j, '$.a[*].n')) AS names FROM path_result;
SELECT count(item) AS expanded FROM (SELECT json_path_query(j, '$.a[*].n') AS item FROM path_result) t;
DROP TABLE path_result;
