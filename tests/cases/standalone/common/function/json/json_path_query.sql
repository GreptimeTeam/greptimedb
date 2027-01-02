-- Keep one typed path and force other fields into the JSON2 remainder.
CREATE TABLE json_path_docs (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, meta.id BIGINT),
    lookup_path STRING
) WITH (append_mode='true');

INSERT INTO json_path_docs VALUES
    (1, '{"meta":{"id":7,"tag":"x"},"books":[{"price":20},{"price":35},{"price":35}]}', '$.meta.tag'),
    (2, '{"meta":{"id":null,"tag":null},"books":[]}', '$.meta.tag'),
    (3, '{"meta":{},"books":{"price":8}}', '$.books[0].price'),
    (4, NULL, '$'),
    (5, '{"meta":{"id":9}}', NULL);

SELECT ts,
       json_to_string(json_path_query_array(j, '$.meta.id')) AS ids,
       json_to_string(json_path_query_array(j, '$.books.price')) AS prices,
       json_to_string(json_path_query_first(j, lookup_path)) AS picked
FROM json_path_docs ORDER BY ts;

ADMIN FLUSH_TABLE('json_path_docs');

SELECT ts,
       json_to_string(json_path_query_array(j, '$.meta.id')) AS ids,
       json_to_string(json_path_query_array(j, '$.books.price')) AS prices,
       json_to_string(json_path_query_first(j, lookup_path)) AS picked
FROM json_path_docs ORDER BY ts;

-- Ingestion fills missing typed ids with JSON null. The unhinted tag preserves absence.
SELECT ts, j.meta.id AS typed_id,
       json_path_query_first(j, '$.meta.tag') IS NULL AS no_tag,
       json_to_string(json_path_query_array(j, '$.meta.tag')) AS tags,
       json_to_string(json_path_query_array(j, '$.meta')) AS meta
FROM json_path_docs ORDER BY ts;

SELECT json_to_string(json_path_query_array(j, 'strict $.books[1 to last].price')) AS prices,
       json_get_int(json_path_query_first(j, '$.books[last - 1]'), '$.price') AS price
FROM json_path_docs WHERE ts = 1;

SELECT ts FROM json_path_docs
WHERE json_path_query_first(j, '$.books[*].price') IS NOT NULL ORDER BY ts;

DROP TABLE json_path_docs;

SELECT json_to_string(json_path_query_array(parse_json('[null,1]'), '$')) AS nested,
       json_to_string(json_path_query_first(parse_json('[null,1]'), '$[*]')) AS first_item,
       json_to_string(json_path_query_array(parse_json('{"a.b":[3,4]}'), 'lax $."a.b"[*]')) AS quoted;

SELECT json_path_query_first(NULL, '$') IS NULL AS null_doc,
       json_path_query_array(parse_json('{}'), NULL) IS NULL AS null_path;

SELECT json_path_query_array(parse_json('{}'), 'strict $.missing');

SELECT json_path_query_first(parse_json('[1]'), 'strict $[2]');

SELECT json_path_query_array(parse_json('{}'), '$.a[');
