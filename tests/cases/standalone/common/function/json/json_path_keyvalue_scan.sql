-- Enumerate typed values together with the remainder without exposing storage fields.
CREATE TABLE path_pairs (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, meta.count BIGINT),
    lookup_path STRING
);

INSERT INTO path_pairs VALUES
    (1, '{"meta":{"count":2,"tags":[1,2],"ok":true}}', '$.meta.keyvalue().key'),
    (2, '{"meta":{"count":null,"tag":null}}', '$.meta.keyvalue().value'),
    (3, '{"meta":{"count":0},"extra":{}}', '$.extra.keyvalue()'),
    (4, NULL, '$.keyvalue()');

SELECT ts, json_to_string(json_path_query_array(j, '$.meta.keyvalue().key')) AS names,
       json_to_string(json_path_query_array(j, lookup_path)) AS items
FROM path_pairs ORDER BY ts;

SELECT ts, json_to_string(json_path_query(j, '$.meta.keyvalue().key')) AS name
FROM path_pairs ORDER BY ts, name;

ADMIN FLUSH_TABLE('path_pairs');

SELECT ts, json_to_string(json_path_query_array(j, '$.meta.keyvalue().key')) AS names,
       json_to_string(json_path_query_array(j, lookup_path)) AS items
FROM path_pairs ORDER BY ts;

SELECT ts, json_to_string(json_path_query(j, '$.meta.keyvalue().key')) AS name
FROM path_pairs ORDER BY ts, name;

SELECT ts, json_to_string(json_path_query_first(j, '$.meta.keyvalue() ? (@.key == "count").value')) AS counter
FROM path_pairs WHERE j @? '$.meta.keyvalue() ? (@.value == null)' ORDER BY ts;

SELECT ts, j @@ '$.meta.keyvalue().id == $.meta.keyvalue().id' AS same_object,
       j @@ '$.meta.keyvalue().id != $.keyvalue().id' AS distinct_root
FROM path_pairs ORDER BY ts;

DROP TABLE path_pairs;
