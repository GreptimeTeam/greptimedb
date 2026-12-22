-- Partial binary projections must keep the root's validity and member presence.
CREATE TABLE path_projection (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, hot BIGINT, meta.id BIGINT),
    lookup_path STRING
);

INSERT INTO path_projection VALUES
    (1, '{"hot":1,"meta":{"id":2,"tag":"x"},"cold":[{}, {"n":1}]}', '$.meta'),
    (2, '{"hot":null,"meta":{"tag":null},"cold":null}', '$.hot'),
    (3, '{"meta":{}}', '$.cold'),
    (4, NULL, '$.cold'),
    (5, '{"hot":0,"meta":{"id":3},"cold":[{"n":null},{"n":2}]}', '$.cold[*].n');

SELECT ts, json_to_string(json_path_query_array(j, '$.hot')) AS hot FROM path_projection ORDER BY ts;

SELECT ts, json_to_string(json_path_query_array(j, '$.cold')) AS cold,
       json_to_string(json_path_query_first(j, '$.cold[*].n')) AS n FROM path_projection ORDER BY ts;

SELECT ts, json_to_string(json_path_query_first(j, '$.meta')) AS meta FROM path_projection ORDER BY ts;

ADMIN FLUSH_TABLE('path_projection');

SELECT ts, json_to_string(json_path_query_array(j, '$.hot')) AS hot FROM path_projection ORDER BY ts;

SELECT ts, json_to_string(json_path_query_array(j, '$.cold')) AS cold,
       json_to_string(json_path_query_first(j, '$.cold[*].n')) AS n FROM path_projection ORDER BY ts;

SELECT ts, json_to_string(json_path_query_first(j, '$.meta')) AS meta FROM path_projection ORDER BY ts;

SELECT ts, json_to_string(json_path_query(j, '$.cold[*].n')) AS n FROM path_projection ORDER BY ts, n;

-- Whole-document fallback: conflicting projections, dynamic paths and references back to the root.
SELECT ts, json_get(j, '$.hot') AS hot,
       json_to_string(json_path_query_array(j, '$.cold')) AS cold FROM path_projection ORDER BY ts;

SELECT ts, json_to_string(json_path_query_array(j, lookup_path)) AS items FROM path_projection ORDER BY ts;

SELECT ts, json_to_string(json_path_query_array(j, '$.cold[*] ? (@.n > $.hot)')) AS items FROM path_projection ORDER BY ts;

SELECT json_path_query_first(j, 'strict $.cold[*].n') FROM path_projection WHERE ts = 1;

DROP TABLE path_projection;
