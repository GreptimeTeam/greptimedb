-- A predicate can depend on several complete subtrees, not just the first key.
CREATE TABLE path_members (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, svc STRING, score BIGINT, meta.id BIGINT),
    vars JSON2(max_auto_expanded_paths=0, threshold BIGINT),
    quiet BOOLEAN
) WITH (append_mode='true');

INSERT INTO path_members VALUES
    (1, '{"svc":"api","score":4,"meta":{"id":1,"extra":true},"vals":[1,6,3],"a.b":4,"other":9}', '{"threshold":3}', true),
    (2, '{"svc":"db","score":2,"meta":{"id":0,"extra":null},"vals":[2,0],"a.b":null,"other":2}', '{"threshold":3}', false),
    (3, '{"svc":null,"score":null,"meta":{},"vals":[],"other":7}', '{"threshold":0}', true),
    (4, '{"meta":{"id":null},"vals":null,"other":1}', '{"threshold":1}', true),
    (5, NULL, '{"threshold":5}', true),
    (6, '{"svc":"api","score":7,"meta":{"id":1},"vals":[3,8],"a.b":7,"other":8}', NULL, NULL);

SELECT ts, j @@ '$.svc == "api" && $.score >= 4' AS both,
       j @? '$.vals[*] ? (@ > $.score)' AS above,
       j @@ '$."a.b" == $.score' AS same,
       json_path_match(j, '$.score > $threshold', vars, quiet) AS bound,
       json_path_exists_tz(j, '$.meta.extra') AS present
FROM path_members ORDER BY ts;

SELECT ts, json_to_string(json_path_query_array(j, '$.vals[$.meta.id to $.score]', parse_json('{}'), true)) AS slice,
       json_to_string(json_path_query_first(j, '$.meta')) AS complete,
       json_to_string(json_path_query_array(j, '$.svc')) AS svc
FROM path_members ORDER BY ts;

SELECT ts FROM path_members WHERE j @@ '$.svc == "api"' AND j @? '$.vals[*] ? (@ > $.score)' ORDER BY ts;

-- Ordinary SQL projection and a path filter on another member share the scan.
SELECT ts, j.svc AS svc, j.meta.id AS id FROM path_members WHERE j @@ '$.score >= 4' ORDER BY ts;

ADMIN FLUSH_TABLE('path_members');

SELECT ts, j.svc AS svc, j.meta.id AS id FROM path_members WHERE j @@ '$.score >= 4' ORDER BY ts;

SELECT ts, j @@ '$.svc == "api" && $.score >= 4' AS both,
       j @? '$.vals[*] ? (@ > $.score)' AS above,
       j @@ '$."a.b" == $.score' AS same,
       json_path_match(j, '$.score > $threshold', vars, quiet) AS bound,
       json_path_exists_tz(j, '$.meta.extra') AS present
FROM path_members ORDER BY ts;

SELECT ts, json_to_string(json_path_query_array(j, '$.vals[$.meta.id to $.score]', parse_json('{}'), true)) AS slice,
       json_to_string(json_path_query_first(j, '$.meta')) AS complete,
       json_to_string(json_path_query_array(j, '$.svc')) AS svc
FROM path_members ORDER BY ts;

SELECT ts FROM path_members WHERE j @@ '$.svc == "api"' AND j @? '$.vals[*] ? (@ > $.score)' ORDER BY ts;

SELECT ts, j.svc AS svc, json_to_string(json_path_query_first(j, '$.meta')) AS meta,
       j.meta.extra AS extra FROM path_members ORDER BY ts;

-- Returning the root, enumerating it, or using it as bindings requires the entire document.
SELECT ts, j @@ '$.svc == "api"' AS api, json_to_string(json_path_query_first(j, '$')) AS doc
FROM path_members WHERE ts IN (1, 4) ORDER BY ts;

SELECT ts, json_path_match(j, '$.score < $other', j) AS self_bound FROM path_members ORDER BY ts;

SELECT ts, j @@ '$.score == 4 || exists($.* ? (@ == 8))' AS any_eight
FROM path_members ORDER BY ts;

-- The selected subtrees still distinguish strict missing, explicit null, and no document.
SELECT ts, j @? 'strict $.meta.extra' AS present, j @@ 'strict $.svc == null' AS is_json_null,
       json_to_string(json_path_query_array(j, 'strict $.meta.extra', parse_json('{}'), true)) AS extra
FROM path_members ORDER BY ts;

SELECT json_path_exists(j, 'strict $.meta.extra', parse_json('{}')) FROM path_members WHERE ts = 4;

DROP TABLE path_members;
