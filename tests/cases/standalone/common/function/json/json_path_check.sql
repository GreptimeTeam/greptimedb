-- Two arguments retain the JSONB dialect and its existing null/error behavior.
SELECT json_path_exists(parse_json('[1,2]'), '[0]') AS relative_path,
       json_path_match(parse_json('{}'), '$[') AS bad_path,
       json_path_match(parse_json('null'), '$ == null') AS legacy_null;

-- Passing a variables object selects SQL/JSON semantics, including when empty.
SELECT json_path_exists(parse_json('1'), '$ > 2', parse_json('{}')) AS has_false,
       json_path_match(parse_json('1'), '$ > 2', parse_json('{}')) AS is_true,
       json_path_exists(parse_json('{}'), 'strict $.x == 1', parse_json('{}')) AS has_unknown,
       json_path_match(parse_json('{}'), 'strict $.x == 1', parse_json('{}')) AS unknown_value,
       json_path_match(parse_json('null'), '$ == null', parse_json('{}')) AS explicit_null;

CREATE TABLE json_path_checks (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, active BOOLEAN),
    params JSON2
) WITH (append_mode='true');

INSERT INTO json_path_checks VALUES
    (1, '{"active":true,"events":[{"n":1},{"n":5}]}', '{"min":3}'),
    (2, '{"active":false,"events":[{"n":5}]}', '{"min":7}'),
    (3, '{"active":null,"events":[]}', '{}'),
    (4, '{"active":true,"events":[{"n":2}]}', NULL),
    (5, NULL, '{"min":1}');

SELECT ts,
       json_path_exists(j, '$.events[*] ? (@.n > $min)', params) AS has_event,
       json_path_match(j, '$.events[*].n > $min', parse_json('{"min":4}')) AS above_four,
       json_path_match(j, '$.active', parse_json('{}')) AS active
FROM json_path_checks ORDER BY ts;

ADMIN FLUSH_TABLE('json_path_checks');

SELECT ts FROM json_path_checks
WHERE json_path_exists(j, '$.events[*] ? (@.n > $min)', params)
  AND json_path_match(j, '$.active', parse_json('{}'))
ORDER BY ts;

-- Change the compiled predicate per row; NULL arguments suppress evaluation.
SELECT ts, json_path_match(j, CASE WHEN ts = 1 THEN '$.events[*].n > $min'
                                   WHEN ts = 2 THEN '$.active'
                                   WHEN ts = 3 THEN NULL
                                   ELSE '$[' END, params) AS matched
FROM json_path_checks ORDER BY ts;

DROP TABLE json_path_checks;

SELECT json_path_match(parse_json('[]'), '$[*]', parse_json('{}'));

SELECT json_path_match(parse_json('[true,false]'), '$[*]', parse_json('{}'));

SELECT json_path_match(parse_json('1'), '$', parse_json('{}'));

SELECT json_path_exists(parse_json('{}'), 'strict $.x', parse_json('{}'));

SELECT json_path_match(parse_json('{}'), '$[', parse_json('{}'));

SELECT json_path_exists(parse_json('{}'), '$', parse_json('[]'));

SELECT json_path_match(parse_json('{}'), '$ == $missing', parse_json('{}'));
