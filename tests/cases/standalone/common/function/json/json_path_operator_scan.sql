-- Exercise typed and remainder fields, per-row paths, and text @@ in the same plan.
CREATE TABLE path_ops (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, active BOOLEAN),
    lookup_path STRING,
    msg STRING
) WITH (append_mode='true');

INSERT INTO path_ops VALUES
    (1, '{"active":true,"a":[1,5],"flag":false}', '$.active', 'cat!'),
    (2, '{"active":false,"a":[8],"flag":null}', '$.flag', 'category'),
    (3, '{"active":true,"a":[]}', '$.a[*]', 'cat'),
    (4, '{"active":null,"a":["bad"]}', 'strict $.a[*].number()', NULL),
    (5, NULL, '$[', 'cat'),
    (6, '{"active":false}', NULL, 'dog'),
    (7, '{"active":true,"a":[0,6],"flag":true}', '$.a[*] > 4', 'dog');

SELECT ts, j @? '$.flag' AS present, j @@ '$.active' AS active,
       j @? lookup_path AS has_item, j @@ lookup_path AS matched,
       msg @@ 'cat' AS has_term FROM path_ops ORDER BY ts;

SELECT ts FROM path_ops WHERE j @? '$.a[*] ? (@ > 4)' AND j @@ '$.active' ORDER BY ts;

ADMIN FLUSH_TABLE('path_ops');

SELECT ts, j @? '$.flag' AS present, j @@ '$.active' AS active,
       j @? lookup_path AS has_item, j @@ lookup_path AS matched,
       msg @@ 'cat' AS has_term FROM path_ops ORDER BY ts;

SELECT ts FROM path_ops WHERE j @? '$.a[*] ? (@ > 4)' AND j @@ '$.active' ORDER BY ts;

-- A whole-document check must not lose its input to a sibling member projection.
SELECT ts, json_to_string(json_path_query_first(j, '$.a')) AS arr,
       j @@ '$.active == true && exists($.flag)' AS active_with_flag
FROM path_ops ORDER BY ts;

-- Check SQL three-valued logic and composition with non-JSON predicates.
SELECT ts FROM path_ops WHERE NOT (j @@ '$.active') OR (msg @@ 'cat' AND j @? '$.flag') ORDER BY ts;

SELECT count(j @? lookup_path) AS known_exists, count(j @@ lookup_path) AS known_match,
       count(*) FILTER (WHERE j @@ '$.a[*] > 4') AS above_four FROM path_ops;

-- Both operators agree with the four-argument calls, including SQL NULLs.
SELECT ts FROM path_ops
WHERE (j @? lookup_path) IS DISTINCT FROM json_path_exists(j, lookup_path, parse_json('{}'), true)
   OR (j @@ lookup_path) IS DISTINCT FROM json_path_match(j, lookup_path, parse_json('{}'), true)
ORDER BY ts;

-- A derived column can supply the JSON operand and the path.
SELECT ts, doc @@ predicate_text AS matched FROM (
    SELECT ts, j AS doc, lookup_path AS predicate_text FROM path_ops
) AS paths ORDER BY ts;

-- Persisted views serialize the same checks used by ordinary and remote scans.
CREATE VIEW path_ops_view AS
SELECT ts, j @@ '$.active' AS active FROM path_ops WHERE j @? '$.flag';

SELECT * FROM path_ops_view ORDER BY ts;

DROP VIEW path_ops_view;

-- Resolve each JSON column against its own input in a join.
SELECT l.ts, l.j @? '$.a[1]' AS has_second, r.j @@ '$.active' AS active
FROM path_ops l JOIN path_ops r ON l.ts = r.ts WHERE l.ts <= 3 ORDER BY l.ts;

DROP TABLE path_ops;
