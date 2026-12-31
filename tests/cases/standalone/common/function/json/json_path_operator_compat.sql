-- JSON and JSON2 use the same SQL/JSON operators, but two-argument function
-- calls retain the old parser. Extracted text still uses full-text matching.
CREATE TABLE path_compat (
    ts TIMESTAMP TIME INDEX,
    old_doc JSON,
    j JSON2(max_auto_expanded_paths=0, msg STRING),
    label STRING
);

INSERT INTO path_compat VALUES
    (1, '{"ok":false,"list":[1]}', '{"ok":true,"msg":"cat!"}', 'cat'),
    (2, '{"ok":true}', '{"ok":false,"msg":"category"}', 'category'),
    (3, NULL, NULL, 'lion');

SELECT ts, old_doc @@ '$.ok' AS old_match, old_doc @? '$.list[last]' AS old_exists,
       j @@ '$.ok' AS new_match, j @? '$.msg' AS new_exists,
       j.msg @@ 'cat' AS typed_term, json_get(j, '$.msg') @@ 'cat' AS extracted_term
FROM path_compat ORDER BY ts;

SELECT ts, json_path_match(old_doc, '$[') AS legacy_bad_path,
       json_path_exists(old_doc, 'list[0]') AS legacy_relative,
       old_doc @@ 'strict $.ok' AS sql_match FROM path_compat ORDER BY ts;

-- PostgreSQL wire clients can use the native operators directly.
-- SQLNESS PROTOCOL POSTGRES
SELECT ts, j @? '$.msg' AS has_msg, j @@ '$.ok' AS active,
       j @@ 'strict $.missing' IS NULL AS unknown_match
FROM path_compat ORDER BY ts;

-- SQLNESS PROTOCOL MYSQL
SELECT ts, j @? '$.msg' AS has_msg, j @@ '$.ok' AS active, label @@ 'cat' AS has_term
FROM path_compat ORDER BY ts;

-- Unqualified USING columns are resolved after expression planning.
SELECT label, label @@ 'cat' AS has_term FROM path_compat l JOIN path_compat r USING(label)
ORDER BY label;

DROP TABLE path_compat;
