-- A declared type is not proof that older files have that scalar type.
CREATE TABLE path_evolution (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0)
) WITH (append_mode='true');

INSERT INTO path_evolution VALUES
    (1, '{"n":"2","tag":"old","meta":{"when":"2024-02-29","a":null},"unused":[1,2]}'),
    (2, '{"n":[1,2],"tag":"old","meta":{"when":"bad"}}'),
    (3, '{"tag":"old","meta":{}}'),
    (4, '{"n":null,"tag":"old"}');

ADMIN FLUSH_TABLE('path_evolution');

ALTER TABLE path_evolution MODIFY COLUMN j JSON2(max_auto_expanded_paths=0, n BIGINT, tag STRING);

INSERT INTO path_evolution VALUES
    (5, '{"n":2,"tag":"new","meta":{"when":"2024-03-01","b":true}}'),
    (6, '{"tag":"new"}'),
    (7, NULL);

-- Read a remainder-only file and a typed memtable together. Match preserves
-- unknown, lax unwrapping and the distinction between missing and JSON null.
SELECT ts, j.tag AS tag, j @@ '$.n == 2' AS eq, j @? '$.n' AS present,
       j @@ '$.n == null' AS is_json_null, json_to_string(json_path_query_array(j, '$.n')) AS items
FROM path_evolution ORDER BY ts;

SELECT ts, j @@ '$.meta.when.date() >= "2024-02-29".date()' AS recent,
       json_to_string(json_path_query_array(j, '$.meta.keyvalue().key')) AS keys
FROM path_evolution WHERE j @? '$.tag' ORDER BY ts;

ADMIN FLUSH_TABLE('path_evolution');

SELECT ts, j.tag AS tag, j @@ '$.n == 2' AS eq, j @? '$.n' AS present,
       j @@ '$.n == null' AS is_json_null, json_to_string(json_path_query_array(j, '$.n')) AS items
FROM path_evolution ORDER BY ts;

SELECT ts, j @@ '$.meta.when.date() >= "2024-02-29".date()' AS recent,
       json_to_string(json_path_query_array(j, '$.meta.keyvalue().key')) AS keys
FROM path_evolution WHERE j @? '$.tag' ORDER BY ts;

SELECT ts FROM path_evolution WHERE j @@ '$.n == 2' ORDER BY ts;

DROP TABLE path_evolution;
