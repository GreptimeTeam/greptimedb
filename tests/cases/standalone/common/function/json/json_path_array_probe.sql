-- On a lax existence test only, one matching element suffices. Compare the
-- same path with readers that also need the complete array or another match.
CREATE TABLE path_probe (ts TIMESTAMP TIME INDEX, j JSON2(max_auto_expanded_paths=0, id BIGINT), lookup_path STRING)
WITH (append_mode='true');
INSERT INTO path_probe VALUES
    (1, '{"id":1,"a":[{"n":7,"x":"first"},{"n":8},{"n":7}]}', '$.a[*] ? (@.n == 8)'),
    (2, '{"id":2,"a":[{"n":0},{"n":1},{"n":2},{"n":3},{"n":4},{"n":7}]}', '$.a[*] ? (@.n == 7)'),
    (3, '{"a":[{"n":1},{"n":8}]}', NULL), (4, '{"a":[]}', NULL),
    (5, '{"a":null}', NULL), (6, '{}', NULL), (7, NULL, NULL),
    (8, '{"a":[{"n":"7"},{"n":null},{}]}', NULL),
    (9, '{"a":[{"n":[7,8]}]}', NULL), (10, '{"a":{"n":7}}', NULL),
    (11, '{"a":[[ {"n":7} ]]}', NULL), (12, '{"a":[null,{},false,{"n":7.0}]}', NULL),
    (13, '{"a":[{"n":9007199254740993}]}', NULL), (14, '{"a.b":[{"c.d":7}]}', NULL);
SELECT ts, j @? '$.a[*] ? (@.n == 7)' AS hit FROM path_probe ORDER BY ts;
SELECT ts FROM path_probe WHERE NOT (j @? '$.a[*] ? (@.n == 7)') ORDER BY ts;
ADMIN FLUSH_TABLE('path_probe');
SELECT ts, j @? '$.a[*] ? (@.n == 7)' AS hit FROM path_probe ORDER BY ts;
SELECT ts FROM path_probe WHERE NOT (j @? '$.a[*] ? (@.n == 7)') ORDER BY ts;
SELECT ts FROM path_probe WHERE j @? '$.a[*] ? (@.n == 8)' ORDER BY ts;
SELECT ts FROM path_probe WHERE j @? '$.a[*] ? (@.n == 9007199254740993)' ORDER BY ts;
SELECT ts FROM path_probe WHERE j @? '$."a.b"[*] ? (@."c.d" == 7)' ORDER BY ts;
SELECT ts FROM path_probe WHERE json_path_exists(j, '$.a[*] ? (@.n == 7)', parse_json('{}')) ORDER BY ts;
SELECT ts FROM path_probe WHERE j @? 'strict $.a[*] ? (@.n == 7)' ORDER BY ts;
SELECT ts FROM path_probe WHERE j @? lookup_path ORDER BY ts;
SELECT ts FROM path_probe WHERE j @? '$.a[*] ? (@.n == 7)' AND j @? '$.a[*] ? (@.n == 8)' ORDER BY ts;
SELECT ts, json_to_string(json_path_query_array(j, '$.a[*].n')) AS items FROM path_probe WHERE j @? '$.a[*] ? (@.n == 7)' ORDER BY ts;
SELECT ts, json_to_string(json_path_query_first(j, '$')) AS doc FROM path_probe WHERE j @? '$.a[*] ? (@.n == 7)' AND ts < 3 ORDER BY ts;
SELECT ts, j @? '$.a[*] ? (@.n == 7)' AS hit, j @? '$.a[*] ? (@.n == 8)' AS other FROM path_probe ORDER BY ts;
SELECT ts, json_to_string(json_path_query(j, '$.a[*].n')) AS n FROM path_probe WHERE j @? '$.a[*] ? (@.n == 7)' AND j.id = 1 ORDER BY ts, n;
SELECT ts, j @? '$.a[*] ? (@.n == 7)' AS hit FROM path_probe WHERE j @? '$.a[*] ? (@.n == 7)' ORDER BY ts;
INSERT INTO path_probe VALUES (15, '{"a":[{"n":1},{"n":7}]}', NULL);
SELECT count(*) FROM path_probe WHERE j @? '$.a[*] ? (@.n == 7)';
ADMIN FLUSH_TABLE('path_probe');
SELECT count(*) FROM path_probe WHERE j @? '$.a[*] ? (@.n == 7)';
DROP TABLE path_probe;

-- The field's sorted position can change at each element. A value at the
-- previous position is not a match unless the field name also agrees.
CREATE TABLE path_probe_slots (ts TIMESTAMP TIME INDEX, j JSON2(max_auto_expanded_paths=0))
WITH (append_mode='true');
INSERT INTO path_probe_slots VALUES
    (1, '{"a":[{"a":0,"n":0},{"n":1,"z":7},{"n":7}]}'),
    (2, '{"a":[{"n":0},{"a":7,"n":1},{"n":2}]}'),
    (3, '{"a":[{"n":0},{"m":7},{"n":7}]}'),
    (4, '{"a":[{"n":0},{"a":7,"n":[1,7]}]}'),
    (5, '{"a":[{"n":0},{"a":7,"n":"7"}]}'),
    (6, '{"a":[{"a":0,"b":1,"n":2},{"n":3},{"a":0,"b":0,"n":7}]}'),
    (7, '{"a":[{"n":0},{"z":7},null,{}]}'),
    (8, '{"a":[{"n":0},{"a":7,"n":null},{"n":7}]}'),
    (9, '{"a":[{"n":0},{"n":1},{"n":2},{"n":3},{"n":4},{"n":5},{"a":7,"n":6}]}'),
    (10, '{"a":[{"n":0},{"n":1},{"n":2},{"n":3},{"n":4},{"n":5},{"a":6,"n":7}]}');
SELECT ts, j @? '$.a[*] ? (@.n == 7)' AS hit FROM path_probe_slots ORDER BY ts;
ADMIN FLUSH_TABLE('path_probe_slots');
SELECT ts, j @? '$.a[*] ? (@.n == 7)' AS hit FROM path_probe_slots ORDER BY ts;
SELECT ts FROM path_probe_slots WHERE j @? '$.a[*] ? (@.n == 6)' ORDER BY ts;
SELECT ts FROM path_probe_slots WHERE j @? '$.a[*] ? (@.n == 8)' ORDER BY ts;
SELECT ts FROM path_probe_slots WHERE j @? '$.a[*] ? (@.z == 7)' ORDER BY ts;
DROP TABLE path_probe_slots;
