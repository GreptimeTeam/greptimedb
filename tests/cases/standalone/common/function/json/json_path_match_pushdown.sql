-- The same filter must see the same JSON types in a memtable and in each SST.
CREATE TABLE path_pushdown (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, score BIGINT, service STRING, active BOOLEAN, meta.id BIGINT),
    lookup_path STRING
) WITH (append_mode='true');

INSERT INTO path_pushdown VALUES
    (1, '{"score":99,"service":"api","active":true,"meta":{"id":2,"zone":"east"},"spans":[{"name":"a"},{"name":"b"}]}', '$.score == 99'),
    (2, '{"score":7,"service":"db","active":false,"meta":{"id":1},"spans":[{"name":"c"}]}', '$.score == 7'),
    (3, '{"score":99,"service":"API","active":false,"meta":{"id":3},"spans":[]}', '$.active == true'),
    (4, '{"score":null,"service":"api","active":null,"meta":{"id":null},"spans":[{"name":null}]}', '$.score == null'),
    (5, '{"score":9007199254740993,"service":"api","active":true,"meta":{"id":2},"spans":[{}]}', '$.score > 99'),
    (6, NULL, '$.score == 99');

SELECT ts, json_to_string(json_path_query_first(j, '$.spans[0].name')) AS first_name
FROM path_pushdown WHERE j @@ '$.score == 99' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ '$.service == "api"' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ 'strict $.meta.id >= 2' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ '$.active == false' ORDER BY ts;

ADMIN FLUSH_TABLE('path_pushdown');

SELECT ts, json_to_string(json_path_query_first(j, '$.spans[0].name')) AS first_name
FROM path_pushdown WHERE j @@ '$.score == 99' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ '$.service == "api"' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ 'strict $.meta.id >= 2' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ '$.active == false' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ '$.score == 9007199254740993' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ '$.score > 9007199254740992' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ '$.score < 99' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ '$.score <= 99' ORDER BY ts;

-- Mixed consumers, including a second SQL filter on the same leaf, a
-- remainder-only SQL predicate, row expansion, and full-document output.
SELECT ts, json_to_string(json_path_query(j, '$.spans[*].name')) AS item
FROM path_pushdown WHERE j @@ '$.score >= 7' AND j.score < 100 ORDER BY ts, item;
SELECT ts, json_to_string(json_path_query_first(j, '$.meta')) AS meta
FROM path_pushdown WHERE j @@ '$.score == 99' AND j.meta.zone = 'east' ORDER BY ts;
SELECT ts, json_to_string(json_path_query_first(j, '$')) AS doc FROM path_pushdown WHERE j @@ '$.score == 7' ORDER BY ts;

-- SQL NULL, JSON null, false and unknown are not interchangeable. In
-- particular JSON null != 99, and @? tests for an item even if it is false.
SELECT ts FROM path_pushdown WHERE j @@ '$.score != 99' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ '$.score == null' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE NOT (j @@ '$.score == 99') ORDER BY ts;
SELECT ts FROM path_pushdown WHERE (j @@ '$.score == 99') IS FALSE ORDER BY ts;
SELECT ts FROM path_pushdown WHERE (j @@ '$.score == 99') IS NULL ORDER BY ts;
SELECT ts FROM path_pushdown WHERE (j @@ '$.score == 99') OR j.score IS NULL ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @? '$.score == 99' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ lookup_path ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ '$.score == 99 || $.service == "db"' ORDER BY ts;
SELECT ts FROM path_pushdown WHERE json_path_match(j, '$.score == $n', parse_json('{"n":7}'), true) ORDER BY ts;
SELECT ts FROM path_pushdown WHERE json_path_match(j, '$.score == 8', parse_json('[]'), true) ORDER BY ts;
SELECT ts FROM path_pushdown WHERE j @@ '$.score == ' ORDER BY ts;

DROP TABLE path_pushdown;

-- Old rows are in the remainder. Never cast an old string to an integer or
-- lose a lax array match when a later file has a physical BIGINT leaf.
CREATE TABLE path_pushdown_old (ts TIMESTAMP TIME INDEX, j JSON2(max_auto_expanded_paths=0)) WITH (append_mode='true');
INSERT INTO path_pushdown_old VALUES
    (1, '{"n":[2,3],"tag":"array"}'), (2, '{"n":"2","tag":"string"}'),
    (3, '{"n":null}'), (4, '{}'), (5, '{"n":2.0,"tag":"float"}');
ADMIN FLUSH_TABLE('path_pushdown_old');
ALTER TABLE path_pushdown_old MODIFY COLUMN j JSON2(max_auto_expanded_paths=0, n BIGINT);
INSERT INTO path_pushdown_old VALUES (6, '{"n":2,"tag":"typed"}'), (7, '{"n":3}'), (8, '{}'), (9, NULL);
SELECT ts, json_to_string(json_path_query_first(j, '$.tag')) AS tag FROM path_pushdown_old WHERE j @@ '$.n == 2' ORDER BY ts;
SELECT ts FROM path_pushdown_old WHERE j @@ 'strict $.n == 2' ORDER BY ts;
ADMIN FLUSH_TABLE('path_pushdown_old');
SELECT ts, json_to_string(json_path_query_first(j, '$.tag')) AS tag FROM path_pushdown_old WHERE j @@ '$.n == 2' ORDER BY ts;
SELECT ts FROM path_pushdown_old WHERE j @@ 'strict $.n == 2' ORDER BY ts;
SELECT ts FROM path_pushdown_old WHERE j @@ '$.n == "2"' ORDER BY ts;
SELECT ts FROM path_pushdown_old WHERE j @@ '$.n == null' ORDER BY ts;
SELECT ts FROM path_pushdown_old WHERE (j @@ 'strict $.n == 2') IS NULL ORDER BY ts;
DROP TABLE path_pushdown_old;
