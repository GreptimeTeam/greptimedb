-- SQL leaf filters and SQL/JSON projections share the same binary document.
CREATE TABLE path_prefilter (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, score BIGINT, meta.id BIGINT, service STRING)
) WITH (append_mode='true');

INSERT INTO path_prefilter VALUES
    (1, '{"score":99,"service":"api","meta":{"id":1,"zone":"east"},"spans":[{"name":"start"},{"name":"end"}]}'),
    (2, '{"score":20,"service":"db","meta":{"id":2,"zone":"east"},"spans":[{"name":"db"}]}'),
    (3, '{"score":99,"service":"api","meta":{"id":3,"zone":"west"},"spans":[]}'),
    (4, '{"score":99,"service":null,"meta":{"id":4,"zone":null},"spans":[{"name":null}]}'),
    (5, '{"score":null,"service":"api","meta":{"id":5},"spans":[{}]}'),
    (6, NULL);

-- Memtable reference; the explicit JSON null counts as a returned item.
SELECT count(json_path_query_first(j, '$.spans[0].name')) AS names
FROM path_prefilter WHERE j.score = 99;
SELECT ts, json_to_string(json_path_query_array(j, '$.spans[*].name')) AS names,
       json_to_string(json_path_query_first(j, '$.meta')) AS meta
FROM path_prefilter WHERE j.score = 99 ORDER BY ts;
SELECT ts, json_to_string(json_path_query_array(j, '$.service')) AS service
FROM path_prefilter WHERE j.meta.zone = 'east' ORDER BY ts;

ADMIN FLUSH_TABLE('path_prefilter');

SELECT count(json_path_query_first(j, '$.spans[0].name')) AS names
FROM path_prefilter WHERE j.score = 99;
SELECT ts, json_to_string(json_path_query_array(j, '$.spans[*].name')) AS names,
       json_to_string(json_path_query_first(j, '$.meta')) AS meta
FROM path_prefilter WHERE j.score = 99 ORDER BY ts;
SELECT ts, json_to_string(json_path_query_array(j, '$.service')) AS service
FROM path_prefilter WHERE j.meta.zone = 'east' ORDER BY ts;

-- Nested typed and remainder predicates on one root, plus a JSONPath residual.
SELECT ts, json_to_string(json_path_query_first(j, '$.spans[0]')) AS span
FROM path_prefilter WHERE j.meta.id <= 2 AND j.meta.zone = 'east'
    AND j @@ '$.score > 20' ORDER BY ts;
SELECT ts, json_to_string(json_path_query(j, '$.spans[*].name')) AS name
FROM path_prefilter WHERE j.score = 99 AND j.meta.zone = 'east' ORDER BY ts, name;

-- A null leaf and a missing leaf both pass SQL IS NULL, but differ in JSONPath.
SELECT ts, j @? '$.meta.zone' AS present,
       json_to_string(json_path_query_array(j, '$.meta.zone')) AS zones
FROM path_prefilter WHERE j.meta.zone IS NULL ORDER BY ts;
SELECT ts, json_to_string(json_path_query_array(j, '$.spans[*].name')) AS names
FROM path_prefilter WHERE j.score IS NULL OR j.service = 'db' ORDER BY ts;

-- An additional SST must not reuse the wrong selection for the same projection.
INSERT INTO path_prefilter VALUES
    (7, '{"score":10,"service":"api","meta":{"id":1,"zone":"east"},"spans":[{"name":"late"}]}'),
    (8, '{"score":99,"service":"db","meta":{"id":2,"zone":"west"},"spans":[{"name":"new"}]}');
ADMIN FLUSH_TABLE('path_prefilter');
SELECT ts, json_to_string(json_path_query_first(j, '$.spans[0].name')) AS name
FROM path_prefilter WHERE j.score = 99 ORDER BY ts;
SELECT ts, json_to_string(json_path_query_first(j, '$.spans[0].name')) AS name
FROM path_prefilter WHERE j.score < 99 ORDER BY ts;
SELECT ts, json_to_string(json_path_query_first(j, '$.spans[0].name')) AS name
FROM path_prefilter WHERE j.meta.zone = 'east' ORDER BY ts;

DROP TABLE path_prefilter;
