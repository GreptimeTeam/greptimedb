-- json_get functions --
-- Invalid paths must report errors; a valid path with no match returns NULL.
SELECT json_get_int(parse_json('{"a": 1}'), '$.a[');

SELECT json_get_int(parse_json('{"a": 1}'), '$.missing');

-- Unterminated quoted fields must return errors without panicking.
SELECT json_get_int(parse_json('{"a": 1}'), '$."a');

SELECT json_get_object(parse_json('{"a": {}}'), '$["a');

CREATE TABLE jsonpath_unterminated(j JSON2, ts TIMESTAMP TIME INDEX) WITH (append_mode='true');

-- Literal path errors are independent of whether any rows are read.
SELECT json_get_int(j, '$.a[') FROM jsonpath_unterminated;

SELECT json_get_float(j, '$.a[') FROM jsonpath_unterminated;

SELECT json_get_string(j, '$.a[') FROM jsonpath_unterminated;

SELECT json_get_bool(j, '$.a[') FROM jsonpath_unterminated;

INSERT INTO jsonpath_unterminated VALUES ('{"a": 1}', 1);

SELECT json_get_int(j, '$.missing') AS i, json_get_float(j, '$.missing') AS f,
       json_get_string(j, '$.missing') AS s, json_get_bool(j, '$.missing') AS b
FROM jsonpath_unterminated;

SELECT json_get(j, '$."a') FROM jsonpath_unterminated;

SELECT json_get(j, '$."a"')::BIGINT FROM jsonpath_unterminated;

DROP TABLE jsonpath_unterminated;

-- JSON and JSON2 share integer conversion rules.
CREATE TABLE json_integer_conversion(j JSON, j2 JSON2, n BIGINT, ts TIMESTAMP TIME INDEX)
WITH (append_mode='true', sst_format='flat');

INSERT INTO json_integer_conversion VALUES
    ('{"a":1.5}', '{"a":1.5}', 1, 1),
    ('{"a":-1.5}', '{"a":-1.5}', 2, 2),
    ('{"a":"1.5"}', '{"a":"1.5"}', 3, 3);

SELECT
    json_get(j, 'a')::BIGINT AS json_int,
    json_get(j2, 'a')::BIGINT AS json2_int,
    json_get_int(j, 'a') AS json_get_int,
    json_get_int(j2, 'a') AS json2_get_int
FROM json_integer_conversion ORDER BY ts;

ADMIN FLUSH_TABLE('json_integer_conversion');

SELECT ts FROM json_integer_conversion WHERE n = 1 AND json_get_int(j2, '$.a') = 1;

SELECT ts FROM json_integer_conversion WHERE n = 100;

SELECT ts FROM json_integer_conversion WHERE n = 1 AND json_get_int(j2, '$.missing') = 1;

SELECT ts FROM json_integer_conversion WHERE n = 100 AND json_get_int(j2, '$.missing') = 1;

SELECT ts FROM json_integer_conversion
WHERE n = 100 AND json_get_int(j2, '$.missing') = 1 AND json_get_int(j2, '$.a[') > 0;

SELECT ts FROM json_integer_conversion
WHERE json_get_int(j2, '$.a[') > 0 AND json_get_int(j2, '$.missing') = 1 AND n = 100;

SELECT json_get_int(j, '$.missing') AS i, json_get_float(j, '$.missing') AS f,
       json_get_string(j, '$.missing') AS s, json_get_bool(j, '$.missing') AS b
FROM json_integer_conversion ORDER BY ts;

DROP TABLE json_integer_conversion;

SELECT json_get_int(parse_json('{"a": {"b": {"c": 1}}}'), 'a.b.c');

SELECT json_get_float(parse_json('{"a": {"b": {"c": 1.234}}}'), 'a:b.c');

SELECT json_get_string(parse_json('{"a": {"b": {"c": "foo"}}}'), 'a.b:c');

SELECT json_get_bool(parse_json('{"a": {"b": {"c": true}}}'), 'a.b["c"]');

SELECT json_get_int(parse_json('{"a": {"b": {"c": {"d": 1}}}}'), 'a.b');

SELECT json_get_string(parse_json('{"a": {"b": {"c": {"d": 1}}}}'), 'a.b');

SELECT json_to_string(json_get_object(parse_json('{"a": {"b": {"c": {"d": 42}}}}'), 'a.b.c'));

SELECT json_get_int(json_get_object(parse_json('{"a": {"b": {"c": {"d": 42}}}}'), 'a.b.c'), 'd');

SELECT json_get_object(parse_json('{"a": {"b": {"c": {"d": 42}}}}'), 'a.e');

-- test functions with table rows --
CREATE TABLE jsons(j JSON, ts timestamp time index);

INSERT INTO jsons VALUES(parse_json('{"a": {"b": {"c": 1}}}'), 1);

INSERT INTO jsons VALUES(parse_json('{"a": {"b": {"c": 1.234}}}'), 2);

INSERT INTO jsons VALUES(parse_json('{"a": {"b": {"c": "foo"}}}'), 3);

INSERT INTO jsons VALUES(parse_json('{"a": {"b": {"c": true}}}'), 4);

SELECT json_get_int(j, 'a.b.c') FROM jsons;

SELECT json_get_float(j, 'a["b"].c') FROM jsons;

SELECT json_get_string(j, 'a.b.c?(@ == 1)') FROM jsons;

SELECT json_get_bool(j, 'a.b.c') FROM jsons;

SELECT json_get_int(j, 'a.b["c"]') FROM jsons;

SELECT json_to_string(json_get_object(j, 'a.b')) FROM jsons;

SELECT json_get_string(json_get_object(j, 'a.b'), 'c') FROM jsons;

SELECT json_get_object(j, 'a.x') FROM jsons;

DROP TABLE jsons;

-- test functions with arrays --
CREATE TABLE jsons(j JSON, ts timestamp time index);

INSERT INTO jsons VALUES(parse_json('["a", "bcde", "", "Long time ago, there is a little pig flying in the sky"]'), 1);

INSERT INTO jsons VALUES(parse_json('[true, false, false, false]'), 2);

INSERT INTO jsons VALUES(parse_json('[1, 0, -2147483649, 2147483648]'), 3);

INSERT INTO jsons VALUES(parse_json('[1.2, 3.1415926535897932384626, -3e123, 1e100]'), 4);

INSERT INTO jsons VALUES(parse_json('[{"a": {"i": 1}}, {"a": {"i": 2}}, {"a": {"i": 3}}]'), 5);

SELECT json_get_int(j, '[0]') FROM jsons;

SELECT json_get_float(j, '[1]') FROM jsons;

SELECT json_get_bool(j, '[2]') FROM jsons;

SELECT json_get_string(j, '[3]') FROM jsons;

SELECT json_to_string(json_get_object(j, '[0]')) FROM jsons;

SELECT json_get_int(json_get_object(j, '[0]'), 'a.i') FROM jsons;

SELECT json_get_int(json_get_object(j, '[9]'), 'a.i') FROM jsons;

SELECT json_get(j, '[0]')::int8 FROM jsons;

SELECT json_get(j, '[0]')::double FROM jsons;

SELECT json_get(j, '[1]')::int8 FROM jsons;

SELECT json_get(j, '[1]')::double FROM jsons;

SELECT json_get(j, '[2]')::bool FROM jsons;

SELECT json_get(j, '[3]')::string FROM jsons;

DROP TABLE jsons;

-- test functions in WHERE clause --
CREATE TABLE jsons(j JSON, ts timestamp time index);

INSERT INTO jsons VALUES(parse_json('{"a": {"b": {"c": 1}}}'), 1);

INSERT INTO jsons VALUES(parse_json('{"a": {"b": {"c": 1.234}}}'), 2);

INSERT INTO jsons VALUES(parse_json('{"a": {"b": {"c": "foo"}}}'), 3);

INSERT INTO jsons VALUES(parse_json('{"a": {"b": {"c": true}}}'), 4);

SELECT json_to_string(j) FROM jsons WHERE json_get_int(j, 'a.b.c') = 1;

SELECT json_to_string(j) FROM jsons WHERE json_get_float(j, 'a.b.c') = 1.234;

SELECT json_to_string(j) FROM jsons WHERE json_get_string(j, 'a.b.c') = 'foo';

SELECT json_to_string(j) FROM jsons WHERE json_get_bool(j, 'a.b.c') = true;

SELECT json_to_string(j) FROM jsons WHERE CAST(json_get_int(j, 'a.b.c') AS BOOLEAN);

SELECT json_to_string(j) FROM jsons WHERE json_get_string(json_get_object(j, 'a.b'), 'c') == 'foo';

SELECT json_to_string(j) FROM jsons WHERE json_to_string(json_get_object(j, 'a.b')) == '{"c":1}';

SELECT json_to_string(j) FROM jsons WHERE json_get_string(json_get_object(j, 'a.x'), 'c') == 'foo';

DROP TABLE jsons;
