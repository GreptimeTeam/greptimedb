-- The same source can be reached by a computed index, a range and a filter.
-- Equal contents do not imply identity, even inside a named variable.
SELECT ids @@ '$[0] == $[2] && $[0] == $[3]' AS repeated,
       ids @@ '$[0] != $[1]' AS separate
FROM (SELECT json_path_query_array(parse_json('[{"x":1},{"x":1}]'),
    '$[last,0 to last,$pos] ? (@.x == 1).keyvalue().id', parse_json('{"pos":1}')) AS ids) t;

SELECT json_path_match(j, '$"one copy".x.keyvalue().id == $"one copy".*.keyvalue().id', params) AS same_variable,
       json_path_match(j, '$"one copy".x.keyvalue().id != $other.x.keyvalue().id', params) AS distinct_variables,
       json_path_match(j, '$.x.keyvalue().id != $other.x.keyvalue().id', params) AS distinct_document
FROM (SELECT parse_json('{"x":{"n":1}}') AS j,
             parse_json('{"one copy":{"x":{"n":1}},"other":{"x":{"n":1}}}') AS params) t;

-- The lazy existence probe switches to linear traversal after four elements.
-- Selecting the sixth object must retain its position in both traversals.
SELECT j @? '$[*] ? (@.keyvalue().id == $[5].keyvalue().id)' AS late_hit,
       j @? '$[*] ? (@.keyvalue().id == $[5].keyvalue().id && @.x == 0)' AS miss,
       j @@ 'exists($[*] ? (@.keyvalue().id == $[5].keyvalue().id && @.x == 1))' AS nested_hit,
       json_to_string(json_path_query_array(j, '$[*] ? (@.keyvalue().id == $[5].keyvalue().id).x')) AS picked
FROM (SELECT parse_json('[{"x":0},{"x":0},{"x":0},{"x":0},{"x":1},{"x":1}]') AS j) t;

-- A generated pair is distinct from its source. All members of that pair
-- have a common parent, but the next invocation creates a fresh parent.
SELECT j @@ '$.keyvalue().id != $.keyvalue().keyvalue().id' AS new_parent,
       j @@ '$.keyvalue().keyvalue().id != $.keyvalue().keyvalue().id' AS fresh_parent,
       json_to_string(json_path_query_array(j, '$.keyvalue().value.keyvalue().value.type()')) AS inner_types
FROM (SELECT parse_json('{"obj":{"a":null,"b":false,"c":[],"d":{}}}') AS j) t;

-- Correlate a date from a typed field with a date in the remainder. Compare
-- identities in the path, not the opaque numeric values returned to SQL.
CREATE TABLE path_calendars (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, calendar.start_day STRING),
    params JSON2(max_auto_expanded_paths=0)
);

INSERT INTO path_calendars VALUES
    (1, '{"calendar":{"start_day":"2024-02-29","end_day":"2024-03-01","note":"bad"}}', '{"cut":"2024-02-29"}'),
    (2, '{"calendar":{"start_day":null,"end_day":"2024-02-29"}}', '{"cut":"2024-02-28"}'),
    (3, '{"calendar":{"start_day":"2024-03-01","end_day":"2024-02-29"}}', '{"cut":"2024-02-29"}'),
    (4, NULL, '{}');

SELECT ts, json_to_string(json_path_query_array(j, '$.calendar.keyvalue() ? (@.value.date() > $cut.date()).key', params)) AS later_keys,
       j @@ '$.calendar.keyvalue() ? (@.key == "end_day").id == $.calendar.keyvalue() ? (@.key == "start_day").id' AS same_calendar,
       j @? '$.calendar.keyvalue() ? (@.value.date() > $.calendar.start_day.date())' AS after_start
FROM path_calendars ORDER BY ts;

ADMIN FLUSH_TABLE('path_calendars');

SELECT ts, json_to_string(json_path_query_array(j, '$.calendar.keyvalue() ? (@.value.date() > $cut.date()).key', params)) AS later_keys,
       j @@ '$.calendar.keyvalue() ? (@.key == "end_day").id == $.calendar.keyvalue() ? (@.key == "start_day").id' AS same_calendar,
       j @? '$.calendar.keyvalue() ? (@.value.date() > $.calendar.start_day.date())' AS after_start
FROM path_calendars ORDER BY ts;

-- A single projected member must retain typed and unexpanded keys and nulls.
SELECT ts, json_to_string(json_path_query_array(j, '$.calendar.keyvalue().value.type()')) AS types
FROM path_calendars ORDER BY ts;

-- SQLNESS PROTOCOL POSTGRES
SELECT json_to_string(json_path_query_first(j, '$.calendar.keyvalue().key')) AS first_key,
       j @@ '$.calendar.start_day.date() < $.calendar.end_day.date()' AS forward_dates
FROM path_calendars ORDER BY ts;

-- SQLNESS PROTOCOL MYSQL
SELECT json_to_string(json_path_query_first(j, '$.calendar.keyvalue().key')) AS first_key,
       j @@ '$.calendar.start_day.date() < $.calendar.end_day.date()' AS forward_dates
FROM path_calendars ORDER BY ts;

DROP TABLE path_calendars;
