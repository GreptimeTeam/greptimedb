-- Immutable functions and operators must not use the session implicitly.
SELECT json_path_query_array(parse_json('"2024-02-29T23:30:00-02:00"'), '$.date()', parse_json('{}'), true);
SELECT parse_json('"2024-02-29"') @@ '$.date() < "2024-03-01T00:00:00Z".datetime()';
SELECT parse_json('"12:00:00"') @? '$.time_tz()';
SELECT json_path_query_first(parse_json('"12:30:00+02"'), '$.time()');
SELECT json_path_query_first(parse_json('"2024-01-01 12:30:00"'), '$.timestamp_tz()');

SET TIME_ZONE = 'UTC';

SELECT json_to_string(json_path_query_array_tz(j, '$.date()')) AS day_part,
       json_to_string(json_path_query_first_tz(j, '$.time()')) AS utc_time,
       json_to_string(json_path_query_first_tz(j, '$.time_tz()')) AS utc_with_zone,
       json_to_string(json_path_query_first_tz(j, '$.timestamp()')) AS local_timestamp,
       json_to_string(json_path_query_first_tz(j, '$.timestamp_tz()')) AS original_offset
FROM (SELECT parse_json('"2024-02-29T23:30:00-02:00"') AS j) AS input;

SELECT json_path_exists_tz(parse_json('"2024-02-29"'), '$.timestamp_tz()') AS exists_tz,
       json_path_match_tz(parse_json('"2024-02-29"'), '$.date() == "2024-02-29T00:00:00Z".datetime()') AS same_instant,
       json_path_match_tz(parse_json('"12:00:00"'), '$.time() == "12:00:00+00".time_tz()') AS equal_clock,
       json_path_match_tz(parse_json('"12:00:00"'), '$.time() == "12:00:00"') AS unknown_result;

SET TIME_ZONE = 'Asia/Shanghai';

SELECT json_to_string(json_path_query_first_tz(parse_json('"2024-02-29"'), '$.timestamp_tz()')) AS midnight,
       json_to_string(json_path_query_first_tz(parse_json('"2024-02-29T23:59:59Z"'), '$.timestamp()')) AS next_day,
       json_to_string(json_path_query_first_tz(parse_json('"12:30:00"'), '$.time_tz()')) AS local_clock,
       json_to_string(json_path_query_first_tz(parse_json('"12:30:00-05"'), '$.time()')) AS drop_offset,
       json_path_match_tz(parse_json('"2024-02-29"'), '$.date() == "2024-02-28T16:00:00Z".datetime()') AS same_instant;

SELECT json_to_string(json_path_query_tz(parse_json('["2024-02-29","2024-03-01","bad"]'), 'strict $[*].timestamp_tz()', parse_json('{}'), true)) AS local_midnight;

SELECT json_path_query_array_tz(NULL, '$.date()') IS NULL AS null_doc,
       json_path_query_first_tz(parse_json('{}'), NULL) IS NULL AS null_path,
       json_path_match_tz(parse_json('{}'), '$.date()', NULL) IS NULL AS null_vars,
       json_path_exists_tz(parse_json('{}'), '$.date()', parse_json('{}'), NULL) IS NULL AS null_silent,
       json_path_exists_tz(parse_json('"bad"'), '$.date()', parse_json('{}'), true) IS NULL AS suppressed;

SET TIME_ZONE = 'America/New_York';

-- Resolve winter, summer, a skipped local time, and an ambiguous local time.
SELECT json_to_string(json_path_query_array_tz(
    parse_json('["2024-01-01","2024-07-01","2024-03-10T02:30:00","2024-11-03T01:30:00"]'),
    '$.timestamp_tz()')) AS seasonal_offsets;

SELECT json_to_string(json_path_query_array_tz(
    parse_json('["2024-03-10T06:59:59Z","2024-03-10T07:00:00Z"]'),
    '$.timestamp()')) AS spring_gap;

SET TIME_ZONE = 'UTC';

SELECT json_path_query_first_tz(parse_json('{}'), '$bad.date()', parse_json('{}'), true);
SELECT json_path_query_first_tz(parse_json('"2024-01-01"'), '$.date()', parse_json('[]'), true);
SELECT json_path_match_tz(parse_json('"2024-01-01"'), '$.date()');
SELECT json_path_exists_tz(parse_json('"2024-01-01"'), '$.date()', parse_json('{}'), 1);
