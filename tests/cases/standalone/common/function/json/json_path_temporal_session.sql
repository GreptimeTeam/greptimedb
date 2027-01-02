-- A stored view uses the caller's session, not the zone where it was created.
SET TIME_ZONE = 'UTC';

CREATE TABLE path_instants (
    ts TIMESTAMP TIME INDEX,
    n INT,
    j JSON2(max_auto_expanded_paths=0, local_day STRING),
    params JSON2(max_auto_expanded_paths=0),
    lookup_path STRING
);

INSERT INTO path_instants VALUES
    (1, 1, '{"local_day":"2024-03-01","event":"2024-02-29T18:15:00Z"}', '{"cut":"2024-03-01"}', '$.event.timestamp()'),
    (2, 2, '{"local_day":"2024-02-29","event":"2024-03-01T03:29:59Z"}', '{"cut":"2024-03-01"}', '$.local_day.timestamp_tz()'),
    (3, 3, '{"local_day":"bad","event":null}', '{"cut":"2024-03-01"}', '$.event.date()'),
    (4, 4, NULL, '{}', '$.event.date()');

CREATE VIEW path_local_days AS
SELECT n, json_to_string(json_path_query_first_tz(j, lookup_path, params, true)) AS converted,
       json_to_string(json_path_query_array_tz(j, '$.event.date()', params, true)) AS local_days,
       json_path_exists_tz(j, '$.event ? (@.datetime() >= $cut.date())', params) AS after_cut,
       json_path_match_tz(j, '$.local_day.date() == $.event.datetime()') AS at_midnight
FROM path_instants;

SELECT * FROM path_local_days ORDER BY n;
SET TIME_ZONE = '+05:45';
SELECT * FROM path_local_days ORDER BY n;

-- With three arguments, the same bound date supplies the cutoff and local
-- midnight. Compare the ordinary scalar outputs with the expanded sequence.
SELECT n, json_to_string(json_path_query_array_tz(j, '$.event ? (@.datetime() >= $cut.date()).timestamp()', params)) AS selected,
       json_to_string(json_path_query_first_tz(j, '$cut.timestamp_tz()', params)) AS midnight,
       json_path_exists_tz(j, '$.event ? (@.datetime() == $cut.date())', params) AS at_cut,
       json_path_match_tz(j, '$.event.datetime() == $cut.date()', params) AS match_cut
FROM path_instants ORDER BY n;

SELECT n, json_to_string(json_path_query_tz(j, '$.event ? (@.datetime() >= $cut.date()).timestamp()', params)) AS selected
FROM path_instants ORDER BY n;

-- Row expansion, followed by a comparison on the serialized local date.
SELECT n, json_path_match(day_value, '$.date() == "2024-03-01".date()', parse_json('{}')) AS in_march
FROM (SELECT n, json_path_query_tz(j, '$.event.date()', params, true) AS day_value FROM path_instants) t
ORDER BY n;

ADMIN FLUSH_TABLE('path_instants');
SELECT * FROM path_local_days ORDER BY n;

SET TIME_ZONE = '-03:30';
SELECT * FROM path_local_days ORDER BY n;

SET TIME_ZONE = 'UTC';
SELECT * FROM path_local_days ORDER BY n;
DROP VIEW path_local_days;
DROP TABLE path_instants;

-- Two different instants have the same local clock during the autumn overlap.
SET TIME_ZONE = 'America/New_York';
SELECT json_to_string(json_path_query_array_tz(j, '$[*].timestamp()')) AS same_clock,
       json_to_string(json_path_query_array_tz(j, '$[*].time_tz()')) AS distinct_offsets,
       json_path_match_tz(j, '$[0].datetime() < $[1].datetime()') AS ordered_instants,
       json_path_match_tz(j, '$[1].datetime() == "2024-11-03T01:30:00".timestamp()') AS later_instant
FROM (SELECT parse_json('["2024-11-03T05:30:00Z","2024-11-03T06:30:00Z"]') AS j) t;

SET TIME_ZONE = 'UTC';

-- Silent and predicate contexts cannot turn a missing session into unknown.
SELECT json_path_query(parse_json('"2024-01-01"'), '$.timestamp_tz()', parse_json('{}'), true);
SELECT json_path_exists(parse_json('"2024-01-01"'), '$ ? (@.date() == "2024-01-01T00:00:00Z".datetime())', parse_json('{}'), true);
SELECT json_path_match(parse_json('"12:00:00"'), '$.time() == "12:00:00Z".time_tz()', parse_json('{}'), true);

-- The two-argument _tz checks always use SQL/JSON, not the legacy JSONB parser.
SELECT json_path_exists_tz(parse_json('[1]'), '[0]');
SELECT json_path_match_tz(parse_json('{}'), '$[');
SELECT json_path_query_tz(parse_json('"bad"'), '$.date()', parse_json('{}'), false);
SELECT json_path_query_array_tz(parse_json('"bad"'), '$.date()', parse_json('{}'), false);
SELECT json_path_query_first_tz(parse_json('["2024-02-29","bad"]'), 'strict $[*].date()');
SELECT json_path_exists_tz(parse_json('["2024-02-29","bad"]'), 'strict $[*].date()');
SELECT json_path_match_tz(parse_json('[true,false]'), '$[*]');
