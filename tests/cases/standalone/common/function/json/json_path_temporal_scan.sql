CREATE TABLE path_dates (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, event.day STRING),
    lookup_path STRING
);

INSERT INTO path_dates VALUES
    (1, '{"event":{"day":"2024-02-29","clock":"2024-02-28T16:00:00Z","times":["10:00:00","12:01:00"]}}', '$.event.day.date()'),
    (2, '{"event":{"day":"2024-03-01","clock":"2024-02-29T15:59:59Z","times":["23:59:59.995"]}}', '$.event.clock.timestamp_tz()'),
    (3, '{"event":{"day":"invalid","clock":null,"times":[]}}', '$.event.day.date()'),
    (4, '{"event":{"day":null}}', NULL),
    (5, NULL, '$.event.day.date()');

SET TIME_ZONE = 'Asia/Shanghai';

SELECT json_to_string(json_path_query_first(j, '$.event.day.datetime().type()', parse_json('{}'), true)) AS day_type,
       json_to_string(json_path_query_array(j, lookup_path, parse_json('{}'), true)) AS dynamic_items,
       json_to_string(json_path_query_first_tz(j, '$.event.clock.timestamp()', parse_json('{}'), true)) AS local_time,
       json_path_match_tz(j, '$.event.day.date() == $.event.clock.datetime()') AS same_instant
FROM path_dates ORDER BY ts;

SELECT json_to_string(json_path_query_tz(j, '$.event.times[*].time_tz(2)')) AS local_clock
FROM path_dates ORDER BY local_clock;

SELECT json_to_string(json_path_query_first(j, '$.event.day.date()')) AS selected
FROM path_dates WHERE json_path_exists_tz(j, '$.event.clock ? (@.datetime() >= $cut.date())', parse_json('{"cut":"2024-02-29"}')) ORDER BY ts;

ADMIN FLUSH_TABLE('path_dates');

SELECT json_to_string(json_path_query_first(j, '$.event.day.datetime().type()', parse_json('{}'), true)) AS day_type,
       json_to_string(json_path_query_array(j, lookup_path, parse_json('{}'), true)) AS dynamic_items,
       json_to_string(json_path_query_first_tz(j, '$.event.clock.timestamp()', parse_json('{}'), true)) AS local_time,
       json_path_match_tz(j, '$.event.day.date() == $.event.clock.datetime()') AS same_instant
FROM path_dates ORDER BY ts;

SELECT json_to_string(json_path_query_tz(j, '$.event.times[*].time_tz(2)')) AS local_clock
FROM path_dates ORDER BY local_clock;

SELECT json_to_string(json_path_query_first(j, '$.event.day.date()')) AS selected
FROM path_dates WHERE json_path_exists_tz(j, '$.event.clock ? (@.datetime() >= $cut.date())', parse_json('{"cut":"2024-02-29"}')) ORDER BY ts;

SET TIME_ZONE = 'UTC';

SELECT json_to_string(json_path_query_first_tz(j, '$.event.clock.timestamp()', parse_json('{}'), true)) AS utc_time,
       json_path_match_tz(j, '$.event.day.date() == $.event.clock.datetime()') AS same_instant
FROM path_dates ORDER BY ts;

SELECT json_to_string(json_path_query(j, '$.event.times[*].time(2)')) AS clock_value
FROM path_dates ORDER BY clock_value;

DROP TABLE path_dates;
