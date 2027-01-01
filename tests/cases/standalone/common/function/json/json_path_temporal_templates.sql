-- Inferred types and explicit templates must keep the same type through
-- filtering, singleton wrapping and .string(), not just print the same text.
SELECT json_to_string(json_path_query_array(j, '$[*].datetime("DD Month YYYY").type()')) AS kinds,
       json_to_string(json_path_query_array(j, '$[*].datetime("DD Month YYYY") ? (@ >= $cut.date())[0].string()', parse_json('{"cut":"2024-02-29"}'))) AS selected,
       json_path_match(j, '$[1].datetime("DD Month YYYY") == "2024-02-29".date()', parse_json('{}')) AS same_day
FROM (SELECT parse_json('["28 February 2024","29 fEbRuArY 2024","01 March 2024"]') AS j) t;

-- Short years use PostgreSQL's century cutoffs. Day 366 requires a leap year.
SELECT json_to_string(json_path_query_array(parse_json('["9","0"]'), '$.datetime("Y")')) AS one_digit,
       json_to_string(json_path_query_array(parse_json('["69","70"]'), '$.datetime("YY")')) AS two_digits,
       json_to_string(json_path_query_array(parse_json('["519","520"]'), '$.datetime("YYY")')) AS three_digits,
       json_to_string(json_path_query_array(parse_json('["2000-366","1900-366","2004-060"]'), '$[*] ? (@.datetime("YYYY-DDD").type() == "date").datetime("YYYY-DDD")')) AS leap_days;

SELECT json_to_string(json_path_query_array(parse_json('["12:00 a.m.","12:00 P.M.","01:00 p.m."]'), '$.datetime("HH12:MI A.M.")')) AS meridian,
       json_to_string(json_path_query_array(parse_json('["00:00:00UTC","12:00:00GMT","23:59:59Z"]'), '$.datetime("HH24:MI:SSTZ")')) AS zero_offsets,
       json_to_string(json_path_query_array(parse_json('["00:00:00-00:30","00:00:00+05:45"]'), '$.datetime("HH24:MI:SSTZH:TZM")')) AS offsets;

-- Quoted T is literal text, not a template token. Preserve the offset.
SELECT json_to_string(json_path_query_first(parse_json('"2024-02-29T23:59:59-03"'), '$.datetime("YYYY-MM-DD\"T\"HH24:MI:SSTZH")')) AS quoted_literal;

SELECT json_to_string(json_path_query_first(j, '$.datetime("HH24:MI:SS.FF1")')) AS p1,
       json_to_string(json_path_query_first(j, '$.datetime("HH24:MI:SS.FF2")')) AS p2,
       json_to_string(json_path_query_first(j, '$.datetime("HH24:MI:SS.FF3")')) AS p3,
       json_to_string(json_path_query_first(j, '$.datetime("HH24:MI:SS.FF4")')) AS p4,
       json_to_string(json_path_query_first(j, '$.datetime("HH24:MI:SS.FF5")')) AS p5,
       json_to_string(json_path_query_first(j, '$.datetime("HH24:MI:SS.FF6")')) AS p6
FROM (SELECT parse_json('"12:34:56.156789"') AS j) t;

-- Within a predicate bad input becomes unknown, so one bad clock does not
-- prevent selecting the next one. Direct evaluation stops at the same error.
SELECT json_to_string(json_path_query_array(j, '$[*] ? ((@.datetime().type() == "time with time zone") is unknown)')) AS invalid_clocks,
       json_to_string(json_path_query_array(j, '$[*] ? (@.datetime().type() == "time with time zone").time_tz()')) AS valid_clocks,
       json_to_string(json_path_query_array(j, 'strict $[*].datetime()', parse_json('{}'), true)) AS prefix
FROM (SELECT parse_json('["12:00:00+15:59","12:00:00+16","12:00:00+01:60","23:59:60","12:00:00.1234567","12:00:00Z"]') AS j) t;

-- Compilation failures remain visible even if the input member is absent.
SELECT parse_json('{}') @? '$.missing.datetime(1)';
SELECT parse_json('{}') @? '$.missing.datetime("")';
SELECT parse_json('{}') @? '$.missing.datetime("YYYY-MM-MM")';
SELECT parse_json('{}') @? '$.missing.datetime("YYYY-DDD-DD")';
SELECT parse_json('{}') @? '$.missing.datetime("HH24:MI TZM")';
SELECT parse_json('{}') @? '$.missing.datetime("HH24:MI:SS.FF7")';
SELECT parse_json('{}') @? '$.missing.datetime("YYYY-\"abc")';
SELECT json_path_query_first_tz(parse_json('"12:00:00"'), '$.time_tz(+1)', parse_json('{}'), true);
SELECT json_path_query_first(parse_json('"2024-01-01"'), '$.timestamp_tz(1,2)');
