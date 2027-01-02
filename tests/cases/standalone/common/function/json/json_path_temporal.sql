-- Infer all five temporal types, preserving offsets and JSON type boundaries.
SELECT json_to_string(json_path_query_array(j, '$.datetime()')) AS dates,
       json_to_string(json_path_query_array(j, '$[*].datetime().type()')) AS types,
       json_to_string(json_path_query_first(j, '$[0].datetime().string().type()')) AS text_type
FROM (SELECT parse_json('["2024-02-29","12:13:14.230000","12:13:14-02","2024-02-29 23:59:59","2024-03-01T00:00:00Z"]') AS j) AS input;

SELECT json_to_string(json_path_query_array(parse_json('"2024-02-29 15:30:01.150"'), '$.date()')) AS day_part,
       json_to_string(json_path_query_first(parse_json('"2024-02-29T15:30:01.150"'), '$.time(1)')) AS time_part,
       json_to_string(json_path_query_first(parse_json('"2024-02-29"'), '$.timestamp()')) AS midnight,
       json_to_string(json_path_query_first(parse_json('"12:30:45.123456-00:30"'), '$.time_tz(3)')) AS half_hour;

-- Carry across midnight and leap day. Timestamp ties round away from 2000-01-01.
SELECT json_to_string(json_path_query_array(parse_json('["2024-02-29T23:59:59.995","1999-12-31T23:59:59.995","2000-01-01T00:00:00.005"]'), '$.timestamp(2)')) AS rounded,
       json_to_string(json_path_query_first(parse_json('"23:59:59.999999"'), '$.time(0)')) AS end_of_day,
       json_to_string(json_path_query_first(parse_json('"2024-12-31T23:59:59.999999+05:45"'), '$.timestamp_tz(3)')) AS next_year,
       json_to_string(json_path_query_first(parse_json('"12:30:45.000001"'), '$.time(9)')) AS micros;

-- Temporal values are not strings inside comparisons, filters, or regexes.
SELECT j @@ '$.date() == "2024-02-29"' AS unlike_types,
       j @@ '$.date() == "2024-02-29".date()' AS same_date,
       j @@ '$.date() == "2024-02-29T00:00:00".timestamp()' AS midnight,
       j @@ '$.date() != null' AS not_null,
       j @@ '$.date() < "12:30:00".time()' AS not_comparable,
       j @@ '$.date() like_regex "2024"' AS not_text,
       j @@ '$.date().string() starts with "2024"' AS text_prefix,
       j @@ '$.date().string().date() == $.date()' AS round_trip
FROM (SELECT parse_json('"2024-02-29"') AS j) AS input;

SELECT parse_json('"2024-02-29T23:30:00-02:00"') @@ '$.timestamp_tz() == "2024-03-01T01:30:00Z".datetime()' AS same_instant,
       parse_json('"12:00:00+02"') @@ '$.time_tz() < "10:00:00+00".time_tz()' AS offset_tie,
       parse_json('"00:15:00+01"') @@ '$.time_tz() < "00:00:00Z".time_tz()' AS no_wrap;

SELECT json_to_string(json_path_query_array(j, '$[*] ? (@.date() >= $cut.date())', parse_json('{"cut":"2024-02-29"}'))) AS selected,
       json_to_string(json_path_query_array(j, 'strict $[*].date()', parse_json('{}'), true)) AS prefix,
       j @? '$.date()' AS early_exit,
       j @? 'strict $[*].date()' AS strict_failure,
       j @@ 'exists($[*] ? (@.date() == "2024-03-01".date()))' AS has_march
FROM (SELECT parse_json('["2024-02-28","2024-02-29","bad","2024-03-01"]') AS j) AS input;

SELECT json_to_string(json_path_query_array(parse_json('["2024-01-01","2024-06-30"]'), '$.date() ? (@ > "2024-02-01".date())[0].type()')) AS typed_candidate,
       json_to_string(json_path_query_array(parse_json('{"d":"2024-01-01"}'), '$.keyvalue().value.datetime().type()')) AS pair_value,
       json_to_string(json_path_query_array(parse_json('"bad"'), '$.datetime()', parse_json('{}'), true)) AS suppressed,
       json_path_query_first(NULL, '$.datetime()') IS NULL AS sql_null;

-- PostgreSQL-style format templates, including compact fields and offsets.
SELECT json_to_string(json_path_query_array(parse_json('["29/02/2024","01/03/2024"]'), '$.datetime("DD/MM/YYYY")')) AS european,
       json_to_string(json_path_query_first(parse_json('"20240229"'), '$.datetime("YYYYMMDD")')) AS compact,
       json_to_string(json_path_query_first(parse_json('"2024-060"'), '$.datetime("YYYY-DDD")')) AS ordinal_day,
       json_to_string(json_path_query_first(parse_json('"29-Feb-24"'), '$.datetime("DD-Mon-YY")')) AS abbreviated;

SELECT json_to_string(json_path_query_first(parse_json('"12:03 AM"'), '$.datetime("HH12:MI AM")')) AS am_time,
       json_to_string(json_path_query_first(parse_json('"01:03 PM"'), '$.datetime("HH:MI PM")')) AS pm_time,
       json_to_string(json_path_query_first(parse_json('"2024/02/29 15:24:35.123+0530"'), '$.datetime("YYYY/MM/DD HH24:MI:SS.MSTZHTZM")')) AS custom_timestamp,
       json_to_string(json_path_query_first(parse_json('"09:20:00.012340-03:30"'), '$.datetime("HH24:MI:SS.USTZH:TZM").type()')) AS custom_type;

SELECT json_to_string(json_path_query_first(parse_json('"20240229"'), '$.datetime("YYYYDDD")')) AS padded_ordinal,
       json_to_string(json_path_query_first(parse_json('"23:59:59.9999"'), '$.datetime("HH24:MI:SS.FF3")')) AS rounded_clock,
       json_to_string(json_path_query_array(parse_json('"12:34:56.9999"'), '$.datetime("HH24:MI:SS.MS")', parse_json('{}'), true)) AS invalid_millis;

-- Non-string input, invalid calendar dates, wrong target, and malformed syntax.
SELECT json_path_query_first(parse_json('null'), '$.date()');
SELECT json_path_query_first(parse_json('"2023-02-29"'), '$.date()');
SELECT json_path_query_first(parse_json('"2024-01-01"'), '$.date().date()');
SELECT json_path_query_first(parse_json('"24:00:00"'), '$.time()');
SELECT json_path_query_first(parse_json('"12:30:00"'), '$.timestamp()');
SELECT json_path_query_first(parse_json('"2024-02-29"'), '$.datetime("DD/MM/YYYY")');
SELECT json_path_query_first(parse_json('"2024-02-29"'), '$.datetime("invalid")', parse_json('{}'), true);
SELECT json_path_query_first(parse_json('"12:30:00"'), '$.time(-1)', parse_json('{}'), true);
SELECT json_path_query_first(parse_json('"12:30:00"'), '$.time(1.5)');
SELECT json_path_query_first(parse_json('"2024-01-01"'), '$.date(1)');
