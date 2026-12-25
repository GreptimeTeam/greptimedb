-- Typed JSON2 members and unexpanded arrays participate in one expression.
CREATE TABLE json_path_samples (
    ts TIMESTAMP TIME INDEX,
    j JSON2(max_auto_expanded_paths=0, baseline BIGINT),
    params JSON2
) WITH (append_mode='true');

INSERT INTO json_path_samples VALUES
    (1, '{"baseline":10,"values":[10,12,"15",null,"bad",6]}', '{"delta":3}'),
    (2, '{"baseline":8,"values":[7,8,9]}', '{"delta":1}'),
    (3, '{"baseline":0,"values":[]}', '{"delta":1}'),
    (4, '{"baseline":1}', '{"delta":1}'),
    (5, NULL, '{}');

SELECT ts,
       json_to_string(json_path_query_first(j, '$.values.size()')) AS n,
       json_to_string(json_path_query_array(j, '$.values[*].type()')) AS kinds,
       json_to_string(json_path_query_array(j, '$.values[*] ? ((@.number() - $.baseline).abs() >= $delta)', params)) AS outliers,
       json_to_string(json_path_query_first(j, '$.values[last / 2]')) AS middle_item
FROM json_path_samples ORDER BY ts;

SELECT ts,
       json_path_match(j, '$.baseline.boolean()', params) AS active,
       json_to_string(json_path_query_array(j, '$.values[*] ? (@.string() starts with "1").string()')) AS starting_with_one,
       json_to_string(json_path_query_first(j, '$delta.string()', params)) AS delta_text
FROM json_path_samples ORDER BY ts;

ADMIN FLUSH_TABLE('json_path_samples');

SELECT ts,
       json_to_string(json_path_query_first(j, '$.values.size()')) AS n,
       json_to_string(json_path_query_array(j, '$.values[*].type()')) AS kinds,
       json_to_string(json_path_query_array(j, '$.values[*] ? ((@.number() - $.baseline).abs() >= $delta)', params)) AS outliers,
       json_to_string(json_path_query_first(j, '$.values[last / 2]')) AS middle_item
FROM json_path_samples ORDER BY ts;

-- Conversion and arithmetic errors are unknown inside a predicate.
SELECT ts,
       json_path_exists(j, '$.values[*] ? ((@.number() > 0) is unknown)', params) AS invalid_sample,
       json_path_match(j, '$.values.size() / $.baseline > 0', params) AS positive_ratio
FROM json_path_samples ORDER BY ts;

-- Boolean and string methods accept typed and unexpanded scalars.
SELECT ts,
       json_path_match(j, '$.baseline.boolean()', params) AS active,
       json_to_string(json_path_query_array(j, '$.values[*] ? (@.string() starts with "1").string()')) AS starting_with_one,
       json_to_string(json_path_query_first(j, '$delta.string()', params)) AS delta_text
FROM json_path_samples ORDER BY ts;

DROP TABLE json_path_samples;

SELECT json_to_string(json_path_query_array(parse_json('[-1.5,1.5,2.1]'), '$.integer()')) AS rounded,
       json_to_string(json_path_query_first(parse_json('"9007199254740993"'), '$.bigint()+2')) AS exact_integer,
       json_to_string(json_path_query_array(parse_json('["1.25","-1.25"]'), '$.decimal(3,1)')) AS decimals,
       json_to_string(json_path_query_array(parse_json('[1.2,-1.2]'), '$.floor()')) AS floors,
       json_to_string(json_path_query_array(parse_json('[1.2,-1.2]'), '$.ceiling()')) AS ceilings;

SELECT json_to_string(json_path_query_array(parse_json('[1,2,3]'), '-$[*]')) AS negated,
       json_to_string(json_path_query_first(parse_json('"2.5"'), '($.double()+1)*2%4')) AS computed,
       json_to_string(json_path_query_first(parse_json('null'), '0.1+0.2==0.3')) AS exact_fraction;

-- Keep the fractional intermediate in binary JSON, not a floating-point display string.
SELECT json_to_string(json_path_query_first(
    json_path_query_first(parse_json('9007199254740993'), '$/2'), '$*2'
)) AS exact_roundtrip;

-- A lax existence check only evaluates through the first complete match.
SELECT json_path_exists(parse_json('[1,"bad"]'), '$[*].integer()', parse_json('{}')) AS found,
       json_path_match(parse_json('[1,"bad"]'), 'strict exists($[*].integer())', parse_json('{}')) AS strict_result,
       json_path_exists(parse_json('[1]'), '$[0,1/0]', parse_json('{}')) AS first_bound;

SELECT json_to_string(json_path_query_array(parse_json('["y","TR","off",0,2,false]'), '$.boolean()')) AS flags,
       json_to_string(json_path_query_array(parse_json('["yes","o",null,"2",-1]'), '$[*] ? ((@.boolean() == true) is unknown)')) AS invalid_flags,
       json_to_string(json_path_query_first(parse_json('9007199254740993'), '($/2).string()')) AS exact_text;

SELECT json_path_query_first(parse_json('"o"'), '$.boolean()');

SELECT json_path_query_first(parse_json('null'), '$.string()');

SELECT json_path_query_first(parse_json('1'), 'strict $.size()');

SELECT json_path_query_array(parse_json('[1,2]'), '$[*]+1');

SELECT json_path_query_first(parse_json('0'), '1/$');

SELECT json_path_query_first(parse_json('[1,"oops"]'), '$[*].number()');

SELECT json_path_query_array(parse_json('2147483648'), '$.integer()');

SELECT json_path_query_array(parse_json('{}'), '$.missing.unknown()');
