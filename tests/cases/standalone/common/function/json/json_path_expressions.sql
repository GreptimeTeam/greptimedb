-- Quoted member and variable names, including punctuation, inside nested filters.
-- The inner @ is a number; the outer @ is an object; $ stays the document.
SELECT json_to_string(json_path_query_array(
    parse_json('{"min":3,"a.b":[{"x":[1,3],"tag":"ok"},{"x":[4],"tag":"no"},{"x":[2],"tag":"ok"}]}'),
    '$."a.b"[*] ? (exists(@.x[*] ? (@ >= $.min && @ < $"max value")) && @.tag starts with $"prefix!").x',
    parse_json('{"max value":5,"prefix!":"o"}'))) AS nested;

-- A true pair overrides unknown only in lax mode. Test all three truth values.
SELECT j @@ '$[*] == 1' AS lax_pair, j @@ 'strict $[*] == 1' AS strict_pair,
       j @@ 'strict $[*] == 1 || 1 == 1' AS unknown_or_true,
       j @@ 'strict $[*] == 1 && 1 == 2' AS unknown_and_false,
       j @@ '($[*] == 2) is unknown' AS unknown_pair,
       j @@ '$.missing == 1' AS empty_pair
FROM (SELECT parse_json('[1,"a"]') AS j) t;

SELECT json_to_string(json_path_query_array(j, '$[*] ? (@ == 1 || @ >= 2 && @ < 3)')) AS precedence,
       json_to_string(json_path_query_array(j, '$[*] ? (!(@ <= 1 || @ >= 3))')) AS negated,
       json_to_string(json_path_query_array(j, '$[*] ? (@ <> 2)')) AS unequal
FROM (SELECT parse_json('[1,2,3,null]') AS j) t;

-- Literal (q), case-insensitive (i), multiline (m) and dot-all (s) flags.
SELECT json_to_string(json_path_query_array(j, '$[*] ? (@ like_regex "a.b" flag "iq")')) AS literal_match,
       json_to_string(json_path_query_array(j, '$[*] ? (@ like_regex "^b$" flag "m")')) AS line_match,
       json_to_string(json_path_query_array(j, '$[*] ? (@ like_regex "^a.b$" flag "s")')) AS dot_all
FROM (SELECT parse_json('["a.b","A.B","axb","a\nb",1]') AS j) t;

-- Each last is scoped to its own array. Ranges clip, keep duplicates, and do not reverse.
SELECT json_to_string(json_path_query_array(j, '$.a[$.indices[last] to last,last - 1]')) AS local_last,
       json_to_string(json_path_query_array(j, '$.a[-2 to 1,2 to 0,2 to 9,1e0]')) AS clipped,
       json_to_string(json_path_query_array(j, '$.a[0,$.missing,1]', parse_json('{}'), true)) AS prefix
FROM (SELECT parse_json('{"a":[10,20,30,40],"indices":[0,2]}') AS j) t;

SELECT json_to_string(json_path_query_array(j, 'strict $.**{0}.x')) AS root_only,
       json_to_string(json_path_query_array(j, 'strict $.**{2 to last}.x')) AS descendants,
       json_to_string(json_path_query_array(j, '$.**{last}')) AS leaves
FROM (SELECT parse_json('{"a":[{},[],{"x":1},{"x":2}],"x":0}') AS j) t;

-- Binary arithmetic is left associative; unary signs map over sequences.
SELECT json_to_string(json_path_query_array(j, '+$[*]')) AS positive,
       json_to_string(json_path_query_array(j, '(-$[*]).abs()')) AS absolute,
       json_to_string(json_path_query_first(j, '$[0]+$[1]*4-1')) AS product_first,
       json_to_string(json_path_query_first(j, '10 - 3 - 2')) AS left_first,
       json_to_string(json_path_query_first(j, '-5.5 % 2')) AS remainder
FROM (SELECT parse_json('[2,3]') AS j) t;

SELECT json_to_string(json_path_query_array(parse_json('["1e2","-0.15"]'), '$.decimal()')) AS unconstrained,
       json_to_string(json_path_query_array(parse_json('[-1.5,1.5]'), '$.decimal(2)')) AS scale_zero,
       json_to_string(json_path_query_array(parse_json('["1","0","ye","of","F",-2]'), '$.boolean()')) AS converted,
       json_to_string(json_path_query_array(parse_json('[" true ","2",1.5,null]'), '$[*] ? ((@.boolean() == false) is unknown)')) AS invalid_flags;

-- Bound errors, non-singleton operands, invalid precision and malformed predicates.
SELECT json_path_query_first(parse_json('[1,2]'), '$[$[*]]');
SELECT json_path_query_first(parse_json('[1,2]'), '$[last + 2147483647]');
SELECT json_path_query_first(parse_json('[1,2]'), '$[2147483648]', parse_json('{}'), true);
SELECT json_path_query_array(parse_json('9.99'), '$.decimal(2,1)');
SELECT json_path_query_first(parse_json('1'), '$.decimal(1,2)', parse_json('{}'), true);
SELECT json_path_query_first(parse_json('"9223372036854775808"'), '$.bigint()');
SELECT json_path_query_first(parse_json('"NaN"'), '$.double()');
SELECT json_path_query_first(parse_json('1'), '$ % 0');
SELECT parse_json('{}') @? '$.missing.**{1 to}';
SELECT parse_json('{}') @@ '@.a == 1';
SELECT parse_json('{}') @@ '$ like_regex "abc" flag "z"';
SELECT parse_json('{}') @? '$.missing ? (@ like_regex "[")';

-- Neither syntax depth nor shared work limits can be silenced. Ten repeated
-- indexes at each of three steps produce 1,000 items; the fourth doubles it.
SELECT json_path_query_first(parse_json('1'), '((((((((((((((((( $ )))))))))))))))))', parse_json('{}'), true);
SELECT parse_json('1') @@ '$[0,0,0,0,0,0,0,0,0,0][0,0,0,0,0,0,0,0,0,0][0,0,0,0,0,0,0,0,0,0][0,0] == $[0,0,0,0,0,0,0,0,0,0][0,0,0,0,0,0,0,0,0,0][0,0,0,0,0,0,0,0,0,0].string()';
