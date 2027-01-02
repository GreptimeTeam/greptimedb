-- One pair per member, in PostgreSQL JSONB key order (byte length, then bytes).
SELECT json_to_string(json_path_query_array(
    parse_json('{"long":[1,2],"x":null,"aa":{"b":true},"a":0}'), '$.keyvalue()'
)) AS pairs;

SELECT json_to_string(json_path_query_array(parse_json('{}'), '$.keyvalue()')) AS empty_pairs,
       json_path_query_first(parse_json('{}'), '$.keyvalue()') IS NULL AS no_first,
       parse_json('{}') @? '$.keyvalue()' AS no_pairs,
       parse_json('{"a":true}') @@ '$.keyvalue().value' AS sole_value;

SELECT json_to_string(json_path_query_array(
    parse_json('{"":1,"a.b":2,"é":3,"aa":4,"keyvalue":5}'), '$.KEYVALUE().key'
)) AS names,
       json_to_string(json_path_query_first(parse_json('{"keyvalue":5}'), '$.keyvalue')) AS ordinary_member;

-- Compare identities, not their storage-dependent numeric representation.
SELECT json_path_match(ids, '$[0] == $[2]', parse_json('{}')) AS repeated,
       ids @@ '$[0] != $[1]' AS distinct_siblings
FROM (SELECT json_path_query_array(parse_json('[{"x":1},{"x":1}]'), '$[1,0,1].keyvalue().id') AS ids) AS selected;

SELECT parse_json('{"a":{"x":1},"b":{"x":1}}') @@ '$.a.keyvalue().id != $.b.keyvalue().id' AS distinct_members,
       parse_json('{"a":{"x":1}}') @@ '$.*.keyvalue().id == $.a.keyvalue().id' AS via_wildcard,
       parse_json('[{"x":1}]') @@ 'strict $.**{1}.keyvalue().id == $[0].keyvalue().id' AS via_descent,
       parse_json('{"a":1}') @@ '$[0].keyvalue().id == $.keyvalue().id' AS wrapped;

SELECT json_to_string(json_path_query_array(
    parse_json('[{"x":1},{"x":1}]'), '$[*] ? (@.keyvalue().id == $[1].keyvalue().id).keyvalue().value'
)) AS one_sibling,
       json_path_match(parse_json('{"x":1}'), '$v.keyvalue().id != $.keyvalue().id', parse_json('{"v":{"x":1}}')) AS variable_root,
       json_path_match(parse_json('{}'), '$v.keyvalue().id == $v.keyvalue().id', parse_json('{"v":{"x":1}}')) AS repeated_variable;

-- Generated pairs are new objects, including pairs from the same source object.
SELECT ids @@ '$[0] == $[2]' AS same_pair, ids @@ '$[0] != $[3]' AS new_pair
FROM (SELECT json_path_query_array(parse_json('{"x":1}'), '$[0,0].keyvalue().keyvalue().id') AS ids) AS generated;

-- Lax mode unwraps once. Silent mode keeps only completed pairs.
SELECT json_to_string(json_path_query_array(parse_json('[{}, {"x":1},{"y":2}]'), '$.keyvalue().key')) AS unwrapped,
       json_to_string(json_path_query_array(parse_json('[{"x":1},2,{"y":3}]'), 'strict $[*].keyvalue().value', parse_json('{}'), true)) AS prefix,
       parse_json('[{"x":1},2]') @? '$.keyvalue()' AS early_exit,
       (parse_json('[{"x":1},2]') @? 'strict $[*].keyvalue()') IS NULL AS strict_error;

SELECT json_path_query_array(parse_json('[{"x":1}]'), 'strict $.keyvalue()');

SELECT json_path_query_array(parse_json('1'), '$.keyvalue()');

SELECT json_path_query_array(parse_json('{}'), '$.keyvalue(1)');
