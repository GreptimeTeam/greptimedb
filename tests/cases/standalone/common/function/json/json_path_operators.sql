-- A predicate always yields one item. Only @@ tests its truth value.
SELECT parse_json('1') @? '$ > 2' AS has_false,
       parse_json('1') @@ '$ > 2' AS is_false,
       parse_json('{}') @? 'strict $.x == 1' AS has_unknown,
       (parse_json('{}') @@ 'strict $.x == 1') IS NULL AS is_unknown,
       parse_json('[1,2]') @? '$[*] ? (@ > 2)' AS no_match,
       parse_json('[1,2]') @@ 'exists($[*] ? (@ > 1))' AS matched;

-- Empty, singleton and multi-item sequences, including explicit JSON null.
SELECT parse_json('[]') @? '$[*]' AS empty_exists,
       (parse_json('[]') @@ '$[*]') IS NULL AS empty_match,
       parse_json('[false]') @@ '$[*]' AS singleton,
       (parse_json('[true,false]') @@ '$[*]') IS NULL AS multiple,
       (parse_json('[true]') @@ '$[0,0]') IS NULL AS duplicate_items,
       (parse_json('42') @@ '$') IS NULL AS not_boolean;

SELECT parse_json('null') @? '$' AS json_null_exists,
       (parse_json('null') @@ '$') IS NULL AS json_null_match,
       parse_json('null') @@ '$ == null' AS equals_null,
       (NULL @? '$') IS NULL AS null_doc_exists,
       (NULL @@ '$') IS NULL AS null_doc_match,
       (parse_json('1') @? NULL) IS NULL AS null_path_exists,
       (parse_json('1') @@ NULL) IS NULL AS null_path_match;

-- Both operators suppress structural, conversion and arithmetic errors.
SELECT parse_json('{}') @? '$.x' AS lax_missing,
       (parse_json('{}') @? 'strict $.x') IS NULL AS strict_missing,
       (parse_json('{}') @@ 'strict $.x') IS NULL AS strict_match,
       (parse_json('"bad"') @? '$.number()') IS NULL AS conversion,
       (parse_json('1') @@ '$ / 0') IS NULL AS division,
       (parse_json('1') @? '$[1/0]') IS NULL AS bad_bound;

-- Lax probes can stop early. Strict probes report a later error, but @@ can
-- still use one Boolean completed before the error. Ranges validate as a unit.
SELECT parse_json('[1,"bad"]') @? '$[*].number()' AS lax_probe,
       (parse_json('[1,"bad"]') @? 'strict $[*].number()') IS NULL AS strict_probe,
       parse_json('[1,"bad"]') @@ 'strict $[*].number().boolean()' AS prefix_match,
       parse_json('[false]') @@ 'strict $[0,1]' AS false_prefix,
       (parse_json('[false]') @@ 'strict $[0 to 1]') IS NULL AS invalid_range,
       parse_json('[1,2]') @? 'strict $.**.number()' AS recursive_probe;

-- Binary JSON from another expression is still a JSON operand. Text stays text.
SELECT json_path_query_first(parse_json('{"a":true}'), '$.a') @@ '$' AS nested_match,
       json_path_query_array(parse_json('[1,2]'), '$[*]') @? '$[1]' AS nested_exists,
       'cat!' @@ 'cat' AS term_match, 'category' @@ 'cat' AS no_term,
       'price $5' @@ '$5' AS dollar_term;

-- Operator results bind before SQL equality and null tests, but after arithmetic.
SELECT parse_json('{}') @? '$.x' = false AS missing,
       parse_json('{"x":true}') @@ '$.x' = true AS active,
       parse_json('{}') @? 'strict $.x' IS NULL AS unknown_exists,
       parse_json('[]') @@ '$[*]' IS NULL AS unknown_match,
       NOT parse_json('false') @@ '$' AS negated,
       'cat!' @@ 'cat' IS TRUE AS text_match;

-- Invalid syntax, unbound variables and invalid operand types remain errors.
SELECT parse_json('{}') @? '$[';

SELECT parse_json('{}') @@ '$[';

SELECT parse_json('{}') @? '$missing';

SELECT parse_json('{}') @@ '$.x == $missing';

SELECT parse_json('{}') @? 1;

SELECT parse_json('{}') @@ true;

SELECT '{}' @? '$.x';
