create table json2_join_same_name_left (
    ts timestamp time index,
    k string,
    j json2
)
with (
    'append_mode' = 'true'
);

create table json2_join_same_name_right (
    ts timestamp time index,
    k string,
    j json2
)
with (
    'append_mode' = 'true'
);

insert into json2_join_same_name_left values
    (1, 'a', '{"a": 1, "left_only": "kept"}');

insert into json2_join_same_name_right values
    (1, 'a', '{"a": "right", "right_only": "should be kept"}');

admin flush_table('json2_join_same_name_left');

admin flush_table('json2_join_same_name_right');

-- Each scan reads the same JSON path with its own type.
select json_get(r.j, 'a')::string, json_get(l.j, 'a')::int64
from json2_join_same_name_left l
join json2_join_same_name_right r
on l.k = r.k;

-- Only snapshot the scan projections and JSON2 read types.
-- SQLNESS REPLACE (?m)^.*Scan:\sregion=.*?"projection":\s(\[[^\]]*\]).*?"json_target_types":\s(\S+?),\s.*$ projection=$1 json_target_types=$2
-- SQLNESS REPLACE (?m)^[|+].*(?:\n|$)
EXPLAIN ANALYZE VERBOSE
select l.ts from json2_join_same_name_left l
join json2_join_same_name_right r on l.k = r.k
where json_get(l.j, 'a')::bigint = 1 and json_get(r.j, 'a') = 'right';

select
    l.j as left_json,
    r.j as right_json
from json2_join_same_name_left l
join json2_join_same_name_right r
on l.k = r.k;

-- Keep the complete left value while extracting one path on the right.
select l.j as left_json, json_get(r.j, 'a') as right_a
from json2_join_same_name_left l
join json2_join_same_name_right r
on l.k = r.k;

-- SQLNESS REPLACE (?m)^.*Scan:\sregion=.*?"projection":\s(\[[^\]]*\]).*?"json_target_types":\s(\S+?),\s.*$ projection=$1 json_target_types=$2
-- SQLNESS REPLACE (?m)^[|+].*(?:\n|$)
EXPLAIN ANALYZE VERBOSE
select l.j as left_json, json_get(r.j, 'a') as right_a
from json2_join_same_name_left l
join json2_join_same_name_right r
on l.k = r.k;

-- Two aliases of the same table read different paths from the same JSON2 column.
select json_get(l.j, 'a')::int64 as n, json_get(r.j, 'left_only') as label
from json2_join_same_name_left l
join json2_join_same_name_left r on l.k = r.k;

-- SQLNESS REPLACE (?m)^.*Scan:\sregion=.*?"projection":\s(\[[^\]]*\]).*?"json_target_types":\s(\S+?),\s.*$ projection=$1 json_target_types=$2
-- SQLNESS REPLACE (?m)^[|+].*(?:\n|$)
EXPLAIN ANALYZE VERBOSE
select json_get(l.j, 'a')::int64 as n, json_get(r.j, 'left_only') as label
from json2_join_same_name_left l
join json2_join_same_name_left r on l.k = r.k;

-- The outer query reads two renamed columns from the join projection.
select json_get(p.numeric_payload, 'a')::int64 as n,
       json_get(p.text_payload, 'a') as label
from (
    select r.j as text_payload, l.j as numeric_payload
    from json2_join_same_name_left l
    join json2_join_same_name_right r on l.k = r.k
) p;

-- SQLNESS REPLACE (?m)^.*Scan:\sregion=.*?"projection":\s(\[[^\]]*\]).*?"json_target_types":\s(\S+?),\s.*$ projection=$1 json_target_types=$2
-- SQLNESS REPLACE (?m)^[|+].*(?:\n|$)
EXPLAIN ANALYZE VERBOSE
select json_get(p.numeric_payload, 'a')::int64 as n,
       json_get(p.text_payload, 'a') as label
from (
    select r.j as text_payload, l.j as numeric_payload
    from json2_join_same_name_left l
    join json2_join_same_name_right r on l.k = r.k
) p;

-- UNION ALL takes its output name from the first input and matches the second by position.
select u.src, json_get(u.payload, 'a')::string as value
from (
    select 'left' as src, j as payload from json2_join_same_name_left
    union all
    select 'right' as src, j as other_payload from json2_join_same_name_right
) u
order by u.src;

-- SQLNESS REPLACE (?m)^.*Scan:\sregion=.*?"projection":\s(\[[^\]]*\]).*?"json_target_types":\s(\S+?),\s.*$ projection=$1 json_target_types=$2
-- SQLNESS REPLACE (?m)^[|+].*(?:\n|$)
EXPLAIN ANALYZE VERBOSE
select u.src, json_get(u.payload, 'a')::string as value
from (
    select 'left' as src, j as payload from json2_join_same_name_left
    union all
    select 'right' as src, j as other_payload from json2_join_same_name_right
) u
order by u.src;

-- Arithmetic can extract its operands remotely. The conditional right path stays local.
select 1 + json_get(l.j, 'a')::bigint as n,
       case when l.k = 'a' then json_get(r.j, 'a') end as label
from json2_join_same_name_left l
join json2_join_same_name_right r on l.k = r.k;

-- SQLNESS REPLACE (?m)^.*Scan:\sregion=.*?"projection":\s(\[[^\]]*\]).*?"json_target_types":\s(\S+?),\s.*$ projection=$1 json_target_types=$2
-- SQLNESS REPLACE (?m)^[|+].*(?:\n|$)
EXPLAIN ANALYZE VERBOSE
select 1 + json_get(l.j, 'a')::bigint as n,
       case when l.k = 'a' then json_get(r.j, 'a') end as label
from json2_join_same_name_left l
join json2_join_same_name_right r on l.k = r.k;

-- A NULL branch inherits the concrete JSON2 type in either position.
select payload, payload is null as is_null from (
    select 1 as src, j as payload from json2_join_same_name_left
    union all
    select 2, null
) u order by src;

-- SQLNESS REPLACE (?m)^.*Scan:\sregion=.*?"projection":\s(\[[^\]]*\]).*?"json_target_types":\s(\S+?),\s.*$ projection=$1 json_target_types=$2
-- SQLNESS REPLACE (?m)^[|+].*(?:\n|$)
EXPLAIN ANALYZE VERBOSE
select payload, payload is null as is_null from (
    select 1 as src, j as payload from json2_join_same_name_left
    union all
    select 2, null
) u order by src;

select payload, payload is null as is_null from (
    (select 1 as src, null as payload from json2_join_same_name_right order by ts limit 1)
    union all
    select 2, j from json2_join_same_name_left
) u order by src;

-- SQLNESS REPLACE (?m)^.*Scan:\sregion=.*?"projection":\s(\[[^\]]*\]).*?"json_target_types":\s(\S+?),\s.*$ projection=$1 json_target_types=$2
-- SQLNESS REPLACE (?m)^[|+].*(?:\n|$)
EXPLAIN ANALYZE VERBOSE
select payload, payload is null as is_null from (
    (select 1 as src, null as payload from json2_join_same_name_right order by ts limit 1)
    union all
    select 2, j from json2_join_same_name_left
) u order by src;

-- Extract a path after UNION has supplied typed NULLs.
select src, json_get(payload, 'a')::bigint as n from (
    select 1 as src, null as payload
    union all
    select 2, j from json2_join_same_name_left
    union all
    select 3, null
) u order by src;

-- SQLNESS REPLACE (?m)^.*Scan:\sregion=.*?"projection":\s(\[[^\]]*\]).*?"json_target_types":\s(\S+?),\s.*$ projection=$1 json_target_types=$2
-- SQLNESS REPLACE (?m)^[|+].*(?:\n|$)
EXPLAIN ANALYZE VERBOSE
select src, json_get(payload, 'a')::bigint as n from (
    select 1 as src, null as payload
    union all
    select 2, j from json2_join_same_name_left
    union all
    select 3, null
) u order by src;

drop table json2_join_same_name_left;

drop table json2_join_same_name_right;
