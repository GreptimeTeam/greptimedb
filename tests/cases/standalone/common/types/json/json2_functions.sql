create table json2_function_table (
    ts timestamp time index,
    j json2,
    exponent double
) with (
    'append_mode' = 'true',
    'sst_format' = 'flat'
);

insert into json2_function_table values
    (1, '{"metrics":{"value":1,"enabled":true},"label":"one","tags":["a"]}', 2),
    (2, '{"metrics":{"value":-2.5,"enabled":false},"label":2,"tags":{"source":"b"}}', 2);

admin flush_table('json2_function_table');

insert into json2_function_table values
    (3, '{"metrics":{"value":"three","enabled":"yes"},"label":true,"tags":[1,2]}', 2),
    (4, '{"metrics":{"value":true},"label":{"name":"four"},"tags":"four"}', 2),
    (5, '{"metrics":{"value":{"nested":5}},"label":["five"],"tags":null}', 2),
    (6, '{"metrics":{"value":[6]},"label":null}', 2);

admin flush_table('json2_function_table');

admin compact_table('json2_function_table', 'swcs', '86400');

insert into json2_function_table values
    (7, '{"metrics":{"value":null},"label":"seven","extra":7}', 2),
    (8, '{"metrics":"opaque","label":8,"extra":false}', 2);

admin flush_table('json2_function_table');

insert into json2_function_table values
    (9, '{"other":9,"label":{"name":"nine"}}', 2),
    (10, '{"metrics":{"value":10},"label":"ten","extra":[10]}', 2);

-- Arrow casts Boolean values to Float64 as true = 1.0 and false = 0.0.
select abs(j.metrics.value) as abs_value from json2_function_table order by ts;

select power(j.label, 2) * 2 as scaled_label from json2_function_table order by ts;

select power(j.metrics.value, exponent) as powered_value from json2_function_table order by ts;

select coalesce(j.metrics.value, exponent) as value_or_exponent from json2_function_table order by ts;

select coalesce(
    j.metrics.value,
    j.label::double
) as mixed_value from json2_function_table order by ts;

select ts, j.label as label, signum(j.metrics.value) as value_sign
from json2_function_table
order by ts;

select ts, j.label as label
from json2_function_table
where iszero(j.metrics.value) = false
order by ts;

select count(j.metrics.value) as value_count from json2_function_table;

select sum(j.metrics.value) as value_sum from json2_function_table;

select lag(j.metrics.value) over (order by ts) as previous_value
from json2_function_table
order by ts;

drop table json2_function_table;

-- Resolve column types before choosing an overload for an untyped JSON2 path.
create table json2_overloads (
    ts timestamp time index,
    j json2,
    d double,
    b boolean,
    s string,
    f float
);

insert into json2_overloads values
    (1, '{"x":2.5,"y":true}', 3, false, 'a', 3),
    (2, '{}', 4, false, 'b', 4);

select nvl(j.x, d) as numeric_value,
       ifnull(json_get(j, 'x'), d + 1.0) as expression_value,
       nvl(j.x, s) as string_value,
       coalesce(json_get(j, 'y'), b) as boolean_value,
       nullif(j.y, b) as different
from json2_overloads order by ts;

select arrow_typeof(nvl(j.x, d)) as numeric_type,
       arrow_typeof(nvl(j.x, s)) as string_type,
       arrow_typeof(coalesce(j.y, b)) as boolean_type,
       arrow_typeof(coalesce(j.x, f)) as float_type
from json2_overloads limit 1;

drop table json2_overloads;

-- Preserve integers beyond the signed range and beyond Float64's exact precision.
create table json2_numeric_overloads (
    ts timestamp time index,
    j json2,
    legacy json,
    u bigint unsigned,
    i int,
    amount decimal(30, 2)
);

insert into json2_numeric_overloads values
    (1, '{"u":9223372036854775808,"n":9007199254740993}', '{"u":9223372036854775808}', 1, 2, 3.25),
    (2, '{"n":"invalid"}', '{}', 4, 5, 6.25),
    (3, '{"u":-1}', '{"u":-1}', 7, 8, 9.25);

select coalesce(j.u, u) as unsigned_value,
       coalesce(legacy.u, u) as legacy_value,
       coalesce(j.n, i) as signed_value,
       coalesce(json_get(j, 'n'), amount) as decimal_value
from json2_numeric_overloads order by ts;

select arrow_typeof(coalesce(j.u, u)) as unsigned_type,
       arrow_typeof(coalesce(j.n, i)) as signed_type,
       arrow_typeof(coalesce(j.n, amount)) as decimal_type
from json2_numeric_overloads limit 1;

drop table json2_numeric_overloads;
