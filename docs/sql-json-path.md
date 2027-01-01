# PostgreSQL-style SQL/JSON paths for JSON2

Target the behavior in PostgreSQL 19's [jsonpath type](https://www.postgresql.org/docs/19/datatype-json.html#DATATYPE-JSONPATH), [path language](https://www.postgresql.org/docs/19/functions-json.html#FUNCTIONS-SQLJSON-PATH) and [query functions](https://www.postgresql.org/docs/19/functions-json.html#FUNCTIONS-SQLJSON-QUERYING). This is an incremental subset, not a new persisted type or a replacement for `json_get`.

## First milestone: return matching JSON items

Expose two scalar functions with GreptimeDB's existing `json_path_` naming convention. A path is a string, not a new SQL type. Both accept JSON2 columns and the binary JSON values produced by `parse_json`. Both return binary JSON, usable by `json_to_string`, `json_get` and other JSON functions.

| Evaluation result | `json_path_query_array(doc, path)` | `json_path_query_first(doc, path)` |
| --- | --- | --- |
| No items | `[]` | SQL `NULL` |
| One JSON null | `[null]` | JSON `null` |
| One array `[1,2]` | `[[1,2]]` | `[1,2]` |
| Two numbers in order | `[1,2]` | `1` |
| SQL `NULL` argument | SQL `NULL` | SQL `NULL` |
| Invalid path, unsupported expression or strict structural error | Error | Error |

```sql
SELECT json_to_string(json_path_query_array(j, '$.books[*].price')) AS prices,
       json_to_string(json_path_query_first(j, 'strict $.books[last].title')) AS title
FROM library;
```

Start with `$`, `.key`, `."quoted key"`, `.*`, `[*]`, a single zero-based index or inclusive range per bracket, and `last` with an integer offset. Array order and duplicate values matter. Object enumeration follows the binary representation; do not depend on insertion order. Reject unsupported paths even when an earlier step has no matches.

- `lax` (default): member access unwraps at most one array level per step. Array access treats a non-array as a singleton. Missing members, wrong shapes and out-of-range positions contribute no items. Clip ranges to the actual array, including empty arrays.
- `strict`: require explicit array traversal and report structural mismatches. A successful first match does not hide an error in a later input item.
- `silent` is an independent error policy, not a synonym for `lax`. See [milestone 9](#ninth-milestone-suppress-evaluation-errors).

## How this fits GreptimeDB

1. **Storage.** `src/datatypes/src/vectors/json/builder.rs` splits v2 objects between typed Arrow children and a Parquet Variant remainder. An invalid Arrow child does not establish absence: explicit JSON nulls are preserved in the remainder. `JsonArray::project_to_v2` in `src/datatypes/src/vectors/json/array.rs` reconstructs the logical document. A path must not expose the reserved remainder field or invent JSON nulls for absent keys. The input is the **stored logical document**, not the original SQL string: `fill_missing_type_hints` in `src/datatypes/src/json.rs` inserts JSON nulls for absent declared paths on ingestion. Given `JSON2(meta.id BIGINT)` and `{"meta":{}}`, `$.meta.id` therefore matches JSON null while `$.meta.tag` matches nothing.
2. **Planning.** `src/query/src/datafusion/json_expr_planner.rs` lowers dot access to `json_get` and infers scalar types. That is useful for a single typed projection, but loses presence and cardinality for a general path. Keep the new calls as ordinary scalar UDFs registered in `src/common/function/src/scalars/json.rs`. Accept the unresolved JSON2 struct during planning. `JsonTypeConcretizeRule` defaults to the whole column as `JsonNativeType::Variant` for a direct column argument outside `json_get`. Milestone 8 narrows this for eligible constant paths. `JsonSchemaConcretizeRule` describes complete JSON2 values crossing MergeScan as `Binary`.
3. **Execution.** Evaluate over this existing logical binary input, not the physical storage struct. Use `jsonb` for binary traversal and item construction. The SQL/JSON expression parser handles accessors, filters, predicates and variables together so that a subscript can refer to its enclosing filter. Compile a constant path once per batch. Keep the ordered sequence separate from its consumer. Do not round-trip through JSON text or change the behavior of the two-argument JSONB `json_path_exists` and `json_path_match` functions.
4. **Tradeoff.** A full-document scan has a cost, but a projected scalar alone cannot distinguish missing keys from JSON null or implement implicit unwrapping. Project a complete subtree instead. The earlier `feature/sql-json-path` prototype used `sql-json-path` with a text conversion to SIMD JSON. Reconsider an external evaluator for predicates only after checking numeric precision, error handling and the effects of workspace-wide serde features.

## Second milestone: filters and predicates

Both functions take an optional third argument, a JSON object of variables. Bind them as `$name` or `$"quoted name"`. An SQL null argument produces SQL `NULL`. A non-object argument or reference to an undefined variable raises an error. `$` remains the root inside filters; `@` denotes the candidate of the innermost filter. In lax mode a filter unwraps its input array by one level. Only true passes a filter.

```sql
SELECT json_to_string(json_path_query_array(
    j, '$.spans[*] ? (@.duration > $min && @.status == "error").name',
    parse_json('{"min":1000}')
)) FROM traces;
```

- Use `==`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `&&`, `||`, `!`, `exists(path)` and `(predicate) is unknown`. AND binds tighter than OR. JSON null compares equal to itself. Other mismatched types produce unknown, as do strict structural errors inside a predicate.
- Comparisons test pairs from two sequences. A true pair takes precedence over unknown in lax mode, but unknown takes precedence in strict mode. With no pairs the result is false.
- A top-level predicate always produces **one** JSON item: true, false or null. For example, `json_path_query_array(parse_json('[1]'), '$[*] > 2')` returns `[false]`; the path `$[*] ? (@ > 2)` returns `[]` instead.
- String predicates support `starts with` and `like_regex` with flags `i`, `m`, `s` and `q`. Patterns compile with Rust `regex`, not PostgreSQL's POSIX engine. Use JSON escapes in string literals. Expression nesting is limited to 16 levels; steps and Boolean chains are iterative.

## Third milestone: ordered subscripts and recursive descent

- Subscripts can contain lists of indexes and inclusive ranges. Each input array produces items in the specified order, including duplicates. For `[1,2,3]`, `$[last,0,1 to last,1]` gives `[3,1,2,3,2]`. `last` is local to each array. Bounds can also be paths yielding one numeric value, such as `$.spans[$pos]` or `$[*] ? (@.values[@.pos] > 0)`. Fractional positions truncate toward zero. Positions must fit a signed 32-bit integer. Numeric subscript literals accept up to 38 mantissa characters and exponents from −38 to 38. The fifth milestone extends computed bounds to arithmetic expressions.
- `.**` visits the starting item at level zero and then its descendants in depth-first order. Use `.**{2}` for a single level, `.**{1 to 3}` for an inclusive range or `.**{1 to last}` for all descendants. `.**{last}` selects scalar descendants, not empty containers or the starting item.
- Prefer `strict` with recursive descent. After `.**` structural mismatches are ignored even in `strict` mode, without implicitly unwrapping arrays. For `{"a":[{"x":1},{"x":2}],"x":0}`, `strict $.**.x` gives `[0,1,2]`; `lax $.**.x` gives `[0,1,2,1,2]` because the array and its elements are both visited.
- Traversal uses an explicit stack. Per row, nested expressions share a budget of 1,048,576 work units. Accessor applications, predicates and compared pairs count against it, with an additional size charge for traversal and repeated copies. Exhaustion is an error, not a truncated result or an unknown predicate.

## Fourth milestone: existence and Boolean results

The **three- and four-argument** calls use the same SQL/JSON parser, variables and ordered sequences as the query functions. Pass `parse_json('{}')` if no variables are needed. SQL null arguments propagate SQL `NULL`.

- `json_path_exists(doc, path, vars)` tests whether the result sequence is nonempty. A predicate always yields an item, even if it is false or unknown. Use a filter to test whether any item qualifies.
- `json_path_match(doc, path, vars)` requires a single Boolean or JSON null. JSON null (including unknown) becomes SQL `NULL`; no items, multiple items or any other type raise an error.

```sql
SELECT json_path_exists(j, '$.spans[*] ? (@.duration > $min)', params),
       json_path_match(j, '$.spans[*].duration > $min', params)
FROM traces;
```

Two-argument calls retain the legacy JSONB grammar and error behavior. For example, `json_path_exists` accepts `[0]` and raises an error for malformed paths; `json_path_match` returns SQL `NULL` for malformed paths. Arity selects the dialect because a JSON2 column and binary JSON can be indistinguishable by execution time. Trying one parser and falling back to the other could silently change existing results.

## Fifth milestone: arithmetic and item methods

Expressions can combine `$`, `@`, variables, JSON scalar literals and parenthesized expressions. Unary `+` and `-` map over numeric items; binary `+`, `-`, `*`, `/` and `%` require **one numeric item on each side**. Multiplication, division and remainder bind more tightly than addition and subtraction. Operators at the same precedence associate to the left. In lax mode operands unwrap one array level. `last` is available inside subscript expressions and refers to the innermost array.

```sql
SELECT json_to_string(json_path_query_array(
           j, '$.values[*] ? ((@.number() - $.baseline).abs() >= $delta)', params
       )) AS outliers,
       json_to_string(json_path_query_first(j, '$.values[last / 2]')) AS middle_item
FROM json_path_samples;
```

| Method | Behavior |
| --- | --- |
| `.type()` | Returns `"array"`, `"object"`, `"string"`, `"number"`, `"boolean"` or `"null"` for the item itself. |
| `.size()` | Returns the array length. A non-array has size 1 in lax mode and produces a structural error in strict mode. |
| `.abs()`, `.ceiling()`, `.floor()` | Require a number, not a numeric string. |
| `.integer()`, `.bigint()` | Round numeric inputs to the nearest signed 32- or 64-bit integer, with ties away from zero. String inputs must be base-10 integer text. |
| `.number()`, `.decimal()`, `.double()` | Accept a number or numeric text. `.double()` accepts finite floating-point values; the decimal methods accept decimal and scientific notation. |
| `.decimal(p)`, `.decimal(p,s)` | Round to `s` fractional digits (default 0) before checking precision. This subset requires `1 <= p <= 28` and `0 <= s <= p`. |

Numeric methods unwrap one array level in lax mode; `.type()` and `.size()` never do. Invalid conversions, non-singleton binary operands, division by zero and numeric overflow fail the query, but become **unknown** inside a predicate. A filter therefore skips an invalid sample rather than failing the entire row. A member named `size` remains accessible as `$.size`; only `$.size()` invokes the method.

In lax mode `exists(path)` and the SQL/JSON overloads of `json_path_exists` stop after the first complete match. On `[1,"bad"]`, `exists($.number())` is true, but `exists($.number() ? (@ > 5))` is unknown: the first number fails the filter and the second conversion fails. Strict checks and queries must still report later evaluation errors. When testing a terminal unary sign, lax existence looks for any numeric operand item.

Arithmetic uses the workspace's `rust_decimal` with checked operations, a 96-bit coefficient and up to 28 fractional digits, not PostgreSQL's arbitrary-precision `numeric`. Inexact operations such as division can round differently. Stored floats enter arithmetic through their shortest round-tripping decimal representation. Results use existing binary JSON numbers; trailing decimal zeroes are not preserved. The existing `json_to_string` serializer converts decimals to `f64`, which can lose precision: `9007199254740993 / 2` is exactly `4503599627370496.5` in binary JSON but displays as `4503599627370497.0`. Pass the binary result directly into subsequent queries. No global precision feature is enabled.

## Sixth milestone: Boolean and string conversions

- `.boolean()` accepts Booleans, signed 32-bit integer spellings (zero is false), and case-insensitive Boolean strings. Strings accept `true`, `false`, `yes`, `no`, `on`, `off`, their unambiguous prefixes, and `1` or `0`. `"o"`, `" true "` and `"2"` are invalid. Unlike `.integer()`, the method does not round fractions.
- `.string()` preserves strings and formats Booleans and numbers as JSON strings. It does not serialize objects, arrays or JSON null. It formats binary decimals directly, so `($/2).string()` on `9007199254740993` returns `"4503599627370496.5"`. The spelling is based on the stored number, not necessarily the original text. Scale and exponent notation may differ from PostgreSQL, which can also affect `.boolean()` on whole-valued decimals.
- Both methods unwrap one array level in lax mode. Conversion errors become unknown inside predicates, just like numeric errors.

```sql
SELECT json_to_string(json_path_query_array(
    parse_json('["yes", 0, true, "bad", null]'), '$[*] ? (@.boolean() == true).string()'
)); -- ["yes","true"]
```

## Seventh milestone: one row per match

Use `json_path_query(doc, path [, vars])` in the `SELECT` list to expand each input row into one row per matching item. It accepts the same documents, paths and variables as `json_path_query_array`. Other selected columns repeat for each match. Use a subquery to filter, join or aggregate the expanded rows:

```sql
SELECT ts, json_to_string(span) AS slow_span
FROM (
    SELECT ts, json_path_query(
        j, '$.spans[*] ? (@.duration_ms > $min)', parse_json('{"min":1000}')
    ) AS span
    FROM traces
) AS expanded
ORDER BY ts;
```

- A call with no matches or an SQL `NULL` argument produces **zero rows**. A matching JSON null produces one row containing binary JSON null. A matched object or array also occupies one row; only the match sequence is expanded.
- Multiple set-returning calls in the same `SELECT` list advance together, not as a Cartesian product. SQL `NULL` fills the gaps when one sequence is shorter.
- Within a document, path order and duplicate positions are preserved. For example, `$[2,0,1,2]` on `[null,[1,2],3]` produces `3`, `null`, `[1,2]`, `3`. Use `ORDER BY` when ordering results across documents.
- `JsonExprPlanner` lowers the function to DataFusion's non-outer `UNNEST` over an Arrow list of binary JSON values. The evaluator builds this list from the sequence directly, without serializing and reparsing a JSON array. It still materializes the sequence and propagates evaluation errors. Direct `FROM json_path_query(...)` and correlated `LATERAL` table functions are separate planner work.

## Eighth milestone: project a subtree and avoid unnecessary match materialization

For `json_path_query_first(j, '$.meta.name')` a scan can return `{"meta": ...}` instead of rebuilding unrelated members. Keep the entire `meta` value, including its shape: it might be an array that lax member access must unwrap. A missing member yields `{}`, a present null yields `{"meta":null}`, and an SQL null document stays SQL `NULL`.

- The original optimization recognized one named member in two-argument first, array and row queries. The follow-up below extends it to all SQL/JSON consumers, including operators.
- `ProjectedVariant` is a scan-only hint, not a new encoded type. Cache keys distinguish the sorted member set; Arrow output and `MergeScan` still use binary JSON. Mito reads the selected typed branches **and** the remainder, even for a typed scalar. The remainder can carry an explicit null or additional children. Look up the selected members in the Parquet Variant before converting to JSON, then use the same merge as whole-document reconstruction. The remainder bytes still have to be read. Legacy layouts without a remainder retain whole-root reads.
- `json_path_query_first` tries the leftmost branch for lax named members, single nonnegative literal indexes and `[*]`. A miss, implicit wrapping/unwrapping, strict mode or any potentially failing later step falls back to ordinary evaluation. Lax existence probes read a bounded array prefix by index, then switch to linear traversal on long misses because `jsonb` index lookups scan from the beginning. Array and row queries still materialize all matches.

### Measurement

`cargo bench -p common-function --bench json_path` measures the UDF on batches of 128 binary documents with 8 or 128 spans. It includes argument conversion and Arrow result construction, **not** JSON2 reconstruction or DataFusion `UNNEST`. To compare revisions with the same benchmark source and a shorter local build, run this on the baseline, then replace `--save-baseline before` with `--baseline before` on the new code:

```sh
cargo bench --profile dev -p common-function --bench json_path \
  --config 'profile.dev.package.common-function.opt-level=2' \
  --config 'profile.dev.package.jsonb.opt-level=2' -- \
  --noplot --sample-size 15 --warm-up-time 0.5 --measurement-time 1 --save-baseline before
```

Local Criterion estimates in microseconds per batch against `cd25ff7337` with the same harness, rounded. These are development-profile comparisons, not release throughput guarantees.

| Workload | 8 spans, before → after | 128 spans, before → after |
| --- | ---: | ---: |
| First, `$.resource.service.name` | 31.5 → 25.5 | 31.7 → 25.6 |
| First, alternating paths | 63.5 → 50.9 | 70.3 → 55.7 |
| First, `$.spans[0].name` | 35.2 → 26.1 | 47.2 → 37.0 |
| First, `$.spans[*].name` | 100 → 26.1 | 1,631 → 42.8 |
| Exists, second span matches | 195 → 158 | 866 → 180 |
| Boolean match | 205 → 218 | 1,879 → 1,786 |
| Array, `strict $.**.name` | 451 → 456 | 5,703 → 5,780 |
| Array, all span names | 126 → 135 | 1,869 → 1,784 |
| Row lists, all span names | 102 → 110 | 1,780 → 1,737 |
| Row lists, filtered names | 363 → 337 | 5,880 → 5,372 |

The largest gains require an early match. Small unfiltered row lists and arrays were slower in this run. The full sequence remains necessary for those consumers; there is no general expansion speedup.

For a separate end-to-end check, start a standalone debug server and create `trace8(ts TIMESTAMP TIME INDEX, j JSON2(max_auto_expanded_paths=0, service STRING))`. Insert 512 documents at distinct millisecond timestamps. Each contains `service` cycling through `svc0`–`svc3`, `meta.name` set to `server`, and `spans` containing 128 objects with `name` = `span-i`, `duration` = `i` and `status` = `ok` for `i` from 0 to 127. Time these SQL requests before and after `ADMIN FLUSH_TABLE('trace8')` (one warmup, median of five local HTTP requests):

```sql
SELECT count(json_path_query_first(j, '$.service')) FROM trace8;
SELECT count(json_path_query_first(j, '$.meta.name')) FROM trace8;
SELECT count(x) FROM (SELECT json_path_query(j, '$.spans[*].name') AS x FROM trace8) t;
```

End-to-end median milliseconds on a Ryzen AI 9 HX 370, with both server and HTTP client pinned to CPUs 0–3 to avoid mixing fast and slow cores:

| Counted result | Before flush, old → new | After flush, old → new |
| --- | ---: | ---: |
| Typed `service` (512) | 359 → 16.9 | 361 → 16.3 |
| Remainder `meta.name` (512) | 359 → 17.8 | 363 → 17.0 |
| Expanded span names (65,536) | 418 → 415 | 416 → 412 |

This fixture favors pruning for the two small fields. Selecting `spans` still requires reconstructing almost the entire document. Use `EXPLAIN ANALYZE VERBOSE` to check `json_target_types`: `{"ProjectedVariant":["meta"]}` selects one subtree, while `"Variant"` reads the whole value. The list projection can run below `MergeScan` even when `UNNEST` stays above it.

### Follow-up: compare JSONPath predicates with ordinary SQL

`JsonTypeConcretizeRule` collects the first named member of **every** `$` in a literal path on a direct column. For example, `j @? '$.vals[*] ? (@ > $.score)'` reads `score` and `vals`, not the rest of `j`. This includes nested predicates, computed bounds, arithmetic, methods and `_tz` calls. The parser distinguishes `$` from `@` and `$variables`; the optimizer visits the SQL expressions supplying variables and `silent` separately. Other paths and exact `json_get` projections on the same column contribute their own members.

A bare root, root wildcard or root descent anywhere in the expression, a dynamic path, invalid syntax, a whole-document consumer or a legacy two-argument Boolean call keeps the full scan. The evaluator still handles ordering, duplicates, unwrapping, unknowns and errors. In particular, **do not substitute a typed SQL comparison** based only on the current schema: after `ALTER TABLE`, older files can contain a string, an array or a missing member at a newly declared integer path. A top-level predicate passed to `json_path_match` can return its truth value directly; a non-predicate sequence still requires the single-Boolean check.

Run the paired benchmark against an isolated standalone server. It creates and drops its own table, checks the expected count on every request, warms each plan using `EXPLAIN ANALYZE VERBOSE`, then interleaves queries in a seeded random order and reports median HTTP latency before and after flush.

```sh
python3 scripts/bench-json-path.py --rows 512 --spans 128
python3 scripts/bench-json-path.py --rows 8192 --spans 0
```

Local debug builds on the same Ryzen AI 9 HX 370, server pinned to CPUs 0–3. Median milliseconds for the fixture above, compared with `bcc9adaf7a` (five rounds for the wide baseline, seven otherwise). The SQL controls use dot access on the **same JSON2 column** on the optimized build. The string predicate on a separate ordinary `STRING` column took 15.3 ms before flush and 15.5 ms after flush for the wide fixture.

| Rows / spans, counted result | Before flush: old path → new path / SQL | After flush: old path → new path / SQL |
| --- | ---: | ---: |
| 512 / 128, `service` equality (`@@`) | 373.9 → 20.1 / 242.5 | 369.9 → 18.4 / 16.4 |
| 512 / 128, same equality as a filter (`@?`) | 371.6 → 20.8 / 242.5 | 371.7 → 19.1 / 16.4 |
| 512 / 128, same equality with a variable | 372.9 → 20.2 / 242.5 | 369.1 → 19.5 / 16.4 |
| 512 / 128, `meta.name` equality | 371.7 → 20.9 / 242.9 | 369.0 → 19.8 / 239.0 |
| 512 / 128, `score >= 50` | 374.3 → 19.4 / 242.5 | 368.6 → 18.9 / 16.3 |
| 512 / 128, `active` | 371.1 → 19.2 / 241.6 | 370.3 → 18.6 / 15.4 |
| 512 / 128, `service` and `score` | 371.4 → 20.9 / 243.9 | 370.4 → 19.5 / 17.8 |
| 512 / 128, count `j.service` filtered by `score` | 369.4 → 20.2 / 242.2 | 372.8 → 19.7 / 15.7 |
| 512 / 128, first `service` | 17.3 → 16.0 / 238.3 | 16.7 → 15.5 / 13.4 |
| 8,192 / 0, `service` equality | 72.9 → 36.6 / 42.2 | 131.8 → 60.5 / 17.4 |
| 8,192 / 0, `service` and `score` | 74.4 → 44.5 / 44.5 | 134.8 → 76.5 / 18.3 |

The wide fixture measures avoidance of an unrelated array. The original dot-access scan also converts the remainder in memory and for unexpanded fields on disk. After flush, a declared scalar SQL projection can skip the remainder entirely; a JSONPath projection cannot. The compact fixture exposes the remaining gap: the JSONPath scan reconstructs binary objects and evaluates per row instead of applying an Arrow comparison to an already typed array. For compact `service` equality the filter alone took about 23 ms versus 0.43 ms in the SQL plan. These debug measurements are not release throughput estimates.

### Integration with Parquet leaf filtering

On `main` at `c1d27758e8`, Mito can prune row groups and prefilter rows for eligible SQL `json_get` predicates, including dot access. Remainder-only paths can prefilter but have no single leaf for statistics. These optimizations do not recognize SQL/JSON predicates. The earlier SQL timings above predate this work. On this newer base the wide, flushed `j.meta.name = 'svc1'` SQL control took 70.8 ms, not 239.0 ms: its scan discarded 384 of 512 rows before reconstructing the projected values.

Projection and filtering must work together. For example:

```sql
SELECT count(json_path_query_first(j, '$.spans[0].name'))
FROM samples WHERE j.score = 99;
```

The scan needs `score` and `spans`. The `score` read is identical to that of a full binary document because the projection preserves complete top-level members. Mito can therefore bind `j.score` to its physical leaf and filter rows before reconstructing `spans`. Both the materialized and remainder binding paths check membership by the **first literal key**, not a dotted prefix. The usual per-file schema, type and layout checks and residual SQL filter still apply.

Median milliseconds after flush (same debug benchmark setup, seven rounds, all builds based on `c1d27758e8`). The columns compare the five-PR stack integrated with `main` (`c75430bba0`), the same stack with member projection (`5abdfb4f1a`), and the same code with projected-member binding enabled (`f68b39e93a`). The counts are from `EXPLAIN ANALYZE VERBOSE` on the last build.

| Rows / spans, counted result | Stack | Member projection | Projection + binding | Rows prefiltered |
| --- | ---: | ---: | ---: | ---: |
| 512 / 128, `select_spans` | 20.6 | 335.6 | 20.7 | 507 |
| 512 / 128, `select_service` | 21.6 | 19.3 | 17.1 | 507 |
| 8,192 / 0, `select_service` | 18.7 | 54.4 | 18.3 | 8,111 |
| 512 / 128, `@@` service equality | 339.6 | 19.0 | 18.6 | 0 |
| 8,192 / 0, `@@` service equality | 123.6 | 57.0 | 56.0 | 0 |

At `f68b39e93a` this restored **SQL** filters alongside JSONPath projections. It did not translate `@@` or `@?` to SQL comparisons or prefilter memtables. The compact, flushed `@@` case still evaluated all 8,192 documents, versus 2,048 surviving rows for ordinary SQL.

### Benchmark against PostgreSQL 18

Use `scripts/bench-json-path-postgres.py` to compare **warm, single-client query latency** for GreptimeDB `JSON2` and PostgreSQL 18 `jsonb`. This measures the whole query, including planning, storage, JSONPath evaluation and one round trip. It is not a parser microbenchmark or a concurrent throughput test.

Run a **release** build of standalone GreptimeDB and a production build of PostgreSQL 18 on the same host, with the same CPU and memory budgets. Use isolated databases and the same connection transport. Record the build revisions, CPU affinity, worker settings and PostgreSQL JIT configuration. Do not compare the debug timings above with an optimized PostgreSQL server.

```sh
# Set credentials through libpq, e.g. ~/.pgpass. Both users need CREATE TABLE.
export GREPTIME_DSN='host=127.0.0.1 port=4003 dbname=public user=greptime sslmode=disable'
export POSTGRES_DSN='host=127.0.0.1 port=5432 dbname=postgres user=postgres sslmode=disable'
bench=scripts/bench-json-path-postgres.py

# Match row counts across widths before testing larger scans.
for width in 0 8 128; do
  uv run "$bench" --rows 8192 --spans "$width" --phase both \
    --csv "width-$width.csv" --plans "plans-$width"
done
# Remove the GreptimeDB type hints. PostgreSQL still reads the same jsonb.
uv run "$bench" --rows 8192 --spans 128 --layout remainder --csv remainder.csv
# Scale up only scalar predicates so array expansion doesn't dominate the run.
uv run "$bench" --rows 262144 --cases round_trip scalar member_sql match exists nested compound --csv scale.csv
# Separate indexed experiment; check whether PostgreSQL chose the GIN index.
uv run "$bench" --rows 65536 --spans 8 --pg-gin --cases match exists select_path --plans plans-gin --csv gin.csv
```

| Question | Cases and interpretation |
| --- | --- |
| What is the baseline? | `round_trip` runs `SELECT 1`; `scalar` filters a separate string column; `member_sql` uses `j.service` or `j->>'service'`. All equality filters select roughly 25%. |
| Does width matter for a single key? | Compare `match` (`@@`), `exists` (`@?` with a filter), `first` and `nested` with zero, eight and 128 unrelated spans. Only `service` and `score` are declared in the typed layout. |
| What does more complex evaluation cost? | `compound` reads two members; `variable` passes a constant variables object; `dynamic` alternates equivalent paths stored as text, including PostgreSQL's cast to `jsonpath`. `date` parses dates and `keys` expands `.keyvalue()` results. |
| Does existence stop early? | `early`, `late` and `miss` look for the first, last or absent duration with `@?`. Compare within the same width. `array` counts constructed arrays; `expand` counts every emitted item. |
| Can the scan avoid reconstructing rejected rows? | `select_sql` and `select_path` both extract the first span name on about 1% of rows. Only the predicate changes: native member access versus `@@`. Inspect rows filtered before reconstruction, not just elapsed time. |

The runner creates uniquely named tables, inserts identical JSON text and drops both tables on exit. It runs `VACUUM ANALYZE` on PostgreSQL. There is no user-created index by default; `--pg-gin` adds `jsonb_path_ops` without forcing a plan. `--phase both` repeats the PostgreSQL control before and after **GreptimeDB's** explicit flush. Check the saved plans for automatic flushes, leaf prefilter counts, PostgreSQL buffers and index use. The repeated span payload is compressible; width is not physical bytes read. For a second layout, add `--vary-spans` with a positive span count. This adds a unique integer to every element, alternating between `attempt` and `worker`. The position of `duration` in sorted object keys changes without moving the matching element. This fixture is wider, so compare builds within each layout.

Each server uses one persistent psycopg simple-query connection. The runner shuffles workloads and the order within each engine pair using the same seed. It excludes loading, index creation, plans and three warmup rounds, checks the expected scalar on every request, then reports median milliseconds and the ratio of medians (GreptimeDB / PostgreSQL). The CSV contains all timed samples. Use `--rounds 101` for tail comparisons; p95 is suppressed below 20 rounds. Compare `match / member_sql` within each engine as well as absolute latency across engines. A large `scalar` gap is not evidence of a JSONPath evaluator regression.

#### Release measurements against PostgreSQL 18.7

GreptimeDB `f55a4c9dd4` (`cargo build --locked --release --bin greptime`), standalone, versus PostgreSQL 18.7 on a Ryzen AI 9 HX 370. Both servers were pinned to physical cores 0–3, the client to 4–7, using loopback TCP without TLS. GreptimeDB used four global workers. PostgreSQL used 128 MiB of shared buffers, up to two parallel workers per gather, and no JIT provider. These are **median milliseconds per query** over 21 measured rounds after three warmups (seed 11). Counts were checked on every run. The wide scalar and array workloads ran in separate batches on identical generated data.

Flushed, typed JSON2 versus unindexed `jsonb`, 8,192 documents. Each cell is **GreptimeDB / PostgreSQL** in ms, not a speedup.

| Query | No spans | 8 spans | 128 spans |
| --- | ---: | ---: | ---: |
| Separate string column | 2.98 / 0.77 | 3.51 / 1.33 | 3.45 / 1.80 |
| Native JSON member equality | 3.11 / 1.08 | 3.53 / 1.75 | 3.82 / 10.01 |
| `@@` service equality | 6.66 / 1.29 | 7.08 / 2.97 | 7.37 / 10.13 |
| `@?` service filter | 7.14 / 1.50 | 7.66 / 3.35 | 7.59 / 10.80 |
| `@@` nested equality | 9.32 / 1.24 | 9.87 / 3.02 | 10.01 / 10.78 |
| `@@` two members | 7.78 / 1.21 | 8.21 / 3.05 | 8.34 / 10.70 |
| First service | 4.70 / 1.20 | 5.06 / 1.97 | 5.28 / 10.16 |
| Dynamic `@@` | 18.23 / 3.38 | 53.32 / 5.57 | 554.83 / 13.28 |
| `@?` first span matches | — | 42.36 / 3.71 | 540.94 / 10.84 |
| `@?` last span matches | — | 52.80 / 7.59 | 700.98 / 62.20 |
| `@?` no span matches | — | 52.53 / 7.11 | 699.68 / 61.87 |
| Collect names in an array | — | 44.51 / 5.38 | 610.38 / 40.19 |
| Expand names into rows | — | 44.63 / 8.03 | 602.77 / 62.72 |
| First span name, SQL score filter | — | 4.10 / 2.07 | 8.87 / 10.43 |
| First span name, `@@` score filter | — | 42.80 / 2.25 | 541.37 / 10.32 |

Literal member projection kept GreptimeDB's `@@` equality nearly flat as unrelated arrays grew. This did not hold when reading the array itself. For the first-span existence probe, one wide `EXPLAIN ANALYZE VERBOSE` attributed 541 ms to the scan and 6.5 ms to the filter. Short-circuiting the filter does not avoid constructing the `spans` member. For the selective extraction, the SQL filter discarded 8,110 rows before reconstruction while `@@` passed all 8,192 to the filter. Both returned 82 matches. The prefilter advantage depends on storage: with eight spans **before** flush these two GreptimeDB queries took 41.33 and 41.91 ms respectively.

Two controls on the 128-span fixture isolate the storage effects. **Before flush**, GreptimeDB took 7.43 ms for literal `@@` service equality but 368.13 ms for native member access. With **no type hints after flush**, the same queries took 9.70 and 101.68 ms. The fast 3.82 ms native member read in the table above requires the flushed, typed layout. The SQL and JSONPath score filters both took about 535 ms before flush.

At 262,144 compact rows, GreptimeDB's native member comparison took **4.66 ms** versus PostgreSQL's **12.33 ms**, but `@@` took **44.28 ms** versus **15.35 ms**. The native GreptimeDB scan prefiltered 196,608 rows; `@@` evaluated every document. PostgreSQL launched two parallel workers for both queries. This distinguishes the per-row JSONPath cost from fixed query overhead.

Separate index control: run `--rows 65536 --spans 8 --cases match exists select_sql select_path` with and without `--pg-gin`. Only PostgreSQL gets the index. Its plans confirmed bitmap index scans for the three JSONPath predicates and a sequential scan for the native SQL predicate.

| Query | GreptimeDB baseline | PostgreSQL, no GIN | PostgreSQL, GIN available |
| --- | ---: | ---: | ---: |
| `@@` service equality | 23.28 | 17.40 | 8.98 |
| `@?` service filter | 23.75 | 17.32 | 8.69 |
| First span name, SQL score filter | 7.28 | 9.11 | 9.16 |
| First span name, `@@` score filter | 302.71 | 10.33 | 1.32 |

### Direct `@@` filtering on materialized JSON2 leaves

For a top-level filter such as `WHERE j @@ '$.score == 99'`, `JsonPathFilter` uses the SQL/JSON parser to extract a chain of named members, a comparison and a scalar literal. The operator must have its normal empty variables object and `silent = true`. A literal dot in a quoted member stays part of the key. Equality supports strings, Booleans and exact `Int64` literals; integer comparisons also support `<`, `<=`, `>` and `>=`. Unary expressions, including a leading minus, stay in the evaluator.

Mito checks the path **per SST**. Only a matching scalar in the flat V2 layout and a binary read target retaining the complete member qualify. The existing materialized leaf binding then supplies row-group statistics and, when enabled and worthwhile, an Arrow prefilter. The original SQL/JSON predicate still runs above the scan. A historical file containing `{"score":[99]}` must use the evaluator: lax comparison can match the array even if the current schema declares `score BIGINT`.

The proof preserves which rows pass a filter, not every scalar truth value. Neither a missing key nor JSON null satisfies these comparisons against a non-null literal. In contrast, JSON null **does** satisfy `!= 99`. Never substitute this test inside `NOT`, `IS FALSE` or an arbitrary Boolean expression. `@?` checks for an item, including a false result, so it is not a match filter. Remainder-only paths, dynamic paths, variables, methods, compound JSONPath predicates and memtables do not use this optimization.

#### Release results with the direct filter

The follow-up repeated 68 workload/configuration combinations (1,428 measured query pairs) with the same hardware, CPU allocation, runner and PostgreSQL 18.7 settings. All counts matched. **Before** is the `f55a4c9dd4` run above, not interleaved with the new build. **After**, native GreptimeDB SQL and unindexed PostgreSQL `@@` are from the follow-up run. Times are median milliseconds after flush with typed leaves. Native SQL uses `j.service` or `j.score` on the same JSON2 column, not a separate scalar column.

| `@@` query | Rows × spans | Before | After | Native SQL | PostgreSQL `@@` | Rows prefiltered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Service equality | 8,192 × 0 | 6.66 | 4.02 | 3.15 | 1.50 | 6,144 |
| Service equality | 8,192 × 128 | 7.37 | 4.49 | 3.69 | 10.41 | 6,144 |
| Service equality | 262,144 × 0 | 44.28 | 14.22 | 4.56 | 15.30 | 196,608 |
| First span name, score filter | 8,192 × 8 | 42.80 | 3.44 | 3.66 | 1.93 | 8,110 |
| First span name, score filter | 8,192 × 128 | 541.37 | 8.60 | 9.01 | 11.11 | 8,110 |
| First span name, score filter | 65,536 × 8 | 302.71 | 6.89 | 6.95 | 11.16 | 64,880 |

For the 128-span score filter, `EXPLAIN ANALYZE VERBOSE` showed 82 rows entering the residual `json_path_match` instead of 8,192. Avoiding array reconstruction for rejected rows accounts for the roughly 63× speedup. This is **not** faster array traversal. With the same data but no materialized score, `select_path` still took 536.51 ms and prefiltered zero rows. Before flush on the eight-span, 8,192-row fixture it took 42.06 ms. On the 65,536-row fixture with PostgreSQL GIN enabled, PostgreSQL used a bitmap index scan and took 1.51 ms versus GreptimeDB's 6.99 ms.

A separate check compared 108 filters on 1,024 documents across old remainder-only files, newly typed files and a memtable, then repeated them after flushing. Both phases returned the same 37,219 rows across queries. Row IDs matched PostgreSQL 18.7 and the projected arrays matched the previous GreptimeDB release build.

### Direct array existence checks on the Variant remainder

For `j @? '$.spans[*] ? (@.duration == 0)'` the scan can look for a matching object directly in the Parquet Variant list. It converts only the first matching object, or supplies an empty array after a complete miss. The original existence function still evaluates the projected document. This is a scan projection, not a row filter: `NOT`, Boolean results in the select list, and SQL NULL still work. `EXPLAIN` shows `ArrayProbe` with the member, field and literal. The field and value are part of the scan cache key.

Only a lax existence call with this exact sequence of steps and an integer literal qualifies. Different consumers of the column force a complete member projection or a whole-document read. Missing fields, arrays requiring implicit unwrapping, non-integer values and non-array members encountered during the probe fall back to the original conversion. Large lists and large estimated decoded payloads also fall back to preserve the evaluator's work limit. Explicit Arrow list columns, strict paths, dynamic paths, `@@`, retrieving matches and expanding arrays into rows do not use this shortcut.

#### Initial release measurements for array probes

Using the same setup as the PostgreSQL 18.7 comparison, run `scripts/bench-json-path-postgres.py --rows 8192 --spans 128 --cases early late miss match select_path` and repeat with `--spans 8 --phase both`. The baseline is the release binary built from the engine changes in `c48328bf1a` before commit. The builds ran separately, each paired with unindexed PostgreSQL. Every case ran three warmups and 21 timed rounds. All 315 pairs per build returned the expected counts. Times below are medians in milliseconds; the PostgreSQL column is from the new run.

| Spans | Phase | Match position | Baseline | Array probe | PostgreSQL |
| ---: | --- | --- | ---: | ---: | ---: |
| 8 | Before flush | First | 41.97 | 12.28 | 3.86 |
| 8 | Before flush | Last | 46.96 | 23.49 | 7.80 |
| 8 | Before flush | None | 46.67 | 19.12 | 7.59 |
| 8 | After flush | First | 42.00 | 13.65 | 3.28 |
| 8 | After flush | Last | 52.48 | 24.64 | 7.45 |
| 8 | After flush | None | 52.36 | 18.89 | 6.91 |
| 128 | After flush | First | 561.08 | 14.55 | 10.91 |
| 128 | After flush | Last | 726.80 | 212.51 | 63.30 |
| 128 | After flush | None | 721.50 | 206.14 | 63.45 |

The early hit avoids decoding the remaining 127 objects. In this initial version, a late hit or miss visited every element and was more than three times slower than PostgreSQL. The wide `@@` controls changed from 4.78 to 4.73 ms for service equality and 9.56 to 9.10 ms for selective extraction. Before flush on the eight-span fixture, the service control rose from 6.32 to 6.84 ms. These controls do not use the probe.

Separately, 54 queries over 1,024 mixed documents returned 50,233 rows per phase. Values and row IDs matched both the baseline and PostgreSQL 18.7 with a mixture of SSTs and in-memory data, and again after flush.

#### Reducing work on late hits and misses

The initial probe called `VariantList::iter_try()`, which recursively validates every visited element, including its unrelated fields. The revised probe uses the same shallow `iter()` traversal as `VariantToJson` on the stored JSON2 remainder. It finds the requested field's position in the first object and checks the name at that position on every subsequent object. If the position is out of bounds or the name changes, it looks up the field by name. A missing field or unsupported value still sends the original array to the evaluator. The position is local to a single list, never shared across rows or batches.

The two release runs below compare the **initial probe**, not the original full conversion, with the revised traversal. Repeat the five cases above with `--seed 11` (initial build first) and `--seed 29` (revised build first), adding a third fixture with `--spans 128 --vary-spans`. The same three warmups and 21 timed rounds gave 1,680 checked GreptimeDB/PostgreSQL pairs across both builds. We excluded batches with observed concurrent compilation and reran affected comparisons. Each cell shows the two medians in milliseconds, seed 11 / seed 29. PostgreSQL 18.7 is unindexed and paired with the revised build.

| Spans and layout | Phase | Match | Initial probe | Revised probe | PostgreSQL |
| --- | --- | --- | ---: | ---: | ---: |
| 8 fixed | Before flush | First | 13.07 / 14.60 | 12.11 / 11.42 | 2.94 / 3.27 |
| 8 fixed | Before flush | Last | 24.75 / 24.63 | 15.38 / 14.71 | 7.18 / 7.53 |
| 8 fixed | Before flush | None | 20.19 / 21.37 | 10.36 / 10.25 | 7.06 / 7.53 |
| 8 fixed | After flush | First | 14.78 / 15.01 | 12.63 / 13.12 | 2.89 / 2.94 |
| 8 fixed | After flush | Last | 27.79 / 27.20 | 15.81 / 17.44 | 7.02 / 7.26 |
| 8 fixed | After flush | None | 20.28 / 19.93 | 10.14 / 9.80 | 6.99 / 7.31 |
| 128 fixed | After flush | First | 15.53 / 15.21 | 12.74 / 13.72 | 10.47 / 10.88 |
| 128 fixed | After flush | Last | 233.55 / 223.67 | 67.30 / 72.14 | 62.43 / 64.48 |
| 128 fixed | After flush | None | 226.19 / 215.81 | 61.06 / 66.55 | 62.47 / 63.98 |
| 128 varied | After flush | First | 25.82 / 25.46 | 22.87 / 23.77 | 15.50 / 15.07 |
| 128 varied | After flush | Last | 271.62 / 271.27 | 94.04 / 97.34 | 67.76 / 70.44 |
| 128 varied | After flush | None | 262.55 / 263.63 | 85.53 / 88.84 | 67.75 / 70.44 |

On 128 fixed elements the last hit improved 3.1–3.5× and a miss 3.2–3.7×. Misses were within 4% of PostgreSQL in both runs, not consistently faster. The PostgreSQL last-hit control itself moved from 67.50 to 62.43 ms between builds at seed 11, so the reversed run is an important check. On varied arrays the revised last hit and miss were still about 38–39% and 26% slower than PostgreSQL. Small arrays remained slower too. The fixed 128-element `@@` controls stayed close between builds: revised service equality took 4.56 / 4.31 ms, selective extraction 8.82 / 8.89 ms. Plans still filtered 6,144 and 8,110 rows respectively before reconstruction.

Another 315 checked pairs at seed 29 covered all compact cases at 8,192 rows and `member_sql match exists` at 262,144 rows, without spans. The larger run took 4.37 / 14.04 / 46.30 ms in GreptimeDB versus 12.06 / 15.13 / 16.04 ms in PostgreSQL, respectively. These are controls, not array speedups.

For correctness, we repeated the 54-query comparison on the original 1,024 mixed documents and on 1,024 more with varying key positions, decoy values and missing fields. Across mixed and flushed storage, all 200,648 rows matched both earlier GreptimeDB builds and PostgreSQL 18.7.

### Projecting string fields for array collection and row expansion

For `json_path_query_array(j, '$.spans[*].name')` and the SELECT-list `json_path_query` equivalent, the scan can retain only `name` in each object. For example, `{"spans":[{"name":"a","duration":2},{"duration":3,"name":"a"}]}` becomes `{"spans":[{"name":"a"},{"name":"a"}]}`. The evaluator still sees the original array shape, order and duplicates. It collects the items or passes them to the existing non-outer `UNNEST`. This differs from an existence probe, which can stop at one match.

`EXPLAIN` shows `ArrayField` for a literal lax path with exactly a named root member, `[*]` and a named child. The `_tz` variants qualify too. The field name is part of the scan cache key. Different requests on the same column, including a probe and a field projection, require complete members or a full document. The reader does not bind SQL leaf filters against a partial array.

When the array lives entirely in the Variant remainder, the reader borrows short and long strings and reuses one-field JSON objects within a batch. A missing field, non-string value, non-object element, non-array member or oversized list falls back to converting the entire original member for that row. Explicit Arrow branches still use ordinary reconstruction. Strict paths, dynamic paths, `json_path_query_first` and subsequent path steps do not request this projection.

#### Array field release measurements

Compare the release engine from `6971f6b7c4` with the field projection on the same hardware and transport as above. Run `uv run scripts/bench-json-path-postgres.py --rows 8192 --spans 128 --cases expand array first early select_path` and repeat with `--vary-spans` and with `--spans 8 --phase both` instead of 128 spans. The three warmups and 21 timed rounds at seed 11 produced 840 checked pairs across both builds. The table shows medians in ms. PostgreSQL 18.7 is unindexed and measured alongside the revised build. `expand` counts all returned items (1,048,576 for 128 spans); `array` counts non-null result arrays (8,192). Neither transfers the expanded payload to the client.

| Spans and layout | Phase | Operation | Baseline | ArrayField | PostgreSQL |
| --- | --- | --- | ---: | ---: | ---: |
| 8 fixed | Before flush | Expand | 44.12 | 13.97 | 7.81 |
| 8 fixed | Before flush | Collect | 44.11 | 13.91 | 5.98 |
| 8 fixed | After flush | Expand | 43.61 | 14.08 | 7.71 |
| 8 fixed | After flush | Collect | 43.14 | 14.01 | 5.89 |
| 128 fixed | After flush | Expand | 617.15 | 140.89 | 61.05 |
| 128 fixed | After flush | Collect | 616.44 | 148.86 | 39.94 |
| 128 varied | After flush | Expand | 717.86 | 163.32 | 64.72 |
| 128 varied | After flush | Collect | 706.97 | 169.41 | 46.15 |

A second run on 128 fixed elements reversed the build order with `--seed 29` (210 more checked pairs). Expansion went from 609.42 to 143.96 ms versus 61.79 ms on PostgreSQL. Collection went from 611.00 to 148.97 ms versus 39.52 ms. The two runs agree on a 4.2–4.4× speedup for expansion and 4.1× for collection, still above the 100 ms target. The `first` and `select_path` controls moved in the opposite direction in the repeat, from 5.56 to 5.33 ms and 9.21 to 8.87 ms.

On 128 fixed elements, `EXPLAIN ANALYZE VERBOSE` showed `ArrayField` on both extraction scans. The row projection still took 59 ms and the array aggregate 69 ms. In this first version the scan still encoded intermediate objects and the evaluator decoded them. The first-hit probe control changed from 13.71 to 13.42 ms, the `first` service control from 5.33 to 5.57 ms and `select_path` from 9.05 to 9.18 ms. On eight spans after flush, the latter two rose from 4.76 to 5.18 ms and 3.55 to 3.76 ms respectively.

Separately, 32 queries over 1,024 randomized documents returned 90,512 rows with mixed storage and again after flush. Results matched the baseline and PostgreSQL 18.7, including JSON null versus SQL NULL, order within collected arrays, and duplicate counts in expanded rows.

#### Returning array results directly from Variant

`ArrayResult` removes the intermediate one-field objects for a region-local projection or aggregate directly above an unfiltered Mito scan. Only two-argument calls qualify. All uses of the column must agree on the literal lax path and on the result type. Multiple consumers asking for both collection and expansion keep `ArrayField`; a different field or a full-document use still requires a complete read. A sort between the projection and the scan can also prevent direct output.

The scan returns an internal struct with `result` and `document` fields. For a bounded list of objects with string values, it borrows the strings, then writes a JSONB array (`BinaryView`) for collection or one JSONB string per child (`List<BinaryView>`) for expansion. A row commits only after the last element passes validation. An empty list is a successful non-null result. If any element fails, the scan instead supplies the original member in `document`. An explicit branch or legacy layout uses normal reconstruction. SQL NULL makes both fields null.

The region planner selects `CASE WHEN result IS NOT NULL THEN result ELSE original_call(document, path) END` before the distributed boundary. This leaves fallback evaluation, including resource errors, in the original expression context. The struct does not cross `MergeScan`, and the existing `UNNEST` still controls row expansion and padding. The scan cache distinguishes collection from expansion, the selected field and ordinary member projections. No stored layout or wire format changes.

#### Direct result release measurements

Repeat the `ArrayField` workloads with fresh runs of the `6971f6b7c4` baseline and the direct result build. These are separate measurements from the intermediate checkpoint above. Each cell below is a median in ms over 21 rounds. PostgreSQL 18.7 ran unindexed alongside the direct result build. Exclude and rerun batches that overlap compilation.

| Spans and layout | Phase | Seed | Operation | Baseline | ArrayResult | PostgreSQL |
| --- | --- | ---: | --- | ---: | ---: | ---: |
| 8 fixed | Before flush | 11 | Expand | 44.13 | 9.81 | 7.95 |
| 8 fixed | Before flush | 11 | Collect | 44.09 | 8.39 | 5.46 |
| 8 fixed | After flush | 11 | Expand | 44.46 | 9.62 | 7.37 |
| 8 fixed | After flush | 11 | Collect | 43.55 | 7.94 | 4.80 |
| 128 fixed | After flush | 11 | Expand | 617.45 | 81.99 | 61.32 |
| 128 fixed | After flush | 11 | Collect | 620.31 | 72.06 | 39.79 |
| 128 varied | After flush | 11 | Expand | 717.56 | 98.48 | 64.89 |
| 128 varied | After flush | 11 | Collect | 709.15 | 88.88 | 46.40 |
| 128 fixed | After flush | 29 | Expand | 611.99 | 82.83 | 62.18 |
| 128 fixed | After flush | 29 | Collect | 611.88 | 73.04 | 40.80 |
| 128 varied | After flush | 29 | Expand | 718.06 | 98.45 | 65.04 |
| 128 varied | After flush | 29 | Collect | 707.29 | 88.56 | 46.57 |

The repeat reversed the build order with `--seed 29` for both 128-element layouts (420 checked pairs in addition to 840 at seed 11). Both runs met the 100 ms median target, though expansion with changing field positions has little margin. On fixed arrays the speedup over the baseline was 7.4–7.5× for expansion and 8.4–8.6× for collection. GreptimeDB still took 1.33–1.34× and 1.79–1.81× as long as PostgreSQL respectively. The varied layout widened those ratios to 1.51–1.52× and 1.90–1.92×.

On 128 fixed elements at seed 11 the region projection took 27 µs and the region aggregate took 16 µs. `EXPLAIN ANALYZE VERBOSE` showed `ArrayResult` with `rows: true` and `rows: false` respectively. Scan times were 76 and 69 ms. The separate `early`, `first` and `select_path` controls changed from 13.47 to 13.16 ms, 5.70 to 5.50 ms and 9.44 to 9.07 ms. Selective extraction before flush remains expensive (41.50 ms for eight spans versus 1.60 ms on PostgreSQL).

For correctness, repeat the 32-query comparison against PostgreSQL 18.7, the baseline and the intermediate `ArrayField` build. Sort results on the client to avoid introducing a sort below the projection. Verify that `ArrayResult` ran for both collection and expansion, but not `json_path_query_first`. All 181,024 rows matched across mixed and flushed storage.

## Ninth milestone: suppress evaluation errors

All five functions accept `(doc, path, vars, silent)`. Use `parse_json('{}')` when there are no variables. The fourth argument is a Boolean literal or column. Omitting it or passing `false` preserves normal error reporting. An SQL `NULL` flag produces SQL `NULL` for scalar calls and zero rows for `json_path_query`.

```sql
SELECT json_to_string(json_path_query_array(
    parse_json('[1,"bad",2]'), 'strict $[*].number().boolean()',
    parse_json('{}'), true
));
-- [true]
```

`true` stops at the first unhandled structural, conversion or arithmetic error. It does not skip the offending item and resume at `2`. The result depends on which items reached the end of the path before that error:

| Consumer | Result for the example | Rule |
| --- | --- | --- |
| `json_path_query_array` | `[true]` | Array of completed items, possibly empty. |
| `json_path_query` | One JSON `true` row | Emit completed items in order, including duplicates and JSON nulls. |
| `json_path_query_first` | JSON `true` | First completed item, or SQL `NULL` if none. |
| `json_path_match` | SQL `true` | A single completed Boolean determines the answer. Any other sequence gives SQL `NULL`. |
| `json_path_exists` | SQL `NULL` | An evaluation error is unknown, not an empty sequence. Lax existence can return `true` before reaching the error. |

The evaluator follows each branch through its last step before visiting the next sibling. On `[true]`, `strict $[0,1]` emits `true` before the second index fails, but `strict $[0 to 1]` validates the whole range before emitting anything. Operands must finish before their parent operation starts: `-$.number()` on `[1,"bad",2]` emits nothing. Errors inside predicates still produce unknown rather than a partial operand. Invalid path syntax, invalid variable bindings, corrupt JSON and the evaluation limit remain errors even with `silent` enabled.

PostgreSQL tries level zero of `.**` separately from the descendants. In a silent query or predicate, a failed attempt on the starting container still allows the search to visit its children. For example, `strict $.**.number()` on `[1,"bad",2]` cannot convert the array itself, then emits `1` and stops at `"bad"`. An error on a descendant does not skip ahead to the next sibling.

## Tenth milestone: PostgreSQL path operators

Use `@?` to ask whether a path selects any item. Use `@@` to test a predicate or read a single Boolean. Both accept a JSON2 column or binary JSON expression on the left and a string literal or column on the right.

```sql
SELECT title FROM library
WHERE j @? '$.books[*] ? (@.price < 10)' AND j @@ '$.available';

SELECT parse_json('1') @? '$ > 2' AS has_item,  -- true: the item is false
       parse_json('1') @@ '$ > 2' AS matched;   -- false
```

| Expression | Equivalent SQL/JSON call | Result |
| --- | --- | --- |
| `j @? p` | `json_path_exists(j, p, parse_json('{}'), true)` | `true` for any item, including JSON null; `false` for an empty sequence. A suppressed evaluation error gives SQL `NULL`. |
| `j @@ p` | `json_path_match(j, p, parse_json('{}'), true)` | The single completed Boolean, or SQL `NULL` for any other sequence. |

The [silent evaluation rules](#ninth-milestone-suppress-evaluation-errors) apply, including lax early exit and strict errors after a match. For example, on `[false]`, `strict $[0,1]` gives SQL `NULL` with `@?` but `false` with `@@`. SQL `NULL` operands propagate. Invalid syntax and references to unbound variables still raise errors. Use the functions to supply variables or disable suppression.

`JsonExprPlanner` emits the four-argument calls before type coercion, so views and distributed queries use the same functions as local queries. The two-argument functions keep their legacy JSONB semantics. A **text** left operand still selects GreptimeDB's term matcher: `'cat!' @@ 'cat'` is a text search, not a JSON path. Use `parse_json` for JSON text. Put spaces around the operators to distinguish them from identifiers and `@@` session variables in GreptimeDB's dialect.

## Eleventh milestone: object and temporal methods

### Object members

`.keyvalue()` returns one object per member with `key`, `value` and `id` fields. The value retains its JSON type, including JSON null. Pairs follow PostgreSQL JSONB key order: shorter UTF-8 byte strings first, then byte order. An empty object contributes no items. Lax mode unwraps one array level. Applying the method to a non-object raises an item error, subject to the same predicate and `silent` rules as other methods.

```sql
SELECT json_to_string(json_path_query_array(
    parse_json('{"price":3,"id":null}'), '$.keyvalue()'
));
-- [{"id":0,"key":"id","value":null},{"id":0,"key":"price","value":3}]

SELECT json_to_string(json_path_query(j, '$.meta.keyvalue() ? (@.value != null).key')) AS name
FROM events;
```

IDs identify source objects **within one path evaluation**, not across SQL calls or rows. The document root has ID zero. On `[{"x":1},{"x":1}]`, `$[1,0,1].keyvalue().id` repeats the first ID in the third position and uses a different second ID. PostgreSQL uses physical JSONB offsets. GreptimeDB assigns opaque integers by source location, so compare identity relationships, not the exact non-root numbers. The evaluator tracks variables, member names and resolved array indexes only for expressions containing `.keyvalue()`. A filter retains its candidate's location. Each emitted pair is itself a new object for subsequent methods.

### Temporal methods

Temporal methods accept JSON strings. `.datetime()` infers the type from a date (`YYYY-MM-DD`), time (`HH:MM:SS`), or timestamp (date and time separated by `T` or a space). Times and timestamps accept up to six fractional digits and an optional numeric offset, `Z`, `UTC` or `GMT`. The result is a typed scalar **inside** the path. `.type()` distinguishes `date`, `time without time zone`, `time with time zone`, `timestamp without time zone` and `timestamp with time zone`. `.string()` explicitly converts the scalar to text. The query functions return ISO strings in JSON, not a new stored JSON2 type.

| Method | Result |
| --- | --- |
| `.datetime("template")` | Infer the type from the template instead of the ISO forms. |
| `.date()` | Date, including the calendar day of a timestamp. |
| `.time([p])`, `.time_tz([p])` | Time without or with an offset. A date alone is not a time. |
| `.timestamp([p])`, `.timestamp_tz([p])` | Timestamp without or with an offset. A date supplies midnight; a time alone has no date. |

The optional precision `p` is an unsigned integer, capped at six. Rounding can produce `24:00:00` for a clock, or carry a timestamp into the next day. Timestamp ties round away from `2000-01-01`, PostgreSQL's epoch. A date compares with an unzoned timestamp at midnight. Zoned timestamps compare by instant, not by the spelling of the offset. Zoned times compare by UTC clock without wrapping, then by seconds west of UTC. Incomparable types produce unknown. For example, on `"2024-01-01"`, `$.date() == "2024-01-01"` produces `[null]`, whereas `$.date() == "2024-01-01".date()` produces `[true]`.

```sql
SELECT json_to_string(json_path_query_array(
    parse_json('"2024-02-29T23:59:59.995"'), '$.timestamp(2)'
));
-- ["2024-03-01T00:00:00"]

SELECT json_to_string(json_path_query_first(
    parse_json('"29/02/2024"'), '$.datetime("DD/MM/YYYY")'
));
-- "2024-02-29"

SELECT json_to_string(json_path_query_array(
    parse_json('["2024-02-28","invalid","2024-03-01"]'),
    '$[*] ? (@.date() >= $cut.date())', parse_json('{"cut":"2024-02-29"}')
));
-- ["2024-03-01"]
```

Templates support calendar years (`Y` through `YYYY`), `MM`, English `MON` and `MONTH`, `DD`, ordinal `DDD`, `HH24`, `HH12` or `HH`, `MI`, `SS`, `MS`, `US`, `FF1` through `FF6`, `AM`/`PM` (also dotted), `TZ`, `TZH` and `TZM`. Punctuation and quoted literals match the input. Use `TZH:TZM` for `+05:30` and `TZHTZM` for `+0530`. This is a subset of PostgreSQL formatting: no localized names, ISO week calendars, era tokens, repeated fields, or server-specific timezone abbreviations. Unsupported template syntax fails at path compilation. Invalid input for a supported template or target is an item error, subject to predicate and `silent` handling.

### Session timezones

The original functions and `@?` / `@@` remain immutable. Reading an explicit offset does not need a session. Assigning an offset to a local timestamp, converting an instant to a local date or clock, and comparing zoned with unzoned values require the session timezone. The immutable calls reject these operations even with `silent = true`. In particular, use a session-aware function to extract `.time_tz()` from a zoned timestamp: PostgreSQL 18.7 also consults the session in that case, even in its ordinary function.

Use `json_path_query_tz`, `json_path_query_array_tz`, `json_path_query_first_tz`, `json_path_exists_tz` and `json_path_match_tz` for these conversions. They are stable functions with the same optional `vars` and `silent` arguments. Both Boolean variants use SQL/JSON even with two arguments. `json_path_query_tz` expands rows in the SELECT list. A named timezone uses the date's historical offset. For skipped local times use the pre-transition offset; for repeated times use the later instant. For a clock without a date the session's current calendar date supplies the offset, sampled once per batch.

```sql
SET TIME_ZONE = 'Asia/Shanghai';
SELECT json_to_string(json_path_query_first_tz(
    parse_json('"2024-02-29T23:59:59Z"'), '$.timestamp()'
));
-- "2024-03-01T07:59:59"
SET TIME_ZONE = 'UTC';
```

### Separate SQL-standard work

Address SQL-standard `JSON_EXISTS`, `JSON_VALUE`, `JSON_QUERY` and `JSON_TABLE` separately: they need SQL grammar, `PASSING`, result coercion, wrappers and `ON EMPTY`/`ON ERROR` policies.

## Verification

Run the dedicated SQLness suite on the head of the stack. The prefix selects all `json_path_*.sql` files in `tests/cases/standalone/common/function/json/`, including cases inherited from earlier milestones. SQLness runs the same files in standalone and distributed mode. The broader selection also checks legacy JSON, JSON2 storage, text `@@` and `UNNEST`.

```sh
cargo sqlness bare -t ':json_path_.*$'
cargo sqlness bare -t ':(atat|unnest|json.*)$'
RUST_MIN_STACK=8388608 cargo nextest run -p common-function -p query -p datatypes -p mito2
```

| Milestones | SQLness cases (omit `json_path_`) | What to check |
| --- | --- | --- |
| 1–4 | `query`, `filter`, `check`, `expressions` | Presence, lexical scope, ordered traversal, three-valued predicates, regex flags and evaluation limits |
| 5–6 | `methods`, `expressions` | Arithmetic, precision, conversions and invalid operands |
| 7–8 | `rows`, `projection`, `member_scan`, `member_evolution`, `prefilter`, `array_fields` | Row counts, duplicate order, padding, array field extraction, multi-member predicates, mixed SQL projections and leaf filters, schema changes and full-document fallback |
| 9–10 | `silent`, `operators`, `operator_scan`, `operator_compat`, `match_pushdown`, `array_probe` | Completed matches, error boundaries, operator dispatch, precedence, protocols, per-file comparison filters and array existence probes |
| 11 | `keyvalue`, `keyvalue_scan`, `keyvalue_identity` | Member order, source identity, generated pairs and filters over typed and unexpanded members |
| 11 | `temporal`, `temporal_templates`, `temporal_tz`, `temporal_scan`, `temporal_session` | Typed comparisons, templates, rounding, session changes, daylight saving transitions and view execution |
| Across milestones | `consumers` | The same dynamic paths, bindings and `silent` flags through all ten functions before and after flush; distinguish SQL `NULL`, JSON null, empty sequences and errors |

Compare the operators directly with PostgreSQL's `doc::jsonb @? p::jsonpath` and `doc::jsonb @@ p::jsonpath`. For a PostgreSQL function reference use `jsonb_path_query`, `jsonb_path_query_array`, `jsonb_path_query_first`, `jsonb_path_exists` and `jsonb_path_match` with equivalent `jsonb` documents and variables. Compare JSON values rather than serialized whitespace. Keep SQL `NULL` distinct from JSON `null`, and compare errors separately. For example, this PostgreSQL 18.7 query demonstrates why testing for a match is different from testing for an item:

```sql
SELECT p,
       jsonb_path_query_array('{}', p::jsonpath) AS items,
       jsonb_path_exists('{}', p::jsonpath) AS has_item,
       jsonb_path_match('{}', p::jsonpath) AS matched
FROM (VALUES ('$.x == 1'), ('strict $.x == 1')) paths(p);
-- $.x == 1        | [false] | true | false
-- strict $.x == 1 | [null]  | true | NULL
```
