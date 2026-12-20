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
- `silent` is an independent error policy, not a synonym for `lax`. It is deferred.

## How this fits GreptimeDB

1. **Storage.** `src/datatypes/src/vectors/json/builder.rs` splits v2 objects between typed Arrow children and a Parquet Variant remainder. An invalid Arrow child does not establish absence: explicit JSON nulls are preserved in the remainder. `JsonArray::project_to_v2` in `src/datatypes/src/vectors/json/array.rs` reconstructs the logical document. A path must not expose the reserved remainder field or invent JSON nulls for absent keys. The input is the **stored logical document**, not the original SQL string: `fill_missing_type_hints` in `src/datatypes/src/json.rs` inserts JSON nulls for absent declared paths on ingestion. Given `JSON2(meta.id BIGINT)` and `{"meta":{}}`, `$.meta.id` therefore matches JSON null while `$.meta.tag` matches nothing.
2. **Planning.** `src/query/src/datafusion/json_expr_planner.rs` lowers dot access to `json_get` and infers scalar types. That is useful for a single typed projection, but loses presence and cardinality for a general path. Keep the new calls as ordinary scalar UDFs registered in `src/common/function/src/scalars/json.rs`. Accept the unresolved JSON2 struct during planning. `JsonTypeConcretizeRule` requests the whole column as `JsonNativeType::Variant` for a direct column argument outside `json_get`. `JsonSchemaConcretizeRule` describes complete JSON2 values crossing MergeScan as `Binary`.
3. **Execution.** Evaluate over this existing logical binary input, not the physical storage struct. Use `jsonb` for scalar literals and binary traversal. The SQL/JSON expression parser handles accessors, filters, predicates and variables together so that a subscript can refer to its enclosing filter. Compile a constant path once per batch. Keep the ordered sequence separate from its consumer. Do not round-trip through JSON text or change the behavior of the two-argument JSONB `json_path_exists` and `json_path_match` functions.
4. **Tradeoff.** A full-document scan has a cost, but a projected scalar alone cannot distinguish missing keys from JSON null or implement implicit unwrapping. Optimize only after establishing correctness. The earlier `feature/sql-json-path` prototype used `sql-json-path` with a text conversion to SIMD JSON. Reconsider an external evaluator for predicates only after checking numeric precision, error handling and the effects of workspace-wide serde features.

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

- Subscripts can contain lists of indexes and inclusive ranges. Each input array produces items in the specified order, including duplicates. For `[1,2,3]`, `$[last,0,1 to last,1]` gives `[3,1,2,3,2]`. `last` is local to each array. Bounds can also be paths yielding one numeric value, such as `$.spans[$pos]` or `$[*] ? (@.values[@.pos] > 0)`. Fractional positions truncate toward zero. Positions must fit a signed 32-bit integer. Numeric subscript literals accept up to 38 mantissa characters and exponents from −38 to 38. General arithmetic expressions are deferred.
- `.**` visits the starting item at level zero and then its descendants in depth-first order. Use `.**{2}` for a single level, `.**{1 to 3}` for an inclusive range or `.**{1 to last}` for all descendants. `.**{last}` selects scalar descendants, not empty containers or the starting item.
- Prefer `strict` with recursive descent. After `.**` structural mismatches are ignored even in `strict` mode, without implicitly unwrapping arrays. For `{"a":[{"x":1},{"x":2}],"x":0}`, `strict $.**.x` gives `[0,1,2]`; `lax $.**.x` gives `[0,1,2,1,2]` because the array and its elements are both visited.
- Traversal uses an explicit stack. Per row, nested expressions share a budget of 1,048,576 work units. Accessor applications, predicates and compared pairs count against it, with an additional size charge for traversal and repeated copies. Exhaustion is an error, not a truncated result or an unknown predicate.

## Fourth milestone: existence and Boolean results

The new **three-argument** calls use the same SQL/JSON parser, variables and ordered sequences as the query functions. Pass `parse_json('{}')` if no variables are needed. SQL null arguments propagate SQL `NULL`.

- `json_path_exists(doc, path, vars)` tests whether the result sequence is nonempty. A predicate always yields an item, even if it is false or unknown. Use a filter to test whether any item qualifies.
- `json_path_match(doc, path, vars)` requires a single Boolean or JSON null. JSON null (including unknown) becomes SQL `NULL`; no items, multiple items or any other type raise an error.

```sql
SELECT json_path_exists(j, '$.spans[*] ? (@.duration > $min)', params),
       json_path_match(j, '$.spans[*].duration > $min', params)
FROM traces;
```

Two-argument calls retain the legacy JSONB grammar and error behavior. For example, `json_path_exists` accepts `[0]` and raises an error for malformed paths; `json_path_match` returns SQL `NULL` for malformed paths. Arity selects the dialect because a JSON2 column and binary JSON can be indistinguishable by execution time. Trying one parser and falling back to the other could silently change existing results.

## Follow-up milestones

1. Add arithmetic, `.type()`, `.size()`, conversions, numeric, string and object methods. Treat timezone-dependent date/time conversions separately from immutable functions. Add optional `silent`, and plan `@?` and `@@` with PostgreSQL's operator-specific error suppression.
2. Add the set-returning `json_path_query` using row expansion, not a scalar array alias. Address SQL-standard `JSON_EXISTS`, `JSON_VALUE`, `JSON_QUERY` and `JSON_TABLE` separately: they need SQL grammar, `PASSING`, result coercion, wrappers and `ON EMPTY`/`ON ERROR` policies.
3. Benchmark and optimize exact paths, streaming first-match evaluation where safe, and typed projection plus remainder lookup. Check projection pruning, mixed `json_get` expressions and distributed execution before enabling pushdown.

## Verification

Run `cargo nextest run -p common-function` and `cargo sqlness bare -t 'json_path_(query|filter|check)'`. Verify typed and remainder fields before and after flush, SQL nulls, explicit JSON nulls, missing fields, array and object traversal, and strict errors. Keep legacy JSON cases passing. No storage format, protocol or configuration changes are required.

For a PostgreSQL reference use `jsonb_path_query_array`, `jsonb_path_query_first`, `jsonb_path_exists` and `jsonb_path_match` with equivalent `jsonb` documents and variables. Compare JSON values rather than serialized whitespace. Keep SQL `NULL` distinct from JSON `null`, and compare errors separately. For example, this PostgreSQL 18.7 query demonstrates why testing for a match is different from testing for an item:

```sql
SELECT p,
       jsonb_path_query_array('{}', p::jsonpath) AS items,
       jsonb_path_exists('{}', p::jsonpath) AS has_item,
       jsonb_path_match('{}', p::jsonpath) AS matched
FROM (VALUES ('$.x == 1'), ('strict $.x == 1')) paths(p);
-- $.x == 1        | [false] | true | false
-- strict $.x == 1 | [null]  | true | NULL
```
