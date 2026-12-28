# Direct-SST fixture format

The phase-1 generator should be a reusable fixture generator, not a collection
of issue-specific data loaders.

## Inputs

Each case describes:

```toml
[case]
name = "example_metric"
description = "example direct-readable-SST regression"

[scenario]
kind = "direct_readable_sst"
seed = 12345

[[scenario.tables]]
database = "public"
name = "example_metric"
engine = "mito"
append_mode = true
sst_format = "flat"
primary_key = ["host", "instance"]
time_index = "ts"

[[scenario.tables.columns]]
name = "host"
type = "STRING"
semantic = "tag"
distribution = { kind = "cardinality", values = 100, prefix = "host" }

[[scenario.tables.columns]]
name = "value"
type = "DOUBLE"
semantic = "field"
distribution = { kind = "deterministic_wave", min = 0.0, max = 100.0 }

[[scenario.tables.columns]]
name = "ts"
type = "TIMESTAMP(9)"
semantic = "timestamp"

[scenario.layout]
regions = 1
sst_count = 1024
rows_per_sst = 4096
row_group_size = 512
time_range_layout = "non_overlapping_per_sst"
series_layout = "round_robin"

[[scenario.queries]]
name = "count_all"
kind = "sql"
query = "SELECT count(*) FROM example_metric"
warmup = 0
iterations = 1
```

A table can override the volume of the shared layout with its own `sst_count`
and `rows_per_sst`; the remaining layout fields stay shared. This keeps mixed
cases, such as a join of a large fact table with a small dimension table, in one
deterministic layout:

```toml
[[scenario.tables]]
database = "public"
name = "fact"
sst_count = 32
rows_per_sst = 8192

[[scenario.tables]]
database = "public"
name = "dim"
sst_count = 1
rows_per_sst = 16
```

### Query kinds

`kind = "prom_http"` runs a Prometheus range query by POSTing form fields to
`/v1/prometheus/api/v1/query_range`. `query`, `start`, `end`, and `step` are
sent as form fields; `start` and `end` define the range, and `step` defines its
evaluation interval. `start`, `end`, and `step` are optional in the case model
and default to empty form values when omitted. The table database is sent as the
`db` URL query parameter, rather than as a form field.

The measurement starts before the HTTP request is sent and ends after the full
response body is read and parsed as JSON. It therefore includes request send,
server-side Prometheus JSON response building, and response-body read and JSON
parsing; it is not server-side-only latency.

### Native PromQL route

`require_native = true` (default `false`) states that a query must be planned on
the native fused-series PromQL route, and is legal only on a
`TQL ANALYZE [VERBOSE] FORMAT JSON (...)` statement. The runner sends
`x-greptime-hints: query.experimental_native_promql=true` on every request it
makes for that query and proves the statement's plan tree before it times the
query. See the "Native PromQL route enforcement" section of
[`README.md`](README.md) for the requirement, the assertion, and the failure
semantics.

`series_layout = "round_robin"` advances the timestamp once per generated row and
cycles series labels across rows. `series_layout = "timestamp_major"` writes all
series for one timestamp before advancing to the next timestamp; use it for
Prometheus-like high-cardinality scrape fixtures where short query windows should
still contain many raw samples. `timestamp_major` requires `rows_per_sst` to be
divisible by `series_count`. `per_sst` uses one series selected from the SST
index. These describe logical generation order. Before either flat or primary-key
SST format is written, each completed generated batch is physically sorted by
encoded primary key ascending, timestamp ascending, and sequence descending, as
required by the Mito Parquet writer; sorting preserves every generated column and
row, including deterministic-wave values.

A query can list `candidate_session_sql` statements that the candidate target
sends before the query itself, and `base_session_sql` for the base target, for
example:

```toml
[[scenario.queries]]
name = "join_dist_broadcast"
kind = "sql"
query = "SELECT f.host, avg(f.value) FROM fact f JOIN dim d ON f.host = d.host GROUP BY f.host"
candidate_session_sql = ["SET experimental_dist_join = true"]
base_session_sql = ["SET experimental_dist_join = true"]
```

Every `/v1/sql` request is answered in its own session context, so a session
setting only affects the statements of the request that carries it: the runner
sends the statements and the query as one multi-statement SQL string for the
validation, warmup, and measurement requests of that query. Only the configured
target runs each prefix, so a target that does not run the statements measures
the same query with the default behavior. A `/v1/sql` request that runs a `SET`
the session does not know answers `NotSupported` instead of ignoring it, so a
target that runs such a prefix has to support the setting; when a case only needs
the mechanism, use a setting both builds accept, such as `SET time_zone = 'UTC'`.
The runner rejects a `require_native` or `prom_http` query that lists session
statements, because neither request can carry them: the first is answered in the
default multi-statement format without its hints, the second ignores them.

A query can also require plan nodes of its own untimed plan:

```toml
candidate_require_plan_contains = ["MaterializeExec"]
```

Before the first timed sample of the query on the candidate, the runner explains
the query with the candidate's session statements in the same request
(`EXPLAIN ANALYZE <query>`) and reads the stage-0 plan text, the plan the frontend
runs. A plan that names no listed node fails the candidate with a
`validation_errors` entry and no benchmark measurement for the query. A name only
matches as the first word of a plan line, so a filter or label value that spells it
does not count. Only the candidate is asserted: the base usually receives no
opt-in and is expected to run the un-rewritten plan. A plan requirement on a
`prom_http` query, or together with `require_native`, is a configuration error.

For a statistics-dependent rewrite, the direct-SST scenario may also set:

```toml
[scenario]
kind = "direct_readable_sst"
require_region_statistics = true
```

`require_region_statistics` defaults to `false`. When it is set, both direct-SST
targets wait once, before any timed samples, for every case table's leader reports
with a non-zero SST size in `information_schema.region_statistics`. The whole wait
is bounded (60s, polled once per second) and a timeout or a failed request aborts
all measurements on that target. Cases without the flag do not wait.

`[scenario]` is required. Other scenario variants are intentionally unsupported
for now, but `scenario.kind` leaves room for future `write_then_query` and
`cache_warm_query` configuration.

The generator should use these declarations to produce:

- object-store SST files written through the real Mito SST writer
- manifest checkpoint and `_last_checkpoint`
- fixture summary with file IDs, row counts, time ranges, and generated schema

## Why this is generic

The same fixture format should support different query-regression families:

- PromQL/TQL time-index pushdown
- SQL predicate pruning
- projection and row-group pruning
- series scan behavior
- joins or aggregation over controlled layouts

Issue-specific behavior belongs in case configs and thresholds, not in the
generator implementation.

## Direct generation vs realism

Direct SST generation is phase-1 because it is fast and reproducible:

- SST count, file time ranges, row groups, and label distributions are fixed by
  the case config.
- The same fixture can be used for base and candidate builds.
- Large pruning-sensitive datasets can be created without spending CI time on
  ingestion, memtable flush, or compaction.

It is less realistic than ingestion-path data because it bypasses writes,
memtables, flush scheduling, and compaction. That tradeoff is intentional for
PR-level query regression. A later nightly/release suite can add ingestion-based
cases for end-to-end realism.

Multi-table cases are supported by generating one fixture directory per table.
Each table is still limited to one region, and the runner passes `--table`, the
discovered `--region-id`, and the discovered `--table-dir` for each table before
materializing all generated region subtrees into the same datanode data home.
This supports JOIN regression cases without changing existing single-table case
files.

Multi-table cases must use unique table names and unique `(database, name)`
pairs. The runner derives each fixture subdirectory from table index, database,
and table name, sanitizing path-unsafe characters to avoid collisions and unsafe
paths.

The preferred compatibility path is:

1. create an empty table with the target build to seed catalog/table metadata;
2. stop the process;
3. generate readable SSTs and replacement manifest checkpoints offline using the
   seeded region metadata;
4. restart and query the fixture.

Fully synthetic metadata is useful for generator smoke tests, but seeded metadata
is safer for end-to-end query performance cases.
