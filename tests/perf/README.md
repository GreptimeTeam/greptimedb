# Query performance regression harness

This directory is for query performance cases that compare a base build with a
candidate build. It is not a replacement for sqlness: the goal is to measure the
effect of optimizer/query-engine changes on realistic scan work.

The Prometheus remote-write cases are end-to-end regression coverage for the
automatic write, flush, SST, and query path. They do not replace controlled
encoding experiments that explicitly compare `plain`/dictionary,
`no_dictionary`, BYTE_STREAM_SPLIT, or Auto policies.

## Phase 1: direct readable SST fixtures

Phase 1 should generate data by writing readable Mito SST files and matching
manifest checkpoints directly. This follows the `gc_readable_sst_fixture` lab
approach from `~/greptimedb-gc-huge-stress`: use Mito's SST writer to create
queryable files, then write a checkpoint and `_last_checkpoint` that reference
those files.

The generator itself must be generic. It should not know about a specific issue
such as #7913 or a specific PromQL query. Cases provide declarative table schema,
data layout, distributions, and queries; the generator turns those declarations
into readable SST fixtures.

The intended flow for each case is:

1. Start a GreptimeDB build and create an empty table to seed catalog/table
   metadata.
2. Stop the process.
3. Use the seed region metadata/manifest to generate deterministic readable SSTs
   and a replacement manifest checkpoint offline.
4. Start the same build on the generated data directory.
5. Run warmup and measured queries.
6. Repeat the same fixture/query process for the candidate build.
7. Compare base vs candidate metrics and write a regression report.

Direct SST fixtures are the default for phase 1 because they provide stable file
counts, time ranges, row groups, and label distributions without spending CI time
on ingestion and flush. Ingestion-path cases can be added later for nightly or
release-level realism.

## Prometheus remote-write scenario

The outer driver supports `scenario.kind = "prom_remote_write_then_query"` for a
bounded write-path smoke/regression flow. This path is explicit and separate from
the direct-SST fixture path: it starts the base and candidate distributed clusters,
writes deterministic Prometheus remote-write v1 samples through
`/v1/prometheus/write`, flushes the configured physical metric table, checks
visibility, runs the configured SQL/TQL queries, stops and awaits the datanode,
then optionally inspects the landed SST/Parquet footer, encoding, and size and
runs the read-bench against the quiescent data directory.

Remote-write cases configure one database, one logical metric, and one physical
table under `[scenario.remote_write]`:

```toml
[scenario]
kind = "prom_remote_write_then_query"

[scenario.remote_write]
database = "public"
metric = "prom_remote_write_seeded_random"
physical_table = "greptime_physical_table"
series_count = 512
samples_per_series = 1440
sample_chunk_size = 480
flush_every_sample_chunks = 1
start_unix_millis = 1_704_067_200_000
step_millis = 60_000
chunk_series_count = 128
timeout_seconds = 180
visibility_timeout_seconds = 120
# Optional: split by time so each helper invocation writes only this many samples
# per series, then periodically flush the physical metric table to produce
# multiple time-interval SSTs.

[scenario.remote_write.prom_store]
pending_rows_flush_interval = "1s"
max_batch_rows = 100000
```

A case that measures the frontend rollup cache can add
`[scenario.remote_write.prom_store.candidate_promql_rollup_cache]`; see
[Frontend rollup cache configuration](#frontend-rollup-cache-configuration).

Cases can optionally add `[scenario.remote_write.value]` to control the generated
sample values without changing label cardinality or the runner lifecycle:

```toml
[scenario.remote_write.value]
pattern = "quantized_signal" # linear, constant, modulo, unique, seeded_random,
                              # run_length, quantized_signal,
                              # signal_with_sporadic_stalls, mixed_signal_repeated,
                              # bounded_mixed
base = 0.0
step = 0.125
cardinality = 4096           # buckets for modulo/seeded_random/quantized_signal/run_length;
                              # baseline buckets for bounded_mixed
seed = 12345                 # deterministic seeded_random input and bounded_mixed series hash
run_length = 8               # adjacent samples per bucket for run_length/quantized_signal;
                              # interpolation interval for bounded_mixed
stall_every = 100            # interval for signal_with_sporadic_stalls
stall_length = 16            # held samples inside each stall interval
mixed_every = 5              # every Nth sample becomes the repeated base value;
                              # one fractional bounded_mixed series per N series
```

The default `linear` pattern preserves the helper's historical formula. Use
`constant` or low-cardinality `modulo`/`seeded_random` values for repeated-value
data shapes, `run_length` for run-heavy low-cardinality series, `quantized_signal`
for signal-like values collapsed into a finite bucket set, `signal_with_sporadic_stalls`
for mostly continuous signals with periodic flat spots, and `mixed_signal_repeated`
for signal-plus-periodic-default mixtures. `unique` or high-cardinality buckets
still work for broad sample-value distributions.

`bounded_mixed` is synthetic rather than an empirical workload. For series `s`,
`h = splitmix64(s ^ seed)` selects a span from `[10, 1_000, 100_000, 10_000_000]`
using its top two bits, multiplied by `1 + ((h >> 32) % 10)`. Its baseline is
`(h % max(cardinality, 1)) * span / 10`. Ranges can overlap. At local sample
`l = sample_offset + sample_idx`, it linearly interpolates hash-derived anchors
in `[-span + 1, span - 1]`, changing anchors every `max(run_length, 1)` samples.
It applies `base + step * signal`, then rounds to an integer. Every
`max(mixed_every, 1)`-th series adds a hash-derived fraction from `1/1000` to
`999/1000`. The 95/5 finite, nonintegral guarantee applies to the case's bounded
parameters, not arbitrary huge or nonfinite base/step inputs. With `base = 0`
and `step = 1`, output lies within `baseline ± span`, allowing one unit for
rounding and the fractional addition. The explicit case uses 1,000 equal-length
series and `mixed_every = 20`, giving exactly 95% integer-valued and 5%
fractional Float64 samples. Its ranges and temporal shape are synthetic design
parameters, not measured properties from the survey.

This is a generic sample-value control for query/ingestion cases; it does not
inspect or assert storage encoding, Parquet footers, or storage policy choices.
For chunked remote-write ingestion, the runner passes the sample offset and total
sample count to the helper so non-linear value patterns use a stable global/per-series
ordinal across chunks.

Case schema, value distribution defaults, storage defaults, and read-bench
defaults are owned by Rust. The outer CI driver calls
`query_perf_fixture plan --case <case.toml>` once, then uses the normalized plan
to select the Rust runner lifecycle. The fixture helper exposes `direct-sst`,
`prom-remote-write`, and `inspect-footer` subcommands.

Remote-write cases that need to validate storage output can add
`[scenario.remote_write.storage]`. When present, the scenario body becomes:
remote-write → flush → visibility check → query measurement → stop and await
datanode → Parquet footer/size/encoding inspection → optional read-bench. Footer
inspection is handled by `query_perf_fixture inspect-footer`, which reads local
Parquet footers directly; it does not require Python `pyarrow`.

```toml
[scenario.remote_write.storage]
inspect = true
column = "greptime_value"
include_metadata_files = false
# Optional: inspect below datanode data home instead of the whole fresh data dir.
# root_suffix = "greptime/public/<table_id>"
min_files = 1
min_files_with_column = 1
require_encodings = ["BYTE_STREAM_SPLIT"]
forbid_encodings = ["PLAIN_DICTIONARY"]
max_total_file_size_bytes = 104857600
max_column_compressed_size_bytes = 52428800
max_column_uncompressed_size_bytes = 209715200
max_candidate_total_file_size_regression_pct = 10.0
max_candidate_column_compressed_size_regression_pct = 10.0
max_candidate_column_uncompressed_size_regression_pct = 10.0
```

The `*_pct` storage thresholds are percent regression limits comparing candidate
against base; `pct` means percent, not percentile. Per-target storage checks
(`min_files`, `min_files_with_column`, required/forbidden encodings, and absolute
`max_*_bytes`) run for both base and candidate. Comparative
`max_candidate_*_regression_pct` checks remain base-vs-candidate. These checks
are generic footer and byte-size assertions and do not encode product-specific
heuristics. When storage inspection is enabled, `min_files` and
`min_files_with_column` default to `1` even if omitted, so dry-runs show these
planned checks and an empty flush or missing target column fails the scenario.
By default the inspector root is the target datanode data home, which is suitable
for a fresh single-case data directory. For reused or more complex data homes, set
`root_suffix` to a path relative to the datanode data home to narrow inspection.

When storage inspection is enabled, `[scenario.remote_write.read_bench]` defaults
to enabled with both datanode `parquetbench` and `scanbench`. Disable it with
`enabled = false`. `parquetbench` measures per-SST reader cost, `scanbench`
measures region scan cost, and query measurements still exercise the SQL/TQL
frontend path. Treat all performance conclusions as release-only; debug builds
are suitable only for command wiring and correctness checks.

`prepare-remote` creates the configured database if needed. A remote-write case
can provide `base_setup_sql` and `candidate_setup_sql` lists; each target runs its
own complete statements in order after database creation and before ingestion.
The outer driver writes a per-target frontend config enabling `[prom_store]` with
metric engine storage and a non-zero `pending_rows_flush_interval`, and validates
that the logical metric table reaches `series_count * samples_per_series` rows
before trusting the query measurements. Use
`--fixture-generator /path/to/query_perf_fixture` to provide the Rust helper to
the outer driver.

### Frontend rollup cache configuration

A remote-write case can render the frontend `[promql_rollup_cache]` section
(`src/frontend/src/promql_query_cache.rs`) into the candidate's config only, so one
case compares an uncached base against a cached candidate:

```toml
[scenario.remote_write.prom_store.candidate_promql_rollup_cache]
tail = "0s"
ttl = "1h"
```

Every field is optional and only the ones a case sets are rendered, so the
frontend owns every default. Values are the strings the frontend parses itself:
`max_bytes` is a `ReadableSize` (`256MB`), and `tail` and `ttl` are `humantime`
durations (`0s`, `1h`). Rendering the table enables the cache; the base render
writes no table at all, which leaves the frontend default (disabled).
`query_regression_runner render-remote-config --target base|candidate` picks the
side and defaults to `base`.

The cache serves only PromQL range queries whose expression is in the
`selector`/`rate`/`sum` allowlist (`src/query/src/promql/window.rs`). An entry is
the contiguous span one request shape has already read, and a later request for
the same shape reuses the contiguous historical prefix of that span: it reads
only the rest of its range, plus the live tail once. Points within `tail` of now
are never cached — they may still be receiving data — so planning caches
`[first requested point, first point at or after now - tail)` and sends every
point from the cutoff on to storage on each request. The cache is read-through
and bounded by `ttl` alone — nothing probes the source — so a case that wants
warm measured iterations writes historical data, keeps the measured range out of
the tail, and lets the first `warmup` repetition fill. A bare top-level selector
is in the allowlist but bypasses the cache (`windowed_expr_is_bare_selector`),
and so is any query that does not go through `kind = "prom_http"`: that endpoint
marks the output unordered, which is the path the cache serves.

Large manual remote-write cases can set `sample_chunk_size` to split ingestion by
time. For each chunk, `prepare-remote` invokes `query_perf_fixture prom-remote-write` with the
same series cardinality but a shorter `--samples-per-series` and an advanced
`--start-unix-millis`. `flush_every_sample_chunks` controls periodic
`ADMIN FLUSH_TABLE('<physical_table>')` calls; with `flush_every_sample_chunks = 1`,
each time chunk is flushed separately. The final visible SST/file-range layout is
still determined by the storage engine's normal compaction policy, so cases that
need multi-window file distribution should span multiple compaction windows. If
`sample_chunk_size` is omitted, the runner keeps the older single-helper-invocation
behavior and flushes once at the end.

The default remote-write coverage set contains four cases with the same 2048
series × 14,400 samples (29,491,200 rows per target) shape. Each writes ten
one-day chunks, flushes every chunk, requires at least two visible SSTs with the
value column, runs seven read-bench iterations with `parquetbench` capped at
four SSTs while `scanbench` covers the landed region, and measures one ten-day
TQL selector with two warmups and 15 iterations:

- `prom_remote_write_seeded_random`: high-distinct seeded-random values with
  cardinality 29,491,200 and seed 8444.
- `prom_remote_write_run_heavy`: low-cardinality values in exact 16-sample runs.
- `prom_remote_write_mixed_every`: continuous signal values with every fifth
  sample repeated at the base value.
- `prom_remote_write_integer_counter`: strictly increasing integer counter
  values, with disjoint ranges for each series.

These cases record normal storage/footer and read-bench results but do not gate
specific value encodings or storage-size outcomes. Use the controlled encoding
experiment matrix for those policy comparisons.

`tests/perf/query_cases/prom_remote_write_7913/case.toml` is a larger manual
case for issue #7913. It writes 8192 series × 20160 samples through remote-write
in 1440-sample daily time chunks, flushing after each chunk before running 1d/7d/14d
TQL selectors. It is not included in the default `all` case set because ingestion
cost dominates routine CI validation. Commenting `/query-regression heavy` runs
the heavy set, which starts with this case; `/query-regression` runs the nine routine default cases, including
`sst_float_bss`, `promql_instant_last_row_9034`, and
`mito_prefilter_all_match`. Manual
workflow dispatch accepts the `heavy` token to select this case.

`tests/perf/query_cases/many_short_series/case.toml` is the wide-and-shallow
companion to `promql_constant_tag_concat_ms_100k`: 100,000 series x 8 samples in
8 non-overlapping SSTs (800,000 rows, `TIMESTAMP(3)`, not `append_mode`), with 19
queries covering the split aggregate, `topk`, `on(...)`/`ignoring` matching,
`avg`/`max`/`quantile_over_time`, `label_replace` rewriting a label (`dst`), filter and
`bool` comparison, `and`, a subquery, `offset`, `@` and an instant evaluation.
Every query must stay on the native fused-series route. Like the other
high-cardinality cases it is in the `heavy` set, not the routine one.

The routine default set also includes
`tests/perf/query_cases/mito_prefilter_all_match/case.toml`. It covers the
Mito prefilter all-match path, a mixed integer/float filter, and integer and
float selective controls over a 262144-row direct SST fixture.

The automated nightly set also includes
`tests/perf/query_cases/promql_discovery_shared_narthex/case.toml`. It places
32 logical metric tables on one explicit Narthex physical metric table and
compares broad regex discovery, grouped discovery, narrow three-of-32 regex
discovery, and a literal-selector control on the native fused-series route.
`prepare-remote` runs the setup SQL, the remote write, and
`ADMIN FLUSH_TABLE('<physical_table>')` before `measure`, so every timed query
reads flushed Narthex SSTs and their series index. The case is selected by the
automated `nightly` group rather than `all`. Manual `/query-regression` and
release validation keep the routine default cases. Release validation compares
against the previous release, which may predate the native PromQL route.

### Rollup cache case

`tests/perf/query_cases/prom_rollup_cache_warm_range/case.toml` measures the
frontend rollup cache serving warm historical PromQL ranges against an uncached
base. The header of that file states the chunk geometry and what each query is
there for; [Query repetitions and latency thresholds](#query-repetitions-and-latency-thresholds)
covers how `warmup` fills the cache and how a speedup gate fails a no-op cache.

The case is in the `heavy` group rather than the routine `all` set: it measures a
candidate-only feature instead of gating a routine scan path, so it runs on demand
with `--cases heavy`, or on its own when given its path.

```bash
uv run --no-project python .github/scripts/query-regression-run.py \
  --cases heavy \
  --base-bin "$BASE_GREPTIME" --candidate-bin "$CANDIDATE_GREPTIME" \
  --fixture-generator "$FIXTURE_GENERATOR" --runner "$RUNNER" \
  --work-dir "$WORK_DIR"
```

The base build may predate the `[promql_rollup_cache]` option: the base render
never emits it, so such a build only ever sees keys it can parse.

## OTLP trace load scenario

`scenario.kind = "otlp_trace_load"` runs a bounded native `otelgen` process
against each local distributed cluster. The outer driver runs the base target
alone with Rust `run-otlp-target`, fully stops it, then runs the candidate alone
and calls Rust `finalize-otlp` to aggregate metrics, thresholds, and the final
report. The case is intentionally outside the default set until its variance is
known.

Build base/candidate `greptime` binaries with the same profile and build the
candidate `query_perf_fixture` and `query_regression_runner`, then run the outer
driver explicitly:

```bash
WORK_DIR="$(mktemp -d /tmp/query-perf-otlp.XXXXXX)"
uv run --no-project python .github/scripts/query-regression-run.py \
  --cases tests/perf/query_cases/otlp_trace_load/case.toml \
  --base-bin /path/to/base/target/nightly/greptime \
  --candidate-bin /path/to/candidate/target/nightly/greptime \
  --fixture-generator /path/to/candidate/target/nightly/query_perf_fixture \
  --runner /path/to/candidate/target/nightly/query_regression_runner \
  --otelgen-bin /path/to/otelgen \
  --work-dir "$WORK_DIR"
REPORT="$WORK_DIR/otlp_trace_load/query-regression-report.json"
```

For each target, `accepted_spans` should equal `table_rows`, and `failures`
should stay within `max_failure_count`. Throughput is better when
`spans_per_second` is higher; its `actual_pct` is
`(base - candidate) / base * 100`. Latency is better when `mean_latency_ms` is
lower; its `actual_pct` is `(candidate - base) / base * 100`. A positive
`actual_pct` is a candidate regression, while a negative value is an
improvement. The case passes when every `actual_pct` is at or below its
`limit_pct` and every failure-count threshold passes. For local results, run
the case at least three times on an otherwise idle machine and compare the
median regressions rather than relying on one run.

The CI runner image includes the pinned `otelgen` binary. Until this case is
added to the default set, run it explicitly with `workflow_dispatch`:

```bash
gh workflow run query-regression.yml \
  --ref <workflow-branch> \
  -f case=tests/perf/query_cases/otlp_trace_load/case.toml \
  -f base_ref=<full-base-sha> \
  -f candidate_ref=<full-candidate-sha> \
  -f cargo_profile=nightly \
  -f http_timeout=300 \
  -f runner=aliyun-ecs
```

The `aliyun-ecs` path provisions a fresh ECS instance per run from the custom
image built from the current query-regression Dockerfile; see
`.github/runner-scale-sets/query-regression/README.md` for its configuration.

## Generator contract

The direct-SST generator should accept a case definition with:

- one or more table definitions: columns, semantic types, primary key, time
  index, SST format, append mode
- deterministic distributions: seed, series/tag cardinalities, label/value
  functions, timestamp layout
- physical layout: regions, SST count, rows per SST, row group size, time ranges
  per SST, optional overlap/skew
- output paths for object-store files, manifest checkpoints, and fixture metadata

This keeps query regression cases reusable: the same generator can produce
PromQL, SQL, pruning, projection, join, or aggregation fixtures by changing only
case config.

## What a case owns

Each optimization PR should add or update the query case for the pattern it is
expected to affect. A case should define:

- schema and seed table SQL
- deterministic data shape: seed, series count, rows per SST, SST count, time
  range layout, label distribution, region/partition layout
- queries to run
- warmup/measurement repetitions
- metrics to collect
- base-vs-candidate thresholds

The `[case]` table is metadata for reports. The executable regression config
lives under `[scenario]`. A scenario owns data generation, queries, and
thresholds:

```toml
[case]
name = "example"
description = "what this regression protects"

[scenario]
kind = "direct_readable_sst"
seed = 12345

[[scenario.tables]]
# table schema and distributions

[scenario.layout]
# SST and series layout

[[scenario.queries]]
# query, warmups, iterations, thresholds
```

The outer driver currently supports `direct_readable_sst`,
`prom_remote_write_then_query`, and `otlp_trace_load`.

### Query repetitions and latency thresholds

Each `[[scenario.queries]]` entry runs its `warmup` repetitions, then its
`iterations` measured repetitions, against each target. `warmup` is where a
read-through cache such as the rollup cache fills: the first repetition executes
and stores, the rest hit, and the measured repetitions then measure the cached
path. There is no separate settle or refresh step to wait for.

Two latency thresholds are supported, both on the candidate median, plus a result
gate on the timed answer:

- `max_candidate_latency_regression_pct` (default gate): fails when the candidate
  median is more than this percentage slower than the base median. `25` allows
  25%.
- `min_candidate_latency_speedup_pct` (feature gate): fails when the candidate
  does not save at least this percentage of the base median. `50` requires the
  candidate to be at least twice as fast. Use it for cases whose whole point is
  that a candidate-only feature is in effect, so that a silently inert feature
  (option ignored, expression outside a feature's allowlist, cache entry aged
  out) fails instead of passing with base-equal latency.

Two further keys bound the work the candidate's own plan reports,
`candidate_min_scan_metrics` and `candidate_max_scan_metrics`; they are described
under [scan metric bounds](#scan-metric-bounds). A query can also pin the answer of
the statement it times:

```toml
[[scenario.queries]]
name = "tql_eval_count_all_series"
kind = "tql"
query = "TQL EVAL (1704067365, 1704067365, '15s') count(narthex_window_metric)"
require_native = true
query_parallelism = 24
warmup = 3
iterations = 9

[scenario.queries.thresholds]
expected_single_value = { "count(narthex_window_metric)" = 20480 }
max_candidate_latency_regression_pct = 20
```

`expected_single_value` names one output column and the number it must hold. Every
measured sample of **both** targets must answer exactly one data row whose column
is that number; an integral JSON float such as `20480.0` equals the integer the
case declares. A statement without `AS <alias>` names its column by the
expression, so the key is quoted. A missing or empty row, several rows, a missing
or non-numeric column, another number, a missing measurement, or a missing sample
fails that target. The gate is reported like the latency gates, so it fails the
case on its own. It is legal only on a single-statement `TQL EVAL` query without
session statements — only that request answers one data row — and needs
`iterations` of at least one, because the value is read from every measured
sample.

[`query_cases/promql_narthex_series_windows_11615/case.toml`](query_cases/promql_narthex_series_windows_11615/case.toml)
is that case. It stays out of the `all` group, which release validation runs
against an earlier release, so run it by path:
`--cases tests/perf/query_cases/promql_narthex_series_windows_11615/case.toml`.

Any other key in a query's `thresholds` table fails the case as an unsupported
threshold rather than being ignored.

A direct-SST case sizes its tables with the shared `[scenario.layout]` and can
override `sst_count` and `rows_per_sst` per table, so a case can join a large fact
table with a small dimension table. Setting `require_region_statistics = true` in
`[scenario]` makes **both** direct-SST targets wait once for every case table's
leader reports with a non-zero SST size in `information_schema.region_statistics`.
This untimed wait precedes all measurements of every query; a timeout (60s for the
whole wait, polled once per second) or a failed request aborts that target with no
timed samples. The flag applies to both targets, because either build may carry
the rewrite that reads the statistics. Cases without it do not wait.

A query can list `candidate_session_sql` statements that only the candidate
target runs, or `base_session_sql` statements that only the base target runs; the
runner sends them in the same `/v1/sql` request as the query itself (validation,
warmup and measurement), because every request gets its own session context and a
`SET` statement only affects the statements of its own request. A target that
does not run the statements measures the query without them, so
`candidate_session_sql` alone leaves the base on the default behavior; listing the
statement on both targets through `base_session_sql` and `candidate_session_sql`
compares two implementations behind the same opt-in. A `/v1/sql` request that runs
a `SET` the session does not know fails with `NotSupported` rather than ignoring
it, so a target that runs such a prefix has to support the setting; a case that
only needs the mechanism should use a setting both builds accept, such as
`SET time_zone = 'UTC'`.

`candidate_require_plan_contains` lists plan node names the candidate's plan of
the query must have. Before its first timed sample, the runner explains the query
with the candidate's session statements in the same request (`EXPLAIN ANALYZE
<query>`) and reads the stage-0 plan, the plan the frontend runs. A plan that
names no such node fails the candidate, records a `validation_errors` entry naming
the case, query, and target, and reports no benchmark measurement for the query. A
name only counts as the first word of a plan line, so a filter or label value that
spells it does not. Only the candidate is asserted: the base usually receives no
opt-in and is expected to run the un-rewritten plan. A plan requirement on a
`prom_http` or `require_native` query is a configuration error, because neither
statement can be explained with `EXPLAIN ANALYZE`.

## Per-query parallelism

`query_parallelism` runs one query at the `query.parallelism` request hint instead
of the server default, e.g. `query_parallelism = 1`. The runner states it on every
request it makes for the query, on both targets, in the same `x-greptime-hints`
header as `require_native`
(`query.experimental_native_promql=true, query.parallelism=1` when both are set).
A query without it sends no parallelism hint, exactly as before.

The range is `1..=1024`, the public `query.parallelism` range; a value outside it,
or one on a query with session statements (whose request carries no hints), is
rejected before either target is contacted.

## Native PromQL route enforcement

The native fused-series PromQL route is off by default
(`query.experimental_native_promql`). Without the option the statement is planned
by the legacy planner, so a case that means to time the native route has to declare
it. The `tql_eval_count_all_series` example above does: `require_native` defaults
to `false`, is legal on a `TQL ANALYZE [VERBOSE] FORMAT JSON (...)` statement or a
single `TQL EVAL (...) <expr> [AS alias]` statement, and changes two things for
that query:

- `query_regression_runner` adds
  `x-greptime-hints: query.experimental_native_promql=true` to every request it
  makes for the query, on both the base and the candidate target. A query without
  the flag sends exactly the request it sent before the flag existed.
- Once per target, before warmup, the runner runs one extra untimed request and
  inspects that response. `FORMAT JSON` is required because the text `ANALYZE`
  output is plan lines, and a label value or a filter can begin a line with
  anything; the JSON form answers a plan tree instead. The assertion walks that
  tree's `children` and reads each node's `name` only, accepting a node whose name
  is `FusedSeries` or `FusedSeriesExec` (the name may carry the rest of its plan
  line). A node's `param` is never read, because that is where a label value or a
  filter spells the marker, and the trailing `Total rows: N` cell is text that
  carries no node. The timed samples themselves are not re-inspected.

`TQL ANALYZE ... FORMAT JSON` proves itself: the untimed request is that statement.
A `TQL EVAL` answers data rows, not a plan tree, so the probe sends its twin — the
same start, end, step, lookback, expression and alias written as `TQL ANALYZE
FORMAT JSON (...)`, with the same hints — and the timed samples stay the EVAL the
case declares. The baseline's native route declines the aliased `TQL ANALYZE` probe
of this count, so its `TQL EVAL` leaves `AS <alias>` out and the column takes the
expression's name; that is not a statement about `TQL ANALYZE` aliases in general.
Both targets run the probe, so both are proved before they are compared. An
explicit `query.experimental_native_promql` request does not fall back: a
statement the native compiler declines fails the request instead of being planned
another way, and the probe fails with the cause it recorded.

A plan tree without such a node, or a response that is not a JSON plan tree, fails
that target: the run records a `validation_errors` entry naming the case, query,
and target plus the observed response, and reports no benchmark measurement for
that query, so its latency is never compared. The earlier validation sample of the
first query keeps its own latency; `measure` exits non-zero.

A `require_native` query whose statement is neither a `TQL ANALYZE [VERBOSE]
FORMAT JSON (...)` form nor a single `TQL EVAL` — `kind = "prom_http"`, `TQL
EXPLAIN`, `TQL ANALYZE` without `FORMAT JSON`, plain SQL, several statements — is a
configuration error: the run stops before it contacts either target, with a
message naming the case and the query. Nothing else answers a plan tree of the
statement being timed, so nothing else could prove the route. The statement is
parsed, so a keyword that only appears in a comment does not qualify. The same
holds for a `require_native` query that lists `base_session_sql` or
`candidate_session_sql`: a request that carries statements ahead of the query is
answered in the default multi-statement format without the request hints, so the
assertion would read a response that can prove nothing. A `prom_http` query with
session statements is rejected as well, because the Prometheus range request
carries none and would silently ignore them.

An unknown `query.*` option is a hard HTTP error, so a target whose binary
predates `query.experimental_native_promql` fails the assertion instead of being
timed on the legacy route. A `require_native` case needs a base that supports the
option, and the same holds for the candidate.

### Scan metric bounds

`candidate_min_scan_metrics` and `candidate_max_scan_metrics` (tables of metric
name to unsigned integer) bound the work each scan of the candidate reports:

```toml
[scenario.queries.thresholds.candidate_min_scan_metrics]
narthex_prepare_early_windows = 1
narthex_prepare_first_chunk_ns = 1
narthex_prepare_window_max_series = 1

[scenario.queries.thresholds.candidate_max_scan_metrics]
narthex_prepare_window_max_series = 4096
```

These are the scan's own metrics. `narthex_prepare_early_windows` counts early
prepared windows, `narthex_prepare_window_max_series` is the largest series count
of one prepared window — a series count, not a peak-memory figure — and
`narthex_prepare_first_chunk_ns` times the first poll of the scan to the first raw
chunk it yields, not an HTTP response.

They are legal only on a named `require_native` `TQL ANALYZE ... FORMAT JSON`
result query, whose `name` must be nonblank and unique: only that statement
answers the plan trees the bounds are read from (a `require_native` `TQL EVAL` is
proved by its twin, but its timed samples carry no plan tree), and the measurement
carrying the bounds is the one found by that name. Anything else, and a value that
is not a non-empty table of integers, is a configuration error before either
target is contacted. A runner that predates the keys rejects them as unsupported
thresholds instead of ignoring them.

After the candidate has been timed, every measured sample's plan rows are read:
only nodes whose own `name` is `SeriesScanExec` count, reached through `children`
of every row (a distributed answer repeats `(stage, node)` identifiers, so every
row is read in order), and only a node's own numeric `metrics` table is evidence,
so a `param` that spells the name is not a scan. Every matching scan must report
each metric as an unsigned integer within its bound, and figures are never summed
or reduced across scans or samples, so one scan cannot satisfy another's bound. A
sample must carry at least one scan; a row that is not a node of the shape the
JSON analyze output serializes (nonempty `name`, `children`, `metrics`) fails
instead of leaving its scans unchecked, only the trailing `Total rows: N` line is
tolerated as text, and a measurement short of its `iterations` or a skipped query
fails too.

Each bound is one `thresholds` entry with the figure of every scan of every
sample, and a failure fails the case. The latency thresholds keep their entries,
and the base is never read, so a base that predates the metric still compares
latency.

## Metrics

Primary gates should compare query work rather than plan text:

- scanned files / file ranges
- scanned rows or row groups
- bytes read when available
- pruning ratio
- query latency median/p95
- output row count as a sanity check

Plan details such as pushed filters are useful diagnostics, but should not be the
main pass/fail signal.

## Runner lifecycle

`.github/scripts/query-regression-run.py` is the outer CI driver. It resolves the
base and candidate `greptime` binaries, candidate `query_perf_fixture`, and
candidate `query_regression_runner`; allocates disjoint localhost
meta/datanode/frontend HTTP, gRPC, MySQL, and Postgres ports for each target; and
writes component logs below `<work-dir>/<target>/logs/`.

The Rust runner consumes the normalized plan and endpoint ports. For
`direct_readable_sst`, the driver starts both clusters, runs `prepare-direct`,
stops only both datanodes, writes File-object-store destination TOMLs, invokes
`materialize` for every fixture and target, restarts datanodes, then runs
`measure` (with one frontend restart retry). `materialize` uses OpenDAL and only
replaces the fixture's exact region prefix in each target data home.

For `prom_remote_write_then_query`, it renders one frontend configuration per
target with `render-remote-config --target <target>`, starts both clusters, runs
`prepare-remote` and `measure`, stops both datanodes, then runs
`finalize-remote`. Finalization owns storage inspection and read-bench against
the quiescent data homes. Both paths write `query-regression-report.json` in the
case work directory and always clean up the remaining components.

For local orchestration after building the three binaries, invoke the outer
driver directly:

```bash
uv run --no-project python .github/scripts/query-regression-run.py \
  --cases tests/perf/query_cases/smoke_direct_sst/case.toml \
  --base-bin /path/to/base/greptime \
  --candidate-bin /path/to/candidate/greptime \
  --fixture-generator /path/to/query_perf_fixture \
  --runner /path/to/query_regression_runner \
  --work-dir /tmp/query-regression-work
```

### SST float BSS comparison

`tests/perf/query_cases/sst_float_bss/case.toml` is included in the routine
`all` default case group and compares a default empty physical metric table with
a candidate byte-stream-split (BSS) physical table. It writes 1,000 series × 4,320 samples
(4,320,000 rows) using synthetic `bounded_mixed` values: 95% integral series and
5% nonintegral series, with bounded per-series fluctuation rather than globally
unique values. This deliberately matches a 95/5 design; it is not an empirical
claim about any production population. A separate survey sample found 94.79%
integral values, but that observation does not make its values globally unique.
Current mixed-data evidence, including SST inspection, exact-bit row verification,
warmed endpoint SQL, and both warm-reader projections, is recorded in
[`query_cases/sst_float_bss/RESULTS.md`](query_cases/sst_float_bss/RESULTS.md).
Timing observations were collected while other builds saturated the shared host;
they are not performance acceptance evidence. Before rerunning timings, ensure
the host is idle (not merely this agent), record load throughout, and avoid
concurrent builds. CPU affinity alone does not isolate memory or I/O contention.
The historical unique-integer workload is preserved only in Git history and does
not apply to this case.
Both targets must use the exact same release `greptime` binary; only the
per-target table setup SQL differs. Run the existing driver from a checkout
containing that binary, with absolute paths and fresh data directories for every
run:

```bash
REPO="$(pwd -P)"
RELEASE_GREPTIME="/absolute/path/to/release/greptime"
FIXTURE_GENERATOR="/absolute/path/to/release/query_perf_fixture"
RUNNER="/absolute/path/to/release/query_regression_runner"
WORK_DIR="/absolute/path/to/fresh/sst-float-bss-run-1"
cd "$REPO"
uv run --no-project python "$REPO/.github/scripts/query-regression-run.py" \
  --cases "$REPO/tests/perf/query_cases/sst_float_bss/case.toml" \
  --base-src "$REPO" \
  --candidate-src . \
  --base-bin "$RELEASE_GREPTIME" \
  --candidate-bin "$RELEASE_GREPTIME" \
  --fixture-generator "$FIXTURE_GENERATOR" \
  --runner "$RUNNER" \
  --work-dir "$WORK_DIR" \
  --summary-script "$REPO/.github/scripts/query-regression-summary.py"
```

Repeat the command three times with a different fresh absolute `WORK_DIR` each
run. In each `query-regression-report.json`, compare base and candidate
`targets[].storage_inspection.summary.summary.total_file_size`, and each query's
`targets[].measurements[].latency_ms_median`. Storage percentage is
`(candidate_total_file_size - base_total_file_size) / base_total_file_size * 100`;
query latency percentage is
`(candidate_latency_ms_median - base_latency_ms_median) / base_latency_ms_median * 100`.
The configured three warmups occur after the initial query validation and before
that query's 15 measured endpoint requests, so query latency is a warmed
frontend/cache measurement. The case restricts storage inspection to
`data/greptime/public`, excluding `greptime_private` SSTs. After the datanodes
stop, it also runs seven iterations of value-only `parquetbench` for all
inspected SST files and sequential `scanbench` over the corresponding regions,
with parallelism one. The three explicit flushes yielded six SSTs in the observed
mixed runs—three 1,105,920-row files and three 334,080-row files—because storage split each
flush; this is an observation, not a guaranteed file layout. Their per-run
output and aggregate `parquetbench_median_average_ms` and
`scanbench_median_average_ms` are under
`targets[].read_bench`; they are quiescent local-file read/scan diagnostics, not
warmed frontend-query latency measurements. Bench averages include iteration one;
no OS cache is dropped, and the driver runs base before candidate.

Historical [PR #8548](https://github.com/GreptimeTeam/greptimedb/pull/8548)
reported storage savings alongside warm-read slowdowns for a different mixed
counter/gauge study. It used value-only and all-column projections, discarded the
first iteration, and alternated target order. This case reuses that reader
measurement approach, not its dataset or results. For the supplementary warm
comparison, reuse recorded commands against stopped data directories with eight
iterations, discard iteration one, and alternate target order for eight rounds.
For parquetbench, sum all per-file warm medians before taking the outer median;
for scanbench, take the outer median of whole-region warm medians. Keep
post-flush and post-compaction measurements separate.

The case's `-5.0` storage target and `25` query-latency guardrail are experimental
acceptance targets, not observed-benefit claims; do not relax them if a run
fails. Its three periodic flushes and shared high TWCS trigger avoid the normal
four-file compaction trigger from confounding the layout. Check footer encodings
(BSS on candidate and no BSS on base) and data equality from the artifacts rather
than through a new harness framework.

For a focused manual reproduction of the Mito prefilter all-match optimization, use the existing lifecycle command above with `--cases tests/perf/query_cases/mito_prefilter_all_match/case.toml`. Its four count probes require explicit result inspection rather than automatic validation: expect `262144`, `131072`, `16896`, and `16896` in query order. The default lifecycle retains caches, so the optimization remains exercised but its timing includes warm-cache effects; use an explicitly configured cold environment when a cold comparison is required.

The Rust runner subcommands are also useful for focused diagnostics:

```bash
query_regression_runner prepare-direct --case <case.toml> --fixture-generator <fixture> \
  --base-http-port <port> --candidate-http-port <port> --fixture-dir <dir> --output <json>
query_regression_runner materialize --fixture-dir <dir> --destination <toml>
query_regression_runner measure --case <case.toml> --fixture-generator <fixture> \
  --base-http-port <port> --candidate-http-port <port> --output <report.json>
```

## GitHub Actions

`.github/workflows/query-regression.yml` provides an opt-in CI entrypoint for
query regression runs. By default, it builds its own binaries:

- base `greptime` from the PR base commit, or `workflow_dispatch` `base_ref`
- candidate `greptime`, `query_perf_fixture`, and `query_regression_runner` from
  the PR merge ref/current candidate checkout
- outer driver and summary formatter from the candidate checkout

For source targets, the workflow builds `greptime` as a normal release-equivalent
binary. Candidate `query_perf_fixture` and `query_regression_runner` are the
extra head-side helpers; `finalize-remote` uses candidate `greptime datanode
parquetbench/scanbench` as the read-bench tool against each target's data directory.

### Docker image targets

`base_image` and `candidate_image` are independent optional inputs to manual
and reusable query-regression workflows. Leave an input empty to build that
side from source, or set it to a GreptimeDB image tag/digest to skip its server
build. All four source/image combinations are supported. PR slash-command runs
continue to use verified source revisions; image overrides are rejected for PR
admission so reports cannot attribute an image to a different commit.

The candidate checkout still supplies cases and builds `query_perf_fixture`
and `query_regression_runner`, even with two image targets. `base_ref` and
`candidate_ref` remain required for reusable calls. Remote-write read-bench
commands use the candidate target, including its image when configured.

The local driver accepts `--base-image` / `--candidate-image` (or `BASE_IMAGE` /
`CANDIDATE_IMAGE`). An image overrides that side's `--*-bin`. For example:

```bash
python3 .github/scripts/query-regression-run.py \
  --candidate-src . \
  --base-image greptime/greptimedb:v1.3.0 \
  --candidate-bin /absolute/path/to/candidate/greptime \
  --fixture-generator /absolute/path/to/query_perf_fixture \
  --runner /absolute/path/to/query_regression_runner \
  --cases tests/perf/query_cases/smoke_direct_sst/case.toml \
  --summary-script .github/scripts/query-regression-summary.py
```

Image targets require Linux and a local Docker daemon accessible to the runner
user; the workflow checks access before building. For image targets, ECS
provisioning enables the existing `enable-docker` option: root cloud-init starts
the image-provided Docker daemon, grants the runner Docker group access, and
verifies access before starting the runner. Source-only runs keep this option
disabled. No ECS image rebuild is needed. Manually managed hosts must provision
Docker access and restart the runner service before selecting image targets.
Images must expose the GreptimeDB binary at `/greptime/bin/greptime` and support
the commands and data formats used by the selected cases. Images are pulled
when absent locally, then pinned to their inspected image ID for the entire
run; use a registry digest for repeatability across hosts. Reports include
requested images, resolved IDs and repository digests alongside source commit
identities.

Containers use host networking and the runner's UID/GID. The run work directory
is bind-mounted at the same absolute path, preserving generated configuration,
SST materialization, logs and post-stop storage inspection. No additional CPU
or memory limits are imposed. Keep host resources and workloads comparable;
container execution and image build options can still affect timing. Use a
fresh work directory for each run. Container cleanup completes before the
lifecycle proceeds to storage inspection or a component restart.

The workflow runs when an allowlisted repository admin comments
`/query-regression` on a non-draft PR. It does not rerun on pushes,
ready-for-review, or reopen events. `/query-regression` runs the nine routine
default cases, including `sst_float_bss`, `promql_instant_last_row_9034`, and
`mito_prefilter_all_match`; the automated Query Regression Nightly selects the
`nightly` group, which adds `promql_discovery_shared_narthex` to the routine
default cases. `/query-regression heavy` runs the heavy set: the
high-cardinality remote-write #7913 case, the two constant-tag concat cases, and
`many_short_series`. PR runs build base/candidate once and
use `--allow-large-fixture`. Manual `workflow_dispatch` runs can pass `all`,
`nightly`, `heavy`, one case path, or a comma/whitespace-separated list of case
paths, and can override refs.

Comment admission is two workflows. `slash-command-dispatch.yml` uses
[peter-evans/slash-command-dispatch](https://github.com/peter-evans/slash-command-dispatch)
to parse the first line of a PR comment and, for `/query-regression`,
`repository_dispatch` a payload with the comment, actor, args, and PR number.
`query-regression-slash.yml` handles that event: it requires the dispatch
sender to be `github-actions[bot]`, re-checks
`QUERY_REGRESSION_COMMENT_ALLOWLIST` (comma/whitespace-separated GitHub logins)
and repository `admin` permission, requires the current PR head to match the
head SHA peter-evans snapshotted at comment time, then snapshots
merge/head/base SHAs and calls the reusable workflow. If the head moved while
the handler was queued, admission denies and asks for another
`/query-regression`. Same-repo dispatch uses `github.token` with
`contents: write`; GitHub starts the handler for `GITHUB_TOKEN`-created
`repository_dispatch` events. The handler runs on the default branch, so it
has secrets even for fork PRs. A later head
change does not retarget an already queued run; comment `/query-regression`
again after reviewing the new revision. To add another slash command, list it
in the dispatcher and add a `repository_dispatch` handler.
The main report artifact uploads only aggregate/per-target JSON reports,
component logs, and `query-regression-summary.md` with seven-day retention;
fixture data, SSTs, and cluster state are excluded. PR runs also upload a
runner comment artifact with reports. The ubuntu-latest admission job posts a
hidden HMAC-signed marker comment on the admitted PR (`QUERY_REGRESSION_ADMISSION_HMAC`)
and uploads `query-regression-admission` as a lookup hint. The sticky-comment
workflow verifies that marker before posting; the ECS job cannot forge it
because it has neither `issues` write nor the HMAC secret. The workflow writes
the Markdown summary to the workflow step summary and updates a sticky PR
comment through the trusted follow-up workflow.

## Built-in cases

The `promql_pushdown_7913` case is only one case using the generic fixture
format. It generates a high-cardinality metric-like table with a nanosecond time
index and many SSTs with non-overlapping time ranges. Its `timestamp_major`
series layout writes one sample for every series at each scrape timestamp, so
short PromQL/TQL selector windows still scan realistic raw sample volumes. The
queries should show scan-level time filters, tight SST pruning, and enough raw
rows to make distributed PromQL pipeline placement meaningful instead of a
millisecond-scale canary.

Additional SQL optimizer cases:

- `sql_topk_order_by`: single-table TopK / `ORDER BY` on a DOUBLE field with
  time and tag predicates.
- `sql_topk_time_index_selective_filter`: `ORDER BY ts DESC LIMIT 100` with a
  1-in-1000 filter over 64 time-split SSTs; the TopK dynamic filter should let
  the scan skip older SSTs.
- `sql_aggregate_order_by`: grouped aggregate ordered by aggregate value with a
  `LIMIT`.
- `sql_join_filter_order`: two direct-SST tables joined on a shared tag with
  time filters, aggregate ordering, and `LIMIT`.
- `sql_join_dist_broadcast`: a 32-SST fact table joined with a 16-row dimension
  table, comparing the frontend join with the materialized broadcast join of
  the experimental `experimental_dist_join` opt-in. Only the candidate target
  sends the opt-in, through `candidate_session_sql`; the base sends
  `SET time_zone = 'UTC'` through `base_session_sql`, so both targets are timed on
  the same multi-statement request shape instead of the candidate paying for an
  extra statement and another response format. The scenario sets
  `require_region_statistics = true`, so both targets wait for every table's
  leader report with a non-zero SST size before they measure anything, and
  `candidate_require_plan_contains = ["MaterializeExec"]` makes the candidate
  prove that its untimed `EXPLAIN ANALYZE` plan materialized the build side. A
  candidate build without the rewrite fails the opt-in with `NotSupported` and
  then the plan assertion, instead of measuring the frontend join twice. The
  volatile build side of the rewrite, which this case cannot observe with one
  probe region, is covered by `tests/cases/distributed/explain/dist_join.sql`.

These cases are not part of the routine default case group; run them by path, for
example `--cases tests/perf/query_cases/sql_join_dist_broadcast/case.toml`.

### Precompiled query-regression helpers

`helpers_image` is optional in Query Regression (dispatch and reusable calls).
The empty default still builds both helpers from the candidate source. Set it to
`pinned` to use the `QUERY_REGRESSION_HELPERS_IMAGE` repository variable, or provide an explicit
`image@sha256:...` reference. With both database image inputs and a helper image,
the run skips all Cargo builds and build-cache preparation. PR comment admission
continues to require source builds.

The helper image is an artifact image containing `query_perf_fixture` and
`query_regression_runner`. They are extracted and run on the host, so their child
processes can use the same database launchers and paths. Images are built on the
query-regression ECS runner; alternate runner hosts must have compatible Linux
x86_64 libraries. Extraction smoke-tests both executables and fails without a
source-build fallback. `helpers-image.json` in the report artifact records the
image digest, image ID, and source revision. Case files and orchestration still
come from the candidate ref; choose a compatible helper revision when changing
the case DSL.

The **Publish query regression helpers** workflow builds and pushes to
`greptime-registry.cn-hangzhou.cr.aliyuncs.com/tools/query-regression-helpers`.
It runs manually or on main when helper sources, packaging, or Cargo.lock change.
After verifying the published digest, it creates or updates the
`QUERY_REGRESSION_HELPERS_IMAGE` Actions repository variable, using
`GH_PERSONAL_ACCESS_TOKEN` with Actions-variable write permission (the same
credential used to update the ECS runner image variable). No version-update PR
is needed. Subsequent runs with `helpers_image: pinned` use that digest; runs
with an explicit digest keep their chosen version, and empty inputs still build
from source. To roll back, set the variable to a previously verified digest.
No mutable `latest` tag is consumed. Local extraction with `pinned` reads the
same name from the environment.
The existing **Release builder images** workflow can also invoke publication via
`release_query_regression_helpers_image`, including for initial branch testing.

Helper publication separates the ECS build from the hosted registry upload.
The ECS job smoke-tests the packaged binaries and compares fixture plans twice,
then retains the image archive and binary checksums as `helpers-image` for seven
days. The hosted job uses Skopeo (as in builder-image publishing), reads back the
published digest, and checks both binaries against those checksums. If upload
fails, rerun failed jobs to reuse the completed build artifact without compiling
again. Runtime compatibility is checked on ECS; the hosted publishing job only
compares bytes because its system libraries can differ.
