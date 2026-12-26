# JSON2 lifecycle case

`case.toml` is a small, directly runnable 8-row capability check. It inserts
literal JSON2 objects, flushes four non-overlapping time ranges, measures the
same queries before and after `ADMIN COMPACT_TABLE(..., 'swcs', '86400')`,
and retains the results in the normal regression report. The compact case is
not a performance workload. A local 60,000-row A/A run has been reported as
passing; verify the report and acceptance criteria for each new run.

Generate the 60,000-row version **before** starting the existing harness:

```bash
python3 tests/perf/query_cases/json2_lifecycle/generate.py /path/to/new/json2_lifecycle_60k.toml
python3 .github/scripts/query-regression-run.py \
  --cases /path/to/new/json2_lifecycle_60k.toml \
  --candidate-src "$PWD" \
  --base-bin /path/to/base/greptime \
  --candidate-bin /path/to/candidate/greptime \
  --fixture-generator /path/to/query_perf_fixture \
  --runner /path/to/query_regression_runner \
  --summary-script "$PWD/.github/scripts/query-regression-summary.py" \
  --github-output /path/to/new/github-output \
  --summary-output /path/to/new/query-regression-summary.md \
  --work-dir /path/to/new/work-dir
```

Run from the repository root with `uv` on `PATH`: the outer driver invokes it
for summary generation even when the driver itself is started with `python3`.
The generated TOML's parent directory must already exist, and the generator
refuses to overwrite an existing file. The path passed to `--cases` must not
contain whitespace or commas: the driver splits selectors on both. Use fresh
GitHub output and summary paths and a new `--work-dir`; their parent directories
must exist. The generator changes only the four `INSERT ... VALUES` query
strings, leaving the normal case DSL and all other statements intact. Python
3.11+ supplies `tomllib`; Python 3.10 needs the `tomli` backport. The generated
TOML includes SQL values only; it does not read source rows at runtime.

A zero driver exit code does **not** mean the case passed. Check that the fresh
`--github-output` file contains `status=0`, then inspect the original
`/path/to/new/work-dir/json2_lifecycle_60k/query-regression-report.json` for
`status: "ok"`, both targets' validation errors and samples, and the data and
SST layout criteria below. The summary alone does not validate the results.

The generated TOML is about 10 MB; each 15,000-row SQL statement is about
2.5 MB before HTTP form encoding (largest encoded request: about 4.38 MB).
Check the server's `http.body_limit` and request timeout for the encoded request;
the ordinary `/v1/sql` default body limit is 64 MB, but a smaller override can
reject it. The report retains the queries in the
normalized scenario and configured queries, and again in each target's samples,
so allow substantially more than 10 MB for it. This is a bounded **SQL literal
VALUES ingestion** benchmark, not client throughput or `INSERT ... SELECT`.
The runner's `latency_ms` and its median/p95 measure the HTTP request through
receipt and JSON parsing of the response, including transmission, server SQL
parsing and insertion. The response's `execution_time_ms`, when present, is a
separate server HTTP-handler duration: it includes query execution and response
preparation, but not client/network overhead, and is not an isolated storage
write time. Do not compare the two as the same metric. Offline fixture
generation and TOML expansion happen outside both; flush and compaction have
their own samples. `INSERT ... SELECT` from either JSON text or a JSON2 source
was found to fail and is deliberately not used.

The direct-SST source has 60,000 rows regardless of case size. It is an
independent deterministic reference, not an input to the target writes:
`source_count` must return 60,000, including on a retry. Every write, DDL,
flush and compact statement has zero warmups and one iteration. Because the
runner executes the first query once for validation before measuring it, the
first query is read-only; `DROP TABLE IF EXISTS` then resets the target even if
the runner retries after restarting the frontend. The two builds must both
support JSON2 and `information_schema.ssts_manifest`.

## Expected report values

The 60k source has `seq` 0..59,999; the nanosecond timestamp associated with
`seq` is `1704067200000000000 + seq * 1000000000`, one second per ordinal.
This describes values, not physical row order. The target uses the same ordinal,
timestamp, and `host{seq % 16}`, split into four 15,000-row writes with a flush
after each. All rows lie within one UTC 86,400-second SWCS window; the queries
avoid timezone-dependent timestamp-string parsing.

JSON2 has explicitly hinted `kind`, `event.code`, and `sparse.present`, with
`max_auto_expanded_paths = 0`. The unhinted `detail` and `matrix` paths stay in
the remainder. For every 1,000th row, `kind = rare`, `event.code = 7`,
`detail.zone = edge` and `matrix[1][1] = 4`; the other rows use `common`, 1,
`core` and 21. The `sparse.present = 42` leaf occurs only on rare rows in the
first batch; `detail.ephemeral.id = 99` occurs only on rare rows in the first
two batches. Thus both an explicitly expanded sparse leaf and an unhinted sparse
remainder key are missing from later flushes. In the reported 60k A/A run,
full-object output represented the missing expanded `sparse.present` as `null`,
while the missing remainder key `detail.ephemeral` was absent. Each batch also
has common rows with the remainder object and array. Rare rows occur only on
`host0` and `host8`, because `seq % 1000 = 0` implies `seq % 16` is 0 or 8. The
`plain_column` predicate `seq % 1000 = 0` is a normal-column control with the
same match count, not an equivalently shaped equality predicate.

For **both** targets, `source_count` has one measured iteration with expected
value 60,000 in either case; it has no `pre_` or `post_` counterpart. The
runner also executes this first read-only query once for validation. Each
`insert_batch_*` reports 2 affected rows in the compact case or 15,000 in the
generated case.

Compare these target-table values in **both** targets' `pre_` and `post_`
measurements:

| Measurement | Compact `case.toml` | Generated 60k |
| --- | ---: | ---: |
| `row_count`, `distinct_times`, `distinct_seq`, `payloads`, `codes`, `zones`, `array_values` | 8 | 60,000 |
| `min_seq` / `max_seq` | 0 / 45,001 | 0 / 59,999 |
| `sum_seq` | 180,004 | 1,799,970,000 |
| `distinct_hosts` | 4 | 16 |
| `sum_codes` | 32 | 60,360 |
| `sparse_present` / `sparse_missing` / `sum_sparse` | 1 / 7 / 42 | 15 / 59,985 / 630 |
| `sparse_remainder_present` / `sparse_remainder_missing` | 2 / 6 | 30 / 59,970 |
| `absent_values` | 0 | 0 |
| `sparse_leaf` / `sparse_remainder` matches | 1 / 2 | 15 / 30 |
| `expanded_leaf`, `remainder_key`, `remainder_array`, `plain_column` matches, each | 4 | 60 (0.1%) |
| `full_object` counts, ordered by count | 1, 1, 2, 4 | 15, 15, 30, 59,940 |

The four `project_expanded_leaf`, `project_remainder_key`,
`project_remainder_array`, and `project_plain_column` queries select `seq` and
the complete `payload`, ordered by `seq`. Every sample, before and after
compaction on either target, should return identical ordered rows and objects:
ordinals 0, 15000, 30000, and 45000 in the compact case, or the 60 ordinals
satisfying `seq % 1000 = 0` in the generated case. The ordinary-column predicate
is an equal-result control, not an equivalent predicate or access path. Compare
these projection timings separately from the original `COUNT(*)` queries and
from `full_object`'s `GROUP BY` measurement.

`ordered_objects` returns the eight template ordinals in ascending order and
must match before and after compaction. `full_object` projects complete objects
**and groups and counts them**; its latency is not a pure projection timing.
It orders only by count, so equal-count objects have no stable relative order.
Compare the object/count pairs as an unordered collection, not row by row.
Inspect all result bodies in the report: the runner checks request success and
compares timings, **not** these expected values or pre/post equality. The 8-row
target is intentionally not expected to match the source count or sum.

Accept a run only when **both targets** have correct expected data and total
rows before and after compaction, and their visible manifest layout changes
from **4 files before** to **1 file after**. `pre_sst_manifest` and
`post_sst_manifest` must each report `sst_rows` of 8 for the compact case or
60,000 for the generated case. Their counts and byte sums are for the current
target table ID, excluding the source and dropped-table remnants. A different
file layout, missing or incorrect data, or an incomplete report is not
acceptable performance evidence even if the process or runner reports success.
SST/index bytes are observations and may differ by build and environment; they
are manifest-visible sizes, not total disk usage or Parquet footer measurements.
