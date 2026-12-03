---
Feature Name: Mito scan cardinality estimation
Tracking Issue: TBD
Date: 2026-12-01
Author: "@Aumnertic"
---

# Query-local cardinality estimates for Mito scans

## Motivation

Mito can already supply an exact row count for an eligible `COUNT(*)`. Consider an ordinary query over a flushed, append-mode table. One SST has 1,000 rows with timestamps spanning 0 through 99 ms. For a query covering `[20, 30) ms`, DataFusion gets no row-count estimate from the scan today. The manifest has enough information to estimate 100 rows if timestamps are roughly uniform. If 800 rows actually fall in that window, execution must return all 800. [Metadata COUNT PR](https://github.com/GreptimeTeam/greptimedb/pull/9891)

## What the scan publishes

`RegionScanExec` should report the rows it expects to emit for the pinned read view, selected ranges and predicates applied inside the scan. For example, a `FilterExec` that runs a separate predicate above a scan estimated at 100 rows can propagate an estimate of 25 rows if it uses 25% selectivity. [DataFusion's precision contract](https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/common/src/stats.rs#L28-L61) and [filter selectivity](https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/physical-plan/src/filter.rs#L359-L387)

| Precision | When the scan can publish it |
| --- | --- |
| `Exact(n)` | A proof covers the entire scan. This includes a proven empty scan, an existing metadata COUNT proof, and an unfiltered append-mode scan whose known source counts equal its visible rows. An eligible `COUNT(*)` may use this value to eliminate the scan. |
| `Inexact(n)` | A model with stated assumptions estimates that the scan will emit `n` rows. The optimizer can use the value for costing. This includes an estimate rounded to zero. |
| `Absent` | The scan lacks evidence for a numeric estimate, or a change to the scan invalidated its statistics. |

A static filter rejected by the scanner and evaluated above it preserves the scan's statistics. A dynamic filter accepted by the scanner or installed by the `RegionScanExec` stream wrapper invalidates them. Reordering the same ranges preserves a whole-scan estimate. A partition, a subset of ranges or a residual scan needs its own statistics. [Scan statistics and filter pushdown](../../src/table/src/table/scan.rs#L999-L1106)

### Scope and existing upper bounds

Under this contract, `Statistics.num_rows = Inexact(n)` on `RegionScanExec` represents expected output cardinality rather than a conservative upper bound. Today `MergeScanExec` publishes a conservative upper bound in `Statistics.num_rows` (for example, two regions with a per-region `LIMIT 50` yield `Inexact(100)`), and DataFusion's limit/fetch statistics also fold caps into `Precision::Inexact`. Separating structural upper bounds from expected point counts across DataFusion operators, `MergeScanExec` and `JoinSelection`—while preserving [the bounded CTE regression](https://github.com/GreptimeTeam/greptimedb/pull/8807)—requires its own Frontend and DataFusion design and is left out of scope for this RFC. [Current MergeScan bounds](../../src/query/src/dist_plan/merge_scan.rs#L661-L676)

### When zero is exact

An exact proof always wins over the model, and a model's zero never suppresses a scan. Only `Exact(0)` lets an eligible `COUNT(*)` drop the scan. A zero that comes from selectivity estimation or rounding stays `Inexact(0)`, and execution still applies the predicates.

Today `aggr::classify` skips files outside the query window and sums an empty set to zero. Its caller runs under `experimental_metadata_aggr` with a COUNT hint. Factor out the empty-input proof so an eligible ordinary scan can use it with the switch off and without a hint. Under the pinned read view and `allows_exact_row_count()` guards (including `request_preserves_rows`), publish `Exact(0)` only when actual scan pruning—including `build_time_range_predicate` and manifest pruning—leaves `files`, readable `memtables` and any other scan sources empty. Do not publish an unflagged `Exact(0)` from non-time predicate contradictions (such as `host = 'a' AND host = 'b'`) when `files` or readable `memtables` remain non-empty: row-level filter evaluators can defer multi-column or schema-evolved predicates to an upper `FilterExec`, and non-append memtables may skip field filtering. On an eligible SST-only scan whose predicates are all supported, a non-time contradiction on a non-empty read set belongs to the model path and produces `Inexact(0)`, while scans with readable memtables or unsupported predicates still return `Absent`. [Read-set pruning](../../src/mito2/src/read/scan_region.rs#L2065-L2085), [current proof entry](../../src/mito2/src/read/scan_region.rs#L634-L641) and [classification](../../src/mito2/src/read/scan_region/aggr.rs#L149-L205)

For retained files, full coverage in the manifest can supply an ordinary estimate. Using their manifest row counts to answer a filtered COUNT requires the gated proof to check the footer bounds. This matters for older SST replacements with stale manifest bounds. [Stale-bounds regression](../../src/mito2/src/engine/metadata_aggr_test.rs#L950-L978)

A model can also produce zero for a nonempty scan. Put three rows at 0, 50 and 99 ms in one row group. The window `[50, 51) ms` covers one of 100 ticks. The estimate rounds from 0.03 to `Inexact(0)`, and execution returns the row at 50 ms.

## Legacy SST row counts

Older manifests can omit `FileMeta.num_rows`. Deserialization supplies zero for that missing field. Version one requires a known manifest count for every SST that could contribute rows. If a time predicate covers a known 10-row SST and a legacy SST with a missing count, publish `Absent`, even with a decoded footer available. `checked_total_rows()` can return `Some(10)` in this case. That subtotal would look equally small if the legacy file contained a million rows. No consumer can tell it apart from a complete count: join order ([`should_swap_join_order`](https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/physical-optimizer/src/join_selection.rs#L100-L113)) and the collect threshold ([`supports_collect_by_thresholds`](https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/physical-optimizer/src/join_selection.rs#L115-L140)) both read the value regardless of precision, and `Precision` has no way to mark a lower bound. A 10-row subtotal would make that side look small enough to collect. If the same window excludes the legacy file and fully covers the known file, an ordinary estimate gives `Inexact(10)`. [Compatibility fix](https://github.com/GreptimeTeam/greptimedb/pull/9759) and [regression test](../../src/mito2/src/read/scan_region.rs#L2718-L2761)

A follow-up could recover the missing physical count from a resident footer after checking file identity, schema and time bounds, and verifying that the row-group counts sum to the footer's file count. If those checks recover 90 rows in the example, the ordinary predicate estimate could be `Inexact(100)`.

## Predicates and planning cost

Start with ordinary Parquet scans over append-mode SSTs. Requests with readable memtables, unproven visibility after deduplication or partition filtering, or row limits and snapshot restrictions fall back to an existing exact proof or `Absent`.

- **Time windows.** Intersect the supported comparisons on the time index. Assume rows are uniform across the discrete ticks between the file's inclusive bounds. For `R` rows, `D` ticks in the range and `H` ticks covered by the window, estimate `R × H / D` and clamp the contribution to `[0, R]`. Prefer evaluating this formula across all non-empty row groups when a decoded footer has usable bounds. Check the file's column identity and timestamp unit, and reconcile group counts with the known manifest total. A zero-row group contributes zero. Use one granularity per file, sum the contributions, round once, and clamp to the count of eligible input rows. Never mix row-group and file-level calculations within one file: if a consistent footer simply lacks usable bounds on a potentially matching row group, fall back to the file-level model only when file-level manifest bounds suffice for all supported predicates, and otherwise return `Absent`. Failed footer reconciliation—mismatched column identity or unit, footer bounds outside the manifest range, or row-group counts not summing to the manifest total—along with overflow or unsafe unit conversion on a possible match always yields `Absent`.
- **Leading tag equality.** For `host = 'a'` on a dense primary key beginning with `host`, preserve `#9891`'s existing same-type comparisons (including rejecting floating-point `NaN` and `±0.0`), and normalize `Dictionary(UInt32, Utf8)` string literals and lossless `CAST(col AS Utf8)` expressions **only when** the leading key's logical type is `Utf8`. Combine repeated equalities after checking that all scan predicates are supported: on an eligible non-empty SST read set, a contradiction yields `Inexact(0)` without reading footers. Use schema-aligned key bounds to exclude a file or identify one host throughout a file or row group, and apply the time model once to each matching group. The default group size is 102,400 rows. A mixed group that may contain the requested host has no per-host frequency in the footer, so its unknown contribution makes the scan estimate `Absent`. A field predicate such as `status > 500` that also runs inside the scan has the same fallback. [Dictionary equality in a SQL plan](../../tests/cases/standalone/optimizer/filter_column_pruning.result#L47-L62), [existing literal matching](../../src/mito2/src/read/scan_region/aggr.rs#L279-L305) and [Parquet row-group size](../../src/mito2/src/sst/parquet.rs#L84-L89)

Prepare these statistics while building `ScanInput`. Use an available exact proof before running the estimator. Version one uses the manifest and already-decoded footers through `get_sst_meta_data_from_mem_cache`. A compact-only entry counts as a miss. Use the file model on a miss if it covers the supported predicates, otherwise publish `Absent`. The ordinary estimator incurs zero compact decodes and zero disk or object-store reads. Decoding a compact footer during planning would raise planning latency, compete with the execution cache for the same entries, and rest on execution reusing the promoted entry, which is an assumption rather than a measurement. A compact-only entry that yields `Absent` is the intended version-one behavior, not a gap to close later by default. Revisit bounded decoding only when benchmarks show a high cold-cache `Absent` rate, and record decodes per query, the fraction of scans returning `Absent`, and p95 planning latency to justify it. [Decoded cache lookup](../../src/mito2/src/cache.rs#L1253-L1272)

## Implementation and validation

**Prove the scan-to-COUNT contract first.** Flush the three timestamps (0, 50 and 99 ms) into one append-mode Parquet row group. Disable `experimental_metadata_aggr` and leave the COUNT hint unset. For each window, construct a real `RegionScanExec` with the predicate in its scan request and assert its whole-scan `Statistics.num_rows`. Pass that same scan to a scalar `COUNT(*)`, apply `AggregateStatistics` in isolation, inspect the returned plan and execute it. Record whether the scan executed. The existing `CountTable` fixture accepts a prebuilt scan. [Same-scanner fixture](../../src/mito2/src/engine/metadata_aggr_test.rs#L961-L978) and [COUNT's exactness check](https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/functions-aggregate/src/count.rs#L386-L417)

| Time window | Required scan statistic before optimization | Optimized plan and execution | SQL count |
| --- | --- | --- | --- |
| `[50, 51) ms` | `Inexact(0)` | Retains and executes the scan | 1 |
| `[1, 40) ms` | `Inexact(1)` | Retains and executes the scan | 0 |
| `[100, 101) ms` | `Exact(0)` | Folds the count to a literal and skips the scan | 0 |

1. **Scan eligibility and invalidation.** Cover a readable memtable that prevents the file-only proof, a contradictory non-time predicate over an eligible non-empty SST read set returning `Inexact(0)` with the flag off, a rejected static filter, and dynamic filters accepted at either layer. A potentially matching legacy file must give `Absent` in both cold and decoded caches.
2. **Predicate estimates.** Add leading-tag equality and test real SQL with `Utf8` dictionary encoding, lossless column casts, non-`Utf8` dense keys, `NaN`/`±0.0` rejection, and aligned vs mixed-host row groups at the default size. Check the time model with two 100-row groups spanning `[0, 9]` and `[90, 99] ms`. A query for `[0, 10) ms` estimates 100 with decoded group bounds and 20 from file bounds alone. Compare estimates against execution on uniform and skewed data. Exercise decoded, compact-only and cold caches and record the planning costs above.

## Follow-ups

- **Frontend region estimates and upper-bound separation.** This RFC covers the Datanode physical plan. `MergeScanExec` publishes a conservative upper bound today because `Statistics` has no bound precision, and its `estimated_num_rows()` doc comment says it is not an expected cardinality. Separating upper bounds from expected point counts in DataFusion, `MergeScanExec` and `JoinSelection`, as well as combining region estimates during Frontend planning, belongs to the separate join-selection design.
- **Legacy footer recovery.** Fill a missing manifest count from a validated resident footer once file identity, schema, time bounds and the row-group sum can be checked.
- **Bounded compact decoding.** Add it only behind the measurements above.
