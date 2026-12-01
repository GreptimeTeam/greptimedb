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

`RegionScanExec` should report the rows it expects to emit for the pinned read view, selected ranges and predicates applied inside the scan. For example, a `FilterExec` that runs a separate predicate above a scan estimated at 100 rows can propagate an estimate of 25 rows if it uses 25% selectivity. [DataFusion's precision contract](https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/common/src/stats.rs#L28-L55) and [filter selectivity](https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/physical-plan/src/filter.rs#L359-L387)

| Precision | When the scan can publish it |
| --- | --- |
| `Exact(n)` | Mito has an applicable `exact_num_rows()` proof, or the existing unfiltered append-mode path establishes that all counted source rows are visible. Only these paths can supply a count that eliminates an eligible aggregate scan. |
| `Inexact(n)` | An ordinary predicate estimate supplies a value for costing. This includes `Inexact(0)` when the estimated window excludes every candidate and `Inexact(n)` when it covers them all. Execution still applies the predicates. |
| `Absent` | There is no usable estimate for this scan, or a change to the scan invalidated its estimate. |

A static filter rejected by the scanner and evaluated above it preserves the scan's statistics. A dynamic filter accepted by the scanner or installed by the `RegionScanExec` stream wrapper invalidates them. Reordering the same ranges preserves a whole-scan estimate. A partition, a subset of ranges or a residual scan needs its own statistics. [Scan statistics and filter pushdown](../../src/table/src/table/scan.rs#L999-L1106)

## What should a missing SST row count contribute?

Older manifests can omit `FileMeta.num_rows`. Deserialization supplies zero for that missing field. With one known 10-row SST and one such legacy SST, `checked_total_rows()` can yield `Some(10)` even when both files contain data. The existing regression covers exactly this case. [Compatibility fix](https://github.com/GreptimeTeam/greptimedb/pull/9759) and [regression test](../../src/mito2/src/read/scan_region.rs#L2718-L2761)

Suppose a time predicate fully covers both files in an otherwise eligible append-mode scan. The following choices all preserve the existing exact-count proof. They give the optimizer different information.

| Policy for ordinary estimates | Legacy footer unavailable in memory | Resident footer accounts for 90 rows in the legacy file |
| --- | --- | --- |
| Require a known manifest count for every contributing file | `Absent` | `Absent` |
| Fill a missing count from a validated resident footer | `Absent` | `Inexact(100)` |
| Also use the known subtotal when a footer is unavailable | `Inexact(10)` | `Inexact(100)` |

The footer option checks file identity, schema, time bounds and the sum of the row-group counts before using the physical count as input to the predicate model. A row group that explicitly records zero rows contributes zero. The subtotal option gives a lower bound in this example. A legacy file containing a million rows would produce the same `Inexact(10)` on a cache miss, and DataFusion has no flag to tell the consumer how many files the number covers.

If the query excludes the legacy file by time, all three policies give `Inexact(10)`. If the legacy file is the only candidate, can match, and has no independent row-count evidence, we propose `Absent`. **Which policy should the first implementation use for a mix of known and missing counts?** In particular, is there a planner decision for which the subtotal would be preferable to `Absent`?

## Predicates and planning cost

Start with ordinary Parquet scans over append-mode SSTs. Requests with readable memtables, unproven visibility after deduplication or partition filtering, or row limits and snapshot restrictions fall back to an existing exact proof or `Absent`.

- **Time windows.** Intersect the supported comparisons on the time index. For a partially covered file, multiply its row count by the fraction of its timestamp ticks inside the window and round to the nearest row. Use the file's timestamp unit and checked arithmetic. An empty intersection gives `Inexact(0)` before consulting a footer.
- **Leading tag equality.** For `host = 'a'` on a dense primary key beginning with `host`, normalize dictionary string literals and lossless string casts while preserving the existing same-type comparisons. Combine repeated equalities before examining files. Use schema-aligned key bounds to exclude a file or identify one host throughout a file or row group. Apply the time model once to each matching group. The default group size is 102,400 rows. A group spanning several hosts has no per-host frequency in the footer, so a possible match with unknown selectivity yields `Absent` in the first version. A field predicate such as `status > 500` that also runs inside the scan has the same fallback. [Dictionary equality in a SQL plan](../../tests/cases/standalone/optimizer/filter_column_pruning.result#L47-L62) and [Parquet row-group size](../../src/mito2/src/sst/parquet.rs#L84-L89)

Prepare the estimate while building `ScanInput`, after the optional metadata COUNT proof. Use an available proof immediately. Ordinary estimates require no COUNT hint and add zero disk or object-store reads. If the manifest leaves a supported candidate unresolved, consult the decoded footer cache. On a miss we could spend a bounded amount of planning CPU decoding a resident compact footer and promote it under its actual page-index policy so execution can reuse it. The cheaper option uses only already-decoded footers. **Is compact-footer decoding worth including in the first version?** [Mito metadata cache](../../src/mito2/src/cache.rs#L1253-L1356)

## Implementation and validation

1. Implement the precision and invalidation rules with the manifest time-window estimator. In Rust physical-plan tests, assert the precision and value for uniform and skewed data, legacy SSTs, and dynamic filters accepted at either layer. For three rows at 0, 50 and 99 ms, `[50, 51) ms` rounds to `Inexact(0)`. A SQL `COUNT(*)` over that window must still scan and return 1 with metadata aggregation disabled.
2. Add leading-tag equality and the agreed cache policy. Exercise a real SQL `WHERE host = 'a'` with dictionary encoding enabled. Test both aligned and mixed-host row groups at the default size. Compare estimated and actual output, the fraction of queries receiving a numeric estimate, planning latency, footer decode counts and additional storage reads with warm and cold caches.

These estimates are available to the Datanode physical plan. Standalone and distributed SQL joins are planned above `MergeScanExec` on the Frontend. Using region estimates there needs a separate design for obtaining and combining them during Frontend planning. [Frontend row-count bounds](../../src/query/src/dist_plan/merge_scan.rs#L661-L676)
