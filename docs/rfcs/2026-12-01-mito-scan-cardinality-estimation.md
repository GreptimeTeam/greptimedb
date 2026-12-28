---
Feature Name: Exact row counts for ordinary Mito scans
Tracking Issue: TBD
Date: 2026-12-01
Author: "@Aumnertic"
---

# Query-local exact row counts for Mito scans

## Motivation

Mito can already supply an exact row count for an eligible `COUNT(*)` under `experimental_metadata_aggr`, and `RegionScanExec` already publishes `Exact(total_rows)` for an unfiltered append-mode scan over fixed sources. Consider an ordinary query over a flushed, append-mode table whose single SST holds 1,000 rows spanning `[0, 99] ms`. Today `aggr::classify` skips files outside the query window and sums an empty set to zero, but its caller runs only with the experimental flag and a COUNT hint. With the switch off—or in an ordinary `SELECT`, `Filter` or `Join`—a query over `[100, 101) ms` prunes every source during `ScanInput` construction and still reports `Absent`. Under GreptimeDB's default physical plan configuration, `AggregateStatistics`, `EnsureRequirements` and upstream `Filter` and `Join` operators already act on `Exact` statistics; while `FilterExec` and grouped `AggregateExec` also propagate `Inexact(n)` and DataFusion's `Inexact(n)` repartition check sits behind `use_row_number_estimates_to_optimize_partitioning = false`, default Datanode-local plans under `MergeScan` have not yet shown a plan decision that requires point estimates from Mito. [Metadata COUNT PR][count-pr] · [existing scan statistics][scan-stats] · [`FilterExec` stats][df-filter] · [`AggregateExec` stats][df-aggr] · [repartition check][df-repartition] · [default config][df-config]

## What the scan publishes

`RegionScanExec` should publish an exact whole-scan row count whenever the built scan's fixed read sources prove the visible row count, and `Absent` otherwise. We leave `Inexact` scan estimates out of `RegionScanExec` here; distributed join and broadcast decisions happen on the Frontend and require upper-bound semantics covered in Follow-ups. [DataFusion's precision contract][df-precision]

| Precision | When the scan can publish it |
| --- | --- |
| `Exact(n)` | A proof covers every row the built scan can emit. This includes a proven empty scan (`Exact(0)`), an existing gated metadata COUNT proof, and an unfiltered append-mode scan whose fixed source counts equal its visible rows. Any eligible `Exact(n)` lets `AggregateStatistics` fold `COUNT(*)` without scanning; `Exact(0)` proves the scan itself is empty. |
| `Absent` | The scan lacks an exact proof over fixed sources, or an active dynamic filter masks its base statistics. |

### Keeping exact counts across dynamic filters and memtable ranges

Two existing paths need tightening so `Exact(0)` survives physical optimization and positive `Exact(n)` neither undercounts concurrent writes nor overcounts partition-filtered memtables, while preserving existing unflushed `BulkMemtable` `COUNT` folding:

1. **Mask base statistics only while an accepted dynamic filter is active, and restore on `reset_state()` iff whole-scan `ranges` remain intact.** `AggregateStatistics` runs before `FilterPushdown`, and `FilterPushdown` visits leaf `RegionScanExec` nodes even with an empty `parent_filters` slice. Today `RegionScanExec` forwards that empty call into `add_dyn_filters_to_predicate`, and `UnorderedScan`, `SeqScan` and `SeriesScan` call `clear_exact_num_rows()` before checking whether any filter was accepted. On `[100, 101) ms`, the static time predicate also blocks the `total_rows` fallback, turning an ordinary `SELECT`'s `Exact(0)` back into `Absent` before `EnsureRequirements` runs. Furthermore, permanently zeroing `exact_num_rows` and `total_rows_is_exact` on pushdown would leave a reusable scan stuck at `Absent` after `RegionScanExec::reset_state()` clears dynamic filters (`Exact(3) -> Absent -> reset -> Absent`). Instead, scanners and `RegionScanExec::statistics_from_inputs` should mask base exact counts only while at least one scanner-accepted dynamic filter or `pushed_dyn_filters` stream-wrapper filter is active. `reset_state()` clears both filter sets and restores the base exact count only when the original whole-scan `ranges` were preserved; if `ScannerProperties::prepare` narrowed `ranges` to a subset (whether before or during dynamic filtering), that range-subset invalidation stays permanent across `reset_state()`, reporting `Absent`. A static filter rejected by the scanner and evaluated above it preserves the scan's statistics, as does reordering the same whole-scan `ranges`. [Pushdown forwarding][scan-pushdown] · [scan reset][scan-reset] · [range-subset invalidation][range-invalidate] · [UnorderedScan pushdown & reset][unordered-clear] · [SeqScan pushdown & reset][seq-clear] · [SeriesScan pushdown & reset][series-clear] · [DataFusion rule order][df-rules]
2. **Require both fixed range rows and region-partition visibility on memtable ranges.** `checked_total_rows()` sums `FileHandle::num_rows` plus each captured `MemRangeBuilder`'s `stats().num_rows()`, while `source_row_counts_are_exact()` currently checks `region_partition_expr` only on SST `files`. Two distinct memtable invariants govern whether a retained `MemRangeBuilder` can contribute to positive `Exact(n)`:
   - **Range-level row immutability (`BulkMemtable` vs `TimeSeriesMemtable`).** Default `sst_format = flat` (and sparse primary-key encoding) uses `BulkMemtable`, whose `ranges()` captures immutable `part` snapshots and per-part row counts when building the scan; subsequent inserts do not add rows to already-captured parts, and existing SQLness tests already rely on an unflushed append-mode table folding `SELECT count(1)` to a literal and `PlaceholderRowExec`. By contrast, under non-flat dense primary keys, `TimeSeriesMemtable::ranges()` snapshots `self.stats()` once while `Iter::next` reads the shared `SeriesMap` at execution time: inserting `ts = 50` into an open `TimeSeriesMemtable` after building an `Exact(2)` (`ts = 0, 99`) scanner yields three rows on execution while folding `COUNT(*)` returns two. An unbounded append-mode `BulkMemtable` range has a fixed row set when it captures an immutable part. A `TimeSeriesMemtable` range can use the physical row count from `self.stats()` when the memtable is frozen, deduplication is disabled, no sequence bound is set, and the region partition predicate retains every row. With an explicit memtable sequence bound, the iterator filters the rows it yields while `self.stats()` still counts the entire memtable. The scan reports `Absent` in v1.
   - **Region-partition visibility (including frozen memtables).** `ScanRegion::scan_input` passes `predicate`—which includes `region_partition_expr`—into `m.ranges(...)`, and memtable iterators apply it at execution time (for example, `TimeSeriesMemtable`'s `Iter::next` skips non-matching series via `prune_primary_key`). On a region with rule `host < 'm'` and no SQL `WHERE`, a frozen `TimeSeriesMemtable` holding `host = 'a'` and `host = 'z'` has physical range count `2`, so trusting freeze status alone folds `COUNT(*)` to `2` while scanning emits `1`. Every retained `MemRangeBuilder` must therefore also prove that `region_partition_expr` retains all rows in the range (trivially when `region_partition_expr.is_none()`, or via range bounds); lacking either fixed rows or full region-partition visibility, `source_row_counts_are_exact()` returns `false` and `RegionScanExec` publishes `Absent`. [Exactness check and sum][exact-sum] · [default `BulkMemtable` selection][mem-default] · [`BulkMemtable` part capture][bulk-ranges] · [existing unflushed `COUNT(1)` plan][append-count-sql] · [`TimeSeriesMemtable` range construction][mem-ranges] · [memtable predicate wiring][mem-select] · [partition predicate injection][part-inject] · [execution-time series read and skip][mem-iter]

### When zero is exact

Any eligible `Exact(n)` lets `AggregateStatistics` fold `COUNT(*)`, while only `Exact(0)` proves the scan emits zero rows. Factor the empty-read-set proof out of `aggr::classify` so an ordinary scan publishes `Exact(0)` while building `ScanInput`, whether `experimental_metadata_aggr` is off or `ScanHintRule` has set `metadata_aggr_hint` on a SQL `COUNT(*)`. [COUNT's exactness check][df-count] · [SQL `ScanHintRule`][scan-hint]

Distinguish planning-time read-set construction from execution-time pruning. While building `ScanInput`, `exact_sequence_range()` and the memtable time-range check exclude SSTs and memtables outside the request time window; an excluded memtable produces no `MemRangeBuilder` in `input.memtables`, so later writes to it are never read by that built scanner. By contrast, region partition expressions do not drop SSTs during `ScanInput` construction: `should_skip_region_partition()` returning `true` only omits the per-file partition predicate when a file's partition rule already matches the region's rule, while historical SSTs stay in `input.files` until execution-time `Pruner` skips them. [SST read-set construction][sst-select] · [memtable selection][mem-select] · [partition predicate skip][part-skip] · [execution-time pruner][exec-pruner]

Write the v1 empty-scan proof directly as `input.allows_exact_row_count() && input.files.is_empty() && input.memtables.is_empty()`, where `allows_exact_row_count()` already checks `row_preserving_request` and excludes non-empty `extension_ranges`. Evaluate this check **before** `aggr::prepare` / `AggrFilters::new`, and only run `aggr::prepare` when `input.exact_num_rows` is still `None`: that way an empty read set pruned by time bounds publishes `Exact(0)` even when the request carries an extra predicate `AggrFilters` rejects, and a gated `flag = true, hint = true` call cannot overwrite an already-proven `Some(0)` with `aggr::prepare() == None`. Do not publish an unflagged `Exact(0)` when `input.files` or `input.memtables` is non-empty—whether from a contradictory non-time predicate (`host = 'a' AND host = 'b'`) or from historical SSTs that only execution-time `Pruner` could drop—because row-level evaluators can defer multi-column or schema-evolved filters to an upper `FilterExec` and non-append memtables may skip field filtering. For retained files, answering a filtered `COUNT(*)` from manifest counts still requires the gated proof's footer-bound check. [Exact row-count guard][exact-guard] · [gated proof assignment][proof-entry] · [classification][classify] · [stale-bounds regression][stale-bounds]

## Legacy SSTs and `AggrFilters` normalization

Older manifests can omit `FileMeta.num_rows`, which deserializes as zero. Publishing positive `Exact(n)` for an unfiltered append-mode scan requires a known non-zero manifest count on every retained SST whose bounds fit the region schema and partition rule. If a retained SST lacks a manifest row count, `total_rows_is_exact()` is false and `RegionScanExec` publishes `Absent`, even when a decoded footer is cached. If time pruning during `ScanInput` construction excludes the legacy SST and leaves `files` and `memtables` empty under `allows_exact_row_count()`, the empty-read-set proof still yields `Exact(0)`. Ordinary scan statistics perform zero compact-footer decodes and zero disk or object-store reads. [Compatibility fix][compat-fix] · [legacy-file regression][legacy-test] · [decoded cache lookup][decoded-cache]

Leading-tag equality on a dense primary key reuses `#9891`'s same-type comparisons and `NaN`/`±0.0` rejection in `AggrFilters`. Extend `AggrFilters` in place to normalize `Dictionary(UInt32, Utf8)` string literals and lossless `CAST(col AS Utf8)` expressions (only when the leading key's logical type is `Utf8`), which immediately serves gated metadata `COUNT` on dictionary-encoded SQL plans without introducing a second filter parser. Partial-coverage / disjoint key-range exclusion is left out of this PR because the empty-read-set proof above does not call it, and `file_evidence()` currently validates footers only for files placed in `classification.exact`—excluding a file from a stale manifest primary-key range alone would bypass that footer check. The first consumer of partial coverage will extend `AggrFilters` in the same place and add a stale-manifest key-bounds regression. [Dictionary equality in SQL][dict-sql] · [`file_evidence` check][file-evidence] · [existing `AggrFilters`][aggr-filters]

## Implementation and validation

**Prove the scan-to-COUNT, `ScanHintRule` and full-optimizer contracts first.** Flush three timestamps (0, 50 and 99 ms) into one append-mode Parquet row group. With `experimental_metadata_aggr = false` and `metadata_aggr_hint = false`, construct a real `RegionScanExec` for each window below, assert its whole-scan `Statistics.num_rows`, apply `AggregateStatistics` to a scalar `COUNT(*)` and execute it. Also verify the two remaining hint/flag combinations on `[100, 101) ms`: (a) run a real SQL `SELECT COUNT(*) FROM t WHERE ts >= 100 AND ts < 101` with `experimental_metadata_aggr = false` (where `ScanHintRule` sets `metadata_aggr_hint = true`), asserting the plan folds to a literal with zero `scan_partition` calls; (b) construct a `flag = true, hint = true` scan over `[100, 101) ms` plus an extra predicate `AggrFilters` rejects, asserting `exact_num_rows` stays `Some(0)` rather than being overwritten by `aggr::prepare() == None`. Finally, run an ordinary `SELECT` over `[100, 101) ms` through the full physical optimizer pipeline (including `FilterPushdown` and `EnsureRequirements`) and assert the leaf `RegionScanExec` retains `Exact(0)`. [Same-scanner fixture][scanner-fixture] · [SQL `ScanHintRule`][scan-hint] · [gated proof assignment][proof-entry]

| Query window | Required scan statistic before optimization | Optimized `COUNT(*)` plan and execution | SQL count |
| --- | --- | --- | --- |
| Unfiltered | `Exact(3)` | Folds the count to a literal and skips the scan | 3 |
| `[50, 51) ms` | `Absent` | Retains and executes the scan | 1 |
| `[1, 40) ms` | `Absent` | Retains and executes the scan | 0 |
| `[100, 101) ms` | `Exact(0)` | Folds the count to a literal and skips the scan | 0 |

1. **Memtable formats, region partition visibility and `reset_state()`.** Run the same concurrent-write sequence under two append-mode engine configurations without a partition filter (`ts = 0` and `ts = 99`, build an unfiltered scanner, then insert `ts = 50` before execution): under default `sst_format = flat` (`BulkMemtable`), assert the built scanner keeps `Exact(2)` and reads two rows; under explicit non-flat `sst_format = primary_key` with dense primary keys (`TimeSeriesMemtable`), assert the built scanner reports `Absent`, `COUNT(*)` does not fold to two, and execution reads three rows. For an unpartitioned append-mode `TimeSeriesMemtable`, write two rows at distinct timestamps in separate writes, save the committed sequence after the first write, and freeze the memtable after the second. Both ranges report two physical rows. With the saved sequence as an inclusive upper bound, `has_fixed_rows()` is false, the iterator yields one row, the scan reports `Absent`, and `COUNT(*)` returns one. Without a bound, `has_fixed_rows()` is true and the iterator yields two rows. Separately, freeze a `TimeSeriesMemtable` holding `host = 'a'` and `host = 'z'` in a region whose partition rule is `host < 'm'`, build an unfiltered scanner, assert `Absent`, and verify execution emits one row rather than folding `COUNT(*)` to two. Verify non-empty read sets with `host = 'a' AND host = 'b'` or historical SSTs skipped only by execution-time `Pruner` report `Absent`. For dynamic filters, verify no-op `FilterPushdown` preserves `Exact(0)` / `Exact(3)`, an accepted scanner or `pushed_dyn_filters` filter masks statistics to `Absent`, `reset_state()` restores `Exact(3)` when whole-scan `ranges` are intact, and `reset_state()` stays `Absent` if `prepare` narrowed `ranges` to a subset while filtered. Cover a legacy SST (`num_rows == 0`) returning `Absent` when retained and `Exact(0)` when time-pruned out of an otherwise empty read set.
2. **`AggrFilters` normalization.** Test `Dictionary(UInt32, Utf8)` literals, lossless `Utf8` column casts, non-`Utf8` dense keys and `NaN`/`±0.0` rejection through `AggrFilters` on gated metadata `COUNT`.

## Follow-ups

- **Frontend per-region scan bounds.** Joins, shuffle and broadcast are planned on the Frontend (`#9557` broadcast materialization and `MergeScanExec::estimated_num_rows()`). A separate Frontend design will expose conservative per-region row and compressed-byte upper bounds from manifest metadata and resident decoded footers, extending `AggrFilters` in place with partial-coverage / disjoint key exclusion (plus stale-bounds coverage), returning `Absent` on retained legacy SSTs and performing zero compact-footer decodes during planning. [Current MergeScan bounds][merge-bounds]
- **Legacy footer recovery.** Fill a missing manifest row count from a validated resident footer once file identity, schema, time bounds and the row-group sum can be checked.

[count-pr]: https://github.com/GreptimeTeam/greptimedb/pull/9891
[compat-fix]: https://github.com/GreptimeTeam/greptimedb/pull/9759
[scan-reset]: ../../src/table/src/table/scan.rs#L993-L997
[scan-stats]: ../../src/table/src/table/scan.rs#L999-L1043
[scan-pushdown]: ../../src/table/src/table/scan.rs#L1049-L1106
[range-invalidate]: ../../src/store-api/src/region_engine.rs#L411-L420
[unordered-clear]: ../../src/mito2/src/read/unordered_scan.rs#L357-L370
[seq-clear]: ../../src/mito2/src/read/seq_scan.rs#L680-L699
[series-clear]: ../../src/mito2/src/read/series_scan.rs#L886-L908
[exact-guard]: ../../src/mito2/src/read/scan_region.rs#L1806-L1817
[exact-sum]: ../../src/mito2/src/read/scan_region.rs#L1842-L1876
[mem-default]: ../../src/mito2/src/memtable.rs#L575-L620
[bulk-ranges]: ../../src/mito2/src/memtable/bulk.rs#L557-L652
[append-count-sql]: ../../tests/cases/standalone/optimizer/count.result#L67-L115
[mem-ranges]: ../../src/mito2/src/memtable/time_series.rs#L366-L401
[mem-iter]: ../../src/mito2/src/memtable/time_series.rs#L715-L743
[sst-select]: ../../src/mito2/src/read/scan_region.rs#L477-L482
[mem-select]: ../../src/mito2/src/read/scan_region.rs#L515-L539
[part-skip]: ../../src/mito2/src/read/scan_region.rs#L1487-L1503
[part-inject]: ../../src/mito2/src/read/scan_region.rs#L2480-L2509
[exec-pruner]: ../../src/mito2/src/read/pruner.rs#L522-L541
[proof-entry]: ../../src/mito2/src/read/scan_region.rs#L634-L641
[scan-hint]: ../../src/query/src/optimizer/scan_hint.rs#L76-L126
[legacy-test]: ../../src/mito2/src/read/scan_region.rs#L2718-L2761
[file-evidence]: ../../src/mito2/src/read/scan_region/aggr.rs#L77-L110
[classify]: ../../src/mito2/src/read/scan_region/aggr.rs#L149-L205
[aggr-filters]: ../../src/mito2/src/read/scan_region/aggr.rs#L208-L305
[stale-bounds]: ../../src/mito2/src/engine/metadata_aggr_test.rs#L950-L978
[scanner-fixture]: ../../src/mito2/src/engine/metadata_aggr_test.rs#L961-L978
[dict-sql]: ../../tests/cases/standalone/optimizer/filter_column_pruning.result#L47-L62
[decoded-cache]: ../../src/mito2/src/cache.rs#L1253-L1272
[merge-bounds]: ../../src/query/src/dist_plan/merge_scan.rs#L661-L676
[df-precision]: https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/common/src/stats.rs#L28-L61
[df-rules]: https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/physical-optimizer/src/optimizer.rs#L95-L181
[df-repartition]: https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/physical-optimizer/src/ensure_requirements/enforce_distribution.rs#L976-L985
[df-config]: https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/common/src/config.rs#L1025-L1028
[df-count]: https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/functions-aggregate/src/count.rs#L386-L417
[df-filter]: https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/physical-plan/src/filter.rs#L384-L387
[df-aggr]: https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/physical-plan/src/aggregates/mod.rs#L1467-L1529
