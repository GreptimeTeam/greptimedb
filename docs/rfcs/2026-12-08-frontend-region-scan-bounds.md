---
Feature Name: Per-region scan upper bounds for Frontend join planning
Tracking Issue: TBD
Date: 2026-12-08
Author: "@Aumnertic"
---

# Per-region scan upper bounds for Frontend join planning

## Motivation

In PoC `#10887`, single-engine planning with the distributed planner disabled (`with_dist_planner = false`) confirmed that DataFusion's local `JoinSelection` acts directly on filtered Mito scan statistics: narrowing the query window from `10 s` to `10 ms` flips `HashJoinExec`'s build side from `devices` to `events`. In distributed queries, however, `MergeScan` sits below the join, so join orientation, broadcast materialization, and Frontend `HashJoinExec` build-side selection all happen on the Frontend. Exposing Frontend bounds through a dedicated `RegionEngine` query lets RFC `#10776` (`#10933`) land Datanode-local `Exact(n)` / `Absent` and unflagged `Exact(0)` on `RegionScanExec` independently, while directly serving the two Frontend consumers that lack partition- and predicate-pruned storage bounds today: [Exact-row RFC][exact-rfc] · [PoC PR][poc-pr] · [broadcast join PR][broadcast-pr] · [broadcast stats PR][dist-stats-pr]

1. **Materialized broadcast join (`#9557` / `#10891` / `#10895` / `#10896` / `#10927`).** `DistJoinStats` prices candidate base tables by `TableId` from heartbeat `region_stats()` (`RegionStat.approximate_bytes`), checking `probe_regions * build_bytes < probe_bytes` (`favors_right_build`) and admitting the build side against `MAX_BROADCAST_BUILD_BYTES` (64 MiB). Because `region_stats()` sums whole-table disk bytes across every region of the physical table:
   - A 10 GiB table narrowed by partition pruning or `WHERE ts >= t0 AND host = 'web-1'` to 2 MiB of surviving SSTs and row groups still reports 10 GiB > 64 MiB and stays on the Frontend join.
   - When the larger table is heavily time-pruned below a 40 MiB unfiltered peer, whole-table bytes either pick the larger scan as the materialized build side or broadcast into a tiny pruned probe.
   - On repartitioned tables, `RegionStatistic.sst_size` and `num_rows` omit SSTs referenced from other regions to avoid whole-table double counting while `approximate_bytes` includes WAL, manifest, and Puffin index bytes, so subsetting `RegionStat` by partition-pruned regions is not a sound per-region scan bound. [RegionStatistic fields][region-stat-fields] · [Mito statistic calculation][mito-region-stat]
2. **Frontend `HashJoinExec` (`PartitionMode::Partitioned` build-side ordering over `MergeScanExec`).** When a join stays on the Frontend (`experimental_dist_join = false`, same-table self-joins, unsupported join types such as semi/anti/full outer, or a build side above 64 MiB), `MergeScanExec::estimated_num_rows()` returns `Absent` unless the remote subplan carries an explicit `LIMIT` (`remote_plan_row_bound * regions.len()`). Without per-scan row bounds, Frontend `HashJoinExec` stays in SQL input order even when partition or predicate pruning narrows the right scan well below the left—yet publishing unpinned remote bounds directly into `MergeScanExec`'s DataFusion `Statistics` would also feed `JoinSelection`'s `supports_collect_by_thresholds` (`CollectLeft`) and upstream `FilterExec` selectivity scaling. [Current MergeScan bounds][merge-bounds] · [MergeScan statistics][merge-stats] · [DataFusion JoinSelection][df-join-selection]

PoC `#10887`'s uniformity-scaled *expected* counts cannot safely price broadcast admission or compare skewed scans: scaling rows or bytes by overlapped ticks makes a 200 MiB burst inside one minute of a day-wide SST look small enough to pass `MAX_BROADCAST_BUILD_BYTES` and then materializes all 200 MiB (and ranks that dense burst below a genuinely smaller peer scan). Both Frontend consumers require **pruning-only upper bounds** that drop only provably disjoint regions, SSTs, row groups, and memtables, and sum 100% of the physical rows and compressed storage bytes of every surviving source.

## Bound semantics and Frontend consumers

For a `MergeScan` occurrence over a frozen selected region slice `regions`, summing per-region bounds produces two distinct upper bounds over **the pinned region `Version`s inspected at estimation time**, each mapped to the consumer whose unit matches it:

| Bound | Unit and emptiness invariant | Frontend consumer |
| --- | --- | --- |
| `max_storage_bytes: u64` | Sum of compressed storage bytes (`FileMeta.file_size` or surviving `RowGroupMetaData::compressed_size()` capped by `file_size`) across non-disjoint SSTs plus `MemtableStats.estimated_bytes` across time-intersecting memtables. `0` represents a proven-empty scan **only** when `max_rows == 0` under complete source coverage; any non-empty source with `0` tracked bytes aborts to `None`. | **Occurrence-scoped `DistJoinStats` (`#10891` / `#10895` / `#10927`).** Replaces `TableId`-wide `(total_bytes, region_count)` for that `MergeScan` site with `(sum_max_storage_bytes, regions.len())` in `favors_right_build` (`N_probe_selected * B_build_bound < B_probe_bound`) and `B_build_bound <= MAX_BROADCAST_BUILD_BYTES`. A proven-empty build (`(0, 0)`) with `B_probe_bound > 0` is admissible; a proven-empty probe (`B_probe_bound == 0`) skips broadcast. |
| `max_rows: u64` | Sum of physical row counts (`FileMeta.num_rows` or surviving `RowGroupMetaData::num_rows()`) across non-disjoint SSTs plus `MemtableStats.num_rows` across time-intersecting memtables. | **Out-of-band `MergeScanExec` bound for `PartitionMode::Partitioned` `HashJoinExec` ordering.** Attached out-of-band on `MergeScanExec` (capped by any structural remote `LIMIT` bound) while `MergeScanExec`'s DataFusion `Statistics` (`num_rows` and `total_byte_size`) stays `Precision::Absent` outside existing structural `LIMIT`s. Consumed solely by a Frontend physical rule that swaps `HashJoinExec` inputs in `PartitionMode::Partitioned` when no selectivity-scaling node sits between `MergeScanExec` and the join; **never** feeds DataFusion's `CollectLeft` decision. |

### What compressed bytes and `MergeScanExec` row bounds constrain

1. **`MAX_BROADCAST_BUILD_BYTES` is a storage-cost threshold and requires a pre-probe encoded-payload guard.** Even without tick scaling, compressed Parquet bytes do not bound decoded Arrow batches or Arrow IPC wire payloads: 100,000 timestamps with a repeated string widened from `8 B` to `1,024 B` occupy `108 KiB` vs `188 KiB` in Parquet (both well under 64 MiB), yet materialize to `1.91 MiB` vs `98.81 MiB` of uncompressed Arrow IPC. Because `#10895` serializes all build batches into a single `prepared_plan` / Flight `Ticket`, a query with ample memory-pool headroom passes `#10896`'s `MemoryConsumer::try_grow` check above 64 MiB and can exceed the gRPC max message size, while `BroadcastFallbackStream` currently triggers only on `BroadcastMaterializeError::ExceededMemoryPool`. Define `MAX_BROADCAST_BUILD_BYTES` (64 MiB) explicitly as a **compressed-storage planning heuristic**, and check the encoded broadcast payload byte length before `MergeScanExec` dispatches the first probe `do_get`—raising a typed `BroadcastMaterializeError` on oversize payloads so `BroadcastFallbackStream` falls back cleanly to the Frontend join before emitting any batch. [Flight ticket dispatch][client-ticket] · [broadcast fallback PR][fallback-pr]
2. **Pricing and `do_get` execution must share one frozen probe region slice, fetched pairwise per join.** In `#10895` / `#10927`, `DistExtensionPlanner` re-evaluates `get_regions()` over `MaterializeBroadcastJoin`'s binary `Join(MaterializedInput, probe_fragment)`, where `PredicateExtractor::collect_filter_expressions` clears all collected filters whenever `plan.inputs().len() > 1`. A 32-region probe narrowed to 1 region on its unary scan can therefore be priced at `1 × 4 MiB` and then dispatched to all 32 regions (`32 × 4 MiB`). Freeze the probe `MergeScan`'s pruned `Vec<RegionId>` on its unary subplan before the broadcast rewrite and carry that exact slice into both `DistJoinStats` pricing (`N_probe_selected`) and `MergeScanExec::with_broadcast`. Likewise, decide bound collection **per candidate join pair**: skip `scan_bounds` only when neither side is partition-pruned or filtered (where `#10891`'s single `region_stats()` lookup suffices with zero Datanode RPCs); whenever either side is pruned or filtered, fetch `scan_bounds` for **both** sides so `favors_right_build` compares commensurate storage bounds rather than discarding a pruned build bound via pairwise fallback. If any selected region on either side returns `None` or times out, both sides fall back together to `#10891`'s whole-table `region_stats()` baseline. [Binary-node filter clear][pred-extractor] · [broadcast outer-join PR][outer-broadcast-pr]
3. **Read-view contract (concurrent writes turn stale bounds into underestimates, `MergeScanExec` never feeds `CollectLeft`, and no selectivity-scaling node may sit below the join).**
   - *Inspected read view vs execution scan (why `MergeScanExec` must not feed `CollectLeft`)*: Freezing `Vec<RegionId>` fixes **which partitions** a `MergeScan` queries, not which storage version they read: Mito's `scan_region` calls `region.version_control.current()` again when `DoGet` opens each region scanner, so a remote `Version` inspected during `GetFlightInfo` cannot be proven quiescent against writes landing before `DoGet`. `RegionScanBounds` is a deterministic upper bound over **the region `Version`s inspected during estimation**, **not** over a newer `Version` opened at execution: if concurrent writes land in between, `max_storage_bytes` and `max_rows` become **underestimates** of what `DoGet` will read. Only the materialized broadcast path has runtime guards (`#10896`'s `MemoryConsumer` pool check and the pre-probe encoded-payload fallback via `BroadcastFallbackStream`); DataFusion's `JoinSelection` has **no** runtime recheck or fallback once `supports_collect_by_thresholds` (1 MiB / `131,072` rows) selects `PartitionMode::CollectLeft`. `MergeScanExec` therefore **must not feed the `CollectLeft` decision at all**: `scan_bounds` leaves `MergeScanExec`'s DataFusion `Statistics.num_rows` at `Precision::Absent` (preserving only `main`'s version-independent remote `LIMIT` bounds), and out-of-band `max_rows` only orients `HashJoinExec` in `PartitionMode::Partitioned`, where both sides remain hash-repartitioned across `target_partitions` regardless of concurrent writes. Consistent with skipping sequence and Flow snapshot fences today, future historical `AS OF` queries must return `None` whenever the estimator cannot open the exact query-specified snapshot—and must never treat a system-version `AS OF` timestamp as a predicate on the table's `TIME INDEX` column. [Mito scan-open `current()`][mito-scan-open]
   - *Out-of-band `MergeScanExec` consumption and direct pass-through join boundary*: Neither `max_storage_bytes` nor `max_rows` is published in `MergeScanExec`'s DataFusion `Statistics` (`total_byte_size` and `num_rows` stay `Precision::Absent` outside structural remote `LIMIT`s). Publishing an upper bound as `Statistics.num_rows = Precision::Inexact(n)` into DataFusion's `ExecutionPlan` tree would let an upstream `FilterExec` multiply unanalyzable local predicates by `default_filter_selectivity` (20%)—silently converting a `500,000`-row upper bound into a `100,000`-row point estimate (`< 131,072`) before `JoinSelection` acts on it. Instead, both consumers read unscaled bounds out-of-band: `DistJoinStats` reads occurrence `max_storage_bytes` directly, and a dedicated Frontend physical rule (running after DataFusion's `JoinSelection` and before `EnsureRequirements`) reorders **only** `HashJoinExec` nodes in `PartitionMode::Partitioned` (keeping `PartitionMode::Partitioned`) when **no selectivity-scaling or row-multiplying operator sits between `MergeScanExec` and the join**. Specifically, the rule walks each join input through row-preserving pass-through wrappers only (`ProjectionExec`, `CoalesceBatchesExec`, `CoalescePartitionsExec`, `RepartitionExec`, `SortExec`, and `skip == 0` `GlobalLimitExec` / `LocalLimitExec` over a row-preserving remote subplan) to extract `min(sum_max_rows, structural_limit_bound)`; any intervening local `FilterExec`, aggregate, join, or union yields `None` for that side and skips reordering (whereas single-table filters pushed inside `MergeScan` execute on Datanodes with no local `FilterExec` above `MergeScanExec`, so they remain eligible). [DataFusion Statistics contract][df-stats] · [DataFusion FilterExec selectivity][df-filter] · [DataFusion JoinSelection][df-join-selection]

## `store-api` contract

Expose a read-only, I/O-free bound query on `RegionEngine` without carrying `LIMIT` caps or shared atomic counters in the request: [RegionEngine trait][region-engine] · [ScanRequest filters][scan-request]

```rust
/// Identity and semantic role of a column bound by the Frontend planner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanColumnBinding {
    pub column_id: ColumnId,
    pub semantic_type: SemanticType,
}

/// Expected schema binding for one column referenced by a scan or filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedScanColumn {
    pub name: String,
    pub binding: ScanColumnBinding,
    pub data_type: datatypes::arrow::datatypes::DataType,
    pub is_nullable: bool,
}

/// Conservative upper bounds over non-disjoint sources in a region's current read view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegionScanBounds {
    pub max_rows: u64,
    pub max_storage_bytes: u64,
}

/// Outcome of a bounded memory-only scan-bound inspection on one region.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RegionScanBoundsOutcome {
    pub bounds: Option<RegionScanBounds>,
    pub consumed_work_units: usize,
}

/// Memory-only request for conservative scan upper bounds on one region.
#[derive(Debug, Clone, Default)]
pub struct RegionScanBoundsRequest {
    /// Referenced columns validated against the region's current metadata.
    pub expected_columns: Vec<ExpectedScanColumn>,
    /// Static top-level conjunction of scan predicates (`ScanRequest.filters` convention).
    pub filters: Vec<datafusion_expr::Expr>,
    /// Optional monotonic planning deadline; returns `bounds = None` if exceeded.
    pub deadline: Option<Instant>,
    /// Optional cap on metadata work units (memtables, SSTs, and resident footer row groups).
    pub max_work_units: Option<usize>,
}
```

`RegionEngine::scan_bounds(&self, region_id: RegionId, request: &RegionScanBoundsRequest) -> Result<RegionScanBoundsOutcome, BoxedError>` defaults to `Ok(RegionScanBoundsOutcome::default())` for engines without memory-resident bounds (`FileEngine`, `MetricEngine` logical wrappers in v1). `RegionScanBoundsRequest` omits `limit` because DataFusion's `LimitExec` and `MergeScanExec::remote_plan_row_bound` already apply structural caps above the scan. Returning `consumed_work_units` by value lets callers deduct work units cleanly without embedding `Arc<AtomicUsize>` in `store-api`.

## Mito memory-resident bound computation

Mito evaluates `scan_bounds` directly against the region's pinned `Version` and `CacheStrategy::get_sst_meta_data_from_mem_cache(..., PageIndexPolicy::Skip)`, performing **zero compact-footer decodes and zero disk or object-store I/O**. [Decoded footer cache lookup][decoded-cache] · [FileMeta layout][file-meta] · [MemtableStats][memtable-stats]

**Complete source coverage and trustworthy byte counts.** `scan_bounds` returns `bounds = None` whenever:
- The region is absent, has unrecovered `pending_tails`, uses `FormatType::Narthex`, exhausts `deadline` or `max_work_units`, or fails `expected_columns` validation (`column_id`, `semantic_type`, `is_nullable`, and Arrow `DataType`, allowing `Utf8` tags bound as `Dictionary(UInt32, Utf8)`).
- **An `ExtensionRangeProvider` is configured (`extension_range_provider_factory.is_some()`).** Enterprise follower regions can read rows from remote extension ranges even when local `version.ssts` and `version.memtables` are both empty, so local emptiness does not prove `(0, 0)`. [Extension provider check][mito-ext-factory] · [Extension scan path][mito-ext-scan]
- **Any retained source has positive rows without positive storage bytes.** On a primary-key-less, timestamp-only table (zero field columns), `SimpleBulkMemtable::write` charges only `key_bytes + value_bytes` (`0 + 0`), yielding `stats().num_rows == n > 0` with `estimated_bytes == 0` (which would also hide memtable volume behind a small coexisting SST). Rejecting any time-intersecting memtable with `stats.num_rows > 0 && stats.estimated_bytes == 0` (alongside `file.size() == 0` on retained SSTs) ensures `bounds = Some((0, 0))` holds if and only if every covered source is empty or pruned. [SimpleBulkMemtable byte accounting][simple-bulk-write] · [SimpleBulkMemtable stats][simple-bulk-stats]

### Monotonicity over unknown conjuncts, memtables, and deduplication

1. **Unrecognized top-level `AND` conjuncts are ignored, not fatal.** Every top-level conjunct in `request.filters` narrows the output set ($|S \cap A \cap B| \le |S \cap A|$). `AggrFilters::for_pruning` extracts supported time-index comparisons and leading primary-key equalities and leaves other conjuncts (such as `status >= 500` or `msg LIKE '%timeout%'`) unpruned.
2. **Time-intersecting memtables contribute snapshot `MemtableStats` and consume work units.** Because `BulkMemtable::stats()` acquires `self.parts.read()` and traverses `BulkParts::held_bytes()`, inspecting a memtable charges `1` work unit before `stats()` and `stats.num_ranges` from the returned snapshot so a multi-part `BulkMemtable` deducts its part count from the remaining SST/footer budget. Each non-empty memtable whose `stats().time_range()` intersects the static time window requires `stats.estimated_bytes > 0` and adds `stats.num_rows` and `stats.estimated_bytes`; memtables disjoint in time add `0`. Sequence fences and `region_partition_expr` only filter rows out at execution time; if concurrent writes arrive after planning, broadcast materialization is guarded at runtime by `#10896`'s `MemoryConsumer` pool check and the pre-probe payload guard, while Frontend `HashJoinExec` stays in `PartitionMode::Partitioned` (never admitting `CollectLeft` from `scan_bounds`). [BulkParts traversal][bulk-held-bytes] · [BulkMemtable stats][bulk-stats]
3. **Deduplicating (`append_mode = false`) regions remain eligible.** Mito deduplication (`LastRow`, `LastNonNull`) and delete tombstones key on `(primary_key, time_index)`. Any predicate over the time index and leading primary key holds identically across all physical versions of `(pk, ts)`, and merging/deletion only reduces output rows relative to physical rows, so summing non-disjoint physical sources remains an upper bound without cross-file overlap checks.

### Extending `AggrFilters` in place and stale-bounds safety

Extend `AggrFilters` in `src/mito2/src/read/scan_region/aggr.rs` rather than maintaining a second filter parser: [Existing `AggrFilters`][aggr-filters] · [`bounds_match` check][bounds-match] · [Manifest file pruning][manifest-prune] · [Execution pruner][exec-pruner]

- **Shared normalizer, two modes.** Keep `AggrFilters::new` (strict mode rejecting unknown conjuncts for `aggr::classify`) and add `AggrFilters::for_pruning` (permissive conjunction mode capturing the discrete inclusive time window `[low, high]` in the time-index `TimeUnit` plus leftmost primary-key equalities). Both share `split_and`, `leftmost_primary_key`, `#9891`'s same-type and `NaN`/`±0.0` guards, and `#10933`'s `Dictionary(UInt32, Utf8)` literal and lossless `CAST(col AS Utf8)` normalization.
- **Three-way key-bound classification (`AllMatch`, `Disjoint`, `PartialOrUnknown`).** Map raw key bounds to the current schema via `PrimaryKeyRangeMapper::map`, decode endpoints with `PrimaryKeyCodec::decode_leftmost`, and compare memcomparable encodings (`DensePrimaryKeyCodec` single-field encoding for `Dense`, `UInt32` value order for `Sparse` `__table_id`). `AllMatch` continues to power `AggrFilters::covers`; `Disjoint` holds when `enc_low <= enc_high` and any required equality target lies outside `[enc_low, enc_high]` (or two required equalities demand distinct values); decode failures, inverted bounds (`enc_low > enc_high`), or interior targets yield `PartialOrUnknown` (retain source).
- **Stale manifest bounds and legacy SSTs.**
  - Every SST intersected by the time window charges `1` work unit and must be a Parquet file with valid non-inverted `time_range`. If an SST survives pruning, **policy 1** from `#10776` applies: `file.num_rows() == 0` (legacy unknown row count) or `file.size() == 0` aborts the region bound with `bounds = None` (`Absent`). A legacy SST excluded by pruning before retention does not taint the remaining read set.
  - **Resident footer reconciliation.** When a decoded footer (`CachedSstMeta`) is in memory, charge `row_groups.len()` work units upfront and reconcile it before trusting either file-level key exclusion or row-group pruning: `parquet_meta.file_metadata().num_rows()` and the row-group row sum must equal `file.num_rows()`, the SST time-index `column_id` must match `version.metadata`, and exact row-group time and `__primary_key` min/max statistics must not exceed `file.time_range()` or `file.raw_primary_key_range()` (matching `aggr::bounds_match`). Any contradiction returns `bounds = None`.
  - **Cold-cache key exclusion matches execution manifest pruning.** When no decoded footer is cached, manifest time pruning always applies, while manifest primary-key `Disjoint` exclusion applies **only under `PrimaryKeyEncoding::Dense`**, where ordinary scan execution (`ScanInput::can_manifest_prune_file` via `FileLevelPruningStats`) itself prunes the SST from manifest key bounds before opening its footer. Under `PrimaryKeyEncoding::Sparse`, valid encoded primary keys start with the internal `(__table_id, __tsid)` prefix (`SparsePrimaryKeyCodec::decode_leftmost` yields `Value::UInt32(table_id)`), whereas `ScanInput::first_primary_key_stats` binds `metadata.primary_key.first()` (the first user tag column); cold `Sparse` SSTs are therefore retained conservatively on key filters until a reconciled resident footer is present. [Sparse key layout][sparse-pk] · [First primary-key stats][first-pk-stats]
  - **Row-group pruning and monotonic byte bounds.** With a reconciled resident footer, drop any row group whose exact time statistics (`null_count == Some(0)`, `min_is_exact && max_is_exact`) or mapped exact `__primary_key` statistics classify as `Disjoint`; row groups missing exact statistics stay `PartialOrUnknown` and contribute in full. Surviving row groups add `rg.num_rows()` to `max_rows`. For `max_storage_bytes`, a cold or unpruned SST adds `file.size()`, whereas an SST with at least one pruned row group adds `sum(surviving rg.compressed_size()).min(file.size())` (falling back to `file.size()` if any surviving row group reports `compressed_size() <= 0`), guaranteeing $\text{hot byte bound} \le \text{cold byte bound}$.

## Batched Flight transport and planning budgets

1. **Side-local, base-table-bound predicate extraction and stable `ColumnId` validation.** Walk each `MergeScanLogicalPlan::input()` in isolation, accepting single-base-table row-non-increasing wrappers (`Projection` without set-returning expressions, `Filter`, `Sort`, `Limit` with `skip == 0`, `SubqueryAlias` over one `TableType::Base` `TableScan`), ignoring `Limit` fetches in the region request, and returning `None` when `QueryContext` carries sequence, Flow, or historical `AS OF` snapshot fences that `version_control.current()` cannot represent. Two boundary rules prevent cross-column and cross-side false pruning:
   - *Side ownership (no cross-join window transfer)*: A `MergeScan`'s bound request may include **only** static predicates that the execution plan actually enforces inside that `MergeScan` before materialization or probing—never windows inferred from the opposing join input across non-equijoin conditions (such as ASOF / precursor lookups). Even when both `l.ts` and `r.ts` bind to valid `ColumnId`s, `l.ts >= 1000` with `r.ts <= l.ts` still requires `r`'s latest configuration row at `900 ms`; transferring `l`'s lower bound to `r` would price `r` without rows that execution reads.
   - *Projection-alias and `Limit` safety*: Do **not** bind outer `Filter` columns to the base table by name across `Limit` or redefining `Projection`s: on `Filter(host = 'b') -> Limit(10) -> Projection(other_tag AS host) -> TableScan`, base `host = 'a'` and `other_tag = 'b'` can return 10 rows while naive name-binding to base `host` passes `ColumnId` checks and prunes the scan to 0. Matching `PredicateExtractor::scan_filters`, v1 uses only predicates bound beneath `Limit` / `TableScan.fetch` and traces at most pure column pass-throughs (`Expr::Column` or `Expr::Alias(Box<Expr::Column>, _)`) back to base-table columns, dropping any outer filter over computed projections. If `TableInfo` lacks stable, unique `ColumnId` metadata for any referenced base column (e.g. legacy or synthetic table metadata), return `None` immediately. [Safe scan filter extraction][pred-extractor]
2. **Single-route peer grouping and `FlightService::get_flight_info` batching.** Rather than calling `RegionQueryHandler::select_target` per region—which calls `PartitionRuleManager::find_region_leader` and linearly scans `region_routes` on every region ($O(R^2)$)—resolve the physical table route once per `MergeScan`, build a `RegionId -> Peer` map honoring `ReadPreference`, and group `regions` into one `GetFlightInfo` batch per `(peer, scan)`. Encode `FlightDescriptor::new_cmd` with a versioned header, `table_id`, `region_ids`, `expected_columns`, `LogicalExprNode` protobuf bytes (`datafusion_proto::logical_plan::to_proto::serialize_expr`, avoiding Substrait `LogicalPlan` and fake `CatalogList` reconstruction on the Datanode), remaining `timeout_ms`, and the batch's allocated `max_work_units`. Standalone invokes `RegionEngine::scan_bounds` in-process without protobuf round-trips. [Per-region route scan][route-scan] · [RegionQueryHandler][region-query] · [Flight `get_flight_info`][flight-info]
3. **Shared query work budget and rolling-upgrade fallback.** One query owns a single shared work-unit budget (`remaining_work_units: AtomicUsize`) and a single planning deadline across all `(peer, scan)` batches: before fanning out concurrent `GetFlightInfo` RPCs, the coordinator slices the remaining work budget across in-flight batches (proportionally to `region_ids.len()`, reclaiming unused units returned via `consumed_work_units` before subsequent waves) so `P` peers × `S` scans cannot multiply metadata work beyond the query cap. Any timeout, zero remaining budget, transport error, `Status::unimplemented` from pre-upgrade Datanodes, or single-region `None` degrades that `MergeScan` to `None` without failing the query.

## Alternatives

- **Engine-neutral pruning struct in `store-api` instead of `Vec<Expr>`.** Moving time-window and key-literal parsing to the Frontend would eliminate `Expr` from `RegionScanBoundsRequest`, but regions can differ in `PrimaryKeyEncoding` (`Dense` vs `Sparse`), `TimeUnit`, or schema-evolved column metadata, and parsing filters twice would diverge from `AggrFilters`. Keeping `Vec<Expr>` matches `ScanRequest.filters` in `store-api` while sending lightweight `LogicalExprNode` bytes (not a Substrait `LogicalPlan`) over Flight.
- **Publishing `RegionScanBounds` in `MergeScanExec` DataFusion `Statistics` (`num_rows` or `total_byte_size`).** Rejected because DataFusion's `JoinSelection` feeds `total_byte_size` (< 1 MiB) and `num_rows` (< `131,072` rows) directly into `supports_collect_by_thresholds` (`PartitionMode::CollectLeft`) with no runtime fallback if concurrent writes land before `DoGet`, compressed Parquet bytes understate decoded Arrow batches, and upstream `FilterExec` nodes silently multiply `num_rows` by `default_filter_selectivity` (20%). Keeping `MergeScanExec` `Statistics` at `Absent` (outside structural remote `LIMIT`s) and reading bounds out-of-band isolates both `DistJoinStats` and `PartitionMode::Partitioned` join ordering from `CollectLeft` and heuristic selectivity scaling.
- **Combining uniformity expected rows with upper bounds in v1.** Deferred. `DistJoinStats` couples orientation with `MAX_BROADCAST_BUILD_BYTES` admission, and out-of-band pruning upper bounds already resolve `#9557` / `#10891` broadcast pricing and Frontend `PartitionMode::Partitioned` join ordering without mixing point estimates and upper bounds.

## Implementation and validation

**Prove the Mito pruning-bound, completeness, and stale-manifest contracts first.** On a dense-key Mito region (`(host STRING TAG, ts TIMESTAMP TIME INDEX, val DOUBLE, status INT)`), flush SSTs with two row groups (`rg0`: `host = 'a'`, `ts` in `[0, 49] ms`, 100 rows, $B_0$ compressed bytes; `rg1`: `host = 'b'`, `ts` in `[50, 99] ms`, 200 rows, $B_1$ compressed bytes; total `file_size` $B_{\text{file}} \ge B_0 + B_1$) and verify `scan_bounds` under both cold (`CachedSstMeta` evicted, zero decodes) and hot (`CachedSstMeta` resident) caches:

| Case and predicate | Cold-cache bound | Hot-cache bound | Required invariant |
| --- | --- | --- | --- |
| Unfiltered | `(300, B_file)` | `(300, B_file)` | Matches whole-file manifest counts and bytes |
| `ts >= 10 AND ts < 20` (10 of 50 ticks in `rg0`) | `(300, B_file)` | `(100, min(B_0, B_file))` | Drops disjoint `rg1`; retains 100% of `rg0` (no tick scaling) |
| `ts >= 100 AND ts < 101` (no `ExtensionRangeProvider`) | `(0, 0)` | `(0, 0)` | Complete source coverage + empty read set yields `(0, 0)` |
| Empty local sources with `ExtensionRangeProvider` configured | `None` | `None` | Uncovered remote extension source blocks false `(0, 0)` |
| Fieldless timestamp-only `SimpleBulkMemtable` (`n > 0` rows, `0` bytes) | `None` | `None` | Rejects positive rows without positive byte accounting |
| `host = 'a'` (including `Dictionary(UInt32, Utf8)` / `CAST`) | `(300, B_file)` | `(100, min(B_0, B_file))` | Hot cache prunes `rg1` by exact `__primary_key` bounds |
| Disjoint leading key (`Dense` `host = 'z'` vs `Sparse` `__table_id = 9999`) | `Dense`: `(0, 0)`; `Sparse`: `(300, B_file)` | `(0, 0)` | Cold key pruning runs only where execution manifest-prunes |
| `ts >= 10 AND ts < 20 AND status >= 500` | `(300, B_file)` | `(100, min(B_0, B_file))` | Unknown `AND` conjunct is ignored safely by monotonicity |
| Live memtable (`50` rows, $B_{\text{mem}} > 0$ bytes in `[10, 30] ms`) + non-append region | `(350, B_file + B_mem)` | `(150, min(B_0, B_file) + B_mem)` | Intersecting memtables (charged to work units) and dedup stay bounded |
| Legacy SST (`num_rows == 0`) retained vs pruned | Retained: `None`; time-pruned: `(0, 0)` | Retained: `None`; time-pruned: `(0, 0)` | Policy 1: retained legacy file returns `Absent` with zero decodes |
| Stale manifest time or PK bounds contradicted by resident footer | N/A | `None` | Resident footer reconciliation rejects contradicted bounds |

1. **Extraction safety, Flight batching, shared budgets, and rolling-upgrade degradation.**
   - *Side-local predicate ownership (ASOF-style precursor regression)*: On a time-partitioned table pair, run `SELECT ... FROM l LEFT JOIN r ON l.host = r.host AND r.ts <= l.ts WHERE l.ts >= 1000` where `l` holds only `a@1000` and `r` holds only `a@900` in an earlier time partition. Because checking SQL output alone would miss a planner bug that falsely bounds `r` at `(0, 0)` while execution still scans `900 ms`, assert directly on `r`'s planning artifacts: `r`'s `RegionScanBoundsRequest.filters` contains no `r.ts >= 1000` bound, `r`'s selected `regions` retains the earlier partition, and `r`'s summed bound reports `max_rows >= 1`.
   - *Projection-aliasing and `Limit` boundary*: Verify `Filter(host = 'b') -> Limit(10) -> Projection(other_tag AS host) -> TableScan` (where base `host = 'a'` and `other_tag = 'b'`) does **not** bind `host = 'b'` to base `host` or prune the scan to `(0, 0)`, while pure alias pass-through `Filter(h = 'a') -> Projection(host AS h) -> TableScan` maps `h` back to base `host`'s `ColumnId`. Verify missing/unstable `ColumnId` metadata and snapshot-fenced queries return `None`.
   - *Transport and shared budget*: Verify single-table-route peer grouping ($O(R)$), shared per-query `remaining_work_units` enforcement across multiple `(peer, scan)` batches (including `BulkMemtable` part counts), deadline expiry, `ALTER TABLE` column-ID mismatch rejection, and `Status::unimplemented` degrading cleanly to `None`.
2. **End-to-end Frontend join consumers (`DistJoinStats` and `MergeScanExec`).**
   - *Same row count, different width & encoded-payload oversize fallback*: Flush two 100,000-row tables differing only in repeated string width (`8 B` -> `108 KiB` Parquet / `1.91 MiB` Arrow IPC vs `1,024 B` -> `188 KiB` Parquet / `98.81 MiB` Arrow IPC). Verify byte-based `scan_bounds` distinguishes different column widths at equal row counts, and verify that when the `1,024 B` build side's encoded broadcast payload exceeds the wire payload cap (> 64 MiB), the pre-probe guard raises `BroadcastMaterializeError` and `BroadcastFallbackStream` replays the query on the Frontend join instead of sending an oversize Flight ticket.
   - *Frozen probe regions and pairwise bounds (`#9557` / `#10895` / `#10927`)*: On a 32-region partitioned probe table narrowed by `WHERE` to 1 region joined against a 4 MiB unfiltered full-table build side, verify: (a) `scan_bounds` is fetched pairwise for **both** sides so the pruned/unpruned pair is priced without falling back to whole-table `region_stats()`; (b) the actual `do_get` calls hit **only the 1 selected probe region** (not all 32 regions). Also verify orientation flip when a larger table is time-pruned below a smaller unfiltered peer.
   - *Frontend `HashJoinExec` (`PartitionMode::Partitioned` ordering) and local `FilterExec` gate*: With `experimental_dist_join = false`, verify out-of-band `MergeScanExec` row bounds swap a smaller time/tag-pruned right scan (including same-table self-joins) onto `HashJoinExec`'s left build side **while keeping `PartitionMode::Partitioned`** (`MergeScanExec` `Statistics.num_rows` stays `Absent`, never admitting `PartitionMode::CollectLeft` when `max_rows < 131,072` without a remote `LIMIT`). Add an explicit plan test placing a local residual `FilterExec` above a `500,000`-row `MergeScanExec` joined against a `200,000`-row unfiltered `MergeScanExec`, asserting that `FilterExec` keeps `Statistics.num_rows == Absent`, `PartitionMode` stays `Partitioned` (never `CollectLeft` via `500,000 × 20% = 100,000 < 131,072`), and the intervening `FilterExec` prevents swapping the `500,000`-row side onto the build input.

## Follow-ups

- **Leading-key range and `IN`-list pruning in `AggrFilters`.** Extend `AggrFilters::for_pruning` to `<`, `<=`, `>`, `>=`, and bounded `IN (...)` predicates on the leftmost primary key once equality bounds land.
- **Legacy footer recovery.** Populate missing `FileMeta.num_rows` from an already-resident validated footer (shared follow-up with `#10776`).
- **Selection-only expected-row estimates.** Revisit uniformity or histogram point estimates only if a selection-only consumer is introduced that is strictly isolated from `MAX_BROADCAST_BUILD_BYTES` and `CollectLeft` admission thresholds.

[exact-rfc]: https://github.com/GreptimeTeam/greptimedb/pull/10776
[poc-pr]: https://github.com/GreptimeTeam/greptimedb/pull/10887
[broadcast-pr]: https://github.com/GreptimeTeam/greptimedb/pull/9557
[dist-stats-pr]: https://github.com/GreptimeTeam/greptimedb/pull/10891
[fallback-pr]: https://github.com/GreptimeTeam/greptimedb/pull/10896
[outer-broadcast-pr]: https://github.com/GreptimeTeam/greptimedb/pull/10927
[merge-bounds]: ../../src/query/src/dist_plan/merge_scan.rs#L661-L676
[merge-stats]: ../../src/query/src/dist_plan/merge_scan.rs#L1259-L1271
[pred-extractor]: ../../src/query/src/dist_plan/predicate_extractor.rs#L127-L184
[client-ticket]: ../../src/client/src/region.rs#L75-L92
[route-scan]: ../../src/partition/src/manager.rs#L249-L261
[region-stat-fields]: ../../src/store-api/src/region_engine.rs#L868-L896
[region-engine]: ../../src/store-api/src/region_engine.rs#L1549-L1685
[scan-request]: ../../src/store-api/src/storage/requests.rs#L49-L70
[mito-region-stat]: ../../src/mito2/src/region.rs#L1055-L1098
[mito-scan-open]: ../../src/mito2/src/engine.rs#L1433-L1445
[mito-ext-factory]: ../../src/mito2/src/engine.rs#L1467-L1482
[mito-ext-scan]: ../../src/mito2/src/read/scan_region.rs#L627-L638
[file-meta]: ../../src/mito2/src/sst/file.rs#L380-L437
[memtable-stats]: ../../src/mito2/src/memtable.rs#L167-L190
[simple-bulk-write]: ../../src/mito2/src/memtable/simple_bulk_memtable.rs#L122-L134
[simple-bulk-stats]: ../../src/mito2/src/memtable/simple_bulk_memtable.rs#L330-L359
[bulk-held-bytes]: ../../src/mito2/src/memtable/bulk.rs#L205-L211
[bulk-stats]: ../../src/mito2/src/memtable/bulk.rs#L676-L695
[decoded-cache]: ../../src/mito2/src/cache.rs#L1313-L1330
[first-pk-stats]: ../../src/mito2/src/read/scan_region.rs#L1610-L1622
[manifest-prune]: ../../src/mito2/src/read/scan_region.rs#L1587-L1675
[exec-pruner]: ../../src/mito2/src/read/pruner.rs#L245-L262
[sparse-pk]: ../../src/mito-codec/src/row_converter/sparse.rs#L565-L572
[bounds-match]: ../../src/mito2/src/read/scan_region/aggr.rs#L145-L164
[aggr-filters]: ../../src/mito2/src/read/scan_region/aggr.rs#L348-L408
[region-query]: ../../src/query/src/region_query.rs#L84-L95
[flight-info]: ../../src/servers/src/grpc/flight.rs#L133-L138
[df-stats]: https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/common/src/stats.rs#L368-L383
[df-filter]: https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/physical-plan/src/filter.rs#L381-L387
[df-join-selection]: https://github.com/GreptimeTeam/datafusion/blob/638a77fb504e86f85ef6053c552bbee1ed814fb9/datafusion/physical-optimizer/src/join_selection.rs#L88-L139
