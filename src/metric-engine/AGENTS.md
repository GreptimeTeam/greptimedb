# metric-engine — Agent & Contributor Guide

Navigation aid for `src/metric-engine`. Keep it short and point to code. Paths
are relative to the repo root.

Repo-wide rules that apply here: [`.agents/architecture-invariants.md`](../../.agents/architecture-invariants.md).

## What this crate does

The Metric Engine is optimized for Prometheus-style workloads with a huge number
of small tables. Many **logical** regions (one per metric table) share a single
**physical** pair of Mito2 regions: a data region and a metadata region. Rows
are multiplexed with metric-engine internal identity: dense primary-key mode
injects `__table_id` and `__tsid`, while the default sparse mode encodes them
into `__primary_key`. Reads still add a logical-table filter before forwarding
to the physical data region. It implements `RegionEngine` and delegates all real
storage to `mito2`.

The architecture is documented at the top of `src/metric-engine/src/lib.rs`.

## Module map

| Module | Path | Purpose |
| --- | --- | --- |
| `engine` | `src/metric-engine/src/engine.rs`, `src/metric-engine/src/engine/` | `MetricEngine` (`RegionEngine` impl) and per-op handlers (`create.rs`, `put.rs`, `read.rs`, `alter.rs`, `drop.rs`, ...) |
| `metadata_region` | `src/metric-engine/src/metadata_region.rs` | K-V over a Mito2 region storing logical table/column metadata, with an LRU cache |
| `data_region` | `src/metric-engine/src/data_region.rs` | Wraps the Mito2 data region; forwards writes and manages physical columns |
| `row_modifier` | `src/metric-engine/src/row_modifier.rs` | Rewrites incoming rows for dense or sparse primary-key encoding |
| `batch_modifier` | `src/metric-engine/src/batch_modifier.rs` | Adapter for TSID computation and sparse primary-key encoding in `mito-codec` |
| `state` | `src/metric-engine/src/engine/state.rs` | Physical columns and immutable, name-ordered logical column snapshots |
| `repeated_task` | `src/metric-engine/src/repeated_task.rs` | Periodic metadata-region flush task |
| `utils` | `src/metric-engine/src/utils.rs` | `RegionId` conversions (data vs metadata group), manifest encoding |
| `config` | `src/metric-engine/src/config.rs` | `EngineConfig` (metadata flush interval) |
| `engine/options` | `src/metric-engine/src/engine/options.rs` | Physical data-region options, including the default sparse primary-key encoding |
| `test_util` | `src/metric-engine/src/test_util.rs` | `TestEnv` building the Mito2 + Metric stack |

## Write path

`MetricEngine::handle_request(Put)` (`engine/put.rs`) rejects direct writes to a
physical region, resolves the physical region for the logical id, loads logical
columns from `metadata_region`, then `row_modifier` rewrites the rows according
to the data region's primary-key encoding and forwards the request to the Mito2
data region.

## Read path

`MetricEngine::handle_query` (`engine/read.rs`): a query against a logical region
is rewritten to add a `__table_id == <logical_id>` filter and forwarded to the
Mito2 data region. Queries against a physical region pass straight through.

Sketch queries support physical regions only and forward through
`utils::to_data_region_id`; logical-region sketch reads are unsupported.

## Public surface

- Entry: `MetricEngine` in `src/metric-engine/src/engine.rs`, built via `try_new(mito, config)`.
- `MetricEngine::put_regions_batch` returns each physical group's outcome with its input indices; a failed group does not stop other groups.
- `MetricEngine::metadata_region_role` reports the role used by metadata compaction pauses. `RegionEngine::role` reports the data region role.
- Trait: `impl RegionEngine for MetricEngine` (name = `"metric"`).
- Depends on `mito2`, `store-api`, and `mito-codec` (sparse primary key codec).

## When you change X, also touch Y

- **Reserved column ids / names** (`__tsid`, `__table_id`, `__primary_key`): see
  `store-api`'s metric engine consts; keep them in sync with `engine.rs`.
- **Metadata K-V encoding** (`metadata_region.rs`): changes the on-disk metadata layout.
- **RegionId group mapping** (`utils.rs`): data vs metadata region derivation.
- **Physical column rules** (`engine/create/`, `engine/alter/`): auto-created
  physical tables start with both `greptime_value` and `greptime_native_histogram`;
  logical `CREATE` may still add the native histogram `Struct` field to explicit
  1-field physical tables, while logical `ALTER` only adds tag columns.
- **Metadata region catchup** (`engine/catchup.rs`, `mito_catchup_requests`): it names the source;
  where the manifest is published conditionally (object store WAL with write leases), a
  metadata-path region replays the source's tail before it is writable (see mito2), and a source WAL
  range that cannot be read blocks that catchup. `flush_region` (`engine/flush.rs`) flushes the
  metadata region in full on a downgrade. Change the two together.

## Testing

```bash
cargo nextest run -p metric-engine
```

`TestEnv` in `test_util.rs` gives you `mito()` and `metric()` handles.

## Gotchas

- Logical regions on the same physical table share identical column definitions.
  Readers retain their original snapshot across cache invalidation.
- Physical vs logical region confusion: physical regions reject direct user
  writes; operate on logical region ids.
- TSID must be stable for the same tag set — it is a hash over sorted tag names
  + values and may be stored in `__tsid` or encoded into `__primary_key`. The hash
  follows the data region's SST format: Narthex hashes with XXH3-128, every other
  format keeps FxHash, and every write path selects it through
  `mito_codec::tsid::TsidHash::from_sst_format`.
- Metadata reads use an LRU cache. Metadata writes take the per-region cache
  write lock and invalidate the cache after the Mito2 write succeeds; preserve
  that ordering when adding a metadata mutation path.
- Logical CREATE publishes the columns it resolved from the physical schema in
  the engine state after its metadata write, so the first write after CREATE
  serves them without reloading the metadata cache. Keep the definitions CREATE
  writes to the metadata region and the ones it publishes in sync.
- A WAL may acknowledge a metadata write before it is durable. CREATE and ALTER of logical
  regions wait once per request with `MetadataRegion::wait_durable`, DROP once per region, all
  outside the logical region locks. The metadata copy of a repartition waits before it
  removes the copied SSTs of a successful copy and again before it returns.
- Repartition writes all remapped columns before publishing target region markers.
  A retry can replay completed column batches.
- Always convert ids via `utils::to_data_region_id` / `to_metadata_region_id`.
- `MetricEngine::loaded_logical_regions` exposes physical regions' loaded logical
  children. RegionServer captures them before drop/close and unregisters them
  after success; physical removal must also clear logical column caches.

## Maintenance contract

Update this file when you change the logical/physical region model, the injected
columns, the metadata encoding, or the public engine entry points.
