# mito2 — Agent & Contributor Guide

Navigation aid for `src/mito2`. Keep it short and point to code; do not duplicate
the code here. Paths are relative to the repo root.

Repo-wide rules that apply here: [`.agents/architecture-invariants.md`](../../.agents/architecture-invariants.md).

## What this crate does

Mito2 is GreptimeDB's primary time-series region storage engine. It owns the
write path (memtable + WAL), flushing memtables to Parquet SST files,
TWCS/windowed compaction, and the read path (multi-level merge + dedup with
snapshot isolation). It implements the `RegionEngine` trait from `store-api`.

## Module map

| Module | Path | Purpose |
| --- | --- | --- |
| `engine` | `src/mito2/src/engine.rs` | `MitoEngine` (the `RegionEngine` impl) and request dispatch |
| `worker` | `src/mito2/src/worker.rs`, `src/mito2/src/worker/` | Per-region worker loop; write/alter/flush handlers |
| `region/context` | `src/mito2/src/region/context.rs`, `src/mito2/src/region/context/manifest.rs` | `RegionContext` coordinates state and publication. Its `ManifestWriter` accepts operation-specific inputs. The private fields and raw manager guards stay in the region module. Catchup and GC use `PinnedManifest` to exclude commits across steps. |
| `region` | `src/mito2/src/region.rs`, `src/mito2/src/region/{state,state_control,version}.rs` | `RegionState` predicates, `RegionStateControl` transitions and copy-on-write `VersionControl` snapshots |
| `request` | `src/mito2/src/request.rs` | `WriteRequest`/`RegionRequest` types and result channels |
| `wal` | `src/mito2/src/wal.rs` | Write-ahead log wrapper over `log-store` |
| `memtable` | `src/mito2/src/memtable/` | In-memory write buffers (time-series / bulk / partition) |
| `flush` | `src/mito2/src/flush.rs` | `FlushScheduler`, `WriteBufferManager`, memtable → SST |
| `compaction` | `src/mito2/src/compaction/` | Compaction scheduler (`scheduler.rs` + `scheduler/`), TWCS picker, strict-window manual picker, compactor, memory control |
| `access_layer` | `src/mito2/src/access_layer.rs` | SST read/write over the object store |
| `sst` | `src/mito2/src/sst/` | Parquet format, file metadata, index layout |
| `series_index` | `src/mito2/src/series_index/` | Native series and samples codecs, exact-key discovery and manifest-backed series index maintenance |
| `read` | `src/mito2/src/read/` | `ScanRegion`, merge, dedup, projection, streaming |
| `manifest` | `src/mito2/src/manifest/` | `RegionManifestManager`, manifest actions/edits |
| `cache` | `src/mito2/src/cache.rs` | Write/file/page caches, and the optional [`RemoteCache`](src/cache/remote_cache.rs) hook |
| `gc` | `src/mito2/src/gc.rs`, `src/mito2/src/gc/` | Dropped-file cleanup worker |
| `schedule` | `src/mito2/src/schedule/` | Local/remote background job scheduling |
| `remap_manifest` | `src/mito2/src/remap_manifest.rs` | Manifest path remapping for region copy/migration |
| `config` | `src/mito2/src/config.rs` | `MitoConfig` tuning knobs |
| `tail_replay` | `src/mito2/src/tail_replay.rs`, `src/mito2/src/worker/handle_tail_replay.rs` | Replay of WAL tails into SSTs: pending tails in the background, published with one manifest edit, or a source's tail for a metadata-path catchup, which commits the SSTs itself (`replay_for_catchup`) |
| `temp_file_sweeper` | `src/mito2/src/temp_file_sweeper.rs` | Reclaims temporary files a crashed writer left in a region, triggered when the region becomes a writable leader or a create opens an existing region (under the `hdfs-object-store` feature) |
| `test_util` | `src/mito2/src/test_util.rs` | `TestEnv` and builders (under the `test` feature) |

## Write path

`MitoEngine::handle_request` (`engine.rs`), or `handle_batch_put_requests` for the puts
of one request to several regions (one message per worker) → worker loop
(`worker/handle_write.rs`) → sequence + WAL assembly (`region_write_ctx.rs`) →
`wal.rs` → memtable (`memtable/`) → when buffer pressure trips, `flush.rs`
writes SSTs via `access_layer.rs` and appends a `RegionEdit` to the manifest
(`manifest/manager.rs`).

A log store may ask for a size of an append (`LogStore::max_append_bytes`). The worker then splits
the row writes of a round that exceed it into several batches, in request order.

The worker keeps a submitted batch in flight (`InFlightWrites` in `worker/handle_write.rs`) until
its WAL append has completed and its conversion, if one started, has ended. With an object store WAL,
up to four batches of a worker at a time convert their logged row writes to bulk parts while they
are in flight (`RegionWriteCtx::start_conversion`), except in `last_non_null` regions and regions
whose memtable takes no bulk parts. Small writes of a region that are next to each other in one
append share a part there under the rules of `group_writes`. A batch whose append has completed when
it is queued, which is every batch in the `enqueued` mode, starts no conversion. A conversion writes
to no memtable.
A round applies the ready batches at the front of the queue: it answers
the waiters of the `RegionWriteCtx`s that failed, then merges the others of each region, including
those that skip the WAL, into one. For memtables that take bulk parts, row writes that were not
converted ahead are converted now. Small ones can share a conversion task and a part unless
`TimePartitions::can_share_parts` excludes the region. A region with much of the load in flight
keeps several tasks (`RegionWriteCtx::write_mutations`). `last_non_null` regions write theirs in
sequence order instead. Each waiter gets the result of its own write after the memtable writes
finish.
Every region state or schema change the worker makes drains the writes in flight first
(`drain_writes`). Of the worker's own changes, only a memtable freeze may happen while a write is in
flight, so a write applies to the region's current mutable memtable. Ending staging runs outside the
worker and may change the partition expression meanwhile, but not the columns. The Leader lease may
expire while a write is in flight; applying the write checks it. Until it is applied, a write's
estimated size counts toward the engine's rejection limit, its region's stall and rejection limits
and, for a staging region, the staging limit.

When reconstructing primary key bytes, follow the writer's ordering. Mito encodes
raw tags in declared primary key order. Metric-engine sparse keys encode table ID
and TSID first, then non-null labels in label-name order.

## Read path

`MitoEngine::handle_query` → `MitoEngine::read_snapshot` (`engine.rs`) pins
the region version and samples its role under the version read lock.
`RegionReadSnapshot::scan_region` checks the request's replica requirement
against that role. Callers that check the role before collecting statistics
or scanning must use the same snapshot for that operation.

`read/scan_region.rs` scans memtables and Parquet SSTs
(`sst/parquet.rs`) → merges (`read/`) and dedups by sequence → projected,
filtered `RecordBatch` stream.

Internal series merges use the query runtime pool forwarded through
`QueryScanContext`; reader and output-batch accounting uses the separate scan
memory tracker. Direct scanner callers default to an unbounded operator pool.

Live compaction queries read shared per-region state directly from `MitoRegion`,
without sending a worker request. The scheduler publishes active and pending task
state together; readers clone task Arcs under a short read lock, then filter and
build rows outside the lock. Execution handles provide live background phases.
There is no second task registry or completed-task history. See
`compaction/scheduler/state.rs`. The datanode provider reuses the lazy inspection scan
path and retains residual SQL filters.
Task cancellation uses `RegionRequest::CancelCompaction` through `Region.Handle`;
the owning worker matches the live task ID without entering the DDL queue.
Task-specific cancellation preserves other pending manual work when no DDL is
pending. DDL cancellation retains its existing scheduling fence and priority.

## Public surface

- Entry: `MitoEngine` in `src/mito2/src/engine.rs`, built via `MitoEngineBuilder`.
- Trait: `impl RegionEngine for MitoEngine` (`store-api`'s region engine contract).
- Consumed by `datanode` (sends `RegionRequest`s) and the query layer (scans).

## When you change X, also touch Y

- **Remote cache** (`cache/remote_cache.rs`, compiled with the `enterprise`
  feature only): a plugin may install a `RemoteCacheRef`. Scans read Parquet
  footer, offset index and data ranges, Narthex part ranges and Puffin indexes
  after local misses, querying the cache once per physical object per range-read
  batch and falling back to the object store. Only the Puffin version published
  in the scan snapshot is eligible. Apply the scan policy before building index
  appliers: ordinary queries may opt into read-through, while `BulkOnce` and
  compaction use the cache-only handle. With shared reads, the first
  data batch that misses both caches on all non-empty ranges triggers an eligible
  whole-file refill once per scan. Narthex uses absolute part offsets and the
  logical file's inclusive time upper bound for routing. A normal or pre-encoded
  Parquet flush shares files ending in the natural window captured at flush
  start, and Narthex flush, series-index merge, and frontend ingestion share
  parts in the natural TWCS window captured at write start; tail replay does not
  share. Direct Parquet ingestion uses the input's inclusive upper bound and
  checks the completed file against that window before publishing.
  Staged writes mirror the upload, never the local close, and each
  Narthex part needs an accepted upload, matching final file window, and
  matching byte count before `Finish`. Samples and Parquet compaction require a
  picker-authorized window:
  `PickerOutput.cache_window_start` reaches `CompactionUnit` and
  `CompactionJob`, and only the remote whole-plan entry (`merge_ssts`) turns it
  into a `RemoteWriteContext`. Parquet follows the picker's active window;
  Narthex requires the planned natural window to still be current at write start.
  Local unit execution, including a fallback after a rejected remote
  submission, authorizes nothing. Read routing may report an unknown window as
  `0`, but a write authorization only matches a successfully aligned window.
  The writer checks the bypass budget before splitting the upload into chunks.
  If one encoded row group exceeds the budget, the writer skips caching for
  the entire SST and continues the upload.
  A bypass cancels its forwarding task on every unsuccessful end, including a
  queue that cannot take the Finish frame; only a queued Finish hands the
  stream to the consumer. Without the feature the engine has no cache module,
  no bypass, and no read or write hook; `PickerOutput.cache_window_start`
  remains as inert plan metadata.
  `cache/window.rs` holds the alignment TWCS grouping and cache routing share.
  Without an installed plugin nothing changes.
- **Local file cache** (`cache/local.rs`, `cache/file_cache.rs`): the directory lock must
  cover every live reader and the initialization cleanup. A `Lease` must cover the open
  descriptor and each blocking read that still uses it. An invalidation holds the name
  reservation until its file and index entry are gone, so no replacement is published in
  between. See `LocalFileCache` for rollback to data-only versions.
- **Manifest format** (`manifest/action.rs`): affects crash recovery and
  follower replay. `FileMeta::indexes` identifies whole columns and JSON paths.
  A missing `json_path` denotes a whole-column index. Keep it backward compatible.
  Compaction task state does not belong in the manifest. Compatibility fixtures:
  `tests/compatibility/manifest/region_edit/`,
  `tests/compatibility/manifest/pending_tails/` and
  `tests/compatibility/manifest/region_owner/`.
- **SST layout** (`sst/`): readers must stay compatible with existing files.
- **Narthex metadata**: the [samples](../../docs/formats/mito-samples.md) and
  [series](../../docs/formats/mito-series.md) descriptors live in part tails.
  The region manifest owns the file inventory and time bounds. Verify
  reader, writer, and byte-copy behavior when changing descriptors.
  [Narthex samples](../../docs/formats/mito-samples.md) use series blocks or
  Arrow IPC with a shared part tail. The region manifest records each part and
  tail size for reads, cache, copy, and cleanup.
  Metadata COUNT (`read/scan_region/aggr.rs`) uses the footer for both file-local
  uniqueness and all-Put evidence. Only writers that fold versions may add
  `greptimedb.deduped`. LastNonNull can retain delete barriers, so it requires
  all-Put output before adding the marker. In non-append regions, a multi-row
  SST also needs `FileMeta::dedup_marker_trusted`. Old manifests default this
  field to false. External imports cannot establish trust, and internal file
  transfers preserve it.
- **Sketch reads** (`engine/sketch.rs`): each query pins one `RegionIndexSnapshot`.
  All columns and operations share the same file selection.
- **Index extensions**: shared contracts and provider validation live in `sst/index/registry.rs`;
  typed sketch options are enterprise-gated. Lifecycle and failure tests live in
  `engine/index_build_test.rs` and `compaction/`. A background rebuild must not replace a file
  that carries extension indexes (`worker/handle_rebuild_index.rs::needs_background_indexes`).
- **Narthex series maintenance** (`series_index/task.rs`) merges and expires
  series files independently of sample SSTs. The last numbered series part holds
  the inline catalog. Reader handles pin retired files.
- **Series discovery** (`read/series_scan/prepared/narthex.rs`) checks time bounds,
  schema and required artifacts before skipping sample keys. Samples and live memtables
  determine visibility. The series and sample wire formats are documented in
  `docs/formats/mito-series.md` and `docs/formats/mito-samples.md`.
  Partition rules on non-tag columns apply to sample rows. Tag-only rules apply during series discovery.
- **Request types** (`request.rs`): usually tied to proto definitions consumed by `datanode`.
- **WAL/memtable encoding** (`wal/`, `memtable/`): breaks replay if changed incompatibly.

The grouped Narthex samples layout, including key frames, dense Float64 codecs,
and Arrow IPC pages, is specified in [mito-samples.md](../../docs/formats/mito-samples.md).

## Testing

```bash
cargo nextest run -p mito2
```

Tests live next to the code as `*_test.rs` (e.g. `src/mito2/src/engine/flush_test.rs`).
`TestEnv` in `test_util.rs` spins up an engine over an in-process object store.

## Gotchas

- Parquet versus Narthex storage is fixed at region creation. ALTER cannot cross
  that boundary; COPY, remap, and imported edits must reject mismatches before
  publication. Readers and compaction select storage from region options, not
  by inspecting individual files. Parquet flat/primary-key layouts may coexist.

- Narthex L0 flush publishes samples and their series indexes in one edit. Each writer must register its parts with the flush guard before waiting for its peer. Direct writes guard both directories until the caller receives the pair. Sample compaction and series merging rewrite separate files. Keep the samples and series format specs focused on persisted layout, field semantics, and compatibility. Narthex index selection and scheduling policy lives in `series_index/task.rs`.

- A Narthex flush may omit an index row when a published index already covers it
  (`series_index/cache.rs`). Readers discover persisted series only through the
  index, so this is safe only while three rules hold: entries are installed after
  the edit that publishes the row is applied (`commit_written`), every path that
  deletes or replaces an index invalidates the owning window (`invalidate_owner`,
  `invalidate_buckets`, and `register_region` / `handle_region_sync` for a replaced
  region instance), and a part's retry record (`UncommittedSsts::track_series_index_record`)
  never outlives the file it names. Cache entries are scoped by the routing version,
  so a partition change retires them without an explicit invalidation.

- Flat batches end with the time index, `__primary_key`, `__sequence`, and
  `__op_type`, and readers find them by position (`sst/parquet/flat_format.rs`).
  An unordered scan's SST batches leave them out when the scan is not
  `scan_batch`, has no series row selector or `sequence_range`, and doesn't read
  the time index (`ScanRegion::unordered_scan`), and the file is flat with dense
  primary keys and needs no `FlatCompatBatch`
  (`ParquetReaderBuilder::build_reader_input_inner`).
  `FlatReadFormat::has_fixed_columns` tells which; memtable batches always keep
  them. A reader added on that path must check it before reading a fixed column.
- Parquet row groups have uniform row counts except for the final group
  (`sst/parquet/row_selection.rs`). Memory-pressure flushing must not create
  arbitrary partial groups: readers and index row IDs rely on this layout.
- Encoded Narthex bulk parts already contain the final samples manifest and part
  objects. Their file ID is embedded in the manifest. A direct flush retry reuses that ID,
  so cleanup for a rejected upload must finish before the retry.
- Narthex producers choose `use_file_sequence` once per file, not from row values.
  Local reads use the admission sequence only if every part opts in and row
  sequences aren't preserved. A copied file is read at `copied_row_sequence` when it is set.
- Append-mode Narthex raw-series reads apply LastRow dedup after merging;
  non-append reads use the configured merge mode, and batch reads retain append
  semantics. Physical COPY clears the untrusted source `sequence` like Parquet, but keeps the
  source's row order in `copied_row_sequence` and raises the target's committed sequence.
  Repartition still assigns admission sequences.
  The region worker owns COPY locks; task guards hold them through publication and
  installation so retries cannot race failure cleanup, including across region reopen.
  The last active or queued task removes its lock entry, including on cancellation.
- Regions that share a `WalEntryDistributor` get no WAL entry until each has called `read` or
  dropped its `WalEntryReceiver`, so nothing before that call may wait for another of them.
- Sequence numbers are strictly increasing per region; dedup and snapshot reads
  depend on this. Do not change assignment lightly.
- Files imported by a repartition take a sequence reserved below the newer rows of the target,
  so those rows win dedup. A new region reserves it at creation, a reused region each time it
  enters staging, so rows it took in a staging that a restart ended are below it. Files the
  region already has keep their sequence. A region with `preserve_row_sequence` gives imported
  files its next sequence instead: an exact sequence scan that continues from a checkpoint
  taken before the import must still read them. The target of a private split has no rows of
  its own yet and continues the sequences of the source instead (`split_import_edit`).
- Manifest version is monotonic — never reset or skip it. Staging takes no version:
  its actions stay in memory (`manifest/manager.rs`) and are committed once, as the
  next version, when staging ends (`MitoRegion::end_staging_locked`). The target of a private
  split stages nothing: it commits its base and its delta as one version each.
- In regions whose writes require a lease and whose WAL is the object store WAL,
  each manifest version has one fixed object name, created conditionally. A late
  create can succeed again once checkpoint cleanup frees the name, so a commit
  checks its result (`ensure_version_not_checkpointed` in `manifest/storage.rs`).
  A conditional open lists checkpoints, fetches deltas, then lists checkpoints again. It
  fails retryably if a checkpoint now covers the replay start. A gap triggers the same check
  before fetching deltas, allowing recovery of legacy histories with gaps when no checkpoint
  covers the replay start. Cleanup may only delete deltas below a checkpoint.
- In those regions a commit after the region's Leader deadline sends nothing, and a version
  conflict fences the region (`RegionContext::fence_for_reload`): no lease or catchup promotes
  it until the worker swaps in an instance reloaded from the new manifest
  (`worker/handle_reload.rs`). A tail replay round that fails while the storage holds a newer
  manifest fences a writable leader the same way. Never await a worker sender while holding a
  manifest guard. The catchup commit (`RegionContext::commit_catchup_locked`, which
  `commit_catchup` wraps) is the exception: it commits as a Follower without the deadline
  check, and a conflict fails the catchup retryably without fencing the region; a retry reopens
  it from the newer manifest.
- Pending tails (`RegionManifest::pending_tails`) are WAL ranges a region still has
  to recover; the flushed entry id never prunes them. Opening a region replays its
  WAL after `RegionManifest::wal_replay_start`, and so does a catchup's replay. The WAL
  releases stay below this node's tails (`WalRelease::keeping_tails`), and so does the bound
  `wal_release_bound` returns; drop and offline cleanup release without that cap. Handoff
  floors are dropped once the flushed entry id reaches them, in
  `RegionManifestBuilder::try_build`. While a
  region has pending tails, scans and memtable/SST stats fail with
  `RegionPendingTails`, and so do truncate, entering staging, a repartition flush,
  a close with `flush_on_close`, and every ALTER other than adding nullable columns
  without a default or changing options; compaction pauses. These checks run
  before any region state changes. Full-listing GC skips a region that has pending
  tails or whose manifest `has_update()` reports newer, or fails to check.
- A catchup with `set_writable` and the source's last entry, of a region whose manifest is
  published conditionally and that does not await the Leader lease of a promotion by a catchup
  with the same candidate lease id (`AwaitedPromotion` from `begin_catchup`), hands the region over
  without replaying (a metadata-path region excepted, below): see `hand_over` and
  `HANDOVER_SEQUENCE_GAP` in `region/catchup.rs`. It
  refuses an awaiting region that is still a leader after `begin_catchup`, or an instance whose
  tail replay has not reported its end. A Follower with rows that passes the checks in
  `handle_catchup_request` is reopened without them only when the latest manifest's
  `wal_replay_start` for this node reaches its last entry id, so a restart of this node would skip
  them too, and, for a takeover, is the version it began from (`reopen_region`); otherwise the
  handover is refused. The worker applies the committed edit (`handle_handed_over`). A manifest
  sync and a
  follower's skip-WAL change are refused while the instance is in a catchup, or is fenced while
  the worker holds a catchup or reload registration for the region (`is_catching_up_or_reloading`);
  a follower opened after a close is not refused for its predecessor's catchup.
  A takeover (no reported entry) is prepared by `prepare_takeovers` in `engine.rs` (manifest
  version, one heartbeat request, one WAL listing per source, even after ALTER enables skip_wal)
  and waits for its candidate lease (`GrantedLeases::wait_for_candidate_lease`) before it
  commits after that version. A region at a `PathType::Metadata` path (a metric engine's metadata
  region) records no tail: its handover or takeover replays the source's range into SSTs first
  and commits them with its floor (`MitoRegion::replays_source_before_writable`,
  `TailReplayTask::replay_for_catchup`); stopping the region cancels the replay.
- A downgrade's flush (`RegionFlushReason::Downgrading`) of a region whose manifest is published
  conditionally writes nothing unless the memtable may hold rows written without the WAL
  (`MitoRegion::downgrade_needs_flush`); the next leader recovers the logged rows from a tail of
  this node: a handover up to the reported last entry, which is durable; a takeover up to the bound
  its listing of this node's WAL returns, which misses entries an `enqueued` WAL has not yet
  uploaded. A change to Follower reports the last entry id only once the provider's durability
  barrier passes it (`set_role_state_gracefully` in `worker.rs`); for the object store WAL, once
  the entries through it are uploaded. A change to Follower or DowngradingLeader whose reply
  nobody awaits is dropped when the worker picks it up or, unless a pending reload refuses it
  first, under the manifest lock.
- A leader that is writable, altering or editing replays its pending tails in one
  background task (`tail_replay.rs`), started by the worker when a lease, catchup or
  role change makes the region writable, or when it registers a region created or opened
  as a writable leader. Each tail goes into its own SSTs, since an
  SST can give all its rows its largest sequence. The task commits outside the edit queue
  (`ManifestWriter::replay_tails`) and always reports its end, which
  lets the worker start the next replay or reload a fenced region. The edit that records
  tails must raise the committed sequence to theirs, or writes accepted during the replay
  lose to replayed rows. This node's later entry ids must be above every tail's `upto`, and
  its unflushed entries at or below one must be in its own tails, or the tail commit's
  flushed entry id skips them. A node bounds its replays' concurrency and SST writes apart
  from flushes, and their chunk memory within the global write buffer (`TailReplayLimits`).
  Replayed SSTs build indexes as flushed ones (`IndexBuildType::Flush`), under
  `create_on_flush`. `RegionRequest::DiscardPendingTails` discards one node's tails
  without replaying them; it commits through `ManifestWriter::discard_tails`
  (`worker/handle_tail_replay.rs`) and raises the flushed entry id to the largest
  discarded `upto`, so the same entry id rule applies.
- Lock ordering: take the manifest lock before updating `version_control`; the
  reverse deadlocks against concurrent flush/compaction.
- All region I/O runs on tokio workers; never `block_on` inside a worker.
- Loaded regions have resident compaction state, including `Idle` and handed-off
  DDLs. Publish create/open/catchup results through the worker's `register_region`;
  only close/drop unregisters them. See `compaction/scheduler/state.rs`.
- Compaction progress (`compaction/progress.rs`, `region.rs`) measures the
  visible sample SST bytes: the reported share is
  `l1_bytes / (l0_bytes + l1_bytes)`, and 1 for a region without a visible
  sample byte. `LevelMeta` keeps its byte total in step with its file map, so the
  heartbeat path and the gauges read two counters and never scan or sum files;
  file counts are published beside the bytes because a merge reshards the same
  data into a different number of files. Per-window detail exists only for the
  inspection table; it groups files by their maximum timestamp, sums both levels'
  bytes and counts, and resolves the window width from the installed width, then
  the effective options, then the inferred level-0 span. Metadata regions
  (`PathType::Metadata`) stay out of the statistic, the gauges and the inspection
  scan. The progress gauge and the per-level file/byte gauges are written when
  the region enters the live map and after an install that changes sample files,
  a truncate, or a follower overwrite; close, drop and stop remove them.
  Publication state lives on the region instance, so a replaced instance can
  neither publish a stale value nor remove its successor's series. Any new path
  that mutates `LevelMeta.files` must keep its byte total correct. Do not add
  periodic sweeps or background recomputation for these metrics.
- Explicit truncate (`worker/handle_truncate.rs`): `All` removes all data;
  `ByTimeRanges` removes fully contained files. Stale compaction results must
  not reinstate truncated inputs.
- Compaction fails closed on an unreadable input. Reading a missing SST as an
  empty range and then removing it would lose its rows, so `compaction/reader.rs`
  propagates every input read error, and a unit publishes only after all of its
  outputs merged. A whole-plan `merge_ssts` returns an error instead of the
  outputs that did succeed, since slices may share an input SST. Compaction
  honors `GREPTIME_QUERY_IGNORE_FILE_NOT_FOUND` (`read/scan_region.rs`), the
  emergency switch the query path introduced: enabling it skips a missing input
  and accepts that the published edit drops that input's rows.
- Manifest and runtime file views share immutable `FileMetaRef` values. The engine-local
  metadata interner compares complete metadata before sharing; file identity alone is insufficient.
  Partition expressions are shared by table and complete expression content, so historical
  SST partition rules remain distinct after repartition.
  Interned references reclaim entries on final release, including delayed readers,
  without a maintenance task or new writes. Hash table capacity remains allocated
  until the interner is dropped.
  Manifest consumers receive the interner directly. Scrape-time entry counts use weak
  references and do not add maintenance tasks or retain engine storage.
  Index replacement preserves old readers and updates the lifetime guard to the newest metadata.
- Local compaction units use the snapshot-free `CompactionContext`. Retaining a
  full `CompactionRegion` in a unit pins other units' inputs and delays SST purge.
- Candidate waiting history is owned by the region scheduler (`scheduler/history.rs`).
  Background planning works on a private snapshot; only a fenced result may replace
  resident history, and an accepted plan consumes the fairness turn for each selected
  key. Execution success or failure must not rewrite waiting ages. TWCS discovery
  must not mutate scheduler state.
- Compaction admission is engine-wide (`compaction/scheduler/coordinator.rs`),
  for local work; pick/DDL state remains worker-owned. Regular remote TWCS submits
  one job per independent unit (`scheduler/remote.rs`), with the Datanode guarding
  and publishing its manifest edit. Repick only after every unit's `Released`,
  including per-unit local fallback. FIFO submission is not admission, and pipeline
  children share the parent unit's slot. Keep service accounting across batches until region unload.
- In flat batches, equal `__primary_key` dictionary keys imply the same series, but
  not the reverse: `wrap_pk_binary_to_dict` gives every row its own key. Compare key
  bytes when grouping rows by series.
- Staging regions, ending staging included, never flush: a flush would stage its SST and
  release the rows' WAL, losing them if staging does not end successfully. Every flush
  trigger in `worker/handle_flush.rs` must skip them. Use `RegionState::admission` for
  operation compatibility and `validate_publication` under the manifest lock.
  Background flushes may overlap ordinary edits. Keep lease checks and the staging
  WAL fence. `handle_close` leaves staging first.
  Tail replays never run for them: entering staging fails while tails are pending.
- Direct SST imports without a staging binding and direct SST ingestion are rejected in staging.
  Direct ingestion counts newly visible Parquet bytes once per open region instance.
  `worker/pending.rs` owns admission and dispatch for conflicting DDLs and edits.
  Keep FIFO across task waits. Drop takes the next turn and Alter precedes the
  trailing edit backlog. Batch only adjacent compatible edits.
  A close without a required flush can bypass ordinary waiters.
  EnterStaging seals admission to unbound edits while accepted edits drain.
- On a node whose writes need a lease, a region that a catchup made writable waits for a
  Leader or StagingLeader lease sent after the catchup (`awaits_leader_lease`). Until then
  `RegionContext::update_locked` refuses its commits unless they are staged or the region is
  downgrading (a close that must flush downgrades first); only a replay of tails
  (`TailsEditor::Replay`) skips the check, a discard does not, and ending staging checks it
  before `commit_staged_locked`. `RegionContext::commit_catchup` commits an empty edit (a
  handover's edit through `commit_catchup_locked`) as a Follower; fire its hook only after
  every manifest guard is dropped, including the old instance's read guard held by
  `handle_caught_up_again`. Both observe the catchup's reply receiver once, under the
  manifest write lock (`commit_catchup` also without conditional publication), and fail
  if it is already closed; a receiver dropped after that observation does not stop the
  commit or the promotion. A catchup that makes a region writable calls one of them
  before it commits or promotes; its promotion, including `handle_handed_over`, does not
  observe the receiver again. No flush or compaction trigger starts work for a waiting
  region except a downgrade's flush. The lease that ends the wait wakes the worker
  (`handle_leader_lease_wait_ended`) to schedule the flushes the wait deferred and, only if the
  region is then a writable leader, start a compaction. The missing indexes, the refused index
  build retries and the backfilled metadata wait in `deferred_lease_work`, which the worker
  sweeps after each batch (`sweep_deferred_lease_work`). A catchup of a waiting region with the
  candidate lease id of the catchup that promoted it catches it up again into an unregistered
  replacement while the region stays registered, demoted unless it is in a transient leader state.
  The replacement replaces it only if the replay succeeds, the region took no write and made no
  commit meanwhile and, for a catchup that makes it writable, the replacement's catchup commit
  succeeds; otherwise the region keeps its memtable for the next Leader lease (`catch_up_again`,
  `handle_caught_up_again`); the datanode upgrade handler sends that catchup unless
  `RegionEngine::is_confirmed_leader` is true, so an engine wrapping mito must implement that
  method from mito's answers (the metric engine requires both regions of the pair).
  A non-promoting catchup of a waiting region takes `catch_up_again` regardless of candidate id.
  After any takeover check, a catchup with `set_writable` and a different or missing id
  returns `RegionBusy` if the region is still a leader (e.g. Editing or Downgrading).
  On a Follower it asks the tail replay to end and proceeds as for a region with no pending
  promotion. A Follower lease carrying a `candidate_lease_id` leaves a waiting region alone
  (`RegionStateControl::demote_candidate`); other Follower leases demote it.
- The latest lease each region received (`GrantedLeases` in `lease.rs`) lives outside the
  region instance, so a reopen during catchup keeps it. Every path that removes a region from
  a worker's region map must also remove its record and its deferred lease work:
  `RegionWorkerLoop::remove_region` (`worker/handle_close.rs`, also used after a close-time
  flush), `drop_region` (`worker/handle_drop.rs`) and `RegionWorkerLoop::clean` (`worker.rs`).

## Maintenance contract

Update this file when you add/rename a top-level module, change the write/read
path entry points, or alter a persisted format (manifest, SST, WAL).

A new `FileMeta` field (`sst/file.rs`) must stay optional and fail closed when
absent, and needs manifest fixture coverage.
`inherits_source_sequence` changes the sequence domain, not the SST owner.
A region that holds SSTs of another region must not delete them itself: check
`gc_deletes_files` (`sst/file_purger.rs`), which also selects the file purger.
Keep Parquet reads, exact sequence filtering and scan cache keys in sync.
See `test_private_split_sequence_domain_compatibility` for the legacy default.

Independent Narthex sample and index writers are exported from `access_layer`.
`MitoEngine::ingest_narthex_group` uses the same ingest path as paired writes.
