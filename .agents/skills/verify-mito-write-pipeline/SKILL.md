---
name: verify-mito-write-pipeline
description: Model-check the Mito region worker's write path in TLA+, covering WAL append, memtable apply, the drain before region state changes, and memtable freeze. Use when changing the drain, apply, or freeze paths in src/mito2/src/worker.rs, src/mito2/src/worker/handle_write.rs, or src/mito2/src/region_write_ctx.rs, or when a change lets the worker take requests while a WAL append is in flight.
---

# Verify the Mito write pipeline

Region migration relies on one promise of the region worker: after the worker takes a region
out of the writable role, it applies no more writes, and the `last_entry_id` it reports covers
every acknowledged write. Today's loop keeps it by awaiting each WAL append inside its round. A
worker that submits an append and returns to its loop needs the downgrade to drain the in-flight
writes first. Separately, the code's rule is that every worker-run state change drains; the model
checks that rule as its own transition contract. Tests reach only the interleavings someone wrote;
`WritePipeline.tla` lets TLC try every interleaving within small bounds.

## Run

```sh
bash .agents/skills/verify-mito-write-pipeline/run.sh            # every config
bash .agents/skills/verify-mito-write-pipeline/run.sh path/X.cfg # one config
```

Needs Java 11 or later and `curl`. The script downloads `tla2tools.jar` v1.7.4 into
`${XDG_CACHE_HOME:-~/.cache}/greptimedb/tla/`, checks its sha256, runs TLC on each `*.cfg`, and
compares the result with the cfg's `\* expect:` line (`pass`, or the property that must fail). A
TLC error, or a missing or unmatched expectation, fails the run, which ends with one `PASS` or
`FAIL` line; with the jar cached, all configs take about 30 seconds. TLC runs with one worker, so
an invariant counterexample is a shortest one; a liveness counterexample need not be. Each run
keeps TLC's output, traces included, under `runs/` in that cache and prints the directory.

## Properties

| Property | Holds when | Harm if broken |
| --- | --- | --- |
| `NoApplyAfterWorkerLeave` | No write is applied after the worker fenced writes: a graceful change to DowngradingLeader or Follower, a close, or a drop. | A write applied after the fence makes migration miss it only when the report or the recovery boundary misses it too (`ReportCoversAcked`, `AckedRecoverable`). |
| `ReportCoversAcked` | The downgrade's reported `last_entry_id` is at least every acknowledged entry id. | `remote_wal_catchup` only requires replay to reach at least `max(expected_last_entry_id, acknowledged_entry_id)` (`region/catchup.rs`) and may still recover a later entry from the durable WAL. A handover that uses the source's report (`UptoKind::Reported` in `hand_over`, `region/catchup.rs`; `worker/handle_catchup.rs`) bounds the source tail by it, so a later acknowledged write that no published SST covers is omitted and lost. A prepared takeover uses a separately listed bound (`UptoKind::Listed`). |
| `ApplyOrderIsWalOrder` | Memtable apply order equals WAL order. | The published `last_entry_id` moves backward. |
| `AckedIsDurableAndApplied` | An acknowledged write was durably appended and applied to a memtable before it was acknowledged. | A crash loses an acknowledged write, or a client cannot read its own write. |
| `AckedVisible` | While the region is served (not closed or dropped), an acknowledged write is in an SST, the mutable memtable, or the frozen memtable under flush. | Acknowledged rows vanish from reads after a flush until restart. |
| `AckedRecoverable` | An acknowledged write is in an SST, or durable in the WAL above `obsoleteUpTo`, unless the region was dropped; it survives a close. | A crash after a flush loses acknowledged writes. |
| `StateChangesDrained` | No worker-run state change (`Downgrade`, `Close`, `Drop`, `FlushDone`, `OtherChange`) runs while a write is in flight. | The drain contract is broken. It is checked on its own: some handlers, such as the flush result, break no data property without their drain. |
| `EveryWriteAnswered` (liveness) | Every write submitted to the WAL (`Submit`) is eventually answered, with success or failure. | A write hangs forever, and a drain never ends. |
| `HandlersWaitForFlush` | No drop, truncate or alter is enabled while a flush is active, and no alter while the mutable memtable holds rows. | The model takes a handler the code would queue behind the flush (`try_cancel_and_add_ddl`) or flush and queue first (`execute_alter_request`). |
| `SerialOneInFlight` | With `Serial`, at most one append is in flight. | `Trunk` no longer stands for the serial loop, which awaits each append inside its round. |
| `NoApplyAfterAnyLeave` (contrast) | As `NoApplyAfterWorkerLeave`, but also after a role change made outside the worker. | Not a promise. It fails today too, which pins down that outside role changes keep today's guarantee and no more. |

## What the model assumes

- **Append completion means durable**, as for the object store WAL with `ack_mode = "durable"`
  (the default), Kafka, and Raft Engine with `sync_write = true` (default `false`). Other modes
  acknowledge before persistence and are out of scope. Under this contract the
  `DurabilityBarrier::wait` calls (`wal.rs`) never wait, so the model has no step for them.
- **WAL admission order.** A `Submit`'s id is its rank in submit order, and
  `ApplyOrderIsWalOrder` compares applies with these ranks, so the WAL must admit entries in
  submit order. The serial loop guarantees it; a pipelined candidate must guarantee it itself, or
  it is outside what the check proves (`KafkaLogStore::append_batch` obtains its producer
  asynchronously). `write_wal` replaces the id `RegionWriteCtx::new` proposed with the returned
  one; Raft Engine writes the proposed id and needs it contiguous (`entries_to_batch`), so a
  candidate must reserve ids and fail or re-number later appends when one fails. For Raft Engine
  a later rank succeeding after an earlier failure stands for that re-numbered append.
- **Completion order.** `StoreOk` completes the oldest pending append; `StoreFail` fails one or
  more of the oldest and may leave later ones pending (the object store WAL's `roll_back`). A
  simplification, not a requirement: `ReadyLen` already holds an early completion behind a
  pending one. `StoreFail` means the append failed with nothing persisted. An ambiguous outcome is
  outside the model: an error returned after the entry persisted, and the later replay of an
  entry whose caller got an error (`KafkaLogStore::append_batch` submits to the producers before
  it awaits the results).
- **One writable epoch.** The fence and `ExternalDemote` are one-way; `Close` and `Drop` are
  terminal. A re-promotion starts an epoch the model does not follow.
- **One ticket, one unit of data**: one entry id, one memtable, one SST, an install that succeeds
  once the append did. The row properties check retention across a flush, not per-row loss,
  deletes or overwrites (`RegionWriteCtx::push_mutation`).
- **`obsoleteUpTo`** is the point after which the WAL no longer guarantees the region's entries at
  or below it. `FlushDone` passes it to `wal.obsolete`. Raft Engine compacts through it; the
  object store WAL hides the entries until a later indexed object stamps the reclaim boundary
  (`object_store_wal/store.rs`); `KafkaLogStore::obsolete` ignores it. So `ObsoleteAtFinish` is
  data loss on Raft Engine and the object store WAL only. Kafka prunes below
  `prunable_entry_id = max(flushed_entry_id, topic_latest_entry_id)`, the min over a topic's
  regions (`common/meta/src/region_registry.rs`, `meta-srv/src/procedure/wal_prune/`); a reported
  watermark above an acknowledged entry in no SST is a separate Kafka defect class the model does
  not have. `update_topic_latest_entry_id` (`worker/handle_flush.rs`) raises it while the
  memtables are empty; a pipelined candidate must keep it from covering an in-flight append.
- **Recovery** is the WAL above `obsoleteUpTo`: the published `flushed_entry_id` is assumed to be
  the freeze snapshot and the replay start, with no pending tails, handoff floor
  (`RegionManifest::wal_replay_start`) or higher replay checkpoint (`RegionOpener::maybe_open`).
  Between `FlushPublish` and `FlushDone` recoverability is checked against the WAL position.
- **Fairness.** `Spec` assumes the WAL eventually completes a pending append and the worker,
  scheduled whenever an apply is enabled, eventually applies it. There is no wake state: the
  serial loop awaits `write_wal` inline, and a pipelined worker that misses a completion
  notification is not modelled. `SpecNoWake` drops the apply fairness.

## Actions and code

Worker actions run one at a time, as steps of `RegionWorkerLoop::run` (`worker.rs`);
environment actions run between any two. Each action's guard in `WritePipeline.tla` is its
precondition, and its comment gives the code's reason. "The drain" is `Drained`, a precondition
of each represented worker-run state change (`Downgrade`, `Close`, `Drop`, `FlushDone`,
`OtherChange`): no write is in flight. At the sync commit the serial loop gives it for free
(`WorkerFree` with `Serial`). A pipelined worker must establish it before each of these handlers;
the top of `handle_requests` is one candidate implementation site. `SkipDrainOf` removes it from
one handler while the others still drain. A freeze never drains by itself.

| Action | Kind | Code | Atomicity |
| --- | --- | --- | --- |
| `Submit` | worker | `handle_write_requests` → `process_write_requests`, `write_wal` (`worker/handle_write.rs`) | With `Serial` the worker dispatches no other request until it finishes this write (`ApplyReady`); WAL completion and an outside role change still interleave, as `TrunkExternal` shows. |
| `StoreOk`, `StoreFail` | env | the `LogStore::append_batch` future resolves | |
| `ApplyReady` retiring a failed ticket | worker | `write_wal`'s error branch (`set_error`); `handle_write_requests` returns and dropped `WriteNotify`s answer | One worker round in the code, split into `StoreFail` and this step. |
| `ApplyReady`, `ApplyAny` | worker | `fail_writes_after_lease_expiry`, `RegionWriteCtx::write_memtables` → `publish_sequence_and_entry_id` (`region_write_ctx.rs`), then dropped `WriteNotify`s answer | `ApplyAny` (`PrefixApply = FALSE`) picks any completed ticket. |
| `AckEarly` | worker | broken variant: a `WriteNotify` answers before the install | |
| `Downgrade` | worker | `set_role_state_gracefully` (`worker.rs`) with `is_downgrade` → `ManifestContext::begin_downgrade` | Fences writes (`workerFenced`). |
| `ReportLastEntryId` | env | its spawned task: `MitoRegion::set_role_state_gracefully` (`region.rs`), then `version_control.current().last_entry_id` | One step here; the code releases the manifest lock between the role change and the read. |
| `Close` | worker | `handle_close_request` (`worker/handle_close.rs`) | |
| `Drop` | worker | `handle_drop_request` → `drop_region` (`worker/handle_drop.rs`) | Terminal role `Dropped`. |
| `OtherChange` | worker | `Alter` → `execute_alter_request` (`worker/handle_alter.rs`), `Truncate` → `handle_truncate_request` (`worker/handle_truncate.rs`), `EditRequest` → `handle_incoming_region_edit` (`worker/handle_manifest.rs`); no data effect | Each stands for the whole change; writes arriving meanwhile stall or fail before the WAL and are taken after it. |
| `ExternalDemote` | env | `MitoEngine::set_region_role`, `set_region_role_with_lease` (`engine.rs`) | Not drained and not a worker fence. |
| `Freeze` | worker | `FlushScheduler::schedule_flush_task` (`flush.rs`): `freeze_mutable`, `into_flush_job` snapshots `last_entry_id` | Every trigger first schedules through `schedule_flush`. A downgrading leader freezes through a Flush DDL, after the request drain, or when a background selection's `is_writable` check is overtaken by an outside demotion before `freeze_mutable`, inside one synchronous call (`flush_periodically` and the other selectors in `worker/handle_flush.rs`; `MitoEngine::set_region_role`), since neither scheduling function rechecks the role. The model admits an undrained freeze in any downgrading state, also after a later worker step: a sound over-approximation, kept on purpose because the narrow race is reachable and excluding every undrained downgrading freeze would hide it. A pending task that `on_flush_success` resumes calls `schedule_flush_task` directly and rechecks only for empty memtables, not `schedule_flush`'s other checks or the trigger's role check. |
| `FlushWrite` | env | `flush_memtables` → `write_ssts` (`flush.rs`) | The SST holds what the frozen memtable held at this step. |
| `FlushPublish` | env | rest of `flush_memtables`: `update_manifest` (`region.rs`), whose state check accepts a writable or downgrading leader | Linearization point of the flush; a later outside demotion counts as after it. |
| `FlushDone` | worker | `handle_flush_finished` (`worker/handle_flush.rs`): `apply_published_edit`, `wal.obsolete` up to `cap_wal_release` (`manifest/action.rs`) | Delivered after an outside demotion; returns early once the region is gone. |

Not modelled: more than one region per append, data effects of `OtherChange`, leases, skip-WAL
writes, sequences, flush failure, staging, compaction, pending tails, and:

- Every other arm of `handle_requests`, `execute_ddl_request` and `handle_background_notify`
  (`worker.rs`), including `Catchup`, `EnterStaging`, `EnterStagingResult`,
  `ApplyStagingManifest`, `EditResult`, `RegionReloaded` (relies on inline writes, so a pipelined
  candidate must recheck `handle_reload.rs`), `SyncRegion`, and the results `Truncate`,
  `DiscardUnflushed`, `RegionChange`, `CompactionFinished`, `CopyRegionFromFinished`,
  `IndexBuildFinished`, `CaughtUpAgain` and `HandedOver`, which change region state.
- Requests queued or deferred behind a flush, a pending DDL or compaction: drops, truncates,
  alters, closes (`try_cancel_and_add_ddl`, `should_defer_region_ddl`), the writes queued behind
  them (`has_pending_ddls`), and a follow-up flush after a demotion (`on_flush_success`).
- An alter's follower skip-WAL path and options fast path (`execute_alter_request`).
- Write admission before the WAL and `stalled_requests` (`handle_write_requests`,
  `process_write_requests`).
- A second report in one epoch (`datanode/src/heartbeat/handler/downgrade_region.rs`).
- Downgrading to Follower outside the worker; a DowngradingLeader request on a Follower; the
  Leader and StagingLeader targets; abandoned, reload-refused or failed role changes
  (`MitoRegion::set_role_state_gracefully`).
- Closes that are refused, deferred, or finished by a flush (`handle_close_request`,
  `handle_flush_finished`); failed drops (`drop_region`).

Bounds: entry ids 1..5, at most 4 in-flight writes, at most 2 freezes. A pass covers these bounds
and this model, not the whole engine.

## Configs

Each cfg's first line holds its expectation and its constants line says what it flips;
`WritePipeline.tla` documents each constant. `Trunk` stands for today's serial loop and
`Pipeline` for the pipelined candidate. `ExternalDemote` is in every spec; the `External`
configs keep their baseline's constants and check only `NoApplyAfterAnyLeave` over the same
transitions. Every other config is a broken variant built on `Pipeline` constants; while the code
is at the sync commit, rebuild a variant on `Trunk` constants to check today's code. `AlterGuard`
overrides the definition `AlterNeedsEmptyMemtables` with `FALSE` and must fail
`HandlersWaitForFlush`, which `Trunk` and `Pipeline` check; `Trunk` also checks
`SerialOneInFlight`.

## Sync commit

The model was last confirmed against `4fc21410cfd` (`upstream/main`), the serial loop
(`Trunk.cfg`). It covers every function cited above, the `LogStore` contract and its
implementations, and the WAL defaults that decide the scope (`ack_mode`, `sync_write`):

```bash
git -C src diff 4fc21410cfd -- mito2/src/{worker.rs,worker/,region_write_ctx.rs,region.rs} \
    mito2/src/{region/version.rs,region/opener.rs,flush.rs,engine.rs,manifest/action.rs,wal.rs} \
    log-store/src/ common/wal/src/config/ datanode/src/heartbeat/handler/downgrade_region.rs \
    store-api/src/{region_engine.rs,logstore.rs} common/meta/src/region_registry.rs \
    meta-srv/src/procedure/wal_prune.rs meta-srv/src/procedure/wal_prune/ \
    mito2/src/{region/catchup.rs,memtable/version.rs,compaction/scheduler.rs}
```

If the diff touches a cited function, guard or default, recheck it, and move the sync commit
forward only when everything still matches. When the worker stops awaiting appends inline, map
`Submit`, `ApplyReady` and the drain to the new functions and make `Pipeline.cfg` stand for the
code.

## Checking a change

1. Find each code change in the action table and the guards. If it matches a broken variant,
   read that config's counterexample as below. To check other properties, copy the config into
   a new folder with one property per copy and its own `\* expect:` line, and pass the copies to
   `run.sh`.
2. Run `run.sh`. Every existing config must still match its expectation.
3. A new behaviour the model cannot express needs a new action or constant first, with a config
   where it is on and one broken variant that must fail.

## Real defect or modelling error

Read the counterexample in the config's `.out` file. Each `State n: <Action ...>` line names
the step; `fifo`, `role`, `lastEntryId`, `reported`, `acked` and `applyMem` carry most of the
story. Then:

1. `NoApplyAfterAnyLeave` failing is expected and not a defect. Every other property is a
   guarantee. A production change that matches a broken variant, such as `ObsoleteAtFinish`, is
   evidence of a real defect, not yet a verdict.
2. Tell the counterexample as numbered steps in code names, one per action. Check that the
   violating observations and every step between them are reachable in the code, in that order,
   for the affected WAL provider and worker mode. Consecutive model steps may map to one code
   operation, as `StoreFail` and retiring the failed ticket do. If the code cannot take the steps
   the trace takes, the model is wrong: fix the model and its table row, not the property. A
   counterexample with an undrained freeze of a downgrading leader after a worker step that
   followed the demotion is not reachable as such; map it to the `Freeze` race only if no worker
   step lies between the outside demotion and the freeze.
3. If every step matches, the defect is real. Replay it as a test, one call per action, with
   `WorkerListener` hooks (`worker.rs`) such as `on_write_wal_end` holding a step. If the test
   does not fail, treat the model as wrong until you can show otherwise. Without a test, say that
   the verdict rests on the model plus a step-by-step code check.
4. Never weaken a property or remove a config to make the run pass.
