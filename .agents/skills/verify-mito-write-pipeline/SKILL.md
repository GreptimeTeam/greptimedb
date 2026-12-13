---
name: verify-mito-write-pipeline
description: Model-check the Mito region worker's write path in TLA+, covering WAL append, memtable apply, the drain before region state changes, and memtable freeze. Use when changing the drain, apply, or freeze paths in src/mito2/src/worker.rs, src/mito2/src/worker/handle_write.rs, or src/mito2/src/region_write_ctx.rs, or when a change lets the worker take requests while a WAL append is in flight.
---

# Verify the Mito write pipeline

Region migration relies on one promise of the region worker: after the worker takes a region
out of the writable role, it applies no more writes, and the `last_entry_id` it reports covers
every acknowledged write. Today's loop keeps the promise by awaiting each WAL append inside its
round. A worker that submits an append and goes back to its loop keeps it only if a downgrade
or close first drains the in-flight writes; the code's rule, checked here too, is that every
worker-run state change drains. Tests reach only the interleavings someone
wrote. `WritePipeline.tla` lets TLC try every interleaving within small bounds.

## Run

```sh
bash .agents/skills/verify-mito-write-pipeline/run.sh            # every config
bash .agents/skills/verify-mito-write-pipeline/run.sh path/X.cfg # one config
```

Needs Java 11 or later and `curl`. The script downloads `tla2tools.jar` v1.7.4 into
`${XDG_CACHE_HOME:-~/.cache}/greptimedb/tla/`, checks its sha256, runs TLC on each `*.cfg`, and
compares the result with the cfg's `\* expect:` line (`pass`, or the property that must fail).
It ends with one `PASS` or `FAIL` line. With the jar cached, the 14 configs took about 30 seconds
in total on an Apple silicon laptop with Java 21; a cold cache adds the download. A TLC error, or a config whose
expectation is missing or does not match, makes the run fail. TLC runs with one worker, so an
invariant counterexample is a shortest one; a liveness counterexample need not be. Each run keeps
TLC's output for every config, trace included, in its own directory under
`${XDG_CACHE_HOME:-~/.cache}/greptimedb/tla/runs/` and prints that directory.

## Properties

| Property | Holds when | Harm if broken |
| --- | --- | --- |
| `NoApplyAfterWorkerLeave` | No write is applied after the worker fenced writes: a graceful change to DowngradingLeader or Follower, a close, or a drop. A downgrade made outside the worker does not count. | The new leader misses a write the old leader applied after its downgrade. |
| `ReportCoversAcked` | The downgrade's reported `last_entry_id` is at least every acknowledged entry id. | Migration replays the WAL up to the reported id and loses acknowledged writes. |
| `ApplyOrderIsWalOrder` | Memtable apply order equals WAL order. | Rows of one key overwrite in the wrong order, and `last_entry_id` moves back. |
| `AckedIsDurableAndApplied` | An acknowledged write was durably appended and applied to a memtable before it was acknowledged. Whether it is still readable or recoverable is left to the next two rows. | A crash loses an acknowledged write, or a client cannot read its own write. |
| `AckedVisible` | An acknowledged write is in an SST, the mutable memtable, or the frozen memtable under flush. | Acknowledged rows vanish from reads after a flush until restart. |
| `AckedRecoverable` | An acknowledged write is in an SST, or durable in the WAL above the obsoleted entry id. | A crash after a flush loses acknowledged writes. |
| `StateChangesDrained` | No worker-run state change (`Downgrade`, `Close`, `Drop`, `FlushDone`, `OtherChange`) runs while a write is in flight. | The shared drain rule is broken; the other properties show the harm where it lands. |
| `EveryWriteAnswered` (liveness) | Every submitted write is eventually answered, with success or failure. | A write hangs forever, and a drain never ends. |
| `NoApplyAfterAnyLeave` (contrast) | As `NoApplyAfterWorkerLeave`, but also after a role change made outside the worker. | Not a promise. It fails today too, which pins down that outside role changes keep today's guarantee and no more. |

## What the model assumes

- **Append completion means durable.** `StoreOk` makes an entry durable and completes its append
  in one step. That holds for the object store WAL with `ack_mode = "durable"` (the default), for
  Kafka, and for Raft Engine only with `sync_write = true`; its default is `false`. The object
  store WAL's `ack_mode = "enqueued"` and Raft Engine without `sync_write` acknowledge before
  persistence by their own semantics and are out of scope. Under this contract the two
  durability barriers in the code, before a flush commits and before a Follower replies, never
  wait, so the model has no step for them.
- **Completion order.** `StoreOk` completes the oldest pending append and `StoreFail` fails the
  oldest pending appends, one or more, and may leave later ones pending, as when the object store
  WAL's `roll_back` fails every admitted batch not yet indexed while a caller still waiting for
  admission survives and may succeed. This is a simplification of the model, separate from entry
  ids being in submit order (next item). An implementation need not complete appends in submit
  order: a worker that applies only the completed queue front holds a ticket that completed early
  behind the pending one, as `ReadyLen` does. The serial loop never has two appends in flight, so
  `Trunk` does not depend on it.
- **Entry ids.** A `Submit`'s id is the ticket's rank in submit order, which is also the order of
  the entry ids the WAL returns. It is not necessarily the id Mito proposed: `RegionWriteCtx::new`
  proposes `last_entry_id + 1` at prepare time, and `write_wal` replaces it with the id the WAL
  returns. The object store WAL assigns ids at admission and Kafka returns its offsets, so for
  them the proposal does not matter. Raft Engine writes the proposed id and requires ids without
  gaps: each must equal the region's last index + 1 (`entries_to_batch` and the engine's
  `last_index` check). A change that pipelines it must reserve contiguous ids before submitting,
  and when a reserved id fails before later ids are written, it must fail or re-number those
  later appends instead of submitting them. The model keeps the abstract submit rank, so a later
  rank can succeed after an earlier one failed; for Raft Engine that step stands for the re-numbered
  append.

- **One writable epoch.** The region starts writable and never becomes writable again:
  `ExternalDemote` and the worker's fence are one-way, and `Close` and `Drop` are terminal. The
  role and report properties hold for that one epoch; a later re-promotion by `set_region_role(Leader)` starts a new one the model does not
  follow.
- **One ticket, one unit of data.** Each ticket stands for one distinguishable unit of data whose
  rows move together: one entry id, one memtable, one SST. `AckedVisible` and `AckedRecoverable`
  check that such a unit is retained across a flush. They do not check per-row loss, deletes or
  overwrites; a request's rows become a `Mutation` of their own op type and sequence in
  `RegionWriteCtx::push_mutation` (`region_write_ctx.rs`), and the model has neither.
- **Successful installs.** An entry is one write whose memtable install succeeds once its append
  succeeded. A per-request install failure inside a batch (`write_mutations` recording an error
  after the append) is not modelled.
- **Fairness.** `Spec` assumes the WAL eventually completes a pending append (`WF_vars(StoreOk)`)
  and the worker eventually applies a completed one (`WF_vars(ApplyReady \/ ApplyAny)`).
  `EveryWriteAnswered` holds only under both: the liveness check assumes the worker is scheduled
  whenever an apply is enabled. A worker that misses a completion notification is not modelled.
  `SpecNoWake` drops the second fairness condition: its counterexample
  shows a worker that never runs the apply step, for any reason, not one specific lost
  notification, because the model has no sleep or wake state.

## Actions and code

Worker actions run one at a time, as steps of `RegionWorkerLoop::run` (`worker.rs`).
Environment actions run between any two of them. "The drain" is `Drained` in the model: a
worker-run state change, including a background notification such as a flush result, waits
until no write is in flight. At the sync commit it holds without code of its own, because the
worker awaits each append in its round (`WorkerFree` with `Serial`). In a worker that queues
appends it is the wait for the queue at the top of `handle_requests` and before other
worker-run state changes. `StateChangesDrained` checks the rule itself. `SkipDrainOf` removes the
drain from one handler only (`Downgrade`, `Close`, `Drop`, `FlushResult`, or one of
`OtherChange`'s handlers) while the others still drain. `NoDrain` and `NoDrainReport` skip it for
`Downgrade` and show a downgrade running with writes in flight; `NoFlushDrain` and
`NoAlterDrain` fail `StateChangesDrained`, while `Freeze` still runs with writes pending as
allowed. With only the flush-result drain removed, the data properties and liveness still hold
(the external-role contrast fails as it always does); the drain is kept because every worker-run
state change drains.

| Action | Kind | Code | Atomicity |
| --- | --- | --- | --- |
| `Submit` | worker | `handle_write_requests` (`worker/handle_write.rs`): `process_write_requests` checks the role, `write_wal` submits the append | With `Serial`, the worker awaits the append in the same round, so no other worker action runs until `ApplyReady`. A role change outside the worker between the check and the append is the same as one right after `Submit`. |
| `StoreOk`, `StoreFail` | env | the `LogStore::append_batch` future resolves | The model completes the oldest pending append, or fails the oldest pending appends, one or more (see the assumptions). |
| `ApplyReady` retiring a failed ticket | worker | the error branch of `write_wal` (`worker/handle_write.rs`) calls `set_error` on each region context, and `handle_write_requests` returns when `write_wal` returns `false`; dropping the contexts drops their `WriteNotify` values, which answers the waiters with the error | In the code the failed append and the answer to its caller happen in one worker round. The model splits them into `StoreFail` and the later worker step that retires the ticket; with `Serial` no other worker action runs between them. |
| `ApplyReady`, `ApplyAny` | worker | rest of `handle_write_requests`: `fail_writes_after_lease_expiry`, `RegionWriteCtx::write_memtables` (memtables, then `publish_sequence_and_entry_id`), then the waiters are answered when the context's `WriteNotify` values are dropped | `ApplyReady` applies one or more completed writes from the queue front in one step, which covers one write per step and all ready writes per step. `ApplyAny` is the broken variant (`PrefixApply = FALSE`): it picks any completed ticket, not only the front one, and installs it the same way. |
| `AckEarly` | worker | broken variant only: a `WriteNotify` answers before `write_memtables` installs its rows | |
| `Downgrade` | worker | `set_role_state_gracefully` (`worker.rs`) with DowngradingLeader or Follower (`is_downgrade`) calls `ManifestContext::begin_downgrade`, which makes a writable or staging leader downgrading and keeps any other role. The model has no staging role, so of its roles only Writable moves | Guarded by the drain. Records that the worker fenced writes (`workerFenced`), also for a Follower request on a region already demoted outside the worker. |
| `ReportLastEntryId` | env | the task spawned by `set_role_state_gracefully` runs `MitoRegion::set_role_state_gracefully`, which for a Follower request sets or confirms Follower, then reads `version_control.current().last_entry_id` | The successful branch whose caller still waits. Runs any time after `Downgrade`. After a Follower report no new flush can publish. A Follower reply then waits on `wal.durability_barrier`, which never waits under the durable contract. |
| `Close` | worker | `handle_close_request` (`worker/handle_close.rs`) removing the region | Guarded by the drain. Stands for a close that removes the region. |
| `Drop` | worker | `handle_drop_request` (`worker/handle_drop.rs`): with no flush active, `drop_region` marks a writable leader Dropping (`set_dropping`), then the region is stopped and removed from the worker's map | Guarded by the drain. Stands for a drop that succeeds; like `Close` it ends the epoch and fences writes. While a flush is active (`flushMem # -1`), `FlushScheduler::try_cancel_and_add_ddl` queues the drop behind it and returns before `set_dropping`, so `Drop` is not enabled. |
| `OtherChange` | worker | one handler identity, no data effect. `DdlRequest`s dispatched by `execute_ddl_request` (`worker.rs`): `Alter` → `execute_alter_request` (`worker/handle_alter.rs`), `Truncate` → `handle_truncate_request`, `Catchup` → `handle_catchup_request`, `EnterStaging` → `handle_enter_staging_request`, `ApplyStagingManifest` → `handle_apply_staging_manifest_request`. General requests and background results in `handle_requests` / `handle_background_notify`: `EditRequest` → `handle_incoming_region_edit`, `EditResult` → `handle_region_edit_result` (`worker/handle_manifest.rs`), `EnterStagingResult` → `handle_enter_staging_result`, `RegionReloaded` → `handle_region_reloaded` (`worker/handle_reload.rs`) | Guarded by the drain. Staging and edits have separate request and result identities because each path changes region state and could skip the drain on its own. |
| `ExternalDemote` | env | `MitoEngine::set_region_role`, `set_region_role_with_lease` (`engine.rs`), called outside the worker, set Follower or DowngradingLeader (`set_role`) | Not guarded by the drain and not a worker fence. A DowngradingLeader set this way can still flush. |
| `Freeze` | worker | `FlushScheduler::schedule_flush_task` (`flush.rs`): `VersionControl::freeze_mutable`, then `RegionFlushTask::into_flush_job` snapshots `last_entry_id` | No drain. Only a writable or downgrading leader: `RegionRoleState::is_flushable` also admits a staging leader, but `handle_flush_request` then refuses a staging region with rows, and the model has no staging. The mutable memtable must hold rows (`schedule_flush` returns early on empty memtables). One flush per region at a time. Every trigger goes through `FlushScheduler::schedule_flush`, for example `maybe_flush_worker`, `maybe_flush_write_regions`, `flush_for_wal_pressure`, `flush_periodically`, a Flush DDL, and the pending flush that `handle_flush_finished` starts through `FlushScheduler::on_flush_success` → `schedule_flush_task`. That last path does not repeat the role check, so a flush queued while writable can freeze after a demotion; the model leaves it out. Such a flush cannot publish as a Follower (see `FlushRead`), so it cannot drop rows or obsolete the WAL. |
| `FlushWrite` | env | `RegionFlushTask::do_flush` → `flush_memtables` (`flush.rs`): `write_ssts` writes the rows the frozen memtable holds to SST files | The SST holds the rows applied to the frozen memtable before this step; a row applied to it later (`NoRefresh`) is in the memtable but not in the SST. No role check: the job writes SSTs in any role. |
| `FlushRead` | env | the rest of `flush_memtables`: `durability_barrier.wait(last_entry_id)`, then `update_manifest` publishes the edit for the written SSTs; its state check under the manifest lock accepts only a writable or downgrading leader | The step is the edit's leadership check, its linearization point: a flush that passes it succeeds and publishes the SST from `FlushWrite`. The manifest write itself can finish after a later demotion outside the worker, since `set_role` does not take the manifest lock; the model treats that as a demotion after this step. A flush that fails the check never finishes in the model; flush failure is not modelled. The barrier never waits under the durable contract. |
| `FlushDone` | worker | `handle_flush_finished` (`worker/handle_flush.rs`): `apply_published_edit` drops the memtable, `wal.obsolete` up to `cap_wal_release(pending_tails, …, flushed_entry_id)` | Guarded by the drain, since a flush result is a background notification. With no pending local tails the cap is `flushed_entry_id`. After `Close` it changes nothing: the region is gone and `handle_flush_finished` returns early. A result published before an `ExternalDemote` is still delivered. |

Not modelled: more than one region per append, the data effects of `OtherChange`'s handlers,
leases, flush failure, a queued follow-up flush after a demotion, skip-WAL writes, sequences,
per-request install failures, re-promotion, pending local tails, and WALs that acknowledge before
persistence. Also not modelled:

- Handlers without their own `SkipDrainOf` identity: the `SyncRegion` request
  (`handle_region_sync`, `worker/handle_manifest.rs`) and these worker-run results in
  `handle_background_notify`: the truncate result `BackgroundNotify::Truncate` and
  `DiscardUnflushed` (`handle_truncate_result`, `handle_discard_unflushed_result` in
  `worker/handle_truncate.rs`), the alter result `RegionChange`
  (`handle_manifest_region_change_result`), and `CompactionFinished` and `CopyRegionFromFinished`
  (`worker/handle_compaction.rs`, `worker/handle_copy_region.rs`; both call
  `apply_published_edit`). The `Alter` and `Truncate` identities stand for the requests only.
- A second report in one epoch. Migration requests DowngradingLeader, then flushes, then
  requests Follower and forwards that second `last_entry_id`
  (`src/datanode/src/heartbeat/handler/downgrade_region.rs`). The model checks one graceful report per epoch; that the second covers at
  least what the first did is not checked.
- A change outside the worker from DowngradingLeader to Follower, and a DowngradingLeader request
  on a region that is already a Follower, which `MitoRegion::set_role_state_gracefully` answers
  with success and the role unchanged.
- Graceful role changes that do not succeed for a waiting caller: a downgrade whose caller gave
  up, dropped in `set_role_state_gracefully` (`worker.rs`) or under the manifest lock; one refused
  while a reload is pending (`is_reload_pending`); and error replies.
- Closes that do not remove the region at once: a close refused because a region with rows cannot
  flush, one deferred behind a flush, and a `flush_on_close` close finished by
  `handle_flush_finished` (`worker/handle_flush.rs`).
- Drops that do not finish as one step (`worker/handle_drop.rs`). A drop of a region that is not
  a writable or staging leader returns an error. A drop queued behind an active flush by
  `try_cancel_and_add_ddl` runs later. If writing the dropping marker fails, `drop_region` rolls
  the state back to the one the drop started from. A WAL cleanup error after `region.stop()` and
  `remove_region` fails the request, but the region stays removed.
- A missed completion wake. The serial worker awaits the WAL inline (`handle_write_requests`
  awaits `write_wal`), so at the sync commit there is no wake path. A pipelined worker that misses
  a completion notification is not modelled; see **Fairness** under the assumptions.
- Out-of-order append completion, and a failure of a later append while an earlier one is still
  pending.
- The manifest's replay start. Recovery is modelled as the WAL entries above `obsoleteUpTo`. The
  model assumes the published edit's `flushed_entry_id`, which `RegionManifest::wal_replay_start`
  (`manifest/action.rs`) returns for `region/opener.rs`, equals the freeze snapshot, so a flush
  that publishes a wrong replay start is not detected. This simple case also assumes no pending
  tails and no higher handoff floor, both of which `wal_replay_start` takes the max with, and no
  higher replay checkpoint, which `region/opener.rs` takes the max with. Between `FlushRead` and `FlushDone`,
  `AckedRecoverable` is checked against the WAL position, not the manifest's.

Bounds: entry ids 1..5, at most 4 in-flight writes, at most 2 freezes. A pass covers these bounds
and this model, not the whole engine.

## Configs

All configs use the bounds above. The constants are defined in `WritePipeline.tla`. The broken
variants are built on `Pipeline` constants, so they check the pipelined candidate. While the code
is at the sync commit (the serial loop), rebuild a variant on `Trunk` constants to check today's
code.

| Config | Constants | Code it stands for | Expect |
| --- | --- | --- | --- |
| `Trunk` | `Serial = TRUE`, `RefreshAtApply = FALSE` | today's loop, at the sync commit | pass |
| `TrunkExternal` | as `Trunk` | today's loop with a role change outside the worker | `NoApplyAfterAnyLeave` fails |
| `Pipeline` | `Serial = FALSE`, `RefreshAtApply = TRUE` | worker that queues submitted appends, drains before each state change it runs, and applies the completed queue front into the memtable current at apply time | pass |
| `PipelineExternal` | as `Pipeline` | as above, with a role change outside the worker | `NoApplyAfterAnyLeave` fails |
| `NoDrain`, `NoDrainReport` | `SkipDrainOf = "Downgrade"` | the drain before a downgrade removed | `NoApplyAfterWorkerLeave`, `ReportCoversAcked` |
| `NoFlushDrain`, `NoAlterDrain` | `SkipDrainOf = "FlushResult"`, `"Alter"` | only the drain before a flush result, or before an alter, removed | `StateChangesDrained` |
| `NoRefresh` | `RefreshAtApply = FALSE` | pipelined apply writes into the memtable captured at prepare time | `AckedVisible` |
| `NotPrefix` | `PrefixApply = FALSE` | any completed append applied, not only the queue front | `ApplyOrderIsWalOrder` |
| `NoWaitDurable` | `WaitDurable = FALSE` | apply before the append completes | `AckedIsDurableAndApplied` |
| `AckBeforeApply` | `AckAfterApply = FALSE` | answer a durable write before installing it | `AckedIsDurableAndApplied` |
| `ObsoleteAtFinish` | `ObsoleteUpToSnapshot = FALSE` | flush obsoletes the WAL up to `last_entry_id` at finish, not the freeze snapshot | `AckedRecoverable` |
| `NoWake` | `SPECIFICATION SpecNoWake` | worker never runs the apply step for a completed ticket | `EveryWriteAnswered` |

## Sync commit

The model was last confirmed against `4fc21410cfd` (`upstream/main`), where the worker runs the
serial loop: `Trunk.cfg`, `Serial = TRUE`. Covered code: `RegionWorkerLoop::run`,
`handle_requests`, `set_role_state_gracefully` (`worker.rs`); `handle_write_requests`,
`process_write_requests`, `write_wal`, `fail_writes_after_lease_expiry`
(`worker/handle_write.rs`); `RegionWriteCtx::new`, `write_memtables` (`region_write_ctx.rs`);
`freeze_mutable`, `set_sequence_and_entry_id` (`region/version.rs`); `schedule_flush_task`,
`into_flush_job`, `flush_memtables`, `try_cancel_and_add_ddl` (`flush.rs`); `handle_flush_finished`
(`worker/handle_flush.rs`); `handle_close_request` (`worker/handle_close.rs`);
`handle_drop_request` (`worker/handle_drop.rs`);
`MitoEngine::set_region_role` (`engine.rs`); `MitoRegion::set_role_state_gracefully`,
`set_role`, `update_manifest`, `ManifestContext::begin_downgrade` (`region.rs`);
`cap_wal_release`, `RegionManifest::wal_replay_start` (`manifest/action.rs`);
`RegionOpener::maybe_open` (`region/opener.rs`); `DurabilityBarrier::wait` (`wal.rs`); and the
`append_batch` contracts of the object store WAL, Kafka and Raft Engine that the assumptions cite
(`src/log-store/src/`). The WAL defaults that decide whether a deployment is in scope, the
object store WAL's `ack_mode` and Raft Engine's `sync_write` (`src/common/wal/src/config/`), are
inputs to the same check. Check them with:

```sh
git diff 4fc21410cfd -- src/mito2/src/worker.rs src/mito2/src/worker/ \
    src/mito2/src/region_write_ctx.rs src/mito2/src/region.rs src/mito2/src/region/version.rs \
    src/mito2/src/flush.rs src/mito2/src/engine.rs src/mito2/src/manifest/action.rs \
    src/mito2/src/region/opener.rs \
    src/mito2/src/wal.rs src/log-store/src/ src/common/wal/src/config/ \
    src/datanode/src/heartbeat/handler/downgrade_region.rs
```

If the diff touches a function the action table or the assumptions cite, or one of those
defaults, recheck that row or assumption.
Move the sync commit forward only after you confirm that every row still describes the code at
the new commit. When the worker stops awaiting appends inline, map `Submit`, `ApplyReady` and the
drain to the new functions, and make `Pipeline.cfg` the config that stands for the code.

## Checking a change

1. Find each code change in the action table. If it matches a broken variant in the configs
   table, that config's trace is a candidate, not a verdict: confirm that its failing action and
   interleaving are ones the change allows (see below). To check other properties, copy the
   config into a new folder, list one property per copy (TLC stops at the first violation), set
   each copy's `\* expect:` line to `pass` or to the property you expect to fail, and pass the
   copies to `run.sh`.
2. Run `run.sh`. Every existing config must still match its expectation.
3. A new behaviour the model cannot express needs a new action or constant first. Add it with a
   config where it is on and one broken variant that must fail.

## Real defect or modelling error

Read the counterexample in the config's `.out` file. Each `State n: <Action ...>` line names
the step, and `fifo`, `role`, `lastEntryId`, `reported`, `acked` and `applyMem` carry most of
the story. If you have a tool that turns TLC traces into state charts, it can help, but the
trace is enough. Then:

1. Decide whether the failed property is a guarantee for this config or a contrast. A contrast
   is expected to fail and is not a defect, for example `NoApplyAfterAnyLeave` in `TrunkExternal`
   or `PipelineExternal`; so is the property a broken variant's `\* expect:` line names.
2. For a guaranteed property, tell the counterexample as numbered steps in code names, one per
   action, from the table. Check that the observations that violate the property, and every step
   between them, can happen in the code in that order. Consecutive model steps may map to one
   code operation, as `StoreFail` and the step that retires the failed ticket do. If the code
   cannot interleave the steps the way the trace does, the model is wrong: fix the model and its
   table row, not the property.
3. If every step matches the code, the defect is real. Replay it as a test, one call per action,
   with `WorkerListener` hooks (`worker.rs`) such as `on_write_wal_end` holding a step. If the
   test does not fail, treat the model as wrong until you can show otherwise. In a review-only
   setting where you cannot add a test, say that the verdict rests on the model plus a
   step-by-step code check.
4. Never weaken a property or remove a config to make the run pass.
