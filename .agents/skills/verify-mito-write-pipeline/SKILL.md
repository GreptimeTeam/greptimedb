---
name: verify-mito-write-pipeline
description: Model-check the Mito region worker's write path in TLA+, covering WAL append, memtable apply, the drain before region state changes, and memtable freeze. Use when changing the drain, apply, or freeze paths in src/mito2/src/worker.rs, src/mito2/src/worker/handle_write.rs, or src/mito2/src/region_write_ctx.rs, or when a change lets the worker take requests while a WAL append is in flight.
---

# Verify the Mito write pipeline

Region migration relies on one promise of the region worker: after the worker takes a region
out of the writable role, it applies no more writes, and the `last_entry_id` it reports covers
every acknowledged write. Today's loop keeps the promise by awaiting each WAL append inside its
round. A worker that submits an append and goes back to its loop keeps it only if every state
change it runs first drains the in-flight writes. Tests reach only the interleavings someone
wrote. `WritePipeline.tla` lets TLC try every interleaving within small bounds.

## Run

```sh
bash .agents/skills/verify-mito-write-pipeline/run.sh            # every config
bash .agents/skills/verify-mito-write-pipeline/run.sh path/X.cfg # one config
```

Needs Java 11 or later and `curl`. The script downloads `tla2tools.jar` v1.7.4 into
`${XDG_CACHE_HOME:-~/.cache}/greptimedb/tla/`, checks its sha256, runs TLC on each `*.cfg`, and
compares the result with the cfg's `\* expect:` line (`pass`, or the property that must fail).
It ends with one `PASS` or `FAIL` line and takes under 30 seconds. A TLC error, or a config whose
expectation is missing or does not match, makes the run fail. TLC runs with one worker, so an
invariant counterexample is a shortest one; a liveness counterexample need not be. Each run keeps
TLC's output for every config, trace included, in its own directory under
`${XDG_CACHE_HOME:-~/.cache}/greptimedb/tla/runs/` and prints that directory.

## Properties

| Property | Holds when | Harm if broken |
| --- | --- | --- |
| `NoApplyAfterWorkerLeave` | No write is applied after the worker downgraded or closed the region. | The new leader misses a write the old leader applied after its downgrade. |
| `ReportCoversAcked` | The downgrade's reported `last_entry_id` is at least every acknowledged entry id. | Migration replays the WAL up to the reported id and loses acknowledged writes. |
| `ApplyOrderIsWalOrder` | Memtable apply order equals WAL order. | Rows of one key overwrite in the wrong order, and `last_entry_id` moves back. |
| `AckedIsDurableAndApplied` | An acknowledged write is in the WAL and in a memtable. | A crash loses an acknowledged write, or a client cannot read its own write. |
| `AckedVisible` | An acknowledged write is in an SST or in a memtable not yet dropped. | Acknowledged rows vanish from reads after a flush until restart. |
| `AckedRecoverable` | An acknowledged write is in an SST or above the obsoleted WAL entry id. | A crash after a flush loses acknowledged writes. |
| `EveryWriteAnswered` (liveness) | Every submitted write is eventually answered, with success or failure. | A write hangs forever, and a drain never ends. |
| `NoApplyAfterAnyLeave` (contrast) | As `NoApplyAfterWorkerLeave`, but also after a role change made outside the worker. | Not a promise. It fails today too, which pins down that outside role changes keep today's guarantee and no more. |

## What the model assumes

- **Durable acknowledgement.** The model covers the object store WAL's default `ack_mode =
  "durable"` (`AckMode::Durable`), and the Raft Engine and Kafka WALs, where an append returns
  after its entries are persisted: `StoreOk` makes an entry durable and completes its append in one
  step. In `ack_mode = "enqueued"` an append returns once its entries are admitted, so a write is
  acknowledged before it is persisted. That is the mode's documented semantics, not a defect, and
  the model does not cover it.
- **WAL ordering, a prerequisite for `Pipeline`.** Appends submitted one after another complete in
  submit order, and a failure fails every pending append. The object store WAL provides this, as
  it indexes objects in order and a failed create fails every batch not yet indexed. A change
  that lets appends overlap must keep this contract for every WAL it pipelines. The serial loop never has
  two appends in flight, so `Trunk` does not depend on it.
- **Entry ids.** A `Submit`'s id is the request's position in the WAL: unique and increasing in
  submit order. Today `RegionWriteCtx::new` proposes `last_entry_id + 1` at prepare time, which
  is unique only because the previous write was applied first. A pipelined change must reserve
  unique, ordered entry ids before it submits, or `Pipeline` does not describe it.

## Actions and code

Worker actions run one at a time, as steps of `RegionWorkerLoop::run` (`worker.rs`).
Environment actions run between any two of them. "The drain" is `Drained` in the model: a
worker-run state change, including a background notification such as a flush result, waits
until no write is in flight. At the sync commit it holds without code of its own, because the
worker awaits each append in its round (`WorkerFree` with `Serial`). In a worker that queues
appends it is the wait for the queue at the top of `handle_requests` and before other
worker-run state changes. `DrainBeforeStateChange = FALSE` removes it from all of them at once,
so `NoDrain` shows a downgrade or close running with writes in flight, not a change that only
skips the drain before a flush result. Within this model's properties the drain before
`FlushDone` is not required: removing it alone still passes. It is kept because every worker-run
state change drains.

| Action | Kind | Code | Atomicity |
| --- | --- | --- | --- |
| `Submit` | worker | `handle_write_requests` (`worker/handle_write.rs`): `process_write_requests` checks the role, `write_wal` submits the append | With `Serial`, the worker awaits the append in the same round, so no other worker action runs until `ApplyReady`. A role change outside the worker between the check and the append is the same as one right after `Submit`. |
| `StoreOk`, `StoreFail` | env | the `LogStore::append_batch` future resolves | Appends complete in submit order. A failure fails every pending append. |
| `ApplyReady` | worker | rest of `handle_write_requests`: `fail_writes_after_lease_expiry`, `RegionWriteCtx::write_memtables` (memtables, then `publish_sequence_and_entry_id`), then the waiters are answered | Applies one or more completed writes from the queue front in one step, which covers one write per step and all ready writes per step. |
| `Downgrade` | worker | `set_role_state_gracefully` (`worker.rs`) calls `ManifestContext::begin_downgrade` | Guarded by the drain. |
| `ReportLastEntryId` | env | the task spawned by `set_role_state_gracefully` reads `version_control.current().last_entry_id` | Runs any time after `Downgrade`. |
| `Close` | worker | `handle_close_request` (`worker/handle_close.rs`) | Guarded by the drain. |
| `ExternalDemote` | env | `MitoEngine::set_region_role`, `set_region_role_with_lease` (`engine.rs`), called outside the worker | Not guarded by the drain. |
| `Freeze` | worker | `FlushScheduler::schedule_flush_task` (`flush.rs`): `VersionControl::freeze_mutable`, then `RegionFlushTask::into_flush_job` snapshots `last_entry_id` | No drain. Only an open region whose mutable memtable holds rows (`schedule_flush` returns early on empty memtables). One flush per region at a time. Reached from `maybe_flush_worker`, `maybe_flush_write_regions`, `schedule_flush`, and the pending flush that `handle_flush_finished` starts. The model splits that last case from `FlushDone`, which only adds interleavings. |
| `FlushRead` | env | `RegionFlushTask::do_flush` → `flush_memtables` reads the frozen memtable | |
| `FlushDone` | worker | `handle_flush_finished` (`worker/handle_flush.rs`): `apply_published_edit` drops the memtable, `wal.obsolete` up to `flushed_entry_id` | Guarded by the drain, since a flush result is a background notification. After `Close` it changes nothing: the region is gone and `handle_flush_finished` returns early. |

Not modelled: more than one region per append, staging, alter, truncate, catchup and edits
(they use the same drain as `Downgrade`), leases, flush failure, skip-WAL writes, sequences, and
`ack_mode = "enqueued"`.
Bounds: entry ids 1..5, at most 4 in-flight writes, at most 2 freezes. A pass covers these bounds
and this model, not the whole engine.

## Configs

All configs use the bounds above. The constants are defined in `WritePipeline.tla`.

| Config | Constants | Code it stands for | Expect |
| --- | --- | --- | --- |
| `Trunk` | `Serial = TRUE`, `RefreshAtApply = FALSE` | today's loop, at the sync commit | pass |
| `TrunkExternal` | as `Trunk` | today's loop with a role change outside the worker | `NoApplyAfterAnyLeave` fails |
| `Pipeline` | `Serial = FALSE`, `RefreshAtApply = TRUE` | worker that queues submitted appends, drains before each state change it runs, and applies the completed queue front into the memtable current at apply time | pass |
| `PipelineExternal` | as `Pipeline` | as above, with a role change outside the worker | `NoApplyAfterAnyLeave` fails |
| `NoDrain`, `NoDrainReport` | `DrainBeforeStateChange = FALSE` | the drain before state changes removed | `NoApplyAfterWorkerLeave`, `ReportCoversAcked` |
| `NoRefresh` | `RefreshAtApply = FALSE` | pipelined apply writes into the memtable captured at prepare time | `AckedVisible` |
| `NotPrefix` | `PrefixApply = FALSE` | any completed append applied, not only the queue front | `ApplyOrderIsWalOrder` |
| `NoWaitDurable` | `WaitDurable = FALSE` | apply before the append completes | `AckedIsDurableAndApplied` |
| `ObsoleteAtFinish` | `ObsoleteUpToSnapshot = FALSE` | flush obsoletes the WAL up to `last_entry_id` at finish, not the freeze snapshot | `AckedRecoverable` |
| `NoWake` | `SPECIFICATION SpecNoWake` | worker does not wake when a ticket completes | `EveryWriteAnswered` |

## Sync commit

The model was last confirmed against `4fc21410cfd` (`upstream/main`), where the worker runs the
serial loop: `Trunk.cfg`, `Serial = TRUE`. Covered code: `RegionWorkerLoop::run`,
`handle_requests`, `set_role_state_gracefully` (`worker.rs`); `handle_write_requests`,
`process_write_requests`, `write_wal`, `fail_writes_after_lease_expiry`
(`worker/handle_write.rs`); `RegionWriteCtx::new`, `write_memtables` (`region_write_ctx.rs`);
`freeze_mutable` (`region/version.rs`); `schedule_flush_task`, `into_flush_job` (`flush.rs`);
`handle_flush_finished` (`worker/handle_flush.rs`); `handle_close_request`;
`MitoEngine::set_region_role`.

If `git diff 4fc21410cfd -- <those files>` touches these functions, recheck the action table.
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

1. Tell the counterexample as numbered steps in code names, one per action, from the table.
2. Check each step's atomicity against the code. If the code cannot interleave two steps the way
   the trace does, or does in one step what the model splits, the model is wrong. Fix the model
   and its table row, not the property.
3. If every step matches the code, the defect is real. Replay it as a test, one call per action,
   with `WorkerListener` hooks (`worker.rs`) such as `on_write_wal_end` holding a step. If the
   test does not fail, treat the model as wrong until you can show otherwise.
4. Never weaken a property or remove a config to make the run pass.
