---
name: greptimedb-deadlock-diagnosis
description: Diagnose suspected GreptimeDB deadlocks when requests, region workers, or procedures stop making progress. Trace thread and Tokio task waits using the symbols in the running image, even without source code or a task dump.
---

# Diagnose a GreptimeDB deadlock

**Usage** `/greptimedb-deadlock-diagnosis [symptoms, instance, time window]`

## Step 1. Locate the stall

Compare logs and metrics with a healthy instance. Find the last completed
step on the affected path.

- For writes, check whether the datanode received the request, the region
  worker dequeued it, and the WAL replied.
- If a region stays in `Editing`, `Altering`, or `Downgrading`, trace the
  manifest write lock, the update, and any notification back to the worker.
  The state alone cannot identify the lock holder.
- For object storage, compare in-flight counts by operation with completions.
  Use `opendal_operation_executing` and `opendal_http_executing` where exposed.
  Find the time of the last OpenDAL event for the affected request.
- For Metasrv, check `status`, `lock_keys`, and `start_time` in
  `information_schema.procedure_info`. `lock_keys` lists declared keys.
  A `start_time` past the Unix epoch means the runner acquired all declared
  locks. If it is still at the epoch, inspect `ProcedureGuard::key_guards`
  and the pending lock request in memory to identify any locks already held.
  Follow pending mailbox requests to the datanode.

## Step 2. Capture stacks

If a task dump shows the wait, go to Step 5. Otherwise, capture thread
stacks. If GDB is missing, add a debug container to the original pod only
with authorization.

```sh
kubectl -n "$NS" debug -it "$POD" --target="$APP" \
  --image="$DEBUG_IMAGE" --profile=general -- sh
```

Confirm the GreptimeDB PID with `ps -eo pid,comm,lstart`. GDB pauses the
process. Attach only if authorized and the pause fits within heartbeat,
lease, and probe deadlines.

```sh
DEBUGINFOD_URLS= gdb -q -nx -batch -iex 'set auto-load off' \
  -iex "set sysroot /proc/$PID/root" -ex "file /proc/$PID/exe" \
  -ex "attach $PID" -ex 'thread apply all bt 32' -ex detach
```

Check that GDB detached and heartbeats and probes are healthy. Let the
process run for a few seconds before taking another sample.

## Step 3. Classify the wait

Compare stacks and CPU by Linux TID. A region worker can run on different
threads between polls.

- High CPU in the same frames suggests a busy loop, retries, or heavy work.
- For blocking I/O, check the peer, timeouts, and available runtime workers.
- For `futex` or `lock_slow`, check the calling frames. If a thread waits
  on a lock, identify the lock and go to Step 5.
- If work backs up while workers park, continue with Step 4. Thread stacks
  omit the await chain of a future that returned `Pending`.

## Step 4. Recover Tokio tasks from memory

Check authorization, disk space, and the longer pause before taking a core.
In Step 2, replace `thread apply all bt 32` with `generate-core-file /secure/path/core`.
Retrieve the core, `/proc/$PID/maps`, and `/proc/$PID/exe` before exiting
the debug container.

If the process must keep running, limit authorized reads of `/proc/$PID/mem`
to known addresses. Separate reads can capture different states.

Walk `OwnedTasks` if accessible. Otherwise, use the image's executable
(`$EXE`) and core (`$CORE`) to find task vtables through `poll` symbols.

```sh
nm -anC "$EXE" | grep -F 'tokio::runtime::task::raw::poll'
readelf -lW "$EXE"
gdb -nx -iex 'set auto-load off' "$EXE" "$CORE"
```

1. For PIE, match the first page of a `PT_LOAD` segment to its mapping by
   file offset. Add `mapping start - page-aligned p_vaddr` to each `nm`
   address. Verify the resulting `$poll` with `info symbol $poll`.
2. Get the byte offsets of `Header.vtable` (`H`) and `Vtable.poll` (`P`)
   from `ptype /o` or disassembly. Look for a load from `[header + H]`
   followed by a call through `[vt + P]`. Stop if either offset is unknown.
3. Search relocated tables in sections such as `.data.rel.ro` for `$poll`.
   Check the `schedule` and `dealloc` slots of each candidate vtable. Search
   heap and anonymous mappings for each verified vtable address.

On 64-bit Linux, use each `find` result in turn as `$poll_hit` or `$vt_hit`.
Missing core pages make a negative search inconclusive.

```gdb
find /g $ro_begin, $ro_end-1, $poll
set $vt = $poll_hit - $P
x/8gx $vt
find /g $heap_begin, $heap_end-1, $vt
set $hdr = $vt_hit - $H
x/4gx $hdr
```

Cross-check headers against task lists, queues, join handles, or wakers.
Verify this build's state masks and reference count encoding. Exclude
`COMPLETE` tasks. Group the rest by root future and flags (`RUNNING`,
`NOTIFIED`, `JOIN_INTEREST`). Leave unverified fields unknown. A root future
symbol alone cannot identify the suspended await point.

Compare task IDs, counts, and states across two time-separated snapshots
when safe. Check completions too. A stable count can hide task turnover.

Check `spawn_blocking` jobs separately from `OwnedTasks`. If a job retains
`NOTIFIED`, `JOIN_INTEREST`, and its initial reference count, check whether
it stays in the blocking queue. Compare queue age, idle threads, and active
worker stacks before concluding that the pool is starved.

## Step 5. Find the waiter and the holder

Follow pointers from a frame or suspended future. If the lock address is
unknown, search the core for a distinctive non-secret ID, string, or config
value. Follow references to the enclosing object. Verify field offsets with
debug types or disassembly and match the resource address on both sides.
Keep credentials and raw memory out of reports.

- For an ordinary glibc mutex, match `__owner` to an LWP. For Rust locks,
  look for a live guard or logs showing who still holds the lock.
- For async locks (`tokio`, `mea`, `async-lock`, `futures::lock`),
  verify the deployed layout and inspect the lock state, wait list, and
  any reserved permits. For `mea::Mutex` in `reqsign` credential refresh,
  check for a live guard or a permit granted to a waiter already off the
  queue. Match the latter to a pending `Acquire` by semaphore and waiter
  index, then trace who can poll it.
- For a full channel, follow the receiver. For a `JoinHandle`, follow the
  task that must finish.

A waker identifies a wake target. Verify its vtable before interpreting
`data`. Use a live guard or permit to confirm ownership independently.

1. For a native Tokio waker, follow `data` to the task header.
2. For a `FuturesUnordered` waker, follow `data` to the child `Task`, then its weak
   `ready_to_run_queue` link to the live queue. Read the outer waker
   registered in its `AtomicWaker`. Repeat for nested wrappers until reaching
   a verified Tokio waker. Stop at an unknown vtable.
3. A wake can consume the registration. If empty, match the queue allocation
   to the enclosing stream's `Arc` and locate that stream in the parent
   future. Leave the parent unknown if the match fails.

## Step 6. Verify the cycle

Trace `task → resource → holder → next wait`. Cite evidence for each edge.
Confirm a deadlock only when the cycle closes and no timeout, cancellation,
or other participant can break it.

For a futurelock in `select!`, `FuturesUnordered`, or `buffer_unordered`,
verify that a live child holds the lock its parent awaits and only that
parent can poll the child again. In `FuturesUnordered`, even a queued
child needs another `poll_next` on the stream.

Report the scope, wait chain, and conclusion in the user's language. For
any missing edge, name the evidence needed. After recovery, repeat Step 1.
