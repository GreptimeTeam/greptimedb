# Lazy retractions for Mito overwrite tables

Status: proof of concept, not a public scan API.

A consumer has seen `(a, t, 10)`. Two ordinary puts replace it with 20 and
then 30. The consumer needs `-10, +30` for that key. Neither put carries a
delete, and 20 was never visible to the consumer. A sequence filter over the
new writes cannot recover 10.

Can one pending incremental view per consumer retain **references to storage
sources** instead of looking up and copying the old row on every write?
The [region tests](../../src/mito2/src/engine/change_read_test.rs) exercise
successive change-aware scans with existing Mito readers:

```sh
cargo nextest run -p mito2 --lib change_read_test
```

## Contract

Let C be the last acknowledged commit boundary and H the boundary sealed for
this read. Both are local to one region instance, not event timestamps. A key
is the complete primary key plus the time index. Resolve each key with normal
`last_row` semantics at each boundary, including tombstones. Return the net
change, not a log of write operations:

| At C | Writes through H | Result |
| --- | --- | --- |
| 10 | put 20, put 30 | retract 10, insert 30 |
| 11 | delete | retract 11 |
| absent | put 88, delete | no change |
| 12 | put 12 | no change |
| absent | put 60 | insert 60 |

Applying the signed rows to a full read at C must yield a full read at H,
including multiplicities. Evaluate a field predicate on each visible image
separately. For `v > 15`, 10 to 30 emits only an insert; 30 to 10 emits only
a retraction. Filtering on the latest value before resolving the predecessor
would lose the second change. Project after resolving keys, without `DISTINCT`.

## Change-aware scan

The first scan returns ordinary visible rows. Keep its read sources alive as
for a long-running query. Each subsequent scan combines three operations:

1. Capture the full read sources at H for the next round. In the common case
   without a flush since C, request only `(C,H]` from memory with
   `skip_sst_files` and keep tombstones. No write-path lookup, memtable switch
   or forced flush is needed.
2. Read the last operation per key from the incremental sources. Align these
   keys with visible rows from the retained C sources in primary-key and
   timestamp order. Emit the old and new images with `__diff: Int64` of -1
   and +1 respectively, omitting absent or equal images. The prototype uses
   the all-ranges merge and last-row dedup reader used by compaction, not a
   compaction job. Concatenating ordinary scan partitions would not guarantee
   key order. Only the test oracle materializes the full images as maps.
3. Retry from the same sources until acknowledgment, then use the captured H
   sources as the next base. Consumers advance independently. The prototype
   models acknowledgment by moving the end input, not by a durable cursor.

`test_frequent_reads_across_flushes` compares the result after each round
with an ordinary full scan. Its 100 rounds include 20 empty reads, three
flushes and one rewrite. These are correctness checks, not a benchmark.
`test_independent_acknowledgments` starts two consumers from an empty region.
One advances from 10 to 30 while the other still has a sealed read ending at
20. Their next retractions differ despite sharing the same storage.
`test_lazy_retractions_after_compaction` retains two flush outputs before a
rewrite removes a tombstone. It seals H, writes 40, then reads twice. Neither
20 nor 40 belongs in the interval. The next scan must retract 30, not 40.

The fixture serializes writes and captures. It uses one ASCII tag column,
millisecond timestamps and finite integral values in a float column. This
algorithm does not cover `last_non_null`, where older fields can contribute
to the new image. Streaming avoids a table-sized map but can still read most
of the base for a single change near the end of key order.

Two tests locate the retention boundary:

- `test_capture_parts_before_in_memory_dedup` forces a [Bulk part merge](../../src/mito2/src/memtable/bulk.rs)
  before any flush. A region version points to a mutable memtable. Capturing
  its ranges early holds the actual parts. Opening ranges later with the old
  sequence fence can return no rows after the merge discards the old versions.
  The test also checks the signed changes across the merge and a subsequent
  overwrite of one timestamp out of 1,024.
- `test_flush_collapses_distinct_histories` flushes 10 to 30 and 11 to 30 in
  separate runs. Each SST contains one row, 30. A new scan at the old bound
  is stale. A scanner captured before flush can still distinguish the histories.

## Crossing a flush

The fixture observes each completed flush in isolation and retains its output
before any rewrite. It reads those files together with the unflushed tail.
For these consecutive flushes, a file straddling C may repeat pre-C keys:
if untouched since C, their last operation in the flushed prefix already
agrees with C. Otherwise the last operation since C wins, including deletes.
This relies on complete coverage of the suffix of writes, ordered sources
and no missing tombstones. It does not require original per-row SST sequences.

A production [flush](../../src/mito2/src/flush.rs) can include multiple
immutable memtables and produce multiple files. Publication time alone does
not prove coverage. Capture the necessary references before they disappear;
if coverage is uncertain, validate candidates against H or require a fresh
full scan when even candidate completeness is unknown. Do not substitute a
compaction output that may have discarded deletes.

## Measuring the cost

```sh
cargo nextest run -p mito2 --lib --run-ignored ignored-only --no-capture test_change_scan_
```

`test_change_scan_cost` starts with 32,768 timestamps for one tag. After flushing
that base, it advances through an empty interval, single overwrites at the
first, middle and last timestamps, and a contiguous overwrite of the last
1,024 timestamps. Each round inherits the previous round's sources.

- `base_cursor` counts old rows yielded to the alignment loop, including
  lookahead. `base_batches` and `delta_batches` count **rows** in whole
  batches returned by the two deduplicating readers. Divide by the number
  of changed keys, not the number of signed output rows. These counters do
  not measure physical I/O, decoding inside the readers or prefetch.
- Two independent captures of the same sources are dropped one at a time.
  After flush, sample the worker group's write-buffer charge, not process
  RSS. After compaction, sum input SST data sizes for file IDs still in
  the engine's temporary reference snapshot, excluding index bytes and
  the live output. Losing the last reference permits cleanup; it does not
  prove that storage has completed deletion.

One local run without pruning produced the following counts. Absolute sizes and batch
boundaries are observations, not reader contracts.

| Overwrite | Changed keys | Base cursor | Base batch rows | Delta batch rows | Base batch rows/key |
| --- | ---: | ---: | ---: | ---: | ---: |
| Empty | 0 | 0 | 0 | 0 | — |
| First | 1 | 1 | 8,192 | 1 | 8,192 |
| Middle | 1 | 16,385 | 24,576 | 1 | 24,576 |
| Last | 1 | 32,768 | 32,768 | 1 | 32,768 |
| Tail | 1,024 | 32,768 | 32,768 | 1,024 | 32 |

The last changed key determines how far the base cursor advances. Reducing
batch size alone cannot avoid traversing the prefix. The first-key case
also shows why counting cursor steps alone understates the reader's work.

| Retained bytes | Two readers | One reader | Neither |
| --- | ---: | ---: | ---: |
| Write buffer after flush | 1,119,272 | 1,119,272 | 0 |
| Three retired SSTs after compaction | 188,504 | 188,504 | 0 |

The write buffer was charged 1,119,272 bytes before flush. The live
compaction output was 86,802 bytes, so the retired inputs alone added
2.17 times the output size until the last reader released them. These are
separate experiments. Readers sharing identical sources did not double
these charges; readers at different boundaries can pin distinct sources.

## Pruning the retained read

Each diagnostic replays each sealed interval four ways and compares the
ordered signed rows, not just their counts:

- `full` aligns from the beginning of the retained read.
- `source` takes the inclusive time envelope of every incremental file and
  captured memory range, including deletes. An unknown memory bound disables
  narrowing. A range can include rows outside the sequence interval, so its
  bounds can be wider than the actual updates.
- `probe` first reads the deduplicated incremental stream to find its minimum
  and maximum timestamp, then reads it again for alignment. `delta_batches`
  includes both passes. Only two timestamps survive the first pass.
- `reuse` peeks for a second nonempty incremental batch. If the stream has
  ended, it uses the minimum and maximum over the entire first batch,
  including deletes. Timestamps need not be monotone across series. If a
  second batch exists, it falls back to `source`. It passes the first batch
  and the rest of the stream, including the peeked batch, to alignment in
  order. This adds one batch of lookahead, not a second incremental scan.
  The test-only reader uses this mode by default.

A changed key has the same timestamp as its predecessor. The narrowed reads
therefore discard disjoint base files and memory ranges and give the SST
reader a time predicate. Overlapping memory ranges keep their original
captured reader; they can still return unrelated rows. The prototype does
not narrow the next baseline, push field predicates below deduplication or
assume the time envelope identifies a unique series. Widely separated writes
can still span the entire table.

In the same run, the readers delivered these row counts:

| Overwrite | Base: full | Base: source | Base: probe or reuse | Delta: full, source or reuse | Delta: probe |
| --- | ---: | ---: | ---: | ---: | ---: |
| Empty | 0 | 0 | 0 | 0 | 0 |
| First | 8,192 | 1 | 1 | 1 | 2 |
| Middle | 24,576 | 16,385 | 1 | 1 | 2 |
| Last | 32,768 | 32,768 | 1 | 1 | 2 |
| Tail | 32,768 | 32,768 | 1,026 | 1,024 | 2,048 |

The source envelope helped on the first overwrite but did not exclude the
prefix on the last. Earlier writes can still contribute to container bounds
after sequence filtering excludes their rows. Probing avoided that prefix
on the SST, but the overlapping base memory range still contributed two
unrelated timestamps in the tail case. This comparison does not establish
that a second pass is faster or reduces storage traffic.

`test_change_scan_pruning_limits` uses four series sharing 8,192 timestamps
apiece. It overwrites the last timestamp of the last series first in memory
and then after flush. It also changes two keys at opposite ends of the time
range and finally overwrites three whole series. Each round checks the
signed rows against the unpruned reader and applies them to an independent
image for comparison with an ordinary region scan.

| Case | Changed keys | Base rows: full | Base rows: reuse | Incremental rows: reuse | Incremental batches: reuse |
| --- | ---: | ---: | ---: | ---: | ---: |
| Memory only | 1 | 32,768 | 32,768 | 1 | 1 |
| Same key after flush | 1 | 32,768 | 4 | 1 | 1 |
| Opposite timestamps | 2 | 32,768 | 32,768 | 2 | 1 |
| Three whole series | 24,576 | 32,768 | 32,768 | 24,576 | 3 |

For the single-series cases above, reuse matched the probe's base row
counts with one pass over the incremental input. But exact bounds alone do
not help when all captured memory ranges overlap the timestamp. After flush,
the SST time predicate returns one matching row per series, not per changed
key. Two distant timestamps defeat even the exact envelope. The three-batch
case exercised the fallback and emitted all 49,152 signed rows in order.

## Questions before a production implementation

- **Capture:** Can the region worker capture immutable parts and SST handles
  at the same published write boundary without sorting batches or doing I/O
  on the worker? Sampling the sequence and building ranges later is not enough.
  The tests do not exercise concurrent capture.
- **Acknowledgment:** Keep one sealed interval replayable until the consumer
  acknowledges it. Preserve evidence for writes after H. On acknowledgment,
  advance the base to H, not to the latest state. Reject stale acknowledgments.
  A lost view after restart, role change, schema change or expiry requires a
  fresh full baseline, not a scan that interprets unknown history as absence.
- **Retention:** [File handles](../../src/mito2/src/sst/file.rs) delay purge.
  Captured batches can remain charged to the [write buffer](../../src/mito2/src/memtable.rs)
  after flush and stall unrelated writers. Bound retained bytes and unacknowledged
  time, and invalidate views under pressure before writes stall. A consumer
  willing to wait for natural flush boundaries could pin only files.
- **Cost:** Compare bytes scanned and retained, candidate keys per changed key,
  and write latency under sparse overwrites, hot keys, large rewrites and slow
  consumers.

The scope excludes TTL, schema or partition evolution, cross-region snapshots,
recovery of a subscription, and downstream delivery guarantees. No change to
per-row sequence retention, storage formats or the append-only scan path is
proposed here.
