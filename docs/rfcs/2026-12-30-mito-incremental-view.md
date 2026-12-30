# Lazy retractions for Mito overwrite tables

Status: proof of concept, not a public scan API.

A consumer has seen `(a, t, 10)`. Two ordinary puts replace it with 20 and
then 30. The consumer needs `-10, +30` for that key. Neither put carries a
delete, and 20 was never visible to the consumer. A sequence filter over the
new writes cannot recover 10.

Can one pending incremental view per consumer retain **references to storage
sources** instead of looking up and copying the old row on every write?
The [region tests](../../src/mito2/src/engine/change_read_test.rs) exercise
one interval with existing Mito readers:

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

## What to inspect in the tests

Start with `test_lazy_retractions_after_compaction`. It takes ordinary full
reads at C and H as an independent oracle. They are not inputs to the view.

1. At C, capture a base scanner over an already flushed region.
2. Retain the two subsequent flush outputs and capture the remaining memory
   ranges at H. `ScanInput::with_sources` combines these into a pending scan.
   Keep tombstones and the internal columns. The fixture serializes writes
   and explicitly observes each flush; it does not infer provenance from a
   live manifest.
3. Write 40 after H. Compact the three SSTs and check that the current version
   contains one new file ID and the current value is 40.
4. Only now call `IncrementalView::read`. The pending merge returns the last
   operation for each touched key. A put supplies its value at H; a tombstone
   means absence at H. Resolve the previous value from the base. Repeat the
   read and apply the changes to the oracle. Neither 20 nor 40 belongs in the
   output.

This works for `last_row` when the pending sources cover exactly `(C,H]` and
retain the last operation per key, including deletes. It does not work for
`last_non_null`, where older fields can contribute to a new row. The fixture
uses non-null strings, millisecond timestamps and finite integral values in a
float column. It scans the entire base and materializes maps. It does not
measure point lookup cost, bound memory, or define general row equality.

Two tests locate the retention boundary:

- `test_capture_parts_before_in_memory_dedup` forces a [Bulk part merge](../../src/mito2/src/memtable/bulk.rs)
  before any flush. A region version points to a mutable memtable. Capturing
  its ranges early holds the actual parts. Opening ranges later with the old
  sequence fence can return no rows after the merge discards the old versions.
- `test_flush_collapses_distinct_histories` flushes 10 to 30 and 11 to 30 in
  separate runs. Each SST contains one row, 30. A new scan at the old bound
  is stale. A scanner captured before flush can still distinguish the histories.

## Two ways to discover changed keys

**Track pending sources**, as in the first test. A production implementation
would need to isolate writes across C and H and exchange memory references
for the corresponding file handles at flush publication. A [flush](../../src/mito2/src/flush.rs)
can include multiple immutable memtables and produce multiple files. The
publication time alone does not say which interval owns a file. Keep the
original inputs if compaction mixes base and pending rows or removes a
required tombstone. Forcing a flush at every read risks creating small files.

**Compare source lists at read time** instead. Keep the base sources at C.
When sealing H, capture the current sources. For candidate discovery only,
skip sources with identical immutable contents and interpretation at both
boundaries. Include all memory ranges unless their identity is proven; a
memtable ID alone is insufficient.

```text
candidates = keys(removed sources, including deletes)
           ∪ keys(added sources, including deletes)
for each candidate key:
    compare its visible rows across the complete C and H sources
```

A key outside this union has only unchanged inputs. Shared files still matter
when resolving candidates: a newly written 30 can hide 10 in a shared SST.
`test_removed_files_reveal_deletes_after_tombstone_cleanup` probes candidate
discovery only. Before compaction the added sources contain the tombstone for
`b`. After compaction they no longer mention `b`; the removed file supplies
the missing key. Rewriting an entire window can make this approach as
expensive as comparing full scans, even without logical changes.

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
  consumers. When does avoiding flush tracking justify scanning rewritten data?

The scope excludes TTL, schema or partition evolution, cross-region snapshots,
recovery of a subscription, and downstream delivery guarantees. No change to
per-row sequence retention, storage formats or the append-only scan path is
proposed here.
