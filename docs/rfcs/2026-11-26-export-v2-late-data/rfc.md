---
Feature Name: Export V2 Re-export of Time Ranges Changed by Late Writes
Tracking Issue: https://github.com/GreptimeTeam/greptimedb/issues/10725
Date: 2026-11-26
Status: Draft for discussion
---

# Summary

Export V2 partitions data by time-index value and never reads a completed chunk
again. A row written after its chunk was exported, with a timestamp inside that
chunk, is never exported.

This RFC adds an incremental mode to `export-v2 create`. Each run finds the time
ranges that were written since the previous run and exports the tables written
there again, for every chunk that intersects those ranges. The snapshot changes
in one step when the run completes. Detection uses the per-region flushed
sequence and the SST file metadata that the server already exposes over SQL, so
the mode needs no server change. It works for every Mito table type, including
append-mode tables and Metric tables in the default and the packed layout.
Regions on the experimental object store WAL are not supported yet.

Sequences are used only to decide which time ranges changed. Data is still
exported by time range and restored by `COPY DATABASE FROM`.

Incremental snapshots use `manifest.version = 3`. Importers that know version 3
read versions 1, 2 and 3. Older importers, and older exporters resuming a
snapshot, reject version 3 before any side effect.

# Motivation

A chunk is a half-open time range exported with
`COPY DATABASE ... WITH (START_TIME, END_TIME)`. Running `export-v2 create` on an
existing snapshot is a resume: it requires the same time range and chunk plan,
skips completed chunks, and returns immediately when the manifest is complete.
A later snapshot with a later range filters on the time index only.

Consider a chunk covering 01:00 to 02:00 that completed at 02:05. A row with
timestamp 01:30 that arrives at 03:00 is in no snapshot and will never be. The
lateness of such rows has no upper bound, so delaying the export or re-exporting
a fixed trailing window does not close the gap.

## Goals

- Every row that a scan of a source table returns, with a timestamp in the
  snapshot range, is contained in the snapshot after some later run, however
  late it was written. This holds under the assumptions stated in
  [What the argument assumes](#what-the-argument-assumes). It excludes a row
  that becomes readable again through a removal, and tables of other engines
  than Mito and Metric, as described under Non-goals.
- Each run extends the range to the run's end time. Besides the chunks of the
  added range, a run exports again only the tables and existing chunks whose
  time ranges were written since the previous run, at the granularity of SST
  file time ranges. The data a run exports therefore follows those writes, not
  the size of the snapshot. Table changes are the exception; see [Cost](#cost).
- A run does not lose data of a table that it has no reason to export again,
  even if that data has expired at the source or the table was dropped there.
- All Mito table types are covered: last-row and last-non-null tables,
  append-mode tables, and Metric tables in both layouts.
- No server change is required. The CLI keeps talking SQL over HTTP. What only
  a server change can guarantee is listed in
  [Decisions still requiring implementation review](#decisions-still-requiring-implementation-review).
- Once a first run has completed, the snapshot always holds the state of its
  last completed run. A later run that is in progress, is interrupted, or never
  finishes because the source is lost does not affect it.

## Non-goals

- Row-level change capture. See [Rationale and alternatives](#rationale-and-alternatives).
- Propagating removals. When a table is exported again for a chunk, its data in
  that chunk is rebuilt from what the source returns, so deletes visible at that
  time are reflected, and rows of that table that have expired there are lost
  from the snapshot. Nothing triggers that export when a removal leaves no file
  behind: TTL expiry, `TRUNCATE`, and a delete whose tombstone was flushed and
  compacted away between two runs such that no remaining file covers the deleted
  timestamps. A dropped table likewise stays in the snapshot with its data.
  A removal can also reveal a row: when a file that holds only delete tombstones
  is removed while the file with the deleted row remains, the row is readable
  again, and detection does not see it. Dropping a column and adding a column of
  the same name and type between two runs is likewise invisible to DDL
  comparison, so kept chunks still carry the dropped column's earlier values.
- Import idempotency. Import already inserts at least once: a retried task or a
  second import of the same snapshot duplicates rows in append-mode tables. This
  RFC neither fixes nor worsens that. An updated snapshot must be restored into
  a target that does not already hold the earlier data of its append-mode tables.
- A consistent point-in-time snapshot. Chunks are still exported by separate
  queries at different times.
- Detecting later changes to tables of other engines, such as external tables.
  They have no rows in `region_info`. A chunk that is exported for all tables
  includes them, but a later change to their data in an existing chunk is not
  found. Detection logs a warning that names each such table.

# Guide-level explanation

```bash
greptime cli data export-v2 create \
  --addr 127.0.0.1:4000 \
  --to s3://bucket/snapshots/prod \
  --start-time 2026-11-01T00:00:00Z \
  --chunk-time-window 1h \
  --incremental
```

The first run creates the snapshot and exports every chunk from `--start-time`
to the end of the range. Each later run of the same command:

1. extends the range to the new end and exports the chunks of the added range;
2. finds the existing chunks whose time range was written since the previous run
   and exports the tables that were written there again;
3. replaces each such chunk by a new one that holds the new data of those tables
   and the unchanged data of all others, and publishes all changes together when
   everything is exported.

Rules for the flags:

- `--incremental` requires `--start-time`, `--chunk-time-window`, and the
  default `greptime` catalog (custom `--catalog` values are rejected, because
  `information_schema.region_peers`, `region_info`, and `ssts_manifest` are
  registered only under `greptime` and `region_peers` enumerates only `greptime`
  schemas). `--start-time` and `--chunk-time-window` fix the chunk grid for the
  life of the snapshot; `--chunk-time-window` must be a positive whole number of
  seconds (at least `1s`, with no sub-second component). `--incremental` cannot
  be combined with `--schema-only`.
- `--end-time` is optional on every run and defaults to the current time of the
  CLI host. It must be later than `--start-time` and not earlier than the end of
  the previous run (or `pending.range_end` when resuming a pending run). A
  concrete `END_TIME` is always sent to the server. Rows with a timestamp at or
  after the end are exported by a later run, once the range reaches them.
- On later runs `--start-time`, `--chunk-time-window`, `--schemas`, `--format`
  and `--pack-metric-data` must match the snapshot or be omitted (`--format`
  defaults to `parquet` only when creating a new snapshot; omitting it on a
  later run inherits the snapshot's format). The set of schemas is fixed when
  the snapshot is created: a schema created later is not added, and a run fails
  if a schema of the snapshot no longer exists.
- `--force` deletes the snapshot and starts over, as today.
- Running `--incremental` against a snapshot that was created without it is
  rejected. Such a snapshot cannot be converted.

Before the first `COPY`, each run prints its plan: the number of chunks in the
added range, and the number of existing chunks to export again by reason (late
writes, a table definition change, a rename, or an `append_mode` change) with
the tables that cause it. For a dirty Metric physical region it names the
physical table. A run that extends its plan while it exports prints the
addition. The same numbers are reported when the run completes.

# Reference-level explanation

## Terms

- **Watermark** `W(r)`: for region `r`, the flushed sequence recorded by the
  previous completed run.
- **Known files** `K(r)`: the ids of the files of region `r` that the last run
  that listed files for `r` saw as visible to scans and that have a `NULL`
  sequence or a sequence above `W(r)`. That run or an earlier one exported their
  time ranges.
- **Dirty range**: a closed time range `[lo, hi]` that may contain rows not yet
  in the snapshot.
- **Open chunk**: the last chunk of the snapshot when its end is the end of the
  range and not a grid boundary.
- **Pending run**: a run whose plan is recorded in the manifest and that has not
  been published yet.
- **Publish**: the single manifest write that completes a run. It switches the
  snapshot to the chunks, the DDL and the watermarks of that run.
- **Carried over**: the data of a table in a replaced chunk is copied from the
  old chunk into the new one instead of being exported from the source.

## Overview

The figure shows one region. Each box is an SST file, placed horizontally by
the time range of its rows and vertically by its file sequence. The chunk grid
is one hour wide. The previous run ended at 03:00 and this run ends at 04:00.

![SST files of one region by time range and file sequence, and the chunks they fall into](sequence-and-chunks.svg)

- Files A, B and C have a sequence at or below `W(r)`. Their rows were exported
  by an earlier run.
- File E has a sequence above `W(r)`, so its time range is a dirty range. It
  lies in chunk 2. The table is exported again for that chunk in full, and the
  chunk is replaced.
- File D is also above `W(r)`. Its chunk belongs to the added range and is
  exported in any case.
- Chunks 1 and 3 intersect no dirty range. They are kept and not read.
- Rows in a memtable belong to no file yet. A later run finds them once they
  are flushed.
- When the run is published, `F(r)` is stored as the watermark of the next run.

A run performs these steps. [Detection](#detection) and
[Run lifecycle](#run-lifecycle-and-interruption) give the rules.

```mermaid
sequenceDiagram
    participant C as CLI
    participant S as Source database
    participant O as Snapshot storage

    C->>O: read manifest, with W(r) and the chunk list
    C->>S: region_info, giving F(r) and the leader node
    C->>S: ssts_manifest, giving the time range and sequence of each file
    C->>S: region_info again, to check the leader did not change
    C->>S: region_peers, for the regions of each table
    Note over C: dirty files = sequence above W(r) or NULL, and not in K(r)<br/>plan = added range + dirty tables of dirty chunks + incompatible DDL changes
    C->>O: merged schema files in a new schema directory
    C->>O: manifest, record the plan as pending
    loop until no planned chunk is left
        loop each planned chunk
            C->>S: COPY the planned tables with START_TIME and END_TIME
            S->>O: data files in a new chunk directory
            C->>O: copy the data of all other tables from the replaced chunk
            C->>O: manifest, record the chunk as exported in pending
        end
        C->>S: current definitions of all tables
        Note over C: on a change, extend the plan if kept data no longer fits<br/>and update the new schema files
    end
    C->>O: publish: one manifest write switches chunks, schema directory, range end and W(r)
    C->>O: delete replaced chunk directories and the old schema directory
```

## Server interfaces used

The CLI reads these existing tables through the default `greptime` catalog:

- `information_schema.region_info`: `region_id`, `table_id`, `region_group`,
  `region_sequence`, `state`, `role`, `flushed_sequence`, `region_options`,
  `node_id`.
- `information_schema.ssts_manifest`: `region_id`, `table_id`, `file_id`,
  `min_ts`, `max_ts`, `sequence`, `visible`, `node_id`.
- `information_schema.tables` and `information_schema.region_peers`, to resolve
  tables and their regions.

The `region_info` and `ssts_manifest` queries are restricted by `table_id`. For
`ssts_manifest` the datanodes use that predicate to skip the manifests of other
regions. `region_info` builds an entry for every open region on each datanode
and filters afterwards, so the CLI reads it for all tables in scope at once, not
once per table. `region_peers` has no `table_id` column and resolves the routes
of every table before it filters, so the CLI also reads it once for all tables.
It is served from the route cache of the frontend, which a route change
refreshes by a broadcast from the metasrv or, failing that, when the entry
expires, by default ten minutes after it was loaded. The CLI does not
filter on `sequence` in SQL, because it also needs the files whose sequence is
`NULL`. Listing reads in-memory manifest metadata and does no object-store IO.

Before modifying the snapshot, the CLI checks that these tables can be queried
on the source and fails otherwise.

## Regions in scope

For an ordinary table, the regions in scope are the regions of its table route,
read from `information_schema.region_peers` for that table.

A Metric logical table has no Mito region. Its `region_peers` rows combine the
logical table id with physical region numbers and must not be used as Mito
region ids. Because a Metric logical table's physical table always lives in the
same schema, and a dirty range of a physical table counts for all of its logical
tables, the CLI puts every Metric physical table of each snapshot schema in
scope directly (enumerated the same way as during schema export) instead of
resolving `on_physical_table` from logical tables. The Mito data region of each
physical table has the same table id and region sequence with
`region_group = 0`. Metadata regions are ignored. The data regions are taken
from the `region_peers` rows of the physical table.

## Detection

Detection is read-only. It runs these steps in order, each for all regions in
scope before the next one starts:

1. Read every region's leader row from `region_info`. Record `F(r)`, its
   `flushed_sequence` with `NULL` read as 0, and the reporting `node_id`.
2. List every region's files from `ssts_manifest`, one query per table, keeping
   only the rows reported by the region's leader node.
3. Read every region's leader row from `region_info` again.
4. Compute the dirty ranges of each region. A file is dirty when its `sequence`
   is greater than `W(r)` or `NULL`, and its `file_id` is not in `K(r)`. The
   dirty ranges are the `[min_ts, max_ts]` of the dirty files; a flushed file's
   manifest `[min_ts, max_ts]` covers every row written to it, including delete
   tombstones (both mixed with puts and in tombstone-only flushes). A region
   without a stored watermark has no `K(r)` either, so all of its files are
   dirty.

   A `NULL` bound is unbounded on that side.

The leader row is the single row of the region whose `role` starts with
`Leader`. Detection fails when:

- a region in scope has no leader row, or more than one, in step 1 or step 3;
- the `state` of that row is not `Leader(Writable)` in step 1 or step 3. This
  includes staging, editing, altering, truncating and downgrading states;
- the leader's `node_id` differs between step 1 and step 3;
- the `region_options` of that row name the `object_store` WAL provider. That
  WAL is experimental; see
  [Decisions still requiring implementation review](#decisions-still-requiring-implementation-review).

A failed detection changes nothing and can be retried.

A region that is closed or still reopening during step 2 returns no rows, which
looks the same as a region without files. A run therefore never advances a
region on an empty listing. When step 2 returns no file for a region from its
leader node, the run keeps the stored state of that region as it is: its
watermark, its known files, its recorded `append_mode` and its recorded table
name. A region without stored state stays without it. The next run then judges
every file against the same watermark and the same known files. A region that
really has no files, after a `TRUNCATE` for example, keeps its old watermark at
no cost, because every file it gets later has a sequence above it.

One case overrides this. When the recorded table name or the recorded
`append_mode` of a region differs from the current one, the stored state of the
region is discarded even if its listing is empty; see
[Tables that appear, disappear or change](#tables-that-appear-disappear-or-change).
Keeping it would let a later run find the old name or value again and treat the
files as exported.

For every other region, the new watermark is the `F(r)` of step 1, and the new
`K(r)` is the set of listed files with `visible = true` and a sequence that is
`NULL` or greater than that `F(r)`. `K(r)` is rebuilt from each listing, so a
file that is no longer listed leaves it.

`K(r)` matters for files that stay above the watermark. A flush of an empty
memtable does nothing, so the files admitted by a repartition stay above
`flushed_sequence` until the region is written and flushed again. Without `K(r)`
a table that is repartitioned and not written afterwards would be exported again
by every run.

Rows still in a memtable are not detected by this run. They are exported anyway
if their table is exported for that chunk for another reason; otherwise a later
run detects them after they are flushed. Running `ADMIN FLUSH_TABLE` before a
run shortens that delay but is not required for correctness.

## Why no write is missed

The argument rests on four properties of Mito:

1. When a flush starts, the mutable memtable is frozen and the committed
   sequence is captured in the same worker step. The flush records that value as
   `flushed_sequence` and installs the new files, the new `flushed_sequence` and
   the memtable removal in one version change. Every row in a memtable therefore
   has a sequence greater than `flushed_sequence`.
2. The sequence of a flushed file is the maximum sequence of its source. Any
   flush that happens after `F(r)` was read produces files with a sequence
   greater than `F(r)`.
3. The sequence of a compaction output is the maximum over its inputs, or `NULL`
   if any input is `NULL`, and the output always has a new `file_id`.
4. A file newly added by a region edit, including the files admitted when a
   repartition is applied, gets the sequence `last_sequence + 1`. The edit raises
   the committed sequence only, never `flushed_sequence`. The exception is a
   file that the region already holds at the shared level with a sequence: it
   keeps that sequence when it is imported again.

The sequence of a file therefore comes from one of three places:

```mermaid
flowchart LR
    write["write<br/>the row gets the next sequence"] --> mem["memtable<br/>every row is above flushed_sequence"]
    mem -- "flush (1) (2)" --> sst["SST file<br/>sequence = max of its source"]
    sst -- "compaction (3)" --> merged["SST file with a new file_id<br/>sequence = max of its inputs, or NULL"]
    edit["region edit (4)"] --> admitted["admitted file<br/>sequence = last_sequence + 1,<br/>kept for a shared file the region already has"]
```

Take a row that the snapshot does not contain. While it is in a memtable, it
waits for a flush. By (1) and (2) that flush writes a file whose sequence is
above every watermark stored so far, and the file is in no `K(r)` because no run
has listed it.

Once the row is in a file, take a run that lists the file. If the file is dirty,
its time range is exported after the listing, when the row is visible to the
scan. If it is not dirty, one of two things holds:

- Its sequence is at or below `W(r)`. By (2), (3) and (4) a file with such a
  sequence holds only rows that were in files when the previous run read its
  watermark. By induction that run or an earlier one exported them.
- It is in `K(r)`. An earlier run listed this file as visible to scans, and a
  file does not change once it is written. The file was dirty in that run, or
  already known to it. By induction that run or an earlier one exported its
  rows.

A dirty range is clipped to the range end. The part of a file at or after the
end is exported when the range reaches it, because the added range is always
planned and the end never moves back.

Reading the watermark before listing the files matters. A file flushed between
the two steps is listed in this run and has a sequence above the new watermark.
It becomes a known file if it was already visible to scans. Otherwise it is
dirty again in the next run. It is exported at least once.

A watermark is stored only by a run that listed files for the region. The
listing of a region is taken from one view of its manifest, so it is complete
whenever it is not empty. A run with an empty listing keeps the stored state of
the region or discards it, and the next run compares the files with the older
watermark and the older known files, or with none. File ids are not reused, so
this can make more files dirty but cannot hide one.

The watermark must be `flushed_sequence`, not the largest file sequence. By (4),
an admitted file can carry a sequence above rows that are still in a memtable.

### What the argument assumes

The argument assumes that an export scan that succeeds returns the rows of
every listed file as the table holds them, for every scan of a run, including
the scans of a pending run that is resumed later. The CLI cannot verify this
over SQL. Plain Export V2 relies on the same assumption, where a violation gives
one incomplete snapshot. Here a missed row stays missed until its table is
exported again for that chunk for another reason, because its file is at or
below the watermark, or known, from then on. Two things are known to break the
assumption:

- **A scan answered by an older copy of a region.** Detection asks every
  registered datanode, but the export scan is routed by the route cache of the
  frontend. A frontend with a stale cache can send the scan to a node that lost
  the region's leadership and still has the region open, to a follower that has
  not caught up, or to the regions of a route from before a split. The CLI
  cannot see which node answered a scan.
- **A table that changes while a run exports it.** The regions of a table are
  scanned separately. A repartition that takes effect between two of those
  scans can move a row from a region that is scanned later to one that was
  already scanned, so that neither returns it, or the other way round, so that
  both do. A scan of a region that a merge removes can still succeed until the
  node drops the region. A rename during the run exports rows under a name they
  do not belong to. Tables in scope must not be repartitioned or renamed while
  a run is in progress.

A row that a repartition made the export miss is exported by a later run only
if a dirty file covers its chunk. The files of a region that is new are dirty,
and so is a file that a region newly admits and does not know. A file that the
region already knows is not, whatever its sequence. Whether the row is repaired
therefore depends on where its file ended up.

A snapshot with a missed row that no later run repairs can only be repaired by
creating it again with `--force`, which deletes it first.

## Cases that need care

| Case | Handling |
| --- | --- |
| A datanode's registration expired and its regions are absent from the result | If it held the leader, the region has no leader row and detection fails |
| Follower rows for the same region | Only rows from the leader's node are used |
| The region is closed or reopening while its files are listed | The listing is empty, so the watermark does not move and a later run finds the files |
| `min_ts` or `max_ts` is `NULL` (the value does not fit in nanoseconds) | Unbounded on that side |
| A file above the watermark, or with a `NULL` sequence, that is listed but not yet visible to scans | Not added to `K(r)`, so it stays dirty in the next run |
| Files admitted by a region edit into a region that is not flushed afterwards | They stay above the watermark and are in `K(r)` after the first run that lists them as visible |
| A node that lost the region still has it open and answers scans from its older state | Not detected; see [What the argument assumes](#what-the-argument-assumes) |
| A table is repartitioned or renamed while a run exports it | Not detected; it must not happen during a run |
| A table is created or altered, or is dropped and created again, while a run exports it | The DDL of the run follows the current definition before the run is published, and data that no longer fits it is exported again in the same run |
| The source is lost, or the run is interrupted, before the run is published | The snapshot stays in the state of the last completed run |
| The `append_mode` of a table changes | The region is treated as having no watermark and no known files |
| A table drops a column | Kept files stay importable. The dropped name is recorded |
| A column is added under a recorded dropped name, a column is retyped, or the table changes engine or role or is recreated incompatibly | The table is exported again for every existing chunk that holds its data |
| Rows of a table have expired or the table was dropped at the source, and its chunk is replaced because of another table | Its data is carried over from the replaced chunk |
| Staging files listed with `visible = false` | Counted like any other file; the files admitted later get a sequence above the watermark |
| Files written before `FileMeta.sequence` existed (releases before v0.12.0) | Dirty once; each compaction that includes one produces a new `NULL` file that is dirty once |
| Repartition creates regions | No watermark, so all of their files are dirty |
| Repartition reuses a region id | Newly admitted files carry a sequence above the watermark |
| The region is not `Leader(Writable)` on the same node at both reads of detection | Detection fails and is retried |

## Tables that appear, disappear or change

Kept chunks and carried-over data come from earlier runs, so the DDL of the
snapshot must keep describing every table that any chunk holds. The rule is that
the DDL only grows: each run writes the current definition of every table that
exists, and keeps the last exported definition of every table that no longer
does, unless that retained definition can no longer be created beside the live
definitions (for example, when a live `VIEW` reuses a dropped table's name, or
transitively when a retained Metric logical table references a dropped physical
table whose name is now used by an ordinary table or view). In such a conflict,
the run omits the conflicting definitions from the merged DDL and replaces every
existing `Completed` chunk that holds data of those tables by one without it.
The CLI merges by table name, parsing the previous DDL files the way the
importer does, and emits each schema's DDL strictly in dependency order:
`CREATE DATABASE`, all Metric physical tables (live and retained dropped), all
other base tables (live and retained dropped), and latest views. Views hold no
data and are taken from the latest run only.

A definition change is **compatible** when data exported under the old
definition still imports correctly under the new one:

- the table's `ENGINE` and role (ordinary table, Metric logical table, or Metric
  physical table) and the name of its `TIME INDEX` column are unchanged;
- every column that both definitions have keeps its data type and has not
  tightened from nullable to `NOT NULL`;
- every new column is nullable or has a `DEFAULT` (including new `PRIMARY KEY` /
  Metric tag columns), and its name is not a recorded dropped column of the
  table.

Columns may be missing from the new definition. Import matches columns by name
and ignores a file column that the table lacks. A dropped column is a problem
only when its name is used again, because old files would then fill the new
column with the old values or fail to import. The incremental state therefore
records the dropped column names of each table, and adding a column under such a
name is an incompatible change. The record of a name is removed when the run
that exports the table again for all chunks is published.

After an incompatible change, the run exports the table again for every existing
`Completed` chunk that holds its data. Other tables of those chunks are carried
over.

The incremental state records, for each region of an ordinary table, the schema
and table name it was exported under.

- **Created table.** Its regions have no watermark, so every file of the table
  is dirty and the chunks that hold its data are exported. Chunks that are kept
  have no file for it, which is valid: it had no data there.
- **Table created or altered during a run.** `COPY` reads the definition of a
  table when it runs, and `COPY DATABASE` also enumerates the tables of the
  schema then. A chunk can therefore hold a table that was created, or data
  written under a definition that changed, after the DDL of the run was staged.
  Most often a Metric logical table gained a label. When every planned chunk is
  exported, the CLI reads the current definitions and compares them with the
  staged DDL:
  - A table that the staged DDL lacks is added. Its regions were not in scope
    for the run, so the next run finds them without a watermark and exports all
    of their files. If the table has been dropped by then, each chunk that holds
    a file of it is written again without that file, from its earlier export.
  - After a compatible change, the staged DDL takes the current definition.
    Data exported before it stays importable.
  - After an incompatible change, the plan is extended and the staged DDL then
    takes the current definition. The table is exported again for every chunk
    that holds its data: existing chunks and chunks that this run has exported.
  - `COPY DATABASE` skips a table that was dropped after the CLI read the
    definitions. If the replaced chunk holds data of the table, the chunk is
    exported again and carries that data over.
  - If a table has been dropped before it could be exported again after an
    incompatible change, its old data no longer fits the staged DDL and cannot
    be replaced. The CLI discards the pending run and plans a new one, which
    treats the table as dropped. The snapshot is not affected.

  The CLI then exports the chunks that were added to the plan and compares again,
  until no planned chunk is left. A resumed run also compares before it exports
  anything. The CLI first writes the extended plan and newly dropped column names
  to `pending` and then the staged schema files. If it is interrupted in between,
  the resumed run compares with the older schema files and finds the changes
  again. A run is published only when no planned chunk is left, so the DDL and
  the chunks of a published snapshot always fit together. A definition that
  changes twice between two comparisons, during a run or between two runs, can
  hide the first change; the CLI does not detect that.
- **Dropped table.** Its definition stays in the DDL and its data stays in the
  snapshot. A chunk that is replaced because of another table carries it over.
- **Renamed table.** A rename keeps the table id and region ids, but the
  recorded name no longer matches, so the regions are treated as having no
  watermark and no known files, and the whole history is exported under the new
  name. The old name stays as a dropped table, with the data it had. A Metric
  physical table owns no chunk files, so its recorded name is not compared; a
  Metric logical table cannot be renamed.
- **Changed `append_mode`.** `ALTER TABLE ... SET 'append_mode' = 'true'`, the
  only direction allowed, makes rows readable that deduplication hid before,
  and no existing file changes. It is the only option settable by `ALTER TABLE`
  that changes which rows a scan returns. The incremental state records the
  `append_mode` of each region, read from `region_options`. When it differs from
  the current value, the region is treated as having no watermark and no known
  files.
- **Changed partitioning.** A repartition between two runs needs no rule of its
  own. New regions have no watermark. In a region that is reused, newly admitted
  files are above the watermark, and a shared file that the region already had
  with a sequence holds rows that were exported for the table before. For a
  repartition while a run exports, see
  [What the argument assumes](#what-the-argument-assumes).
- **Table dropped and created again under the same name.** The new table has
  new region ids and no watermark. When the change from the previous definition
  is compatible, chunks for which the table is not exported again still hold
  rows of the old table under that name, which is a removal that is not
  propagated. Otherwise, for example when an ordinary or logical table is
  recreated as a Metric physical table, or with a new `NOT NULL` column without
  a `DEFAULT`, an incompatible shared column type, or a renamed `TIME INDEX`
  column, the rule for incompatible changes applies. A table that became a
  Metric physical table has no data files of its own, so its old data is left
  out of the new chunks.
- **Column changes.** During detection, the CLI compares the current DDL of each
  existing table with its DDL in the snapshot and applies the rules above.
  `ADD COLUMN` (nullable or with a `DEFAULT`) and `DROP COLUMN` are compatible
  and export nothing again. `MODIFY COLUMN` is treated as incompatible even
  where import could cast the old values. To find the chunks that hold data of a
  table, the CLI uses the `files` of each `Completed` chunk in the default
  layout, mapping a file path back to a table name the way `COPY DATABASE FROM`
  does: percent-decoding the basename on remote object-store schemes, keeping
  the literal basename on `file://`, and stripping the known format suffix. In
  the packed layout it uses the pack index.

## Planning a run

The chunk grid is `start + n * window`. Chunks are half-open `[a, b)`. A chunk
intersects a dirty range `[lo, hi]` when `lo < b` and `hi >= a`. Dirty ranges
are clipped to `[start, E)`.

A run with range end `E` and previous end `E0` plans:

- the open chunk `[g, E0)`, if there is one, replaced by `[g, min(g + window, E))`
  for all tables;
- every grid chunk from the first boundary at or after `E0` up to `E`, the last
  one clamped to `E`, for all tables;
- every other existing chunk that intersects a dirty range, for the tables with
  such a range there;
- every existing `Completed` chunk that holds data of a table whose definition
  changed incompatibly, for that table;
- every existing `Completed` chunk that holds data of a table whose retained
  definition was omitted because of a conflict, to leave that data out.

With `E == E0` the first two items do not apply, and an open chunk is treated
in the third item like every other existing chunk. The first run has no previous
end, so every chunk of `[start, E)` is planned. Chunk time ranges stay
contiguous and non-overlapping after every replacement.

The plan records which tables are exported for each chunk. A dirty range of a
Metric physical table counts for all logical tables on it. A chunk that is
planned for several reasons is exported once, for the union of their tables. A
table that the replaced chunk holds and that is not exported for it is carried
over, unless the plan leaves its data out. This includes every table that no
longer exists at the source, also in the open chunk and when the table is
dropped after planning.

## Replacing a chunk

A replaced chunk gets a new chunk id, and its successor is written to its own
directory, `data/<schema>/<new_id>/`. Ids come from a counter stored in the
manifest and are never reused. A planned chunk gets its id when it enters the
plan. A packed export keeps writing the objects it has started after the request
is dropped, so an attempt must not write into the directory of an earlier one. A
resumed run therefore gives every chunk that is not recorded as exported a new
id, in one manifest write before it exports any, and a retry of a failed export
takes a new id the same way.

The new directory of a schema is filled as follows:

- **No data is carried over**: one `COPY DATABASE`, as today. This is the case
  for the chunks of the added range.
- **Default layout**: the exported tables are written by one `COPY TABLE` each,
  with `START_TIME` and `END_TIME` and the file name that `COPY DATABASE` gives
  the table, or by one `COPY DATABASE` when every table that exists is exported.
  The files of all other tables are copied from the replaced chunk.
- **Packed layout**: no SQL exports a subset of the tables into packs, so the
  whole schema is exported into a directory with an id of its own. Each table is
  an independent byte range of an object. The CLI writes the new chunk from the
  ranges of the exported tables in that directory and the ranges of the
  carried-over tables in the replaced chunk, with one pack index, and then
  deletes that directory.
- **No table is exported**: the files of the schema are copied as they are.

In the default layout the new chunk is `Completed` when it holds any data file,
or `Skipped` when it holds none (for Parquet, `COPY DATABASE TO` writes a
zero-row file for every base table, so a chunk is `Skipped` only when no base
table exists; for CSV/JSON, a table without rows may have no file). In the
packed layout it is always `Completed`, because a pack index with zero-row
streams is always written.

An exported chunk is recorded in `pending`. The snapshot keeps the replaced
chunk until the run is published, and the directory of the replaced chunk is
deleted after that. A reader therefore sees either the state before the run or
the state after it, never a mixture of chunks or a DDL that does not match them.

This relies on rewrites of the manifest being atomic. A single `PUT` is atomic
on the supported object stores. The local file backend currently writes in
place; for incremental snapshots it must write to a temporary file and rename.

Chunk ids stop being contiguous and stop following time order. Import schedules
tasks by chunk id and does not depend on either.

The storage layer needs operations it does not have today: delete all objects
under a chunk prefix regardless of file names, list the chunk directories of a
schema, and copy an object. The first two delete the directories of replaced
chunks and of interrupted attempts.

## Manifest

Incremental snapshots use `manifest.version = 3`. `data_layout` is absent for
the default layout and `metric-parquet-packs` for the packed layout. The
existing rule that a required decoding or integrity feature must change the
manifest version applies: version 3 changes how the packed index is checked
against the DDL and where the schema files are, and it carries state that a tool
must not drop when it rewrites the manifest.

| Tool and snapshot | Behavior |
| --- | --- |
| New tool, version 1 or 2 | Unchanged |
| New importer, version 3 | Import with the rules in [Import](#import) |
| Older importer, or older `export-v2 create` without `--force`, version 3 | Reject the unsupported version before DDL, data writes or resume cleanup |
| Older `export-v2 create --force` and `export-v2 delete`, version 3 | Delete the snapshot, as they do for any version |

Code that keys off the version today must change with it: `validate_layout`
gains the two version-3 layouts and applies the version-2 structural checks to
them. Until the first run is published, `chunks` is empty and `time_range.end`
and `schema_id` are absent, which is valid only while `incremental.pending` is
present. `from_json` requires the `chunks` and `files` arrays for version 3 too,
and `is_packed()` must test `data_layout`, since version no longer implies the
layout. `is_complete()` is true for a version-3 snapshot once a run has been
published, and `export-v2 list` shows a pending run next to it. For version-3
snapshots the resume validation against a freshly generated chunk plan and the
early return on a complete manifest are replaced by the rules of this RFC.

```json
{
  "version": 3,
  "time_range": { "start": "2026-11-01T00:00:00Z", "end": "2026-11-26T10:00:00Z" },
  "schema_id": 41,
  "chunks": [ "..." ],
  "incremental": {
    "chunk_time_window_secs": 3600,
    "next_chunk_id": 614,
    "regions": {
      "4398046511104": {
        "schema": "public",
        "table": "app_logs",
        "flushed_sequence": 18234,
        "append_mode": true,
        "known_files": []
      }
    },
    "dropped_columns": { "public": { "cpu": ["usage_steal"] } },
    "pending": {
      "range_end": "2026-11-26T11:00:00Z",
      "schema_id": 42,
      "regions": { "...": "same shape as above, the state to publish" },
      "dropped_columns": { "...": "same shape as above, the state to publish" },
      "chunks": [
        {
          "id": 612,
          "time_range": { "start": "...", "end": "..." },
          "replaces": [588],
          "carry_over_from": 588,
          "tables": { "public": ["cpu"] },
          "status": "completed",
          "files": [ "..." ]
        },
        { "id": 613, "time_range": { "start": "...", "end": "..." }, "replaces": [] }
      ]
    }
  }
}
```

`chunks` is the published chunk list and only ever contains `Completed` and
`Skipped` chunks. The schema files of a version-3 snapshot are in
`schema/<schema_id>/`, with the same names as before below it. `schema_id` grows
by one with each run. `regions` is keyed by region id; `schema` and `table` are
recorded for regions of ordinary tables. `dropped_columns` holds the recorded
dropped column names by schema and table.

`pending` holds what the run will publish and is `null` between runs.
`pending.regions` holds the state of every region in scope. For a region whose
listing was empty that is its unchanged entry, or no entry when it had none or
when its recorded name or `append_mode` no longer matches. `pending.chunks`
holds the planned chunks: `tables` lists the tables to export and is absent when
all are exported, and a Metric physical table stands for all logical tables on
it. `carry_over_from` is the chunk whose data is carried over: the replaced
chunk, or an earlier export of the same chunk by this run. `status` and `files`
are present once the chunk is exported. The `id` of a chunk that is not exported
yet is the id of its latest export attempt.

## Run lifecycle and interruption

1. Read the manifest and validate the CLI flags against it. If `pending` is
   present and an explicit `--end-time` is earlier than `pending.range_end`,
   fail before modifying the snapshot. Delete the chunk and schema directories
   that neither the published state nor `pending` refers to. They are left over
   from an interrupted run or cleanup. If `pending` is present, continue at step
   4 with the recorded plan and ignore `--end-time`.
2. Run detection and planning, including fetching the current table DDLs and
   comparing them with the published schema files. Write the merged schema files
   (`schemas.json` and `ddl/<schema>.sql`) to `schema/<schema_id + 1>/`.
3. Write `pending` and the advanced `next_chunk_id` in one manifest write, and
   print the plan.
4. For each planned chunk that is not recorded as exported: export and carry
   over its tables under the rules of [Replacing a chunk](#replacing-a-chunk),
   then record the chunk as exported in `pending`. Chunks may be exported
   concurrently under `--chunk-parallelism`; manifest writes are serialized.
   Then compare the table definitions as described in
   [Tables that appear, disappear or change](#tables-that-appear-disappear-or-change),
   and repeat this step if that added chunks to the plan.
5. When no planned chunk is left, publish the run in one manifest write: replace
   the chunks, set `schema_id`, the range end, `regions` and `dropped_columns`,
   drop the entries of regions that are no longer in scope, and clear `pending`.
6. Delete the directories of the replaced chunks and of the previous schema
   files.

After finishing a pending run, the same invocation starts a new run. The first
run follows the same steps from an empty published state.

A plan extension in step 4 can name a chunk that this run has already exported.
That chunk returns to the plan under a new id for the affected tables, and its
other tables are carried over from the earlier export. The directory of the
earlier export is deleted after the run is published.

A run interrupted before step 3 leaves at most a stray schema directory. A run
interrupted later is finished by the next invocation without detecting again.
The plan, the staged schema files, the exported chunks, and the recorded state
are used as they are, which rests on the assumption in
[What the argument assumes](#what-the-argument-assumes). A run is in progress
until step 5, so a long interruption extends the time in which tables must not
be repartitioned or renamed.

Until step 5 the snapshot holds the state of the last completed run. It can be
imported in that state while a run is pending, and also if the source is lost
and the run can never finish. The data that a pending run has exported is not
available to import before step 5. `import-v2` rejects a snapshot whose first
run has not completed.

The rule that one snapshot path belongs to one export task at a time still
applies. `export-v2 verify` checks the published state. It reports a pending run
as a notice, recognizes the directories that belong to it, and fails when no run
has been published.

## Packed Metric layout

Packed export honors `START_TIME` and `END_TIME`, and a replaced chunk is
written to a new directory with its own pack index, so the rules for file paths
and for the index covering its objects hold unchanged.

Detection works per physical data region. A late row in any logical table makes
the range dirty for every logical table on that physical table.

Version 2 requires the table set of every chunk's pack index to equal the table
set of the DDL. Across runs that cannot hold: a kept chunk lacks the tables
created after it was written, and a chunk of the added range lacks the tables
dropped before it was written. Version 3 requires a subset instead; see below.
No published chunk can list a table that the published DDL lacks: the DDL drops
a retained table only when every chunk holding its data is replaced in the same
run.

## Import

Version-3 snapshots are imported like their layout's earlier version, with these
differences:

- In the packed layout, the table set of a chunk's pack index must be a subset
  of the table set of the DDL. A table of the DDL that is not in the index has
  no data in that chunk. An index that names a table the DDL lacks is still
  rejected, and the index is still validated against its own objects. An index
  that wrongly omits a table is no longer caught by this check.
- The schema files are read from `schema/<schema_id>/`.
- A snapshot whose first run has not completed is rejected instead of silently
  running DDL only. A later pending run is ignored.
- The importer reads the manifest again when data import finishes — before
  deleting the import state file, while still holding its lock — and fails if
  any chunk id the import read is no longer listed in `chunks`; `incremental`,
  `updated_at`, and newly appended chunks are ignored. Because a chunk directory
  is deleted only after the manifest removes its id, and committed chunk ids are
  immutable and never reused, this catches a chunk deleted by a concurrent
  export run (which would otherwise list as empty on object stores and complete
  with no rows) without failing when a run only appends new chunks. The check
  only reports the problem. The target then holds a mixture of two snapshot
  states and must be discarded together with the import state file.
- An import that was interrupted before the snapshot was updated cannot be
  resumed against the updated snapshot, because the set of chunk ids differs.

Importing an updated snapshot into a target that already imported an earlier
state of it inserts the replaced chunks again. Tables with last-row or
last-non-null semantics converge. Append-mode tables get duplicate rows, as they
do today when the same snapshot is imported twice.

# Cost

- **A single late row.** Until compaction, the dirty range is the time span of
  the flushed file that holds the row. Flush writes files per memtable time
  partition, which is one compaction window wide, or one day before a window is
  known. A late row that falls into the same partition as current rows shares
  a file with them, and every chunk between the late row and the newest row in
  that partition is dirty. A late row in an older partition is flushed into a
  file of its own, and only the chunks that file spans are dirty.
- **After compaction.** The dirty range is the time range of the output file,
  which spans all of its inputs. That is normally one compaction window, but it
  reaches further back when an input file carries older rows, since a file is
  assigned to a window by its latest timestamp.
- **In-order ingestion.** Files flushed since the previous run have sequences
  above the watermark, so every run exports the chunks they span again, which
  are normally those of the active compaction window. Compaction of files that
  are all below the watermark does not make anything dirty.
- **Chunk width.** The CLI does not enforce a relation between
  `--chunk-time-window` and the compaction window: the compaction window is per
  region, may be unset until the first compaction, and differs between tables of
  one schema. A chunk width at least as large as the compaction window of the
  largest tables keeps the number of chunks exported per run small. The per-run
  report makes a poor choice visible.
- **Carried-over data.** A dirty range of one table replaces the chunk for every
  schema of the snapshot. The data of the tables that are not exported again is
  copied inside the snapshot storage and not read from the source. In the packed
  layout the CLI reads and writes that data itself, and the source scans the
  whole schema that holds an exported table.
- **Storage during a run.** Replaced chunks are deleted only after the run is
  published. Until then the snapshot needs additional space for the new version
  of every replaced chunk, including carried-over data. A change that replaces
  every chunk needs about twice the space of the snapshot.
- **Table changes.** After a rename or a change of `append_mode`, every file of
  the table is dirty, and the table is exported again for every chunk that holds
  its data. After a repartition the same holds for the newly admitted files.
  `ADD COLUMN` (nullable or with a `DEFAULT`) and `DROP COLUMN` export nothing
  again. `MODIFY COLUMN`, adding a column under a dropped name, an engine or
  role change, and an incompatible drop-and-recreate export the table again for
  every existing `Completed` chunk that holds its data. For Parquet, where every
  chunk written after a table's creation contains a file or stream entry for it,
  these are all chunks since the table was created.
- **Known files.** `K(r)` is stored in the manifest, one file id per entry. It
  is normally empty or holds the few files flushed while a run was listing.
  After a repartition it can hold every file of the affected regions, until a
  flush raises the watermark above them or compaction replaces them. Files with
  a `NULL` sequence stay in it until compaction replaces them.
- **Queries.** Two `region_info` reads and one `region_peers` read for the whole
  run, and one `ssts_manifest` read per table. `region_info` is evaluated on
  every datanode for all of its open regions, and `region_peers` resolves the
  routes of every table of the catalog. In the default layout, a chunk for which
  only some tables of a schema are exported takes one `COPY TABLE` request per
  table instead of one `COPY DATABASE` request.

A prototype measured these costs on a local standalone instance, a debug build
of `main` at `8aeb7ed4e2`. It wrote one table with one region and five series,
one row per series per minute, flushed four times per hour, ran an incremental
run every 30 minutes, and used 30-minute chunks. After every run it compared the
snapshot with a full scan, and no run missed a row. The table counts the
existing chunks exported again, not the added range, and their rows as a share
of all rows written.

| Case | Compaction window | Exported again |
| --- | --- | --- |
| In-order writes for 12 hours | 2h | 12 chunks, 50% |
| In-order writes for 30 hours | 1d | 60 chunks, 100% |
| In-order writes for 16 hours, three late rows and one overwrite after hour 8 | 2h | 18 chunks, 56% |
| In-order writes for 8 hours, then `ADMIN compact_table` with a one-day strict window and no writes | 2h | 8 chunks, 50% |
| In-order writes for 9 hours, late rows left in the memtable across a restart | 2h | 20 chunks, 111% |

In-order writes cost one chunk per hour. Each hourly compaction merges the two
files that the previous run exported with two new ones, and the output has a
sequence above the watermark. With the one-day window, one merge of the
window's L1 files that included a new file exported the 31 chunks of the day so
far again. The late rows cost two chunks in the run after their flush. The
compaction that later merged the late files with their windows produced files
at or below the watermark and cost nothing, and so did the manual compaction.
Neither a graceful nor a killed restart flushed the memtable. The late rows
were missing until the first run after the next flush. By then compaction had
merged them with their windows, so that run exported both two-hour windows
again.

# Drawbacks

- A snapshot is no longer immutable after creation. The export/import V2 RFC
  states that snapshot content never changes and that successful chunks are
  never exported again; both statements stop holding for incremental snapshots.
- Released tools cannot read an incremental snapshot.
- The amount exported again depends on compaction, which the user does not
  control directly.
- Removals are not propagated, so a restored table can contain rows that the
  source has since expired or truncated, and a restore re-creates tables that
  were dropped at the source.
- Expired rows are not kept reliably either. When a late write or an
  incompatible change causes a table to be exported again for a chunk, the rows
  of that table that have expired at the source are lost from that chunk.
- A run needs additional storage until it is published, and a long run makes
  none of its data available for import before that.

# Rationale and alternatives

## Export rows by sequence

Exporting the rows with a sequence in `(W, H]` would move only new rows. It is
not available for ordinary tables. Flush overwrites row sequences with the
maximum sequence of each flushed source, except for last-non-null tables, and
the engine refuses an exact sequence range unless the region has
`preserve_row_sequence`, which is valid only together with `append_mode` and is
off by default. No ingestion path enables it, including the log and trace tables
that are append-mode by default. On a table that had data before the option was
enabled, a late file compacted with an older file yields an output the engine no
longer trusts, which is the case this RFC is about. Deletes, TTL and `TRUNCATE`
are invisible to such a scan, a sequence is meaningful only inside one region,
and the watermark cannot be returned to an HTTP SQL client today.

## Detect new files by id

A run could store the ids of all visible files and treat every listed file that
it has not seen as dirty. That needs no sequence, no `region_info` read and none
of the watermark rules. Compaction gives every output a new id, so a file that
compaction rewrote without new rows is dirty as well. In the prototype described
under [Cost](#cost), this rule exported 26 chunks again instead of 18 in the
late-write case, because the merge of the late files with their windows ran
after the run that detected them. With the one-day window it exported 108
instead of 60. When the day ended, its nine L1 files were merged, and the whole
day was exported once more. After the manual compaction, with no writes, it
exported every chunk again. Its cost follows the compaction policy, not the
writes.

## Delay the export or re-export a trailing window

Both are simple and need no detection, but they only bound lateness. They do not
help when lateness is unbounded.

## Detect dirty ranges on the server

Mito could compute the changed time ranges from its manifest, report removals,
and answer consistently without the checks in [Detection](#detection). That is a
larger change. The SQL-based detection is sufficient for writes under the
assumptions in [What the argument assumes](#what-the-argument-assumes), and can
be replaced by a server interface later without changing the snapshot format.

## Keep manifest version 1 or 2 and add an optional field

Readers ignore unknown manifest fields, so the chunk list alone would be
readable by released importers. It is not safe. A released exporter that resumes
an interrupted first run rewrites the manifest without the field and loses the
incremental state, and the packed layout needs a different index check.

## Overwrite a chunk in place

Overwriting files leaves files of dropped tables behind, and in the packed
layout a completed chunk would have to be emptied before it is rewritten. An
interrupted run would leave a chunk that is neither the old nor the new one.

## Publish each chunk when it is exported

This needs no additional storage beyond one chunk per concurrent export and
makes new data available earlier. But the snapshot has one DDL, so an
incompatible change leaves the chunks on one side of the switch unimportable
until the run has replaced all of them. If the source is lost in between, the
snapshot cannot be restored, which is the moment it is needed.

## Export a replaced chunk again for all tables

This needs no per-table plan and no copying. But a late row or a definition
change in one table would remove the data of every other table that has expired
or was dropped at the source since the chunk was exported. In a shared database
it would also turn a change to one table into a new export of all of them.

# Decisions still requiring implementation review

1. **Pending WAL tails.** Tail replay publishes files with sequences that can be
   at or below a stored watermark. They are the only such files: a file written
   later by a flush, a compaction or a region edit, on the same leader or on a
   later one, has a sequence above the watermark or holds only rows that were
   already exported. A region can have pending tails after it moves to another
   datanode with the experimental object store WAL
   ([#10641](https://github.com/GreptimeTeam/greptimedb/pull/10641)), and
   `region_info` does not report them. Detection therefore fails for every
   region that uses that WAL. Supporting it needs `region_info` to report
   pending tails, so that detection fails only while a region has them.
2. **Scans answered by an older copy of a region.** The first assumption in
   [What the argument assumes](#what-the-argument-assumes) can only be enforced
   by the server, for example by a datanode that rejects a scan for a region it
   does not lead unless the request asks for a follower read. The CLI cannot
   detect an old leader that still has the region open, a follower peer that
   has not caught up, or a route from before a split. See
   [#10719](https://github.com/GreptimeTeam/greptimedb/issues/10719).
3. **Tables that change during a run.** The CLI cannot detect a repartition or
   a rename while a run exports. No datanode reports the partition rule of a
   region over SQL, and `information_schema.partitions` is served from the
   route cache of the frontend. A counter in `region_info` that advances
   whenever a region installs a new partition rule, compared before detection
   and after the last scan, would let a run detect a repartition. A rename
   leaves no trace on the regions at all.
4. **Partial exports in the packed layout.** Exporting a few tables scans the
   whole schema. A pack index can already refer to a standalone Parquet object
   for one table, so `COPY TABLE` could produce such objects for a few exported
   tables without a server change. Whether its output is accepted by the packed
   import needs to be tested.

# Acceptance

- A late write into a completed chunk is exported by the next run that lists
  its file, whether or not it was compacted with older files in between. While
  it is still in a memtable, it is exported only if its table is exported for
  that chunk for another reason.
- The same for an append-mode table, a last-non-null table, and a Metric logical
  table in the default and the packed layout.
- A late delete is reflected when its tombstone file is still present at the
  next run, both when rows remain in the range and when none do.
- A write during repartition staging, flushed after the staging manifest is
  applied, is exported.
- A table that is repartitioned and not written afterwards is not exported
  again by every run.
- A table whose `append_mode` changes between two runs is exported again,
  including the rows that deduplication hid before.
- A region whose table was renamed loses its stored state even when its listing
  is empty.
- Detection fails without changing the snapshot when a region in scope has no
  leader row, when its leader changes between the two reads, and when it uses
  the object store WAL.
- A region whose listing is empty keeps its stored watermark while its recorded
  name and `append_mode` match, and a file that was flushed before that run is
  exported by the next run that lists it. A truncated region is exported
  correctly after it is written again.
- A table created, dropped, renamed, and dropped and created again between runs
  each leaves a snapshot that imports successfully and contains the expected
  tables, in both layouts. The same for a created and a dropped Metric logical
  table.
- Adding a nullable or `DEFAULT` column (including a `PRIMARY KEY` / Metric tag
  column with a `DEFAULT`) or dropping a column between runs exports nothing
  again, and the snapshot imports, in both layouts. Adding a column under a name
  that an earlier run recorded as dropped, modifying a column type, recreating a
  table with incompatible columns or as a Metric physical table, or reusing a
  dropped table's name with a `VIEW` replaces the chunks that hold data of the
  table, and the snapshot imports.
- When one table is exported again for a chunk, the data of the other tables in
  that chunk is unchanged, including tables whose rows have expired and tables
  that were dropped at the source, in both layouts. In the default layout the
  source receives no `COPY` for those tables.
- The plan with its reasons and tables is printed before the first `COPY`.
- A run interrupted at any point before it is published leaves a snapshot that
  imports and equals the state of the last completed run, also after an
  incompatible change between the runs or during the run. The next invocation
  completes the run. `import-v2` and `verify` reject a snapshot whose first run
  has not completed.
- A run interrupted between publishing and the deletion of replaced directories
  leaves the new state importable, and the next invocation deletes them.
- A resumed run and a retried chunk export write only into chunk directories
  that no earlier attempt used.
- A table created while a run exports, including while the run is pending, is
  in the published DDL if a chunk holds its data, in both layouts, and the next
  run exports its files again.
- A column added, dropped or retyped, and a table dropped and created again
  incompatibly, while a run exports, including a Metric tag column, leave a
  published snapshot whose chunks all import, in both layouts.
- A fresh import of an updated snapshot equals the source for the exported
  range, when all rows were flushed before the run, the source did not change
  during it, and nothing was removed.
- An import fails when any chunk id it read is removed from the manifest while
  it runs, and succeeds when a concurrent run only appends new chunks.
- Version-1 and version-2 snapshots behave as before. A released importer and a
  released `export-v2 create` without `--force` reject a version-3 snapshot
  before any side effect.

# Future possibilities

- A server interface that reports changed time ranges together with removals.
- An idempotent import for append-mode tables, which would also allow applying
  an updated snapshot to a target that holds its earlier state.
- Target-side preflight checks in `import-v2 --dry-run` reporting whether
  existing target tables already contain data and how their schemas differ from
  the snapshot ([#11117](https://github.com/GreptimeTeam/greptimedb/issues/11117)),
  helping verify the append-mode restore precondition across all manifest
  versions.
- Deferred deletion of replaced chunks — either through manifest-tracked retired
  chunks with an explicit CLI prune command (under a later manifest version), or
  by delegating file lifecycle to a downstream table format such as Iceberg when
  that integration is designed.
