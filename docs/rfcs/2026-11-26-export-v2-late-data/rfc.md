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
ranges that were written since the previous run and exports the chunks that
intersect them again, in full, replacing the old chunks. Detection uses the
per-region flushed sequence and the SST file metadata that the server already
exposes over SQL, so the mode needs no server change. It works for every Mito
table type, including append-mode tables and Metric tables in the default and
the packed layout.

Sequences are used only to decide which time ranges changed. The unit of export
remains the time chunk, and data is still restored by `COPY DATABASE FROM`.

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
  [What the argument assumes](#what-the-argument-assumes), and it excludes a row
  that becomes readable again through a removal, as described under Non-goals.
- Each run extends the range to the run's end time. Besides the chunks of the
  added range, a run exports again only the existing chunks whose time ranges
  were written since the previous run, at the granularity of SST file time
  ranges. The data a run exports therefore follows those writes, not the size
  of the snapshot. Table changes are the exception; see [Cost](#cost).
- All Mito table types are covered: last-row and last-non-null tables,
  append-mode tables, and Metric tables in both layouts.
- No server change is required. The CLI keeps talking SQL over HTTP. What only
  a server change can guarantee is listed in
  [Decisions still requiring implementation review](#decisions-still-requiring-implementation-review).
- A snapshot can be imported after any completed run and after an interrupted
  run, with the limits stated in [Run lifecycle](#run-lifecycle-and-interruption).

## Non-goals

- Row-level change capture. See [Rationale and alternatives](#rationale-and-alternatives).
- Propagating removals. A chunk that is exported again is rebuilt from the
  merged view, so deletes visible at that time are reflected. Nothing triggers
  that export when a removal leaves no file behind: TTL expiry, `TRUNCATE`, and
  a delete whose tombstone was flushed and compacted away between two runs such
  that no remaining file covers the deleted timestamps. A dropped table likewise
  stays in the snapshot with the data of the chunks that are not exported again.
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
2. exports again every existing chunk whose time range was written since the
   previous run;
3. replaces each such chunk in the manifest and deletes its old files.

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

Each run reports the number of chunks it exported again and the tables that
caused it (for a dirty Metric physical region, the physical table name).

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
  committed its watermarks yet.

## Overview

The figure shows one region. Each box is an SST file, placed horizontally by
the time range of its rows and vertically by its file sequence. The chunk grid
is one hour wide. The previous run ended at 03:00 and this run ends at 04:00.

![SST files of one region by time range and file sequence, and the chunks they fall into](sequence-and-chunks.svg)

- Files A, B and C have a sequence at or below `W(r)`. Their rows were exported
  by an earlier run.
- File E has a sequence above `W(r)`, so its time range is a dirty range. It
  lies in chunk 2, which is exported again in full and replaced.
- File D is also above `W(r)`. Its chunk belongs to the added range and is
  exported in any case.
- Chunks 1 and 3 intersect no dirty range. They are kept and not read.
- Rows in a memtable belong to no file yet. A later run finds them once they
  are flushed.
- When the run completes, `F(r)` is stored as the watermark of the next run.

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
    Note over C: dirty files = sequence above W(r) or NULL, and not in K(r)<br/>plan = added range + dirty chunks + non-additive DDL chunks
    C->>O: stage merged schema files under schema/pending/
    C->>O: manifest, record the plan as pending
    C->>O: copy staged schema files into schema/
    loop each planned chunk
        C->>S: COPY DATABASE with START_TIME and END_TIME
        S->>O: data files in a new chunk directory
        C->>O: schema files, add new tables and columns, if any
        C->>O: manifest, add the new chunk and remove the replaced one
        C->>O: delete the directory of the replaced chunk
    end
    C->>O: manifest, store F(r) as W(r), new range end, clear pending
    C->>O: delete schema/pending/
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
same schema, and a dirty range already re-exports the chunk for every schema,
the CLI puts every Metric physical table of each snapshot schema in scope
directly (enumerated the same way as during schema export) instead of resolving
`on_physical_table` from logical tables. The Mito data region of each physical
table has the same table id and region sequence with `region_group = 0`.
Metadata regions are ignored. The data regions are taken from the
`region_peers` rows of the physical table.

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
- the leader's `node_id` differs between step 1 and step 3.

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
if their chunk is exported for another reason; otherwise a later run detects
them after they are flushed. Running `ADMIN FLUSH_TABLE` before a run shortens
that delay but is not required for correctness.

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
one incomplete snapshot. Here a missed row stays missed until its chunk is
exported again for another reason, because its file is at or below the
watermark, or known, from then on. Two things are known to break the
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
| A table is created, or gains columns, while a run exports it | The DDL gets its current definition before a chunk holding its data commits |
| A table changes in any other way, or is dropped and created again incompatibly, while a run exports it | The DDL keeps the staged definition; import can fail or drop columns on the chunks holding new data until the next run exports them again |
| The `append_mode` of a table changes | The region is treated as having no watermark and no known files |
| A table drops or retypes a column, changes engine/role, is recreated incompatibly, or has its dropped name reused by a view | Every existing `Completed` chunk that holds data for the affected table(s) is exported again; purely additive `ADD COLUMN` (nullable or with a `DEFAULT`) keeps existing chunks |
| Staging files listed with `visible = false` | Counted like any other file; the files admitted later get a sequence above the watermark |
| Files written before `FileMeta.sequence` existed (releases before v0.12.0) | Dirty once; each compaction that includes one produces a new `NULL` file that is dirty once |
| Repartition creates regions | No watermark, so all of their files are dirty |
| Repartition reuses a region id | Newly admitted files carry a sequence above the watermark |
| The region is not `Leader(Writable)` on the same node at both reads of detection | Detection fails and is retried |

## Tables that appear, disappear or change

A chunk that is not replaced keeps the files of the run that exported it, so
the DDL of the snapshot must keep describing every table that any chunk holds.
The rule is that the DDL only grows: each run writes the current definition of
every table that exists, and keeps the last exported definition of every table
that no longer does, unless that retained definition can no longer be created
beside the live definitions (for example, when a live `VIEW` reuses a dropped
table's name, or transitively when a retained Metric logical table references a
dropped physical table whose name is now used by an ordinary table or view). In
such a conflict, the run plans every existing `Completed` chunk that holds data
for the affected dropped table(s) and omits those conflicting definitions from
the merged DDL. The CLI merges by table name, parsing the previous DDL files the
way the importer does, and emits each schema's DDL strictly in dependency order:
`CREATE DATABASE`, all Metric physical tables (live and retained dropped), all
other base tables (live and retained dropped), and latest views. Views hold no
data and are taken from the latest run only.

The incremental state records, for each region of an ordinary table, the schema
and table name it was exported under.

- **Created table.** Its regions have no watermark, so every file of the table
  is dirty and the chunks that hold its data are exported. Chunks that are kept
  have no file for it, which is valid: it had no data there.
- **Table created or altered during a run.** `COPY DATABASE` enumerates the
  tables of a schema and reads their definitions when it runs, so a chunk can
  hold a table that was created after the DDL was staged, or columns that a
  table gained since then, most often a Metric logical table that gained a
  label. Before a chunk commits, the CLI fetches the current definition of
  every table that the chunk holds and compares it with the staged DDL:
  - A table that the staged DDL lacks is added. If the table has been dropped
    by then, the export is retried under a new id. Its regions were not in
    scope for the run, so the next run finds them without a watermark and
    exports all of their files.
  - A table whose current definition is a purely additive change over the
    staged one, as defined under **Column changes** below, gets the current
    definition. Every chunk written before holds a subset of its columns and
    stays importable.
  - Any other change, including a table dropped and created again with
    incompatible columns, keeps the staged definition. Until the next run
    detects the change and exports the affected chunks again, import can fail
    on the chunks that hold data written under the new definition, or drop the
    columns that the staged definition lacks.

  The physical table of a Metric logical table that the chunk holds is compared
  the same way. The CLI writes these changes to the staged schema files in
  dependency order and copies those to `schema/` before the commit.
- **Dropped table.** Its definition stays in the DDL and its data stays in the
  chunks that are kept. A chunk that is exported again no longer contains it.
- **Renamed table.** A rename keeps the table id and region ids, but the
  recorded name no longer matches, so the regions are treated as having no
  watermark and no known files, and the whole history is exported under the new
  name. The old name stays as a dropped table. A Metric physical table owns no
  chunk files, so its recorded name is not compared; a Metric logical table
  cannot be renamed.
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
  new region ids and no watermark. When its definition is a purely additive
  change over the table's previous DDL in the snapshot (as defined under
  **Column changes** below), chunks that are kept still hold rows of the old
  table under that name, which is a removal that is not propagated. Otherwise —
  including when an ordinary or logical table is recreated as a Metric physical
  table, or when columns conflict (such as a new `NOT NULL` column without a
  `DEFAULT`, an incompatible shared column type, a renamed `TIME INDEX` column,
  or disjoint columns) — every existing `Completed` chunk that holds data for
  that table is exported again so that `COPY DATABASE FROM` and packed import do
  not fail on old files.
- **Column changes.** Kept chunks hold files written with the earlier columns.
  `COPY DATABASE FROM` accepts older Parquet files after `ADD COLUMN`
  (nullable, `DEFAULT`, `NOT NULL DEFAULT`, or `PRIMARY KEY` with `DEFAULT`),
  after `DROP COLUMN` alone, and after supported `MODIFY COLUMN` casts, but
  fails when a dropped column name is later added back with a non-castable type
  or when a dropped-and-recreated table has incompatible columns. Because the
  snapshot's merged DDL keeps only the latest definition of each existing table
  and does not record dropped columns across runs, the CLI compares each
  existing table's current DDL with its previous DDL in `schema/` during
  detection. Kept chunks are left untouched only when the change is purely
  additive: the table's `ENGINE` and role (ordinary table, Metric logical table,
  or Metric physical table) are unchanged, every column in the previous DDL
  still exists with the same data type and has not tightened from nullable to
  `NOT NULL`, the `TIME INDEX` column name is unchanged, and every newly added
  column is nullable or has a `DEFAULT` (including new `PRIMARY KEY` / Metric
  tag columns with a `DEFAULT`). For any other change (`DROP COLUMN`,
  `MODIFY COLUMN`, engine/role change, or an incompatible recreation), the run
  plans every existing `Completed` chunk that holds data for that table — in the
  default layout, chunks whose `files` include a data file for that table
  (mapping each file path back to a table name the way `COPY DATABASE FROM`
  does: percent-decoding the basename on remote object-store schemes, keeping
  the literal basename on `file://`, and stripping the known format suffix; or,
  if a file name cannot be mapped, every `Completed` chunk with files for that
  schema); in the packed layout, chunks whose pack index names the table (or
  every `Completed` chunk with files for that schema). This keeps every kept
  file's columns a type-matching subset of the current DDL without extra
  manifest state.

## Planning a run

The chunk grid is `start + n * window`. Chunks are half-open `[a, b)`. A chunk
intersects a dirty range `[lo, hi]` when `lo < b` and `hi >= a`. Dirty ranges
are clipped to `[start, E)`.

A run with range end `E` and previous end `E0` plans:

- the open chunk `[g, E0)`, if there is one, replaced by `[g, min(g + window, E))`;
- every grid chunk from the first boundary at or after `E0` up to `E`, the last
  one clamped to `E`;
- every other existing chunk that intersects a dirty range;
- every existing `Completed` chunk that holds data for a table whose DDL changed
  non-additively or whose retained dropped DDL was evicted by a conflict, as
  described in
  [Tables that appear, disappear or change](#tables-that-appear-disappear-or-change).

With `E == E0` the first two items do not apply, and an open chunk is treated
in the third item like every other existing chunk. The first run has no previous
end, so every chunk of `[start, E)` is planned. Chunk time ranges stay
contiguous and non-overlapping after every replacement.

A chunk covers all schemas of the snapshot, so a dirty range from one table
causes that time range to be exported again for every schema.

## Replacing a chunk

A chunk that is exported again gets a new chunk id and is written to its own
directory, `data/<schema>/<new_id>/`. Ids come from a counter stored in the
manifest and are never reused. A planned chunk gets its id when the plan is
recorded. A packed export keeps writing the objects it has started after the
request is dropped, so an attempt must not write into the directory of an
earlier one. A resumed run
therefore gives every chunk that is not committed a new id, in one manifest
write before it exports any, and a retry of a failed export takes a new id the
same way. When the export of the new chunk is complete, a
single manifest write adds the new chunk and removes the chunk it replaces. In
the default layout the new chunk is `Completed` when any data file is produced,
or `Skipped` when none is (for Parquet, `COPY DATABASE TO` writes a zero-row
file for every base table, so a chunk is `Skipped` only when no base table
exists; CSV/JSON omit empty files). In the packed layout it is always
`Completed`, because a pack index with zero-row streams is always written. The
directory of the replaced chunk is deleted afterwards.

A reader therefore sees either the old chunk or the new one. Writing to a new
directory also avoids overwriting files in place, which would leave files of
dropped tables behind and, in the packed layout, would require emptying a
completed chunk before rewriting it.

This relies on rewrites of existing objects being atomic, for the manifest and
for the schema files. A single `PUT` is atomic on the supported object stores.
The local file backend currently writes in place; for incremental snapshots it
must write to a temporary file and rename.

Chunk ids stop being contiguous and stop following time order. Import schedules
tasks by chunk id and does not depend on either.

The storage layer needs two operations it does not have today: delete all
objects under a chunk prefix regardless of file names, and list the chunk
directories of a schema. Together they delete the directories of replaced
chunks and of interrupted attempts.

## Manifest

Incremental snapshots use `manifest.version = 3`. `data_layout` is absent for
the default layout and `metric-parquet-packs` for the packed layout. The
existing rule that a required decoding or integrity feature must change the
manifest version applies: version 3 changes how the packed index is checked
against the DDL, and it carries state that a tool must not drop when it rewrites
the manifest.

| Tool and snapshot | Behavior |
| --- | --- |
| New tool, version 1 or 2 | Unchanged |
| New importer, version 3 | Import with the rules in [Import](#import) |
| Older importer, or older `export-v2 create` without `--force`, version 3 | Reject the unsupported version before DDL, data writes or resume cleanup |
| Older `export-v2 create --force` and `export-v2 delete`, version 3 | Delete the snapshot, as they do for any version |

Code that keys off the version today must change with it: `validate_layout`
gains the two version-3 layouts and applies the version-2 structural checks to
them, with two version-3 rules for pending runs: `chunks` may be empty when
`incremental.pending` is present with non-empty `pending.chunks` (an interrupted
first run before any chunk commits), and `time_range.end` may be absent while
`incremental.pending` is present. `pending.chunks` itself may be empty (for
example on a no-op run with `E == E0`, or between the last chunk commit and step
6). `from_json` requires the `chunks` and `files` arrays for version 3 too, and
`is_packed()` must test `data_layout`, since version no longer implies the
layout. `is_complete()` and `export-v2 list` treat a version-3 snapshot with
`pending != null` as incomplete. For version-3 snapshots the resume validation
against a freshly generated chunk plan and the early return on a complete
manifest are replaced by the rules of this RFC.

```json
{
  "version": 3,
  "time_range": { "start": "2026-11-01T00:00:00Z", "end": "2026-11-26T10:00:00Z" },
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
    "pending": {
      "range_end": "2026-11-26T11:00:00Z",
      "regions": { "...": "same shape as above, the state to commit" },
      "chunks": [
        { "id": 612, "time_range": { "start": "...", "end": "..." }, "replaces": [588] },
        { "id": 613, "time_range": { "start": "...", "end": "..." }, "replaces": [] }
      ]
    }
  }
}
```

`chunks` only ever contains `Completed` and `Skipped` chunks; chunks being
exported live in `pending`. `regions` is keyed by region id; `schema` and
`table` are recorded for regions of ordinary tables. `pending.regions` holds the
state to commit for every region in scope. For a region whose listing was empty
that is its unchanged entry, or no entry when it had none or when its recorded
name or `append_mode` no longer matches. The `id` of a pending chunk is the id
of its latest export attempt. `pending` is `null` between runs.

## Run lifecycle and interruption

1. Read the manifest and validate the CLI flags against it. If `pending` is
   present and an explicit `--end-time` is earlier than `pending.range_end`,
   fail before modifying the snapshot. Otherwise, if `pending` is present,
   continue at step 4 with the recorded plan and ignore `--end-time`.
2. Run detection and planning, including fetching current table DDLs and
   comparing them with the snapshot's previous `schema/` files. Clear any
   leftover `schema/pending/` directory, then write the merged schema files
   (`schemas.json` and `ddl/<schema>.sql`) to `schema/pending/`.
3. Write `pending` and the advanced `next_chunk_id` in one manifest write.
4. Copy the staged schema files for `manifest.schemas` (and `schemas.json`)
   from `schema/pending/` to `schema/`, leaving `schema/pending/` intact so a
   crash mid-copy is idempotent on resume. Live source DDLs are not fetched
   again on resume, except for tables created or altered during the run. From
   here on the DDL describes every table that a kept chunk can hold.
5. For each planned chunk not yet committed: export it under the id rules of
   [Replacing a chunk](#replacing-a-chunk), update the DDL for tables that it
   holds and that were created or altered during the run, as described in
   [Tables that appear, disappear or change](#tables-that-appear-disappear-or-change),
   then commit the replacement and remove it from `pending`. Chunks may be
   exported concurrently under `--chunk-parallelism`; commits are serialized.
6. Commit the remaining `regions` and the range end, drop the entries of regions
   that are no longer in scope, and clear `pending`, in one manifest write; then
   delete `schema/pending/`.

After finishing a pending run, the same invocation starts a new run. The first
run has no previous DDL baseline to protect, so it writes `schema/` directly
before writing the initial manifest (preserving the manifest as the commit
point, as today) and then runs steps 5 and 6 with `time_range.end` unset
until step 6.

After the manifest is read, chunk directories that belong neither to `chunks`
nor to `pending` are deleted; if `pending` is `null`, any leftover
`schema/pending/` directory is deleted as well. They are left over from an
interrupted cleanup or staging step.

A run interrupted before step 3 leaves the snapshot's manifest, `schema/` files,
and data chunks unchanged (at most a stray `schema/pending/` directory remains,
which the next run deletes). A run interrupted later is finished by the next
invocation without detecting again. The plan, the staged schema files, and the
recorded state are used as they are, which rests on the assumption in
[What the argument assumes](#what-the-argument-assumes). A run is in progress
until step 6, so a long interruption extends the time in which tables must not
be repartitioned or renamed.

A snapshot with a pending run can be imported once at least one run has
completed (`time_range.end` is set and `chunks` is non-empty). If `pending` is
present on an interrupted first run (before any run has completed), `import-v2`
rejects it rather than succeeding silently with DDL only. For a later run with
`pending` present, the snapshot is incomplete: the added range, the dirty
chunks, and the data of tables created or renamed since the previous run may not
have been exported yet. If the pending run is replacing chunks after a
non-additive column change, incompatible table recreation, or DDL conflict with
a live view or reused physical table name, importing before those chunks are
replaced can fail against the updated DDL.

The rule that one snapshot path belongs to one export task at a time still
applies. `export-v2 verify` reports a pending run (`pending != null`) as an
incomplete-run error, while recognizing the directories of pending chunks so
they are not also flagged as unexpected files.

## Packed Metric layout

Packed export honors `START_TIME` and `END_TIME`, and a replaced chunk is
written to a new directory with its own pack index, so the rules for file paths
and for the index covering its objects hold unchanged.

Detection works per physical data region. A late row in any logical table makes
the range dirty for every logical table on that physical table. This adds no
cost in practice, because a chunk is already exported per schema.

Version 2 requires the table set of every chunk's pack index to equal the table
set of the DDL. Across runs that cannot hold: a kept chunk lacks the tables
created after it was written, and a new chunk lacks the tables dropped before it
was written. Version 3 requires a subset instead; see below. Once a run
completes, no kept chunk can list a table that the DDL lacks: the DDL drops a
retained table only when every chunk holding its data is replaced in the same
run.

## Import

Version-3 snapshots are imported like their layout's earlier version, with these
differences:

- In the packed layout, the table set of a chunk's pack index must be a subset
  of the table set of the DDL. A table of the DDL that is not in the index has
  no data in that chunk. An index that names a table the DDL lacks is still
  rejected, and the index is still validated against its own objects. An index
  that wrongly omits a table is no longer caught by this check.
- An interrupted first run (`pending` is present and `time_range.end` is unset)
  is rejected instead of silently running DDL only.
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
- **Schema fan-out.** A dirty range from one table exports that range again for
  every schema of the snapshot.
- **Table changes.** After a rename or a change of `append_mode`, every file of
  the table is dirty and every chunk that holds its data is exported again.
  After a repartition the same holds for the newly admitted files. A purely
  additive `ADD COLUMN` (nullable or with a `DEFAULT`) re-exports nothing; a
  `DROP COLUMN`, `MODIFY COLUMN`, engine/role change, incompatible
  drop-and-recreate, or DDL conflict with a live view exports again every
  existing `Completed` chunk that holds data for the affected table(s) (for
  Parquet, where every chunk written after a table's creation contains a file or
  stream entry for it, every `Completed` chunk since the table was created).
- **Known files.** `K(r)` is stored in the manifest, one file id per entry. It
  is normally empty or holds the few files flushed while a run was listing.
  After a repartition it can hold every file of the affected regions, until a
  flush raises the watermark above them or compaction replaces them. Files with
  a `NULL` sequence stay in it until compaction replaces them.
- **Detection queries.** Two `region_info` reads and one `region_peers` read
  for the whole run, and one `ssts_manifest` read per table. `region_info` is
  evaluated on every datanode for all of its open regions, and `region_peers`
  resolves the routes of every table of the catalog.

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

Rejected for the reasons given in [Replacing a chunk](#replacing-a-chunk).

# Decisions still requiring implementation review

1. **Pending WAL tails.** Tail replay publishes files with sequences that can be
   at or below a stored watermark. They are the only such files: a file written
   later by a flush, a compaction or a region edit, on the same leader or on a
   later one, has a sequence above the watermark or holds only rows that were
   already exported. No code path in this repository creates pending tails, and
   `region_info` does not report them. A deployment that has them needs a guard
   that fails detection while a region has pending tails, which requires
   exposing them.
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
4. **Replacement granularity.** Replacing a chunk for all schemas is simple but
   exports schemas that did not change. Per-schema replacement would need chunk
   metadata per schema.

# Acceptance

- A late write into a completed chunk is exported by the next run that lists
  its file, whether or not it was compacted with older files in between. While
  it is still in a memtable, it is exported only if its chunk is exported for
  another reason.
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
  leader row and when its leader changes between the two reads.
- A region whose listing is empty keeps its stored watermark while its recorded
  name and `append_mode` match, and a file that was flushed before that run is
  exported by the next run that lists it. A truncated region is exported
  correctly after it is written again.
- A table created, dropped, renamed, and dropped and created again between runs
  each leaves a snapshot that imports successfully and contains the expected
  tables, in both layouts. The same for a created and a dropped Metric logical
  table.
- Adding a nullable or `DEFAULT` column (including a `PRIMARY KEY` / Metric tag
  column with a `DEFAULT`) between runs keeps existing chunks and imports
  cleanly. Dropping a column, modifying a column type, dropping and re-adding a
  column with an incompatible type, recreating a table with incompatible columns
  or as a Metric physical table, or reusing a dropped table's name with a `VIEW`
  re-exports existing chunks holding the affected table(s) so that import
  succeeds.
- A run interrupted after `pending` is written (including on the first run
  before any chunk commits, and on a later run where a non-additive DDL change
  occurs before resume), one interrupted after the schema files are copied, and
  one interrupted between a manifest replacement and the directory deletion are
  each completed by the next invocation. `verify` fails while `pending` is
  present and passes afterwards, and `import-v2` rejects an interrupted first
  run.
- A resumed run and a retried chunk export write only into chunk directories
  that no earlier attempt used.
- A table created while a run exports, including while the run is pending, is
  in the DDL of every committed chunk that holds its data, in both layouts, and
  the next run exports its files again.
- A nullable or `DEFAULT` column added to a table while a run exports,
  including a Metric tag column, is in the DDL when the run completes, and its
  values in the chunks of that run import, in both layouts. A non-additive
  change during a run is exported again by the next run.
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
