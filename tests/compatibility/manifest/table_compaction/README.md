# File-only compaction manifest compatibility

The hand-authored frozen fixtures use the JSON schema of `RegionEdit` and
`RegionManifest` at `4092fe6549`. They are schema fixtures, not captures from a
released binary. They preserve L0/L1 metadata, sequences and flush boundaries.

V1 publishes compaction results using ordinary file edits. It adds no task IDs,
phases, receipts, request epochs or extension-state fields to the manifest.
Task retries may be submitted more than once; publication checks current inputs.
The Enterprise `publish_table_compaction` API consumes a query-visible input
snapshot and returns `Applied` or `StaleInputs`. A stale attempt must re-snapshot
and replan, never re-import its old inputs. Even stale/error outcomes must not
trigger blind output deletion: an earlier attempt may already have published
those objects. Callers retain output protection until recovery or GC resolves
liveness.

Publication tests (including partial success, lost ACKs and reopened regions):

```sh
cargo nextest run -p mito2 --features enterprise -E 'test(engine::table_compaction)'
```

```sh
cargo nextest run -p mito2 -E 'test(manifest::tests::compatibility)'
cargo nextest run -p mito2 --features enterprise -E 'test(manifest::tests::compatibility)'
```

The tests exercise legacy delta/checkpoint reads and verify that serialization
still contains no task-state fields. Optional future core fields remain readable.
Unknown SST levels are rejected; the shared sentinel level (the u8 maximum)
requires Enterprise capability.
This does not establish downgrade safety after shared files are introduced.

The earlier, unpublished prototype persisted `table_compaction` / `extensions`
task records. Canonical delta/checkpoint decoders reject those records in both
builds rather than silently dropping recovery evidence. They require explicit
migration; this version does not resume that prototype's Prepare/Commit protocol.

## Optional file facts

`FileMeta` may carry facts that only a producer can prove. Each is optional and
is omitted from the manifest when unproved.

`row_sequence_provenance` describes a Parquet SST's physical `__sequence`
column. `original` states that the file keeps its own region's allocator numbers;
`substituted_up_to` states that only numbers above a cut are known to be original.
The statement is per-file metadata, and admission clears it on copy and external
edit. A missing value is unproved - absence never means "not
original" - and the statement is independent of the target-effective
`preserve_row_sequence` marker, which says nothing about the encoded bytes.

`substituted_up_to` is what a producer states when it had to substitute a number
for a row whose own number it could not keep: every encoded number strictly above
the cut is original in the file's own region domain, and a number at or below it
may be a substitution. A cut of `0` is the widest bound - the column carries no
trustworthy per-row number at all - not the least numerical cut, so it absorbs
every other bound of a merge. The bound is conservative: it need not name every
row a substitution produced, only that some of the file's rows may carry one.

A reader that must decide an individual row's number treats the two kinds apart:
a file stating `substituted_up_to` is refused by an exact read of the individual
numbers, with `SequenceRangeUnsupported` naming the file, the region, the cut and
the time range it covers, because no cursor can say which of its rows a read
already consumed. An ordinary read is unaffected and delivers every row.

The fixture is a hand-authored schema fixture, not evidence about a released
binary. The test only establishes that a manifest without this new optional field
still decodes, that re-encoding does not invent it, and that both kinds round-trip
in their persisted object form.
