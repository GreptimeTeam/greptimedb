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

`FileMeta` may carry facts that only a producer can prove. Each is optional, is
omitted from the manifest when unproved, and never reaches back into an older
binary's behavior: an older reader ignores the key.

`row_sequence_provenance` states what a Parquet SST's physical `__sequence`
column proves about itself. Its persisted form names the file it was proved for,
so a copy, an adoption, or any other re-labeling of the bytes is unproved.
Missing, legacy, and unrecognized values are all unproved - absence never means
"not original" - and it is independent of the target-effective
`preserve_row_sequence` marker, which says nothing about the encoded bytes.

Two kinds share the field:

- `original:<region_id>/<file_id>`: every encoded number is the one the file's
  own region allocated for that row.
- `substituted:<region_id>/<file_id>/<cut>`: every encoded number strictly above
  `cut` is original, and a number at or below it may be a substitution the writer
  made for rows whose own numbers it could not keep. `cut` of `0` is the widest
  bound - the column carries no trustworthy per-row number at all - not the least
  numerical cut. This kind is a conservative marker: it need not name every row a
  substitution produced, only that some of the file's rows may carry one.

A reader that must decide an individual row's number treats both kinds apart: a
file stating `substituted:` is refused by an exact physical-sequence read, with
`SequenceRangeUnsupported` naming the file and the time range it covers, because
no cursor can say which of its rows a read already consumed. An ordinary read is
unaffected and delivers every row.

An older binary whose grammar accepts only `original:` decodes a substituted
token as unproved rather than as an original file, so a downgrade only loses
precision. Neither kind changes the older `preserve_row_sequence` behavior.

`cargo nextest run -p mito2 -E 'test(manifest::tests::compatibility)'` covers the
legacy fixture read, the omitted-field re-encoding, an unknown value, and both
kinds of a stated fact.
