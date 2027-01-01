# Narthex samples format

`NarthexSamples` stores timestamps, sequences, operation types, and nullable
Float64 or native histogram fields. The [series index](mito-series.md) stores
the series IDs and tags. Both files use the pair `(table_id, tsid)` as identity.

## SST objects

```text
Region manifest
└─ narthex_samples
   └─ parts[part_id] = { file_size, tail_size }

<region_dir>/<file_id>/part-<part_id>.samples
┌───────────────────────┬──────────────────────────────────────────────────┐
│ header | groups …     │ fixed-width group directory | JSON | trailer    │
└───────────────────────┴──────────────────────────────────────────────────┘
                        ↑                   tail_size bytes                ↑
                        file_size - tail_size                              EOF
```

- **Header** contains `GTSAMPLE` followed by eight reserved zero bytes.
- **JSON descriptor** contains the layout, immutable file UUID, schema, and
  one part summary used for validation and pruning.
- **Trailer** is 24 bytes containing `NXSAMPLE`, the directory length as
  a little-endian u64, and the JSON length as a little-endian u64.
- **Group directory** uses 108 bytes per entry. The first group starts after
  the header. Each following group starts at the end of the previous root page.

| Group entry | Bytes |
| --- | ---: |
| First and last `(table_id, tsid)` and min/max timestamp | 40 |
| Root payload reference | 24 |
| Page depth | 4 |
| Payload end, stored key end, logical key end | 8 each |
| Row count, block or run count | 8 each |

The reserved field of the root payload reference holds the length of the shared
timestamps that end at the payload end. It is zero when the group has none, and
in older files.

The reader fetches `[file_size - tail_size, file_size)` in one range read per
part. The three tail sections supply the schema, layout, and pruning bounds.
Part copies preserve the immutable file ID and byte contents.

## JSON descriptor

```json
{
  "file_id": "00000000-0000-0000-0000-000000000001",
  "layout": "series_blocks_id",
  "timestamp": {"column_id": 3, "name": "ts", "unit": "millisecond"},
  "fields": [{"column_id": 2, "name": "field_0", "type": "float64"}],
  "part": {
    "part_id": 0,
    "first": {"table_id": 1, "tsid": 1},
    "last": {"table_id": 1, "tsid": 1},
    "min_timestamp": 0,
    "max_timestamp": 0
  }
}
```

The region manifest supplies the file kind, expected UUID, part order, and
sizes. The reader checks the descriptor UUID and ordinal against that
inventory. The schema supplies the physical column IDs, names, timestamp unit,
and value types. Value fields are nullable. The layout selects the payload and directory format.

| Layout | Series identity location | Sparse key frames |
| --- | --- | --- |
| `series_blocks_id` | Block descriptor | Absent |
| `arrow_ipc_id` | IPC run directory | Absent |
| `series_blocks` (legacy) | Block descriptor | Present |
| `arrow_ipc` (legacy) | IPC run directory | Present |

The part's inclusive series bounds are checked against the
directory endpoints. Inclusive timestamp bounds permit pruning without scanning
the directory. The directory carries row and block or run counts.

All four layouts support an optional top-level JSON boolean `use_file_sequence`.
The producer chooses once per file whether the destination's admission sequence
applies to every row. The writer repeats this choice in every part, independent
of physical `__sequence` values. The default is `false`, encoded by omitting the
field as in legacy descriptors.

For a locally owned file, readers substitute the file's admission sequence only
when it is present, `preserve_row_sequence` is false, and **every part** declares
`use_file_sequence: true`. Foreign files still use the destination's
admission sequence when present, regardless of the flag. Substitution precedes
snapshot filtering and merging, including compaction.

A region copy clears the file's admission sequence, which belongs to the source.
When readers of the source substituted a sequence, the copy records it as
`copied_row_sequence` in the file metadata, and readers substitute that one. Files
admitted together by one import, group ingest or repartition share a sequence. If
they hold versions of the same row, their order is undefined in the source and
stays undefined in the copy.

A producer outside the region must set `use_file_sequence: true` for a file it
imports. Flush and compaction can give every row of a file the file's largest
sequence, so imported rows that keep lower physical sequences would lose to
older versions of the same rows.

Prepared scans select samples by ID in all four layouts. They read labels from
the series index even for legacy files with sparse keys. Keep the series
indexes with their samples when copying or restoring data. Older binaries
reject the new layout names.

## Group layouts

```text
series_blocks_id
[group start]
    timestamp / sequence / operation / value chunks
    shared timestamp chunks
    descriptor pages [leaf … | root if depth = 2]
[group end]

arrow_ipc_id
[group start]
    Arrow batch      [message length: u64 | message | 8-byte padding | body]
    series runs      [run count: u16 | zero: u16 | runs …]
[group end]
```

For both ID-only layouts, the group directory stores the same offset for
`payload_end`, `key_end`, and `logical_key_end`.

The streaming writer computes the average rows per series over a prefix
of up to 4,096 sorted rows, including retained versions and deletes. It uses
Arrow IPC at an average of at most eight rows per series and series blocks above
that. Each SST uses one layout. Direct flush uploads already encoded series blocks.

### Series blocks

```text
root ─┬─ leaf ─┬─ block → series ID + column payload references
      │        └─ block → series ID + column payload references
      └─ leaf ─── block → series ID + column payload references
```

Each block covers one series. Rows are ordered by increasing
timestamp and decreasing sequence at the same timestamp. Leaf pages store
block descriptors. An internal root stores child bounds and references.
A one-leaf group uses that leaf as its root. A block descriptor records
the table ID (u32), TSID (u64), time bounds, ordinal,
row count, and column descriptors. Each column descriptor records the
role, column ID, payload reference, and null count.

Blocks of a group with equal timestamps reference one timestamp chunk, which lies
behind the chunks of all blocks and before `payload_end`. A block uses a shared
chunk when its timestamp offset is larger than the offset of its next column.
Otherwise its timestamps precede its other columns, as in files of older versions
and in groups with more than about 1 MiB of distinct timestamp chunks. The other columns
of a block are contiguous and follow the order of the blocks.

Legacy `series_blocks` descriptors include a key offset (u64) and length (u32)
immediately after the TSID. The key frames lie between the column payloads and
the descriptor pages. Their stored lengths (u32 each) precede the frame bytes.
Logical key references are offsets into the decoded key stream based at
`payload_end`. The stream is split into 64 KiB frames. A frame is raw when its
stored length equals its logical length and Zstd-compressed otherwise.

| Column | Encoding ID and representation |
| --- | --- |
| Timestamp | 1 constant step, 2 delta of delta, 11 grid |
| Sequence | 3 constant, 4 delta |
| Float64 | 5 nullable XOR, 9 byte-shuffled, 10 packed decimal deltas, 12 decimal delta planes |
| Operation | 6 constant, 7 raw |
| Native histogram | 8 Arrow struct encoded by child |

Encoding 11 stores increasing timestamps that mostly fall on a fixed grid, in at
most one byte per row and without Zstd. A step (i64) is followed by runs of 256 rows:

| Run part | Fields in byte order |
| --- | --- |
| Base | Time of the first row on the grid i64 |
| Width | u8, up to 56, or 0xff when every row is on the grid and nothing follows |
| Smallest distance | i64 |
| Bitmap | One bit per row off `base + row * step`, lowest bit first |
| Distances | One per set bit, minus the smallest, packed lowest bit first and padded to a byte |

Dense null-free Float64 chunks of at least 32 rows use encoding 9, 10 or 12.

Encodings 10 and 12 apply when one exponent from 0 to 12 turns every value into an
integer below 9e15 that restores the exact bits after division by that power of
ten. Other chunks use encoding 9. Both store the deltas of these integers, shifted
right by the number of low zero bits that all deltas of the chunk share. The shift
and the bits of a shifted delta take at most 56 bits together. The writer
uses encoding 12 when it takes at least a fifth less than encoding 10, and always
uses encoding 10 for a constant delta.

Encoding 10 is stored without Zstd. The exponent and the shift are followed by one
header per run of 256 rows, then by the packed deltas of all runs:

| Part | Fields in byte order |
| --- | --- |
| Exponent | u8, bit 7 set for a constant delta |
| Shift | u8, up to 55, absent for a constant delta |
| Run header | First integer i64, smallest shifted delta i64, bit width u8 (up to 56) |
| Run deltas | `rows - 1` shifted deltas minus the smallest one, lowest bit first, padded to a byte |

With bit 7 set, one header with bit width 0 covers the whole chunk and no deltas
follow. A run decodes without the others.

Encoding 12 has one header for the chunk:

| Part | Fields in byte order |
| --- | --- |
| Header | Exponent u8, shift u8 (up to 55), number of planes u8 (up to 7), first integer i64 |
| Planes | `rows - 1` bytes each, one per delta, from the least significant byte. A delta is shifted first, then zigzag-encoded |

Encoding 9 stores eight little-endian byte planes. Each plane contains one byte
per row, ordered from the least to the most significant byte.

### Arrow IPC pages

The uncompressed Arrow batch contains the timestamp, sequence, operation, and
value columns. A serialized batch may occupy up to 128 MiB. The directory
uses Zstd with raw fallback. The frame count is zero for `arrow_ipc_id`.

Legacy `arrow_ipc` stores up to 64 MiB of Zstd key frames before the directory.
Each frame contains length-prefixed sparse keys (u32 length, up to 16 MiB per key).
The frame count after the run count gives the number of frame records following
the runs.

| Directory record | Fields in byte order |
| --- | --- |
| Run | Table ID u32, TSID u64, cumulative row end u16 |
| Key frame | First run u16, offset from payload end u64, stored length u32, decoded length u32 |

A point lookup binary-searches the group directory and series runs, then
reads the selected samples. It can skip the legacy key frames.

## Payload references

```text
[offset: u64 | stored length: u32 | decoded length: u32
 | encoding: u16 | compression: u16 | reserved: u32]
```

Offsets are absolute unless explicitly described as relative. Integers are
little-endian. Compression ID 0 means raw and ID 1 means Zstd. The storage
layer provides byte integrity. Sample payloads and tails carry no
application-level checksums.
