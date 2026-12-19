# Narthex samples

`NarthexSamples` stores timestamps, sequences, operations and nullable
Float64 or native histogram values for each `(table_id, tsid)`. Scans use
the [series index](mito-series.md#persisted-series-discovery) to discover
persisted series across all layouts, including legacy files with sparse keys.

## SST objects

The manifest lists `file_size` and `tail_size` for each `narthex_samples`
part in ordinal order. Copies preserve the file UUID and bytes.

```text
<region_dir>/<file_id>/part-<part_id>.samples
[header][groups …][group directory][JSON descriptor][trailer]
                  └──────────── tail_size bytes ────────────┘
```

The header is `GTSAMPLE` followed by eight zero bytes. Groups run from the
header's end through the last root page, with no gaps. The reader fetches
`[file_size - tail_size, file_size)` in one read. The 24-byte trailer contains
`NXSAMPLE`, directory length (u64) and JSON length (u64). Each directory
entry occupies 108 bytes.

| Group entry | Bytes |
| --- | ---: |
| First and last `(table_id, tsid)` and min/max timestamp | 40 |
| Root payload reference | 24 |
| Page depth | 4 |
| Payload end, stored key end, logical key end | 8 each |
| Row count, block or run count | 8 each |

## JSON descriptor

Each part describes its schema, layout and inclusive bounds. Readers check
the UUID and part ordinal against the manifest and the series bounds against
the directory endpoints. Timestamp bounds allow pruning without scanning
the directory.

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

Each SST uses one layout. Current writers use the two ID-only layouts.
Older binaries reject their names.

| Layout | Series identity location | Sparse key frames |
| --- | --- | --- |
| `series_blocks_id` | Block descriptor | Absent |
| `arrow_ipc_id` | IPC run directory | Absent |
| `series_blocks` (legacy) | Block descriptor | Present |
| `arrow_ipc` (legacy) | IPC run directory | Present |

### Sequence visibility

All layouts accept the optional JSON boolean `use_file_sequence`. Writers
set it consistently across parts, independently of physical `__sequence`
values. Omission means false.

Readers apply the following rules before snapshot filtering and merging,
including compaction. Without an admission sequence, keep the row sequence.

| File owner | When to substitute the admission sequence |
| --- | --- |
| Local region | Every part sets `use_file_sequence` and `preserve_row_sequence` is false |
| Another region | Always |

## Group layouts

```text
series_blocks_id
[group start]
    timestamp / sequence / operation / value chunks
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

The streaming writer samples up to 4,096 sorted rows, including retained
versions and deletes. It chooses Arrow IPC for at most eight rows per series
on average and series blocks otherwise. Direct flush uploads pre-encoded
series blocks.

### Series blocks

Each block holds one series in timestamp order, with higher sequences first
at equal timestamps. A single leaf is its own root. Otherwise an internal
root stores child bounds and references.

| Descriptor | Fields in order |
| --- | --- |
| Block in a leaf | Table ID (u32), TSID (u64), time bounds, ordinal, row count, column descriptors |
| Column | Role, column ID, payload reference, null count |

Legacy `series_blocks` descriptors include a key offset (u64) and length (u32)
immediately after the TSID. The key frames lie between the column payloads and
the descriptor pages. Their stored lengths (u32 each) precede the frame bytes.
Logical key references are offsets into the decoded key stream based at
`payload_end`. The stream is split into 64 KiB frames. A frame is raw when its
stored length equals its logical length and Zstd-compressed otherwise.

| Column | Encoding ID and representation |
| --- | --- |
| Timestamp | 1 constant step, 2 delta of delta |
| Sequence | 3 constant, 4 delta |
| Float64 | 5 nullable XOR, 9 byte-shuffled |
| Operation | 6 constant, 7 raw |
| Native histogram | 8 Arrow struct encoded by child |

Dense null-free Float64 chunks of at least 32 rows use encoding 9. The
chunk stores eight little-endian byte planes. Each plane contains one byte
per row, ordered from the least to the most significant byte.

### Arrow IPC pages

The uncompressed batch contains timestamp, sequence, operation and value
columns. Its serialized size is limited to 128 MiB. The run directory uses
Zstd or raw bytes. Point lookups binary-search the group directory and runs,
skipping legacy key frames.

The u16 after the run count is the key frame count, zero for `arrow_ipc_id`.
Legacy `arrow_ipc` stores up to 64 MiB of Zstd key frames before the directory.
Each sparse key has a u32 length and at most 16 MiB of data. Frame records
follow the runs.

| Directory record | Fields in byte order |
| --- | --- |
| Run | Table ID u32, TSID u64, cumulative row end u16 |
| Key frame | First run u16, offset from payload end u64, stored length u32, decoded length u32 |

## Payload references

Each 24-byte reference uses the [series index field layout](mito-series.md#payload-reference).
The samples format has its own encoding IDs.

Offsets are absolute unless explicitly described as relative. Integers are
little-endian. Compression ID 0 means raw and ID 1 means Zstd. The storage
layer provides byte integrity. Sample payloads and tails carry no
application-level checksums.
