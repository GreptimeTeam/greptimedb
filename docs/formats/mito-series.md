# Narthex series index

With `sst_format = 'narthex'`, the region manifest tracks two kinds of files
keyed by `(table_id, tsid)`.

| Manifest kind | Contents |
| --- | --- |
| `narthex_series_index` | Series IDs, labels, row counts and time bounds |
| [`narthex_samples`](mito-samples.md) | Timestamped values and row versions |

## Persisted series discovery

The series index is the source of truth for persisted series. A scan uses
the indexes in its pinned manifest that overlap the selected sample SSTs in
time. It reads points for matching IDs from the SSTs. Unflushed memtables
supply their own series and labels.

| Index state | Scan result |
| --- | --- |
| No applicable index | No persisted series |
| Applicable index fails to open or read | Return the error |
| Index lacks a newly added nullable label | Return null for that label |

These rules also apply to legacy SSTs with embedded keys. **Restore samples
and indexes together.** Missing index metadata can silently hide data.

## Region manifest

Each index owns `<region_dir>/index/<file_id>/part-<n>.series` objects.
The manifest records each part's `file_size` in ordinal order, the file time
range and the final part's `catalog_tail_size` from catalog start to EOF.

### Publication and expiration

- **Flush and COPY.** Since v1.4.0-beta.1, regular and bulk flushes publish
  samples and indexes in one manifest edit. Physical region COPY publishes
  both together and preserves bytes and UUIDs. Wait for deletion to finish
  before copying a retired UUID back into the destination.
- **Compaction and repartitioning.** Sample compaction runs independently
  of index maintenance. If a rebuild finds no series in the new partition,
  it removes the input indexes without a replacement. Local and shared
  sample SSTs can remain until compaction.
- **TTL.** An expired index can retire only if its end is strictly earlier
  than every visible sample SST's start, including shared SSTs and expired
  SSTs awaiting removal. Maintenance rechecks this under the manifest lock.
  With no sample SSTs, normal TTL applies.

## Wire specification

Current writers use version 2 in both the header and trailer. Readers also
accept version 1. All fixed-width integers are little-endian. Byte offsets
are absolute within a part, ranges are half-open and fields have no padding.
Strings start with a u64 byte length followed by UTF-8 bytes. Decode fields
explicitly and reject trailing bytes.

## Inline catalog

Only the final part carries a catalog. It contains label mapping pages
followed by a length-delimited UTF-8 JSON descriptor. An empty index has
one part with zero series, zero bounds and no root.

```json
{
  "time_bounds": {"unit": "Millisecond", "granularity": 60000},
  "parts": [{
    "num_series": 1,
    "first": {"table_id": 1, "tsid": 1},
    "last": {"table_id": 1, "tsid": 1}
  }]
}
```

`time_bounds.unit` is `Second`, `Millisecond`, `Microsecond` or `Nanosecond`.
Granularity is a positive number of these units. Array positions give part
ordinals. Inclusive ID bounds permit pruning. Adjacent legacy parts may
share an endpoint.

Readers check part count against the manifest, bounds against each accessed
trailer and series counts against block counts on full scans. They may skip
unknown JSON fields.

Each mapping page starts with a 32-byte header. The fields are entry count
(u64), codec (u16), six zero bytes, stored length (u64), and decoded length
(u64). The decoded body has three streams in order.

1. Physical column IDs as ZigZag varint deltas, restarting from zero per page.
2. One unsigned varint byte length per UTF-8 label name.
3. The concatenated label name bytes.

Page entries form one dictionary. An entry's ordinal is its position across all
pages. The writer targets 1 MiB decoded per page. It uses Zstd (codec 1) when
compression saves space and raw bytes (codec 0) otherwise. An oversized entry
occupies a raw page of its own, whose name bytes can be streamed. The mapping
section can be empty when the schema has no labels.

## Part file

```text
┌──────────────────────────────────────────────┐
│ Header                              16 bytes │
├──────────────────────────────────────────────┤
│ Independently encoded/compressed columns     │
│   Block 0: TSIDs, counts, time bounds, tags  │
│   Block 1: ...                               │
├──────────────────────────────────────────────┤ ← payload_end
│ Leaf pages (one is the root at depth 1)       │
│ Optional internal root (depth 2)              │
├──────────────────────────────────────────────┤
│ Mapping pages and JSON descriptor (final)    │
│ Optional extension bytes                     │
│ Trailer                            128 bytes │
└──────────────────────────────────────────────┘
```

### Header

| Field | Bytes | Value |
| --- | ---: | --- |
| Magic | 8 | ASCII `GTSERIES` |
| File version | 4 | 2 |
| Reserved | 4 | Zero |

### Column payloads

Each row represents one series. Rows sort numerically by
`(__table_id, __tsid)`. A table boundary ends the current block.
The writer defaults to 8,192 series per block. Readers use the recorded count.
Each column chunk is independently encoded and compressed without an inline
header. [Metadata pages](#metadata-pages) locate the chunks.

| Logical column | Type | Storage |
| --- | --- | --- |
| `__table_id` | UInt32 | One constant in each block descriptor |
| `__tsid` | UInt64 | Independently encoded column chunk |
| `__series_row_count` | UInt64 | Independently encoded column chunk |
| Minimum timestamp | Int64 | Independently encoded column chunk |
| Maximum timestamp | Int64 | Independently encoded column chunk |
| Tag columns | Nullable UTF-8 | Independent dictionary/code chunks |

The Arrow schema exposes the IDs, count and nullable UTF-8 labels in dictionary
order. `job` and `instance` are ordinary labels. Counts include input rows
before deduplication and snapshot filtering. Within a table, TSIDs identify
label sets. If IDs collide, index merges keep the first labels and combine
counts and bounds. Samples with different labels can then share one ID.

The two time columns give inclusive bounds for pruning. Each stores the u64 bit pattern of
a signed i64 value `q`, representing `q × granularity` in the catalog unit.
Writers use the time index unit and 60-second granularity. They round minima
down and maxima up. Readers round scan bounds outward to the catalog unit
and saturate on overflow.

Version 1 omits both time columns and `time_bounds`. Readers skip per-series
time pruning and merges use the source file's time range for each series.

#### Integer encoding 1

Set `previous = 0` at the start of each chunk. For each value, subtract the previous value with
u64 wrapping, interpret the delta as i64, ZigZag-encode it and write the
shortest unsigned base-128 varint. Reverse ZigZag and use wrapping addition
to decode.

Each byte has seven data bits and a high continuation bit. Only bit zero may
be set in byte ten. Decode one value per series. Reject truncation, overflow
and trailing bytes. TSIDs must increase strictly and match both block bounds.

#### Dictionary encoding 2

```text
dictionary_byte_length <uvarint>
dictionary:
    entry_count <u64>
    repeated entries:
        present <u8>              # 0 = null, 1 = UTF-8 string
        string <length + bytes>   # only if present = 1
row_codes <one uvarint per series>
```

Entry zero is the only null. Other entries are distinct strings in first-use
order, including the empty string. Dictionary length includes count and
framing. Reject out-of-range codes and consume both streams exactly.

### Metadata pages

The trailer points to the root. Depth 0 means an empty final part, depth 1
a single leaf and depth 2 an internal root following its leaves. Each page
is independently encoded and compressed, including its 12-byte prefix
`kind <u32>, entry_count <u64>`.

| Kind | Entries in decoded order |
| --- | --- |
| 0, leaf | One variable-length [block descriptor](#block-descriptor) per block |
| 1, internal root | One 48-byte [page reference](#page-reference) per leaf |

For example, if two leaves cover TSIDs 10–29 and 30–49 in table 7, a lookup
for `(7, 35)` follows only the second leaf. Decode the candidate block's TSID
chunk to check whether 35 exists before reading the requested labels.

#### Page ordering and size limits

Pages are nonempty and inherit their first and last entry bounds. Child and
block ID ranges must be strictly ordered and disjoint. Children precede the
parent in storage without overlap. Column ranges within a leaf are also
ordered and disjoint.

Pages target 65,536 decoded bytes including the prefix. Descriptors never
span pages. An oversized descriptor gets its own leaf, capped at 8 MiB
including framing. Larger descriptors fail the build. An internal root fits
at most 1,365 references in 65,536 bytes. Start another part when full.
Stored pages are capped at 8 MiB plus 64 KiB.

#### Payload reference

Each column chunk and metadata page uses a 24-byte reference.

| Field | Bytes | Meaning |
| --- | ---: | --- |
| Offset | 8 | Absolute location of stored bytes |
| Stored length | 4 | Bytes to fetch |
| Decoded length | 4 | Bytes after decompression, before decoding |
| Encoding ID | 2 | Column or metadata encoding, according to context |
| Compression ID | 2 | Compression of the encoded payload |
| Reserved | 4 | Zero |

Check `offset + stored_length` for u64 overflow. The u32 lengths apply to
individual payloads. Decompression must yield exactly the declared length.

#### Page reference

Each 48-byte reference holds the first and last inclusive IDs
(`table_id <u32>, tsid <u64>` each), then a 24-byte payload reference.
Compare IDs numerically.

#### Block descriptor

| Field | Encoding |
| --- | --- |
| Table ID | u32 |
| First and last TSID | u64 each, inclusive |
| Number of series | u32, nonzero |
| Number of stored columns | u32 |
| Column descriptors | Repeated in logical-schema order, excluding table ID |

The non-null positional columns are TSID, row count and, in version 2,
minimum and maximum timestamps. Label columns follow in increasing dictionary
ordinal order. Dictionary names and physical IDs must be unique.

| Column descriptor field | Encoding |
| --- | --- |
| Label reference, labels only | Tag 0 (u8), then dictionary ordinal (u32) |
| Payload | 24-byte reference |
| Null count | u32 |
| Statistics kind | u32, 0 for none or 1 for label bounds |
| Bounds, kind 1 only | Minimum and maximum non-null strings in UTF-8 byte order |

Readers reject unknown reference tags, including tag 1 reserved for an
inline length-prefixed name. An omitted label column is null for every row.
Writers may omit label bounds to fit a page. Readers then skip pruning on
those bounds.

### Trailer

| Field | Bytes | Meaning |
| --- | ---: | --- |
| Root page reference | 48 | Zero for an empty part |
| File UUID | 16 | Immutable file identity |
| Part ordinal | 4 | Zero-based ordinal |
| Index depth | 4 | 0 for empty, 1 for leaf, 2 for internal root |
| Flags | 4 | Zero |
| File version | 4 | 2 |
| File length | 8 | Entire part |
| `payload_end` | 8 | End of the column area |
| Mapping size | 8 | Zero on nonfinal parts |
| Metadata size | 8 | JSON descriptor length, zero on nonfinal parts |
| Extension size | 8 | Zero for current writers |
| Magic | 8 | ASCII `NXSERIES` |

Columns lie between the header and `payload_end`. Metadata pages follow,
ending with the root immediately before the catalog or extension. Validate
the optional extension's bounds before skipping it. It ends at the trailer.

## Codec selection and evolution

Encoding IDs have separate column and metadata namespaces. IDs are explicitly
assigned and never reused. Both versions use the following IDs.

| Namespace | ID | Meaning |
| --- | ---: | --- |
| Column encoding | 1 | Wrapping delta, ZigZag, unsigned varint integer stream |
| Column encoding | 2 | Nullable UTF-8 dictionary and unsigned varint codes |
| Metadata encoding | 1 | Block descriptors / page references defined above |
| Compression | 0 | None; stored length equals decoded length |
| Compression | 1 | Zstd frame |

Encode before compression. Zstd frames carry decoding parameters. Writers
disable the frame checksum and may choose any compression level.

Assign fresh IDs to new encodings or compression methods. Encodings can
coexist and carry their own parameter prefixes. Changing an existing field's
meaning or outer structure requires a new version. Block packing and part
rollover can change within the limits below.

Reject unknown versions, nonzero reserved fields and unsupported metadata
codecs. Skip an unknown column codec only if neither projection nor filtering
requires that column. Otherwise return an unsupported-codec error.

## Format limits

A block holds at most 8,388,608 series. A column chunk is capped at 64 MiB
decoded and 65 MiB stored. Mapping pages and JSON may span bounded range
reads. Validate sizes, counts and ranges before allocation or decompression.
Reject arithmetic overflow and counts that exceed the enclosing payload.
