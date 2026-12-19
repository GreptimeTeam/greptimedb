# Narthex format: series index

The **Narthex format**, selected by `sst_format = 'narthex'`, is optimized
for Prometheus-style metric data. It separates series identities and string tags
from timestamped numeric samples.

The format has two artifact roles: `NarthexSamples` owns sample data, and
`NarthexSeriesIndex` indexes exact series identities for sample discovery.
Region manifests serialize these roles as `narthex_samples` and
`narthex_series_index`.

## Region manifest

A series index owns numbered `<region_dir>/index/<file_id>/part-<n>.series`
objects. The region manifest records each part's `file_size` in ordinal order
and the final part's `catalog_tail_size`, measured from the start of its catalog
to EOF. The manifest determines physical ownership. Physical region COPY preserves part
bytes and file UUIDs and publishes copied samples and indexes together.
The caller must wait for deletion to finish before copying a retired UUID back
into the destination region.

### Persisted series discovery

The series index is the source of truth for persisted series identities and
labels. A scan selects indexes in its pinned manifest whose time ranges
overlap the assigned sample SSTs. It discovers matching `(table_id, tsid)`
pairs from those indexes and reads points for the selected IDs. Sample rows
determine point visibility. Unflushed memtables supply their own labels.

With no applicable index, the scan discovers no persisted series. If an
applicable index fails to open or read, the scan returns the error. This
also applies to v1.4.0-beta.1 files with embedded sparse keys. Restoring
sample SSTs without their indexes can therefore hide data without an error.

After repartitioning, an index rebuild can find no series matching the new
rule. It removes the input indexes without writing a replacement. The
sample SSTs can remain until compaction, whether the target kept the source
region ID or received a new one. Sample compaction runs independently and
does not check index coverage or rebuild labels.

### Publication and expiration

Since v1.4.0-beta.1, regular and bulk flushes publish samples and their
indexes in the same manifest edit. Sample compaction can combine points
from several indexes, and one index can serve several sample SSTs.

An expired index can retire through TTL only when its end is strictly
earlier than the oldest visible sample SST's start. This bound includes
shared SSTs and expired SSTs awaiting removal. Maintenance rechecks the
bound under the manifest lock. With no sample SSTs, normal TTL applies.

The reader supplies null for newly added nullable labels absent from the
build-time dictionary.

## Wire specification

The header and `NXSERIES` trailer both carry the file version, 2 for current
writers. Region manifests containing series indexes must record
`catalog_tail_size`. Keep each series index with the samples it covers.

Each row represents one `(table_id, tsid)` pair. The Arrow schema consists of
`__table_id`, `__tsid`, `__series_row_count`, and the nullable UTF-8 labels in
build-time dictionary order. For samples, see the [samples format](mito-samples.md).

## Inline catalog

The final part contains mapping pages and one length-delimited UTF-8 JSON object
after its root. An empty index consists of a single catalog-bearing part with a
zero-count summary and no root. Part positions in the JSON `parts` array determine
their ordinals. The descriptor has the following fields.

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

`time_bounds` describes the per-series time bounds. `unit` is one of `Second`,
`Millisecond`, `Microsecond`, or `Nanosecond`, and `granularity` is a positive
number of units. Part summaries hold
inclusive series bounds for pruning. Adjacent legacy parts may share a bound. The empty summary
uses zero bounds. The part count must match the region inventory, and readers
check the bounds against each accessed part's trailer. The per-part series count
identifies an empty part and is checked against the block counts on a full scan.
The region manifest supplies file time bounds. Readers can skip unknown JSON
fields.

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

All fixed-width integers are little-endian. Offsets are absolute from the start
of the part; ranges are half-open. There is
no alignment padding. A string is `length <u64>` followed by that many UTF-8
bytes. Parse fields explicitly; Rust struct layout, `usize`, and enum declaration
order are not wire contracts. Reject trailing bytes in decoded structures.

### Header

| Field | Bytes | Value |
| --- | ---: | --- |
| Magic | 8 | ASCII `GTSERIES` |
| File version | 4 | 2 |
| Reserved | 4 | Zero |

### Column payloads

An artifact indexes series in one certified Narthex window. Each record contains the following fields.

| Logical column | Type | Storage |
| --- | --- | --- |
| `__table_id` | UInt32 | One constant in each block descriptor |
| `__tsid` | UInt64 | Independently encoded column chunk |
| `__series_row_count` | UInt64 | Independently encoded column chunk |
| Minimum timestamp | Int64 | Independently encoded column chunk |
| Maximum timestamp | Int64 | Independently encoded column chunk |
| Tag columns | Nullable UTF-8 | Independent dictionary/code chunks |

Group records from one table into a block, using a writer row limit that defaults
to 8,192. This is a packing choice, not a wire-format limit: every block records
its actual number of series. A writer can use another limit without changing
the file version, provided the encoded counts and payload sizes remain supported.
Readers must not assume that blocks contain 8,192 rows. Write each stored column
as an independent encoded and compressed chunk, then continue with the next
block. Chunks have no inline header: their locations, lengths, and codecs are recorded in the later [metadata pages](#metadata-pages).

Records are ordered numerically by `(__table_id, __tsid)`. The first ID
distinguishes logical tables. Within a table, Narthex assumes that TSIDs
uniquely identify label sets. An ID collision can combine samples with different
labels. Index merges retain the first matching label set and combine counts
and time bounds. Prepared scans read the requested tag columns directly.

The row count records input rows aggregated for each identifier. Tags are constant
for that identifier under the uniqueness assumption. The count is not necessarily
the query-visible row count after deduplication or snapshot filtering.

The minimum and maximum timestamps are inclusive bounds of the input rows
aggregated for the identifier. A stored value `q` stands for `q * granularity`
in `unit`, and is written as the u64 bit pattern of the i64 `q`. Writers use
the time index unit and a granularity of 60 seconds, rounding minimums down and
maximums up, so the bounds contain every input row. A series may have no
sample at some instants between its bounds. Readers round a scan range outward
into `unit` and compare it with `q * granularity`, saturating on overflow. The region manifest records file time
coverage. These two columns are not part of the logical schema readers expose.
Readers also accept version 1 artifacts, which have neither these columns nor
`time_bounds`. A scan never prunes their series by time, and an index merge
uses the source file's time range as the bounds of each of their series.
Tags named `job` and `instance` are ordinary tag columns, not dedicated
identifier components.

#### Integer encoding 1

Start each chunk with `previous = 0`. For each value, compute wrapping u64
subtraction from the previous value, reinterpret the result as i64,
ZigZag-encode it, and write an unsigned base-128 varint. The previous value
becomes the current value. Decoding
uses wrapping addition after reversing ZigZag. This preserves all UInt64 values,
including differences beyond the signed range.

A varint has seven low data bits per byte and the high continuation bit. It is
at most ten bytes; the tenth byte can contain only bit zero and cannot continue.
The writer uses the shortest representation. Decode exactly the block's number
of series and reject truncation, overflow, and trailing bytes. TSID values must
be strictly increasing and agree with the descriptor's first/last values.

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

Entry zero is null; remaining entries are distinct non-null strings in
first-occurrence order. Null cannot occur at another entry. The empty string is
a non-null entry with zero bytes. Dictionary length includes its count and entry
framing. Codes must be in range; the dictionary and code streams must each be
consumed exactly.

### Metadata pages

The metadata is a tree that maps identifier ranges to column locations:

- A **leaf page** describes data blocks and where their column chunks are stored.
- An **internal page** points to other metadata pages, with an identifier range
  for each child so the reader can skip unrelated children.
- The **root page** is the tree's entrypoint, referenced by the trailer. It is
  either a leaf or an internal page; there is no separate root page encoding.

Versions 1 and 2 use depth 0 for an empty final part, depth 1 for a leaf root, and
depth 2 for an internal root. Internal pages cannot occur below the root.

Each page is encoded and compressed independently. The diagrams below show its
**decoded bytes**. The stored bytes are the compressed form of that entire page;
the kind and entry count are inside the compressed payload. The parent's page
reference supplies the location, lengths and codecs needed to read it.
For the root, that reference is in the trailer.

#### Leaf page

A leaf uses kind 0. Its entry count is the number of block descriptors, not the
number of series. Block descriptors have variable length because their column
names and label statistics have variable length.

```text
┌───────────────────────────────────────────────────────┐
│ kind = 0                                        u32   │
│ entry_count = N                                 u64   │
├───────────────────────────────────────────────────────┤
│ Block descriptor 0                                    │
│   table_id                                      u32   │
│   first_tsid, last_tsid                         2 × u64│
│   num_series, num_columns                       2 × u32│
│   Column descriptor 0                                │
│     reference tag and ordinal (labels only)           │
│     payload reference                       24 bytes  │──→ column chunk
│     null_count, statistics_kind                 2 × u32│    in payload area
│     optional label min/max strings                    │
│   ...                                                 │
│   Column descriptor num_columns - 1                   │
├───────────────────────────────────────────────────────┤
│ ...                                                   │
│ Block descriptor N - 1                                │
└───────────────────────────────────────────────────────┘
```

The leaf contains locations and statistics, not the column values themselves.
Its table ID supplies the constant `__table_id` value for each series in a block.
The exact descriptor fields are specified under [Block descriptor](#block-descriptor).

#### Internal page

An internal page uses kind 1. Its entry count is the number of child metadata
pages. Each entry is a fixed-size 48-byte page reference:

```text
┌───────────────────────────────────────────────────────┐
│ kind = 1                                        u32   │
│ entry_count = N                                 u64   │
├───────────────────────────────────────────────────────┤
│ Child page reference 0                       48 bytes │
│   first = (table_id, tsid)                    12 bytes │
│   last  = (table_id, tsid)                    12 bytes │
│   payload reference                          24 bytes │──→ child page
├───────────────────────────────────────────────────────┤
│ ...                                                   │
│ Child page reference N - 1                    48 bytes │
└───────────────────────────────────────────────────────┘
```

An internal page's decoded size is `12 + N × 48` bytes. It is always the root and all its children are leaves. An internal page has no
block descriptors or column data. At the 65,536-byte page limit, the root holds
at most `floor((65536 - 12) / 48) = 1365` leaf references.

#### Root page and traversal example

If all block descriptors fit in one leaf, that leaf is also the root and the
trailer records depth 1. Otherwise the root is an internal page and the trailer
records depth 2: root → leaves. An empty index records depth 0.

For example, four data blocks can be indexed by two leaves and an internal root.
The ranges below are inclusive `(table_id, tsid)` bounds; they do not imply that
every ID between the endpoints exists.

```text
Trailer: depth = 2
  root reference: [(7,10), (7,49)]
    │
    ▼
  Root R: internal page, kind = 1, entry_count = 2
    ├─ reference [(7,10), (7,29)] ──→ Leaf A: kind = 0, entry_count = 2
    │                                  ├─ Block 0: table 7, TSIDs [10,19]
    │                                  └─ Block 1: table 7, TSIDs [20,29]
    └─ reference [(7,30), (7,49)] ──→ Leaf B: kind = 0, entry_count = 2
                                       ├─ Block 2: table 7, TSIDs [30,39]
                                       └─ Block 3: table 7, TSIDs [40,49]

Physical order, from payload_end to end of part:
  [compressed Leaf A] [compressed Leaf B] [compressed Root R] [Trailer]
```

To find `(7,35)`, read the trailer and Root R, then follow only the reference to
Leaf B. Its Block 2 descriptor locates the TSID and requested label/count chunks
in the earlier column payload area. Decode the TSID chunk to find the exact row;
metadata bounds only identify a candidate block. Leaf A and Block 3's payloads
are not needed.

The root's own bounds and storage reference live in the trailer; its page bytes
have exactly the leaf or internal layout above. At depth 2 the writer emits all
leaves and then the internal root. At depth 1 it emits only the single leaf.

#### Page ordering and size limits

Pages are nonempty. A leaf's bounds are its first/last block bounds; an internal
page's bounds are its first/last child bounds. Child key ranges are strictly
ordered and disjoint, as are block ranges. Children physically precede their
parent and their stored ranges do not overlap. Columns within a leaf are likewise
physically ordered and non-overlapping.

Pages target 65,536 decoded bytes including the 12-byte prefix. A descriptor
never straddles pages. A descriptor larger than the target gets its own leaf,
capped at 8 MiB including framing; a larger descriptor fails the build. Internal
pages never exceed 65,536 decoded bytes. Stored pages are capped at 8 MiB plus
64 KiB. Readers validate sizes and counts before allocating or decompressing.

#### Payload reference

Every column chunk and metadata page has this 24-byte reference:

| Field | Bytes | Meaning |
| --- | ---: | --- |
| Offset | 8 | Absolute location of stored bytes |
| Stored length | 4 | Bytes to fetch |
| Decoded length | 4 | Bytes after decompression, before decoding |
| Encoding ID | 2 | Column or metadata encoding, according to context |
| Compression ID | 2 | Compression of the encoded payload |
| Reserved | 4 | Zero |

The offset is u64, so a payload can start beyond the 4 GiB boundary. The two u32
lengths limit a single stored or decoded payload to at most `2^32 - 1` bytes;
they do not limit the whole part to 4 GiB. File length and `payload_end` are also
u64. This version keeps u32 payload lengths because chunks and pages have much
smaller bounded sizes. Check `offset + stored_length` in u64 with overflow
handling, and validate decoded sizes before converting to allocation sizes.

Decompression must produce exactly
the declared length. Encoding and compression are independent: encode first,
compress second. Compression parameters needed for decoding must be in the codec
frame; the Zstd level is a writer choice, not a decoding requirement.

#### Page reference

A page reference is 48 bytes: `first table ID <u32>`, `first TSID <u64>`,
`last table ID <u32>`, `last TSID <u64>`, then a 24-byte payload reference.
Bounds are inclusive. Compare identifiers as integer pairs, not by the byte
ordering of their little-endian representation.

#### Block descriptor

A block contains series from one table; its actual row count is recorded below.
The writer defaults to 8,192 series per block. A table boundary ends the current
block without necessarily ending the part. The decoded block descriptor has the
following fields in order:

| Field | Encoding |
| --- | --- |
| Table ID | u32 |
| First and last TSID | u64 each, inclusive |
| Number of series | u32, nonzero |
| Number of stored columns | u32 |
| Column descriptors | Repeated in logical-schema order, excluding table ID |

Each column descriptor contains `payload <24-byte reference>`,
`null_count <u32>`, and `statistics_kind <u32>`. Statistics kind 0 has no extra
fields; kind 1 adds minimum and maximum non-null strings, in that order. Only
tag columns use kind 1. String bounds use UTF-8 byte lexicographic order.

TSID, row count, minimum timestamp, and maximum timestamp are mandatory
positional columns, in that order. Each label descriptor
starts with a u8 reference tag before its payload reference. Tag 0 is followed
by a u32 dictionary ordinal. Tag 1 is reserved for a future inline UTF-8 name
encoded as a u64 length and bytes. Current readers reject unsupported reference
tags. Label ordinals increase within each block.

The four positional columns are non-null. An all-null tag column can
be omitted; its logical values are all null
and its inferred null count equals the number of series. A present tag chunk
may omit its string bounds to fit the metadata page. Readers skip
bounds-based pruning for that tag. Null and the empty string are distinct.
Dictionary names and physical IDs must be unique.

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

The root ends immediately before the catalog or extension area. The optional
extension lies immediately before the trailer. Readers validate its bounds
before skipping it. Page ranges lie in the metadata area, and column ranges
lie between the header and `payload_end`. Series Zstd writers disable the
frame content checksum.

## Codec selection and evolution

Encoding IDs have separate column and metadata namespaces. IDs are explicitly
assigned and never reused. Versions 1 and 2 support:

| Namespace | ID | Meaning |
| --- | ---: | --- |
| Column encoding | 1 | Wrapping delta, ZigZag, unsigned varint integer stream |
| Column encoding | 2 | Nullable UTF-8 dictionary and unsigned varint codes |
| Metadata encoding | 1 | Block descriptors / page references defined above |
| Compression | 0 | None; stored length equals decoded length |
| Compression | 1 | Zstd frame |

Compression 0 stores encoded bytes without compression. Compression 1 stores
a Zstd frame; its level does not affect the decoding contract.

Changing the writer's block row limit (for example, from 8,192 to 16,384) requires
no codec ID, trailer extension, or file-version change: the block descriptor
already supplies the actual row count. The same applies to part rollover choices.
These choices remain subject to field-width and reader resource limits. They
are distinct from changing the serialized structure of a descriptor or trailer.

A new encoding gets a new ID and its own documented payload interpretation;
it can coexist with older encodings in the same file. A codec can define its
own payload prefix for parameters. A new compression method likewise receives
a new ID. Neither change requires rewriting the outer layout. Changing the outer structures or the meaning of an existing field
requires a new file version. Reserved fields must remain zero in versions 1 and 2.

Unknown versions, reserved bits, or metadata codecs fail open/read explicitly.
An unknown column codec may be skipped when its column is neither projected nor
needed for filtering; attempting to read it returns an unsupported-codec error.
It must never be interpreted as null or silently decoded with a default codec.

## Format limits

Versions 1 and 2 use depth 0 for an empty final part, depth 1 for a leaf root, and
depth 2 for an internal root. At most 1,365 leaf references fit in the root. An
artifact may use additional parts when that limit is reached.
Part size and block packing choices do not alter the wire layout.

An individual column chunk is capped at 64 MiB decoded and 64 MiB plus 1 MiB
stored. A block contains at most 8,388,608 series. Mapping pages and JSON can span multiple bounded range reads.
Offsets, lengths, and counts must fit their enclosing areas without arithmetic
overflow. Counts must not imply allocations larger than the enclosing decoded
payload permits.
