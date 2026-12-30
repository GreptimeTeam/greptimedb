// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Reading a JSON path index blob.

use std::cmp::Ordering;
use std::mem::size_of;
use std::ops::Range;

use bytes::Bytes;
use roaring::RoaringBitmap;

use crate::json_path::Edge;
use crate::json_path::format;
use crate::json_path::format::{Header, NodeRecord, POSTING_CRC_LEN};

// Bound decoded segment vectors, output range vectors, and roaring scratch.
// A lookup can hold two roaring postings or one posting and an output at once.
const MAX_DECODE_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const MAX_DECODE_SEGMENTS: usize = MAX_DECODE_BYTES / std::mem::size_of::<u32>();
const MAX_RANGES: usize = MAX_DECODE_BYTES / std::mem::size_of::<Range<u64>>();

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct BlobLayout {
    pub header: Range<usize>,
    pub postings: Range<usize>,
}

#[cfg(test)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct BlobStats {
    pub format_version: u8,
    pub column_id: u32,
    pub total_rows: u64,
    pub segment_count: u32,
    pub node_count: u32,
    pub field_count: u32,
    pub blob_bytes: usize,
    pub header_bytes: usize,
    pub dict_bytes: usize,
    pub node_table_bytes: usize,
    pub postings_bytes: usize,
    /// Nodes per posting kind: all, single, bitset, roaring.
    pub posting_kinds: [u32; 4],
    /// Number of distinct posting bodies.
    pub unique_postings: u32,
    /// Bytes held by the distinct posting bodies.
    pub unique_posting_bytes: u64,
    /// Nodes that share their body with an earlier node.
    pub shared_nodes: u32,
    /// Bytes that a blob without sharing would have stored again.
    pub shared_posting_bytes: u64,
}

/// Answers presence queries of one column of one SST.
///
/// A directory borrows the blob it was parsed from. Parsing checks the identity
/// of the index (column id, row count), the format version, every section
/// checksum and the structural invariants of the trie and the field dictionary.
/// An untrusted directory is rejected; a bad posting section makes lookups
/// requiring dense postings unknown, including when needed to check an ancestor.
pub struct Directory<'a> {
    header: Header,
    record_len: usize,
    field_keys: &'a [u8],
    field_offsets: &'a [u8],
    node_table: &'a [u8],
    postings: &'a [u8],
    postings_usable: bool,
}

/// Outcome of looking for the child reached through one edge.
enum Child {
    Found(u32),
    Absent,
}

/// Decoded segments of one node.
enum Segments {
    /// Every segment of the blob.
    All,
    /// One segment, inlined in the node record.
    Single(u32),
    Set(Vec<u32>),
}

/// A validated posting of one node.
pub(crate) enum Posting<'a> {
    All,
    Single(u32),
    Bitset(&'a [u8]),
    Roaring(RoaringBitmap),
}

impl Posting<'_> {
    fn contains(&self, segment: u32) -> bool {
        match self {
            Self::All => true,
            Self::Single(value) => *value == segment,
            Self::Bitset(bits) => bits[segment as usize / 8] & (1 << (segment % 8)) != 0,
            Self::Roaring(bitmap) => bitmap.contains(segment),
        }
    }

    /// Number of segments the posting holds.
    pub(crate) fn cardinality(&self, segment_count: u32) -> u64 {
        match self {
            Self::All => u64::from(segment_count),
            Self::Single(_) => 1,
            Self::Bitset(bits) => bits.iter().map(|byte| u64::from(byte.count_ones())).sum(),
            Self::Roaring(bitmap) => bitmap.len(),
        }
    }

    /// Calls `visit` for every segment of the posting in ascending order.
    pub(crate) fn for_each_segment(
        &self,
        segment_count: u32,
        mut visit: impl FnMut(u32) -> Option<()>,
    ) -> Option<()> {
        match self {
            Self::All => {
                for segment in 0..segment_count {
                    visit(segment)?;
                }
                Some(())
            }
            Self::Single(segment) => visit(*segment),
            Self::Bitset(bits) => bitset_segments_try(bits, segment_count, visit),
            Self::Roaring(bitmap) => {
                for segment in bitmap {
                    visit(segment)?;
                }
                Some(())
            }
        }
    }

    /// Whether every segment of this posting is also in `parent`.
    pub(crate) fn is_subset_of(&self, parent: &Self, segment_count: u32) -> bool {
        match (self, parent) {
            (_, Self::All) => true,
            (Self::All, _) => parent.cardinality(segment_count) == u64::from(segment_count),
            (Self::Single(segment), _) => parent.contains(*segment),
            (_, Self::Single(segment)) => {
                self.cardinality(segment_count) == 1 && self.contains(*segment)
            }
            (Self::Bitset(child), Self::Bitset(parent)) => child
                .iter()
                .zip(parent.iter())
                .all(|(child, parent)| child & !parent == 0),
            (Self::Bitset(child), Self::Roaring(_)) => {
                child.iter().enumerate().all(|(index, &byte)| {
                    (0..8).all(|bit| {
                        byte & (1 << bit) == 0 || parent.contains((index * 8 + bit) as u32)
                    })
                })
            }
            (Self::Roaring(child), Self::Bitset(_)) => {
                child.iter().all(|segment| parent.contains(segment))
            }
            // The run decoder can leave a >4096-value Array container, while
            // is_subset assumes Bitmap containers cannot be subsets of Arrays.
            (Self::Roaring(child), Self::Roaring(parent)) => {
                child.intersection_len(parent) == child.len()
            }
        }
    }
}

impl<'a> Directory<'a> {
    /// Parses the whole blob of `column_id` holding `total_rows` rows.
    pub fn parse(blob: &'a [u8], column_id: u32, total_rows: u64) -> Option<Self> {
        Self::parse_inner(blob, Some(column_id), Some(total_rows), false)
    }

    fn parse_inner(
        blob: &'a [u8],
        column_id: Option<u32>,
        total_rows: Option<u64>,
        allow_prefix: bool,
    ) -> Option<Self> {
        let header = format::parse_header(blob)?;
        if column_id.is_some_and(|column_id| column_id != header.column_id) {
            return None;
        }
        if total_rows.is_some_and(|total_rows| total_rows != header.total_rows) {
            return None;
        }
        if header.segment_count != format::segment_count(header.total_rows, header.granularity)? {
            return None;
        }
        if header.node_count == 0 || header.granularity == 0 {
            return None;
        }
        let record_len = format::node_record_len(&header.widths);
        if record_len.checked_mul(header.node_count as usize)? != header.node_table_len as usize {
            return None;
        }
        if header.field_count == 0 {
            if header.dict_keys_len != 0 || header.dict_offsets_len != 0 {
                return None;
            }
        } else {
            let expected =
                (header.field_count as usize + 1).checked_mul(header.widths.dict_off.len())?;
            if expected != header.dict_offsets_len as usize {
                return None;
            }
        }
        let directory_end = header.directory_end()?;
        if header.postings_offset != directory_end as u64 {
            return None;
        }
        let postings_len = usize::try_from(header.postings_len).ok()?;
        let postings_end = directory_end.checked_add(postings_len)?;
        if blob.len() < directory_end || blob.len() > postings_end {
            return None;
        }
        if !allow_prefix && blob.len() != postings_end {
            return None;
        }

        let field_keys =
            blob.get(format::HEADER_LEN..format::HEADER_LEN + header.dict_keys_len as usize)?;
        let field_offsets = blob.get(
            format::HEADER_LEN + header.dict_keys_len as usize
                ..directory_end - header.node_table_len as usize,
        )?;
        let node_table = blob.get(directory_end - header.node_table_len as usize..directory_end)?;
        let mut dict_crc = crc32fast::Hasher::new();
        dict_crc.update(field_keys);
        dict_crc.update(field_offsets);
        if dict_crc.finalize() != header.dict_crc {
            return None;
        }
        if crc32fast::hash(node_table) != header.node_crc {
            return None;
        }
        Self::check_dictionary(&header, field_keys, field_offsets)?;
        Self::check_topology(&header, record_len, node_table)?;

        let postings = blob.get(directory_end..blob.len().min(postings_end))?;
        let postings_usable =
            postings.len() == postings_len && crc32fast::hash(postings) == header.postings_crc;
        Some(Directory {
            header,
            record_len,
            field_keys,
            field_offsets,
            node_table,
            postings,
            postings_usable,
        })
    }

    /// Checks that the field names are UTF-8, sorted, unique and covered by the
    /// offsets.
    fn check_dictionary(header: &Header, keys: &[u8], offsets: &[u8]) -> Option<()> {
        let mut previous_end = 0usize;
        let mut previous: Option<&[u8]> = None;
        for index in 0..header.field_count as usize {
            let start = usize::try_from(header.widths.dict_off.read(offsets, index)?).ok()?;
            let end = usize::try_from(header.widths.dict_off.read(offsets, index + 1)?).ok()?;
            if start != previous_end || end < start {
                return None;
            }
            let key = keys.get(start..end)?;
            std::str::from_utf8(key).ok()?;
            if previous.is_some_and(|previous| previous >= key) {
                return None;
            }
            previous = Some(key);
            previous_end = end;
        }
        if previous_end != keys.len() {
            return None;
        }
        Some(())
    }

    /// Checks the breadth-first node layout, the child order and the edge kinds.
    fn check_topology(header: &Header, record_len: usize, node_table: &[u8]) -> Option<()> {
        let mut cursor = 1usize;
        for node in 0..header.node_count {
            let record = format::read_node(node_table, &header.widths, record_len, node)?;
            if node == 0 {
                if record.kind != format::NODE_ROOT
                    || record.posting != format::POSTING_ALL
                    || record.post_len != 0
                    || record.post_offset != 0
                {
                    return None;
                }
            } else {
                if !format::is_edge_kind(record.kind) || !format::is_posting_kind(record.posting) {
                    return None;
                }
                if record.kind == format::NODE_FIELD
                    && record.key as usize >= header.field_count as usize
                {
                    return None;
                }
                if record.kind == format::NODE_ARRAY && record.key != 0 {
                    return None;
                }
                // The all and single postings are inlined in the record and
                // must not point at a body; the dense ones must.
                let inlined = inline_posting(&record, header);
                if inlined == Some(false) {
                    return None;
                }
                let body_end = record.post_offset.checked_add(record.post_len)?;
                if inlined.is_none()
                    && (record.post_len < POSTING_CRC_LEN || body_end > header.postings_len)
                {
                    return None;
                }
            }
            if record.first_child as usize != cursor {
                return None;
            }
            if cursor <= node as usize {
                return None;
            }
            cursor = cursor.checked_add(record.child_count as usize)?;
            if cursor > header.node_count as usize {
                return None;
            }
            let mut previous: Option<(u8, u32)> = None;
            for child in record.first_child..record.first_child + record.child_count {
                let child = format::read_node(node_table, &header.widths, record_len, child)?;
                let key = (child.kind, child.key);
                if previous.is_some_and(|previous| previous >= key) {
                    return None;
                }
                previous = Some(key);
            }
        }
        if cursor != header.node_count as usize {
            return None;
        }
        Some(())
    }

    /// Candidate row ranges in which the path may be present.
    ///
    /// At granularity one the ranges are exact; otherwise, each matching segment
    /// may include rows where the path is absent.
    ///
    /// `None` means "unknown": a needed posting is missing, invalid, too
    /// expensive to decode, or inconsistent with its parent. A caller must
    /// keep such rows as candidates. `Some` of an empty vector means the path is
    /// exactly absent. The empty path is not indexed and always reports `None`.
    pub fn lookup(&self, path: &[Edge<'_>]) -> Option<Vec<Range<u64>>> {
        if path.is_empty() {
            return None;
        }
        let mut node = 0u32;
        let mut parent = self.node(node)?;
        for edge in path {
            node = match self.find_child(node, *edge)? {
                Child::Found(child) => child,
                Child::Absent => return Some(Vec::new()),
            };
            let child = self.node(node)?;
            if !self.consistent_child(&parent, &child)? {
                return None;
            }
            parent = child;
        }
        let record = parent;
        let segments = self.decode_segments(&record)?;
        ranges(&segments, self.header.granularity, self.header.total_rows)
    }

    /// Field name of dictionary key `key`.
    pub(crate) fn field_key(&self, key: u32) -> Option<&'a [u8]> {
        let start = usize::try_from(
            self.header
                .widths
                .dict_off
                .read(self.field_offsets, key as usize)?,
        )
        .ok()?;
        let end = usize::try_from(
            self.header
                .widths
                .dict_off
                .read(self.field_offsets, key as usize + 1)?,
        )
        .ok()?;
        self.field_keys.get(start..end)
    }

    /// Record of `node`.
    pub(crate) fn node(&self, node: u32) -> Option<NodeRecord> {
        if node >= self.header.node_count {
            return None;
        }
        format::read_node(self.node_table, &self.header.widths, self.record_len, node)
    }

    /// Finds the child of `parent` reached through `edge`.
    fn find_child(&self, parent: u32, edge: Edge<'_>) -> Option<Child> {
        let record = self.node(parent)?;
        let mut low = record.first_child;
        let mut high = record.first_child.checked_add(record.child_count)?;
        while low < high {
            let middle = low + (high - low) / 2;
            let child = self.node(middle)?;
            let key: &[u8] = if child.kind == format::NODE_FIELD {
                self.field_key(child.key)?
            } else {
                &[]
            };
            match compare_edge(child.kind, key, edge) {
                Ordering::Less => low = middle + 1,
                Ordering::Greater => high = middle,
                Ordering::Equal => return Some(Child::Found(middle)),
            }
        }
        Some(Child::Absent)
    }

    /// Identical postings and an ALL parent prove the relation without bodies.
    fn consistent_child(&self, parent: &NodeRecord, child: &NodeRecord) -> Option<bool> {
        if parent.posting == format::POSTING_ALL
            || (parent.posting == child.posting
                && parent.post_offset == child.post_offset
                && parent.post_len == child.post_len)
        {
            return Some(true);
        }
        let parent = self.posting(parent)?;
        let child = self.posting(child)?;
        Some(child.is_subset_of(&parent, self.header.segment_count))
    }

    /// Validates the posting of `record` and returns its decoded form.
    pub(crate) fn posting(&self, record: &NodeRecord) -> Option<Posting<'a>> {
        match record.posting {
            format::POSTING_ALL => {
                inline_all(record, self.header.segment_count)?;
                Some(Posting::All)
            }
            format::POSTING_SINGLE => {
                inline_single(record, self.header.segment_count)?;
                Some(Posting::Single(u32::try_from(record.post_offset).ok()?))
            }
            format::POSTING_BITSET if self.postings_usable => {
                let payload = self.posting_payload(record)?;
                bitset_segments(payload, self.header.segment_count, |_| ())?;
                Some(Posting::Bitset(payload))
            }
            format::POSTING_ROARING if self.postings_usable => {
                let payload = self.posting_payload(record)?;
                Some(Posting::Roaring(roaring_segments(
                    payload,
                    self.header.segment_count,
                )?))
            }
            _ => None,
        }
    }

    /// Decodes the posting of `record`, verifying the checksum of its body.
    ///
    /// `POSTING_ALL` and `POSTING_SINGLE` are inlined in the record and need no
    /// body, so they answer even when the posting section is not attached yet.
    fn decode_segments(&self, record: &NodeRecord) -> Option<Segments> {
        match record.posting {
            format::POSTING_ALL => {
                inline_all(record, self.header.segment_count)?;
                Some(Segments::All)
            }
            format::POSTING_SINGLE => {
                inline_single(record, self.header.segment_count)?;
                let segment = u32::try_from(record.post_offset).ok()?;
                Some(Segments::Single(segment))
            }
            format::POSTING_BITSET | format::POSTING_ROARING if self.postings_usable => {
                let payload = self.posting_payload(record)?;
                let segments = match record.posting {
                    format::POSTING_BITSET => {
                        let count = bitset_cardinality(payload, self.header.segment_count)?;
                        decode_bitset(payload, self.header.segment_count, count)?
                    }
                    _ => decode_roaring(payload, self.header.segment_count)?,
                };
                Some(Segments::Set(segments))
            }
            _ => None,
        }
    }

    /// Checks the checksum of the posting body of `record` and returns it.
    fn posting_payload(&self, record: &NodeRecord) -> Option<&'a [u8]> {
        let start = usize::try_from(record.post_offset).ok()?;
        let len = usize::try_from(record.post_len).ok()?;
        if len > MAX_DECODE_BYTES.checked_add(POSTING_CRC_LEN as usize)? {
            return None;
        }
        let body = self.postings.get(start..start.checked_add(len)?)?;
        let (checksum, payload) = body.split_at_checked(POSTING_CRC_LEN as usize)?;
        if crc32fast::hash(payload) != u32::from_le_bytes(checksum.try_into().ok()?) {
            return None;
        }
        Some(payload)
    }

    /// Column this directory indexes.
    pub(crate) fn column_id(&self) -> u32 {
        self.header.column_id
    }

    /// Rows covered by this index.
    pub(crate) fn total_rows(&self) -> u64 {
        self.header.total_rows
    }

    /// Rows per segment.
    pub(crate) fn granularity(&self) -> u32 {
        self.header.granularity
    }

    /// Number of segments needed to cover the rows.
    pub(crate) fn segment_count(&self) -> u32 {
        self.header.segment_count
    }

    /// Whether the posting bodies are present and verified.
    pub(crate) fn has_postings(&self) -> bool {
        self.postings_usable
    }
}

/// A validated JSON path index blob that owns its bytes.
///
/// All four sections share the original allocation. Only the initial parse
/// validates the dictionary, trie topology and checksums.
pub struct OwnedDirectory {
    header: Header,
    record_len: usize,
    field_keys: Bytes,
    field_offsets: Bytes,
    node_table: Bytes,
    postings: Bytes,
    postings_usable: bool,
}

impl OwnedDirectory {
    /// Retains the same fallback semantics as [`Directory::parse`] when the
    /// posting section is damaged but the directory itself is valid.
    pub fn parse(blob: Bytes, column_id: u32, total_rows: u64) -> Option<Self> {
        let directory = Directory::parse(&blob, column_id, total_rows)?;
        Some(Self {
            header: directory.header,
            record_len: directory.record_len,
            field_keys: blob.slice_ref(directory.field_keys),
            field_offsets: blob.slice_ref(directory.field_offsets),
            node_table: blob.slice_ref(directory.node_table),
            postings: blob.slice_ref(directory.postings),
            postings_usable: directory.postings_usable,
        })
    }

    /// Borrows the validated directory without copying or revalidating it.
    pub fn as_directory(&self) -> Directory<'_> {
        Directory {
            header: self.header,
            record_len: self.record_len,
            field_keys: &self.field_keys,
            field_offsets: &self.field_offsets,
            node_table: &self.node_table,
            postings: &self.postings,
            postings_usable: self.postings_usable,
        }
    }

    /// Whether the posting bodies are present and verified.
    pub fn has_postings(&self) -> bool {
        self.postings_usable
    }

    /// Directory and complete blob size, counting shared sections once.
    pub fn memory_usage(&self) -> usize {
        size_of::<Self>()
            + format::HEADER_LEN
            + self.field_keys.len()
            + self.field_offsets.len()
            + self.node_table.len()
            + self.postings.len()
    }
}

/// Checks that `record` inlines a `POSTING_ALL`, which needs no body.
fn inline_all(record: &NodeRecord, segment_count: u32) -> Option<()> {
    (record.post_offset == 0 && record.post_len == 0 && segment_count != 0).then_some(())
}

/// Checks that `record` inlines a `POSTING_SINGLE` of an existing segment.
fn inline_single(record: &NodeRecord, segment_count: u32) -> Option<()> {
    let segment = u32::try_from(record.post_offset).ok()?;
    (record.post_len == 0 && segment < segment_count).then_some(())
}

/// Whether the posting of `record` is one of the inlined encodings, and whether
/// its record fields describe it correctly.
fn inline_posting(record: &NodeRecord, header: &Header) -> Option<bool> {
    match record.posting {
        format::POSTING_ALL => Some(inline_all(record, header.segment_count).is_some()),
        format::POSTING_SINGLE => Some(inline_single(record, header.segment_count).is_some()),
        _ => None,
    }
}

/// Orders a child edge against the edge being searched for.
fn compare_edge(kind: u8, key: &[u8], edge: Edge<'_>) -> Ordering {
    let kind_order = match edge {
        Edge::Field(_) => kind.cmp(&format::NODE_FIELD),
        Edge::ArrayElement => kind.cmp(&format::NODE_ARRAY),
    };
    if kind_order != Ordering::Equal {
        return kind_order;
    }
    match edge {
        Edge::Field(name) => key.cmp(name.as_bytes()),
        Edge::ArrayElement => Ordering::Equal,
    }
}

/// Calls `visit` for every segment of a bitset payload, which must be a
/// non-empty subset of `segment_count` segments.
fn bitset_segments(payload: &[u8], segment_count: u32, mut visit: impl FnMut(u32)) -> Option<()> {
    bitset_segments_try(payload, segment_count, |segment| {
        visit(segment);
        Some(())
    })
}

/// Calls `visit` for every segment of a bitset payload, stopping when `visit`
/// returns `None`.
fn bitset_segments_try(
    payload: &[u8],
    segment_count: u32,
    mut visit: impl FnMut(u32) -> Option<()>,
) -> Option<()> {
    if payload.len() != (segment_count as usize).div_ceil(8) || payload.len() > MAX_DECODE_BYTES {
        return None;
    }
    let mut seen = false;
    for (index, byte) in payload.iter().enumerate() {
        if *byte == 0 {
            continue;
        }
        for bit in 0..8 {
            if byte & (1 << bit) == 0 {
                continue;
            }
            let segment = index * 8 + bit;
            if segment >= segment_count as usize {
                return None;
            }
            seen = true;
            visit(segment as u32)?;
        }
    }
    seen.then_some(())
}

/// Number of segments a bitset payload of `segment_count` segments sets.
///
/// The bytes are counted rather than walked bit by bit, so the count is known
/// before the vector of the segments is allocated.
fn bitset_cardinality(payload: &[u8], segment_count: u32) -> Option<usize> {
    if payload.len() != (segment_count as usize).div_ceil(8) || payload.len() > MAX_DECODE_BYTES {
        return None;
    }
    let count = payload.iter().try_fold(0usize, |count, byte| {
        count.checked_add(byte.count_ones() as usize)
    })?;
    (count <= MAX_DECODE_SEGMENTS).then_some(count)
}

/// Bitset payload decoded into exactly the `count` segments it sets.
fn decode_bitset(payload: &[u8], segment_count: u32, count: usize) -> Option<Vec<u32>> {
    if count > MAX_DECODE_SEGMENTS {
        return None;
    }
    let mut segments = Vec::new();
    segments.try_reserve_exact(count).ok()?;
    let mut overflow = false;
    bitset_segments(payload, segment_count, |segment| {
        if segments.len() < count {
            segments.push(segment);
        } else {
            overflow = true;
        }
    })?;
    (!overflow && segments.len() == count).then_some(segments)
}

/// Validates run containers before the library allocates or expands them.
/// Arrays and bitmap cardinalities are validated by the library itself.
fn roaring_preflight(payload: &[u8], segment_count: u32) -> Option<u64> {
    const NO_RUN_COOKIE: u32 = 12346;
    const RUN_COOKIE: u16 = 12347;
    const ARRAY_LIMIT: usize = 4096;
    const BITMAP_BYTES: usize = 8 * 1024;
    const RUN_SCRATCH_BYTES: usize = 512 * 1024;

    let cookie = u32::from_le_bytes(payload.get(..4)?.try_into().ok()?);
    let (count, run_bits, descriptions_at) = if cookie == NO_RUN_COOKIE {
        let count =
            usize::try_from(u32::from_le_bytes(payload.get(4..8)?.try_into().ok()?)).ok()?;
        (count, None, 8usize)
    } else if cookie as u16 == RUN_COOKIE {
        let count = ((cookie >> 16) + 1) as usize;
        let end = 4usize.checked_add(count.div_ceil(8))?;
        (count, Some(payload.get(4..end)?), end)
    } else {
        return None;
    };
    if count == 0 || count > (u16::MAX as usize + 1) {
        return None;
    }
    let descriptions_end = descriptions_at.checked_add(count.checked_mul(4)?)?;
    let descriptions = payload.get(descriptions_at..descriptions_end)?;
    let mut pos = descriptions_end;
    if run_bits.is_none() || count >= 4 {
        pos = pos.checked_add(count.checked_mul(4)?)?;
        payload.get(..pos)?;
    }

    // Include header copies, container metadata, and the peak temporary run
    // intervals and Array reallocation in addition to the retained stores.
    let mut scratch = count
        .checked_mul(64 + 8)?
        .checked_add(count.div_ceil(8))?
        .checked_add(RUN_SCRATCH_BYTES)?;
    let mut previous_key = None;
    let mut cardinality = 0u64;
    for (index, description) in descriptions.as_chunks::<4>().0.iter().enumerate() {
        let key = u16::from_le_bytes([description[0], description[1]]);
        let base = u32::from(key) << 16;
        if previous_key.is_some_and(|previous| previous >= key) || base >= segment_count {
            return None;
        }
        previous_key = Some(key);
        let size = usize::from(u16::from_le_bytes([description[2], description[3]])) + 1;
        if size > (segment_count - base) as usize {
            return None;
        }
        cardinality = cardinality.checked_add(size as u64)?;
        if cardinality > MAX_DECODE_SEGMENTS as u64 {
            return None;
        }

        let is_run = run_bits.is_some_and(|bits| bits[index / 8] & (1 << (index % 8)) != 0);
        let store_bytes = if is_run {
            let runs = usize::from(u16::from_le_bytes(
                payload.get(pos..pos.checked_add(2)?)?.try_into().ok()?,
            ));
            pos = pos.checked_add(2)?;
            let end = pos.checked_add(runs.checked_mul(4)?)?;
            let intervals = payload.get(pos..end)?;
            pos = end;
            let mut previous_end = None;
            let mut actual = 0usize;
            let mut lengths = 0usize;
            for interval in intervals.as_chunks::<4>().0 {
                let start = u16::from_le_bytes([interval[0], interval[1]]);
                let len = u16::from_le_bytes([interval[2], interval[3]]);
                let end = start.checked_add(len)?;
                if previous_end.is_some_and(|previous| previous >= start)
                    || base + u32::from(end) >= segment_count
                {
                    return None;
                }
                previous_end = Some(end);
                lengths = lengths.checked_add(usize::from(len))?;
                actual = actual.checked_add(usize::from(len) + 1)?;
            }
            if actual != size {
                return None;
            }
            // roaring 0.10 chooses Array using the sum of lengths, omitting
            // one value per run; its Vec can grow to twice its final length.
            if lengths <= ARRAY_LIMIT {
                size.max(4).checked_mul(4)?
            } else {
                BITMAP_BYTES
            }
        } else {
            let bytes = if size <= ARRAY_LIMIT {
                size.checked_mul(2)?
            } else {
                BITMAP_BYTES
            };
            pos = pos.checked_add(bytes)?;
            payload.get(..pos)?;
            bytes
        };
        scratch = scratch.checked_add(store_bytes)?;
        if scratch > MAX_DECODE_BYTES {
            return None;
        }
    }
    (pos == payload.len()).then_some(cardinality)
}

/// Deserializes a preflighted, bounded roaring payload.
fn roaring_segments(payload: &[u8], segment_count: u32) -> Option<RoaringBitmap> {
    let declared = roaring_preflight(payload, segment_count)?;
    let mut input = payload;
    let bitmap = RoaringBitmap::deserialize_from(&mut input).ok()?;
    if !input.is_empty()
        || bitmap.is_empty()
        || bitmap.len() != declared
        || bitmap.max()? >= segment_count
    {
        return None;
    }
    Some(bitmap)
}

fn decode_roaring(payload: &[u8], segment_count: u32) -> Option<Vec<u32>> {
    let bitmap = roaring_segments(payload, segment_count)?;
    let mut segments = Vec::new();
    segments
        .try_reserve_exact(usize::try_from(bitmap.len()).ok()?)
        .ok()?;
    for segment in &bitmap {
        segments.push(segment);
    }
    Some(segments)
}

/// Row ranges of the segments, merged when they are adjacent.
fn ranges(segments: &Segments, granularity: u32, total_rows: u64) -> Option<Vec<Range<u64>>> {
    let stride = granularity as u64;
    match segments {
        Segments::All => {
            let mut ranges = Vec::with_capacity(1);
            if total_rows > 0 {
                ranges.push(0..total_rows);
            }
            Some(ranges)
        }
        Segments::Single(segment) => {
            let start = (*segment as u64).checked_mul(stride)?;
            if start >= total_rows {
                return None;
            }
            let end = start.saturating_add(stride).min(total_rows);
            Some(std::iter::once(start..end).collect())
        }
        Segments::Set(segments) => {
            let mut ranges: Vec<Range<u64>> = Vec::new();
            let mut previous: Option<u32> = None;
            for segment in segments {
                let start = (*segment as u64).checked_mul(stride)?;
                if start >= total_rows || previous.is_some_and(|previous| previous >= *segment) {
                    return None;
                }
                let end = start.saturating_add(stride).min(total_rows);
                match ranges.last_mut() {
                    Some(last) if last.end == start => last.end = end,
                    _ => {
                        if ranges.len() == MAX_RANGES {
                            return None;
                        }
                        if ranges.len() == ranges.capacity() {
                            let additional =
                                ranges.capacity().max(4).min(MAX_RANGES - ranges.len());
                            ranges.try_reserve_exact(additional).ok()?;
                        }
                        ranges.push(start..end);
                    }
                }
                previous = Some(*segment);
            }
            Some(ranges)
        }
    }
}

#[cfg(test)]
impl<'a> Directory<'a> {
    /// Parses a blob whose trailing posting section has not been read yet.
    ///
    /// A nested lookup may need a parent's dense posting to verify consistency
    /// along the path, even when the child's posting is inlined.
    pub(super) fn parse_prefix(blob: &'a [u8], column_id: u32, total_rows: u64) -> Option<Self> {
        Self::parse_inner(blob, Some(column_id), Some(total_rows), true)
    }

    /// Attaches the posting section of a blob read in two steps.
    ///
    /// `postings` must be exactly the posting section of this blob; its length
    /// and checksum must match the header.
    pub(super) fn attach_postings(&mut self, postings: &'a [u8]) -> bool {
        if postings.len() as u64 != self.header.postings_len {
            return false;
        }
        if crc32fast::hash(postings) != self.header.postings_crc {
            return false;
        }
        self.postings = postings;
        self.postings_usable = true;
        true
    }

    /// Byte ranges of the sections of the blob this directory describes.
    pub(super) fn layout(&self) -> BlobLayout {
        let header = &self.header;
        let node_end = header.directory_end().unwrap_or(format::HEADER_LEN);
        BlobLayout {
            header: 0..format::HEADER_LEN,
            postings: node_end..node_end + header.postings_len as usize,
        }
    }

    /// Number of trie nodes, including the root.
    pub(super) fn node_count(&self) -> u32 {
        self.header.node_count
    }

    /// Number of distinct field names.
    pub(super) fn field_count(&self) -> u32 {
        self.header.field_count
    }
}

#[cfg(test)]
pub(super) fn inspect(blob: &[u8]) -> Option<BlobStats> {
    use std::collections::HashSet;
    let directory = Directory::parse_inner(blob, None, None, false)?;
    let header = directory.header;
    let mut stats = BlobStats {
        format_version: format::FORMAT_VERSION,
        column_id: header.column_id,
        total_rows: header.total_rows,
        segment_count: header.segment_count,
        node_count: header.node_count,
        field_count: header.field_count,
        blob_bytes: blob.len(),
        header_bytes: format::HEADER_LEN,
        dict_bytes: header.dict_keys_len as usize + header.dict_offsets_len as usize,
        node_table_bytes: header.node_table_len as usize,
        postings_bytes: header.postings_len as usize,
        ..Default::default()
    };
    let mut seen: HashSet<(u8, u64, u64)> = HashSet::new();
    for node in 0..header.node_count {
        let record = directory.node(node)?;
        if record.kind == format::NODE_ROOT {
            continue;
        }
        stats.posting_kinds[record.posting as usize] += 1;
        if seen.insert((record.posting, record.post_offset, record.post_len)) {
            stats.unique_postings += 1;
            stats.unique_posting_bytes += record.post_len;
        } else {
            stats.shared_nodes += 1;
            stats.shared_posting_bytes += record.post_len;
        }
    }
    Some(stats)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use roaring::RoaringBitmap;

    use super::super::encode::{OutBlob, OutNode, serialize};
    use super::super::format::{self, NodeRecord, POSTING_CRC_LEN};
    use super::super::{Builder, Edge};
    use super::{Directory, OwnedDirectory, decode_roaring, inspect};

    const COLUMN: u32 = 7;
    const ROARING_RUN_COOKIE: u32 = 12347;

    /// Blob of one column of `rows` rows of one row per segment, whose only
    /// field `a` is present in `segments`.
    fn blob(rows: u64, segments: Vec<u32>) -> Vec<u8> {
        let out = OutBlob {
            column_id: COLUMN,
            granularity: 1,
            total_rows: rows,
            dict_keys: vec![b"a"],
            nodes: vec![
                OutNode {
                    kind: format::NODE_ROOT,
                    key: 0,
                    first_child: 1,
                    child_count: 1,
                    segments: Vec::new(),
                },
                OutNode {
                    kind: format::NODE_FIELD,
                    key: 0,
                    first_child: 2,
                    child_count: 0,
                    segments,
                },
            ],
        };
        serialize(&out).expect("blob")
    }

    fn record(blob: &[u8], node: u32) -> NodeRecord {
        let header = format::parse_header(blob).expect("header");
        let record_len = format::node_record_len(&header.widths);
        let start = header.postings_offset as usize - header.node_table_len as usize;
        let table = &blob[start..start + header.node_table_len as usize];
        format::read_node(table, &header.widths, record_len, node).expect("record")
    }

    fn write_record(blob: &mut [u8], node: u32, target: &NodeRecord) {
        let header = format::parse_header(blob).expect("header");
        let record_len = format::node_record_len(&header.widths);
        let start = header.postings_offset as usize - header.node_table_len as usize;
        let mut bytes = Vec::new();
        format::write_node(&mut bytes, &header.widths, target).expect("node");
        assert_eq!(bytes.len(), record_len);
        let at = start + node as usize * record_len;
        blob[at..at + record_len].copy_from_slice(&bytes);
    }

    fn nested_blob(rows: u32, parent: &[u32], child: &[u32]) -> Vec<u8> {
        let mut builder = Builder::new(COLUMN, 1, 8 * 1024 * 1024).expect("builder");
        for row in 0..rows {
            if parent.contains(&row) {
                let a = builder.child(0, Edge::Field("a")).expect("a");
                if child.contains(&row) {
                    builder.child(a, Edge::Field("b")).expect("b");
                }
            }
            assert!(builder.finish_row());
        }
        builder.finish().expect("blob")
    }

    #[test]
    fn contradictory_single_postings_are_unknown_even_before_a_missing_edge() {
        // Rows {a: {b: 1}} and {}: a and a.b both occur in segment zero.
        let mut blob = nested_blob(2, &[0], &[0]);
        let mut child = record(&blob, 2);
        assert_eq!(record(&blob, 1).posting, format::POSTING_SINGLE);
        assert_eq!(record(&blob, 1).post_offset, 0);
        assert_eq!(child.posting, format::POSTING_SINGLE);
        assert_eq!(child.post_offset, 0);
        child.post_offset = 1;
        write_record(&mut blob, 2, &child);
        assert!(format::reseal(&mut blob).is_some());

        let directory = Directory::parse(&blob, COLUMN, 2).expect("parse");
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(std::iter::once(0..1).collect::<Vec<_>>())
        );
        assert_eq!(
            directory.lookup(&[Edge::Field("a"), Edge::Field("b")]),
            None
        );
        assert_eq!(
            directory.lookup(&[Edge::Field("a"), Edge::Field("b"), Edge::Field("missing")]),
            None
        );
        assert_eq!(directory.lookup(&[Edge::Field("missing")]), Some(vec![]));
        let prefix = &blob[..directory.layout().postings.start];
        let staged = Directory::parse_prefix(prefix, COLUMN, 2).expect("prefix");
        assert_eq!(staged.lookup(&[Edge::Field("a"), Edge::Field("b")]), None);
        assert_eq!(
            staged.lookup(&[Edge::Field("a"), Edge::Field("b"), Edge::Field("missing")]),
            None
        );
    }

    #[test]
    fn contradictory_sibling_does_not_disable_a_valid_branch() {
        let mut builder = Builder::new(COLUMN, 1, 1024 * 1024).expect("builder");
        let a = builder.child(0, Edge::Field("a")).expect("a");
        builder.child(a, Edge::Field("b")).expect("b");
        builder.child(a, Edge::Field("c")).expect("c");
        assert!(builder.finish_row());
        assert!(builder.finish_row());
        let mut blob = builder.finish().expect("blob");
        let mut b = record(&blob, 2);
        assert_eq!(b.posting, format::POSTING_SINGLE);
        b.post_offset = 1;
        write_record(&mut blob, 2, &b);
        assert!(format::reseal(&mut blob).is_some());
        let directory = Directory::parse(&blob, COLUMN, 2).expect("parse");
        assert_eq!(
            directory.lookup(&[Edge::Field("a"), Edge::Field("b")]),
            None
        );
        assert_eq!(
            directory.lookup(&[Edge::Field("a"), Edge::Field("c")]),
            Some(std::iter::once(0..1).collect::<Vec<_>>())
        );
    }

    #[test]
    fn nested_postings_check_each_encoding_and_keep_prefix_reads() {
        const ROWS: u32 = 1_000;
        let dense: Vec<u32> = (0..500).collect();
        let sparse = [1, 700];
        let cases: [(&[u32], &[u32], u8); 3] = [
            (&[1], &[1], format::POSTING_SINGLE),
            (&dense, &[1], format::POSTING_BITSET),
            (&sparse, &[1], format::POSTING_ROARING),
        ];
        let child = [Edge::Field("a"), Edge::Field("b")];
        let missing = [Edge::Field("a"), Edge::Field("b"), Edge::Field("missing")];
        for (parent_segments, child_segments, parent_kind) in cases {
            let mut blob = nested_blob(ROWS, parent_segments, child_segments);
            assert_eq!(record(&blob, 1).posting, parent_kind);
            let directory = Directory::parse(&blob, COLUMN, u64::from(ROWS)).expect("parse");
            assert_eq!(
                directory.lookup(&child),
                Some(std::iter::once(1..2).collect::<Vec<_>>())
            );
            assert_eq!(directory.lookup(&missing), Some(vec![]));
            let layout = directory.layout();
            let mut staged =
                Directory::parse_prefix(&blob[..layout.postings.start], COLUMN, u64::from(ROWS))
                    .expect("prefix");
            if parent_kind == format::POSTING_SINGLE {
                assert_eq!(
                    staged.lookup(&child),
                    Some(std::iter::once(1..2).collect::<Vec<_>>())
                );
                assert_eq!(staged.lookup(&missing), Some(vec![]));
            } else {
                assert_eq!(staged.lookup(&child), None);
                assert_eq!(staged.lookup(&missing), None);
            }
            assert!(staged.attach_postings(&blob[layout.postings.clone()]));
            assert_eq!(
                staged.lookup(&child),
                Some(std::iter::once(1..2).collect::<Vec<_>>())
            );
            assert_eq!(staged.lookup(&missing), Some(vec![]));
            let mut tampered = record(&blob, 2);
            tampered.post_offset = 999;
            write_record(&mut blob, 2, &tampered);
            assert!(format::reseal(&mut blob).is_some());
            let directory = Directory::parse(&blob, COLUMN, u64::from(ROWS)).expect("parse");
            assert_eq!(directory.lookup(&child), None);
            assert_eq!(directory.lookup(&missing), None);
        }

        // The same dense body proves equality without loading the posting section.
        let blob = nested_blob(ROWS, &dense, &dense);
        let directory = Directory::parse(&blob, COLUMN, u64::from(ROWS)).expect("parse");
        let prefix = &blob[..directory.layout().postings.start];
        let staged = Directory::parse_prefix(prefix, COLUMN, u64::from(ROWS)).expect("prefix");
        assert_eq!(staged.lookup(&child), None);
        assert_eq!(staged.lookup(&missing), Some(vec![]));
        assert_eq!(
            directory.lookup(&child),
            Some(std::iter::once(0..500).collect::<Vec<_>>())
        );

        // An ALL parent needs no posting body to validate an inlined child.
        let all: Vec<u32> = (0..ROWS).collect();
        let blob = nested_blob(ROWS, &all, &[1]);
        let directory = Directory::parse(&blob, COLUMN, u64::from(ROWS)).expect("parse");
        assert_eq!(record(&blob, 1).posting, format::POSTING_ALL);
        let staged = Directory::parse_prefix(
            &blob[..directory.layout().postings.start],
            COLUMN,
            u64::from(ROWS),
        )
        .expect("prefix");
        assert_eq!(
            staged.lookup(&child),
            Some(std::iter::once(1..2).collect::<Vec<_>>())
        );
    }

    #[test]
    fn dense_parent_child_contradictions_are_unknown() {
        const ROWS: u32 = 1_000;
        let dense: Vec<u32> = (0..500).collect();
        let different_dense: Vec<u32> = (500..1_000).collect();
        let sparse = [1, 700];
        let other_sparse = [501, 900];
        let path = [Edge::Field("a"), Edge::Field("b")];
        let missing = [Edge::Field("a"), Edge::Field("b"), Edge::Field("missing")];

        for (parent, donor, parent_kind, child_kind) in [
            (
                &[1][..],
                &dense[..],
                format::POSTING_SINGLE,
                format::POSTING_BITSET,
            ),
            (
                &[1][..],
                &sparse[..],
                format::POSTING_SINGLE,
                format::POSTING_ROARING,
            ),
            (
                &dense[..],
                &sparse[..],
                format::POSTING_BITSET,
                format::POSTING_ROARING,
            ),
            (
                &sparse[..],
                &dense[..],
                format::POSTING_ROARING,
                format::POSTING_BITSET,
            ),
            (
                &dense[..],
                &different_dense[..],
                format::POSTING_BITSET,
                format::POSTING_BITSET,
            ),
            (
                &sparse[..],
                &other_sparse[..],
                format::POSTING_ROARING,
                format::POSTING_ROARING,
            ),
        ] {
            // Both bodies are produced by the real builder: the unrelated z
            // supplies an incompatible posting for a.b after resealing.
            let mut builder = Builder::new(COLUMN, 1, 8 * 1024 * 1024).expect("builder");
            for row in 0..ROWS {
                if parent.contains(&row) {
                    let a = builder.child(0, Edge::Field("a")).expect("a");
                    if row == 1 {
                        builder.child(a, Edge::Field("b")).expect("b");
                    }
                }
                if donor.contains(&row) {
                    builder.child(0, Edge::Field("z")).expect("z");
                }
                assert!(builder.finish_row());
            }
            let mut blob = builder.finish().expect("blob");
            assert_eq!(record(&blob, 1).posting, parent_kind);
            let donor_record = record(&blob, 2);
            assert_eq!(donor_record.posting, child_kind);
            let mut child = record(&blob, 3);
            child.posting = donor_record.posting;
            child.post_offset = donor_record.post_offset;
            child.post_len = donor_record.post_len;
            write_record(&mut blob, 3, &child);
            assert!(format::reseal(&mut blob).is_some());
            let directory = Directory::parse(&blob, COLUMN, u64::from(ROWS)).expect("parse");
            assert_eq!(
                directory.lookup(&path),
                None,
                "{parent_kind} -> {child_kind}"
            );
            assert_eq!(
                directory.lookup(&missing),
                None,
                "{parent_kind} -> {child_kind}"
            );
            assert!(directory.lookup(&[Edge::Field("z")]).is_some());
        }

        // ALL is represented without allocating or enumerating every segment.
        for parent in [&[1][..], &dense[..], &sparse[..]] {
            let mut blob = nested_blob(ROWS, parent, &[1]);
            let mut child = record(&blob, 2);
            child.posting = format::POSTING_ALL;
            child.post_offset = 0;
            child.post_len = 0;
            write_record(&mut blob, 2, &child);
            assert!(format::reseal(&mut blob).is_some());
            let directory = Directory::parse(&blob, COLUMN, u64::from(ROWS)).expect("parse");
            assert_eq!(directory.lookup(&path), None);
            assert_eq!(directory.lookup(&missing), None);
        }
    }

    #[test]
    fn valid_mixed_and_array_prefix_postings_are_not_rejected() {
        const ROWS: u32 = 1_000;
        let dense: Vec<u32> = (0..500).collect();
        let dense_child: Vec<u32> = (50..250).collect();
        for (parent, child, parent_kind, child_kind) in [
            (
                &dense[..],
                &[1, 100][..],
                format::POSTING_BITSET,
                format::POSTING_ROARING,
            ),
            (
                &[1, 200, 700][..],
                &[1, 700][..],
                format::POSTING_ROARING,
                format::POSTING_ROARING,
            ),
            (
                &dense[..],
                &dense_child[..],
                format::POSTING_BITSET,
                format::POSTING_BITSET,
            ),
        ] {
            let blob = nested_blob(ROWS, parent, child);
            let directory = Directory::parse(&blob, COLUMN, u64::from(ROWS)).expect("parse");
            assert_eq!(record(&blob, 1).posting, parent_kind);
            assert_eq!(record(&blob, 2).posting, child_kind);
            let expected = if child_kind == format::POSTING_BITSET {
                std::iter::once(50..250).collect::<Vec<_>>()
            } else {
                child
                    .iter()
                    .map(|row| u64::from(*row)..u64::from(*row + 1))
                    .collect()
            };
            assert_eq!(
                directory.lookup(&[Edge::Field("a"), Edge::Field("b")]),
                Some(expected)
            );
        }

        let mut builder = Builder::new(COLUMN, 1, 8 * 1024 * 1024).expect("builder");
        let a = builder.child(0, Edge::Field("a")).expect("a");
        let element = builder.child(a, Edge::ArrayElement).expect("element");
        builder.child(element, Edge::Field("b")).expect("b");
        assert!(builder.finish_row());
        assert!(builder.finish_row());
        let blob = builder.finish().expect("blob");
        let directory = Directory::parse(&blob, COLUMN, 2).expect("parse");
        assert_eq!(
            directory.lookup(&[Edge::Field("a"), Edge::ArrayElement, Edge::Field("b")]),
            Some(std::iter::once(0..1).collect::<Vec<_>>())
        );
    }

    #[test]
    fn a_node_reached_only_through_itself_is_rejected() {
        let mut blob = blob(1, vec![0]);
        let mut root = record(&blob, 0);
        let mut child = record(&blob, 1);
        root.child_count = 0;
        child.first_child = 1;
        child.child_count = 1;
        write_record(&mut blob, 0, &root);
        write_record(&mut blob, 1, &child);
        assert!(format::reseal(&mut blob).is_some());
        assert!(Directory::parse(&blob, COLUMN, 1).is_none());
        assert!(inspect(&blob).is_none());
    }

    #[test]
    fn a_non_utf8_field_name_is_rejected() {
        let mut blob = blob(1, vec![0]);
        blob[format::HEADER_LEN] = 0xFF;
        assert!(format::reseal(&mut blob).is_some());
        assert!(Directory::parse(&blob, COLUMN, 1).is_none());
    }

    #[test]
    fn roaring_payloads_must_be_consumed_completely() {
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert(3);
        bitmap.insert(9);
        let mut payload = Vec::new();
        RoaringBitmap::serialize_into(&bitmap, &mut payload).expect("serialize");
        assert_eq!(decode_roaring(&payload, 16), Some(vec![3, 9]));
        assert_eq!(decode_roaring(&payload[..payload.len() - 1], 16), None);
        let mut trailing = payload.clone();
        trailing.push(0);
        assert_eq!(decode_roaring(&trailing, 16), None);
        assert_eq!(decode_roaring(&payload, 4), None);
    }

    #[test]
    fn a_single_posting_is_inlined_in_the_node_record() {
        let blob = blob(8, vec![2]);
        let single = record(&blob, 1);
        assert_eq!(single.posting, format::POSTING_SINGLE);
        assert_eq!(single.post_offset, 2);
        assert_eq!(single.post_len, 0);
        let header = format::parse_header(&blob).expect("header");
        assert_eq!(header.postings_len, 0);
        let directory = Directory::parse(&blob, COLUMN, 8).expect("parse");
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(std::iter::once(2..3u64).collect::<Vec<_>>())
        );

        let mut with_body = blob.clone();
        let mut inconsistent = record(&with_body, 1);
        inconsistent.post_len = POSTING_CRC_LEN;
        write_record(&mut with_body, 1, &inconsistent);
        assert!(format::reseal(&mut with_body).is_some());
        assert!(Directory::parse(&with_body, COLUMN, 8).is_none());

        let mut out_of_range = blob.clone();
        let mut segment = record(&out_of_range, 1);
        segment.post_offset = 8;
        write_record(&mut out_of_range, 1, &segment);
        assert!(format::reseal(&mut out_of_range).is_some());
        assert!(Directory::parse(&out_of_range, COLUMN, 8).is_none());
    }

    #[test]
    fn an_all_posting_needs_no_body() {
        let blob = blob(4, (0..4).collect());
        let all = record(&blob, 1);
        assert_eq!(all.posting, format::POSTING_ALL);
        assert_eq!(all.post_offset, 0);
        assert_eq!(all.post_len, 0);
        let header = format::parse_header(&blob).expect("header");
        assert_eq!(header.postings_len, 0);
        let directory = Directory::parse(&blob, COLUMN, 4).expect("parse");
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(std::iter::once(0..4u64).collect::<Vec<_>>())
        );
    }

    #[test]
    fn postings_in_every_encoding_reject_a_broken_body() {
        let out = OutBlob {
            column_id: COLUMN,
            granularity: 1,
            total_rows: 8,
            dict_keys: vec![&b"a"[..], &b"b"[..], &b"c"[..]],
            nodes: vec![
                OutNode {
                    kind: format::NODE_ROOT,
                    key: 0,
                    first_child: 1,
                    child_count: 3,
                    segments: Vec::new(),
                },
                OutNode {
                    kind: format::NODE_FIELD,
                    key: 0,
                    first_child: 4,
                    child_count: 0,
                    segments: vec![5],
                },
                OutNode {
                    kind: format::NODE_FIELD,
                    key: 1,
                    first_child: 4,
                    child_count: 0,
                    segments: (0..8).collect(),
                },
                OutNode {
                    kind: format::NODE_FIELD,
                    key: 2,
                    first_child: 4,
                    child_count: 0,
                    segments: vec![0, 1, 6, 7],
                },
            ],
        };
        let mut blob = serialize(&out).expect("blob");
        let directory = Directory::parse(&blob, COLUMN, 8).expect("parse");
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(std::iter::once(5..6).collect::<Vec<_>>())
        );
        assert_eq!(
            directory.lookup(&[Edge::Field("b")]),
            Some(std::iter::once(0..8).collect::<Vec<_>>())
        );
        assert_eq!(
            directory.lookup(&[Edge::Field("c")]),
            Some(vec![0..2, 6..8])
        );

        let last = blob.len() - 1;
        blob[last] ^= 0xFF;
        assert!(format::reseal(&mut blob).is_some());
        let directory = Directory::parse(&blob, COLUMN, 8).expect("parse");
        assert!(directory.has_postings());
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(std::iter::once(5..6).collect::<Vec<_>>())
        );
        assert_eq!(
            directory.lookup(&[Edge::Field("b")]),
            Some(std::iter::once(0..8).collect::<Vec<_>>())
        );
        assert_eq!(directory.lookup(&[Edge::Field("c")]), None);
    }

    #[test]
    fn posting_encodings_and_lookup_remain_valid() {
        let single = blob(8, vec![2]);
        assert_eq!(record(&single, 1).posting, format::POSTING_SINGLE);
        let directory = Directory::parse(&single, COLUMN, 8).expect("parse");
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(std::iter::once(2..3).collect::<Vec<_>>())
        );

        let bitset = blob(8, vec![0, 1, 6, 7]);
        assert_eq!(record(&bitset, 1).posting, format::POSTING_BITSET);
        let directory = Directory::parse(&bitset, COLUMN, 8).expect("parse");
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(vec![0..2, 6..8])
        );

        let rows = 100_000u64;
        let roaring = blob(rows, vec![0, 49_999, 99_999]);
        assert_eq!(record(&roaring, 1).posting, format::POSTING_ROARING);
        let directory = Directory::parse(&roaring, COLUMN, rows).expect("parse");
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(vec![0..1, 49_999..50_000, 99_999..100_000])
        );

        let rows = 1_000u64;
        let roaring = blob(rows, vec![0, 499, 999]);
        assert_eq!(record(&roaring, 1).posting, format::POSTING_ROARING);
        assert!(Directory::parse(&roaring, COLUMN, rows).is_some());

        let rows = 65_535u64;
        let roaring = blob(rows, vec![0, 32_768, 65_534]);
        assert_eq!(record(&roaring, 1).posting, format::POSTING_ROARING);
        let directory = Directory::parse(&roaring, COLUMN, rows).expect("parse");
        let Some(super::Segments::Set(decoded)) = directory.decode_segments(&record(&roaring, 1))
        else {
            panic!("expected decoded roaring segments");
        };
        assert_eq!(decoded, vec![0, 32_768, 65_534]);
        assert_eq!(decoded.capacity(), 3);
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(vec![0..1, 32_768..32_769, 65_534..65_535])
        );

        let bitset = blob(6, vec![0, 1, 2, 3, 4]);
        assert_eq!(record(&bitset, 1).posting, format::POSTING_BITSET);
        let directory = Directory::parse(&bitset, COLUMN, 6).expect("parse");
        let Some(super::Segments::Set(decoded)) = directory.decode_segments(&record(&bitset, 1))
        else {
            panic!("expected decoded bitset segments");
        };
        assert_eq!(decoded, vec![0, 1, 2, 3, 4]);
        assert_eq!(decoded.capacity(), 5);
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(std::iter::once(0..5).collect::<Vec<_>>())
        );
    }

    /// Payload of a one-container roaring bitmap whose values are `runs`, each
    /// a `(start, length)` pair of the interval it sets.
    ///
    /// The serializer of [`RoaringBitmap`] does not emit run containers, so the
    /// fixture follows the run encoding the deserializer reads.
    fn run_payload(runs: &[(u16, u16)]) -> Vec<u8> {
        let values: u32 = runs.iter().map(|(_, len)| *len as u32 + 1).sum();
        let mut payload = Vec::new();
        // Run cookie with the count less one in its high half, then the run
        // container bitmap and the description of the single container.
        payload.extend_from_slice(&ROARING_RUN_COOKIE.to_le_bytes());
        payload.push(0x01);
        payload.extend_from_slice(&0u16.to_le_bytes());
        payload.extend_from_slice(&((values - 1) as u16).to_le_bytes());
        payload.extend_from_slice(&(runs.len() as u16).to_le_bytes());
        for (start, len) in runs {
            payload.extend_from_slice(&start.to_le_bytes());
            payload.extend_from_slice(&len.to_le_bytes());
        }
        payload
    }

    #[test]
    fn a_run_container_decodes_its_intervals() {
        let rows = 65_535u64;
        // 1500 runs of ten segments hold 15000 values, while the lengths their
        // description sums count 13500 of them.
        let runs: Vec<(u16, u16)> = (0..1_500).map(|index| (11 * index as u16, 9)).collect();
        let payload = run_payload(&runs);
        let bitmap = RoaringBitmap::deserialize_from(&payload[..]).expect("run payload");
        assert_eq!(bitmap.len(), 15_000);
        assert!(bitmap.contains(0) && bitmap.contains(9) && bitmap.contains(16_498));
        assert!(!bitmap.contains(10));
        // The writer emits a plain roaring body for this sparse posting.
        let plain = blob(rows, vec![0, 32_768, 65_534]);
        assert_eq!(record(&plain, 1).posting, format::POSTING_ROARING);
        assert!(Directory::parse(&plain, COLUMN, rows).is_some());
    }

    /// Blob of one column of `rows` rows of one row per segment, whose only
    /// field `a` stores `payload` as its roaring posting body.
    fn roaring_blob(rows: u64, payload: &[u8]) -> Vec<u8> {
        let widths = format::Widths {
            dict_off: format::Width::U16,
            key: format::Width::U16,
            node: format::Width::U16,
            post_off: format::Width::U16,
            post_len: format::Width::choose(POSTING_CRC_LEN + payload.len() as u64),
        };
        let mut out = vec![0u8; format::HEADER_LEN];
        out.extend_from_slice(b"a");
        widths.dict_off.write(&mut out, 0).expect("offset");
        widths.dict_off.write(&mut out, 1).expect("offset");
        let dict_end = out.len();
        let records = [
            NodeRecord {
                kind: format::NODE_ROOT,
                posting: format::POSTING_ALL,
                key: 0,
                first_child: 1,
                child_count: 1,
                post_offset: 0,
                post_len: 0,
            },
            NodeRecord {
                kind: format::NODE_FIELD,
                posting: format::POSTING_ROARING,
                key: 0,
                first_child: 2,
                child_count: 0,
                post_offset: 0,
                post_len: POSTING_CRC_LEN + payload.len() as u64,
            },
        ];
        for node in &records {
            format::write_node(&mut out, &widths, node).expect("node");
        }
        let node_end = out.len();
        out.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
        out.extend_from_slice(payload);
        let header = format::Header {
            column_id: COLUMN,
            granularity: 1,
            total_rows: rows,
            segment_count: rows as u32,
            node_count: records.len() as u32,
            field_count: 1,
            dict_keys_len: 1,
            dict_offsets_len: 2 * widths.dict_off.len() as u32,
            node_table_len: (node_end - dict_end) as u32,
            postings_offset: node_end as u64,
            postings_len: (out.len() - node_end) as u64,
            dict_crc: crc32fast::hash(&out[format::HEADER_LEN..dict_end]),
            node_crc: crc32fast::hash(&out[dict_end..node_end]),
            postings_crc: crc32fast::hash(&out[node_end..]),
            widths,
        };
        let mut bytes = Vec::new();
        format::write_header(&mut bytes, &header).expect("header");
        out[..format::HEADER_LEN].copy_from_slice(&bytes);
        out
    }

    fn multi_run_payload(containers: usize) -> Vec<u8> {
        assert!((1..=u16::MAX as usize + 1).contains(&containers));
        let cookie = ROARING_RUN_COOKIE | (((containers - 1) as u32) << 16);
        let mut payload = Vec::new();
        payload.extend_from_slice(&cookie.to_le_bytes());
        payload.resize(payload.len() + containers.div_ceil(8), 0xff);
        for key in 0..containers {
            payload.extend_from_slice(&(key as u16).to_le_bytes());
            payload.extend_from_slice(&65_534u16.to_le_bytes());
        }
        if containers >= 4 {
            let mut offset = (4 + containers.div_ceil(8) + 8 * containers) as u32;
            for _ in 0..containers {
                payload.extend_from_slice(&offset.to_le_bytes());
                offset += 6;
            }
        }
        for _ in 0..containers {
            payload.extend_from_slice(&1u16.to_le_bytes());
            payload.extend_from_slice(&0u16.to_le_bytes());
            payload.extend_from_slice(&65_534u16.to_le_bytes());
        }
        payload
    }

    #[test]
    fn array_backed_run_of_4097_values_is_valid() {
        let payload = run_payload(&[(0, 4_096)]);
        let parent = super::roaring_segments(&payload, 8_192).expect("valid run");
        assert_eq!(parent.len(), 4_097);
        assert_eq!(parent.serialized_size(), 8 + 8 + 8_194);
        let mut child = RoaringBitmap::new();
        child.insert_range(0..4_097);
        assert!(
            super::Posting::Roaring(child).is_subset_of(&super::Posting::Roaring(parent), 8_192)
        );

        let blob = roaring_blob(8_192, &payload);
        let directory = Directory::parse(&blob, COLUMN, 8_192).expect("parse");
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(std::iter::once(0..4_097).collect::<Vec<_>>())
        );
    }

    #[test]
    fn misdeclared_run_containers_are_rejected_before_deserialization() {
        let containers = 900usize;
        let rows = (containers * 65_536) as u32;
        let mut payload = multi_run_payload(containers);
        let descriptions = 4 + containers.div_ceil(8);
        let body = descriptions + containers * 8;
        for index in 0..containers {
            let card = descriptions + index * 4 + 2;
            payload[card..card + 2].copy_from_slice(&0u16.to_le_bytes());
            let len = body + index * 6 + 4;
            payload[len..len + 2].copy_from_slice(&0u16.to_le_bytes());
        }
        assert_eq!(super::roaring_preflight(&payload, rows), Some(900));
        for index in 0..containers {
            let len = body + index * 6 + 4;
            payload[len..len + 2].copy_from_slice(&4_096u16.to_le_bytes());
        }
        assert!(super::roaring_preflight(&payload, rows).is_none());
        let blob = roaring_blob(u64::from(rows), &payload);
        let directory = Directory::parse(&blob, COLUMN, u64::from(rows)).expect("parse");
        assert_eq!(directory.lookup(&[Edge::Field("a")]), None);
    }

    #[test]
    fn valid_array_backed_runs_obey_the_scratch_budget() {
        // The library selects Array when the sum of lengths is 4096, even
        // though each run actually holds 4097 values.
        let containers = 511usize;
        let mut payload = multi_run_payload(containers);
        let descriptions = 4 + containers.div_ceil(8);
        let body = descriptions + containers * 8;
        for index in 0..containers {
            let card = descriptions + index * 4 + 2;
            payload[card..card + 2].copy_from_slice(&4_096u16.to_le_bytes());
            let len = body + index * 6 + 4;
            payload[len..len + 2].copy_from_slice(&4_096u16.to_le_bytes());
        }
        assert!(containers * 4_097 < super::MAX_DECODE_SEGMENTS);
        assert!(super::roaring_preflight(&payload, (containers * 65_536) as u32).is_none());
    }

    #[test]
    fn mixed_run_array_and_bitmap_containers_are_preflighted() {
        let mut payload = Vec::new();
        payload.extend_from_slice(&(ROARING_RUN_COOKIE | (3 << 16)).to_le_bytes());
        payload.push(0b0101);
        for (key, cardinality) in [(0u16, 4_097u16), (1, 2), (2, 2), (3, 4_097)] {
            payload.extend_from_slice(&key.to_le_bytes());
            payload.extend_from_slice(&(cardinality - 1).to_le_bytes());
        }
        let mut offset: u32 = 4 + 1 + 4 * 4 + 4 * 4;
        for len in [6u32, 4, 6, 8_192] {
            payload.extend_from_slice(&offset.to_le_bytes());
            offset += len;
        }
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&0u16.to_le_bytes());
        payload.extend_from_slice(&4_096u16.to_le_bytes());
        payload.extend_from_slice(&3u16.to_le_bytes());
        payload.extend_from_slice(&7u16.to_le_bytes());
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&65_534u16.to_le_bytes());
        payload.extend_from_slice(&1u16.to_le_bytes());
        let start = payload.len();
        payload.resize(start + 8_192, 0);
        payload[start..start + 512].fill(0xff);
        payload[start + 512] = 1;

        let bitmap = super::roaring_segments(&payload, 4 * 65_536).expect("mixed containers");
        assert_eq!(bitmap.len(), 8_198);
        for value in [0, 4_096, 65_539, 65_543, 196_606, 196_607, 196_608, 200_704] {
            assert!(bitmap.contains(value), "missing {value}");
        }
        assert!(!bitmap.contains(4_097));
        assert!(super::roaring_preflight(&payload, 200_704).is_none());
        payload.pop();
        assert!(super::roaring_preflight(&payload, 4 * 65_536).is_none());
    }

    #[test]
    fn invalid_run_order_and_bounds_are_rejected() {
        for runs in [
            vec![(3, 2), (0, 1)],
            vec![(0, 2), (2, 2)],
            vec![(65_535, 1)],
        ] {
            let payload = run_payload(&runs);
            assert!(super::roaring_preflight(&payload, 65_536).is_none());
        }
        assert!(super::roaring_preflight(&run_payload(&[(4_096, 0)]), 4_096).is_none());
    }

    #[test]
    fn resealed_run_cardinality_mismatch_is_unknown() {
        let mut blob = roaring_blob(16, &run_payload(&[(0, 0)]));
        let header = format::parse_header(&blob).expect("header");
        let checksum = header.postings_offset as usize;
        let payload = checksum + POSTING_CRC_LEN as usize;
        // The container declares two values, but its sole run yields one.
        blob[payload + 7..payload + 9].copy_from_slice(&1u16.to_le_bytes());
        let crc = crc32fast::hash(&blob[payload..]);
        blob[checksum..payload].copy_from_slice(&crc.to_le_bytes());
        assert!(format::reseal(&mut blob).is_some());
        let directory = Directory::parse(&blob, COLUMN, 16).expect("parse");
        assert!(directory.has_postings());
        assert_eq!(directory.lookup(&[Edge::Field("a")]), None);

        // A singleton run followed by a disjoint two-value run can make the
        // library allocate an array despite declaring a bitmap-sized container.
        let mut payload = run_payload(&[(0, 0), (10, 1)]);
        payload[7..9].copy_from_slice(&4_096u16.to_le_bytes());
        let blob = roaring_blob(8_192, &payload);
        let directory = Directory::parse(&blob, COLUMN, 8_192).expect("parse");
        assert_eq!(directory.lookup(&[Edge::Field("a")]), None);
    }

    #[test]
    fn run_container_cardinality_errors_cannot_cancel_each_other() {
        let mut payload = Vec::new();
        payload.extend_from_slice(&(ROARING_RUN_COOKIE | (1 << 16)).to_le_bytes());
        payload.push(0b11);
        for (key, cardinality) in [(0u16, 2u16), (1, 1)] {
            payload.extend_from_slice(&key.to_le_bytes());
            payload.extend_from_slice(&(cardinality - 1).to_le_bytes());
        }
        for (start, len) in [(0u16, 0u16), (0, 1)] {
            payload.extend_from_slice(&1u16.to_le_bytes());
            payload.extend_from_slice(&start.to_le_bytes());
            payload.extend_from_slice(&len.to_le_bytes());
        }
        let bitmap = RoaringBitmap::deserialize_from(&payload[..]).expect("library accepts body");
        assert_eq!(bitmap.len(), 3);
        let blob = roaring_blob(131_072, &payload);
        let directory = Directory::parse(&blob, COLUMN, 131_072).expect("parse");
        assert_eq!(directory.lookup(&[Edge::Field("a")]), None);
    }

    #[test]
    fn invalid_run_parent_makes_nested_single_unknown() {
        let mut blob = roaring_blob(16, &run_payload(&[(0, 0)]));
        let mut header = format::parse_header(&blob).expect("header");
        let postings_at = header.postings_offset as usize;
        let widths = header.widths;
        let child = NodeRecord {
            kind: format::NODE_ARRAY,
            posting: format::POSTING_SINGLE,
            key: 0,
            first_child: 3,
            child_count: 0,
            post_offset: 1,
            post_len: 0,
        };
        let mut bytes = Vec::new();
        format::write_node(&mut bytes, &widths, &child).expect("child");
        blob.splice(postings_at..postings_at, bytes.iter().copied());
        header.node_count = 3;
        header.node_table_len += bytes.len() as u32;
        header.postings_offset += bytes.len() as u64;
        let mut header_bytes = Vec::new();
        format::write_header(&mut header_bytes, &header).expect("header");
        blob[..format::HEADER_LEN].copy_from_slice(&header_bytes);
        let mut parent = record(&blob, 1);
        parent.child_count = 1;
        write_record(&mut blob, 1, &parent);
        let checksum = header.postings_offset as usize;
        let payload = checksum + POSTING_CRC_LEN as usize;
        blob[payload + 7..payload + 9].copy_from_slice(&1u16.to_le_bytes());
        let crc = crc32fast::hash(&blob[payload..]);
        blob[checksum..payload].copy_from_slice(&crc.to_le_bytes());
        assert!(format::reseal(&mut blob).is_some());
        let directory = Directory::parse(&blob, COLUMN, 16).expect("parse");
        assert_eq!(
            directory.lookup(&[Edge::Field("a"), Edge::ArrayElement]),
            None
        );
        assert_eq!(
            directory.lookup(&[Edge::Field("a"), Edge::ArrayElement, Edge::Field("missing")]),
            None
        );
    }

    #[test]
    fn oversized_runs_are_rejected_before_deserialization_or_expansion() {
        let rows = 1u64 << 31;
        let payload = multi_run_payload(32_768);
        assert_eq!(payload.len(), 462_852);
        assert!(super::roaring_preflight(&payload, rows as u32).is_none());
        let blob = roaring_blob(rows, &payload);
        let directory = Directory::parse(&blob, COLUMN, rows).expect("parse");
        assert_eq!(directory.lookup(&[Edge::Field("a")]), None);

        // Cardinality alone also triggers the limit below the container budget.
        let payload = multi_run_payload(33);
        assert!(super::roaring_preflight(&payload, (33 * 65_536) as u32).is_none());
        let blob = roaring_blob(33 * 65_536, &payload);
        let directory = Directory::parse(&blob, COLUMN, 33 * 65_536).expect("parse");
        assert_eq!(directory.lookup(&[Edge::Field("a")]), None);
    }

    #[test]
    fn oversized_bitsets_and_range_outputs_are_unknown() {
        let segments = super::MAX_DECODE_SEGMENTS as u32 + 1;
        let mut payload = vec![0xff; (segments as usize).div_ceil(8)];
        *payload.last_mut().expect("last") = 1;
        assert!(super::bitset_cardinality(&payload, segments).is_none());
        assert!(super::decode_bitset(&payload, segments, segments as usize).is_none());
        let mut blob = roaring_blob(u64::from(segments), &payload);
        let mut node = record(&blob, 1);
        node.posting = format::POSTING_BITSET;
        write_record(&mut blob, 1, &node);
        assert!(format::reseal(&mut blob).is_some());
        let directory = Directory::parse(&blob, COLUMN, u64::from(segments)).expect("parse");
        assert_eq!(directory.lookup(&[Edge::Field("a")]), None);
        assert!(
            super::bitset_segments(
                &vec![0u8; super::MAX_DECODE_BYTES + 1],
                ((super::MAX_DECODE_BYTES + 1) * 8) as u32,
                |_| ()
            )
            .is_none()
        );

        let sparse: Vec<u32> = (0..=super::MAX_RANGES as u32).map(|i| i * 2).collect();
        assert!(super::ranges(&super::Segments::Set(sparse), 1, u64::from(segments)).is_none());
        let rows = (super::MAX_RANGES as u32 + 1) * 2;
        let mut payload = vec![0x55; (rows as usize).div_ceil(8)];
        if !rows.is_multiple_of(8) {
            *payload.last_mut().expect("last") &= (1u8 << (rows % 8)) - 1;
        }
        let mut blob = roaring_blob(u64::from(rows), &payload);
        let mut node = record(&blob, 1);
        node.posting = format::POSTING_BITSET;
        write_record(&mut blob, 1, &node);
        assert!(format::reseal(&mut blob).is_some());
        let directory = Directory::parse(&blob, COLUMN, u64::from(rows)).expect("parse");
        assert!(directory.decode_segments(&node).is_some());
        assert_eq!(directory.lookup(&[Edge::Field("a")]), None);
    }

    #[test]
    fn a_run_posting_of_a_blob_returns_its_ranges() {
        let rows = 65_535u64;
        let runs: Vec<(u16, u16)> = (0..1_500).map(|index| (11 * index as u16, 9)).collect();
        let payload = run_payload(&runs);
        let blob = roaring_blob(rows, &payload);
        let directory = Directory::parse(&blob, COLUMN, rows).expect("parse");
        let ranges = directory.lookup(&[Edge::Field("a")]).expect("lookup");
        assert_eq!(ranges.len(), 1_500);
        assert_eq!(ranges[0], 0..10);
        assert_eq!(ranges[1_499], 16_489..16_499);
    }

    #[test]
    fn large_posting_inputs_keep_their_encodings() {
        let rows = 1_000_000u64;
        let dense = blob(rows, (0..rows as u32 - 1).collect());
        assert!(dense.len() < rows as usize * std::mem::size_of::<u32>() / 8);

        let sparse = blob(rows, vec![0, 499_999, 999_999]);
        let kinds = inspect(&sparse).expect("inspect").posting_kinds;
        assert!(kinds[format::POSTING_ROARING as usize] > 0);
        assert!(Directory::parse(&sparse, COLUMN, rows).is_some());

        let consecutive = blob(rows, (0..4_097).collect());
        let kinds = inspect(&consecutive).expect("inspect").posting_kinds;
        assert!(kinds[format::POSTING_ROARING as usize] > 0);
        assert!(Directory::parse(&consecutive, COLUMN, rows).is_some());
        let slots = 4_097 * std::mem::size_of::<u32>();
        assert!(slots > 8 * 1024);

        let sparse = blob(300, vec![7, 250]);
        let kinds = inspect(&sparse).expect("inspect").posting_kinds;
        assert!(kinds[format::POSTING_ROARING as usize] > 0);
        assert!(Directory::parse(&sparse, COLUMN, 300).is_some());
    }

    #[test]
    fn a_corrupt_body_only_hides_the_paths_that_need_it() {
        let out = OutBlob {
            column_id: COLUMN,
            granularity: 1,
            total_rows: 8,
            dict_keys: vec![&b"a"[..], &b"b"[..]],
            nodes: vec![
                OutNode {
                    kind: format::NODE_ROOT,
                    key: 0,
                    first_child: 1,
                    child_count: 2,
                    segments: Vec::new(),
                },
                OutNode {
                    kind: format::NODE_FIELD,
                    key: 0,
                    first_child: 3,
                    child_count: 0,
                    segments: vec![5],
                },
                OutNode {
                    kind: format::NODE_FIELD,
                    key: 1,
                    first_child: 3,
                    child_count: 0,
                    segments: vec![0, 1, 6, 7],
                },
            ],
        };
        let mut blob = serialize(&out).expect("blob");
        let dense = record(&blob, 2);
        assert_eq!(dense.posting, format::POSTING_BITSET);
        let last = blob.len() - 1;
        blob[last] ^= 0xFF;
        assert!(format::reseal(&mut blob).is_some());
        let directory = Directory::parse(&blob, COLUMN, 8).expect("parse");
        assert!(directory.has_postings());
        assert_eq!(directory.lookup(&[Edge::Field("b")]), None);
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(std::iter::once(5..6u64).collect::<Vec<_>>())
        );
        assert_eq!(
            directory.lookup(&[Edge::Field("missing")]),
            Some(Vec::new())
        );
    }

    #[test]
    fn owned_directory_matches_the_borrowed_one() {
        let blob = Bytes::from(blob(4, vec![0, 1]));
        let start = blob.as_ptr() as usize;
        let expected = Directory::parse(&blob, COLUMN, 4).expect("parse");
        let owned = OwnedDirectory::parse(blob.clone(), COLUMN, 4).expect("parse");

        assert!(owned.has_postings());
        assert_eq!(
            owned.memory_usage(),
            std::mem::size_of::<OwnedDirectory>() + blob.len()
        );
        let directory = owned.as_directory();
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            expected.lookup(&[Edge::Field("a")])
        );
        assert_eq!(
            directory.lookup(&[Edge::Field("a")]),
            Some(std::iter::once(0..2).collect())
        );
        // The borrowed view points into the owned blob instead of copying it.
        let key = directory.field_key(0).expect("key");
        assert_eq!(key, b"a");
        assert!((start..start + blob.len()).contains(&(key.as_ptr() as usize)));
    }

    #[test]
    fn owned_directory_rejects_what_parse_rejects() {
        let blob = blob(4, vec![0, 1]);
        assert!(OwnedDirectory::parse(Bytes::from(blob.clone()), COLUMN + 1, 4).is_none());
        assert!(OwnedDirectory::parse(Bytes::from(blob.clone()), COLUMN, 5).is_none());
        assert!(OwnedDirectory::parse(Bytes::from(blob.clone()), COLUMN, 4).is_some());
        let truncated = blob[..blob.len() - 1].to_vec();
        assert!(OwnedDirectory::parse(Bytes::from(truncated), COLUMN, 4).is_none());
    }

    #[test]
    fn owned_directory_keeps_the_damaged_postings_fallback() {
        let blob = blob(4, vec![0, 1]);
        let postings_at = format::parse_header(&blob).expect("header").postings_offset as usize;
        let mut broken = blob;
        broken[postings_at] ^= 0xFF;

        let borrowed = Directory::parse(&broken, COLUMN, 4).expect("parse");
        assert!(!borrowed.has_postings());
        assert_eq!(borrowed.lookup(&[Edge::Field("a")]), None);
        assert_eq!(borrowed.lookup(&[Edge::Field("missing")]), Some(Vec::new()));

        let owned = OwnedDirectory::parse(Bytes::from(broken), COLUMN, 4).expect("parse");
        assert!(!owned.has_postings());
        let directory = owned.as_directory();
        assert_eq!(directory.lookup(&[Edge::Field("a")]), None);
        assert_eq!(
            directory.lookup(&[Edge::Field("missing")]),
            Some(Vec::new())
        );
    }
}
