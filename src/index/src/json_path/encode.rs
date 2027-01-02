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

//! Serialization of one JSON path index blob.
//!
//! [`super::Builder`] describes the result as an [`OutBlob`]; this module
//! picks the posting encodings, removes duplicate posting bodies and lays out
//! the sections.

use std::collections::HashMap;

use roaring::RoaringBitmap;

use crate::json_path::format;
use crate::json_path::format::{Width, Widths};

/// One node of the trie to emit, in breadth-first order.
pub(crate) struct OutNode {
    /// [`format::NODE_ROOT`], [`format::NODE_FIELD`] or [`format::NODE_ARRAY`].
    pub kind: u8,
    /// Dictionary key of a field edge, zero otherwise.
    pub key: u32,
    /// First child node id.
    pub first_child: u32,
    pub child_count: u32,
    /// Ascending segment ids in which the path is present.
    pub segments: Vec<u32>,
}

/// The trie and identity of a blob to emit.
pub(crate) struct OutBlob<'a> {
    pub column_id: u32,
    pub granularity: u32,
    pub total_rows: u64,
    /// Field names, sorted and unique.
    pub dict_keys: Vec<&'a [u8]>,
    /// Nodes in breadth-first order; node 0 is the root.
    pub nodes: Vec<OutNode>,
}

/// Upper bound of the peak memory of serializing a blob holding
/// `dict_key_bytes` bytes of field names, `field_count` names and `node_count`
/// nodes, where `node` reports the kind and the segment count of one node.
///
/// The trie can be charged before its serialization description is
/// materialized, so field names are rejected before they are copied. The final
/// blob buffer is allocated only after the posting scratch space is released,
/// so the peak is the larger of the two phases.
pub(crate) fn estimate_peak(
    dict_key_bytes: usize,
    field_count: usize,
    node_count: usize,
    segment_count: u32,
    node: impl Fn(usize) -> (u8, usize),
) -> usize {
    let segments = segment_count as usize;
    let mut postings = 0usize;
    let mut bodies = 0usize;
    let mut scratch = 0usize;
    for index in 0..node_count {
        let (kind, held) = node(index);
        if kind == format::NODE_ROOT {
            continue;
        }
        if has_body(held, segments) {
            bodies += 1;
        }
        postings = postings.saturating_add(posting_len(held, segments));
        scratch = scratch.max(posting_scratch(held, segments));
    }
    let dict_offsets = if field_count == 0 {
        0
    } else {
        Width::choose(u64::try_from(dict_key_bytes).unwrap_or(u64::MAX))
            .len()
            .saturating_mul(field_count.saturating_add(1))
    };
    let out = format::HEADER_LEN
        .saturating_add(dict_key_bytes)
        .saturating_add(dict_offsets)
        .saturating_add(WIDEST_RECORD.saturating_mul(node_count))
        .saturating_add(postings);
    // The posting store grows by doubling while the bodies are appended.
    let store = postings.saturating_mul(2);
    let encodings = node_count.saturating_mul(std::mem::size_of::<(u8, u64, u64)>());
    encodings
        .saturating_add(store)
        .saturating_add(dedup_len(bodies))
        .saturating_add(out.max(scratch))
}

/// Whether a node holding `segments` segments stores its posting as a body.
fn has_body(segments: usize, segment_count: usize) -> bool {
    segments > 1 && segments != segment_count
}

/// Upper bound of the bytes the posting of a node holding `segments` segments
/// costs, body included.
fn posting_len(segments: usize, segment_count: usize) -> usize {
    if !has_body(segments, segment_count) {
        return 0;
    }
    let bitset = bitset_len(segment_count);
    POSTING_OVERHEAD.saturating_add(bitset.min(roaring_len_bound(segments, segment_count)))
}

/// Bytes of the bitset encoding of a posting over `segment_count` segments.
fn bitset_len(segment_count: usize) -> usize {
    segment_count.div_ceil(8)
}

/// Number of roaring containers a posting of `segments` segments over
/// `segment_count` segments can occupy.
///
/// A container needs a distinct high 16-bit key, and the segment id space
/// offers at most one such key per `ROARING_CONTAINERS` segments.
fn roaring_container_count(segments: usize, segment_count: usize) -> usize {
    segments.min(segment_count.div_ceil(ROARING_CONTAINERS))
}

/// Upper bound of [`roaring_len`] for a posting of `segments` segments over
/// `segment_count` segments.
///
/// Each container costs its description plus at most an array of two bytes per
/// value or a bitmap, and the container count is bounded by the segment id
/// space.
fn roaring_len_bound(segments: usize, segment_count: usize) -> usize {
    let containers = roaring_container_count(segments, segment_count);
    let data = ROARING_VALUE_MIN
        .saturating_mul(segments)
        .min(ROARING_BITMAP_DATA.saturating_mul(containers));
    ROARING_HEADER
        .saturating_add(ROARING_CONTAINER.saturating_mul(containers))
        .saturating_add(data)
}

/// Bytes the scratch space of one posting reaches on top of the body it leaves
/// in the store: the roaring containers it is built from, or the bitset, plus
/// the body while it is appended.
fn posting_scratch(segments: usize, segment_count: usize) -> usize {
    if !has_body(segments, segment_count) {
        return 0;
    }
    let bitset = bitset_len(segment_count);
    // A bitset that already fits the lower bound of a roaring bitmap wins
    // without any container being built.
    let roaring_floor = ROARING_HEADER
        .saturating_add(ROARING_CONTAINER)
        .saturating_add(
            ROARING_VALUE_MIN
                .saturating_mul(segments)
                .min(ROARING_BITMAP_DATA),
        );
    if bitset <= roaring_floor {
        return bitset;
    }
    let containers = ROARING_CONTAINER_OVERHEAD
        .saturating_mul(roaring_container_count(segments, segment_count))
        .saturating_add(ROARING_VALUE_IN_MEMORY.saturating_mul(segments));
    containers.saturating_add(roaring_len_bound(segments, segment_count))
}

/// Bytes the posting deduplication table reaches at its peak for `bodies`
/// bodies: the checksum map and the flat list of body headers, both charged at
/// the capacity they allocate rather than per body.
fn dedup_len(bodies: usize) -> usize {
    if bodies == 0 {
        return 0;
    }
    let buckets = dedup_buckets(bodies);
    let map = buckets
        .saturating_mul(DEDUP_BUCKET)
        .saturating_add(DEDUP_CONTROL);
    // The body list starts at four slots and doubles while it grows.
    let list = bodies
        .checked_next_power_of_two()
        .unwrap_or(usize::MAX)
        .max(4)
        .saturating_mul(std::mem::size_of::<Body>());
    map.saturating_add(list)
}

/// Buckets the deduplication map allocates for `bodies` bodies: the table keeps
/// an eighth of its buckets empty and doubles its size, so 57345 bodies already
/// occupy 131072 buckets.
fn dedup_buckets(bodies: usize) -> usize {
    if bodies < 8 {
        return 8;
    }
    (bodies.saturating_mul(8) / 7)
        .checked_next_power_of_two()
        .unwrap_or(usize::MAX)
}

/// Bytes a posting body costs in addition to its payload.
const POSTING_OVERHEAD: usize = format::POSTING_CRC_LEN as usize;

/// Header of a serialized roaring bitmap.
const ROARING_HEADER: usize = 8;

/// Bytes one roaring container costs in a serialized bitmap: the key, the
/// cardinality and the offset of its values.
const ROARING_CONTAINER: usize = 8;

/// Bytes the values of a roaring container cost once it is a bitmap rather than
/// an array.
const ROARING_BITMAP_DATA: usize = 8 * 1024;

/// Bytes one value adds to a serialized roaring bitmap at least, container
/// descriptions excluded.
const ROARING_VALUE_MIN: usize = 2;

/// Largest number of roaring containers a posting can occupy, and the number
/// of segment ids that share one high 16-bit key.
const ROARING_CONTAINERS: usize = 1 << 16;

/// Bytes a roaring container holds in memory on top of its values.
const ROARING_CONTAINER_OVERHEAD: usize = 64;

/// Bytes one value occupies in a roaring container, store growth included.
const ROARING_VALUE_IN_MEMORY: usize = 4;

/// Bytes one bucket of the posting deduplication map costs: a checksum, a body
/// index and the control byte of the table.
const DEDUP_BUCKET: usize = std::mem::size_of::<(u32, u32)>() + 1;

/// Control bytes the posting deduplication map allocates on top of one per
/// bucket.
const DEDUP_CONTROL: usize = 16;

/// Upper bound of one node record: two kind bytes and the widest value of every
/// fixed-width column.
const WIDEST_RECORD: usize = 2 + 8 + 2 * 8 + 8 + 8;

/// Posting encoding chosen for one node.
enum Posting {
    /// The segments are fully described by the node record: `POSTING_ALL`, or
    /// `POSTING_SINGLE` with its segment number in the offset column.
    Inline { kind: u8, value: u64 },
    /// The segments are stored as a body with this payload.
    Body(u8, Vec<u8>),
}

/// Appends the blob of `blob`.
///
/// Returns `None` when the description violates the layout invariants, when an
/// offset does not fit its chosen width or when a section would exceed the
/// 4 GiB section limit of the format.
pub(crate) fn serialize(blob: &OutBlob<'_>) -> Option<Vec<u8>> {
    let segment_count = format::segment_count(blob.total_rows, blob.granularity)?;
    validate(blob, segment_count)?;

    let dict_keys_bytes = blob
        .dict_keys
        .iter()
        .try_fold(0usize, |acc, key| acc.checked_add(key.len()))?;
    let dict_keys_len = u32::try_from(dict_keys_bytes).ok()?;
    let field_count = u32::try_from(blob.dict_keys.len()).ok()?;
    let dict_off_width = Width::choose(u64::try_from(dict_keys_bytes).ok()?);
    let dict_offsets_bytes = if blob.dict_keys.is_empty() {
        0
    } else {
        blob.dict_keys
            .len()
            .checked_add(1)?
            .checked_mul(dict_off_width.len())?
    };
    let dict_offsets_len = u32::try_from(dict_offsets_bytes).ok()?;

    // The postings come first: their size decides the width of the offset and
    // length columns of the node table.
    let mut postings = PostingStore::default();
    let mut inlined_segment = 0u64;
    let mut encodings = Vec::with_capacity(blob.nodes.len());
    for node in &blob.nodes {
        if node.kind == format::NODE_ROOT {
            encodings.push((format::POSTING_ALL, 0u64, 0u64));
            continue;
        }
        let encoding = match encode_segments(&node.segments, segment_count)? {
            Posting::Inline { kind, value } => {
                inlined_segment = inlined_segment.max(value);
                (kind, value, 0)
            }
            Posting::Body(kind, payload) => {
                let (offset, len) = postings.intern(kind, &payload)?;
                (kind, offset, len)
            }
        };
        encodings.push(encoding);
    }

    let widths = Widths {
        dict_off: dict_off_width,
        key: Width::choose(field_count as u64),
        node: Width::choose(u64::try_from(blob.nodes.len()).ok()?),
        post_off: Width::choose(u64::try_from(postings.buf.len()).ok()?.max(inlined_segment)),
        post_len: Width::choose(postings.max_len),
    };
    let node_table_bytes = format::node_record_len(&widths).checked_mul(blob.nodes.len())?;
    let node_table_len = u32::try_from(node_table_bytes).ok()?;
    let node_count = u32::try_from(blob.nodes.len()).ok()?;
    let postings_offset = format::HEADER_LEN
        .checked_add(dict_keys_bytes)?
        .checked_add(dict_offsets_bytes)?
        .checked_add(node_table_bytes)?;
    let total = postings_offset.checked_add(postings.buf.len())?;

    // One buffer for the whole blob: every section is appended where it lands,
    // so neither the dictionary nor the node table is materialized twice.
    let mut out = Vec::with_capacity(total);
    out.resize(format::HEADER_LEN, 0);
    for key in &blob.dict_keys {
        out.extend_from_slice(key);
    }
    let dict_end = out.len();
    if !blob.dict_keys.is_empty() {
        let mut offset = 0u64;
        for key in &blob.dict_keys {
            dict_off_width.write(&mut out, offset)?;
            offset = offset.checked_add(u64::try_from(key.len()).ok()?)?;
        }
        dict_off_width.write(&mut out, offset)?;
    }
    let offsets_end = out.len();
    for (node, encoding) in blob.nodes.iter().zip(&encodings) {
        format::write_node(
            &mut out,
            &widths,
            &format::NodeRecord {
                kind: node.kind,
                posting: encoding.0,
                key: node.key,
                first_child: node.first_child,
                child_count: node.child_count,
                post_offset: encoding.1,
                post_len: encoding.2,
            },
        )?;
    }
    let node_end = out.len();
    out.extend_from_slice(&postings.buf);
    let end = out.len();
    if dict_end.checked_sub(format::HEADER_LEN)? != dict_keys_bytes
        || offsets_end.checked_sub(dict_end)? != dict_offsets_bytes
        || node_end.checked_sub(offsets_end)? != node_table_bytes
        || end.checked_sub(node_end)? != postings.buf.len()
    {
        return None;
    }

    let header = format::Header {
        column_id: blob.column_id,
        granularity: blob.granularity,
        total_rows: blob.total_rows,
        segment_count,
        node_count,
        field_count,
        dict_keys_len,
        dict_offsets_len,
        node_table_len,
        postings_offset: u64::try_from(node_end).ok()?,
        postings_len: u64::try_from(postings.buf.len()).ok()?,
        dict_crc: crc32fast::hash(&out[format::HEADER_LEN..offsets_end]),
        node_crc: crc32fast::hash(&out[offsets_end..node_end]),
        postings_crc: crc32fast::hash(&out[node_end..end]),
        widths,
    };
    let mut header_bytes = Vec::with_capacity(format::HEADER_LEN);
    format::write_header(&mut header_bytes, &header)?;
    out.get_mut(..format::HEADER_LEN)?
        .copy_from_slice(header_bytes.get(..format::HEADER_LEN)?);
    Some(out)
}

/// Checks the invariants the reader relies on.
fn validate(blob: &OutBlob<'_>, segment_count: u32) -> Option<()> {
    if blob.granularity == 0 || blob.nodes.is_empty() {
        return None;
    }
    for pair in blob.dict_keys.windows(2) {
        if pair[0] >= pair[1] {
            return None;
        }
    }
    for key in &blob.dict_keys {
        std::str::from_utf8(key).ok()?;
    }
    let mut cursor = 1usize;
    for (id, node) in blob.nodes.iter().enumerate() {
        if node.first_child as usize != cursor {
            return None;
        }
        // Every node must be laid out after the nodes already covered, so no
        // node can be its own parent or a child of a later node.
        if cursor <= id {
            return None;
        }
        cursor = cursor.checked_add(node.child_count as usize)?;
        if cursor > blob.nodes.len() {
            return None;
        }
        if (id == 0) != (node.kind == format::NODE_ROOT) {
            return None;
        }
        if node.kind != format::NODE_ROOT && !format::is_edge_kind(node.kind) {
            return None;
        }
        match node.kind {
            format::NODE_FIELD if node.key as usize >= blob.dict_keys.len() => return None,
            format::NODE_ARRAY if node.key != 0 => return None,
            format::NODE_ROOT if !node.segments.is_empty() => return None,
            _ => {}
        }
        if node.kind != format::NODE_ROOT && node.segments.is_empty() {
            return None;
        }
        let mut previous: Option<u32> = None;
        for segment in &node.segments {
            if *segment >= segment_count {
                return None;
            }
            if previous.is_some_and(|previous| previous >= *segment) {
                return None;
            }
            previous = Some(*segment);
        }
        let children = node.first_child as usize..cursor;
        for pair in blob.nodes[children].windows(2) {
            if (pair[0].kind, pair[0].key) >= (pair[1].kind, pair[1].key) {
                return None;
            }
        }
    }
    if cursor != blob.nodes.len() {
        return None;
    }
    Some(())
}

/// Encodes the segment set of one node, cheapest encoding first.
///
/// The all and single encodings allocate nothing. The sparse encodings are
/// compared by their real payload sizes, and only the winner is materialized:
/// the size of the roaring bitmap is counted from the segments, so a posting
/// that ends up as a bitset never builds a bitmap, and vice versa.
fn encode_segments(segments: &[u32], segment_count: u32) -> Option<Posting> {
    if segments.is_empty() || segment_count == 0 {
        return None;
    }
    if segments.len() == segment_count as usize {
        return Some(Posting::Inline {
            kind: format::POSTING_ALL,
            value: 0,
        });
    }
    if let [segment] = segments {
        return Some(Posting::Inline {
            kind: format::POSTING_SINGLE,
            value: *segment as u64,
        });
    }
    if bitset_len(segment_count as usize) <= roaring_len(segments) {
        return Some(Posting::Body(
            format::POSTING_BITSET,
            encode_bitset(segments, segment_count),
        ));
    }
    let bitmap = roaring(segments);
    let mut payload = Vec::with_capacity(bitmap.serialized_size());
    RoaringBitmap::serialize_into(&bitmap, &mut payload).ok()?;
    Some(Posting::Body(format::POSTING_ROARING, payload))
}

/// Serialized size of the roaring encoding of `segments`.
///
/// The containers are counted instead of built, so this equals
/// [`RoaringBitmap::serialized_size`] without allocating. `segments` must be
/// ascending: the values of a container share their high 16 bits.
fn roaring_len(segments: &[u32]) -> usize {
    let mut len = ROARING_HEADER;
    let mut start = 0;
    while start < segments.len() {
        let key = segments[start] >> 16;
        let mut end = start + 1;
        while end < segments.len() && (segments[end] >> 16) == key {
            end += 1;
        }
        let values = end - start;
        len = len
            .saturating_add(ROARING_CONTAINER)
            .saturating_add(values.saturating_mul(2).min(ROARING_BITMAP_DATA));
        start = end;
    }
    len
}

fn encode_bitset(segments: &[u32], segment_count: u32) -> Vec<u8> {
    let mut bitset = vec![0u8; bitset_len(segment_count as usize)];
    for segment in segments {
        let byte = *segment as usize / 8;
        let bit = *segment as usize % 8;
        bitset[byte] |= 1 << bit;
    }
    bitset
}

fn roaring(segments: &[u32]) -> RoaringBitmap {
    let mut bitmap = RoaringBitmap::new();
    for segment in segments {
        bitmap.insert(*segment);
    }
    bitmap
}

/// One body of a [`PostingStore`].
#[derive(Clone, Copy)]
struct Body {
    /// Start of the body in the store, checksum included.
    offset: u64,
    /// Payload length in bytes, checksum excluded.
    len: usize,
    /// Posting kind the payload is encoded with.
    kind: u8,
    /// Body sharing the checksum, [`NO_BODY`] at the end of the chain.
    next: BodyIndex,
}

/// Index of one [`Body`] in a [`PostingStore`].
type BodyIndex = u32;

/// End of a chain of bodies sharing a checksum.
const NO_BODY: BodyIndex = BodyIndex::MAX;

/// Checksummed, content-deduplicated posting bodies of one blob.
#[derive(Default)]
struct PostingStore {
    buf: Vec<u8>,
    /// Checksum to the body interned last with it; the bodies sharing the
    /// checksum are chained through [`Body::next`].
    seen: HashMap<u32, BodyIndex>,
    /// Header of every body in `buf`, in insertion order.
    bodies: Vec<Body>,
    max_len: u64,
}

impl PostingStore {
    /// Returns the `(offset, len)` of a body holding exactly `payload`.
    ///
    /// A body is reused only when its kind, its length and every byte of its
    /// payload match, so a checksum collision can only cost time, never share a
    /// body between different contents.
    fn intern(&mut self, kind: u8, payload: &[u8]) -> Option<(u64, u64)> {
        let checksum = crc32fast::hash(payload);
        let len = POSTING_OVERHEAD as u64 + payload.len() as u64;
        let head = self.seen.get(&checksum).copied().unwrap_or(NO_BODY);
        let mut candidate = head;
        while candidate != NO_BODY {
            let body = self.bodies[candidate as usize];
            let start = body.offset as usize + POSTING_OVERHEAD;
            if body.kind == kind
                && body.len == payload.len()
                && start
                    .checked_add(payload.len())
                    .and_then(|end| self.buf.get(start..end))
                    == Some(payload)
            {
                return Some((body.offset, len));
            }
            candidate = body.next;
        }
        let offset = self.buf.len() as u64;
        let index = BodyIndex::try_from(self.bodies.len()).ok()?;
        self.buf.extend_from_slice(&checksum.to_le_bytes());
        self.buf.extend_from_slice(payload);
        self.bodies.push(Body {
            offset,
            len: payload.len(),
            kind,
            next: head,
        });
        self.seen.insert(checksum, index);
        self.max_len = self.max_len.max(len);
        Some((offset, len))
    }
}

#[cfg(test)]
mod tests {
    use super::super::format::{self, POSTING_CRC_LEN, Width};
    use super::{OutBlob, OutNode, serialize};

    const COLUMN: u32 = 3;

    fn root(child_count: u32) -> OutNode {
        OutNode {
            kind: format::NODE_ROOT,
            key: 0,
            first_child: 1,
            child_count,
            segments: Vec::new(),
        }
    }

    fn field(key: u32, first_child: u32, segments: Vec<u32>) -> OutNode {
        OutNode {
            kind: format::NODE_FIELD,
            key,
            first_child,
            child_count: 0,
            segments,
        }
    }

    fn blob(rows: u64, dict_keys: Vec<&'static [u8]>, nodes: Vec<OutNode>) -> Vec<u8> {
        let out = OutBlob {
            column_id: COLUMN,
            granularity: 1,
            total_rows: rows,
            dict_keys,
            nodes,
        };
        serialize(&out).expect("blob")
    }

    fn record(blob: &[u8], node: u32) -> format::NodeRecord {
        let header = format::parse_header(blob).expect("header");
        let record_len = format::node_record_len(&header.widths);
        let start = header.postings_offset as usize - header.node_table_len as usize;
        let table = &blob[start..start + header.node_table_len as usize];
        format::read_node(table, &header.widths, record_len, node).expect("record")
    }

    #[test]
    fn a_posting_of_single_value_containers_is_charged_per_container() {
        // Thirty-two segments, each in its own high-16-bit container: every
        // container costs a description plus one value, so the charge is
        // `8 + 10 * 32` and not `8 + 6 * 32`.
        assert_eq!(
            super::posting_len(32, 32 * (1 << 16) + 1),
            POSTING_CRC_LEN as usize + 8 + 10 * 32
        );
    }

    #[test]
    fn a_sparse_roaring_posting_is_bounded_by_the_segment_id_space() {
        let segment_count = 2_097_152;
        let segments = segment_count / 32;
        assert_eq!(super::roaring_container_count(segments, segment_count), 32);
        let bound = super::roaring_len_bound(segments, segment_count);
        assert_eq!(bound, 8 + 8 * 32 + 2 * segments);
        assert_eq!(
            super::posting_scratch(segments, segment_count),
            super::ROARING_CONTAINER_OVERHEAD * 32
                + super::ROARING_VALUE_IN_MEMORY * segments
                + bound
        );
    }

    #[test]
    fn a_roaring_posting_of_one_value_per_container_matches_its_charge() {
        let rows = 32 * (1 << 16) as u64 + 1;
        let segments: Vec<u32> = (0..32).map(|key| key * (1 << 16) + 1).collect();
        let out = OutBlob {
            column_id: COLUMN,
            granularity: 1,
            total_rows: rows,
            dict_keys: vec![b"spread"],
            nodes: vec![root(1), field(0, 2, segments)],
        };
        let blob = serialize(&out).expect("blob");
        let spread = record(&blob, 1);
        assert_eq!(spread.posting, format::POSTING_ROARING);
        assert_eq!(spread.post_len, 8 + 10 * 32 + POSTING_CRC_LEN);
        assert_eq!(
            super::posting_len(32, rows as usize),
            spread.post_len as usize
        );

        // The containers the posting is built from are charged as well, so the
        // peak is not simply the length of the serialized postings.
        let containers =
            super::ROARING_CONTAINER_OVERHEAD * 32 + super::ROARING_VALUE_IN_MEMORY * 32;
        let peak = super::estimate_peak(
            out.dict_keys.iter().map(|key| key.len()).sum(),
            out.dict_keys.len(),
            out.nodes.len(),
            u32::try_from(rows).expect("segment count"),
            |node| (out.nodes[node].kind, out.nodes[node].segments.len()),
        );
        assert!(peak >= blob.len() + containers);
    }

    #[test]
    fn the_all_and_single_postings_carry_no_body() {
        let blob = blob(
            8,
            vec![&b"all"[..], &b"one"[..]],
            vec![root(2), field(0, 3, (0..8).collect()), field(1, 3, vec![1])],
        );
        let header = format::parse_header(&blob).expect("header");
        assert_eq!(header.postings_len, 0);
        let all = record(&blob, 1);
        assert_eq!(all.posting, format::POSTING_ALL);
        assert_eq!(all.post_offset, 0);
        assert_eq!(all.post_len, 0);
        let single = record(&blob, 2);
        assert_eq!(single.posting, format::POSTING_SINGLE);
        assert_eq!(single.post_offset, 1);
        assert_eq!(single.post_len, 0);
    }

    #[test]
    fn a_sparse_posting_is_stored_smaller_than_its_dense_alternative() {
        let sparse_blob = blob(
            300,
            vec![b"sparse"],
            vec![root(1), field(0, 2, vec![7, 250])],
        );
        let sparse = record(&sparse_blob, 1);
        assert_eq!(sparse.posting, format::POSTING_ROARING);
        let payload = sparse.post_len - POSTING_CRC_LEN;
        assert!(payload < (300usize).div_ceil(8) as u64);

        let dense_blob = blob(
            300,
            vec![b"dense"],
            vec![root(1), field(0, 2, (0..100).collect())],
        );
        let dense = record(&dense_blob, 1);
        assert_eq!(dense.posting, format::POSTING_BITSET);
        assert_eq!(dense.post_len - POSTING_CRC_LEN, (300u64).div_ceil(8));
    }

    #[test]
    fn an_inlined_segment_widens_the_offset_column() {
        let blob = blob(
            100_000,
            vec![b"one"],
            vec![root(1), field(0, 2, vec![70_000])],
        );
        let header = format::parse_header(&blob).expect("header");
        assert_eq!(header.postings_len, 0);
        assert_eq!(header.widths.post_off, Width::U32);
        let single = record(&blob, 1);
        assert_eq!(single.posting, format::POSTING_SINGLE);
        assert_eq!(single.post_offset, 70_000);
    }

    #[test]
    fn a_self_referencing_node_is_rejected() {
        let out = OutBlob {
            column_id: COLUMN,
            granularity: 1,
            total_rows: 1,
            dict_keys: vec![b"a"],
            nodes: vec![
                root(0),
                OutNode {
                    kind: format::NODE_FIELD,
                    key: 0,
                    first_child: 1,
                    child_count: 1,
                    segments: vec![0],
                },
            ],
        };
        assert!(serialize(&out).is_none());
    }

    #[test]
    fn serializing_a_non_utf8_field_name_is_rejected() {
        let out = OutBlob {
            column_id: COLUMN,
            granularity: 1,
            total_rows: 1,
            dict_keys: vec![b"\xFF"],
            nodes: vec![root(1), field(0, 2, vec![0])],
        };
        assert!(serialize(&out).is_none());
    }

    #[test]
    fn a_shared_checksum_does_not_share_a_body_of_another_length() {
        let mut store = super::PostingStore::default();
        let (long, _) = store
            .intern(format::POSTING_ROARING, b"abcdef")
            .expect("body");
        // A collision puts the checksum of "abc" on the body holding "abcdef".
        store.seen.insert(crc32fast::hash(b"abc"), 0);
        let (offset, len) = store.intern(format::POSTING_ROARING, b"abc").expect("body");
        assert_ne!(offset, long);
        assert_eq!(len, POSTING_CRC_LEN + 3);
        assert_eq!(store.buf.len(), 2 * POSTING_CRC_LEN as usize + 9);
    }

    #[test]
    fn a_shared_checksum_does_not_match_past_the_end_of_a_body() {
        let mut store = super::PostingStore::default();
        store.intern(format::POSTING_BITSET, b"ab").expect("body");
        store.intern(format::POSTING_BITSET, b"cd").expect("body");
        // "ab" is followed by the checksum of "cd", so this payload reads like
        // the start of the first body while running past its end.
        let mut crossing = b"ab".to_vec();
        crossing.extend_from_slice(&crc32fast::hash(b"cd").to_le_bytes()[..2]);
        store.seen.insert(crc32fast::hash(&crossing), 0);
        let (offset, len) = store
            .intern(format::POSTING_BITSET, &crossing)
            .expect("body");
        assert_ne!(offset, 0);
        assert_eq!(len, POSTING_CRC_LEN + crossing.len() as u64);
        let start = offset as usize + super::POSTING_OVERHEAD;
        assert_eq!(
            store.buf.get(start..start + crossing.len()),
            Some(&crossing[..])
        );
    }

    #[test]
    fn a_shared_checksum_does_not_share_a_body_of_another_content() {
        let mut store = super::PostingStore::default();
        store.intern(format::POSTING_BITSET, b"ab").expect("body");
        // A collision puts the checksum of "xy" on the body holding "ab".
        store.seen.insert(crc32fast::hash(b"xy"), 0);
        let (offset, _) = store.intern(format::POSTING_BITSET, b"xy").expect("body");
        assert_ne!(offset, 0);
    }

    #[test]
    fn identical_bodies_are_still_shared() {
        let mut store = super::PostingStore::default();
        let (first, _) = store.intern(format::POSTING_BITSET, b"ab").expect("body");
        let (second, len) = store.intern(format::POSTING_BITSET, b"ab").expect("body");
        assert_eq!(first, second);
        assert_eq!(len, POSTING_CRC_LEN + 2);
        assert_eq!(store.buf.len(), POSTING_CRC_LEN as usize + 2);
    }

    #[test]
    fn a_body_is_never_shared_by_postings_of_another_kind() {
        let mut store = super::PostingStore::default();
        let (bitset, _) = store.intern(format::POSTING_BITSET, b"x").expect("body");
        let (roaring, _) = store.intern(format::POSTING_ROARING, b"x").expect("body");
        assert_ne!(bitset, roaring);
    }

    #[test]
    fn the_dedup_table_is_charged_at_the_capacity_it_allocates() {
        // 57345 distinct three-byte bodies, as many as 24 segments of bitsets
        // can produce, fill a table of 131072 buckets and a list of 65536
        // slots although only 57345 bodies exist.
        assert_eq!(super::dedup_buckets(57_345), 131_072);
        let charge = super::dedup_len(57_345);
        assert!(charge >= 131_072 * super::DEDUP_BUCKET);
        assert!(charge > 65_536 * std::mem::size_of::<super::Body>());
        assert_eq!(super::dedup_len(0), 0);
    }
}
