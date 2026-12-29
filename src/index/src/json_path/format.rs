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

//! Byte layout of the JSON path index blob.
//!
//! All integers are little endian. Fixed-width tables pick the narrowest of
//! 16/32/64 bits that fits the largest value they hold, so a small blob carries
//! small offsets and a large one does not overflow.

/// Magic bytes at the start of a JSON path index blob.
pub(crate) const MAGIC: [u8; 4] = *b"GJPI";

/// Version of the JSON path index blob layout.
///
/// The version is independent of the physical version of the JSON2 column and
/// of the Puffin file that stores the blob.
pub const FORMAT_VERSION: u8 = 1;

/// Length of the blob header in bytes.
pub(crate) const HEADER_LEN: usize = 96;

/// Number of leading header bytes covered by the header checksum.
pub(crate) const HEADER_CRC_LEN: usize = 68;

/// Kind of the implicit root node. It is not an edge kind.
pub(crate) const NODE_ROOT: u8 = 0;
/// Kind of a node reached through an object member.
pub(crate) const NODE_FIELD: u8 = 1;
/// Kind of a node reached through an array element.
pub(crate) const NODE_ARRAY: u8 = 2;

/// Posting kind that covers every segment of the blob inline.
pub(crate) const POSTING_ALL: u8 = 0;
/// Posting kind that inlines a single segment number in the node record.
pub(crate) const POSTING_SINGLE: u8 = 1;
/// Posting kind stored as a dense bitmap over segment numbers.
pub(crate) const POSTING_BITSET: u8 = 2;
/// Posting kind stored as a roaring bitmap over segment numbers.
pub(crate) const POSTING_ROARING: u8 = 3;

/// Length of the checksum prefix of one posting body.
///
/// Only the bitset and roaring postings have a body; `POSTING_ALL` and
/// `POSTING_SINGLE` are inlined in the node record.
pub(crate) const POSTING_CRC_LEN: u64 = 4;

const OFF_MAGIC: usize = 0;
const OFF_VERSION: usize = 4;
const OFF_FLAGS: usize = 5;
const OFF_DICT_OFF_WIDTH: usize = 6;
const OFF_KEY_WIDTH: usize = 7;
const OFF_NODE_WIDTH: usize = 8;
const OFF_POST_OFF_WIDTH: usize = 9;
const OFF_POST_LEN_WIDTH: usize = 10;
const OFF_GRANULARITY: usize = 12;
const OFF_COLUMN_ID: usize = 16;
const OFF_TOTAL_ROWS: usize = 20;
const OFF_SEGMENT_COUNT: usize = 28;
const OFF_NODE_COUNT: usize = 32;
const OFF_FIELD_COUNT: usize = 36;
const OFF_DICT_KEYS_LEN: usize = 40;
const OFF_DICT_OFFSETS_LEN: usize = 44;
const OFF_NODE_TABLE_LEN: usize = 48;
const OFF_POSTINGS_LEN: usize = 52;
const OFF_POSTINGS_OFFSET: usize = 60;
const OFF_HEADER_CRC: usize = 68;
const OFF_DICT_CRC: usize = 72;
const OFF_NODE_CRC: usize = 76;
const OFF_POSTINGS_CRC: usize = 80;

/// Number of segments needed to cover `total_rows` rows of `granularity` rows.
pub(crate) fn segment_count(total_rows: u64, granularity: u32) -> Option<u32> {
    if granularity == 0 {
        return None;
    }
    u32::try_from(total_rows.div_ceil(granularity as u64)).ok()
}

/// Fixed-width integer encoding used inside the blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Width {
    U16,
    U32,
    U64,
}

impl Width {
    /// Reads back a width code, rejecting codes this version does not know.
    pub(crate) fn from_code(code: u8) -> Option<Self> {
        match code {
            2 => Some(Width::U16),
            4 => Some(Width::U32),
            8 => Some(Width::U64),
            _ => None,
        }
    }

    pub(crate) fn code(self) -> u8 {
        match self {
            Width::U16 => 2,
            Width::U32 => 4,
            Width::U64 => 8,
        }
    }

    pub(crate) fn len(self) -> usize {
        self.code() as usize
    }

    pub(crate) fn max(self) -> u64 {
        match self {
            Width::U16 => u16::MAX as u64,
            Width::U32 => u32::MAX as u64,
            Width::U64 => u64::MAX,
        }
    }

    /// Narrowest width that holds `value`.
    pub(crate) fn choose(value: u64) -> Width {
        if value <= u16::MAX as u64 {
            Width::U16
        } else if value <= u32::MAX as u64 {
            Width::U32
        } else {
            Width::U64
        }
    }

    /// Appends `value`, or reports an offset overflow of the chosen width.
    pub(crate) fn write(self, out: &mut Vec<u8>, value: u64) -> Option<()> {
        if value > self.max() {
            return None;
        }
        match self {
            Width::U16 => out.extend_from_slice(&(value as u16).to_le_bytes()),
            Width::U32 => out.extend_from_slice(&(value as u32).to_le_bytes()),
            Width::U64 => out.extend_from_slice(&value.to_le_bytes()),
        }
        Some(())
    }

    /// Reads the `index`-th value of a fixed-width table.
    pub(crate) fn read(self, table: &[u8], index: usize) -> Option<u64> {
        let start = index.checked_mul(self.len())?;
        let end = start.checked_add(self.len())?;
        let bytes = table.get(start..end)?;
        Some(match self {
            Width::U16 => u16::from_le_bytes([bytes[0], bytes[1]]) as u64,
            Width::U32 => u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as u64,
            Width::U64 => u64::from_le_bytes(bytes.try_into().ok()?),
        })
    }
}

/// Widths of the fixed-width columns inside the blob.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Widths {
    pub dict_off: Width,
    pub key: Width,
    pub node: Width,
    pub post_off: Width,
    pub post_len: Width,
}

/// Header of a JSON path index blob.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Header {
    pub column_id: u32,
    pub granularity: u32,
    pub total_rows: u64,
    pub segment_count: u32,
    pub node_count: u32,
    pub field_count: u32,
    pub dict_keys_len: u32,
    pub dict_offsets_len: u32,
    pub node_table_len: u32,
    pub postings_offset: u64,
    pub postings_len: u64,
    pub dict_crc: u32,
    pub node_crc: u32,
    pub postings_crc: u32,
    pub widths: Widths,
}

impl Header {
    /// End of the node table, which is also the start of the posting section.
    pub fn directory_end(&self) -> Option<usize> {
        let mut end = HEADER_LEN;
        end = end.checked_add(self.dict_keys_len as usize)?;
        end = end.checked_add(self.dict_offsets_len as usize)?;
        end.checked_add(self.node_table_len as usize)
    }
}

fn u8_at(bytes: &[u8], offset: usize) -> Option<u8> {
    bytes.get(offset).copied()
}

fn u32_at(bytes: &[u8], offset: usize) -> Option<u32> {
    let end = offset.checked_add(4)?;
    Some(u32::from_le_bytes(bytes.get(offset..end)?.try_into().ok()?))
}

fn u64_at(bytes: &[u8], offset: usize) -> Option<u64> {
    let end = offset.checked_add(8)?;
    Some(u64::from_le_bytes(bytes.get(offset..end)?.try_into().ok()?))
}

fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

/// Appends the fixed-size header of `header`.
pub(crate) fn write_header(out: &mut Vec<u8>, header: &Header) -> Option<()> {
    let postings_offset = header.postings_offset;
    let mut bytes = [0u8; HEADER_LEN];
    bytes[OFF_MAGIC..OFF_MAGIC + MAGIC.len()].copy_from_slice(&MAGIC);
    bytes[OFF_VERSION] = FORMAT_VERSION;
    bytes[OFF_FLAGS] = 0;
    bytes[OFF_DICT_OFF_WIDTH] = header.widths.dict_off.code();
    bytes[OFF_KEY_WIDTH] = header.widths.key.code();
    bytes[OFF_NODE_WIDTH] = header.widths.node.code();
    bytes[OFF_POST_OFF_WIDTH] = header.widths.post_off.code();
    bytes[OFF_POST_LEN_WIDTH] = header.widths.post_len.code();
    put_u32(&mut bytes, OFF_GRANULARITY, header.granularity);
    put_u32(&mut bytes, OFF_COLUMN_ID, header.column_id);
    put_u64(&mut bytes, OFF_TOTAL_ROWS, header.total_rows);
    put_u32(&mut bytes, OFF_SEGMENT_COUNT, header.segment_count);
    put_u32(&mut bytes, OFF_NODE_COUNT, header.node_count);
    put_u32(&mut bytes, OFF_FIELD_COUNT, header.field_count);
    put_u32(&mut bytes, OFF_DICT_KEYS_LEN, header.dict_keys_len);
    put_u32(&mut bytes, OFF_DICT_OFFSETS_LEN, header.dict_offsets_len);
    put_u32(&mut bytes, OFF_NODE_TABLE_LEN, header.node_table_len);
    put_u64(&mut bytes, OFF_POSTINGS_LEN, header.postings_len);
    put_u64(&mut bytes, OFF_POSTINGS_OFFSET, postings_offset);
    put_u32(&mut bytes, OFF_DICT_CRC, header.dict_crc);
    put_u32(&mut bytes, OFF_NODE_CRC, header.node_crc);
    put_u32(&mut bytes, OFF_POSTINGS_CRC, header.postings_crc);
    let header_crc = crc32fast::hash(&bytes[..HEADER_CRC_LEN]);
    put_u32(&mut bytes, OFF_HEADER_CRC, header_crc);
    out.extend_from_slice(&bytes);
    Some(())
}

/// Parses and validates the fixed-size header of `blob`.
///
/// Unknown magic, format version, flag bits, reserved bytes or width codes are
/// rejected: this version cannot interpret such a blob, and a reader that
/// cannot interpret the directory must never report paths as absent.
pub(crate) fn parse_header(blob: &[u8]) -> Option<Header> {
    if blob.len() < HEADER_LEN {
        return None;
    }
    if blob[OFF_MAGIC..OFF_MAGIC + MAGIC.len()] != MAGIC {
        return None;
    }
    if u8_at(blob, OFF_VERSION)? != FORMAT_VERSION {
        return None;
    }
    if u8_at(blob, OFF_FLAGS)? != 0 {
        return None;
    }
    let widths = Widths {
        dict_off: Width::from_code(u8_at(blob, OFF_DICT_OFF_WIDTH)?)?,
        key: Width::from_code(u8_at(blob, OFF_KEY_WIDTH)?)?,
        node: Width::from_code(u8_at(blob, OFF_NODE_WIDTH)?)?,
        post_off: Width::from_code(u8_at(blob, OFF_POST_OFF_WIDTH)?)?,
        post_len: Width::from_code(u8_at(blob, OFF_POST_LEN_WIDTH)?)?,
    };
    if u8_at(blob, 11)? != 0 {
        return None;
    }
    if blob[84..HEADER_LEN].iter().any(|byte| *byte != 0) {
        return None;
    }
    if crc32fast::hash(&blob[..HEADER_CRC_LEN]) != u32_at(blob, OFF_HEADER_CRC)? {
        return None;
    }
    let header = Header {
        column_id: u32_at(blob, OFF_COLUMN_ID)?,
        granularity: u32_at(blob, OFF_GRANULARITY)?,
        total_rows: u64_at(blob, OFF_TOTAL_ROWS)?,
        segment_count: u32_at(blob, OFF_SEGMENT_COUNT)?,
        node_count: u32_at(blob, OFF_NODE_COUNT)?,
        field_count: u32_at(blob, OFF_FIELD_COUNT)?,
        dict_keys_len: u32_at(blob, OFF_DICT_KEYS_LEN)?,
        dict_offsets_len: u32_at(blob, OFF_DICT_OFFSETS_LEN)?,
        node_table_len: u32_at(blob, OFF_NODE_TABLE_LEN)?,
        postings_len: u64_at(blob, OFF_POSTINGS_LEN)?,
        postings_offset: u64_at(blob, OFF_POSTINGS_OFFSET)?,
        dict_crc: u32_at(blob, OFF_DICT_CRC)?,
        node_crc: u32_at(blob, OFF_NODE_CRC)?,
        postings_crc: u32_at(blob, OFF_POSTINGS_CRC)?,
        widths,
    };
    Some(header)
}

/// One record of the node table.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NodeRecord {
    pub kind: u8,
    pub posting: u8,
    pub key: u32,
    pub first_child: u32,
    pub child_count: u32,
    pub post_offset: u64,
    pub post_len: u64,
}

/// Length of one node record for the given widths.
pub(crate) fn node_record_len(widths: &Widths) -> usize {
    2 + widths.key.len() + 2 * widths.node.len() + widths.post_off.len() + widths.post_len.len()
}

/// Sequential reader of one node record.
struct RecordCursor<'a> {
    record: &'a [u8],
    cursor: usize,
}

impl<'a> RecordCursor<'a> {
    fn byte(&mut self) -> Option<u8> {
        let value = *self.record.get(self.cursor)?;
        self.cursor += 1;
        Some(value)
    }

    fn width(&mut self, width: Width) -> Option<u64> {
        let value = width.read(self.record.get(self.cursor..)?, 0)?;
        self.cursor += width.len();
        Some(value)
    }

    fn u32(&mut self, width: Width) -> Option<u32> {
        u32::try_from(self.width(width)?).ok()
    }
}

/// Reads the record of node `node`.
pub(crate) fn read_node(
    node_table: &[u8],
    widths: &Widths,
    record_len: usize,
    node: u32,
) -> Option<NodeRecord> {
    let start = (node as usize).checked_mul(record_len)?;
    let mut cursor = RecordCursor {
        record: node_table.get(start..start.checked_add(record_len)?)?,
        cursor: 0,
    };
    Some(NodeRecord {
        kind: cursor.byte()?,
        posting: cursor.byte()?,
        key: cursor.u32(widths.key)?,
        first_child: cursor.u32(widths.node)?,
        child_count: cursor.u32(widths.node)?,
        post_offset: cursor.width(widths.post_off)?,
        post_len: cursor.width(widths.post_len)?,
    })
}

/// Appends the record of `node`.
pub(crate) fn write_node(out: &mut Vec<u8>, widths: &Widths, node: &NodeRecord) -> Option<()> {
    out.push(node.kind);
    out.push(node.posting);
    widths.key.write(out, node.key as u64)?;
    widths.node.write(out, node.first_child as u64)?;
    widths.node.write(out, node.child_count as u64)?;
    widths.post_off.write(out, node.post_offset)?;
    widths.post_len.write(out, node.post_len)?;
    Some(())
}

/// Whether `kind` is a posting kind this version can decode.
pub(crate) fn is_posting_kind(kind: u8) -> bool {
    matches!(
        kind,
        POSTING_ALL | POSTING_SINGLE | POSTING_BITSET | POSTING_ROARING
    )
}

/// Whether `kind` is an edge kind.
pub(crate) fn is_edge_kind(kind: u8) -> bool {
    matches!(kind, NODE_FIELD | NODE_ARRAY)
}

/// Recomputes the section and header checksums of `blob`.
///
/// Lets the format tests exercise the structural checks that run after the
/// checksums, which a plain byte flip never reaches.
#[cfg(test)]
pub(crate) fn reseal(blob: &mut [u8]) -> Option<()> {
    if blob.len() < HEADER_LEN {
        return None;
    }
    let dict_end = HEADER_LEN.checked_add(u32_at(blob, OFF_DICT_KEYS_LEN)? as usize)?;
    let offsets_end = dict_end.checked_add(u32_at(blob, OFF_DICT_OFFSETS_LEN)? as usize)?;
    let node_end = offsets_end.checked_add(u32_at(blob, OFF_NODE_TABLE_LEN)? as usize)?;
    let postings_start = usize::try_from(u64_at(blob, OFF_POSTINGS_OFFSET)?).ok()?;
    let postings_end =
        postings_start.checked_add(usize::try_from(u64_at(blob, OFF_POSTINGS_LEN)?).ok()?)?;
    let mut dict_crc = crc32fast::Hasher::new();
    dict_crc.update(blob.get(HEADER_LEN..offsets_end)?);
    let dict_crc = dict_crc.finalize();
    let node_crc = crc32fast::hash(blob.get(offsets_end..node_end)?);
    let postings_crc = crc32fast::hash(blob.get(postings_start..postings_end)?);
    put_u32(blob, OFF_DICT_CRC, dict_crc);
    put_u32(blob, OFF_NODE_CRC, node_crc);
    put_u32(blob, OFF_POSTINGS_CRC, postings_crc);
    let header_crc = crc32fast::hash(&blob[..HEADER_CRC_LEN]);
    put_u32(blob, OFF_HEADER_CRC, header_crc);
    Some(())
}
