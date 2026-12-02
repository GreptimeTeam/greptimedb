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

//! Explicit sample framing and bounded two-level metadata pages.

use crate::error::Result;
use crate::series_index::samples::codec::{self, Cursor, put_u32, put_u64};
use crate::series_index::samples::{
    Manifest, MetricSeriesId, VERSION, histogram, invalid, require, unsupported, valid_rows,
};

pub(super) const MAGIC: &[u8; 8] = b"GTSAMPLE";
pub(super) const HEADER_SIZE: u64 = 16;
pub(super) const FOOTER_SIZE: u64 = 16;
const FOOTER_MAGIC: &[u8; 8] = b"NARTGRP1";
/// Limit a single directory fetch even for a malformed footer.
pub(super) const MAX_GROUPS: usize = (8 * 1024 * 1024) / GROUP_BYTES;
pub(super) const PAGE_LIMIT: usize = 65536;
pub(super) const ROOT_CAPACITY: usize = (PAGE_LIMIT - 12) / 64;
/// Largest decoded block payload, and therefore the largest frame a decoder has to decompress.
pub(super) const CHUNK_LIMIT: usize = 1024 * 1024;
/// Fixed part of a block descriptor, before its 36-byte column descriptors.
///
/// The exact series key is not part of it. A descriptor keeps a fixed-size [`KeyRef`] into
/// the group's key area instead, so descriptor size is independent of key length and a key
/// longer than a metadata page is representable.
pub(super) const BLOCK_FIXED_BYTES: usize = 56;
/// Smallest possible block descriptor: the fixed part plus its three mandatory columns.
const MIN_BLOCK_BYTES: usize = BLOCK_FIXED_BYTES + 3 * 36;

/// Descriptor bytes for a block with `columns` column descriptors.
///
/// Independent of the key's length: the descriptor references the key, it does not hold it.
/// This is the one place the descriptor size formula lives, for the writer's page planning
/// and for readers that inspect decoded pages.
pub(super) fn descriptor_bytes(columns: usize) -> usize {
    BLOCK_FIXED_BYTES + 36 * columns
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PayloadReference {
    pub offset: u64,
    pub stored: u32,
    pub decoded: u32,
    pub encoding: u16,
    pub compression: u16,
}
impl PayloadReference {
    pub fn end(&self) -> Result<u64> {
        self.offset
            .checked_add(u64::from(self.stored))
            .ok_or_else(|| invalid("sample payload offset overflow"))
    }
    pub fn validate(&self, start: u64, end: u64, page: bool) -> Result<()> {
        let limit = if page { PAGE_LIMIT } else { CHUNK_LIMIT };
        require(
            self.stored > 0
                && self.decoded > 0
                && self.decoded as usize <= limit
                && self.stored as usize <= limit + 65536,
            "sample payload exceeds limits",
        )?;
        require(
            self.offset >= start && self.end()? <= end,
            "sample payload outside area",
        )?;
        if self.compression == 0 {
            require(self.stored == self.decoded, "raw samples length mismatch")?;
        }
        Ok(())
    }
    fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.offset);
        put_u32(out, self.stored);
        put_u32(out, self.decoded);
        out.extend(self.encoding.to_le_bytes());
        out.extend(self.compression.to_le_bytes());
        put_u32(out, 0);
    }
    fn decode(c: &mut Cursor<'_>) -> Result<Self> {
        let result = Self {
            offset: c.u64()?,
            stored: c.u32()?,
            decoded: c.u32()?,
            encoding: c.u16()?,
            compression: c.u16()?,
        };
        require(c.u32()? == 0, "nonzero sample payload reserved field")?;
        Ok(result)
    }
    fn validate_payload(&self, bytes: &[u8]) -> Result<()> {
        require(
            bytes.len() == self.stored as usize,
            "sample stored length mismatch",
        )
    }
    pub fn unpack(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        self.validate_payload(bytes)?;
        codec::decompress(bytes, self.compression, self.decoded as usize)
    }
    pub fn unpack_with_decoder<'a>(
        &self,
        bytes: &'a [u8],
        decoder: &'a mut codec::PayloadDecoder,
    ) -> Result<&'a [u8]> {
        self.validate_payload(bytes)?;
        decoder.decompress(bytes, self.compression, self.decoded as usize)
    }
}
const SMALL_CHUNK_BYTES: usize = 128;

/// Pack the last encoded column in place, keeping its offset within the block buffer.
pub(super) fn pack_chunk_tail(
    compressor: &mut zstd::bulk::Compressor<'_>,
    buffer: &mut Vec<u8>,
    compressed: &mut Vec<u8>,
    start: usize,
    encoding: u16,
) -> Result<PayloadReference> {
    let raw = &buffer[start..];
    let decoded = raw.len();
    require(
        decoded > 0 && decoded <= CHUNK_LIMIT,
        "sample encoded payload exceeds limit",
    )?;
    let mut compression = 0;
    if decoded > SMALL_CHUNK_BYTES {
        compressed.clear();
        compressed.reserve(zstd::zstd_safe::compress_bound(decoded));
        compressor
            .compress_to_buffer(raw, compressed)
            .map_err(|e| invalid(format!("sample compression: {e}")))?;
        if compressed.len() < decoded {
            compression = 1;
            buffer.truncate(start);
            buffer.extend_from_slice(compressed);
        }
    }
    let stored = &buffer[start..];
    let reference = PayloadReference {
        offset: start as u64,
        stored: stored.len() as u32,
        decoded: decoded as u32,
        encoding,
        compression,
    };
    reference.validate(reference.offset, reference.end()?, false)?;
    Ok(reference)
}

pub(super) fn pack_page_into<'a>(
    compressor: &mut zstd::bulk::Compressor<'_>,
    raw: &'a [u8],
    compressed: &'a mut Vec<u8>,
    offset: u64,
) -> Result<(PayloadReference, &'a [u8])> {
    require(
        !raw.is_empty() && raw.len() <= PAGE_LIMIT,
        "sample encoded payload exceeds limit",
    )?;
    compressed.clear();
    compressed.reserve(zstd::zstd_safe::compress_bound(raw.len()));
    compressor
        .compress_to_buffer(raw, compressed)
        .map_err(|e| invalid(format!("sample compression: {e}")))?;
    let (compression, stored) = if compressed.len() < raw.len() {
        (1, compressed.as_slice())
    } else {
        (0, raw)
    };
    let reference = PayloadReference {
        offset,
        stored: stored.len() as u32,
        decoded: raw.len() as u32,
        encoding: 1,
        compression,
    };
    reference.validate(offset, reference.end()?, true)?;
    Ok((reference, stored))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Bounds {
    pub first: MetricSeriesId,
    pub last: MetricSeriesId,
    pub min: i64,
    pub max: i64,
}
impl Bounds {
    pub fn validate(&self) -> Result<()> {
        require(
            self.first <= self.last && self.min <= self.max,
            "reversed sample bounds",
        )
    }
    pub fn extend(&mut self, next: Self) {
        self.last = next.last;
        self.min = self.min.min(next.min);
        self.max = self.max.max(next.max);
    }
    fn encode(&self, out: &mut Vec<u8>) {
        for id in [self.first, self.last] {
            put_u32(out, id.table_id);
            put_u64(out, id.tsid);
        }
        put_u64(out, self.min as u64);
        put_u64(out, self.max as u64);
    }
    fn decode(c: &mut Cursor<'_>) -> Result<Self> {
        let result = Self {
            first: MetricSeriesId {
                table_id: c.u32()?,
                tsid: c.u64()?,
            },
            last: MetricSeriesId {
                table_id: c.u32()?,
                tsid: c.u64()?,
            },
            min: c.u64()? as i64,
            max: c.u64()? as i64,
        };
        result.validate()?;
        Ok(result)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PageReference {
    pub bounds: Bounds,
    pub payload: PayloadReference,
}
impl PageReference {
    fn encode(&self, out: &mut Vec<u8>) {
        self.bounds.encode(out);
        self.payload.encode(out);
    }
    fn decode(c: &mut Cursor<'_>) -> Result<Self> {
        let reference = Self {
            bounds: Bounds::decode(c)?,
            payload: PayloadReference::decode(c)?,
        };
        if reference.payload.encoding != 1 || reference.payload.compression > 1 {
            return Err(unsupported("samples metadata codec"));
        }
        Ok(reference)
    }
}
#[derive(Debug, Clone)]
pub(super) struct Column {
    pub role: u32,
    pub id: u32,
    pub payload: PayloadReference,
    pub nulls: u32,
}
/// The location of one exact series key inside a group's key area.
///
/// This reference is the descriptor's whole identity. The key bytes themselves are stored
/// once per series in the group's key area, outside every bounded metadata page, so a key may
/// be longer than a page and the descriptor stays 12 bytes whatever its length is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct KeyRef {
    /// On disk, the group's `payload_end` plus the first key byte's offset in the decompressed key stream.
    pub offset: u64,
    /// Key length in bytes; nonzero.
    pub length: u32,
}

impl KeyRef {
    pub fn end(&self) -> Result<u64> {
        self.offset
            .checked_add(u64::from(self.length))
            .ok_or_else(|| invalid("sample key offset overflow"))
    }

    fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.offset);
        put_u32(out, self.length);
    }

    fn decode(c: &mut Cursor<'_>) -> Result<Self> {
        Ok(Self {
            offset: c.u64()?,
            length: c.u32()?,
        })
    }

    /// Requires this reference to name a nonempty key entry inside `area`.
    ///
    pub fn validate(&self, area: KeyArea) -> Result<()> {
        require(
            self.length > 0 && self.offset >= area.start && self.end()? <= area.end,
            "sample key reference outside key area",
        )
    }
}

/// A group's key area: exact series keys stored back to back, outside every metadata page.
///
/// Keys are appended in block order and are never page-bounded, so their length is bounded by
/// the part, not by `PAGE_LIMIT`. Because blocks are
/// ordered by exact key, every block of one series is adjacent and shares a single copy of the
/// key, which makes an equal [`KeyRef`] mean "the same exact series".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct KeyArea {
    pub start: u64,
    pub end: u64,
}

/// The three regions of one group, in file order: column payloads, exact series keys, pages.
#[derive(Debug, Clone, Copy)]
pub(super) struct Areas {
    pub payload_start: u64,
    /// End of the column payload area and start of the key area.
    pub payload_end: u64,
    /// The key area every block descriptor references.
    pub keys: KeyArea,
    /// Start of the metadata area, which is the end of the key area.
    pub metadata_start: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct Block {
    /// Coarse `(table_id, tsid)` prefix decoded from the block's exact key.
    ///
    /// It prunes candidates but never names the owner: `(table_id, tsid)` is a hash, so two
    /// distinct series can share it. The owner is the key [`Self::key`] references.
    pub id: MetricSeriesId,
    /// Fixed-size reference to the block's exact key in the group's key area.
    ///
    /// Equal references mean the same exact series; a different series that collides on the
    /// identifier always carries a different reference.
    pub(super) key: KeyRef,
    pub min: i64,
    pub max: i64,
    pub ordinal: u64,
    pub rows: u32,
    pub(super) columns: Vec<Column>,
}
/// The ordering boundary retained between pages and groups, without column descriptors.
///
/// A [`KeyRef`] is an offset inside one group's key area, so two references are comparable only
/// when they belong to the same group; `group` carries that scope in the boundary itself so no
/// caller can compare references across a group boundary by accident. Two groups hold unrelated
/// key areas, which is why a series that spans groups is recognised by [`BlockOrder::continues`]
/// on the exact key bytes instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BlockOrder {
    group: u64,
    id: MetricSeriesId,
    key: KeyRef,
    min: i64,
    max: i64,
    ordinal: u64,
}

impl BlockOrder {
    /// The group this block belongs to.
    pub(crate) fn group(&self) -> u64 {
        self.group
    }

    /// The coarse `(table_id, tsid)` prefix, which is ordered across groups as well.
    pub(crate) fn id(&self) -> MetricSeriesId {
        self.id
    }

    /// The block's key reference, a location inside [`Self::group`]'s key area.
    pub(super) fn key(&self) -> KeyRef {
        self.key
    }

    /// Checks the next block of the *same* group against this boundary.
    ///
    /// Ownership and ordering of a group are decided on the exact `(table_id, tsid)` and on the
    /// key reference only: two blocks of one group that share one reference share one key copy,
    /// so they are one exact series, while a different series always has its own copy, placed
    /// after the previous one and restarting the ordinal. Only descriptor fields are read, so a
    /// block this request prunes is never fetched and its key content is not validated.
    pub(crate) fn precedes(&self, next: &Self, adjacent: bool) -> Result<()> {
        require(
            self.group == next.group,
            "sample key references compared across groups",
        )?;
        require(self.id <= next.id, "unordered sample series keys")?;
        if next.key == self.key {
            self.continues(next, adjacent)?;
        } else {
            // A different series must place its one key copy after the previous series' copy.
            // Overlap, or a second copy of a key that is still current, is a corrupt reference
            // rather than a silent second read of the same bytes.
            require(
                self.key.end()? <= next.key.offset,
                "overlapping sample key references",
            )?;
            if adjacent {
                require(next.ordinal == 0, "first sample block has nonzero ordinal")?;
            }
        }
        Ok(())
    }

    /// Requires `next` to continue one exact series in time and ordinal.
    ///
    /// Equal exact key bytes are what make two blocks the same series across a group boundary,
    /// where their references belong to different key areas. A repeated key that restarts its
    /// ordinal or goes back in time is a corrupt group, not a second series.
    pub(crate) fn continues(&self, next: &Self, adjacent: bool) -> Result<()> {
        require(
            self.max <= next.min && self.ordinal < next.ordinal,
            "unordered sample blocks",
        )?;
        if adjacent {
            require(
                self.ordinal.checked_add(1) == Some(next.ordinal),
                "nonconsecutive sample ordinal",
            )?;
        }
        Ok(())
    }
}

impl Block {
    /// The ordering boundary this block contributes, scoped to its group.
    pub(crate) fn order(&self, group: u64) -> BlockOrder {
        BlockOrder {
            group,
            id: self.id,
            key: self.key,
            min: self.min,
            max: self.max,
            ordinal: self.ordinal,
        }
    }

    /// Checks this block against the previous block of the same page.
    ///
    /// A page never spans groups, so both references name one key area and are comparable; a block
    /// in another group is compared through [`BlockOrder::continues`] and its exact key instead.
    fn follows_in_page(&self, previous: &Self, adjacent: bool) -> Result<()> {
        // One scope for both sides: a page belongs to exactly one group, and no reference built
        // here outlives the page.
        const PAGE_SCOPE: u64 = 0;
        previous
            .order(PAGE_SCOPE)
            .precedes(&self.order(PAGE_SCOPE), adjacent)
    }

    /// The coarse bounds used for pruning. Exact ownership lives in `key`.
    pub fn bounds(&self) -> Bounds {
        Bounds {
            first: self.id,
            last: self.id,
            min: self.min,
            max: self.max,
        }
    }
    pub fn encode(&self, out: &mut Vec<u8>) {
        put_u32(out, self.id.table_id);
        put_u64(out, self.id.tsid);
        self.key.encode(out);
        put_u64(out, self.min as u64);
        put_u64(out, self.max as u64);
        put_u64(out, self.ordinal);
        put_u32(out, self.rows);
        put_u32(out, self.columns.len() as u32);
        for column in &self.columns {
            put_u32(out, column.role);
            put_u32(out, column.id);
            column.payload.encode(out);
            put_u32(out, column.nulls);
        }
    }
    fn decode(
        c: &mut Cursor<'_>,
        manifest: &Manifest,
        areas: Areas,
        previous_end: &mut u64,
    ) -> Result<Self> {
        let id = MetricSeriesId {
            table_id: c.u32()?,
            tsid: c.u64()?,
        };
        // Only the key's location is decoded here. The bytes stay in the key area, so a
        // descriptor never grows with the key and a request that prunes this block never
        // reads it; the reader validates the reference and its `(table_id, tsid)` prefix
        // when it fetches the key for a block it actually selects.
        let key = KeyRef::decode(c)?;
        key.validate(areas.keys)?;
        let min = c.u64()? as i64;
        let max = c.u64()? as i64;
        let ordinal = c.u64()?;
        let rows = c.u32()?;
        let count = c.u32()? as usize;
        require(
            min <= max && valid_rows(rows as usize, manifest.fields.len()),
            "invalid sample block bounds/count",
        )?;
        require(
            count >= 3 && count <= manifest.fields.len() + 3 && count <= c.remaining() / 36,
            "invalid sample column count",
        )?;
        let mut columns = Vec::with_capacity(count);
        let mut next_field = 0;
        for index in 0..count {
            let role = c.u32()?;
            let column_id = c.u32()?;
            let payload = PayloadReference::decode(c)?;
            let nulls = c.u32()?;
            if index < 3 {
                require(
                    role == index as u32 + 1
                        && column_id
                            == if index == 0 {
                                manifest.timestamp.column_id
                            } else {
                                0
                            }
                        && nulls == 0,
                    "invalid mandatory sample column",
                )?;
            } else {
                require(
                    role == 4 && nulls < rows,
                    "invalid sample field role/null count",
                )?;
                let position = manifest.fields[next_field..]
                    .iter()
                    .position(|f| f.column_id == column_id)
                    .ok_or_else(|| invalid("unknown or unordered sample field"))?
                    + next_field;
                next_field = position + 1;
                // A known value encoding must be the one its field's type is stored with, so a
                // chunk is never decoded as another kind of value.
                if payload.encoding <= histogram::ENCODING {
                    require(
                        payload.encoding == manifest.fields[position].encoding()?,
                        "sample field codec does not match its field type",
                    )?;
                }
            }
            if payload.encoding <= histogram::ENCODING {
                let valid = match role {
                    1 => matches!(payload.encoding, 1 | 2),
                    2 => matches!(payload.encoding, 3 | 4),
                    3 => matches!(payload.encoding, 6 | 7),
                    4 => matches!(payload.encoding, 5 | histogram::ENCODING),
                    _ => false,
                };
                require(valid, "sample codec role mismatch")?;
            }
            payload.validate(*previous_end, areas.payload_end, false)?;
            *previous_end = payload.end()?;
            columns.push(Column {
                role,
                id: column_id,
                payload,
                nulls,
            });
        }
        Ok(Self {
            id,
            key,
            min,
            max,
            ordinal,
            rows,
            columns,
        })
    }
}
#[derive(Debug)]
pub(crate) enum Page {
    Leaf(Vec<Block>),
    Internal(Vec<PageReference>),
}
impl Page {
    pub(crate) fn retained_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + match self {
                Self::Internal(children) => {
                    children.capacity() * std::mem::size_of::<PageReference>()
                }
                Self::Leaf(blocks) => {
                    blocks.capacity() * std::mem::size_of::<Block>()
                        // Each block owns its column descriptors on the heap. Its exact
                        // series key is not retained: it stays in the group's key area.
                        + blocks
                            .iter()
                            .map(|block| block.columns.capacity() * std::mem::size_of::<Column>())
                            .sum::<usize>()
                }
            }
    }

    pub fn bounds(&self) -> Result<Bounds> {
        let bounds: Vec<_> = match self {
            Self::Leaf(v) => v.iter().map(Block::bounds).collect(),
            Self::Internal(v) => v.iter().map(|c| c.bounds).collect(),
        };
        let mut result = *bounds.first().ok_or_else(|| invalid("empty sample page"))?;
        for bound in &bounds[1..] {
            result.extend(*bound);
        }
        Ok(result)
    }
    #[cfg(test)]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_into(&mut out);
        out
    }

    pub(super) fn encode_into(&self, out: &mut Vec<u8>) {
        out.clear();
        match self {
            Self::Leaf(v) => {
                put_u32(out, 0);
                put_u64(out, v.len() as u64);
                for block in v {
                    block.encode(out);
                }
            }
            Self::Internal(v) => {
                put_u32(out, 1);
                put_u64(out, v.len() as u64);
                for child in v {
                    child.encode(out);
                }
            }
        }
    }
    /// Decodes one metadata page.
    ///
    /// `areas` bounds what the page may reference: column payloads end where the key area
    /// starts, keys live in their own area, and the page area starts at `areas.metadata_start`
    /// so every child page must lie after it and before its parent.
    pub(super) fn decode(
        bytes: &[u8],
        reference: &PageReference,
        depth: u32,
        areas: Areas,
        manifest: &Manifest,
    ) -> Result<Self> {
        require(bytes.len() <= PAGE_LIMIT, "sample page exceeds limit")?;
        let mut c = Cursor::new(bytes);
        let kind = c.u32()?;
        let count = c.length()?;
        require(count > 0, "empty sample page")?;
        let page = match (kind, depth) {
            (0, 1) => {
                require(
                    count <= c.remaining() / MIN_BLOCK_BYTES,
                    "sample block count exceeds page",
                )?;
                let mut blocks: Vec<Block> = Vec::with_capacity(count);
                let mut end = areas.payload_start;
                for _ in 0..count {
                    let block = Block::decode(&mut c, manifest, areas, &mut end)?;
                    if let Some(previous) = blocks.last() {
                        block.follows_in_page(previous, true)?;
                    }
                    blocks.push(block);
                }
                Self::Leaf(blocks)
            }
            (1, 2) => {
                require(
                    count <= ROOT_CAPACITY && count <= c.remaining() / 64,
                    "sample root exceeds capacity",
                )?;
                let mut children: Vec<PageReference> = Vec::with_capacity(count);
                let mut end = areas.metadata_start;
                for _ in 0..count {
                    let child = PageReference::decode(&mut c)?;
                    child
                        .payload
                        .validate(end, reference.payload.offset, true)?;
                    end = child.payload.end()?;
                    if let Some(previous) = children.last() {
                        require(
                            previous.bounds.last <= child.bounds.first,
                            "unordered sample child ranges",
                        )?;
                    }
                    children.push(child);
                }
                Self::Internal(children)
            }
            _ => return Err(unsupported("samples metadata kind/depth")),
        };
        c.end()?;
        require(
            page.bounds()? == reference.bounds,
            "samples page bounds disagree with parent",
        )?;
        Ok(page)
    }
}
pub(super) fn header() -> Vec<u8> {
    header_with_version(VERSION)
}

pub(super) fn header_with_version(version: u32) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    put_u32(&mut out, version);
    put_u32(&mut out, 0);
    out
}
pub(super) fn validate_header(bytes: &[u8]) -> Result<()> {
    let mut c = Cursor::new(bytes);
    require(c.take(8)? == MAGIC, "sample header magic")?;
    if c.u32()? != VERSION {
        return Err(unsupported("samples file version"));
    }
    require(c.u32()? == 0, "nonzero sample header reserved field")?;
    c.end()
}
/// One part-directory entry. The first group starts after the header; subsequent
/// groups start at the end of the preceding root page.
pub(super) const GROUP_BYTES: usize = 64 + 4 + 5 * 8;
#[derive(Debug, Clone)]
pub(crate) struct Group {
    pub start: u64,
    pub rows: u64,
    pub blocks: u64,
    pub root: PageReference,
    pub depth: u32,
    pub payload_end: u64,
    pub key_end: u64,
    pub logical_key_end: u64,
}
impl Group {
    pub fn keys(&self) -> KeyArea {
        KeyArea {
            start: self.payload_end,
            end: self.logical_key_end,
        }
    }

    /// The group's three regions, as page decoding needs them.
    pub(super) fn areas(&self) -> Areas {
        Areas {
            payload_start: self.start,
            payload_end: self.payload_end,
            keys: self.keys(),
            metadata_start: self.key_end,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        self.root.encode(out);
        put_u32(out, self.depth);
        for value in [
            self.payload_end,
            self.key_end,
            self.logical_key_end,
            self.rows,
            self.blocks,
        ] {
            put_u64(out, value);
        }
    }
}
/// Encodes the directory followed by its fixed-size footer.
pub(super) fn encode_directory(groups: &[Group]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(groups.len() * GROUP_BYTES + FOOTER_SIZE as usize);
    for group in groups {
        group.encode(&mut bytes);
    }
    let length = bytes.len() as u64;
    bytes.extend(FOOTER_MAGIC);
    put_u64(&mut bytes, length);
    bytes
}

pub(super) struct DirectoryFooter {
    pub length: u64,
}
impl DirectoryFooter {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut c = Cursor::new(bytes);
        require(c.take(8)? == FOOTER_MAGIC, "invalid sample directory magic")?;
        let length = c.u64()?;
        require(
            length > 0
                && length <= (MAX_GROUPS * GROUP_BYTES) as u64
                && length.is_multiple_of(GROUP_BYTES as u64),
            "invalid sample directory length",
        )?;
        c.end()?;
        Ok(Self { length })
    }

    pub fn groups(&self, bytes: &[u8], end: u64) -> Result<Vec<Group>> {
        require(
            bytes.len() as u64 == self.length,
            "invalid sample directory length",
        )?;
        let mut start = HEADER_SIZE;
        let mut c = Cursor::new(bytes);
        let mut groups: Vec<Group> = Vec::with_capacity(bytes.len() / GROUP_BYTES);
        while c.remaining() > 0 {
            let root = PageReference::decode(&mut c)?;
            let depth = c.u32()?;
            let payload_end = c.u64()?;
            let key_end = c.u64()?;
            let logical_key_end = c.u64()?;
            let rows = c.u64()?;
            let blocks = c.u64()?;
            let next = root.payload.end()?;
            require(
                (1..=2).contains(&depth)
                    && rows >= blocks
                    && blocks > 0
                    && start < payload_end
                    && payload_end < logical_key_end
                    && payload_end < key_end
                    && next <= end,
                "invalid sample group boundaries",
            )?;
            root.payload.validate(key_end, next, true)?;
            if let Some(previous) = groups.last() {
                require(
                    previous.root.bounds.last <= root.bounds.first,
                    "unordered sample groups",
                )?;
            }
            groups.push(Group {
                start,
                rows,
                blocks,
                root,
                depth,
                payload_end,
                key_end,
                logical_key_end,
            });
            start = next;
        }
        require(start == end, "sample directory does not follow last group")?;
        Ok(groups)
    }
}

pub(super) const TAIL_TRAILER_SIZE: usize = 24;
const TAIL_MAGIC: &[u8; 8] = b"NXSAMP06";

pub(super) fn encode_part_tail(groups: &[Group], descriptor: &[u8]) -> Vec<u8> {
    let mut bytes =
        Vec::with_capacity(groups.len() * GROUP_BYTES + descriptor.len() + TAIL_TRAILER_SIZE);
    for group in groups {
        group.root.bounds.encode(&mut bytes);
        let payload = &group.root.payload;
        put_u64(&mut bytes, payload.offset);
        put_u32(&mut bytes, payload.stored);
        put_u32(&mut bytes, payload.decoded);
        // The V6 directory retains the prototype's checksum slot.
        put_u64(&mut bytes, 0);
        bytes.extend(payload.encoding.to_le_bytes());
        bytes.extend(payload.compression.to_le_bytes());
        put_u32(&mut bytes, 0);
        put_u32(&mut bytes, group.depth);
        for value in [group.payload_end, group.key_end, group.rows, group.blocks] {
            put_u64(&mut bytes, value);
        }
    }
    let index_len = bytes.len();
    bytes.extend_from_slice(descriptor);
    bytes.extend_from_slice(TAIL_MAGIC);
    put_u64(&mut bytes, index_len as u64);
    put_u64(&mut bytes, descriptor.len() as u64);
    bytes
}

pub(super) fn decode_part_tail(bytes: &[u8]) -> Result<(&[u8], &[u8])> {
    let data_len = bytes
        .len()
        .checked_sub(TAIL_TRAILER_SIZE)
        .ok_or_else(|| invalid("truncated sample part tail"))?;
    let (data, trailer) = bytes.split_at(data_len);
    let mut trailer = Cursor::new(trailer);
    require(
        trailer.take(8)? == TAIL_MAGIC,
        "invalid sample part tail magic",
    )?;
    let index_len = trailer.u64()?;
    let descriptor_len = trailer.u64()?;
    require(
        index_len > 0
            && index_len <= (MAX_GROUPS * GROUP_BYTES) as u64
            && index_len.is_multiple_of(GROUP_BYTES as u64)
            && descriptor_len > 0
            && descriptor_len <= super::MANIFEST_LIMIT as u64
            && index_len.checked_add(descriptor_len) == Some(data_len as u64),
        "invalid sample part tail lengths",
    )?;
    Ok(data.split_at(index_len as usize))
}

fn decode_ipc_groups(bytes: &[u8], end: u64) -> Result<Vec<Group>> {
    let mut start = HEADER_SIZE;
    let mut groups: Vec<Group> = Vec::with_capacity(bytes.len() / GROUP_BYTES);
    // The footer already fixes the entry width. Decode the fixed offsets
    // after checking that width once, then validate the decoded references.
    let (entries, remainder) = bytes.as_chunks::<GROUP_BYTES>();
    require(remainder.is_empty(), "truncated sample directory entry")?;
    for entry in entries {
        let group = decode_ipc_group(entry, start, end)?;
        let next = group.root.payload.end()?;
        if let Some(previous) = groups.last() {
            require(
                previous.root.bounds.last <= group.root.bounds.first,
                "unordered sample groups",
            )?;
        }
        groups.push(group);
        start = next;
    }
    require(start == end, "sample directory does not follow last group")?;
    Ok(groups)
}

fn decode_ipc_group(entry: &[u8; GROUP_BYTES], start: u64, end: u64) -> Result<Group> {
    let u16_at = |offset| u16::from_le_bytes(entry[offset..][..2].try_into().unwrap());
    let u32_at = |offset| u32::from_le_bytes(entry[offset..][..4].try_into().unwrap());
    let u64_at = |offset| u64::from_le_bytes(entry[offset..][..8].try_into().unwrap());
    let root = PageReference {
        bounds: Bounds {
            first: MetricSeriesId {
                table_id: u32_at(0),
                tsid: u64_at(4),
            },
            last: MetricSeriesId {
                table_id: u32_at(12),
                tsid: u64_at(16),
            },
            min: u64_at(24) as i64,
            max: u64_at(32) as i64,
        },
        payload: PayloadReference {
            offset: u64_at(40),
            stored: u32_at(48),
            decoded: u32_at(52),
            encoding: u16_at(64),
            compression: u16_at(66),
        },
    };
    root.bounds.validate()?;
    require(u32_at(68) == 0, "nonzero sample payload reserved field")?;
    if root.payload.encoding != 1 || root.payload.compression > 1 {
        return Err(unsupported("samples metadata codec"));
    }
    let depth = u32_at(72);
    let payload_end = u64_at(76);
    let key_end = u64_at(84);
    let rows = u64_at(92);
    let blocks = u64_at(100);
    let next = root.payload.end()?;
    require(
        (1..=2).contains(&depth)
            && rows >= blocks
            && blocks > 0
            && start < payload_end
            && payload_end < key_end
            && next <= end,
        "invalid sample group boundaries",
    )?;
    root.payload.validate(key_end, next, true)?;
    Ok(Group {
        start,
        rows,
        blocks,
        root,
        depth,
        payload_end,
        key_end,
        logical_key_end: key_end,
    })
}

pub(super) struct PartTailIndex {
    bytes: bytes::Bytes,
    end: u64,
}

impl PartTailIndex {
    pub(super) fn new(bytes: bytes::Bytes, end: u64, part: &super::Part) -> Result<Self> {
        let (entries, remainder) = bytes.as_chunks::<GROUP_BYTES>();
        require(
            !entries.is_empty() && remainder.is_empty(),
            "invalid sample tail index length",
        )?;
        require(
            Self::id(&entries[0], 0) == part.first
                && Self::id(entries.last().unwrap(), 12) == part.last
                && Self::group_end(entries.last().unwrap())? == end,
            "sample tail index bounds mismatch",
        )?;
        Ok(Self { bytes, end })
    }

    pub(super) fn retained_size(&self) -> usize {
        std::mem::size_of::<Self>() + self.bytes.len()
    }

    fn id(entry: &[u8; GROUP_BYTES], offset: usize) -> MetricSeriesId {
        MetricSeriesId {
            table_id: u32::from_le_bytes(entry[offset..offset + 4].try_into().unwrap()),
            tsid: u64::from_le_bytes(entry[offset + 4..offset + 12].try_into().unwrap()),
        }
    }

    fn group_end(entry: &[u8; GROUP_BYTES]) -> Result<u64> {
        let offset = u64::from_le_bytes(entry[40..48].try_into().unwrap());
        let size = u32::from_le_bytes(entry[48..52].try_into().unwrap());
        offset
            .checked_add(u64::from(size))
            .ok_or_else(|| invalid("sample group offset overflow"))
    }

    pub(super) fn point(&self, id: MetricSeriesId) -> Result<Vec<Group>> {
        let (entries, _) = self.bytes.as_chunks::<GROUP_BYTES>();
        let start = entries.partition_point(|entry| Self::id(entry, 12) < id);
        let end = entries.partition_point(|entry| Self::id(entry, 0) <= id);
        require(start <= end, "unordered sample groups")?;
        (start..end)
            .map(|index| {
                let offset = if index == 0 {
                    HEADER_SIZE
                } else {
                    Self::group_end(&entries[index - 1])?
                };
                decode_ipc_group(&entries[index], offset, self.end)
            })
            .collect()
    }

    pub(super) fn all(&self, part: &super::Part) -> Result<Vec<Group>> {
        let groups = decode_ipc_groups(&self.bytes, self.end)?;
        let expected = super::Part::from_groups(part.part_id, part.file_size, &groups)?;
        require(*part == expected, "sample tail part inventory mismatch")?;
        Ok(groups)
    }
}
