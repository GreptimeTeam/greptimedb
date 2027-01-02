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

//! Explicit little-endian framing and the two-level metadata index.

use std::collections::HashSet;
use std::sync::Arc;

use store_api::storage::FileId;

use crate::error::Result;
use crate::series_index::columnar::codec::{
    self, Compression, Cursor, put_string, put_u32, put_u64,
};
use crate::series_index::columnar::{
    Tag, VERSION, VERSION_WITHOUT_TIME_BOUNDS, invalid, require, unsupported,
};
use crate::series_index::{
    MAX_TS_COLUMN, MIN_TS_COLUMN, MetricSeriesId, ROW_COUNT_COLUMN, TSID_COLUMN,
};

pub(crate) const MAGIC: &[u8; 8] = b"GTSERIES";
pub(crate) const HEADER_SIZE: u64 = 16;
pub(crate) const TRAILER_MAGIC: &[u8; 8] = b"NXSERIES";
pub(crate) const TRAILER_SIZE: u64 = 128;
const PAYLOAD_BYTES: usize = 24;
const PAGE_REFERENCE_BYTES: usize = 24 + PAYLOAD_BYTES;
const COLUMN_MIN_BYTES: usize = PAYLOAD_BYTES + 8;
const fn block_min_bytes(positional: usize) -> usize {
    28 + positional * COLUMN_MIN_BYTES
}
pub(crate) const PAGE_TARGET: usize = 65536;
pub(crate) const PAGE_LIMIT: usize = 8 * 1024 * 1024;
pub(crate) const PAGE_STORED_LIMIT: usize = PAGE_LIMIT + PAGE_TARGET;
pub(crate) const ROOT_CAPACITY: usize = (PAGE_TARGET - 12) / PAGE_REFERENCE_BYTES;

/// Encoded bytes of one optional `(min, max)` string pair, whose two `u64`
/// byte-length prefixes precede the values.
pub(crate) fn bounds_bytes(min: &str, max: &str) -> usize {
    2 * std::mem::size_of::<u64>() + min.len() + max.len()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PayloadReference {
    pub(crate) offset: u64,
    pub(crate) stored: u32,
    pub(crate) decoded: u32,
    pub(crate) encoding: u16,
    pub(crate) compression: u16,
}
impl PayloadReference {
    pub(crate) fn end(&self) -> Result<u64> {
        self.offset
            .checked_add(u64::from(self.stored))
            .ok_or_else(|| invalid("series offset overflow"))
    }
    pub(crate) fn validate(&self, start: u64, end: u64, page: bool) -> Result<()> {
        let (decoded_limit, stored_limit) = if page {
            (PAGE_LIMIT, PAGE_STORED_LIMIT)
        } else {
            (codec::COLUMN_LIMIT, codec::COLUMN_STORED_LIMIT)
        };
        require(
            self.stored > 0
                && self.decoded > 0
                && self.stored as usize <= stored_limit
                && self.decoded as usize <= decoded_limit,
            "series payload exceeds size limits",
        )?;
        require(
            self.offset >= start && self.end()? <= end,
            "series payload outside its area",
        )
    }
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.offset);
        put_u32(out, self.stored);
        put_u32(out, self.decoded);
        out.extend(self.encoding.to_le_bytes());
        out.extend(self.compression.to_le_bytes());
        put_u32(out, 0);
    }
    pub(crate) fn decode(c: &mut Cursor<'_>) -> Result<Self> {
        let reference = Self {
            offset: c.u64()?,
            stored: c.u32()?,
            decoded: c.u32()?,
            encoding: c.u16()?,
            compression: c.u16()?,
        };
        require(c.u32()? == 0, "nonzero series reference reserved field")?;
        Ok(reference)
    }
    pub(crate) fn unpack(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        require(
            bytes.len() == self.stored as usize,
            "series payload length mismatch",
        )?;
        codec::decompress(bytes, self.compression, self.decoded as usize)
    }
}

/// Tiny column payloads cost more CPU and frame bytes in Zstd than storing raw.
/// `PayloadReference` carries per-column compression, so readers decode mixed
/// raw/Zstd blocks seamlessly without a format change.
pub(crate) const MIN_ZSTD_COLUMN_BYTES: usize = 192;

#[inline]
fn effective_compression(bytes_len: usize, compression: Compression, page: bool) -> Compression {
    if !page && matches!(compression, Compression::Zstd) && bytes_len < MIN_ZSTD_COLUMN_BYTES {
        Compression::None
    } else {
        compression
    }
}

pub(crate) fn pack(
    bytes: &[u8],
    offset: u64,
    encoding: u16,
    compression: Compression,
    level: i32,
    page: bool,
) -> Result<(PayloadReference, Vec<u8>)> {
    let mut stored = Vec::new();
    let reference = pack_into(
        bytes,
        offset,
        encoding,
        compression,
        level,
        page,
        &mut stored,
    )?;
    Ok((reference, stored))
}

/// Appends one raw or compressed payload to the block's storage.
pub(crate) fn pack_into(
    bytes: &[u8],
    offset: u64,
    encoding: u16,
    compression: Compression,
    level: i32,
    page: bool,
    out: &mut Vec<u8>,
) -> Result<PayloadReference> {
    let limit = if page {
        PAGE_LIMIT
    } else {
        codec::COLUMN_LIMIT
    };
    require(
        !bytes.is_empty() && bytes.len() <= limit,
        "series decoded payload exceeds size limit",
    )?;
    let effective = effective_compression(bytes.len(), compression, page);
    let start = out.len();
    codec::compress_into(bytes, effective, level, out)?;
    let stored_len = out.len() - start;
    let reference = PayloadReference {
        offset,
        stored: u32::try_from(stored_len).map_err(|_| invalid("series stored length overflow"))?,
        decoded: bytes.len() as u32,
        encoding,
        compression: effective as u16,
    };
    reference.validate(offset, reference.end()?, page)?;
    Ok(reference)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PageReference {
    pub(crate) first: MetricSeriesId,
    pub(crate) last: MetricSeriesId,
    pub(crate) payload: PayloadReference,
}
impl PageReference {
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        put_u32(out, self.first.table_id);
        put_u64(out, self.first.tsid);
        put_u32(out, self.last.table_id);
        put_u64(out, self.last.tsid);
        self.payload.encode(out);
    }
    pub(crate) fn decode(c: &mut Cursor<'_>) -> Result<Self> {
        let first = MetricSeriesId {
            table_id: c.u32()?,
            tsid: c.u64()?,
        };
        let last = MetricSeriesId {
            table_id: c.u32()?,
            tsid: c.u64()?,
        };
        require(first <= last, "reversed series page bounds")?;
        Ok(Self {
            first,
            last,
            payload: PayloadReference::decode(c)?,
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Column {
    pub(crate) name: Arc<str>,
    pub(crate) ordinal: Option<u32>,
    pub(crate) payload: PayloadReference,
    pub(crate) null_count: u32,
    pub(crate) bounds: Option<(String, String)>,
}
#[derive(Debug, Clone)]
pub(crate) struct Block {
    pub(crate) table_id: u32,
    pub(crate) first: u64,
    pub(crate) last: u64,
    pub(crate) rows: u32,
    pub(crate) columns: Vec<Column>,
}
impl Block {
    /// Index of the column `name` among the block's columns.
    pub(crate) fn column_index(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|column| column.name.as_ref() == name)
    }

    /// Index of the tag column with `ordinal`, located in one search even when the catalog
    /// ordinals are sparse.
    pub(crate) fn tag_column_index(&self, ordinal: usize) -> Option<usize> {
        // Fixed columns have no ordinal; tag ordinals are validated as strictly increasing.
        let ordinal = u32::try_from(ordinal).ok()?;
        self.columns
            .binary_search_by_key(&Some(ordinal), |column| column.ordinal)
            .ok()
    }

    pub(crate) fn first_id(&self) -> MetricSeriesId {
        MetricSeriesId {
            table_id: self.table_id,
            tsid: self.first,
        }
    }
    pub(crate) fn last_id(&self) -> MetricSeriesId {
        MetricSeriesId {
            table_id: self.table_id,
            tsid: self.last,
        }
    }
    /// Fixed bytes in a block descriptor, excluding the optional string pairs.
    pub(crate) fn encoded_size_without_bounds(&self) -> usize {
        block_min_bytes(4) + (self.columns.len() - 4) * (COLUMN_MIN_BYTES + 5)
    }

    /// Exact descriptor bytes [`Block::encode`] writes for a V2 (time-bounded)
    /// block, adding each column's optional string bounds to the fixed size.
    pub(crate) fn encoded_len(&self) -> usize {
        let mut bytes = self.encoded_size_without_bounds();
        for column in self.columns.iter().skip(4) {
            if let Some((min, max)) = &column.bounds {
                bytes += bounds_bytes(min, max);
            }
        }
        bytes
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        put_u32(out, self.table_id);
        put_u64(out, self.first);
        put_u64(out, self.last);
        put_u32(out, self.rows);
        put_u32(out, self.columns.len() as u32);
        for column in &self.columns {
            if let Some(ordinal) = column.ordinal {
                out.push(0);
                put_u32(out, ordinal);
            }
            column.payload.encode(out);
            put_u32(out, column.null_count);
            if let Some((min, max)) = &column.bounds {
                put_u32(out, 1);
                put_string(out, min);
                put_string(out, max);
            } else {
                put_u32(out, 0);
            }
        }
    }
    fn decode(
        c: &mut Cursor<'_>,
        tags: &[Tag],
        time_bounds: bool,
        payload_end: u64,
        previous_end: &mut u64,
    ) -> Result<Self> {
        let table_id = c.u32()?;
        let first = c.u64()?;
        let last = c.u64()?;
        let rows = c.u32()?;
        let count = c.u32()? as usize;
        // `first`/`last` are the coarse `(table_id, tsid)` prefix, so several rows may
        // share one identifier when their exact keys differ. Only their order is fixed,
        // so the count is bounded by the block limit and not by the identifier span.
        require(
            rows > 0 && rows as usize <= codec::COLUMN_LIMIT / 8 && first <= last,
            "invalid series block bounds/count",
        )?;
        let positional = if time_bounds { 4 } else { 2 };
        require(
            count >= positional
                && count - positional <= tags.len()
                && count <= c.remaining() / COLUMN_MIN_BYTES,
            "invalid series column count",
        )?;
        let mut columns = Vec::with_capacity(count);
        let mut next_ordinal = 0;
        for index in 0..count {
            let (name, ordinal) = match index {
                0 => (TSID_COLUMN.into(), None),
                1 => (ROW_COUNT_COLUMN.into(), None),
                2 if time_bounds => (MIN_TS_COLUMN.into(), None),
                3 if time_bounds => (MAX_TS_COLUMN.into(), None),
                _ => {
                    if c.u8()? != 0 {
                        return Err(unsupported("series column reference tag"));
                    }
                    let ordinal = c.u32()?;
                    require(ordinal >= next_ordinal, "unordered series column ordinal")?;
                    next_ordinal = ordinal
                        .checked_add(1)
                        .ok_or_else(|| invalid("series column ordinal overflow"))?;
                    let tag = tags
                        .get(ordinal as usize)
                        .ok_or_else(|| invalid("unknown series column ordinal"))?;
                    (tag.name.clone(), Some(ordinal))
                }
            };
            let payload = PayloadReference::decode(c)?;
            payload.validate(*previous_end, payload_end, false)?;
            *previous_end = payload.end()?;
            let null_count = c.u32()?;
            require(null_count <= rows, "invalid series null count")?;
            let bounds = match c.u32()? {
                0 => None,
                1 => {
                    let min = c.string()?;
                    let max = c.string()?;
                    require(min <= max, "reversed string bounds")?;
                    Some((min.to_owned(), max.to_owned()))
                }
                _ => return Err(unsupported("series statistics kind")),
            };
            if ordinal.is_none() {
                require(
                    null_count == 0 && bounds.is_none(),
                    "invalid integer column statistics",
                )?;
            } else {
                require(
                    bounds.is_none() || null_count < rows,
                    "invalid string statistics",
                )?;
            }
            columns.push(Column {
                name,
                ordinal,
                payload,
                null_count,
                bounds,
            });
        }
        require(
            columns.iter().take(positional).all(|column| {
                column.payload.encoding != codec::INTEGER || rows <= column.payload.decoded
            }),
            "series row count exceeds integer payload lengths",
        )?;
        Ok(Self {
            table_id,
            first,
            last,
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
    pub(crate) fn blocks(&self) -> Result<&[Block]> {
        match self {
            Self::Leaf(blocks) => Ok(blocks),
            Self::Internal(_) => Err(unsupported("expected a series metadata leaf")),
        }
    }

    pub(crate) fn retained_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + match self {
                Self::Internal(children) => {
                    children.capacity() * std::mem::size_of::<PageReference>()
                }
                Self::Leaf(blocks) => {
                    let mut retained = blocks.capacity() * std::mem::size_of::<Block>();
                    // A leaf can outlive its catalog in the cache. Count each shared
                    // label allocation only once for this leaf.
                    let mut labels = HashSet::new();
                    for block in blocks {
                        retained += block.columns.capacity() * std::mem::size_of::<Column>();
                        for column in &block.columns {
                            if column.ordinal.is_none_or(|ordinal| labels.insert(ordinal)) {
                                retained += column.name.len() + 2 * std::mem::size_of::<usize>();
                            }
                            if let Some((min, max)) = &column.bounds {
                                retained += min.capacity() + max.capacity();
                            }
                        }
                    }
                    retained
                }
            }
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Leaf(blocks) => {
                put_u32(&mut out, 0);
                put_u64(&mut out, blocks.len() as u64);
                for block in blocks {
                    block.encode(&mut out);
                }
            }
            Self::Internal(children) => {
                put_u32(&mut out, 1);
                put_u64(&mut out, children.len() as u64);
                for child in children {
                    child.encode(&mut out);
                }
            }
        }
        out
    }
    pub(crate) fn decode(
        bytes: &[u8],
        reference: &PageReference,
        depth: u32,
        payload_end: u64,
        tags: &[Tag],
        time_bounds: bool,
    ) -> Result<Self> {
        let mut c = Cursor::new(bytes);
        let kind = c.u32()?;
        let count = c.length()?;
        require(count > 0, "empty series metadata page")?;
        let (page, first, last) = match (kind, depth) {
            (0, 1) => {
                require(
                    count <= c.remaining() / block_min_bytes(if time_bounds { 4 } else { 2 }),
                    "series block count exceeds page",
                )?;
                let mut blocks: Vec<Block> = Vec::new();
                let mut end = HEADER_SIZE;
                for _ in 0..count {
                    let block = Block::decode(&mut c, tags, time_bounds, payload_end, &mut end)?;
                    if let Some(previous) = blocks.last() {
                        // Bounds are the coarse `(table_id, tsid)` prefix and stay
                        // conservative: two blocks may share one prefix when their exact
                        // keys differ, so equality is allowed and only ever over-selects.
                        require(
                            previous.last_id() <= block.first_id(),
                            "unordered series blocks",
                        )?;
                    }
                    blocks.push(block);
                }
                let first = blocks[0].first_id();
                let last = blocks[count - 1].last_id();
                (Self::Leaf(blocks), first, last)
            }
            (1, 2) => {
                require(
                    bytes.len() <= PAGE_TARGET
                        && count <= ROOT_CAPACITY
                        && count <= c.remaining() / PAGE_REFERENCE_BYTES,
                    "series root exceeds capacity",
                )?;
                let mut children: Vec<PageReference> = Vec::with_capacity(count);
                let mut end = payload_end;
                for _ in 0..count {
                    let child = PageReference::decode(&mut c)?;
                    child
                        .payload
                        .validate(end, reference.payload.offset, true)?;
                    end = child.payload.end()?;
                    if let Some(previous) = children.last() {
                        require(
                            previous.last <= child.first,
                            "unordered series child ranges",
                        )?;
                    }
                    children.push(child);
                }
                let first = children[0].first;
                let last = children[count - 1].last;
                (Self::Internal(children), first, last)
            }
            _ => return Err(unsupported("series metadata kind/depth")),
        };
        c.end()?;
        require(
            first == reference.first && last == reference.last,
            "series page bounds disagree with parent",
        )?;
        Ok(page)
    }
}

pub(crate) fn header() -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    put_u32(&mut out, VERSION);
    put_u32(&mut out, 0);
    out
}
/// Returns the file version.
pub(crate) fn validate_header(bytes: &[u8]) -> Result<u32> {
    let mut c = Cursor::new(bytes);
    require(c.take(8)? == MAGIC, "invalid series header magic")?;
    let version = c.u32()?;
    if !matches!(version, VERSION_WITHOUT_TIME_BOUNDS | VERSION) {
        return Err(unsupported("series file version"));
    }
    require(c.u32()? == 0, "nonzero series header reserved field")?;
    c.end()?;
    Ok(version)
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Trailer {
    pub(crate) root: PageReference,
    pub(crate) generation: FileId,
    pub(crate) part_id: u32,
    pub(crate) depth: u32,
    pub(crate) file_length: u64,
    pub(crate) payload_end: u64,
    pub(crate) mapping_size: u64,
    pub(crate) metadata_size: u64,
    pub(crate) extension_size: u64,
}

impl Trailer {
    pub(crate) fn empty_root() -> PageReference {
        let zero = MetricSeriesId {
            table_id: 0,
            tsid: 0,
        };
        PageReference {
            first: zero,
            last: zero,
            payload: PayloadReference {
                offset: 0,
                stored: 0,
                decoded: 0,
                encoding: 0,
                compression: 0,
            },
        }
    }

    pub(crate) fn catalog_start(&self) -> Result<u64> {
        self.file_length
            .checked_sub(TRAILER_SIZE)
            .and_then(|end| end.checked_sub(self.extension_size))
            .and_then(|end| end.checked_sub(self.metadata_size))
            .and_then(|end| end.checked_sub(self.mapping_size))
            .filter(|start| *start >= HEADER_SIZE)
            .ok_or_else(|| invalid("series catalog sections outside part"))
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(TRAILER_SIZE as usize);
        self.root.encode(&mut out);
        out.extend(self.generation.as_bytes());
        put_u32(&mut out, self.part_id);
        put_u32(&mut out, self.depth);
        put_u32(&mut out, 0);
        put_u32(&mut out, VERSION);
        put_u64(&mut out, self.file_length);
        put_u64(&mut out, self.payload_end);
        put_u64(&mut out, self.mapping_size);
        put_u64(&mut out, self.metadata_size);
        put_u64(&mut out, self.extension_size);
        out.extend(TRAILER_MAGIC);
        out
    }

    pub(crate) fn decode(bytes: &[u8], file_length: u64) -> Result<Self> {
        let mut c = Cursor::new(bytes);
        let root = PageReference::decode(&mut c)?;
        let generation = FileId::from_bytes(
            c.take(16)?
                .try_into()
                .map_err(|_| invalid("invalid series UUID"))?,
        );
        let part_id = c.u32()?;
        let depth = c.u32()?;
        if depth > 2 || c.u32()? != 0 || !matches!(c.u32()?, VERSION_WITHOUT_TIME_BOUNDS | VERSION)
        {
            return Err(unsupported("series trailer flags, version or depth"));
        }
        let trailer = Self {
            root,
            generation,
            part_id,
            depth,
            file_length: c.u64()?,
            payload_end: c.u64()?,
            mapping_size: c.u64()?,
            metadata_size: c.u64()?,
            extension_size: c.u64()?,
        };
        require(c.take(8)? == TRAILER_MAGIC, "series trailer magic mismatch")?;
        c.end()?;
        require(
            trailer.file_length == file_length && trailer.payload_end >= HEADER_SIZE,
            "invalid series file framing",
        )?;
        let catalog_start = trailer.catalog_start()?;
        if depth == 0 {
            require(
                root == Self::empty_root()
                    && trailer.payload_end == HEADER_SIZE
                    && catalog_start == HEADER_SIZE,
                "invalid empty series root",
            )?;
        } else {
            root.payload
                .validate(trailer.payload_end, catalog_start, true)?;
            require(
                root.payload.end()? == catalog_start,
                "series root does not end at catalog",
            )?;
        }
        Ok(trailer)
    }
}
