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

//! In-memory form of the sample metadata pages kept in the metadata cache.

use std::ops::Range;

use crate::error::Result;
use crate::series_index::samples::metadata::{
    Block, Bounds, Column, KeyRef, Page, PageReference, PayloadReference,
};
use crate::series_index::samples::{MetricSeriesId, unsupported};

const STORED_BITS: u32 = 21;
const DECODED_BITS: u32 = 21;
const NULLS_BITS: u32 = 14;
const MAX_KINDS: usize = 1 << 8;

/// A decoded and validated page as the metadata cache retains it.
#[derive(Debug)]
pub(crate) enum CachedPage {
    Packed(PackedLeaf),
    /// An internal page, a leaf that is not retained, or a leaf with a value that
    /// [`PackedLeaf`] cannot represent.
    Plain(Page),
}

impl CachedPage {
    pub(super) fn new(page: Page) -> Self {
        let Page::Leaf(blocks) = &page else {
            return Self::Plain(page);
        };
        match PackedLeaf::pack(blocks) {
            Some(leaf) => {
                #[cfg(debug_assertions)]
                {
                    let mut unpacked = Block::empty();
                    for (index, block) in blocks.iter().enumerate() {
                        leaf.read(index, &mut unpacked);
                        assert_eq!(&unpacked, block);
                    }
                }
                Self::Packed(leaf)
            }
            None => Self::Plain(page),
        }
    }

    /// Returns the children of an internal page, or `None` for a leaf.
    pub(super) fn children(&self) -> Option<&[PageReference]> {
        match self {
            Self::Plain(Page::Internal(children)) => Some(children),
            Self::Plain(Page::Leaf(_)) | Self::Packed(_) => None,
        }
    }

    pub(super) fn leaf(&self) -> Result<Leaf<'_>> {
        match self {
            Self::Packed(leaf) => Ok(Leaf::Packed(leaf)),
            Self::Plain(Page::Leaf(blocks)) => Ok(Leaf::Plain(blocks)),
            Self::Plain(Page::Internal(_)) => {
                Err(unsupported("internal child in sample depth-two tree"))
            }
        }
    }

    pub(super) fn retained_size(&self) -> usize {
        let heap = match self {
            Self::Packed(leaf) => leaf.heap_size(),
            Self::Plain(page) => page.retained_size() - size_of::<Page>(),
        };
        size_of::<Self>() + heap
    }
}

/// Random access to the blocks of a leaf.
#[derive(Clone, Copy)]
pub(super) enum Leaf<'a> {
    Packed(&'a PackedLeaf),
    Plain(&'a [Block]),
}

impl<'a> Leaf<'a> {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Packed(leaf) => leaf.blocks.len(),
            Self::Plain(blocks) => blocks.len(),
        }
    }

    /// Returns a block. A packed one is unpacked into `scratch`, reusing its column allocation.
    pub(super) fn read<'b>(&self, index: usize, scratch: &'b mut Block) -> &'b Block
    where
        'a: 'b,
    {
        match self {
            Self::Packed(leaf) => {
                leaf.read(index, scratch);
                scratch
            }
            Self::Plain(blocks) => &blocks[index],
        }
    }

    /// Returns the bytes that [`Leaf::read`] of `block` retains in the scratch.
    pub(super) fn scratch_size(&self, block: &Block) -> usize {
        match self {
            Self::Packed(_) => block.columns.capacity() * size_of::<Column>(),
            Self::Plain(_) => 0,
        }
    }

    pub(super) fn bounds(&self, index: usize) -> Bounds {
        match self {
            Self::Packed(leaf) => leaf.blocks[index].bounds(),
            Self::Plain(blocks) => blocks[index].bounds(),
        }
    }

    /// Returns the blocks of a table. Decoding validated that blocks are ordered by table.
    pub(super) fn table_span(&self, table_id: u32) -> Range<usize> {
        fn span<T>(blocks: &[T], id: impl Fn(&T) -> u32, table_id: u32) -> Range<usize> {
            let start = blocks.partition_point(|block| id(block) < table_id);
            start..start + blocks[start..].partition_point(|block| id(block) == table_id)
        }
        match self {
            Self::Packed(leaf) => span(&leaf.blocks, |block| block.table_id, table_id),
            Self::Plain(blocks) => span(blocks, |block| block.id.table_id, table_id),
        }
    }
}

/// A leaf whose blocks are stored relative to the page.
///
/// Packing is lossless: a leaf with any value outside the narrower types is not packed.
#[derive(Debug)]
pub(crate) struct PackedLeaf {
    payload_base: u64,
    key_base: u64,
    blocks: Box<[PackedBlock]>,
    /// `stored | decoded | nulls | kind` of every column, in block order.
    columns: Box<[u64]>,
    /// The distinct column kinds that the low bits of `columns` index.
    kinds: Box<[ColumnKind]>,
}

/// Marks a block whose timestamps are its first payload.
const OWN_TIME: u32 = u32::MAX;

fn own_columns(block: &Block) -> &[Column] {
    &block.columns[usize::from(block.shares_time())..]
}

#[derive(Debug)]
struct PackedBlock {
    tsid: u64,
    min: i64,
    max: i64,
    table_id: u32,
    key_offset: u32,
    key_length: u32,
    /// Offset of the first column outside the shared timestamps. The others follow without gaps.
    payload: u32,
    /// Offset of shared timestamps, or [`OWN_TIME`].
    shared_time: u32,
    ordinal: u32,
    first_column: u32,
    rows: u16,
    columns: u16,
}

impl PackedBlock {
    fn id(&self) -> MetricSeriesId {
        MetricSeriesId {
            table_id: self.table_id,
            tsid: self.tsid,
        }
    }

    fn bounds(&self) -> Bounds {
        Bounds {
            first: self.id(),
            last: self.id(),
            min: self.min,
            max: self.max,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ColumnKind {
    role: u32,
    id: u32,
    encoding: u16,
    compression: u16,
}

impl PackedLeaf {
    fn pack(blocks: &[Block]) -> Option<Self> {
        let first = blocks.first()?;
        let payload_base = own_columns(first).first()?.payload.offset;
        let key_base = first.key.offset;
        let mut packed = Vec::with_capacity(blocks.len());
        let mut columns = Vec::with_capacity(blocks.iter().map(|b| b.columns.len()).sum());
        let mut kinds = Vec::new();
        for block in blocks {
            // Columns of a block are distinct, so more of them cannot fit the kind index.
            if block.columns.len() > MAX_KINDS {
                return None;
            }
            let own = own_columns(block);
            let payload = own.first()?.payload.offset;
            let shared_time = if block.shares_time() {
                let offset = block.columns[0].payload.offset.checked_sub(payload_base)?;
                narrow(offset).filter(|&offset| offset != OWN_TIME)?
            } else {
                OWN_TIME
            };
            let first_column = narrow(columns.len())?;
            let mut next = payload;
            for column in own {
                if column.payload.offset != next {
                    return None;
                }
                next = next.checked_add(u64::from(column.payload.stored))?;
            }
            for column in &block.columns {
                columns.push(pack_column(column, &mut kinds)?);
            }
            packed.push(PackedBlock {
                tsid: block.id.tsid,
                min: block.min,
                max: block.max,
                table_id: block.id.table_id,
                key_offset: narrow(block.key.offset.checked_sub(key_base)?)?,
                key_length: block.key.length,
                payload: narrow(payload.checked_sub(payload_base)?)?,
                shared_time,
                ordinal: narrow(block.ordinal)?,
                first_column,
                rows: narrow(block.rows)?,
                columns: narrow(block.columns.len())?,
            });
        }
        Some(Self {
            payload_base,
            key_base,
            blocks: packed.into(),
            columns: columns.into(),
            kinds: kinds.into(),
        })
    }

    fn read(&self, index: usize, block: &mut Block) {
        let packed = &self.blocks[index];
        block.id = packed.id();
        block.key = KeyRef {
            offset: self.key_base + u64::from(packed.key_offset),
            length: packed.key_length,
        };
        block.min = packed.min;
        block.max = packed.max;
        block.ordinal = u64::from(packed.ordinal);
        block.rows = u32::from(packed.rows);
        let start = packed.first_column as usize;
        let mut offset = self.payload_base + u64::from(packed.payload);
        block.columns.clear();
        block.columns.extend(
            self.columns[start..start + usize::from(packed.columns)]
                .iter()
                .enumerate()
                .map(|(index, &column)| {
                    if index == 0 && packed.shared_time != OWN_TIME {
                        let time = self.payload_base + u64::from(packed.shared_time);
                        return self.unpack_column(column, time);
                    }
                    let column = self.unpack_column(column, offset);
                    offset += u64::from(column.payload.stored);
                    column
                }),
        );
    }

    fn unpack_column(&self, packed: u64, offset: u64) -> Column {
        let bits = |shift: u32, width: u32| ((packed >> shift) & ((1 << width) - 1)) as u32;
        let kind = self.kinds[usize::from(packed as u8)];
        Column {
            role: kind.role,
            id: kind.id,
            payload: PayloadReference {
                offset,
                stored: bits(8 + NULLS_BITS + DECODED_BITS, STORED_BITS),
                decoded: bits(8 + NULLS_BITS, DECODED_BITS),
                encoding: kind.encoding,
                compression: kind.compression,
            },
            nulls: bits(8, NULLS_BITS),
        }
    }

    fn heap_size(&self) -> usize {
        size_of_val(&*self.blocks) + size_of_val(&*self.columns) + size_of_val(&*self.kinds)
    }
}

fn pack_column(column: &Column, kinds: &mut Vec<ColumnKind>) -> Option<u64> {
    let payload = &column.payload;
    let kind = ColumnKind {
        role: column.role,
        id: column.id,
        encoding: payload.encoding,
        compression: payload.compression,
    };
    let index = kinds.iter().position(|k| *k == kind).unwrap_or_else(|| {
        kinds.push(kind);
        kinds.len() - 1
    });
    let mut packed = 0;
    for (value, width) in [
        (payload.stored, STORED_BITS),
        (payload.decoded, DECODED_BITS),
        (column.nulls, NULLS_BITS),
    ] {
        if value >> width != 0 {
            return None;
        }
        packed = (packed << width) | u64::from(value);
    }
    Some((packed << 8) | u64::from(narrow::<_, u8>(index)?))
}

fn narrow<T, U: TryFrom<T>>(value: T) -> Option<U> {
    U::try_from(value).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX_STORED: u32 = (1 << STORED_BITS) - 1;
    const MAX_DECODED: u32 = (1 << DECODED_BITS) - 1;
    const MAX_NULLS: u32 = (1 << NULLS_BITS) - 1;

    fn block(index: u64, sizes: &[(u32, u32, u32)]) -> Block {
        let mut offset = (1 << 40) + index * (1 << 24);
        Block {
            id: MetricSeriesId {
                table_id: u32::MAX,
                tsid: u64::MAX - 1000 + index,
            },
            key: KeyRef {
                offset: (1 << 41) + index * 100,
                length: 100,
            },
            min: i64::MIN + index as i64,
            max: i64::MAX - index as i64,
            ordinal: index,
            rows: 2048,
            columns: sizes
                .iter()
                .enumerate()
                .map(|(i, &(stored, decoded, nulls))| {
                    let column = Column {
                        role: (i as u32 + 1).min(4),
                        id: i as u32,
                        payload: PayloadReference {
                            offset,
                            stored,
                            decoded,
                            encoding: i as u16 + index as u16 % 2,
                            compression: 1,
                        },
                        nulls,
                    };
                    offset += u64::from(stored);
                    column
                })
                .collect(),
        }
    }

    fn blocks() -> Vec<Block> {
        let sizes = [
            (1, 1, 0),
            (MAX_STORED, 1, MAX_NULLS),
            (2, MAX_DECODED, 0),
            (MAX_STORED, MAX_DECODED, MAX_NULLS),
        ];
        (0..5)
            .map(|i| block(i, &sizes[..3 + i as usize % 2]))
            .collect()
    }

    fn read_all(page: &CachedPage) -> Vec<Block> {
        let leaf = page.leaf().unwrap();
        // One block is reused, so a read must replace whatever the previous one left.
        let mut scratch = Block::empty();
        (0..leaf.len())
            .rev()
            .map(|index| {
                let block = leaf.read(index, &mut scratch);
                assert_eq!(leaf.bounds(index), block.bounds());
                block.clone()
            })
            .rev()
            .collect()
    }

    #[test]
    fn packed_leaf_restores_every_field_at_its_limits() {
        let page = CachedPage::new(Page::Leaf(blocks()));
        assert!(matches!(page, CachedPage::Packed(_)));
        assert_eq!(read_all(&page), blocks());
    }

    #[test]
    fn packed_leaf_restores_shared_timestamps() {
        let mut expected = blocks();
        for index in [0, 1, 3] {
            expected[index].columns[0].payload.offset = (1 << 40) + (1 << 30);
        }
        let page = CachedPage::new(Page::Leaf(expected.clone()));
        assert!(matches!(page, CachedPage::Packed(_)));
        assert_eq!(read_all(&page), expected);
    }

    #[test]
    fn retained_size_counts_every_allocation() {
        let blocks: Vec<_> = (0..100).map(|i| block(i, &[(1, 1, 0); 4])).collect();
        let plain = CachedPage::Plain(Page::Leaf(blocks.clone())).retained_size();
        assert_eq!(
            plain,
            size_of::<CachedPage>() + 100 * size_of::<Block>() + 400 * size_of::<Column>()
        );
        let packed = CachedPage::new(Page::Leaf(blocks)).retained_size();
        // 56 bytes per block, 8 per column, and 12 for each of the 8 column kinds.
        assert_eq!(
            packed,
            size_of::<CachedPage>() + 100 * 56 + 400 * 8 + 8 * 12
        );
    }

    type Edit = fn(&mut Vec<Block>);

    #[test]
    fn leaf_with_an_unrepresentable_value_stays_plain() {
        let edits: [(&str, Edit); 9] = [
            ("stored", |b| {
                b[4].columns[2].payload.stored = MAX_STORED + 1
            }),
            ("decoded", |b| {
                b[4].columns[2].payload.decoded = MAX_DECODED + 1
            }),
            ("nulls", |b| b[4].columns[2].nulls = MAX_NULLS + 1),
            ("rows", |b| b[4].rows = 1 << 16),
            ("ordinal", |b| b[4].ordinal = 1 << 32),
            ("key offset", |b| b[4].key.offset += 1 << 32),
            ("key before the first", |b| b[4].key.offset = 0),
            ("column gap", |b| b[4].columns[2].payload.offset += 1),
            ("column kinds", |b| {
                *b = (0..100).map(|i| block(i, &[(1, 1, 0); 3])).collect();
                for (i, block) in b.iter_mut().enumerate() {
                    block.columns[2].id = 1000 + i as u32;
                    block.columns[1].id = 2000 + i as u32;
                    block.columns[0].id = 3000 + i as u32;
                }
            }),
        ];
        for (name, edit) in edits {
            let mut expected = blocks();
            edit(&mut expected);
            let page = CachedPage::new(Page::Leaf(expected.clone()));
            assert!(matches!(page, CachedPage::Plain(_)), "{name}");
            assert_eq!(read_all(&page), expected, "{name}");
        }
    }

    #[test]
    fn table_span_contains_only_requested_table_blocks() {
        for plain in [false, true] {
            let mut blocks: Vec<_> = (0..5).map(|i| block(i, &[(1, 1, 0); 3])).collect();
            for (block, table_id) in blocks.iter_mut().zip([1, 1, 3, 3, 4]) {
                block.id.table_id = table_id;
            }
            blocks[0].rows = if plain { 1 << 16 } else { 1 };
            let page = CachedPage::new(Page::Leaf(blocks));
            assert_eq!(matches!(page, CachedPage::Plain(_)), plain);
            let leaf = page.leaf().unwrap();
            let spans = [0, 1, 2, 3, 4, 5].map(|table_id| leaf.table_span(table_id));
            assert_eq!(spans, [0..0, 0..2, 2..2, 2..4, 4..5, 5..5]);
        }
    }
}
