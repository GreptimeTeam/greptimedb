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

use std::num::NonZeroUsize;

use fst::MapBuilder;
use futures::{AsyncWrite, AsyncWriteExt, Stream, StreamExt};
use greptime_proto::v1::index::{InvertedIndexMeta, InvertedIndexStats};
use snafu::{ResultExt, ensure};

use crate::Bytes;
use crate::bitmap::{Bitmap, BitmapType};
use crate::inverted_index::error::{
    FstCompileSnafu, FstInsertSnafu, InvalidDictionarySnafu, Result, WriteSnafu,
};
use crate::inverted_index::format::FST_DIRECTORY;

/// `SingleIndexWriter` writes values to the blob storage for an individual inverted index
pub struct SingleIndexWriter<W, S> {
    /// The underlying blob storage
    blob_writer: W,

    /// The null bitmap to be written
    null_bitmap: Bitmap,

    /// The stream of values to be written, yielded lexicographically
    values: S,

    /// Builder for constructing the FST
    fst: MapBuilder<Vec<u8>>,

    /// Metadata about the index
    meta: InvertedIndexMeta,

    /// The type of bitmap to use
    bitmap_type: BitmapType,

    /// Buffer for writing the blob
    buf: Vec<u8>,
}

impl<W, S> SingleIndexWriter<W, S>
where
    W: AsyncWrite + Send + Unpin,
    S: Stream<Item = Result<(Bytes, Bitmap)>> + Send + Unpin,
{
    /// Constructs a new `SingleIndexWriter`
    pub fn new(
        name: String,
        base_offset: u64,
        null_bitmap: Bitmap,
        values: S,
        blob_writer: W,
        bitmap_type: BitmapType,
    ) -> SingleIndexWriter<W, S> {
        SingleIndexWriter {
            blob_writer,
            null_bitmap,
            values,
            fst: MapBuilder::memory(),
            bitmap_type,
            buf: Vec::new(),
            meta: InvertedIndexMeta {
                name,
                base_offset,
                stats: Some(InvertedIndexStats::default()),
                bitmap_type: bitmap_type.into(),
                ..Default::default()
            },
        }
    }

    /// Writes the null bitmap, values with their bitmaps, and constructs the FST map.
    pub async fn write(mut self, block_size: Option<NonZeroUsize>) -> Result<InvertedIndexMeta> {
        self.write_null_bitmap().await?;

        let mut blocks = Vec::new();
        while let Some(result) = self.values.next().await {
            let (bytes, bitmap) = result?;
            // Split only when another key arrives, so the last block is never empty.
            if let Some(limit) = block_size
                && self.fst.bytes_written() >= limit.get() as u64
                && let Some(stats) = &self.meta.stats
                && stats.distinct_count > 0
            {
                // A fresh builder cannot detect duplicates or inversions across the split.
                ensure!(
                    stats.max_value < bytes,
                    InvalidDictionarySnafu {
                        reason: "keys must increase across block boundaries",
                    }
                );
                let builder = std::mem::replace(&mut self.fst, MapBuilder::memory());
                blocks.push((
                    stats.max_value.clone(),
                    builder.into_inner().context(FstCompileSnafu)?,
                ));
            }
            self.append_value(bytes, bitmap).await?;
        }

        self.finish_fst_construction(blocks).await
    }

    /// Writes the null bitmap to the blob and updates the metadata accordingly
    async fn write_null_bitmap(&mut self) -> Result<()> {
        self.buf.clear();
        self.null_bitmap
            .serialize_into(self.bitmap_type, &mut self.buf)
            .expect("Write to vec should not fail");
        self.blob_writer
            .write_all(&self.buf)
            .await
            .context(WriteSnafu)?;

        self.meta.relative_null_bitmap_offset = self.meta.inverted_index_size as _;
        self.meta.null_bitmap_size = checked_size(self.buf.len() as u64)?;
        self.meta.inverted_index_size += self.meta.null_bitmap_size as u64;

        // update stats
        if let Some(stats) = self.meta.stats.as_mut() {
            let null_count = self.null_bitmap.count_ones();
            stats.null_count = null_count as u64;
        }

        Ok(())
    }

    /// Appends a value and its bitmap to the blob, updates the FST, and the metadata
    async fn append_value(&mut self, value: Bytes, bitmap: Bitmap) -> Result<()> {
        self.buf.clear();
        bitmap
            .serialize_into(self.bitmap_type, &mut self.buf)
            .expect("Write to vec should not fail");
        self.blob_writer
            .write_all(&self.buf)
            .await
            .context(WriteSnafu)?;

        let offset = checked_size(self.meta.inverted_index_size)?;
        let size = checked_size(self.buf.len() as u64)?;
        self.meta.inverted_index_size += size as u64;

        let packed = bytemuck::cast::<[u32; 2], u64>([offset, size]);
        self.fst.insert(&value, packed).context(FstInsertSnafu)?;

        // update stats
        if let Some(stats) = self.meta.stats.as_mut() {
            stats.distinct_count += 1;

            // update min/max, assume values are appended in lexicographic order
            if stats.distinct_count == 1 {
                stats.min_value.clone_from(&value);
            }
            stats.max_value = value;
        }

        Ok(())
    }

    /// Writes the compiled FST to the blob and finalizes the metadata
    async fn finish_fst_construction(
        mut self,
        mut blocks: Vec<(Bytes, Vec<u8>)>,
    ) -> Result<InvertedIndexMeta> {
        // Only the posting area and the root FST must each fit in u32.
        self.meta.relative_fst_offset = checked_size(self.meta.inverted_index_size)?;
        let mut fst_bytes = self.fst.into_inner().context(FstCompileSnafu)?;
        if !blocks.is_empty() {
            let mut directory =
                fst::raw::Builder::new_type(Vec::new(), FST_DIRECTORY).context(FstCompileSnafu)?;
            let Some(stats) = &self.meta.stats else {
                return InvalidDictionarySnafu {
                    reason: "missing block boundary",
                }
                .fail();
            };
            blocks.push((stats.max_value.clone(), fst_bytes));
            let mut end = 0u64;
            for (upper, block) in &blocks {
                end += block.len() as u64;
                directory.insert(upper, end).context(FstInsertSnafu)?;
            }
            fst_bytes = directory.into_inner().context(FstCompileSnafu)?;
        }
        self.meta.fst_size = checked_size(fst_bytes.len() as u64)?;
        self.blob_writer
            .write_all(&fst_bytes)
            .await
            .context(WriteSnafu)?;
        self.meta.inverted_index_size += u64::from(self.meta.fst_size);
        for (_, block) in blocks {
            self.blob_writer
                .write_all(&block)
                .await
                .context(WriteSnafu)?;
            self.meta.inverted_index_size += block.len() as u64;
        }
        Ok(self.meta)
    }
}

fn checked_size(n: u64) -> Result<u32> {
    u32::try_from(n).map_err(|_| {
        InvalidDictionarySnafu {
            reason: "offset or length exceeds u32",
        }
        .build()
    })
}

#[cfg(test)]
mod tests {
    use futures::stream;

    use super::*;
    use crate::Bytes;
    use crate::inverted_index::error::Error;

    #[tokio::test]
    async fn test_single_index_writer_write_empty() {
        let mut blob = Vec::new();
        let writer = SingleIndexWriter::new(
            "test".to_string(),
            0,
            Bitmap::new_roaring(),
            stream::empty(),
            &mut blob,
            BitmapType::Roaring,
        );

        let meta = writer.write(None).await.unwrap();
        assert_eq!(meta.name, "test");
        assert_eq!(meta.base_offset, 0);
        assert_eq!(meta.stats, Some(InvertedIndexStats::default()));
    }

    #[tokio::test]
    async fn test_single_index_writer_write_basic() {
        let mut blob = Vec::new();
        let writer = SingleIndexWriter::new(
            "test".to_string(),
            0,
            Bitmap::from_lsb0_bytes(&[0b0000_0001, 0b0000_0000], BitmapType::Roaring),
            stream::iter(vec![
                Ok((
                    Bytes::from("a"),
                    Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring),
                )),
                Ok((
                    Bytes::from("b"),
                    Bitmap::from_lsb0_bytes(&[0b0000_0000], BitmapType::Roaring),
                )),
                Ok((
                    Bytes::from("c"),
                    Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring),
                )),
            ]),
            &mut blob,
            BitmapType::Roaring,
        );
        let meta = writer.write(None).await.unwrap();

        assert_eq!(meta.name, "test");
        assert_eq!(meta.base_offset, 0);
        let stats = meta.stats.as_ref().unwrap();
        assert_eq!(stats.distinct_count, 3);
        assert_eq!(stats.null_count, 1);
        assert_eq!(stats.min_value, Bytes::from("a"));
        assert_eq!(stats.max_value, Bytes::from("c"));
    }

    #[tokio::test]
    async fn test_partitioned_dictionary_crosses_u32_boundary() {
        let mut blob = Vec::new();
        let mut writer = SingleIndexWriter::new(
            "x".into(),
            0,
            Bitmap::new_roaring(),
            stream::iter(b"ab".map(|key| Ok((vec![key], Bitmap::new_roaring())))),
            &mut blob,
            BitmapType::Roaring,
        );
        // Simulate an already written posting area without allocating 4 GiB.
        let prefix = u64::from(u32::MAX) - 64;
        writer.meta.inverted_index_size = prefix;
        let meta = writer.write(Some(NonZeroUsize::MIN)).await.unwrap();
        assert!(meta.inverted_index_size > u64::from(u32::MAX));
        let start = (u64::from(meta.relative_fst_offset) - prefix) as usize;
        let (root, blocks) = blob[start..].split_at(meta.fst_size as usize);
        let directory = fst::Map::new(root).unwrap();
        let split = directory.get("a").unwrap() as usize;
        assert_eq!(directory.get("b"), Some(blocks.len() as u64));
        assert!(fst::Map::new(&blocks[..split]).unwrap().contains_key("a"));
        assert!(fst::Map::new(&blocks[split..]).unwrap().contains_key("b"));
    }

    #[tokio::test]
    async fn test_single_index_writer_write_out_of_order() {
        let mut blob = Vec::new();
        let writer = SingleIndexWriter::new(
            "test".to_string(),
            0,
            Bitmap::from_lsb0_bytes(&[0b0000_0001, 0b0000_0000], BitmapType::Roaring),
            stream::iter(vec![
                Ok((
                    Bytes::from("b"),
                    Bitmap::from_lsb0_bytes(&[0b0000_0000], BitmapType::Roaring),
                )),
                Ok((
                    Bytes::from("a"),
                    Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring),
                )),
                Ok((
                    Bytes::from("c"),
                    Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring),
                )),
            ]),
            &mut blob,
            BitmapType::Roaring,
        );
        let res = writer.write(None).await;
        assert!(matches!(res, Err(Error::FstInsert { .. })));
    }
}
