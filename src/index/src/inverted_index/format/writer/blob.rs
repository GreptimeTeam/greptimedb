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

use async_trait::async_trait;
use futures::{AsyncWrite, AsyncWriteExt};
use greptime_proto::v1::index::InvertedIndexMetas;
use prost::Message;
use snafu::ResultExt;

use crate::bitmap::{Bitmap, BitmapType};
use crate::inverted_index::error::{CloseSnafu, FlushSnafu, Result, WriteSnafu};
use crate::inverted_index::format::writer::single::SingleIndexWriter;
use crate::inverted_index::format::writer::{InvertedIndexWriter, ValueStream};

/// `InvertedIndexBlobWriter`, implemented [`InvertedIndexWriter`], manages
/// writing of an inverted index to a blob storage.
pub struct InvertedIndexBlobWriter<W> {
    /// The underlying blob storage
    blob_writer: W,

    /// Tracks the total number of bytes written to the storage so far
    written_size: u64,

    /// Metadata about each index that has been written  
    metas: InvertedIndexMetas,
    block_size: Option<NonZeroUsize>,
}

#[async_trait]
impl<W: AsyncWrite + Send + Unpin> InvertedIndexWriter for InvertedIndexBlobWriter<W> {
    async fn add_index(
        &mut self,
        name: String,
        null_bitmap: Bitmap,
        values: ValueStream,
        bitmap_type: BitmapType,
    ) -> Result<()> {
        let single_writer = SingleIndexWriter::new(
            name.clone(),
            self.written_size,
            null_bitmap,
            values,
            &mut self.blob_writer,
            bitmap_type,
        );
        let metadata = single_writer.write(self.block_size).await?;

        self.written_size += metadata.inverted_index_size;
        self.metas.metas.insert(name, metadata);

        Ok(())
    }

    async fn finish(
        &mut self,
        total_row_count: u64,
        segment_row_count: NonZeroUsize,
    ) -> Result<()> {
        self.metas.segment_row_count = segment_row_count.get() as _;
        self.metas.total_row_count = total_row_count;

        let metas_bytes = self.metas.encode_to_vec();
        self.blob_writer
            .write_all(&metas_bytes)
            .await
            .context(WriteSnafu)?;

        let footer_size = metas_bytes.len() as u32;
        self.blob_writer
            .write_all(&footer_size.to_le_bytes())
            .await
            .context(WriteSnafu)?;

        self.blob_writer.flush().await.context(FlushSnafu)?;
        self.blob_writer.close().await.context(CloseSnafu)?;
        Ok(())
    }
}

impl<W: AsyncWrite + Send + Unpin> InvertedIndexBlobWriter<W> {
    /// Enables partitioning at the given target size in bytes. The resulting
    /// blob must be stored under the V2 key, never exposed to a V1 reader.
    pub fn with_fst_block_size(mut self, size: NonZeroUsize) -> Self {
        self.block_size = Some(size);
        self
    }

    pub fn new(blob_writer: W) -> InvertedIndexBlobWriter<W> {
        InvertedIndexBlobWriter {
            blob_writer,
            written_size: 0,
            metas: InvertedIndexMetas::default(),
            block_size: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::stream;
    use greptime_proto::v1::index::BitmapType;

    use super::*;
    use crate::Bytes;
    use crate::inverted_index::error::Error;
    use crate::inverted_index::format::reader::{
        InvertedIndexBlobReader, InvertedIndexReadMetrics, InvertedIndexReader,
    };
    use crate::inverted_index::search::index_apply::{
        IndexApplier, PredicatesIndexApplier, SearchContext,
    };
    use crate::inverted_index::search::predicate::{
        Bound, InListPredicate, Predicate, Range, RangePredicate, RegexMatchPredicate,
    };

    fn unpack(fst_value: u64) -> [u32; 2] {
        bytemuck::cast::<u64, [u32; 2]>(fst_value)
    }

    #[tokio::test]
    async fn test_inverted_index_blob_writer_write_empty() {
        let mut blob = Vec::new();
        let mut writer = InvertedIndexBlobWriter::new(&mut blob);
        writer
            .finish(8, NonZeroUsize::new(1).unwrap())
            .await
            .unwrap();

        let reader = InvertedIndexBlobReader::new(blob);
        let metadata = reader.metadata(None).await.unwrap();
        assert_eq!(metadata.total_row_count, 8);
        assert_eq!(metadata.segment_row_count, 1);
        assert_eq!(metadata.metas.len(), 0);
    }

    #[tokio::test]
    async fn test_inverted_index_blob_writer_write_basic() {
        let mut blob = Vec::new();
        let mut writer = InvertedIndexBlobWriter::new(&mut blob);
        writer
            .add_index(
                "tag0".to_string(),
                Bitmap::from_lsb0_bytes(&[0b0000_0001, 0b0000_0000], BitmapType::Roaring),
                Box::new(stream::iter(vec![
                    Ok((
                        Bytes::from("a"),
                        Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring),
                    )),
                    Ok((
                        Bytes::from("b"),
                        Bitmap::from_lsb0_bytes(&[0b0010_0000], BitmapType::Roaring),
                    )),
                    Ok((
                        Bytes::from("c"),
                        Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring),
                    )),
                ])),
                BitmapType::Roaring,
            )
            .await
            .unwrap();
        writer
            .add_index(
                "tag1".to_string(),
                Bitmap::from_lsb0_bytes(&[0b0000_0001, 0b0000_0000], BitmapType::Roaring),
                Box::new(stream::iter(vec![
                    Ok((
                        Bytes::from("x"),
                        Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring),
                    )),
                    Ok((
                        Bytes::from("y"),
                        Bitmap::from_lsb0_bytes(&[0b0010_0000], BitmapType::Roaring),
                    )),
                    Ok((
                        Bytes::from("z"),
                        Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring),
                    )),
                ])),
                BitmapType::Roaring,
            )
            .await
            .unwrap();
        writer
            .finish(8, NonZeroUsize::new(1).unwrap())
            .await
            .unwrap();

        let reader = InvertedIndexBlobReader::new(blob);
        let metadata = reader.metadata(None).await.unwrap();
        assert_eq!(metadata.total_row_count, 8);
        assert_eq!(metadata.segment_row_count, 1);
        assert_eq!(metadata.metas.len(), 2);

        // tag0
        let tag0 = metadata.metas.get("tag0").unwrap();
        let stats0 = tag0.stats.as_ref().unwrap();
        assert_eq!(stats0.distinct_count, 3);
        assert_eq!(stats0.null_count, 1);
        assert_eq!(stats0.min_value, Bytes::from("a"));
        assert_eq!(stats0.max_value, Bytes::from("c"));
        let fst0 = reader
            .fst(
                tag0.base_offset + tag0.relative_fst_offset as u64,
                tag0.fst_size,
                None,
            )
            .await
            .unwrap();
        assert_eq!(fst0.len(), 3);
        let [offset, size] = unpack(fst0.get(b"a").unwrap());
        let bitmap = reader
            .bitmap(
                tag0.base_offset + offset as u64,
                size,
                BitmapType::Roaring,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            bitmap,
            Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring)
        );
        let [offset, size] = unpack(fst0.get(b"b").unwrap());
        let bitmap = reader
            .bitmap(
                tag0.base_offset + offset as u64,
                size,
                BitmapType::Roaring,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            bitmap,
            Bitmap::from_lsb0_bytes(&[0b0010_0000], BitmapType::Roaring)
        );
        let [offset, size] = unpack(fst0.get(b"c").unwrap());
        let bitmap = reader
            .bitmap(
                tag0.base_offset + offset as u64,
                size,
                BitmapType::Roaring,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            bitmap,
            Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring)
        );

        // tag1
        let tag1 = metadata.metas.get("tag1").unwrap();
        let stats1 = tag1.stats.as_ref().unwrap();
        assert_eq!(stats1.distinct_count, 3);
        assert_eq!(stats1.null_count, 1);
        assert_eq!(stats1.min_value, Bytes::from("x"));
        assert_eq!(stats1.max_value, Bytes::from("z"));
        let fst1 = reader
            .fst(
                tag1.base_offset + tag1.relative_fst_offset as u64,
                tag1.fst_size,
                None,
            )
            .await
            .unwrap();
        assert_eq!(fst1.len(), 3);
        let [offset, size] = unpack(fst1.get(b"x").unwrap());
        let bitmap = reader
            .bitmap(
                tag1.base_offset + offset as u64,
                size,
                BitmapType::Roaring,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            bitmap,
            Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring)
        );
        let [offset, size] = unpack(fst1.get(b"y").unwrap());
        let bitmap = reader
            .bitmap(
                tag1.base_offset + offset as u64,
                size,
                BitmapType::Roaring,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            bitmap,
            Bitmap::from_lsb0_bytes(&[0b0010_0000], BitmapType::Roaring)
        );
        let [offset, size] = unpack(fst1.get(b"z").unwrap());
        let bitmap = reader
            .bitmap(
                tag1.base_offset + offset as u64,
                size,
                BitmapType::Roaring,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            bitmap,
            Bitmap::from_lsb0_bytes(&[0b0000_0001], BitmapType::Roaring)
        );
    }

    fn values(keys: &[(&str, u8)]) -> ValueStream {
        let items = keys
            .iter()
            .map(|(key, bits)| {
                Ok((
                    key.as_bytes().to_vec(),
                    Bitmap::from_lsb0_bytes(&[*bits], BitmapType::Roaring),
                ))
            })
            .collect::<Vec<_>>();
        Box::new(stream::iter(items))
    }

    fn keys(list: &[&str]) -> Predicate {
        Predicate::InList(InListPredicate {
            list: list.iter().map(|key| key.as_bytes().to_vec()).collect(),
        })
    }

    async fn query(data: &[u8], predicates: Vec<(&str, Predicate)>) -> Result<Vec<usize>> {
        let mut reader = InvertedIndexBlobReader::new(data.to_vec());
        let applier = PredicatesIndexApplier::try_from(
            predicates
                .into_iter()
                .map(|(name, p)| (name.to_string(), vec![p]))
                .collect(),
        )?;
        let output = applier
            .apply(SearchContext::default(), &mut reader, None)
            .await?;
        Ok(output.matched_segment_ids.iter_ones().collect())
    }

    #[tokio::test]
    async fn test_single_fst_compatibility() {
        let legacy =
            include_bytes!("../../../../../../tests/compatibility/inverted_index/single-fst.bin");
        assert_eq!(
            query(legacy, vec![("x", keys(&["a"]))]).await.unwrap(),
            [0, 2]
        );
        for limit in [None, NonZeroUsize::new(131072)] {
            let mut blob = Vec::new();
            let mut writer = InvertedIndexBlobWriter::new(&mut blob);
            writer.block_size = limit;
            writer
                .add_index(
                    "x".into(),
                    Bitmap::new_roaring(),
                    values(&[("a", 5), ("b", 2), ("c", 8)]),
                    BitmapType::Roaring,
                )
                .await
                .unwrap();
            writer.finish(4, NonZeroUsize::MIN).await.unwrap();
            assert_eq!(blob.as_slice(), legacy);
        }
    }

    #[tokio::test]
    async fn test_partitioned_predicates() {
        let mut blob = Vec::new();
        let mut writer =
            InvertedIndexBlobWriter::new(&mut blob).with_fst_block_size(NonZeroUsize::MIN);
        writer
            .add_index(
                "y".into(),
                Bitmap::new_roaring(),
                values(&[("same", 6)]),
                BitmapType::Roaring,
            )
            .await
            .unwrap();
        writer
            .add_index(
                "x".into(),
                Bitmap::from_lsb0_bytes(&[16], BitmapType::Roaring),
                values(&[("", 1), ("a", 2), ("ab", 4), ("中", 8)]),
                BitmapType::Roaring,
            )
            .await
            .unwrap();
        writer.finish(5, NonZeroUsize::MIN).await.unwrap();
        let range = Predicate::Range(RangePredicate {
            range: Range {
                lower: Some(Bound {
                    inclusive: false,
                    value: b"a".to_vec(),
                }),
                upper: Some(Bound {
                    inclusive: true,
                    value: "中".as_bytes().to_vec(),
                }),
            },
        });
        let regex = Predicate::RegexMatch(RegexMatchPredicate {
            pattern: "^a".into(),
        });
        let mut reader = InvertedIndexBlobReader::new(&blob);
        let mut metrics = InvertedIndexReadMetrics::default();
        let applier =
            PredicatesIndexApplier::try_from(vec![("x".into(), vec![keys(&["", "a", "中"])])])
                .unwrap();
        let result = applier
            .apply(SearchContext::default(), &mut reader, Some(&mut metrics))
            .await
            .unwrap();
        assert_eq!(
            result.matched_segment_ids.iter_ones().collect::<Vec<_>>(),
            [0, 1, 3]
        );
        // Footer, directory, two runs of blocks (skip "ab"), three postings.
        assert_eq!(metrics.total_ranges, 1 + 1 + 2 + 3);
        assert_eq!(query(&blob, vec![("x", range)]).await.unwrap(), [2, 3]);
        assert_eq!(query(&blob, vec![("x", regex)]).await.unwrap(), [1, 2]);
        assert_eq!(
            query(
                &blob,
                vec![("x", keys(&["a", "中"])), ("y", keys(&["same"]))]
            )
            .await
            .unwrap(),
            [1]
        );
        assert!(
            query(&blob, vec![("x", keys(&["龍"])), ("y", keys(&["same"]))])
                .await
                .unwrap()
                .is_empty()
        );

        let meta = InvertedIndexBlobReader::new(&blob)
            .metadata(None)
            .await
            .unwrap();
        let x = &meta.metas["x"];
        let dir = (x.base_offset + u64::from(x.relative_fst_offset)) as usize;
        blob[dir + x.fst_size as usize - 1] ^= 1;
        assert!(matches!(
            query(&blob, vec![("x", keys(&["a"]))]).await,
            Err(Error::DecodeFst { .. })
        ));
    }

    #[tokio::test]
    async fn test_invalid_split_order() {
        for key in ["a", "b"] {
            let mut blob = Vec::new();
            let mut writer =
                InvertedIndexBlobWriter::new(&mut blob).with_fst_block_size(NonZeroUsize::MIN);
            let err = writer
                .add_index(
                    "x".into(),
                    Bitmap::new_roaring(),
                    values(&[("b", 1), (key, 2)]),
                    BitmapType::Roaring,
                )
                .await
                .unwrap_err();
            assert!(matches!(err, Error::InvalidDictionary { .. }));
        }
    }
}
