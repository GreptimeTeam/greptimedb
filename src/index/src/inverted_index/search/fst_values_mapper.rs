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

use std::io;
use std::ops::Range;

use greptime_proto::v1::index::{BitmapType, InvertedIndexMeta};
use snafu::ResultExt;

use crate::bitmap::Bitmap;
use crate::inverted_index::error::{CommonIoSnafu, DecodeBitmapSnafu, Result};
use crate::inverted_index::format::reader::{InvertedIndexReadMetrics, InvertedIndexReader};

/// `ParallelFstValuesMapper` enables parallel mapping of multiple FST value groups to their
/// corresponding bitmaps within an inverted index.
///
/// This mapper processes multiple groups of FST values in parallel, where each group is associated
/// with its own metadata. It optimizes bitmap retrieval by batching requests across all groups
/// before combining them into separate result bitmaps.
pub struct ParallelFstValuesMapper<'a> {
    reader: &'a mut dyn InvertedIndexReader,
}

impl<'a> ParallelFstValuesMapper<'a> {
    pub fn new(reader: &'a mut dyn InvertedIndexReader) -> Self {
        Self { reader }
    }

    pub async fn map_values_vec(
        &mut self,
        value_and_meta_vec: &[(Vec<u64>, &InvertedIndexMeta)],
        metrics: Option<&mut InvertedIndexReadMetrics>,
    ) -> Result<Vec<Bitmap>> {
        let ranges = bitmap_ranges(value_and_meta_vec)?;
        if ranges.is_empty() {
            return Ok(vec![Bitmap::new_bitvec()]);
        }

        common_telemetry::debug!("fetch ranges: {:?}", ranges);
        let chunks = self.reader.read_vec(&ranges, metrics).await?;
        if chunks.len() != ranges.len()
            || chunks
                .iter()
                .zip(&ranges)
                .any(|(bytes, range)| bytes.len() as u64 != range.end - range.start)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Unexpected bitmap read length",
            ))
            .context(CommonIoSnafu);
        }

        // Each chunk contains whole bitmaps in FST order. Decode one at a time so a
        // wide scan never needs to retain all the deserialized bitmaps.
        let mut chunks = chunks.iter();
        let mut data: &[u8] = &[];
        let mut output = Vec::with_capacity(value_and_meta_vec.len());
        for (values, meta) in value_and_meta_vec {
            let bitmap_type = BitmapType::try_from(meta.bitmap_type).unwrap_or(BitmapType::BitVec);
            let mut bitmap = Bitmap::new_roaring();
            for value in values {
                if data.is_empty() {
                    data = chunks
                        .next()
                        .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))
                        .context(CommonIoSnafu)?;
                }
                let [_, size] = bytemuck::cast::<u64, [u32; 2]>(*value);
                let (bytes, rest) = data
                    .split_at_checked(size as usize)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))
                    .context(DecodeBitmapSnafu)?;
                bitmap.union(
                    Bitmap::deserialize_from(bytes, bitmap_type).context(DecodeBitmapSnafu)?,
                );
                data = rest;
            }
            output.push(bitmap);
        }
        Ok(output)
    }
}

// Mito's default index cache page size. Staying inside a page lets the cache
// return a slice of one page without copying multiple pages into a new buffer.
const BITMAP_READ_WINDOW: u64 = 64 * 1024;

fn bitmap_ranges(groups: &[(Vec<u64>, &InvertedIndexMeta)]) -> Result<Vec<Range<u64>>> {
    let mut ranges = Vec::<Range<u64>>::new();
    for (values, meta) in groups {
        for (i, value) in values.iter().enumerate() {
            let [offset, size] = bytemuck::cast::<u64, [u32; 2]>(*value);
            let end = meta
                .base_offset
                .checked_add(offset as u64 + size as u64)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Bitmap offset overflow"))
                .context(DecodeBitmapSnafu)?;
            let start = end - size as u64;
            if i != 0
                && size != 0
                && let Some(last) = ranges.last_mut()
                && !last.is_empty()
                && last.end == start
                && last.start / BITMAP_READ_WINDOW == (end - 1) / BITMAP_READ_WINDOW
            {
                last.end = end;
            } else {
                ranges.push(start..end);
            }
        }
    }
    Ok(ranges)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::inverted_index::error::Error;
    use crate::inverted_index::format::reader::MockInvertedIndexReader;

    fn value(offset: u32, size: u32) -> u64 {
        bytemuck::cast::<[u32; 2], u64>([offset, size])
    }

    #[tokio::test]
    async fn test_map_values_vec() {
        let mut mock_reader = MockInvertedIndexReader::new();
        mock_reader.expect_read_vec().returning(|ranges, _| {
            let blob = Bytes::from_static(&[0, 0b10101010, 0b01010101]);
            Ok(ranges
                .iter()
                .map(|r| blob.slice(r.start as usize..r.end as usize))
                .collect())
        });

        let meta = InvertedIndexMeta {
            bitmap_type: BitmapType::BitVec.into(),
            ..Default::default()
        };
        let mut values_mapper = ParallelFstValuesMapper::new(&mut mock_reader);

        let result = values_mapper
            .map_values_vec(&[(vec![], &meta)], None)
            .await
            .unwrap();
        assert_eq!(result[0].count_ones(), 0);

        let result = values_mapper
            .map_values_vec(&[(vec![value(1, 1)], &meta)], None)
            .await
            .unwrap();
        assert_eq!(
            result[0],
            Bitmap::from_lsb0_bytes(&[0b10101010], BitmapType::BitVec)
        );

        let result = values_mapper
            .map_values_vec(&[(vec![value(2, 1)], &meta)], None)
            .await
            .unwrap();
        assert_eq!(
            result[0],
            Bitmap::from_lsb0_bytes(&[0b01010101], BitmapType::BitVec)
        );

        let result = values_mapper
            .map_values_vec(&[(vec![value(1, 1), value(2, 1)], &meta)], None)
            .await
            .unwrap();
        assert_eq!(
            result[0],
            Bitmap::from_lsb0_bytes(&[0b11111111], BitmapType::BitVec)
        );

        let result = values_mapper
            .map_values_vec(&[(vec![value(2, 1), value(1, 1)], &meta)], None)
            .await
            .unwrap();
        assert_eq!(
            result[0],
            Bitmap::from_lsb0_bytes(&[0b11111111], BitmapType::BitVec)
        );

        let result = values_mapper
            .map_values_vec(
                &[(vec![value(2, 1)], &meta), (vec![value(1, 1)], &meta)],
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            result[0],
            Bitmap::from_lsb0_bytes(&[0b01010101], BitmapType::BitVec)
        );
        assert_eq!(
            result[1],
            Bitmap::from_lsb0_bytes(&[0b10101010], BitmapType::BitVec)
        );
        let result = values_mapper
            .map_values_vec(
                &[
                    (vec![value(2, 1), value(1, 1)], &meta),
                    (vec![value(1, 1)], &meta),
                ],
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            result[0],
            Bitmap::from_lsb0_bytes(&[0b11111111], BitmapType::BitVec)
        );
        assert_eq!(
            result[1],
            Bitmap::from_lsb0_bytes(&[0b10101010], BitmapType::BitVec)
        );
    }

    #[test]
    fn test_bitmap_ranges_preserve_boundaries_and_order() {
        let meta = InvertedIndexMeta {
            base_offset: BITMAP_READ_WINDOW - 3,
            ..Default::default()
        };
        let values = vec![
            value(0, 1),
            value(1, 2),
            value(3, 1), // Starts on the next page.
            value(6, 1), // Gap.
            value(4, 2), // Out of order.
            value(4, 2), // Duplicate.
            value(6, 0), // Empty bitmap.
        ];
        let ranges = bitmap_ranges(&[(values, &meta), (vec![value(6, 1)], &meta)]).unwrap();
        let page = BITMAP_READ_WINDOW;
        assert_eq!(
            ranges,
            vec![
                page - 3..page,
                page..page + 1,
                page + 3..page + 4,
                page + 1..page + 3,
                page + 1..page + 3,
                page + 3..page + 3,
                page + 3..page + 4,
            ]
        );
    }

    #[tokio::test]
    async fn test_map_adjacent_roaring_bitmaps() {
        let mut data = Vec::new();
        let mut values = Vec::new();
        for bits in [0b00001111, 0b00110000, 0b11000000] {
            let bitmap = Bitmap::from_lsb0_bytes(&[bits], BitmapType::Roaring);
            let offset = data.len();
            bitmap
                .serialize_into(BitmapType::Roaring, &mut data)
                .unwrap();
            values.push(value(offset as u32, (data.len() - offset) as u32));
        }
        let meta = InvertedIndexMeta {
            base_offset: 19,
            bitmap_type: BitmapType::Roaring.into(),
            ..Default::default()
        };
        let mut reader = MockInvertedIndexReader::new();
        reader
            .expect_read_vec()
            .once()
            .return_once(move |ranges, _| {
                assert_eq!(ranges.len(), 1);
                assert_eq!(ranges[0], 19..19 + data.len() as u64);
                Ok(vec![data.into()])
            });
        let mut mapper = ParallelFstValuesMapper::new(&mut reader);
        let result = mapper
            .map_values_vec(&[(values, &meta)], None)
            .await
            .unwrap();
        assert_eq!(result, vec![Bitmap::full_roaring(8)]);
    }

    #[tokio::test]
    async fn test_map_invalid_bitmap_data() {
        let meta = InvertedIndexMeta {
            bitmap_type: BitmapType::Roaring.into(),
            ..Default::default()
        };
        let mut reader = MockInvertedIndexReader::new();
        reader
            .expect_read_vec()
            .once()
            .return_once(|_, _| Ok(vec![Bytes::from_static(&[1])]));
        reader
            .expect_read_vec()
            .once()
            .return_once(|_, _| Ok(vec![Bytes::from_static(&[1, 2])]));
        let mut mapper = ParallelFstValuesMapper::new(&mut reader);
        let groups = [(vec![value(0, 1), value(1, 1)], &meta)];
        let result = mapper.map_values_vec(&groups, None).await;
        assert!(matches!(result, Err(Error::CommonIo { .. })));
        let result = mapper.map_values_vec(&groups, None).await;
        assert!(matches!(result, Err(Error::DecodeBitmap { .. })));
    }
}
