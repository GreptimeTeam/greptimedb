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

use std::mem::size_of;
use std::ops::Range;

use async_trait::async_trait;
use fst::Streamer;
use greptime_proto::v1::index::InvertedIndexMetas;
use snafu::{OptionExt, ResultExt, ensure};

use crate::inverted_index::format::FST_DIRECTORY;

use crate::bitmap::Bitmap;
use crate::inverted_index::error::{
    DecodeFstSnafu, IndexNotFoundSnafu, InvalidDictionarySnafu, Result,
};
use crate::inverted_index::format::reader::{InvertedIndexReadMetrics, InvertedIndexReader};
use crate::inverted_index::search::fst_apply::{
    BlockApplier, BlockSearch, IntersectionFstApplier, KeysFstApplier,
};
use crate::inverted_index::search::fst_values_mapper::ParallelFstValuesMapper;
use crate::inverted_index::search::index_apply::{
    ApplyOutput, IndexApplier, IndexNotFoundStrategy, SearchContext,
};
use crate::inverted_index::search::predicate::Predicate;

type IndexName = String;

struct BlockLookup<'a> {
    column: usize,
    search: BlockSearch<'a>,
    buffer: usize,
    slice: Range<usize>,
}

/// `PredicatesIndexApplier` contains a collection of `FstApplier`s, each associated with an index name,
/// to process and filter index data based on compiled predicates.
pub struct PredicatesIndexApplier {
    /// A list of `FstApplier`s, each associated with a specific index name
    /// (e.g. a tag field uses its column name as index name)
    fst_appliers: Vec<(IndexName, Box<dyn BlockApplier>)>,
}

#[async_trait]
impl IndexApplier for PredicatesIndexApplier {
    /// Applies all `FstApplier`s to the data in the inverted index reader, intersecting the individual
    /// bitmaps obtained for each index to result in a final set of indices.
    async fn apply<'a, 'b>(
        &self,
        context: SearchContext,
        reader: &mut (dyn InvertedIndexReader + 'a),
        metrics: Option<&'b mut InvertedIndexReadMetrics>,
    ) -> Result<ApplyOutput> {
        let mut metrics = metrics;
        let metadata = reader.metadata(metrics.as_deref_mut()).await?;
        let mut output = ApplyOutput {
            matched_segment_ids: Bitmap::new_bitvec(),
            total_row_count: metadata.total_row_count as _,
            segment_row_count: metadata.segment_row_count as _,
        };

        // TODO(zhongzc): optimize the order of applying to make it quicker to return empty.
        let mut appliers = Vec::with_capacity(self.fst_appliers.len());
        let mut fst_ranges = Vec::with_capacity(self.fst_appliers.len());

        for (name, fst_applier) in &self.fst_appliers {
            let Some(meta) = metadata.metas.get(name) else {
                match context.index_not_found_strategy {
                    IndexNotFoundStrategy::ReturnEmpty => {
                        return Ok(output);
                    }
                    IndexNotFoundStrategy::Ignore => {
                        continue;
                    }
                    IndexNotFoundStrategy::ThrowError => {
                        return IndexNotFoundSnafu { name }.fail();
                    }
                }
            };
            let fst_offset = meta.base_offset + meta.relative_fst_offset as u64;
            let fst_size = meta.fst_size as u64;
            appliers.push((fst_applier, meta));
            fst_ranges.push(fst_offset..fst_offset + fst_size);
        }

        if fst_ranges.is_empty() {
            output.matched_segment_ids = Self::bitmap_full_range(&metadata);
            return Ok(output);
        }

        let fsts = reader.fst_vec(&fst_ranges, metrics.as_deref_mut()).await?;
        let mut value_and_meta_vec = Vec::with_capacity(appliers.len());
        let mut reads: Vec<Range<u64>> = Vec::new();
        let mut searches = Vec::new();
        for (column, (fst, (applier, meta))) in fsts.into_iter().zip(&appliers).enumerate() {
            if fst.as_fst().fst_type() == 0 {
                value_and_meta_vec.push((applier.apply(&fst), *meta));
                continue;
            }
            ensure!(
                fst.as_fst().fst_type() == FST_DIRECTORY,
                InvalidDictionarySnafu {
                    reason: "unknown FST type"
                }
            );
            value_and_meta_vec.push((Vec::new(), *meta));
            let first_read = reads.len();
            visit_blocks(&fst, meta, |previous, upper, range| {
                let Some(search) = applier.select(previous, upper) else {
                    return;
                };
                // Assemble adjacent blocks once in the page cache, without reading gaps.
                if let Some(last) = reads[first_read..].last_mut()
                    && last.end == range.start
                {
                    last.end = range.end;
                } else {
                    reads.push(range.clone());
                }
                let buffer = reads.len() - 1;
                let base = reads[buffer].start;
                searches.push(BlockLookup {
                    column,
                    search,
                    buffer,
                    slice: (range.start - base) as usize..(range.end - base) as usize,
                });
            })?;
        }

        // Fetch selected blocks across all columns together. Keep one posting
        // group per column, even for a directory with no matching blocks.
        if !reads.is_empty() {
            let buffers = reader.read_vec(&reads, metrics.as_deref_mut()).await?;
            for lookup in searches {
                let data = buffers
                    .get(lookup.buffer)
                    .and_then(|bytes| bytes.get(lookup.slice))
                    .context(InvalidDictionarySnafu {
                        reason: "truncated FST block",
                    })?;
                let map = fst::Map::new(data).context(DecodeFstSnafu)?;
                let values = &mut value_and_meta_vec[lookup.column].0;
                match lookup.search {
                    BlockSearch::Keys(keys) => {
                        values.extend(keys.iter().filter_map(|key| map.get(key)))
                    }
                    BlockSearch::Scan(applier) => values.extend(applier.scan(&map)),
                }
            }
        }

        let mut mapper = ParallelFstValuesMapper::new(reader);
        let bm_vec = mapper.map_values_vec(&value_and_meta_vec, metrics).await?;

        let mut iter = bm_vec.into_iter();
        let mut bitmap = iter.next().unwrap(); // SAFETY: `fst_ranges` is not empty
        for bm in iter {
            bitmap.intersect(bm);
            if bitmap.count_ones() == 0 {
                break;
            }
        }

        output.matched_segment_ids = bitmap;
        Ok(output)
    }

    /// Returns the memory usage of the applier.
    fn memory_usage(&self) -> usize {
        let mut size =
            self.fst_appliers.capacity() * size_of::<(IndexName, Box<dyn BlockApplier>)>();
        for (name, fst_applier) in &self.fst_appliers {
            size += name.capacity();
            size += fst_applier.memory_usage();
        }
        size
    }
}

fn visit_blocks(
    directory: &crate::inverted_index::FstMap,
    meta: &greptime_proto::v1::index::InvertedIndexMeta,
    mut visit: impl FnMut(Option<&[u8]>, &[u8], Range<u64>),
) -> Result<()> {
    directory.as_fst().verify().context(DecodeFstSnafu)?;
    let mut stream = directory.stream();
    let mut previous = Vec::new();
    let root = u64::from(meta.relative_fst_offset);
    let first_block = root + u64::from(meta.fst_size);
    let null_end = u64::from(meta.relative_null_bitmap_offset) + u64::from(meta.null_bitmap_size);
    ensure!(
        root >= null_end
            && first_block < meta.inverted_index_size
            && meta
                .base_offset
                .checked_add(meta.inverted_index_size)
                .is_some(),
        InvalidDictionarySnafu {
            reason: "directory outside column"
        }
    );
    let base = meta.base_offset + first_block;
    let limit = meta.inverted_index_size - first_block;
    let mut start = 0;
    while let Some((upper, end)) = stream.next() {
        ensure!(
            start < end && end <= limit,
            InvalidDictionarySnafu {
                reason: "invalid FST block extent"
            }
        );
        visit(
            (start != 0).then_some(previous.as_slice()),
            upper,
            base + start..base + end,
        );
        previous.clear();
        previous.extend_from_slice(upper);
        start = end;
    }
    ensure!(
        start == limit,
        InvalidDictionarySnafu {
            reason: "incomplete FST directory"
        }
    );
    Ok(())
}

impl PredicatesIndexApplier {
    /// Constructs an instance of `PredicatesIndexApplier` based on a list of tag predicates.
    /// Chooses an appropriate `FstApplier` for each index name based on the nature of its predicates.
    pub fn try_from(mut predicates: Vec<(IndexName, Vec<Predicate>)>) -> Result<Self> {
        let mut fst_appliers = Vec::with_capacity(predicates.len());

        // InList predicates are applied first to benefit from higher selectivity.
        let in_list_index =
            crate::inverted_index::search::partition_in_place(&mut predicates, |(_, ps)| {
                ps.iter().any(|p| matches!(p, Predicate::InList(_)))
            });
        let mut iter = predicates.into_iter();
        for _ in 0..in_list_index {
            let (column_name, predicates) = iter.next().unwrap();
            let fst_applier = Box::new(KeysFstApplier::try_from(predicates)?) as _;
            fst_appliers.push((column_name, fst_applier));
        }

        for (column_name, predicates) in iter {
            if predicates.is_empty() {
                continue;
            }
            let fst_applier = Box::new(IntersectionFstApplier::try_from(predicates)?) as _;
            fst_appliers.push((column_name, fst_applier));
        }

        Ok(PredicatesIndexApplier { fst_appliers })
    }

    /// Creates a `Bitmap` representing the full range of data in the index for initial scanning.
    fn bitmap_full_range(metadata: &InvertedIndexMetas) -> Bitmap {
        let total_count = metadata.total_row_count;
        let segment_count = metadata.segment_row_count;
        let len = total_count.div_ceil(segment_count);
        Bitmap::full_bitvec(len as _)
    }
}

impl TryFrom<Vec<(String, Vec<Predicate>)>> for PredicatesIndexApplier {
    type Error = crate::inverted_index::error::Error;
    fn try_from(predicates: Vec<(String, Vec<Predicate>)>) -> Result<Self> {
        Self::try_from(predicates)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;

    use greptime_proto::v1::index::{BitmapType, InvertedIndexMeta};

    use super::*;
    use crate::bitmap::Bitmap;
    use crate::inverted_index::FstMap;
    use crate::inverted_index::error::Error;
    use crate::inverted_index::format::reader::MockInvertedIndexReader;
    use crate::inverted_index::search::fst_apply::MockFstApplier;

    #[test]
    fn test_directory_uses_u64_block_ends() {
        let end = 1u64 << 32;
        let directory = FstMap::from_iter([("a", end), ("b", end + 100)]).unwrap();
        let meta = InvertedIndexMeta {
            base_offset: 100,
            relative_fst_offset: 20,
            fst_size: 80,
            inverted_index_size: 100 + end + 100,
            ..Default::default()
        };
        let mut ranges = Vec::new();
        visit_blocks(&directory, &meta, |_, _, range| ranges.push(range)).unwrap();
        assert_eq!(ranges, [200..200 + end, 200 + end..300 + end]);
    }

    fn s(s: &'static str) -> String {
        s.to_owned()
    }

    fn mock_metas(tags: impl IntoIterator<Item = (&'static str, u32)>) -> Arc<InvertedIndexMetas> {
        let mut metas = InvertedIndexMetas {
            total_row_count: 8,
            segment_row_count: 1,
            ..Default::default()
        };
        for (tag, idx) in tags.into_iter() {
            let meta = InvertedIndexMeta {
                name: s(tag),
                relative_fst_offset: idx,
                bitmap_type: BitmapType::Roaring.into(),
                ..Default::default()
            };
            metas.metas.insert(s(tag), meta);
        }
        Arc::new(metas)
    }

    fn key_fst_applier(value: &'static str) -> Box<dyn BlockApplier> {
        let mut mock_fst_applier = MockFstApplier::new();
        mock_fst_applier
            .expect_apply()
            .returning(move |fst| fst.get(value).into_iter().collect());
        Box::new(mock_fst_applier)
    }

    fn fst_value(offset: u32, size: u32) -> u64 {
        bytemuck::cast::<_, u64>([offset, size])
    }

    #[tokio::test]
    async fn test_index_applier_apply_get_key() {
        // An index applier that point-gets "tag-0_value-0" on tag "tag-0"
        let applier = PredicatesIndexApplier {
            fst_appliers: vec![(s("tag-0"), key_fst_applier("tag-0_value-0"))],
        };

        // An index reader with a single tag "tag-0" and a corresponding value "tag-0_value-0"
        let mut mock_reader = MockInvertedIndexReader::new();
        mock_reader
            .expect_metadata()
            .returning(|_| Ok(mock_metas([("tag-0", 0)])));
        mock_reader.expect_fst_vec().returning(|_ranges, _metrics| {
            Ok(vec![
                FstMap::from_iter([(b"tag-0_value-0", fst_value(2, 1))]).unwrap(),
            ])
        });

        mock_reader
            .expect_bitmap_deque()
            .returning(|arg, _metrics| {
                assert_eq!(arg.len(), 1);
                let range = &arg[0].0;
                let bitmap_type = arg[0].1;
                assert_eq!(*range, 2..3);
                assert_eq!(bitmap_type, BitmapType::Roaring);
                Ok(VecDeque::from([Bitmap::from_lsb0_bytes(
                    &[0b10101010],
                    bitmap_type,
                )]))
            });
        let output = applier
            .apply(SearchContext::default(), &mut mock_reader, None)
            .await
            .unwrap();
        assert_eq!(
            output.matched_segment_ids,
            Bitmap::from_lsb0_bytes(&[0b10101010], BitmapType::Roaring)
        );

        // An index reader with a single tag "tag-0" but without value "tag-0_value-0"
        let mut mock_reader = MockInvertedIndexReader::new();
        mock_reader
            .expect_metadata()
            .returning(|_| Ok(mock_metas([("tag-0", 0)])));
        mock_reader.expect_fst_vec().returning(|_range, _metrics| {
            Ok(vec![
                FstMap::from_iter([(b"tag-0_value-1", fst_value(2, 1))]).unwrap(),
            ])
        });
        let output = applier
            .apply(SearchContext::default(), &mut mock_reader, None)
            .await
            .unwrap();
        assert_eq!(output.matched_segment_ids.count_ones(), 0);
    }

    #[tokio::test]
    async fn test_index_applier_apply_intersection_with_two_tags() {
        // An index applier that intersects "tag-0_value-0" on tag "tag-0" and "tag-1_value-a" on tag "tag-1"
        let applier = PredicatesIndexApplier {
            fst_appliers: vec![
                (s("tag-0"), key_fst_applier("tag-0_value-0")),
                (s("tag-1"), key_fst_applier("tag-1_value-a")),
            ],
        };

        // An index reader with two tags "tag-0" and "tag-1" and respective values "tag-0_value-0" and "tag-1_value-a"
        let mut mock_reader = MockInvertedIndexReader::new();
        mock_reader
            .expect_metadata()
            .returning(|_| Ok(mock_metas([("tag-0", 0), ("tag-1", 1)])));
        mock_reader.expect_fst_vec().returning(|ranges, _metrics| {
            let mut output = vec![];
            for range in ranges {
                match range.start {
                    0 => output
                        .push(FstMap::from_iter([(b"tag-0_value-0", fst_value(1, 1))]).unwrap()),
                    1 => output
                        .push(FstMap::from_iter([(b"tag-1_value-a", fst_value(2, 1))]).unwrap()),
                    _ => unreachable!(),
                }
            }
            Ok(output)
        });
        mock_reader
            .expect_bitmap_deque()
            .returning(|ranges, _metrics| {
                let mut output = VecDeque::new();
                for (range, bitmap_type) in ranges {
                    let offset = range.start;
                    let size = range.end - range.start;
                    match (offset, size, bitmap_type) {
                        (1, 1, BitmapType::Roaring) => {
                            output.push_back(Bitmap::from_lsb0_bytes(&[0b10101010], *bitmap_type))
                        }
                        (2, 1, BitmapType::Roaring) => {
                            output.push_back(Bitmap::from_lsb0_bytes(&[0b11011011], *bitmap_type))
                        }
                        _ => unreachable!(),
                    }
                }

                Ok(output)
            });

        let output = applier
            .apply(SearchContext::default(), &mut mock_reader, None)
            .await
            .unwrap();
        assert_eq!(
            output.matched_segment_ids,
            Bitmap::from_lsb0_bytes(&[0b10001010], BitmapType::Roaring)
        );
    }

    #[tokio::test]
    async fn test_index_applier_without_predicates() {
        let applier = PredicatesIndexApplier {
            fst_appliers: vec![],
        };

        let mut mock_reader: MockInvertedIndexReader = MockInvertedIndexReader::new();
        mock_reader
            .expect_metadata()
            .returning(|_| Ok(mock_metas([("tag-0", 0)])));

        let output = applier
            .apply(SearchContext::default(), &mut mock_reader, None)
            .await
            .unwrap();
        assert_eq!(output.matched_segment_ids, Bitmap::full_bitvec(8)); // full range to scan
    }

    #[tokio::test]
    async fn test_index_applier_with_empty_index() {
        let mut mock_reader = MockInvertedIndexReader::new();
        mock_reader.expect_metadata().returning(move |_| {
            Ok(Arc::new(InvertedIndexMetas {
                total_row_count: 0, // No rows
                segment_row_count: 1,
                ..Default::default()
            }))
        });

        let mut mock_fst_applier = MockFstApplier::new();
        mock_fst_applier.expect_apply().never();

        let applier = PredicatesIndexApplier {
            fst_appliers: vec![(s("tag-0"), Box::new(mock_fst_applier))],
        };

        let output = applier
            .apply(SearchContext::default(), &mut mock_reader, None)
            .await
            .unwrap();
        assert!(output.matched_segment_ids.is_empty());
    }

    #[tokio::test]
    async fn test_index_applier_with_nonexistent_index() {
        let mut mock_reader = MockInvertedIndexReader::new();
        mock_reader
            .expect_metadata()
            .returning(|_| Ok(mock_metas(vec![])));

        let mut mock_fst_applier = MockFstApplier::new();
        mock_fst_applier.expect_apply().never();

        let applier = PredicatesIndexApplier {
            fst_appliers: vec![(s("tag-0"), Box::new(mock_fst_applier))],
        };

        let result = applier
            .apply(
                SearchContext {
                    index_not_found_strategy: IndexNotFoundStrategy::ThrowError,
                },
                &mut mock_reader,
                None,
            )
            .await;
        assert!(matches!(result, Err(Error::IndexNotFound { .. })));

        let output = applier
            .apply(
                SearchContext {
                    index_not_found_strategy: IndexNotFoundStrategy::ReturnEmpty,
                },
                &mut mock_reader,
                None,
            )
            .await
            .unwrap();
        assert!(output.matched_segment_ids.is_empty());

        let output = applier
            .apply(
                SearchContext {
                    index_not_found_strategy: IndexNotFoundStrategy::Ignore,
                },
                &mut mock_reader,
                None,
            )
            .await
            .unwrap();
        assert_eq!(output.matched_segment_ids, Bitmap::full_bitvec(8));
    }

    #[test]
    fn test_index_applier_memory_usage() {
        let mut mock_fst_applier = MockFstApplier::new();
        mock_fst_applier.expect_memory_usage().returning(|| 100);

        let applier = PredicatesIndexApplier {
            fst_appliers: vec![(s("tag-0"), Box::new(mock_fst_applier))],
        };

        assert_eq!(
            applier.memory_usage(),
            size_of::<(IndexName, Box<dyn BlockApplier>)>() + 5 + 100
        );
    }
}
