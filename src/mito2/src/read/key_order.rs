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

//! Orders the ranges of a bulk scan of a physical metric region by primary key.

use std::collections::HashMap;

use bytes::Bytes;
use datatypes::arrow::array::AsArray;
use datatypes::arrow::datatypes::UInt32Type;
use datatypes::arrow::record_batch::RecordBatch;
use futures::{FutureExt, StreamExt, TryStreamExt};
use mito_codec::row_converter::SparsePrimaryKeyCodec;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;
use store_api::codec::PrimaryKeyEncoding;

use crate::error::Result;
use crate::read::range::{RangeMeta, RowGroupIndex};
use crate::read::scan_region::ScanInput;
use crate::sst::parquet::flat_format::primary_key_column_index;
use crate::sst::parquet::metadata::primary_key_leaf_index;

/// Files whose footers are read at the same time.
const FOOTER_CONCURRENCY: usize = 16;

/// Ranges of a sequential scan in the order of their smallest primary keys.
pub(crate) struct KeyOrderedRanges {
    pub(crate) ranges: Vec<RangeMeta>,
    /// Lower bound of the table ids in each range.
    pub(crate) first_tables: Vec<u32>,
}

impl KeyOrderedRanges {
    /// Orders the ranges of `input` by the statistics in the file footers, which the
    /// scan reads anyway. Returns `None` if keys do not start with a table id, or if a
    /// footer has no statistics of them.
    pub(crate) async fn try_new(input: &ScanInput) -> Result<Option<Self>> {
        if input.region_metadata().primary_key_encoding != PrimaryKeyEncoding::Sparse {
            return Ok(None);
        }
        let readers = input.files.iter().map(|file| {
            let reader = input.access_layer.read_sst(file.clone());
            reader.cache(input.cache_strategy.clone())
        });
        let readers = readers.collect::<Vec<_>>();
        let footers: Vec<_> = futures::stream::iter(readers)
            .map(|reader| {
                let footer = async move {
                    let meta = reader.read_statistics().await?;
                    Ok::<_, crate::error::Error>(first_keys(&meta.parquet_metadata()))
                };
                footer.boxed()
            })
            .buffered(FOOTER_CONCURRENCY)
            .try_collect()
            .await?;
        let mut files = HashMap::with_capacity(footers.len());
        for (index, keys) in footers.into_iter().enumerate() {
            let Some(keys) = keys else {
                return Ok(None);
            };
            files.insert(input.num_memtables() + index, keys);
        }
        Ok(Self::order(RangeMeta::seq_scan_ranges(input), &files))
    }

    fn order(ranges: Vec<RangeMeta>, files: &HashMap<usize, Vec<Bytes>>) -> Option<Self> {
        let codec = SparsePrimaryKeyCodec::schemaless();
        let mut keyed = Vec::with_capacity(ranges.len());
        for range in ranges {
            let keys = range.row_group_indices.iter();
            let key = keys.map(|index| first_key(index, files)).min().flatten();
            let table = match &key {
                Some(key) => codec.decode_ids(key).ok()?.0,
                None => 0,
            };
            keyed.push((key, table, range));
        }
        keyed.sort_by(|(a, _, _), (b, _, _)| a.cmp(b));
        let (first_tables, ranges) = keyed
            .into_iter()
            .map(|(_, table, range)| (table, range))
            .unzip();
        Some(Self {
            ranges,
            first_tables,
        })
    }
}

/// Returns the smallest key of each row group.
fn first_keys(metadata: &ParquetMetaData) -> Option<Vec<Bytes>> {
    let column = primary_key_leaf_index(metadata.file_metadata().schema_descr())?;
    metadata
        .row_groups()
        .iter()
        .map(|row_group| match row_group.column(column).statistics()? {
            // A truncated minimum is still a lower bound.
            Statistics::ByteArray(stats) => stats.min_bytes_opt().map(Bytes::copy_from_slice),
            _ => None,
        })
        .collect()
}

/// Returns the smallest key behind `index`, or `None` for rows whose keys are unknown,
/// such as the ones in memtables.
fn first_key(index: &RowGroupIndex, files: &HashMap<usize, Vec<Bytes>>) -> Option<Bytes> {
    let keys = files.get(&index.index)?;
    // Negative indices stand for all row groups of a file.
    keys.get(index.row_group_index.max(0) as usize).cloned()
}

/// Returns the table of the last row of a flat batch with sparse primary keys.
pub(crate) fn last_table(batch: &RecordBatch) -> Option<u32> {
    let keys = batch
        .column(primary_key_column_index(batch.num_columns()))
        .as_dictionary_opt::<UInt32Type>()?;
    let key = keys.key(keys.len().checked_sub(1)?)?;
    let key = keys.values().as_binary_opt::<i32>()?.value(key);
    let (table, _) = SparsePrimaryKeyCodec::schemaless().decode_ids(key).ok()?;
    Some(table)
}

#[cfg(test)]
mod tests {
    use common_time::Timestamp;
    use smallvec::smallvec;

    use super::*;

    fn key(table: u32, tsid: u64) -> Bytes {
        let mut key = Vec::new();
        let codec = SparsePrimaryKeyCodec::schemaless();
        codec.encode_internal(table, tsid, &mut key).unwrap();
        key.into()
    }

    /// Returns a range of row groups, which are given by source and position.
    fn range(row_groups: &[(usize, i64)]) -> RangeMeta {
        let time = Timestamp::new_millisecond(0);
        let indices = row_groups.iter().map(|(index, row_group)| RowGroupIndex {
            index: *index,
            row_group_index: *row_group,
        });
        RangeMeta {
            time_range: (time, time),
            indices: smallvec![],
            row_group_indices: indices.collect(),
            num_rows: 1,
            num_rows_unknown: false,
        }
    }

    #[test]
    fn ranges_are_ordered_by_their_smallest_key() {
        // Source 0 is a memtable.
        let files = HashMap::from([
            (1, vec![key(5, 1), key(9, 1)]),
            (2, vec![key(5, 0), key(7, 3)]),
        ]);
        let ranges = [
            range(&[(1, 1)]),
            range(&[(2, 1), (1, 0)]),
            range(&[(2, 1)]),
            range(&[(2, -1)]),
            range(&[(1, 1), (0, -1)]),
        ];
        let order = KeyOrderedRanges::order(ranges.to_vec(), &files).unwrap();
        // The keys of a memtable are unknown, so it may have any table.
        assert_eq!(order.first_tables, [0, 5, 5, 7, 9]);
        let expected = [4, 3, 1, 2, 0].map(|index| ranges[index].clone());
        assert_eq!(order.ranges, expected);
    }

    #[test]
    fn keys_without_a_table_are_not_ordered() {
        let files = HashMap::from([(0, vec![Bytes::from_static(b"key")])]);
        assert!(KeyOrderedRanges::order(vec![range(&[(0, 0)])], &files).is_none());
    }
}
