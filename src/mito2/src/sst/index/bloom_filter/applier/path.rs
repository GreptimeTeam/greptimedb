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

//! Applies the JSON path index of one SST.
//!
//! This index stores postings, not Bloom filters. Its per-column Puffin blob is named by
//! [`crate::sst::index::json_path::blob_key`]. The index result cache shares a validated
//! directory across predicates on the same column and file generation. A miss reads
//! the blob once for all leaves of the column. Postings produce candidate ranges
//! at the configured granularity. Every step fails open: a missing or untrusted directory or posting keeps
//! the rows the leaf started with.

use std::collections::{BTreeMap, BTreeSet};
use std::iter::once;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use api::v1::SemanticType;
use bytes::Bytes;
use common_base::range_read::RangeReader;
use common_query::json_get::JsonPathSegment;
use common_telemetry::warn;
use datatypes::arrow::datatypes::Schema;
use datatypes::extension::json::Json2PhysicalLayout;
use index::json_path::{Edge, OwnedDirectory};
use parquet::schema::types::SchemaDescriptor;
use puffin::puffin_manager::PuffinManager;
use snafu::ResultExt;
use store_api::metadata::RegionMetadata;
use store_api::storage::ColumnId;

use crate::cache::index::result_cache::{IndexResultCache, PathDirectoryKey};
use crate::error::{MetadataSnafu, Result};
use crate::metrics::INDEX_APPLY_ELAPSED;
use crate::sst::file::RegionIndexId;
use crate::sst::index::TYPE_BLOOM_FILTER_INDEX;
use crate::sst::index::bloom_filter::applier::{
    BloomFilterIndexApplier, BloomFilterIndexApplyMetrics,
};
use crate::sst::index::json_path::{MAX_WHOLE_BLOB_BYTES, PathCondition, blob_key};
use crate::sst::parquet::read_columns::json_path_in_remainder_only;

type GroupRanges = Vec<(usize, Vec<Range<usize>>)>;

impl BloomFilterIndexApplier {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn apply_paths(
        &self,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
        sst_metadata: &RegionMetadata,
        parquet_schema: &SchemaDescriptor,
        arrow_schema: &Schema,
        indexed_columns: &[ColumnId],
        row_groups: impl Iterator<Item = (usize, bool)>,
        cache: Option<&IndexResultCache>,
        mut metrics: Option<&mut BloomFilterIndexApplyMetrics>,
    ) -> Option<GroupRanges> {
        let condition = self.path_condition.as_ref()?;
        let apply_start = Instant::now();
        let mut groups = Vec::new();
        let mut start: usize = 0;
        for (id, (len, search)) in row_groups.enumerate() {
            let end = start.checked_add(len)?;
            if search {
                groups.push((id, once(start..end).collect()));
            }
            start = end;
        }
        let total_rows = u64::try_from(start).ok()?;

        let mut targets = BTreeSet::new();
        self.collect_path_columns(
            condition,
            sst_metadata,
            parquet_schema,
            arrow_schema,
            indexed_columns,
            &mut targets,
        );
        let mut directories = BTreeMap::new();
        for column in targets {
            let key = cache.map(|_| {
                Arc::new(PathDirectoryKey {
                    file: self.remote_puffin_manager.file_key(&file_id),
                    column,
                    rows: total_rows,
                })
            });
            if let (Some(cache), Some(key)) = (cache, &key)
                && let Some(directory) = cache.path_directory(key).await
            {
                directories.insert(column, directory);
                continue;
            }
            match self
                .path_blob(file_id, file_size_hint, column, metrics.as_deref_mut())
                .await
            {
                Ok(Some(bytes)) => {
                    let Some(directory) = OwnedDirectory::parse(bytes, column, total_rows) else {
                        continue;
                    };
                    let directory = Arc::new(directory);
                    if let (Some(cache), Some(key)) = (cache, key) {
                        cache.put_path_directory(key, directory.clone()).await;
                    }
                    directories.insert(column, directory);
                }
                Ok(None) => {}
                Err(error) => {
                    warn!(error; "Failed to read the JSON path index, retaining the leaf's rows")
                }
            }
        }

        // Every leaf searches the same universe. Combine only after reading all leaves,
        // so an unavailable branch is the universe rather than an empty set.
        let mut stack = vec![(condition, false)];
        let mut results = Vec::new();
        while let Some((node, expanded)) = stack.pop() {
            match node {
                PathCondition::Path {
                    column, segments, ..
                } => {
                    let mut found = groups.clone();
                    if let Some(column_id) = self.path_column(
                        column,
                        segments,
                        sst_metadata,
                        parquet_schema,
                        arrow_schema,
                        indexed_columns,
                    ) {
                        let hits = directories.get(&column_id).and_then(|directory| {
                            directory.as_directory().lookup(&edges(segments))
                        });
                        if let Some(hits) = hits
                            && valid_hits(&hits, total_rows)
                        {
                            narrow_groups(&mut found, &hits);
                        }
                    }
                    results.push(found);
                }
                PathCondition::And(children) | PathCondition::Or(children) if !expanded => {
                    stack.push((node, true));
                    stack.extend(children.iter().rev().map(|child| (child, false)));
                }
                PathCondition::And(children) | PathCondition::Or(children) => {
                    let begin = results.len().checked_sub(children.len())?;
                    let mut child_results = results.split_off(begin).into_iter();
                    let mut combined = child_results.next().unwrap_or_else(|| groups.clone());
                    for other in child_results {
                        combine_groups(&mut combined, other, matches!(node, PathCondition::And(_)));
                    }
                    results.push(combined);
                }
            }
        }
        let mut output = results.pop()?;
        for ((_, ranges), (_, input)) in output.iter_mut().zip(&groups) {
            let offset = input[0].start;
            for range in ranges {
                range.start -= offset;
                range.end -= offset;
            }
        }
        let elapsed = apply_start.elapsed();
        INDEX_APPLY_ELAPSED
            .with_label_values(&[TYPE_BLOOM_FILTER_INDEX])
            .observe(elapsed.as_secs_f64());
        if let Some(metrics) = metrics {
            metrics.apply_elapsed += elapsed;
        }
        Some(output)
    }

    /// Collects the columns whose index can answer at least one leaf of `condition`.
    fn collect_path_columns(
        &self,
        condition: &PathCondition,
        sst_metadata: &RegionMetadata,
        parquet_schema: &SchemaDescriptor,
        arrow_schema: &Schema,
        indexed_columns: &[ColumnId],
        columns: &mut BTreeSet<ColumnId>,
    ) {
        let mut stack = vec![condition];
        while let Some(node) = stack.pop() {
            match node {
                PathCondition::Path {
                    column, segments, ..
                } => {
                    if let Some(column_id) = self.path_column(
                        column,
                        segments,
                        sst_metadata,
                        parquet_schema,
                        arrow_schema,
                        indexed_columns,
                    ) {
                        columns.insert(column_id);
                    }
                }
                PathCondition::And(children) | PathCondition::Or(children) => {
                    stack.extend(children.iter());
                }
            }
        }
    }

    /// Returns the column `column` names when its index can answer `segments` for this SST.
    ///
    /// The index covers the remainder of a version 2 JSON column only, so a column that
    /// materializes one of the segments is left to the materialized field and its own
    /// index.
    fn path_column(
        &self,
        column: &str,
        segments: &[JsonPathSegment],
        sst_metadata: &RegionMetadata,
        parquet_schema: &SchemaDescriptor,
        arrow_schema: &Schema,
        indexed_columns: &[ColumnId],
    ) -> Option<ColumnId> {
        let id = self.path_columns.get(column)?;
        let sst_column = sst_metadata.column_by_id(*id)?;
        (sst_column.column_schema.name == column
            && sst_column.semantic_type == SemanticType::Field
            && sst_column.column_schema.data_type.is_json2()
            && indexed_columns.contains(id)
            && arrow_schema
                .field_with_name(column)
                .ok()
                .is_some_and(|field| {
                    Json2PhysicalLayout::try_from_root(field)
                        .is_ok_and(|layout| layout.is_version_2())
                })
            && json_path_in_remainder_only(parquet_schema, column, segments))
        .then_some(*id)
    }

    /// Reads the whole path index blob of `column_id`.
    ///
    /// Returns `None` when the SST holds no blob this reader trusts, which leaves the
    /// caller every row.
    async fn path_blob(
        &self,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
        column_id: ColumnId,
        mut metrics: Option<&mut BloomFilterIndexApplyMetrics>,
    ) -> Result<Option<Bytes>> {
        let Some((_, blob)) = self
            .blob_reader_by_name(
                file_id,
                &blob_key(column_id),
                file_size_hint,
                metrics.as_deref_mut(),
            )
            .await?
        else {
            return Ok(None);
        };
        let size = blob.metadata().await.context(MetadataSnafu)?.content_length;
        if size == 0 || size > MAX_WHOLE_BLOB_BYTES {
            return Ok(None);
        }
        let began = Instant::now();
        let bytes = blob.read(0..size).await.context(MetadataSnafu)?;
        if u64::try_from(bytes.len()).ok() != Some(size) {
            return Ok(None);
        }
        if let Some(metrics) = metrics {
            metrics.blob_read_bytes += size;
            metrics.read_metrics.total_ranges += 1;
            metrics.read_metrics.total_bytes += size;
            metrics.read_metrics.fetch_elapsed += began.elapsed();
        }
        Ok(Some(bytes))
    }
}

fn edges(segments: &[JsonPathSegment]) -> Vec<Edge<'_>> {
    segments
        .iter()
        .map(|segment| match segment {
            JsonPathSegment::Key(key) => Edge::Field(key.as_str()),
            JsonPathSegment::Array => Edge::ArrayElement,
        })
        .collect()
}

/// Whether `hits` is the sorted, disjoint answer a directory must give within `total_rows`.
///
/// Anything else leaves the leaf every row, as an unreadable answer would.
pub(super) fn valid_hits(hits: &[Range<u64>], total_rows: u64) -> bool {
    let mut previous = 0;
    for hit in hits {
        if hit.start < previous || hit.start >= hit.end || hit.end > total_rows {
            return false;
        }
        previous = hit.end;
    }
    true
}

/// Keeps only the rows of `output` that some range of `hits` covers.
///
/// `hits` must be sorted, disjoint and within the file and `output` ordered, as
/// `apply_paths` provides them. One forward pass over `hits` serves every group, and a hit
/// reaching into a later group stays available to it.
pub(super) fn narrow_groups(output: &mut GroupRanges, hits: &[Range<u64>]) {
    if hits
        .iter()
        .any(|hit| usize::try_from(hit.start).is_err() || usize::try_from(hit.end).is_err())
    {
        return;
    }
    let mut next = 0;
    for (_, ranges) in output.iter_mut() {
        let mut narrowed = Vec::new();
        for range in ranges.iter() {
            let (start, end) = (range.start as u64, range.end as u64);
            while next < hits.len() && hits[next].end <= start {
                next += 1;
            }
            let mut hit = next;
            while hit < hits.len() && hits[hit].start < end {
                let (from, to) = (start.max(hits[hit].start), end.min(hits[hit].end));
                if from < to {
                    narrowed.push(from as usize..to as usize);
                }
                hit += 1;
            }
        }
        *ranges = narrowed;
    }
}

pub(super) fn combine_groups(left: &mut GroupRanges, right: GroupRanges, and: bool) {
    for ((left_id, left_ranges), (right_id, right_ranges)) in left.iter_mut().zip(right) {
        debug_assert_eq!(*left_id, right_id);
        *left_ranges = if and {
            let mut result = Vec::new();
            let (mut i, mut j) = (0, 0);
            while i < left_ranges.len() && j < right_ranges.len() {
                let left = &left_ranges[i];
                let right = &right_ranges[j];
                let start = left.start.max(right.start);
                let end = left.end.min(right.end);
                if start < end {
                    result.push(start..end);
                }
                if left.end < right.end { i += 1 } else { j += 1 }
            }
            result
        } else {
            let mut ranges = std::mem::take(left_ranges);
            ranges.extend(right_ranges);
            ranges.sort_unstable_by_key(|range| range.start);
            let mut result: Vec<Range<usize>> = Vec::new();
            for range in ranges {
                if let Some(last) = result.last_mut()
                    && range.start <= last.end
                {
                    last.end = last.end.max(range.end);
                } else {
                    result.push(range);
                }
            }
            result
        };
    }
}
