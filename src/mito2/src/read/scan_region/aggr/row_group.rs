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

//! Refines a metadata count using only decoded footers of the residual SSTs.
//! A group cannot shadow or be shadowed by a row in another file if their
//! inclusive time or key intervals are disjoint. Within its own file the
//! trusted writer marker already establishes uniqueness across group edges.

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use common_time::Timestamp;
use parquet::file::metadata::{PageIndexPolicy, RowGroupMetaData};
use parquet::file::statistics::Statistics;
use store_api::codec::PrimaryKeyEncoding;
use store_api::region_engine::MetadataAggrStats;

use crate::cache::CachedSstMeta;
use crate::read::scan_region::ScanInput;
use crate::read::scan_region::aggr::{
    CountedFileGroups, CountedGroups, DiscreteTimeWindow, StatisticsSplitPlan, bounds_match,
};
use crate::region::options::MergeMode;
use crate::sst::file::FileHandle;
use crate::sst::parquet::metadata::{
    has_deduped_sst_marker, has_only_puts, primary_key_leaf_index, time_index_leaf_and_unit,
};

// At most 512 * 31 group/file comparisons. Bound key processing separately
// since a small number of groups can still have very long encoded keys.
const MAX_FILES: usize = 32;
const MAX_GROUPS: u64 = 512;
const MAX_KEY_BYTES: usize = 1024 * 1024;

/// Tries to add independent groups to the verified whole-file contribution.
/// No caller state changes until all the residual evidence has been checked.
pub(crate) async fn refine(
    input: &ScanInput,
    window: DiscreteTimeWindow,
    indices: &[usize],
    whole_rows: usize,
) -> Option<StatisticsSplitPlan> {
    let region = input.region_metadata();
    if input.append_mode
        || input.merge_mode != MergeMode::LastRow
        || !input.filter_deleted
        || input.distribution.is_some()
        || !input.memtables.is_empty()
        || input.region_partition_expr.is_some()
        || region.primary_key_encoding != PrimaryKeyEncoding::Dense
        || region.primary_key.is_empty()
        || window.is_empty()
    {
        return None;
    }
    let range = input.time_range.as_ref()?;
    check_manifest(input, indices)?;
    let mut pinned = Vec::with_capacity(indices.len());
    for &index in indices {
        pinned.push(PinnedFile::new(input, index).await?);
    }
    check_key_budget(&pinned, MAX_KEY_BYTES)?;
    let bounds = pinned
        .iter()
        .map(|file| file.bounds(input))
        .collect::<Option<Vec<_>>>()?;

    let mut exact = whole_rows;
    let mut remaining = Vec::new();
    let mut counted_groups = CountedGroups::new();
    for (owner, file) in pinned.iter().enumerate() {
        let before = exact;
        let mut rows = 0_usize;
        let footer = file.sst.parquet_metadata();
        let mut remaining_rows = Vec::with_capacity(footer.num_row_groups());
        for (ordinal, group) in footer.row_groups().iter().enumerate() {
            let n = usize::try_from(group.num_rows()).ok()?;
            if n == 0 {
                return None;
            }
            rows = rows.checked_add(n)?;
            remaining_rows.push(n);

            // A delete or a partially covered group still contributes to the
            // bounds used to rule out overlap with groups in other files.
            let key = file.group_keys(input, group)?;
            // The scan range alone can be wider than the exact predicate.
            let (start, end) = file.group_time(group)?;
            if i128::from(start.value()) < window.low
                || i128::from(end.value()) > window.high
                || !range.contains(&start)
                || !range.contains(&end)
                || !has_only_puts(std::slice::from_ref(group))
            {
                continue;
            }
            let candidate = Bounds {
                time: (start, end),
                key,
            };
            if bounds
                .iter()
                .enumerate()
                .all(|(other, extent)| owner == other || !candidate.overlaps(extent))
            {
                exact = exact.checked_add(n)?;
                remaining_rows[ordinal] = 0;
            }
        }
        if rows != file.handle.num_rows() {
            return None;
        }
        let counted = exact - before;
        if counted != rows {
            remaining.push(file.index);
            if counted > 0 {
                counted_groups.insert(
                    file.handle.file_id(),
                    CountedFileGroups {
                        num_rows: counted,
                        remaining_rows: remaining_rows.into(),
                    },
                );
            }
        }
    }

    // Keep whole-scan folding on its original path.
    if whole_rows == exact || remaining.is_empty() {
        return None;
    }
    i64::try_from(exact).ok()?;
    Some(StatisticsSplitPlan {
        stats: MetadataAggrStats::exact_rows(exact),
        remaining_file_indices: remaining,
        counted_groups: (!counted_groups.is_empty()).then(|| Box::new(counted_groups)),
        uncounted_file_indices: Vec::new(),
        term_selection: None,
        term_count: None,
    })
}

/// Checks eligibility and the total work before looking up any footer.
fn check_manifest(input: &ScanInput, indices: &[usize]) -> Option<()> {
    if indices.len() > MAX_FILES {
        return None;
    }
    let mut seen = HashSet::with_capacity(indices.len());
    let mut declared = 0_u64;
    for &index in indices {
        let file = input.files.get(index)?;
        let meta = file.meta_ref();
        if !meta.format.is_parquet()
            || meta.num_row_groups == 0
            || meta.num_rows == 0
            || meta.partition_expr.is_some()
            || !file.dedup_marker_trusted()
            || file.region_id() != input.region_metadata().region_id
            || !seen.insert(file.file_id())
        {
            return None;
        }
        declared = declared.checked_add(meta.num_row_groups)?;
    }
    // At least one residual file must have multiple groups.
    (declared > indices.len() as u64 && declared <= MAX_GROUPS).then_some(())
}

/// Checks all raw lengths before copying or mapping any key, including
/// recomputing the file bounds from group statistics in `bounds_match`.
fn check_key_budget(files: &[PinnedFile<'_>], mut remaining: usize) -> Option<()> {
    for file in files {
        for group in file.sst.parquet_metadata().row_groups() {
            let Statistics::ByteArray(key) = group.column(file.key_leaf).statistics()? else {
                return None;
            };
            if !key.min_is_exact() || !key.max_is_exact() || key.null_count_opt() != Some(0) {
                return None;
            }
            let (first, last) = (key.min_bytes_opt()?, key.max_bytes_opt()?);
            remaining = remaining
                .checked_sub(first.len())?
                .checked_sub(last.len())?;
        }
    }
    Some(())
}

struct PinnedFile<'a> {
    index: usize,
    handle: &'a FileHandle,
    sst: Arc<CachedSstMeta>,
    time_leaf: usize,
    key_leaf: usize,
}

impl<'a> PinnedFile<'a> {
    async fn new(input: &'a ScanInput, index: usize) -> Option<Self> {
        let handle = &input.files[index];
        // This accessor never decodes a compact entry or reads storage.
        let sst = input
            .cache_strategy
            .get_sst_meta_data_from_mem_cache(handle.file_id(), PageIndexPolicy::Skip)
            .await?;
        let footer = sst.parquet_metadata();
        let metadata = input.region_metadata();
        if footer.num_row_groups() as u64 != handle.meta_ref().num_row_groups
            || u64::try_from(footer.file_metadata().num_rows()).ok()? != handle.meta_ref().num_rows
            || sst.region_metadata().as_ref() != metadata.as_ref()
            || !has_deduped_sst_marker(&footer)
        {
            return None;
        }
        let (time_leaf, unit) = time_index_leaf_and_unit(&footer, metadata.time_index_column())?;
        let (first, last) = handle.time_range();
        if first.unit() != unit || last.unit() != unit {
            return None;
        }
        let key_leaf = primary_key_leaf_index(footer.file_metadata().schema_descr())?;
        Some(Self {
            index,
            handle,
            sst,
            time_leaf,
            key_leaf,
        })
    }

    fn bounds(&self, input: &ScanInput) -> Option<Bounds> {
        let time_id = input.region_metadata().time_index_column().column_id;
        if !bounds_match(self.handle, &self.sst, time_id, true) {
            return None;
        }
        Some(Bounds {
            time: self.handle.time_range(),
            key: self.handle.primary_key_range(input.primary_key_mapper())?,
        })
    }

    /// `bounds_match` checked exactness, ordering and null counts for every group.
    fn group_time(&self, group: &RowGroupMetaData) -> Option<(Timestamp, Timestamp)> {
        let Statistics::Int64(time) = group.column(self.time_leaf).statistics()? else {
            return None;
        };
        let unit = self.handle.time_range().0.unit();
        Some((
            Timestamp::new(*time.min_opt()?, unit),
            Timestamp::new(*time.max_opt()?, unit),
        ))
    }

    fn group_keys(&self, input: &ScanInput, group: &RowGroupMetaData) -> Option<(Bytes, Bytes)> {
        let Statistics::ByteArray(key) = group.column(self.key_leaf).statistics()? else {
            return None;
        };
        let raw = (key.min_bytes_opt()?, key.max_bytes_opt()?);
        let mapped = input
            .primary_key_mapper()
            .map((Bytes::copy_from_slice(raw.0), Bytes::copy_from_slice(raw.1)))
            .ok()??;
        // A same-schema key must be complete. Reject a prefix the mapper
        // could only interpret by appending defaults from another schema.
        (mapped.0.len() == raw.0.len() && mapped.1.len() == raw.1.len()).then_some(mapped)
    }
}

struct Bounds {
    time: (Timestamp, Timestamp),
    key: (Bytes, Bytes),
}

impl Bounds {
    fn overlaps(&self, other: &Self) -> bool {
        self.time.0 <= other.time.1
            && other.time.0 <= self.time.1
            && self.key.0 <= other.key.1
            && other.key.0 <= self.key.1
    }
}

#[cfg(test)]
mod tests {
    use common_time::range::TimestampRange;
    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};
    use datatypes::arrow::array::{BinaryDictionaryBuilder, RecordBatch};
    use datatypes::arrow::datatypes::UInt32Type;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;
    use store_api::storage::{
        ColumnStatFlags, FileId, MetadataAggrHint, ScanReadPolicy, ScanRequest,
    };

    use super::*;
    use crate::cache::{
        CacheManager, CacheStrategy, PreparedSstMeta, SstMetaObservation, SstMetaPreparation,
        prepare_sst_meta_sync,
    };
    use crate::read::flat_projection::FlatProjectionMapper;
    use crate::read::scan_region::aggr::{self, MetadataAggr};
    use crate::sst::file::FileMeta;
    use crate::sst::parquet::PARQUET_METADATA_KEY;
    use crate::sst::parquet::metadata::{DEDUPED_SST_KEY, extract_primary_key_range};
    use crate::test_util::new_noop_file_purger;
    use crate::test_util::scheduler_util::SchedulerEnv;
    use crate::test_util::sst_util::{
        new_primary_key, new_record_batch_by_range, sst_region_metadata,
    };

    // No data file exists. Only the footer is available to the planner.
    fn file(start: usize, end: usize) -> (FileHandle, PreparedSstMeta) {
        file_from_batch(start, new_record_batch_by_range(&["a", "b"], start, end))
    }

    fn file_from_batch(start: usize, batch: RecordBatch) -> (FileHandle, PreparedSstMeta) {
        let metadata = Arc::new(sst_region_metadata());
        let end = start + batch.num_rows();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .set_key_value_metadata(Some(vec![
                KeyValue::new(
                    PARQUET_METADATA_KEY.to_string(),
                    metadata.to_json().unwrap(),
                ),
                KeyValue::new(DEDUPED_SST_KEY.to_string(), None),
            ]))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let footer = writer.close().unwrap();
        let (min, max) = extract_primary_key_range(&footer, &metadata).unwrap();
        let handle = FileHandle::new(
            FileMeta {
                region_id: metadata.region_id,
                file_id: FileId::random(),
                time_range: (
                    Timestamp::new_millisecond(start as i64),
                    Timestamp::new_millisecond(end as i64 - 1),
                ),
                num_rows: (end - start) as u64,
                num_row_groups: footer.num_row_groups() as u64,
                primary_key_min: Some(min),
                primary_key_max: Some(max),
                dedup_marker_trusted: true,
                ..Default::default()
            },
            new_noop_file_purger(),
        );
        let SstMetaPreparation::Prepared(prepared) = prepare_sst_meta_sync(
            "test.parquet",
            footer,
            Some(metadata),
            PageIndexPolicy::Skip,
        )
        .unwrap() else {
            panic!("expected a compact footer")
        };
        (handle, prepared)
    }

    #[tokio::test]
    async fn test_metadata_aggr_row_group_budgets_and_invalid_manifest() {
        let env = SchedulerEnv::new().await;
        let metadata = Arc::new(sst_region_metadata());
        let mapper = FlatProjectionMapper::new(&metadata, [0, 1, 2, 3]).unwrap();
        let (file, prepared) = file(0, 4);
        let make_file = |count| {
            FileHandle::new(
                FileMeta {
                    file_id: FileId::random(),
                    num_row_groups: count,
                    ..file.meta_ref().clone()
                },
                new_noop_file_purger(),
            )
        };
        let mut input = ScanInput::builder(env.access_layer.clone(), mapper)
            .with_files((0..=MAX_FILES).map(|_| make_file(2)).collect())
            .build();
        let all = (0..=MAX_FILES).collect::<Vec<_>>();
        assert!(check_manifest(&input, &all[..MAX_FILES]).is_some());
        assert!(check_manifest(&input, &all).is_none());
        assert!(check_manifest(&input, &[0, 0]).is_none());
        input.files[0] = make_file(MAX_GROUPS - 2);
        assert!(check_manifest(&input, &[0, 1]).is_some());
        for count in [0, MAX_GROUPS - 1, u64::MAX] {
            input.files[0] = make_file(count);
            assert!(check_manifest(&input, &[0, 1]).is_none());
        }

        let footer = prepared.decoded.parquet_metadata();
        let key_leaf = primary_key_leaf_index(footer.file_metadata().schema_descr()).unwrap();
        let files = [PinnedFile {
            index: 0,
            handle: &file,
            sst: prepared.decoded,
            key_leaf,
            time_leaf: time_index_leaf_and_unit(&footer, metadata.time_index_column())
                .unwrap()
                .0,
        }];
        // Two identical endpoints per group, two groups.
        let bytes = file.raw_primary_key_range().unwrap().0.len() * 4;
        assert!(check_key_budget(&files, bytes).is_some());
        assert!(check_key_budget(&files, bytes - 1).is_none());
    }

    async fn cached_input(
        env: &SchedulerEnv,
        files: Vec<(FileHandle, PreparedSstMeta)>,
    ) -> (ScanInput, Arc<CacheManager>) {
        let metadata = Arc::new(sst_region_metadata());
        let mapper = FlatProjectionMapper::new(&metadata, [0, 1, 2, 3]).unwrap();
        let cache = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .build(),
        );
        let mut handles = Vec::with_capacity(files.len());
        for (handle, footer) in files {
            cache
                .put_sst_meta_data(handle.file_id(), footer.decoded)
                .await;
            handles.push(handle);
        }
        let input = ScanInput::builder(env.access_layer.clone(), mapper)
            .with_files(handles)
            .with_cache(CacheStrategy::EnableAll(cache.clone()))
            .with_time_range(Some(TimestampRange::min_to_max()))
            .build();
        (input, cache)
    }

    fn assert_history_only(result: Option<MetadataAggr>) {
        let Some(MetadataAggr::Split(split)) = result else {
            panic!("expected whole-file contribution");
        };
        assert_eq!(split.stats.exact_rows, Some(2));
        assert_eq!(split.remaining_file_indices, [1, 2]);
        assert!(split.counted_groups.is_none());
        assert!(split.term_count.is_none());
    }

    #[tokio::test]
    async fn test_metadata_aggr_row_group_rejects_incomplete_key_in_partial_group() {
        let env = SchedulerEnv::new().await;
        // A partially covered group cannot contribute, but its file bounds still
        // block other groups. A key ending between the two fields must not be
        // padded with a default and treated as disjoint from the base file.
        let batch = new_record_batch_by_range(&["a", "b"], 11, 13);
        let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
        let prefix = new_primary_key(&["a"]);
        for _ in 0..batch.num_rows() {
            keys.append(&prefix).unwrap();
        }
        let mut columns = batch.columns().to_vec();
        columns[batch.schema().index_of(PRIMARY_KEY_COLUMN_NAME).unwrap()] =
            Arc::new(keys.finish());
        let partial = file_from_batch(11, RecordBatch::try_new(batch.schema(), columns).unwrap());
        let (mut clipped, _) = cached_input(&env, vec![file(0, 2), file(10, 15), partial]).await;
        let hint = MetadataAggrHint::row_count();
        clipped.time_range = Some(TimestampRange::new_inclusive(
            None,
            Some(Timestamp::new_millisecond(11)),
        ));
        let through_first_group = ScanRequest {
            filters: vec![col("ts").lt_eq(lit(ScalarValue::TimestampMillisecond(Some(11), None)))],
            ..Default::default()
        };
        let verified = aggr::verify_candidates(&clipped, &through_first_group, None, true, 0)
            .await
            .unwrap();
        assert_eq!(verified.exact_rows, 2);
        assert_eq!(verified.remaining, [1, 2]);
        assert_history_only(aggr::prepare(&clipped, &through_first_group, &hint, true).await);
    }

    #[tokio::test]
    async fn test_metadata_aggr_row_group_append_count_verifies_candidates() {
        let env = SchedulerEnv::new().await;
        let (mut input, _) = cached_input(&env, vec![file(0, 2), file(10, 15), file(12, 13)]).await;
        let request = ScanRequest::default();
        let hint = MetadataAggrHint::row_count();
        input.append_mode = true;
        assert!(matches!(aggr::prepare(&input, &request, &hint, true).await,
            Some(MetadataAggr::Exact(stats)) if stats.exact_rows == Some(8)));
        // Only the two verified rows may count in an unfiltered append split.
        // One file reports an unknown count and another overstates its footer.
        for (index, num_rows) in [(1, 0), (2, 2)] {
            input.files[index] = FileHandle::new(
                FileMeta {
                    num_rows,
                    ..input.files[index].meta_ref().clone()
                },
                new_noop_file_purger(),
            );
        }
        assert_history_only(
            aggr::prepare_with_cold_footer_budget(&input, &request, &hint, true, 0).await,
        );
    }

    #[tokio::test]
    async fn test_metadata_aggr_row_group_refinement_preserves_file_split() {
        let env = SchedulerEnv::new().await;
        let (update, last) = file(12, 13);
        let update_id = update.file_id();
        let compact = last.compact.clone();
        let (mut input, cache) =
            cached_input(&env, vec![file(0, 2), file(10, 15), (update.clone(), last)]).await;
        let request = ScanRequest::default();
        let hint = MetadataAggrHint::row_count();
        let Some(MetadataAggr::Split(warm)) = aggr::prepare(&input, &request, &hint, true).await
        else {
            panic!("expected a mixed split");
        };
        // [10, 11] and [14, 14] count, [12, 13] touches the overwrite.
        assert_eq!(warm.stats.exact_rows, Some(2 + 3));
        assert!(warm.term_count.is_none());
        assert_eq!(
            warm.counted_groups.unwrap()[&input.files[1].file_id()]
                .remaining_rows
                .as_ref(),
            &[0, 2, 0]
        );

        let bulk = ScanRequest {
            read_policy: ScanReadPolicy::BulkOnce,
            ..Default::default()
        };
        let keyed = ScanRequest {
            filters: vec![col("tag_0").eq(lit("a"))],
            ..Default::default()
        };
        let mixed = hint.clone().with_column(
            input.region_metadata().time_index_column().column_id,
            ColumnStatFlags::min(),
        );
        for (request, hint) in [(&bulk, &hint), (&keyed, &hint), (&request, &mixed)] {
            assert_history_only(aggr::prepare(&input, request, hint, true).await);
        }
        assert!(
            aggr::prepare(&input, &request, &hint, false)
                .await
                .is_none()
        );
        input.merge_mode = MergeMode::LastNonNull;
        assert_history_only(aggr::prepare(&input, &request, &hint, true).await);
        input.merge_mode = MergeMode::LastRow;

        // An invalid last file must not lose the verified historical rows.
        for change in [
            FileMeta {
                num_row_groups: MAX_GROUPS,
                ..update.meta_ref().clone()
            },
            FileMeta {
                num_row_groups: 2,
                ..update.meta_ref().clone()
            },
            FileMeta {
                num_rows: 2,
                ..update.meta_ref().clone()
            },
            FileMeta {
                dedup_marker_trusted: false,
                ..update.meta_ref().clone()
            },
        ] {
            input.files[2] = FileHandle::new(change, new_noop_file_purger());
            assert_history_only(aggr::prepare(&input, &request, &hint, true).await);
        }
        input.files[2] = update;
        // Evict a footer after file-level verification. Neither the compact
        // entry nor a missing entry should cause any decode by the refinement.
        let verified = aggr::verify_candidates(&input, &request, None, true, 0)
            .await
            .unwrap();
        cache.remove_parquet_meta_data(update_id).await;
        cache.put_compact_sst_meta(update_id, compact);
        // Without the historical file there is no candidate to verify. Even
        // the full planning path must leave the residual compact entry alone.
        let no_history = input
            .with_sources(input.files[1..].to_vec(), Vec::new())
            .unwrap();
        for compact in [true, false] {
            assert!(
                aggr::prepare(&no_history, &request, &hint, true)
                    .await
                    .is_none()
            );
            assert!(
                refine(
                    &input,
                    verified.time_window,
                    &verified.remaining,
                    verified.exact_rows
                )
                .await
                .is_none()
            );
            let state = input
                .cache_strategy
                .observe_sst_meta(update_id, PageIndexPolicy::Skip, &mut Default::default())
                .await;
            assert!(matches!(
                (compact, state),
                (true, SstMetaObservation::Compact(_)) | (false, SstMetaObservation::Miss)
            ));
            cache.remove_parquet_meta_data(update_id).await;
        }
        assert_history_only(aggr::resolve(&input, verified, None, true, false));
    }
}
