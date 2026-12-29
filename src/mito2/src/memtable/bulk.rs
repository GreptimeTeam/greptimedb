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

//! Memtable implementation for bulk load

pub(crate) mod chunk_reader;
pub mod context;
pub mod part;
pub mod part_reader;
mod row_group_reader;
pub(crate) mod tracked;

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, RwLock};
use std::time::Instant;

/// Reads an environment variable as usize, returning default if not set or invalid.
fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

use common_time::Timestamp;
use datatypes::arrow::datatypes::SchemaRef;
use datatypes::arrow::record_batch::RecordBatch;
use mito_codec::key_values::KeyValue;
use mito_codec::row_converter::{PrimaryKeyCodec, SortField, build_primary_key_codec_with_fields};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, serde_as};
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::RegionMetadataRef;
use store_api::mito_engine_options::FloatFieldEncoding;
use store_api::storage::{ColumnId, FileId, RegionId, SequenceNumber, SequenceRange};
use tokio::sync::Semaphore;

use crate::batch_size::{estimate_batch_size, widest_row_group_statistic};
use crate::compaction::{
    Json2RewritePlans, collect_json2_rewrite_plans, rewrite_json2_batch, rewrite_json2_schema,
};
use crate::error::{Result, UnsupportedOperationSnafu};
use crate::flush::WriteBufferManagerRef;
use crate::memtable::bulk::context::BulkIterContext;
use crate::memtable::bulk::part::{
    BulkPart, BulkPartEncodeMetrics, BulkPartEncoder, MultiBulkPart, UnorderedPart,
    should_prune_bulk_part,
};
use crate::memtable::bulk::part_reader::BulkPartBatchIter;
use crate::memtable::bulk::tracked::{BatchMemory, Derivation, MemoryUsage, TrackedRecordBatch};
use crate::memtable::stats::WriteMetrics;
use crate::memtable::{
    AllocTracker, BoxedBatchIterator, BoxedPrimaryKeyIterator, BoxedRecordBatchIterator,
    EncodedBulkPart, EncodedRange, IterBuilder, KeyValues, MemScanMetrics, Memtable,
    MemtableBuilder, MemtableId, MemtableRange, MemtableRangeContext, MemtableRanges, MemtableRef,
    MemtableStats, RangesOptions, group_by_sequence, partition_expr_references_column,
    region_partition_holds,
};
use crate::read::flat_dedup::{FlatDedupIterator, FlatLastNonNull, FlatLastRow};
use crate::read::flat_merge::FlatMergeIterator;
use crate::region::options::MergeMode;
use crate::sst::parquet::flat_format::field_column_start;
use crate::sst::parquet::{DEFAULT_ROW_GROUP_SIZE, row_group_size_for};

/// Default merge threshold for triggering compaction.
const DEFAULT_MERGE_THRESHOLD: usize = 16;

/// Threshold for triggering merge of parts. Configurable via `GREPTIME_BULK_MERGE_THRESHOLD`.
static MERGE_THRESHOLD: LazyLock<usize> =
    LazyLock::new(|| env_usize("GREPTIME_BULK_MERGE_THRESHOLD", DEFAULT_MERGE_THRESHOLD));

/// Default maximum number of groups for parallel merging.
const DEFAULT_MAX_MERGE_GROUPS: usize = 32;

/// Maximum merge groups. Configurable via `GREPTIME_BULK_MAX_MERGE_GROUPS`.
static MAX_MERGE_GROUPS: LazyLock<usize> =
    LazyLock::new(|| env_usize("GREPTIME_BULK_MAX_MERGE_GROUPS", DEFAULT_MAX_MERGE_GROUPS));

/// Row threshold for encoding parts. Configurable via `GREPTIME_BULK_ENCODE_ROW_THRESHOLD`.
/// When estimated rows exceed this threshold, parts are encoded as EncodedBulkPart.
pub(crate) static ENCODE_ROW_THRESHOLD: LazyLock<usize> = LazyLock::new(|| {
    env_usize(
        "GREPTIME_BULK_ENCODE_ROW_THRESHOLD",
        10 * DEFAULT_ROW_GROUP_SIZE,
    )
});

/// Default bytes threshold for encoding.
const DEFAULT_ENCODE_BYTES_THRESHOLD: usize = 64 * 1024 * 1024;

/// Maximum bytes threshold for encoding when adapting to the write buffer size.
const MAX_ENCODE_BYTES_THRESHOLD: usize = 512 * 1024 * 1024;

/// Divisor to derive the encode bytes threshold from the global write buffer size.
const ENCODE_BYTES_THRESHOLD_DIVISOR: usize = 32;

/// Optional bytes threshold override from `GREPTIME_BULK_ENCODE_BYTES_THRESHOLD`.
static ENCODE_BYTES_THRESHOLD_OVERRIDE: LazyLock<Option<usize>> = LazyLock::new(|| {
    std::env::var("GREPTIME_BULK_ENCODE_BYTES_THRESHOLD")
        .ok()
        .and_then(|v| v.parse().ok())
});

/// Computes the encode bytes threshold adapted to the global write buffer size:
/// `max(64 MiB, min(global_write_buffer_size / 32, 512 MiB))`.
fn adaptive_encode_bytes_threshold(global_write_buffer_bytes: usize) -> usize {
    (global_write_buffer_bytes / ENCODE_BYTES_THRESHOLD_DIVISOR)
        .clamp(DEFAULT_ENCODE_BYTES_THRESHOLD, MAX_ENCODE_BYTES_THRESHOLD)
}

/// Returns the default bytes threshold for encoding parts.
fn default_encode_bytes_threshold() -> usize {
    ENCODE_BYTES_THRESHOLD_OVERRIDE.unwrap_or(DEFAULT_ENCODE_BYTES_THRESHOLD)
}

/// Configuration for bulk memtable.
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct BulkMemtableConfig {
    /// Threshold for triggering merge of parts.
    #[serde_as(as = "DisplayFromStr")]
    pub merge_threshold: usize,
    /// Row threshold for encoding parts.
    #[serde_as(as = "DisplayFromStr")]
    pub encode_row_threshold: usize,
    /// Bytes threshold for encoding parts.
    #[serde_as(as = "DisplayFromStr")]
    pub encode_bytes_threshold: usize,
    /// Maximum number of groups for parallel merging.
    #[serde_as(as = "DisplayFromStr")]
    pub max_merge_groups: usize,
}

impl Default for BulkMemtableConfig {
    fn default() -> Self {
        Self {
            merge_threshold: *MERGE_THRESHOLD,
            encode_row_threshold: *ENCODE_ROW_THRESHOLD,
            encode_bytes_threshold: default_encode_bytes_threshold(),
            max_merge_groups: *MAX_MERGE_GROUPS,
        }
        .sanitize()
    }
}

impl BulkMemtableConfig {
    /// Returns the default config adapted to `global_write_buffer_bytes`.
    pub(crate) fn default_for_write_buffer_size(global_write_buffer_bytes: usize) -> Self {
        Self {
            encode_bytes_threshold: ENCODE_BYTES_THRESHOLD_OVERRIDE
                .unwrap_or_else(|| adaptive_encode_bytes_threshold(global_write_buffer_bytes)),
            ..Default::default()
        }
    }

    fn sanitize(mut self) -> Self {
        if self.merge_threshold == 0 {
            self.merge_threshold = DEFAULT_MERGE_THRESHOLD;
        }
        self
    }
}

/// Result of merging parts - either a MultiBulkPart or an EncodedBulkPart
enum MergedPart {
    /// Merged part stored as MultiBulkPart (when rows < DEFAULT_ROW_GROUP_SIZE)
    Multi(MultiBulkPart),
    /// Merged part stored as EncodedBulkPart (when rows >= DEFAULT_ROW_GROUP_SIZE)
    Encoded(EncodedBulkPart),
}

/// Result of collecting parts to merge
struct CollectedParts {
    /// Consecutive groups of parts ready for merging.
    groups: Vec<Vec<BulkPartWrapper>>,
}

/// All parts in a bulk memtable.
#[derive(Default)]
struct BulkParts {
    /// Latest tag dictionary, if extended after memtable creation.
    narthex_metadata: Option<RegionMetadataRef>,
    /// Unordered small parts.
    unordered_part: UnorderedPart,
    /// All parts (raw and encoded).
    parts: Vec<BulkPartWrapper>,
    /// Installed raw and encoded parts, excluding the unordered buffer.
    usage: MemoryUsage,
}

impl BulkParts {
    /// Total number of parts (including unordered).
    fn num_parts(&self) -> usize {
        let unordered_count = if self.unordered_part.is_empty() { 0 } else { 1 };
        self.parts.len() + unordered_count
    }

    /// Returns the charged bytes of the parts this memtable holds.
    fn held_bytes(&self) -> usize {
        self.usage.bytes + self.unordered_part.estimated_bytes()
    }

    fn install(&mut self, wrapper: BulkPartWrapper) {
        self.usage.add(&wrapper.charge);
        self.parts.push(wrapper);
    }

    fn replace_merged(&mut self, removed: &HashSet<FileId>, installed: Vec<BulkPartWrapper>) {
        self.parts.retain(|part| {
            if removed.contains(&part.file_id()) {
                self.usage.remove(&part.charge);
                return false;
            }
            true
        });
        for part in installed {
            self.install(part);
        }
    }

    /// Returns true if there is no part.
    fn is_empty(&self) -> bool {
        self.unordered_part.is_empty() && self.parts.is_empty()
    }

    /// Returns a conservative scheduling hint without sorting or allocating.
    /// The picker checks sequence barriers and sizes when compaction runs.
    fn may_merge_parts(&self, merge_threshold: usize) -> bool {
        let merge_threshold = merge_threshold.max(2);
        self.parts.len() >= merge_threshold
            && self
                .parts
                .iter()
                .filter(|wrapper| !wrapper.merging)
                .take(merge_threshold)
                .count()
                == merge_threshold
    }

    fn is_merge_candidate_by_size(
        is_encoded: bool,
        estimated_size: usize,
        encode_bytes_threshold: usize,
    ) -> bool {
        !is_encoded || estimated_size <= encode_bytes_threshold
    }

    /// Returns true if the unordered_part should be compacted into a BulkPart.
    fn should_compact_unordered_part(&self, encode_bytes_threshold: usize) -> bool {
        self.unordered_part.should_compact()
            || self.unordered_part.estimated_bytes() > encode_bytes_threshold
    }

    /// Converts buffered small writes into a sorted part once a threshold is reached.
    fn seal_unordered(
        &mut self,
        metadata: &RegionMetadataRef,
        alloc_tracker: &Arc<AllocTracker>,
    ) -> Result<()> {
        if let Some(part) = self.unordered_part.to_bulk_part(metadata)? {
            self.install(BulkPartWrapper::track(
                PartToMerge::Bulk {
                    part,
                    file_id: FileId::random(),
                },
                alloc_tracker,
                &mut Derivation::unordered(self.unordered_part.parts()),
            ));
            self.unordered_part.clear();
        }
        Ok(())
    }

    /// Selects consecutive sequence components without crossing unordered, busy,
    /// or oversized parts. Overlapping components are indivisible, even above the size limit.
    fn pick_merge_groups(
        &self,
        merge_threshold: usize,
        max_merge_groups: usize,
        encode_bytes_threshold: usize,
    ) -> Vec<Vec<usize>> {
        if self.parts.len() < merge_threshold.max(2) || max_merge_groups == 0 {
            return Vec::new();
        }
        // The unordered interval participates in overlap grouping as a barrier,
        // so neither overlapping parts nor parts on opposite sides can be merged.
        let intervals = self
            .parts
            .iter()
            .enumerate()
            .map(|(index, wrapper)| {
                let part = &wrapper.part;
                (Some(index), (part.min_sequence(), part.max_sequence()))
            })
            .chain(
                self.unordered_part
                    .sequence_bounds()
                    .map(|bounds| (None, bounds)),
            )
            .collect();
        let components = group_by_sequence(intervals, |(_, bounds)| *bounds);
        let mut groups = Vec::new();
        let mut pending = Vec::new();
        for component in components {
            if groups.len() >= max_merge_groups {
                break;
            }
            let Some(component) = component
                .into_iter()
                .map(|(index, _)| index)
                .collect::<Option<Vec<_>>>()
            else {
                pending.clear();
                continue;
            };
            let busy = component.iter().any(|&i| self.parts[i].merging);
            let oversized = component.len() == 1 && {
                let wrapper = &self.parts[component[0]];
                !Self::is_merge_candidate_by_size(
                    wrapper.part.is_encoded(),
                    wrapper.estimated_size(),
                    encode_bytes_threshold,
                )
            };
            if busy || oversized {
                pending.clear();
                continue;
            }
            pending.extend(component);
            if pending.len() >= merge_threshold.max(2) {
                groups.push(std::mem::take(&mut pending));
            }
        }
        groups
    }

    fn collect_parts_to_merge(
        &mut self,
        merge_threshold: usize,
        max_merge_groups: usize,
        encode_bytes_threshold: usize,
    ) -> CollectedParts {
        let groups = self
            .pick_merge_groups(merge_threshold, max_merge_groups, encode_bytes_threshold)
            .into_iter()
            .map(|group| {
                group
                    .into_iter()
                    .map(|i| {
                        let wrapper = &mut self.parts[i];
                        wrapper.merging = true;
                        wrapper.clone()
                    })
                    .collect()
            })
            .collect();
        CollectedParts { groups }
    }

    fn merge_inputs(inputs: &[BulkPartWrapper]) -> Derivation<'_> {
        Derivation::merge(inputs.iter().filter_map(|wrapper| {
            let batches: &[RecordBatch] = match &wrapper.part {
                PartToMerge::Bulk { part, .. } => std::slice::from_ref(&part.batch),
                PartToMerge::Multi { part, .. } => &part.batches,
                PartToMerge::Encoded { .. } => return None,
            };
            Some((batches, wrapper.charge.as_ref()))
        }))
    }

    fn prepare_merged_parts(
        merged_parts: Vec<Option<MergedPart>>,
        inputs: &[Vec<BulkPartWrapper>],
        alloc_tracker: &Arc<AllocTracker>,
    ) -> (Vec<BulkPartWrapper>, usize) {
        let mut total_output_rows = 0;
        let mut installed = Vec::with_capacity(merged_parts.len());
        debug_assert_eq!(merged_parts.len(), inputs.len());
        // Separate writes can reuse an allocation but own different split charges.
        for (merged_part, group) in merged_parts.into_iter().zip(inputs) {
            let Some(merged_part) = merged_part else {
                continue;
            };
            let mut source = Derivation::default();
            let part = match merged_part {
                MergedPart::Encoded(encoded_part) => {
                    total_output_rows += encoded_part.metadata().num_rows;
                    PartToMerge::Encoded {
                        part: encoded_part,
                        file_id: FileId::random(),
                    }
                }
                MergedPart::Multi(multi_part) => {
                    source = Self::merge_inputs(group);
                    total_output_rows += multi_part.num_rows();
                    PartToMerge::Multi {
                        part: multi_part,
                        file_id: FileId::random(),
                    }
                }
            };
            installed.push(BulkPartWrapper::track(part, alloc_tracker, &mut source));
        }

        (installed, total_output_rows)
    }

    /// Resets merging flag for parts with the given file ids.
    /// Used when merging fails or is cancelled.
    fn reset_merging_flags(&mut self, file_ids: &HashSet<FileId>) {
        for wrapper in &mut self.parts {
            if file_ids.contains(&wrapper.file_id()) {
                wrapper.merging = false;
            }
        }
    }
}

/// RAII guard for managing merging flags.
/// Automatically resets merging flags when dropped if the merge operation wasn't successful.
struct MergingFlagsGuard<'a> {
    bulk_parts: &'a RwLock<BulkParts>,
    file_ids: &'a HashSet<FileId>,
    success: bool,
}

impl<'a> MergingFlagsGuard<'a> {
    /// Creates a new guard for the given file ids.
    fn new(bulk_parts: &'a RwLock<BulkParts>, file_ids: &'a HashSet<FileId>) -> Self {
        Self {
            bulk_parts,
            file_ids,
            success: false,
        }
    }

    /// Marks the merge operation as successful.
    /// When this is called, the guard will not reset the flags on drop.
    fn mark_success(&mut self) {
        self.success = true;
    }
}

impl<'a> Drop for MergingFlagsGuard<'a> {
    fn drop(&mut self) {
        if !self.success
            && let Ok(mut parts) = self.bulk_parts.write()
        {
            parts.reset_merging_flags(self.file_ids);
        }
    }
}

/// Memtable that ingests and scans parts directly.
pub struct BulkMemtable {
    id: MemtableId,
    /// Configuration for the bulk memtable.
    config: BulkMemtableConfig,
    parts: Arc<RwLock<BulkParts>>,
    metadata: RegionMetadataRef,
    alloc_tracker: Arc<AllocTracker>,
    max_timestamp: AtomicI64,
    min_timestamp: AtomicI64,
    max_sequence: AtomicU64,
    min_sequence: AtomicU64,
    num_rows: AtomicUsize,
    /// Bytes written into this memtable before encoding. Unlike the write buffer charges, it
    /// does not shrink when parts are encoded, so it sizes flush reads and counts written data.
    written_bytes: AtomicUsize,
    /// Compactor for merging bulk parts
    compactor: Arc<Mutex<MemtableCompactor>>,
    /// Dispatcher for scheduling compaction tasks
    compact_dispatcher: Option<Arc<CompactDispatcher>>,
    /// Whether a write-triggered compaction is queued or running.
    compacting: Arc<AtomicBool>,
    /// Whether an ambiguous flush may have published this memtable's encoded SSTs.
    possibly_flushed: AtomicBool,
    has_delete: AtomicBool,
    /// Whether the append mode is enabled
    append_mode: bool,
    /// Mode to handle duplicate rows while merging
    merge_mode: MergeMode,
    /// Max number of rows in a parquet row group for encoded parts.
    row_group_size: usize,
    float_field_encoding: FloatFieldEncoding,
    narthex_format: bool,
}

impl std::fmt::Debug for BulkMemtable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BulkMemtable")
            .field("id", &self.id)
            .field("num_rows", &self.num_rows.load(Ordering::Relaxed))
            .field("min_timestamp", &self.min_timestamp.load(Ordering::Relaxed))
            .field("max_timestamp", &self.max_timestamp.load(Ordering::Relaxed))
            .field("max_sequence", &self.max_sequence.load(Ordering::Relaxed))
            .finish()
    }
}

impl Memtable for BulkMemtable {
    fn id(&self) -> MemtableId {
        self.id
    }

    fn mark_possibly_flushed(&self) {
        self.possibly_flushed.store(true, Ordering::Relaxed);
    }

    fn is_possibly_flushed(&self) -> bool {
        self.possibly_flushed.load(Ordering::Relaxed)
    }

    fn mark_delete(&self) {
        self.has_delete.store(true, Ordering::SeqCst);
    }

    fn write(&self, _kvs: &KeyValues) -> Result<()> {
        UnsupportedOperationSnafu {
            err_msg: "write() is not supported for bulk memtable",
        }
        .fail()
    }

    fn write_one(&self, _key_value: KeyValue) -> Result<()> {
        UnsupportedOperationSnafu {
            err_msg: "write_one() is not supported for bulk memtable",
        }
        .fail()
    }

    fn write_bulk(&self, fragment: BulkPart) -> Result<()> {
        self.write_bulk_partition(fragment, &mut Derivation::default())
    }

    fn accumulate_memory(&self, usage: &mut MemoryUsage) {
        let parts = self.parts.read().expect("bulk parts lock poisoned");
        usage.accumulate(&parts.usage);
        usage.accumulate(&parts.unordered_part.usage);
    }

    fn write_bulk_partition(&self, fragment: BulkPart, source: &mut Derivation<'_>) -> Result<()> {
        let tracked = TrackedRecordBatch::new(fragment, &self.alloc_tracker, source);
        let fragment = &tracked.part;
        let local_metrics = WriteMetrics {
            key_bytes: 0,
            value_bytes: tracked.memory.decoded,
            min_ts: fragment.min_timestamp,
            max_ts: fragment.max_timestamp,
            num_rows: fragment.num_rows(),
            max_sequence: fragment.sequence,
            min_sequence: fragment.min_sequence,
        };

        {
            let mut bulk_parts = self.parts.write().expect("bulk parts lock poisoned");

            // Routes small parts to unordered_part based on row and byte thresholds.
            let buffered = bulk_parts.unordered_part.should_accept(fragment.num_rows())
                && tracked.memory.retained <= self.config.encode_bytes_threshold;
            if buffered {
                bulk_parts.unordered_part.push_tracked(tracked);
            } else {
                bulk_parts.install(BulkPartWrapper {
                    part: PartToMerge::Bulk {
                        part: tracked.part,
                        file_id: FileId::random(),
                    },
                    merging: false,
                    charge: tracked.memory,
                });
            }

            // Since this operation should be fast, we do it in parts lock scope.
            // This ensure the statistics in `ranges()` are correct. What's more,
            // it guarantees no rows are out of the time range so we don't need to
            // prune rows by time range again in the iterator of the MemtableRange.
            // Updated before sealing or coalescing, which can fail after the
            // fragment is installed.
            self.update_stats(local_metrics);

            if buffered {
                // Compacts unordered_part if the row or byte threshold is exceeded.
                if bulk_parts.should_compact_unordered_part(self.config.encode_bytes_threshold) {
                    bulk_parts.seal_unordered(&self.metadata, &self.alloc_tracker)?;
                } else if bulk_parts.unordered_part.should_coalesce() {
                    bulk_parts
                        .unordered_part
                        .coalesce_pending(&self.metadata, &self.alloc_tracker)?;
                }
            }
        }

        self.schedule_compact();

        Ok(())
    }

    fn ranges(
        &self,
        projection: Option<&[ColumnId]>,
        options: RangesOptions,
    ) -> Result<MemtableRanges> {
        let predicate = options.predicate;
        let sequence = options.sequence;
        let keys_only = options.keys_only;
        let preserve_remainder_shapes = options.for_flush
            && self.append_mode
            && sequence.is_none()
            && projection.is_none()
            && predicate.predicate().is_none()
            && !options.pre_filter_mode.skip_fields()
            && !keys_only;
        let mut ranges = BTreeMap::new();
        let mut range_id = 0;

        // TODO(yingwen): Filter ranges by sequence.
        let context = Arc::new(BulkIterContext::new_with_pre_filter_mode(
            options.metadata.unwrap_or_else(|| self.metadata.clone()),
            projection,
            predicate.predicate().cloned(),
            options.for_flush,
            options.pre_filter_mode,
            options.batch_size,
        )?);

        // Adds ranges for regular parts and encoded parts
        {
            let bulk_parts = self.parts.read().unwrap();
            let preserve_remainder_shapes = preserve_remainder_shapes
                && bulk_parts.num_parts() == 1
                && match bulk_parts.parts.as_slice() {
                    [] => bulk_parts.unordered_part.num_parts() == 1,
                    [part] => matches!(&part.part, PartToMerge::Bulk { .. }),
                    _ => false,
                };
            // Loaded under the parts lock: a delete in these parts was marked before it was
            // installed.
            let put_only = !self.has_delete.load(Ordering::SeqCst);
            let has_fixed_rows = self.append_mode && sequence.is_none();
            let pk_codec: Option<Arc<dyn PrimaryKeyCodec>> = (has_fixed_rows
                && self.metadata.primary_key_encoding == PrimaryKeyEncoding::Dense)
                .then(|| {
                    let expr = predicate.region_partition_expr()?;
                    let first_tag_id = *self.metadata.primary_key.first()?;
                    let first_tag_col = self.metadata.column_by_id(first_tag_id)?;
                    if !partition_expr_references_column(expr, &first_tag_col.column_schema.name) {
                        return None;
                    }
                    Some(build_primary_key_codec_with_fields(
                        PrimaryKeyEncoding::Dense,
                        [(
                            first_tag_id,
                            SortField::new(first_tag_col.column_schema.data_type.clone()),
                        )]
                        .into_iter(),
                    ))
                })
                .flatten();

            // Adds range for unordered part if not empty
            if keys_only {
                for tracked in bulk_parts.unordered_part.parts() {
                    let part = &tracked.part;
                    if part.num_rows() == 0 {
                        continue;
                    }
                    let mut part_stats = part.stats_with_sizes(
                        &self.metadata,
                        tracked.memory.retained,
                        tracked.memory.decoded,
                    );
                    part_stats.put_only = put_only;
                    let captured = part_stats.time_range;
                    let range = MemtableRange::new(
                        Arc::new(MemtableRangeContext::new(
                            self.id,
                            Box::new(BulkRangeIterBuilder {
                                part: part.clone().without_remainder_shapes()?,
                                context: context.clone(),
                                sequence,
                                charges: vec![tracked.memory.clone()],
                            }),
                            predicate.clone(),
                        )),
                        part_stats,
                    )
                    .with_has_fixed_rows(has_fixed_rows);
                    let range = match captured {
                        Some(time_range) => range.with_captured_time_range(time_range),
                        None => range,
                    };
                    ranges.insert(range_id, range);
                    range_id += 1;
                }
            } else if !bulk_parts.unordered_part.is_empty()
                && let Some(unordered_bulk_part) =
                    bulk_parts.unordered_part.to_bulk_part(&self.metadata)?
            {
                // Sorting a single part returns its original batch.
                let mut part_stats = match bulk_parts.unordered_part.parts() {
                    [one] => unordered_bulk_part.stats_with_sizes(
                        &self.metadata,
                        one.memory.retained,
                        one.memory.decoded,
                    ),
                    _ => unordered_bulk_part.to_memtable_stats(&self.metadata),
                };
                part_stats.put_only = put_only;
                let captured = part_stats.time_range;
                let matches_region_partition = has_fixed_rows
                    && predicate.region_partition_expr().is_some_and(|expr| {
                        let pk_bounds = pk_codec.as_deref().and_then(|codec| {
                            unordered_bulk_part
                                .first_dense_pk_bounds_with_codec(&self.metadata, codec)
                        });
                        region_partition_holds(
                            expr,
                            &self.metadata,
                            captured,
                            pk_bounds.as_ref().map(|(l, h)| (l, h)),
                        )
                    });
                let range = MemtableRange::new(
                    Arc::new(MemtableRangeContext::new(
                        self.id,
                        Box::new(BulkRangeIterBuilder {
                            part: if preserve_remainder_shapes {
                                unordered_bulk_part
                            } else {
                                unordered_bulk_part.without_remainder_shapes()?
                            },
                            context: context.clone(),
                            sequence,
                            // The sorted part may share buffers with the buffered writes.
                            charges: bulk_parts
                                .unordered_part
                                .parts()
                                .iter()
                                .map(|p| p.memory.clone())
                                .collect(),
                        }),
                        predicate.clone(),
                    )),
                    part_stats,
                )
                .with_has_fixed_rows(has_fixed_rows)
                .with_matches_region_partition(matches_region_partition);
                // The range reads a snapshot of the unordered part.
                let range = match captured {
                    Some(time_range) => range.with_captured_time_range(time_range),
                    None => range,
                };
                ranges.insert(range_id, range);
                range_id += 1;
            }

            // Adds ranges for all parts
            for part_wrapper in bulk_parts.parts.iter() {
                // Skips empty parts
                if part_wrapper.part.num_rows() == 0 {
                    continue;
                }

                let mut part_stats = part_wrapper
                    .part
                    .to_memtable_stats(&self.metadata, &part_wrapper.charge);
                part_stats.put_only = put_only;
                let charges = vec![part_wrapper.charge.clone()];
                let captured = part_stats.time_range;
                let matches_region_partition = has_fixed_rows
                    && predicate.region_partition_expr().is_some_and(|expr| {
                        let pk_bounds = pk_codec.as_deref().and_then(|codec| {
                            part_wrapper
                                .part
                                .first_dense_pk_bounds_with_codec(&self.metadata, codec)
                        });
                        region_partition_holds(
                            expr,
                            &self.metadata,
                            captured,
                            pk_bounds.as_ref().map(|(l, h)| (l, h)),
                        )
                    });
                let iter_builder: Box<dyn IterBuilder> = match &part_wrapper.part {
                    PartToMerge::Bulk { part, .. } => Box::new(BulkRangeIterBuilder {
                        part: if preserve_remainder_shapes {
                            part.clone()
                        } else {
                            part.clone().without_remainder_shapes()?
                        },
                        context: context.clone(),
                        sequence,
                        charges,
                    }),
                    PartToMerge::Multi { part, .. } => Box::new(MultiBulkRangeIterBuilder {
                        part: part.clone(),
                        context: context.clone(),
                        sequence,
                        charges,
                    }),
                    PartToMerge::Encoded { part, file_id } => {
                        Box::new(EncodedBulkRangeIterBuilder {
                            file_id: *file_id,
                            part: part.clone(),
                            context: context.clone(),
                            sequence,
                            charges,
                        })
                    }
                };

                let range = MemtableRange::new(
                    Arc::new(MemtableRangeContext::new(
                        self.id,
                        iter_builder,
                        predicate.clone(),
                    )),
                    part_stats,
                )
                .with_has_fixed_rows(has_fixed_rows)
                .with_matches_region_partition(matches_region_partition);
                // Parts are immutable once added, and the range holds this one.
                let range = match captured {
                    Some(time_range) => range.with_captured_time_range(time_range),
                    None => range,
                };
                ranges.insert(range_id, range);
                range_id += 1;
            }
        }

        Ok(MemtableRanges { ranges })
    }

    fn is_empty(&self) -> bool {
        let bulk_parts = self.parts.read().unwrap();
        bulk_parts.is_empty()
    }

    fn freeze(&self) -> Result<()> {
        self.alloc_tracker.done_allocating();
        Ok(())
    }

    fn decoded_bytes(&self) -> usize {
        self.written_bytes.load(Ordering::Relaxed)
    }

    fn stats(&self) -> MemtableStats {
        // Only the parts this memtable holds: flushing it cannot free the parts readers hold.
        let (estimated_bytes, num_ranges) = {
            let bulk_parts = self.parts.read().unwrap();
            (bulk_parts.held_bytes(), bulk_parts.num_parts())
        };

        let decoded_bytes = Some(self.decoded_bytes());
        if estimated_bytes == 0 || self.num_rows.load(Ordering::Relaxed) == 0 {
            return MemtableStats {
                estimated_bytes,
                decoded_bytes,
                time_range: None,
                num_rows: 0,
                num_ranges: 0,
                max_sequence: 0,
                min_sequence: 0,
                series_count: 0,
                put_only: false,
            };
        }

        let ts_type = self
            .metadata
            .time_index_column()
            .column_schema
            .data_type
            .clone()
            .as_timestamp()
            .expect("Timestamp column must have timestamp type");
        let max_timestamp = ts_type.create_timestamp(self.max_timestamp.load(Ordering::Relaxed));
        let min_timestamp = ts_type.create_timestamp(self.min_timestamp.load(Ordering::Relaxed));

        MemtableStats {
            estimated_bytes,
            decoded_bytes,
            time_range: Some((min_timestamp, max_timestamp)),
            num_rows: self.num_rows.load(Ordering::Relaxed),
            num_ranges,
            max_sequence: self.max_sequence.load(Ordering::Relaxed),
            min_sequence: self.min_sequence.load(Ordering::Relaxed),
            series_count: self.estimated_series_count(),
            put_only: !self.has_delete.load(Ordering::SeqCst),
        }
    }

    fn min_sequence(&self) -> SequenceNumber {
        if self.num_rows.load(Ordering::Relaxed) == 0 {
            return 0;
        }
        self.min_sequence.load(Ordering::Relaxed)
    }

    fn fork(&self, id: MemtableId, metadata: &RegionMetadataRef) -> MemtableRef {
        self.fork_inner(id, metadata)
    }

    fn update_narthex_tags(&self, metadata: &RegionMetadataRef) {
        debug_assert!(self.narthex_format);
        let mut parts = self
            .parts
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        parts.narthex_metadata = Some(metadata.clone());
    }

    fn compact(&self, for_flush: bool) -> Result<()> {
        let mut compactor = self.compactor.lock().unwrap();

        if for_flush {
            return Ok(());
        }

        compactor.merge_parts(
            &self.parts,
            &self.metadata,
            !self.append_mode,
            self.merge_mode,
            &self.alloc_tracker,
        )
    }
}

impl BulkMemtable {
    fn fork_inner(&self, id: MemtableId, metadata: &RegionMetadataRef) -> Arc<BulkMemtable> {
        Arc::new(Self::new_with_row_group_size_and_encoding(
            id,
            self.config.clone(),
            metadata.clone(),
            self.alloc_tracker.write_buffer_manager(),
            self.compact_dispatcher.clone(),
            self.append_mode,
            self.merge_mode,
            self.row_group_size,
            self.float_field_encoding,
            self.narthex_format,
        ))
    }

    /// Creates a new BulkMemtable with the default row group size.
    pub fn new(
        id: MemtableId,
        config: BulkMemtableConfig,
        metadata: RegionMetadataRef,
        write_buffer_manager: Option<WriteBufferManagerRef>,
        compact_dispatcher: Option<Arc<CompactDispatcher>>,
        append_mode: bool,
        merge_mode: MergeMode,
    ) -> Self {
        Self::new_with_row_group_size_and_encoding(
            id,
            config,
            metadata,
            write_buffer_manager,
            compact_dispatcher,
            append_mode,
            merge_mode,
            DEFAULT_ROW_GROUP_SIZE,
            FloatFieldEncoding::default(),
            false,
        )
    }

    /// Creates a new BulkMemtable with the given row group size, float encoding and
    /// Narthex format flag.
    #[allow(clippy::too_many_arguments)]
    fn new_with_row_group_size_and_encoding(
        id: MemtableId,
        config: BulkMemtableConfig,
        metadata: RegionMetadataRef,
        write_buffer_manager: Option<WriteBufferManagerRef>,
        compact_dispatcher: Option<Arc<CompactDispatcher>>,
        append_mode: bool,
        merge_mode: MergeMode,
        row_group_size: usize,
        float_field_encoding: FloatFieldEncoding,
        narthex_format: bool,
    ) -> Self {
        let config = config.sanitize();
        let region_id = metadata.region_id;
        Self {
            id,
            config: config.clone(),
            parts: Arc::new(RwLock::new(BulkParts::default())),
            metadata,
            alloc_tracker: Arc::new(AllocTracker::new(write_buffer_manager)),
            max_timestamp: AtomicI64::new(i64::MIN),
            min_timestamp: AtomicI64::new(i64::MAX),
            max_sequence: AtomicU64::new(0),
            min_sequence: AtomicU64::new(u64::MAX),
            num_rows: AtomicUsize::new(0),
            written_bytes: AtomicUsize::new(0),
            compactor: Arc::new(Mutex::new(
                MemtableCompactor::new(region_id, id, config, row_group_size, float_field_encoding)
                    .with_narthex_format(narthex_format),
            )),
            compact_dispatcher,
            compacting: Arc::new(AtomicBool::new(false)),
            possibly_flushed: AtomicBool::new(false),
            has_delete: AtomicBool::new(false),
            append_mode,
            merge_mode,
            row_group_size,
            float_field_encoding,
            narthex_format,
        }
    }

    /// Sets the unordered part threshold (for testing).
    #[cfg(test)]
    pub fn set_unordered_part_threshold(&self, threshold: usize) {
        self.parts
            .write()
            .unwrap()
            .unordered_part
            .set_threshold(threshold);
    }

    /// Sets the unordered part compact threshold (for testing).
    #[cfg(test)]
    pub fn set_unordered_part_compact_threshold(&self, compact_threshold: usize) {
        self.parts
            .write()
            .unwrap()
            .unordered_part
            .set_compact_threshold(compact_threshold);
    }

    /// Updates memtable stats.
    ///
    /// Please update this inside the write lock scope.
    fn update_stats(&self, stats: WriteMetrics) {
        self.max_timestamp
            .fetch_max(stats.max_ts, Ordering::Relaxed);
        self.min_timestamp
            .fetch_min(stats.min_ts, Ordering::Relaxed);
        self.max_sequence
            .fetch_max(stats.max_sequence, Ordering::Relaxed);
        self.min_sequence
            .fetch_min(stats.min_sequence, Ordering::Relaxed);
        self.num_rows.fetch_add(stats.num_rows, Ordering::Relaxed);
        self.written_bytes
            .fetch_add(stats.key_bytes + stats.value_bytes, Ordering::Relaxed);
    }

    /// Returns the estimated time series count.
    fn estimated_series_count(&self) -> usize {
        let bulk_parts = self.parts.read().unwrap();
        bulk_parts
            .parts
            .iter()
            .map(|part_wrapper| part_wrapper.part.series_count())
            .sum()
    }

    /// Schedules at most one write-triggered compaction at a time.
    fn schedule_compact(&self) {
        if self.config.max_merge_groups == 0 || self.compacting.load(Ordering::Relaxed) {
            return;
        }
        if !self
            .parts
            .read()
            .unwrap()
            .may_merge_parts(self.config.merge_threshold)
        {
            return;
        }
        let Some(guard) = CompactTaskGuard::try_new(self.compacting.clone()) else {
            return;
        };
        if let Some(dispatcher) = &self.compact_dispatcher {
            let task = MemCompactTask {
                metadata: self.metadata.clone(),
                parts: self.parts.clone(),
                _guard: guard,
                compactor: self.compactor.clone(),
                alloc_tracker: self.alloc_tracker.clone(),
                append_mode: self.append_mode,
                merge_mode: self.merge_mode,
            };

            dispatcher.dispatch_compact(task);
        } else {
            // Uses synchronous compaction if no dispatcher is available.
            if let Err(e) = self.compact(false) {
                common_telemetry::error!(e; "Failed to compact table");
            }
        }
    }
}

/// Iterator builder for bulk range
pub struct BulkRangeIterBuilder {
    pub part: BulkPart,
    pub context: Arc<BulkIterContext>,
    pub sequence: Option<SequenceRange>,
    /// Keeps the write buffer charged for the part while the range or its iterators are alive.
    charges: Vec<Arc<BatchMemory>>,
}

/// Iterator builder for multi bulk range
struct MultiBulkRangeIterBuilder {
    part: MultiBulkPart,
    context: Arc<BulkIterContext>,
    sequence: Option<SequenceRange>,
    /// Keeps the write buffer charged for the part while the range or its iterators are alive.
    charges: Vec<Arc<BatchMemory>>,
}

impl IterBuilder for BulkRangeIterBuilder {
    #[cfg(feature = "enterprise")]
    fn filters_unmerged_versions(&self) -> bool {
        // Coalescing raw writes sorts them without deduplicating them.
        self.sequence.is_some()
    }

    fn primary_keys(&self) -> Option<BoxedPrimaryKeyIterator> {
        // Coalesced writes can straddle the leader view. Filter before
        // collapsing repeated keys so an older visible row keeps its series.
        let sequence = self.sequence.filter(
            |range| !matches!(range, SequenceRange::LtEq { max } if self.part.sequence <= *max),
        );
        Some(charged(
            part::bulk_primary_keys(&self.part.batch, sequence)?,
            &self.charges,
        ))
    }

    fn build(&self, _metrics: Option<MemScanMetrics>) -> Result<BoxedBatchIterator> {
        UnsupportedOperationSnafu {
            err_msg: "BatchIterator is not supported for bulk memtable",
        }
        .fail()
    }

    fn is_record_batch(&self) -> bool {
        true
    }

    fn build_record_batch(
        &self,
        _time_range: Option<(Timestamp, Timestamp)>,
        metrics: Option<MemScanMetrics>,
    ) -> Result<BoxedRecordBatchIterator> {
        let metadata = self.context.read_format().metadata();
        if should_prune_bulk_part(&self.part.batch, &self.context, metadata) {
            return Ok(Box::new(std::iter::empty()));
        }

        let series_count = self.part.estimated_series_count();
        let iter = BulkPartBatchIter::from_single(
            self.part.batch.clone(),
            self.context.clone(),
            self.sequence,
            series_count,
            metrics,
        );

        Ok(charged(iter, &self.charges))
    }

    fn record_batch_schema_hint(&self) -> Option<SchemaRef> {
        Some(self.part.schema())
    }

    fn encoded_range(&self) -> Option<EncodedRange> {
        None
    }
}

impl IterBuilder for MultiBulkRangeIterBuilder {
    fn primary_keys(&self) -> Option<BoxedPrimaryKeyIterator> {
        Some(charged(self.part.primary_keys()?, &self.charges))
    }

    fn build(&self, _metrics: Option<MemScanMetrics>) -> Result<BoxedBatchIterator> {
        UnsupportedOperationSnafu {
            err_msg: "BatchIterator is not supported for multi bulk memtable",
        }
        .fail()
    }

    fn is_record_batch(&self) -> bool {
        true
    }

    fn build_record_batch(
        &self,
        _time_range: Option<(Timestamp, Timestamp)>,
        metrics: Option<MemScanMetrics>,
    ) -> Result<BoxedRecordBatchIterator> {
        match self
            .part
            .read(self.context.clone(), self.sequence, metrics)?
        {
            Some(iter) => Ok(charged(iter, &self.charges)),
            // All batches were pruned by the predicate. Return an empty iterator.
            None => Ok(Box::new(std::iter::empty())),
        }
    }

    fn record_batch_schema_hint(&self) -> Option<SchemaRef> {
        self.part.schemas().next()
    }

    fn encoded_range(&self) -> Option<EncodedRange> {
        None
    }
}

/// Iterator builder for encoded bulk range
struct EncodedBulkRangeIterBuilder {
    file_id: FileId,
    part: EncodedBulkPart,
    context: Arc<BulkIterContext>,
    sequence: Option<SequenceRange>,
    /// Keeps the write buffer charged for the part while the range or its iterators are alive.
    charges: Vec<Arc<BatchMemory>>,
}

impl IterBuilder for EncodedBulkRangeIterBuilder {
    fn build(&self, _metrics: Option<MemScanMetrics>) -> Result<BoxedBatchIterator> {
        UnsupportedOperationSnafu {
            err_msg: "BatchIterator is not supported for encoded bulk memtable",
        }
        .fail()
    }

    fn is_record_batch(&self) -> bool {
        true
    }

    fn build_record_batch(
        &self,
        _time_range: Option<(Timestamp, Timestamp)>,
        metrics: Option<MemScanMetrics>,
    ) -> Result<BoxedRecordBatchIterator> {
        if let Some(iter) = self
            .part
            .read(self.context.clone(), self.sequence, metrics)?
        {
            Ok(charged(iter, &self.charges))
        } else {
            // Return an empty iterator if no data to read
            Ok(Box::new(std::iter::empty()))
        }
    }

    #[cfg(feature = "enterprise")]
    fn build_selected(
        &self,
        ids: Arc<[crate::series_index::MetricSeriesId]>,
    ) -> Option<BoxedRecordBatchIterator> {
        let iter = self.part.read_narthex(
            self.context.clone(),
            self.sequence,
            None,
            crate::series_index::format::SampleSelection::SelectedIds(ids),
        )?;
        Some(charged(iter, &self.charges))
    }

    fn record_batch_schema_hint(&self) -> Option<SchemaRef> {
        Some(self.part.schema())
    }

    fn encoded_range(&self) -> Option<EncodedRange> {
        Some(EncodedRange {
            data: self.part.encoded_data(),
            sst_info: self.part.to_sst_info(self.file_id)?,
            _charges: self.charges.clone(),
        })
    }
}

/// Iterator that keeps the write buffer charges of the parts it reads.
struct ChargedIter<I> {
    iter: I,
    _charges: Vec<Arc<BatchMemory>>,
}

impl<I: Iterator> Iterator for ChargedIter<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        self.iter.next()
    }
}

fn charged<I: Iterator + Send + 'static>(
    iter: I,
    charges: &[Arc<BatchMemory>],
) -> Box<dyn Iterator<Item = I::Item> + Send> {
    Box::new(ChargedIter {
        iter,
        _charges: charges.to_vec(),
    })
}

#[derive(Clone)]
struct BulkPartWrapper {
    /// The part to store. It already contains the file id.
    part: PartToMerge,
    /// Whether this part is currently being merged.
    merging: bool,
    /// Write buffer charge of the part, shared with the ranges that read it.
    charge: Arc<BatchMemory>,
}

impl BulkPartWrapper {
    fn track(part: PartToMerge, tracker: &Arc<AllocTracker>, source: &mut Derivation<'_>) -> Self {
        let charge = match &part {
            PartToMerge::Bulk { part, .. } => {
                source.track(std::slice::from_ref(&part.batch), tracker)
            }
            PartToMerge::Multi { part, .. } => {
                source.track_with_overhead(&part.batches, tracker, part.stats_size())
            }
            PartToMerge::Encoded { part, .. } => {
                // The encoded part also retains its parsed Parquet metadata.
                let metadata = part.parquet_metadata().map_or(0, |m| m.memory_size());
                BatchMemory::encoded(tracker.charge(part.size_bytes().saturating_add(metadata)))
            }
        };
        Self {
            part,
            merging: false,
            charge,
        }
    }

    fn estimated_size(&self) -> usize {
        match &self.part {
            PartToMerge::Encoded { part, .. } => part.size_bytes(),
            _ => self.charge.retained,
        }
    }

    fn uncompressed_size(&self) -> u64 {
        match &self.part {
            PartToMerge::Encoded { part, .. } => part.decoded_size(),
            _ => self.charge.decoded as u64,
        }
    }

    /// Returns the file id of this part.
    fn file_id(&self) -> FileId {
        self.part.file_id()
    }
}

/// Enum to wrap different types of parts for unified merging.
#[derive(Clone)]
enum PartToMerge {
    /// Raw bulk part.
    Bulk { part: BulkPart, file_id: FileId },
    /// Multiple bulk parts.
    Multi {
        part: MultiBulkPart,
        file_id: FileId,
    },
    /// Encoded bulk part.
    Encoded {
        part: EncodedBulkPart,
        file_id: FileId,
    },
}

impl PartToMerge {
    /// Gets the file ID of this part.
    fn file_id(&self) -> FileId {
        match self {
            PartToMerge::Bulk { file_id, .. } => *file_id,
            PartToMerge::Multi { file_id, .. } => *file_id,
            PartToMerge::Encoded { file_id, .. } => *file_id,
        }
    }

    /// Gets the minimum timestamp of this part.
    fn min_timestamp(&self) -> i64 {
        match self {
            PartToMerge::Bulk { part, .. } => part.min_timestamp,
            PartToMerge::Multi { part, .. } => part.min_timestamp(),
            PartToMerge::Encoded { part, .. } => part.metadata().min_timestamp,
        }
    }

    /// Gets the maximum timestamp of this part.
    fn max_timestamp(&self) -> i64 {
        match self {
            PartToMerge::Bulk { part, .. } => part.max_timestamp,
            PartToMerge::Multi { part, .. } => part.max_timestamp(),
            PartToMerge::Encoded { part, .. } => part.metadata().max_timestamp,
        }
    }

    /// Gets the number of rows in this part.
    fn num_rows(&self) -> usize {
        match self {
            PartToMerge::Bulk { part, .. } => part.num_rows(),
            PartToMerge::Multi { part, .. } => part.num_rows(),
            PartToMerge::Encoded { part, .. } => part.metadata().num_rows,
        }
    }

    /// Returns the lower bound of input sequences.
    fn min_sequence(&self) -> SequenceNumber {
        match self {
            PartToMerge::Bulk { part, .. } => part.min_sequence,
            PartToMerge::Multi { part, .. } => part.min_sequence(),
            PartToMerge::Encoded { part, .. } => part.metadata().min_sequence,
        }
    }

    /// Gets the maximum sequence number of this part.
    fn max_sequence(&self) -> u64 {
        match self {
            PartToMerge::Bulk { part, .. } => part.sequence,
            PartToMerge::Multi { part, .. } => part.max_sequence(),
            PartToMerge::Encoded { part, .. } => part.metadata().max_sequence,
        }
    }

    /// Gets the estimated series count in this part.
    fn series_count(&self) -> usize {
        match self {
            PartToMerge::Bulk { part, .. } => part.estimated_series_count(),
            PartToMerge::Multi { part, .. } => part.series_count(),
            PartToMerge::Encoded { part, .. } => part.metadata().num_series as usize,
        }
    }

    /// Returns true if this is an encoded part.
    fn is_encoded(&self) -> bool {
        matches!(self, PartToMerge::Encoded { .. })
    }

    /// Extracts inclusive bounds of the leading dense primary key column.
    fn first_dense_pk_bounds_with_codec(
        &self,
        metadata: &store_api::metadata::RegionMetadata,
        converter: &dyn PrimaryKeyCodec,
    ) -> Option<(datatypes::value::Value, datatypes::value::Value)> {
        match self {
            PartToMerge::Bulk { part, .. } => {
                part.first_dense_pk_bounds_with_codec(metadata, converter)
            }
            PartToMerge::Multi { part, .. } => {
                part.first_dense_pk_bounds_with_codec(metadata, converter)
            }
            PartToMerge::Encoded { part, .. } => {
                part.first_dense_pk_bounds_with_codec(metadata, converter)
            }
        }
    }

    /// Include both the decoded average and any wider Parquet row group.
    fn batch_size_statistics(&self, decoded_bytes: u64) -> impl Iterator<Item = (u64, u64)> {
        let widest = match self {
            PartToMerge::Encoded { part, .. } => part
                .parquet_metadata()
                .and_then(|metadata| widest_row_group_statistic(metadata)),
            _ => None,
        };
        std::iter::once((self.num_rows() as u64, decoded_bytes)).chain(widest)
    }

    /// Converts this part to `MemtableStats`.
    fn to_memtable_stats(
        &self,
        region_metadata: &RegionMetadataRef,
        memory: &BatchMemory,
    ) -> MemtableStats {
        match self {
            PartToMerge::Bulk { part, .. } => {
                part.stats_with_sizes(region_metadata, memory.retained, memory.decoded)
            }
            PartToMerge::Multi { part, .. } => {
                part.stats_with_sizes(region_metadata, memory.retained, memory.decoded)
            }
            PartToMerge::Encoded { part, .. } => part.to_memtable_stats(),
        }
    }

    /// Returns the Arrow schema of the record batches contained in this [`PartToMerge`].
    fn arrow_schema(&self) -> SchemaRef {
        match self {
            PartToMerge::Bulk { part, .. } => {
                datatypes::vectors::json::strip_remainder_shape_schema(&part.schema())
            }
            // A MultiBulkPart is built from batches that have already been aligned, so
            // all contained batches are expected to share the same arrow schema.
            PartToMerge::Multi { part, .. } => part
                .schemas()
                .next()
                .expect("MultiBulkPart must contain at least one record batch"),
            PartToMerge::Encoded { part, .. } => part.schema(),
        }
    }

    /// Creates a record batch iterator for this part.
    fn create_iterator(
        &self,
        context: Arc<BulkIterContext>,
        plans: Arc<Json2RewritePlans>,
    ) -> Result<Option<BoxedRecordBatchIterator>> {
        let iter = match self {
            PartToMerge::Bulk { part, .. } => {
                let series_count = part.estimated_series_count();
                // A merged part carries no in-memory JSON2 shapes.
                let part = part.clone().without_remainder_shapes()?;
                let iter = BulkPartBatchIter::from_single(
                    part.batch,
                    context,
                    None, // No sequence filter for merging
                    series_count,
                    None, // No metrics for merging
                );
                Some(Box::new(iter) as BoxedRecordBatchIterator)
            }
            PartToMerge::Multi { part, .. } => part.read(context, None, None)?,
            PartToMerge::Encoded { part, .. } => part.read(context, None, None)?,
        };
        if plans.is_empty() {
            Ok(iter)
        } else {
            Ok(iter.map(|x| {
                Box::new(x.map(move |batch| rewrite_json2_batch(batch?, &plans)))
                    as BoxedRecordBatchIterator
            }))
        }
    }
}

struct MemtableCompactor {
    region_id: RegionId,
    memtable_id: MemtableId,
    /// Configuration for the bulk memtable.
    config: BulkMemtableConfig,
    /// Max number of rows in a parquet row group for encoded parts.
    row_group_size: usize,
    float_field_encoding: FloatFieldEncoding,
    narthex_format: bool,
}

impl MemtableCompactor {
    fn with_narthex_format(mut self, narthex_format: bool) -> Self {
        self.narthex_format = narthex_format;
        self
    }

    /// Creates a new MemtableCompactor.
    fn new(
        region_id: RegionId,
        memtable_id: MemtableId,
        config: BulkMemtableConfig,
        row_group_size: usize,
        float_field_encoding: FloatFieldEncoding,
    ) -> Self {
        Self {
            region_id,
            memtable_id,
            config,
            row_group_size,
            float_field_encoding,
            narthex_format: false,
        }
    }

    /// Merges parts (bulk and encoded) and then encodes the result.
    fn merge_parts(
        &mut self,
        bulk_parts: &RwLock<BulkParts>,
        metadata: &RegionMetadataRef,
        dedup: bool,
        merge_mode: MergeMode,
        alloc_tracker: &Arc<AllocTracker>,
    ) -> Result<()> {
        let start = Instant::now();

        // A queued task may predate an ADD. Capture the dictionary and the parts
        // under the same lock so a new key is never encoded with old ordinals.
        let (metadata, collected) = {
            let mut parts = bulk_parts.write().unwrap();
            let metadata = parts.narthex_metadata.as_ref().unwrap_or(metadata).clone();
            let collected = parts.collect_parts_to_merge(
                self.config.merge_threshold,
                self.config.max_merge_groups,
                self.config.encode_bytes_threshold,
            );
            (metadata, collected)
        };

        if collected.groups.is_empty() {
            return Ok(());
        }

        // Collect all file IDs for tracking
        let merged_file_ids: HashSet<FileId> = collected
            .groups
            .iter()
            .flatten()
            .map(|part| part.file_id())
            .collect();
        let mut guard = MergingFlagsGuard::new(bulk_parts, &merged_file_ids);

        let num_groups = collected.groups.len();
        let num_parts: usize = collected.groups.iter().map(|g| g.len()).sum();

        let encode_row_threshold = self.config.encode_row_threshold;
        let encode_bytes_threshold = self.config.encode_bytes_threshold;
        let row_group_size = self.row_group_size;
        let float_field_encoding = self.float_field_encoding;

        // Merge all groups in parallel
        let merged_parts = collected
            .groups
            .par_iter()
            .map(|group| {
                Self::merge_parts_group(
                    group,
                    &metadata,
                    dedup,
                    merge_mode,
                    encode_row_threshold,
                    encode_bytes_threshold,
                    row_group_size,
                    float_field_encoding,
                    self.narthex_format,
                )
            })
            .collect::<Result<Vec<Option<MergedPart>>>>()?;

        let (installed, total_output_rows) =
            BulkParts::prepare_merged_parts(merged_parts, &collected.groups, alloc_tracker);
        {
            let mut parts = bulk_parts.write().expect("bulk parts lock poisoned");
            parts.replace_merged(&merged_file_ids, installed);
        }

        guard.mark_success();

        common_telemetry::debug!(
            "BulkMemtable {} {} concurrent compact {} groups, {} parts, {} rows, cost: {:?}",
            self.region_id,
            self.memtable_id,
            num_groups,
            num_parts,
            total_output_rows,
            start.elapsed()
        );

        Ok(())
    }

    /// Merges a group of parts into a single part (either MultiBulkPart or EncodedBulkPart).
    #[allow(clippy::too_many_arguments)]
    fn merge_parts_group(
        parts_to_merge: &[BulkPartWrapper],
        metadata: &RegionMetadataRef,
        dedup: bool,
        merge_mode: MergeMode,
        encode_row_threshold: usize,
        encode_bytes_threshold: usize,
        row_group_size: usize,
        float_field_encoding: FloatFieldEncoding,
        narthex_format: bool,
    ) -> Result<Option<MergedPart>> {
        if parts_to_merge.is_empty() {
            return Ok(None);
        }

        // Calculates timestamp bounds and statistics for merged data
        let min_timestamp = parts_to_merge
            .iter()
            .map(|p| p.part.min_timestamp())
            .min()
            .unwrap_or(i64::MAX);
        let max_timestamp = parts_to_merge
            .iter()
            .map(|p| p.part.max_timestamp())
            .max()
            .unwrap_or(i64::MIN);
        let min_sequence = parts_to_merge
            .iter()
            .map(|p| p.part.min_sequence())
            .min()
            .unwrap_or(0);
        let max_sequence = parts_to_merge
            .iter()
            .map(|p| p.part.max_sequence())
            .max()
            .unwrap_or(0);

        // Collects statistics from parts before creating iterators
        let estimated_total_rows: usize = parts_to_merge.iter().map(|p| p.part.num_rows()).sum();
        let estimated_total_bytes: usize = parts_to_merge.iter().map(|p| p.estimated_size()).sum();
        // Encoded parts report compressed sizes; row group sizing needs uncompressed bytes.
        let mut uncompressed_total_bytes = 0;
        let batch_size = estimate_batch_size(parts_to_merge.iter().flat_map(|wrapper| {
            let bytes = wrapper.uncompressed_size();
            uncompressed_total_bytes += bytes;
            wrapper.part.batch_size_statistics(bytes)
        }));
        let estimated_series_count = parts_to_merge
            .iter()
            .map(|p| p.part.series_count())
            .max()
            .unwrap_or(0);

        let context = Arc::new(BulkIterContext::new(
            metadata.clone(),
            None, // No column projection for merging
            None, // No predicate for merging
            true,
            batch_size,
        )?);

        let schemas = parts_to_merge
            .iter()
            .map(|p| (p.part.arrow_schema(), p.part.num_rows() as u64))
            .collect::<Vec<_>>();
        let plans = Arc::new(collect_json2_rewrite_plans(metadata, &schemas)?);

        debug_assert!(parts_to_merge.windows(2).all(|w| rewrite_json2_schema(
            &w[0].part.arrow_schema(),
            &plans
        ) == rewrite_json2_schema(
            &w[1].part.arrow_schema(),
            &plans
        )));
        // Parts in one merge group may differ only in their JSON2 physical layouts. So every source
        // schema is therefore a valid template for producing the final target schema that has
        // the union JSON2 types (rewritten).
        let schema = rewrite_json2_schema(&parts_to_merge[0].part.arrow_schema(), &plans);

        let iterators: Vec<BoxedRecordBatchIterator> = parts_to_merge
            .iter()
            .map(|p| p.part.create_iterator(context.clone(), plans.clone()))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();

        if iterators.is_empty() {
            return Ok(None);
        }

        let merged_iter = FlatMergeIterator::new(schema.clone(), iterators, batch_size)?;

        let boxed_iter: BoxedRecordBatchIterator = if dedup {
            match merge_mode {
                MergeMode::LastRow => {
                    let dedup_iter = FlatDedupIterator::new(merged_iter, FlatLastRow::new(false));
                    Box::new(dedup_iter)
                }
                MergeMode::LastNonNull => {
                    let field_column_start = field_column_start(metadata, schema.fields().len());

                    let dedup_iter = FlatDedupIterator::new(
                        merged_iter,
                        FlatLastNonNull::new(field_column_start, false),
                    );
                    Box::new(dedup_iter)
                }
            }
        } else {
            Box::new(merged_iter)
        };

        // Encode as EncodedBulkPart if rows exceed row threshold OR bytes exceed bytes threshold
        if estimated_total_rows > encode_row_threshold
            || estimated_total_bytes > encode_bytes_threshold
        {
            let encoder = BulkPartEncoder::new_with_float_field_encoding(
                metadata.clone(),
                row_group_size_for(
                    estimated_total_rows as u64,
                    uncompressed_total_bytes,
                    row_group_size,
                ),
                float_field_encoding,
            )?
            .with_narthex_format(narthex_format)
            .with_dedup_mode(dedup.then_some(merge_mode));
            let mut metrics = BulkPartEncodeMetrics::default();
            let encoded_part = encoder.encode_record_batch_iter(
                boxed_iter,
                schema,
                min_timestamp,
                max_timestamp,
                min_sequence..=max_sequence,
                &mut metrics,
            )?;

            common_telemetry::trace!("merge_parts_group metrics: {:?}", metrics);

            Ok(encoded_part.map(MergedPart::Encoded))
        } else {
            // Otherwise, collect into MultiBulkPart
            let mut batches = Vec::new();
            let mut actual_total_rows = 0;

            for batch_result in boxed_iter {
                let batch = batch_result?;
                actual_total_rows += batch.num_rows();
                batches.push(batch);
            }

            if actual_total_rows == 0 {
                return Ok(None);
            }

            let multi_part = MultiBulkPart::new(
                batches,
                min_timestamp,
                max_timestamp,
                min_sequence,
                max_sequence,
                estimated_series_count,
                metadata,
            );

            common_telemetry::trace!(
                "merge_parts_group created MultiBulkPart: rows={}, batches={}",
                actual_total_rows,
                multi_part.num_batches()
            );

            Ok(Some(MergedPart::Multi(multi_part)))
        }
    }
}

/// Keeps the compaction flag set while queued or running and clears it on drop,
/// including failures and cancellation while waiting for a dispatcher permit.
struct CompactTaskGuard(Arc<AtomicBool>);

impl CompactTaskGuard {
    fn try_new(compacting: Arc<AtomicBool>) -> Option<Self> {
        // The compactor mutex protects merging; this flag only avoids duplicate tasks.
        compacting
            .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .ok()
            .map(|_| Self(compacting))
    }
}

impl Drop for CompactTaskGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// A memtable compact task to run in background.
struct MemCompactTask {
    metadata: RegionMetadataRef,
    parts: Arc<RwLock<BulkParts>>,
    _guard: CompactTaskGuard,
    /// Compactor for merging bulk parts
    compactor: Arc<Mutex<MemtableCompactor>>,
    /// Memory accounting of the memtable, which charges the merged parts.
    alloc_tracker: Arc<AllocTracker>,
    /// Whether the append mode is enabled
    append_mode: bool,
    /// Mode to handle duplicate rows while merging
    merge_mode: MergeMode,
}

impl MemCompactTask {
    fn compact(&self) -> Result<()> {
        self.compactor.lock().unwrap().merge_parts(
            &self.parts,
            &self.metadata,
            !self.append_mode,
            self.merge_mode,
            &self.alloc_tracker,
        )
    }
}

/// Scheduler to run compact tasks in background.
#[derive(Debug)]
pub struct CompactDispatcher {
    semaphore: Arc<Semaphore>,
}

impl CompactDispatcher {
    /// Creates a new dispatcher with the given number of max concurrent tasks.
    pub fn new(permits: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(permits)),
        }
    }

    /// Dispatches a compact task to run in background.
    fn dispatch_compact(&self, task: MemCompactTask) {
        let semaphore = self.semaphore.clone();
        common_runtime::spawn_global(async move {
            let Ok(permit) = semaphore.acquire_owned().await else {
                return;
            };

            common_runtime::spawn_blocking_global(move || {
                // The async task above returns as soon as the blocking task is
                // submitted, so the permit has to travel with it to bound the
                // compaction that actually runs.
                let _permit = permit;
                if let Err(e) = task.compact() {
                    common_telemetry::error!(e; "Failed to compact memtable, region: {}", task.metadata.region_id);
                }
            });
        });
    }
}

/// Builder to build a [BulkMemtable].
#[derive(Debug)]
pub struct BulkMemtableBuilder {
    /// Configuration for the bulk memtable.
    config: BulkMemtableConfig,
    write_buffer_manager: Option<WriteBufferManagerRef>,
    compact_dispatcher: Option<Arc<CompactDispatcher>>,
    append_mode: bool,
    merge_mode: MergeMode,
    /// Max number of rows in a parquet row group for encoded parts.
    row_group_size: usize,
    float_field_encoding: FloatFieldEncoding,
    narthex_format: bool,
}

impl Default for BulkMemtableBuilder {
    fn default() -> Self {
        Self {
            config: BulkMemtableConfig::default(),
            write_buffer_manager: None,
            compact_dispatcher: None,
            append_mode: false,
            merge_mode: MergeMode::default(),
            row_group_size: DEFAULT_ROW_GROUP_SIZE,
            float_field_encoding: FloatFieldEncoding::default(),
            narthex_format: false,
        }
    }
}

impl BulkMemtableBuilder {
    pub(crate) fn with_narthex_format(mut self, narthex_format: bool) -> Self {
        self.narthex_format = narthex_format;
        self
    }

    /// Creates a new builder with specific `write_buffer_manager`.
    pub fn new(
        write_buffer_manager: Option<WriteBufferManagerRef>,
        append_mode: bool,
        merge_mode: MergeMode,
    ) -> Self {
        Self {
            write_buffer_manager,
            append_mode,
            merge_mode,
            ..Default::default()
        }
    }

    /// Sets the bulk memtable config.
    pub fn with_config(mut self, config: BulkMemtableConfig) -> Self {
        self.config = config;
        self
    }

    /// Sets the max number of rows in a parquet row group for encoded parts.
    pub fn with_row_group_size(mut self, row_group_size: usize) -> Self {
        self.row_group_size = row_group_size;
        self
    }

    pub(super) fn with_float_field_encoding(mut self, encoding: FloatFieldEncoding) -> Self {
        self.float_field_encoding = encoding;
        self
    }

    /// Sets the compact dispatcher.
    pub fn with_compact_dispatcher(mut self, compact_dispatcher: Arc<CompactDispatcher>) -> Self {
        self.compact_dispatcher = Some(compact_dispatcher);
        self
    }

    #[cfg(test)]
    pub(crate) fn config(&self) -> &BulkMemtableConfig {
        &self.config
    }
}

impl MemtableBuilder for BulkMemtableBuilder {
    fn build(&self, id: MemtableId, metadata: &RegionMetadataRef) -> MemtableRef {
        Arc::new(BulkMemtable::new_with_row_group_size_and_encoding(
            id,
            self.config.clone(),
            metadata.clone(),
            self.write_buffer_manager.clone(),
            self.compact_dispatcher.clone(),
            self.append_mode,
            self.merge_mode,
            self.row_group_size,
            self.float_field_encoding,
            self.narthex_format,
        ))
    }

    fn use_bulk_insert(&self, _metadata: &RegionMetadataRef) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::error::Error;
    use std::time::Duration;

    use api::helper::encode_json_value;
    use api::v1::value::ValueData;
    use api::v1::{BulkWalEntry, Mutation, Row, Rows, SemanticType};
    use common_error::ext::WhateverResult;
    use datatypes::arrow::array::{
        Array, ArrayRef, AsArray, LargeStringArray, StructArray, UInt32Array, new_null_array,
    };
    use datatypes::arrow::compute::{cast, take_record_batch};
    use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field, Schema, UInt64Type};
    use datatypes::data_type::ConcreteDataType;
    use datatypes::extension::json::{
        JSON2_REMAINDER_FIELD_NAME, Json2ExtensionType, Json2PhysicalLayout, JsonMetadata,
        json2_string_schema,
    };
    use datatypes::json::value::JsonValue;
    use datatypes::json::{JsonSettings, JsonTypeHint};
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::{JsonNativeType, JsonObjectType, JsonStringEncoding};
    use datatypes::vectors::json::variant::variant_to_json_values;
    use mito_codec::row_converter::build_primary_key_codec;
    use parquet::arrow::parquet_to_arrow_schema;
    use parquet::basic::{Compression, Encoding, Type as PhysicalType};
    use serde_json::json;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder, RegionMetadataRef};
    use store_api::storage::consts::{OP_TYPE_COLUMN_NAME, SEQUENCE_COLUMN_NAME};

    use super::*;
    use crate::flush::{WriteBufferManager, WriteBufferManagerImpl};
    use crate::memtable::bulk::part::{BulkPartConverter, convert_bulk_part};
    use crate::memtable::time_partition::{TimePartitions, filter_record_batch};
    use crate::memtable::version::MemtableVersion;
    use crate::read::scan_region::PredicateGroup;
    use crate::sst::parquet::flat_format::sequence_column_index;
    use crate::sst::parquet::json_align::align_query_batch;
    use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};
    use crate::test_util::memtable_util::{
        build_key_values_with_ts_seq_values, metadata_for_test, region_metadata_to_row_schema,
    };
    use crate::test_util::sst_util::{
        build_test_binary_test_region_metadata, new_record_batch_with_binary_values,
    };

    fn create_bulk_part_with_converter(
        k0: &str,
        k1: u32,
        timestamps: Vec<i64>,
        values: Vec<Option<f64>>,
        sequence: u64,
    ) -> Result<BulkPart> {
        let metadata = metadata_for_test();
        let capacity = 100;
        let primary_key_codec = build_primary_key_codec(&metadata);
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );

        let mut converter =
            BulkPartConverter::new(&metadata, schema, capacity, primary_key_codec, true);

        let key_values = build_key_values_with_ts_seq_values(
            &metadata,
            k0.to_string(),
            k1,
            timestamps.into_iter(),
            values.into_iter(),
            sequence,
        );

        converter.append_key_values(&key_values)?;
        converter.convert()
    }

    #[test]
    fn test_adaptive_encode_bytes_threshold() {
        // Below the lower bound: clamped to the default 64 MiB.
        assert_eq!(
            DEFAULT_ENCODE_BYTES_THRESHOLD,
            adaptive_encode_bytes_threshold(1024 * 1024 * 1024) // 1 GiB / 32 = 32 MiB
        );
        // In range: global_write_buffer_size / 32.
        assert_eq!(
            256 * 1024 * 1024,
            adaptive_encode_bytes_threshold(8 * 1024 * 1024 * 1024) // 8 GiB / 32 = 256 MiB
        );
        // Above the upper bound: clamped to 512 MiB.
        assert_eq!(
            MAX_ENCODE_BYTES_THRESHOLD,
            adaptive_encode_bytes_threshold(64 * 1024 * 1024 * 1024) // 64 GiB / 32 = 2 GiB
        );
    }

    #[test]
    fn test_bulk_memtable_sanitizes_zero_merge_threshold() {
        let metadata = metadata_for_test();
        let config = BulkMemtableConfig {
            merge_threshold: 0,
            ..Default::default()
        };

        let memtable =
            BulkMemtable::new(999, config, metadata, None, None, false, MergeMode::LastRow);

        assert_eq!(DEFAULT_MERGE_THRESHOLD, memtable.config.merge_threshold);
        assert_eq!(
            DEFAULT_MERGE_THRESHOLD,
            memtable.compactor.lock().unwrap().config.merge_threshold
        );
    }

    #[test]
    fn test_min_sequence_survives_mixed_parts_compaction_and_fork() {
        let metadata = metadata_for_test();
        let config = BulkMemtableConfig {
            merge_threshold: 3,
            encode_row_threshold: 1,
            encode_bytes_threshold: 1,
            ..Default::default()
        };
        let memtable = BulkMemtable::new(
            1,
            config,
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastNonNull,
        );
        memtable.set_unordered_part_threshold(0);
        for (sequence, expected_min, expected_ranges) in [(100, 100, 1), (10, 10, 2), (200, 10, 1)]
        {
            let part = create_bulk_part_with_converter(
                "a",
                1,
                vec![2000, 1000],
                vec![Some(1.0), Some(2.0)],
                sequence,
            )
            .unwrap();
            // Regular row writes produce heterogeneous parts, sorted by timestamp
            // rather than sequence. Neither the scalar nor the first row is a minimum.
            assert_eq!(sequence + 1, part.sequence);
            assert_eq!(sequence, part.min_sequence);
            let sequences = part
                .batch
                .column(sequence_column_index(part.batch.num_columns()))
                .as_primitive::<UInt64Type>();
            assert_eq!(&[sequence + 1, sequence], sequences.values().as_ref());
            memtable.write_bulk(part).unwrap();
            assert_eq!(expected_min, memtable.stats().min_sequence);
            assert_eq!(expected_min, memtable.min_sequence());
            assert_eq!(expected_ranges, memtable.stats().num_ranges);
            assert!(!memtable.compacting.load(Ordering::Relaxed));
        }
        // The third write synchronously merges all parts without a dispatcher.
        // Dedup can remove the oldest rows, but their lower bound remains safe.
        assert_eq!(10, memtable.stats().min_sequence);
        assert_eq!(201, memtable.stats().max_sequence);
        let ranges = memtable.ranges(None, RangesOptions::default()).unwrap();
        let merged = ranges.ranges.values().next().unwrap();
        assert!(merged.encoded().is_some());
        assert_eq!(10, merged.stats().min_sequence);
        let fork = memtable.fork(2, &metadata);
        assert!(fork.is_empty());
        assert_eq!(0, fork.min_sequence());
        fork.write_bulk(
            create_bulk_part_with_converter("a", 1, vec![1000], vec![Some(1.0)], 50).unwrap(),
        )
        .unwrap();
        assert_eq!(50, fork.stats().min_sequence);
        assert_eq!(50, fork.min_sequence());
    }

    #[test]
    fn test_bulk_memtable_write_read() {
        let metadata = metadata_for_test();
        let memtable = BulkMemtable::new(
            999,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );
        // Disable unordered_part for this test
        memtable.set_unordered_part_threshold(0);

        let test_data = [
            (
                "key_a",
                1u32,
                vec![1000i64, 2000i64],
                vec![Some(10.5), Some(20.5)],
                100u64,
            ),
            (
                "key_b",
                2u32,
                vec![1500i64, 2500i64],
                vec![Some(15.5), Some(25.5)],
                200u64,
            ),
            ("key_c", 3u32, vec![3000i64], vec![Some(30.5)], 300u64),
        ];

        for (k0, k1, timestamps, values, seq) in test_data.iter() {
            let part =
                create_bulk_part_with_converter(k0, *k1, timestamps.clone(), values.clone(), *seq)
                    .unwrap();
            memtable.write_bulk(part).unwrap();
        }

        let stats = memtable.stats();
        assert_eq!(5, stats.num_rows);
        assert_eq!(3, stats.num_ranges);
        assert_eq!(300, stats.max_sequence);
        assert_eq!(100, stats.min_sequence);

        let (min_ts, max_ts) = stats.time_range.unwrap();
        assert_eq!(1000, min_ts.value());
        assert_eq!(3000, max_ts.value());

        let predicate_group = PredicateGroup::new(&metadata, &[]).unwrap();
        let ranges = memtable
            .ranges(
                None,
                RangesOptions::default().with_predicate(predicate_group),
            )
            .unwrap();

        assert_eq!(3, ranges.ranges.len());
        let total_rows: usize = ranges.ranges.values().map(|r| r.stats().num_rows()).sum();
        assert_eq!(5, total_rows);

        for range in ranges.ranges.values() {
            assert!(range.num_rows() > 0);
            assert!(range.is_record_batch());

            let record_batch_iter = range.build_record_batch_iter(None, None).unwrap();

            let mut total_rows = 0;
            for batch_result in record_batch_iter {
                let batch = batch_result.unwrap();
                total_rows += batch.num_rows();
                assert!(batch.num_rows() > 0);
                assert_eq!(8, batch.num_columns());
            }
            assert_eq!(total_rows, range.num_rows());
        }
    }

    #[test]
    fn test_bulk_memtable_compact_parts_with_json2() {
        let metadata = mock_metadata_with_json2(JsonSettings::default());

        let config = BulkMemtableConfig {
            merge_threshold: 2,
            encode_row_threshold: 1,
            encode_bytes_threshold: 1,
            ..Default::default()
        };
        let memtable = BulkMemtable::new(
            999,
            config,
            metadata.clone(),
            None,
            None,
            true,
            MergeMode::LastRow,
        );
        memtable.set_unordered_part_threshold(0);

        let part1 = mock_bulk_part_with_json2(&metadata, vec![1000, 2000], 100).unwrap();
        let part2 = mock_bulk_part_with_json2(&metadata, vec![3000, 4000], 200).unwrap();

        memtable.write_bulk(part1).unwrap();
        memtable.write_bulk(part2).unwrap();
        memtable.compact(false).unwrap();

        let stats = memtable.stats();
        assert_eq!(4, stats.num_rows);
        assert_eq!(201, stats.max_sequence);

        let predicate_group = PredicateGroup::new(&metadata, &[]).unwrap();
        let opts = RangesOptions::default().with_predicate(predicate_group);
        let ranges = memtable.ranges(None, opts).unwrap();

        assert_eq!(1, ranges.ranges.len());
        let total_rows: usize = ranges.ranges.values().map(|r| r.stats().num_rows()).sum();
        assert_eq!(4, total_rows);
    }

    #[test]
    fn test_bulk_memtable_merge_bounds_json2_paths() -> WhateverResult<()> {
        let metadata = mock_metadata_with_json2(JsonSettings::try_new(vec![], Some(1))?);
        let first = mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000, 2000],
            vec![json!({"a": 1}), json!({"a": 2})],
            100,
        )?;
        let second = mock_bulk_part_with_json2_values(
            &metadata,
            vec![3000, 4000],
            vec![json!({"a": 3, "b": 3}), json!({"a": 4, "b": 4})],
            200,
        )?;
        let merged = MemtableCompactor::merge_parts_group(
            &[
                create_bulk_part_wrapper(first),
                create_bulk_part_wrapper(second),
            ],
            &metadata,
            false,
            MergeMode::LastRow,
            usize::MAX,
            usize::MAX,
            DEFAULT_ROW_GROUP_SIZE,
            FloatFieldEncoding::default(),
            false,
        )?
        .unwrap();
        let MergedPart::Multi(part) = merged else {
            unreachable!()
        };
        let schema = part.schemas().next().unwrap();
        let ArrowDataType::Struct(fields) = schema.field(0).data_type() else {
            unreachable!()
        };
        assert_eq!(
            vec![JSON2_REMAINDER_FIELD_NAME, "a"],
            fields.iter().map(|x| x.name().as_str()).collect::<Vec<_>>()
        );
        Ok(())
    }

    #[rstest::rstest]
    fn test_merge_encodes_wide_rows_into_small_row_groups(
        // Encoded inputs report compressed sizes; these values compress well.
        #[values(false, true)] encoded_inputs: bool,
    ) {
        let metadata = build_test_binary_test_region_metadata();
        let part = |seed: usize| {
            let values: Vec<Vec<u8>> = (0..20)
                .map(|i| {
                    format!("{:08}", seed * 100 + i)
                        .into_bytes()
                        .repeat(512 * 1024)
                })
                .collect();
            let batch = new_record_batch_with_binary_values("a", &values);
            let part = BulkPart {
                max_timestamp: batch.num_rows() as i64 - 1,
                min_timestamp: 0,
                sequence: 1000,
                min_sequence: 1000,
                timestamp_index: 2,
                raw_data: None,
                batch,
            };
            if encoded_inputs {
                PartToMerge::Encoded {
                    part: BulkPartEncoder::new(metadata.clone(), DEFAULT_ROW_GROUP_SIZE)
                        .unwrap()
                        .encode_part(&part)
                        .unwrap()
                        .unwrap(),
                    file_id: FileId::random(),
                }
            } else {
                PartToMerge::Bulk {
                    part,
                    file_id: FileId::random(),
                }
            }
        };

        // 40 rows of 4 MiB: a 128 MiB row group holds at most 32 of them, and their min/max
        // statistics are skipped.
        let merged = MemtableCompactor::merge_parts_group(
            &[wrap_part(part(0)), wrap_part(part(1))],
            &metadata,
            false,
            MergeMode::LastRow,
            1,
            1,
            DEFAULT_ROW_GROUP_SIZE,
            FloatFieldEncoding::default(),
            false,
        )
        .unwrap()
        .unwrap();
        let MergedPart::Encoded(part) = merged else {
            unreachable!()
        };
        let row_counts: Vec<_> = part
            .parquet_metadata()
            .unwrap()
            .row_groups()
            .iter()
            .map(|rg| rg.num_rows())
            .collect();
        assert!(row_counts.len() > 1, "{row_counts:?}");
        assert!(row_counts.iter().all(|rows| *rows <= 32), "{row_counts:?}");
        let field_index = part
            .parquet_metadata()
            .unwrap()
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .position(|column| column.name() == "field_0")
            .unwrap();
        for row_group in part.parquet_metadata().unwrap().row_groups() {
            assert!(row_group.column(field_index).statistics().is_none());
        }
    }

    #[test]
    fn test_merge_sizes_row_groups_of_repeated_values() {
        let metadata = build_test_binary_test_region_metadata();
        // Each part holds 2048 copies of one 64 KiB value: 128 MiB decoded, one value encoded.
        let part = || {
            let values = vec![vec![7u8; 64 * 1024]; 2048];
            let batch = new_record_batch_with_binary_values("a", &values);
            let part = BulkPart {
                max_timestamp: batch.num_rows() as i64 - 1,
                min_timestamp: 0,
                sequence: 1000,
                min_sequence: 1000,
                timestamp_index: 2,
                raw_data: None,
                batch,
            };
            PartToMerge::Encoded {
                part: BulkPartEncoder::new(metadata.clone(), DEFAULT_ROW_GROUP_SIZE)
                    .unwrap()
                    .encode_part(&part)
                    .unwrap()
                    .unwrap(),
                file_id: FileId::random(),
            }
        };

        let merged = MemtableCompactor::merge_parts_group(
            &[wrap_part(part()), wrap_part(part())],
            &metadata,
            false,
            MergeMode::LastRow,
            1,
            1,
            DEFAULT_ROW_GROUP_SIZE,
            FloatFieldEncoding::default(),
            false,
        )
        .unwrap()
        .unwrap();
        let MergedPart::Encoded(part) = merged else {
            unreachable!()
        };
        let row_counts: Vec<_> = part
            .parquet_metadata()
            .unwrap()
            .row_groups()
            .iter()
            .map(|rg| rg.num_rows())
            .collect();
        // A 128 MiB row group holds at most 2048 rows of 64 KiB.
        assert!(
            row_counts.iter().all(|rows| *rows <= 2048),
            "{row_counts:?}"
        );
        // The part flushes as an SST that records the decoded size for compaction admission.
        let info = part.to_sst_info(FileId::random()).unwrap();
        assert!(info.max_row_group_uncompressed_size < 1 << 20, "{info:?}");
        assert!(
            info.max_row_group_decoded_size >= 1024 * 64 * 1024,
            "{info:?}"
        );
    }

    #[test]
    fn test_unordered_parts_align_json2_layouts() -> WhateverResult<()> {
        let metadata = mock_metadata_with_json2(JsonSettings::try_new(vec![], Some(2))?);
        let memtable = BulkMemtable::new(
            42,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );
        memtable.write_bulk(mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000, 2000],
            vec![json!({"a": 1}), json!({"a": 2})],
            100,
        )?)?;
        memtable.write_bulk(mock_bulk_part_with_json2_values(
            &metadata,
            vec![3000, 4000],
            vec![json!({"b": 3}), json!({"b": 4})],
            200,
        )?)?;

        let predicate = PredicateGroup::new(&metadata, &[])?;
        let ranges = memtable.ranges(None, RangesOptions::default().with_predicate(predicate))?;
        let range = ranges.ranges.values().next().unwrap();
        let batch = range.build_record_batch_iter(None, None)?.next().unwrap()?;
        let schema = batch.schema();
        let ArrowDataType::Struct(fields) = schema.field(0).data_type() else {
            unreachable!()
        };
        assert_eq!(
            vec![JSON2_REMAINDER_FIELD_NAME],
            fields.iter().map(|x| x.name().as_str()).collect::<Vec<_>>()
        );
        // Neither path is explicit in every source; keep both opaque without losing values.
        assert_eq!(4, batch.num_rows());
        let json = datatypes::vectors::json::array::JsonArray::from(batch.column(0));
        let restored = json.project_to_v2(schema.field(0), &ArrowDataType::Binary)?;
        let restored = datatypes::vectors::json::array::JsonArray::from(&restored);
        assert_eq!(json!({"a": 1}), restored.try_get_value(0)?);
        assert_eq!(json!({"a": 2}), restored.try_get_value(1)?);
        assert_eq!(json!({"b": 3}), restored.try_get_value(2)?);
        assert_eq!(json!({"b": 4}), restored.try_get_value(3)?);
        Ok(())
    }

    #[test]
    fn test_coalesced_unordered_parts_keep_order_and_json2_values() -> WhateverResult<()> {
        let metadata = mock_metadata_with_json2(JsonSettings::try_new(vec![], Some(2))?);
        let memtable = BulkMemtable::new(
            43,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );
        // Descending timestamps so the read must sort across the coalesced part. `a` is
        // common to the first 64 fragments, so their merge may promote it; the last
        // fragment makes the read-time plan keep it opaque again.
        for i in 0..64 {
            memtable.write_bulk(mock_bulk_part_with_json2_values(
                &metadata,
                vec![(100 - i) * 1000],
                vec![json!({"a": i})],
                100 + i as u64,
            )?)?;
        }
        memtable.write_bulk(mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000],
            vec![json!({"b": 64})],
            200,
        )?)?;
        {
            let parts = memtable.parts.read().unwrap();
            assert_eq!(2, parts.unordered_part.num_parts());
        }

        let predicate = PredicateGroup::new(&metadata, &[])?;
        let ranges = memtable.ranges(None, RangesOptions::default().with_predicate(predicate))?;
        assert_eq!(1, ranges.ranges.len());
        let range = ranges.ranges.values().next().unwrap();
        let batch = range.build_record_batch_iter(None, None)?.next().unwrap()?;
        assert_eq!(65, batch.num_rows());
        let schema = batch.schema();
        let json = datatypes::vectors::json::array::JsonArray::from(batch.column(0));
        let restored = json.project_to_v2(schema.field(0), &ArrowDataType::Binary)?;
        let restored = datatypes::vectors::json::array::JsonArray::from(&restored);
        assert_eq!(json!({"b": 64}), restored.try_get_value(0)?);
        for row in 1..65 {
            assert_eq!(json!({"a": 64 - row}), restored.try_get_value(row)?);
        }
        Ok(())
    }

    #[test]
    fn test_unordered_parts_keep_json2_keys_invalid_as_hints() -> WhateverResult<()> {
        let metadata = mock_metadata_with_json2(JsonSettings::try_new(vec![], Some(2))?);
        let memtable = BulkMemtable::new(
            43,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );
        // Writes auto-expand `""`, which every fragment shares, but a hint cannot name it.
        for i in 0..2 {
            memtable.write_bulk(mock_bulk_part_with_json2_values(
                &metadata,
                vec![(10 - i) * 1000],
                vec![json!({"": i})],
                100 + i as u64,
            )?)?;
        }

        let predicate = PredicateGroup::new(&metadata, &[])?;
        let ranges = memtable.ranges(None, RangesOptions::default().with_predicate(predicate))?;
        let range = ranges.ranges.values().next().unwrap();
        let batch = range.build_record_batch_iter(None, None)?.next().unwrap()?;
        let schema = batch.schema();
        let json = datatypes::vectors::json::array::JsonArray::from(batch.column(0));
        let restored = json.project_to_v2(schema.field(0), &ArrowDataType::Binary)?;
        let restored = datatypes::vectors::json::array::JsonArray::from(&restored);
        assert_eq!(json!({"": 1}), restored.try_get_value(0)?);
        assert_eq!(json!({"": 0}), restored.try_get_value(1)?);
        Ok(())
    }

    #[test]
    fn test_bulk_memtable_counts_long_json2_strings() -> Result<()> {
        let metadata = mock_metadata_with_json2(JsonSettings::default());
        let estimated_bytes = |len: usize| -> Result<usize> {
            let memtable = BulkMemtable::new(
                42,
                BulkMemtableConfig::default(),
                metadata.clone(),
                None,
                None,
                true,
                MergeMode::LastRow,
            );
            let part = mock_bulk_part_with_json2_values(
                &metadata,
                vec![1000],
                vec![json!({"payload": {"message": "x".repeat(len)}})],
                100,
            )?;
            memtable.write_bulk(part)?;
            Ok(memtable.stats().estimated_bytes)
        };

        // Both strings exceed the 12-byte inline limit of Utf8View.
        let short = 13;
        let long = 64 * 1024;
        assert_eq!(
            estimated_bytes(long)?,
            estimated_bytes(short)? + (long - short)
        );
        Ok(())
    }

    #[test]
    fn test_json2_remainder_memory_after_coalescing() -> WhateverResult<()> {
        let message = "x".repeat(64 * 1024);
        for settings in [
            JsonSettings::try_new(vec![], Some(0))?,
            JsonSettings::default(),
        ] {
            let metadata = mock_metadata_with_json2(settings);
            let memtable = BulkMemtable::new(
                42,
                BulkMemtableConfig::default(),
                metadata.clone(),
                None,
                None,
                true,
                MergeMode::LastRow,
            );
            // A missing path in the last fragment moves the common string into the remainder.
            for i in 0..64 {
                let value = if i == 63 {
                    json!({})
                } else {
                    json!({"message": message})
                };
                memtable.write_bulk(mock_bulk_part_with_json2_values(
                    &metadata,
                    vec![1000 + i],
                    vec![value],
                    100 + i as u64,
                )?)?;
                assert_eq!(
                    memtable.alloc_tracker.bytes_allocated(),
                    memtable.stats().estimated_bytes
                );
                if i == 0 {
                    assert!(memtable.stats().estimated_bytes >= message.len());
                }
            }
            assert!(memtable.stats().estimated_bytes >= 63 * message.len());
        }
        Ok(())
    }

    #[test]
    fn test_json2_partitions_share_variant_buffers() -> Result<(), Box<dyn Error>> {
        let metadata = mock_metadata_with_json2(JsonSettings::try_new(vec![], Some(0))?);
        let part = mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000, 2000],
            vec![
                json!({"message": "x".repeat(64 * 1024)}),
                json!({"message": "small"}),
            ],
            100,
        )?;
        let small = filter_record_batch(&part, 2000, 3000)?.ok_or("missing second partition")?;
        // Either fragment on its own retains the entire backing buffer.
        assert!(small.estimated_size() < 1024);
        assert!(small.retained_size() >= 64 * 1024);
        assert!(small.decoded_size() < 1024);
        let large = filter_record_batch(&part, 1000, 2000)?.ok_or("missing first partition")?;
        assert!(large.retained_size() >= 64 * 1024);
        assert!(large.decoded_size() >= 64 * 1024);
        let buffer = |part: &BulkPart| {
            part.batch.column(0).as_struct()[JSON2_REMAINDER_FIELD_NAME].as_struct()["value"]
                .as_binary_view()
                .data_buffers()[0]
                .as_ptr()
        };
        assert_eq!(buffer(&small), buffer(&large));
        let values =
            variant_to_json_values(&small.batch.column(0).as_struct()[JSON2_REMAINDER_FIELD_NAME])?;
        assert_eq!(values, vec![Some(json!({"message": "small"}))]);
        Ok(())
    }

    // Conversion adds internal columns. Count their allocations independently of the charges.
    fn installed_bytes(
        part: &BulkPart,
        metadata: &RegionMetadataRef,
    ) -> Result<usize, Box<dyn Error>> {
        let schema = to_flat_sst_arrow_schema(
            metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );
        let converted = convert_bulk_part(
            part.clone(),
            metadata,
            build_primary_key_codec(metadata),
            schema,
            true,
        )?
        .ok_or("empty batch")?;
        let fragments = [
            filter_record_batch(&converted, 1000, 2000)?.ok_or("missing first partition")?,
            filter_record_batch(&converted, 2000, 3000)?.ok_or("missing second partition")?,
        ];
        let mut allocations = HashMap::new();
        for fragment in &fragments {
            for col in fragment.batch.columns() {
                let mut stack = vec![col.to_data()];
                while let Some(data) = stack.pop() {
                    for b in data
                        .buffers()
                        .iter()
                        .chain(data.nulls().map(|n| n.buffer()))
                    {
                        allocations.insert(b.data_ptr(), b.capacity());
                    }
                    stack.extend_from_slice(data.child_data());
                }
            }
        }
        Ok(allocations.values().sum())
    }

    #[test]
    fn test_shared_primary_key_survives_partial_flush() -> Result<(), Box<dyn Error>> {
        let metadata = metadata_for_test();
        let manager = Arc::new(WriteBufferManagerImpl::new(1 << 20));
        let builder = BulkMemtableBuilder::new(Some(manager.clone()), true, MergeMode::LastRow);
        let partitions = TimePartitions::new(
            metadata.clone(),
            Arc::new(builder),
            0,
            Some(Duration::from_secs(1)),
        );
        let key = "k".repeat(4096);
        let rows = build_key_values_with_ts_seq_values(
            &metadata,
            key.clone(),
            1,
            [1000, 2000, 3000].into_iter(),
            [Some(1.0); 3].into_iter(),
            100,
        );
        partitions.write(&rows)?;
        let mut version = MemtableVersion::new(partitions)
            .freeze_mutable(&metadata, None)?
            .ok_or("expected frozen memtables")?;
        let tables = version.immutables();
        assert_eq!(3, tables.len());
        let separate: usize = tables.iter().map(|(m, _)| m.stats().estimated_bytes).sum();
        let held = version.immutables_usage();
        // Filtering keeps the dictionary values alive in all three partitions.
        assert!(separate >= held + 2 * key.len());
        assert_eq!(held, manager.memory_usage());
        assert_eq!(0, manager.mutable_usage());

        let last_bytes = tables[2].0.stats().estimated_bytes;
        let ids: Vec<_> = tables.iter().map(|(m, _)| m.id()).collect();
        let mut previous = held;
        for id in &ids[..2] {
            version.remove_memtables(&[*id]);
            let remaining = version.immutables_usage();
            assert!(remaining < previous);
            assert_eq!(remaining, manager.memory_usage());
            previous = remaining;
        }
        assert_eq!(last_bytes, previous);
        assert!(last_bytes >= key.len());
        version.remove_memtables(&ids[2..]);
        assert_eq!(0, manager.memory_usage());
        Ok(())
    }

    #[test]
    fn test_merge_groups_keep_independent_split_charges() -> Result<(), Box<dyn Error>> {
        let metadata = mock_metadata_with_json2(JsonSettings::try_new(vec![], Some(0))?);
        let input = mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000, 2000],
            vec![json!({"message": "x".repeat(4096)}), json!({})],
            100,
        )?;
        let fragment = filter_record_batch(&input, 1000, 2000)?.ok_or("missing fragment")?;
        let tracker = Arc::new(AllocTracker::new(None));
        // Repeated submissions share Arrow buffers but each split owns its own charges.
        let groups = (0..3)
            .map(|_| {
                vec![BulkPartWrapper::track(
                    PartToMerge::Bulk {
                        part: fragment.clone(),
                        file_id: FileId::random(),
                    },
                    &tracker,
                    &mut Derivation::partition(&input.batch),
                )]
            })
            .collect::<Vec<_>>();
        let output = || {
            Some(MergedPart::Multi(MultiBulkPart::from_bulk_part(
                fragment.clone(),
                &metadata,
            )))
        };
        let (merged, rows) =
            BulkParts::prepare_merged_parts(vec![output(), None, output()], &groups, &tracker);
        assert_eq!(rows, 2);
        // Pin the last input so pairing its output with the skipped group costs an extra charge.
        let last_group = groups.into_iter().next_back().ok_or("missing last group")?;
        let mut installed = BulkParts::default();
        for part in merged {
            installed.install(part);
        }
        assert_eq!(installed.held_bytes(), tracker.bytes_allocated());
        drop(last_group);
        drop(installed);
        assert_eq!(0, tracker.bytes_allocated());
        Ok(())
    }

    #[test]
    fn test_json2_partitioned_ipc_charged_once() -> Result<(), Box<dyn Error>> {
        let manager = Arc::new(WriteBufferManagerImpl::new(1 << 20));
        let builder = BulkMemtableBuilder::new(Some(manager.clone()), true, MergeMode::LastRow);
        let metadata = mock_metadata_with_json2(JsonSettings::try_new(vec![], Some(0))?);
        let partitions = TimePartitions::new(
            metadata.clone(),
            Arc::new(builder),
            0,
            Some(Duration::from_secs(1)),
        );
        let mut input = mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000, 2000],
            vec![
                json!({"message": "x".repeat(64 * 1024)}),
                json!({"message": "small"}),
            ],
            100,
        )?;
        input.batch = input.batch.project(&[0, 1])?;
        let entry = BulkWalEntry::try_from(&input)?;
        let part = BulkPart::try_from(entry)?;
        partitions.write_bulk(part.clone())?;
        assert_eq!(partitions.num_partitions(), 2);
        let held = manager.memory_usage();
        assert!(held >= 64 * 1024);
        assert_eq!(held, partitions.memory_usage());
        assert!((64 * 1024..65 * 1024).contains(&partitions.decoded_bytes()));
        assert_eq!(held, manager.mutable_usage());

        let mut tables = Vec::new();
        partitions.list_memtables(&mut tables);
        assert_eq!(held, installed_bytes(&part, &metadata)?);
        // The reader pins the shared payload and only its own partition's private buffers.
        let reader_bytes = tables[1].stats().estimated_bytes;
        assert!((64 * 1024..held).contains(&reader_bytes));
        let reader = tables[1].ranges(None, RangesOptions::default())?;
        let version = MemtableVersion::new(partitions)
            .freeze_mutable(&metadata, None)?
            .ok_or("expected frozen memtables")?;
        assert_eq!(manager.mutable_usage(), 0);
        assert_eq!(held, version.immutables_usage());
        let mut partial = version.clone();
        partial.remove_memtables(&[tables[0].id()]);
        assert_eq!(reader_bytes, partial.immutables_usage());
        drop(partial);
        let next = version.mutable.clone();
        drop(version);
        drop(tables);
        assert_eq!(reader_bytes, manager.memory_usage());

        // Independent writes have independent charges even if a caller resubmits the same batch.
        next.write_bulk(part)?;
        assert_eq!(manager.mutable_usage(), held);
        assert_eq!(reader_bytes + held, manager.memory_usage());
        drop(reader);
        assert_eq!(manager.memory_usage(), held);
        drop(next);
        assert_eq!(manager.memory_usage(), 0);
        assert_eq!(manager.mutable_usage(), 0);
        Ok(())
    }

    #[test]
    fn test_partition_memory_ignores_replaced_parts_held_by_reader() -> Result<(), Box<dyn Error>> {
        let manager = Arc::new(WriteBufferManagerImpl::new(1 << 20));
        let builder = BulkMemtableBuilder::new(Some(manager.clone()), true, MergeMode::LastRow)
            .with_config(BulkMemtableConfig {
                encode_bytes_threshold: usize::MAX,
                ..Default::default()
            });
        let metadata = mock_metadata_with_json2(JsonSettings::try_new(vec![], Some(0))?);
        let partitions = TimePartitions::new(
            metadata.clone(),
            Arc::new(builder),
            0,
            Some(Duration::from_secs(1)),
        );
        let write = |i: i64| -> Result<(), Box<dyn Error>> {
            let mut input = mock_bulk_part_with_json2_values(
                &metadata,
                vec![1000 + i, 2000 + i],
                vec![
                    json!({"message": "x".repeat(257)}),
                    json!({"message": "small"}),
                ],
                100 + i as u64,
            )?;
            input.batch = input.batch.project(&[0, 1])?;
            partitions.write_bulk(input)?;
            Ok(())
        };

        write(0)?;
        let mut tables = Vec::new();
        partitions.list_memtables(&mut tables);
        let reader = tables[0].ranges(None, RangesOptions::default())?;
        // Both partitions coalesce after 64 writes while the range pins the first fragment.
        for i in 1..64 {
            write(i)?;
        }
        let held = partitions.memory_usage();
        assert!(manager.memory_usage() > held);
        drop(reader);
        assert_eq!(held, partitions.memory_usage());
        assert_eq!(held, manager.memory_usage());
        Ok(())
    }

    #[test]
    fn test_json2_large_utf8_storage() -> Result<(), Box<dyn Error>> {
        let metadata = mock_metadata_with_json2(JsonSettings::default());
        let mut part = mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000],
            vec![json!({"message": "selected"})],
            100,
        )?;
        let schema = part.batch.schema();
        let values = LargeStringArray::from(vec!["ignored", "selected"]).slice(1, 1);
        let root = StructArray::from(vec![(
            Arc::new(Field::new("message", ArrowDataType::LargeUtf8, true)),
            Arc::new(values) as ArrayRef,
        )]);
        let field = Field::new("data", root.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::default());
        part.batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field, schema.field(1).clone()])),
            vec![Arc::new(root), part.timestamps().clone()],
        )?;
        let converted = convert_bulk_part(
            part,
            &metadata,
            build_primary_key_codec(&metadata),
            schema,
            true,
        )?
        .ok_or("missing converted part")?;
        assert_eq!(
            converted.batch.column(0).as_struct()["message"]
                .as_string::<i64>()
                .value(0),
            "selected"
        );
        Ok(())
    }

    #[test]
    fn test_json2_string_views_on_memtable_output() -> Result<(), Box<dyn Error>> {
        let metadata = mock_metadata_with_json2(JsonSettings::default());
        let text = "a string longer than twelve bytes";
        let part = mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000],
            vec![json!({"payload": {"message": text}})],
            100,
        )?;
        let message = &part.batch.column(0).as_struct()["payload"].as_struct()["message"];
        assert_eq!(message.as_string::<i32>().value(0), text);
        assert!(message.get_buffer_memory_size() < 1024);

        let query_type = JsonNativeType::Object(JsonObjectType::from([(
            "payload".to_string(),
            JsonNativeType::Object(JsonObjectType::from([(
                "message".to_string(),
                JsonNativeType::String,
            )])),
        )]))
        .as_arrow_type();
        let query_field = part
            .batch
            .schema_ref()
            .field(0)
            .clone()
            .with_data_type(query_type);
        let query_schema = Arc::new(Schema::new(vec![query_field]));
        let query = align_query_batch(part.batch.clone(), &query_schema)?;
        assert_eq!(
            query.column(0).as_struct()["payload"].as_struct()["message"]
                .as_string_view()
                .value(0),
            text
        );

        // Flush and internal merges keep the contiguous buffers of matching layouts.
        let plans = collect_json2_rewrite_plans(&metadata, &[(part.batch.schema(), 1)])?;
        let flushed = rewrite_json2_batch(part.batch.clone(), &plans)?;
        assert!(Arc::ptr_eq(flushed.column(0), part.batch.column(0)));
        assert_eq!(
            flushed.schema(),
            rewrite_json2_schema(&part.batch.schema(), &plans)
        );

        let encoded = BulkPartEncoder::new(metadata, DEFAULT_ROW_GROUP_SIZE)?
            .encode_part(&part)?
            .ok_or("missing encoded part")?;
        let file = encoded
            .parquet_metadata()
            .ok_or("missing footer")?
            .file_metadata();
        let restored = Arc::new(parquet_to_arrow_schema(
            file.schema_descr(),
            file.key_value_metadata(),
        )?);
        assert_eq!(
            restored.field(0).data_type(),
            part.batch.column(0).data_type()
        );
        Ok(())
    }

    #[test]
    fn test_merge_null_json2_with_string_column() -> Result<(), Box<dyn Error>> {
        let metadata = mock_metadata_with_json2(JsonSettings::default());
        let part = mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000],
            vec![json!({"message": "hello"})],
            100,
        )?;
        let field = Field::new("data", ArrowDataType::Null, true)
            .with_extension_type(Json2ExtensionType::default());
        let nulls = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![new_null_array(&ArrowDataType::Null, 2)],
        )?;
        let plans = collect_json2_rewrite_plans(
            &metadata,
            &[(nulls.schema(), 2), (part.batch.schema(), 1)],
        )?;
        let nulls = rewrite_json2_batch(nulls, &plans)?;
        let strings = rewrite_json2_batch(part.batch, &plans)?;
        assert_eq!(nulls.column(0).data_type(), strings.column(0).data_type());
        assert_eq!(nulls.column(0).null_count(), 2);
        let root = strings.column(0).as_struct();
        assert!(root.column_by_name("message").is_none());
        assert_eq!(
            variant_to_json_values(&root[JSON2_REMAINDER_FIELD_NAME])?,
            [Some(json!({"message": "hello"}))]
        );
        Ok(())
    }

    #[test]
    fn test_merge_promotes_repeated_remainder_strings_as_views() -> Result<(), Box<dyn Error>> {
        let source = mock_metadata_with_json2(JsonSettings::try_new(vec![], Some(0))?);
        let target = mock_metadata_with_json2(JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["payload".to_string(), "message".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?);
        let text = "x".repeat(64 * 1024);
        let value = json!({"payload": {"message": text}});
        let part = mock_bulk_part_with_json2_values(&source, vec![1000], vec![value.clone()], 100)?;
        let repeated = take_record_batch(&part.batch, &UInt32Array::from(vec![0; 4]))?;
        let explicit = mock_bulk_part_with_json2_values(&target, vec![2000], vec![value], 101)?;
        let plans = collect_json2_rewrite_plans(&target, &[(explicit.batch.schema(), 1)])?;
        let unchanged = rewrite_json2_batch(explicit.batch.clone(), &plans)?;
        assert!(Arc::ptr_eq(unchanged.column(0), explicit.batch.column(0)));

        let plans = collect_json2_rewrite_plans(
            &target,
            &[(explicit.batch.schema(), 1), (repeated.schema(), 4)],
        )?;
        let rewritten = rewrite_json2_batch(repeated, &plans)?;
        let messages = &rewritten.column(0).as_struct()["payload"].as_struct()["message"];
        assert_eq!(messages.data_type(), &ArrowDataType::Utf8View);
        assert_eq!(
            messages.as_string_view().iter().collect::<Vec<_>>(),
            [Some(text.as_str()); 4]
        );
        assert_eq!(
            rewrite_json2_batch(explicit.batch, &plans)?.schema(),
            rewritten.schema()
        );
        Ok(())
    }

    #[test]
    fn test_merge_uses_views_for_struct_to_string() -> Result<(), Box<dyn Error>> {
        let settings = |path, data_type| {
            JsonSettings::try_new(
                vec![JsonTypeHint {
                    path,
                    data_type,
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                }],
                Some(0),
            )
        };
        let source = mock_metadata_with_json2(settings(
            vec!["payload".to_string(), "id".to_string()],
            ConcreteDataType::int64_datatype(),
        )?);
        let target = mock_metadata_with_json2(settings(
            vec!["payload".to_string()],
            ConcreteDataType::string_datatype(),
        )?);
        let payload = json!({"id": 7, "body": "x".repeat(64 * 1024)});
        let part = mock_bulk_part_with_json2_values(
            &source,
            vec![1000],
            vec![json!({"payload": payload})],
            100,
        )?;
        let root = part.batch.column(0).as_struct();
        assert!(root["payload"].as_struct().column_by_name("id").is_some());
        assert_eq!(
            variant_to_json_values(&root[JSON2_REMAINDER_FIELD_NAME])?,
            [Some(json!({"payload": {"body": payload["body"]}}))]
        );

        let repeated = take_record_batch(&part.batch, &UInt32Array::from(vec![0; 4]))?;
        let plans = collect_json2_rewrite_plans(&target, &[(repeated.schema(), 4)])?;
        let rewritten = rewrite_json2_batch(repeated, &plans)?;
        let strings = &rewritten.column(0).as_struct()["payload"];
        assert_eq!(strings.data_type(), &ArrowDataType::Utf8View);
        for value in strings.as_string_view().iter() {
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(value.ok_or("null payload")?)?,
                payload
            );
        }
        Ok(())
    }

    #[test]
    fn test_merge_preserves_json2_values_when_layout_narrows() -> Result<(), Box<dyn Error>> {
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["kind".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            None,
        )?;
        let metadata = mock_metadata_with_json2(settings);
        let text = "x".repeat(64 * 1024);
        let part = mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000, 1001, 1002],
            vec![
                json!({"kind": "a", "message": text, "extra": 7}),
                json!({"kind": "a", "message": null, "extra": 7}),
                json!({"kind": "a", "extra": 7}),
            ],
            100,
        )?;
        let other = mock_bulk_part_with_json2_values(
            &metadata,
            vec![2000],
            vec![json!({"kind": "a", "message": "short"})],
            101,
        )?;
        let schema = json2_string_schema(part.batch.schema_ref(), JsonStringEncoding::Utf8View)
            .ok_or("missing string field")?;
        let mut columns = part.batch.columns().to_vec();
        columns[0] = cast(&columns[0], schema.field(0).data_type())?;
        let view = RecordBatch::try_new(schema, columns)?;
        let view = take_record_batch(&view, &UInt32Array::from(vec![0, 0, 1, 2]))?;
        let plans = collect_json2_rewrite_plans(
            &metadata,
            &[(view.schema(), 4), (other.batch.schema(), 1)],
        )?;
        let result = rewrite_json2_batch(view, &plans)?;
        let root = result.column(0).as_struct();
        // Rebuilding a hinted field must not leave a conflicting null in the remainder.
        assert_eq!(root["kind"].as_string_view().value(0), "a");
        assert_eq!(
            root["message"].as_string_view().iter().collect::<Vec<_>>(),
            [Some(text.as_str()), Some(text.as_str()), None, None]
        );
        assert_eq!(
            variant_to_json_values(&root[JSON2_REMAINDER_FIELD_NAME])?,
            [
                Some(json!({"extra": 7})),
                Some(json!({"extra": 7})),
                Some(json!({"message": null, "extra": 7})),
                Some(json!({"extra": 7})),
            ]
        );
        Ok(())
    }

    #[test]
    fn test_merge_mixed_json2_strings() -> Result<(), Box<dyn Error>> {
        let metadata = mock_metadata_with_json2(JsonSettings::default());
        let first = "first message longer than twelve bytes";
        let second = "second message longer than twelve bytes";
        let utf8 = mock_bulk_part_with_json2_values(
            &metadata,
            vec![2000],
            vec![json!({"payload": {"message": second}})],
            100,
        )?;
        let mut view = mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000],
            vec![json!({"payload": {"message": first}})],
            101,
        )?;
        let schema = json2_string_schema(view.batch.schema_ref(), JsonStringEncoding::Utf8View)
            .ok_or("missing string field")?;
        let mut columns = view.batch.columns().to_vec();
        columns[0] = cast(view.batch.column(0), schema.field(0).data_type())?;
        view.batch = RecordBatch::try_new(schema.clone(), columns)?;

        // Flush and merge must agree regardless of input order.
        for inputs in [[&utf8, &view], [&view, &utf8]] {
            let schemas = inputs.map(|part| (part.batch.schema(), 1));
            let plans = collect_json2_rewrite_plans(&metadata, &schemas)?;
            assert_eq!(
                rewrite_json2_schema(utf8.batch.schema_ref(), &plans),
                schema
            );
            let aligned = rewrite_json2_batch(utf8.batch.clone(), &plans)?;
            let source = utf8.batch.column(0).as_struct()["payload"].as_struct()["message"]
                .as_string::<i32>();
            let target =
                aligned.column(0).as_struct()["payload"].as_struct()["message"].as_string_view();
            assert_eq!(source.value(0).as_ptr(), target.value(0).as_ptr());
            let unchanged = rewrite_json2_batch(view.batch.clone(), &plans)?;
            assert!(Arc::ptr_eq(unchanged.column(0), view.batch.column(0)));

            let mut parts = UnorderedPart::new();
            for input in inputs {
                parts.push(input.clone());
            }
            let batch = parts
                .concat_and_sort(&metadata)?
                .ok_or("missing merged batch")?;
            let messages =
                batch.column(0).as_struct()["payload"].as_struct()["message"].as_string_view();
            assert_eq!(
                messages.iter().collect::<Vec<_>>(),
                [Some(first), Some(second)]
            );
        }
        Ok(())
    }

    #[test]
    fn test_bulk_wal_preserves_json2_string_encoding() -> Result<(), Box<dyn Error>> {
        let metadata = mock_metadata_with_json2(JsonSettings::default());
        let text = "x".repeat(64 * 1024);
        let part = mock_bulk_part_with_json2_values(
            &metadata,
            vec![1000],
            vec![json!({"messages": [text, null]})],
            100,
        )?;
        let schema = part.batch.schema();
        let view_schema = json2_string_schema(&schema, JsonStringEncoding::Utf8View)
            .ok_or("missing string list")?;
        for input in [&schema, &view_schema] {
            let mut bulk = part.clone();
            let field = input.field(0).clone();
            let column = cast(part.batch.column(0), field.data_type())?;
            bulk.batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![field, schema.field(1).clone()])),
                vec![column, part.timestamps().clone()],
            )?;
            let replayed = BulkPart::try_from(BulkWalEntry::try_from(&bulk)?)?;
            assert_eq!(replayed.batch.schema(), bulk.batch.schema());
            let converted = convert_bulk_part(
                replayed,
                &metadata,
                build_primary_key_codec(&metadata),
                schema.clone(),
                true,
            )?
            .ok_or("missing converted part")?;
            assert!(converted.retained_size() >= text.len());
            assert_eq!(
                converted.batch.column(0).as_ref(),
                bulk.batch.column(0).as_ref()
            );
        }
        Ok(())
    }

    #[test]
    fn test_bulk_part_converter_uses_json2_v2_layout() -> WhateverResult<()> {
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["id".to_string()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?;
        let metadata = mock_metadata_with_json2(settings);
        let part = mock_bulk_part_with_json2(&metadata, vec![1000, 2000], 100)?;
        let schema = part.batch.schema();
        let field = schema.field(0);
        let layout = Json2PhysicalLayout::try_from_root(field)?;

        assert!(layout.is_version_2());
        let ArrowDataType::Struct(fields) = field.data_type() else {
            unreachable!()
        };
        assert_eq!(
            vec![JSON2_REMAINDER_FIELD_NAME, "id"],
            fields.iter().map(|x| x.name().as_str()).collect::<Vec<_>>()
        );
        Ok(())
    }

    fn mock_metadata_with_json2(settings: JsonSettings) -> RegionMetadataRef {
        let col_meta_1 = ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 0,
        };

        let data_type = ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new()));
        let mut col_schema = ColumnSchema::new("data", data_type, true);
        col_schema.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            settings,
        ))));

        let col_meta_2 = ColumnMetadata {
            column_schema: col_schema,
            semantic_type: SemanticType::Field,
            column_id: 1,
        };
        let mut builder = RegionMetadataBuilder::new(RegionId::new(123, 789));
        builder
            .push_column_metadata(col_meta_1)
            .push_column_metadata(col_meta_2)
            .primary_key(vec![]);
        Arc::new(builder.build().unwrap())
    }

    fn mock_bulk_part_with_json2(
        metadata: &RegionMetadataRef,
        timestamps: Vec<i64>,
        sequence: u64,
    ) -> Result<BulkPart> {
        let values = timestamps
            .iter()
            .map(|ts| {
                json!({
                    "id": ts,
                    "payload": {
                        "message": format!("row-{ts}"),
                    },
                })
            })
            .collect();
        mock_bulk_part_with_json2_values(metadata, timestamps, values, sequence)
    }

    fn mock_bulk_part_with_json2_values_and_shapes(
        metadata: &RegionMetadataRef,
        timestamps: Vec<i64>,
        values: Vec<serde_json::Value>,
        sequence: u64,
        capture_shapes: bool,
    ) -> Result<BulkPart> {
        let capacity = timestamps.len();
        debug_assert_eq!(capacity, values.len());
        let primary_key_codec = build_primary_key_codec(metadata);
        let json_type = JsonNativeType::Object(JsonObjectType::from([
            ("id".to_string(), JsonNativeType::i64()),
            (
                "payload".to_string(),
                JsonNativeType::Object(JsonObjectType::from([(
                    "message".to_string(),
                    JsonNativeType::String,
                )])),
            ),
        ]));
        let mut options = FlatSchemaOptions::from_encoding(metadata.primary_key_encoding);
        options
            .concretized_json_types
            .insert("data".to_string(), json_type.as_arrow_type());
        let schema = to_flat_sst_arrow_schema(metadata, &options);

        let mut converter =
            BulkPartConverter::new(metadata, schema, capacity, primary_key_codec, true);
        if capture_shapes {
            converter.enable_json2_remainder_shape_capture();
        }

        let rows = timestamps
            .into_iter()
            .zip(values)
            .map(|(ts, value)| {
                let val1 = api::v1::Value {
                    value_data: Some(ValueData::TimestampMillisecondValue(ts)),
                };
                let value_data = ValueData::JsonValue(encode_json_value(JsonValue::from(value)));
                let val2 = api::v1::Value {
                    value_data: Some(value_data),
                };
                Row {
                    values: vec![val1, val2],
                }
            })
            .collect();

        let mutation = Mutation {
            op_type: 1,
            sequence,
            rows: Some(Rows {
                schema: region_metadata_to_row_schema(metadata),
                rows,
            }),
            write_hint: None,
        };
        let key_values = KeyValues::new(metadata.as_ref(), mutation).unwrap();

        converter.append_key_values(&key_values)?;
        converter.convert()
    }

    fn mock_bulk_part_with_json2_values(
        metadata: &RegionMetadataRef,
        timestamps: Vec<i64>,
        values: Vec<serde_json::Value>,
        sequence: u64,
    ) -> Result<BulkPart> {
        mock_bulk_part_with_json2_values_and_shapes(metadata, timestamps, values, sequence, false)
    }

    #[rstest::rstest]
    fn test_remainder_shape_ranges_and_query_isolation(
        #[values(false, true)] unordered: bool,
    ) -> WhateverResult<()> {
        let metadata = mock_metadata_with_json2(JsonSettings::try_new(vec![], Some(0))?);
        let expected = vec![
            json!({"alpha": {"x": 1}, "arr": [{"z": null}]}),
            json!({"beta": 2}),
        ];
        let part = mock_bulk_part_with_json2_values_and_shapes(
            &metadata,
            vec![1000, 2000],
            expected.clone(),
            100,
            true,
        )?;
        let shaped_schema = part.schema();
        assert_ne!(
            shaped_schema.as_ref(),
            datatypes::vectors::json::strip_remainder_shape_schema(&shaped_schema).as_ref()
        );
        let build_memtable = |append_mode| {
            let memtable = BulkMemtable::new(
                111,
                BulkMemtableConfig::default(),
                metadata.clone(),
                None,
                None,
                append_mode,
                MergeMode::LastRow,
            );
            if !unordered {
                memtable.set_unordered_part_threshold(0);
            }
            memtable.write_bulk(part.clone()).unwrap();
            memtable
        };
        let memtable = build_memtable(true);
        let query = memtable.ranges(None, RangesOptions::default())?;
        let range = query.ranges.values().next().unwrap();
        let hint = range.record_batch_schema_hint().unwrap();
        assert_eq!(
            hint,
            datatypes::vectors::json::strip_remainder_shape_schema(&shaped_schema)
        );
        let batch = range.build_record_batch_iter(None, None)?.next().unwrap()?;
        assert_eq!(batch.schema(), hint);
        let root = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(datatypes::vectors::json::remainder_shape(root).is_none());

        let flush = memtable.ranges(None, RangesOptions::for_flush())?;
        let range = flush.ranges.values().next().unwrap();
        assert_eq!(range.record_batch_schema_hint().unwrap(), shaped_schema);
        let batch = range.build_record_batch_iter(None, None)?.next().unwrap()?;
        assert_eq!(batch.schema(), shaped_schema);
        let root = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(datatypes::vectors::json::remainder_shape(root).is_some());
        let shape = datatypes::vectors::json::remainder_shape(root).unwrap();
        assert_eq!(shape.len(), 2);
        assert!(shape.key(0).is_some());
        assert!(shape.key(1).is_some());
        assert_ne!(shape.key(0), shape.key(1));

        let filtered = memtable.ranges(
            None,
            RangesOptions::for_flush().with_sequence(Some(SequenceRange::LtEq { max: 101 })),
        )?;
        let range = filtered.ranges.values().next().unwrap();
        assert_eq!(
            range.record_batch_schema_hint().unwrap(),
            datatypes::vectors::json::strip_remainder_shape_schema(&shaped_schema)
        );
        let batch = range.build_record_batch_iter(None, None)?.next().unwrap()?;
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(
            batch.schema(),
            datatypes::vectors::json::strip_remainder_shape_schema(&shaped_schema)
        );

        let projected = memtable.ranges(Some(&[0, 1]), RangesOptions::for_flush())?;
        let range = projected.ranges.values().next().unwrap();
        assert_eq!(
            range.record_batch_schema_hint().unwrap(),
            datatypes::vectors::json::strip_remainder_shape_schema(&shaped_schema)
        );

        let predicate = PredicateGroup::new(
            &metadata,
            &[datafusion_expr::col("ts").gt(datafusion_expr::lit(
                datafusion_common::ScalarValue::TimestampMillisecond(Some(1500), None),
            ))],
        )?;
        let ranges = memtable.ranges(None, RangesOptions::for_flush().with_predicate(predicate))?;
        let range = ranges.ranges.values().next().unwrap();
        let hint = range.record_batch_schema_hint().unwrap();
        assert_eq!(
            hint,
            datatypes::vectors::json::strip_remainder_shape_schema(&shaped_schema)
        );
        let batch = range.build_record_batch_iter(None, None)?.next().unwrap()?;
        assert_eq!(batch.schema(), hint);
        assert_eq!(batch.num_rows(), 1);

        if unordered {
            let multiple = build_memtable(true);
            multiple.write_bulk(mock_bulk_part_with_json2_values_and_shapes(
                &metadata,
                vec![3000],
                vec![json!({"gamma": 3})],
                200,
                true,
            )?)?;
            let ranges = multiple.ranges(None, RangesOptions::for_flush())?;
            assert_eq!(ranges.ranges.len(), 1);
            let range = ranges.ranges.values().next().unwrap();
            let hint = range.record_batch_schema_hint().unwrap();
            assert_eq!(
                hint,
                datatypes::vectors::json::strip_remainder_shape_schema(&hint)
            );
            let batch = range.build_record_batch_iter(None, None)?.next().unwrap()?;
            assert_eq!(batch.schema(), hint);
            assert_eq!(batch.num_rows(), 3);
        }

        let non_append = build_memtable(false);
        let ranges = non_append.ranges(None, RangesOptions::for_flush())?;
        let range = ranges.ranges.values().next().unwrap();
        let hint = range.record_batch_schema_hint().unwrap();
        assert_eq!(
            hint,
            datatypes::vectors::json::strip_remainder_shape_schema(&shaped_schema)
        );
        assert_eq!(
            range
                .build_record_batch_iter(None, None)?
                .next()
                .unwrap()?
                .schema(),
            hint
        );
        Ok(())
    }

    #[test]
    fn test_bulk_memtable_ranges_with_projection() {
        let metadata = metadata_for_test();
        let memtable = BulkMemtable::new(
            111,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );

        let bulk_part = create_bulk_part_with_converter(
            "projection_test",
            5,
            vec![5000, 6000, 7000],
            vec![Some(50.0), Some(60.0), Some(70.0)],
            500,
        )
        .unwrap();

        memtable.write_bulk(bulk_part).unwrap();

        let projection = vec![4u32];
        let predicate_group = PredicateGroup::new(&metadata, &[]).unwrap();
        let ranges = memtable
            .ranges(
                Some(&projection),
                RangesOptions::default().with_predicate(predicate_group),
            )
            .unwrap();

        assert_eq!(1, ranges.ranges.len());
        let range = ranges.ranges.get(&0).unwrap();

        assert!(range.is_record_batch());
        let record_batch_iter = range.build_record_batch_iter(None, None).unwrap();

        let mut total_rows = 0;
        for batch_result in record_batch_iter {
            let batch = batch_result.unwrap();
            assert!(batch.num_rows() > 0);
            assert_eq!(5, batch.num_columns());
            total_rows += batch.num_rows();
        }
        assert_eq!(3, total_rows);
    }

    #[test]
    fn test_bulk_memtable_unsupported_operations() {
        let metadata = metadata_for_test();
        let memtable = BulkMemtable::new(
            111,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );

        let key_values = build_key_values_with_ts_seq_values(
            &metadata,
            "test".to_string(),
            1,
            vec![1000].into_iter(),
            vec![Some(1.0)].into_iter(),
            1,
        );

        let err = memtable.write(&key_values).unwrap_err();
        assert!(err.to_string().contains("not supported"));

        let kv = key_values.iter().next().unwrap();
        let err = memtable.write_one(kv).unwrap_err();
        assert!(err.to_string().contains("not supported"));
    }

    #[test]
    fn test_bulk_memtable_freeze() {
        let metadata = metadata_for_test();
        let memtable = BulkMemtable::new(
            222,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );

        let bulk_part = create_bulk_part_with_converter(
            "freeze_test",
            10,
            vec![10000],
            vec![Some(100.0)],
            1000,
        )
        .unwrap();

        memtable.write_bulk(bulk_part).unwrap();
        memtable.freeze().unwrap();

        let stats_after_freeze = memtable.stats();
        assert_eq!(1, stats_after_freeze.num_rows);
    }

    #[test]
    fn test_encoding_parts_releases_their_written_bytes() {
        let metadata = metadata_for_test();
        let config = BulkMemtableConfig {
            merge_threshold: 2,
            encode_row_threshold: 1,
            ..Default::default()
        };
        let memtable =
            BulkMemtable::new(999, config, metadata, None, None, false, MergeMode::LastRow);
        let mut written = 0;
        for i in 0..32u32 {
            let ts: Vec<i64> = (0..4096).map(|t| i as i64 * 10_000 + t).collect();
            let values: Vec<Option<f64>> = (0..4096).map(|v| Some((v % 7) as f64)).collect();
            let part =
                create_bulk_part_with_converter("host", i, ts, values, 100 + i as u64).unwrap();
            written += part.decoded_size();
            memtable.write_bulk(part).unwrap();
        }
        for _ in 0..8 {
            memtable.compact(false).unwrap();
        }
        let held: usize = memtable
            .parts
            .read()
            .unwrap()
            .parts
            .iter()
            .map(|wrapper| expected_held_bytes(&wrapper.part))
            .sum();
        // Encoded parts hold far fewer bytes than the batches written into them, including their
        // parsed metadata.
        assert!(held * 4 < written, "held {held}, written {written}");
        let stats = memtable.stats();
        assert_eq!(held, stats.estimated_bytes);
        // Flush sizes reads and region statistics count written data by the decoded size.
        assert_eq!(written, stats.decoded_bytes());
        assert_eq!(written, memtable.decoded_bytes());
        let ranges = memtable
            .ranges(None, RangesOptions::for_flush())
            .unwrap()
            .ranges;
        assert!(ranges.values().all(|range| range.encoded().is_some()));
        for range in ranges.values() {
            let stats = range.stats();
            assert!(stats.decoded_bytes() > stats.estimated_bytes, "{stats:?}");
        }
    }

    #[test]
    fn test_small_writes_track_sealed_and_encoded_parts() {
        let metadata = metadata_for_test();
        let config = BulkMemtableConfig {
            merge_threshold: 2,
            encode_row_threshold: 1,
            ..Default::default()
        };
        let memtable =
            BulkMemtable::new(999, config, metadata, None, None, false, MergeMode::LastRow);
        let held_bytes = |memtable: &BulkMemtable| {
            let parts = memtable.parts.read().unwrap();
            parts.unordered_part.estimated_bytes()
                + parts
                    .parts
                    .iter()
                    .map(|wrapper| expected_held_bytes(&wrapper.part))
                    .sum::<usize>()
        };
        // Fragments below the unordered threshold are buffered and sealed into sorted parts.
        for i in 0..200u32 {
            let ts: Vec<i64> = (0..100).map(|t| i as i64 * 1_000 + t).collect();
            let values: Vec<Option<f64>> = (0..100).map(|v| Some(v as f64)).collect();
            let part = create_bulk_part_with_converter(
                &format!("host{}", i % 13),
                i,
                ts,
                values,
                100 + i as u64,
            )
            .unwrap();
            memtable.write_bulk(part).unwrap();
        }
        assert!(!memtable.parts.read().unwrap().parts.is_empty());
        assert_eq!(held_bytes(&memtable), memtable.stats().estimated_bytes);

        for _ in 0..4 {
            memtable.compact(false).unwrap();
        }
        assert_eq!(held_bytes(&memtable), memtable.stats().estimated_bytes);
    }

    #[test]
    fn test_ranges_keep_replaced_parts_charged() {
        let manager = Arc::new(WriteBufferManagerImpl::new(1 << 30));
        let config = BulkMemtableConfig {
            merge_threshold: 2,
            encode_row_threshold: 1,
            ..Default::default()
        };
        let memtable = BulkMemtable::new(
            999,
            config,
            metadata_for_test(),
            Some(manager.clone() as WriteBufferManagerRef),
            None,
            false,
            MergeMode::LastRow,
        );
        let part = |i: u32| {
            let ts: Vec<i64> = (0..4096).map(|t| i as i64 * 10_000 + t).collect();
            let values: Vec<Option<f64>> = (0..4096).map(|v| Some((v % 7) as f64)).collect();
            create_bulk_part_with_converter("host", i, ts, values, 100 + i as u64).unwrap()
        };
        let first = part(0);
        let first_bytes = first.retained_size();
        memtable.write_bulk(first).unwrap();
        // A scan opened before the parts are merged keeps reading the first part.
        let ranges = memtable.ranges(None, RangesOptions::default()).unwrap();
        // The second part reaches the merge threshold and both are encoded into a smaller part.
        let second = part(1);
        let written = first_bytes + second.retained_size();
        memtable.write_bulk(second).unwrap();
        let held = memtable.stats().estimated_bytes;
        assert_eq!(1, memtable.parts.read().unwrap().parts.len());
        assert!(held * 2 < written, "held {held}, written {written}");
        assert_eq!(first_bytes + held, manager.memory_usage());
        drop(ranges);
        assert_eq!(held, manager.memory_usage());
        assert_eq!(held, manager.mutable_usage());

        // Iterators and encoded data built from a range keep the charge after the range drops,
        // as flush does with its sources.
        let ranges = memtable.ranges(None, RangesOptions::default()).unwrap();
        let range = ranges.ranges.values().next().unwrap();
        let encoded = range.encoded().unwrap();
        let iter = range.build_record_batch_iter(None, None).unwrap();
        drop(ranges);
        memtable.write_bulk(part(2)).unwrap();
        let merged = memtable.stats().estimated_bytes;
        assert_eq!(held + merged, manager.memory_usage());
        drop(encoded);
        assert_eq!(held + merged, manager.memory_usage());
        assert!(iter.count() > 0);
        assert_eq!(merged, manager.memory_usage());
        let held = merged;

        // A scan also keeps the parts of a flushed memtable charged after the memtable drops.
        let ranges = memtable.ranges(None, RangesOptions::default()).unwrap();
        memtable.freeze().unwrap();
        drop(memtable);
        assert_eq!(held, manager.memory_usage());
        assert_eq!(0, manager.mutable_usage());
        drop(ranges);
        assert_eq!(0, manager.memory_usage());
    }

    #[test]
    fn test_bulk_memtable_fork() {
        let metadata = metadata_for_test();
        let original_memtable = BulkMemtable::new_with_row_group_size_and_encoding(
            333,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
            DEFAULT_ROW_GROUP_SIZE,
            FloatFieldEncoding::ByteStreamSplit,
            false,
        );

        let bulk_part =
            create_bulk_part_with_converter("fork_test", 15, vec![15000], vec![Some(150.0)], 1500)
                .unwrap();

        original_memtable.write_bulk(bulk_part).unwrap();

        let forked_memtable = original_memtable.fork_inner(444, &metadata);

        assert_eq!(forked_memtable.id(), 444);
        assert_eq!(
            FloatFieldEncoding::ByteStreamSplit,
            original_memtable.float_field_encoding
        );
        assert_eq!(
            original_memtable.float_field_encoding,
            forked_memtable.float_field_encoding
        );
        assert_eq!(
            original_memtable.float_field_encoding,
            forked_memtable
                .compactor
                .lock()
                .unwrap()
                .float_field_encoding
        );
        assert!(forked_memtable.is_empty());
        assert_eq!(0, forked_memtable.stats().num_rows);

        assert!(!original_memtable.is_empty());
        assert_eq!(1, original_memtable.stats().num_rows);
    }

    #[test]
    fn test_bulk_memtable_fork_does_not_wait_for_merge() {
        let metadata = metadata_for_test();
        let memtable = Arc::new(BulkMemtable::new_with_row_group_size_and_encoding(
            333,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
            DEFAULT_ROW_GROUP_SIZE,
            FloatFieldEncoding::default(),
            true,
        ));

        // A running merge holds the compactor lock until it finishes.
        let merge_guard = memtable.compactor.lock().unwrap();
        assert!(merge_guard.narthex_format);
        let (tx, rx) = std::sync::mpsc::channel();
        let forking = memtable.clone();
        std::thread::spawn(move || {
            let _ = tx.send(forking.fork_inner(444, &metadata));
        });
        let forked = rx.recv_timeout(std::time::Duration::from_secs(5));
        drop(merge_guard);

        let forked = forked.expect("fork waited for the running merge");
        assert!(forked.narthex_format);
        assert!(forked.compactor.lock().unwrap().narthex_format);
    }

    #[test]
    fn test_bulk_memtable_ranges_multiple_parts() {
        let metadata = metadata_for_test();
        let memtable = BulkMemtable::new(
            777,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );
        // Disable unordered_part for this test
        memtable.set_unordered_part_threshold(0);

        let parts_data = vec![
            (
                "part1",
                1u32,
                vec![1000i64, 1100i64],
                vec![Some(10.0), Some(11.0)],
                100u64,
            ),
            (
                "part2",
                2u32,
                vec![2000i64, 2100i64],
                vec![Some(20.0), Some(21.0)],
                200u64,
            ),
            ("part3", 3u32, vec![3000i64], vec![Some(30.0)], 300u64),
        ];

        for (k0, k1, timestamps, values, seq) in parts_data {
            let part = create_bulk_part_with_converter(k0, k1, timestamps, values, seq).unwrap();
            memtable.write_bulk(part).unwrap();
        }

        let predicate_group = PredicateGroup::new(&metadata, &[]).unwrap();
        let ranges = memtable
            .ranges(
                None,
                RangesOptions::default().with_predicate(predicate_group),
            )
            .unwrap();

        assert_eq!(3, ranges.ranges.len());
        let total_rows: usize = ranges.ranges.values().map(|r| r.stats().num_rows()).sum();
        assert_eq!(5, total_rows);
        assert_eq!(3, ranges.ranges.len());

        for (range_id, range) in ranges.ranges.iter() {
            assert!(*range_id < 3);
            assert!(range.num_rows() > 0);
            assert!(range.is_record_batch());
        }
    }

    #[test]
    fn test_bulk_memtable_ranges_with_sequence_filter() {
        let metadata = metadata_for_test();
        let memtable = BulkMemtable::new(
            888,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );

        let part = create_bulk_part_with_converter(
            "seq_test",
            1,
            vec![1000, 2000, 3000],
            vec![Some(10.0), Some(20.0), Some(30.0)],
            500,
        )
        .unwrap();

        memtable.write_bulk(part).unwrap();

        let predicate_group = PredicateGroup::new(&metadata, &[]).unwrap();
        let sequence_filter = Some(SequenceRange::LtEq { max: 400 }); // Filters out rows with sequence > 400
        let ranges = memtable
            .ranges(
                None,
                RangesOptions::default()
                    .with_predicate(predicate_group)
                    .with_sequence(sequence_filter),
            )
            .unwrap();

        assert_eq!(1, ranges.ranges.len());
        let range = ranges.ranges.get(&0).unwrap();

        let mut record_batch_iter = range.build_record_batch_iter(None, None).unwrap();
        assert!(record_batch_iter.next().is_none());
    }

    #[test]
    fn test_bulk_memtable_ranges_with_encoded_parts() {
        let metadata = metadata_for_test();
        let config = BulkMemtableConfig {
            merge_threshold: 8,
            ..Default::default()
        };
        let memtable = BulkMemtable::new(
            999,
            config,
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );
        // Disable unordered_part for this test
        memtable.set_unordered_part_threshold(0);

        // Adds enough bulk parts to trigger encoding
        for i in 0..10 {
            let part = create_bulk_part_with_converter(
                &format!("key_{}", i),
                i,
                vec![1000 + i as i64 * 100],
                vec![Some(i as f64 * 10.0)],
                100 + i as u64,
            )
            .unwrap();
            memtable.write_bulk(part).unwrap();
        }

        memtable.compact(false).unwrap();

        let predicate_group = PredicateGroup::new(&metadata, &[]).unwrap();
        let ranges = memtable
            .ranges(
                None,
                RangesOptions::default().with_predicate(predicate_group),
            )
            .unwrap();

        // Should have ranges for both bulk parts and encoded parts
        assert_eq!(3, ranges.ranges.len());
        let total_rows: usize = ranges.ranges.values().map(|r| r.stats().num_rows()).sum();
        assert_eq!(10, total_rows);

        for range in ranges.ranges.values() {
            assert!(range.num_rows() > 0);
            assert!(range.is_record_batch());

            let record_batch_iter = range.build_record_batch_iter(None, None).unwrap();
            let mut total_rows = 0;
            for batch_result in record_batch_iter {
                let batch = batch_result.unwrap();
                total_rows += batch.num_rows();
                assert!(batch.num_rows() > 0);
            }
            assert_eq!(total_rows, range.num_rows());
        }
    }

    #[test]
    fn test_bulk_memtable_unordered_part() {
        let metadata = metadata_for_test();
        let memtable = BulkMemtable::new(
            1001,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );

        // Set smaller thresholds for testing with smaller inputs
        // Accept parts with < 5 rows into unordered_part
        memtable.set_unordered_part_threshold(5);
        // Compact when total rows >= 10
        memtable.set_unordered_part_compact_threshold(10);

        // Write 3 small parts (each has 2 rows), should be collected in unordered_part
        for i in 0..3 {
            let part = create_bulk_part_with_converter(
                &format!("key_{}", i),
                i,
                vec![1000 + i as i64 * 100, 1100 + i as i64 * 100],
                vec![Some(i as f64 * 10.0), Some(i as f64 * 10.0 + 1.0)],
                100 + i as u64,
            )
            .unwrap();
            assert_eq!(2, part.num_rows());
            memtable.write_bulk(part).unwrap();
        }

        // Total rows = 6, not yet reaching compact threshold
        let stats = memtable.stats();
        assert_eq!(6, stats.num_rows);

        // Write 2 more small parts (each has 2 rows)
        // This should trigger compaction when total >= 10
        for i in 3..5 {
            let part = create_bulk_part_with_converter(
                &format!("key_{}", i),
                i,
                vec![1000 + i as i64 * 100, 1100 + i as i64 * 100],
                vec![Some(i as f64 * 10.0), Some(i as f64 * 10.0 + 1.0)],
                100 + i as u64,
            )
            .unwrap();
            memtable.write_bulk(part).unwrap();
        }

        // Total rows = 10, should have compacted unordered_part into a regular part
        let stats = memtable.stats();
        assert_eq!(10, stats.num_rows);

        // Verify we can read all data correctly
        let predicate_group = PredicateGroup::new(&metadata, &[]).unwrap();
        let ranges = memtable
            .ranges(
                None,
                RangesOptions::default().with_predicate(predicate_group),
            )
            .unwrap();

        // Should have at least 1 range (the compacted part)
        assert!(!ranges.ranges.is_empty());
        let total_rows: usize = ranges.ranges.values().map(|r| r.stats().num_rows()).sum();
        assert_eq!(10, total_rows);

        // Read all data and verify
        let mut total_rows_read = 0;
        for range in ranges.ranges.values() {
            assert!(range.is_record_batch());
            let record_batch_iter = range.build_record_batch_iter(None, None).unwrap();

            for batch_result in record_batch_iter {
                let batch = batch_result.unwrap();
                total_rows_read += batch.num_rows();
            }
        }
        assert_eq!(10, total_rows_read);
    }

    #[test]
    fn test_bulk_memtable_unordered_part_mixed_sizes() {
        let metadata = metadata_for_test();
        let memtable = BulkMemtable::new(
            1002,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );

        // Set threshold to 4 rows - parts with < 4 rows go to unordered_part
        memtable.set_unordered_part_threshold(4);
        memtable.set_unordered_part_compact_threshold(8);

        // Write small parts (3 rows each) - should go to unordered_part
        for i in 0..2 {
            let part = create_bulk_part_with_converter(
                &format!("small_{}", i),
                i,
                vec![1000 + i as i64, 2000 + i as i64, 3000 + i as i64],
                vec![Some(i as f64), Some(i as f64 + 1.0), Some(i as f64 + 2.0)],
                10 + i as u64,
            )
            .unwrap();
            assert_eq!(3, part.num_rows());
            memtable.write_bulk(part).unwrap();
        }

        // Write a large part (5 rows) - should go directly to regular parts
        let large_part = create_bulk_part_with_converter(
            "large_key",
            100,
            vec![5000, 6000, 7000, 8000, 9000],
            vec![
                Some(100.0),
                Some(101.0),
                Some(102.0),
                Some(103.0),
                Some(104.0),
            ],
            50,
        )
        .unwrap();
        assert_eq!(5, large_part.num_rows());
        memtable.write_bulk(large_part).unwrap();

        // A later small write fills the unordered part to its compact threshold.
        let part = create_bulk_part_with_converter(
            "small_2",
            2,
            vec![4000, 4100],
            vec![Some(20.0), Some(21.0)],
            30,
        )
        .unwrap();
        memtable.write_bulk(part).unwrap();

        let stats = memtable.stats();
        assert_eq!(13, stats.num_rows); // 3 + 3 + 5 + 2 = 13

        // Verify all data can be read
        let predicate_group = PredicateGroup::new(&metadata, &[]).unwrap();
        let ranges = memtable
            .ranges(
                None,
                RangesOptions::default().with_predicate(predicate_group),
            )
            .unwrap();

        let total_rows: usize = ranges.ranges.values().map(|r| r.stats().num_rows()).sum();
        assert_eq!(13, total_rows);

        let mut total_rows_read = 0;
        for range in ranges.ranges.values() {
            let record_batch_iter = range.build_record_batch_iter(None, None).unwrap();
            for batch_result in record_batch_iter {
                let batch = batch_result.unwrap();
                total_rows_read += batch.num_rows();
            }
        }
        assert_eq!(13, total_rows_read);
    }

    #[test]
    fn test_bulk_memtable_unordered_part_byte_threshold() {
        let metadata = metadata_for_test();
        let first =
            create_bulk_part_with_converter("first", 1, vec![1000], vec![Some(1.0)], 1).unwrap();
        let second =
            create_bulk_part_with_converter("second", 2, vec![2000], vec![Some(2.0)], 2).unwrap();
        let threshold = first.retained_size().max(second.retained_size());
        let memtable = BulkMemtable::new(
            1004,
            BulkMemtableConfig {
                encode_bytes_threshold: threshold,
                ..Default::default()
            },
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );
        memtable.set_unordered_part_compact_threshold(usize::MAX);

        // A part exactly at or below the threshold is accepted.
        memtable.write_bulk(first).unwrap();
        assert_eq!(1, memtable.parts.read().unwrap().unordered_part.num_parts());

        // Compact after the accumulated size becomes larger than the threshold.
        memtable.write_bulk(second).unwrap();
        let parts = memtable.parts.read().unwrap();
        assert!(parts.unordered_part.is_empty());
        assert_eq!(1, parts.parts.len());
        drop(parts);

        let oversized =
            create_bulk_part_with_converter("oversized", 3, vec![3000], vec![Some(3.0)], 3)
                .unwrap();
        let oversized_memtable = BulkMemtable::new(
            1005,
            BulkMemtableConfig {
                encode_bytes_threshold: oversized.retained_size() - 1,
                ..Default::default()
            },
            metadata,
            None,
            None,
            false,
            MergeMode::LastRow,
        );
        oversized_memtable.write_bulk(oversized).unwrap();
        let parts = oversized_memtable.parts.read().unwrap();
        assert!(parts.unordered_part.is_empty());
        assert_eq!(1, parts.parts.len());
    }

    #[test]
    fn test_bulk_memtable_unordered_part_with_ranges() {
        let metadata = metadata_for_test();
        let memtable = BulkMemtable::new(
            1003,
            BulkMemtableConfig::default(),
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );

        // Set small thresholds
        memtable.set_unordered_part_threshold(3);
        memtable.set_unordered_part_compact_threshold(100); // High threshold to prevent auto-compaction

        // Write several small parts that stay in unordered_part
        for i in 0..3 {
            let part = create_bulk_part_with_converter(
                &format!("key_{}", i),
                i,
                vec![1000 + i as i64 * 100],
                vec![Some(i as f64 * 10.0)],
                100 + i as u64,
            )
            .unwrap();
            assert_eq!(1, part.num_rows());
            memtable.write_bulk(part).unwrap();
        }

        let stats = memtable.stats();
        assert_eq!(3, stats.num_rows);

        // Test that ranges() can correctly read from unordered_part
        let predicate_group = PredicateGroup::new(&metadata, &[]).unwrap();
        let ranges = memtable
            .ranges(
                None,
                RangesOptions::default().with_predicate(predicate_group),
            )
            .unwrap();

        // Should have 1 range for the unordered_part
        assert_eq!(1, ranges.ranges.len());
        let total_rows: usize = ranges.ranges.values().map(|r| r.stats().num_rows()).sum();
        assert_eq!(3, total_rows);

        // Verify data is sorted correctly in the range
        let range = ranges.ranges.get(&0).unwrap();
        let record_batch_iter = range.build_record_batch_iter(None, None).unwrap();

        let mut total_rows = 0;
        for batch_result in record_batch_iter {
            let batch = batch_result.unwrap();
            total_rows += batch.num_rows();
            // Verify data is properly sorted by primary key
            assert!(batch.num_rows() > 0);
        }
        assert_eq!(3, total_rows);
    }

    #[test]
    fn test_keys_only_ranges_keep_unordered_buffers_unsorted() -> WhateverResult<()> {
        use datatypes::value::Value;

        let metadata = metadata_for_test();
        let codec = build_primary_key_codec(&metadata);
        let memtable = BulkMemtable::new(
            1006,
            BulkMemtableConfig::default(),
            metadata,
            None,
            None,
            false,
            MergeMode::LastRow,
        );
        memtable.set_unordered_part_threshold(10);
        memtable.set_unordered_part_compact_threshold(usize::MAX);

        let encode_key = |k0: &str, k1: u32| -> WhateverResult<bytes::Bytes> {
            let mut encoded = Vec::new();
            codec.encode_values(
                &[(0, Value::from(k0)), (1, Value::UInt32(k1))],
                &mut encoded,
            )?;
            Ok(bytes::Bytes::from(encoded))
        };
        let z_key = encode_key("z", 1)?;
        let a_key = encode_key("a", 2)?;

        memtable.write_bulk(create_bulk_part_with_converter(
            "z",
            1,
            vec![2000],
            vec![Some(1.0)],
            10,
        )?)?;
        memtable.write_bulk(create_bulk_part_with_converter(
            "a",
            2,
            vec![1000],
            vec![Some(2.0)],
            20,
        )?)?;
        memtable.write_bulk(create_bulk_part_with_converter(
            "z",
            1,
            vec![3000],
            vec![Some(3.0)],
            30,
        )?)?;

        let ranges = memtable.ranges(None, RangesOptions::default().with_keys_only(true))?;
        assert_eq!(3, ranges.ranges.len());
        let mut keys = Vec::new();
        let mut time_ranges = Vec::new();
        for range in ranges.ranges.values() {
            time_ranges.push(range.stats().time_range());
            let Some(keys_iter) = range.primary_keys() else {
                return Err("keys-only range must expose primary keys"
                    .to_string()
                    .into());
            };
            keys.extend(keys_iter);
        }
        assert_eq!(vec![z_key.clone(), a_key, z_key], keys);
        assert_eq!(
            vec![
                Some((
                    Timestamp::new_millisecond(2000),
                    Timestamp::new_millisecond(2000)
                )),
                Some((
                    Timestamp::new_millisecond(1000),
                    Timestamp::new_millisecond(1000)
                )),
                Some((
                    Timestamp::new_millisecond(3000),
                    Timestamp::new_millisecond(3000)
                )),
            ],
            time_ranges
        );
        Ok(())
    }

    /// Helper to create a BulkPartWrapper from a BulkPart.
    fn create_bulk_part_wrapper(part: BulkPart) -> BulkPartWrapper {
        wrap_part(PartToMerge::Bulk {
            part,
            file_id: FileId::random(),
        })
    }

    fn wrap_part(part: PartToMerge) -> BulkPartWrapper {
        BulkPartWrapper::track(
            part,
            &Arc::new(AllocTracker::new(None)),
            &mut Derivation::default(),
        )
    }

    /// Bytes a part keeps in memory: an encoded Parquet part holds its data and parsed metadata.
    fn expected_held_bytes(part: &PartToMerge) -> usize {
        match part {
            PartToMerge::Encoded { part, .. } => {
                part.data().unwrap().len() + part.parquet_metadata().unwrap().memory_size()
            }
            PartToMerge::Bulk { part, .. } => part.retained_size(),
            PartToMerge::Multi { part, .. } => part.estimated_size(),
        }
    }

    #[test]
    fn test_may_merge_parts_below_threshold() {
        let mut bulk_parts = BulkParts::default();

        // Add one fewer part than the merge threshold.
        for i in 0..DEFAULT_MERGE_THRESHOLD - 1 {
            let part = create_bulk_part_with_converter(
                &format!("key_{}", i),
                i as u32,
                vec![1000 + i as i64 * 100],
                vec![Some(i as f64 * 10.0)],
                100 + i as u64,
            )
            .unwrap();
            bulk_parts.install(create_bulk_part_wrapper(part));
            if i == 0 {
                assert!(!bulk_parts.may_merge_parts(0));
                assert!(!bulk_parts.may_merge_parts(1));
            }
        }

        // There are not enough parts to merge.
        assert!(!bulk_parts.may_merge_parts(DEFAULT_MERGE_THRESHOLD));
    }

    #[test]
    fn test_may_merge_parts_at_threshold() {
        let mut bulk_parts = BulkParts::default();
        let merge_threshold = 8;

        // Add 8 bulk parts (at merge_threshold)
        for i in 0..merge_threshold {
            let part = create_bulk_part_with_converter(
                &format!("key_{}", i),
                i as u32,
                vec![1000 + i as i64 * 100],
                vec![Some(i as f64 * 10.0)],
                100 + i as u64,
            )
            .unwrap();
            bulk_parts.install(create_bulk_part_wrapper(part));
        }

        // Should trigger merge since we have 8 parts
        assert!(bulk_parts.may_merge_parts(merge_threshold));
    }

    #[test]
    fn test_raw_parts_do_not_use_encoded_merge_limit() {
        let mut bulk_parts = BulkParts::default();
        let merge_threshold = 4;
        for i in 0..merge_threshold {
            let part = create_bulk_part_with_converter(
                &format!("key_{}", i),
                i as u32,
                vec![1000 + i as i64],
                vec![Some(i as f64)],
                100 + i as u64,
            )
            .unwrap();
            bulk_parts.install(create_bulk_part_wrapper(part));
        }

        let max_size = bulk_parts.parts[0].estimated_size();
        assert!(bulk_parts.may_merge_parts(merge_threshold));
        assert_eq!(
            1,
            bulk_parts
                .collect_parts_to_merge(merge_threshold, 1, max_size)
                .groups
                .len()
        );
    }

    #[test]
    fn test_may_merge_parts_with_merging_flag() {
        let mut bulk_parts = BulkParts::default();
        let merge_threshold = 8;

        // Add 10 bulk parts
        for i in 0..10 {
            let part = create_bulk_part_with_converter(
                &format!("key_{}", i),
                i as u32,
                vec![1000 + i as i64 * 100],
                vec![Some(i as f64 * 10.0)],
                100 + i as u64,
            )
            .unwrap();
            bulk_parts.install(create_bulk_part_wrapper(part));
        }

        // Should trigger merge since we have 10 parts
        assert!(bulk_parts.may_merge_parts(merge_threshold));

        // Mark first 3 parts as merging
        for wrapper in bulk_parts.parts.iter_mut().take(3) {
            wrapper.merging = true;
        }

        // Now only 7 parts are available for merging, should not trigger
        assert!(!bulk_parts.may_merge_parts(merge_threshold));
    }

    #[test]
    fn test_compact_task_guard() {
        let compacting = Arc::new(AtomicBool::new(false));
        let guard = CompactTaskGuard::try_new(compacting.clone()).unwrap();
        assert!(compacting.load(Ordering::Relaxed));
        assert!(CompactTaskGuard::try_new(compacting.clone()).is_none());
        drop(guard);
        assert!(!compacting.load(Ordering::Relaxed));
        assert!(CompactTaskGuard::try_new(compacting.clone()).is_some());
        assert!(!compacting.load(Ordering::Relaxed));
    }

    #[test]
    fn test_compact_scheduling_disabled() {
        let memtable = BulkMemtable::new(
            0,
            BulkMemtableConfig {
                merge_threshold: 2,
                max_merge_groups: 0,
                ..Default::default()
            },
            metadata_for_test(),
            None,
            Some(Arc::new(CompactDispatcher::new(0))),
            false,
            MergeMode::LastRow,
        );
        let part =
            create_bulk_part_with_converter("key", 0, vec![1000], vec![Some(1.0)], 0).unwrap();
        memtable.parts.write().unwrap().parts = vec![
            create_bulk_part_wrapper(part.clone()),
            create_bulk_part_wrapper(part),
        ];
        memtable.schedule_compact();
        assert!(!memtable.compacting.load(Ordering::Relaxed));
    }

    #[test]
    fn test_collect_parts_to_merge_sequence_components() {
        let make_part = |min, max| {
            let mut part =
                create_bulk_part_with_converter("key", 0, vec![1000], vec![Some(1.0)], max)
                    .unwrap();
            part.min_sequence = min;
            part
        };
        let metadata = metadata_for_test();
        let encoder = BulkPartEncoder::new(metadata.clone(), DEFAULT_ROW_GROUP_SIZE).unwrap();
        // Deliberately use installation order rather than sequence order.
        let mut parts = BulkParts {
            parts: vec![
                create_bulk_part_wrapper(make_part(70, 70)),
                create_bulk_part_wrapper(make_part(10, 30)),
                wrap_part(PartToMerge::Multi {
                    part: MultiBulkPart::from_bulk_part(make_part(35, 50), &metadata),
                    file_id: FileId::random(),
                }),
                create_bulk_part_wrapper(make_part(60, 60)),
                wrap_part(PartToMerge::Encoded {
                    part: encoder.encode_part(&make_part(20, 40)).unwrap().unwrap(),
                    file_id: FileId::random(),
                }),
            ],
            ..Default::default()
        };
        // The oversized encoded part connects three intervals transitively;
        // neither the merge threshold nor its size may split that component.
        assert!(parts.may_merge_parts(parts.parts.len()));
        assert_eq!(
            vec![vec![1, 4, 2], vec![3, 0]],
            parts.pick_merge_groups(2, 2, 1)
        );
        // The hint may schedule a merge even when unordered writes block all parts.
        parts.unordered_part.push(make_part(0, 100));
        assert!(parts.may_merge_parts(2));
        assert!(parts.pick_merge_groups(2, 2, 1).is_empty());
        parts.unordered_part.clear();

        // Touching the unordered interval blocks the entire transitive component.
        parts.unordered_part.push(make_part(50, 55));
        assert_eq!(vec![vec![3, 0]], parts.pick_merge_groups(2, 2, 1));
        parts.unordered_part.clear();

        // Even without overlap, a group cannot straddle pending small writes.
        parts.unordered_part.push(make_part(65, 65));
        assert_eq!(vec![vec![1, 4, 2]], parts.pick_merge_groups(2, 2, 1));
        parts.unordered_part.clear();

        parts.parts[4].merging = true;
        let selected = parts.collect_parts_to_merge(2, 2, 1);
        assert_eq!(1, selected.groups.len());
        assert_eq!(
            vec![60, 70],
            selected.groups[0]
                .iter()
                .map(|p| p.part.max_sequence())
                .collect::<Vec<_>>()
        );
        assert!(!parts.parts[1].merging);
        assert!(!parts.parts[2].merging);
    }

    #[test]
    fn test_encoded_merge_candidate_size_limit() {
        assert!(BulkParts::is_merge_candidate_by_size(false, usize::MAX, 8));
        assert!(BulkParts::is_merge_candidate_by_size(true, 8, 8));
        assert!(!BulkParts::is_merge_candidate_by_size(true, 9, 8));
    }

    #[test]
    fn test_bulk_part_encoder_preserves_byte_stream_split() -> WhateverResult<()> {
        let metadata = metadata_for_test();
        let bulk_part = create_bulk_part_with_converter(
            "byte_stream_split",
            0,
            vec![1000, 2000],
            vec![Some(10.0), Some(20.0)],
            100,
        )?;
        let encoder = BulkPartEncoder::new_with_float_field_encoding(
            metadata,
            DEFAULT_ROW_GROUP_SIZE,
            FloatFieldEncoding::ByteStreamSplit,
        )?;
        let encoded_part = encoder.encode_part(&bulk_part)?.unwrap();
        let field_column = encoded_part
            .parquet_metadata()
            .unwrap()
            .row_groups()
            .iter()
            .flat_map(|row_group| row_group.columns())
            .find(|column| {
                column.column_path().string() == "v1"
                    && column.column_type() == PhysicalType::DOUBLE
            })
            .expect("Float64 field should be present in encoded bulk part");

        assert!(
            field_column
                .encodings()
                .any(|encoding| encoding == Encoding::BYTE_STREAM_SPLIT)
        );
        Ok(())
    }

    #[test]
    fn test_bulk_part_encoder_matches_sst_writer_internal_encodings() -> WhateverResult<()> {
        let metadata = metadata_for_test();
        let bulk_part = create_bulk_part_with_converter(
            "key",
            0,
            vec![1000, 2000, 3000],
            vec![Some(1.0), Some(2.0), Some(3.0)],
            100,
        )?;
        let encoder = BulkPartEncoder::new(metadata, DEFAULT_ROW_GROUP_SIZE)?;
        let encoded_part = encoder.encode_part(&bulk_part)?.unwrap();
        let columns = encoded_part
            .parquet_metadata()
            .unwrap()
            .row_group(0)
            .columns();

        for name in ["ts", SEQUENCE_COLUMN_NAME] {
            let column = columns
                .iter()
                .find(|column| column.column_path().string() == name)
                .unwrap();
            assert!(
                column
                    .encodings()
                    .any(|encoding| encoding == Encoding::DELTA_BINARY_PACKED),
                "{name}"
            );
            assert!(column.dictionary_page_offset().is_none(), "{name}");
        }
        let op_type = columns
            .iter()
            .find(|column| column.column_path().string() == OP_TYPE_COLUMN_NAME)
            .unwrap();
        assert_eq!(Compression::UNCOMPRESSED, op_type.compression());
        Ok(())
    }

    #[test]
    fn test_encoded_json2_keeps_decoded_size() -> Result<(), Box<dyn Error>> {
        let metadata = mock_metadata_with_json2(JsonSettings::default());
        let value = json!({"payload": {"message": "x".repeat(4096)}});
        let input =
            mock_bulk_part_with_json2_values(&metadata, (0..256).collect(), vec![value; 256], 100)?;
        let decoded = input.decoded_size() as u64;
        assert!(decoded >= 256 * 4096);
        let encoder = BulkPartEncoder::new(metadata, DEFAULT_ROW_GROUP_SIZE)?;
        let single = encoder.encode_part(&input)?.ok_or("missing encoded part")?;
        assert!(single.decoded_size() >= decoded);

        // Metrics can already contain bytes from a previous part.
        let mut metrics = BulkPartEncodeMetrics {
            raw_size: 42,
            ..Default::default()
        };
        let batches = vec![Ok(input.batch.clone()), Ok(input.batch.clone())];
        let encoded = encoder
            .encode_record_batch_iter(
                Box::new(batches.into_iter()),
                input.batch.schema(),
                0,
                255,
                100..=100,
                &mut metrics,
            )?
            .ok_or("missing merged part")?;
        assert_eq!(metrics.raw_size as u64, 42 + 2 * decoded);
        assert_eq!(encoded.metadata().decoded_bytes, 2 * decoded);
        assert!(encoded.decoded_size() >= 2 * decoded);
        let part = PartToMerge::Encoded {
            part: encoded,
            file_id: FileId::random(),
        };
        assert!(
            part.batch_size_statistics(2 * decoded)
                .any(|(rows, bytes)| bytes.div_ceil(rows) >= 4096)
        );
        Ok(())
    }

    #[test]
    fn test_encoded_part_batch_size_uses_widest_row_group() {
        const NUM_ROWS: usize = 14;
        const ROW_GROUP_SIZE: usize = 4;

        let metadata = metadata_for_test();
        let timestamps = (0..NUM_ROWS as i64).collect::<Vec<_>>();
        let field_values = (0..NUM_ROWS)
            .map(|value| Some(value as f64))
            .collect::<Vec<_>>();
        let bulk_part =
            create_bulk_part_with_converter("key", 0, timestamps, field_values, 0).unwrap();
        let encoder = BulkPartEncoder::new(metadata, ROW_GROUP_SIZE).unwrap();
        let encoded_part = encoder.encode_part(&bulk_part).unwrap().unwrap();
        let expected = encoded_part
            .parquet_metadata()
            .unwrap()
            .row_groups()
            .iter()
            .map(|row_group| {
                let bytes: u64 = row_group
                    .columns()
                    .iter()
                    .map(|column| column.uncompressed_size() as u64)
                    .sum();
                (row_group.num_rows() as u64, bytes)
            })
            .max_by_key(|(rows, bytes)| bytes.div_ceil(*rows))
            .unwrap();
        let decoded = encoded_part.decoded_size();
        let part = PartToMerge::Encoded {
            part: encoded_part,
            file_id: FileId::random(),
        };

        assert!(
            part.batch_size_statistics(decoded)
                .any(|stat| stat == expected)
        );
    }

    #[test]
    fn test_primary_key_iterator_pins_raw_and_merged_parts() -> Result<(), Box<dyn Error>> {
        for count in [1, 2] {
            let manager = Arc::new(WriteBufferManagerImpl::new(1 << 20));
            let memtable = BulkMemtable::new(
                1,
                BulkMemtableConfig {
                    merge_threshold: 2,
                    ..Default::default()
                },
                metadata_for_test(),
                Some(manager.clone()),
                None,
                false,
                MergeMode::LastRow,
            );
            memtable.set_unordered_part_threshold(0);
            for i in 0..count {
                memtable.write_bulk(create_bulk_part_with_converter(
                    &"x".repeat(4096),
                    i,
                    vec![1000],
                    vec![Some(1.0)],
                    100 + u64::from(i),
                )?)?;
            }
            let held = manager.memory_usage();
            if count == 2 {
                let parts = memtable.parts.read().map_err(|_| "poisoned parts lock")?;
                let [wrapper] = parts.parts.as_slice() else {
                    return Err("expected one part".into());
                };
                let PartToMerge::Multi { part, .. } = &wrapper.part else {
                    return Err("expected merged part".into());
                };
                let rows = tracked::batches_estimated_size(&part.batches);
                assert!(part.stats_size() >= 2 * 4096);
                assert_eq!(rows + part.stats_size(), held);
                assert_eq!(part.decoded_size(), wrapper.charge.decoded);
            }
            let ranges = memtable.ranges(None, RangesOptions::default().with_keys_only(true))?;
            let mut iter = ranges
                .ranges
                .values()
                .next()
                .and_then(|r| r.primary_keys())
                .ok_or("missing primary keys")?;
            memtable.freeze()?;
            drop(ranges);
            drop(memtable);
            assert!(held > 0);
            assert_eq!(held, manager.memory_usage());
            assert_eq!(0, manager.mutable_usage());
            assert!(iter.next().is_some());
            drop(iter);
            assert_eq!(0, manager.memory_usage());
        }
        Ok(())
    }

    #[test]
    fn test_bulk_memtable_ranges_with_multi_bulk_part() {
        let metadata = metadata_for_test();
        let merge_threshold = 8;
        let config = BulkMemtableConfig {
            merge_threshold,
            ..Default::default()
        };
        let memtable = BulkMemtable::new(
            2005,
            config,
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );
        // Disable unordered_part for this test
        memtable.set_unordered_part_threshold(0);

        // Write enough bulk parts to trigger merge (merge_threshold = 8)
        // Each part has small number of rows so total < DEFAULT_ROW_GROUP_SIZE
        // This will result in MultiBulkPart after compaction
        for i in 0..merge_threshold {
            let part = create_bulk_part_with_converter(
                &format!("key_{}", i),
                i as u32,
                vec![1000 + i as i64 * 100, 2000 + i as i64 * 100],
                vec![Some(i as f64 * 10.0), Some(i as f64 * 10.0 + 1.0)],
                100 + i as u64,
            )
            .unwrap();
            memtable.write_bulk(part).unwrap();
        }

        // Compact to trigger MultiBulkPart creation (since total rows < DEFAULT_ROW_GROUP_SIZE)
        memtable.compact(false).unwrap();

        // Verify we can read from the memtable
        let predicate_group = PredicateGroup::new(&metadata, &[]).unwrap();
        let ranges = memtable
            .ranges(
                None,
                RangesOptions::default().with_predicate(predicate_group),
            )
            .unwrap();

        assert_eq!(1, ranges.ranges.len());
        let expected_rows = merge_threshold * 2; // Each part has 2 rows
        let total_rows: usize = ranges.ranges.values().map(|r| r.stats().num_rows()).sum();
        assert_eq!(expected_rows, total_rows);

        // Read all data
        let mut total_rows_read = 0;
        for range in ranges.ranges.values() {
            assert!(range.is_record_batch());
            let record_batch_iter = range.build_record_batch_iter(None, None).unwrap();

            for batch_result in record_batch_iter {
                let batch = batch_result.unwrap();
                total_rows_read += batch.num_rows();
            }
        }
        assert_eq!(expected_rows, total_rows_read);
    }

    #[test]
    fn test_multi_bulk_range_iter_builder_all_pruned() {
        let metadata = metadata_for_test();
        let merge_threshold = 8;
        let config = BulkMemtableConfig {
            merge_threshold,
            ..Default::default()
        };
        let memtable = BulkMemtable::new(
            2006,
            config,
            metadata.clone(),
            None,
            None,
            false,
            MergeMode::LastRow,
        );
        memtable.set_unordered_part_threshold(0);

        // Write enough bulk parts to trigger merge into MultiBulkPart.
        for i in 0..merge_threshold {
            let part = create_bulk_part_with_converter(
                &format!("key_{}", i),
                i as u32,
                vec![1000 + i as i64 * 100, 2000 + i as i64 * 100],
                vec![Some(i as f64 * 10.0), Some(i as f64 * 10.0 + 1.0)],
                100 + i as u64,
            )
            .unwrap();
            memtable.write_bulk(part).unwrap();
        }
        memtable.compact(false).unwrap();

        // Use a predicate that matches no rows so all batches are pruned.
        let filter = datafusion_expr::col("k0").eq(datafusion_expr::lit("nonexistent"));
        let predicate_group = PredicateGroup::new(&metadata, &[filter]).unwrap();
        let ranges = memtable
            .ranges(
                None,
                RangesOptions::default().with_predicate(predicate_group),
            )
            .unwrap();

        // Should return ranges but each range should produce an empty iterator
        // instead of an error.
        for range in ranges.ranges.values() {
            assert!(range.is_record_batch());
            let record_batch_iter = range.build_record_batch_iter(None, None).unwrap();
            let total_rows: usize = record_batch_iter.map(|r| r.unwrap().num_rows()).sum();
            assert_eq!(0, total_rows);
        }
    }
}
