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

//! Memtables are write buffers for regions.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub use bulk::part::EncodedBulkPart;
use bytes::Bytes;
use common_time::Timestamp;
use datatypes::arrow::datatypes::SchemaRef;
use datatypes::arrow::record_batch::RecordBatch;
use mito_codec::key_values::KeyValue;
pub use mito_codec::key_values::KeyValues;
use mito_codec::row_converter::{PrimaryKeyCodec, build_primary_key_codec};
use partition::expr::PartitionExpr;
use snafu::ensure;
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::{RegionMetadata, RegionMetadataRef};
use store_api::storage::{ColumnId, RegionId, SequenceNumber, SequenceRange};

use crate::config::MitoConfig;
use crate::error::{InvalidRegionOptionsSnafu, Result, UnsupportedOperationSnafu};
use crate::flush::WriteBufferManagerRef;
use crate::memtable::bulk::{BulkMemtableBuilder, BulkMemtableConfig, CompactDispatcher};
use crate::memtable::time_series::TimeSeriesMemtableBuilder;
use crate::metrics::WRITE_BUFFER_BYTES;
use crate::read::Batch;
use crate::read::batch_adapter::BatchToRecordBatchAdapter;
use crate::read::prune::PruneTimeIterator;
use crate::read::scan_region::PredicateGroup;
use crate::region::options::{MemtableOptions, MergeMode, RegionOptions};
use crate::sst::FormatType;
use crate::sst::file::FileTimeRange;
use crate::sst::parquet::SstInfo;
use crate::sst::parquet::file_range::PreFilterMode;

mod builder;
pub mod bulk;
pub mod simple_bulk_memtable;
mod stats;
pub mod time_partition;
pub mod time_series;
pub(crate) mod version;

pub use bulk::part::{
    BulkPart, BulkPartEncoder, BulkPartMeta, UnorderedPart, record_batch_estimated_size,
    sort_primary_key_record_batch,
};
#[cfg(any(test, feature = "test"))]
pub use time_partition::filter_record_batch;

/// Groups sequence intervals into ordered, disjoint components. A component must
/// not be split during a partial merge: an excluded interval could contain an
/// intermediate row version. Bounds may conservatively include removed rows.
pub(crate) fn group_by_sequence<T>(
    mut parts: Vec<T>,
    bounds: impl Fn(&T) -> (SequenceNumber, SequenceNumber),
) -> Vec<Vec<T>> {
    parts.sort_by_key(&bounds);
    let mut groups: Vec<Vec<T>> = Vec::new();
    let mut group_max = 0;
    for part in parts {
        let (min, max) = bounds(&part);
        match groups.last_mut() {
            Some(group) if min <= group_max => {
                group.push(part);
                group_max = group_max.max(max);
            }
            _ => {
                groups.push(vec![part]);
                group_max = max;
            }
        }
    }
    groups
}

/// Id for memtables.
///
/// Should be unique under the same region.
pub type MemtableId = u32;

/// The cursor of one piece of a region's value domain: the expression selecting the piece
/// together with the rows a read still owes on it.
///
/// A sequence number belongs to the domain of the region that allocated it, so a row is
/// compared against the cursor of the piece its own tag values fall into rather than against
/// one floor for the whole region: after two pieces advanced independently, that floor is the
/// least advanced piece and re-delivers the rows a more advanced piece has already consumed.
#[derive(Debug, Clone)]
pub struct PieceCursor {
    /// Expression selecting the piece, or `None` for the region's complete value domain.
    ///
    /// A whole-domain piece selects every row, which is what a cursor shard that names no
    /// expression means: its range still bounds the rows, even though no expression can tell
    /// which piece a row belongs to.
    pub expr: Option<PartitionExpr>,
    /// Last sequence consumed in the piece (exclusive lower bound).
    pub seq: SequenceNumber,
    /// Last sequence the piece's delta covers (inclusive upper bound), when stated.
    pub until: Option<SequenceNumber>,
}

impl PieceCursor {
    /// The rows this piece still owes: `seq < number <= until`, or `seq < number` when the
    /// piece states no upper bound.
    pub fn rows_owed(&self) -> SequenceRange {
        match self.until {
            Some(max) => SequenceRange::GtLtEq { min: self.seq, max },
            None => SequenceRange::Gt { min: self.seq },
        }
    }
}

/// The cursor of every piece of one region's value domain.
pub type RegionPieceCursors = Arc<Vec<PieceCursor>>;

/// Options for querying ranges from a memtable.
#[derive(Clone)]
pub struct RangesOptions {
    /// Whether the ranges are being queried for flush.
    pub for_flush: bool,
    /// Mode to pre-filter columns in ranges.
    pub pre_filter_mode: PreFilterMode,
    /// Predicate to filter the data.
    pub predicate: PredicateGroup,
    /// Sequence range to filter the data.
    pub sequence: Option<SequenceRange>,
    /// The cursor of each piece a row of this memtable may belong to.
    ///
    /// When present, a row is delivered only when its own sequence lies in the range of the
    /// piece its tag values fall into: the cursor of that piece replaces the lower bound
    /// [`Self::sequence`] states, which is the least advanced piece of the region and cannot
    /// tell a row of a more advanced piece from a consumed one. The upper bound of
    /// [`Self::sequence`] still bounds every row.
    ///
    /// `None` (or an empty set) keeps the region-level floor as the whole rule.
    pub creator_slices: Option<RegionPieceCursors>,
    /// Maximum number of rows readers should produce in one batch.
    pub batch_size: usize,
}

impl Default for RangesOptions {
    fn default() -> Self {
        Self {
            for_flush: false,
            pre_filter_mode: PreFilterMode::All,
            predicate: PredicateGroup::default(),
            sequence: None,
            creator_slices: None,
            batch_size: crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
        }
    }
}

impl RangesOptions {
    /// Creates a new [RangesOptions] for flushing.
    pub fn for_flush() -> Self {
        Self {
            for_flush: true,
            pre_filter_mode: PreFilterMode::All,
            predicate: PredicateGroup::default(),
            sequence: None,
            creator_slices: None,
            batch_size: crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
        }
    }

    /// Sets the pre-filter mode.
    #[must_use]
    pub fn with_pre_filter_mode(mut self, pre_filter_mode: PreFilterMode) -> Self {
        self.pre_filter_mode = pre_filter_mode;
        self
    }

    /// Sets the predicate.
    #[must_use]
    pub fn with_predicate(mut self, predicate: PredicateGroup) -> Self {
        self.predicate = predicate;
        self
    }

    /// Sets the sequence range.
    #[must_use]
    pub fn with_sequence(mut self, sequence: Option<SequenceRange>) -> Self {
        self.sequence = sequence;
        self
    }

    /// Sets the cursor of each piece a row may belong to.
    ///
    /// See [`RangesOptions::creator_slices`]: the cursor of the piece a row belongs to
    /// replaces the lower bound of [`RangesOptions::sequence`].
    #[must_use]
    pub fn with_creator_slices(mut self, creator_slices: Option<RegionPieceCursors>) -> Self {
        self.creator_slices = creator_slices;
        self
    }

    /// Sets the maximum number of rows readers should produce in one batch.
    #[must_use]
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.clamp(1, crate::sst::parquet::DEFAULT_READ_BATCH_SIZE);
        self
    }
}

#[derive(Debug, Default, Clone)]
pub struct MemtableStats {
    /// The estimated bytes allocated by this memtable from heap.
    pub estimated_bytes: usize,
    /// Estimated bytes of the rows once decoded, for sizing reads and counting written data.
    /// `None` means `estimated_bytes`, as the memtable keeps its rows decoded. A memtable that
    /// encodes rows in memory reports the bytes written into it, including rows deduplicated
    /// later.
    pub decoded_bytes: Option<usize>,
    /// The inclusive time range that this memtable contains. It is None if
    /// and only if the memtable is empty.
    pub time_range: Option<(Timestamp, Timestamp)>,
    /// Total rows in memtable
    pub num_rows: usize,
    /// Total number of ranges in the memtable.
    pub num_ranges: usize,
    /// The maximum sequence number in the memtable.
    pub max_sequence: SequenceNumber,
    /// Lower bound of the row sequences written to this memtable or range.
    /// May remain below the actual minimum after deduplication. Zero is conservative
    /// when a range does not track its minimum; the value is unused for empty memtables.
    pub min_sequence: SequenceNumber,
    /// Number of estimated timeseries in memtable.
    pub series_count: usize,
}

impl MemtableStats {
    /// Attaches the time range to the stats.
    #[cfg(any(test, feature = "test"))]
    pub fn with_time_range(mut self, time_range: Option<(Timestamp, Timestamp)>) -> Self {
        self.time_range = time_range;
        self
    }

    #[cfg(feature = "test")]
    pub fn with_max_sequence(mut self, max_sequence: SequenceNumber) -> Self {
        self.max_sequence = max_sequence;
        self
    }

    /// Returns the estimated bytes allocated by this memtable.
    pub fn bytes_allocated(&self) -> usize {
        self.estimated_bytes
    }

    /// Returns the estimated bytes of the rows once decoded.
    pub fn decoded_bytes(&self) -> usize {
        self.decoded_bytes.unwrap_or(self.estimated_bytes)
    }

    /// Returns the time range of the memtable.
    pub fn time_range(&self) -> Option<(Timestamp, Timestamp)> {
        self.time_range
    }

    /// Returns the num of total rows in memtable.
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// Returns the number of ranges in the memtable.
    pub fn num_ranges(&self) -> usize {
        self.num_ranges
    }

    /// Returns the maximum sequence number in the memtable.
    pub fn max_sequence(&self) -> SequenceNumber {
        self.max_sequence
    }

    /// Series count in memtable.
    pub fn series_count(&self) -> usize {
        self.series_count
    }
}

pub type BoxedBatchIterator = Box<dyn Iterator<Item = Result<Batch>> + Send>;

pub type BoxedRecordBatchIterator = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

/// Ranges in a memtable.
#[derive(Default)]
pub struct MemtableRanges {
    /// Range IDs and ranges.
    pub ranges: BTreeMap<usize, MemtableRange>,
}

impl MemtableRanges {
    /// Returns the total number of rows across all ranges.
    pub fn num_rows(&self) -> usize {
        self.ranges.values().map(|r| r.stats().num_rows()).sum()
    }

    /// Returns the total series count across all ranges.
    pub fn series_count(&self) -> usize {
        self.ranges.values().map(|r| r.stats().series_count()).sum()
    }

    /// Returns the maximum sequence number across all ranges.
    pub fn max_sequence(&self) -> SequenceNumber {
        self.ranges
            .values()
            .map(|r| r.stats().max_sequence())
            .max()
            .unwrap_or(0)
    }
}

impl IterBuilder for MemtableRanges {
    fn build(&self, _metrics: Option<MemScanMetrics>) -> Result<BoxedBatchIterator> {
        ensure!(
            self.ranges.len() == 1,
            UnsupportedOperationSnafu {
                err_msg: format!(
                    "Building an iterator from MemtableRanges expects 1 range, but got {}",
                    self.ranges.len()
                ),
            }
        );

        self.ranges.values().next().unwrap().build_iter()
    }

    fn is_record_batch(&self) -> bool {
        self.ranges.values().all(|range| range.is_record_batch())
    }
}

/// In memory write buffer.
pub trait Memtable: Send + Sync + fmt::Debug {
    /// Returns the id of this memtable.
    fn id(&self) -> MemtableId;

    /// Writes key values into the memtable.
    fn write(&self, kvs: &KeyValues) -> Result<()>;

    /// Writes one key value pair into the memtable.
    fn write_one(&self, key_value: KeyValue) -> Result<()>;

    /// Writes an encoded batch of into memtable.
    fn write_bulk(&self, part: crate::memtable::bulk::part::BulkPart) -> Result<()>;

    /// Returns the ranges in the memtable.
    ///
    /// The returned map contains the range id and the range after applying the predicate.
    fn ranges(
        &self,
        projection: Option<&[ColumnId]>,
        options: RangesOptions,
    ) -> Result<MemtableRanges>;

    /// Returns true if the memtable is empty.
    fn is_empty(&self) -> bool;

    /// Turns a mutable memtable into an immutable memtable.
    fn freeze(&self) -> Result<()>;

    /// Returns the [MemtableStats] info of Memtable.
    fn stats(&self) -> MemtableStats;

    /// Returns a conservative row-sequence lower bound without computing full statistics.
    /// Returns zero when write statistics are unavailable. Callers must ignore
    /// empty memtables when using this bound to constrain compaction.
    fn min_sequence(&self) -> SequenceNumber;

    /// Forks this (immutable) memtable and returns a new mutable memtable with specific memtable `id`.
    ///
    /// A region must freeze the memtable before invoking this method.
    fn fork(&self, id: MemtableId, metadata: &RegionMetadataRef) -> MemtableRef;

    /// Compacts the memtable.
    ///
    /// The `for_flush` is true when the flush job calls this method.
    fn compact(&self, for_flush: bool) -> Result<()> {
        let _ = for_flush;
        Ok(())
    }
}

pub type MemtableRef = Arc<dyn Memtable>;

/// Builder to build a new [Memtable].
pub trait MemtableBuilder: Send + Sync + fmt::Debug {
    /// Builds a new memtable instance.
    fn build(&self, id: MemtableId, metadata: &RegionMetadataRef) -> MemtableRef;

    /// Returns true if the memtable supports bulk insert and benefits from it.
    fn use_bulk_insert(&self, metadata: &RegionMetadataRef) -> bool {
        let _metadata = metadata;
        false
    }
}

pub type MemtableBuilderRef = Arc<dyn MemtableBuilder>;

/// Memtable memory allocation tracker.
#[derive(Default)]
pub struct AllocTracker {
    write_buffer_manager: Option<WriteBufferManagerRef>,
    /// Bytes allocated by the tracker.
    bytes_allocated: AtomicUsize,
    /// Whether allocating is done.
    is_done_allocating: AtomicBool,
    /// Serializes [Self::done_allocating] with charging and releasing, which all decide how
    /// much of the allocated memory counts as mutable memory of the write buffer.
    release: std::sync::Mutex<()>,
}

impl fmt::Debug for AllocTracker {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("AllocTracker")
            .field("bytes_allocated", &self.bytes_allocated)
            .field("is_done_allocating", &self.is_done_allocating)
            .finish()
    }
}

impl AllocTracker {
    /// Returns a new [AllocTracker].
    pub fn new(write_buffer_manager: Option<WriteBufferManagerRef>) -> AllocTracker {
        AllocTracker {
            write_buffer_manager,
            bytes_allocated: AtomicUsize::new(0),
            is_done_allocating: AtomicBool::new(false),
            release: std::sync::Mutex::new(()),
        }
    }

    /// Tracks `bytes` memory is allocated.
    pub(crate) fn on_allocation(&self, bytes: usize) {
        self.bytes_allocated.fetch_add(bytes, Ordering::Relaxed);
        WRITE_BUFFER_BYTES.add(bytes as i64);
        if let Some(write_buffer_manager) = &self.write_buffer_manager {
            write_buffer_manager.reserve_mem(bytes);
        }
    }

    /// Marks we have finished allocating memory so we can free it from
    /// the write buffer's limit.
    ///
    /// The region MUST ensure that it calls this method inside the region writer's write lock.
    pub(crate) fn done_allocating(&self) {
        let _release = self.release.lock().unwrap();
        if let Some(write_buffer_manager) = &self.write_buffer_manager
            && self
                .is_done_allocating
                .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            write_buffer_manager.schedule_free_mem(self.bytes_allocated.load(Ordering::Relaxed));
        }
    }

    /// Charges `bytes` to this tracker until the returned charge drops.
    ///
    /// Memtables that replace their data, or hand it to readers, keep a charge with the data so
    /// the write buffer stays charged until the last holder releases it.
    pub(crate) fn charge(self: &Arc<Self>, bytes: usize) -> MemoryCharge {
        let _release = self.release.lock().unwrap();
        self.bytes_allocated.fetch_add(bytes, Ordering::Relaxed);
        WRITE_BUFFER_BYTES.add(bytes as i64);
        if let Some(write_buffer_manager) = &self.write_buffer_manager {
            write_buffer_manager.reserve_mem(bytes);
            // Frozen memory no longer counts as mutable memory.
            if self.is_done_allocating.load(Ordering::Relaxed) {
                write_buffer_manager.schedule_free_mem(bytes);
            }
        }
        MemoryCharge {
            tracker: self.clone(),
            bytes,
        }
    }

    fn release(&self, bytes: usize) {
        let _release = self.release.lock().unwrap();
        self.bytes_allocated.fetch_sub(bytes, Ordering::Relaxed);
        WRITE_BUFFER_BYTES.sub(bytes as i64);
        if let Some(write_buffer_manager) = &self.write_buffer_manager {
            // Freezing already removed the frozen bytes from the mutable memory.
            if !self.is_done_allocating.load(Ordering::Relaxed) {
                write_buffer_manager.schedule_free_mem(bytes);
            }
            write_buffer_manager.release_mem(bytes);
        }
    }

    /// Returns bytes allocated.
    pub(crate) fn bytes_allocated(&self) -> usize {
        self.bytes_allocated.load(Ordering::Relaxed)
    }

    /// Returns the write buffer manager.
    pub(crate) fn write_buffer_manager(&self) -> Option<WriteBufferManagerRef> {
        self.write_buffer_manager.clone()
    }
}

impl Drop for AllocTracker {
    fn drop(&mut self) {
        if !self.is_done_allocating.load(Ordering::Relaxed) {
            self.done_allocating();
        }

        let bytes_allocated = self.bytes_allocated.load(Ordering::Relaxed);
        WRITE_BUFFER_BYTES.sub(bytes_allocated as i64);

        // Memory tracked by this tracker is freed.
        if let Some(write_buffer_manager) = &self.write_buffer_manager {
            write_buffer_manager.free_mem(bytes_allocated);
        }
    }
}

/// Memory charged to an [AllocTracker] until this charge drops.
///
/// The charge keeps its tracker alive, so data still held by readers stays charged after its
/// memtable is dropped. Ranges, and the iterators and encoded data built from them, hold the
/// charge; batches that an iterator passes on without copying are not covered once it drops.
pub(crate) struct MemoryCharge {
    tracker: Arc<AllocTracker>,
    bytes: usize,
}

impl MemoryCharge {
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }
}

impl fmt::Debug for MemoryCharge {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("MemoryCharge")
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl Drop for MemoryCharge {
    fn drop(&mut self) {
        self.tracker.release(self.bytes);
    }
}

/// Provider of memtable builders for regions.
#[derive(Clone)]
pub(crate) struct MemtableBuilderProvider {
    write_buffer_manager: Option<WriteBufferManagerRef>,
    config: Arc<MitoConfig>,
    default_bulk_memtable_config: BulkMemtableConfig,
    compact_dispatcher: Arc<CompactDispatcher>,
}

/// Ensures JSON2 columns use flat SST output after resolving the SST format.
pub(crate) fn ensure_json2_uses_flat_format(
    metadata: &RegionMetadata,
    options: &RegionOptions,
) -> Result<()> {
    if metadata
        .column_metadatas
        .iter()
        .any(|x| x.column_schema.data_type.is_json2())
    {
        // Bulk memtables alone do not ensure the SST writer supports JSON2.
        ensure!(
            options.sst_format == Some(FormatType::Flat),
            InvalidRegionOptionsSnafu {
                reason: "JSON2 columns require sst_format=flat",
            }
        );
    }
    Ok(())
}

impl MemtableBuilderProvider {
    pub(crate) fn new(
        write_buffer_manager: Option<WriteBufferManagerRef>,
        config: Arc<MitoConfig>,
        compact_dispatcher: Arc<CompactDispatcher>,
    ) -> Self {
        let default_bulk_memtable_config = BulkMemtableConfig::default_for_write_buffer_size(
            config.global_write_buffer_size.as_bytes() as usize,
        );

        Self {
            write_buffer_manager,
            config,
            default_bulk_memtable_config,
            compact_dispatcher,
        }
    }

    /// Parses region options with this provider's default bulk memtable config.
    pub(crate) fn parse_options(
        &self,
        region_id: RegionId,
        options: &HashMap<String, String>,
    ) -> Result<RegionOptions> {
        RegionOptions::try_from_options_with_bulk_config(
            region_id,
            options,
            &self.default_bulk_memtable_config,
        )
    }

    pub(crate) fn builder_for_options(&self, options: &RegionOptions) -> MemtableBuilderRef {
        let dedup = options.need_dedup();
        let merge_mode = options.merge_mode();
        let primary_key_encoding = options.primary_key_encoding();
        let flat_format = options
            .sst_format
            .map(|format| format == FormatType::Flat)
            .unwrap_or(self.config.default_flat_format);
        if flat_format {
            if options.memtable.is_some()
                && !matches!(&options.memtable, Some(MemtableOptions::Bulk(_)))
            {
                common_telemetry::info!(
                    "Overriding memtable config, use BulkMemtable under flat format"
                );
            }

            return Arc::new(self.bulk_memtable_builder(dedup, merge_mode, options));
        }

        if primary_key_encoding == PrimaryKeyEncoding::Sparse {
            if options.memtable.is_some()
                && !matches!(&options.memtable, Some(MemtableOptions::Bulk(_)))
            {
                common_telemetry::info!(
                    "Overriding memtable config, use BulkMemtable for sparse primary key encoding"
                );
            }
            return Arc::new(self.bulk_memtable_builder(dedup, merge_mode, options));
        }

        // The format is not flat.
        match &options.memtable {
            Some(MemtableOptions::Bulk(config)) => Arc::new(
                BulkMemtableBuilder::new(self.write_buffer_manager.clone(), !dedup, merge_mode)
                    .with_config(config.clone())
                    .with_row_group_size(options.row_group_size())
                    .with_float_field_encoding(options.float_field_encoding)
                    .with_narthex_format(
                        options.sst_format == Some(crate::sst::FormatType::Narthex),
                    )
                    .with_compact_dispatcher(self.compact_dispatcher.clone()),
            ),
            Some(MemtableOptions::TimeSeries) => Arc::new(TimeSeriesMemtableBuilder::new(
                self.write_buffer_manager.clone(),
                dedup,
                merge_mode,
            )),
            None => self.default_primary_key_memtable_builder(dedup, merge_mode),
        }
    }

    fn bulk_memtable_builder(
        &self,
        dedup: bool,
        merge_mode: MergeMode,
        options: &RegionOptions,
    ) -> BulkMemtableBuilder {
        let mut builder = BulkMemtableBuilder::new(
            self.write_buffer_manager.clone(),
            !dedup, // append_mode: true if not dedup, false if dedup
            merge_mode,
        )
        .with_config(self.default_bulk_memtable_config.clone())
        .with_row_group_size(options.row_group_size())
        .with_float_field_encoding(options.float_field_encoding)
        .with_narthex_format(options.sst_format == Some(crate::sst::FormatType::Narthex))
        .with_compact_dispatcher(self.compact_dispatcher.clone());

        if let Some(MemtableOptions::Bulk(config)) = &options.memtable {
            builder = builder.with_config(config.clone());
        }

        builder
    }

    fn default_primary_key_memtable_builder(
        &self,
        dedup: bool,
        merge_mode: MergeMode,
    ) -> MemtableBuilderRef {
        Arc::new(TimeSeriesMemtableBuilder::new(
            self.write_buffer_manager.clone(),
            dedup,
            merge_mode,
        ))
    }
}

/// Metrics for scanning a memtable.
#[derive(Clone, Default)]
pub struct MemScanMetrics(Arc<Mutex<MemScanMetricsData>>);

impl MemScanMetrics {
    /// Merges the metrics.
    pub(crate) fn merge_inner(&self, inner: &MemScanMetricsData) {
        let mut metrics = self.0.lock().unwrap();
        metrics.total_series += inner.total_series;
        metrics.num_rows += inner.num_rows;
        metrics.num_batches += inner.num_batches;
        metrics.scan_cost += inner.scan_cost;
        metrics.prefilter_cost += inner.prefilter_cost;
        metrics.prefilter_rows_filtered += inner.prefilter_rows_filtered;
    }

    /// Gets the metrics data.
    pub(crate) fn data(&self) -> MemScanMetricsData {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Clone, Default)]
pub(crate) struct MemScanMetricsData {
    /// Total series in the memtable.
    pub(crate) total_series: usize,
    /// Number of rows read.
    pub(crate) num_rows: usize,
    /// Number of batch read.
    pub(crate) num_batches: usize,
    /// Duration to scan the memtable.
    pub(crate) scan_cost: Duration,
    /// Duration of prefilter in memtable scan.
    pub(crate) prefilter_cost: Duration,
    /// Number of rows filtered by prefilter in memtable scan.
    pub(crate) prefilter_rows_filtered: usize,
}

pub(crate) enum EncodedData {
    Parquet(Bytes),
    Narthex(crate::series_index::samples::bulk::NarthexBulkPart),
}

/// Encoded range in the memtable.
pub struct EncodedRange {
    /// Encoded file data.
    pub(crate) data: EncodedData,
    /// Metadata of the encoded range.
    pub sst_info: SstInfo,
    /// Keeps the write buffer charged for `data`.
    pub(crate) _charges: Vec<Arc<MemoryCharge>>,
}

impl EncodedRange {
    /// Returns the serialized bytes of a Parquet range.
    pub fn parquet_data(&self) -> Option<&Bytes> {
        match &self.data {
            EncodedData::Parquet(bytes) => Some(bytes),
            EncodedData::Narthex(_) => None,
        }
    }
}

/// Conservative exact-key discovery without decoding sample columns.
pub type BoxedPrimaryKeyIterator = Box<dyn Iterator<Item = Bytes> + Send>;

/// Builder to build an iterator to read the range.
/// The builder should know the projection and the predicate to build the iterator.
pub trait IterBuilder: Send + Sync {
    /// Returns the iterator to read the range.
    fn build(&self, metrics: Option<MemScanMetrics>) -> Result<BoxedBatchIterator>;

    /// Returns exact keys directly when the range has a separate key representation.
    /// Keys may repeat and may include rows excluded by query visibility.
    fn primary_keys(&self) -> Option<BoxedPrimaryKeyIterator> {
        None
    }

    /// Returns whether the iterator is a record batch iterator.
    fn is_record_batch(&self) -> bool {
        false
    }

    /// Returns the record batch iterator to read the range.
    /// ## Note
    /// Implementations should ensure the iterator yields data within given time range.
    fn build_record_batch(
        &self,
        time_range: Option<(Timestamp, Timestamp)>,
        metrics: Option<MemScanMetrics>,
    ) -> Result<BoxedRecordBatchIterator> {
        let _metrics = metrics;
        let _ = time_range;
        UnsupportedOperationSnafu {
            err_msg: "Record batch iterator is not supported by this memtable",
        }
        .fail()
    }

    /// Returns a cheap schema hint for record batches yielded by this builder.
    fn record_batch_schema_hint(&self) -> Option<SchemaRef> {
        None
    }

    /// Returns the [EncodedRange] if the range is already encoded into SST.
    fn encoded_range(&self) -> Option<EncodedRange> {
        None
    }
}

pub type BoxedIterBuilder = Box<dyn IterBuilder>;

/// Computes the column IDs to read based on the projection.
///
/// If `projection` is `Some`, returns those column IDs. If `None`, returns all column IDs
/// from the metadata.
pub fn read_column_ids_from_projection(
    metadata: &RegionMetadataRef,
    projection: Option<&[ColumnId]>,
) -> Vec<ColumnId> {
    if let Some(projection) = projection {
        projection.to_vec()
    } else {
        metadata
            .column_metadatas
            .iter()
            .map(|c| c.column_id)
            .collect()
    }
}

/// Context to adapt batch iterators to record batch iterators for flat scan.
pub struct BatchToRecordBatchContext {
    metadata: RegionMetadataRef,
    codec: Arc<dyn PrimaryKeyCodec>,
    read_column_ids: Vec<ColumnId>,
}

impl BatchToRecordBatchContext {
    /// Creates a new context for adapting batch iterators.
    pub fn new(metadata: RegionMetadataRef, mut read_column_ids: Vec<ColumnId>) -> Self {
        if read_column_ids.is_empty() {
            read_column_ids.push(metadata.time_index_column().column_id);
        }

        let codec = build_primary_key_codec(&metadata);
        Self {
            metadata,
            codec,
            read_column_ids,
        }
    }

    fn adapt_iter(&self, iter: BoxedBatchIterator) -> BoxedRecordBatchIterator {
        Box::new(BatchToRecordBatchAdapter::new(
            iter,
            self.metadata.clone(),
            self.codec.clone(),
            &self.read_column_ids,
        ))
    }
}

/// Context shared by ranges of the same memtable.
pub struct MemtableRangeContext {
    /// Id of the memtable.
    id: MemtableId,
    /// Iterator builder.
    builder: BoxedIterBuilder,
    /// All filters.
    predicate: PredicateGroup,
    /// Optional context to adapt batch iterators for flat scans.
    batch_to_record_batch: Option<Arc<BatchToRecordBatchContext>>,
}

pub type MemtableRangeContextRef = Arc<MemtableRangeContext>;

impl MemtableRangeContext {
    /// Creates a new [MemtableRangeContext].
    pub fn new(id: MemtableId, builder: BoxedIterBuilder, predicate: PredicateGroup) -> Self {
        Self::new_with_batch_to_record_batch(id, builder, predicate, None)
    }

    /// Creates a new [MemtableRangeContext] with optional adapter context.
    pub fn new_with_batch_to_record_batch(
        id: MemtableId,
        builder: BoxedIterBuilder,
        predicate: PredicateGroup,
        batch_to_record_batch: Option<Arc<BatchToRecordBatchContext>>,
    ) -> Self {
        Self {
            id,
            builder,
            predicate,
            batch_to_record_batch,
        }
    }
}

/// A range in the memtable.
#[derive(Clone)]
pub struct MemtableRange {
    /// Shared context.
    context: MemtableRangeContextRef,
    /// Statistics for this memtable range.
    stats: MemtableStats,
    /// Inclusive time range of every row the range can yield, set only when
    /// the range reads content captured when it was built.
    captured_time_range: Option<(Timestamp, Timestamp)>,
}

impl MemtableRange {
    /// Creates a new range from context and stats.
    pub fn new(context: MemtableRangeContextRef, stats: MemtableStats) -> Self {
        Self {
            context,
            stats,
            captured_time_range: None,
        }
    }

    /// Marks the range as reading immutable content captured when it was
    /// built, whose rows all lie in the inclusive `time_range`. Writes after
    /// that never reach the range.
    #[must_use]
    pub(crate) fn with_captured_time_range(mut self, time_range: (Timestamp, Timestamp)) -> Self {
        self.captured_time_range = Some(time_range);
        self
    }

    /// Returns the statistics for this range.
    pub fn stats(&self) -> &MemtableStats {
        &self.stats
    }

    /// Returns the inclusive time range of the captured content, if the range
    /// reads only content captured when it was built.
    pub(crate) fn captured_time_range(&self) -> Option<(Timestamp, Timestamp)> {
        self.captured_time_range
    }

    /// Returns the id of the memtable to read.
    pub fn id(&self) -> MemtableId {
        self.context.id
    }

    /// Builds an iterator to read the range.
    /// Filters the result by the specific time range, this ensures memtable won't return
    /// rows out of the time range when new rows are inserted.
    pub fn build_prune_iter(
        &self,
        time_range: FileTimeRange,
        metrics: Option<MemScanMetrics>,
    ) -> Result<BoxedBatchIterator> {
        let iter = self.context.builder.build(metrics)?;
        let time_filters = self.context.predicate.time_filters();
        Ok(Box::new(PruneTimeIterator::new(
            iter,
            time_range,
            time_filters,
        )))
    }

    pub(crate) fn primary_keys(&self) -> Option<BoxedPrimaryKeyIterator> {
        self.context.builder.primary_keys()
    }

    /// Builds an iterator to read all rows in range.
    pub fn build_iter(&self) -> Result<BoxedBatchIterator> {
        self.context.builder.build(None)
    }

    /// Builds a record batch iterator to read rows in range.
    ///
    /// For mutable memtables (adapter path), applies time-range pruning to ensure rows
    /// outside the time range are filtered, matching the behavior of `build_prune_iter`.
    pub fn build_record_batch_iter(
        &self,
        time_range: Option<FileTimeRange>,
        metrics: Option<MemScanMetrics>,
    ) -> Result<BoxedRecordBatchIterator> {
        if self.context.builder.is_record_batch() {
            return self.context.builder.build_record_batch(time_range, metrics);
        }

        if let Some(context) = self.context.batch_to_record_batch.as_ref() {
            let iter = self.context.builder.build(metrics)?;
            let iter: BoxedBatchIterator = if let Some(time_range) = time_range {
                let time_filters = self.context.predicate.time_filters();
                Box::new(PruneTimeIterator::new(iter, time_range, time_filters))
            } else {
                iter
            };
            return Ok(context.adapt_iter(iter));
        }

        UnsupportedOperationSnafu {
            err_msg: "Record batch iterator is not supported by this memtable",
        }
        .fail()
    }

    /// Returns a cheap schema hint for record batches yielded by this range.
    pub fn record_batch_schema_hint(&self) -> Option<SchemaRef> {
        self.context.builder.record_batch_schema_hint()
    }

    /// Returns whether the iterator is a record batch iterator.
    pub fn is_record_batch(&self) -> bool {
        self.context.builder.is_record_batch()
    }

    pub fn num_rows(&self) -> usize {
        self.stats.num_rows
    }

    /// Returns the encoded range if available.
    pub fn encoded(&self) -> Option<EncodedRange> {
        self.context.builder.encoded_range()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use common_base::readable_size::ReadableSize;
    use common_error::ext::WhateverResult;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
    use store_api::metadata::RegionMetadataBuilder;
    use store_api::storage::RegionId;

    use super::*;
    use crate::flush::{WriteBufferManager, WriteBufferManagerImpl};
    use crate::memtable::bulk::BulkMemtableConfig;
    use crate::test_util::sst_util::sst_region_metadata;

    #[test]
    fn test_alloc_tracker_without_manager() {
        let tracker = AllocTracker::new(None);
        assert_eq!(0, tracker.bytes_allocated());
        tracker.on_allocation(100);
        assert_eq!(100, tracker.bytes_allocated());
        tracker.on_allocation(200);
        assert_eq!(300, tracker.bytes_allocated());

        tracker.done_allocating();
        assert_eq!(300, tracker.bytes_allocated());
    }

    #[test]
    fn test_alloc_tracker_with_manager() {
        let manager = Arc::new(WriteBufferManagerImpl::new(1000));
        {
            let tracker = AllocTracker::new(Some(manager.clone() as WriteBufferManagerRef));

            tracker.on_allocation(100);
            assert_eq!(100, tracker.bytes_allocated());
            assert_eq!(100, manager.memory_usage());
            assert_eq!(100, manager.mutable_usage());

            for _ in 0..2 {
                // Done allocating won't free the same memory multiple times.
                tracker.done_allocating();
                assert_eq!(100, manager.memory_usage());
                assert_eq!(0, manager.mutable_usage());
            }
        }

        assert_eq!(0, manager.memory_usage());
        assert_eq!(0, manager.mutable_usage());
    }

    #[test]
    fn test_memory_charge_before_and_after_freezing() {
        let manager = Arc::new(WriteBufferManagerImpl::new(1000));
        let tracker = Arc::new(AllocTracker::new(Some(
            manager.clone() as WriteBufferManagerRef
        )));
        let mutable = tracker.charge(100);
        let released_after_freeze = tracker.charge(60);
        assert_eq!(160, manager.memory_usage());
        assert_eq!(160, manager.mutable_usage());
        // Releasing a mutable charge frees both its total and its mutable usage.
        drop(mutable);
        assert_eq!(60, manager.mutable_usage());

        tracker.done_allocating();
        assert_eq!(0, manager.mutable_usage());
        // Charges taken or released after freezing only change the total usage.
        let frozen = tracker.charge(30);
        drop(released_after_freeze);
        assert_eq!(30, tracker.bytes_allocated());
        assert_eq!(30, manager.memory_usage());
        assert_eq!(0, manager.mutable_usage());

        // A charge outlives the tracker's owner and keeps the memory charged.
        drop(tracker);
        assert_eq!(30, manager.memory_usage());
        drop(frozen);
        assert_eq!(0, manager.memory_usage());
        assert_eq!(0, manager.mutable_usage());
    }

    #[test]
    fn test_alloc_tracker_without_done_allocating() {
        let manager = Arc::new(WriteBufferManagerImpl::new(1000));
        {
            let tracker = AllocTracker::new(Some(manager.clone() as WriteBufferManagerRef));

            tracker.on_allocation(100);
            assert_eq!(100, tracker.bytes_allocated());
            assert_eq!(100, manager.memory_usage());
            assert_eq!(100, manager.mutable_usage());
        }

        assert_eq!(0, manager.memory_usage());
        assert_eq!(0, manager.mutable_usage());
    }

    #[test]
    fn test_forced_bulk_memtable_preserves_bulk_config() {
        let provider = MemtableBuilderProvider::new(
            None,
            Arc::new(MitoConfig::default()),
            Arc::new(CompactDispatcher::new(1)),
        );
        let config = BulkMemtableConfig {
            merge_threshold: 7,
            encode_row_threshold: 11,
            encode_bytes_threshold: 13,
            max_merge_groups: 17,
        };
        let options = RegionOptions {
            memtable: Some(MemtableOptions::Bulk(config.clone())),
            primary_key_encoding: Some(PrimaryKeyEncoding::Sparse),
            ..Default::default()
        };

        let builder =
            provider.bulk_memtable_builder(options.need_dedup(), options.merge_mode(), &options);

        assert_eq!(&config, builder.config());
    }

    #[test]
    fn test_provider_uses_adaptive_config_for_implicit_bulk_builder() {
        let config = MitoConfig {
            global_write_buffer_size: ReadableSize::gb(8),
            ..Default::default()
        };
        let provider = MemtableBuilderProvider::new(
            None,
            Arc::new(config),
            Arc::new(CompactDispatcher::new(1)),
        );
        let options = RegionOptions::default();

        let builder =
            provider.bulk_memtable_builder(options.need_dedup(), options.merge_mode(), &options);

        assert_eq!(256 * 1024 * 1024, builder.config().encode_bytes_threshold);
    }

    #[test]
    fn test_provider_parses_bulk_memtable_with_adaptive_config() {
        let config = MitoConfig {
            global_write_buffer_size: ReadableSize::gb(8),
            ..Default::default()
        };
        let provider = MemtableBuilderProvider::new(
            None,
            Arc::new(config),
            Arc::new(CompactDispatcher::new(1)),
        );
        let options = HashMap::from([("memtable.type".to_string(), "bulk".to_string())]);

        let options = provider
            .parse_options(RegionId::new(0, 0), &options)
            .unwrap();

        let Some(MemtableOptions::Bulk(config)) = options.memtable else {
            panic!("expected bulk memtable options");
        };
        assert_eq!(256 * 1024 * 1024, config.encode_bytes_threshold);
    }

    #[test]
    fn test_provider_preserves_explicit_bulk_encode_bytes_threshold() {
        let config = MitoConfig {
            global_write_buffer_size: ReadableSize::gb(8),
            ..Default::default()
        };
        let provider = MemtableBuilderProvider::new(
            None,
            Arc::new(config),
            Arc::new(CompactDispatcher::new(1)),
        );
        let options = HashMap::from([
            ("memtable.type".to_string(), "bulk".to_string()),
            (
                "memtable.bulk.encode_bytes_threshold".to_string(),
                "13".to_string(),
            ),
        ]);

        let options = provider
            .parse_options(RegionId::new(0, 0), &options)
            .unwrap();

        let Some(MemtableOptions::Bulk(config)) = options.memtable else {
            panic!("expected bulk memtable options");
        };
        assert_eq!(13, config.encode_bytes_threshold);
    }

    #[test]
    fn test_json2_requires_flat_format() -> WhateverResult<()> {
        let mut metadata = sst_region_metadata();
        metadata.column_metadatas[2].column_schema.data_type =
            ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new()));
        let metadata = RegionMetadataBuilder::from_existing(metadata).build()?;
        let mut options = RegionOptions {
            sst_format: Some(FormatType::PrimaryKey),
            memtable: Some(MemtableOptions::TimeSeries),
            ..Default::default()
        };

        let err = ensure_json2_uses_flat_format(&metadata, &options).unwrap_err();
        assert!(
            err.to_string()
                .contains("JSON2 columns require sst_format=flat")
        );

        options.memtable = None;
        assert!(ensure_json2_uses_flat_format(&metadata, &options).is_err());

        options.memtable = Some(MemtableOptions::Bulk(BulkMemtableConfig::default()));
        assert!(ensure_json2_uses_flat_format(&metadata, &options).is_err());

        options.memtable = Some(MemtableOptions::TimeSeries);
        options.sst_format = Some(FormatType::Flat);
        ensure_json2_uses_flat_format(&metadata, &options)?;

        options.sst_format = Some(FormatType::PrimaryKey);
        options.primary_key_encoding = Some(PrimaryKeyEncoding::Sparse);
        assert!(ensure_json2_uses_flat_format(&metadata, &options).is_err());

        options.sst_format = Some(FormatType::Flat);
        ensure_json2_uses_flat_format(&metadata, &options)?;
        Ok(())
    }
}
