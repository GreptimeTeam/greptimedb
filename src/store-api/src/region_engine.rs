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

//! Region Engine's definition

use std::any::Any;
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};
use std::fmt::{Debug, Display};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use api::greptime_proto::v1::meta::{GrantedRegion as PbGrantedRegion, RegionRole as PbRegionRole};
use api::region::RegionResponse;
use api::v1::SemanticType;
use async_trait::async_trait;
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use common_recordbatch::adapter::RegionQueryStatCounters;
use common_recordbatch::{EmptyRecordBatchStream, QueryMemoryTracker, SendableRecordBatchStream};
use common_time::Timestamp;
use datafusion_common::ScalarValue;
use datafusion_execution::memory_pool::MemoryPool;
use datafusion_physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, PhysicalExpr};
use datatypes::schema::SchemaRef;
use datatypes::series::SeriesOrdering;
use datatypes::series::frame::LabelDecodeSpec;
use datatypes::series::raw::RawSeriesChunk;
use datatypes::series::samples::SeriesSchema;
use futures::FutureExt;
use futures::Stream;
use futures::future::{BoxFuture, join_all};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use crate::logstore::entry;
use crate::memory_pool::StripedUnboundedPool;
use crate::metadata::RegionMetadataRef;
use crate::region_request::{
    BatchRegionDdlRequest, RegionCatchupRequest, RegionOpenRequest, RegionPutRequest, RegionRequest,
};
use crate::sketch::SketchReader;
use crate::storage::{ColumnId, FileId, RegionId, ScanRequest, SequenceNumber};

/// The settable region role state.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum SettableRegionRoleState {
    Follower,
    DowngradingLeader,
    /// Exit staging mode and return to normal leader state. Only allowed from staging state.
    Leader,
    /// Enter staging mode. Region remains writable but disables checkpoint, compaction and flush. Only allowed from normal leader state.
    StagingLeader,
}

impl SettableRegionRoleState {
    /// Returns true for a change to follower or downgrading leader.
    pub fn is_downgrade(&self) -> bool {
        matches!(self, Self::Follower | Self::DowngradingLeader)
    }
}

impl Display for SettableRegionRoleState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SettableRegionRoleState::Follower => write!(f, "Follower"),
            SettableRegionRoleState::DowngradingLeader => write!(f, "Leader(Downgrading)"),
            SettableRegionRoleState::Leader => write!(f, "Leader"),
            SettableRegionRoleState::StagingLeader => write!(f, "Leader(Staging)"),
        }
    }
}

impl From<SettableRegionRoleState> for RegionRole {
    fn from(value: SettableRegionRoleState) -> Self {
        match value {
            SettableRegionRoleState::Follower => RegionRole::Follower,
            SettableRegionRoleState::DowngradingLeader => RegionRole::DowngradingLeader,
            SettableRegionRoleState::Leader => RegionRole::Leader,
            SettableRegionRoleState::StagingLeader => RegionRole::StagingLeader,
        }
    }
}

/// The request to set region role state.
#[derive(Debug, PartialEq, Eq)]
pub struct SetRegionRoleStateRequest {
    region_id: RegionId,
    region_role_state: SettableRegionRoleState,
}

/// The success response of setting region role state.
#[derive(Debug, PartialEq, Eq)]
pub enum SetRegionRoleStateSuccess {
    File,
    Relational,
    Mito {
        last_entry_id: entry::Id,
    },
    Metric {
        last_entry_id: entry::Id,
        metadata_last_entry_id: entry::Id,
    },
}

impl SetRegionRoleStateSuccess {
    /// Returns a [SetRegionRoleStateSuccess::File].
    pub fn file() -> Self {
        Self::File
    }

    /// Returns a [SetRegionRoleStateSuccess::Relational].
    pub fn relational() -> Self {
        Self::Relational
    }

    /// Returns a [SetRegionRoleStateSuccess::Mito] with the `last_entry_id`.
    pub fn mito(last_entry_id: entry::Id) -> Self {
        SetRegionRoleStateSuccess::Mito { last_entry_id }
    }

    /// Returns a [SetRegionRoleStateSuccess::Metric] with the `last_entry_id` and `metadata_last_entry_id`.
    pub fn metric(last_entry_id: entry::Id, metadata_last_entry_id: entry::Id) -> Self {
        SetRegionRoleStateSuccess::Metric {
            last_entry_id,
            metadata_last_entry_id,
        }
    }
}

impl SetRegionRoleStateSuccess {
    /// Returns the last entry id of the region.
    pub fn last_entry_id(&self) -> Option<entry::Id> {
        match self {
            SetRegionRoleStateSuccess::File | SetRegionRoleStateSuccess::Relational => None,
            SetRegionRoleStateSuccess::Mito { last_entry_id } => Some(*last_entry_id),
            SetRegionRoleStateSuccess::Metric { last_entry_id, .. } => Some(*last_entry_id),
        }
    }

    /// Returns the last entry id of the metadata of the region.
    pub fn metadata_last_entry_id(&self) -> Option<entry::Id> {
        match self {
            SetRegionRoleStateSuccess::File | SetRegionRoleStateSuccess::Relational => None,
            SetRegionRoleStateSuccess::Mito { .. } => None,
            SetRegionRoleStateSuccess::Metric {
                metadata_last_entry_id,
                ..
            } => Some(*metadata_last_entry_id),
        }
    }
}

/// The response of setting region role state.
#[derive(Debug)]
pub enum SetRegionRoleStateResponse {
    Success(SetRegionRoleStateSuccess),
    NotFound,
    InvalidTransition(BoxedError),
}

impl SetRegionRoleStateResponse {
    /// Returns a [SetRegionRoleStateResponse::Success] with the `File` success.
    pub fn success(success: SetRegionRoleStateSuccess) -> Self {
        Self::Success(success)
    }

    /// Returns a [SetRegionRoleStateResponse::InvalidTransition] with the error.
    pub fn invalid_transition(error: BoxedError) -> Self {
        Self::InvalidTransition(error)
    }

    /// Returns true if the response is a [SetRegionRoleStateResponse::NotFound].
    pub fn is_not_found(&self) -> bool {
        matches!(self, SetRegionRoleStateResponse::NotFound)
    }

    /// Returns true if the response is a [SetRegionRoleStateResponse::InvalidTransition].
    pub fn is_invalid_transition(&self) -> bool {
        matches!(self, SetRegionRoleStateResponse::InvalidTransition(_))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantedRegion {
    pub region_id: RegionId,
    pub region_role: RegionRole,
    /// A non-zero id the metadata plane attaches to the Follower leases of a region migration's
    /// target before the route names that target, `None` for a lease without one. It reaches the
    /// engine through [`RegionEngine::set_region_role_with_lease`]. An engine may keep it with the
    /// lease, and may use its presence to keep such a lease from demoting a region that the
    /// migration's catchup made writable and that still awaits a Leader or StagingLeader lease.
    /// Engines must not interpret its value.
    pub candidate_lease_id: Option<u64>,
    pub extensions: HashMap<String, Vec<u8>>,
}

impl GrantedRegion {
    pub fn new(region_id: RegionId, region_role: RegionRole) -> Self {
        Self {
            region_id,
            region_role,
            candidate_lease_id: None,
            extensions: HashMap::new(),
        }
    }
}

impl From<GrantedRegion> for PbGrantedRegion {
    fn from(value: GrantedRegion) -> Self {
        PbGrantedRegion {
            region_id: value.region_id.as_u64(),
            role: PbRegionRole::from(value.region_role).into(),
            candidate_lease_id: value.candidate_lease_id.unwrap_or_default(),
            extensions: value.extensions,
        }
    }
}

impl From<PbGrantedRegion> for GrantedRegion {
    fn from(value: PbGrantedRegion) -> Self {
        GrantedRegion {
            region_id: RegionId::from_u64(value.region_id),
            region_role: value.role().into(),
            // 0 means the lease carries no candidate lease id.
            candidate_lease_id: (value.candidate_lease_id != 0).then_some(value.candidate_lease_id),
            extensions: value.extensions,
        }
    }
}

/// The role of the region.
/// TODO(weny): rename it to `RegionRoleState`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RegionRole {
    // Readonly region(mito2)
    Follower,
    // Writable region(mito2), Readonly region(file).
    Leader,
    // Leader is in staging mode.
    //
    // This is leader-like and writable, but it follows the staging workflow
    // semantics instead of a normal leader's steady state.
    StagingLeader,
    // Leader is downgrading to follower.
    //
    // This state is used to prevent new write requests.
    DowngradingLeader,
}

impl Display for RegionRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RegionRole::Follower => write!(f, "Follower"),
            RegionRole::Leader => write!(f, "Leader"),
            RegionRole::StagingLeader => write!(f, "Leader(Staging)"),
            RegionRole::DowngradingLeader => write!(f, "Leader(Downgrading)"),
        }
    }
}

impl RegionRole {
    pub fn writable(&self) -> bool {
        matches!(self, RegionRole::Leader | RegionRole::StagingLeader)
    }
}

impl From<RegionRole> for PbRegionRole {
    fn from(value: RegionRole) -> Self {
        match value {
            RegionRole::Follower => PbRegionRole::Follower,
            RegionRole::Leader => PbRegionRole::Leader,
            RegionRole::StagingLeader => PbRegionRole::StagingLeader,
            RegionRole::DowngradingLeader => PbRegionRole::DowngradingLeader,
        }
    }
}

impl From<PbRegionRole> for RegionRole {
    fn from(value: PbRegionRole) -> Self {
        match value {
            PbRegionRole::Leader => RegionRole::Leader,
            PbRegionRole::StagingLeader => RegionRole::StagingLeader,
            PbRegionRole::Follower => RegionRole::Follower,
            PbRegionRole::DowngradingLeader => RegionRole::DowngradingLeader,
        }
    }
}

/// Output partition properties of the [RegionScanner].
#[derive(Debug)]
pub enum ScannerPartitioning {
    /// Unknown partitioning scheme with a known number of partitions
    Unknown(usize),
}

impl ScannerPartitioning {
    /// Returns the number of partitions.
    pub fn num_partitions(&self) -> usize {
        match self {
            ScannerPartitioning::Unknown(num_partitions) => *num_partitions,
        }
    }
}

/// Represents one data range within a partition
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PartitionRange {
    /// Start time of time index column. Inclusive.
    pub start: Timestamp,
    /// End time of time index column. Exclusive.
    pub end: Timestamp,
    /// Number of rows in this range. Is used to balance ranges between partitions.
    pub num_rows: usize,
    /// Identifier to this range. Assigned by storage engine.
    pub identifier: usize,
    /// Whether `num_rows` originates from a source whose physical row count is unknown.
    pub num_rows_unknown: bool,
}

impl PartitionRange {
    /// Returns whether this range contains any source with an unknown physical row count.
    pub const fn has_unknown_rows(&self) -> bool {
        self.num_rows_unknown
    }
}

/// Proven extremum of one column across a metadata-answered source subset.
#[derive(Default, Clone, Debug, PartialEq)]
pub enum ExactValueStat {
    /// The extremum was not requested or could not be proven.
    #[default]
    Absent,
    /// Every visible row in the subset is NULL (including an empty subset).
    AllNull,
    /// Exact non-null extremum across all visible rows in the subset.
    Value(ScalarValue),
}

/// Proven statistics of one physical column across a metadata-answered subset.
#[derive(Default, Clone, Debug, PartialEq)]
pub struct ExactColumnStats {
    /// Exact number of NULL values when proven.
    pub null_count: Option<usize>,
    /// Exact minimum value when proven.
    pub min_value: ExactValueStat,
    /// Exact maximum value when proven.
    pub max_value: ExactValueStat,
}

/// Proven statistics for a complete scan or the metadata-answered half of a
/// [`StatisticsSplit`].
#[derive(Default, Clone, Debug, PartialEq)]
pub struct MetadataAggrStats {
    /// Exact visible row count when the subset is row-set equivalent (1:1 with
    /// post-deduplication rows). `None` when only idempotent extrema are proven.
    pub exact_rows: Option<usize>,
    /// Per-column statistics keyed by physical [`ColumnId`].
    pub columns: HashMap<ColumnId, ExactColumnStats>,
}

impl MetadataAggrStats {
    /// Creates statistics holding only an exact row count.
    pub fn exact_rows(rows: usize) -> Self {
        Self {
            exact_rows: Some(rows),
            columns: HashMap::new(),
        }
    }

    /// Returns whether neither an exact row count nor any column statistic is
    /// present.
    pub fn is_empty(&self) -> bool {
        self.exact_rows.is_none() && self.columns.is_empty()
    }
}

/// Properties of the [RegionScanner].
#[derive(Debug, Default)]
pub struct ScannerProperties {
    /// A 2-dim partition ranges.
    ///
    /// The first dim vector's length represents the output partition number. The second
    /// dim is ranges within one partition.
    pub partitions: Vec<Vec<PartitionRange>>,

    /// Whether scanner is in append-only mode.
    append_mode: bool,

    /// Total rows that **may** return by scanner. This field is only read iff
    /// [ScannerProperties::append_mode] is true.
    total_rows: usize,

    /// Whether total_rows is exact before applying query predicates.
    total_rows_is_exact: bool,

    /// Proven statistics after static query predicates, prepared against the
    /// scanner's read view. Absent unless an engine has proved visibility.
    metadata_aggr_stats: Option<MetadataAggrStats>,

    /// Whether an accepted dynamic filter masks base exact row statistics until
    /// `reset_state` clears dynamic filters.
    has_dyn_filters: bool,

    /// Whether to yield an empty batch to distinguish partition ranges.
    pub distinguish_partition_range: bool,

    /// The target partitions of the scanner. 0 indicates using the number of partitions as target partitions.
    target_partitions: usize,

    /// Number of distinct SST files scanned by this scanner.
    num_sst_files: usize,

    /// Whether the scanner reads one logical metric region, including a physical
    /// metric region constrained by a table-ID filter.
    logical_region: bool,

    /// Region id that should receive query-load metrics for this scanner.
    query_load_region_id: Option<RegionId>,
    /// Counters that should receive query-load metrics for this scanner.
    query_stat_counters: Option<RegionQueryStatCounters>,
    /// Set if the identifiers of the ranges are in the order of their smallest keys.
    table_progress: Option<Arc<TableScanProgress>>,
}

/// Reports which tables of a physical metric region a scan has passed.
///
/// The scanner numbers its ranges in the order of their smallest primary keys, which
/// start with a table id, and returns the rows of each range in key order.
#[derive(Debug)]
pub struct TableScanProgress {
    /// Lower bound of the table ids in each range, by range identifier.
    first_tables: Vec<u32>,
    /// Lower bound of the table ids that each partition still returns.
    bounds: Mutex<Vec<u32>>,
}

impl TableScanProgress {
    /// Creates the progress of a scan from the first table of each range, which must be
    /// in ascending order.
    pub fn new(first_tables: Vec<u32>) -> Self {
        debug_assert!(first_tables.is_sorted());
        Self {
            first_tables,
            bounds: Mutex::new(Vec::new()),
        }
    }

    /// Records that `partition` is about to return rows of `table`, that the rows after
    /// them in the same range are not below, and that the range `next` follows, if any.
    pub fn advance(&self, partition: usize, table: u32, next: Option<usize>) {
        let next = next.map_or(u32::MAX, |range| {
            self.first_tables.get(range).copied().unwrap_or(0)
        });
        let mut bounds = self.bounds.lock().unwrap();
        if bounds.len() <= partition {
            bounds.resize(partition + 1, 0);
        }
        bounds[partition] = table.min(next);
    }

    /// Returns a table id that no later row of `partition` is below.
    pub fn lower_bound(&self, partition: usize) -> u32 {
        let bounds = self.bounds.lock().unwrap();
        bounds.get(partition).copied().unwrap_or(0)
    }
}

impl ScannerProperties {
    /// Sets the progress of a scanner whose ranges are numbered in key order.
    pub fn with_table_progress(mut self, progress: Option<Arc<TableScanProgress>>) -> Self {
        self.table_progress = progress;
        self
    }

    /// Returns the progress of a scanner whose ranges are numbered in key order.
    pub fn table_progress(&self) -> Option<&Arc<TableScanProgress>> {
        self.table_progress.as_ref()
    }

    /// Sets append mode for scanner.
    pub fn with_append_mode(mut self, append_mode: bool) -> Self {
        self.append_mode = append_mode;
        self
    }

    /// Sets total rows for scanner.
    pub fn with_total_rows(mut self, total_rows: usize) -> Self {
        self.total_rows = total_rows;
        self
    }

    /// Sets whether the source row count is exact before query predicates.
    pub fn with_total_rows_is_exact(mut self, exact: bool) -> Self {
        self.total_rows_is_exact = exact;
        self
    }

    /// Sets an exact count for the complete scan, including static predicates.
    pub fn with_exact_num_rows(mut self, rows: Option<usize>) -> Self {
        self.metadata_aggr_stats = rows.map(MetadataAggrStats::exact_rows);
        self
    }

    /// Sets the number of distinct SST files scanned by this scanner.
    pub fn with_num_sst_files(mut self, num_sst_files: usize) -> Self {
        self.num_sst_files = num_sst_files;
        self
    }

    /// Returns the number of distinct SST files scanned by this scanner.
    pub const fn num_sst_files(&self) -> usize {
        self.num_sst_files
    }

    /// Sets prepared metadata-aggregation statistics for the complete scan.
    pub fn with_metadata_aggr_stats(mut self, stats: Option<MetadataAggrStats>) -> Self {
        self.metadata_aggr_stats = stats.filter(|stats| !stats.is_empty());
        self
    }

    /// Returns the prepared exact count after all static scan predicates, unless
    /// masked by an active dynamic filter.
    pub fn exact_num_rows(&self) -> Option<usize> {
        self.metadata_aggr_stats()
            .and_then(|stats| stats.exact_rows)
    }

    /// Returns the prepared metadata-aggregation statistics for the complete
    /// scan, unless masked by an active dynamic filter.
    pub fn metadata_aggr_stats(&self) -> Option<&MetadataAggrStats> {
        if self.has_dyn_filters {
            None
        } else {
            self.metadata_aggr_stats.as_ref()
        }
    }

    /// Masks prepared statistics while at least one accepted dynamic filter is active.
    pub fn mask_for_dyn_filters(&mut self) {
        self.has_dyn_filters = true;
    }

    /// Clears the dynamic-filter statistics mask when resetting execution state.
    pub fn clear_dyn_filters_mask(&mut self) {
        self.has_dyn_filters = false;
    }

    /// Creates a new [`ScannerProperties`] with the given partitioning.
    pub fn new(partitions: Vec<Vec<PartitionRange>>, append_mode: bool, total_rows: usize) -> Self {
        Self {
            partitions,
            append_mode,
            total_rows,
            total_rows_is_exact: false,
            metadata_aggr_stats: None,
            has_dyn_filters: false,
            distinguish_partition_range: false,
            target_partitions: 0,
            num_sst_files: 0,
            logical_region: false,
            query_load_region_id: None,
            query_stat_counters: None,
            table_progress: None,
        }
    }

    /// Updates the properties with the given [PrepareRequest]. Returns whether the ranges
    /// after it only reorder or regroup the ranges before it.
    pub fn prepare(&mut self, request: PrepareRequest) -> bool {
        let mut preserved = true;
        if let Some(ranges) = request.ranges {
            preserved = same_partition_ranges(&self.partitions, &ranges);
            if !preserved {
                self.metadata_aggr_stats = None;
                self.total_rows_is_exact = false;
            }
            self.partitions = ranges;
        }
        if let Some(distinguish_partition_range) = request.distinguish_partition_range {
            self.distinguish_partition_range = distinguish_partition_range;
        }
        if let Some(target_partitions) = request.target_partitions {
            self.target_partitions = target_partitions;
        }
        preserved
    }

    /// Returns the number of actual partitions.
    pub fn num_partitions(&self) -> usize {
        self.partitions.len()
    }

    pub fn append_mode(&self) -> bool {
        self.append_mode
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    /// Returns whether the source row count is exact before query predicates,
    /// unless masked by an active dynamic filter.
    pub fn total_rows_is_exact(&self) -> bool {
        !self.has_dyn_filters && self.total_rows_is_exact
    }

    /// Returns whether the scanner reads one logical metric region, including a
    /// physical metric region constrained by a table-ID filter.
    pub fn is_logical_region(&self) -> bool {
        self.logical_region
    }

    /// Returns the target partitions of the scanner. If it is not set, returns the number of partitions.
    pub fn target_partitions(&self) -> usize {
        if self.target_partitions == 0 {
            self.num_partitions()
        } else {
            self.target_partitions
        }
    }

    /// Sets whether the scanner reads one logical metric region.
    pub fn set_logical_region(&mut self, logical_region: bool) {
        self.logical_region = logical_region;
    }

    /// Returns the region id that should receive query-load metrics.
    pub fn query_load_region_id(&self) -> Option<RegionId> {
        self.query_load_region_id
    }

    /// Returns the counters that should receive query-load metrics.
    pub fn query_stat_counters(&self) -> Option<RegionQueryStatCounters> {
        self.query_stat_counters.clone()
    }

    /// Sets the region id that should receive query-load metrics.
    pub fn set_query_load_region_id(&mut self, region_id: RegionId) {
        self.query_load_region_id = Some(region_id);
    }

    /// Sets the counters that should receive query-load metrics.
    pub fn set_query_stat_counters(&mut self, counters: RegionQueryStatCounters) {
        self.query_stat_counters = Some(counters);
    }
}

/// Checks that range assignment only reordered or regrouped the original ranges.
fn same_partition_ranges(left: &[Vec<PartitionRange>], right: &[Vec<PartitionRange>]) -> bool {
    let mut left: Vec<_> = left.iter().flatten().collect();
    let mut right: Vec<_> = right.iter().flatten().collect();
    if left.len() != right.len() {
        return false;
    }
    let key = |range: &&PartitionRange| {
        (
            range.identifier,
            range.start,
            range.end,
            range.num_rows,
            range.num_rows_unknown,
        )
    };
    left.sort_unstable_by_key(key);
    right.sort_unstable_by_key(key);
    left == right
}

/// Request to override the scanner properties.
#[derive(Default)]
pub struct PrepareRequest {
    /// Range assignment may reorder and regroup existing ranges. Exact row
    /// counts require preserving each range unchanged with its original multiplicity.
    pub ranges: Option<Vec<Vec<PartitionRange>>>,
    /// Distringuishes partition range by empty batches.
    pub distinguish_partition_range: Option<bool>,
    /// The expected number of target partitions.
    pub target_partitions: Option<usize>,
}

impl PrepareRequest {
    /// Sets the ranges.
    pub fn with_ranges(mut self, ranges: Vec<Vec<PartitionRange>>) -> Self {
        self.ranges = Some(ranges);
        self
    }

    /// Sets the distinguish partition range flag.
    pub fn with_distinguish_partition_range(mut self, distinguish_partition_range: bool) -> Self {
        self.distinguish_partition_range = Some(distinguish_partition_range);
        self
    }

    /// Sets the target partitions.
    pub fn with_target_partitions(mut self, target_partitions: usize) -> Self {
        self.target_partitions = Some(target_partitions);
        self
    }
}

/// Necessary context of the query for the scanner.
/// Direct callers should create one context per scan and reuse it across partitions.
/// The default pool is unbounded; cloning the context shares its pool.
#[derive(Clone)]
pub struct QueryScanContext {
    /// Whether the query is EXPLAIN ANALYZE VERBOSE.
    pub explain_verbose: bool,
    /// Executing node's query runtime pool, shared by all partitions of this scan.
    pub memory_pool: Arc<dyn MemoryPool>,
}

impl Default for QueryScanContext {
    fn default() -> Self {
        Self {
            explain_verbose: false,
            memory_pool: Arc::new(StripedUnboundedPool::default()),
        }
    }
}

/// A tag bound to a physical column in the scan's metadata snapshot.
#[derive(Clone, Debug)]
pub struct BoundTag {
    /// Physical region column identifier for this logical tag.
    pub column_id: ColumnId,
    /// Logical tag name visible to the query.
    pub name: Arc<str>,
}

/// Bound source for materializing labels from raw series chunks.
#[derive(Clone, Debug)]
pub enum RawLabelSource {
    /// Scan-bound metadata for labels. A producer may expose encoded keys or
    /// complete explicit labels; its stream decode specification distinguishes them.
    PrimaryKey {
        /// Metric name associated with the bound logical source.
        metric_name: Arc<str>,
        /// Physical metadata snapshot used to decode primary-key values.
        physical_metadata: RegionMetadataRef,
        /// Logical tag names mapped to physical column identifiers.
        logical_tags: Arc<[BoundTag]>,
    },
    /// The stream supplies a complete metric name and label set in each chunk, not a partial
    /// label projection; `Some(metric)` is a complete name/label set (the name itself may be
    /// absent), or, for a stream that has no identity at all, see
    /// [`NO_BOUND_LABEL_SOURCE`].
    Explicit,
}

/// The identity a stream reports when no scan-bound label source was established for it.
///
/// [`RawLabelSource`] has no "absent" variant, and [`RawLabelSource::Explicit`] is the only one that
/// carries no physical region key layout, so it stands in for "no identity" here. It is not a claim
/// that the chunks carry labels: [`RawSeriesStream::label_decode_spec`] answers that, and a stream
/// reporting this value can still return `Some` description and leave `metric` as `None` in every
/// chunk. Decoding therefore asks the description, and only an identity check asks this.
pub const NO_BOUND_LABEL_SOURCE: RawLabelSource = RawLabelSource::Explicit;

/// A stream of raw series chunks with stable schema, label binding, and ordering.
///
/// Every series has strictly increasing timestamps within and across chunks; timestamps are
/// unique per series. `Interleaved` permits a series to resume after another series; `Contiguous`
/// and `KeyThenTime` guarantee each series' chunks are contiguous. `KeyThenTime` uses the complete
/// stream identity compatible with its label binding, not just a TSID or hash. These are
/// per-stream guarantees, not query-global order, partition ownership, or finality. `is_last`
/// marks the last chunk of that series in this stream only; merging requires recomputing
/// per-input-series finalization across all related inputs, not aggregate-group finality.
/// Label interpretation is carried by the stream: [`RawSeriesStream::label_source`] states the
/// scan-bound identity a producer read under, and [`RawSeriesStream::label_decode_spec`] states the
/// label layout the stream's own chunks declare. Stream finality applies to all related input
/// series, not aggregate groups or vector-match state.
pub trait RawSeriesStream: Stream<Item = Result<RawSeriesChunk, BoxedError>> + Send {
    /// Identity layout shared by every chunk, known before the first poll.
    fn identity_encoding(&self) -> datatypes::series::frame::SeriesIdentityEncoding {
        Default::default()
    }
    /// Returns the schema shared by all chunks; raw schemas have no evaluation grid.
    fn schema(&self) -> &Arc<SeriesSchema>;
    /// Returns scan-bound label metadata. The binding does not dictate representation:
    /// chunks with a decode specification leave `metric` as `None`; otherwise they
    /// supply the complete explicit label set. The metric name itself may be absent.
    ///
    /// A stream that was decoded from a raw frame has no scan-bound identity and reports
    /// [`NO_BOUND_LABEL_SOURCE`], which reads as `Explicit` while its chunks may still carry no
    /// labels at all. That value therefore answers "is this the region I read under", never "are
    /// these labels complete": [`Self::label_decode_spec`] is the stream's statement about its
    /// encoding, and every consumer that decides whether to decode reads that instead.
    fn label_source(&self) -> &RawLabelSource;
    /// Returns the label decode description this stream declares for key-encoded labels.
    ///
    /// Every stream whose chunks carry key-encoded labels declares the description here, whether
    /// it is a storage producer or a stream reassembled from a raw frame. A consumer holding only
    /// that description can therefore decode labels without a scan-bound [`RawLabelSource`]: the
    /// description, not the binding, describes the encoding, and a receiver reporting
    /// [`NO_BOUND_LABEL_SOURCE`] still states through this description that its chunks are
    /// undecoded key chunks. A stream that carries complete labels instead answers `None`. This is
    /// the description the stream declares, not an authenticated statement about where the values
    /// came from.
    fn label_decode_spec(&self) -> Option<&LabelDecodeSpec> {
        None
    }
    /// Returns this stream's ordering guarantee.
    fn ordering(&self) -> SeriesOrdering;
}

/// A pinned raw-series stream that can be sent between threads.
pub type SendableRawSeriesStream = Pin<Box<dyn RawSeriesStream>>;

/// Stable identity metadata for one ordinal in a prepared series source.
#[derive(Clone, Debug)]
pub struct SeriesInfo {
    /// Complete source identity, not a TSID or hash alone. Every region holding a fragment of
    /// one series reports the same identity, so it must not be qualified by region.
    pub identity: datatypes::series::raw::SeriesIdentity,
    /// Complete explicit metric name and labels, not a partial label projection; or `None` for
    /// primary-key label binding (undecoded, not nameless). The metric name itself may be absent.
    pub metric: Option<datatypes::series::SeriesLabels>,
}

/// An immutable, finite selected set of series prepared for independent range reads.
///
/// The count may include series with no samples after filtering. Ordinals are stable local
/// indexes, not protocol identifiers; each has exactly one complete identity returned by
/// [`PreparedSeriesSource::series_info`], and that identity matches chunks for that ordinal.
/// Every reader exposes the same fixed schema, label binding, and ordering before polling,
/// including for an empty range, and describes labels independently of this source's lifetime.
/// Key-encoded output has `metric: None`; explicit-label output has a complete
/// `Some(metric)` matching each chunk, independently of its scan binding.
/// Ordering describes the stream, not ordinal enumeration.
///
/// Preparation, identity lookup, and reader creation do not load sample payloads or perform
/// hidden blocking I/O. The selected set is bound to the scanner's immutable MVCC view,
/// predicates, authorization, projection, labels, and existing scan resources. Readers own
/// resources needed to continue after this source or scanner is dropped. Dropping one reader
/// does not cancel sibling readers; normal ownership cleanup applies without detached work.
///
/// A range must satisfy `start <= end <= num_series()`. Invalid ranges and invalid ordinals
/// return errors; an empty in-bounds range returns an ordinary empty stream. Repeated and
/// overlapping reads are independent and do not consume shared iteration state.
pub trait PreparedSeriesSource: Send + Sync {
    /// Returns the exact, stable number of selected local series ordinals.
    fn num_series(&self) -> usize;

    /// Returns label binding shared by series metadata and every reader, without opening or
    /// polling a reader; the binding is self-contained for remote consumers.
    fn label_source(&self) -> &RawLabelSource;

    /// Returns identity metadata for an ordinal without polling sample data.
    fn series_info(&self, ordinal: usize) -> Result<SeriesInfo, BoxedError>;

    /// Creates an independent reader for the half-open ordinal range.
    fn read_series(
        &self,
        range: std::ops::Range<usize>,
    ) -> Result<SendableRawSeriesStream, BoxedError>;
}

/// Opaque identity of the rows a scan reads in a time range. See
/// [RegionScanner::time_range_fingerprints].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TimeRangeFingerprint(Vec<u8>);

/// What a scanner can tell about the rows it reads in a time range. See
/// [RegionScanner::time_range_fingerprints].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimeRangeRows {
    /// The scanner cannot vouch for the rows.
    Unknown,
    /// The scanner reads no rows.
    Empty,
    /// The identity of the rows the scanner reads.
    Fingerprint(TimeRangeFingerprint),
}

impl TimeRangeFingerprint {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// A scan of the rows matching term filters split into two source-disjoint
/// scans.
#[derive(Debug)]
pub struct TermRowsSplit {
    /// Scan of the sources whose term filter rows are proven, without the
    /// filtered column and already restricted to the matching rows.
    pub proven: RegionScannerRef,
    /// Scan of the remaining sources with the original output and filters.
    pub residual: RegionScannerRef,
}

/// A scan split into sources answered from metadata and a residual scan.
///
/// The two parts are source-disjoint when row-set equivalence holds: no row
/// the residual scan yields is included in `stats.exact_rows`, so scalar
/// aggregates over the original scan can merge `stats` once with the partial
/// aggregate of the residual scan.
#[derive(Debug)]
pub struct StatisticsSplit {
    /// Proven metadata statistics of the sources excluded from `residual`.
    pub stats: MetadataAggrStats,
    /// All remaining sources, merged and deduplicated together.
    pub residual: RegionScannerRef,
}

impl StatisticsSplit {
    /// Creates a split holding only an exact row count.
    pub fn from_exact_rows(exact_rows: usize, residual: RegionScannerRef) -> Self {
        Self {
            stats: MetadataAggrStats::exact_rows(exact_rows),
            residual,
        }
    }

    /// Returns the proven exact row count of the metadata-answered sources, if
    /// row-set equivalence holds.
    pub fn exact_rows(&self) -> Option<usize> {
        self.stats.exact_rows
    }
}

/// Which kind of [`ScanSplit`] an optimizer rule takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanSplitKind {
    Statistics,
    TermRows,
}

/// Sources of a scan an engine split off for an optimizer rule to rewrite the
/// plan with. An engine prepares at most one split per scan.
#[derive(Debug)]
pub enum ScanSplit {
    Statistics(StatisticsSplit),
    TermRows(TermRowsSplit),
}

/// A scanner that provides a way to scan the region concurrently.
///
/// The scanner splits the region into partitions so that each partition can be scanned concurrently.
/// You can use this trait to implement an [`ExecutionPlan`](datafusion_physical_plan::ExecutionPlan).
pub trait RegionScanner: Debug + DisplayAs + Send {
    fn name(&self) -> &str;

    /// Borrows the metadata statistics of a prepared split without consuming
    /// it, allowing an optimizer rule to validate all aggregate expressions
    /// before taking it with [`Self::take_split`].
    fn statistics_split_stats(&self) -> Option<&MetadataAggrStats> {
        None
    }

    /// Takes the split of `kind` an engine prepared for this scan, if any.
    ///
    /// A [`ScanSplit::Statistics`] answers a scan hinted with
    /// `metadata_aggr_hint`: the caller must replace this scanner with the
    /// residual scan and merge `stats` once, and partition assignments must use
    /// the residual scanner's ranges. A [`ScanSplit::TermRows`] answers a scan
    /// hinted with `select_term_rows`: the caller must replace this scan with
    /// the union of both scans, applying the term filters to the residual scan
    /// only.
    fn take_split(&mut self, _kind: ScanSplitKind) -> Option<ScanSplit> {
        None
    }

    /// Returns the properties of the scanner.
    fn properties(&self) -> &ScannerProperties;

    /// Returns the schema of the record batches.
    fn schema(&self) -> SchemaRef;

    /// Returns the metadata of the region.
    fn metadata(&self) -> RegionMetadataRef;

    /// Prepares the scanner with the given partition ranges.
    ///
    /// This method is for the planner to adjust the scanner's behavior based on the partition ranges.
    fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError>;

    /// Scans the partition and returns a stream of record batches.
    ///
    /// # Panics
    /// Panics if the `partition` is out of bound.
    fn scan_partition(
        &self,
        ctx: &QueryScanContext,
        metrics_set: &ExecutionPlanMetricsSet,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, BoxedError>;

    /// Checks whether this scanner can provide a raw-series scan for the given labels.
    ///
    /// This is a non-consuming preflight: it must not start a scan or otherwise consume
    /// scanner state. It checks immutable label binding, schema, and typed residual-predicate
    /// eligibility. Returning `Some` requires overriding `scan_series_partition` and
    /// promises that it can execute with this label source. `None` means the raw path is
    /// unsupported and an ordinary scan remains available. Execution must revalidate and
    /// return errors rather than falling back if the binding or schema changed since preflight.
    fn raw_series_schema(
        &self,
        _label_source: &RawLabelSource,
    ) -> Result<Option<Arc<SeriesSchema>>, BoxedError> {
        Ok(None)
    }

    /// The transport identity used by this scanner's raw streams.
    fn raw_series_identity_encoding(&self) -> datatypes::series::frame::SeriesIdentityEncoding {
        Default::default()
    }

    /// Whether raw chunks carry complete explicit labels under this scan binding.
    /// This non-consuming declaration must agree with the stream before its first poll.
    /// Returning true does not replace the immutable source binding or authorization checks.
    fn raw_series_has_explicit_labels(&self, _labels: &RawLabelSource) -> Result<bool, BoxedError> {
        Ok(false)
    }

    /// Returns the guarantee for subsequent raw scans without consuming scanner state.
    ///
    /// Legacy raw sources have no ordering declaration, so `Contiguous` is the conservative
    /// default; `Interleaved` is not representable on the raw frame wire.
    fn raw_series_ordering(&self) -> Result<SeriesOrdering, BoxedError> {
        Ok(SeriesOrdering::Contiguous)
    }

    /// Scans a partition as raw series when this source supports that path.
    ///
    /// `None` means raw capability is absent before execution and permits a legacy scan instead.
    /// `Some` selects this entrypoint, including for an empty successful stream. Errors propagate;
    /// callers must not replay a failed raw scan through the legacy path. Use only one entrypoint
    /// for a given scanner partition per execution. The explicit label source is owned by the
    /// returned stream and must be bound to this scanner's metadata snapshot.
    ///
    /// Output preserves the ordinary storage reader's pushdown and MVCC semantics. Inexact
    /// pushed-down predicates can leave false-positive candidates, just as in `scan_partition`.
    /// Implementations must preserve typed residual-predicate semantics before any lossy value
    /// conversion, or return `None` before execution when they cannot. Callers must retain
    /// residual predicate columns until those predicates are evaluated and apply the final
    /// projection afterward; raw capability does not mean filtering is complete.
    ///
    /// # Panics
    ///
    /// The default implementation panics. Implementations must override this method to support
    /// raw series scanning.
    fn scan_series_partition(
        &self,
        _ctx: &QueryScanContext,
        _metrics_set: &ExecutionPlanMetricsSet,
        _partition: usize,
        _label_source: &RawLabelSource,
    ) -> Result<Option<SendableRawSeriesStream>, BoxedError> {
        todo!()
    }

    /// Prepares scanner-wide candidates once for independent ordinal-range reads.
    ///
    /// Metadata I/O is asynchronous; sample payloads are loaded only by polling readers.
    /// The owned future does not borrow the scanner. `None` means unsupported before
    /// execution; errors must propagate without replay through a different scan path.
    /// Implementations may share preparation with their raw partition adapter.
    fn prepare_series(
        &self,
        _ctx: &QueryScanContext,
        _metrics_set: &ExecutionPlanMetricsSet,
        _label_source: &RawLabelSource,
    ) -> futures::future::BoxFuture<
        'static,
        Result<Option<Arc<dyn PreparedSeriesSource>>, BoxedError>,
    > {
        Box::pin(async { Ok(None) })
    }

    /// Check if there is any predicate exclude region partition exprs that may be executed in this scanner.
    fn has_predicate_without_region(&self) -> bool;

    /// Returns what this scanner reads in each `[start, end)` of the time index in
    /// `ranges`, which must be sorted and disjoint.
    ///
    /// Two scanners built from the same request return equal fingerprints for a range
    /// only if they read the same rows in it. A fingerprint describes the data the scanner
    /// was built on, not the region's current state, so states computed by this scan
    /// always match the fingerprint it reports. A scanner therefore returns
    /// [TimeRangeRows::Unknown] for a range that its memtable reads can add rows to,
    /// including rows written while it runs, and for every range once
    /// [RegionScanner::prepare] has replaced its ranges with anything other than a
    /// regrouping of the ranges it was built with. [TimeRangeRows::Empty] holds under the
    /// same conditions.
    ///
    /// The result does not cover dynamic filters added after the scanner is built, which
    /// can prune what it reads. Callers that reuse states computed from the rows must not
    /// do so for a scanner with dynamic filters.
    fn time_range_fingerprints(
        &self,
        ranges: &[(common_time::Timestamp, common_time::Timestamp)],
    ) -> Vec<TimeRangeRows> {
        vec![TimeRangeRows::Unknown; ranges.len()]
    }

    /// Add the given dynamic filter expressions to the predicate of the scanner.
    /// Returns a vector of booleans indicating which filter expressions were applied.
    /// true indicates the filter expression was applied(will be use by scanner to prune by stat for row group),
    /// false otherwise.
    fn add_dyn_filter_to_predicate(
        &mut self,
        filter_exprs: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Vec<bool>;

    /// Resets execution state after streams from the previous execution have been dropped.
    ///
    /// Callers must not concurrently execute, reset, or install filters through scanner aliases.
    /// Implementations retaining dynamic predicates must discard them and derived pruning state,
    /// while preserving static predicates, the source snapshot, and prepared properties.
    /// The default is a no-op and does not make inherently one-shot sources replayable.
    fn reset_state(&mut self) {}

    /// Sets whether the scanner reads one logical metric region, including a
    /// physical metric region constrained by a table-ID filter.
    fn set_logical_region(&mut self, logical_region: bool);

    /// Sets the region id that should receive query-load metrics.
    fn set_query_load_region_id(&mut self, region_id: RegionId);

    fn snapshot_sequence(&self) -> Option<SequenceNumber> {
        None
    }
}

pub type RegionScannerRef = Box<dyn RegionScanner>;

pub type BatchResponses = Vec<(RegionId, Result<RegionResponse, BoxedError>)>;

/// A response of [`RegionEngine::handle_batch_put_requests`] and the region of each put it
/// answers for.
pub type BatchPutResponse = (
    Vec<RegionId>,
    BoxFuture<'static, Result<RegionResponse, BoxedError>>,
);

/// Represents the statistics of a region.
#[derive(Debug, Deserialize, Serialize, Default)]
pub struct RegionStatistic {
    /// The number of rows stored in SST files owned by this region plus rows in memtables.
    ///
    /// Rows from SST files referenced from other regions, for example after repartition,
    /// are not counted to avoid table-level double counting when summing region statistics.
    #[serde(default)]
    pub num_rows: u64,
    /// The size of memtable in bytes.
    pub memtable_size: u64,
    /// The size of WAL in bytes.
    pub wal_size: u64,
    /// Stored bytes of the latest observed manifest checkpoint and subsequent deltas,
    /// compressed when enabled. Excludes staging manifests, `_last_checkpoint`, and
    /// superseded files still present on disk. This is a logical recovery-size estimate,
    /// not the physical directory usage; observation failures can leave it incomplete.
    pub manifest_size: u64,
    /// The size of SST data files owned by this region in bytes.
    ///
    /// SST files referenced from other regions, for example after repartition, are not counted.
    pub sst_size: u64,
    /// The number of SST files owned by this region.
    ///
    /// SST files referenced from other regions, for example after repartition, are not counted.
    pub sst_num: u64,
    /// The size of SST index files owned by this region in bytes.
    ///
    /// SST index files referenced from other regions, for example after repartition, are not counted.
    #[serde(default)]
    pub index_size: u64,
    /// The details of the region.
    #[serde(default)]
    pub manifest: RegionManifestInfo,
    #[serde(default)]
    /// The total bytes written of the region since region opened.
    pub written_bytes: u64,
    /// Total ingested data-file bytes since the region opened.
    /// Counts committed flush output and newly ingested region-local Parquet and Narthex sample files.
    ///
    /// Excludes index files, compaction output, and generic file attachments such as repartition.
    /// Resets when the region instance is recreated; manifest replay does not increment it.
    /// Accepts the legacy `flushed_parquet_bytes` key; upgrade metasrv before datanodes.
    #[serde(default, alias = "flushed_parquet_bytes")]
    pub ingested_parquet_bytes: u64,
    /// The total query CPU time of the region since region opened.
    ///
    /// Unit: nanoseconds.
    #[serde(default)]
    pub query_cpu_time: u64,
    /// The total scanned bytes of the region since region opened.
    #[serde(default)]
    pub query_scanned_bytes: u64,
    /// The earliest timestamp of the region's current data, or `None` if it holds
    /// none. Unlike the size and row counters this covers files referenced from
    /// other regions too, since a time range cannot double count.
    #[serde(default)]
    pub min_timestamp: Option<Timestamp>,
    /// The latest timestamp of the region's current data. See [`Self::min_timestamp`].
    #[serde(default)]
    pub max_timestamp: Option<Timestamp>,
    /// The latest entry id of the region's remote WAL since last flush.
    /// For metric engine, there're two latest entry ids, one for data and one for metadata.
    /// TODO(weny): remove this two fields and use single instead.
    #[serde(default)]
    pub data_topic_latest_entry_id: u64,
    #[serde(default)]
    pub metadata_topic_latest_entry_id: u64,
    /// Whether the region still has WAL ranges to recover. Omitted from the serialized form
    /// when false.
    #[serde(default, skip_serializing_if = "crate::is_false")]
    pub has_pending_tails: bool,
    /// Share of the region's visible sample SST bytes that already sit in level 1,
    /// in `[0.0, 1.0]`. Absent for engines that do not report compaction progress.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_progress: Option<f64>,
}

/// The manifest info of a region.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RegionManifestInfo {
    Mito {
        manifest_version: u64,
        flushed_entry_id: u64,
        /// Number of files removed in the manifest's `removed_files` field.
        file_removed_cnt: u64,
    },
    Metric {
        data_manifest_version: u64,
        data_flushed_entry_id: u64,
        metadata_manifest_version: u64,
        metadata_flushed_entry_id: u64,
    },
}

impl RegionManifestInfo {
    /// Creates a new [RegionManifestInfo] for mito2 engine.
    pub fn mito(manifest_version: u64, flushed_entry_id: u64, file_removal_rate: u64) -> Self {
        Self::Mito {
            manifest_version,
            flushed_entry_id,
            file_removed_cnt: file_removal_rate,
        }
    }

    /// Creates a new [RegionManifestInfo] for metric engine.
    pub fn metric(
        data_manifest_version: u64,
        data_flushed_entry_id: u64,
        metadata_manifest_version: u64,
        metadata_flushed_entry_id: u64,
    ) -> Self {
        Self::Metric {
            data_manifest_version,
            data_flushed_entry_id,
            metadata_manifest_version,
            metadata_flushed_entry_id,
        }
    }

    /// Returns true if the region is a mito2 region.
    pub fn is_mito(&self) -> bool {
        matches!(self, RegionManifestInfo::Mito { .. })
    }

    /// Returns true if the region is a metric region.
    pub fn is_metric(&self) -> bool {
        matches!(self, RegionManifestInfo::Metric { .. })
    }

    /// Returns the flushed entry id of the data region.
    pub fn data_flushed_entry_id(&self) -> u64 {
        match self {
            RegionManifestInfo::Mito {
                flushed_entry_id, ..
            } => *flushed_entry_id,
            RegionManifestInfo::Metric {
                data_flushed_entry_id,
                ..
            } => *data_flushed_entry_id,
        }
    }

    /// Returns the manifest version of the data region.
    pub fn data_manifest_version(&self) -> u64 {
        match self {
            RegionManifestInfo::Mito {
                manifest_version, ..
            } => *manifest_version,
            RegionManifestInfo::Metric {
                data_manifest_version,
                ..
            } => *data_manifest_version,
        }
    }

    /// Returns the manifest version of the metadata region.
    pub fn metadata_manifest_version(&self) -> Option<u64> {
        match self {
            RegionManifestInfo::Mito { .. } => None,
            RegionManifestInfo::Metric {
                metadata_manifest_version,
                ..
            } => Some(*metadata_manifest_version),
        }
    }

    /// Returns the flushed entry id of the metadata region.
    pub fn metadata_flushed_entry_id(&self) -> Option<u64> {
        match self {
            RegionManifestInfo::Mito { .. } => None,
            RegionManifestInfo::Metric {
                metadata_flushed_entry_id,
                ..
            } => Some(*metadata_flushed_entry_id),
        }
    }

    /// Encodes a list of ([RegionId], [RegionManifestInfo]) to a byte array.
    pub fn encode_list(manifest_infos: &[(RegionId, Self)]) -> serde_json::Result<Vec<u8>> {
        serde_json::to_vec(manifest_infos)
    }

    /// Decodes a list of ([RegionId], [RegionManifestInfo]) from a byte array.
    pub fn decode_list(value: &[u8]) -> serde_json::Result<Vec<(RegionId, Self)>> {
        serde_json::from_slice(value)
    }
}

impl Default for RegionManifestInfo {
    fn default() -> Self {
        Self::Mito {
            manifest_version: 0,
            flushed_entry_id: 0,
            file_removed_cnt: 0,
        }
    }
}

impl RegionStatistic {
    /// Deserializes the region statistic to a byte array.
    ///
    /// Returns None if the deserialization fails.
    pub fn deserialize_from_slice(value: &[u8]) -> Option<RegionStatistic> {
        serde_json::from_slice(value).ok()
    }

    /// Serializes the region statistic to a byte array.
    ///
    /// Returns None if the serialization fails.
    pub fn serialize_to_vec(&self) -> Option<Vec<u8>> {
        serde_json::to_vec(self).ok()
    }
}

impl RegionStatistic {
    /// Returns the estimated disk size of the region.
    pub fn estimated_disk_size(&self) -> u64 {
        self.wal_size + self.sst_size + self.manifest_size + self.index_size
    }
}

#[cfg(test)]
#[path = "region_engine/prepared_series_tests.rs"]
mod prepared_series_tests;

#[cfg(test)]
mod tests {
    use common_recordbatch::{RecordBatch, RecordBatches};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::vectors::{Int32Vector, TimestampMillisecondVector, VectorRef};
    use futures::TryStreamExt;
    use serde_json::json;

    use super::*;

    #[test]
    fn test_table_scan_progress_is_a_lower_bound() {
        let progress = TableScanProgress::new(vec![1, 3, 7]);
        // A partition that has not returned anything may return any table.
        assert_eq!(progress.lower_bound(1), 0);
        for (table, next, bound) in [
            (1, Some(1), 1),
            // The next range starts over at a smaller table.
            (5, Some(1), 3),
            (3, Some(2), 3),
            (9, None, 9),
        ] {
            progress.advance(1, table, next);
            assert_eq!(progress.lower_bound(1), bound);
        }
        assert_eq!(progress.lower_bound(0), 0);
    }

    #[test]
    fn test_metadata_aggr_partition_range_assignment() {
        let range = PartitionRange {
            start: Timestamp::new_millisecond(0),
            end: Timestamp::new_millisecond(1),
            num_rows: 5,
            identifier: 0,
            num_rows_unknown: false,
        };
        let later = PartitionRange {
            start: range.end,
            end: Timestamp::new_millisecond(2),
            identifier: 1,
            ..range
        };
        let original = vec![vec![range, later]];
        for (replacement, exact) in [
            (vec![vec![later], vec![range]], true),
            (vec![vec![later]], false),
            (vec![vec![range, range]], false),
            (
                vec![vec![
                    PartitionRange {
                        num_rows: 4,
                        ..range
                    },
                    later,
                ]],
                false,
            ),
        ] {
            let mut properties = ScannerProperties::new(original.clone(), true, 10)
                .with_exact_num_rows(Some(10))
                .with_total_rows_is_exact(true);
            properties.prepare(PrepareRequest::default().with_ranges(replacement));
            assert_eq!(properties.exact_num_rows(), exact.then_some(10));
            assert_eq!(properties.total_rows_is_exact(), exact);
        }
    }

    #[test]
    fn test_first_key_range_contract() {
        let utf8 = |value: &str| ScalarValue::Utf8(Some(value.to_string()));
        for (min, max) in [
            (ScalarValue::Int8(Some(-1)), ScalarValue::Int8(Some(1))),
            (ScalarValue::Int64(Some(-1)), ScalarValue::Int64(Some(1))),
            (ScalarValue::UInt32(Some(1)), ScalarValue::UInt32(Some(1))),
            (utf8("a"), utf8("a")),
            (utf8("a"), utf8("m")),
            (utf8(&"a".repeat(256)), utf8(&"a".repeat(256))),
        ] {
            assert!(
                FirstKeyRange::new(min.clone(), max.clone()).is_some(),
                "{min:?}..{max:?}"
            );
        }

        for (case, min, max) in [
            (
                "mixed integer widths",
                ScalarValue::Int64(Some(-1)),
                ScalarValue::UInt64(Some(1)),
            ),
            ("mixed types", ScalarValue::Int64(Some(1)), utf8("m")),
            (
                "inverted",
                ScalarValue::Int64(Some(2)),
                ScalarValue::Int64(Some(1)),
            ),
            (
                "null end",
                ScalarValue::Int64(None),
                ScalarValue::Int64(Some(1)),
            ),
            (
                "float",
                ScalarValue::Float64(Some(1.0)),
                ScalarValue::Float64(Some(2.0)),
            ),
            (
                "timestamp",
                ScalarValue::TimestampMillisecond(Some(1), None),
                ScalarValue::TimestampMillisecond(Some(2), None),
            ),
            (
                "dictionary keys",
                ScalarValue::Dictionary(
                    Box::new(datatypes::arrow::datatypes::DataType::UInt32),
                    Box::new(ScalarValue::UInt32(Some(1))),
                ),
                ScalarValue::Dictionary(
                    Box::new(datatypes::arrow::datatypes::DataType::UInt32),
                    Box::new(ScalarValue::UInt32(Some(2))),
                ),
            ),
            (
                "oversize string",
                utf8(&"a".repeat(257)),
                utf8(&"a".repeat(257)),
            ),
        ] {
            assert!(
                FirstKeyRange::new(min.clone(), max.clone()).is_none(),
                "{case}: {min:?}..{max:?}"
            );
        }
    }

    #[test]
    fn test_scanner_properties_dyn_filter_mask_and_range_subset() {
        let range = PartitionRange {
            start: Timestamp::new_millisecond(0),
            end: Timestamp::new_millisecond(1),
            num_rows: 5,
            identifier: 0,
            num_rows_unknown: false,
        };
        let later = PartitionRange {
            start: range.end,
            end: Timestamp::new_millisecond(2),
            identifier: 1,
            ..range
        };

        let mut properties = ScannerProperties::new(vec![vec![range, later]], true, 10)
            .with_exact_num_rows(Some(10))
            .with_total_rows_is_exact(true);
        assert_eq!(properties.exact_num_rows(), Some(10));
        assert!(properties.total_rows_is_exact());

        // Dynamic-filter masking hides both exact row paths without erasing base state.
        properties.mask_for_dyn_filters();
        assert_eq!(properties.exact_num_rows(), None);
        assert!(properties.metadata_aggr_stats().is_none());
        assert!(!properties.total_rows_is_exact());

        // Reordering whole-scan ranges while masked keeps base counts restorable.
        properties.prepare(PrepareRequest::default().with_ranges(vec![vec![later], vec![range]]));
        assert_eq!(properties.exact_num_rows(), None);
        properties.clear_dyn_filters_mask();
        assert_eq!(properties.exact_num_rows(), Some(10));
        assert!(properties.metadata_aggr_stats().is_some());
        assert!(properties.total_rows_is_exact());

        // Subsetting ranges while masked permanently invalidates base exactness across reset.
        properties.mask_for_dyn_filters();
        properties.prepare(PrepareRequest::default().with_ranges(vec![vec![later]]));
        properties.clear_dyn_filters_mask();
        assert_eq!(properties.exact_num_rows(), None);
        assert!(!properties.total_rows_is_exact());
    }

    #[tokio::test]
    async fn single_partition_scanner_raw_scan_panics_and_preserves_legacy_read() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        use api::v1::SemanticType;
        use datatypes::arrow::array::Int32Array;
        use datatypes::schema::Schema as ArrowSchema;

        use crate::metadata::{ColumnMetadata, RegionMetadataBuilder};

        let schema = Arc::new(ArrowSchema::new(vec![
            ColumnSchema::new("value", ConcreteDataType::int32_datatype(), false),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
        ]));
        let columns: Vec<VectorRef> = vec![
            Arc::new(Int32Vector::from_slice([42])),
            Arc::new(TimestampMillisecondVector::from_slice([7])),
        ];
        let batch = RecordBatch::new(schema.clone(), columns).unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();
        let mut metadata_builder = RegionMetadataBuilder::new(RegionId::new(1234, 1));
        metadata_builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("value", ConcreteDataType::int32_datatype(), false),
            semantic_type: SemanticType::Field,
            column_id: 1,
        });
        metadata_builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 2,
        });
        let metadata = Arc::new(metadata_builder.build().unwrap());
        let scanner = SinglePartitionScanner::new(batches.as_stream(), false, metadata, None);
        let ctx = QueryScanContext::default();
        let metrics = ExecutionPlanMetricsSet::new();

        // The default raw-scan preflight declines without consuming the legacy scan, and the
        // prepared-series entrypoint reports unsupported before consumption as well.
        assert!(
            scanner
                .raw_series_schema(&RawLabelSource::Explicit)
                .unwrap()
                .is_none()
        );
        assert!(
            scanner
                .prepare_series(&ctx, &metrics, &RawLabelSource::Explicit)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            scanner.raw_series_ordering().unwrap(),
            SeriesOrdering::Contiguous
        );

        // SinglePartitionScanner uses the default raw-scan implementation, which panics.
        let raw_scan = catch_unwind(AssertUnwindSafe(|| {
            scanner.scan_series_partition(&ctx, &metrics, 0, &RawLabelSource::Explicit)
        }));
        assert!(raw_scan.is_err());
        let legacy = scanner.scan_partition(&ctx, &metrics, 0).unwrap();
        let legacy_batches = legacy.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(legacy_batches.len(), 1);
        assert_eq!(legacy_batches[0].num_rows(), 1);
        assert_eq!(
            legacy_batches[0]
                .column(0)
                .as_ref()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            42
        );
    }

    #[test]
    fn test_legacy_granted_region_wire() {
        use prost::Message;

        let legacy_bytes: &[u8] = include_bytes!(
            "../../../tests/compatibility/wire/candidate_lease_id/legacy_granted_region.pb"
        );
        let granted = GrantedRegion::from(PbGrantedRegion::decode(legacy_bytes).unwrap());
        assert_eq!(
            granted,
            GrantedRegion {
                candidate_lease_id: None,
                extensions: HashMap::from([("plugin".to_string(), b"payload".to_vec())]),
                ..GrantedRegion::new(RegionId::new(1024, 1), RegionRole::Follower)
            }
        );

        assert_eq!(PbGrantedRegion::from(granted).encode_to_vec(), legacy_bytes);
    }

    #[test]
    fn test_granted_region_candidate_lease_id_wire() {
        use prost::Message;

        let granted = GrantedRegion {
            candidate_lease_id: Some(7),
            ..GrantedRegion::new(RegionId::new(1024, 1), RegionRole::Follower)
        };
        // Region id (field 1), role Follower (field 2), then candidate_lease_id as a uint64
        // varint in field 3.
        let bytes: &[u8] = &[
            0x08, 0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01, 0x10, 0x01, 0x18, 0x07,
        ];
        assert_eq!(
            PbGrantedRegion::from(granted.clone()).encode_to_vec(),
            bytes
        );
        assert_eq!(
            GrantedRegion::from(PbGrantedRegion::decode(bytes).unwrap()),
            granted
        );
    }

    #[test]
    fn region_statistic_flush_bytes_compatibility() {
        let legacy_bytes = br#"{
            "num_rows": 1,
            "memtable_size": 2,
            "wal_size": 3,
            "manifest_size": 4,
            "sst_size": 5,
            "sst_num": 6,
            "index_size": 7,
            "manifest": {
                "Mito": {
                    "manifest_version": 8,
                    "flushed_entry_id": 9,
                    "file_removed_cnt": 10
                }
            },
            "written_bytes": 11
        }"#;
        let mut statistic = RegionStatistic::deserialize_from_slice(legacy_bytes).unwrap();
        assert_eq!(statistic.ingested_parquet_bytes, 0);
        statistic.ingested_parquet_bytes = 1234;
        let encoded = statistic.serialize_to_vec().unwrap();
        let decoded = RegionStatistic::deserialize_from_slice(&encoded).unwrap();
        assert_eq!(decoded.ingested_parquet_bytes, 1234);
        let legacy: serde_json::Value = serde_json::from_slice(legacy_bytes).unwrap();
        let mut current: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(current["ingested_parquet_bytes"], 1234);
        assert!(current.get("flushed_parquet_bytes").is_none());
        let mut old_wire = current.clone();
        let bytes = old_wire
            .as_object_mut()
            .unwrap()
            .remove("ingested_parquet_bytes")
            .unwrap();
        old_wire["flushed_parquet_bytes"] = bytes;
        assert_eq!(
            serde_json::from_value::<RegionStatistic>(old_wire)
                .unwrap()
                .ingested_parquet_bytes,
            1234
        );
        for (key, value) in legacy.as_object().unwrap() {
            assert_eq!(&current[key], value);
        }
        current
            .as_object_mut()
            .unwrap()
            .remove("ingested_parquet_bytes");
        assert_eq!(
            serde_json::from_value::<RegionStatistic>(current)
                .unwrap()
                .ingested_parquet_bytes,
            0
        );
    }

    #[test]
    fn region_statistic_deserializes_without_query_stats() {
        let statistic: RegionStatistic = serde_json::from_value(json!({
            "num_rows": 1,
            "memtable_size": 2,
            "wal_size": 3,
            "manifest_size": 4,
            "sst_size": 5,
            "sst_num": 6,
            "index_size": 7,
            "manifest": {
                "Mito": {
                    "manifest_version": 8,
                    "flushed_entry_id": 9,
                    "file_removed_cnt": 10
                }
            },
            "written_bytes": 11
        }))
        .unwrap();

        assert_eq!(statistic.query_cpu_time, 0);
        assert_eq!(statistic.query_scanned_bytes, 0);
    }
}

/// Request to sync the region from a manifest or a region.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum SyncRegionFromRequest {
    /// Syncs the region using manifest information.
    /// Used in leader-follower manifest sync scenarios.
    FromManifest(RegionManifestInfo),
    /// Syncs the region from another region.
    ///
    /// Used by the metric engine to sync logical regions from a source physical region
    /// to a target physical region. This copies metadata region SST files and transforms
    /// logical region entries to use the target's region number.
    FromRegion {
        /// The [`RegionId`] of the source region.
        source_region_id: RegionId,
        /// The parallelism of the sync operation.
        parallelism: usize,
    },
}

impl From<RegionManifestInfo> for SyncRegionFromRequest {
    fn from(manifest_info: RegionManifestInfo) -> Self {
        SyncRegionFromRequest::FromManifest(manifest_info)
    }
}

impl SyncRegionFromRequest {
    /// Creates a new request from a manifest info.
    pub fn from_manifest(manifest_info: RegionManifestInfo) -> Self {
        SyncRegionFromRequest::FromManifest(manifest_info)
    }

    /// Creates a new request from a region.
    pub fn from_region(source_region_id: RegionId, parallelism: usize) -> Self {
        SyncRegionFromRequest::FromRegion {
            source_region_id,
            parallelism,
        }
    }

    /// Returns true if the request is from a manifest.
    pub fn is_from_manifest(&self) -> bool {
        matches!(self, SyncRegionFromRequest::FromManifest { .. })
    }

    /// Converts the request to a region manifest info.
    ///
    /// Returns None if the request is not from a manifest.
    pub fn into_region_manifest_info(self) -> Option<RegionManifestInfo> {
        match self {
            SyncRegionFromRequest::FromManifest(manifest_info) => Some(manifest_info),
            SyncRegionFromRequest::FromRegion { .. } => None,
        }
    }
}

/// The response of syncing the region.
#[derive(Debug)]
pub enum SyncRegionFromResponse {
    NotSupported,
    Mito {
        /// Indicates if the data region was synced.
        synced: bool,
    },
    Metric {
        /// Indicates if the metadata region was synced.
        metadata_synced: bool,
        /// Indicates if the data region was synced.
        data_synced: bool,
        /// The logical regions that were newly opened during the sync operation.
        /// This only occurs after the metadata region has been successfully synced.
        new_opened_logical_region_ids: Vec<RegionId>,
    },
}

impl SyncRegionFromResponse {
    /// Returns true if data region is synced.
    pub fn is_data_synced(&self) -> bool {
        match self {
            SyncRegionFromResponse::NotSupported => false,
            SyncRegionFromResponse::Mito { synced } => *synced,
            SyncRegionFromResponse::Metric { data_synced, .. } => *data_synced,
        }
    }

    /// Returns true if the engine is a mito2 engine.
    pub fn is_mito(&self) -> bool {
        matches!(self, SyncRegionFromResponse::Mito { .. })
    }

    /// Returns true if the engine is a metric engine.
    pub fn is_metric(&self) -> bool {
        matches!(self, SyncRegionFromResponse::Metric { .. })
    }

    /// Returns the new opened logical region ids.
    pub fn new_opened_logical_region_ids(self) -> Option<Vec<RegionId>> {
        match self {
            SyncRegionFromResponse::Metric {
                new_opened_logical_region_ids,
                ..
            } => Some(new_opened_logical_region_ids),
            _ => None,
        }
    }
}

/// The source regions that publish their files into a target region another source publishes
/// into too.
///
/// This is the shape in which a repartition can publish one object twice: two distinct sources
/// hand their file sets to the same target, so a shared object and a materialized copy of it can
/// both become visible there. It is also the exact shape that the two ownership checks guard - the
/// pre-publication check of the repartition procedure, which asks [`Self`] which sources to
/// validate, and the remap-time guard
/// (`mito2::remap_manifest::RemapManifest::is_split`), which exempts the other shapes.
///
/// The predicate is deliberately stated per *target*, not per source count: whether one source
/// feeds one target or several says nothing about combining file sets. A one-to-many mapping
/// hands each child its own part of every object, and a one-to-one mapping hands the object to
/// the only target, so neither combines two sources' copies. Only a target fed by two or more
/// distinct sources does.
///
/// Returned in ascending region id order, so a message that names them is stable.
pub fn sources_sharing_a_target(mapping: &HashMap<RegionId, Vec<RegionId>>) -> Vec<RegionId> {
    let mut sources_per_target: HashMap<RegionId, BTreeSet<RegionId>> = HashMap::new();
    for (source, targets) in mapping {
        for target in targets {
            sources_per_target
                .entry(*target)
                .or_default()
                .insert(*source);
        }
    }
    let mut shared: BTreeSet<RegionId> = BTreeSet::new();
    for sources in sources_per_target
        .values()
        .filter(|sources| sources.len() > 1)
    {
        shared.extend(sources.iter().copied());
    }
    shared.into_iter().collect()
}

/// Whether every target region receives files from at most one source region, i.e. whether
/// no repartition in this mapping can publish an object twice.
///
/// The negation of [`sources_sharing_a_target`] being empty.
pub fn every_target_has_a_single_source(mapping: &HashMap<RegionId, Vec<RegionId>>) -> bool {
    sources_sharing_a_target(mapping).is_empty()
}

/// The part of a split source to export to new regions that are not in the route yet.
///
/// The caller sends `Base`, makes the source enter staging once with
/// [`StagingPartitionDirective::RejectAllWrites`](crate::region_request::StagingPartitionDirective::RejectAllWrites),
/// then sends `Delta`. Entering staging again invalidates the base.
///
/// Repeating a completed phase returns the same paths while the export lasts and the source has a
/// valid lease: a `Base` until the source enters staging, a `Delta` in the staging session in which
/// it ran. Repeating a phase that still runs fails as busy. A `Base` for other new regions replaces
/// the current export, even while its base runs. The `Delta` of the replaced one then fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SplitPhase {
    /// Exports every file while the source keeps serving writes and flushes.
    ///
    /// Once admitted, the source starts no compaction and publishes no new checkpoint; the export
    /// waits for one that is past cancellation. Both pauses and the export end when the request
    /// fails, when the region instance goes away, or with a Leader lease from a heartbeat sent at or
    /// after the admission. The route must therefore already grant only StagingLeader.
    Base,
    /// Exports the files that the source added after the base, and the base files whose index was
    /// rebuilt since.
    Delta,
}

/// Request to remap manifests from old regions to new regions.
#[derive(Debug, Clone, Default)]
pub struct RemapManifestsRequest {
    /// The [`RegionId`] of a staging region used to obtain table directory and storage configuration for the remap operation.
    ///
    /// For a [`Self::validate_only`] request this is the region the check reads, which is an
    /// ordinary (not staging) region. For [`SplitPhase::Base`] it is the source of the split, a
    /// writable region.
    pub region_id: RegionId,
    /// Regions to remap manifests from.
    pub input_regions: Vec<RegionId>,
    /// For each old region, which new regions should receive its files
    pub region_mapping: HashMap<RegionId, Vec<RegionId>>,
    /// New partition expressions for the new regions.
    pub new_partition_exprs: HashMap<RegionId, String>,
    /// Only verify that the request would be accepted, without remapping anything.
    ///
    /// A validate-only request reads the persisted manifest of [`Self::region_id`] and reports
    /// whether the region holds a file it did not create itself; it does not require staging, does
    /// not write and returns no manifest paths. `false` (the [`Default`]) keeps the ordinary
    /// remapping behaviour, so an older caller is unaffected.
    pub validate_only: bool,
    /// All staging peers can apply `RemapStagingBlob` instead of a full region manifest.
    pub use_remap_staging_blob: bool,
    /// Exports [`Self::region_id`] to new regions only, as full manifests. `None` for other remaps,
    /// including a [`Self::validate_only`] request.
    pub split_phase: Option<SplitPhase>,
}

/// Response to remap manifests from old regions to new regions.
#[derive(Debug, Clone)]
pub struct RemapManifestsResponse {
    /// Maps region id to its staging manifest path.
    ///
    /// Without [`RemapManifestsRequest::split_phase`], these paths are relative paths within the
    /// central region's staging blob storage, and should be passed to
    /// [`ApplyStagingManifestRequest`](RegionRequest::ApplyStagingManifest) to finalize the repartition.
    ///
    /// With a split phase, each path is relative to the staging blob storage of its new region. Do
    /// not import these manifests with `ApplyStagingManifestRequest`: it would end the staging of
    /// the new region and drop the committed sequence.
    pub manifest_paths: HashMap<RegionId, String>,
}

/// Request to copy files from a source region to a target region.
#[derive(Debug, Clone)]
pub struct MitoCopyRegionFromRequest {
    /// The [`RegionId`] of the source region.
    pub source_region_id: RegionId,
    /// The parallelism of the copy operation.
    pub parallelism: usize,
}

#[derive(Debug, Clone)]
pub struct MitoCopyRegionFromResponse {
    /// Source SST IDs installed in the target by this copy.
    pub copied_file_ids: Vec<FileId>,
}

/// Identity and semantic role of a column bound by the Frontend planner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanColumnBinding {
    /// Physical column identifier expected in the region metadata.
    pub column_id: ColumnId,
    /// Expected semantic role (tag, field, or timestamp) of the column.
    pub semantic_type: SemanticType,
}

/// Expected schema binding for one column referenced by a scan or filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedScanColumn {
    /// Column name referenced by the scan plan.
    pub name: String,
    /// Physical column identifier and semantic role expected by the caller.
    pub binding: ScanColumnBinding,
    /// Expected Arrow data type observed by the caller.
    pub data_type: datatypes::arrow::datatypes::DataType,
    /// Expected nullability of the column.
    pub is_nullable: bool,
}

/// Row bound and scan cost for the sources inspected at planning time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegionScanBounds {
    /// Upper bound on physical rows across non-disjoint SSTs and time-intersecting memtables.
    pub max_rows: u64,
    /// Compressed SST bytes plus estimated memtable allocation, used only for costing.
    pub scan_cost_bytes: u64,
}

/// Longest accepted string end of a [`FirstKeyRange`].
const MAX_FIRST_KEY_STRING_BYTES: usize = 256;

/// Optional hint on the first-key values covered by one region's sources.
///
/// The hint only steers bucket selection on the Frontend: it does not promise to be
/// exhaustive and is never used as a filter bound. Both ends are logical scalars, so a
/// physically dictionary-encoded column reports its decoded `Utf8` values and never the
/// dictionary keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FirstKeyRange {
    /// Inclusive lower end of the hinted range.
    pub min: ScalarValue,
    /// Inclusive upper end of the hinted range.
    pub max: ScalarValue,
}

impl FirstKeyRange {
    /// Builds a hint, or `None` when [`FirstKeyRange::is_valid`] rejects the pair.
    pub fn new(min: ScalarValue, max: ScalarValue) -> Option<Self> {
        let range = Self { min, max };
        range.is_valid().then_some(range)
    }

    /// Returns whether both ends are non-null values of one supported type and ordered.
    ///
    /// Supported values are `Int8`/`Int16`/`Int32`/`Int64`, `UInt8`/`UInt16`/`UInt32`/
    /// `UInt64` and `Utf8` of at most 256 bytes per end.
    pub fn is_valid(&self) -> bool {
        fn is_supported(value: &ScalarValue) -> bool {
            match value {
                ScalarValue::Int8(Some(_))
                | ScalarValue::Int16(Some(_))
                | ScalarValue::Int32(Some(_))
                | ScalarValue::Int64(Some(_))
                | ScalarValue::UInt8(Some(_))
                | ScalarValue::UInt16(Some(_))
                | ScalarValue::UInt32(Some(_))
                | ScalarValue::UInt64(Some(_)) => true,
                ScalarValue::Utf8(Some(value)) => value.len() <= MAX_FIRST_KEY_STRING_BYTES,
                _ => false,
            }
        }

        is_supported(&self.min)
            && is_supported(&self.max)
            && self.min.data_type() == self.max.data_type()
            && matches!(
                self.min.partial_cmp(&self.max),
                Some(Ordering::Less | Ordering::Equal)
            )
    }
}

/// Outcome of a memory-only metadata inspection on one region.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegionScanBoundsOutcome {
    /// An estimate is available only when every selected source was accounted for.
    pub bounds: Option<RegionScanBounds>,
    /// Accounted work, including any memtable inspection that exceeded its allowance.
    pub consumed_work_units: usize,
    /// Optional first-key hint folded from the sources one bounds pass retains.
    ///
    /// A partially retained SST still contributes its manifest key range, and the
    /// hint covers neither memtables nor sources without usable bounds, so it is
    /// non-exhaustive. It only selects candidate points and never prunes results.
    pub first_key_range: Option<FirstKeyRange>,
}

/// Memory-only request for a row bound and a scan cost on one region.
#[derive(Debug, Clone, Default)]
pub struct RegionScanBoundsRequest {
    /// Referenced columns validated against the region's current metadata.
    pub expected_columns: Vec<ExpectedScanColumn>,
    /// Static top-level conjunction of scan predicates ([`ScanRequest::filters`] convention).
    pub filters: Vec<datafusion_expr::Expr>,
    /// Optional monotonic planning deadline; returns `bounds = None` if exceeded.
    pub deadline: Option<Instant>,
    /// Soft allowance for metadata visits, including memtable ranges and cached row groups.
    pub max_work_units: Option<usize>,
    /// Optional [`ColumnId`] whose [`FirstKeyRange`] the caller wants, if the column exists.
    pub first_key_column_id: Option<ColumnId>,
}

#[async_trait]
pub trait RegionEngine: Send + Sync {
    /// Returns the optional sketch reader without taking a snapshot or performing I/O.
    fn sketch_reader(&self) -> Option<&dyn SketchReader> {
        None
    }

    /// Name of this engine
    fn name(&self) -> &str;

    /// Handles batch open region requests.
    async fn handle_batch_open_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionOpenRequest)>,
    ) -> Result<BatchResponses, BoxedError> {
        let semaphore = Arc::new(Semaphore::new(parallelism));
        let mut tasks = Vec::with_capacity(requests.len());

        for (region_id, request) in requests {
            let semaphore_moved = semaphore.clone();

            tasks.push(async move {
                // Safety: semaphore must exist
                let _permit = semaphore_moved.acquire().await.unwrap();
                let result = self
                    .handle_request(region_id, RegionRequest::Open(request))
                    .await;
                (region_id, result)
            });
        }

        Ok(join_all(tasks).await)
    }

    async fn handle_batch_catchup_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionCatchupRequest)>,
    ) -> Result<BatchResponses, BoxedError> {
        let semaphore = Arc::new(Semaphore::new(parallelism));
        let mut tasks = Vec::with_capacity(requests.len());

        for (region_id, request) in requests {
            let semaphore_moved = semaphore.clone();

            tasks.push(async move {
                // Safety: semaphore must exist
                let _permit = semaphore_moved.acquire().await.unwrap();
                let result = self
                    .handle_request(region_id, RegionRequest::Catchup(request))
                    .await;
                (region_id, result)
            });
        }

        Ok(join_all(tasks).await)
    }

    /// Handles the puts of one request into regions of this engine and returns the responses
    /// to await on their own, each with the region of every put it answers for: two puts to one
    /// region are two entries.
    ///
    /// The default handles each put with [`handle_request`](Self::handle_request) and answers
    /// each put on its own. An engine that writes several puts together may answer them with
    /// one response whose affected rows count all of them.
    fn handle_batch_put_requests(
        self: Arc<Self>,
        requests: Vec<(RegionId, RegionPutRequest)>,
    ) -> Vec<BatchPutResponse>
    where
        Self: 'static,
    {
        requests
            .into_iter()
            .map(|(region_id, request)| {
                let engine = self.clone();
                let response = async move {
                    engine
                        .handle_request(region_id, RegionRequest::Put(request))
                        .await
                }
                .boxed();
                (vec![region_id], response)
            })
            .collect()
    }

    async fn handle_batch_ddl_requests(
        &self,
        request: BatchRegionDdlRequest,
    ) -> Result<RegionResponse, BoxedError> {
        let requests = request.into_region_requests();

        let mut affected_rows = 0;
        let mut extensions = HashMap::new();

        for (region_id, request) in requests {
            let result = self.handle_request(region_id, request).await?;
            affected_rows += result.affected_rows;
            extensions.extend(result.extensions);
        }

        Ok(RegionResponse {
            affected_rows,
            extensions,
            metadata: Vec::new(),
            sketch: None,
        })
    }

    /// Handles non-query request to the region. Returns the count of affected rows.
    async fn handle_request(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> Result<RegionResponse, BoxedError>;

    /// Returns the committed sequence (sequence of latest written data).
    async fn get_committed_sequence(
        &self,
        region_id: RegionId,
    ) -> Result<SequenceNumber, BoxedError>;

    /// Handles query and return a scanner that can be used to scan the region concurrently.
    async fn handle_query(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<RegionScannerRef, BoxedError>;

    /// Estimates the physical row bound and scan cost from resident metadata without
    /// performing compact-footer decodes, disk reads, or object-store I/O.
    ///
    /// Returns `bounds = None` in [`RegionScanBoundsOutcome`] when the engine does
    /// not support memory-only scan bounds or when the region's current read view,
    /// schema bindings, or metadata budget cannot bound all sources safely.
    ///
    /// `first_key_range` stays `None` unless the request names
    /// [`RegionScanBoundsRequest::first_key_column_id`] and the pass can fold the
    /// retained sources into one [`FirstKeyRange`]. The hint may be folded from
    /// partially retained SSTs and is non-exhaustive: it only selects candidate
    /// points and must never prune results. A hint that cannot be established is
    /// simply omitted.
    async fn scan_bounds(
        &self,
        _region_id: RegionId,
        _request: &RegionScanBoundsRequest,
    ) -> Result<RegionScanBoundsOutcome, BoxedError> {
        Ok(RegionScanBoundsOutcome::default())
    }

    /// Returns the query memory tracker for scan execution.
    fn query_memory_tracker(&self) -> Option<QueryMemoryTracker> {
        None
    }

    /// Retrieves region's metadata.
    async fn get_metadata(&self, region_id: RegionId) -> Result<RegionMetadataRef, BoxedError>;

    /// Retrieves region's statistic.
    fn region_statistic(&self, region_id: RegionId) -> Option<RegionStatistic>;

    /// Returns statistics for a heartbeat. Engines may use sampled storage usage while
    /// reporting current control fields. By default this collects regular region statistics.
    fn heartbeat_statistic(&self, region_id: RegionId) -> Option<RegionStatistic> {
        self.region_statistic(region_id)
    }

    /// Stops the engine
    async fn stop(&self) -> Result<(), BoxedError>;

    /// Sets [RegionRole] for a region.
    ///
    /// The engine checks whether the region is writable before writing to the region. Setting
    /// the region as readonly doesn't guarantee that write operations in progress will not
    /// take effect.
    fn set_region_role(&self, region_id: RegionId, role: RegionRole) -> Result<(), BoxedError>;

    /// Sets [RegionRole] for a region from a lease the metasrv grants until `deadline`, in reply
    /// to a heartbeat sent at `sent_at`. Returns false if the engine ignores a Leader lease because
    /// the region was downgraded, (re)opened or began entering staging after `sent_at`, a catchup
    /// runs on it, or it waits for a reload.
    ///
    /// The region must not acknowledge a write whose WAL append completes at or after the
    /// deadline of its latest Leader or StagingLeader lease. Leases of other roles do not extend
    /// that deadline.
    ///
    /// `candidate_lease_id` is the lease's [GrantedRegion::candidate_lease_id]. A Follower lease
    /// that carries one may leave a region that a catchup made writable alone until its Leader or
    /// StagingLeader lease, see [`is_confirmed_leader`](Self::is_confirmed_leader).
    fn set_region_role_with_lease(
        &self,
        region_id: RegionId,
        role: RegionRole,
        sent_at: Instant,
        deadline: Instant,
        candidate_lease_id: Option<u64>,
    ) -> Result<bool, BoxedError>;

    /// Syncs the region manifest to the given manifest version.
    async fn sync_region(
        &self,
        region_id: RegionId,
        request: SyncRegionFromRequest,
    ) -> Result<SyncRegionFromResponse, BoxedError>;

    /// Remaps manifests from old regions to new regions.
    async fn remap_manifests(
        &self,
        request: RemapManifestsRequest,
    ) -> Result<RemapManifestsResponse, BoxedError>;

    /// Returns the entry id through which this node may release the WAL of `region_id`:
    /// `entry_id`, or less: the bound is below every entry of this node's WAL that the latest
    /// persisted state of the region records as still needed. Returns `None` if no persisted
    /// state exists where `request` locates it. `request` is the request that would open, on
    /// this engine, the region whose WAL entries carry `region_id`; `region_id` need not be the
    /// id `request` is opened under.
    ///
    /// The bound does not keep the entries this node would replay if it opened the region again.
    /// The caller uses it only after this node has stopped writing the region and the caller knows
    /// the new writer has recorded every entry still needed from this node in persisted state,
    /// for example because its takeover completed. The caller bounds concurrency since each
    /// call reads the persisted state.
    ///
    /// The implementor reads the latest persisted state rather than any opened or cached copy,
    /// and changes no region state. The default reports that the engine has no such bound.
    async fn wal_release_bound(
        &self,
        region_id: RegionId,
        _request: RegionOpenRequest,
        _entry_id: entry::Id,
    ) -> Result<Option<entry::Id>, BoxedError> {
        Err(BoxedError::new(PlainError::new(
            format!(
                "engine {} has no WAL release bound for region {region_id}",
                self.name()
            ),
            StatusCode::Unsupported,
        )))
    }

    /// Sets region role state gracefully.
    ///
    /// After the call returns, the engine ensures no more write operations will succeed in the region.
    async fn set_region_role_state_gracefully(
        &self,
        region_id: RegionId,
        region_role_state: SettableRegionRoleState,
    ) -> Result<SetRegionRoleStateResponse, BoxedError>;

    /// Saves the metadata the engine backfilled when it opened the region, once a Leader lease
    /// made the region a writable leader. Unlike [Self::set_region_role_state_gracefully], it
    /// never changes the role: it skips a region that is no longer a writable leader.
    async fn persist_backfilled_metadata(&self, _region_id: RegionId) -> Result<(), BoxedError> {
        Ok(())
    }

    /// Indicates region role.
    ///
    /// Returns the `None` if the region is not found.
    fn role(&self, region_id: RegionId) -> Option<RegionRole>;

    /// Returns whether the region is a leader that needs no catchup: `None` if the region is not
    /// found, `Some(false)` if it is a follower or, on a node that requires leases to confirm its
    /// leaders, a catchup made it a leader and no Leader or StagingLeader lease sent after that
    /// catchup, nor a direct promotion to Leader, has applied since, and `Some(true)` otherwise.
    /// The default answers from [`role`](Self::role) alone, which suits an engine that does not tie
    /// its commits to leases.
    ///
    /// An upgrade reports a region that answers `Some(true)` ready without a catchup, sends one
    /// that answers `Some(false)` a catchup with `set_writable`, and reports one that answers
    /// `None` missing.
    fn is_confirmed_leader(&self, region_id: RegionId) -> Option<bool> {
        self.role(region_id)
            .map(|role| role != RegionRole::Follower)
    }

    /// Returns whether the region may hold rows that only a flush persists: rows written with
    /// `skip_wal`, or any row of a region without a WAL. True may be conservative; false means
    /// exactly that the region holds no such unflushed rows. Whether another node can recover the
    /// region's logged rows from its WAL, and up to which entry, is a separate condition. The
    /// default returns false, which suits an engine that keeps no such rows.
    fn has_skip_wal_writes(&self, _region_id: RegionId) -> bool {
        false
    }

    fn as_any(&self) -> &dyn Any;
}

pub type RegionEngineRef = Arc<dyn RegionEngine>;

/// A [RegionScanner] that only scans a single partition.
pub struct SinglePartitionScanner {
    stream: Mutex<Option<SendableRecordBatchStream>>,
    schema: SchemaRef,
    properties: ScannerProperties,
    metadata: RegionMetadataRef,
    snapshot_sequence: Option<SequenceNumber>,
}

impl SinglePartitionScanner {
    /// Creates a new [SinglePartitionScanner] with the given stream and metadata.
    pub fn new(
        stream: SendableRecordBatchStream,
        append_mode: bool,
        metadata: RegionMetadataRef,
        snapshot_sequence: Option<SequenceNumber>,
    ) -> Self {
        let schema = stream.schema();
        Self {
            stream: Mutex::new(Some(stream)),
            schema,
            properties: ScannerProperties::default().with_append_mode(append_mode),
            metadata,
            snapshot_sequence,
        }
    }
}

impl Debug for SinglePartitionScanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SinglePartitionScanner: <SendableRecordBatchStream>")
    }
}

impl RegionScanner for SinglePartitionScanner {
    fn name(&self) -> &str {
        "SinglePartition"
    }

    fn properties(&self) -> &ScannerProperties {
        &self.properties
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
        self.properties.prepare(request);
        Ok(())
    }

    fn scan_partition(
        &self,
        _ctx: &QueryScanContext,
        _metrics_set: &ExecutionPlanMetricsSet,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, BoxedError> {
        let mut stream = self.stream.lock().unwrap();
        let result = stream
            .take()
            .or_else(|| Some(Box::pin(EmptyRecordBatchStream::new(self.schema.clone()))));
        Ok(result.unwrap())
    }

    fn has_predicate_without_region(&self) -> bool {
        false
    }

    fn add_dyn_filter_to_predicate(
        &mut self,
        filter_exprs: Vec<Arc<dyn datafusion_physical_plan::PhysicalExpr>>,
    ) -> Vec<bool> {
        vec![false; filter_exprs.len()]
    }

    fn metadata(&self) -> RegionMetadataRef {
        self.metadata.clone()
    }

    fn set_logical_region(&mut self, logical_region: bool) {
        self.properties.set_logical_region(logical_region);
    }

    fn set_query_load_region_id(&mut self, region_id: RegionId) {
        self.properties.set_query_load_region_id(region_id);
    }

    fn snapshot_sequence(&self) -> Option<SequenceNumber> {
        self.snapshot_sequence
    }
}

impl DisplayAs for SinglePartitionScanner {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{:?}", self)
    }
}
