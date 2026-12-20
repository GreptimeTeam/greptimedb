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

//! Schema and inspection entries of `information_schema.compaction_progress`.
//!
//! One entry describes the layout of one time window (samples) or one series
//! index bucket of a physical region. Entries report how far the current SST
//! layout is from the converged state defined by the compaction rules; a region
//! may therefore stay below 100% while its scheduler is idle.

use std::sync::Arc;

use common_recordbatch::DfRecordBatch;
use common_recordbatch::filter::MetadataFilter;
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datafusion_common::{DataFusionError, ScalarValue};
use datafusion_expr::LogicalPlan;
use datatypes::arrow::array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray, TimestampNanosecondArray,
    UInt32Array, UInt64Array,
};
use datatypes::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datatypes::arrow::error::ArrowError;
use datatypes::schema::{ColumnSchema, Schema, SchemaRef};

use crate::inspect::{self, ProjectedBatchBuilder};
use crate::storage::{RegionId, ScanRequest, TableId};

// Compaction progress column names.
pub const REGION_ID: &str = "region_id";
pub const TABLE_ID: &str = "table_id";
pub const NODE_ID: &str = "node_id";
pub const KIND: &str = "kind";
pub const WINDOW_START: &str = "window_start";
pub const WINDOW_END: &str = "window_end";
pub const WINDOW_SECONDS: &str = "window_seconds";
pub const WINDOW_STATE: &str = "window_state";
pub const TOTAL_FILES: &str = "total_files";
pub const TOTAL_BYTES: &str = "total_bytes";
pub const L0_FILES: &str = "l0_files";
pub const L0_BYTES: &str = "l0_bytes";
pub const L1_FILES: &str = "l1_files";
pub const L1_BYTES: &str = "l1_bytes";
pub const PENDING_FILES: &str = "pending_files";
pub const PENDING_BYTES: &str = "pending_bytes";
pub const COMPACTION_PROGRESS: &str = "compaction_progress";
pub const CONVERGED: &str = "converged";
pub const PENDING_REASON: &str = "pending_reason";
pub const IS_COMPACTING: &str = "is_compacting";
pub const REGION_ROLE: &str = "region_role";
pub const WINDOW_START_SECONDS: &str = "window_start_seconds";

/// Which compaction track an entry describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompactionProgressKind {
    /// Sample SSTs covered by TWCS.
    Sample,
    /// Narthex series indexes merged in five-day buckets.
    SeriesIndex,
}

impl CompactionProgressKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sample => "sample",
            Self::SeriesIndex => "series_index",
        }
    }

    /// Parses the column value. Unknown values are rejected so a reader never
    /// silently groups an entry under the wrong track.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "sample" => Some(Self::Sample),
            "series_index" => Some(Self::SeriesIndex),
            _ => None,
        }
    }
}

/// Lifecycle state of a window relative to the active one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WindowState {
    /// The window that receives the newest writes.
    Active,
    /// The window right before the active one, where late data still lands.
    Settling,
    /// Any older window.
    Inactive,
}

impl WindowState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Settling => "settling",
            Self::Inactive => "inactive",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "active" => Some(Self::Active),
            "settling" => Some(Self::Settling),
            "inactive" => Some(Self::Inactive),
            _ => None,
        }
    }
}

/// Highest-priority reason that files of an entry are pending.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum PendingReason {
    /// Every file of the entry is converged.
    None,
    /// Expired samples or indexes waiting for removal.
    TtlExpired,
    /// Level-0 samples waiting for a merge.
    L0Merge,
    /// Level-1 samples a file reduction would merge.
    FileReduction,
    /// Level-1 samples overlapping another file of an inactive window.
    OverlapResolution,
    /// Series indexes a four-way merge would combine.
    IndexMerge,
}

impl PendingReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::TtlExpired => "ttl_expired",
            Self::L0Merge => "l0_merge",
            Self::FileReduction => "file_reduction",
            Self::OverlapResolution => "overlap_resolution",
            Self::IndexMerge => "index_merge",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "none" => Some(Self::None),
            "ttl_expired" => Some(Self::TtlExpired),
            "l0_merge" => Some(Self::L0Merge),
            "file_reduction" => Some(Self::FileReduction),
            "overlap_resolution" => Some(Self::OverlapResolution),
            "index_merge" => Some(Self::IndexMerge),
            _ => None,
        }
    }
}

/// Layout progress of one window or series index bucket.
///
/// `total_*` covers every file assigned to the entry, including expired,
/// append-exempt and in-flight files. `pending_*` is the deduplicated union of
/// the files a rule selects, so it never exceeds `total_*`.
#[derive(Debug, Clone)]
pub struct CompactionProgressEntry {
    /// Physical region that references the files.
    pub region_id: RegionId,
    /// Physical table ID of `region_id`.
    pub table_id: TableId,
    /// Reporting node. Standalone reports 0; unknown identity is `None`.
    pub node_id: Option<u64>,
    /// Track of this entry.
    pub kind: CompactionProgressKind,
    /// Inclusive start of the window or bucket, in seconds since the epoch.
    pub window_start_seconds: i64,
    /// Window or bucket width in seconds.
    pub window_seconds: i64,
    /// Lifecycle state of the window.
    pub window_state: WindowState,
    /// Number of files assigned to the entry.
    pub total_files: u64,
    /// Bytes of the files assigned to the entry.
    pub total_bytes: u64,
    /// Number of level-0 sample files.
    pub l0_files: u64,
    /// Bytes of level-0 sample files.
    pub l0_bytes: u64,
    /// Number of level-1 sample files.
    pub l1_files: u64,
    /// Bytes of level-1 sample files.
    pub l1_bytes: u64,
    /// Number of distinct files a rule selects.
    pub pending_files: u64,
    /// Bytes of the distinct files a rule selects.
    pub pending_bytes: u64,
    /// Highest-priority pending reason.
    pub pending_reason: PendingReason,
    /// Whether a compaction plan reserves a sample input of this window. `None`
    /// when the track cannot report per-window reservations.
    pub is_compacting: Option<bool>,
    /// Region role sampled together with the layout.
    pub region_role: Arc<str>,
}

impl CompactionProgressEntry {
    /// Share of bytes already converged, in `[0.0, 1.0]`.
    pub fn compaction_progress(&self) -> f64 {
        progress_ratio(self.pending_bytes, self.total_bytes)
    }

    /// Whether the entry holds no pending file.
    pub fn converged(&self) -> bool {
        self.pending_files == 0
    }

    /// Exclusive end of the window, or `None` when the sum overflows.
    pub fn window_end_seconds(&self) -> Option<i64> {
        self.window_start_seconds.checked_add(self.window_seconds)
    }

    /// Inclusive window start as a nanosecond timestamp.
    pub fn window_start_nanos(&self) -> Option<i64> {
        window_seconds_to_nanos(self.window_start_seconds)
    }

    /// Exclusive window end as a nanosecond timestamp.
    pub fn window_end_nanos(&self) -> Option<i64> {
        self.window_end_seconds().and_then(window_seconds_to_nanos)
    }

    /// Returns the public inspection schema.
    pub fn schema() -> SchemaRef {
        use datatypes::prelude::ConcreteDataType as Ty;
        Arc::new(Schema::new(vec![
            ColumnSchema::new(REGION_ID, Ty::uint64_datatype(), false),
            ColumnSchema::new(TABLE_ID, Ty::uint32_datatype(), false),
            ColumnSchema::new(NODE_ID, Ty::uint64_datatype(), true),
            ColumnSchema::new(KIND, Ty::string_datatype(), false),
            ColumnSchema::new(WINDOW_START, Ty::timestamp_nanosecond_datatype(), true),
            ColumnSchema::new(WINDOW_END, Ty::timestamp_nanosecond_datatype(), true),
            ColumnSchema::new(WINDOW_SECONDS, Ty::int64_datatype(), false),
            ColumnSchema::new(WINDOW_STATE, Ty::string_datatype(), false),
            ColumnSchema::new(TOTAL_FILES, Ty::uint64_datatype(), false),
            ColumnSchema::new(TOTAL_BYTES, Ty::uint64_datatype(), false),
            ColumnSchema::new(L0_FILES, Ty::uint64_datatype(), false),
            ColumnSchema::new(L0_BYTES, Ty::uint64_datatype(), false),
            ColumnSchema::new(L1_FILES, Ty::uint64_datatype(), false),
            ColumnSchema::new(L1_BYTES, Ty::uint64_datatype(), false),
            ColumnSchema::new(PENDING_FILES, Ty::uint64_datatype(), false),
            ColumnSchema::new(PENDING_BYTES, Ty::uint64_datatype(), false),
            ColumnSchema::new(COMPACTION_PROGRESS, Ty::float64_datatype(), false),
            ColumnSchema::new(CONVERGED, Ty::boolean_datatype(), false),
            ColumnSchema::new(PENDING_REASON, Ty::string_datatype(), false),
            ColumnSchema::new(IS_COMPACTING, Ty::boolean_datatype(), true),
            ColumnSchema::new(REGION_ROLE, Ty::string_datatype(), false),
            ColumnSchema::new(WINDOW_START_SECONDS, Ty::int64_datatype(), false),
        ]))
    }

    /// Prunes using known values, leaving unsupported predicates to DataFusion.
    pub fn matches(&self, filters: &MetadataFilter) -> bool {
        filters.matches(|name| {
            Some(match name {
                REGION_ID => ScalarValue::UInt64(Some(self.region_id.as_u64())),
                TABLE_ID => ScalarValue::UInt32(Some(self.table_id)),
                NODE_ID => ScalarValue::UInt64(self.node_id),
                KIND => ScalarValue::Utf8(Some(self.kind.as_str().to_string())),
                WINDOW_START => ScalarValue::TimestampNanosecond(self.window_start_nanos(), None),
                WINDOW_END => ScalarValue::TimestampNanosecond(self.window_end_nanos(), None),
                WINDOW_SECONDS => ScalarValue::Int64(Some(self.window_seconds)),
                WINDOW_STATE => ScalarValue::Utf8(Some(self.window_state.as_str().to_string())),
                TOTAL_FILES => ScalarValue::UInt64(Some(self.total_files)),
                TOTAL_BYTES => ScalarValue::UInt64(Some(self.total_bytes)),
                L0_FILES => ScalarValue::UInt64(Some(self.l0_files)),
                L0_BYTES => ScalarValue::UInt64(Some(self.l0_bytes)),
                L1_FILES => ScalarValue::UInt64(Some(self.l1_files)),
                L1_BYTES => ScalarValue::UInt64(Some(self.l1_bytes)),
                PENDING_FILES => ScalarValue::UInt64(Some(self.pending_files)),
                PENDING_BYTES => ScalarValue::UInt64(Some(self.pending_bytes)),
                COMPACTION_PROGRESS => ScalarValue::Float64(Some(self.compaction_progress())),
                CONVERGED => ScalarValue::Boolean(Some(self.converged())),
                PENDING_REASON => ScalarValue::Utf8(Some(self.pending_reason.as_str().to_string())),
                IS_COMPACTING => ScalarValue::Boolean(self.is_compacting),
                REGION_ROLE => ScalarValue::Utf8(Some(self.region_role.to_string())),
                WINDOW_START_SECONDS => ScalarValue::Int64(Some(self.window_start_seconds)),
                _ => return None,
            })
        })
    }

    /// Converts compaction progress entries to a record batch.
    pub fn to_record_batch(entries: &[Self]) -> Result<DfRecordBatch, ArrowError> {
        CompactionProgressBatchBuilder::new(Self::schema().arrow_schema().clone()).build(entries)
    }

    /// Internal name, inaccessible through user table resolution.
    pub fn reserved_table_name_for_inspection() -> &'static str {
        "__inspect/__mito/__compaction_progress"
    }

    /// Builds a remote scan with filtering before projection and limit.
    pub fn build_plan(request: ScanRequest) -> Result<LogicalPlan, DataFusionError> {
        inspect::build_plan(
            request,
            Self::reserved_table_name_for_inspection(),
            Self::schema(),
        )
    }
}

/// Converts an epoch second to nanoseconds, and `None` when out of range.
///
/// Predicate pruning and Arrow output share this conversion so a filter and the
/// emitted value never disagree at the nanosecond range limits.
pub fn window_seconds_to_nanos(seconds: i64) -> Option<i64> {
    Timestamp::new_second(seconds)
        .convert_to(TimeUnit::Nanosecond)
        .map(|ts| ts.value())
}

/// Converts compaction progress batches using a schema prepared once per scan.
/// Repeated projected columns share the same Arrow array.
pub struct CompactionProgressBatchBuilder {
    projected: ProjectedBatchBuilder,
}

impl CompactionProgressBatchBuilder {
    /// Creates a builder for a projected compaction progress schema.
    pub fn new(schema: ArrowSchemaRef) -> Self {
        Self {
            projected: ProjectedBatchBuilder::new(schema),
        }
    }

    /// Builds the projected columns, copying string contents only into Arrow buffers.
    pub fn build(&self, entries: &[CompactionProgressEntry]) -> Result<DfRecordBatch, ArrowError> {
        self.projected.build(entries.len(), |name| {
            let array: ArrayRef = match name {
                REGION_ID => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.region_id.as_u64()),
                )),
                TABLE_ID => Arc::new(UInt32Array::from_iter_values(
                    entries.iter().map(|e| e.table_id),
                )),
                NODE_ID => Arc::new(UInt64Array::from_iter(entries.iter().map(|e| e.node_id))),
                KIND => Arc::new(StringArray::from_iter_values(
                    entries.iter().map(|e| e.kind.as_str()),
                )),
                WINDOW_START => Arc::new(TimestampNanosecondArray::from_iter(
                    entries.iter().map(|e| e.window_start_nanos()),
                )),
                WINDOW_END => Arc::new(TimestampNanosecondArray::from_iter(
                    entries.iter().map(|e| e.window_end_nanos()),
                )),
                WINDOW_SECONDS => Arc::new(Int64Array::from_iter_values(
                    entries.iter().map(|e| e.window_seconds),
                )),
                WINDOW_STATE => Arc::new(StringArray::from_iter_values(
                    entries.iter().map(|e| e.window_state.as_str()),
                )),
                TOTAL_FILES => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.total_files),
                )),
                TOTAL_BYTES => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.total_bytes),
                )),
                L0_FILES => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.l0_files),
                )),
                L0_BYTES => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.l0_bytes),
                )),
                L1_FILES => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.l1_files),
                )),
                L1_BYTES => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.l1_bytes),
                )),
                PENDING_FILES => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.pending_files),
                )),
                PENDING_BYTES => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.pending_bytes),
                )),
                COMPACTION_PROGRESS => Arc::new(Float64Array::from_iter_values(
                    entries.iter().map(|e| e.compaction_progress()),
                )),
                CONVERGED => Arc::new(BooleanArray::from_iter(
                    entries.iter().map(|e| Some(e.converged())),
                )),
                PENDING_REASON => Arc::new(StringArray::from_iter_values(
                    entries.iter().map(|e| e.pending_reason.as_str()),
                )),
                IS_COMPACTING => Arc::new(BooleanArray::from_iter(
                    entries.iter().map(|e| e.is_compacting),
                )),
                REGION_ROLE => Arc::new(StringArray::from_iter_values(
                    entries.iter().map(|e| e.region_role.as_ref()),
                )),
                WINDOW_START_SECONDS => Arc::new(Int64Array::from_iter_values(
                    entries.iter().map(|e| e.window_start_seconds),
                )),
                _ => {
                    return Err(ArrowError::SchemaError(format!(
                        "Unknown compaction progress column: {name}"
                    )));
                }
            };
            Ok(array)
        })
    }
}

/// Returns the converged share of an entry, with an empty entry converged.
pub fn progress_ratio(pending_bytes: u64, total_bytes: u64) -> f64 {
    if total_bytes == 0 {
        1.0
    } else {
        (1.0 - (pending_bytes as f64 / total_bytes as f64)).clamp(0.0, 1.0)
    }
}

#[cfg(test)]
mod tests {
    use datafusion_expr::{col, lit};

    use super::*;

    fn entry() -> CompactionProgressEntry {
        CompactionProgressEntry {
            region_id: RegionId::new(1, 42),
            table_id: 1,
            node_id: Some(7),
            kind: CompactionProgressKind::Sample,
            window_start_seconds: 60,
            window_seconds: 60,
            window_state: WindowState::Active,
            total_files: 4,
            total_bytes: 100,
            l0_files: 4,
            l0_bytes: 100,
            l1_files: 0,
            l1_bytes: 0,
            pending_files: 4,
            pending_bytes: 100,
            pending_reason: PendingReason::L0Merge,
            is_compacting: Some(false),
            region_role: "Leader".into(),
        }
    }

    #[test]
    fn test_progress_and_bounds() {
        let entry = entry();
        assert_eq!(0.0, entry.compaction_progress());
        assert!(!entry.converged());
        assert_eq!(Some(120), entry.window_end_seconds());
        assert_eq!(
            Some(
                Timestamp::new_second(60)
                    .convert_to(TimeUnit::Nanosecond)
                    .unwrap()
                    .value()
            ),
            entry.window_start_nanos()
        );

        let empty = CompactionProgressEntry {
            total_files: 0,
            total_bytes: 0,
            pending_files: 0,
            pending_bytes: 0,
            pending_reason: PendingReason::None,
            ..entry
        };
        assert_eq!(1.0, empty.compaction_progress());
        assert!(empty.converged());
    }

    #[test]
    fn test_out_of_range_window_is_null() {
        let first = CompactionProgressEntry {
            window_start_seconds: i64::MIN,
            ..entry()
        };
        assert_eq!(None, first.window_start_nanos());
        let last = CompactionProgressEntry {
            window_start_seconds: i64::MAX,
            window_seconds: 1,
            ..entry()
        };
        assert_eq!(None, last.window_end_seconds());
        assert_eq!(None, last.window_end_nanos());
    }

    #[test]
    fn test_schema_projection_and_pruning() {
        let entry = entry();
        let batch = CompactionProgressEntry::to_record_batch(&[entry.clone()]).unwrap();
        assert_eq!(22, batch.num_columns());

        let plan = CompactionProgressEntry::build_plan(ScanRequest {
            projection: Some(vec![0, 3]),
            filters: vec![col(KIND).eq(lit("sample")), col(REGION_ID).eq(lit(1u64))],
            limit: Some(1),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(2, plan.schema().fields().len());

        // Repeated projections share one array in the batch builder.
        let schema = CompactionProgressEntry::schema();
        let projected = Arc::new(schema.arrow_schema().project(&[0, 0, 18]).unwrap());
        let batch = CompactionProgressBatchBuilder::new(projected)
            .build(&[entry.clone()])
            .unwrap();
        assert_eq!(3, batch.num_columns());
        assert_eq!(batch.column(0), batch.column(1));

        let filter = MetadataFilter::new(&[col(WINDOW_START_SECONDS).gt(lit(60i64))]);
        assert!(!entry.matches(&filter));
        let filter = MetadataFilter::new(&[col(WINDOW_START_SECONDS).gt(lit(1i64))]);
        assert!(entry.matches(&filter));
    }
}
