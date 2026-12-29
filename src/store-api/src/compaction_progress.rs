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
//! One entry describes one time window of the visible sample SSTs of a physical
//! region. Progress is the share of the window's bytes that already sit in
//! level 1: `l1_bytes / (l0_bytes + l1_bytes)`. Bytes stay in proportion when a
//! merge reshards the same data into a different number of files, while the
//! file counts beside them still show whether small files are piling up. A
//! window therefore stays below 1 while any level-0 data is visible, even when
//! the scheduler has no runnable work.
//!
//! Layout readiness is `min(1, expected_files / (l0_files + l1_files))`.
//! A higher score means less fragmentation relative to the expected output
//! count, not a prediction of query latency or compaction eligibility.

use std::sync::{Arc, LazyLock};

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
pub const WINDOW_START: &str = "window_start";
pub const WINDOW_END: &str = "window_end";
pub const WINDOW_SECONDS: &str = "window_seconds";
pub const L0_FILES: &str = "l0_files";
pub const L0_BYTES: &str = "l0_bytes";
pub const L1_FILES: &str = "l1_files";
pub const L1_BYTES: &str = "l1_bytes";
pub const COMPACTION_PROGRESS: &str = "compaction_progress";
pub const IS_COMPACTING: &str = "is_compacting";
pub const REGION_ROLE: &str = "region_role";
pub const WINDOW_START_SECONDS: &str = "window_start_seconds";
pub const EXPECTED_FILES: &str = "expected_files";
pub const LAYOUT_READINESS: &str = "layout_readiness";
pub const EXCESS_FILES: &str = "excess_files";

/// Layout progress of one time window.
///
/// `l0_*` and `l1_*` cover every visible file of that level in the window,
/// including zero-byte, expired, append-exempt and in-flight files. The window
/// is assigned by the files' maximum timestamp, so each file belongs to exactly
/// one window. Bytes carry the progress; the counts show fragmentation.
#[derive(Debug, Clone)]
pub struct CompactionProgressEntry {
    /// Physical region that references the files.
    pub region_id: RegionId,
    /// Physical table ID of `region_id`.
    pub table_id: TableId,
    /// Reporting node. Standalone reports 0; unknown identity is `None`.
    pub node_id: Option<u64>,
    /// Inclusive start of the window, in seconds since the epoch.
    pub window_start_seconds: i64,
    /// Window width in seconds.
    pub window_seconds: i64,
    /// Number of level-0 sample files in the window.
    pub l0_files: u64,
    /// Bytes of the level-0 sample files.
    pub l0_bytes: u64,
    /// Number of level-1 sample files in the window.
    pub l1_files: u64,
    /// Bytes of the level-1 sample files.
    pub l1_bytes: u64,
    /// Whether a compaction plan reserves an input of this window.
    pub is_compacting: bool,
    /// Region role sampled together with the layout.
    pub region_role: Arc<str>,
    /// Reference file count for the window, at least one. The output size
    /// threshold is soft, so this can exceed the actual number of files.
    pub expected_files: u64,
}

impl CompactionProgressEntry {
    /// Share of the window's bytes already at level 1, in `[0.0, 1.0]`.
    pub fn compaction_progress(&self) -> f64 {
        l1_byte_ratio(self.l0_bytes, self.l1_bytes)
    }

    /// File-count readiness in `(0.0, 1.0]`. A window with no excess files
    /// scores one, irrespective of the level holding the bytes.
    pub fn layout_readiness(&self) -> f64 {
        let actual = self.l0_files as f64 + self.l1_files as f64;
        if actual <= self.expected_files as f64 {
            1.0
        } else {
            self.expected_files as f64 / actual
        }
    }

    /// Number of sample files above the reference count.
    pub fn excess_files(&self) -> u64 {
        self.l0_files
            .saturating_add(self.l1_files)
            .saturating_sub(self.expected_files)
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
        static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(CompactionProgressEntry::build_schema);
        Arc::clone(&SCHEMA)
    }

    fn build_schema() -> SchemaRef {
        use datatypes::prelude::ConcreteDataType as Ty;
        Arc::new(Schema::new(vec![
            ColumnSchema::new(REGION_ID, Ty::uint64_datatype(), false),
            ColumnSchema::new(TABLE_ID, Ty::uint32_datatype(), false),
            ColumnSchema::new(NODE_ID, Ty::uint64_datatype(), true),
            ColumnSchema::new(WINDOW_START, Ty::timestamp_nanosecond_datatype(), true),
            ColumnSchema::new(WINDOW_END, Ty::timestamp_nanosecond_datatype(), true),
            ColumnSchema::new(WINDOW_SECONDS, Ty::int64_datatype(), false),
            ColumnSchema::new(L0_FILES, Ty::uint64_datatype(), false),
            ColumnSchema::new(L0_BYTES, Ty::uint64_datatype(), false),
            ColumnSchema::new(L1_FILES, Ty::uint64_datatype(), false),
            ColumnSchema::new(L1_BYTES, Ty::uint64_datatype(), false),
            ColumnSchema::new(COMPACTION_PROGRESS, Ty::float64_datatype(), false),
            ColumnSchema::new(IS_COMPACTING, Ty::boolean_datatype(), false),
            ColumnSchema::new(REGION_ROLE, Ty::string_datatype(), false),
            ColumnSchema::new(WINDOW_START_SECONDS, Ty::int64_datatype(), false),
            ColumnSchema::new(EXPECTED_FILES, Ty::uint64_datatype(), false),
            ColumnSchema::new(LAYOUT_READINESS, Ty::float64_datatype(), false),
            ColumnSchema::new(EXCESS_FILES, Ty::uint64_datatype(), false),
        ]))
    }

    /// Prunes using known values, leaving unsupported predicates to DataFusion.
    pub fn matches(&self, filters: &MetadataFilter) -> bool {
        filters.matches(|name| {
            Some(match name {
                REGION_ID => ScalarValue::UInt64(Some(self.region_id.as_u64())),
                TABLE_ID => ScalarValue::UInt32(Some(self.table_id)),
                NODE_ID => ScalarValue::UInt64(self.node_id),
                WINDOW_START => ScalarValue::TimestampNanosecond(self.window_start_nanos(), None),
                WINDOW_END => ScalarValue::TimestampNanosecond(self.window_end_nanos(), None),
                WINDOW_SECONDS => ScalarValue::Int64(Some(self.window_seconds)),
                L0_FILES => ScalarValue::UInt64(Some(self.l0_files)),
                L0_BYTES => ScalarValue::UInt64(Some(self.l0_bytes)),
                L1_FILES => ScalarValue::UInt64(Some(self.l1_files)),
                L1_BYTES => ScalarValue::UInt64(Some(self.l1_bytes)),
                COMPACTION_PROGRESS => ScalarValue::Float64(Some(self.compaction_progress())),
                IS_COMPACTING => ScalarValue::Boolean(Some(self.is_compacting)),
                REGION_ROLE => ScalarValue::Utf8(Some(self.region_role.to_string())),
                WINDOW_START_SECONDS => ScalarValue::Int64(Some(self.window_start_seconds)),
                EXPECTED_FILES => ScalarValue::UInt64(Some(self.expected_files)),
                LAYOUT_READINESS => ScalarValue::Float64(Some(self.layout_readiness())),
                EXCESS_FILES => ScalarValue::UInt64(Some(self.excess_files())),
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

/// Returns the share of the sample bytes already at level 1.
///
/// A layout without a single visible sample byte is converged. Only visible
/// sample SSTs enter the ratio: memtables, series indexes and uninstalled
/// compaction outputs stay out of it.
pub fn l1_byte_ratio(l0_bytes: u64, l1_bytes: u64) -> f64 {
    // Convert before adding so the sum cannot wrap at `u64::MAX`.
    let total = l0_bytes as f64 + l1_bytes as f64;
    if total == 0.0 {
        1.0
    } else {
        l1_bytes as f64 / total
    }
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
                WINDOW_START => Arc::new(TimestampNanosecondArray::from_iter(
                    entries.iter().map(|e| e.window_start_nanos()),
                )),
                WINDOW_END => Arc::new(TimestampNanosecondArray::from_iter(
                    entries.iter().map(|e| e.window_end_nanos()),
                )),
                WINDOW_SECONDS => Arc::new(Int64Array::from_iter_values(
                    entries.iter().map(|e| e.window_seconds),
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
                COMPACTION_PROGRESS => Arc::new(Float64Array::from_iter_values(
                    entries.iter().map(|e| e.compaction_progress()),
                )),
                IS_COMPACTING => Arc::new(BooleanArray::from_iter(
                    entries.iter().map(|e| Some(e.is_compacting)),
                )),
                REGION_ROLE => Arc::new(StringArray::from_iter_values(
                    entries.iter().map(|e| e.region_role.as_ref()),
                )),
                WINDOW_START_SECONDS => Arc::new(Int64Array::from_iter_values(
                    entries.iter().map(|e| e.window_start_seconds),
                )),
                EXPECTED_FILES => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.expected_files),
                )),
                LAYOUT_READINESS => Arc::new(Float64Array::from_iter_values(
                    entries.iter().map(|e| e.layout_readiness()),
                )),
                EXCESS_FILES => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.excess_files()),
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

#[cfg(test)]
mod tests {
    use datafusion_expr::{col, lit};

    use super::*;

    fn entry() -> CompactionProgressEntry {
        CompactionProgressEntry {
            region_id: RegionId::new(1, 42),
            table_id: 1,
            node_id: Some(7),
            window_start_seconds: 60,
            window_seconds: 60,
            l0_files: 3,
            l0_bytes: 30,
            l1_files: 1,
            l1_bytes: 70,
            is_compacting: false,
            region_role: "Leader".into(),
            expected_files: 3,
        }
    }

    #[test]
    fn test_l1_byte_ratio() {
        // An empty layout is converged.
        assert_eq!(1.0, l1_byte_ratio(0, 0));
        assert_eq!(0.0, l1_byte_ratio(1, 0));
        assert_eq!(1.0, l1_byte_ratio(0, 1));
        assert_eq!(0.5, l1_byte_ratio(1, 1));
        assert_eq!(0.75, l1_byte_ratio(1, 3));
        // A heavy level 0 stays below 1 however many files level 1 holds.
        assert_eq!(0.1, l1_byte_ratio(900, 100));
        // The sum of two maxima cannot wrap.
        assert_eq!(0.5, l1_byte_ratio(u64::MAX, u64::MAX));
    }

    #[test]
    fn test_progress_and_bounds() {
        let entry = entry();
        // Bytes decide the share, not the three-to-one file count.
        assert_eq!(0.7, entry.compaction_progress());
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
            l0_files: 0,
            l0_bytes: 0,
            l1_files: 0,
            l1_bytes: 0,
            ..entry
        };
        assert_eq!(1.0, empty.compaction_progress());
        assert_eq!(1.0, empty.layout_readiness());
    }

    #[test]
    fn test_layout_readiness_is_independent_of_level() {
        let mut window = entry();
        assert_eq!(0.75, window.layout_readiness());
        assert_eq!(1, window.excess_files());

        window.l0_files = 0;
        window.l1_files = 4;
        window.l0_bytes = 0;
        window.l1_bytes = 100;
        assert_eq!(1.0, window.compaction_progress());
        assert_eq!(0.75, window.layout_readiness());
        assert_eq!(1, window.excess_files());

        // An oversized file need not split at the soft output threshold.
        window.l1_files = 1;
        assert_eq!(1.0, window.layout_readiness());
        assert_eq!(0, window.excess_files());
    }

    #[test]
    fn test_layout_readiness_decreases_with_excess_files() {
        let mut window = CompactionProgressEntry {
            expected_files: 1,
            l0_files: 0,
            ..entry()
        };
        for (files, score) in [(1, 1.0), (2, 0.5), (4, 0.25), (8, 0.125)] {
            window.l1_files = files;
            assert_eq!(score, window.layout_readiness());
        }
        window.l0_files = u64::MAX;
        window.l1_files = u64::MAX;
        let score = window.layout_readiness();
        assert!(score > 0.0 && score < 0.125);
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
        let batch = CompactionProgressEntry::to_record_batch(std::slice::from_ref(&entry)).unwrap();
        assert_eq!(17, batch.num_columns());

        let plan = CompactionProgressEntry::build_plan(ScanRequest {
            projection: Some(vec![0, 5, 9]),
            filters: vec![
                col(L0_FILES).gt(lit(0u64)),
                col(WINDOW_START_SECONDS).eq(lit(60i64)),
            ],
            limit: Some(1),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(3, plan.schema().fields().len());

        // Repeated projections share one array in the batch builder.
        let schema = CompactionProgressEntry::schema();
        let names = schema.column_schemas();
        assert_eq!(17, names.len());
        assert_eq!(REGION_ID, names[0].name);
        assert_eq!(COMPACTION_PROGRESS, names[10].name);
        assert_eq!(WINDOW_START_SECONDS, names[13].name);
        assert_eq!(EXPECTED_FILES, names[14].name);
        assert_eq!(LAYOUT_READINESS, names[15].name);
        assert_eq!(EXCESS_FILES, names[16].name);
        let l1_index = names
            .iter()
            .position(|column| column.name == L1_FILES)
            .unwrap();
        let projected = Arc::new(schema.arrow_schema().project(&[0, 0, l1_index]).unwrap());
        let batch = CompactionProgressBatchBuilder::new(projected)
            .build(std::slice::from_ref(&entry))
            .unwrap();
        assert_eq!(3, batch.num_columns());
        assert_eq!(batch.column(0), batch.column(1));

        // An empty projection still reports one row per entry.
        let projected = Arc::new(schema.arrow_schema().project(&[]).unwrap());
        let batch = CompactionProgressBatchBuilder::new(projected)
            .build(&[entry.clone(), entry.clone()])
            .unwrap();
        assert_eq!(0, batch.num_columns());
        assert_eq!(2, batch.num_rows());

        let filter = MetadataFilter::new(&[col(L1_FILES).eq(lit(0u64))]);
        assert!(!entry.matches(&filter));
        let filter = MetadataFilter::new(&[col(WINDOW_START_SECONDS).gt(lit(60i64))]);
        assert!(!entry.matches(&filter));
        let filter = MetadataFilter::new(&[col(WINDOW_START_SECONDS).gt(lit(1i64))]);
        assert!(entry.matches(&filter));
        for predicate in [
            col(EXPECTED_FILES).eq(lit(1u64)),
            col(LAYOUT_READINESS).lt(lit(0.5)),
            col(EXCESS_FILES).eq(lit(0u64)),
        ] {
            assert!(!entry.matches(&MetadataFilter::new(&[predicate])));
        }
        let filter = MetadataFilter::new(&[col(IS_COMPACTING).eq(lit(false))]);
        assert!(entry.matches(&filter));
    }
}
