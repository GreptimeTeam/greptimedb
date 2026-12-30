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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{Display, Formatter};
use std::sync::Arc;

use common_recordbatch::OrderOption;
use datafusion_expr::expr::Expr;
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::prelude::ConcreteDataType;
use datatypes::types::json_type::JsonNativeType;
use datatypes::types::{StructField, StructType};
use itertools::Itertools;
use strum::Display;

use crate::storage::{ColumnId, SequenceNumber};

/// A hint on how to select rows from a time-series.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Display)]
pub enum TimeSeriesRowSelector {
    /// Only keep the last row of each time-series.
    #[strum(to_string = "LastRow {{ after_merge: {after_merge} }}")]
    LastRow {
        /// Whether selection runs after cross-source merge and deduplication.
        after_merge: bool,
    },
}

/// A hint on how to distribute time-series data on the scan output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Display)]
pub enum TimeSeriesDistribution {
    /// Data are distributed by time window first. The scanner will
    /// return all data within one time window before moving to the next one.
    TimeWindowed,
    /// Data are organized by time-series first. The scanner will return
    /// all data for one time-series before moving to the next one.
    PerSeries,
}

/// How a scan interacts with caches that only pay off when it is repeated.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum ScanReadPolicy {
    #[default]
    Default,
    /// A large scan that nothing is expected to repeat. The engine keeps its
    /// results out of the result caches.
    BulkOnce,
}

/// Builtin aggregate families that can be answered or merged from region
/// metadata statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatAggrKind {
    Count,
    Min,
    Max,
}

/// Column-level statistics requested by [`MetadataAggrHint`].
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColumnStatFlags {
    /// Exact count of NULL values in the column.
    pub null_count: bool,
    /// Exact minimum non-null value of the column.
    pub min: bool,
    /// Exact maximum non-null value of the column.
    pub max: bool,
}

impl ColumnStatFlags {
    /// Requests the minimum value.
    pub const fn min() -> Self {
        Self {
            null_count: false,
            min: true,
            max: false,
        }
    }

    /// Requests the maximum value.
    pub const fn max() -> Self {
        Self {
            null_count: false,
            min: false,
            max: true,
        }
    }

    /// Merges two flag sets.
    pub const fn union(self, other: Self) -> Self {
        Self {
            null_count: self.null_count || other.null_count,
            min: self.min || other.min,
            max: self.max || other.max,
        }
    }

    /// Returns whether any column statistic is requested.
    pub const fn any(self) -> bool {
        self.null_count || self.min || self.max
    }
}

/// Requests bounded metadata-statistics preparation for an aggregate directly
/// over a region scan. This is an optimization hint; unsupported scans retain
/// normal execution.
#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub struct MetadataAggrHint {
    /// Whether the aggregate requires an exact row count (e.g. `COUNT(*)`).
    pub need_exact_rows: bool,
    /// Requested statistics keyed by physical [`ColumnId`].
    pub required_columns: BTreeMap<ColumnId, ColumnStatFlags>,
}

impl MetadataAggrHint {
    /// Requests only an exact row count.
    pub fn row_count() -> Self {
        Self {
            need_exact_rows: true,
            required_columns: BTreeMap::new(),
        }
    }

    /// Marks whether an exact row count is needed.
    pub fn with_exact_rows(mut self, need_exact_rows: bool) -> Self {
        self.need_exact_rows = need_exact_rows;
        self
    }

    /// Adds `flags` for `column_id`.
    pub fn with_column(mut self, column_id: ColumnId, flags: ColumnStatFlags) -> Self {
        if flags.any() {
            self.required_columns
                .entry(column_id)
                .and_modify(|existing| *existing = existing.union(flags))
                .or_insert(flags);
        }
        self
    }

    /// Returns whether neither an exact row count nor any column statistic is
    /// requested.
    pub fn is_empty(&self) -> bool {
        !self.need_exact_rows && self.required_columns.values().all(|flags| !flags.any())
    }
}

/// The first `fetch` rows by the time index, in one direction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeTopK {
    pub fetch: usize,
    pub descending: bool,
}

/// Requests a metadata-only tag projection from live series metadata.
///
/// The engine derives the tag column ids from the scan's transformed
/// projection and must not fall back to scanning samples when it cannot answer
/// the request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetadataTagScan {
    /// A logical metric region; the value is its table id.
    Logical(u32),
    /// A physical metric region whose accepted filters carry a non-empty exact
    /// UInt32 `__table_id` equality, `IN` list, or equality `OR` restriction.
    ///
    /// This is also the marker emitted before a scan enters the metric engine:
    /// logical metric requests bind it to [`MetadataTagScan::Logical`] with the
    /// logical region's table id, while physical requests keep it and require
    /// the `__table_id` projection plus an exact `__table_id` filter.
    Physical,
}

/// Replica constraint at the time the engine takes the scan snapshot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReplicaRequirement {
    /// Allows the local replica regardless of its role.
    #[default]
    Any,
    /// Rejects a follower so the caller can refresh its route.
    Leader,
}

/// Query-time projection of one JSON2 object and optional root predicates.
#[derive(Default, Clone, Debug, PartialEq, Eq, Hash)]
pub struct JsonKeyProjection {
    /// Literal object field names relative to the JSON2 column. Empty selects the root.
    pub path: Vec<String>,
    /// Top-level STRING fields needed independently of the selected object.
    pub strings: BTreeSet<String>,
}

impl JsonKeyProjection {
    /// Scan result shared by the region planner and Mito.
    pub fn output_type(&self) -> ConcreteDataType {
        let string = ConcreteDataType::utf8_view_datatype();
        let mut fields = vec![StructField::new(
            "keys",
            ConcreteDataType::list_datatype(Arc::new(string.clone())),
            true,
        )];
        if !self.strings.is_empty() {
            let paths = self
                .strings
                .iter()
                .map(|name| StructField::new(name, string.clone(), true))
                .collect();
            fields.push(StructField::new(
                "paths",
                ConcreteDataType::struct_datatype(StructType::new(Arc::new(paths))),
                true,
            ));
        }
        ConcreteDataType::struct_datatype(StructType::new(Arc::new(fields)))
    }
}

#[derive(Default, Clone, Debug, PartialEq)]
pub struct ScanRequest {
    /// Constrains replica selection at the scan snapshot. Internal reads default to [`ReplicaRequirement::Any`].
    pub replica_requirement: ReplicaRequirement,
    /// Requests a metadata-only tag scan; see [`MetadataTagScan`].
    pub metadata_tag_scan: Option<MetadataTagScan>,
    /// Requests bounded asynchronous statistics preparation for metadata
    /// aggregation. Unsupported scans retain normal execution.
    pub metadata_aggr_hint: Option<MetadataAggrHint>,
    /// Asks the engine to prepare, for the files whose fulltext postings prove
    /// the `matches_term` filters, a separate scan of only the matching rows
    /// without the filtered text column. Unsupported scans ignore it.
    pub select_term_rows: bool,
    /// Asks the engine, when the caller keeps only these first rows by the time
    /// index of the filtered scan, to skip reading the other columns of rows
    /// that can't be among them. Unsupported scans ignore it.
    pub time_topk: Option<TimeTopK>,
    /// Optional projection information for the scan. `None` reads all root
    /// columns.
    pub projection: Option<Vec<usize>>,
    /// Filters pushed down
    pub filters: Vec<Expr>,
    /// Expected output ordering. This is only a hint and isn't guaranteed.
    pub output_ordering: Option<Vec<OrderOption>>,
    /// limit can be used to reduce the amount scanned
    /// from the datasource as a performance optimization.
    /// If set, it contains the amount of rows needed by the caller,
    /// The data source should return *at least* this number of rows if available.
    pub limit: Option<usize>,
    /// Optional hint to select rows from time-series.
    pub series_row_selector: Option<TimeSeriesRowSelector>,
    /// Optional constraint on the sequence number of the rows to read.
    /// If set, only rows with a sequence number **lesser or equal** to this value
    /// will be returned.
    /// This is the effective memtable upper bound used by the scan, whether provided
    /// explicitly or bound on scan open.
    pub memtable_max_sequence: Option<SequenceNumber>,
    /// Optional constraint on the minimal sequence number in the memtable.
    /// If set, only the memtables that contain sequences **greater than** this value will be scanned
    pub memtable_min_sequence: Option<SequenceNumber>,
    /// Optional constraint on the minimal sequence number in the SST files.
    /// If set, only the SST files that contain sequences greater than this value will be scanned.
    pub sst_min_sequence: Option<SequenceNumber>,
    /// Whether to skip all SST files.
    /// This is stronger than `sst_min_sequence` and also skips SST files without sequence metadata.
    pub skip_sst_files: bool,
    /// Whether to bind the effective snapshot upper bound when opening the scan.
    pub snapshot_on_scan: bool,
    /// Explicit intent to read an exact row-level sequence delta `(min, max]`
    /// across memtables and all SST files (Flow's `sequence_range` incremental
    /// mode). The engine performs exact row-level filtering only when the region
    /// preserves per-row sequences and every participating SST file is trusted;
    /// otherwise it returns a structured stale/unsupported error so the caller
    /// falls back instead of silently approximating.
    ///
    /// Historical `memtable_only` reads must never set this flag.
    pub exact_sequence_range: bool,
    /// Query-local id of the scan use-site this request belongs to.
    ///
    /// The query layer sets it when it binds one plan position to explicit
    /// sequence bounds, so the engine can attribute the request to that
    /// position and hold its upper bound to the read view the request actually
    /// reads. `None` marks a request that was not bound by the query layer,
    /// which keeps the pre-binding behaviour of explicit snapshot requests.
    pub scan_id: Option<u32>,
    /// Optional hint for the distribution of time-series data.
    pub distribution: Option<TimeSeriesDistribution>,
    /// Optional hint from query-driven JSON type concretization.
    pub json_type_hint: HashMap<String, JsonNativeType>,
    /// Project JSON2 roots to a struct containing `keys` and, when requested,
    /// `paths` with the named top-level strings. An empty set requests only keys.
    /// A root cannot also have a `json_type_hint`.
    pub json_key_projections: HashMap<String, JsonKeyProjection>,
    /// Preferred Arrow layouts by root column. Engines may decline hints and
    /// must preserve the logical values and nullability of every column.
    pub physical_type_hints: HashMap<String, ArrowDataType>,
    /// Whether Mito should keep string primary-key columns dictionary encoded in its output.
    pub preserve_pk_dictionary_encoding: bool,
    /// Optional hint on how the scan uses result caches. It never changes the returned rows.
    pub read_policy: ScanReadPolicy,
}

impl ScanRequest {
    /// Replace the inferred JSON types, returning whether the scan changed.
    pub fn set_json_type_hint(&mut self, types: HashMap<String, JsonNativeType>) -> bool {
        if self.json_type_hint == types {
            return false;
        }
        self.json_type_hint = types;
        true
    }

    /// Update one physical override without changing other columns or logical types.
    pub fn set_physical_type_hint(&mut self, name: String, ty: ArrowDataType) -> bool {
        if self.physical_type_hints.get(&name) == Some(&ty) {
            return false;
        }
        self.physical_type_hints.insert(name, ty);
        true
    }
}

impl Display for ScanRequest {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        enum Delimiter {
            None,
            Init,
        }

        impl Delimiter {
            fn as_str(&mut self) -> &str {
                match self {
                    Delimiter::None => {
                        *self = Delimiter::Init;
                        ""
                    }
                    Delimiter::Init => ", ",
                }
            }
        }

        let mut delimiter = Delimiter::None;

        write!(f, "ScanRequest {{ ")?;
        if let Some(projection) = &self.projection {
            write!(f, "{}projection: {:?}", delimiter.as_str(), projection)?;
        }
        if !self.filters.is_empty() {
            write!(
                f,
                "{}filters: [{}]",
                delimiter.as_str(),
                self.filters
                    .iter()
                    .map(|f| f.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            )?;
        }
        if let Some(output_ordering) = &self.output_ordering {
            write!(
                f,
                "{}output_ordering: {:?}",
                delimiter.as_str(),
                output_ordering
            )?;
        }
        if let Some(limit) = &self.limit {
            write!(f, "{}limit: {}", delimiter.as_str(), limit)?;
        }
        if let Some(series_row_selector) = &self.series_row_selector {
            write!(
                f,
                "{}series_row_selector: {}",
                delimiter.as_str(),
                series_row_selector
            )?;
        }
        if let Some(sequence) = &self.memtable_max_sequence {
            write!(f, "{}sequence: {}", delimiter.as_str(), sequence)?;
        }
        if let Some(sst_min_sequence) = &self.sst_min_sequence {
            write!(
                f,
                "{}sst_min_sequence: {}",
                delimiter.as_str(),
                sst_min_sequence
            )?;
        }
        if self.skip_sst_files {
            write!(
                f,
                "{}skip_sst_files: {}",
                delimiter.as_str(),
                self.skip_sst_files
            )?;
        }
        if self.snapshot_on_scan {
            write!(
                f,
                "{}snapshot_on_scan: {}",
                delimiter.as_str(),
                self.snapshot_on_scan
            )?;
        }
        if self.exact_sequence_range {
            write!(f, "{}exact_sequence_range: true", delimiter.as_str())?;
        }
        if self.preserve_pk_dictionary_encoding {
            write!(
                f,
                "{}preserve_pk_dictionary_encoding: true",
                delimiter.as_str()
            )?;
        }
        if self.replica_requirement != ReplicaRequirement::Any {
            write!(
                f,
                "{}replica_requirement: {:?}",
                delimiter.as_str(),
                self.replica_requirement
            )?;
        }
        if self.read_policy != ScanReadPolicy::Default {
            write!(
                f,
                "{}read_policy: {:?}",
                delimiter.as_str(),
                self.read_policy
            )?;
        }
        if let Some(distribution) = &self.distribution {
            write!(f, "{}distribution: {}", delimiter.as_str(), distribution)?;
        }
        if !self.json_type_hint.is_empty() {
            write!(
                f,
                "{}json_type_hint: {}",
                delimiter.as_str(),
                self.json_type_hint
                    .iter()
                    .map(|(column, json_type)| format!("({column}: {json_type})"))
                    .join(", ")
            )?;
        }
        if !self.json_key_projections.is_empty() {
            write!(
                f,
                "{}json_key_projections: {:?}",
                delimiter.as_str(),
                self.json_key_projections.iter().collect::<BTreeMap<_, _>>()
            )?;
        }
        if !self.physical_type_hints.is_empty() {
            write!(
                f,
                "{}physical_type_hints: {:?}",
                delimiter.as_str(),
                self.physical_type_hints.iter().collect::<BTreeMap<_, _>>()
            )?;
        }
        write!(f, " }}")
    }
}

#[cfg(test)]
mod tests {
    use datafusion_expr::{Operator, binary_expr, col, lit};

    use super::*;

    #[test]
    fn test_scan_type_hints_are_independent() {
        let mut request = ScanRequest::default();
        let types = HashMap::from([("j".to_string(), JsonNativeType::String)]);
        assert!(request.set_json_type_hint(types.clone()));
        assert!(request.set_physical_type_hint("j".into(), ArrowDataType::Utf8));
        assert!(!request.set_json_type_hint(types));
        assert!(!request.set_physical_type_hint("j".into(), ArrowDataType::Utf8));

        assert!(request.set_physical_type_hint("k".into(), ArrowDataType::Utf8));
        assert!(request.set_physical_type_hint("j".into(), ArrowDataType::Utf8View));
        assert!(request.set_json_type_hint(HashMap::new()));
        assert_eq!(request.physical_type_hints["k"], ArrowDataType::Utf8);
        assert_eq!(request.physical_type_hints["j"], ArrowDataType::Utf8View);
    }

    #[test]
    fn test_display_scan_request() {
        let request = ScanRequest {
            ..Default::default()
        };
        assert_eq!(request.to_string(), "ScanRequest {  }");

        let request = ScanRequest {
            replica_requirement: ReplicaRequirement::Leader,
            ..Default::default()
        };
        assert_eq!(
            request.to_string(),
            "ScanRequest { replica_requirement: Leader }"
        );

        let projection = Some(vec![1, 2]);
        let request = ScanRequest {
            projection,
            filters: vec![
                binary_expr(col("i"), Operator::Gt, lit(1)),
                binary_expr(col("s"), Operator::Eq, lit("x")),
            ],
            limit: Some(10),
            ..Default::default()
        };
        assert_eq!(
            request.to_string(),
            r#"ScanRequest { projection: [1, 2], filters: [i > Int32(1), s = Utf8("x")], limit: 10 }"#
        );

        let request = ScanRequest {
            filters: vec![
                binary_expr(col("i"), Operator::Gt, lit(1)),
                binary_expr(col("s"), Operator::Eq, lit("x")),
            ],
            limit: Some(10),
            ..Default::default()
        };
        assert_eq!(
            request.to_string(),
            r#"ScanRequest { filters: [i > Int32(1), s = Utf8("x")], limit: 10 }"#
        );

        let projection = Some(vec![1, 2]);
        let request = ScanRequest {
            projection,
            limit: Some(10),
            ..Default::default()
        };
        assert_eq!(
            request.to_string(),
            "ScanRequest { projection: [1, 2], limit: 10 }"
        );

        let request = ScanRequest {
            series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
            snapshot_on_scan: true,
            exact_sequence_range: true,
            ..Default::default()
        };
        assert_eq!(
            request.to_string(),
            "ScanRequest { series_row_selector: LastRow { after_merge: true }, snapshot_on_scan: true, exact_sequence_range: true }"
        );

        assert_eq!(
            TimeSeriesRowSelector::LastRow { after_merge: false }.to_string(),
            "LastRow { after_merge: false }"
        );

        let request = ScanRequest {
            skip_sst_files: true,
            ..Default::default()
        };
        assert_eq!(request.to_string(), "ScanRequest { skip_sst_files: true }");

        let request = ScanRequest {
            read_policy: ScanReadPolicy::BulkOnce,
            ..Default::default()
        };
        assert_eq!(request.to_string(), "ScanRequest { read_policy: BulkOnce }");
    }
}
