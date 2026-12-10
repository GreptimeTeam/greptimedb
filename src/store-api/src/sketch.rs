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

//! SST-only statistics requests and region RPC conversion.

mod proto;

use async_trait::async_trait;
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use common_time::Timestamp;
use datatypes::value::Value;

use crate::storage::{ColumnId, FileId, IndexVersion, RegionId};

/// Maximum number of quantile operations in a request.
pub const MAX_QUANTILES: u32 = 256;
/// Maximum number of retained MG candidates per operation.
pub const MAX_FREQUENT_VALUES: u32 = 1024;
/// File sample limit for interactive SQL queries. Other callers may set their own limit.
pub const MAX_SAMPLE_FILES: u32 = 65_536;

/// Bounded, half-open event-time range. Endpoints retain their timestamp precision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SketchTimeRange {
    /// Inclusive start.
    pub start: Timestamp,
    /// Exclusive end.
    pub end: Timestamp,
}

/// Denominator used by a KLL operation. NULL never becomes a quantile candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RankPopulation {
    NonNull,
    AllRowsNullsFirst,
}

/// Statistics requested for each named column.
#[derive(Debug, Clone, PartialEq)]
pub enum SketchQuery {
    /// Estimates the number of distinct non-null values.
    DistinctCount,
    /// Finds a non-null value at a fraction in the inclusive range [0, 1].
    Quantile {
        fraction: f64,
        population: RankPopulation,
        with_rank_bounds: bool,
    },
    /// Bounds the occurrence count of a value, including NULL.
    Frequency { value: Value },
    /// Strict and inclusive rank of a non-null operand in the selected population.
    Rank {
        value: Value,
        population: RankPopulation,
    },
    /// Retained MG candidates in descending lower-count order, including a frequent NULL.
    FrequentValues { limit: u32 },
}

/// Uniform file sampling without replacement, before any index I/O. Given the same
/// candidates and seed, selection must not depend on the order of enumeration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SketchSamplingOptions {
    /// Positive maximum number of files; fewer candidates means all are selected.
    pub max_files: u32,
    /// Stable seed shared by coverage and value requests.
    pub seed: u64,
}

/// File sample identity and unscaled row diagnostics for the requested window.
#[derive(Debug, Clone, PartialEq)]
pub struct SketchSamplingInfo {
    pub candidate_files: u64,
    pub sampled_files: u64,
    /// Identifies the selected immutable index generations; does not retain a snapshot.
    pub fingerprint: u64,
    /// Sum of squared per-file weights. Each weight is the maximum represented rows
    /// across the requested operations on that file, or zero if none contribute.
    pub rows_squared_sum: f64,
    pub max_file_rows: u64,
}

/// Selects whole time buckets inside a half-open window. Every column and operation within
/// one call uses the same snapshot and the same file selection. A bucket inside the window
/// can still have missing files, reported separately in its coverage.
/// Readers reject endpoints not aligned to the configured event-time bucket width.
#[derive(Debug, Clone, PartialEq)]
pub struct SketchRequest {
    pub time_range: SketchTimeRange,
    /// Column names resolved against the selected Region schema.
    pub columns: Vec<String>,
    /// Operations applied to each selected column.
    pub queries: Vec<SketchQuery>,
    /// Absent means inspect all candidate files. Missing sampled files are never replaced.
    pub sampling: Option<SketchSamplingOptions>,
    /// Cumulative metadata and payload limit for the entire call. `None` uses the server
    /// limit; a caller may lower but never raise it. Exhaustion is an error, not a gap.
    pub max_read_bytes: Option<u64>,
}

impl SketchRequest {
    /// Validates algorithm-independent inputs before file selection or I/O.
    /// Implementations separately enforce resource limits and column/type compatibility.
    pub fn validate(&self) -> Result<(), BoxedError> {
        let reason = if self.time_range.start >= self.time_range.end {
            Some("sketch time range must have start before end")
        } else if self
            .sampling
            .is_some_and(|sampling| sampling.max_files == 0)
        {
            Some("sketch sample file limit must be positive")
        } else if self.columns.is_empty() {
            Some("sketch request must select at least one column")
        } else if self.queries.is_empty() {
            Some("sketch request must select at least one query")
        } else if self.columns.iter().any(String::is_empty) {
            Some("missing sketch column name")
        } else if self
            .queries
            .iter()
            .filter(|q| matches!(q, SketchQuery::Quantile { .. }))
            .count()
            > MAX_QUANTILES as usize
        {
            Some("too many sketch quantiles")
        } else {
            self.queries.iter().find_map(SketchQuery::invalid_reason)
        };
        match reason {
            Some(reason) => Err(BoxedError::new(PlainError::new(
                reason.to_string(),
                StatusCode::InvalidArguments,
            ))),
            None => Ok(()),
        }
    }
}

impl SketchQuery {
    fn invalid_reason(&self) -> Option<&'static str> {
        match self {
            Self::Rank { value, .. } if value.is_null() => Some("rank requires a non-null value"),
            Self::Rank { value, .. } | Self::Frequency { value }
                if matches!(value, Value::List(_) | Value::Struct(_) | Value::Json(_)) =>
            {
                Some("sketch operand must be a supported scalar")
            }
            Self::Quantile { fraction, .. } if !(0.0..=1.0).contains(fraction) => {
                Some("sketch quantile fraction must be finite and in [0, 1]")
            }
            Self::FrequentValues { limit } if !(1..=MAX_FREQUENT_VALUES).contains(limit) => {
                Some("sketch frequent value limit is outside supported range")
            }
            _ => None,
        }
    }
}

/// Coverage of one whole time bucket and one query across the selected physical files.
/// Whole means contained in the requested range, not that every file has statistics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SketchBucket {
    pub time_range: SketchTimeRange,
    /// Number of compatible physical indexes contributing to this nonempty bucket.
    pub covered_files: u64,
    /// Unavailable or incompatible files whose SST time ranges intersect this bucket.
    pub missing_files: u64,
    /// Rows represented by contributing sketches, including NULLs, without cross-file deduplication.
    pub represented_rows: u64,
}

/// Explicitly unavailable file statistics; unavailable files never count as empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SketchGapReason {
    /// The requested algorithm is not enabled for this column in the current Region schema.
    /// This takes precedence over missing persisted descriptors.
    NotConfigured,
    /// No descriptor exists for this column and algorithm.
    MissingIndex,
    /// The index has no time-bucket directory.
    LegacyFormat,
    /// The persisted scope does not match the current Region scope.
    ScopeMismatch,
    /// Type, encoding, algorithm parameters or bucket width cannot be combined.
    Incompatible,
}

/// File-level coverage gap intersecting the request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SketchGap {
    /// Region that owns the physical source file, which may differ from the queried Region.
    pub source_region_id: RegionId,
    pub file_id: FileId,
    /// Absent for an SST without an index generation.
    pub index_version: Option<IndexVersion>,
    /// Why this file cannot contribute to the requested operation.
    pub reason: SketchGapReason,
}

/// Fractions of the requested population strictly below and at or below a value.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RankBounds {
    pub below: f64,
    pub at_or_below: f64,
}

/// Inclusive count bounds for a retained candidate, not an exact frequency.
#[derive(Debug, Clone, PartialEq)]
pub struct FrequentValue {
    pub value: Value,
    pub lower_count: u64,
    pub upper_count: u64,
}

/// Results preserve the different error semantics of the algorithms.
#[derive(Debug, Clone, PartialEq)]
pub enum SketchValue {
    DistinctCount {
        /// Estimated distinct count, excluding NULLs.
        estimate: f64,
        /// Relative standard error as a fraction, not a maximum-error bound.
        relative_standard_error: f64,
    },
    Quantile {
        value: Value,
        rank_bounds: Option<RankBounds>,
        /// Optional strict boundary with the same strict rank as the candidate's inclusive rank.
        next_value: Option<Value>,
    },
    Rank {
        /// Fraction of the selected population strictly below the requested value.
        fraction: f64,
        /// Inclusive rank. Absent in legacy strict-only responses.
        fraction_le: Option<f64>,
    },
    Frequency {
        /// Inclusive lower bound on occurrences among represented rows.
        lower: u64,
        /// Inclusive upper bound on occurrences among represented rows.
        upper: u64,
    },
    FrequentValues {
        items: Vec<FrequentValue>,
    },
}

/// Coverage of the selected files, independent of whether sampling was requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SketchStatus {
    Ok,
    Empty,
    IncompleteCoverage,
    NotConfigured,
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SketchRowSource {
    OutputRows,
    /// At least one contribution represents pre-compaction input rows.
    InputRows,
}

/// File counts are distinct across the window, not sums of per-bucket counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SketchCoverage {
    pub status: SketchStatus,
    pub candidate_files: u64,
    pub sampled_files: u64,
    pub covered_files: u64,
    pub represented_rows: u64,
    /// Includes `Some(0)` when it is known there were no NULLs.
    pub null_rows: Option<u64>,
    pub row_source: Option<SketchRowSource>,
}

/// One column/query result. Partial coverage remains explicit even when a value exists.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnSketchResult {
    pub column_name: String,
    pub column_id: ColumnId,
    pub query: SketchQuery,
    /// Nonempty buckets wholly inside the requested range; `missing_files` may be nonzero.
    pub buckets: Vec<SketchBucket>,
    /// Unusable files intersecting the requested range; absence is not treated as zero rows.
    pub gaps: Vec<SketchGap>,
    /// Absent for stat-only requests or when no usable value is available.
    pub value: Option<SketchValue>,
    /// Absent in legacy responses; absence does not imply the window is covered.
    pub coverage: Option<SketchCoverage>,
}

/// SST-only response. Memtables and logical deduplication are not included.
#[derive(Debug, Clone, PartialEq)]
pub struct SketchResponse {
    /// One result per requested column and operation, in column order then query order.
    /// Repeated columns or operations are not coalesced in the response.
    pub results: Vec<ColumnSketchResult>,
    /// Present when sampling was requested; estimates and represented rows remain unscaled.
    pub sampling_info: Option<SketchSamplingInfo>,
}

/// Optional engine capability for reading persisted sketches. Each call takes its own snapshot.
#[async_trait]
pub trait SketchReader: Send + Sync {
    /// Inspects coverage without reading algorithm payloads. Missing sketches remain explicit gaps.
    async fn stat(
        &self,
        region_id: RegionId,
        request: SketchRequest,
    ) -> Result<SketchResponse, BoxedError>;

    /// Merges complete buckets and returns estimates with their coverage. Corrupt payloads are errors.
    async fn query(
        &self,
        region_id: RegionId,
        request: SketchRequest,
    ) -> Result<SketchResponse, BoxedError>;
}

#[cfg(test)]
mod tests {
    use common_error::ext::ErrorExt;

    use super::*;

    fn request() -> SketchRequest {
        SketchRequest {
            time_range: SketchTimeRange {
                start: Timestamp::new_microsecond(1001),
                end: Timestamp::new_microsecond(1002),
            },
            columns: vec!["value".to_string()],
            queries: vec![SketchQuery::DistinctCount],
            sampling: None,
            max_read_bytes: None,
        }
    }

    #[test]
    fn test_validate_sampling_limit() {
        for (max_files, valid) in [(0, false), (1, true), (100_000, true), (u32::MAX, true)] {
            let mut request = request();
            request.sampling = Some(SketchSamplingOptions {
                max_files,
                seed: 42,
            });
            assert_eq!(request.validate().is_ok(), valid, "{max_files}");
        }
    }

    #[test]
    fn test_validate_request() {
        let valid = request();
        assert!(valid.validate().is_ok());
        let mut empty_columns = valid.clone();
        empty_columns.columns.clear();
        let mut empty_queries = valid.clone();
        empty_queries.queries.clear();
        let mut empty_range = valid.clone();
        empty_range.time_range.end = empty_range.time_range.start;
        let mut reversed_range = valid.clone();
        reversed_range.time_range.end = Timestamp::new_nanosecond(1_000_999);
        for invalid in [empty_columns, empty_queries, empty_range, reversed_range] {
            assert_eq!(
                invalid.validate().unwrap_err().status_code(),
                StatusCode::InvalidArguments
            );
        }
        for fraction in [0.0, 0.5, 1.0] {
            let mut request = valid.clone();
            request.queries = vec![SketchQuery::Quantile {
                fraction,
                population: RankPopulation::NonNull,
                with_rank_bounds: false,
            }];
            assert!(request.validate().is_ok());
        }
        for fraction in [f64::NAN, f64::NEG_INFINITY, f64::INFINITY, -0.1, 1.1] {
            let mut request = valid.clone();
            request.queries = vec![SketchQuery::Quantile {
                fraction,
                population: RankPopulation::NonNull,
                with_rank_bounds: false,
            }];
            assert_eq!(
                request.validate().unwrap_err().status_code(),
                StatusCode::InvalidArguments
            );
        }
        let mut mixed_units = valid;
        mixed_units.time_range = SketchTimeRange {
            start: Timestamp::new_second(1),
            end: Timestamp::new_nanosecond(1_000_000_001),
        };
        assert!(mixed_units.validate().is_ok());
    }
}
