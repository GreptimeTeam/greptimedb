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

use api::v1::region as pb;
use common_error::ext::BoxedError;
use datatypes::value::Value;

use crate::sketch::invalid;
use crate::sketch::request::{SketchQuery, SketchTimeRange};
use crate::sketch::scalar::{decode_optional_value, decode_value, encode_value};
use crate::storage::{ColumnId, FileId, IndexVersion, RegionId};

/// File sample identity and unscaled row diagnostics for the requested window.
#[derive(Debug, Clone, PartialEq)]
pub struct SketchSamplingInfo {
    pub candidate_files: u64,
    pub sampled_files: u64,
    /// Identifies the selected immutable index generations; does not retain a snapshot.
    pub fingerprint: u64,
    /// Sum of squared per-file weights. Each weight is the maximum represented rows
    /// across the requested operations on that file, or zero if none contribute.
    /// On early return, row weights reflect only the operations examined; the file
    /// selection counts and fingerprint still identify the original sample.
    pub rows_squared_sum: f64,
    pub max_file_rows: u64,
}

/// Coverage of one whole time bucket for a column and sketch algorithm across selected files.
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
    /// Why this file cannot contribute to the group's sketch.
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
        /// Inclusive rank. Absent when the inclusive rank is unavailable.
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
        /// Lower bound on the largest value's share of all persisted rows in the window,
        /// including NULL. Zero if the reader cannot establish full, unsampled output-row coverage.
        dominant_lower_fraction: f64,
    },
}

/// Coverage of the selected files, independent of whether sampling was requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SketchStatus {
    /// All selected files are covered and represent at least one row in the window.
    Ok,
    /// All selected files are covered but represent no rows in the window.
    Empty,
    /// At least one selected file lacks usable statistics for the configured sketch.
    IncompleteCoverage,
    /// The requested sketch algorithm is not configured for this column.
    NotConfigured,
    /// No coverage status is available; this does not imply an empty window.
    Unavailable,
}

/// File counts are distinct across the window, not sums of per-bucket counts.
/// Incomplete results may stop at the first gap for this column and algorithm.
/// Contribution counts then describe only the files examined, not the whole window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SketchCoverage {
    pub status: SketchStatus,
    pub candidate_files: u64,
    pub sampled_files: u64,
    pub covered_files: u64,
    pub represented_rows: u64,
    /// Includes `Some(0)` when it is known there were no NULLs.
    pub null_rows: Option<u64>,
}

/// Column identity and coverage shared by operations on the same physical sketch.
#[derive(Debug, Clone, PartialEq)]
pub struct SketchResultGroup {
    /// Column name in the region schema.
    pub column_name: String,
    /// Physical column ID in the region schema.
    pub column_id: ColumnId,
    /// Nonempty buckets wholly inside the requested range; `missing_files` may be nonzero.
    /// On incomplete coverage these diagnostics need not include later files.
    pub buckets: Vec<SketchBucket>,
    /// Unusable files intersecting the requested range; absence is not treated as zero rows.
    pub gaps: Vec<SketchGap>,
    /// Absent coverage does not imply the window is covered.
    pub coverage: Option<SketchCoverage>,
}

/// Estimate for one requested operation.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnSketchResult {
    /// Index into this response's [`SketchResponse::groups`] for the query's column and algorithm.
    pub group_index: u32,
    pub query: SketchQuery,
    /// Absent when no usable estimate exists.
    pub value: Option<SketchValue>,
}

/// SST-only response. Memtables and logical deduplication are not included.
#[derive(Debug, Clone, PartialEq)]
pub struct SketchResponse {
    /// Coverage shared by results for the same column and algorithm. Different algorithms use separate groups.
    pub groups: Vec<SketchResultGroup>,
    /// One result per requested item, in the original order, including duplicates.
    pub results: Vec<ColumnSketchResult>,
    /// Present when sampling was requested; estimates and represented rows remain unscaled.
    pub sampling_info: Option<SketchSamplingInfo>,
}

impl TryFrom<SketchValue> for pb::SketchValue {
    type Error = BoxedError;

    fn try_from(value: SketchValue) -> Result<Self, Self::Error> {
        use pb::sketch_value::Value;
        Ok(Self {
            value: Some(match value {
                SketchValue::DistinctCount {
                    estimate,
                    relative_standard_error,
                } => Value::DistinctCount(pb::SketchDistinctCount {
                    estimate,
                    relative_standard_error,
                }),
                SketchValue::Quantile {
                    value,
                    rank_bounds,
                    next_value,
                } => {
                    let (value, typed_value) = encode_value(value)?;
                    let (next_value, typed_next_value) = next_value
                        .map(encode_value)
                        .transpose()?
                        .unwrap_or_default();
                    Value::Quantile(pb::SketchQuantile {
                        value,
                        typed_value,
                        next_value,
                        typed_next_value,
                        rank_bounds: rank_bounds.map(|b| pb::SketchRankBounds {
                            below: b.below,
                            at_or_below: b.at_or_below,
                        }),
                    })
                }
                SketchValue::Frequency { lower, upper } => {
                    Value::Frequency(pb::SketchFrequency { lower, upper })
                }
                SketchValue::Rank {
                    fraction,
                    fraction_le,
                } => Value::Rank(pb::SketchRank {
                    fraction,
                    fraction_le,
                }),
                SketchValue::FrequentValues {
                    items,
                    dominant_lower_fraction,
                } => Value::FrequentValues(pb::SketchFrequentValues {
                    dominant_lower_fraction,
                    items: items
                        .into_iter()
                        .map(|i| {
                            let (value, typed_value) = encode_value(i.value)?;
                            Ok(pb::SketchFrequentValue {
                                value,
                                typed_value,
                                lower_count: i.lower_count,
                                upper_count: i.upper_count,
                            })
                        })
                        .collect::<Result<_, BoxedError>>()?,
                }),
            }),
        })
    }
}

impl TryFrom<pb::SketchValue> for SketchValue {
    type Error = BoxedError;

    fn try_from(value: pb::SketchValue) -> Result<Self, Self::Error> {
        use pb::sketch_value::Value;
        Ok(
            match value
                .value
                .ok_or_else(|| invalid("missing sketch result value"))?
            {
                Value::DistinctCount(value) => {
                    if !value.estimate.is_finite()
                        || value.estimate < 0.0
                        || !value.relative_standard_error.is_finite()
                        || value.relative_standard_error < 0.0
                    {
                        return Err(invalid("invalid distinct count result"));
                    }
                    Self::DistinctCount {
                        estimate: value.estimate,
                        relative_standard_error: value.relative_standard_error,
                    }
                }
                Value::Quantile(q) => {
                    let rank_bounds = q
                        .rank_bounds
                        .map(|b| -> Result<_, BoxedError> {
                            check_ranks(b.below, Some(b.at_or_below))?;
                            Ok(RankBounds {
                                below: b.below,
                                at_or_below: b.at_or_below,
                            })
                        })
                        .transpose()?;
                    let next_value = decode_optional_value(q.next_value, q.typed_next_value)?;
                    let value = decode_value(q.value, q.typed_value)?;
                    if value.is_null()
                        || next_value.as_ref().is_some_and(|next| {
                            rank_bounds.is_none() || !is_quantile_successor(&value, next)
                        })
                    {
                        return Err(invalid("invalid sketch quantile boundary"));
                    }
                    Self::Quantile {
                        value,
                        rank_bounds,
                        next_value,
                    }
                }
                Value::Frequency(value) => {
                    if value.lower > value.upper {
                        return Err(invalid("invalid frequency bounds"));
                    }
                    Self::Frequency {
                        lower: value.lower,
                        upper: value.upper,
                    }
                }
                Value::Rank(value) => {
                    check_ranks(value.fraction, value.fraction_le)?;
                    Self::Rank {
                        fraction: value.fraction,
                        fraction_le: value.fraction_le,
                    }
                }
                Value::FrequentValues(v) => {
                    if !(0.0..=1.0).contains(&v.dominant_lower_fraction) {
                        return Err(invalid("invalid dominant lower fraction"));
                    }
                    Self::FrequentValues {
                        dominant_lower_fraction: v.dominant_lower_fraction,
                        items: v
                            .items
                            .into_iter()
                            .map(|i| {
                                if i.lower_count > i.upper_count {
                                    return Err(invalid("invalid frequent candidate bounds"));
                                }
                                Ok(FrequentValue {
                                    value: decode_value(i.value, i.typed_value)?,
                                    lower_count: i.lower_count,
                                    upper_count: i.upper_count,
                                })
                            })
                            .collect::<Result<_, BoxedError>>()?,
                    }
                }
            },
        )
    }
}

fn is_quantile_successor(value: &Value, next: &Value) -> bool {
    match (value, next) {
        // Decimal128 compares only decimals of the same precision and scale.
        (Value::Decimal128(value), Value::Decimal128(next)) => next > value,
        _ => next.data_type() == value.data_type() && next > value,
    }
}

fn check_ranks(below: f64, at_or_below: Option<f64>) -> Result<(), BoxedError> {
    if !(0.0..=1.0).contains(&below) || at_or_below.is_some_and(|p| !(below..=1.0).contains(&p)) {
        return Err(invalid("invalid sketch ranks"));
    }
    Ok(())
}

impl TryFrom<SketchResultGroup> for pb::SketchResultGroup {
    type Error = BoxedError;

    fn try_from(group: SketchResultGroup) -> Result<Self, Self::Error> {
        let buckets = group
            .buckets
            .into_iter()
            .map(|bucket| {
                Ok(pb::SketchBucket {
                    time_range: Some(bucket.time_range.try_into()?),
                    covered_files: bucket.covered_files,
                    missing_files: bucket.missing_files,
                    represented_rows: bucket.represented_rows,
                })
            })
            .collect::<Result<_, BoxedError>>()?;
        let gaps = group
            .gaps
            .into_iter()
            .map(|gap| pb::SketchGap {
                source_region_id: gap.source_region_id.as_u64(),
                file_id: gap.file_id.as_bytes().to_vec(),
                index_version: gap.index_version,
                reason: match gap.reason {
                    SketchGapReason::NotConfigured => pb::SketchGapReason::NotConfigured as i32,
                    SketchGapReason::MissingIndex => pb::SketchGapReason::MissingIndex as i32,
                    SketchGapReason::LegacyFormat => pb::SketchGapReason::LegacyFormat as i32,
                    SketchGapReason::ScopeMismatch => pb::SketchGapReason::ScopeMismatch as i32,
                    SketchGapReason::Incompatible => pb::SketchGapReason::Incompatible as i32,
                },
            })
            .collect();
        Ok(Self {
            column_name: group.column_name,
            column_id: group.column_id,
            buckets,
            gaps,
            coverage: group.coverage.map(Into::into),
        })
    }
}

impl TryFrom<SketchResponse> for pb::SketchResponse {
    type Error = BoxedError;

    fn try_from(response: SketchResponse) -> Result<Self, Self::Error> {
        let groups = response
            .groups
            .into_iter()
            .map(TryInto::try_into)
            .collect::<Result<Vec<_>, _>>()?;
        let results = response
            .results
            .into_iter()
            .map(|result| {
                if result.group_index as usize >= groups.len() {
                    return Err(invalid("sketch result group index out of bounds"));
                }
                Ok(pb::ColumnSketchResult {
                    group_index: result.group_index,
                    query: Some(result.query.try_into()?),
                    value: result.value.map(TryInto::try_into).transpose()?,
                })
            })
            .collect::<Result<Vec<_>, BoxedError>>()?;
        Ok(Self {
            groups,
            results,
            sampling_info: response
                .sampling_info
                .map(|sampling_info| pb::SketchSamplingInfo {
                    candidate_files: sampling_info.candidate_files,
                    sampled_files: sampling_info.sampled_files,
                    fingerprint: sampling_info.fingerprint,
                    rows_squared_sum: sampling_info.rows_squared_sum,
                    max_file_rows: sampling_info.max_file_rows,
                }),
        })
    }
}

impl TryFrom<pb::SketchResultGroup> for SketchResultGroup {
    type Error = BoxedError;

    fn try_from(group: pb::SketchResultGroup) -> Result<Self, Self::Error> {
        let buckets = group
            .buckets
            .into_iter()
            .map(|bucket| {
                Ok(SketchBucket {
                    time_range: bucket
                        .time_range
                        .ok_or_else(|| invalid("missing bucket range"))?
                        .try_into()?,
                    covered_files: bucket.covered_files,
                    missing_files: bucket.missing_files,
                    represented_rows: bucket.represented_rows,
                })
            })
            .collect::<Result<_, BoxedError>>()?;
        let gaps = group
            .gaps
            .into_iter()
            .map(|gap| {
                let reason = match pb::SketchGapReason::try_from(gap.reason)
                    .map_err(|_| invalid("unknown gap reason"))?
                {
                    pb::SketchGapReason::NotConfigured => SketchGapReason::NotConfigured,
                    pb::SketchGapReason::MissingIndex => SketchGapReason::MissingIndex,
                    pb::SketchGapReason::LegacyFormat => SketchGapReason::LegacyFormat,
                    pb::SketchGapReason::ScopeMismatch => SketchGapReason::ScopeMismatch,
                    pb::SketchGapReason::Incompatible => SketchGapReason::Incompatible,
                };
                Ok(SketchGap {
                    source_region_id: RegionId::from_u64(gap.source_region_id),
                    file_id: FileId::from_bytes(
                        gap.file_id
                            .try_into()
                            .map_err(|_| invalid("file UUID must be 16 bytes"))?,
                    ),
                    index_version: gap.index_version,
                    reason,
                })
            })
            .collect::<Result<_, BoxedError>>()?;
        Ok(Self {
            column_name: group.column_name,
            column_id: group.column_id,
            buckets,
            gaps,
            coverage: group.coverage.map(TryInto::try_into).transpose()?,
        })
    }
}

impl TryFrom<pb::SketchResponse> for SketchResponse {
    type Error = BoxedError;

    fn try_from(response: pb::SketchResponse) -> Result<Self, Self::Error> {
        let groups = response
            .groups
            .into_iter()
            .map(TryInto::try_into)
            .collect::<Result<Vec<_>, _>>()?;
        let results = response
            .results
            .into_iter()
            .map(|result| {
                if result.group_index as usize >= groups.len() {
                    return Err(invalid("sketch result group index out of bounds"));
                }
                Ok(ColumnSketchResult {
                    group_index: result.group_index,
                    query: result
                        .query
                        .ok_or_else(|| invalid("missing result query"))?
                        .try_into()?,
                    value: result.value.map(TryInto::try_into).transpose()?,
                })
            })
            .collect::<Result<_, BoxedError>>()?;
        let sampling_info = response
            .sampling_info
            .map(|sampling_info| {
                if sampling_info.sampled_files > sampling_info.candidate_files
                    || (sampling_info.candidate_files > 0 && sampling_info.sampled_files == 0)
                    || !sampling_info.rows_squared_sum.is_finite()
                    || sampling_info.rows_squared_sum < 0.0
                {
                    return Err(invalid("invalid sketch file sample diagnostics"));
                }
                Ok(SketchSamplingInfo {
                    candidate_files: sampling_info.candidate_files,
                    sampled_files: sampling_info.sampled_files,
                    fingerprint: sampling_info.fingerprint,
                    rows_squared_sum: sampling_info.rows_squared_sum,
                    max_file_rows: sampling_info.max_file_rows,
                })
            })
            .transpose()?;
        Ok(Self {
            groups,
            results,
            sampling_info,
        })
    }
}

impl From<SketchCoverage> for pb::SketchCoverage {
    fn from(c: SketchCoverage) -> Self {
        let status = match c.status {
            SketchStatus::Ok => pb::SketchStatus::Ok,
            SketchStatus::Empty => pb::SketchStatus::Empty,
            SketchStatus::IncompleteCoverage => pb::SketchStatus::IncompleteCoverage,
            SketchStatus::NotConfigured => pb::SketchStatus::NotConfigured,
            SketchStatus::Unavailable => pb::SketchStatus::Unavailable,
        };
        Self {
            status: status as i32,
            candidate_files: c.candidate_files,
            sampled_files: c.sampled_files,
            covered_files: c.covered_files,
            represented_rows: c.represented_rows,
            null_rows: c.null_rows,
        }
    }
}

impl TryFrom<pb::SketchCoverage> for SketchCoverage {
    type Error = BoxedError;
    fn try_from(c: pb::SketchCoverage) -> Result<Self, Self::Error> {
        let status = match pb::SketchStatus::try_from(c.status)
            .map_err(|_| invalid("unknown sketch coverage status"))?
        {
            pb::SketchStatus::Ok => SketchStatus::Ok,
            pb::SketchStatus::Empty => SketchStatus::Empty,
            pb::SketchStatus::IncompleteCoverage => SketchStatus::IncompleteCoverage,
            pb::SketchStatus::NotConfigured => SketchStatus::NotConfigured,
            pb::SketchStatus::Unavailable => SketchStatus::Unavailable,
        };
        if c.sampled_files > c.candidate_files
            || c.covered_files > c.sampled_files
            || c.null_rows.is_some_and(|n| n > c.represented_rows)
        {
            return Err(invalid("invalid sketch coverage counts"));
        }
        Ok(Self {
            status,
            candidate_files: c.candidate_files,
            sampled_files: c.sampled_files,
            covered_files: c.covered_files,
            represented_rows: c.represented_rows,
            null_rows: c.null_rows,
        })
    }
}

#[cfg(test)]
mod tests {
    use common_time::Timestamp;

    use super::*;
    use crate::sketch::{RankPopulation, RankTransform};

    fn response() -> SketchResponse {
        SketchResponse {
            sampling_info: Some(SketchSamplingInfo {
                candidate_files: 1000,
                sampled_files: 512,
                fingerprint: 42,
                rows_squared_sum: 512.0,
                max_file_rows: 1,
            }),
            groups: vec![SketchResultGroup {
                column_name: "__table_id".to_string(),
                column_id: 3,
                buckets: vec![SketchBucket {
                    time_range: SketchTimeRange {
                        start: Timestamp::new_nanosecond(1001),
                        end: Timestamp::new_nanosecond(2003),
                    },
                    covered_files: 2,
                    missing_files: 1,
                    represented_rows: 102400,
                }],
                gaps: vec![SketchGap {
                    source_region_id: RegionId::new(42, 7),
                    file_id: FileId::from_bytes([17; 16]),
                    index_version: None,
                    reason: SketchGapReason::MissingIndex,
                }],
                coverage: Some(SketchCoverage {
                    status: SketchStatus::IncompleteCoverage,
                    candidate_files: 1000,
                    sampled_files: 512,
                    covered_files: 511,
                    represented_rows: 102400,
                    null_rows: Some(0),
                }),
            }],
            results: vec![ColumnSketchResult {
                group_index: 0,
                query: SketchQuery::Rank {
                    transform: RankTransform::Identity,
                    value: Value::UInt32(42),
                    population: RankPopulation::AllRowsNullsFirst,
                },
                value: Some(SketchValue::Rank {
                    fraction: 0.5,
                    fraction_le: Some(0.9),
                }),
            }],
        }
    }

    #[test]
    fn test_response_roundtrip() {
        for reason in [
            SketchGapReason::NotConfigured,
            SketchGapReason::MissingIndex,
            SketchGapReason::LegacyFormat,
            SketchGapReason::ScopeMismatch,
            SketchGapReason::Incompatible,
        ] {
            let mut expected = response();
            expected.groups[0].gaps[0].reason = reason;
            let wire = pb::SketchResponse::try_from(expected.clone()).unwrap();
            assert_eq!(wire.groups[0].gaps[0].file_id, vec![17; 16]);
            assert_eq!(SketchResponse::try_from(wire).unwrap(), expected);
        }
        let mut expected = response();
        let mut unavailable_group = expected.groups[0].clone();
        unavailable_group.column_name = "other".to_string();
        unavailable_group.column_id = 4;
        unavailable_group.coverage = None;
        expected.groups.push(unavailable_group);
        expected.results.push(ColumnSketchResult {
            group_index: 1,
            query: SketchQuery::DistinctCount,
            value: None,
        });
        expected.results.push(expected.results[0].clone());
        let wire = pb::SketchResponse::try_from(expected.clone()).unwrap();
        assert_eq!(SketchResponse::try_from(wire).unwrap(), expected);
    }

    #[test]
    fn two_quantiles_share_one_coverage_group() {
        let mut expected = response();
        expected.results = [(0.5, 10), (0.9, 40)]
            .into_iter()
            .map(|(fraction, value)| ColumnSketchResult {
                group_index: 0,
                query: SketchQuery::Quantile {
                    fraction,
                    population: RankPopulation::NonNull,
                    with_rank_bounds: false,
                },
                value: Some(SketchValue::Quantile {
                    value: Value::UInt32(value),
                    rank_bounds: None,
                    next_value: None,
                }),
            })
            .collect();
        let wire = pb::SketchResponse::try_from(expected.clone()).unwrap();
        assert_eq!(wire.groups.len(), 1);
        assert_eq!(wire.results.len(), 2);
        assert!(wire.results.iter().all(|result| result.group_index == 0));
        assert_eq!(SketchResponse::try_from(wire).unwrap(), expected);
    }

    #[test]
    fn test_response_rejects_invalid_identity_and_missing_fields() {
        let valid = pb::SketchResponse::try_from(response()).unwrap();
        for length in [0, 15, 17] {
            let mut invalid = valid.clone();
            invalid.groups[0].gaps[0].file_id = vec![17; length];
            assert!(SketchResponse::try_from(invalid).is_err());
        }
        let mut invalid_reason = valid.clone();
        invalid_reason.groups[0].gaps[0].reason = 999;
        assert!(SketchResponse::try_from(invalid_reason).is_err());
        let mut invalid_status = valid.clone();
        invalid_status.groups[0].coverage.as_mut().unwrap().status = 999;
        assert!(SketchResponse::try_from(invalid_status).is_err());
        let mut missing_query = valid.clone();
        missing_query.results[0].query = None;
        assert!(SketchResponse::try_from(missing_query).is_err());
        let mut bad_index = valid.clone();
        bad_index.results[0].group_index = 1;
        assert!(SketchResponse::try_from(bad_index).is_err());
        let mut missing_group = valid.clone();
        missing_group.groups.clear();
        assert!(SketchResponse::try_from(missing_group).is_err());
        let mut missing_range = valid;
        missing_range.groups[0].buckets[0].time_range = None;
        assert!(SketchResponse::try_from(missing_range).is_err());
    }

    #[test]
    fn omitted_status_and_gap_reason_decode_conservatively() {
        let mut wire = pb::SketchResponse::try_from(response()).unwrap();
        wire.groups[0].coverage = Some(pb::SketchCoverage::default());
        wire.groups[0].gaps[0].reason = 0;
        let group = SketchResponse::try_from(wire)
            .unwrap()
            .groups
            .pop()
            .unwrap();
        assert_eq!(group.coverage.unwrap().status, SketchStatus::Unavailable);
        assert_eq!(group.gaps[0].reason, SketchGapReason::MissingIndex);
    }

    #[test]
    fn test_decimal_quantile_successor() {
        let quantile = |next: i128| SketchValue::Quantile {
            value: Value::Decimal128((-2_i128).into()),
            rank_bounds: Some(RankBounds {
                below: 0.25,
                at_or_below: 0.5,
            }),
            next_value: Some(Value::Decimal128(next.into())),
        };
        let ascending = quantile(-1);
        let wire = pb::SketchValue::try_from(ascending.clone()).unwrap();
        assert_eq!(SketchValue::try_from(wire).unwrap(), ascending);
        for next in [-3, -2] {
            let wire = pb::SketchValue::try_from(quantile(next)).unwrap();
            assert!(SketchValue::try_from(wire).is_err());
        }
    }

    #[test]
    fn test_result_values_roundtrip_and_invalid_values() {
        for value in [
            SketchValue::DistinctCount {
                estimate: 42.5,
                relative_standard_error: 0.0325,
            },
            SketchValue::Quantile {
                value: Value::UInt32(42),
                rank_bounds: Some(RankBounds {
                    below: 0.0,
                    at_or_below: 0.9,
                }),
                next_value: Some(Value::UInt32(43)),
            },
            SketchValue::Frequency {
                lower: 40,
                upper: 45,
            },
            SketchValue::Rank {
                fraction: 0.5,
                fraction_le: None,
            },
            SketchValue::FrequentValues {
                dominant_lower_fraction: 0.9,
                items: vec![FrequentValue {
                    value: Value::Null,
                    lower_count: 90,
                    upper_count: 95,
                }],
            },
        ] {
            assert_eq!(
                SketchValue::try_from(pb::SketchValue::try_from(value.clone()).unwrap()).unwrap(),
                value
            );
        }
        for value in [
            SketchValue::DistinctCount {
                estimate: -1.0,
                relative_standard_error: 0.03,
            },
            SketchValue::DistinctCount {
                estimate: f64::NAN,
                relative_standard_error: 0.03,
            },
            SketchValue::DistinctCount {
                estimate: 42.0,
                relative_standard_error: f64::INFINITY,
            },
            SketchValue::DistinctCount {
                estimate: 42.0,
                relative_standard_error: -0.01,
            },
            SketchValue::Frequency {
                lower: 45,
                upper: 40,
            },
            SketchValue::FrequentValues {
                items: vec![],
                dominant_lower_fraction: f64::NAN,
            },
            SketchValue::Rank {
                fraction: 0.8,
                fraction_le: Some(0.4),
            },
            SketchValue::Rank {
                fraction: 1.01,
                fraction_le: None,
            },
            SketchValue::Rank {
                fraction: f64::NAN,
                fraction_le: None,
            },
        ] {
            let mut invalid = pb::SketchResponse::try_from(response()).unwrap();
            invalid.results[0].value = Some(value.try_into().unwrap());
            assert!(SketchResponse::try_from(invalid).is_err());
        }
        assert!(SketchValue::try_from(pb::SketchValue::default()).is_err());
        assert!(
            SketchValue::try_from(pb::SketchValue {
                value: Some(pb::sketch_value::Value::Quantile(pb::SketchQuantile {
                    ..Default::default()
                })),
            })
            .is_err()
        );
    }
}
