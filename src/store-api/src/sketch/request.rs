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

use api::helper;
use api::v1::{self, region as pb};
use common_error::ext::BoxedError;
use common_time::Timestamp;
use common_time::range::TimestampRange;
use datatypes::value::Value;

use crate::sketch::invalid;
use crate::sketch::scalar::{decode_value, encode_value};
use crate::storage::RegionId;

/// Maximum number of quantile operations in a full-coverage request.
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

impl TryFrom<SketchTimeRange> for TimestampRange {
    type Error = BoxedError;

    fn try_from(range: SketchTimeRange) -> Result<Self, Self::Error> {
        Self::new(range.start, range.end)
            .filter(|range| !range.is_empty())
            .ok_or_else(|| invalid("sketch time range must have start before end"))
    }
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
    /// Stable seed for selecting files.
    pub seed: u64,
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
    /// Absent means select all candidate files. Missing sampled files are never replaced.
    pub sampling: Option<SketchSamplingOptions>,
    /// Allows an unsampled rank/quantile request for one column to stop at its first gap.
    /// On early return every operation reports the gap without an estimate. Coverage counts
    /// describe only the examined prefix, including the gap. The default (`false`) reports
    /// coverage across the entire file selection. Early-stop reads omit per-bucket diagnostics
    /// and evaluate all split candidates on one snapshot, without the ordinary [`MAX_QUANTILES`] cap.
    pub stop_on_first_gap: bool,
}

impl SketchRequest {
    /// Validates algorithm-independent inputs before file selection or I/O.
    /// Implementations separately enforce resource limits and column/type compatibility.
    pub fn validate(&self) -> Result<(), BoxedError> {
        TimestampRange::try_from(self.time_range)?;
        let reason = if self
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
        } else if self.stop_on_first_gap
            && (self.sampling.is_some()
                || self.columns.len() != 1
                || !self
                    .queries
                    .iter()
                    .all(|q| matches!(q, SketchQuery::Rank { .. } | SketchQuery::Quantile { .. })))
        {
            Some("stop_on_first_gap requires an unsampled rank/quantile request for one column")
        } else if !self.stop_on_first_gap
            && self
                .queries
                .iter()
                .filter(|q| matches!(q, SketchQuery::Quantile { .. }))
                .nth(MAX_QUANTILES as usize)
                .is_some()
        {
            Some("too many sketch quantiles")
        } else {
            self.queries.iter().find_map(SketchQuery::invalid_reason)
        };
        match reason {
            Some(reason) => Err(invalid(reason)),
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

impl TryFrom<pb::SketchTimeRange> for SketchTimeRange {
    type Error = BoxedError;

    fn try_from(range: pb::SketchTimeRange) -> Result<Self, Self::Error> {
        let unit =
            v1::TimeUnit::try_from(range.time_unit).map_err(|_| invalid("unknown time unit"))?;
        let unit = helper::from_pb_time_unit(unit);
        let range = Self {
            start: Timestamp::new(range.start, unit),
            end: Timestamp::new(range.end, unit),
        };
        TimestampRange::try_from(range)?;
        Ok(range)
    }
}

impl TryFrom<SketchTimeRange> for pb::SketchTimeRange {
    type Error = BoxedError;

    fn try_from(range: SketchTimeRange) -> Result<Self, Self::Error> {
        let start_unit = range.start.unit();
        let end_unit = range.end.unit();
        let unit = if start_unit.factor() <= end_unit.factor() {
            start_unit
        } else {
            end_unit
        };
        let start = range
            .start
            .convert_to(unit)
            .ok_or_else(|| invalid("start timestamp overflows wire unit"))?;
        let end = range
            .end
            .convert_to(unit)
            .ok_or_else(|| invalid("end timestamp overflows wire unit"))?;
        TimestampRange::try_from(range)?;
        Ok(Self {
            start: start.value(),
            end: end.value(),
            time_unit: helper::to_pb_time_unit(unit) as i32,
        })
    }
}

impl TryFrom<pb::SketchQuery> for SketchQuery {
    type Error = BoxedError;

    fn try_from(query: pb::SketchQuery) -> Result<Self, Self::Error> {
        use pb::sketch_query::Query;
        let query = match query
            .query
            .ok_or_else(|| invalid("missing sketch operation"))?
        {
            Query::DistinctCount(_) => Self::DistinctCount,
            Query::Quantile(q) => Self::Quantile {
                fraction: q.fraction,
                population: population(q.population)?,
                with_rank_bounds: q.with_rank_bounds,
            },
            Query::Frequency(q) => Self::Frequency {
                value: decode_value(q.value, q.typed_value)?,
            },
            Query::Rank(q) => Self::Rank {
                value: decode_value(q.value, q.typed_value)?,
                population: population(q.population)?,
            },
            Query::FrequentValues(q) => Self::FrequentValues { limit: q.limit },
        };
        if let Some(reason) = query.invalid_reason() {
            return Err(invalid(reason));
        }
        Ok(query)
    }
}

fn population(value: i32) -> Result<RankPopulation, BoxedError> {
    Ok(
        match pb::RankPopulation::try_from(value).map_err(|_| invalid("unknown rank population"))? {
            pb::RankPopulation::NonNull => RankPopulation::NonNull,
            pb::RankPopulation::AllRowsNullsFirst => RankPopulation::AllRowsNullsFirst,
        },
    )
}

impl From<RankPopulation> for pb::RankPopulation {
    fn from(value: RankPopulation) -> Self {
        match value {
            RankPopulation::NonNull => Self::NonNull,
            RankPopulation::AllRowsNullsFirst => Self::AllRowsNullsFirst,
        }
    }
}

impl TryFrom<SketchQuery> for pb::SketchQuery {
    type Error = BoxedError;

    fn try_from(query: SketchQuery) -> Result<Self, Self::Error> {
        use pb::sketch_query::Query;
        let query = match query {
            SketchQuery::DistinctCount => Query::DistinctCount(pb::SketchDistinctCountQuery {}),
            SketchQuery::Quantile {
                fraction,
                population,
                with_rank_bounds,
            } => Query::Quantile(pb::SketchQuantileQuery {
                fraction,
                population: pb::RankPopulation::from(population) as i32,
                with_rank_bounds,
            }),
            SketchQuery::Frequency { value } => {
                let (value, typed_value) = encode_value(value)?;
                Query::Frequency(pb::SketchFrequencyQuery { value, typed_value })
            }
            SketchQuery::Rank { value, population } => {
                let (value, typed_value) = encode_value(value)?;
                Query::Rank(pb::SketchRankQuery {
                    value,
                    typed_value,
                    population: pb::RankPopulation::from(population) as i32,
                })
            }
            SketchQuery::FrequentValues { limit } => {
                Query::FrequentValues(pb::SketchFrequentValuesQuery { limit })
            }
        };
        Ok(Self { query: Some(query) })
    }
}

impl TryFrom<pb::SketchRequest> for SketchRequest {
    type Error = BoxedError;

    fn try_from(request: pb::SketchRequest) -> Result<Self, Self::Error> {
        let request = Self {
            time_range: request
                .time_range
                .ok_or_else(|| invalid("missing sketch time range"))?
                .try_into()?,
            sampling: request.sampling.map(|sampling| SketchSamplingOptions {
                max_files: sampling.max_files,
                seed: sampling.seed,
            }),
            stop_on_first_gap: request.stop_on_first_gap,
            columns: request.columns,
            queries: request
                .queries
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        };
        request.validate()?;
        Ok(request)
    }
}

impl SketchRequest {
    /// Converts a validated request to the wire representation for a region.
    pub fn into_proto(self, region_id: RegionId) -> Result<pb::SketchRequest, BoxedError> {
        self.validate()?;
        Ok(pb::SketchRequest {
            region_id: region_id.as_u64(),
            time_range: Some(self.time_range.try_into()?),
            sampling: self.sampling.map(|sampling| pb::SketchSamplingOptions {
                max_files: sampling.max_files,
                seed: sampling.seed,
            }),
            stop_on_first_gap: self.stop_on_first_gap,
            columns: self.columns,
            queries: self
                .queries
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;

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
            stop_on_first_gap: false,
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
    fn stop_on_first_gap_requires_shared_coverage() {
        let mut request = request();
        request.stop_on_first_gap = true;
        request.queries = vec![
            SketchQuery::Quantile {
                fraction: 0.5,
                population: RankPopulation::NonNull,
                with_rank_bounds: true,
            },
            SketchQuery::Rank {
                value: Value::UInt32(42),
                population: RankPopulation::NonNull,
            },
        ];
        let wire = request.clone().into_proto(RegionId::new(1, 1)).unwrap();
        assert_eq!(SketchRequest::try_from(wire).unwrap(), request);

        request.sampling = Some(SketchSamplingOptions {
            max_files: 1,
            seed: 42,
        });
        assert!(request.validate().is_err());
        request.sampling = None;
        request.columns.push("other".to_string());
        assert!(request.validate().is_err());
        request.columns.pop();
        request.queries.push(SketchQuery::DistinctCount);
        assert!(request.validate().is_err());
    }

    #[test]
    fn full_coverage_quantile_limit() {
        let mut request = request();
        let quantile = SketchQuery::Quantile {
            fraction: 0.5,
            population: RankPopulation::NonNull,
            with_rank_bounds: false,
        };
        request.queries = vec![quantile.clone(); 256];
        assert!(request.validate().is_ok());
        request.queries.push(quantile);
        assert_eq!(
            request.validate().unwrap_err().status_code(),
            StatusCode::InvalidArguments
        );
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

    #[test]
    fn timestamp_precision_and_invalid_units() {
        let range = SketchTimeRange {
            start: Timestamp::new_microsecond(1001),
            end: Timestamp::new_nanosecond(1_001_001),
        };
        let wire = pb::SketchTimeRange::try_from(range).unwrap();
        assert_eq!(
            (wire.start, wire.end, wire.time_unit),
            (1_001_000, 1_001_001, v1::TimeUnit::Nanosecond as i32)
        );
        assert_eq!(SketchTimeRange::try_from(wire).unwrap(), range);
        assert!(
            SketchTimeRange::try_from(pb::SketchTimeRange {
                start: 1,
                end: 2,
                time_unit: 999
            })
            .is_err()
        );
    }

    #[test]
    fn query_roundtrip_and_invalid_arguments() {
        for query in [
            SketchQuery::DistinctCount,
            SketchQuery::Quantile {
                fraction: 0.5,
                population: RankPopulation::NonNull,
                with_rank_bounds: false,
            },
            SketchQuery::Frequency {
                value: Value::UInt32(42),
            },
            SketchQuery::Rank {
                value: Value::UInt32(42),
                population: RankPopulation::AllRowsNullsFirst,
            },
            SketchQuery::FrequentValues { limit: 10 },
        ] {
            assert_eq!(
                SketchQuery::try_from(pb::SketchQuery::try_from(query.clone()).unwrap()).unwrap(),
                query
            );
        }
        assert!(SketchQuery::try_from(pb::SketchQuery::default()).is_err());
        assert!(
            SketchQuery::try_from(
                pb::SketchQuery::try_from(SketchQuery::Quantile {
                    fraction: f64::NAN,
                    population: RankPopulation::NonNull,
                    with_rank_bounds: false
                })
                .unwrap()
            )
            .is_err()
        );
        assert!(
            SketchQuery::try_from(
                pb::SketchQuery::try_from(SketchQuery::Rank {
                    value: Value::Null,
                    population: RankPopulation::NonNull
                })
                .unwrap()
            )
            .is_err()
        );
        assert!(SketchRequest::try_from(pb::SketchRequest::default()).is_err());
    }

    #[test]
    fn test_request_roundtrip() {
        let region_id = RegionId::new(42, 7);
        let request = SketchRequest {
            sampling: Some(SketchSamplingOptions {
                max_files: 512,
                seed: 42,
            }),
            stop_on_first_gap: false,
            time_range: SketchTimeRange {
                start: Timestamp::new_microsecond(1001),
                end: Timestamp::new_microsecond(2003),
            },
            columns: vec!["__table_id".to_string(), "value".to_string()],
            queries: vec![
                SketchQuery::DistinctCount,
                SketchQuery::Quantile {
                    fraction: 0.95,
                    population: RankPopulation::AllRowsNullsFirst,
                    with_rank_bounds: true,
                },
                SketchQuery::Frequency {
                    value: Value::UInt32(42),
                },
                SketchQuery::Rank {
                    value: Value::UInt32(42),
                    population: RankPopulation::NonNull,
                },
            ],
        };
        let wire = request.clone().into_proto(region_id).unwrap();
        assert_eq!(wire.region_id, region_id.as_u64());
        assert_eq!(
            wire.time_range,
            Some(pb::SketchTimeRange {
                start: 1001,
                end: 2003,
                time_unit: v1::TimeUnit::Microsecond as i32,
            })
        );
        assert_eq!(SketchRequest::try_from(wire).unwrap(), request);

        let mut invalid = request;
        invalid.queries = vec![SketchQuery::Rank {
            value: Value::Null,
            population: RankPopulation::NonNull,
        }];
        assert!(invalid.into_proto(region_id).is_err());
    }
}
