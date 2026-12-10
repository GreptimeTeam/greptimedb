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

//! Conversion at the region RPC boundary. Invalid requests never reach file selection.

use api::helper;
use api::v1::{self, region as pb};
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use common_time::Timestamp;
use common_time::duration::Duration;
use common_time::timestamp::TimeUnit;
use datatypes::types::Decimal128Type;
use datatypes::value::Value;

use super::{
    ColumnSketchResult, FrequentValue, RankBounds, RankPopulation, SketchBucket, SketchCoverage,
    SketchGap, SketchGapReason, SketchQuery, SketchRequest, SketchResponse, SketchRowSource,
    SketchSamplingInfo, SketchSamplingOptions, SketchStatus, SketchTimeRange, SketchValue,
};
use crate::storage::{FileId, RegionId};

impl TryFrom<pb::SketchTimeRange> for SketchTimeRange {
    type Error = BoxedError;

    fn try_from(range: pb::SketchTimeRange) -> Result<Self, Self::Error> {
        let unit =
            v1::TimeUnit::try_from(range.time_unit).map_err(|_| invalid("unknown time unit"))?;
        let unit = helper::from_pb_time_unit(unit);
        if range.start >= range.end {
            return Err(invalid("sketch time range must have start before end"));
        }
        Ok(Self {
            start: Timestamp::new(range.start, unit),
            end: Timestamp::new(range.end, unit),
        })
    }
}

impl TryFrom<SketchTimeRange> for pb::SketchTimeRange {
    type Error = BoxedError;

    fn try_from(range: SketchTimeRange) -> Result<Self, Self::Error> {
        let units = [range.start.unit(), range.end.unit()];
        let unit = if units.contains(&TimeUnit::Nanosecond) {
            TimeUnit::Nanosecond
        } else if units.contains(&TimeUnit::Microsecond) {
            TimeUnit::Microsecond
        } else if units.contains(&TimeUnit::Millisecond) {
            TimeUnit::Millisecond
        } else {
            TimeUnit::Second
        };
        let start = range
            .start
            .convert_to(unit)
            .ok_or_else(|| invalid("start timestamp overflows wire unit"))?;
        let end = range
            .end
            .convert_to(unit)
            .ok_or_else(|| invalid("end timestamp overflows wire unit"))?;
        if start >= end {
            return Err(invalid("sketch time range must have start before end"));
        }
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
            max_read_bytes: request.max_read_bytes,
            sampling: request.sampling.map(|sampling| SketchSamplingOptions {
                max_files: sampling.max_files,
                seed: sampling.seed,
            }),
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
            max_read_bytes: self.max_read_bytes,
            sampling: self.sampling.map(|sampling| pb::SketchSamplingOptions {
                max_files: sampling.max_files,
                seed: sampling.seed,
            }),
            columns: self.columns,
            queries: self
                .queries
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        })
    }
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
                SketchValue::FrequentValues { items } => {
                    Value::FrequentValues(pb::SketchFrequentValues {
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
                    })
                }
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
                        || next_value.as_ref().is_some_and(|v| {
                            rank_bounds.is_none()
                                || v.is_null()
                                || v.data_type() != value.data_type()
                                || v <= &value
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
                Value::FrequentValues(v) => Self::FrequentValues {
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
                },
            },
        )
    }
}

fn check_ranks(below: f64, at_or_below: Option<f64>) -> Result<(), BoxedError> {
    if !(0.0..=1.0).contains(&below) || at_or_below.is_some_and(|p| !(below..=1.0).contains(&p)) {
        return Err(invalid("invalid sketch ranks"));
    }
    Ok(())
}

impl TryFrom<SketchResponse> for pb::SketchResponse {
    type Error = BoxedError;

    fn try_from(response: SketchResponse) -> Result<Self, Self::Error> {
        let results = response
            .results
            .into_iter()
            .map(|result| {
                let buckets = result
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
                let gaps = result
                    .gaps
                    .into_iter()
                    .map(|gap| pb::SketchGap {
                        source_region_id: gap.source_region_id.as_u64(),
                        file_id: gap.file_id.as_bytes().to_vec(),
                        index_version: gap.index_version,
                        reason: match gap.reason {
                            SketchGapReason::NotConfigured => {
                                pb::SketchGapReason::NotConfigured as i32
                            }
                            SketchGapReason::MissingIndex => {
                                pb::SketchGapReason::MissingIndex as i32
                            }
                            SketchGapReason::LegacyFormat => {
                                pb::SketchGapReason::LegacyFormat as i32
                            }
                            SketchGapReason::ScopeMismatch => {
                                pb::SketchGapReason::ScopeMismatch as i32
                            }
                            SketchGapReason::Incompatible => {
                                pb::SketchGapReason::Incompatible as i32
                            }
                        },
                    })
                    .collect();
                Ok(pb::ColumnSketchResult {
                    column_name: result.column_name,
                    column_id: result.column_id,
                    query: Some(result.query.try_into()?),
                    buckets,
                    gaps,
                    value: result.value.map(TryInto::try_into).transpose()?,
                    coverage: result.coverage.map(Into::into),
                })
            })
            .collect::<Result<_, BoxedError>>()?;
        Ok(Self {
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

impl TryFrom<pb::SketchResponse> for SketchResponse {
    type Error = BoxedError;

    fn try_from(response: pb::SketchResponse) -> Result<Self, Self::Error> {
        let results = response
            .results
            .into_iter()
            .map(|result| {
                let buckets = result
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
                let gaps = result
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
                            pb::SketchGapReason::Unspecified => {
                                return Err(invalid("unspecified gap reason"));
                            }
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
                Ok(ColumnSketchResult {
                    column_name: result.column_name,
                    column_id: result.column_id,
                    query: result
                        .query
                        .ok_or_else(|| invalid("missing result query"))?
                        .try_into()?,
                    buckets,
                    gaps,
                    value: result.value.map(TryInto::try_into).transpose()?,
                    coverage: result.coverage.map(TryInto::try_into).transpose()?,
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
        let row_source = match c.row_source {
            Some(SketchRowSource::OutputRows) => pb::SketchRowSource::OutputRows,
            Some(SketchRowSource::InputRows) => pb::SketchRowSource::InputRows,
            None => pb::SketchRowSource::Unspecified,
        };
        Self {
            status: status as i32,
            row_source: row_source as i32,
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
            pb::SketchStatus::Unspecified => return Err(invalid("missing sketch coverage status")),
            pb::SketchStatus::Ok => SketchStatus::Ok,
            pb::SketchStatus::Empty => SketchStatus::Empty,
            pb::SketchStatus::IncompleteCoverage => SketchStatus::IncompleteCoverage,
            pb::SketchStatus::NotConfigured => SketchStatus::NotConfigured,
            pb::SketchStatus::Unavailable => SketchStatus::Unavailable,
        };
        let row_source = match pb::SketchRowSource::try_from(c.row_source)
            .map_err(|_| invalid("unknown sketch row source"))?
        {
            pb::SketchRowSource::OutputRows => Some(SketchRowSource::OutputRows),
            pb::SketchRowSource::InputRows => Some(SketchRowSource::InputRows),
            pb::SketchRowSource::Unspecified => None,
        };
        if c.sampled_files > c.candidate_files
            || c.covered_files > c.sampled_files
            || c.null_rows.is_some_and(|n| n > c.represented_rows)
        {
            return Err(invalid("invalid sketch coverage counts"));
        }
        Ok(Self {
            status,
            row_source,
            candidate_files: c.candidate_files,
            sampled_files: c.sampled_files,
            covered_files: c.covered_files,
            represented_rows: c.represented_rows,
            null_rows: c.null_rows,
        })
    }
}

type EncodedValue = (Option<v1::Value>, Option<pb::SketchTypedValue>);

fn encode_value(value: Value) -> Result<EncodedValue, BoxedError> {
    use pb::sketch_typed_value::{Decimal, Duration, Kind};
    let kind = match value {
        Value::Duration(d) => Kind::Duration(Duration {
            ticks: d.value(),
            unit: helper::to_pb_time_unit(d.unit()) as i32,
        }),
        Value::Decimal128(d) => Kind::Decimal(Decimal {
            value: Some(helper::convert_to_pb_decimal128(d)),
            r#type: Some(v1::DecimalTypeExtension {
                precision: d.precision().into(),
                scale: d.scale().into(),
            }),
        }),
        Value::List(_) | Value::Struct(_) | Value::Json(_) => {
            return Err(invalid("unsupported sketch scalar type"));
        }
        value => return Ok((Some(helper::to_grpc_value(value)), None)),
    };
    Ok((None, Some(pb::SketchTypedValue { kind: Some(kind) })))
}

fn decode_value(
    value: Option<v1::Value>,
    typed: Option<pb::SketchTypedValue>,
) -> Result<Value, BoxedError> {
    decode_optional_value(value, typed)?.ok_or_else(|| invalid("missing sketch scalar"))
}

fn decode_optional_value(
    value: Option<v1::Value>,
    typed: Option<pb::SketchTypedValue>,
) -> Result<Option<Value>, BoxedError> {
    use pb::sketch_typed_value::Kind;
    match (value, typed) {
        (None, None) => Ok(None),
        (Some(_), Some(_)) => Err(invalid("conflicting sketch scalar encodings")),
        (Some(value), None) => decode_plain_value(value).map(Some),
        (None, Some(typed)) => Ok(Some(
            match typed
                .kind
                .ok_or_else(|| invalid("missing typed sketch scalar"))?
            {
                Kind::Duration(d) => {
                    let unit = v1::TimeUnit::try_from(d.unit)
                        .map_err(|_| invalid("unknown duration unit"))?;
                    Value::Duration(Duration::new(d.ticks, helper::from_pb_time_unit(unit)))
                }
                Kind::Decimal(d) => {
                    let decimal = d.value.ok_or_else(|| invalid("missing sketch decimal"))?;
                    let ty = d.r#type.ok_or_else(|| invalid("missing decimal type"))?;
                    Decimal128Type::try_new(ty.precision, ty.scale)
                        .ok_or_else(|| invalid("invalid decimal precision or scale"))?;
                    let value = v1::Value {
                        value_data: Some(v1::value::ValueData::Decimal128Value(decimal)),
                    };
                    let ext = v1::ColumnDataTypeExtension {
                        type_ext: Some(v1::column_data_type_extension::TypeExt::DecimalType(ty)),
                    };
                    helper::pb_value_to_value_ref(&value, Some(&ext)).into()
                }
            },
        )),
    }
}

fn decode_plain_value(value: v1::Value) -> Result<Value, BoxedError> {
    use v1::value::ValueData;
    // A decimal in the plain carrier has no scale or precision; it must use SketchTypedValue.
    match value.value_data.as_ref() {
        Some(
            ValueData::ListValue(_)
            | ValueData::StructValue(_)
            | ValueData::Decimal128Value(_)
            | ValueData::JsonValue(_),
        ) => return Err(invalid("query value requires unsupported type extensions")),
        Some(ValueData::I8Value(v)) if i8::try_from(*v).is_err() => {
            return Err(invalid("i8 value out of range"));
        }
        Some(ValueData::I16Value(v)) if i16::try_from(*v).is_err() => {
            return Err(invalid("i16 value out of range"));
        }
        Some(ValueData::U8Value(v)) if u8::try_from(*v).is_err() => {
            return Err(invalid("u8 value out of range"));
        }
        Some(ValueData::U16Value(v)) if u16::try_from(*v).is_err() => {
            return Err(invalid("u16 value out of range"));
        }
        _ => {}
    }
    Ok(helper::pb_value_to_value_ref(&value, None).into())
}

fn invalid(reason: &str) -> BoxedError {
    BoxedError::new(PlainError::new(
        reason.to_string(),
        StatusCode::InvalidArguments,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sketch_rpc_wire_fixture() {
        use prost::Message;

        for (hex, expected_sampling) in [
            (
                include_str!("../../../../tests/compatibility/wire/sketch_rpc/request.hex"),
                None,
            ),
            (
                include_str!("../../../../tests/compatibility/wire/sketch_rpc/sampled_request.hex"),
                Some(SketchSamplingOptions {
                    max_files: 5,
                    seed: 7,
                }),
            ),
        ] {
            let hex = hex.trim();
            let bytes: Vec<u8> = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect();
            let wire = pb::SketchRequest::decode(bytes.as_slice()).unwrap();
            assert_eq!(wire.region_id, 42);
            let request = SketchRequest::try_from(wire).unwrap();
            assert_eq!(
                request.time_range,
                SketchTimeRange {
                    start: Timestamp::new_millisecond(1),
                    end: Timestamp::new_millisecond(2),
                }
            );
            assert_eq!(request.columns, vec!["x"]);
            assert_eq!(request.queries, vec![SketchQuery::DistinctCount]);
            assert_eq!(request.sampling, expected_sampling);
            assert_eq!(
                request
                    .into_proto(RegionId::from_u64(42))
                    .unwrap()
                    .encode_to_vec(),
                bytes
            );
        }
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
    fn typed_scalars_roundtrip_without_coercion() {
        let duration = Value::Duration(Duration::new(1, TimeUnit::Microsecond));
        let (plain, typed) = encode_value(duration.clone()).unwrap();
        assert!(plain.is_none());
        assert_eq!(decode_value(plain, typed).unwrap(), duration);

        let d = pb::sketch_typed_value::Decimal {
            value: Some(v1::Decimal128 { hi: -1, lo: -120 }),
            r#type: Some(v1::DecimalTypeExtension {
                precision: 18,
                scale: 7,
            }),
        };
        let typed = Some(pb::SketchTypedValue {
            kind: Some(pb::sketch_typed_value::Kind::Decimal(d)),
        });
        assert_eq!(
            encode_value(decode_value(None, typed.clone()).unwrap()).unwrap(),
            (None, typed.clone())
        );
        assert!(decode_value(Some(v1::Value::default()), typed).is_err());
        assert!(
            decode_value(
                Some(v1::Value {
                    value_data: Some(v1::value::ValueData::U8Value(256))
                }),
                None
            )
            .is_err()
        );
    }

    #[test]
    fn released_discard_and_sketch_envelopes_are_distinct() {
        use pb::region_request::Body;
        use prost::Message;

        let decode = |first: u8| {
            pb::RegionRequest::decode(&[first, 1, 0][..])
                .unwrap()
                .body
                .unwrap()
        };
        assert!(matches!(decode(0xc2), Body::DiscardPendingTails(_))); // tag 24
        assert!(matches!(decode(0xca), Body::SketchQuery(_))); // tag 25
        assert!(matches!(decode(0xd2), Body::SketchStat(_))); // tag 26
    }

    #[test]
    fn test_request_roundtrip() {
        let region_id = RegionId::new(42, 7);
        let request = SketchRequest {
            max_read_bytes: Some(8192),
            sampling: Some(SketchSamplingOptions {
                max_files: 512,
                seed: 42,
            }),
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

    fn response() -> SketchResponse {
        SketchResponse {
            sampling_info: Some(SketchSamplingInfo {
                candidate_files: 1000,
                sampled_files: 512,
                fingerprint: 42,
                rows_squared_sum: 512.0,
                max_file_rows: 1,
            }),
            results: vec![ColumnSketchResult {
                column_name: "__table_id".to_string(),
                column_id: 3,
                query: SketchQuery::Rank {
                    value: Value::UInt32(42),
                    population: RankPopulation::AllRowsNullsFirst,
                },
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
                value: Some(SketchValue::Rank {
                    fraction: 0.5,
                    fraction_le: Some(0.9),
                }),
                coverage: Some(SketchCoverage {
                    status: SketchStatus::IncompleteCoverage,
                    candidate_files: 1000,
                    sampled_files: 512,
                    covered_files: 511,
                    represented_rows: 102400,
                    null_rows: Some(0),
                    row_source: Some(SketchRowSource::InputRows),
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
            expected.results[0].gaps[0].reason = reason;
            let wire = pb::SketchResponse::try_from(expected.clone()).unwrap();
            assert_eq!(wire.results[0].gaps[0].file_id, vec![17; 16]);
            assert_eq!(SketchResponse::try_from(wire).unwrap(), expected);
        }
        let mut expected = response();
        let mut stat_result = expected.results[0].clone();
        stat_result.column_name = "other".to_string();
        stat_result.column_id = 4;
        stat_result.query = SketchQuery::DistinctCount;
        stat_result.value = None;
        stat_result.coverage = None;
        expected.results.push(stat_result);
        let wire = pb::SketchResponse::try_from(expected.clone()).unwrap();
        assert_eq!(SketchResponse::try_from(wire).unwrap(), expected);
    }

    #[test]
    fn test_response_rejects_invalid_identity_and_missing_fields() {
        let valid = pb::SketchResponse::try_from(response()).unwrap();
        for length in [0, 15, 17] {
            let mut invalid = valid.clone();
            invalid.results[0].gaps[0].file_id = vec![17; length];
            assert!(SketchResponse::try_from(invalid).is_err());
        }
        for reason in [pb::SketchGapReason::Unspecified as i32, 999] {
            let mut invalid = valid.clone();
            invalid.results[0].gaps[0].reason = reason;
            assert!(SketchResponse::try_from(invalid).is_err());
        }
        let mut missing_query = valid.clone();
        missing_query.results[0].query = None;
        assert!(SketchResponse::try_from(missing_query).is_err());
        let mut missing_range = valid;
        missing_range.results[0].buckets[0].time_range = None;
        assert!(SketchResponse::try_from(missing_range).is_err());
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
