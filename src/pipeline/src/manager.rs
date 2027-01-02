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

use std::sync::Arc;

use api::v1::ColumnDataType;
use api::v1::value::ValueData;
use chrono::{DateTime, Utc};
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datatypes::timestamp::TimestampNanosecond;
use itertools::Itertools;
use session::context::Channel;
use snafu::{OptionExt, ensure};
use util::to_pipeline_version;
use vrl::value::Value as VrlValue;

use crate::error::{
    InvalidCustomTimeIndexSnafu, InvalidTimestampSnafu, PipelineMissingSnafu, Result,
};
use crate::etl::value::{MS_RESOLUTION, NS_RESOLUTION, S_RESOLUTION, US_RESOLUTION};
use crate::table::PipelineTable;
use crate::{GreptimePipelineParams, Pipeline};

mod pipeline_cache;
pub mod pipeline_operator;
pub mod table;
pub mod util;

/// Pipeline version. An optional timestamp with nanosecond precision.
///
/// If the version is None, it means the latest version of the pipeline.
/// User can specify the version by providing a timestamp string formatted as iso8601.
/// When it used in cache key, it will be converted to i64 meaning the number of nanoseconds since the epoch.
pub type PipelineVersion = Option<TimestampNanosecond>;

/// Pipeline info. A tuple of timestamp and pipeline reference.
pub type PipelineInfo = (Timestamp, PipelineRef);

pub type PipelineTableRef = Arc<PipelineTable>;
pub type PipelineRef = Arc<Pipeline>;

/// SelectInfo is used to store the selected keys from OpenTelemetry record attrs
/// The key is used to uplift value from the attributes and serve as column name in the table
#[derive(Default)]
pub struct SelectInfo {
    pub keys: Vec<String>,
}

/// Try to convert a string to SelectInfo
/// The string should be a comma-separated list of keys
/// example: "key1,key2,key3"
/// The keys will be sorted and deduplicated
impl From<String> for SelectInfo {
    fn from(value: String) -> Self {
        let mut keys: Vec<String> = value.split(',').map(|s| s.to_string()).sorted().collect();
        keys.dedup();

        SelectInfo { keys }
    }
}

impl SelectInfo {
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
}

pub const GREPTIME_INTERNAL_IDENTITY_PIPELINE_NAME: &str = "greptime_identity";
pub const GREPTIME_INTERNAL_TRACE_PIPELINE_V0_NAME: &str = "greptime_trace_v0";
pub const GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME: &str = "greptime_trace_v1";
/// Built-in OTLP trace pipeline that stores semi-structured fields as JSON2.
pub const GREPTIME_INTERNAL_TRACE_PIPELINE_V2_NAME: &str = "greptime_trace_v2";

/// Enum for holding information of a pipeline, which is either pipeline itself,
/// or information that be used to retrieve a pipeline from `PipelineHandler`
#[derive(Debug, Clone)]
pub enum PipelineDefinition {
    Resolved(Arc<Pipeline>),
    ByNameAndValue((String, PipelineVersion)),
    GreptimeIdentityPipeline(Option<IdentityTimeIndex>),
}

impl PipelineDefinition {
    pub fn from_name(
        name: &str,
        version: PipelineVersion,
        custom_time_index: Option<(String, bool)>,
    ) -> Result<Self> {
        if name == GREPTIME_INTERNAL_IDENTITY_PIPELINE_NAME {
            Ok(Self::GreptimeIdentityPipeline(
                custom_time_index
                    .map(|(config, ignore_errors)| {
                        IdentityTimeIndex::from_config(config, ignore_errors)
                    })
                    .transpose()?,
            ))
        } else {
            Ok(Self::ByNameAndValue((name.to_owned(), version)))
        }
    }

    pub fn is_identity(&self) -> bool {
        matches!(self, Self::GreptimeIdentityPipeline(_))
    }

    pub fn get_custom_ts(&self) -> Option<&IdentityTimeIndex> {
        if let Self::GreptimeIdentityPipeline(custom_ts) = self {
            custom_ts.as_ref()
        } else {
            None
        }
    }
}

pub struct PipelineContext<'a> {
    pub pipeline_definition: &'a PipelineDefinition,
    pub pipeline_param: &'a GreptimePipelineParams,
    pub channel: Channel,
}

impl<'a> PipelineContext<'a> {
    pub fn new(
        pipeline_definition: &'a PipelineDefinition,
        pipeline_param: &'a GreptimePipelineParams,
        channel: Channel,
    ) -> Self {
        Self {
            pipeline_definition,
            pipeline_param,
            channel,
        }
    }
}
pub enum PipelineWay {
    OtlpLogDirect(Box<SelectInfo>),
    Pipeline(PipelineDefinition),
    OtlpTraceDirectV0,
    OtlpTraceDirectV1,
    OtlpTraceDirectV2,
}

impl PipelineWay {
    pub fn from_name_and_default(
        name: Option<&str>,
        version: Option<&str>,
        default_pipeline: Option<PipelineWay>,
    ) -> Result<PipelineWay> {
        if let Some(pipeline_name) = name {
            if pipeline_name == GREPTIME_INTERNAL_TRACE_PIPELINE_V2_NAME {
                Ok(PipelineWay::OtlpTraceDirectV2)
            } else if pipeline_name == GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME {
                Ok(PipelineWay::OtlpTraceDirectV1)
            } else if pipeline_name == GREPTIME_INTERNAL_TRACE_PIPELINE_V0_NAME {
                Ok(PipelineWay::OtlpTraceDirectV0)
            } else {
                Ok(PipelineWay::Pipeline(PipelineDefinition::from_name(
                    pipeline_name,
                    to_pipeline_version(version)?,
                    None,
                )?))
            }
        } else if let Some(default_pipeline) = default_pipeline {
            Ok(default_pipeline)
        } else {
            PipelineMissingSnafu.fail()
        }
    }
}

const IDENTITY_TS_EPOCH: &str = "epoch";
const IDENTITY_TS_DATESTR: &str = "datestr";

#[derive(Debug, Clone)]
pub enum IdentityTimeIndex {
    Epoch(String, TimeUnit, bool),
    DateStr(String, String, bool),
    /// An Elasticsearch `date` with its default format `strict_date_optional_time||epoch_millis`:
    /// an ISO 8601 string, UTC when it has no offset, or epoch milliseconds, stored in the
    /// given unit.
    ElasticsearchDate(String, TimeUnit, bool),
}

impl IdentityTimeIndex {
    pub fn from_config(config: String, ignore_errors: bool) -> Result<Self> {
        let parts = config.split(';').collect::<Vec<&str>>();
        ensure!(
            parts.len() == 3,
            InvalidCustomTimeIndexSnafu {
                config,
                reason: "config format: '<field>;<type>;<config>'",
            }
        );

        let field = parts[0].to_string();
        match parts[1] {
            IDENTITY_TS_EPOCH => match parts[2] {
                NS_RESOLUTION => Ok(IdentityTimeIndex::Epoch(
                    field,
                    TimeUnit::Nanosecond,
                    ignore_errors,
                )),
                US_RESOLUTION => Ok(IdentityTimeIndex::Epoch(
                    field,
                    TimeUnit::Microsecond,
                    ignore_errors,
                )),
                MS_RESOLUTION => Ok(IdentityTimeIndex::Epoch(
                    field,
                    TimeUnit::Millisecond,
                    ignore_errors,
                )),
                S_RESOLUTION => Ok(IdentityTimeIndex::Epoch(
                    field,
                    TimeUnit::Second,
                    ignore_errors,
                )),
                _ => InvalidCustomTimeIndexSnafu {
                    config,
                    reason: "epoch type must be one of ns, us, ms, s",
                }
                .fail(),
            },
            IDENTITY_TS_DATESTR => Ok(IdentityTimeIndex::DateStr(
                field,
                parts[2].to_string(),
                ignore_errors,
            )),
            _ => InvalidCustomTimeIndexSnafu {
                config,
                reason: "identity time index type must be one of epoch, datestr",
            }
            .fail(),
        }
    }

    pub fn get_column_name(&self) -> &str {
        match self {
            IdentityTimeIndex::Epoch(field, _, _) => field,
            IdentityTimeIndex::DateStr(field, _, _) => field,
            IdentityTimeIndex::ElasticsearchDate(field, _, _) => field,
        }
    }

    pub fn get_ignore_errors(&self) -> bool {
        match self {
            IdentityTimeIndex::Epoch(_, _, ignore_errors) => *ignore_errors,
            IdentityTimeIndex::DateStr(_, _, ignore_errors) => *ignore_errors,
            IdentityTimeIndex::ElasticsearchDate(_, _, ignore_errors) => *ignore_errors,
        }
    }

    pub fn get_datatype(&self) -> ColumnDataType {
        match self {
            IdentityTimeIndex::Epoch(_, unit, _)
            | IdentityTimeIndex::ElasticsearchDate(_, unit, _) => match unit {
                TimeUnit::Nanosecond => ColumnDataType::TimestampNanosecond,
                TimeUnit::Microsecond => ColumnDataType::TimestampMicrosecond,
                TimeUnit::Millisecond => ColumnDataType::TimestampMillisecond,
                TimeUnit::Second => ColumnDataType::TimestampSecond,
            },
            IdentityTimeIndex::DateStr(_, _, _) => ColumnDataType::TimestampNanosecond,
        }
    }

    pub fn get_timestamp_value(&self, value: Option<&VrlValue>) -> Result<ValueData> {
        match self {
            IdentityTimeIndex::ElasticsearchDate(name, unit, ignore_errors) => {
                let timestamp = match value {
                    Some(VrlValue::Integer(v)) => DateTime::from_timestamp_millis(*v),
                    Some(VrlValue::Bytes(s)) => {
                        parse_elasticsearch_date(&String::from_utf8_lossy(s))
                    }
                    Some(VrlValue::Timestamp(ts)) => Some(*ts),
                    _ => None,
                };
                match timestamp.and_then(|ts| datetime_utc_to_unit(&ts, unit).ok()) {
                    Some(v) => Ok(time_unit_to_value_data(*unit, v)),
                    None => if_ignore_errors(
                        *ignore_errors,
                        *unit,
                        match value {
                            Some(v) => {
                                format!("failed to parse field [{name}] of type [date]: {v}")
                            }
                            None => format!("missing field {name}"),
                        },
                    ),
                }
            }
            IdentityTimeIndex::Epoch(name, unit, ignore_errors) => {
                let v = match value {
                    Some(VrlValue::Integer(v)) => *v,
                    Some(VrlValue::Bytes(s)) => match String::from_utf8_lossy(s).parse::<i64>() {
                        Ok(v) => v,
                        Err(_) => {
                            return if_ignore_errors(
                                *ignore_errors,
                                *unit,
                                format!(
                                    "failed to convert {} to number",
                                    String::from_utf8_lossy(s)
                                ),
                            );
                        }
                    },
                    Some(VrlValue::Timestamp(timestamp)) => datetime_utc_to_unit(timestamp, unit)?,
                    Some(v) => {
                        return if_ignore_errors(
                            *ignore_errors,
                            *unit,
                            format!("unsupported value type to convert to timestamp: {}", v),
                        );
                    }
                    None => {
                        return if_ignore_errors(
                            *ignore_errors,
                            *unit,
                            format!("missing field {name}"),
                        );
                    }
                };
                Ok(time_unit_to_value_data(*unit, v))
            }
            IdentityTimeIndex::DateStr(name, format, ignore_errors) => {
                let v = match value {
                    Some(VrlValue::Bytes(s)) => String::from_utf8_lossy(s),
                    Some(v) => {
                        return if_ignore_errors(
                            *ignore_errors,
                            TimeUnit::Nanosecond,
                            format!("unsupported value type to convert to date string: {}", v),
                        );
                    }
                    None => {
                        return if_ignore_errors(
                            *ignore_errors,
                            TimeUnit::Nanosecond,
                            format!("missing field {name}"),
                        );
                    }
                };

                let timestamp = match chrono::DateTime::parse_from_str(&v, format) {
                    Ok(ts) => ts,
                    Err(_) => {
                        return if_ignore_errors(
                            *ignore_errors,
                            TimeUnit::Nanosecond,
                            format!("failed to parse date string: {}, format: {}", v, format),
                        );
                    }
                };

                Ok(ValueData::TimestampNanosecondValue(
                    timestamp
                        .timestamp_nanos_opt()
                        .context(InvalidTimestampSnafu {
                            input: timestamp.to_rfc3339(),
                        })?,
                ))
            }
        }
    }
}

/// An Elasticsearch date string: ISO 8601 with or without an offset and fraction, a bare
/// date, or epoch milliseconds.
fn parse_elasticsearch_date(s: &str) -> Option<DateTime<Utc>> {
    if let Ok(ts) = DateTime::parse_from_rfc3339(s) {
        return Some(ts.to_utc());
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M"] {
        if let Ok(ts) = chrono::NaiveDateTime::parse_from_str(s, format) {
            return Some(ts.and_utc());
        }
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return date.and_hms_opt(0, 0, 0).map(|ts| ts.and_utc());
    }
    s.parse::<i64>()
        .ok()
        .and_then(DateTime::from_timestamp_millis)
}

fn datetime_utc_to_unit(timestamp: &DateTime<Utc>, unit: &TimeUnit) -> Result<i64> {
    let ts = match unit {
        TimeUnit::Nanosecond => timestamp
            .timestamp_nanos_opt()
            .context(InvalidTimestampSnafu {
                input: timestamp.to_rfc3339(),
            })?,
        TimeUnit::Microsecond => timestamp.timestamp_micros(),
        TimeUnit::Millisecond => timestamp.timestamp_millis(),
        TimeUnit::Second => timestamp.timestamp(),
    };
    Ok(ts)
}

fn if_ignore_errors(ignore_errors: bool, unit: TimeUnit, msg: String) -> Result<ValueData> {
    if ignore_errors {
        Ok(time_unit_to_value_data(
            unit,
            Timestamp::current_time(unit).value(),
        ))
    } else {
        InvalidTimestampSnafu { input: msg }.fail()
    }
}

fn time_unit_to_value_data(unit: TimeUnit, v: i64) -> ValueData {
    match unit {
        TimeUnit::Nanosecond => ValueData::TimestampNanosecondValue(v),
        TimeUnit::Microsecond => ValueData::TimestampMicrosecondValue(v),
        TimeUnit::Millisecond => ValueData::TimestampMillisecondValue(v),
        TimeUnit::Second => ValueData::TimestampSecondValue(v),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_elasticsearch_date() {
        for (input, expected) in [
            ("2024-01-01T00:00:00.123Z", Some(1704067200123)),
            ("2024-01-01T08:00:00+08:00", Some(1704067200000)),
            ("2024-01-01T00:00:00.5", Some(1704067200500)),
            ("2024-01-01T00:00", Some(1704067200000)),
            ("2024-01-01", Some(1704067200000)),
            ("1704067200123", Some(1704067200123)),
            ("yesterday", None),
        ] {
            assert_eq!(
                parse_elasticsearch_date(input).map(|ts| ts.timestamp_millis()),
                expected,
                "{input}"
            );
        }
    }

    #[test]
    fn test_elasticsearch_date_keeps_unit() {
        let value = VrlValue::Bytes("2026-01-01T00:00:00.123456789Z".into());
        let ns = IdentityTimeIndex::ElasticsearchDate("t".to_string(), TimeUnit::Nanosecond, false);
        assert_eq!(
            ns.get_timestamp_value(Some(&value)).unwrap(),
            ValueData::TimestampNanosecondValue(1767225600123456789)
        );
        let us =
            IdentityTimeIndex::ElasticsearchDate("t".to_string(), TimeUnit::Microsecond, false);
        assert_eq!(
            us.get_timestamp_value(Some(&value)).unwrap(),
            ValueData::TimestampMicrosecondValue(1767225600123456)
        );
        // Numbers are epoch milliseconds whatever the unit.
        assert_eq!(
            ns.get_timestamp_value(Some(&VrlValue::Integer(1))).unwrap(),
            ValueData::TimestampNanosecondValue(1_000_000)
        );
    }
}
