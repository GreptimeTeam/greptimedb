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

use api::v1::value::ValueData;
use api::v1::{ColumnDataType, RowInsertRequests};
use common_grpc::precision::Precision;
use common_query::prelude::greptime_timestamp;
use http::Request;
use influxdb_line_protocol::{FieldValue, parse_lines};
use snafu::ResultExt;

use crate::error::{Error, InfluxdbLineProtocolSnafu, TimePrecisionSnafu};
use crate::row_writer::{self, MultiTableData};

const INFLUXDB_API_PATH_NAME: &str = "influxdb";
const INFLUXDB_API_V2_PATH_NAME: &str = "influxdb/api/v2";
const DEFAULT_TIME_PRECISION: Precision = Precision::Nanosecond;

#[inline]
pub fn is_influxdb_request<T>(req: &Request<T>) -> bool {
    req.uri().path().contains(INFLUXDB_API_PATH_NAME)
}

#[inline]
pub fn is_influxdb_v2_request<T>(req: &Request<T>) -> bool {
    req.uri().path().contains(INFLUXDB_API_V2_PATH_NAME)
}

#[derive(Debug)]
pub struct InfluxdbRequest {
    pub precision: Option<Precision>,
    pub lines: String,
}

impl TryFrom<InfluxdbRequest> for RowInsertRequests {
    type Error = Error;

    fn try_from(value: InfluxdbRequest) -> Result<Self, Self::Error> {
        let lines = parse_lines(&value.lines)
            .collect::<influxdb_line_protocol::Result<Vec<_>>>()
            .context(InfluxdbLineProtocolSnafu)?;

        let mut multi_table_data = MultiTableData::new();
        let precision = unwrap_or_default_precision(value.precision);
        for line in &lines {
            let table_name = line.series.measurement.as_str();
            let tags = &line.series.tag_set;
            let fields = &line.field_set;
            let ts = line.timestamp;
            // tags.len + fields.len + timestamp(+1)
            let num_columns = tags.as_ref().map(|x| x.len()).unwrap_or(0) + fields.len() + 1;

            let table_data = multi_table_data.get_or_default_table_data(table_name, num_columns, 0);
            let mut one_row = table_data.alloc_one_row();

            // tags
            if let Some(tags) = tags {
                let kvs = tags.iter().map(|(k, v)| (k.as_str(), v.to_string()));
                row_writer::write_tags(table_data, kvs, &mut one_row)?;
            }

            // fields
            let fields = fields.iter().map(|(k, v)| {
                let (datatype, value) = match v {
                    FieldValue::I64(v) => (ColumnDataType::Int64, Some(ValueData::I64Value(*v))),
                    FieldValue::U64(v) => (ColumnDataType::Uint64, Some(ValueData::U64Value(*v))),
                    FieldValue::F64(v) => (ColumnDataType::Float64, Some(ValueData::F64Value(*v))),
                    FieldValue::String(v) => (
                        ColumnDataType::String,
                        Some(ValueData::StringValue(v.to_string())),
                    ),
                    FieldValue::Boolean(v) => {
                        (ColumnDataType::Boolean, Some(ValueData::BoolValue(*v)))
                    }
                };
                (k.as_str(), datatype, value)
            });
            row_writer::write_fields(table_data, fields, &mut one_row)?;

            // timestamp
            row_writer::write_ts_to_nanos(
                table_data,
                greptime_timestamp(),
                ts,
                precision,
                &mut one_row,
            )?;

            table_data.add_row(one_row);
        }

        Ok(multi_table_data.into_row_insert_requests().0)
    }
}

#[inline]
fn unwrap_or_default_precision(precision: Option<Precision>) -> Precision {
    if let Some(val) = precision {
        val
    } else {
        DEFAULT_TIME_PRECISION
    }
}

/// Parses an InfluxDB time-precision name shared by the HTTP write
/// endpoints (v1/v2) and the `precision` option of COPY FROM STDIN.
pub fn parse_time_precision(value: &str) -> crate::error::Result<Precision> {
    // Precision conversion needs to be compatible with influxdb v1 v2 api.
    // For details, see the Influxdb documents.
    // https://docs.influxdata.com/influxdb/v1.8/tools/api/#apiv2write-http-endpoint
    // https://docs.influxdata.com/influxdb/v1.8/tools/api/#write-http-endpoint
    match value {
        "n" | "ns" => Ok(Precision::Nanosecond),
        "u" | "us" => Ok(Precision::Microsecond),
        "ms" => Ok(Precision::Millisecond),
        "s" => Ok(Precision::Second),
        "m" => Ok(Precision::Minute),
        "h" => Ok(Precision::Hour),
        unknown => TimePrecisionSnafu {
            name: unknown.to_string(),
        }
        .fail(),
    }
}

#[cfg(test)]
mod tests {
    use api::v1::value::ValueData;
    use api::v1::{ColumnDataType, RowInsertRequests, SemanticType};
    use common_query::prelude::greptime_timestamp;

    use crate::error::Error;
    use crate::influxdb::InfluxdbRequest;

    #[test]
    fn test_reuse_escaped_column_names() {
        let requests = RowInsertRequests::try_from(InfluxdbRequest {
            precision: None,
            lines: r"cpu,host\ name=a load\,avg=1i 10
cpu,host\ name=b extra=true,load\,avg=2i 20"
                .to_string(),
        })
        .unwrap();
        let rows = requests.inserts[0].rows.as_ref().unwrap();
        let names: Vec<_> = rows.schema.iter().map(|s| s.column_name.as_str()).collect();
        assert_eq!(
            names,
            ["host name", "load,avg", greptime_timestamp(), "extra"]
        );
        let values = &rows.rows[1].values;
        assert_eq!(
            extract_string_value(values[0].value_data.as_ref().unwrap()),
            "b"
        );
        assert_eq!(values[1].value_data, Some(ValueData::I64Value(2)));
        assert_eq!(rows.rows[0].values[3].value_data, None);
        assert_eq!(values[3].value_data, Some(ValueData::BoolValue(true)));
    }

    #[test]
    fn test_reject_conflicting_escaped_field_types() {
        let result = RowInsertRequests::try_from(InfluxdbRequest {
            precision: None,
            lines: r"cpu load\,avg=1i 10
cpu load\,avg=true 20"
                .to_string(),
        });
        assert!(matches!(
            result,
            Err(Error::IncompatibleSchema { column_name, .. }) if column_name == "load,avg"
        ));
    }

    #[test]
    fn test_convert_influxdb_lines_to_rows() {
        let lines = r"
monitor1,host=host1 cpu=66.6,memory=1024 1663840496100023100
monitor1,host=host2 memory=1027 1663840496400340001
monitor2,host=host3 cpu=66.5 1663840496100023102
monitor2,host=host4 cpu=66.3,memory=1029 1663840496400340003";

        let influxdb_req = InfluxdbRequest {
            precision: None,
            lines: lines.to_string(),
        };

        let requests: RowInsertRequests = influxdb_req.try_into().unwrap();
        assert_eq!(2, requests.inserts.len());

        let f64_value = |v| Some(ValueData::F64Value(v));
        let string_value = |v: &str| Some(ValueData::StringValue(v.to_string()));
        let ts_value = |v| Some(ValueData::TimestampNanosecondValue(v));
        for request in requests.inserts {
            let expected = match &request.table_name[..] {
                "monitor1" => [
                    ("host", string_value("host1"), string_value("host2")),
                    ("cpu", f64_value(66.6), None),
                    ("memory", f64_value(1024.0), f64_value(1027.0)),
                    (
                        greptime_timestamp(),
                        ts_value(1663840496100023100),
                        ts_value(1663840496400340001),
                    ),
                ],
                "monitor2" => [
                    ("host", string_value("host3"), string_value("host4")),
                    ("cpu", f64_value(66.5), f64_value(66.3)),
                    ("memory", None, f64_value(1029.0)),
                    (
                        greptime_timestamp(),
                        ts_value(1663840496100023102),
                        ts_value(1663840496400340003),
                    ),
                ],
                _ => panic!(),
            };

            let rows = request.rows.as_ref().unwrap();
            assert_eq!(4, rows.schema.len());
            assert_eq!(2, rows.rows.len());
            for (name, first, second) in expected {
                let index = rows
                    .schema
                    .iter()
                    .position(|column| column.column_name == name)
                    .unwrap();
                let (datatype, semantic_type) = match name {
                    "host" => (ColumnDataType::String, SemanticType::Tag),
                    "cpu" | "memory" => (ColumnDataType::Float64, SemanticType::Field),
                    _ if name == greptime_timestamp() => {
                        (ColumnDataType::TimestampNanosecond, SemanticType::Timestamp)
                    }
                    _ => unreachable!(),
                };
                assert_eq!(datatype as i32, rows.schema[index].datatype, "{name}");
                assert_eq!(
                    semantic_type as i32, rows.schema[index].semantic_type,
                    "{name}"
                );
                let values: Vec<_> = rows
                    .rows
                    .iter()
                    .map(|row| row.values[index].value_data.clone())
                    .collect();
                assert_eq!(vec![first, second], values, "{name}");
            }
        }
    }

    fn extract_string_value(value: &ValueData) -> &str {
        match value {
            ValueData::StringValue(v) => v,
            _ => unreachable!(),
        }
    }
}
