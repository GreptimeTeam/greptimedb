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

use common_macro::{IntoRow, Schema, ToRow};
use greptime_proto::v1::column_data_type_extension::TypeExt;
use greptime_proto::v1::value::ValueData;
use greptime_proto::v1::{
    ColumnDataType, ColumnDataTypeExtension, ColumnSchema, JsonTypeExtension, Row, SemanticType,
    Value,
};

#[derive(ToRow, Schema, IntoRow)]
struct ToRowOwned {
    my_value: i32,
    #[col(name = "string_value", datatype = "string", semantic = "tag")]
    my_string: String,
    my_bool: bool,
    my_float: f32,
    #[col(
        name = "timestamp_value",
        semantic = "Timestamp",
        datatype = "TimestampMillisecond"
    )]
    my_timestamp: i64,
    #[allow(dead_code)]
    #[col(skip)]
    my_skip: i32,
    #[col(name = "json_value", datatype = "json")]
    my_json: String,
}

#[test]
fn test_to_row() {
    let test = ToRowOwned {
        my_value: 1,
        my_string: "test".to_string(),
        my_bool: true,
        my_float: 1.0,
        my_timestamp: 1718563200000,
        my_skip: 1,
        my_json: r#"{"name":"John", "age":30}"#.to_string(),
    };
    let row = test.to_row();
    assert_row(&row);
    let schema = ToRowOwned::schema();
    assert_schema(&schema);
    let row2 = test.into_row();
    assert_row(&row2);
}

#[derive(ToRow, Schema)]
struct ToRowRef<'a> {
    my_value: &'a i32,
    #[col(name = "string_value", datatype = "string", semantic = "tag")]
    my_string: &'a String,
    my_bool: &'a bool,
    my_float: &'a f32,
    #[col(
        name = "timestamp_value",
        semantic = "Timestamp",
        datatype = "TimestampMillisecond"
    )]
    my_timestamp: &'a i64,
    #[col(name = "json_value", datatype = "json")]
    my_json: &'a str,
}

#[test]
fn test_to_row_ref() {
    let string = "test".to_string();
    let test = ToRowRef {
        my_value: &1,
        my_string: &string,
        my_bool: &true,
        my_float: &1.0,
        my_timestamp: &1718563200000,
        my_json: r#"{"name":"John", "age":30}"#,
    };
    let row = test.to_row();
    assert_row(&row);
    let schema = ToRowRef::schema();
    assert_schema(&schema);
}

#[derive(ToRow, IntoRow)]
struct ToRowOptional {
    my_value: Option<i32>,
    #[col(name = "string_value", datatype = "string", semantic = "tag")]
    my_string: Option<String>,
    my_bool: Option<bool>,
    my_float: Option<f32>,
    #[col(
        name = "timestamp_value",
        semantic = "Timestamp",
        datatype = "TimestampMillisecond"
    )]
    my_timestamp: i64,
}

fn assert_row_optional(row: &Row) {
    assert_eq!(row.values.len(), 5);
    assert_eq!(row.values[0].value_data, None);
    assert_eq!(row.values[1].value_data, None);
    assert_eq!(row.values[2].value_data, None);
    assert_eq!(row.values[3].value_data, None);
    assert_eq!(
        row.values[4].value_data,
        Some(greptime_proto::v1::value::ValueData::TimestampMillisecondValue(1718563200000))
    );
}

#[test]
fn test_to_row_optional() {
    let test = ToRowOptional {
        my_value: None,
        my_string: None,
        my_bool: None,
        my_float: None,
        my_timestamp: 1718563200000,
    };

    let row = test.to_row();
    assert_row_optional(&row);
    let row2 = test.into_row();
    assert_row_optional(&row2);
}

fn assert_row(row: &Row) {
    assert_eq!(row.values.len(), 6);
    assert_eq!(
        row.values[0].value_data,
        Some(greptime_proto::v1::value::ValueData::I32Value(1))
    );
    assert_eq!(
        row.values[1].value_data,
        Some(greptime_proto::v1::value::ValueData::StringValue(
            "test".to_string()
        ))
    );
    assert_eq!(
        row.values[2].value_data,
        Some(greptime_proto::v1::value::ValueData::BoolValue(true))
    );
    assert_eq!(
        row.values[3].value_data,
        Some(greptime_proto::v1::value::ValueData::F32Value(1.0))
    );
    assert_eq!(
        row.values[4].value_data,
        Some(greptime_proto::v1::value::ValueData::TimestampMillisecondValue(1718563200000))
    );
}

fn assert_schema(schema: &[ColumnSchema]) {
    assert_eq!(schema.len(), 6);
    assert_eq!(schema[0].column_name, "my_value");
    assert_eq!(schema[0].datatype, ColumnDataType::Int32 as i32);
    assert_eq!(schema[0].semantic_type, SemanticType::Field as i32);
    assert_eq!(schema[1].column_name, "string_value");
    assert_eq!(schema[1].datatype, ColumnDataType::String as i32);
    assert_eq!(schema[1].semantic_type, SemanticType::Tag as i32);
    assert_eq!(schema[2].column_name, "my_bool");
    assert_eq!(schema[2].datatype, ColumnDataType::Boolean as i32);
    assert_eq!(schema[2].semantic_type, SemanticType::Field as i32);
    assert_eq!(schema[3].column_name, "my_float");
    assert_eq!(schema[3].datatype, ColumnDataType::Float32 as i32);
    assert_eq!(schema[3].semantic_type, SemanticType::Field as i32);
    assert_eq!(schema[4].column_name, "timestamp_value");
    assert_eq!(
        schema[4].datatype,
        ColumnDataType::TimestampMillisecond as i32
    );
    assert_eq!(schema[4].semantic_type, SemanticType::Timestamp as i32);
    assert_eq!(schema[5].column_name, "json_value");
    assert_eq!(schema[5].datatype, ColumnDataType::Json as i32);
    assert_eq!(schema[5].semantic_type, SemanticType::Field as i32);
    assert_eq!(
        schema[5].datatype_extension,
        Some(ColumnDataTypeExtension {
            type_ext: Some(TypeExt::JsonType(JsonTypeExtension::JsonBinary as i32))
        })
    );
}

#[derive(Schema)]
#[allow(dead_code)]
struct AllSupportedTypes {
    f_bool: bool,
    f_i8: i8,
    f_i16: i16,
    f_i32: i32,
    f_i64: i64,
    f_u8: u8,
    f_u16: u16,
    f_u32: u32,
    f_u64: u64,
    f_f32: f32,
    f_f64: f64,
    #[col(datatype = "string", semantic = "tag")]
    f_string: String,
    #[col(datatype = "date")]
    f_date: i32,
    #[col(datatype = "datetime")]
    f_datetime: i64,
    #[col(datatype = "TimestampSecond", semantic = "timestamp")]
    f_ts_s: i64,
    #[col(datatype = "TimestampMillisecond")]
    f_ts_ms: i64,
    #[col(datatype = "TimestampMicrosecond")]
    f_ts_us: i64,
    #[col(datatype = "TimestampNanosecond")]
    f_ts_ns: i64,
    #[col(datatype = "TimeSecond")]
    f_t_s: i32,
    #[col(datatype = "TimeMillisecond")]
    f_t_ms: i32,
    #[col(datatype = "TimeMicrosecond")]
    f_t_us: i64,
    #[col(datatype = "TimeNanosecond")]
    f_t_ns: i64,
    #[col(datatype = "json")]
    f_json: String,
}

#[test]
fn test_schema_discriminant_parity_with_proto() {
    let schema = AllSupportedTypes::schema();
    let expected: &[(&str, ColumnDataType, SemanticType)] = &[
        ("f_bool", ColumnDataType::Boolean, SemanticType::Field),
        ("f_i8", ColumnDataType::Int8, SemanticType::Field),
        ("f_i16", ColumnDataType::Int16, SemanticType::Field),
        ("f_i32", ColumnDataType::Int32, SemanticType::Field),
        ("f_i64", ColumnDataType::Int64, SemanticType::Field),
        ("f_u8", ColumnDataType::Uint8, SemanticType::Field),
        ("f_u16", ColumnDataType::Uint16, SemanticType::Field),
        ("f_u32", ColumnDataType::Uint32, SemanticType::Field),
        ("f_u64", ColumnDataType::Uint64, SemanticType::Field),
        ("f_f32", ColumnDataType::Float32, SemanticType::Field),
        ("f_f64", ColumnDataType::Float64, SemanticType::Field),
        ("f_string", ColumnDataType::String, SemanticType::Tag),
        ("f_date", ColumnDataType::Date, SemanticType::Field),
        ("f_datetime", ColumnDataType::Datetime, SemanticType::Field),
        (
            "f_ts_s",
            ColumnDataType::TimestampSecond,
            SemanticType::Timestamp,
        ),
        (
            "f_ts_ms",
            ColumnDataType::TimestampMillisecond,
            SemanticType::Field,
        ),
        (
            "f_ts_us",
            ColumnDataType::TimestampMicrosecond,
            SemanticType::Field,
        ),
        (
            "f_ts_ns",
            ColumnDataType::TimestampNanosecond,
            SemanticType::Field,
        ),
        ("f_t_s", ColumnDataType::TimeSecond, SemanticType::Field),
        (
            "f_t_ms",
            ColumnDataType::TimeMillisecond,
            SemanticType::Field,
        ),
        (
            "f_t_us",
            ColumnDataType::TimeMicrosecond,
            SemanticType::Field,
        ),
        (
            "f_t_ns",
            ColumnDataType::TimeNanosecond,
            SemanticType::Field,
        ),
        ("f_json", ColumnDataType::Json, SemanticType::Field),
    ];

    assert_eq!(schema.len(), expected.len());
    for (col, (name, dt, st)) in schema.iter().zip(expected.iter()) {
        assert_eq!(col.column_name, *name);
        assert_eq!(col.datatype, *dt as i32, "mismatch for {name}");
        assert_eq!(col.semantic_type, *st as i32, "mismatch for {name}");
    }
    assert_eq!(
        schema.last().unwrap().datatype_extension,
        Some(ColumnDataTypeExtension {
            type_ext: Some(TypeExt::JsonType(JsonTypeExtension::JsonBinary as i32))
        })
    );
}
