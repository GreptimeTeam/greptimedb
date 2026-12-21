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

use datatypes::prelude::ConcreteDataType;
use datatypes::schema::Schema;
use opensrv_mysql::{ColumnFlags, ColumnType};
use servers::mysql::writer::{create_mysql_column, create_mysql_column_def};

use crate::mysql::{TestingData, all_datatype_testing_data};

/// Round-trip: every column schema in `all_datatype_testing_data()` must produce
/// a column definition whose type and name match the expected values.
#[test]
fn test_create_mysql_column_def() {
    let TestingData {
        column_schemas,
        mysql_columns_def,
        ..
    } = all_datatype_testing_data();
    let schema = Arc::new(Schema::new(column_schemas.clone()));
    let columns_def = create_mysql_column_def(&schema).unwrap();
    assert_eq!(
        column_schemas.len(),
        columns_def.len(),
        "column count must match"
    );

    for (i, column_def) in columns_def.iter().enumerate() {
        assert_eq!(
            column_schemas[i].name, column_def.column,
            "column name mismatch at index {i}"
        );
        assert_eq!(
            mysql_columns_def[i], column_def.coltype,
            "column type mismatch at index {i} ({})",
            column_schemas[i].name
        );
    }
}

/// Verify every concrete data type maps to the correct MySQL column type.
#[test]
fn test_create_mysql_column_type_mapping() {
    let cases: &[(&str, ConcreteDataType, ColumnType)] = &[
        (
            "null_col",
            ConcreteDataType::null_datatype(),
            ColumnType::MYSQL_TYPE_NULL,
        ),
        (
            "bool_col",
            ConcreteDataType::boolean_datatype(),
            ColumnType::MYSQL_TYPE_TINY,
        ),
        (
            "int8_col",
            ConcreteDataType::int8_datatype(),
            ColumnType::MYSQL_TYPE_TINY,
        ),
        (
            "int16_col",
            ConcreteDataType::int16_datatype(),
            ColumnType::MYSQL_TYPE_SHORT,
        ),
        (
            "int32_col",
            ConcreteDataType::int32_datatype(),
            ColumnType::MYSQL_TYPE_LONG,
        ),
        (
            "int64_col",
            ConcreteDataType::int64_datatype(),
            ColumnType::MYSQL_TYPE_LONGLONG,
        ),
        (
            "uint8_col",
            ConcreteDataType::uint8_datatype(),
            ColumnType::MYSQL_TYPE_TINY,
        ),
        (
            "uint16_col",
            ConcreteDataType::uint16_datatype(),
            ColumnType::MYSQL_TYPE_SHORT,
        ),
        (
            "uint32_col",
            ConcreteDataType::uint32_datatype(),
            ColumnType::MYSQL_TYPE_LONG,
        ),
        (
            "uint64_col",
            ConcreteDataType::uint64_datatype(),
            ColumnType::MYSQL_TYPE_LONGLONG,
        ),
        (
            "float32_col",
            ConcreteDataType::float32_datatype(),
            ColumnType::MYSQL_TYPE_FLOAT,
        ),
        (
            "float64_col",
            ConcreteDataType::float64_datatype(),
            ColumnType::MYSQL_TYPE_DOUBLE,
        ),
        (
            "string_col",
            ConcreteDataType::string_datatype(),
            ColumnType::MYSQL_TYPE_VARCHAR,
        ),
        (
            "binary_col",
            ConcreteDataType::binary_datatype(),
            ColumnType::MYSQL_TYPE_VARCHAR,
        ),
        (
            "ts_s_col",
            ConcreteDataType::timestamp_second_datatype(),
            ColumnType::MYSQL_TYPE_TIMESTAMP,
        ),
        (
            "ts_ms_col",
            ConcreteDataType::timestamp_millisecond_datatype(),
            ColumnType::MYSQL_TYPE_TIMESTAMP,
        ),
        (
            "ts_us_col",
            ConcreteDataType::timestamp_microsecond_datatype(),
            ColumnType::MYSQL_TYPE_TIMESTAMP,
        ),
        (
            "ts_ns_col",
            ConcreteDataType::timestamp_nanosecond_datatype(),
            ColumnType::MYSQL_TYPE_TIMESTAMP,
        ),
        (
            "date_col",
            ConcreteDataType::date_datatype(),
            ColumnType::MYSQL_TYPE_DATE,
        ),
        (
            "time_s_col",
            ConcreteDataType::time_second_datatype(),
            ColumnType::MYSQL_TYPE_TIME,
        ),
        (
            "time_ms_col",
            ConcreteDataType::time_millisecond_datatype(),
            ColumnType::MYSQL_TYPE_TIME,
        ),
        (
            "time_us_col",
            ConcreteDataType::time_microsecond_datatype(),
            ColumnType::MYSQL_TYPE_TIME,
        ),
        (
            "time_ns_col",
            ConcreteDataType::time_nanosecond_datatype(),
            ColumnType::MYSQL_TYPE_TIME,
        ),
        (
            "interval_ym",
            ConcreteDataType::interval_year_month_datatype(),
            ColumnType::MYSQL_TYPE_VARCHAR,
        ),
        (
            "interval_dt",
            ConcreteDataType::interval_day_time_datatype(),
            ColumnType::MYSQL_TYPE_VARCHAR,
        ),
        (
            "interval_mdn",
            ConcreteDataType::interval_month_day_nano_datatype(),
            ColumnType::MYSQL_TYPE_VARCHAR,
        ),
        (
            "decimal_col",
            ConcreteDataType::decimal128_datatype(10, 2),
            ColumnType::MYSQL_TYPE_DECIMAL,
        ),
    ];

    for (col_name, data_type, expected_type) in cases {
        let col = create_mysql_column(data_type, col_name)
            .unwrap_or_else(|_| panic!("create_mysql_column failed for {col_name}"));
        assert_eq!(
            *expected_type, col.coltype,
            "type mismatch for column '{col_name}'"
        );
        assert_eq!(*col_name, col.column, "name mismatch for '{col_name}'");
    }
}

/// Unsigned integer types must carry `UNSIGNED_FLAG`; all other types must not.
#[test]
fn test_create_mysql_column_unsigned_flags() {
    let unsigned_types: &[(&str, ConcreteDataType)] = &[
        ("u8", ConcreteDataType::uint8_datatype()),
        ("u16", ConcreteDataType::uint16_datatype()),
        ("u32", ConcreteDataType::uint32_datatype()),
        ("u64", ConcreteDataType::uint64_datatype()),
    ];
    for (name, dt) in unsigned_types {
        let col = create_mysql_column(dt, name).unwrap();
        assert!(
            col.colflags.contains(ColumnFlags::UNSIGNED_FLAG),
            "UNSIGNED_FLAG must be set for {name}"
        );
    }

    let signed_types: &[(&str, ConcreteDataType)] = &[
        ("i8", ConcreteDataType::int8_datatype()),
        ("i16", ConcreteDataType::int16_datatype()),
        ("i32", ConcreteDataType::int32_datatype()),
        ("i64", ConcreteDataType::int64_datatype()),
        ("f32", ConcreteDataType::float32_datatype()),
        ("f64", ConcreteDataType::float64_datatype()),
        ("str", ConcreteDataType::string_datatype()),
        ("ts", ConcreteDataType::timestamp_millisecond_datatype()),
        ("bool", ConcreteDataType::boolean_datatype()),
        ("date", ConcreteDataType::date_datatype()),
    ];
    for (name, dt) in signed_types {
        let col = create_mysql_column(dt, name).unwrap();
        assert!(
            !col.colflags.contains(ColumnFlags::UNSIGNED_FLAG),
            "UNSIGNED_FLAG must NOT be set for {name}"
        );
    }
}
