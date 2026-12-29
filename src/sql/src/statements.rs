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

pub mod admin;
pub mod alter;
pub mod comment;
pub mod copy;
pub mod create;
pub mod cursor;
pub mod delete;
pub mod describe;
pub mod drop;
pub mod explain;
pub mod insert;
pub mod kill;
mod option_map;
pub mod query;
pub mod set_variables;
pub mod show;
pub mod statement;
pub mod tql;
pub(crate) mod transform;
pub mod truncate;

use std::sync::Arc;

use api::v1::column_def::try_as_column_def;
use common_sql::default_constraint::parse_column_default_constraint;
use common_time::timezone::Timezone;
use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
use datatypes::json::JsonSettings;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{COMMENT_KEY, ColumnSchema};
use datatypes::types::json_type::JsonNativeType;
use datatypes::types::{Decimal128Type, JsonFormat, JsonType, TimestampType};
use datatypes::value::Value;
use snafu::{OptionExt, ResultExt, ensure};
use sqlparser::ast::{ExactNumberInfo, Ident};

use crate::ast::{
    ColumnDef, ColumnOption, DataType as SqlDataType, ObjectNamePartExt, TimezoneInfo,
    Value as SqlValue,
};
use crate::error::{
    self, ConvertToGrpcDataTypeSnafu, ConvertValueSnafu, Result, SetCompressionOptionSnafu,
    SetFulltextOptionSnafu, SetSkippingIndexOptionSnafu, SqlCommonSnafu,
};
use crate::statements::create::Column;
pub use crate::statements::option_map::OptionMap;
pub(crate) use crate::statements::transform::transform_statements;

const VECTOR_TYPE_NAME: &str = "VECTOR";
const JSON2_TYPE_NAME: &str = "JSON2";

pub fn value_to_sql_value(val: &Value) -> Result<SqlValue> {
    Ok(match val {
        Value::Int8(v) => SqlValue::Number(v.to_string(), false),
        Value::UInt8(v) => SqlValue::Number(v.to_string(), false),
        Value::Int16(v) => SqlValue::Number(v.to_string(), false),
        Value::UInt16(v) => SqlValue::Number(v.to_string(), false),
        Value::Int32(v) => SqlValue::Number(v.to_string(), false),
        Value::UInt32(v) => SqlValue::Number(v.to_string(), false),
        Value::Int64(v) => SqlValue::Number(v.to_string(), false),
        Value::UInt64(v) => SqlValue::Number(v.to_string(), false),
        Value::Float32(v) => SqlValue::Number(v.to_string(), false),
        Value::Float64(v) => SqlValue::Number(v.to_string(), false),
        Value::Boolean(b) => SqlValue::Boolean(*b),
        Value::Date(d) => SqlValue::SingleQuotedString(d.to_string()),
        Value::Timestamp(ts) => SqlValue::SingleQuotedString(ts.to_iso8601_string()),
        Value::String(s) => SqlValue::SingleQuotedString(s.as_utf8().to_string()),
        Value::Null => SqlValue::Null,
        // TODO(dennis): supports binary
        _ => return ConvertValueSnafu { value: val.clone() }.fail(),
    })
}

/// Return true when the `ColumnDef` options contain primary key
pub fn has_primary_key_option(column_def: &ColumnDef) -> bool {
    column_def
        .options
        .iter()
        .any(|options| matches!(options.option, ColumnOption::PrimaryKey(..)))
}

/// Create a `ColumnSchema` from `Column`.
pub fn column_to_schema(
    column: &Column,
    time_index: &str,
    timezone: Option<&Timezone>,
) -> Result<ColumnSchema> {
    build_column_schema(column, column.name().value == time_index, timezone)
}

fn build_column_schema(
    column: &Column,
    is_time_index: bool,
    timezone: Option<&Timezone>,
) -> Result<ColumnSchema> {
    let is_nullable = column
        .options()
        .iter()
        .all(|o| !matches!(o.option, ColumnOption::NotNull))
        && !is_time_index;

    let name = column.name().value.clone();
    let data_type = sql_data_type_to_concrete_data_type(column.data_type())?;
    let default_constraint =
        parse_column_default_constraint(&name, &data_type, column.options(), timezone)
            .context(SqlCommonSnafu)?;

    let mut column_schema = ColumnSchema::new(name, data_type, is_nullable)
        .with_time_index(is_time_index)
        .with_default_constraint(default_constraint)
        .context(error::InvalidDefaultSnafu {
            column: &column.name().value,
        })?;

    if let Some(ColumnOption::Comment(c)) = column.options().iter().find_map(|o| {
        if matches!(o.option, ColumnOption::Comment(_)) {
            Some(&o.option)
        } else {
            None
        }
    }) {
        let _ = column_schema
            .mut_metadata()
            .insert(COMMENT_KEY.to_string(), c.clone());
    }

    if let Some(options) = column.extensions.build_fulltext_options()? {
        column_schema = column_schema
            .with_fulltext_options(options)
            .context(SetFulltextOptionSnafu)?;
    }

    if let Some(options) = column.extensions.build_skipping_index_options()? {
        column_schema = column_schema
            .with_skipping_options(options)
            .context(SetSkippingIndexOptionSnafu)?;
    }

    #[cfg(feature = "enterprise")]
    if let Some(precision) = column.extensions.hll_precision {
        column_schema
            .set_hll_options(&datatypes::schema::HllOptions { precision })
            .context(error::SetSketchOptionSnafu)?;
    }
    #[cfg(feature = "enterprise")]
    if let Some(capacity) = column.extensions.mg_capacity {
        column_schema
            .set_mg_options(&datatypes::schema::MgOptions { capacity })
            .context(error::SetSketchOptionSnafu)?;
    }
    #[cfg(feature = "enterprise")]
    if let Some(capacity) = column.extensions.kll_capacity {
        column_schema
            .set_kll_options(&datatypes::schema::KllOptions { capacity })
            .context(error::SetSketchOptionSnafu)?;
    }

    if let Some(options) = column.extensions.build_compression_options()? {
        column_schema = column_schema
            .with_compression_options(options)
            .context(SetCompressionOptionSnafu)?;
    }

    column_schema.set_inverted_index(column.extensions.inverted_index_options.is_some());

    set_json2_extension(&mut column_schema, column)?;

    if let Some(options) = &column.extensions.path_index_options {
        ensure!(
            column_schema.data_type.is_json2()
                && !is_time_index
                && !has_primary_key_option(&column.column_def),
            error::InvalidColumnOptionSnafu {
                name: column.name().to_string(),
                msg: "PATHS INDEX is only supported on JSON2 field columns",
            }
        );
        ensure!(
            options.false_positive_rate_in_10000
                == datatypes::schema::SkippingIndexOptions::default().false_positive_rate_in_10000,
            error::InvalidColumnOptionSnafu {
                name: column.name().to_string(),
                msg: "PATHS INDEX backend options are not configurable",
            }
        );
        column_schema
            .set_path_index_options(options)
            .map_err(|error| {
                error::InvalidColumnOptionSnafu {
                    name: column.name().to_string(),
                    msg: format!("invalid PATHS INDEX options: {error}"),
                }
                .build()
            })?;
    }

    Ok(column_schema)
}

/// Attaches extension metadata and settings to JSON2 columns.
fn set_json2_extension(column_schema: &mut ColumnSchema, column: &Column) -> Result<()> {
    if !column_schema.data_type.is_json2() {
        return Ok(());
    }

    let settings = column
        .extensions
        .build_json_settings()?
        .unwrap_or_else(JsonSettings::new_v2);
    if let Some(extension) = json2_extension(column.data_type(), settings) {
        column_schema.with_extension_type(&extension);
    }

    Ok(())
}

/// Converts a SQL [`Column`] to a `ColumnDef` in gRPC proto.
///
/// Shares `build_column_schema` with [`column_to_schema`], so ALTER TABLE ADD COLUMN keeps every
/// column option that CREATE TABLE keeps.
pub fn sql_col_to_grpc_col_def(
    column: &Column,
    timezone: Option<&Timezone>,
) -> Result<api::v1::ColumnDef> {
    // ADD COLUMN cannot add a time index.
    let column_schema = build_column_schema(column, false, timezone)?;
    let is_primary_key = column
        .options()
        .iter()
        .any(|o| matches!(o.option, ColumnOption::PrimaryKey(..)));
    try_as_column_def(&column_schema, is_primary_key).context(ConvertToGrpcDataTypeSnafu)
}

fn json2_extension(data_type: &SqlDataType, settings: JsonSettings) -> Option<Json2ExtensionType> {
    let SqlDataType::Custom(name, _) = data_type else {
        return None;
    };
    if !name.0.first().is_some_and(|name| {
        name.to_string_unquoted()
            .eq_ignore_ascii_case(JSON2_TYPE_NAME)
    }) {
        return None;
    }

    Some(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
        settings,
    ))))
}

pub fn sql_data_type_to_concrete_data_type(data_type: &SqlDataType) -> Result<ConcreteDataType> {
    match data_type {
        SqlDataType::BigInt(_) | SqlDataType::Int64 => Ok(ConcreteDataType::int64_datatype()),
        SqlDataType::BigIntUnsigned(_) | SqlDataType::UInt64 => {
            Ok(ConcreteDataType::uint64_datatype())
        }
        SqlDataType::Int(_) | SqlDataType::Integer(_) => Ok(ConcreteDataType::int32_datatype()),
        SqlDataType::IntUnsigned(_) | SqlDataType::UnsignedInteger => {
            Ok(ConcreteDataType::uint32_datatype())
        }
        SqlDataType::SmallInt(_) => Ok(ConcreteDataType::int16_datatype()),
        SqlDataType::SmallIntUnsigned(_) => Ok(ConcreteDataType::uint16_datatype()),
        SqlDataType::TinyInt(_) | SqlDataType::Int8(_) => Ok(ConcreteDataType::int8_datatype()),
        SqlDataType::TinyIntUnsigned(_) | SqlDataType::Int8Unsigned(_) => {
            Ok(ConcreteDataType::uint8_datatype())
        }
        SqlDataType::Char(_)
        | SqlDataType::Varchar(_)
        | SqlDataType::Text
        | SqlDataType::TinyText
        | SqlDataType::MediumText
        | SqlDataType::LongText
        | SqlDataType::String(_) => Ok(ConcreteDataType::string_datatype()),
        SqlDataType::Float(_) => Ok(ConcreteDataType::float32_datatype()),
        SqlDataType::Double(_) | SqlDataType::Float64 => Ok(ConcreteDataType::float64_datatype()),
        SqlDataType::Boolean => Ok(ConcreteDataType::boolean_datatype()),
        SqlDataType::Date => Ok(ConcreteDataType::date_datatype()),
        SqlDataType::Binary(_)
        | SqlDataType::Blob(_)
        | SqlDataType::Bytea
        | SqlDataType::Varbinary(_) => Ok(ConcreteDataType::binary_datatype()),
        SqlDataType::Datetime(_) => Ok(ConcreteDataType::timestamp_microsecond_datatype()),
        SqlDataType::Timestamp(precision, _) => Ok(precision
            .as_ref()
            .map(|v| TimestampType::try_from(*v))
            .transpose()
            .map_err(|_| {
                error::SqlTypeNotSupportedSnafu {
                    t: data_type.clone(),
                }
                .build()
            })?
            .map(|t| ConcreteDataType::timestamp_datatype(t.unit()))
            .unwrap_or(ConcreteDataType::timestamp_millisecond_datatype())),
        SqlDataType::Interval { .. } => Ok(ConcreteDataType::interval_month_day_nano_datatype()),
        SqlDataType::Decimal(exact_info) => {
            let (precision, scale) = match exact_info {
                ExactNumberInfo::None => return Ok(ConcreteDataType::decimal128_default_datatype()),
                // refer to https://dev.mysql.com/doc/refman/8.0/en/fixed-point-types.html
                // In standard SQL, the syntax DECIMAL(M) is equivalent to DECIMAL(M,0).
                ExactNumberInfo::Precision(p) => (*p, 0),
                ExactNumberInfo::PrecisionAndScale(p, s) => (*p, *s),
            };
            Decimal128Type::try_new(precision, scale)
                .map(ConcreteDataType::Decimal128)
                .with_context(|| error::SqlTypeNotSupportedSnafu {
                    t: data_type.clone(),
                })
        }
        SqlDataType::JSON => Ok(ConcreteDataType::Json(JsonType::new(JsonFormat::Jsonb))),
        // Vector type and JSON2 type
        SqlDataType::Custom(name, args) if name.0.len() == 1 => {
            let name = name.0[0].to_string_unquoted().to_ascii_uppercase();
            match name.as_str() {
                VECTOR_TYPE_NAME if args.len() == 1 => {
                    let dim = &args[0];
                    let dim = dim.parse().map_err(|e| {
                        error::ParseSqlValueSnafu {
                            msg: format!("Failed to parse vector dimension '{}': {}", dim, e),
                        }
                        .build()
                    })?;
                    Ok(ConcreteDataType::vector_datatype(dim))
                }
                JSON2_TYPE_NAME if args.is_empty() => {
                    // Null leaves the native type unresolved in the table schema. Path hints
                    // live in column metadata, so each scan can request its own projection.
                    let format = JsonFormat::Json2(Arc::new(JsonNativeType::Null));
                    Ok(ConcreteDataType::Json(JsonType::new(format)))
                }
                _ => error::SqlTypeNotSupportedSnafu {
                    t: data_type.clone(),
                }
                .fail(),
            }
        }
        _ => error::SqlTypeNotSupportedSnafu {
            t: data_type.clone(),
        }
        .fail(),
    }
}

pub fn concrete_data_type_to_sql_data_type(data_type: &ConcreteDataType) -> Result<SqlDataType> {
    match data_type {
        ConcreteDataType::Int64(_) => Ok(SqlDataType::BigInt(None)),
        ConcreteDataType::UInt64(_) => Ok(SqlDataType::BigIntUnsigned(None)),
        ConcreteDataType::Int32(_) => Ok(SqlDataType::Int(None)),
        ConcreteDataType::UInt32(_) => Ok(SqlDataType::IntUnsigned(None)),
        ConcreteDataType::Int16(_) => Ok(SqlDataType::SmallInt(None)),
        ConcreteDataType::UInt16(_) => Ok(SqlDataType::SmallIntUnsigned(None)),
        ConcreteDataType::Int8(_) => Ok(SqlDataType::TinyInt(None)),
        ConcreteDataType::UInt8(_) => Ok(SqlDataType::TinyIntUnsigned(None)),
        ConcreteDataType::String(_) => Ok(SqlDataType::String(None)),
        ConcreteDataType::Float32(_) => Ok(SqlDataType::Float(ExactNumberInfo::None)),
        ConcreteDataType::Float64(_) => Ok(SqlDataType::Double(ExactNumberInfo::None)),
        ConcreteDataType::Boolean(_) => Ok(SqlDataType::Boolean),
        ConcreteDataType::Date(_) => Ok(SqlDataType::Date),
        ConcreteDataType::Timestamp(ts_type) => Ok(SqlDataType::Timestamp(
            Some(ts_type.precision()),
            TimezoneInfo::None,
        )),
        ConcreteDataType::Time(time_type) => Ok(SqlDataType::Time(
            Some(time_type.precision()),
            TimezoneInfo::None,
        )),
        ConcreteDataType::Interval(_) => Ok(SqlDataType::Interval {
            fields: None,
            precision: None,
        }),
        ConcreteDataType::Binary(_) => Ok(SqlDataType::Varbinary(None)),
        ConcreteDataType::Decimal128(d) => Ok(SqlDataType::Decimal(
            ExactNumberInfo::PrecisionAndScale(d.precision() as u64, d.scale() as i64),
        )),
        ConcreteDataType::Json(_) => Ok(SqlDataType::JSON),
        ConcreteDataType::Vector(v) => Ok(SqlDataType::Custom(
            vec![Ident::new(VECTOR_TYPE_NAME)].into(),
            vec![v.dim.to_string()],
        )),
        ConcreteDataType::Duration(_)
        | ConcreteDataType::Null(_)
        | ConcreteDataType::List(_)
        | ConcreteDataType::Struct(_)
        | ConcreteDataType::Dictionary(_) => error::ConcreteTypeNotSupportedSnafu {
            t: data_type.clone(),
        }
        .fail(),
    }
}

#[cfg(test)]
mod tests {
    use api::v1::{ColumnDataType, SemanticType};
    use datatypes::schema::{
        COLUMN_FULLTEXT_OPT_KEY_ANALYZER, COLUMN_FULLTEXT_OPT_KEY_CASE_SENSITIVE,
        ColumnDefaultConstraint, FulltextAnalyzer,
    };
    use sqlparser::ast::{ColumnOptionDef, Expr, PrimaryKeyConstraint};

    use super::*;
    use crate::ast::TimezoneInfo;
    use crate::statements::ColumnOption;
    use crate::statements::create::ColumnExtensions;

    fn check_type(sql_type: SqlDataType, data_type: ConcreteDataType) {
        assert_eq!(
            data_type,
            sql_data_type_to_concrete_data_type(&sql_type).unwrap()
        );
    }

    #[test]
    pub fn test_sql_data_type_to_concrete_data_type() {
        check_type(
            SqlDataType::BigInt(None),
            ConcreteDataType::int64_datatype(),
        );
        check_type(SqlDataType::Int(None), ConcreteDataType::int32_datatype());
        check_type(
            SqlDataType::Integer(None),
            ConcreteDataType::int32_datatype(),
        );
        check_type(
            SqlDataType::SmallInt(None),
            ConcreteDataType::int16_datatype(),
        );
        check_type(SqlDataType::Char(None), ConcreteDataType::string_datatype());
        check_type(
            SqlDataType::Varchar(None),
            ConcreteDataType::string_datatype(),
        );
        check_type(SqlDataType::Text, ConcreteDataType::string_datatype());
        check_type(
            SqlDataType::String(None),
            ConcreteDataType::string_datatype(),
        );
        check_type(
            SqlDataType::Float(ExactNumberInfo::None),
            ConcreteDataType::float32_datatype(),
        );
        check_type(
            SqlDataType::Double(ExactNumberInfo::None),
            ConcreteDataType::float64_datatype(),
        );
        check_type(SqlDataType::Boolean, ConcreteDataType::boolean_datatype());
        check_type(SqlDataType::Date, ConcreteDataType::date_datatype());
        check_type(
            SqlDataType::Timestamp(None, TimezoneInfo::None),
            ConcreteDataType::timestamp_millisecond_datatype(),
        );
        check_type(
            SqlDataType::Varbinary(None),
            ConcreteDataType::binary_datatype(),
        );
        check_type(
            SqlDataType::BigIntUnsigned(None),
            ConcreteDataType::uint64_datatype(),
        );
        check_type(SqlDataType::UInt64, ConcreteDataType::uint64_datatype());
        check_type(
            SqlDataType::IntUnsigned(None),
            ConcreteDataType::uint32_datatype(),
        );
        check_type(
            SqlDataType::SmallIntUnsigned(None),
            ConcreteDataType::uint16_datatype(),
        );
        check_type(
            SqlDataType::TinyIntUnsigned(None),
            ConcreteDataType::uint8_datatype(),
        );
        check_type(
            SqlDataType::Datetime(None),
            ConcreteDataType::timestamp_microsecond_datatype(),
        );
        check_type(
            SqlDataType::Interval {
                fields: None,
                precision: None,
            },
            ConcreteDataType::interval_month_day_nano_datatype(),
        );
        check_type(SqlDataType::JSON, ConcreteDataType::json_datatype());
        check_type(
            SqlDataType::Custom(
                vec![Ident::new(VECTOR_TYPE_NAME)].into(),
                vec!["3".to_string()],
            ),
            ConcreteDataType::vector_datatype(3),
        );
        check_type(
            SqlDataType::Decimal(ExactNumberInfo::Precision(10)),
            ConcreteDataType::decimal128_datatype(10, 0),
        );
        check_type(
            SqlDataType::Decimal(ExactNumberInfo::PrecisionAndScale(38, 38)),
            ConcreteDataType::decimal128_datatype(38, 38),
        );
    }

    #[test]
    pub fn test_invalid_decimal_to_concrete_data_type() {
        for info in [
            ExactNumberInfo::Precision(0),
            ExactNumberInfo::Precision(39),
            ExactNumberInfo::Precision(266),
            ExactNumberInfo::PrecisionAndScale(65, 30),
            ExactNumberInfo::PrecisionAndScale(266, 2),
            ExactNumberInfo::PrecisionAndScale(5, -1),
            ExactNumberInfo::PrecisionAndScale(5, 6),
        ] {
            let sql_type = SqlDataType::Decimal(info);
            assert!(
                sql_data_type_to_concrete_data_type(&sql_type).is_err(),
                "{sql_type} should be rejected"
            );
        }
    }

    #[test]
    pub fn test_sql_col_to_grpc_col_def() {
        // test basic
        let column = Column {
            column_def: ColumnDef {
                name: "col".into(),
                data_type: SqlDataType::Double(ExactNumberInfo::None),
                options: vec![],
            },
            extensions: ColumnExtensions::default(),
        };

        let grpc_column_def = sql_col_to_grpc_col_def(&column, None).unwrap();

        assert_eq!("col", grpc_column_def.name);
        assert!(grpc_column_def.is_nullable); // nullable when options are empty
        assert_eq!(ColumnDataType::Float64 as i32, grpc_column_def.data_type);
        assert!(grpc_column_def.default_constraint.is_empty());
        assert_eq!(grpc_column_def.semantic_type, SemanticType::Field as i32);

        // An added column is never the time index, whatever its name.
        let column = Column {
            column_def: ColumnDef {
                name: "".into(),
                data_type: SqlDataType::Timestamp(None, TimezoneInfo::None),
                options: vec![],
            },
            extensions: ColumnExtensions::default(),
        };
        let grpc_column_def = sql_col_to_grpc_col_def(&column, None).unwrap();
        assert!(grpc_column_def.is_nullable);
        assert_eq!(grpc_column_def.semantic_type, SemanticType::Field as i32);

        // test not null
        let column = Column {
            column_def: ColumnDef {
                name: "col".into(),
                data_type: SqlDataType::Double(ExactNumberInfo::None),
                options: vec![ColumnOptionDef {
                    name: None,
                    option: ColumnOption::NotNull,
                }],
            },
            extensions: ColumnExtensions::default(),
        };

        let grpc_column_def = sql_col_to_grpc_col_def(&column, None).unwrap();
        assert!(!grpc_column_def.is_nullable);

        // test primary key
        let column = Column {
            column_def: ColumnDef {
                name: "col".into(),
                data_type: SqlDataType::Double(ExactNumberInfo::None),
                options: vec![ColumnOptionDef {
                    name: None,
                    option: ColumnOption::PrimaryKey(PrimaryKeyConstraint {
                        name: None,
                        index_name: None,
                        index_type: None,
                        columns: vec![],
                        index_options: vec![],
                        characteristics: None,
                    }),
                }],
            },
            extensions: ColumnExtensions::default(),
        };

        let grpc_column_def = sql_col_to_grpc_col_def(&column, None).unwrap();
        assert_eq!(grpc_column_def.semantic_type, SemanticType::Tag as i32);
    }

    #[test]
    pub fn test_sql_col_to_grpc_col_def_with_timezone() {
        let column = Column {
            column_def: ColumnDef {
                name: "col".into(),
                // MILLISECOND
                data_type: SqlDataType::Timestamp(Some(3), TimezoneInfo::None),
                options: vec![ColumnOptionDef {
                    name: None,
                    option: ColumnOption::Default(Expr::Value(
                        SqlValue::SingleQuotedString("2024-01-30T00:01:01".to_string()).into(),
                    )),
                }],
            },
            extensions: ColumnExtensions::default(),
        };

        // with timezone "Asia/Shanghai"
        let grpc_column_def = sql_col_to_grpc_col_def(
            &column,
            Some(&Timezone::from_tz_string("Asia/Shanghai").unwrap()),
        )
        .unwrap();
        assert_eq!("col", grpc_column_def.name);
        assert!(grpc_column_def.is_nullable); // nullable when options are empty
        assert_eq!(
            ColumnDataType::TimestampMillisecond as i32,
            grpc_column_def.data_type
        );
        assert!(!grpc_column_def.default_constraint.is_empty());

        let constraint =
            ColumnDefaultConstraint::try_from(&grpc_column_def.default_constraint[..]).unwrap();
        assert!(
            matches!(constraint, ColumnDefaultConstraint::Value(Value::Timestamp(ts))
                         if ts.to_iso8601_string() == "2024-01-29 16:01:01+0000")
        );

        // without timezone
        let grpc_column_def = sql_col_to_grpc_col_def(&column, None).unwrap();
        assert_eq!("col", grpc_column_def.name);
        assert!(grpc_column_def.is_nullable); // nullable when options are empty
        assert_eq!(
            ColumnDataType::TimestampMillisecond as i32,
            grpc_column_def.data_type
        );
        assert!(!grpc_column_def.default_constraint.is_empty());

        let constraint =
            ColumnDefaultConstraint::try_from(&grpc_column_def.default_constraint[..]).unwrap();
        assert!(
            matches!(constraint, ColumnDefaultConstraint::Value(Value::Timestamp(ts))
                         if ts.to_iso8601_string() == "2024-01-30 00:01:01+0000")
        );
    }

    #[test]
    pub fn test_has_primary_key_option() {
        let column_def = ColumnDef {
            name: "col".into(),
            data_type: SqlDataType::Double(ExactNumberInfo::None),
            options: vec![],
        };
        assert!(!has_primary_key_option(&column_def));

        let column_def = ColumnDef {
            name: "col".into(),
            data_type: SqlDataType::Double(ExactNumberInfo::None),
            options: vec![ColumnOptionDef {
                name: None,
                option: ColumnOption::PrimaryKey(PrimaryKeyConstraint {
                    name: None,
                    index_name: None,
                    index_type: None,
                    columns: vec![],
                    index_options: vec![],
                    characteristics: None,
                }),
            }],
        };
        assert!(has_primary_key_option(&column_def));
    }

    #[test]
    pub fn test_column_to_schema() {
        let column_def = Column {
            column_def: ColumnDef {
                name: "col".into(),
                data_type: SqlDataType::Double(ExactNumberInfo::None),
                options: vec![],
            },
            extensions: ColumnExtensions::default(),
        };

        let column_schema = column_to_schema(&column_def, "ts", None).unwrap();

        assert_eq!("col", column_schema.name);
        assert_eq!(
            ConcreteDataType::float64_datatype(),
            column_schema.data_type
        );
        assert!(column_schema.is_nullable());
        assert!(!column_schema.is_time_index());

        let column_schema = column_to_schema(&column_def, "col", None).unwrap();

        assert_eq!("col", column_schema.name);
        assert_eq!(
            ConcreteDataType::float64_datatype(),
            column_schema.data_type
        );
        assert!(!column_schema.is_nullable());
        assert!(column_schema.is_time_index());

        let column_def = Column {
            column_def: ColumnDef {
                name: "col2".into(),
                data_type: SqlDataType::String(None),
                options: vec![
                    ColumnOptionDef {
                        name: None,
                        option: ColumnOption::NotNull,
                    },
                    ColumnOptionDef {
                        name: None,
                        option: ColumnOption::Comment("test comment".to_string()),
                    },
                ],
            },
            extensions: ColumnExtensions::default(),
        };

        let column_schema = column_to_schema(&column_def, "ts", None).unwrap();

        assert_eq!("col2", column_schema.name);
        assert_eq!(ConcreteDataType::string_datatype(), column_schema.data_type);
        assert!(!column_schema.is_nullable());
        assert!(!column_schema.is_time_index());
        assert_eq!(
            column_schema.metadata().get(COMMENT_KEY),
            Some(&"test comment".to_string())
        );
    }

    #[test]
    fn test_new_json2_column_uses_v2_layout() -> std::result::Result<(), Box<dyn std::error::Error>>
    {
        let column = Column {
            column_def: ColumnDef {
                name: "data".into(),
                data_type: SqlDataType::Custom(
                    sqlparser::ast::ObjectName::from(vec!["JSON2".into()]),
                    vec![],
                ),
                options: vec![],
            },
            extensions: ColumnExtensions::default(),
        };

        let schema = column_to_schema(&column, "ts", None)?;
        let metadata: serde_json::Value =
            serde_json::from_str(schema.metadata().get("ARROW:extension:metadata").unwrap())?;
        assert_eq!(Some(2), metadata["layout_version"].as_u64());
        assert_eq!(
            Some(100),
            metadata["json_settings"]["max_auto_expanded_paths"].as_u64()
        );

        let mut hinted = column;
        hinted
            .extensions
            .set_json_settings(datatypes::json::JsonSettings::try_new(
                vec![datatypes::json::JsonTypeHint {
                    path: vec!["kind".to_string()],
                    data_type: ConcreteDataType::string_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                }],
                None,
            )?)?;
        let schema = column_to_schema(&hinted, "ts", None)?;
        assert_eq!(
            ConcreteDataType::json2(JsonNativeType::Null),
            schema.data_type
        );
        let metadata: serde_json::Value =
            serde_json::from_str(schema.metadata().get("ARROW:extension:metadata").unwrap())?;
        assert_eq!(
            Some(100),
            metadata["json_settings"]["max_auto_expanded_paths"].as_u64()
        );
        Ok(())
    }

    #[test]
    fn test_path_index_schema_validation() {
        let mut column = Column {
            column_def: ColumnDef {
                name: "payload".into(),
                data_type: SqlDataType::Custom(
                    sqlparser::ast::ObjectName::from(vec!["JSON2".into()]),
                    vec![],
                ),
                options: vec![],
            },
            extensions: ColumnExtensions {
                path_index_options: Some(datatypes::schema::SkippingIndexOptions::default()),
                ..Default::default()
            },
        };
        assert!(column_to_schema(&column, "ts", None).is_ok());
        assert!(column_to_schema(&column, "payload", None).is_err());
        column.column_def.options.push(ColumnOptionDef {
            name: None,
            option: ColumnOption::PrimaryKey(PrimaryKeyConstraint {
                name: None,
                index_name: None,
                index_type: None,
                columns: vec![],
                index_options: vec![],
                characteristics: None,
            }),
        });
        assert!(column_to_schema(&column, "ts", None).is_err());
        column.column_def.options.clear();
        column.column_def.data_type = SqlDataType::String(None);
        assert!(column_to_schema(&column, "ts", None).is_err());
        column.column_def.data_type = SqlDataType::Custom(
            sqlparser::ast::ObjectName::from(vec!["JSON2".into()]),
            vec![],
        );
        column
            .extensions
            .path_index_options
            .as_mut()
            .unwrap()
            .granularity = 0;
        assert!(column_to_schema(&column, "ts", None).is_err());
    }

    #[test]
    pub fn test_column_to_schema_timestamp_with_timezone() {
        let column = Column {
            column_def: ColumnDef {
                name: "col".into(),
                // MILLISECOND
                data_type: SqlDataType::Timestamp(Some(3), TimezoneInfo::None),
                options: vec![ColumnOptionDef {
                    name: None,
                    option: ColumnOption::Default(Expr::Value(
                        SqlValue::SingleQuotedString("2024-01-30T00:01:01".to_string()).into(),
                    )),
                }],
            },
            extensions: ColumnExtensions::default(),
        };

        // with timezone "Asia/Shanghai"

        let column_schema = column_to_schema(
            &column,
            "ts",
            Some(&Timezone::from_tz_string("Asia/Shanghai").unwrap()),
        )
        .unwrap();

        assert_eq!("col", column_schema.name);
        assert_eq!(
            ConcreteDataType::timestamp_millisecond_datatype(),
            column_schema.data_type
        );
        assert!(column_schema.is_nullable());

        let constraint = column_schema.default_constraint().unwrap();
        assert!(
            matches!(constraint, ColumnDefaultConstraint::Value(Value::Timestamp(ts))
                         if ts.to_iso8601_string() == "2024-01-29 16:01:01+0000")
        );

        // without timezone
        let column_schema = column_to_schema(&column, "ts", None).unwrap();

        assert_eq!("col", column_schema.name);
        assert_eq!(
            ConcreteDataType::timestamp_millisecond_datatype(),
            column_schema.data_type
        );
        assert!(column_schema.is_nullable());

        let constraint = column_schema.default_constraint().unwrap();
        assert!(
            matches!(constraint, ColumnDefaultConstraint::Value(Value::Timestamp(ts))
                         if ts.to_iso8601_string() == "2024-01-30 00:01:01+0000")
        );
    }

    #[test]
    fn test_column_to_schema_with_fulltext() {
        let column = Column {
            column_def: ColumnDef {
                name: "col".into(),
                data_type: SqlDataType::Text,
                options: vec![],
            },
            extensions: ColumnExtensions {
                fulltext_index_options: Some(OptionMap::from([
                    (
                        COLUMN_FULLTEXT_OPT_KEY_ANALYZER.to_string(),
                        "English".to_string(),
                    ),
                    (
                        COLUMN_FULLTEXT_OPT_KEY_CASE_SENSITIVE.to_string(),
                        "true".to_string(),
                    ),
                ])),
                ..Default::default()
            },
        };

        let column_schema = column_to_schema(&column, "ts", None).unwrap();
        assert_eq!("col", column_schema.name);
        assert_eq!(ConcreteDataType::string_datatype(), column_schema.data_type);
        let fulltext_options = column_schema.fulltext_options().unwrap().unwrap();
        assert_eq!(fulltext_options.analyzer, FulltextAnalyzer::English);
        assert!(fulltext_options.case_sensitive);
    }
}
