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

use api::v1::column_data_type_extension::TypeExt;
use api::v1::column_def::{options_from_fulltext, options_from_inverted, options_from_skipping};
use api::v1::{ColumnDataTypeExtension, ColumnOptions, JsonTypeExtension};
use arrow_schema::extension::{
    EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType,
};
use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
use datatypes::json::JsonSettings;
use datatypes::schema::{FulltextOptions, SkippingIndexOptions};
use datatypes::value::Value;
use greptime_proto::v1::value::ValueData;
use greptime_proto::v1::{ColumnDataType, ColumnSchema, SemanticType};
use snafu::{OptionExt, ResultExt, ensure};
use vrl::value::Value as VrlValue;

use crate::error::{
    CoerceIncompatibleTypesSnafu, CoerceJsonTypeToSnafu, CoerceStringToTypeSnafu,
    CoerceTypeToJsonSnafu, CoerceUnsupportedEpochTypeSnafu, ColumnOptionsSnafu, Error,
    InvalidTimestampSnafu, Result, TransformIndexStateMismatchSnafu,
    UnsupportedTypeInPipelineSnafu, VrlRegexValueSnafu,
};
use crate::etl::transform::index::Index;
use crate::etl::transform::transformer::greptime::{
    vrl_value_to_jsonb_value, vrl_value_to_serde_json,
};
use crate::etl::transform::{OnFailure, Transform, TransformIndexOptions};

pub(crate) fn coerce_columns(transform: &Transform) -> Result<Vec<ColumnSchema>> {
    let mut columns = Vec::new();

    for field in transform.fields.iter() {
        let column_name = field.target_or_input_field().to_string();

        let ext = if matches!(transform.type_, ColumnDataType::Binary) {
            Some(ColumnDataTypeExtension {
                type_ext: Some(TypeExt::JsonType(JsonTypeExtension::JsonBinary.into())),
            })
        } else {
            None
        };

        let semantic_type = coerce_semantic_type(transform) as i32;

        let column = ColumnSchema {
            column_name,
            datatype: transform.type_ as i32,
            semantic_type,
            datatype_extension: ext,
            options: coerce_options(transform)?,
        };
        columns.push(column);
    }

    Ok(columns)
}

pub(crate) fn coerce_semantic_type(transform: &Transform) -> SemanticType {
    if transform.tag {
        return SemanticType::Tag;
    }

    match transform.index {
        Some(Index::Tag) => SemanticType::Tag,
        Some(Index::Time) => SemanticType::Timestamp,
        Some(Index::Fulltext) | Some(Index::Skipping) | Some(Index::Inverted) | None => {
            SemanticType::Field
        }
    }
}

fn transform_index_label(index: Option<Index>) -> String {
    index
        .map(|index| index.to_string())
        .unwrap_or_else(|| "none".to_string())
}

fn validate_transform_index_state(transform: &Transform) -> Result<()> {
    let Some(index_options) = transform.index_options.as_ref() else {
        return Ok(());
    };

    let options_index = index_options.index();
    let index = transform.index;
    ensure!(
        index == Some(options_index),
        TransformIndexStateMismatchSnafu {
            index: transform_index_label(index),
            options: options_index.to_string(),
        }
    );

    Ok(())
}

fn build_fulltext_index_options(transform: &Transform) -> Result<FulltextOptions> {
    match transform.index_options.as_ref() {
        None => Ok(FulltextOptions {
            enable: true,
            ..Default::default()
        }),
        Some(TransformIndexOptions::Fulltext(options)) => Ok(options.clone()),
        Some(options) => TransformIndexStateMismatchSnafu {
            index: Index::Fulltext.to_string(),
            options: options.index().to_string(),
        }
        .fail(),
    }
}

fn build_skipping_index_options(transform: &Transform) -> Result<SkippingIndexOptions> {
    match transform.index_options.as_ref() {
        None => Ok(SkippingIndexOptions::default()),
        Some(TransformIndexOptions::Skipping(options)) => Ok(options.clone()),
        Some(options) => TransformIndexStateMismatchSnafu {
            index: Index::Skipping.to_string(),
            options: options.index().to_string(),
        }
        .fail(),
    }
}

fn coerce_options(transform: &Transform) -> Result<Option<ColumnOptions>> {
    validate_transform_index_state(transform)?;

    let mut options = match transform.index {
        Some(Index::Fulltext) => {
            let options = build_fulltext_index_options(transform)?;
            options_from_fulltext(&options).context(ColumnOptionsSnafu)
        }
        Some(Index::Skipping) => {
            let options = build_skipping_index_options(transform)?;
            options_from_skipping(&options).context(ColumnOptionsSnafu)
        }
        Some(Index::Inverted) => Ok(Some(options_from_inverted())),
        _ => Ok(None),
    }?;

    if transform.type_ == ColumnDataType::Json {
        let extension = Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            transform.json_settings.clone().unwrap_or_default(),
        )));
        let options = options.get_or_insert_default();
        options.options.insert(
            EXTENSION_TYPE_NAME_KEY.to_string(),
            Json2ExtensionType::NAME.to_string(),
        );
        if let Some(metadata) = extension.serialize_metadata() {
            options
                .options
                .insert(EXTENSION_TYPE_METADATA_KEY.to_string(), metadata);
        }
    }

    Ok(options)
}

pub(crate) fn coerce_value(
    val: &VrlValue,
    transform: &Transform,
    json_settings: Option<&JsonSettings>,
) -> Result<Option<ValueData>> {
    match val {
        VrlValue::Null => Ok(None),
        VrlValue::Integer(n) => coerce_i64_value(*n, transform),
        VrlValue::Float(n) => coerce_f64_value(n.into_inner(), transform),
        VrlValue::Boolean(b) => coerce_bool_value(*b, transform),
        VrlValue::Bytes(b) => coerce_string_value(String::from_utf8_lossy(b).as_ref(), transform),
        VrlValue::Timestamp(ts) => match transform.type_ {
            ColumnDataType::TimestampNanosecond => Ok(Some(ValueData::TimestampNanosecondValue(
                ts.timestamp_nanos_opt().context(InvalidTimestampSnafu {
                    input: ts.to_rfc3339(),
                })?,
            ))),
            ColumnDataType::TimestampMicrosecond => Ok(Some(ValueData::TimestampMicrosecondValue(
                ts.timestamp_micros(),
            ))),
            ColumnDataType::TimestampMillisecond => Ok(Some(ValueData::TimestampMillisecondValue(
                ts.timestamp_millis(),
            ))),
            ColumnDataType::TimestampSecond => {
                Ok(Some(ValueData::TimestampSecondValue(ts.timestamp())))
            }
            _ => CoerceIncompatibleTypesSnafu {
                msg: "Timestamp can only be coerced to another type",
            }
            .fail(),
        },
        VrlValue::Array(_) | VrlValue::Object(_) => {
            coerce_json_value(val, transform, json_settings)
        }
        VrlValue::Regex(_) => VrlRegexValueSnafu.fail(),
    }
}

fn coerce_bool_value(b: bool, transform: &Transform) -> Result<Option<ValueData>> {
    let val = match transform.type_ {
        ColumnDataType::Int8 => ValueData::I8Value(b as i32),
        ColumnDataType::Int16 => ValueData::I16Value(b as i32),
        ColumnDataType::Int32 => ValueData::I32Value(b as i32),
        ColumnDataType::Int64 => ValueData::I64Value(b as i64),

        ColumnDataType::Uint8 => ValueData::U8Value(b as u32),
        ColumnDataType::Uint16 => ValueData::U16Value(b as u32),
        ColumnDataType::Uint32 => ValueData::U32Value(b as u32),
        ColumnDataType::Uint64 => ValueData::U64Value(b as u64),

        ColumnDataType::Float32 => ValueData::F32Value(if b { 1.0 } else { 0.0 }),
        ColumnDataType::Float64 => ValueData::F64Value(if b { 1.0 } else { 0.0 }),

        ColumnDataType::Boolean => ValueData::BoolValue(b),
        ColumnDataType::String => ValueData::StringValue(b.to_string()),

        ColumnDataType::TimestampNanosecond
        | ColumnDataType::TimestampMicrosecond
        | ColumnDataType::TimestampMillisecond
        | ColumnDataType::TimestampSecond => match transform.on_failure {
            Some(OnFailure::Ignore) => return Ok(None),
            Some(OnFailure::Default) => {
                return CoerceUnsupportedEpochTypeSnafu { ty: "Default" }.fail();
            }
            None => {
                return CoerceUnsupportedEpochTypeSnafu { ty: "Boolean" }.fail();
            }
        },

        ColumnDataType::Binary | ColumnDataType::Json => {
            return CoerceJsonTypeToSnafu {
                ty: transform.type_.as_str_name(),
            }
            .fail();
        }

        _ => {
            return UnsupportedTypeInPipelineSnafu {
                ty: transform.type_.as_str_name(),
            }
            .fail();
        }
    };

    Ok(Some(val))
}

fn handle_coercion_failure(transform: &Transform, error: Error) -> Result<Option<ValueData>> {
    match transform.on_failure {
        Some(OnFailure::Ignore) => Ok(None),
        Some(OnFailure::Default) => match transform.get_default() {
            Some(default) => Ok(Some(default.clone())),
            None => transform.get_type_matched_default_val().map(Some),
        },
        None => Err(error),
    }
}

fn integer_out_of_range<T: std::fmt::Display>(
    value: T,
    transform: &Transform,
) -> Result<Option<ValueData>> {
    handle_coercion_failure(
        transform,
        CoerceIncompatibleTypesSnafu {
            msg: format!(
                "integer value `{value}` is out of range for {}",
                transform.type_.as_str_name()
            ),
        }
        .build(),
    )
}

fn unrepresentable_nan(transform: &Transform) -> Result<Option<ValueData>> {
    handle_coercion_failure(
        transform,
        CoerceIncompatibleTypesSnafu {
            msg: format!(
                "NaN cannot be represented as {}",
                transform.type_.as_str_name()
            ),
        }
        .build(),
    )
}

fn coerce_i64_value(n: i64, transform: &Transform) -> Result<Option<ValueData>> {
    let val = match transform.type_ {
        ColumnDataType::Int8 => match i8::try_from(n) {
            Ok(value) => ValueData::I8Value(value.into()),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Int16 => match i16::try_from(n) {
            Ok(value) => ValueData::I16Value(value.into()),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Int32 => match i32::try_from(n) {
            Ok(value) => ValueData::I32Value(value),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Int64 => ValueData::I64Value(n),

        ColumnDataType::Uint8 => match u8::try_from(n) {
            Ok(value) => ValueData::U8Value(value.into()),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Uint16 => match u16::try_from(n) {
            Ok(value) => ValueData::U16Value(value.into()),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Uint32 => match u32::try_from(n) {
            Ok(value) => ValueData::U32Value(value),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Uint64 => match u64::try_from(n) {
            Ok(value) => ValueData::U64Value(value),
            Err(_) => return integer_out_of_range(n, transform),
        },

        ColumnDataType::Float32 => ValueData::F32Value(n as f32),
        ColumnDataType::Float64 => ValueData::F64Value(n as f64),

        ColumnDataType::Boolean => ValueData::BoolValue(n != 0),
        ColumnDataType::String => ValueData::StringValue(n.to_string()),

        ColumnDataType::TimestampNanosecond => ValueData::TimestampNanosecondValue(n),
        ColumnDataType::TimestampMicrosecond => ValueData::TimestampMicrosecondValue(n),
        ColumnDataType::TimestampMillisecond => ValueData::TimestampMillisecondValue(n),
        ColumnDataType::TimestampSecond => ValueData::TimestampSecondValue(n),

        ColumnDataType::Binary | ColumnDataType::Json => {
            return CoerceJsonTypeToSnafu {
                ty: transform.type_.as_str_name(),
            }
            .fail();
        }

        _ => return Ok(None),
    };

    Ok(Some(val))
}

fn coerce_u64_value(n: u64, transform: &Transform) -> Result<Option<ValueData>> {
    let val = match transform.type_ {
        ColumnDataType::Int8 => match i8::try_from(n) {
            Ok(value) => ValueData::I8Value(value.into()),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Int16 => match i16::try_from(n) {
            Ok(value) => ValueData::I16Value(value.into()),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Int32 => match i32::try_from(n) {
            Ok(value) => ValueData::I32Value(value),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Int64 => match i64::try_from(n) {
            Ok(value) => ValueData::I64Value(value),
            Err(_) => return integer_out_of_range(n, transform),
        },

        ColumnDataType::Uint8 => match u8::try_from(n) {
            Ok(value) => ValueData::U8Value(value.into()),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Uint16 => match u16::try_from(n) {
            Ok(value) => ValueData::U16Value(value.into()),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Uint32 => match u32::try_from(n) {
            Ok(value) => ValueData::U32Value(value),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::Uint64 => ValueData::U64Value(n),

        ColumnDataType::Float32 => ValueData::F32Value(n as f32),
        ColumnDataType::Float64 => ValueData::F64Value(n as f64),

        ColumnDataType::Boolean => ValueData::BoolValue(n != 0),
        ColumnDataType::String => ValueData::StringValue(n.to_string()),

        ColumnDataType::TimestampNanosecond => match i64::try_from(n) {
            Ok(value) => ValueData::TimestampNanosecondValue(value),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::TimestampMicrosecond => match i64::try_from(n) {
            Ok(value) => ValueData::TimestampMicrosecondValue(value),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::TimestampMillisecond => match i64::try_from(n) {
            Ok(value) => ValueData::TimestampMillisecondValue(value),
            Err(_) => return integer_out_of_range(n, transform),
        },
        ColumnDataType::TimestampSecond => match i64::try_from(n) {
            Ok(value) => ValueData::TimestampSecondValue(value),
            Err(_) => return integer_out_of_range(n, transform),
        },

        ColumnDataType::Binary | ColumnDataType::Json => {
            return CoerceJsonTypeToSnafu {
                ty: transform.type_.as_str_name(),
            }
            .fail();
        }

        _ => return Ok(None),
    };

    Ok(Some(val))
}

pub(crate) fn coerce_f64_value(n: f64, transform: &Transform) -> Result<Option<ValueData>> {
    if n.is_nan()
        && !matches!(
            transform.type_,
            ColumnDataType::Float64 | ColumnDataType::String
        )
    {
        return unrepresentable_nan(transform);
    }

    let val = match transform.type_ {
        ColumnDataType::Int8 => ValueData::I8Value(n as i32),
        ColumnDataType::Int16 => ValueData::I16Value(n as i32),
        ColumnDataType::Int32 => ValueData::I32Value(n as i32),
        ColumnDataType::Int64 => ValueData::I64Value(n as i64),

        ColumnDataType::Uint8 => ValueData::U8Value(n as u32),
        ColumnDataType::Uint16 => ValueData::U16Value(n as u32),
        ColumnDataType::Uint32 => ValueData::U32Value(n as u32),
        ColumnDataType::Uint64 => ValueData::U64Value(n as u64),

        ColumnDataType::Float32 => ValueData::F32Value(n as f32),
        ColumnDataType::Float64 => ValueData::F64Value(n),

        ColumnDataType::Boolean => ValueData::BoolValue(n != 0.0),
        ColumnDataType::String => ValueData::StringValue(n.to_string()),

        ColumnDataType::TimestampNanosecond
        | ColumnDataType::TimestampMicrosecond
        | ColumnDataType::TimestampMillisecond
        | ColumnDataType::TimestampSecond => match transform.on_failure {
            Some(OnFailure::Ignore) => return Ok(None),
            Some(OnFailure::Default) => {
                return CoerceUnsupportedEpochTypeSnafu { ty: "Default" }.fail();
            }
            None => {
                return CoerceUnsupportedEpochTypeSnafu { ty: "Float" }.fail();
            }
        },

        ColumnDataType::Binary | ColumnDataType::Json => {
            return CoerceJsonTypeToSnafu {
                ty: transform.type_.as_str_name(),
            }
            .fail();
        }

        _ => return Ok(None),
    };

    Ok(Some(val))
}

macro_rules! coerce_string_value {
    ($s:expr, $transform:expr, $type:ident, $parse:ident) => {
        match $s.parse::<$type>() {
            Ok(v) => Ok(Some(ValueData::$parse(v.into()))),
            Err(_) => handle_coercion_failure(
                $transform,
                CoerceStringToTypeSnafu {
                    s: $s,
                    ty: $transform.type_.as_str_name(),
                }
                .build(),
            ),
        }
    };
}

fn coerce_string_value(s: &str, transform: &Transform) -> Result<Option<ValueData>> {
    match transform.type_ {
        ColumnDataType::Int8 => {
            coerce_string_value!(s, transform, i8, I8Value)
        }
        ColumnDataType::Int16 => {
            coerce_string_value!(s, transform, i16, I16Value)
        }
        ColumnDataType::Int32 => {
            coerce_string_value!(s, transform, i32, I32Value)
        }
        ColumnDataType::Int64 => {
            coerce_string_value!(s, transform, i64, I64Value)
        }

        ColumnDataType::Uint8 => {
            coerce_string_value!(s, transform, u8, U8Value)
        }
        ColumnDataType::Uint16 => {
            coerce_string_value!(s, transform, u16, U16Value)
        }
        ColumnDataType::Uint32 => {
            coerce_string_value!(s, transform, u32, U32Value)
        }
        ColumnDataType::Uint64 => {
            coerce_string_value!(s, transform, u64, U64Value)
        }

        ColumnDataType::Float32 => {
            coerce_string_value!(s, transform, f32, F32Value)
        }
        ColumnDataType::Float64 => {
            coerce_string_value!(s, transform, f64, F64Value)
        }

        ColumnDataType::Boolean => {
            coerce_string_value!(s, transform, bool, BoolValue)
        }

        ColumnDataType::String => Ok(Some(ValueData::StringValue(s.to_string()))),

        ColumnDataType::TimestampNanosecond
        | ColumnDataType::TimestampMicrosecond
        | ColumnDataType::TimestampMillisecond
        | ColumnDataType::TimestampSecond => match transform.on_failure {
            Some(OnFailure::Ignore) => Ok(None),
            Some(OnFailure::Default) => CoerceUnsupportedEpochTypeSnafu { ty: "Default" }.fail(),
            None => CoerceUnsupportedEpochTypeSnafu { ty: "String" }.fail(),
        },

        ColumnDataType::Binary | ColumnDataType::Json => CoerceStringToTypeSnafu {
            s,
            ty: transform.type_.as_str_name(),
        }
        .fail(),

        _ => Ok(None),
    }
}

fn coerce_json_value(
    v: &VrlValue,
    transform: &Transform,
    json_settings: Option<&JsonSettings>,
) -> Result<Option<ValueData>> {
    let value = match transform.type_ {
        ColumnDataType::Binary => {
            let data: jsonb::Value = vrl_value_to_jsonb_value(v);
            ValueData::BinaryValue(data.to_vec())
        }
        ColumnDataType::Json => {
            let json = vrl_value_to_serde_json(v);
            let encoded = if let Some(settings) = json_settings.or(transform.json_settings.as_ref())
            {
                settings.encode(json)
            } else {
                JsonSettings::default().encode(json)
            };
            let value = match encoded {
                Ok(value) => value,
                Err(error) => return handle_coercion_failure(transform, error.into()),
            };
            let Value::Json(value) = value else {
                unreachable!()
            };
            ValueData::JsonValue(api::helper::encode_json_value(*value))
        }
        t => {
            return CoerceTypeToJsonSnafu {
                ty: t.as_str_name(),
            }
            .fail();
        }
    };
    Ok(Some(value))
}

#[cfg(test)]
mod tests {

    use datatypes::data_type::ConcreteDataType;
    use datatypes::json::JsonTypeHint;
    use datatypes::schema::{FulltextAnalyzer, FulltextBackend, SkippingIndexType};
    use vrl::prelude::Bytes;

    use super::*;
    use crate::etl::field::Fields;

    fn transform(type_: ColumnDataType) -> Transform {
        Transform {
            fields: Fields::default(),
            type_,
            json_settings: None,
            default: None,
            index: None,
            index_options: None,
            on_failure: None,
            tag: false,
        }
    }

    fn narrow_i64_value(type_: ColumnDataType, value: i64) -> ValueData {
        match type_ {
            ColumnDataType::Int8 => ValueData::I8Value(value as i32),
            ColumnDataType::Int16 => ValueData::I16Value(value as i32),
            ColumnDataType::Int32 => ValueData::I32Value(value as i32),
            ColumnDataType::Uint8 => ValueData::U8Value(value as u32),
            ColumnDataType::Uint16 => ValueData::U16Value(value as u32),
            ColumnDataType::Uint32 => ValueData::U32Value(value as u32),
            _ => unreachable!("narrow integer type required"),
        }
    }

    fn checked_u64_value(type_: ColumnDataType, value: u64) -> ValueData {
        match type_ {
            ColumnDataType::Int8 => ValueData::I8Value(value as i32),
            ColumnDataType::Int16 => ValueData::I16Value(value as i32),
            ColumnDataType::Int32 => ValueData::I32Value(value as i32),
            ColumnDataType::Int64 => ValueData::I64Value(value as i64),
            ColumnDataType::Uint8 => ValueData::U8Value(value as u32),
            ColumnDataType::Uint16 => ValueData::U16Value(value as u32),
            ColumnDataType::Uint32 => ValueData::U32Value(value as u32),
            ColumnDataType::TimestampNanosecond => {
                ValueData::TimestampNanosecondValue(value as i64)
            }
            ColumnDataType::TimestampMicrosecond => {
                ValueData::TimestampMicrosecondValue(value as i64)
            }
            ColumnDataType::TimestampMillisecond => {
                ValueData::TimestampMillisecondValue(value as i64)
            }
            ColumnDataType::TimestampSecond => ValueData::TimestampSecondValue(value as i64),
            _ => unreachable!("checked u64 target type required"),
        }
    }

    fn assert_out_of_range(
        result: crate::error::Result<Option<ValueData>>,
        value: impl std::fmt::Display,
        type_: ColumnDataType,
    ) {
        let error = result.unwrap_err();
        assert_eq!(
            error.to_string(),
            format!(
                "Failed to coerce value: integer value `{value}` is out of range for {}",
                type_.as_str_name()
            )
        );
        assert!(matches!(
            error,
            crate::error::Error::CoerceIncompatibleTypes { .. }
        ));
    }

    #[test]
    fn test_coerce_f64_rejects_nan_for_non_representing_types() {
        let cases = [
            ColumnDataType::Int8,
            ColumnDataType::Int16,
            ColumnDataType::Int32,
            ColumnDataType::Int64,
            ColumnDataType::Uint8,
            ColumnDataType::Uint16,
            ColumnDataType::Uint32,
            ColumnDataType::Uint64,
            ColumnDataType::Float32,
            ColumnDataType::Boolean,
        ];

        for type_ in cases {
            let error = coerce_f64_value(f64::NAN, &transform(type_)).unwrap_err();
            assert!(
                matches!(error, crate::error::Error::CoerceIncompatibleTypes { .. }),
                "{type_:?} should reject NaN"
            );
        }
    }

    #[test]
    fn test_coerce_f64_nan_allowed_types_and_finite_values() {
        let Some(ValueData::F64Value(value)) =
            coerce_f64_value(f64::NAN, &transform(ColumnDataType::Float64)).unwrap()
        else {
            panic!("expected float64 NaN");
        };
        assert_eq!(value.to_bits(), f64::NAN.to_bits());
        assert_eq!(
            coerce_f64_value(f64::NAN, &transform(ColumnDataType::String)).unwrap(),
            Some(ValueData::StringValue("NaN".to_string()))
        );

        assert_eq!(
            coerce_f64_value(2.75, &transform(ColumnDataType::Float32)).unwrap(),
            Some(ValueData::F32Value(2.75))
        );
        assert_eq!(
            coerce_f64_value(2.75, &transform(ColumnDataType::Float64)).unwrap(),
            Some(ValueData::F64Value(2.75))
        );
        assert_eq!(
            coerce_f64_value(2.75, &transform(ColumnDataType::String)).unwrap(),
            Some(ValueData::StringValue("2.75".to_string()))
        );
        assert_eq!(
            coerce_f64_value(2.75, &transform(ColumnDataType::Int64)).unwrap(),
            Some(ValueData::I64Value(2))
        );
        assert_eq!(
            coerce_f64_value(2.75, &transform(ColumnDataType::Uint32)).unwrap(),
            Some(ValueData::U32Value(2))
        );
        assert_eq!(
            coerce_f64_value(2.0, &transform(ColumnDataType::Boolean)).unwrap(),
            Some(ValueData::BoolValue(true))
        );
        assert_eq!(
            coerce_f64_value(0.0, &transform(ColumnDataType::Boolean)).unwrap(),
            Some(ValueData::BoolValue(false))
        );
    }

    #[test]
    fn test_coerce_i64_narrowing_boundaries_and_overflows() {
        // target type, inclusive minimum, inclusive maximum
        let cases = [
            (ColumnDataType::Int8, i8::MIN as i64, i8::MAX as i64),
            (ColumnDataType::Int16, i16::MIN as i64, i16::MAX as i64),
            (ColumnDataType::Int32, i32::MIN as i64, i32::MAX as i64),
            (ColumnDataType::Uint8, u8::MIN as i64, u8::MAX as i64),
            (ColumnDataType::Uint16, u16::MIN as i64, u16::MAX as i64),
            (ColumnDataType::Uint32, u32::MIN as i64, u32::MAX as i64),
        ];

        for (type_, min, max) in cases {
            let transform = transform(type_);
            assert_eq!(
                coerce_i64_value(min, &transform).unwrap(),
                Some(narrow_i64_value(type_, min)),
                "{type_:?} minimum"
            );
            assert_eq!(
                coerce_i64_value(max, &transform).unwrap(),
                Some(narrow_i64_value(type_, max)),
                "{type_:?} maximum"
            );
            assert_out_of_range(coerce_i64_value(min - 1, &transform), min - 1, type_);
            assert_out_of_range(coerce_i64_value(max + 1, &transform), max + 1, type_);
        }
    }

    #[test]
    fn test_coerce_i64_to_u64_rejects_negative_value() {
        assert_out_of_range(
            coerce_i64_value(-1, &transform(ColumnDataType::Uint64)),
            -1,
            ColumnDataType::Uint64,
        );
    }

    #[test]
    fn test_coerce_u64_checked_conversions() {
        // target type, inclusive maximum
        let cases = [
            (ColumnDataType::Int8, i8::MAX as u64),
            (ColumnDataType::Int16, i16::MAX as u64),
            (ColumnDataType::Int32, i32::MAX as u64),
            (ColumnDataType::Int64, i64::MAX as u64),
            (ColumnDataType::Uint8, u8::MAX as u64),
            (ColumnDataType::Uint16, u16::MAX as u64),
            (ColumnDataType::Uint32, u32::MAX as u64),
            (ColumnDataType::TimestampNanosecond, i64::MAX as u64),
            (ColumnDataType::TimestampMicrosecond, i64::MAX as u64),
            (ColumnDataType::TimestampMillisecond, i64::MAX as u64),
            (ColumnDataType::TimestampSecond, i64::MAX as u64),
        ];

        for (type_, max) in cases {
            let transform = transform(type_);
            assert_eq!(
                coerce_u64_value(max, &transform).unwrap(),
                Some(checked_u64_value(type_, max)),
                "{type_:?} maximum"
            );
            assert_out_of_range(coerce_u64_value(max + 1, &transform), max + 1, type_);
        }

        assert_eq!(
            coerce_u64_value(u64::MAX, &transform(ColumnDataType::Uint64)).unwrap(),
            Some(ValueData::U64Value(u64::MAX))
        );
        assert_out_of_range(
            coerce_u64_value(u64::MAX, &transform(ColumnDataType::TimestampNanosecond)),
            u64::MAX,
            ColumnDataType::TimestampNanosecond,
        );
    }

    #[test]
    fn test_coerce_string_without_on_failure() {
        let transform = Transform {
            fields: Fields::default(),
            type_: ColumnDataType::Int32,
            json_settings: None,
            default: None,
            index: None,
            index_options: None,
            on_failure: None,
            tag: false,
        };

        // valid string
        {
            let val = VrlValue::Integer(123);
            let result = coerce_value(&val, &transform, None).unwrap();
            assert_eq!(result, Some(ValueData::I32Value(123)));
        }

        // invalid string
        {
            let val = VrlValue::Bytes(Bytes::from("hello"));
            let result = coerce_value(&val, &transform, None);
            assert!(result.is_err());
        }
    }

    #[test]
    fn test_coerce_string_with_on_failure_ignore() {
        let transform = Transform {
            fields: Fields::default(),
            type_: ColumnDataType::Int32,
            json_settings: None,
            default: None,
            index: None,
            index_options: None,
            on_failure: Some(OnFailure::Ignore),
            tag: false,
        };

        let val = VrlValue::Bytes(Bytes::from("hello"));
        let result = coerce_value(&val, &transform, None).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_coerce_json2_with_on_failure() {
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["age".to_string()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            None,
        )
        .unwrap();
        let mut transform = transform(ColumnDataType::Json);
        transform.json_settings = Some(settings);
        transform.on_failure = Some(OnFailure::Ignore);
        let value: VrlValue = serde_json::json!({"age": "42"}).into();

        assert_eq!(coerce_value(&value, &transform, None).unwrap(), None);

        transform.on_failure = Some(OnFailure::Default);
        assert_eq!(
            coerce_value(&value, &transform, None).unwrap(),
            Some(ValueData::JsonValue(Default::default()))
        );
    }

    #[test]
    fn test_coerce_string_with_on_failure_default() {
        let mut transform = Transform {
            fields: Fields::default(),
            type_: ColumnDataType::Int32,
            json_settings: None,
            default: None,
            index: None,
            index_options: None,
            on_failure: Some(OnFailure::Default),
            tag: false,
        };

        // with no explicit default value
        {
            let val = VrlValue::Bytes(Bytes::from("hello"));
            let result = coerce_value(&val, &transform, None).unwrap();
            assert_eq!(result, Some(ValueData::I32Value(0)));
        }

        // with explicit default value
        {
            transform.default = Some(ValueData::I32Value(42));
            let val = VrlValue::Bytes(Bytes::from("hello"));
            let result = coerce_value(&val, &transform, None).unwrap();
            assert_eq!(result, Some(ValueData::I32Value(42)));
        }
    }

    #[test]
    fn test_coerce_fulltext_options_with_custom_values() {
        let transform = Transform {
            fields: Fields::default(),
            type_: ColumnDataType::String,
            json_settings: None,
            default: None,
            index: Some(Index::Fulltext),
            index_options: Some(TransformIndexOptions::Fulltext(
                FulltextOptions::new_unchecked(
                    true,
                    FulltextAnalyzer::Chinese,
                    true,
                    FulltextBackend::Tantivy,
                    10240,
                    0.01,
                ),
            )),
            on_failure: None,
            tag: false,
        };

        let options = coerce_options(&transform).unwrap().unwrap();
        let fulltext: FulltextOptions =
            serde_json::from_str(options.options.get("fulltext").unwrap()).unwrap();

        assert!(fulltext.enable);
        assert_eq!(fulltext.analyzer.to_string(), "Chinese");
        assert!(fulltext.case_sensitive);
        assert_eq!(fulltext.backend.to_string(), "tantivy");
    }

    #[test]
    fn test_coerce_skipping_options_with_custom_values() {
        let transform = Transform {
            fields: Fields::default(),
            type_: ColumnDataType::Int64,
            json_settings: None,
            default: None,
            index: Some(Index::Skipping),
            index_options: Some(TransformIndexOptions::Skipping(
                SkippingIndexOptions::new_unchecked(2048, 0.02, SkippingIndexType::BloomFilter),
            )),
            on_failure: None,
            tag: false,
        };

        let options = coerce_options(&transform).unwrap().unwrap();
        let skipping: SkippingIndexOptions =
            serde_json::from_str(options.options.get("skipping_index").unwrap()).unwrap();

        assert_eq!(skipping.granularity, 2048);
        assert_eq!(skipping.false_positive_rate(), 0.02);
        assert_eq!(skipping.index_type.to_string(), "BLOOM");
    }

    #[test]
    fn test_coerce_rejects_mismatched_index_options() {
        let transform = Transform {
            fields: Fields::default(),
            type_: ColumnDataType::String,
            json_settings: None,
            default: None,
            index: Some(Index::Fulltext),
            index_options: Some(TransformIndexOptions::Skipping(
                SkippingIndexOptions::new_unchecked(2048, 0.02, SkippingIndexType::BloomFilter),
            )),
            on_failure: None,
            tag: false,
        };

        assert!(coerce_options(&transform).is_err());
    }

    #[test]
    fn test_coerce_rejects_index_options_without_index() {
        let transform = Transform {
            fields: Fields::default(),
            type_: ColumnDataType::String,
            json_settings: None,
            default: None,
            index: None,
            index_options: Some(TransformIndexOptions::Fulltext(
                FulltextOptions::new_unchecked(
                    true,
                    FulltextAnalyzer::Chinese,
                    true,
                    FulltextBackend::Tantivy,
                    10240,
                    0.01,
                ),
            )),
            on_failure: None,
            tag: false,
        };

        assert!(coerce_options(&transform).is_err());
    }
}
