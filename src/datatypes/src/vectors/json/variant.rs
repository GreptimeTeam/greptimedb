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

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::{ArrowError, DataType, Field};
use parquet_variant::{ObjectFieldBuilder, Variant, VariantBuilderExt, VariantDecimal16};
#[cfg(test)]
use parquet_variant_compute::VariantArrayBuilder;
use parquet_variant_compute::{VariantArray, VariantType};
use parquet_variant_json::VariantToJson;
use snafu::ResultExt;

use crate::arrow_array::binary_array_value;
use crate::error::{ArrowComputeSnafu, Result};
use crate::json::value::{JsonNumber, JsonVariant, JsonVariantRef, decode_json2_variant};

/// Returns the canonical Arrow field for an unshredded Parquet Variant array.
pub fn variant_field(name: impl Into<String>, nullable: bool) -> Field {
    Field::new_struct(
        name,
        [
            Arc::new(Field::new("metadata", DataType::BinaryView, false)),
            Arc::new(Field::new("value", DataType::BinaryView, false)),
        ],
        nullable,
    )
    .with_extension_type(VariantType)
}

/// Encodes JSON values as an unshredded Parquet Variant array.
///
/// `None` represents an Arrow null while `Some(Value::Null)` represents a JSON
/// null, preserving the distinction required by JSON2.
#[cfg(test)]
pub(crate) fn json_values_to_variant(values: &[Option<serde_json::Value>]) -> Result<ArrayRef> {
    let mut builder = VariantArrayBuilder::new(values.len());
    for value in values {
        match value {
            Some(value) => append_json_value(&mut builder, value).context(ArrowComputeSnafu)?,
            None => builder.append_null(),
        }
    }
    Ok(ArrayRef::from(builder.build()))
}

/// Encodes JSON variants as an unshredded Parquet Variant array.
#[cfg(test)]
pub(crate) fn json_variants_to_variant(values: &[Option<JsonVariant>]) -> Result<ArrayRef> {
    let mut builder = VariantArrayBuilder::new(values.len());
    for value in values {
        match value {
            Some(value) => append_json_variant(&mut builder, value).context(ArrowComputeSnafu)?,
            None => builder.append_null(),
        }
    }
    Ok(ArrayRef::from(builder.build()))
}

pub(super) fn append_json_variant(
    builder: &mut impl VariantBuilderExt,
    value: &JsonVariant,
) -> std::result::Result<(), ArrowError> {
    match value {
        JsonVariant::Null => builder.append_value(Variant::Null),
        JsonVariant::Bool(value) => builder.append_value(*value),
        JsonVariant::Number(JsonNumber::PosInt(value)) => {
            if let Ok(value) = i64::try_from(*value) {
                builder.append_value(value);
            } else {
                append_large_u64(builder, *value)?;
            }
        }
        JsonVariant::Number(JsonNumber::NegInt(value)) => builder.append_value(*value),
        JsonVariant::Number(JsonNumber::Float(value)) => builder.append_value(value.0),
        JsonVariant::String(value) => builder.append_value(value.as_str()),
        JsonVariant::Array(values) => {
            let mut list = builder.try_new_list()?;
            for value in values {
                append_json_variant(&mut list, value)?;
            }
            list.finish();
        }
        JsonVariant::Object(values) => {
            let mut object = builder.try_new_object()?;
            for (name, value) in values {
                append_json_variant(&mut ObjectFieldBuilder::new(name, &mut object), value)?;
            }
            object.finish();
        }
        JsonVariant::Variant(value) => {
            let value = decode_json2_variant(value)
                .map_err(|e| ArrowError::JsonError(format!("Failed to decode JSONB: {e}")))?;
            append_json_variant(builder, &value)?;
        }
    }
    Ok(())
}

pub(super) fn append_json_variant_ref(
    builder: &mut impl VariantBuilderExt,
    value: &JsonVariantRef<'_>,
) -> std::result::Result<(), ArrowError> {
    match value {
        JsonVariantRef::Null => builder.append_value(Variant::Null),
        JsonVariantRef::Bool(value) => builder.append_value(*value),
        JsonVariantRef::Number(JsonNumber::PosInt(value)) => {
            if let Ok(value) = i64::try_from(*value) {
                builder.append_value(value);
            } else {
                append_large_u64(builder, *value)?;
            }
        }
        JsonVariantRef::Number(JsonNumber::NegInt(value)) => builder.append_value(*value),
        JsonVariantRef::Number(JsonNumber::Float(value)) => builder.append_value(value.0),
        JsonVariantRef::String(value) => builder.append_value(*value),
        JsonVariantRef::Array(values) => {
            let mut list = builder.try_new_list()?;
            for value in values {
                append_json_variant_ref(&mut list, value)?;
            }
            list.finish();
        }
        JsonVariantRef::Object(values) => {
            let mut object = builder.try_new_object()?;
            for (name, value) in values {
                append_json_variant_ref(&mut ObjectFieldBuilder::new(name, &mut object), value)?;
            }
            object.finish();
        }
        JsonVariantRef::Variant(value) => {
            let value = decode_json2_variant(value)
                .map_err(|e| ArrowError::JsonError(format!("Failed to decode JSONB: {e}")))?;
            append_json_variant(builder, &value)?;
        }
    }
    Ok(())
}

#[cfg(test)]
fn append_json_value(
    builder: &mut impl VariantBuilderExt,
    value: &serde_json::Value,
) -> std::result::Result<(), ArrowError> {
    match value {
        serde_json::Value::Null => builder.append_value(Variant::Null),
        serde_json::Value::Bool(value) => builder.append_value(*value),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                builder.append_value(value);
            } else if let Some(value) = value.as_u64() {
                append_large_u64(builder, value)?;
            } else if let Some(value) = value.as_f64() {
                builder.append_value(value);
            } else {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "Failed to encode JSON number as Variant: {value}"
                )));
            }
        }
        serde_json::Value::String(value) => builder.append_value(value.as_str()),
        serde_json::Value::Array(values) => {
            let mut list = builder.try_new_list()?;
            for value in values {
                append_json_value(&mut list, value)?;
            }
            list.finish();
        }
        serde_json::Value::Object(values) => {
            let mut object = builder.try_new_object()?;
            for (name, value) in values {
                append_json_value(&mut ObjectFieldBuilder::new(name, &mut object), value)?;
            }
            object.finish();
        }
    }
    Ok(())
}

/// Parquet Variant has no unsigned integer primitive. Treat u64 as i64 first, then use Decimal16
/// to represent large (larger than i64::MAX) u64.
fn append_large_u64(
    builder: &mut impl VariantBuilderExt,
    value: u64,
) -> std::result::Result<(), ArrowError> {
    // Parquet Variant has no unsigned integer primitive. Decimal16 preserves the full u64 range.
    let value = VariantDecimal16::try_new(value as i128, 0).map_err(|e| {
        ArrowError::InvalidArgumentError(format!(
            "Failed to encode JSON large integer as Variant Decimal16: {e}"
        ))
    })?;
    builder.append_value(value);
    Ok(())
}

/// Decodes a Parquet Variant array without losing JSON2 native numeric values.
pub(super) fn variant_to_json_variants(array: &ArrayRef) -> Result<Vec<Option<JsonVariant>>> {
    let variants = VariantArray::try_new(array.as_ref()).context(ArrowComputeSnafu)?;
    (0..variants.len())
        .map(|i| {
            if variants.is_null(i) {
                return Ok(None);
            }

            let value = variants.value_column();
            let metadata = variants.metadata_column();
            let typed_value = variants.typed_value_column();
            let decoded = if let Some(typed) = typed_value.filter(|typed| !typed.is_null(i)) {
                if matches!(
                    typed.data_type(),
                    DataType::Struct(_)
                        | DataType::List(_)
                        | DataType::LargeList(_)
                        | DataType::ListView(_)
                        | DataType::LargeListView(_)
                ) {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Unsupported Parquet Variant typed value: {}",
                        typed.data_type()
                    )))
                    .context(ArrowComputeSnafu);
                }
                // The upstream typed decoder can panic even through `try_value`.
                catch_unwind(AssertUnwindSafe(|| variants.try_value(i)))
                    .map_err(|_| {
                        ArrowError::ComputeError("Parquet Variant decoder panicked".to_string())
                    })
                    .and_then(|result| result)
            } else if !value.is_null(i) {
                if metadata.is_null(i) {
                    Err(ArrowError::InvalidArgumentError(
                        "Parquet Variant metadata is null".to_string(),
                    ))
                } else {
                    // Match `VariantArray::try_value`: only shallow-validate the metadata.
                    // Full validation rejects valid dictionaries containing an empty string
                    // because their repeated zero-length offset is not strictly increasing.
                    let metadata_bytes = binary_array_value(metadata, i);
                    let value_bytes = binary_array_value(value, i);
                    catch_unwind(AssertUnwindSafe(|| {
                        Variant::new(metadata_bytes, value_bytes)
                    }))
                    .map_err(|_| {
                        ArrowError::InvalidArgumentError(
                            "Invalid Parquet Variant metadata or value".to_string(),
                        )
                    })
                }
            } else {
                Ok(Variant::Null)
            };
            decoded
                .and_then(variant_to_json_variant)
                .context(ArrowComputeSnafu)
                .map(Some)
        })
        .collect()
}

pub(crate) fn variant_to_json_variant(
    value: Variant<'_, '_>,
) -> std::result::Result<JsonVariant, ArrowError> {
    catch_unwind(AssertUnwindSafe(|| variant_to_json_variant_inner(value)))
        .map_err(|_| ArrowError::ComputeError("Parquet Variant decoder panicked".to_string()))?
}

fn variant_to_json_variant_inner(
    value: Variant<'_, '_>,
) -> std::result::Result<JsonVariant, ArrowError> {
    Ok(match value {
        Variant::Null => JsonVariant::Null,
        Variant::BooleanTrue => JsonVariant::Bool(true),
        Variant::BooleanFalse => JsonVariant::Bool(false),
        Variant::Int8(value) => JsonVariant::from(i64::from(value)),
        Variant::Int16(value) => JsonVariant::from(i64::from(value)),
        Variant::Int32(value) => JsonVariant::from(i64::from(value)),
        Variant::Int64(value) => JsonVariant::from(value),
        Variant::Float(value) => JsonVariant::from(f64::from(value)),
        Variant::Double(value) => JsonVariant::from(value),
        Variant::String(value) => JsonVariant::from(value),
        Variant::ShortString(value) => JsonVariant::from(value.as_ref()),
        Variant::List(values) => JsonVariant::Array(
            values
                .iter()
                .map(variant_to_json_variant_inner)
                .collect::<std::result::Result<Vec<_>, _>>()?,
        ),
        Variant::Object(values) => {
            let mut object = BTreeMap::new();
            for (name, value) in values.iter() {
                if object
                    .insert(name.to_string(), variant_to_json_variant_inner(value)?)
                    .is_some()
                {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Duplicate Parquet Variant object field: {name}"
                    )));
                }
            }
            JsonVariant::Object(object)
        }
        Variant::Decimal16(value) if value.scale() == 0 && value.integer() > i64::MAX as i128 => {
            match u64::try_from(value.integer()) {
                Ok(value) => JsonVariant::from(value),
                Err(_) => JsonVariant::from(Variant::Decimal16(value).to_json_value()?),
            }
        }
        value => JsonVariant::from(value.to_json_value()?),
    })
}

/// Decodes an unshredded Parquet Variant array into JSON values.
pub fn variant_to_json_values(array: &ArrayRef) -> Result<Vec<Option<serde_json::Value>>> {
    let variants = VariantArray::try_new(array.as_ref()).context(ArrowComputeSnafu)?;
    (0..variants.len())
        .map(|i| {
            if variants.is_null(i) {
                Ok(None)
            } else {
                variants
                    .try_value(i)
                    .and_then(|x| x.to_json_value())
                    .context(ArrowComputeSnafu)
                    .map(Some)
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn test_variant_field_matches_canonical_layout() {
        let expected = VariantArrayBuilder::new(0)
            .build()
            .field("remainder")
            .with_nullable(true);
        assert_eq!(expected, variant_field("remainder", true));
    }

    fn assert_native_doubles(value: &Variant<'_, '_>, expected: &[f64]) {
        let object = value.get_object_field("nested").unwrap();
        let list = object.get_object_field("numbers").unwrap();
        for (index, expected) in expected.iter().enumerate() {
            let value = list.get_list_element(index).unwrap();
            let Variant::Double(actual) = value else {
                panic!("expected Double, got {value:?}");
            };
            assert_eq!(actual.to_bits(), expected.to_bits());
        }
        let string = list.get_list_element(expected.len()).unwrap();
        assert!(matches!(
            string,
            Variant::ShortString(_) | Variant::String(_)
        ));
        assert_eq!(string.as_string(), Some("NaN"));
    }

    fn assert_json_variant_doubles(value: &JsonVariant, expected: &[f64]) {
        let JsonVariant::Object(object) = value else {
            panic!("expected object, got {value:?}");
        };
        let JsonVariant::Object(object) = &object["nested"] else {
            panic!("expected nested object");
        };
        let JsonVariant::Array(values) = &object["numbers"] else {
            panic!("expected nested array");
        };
        for (value, expected) in values.iter().zip(expected) {
            let JsonVariant::Number(JsonNumber::Float(actual)) = value else {
                panic!("expected Float, got {value:?}");
            };
            assert_eq!(actual.0.to_bits(), expected.to_bits());
        }
        assert_eq!(values[expected.len()], JsonVariant::from("NaN"));
    }

    #[test]
    fn test_variant_native_nonfinite_round_trip() -> Result<()> {
        let numbers = [
            f64::from_bits(0x7ff8_0000_0000_1234),
            f64::from_bits(0xfff8_0000_0000_5678),
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0,
            1.5,
        ];
        let numbers_ref = JsonVariantRef::Array(
            numbers
                .iter()
                .copied()
                .map(JsonVariantRef::from)
                .chain([JsonVariantRef::from("NaN")])
                .collect(),
        );
        let value_ref =
            JsonVariantRef::from([("nested", JsonVariantRef::from([("numbers", numbers_ref)]))]);
        let value = JsonVariant::from(&value_ref);
        let mut builder = VariantArrayBuilder::new(4);
        builder.append_null();
        append_json_variant(&mut builder, &JsonVariant::Null).context(ArrowComputeSnafu)?;
        append_json_variant(&mut builder, &value).context(ArrowComputeSnafu)?;
        append_json_variant_ref(&mut builder, &value_ref).context(ArrowComputeSnafu)?;
        let array = builder.build();
        assert!(array.is_null(0));
        assert!(matches!(
            array.try_value(1).context(ArrowComputeSnafu)?,
            Variant::Null
        ));
        for index in [2, 3] {
            assert_native_doubles(
                &array.try_value(index).context(ArrowComputeSnafu)?,
                &numbers,
            );
        }

        let array = ArrayRef::from(array);
        let decoded = variant_to_json_variants(&array)?;
        assert_eq!(decoded[0], None);
        assert_eq!(decoded[1], Some(JsonVariant::Null));
        for value in &decoded[2..] {
            assert_json_variant_doubles(value.as_ref().unwrap(), &numbers);
        }
        Ok(())
    }

    #[test]
    fn test_variant_jsonb_nonfinite_round_trip() -> Result<()> {
        let numbers = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
        let jsonb_numbers = numbers
            .iter()
            .map(|value| jsonb::Value::Number(jsonb::Number::Float64(*value)))
            .chain([jsonb::Value::String("NaN".into())])
            .collect();
        let nested = jsonb::Value::Object(
            [("numbers".into(), jsonb::Value::Array(jsonb_numbers))]
                .into_iter()
                .collect(),
        );
        let bytes =
            jsonb::Value::Object([("nested".into(), nested)].into_iter().collect()).to_vec();
        let mut builder = VariantArrayBuilder::new(2);
        append_json_variant(&mut builder, &JsonVariant::Variant(bytes.clone()))
            .context(ArrowComputeSnafu)?;
        append_json_variant_ref(&mut builder, &JsonVariantRef::Variant(&bytes))
            .context(ArrowComputeSnafu)?;
        let array = builder.build();
        for index in 0..2 {
            assert_native_doubles(
                &array.try_value(index).context(ArrowComputeSnafu)?,
                &numbers,
            );
        }
        let array = ArrayRef::from(array);
        for value in variant_to_json_variants(&array)? {
            assert_json_variant_doubles(value.as_ref().unwrap(), &numbers);
        }
        Ok(())
    }

    #[test]
    fn test_variant_native_scalars_and_large_u64() -> Result<()> {
        let mut builder = VariantArrayBuilder::new(9);
        append_json_variant(&mut builder, &JsonVariant::from(u64::MAX))
            .context(ArrowComputeSnafu)?;
        builder.append_value(42i8);
        builder.append_value(-42i64);
        builder.append_value(f32::INFINITY);
        builder.append_value(false);
        builder.append_value("a long string that is deliberately longer than sixty-three bytes: abcdefghijklmnopqrstuvwxyz");
        builder.append_value(parquet_variant::VariantDecimal4::try_new(125, 2).unwrap());
        builder.append_value(&b"data"[..]);
        builder.append_value(Variant::Null);
        let array = ArrayRef::from(builder.build());
        let decoded = variant_to_json_variants(&array)?;
        assert_eq!(decoded[0], Some(JsonVariant::from(u64::MAX)));
        assert_eq!(decoded[1], Some(JsonVariant::from(42i64)));
        assert_eq!(decoded[2], Some(JsonVariant::from(-42i64)));
        let Some(JsonVariant::Number(JsonNumber::Float(value))) = &decoded[3] else {
            panic!("expected float, got {:?}", decoded[3]);
        };
        assert_eq!(value.0.to_bits(), f64::INFINITY.to_bits());
        assert_eq!(decoded[4], Some(JsonVariant::Bool(false)));
        assert_eq!(
            decoded[5],
            Some(JsonVariant::from(
                "a long string that is deliberately longer than sixty-three bytes: abcdefghijklmnopqrstuvwxyz"
            ))
        );
        assert_eq!(decoded[6], Some(JsonVariant::from(1.25f64)));
        assert_eq!(decoded[7], Some(JsonVariant::from("ZGF0YQ==")));
        assert_eq!(decoded[8], Some(JsonVariant::Null));
        Ok(())
    }

    #[test]
    fn test_variant_native_typed_value() -> Result<()> {
        use arrow_array::{BinaryViewArray, Float64Array, StructArray};

        let fields = vec![
            Arc::new(Field::new("metadata", DataType::BinaryView, false)),
            Arc::new(Field::new("value", DataType::BinaryView, true)),
            Arc::new(Field::new("typed_value", DataType::Float64, true)),
        ];
        let nan = f64::from_bits(0xfff8_0000_0000_1234);
        let array: ArrayRef = Arc::new(StructArray::new(
            fields.into(),
            vec![
                Arc::new(BinaryViewArray::from(vec![&[1, 0, 0][..]])),
                Arc::new(BinaryViewArray::from(vec![None::<&[u8]>])),
                Arc::new(Float64Array::from(vec![nan])),
            ],
            None,
        ));
        let decoded = variant_to_json_variants(&array)?;
        let Some(JsonVariant::Number(JsonNumber::Float(value))) = &decoded[0] else {
            panic!("expected float, got {:?}", decoded[0]);
        };
        assert_eq!(value.0.to_bits(), nan.to_bits());
        Ok(())
    }

    #[test]
    fn test_variant_native_rejects_unsupported_typed_value() {
        use arrow_array::{Array, BinaryViewArray, StructArray};

        let typed = StructArray::new_empty_fields(1, None);
        let fields = vec![
            Arc::new(Field::new("metadata", DataType::BinaryView, false)),
            Arc::new(Field::new("value", DataType::BinaryView, true)),
            Arc::new(Field::new("typed_value", typed.data_type().clone(), true)),
        ];
        let array: ArrayRef = Arc::new(StructArray::new(
            fields.into(),
            vec![
                Arc::new(BinaryViewArray::from(vec![&[1, 0, 0][..]])),
                Arc::new(BinaryViewArray::from(vec![None::<&[u8]>])),
                Arc::new(typed),
            ],
            None,
        ));
        assert!(matches!(
            variant_to_json_variants(&array),
            Err(crate::error::Error::ArrowCompute { .. })
        ));
    }

    #[test]
    fn test_variant_native_decode_invalid_payload() {
        use arrow_array::{BinaryViewArray, StructArray};

        for (metadata, value) in [
            (&[1, 1, 0, 0][..], &[][..]),
            (&[][..], &[0x00][..]),
            (&[1, 0, 0][..], &[0x0c][..]),
        ] {
            let field = variant_field("remainder", true);
            let DataType::Struct(fields) = field.data_type() else {
                unreachable!();
            };
            let array: ArrayRef = Arc::new(StructArray::new(
                fields.clone(),
                vec![
                    Arc::new(BinaryViewArray::from(vec![metadata])),
                    Arc::new(BinaryViewArray::from(vec![value])),
                ],
                None,
            ));
            assert!(matches!(
                variant_to_json_variants(&array),
                Err(crate::error::Error::ArrowCompute { .. })
            ));
        }
    }

    #[test]
    fn test_variant_json_round_trip() -> Result<()> {
        let values = vec![
            None,
            Some(serde_json::Value::Null),
            Some(json!({})),
            Some(json!({"nested": {"items": [1, "two", null]}})),
            Some(json!({"unicode": "\u{503c}"})),
            Some(json!({"max_u64": u64::MAX})),
        ];

        let array = json_values_to_variant(&values)?;
        assert_eq!(values, variant_to_json_values(&array)?);

        let variants = values
            .clone()
            .into_iter()
            .map(|x| x.map(JsonVariant::from))
            .collect::<Vec<_>>();
        let array = json_variants_to_variant(&variants)?;
        assert_eq!(values, variant_to_json_values(&array)?);

        let variants = [Some(JsonVariant::Variant(
            jsonb::parse_value(br#"{"nested": true}"#).unwrap().to_vec(),
        ))];
        let array = json_variants_to_variant(&variants)?;
        assert_eq!(
            vec![Some(json!({"nested": true}))],
            variant_to_json_values(&array)?
        );
        Ok(())
    }
}
