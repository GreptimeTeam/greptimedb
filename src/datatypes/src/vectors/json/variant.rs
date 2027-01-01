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

use arrow_array::ArrayRef;
use arrow_schema::{ArrowError, DataType, Field};
use parquet_variant::{
    ObjectFieldBuilder, Variant, VariantBuilderExt, VariantDecimal16, VariantList, VariantObject,
};
#[cfg(test)]
use parquet_variant_compute::VariantArrayBuilder;
use parquet_variant_compute::{VariantArray, VariantType};
use parquet_variant_json::VariantToJson;
use snafu::ResultExt;

use crate::error::{ArrowComputeSnafu, Result};
use crate::json::value::{JsonNumber, JsonVariant, JsonVariantRef, decode_json_variant};
use crate::types::json_type::{JsonArrayProjection, JsonProjection};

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
        JsonVariant::Number(JsonNumber::Float(value)) => {
            if value.0.is_finite() {
                builder.append_value(value.0)
            } else {
                builder.append_value("NaN")
            }
        }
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
            let value = decode_json_variant(value)
                .map_err(|e| ArrowError::JsonError(format!("Failed to decode JSONB: {e}")))?;
            append_json_value(builder, &value)?;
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
        JsonVariantRef::Number(JsonNumber::Float(value)) => {
            if value.0.is_finite() {
                builder.append_value(value.0)
            } else {
                builder.append_value("NaN")
            }
        }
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
            let value = decode_json_variant(value)
                .map_err(|e| ArrowError::JsonError(format!("Failed to decode JSONB: {e}")))?;
            append_json_value(builder, &value)?;
        }
    }
    Ok(())
}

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

/// Decodes an unshredded Parquet Variant array into JSON values.
pub fn variant_to_json_values(array: &ArrayRef) -> Result<Vec<Option<serde_json::Value>>> {
    project_variant_values(array, None)
}

fn bounded_list<'a, 'm, 'v>(value: &'a Variant<'m, 'v>) -> Option<&'a VariantList<'m, 'v>> {
    let Variant::List(list) = value else {
        return None;
    };
    // The evaluator charges for both encoded bytes and visited elements.
    // Bound expansion even if every byte references the longest dictionary
    // key. Large inputs must retain the ordinary evaluation-limit behavior.
    if list.len() > 16_384
        || list
            .value
            .len()
            .saturating_mul(list.metadata.size().saturating_add(32))
            > 8 * 1024 * 1024
    {
        return None;
    }
    Some(list)
}

// Field positions are local to each object, not to the dictionary. Reuse
// the first position only while the name still matches there.
fn array_field<'m, 'v>(
    object: &VariantObject<'m, 'v>,
    name: &str,
    slot: &mut Option<usize>,
) -> Option<Variant<'m, 'v>> {
    match *slot {
        Some(i) if object.field_name(i) == Some(name) => object.field(i),
        Some(_) => object.get(name),
        None => {
            let i = (0..object.len()).find(|&i| object.field_name(i) == Some(name))?;
            *slot = Some(i);
            object.field(i)
        }
    }
}

/// Borrow strings from the Variant batch, optionally retaining the enclosing
/// objects for a shape-preserving projection. Publish only complete rows:
/// on failure the next row overwrites every retained slot.
pub(super) fn project_array_strings<'v>(
    child: &Variant<'_, 'v>,
    field: &str,
    items: &mut Vec<jsonb::Value<'v>>,
    keep_objects: bool,
) -> Option<()> {
    let list = bounded_list(child)?;
    items.truncate(if keep_objects { list.len() } else { 0 });
    let mut slot = None;
    for (i, item) in list.iter().enumerate() {
        let Variant::Object(object) = item else {
            return None;
        };
        let string = match array_field(&object, field, &mut slot)? {
            Variant::String(s) => s,
            Variant::ShortString(s) => s.as_str(),
            _ => return None,
        };
        let value = jsonb::Value::String(string.into());
        if !keep_objects {
            items.push(value);
        } else if let Some(jsonb::Value::Object(object)) = items.get_mut(i) {
            *object.values_mut().next()? = value;
        } else {
            items.push(jsonb::Value::Object([(field.to_owned(), value)].into()));
        }
    }
    Some(())
}

/// A lax existence test needs at most one witness. Stop at the first hit and
/// convert only that element. On any shape requiring SQL/JSON unwrapping or
/// numeric coercion, let the evaluator inspect the original array instead.
fn probe_array(value: &Variant<'_, '_>, name: &str, expected: i64) -> Option<serde_json::Value> {
    let list = bounded_list(value)?;
    // Use the same shallow traversal as VariantToJson on the JSON2 remainder.
    // iter_try() would recursively validate every sibling of the probed field.
    let mut slot = None;
    for item in list.iter() {
        let number = match array_field(item.as_object()?, name, &mut slot)? {
            Variant::Int8(n) => i64::from(n),
            Variant::Int16(n) => i64::from(n),
            Variant::Int32(n) => i64::from(n),
            Variant::Int64(n) => n,
            _ => return None,
        };
        if number == expected {
            return Some(serde_json::Value::Array(vec![item.to_json_value().ok()?]));
        }
    }
    Some(serde_json::Value::Array(Vec::new()))
}

/// Select remainder members before converting their subtrees to JSON. Keep
/// the enclosing object so a present null is distinct from an absent member.
pub(super) fn project_variant_values(
    array: &ArrayRef,
    members: Option<&JsonProjection>,
) -> Result<Vec<Option<serde_json::Value>>> {
    let variants = VariantArray::try_new(array.as_ref()).context(ArrowComputeSnafu)?;
    (0..variants.len())
        .map(|i| {
            if variants.is_null(i) {
                Ok(None)
            } else {
                let value = variants.try_value(i).context(ArrowComputeSnafu)?;
                if let Some(projection) = members
                    && value.as_object().is_some()
                {
                    let mut object = serde_json::Map::new();
                    for key in &projection.members {
                        if let Some(child) = value.get_object_field(key) {
                            let projected = match projection.array.as_deref() {
                                Some(JsonArrayProjection::Probe { field, value }) => {
                                    probe_array(&child, field, *value)
                                }
                                _ => None,
                            };
                            let json = match projected {
                                Some(json) => json,
                                None => child.to_json_value().context(ArrowComputeSnafu)?,
                            };
                            object.insert(key.clone(), json);
                        }
                    }
                    Ok(Some(serde_json::Value::Object(object)))
                } else {
                    value.to_json_value().context(ArrowComputeSnafu).map(Some)
                }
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

    #[test]
    fn test_variant_array_probe() -> Result<()> {
        let values = vec![
            Some(json!({"a":[{"n":0},{"n":7,"x":"first"},{"n":7}]})),
            Some(json!({"a":[{"n":1},{"n":8}]})),
            Some(json!({"a":[{"n":[7,8]},{"n":1}]})),
            Some(json!({"a":[{"n":7.0},{"n":1}]})),
            Some(json!({"a":[{"n":"7"},{"n":1}]})),
            Some(json!({"a":[{}, {"n":7}]})),
            Some(json!({"a":{"n":7}})),
            Some(json!({"a":null})),
            Some(json!({})),
            None,
        ];
        let array = json_values_to_variant(&values)?;
        let mut projection = JsonProjection::complete(["a".into()].into());
        assert_eq!(project_variant_values(&array, Some(&projection))?, values);
        projection.array = Some(Box::new(JsonArrayProjection::Probe {
            field: "n".into(),
            value: 7,
        }));
        let mut expected = values;
        expected[0] = Some(json!({"a":[{"n":7,"x":"first"}]}));
        expected[1] = Some(json!({"a":[]}));
        assert_eq!(project_variant_values(&array, Some(&projection))?, expected);

        // A single early hit must not bypass the evaluator's work budget.
        let large = json!({"a": vec![json!({"n":7}); 16_385]});
        let array = json_values_to_variant(&[Some(large.clone())])?;
        assert_eq!(
            project_variant_values(&array, Some(&projection))?,
            [Some(large)]
        );
        Ok(())
    }

    #[test]
    fn test_array_probe_checks_each_object_layout() -> Result<()> {
        let values = [
            // The cached position contains a decoy, then is out of bounds.
            json!([{"a":0,"n":0}, {"n":1,"z":7}, {"n":7}]),
            json!([{"n":1}, {"a":7,"n":2}, {"n":3}]),
            json!([{"n":1}, {"m":7}, {"n":7}]),
            json!([{"n":1}, {"a":7,"n":[7]}]),
            json!([{"n":1}, {"a":7,"n":"7"}]),
        ];
        let input = json_values_to_variant(&values.map(Some))?;
        let array = VariantArray::try_new(input.as_ref()).context(ArrowComputeSnafu)?;
        let result = |i| probe_array(&array.value(i), "n", 7);
        assert_eq!(result(0), Some(json!([{"n":7}])));
        assert_eq!(result(1), Some(json!([])));
        for i in 2..5 {
            assert_eq!(result(i), None);
        }
        Ok(())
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
