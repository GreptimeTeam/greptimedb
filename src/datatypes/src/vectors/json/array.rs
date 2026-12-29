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
use std::sync::Arc;

use arrow::compute::{can_cast_types, cast};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{Array, ArrayRef, GenericListArray, StructArray, new_null_array};
use arrow_schema::{DataType, Field};
use serde_json::Value;
use snafu::{OptionExt, ResultExt};

use crate::arrow_array::{
    binary_array_value, cast_string_array, is_string_dictionary, string_array_value,
    string_array_value_at_index,
};
use crate::data_type::{ConcreteDataType, DataType as _};
use crate::error::{
    AlignJsonArraySnafu, ArrowComputeSnafu, InvalidJsonSnafu, InvalidJsonbSnafu, Result,
};
use crate::extension::json::{
    JSON2_REMAINDER_FIELD_NAME, json2_remainder_field, json2_string_type,
};
use crate::json::value::{JsonVariant, decode_json_variant, decode_json2_variant};
use crate::json::{
    JsonSettings, TypeHintMismatchPolicy, coerce_json_value_to_type, coerce_json2_variant_to_type,
};
use crate::types::json_type::JsonStringEncoding;
use crate::vectors::MutableVector;
use crate::vectors::json::builder::{JsonVectorBuilder, json2_physical_data_type_with_strings};
use crate::vectors::json::variant::variant_to_json_variants;

pub struct JsonArray<'a> {
    inner: &'a ArrayRef,
}

impl JsonArray<'_> {
    /// Try to get the value (as a [Value]) at the index `i`.
    pub fn try_get_value(&self, i: usize) -> Result<Value> {
        let array = self.inner;
        if array.is_null(i) {
            return Ok(Value::Null);
        }

        let value = match array.data_type() {
            DataType::Null => Value::Null,
            DataType::Boolean => Value::Bool(array.as_boolean().value(i)),
            DataType::Int8 => Value::from(array.as_primitive::<Int8Type>().value(i)),
            DataType::Int16 => Value::from(array.as_primitive::<Int16Type>().value(i)),
            DataType::Int32 => Value::from(array.as_primitive::<Int32Type>().value(i)),
            DataType::Int64 => Value::from(array.as_primitive::<Int64Type>().value(i)),
            DataType::UInt8 => Value::from(array.as_primitive::<UInt8Type>().value(i)),
            DataType::UInt16 => Value::from(array.as_primitive::<UInt16Type>().value(i)),
            DataType::UInt32 => Value::from(array.as_primitive::<UInt32Type>().value(i)),
            DataType::UInt64 => Value::from(array.as_primitive::<UInt64Type>().value(i)),
            DataType::Float32 => Value::from(array.as_primitive::<Float32Type>().value(i)),
            DataType::Float64 => Value::from(array.as_primitive::<Float64Type>().value(i)),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                Value::String(string_array_value(array, i).to_string())
            }
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                let bytes = binary_array_value(array, i);
                decode_json_variant(bytes).map_err(|error| InvalidJsonbSnafu { error }.build())?
            }
            DataType::Struct(_) => {
                let structs = array.as_struct();
                let object = structs
                    .fields()
                    .iter()
                    .zip(structs.columns())
                    .map(|(field, column)| {
                        JsonArray::from(column)
                            .try_get_value(i)
                            .map(|v| (field.name().clone(), v))
                    })
                    .collect::<Result<_>>()?;
                Value::Object(object)
            }
            DataType::List(_) => {
                let lists = array.as_list::<i32>();
                let list = lists.value(i);
                let list = JsonArray::from(&list);
                let mut values = Vec::with_capacity(list.inner.len());
                for i in 0..list.inner.len() {
                    values.push(list.try_get_value(i)?);
                }
                Value::Array(values)
            }
            ty if is_string_dictionary(ty) => Value::from(string_array_value_at_index(array, i)),
            t => {
                return InvalidJsonSnafu {
                    value: format!("unknown JSON type {t}"),
                }
                .fail();
            }
        };
        Ok(value)
    }

    /// Projects a physical JSON2 array to a logical query type.
    ///
    /// TODO(LFC) Supersede `project_to_v2` to `project_to`.
    pub fn project_to_v2(&self, field: &Field, target: &DataType) -> Result<ArrayRef> {
        if json2_remainder_field(field)?.is_some() {
            let concrete_type = ConcreteDataType::from_arrow_type(target);
            let mut builder = concrete_type.create_mutable_vector(self.inner.len());
            self.visit_json2_rows(|value| {
                let value = coerce_json2_variant_to_type(value, &concrete_type)?;
                builder.try_push_value_ref(&value.as_value_ref())
            })?;
            Ok(builder.to_vector().to_arrow_array())
        } else {
            self.project_to_json2(target)
        }
    }

    /// Rewrites a JSON2 array from the current physical layout into the specified
    /// v2 physical layout.
    pub fn rewrite_to_v2(
        &self,
        field: &Field,
        logical_settings: &JsonSettings,
        target_layout: &JsonSettings,
    ) -> Result<ArrayRef> {
        self.rewrite_to_v2_with_type_hint_mismatch_policy(
            field,
            logical_settings,
            target_layout,
            TypeHintMismatchPolicy::Reject,
        )
    }

    /// Rewrites a JSON2 array to the specified v2 physical layout using the
    /// given type hint mismatch policy.
    pub fn rewrite_to_v2_with_type_hint_mismatch_policy(
        &self,
        field: &Field,
        logical_settings: &JsonSettings,
        target_layout: &JsonSettings,
        policy: TypeHintMismatchPolicy,
    ) -> Result<ArrayRef> {
        self.rewrite_with_string_encoding(
            field,
            logical_settings,
            target_layout,
            policy,
            JsonStringEncoding::Utf8View,
        )
    }

    /// Rewrites the layout using the requested Arrow encoding for explicit strings.
    pub fn rewrite_with_string_encoding(
        &self,
        field: &Field,
        logical_settings: &JsonSettings,
        target_layout: &JsonSettings,
        policy: TypeHintMismatchPolicy,
        strings: JsonStringEncoding,
    ) -> Result<ArrayRef> {
        let is_v2 = json2_remainder_field(field)?.is_some();
        let target = json2_physical_data_type_with_strings(target_layout, strings);
        let source = self.inner.data_type();
        if source == &DataType::Null {
            return Ok(new_null_array(&target, self.inner.len()));
        }
        if is_v2 {
            if source == &target {
                return Ok(self.inner.clone());
            }
            if strings == JsonStringEncoding::Utf8View
                && json2_string_type(source, &DataType::Utf8View).as_ref() == Some(&target)
            {
                return cast(self.inner.as_ref(), &target).context(ArrowComputeSnafu);
            }
        }

        let mut builder =
            JsonVectorBuilder::with_settings(target_layout, self.inner.len(), strings);
        let mut append = |value: JsonVariant| {
            if matches!(value, JsonVariant::Null) {
                builder.push_null();
                Ok(())
            } else {
                let value = logical_settings
                    .encode_variant_with_type_hint_mismatch_policy(value, policy)?;
                builder.try_push_value_ref(&value.as_value_ref())
            }
        };
        if is_v2 {
            self.visit_json2_rows(append)?;
        } else {
            for i in 0..self.inner.len() {
                append(self.try_get_json2_variant(i, false)?)?;
            }
        }
        Ok(builder.try_build()?.to_arrow_array())
    }

    /// Reads Arrow JSON2 values without routing floating point values through JSON text.
    fn try_get_json2_variant(&self, i: usize, omit_object_nulls: bool) -> Result<JsonVariant> {
        let array = self.inner;
        if array.is_null(i) {
            return Ok(JsonVariant::Null);
        }

        Ok(match array.data_type() {
            DataType::Null => JsonVariant::Null,
            DataType::Boolean => JsonVariant::Bool(array.as_boolean().value(i)),
            DataType::Int8 => (array.as_primitive::<Int8Type>().value(i) as i64).into(),
            DataType::Int16 => (array.as_primitive::<Int16Type>().value(i) as i64).into(),
            DataType::Int32 => (array.as_primitive::<Int32Type>().value(i) as i64).into(),
            DataType::Int64 => array.as_primitive::<Int64Type>().value(i).into(),
            DataType::UInt8 => (array.as_primitive::<UInt8Type>().value(i) as u64).into(),
            DataType::UInt16 => (array.as_primitive::<UInt16Type>().value(i) as u64).into(),
            DataType::UInt32 => (array.as_primitive::<UInt32Type>().value(i) as u64).into(),
            DataType::UInt64 => array.as_primitive::<UInt64Type>().value(i).into(),
            DataType::Float32 => (array.as_primitive::<Float32Type>().value(i) as f64).into(),
            DataType::Float64 => array.as_primitive::<Float64Type>().value(i).into(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                string_array_value(array, i).into()
            }
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                let mut value = decode_json2_variant(binary_array_value(array, i))?;
                if omit_object_nulls {
                    remove_null_json2_object_fields(&mut value);
                }
                value
            }
            DataType::Struct(_) => {
                let structs = array.as_struct();
                let mut object = BTreeMap::new();
                for (field, column) in structs.fields().iter().zip(structs.columns()) {
                    let value =
                        JsonArray::from(column).try_get_json2_variant(i, omit_object_nulls)?;
                    if !omit_object_nulls || !matches!(value, JsonVariant::Null) {
                        object.insert(field.name().clone(), value);
                    }
                }
                JsonVariant::Object(object)
            }
            DataType::List(_) => {
                let list = array.as_list::<i32>().value(i);
                let list = JsonArray::from(&list);
                let mut values = Vec::with_capacity(list.inner.len());
                for i in 0..list.inner.len() {
                    // Explicit object nulls inside arrays were not stripped by the old merge.
                    values.push(list.try_get_json2_variant(i, false)?);
                }
                JsonVariant::Array(values)
            }
            ty if is_string_dictionary(ty) => match string_array_value_at_index(array, i) {
                Some(value) => value.into(),
                None => JsonVariant::Null,
            },
            t => {
                return InvalidJsonSnafu {
                    value: format!("unknown JSON type {t}"),
                }
                .fail();
            }
        })
    }

    fn visit_json2_rows(&self, mut visit: impl FnMut(JsonVariant) -> Result<()>) -> Result<()> {
        let structs = self.inner.as_struct_opt().context(AlignJsonArraySnafu {
            reason: "JSON2 layout v2 root array must be a struct",
        })?;
        let remainder = structs.column_by_name(JSON2_REMAINDER_FIELD_NAME);
        let mut remainders = if let Some(remainder) = remainder {
            variant_to_json_variants(remainder)?
        } else {
            vec![None; structs.len()]
        };
        let mut path = Vec::new();

        for (i, remainder) in remainders.iter_mut().enumerate() {
            if structs.is_null(i) {
                visit(JsonVariant::Null)?;
                continue;
            }

            let mut object = match remainder.take() {
                None => BTreeMap::new(),
                Some(JsonVariant::Object(object)) => object,
                Some(value) => {
                    return InvalidJsonSnafu {
                        value: format!("JSON2 layout v2 remainder must be an object, got {value}"),
                    }
                    .fail();
                }
            };

            for (child, column) in structs.fields().iter().zip(structs.columns()) {
                if child.name() == JSON2_REMAINDER_FIELD_NAME {
                    continue;
                }
                // Null explicit fields are indistinguishable from missing paths; the
                // remainder contains the actual explicit JSON nulls.
                let value = JsonArray::from(column).try_get_json2_variant(i, true)?;
                if matches!(value, JsonVariant::Null) {
                    continue;
                }
                merge_explicit_value(&mut object, child.name().clone(), value, &mut path)?;
            }
            visit(JsonVariant::Object(object))?;
        }

        Ok(())
    }

    #[cfg(test)]
    fn json2_values(&self) -> Result<Vec<JsonVariant>> {
        let mut values = Vec::with_capacity(self.inner.len());
        self.visit_json2_rows(|value| {
            values.push(value);
            Ok(())
        })?;
        Ok(values)
    }

    /// Projects this JSON array to `target` for query evaluation.
    ///
    /// Unlike [`Self::widen_to`], projection tolerates lossy conversions:
    /// - source fields not present in `target` are discarded;
    /// - fields missing from the source are filled with typed null arrays;
    /// - values incompatible with the target type become NULL.
    ///
    /// Projection is applied recursively to structs and lists. Input nulls
    /// remain NULL. Errors unrelated to type incompatibility, such as invalid
    /// JSONB, are returned.
    pub fn project_to(&self, target: &DataType) -> Result<ArrayRef> {
        self.project_to_impl(target, false)
    }

    /// Projects JSON2 values using native numbers, including non-finite floats.
    pub fn project_to_json2(&self, target: &DataType) -> Result<ArrayRef> {
        self.project_to_impl(target, true)
    }

    fn project_to_impl(&self, target: &DataType, json2: bool) -> Result<ArrayRef> {
        if self.inner.data_type() == target {
            return Ok(self.inner.clone());
        }

        match (self.inner.data_type(), target) {
            (DataType::Struct(_), DataType::Struct(target_fields)) => {
                let struct_array = self.inner.as_struct();
                let mut columns = Vec::with_capacity(target_fields.len());
                for target_field in target_fields {
                    let column = struct_array
                        .column_by_name(target_field.name())
                        .map(|column| {
                            JsonArray::from(column).project_to_impl(target_field.data_type(), json2)
                        })
                        .transpose()?
                        .unwrap_or_else(|| {
                            new_null_array(target_field.data_type(), self.inner.len())
                        });
                    columns.push(column);
                }
                let projected = StructArray::try_new_with_length(
                    target_fields.clone(),
                    columns,
                    struct_array.nulls().cloned(),
                    struct_array.len(),
                )
                .context(ArrowComputeSnafu)?;
                Ok(Arc::new(projected))
            }
            (DataType::List(_), DataType::List(target_item)) => {
                let list_array = self.inner.as_list::<i32>();
                let item_projected = JsonArray::from(list_array.values())
                    .project_to_impl(target_item.data_type(), json2)?;
                Ok(Arc::new(
                    GenericListArray::<i32>::try_new(
                        target_item.clone(),
                        list_array.offsets().clone(),
                        item_projected,
                        list_array.nulls().cloned(),
                    )
                    .context(ArrowComputeSnafu)?,
                ))
            }
            _ => self.project_values_to(target, json2),
        }
    }

    fn project_values_to(&self, to_type: &DataType, json2: bool) -> Result<ArrayRef> {
        let from_type = self.inner.data_type();
        if to_type.is_string() && is_string_dictionary(from_type) {
            return cast_string_array(self.inner.as_ref(), to_type).context(ArrowComputeSnafu);
        }
        if can_fast_cast_types(from_type, to_type) {
            return cast(self.inner.as_ref(), to_type).context(ArrowComputeSnafu);
        }

        if json2 {
            let concrete_type = ConcreteDataType::from_arrow_type(to_type);
            let mut builder = concrete_type.create_mutable_vector(self.inner.len());
            for i in 0..self.inner.len() {
                let value = self.try_get_json2_variant(i, false)?;
                let value = coerce_json2_variant_to_type(value, &concrete_type)?;
                builder.try_push_value_ref(&value.as_value_ref())?;
            }
            Ok(builder.to_vector().to_arrow_array())
        } else {
            let values = (0..self.inner.len())
                .map(|i| self.try_get_value(i))
                .collect::<Result<Vec<_>>>()?;
            project_json_values(values, to_type)
        }
    }
}

fn merge_explicit_value(
    remainder: &mut BTreeMap<String, JsonVariant>,
    key: String,
    explicit: JsonVariant,
    path: &mut Vec<String>,
) -> Result<()> {
    let Some(existing) = remainder.get_mut(&key) else {
        remainder.insert(key, explicit);
        return Ok(());
    };
    path.push(key);

    let (JsonVariant::Object(remainder), JsonVariant::Object(explicit)) = (existing, explicit)
    else {
        return InvalidJsonSnafu {
            value: format!(
                "cannot merge '{}' in explicit fields and remainder: not both objects",
                path.join("."),
            ),
        }
        .fail();
    };
    for (key, value) in explicit {
        merge_explicit_value(remainder, key, value, path)?;
    }
    path.pop();
    Ok(())
}

// Binary object leaves are already decoded by this point. Match the existing rule
// that only object fields, not values inside arrays, are stripped before merging.
fn remove_null_json2_object_fields(value: &mut JsonVariant) {
    if let JsonVariant::Object(object) = value {
        object.retain(|_, value| {
            remove_null_json2_object_fields(value);
            !matches!(value, JsonVariant::Null)
        });
    }
}

/// Returns whether Arrow can cast between the types without JSON-aware projection.
/// Binary and nested types require JSONB decoding or recursive projection.
fn can_fast_cast_types(from_type: &DataType, to_type: &DataType) -> bool {
    let is_scalar = |data_type: &DataType| {
        data_type.is_numeric() || data_type.is_string() || data_type == &DataType::Boolean
    };

    is_scalar(from_type) && is_scalar(to_type) && can_cast_types(from_type, to_type)
}

fn project_json_values(values: Vec<Value>, to_type: &DataType) -> Result<ArrayRef> {
    let concrete_type = ConcreteDataType::from_arrow_type(to_type);
    let mut builder = concrete_type.create_mutable_vector(values.len());
    for value in values {
        let value = coerce_json_value_to_type(value, &concrete_type);
        builder.try_push_value_ref(&value.as_value_ref())?;
    }
    Ok(builder.to_vector().to_arrow_array())
}

impl<'a> From<&'a ArrayRef> for JsonArray<'a> {
    fn from(inner: &'a ArrayRef) -> Self {
        Self { inner }
    }
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use arrow_array::types::Int64Type;
    use arrow_array::{
        BinaryArray, BooleanArray, DictionaryArray, Float32Array, Float64Array, Int8Array,
        Int16Array, Int32Array, Int64Array, ListArray, StringArray, UInt8Array, UInt16Array,
        UInt32Array, UInt64Array,
    };
    use arrow_schema::{Field, Fields};
    use serde_json::json;

    use super::*;
    use crate::extension::json::{Json2ExtensionType, JsonMetadata};
    use crate::json::value::encode_json2_variant;
    use crate::json::{JsonSettings, JsonTypeHint};
    use crate::types::json_type::JsonNativeType;
    use crate::value::Value as NativeValue;
    use crate::vectors::json::variant::{
        json_values_to_variant, json_variants_to_variant, variant_field, variant_to_json_values,
    };

    #[test]
    fn dictionary_view_preserves_null_values_and_keys() -> Result<()> {
        let values = StringArray::from(vec![Some("post"), None, Some("")]);
        let keys = Int32Array::from(vec![Some(0), Some(1), Some(2), None]);
        let encoded: ArrayRef =
            Arc::new(DictionaryArray::try_new(keys, Arc::new(values)).context(ArrowComputeSnafu)?);
        let decoded = JsonArray::from(&encoded).project_to(&DataType::Utf8View)?;
        assert_eq!(
            decoded.as_string_view().iter().collect::<Vec<_>>(),
            [Some("post"), None, Some(""), None]
        );
        Ok(())
    }

    #[test]
    fn string_dictionary_layouts() -> Result<()> {
        let strings: ArrayRef = Arc::new(StringArray::from(vec![Some("post"), None]));
        for value in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let ty = DataType::Dictionary(Box::new(DataType::UInt16), Box::new(value));
            assert_eq!(JsonNativeType::try_from(&ty)?, JsonNativeType::String);
            let encoded = cast(&strings, &ty).context(ArrowComputeSnafu)?;
            let json = JsonArray::from(&encoded);
            assert!(Arc::ptr_eq(&encoded, &json.project_to(&ty)?));
            assert_eq!(json.try_get_value(0)?, json!("post"));
            assert_eq!(json.try_get_value(1)?, Value::Null);
            let decoded = json.project_to(&DataType::Utf8View)?;
            assert_eq!(
                decoded.as_string_view().iter().collect::<Vec<_>>(),
                [Some("post"), None]
            );
        }
        let numbers = DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Int64));
        assert!(!is_string_dictionary(&numbers));
        Ok(())
    }

    #[test]
    fn test_try_get_value() -> Result<()> {
        let nulls = new_null_array(&DataType::Null, 2);
        assert_eq!(JsonArray::from(&nulls).try_get_value(0)?, Value::Null);

        let bools: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true), None]));
        assert_eq!(JsonArray::from(&bools).try_get_value(0)?, json!(true));
        assert_eq!(JsonArray::from(&bools).try_get_value(1)?, Value::Null);

        let ints: ArrayRef = Arc::new(Int64Array::from(vec![Some(-7), None]));
        assert_eq!(JsonArray::from(&ints).try_get_value(0)?, json!(-7));
        assert_eq!(JsonArray::from(&ints).try_get_value(1)?, Value::Null);

        macro_rules! assert_number {
            ($array:expr, $expected:expr) => {{
                let array: ArrayRef = Arc::new($array);
                assert_eq!(JsonArray::from(&array).try_get_value(0)?, json!($expected));
            }};
        }
        assert_number!(Int8Array::from(vec![-8]), -8);
        assert_number!(Int16Array::from(vec![-16]), -16);
        assert_number!(Int32Array::from(vec![-32]), -32);
        assert_number!(UInt8Array::from(vec![8]), 8);
        assert_number!(UInt16Array::from(vec![16]), 16);
        assert_number!(UInt32Array::from(vec![32]), 32);
        assert_number!(Float32Array::from(vec![1.25]), 1.25);

        let floats: ArrayRef = Arc::new(Float64Array::from(vec![Some(1.5)]));
        assert_eq!(JsonArray::from(&floats).try_get_value(0)?, json!(1.5));

        let strings: ArrayRef = Arc::new(StringArray::from(vec![Some("hello"), None]));
        assert_eq!(JsonArray::from(&strings).try_get_value(0)?, json!("hello"));
        assert_eq!(JsonArray::from(&strings).try_get_value(1)?, Value::Null);

        let nested = jsonb::parse_value(br#"{"nested":[1,null,"x"]}"#)
            .unwrap()
            .to_vec();
        let null = jsonb::parse_value(b"null").unwrap().to_vec();
        let binaries: ArrayRef =
            Arc::new(BinaryArray::from(vec![nested.as_slice(), null.as_slice()]));
        assert_eq!(
            JsonArray::from(&binaries).try_get_value(0)?,
            json!({"nested": [1, null, "x"]})
        );
        assert_eq!(JsonArray::from(&binaries).try_get_value(1)?, Value::Null);

        let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1), None, Some(3)]),
            None,
        ]));
        assert_eq!(
            JsonArray::from(&lists).try_get_value(0)?,
            json!([1, null, 3])
        );
        assert_eq!(JsonArray::from(&lists).try_get_value(1)?, Value::Null);

        let structs: ArrayRef = Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("flag", DataType::Boolean, true)),
                Arc::new(BooleanArray::from(vec![Some(true), None])) as ArrayRef,
            ),
            (
                Arc::new(Field::new_list(
                    "items",
                    Field::new_list_field(DataType::Int64, true),
                    true,
                )),
                Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
                    Some(vec![Some(1), None]),
                    Some(vec![Some(2)]),
                ])) as ArrayRef,
            ),
        ]));
        assert_eq!(
            JsonArray::from(&structs).try_get_value(0)?,
            json!({"flag": true, "items": [1, null]})
        );
        assert_eq!(
            JsonArray::from(&structs).try_get_value(1)?,
            json!({"flag": null, "items": [2]})
        );

        Ok(())
    }

    #[test]
    fn test_cast_variant_to_utf8_view_preserves_json_null() -> Result<()> {
        let encode = |json: &[u8]| jsonb::parse_value(json).unwrap().to_vec();
        let json_null = encode(b"null");
        let object = encode(br#"{"value":1}"#);
        let string = encode(br#""text""#);
        let variants: ArrayRef = Arc::new(BinaryArray::from(vec![
            Some(json_null.as_slice()),
            Some(object.as_slice()),
            Some(string.as_slice()),
            None,
        ]));

        let casted = JsonArray::from(&variants).project_to(&DataType::Utf8View)?;
        let casted = casted.as_string_view();
        assert!(casted.is_null(0));
        assert_eq!(casted.value(1), r#"{"value":1}"#);
        assert_eq!(casted.value(2), "text");
        assert!(casted.is_null(3));
        let native = JsonArray::from(&variants).project_to_json2(&DataType::Utf8View)?;
        assert_eq!(native.as_string_view(), casted);

        Ok(())
    }

    #[test]
    fn test_project_plain_scalars() -> Result<()> {
        let integers: ArrayRef = Arc::new(Int64Array::from(vec![Some(42), Some(i64::MAX), None]));
        let projected = JsonArray::from(&integers).project_to(&DataType::Int32)?;
        let expected: ArrayRef = Arc::new(Int32Array::from(vec![Some(42), None, None]));
        assert_eq!(&expected, &projected);

        let booleans: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true), Some(false), None]));
        let projected = JsonArray::from(&booleans).project_to(&DataType::Float64)?;
        let expected: ArrayRef = Arc::new(Float64Array::from(vec![Some(1.0), Some(0.0), None]));
        assert_eq!(&expected, &projected);

        let strings: ArrayRef = Arc::new(StringArray::from(vec![Some("42"), Some("bad"), None]));
        let projected = JsonArray::from(&strings).project_to(&DataType::UInt64)?;
        let expected: ArrayRef = Arc::new(UInt64Array::from(vec![Some(42), None, None]));
        assert_eq!(&expected, &projected);

        Ok(())
    }

    #[test]
    fn test_align_variant_to_struct() -> Result<()> {
        let encode = |json: &[u8]| jsonb::parse_value(json).unwrap().to_vec();
        let object =
            encode(br#"{"nested":{"flag":true,"items":[1,2],"raw":{"x":1},"text":42,"value":42}}"#);
        let scalar = encode(b"1");
        let variants: ArrayRef = Arc::new(BinaryArray::from(vec![
            Some(object.as_slice()),
            None,
            Some(scalar.as_slice()),
        ]));
        let expected_type = DataType::Struct(Fields::from(vec![Field::new_struct(
            "nested",
            vec![
                Field::new("flag", DataType::Boolean, true),
                Field::new_list("items", Field::new_list_field(DataType::UInt64, true), true),
                Field::new("raw", DataType::Binary, true),
                Field::new("text", DataType::Utf8View, true),
                Field::new("value", DataType::UInt64, true),
            ],
            true,
        )]));

        let aligned = JsonArray::from(&variants).project_to(&expected_type)?;
        assert_eq!(&expected_type, aligned.data_type());
        assert_eq!(
            json!({
                "nested": {
                    "flag": true,
                    "items": [1, 2],
                    "raw": {"x": 1},
                    "text": "42",
                    "value": 42
                }
            }),
            JsonArray::from(&aligned).try_get_value(0)?
        );
        assert!(aligned.is_null(1));
        assert!(aligned.is_null(2));

        Ok(())
    }

    #[test]
    fn test_align_nested_variant_to_struct() -> Result<()> {
        let object = jsonb::parse_value(br#"{"flag":true,"value":42}"#)
            .unwrap()
            .to_vec();
        let variants: ArrayRef = Arc::new(BinaryArray::from(vec![Some(object.as_slice()), None]));
        let input: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("nested", DataType::Binary, true)),
            variants,
        )]));
        let expected_type = DataType::Struct(Fields::from(vec![Field::new_struct(
            "nested",
            vec![
                Field::new("flag", DataType::Boolean, true),
                Field::new("value", DataType::UInt64, true),
            ],
            true,
        )]));

        let aligned = JsonArray::from(&input).project_to(&expected_type)?;
        assert_eq!(&expected_type, aligned.data_type());
        assert_eq!(
            json!({"nested": {"flag": true, "value": 42}}),
            JsonArray::from(&aligned).try_get_value(0)?
        );
        assert_eq!(
            json!({"nested": null}),
            JsonArray::from(&aligned).try_get_value(1)?
        );

        Ok(())
    }

    #[test]
    fn test_reconstruct_json2_v2_value() -> Result<()> {
        let remainders = json_values_to_variant(&[
            Some(json!({"cold": 1, "nested": {"right": true}})),
            Some(json!({"!__remainder__!": "user value"})),
        ])?;
        let remainder = Arc::new(variant_field(JSON2_REMAINDER_FIELD_NAME, true));
        let nested = Arc::new(Field::new_struct(
            "nested",
            [Arc::new(Field::new("left", DataType::Utf8, true))],
            true,
        ));
        let nested_values: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("left", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec![Some("value"), None])) as ArrayRef,
        )]));
        let fields = Fields::from(vec![
            remainder,
            Arc::new(Field::new("count", DataType::Int64, true)),
            nested,
        ]);
        let array: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![
                remainders,
                Arc::new(Int64Array::from(vec![Some(42), None])),
                nested_values,
            ],
            None,
        ));
        let field = Field::new("data", DataType::Struct(fields), true).with_extension_type(
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(JsonSettings::default()))),
        );

        assert_eq!(
            JsonVariant::from(json!({
                "cold": 1,
                "count": 42,
                "nested": {"left": "value", "right": true}
            })),
            JsonArray::from(&array).json2_values()?[0]
        );
        assert_eq!(
            JsonVariant::from(json!({
                "!__remainder__!": "user value",
                "nested": {}
            })),
            JsonArray::from(&array).json2_values()?[1]
        );
        let target = DataType::Struct(
            vec![
                Arc::new(Field::new("cold", DataType::UInt64, true)),
                Arc::new(Field::new("count", DataType::Int64, true)),
            ]
            .into(),
        );
        let projected = JsonArray::from(&array).project_to_v2(&field, &target)?;
        assert_eq!(
            json!({"cold": 1, "count": 42}),
            JsonArray::from(&projected).try_get_value(0)?
        );
        assert_eq!(
            json!({"cold": null, "count": null}),
            JsonArray::from(&projected).try_get_value(1)?
        );
        Ok(())
    }

    #[test]
    fn test_json2_integer_jsonb_projection_matches_serde() -> Result<()> {
        use crate::types::parse_string_to_jsonb;

        let signed_values = [1, 0, -1, i64::MAX, i64::MIN];
        let signed: ArrayRef = Arc::new(Int64Array::from(signed_values.to_vec()));
        let unsigned: ArrayRef = Arc::new(UInt64Array::from(vec![u64::MAX; 5]));
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(
                vec![Some(1), Some(0), Some(-1)]
            );
            5
        ]));
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("a", DataType::Int64, true)),
            signed.clone(),
        )]));
        let legacy: ArrayRef = Arc::new(StructArray::from(vec![
            (Arc::new(Field::new("a", DataType::Int64, true)), signed),
            (
                Arc::new(Field::new("nested", nested.data_type().clone(), true)),
                nested,
            ),
            (
                Arc::new(Field::new("items", list.data_type().clone(), true)),
                list,
            ),
            (
                Arc::new(Field::new("large", DataType::UInt64, true)),
                unsigned,
            ),
        ]));
        let expected = signed_values.map(|value| {
            parse_string_to_jsonb(&format!(
                r#"{{"a":{value},"nested":{{"a":{value}}},"items":[1,0,-1],"large":{}}}"#,
                u64::MAX
            ))
            .unwrap()
        });
        let expected_one = parse_string_to_jsonb(r#"{"a":1}"#)?;
        let nested_one: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("a", DataType::Int64, true)),
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
        )]));
        let root_one = JsonArray::from(&nested_one).project_to_json2(&DataType::Binary)?;
        assert_eq!(
            root_one.as_binary::<i32>().value(0),
            expected_one.as_slice()
        );

        let check = |array: &ArrayRef, field: &Field| -> Result<()> {
            let binary = JsonArray::from(array).project_to_v2(field, &DataType::Binary)?;
            let binary = binary.as_binary::<i32>();
            for (index, expected) in expected.iter().enumerate() {
                assert_eq!(binary.value(index), expected.as_slice());
            }
            Ok(())
        };
        let legacy_field = Field::new("j", legacy.data_type().clone(), true).with_extension_type(
            Json2ExtensionType::new(Arc::new(JsonMetadata::new_v1(JsonSettings::default()))),
        );
        check(&legacy, &legacy_field)?;

        let empty_remainders = std::array::from_fn::<_, 5, _>(|_| Some(json!({})));
        let remainder = json_values_to_variant(&empty_remainders)?;
        let mut fields = legacy.as_struct().fields().to_vec();
        fields.push(Arc::new(variant_field(JSON2_REMAINDER_FIELD_NAME, true)));
        let mut columns = legacy.as_struct().columns().to_vec();
        columns.push(remainder);
        let explicit: ArrayRef = Arc::new(StructArray::new(fields.clone().into(), columns, None));
        let explicit_field = Field::new("j", DataType::Struct(fields.into()), true)
            .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                JsonSettings::default(),
            ))));
        let a = explicit.as_struct().column_by_name("a").unwrap();
        assert_eq!(a.data_type(), &DataType::Int64);
        assert_eq!(
            a.as_primitive::<Int64Type>().values().as_ref(),
            &signed_values
        );
        assert!(Arc::ptr_eq(
            a,
            &JsonArray::from(a).project_to_json2(&DataType::Int64)?
        ));
        check(&explicit, &explicit_field)?;

        let layout = JsonSettings::try_new(vec![], Some(10))?;
        let rewritten = JsonArray::from(&legacy).rewrite_to_v2(
            &legacy_field,
            &JsonSettings::default(),
            &layout,
        )?;
        let rewritten_field = Field::new("j", rewritten.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(layout))));
        check(&rewritten, &rewritten_field)?;

        let remainder_layout = JsonSettings::try_new(vec![], Some(0))?;
        let remainder = JsonArray::from(&explicit).rewrite_to_v2(
            &explicit_field,
            &JsonSettings::default(),
            &remainder_layout,
        )?;
        let remainder_field = Field::new("j", remainder.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                remainder_layout,
            ))));
        check(&remainder, &remainder_field)?;
        Ok(())
    }

    #[test]
    fn test_json2_string_projection_matches_finite_json() -> Result<()> {
        let values = [
            json!({"a": [1, 1.5, null, "x\"y"], "b": {"c": true}}),
            json!([1.25, "a\nb", false]),
            json!("plain"),
            Value::Null,
        ];
        let bytes = values
            .iter()
            .map(|value| jsonb::Value::from(value.clone()).to_vec())
            .collect::<Vec<_>>();
        let binary: ArrayRef = Arc::new(BinaryArray::from_iter(
            bytes.iter().map(|b| Some(b.as_slice())),
        ));
        let json = JsonArray::from(&binary);
        let old = json.project_to(&DataType::Utf8View)?;
        let native = json.project_to_json2(&DataType::Utf8View)?;
        assert_eq!(old.as_string_view(), native.as_string_view());
        Ok(())
    }

    #[test]
    fn test_json2_native_projection_and_rewrite_non_finite() -> Result<()> {
        fn object<const N: usize>(fields: [(&str, JsonVariant); N]) -> JsonVariant {
            JsonVariant::Object(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
        }
        let remainders = json_variants_to_variant(&[
            Some(object([
                (
                    "nested",
                    object([("cold", f64::INFINITY.into()), ("null", JsonVariant::Null)]),
                ),
                ("text", "NaN".into()),
                (
                    "list",
                    JsonVariant::Array(vec![
                        f64::NAN.into(),
                        f64::NEG_INFINITY.into(),
                        JsonVariant::Null,
                        "NaN".into(),
                    ]),
                ),
            ])),
            Some(object([])),
            None,
        ])?;
        let nested_field = Arc::new(Field::new_struct(
            "nested",
            vec![Field::new("hot", DataType::Float64, true)],
            true,
        ));
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("hot", DataType::Float64, true)),
            Arc::new(Float64Array::from(vec![Some(f64::NAN), None, Some(3.0)])) as ArrayRef,
        )]));
        let fields = Fields::from(vec![
            Arc::new(variant_field(JSON2_REMAINDER_FIELD_NAME, true)),
            nested_field,
        ]);
        let root = StructArray::try_new(
            fields.clone(),
            vec![remainders, nested],
            Some(vec![true, true, false].into()),
        )
        .context(ArrowComputeSnafu)?;
        let array: ArrayRef = Arc::new(root);
        let settings = JsonSettings::try_new(vec![], Some(0))?;
        let field = Field::new("j", DataType::Struct(fields), true).with_extension_type(
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(settings.clone()))),
        );
        let expected = object([
            (
                "nested",
                object([
                    ("hot", f64::NAN.into()),
                    ("cold", f64::INFINITY.into()),
                    ("null", JsonVariant::Null),
                ]),
            ),
            ("text", "NaN".into()),
            (
                "list",
                JsonVariant::Array(vec![
                    f64::NAN.into(),
                    f64::NEG_INFINITY.into(),
                    JsonVariant::Null,
                    "NaN".into(),
                ]),
            ),
        ]);
        let values = JsonArray::from(&array).json2_values()?;
        assert_eq!(values[0], expected);
        assert_eq!(values[1], object([("nested", object([]))]));
        assert_eq!(values[2], JsonVariant::Null);

        let binary = JsonArray::from(&array).project_to_v2(&field, &DataType::Binary)?;
        assert_eq!(
            decode_json2_variant(binary.as_binary::<i32>().value(0))?,
            expected
        );
        assert!(binary.is_null(2));

        let target = DataType::Struct(
            vec![Arc::new(Field::new_struct(
                "nested",
                vec![
                    Field::new("hot", DataType::Float64, true),
                    Field::new("cold", DataType::Float64, true),
                    Field::new("null", DataType::Float64, true),
                    Field::new("missing", DataType::Float64, true),
                ],
                true,
            ))]
            .into(),
        );
        let projected = JsonArray::from(&array).project_to_v2(&field, &target)?;
        let nested = projected
            .as_struct()
            .column_by_name("nested")
            .unwrap()
            .as_struct();
        assert!(
            nested["hot"]
                .as_primitive::<Float64Type>()
                .value(0)
                .is_nan()
        );
        assert_eq!(
            nested["cold"].as_primitive::<Float64Type>().value(0),
            f64::INFINITY
        );
        assert!(nested["null"].is_null(0));
        assert!(nested["missing"].is_null(0));
        assert!(nested["hot"].is_null(1));
        assert!(projected.is_null(2));

        // Read a reconstructed JSONB leaf through the JSON2-specific entry point.
        let projected = JsonArray::from(&binary).project_to_json2(&target)?;
        let nested = projected
            .as_struct()
            .column_by_name("nested")
            .unwrap()
            .as_struct();
        assert!(
            nested["hot"]
                .as_primitive::<Float64Type>()
                .value(0)
                .is_nan()
        );
        assert_eq!(
            nested["cold"].as_primitive::<Float64Type>().value(0),
            f64::INFINITY
        );

        // Adding an explicit path forces a rewrite instead of a layout reuse.
        let target_settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["nested".into(), "hot".into()],
                data_type: ConcreteDataType::float64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?;
        let layout = JsonSettings::try_new(
            vec![
                target_settings.type_hints()[0].clone(),
                JsonTypeHint {
                    path: vec!["unused".into()],
                    data_type: ConcreteDataType::string_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
            ],
            Some(0),
        )?;
        let rewritten = JsonArray::from(&array).rewrite_to_v2(&field, &target_settings, &layout)?;
        assert!(!Arc::ptr_eq(&array, &rewritten));
        let rewritten_field = Field::new("j", rewritten.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                target_settings,
            ))));
        let rewritten_values = JsonArray::from(&rewritten).json2_values()?;
        assert_eq!(rewritten_values[0], values[0]);
        // The logical hint inserts the missing hot path as an explicit JSON null.
        assert_eq!(
            rewritten_values[1],
            object([("nested", object([("hot", JsonVariant::Null)]))])
        );
        assert_eq!(rewritten_values[2], values[2]);
        let projected = JsonArray::from(&rewritten).project_to_v2(&rewritten_field, &target)?;
        let nested = projected
            .as_struct()
            .column_by_name("nested")
            .unwrap()
            .as_struct();
        assert!(
            nested["hot"]
                .as_primitive::<Float64Type>()
                .value(0)
                .is_nan()
        );
        Ok(())
    }

    #[test]
    fn test_json2_native_legacy_layout_rewrite() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("hot", DataType::Float64, true))]);
        let array: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(Float64Array::from(vec![
                Some(f64::NEG_INFINITY),
                None,
            ]))],
            None,
        ));
        let logical = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["hot".into()],
                data_type: ConcreteDataType::float64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?;
        let field = Field::new("j", DataType::Struct(fields), true).with_extension_type(
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(logical.clone()))),
        );
        let projected = JsonArray::from(&array).project_to_v2(&field, &DataType::Binary)?;
        let decoded = decode_json2_variant(projected.as_binary::<i32>().value(0))?;
        let JsonVariant::Object(value) = decoded else {
            panic!("expected object")
        };
        assert_eq!(value["hot"], JsonVariant::from(f64::NEG_INFINITY));
        let rewritten = JsonArray::from(&array).rewrite_to_v2(&field, &logical, &logical)?;
        let rows = JsonArray::from(&rewritten).json2_values()?;
        assert_eq!(rows[0], JsonVariant::Object(value));
        assert_eq!(
            rows[1],
            JsonVariant::Object(BTreeMap::from([("hot".into(), JsonVariant::Null)]))
        );
        Ok(())
    }

    #[test]
    fn test_json2_rewrite_enforces_type_hint_policy() -> Result<()> {
        let value = JsonVariant::Object(BTreeMap::from([("hot".into(), f64::INFINITY.into())]));
        let source_settings = JsonSettings::try_new(vec![], Some(0))?;
        let mut builder =
            JsonVectorBuilder::with_settings(&source_settings, 1, JsonStringEncoding::Utf8View);
        let value = NativeValue::Json(Box::new(crate::json::value::JsonValue::new(value)));
        builder.try_push_value_ref(&value.as_value_ref())?;
        let source = builder.try_build()?.to_arrow_array();
        let field = Field::new("j", source.data_type().clone(), true).with_extension_type(
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(source_settings))),
        );
        let target = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["hot".into()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?;
        assert!(
            JsonArray::from(&source)
                .rewrite_to_v2(&field, &target, &target)
                .is_err()
        );
        let rewritten = JsonArray::from(&source).rewrite_to_v2_with_type_hint_mismatch_policy(
            &field,
            &target,
            &target,
            TypeHintMismatchPolicy::CoerceOrNull,
        )?;
        assert!(rewritten.as_struct()["hot"].is_null(0));
        let rows = JsonArray::from(&rewritten).json2_values()?;
        assert_eq!(
            rows[0],
            JsonVariant::Object(BTreeMap::from([("hot".into(), JsonVariant::Null)]))
        );
        Ok(())
    }

    #[test]
    fn test_json2_native_binary_projection_and_mixed_array_rewrite() -> Result<()> {
        let null = JsonVariant::Null;
        let values = vec![
            Some(encode_json2_variant(f64::NAN.into())?),
            Some(encode_json2_variant(f64::INFINITY.into())?),
            Some(encode_json2_variant(f64::NEG_INFINITY.into())?),
            Some(encode_json2_variant("NaN".into())?),
            Some(encode_json2_variant(null)?),
            None,
        ];
        let binary: ArrayRef =
            Arc::new(BinaryArray::from_iter(values.iter().map(Option::as_deref)));
        let projected = JsonArray::from(&binary).project_to_json2(&DataType::Float64)?;
        let projected = projected.as_primitive::<Float64Type>();
        assert!(projected.value(0).is_nan());
        assert_eq!(projected.value(1), f64::INFINITY);
        assert_eq!(projected.value(2), f64::NEG_INFINITY);
        assert!(projected.value(3).is_nan()); // ordinary string-to-float cast
        assert!(projected.is_null(4));
        assert!(projected.is_null(5));
        let strings = JsonArray::from(&binary).project_to_json2(&DataType::Utf8View)?;
        let strings = strings.as_string_view();
        assert_eq!(strings.value(0), "NaN");
        assert_eq!(strings.value(3), "NaN");
        assert!(strings.is_null(4));

        let mixed = JsonVariant::Array(vec![f64::NAN.into(), "NaN".into(), JsonVariant::Null]);
        let source_settings = JsonSettings::try_new(vec![], Some(0))?;
        let mut builder =
            JsonVectorBuilder::with_settings(&source_settings, 1, JsonStringEncoding::Utf8View);
        let value = NativeValue::Json(Box::new(crate::json::value::JsonValue::new(
            JsonVariant::Object(BTreeMap::from([("mixed".into(), mixed.clone())])),
        )));
        builder.try_push_value_ref(&value.as_value_ref())?;
        let source = builder.try_build()?.to_arrow_array();
        let field = Field::new("j", source.data_type().clone(), true).with_extension_type(
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(source_settings.clone()))),
        );
        let target_settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["unused".into()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(1),
        )?;
        let rewritten =
            JsonArray::from(&source).rewrite_to_v2(&field, &source_settings, &target_settings)?;
        assert!(rewritten.as_struct().column_by_name("mixed").is_some());
        let values = JsonArray::from(&rewritten).json2_values()?;
        let JsonVariant::Object(object) = &values[0] else {
            panic!("expected object")
        };
        assert_eq!(object["mixed"], mixed);
        Ok(())
    }

    #[test]
    fn test_rewrite_to_v2_reuses_matching_layout() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["kind".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?;
        let value = settings.encode(json!({"kind": "access", "cold": 1}))?;
        let mut builder =
            JsonVectorBuilder::with_settings(&settings, 1, JsonStringEncoding::Utf8View);
        builder.try_push_value_ref(&value.as_value_ref())?;
        let array = builder.to_vector().to_arrow_array();
        let structs = array.as_struct();
        assert!(structs.column_by_name("kind").is_some());
        assert_eq!(
            vec![Some(json!({"cold": 1}))],
            variant_to_json_values(structs.column_by_name(JSON2_REMAINDER_FIELD_NAME).unwrap())?
        );
        let field = Field::new("data", array.data_type().clone(), true).with_extension_type(
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(settings.clone()))),
        );

        let rewritten = JsonArray::from(&array).rewrite_to_v2(&field, &settings, &settings)?;

        assert!(Arc::ptr_eq(&array, &rewritten));
        let dynamic = JsonArray::from(&array).rewrite_with_string_encoding(
            &field,
            &settings,
            &JsonSettings::default(),
            TypeHintMismatchPolicy::Reject,
            JsonStringEncoding::Utf8,
        )?;
        assert_eq!(
            dynamic.as_struct()["kind"].as_string::<i32>().value(0),
            "access"
        );
        Ok(())
    }

    #[test]
    fn test_project_partial_json2_v2_without_remainder() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("hot", DataType::Int64, true))]);
        let array: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
            None,
        ));
        let field = Field::new("data", DataType::Struct(fields), true).with_extension_type(
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(JsonSettings::default()))),
        );

        let projected = JsonArray::from(&array).project_to_v2(&field, field.data_type())?;
        assert!(Arc::ptr_eq(&array, &projected));
        Ok(())
    }

    #[test]
    fn test_reject_conflict_json2_v2_path() -> Result<()> {
        let remainders = json_values_to_variant(&[Some(json!({"count": 1}))])?;
        let fields = Fields::from(vec![
            Arc::new(variant_field(JSON2_REMAINDER_FIELD_NAME, true)),
            Arc::new(Field::new("count", DataType::Int64, true)),
        ]);
        let array: ArrayRef = Arc::new(StructArray::new(
            fields,
            vec![remainders, Arc::new(Int64Array::from(vec![2]))],
            None,
        ));
        let error = JsonArray::from(&array).json2_values().unwrap_err();
        assert!(
            error.to_string().contains(
                "cannot merge 'count' in explicit fields and remainder: not both objects"
            )
        );

        let JsonVariant::Object(mut remainder) = JsonVariant::from(json!({"count": 1})) else {
            unreachable!();
        };
        let error = merge_explicit_value(
            &mut remainder,
            "count".to_string(),
            JsonVariant::from(json!(1)),
            &mut Vec::new(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("cannot merge 'count'"));

        let JsonVariant::Object(mut remainder) = JsonVariant::from(json!({"nested": {"count": 1}}))
        else {
            unreachable!();
        };
        let error = merge_explicit_value(
            &mut remainder,
            "nested".to_string(),
            JsonVariant::from(json!({"count": 2})),
            &mut Vec::new(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("cannot merge 'nested.count'"));
        Ok(())
    }
}
