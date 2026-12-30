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

use std::collections::HashMap;
use std::sync::Arc;

use arrow::buffer::NullBuffer;
use arrow::compute::{CastOptions, can_cast_types, cast};
use arrow_array::builder::{ListBuilder, StringViewBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, GenericListArray, ListArray, StringViewArray, StructArray, new_null_array,
};
use arrow_schema::extension::ExtensionType;
use arrow_schema::{DataType, Field};
use parquet_variant::{Variant, VariantObject, VariantPath, VariantPathElement};
use parquet_variant_compute::{GetOptions, VariantArray, VariantType, variant_get};
use parquet_variant_json::VariantToJson;
use serde_json::Value;
use snafu::{OptionExt, ResultExt};

use super::{
    JSON2_INTERNAL_METADATA_KEY, REMAINDER_SHAPE_FIELD_NAME, REMAINDER_SHAPE_METADATA_VALUE,
    remainder_shape, with_remainder_shape,
};
use crate::arrow_array::{
    binary_array_value, cast_string_array, is_string_dictionary, string_array_value,
    string_array_value_at_index,
};
use crate::data_type::{ConcreteDataType, DataType as _};
use crate::error::{
    AlignJsonArraySnafu, ArrowComputeSnafu, InvalidJsonSnafu, InvalidJsonbSnafu, Result,
    UnsupportedArrowTypeSnafu,
};
use crate::extension::json::{
    JSON2_REMAINDER_FIELD_NAME, json2_remainder_field, json2_string_type,
};
use crate::json::value::decode_json_variant;
use crate::json::{JsonSettings, TypeHintMismatchPolicy, coerce_json_value_to_type};
use crate::types::json_type::JsonStringEncoding;
use crate::vectors::MutableVector;
use crate::vectors::json::builder::{
    JsonVectorBuilder, enable_json2_remainder_shape_capture, json2_physical_data_type_with_strings,
};
use crate::vectors::json::variant::variant_to_json_values;

pub struct JsonArray<'a> {
    inner: &'a ArrayRef,
}

/// Keys of the selected object and top-level string columns in request order.
/// Both outputs mask SQL NULL rows, including the children of null structs.
pub struct JsonObjectProjection {
    pub keys: ListArray,
    pub strings: Vec<StringViewArray>,
}

struct ObjectProjectionBuilder {
    keys: ListBuilder<StringViewBuilder>,
    strings: Vec<StringViewBuilder>,
}

impl ObjectProjectionBuilder {
    fn new(rows: usize, columns: usize) -> Self {
        Self {
            keys: ListBuilder::with_capacity(StringViewBuilder::new(), rows),
            strings: (0..columns)
                .map(|_| StringViewBuilder::with_capacity(rows))
                .collect(),
        }
    }

    fn append_null(&mut self) {
        self.keys.append_null();
        for builder in &mut self.strings {
            builder.append_null();
        }
    }

    fn finish(mut self) -> JsonObjectProjection {
        JsonObjectProjection {
            keys: self.keys.finish(),
            strings: self
                .strings
                .iter_mut()
                .map(StringViewBuilder::finish)
                .collect(),
        }
    }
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
            project_json_values(self.json2_values()?, target)
        } else {
            self.project_to(target)
        }
    }

    /// Projects a scalar field stored only in the JSON2 v2 remainder at `path`.
    ///
    /// The physical root must be a struct containing a Variant remainder and
    /// any expanded fields. The path must be non-empty, with already-parsed
    /// literal object keys (including empty strings). Expanded paths and paths
    /// beneath expanded non-struct or Variant fields are rejected. Unexpanded
    /// siblings under expanded structs are allowed. Rows with a null root or a
    /// missing path project as null.
    ///
    /// The target must be a scalar Arrow type: dictionary and nested targets are
    /// rejected with an unsupported-type error. A successful projection returns
    /// exactly `target`; targets whose stored encoding cannot reproduce it, such
    /// as `LargeBinary` or a timestamp with a time zone, are rejected as well.
    ///
    /// A `Float32` target converts directly; a query's narrow projection through
    /// `Float64` may round differently.
    pub fn project_remainder_path(&self, path: &[String], target: &DataType) -> Result<ArrayRef> {
        if target.is_nested() || matches!(target, DataType::Dictionary(..)) {
            return UnsupportedArrowTypeSnafu {
                arrow_type: target.clone(),
            }
            .fail();
        }
        let structs = self.inner.as_struct_opt().context(AlignJsonArraySnafu {
            reason: "JSON2 layout v2 root array must be a struct",
        })?;
        let remainder =
            structs
                .column_by_name(JSON2_REMAINDER_FIELD_NAME)
                .context(AlignJsonArraySnafu {
                    reason: "JSON2 layout v2 root array must contain a remainder field",
                })?;
        if path.is_empty() {
            return AlignJsonArraySnafu {
                reason: "JSON2 remainder path must contain at least one segment",
            }
            .fail();
        }
        let mut fields = structs.fields();
        for (i, segment) in path.iter().enumerate() {
            let Some(child) = fields.iter().find(|field| {
                field.name() == segment && (i > 0 || field.name() != JSON2_REMAINDER_FIELD_NAME)
            }) else {
                break;
            };
            if i + 1 == path.len() || child.extension_type_name() == Some(VariantType::NAME) {
                return AlignJsonArraySnafu {
                    reason: "JSON2 remainder path overlaps an expanded field",
                }
                .fail();
            }
            match child.data_type() {
                DataType::Struct(children) => fields = children,
                _ => {
                    return AlignJsonArraySnafu {
                        reason: "JSON2 remainder path overlaps an expanded field",
                    }
                    .fail();
                }
            }
        }
        let variant_path = VariantPath::new(
            path.iter()
                .map(|segment| VariantPathElement::field(segment.as_str()))
                .collect(),
        );
        let extracted = variant_get(
            remainder,
            GetOptions::new_with_path(variant_path).with_cast_options(CastOptions {
                safe: false,
                ..Default::default()
            }),
        )
        .context(ArrowComputeSnafu)?;
        let mut values = if extracted.data_type().is_null() {
            vec![Value::Null; structs.len()]
        } else {
            variant_to_json_values(&extracted)?
                .into_iter()
                .map(|value| value.unwrap_or(Value::Null))
                .collect()
        };
        for (i, value) in values.iter_mut().enumerate() {
            if structs.is_null(i) {
                *value = Value::Null;
            }
        }
        let projected = project_json_values(values, target)?;
        if projected.data_type() != target {
            return UnsupportedArrowTypeSnafu {
                arrow_type: target.clone(),
            }
            .fail();
        }
        Ok(projected)
    }

    /// Projects sorted object keys and optional top-level STRING predicates.
    /// An empty path selects the root. Each path segment and predicate name is
    /// literal, including any dots. Missing or non-object paths yield a null list
    /// without masking predicates from the root. The caller must read
    /// the complete root, including every expanded field.
    pub fn project_object_keys(
        &self,
        field: &Field,
        path: &[String],
        names: &[&str],
    ) -> Result<JsonObjectProjection> {
        if let Some(output) = self.try_project_object_keys(field, path, names)? {
            return Ok(output);
        }

        // A split object used as a predicate needs both branches. Consume
        // reconstructed rows directly without encoding and decoding JSONB.
        let mut output = ObjectProjectionBuilder::new(self.inner.len(), names.len());
        self.visit_rows(json2_remainder_field(field)?.is_some(), |value| {
            if !value.is_object() {
                output.append_null();
                return Ok(());
            }
            let selected = path.iter().try_fold(&value, |v, name| v.get(name));
            if let Some(selected) = selected.and_then(Value::as_object) {
                for key in selected.keys() {
                    output.keys.values().append_value(key);
                }
                output.keys.append(true);
            } else {
                output.keys.append_null();
            }
            for (builder, name) in output.strings.iter_mut().zip(names) {
                append_json_string(builder, &value[*name]);
            }
            Ok(())
        })?;
        Ok(output.finish())
    }

    fn try_project_object_keys(
        &self,
        field: &Field,
        path: &[String],
        names: &[&str],
    ) -> Result<Option<JsonObjectProjection>> {
        let Some(remainder) = json2_remainder_field(field)? else {
            return Ok(None);
        };
        let root = self.inner.as_struct_opt().context(AlignJsonArraySnafu {
            reason: "JSON2 layout v2 root array must be a struct",
        })?;
        let column = root
            .column_by_name(remainder.name())
            .context(AlignJsonArraySnafu {
                reason: "missing JSON2 remainder column",
            })?;
        let remainder = VariantArray::try_new(column.as_ref()).context(ArrowComputeSnafu)?;
        if remainder.typed_value_column().is_some() {
            return Ok(None);
        }

        let mut columns = Vec::with_capacity(names.len());
        for &name in names {
            // The physical remainder name is also a legal user key.
            let column = root
                .column_by_name(name)
                .filter(|_| name != JSON2_REMAINDER_FIELD_NAME);
            // A struct can have additional children in the remainder.
            if column.is_some_and(|c| c.as_struct_opt().is_some()) {
                return Ok(None);
            }
            columns.push(column);
        }

        let Some(expanded) = ExpandedObject::resolve(root, path) else {
            return Ok(None);
        };
        let mut output = ObjectProjectionBuilder::new(root.len(), names.len());
        for i in 0..root.len() {
            if root.is_null(i) {
                output.append_null();
                continue;
            }
            let object = remainder_object(&remainder, i)?;
            for ((name, column), builder) in names.iter().zip(&columns).zip(&mut output.strings) {
                if let Some(s) = column.and_then(|c| string_array_value_at_index(c, i)) {
                    builder.append_value(s);
                    continue;
                }
                if let Some(c) = column
                    && c.is_valid(i)
                    && !is_string_dictionary(c.data_type())
                {
                    append_json_string(builder, &JsonArray::from(*c).try_get_value(i)?);
                    continue;
                }
                match object.as_ref().and_then(|obj| obj.get(name)) {
                    None | Some(Variant::Null) => builder.append_null(),
                    Some(value) => match value.as_string() {
                        Some(s) => builder.append_value(s),
                        None => append_json_string(
                            builder,
                            &value.to_json_value().context(ArrowComputeSnafu)?,
                        ),
                    },
                }
            }

            let selected = object.and_then(|root| {
                path.iter()
                    .try_fold(root, |obj, segment| match obj.get(segment)? {
                        Variant::Object(child) => Some(child),
                        _ => None,
                    })
            });
            let fields = expanded.fields_at(i);
            if fields.is_none() && selected.is_none() {
                output.keys.append_null();
                continue;
            }
            let keys = fields
                .unwrap_or_default()
                .iter()
                .filter(|(_, nulls, _)| nulls.as_ref().is_none_or(|n| n.is_valid(i)))
                .map(|(name, _, object)| (*name, *object));
            append_object_keys(output.keys.values(), keys, selected.as_ref())?;
            output.keys.append(true);
        }
        Ok(Some(output.finish()))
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
        if let Some(array) = self.reuse_target_layout(is_v2, target_layout, strings)? {
            return Ok(array);
        }

        self.build_rewritten(
            is_v2,
            logical_settings,
            target_layout,
            policy,
            strings,
            false,
        )
    }

    /// Rewrites the layout and, in the same encoding pass, captures the remainder shape of every
    /// re-encoded row.
    ///
    /// Returns `None` when the array already has the target layout, is all null, or only needs its
    /// strings cast to views. Those rows are never re-encoded to capture a shape, so the caller
    /// supplies an all-unknown shape instead and keeps the rows on the Variant walk.
    pub fn rewrite_with_string_encoding_and_shape(
        &self,
        field: &Field,
        logical_settings: &JsonSettings,
        target_layout: &JsonSettings,
        policy: TypeHintMismatchPolicy,
        strings: JsonStringEncoding,
    ) -> Result<Option<ArrayRef>> {
        let is_v2 = json2_remainder_field(field)?.is_some();
        if self
            .reuse_target_layout(is_v2, target_layout, strings)?
            .is_some()
        {
            return Ok(None);
        }

        let array = self.build_rewritten(
            is_v2,
            logical_settings,
            target_layout,
            policy,
            strings,
            true,
        )?;
        Ok(carries_remainder_shape(&array).then_some(array))
    }

    /// Returns the array when it already has the target physical layout.
    fn reuse_target_layout(
        &self,
        is_v2: bool,
        target_layout: &JsonSettings,
        strings: JsonStringEncoding,
    ) -> Result<Option<ArrayRef>> {
        let target = json2_physical_data_type_with_strings(target_layout, strings);
        let source = self.inner.data_type();
        if source == &DataType::Null {
            return Ok(Some(new_null_array(&target, self.inner.len())));
        }
        if !is_v2 {
            return Ok(None);
        }
        if source == &target {
            return Ok(Some(self.inner.clone()));
        }
        if strings == JsonStringEncoding::Utf8View
            && json2_string_type(source, &DataType::Utf8View).as_ref() == Some(&target)
        {
            return cast(self.inner.as_ref(), &target)
                .context(ArrowComputeSnafu)
                .map(Some);
        }

        Ok(None)
    }

    fn build_rewritten(
        &self,
        is_v2: bool,
        logical_settings: &JsonSettings,
        target_layout: &JsonSettings,
        policy: TypeHintMismatchPolicy,
        strings: JsonStringEncoding,
        capture_shape: bool,
    ) -> Result<ArrayRef> {
        let mut builder =
            JsonVectorBuilder::with_settings(target_layout, self.inner.len(), strings);
        if capture_shape {
            enable_json2_remainder_shape_capture(&mut builder, self.inner.len());
        }
        self.visit_rows(is_v2, |value| {
            if value.is_null() {
                builder.push_null();
                Ok(())
            } else {
                let value =
                    logical_settings.encode_with_type_hint_mismatch_policy(value, policy)?;
                builder.try_push_value_ref(&value.as_value_ref())
            }
        })?;
        Ok(builder.try_build()?.to_arrow_array())
    }

    fn visit_rows(&self, is_v2: bool, mut visit: impl FnMut(Value) -> Result<()>) -> Result<()> {
        if is_v2 {
            return self.visit_json2_rows(visit);
        }
        for i in 0..self.inner.len() {
            visit(self.try_get_value(i)?)?;
        }
        Ok(())
    }

    fn json2_values(&self) -> Result<Vec<Value>> {
        let mut values = Vec::with_capacity(self.inner.len());
        self.visit_json2_rows(|value| {
            values.push(value);
            Ok(())
        })?;
        Ok(values)
    }

    fn visit_json2_rows(&self, mut visit: impl FnMut(Value) -> Result<()>) -> Result<()> {
        let structs = self.inner.as_struct_opt().context(AlignJsonArraySnafu {
            reason: "JSON2 layout v2 root array must be a struct",
        })?;
        let remainder = structs.column_by_name(JSON2_REMAINDER_FIELD_NAME);
        let mut remainders = if let Some(remainder) = remainder {
            variant_to_json_values(remainder)?
        } else {
            vec![None; structs.len()]
        };
        let mut path = Vec::new();
        // Only the trailing, fully marked shape child is writer-internal. A user field that
        // shares its name is user data.
        let shape_index = remainder_shape(structs).map(|_| structs.num_columns() - 1);

        for (i, remainder) in remainders.iter_mut().enumerate() {
            if structs.is_null(i) {
                visit(Value::Null)?;
                continue;
            }

            let mut object = match remainder.take() {
                None => serde_json::Map::new(),
                Some(Value::Object(object)) => object,
                Some(value) => {
                    return InvalidJsonSnafu {
                        value: format!("JSON2 layout v2 remainder must be an object, got {value}"),
                    }
                    .fail();
                }
            };

            for (index, (child, column)) in
                structs.fields().iter().zip(structs.columns()).enumerate()
            {
                if child.name() == JSON2_REMAINDER_FIELD_NAME || Some(index) == shape_index {
                    continue;
                }
                let mut value = JsonArray::from(column).try_get_value(i)?;
                // Arrow child nulls cannot distinguish a missing path from an explicit JSON
                // null. Builders preserve explicit null presence in the remainder, so nulls
                // from the explicit branch must be discarded before merging both branches.
                remove_null_object_fields(&mut value);
                if value.is_null() {
                    continue;
                }
                merge_explicit_value(&mut object, child.name().clone(), value, &mut path)?;
            }
            visit(Value::Object(object))?;
        }

        Ok(())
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
                        .map(|column| JsonArray::from(column).project_to(target_field.data_type()))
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
                let item_projected =
                    JsonArray::from(list_array.values()).project_to(target_item.data_type())?;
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
            _ => self.project_values_to(target),
        }
    }

    fn project_values_to(&self, to_type: &DataType) -> Result<ArrayRef> {
        let from_type = self.inner.data_type();
        if to_type.is_string() && is_string_dictionary(from_type) {
            return cast_string_array(self.inner.as_ref(), to_type).context(ArrowComputeSnafu);
        }
        if can_fast_cast_types(from_type, to_type) {
            return cast(self.inner.as_ref(), to_type).context(ArrowComputeSnafu);
        }

        let values = (0..self.inner.len())
            .map(|i| self.try_get_value(i))
            .collect::<Result<Vec<_>>>()?;
        project_json_values(values, to_type)
    }
}

/// The expanded side of one object path, resolved once for the entire batch.
struct ExpandedObject<'a> {
    present: bool,
    nulls: Option<NullBuffer>,
    fields: Vec<ExpandedField<'a>>,
}

type ExpandedField<'a> = (&'a str, Option<NullBuffer>, bool);

impl<'a> ExpandedObject<'a> {
    fn resolve(root: &'a StructArray, path: &[String]) -> Option<Self> {
        let mut current = root;
        let mut nulls = None;
        for (depth, segment) in path.iter().enumerate() {
            // Only the root's remainder field is internal.
            let child = current
                .column_by_name(segment)
                .filter(|_| depth != 0 || segment != JSON2_REMAINDER_FIELD_NAME);
            if child.is_some_and(|c| c.data_type().is_binary()) {
                // An opaque JSONB leaf can itself contain the selected object.
                return None;
            }
            let Some(child) = child.and_then(|c| c.as_struct_opt()) else {
                return Some(Self {
                    present: false,
                    nulls: None,
                    fields: Vec::new(),
                });
            };
            nulls = NullBuffer::union(nulls.as_ref(), child.nulls());
            current = child;
        }

        // Missing children have null Arrow values. Explicit JSON nulls are
        // preserved in the remainder. Resolve dictionary nulls once per batch.
        let mut fields = current
            .fields()
            .iter()
            .zip(current.columns())
            .filter(|(f, _)| !path.is_empty() || f.name() != JSON2_REMAINDER_FIELD_NAME)
            .map(|(f, c)| {
                (
                    f.name().as_str(),
                    c.logical_nulls(),
                    c.as_struct_opt().is_some(),
                )
            })
            .collect::<Vec<_>>();
        fields.sort_unstable_by_key(|(name, _, _)| *name);
        Some(Self {
            present: true,
            nulls,
            fields,
        })
    }

    fn fields_at(&self, i: usize) -> Option<&[ExpandedField<'a>]> {
        (self.present && self.nulls.as_ref().is_none_or(|n| n.is_valid(i))).then_some(&self.fields)
    }
}

fn append_json_string(builder: &mut StringViewBuilder, value: &Value) {
    match value {
        Value::Null => builder.append_null(),
        Value::String(s) => builder.append_value(s),
        v => builder.append_value(v.to_string()),
    }
}

fn remainder_object(remainder: &VariantArray, i: usize) -> Result<Option<VariantObject<'_, '_>>> {
    if remainder.is_null(i) {
        return Ok(None);
    }
    match remainder.try_value(i).context(ArrowComputeSnafu)? {
        Variant::Object(object) => Ok(Some(object)),
        _ => InvalidJsonSnafu {
            value: "JSON2 layout v2 remainder must be an object".to_string(),
        }
        .fail(),
    }
}

// Merge the sorted field names in a single pass without a per-row set or sort.
fn append_object_keys<'a>(
    keys: &mut StringViewBuilder,
    expanded: impl Iterator<Item = (&'a str, bool)>,
    object: Option<&VariantObject<'_, '_>>,
) -> Result<()> {
    let mut expanded = expanded.peekable();
    if let Some(object) = object {
        // Like the whole-object reader, expect a valid Variant from the JSON2
        // writer. Only inspect a value when both branches contain the same key.
        for index in 0..object.len() {
            let name = object.field_name(index).context(AlignJsonArraySnafu {
                reason: "missing JSON2 remainder field name",
            })?;
            while let Some((key, _)) = expanded.next_if(|(key, _)| *key < name) {
                keys.append_value(key);
            }
            // A nested object can have children in both branches.
            if let Some((_, is_object)) = expanded.next_if(|(key, _)| *key == name)
                && (!is_object || !matches!(object.field(index), Some(Variant::Object(_))))
            {
                return InvalidJsonSnafu {
                    value: format!(
                        "cannot merge '{name}' in explicit fields and remainder: not both objects"
                    ),
                }
                .fail();
            }
            keys.append_value(name);
        }
    }
    for (name, _) in expanded {
        keys.append_value(name);
    }
    Ok(())
}

/// Arrow type of the writer-internal remainder-shape child of a JSON2 value struct.
fn remainder_shape_data_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Binary))
}

/// Field of the writer-internal remainder-shape child, marked for its consumers.
fn remainder_shape_field() -> Field {
    Field::new(
        REMAINDER_SHAPE_FIELD_NAME,
        remainder_shape_data_type(),
        true,
    )
    .with_metadata(HashMap::from([(
        JSON2_INTERNAL_METADATA_KEY.to_string(),
        REMAINDER_SHAPE_METADATA_VALUE.to_string(),
    )]))
}

/// Returns `data_type` with an appended remainder-shape child when it is a JSON2 value struct.
///
/// A shaped value struct keeps every original child, so a reader that walks the explicit fields
/// and the Variant remainder sees the same value with or without the shape.
pub fn with_remainder_shape_child(data_type: &DataType) -> Option<DataType> {
    let DataType::Struct(fields) = data_type else {
        return None;
    };
    if !fields
        .iter()
        .any(|field| field.name() == JSON2_REMAINDER_FIELD_NAME)
    {
        return None;
    }
    let mut fields = fields.iter().cloned().collect::<Vec<_>>();
    fields.push(Arc::new(remainder_shape_field()));
    Some(DataType::Struct(fields.into()))
}

/// Appends an all-unknown remainder-shape child to a JSON2 value struct, so every row keeps
/// falling back to its Variant remainder.
///
/// Returns `None` when `array` is not a struct, and `array` itself when it already carries a
/// marked shape.
pub fn with_unknown_remainder_shape(array: &ArrayRef) -> Option<ArrayRef> {
    let structs = array.as_any().downcast_ref::<StructArray>()?;
    if remainder_shape(structs).is_some() {
        return Some(array.clone());
    }
    let shape = new_null_array(&remainder_shape_data_type(), structs.len());
    Some(Arc::new(with_remainder_shape(structs, shape)))
}

fn carries_remainder_shape(array: &ArrayRef) -> bool {
    array
        .as_any()
        .downcast_ref::<StructArray>()
        .is_some_and(|structs| remainder_shape(structs).is_some())
}

fn merge_explicit_value(
    remainder: &mut serde_json::Map<String, Value>,
    key: String,
    explicit: Value,
    path: &mut Vec<String>,
) -> Result<()> {
    let Some(existing) = remainder.get_mut(&key) else {
        remainder.insert(key, explicit);
        return Ok(());
    };
    path.push(key);

    let (Value::Object(remainder), Value::Object(explicit)) = (existing, explicit) else {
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

fn remove_null_object_fields(value: &mut Value) {
    let Value::Object(object) = value else {
        return;
    };
    object.retain(|_, value| {
        remove_null_object_fields(value);
        !value.is_null()
    });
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
    let concrete_type = ConcreteDataType::try_from(to_type)?;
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

    use arrow_array::types::{Int64Type, UInt32Type};
    use arrow_array::{
        BinaryArray, BooleanArray, DictionaryArray, Float32Array, Float64Array, Int8Array,
        Int16Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray, UInt8Array,
        UInt16Array, UInt32Array, UInt64Array,
    };
    use arrow_schema::{Field, Fields, Schema, TimeUnit};
    use serde_json::json;

    use super::*;
    use crate::error::Error;
    use crate::extension::json::{Json2ExtensionType, JsonMetadata};
    use crate::json::{JsonSettings, JsonTypeHint};
    use crate::types::json_type::JsonNativeType;
    use crate::value::ValueRef;
    use crate::vectors::json::variant::{json_values_to_variant, variant_field};
    use crate::vectors::json::{strip_remainder_shapes, stripped_remainder_shapes};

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

    fn kind_settings() -> JsonSettings {
        JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["kind".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )
        .unwrap()
    }

    /// Builds a JSON2 v2 array by encoding `values` with `settings`.
    fn json2_array(
        settings: &JsonSettings,
        strings: JsonStringEncoding,
        values: &[Value],
    ) -> ArrayRef {
        let mut builder = JsonVectorBuilder::with_settings(settings, values.len(), strings);
        for value in values {
            if value.is_null() {
                builder.push_null();
                continue;
            }
            let encoded = settings.encode(value.clone()).unwrap();
            builder.try_push_value_ref(&encoded.as_value_ref()).unwrap();
        }
        builder.try_build().unwrap().to_arrow_array()
    }

    fn json2_field(name: &str, array: &ArrayRef, settings: &JsonSettings) -> Field {
        let extension = Json2ExtensionType::new(Arc::new(JsonMetadata::new(settings.clone())));
        Field::new(name, array.data_type().clone(), true).with_extension_type(extension)
    }

    fn shape_of(array: &ArrayRef) -> &DictionaryArray<UInt32Type> {
        remainder_shape(array.as_struct()).expect("expected a marked shape child")
    }

    #[test]
    fn test_rewrite_with_shape_matches_plain_rewrite() -> Result<()> {
        let target = kind_settings();
        let dynamic = JsonSettings::try_new(vec![], Some(0))?;
        let values = [
            json!({"kind": "access", "extra": {"leaf": [1, true]}}),
            json!({"kind": null, "count": 2}),
            Value::Null,
        ];
        let source = json2_array(&dynamic, JsonStringEncoding::Utf8View, &values);
        let source_field = json2_field("j", &source, &dynamic);
        let plain = JsonArray::from(&source).rewrite_with_string_encoding(
            &source_field,
            &dynamic,
            &target,
            TypeHintMismatchPolicy::CoerceOrNull,
            JsonStringEncoding::Utf8View,
        )?;
        let shaped = JsonArray::from(&source)
            .rewrite_with_string_encoding_and_shape(
                &source_field,
                &dynamic,
                &target,
                TypeHintMismatchPolicy::CoerceOrNull,
                JsonStringEncoding::Utf8View,
            )?
            .expect("expected a captured remainder shape");

        assert_eq!(
            with_remainder_shape_child(plain.data_type()).unwrap(),
            *shaped.data_type()
        );
        // The encoding pass itself is unchanged: the marked shape child is only appended.
        let plain_structs = plain.as_struct();
        let shaped_structs = shaped.as_struct();
        let shape_index = shaped_structs.num_columns() - 1;
        assert_eq!(
            &plain_structs.fields()[..],
            &shaped_structs.fields()[..shape_index]
        );
        assert_eq!(
            plain_structs.columns(),
            &shaped_structs.columns()[..shape_index]
        );

        let shape = shape_of(&shaped);
        assert_eq!(values.len(), shape.len());
        assert!(!shape.is_null(0));
        assert!(!shape.is_null(1));
        // A SQL null row has no remainder, so it carries no shape and its consumers walk.
        assert!(shape.is_null(2));
        let shape_values = shape
            .values()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert!(!shape_values.value(shape.key(0).unwrap()).is_empty());
        assert!(!shape_values.value(shape.key(1).unwrap()).is_empty());

        // Stripping the shape keeps the plain rewrite's values.
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![json2_field("j", &shaped, &dynamic)])),
            vec![shaped.clone()],
        )
        .unwrap();
        let stripped = strip_remainder_shapes(batch).unwrap();
        assert_eq!(plain.data_type(), stripped.column(0).data_type());
        assert_eq!(
            JsonArray::from(&plain).json2_values()?,
            JsonArray::from(stripped.column(0)).json2_values()?
        );
        Ok(())
    }

    #[test]
    fn test_dictionary_strings_rewrite_with_shape() -> Result<()> {
        let settings = kind_settings();
        let dynamic = JsonSettings::try_new(vec![], Some(0))?;
        let values = [
            json!({"kind": "access", "extra": {"leaf": 1}}),
            json!({"kind": null, "extra": [true]}),
            json!({"extra": {"leaf": 2}}),
            Value::Null,
        ];
        let original = json2_array(&settings, JsonStringEncoding::Utf8View, &values);
        let structs = original.as_struct();
        let index = structs
            .fields()
            .iter()
            .position(|field| field.name() == "kind")
            .unwrap();
        let keys = Int32Array::from(vec![Some(0), Some(1), None, Some(0)]);
        let dictionary: ArrayRef = Arc::new(
            DictionaryArray::try_new(
                keys,
                Arc::new(StringArray::from(vec![Some("access"), None])),
            )
            .context(ArrowComputeSnafu)?,
        );
        let mut fields = structs.fields().to_vec();
        fields[index] = Arc::new(
            fields[index]
                .as_ref()
                .clone()
                .with_data_type(dictionary.data_type().clone()),
        );
        let mut columns = structs.columns().to_vec();
        columns[index] = dictionary;
        let source: ArrayRef = Arc::new(
            StructArray::try_new(fields.into(), columns, structs.nulls().cloned())
                .context(ArrowComputeSnafu)?,
        );
        let field = json2_field("j", &source, &settings);
        let expected = JsonArray::from(&original).json2_values()?;
        assert_eq!(expected, JsonArray::from(&source).json2_values()?);

        let target =
            DataType::Struct(vec![Arc::new(Field::new("kind", DataType::Utf8View, true))].into());
        let projected = JsonArray::from(&source).project_to_v2(&field, &target)?;
        let original_field = json2_field("j", &original, &settings);
        let original_projected =
            JsonArray::from(&original).project_to_v2(&original_field, &target)?;
        assert_eq!(original_projected.as_ref(), projected.as_ref());

        let plain = JsonArray::from(&source).rewrite_with_string_encoding(
            &field,
            &settings,
            &dynamic,
            TypeHintMismatchPolicy::CoerceOrNull,
            JsonStringEncoding::Utf8View,
        )?;
        let shaped = JsonArray::from(&source)
            .rewrite_with_string_encoding_and_shape(
                &field,
                &settings,
                &dynamic,
                TypeHintMismatchPolicy::CoerceOrNull,
                JsonStringEncoding::Utf8View,
            )?
            .expect("expected a captured remainder shape");
        assert_eq!(expected, JsonArray::from(&plain).json2_values()?);
        assert_eq!(expected, JsonArray::from(&shaped).json2_values()?);
        assert!(!shape_of(&shaped).is_null(0));
        assert!(shape_of(&shaped).is_null(3));
        Ok(())
    }

    #[test]
    fn test_rewrite_with_shape_never_reencodes_a_matching_layout() -> Result<()> {
        let target = kind_settings();
        let values = [json!({"kind": "access", "extra": 1})];

        let matching = json2_array(&target, JsonStringEncoding::Utf8View, &values);
        assert_eq!(
            json2_physical_data_type_with_strings(&target, JsonStringEncoding::Utf8View),
            *matching.data_type()
        );
        let matching_field = json2_field("j", &matching, &target);
        assert!(
            JsonArray::from(&matching)
                .rewrite_with_string_encoding_and_shape(
                    &matching_field,
                    &target,
                    &target,
                    TypeHintMismatchPolicy::CoerceOrNull,
                    JsonStringEncoding::Utf8View,
                )?
                .is_none()
        );

        let utf8 = json2_array(&target, JsonStringEncoding::Utf8, &values);
        assert_eq!(
            json2_physical_data_type_with_strings(&target, JsonStringEncoding::Utf8),
            *utf8.data_type()
        );
        let utf8_field = json2_field("j", &utf8, &target);
        let cast = JsonArray::from(&utf8).rewrite_with_string_encoding(
            &utf8_field,
            &target,
            &target,
            TypeHintMismatchPolicy::CoerceOrNull,
            JsonStringEncoding::Utf8View,
        )?;
        assert_eq!(
            json2_physical_data_type_with_strings(&target, JsonStringEncoding::Utf8View),
            *cast.data_type()
        );
        assert!(
            JsonArray::from(&utf8)
                .rewrite_with_string_encoding_and_shape(
                    &utf8_field,
                    &target,
                    &target,
                    TypeHintMismatchPolicy::CoerceOrNull,
                    JsonStringEncoding::Utf8View,
                )?
                .is_none()
        );

        let nulls: ArrayRef = new_null_array(&DataType::Null, 3);
        let null_field = Field::new("j", DataType::Null, true)
            .with_extension_type(Json2ExtensionType::default());
        assert!(
            JsonArray::from(&nulls)
                .rewrite_with_string_encoding_and_shape(
                    &null_field,
                    &target,
                    &target,
                    TypeHintMismatchPolicy::CoerceOrNull,
                    JsonStringEncoding::Utf8View,
                )?
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn test_unknown_remainder_shape_matches_the_captured_child() -> Result<()> {
        let settings = JsonSettings::try_new(vec![], Some(0))?;
        let values = [json!({"leaf": 1}), json!({"leaf": [true, null]})];
        let array = json2_array(&settings, JsonStringEncoding::Utf8View, &values);
        let unknown = with_unknown_remainder_shape(&array).expect("expected a struct array");

        assert_eq!(
            with_remainder_shape_child(array.data_type()).unwrap(),
            *unknown.data_type()
        );
        let shape = shape_of(&unknown);
        assert_eq!(array.len(), shape.len());
        assert_eq!(array.len(), shape.null_count());

        // A writer-internal child stays recognizable, so a second call does not stack another.
        let again = with_unknown_remainder_shape(&unknown).unwrap();
        assert_eq!(unknown.data_type(), again.data_type());

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![json2_field("j", &unknown, &settings)])),
            vec![unknown],
        )
        .unwrap();
        assert!(stripped_remainder_shapes(&batch).unwrap().is_some());

        let integers: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        assert!(with_unknown_remainder_shape(&integers).is_none());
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
            json!({
                "cold": 1,
                "count": 42,
                "nested": {"left": "value", "right": true}
            }),
            JsonArray::from(&array).json2_values()?[0]
        );
        assert_eq!(
            json!({
                "!__remainder__!": "user value",
                "nested": {}
            }),
            JsonArray::from(&array).json2_values()?[1]
        );
        let keys = projected_keys(&array, &field)?;
        let keys = JsonArray::from(&keys);
        assert_eq!(keys.try_get_value(0)?, json!(["cold", "count", "nested"]));
        assert_eq!(keys.try_get_value(1)?, json!(["!__remainder__!", "nested"]));

        let json = JsonArray::from(&array);
        let nested = json
            .try_project_object_keys(&field, &["nested".into()], &[])?
            .context(AlignJsonArraySnafu {
                reason: "expected direct nested projection",
            })?;
        let nested: ArrayRef = Arc::new(nested.keys);
        assert_eq!(
            JsonArray::from(&nested).try_get_value(0)?,
            json!(["left", "right"])
        );
        assert_eq!(JsonArray::from(&nested).try_get_value(1)?, json!([]));
        let reserved = json
            .try_project_object_keys(&field, &[], &[JSON2_REMAINDER_FIELD_NAME])?
            .context(AlignJsonArraySnafu {
                reason: "expected direct projection",
            })?;
        assert_eq!(reserved.strings[0].value(1), "user value");
        let mixed = json.project_object_keys(&field, &[], &["nested", "count", "cold"])?;
        assert_eq!(mixed.keys, reserved.keys);
        assert_eq!(
            mixed.strings[0].value(0),
            r#"{"left":"value","right":true}"#
        );
        assert_eq!(mixed.strings[1].value(0), "42");
        assert_eq!(mixed.strings[2].value(0), "1");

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

    fn projected_keys(array: &ArrayRef, field: &Field) -> Result<ArrayRef> {
        let keys = JsonArray::from(array)
            .try_project_object_keys(field, &[], &[])?
            .context(AlignJsonArraySnafu {
                reason: "missing key projection",
            })?
            .keys;
        assert_eq!(
            keys.data_type(),
            &DataType::List(Arc::new(Field::new("item", DataType::Utf8View, true)))
        );
        Ok(Arc::new(keys))
    }

    #[test]
    fn test_project_object_keys_matches_full_read() -> Result<()> {
        for budget in [0, 1, 100] {
            let settings = JsonSettings::try_new(vec![], Some(budget))?;
            let rows = [
                json!({"ignored": 1}),
                json!({"a.b": null, "a": {"x": 1}, "": 2, "list": [1,2]}),
                json!({"a": {}, "a.b": "literal", "z": true}),
                json!({"z": null, "k": 0, "多字节": false}),
                json!({}),
            ];
            let len = rows.len();
            let mut builder =
                JsonVectorBuilder::with_settings(&settings, len + 1, JsonStringEncoding::Utf8);
            for row in rows {
                builder.try_push_value_ref(&settings.encode(row)?.as_value_ref())?;
            }
            builder.push_null();
            let array = builder.to_vector().to_arrow_array().slice(1, len);
            let field = Field::new("j", array.data_type().clone(), true).with_extension_type(
                Json2ExtensionType::new(Arc::new(JsonMetadata::new(settings))),
            );
            let keys = projected_keys(&array, &field)?;
            let json = JsonArray::from(&array);
            let joint = json
                .try_project_object_keys(&field, &[], &["missing", "a.b"])?
                .context(AlignJsonArraySnafu {
                    reason: "expected direct projection",
                })?;
            assert_eq!(&joint.keys, keys.as_list::<i32>());
            assert_eq!(joint.strings[0].null_count(), len);
            assert_eq!(
                joint.strings[1].iter().collect::<Vec<_>>(),
                [None, Some("literal"), None, None, None]
            );
            let mixed = json
                .try_project_object_keys(&field, &[], &["z", "list", "a.b"])?
                .context(AlignJsonArraySnafu {
                    reason: "mixed predicate values should not rebuild the root",
                })?;
            assert_eq!(mixed.keys, joint.keys);
            assert_eq!(mixed.strings[0].value(1), "true");
            assert_eq!(mixed.strings[1].value(0), "[1,2]");
            assert_eq!(mixed.strings[2], joint.strings[1]);
            let actual = JsonArray::from(&keys);
            let full = JsonArray::from(&array).project_to_v2(&field, &DataType::Binary)?;
            assert_eq!(keys.len(), array.len());
            let full = JsonArray::from(&full);
            for i in 0..array.len() {
                let value = full.try_get_value(i)?;
                let expected = value
                    .as_object()
                    .map(|object| object.keys().collect::<Vec<_>>());
                assert_eq!(
                    actual.try_get_value(i)?,
                    json!(expected),
                    "budget={budget}, row={i}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_nested_object_keys_and_root_predicates() -> Result<()> {
        for budget in [0, 1, 100] {
            let settings = JsonSettings::try_new(vec![], Some(budget))?;
            let rows = [
                json!({"a":{"b":{"x":1,"y":null}}, "a.b":{"literal":1},"org.id":"A","n":1}),
                json!({"a":{"b":{"x":2,"child":{"deep":1}}},"org.id":"B","n":2}),
                json!({"a":null,"org.id":"C","n":3}),
                json!({"org.id":"D","n":4}),
                json!({"a":{"b":{}},"org.id":"E","n":5}),
            ];
            let mut builder = JsonVectorBuilder::with_settings(
                &settings,
                rows.len() + 1,
                JsonStringEncoding::Utf8View,
            );
            for row in &rows {
                builder.try_push_value_ref(&settings.encode(row.clone())?.as_value_ref())?;
            }
            builder.push_null();
            let array = builder.to_vector().to_arrow_array();
            let field = Field::new("j", array.data_type().clone(), true).with_extension_type(
                Json2ExtensionType::new(Arc::new(JsonMetadata::new(settings))),
            );
            let json = JsonArray::from(&array);
            for path in [
                vec!["a".into(), "b".into()],
                vec!["a.b".into()],
                vec!["org.id".into()],
            ] {
                let direct = json
                    .try_project_object_keys(&field, &path, &["org.id"])?
                    .context(AlignJsonArraySnafu {
                        reason: "expected direct nested projection",
                    })?;
                let mixed = json
                    .try_project_object_keys(&field, &path, &["org.id", "n"])?
                    .context(AlignJsonArraySnafu {
                        reason: "numeric predicates should not rebuild the root",
                    })?;
                assert_eq!(direct.keys, mixed.keys);
                assert_eq!(direct.strings[0], mixed.strings[0]);
                assert_eq!(mixed.strings[1].value(0), "1");
                assert!(mixed.strings[1].is_null(rows.len()));
                // Projecting the parent as text requires merging its children
                // when only part of the object is expanded.
                let parent = json.project_object_keys(&field, &path, &["a"])?;
                assert_eq!(direct.keys, parent.keys);
                assert_eq!(parent.strings[0].value(1), rows[1]["a"].to_string());
                assert!(parent.strings[0].is_null(2));
                assert!(direct.keys.is_null(rows.len()));
                assert!(direct.strings[0].is_null(rows.len()));
                let keys: ArrayRef = Arc::new(direct.keys);
                for (i, row) in rows.iter().enumerate() {
                    let object = path
                        .iter()
                        .try_fold(row, |v, name| v.get(name))
                        .and_then(Value::as_object);
                    let expected = object.map(|obj| obj.keys().collect::<Vec<_>>());
                    assert_eq!(
                        JsonArray::from(&keys).try_get_value(i)?,
                        json!(expected),
                        "budget={budget}, path={path:?}, row={i}"
                    );
                    assert_eq!(Some(direct.strings[0].value(i)), row["org.id"].as_str());
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_rewrite_preserves_missing_hinted_paths() -> Result<()> {
        let source = JsonSettings::try_new(vec![], Some(0))?;
        let target = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["a".into(), "b".into()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?;
        let rows = [
            json!({}),
            json!({"a": null}),
            json!({"a": {}}),
            json!({"a": {"b": null}}),
            json!({"a": {"b": 1}}),
        ];
        let mut builder =
            JsonVectorBuilder::with_settings(&source, rows.len(), JsonStringEncoding::Utf8);
        for row in &rows {
            let value = source.encode(row.clone())?;
            builder.try_push_value_ref(&value.as_value_ref())?;
        }
        let array = builder.to_vector().to_arrow_array();
        let field = Field::new("data", array.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(source))));

        let rewritten = JsonArray::from(&array).rewrite_to_v2_with_type_hint_mismatch_policy(
            &field,
            &target,
            &target,
            TypeHintMismatchPolicy::CoerceOrNull,
        )?;
        assert_eq!(JsonArray::from(&rewritten).json2_values()?, rows);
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

        assert!(
            JsonArray::from(&array)
                .try_project_object_keys(&field, &[], &[])?
                .is_none()
        );
        let legacy = field
            .clone()
            .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new_v1(
                JsonSettings::default(),
            ))));
        let output = JsonArray::from(&array).project_object_keys(&legacy, &[], &["hot"])?;
        assert_eq!(
            output.strings[0].iter().collect::<Vec<_>>(),
            [Some("1"), Some("2")]
        );
        let projected = JsonArray::from(&array).project_to_v2(&field, field.data_type())?;
        assert!(Arc::ptr_eq(&array, &projected));
        Ok(())
    }

    #[test]
    fn test_trailing_shape_is_not_user_data() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec![REMAINDER_SHAPE_FIELD_NAME.to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?;
        let values = [
            json!({"__remainder_shape": "mine", "a": 1}),
            json!({"a": {"b": 2}}),
        ];
        // The same builder without shape capture is the control of every read path below.
        let unshaped = json2_array(&settings, JsonStringEncoding::Utf8View, &values);
        assert!(remainder_shape(unshaped.as_struct()).is_none());
        let unshaped_field = json2_field("j", &unshaped, &settings);

        let mut builder =
            JsonVectorBuilder::with_settings(&settings, values.len(), JsonStringEncoding::Utf8View);
        enable_json2_remainder_shape_capture(&mut builder, values.len());
        for value in &values {
            let encoded = settings.encode(value.clone())?;
            builder.try_push_value_ref(&encoded.as_value_ref())?;
        }
        let shaped = builder.try_build()?.to_arrow_array();
        assert!(remainder_shape(shaped.as_struct()).is_some());
        let field = json2_field("j", &shaped, &settings);

        // Encoding fills the declared type hint path, so the row without the key reads back an
        // explicit JSON null instead of a missing path.
        let expected = vec![
            json!({"__remainder_shape": "mine", "a": 1}),
            json!({"__remainder_shape": null, "a": {"b": 2}}),
        ];
        assert_eq!(expected, JsonArray::from(&unshaped).json2_values()?);

        // The marked shape is the writer's even though its name is a legal user path.
        assert_eq!(expected, JsonArray::from(&shaped).json2_values()?);

        // Re-encoding a shaped array must not walk the shape dictionary as JSON.
        let rewritten = JsonArray::from(&shaped).rewrite_with_string_encoding(
            &field,
            &settings,
            &settings,
            TypeHintMismatchPolicy::CoerceOrNull,
            JsonStringEncoding::Utf8View,
        )?;
        assert!(remainder_shape(rewritten.as_struct()).is_none());
        assert_eq!(expected, JsonArray::from(&rewritten).json2_values()?);

        // The query projection reads the same rows, including the same-named user field.
        let target = DataType::Struct(
            vec![
                Arc::new(Field::new(
                    REMAINDER_SHAPE_FIELD_NAME,
                    DataType::Utf8View,
                    true,
                )),
                Arc::new(Field::new("a", DataType::Int64, true)),
            ]
            .into(),
        );
        let projected = JsonArray::from(&shaped).project_to_v2(&field, &target)?;
        let unshaped_projected =
            JsonArray::from(&unshaped).project_to_v2(&unshaped_field, &target)?;
        assert_eq!(
            json!({"__remainder_shape": "mine", "a": 1}),
            JsonArray::from(&projected).try_get_value(0)?
        );
        for row in 0..values.len() {
            assert_eq!(
                JsonArray::from(&unshaped_projected).try_get_value(row)?,
                JsonArray::from(&projected).try_get_value(row)?,
                "the shape child must not change row {row}"
            );
        }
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
        let field = Field::new("data", array.data_type().clone(), true).with_extension_type(
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(JsonSettings::default()))),
        );
        assert!(
            JsonArray::from(&array)
                .try_project_object_keys(&field, &[], &[])
                .is_err()
        );
        let error = JsonArray::from(&array).json2_values().unwrap_err();
        assert!(
            error.to_string().contains(
                "cannot merge 'count' in explicit fields and remainder: not both objects"
            )
        );

        let Value::Object(mut remainder) = json!({"count": 1}) else {
            unreachable!();
        };
        let error = merge_explicit_value(
            &mut remainder,
            "count".to_string(),
            json!(1),
            &mut Vec::new(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("cannot merge 'count'"));

        let Value::Object(mut remainder) = json!({"nested": {"count": 1}}) else {
            unreachable!();
        };
        let error = merge_explicit_value(
            &mut remainder,
            "nested".to_string(),
            json!({"count": 2}),
            &mut Vec::new(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("cannot merge 'nested.count'"));
        Ok(())
    }

    fn build_json2_v2(settings: &JsonSettings, values: &[Option<Value>]) -> Result<ArrayRef> {
        let mut builder =
            JsonVectorBuilder::with_settings(settings, values.len(), JsonStringEncoding::Utf8View);
        for value in values {
            match value {
                Some(value) => {
                    let encoded = settings.encode(value.clone())?;
                    builder.try_push_value_ref(&encoded.as_value_ref())?;
                }
                None => builder.try_push_value_ref(&ValueRef::Null)?,
            }
        }
        Ok(builder.to_vector().to_arrow_array())
    }

    fn json2_v2_field(settings: &JsonSettings, data_type: DataType) -> Field {
        Field::new("data", data_type, true).with_extension_type(Json2ExtensionType::new(Arc::new(
            JsonMetadata::new(settings.clone()),
        )))
    }

    fn narrow_struct_type(path: &[String], leaf: &DataType) -> DataType {
        path.iter().rev().fold(leaf.clone(), |data_type, name| {
            DataType::Struct(vec![Arc::new(Field::new(name, data_type, true))].into())
        })
    }

    fn extract_leaf(array: &ArrayRef, path: &[String]) -> ArrayRef {
        let mut current = array.clone();
        for segment in path {
            current = current
                .as_struct()
                .column_by_name(segment)
                .expect("projected narrow struct field")
                .clone();
        }
        current
    }

    fn assert_remainder_path_matches_project_to_v2(
        array: &ArrayRef,
        field: &Field,
        segments: &[&str],
        target: &DataType,
    ) -> Result<ArrayRef> {
        let path = segments
            .iter()
            .map(|segment| segment.to_string())
            .collect::<Vec<_>>();
        let extracted = JsonArray::from(array).project_remainder_path(&path, target)?;
        assert_eq!(target, extracted.data_type());
        assert_eq!(array.len(), extracted.len());

        let narrow = narrow_struct_type(&path, target);
        let projected = JsonArray::from(array).project_to_v2(field, &narrow)?;
        let leaf = extract_leaf(&projected, &path);
        assert_eq!(
            &leaf, &extracted,
            "path {segments:?}, target {target:?} mismatch"
        );
        Ok(extracted)
    }

    #[test]
    fn test_project_remainder_path_only_remainder() -> Result<()> {
        let settings = JsonSettings::try_new(vec![], Some(0))?;
        let values = vec![
            None,
            Some(json!({})),
            Some(json!({"n": null})),
            Some(json!({
                "n": 42,
                "nested": {"leaf": "x"},
                "a.b": true,
                "a": {"b": false},
                "": 3.5,
                "strnum": "42",
                "u64": u64::MAX,
                "overflow": 2147483648i64,
                "scalar": 5,
            })),
            Some(json!({
                "nested": {"leaf": null},
                "scalar": {"leaf": "from_nested"},
                "strnum": "not-a-number",
                "u64": "18446744073709551615",
                "overflow": -1,
            })),
        ];
        let array = build_json2_v2(&settings, &values)?;
        let structs = array.as_struct();
        assert_eq!(1, structs.num_columns());
        assert_eq!(JSON2_REMAINDER_FIELD_NAME, structs.fields()[0].name());
        assert_eq!(
            vec![None, Some(json!({})), Some(json!({"n": null}))],
            variant_to_json_values(structs.column(0))?[..3]
        );

        let cases: &[(&[&str], DataType, Vec<Value>)] = &[
            (&["n"], DataType::Utf8View, vec![json!("42"), Value::Null]),
            (&["strnum"], DataType::Int64, vec![json!(42), Value::Null]),
            (
                &["u64"],
                DataType::UInt64,
                vec![json!(u64::MAX), json!(u64::MAX)],
            ),
            (&["u64"], DataType::Int64, vec![Value::Null, Value::Null]),
            (&["overflow"], DataType::Int32, vec![Value::Null, json!(-1)]),
            (&["a.b"], DataType::Boolean, vec![json!(true), Value::Null]),
            (
                &["a", "b"],
                DataType::Boolean,
                vec![json!(false), Value::Null],
            ),
            (&[""], DataType::Float64, vec![json!(3.5), Value::Null]),
            (
                &["nested", "leaf"],
                DataType::Utf8View,
                vec![json!("x"), Value::Null],
            ),
            (
                &["scalar", "leaf"],
                DataType::Utf8View,
                vec![Value::Null, json!("from_nested")],
            ),
            (
                &["missing"],
                DataType::Utf8View,
                vec![Value::Null, Value::Null],
            ),
        ];
        for (segments, target, expected) in cases {
            let path = segments
                .iter()
                .map(|segment| segment.to_string())
                .collect::<Vec<_>>();
            let projected = JsonArray::from(&array).project_remainder_path(&path, target)?;
            assert_eq!(target, projected.data_type());
            assert_eq!(values.len(), projected.len());
            let projected = JsonArray::from(&projected);
            for i in 0..3 {
                assert_eq!(
                    Value::Null,
                    projected.try_get_value(i)?,
                    "path {segments:?}, row {i}"
                );
            }
            for (i, expected) in expected.iter().enumerate() {
                assert_eq!(
                    *expected,
                    projected.try_get_value(i + 3)?,
                    "path {segments:?}, row {}",
                    i + 3
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_project_remainder_path_all_null_remainder() -> Result<()> {
        let settings = JsonSettings::try_new(vec![], Some(0))?;
        let array = build_json2_v2(&settings, &[None, None])?;
        let field = json2_v2_field(&settings, array.data_type().clone());
        assert!(
            JsonArray::from(&array)
                .project_remainder_path(&[], &DataType::Utf8View)
                .is_err()
        );
        for target in [DataType::Utf8View, DataType::UInt64, DataType::Boolean] {
            let extracted =
                assert_remainder_path_matches_project_to_v2(&array, &field, &["n"], &target)?;
            assert_eq!(2, extracted.len());
            assert_eq!(2, extracted.null_count());
        }
        Ok(())
    }

    #[test]
    fn test_project_remainder_path_with_explicit_siblings() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![
                JsonTypeHint {
                    path: vec!["hot".to_string()],
                    data_type: ConcreteDataType::int64_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
                JsonTypeHint {
                    path: vec!["nested".to_string(), "hot".to_string()],
                    data_type: ConcreteDataType::string_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
            ],
            Some(0),
        )?;
        let values = vec![
            None,
            Some(json!({})),
            Some(json!({"hot": 1, "cold": "a"})),
            Some(json!({"hot": null, "cold": null})),
            Some(json!({"nested": {"hot": "h", "cold": "b", "!__remainder__!": "user value"}})),
            Some(json!({"nested": {"cold": "c"}})),
        ];
        let array = build_json2_v2(&settings, &values)?;
        let structs = array.as_struct();
        assert!(structs.column_by_name("hot").is_some());
        assert!(structs.column_by_name("nested").is_some());
        assert!(structs.column_by_name(JSON2_REMAINDER_FIELD_NAME).is_some());

        let field = json2_v2_field(&settings, array.data_type().clone());
        let cold = assert_remainder_path_matches_project_to_v2(
            &array,
            &field,
            &["cold"],
            &DataType::Utf8View,
        )?;
        let cold = JsonArray::from(&cold);
        assert_eq!(Value::Null, cold.try_get_value(0)?);
        assert_eq!(Value::Null, cold.try_get_value(1)?);
        assert_eq!(json!("a"), cold.try_get_value(2)?);
        assert_eq!(Value::Null, cold.try_get_value(3)?);
        assert_eq!(Value::Null, cold.try_get_value(4)?);
        assert_eq!(Value::Null, cold.try_get_value(5)?);
        assert_remainder_path_matches_project_to_v2(&array, &field, &["cold"], &DataType::Int64)?;

        let nested_cold = assert_remainder_path_matches_project_to_v2(
            &array,
            &field,
            &["nested", "cold"],
            &DataType::Utf8View,
        )?;
        let nested_cold = JsonArray::from(&nested_cold);
        assert_eq!(Value::Null, nested_cold.try_get_value(0)?);
        assert_eq!(Value::Null, nested_cold.try_get_value(1)?);
        assert_eq!(Value::Null, nested_cold.try_get_value(2)?);
        assert_eq!(Value::Null, nested_cold.try_get_value(3)?);
        assert_eq!(json!("b"), nested_cold.try_get_value(4)?);
        assert_eq!(json!("c"), nested_cold.try_get_value(5)?);
        let nested_remainder_key = assert_remainder_path_matches_project_to_v2(
            &array,
            &field,
            &["nested", JSON2_REMAINDER_FIELD_NAME],
            &DataType::Utf8View,
        )?;
        assert_eq!(
            json!("user value"),
            JsonArray::from(&nested_remainder_key).try_get_value(4)?
        );
        let reserved_root = JsonArray::from(&array).project_remainder_path(
            &[JSON2_REMAINDER_FIELD_NAME.to_string()],
            &DataType::Utf8View,
        )?;
        assert_eq!(
            Value::Null,
            JsonArray::from(&reserved_root).try_get_value(4)?
        );

        let hot = vec!["hot".to_string()];
        let nested_hot = vec!["nested".to_string(), "hot".to_string()];
        let projected_hot = JsonArray::from(&array)
            .project_to_v2(&field, &narrow_struct_type(&hot, &DataType::Int64))?;
        let projected_nested_hot = JsonArray::from(&array).project_to_v2(
            &field,
            &narrow_struct_type(&nested_hot, &DataType::Utf8View),
        )?;
        assert_eq!(
            json!({"hot": 1}),
            JsonArray::from(&projected_hot).try_get_value(2)?
        );
        assert_eq!(
            json!({"nested": {"hot": "h"}}),
            JsonArray::from(&projected_nested_hot).try_get_value(4)?
        );

        for (path, target) in [
            (hot, DataType::Int64),
            (nested_hot, DataType::Utf8View),
            (vec!["nested".to_string()], DataType::Utf8View),
            (
                vec!["hot".to_string(), "child".to_string()],
                DataType::Utf8View,
            ),
            (
                vec!["nested".to_string(), "hot".to_string(), "child".to_string()],
                DataType::Utf8View,
            ),
        ] {
            assert!(
                JsonArray::from(&array)
                    .project_remainder_path(&path, &target)
                    .is_err(),
                "expanded path {path:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_project_remainder_path_root_null_overrides_remainder() -> Result<()> {
        let settings = JsonSettings::try_new(vec![], Some(0))?;
        let array = build_json2_v2(
            &settings,
            &[Some(json!({"n": "hidden"})), Some(json!({"n": "visible"}))],
        )?;
        let structs = array.as_struct();
        let masked: ArrayRef = Arc::new(StructArray::new(
            structs.fields().clone(),
            structs.columns().to_vec(),
            Some(arrow::buffer::NullBuffer::from(vec![false, true])),
        ));
        assert_eq!(
            Some(json!({"n": "hidden"})),
            variant_to_json_values(masked.as_struct().column(0))?[0]
        );
        let field = json2_v2_field(&settings, masked.data_type().clone());
        let extracted = assert_remainder_path_matches_project_to_v2(
            &masked,
            &field,
            &["n"],
            &DataType::Utf8View,
        )?;
        assert!(extracted.is_null(0));
        assert_eq!(
            json!("visible"),
            JsonArray::from(&extracted).try_get_value(1)?
        );
        Ok(())
    }

    #[test]
    fn test_project_remainder_path_rejects_invalid_layout() -> Result<()> {
        let not_struct: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let error = JsonArray::from(&not_struct)
            .project_remainder_path(&["n".to_string()], &DataType::Int64)
            .unwrap_err();
        assert!(error.to_string().contains("must be a struct"));

        let fields = Fields::from(vec![Arc::new(Field::new("hot", DataType::Int64, true))]);
        let missing_remainder: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(Int64Array::from(vec![1]))],
            None,
        ));
        let error = JsonArray::from(&missing_remainder)
            .project_remainder_path(&["n".to_string()], &DataType::Int64)
            .unwrap_err();
        assert!(error.to_string().contains("must contain a remainder field"));

        let fields = Fields::from(vec![Arc::new(Field::new(
            JSON2_REMAINDER_FIELD_NAME,
            DataType::Int64,
            true,
        ))]);
        let invalid_remainder: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(Int64Array::from(vec![1]))],
            None,
        ));
        let error = JsonArray::from(&invalid_remainder)
            .project_remainder_path(&["n".to_string()], &DataType::Int64)
            .unwrap_err();
        assert!(error.to_string().contains("Arrow failed to compute"));

        let fields = Fields::from(vec![
            Arc::new(variant_field(JSON2_REMAINDER_FIELD_NAME, true)),
            Arc::new(variant_field("expanded", true)),
        ]);
        let variant: ArrayRef = Arc::new(StructArray::new(
            fields,
            vec![
                json_values_to_variant(&[Some(json!({}))])?,
                json_values_to_variant(&[Some(json!({"user": 1}))])?,
            ],
            None,
        ));
        assert!(
            JsonArray::from(&variant)
                .project_remainder_path(
                    &["expanded".to_string(), "user".to_string()],
                    &DataType::Int64,
                )
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_project_remainder_path_rejects_unsupported_target() -> Result<()> {
        let settings = JsonSettings::try_new(vec![], Some(0))?;
        let array = build_json2_v2(&settings, &[Some(json!({"n": 1}))])?;
        let path = vec!["n".to_string()];
        let int_dictionary =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let string_dictionary =
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8));
        let cases = [
            DataType::Float16,
            DataType::Date64,
            DataType::LargeBinary,
            DataType::Timestamp(TimeUnit::Nanosecond, Some("Asia/Shanghai".into())),
            int_dictionary.clone(),
            string_dictionary.clone(),
            DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(string_dictionary.clone()),
            ),
            DataType::List(Arc::new(Field::new_list_field(int_dictionary, true))),
            DataType::Struct(vec![Arc::new(Field::new("d", string_dictionary, true))].into()),
        ];
        for target in &cases {
            let error = JsonArray::from(&array)
                .project_remainder_path(&path, target)
                .unwrap_err();
            let Error::UnsupportedArrowType { arrow_type, .. } = &error else {
                panic!("target {target:?}, unexpected error {error}");
            };
            assert_eq!(target, arrow_type);
        }
        Ok(())
    }
}
