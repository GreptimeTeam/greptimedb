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

use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Arc;

use arrow::array::NullBufferBuilder;
use arrow::buffer::Buffer;
use arrow_array::builder::{BinaryBuilder, BinaryViewBuilder, UInt32Builder};
use arrow_array::types::UInt32Type;
use arrow_array::{ArrayRef, BinaryViewArray, DictionaryArray, StructArray};
use arrow_schema::{ArrowError, DataType, Field};
use parquet_variant::{
    BuilderSpecificState, ListBuilder, MetadataBuilder, ObjectBuilder, ObjectFieldBuilder,
    ParentState, ValueBuilder, Variant, VariantBuilderExt, VariantDecimal16,
    WritableMetadataBuilder,
};
#[cfg(test)]
use parquet_variant_compute::VariantArrayBuilder;
use parquet_variant_compute::{VariantArray, VariantType};
use parquet_variant_json::VariantToJson;
use snafu::ResultExt;

use crate::error::{ArrowComputeSnafu, Result};
use crate::json::value::{JsonNumber, JsonVariant, JsonVariantRef, decode_json_variant};

/// Encodes a JSON2 remainder together with its in-memory path shape.
///
/// `build` returns the Variant array and, when any non-empty object was encoded, the shape
/// dictionary. A `None` shape on a valid row means the path layout is unknown and the consumer
/// must fall back to walking the Variant.
pub(crate) struct ShapedVariantBuilder {
    metadata: WritableMetadataBuilder,
    metadata_ranges: Vec<(usize, usize)>,
    values: ValueBuilder,
    value_offsets: Vec<usize>,
    nulls: NullBufferBuilder,
    shape_buffers: Option<(UInt32Builder, BinaryBuilder)>,
    shape_scratch: Vec<u8>,
    shape_capacity: usize,
    shape_index: HashMap<u64, Vec<u32>>,
    shape_hasher: RandomState,
}

impl ShapedVariantBuilder {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            metadata: WritableMetadataBuilder::default(),
            metadata_ranges: Vec::with_capacity(capacity),
            values: ValueBuilder::new(),
            value_offsets: Vec::with_capacity(capacity),
            nulls: NullBufferBuilder::new(capacity),
            shape_buffers: None,
            shape_scratch: Vec::new(),
            shape_capacity: capacity,
            shape_index: HashMap::new(),
            shape_hasher: RandomState::new(),
        }
    }

    pub(crate) fn append_null(&mut self) {
        let offset = self.metadata.offset();
        self.metadata_ranges.push((offset, offset));
        self.value_offsets.push(self.values.offset());
        self.nulls.append_null();
        if let Some((keys, _)) = &mut self.shape_buffers {
            keys.append_null();
        }
    }

    pub(crate) fn append_ref(
        &mut self,
        value: &JsonVariantRef<'_>,
    ) -> std::result::Result<(), ArrowError> {
        let empty = matches!(value, JsonVariantRef::Object(object) if object.is_empty());
        self.append_inner(empty, |builder, shape| {
            append_shaped_ref(builder, value, shape)
        })
    }

    pub(crate) fn append(&mut self, value: &JsonVariant) -> std::result::Result<(), ArrowError> {
        let empty = matches!(value, JsonVariant::Object(object) if object.is_empty());
        self.append_inner(empty, |builder, shape| {
            append_shaped_owned(builder, value, shape)
        })
    }

    fn append_inner(
        &mut self,
        empty: bool,
        append: impl FnOnce(
            &mut ShapedRowBuilder<'_>,
            &RefCell<Option<Vec<u8>>>,
        ) -> std::result::Result<(), ArrowError>,
    ) -> std::result::Result<(), ArrowError> {
        let shape = RefCell::new((!empty).then(|| std::mem::take(&mut self.shape_scratch)));
        let metadata_start = self.metadata.offset();
        let result = {
            let mut metadata = ShapedMetadataBuilder {
                inner: &mut self.metadata,
                shape: &shape,
            };
            let mut row = ShapedRowBuilder {
                values: &mut self.values,
                metadata: &mut metadata,
                value_offsets: &mut self.value_offsets,
                nulls: &mut self.nulls,
            };
            append(&mut row, &shape)
        };
        // Rollback truncates field names but does not reset the metadata sort flag.
        let metadata_end = self.metadata.finish();
        let shape = shape.into_inner();
        if result.is_ok() {
            self.metadata_ranges.push((metadata_start, metadata_end));
            if empty {
                self.append_shape(Some(&[0]));
            } else {
                if self.shape_buffers.is_none() {
                    let prefix_len = self.nulls.len() - 1;
                    self.shape_buffers = Some((
                        UInt32Builder::with_capacity(self.shape_capacity.max(self.nulls.len())),
                        BinaryBuilder::new(),
                    ));
                    for index in 0..prefix_len {
                        let shape = self.nulls.is_valid(index).then_some(&[0][..]);
                        self.append_shape(shape);
                    }
                }
                self.append_shape(shape.as_deref());
            }
        }
        if let Some(mut shape) = shape {
            shape.clear();
            self.shape_scratch = shape;
        }
        result
    }

    fn append_shape(&mut self, shape: Option<&[u8]>) {
        let Some((keys, values)) = &mut self.shape_buffers else {
            return;
        };
        let Some(shape) = shape else {
            keys.append_null();
            return;
        };
        let hash = self.shape_hasher.hash_one(shape);
        if let Some(ids) = self.shape_index.get(&hash) {
            let offsets = values.offsets_slice();
            let bytes = values.values_slice();
            for &id in ids {
                let index = id as usize;
                let start = offsets[index] as usize;
                let end = offsets[index + 1] as usize;
                if bytes.get(start..end) == Some(shape) {
                    keys.append_value(id);
                    return;
                }
            }
        }
        let Some(id) = shape_dictionary_id(
            values.offsets_slice().len() - 1,
            values.values_slice().len(),
            shape.len(),
        ) else {
            keys.append_null();
            return;
        };
        values.append_value(shape);
        self.shape_index.entry(hash).or_default().push(id);
        keys.append_value(id);
    }

    pub(crate) fn build(mut self) -> (ArrayRef, Option<ArrayRef>) {
        let metadata = binary_views_from_ranges(self.metadata.into_inner(), self.metadata_ranges);
        let mut start = 0;
        let value_ranges = self.value_offsets.into_iter().map(|end| {
            let range = (start, end);
            start = end;
            range
        });
        let values = binary_views_from_ranges(self.values.into_inner(), value_ranges);
        let fields = vec![
            Field::new("metadata", DataType::BinaryView, false),
            Field::new("value", DataType::BinaryView, false),
        ];
        let variant = StructArray::new(
            fields.into(),
            vec![Arc::new(metadata), Arc::new(values)],
            self.nulls.finish(),
        );
        let shape = self.shape_buffers.map(|(mut keys, mut values)| {
            Arc::new(DictionaryArray::<UInt32Type>::new(
                keys.finish(),
                Arc::new(values.finish()),
            )) as ArrayRef
        });
        (Arc::new(variant), shape)
    }
}

fn binary_views_from_ranges(
    bytes: Vec<u8>,
    ranges: impl IntoIterator<Item = (usize, usize)>,
) -> BinaryViewArray {
    let ranges = ranges.into_iter();
    let mut builder = BinaryViewBuilder::with_capacity(ranges.size_hint().0);
    if bytes.len() >= u32::MAX as usize {
        for (start, end) in ranges {
            builder.append_value(&bytes[start..end]);
        }
    } else {
        let bytes = Buffer::from_vec(bytes);
        let block = builder.append_block(bytes.clone());
        for (start, end) in ranges {
            if builder
                .try_append_view(block, start as u32, (end - start) as u32)
                .is_err()
            {
                builder.append_value(&bytes.as_slice()[start..end]);
            }
        }
    }
    builder.finish()
}

fn shape_dictionary_id(count: usize, bytes: usize, added: usize) -> Option<u32> {
    if bytes.checked_add(added)? > i32::MAX as usize {
        return None;
    }
    u32::try_from(count).ok()
}

#[derive(Debug)]
struct ShapedMetadataBuilder<'a> {
    inner: &'a mut WritableMetadataBuilder,
    shape: &'a RefCell<Option<Vec<u8>>>,
}

impl MetadataBuilder for ShapedMetadataBuilder<'_> {
    fn try_upsert_field_name(&mut self, name: &str) -> std::result::Result<u32, ArrowError> {
        let id = self.inner.try_upsert_field_name(name)?;
        push_shape_uint(self.shape, id as usize);
        Ok(id)
    }

    fn field_name(&self, id: usize) -> &str {
        self.inner.field_name(id)
    }

    fn num_field_names(&self) -> usize {
        self.inner.num_field_names()
    }

    fn truncate_field_names(&mut self, size: usize) {
        self.inner.truncate_field_names(size);
    }

    fn finish(&mut self) -> usize {
        self.inner.finish()
    }
}

#[derive(Debug)]
struct ShapedRowState<'a> {
    value_offsets: &'a mut Vec<usize>,
    nulls: &'a mut NullBufferBuilder,
}

impl BuilderSpecificState for ShapedRowState<'_> {
    fn finish(&mut self, _metadata: &mut dyn MetadataBuilder, values: &mut ValueBuilder) {
        self.value_offsets.push(values.offset());
        self.nulls.append_non_null();
    }
}

struct ShapedRowBuilder<'a> {
    values: &'a mut ValueBuilder,
    metadata: &'a mut dyn MetadataBuilder,
    value_offsets: &'a mut Vec<usize>,
    nulls: &'a mut NullBufferBuilder,
}

impl ShapedRowBuilder<'_> {
    fn parent_state(&mut self) -> ParentState<'_, ShapedRowState<'_>> {
        ParentState::new(
            self.values,
            self.metadata,
            ShapedRowState {
                value_offsets: self.value_offsets,
                nulls: self.nulls,
            },
        )
    }
}

impl VariantBuilderExt for ShapedRowBuilder<'_> {
    type State<'a>
        = ShapedRowState<'a>
    where
        Self: 'a;

    fn append_null(&mut self) {
        self.append_value(Variant::Null);
    }

    fn append_value<'m, 'v>(&mut self, value: impl Into<Variant<'m, 'v>>) {
        ValueBuilder::append_variant(self.parent_state(), value.into());
    }

    fn try_new_list(
        &mut self,
    ) -> std::result::Result<ListBuilder<'_, Self::State<'_>>, ArrowError> {
        Ok(ListBuilder::new(self.parent_state(), false))
    }

    fn try_new_object(
        &mut self,
    ) -> std::result::Result<ObjectBuilder<'_, Self::State<'_>>, ArrowError> {
        Ok(ObjectBuilder::new(self.parent_state(), false))
    }
}

// Shape nodes: 0 = leaf, 2 = object (count, ID/node pairs), 3 = array (count, nodes).
// Counts and metadata IDs are unsigned LEB128; shape keys are meaningful with their row's metadata.
fn push_shape_bytes(shape: &RefCell<Option<Vec<u8>>>, bytes: &[u8]) {
    let mut shape = shape.borrow_mut();
    if let Some(buffer) = shape.as_mut() {
        if buffer.try_reserve(bytes.len()).is_ok() {
            buffer.extend_from_slice(bytes);
        } else {
            *shape = None;
        }
    }
}

fn push_shape_uint(shape: &RefCell<Option<Vec<u8>>>, mut value: usize) {
    let mut bytes = [0; (usize::BITS as usize).div_ceil(7)];
    let mut len = 0;
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        bytes[len] = byte;
        len += 1;
        if value == 0 {
            break;
        }
    }
    push_shape_bytes(shape, &bytes[..len]);
}

fn push_shape_container(shape: &RefCell<Option<Vec<u8>>>, tag: u8, count: usize) {
    if count == 0 {
        push_shape_bytes(shape, &[0]);
    } else {
        push_shape_bytes(shape, &[tag]);
        push_shape_uint(shape, count);
    }
}

macro_rules! shaped_array {
    ($builder:expr, $values:expr, $shape:expr, $append:ident) => {{
        let mut list = $builder.try_new_list()?;
        push_shape_container($shape, 3, $values.len());
        for value in $values {
            $append(&mut list, value, $shape)?;
        }
        list.finish();
    }};
}

macro_rules! shaped_object {
    ($builder:expr, $values:expr, $shape:expr, $append:ident) => {{
        let mut object = $builder.try_new_object()?;
        push_shape_container($shape, 2, $values.len());
        for (name, value) in $values {
            $append(
                &mut ObjectFieldBuilder::new(name, &mut object),
                value,
                $shape,
            )?;
        }
        object.finish();
    }};
}

fn append_shaped_ref(
    builder: &mut impl VariantBuilderExt,
    value: &JsonVariantRef<'_>,
    shape: &RefCell<Option<Vec<u8>>>,
) -> std::result::Result<(), ArrowError> {
    match value {
        JsonVariantRef::Array(values) => shaped_array!(builder, values, shape, append_shaped_ref),
        JsonVariantRef::Object(values) => shaped_object!(builder, values, shape, append_shaped_ref),
        JsonVariantRef::Variant(bytes) => {
            let value = decode_json_variant(bytes)
                .map_err(|e| ArrowError::JsonError(format!("Failed to decode JSONB: {e}")))?;
            append_shaped_value(builder, &value, shape)?;
        }
        _ => {
            append_json_variant_ref(builder, value)?;
            push_shape_bytes(shape, &[0]);
        }
    }
    Ok(())
}

fn append_shaped_owned(
    builder: &mut impl VariantBuilderExt,
    value: &JsonVariant,
    shape: &RefCell<Option<Vec<u8>>>,
) -> std::result::Result<(), ArrowError> {
    match value {
        JsonVariant::Array(values) => shaped_array!(builder, values, shape, append_shaped_owned),
        JsonVariant::Object(values) => shaped_object!(builder, values, shape, append_shaped_owned),
        JsonVariant::Variant(bytes) => {
            let value = decode_json_variant(bytes)
                .map_err(|e| ArrowError::JsonError(format!("Failed to decode JSONB: {e}")))?;
            append_shaped_value(builder, &value, shape)?;
        }
        _ => {
            append_json_variant(builder, value)?;
            push_shape_bytes(shape, &[0]);
        }
    }
    Ok(())
}

fn append_shaped_value(
    builder: &mut impl VariantBuilderExt,
    value: &serde_json::Value,
    shape: &RefCell<Option<Vec<u8>>>,
) -> std::result::Result<(), ArrowError> {
    match value {
        serde_json::Value::Array(values) => {
            shaped_array!(builder, values, shape, append_shaped_value)
        }
        serde_json::Value::Object(values) => {
            shaped_object!(builder, values, shape, append_shaped_value)
        }
        _ => {
            append_json_value(builder, value)?;
            push_shape_bytes(shape, &[0]);
        }
    }
    Ok(())
}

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
    use arrow_array::{Array, BinaryArray};
    use parquet_variant::VariantMetadata;
    use serde_json::json;

    use super::*;
    use crate::json::value::JsonValue;

    fn shape_row(array: &DictionaryArray<UInt32Type>, index: usize) -> Option<&[u8]> {
        if array.is_null(index) {
            return None;
        }
        let values = array
            .values()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        Some(values.value(array.keys().value(index) as usize))
    }

    #[test]
    fn test_variant_field_matches_canonical_layout() {
        let expected = VariantArrayBuilder::new(0)
            .build()
            .field("remainder")
            .with_nullable(true);
        assert_eq!(expected, variant_field("remainder", true));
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

    #[test]
    fn test_shaped_variant_shapes_reuse_scratch_after_error() {
        let first = JsonVariant::from(json!({"a": [1, {"b": 2}, 3]}));
        let last = JsonVariant::from(json!({"z": 9}));
        let invalid = JsonVariant::Object(std::collections::BTreeMap::from([
            ("a".to_string(), JsonVariant::from(1i64)),
            ("b".to_string(), JsonVariant::Variant(b"not-json".to_vec())),
        ]));
        let baseline = json_variants_to_variant(&[
            Some(first.clone()),
            None,
            Some(JsonVariant::from(json!({}))),
            Some(last.clone()),
        ])
        .unwrap();

        let mut builder = ShapedVariantBuilder::new(4);
        builder.append(&first).unwrap();
        let capacity = builder.shape_scratch.capacity();
        let ptr = builder.shape_scratch.as_ptr();
        assert!(capacity > 0);
        assert!(builder.shape_scratch.is_empty());
        builder.append_null();
        builder.append(&JsonVariant::from(json!({}))).unwrap();
        assert!(builder.append(&invalid).is_err());
        assert_eq!(builder.shape_scratch.capacity(), capacity);
        assert_eq!(builder.shape_scratch.as_ptr(), ptr);
        builder.append(&last).unwrap();

        let (variant, shape) = builder.build();
        assert_eq!(variant.as_ref(), baseline.as_ref());
        let shape = shape
            .unwrap()
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .cloned()
            .unwrap();
        assert_eq!(
            shape_row(&shape, 0),
            Some(&[2, 1, 0, 3, 3, 0, 2, 1, 1, 0, 0][..])
        );
        assert_eq!(shape_row(&shape, 1), None);
        assert_eq!(shape_row(&shape, 2), Some(&[0][..]));
        assert_eq!(shape_row(&shape, 3), Some(&[2, 1, 0, 0][..]));
    }

    #[test]
    fn test_shaped_variant_uses_real_field_ids_and_uleb128() {
        let mut fields = std::collections::BTreeMap::new();
        fields.insert("".to_string(), JsonVariant::Null);
        fields.insert("[*]".to_string(), JsonVariant::from(json!({"0": []})));
        for id in 0..130 {
            fields.insert(format!("key_{id:03}"), JsonVariant::from(id as i64));
        }
        let value = JsonVariant::Object(fields);
        let baseline = json_variants_to_variant(&[Some(value.clone())]).unwrap();
        let baseline = VariantArray::try_new(baseline.as_ref()).unwrap();
        let baseline_metadata = baseline
            .metadata_column()
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();

        let mut builder = ShapedVariantBuilder::new(1);
        builder.append(&value).unwrap();
        let (variants, shapes) = builder.build();
        let variants = VariantArray::try_new(variants.as_ref()).unwrap();
        let metadata = variants
            .metadata_column()
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();
        assert_eq!(metadata.value(0), baseline_metadata.value(0));
        let metadata = VariantMetadata::new(metadata.value(0));
        let shapes = shapes
            .unwrap()
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .cloned()
            .unwrap();
        let bytes = shape_row(&shapes, 0).unwrap();
        let mut expected = vec![2, 0x84, 0x01, 0, 0, 1, 2, 1, 2, 0];
        for id in 3..133usize {
            if id < 128 {
                expected.push(id as u8);
            } else {
                expected.push((id as u8 & 0x7f) | 0x80);
                expected.push((id >> 7) as u8);
            }
            expected.push(0);
        }
        assert_eq!(bytes, expected);
        assert_eq!(metadata.get(0).unwrap(), "");
        assert_eq!(metadata.get(1).unwrap(), "[*]");
        assert_eq!(metadata.get(2).unwrap(), "0");
        assert_eq!(metadata.get(132).unwrap(), "key_129");
    }

    #[test]
    fn test_shaped_variant_unknown_shape_keeps_prefix_and_falls_back() {
        let mut builder = ShapedVariantBuilder::new(4);
        builder.append_null();
        builder.append(&JsonVariant::from(json!({}))).unwrap();
        builder
            .append_inner(false, |row, shape| {
                append_shaped_owned(row, &JsonVariant::from(json!({"a": 1})), shape)?;
                *shape.borrow_mut() = None;
                Ok(())
            })
            .unwrap();
        builder
            .append(&JsonVariant::from(json!({"after": 2})))
            .unwrap();
        let (variant, shape) = builder.build();
        assert_eq!(
            variant_to_json_values(&variant).unwrap(),
            vec![
                None,
                Some(json!({})),
                Some(json!({"a": 1})),
                Some(json!({"after": 2}))
            ]
        );
        let shape = shape
            .unwrap()
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .cloned()
            .unwrap();
        assert_eq!(shape_row(&shape, 0), None);
        assert_eq!(shape_row(&shape, 1), Some(&[0][..]));
        assert_eq!(shape_row(&shape, 2), None);
        assert!(shape_row(&shape, 3).is_some());
    }

    #[test]
    fn test_shaped_variant_error_rollback_and_ref_path() {
        let invalid = JsonVariant::Object(std::collections::BTreeMap::from([
            ("first".to_string(), JsonVariant::from(1i64)),
            (
                "invalid".to_string(),
                JsonVariant::Variant(b"not-json".to_vec()),
            ),
        ]));
        assert!(json_variants_to_variant(&[Some(invalid.clone())]).is_err());
        let invalid = JsonValue::from(invalid);
        let reference = invalid.as_ref();

        let mut builder = ShapedVariantBuilder::new(4);
        builder
            .append(&JsonVariant::from(json!({"before": 1})))
            .unwrap();
        assert!(builder.append_ref(reference.variant()).is_err());
        builder
            .append(&JsonVariant::from(json!({"after": 2})))
            .unwrap();
        let (variant, shape) = builder.build();
        assert_eq!(
            variant_to_json_values(&variant).unwrap(),
            vec![Some(json!({"before": 1})), Some(json!({"after": 2}))]
        );
        let shape = shape
            .unwrap()
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .cloned()
            .unwrap();
        assert!(shape_row(&shape, 0).is_some());
        assert!(shape_row(&shape, 1).is_some());
    }

    #[test]
    fn test_shaped_variant_dictionary_capacity_and_empty_builder() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<ShapedVariantBuilder>();
        assert_eq!(shape_dictionary_id(0, i32::MAX as usize - 1, 1), Some(0));
        assert_eq!(shape_dictionary_id(0, i32::MAX as usize, 1), None);
        assert_eq!(shape_dictionary_id(0, usize::MAX, 1), None);
        let (variant, shape) = ShapedVariantBuilder::new(0).build();
        assert_eq!(variant.len(), 0);
        assert!(shape.is_none());
    }
}
