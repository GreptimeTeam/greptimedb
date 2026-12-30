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

use std::any::Any;
use std::borrow::Borrow;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int32BufferBuilder, ListArray, NullBufferBuilder};
use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType as ArrowDataType, Field};
use arrow_schema::extension::ExtensionType;
use serde_json::Value as JsonValue;

use crate::data_type::{ConcreteDataType, DataType};
use crate::error::{self, Result};
use crate::extension::json::{Json2ExtensionType, json2_item};
use crate::scalars::{ScalarVector, ScalarVectorBuilder};
use crate::serialize::Serializable;
use crate::types::ListType;
use crate::types::json_type::{JsonNativeType, JsonStringEncoding};
use crate::value::{ListValue, ListValueRef, Value, ValueRef};
use crate::vectors::json::{array::JsonArray, builder::JsonVectorBuilder};
use crate::vectors::{self, Helper, MutableVector, Validity, Vector, VectorRef};

/// Vector of Lists, basically backed by Arrow's `ListArray`.
#[derive(Debug, PartialEq)]
pub struct ListVector {
    array: ListArray,
    /// The datatype of the items in the list.
    item_type: Arc<ConcreteDataType>,
}

impl ListVector {
    // Decode only this row's slice. The V2 remainder can contain both cold paths
    // and explicit nulls which cannot be recovered from the struct alone.
    fn json_values(array: &ArrayRef) -> Result<Vec<JsonValue>> {
        let json = JsonArray::from(array);
        if matches!(array.data_type(), ArrowDataType::Struct(_)) {
            json.json2_values()
        } else {
            (0..array.len()).map(|i| json.try_get_value(i)).collect()
        }
    }

    /// Iterate elements as [VectorRef].
    pub fn values_iter(&self) -> impl Iterator<Item = Result<Option<VectorRef>>> + '_ {
        self.array
            .iter()
            .map(|value_opt| value_opt.map(Helper::try_into_vector).transpose())
    }

    pub(crate) fn as_arrow(&self) -> &dyn Array {
        &self.array
    }

    pub(crate) fn item_type(&self) -> Arc<ConcreteDataType> {
        self.item_type.clone()
    }
}

impl Vector for ListVector {
    fn data_type(&self) -> ConcreteDataType {
        ConcreteDataType::List(ListType::new(self.item_type()))
    }

    fn vector_type_name(&self) -> String {
        "ListVector".to_string()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn len(&self) -> usize {
        self.array.len()
    }

    fn to_arrow_array(&self) -> ArrayRef {
        Arc::new(self.array.clone())
    }

    fn to_boxed_arrow_array(&self) -> Box<dyn Array> {
        Box::new(self.array.clone())
    }

    fn validity(&self) -> Validity {
        vectors::impl_validity_for_vector!(self.array)
    }

    fn memory_size(&self) -> usize {
        self.array.get_buffer_memory_size()
    }

    fn null_count(&self) -> usize {
        self.array.null_count()
    }

    fn is_null(&self, row: usize) -> bool {
        self.array.is_null(row)
    }

    fn slice(&self, offset: usize, length: usize) -> VectorRef {
        Arc::new(Self {
            array: self.array.slice(offset, length),
            item_type: self.item_type.clone(),
        })
    }

    fn get(&self, index: usize) -> Value {
        self.try_get(index).expect("expected a valid list row")
    }

    fn try_get(&self, index: usize) -> Result<Value> {
        snafu::ensure!(
            index < self.len(),
            error::BadArrayAccessSnafu {
                index,
                size: self.len()
            }
        );
        if self.array.is_null(index) {
            return Ok(Value::Null);
        }

        let array = &self.array.value(index);
        if self.item_type.is_json2() {
            let items = Self::json_values(array)?
                .into_iter()
                .map(|value| {
                    if value.is_null() {
                        Value::Null
                    } else {
                        Value::Json(Box::new(value.into()))
                    }
                })
                .collect();
            return Ok(Value::List(ListValue::new(items, self.item_type.clone())));
        }
        let vector = Helper::try_into_vector(array)?;
        let values = (0..vector.len())
            .map(|i| vector.try_get(i))
            .collect::<Result<_>>()?;
        Ok(Value::List(ListValue::new(values, self.item_type.clone())))
    }

    fn get_ref(&self, index: usize) -> ValueRef<'_> {
        ValueRef::List(ListValueRef::Indexed {
            vector: self,
            idx: index,
        })
    }
}

impl Serializable for ListVector {
    fn serialize_to_json(&self) -> Result<Vec<JsonValue>> {
        self.array
            .iter()
            .map(|v| match v {
                None => Ok(JsonValue::Null),
                Some(v) if self.item_type.is_json2() => Self::json_values(&v).map(JsonValue::Array),
                Some(v) => Helper::try_into_vector(v)
                    .and_then(|v| v.serialize_to_json())
                    .map(JsonValue::Array),
            })
            .collect()
    }
}

impl From<ListArray> for ListVector {
    fn from(array: ListArray) -> Self {
        let item_type = Arc::new(if json2_item(array.data_type()).is_some() {
            ConcreteDataType::json2(JsonNativeType::Null)
        } else {
            ConcreteDataType::from_arrow_type(array.values().data_type())
        });
        Self { array, item_type }
    }
}

vectors::impl_try_from_arrow_array_for_vector!(ListArray, ListVector);

pub struct ListIter<'a> {
    vector: &'a ListVector,
    idx: usize,
}

impl<'a> ListIter<'a> {
    fn new(vector: &'a ListVector) -> ListIter<'a> {
        ListIter { vector, idx: 0 }
    }
}

impl<'a> Iterator for ListIter<'a> {
    type Item = Option<ListValueRef<'a>>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.idx >= self.vector.len() {
            return None;
        }

        let idx = self.idx;
        self.idx += 1;

        if self.vector.is_null(idx) {
            return Some(None);
        }

        Some(Some(ListValueRef::Indexed {
            vector: self.vector,
            idx,
        }))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.vector.len(), Some(self.vector.len()))
    }
}

impl ScalarVector for ListVector {
    type OwnedItem = ListValue;
    type RefItem<'a> = ListValueRef<'a>;
    type Iter<'a> = ListIter<'a>;
    type Builder = ListVectorBuilder;

    fn get_data(&self, idx: usize) -> Option<Self::RefItem<'_>> {
        if self.array.is_valid(idx) {
            Some(ListValueRef::Indexed { vector: self, idx })
        } else {
            None
        }
    }

    fn iter_data(&self) -> Self::Iter<'_> {
        ListIter::new(self)
    }
}

// Ports from arrow's GenericListBuilder.
// See https://github.com/apache/arrow-rs/blob/94565bca99b5d9932a3e9a8e094aaf4e4384b1e5/arrow-array/src/builder/generic_list_builder.rs
/// [ListVector] builder.
pub struct ListVectorBuilder {
    item_type: Arc<ConcreteDataType>,
    offsets: Int32BufferBuilder,
    json2: Option<Json2ExtensionType>,
    null_buffer_builder: NullBufferBuilder,
    values_builder: Box<dyn MutableVector>,
}

impl ListVectorBuilder {
    /// Creates a new [`ListVectorBuilder`]. `item_type` is the data type of the list item, `capacity`
    /// is the number of items to pre-allocate space for in this builder.
    pub fn with_type_capacity(
        item_type: Arc<ConcreteDataType>,
        capacity: usize,
    ) -> ListVectorBuilder {
        if item_type.is_json2() {
            return Self::with_json2(
                item_type,
                capacity,
                Json2ExtensionType::new_v2(),
                JsonStringEncoding::Utf8View,
            );
        }
        let values = item_type.create_mutable_vector(capacity);
        Self::with_values(item_type, capacity, values, None)
    }

    pub(crate) fn with_json2(
        item_type: Arc<ConcreteDataType>,
        capacity: usize,
        extension: Json2ExtensionType,
        strings: JsonStringEncoding,
    ) -> Self {
        let values =
            JsonVectorBuilder::buffered(extension.metadata().json_settings(), capacity, strings);
        Self::with_values(item_type, capacity, Box::new(values), Some(extension))
    }

    fn with_values(
        item_type: Arc<ConcreteDataType>,
        capacity: usize,
        values_builder: Box<dyn MutableVector>,
        json2: Option<Json2ExtensionType>,
    ) -> Self {
        let mut offsets = Int32BufferBuilder::new(capacity + 1);
        offsets.append(0);
        Self {
            item_type,
            offsets,
            json2,
            values_builder,
            null_buffer_builder: NullBufferBuilder::new(capacity),
        }
    }

    fn build_list(
        &self,
        values: ArrayRef,
        offsets: Buffer,
        nulls: Option<NullBuffer>,
    ) -> ListVector {
        // JSON2 can infer a different physical struct for each batch.
        let mut field = Field::new(
            Field::LIST_FIELD_DEFAULT_NAME,
            values.data_type().clone(),
            true,
        );
        if let Some(ext) = &self.json2 {
            field = field.with_extension_type(ext.clone());
        }
        let array = ListArray::new(
            Arc::new(field),
            OffsetBuffer::new(offsets.into()),
            values,
            nulls,
        );
        ListVector {
            array,
            item_type: self.item_type.clone(),
        }
    }

    fn push_item(&mut self, item: &ValueRef) -> Result<()> {
        if let Some(ext) = &self.json2 {
            JsonVectorBuilder::validate_list_item(item, ext.metadata().json_settings())?;
        }
        self.values_builder.try_push_value_ref(item)
    }

    fn push_items<'a, T: Borrow<ValueRef<'a>>>(
        &mut self,
        items: impl ExactSizeIterator<Item = T>,
    ) -> Result<()> {
        let start = self.values_builder.len();
        let end = i32::try_from(start.saturating_add(items.len())).map_err(|_| {
            error::TryFromValueSnafu {
                reason: "ListArray offset exceeds i32",
            }
            .build()
        })?;
        for item in items {
            if let Err(err) = self.push_item(item.borrow()) {
                // A rejected row must not leak its prefix into the next list.
                if let Some(json) = self
                    .values_builder
                    .as_mut_any()
                    .downcast_mut::<JsonVectorBuilder>()
                {
                    json.truncate_buffered(start);
                }
                return Err(err);
            }
        }
        self.offsets.append(end);
        self.null_buffer_builder.append_non_null();
        Ok(())
    }

    fn push_list_value(&mut self, list: &ListValue) -> Result<()> {
        self.push_items(list.items().iter().map(Value::as_value_ref))
    }
}

impl MutableVector for ListVectorBuilder {
    fn data_type(&self) -> ConcreteDataType {
        ConcreteDataType::list_datatype(self.item_type.clone())
    }

    fn len(&self) -> usize {
        self.null_buffer_builder.len()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_mut_any(&mut self) -> &mut dyn Any {
        self
    }

    fn to_vector(&mut self) -> VectorRef {
        Arc::new(self.finish())
    }

    fn to_vector_cloned(&self) -> VectorRef {
        Arc::new(self.finish_cloned())
    }

    fn try_push_value_ref(&mut self, value: &ValueRef) -> Result<()> {
        match value {
            ValueRef::List(ListValueRef::Indexed { vector, idx }) => {
                match vector.try_get(*idx)?.as_list()? {
                    Some(list) => self.push_list_value(list)?,
                    None => self.push_null(),
                }
            }
            ValueRef::List(ListValueRef::Ref { val }) => self.push_list_value(val)?,
            ValueRef::List(ListValueRef::RefList { val, .. }) => self.push_items(val.iter())?,
            ValueRef::Null => self.push_null(),
            other => {
                return error::CastTypeSnafu {
                    msg: format!("Failed to cast value ref {other:?} to List"),
                }
                .fail();
            }
        }

        Ok(())
    }

    fn extend_slice_of(&mut self, vector: &dyn Vector, offset: usize, length: usize) -> Result<()> {
        for idx in offset..offset + length {
            let value = vector.get_ref(idx);
            self.try_push_value_ref(&value)?;
        }

        Ok(())
    }

    fn push_null(&mut self) {
        // NULL lists have no elements and repeat the preceding offset.
        let offset = self.offsets.as_slice()[self.len()];
        self.offsets.append(offset);
        self.null_buffer_builder.append_null();
    }
}

impl ScalarVectorBuilder for ListVectorBuilder {
    type VectorType = ListVector;

    fn with_capacity(_capacity: usize) -> Self {
        panic!("Must use ListVectorBuilder::with_type_capacity()");
    }

    fn push(&mut self, value: Option<<Self::VectorType as ScalarVector>::RefItem<'_>>) {
        // We expect the input ListValue has the same inner type as the builder when using
        // push(), so just panic if `push_value_ref()` returns error, which indicate an
        // invalid input value type.
        self.try_push_value_ref(&value.into()).unwrap_or_else(|e| {
            panic!(
                "Failed to push value, expect value type {:?}, err:{}",
                self.item_type, e
            );
        });
    }

    fn finish(&mut self) -> Self::VectorType {
        let values = self.values_builder.to_vector().to_arrow_array();
        let offsets = self.offsets.finish();
        self.offsets.append(0);
        let nulls = self.null_buffer_builder.finish();
        self.build_list(values, offsets, nulls)
    }

    fn finish_cloned(&self) -> Self::VectorType {
        self.build_list(
            self.values_builder.to_vector_cloned().to_arrow_array(),
            Buffer::from_slice_ref(self.offsets.as_slice()),
            self.null_buffer_builder.finish_cloned(),
        )
    }
}

#[cfg(test)]
pub mod tests {
    use arrow::array::{BinaryArray, Int32Array, Int32Builder, ListBuilder};
    use serde_json::json;

    use super::*;
    use crate::extension::json::JSON2_REMAINDER_FIELD_NAME;
    use crate::json::JsonSettings;
    use crate::scalars::ScalarRef;
    use crate::types::ListType;
    use crate::vectors::Int32Vector;

    #[test]
    fn json2_list_conflicts_and_projection() -> std::result::Result<(), Box<dyn std::error::Error>>
    {
        let item = Arc::new(ConcreteDataType::json2(JsonNativeType::Null));
        let mut builder = ListVectorBuilder::with_type_capacity(item.clone(), 2);
        let settings = JsonSettings::new_v2();
        let docs = [
            json!({"x":1,"id":1}),
            json!({"x":"str","id":2}),
            json!({"x":{"y":[true,{"z":42}]}}),
            json!({"x":[1,"a",null]}),
            json!({"x":null}),
            json!({}),
        ];
        let mut values = docs
            .iter()
            .map(|d| settings.encode(d.clone()))
            .collect::<Result<Vec<_>>>()?;
        values.push(Value::Null);
        let row = Value::List(ListValue::new(values, item.clone()));
        builder.try_push_value_ref(&row.as_value_ref())?;
        let vector = builder.finish();
        let mut expected = docs.to_vec();
        expected.push(JsonValue::Null);
        assert_eq!(
            vector.serialize_to_json()?,
            vec![JsonValue::Array(expected)]
        );
        let field = json2_item(vector.array.data_type()).ok_or("missing item")?;
        let binary =
            JsonArray::from(vector.array.values()).project_to_v2(field, &ArrowDataType::Binary)?;
        let as_binary = |values| {
            ListVector::from(ListArray::new(
                Arc::new(field.as_ref().clone().with_data_type(ArrowDataType::Binary)),
                vector.array.offsets().clone(),
                values,
                vector.array.nulls().cloned(),
            ))
        };
        let projected = as_binary(binary);
        assert_eq!(projected.data_type(), vector.data_type());
        assert_eq!(projected.try_get(0)?, vector.try_get(0)?);
        assert!(projected.try_get(1).is_err());
        let invalid = BinaryArray::from(vec![b"bad".as_slice(); docs.len() + 1]);
        assert!(as_binary(Arc::new(invalid)).try_get(0).is_err());

        let next = Value::List(ListValue::new(
            vec![settings.encode(json!({"other":true}))?],
            item,
        ));
        builder.try_push_value_ref(&next.as_value_ref())?;
        let next_batch = builder.finish();
        assert_ne!(next_batch.array.data_type(), vector.array.data_type());
        assert_eq!(next_batch.data_type(), vector.data_type());
        assert_eq!(next_batch.try_get(0)?, next);
        Ok(())
    }

    #[test]
    fn json2_list_rejects_partial_row() -> Result<()> {
        let item = Arc::new(ConcreteDataType::json2(JsonNativeType::Null));
        let mut builder = ListVectorBuilder::with_type_capacity(item.clone(), 2);
        let valid = JsonSettings::new_v2().encode(json!({"id":1}))?;
        let invalid = Value::List(ListValue::new(
            vec![valid.clone(), Value::Int32(2)],
            item.clone(),
        ));
        assert!(builder.try_push_value_ref(&invalid.as_value_ref()).is_err());
        let reserved = Value::Json(Box::new(json!({(JSON2_REMAINDER_FIELD_NAME): 1}).into()));
        let invalid = Value::List(ListValue::new(vec![reserved], item.clone()));
        assert!(builder.try_push_value_ref(&invalid.as_value_ref()).is_err());
        builder.push_null();
        let row = Value::List(ListValue::new(vec![valid], item));
        builder.try_push_value_ref(&row.as_value_ref())?;
        let vector = builder.finish();
        assert_eq!(vector.array.value_offsets(), [0, 0, 1]);
        assert_eq!(vector.try_get(1)?, row);
        Ok(())
    }

    pub fn new_list_vector(data: &[Option<Vec<Option<i32>>>]) -> ListVector {
        let item_type = Arc::new(ConcreteDataType::int32_datatype());
        let mut builder = ListVectorBuilder::with_type_capacity(item_type.clone(), 8);
        for vec_opt in data {
            if let Some(vec) = vec_opt {
                let values = vec.iter().map(|v| Value::from(*v)).collect();
                let list_value = ListValue::new(values, item_type.clone());

                builder.push(Some(ListValueRef::Ref { val: &list_value }));
            } else {
                builder.push(None);
            }
        }

        builder.finish()
    }

    fn new_list_array(data: &[Option<Vec<Option<i32>>>]) -> ListArray {
        let mut builder = ListBuilder::new(Int32Builder::new());
        for vec_opt in data {
            if let Some(vec) = vec_opt {
                for value_opt in vec {
                    builder.values().append_option(*value_opt);
                }

                builder.append(true);
            } else {
                builder.append(false);
            }
        }

        builder.finish()
    }

    #[test]
    fn test_list_vector() {
        let data = vec![
            Some(vec![Some(1), Some(2), Some(3)]),
            None,
            Some(vec![Some(4), None, Some(6)]),
        ];

        let item_type = Arc::new(ConcreteDataType::int32_datatype());
        let list_vector = new_list_vector(&data);

        assert_eq!(
            ConcreteDataType::List(ListType::new(item_type.clone())),
            list_vector.data_type()
        );
        assert_eq!("ListVector", list_vector.vector_type_name());
        assert_eq!(3, list_vector.len());
        assert!(!list_vector.is_null(0));
        assert!(list_vector.is_null(1));
        assert!(!list_vector.is_null(2));

        let arrow_array = new_list_array(&data);
        assert_eq!(
            arrow_array,
            *list_vector
                .to_arrow_array()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap()
        );
        let validity = list_vector.validity();
        assert!(!validity.is_all_null());
        assert!(!validity.is_all_valid());
        assert!(validity.is_set(0));
        assert!(!validity.is_set(1));
        assert!(validity.is_set(2));
        assert_eq!(224, list_vector.memory_size());

        let slice = list_vector.slice(0, 2).to_arrow_array();
        let sliced_array = slice.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(
            Int32Array::from_iter_values([1, 2, 3]),
            *sliced_array
                .value(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
        );
        assert!(sliced_array.is_null(1));

        assert_eq!(
            Value::List(ListValue::new(
                vec![Value::Int32(1), Value::Int32(2), Value::Int32(3)],
                item_type.clone()
            )),
            list_vector.get(0)
        );
        let value_ref = list_vector.get_ref(0);
        assert!(matches!(
            value_ref,
            ValueRef::List(ListValueRef::Indexed { .. })
        ));
        let value_ref = list_vector.get_ref(1);
        if let ValueRef::List(ListValueRef::Indexed { idx, .. }) = value_ref {
            assert_eq!(1, idx);
        } else {
            unreachable!()
        }
        assert_eq!(Value::Null, list_vector.get(1));
        assert_eq!(
            Value::List(ListValue::new(
                vec![Value::Int32(4), Value::Null, Value::Int32(6)],
                item_type.clone()
            )),
            list_vector.get(2)
        );
    }

    #[test]
    fn test_from_arrow_array() {
        let data = vec![
            Some(vec![Some(1), Some(2), Some(3)]),
            None,
            Some(vec![Some(4), None, Some(6)]),
        ];

        let arrow_array = new_list_array(&data);
        let array_ref: ArrayRef = Arc::new(arrow_array);
        let expect = new_list_vector(&data);

        // Test try from ArrayRef
        let list_vector = ListVector::try_from_arrow_array(array_ref).unwrap();
        assert_eq!(expect, list_vector);

        // Test from
        let arrow_array = new_list_array(&data);
        let list_vector = ListVector::from(arrow_array);
        assert_eq!(expect, list_vector);
    }

    #[test]
    fn test_iter_list_vector_values() {
        let data = vec![
            Some(vec![Some(1), Some(2), Some(3)]),
            None,
            Some(vec![Some(4), None, Some(6)]),
        ];

        let item_type = Arc::new(ConcreteDataType::int32_datatype());
        let list_vector = new_list_vector(&data);

        assert_eq!(
            ConcreteDataType::List(ListType::new(item_type.clone())),
            list_vector.data_type()
        );
        let mut iter = list_vector.values_iter();
        assert_eq!(
            Arc::new(Int32Vector::from_slice([1, 2, 3])) as VectorRef,
            *iter.next().unwrap().unwrap().unwrap()
        );
        assert!(iter.next().unwrap().unwrap().is_none());
        assert_eq!(
            Arc::new(Int32Vector::from(vec![Some(4), None, Some(6)])) as VectorRef,
            *iter.next().unwrap().unwrap().unwrap(),
        );
        assert!(iter.next().is_none())
    }

    #[test]
    fn test_serialize_to_json() {
        let data = vec![
            Some(vec![Some(1), Some(2), Some(3)]),
            None,
            Some(vec![Some(4), None, Some(6)]),
        ];

        let list_vector = new_list_vector(&data);
        assert_eq!(
            vec![json!([1, 2, 3]), json!(null), json!([4, null, 6]),],
            list_vector.serialize_to_json().unwrap()
        );
    }

    #[test]
    fn test_list_vector_builder() {
        let item_type = Arc::new(ConcreteDataType::int32_datatype());
        let mut builder = ListType::new(item_type.clone()).create_mutable_vector(3);
        builder.push_value_ref(&ValueRef::List(ListValueRef::Ref {
            val: &ListValue::new(
                vec![Value::Int32(4), Value::Null, Value::Int32(6)],
                item_type.clone(),
            ),
        }));
        assert!(builder.try_push_value_ref(&ValueRef::Int32(123)).is_err());

        let data = vec![
            Some(vec![Some(1), Some(2), Some(3)]),
            None,
            Some(vec![Some(7), Some(8), None]),
        ];
        let input = new_list_vector(&data);
        builder.extend_slice_of(&input, 1, 2).unwrap();
        assert!(
            builder
                .extend_slice_of(&crate::vectors::Int32Vector::from_slice([13]), 0, 1)
                .is_err()
        );
        let vector = builder.to_vector();

        let expect: VectorRef = Arc::new(new_list_vector(&[
            Some(vec![Some(4), None, Some(6)]),
            None,
            Some(vec![Some(7), Some(8), None]),
        ]));
        assert_eq!(expect, vector);
    }

    #[test]
    fn test_list_vector_for_scalar() {
        let item_type = Arc::new(ConcreteDataType::int32_datatype());
        let mut builder = ListVectorBuilder::with_type_capacity(item_type.clone(), 2);
        builder.push(None);
        builder.push(Some(ListValueRef::Ref {
            val: &ListValue::new(
                vec![Value::Int32(4), Value::Null, Value::Int32(6)],
                item_type.clone(),
            ),
        }));
        let vector = builder.finish();

        let expect = new_list_vector(&[None, Some(vec![Some(4), None, Some(6)])]);
        assert_eq!(expect, vector);

        assert!(vector.get_data(0).is_none());
        assert_eq!(
            ListValueRef::Indexed {
                vector: &vector,
                idx: 1
            },
            vector.get_data(1).unwrap()
        );
        assert_eq!(
            *vector.get(1).as_list().unwrap().unwrap(),
            vector.get_data(1).unwrap().to_owned_scalar()
        );

        let mut iter = vector.iter_data();
        assert!(iter.next().unwrap().is_none());
        assert_eq!(
            ListValueRef::Indexed {
                vector: &vector,
                idx: 1
            },
            iter.next().unwrap().unwrap()
        );
        assert!(iter.next().is_none());

        let mut iter = vector.iter_data();
        assert_eq!(2, iter.size_hint().0);
        assert_eq!(
            ListValueRef::Indexed {
                vector: &vector,
                idx: 1
            },
            iter.nth(1).unwrap().unwrap()
        );
    }

    #[test]
    fn test_list_vector_builder_finish_cloned() {
        let item_type = Arc::new(ConcreteDataType::int32_datatype());
        let mut builder = ListVectorBuilder::with_type_capacity(item_type.clone(), 2);
        builder.push(None);
        builder.push(Some(ListValueRef::Ref {
            val: &ListValue::new(
                vec![Value::Int32(4), Value::Null, Value::Int32(6)],
                item_type.clone(),
            ),
        }));
        let vector = builder.finish_cloned();
        assert_eq!(vector.len(), 2);
        assert_eq!(builder.len(), 2);
    }
}
