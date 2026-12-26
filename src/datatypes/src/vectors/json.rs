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

use arrow_array::types::UInt32Type;
use arrow_array::{Array, ArrayRef, DictionaryArray, RecordBatch, RecordBatchOptions, StructArray};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};

use crate::extension::json::is_json2_extension_type;

pub mod array;
pub(crate) mod builder;
pub mod variant;

pub use builder::{
    enable_json2_remainder_shape_capture, json2_physical_data_type,
    json2_physical_data_type_with_strings,
};

const REMAINDER_SHAPE_FIELD_NAME: &str = "__remainder_shape";
const JSON2_INTERNAL_METADATA_KEY: &str = "greptime:json2:internal";
const REMAINDER_SHAPE_METADATA_VALUE: &str = "shape";

fn is_remainder_shape_field(field: &Field) -> bool {
    field.name() == REMAINDER_SHAPE_FIELD_NAME
        && field
            .metadata()
            .get(JSON2_INTERNAL_METADATA_KEY)
            .map(String::as_str)
            == Some(REMAINDER_SHAPE_METADATA_VALUE)
        && matches!(
            field.data_type(),
            DataType::Dictionary(key, value)
                if key.as_ref() == &DataType::UInt32 && value.as_ref() == &DataType::Binary
        )
}

/// Returns the final child when it is a marked remainder-shape dictionary.
pub fn remainder_shape(array: &StructArray) -> Option<&DictionaryArray<UInt32Type>> {
    if !is_remainder_shape_field(array.fields().last()?) {
        return None;
    }
    array.columns().last()?.as_any().downcast_ref()
}

/// Appends a `Dictionary<UInt32, Binary>` remainder shape to `array`.
///
/// # Panics
/// Panics if the shape length differs from the parent length.
pub fn with_remainder_shape(array: &StructArray, shape: ArrayRef) -> StructArray {
    assert_eq!(shape.len(), array.len(), "shape length must match parent");
    let mut fields = array.fields().to_vec();
    fields.push(Arc::new(
        Field::new(REMAINDER_SHAPE_FIELD_NAME, shape.data_type().clone(), true).with_metadata(
            HashMap::from([(
                JSON2_INTERNAL_METADATA_KEY.to_string(),
                REMAINDER_SHAPE_METADATA_VALUE.to_string(),
            )]),
        ),
    ));
    let mut columns = array.columns().to_vec();
    columns.push(shape);
    StructArray::new(fields.into(), columns, array.nulls().cloned())
}

/// Removes marked remainder-shape children from JSON2 columns without copying their data.
/// Returns `None` when no column needs to be changed.
pub fn stripped_remainder_shapes(batch: &RecordBatch) -> Result<Option<RecordBatch>, ArrowError> {
    let schema = strip_remainder_shape_schema(batch.schema_ref());
    if Arc::ptr_eq(&schema, batch.schema_ref()) {
        return Ok(None);
    }

    let columns = batch
        .columns()
        .iter()
        .zip(batch.schema_ref().fields())
        .zip(schema.fields())
        .map(|((column, original_field), field)| {
            if Arc::ptr_eq(original_field, field) {
                return Ok(column.clone());
            }
            let array = column
                .as_any()
                .downcast_ref::<StructArray>()
                .filter(|array| remainder_shape(array).is_some())
                .ok_or_else(|| {
                    ArrowError::InvalidArgumentError(format!(
                        "JSON2 column '{}' does not contain its schema's remainder shape",
                        original_field.name()
                    ))
                })?;
            let shape_index = array.num_columns() - 1;
            let stripped = StructArray::try_new_with_length(
                array.fields()[..shape_index].to_vec().into(),
                array.columns()[..shape_index].to_vec(),
                array.nulls().cloned(),
                array.len(),
            )?;
            Ok(Arc::new(stripped) as ArrayRef)
        })
        .collect::<Result<Vec<_>, ArrowError>>()?;
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::new()
            .with_row_count(Some(batch.num_rows()))
            .with_match_field_names(false),
    )
    .map(Some)
}

/// Removes marked remainder-shape children, returning the original batch if unchanged.
pub fn strip_remainder_shapes(batch: RecordBatch) -> Result<RecordBatch, ArrowError> {
    Ok(stripped_remainder_shapes(&batch)?.unwrap_or(batch))
}

/// Removes marked remainder-shape children from JSON2 fields in a schema.
pub fn strip_remainder_shape_schema(schema: &SchemaRef) -> SchemaRef {
    let mut fields = None;
    for (index, field) in schema.fields().iter().enumerate() {
        if let DataType::Struct(children) = field.data_type()
            && children
                .last()
                .is_some_and(|child| is_remainder_shape_field(child))
            && is_json2_extension_type(field)
        {
            let data_type = DataType::Struct(children[..children.len() - 1].to_vec().into());
            fields.get_or_insert_with(|| schema.fields().to_vec())[index] =
                Arc::new(field.as_ref().clone().with_data_type(data_type));
        }
    }
    match fields {
        Some(fields) => Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        None => schema.clone(),
    }
}

#[cfg(test)]
mod tests {
    use arrow::buffer::NullBuffer;
    use arrow_array::{BinaryArray, Int64Array, StringArray, UInt32Array};
    use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};

    use super::*;
    use crate::extension::json::Json2ExtensionType;

    fn shape_dictionary() -> ArrayRef {
        Arc::new(
            DictionaryArray::<UInt32Type>::try_new(
                UInt32Array::from(vec![Some(0), None, Some(1)]),
                Arc::new(BinaryArray::from(vec![b"first".as_slice(), b"second"])),
            )
            .unwrap(),
        )
    }

    fn struct_with_child(field: Field, child: ArrayRef) -> StructArray {
        StructArray::new(vec![Arc::new(field)].into(), vec![child], None)
    }

    fn json_field(name: &str, data_type: DataType) -> Field {
        let metadata = HashMap::from([("custom".to_string(), "value".to_string())]);
        Field::new(name, data_type, true)
            .with_metadata(metadata)
            .with_extension_type(Json2ExtensionType::default())
    }

    #[test]
    fn test_remainder_shape_requires_final_marked_u32_binary_dictionary() {
        let shape = shape_dictionary();
        let payload: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]));
        let input = StructArray::new(
            vec![Arc::new(Field::new("value", DataType::Int64, true))].into(),
            vec![payload.clone()],
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let array = with_remainder_shape(&input, shape.clone());
        let actual = remainder_shape(&array).unwrap();
        assert_eq!(actual, shape.as_any().downcast_ref().unwrap());
        assert!(Arc::ptr_eq(&array.columns()[0], &payload));
        assert!(Arc::ptr_eq(&array.columns()[1], &shape));
        assert_eq!(array.nulls(), input.nulls());
        assert_eq!(array.field(1).name(), REMAINDER_SHAPE_FIELD_NAME);
        assert_eq!(
            array.field(1).metadata().get(JSON2_INTERNAL_METADATA_KEY),
            Some(&REMAINDER_SHAPE_METADATA_VALUE.to_string())
        );

        let valid = array.field(1).as_ref().clone();
        let mut bad_metadata = valid.metadata().clone();
        bad_metadata.insert(JSON2_INTERNAL_METADATA_KEY.to_string(), "other".to_string());
        let invalid = [
            valid.clone().with_name("other"),
            valid.clone().with_metadata(HashMap::new()),
            valid.clone().with_metadata(bad_metadata),
        ];
        for field in invalid {
            assert!(remainder_shape(&struct_with_child(field, shape.clone())).is_none());
        }
        let wrong_values: ArrayRef = Arc::new(
            DictionaryArray::<UInt32Type>::try_new(
                UInt32Array::from(vec![Some(0), None, Some(1)]),
                Arc::new(StringArray::from(vec!["first", "second"])),
            )
            .unwrap(),
        );
        let wrong_type = valid
            .clone()
            .with_data_type(wrong_values.data_type().clone());
        assert!(remainder_shape(&struct_with_child(wrong_type, wrong_values)).is_none());
        let wrong_keys: ArrayRef = Arc::new(
            DictionaryArray::<arrow_array::types::Int32Type>::try_new(
                arrow_array::Int32Array::from(vec![Some(0), None, Some(1)]),
                Arc::new(BinaryArray::from(vec![b"first".as_slice(), b"second"])),
            )
            .unwrap(),
        );
        let wrong_type = valid.clone().with_data_type(wrong_keys.data_type().clone());
        assert!(remainder_shape(&struct_with_child(wrong_type, wrong_keys)).is_none());

        let not_last = StructArray::new(
            vec![valid, Field::new("value", DataType::Int64, true)].into(),
            vec![shape, payload],
            None,
        );
        assert!(remainder_shape(&not_last).is_none());
        assert!(remainder_shape(&StructArray::new_empty_fields(3, None)).is_none());
    }

    #[test]
    fn test_strip_remainder_shapes_preserves_metadata_and_buffers() -> Result<(), ArrowError> {
        let payload: ArrayRef = Arc::new(Int64Array::from(vec![Some(7), None, Some(9)]));
        let child = Field::new("value", DataType::Int64, true).with_metadata(HashMap::from([(
            "child".to_string(),
            "metadata".to_string(),
        )]));
        let original = StructArray::new(
            vec![Arc::new(child)].into(),
            vec![payload.clone()],
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let shape = shape_dictionary();
        let shaped: ArrayRef = Arc::new(with_remainder_shape(&original, shape));
        let pk: ArrayRef = Arc::new(DictionaryArray::<UInt32Type>::try_new(
            UInt32Array::from(vec![0, 1, 0]),
            Arc::new(StringArray::from(vec!["a", "b"])),
        )?);
        let pk_field = Field::new("key", pk.data_type().clone(), false)
            .with_dict_is_ordered(true)
            .with_metadata(HashMap::from([("pk".to_string(), "meta".to_string())]));
        let json = json_field("json", shaped.data_type().clone());
        let schema_metadata = HashMap::from([("schema".to_string(), "metadata".to_string())]);
        let schema = Arc::new(Schema::new_with_metadata(
            vec![pk_field.clone(), json.clone()],
            schema_metadata.clone(),
        ));
        let batch = RecordBatch::try_new(schema, vec![pk.clone(), shaped.clone()])?;

        let stripped_schema = strip_remainder_shape_schema(batch.schema_ref());
        let stripped = stripped_remainder_shapes(&batch)?.unwrap();
        assert_eq!(stripped.schema_ref(), &stripped_schema);
        assert_eq!(stripped.schema_ref().metadata(), &schema_metadata);
        assert_eq!(stripped.schema_ref().field(0), &pk_field);
        assert!(Arc::ptr_eq(stripped.column(0), &pk));
        assert_eq!(stripped.schema_ref().field(1).metadata(), json.metadata());
        assert_eq!(
            stripped.schema_ref().field(1).data_type(),
            original.data_type()
        );
        let stripped_array = stripped
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(stripped_array, &original);
        assert!(Arc::ptr_eq(stripped_array.column(0), &payload));
        assert_eq!(stripped_array.nulls(), original.nulls());
        assert!(remainder_shape(stripped_array).is_none());

        let sliced = batch.slice(1, 2);
        let stripped_slice = stripped_remainder_shapes(&sliced)?.unwrap();
        let input_slice = sliced
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let output_slice = stripped_slice
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(Arc::ptr_eq(input_slice.column(0), output_slice.column(0)));
        assert_eq!(input_slice.nulls(), output_slice.nulls());
        assert!(Arc::ptr_eq(sliced.column(0), stripped_slice.column(0)));
        Ok(())
    }

    #[test]
    fn test_strip_only_marked_final_child_of_json2_fields() -> Result<(), ArrowError> {
        let shape = shape_dictionary();
        let payload: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let input = struct_with_child(Field::new("value", DataType::Int64, true), payload.clone());
        let marked: ArrayRef = Arc::new(with_remainder_shape(&input, shape.clone()));
        let non_json = Field::new("non_json", marked.data_type().clone(), true);
        let marked_struct = marked.as_any().downcast_ref::<StructArray>().unwrap();
        let unmarked_field = marked_struct
            .field(1)
            .as_ref()
            .clone()
            .with_metadata(HashMap::new());
        let unmarked: ArrayRef = Arc::new(StructArray::new(
            vec![marked_struct.field(0).clone(), Arc::new(unmarked_field)].into(),
            vec![payload.clone(), shape.clone()],
            None,
        ));
        let not_last: ArrayRef = Arc::new(StructArray::new(
            vec![
                marked_struct.field(1).clone(),
                marked_struct.field(0).clone(),
            ]
            .into(),
            vec![shape, payload],
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            non_json,
            json_field("unmarked", unmarked.data_type().clone()),
            json_field("not_last", not_last.data_type().clone()),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![marked, unmarked, not_last])?;
        assert!(Arc::ptr_eq(&schema, &strip_remainder_shape_schema(&schema)));
        let references_before = Arc::strong_count(batch.column(0));
        let schema_refs_before = Arc::strong_count(batch.schema_ref());
        assert!(stripped_remainder_shapes(&batch)?.is_none());
        assert_eq!(references_before, Arc::strong_count(batch.column(0)));
        assert_eq!(schema_refs_before, Arc::strong_count(batch.schema_ref()));
        let columns_ptr = batch.columns().as_ptr();
        let columns = batch.columns().to_vec();
        let original_schema = batch.schema();
        let stripped = strip_remainder_shapes(batch)?;
        assert_eq!(columns_ptr, stripped.columns().as_ptr());
        assert!(Arc::ptr_eq(&original_schema, stripped.schema_ref()));
        for (before, after) in columns.iter().zip(stripped.columns()) {
            assert!(Arc::ptr_eq(before, after));
        }
        Ok(())
    }

    #[test]
    fn test_strip_empty_struct_and_legacy_json2() -> Result<(), ArrowError> {
        let original =
            StructArray::new_empty_fields(3, Some(NullBuffer::from(vec![true, false, true])));
        let shaped: ArrayRef = Arc::new(with_remainder_shape(&original, shape_dictionary()));
        let metadata = HashMap::from([
            (
                EXTENSION_TYPE_NAME_KEY.to_string(),
                "greptime.json".to_string(),
            ),
            (
                EXTENSION_TYPE_METADATA_KEY.to_string(),
                r#"{"json_settings":{}}"#.to_string(),
            ),
            ("extra".to_string(), "metadata".to_string()),
        ]);
        let field = Field::new("json", shaped.data_type().clone(), true).with_metadata(metadata);
        let schema = Arc::new(Schema::new(vec![field.clone()]));
        let batch = RecordBatch::try_new(schema, vec![shaped])?;
        let stripped = strip_remainder_shapes(batch)?;
        let array = stripped
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(array.num_columns(), 0);
        assert_eq!(array.len(), original.len());
        assert_eq!(array.nulls(), original.nulls());
        assert_eq!(stripped.schema_ref().field(0).metadata(), field.metadata());
        assert_eq!(
            stripped.schema_ref().field(0).data_type(),
            original.data_type()
        );
        Ok(())
    }

    #[test]
    fn test_strip_batch_schema_mismatch_returns_error() -> Result<(), ArrowError> {
        let shape = shape_dictionary();
        let marked = with_remainder_shape(&StructArray::new_empty_fields(3, None), shape.clone());
        let unmarked_field = marked
            .field(0)
            .as_ref()
            .clone()
            .with_metadata(HashMap::new());
        let unmarked: ArrayRef = Arc::new(struct_with_child(unmarked_field, shape));
        let schema = Arc::new(Schema::new(vec![json_field(
            "json",
            marked.data_type().clone(),
        )]));
        let batch = RecordBatch::try_new_with_options(
            schema,
            vec![unmarked],
            &RecordBatchOptions::new().with_match_field_names(false),
        )?;
        assert!(matches!(
            stripped_remainder_shapes(&batch),
            Err(ArrowError::InvalidArgumentError(_))
        ));
        Ok(())
    }
}
