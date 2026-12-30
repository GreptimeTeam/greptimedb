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
use arrow_array::{
    Array, ArrayRef, BinaryArray, DictionaryArray, RecordBatch, RecordBatchOptions, StructArray,
};
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Schema, SchemaRef};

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

/// Number of consecutive marked remainder-shape children at the end of `fields`.
fn trailing_remainder_shape_count(fields: &[FieldRef]) -> usize {
    fields
        .iter()
        .rev()
        .position(|field| !is_remainder_shape_field(field))
        .unwrap_or(fields.len())
}

fn missing_remainder_shape_error(field: &Field) -> ArrowError {
    ArrowError::InvalidArgumentError(format!(
        "JSON2 column '{}' does not contain its schema's remainder shape",
        field.name()
    ))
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

/// Removes every consecutive trailing remainder-shape child from JSON2 columns without
/// copying their data. Returns `None` when no column needs to be changed.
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
                .ok_or_else(|| missing_remainder_shape_error(original_field))?;
            let shapes = trailing_remainder_shape_count(array.fields());
            if shapes == 0 {
                return Err(missing_remainder_shape_error(original_field));
            }
            let values = array.num_columns() - shapes;
            let stripped = StructArray::try_new_with_length(
                array.fields()[..values].to_vec().into(),
                array.columns()[..values].to_vec(),
                array.nulls().cloned(),
                array.len(),
            )?;
            if stripped.data_type() != field.data_type() {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "JSON2 column '{}' has {shapes} remainder shapes that do not match its schema",
                    original_field.name()
                )));
            }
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

/// Removes every consecutive trailing remainder-shape child from JSON2 fields in a schema.
pub fn strip_remainder_shape_schema(schema: &SchemaRef) -> SchemaRef {
    let mut fields = None;
    for (index, field) in schema.fields().iter().enumerate() {
        if let DataType::Struct(children) = field.data_type()
            && is_json2_extension_type(field)
        {
            let shapes = trailing_remainder_shape_count(children);
            if shapes == 0 {
                continue;
            }
            let data_type = DataType::Struct(children[..children.len() - shapes].to_vec().into());
            fields.get_or_insert_with(|| schema.fields().to_vec())[index] =
                Arc::new(field.as_ref().clone().with_data_type(data_type));
        }
    }
    match fields {
        Some(fields) => Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        None => schema.clone(),
    }
}

/// Returns the bytes retained by the remainder-shape columns of `batch`.
///
/// Counts dictionary keys, their validity, the value offsets and each dictionary value once,
/// including values no row references, so callers can attribute the carry cost per stage.
pub fn remainder_shape_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .filter_map(|column| column.as_any().downcast_ref::<StructArray>())
        .filter_map(remainder_shape)
        .map(|shape| {
            let keys = shape.keys().len() * std::mem::size_of::<u32>();
            let validity = shape
                .keys()
                .nulls()
                .map_or(0, |nulls| nulls.buffer().len().div_ceil(8));
            let Some(values) = shape.values().as_any().downcast_ref::<BinaryArray>() else {
                return keys + validity;
            };
            let offsets = values.offsets().len() * std::mem::size_of::<i32>();
            let payload = (0..values.len())
                .map(|i| values.value(i).len())
                .sum::<usize>();
            keys + validity + offsets + payload
        })
        .sum()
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
        assert!(Arc::ptr_eq(&array.columns()[0], &payload));
        assert!(Arc::ptr_eq(&array.columns()[1], &shape));
        assert_eq!(array.nulls(), input.nulls());
        assert_eq!(array.field(1).name(), REMAINDER_SHAPE_FIELD_NAME);
        assert_eq!(
            remainder_shape(&array).unwrap(),
            shape.as_any().downcast_ref().unwrap()
        );

        let valid = array.field(1).as_ref().clone();
        let mut bad_metadata = valid.metadata().clone();
        bad_metadata.insert(JSON2_INTERNAL_METADATA_KEY.to_string(), "other".to_string());
        let wrong_values: ArrayRef = Arc::new(
            DictionaryArray::<UInt32Type>::try_new(
                UInt32Array::from(vec![Some(0), None, Some(1)]),
                Arc::new(StringArray::from(vec!["first", "second"])),
            )
            .unwrap(),
        );
        let wrong_keys: ArrayRef = Arc::new(
            DictionaryArray::<arrow_array::types::Int32Type>::try_new(
                arrow_array::Int32Array::from(vec![Some(0), None, Some(1)]),
                Arc::new(BinaryArray::from(vec![b"first".as_slice(), b"second"])),
            )
            .unwrap(),
        );
        let invalid = [
            (valid.clone().with_name("other"), shape.clone()),
            (valid.clone().with_metadata(HashMap::new()), shape.clone()),
            (valid.clone().with_metadata(bad_metadata), shape.clone()),
            (
                valid
                    .clone()
                    .with_data_type(wrong_values.data_type().clone()),
                wrong_values,
            ),
            (
                valid.clone().with_data_type(wrong_keys.data_type().clone()),
                wrong_keys,
            ),
        ];
        for (field, child) in invalid {
            let structs = StructArray::new(vec![Arc::new(field)].into(), vec![child], None);
            assert!(remainder_shape(&structs).is_none());
        }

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
        let original = StructArray::new(
            vec![Arc::new(Field::new("value", DataType::Int64, true))].into(),
            vec![payload.clone()],
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let shaped: ArrayRef = Arc::new(with_remainder_shape(&original, shape_dictionary()));
        let schema_metadata = HashMap::from([("schema".to_string(), "metadata".to_string())]);
        let schema = Arc::new(Schema::new_with_metadata(
            vec![json_field("json", shaped.data_type().clone())],
            schema_metadata,
        ));
        let batch = RecordBatch::try_new(schema.clone(), vec![shaped])?;

        let stripped = strip_remainder_shapes(batch)?;
        let array = stripped
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(remainder_shape(array).is_none());
        assert!(Arc::ptr_eq(array.column(0), &payload));
        assert_eq!(array.nulls(), original.nulls());
        assert_eq!(
            stripped.schema_ref().field(0).metadata(),
            schema.field(0).metadata()
        );
        assert_eq!(
            stripped.schema_ref().field(0).data_type(),
            original.data_type()
        );

        let clean = RecordBatch::try_new(
            Arc::new(Schema::new_with_metadata(
                vec![json_field("json", original.data_type().clone())],
                stripped.schema_ref().metadata().clone(),
            )),
            vec![Arc::new(original)],
        )?;
        assert!(stripped_remainder_shapes(&clean)?.is_none());
        Ok(())
    }

    #[test]
    fn test_strip_batch_schema_mismatch_returns_error() -> Result<(), ArrowError> {
        let shape = shape_dictionary();
        let marked = with_remainder_shape(&StructArray::new_empty_fields(3, None), shape.clone());
        let unmarked: ArrayRef = Arc::new(StructArray::new(
            vec![Arc::new(
                marked
                    .field(0)
                    .as_ref()
                    .clone()
                    .with_metadata(HashMap::new()),
            )]
            .into(),
            vec![shape],
            None,
        ));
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

    #[test]
    fn test_remainder_shape_bytes_counts_keys_and_values() {
        let payload: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let array = Arc::new(with_remainder_shape(
            &StructArray::new(
                vec![Arc::new(Field::new("value", DataType::Int64, true))].into(),
                vec![payload],
                None,
            ),
            shape_dictionary(),
        ));
        let schema = Arc::new(Schema::new(vec![json_field(
            "json",
            array.data_type().clone(),
        )]));
        let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
        // Two dictionary values of 5 and 6 bytes, 3 key slots, one null bitmap byte and
        // three offsets.
        assert_eq!(remainder_shape_bytes(&batch), 11 + 3 * 4 + 1 + 3 * 4);

        let without_shape = strip_remainder_shapes(batch).unwrap();
        assert_eq!(remainder_shape_bytes(&without_shape), 0);
    }

    fn shaped_json2_batch(keys: Vec<Option<u32>>, values: Vec<Option<&[u8]>>) -> RecordBatch {
        let payload: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50, 60]));
        let root = StructArray::new(
            vec![Arc::new(Field::new("a", DataType::Int64, true))].into(),
            vec![payload],
            None,
        );
        let shape: ArrayRef = Arc::new(
            DictionaryArray::<UInt32Type>::try_new(
                UInt32Array::from(keys),
                Arc::new(BinaryArray::from(values)),
            )
            .unwrap(),
        );
        let shaped: ArrayRef = Arc::new(with_remainder_shape(&root, shape));
        let schema = Arc::new(Schema::new(vec![json_field(
            "json",
            shaped.data_type().clone(),
        )]));
        RecordBatch::try_new(schema, vec![shaped]).unwrap()
    }

    fn shapes(batch: &RecordBatch) -> Vec<Option<Vec<u8>>> {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let shape = remainder_shape(array).unwrap();
        let values = shape
            .values()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        shape
            .keys()
            .iter()
            .map(|key| key.map(|key| values.value(key as usize).to_vec()))
            .collect()
    }

    #[test]
    fn test_remainder_shapes_follow_reorder_filter_and_concat() {
        let a = shaped_json2_batch(
            vec![Some(0), Some(1), Some(0), None, None, Some(2)],
            vec![Some(b"first"), Some(b"shared"), Some(b"unused")],
        );
        let b = shaped_json2_batch(
            vec![Some(0), Some(1), Some(0), None, Some(2), Some(0)],
            vec![Some(b"second"), Some(b"other"), Some(b"shared")],
        );
        let expected_a = [
            Some(b"first".to_vec()),
            Some(b"shared".to_vec()),
            Some(b"first".to_vec()),
            None,
            None,
            Some(b"unused".to_vec()),
        ];
        assert_eq!(shapes(&a), expected_a);
        let clean_a = strip_remainder_shapes(a.clone()).unwrap();
        assert!(stripped_remainder_shapes(&clean_a).unwrap().is_none());

        let indices = UInt32Array::from(vec![3, 1, 1, 5, 0]);
        let expected: Vec<_> = indices
            .values()
            .iter()
            .map(|&index| expected_a[index as usize].clone())
            .collect();
        let taken = arrow::compute::take_record_batch(&a, &indices).unwrap();
        assert_eq!(shapes(&taken), expected);
        let taken_clean = arrow::compute::take_record_batch(&clean_a, &indices).unwrap();
        assert_eq!(
            strip_remainder_shapes(taken).unwrap(),
            taken_clean,
            "reordered rows keep their shape next to the same payload"
        );

        let filter = arrow::array::BooleanArray::from(vec![
            Some(true),
            Some(false),
            Some(true),
            Some(true),
            None,
            Some(true),
        ]);
        let filtered = arrow::compute::filter_record_batch(&a, &filter).unwrap();
        assert_eq!(
            shapes(&filtered),
            vec![
                expected_a[0].clone(),
                expected_a[2].clone(),
                expected_a[3].clone(),
                expected_a[5].clone()
            ]
        );

        let sliced = a.slice(2, 3);
        assert_eq!(shapes(&sliced), expected_a[2..5].to_vec());
        assert_eq!(
            strip_remainder_shapes(sliced).unwrap(),
            clean_a.slice(2, 3),
            "a sliced carry column strips back to the same rows"
        );
        let empty = a.slice(0, 0);
        assert_eq!(shapes(&empty), Vec::<Option<Vec<u8>>>::new());

        let combined =
            arrow::compute::concat_batches(&a.schema(), &[a.slice(0, 0), a.clone(), b]).unwrap();
        let mut all = expected_a.to_vec();
        all.extend([
            Some(b"second".to_vec()),
            Some(b"other".to_vec()),
            Some(b"second".to_vec()),
            None,
            Some(b"shared".to_vec()),
            Some(b"second".to_vec()),
        ]);
        assert_eq!(shapes(&combined), all);
        assert_eq!(
            strip_remainder_shapes(combined)
                .unwrap()
                .schema_ref()
                .field(0),
            clean_a.schema_ref().field(0)
        );
        assert_eq!(remainder_shape_bytes(&a), 17 + 6 * 4 + 1 + 4 * 4);
    }

    #[test]
    fn test_legacy_json2_field_is_not_stripped() {
        let original = StructArray::new_empty_fields(2, None);
        let metadata = HashMap::from([
            (
                EXTENSION_TYPE_NAME_KEY.to_string(),
                "greptime.json".to_string(),
            ),
            (
                EXTENSION_TYPE_METADATA_KEY.to_string(),
                r#"{"json_settings":{}}"#.to_string(),
            ),
        ]);
        let field = Field::new("json", original.data_type().clone(), true).with_metadata(metadata);
        let schema = Arc::new(Schema::new(vec![field.clone()]));
        assert!(Arc::ptr_eq(&schema, &strip_remainder_shape_schema(&schema)));
    }

    #[test]
    fn test_strip_all_trailing_remainder_shapes() -> Result<(), ArrowError> {
        let payload: ArrayRef = Arc::new(Int64Array::from(vec![Some(7), None, Some(9)]));
        let root = StructArray::new(
            vec![Arc::new(Field::new("value", DataType::Int64, true))].into(),
            vec![payload.clone()],
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let first = shape_dictionary();
        let second: ArrayRef = Arc::new(
            DictionaryArray::<UInt32Type>::try_new(
                UInt32Array::from(vec![Some(1), None, Some(0)]),
                Arc::new(BinaryArray::from(vec![b"third".as_slice(), b"fourth"])),
            )
            .unwrap(),
        );
        let shaped = with_remainder_shape(&with_remainder_shape(&root, first), second);
        assert_eq!(shaped.num_columns(), 3);
        let schema_metadata = HashMap::from([("schema".to_string(), "metadata".to_string())]);
        let schema = Arc::new(Schema::new_with_metadata(
            vec![json_field("json", shaped.data_type().clone())],
            schema_metadata.clone(),
        ));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(shaped)])?;
        assert_eq!(
            shapes(&batch),
            vec![Some(b"fourth".to_vec()), None, Some(b"third".to_vec())]
        );

        let clean_schema = strip_remainder_shape_schema(&schema);
        let root_type = root.data_type().clone();
        assert_eq!(clean_schema.field(0).data_type(), &root_type);
        assert_eq!(clean_schema.metadata(), &schema_metadata);
        assert!(Arc::ptr_eq(
            &clean_schema,
            &strip_remainder_shape_schema(&clean_schema)
        ));

        let stripped = strip_remainder_shapes(batch.clone())?;
        assert_eq!(stripped.schema_ref().field(0).data_type(), &root_type);
        let array = stripped
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(array.num_columns(), 1);
        assert!(Arc::ptr_eq(array.column(0), &payload));
        assert_eq!(array.nulls(), root.nulls());
        assert!(stripped_remainder_shapes(&stripped)?.is_none());

        let expected = RecordBatch::try_new(
            Arc::new(Schema::new_with_metadata(
                vec![json_field("json", root_type)],
                schema_metadata,
            )),
            vec![Arc::new(root.clone())],
        )?;
        assert_eq!(stripped, expected);
        Ok(())
    }

    #[test]
    fn test_strip_keeps_unmarked_same_name_field() -> Result<(), ArrowError> {
        let payload: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let user: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("c")]));
        let values = StructArray::new(
            vec![
                Arc::new(Field::new("value", DataType::Int64, true)),
                Arc::new(Field::new(REMAINDER_SHAPE_FIELD_NAME, DataType::Utf8, true)),
            ]
            .into(),
            vec![payload.clone(), user.clone()],
            None,
        );
        let shaped = with_remainder_shape(&values, shape_dictionary());
        let schema = Arc::new(Schema::new(vec![json_field(
            "json",
            shaped.data_type().clone(),
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(shaped)])?;

        let stripped = strip_remainder_shapes(batch)?;
        assert_eq!(
            stripped.schema_ref().field(0).data_type(),
            values.data_type()
        );
        let array = stripped
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(array.num_columns(), 2);
        assert!(remainder_shape(array).is_none());
        assert!(!is_remainder_shape_field(array.field(1)));
        assert!(Arc::ptr_eq(array.column(0), &payload));
        assert!(Arc::ptr_eq(array.column(1), &user));
        assert_eq!(
            array
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "a"
        );

        // A trailing unmarked user field with the reserved name is data, not an internal shape.
        let schema = Arc::new(Schema::new(vec![json_field(
            "json",
            values.data_type().clone(),
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)])?;
        assert!(Arc::ptr_eq(&schema, &strip_remainder_shape_schema(&schema)));
        assert!(stripped_remainder_shapes(&batch)?.is_none());
        Ok(())
    }

    #[test]
    fn test_strip_rejects_unmarked_columns_for_schema_shapes() -> Result<(), ArrowError> {
        let payload: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let first = shape_dictionary();
        let second: ArrayRef = Arc::new(
            DictionaryArray::<UInt32Type>::try_new(
                UInt32Array::from(vec![Some(1), None, Some(0)]),
                Arc::new(BinaryArray::from(vec![b"third".as_slice(), b"fourth"])),
            )
            .unwrap(),
        );
        let value_field = Arc::new(Field::new("value", DataType::Int64, true));
        let shaped = with_remainder_shape(
            &StructArray::new(
                vec![value_field.clone()].into(),
                vec![payload.clone()],
                None,
            ),
            first.clone(),
        );
        let shaped = with_remainder_shape(&shaped, second.clone());
        // Same names and types as the schema shapes, but the array's children are user fields
        // without the internal marker, so stripping them would silently drop data.
        let user_first = Arc::new(
            shaped
                .field(1)
                .as_ref()
                .clone()
                .with_metadata(HashMap::new()),
        );
        let user_second = Arc::new(
            shaped
                .field(2)
                .as_ref()
                .clone()
                .with_metadata(HashMap::new()),
        );
        let array = StructArray::new(
            vec![value_field, user_first, user_second].into(),
            vec![payload, first, second],
            None,
        );
        let schema = Arc::new(Schema::new(vec![json_field(
            "json",
            shaped.data_type().clone(),
        )]));
        let batch = RecordBatch::try_new_with_options(
            schema,
            vec![Arc::new(array)],
            &RecordBatchOptions::new().with_match_field_names(false),
        )?;
        assert!(matches!(
            stripped_remainder_shapes(&batch),
            Err(ArrowError::InvalidArgumentError(_))
        ));
        Ok(())
    }
}
