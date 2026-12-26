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
use parquet_variant::{ObjectFieldBuilder, Variant, VariantBuilderExt, VariantDecimal16};
#[cfg(test)]
use parquet_variant_compute::VariantArrayBuilder;
use parquet_variant_compute::{VariantArray, VariantType};
use parquet_variant_json::VariantToJson;
use snafu::ResultExt;

use crate::error::{ArrowComputeSnafu, Result};
use crate::json::value::{JsonNumber, JsonVariant, JsonVariantRef, decode_json_variant};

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
    use std::cell::RefCell;
    use std::rc::Rc;

    use arrow::buffer::NullBuffer;
    use arrow_array::builder::BinaryViewBuilder;
    use arrow_array::{Array, BinaryViewArray, StructArray};
    use parquet_variant::{
        BuilderSpecificState, ListBuilder, MetadataBuilder, ObjectBuilder, ParentState,
        ValueBuilder, VariantMetadata, WritableMetadataBuilder,
    };
    use parquet_variant_compute::VariantValueArrayBuilder;
    use serde_json::json;

    use super::*;

    #[derive(Debug)]
    struct ProbeMetadataBuilder {
        inner: WritableMetadataBuilder,
        registrations: Rc<RefCell<Vec<(String, u32)>>>,
    }

    impl MetadataBuilder for ProbeMetadataBuilder {
        fn try_upsert_field_name(
            &mut self,
            field_name: &str,
        ) -> std::result::Result<u32, ArrowError> {
            let id = MetadataBuilder::try_upsert_field_name(&mut self.inner, field_name)?;
            self.registrations
                .borrow_mut()
                .push((field_name.to_string(), id));
            Ok(id)
        }

        fn field_name(&self, field_id: usize) -> &str {
            MetadataBuilder::field_name(&self.inner, field_id)
        }

        fn num_field_names(&self) -> usize {
            MetadataBuilder::num_field_names(&self.inner)
        }

        fn truncate_field_names(&mut self, new_size: usize) {
            MetadataBuilder::truncate_field_names(&mut self.inner, new_size);
        }

        fn finish(&mut self) -> usize {
            MetadataBuilder::finish(&mut self.inner)
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    enum ProbeShape {
        Null,
        Bool,
        Int,
        LargeUnsigned,
        Float,
        String,
        Array(Vec<ProbeShape>),
        Object(Vec<(u32, ProbeShape)>),
    }

    fn probe_scalar_shape(value: &serde_json::Value) -> ProbeShape {
        match value {
            serde_json::Value::Null => ProbeShape::Null,
            serde_json::Value::Bool(_) => ProbeShape::Bool,
            serde_json::Value::Number(n) if n.as_i64().is_some() => ProbeShape::Int,
            serde_json::Value::Number(n) if n.as_u64().is_some() => ProbeShape::LargeUnsigned,
            serde_json::Value::Number(_) => ProbeShape::Float,
            serde_json::Value::String(_) => ProbeShape::String,
            _ => unreachable!(),
        }
    }

    fn append_probe_object<S: BuilderSpecificState>(
        mut object: ObjectBuilder<'_, S>,
        fields: &serde_json::Map<String, serde_json::Value>,
        registrations: &RefCell<Vec<(String, u32)>>,
    ) -> std::result::Result<ProbeShape, ArrowError> {
        let mut shape = Vec::with_capacity(fields.len());
        for (name, value) in fields {
            let registration_index = registrations.borrow().len();
            let field_shape = append_probe_value(
                &mut ObjectFieldBuilder::new(name, &mut object),
                value,
                registrations,
            )?;
            let registrations = registrations.borrow();
            let (registered_name, id) = &registrations[registration_index];
            assert_eq!(registered_name, name);
            shape.push((*id, field_shape));
        }
        object.finish();
        Ok(ProbeShape::Object(shape))
    }

    fn append_probe_list<S: BuilderSpecificState>(
        mut list: ListBuilder<'_, S>,
        values: &[serde_json::Value],
        registrations: &RefCell<Vec<(String, u32)>>,
    ) -> std::result::Result<ProbeShape, ArrowError> {
        let mut shape = Vec::with_capacity(values.len());
        for value in values {
            shape.push(append_probe_value(&mut list, value, registrations)?);
        }
        list.finish();
        Ok(ProbeShape::Array(shape))
    }

    fn append_probe_value(
        builder: &mut impl VariantBuilderExt,
        value: &serde_json::Value,
        registrations: &RefCell<Vec<(String, u32)>>,
    ) -> std::result::Result<ProbeShape, ArrowError> {
        match value {
            serde_json::Value::Object(fields) => {
                append_probe_object(builder.try_new_object()?, fields, registrations)
            }
            serde_json::Value::Array(values) => {
                append_probe_list(builder.try_new_list()?, values, registrations)
            }
            _ => {
                append_json_value(builder, value)?;
                Ok(probe_scalar_shape(value))
            }
        }
    }

    fn append_probe_row<S: BuilderSpecificState>(
        state: ParentState<'_, S>,
        value: &serde_json::Value,
        registrations: &RefCell<Vec<(String, u32)>>,
    ) -> std::result::Result<ProbeShape, ArrowError> {
        match value {
            serde_json::Value::Object(fields) => {
                append_probe_object(ObjectBuilder::new(state, false), fields, registrations)
            }
            serde_json::Value::Array(values) => {
                append_probe_list(ListBuilder::new(state, false), values, registrations)
            }
            _ => {
                let mut builder = parquet_variant::VariantBuilder::new();
                append_json_value(&mut builder, value)?;
                let (metadata, bytes) = builder.finish();
                ValueBuilder::append_variant(state, Variant::try_new(&metadata, &bytes)?);
                Ok(probe_scalar_shape(value))
            }
        }
    }

    #[test]
    fn test_json2_metadata_id_probe() {
        let values = vec![
            Some(json!({"a": 1, "b": 2})),
            Some(json!({"b": 3})),
            Some(json!({"a": [{"b": 1}, {"b": true}], "b": 2})),
            Some(json!({"a": {"b": [1, true]}, "b": 3})),
            Some(json!({"a": [{"b": 4}, {"b": false}], "b": 5})),
            Some(json!([{"a": {"b": 1}}, {"a": {"b": 2}}, [{"a": false}], null])),
            Some(json!({"a": 4})),
            None,
            Some(json!(null)),
            Some(json!(42)),
            Some(json!("\u{503c}")),
            Some(json!(u64::MAX)),
            Some(json!(1.5)),
            Some(json!({"empty_array": [], "empty_object": {}})),
        ];

        let baseline = json_values_to_variant(&values).unwrap();
        let baseline = VariantArray::try_new(baseline.as_ref()).unwrap();
        let baseline_metadata = baseline
            .metadata_column()
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();
        let baseline_values = baseline
            .value_column()
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();

        let registrations = Rc::new(RefCell::new(Vec::new()));
        let mut metadata = ProbeMetadataBuilder {
            inner: WritableMetadataBuilder::default(),
            registrations: Rc::clone(&registrations),
        };
        let mut value_builder = VariantValueArrayBuilder::new(values.len());
        let mut metadata_offsets = Vec::new();
        let mut recorded = Vec::new();
        let mut shapes = Vec::new();

        for value in &values {
            registrations.borrow_mut().clear();
            let shape = if let Some(value) = value {
                let state = value_builder.parent_state(&mut metadata);
                let shape = append_probe_row(state, value, &registrations).unwrap();
                metadata.finish();
                assert_eq!(metadata.num_field_names(), 0);
                Some(shape)
            } else {
                value_builder.append_null();
                None
            };
            metadata_offsets.push(metadata.inner.offset());
            recorded.push(registrations.borrow().clone());
            shapes.push(shape);
        }

        let value_array = value_builder.build().unwrap();
        let metadata_bytes = metadata.inner.into_inner();
        let mut start = 0;
        let mut metadata_rows = Vec::new();
        for (index, end) in metadata_offsets.into_iter().enumerate() {
            let metadata_row = &metadata_bytes[start..end];
            metadata_rows.push(metadata_row);
            assert_eq!(metadata_row, baseline_metadata.value(index));
            if values[index].is_some() {
                assert_eq!(value_array.value(index), baseline_values.value(index));
                let dictionary = VariantMetadata::try_new(metadata_row).unwrap();
                for (name, id) in &recorded[index] {
                    assert_eq!(dictionary.get(*id as usize).unwrap(), name.as_str());
                }
            } else {
                assert!(baseline.is_null(index));
                assert!(value_array.is_null(index));
            }
            start = end;
        }

        assert_eq!(recorded[0], [("a".to_string(), 0), ("b".to_string(), 1)]);
        assert_eq!(recorded[1], [("b".to_string(), 0)]);
        assert_eq!(
            recorded[2],
            [
                ("a".to_string(), 0),
                ("b".to_string(), 1),
                ("b".to_string(), 1),
                ("b".to_string(), 1),
            ]
        );
        assert_eq!(
            recorded[5],
            [
                ("a".to_string(), 0),
                ("b".to_string(), 1),
                ("a".to_string(), 0),
                ("b".to_string(), 1),
                ("a".to_string(), 0),
            ]
        );
        assert_eq!(
            shapes[2],
            Some(ProbeShape::Object(vec![
                (
                    0,
                    ProbeShape::Array(vec![
                        ProbeShape::Object(vec![(1, ProbeShape::Int)]),
                        ProbeShape::Object(vec![(1, ProbeShape::Bool)]),
                    ]),
                ),
                (1, ProbeShape::Int),
            ]))
        );

        assert_eq!(metadata_rows[0], metadata_rows[2]);
        assert_eq!(metadata_rows[2], metadata_rows[3]);
        assert_ne!(shapes[0], shapes[2]);
        assert_ne!(shapes[2], shapes[3]);
        assert_eq!(
            (metadata_rows[2], &shapes[2]),
            (metadata_rows[4], &shapes[4])
        );
        assert_ne!(value_array.value(2), value_array.value(4));
        assert_eq!(shapes[1], shapes[6]);
        assert_ne!(
            (metadata_rows[1], &shapes[1]),
            (metadata_rows[6], &shapes[6])
        );

        let metadata_array = BinaryViewArray::from(metadata_rows);
        let mut unshredded_values = BinaryViewBuilder::with_capacity(values.len());
        for (index, value) in values.iter().enumerate() {
            if value.is_some() {
                unshredded_values.append_value(value_array.value(index));
            } else {
                unshredded_values.append_value([]);
            }
        }
        let assembled = StructArray::try_new(
            baseline.inner().fields().clone(),
            vec![
                Arc::new(metadata_array),
                Arc::new(unshredded_values.finish()),
            ],
            Some(NullBuffer::from(
                values.iter().map(Option::is_some).collect::<Vec<_>>(),
            )),
        )
        .unwrap();
        assert_eq!(&assembled, baseline.inner());
        let assembled: ArrayRef = Arc::new(assembled);
        assert_eq!(variant_to_json_values(&assembled).unwrap(), values);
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
}
