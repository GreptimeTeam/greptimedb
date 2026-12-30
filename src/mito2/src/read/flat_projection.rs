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

//! Utilities for projection on flat format.

use std::sync::Arc;

use api::v1::SemanticType;
use common_recordbatch::error::{ArrowComputeSnafu, NewDfRecordBatchSnafu};
use common_recordbatch::recordbatch::ensure_column_type;
use common_recordbatch::{DfRecordBatch, RecordBatch};
use datatypes::arrow::array::{Array, AsArray};
use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field};
use datatypes::extension::json::is_json2_extension_type;
use datatypes::prelude::{ConcreteDataType, DataType};
use datatypes::schema::{
    ColumnSchema, STRING_DICTIONARY_TYPE, Schema, SchemaRef, replace_single_json_leaf,
    set_arrow_field_type,
};
use datatypes::types::json_type::JsonNativeType;
use datatypes::value::Value;
use datatypes::vectors::json::json2_physical_data_type;
use snafu::{OptionExt, ResultExt};
use store_api::metadata::{RegionMetadata, RegionMetadataRef};
use store_api::storage::ColumnId;

use crate::cache::CacheStrategy;
use crate::error::{InvalidRequestSnafu, Result};
use crate::read::projection::{read_column_ids_from_projection, repeated_vector_with_cache};
use crate::read::read_columns::{JsonReadTarget, JsonTargetTypes, ReadColumns};
use crate::sst::parquet::Json2RewriteTargets;
use crate::sst::parquet::flat_format::sst_column_id_indices;
use crate::sst::parquet::format::FormatProjection;
use crate::sst::parquet::json_align;
use crate::sst::{
    FlatSchemaOptions, internal_fields, tag_maybe_to_dictionary_field, to_flat_sst_arrow_schema,
    with_field_id,
};

/// Handles projection and converts batches in flat format with correct schema.
///
/// This mapper support duplicate and unsorted projection indices.
/// The output schema is determined by the projection indices.
/// Input indices address the compatible merge schema, not physical Parquet
/// columns or temporary predicate projections. Sparse compaction uses
/// `input_arrow_schema(true)` without expanded tags and bypasses query output
/// conversion. Sparse compaction retains encoded keys through filtering and
/// passes batches directly to compatibility; predicate tags stay temporary.
pub struct FlatProjectionMapper {
    /// Metadata of the region.
    metadata: RegionMetadataRef,
    /// Schema for converted [RecordBatch] to return.
    output_schema: SchemaRef,
    /// The columns to read from memtables and SSTs.
    /// The mapper won't deduplicate the column ids.
    ///
    /// Note that this doesn't contain the `__table_id` and `__tsid`.
    read_cols: ReadColumns,
    /// Ids and DataTypes of columns of the expected batch.
    /// We can use this to check if the batch is compatible with the expected schema.
    ///
    /// It doesn't contain internal columns but always contains the time index column.
    batch_schema: Vec<(ColumnId, ConcreteDataType)>,
    /// `true` If the original projection is empty.
    is_empty_projection: bool,
    /// The index in flat format [RecordBatch] for each column in the output [RecordBatch].
    batch_indices: Vec<usize>,
    /// Precomputed Arrow schema for input batches.
    input_arrow_schema: datatypes::arrow::datatypes::SchemaRef,
}

impl FlatProjectionMapper {
    /// Returns a new mapper with projection.
    /// If `projection` is empty, it outputs [RecordBatch] without any column but only a row count.
    /// `SELECT COUNT(*) FROM table` is an example that uses an empty projection. DataFusion accepts
    /// empty `RecordBatch` and only use its row count in this query.
    pub fn new(
        metadata: &RegionMetadataRef,
        projection: impl IntoIterator<Item = usize>,
    ) -> Result<Self> {
        let projection: Vec<_> = projection.into_iter().collect();
        let read_column_ids = read_column_ids_from_projection(metadata, &projection)?;
        let read_cols = ReadColumns::new(read_column_ids);
        Self::new_with_read_columns(metadata, projection, read_cols)
    }

    /// Returns a new mapper with output projection and explicit read columns.
    pub fn new_with_read_columns(
        metadata: &RegionMetadataRef,
        projection: Vec<usize>,
        read_cols: ReadColumns,
    ) -> Result<Self> {
        Self::new_with_json2_rewrite_targets(
            metadata,
            projection,
            read_cols,
            &Json2RewriteTargets::default(),
        )
    }

    /// Returns a mapper for a compaction read with fixed JSON2 output layouts.
    pub(crate) fn new_with_json2_rewrite_targets(
        metadata: &RegionMetadataRef,
        projection: Vec<usize>,
        read_cols: ReadColumns,
        json2_rewrite_targets: &Json2RewriteTargets,
    ) -> Result<Self> {
        // If the original projection is empty.
        let is_empty_projection = projection.is_empty();

        // Output column schemas for the projection.
        let mut col_schemas = Vec::with_capacity(projection.len());
        // Column ids of the output projection without deduplication.
        let mut output_col_ids = Vec::with_capacity(projection.len());
        for idx in &projection {
            let col = metadata
                .column_metadatas
                .get(*idx)
                .with_context(|| InvalidRequestSnafu {
                    region_id: metadata.region_id,
                    reason: format!("projection index {} is out of bound", idx),
                })?;
            output_col_ids.push(col.column_id);

            let mut schema = col.column_schema.clone();
            if let Some(target) = read_cols.json_target_types().get(&col.column_id) {
                if matches!(target, JsonReadTarget::ObjectKeys(_)) {
                    // The result is a query struct, not the original JSON2 extension.
                    schema =
                        ColumnSchema::new(&schema.name, target.output_type(), schema.is_nullable());
                } else {
                    schema.data_type = target.output_type();
                }
            }
            col_schemas.push(schema);
        }

        // Creates a map to lookup index.
        let id_to_index = sst_column_id_indices(metadata);

        // TODO(yingwen): Support different flat schema options.
        let format_projection = FormatProjection::compute_format_projection(
            metadata,
            &id_to_index,
            // All columns with internal columns.
            metadata.column_metadatas.len() + 3,
            read_cols.clone(),
        );
        let batch_schema =
            flat_projected_columns(metadata, &format_projection, read_cols.json_target_types());

        let input_arrow_schema = compute_input_arrow_schema(
            metadata,
            &batch_schema,
            json2_rewrite_targets,
            read_cols.json_target_types(),
        );

        // If projection is empty, we don't output any column.
        let output_schema = if is_empty_projection {
            Arc::new(Schema::new(vec![]))
        } else {
            // Safety: Columns come from existing schema.
            Arc::new(Schema::new(col_schemas))
        };

        let batch_indices = if is_empty_projection {
            vec![]
        } else {
            output_col_ids
                .iter()
                .map(|id| {
                    // Safety: The map is computed from the read projection.
                    format_projection
                        .column_id_to_projected_index
                        .get(id)
                        .copied()
                        .with_context(|| {
                            let name = metadata
                                .column_by_id(*id)
                                .map(|column| column.column_schema.name.clone())
                                .unwrap_or_else(|| id.to_string());
                            InvalidRequestSnafu {
                                region_id: metadata.region_id,
                                reason: format!(
                                    "output column {} is missing in read projection",
                                    name
                                ),
                            }
                        })
                })
                .collect::<Result<Vec<_>>>()?
        };

        Ok(FlatProjectionMapper {
            metadata: metadata.clone(),
            output_schema,
            read_cols,
            batch_schema,
            is_empty_projection,
            batch_indices,
            input_arrow_schema,
        })
    }

    /// Returns a new mapper without projection.
    pub fn all(metadata: &RegionMetadataRef) -> Result<Self> {
        FlatProjectionMapper::new(metadata, 0..metadata.column_metadatas.len())
    }

    /// Keeps projected string primary-key columns in their flat-format dictionary encoding.
    pub(crate) fn with_pk_dictionary_encoding(mut self) -> Self {
        let mut changed = false;
        let columns = self
            .output_schema
            .column_schemas()
            .iter()
            .map(|column| {
                let mut column = column.clone();
                if column.data_type == ConcreteDataType::string_datatype()
                    && self
                        .metadata
                        .column_by_name(&column.name)
                        .is_some_and(|metadata| metadata.semantic_type == SemanticType::Tag)
                {
                    changed = true;
                    column.data_type = ConcreteDataType::dictionary_datatype(
                        ConcreteDataType::uint32_datatype(),
                        column.data_type.clone(),
                    );
                }
                column
            })
            .collect();
        if changed {
            self.output_schema = Arc::new(Schema::new_with_version(
                columns,
                self.output_schema.version(),
            ));
        }
        self
    }

    pub(crate) fn try_apply_physical_type(&mut self, name: &str, ty: &ArrowDataType) -> Option<()> {
        let column = self.metadata.column_by_name(name)?;
        if column.semantic_type != SemanticType::Field {
            return None;
        }
        let id = column.column_id;
        let field = self
            .output_schema
            .arrow_schema()
            .field_with_name(name)
            .ok()?;
        let expected = match self.read_cols.json_target_type(id) {
            Some(JsonNativeType::Object(_)) => replace_single_json_leaf(
                field.data_type(),
                &ArrowDataType::Utf8View,
                &STRING_DICTIONARY_TYPE,
            )?,
            None if field.data_type() == &ArrowDataType::Utf8 => STRING_DICTIONARY_TYPE.clone(),
            _ => return None,
        };
        if ty != &expected {
            return None;
        }
        let mut input = self.input_arrow_schema.clone();
        set_arrow_field_type(Arc::make_mut(&mut input), name, ty)?;
        Arc::make_mut(&mut self.output_schema).set_arrow_field_type(name, ty)?;
        Arc::make_mut(&mut self.read_cols.physical_field_overrides)
            .insert(id, input.fields().find(name)?.1.clone());
        self.input_arrow_schema = input;
        Some(())
    }

    /// Returns the metadata that created the mapper.
    pub(crate) fn metadata(&self) -> &RegionMetadataRef {
        &self.metadata
    }
    /// Returns projected columns that we need to read from memtables and SSTs.
    pub(crate) fn read_columns(&self) -> &ReadColumns {
        &self.read_cols
    }

    /// Returns the field column start index in output batch.
    pub(crate) fn field_column_start(&self) -> usize {
        for (idx, column_id) in self
            .batch_schema
            .iter()
            .map(|(column_id, _)| column_id)
            .enumerate()
        {
            // Safety: We get the column id from the metadata in new().
            if self
                .metadata
                .column_by_id(*column_id)
                .unwrap()
                .semantic_type
                == SemanticType::Field
            {
                return idx;
            }
        }

        self.batch_schema.len()
    }

    /// Returns ids of columns of the batch that the mapper expects to convert.
    pub(crate) fn batch_schema(&self) -> &[(ColumnId, ConcreteDataType)] {
        &self.batch_schema
    }

    /// Returns the input arrow schema from sources.
    ///
    /// The merge reader can use this schema.
    pub(crate) fn input_arrow_schema(
        &self,
        compaction: bool,
    ) -> datatypes::arrow::datatypes::SchemaRef {
        if !compaction {
            self.input_arrow_schema.clone()
        } else {
            // For compaction, we need to build a different schema from encoding.
            let mut options = FlatSchemaOptions::from_encoding(self.metadata.primary_key_encoding);
            options.concretized_json_types = self
                .input_arrow_schema
                .fields()
                .iter()
                .filter(|&field| is_json2_extension_type(field))
                .map(|field| (field.name().clone(), field.data_type().clone()))
                .collect();
            to_flat_sst_arrow_schema(&self.metadata, &options)
        }
    }

    /// Returns the schema of converted [RecordBatch].
    /// This is the schema that the stream will output. This schema may contain
    /// less columns than [FlatProjectionMapper::column_ids()].
    pub(crate) fn output_schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    /// Converts a flat format [RecordBatch] to a normal [RecordBatch].
    ///
    /// The batch must match the `projection` using to build the mapper.
    /// JSON2 columns must already match query types before merge and deduplication.
    pub(crate) fn convert(
        &self,
        batch: &datatypes::arrow::record_batch::RecordBatch,
        cache_strategy: &CacheStrategy,
    ) -> common_recordbatch::error::Result<RecordBatch> {
        if self.is_empty_projection {
            return RecordBatch::new_with_count(self.output_schema.clone(), batch.num_rows());
        }
        // Construct output record batch directly from Arrow arrays to avoid
        // Arrow -> Vector -> Arrow roundtrips in the hot path.
        let output_schema = self.output_schema.arrow_schema();
        let mut arrays = Vec::with_capacity(self.output_schema.num_columns());
        for (output_idx, index) in self.batch_indices.iter().enumerate() {
            let field = &output_schema.fields()[output_idx];
            let mut array = batch.column(*index).clone();
            if matches!(field.data_type(), ArrowDataType::Dictionary(_, _))
                && let Some(dictionary) = array.as_any_dictionary_opt()
                && dictionary.values().len() > dictionary.len()
            {
                // Small scan slices must not retain an entire SST's tag dictionary in merges.
                array = arrow_select::dictionary::garbage_collect_any_dictionary(dictionary)
                    .context(ArrowComputeSnafu)?;
            }
            // Cast dictionary values to the target type.
            if let ArrowDataType::Dictionary(_key_type, value_type) = array.data_type()
                && !matches!(field.data_type(), ArrowDataType::Dictionary(_, _))
            {
                // When a string dictionary column contains only a single value, reuse a cached
                // repeated vector to avoid repeatedly expanding the dictionary.
                if let Some(dict_array) = single_value_string_dictionary(
                    &array,
                    &self.output_schema.column_schemas()[output_idx].data_type,
                    value_type.as_ref(),
                ) {
                    let dict_values = dict_array.values();
                    let value = if dict_values.is_null(0) {
                        Value::Null
                    } else {
                        Value::from(datatypes::arrow_array::string_array_value(dict_values, 0))
                    };

                    let repeated = repeated_vector_with_cache(
                        &self.output_schema.column_schemas()[output_idx].data_type,
                        &value,
                        batch.num_rows(),
                        cache_strategy,
                    )?;
                    array = repeated.to_arrow_array();
                } else {
                    let casted = datatypes::arrow::compute::cast(&array, value_type)
                        .context(ArrowComputeSnafu)?;
                    array = casted;
                }
            }

            ensure_column_type(field, array.data_type())?;
            arrays.push(array);
        }

        let df_record_batch =
            DfRecordBatch::try_new(output_schema.clone(), arrays).context(NewDfRecordBatchSnafu)?;
        Ok(RecordBatch::from_df_record_batch(
            self.output_schema.clone(),
            df_record_batch,
        ))
    }
}

fn single_value_string_dictionary<'a>(
    array: &'a Arc<dyn Array>,
    output_type: &ConcreteDataType,
    value_type: &ArrowDataType,
) -> Option<&'a datatypes::arrow::array::DictionaryArray<datatypes::arrow::datatypes::UInt32Type>> {
    if !matches!(
        value_type,
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View
    ) || !output_type.is_string()
    {
        return None;
    }

    let dict_array = array
        .as_any()
        .downcast_ref::<datatypes::arrow::array::DictionaryArray<
            datatypes::arrow::datatypes::UInt32Type,
        >>()?;

    (dict_array.values().len() == 1 && dict_array.null_count() == 0).then_some(dict_array)
}

/// Returns ids and datatypes of columns after applying the projection and JSON2 target types.
///
/// It adds the time index column if it doesn't present in the projection.
pub(crate) fn flat_projected_columns(
    metadata: &RegionMetadata,
    format_projection: &FormatProjection,
    json_target_types: &JsonTargetTypes,
) -> Vec<(ColumnId, ConcreteDataType)> {
    let time_index = metadata.time_index_column();
    let num_columns = if format_projection
        .column_id_to_projected_index
        .contains_key(&time_index.column_id)
    {
        format_projection.column_id_to_projected_index.len()
    } else {
        format_projection.column_id_to_projected_index.len() + 1
    };
    let mut schema = vec![None; num_columns];
    for (column_id, index) in &format_projection.column_id_to_projected_index {
        let data_type = if let Some(json_type) = json_target_types.get(column_id) {
            json_type.output_type()
        } else {
            // Safety: FormatProjection ensures the id is valid.
            metadata
                .column_by_id(*column_id)
                .unwrap()
                .column_schema
                .data_type
                .clone()
        };
        schema[*index] = Some((*column_id, data_type));
    }
    if num_columns != format_projection.column_id_to_projected_index.len() {
        schema[num_columns - 1] = Some((
            time_index.column_id,
            time_index.column_schema.data_type.clone(),
        ));
    }

    // Safety: FormatProjection ensures all indices can be unwrapped.
    schema.into_iter().map(|id_type| id_type.unwrap()).collect()
}

/// Computes the Arrow schema for input batches.
///
/// # Panics
/// Panics if it can't find the column by the column id in the batch_schema.
pub(crate) fn compute_input_arrow_schema(
    metadata: &RegionMetadata,
    batch_schema: &[(ColumnId, ConcreteDataType)],
    json2_rewrite_targets: &Json2RewriteTargets,
    targets: &JsonTargetTypes,
) -> datatypes::arrow::datatypes::SchemaRef {
    let mut new_fields = Vec::with_capacity(batch_schema.len() + 3);
    for (column_id, data_type) in batch_schema {
        let data_type = json2_rewrite_targets
            .get(column_id)
            .map(|x| {
                let target = json2_physical_data_type(&x.target_layout);
                if x.capture_shape {
                    json_align::shaped_layout(target)
                } else {
                    target
                }
            })
            .unwrap_or_else(|| data_type.as_arrow_type());

        let column_metadata = metadata.column_by_id(*column_id).unwrap();
        let field = Field::new(
            &column_metadata.column_schema.name,
            data_type,
            column_metadata.column_schema.is_nullable(),
        )
        .with_metadata(column_metadata.column_schema.metadata().clone());
        let mut field = with_field_id(field, *column_id);
        if let Some(target) = targets.get(column_id) {
            target.mark_projection(&mut field);
        }
        if column_metadata.semantic_type == SemanticType::Tag {
            new_fields.push(tag_maybe_to_dictionary_field(
                &column_metadata.column_schema.data_type,
                &Arc::new(field),
            ));
        } else {
            new_fields.push(Arc::new(field));
        }
    }
    new_fields.extend_from_slice(&internal_fields());

    Arc::new(datatypes::arrow::datatypes::Schema::new(new_fields))
}

#[cfg(test)]
mod tests {
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use datatypes::arrow::array::{StringArray, TimestampMillisecondArray};
    use datatypes::schema::ColumnSchema;
    use datatypes::vectors::Helper;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::RegionId;

    use std::collections::BTreeMap;

    use super::*;
    use crate::sst::parquet::Json2TargetLayout;
    use crate::sst::parquet::json_align::shaped_layout;
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::types::json_type::JsonNativeType;

    #[test]
    fn test_json2_root_hint_uses_output_type_before_merge()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "j",
                    ConcreteDataType::json2(JsonNativeType::object()),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            });
        let metadata = Arc::new(builder.build()?);
        let read_cols = ReadColumns::new([0, 1])
            .with_json_target_types([(0, JsonNativeType::String)].into_iter().collect());
        let mapper = FlatProjectionMapper::new_with_read_columns(&metadata, vec![0, 1], read_cols)?;
        let input = mapper.input_arrow_schema(false);
        assert_eq!(
            &ArrowDataType::Binary,
            input.field_with_name("j")?.data_type()
        );
        assert_eq!(
            mapper
                .output_schema()
                .arrow_schema()
                .field_with_name("j")?
                .data_type(),
            input.field_with_name("j")?.data_type(),
        );
        Ok(())
    }

    #[test]
    fn test_json2_rewrite_target_shapes_the_input_schema()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let logical_settings = JsonSettings::default();
        let target_layout = JsonSettings::try_new(vec![], Some(0))?;
        let extension =
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(logical_settings.clone())));
        let mut column =
            ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
        column.with_extension_type(&extension);

        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: column,
                semantic_type: SemanticType::Field,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            });
        let metadata = Arc::new(builder.build()?);

        let targets = |capture_shape| {
            let targets: Json2RewriteTargets = Arc::new(BTreeMap::from([(
                0,
                Json2TargetLayout {
                    extension_metadata: serde_json::to_string(&JsonMetadata::new(
                        logical_settings.clone(),
                    ))
                    .unwrap(),
                    target_layout: target_layout.clone(),
                    capture_shape,
                },
            )]));
            targets
        };
        let mapper = |capture_shape| {
            FlatProjectionMapper::new_with_json2_rewrite_targets(
                &metadata,
                vec![0, 1],
                ReadColumns::new([0, 1]),
                &targets(capture_shape),
            )
            .unwrap()
        };

        let plain = mapper(false);
        let plain_type = plain
            .input_arrow_schema(false)
            .field_with_name("j")?
            .data_type()
            .clone();
        assert_eq!(json2_physical_data_type(&target_layout), plain_type);
        assert_eq!(
            plain_type,
            *plain
                .input_arrow_schema(true)
                .field_with_name("j")?
                .data_type()
        );

        let shaped = mapper(true);
        let shaped_type = shaped
            .input_arrow_schema(false)
            .field_with_name("j")?
            .data_type()
            .clone();
        assert_eq!(shaped_layout(plain_type), shaped_type);
        // The compaction merge schema must agree with the shaped source schema.
        assert_eq!(
            shaped_type,
            *shaped
                .input_arrow_schema(true)
                .field_with_name("j")?
                .data_type()
        );
        Ok(())
    }

    fn metadata_with_legacy_json() -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: datatypes::schema::ColumnSchema::new(
                    "j",
                    ConcreteDataType::json_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: datatypes::schema::ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            });
        Arc::new(builder.build().unwrap())
    }

    #[test]
    fn test_physical_hint_for_string_field() -> std::result::Result<(), Box<dyn std::error::Error>>
    {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        for (id, name, role) in [
            (0, "tag", SemanticType::Tag),
            (1, "host", SemanticType::Field),
        ] {
            builder.push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(name, ConcreteDataType::string_datatype(), true),
                semantic_type: role,
                column_id: id,
            });
        }
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .primary_key(vec![0]);

        let mut mapper = FlatProjectionMapper::new(&Arc::new(builder.build()?), [0, 1, 2])?;
        assert!(
            mapper
                .try_apply_physical_type("tag", &STRING_DICTIONARY_TYPE)
                .is_none()
        );
        assert!(
            mapper
                .try_apply_physical_type("ts", &STRING_DICTIONARY_TYPE)
                .is_none()
        );
        assert!(
            mapper
                .try_apply_physical_type("host", &ArrowDataType::Int32)
                .is_none()
        );
        assert!(mapper.read_columns().physical_field_overrides.is_empty());
        assert!(
            mapper
                .try_apply_physical_type("host", &STRING_DICTIONARY_TYPE)
                .is_some()
        );
        assert_eq!(
            mapper.output_schema().arrow_schema().field(1).data_type(),
            &*STRING_DICTIONARY_TYPE
        );
        Ok(())
    }

    #[test]
    fn test_projection_reports_schema_type_mismatch() {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "value",
                    ConcreteDataType::int32_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Field,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            });
        let metadata = Arc::new(builder.build().unwrap());
        let mapper = FlatProjectionMapper::new(&metadata, [0, 1]).unwrap();
        let batch = DfRecordBatch::try_from_iter([
            (
                "value",
                Arc::new(StringArray::from(vec!["wrong type"])) as Arc<dyn Array>,
            ),
            ("ts", Arc::new(TimestampMillisecondArray::from(vec![1]))),
        ])
        .unwrap();

        let error = mapper
            .convert(&batch, &CacheStrategy::Disabled)
            .unwrap_err();
        assert_eq!(error.status_code(), StatusCode::SchemaTypeMismatch);
        assert_eq!(
            error.output_msg(),
            "Column 'value' type mismatch: expected Int32, got Utf8",
        );
    }

    #[test]
    fn test_tag_projection_preserves_dictionary() {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("tag", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .primary_key(vec![0]);
        let metadata = Arc::new(builder.build().unwrap());

        let mapper = FlatProjectionMapper::new(&metadata, [0, 1]).unwrap();
        assert_eq!(
            &ArrowDataType::Utf8,
            mapper.output_schema().arrow_schema().field(0).data_type()
        );

        let mapper = mapper.with_pk_dictionary_encoding();
        assert_eq!(
            &ArrowDataType::Dictionary(
                Box::new(ArrowDataType::UInt32),
                Box::new(ArrowDataType::Utf8),
            ),
            mapper.output_schema().arrow_schema().field(0).data_type()
        );
    }

    #[test]
    fn test_tag_projection_compacts_dictionary_slices() {
        use datatypes::arrow::array::{
            DictionaryArray, StringArray, TimestampMillisecondArray, UInt32Array,
        };
        use datatypes::arrow::datatypes::UInt32Type;

        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("tag", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .primary_key(vec![0]);
        let metadata = Arc::new(builder.build().unwrap());
        let mapper = FlatProjectionMapper::new(&metadata, [0, 1])
            .unwrap()
            .with_pk_dictionary_encoding();
        let values = StringArray::from_iter(
            (0..1024).map(|i| (i != 1).then(|| format!("{i}{}", "x".repeat(4096)))),
        );
        let dictionary = DictionaryArray::<UInt32Type>::try_new(
            UInt32Array::from(vec![Some(1023), None, Some(1), Some(1023)]),
            Arc::new(values),
        )
        .unwrap();
        let expected = datatypes::arrow::compute::cast(&dictionary, &ArrowDataType::Utf8).unwrap();
        let batch = DfRecordBatch::try_from_iter([
            ("tag", Arc::new(dictionary) as Arc<dyn Array>),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![1, 2, 3, 4])),
            ),
        ])
        .unwrap();
        let output = mapper.convert(&batch, &CacheStrategy::Disabled).unwrap();
        let actual = output.column(0);
        assert!(actual.get_array_memory_size() < 64 * 1024);
        assert_eq!(actual.data_type(), batch.column(0).data_type());
        assert_eq!(
            datatypes::arrow::compute::cast(actual.as_ref(), &ArrowDataType::Utf8)
                .unwrap()
                .as_ref(),
            expected.as_ref(),
        );
    }

    #[test]
    fn test_single_value_dictionary_preserves_string_type() {
        use datatypes::arrow::array::{DictionaryArray, TimestampMillisecondArray, UInt32Array};
        use datatypes::arrow::datatypes::UInt32Type;

        for data_type in [
            ConcreteDataType::large_string_datatype(),
            ConcreteDataType::utf8_view_datatype(),
        ] {
            let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
            builder
                .push_column_metadata(ColumnMetadata {
                    column_schema: ColumnSchema::new("tag", data_type.clone(), true),
                    semantic_type: SemanticType::Tag,
                    column_id: 0,
                })
                .push_column_metadata(ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "ts",
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                    semantic_type: SemanticType::Timestamp,
                    column_id: 1,
                })
                .primary_key(vec![0]);
            let metadata = Arc::new(builder.build().unwrap());
            let mapper = FlatProjectionMapper::new(&metadata, [0, 1]).unwrap();

            for value in [Value::from("greptime"), Value::Null] {
                let mut values = data_type.create_mutable_vector(1);
                values.try_push_value_ref(&value.as_value_ref()).unwrap();
                let dictionary = Arc::new(
                    DictionaryArray::<UInt32Type>::try_new(
                        UInt32Array::from(vec![0, 0, 0]),
                        values.to_vector().to_arrow_array(),
                    )
                    .unwrap(),
                );
                let arrays: Vec<Arc<dyn Array>> = mapper
                    .batch_schema()
                    .iter()
                    .map(|(id, _)| match id {
                        0 => dictionary.clone() as Arc<dyn Array>,
                        1 => Arc::new(TimestampMillisecondArray::from(vec![1, 2, 3])),
                        _ => unreachable!(),
                    })
                    .collect();
                let fields = mapper
                    .batch_schema()
                    .iter()
                    .zip(&arrays)
                    .map(|((id, _), array)| {
                        Field::new(id.to_string(), array.data_type().clone(), true)
                    })
                    .collect::<Vec<_>>();
                let batch = DfRecordBatch::try_new(
                    Arc::new(datatypes::arrow::datatypes::Schema::new(fields)),
                    arrays,
                )
                .unwrap();
                let output = mapper.convert(&batch, &CacheStrategy::Disabled).unwrap();
                let vector = Helper::try_into_vector(output.column(0)).unwrap();
                assert_eq!(data_type, vector.data_type());
                for row in 0..3 {
                    assert_eq!(value, vector.get(row));
                }
            }
        }
    }

    #[test]
    fn test_json_type_hint_does_not_concretize_legacy_json() {
        let metadata = metadata_with_legacy_json();
        let mapper = FlatProjectionMapper::new_with_read_columns(
            &metadata,
            vec![0, 1],
            ReadColumns::new([0, 1]),
        )
        .unwrap();

        assert_eq!(
            mapper.batch_schema()[0],
            (0, ConcreteDataType::json_datatype())
        );
    }
}
