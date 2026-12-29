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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::extension::ExtensionType;
use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::extension::json::{
    JSON2_REMAINDER_FIELD_NAME, Json2ExtensionType, Json2PhysicalLayout, JsonMetadata,
};
use datatypes::json::{
    JSON2_DEFAULT_MAX_AUTO_EXPANDED_PATHS, JsonSettings, JsonTypeHint, TypeHintMismatchPolicy,
};
use datatypes::prelude::ConcreteDataType;
use datatypes::types::json_type::{JsonNativeType, JsonStringEncoding};
use datatypes::vectors::json::array::JsonArray;
use datatypes::vectors::json::json2_physical_data_type_with_strings;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::file::metadata::ParquetMetaData;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metadata::RegionMetadataRef;

use crate::error::{
    ConvertValueSnafu, DataTypeMismatchSnafu, InvalidRecordBatchSnafu, NewRecordBatchSnafu, Result,
};

/// Plan for rewriting one JSON2 column to a fixed compaction layout.
///
/// A compaction input may contain v1 and v2 SSTs with different physical schemas. This plan is
/// derived only from the current region metadata and remains fixed while all input batches are
/// decoded and rewritten. It therefore prevents source-only paths from expanding the output
/// schema without a bound.
pub(crate) struct Json2RewritePlan {
    strings: JsonStringEncoding,
    /// User-defined settings used to encode logical values.
    logical_settings: JsonSettings,
    /// Fixed settings used to build the target physical layout.
    pub(super) target_layout: JsonSettings,
}

/// JSON2 rewrite plans keyed by logical column name.
pub(crate) type Json2RewritePlans = HashMap<String, Json2RewritePlan>;

#[derive(Clone)]
struct Json2LeafPathStats {
    rows: u64,
    /// Number of input schemas that explicitly represent this leaf.
    sources: usize,
    data_type: JsonNativeType,
    is_type_conflicted: bool,
}

/// Builds the JSON2 rewrite plans for a compaction.
///
/// Type hints from current region metadata are always retained. Existing explicit dynamic paths
/// shared by every input SST schema are ranked once to produce a fixed layout; paths that may
/// reside in a v2 remainder are deliberately not promoted. [`rewrite_json2_batch`] decodes inputs and rewrites
/// them according to these plans. Non-JSON2 columns are omitted from the returned map.
///
/// Returns an error when a JSON2 column has invalid or missing extension metadata, or when its
/// output layout is not v2. Legacy region metadata is upgraded in memory by the region opener
/// before compaction reaches this function.
pub(super) fn collect_json2_rewrite_plans_from_parquet(
    metadata: &RegionMetadataRef,
    parquet_metadata: &[Arc<ParquetMetaData>],
) -> Result<Json2RewritePlans> {
    let schemas = parquet_metadata
        .iter()
        .map(|metadata| {
            let file = metadata.file_metadata();
            let schema = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata())
                .map_err(|error| {
                    InvalidRecordBatchSnafu {
                        reason: format!("Failed to read compaction input Arrow schema: {error}"),
                    }
                    .build()
                })?;
            let rows = metadata
                .row_groups()
                .iter()
                .map(|x| x.num_rows())
                .sum::<i64>() as u64;
            Ok((Arc::new(schema), rows))
        })
        .collect::<Result<Vec<_>>>()?;

    collect_plans(metadata, &schemas, JsonStringEncoding::Utf8View)
}

/// Builds JSON2 rewrite plans from existing physical schemas.
///
/// Each source row count weights all of its existing explicit leaves. Ordinary paths are never
/// discovered from the v2 remainder, so this operation cannot unexpectedly promote opaque data.
pub(crate) fn collect_json2_rewrite_plans(
    metadata: &RegionMetadataRef,
    schemas: &[(SchemaRef, u64)],
) -> Result<Json2RewritePlans> {
    collect_plans(metadata, schemas, JsonStringEncoding::Utf8)
}

fn needs_string_views(ty: &ArrowDataType) -> bool {
    match ty {
        ArrowDataType::Utf8View | ArrowDataType::LargeUtf8 => true,
        ArrowDataType::Struct(fields) => fields.iter().any(|f| needs_string_views(f.data_type())),
        ArrowDataType::List(item) => needs_string_views(item.data_type()),
        _ => false,
    }
}

fn can_keep_utf8(ty: &ArrowDataType, settings: &JsonSettings) -> bool {
    if matches!(ty, ArrowDataType::Null) {
        return true;
    }
    if needs_string_views(ty) {
        return false;
    }

    // Both missing paths and objects coerced to strings can expand shared remainder bytes.
    for hint in settings
        .type_hints()
        .iter()
        .filter(|h| h.data_type.is_string())
    {
        let mut current = ty;
        for name in &hint.path {
            let ArrowDataType::Struct(fields) = current else {
                return false;
            };
            let Some((_, child)) = fields.find(name) else {
                return false;
            };
            current = child.data_type();
        }
        if !matches!(current, ArrowDataType::Utf8) {
            return false;
        }
    }
    true
}

fn collect_plans(
    metadata: &RegionMetadataRef,
    schemas: &[(SchemaRef, u64)],
    default_strings: JsonStringEncoding,
) -> Result<Json2RewritePlans> {
    let json2_columns = metadata
        .column_metadatas
        .iter()
        .filter_map(|x| {
            x.column_schema
                .data_type
                .is_json2()
                .then_some(&x.column_schema)
        })
        .collect::<Vec<_>>();

    let mut plans = HashMap::with_capacity(json2_columns.len());
    for column in json2_columns {
        let extension = column
            .extension_type::<Json2ExtensionType>()
            .context(DataTypeMismatchSnafu)?
            .with_context(|| InvalidRecordBatchSnafu {
                reason: format!("JSON2 column '{}' has no extension metadata", column.name),
            })?;
        // Source SSTs may use v1, but current region metadata is copied to the rewritten output.
        // Since the target physical layout is always v2, v1 metadata would produce an
        // inconsistent persisted field. The region opener normally upgraded this metadata already.
        ensure!(
            extension.metadata().is_version_2(),
            InvalidRecordBatchSnafu {
                reason: format!("JSON2 column '{}' is not layout v2", column.name),
            }
        );

        let settings = extension.metadata().json_settings();
        let hint_paths = settings
            .type_hints()
            .iter()
            .map(|hint| hint.path.iter().map(String::as_str).collect::<Vec<_>>())
            .collect::<HashSet<_>>();
        let mut stats = HashMap::new();
        let mut strings = default_strings;
        for (schema, rows) in schemas {
            let Some((_, field)) = schema.fields().find(&column.name) else {
                continue;
            };
            if strings == JsonStringEncoding::Utf8 && !can_keep_utf8(field.data_type(), settings) {
                strings = JsonStringEncoding::Utf8View;
            }
            collect_json2_path_stats(field, *rows, &hint_paths, &mut stats)?;
        }

        // A leaf absent from an input's explicit schema may have arbitrary values
        // (including scalar ancestors) in its remainder. Only common explicit leaves
        // are safe to promote without inspecting rows. Keep unsafe paths opaque for
        // the entire output SST so existing readers never miss remainder values when
        // projecting an explicit leaf.
        for stat in stats.values_mut() {
            stat.is_type_conflicted |= stat.sources != schemas.len();
        }
        let mut hints = settings.type_hints().to_vec();
        hints.extend(select_dynamic_hints(settings, &hint_paths, &stats));
        let target_layout = JsonSettings::try_new(hints, Some(0)).context(DataTypeMismatchSnafu)?;
        plans.insert(
            column.name.clone(),
            Json2RewritePlan {
                strings,
                logical_settings: settings.clone(),
                target_layout,
            },
        );
    }
    Ok(plans)
}

fn collect_json2_path_stats<'a>(
    field: &'a Field,
    rows: u64,
    hint_paths: &HashSet<Vec<&str>>,
    stats: &mut HashMap<Vec<&'a str>, Json2LeafPathStats>,
) -> Result<()> {
    if field.data_type() == &ArrowDataType::Null {
        return Ok(());
    }
    let ArrowDataType::Struct(fields) = field.data_type() else {
        return InvalidRecordBatchSnafu {
            reason: format!("JSON2 column '{}' is not a struct", field.name()),
        }
        .fail();
    };
    let mut paths = Vec::new();
    for field in fields {
        if field.name() == JSON2_REMAINDER_FIELD_NAME {
            continue;
        }
        collect_leaf_path_types(field, &mut Vec::new(), &mut paths)?;
    }

    for (path, data_type) in paths {
        if hint_paths.contains(path.as_slice()) {
            continue;
        }
        let Some(stat) = stats.get_mut(&path) else {
            stats.insert(
                path,
                Json2LeafPathStats {
                    rows,
                    sources: 1,
                    data_type,
                    is_type_conflicted: false,
                },
            );
            continue;
        };
        stat.sources += 1;
        if stat.data_type != data_type {
            stat.is_type_conflicted = true;
        } else {
            stat.rows += rows;
        }
    }
    Ok(())
}

fn collect_leaf_path_types<'a>(
    field: &'a Field,
    path: &mut Vec<&'a str>,
    paths: &mut Vec<(Vec<&'a str>, JsonNativeType)>,
) -> Result<()> {
    path.push(field.name());
    if let ArrowDataType::Struct(fields) = field.data_type()
        && !fields.is_empty()
    {
        for field in fields {
            collect_leaf_path_types(field, path, paths)?;
        }
    } else {
        let json_type =
            JsonNativeType::try_from(field.data_type()).context(DataTypeMismatchSnafu)?;
        paths.push((path.clone(), json_type));
    }
    path.pop();
    Ok(())
}

fn select_dynamic_hints(
    settings: &JsonSettings,
    hint_paths: &HashSet<Vec<&str>>,
    stats: &HashMap<Vec<&str>, Json2LeafPathStats>,
) -> Vec<JsonTypeHint> {
    let all_paths = stats
        .keys()
        .map(Vec::as_slice)
        .chain(hint_paths.iter().map(Vec::as_slice))
        .collect::<HashSet<_>>();
    let has_ancestor_path =
        |path: &[&str]| (1..path.len()).any(|len| all_paths.contains(&path[..len]));

    let prefixes = all_paths
        .iter()
        .copied()
        .flat_map(|path| (1..path.len()).map(|len| &path[..len]))
        .collect::<HashSet<_>>();
    let has_descendant_path = |path: &[&str]| prefixes.contains(path);

    let mut candidates = stats
        .iter()
        .filter(|(path, stat)| {
            !stat.is_type_conflicted
                // TODO(LFC): Instead of "primitive only", consider retaining stable compound types
                // that are safe to write to Parquet, as flush does. Or better, unite the two
                // selection process.
                && stat.data_type.is_primitive()
                // Object keys are not validated on write, but hint paths are.
                && path
                    .iter()
                    .all(|key| !key.is_empty() && *key != JSON2_REMAINDER_FIELD_NAME)
                && !has_ancestor_path(path)
                && !has_descendant_path(path)
        })
        .collect::<Vec<_>>();
    candidates.sort_unstable_by(|(x_path, x), (y_path, y)| {
        y.rows.cmp(&x.rows).then_with(|| x_path.cmp(y_path))
    });
    candidates
        .into_iter()
        .take(
            settings
                .max_auto_expanded_paths()
                .unwrap_or(JSON2_DEFAULT_MAX_AUTO_EXPANDED_PATHS) as usize,
        )
        .map(|(path, stat)| JsonTypeHint {
            path: path.iter().map(|x| (*x).to_owned()).collect(),
            data_type: ConcreteDataType::from_arrow_type(&stat.data_type.as_arrow_type()),
            inverted_index: false,
            skipping_index: None,
            fulltext_index: None,
        })
        .collect()
}

/// Whether the footer proves every JSON2 field has the exact output id and physical layout.
pub(super) fn json2_footer_matches_output_layout(
    metadata: &RegionMetadataRef,
    plans: &Json2RewritePlans,
    parquet_metadata: &ParquetMetaData,
) -> bool {
    use crate::sst::PARQUET_FIELD_ID_KEY;

    let file = parquet_metadata.file_metadata();
    let Ok(schema) = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata()) else {
        return false;
    };
    let parquet_fields = file.schema_descr().root_schema().get_fields();
    for column in metadata
        .column_metadatas
        .iter()
        .filter(|column| column.column_schema.data_type.is_json2())
    {
        let name = &column.column_schema.name;
        let Some(plan) = plans.get(name) else {
            return false;
        };
        let expected_type =
            json2_physical_data_type_with_strings(&plan.target_layout, plan.strings);

        let mut parquet_matches = parquet_fields.iter().filter(|field| field.name() == name);
        let Some(parquet_field) = parquet_matches.next() else {
            return false;
        };
        if parquet_matches.next().is_some() {
            return false;
        }
        let basic_info = parquet_field.get_basic_info();
        if !basic_info.has_id() || u32::try_from(basic_info.id()).ok() != Some(column.column_id) {
            return false;
        }

        let mut arrow_matches = schema.fields().iter().filter(|field| field.name() == name);
        let Some(field) = arrow_matches.next() else {
            return false;
        };
        if arrow_matches.next().is_some()
            || !Json2PhysicalLayout::try_from_root(field).is_ok_and(|layout| layout.is_version_2())
        {
            return false;
        }
        if field
            .metadata()
            .get(PARQUET_FIELD_ID_KEY)
            .and_then(|id| id.parse::<u32>().ok())
            != Some(column.column_id)
        {
            return false;
        }
        if !same_json2_physical_layout(field.data_type(), &expected_type) {
            return false;
        }
    }
    true
}

fn same_json2_physical_layout(actual: &ArrowDataType, expected: &ArrowDataType) -> bool {
    let same_field = |actual: &Field, expected: &Field| {
        actual.name() == expected.name()
            && actual.is_nullable() == expected.is_nullable()
            && same_json2_physical_layout(actual.data_type(), expected.data_type())
    };
    match (actual, expected) {
        (ArrowDataType::Struct(actual), ArrowDataType::Struct(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected.iter())
                    .all(|(actual, expected)| same_field(actual.as_ref(), expected.as_ref()))
        }
        (ArrowDataType::List(actual), ArrowDataType::List(expected)) => {
            same_field(actual.as_ref(), expected.as_ref())
        }
        _ => actual == expected,
    }
}

/// Replaces JSON2 physical field types according to the computed rewrite plans.
pub(crate) fn rewrite_json2_schema(schema: &SchemaRef, plans: &Json2RewritePlans) -> SchemaRef {
    if plans.is_empty() {
        return schema.clone();
    }
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let Some(plan) = plans.get(field.name()) else {
                return field.clone();
            };
            let mut field = Field::clone(field);
            field.set_data_type(json2_physical_data_type_with_strings(
                &plan.target_layout,
                plan.strings,
            ));
            field = field.with_extension_type(Json2ExtensionType::new(Arc::new(
                JsonMetadata::new(plan.logical_settings.clone()),
            )));
            Arc::new(field)
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Rewrites JSON2 columns in `batch` according to the computed plans.
pub(crate) fn rewrite_json2_batch(
    batch: RecordBatch,
    plans: &Json2RewritePlans,
) -> Result<RecordBatch> {
    if plans.is_empty() {
        return Ok(batch);
    }
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());

    for (field, array) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        let Some(plan) = plans.get(field.name()) else {
            fields.push(field.clone());
            columns.push(array.clone());
            continue;
        };

        let array = JsonArray::from(array)
            .rewrite_with_string_encoding(
                field,
                &plan.logical_settings,
                &plan.target_layout,
                TypeHintMismatchPolicy::CoerceOrNull,
                plan.strings,
            )
            .context(ConvertValueSnafu)?;
        debug_assert_eq!(
            &json2_physical_data_type_with_strings(&plan.target_layout, plan.strings),
            array.data_type()
        );

        let mut field = Field::clone(field);
        field.set_data_type(array.data_type().clone());
        field = field.with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            plan.logical_settings.clone(),
        ))));
        fields.push(Arc::new(field));
        columns.push(array);
    }

    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        batch.schema_ref().metadata().clone(),
    ));
    RecordBatch::try_new(schema, columns).context(NewRecordBatchSnafu)
}

#[cfg(test)]
mod tests {
    use datatypes::extension::json::{JSON2_REMAINDER_FIELD_NAME, JsonMetadata};
    use datatypes::json::JsonTypeHint;
    use datatypes::prelude::{ConcreteDataType, DataType};
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
    use datatypes::vectors::json::json2_physical_data_type;
    use serde_json::json;

    use super::*;

    #[test]
    fn test_select_dynamic_hints_rejects_type_and_prefix_conflicts()
    -> Result<(), Box<dyn std::error::Error>> {
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["hint".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(2),
        )?;
        let stat = |rows, data_type, is_type_conflicted| Json2LeafPathStats {
            rows,
            sources: 1,
            data_type,
            is_type_conflicted,
        };
        let stats = HashMap::from([
            (
                vec!["hint", "nested"],
                stat(10, JsonNativeType::String, false),
            ),
            (vec!["popular"], stat(9, JsonNativeType::String, false)),
            (
                vec!["popular", "nested"],
                stat(8, JsonNativeType::u64(), false),
            ),
            (
                vec!["type_conflicted"],
                stat(7, JsonNativeType::String, true),
            ),
            (
                vec!["array"],
                stat(
                    6,
                    JsonNativeType::Array(Box::new(JsonNativeType::String)),
                    false,
                ),
            ),
            (vec!["variant"], stat(5, JsonNativeType::Variant, false)),
            (vec!["tie_a"], stat(2, JsonNativeType::String, false)),
            (vec!["tie_b"], stat(2, JsonNativeType::Bool, false)),
        ]);

        let hint_paths = settings
            .type_hints()
            .iter()
            .map(|hint| hint.path.iter().map(String::as_str).collect::<Vec<_>>())
            .collect::<HashSet<_>>();
        let hints = select_dynamic_hints(&settings, &hint_paths, &stats);
        assert_eq!(
            vec![vec!["tie_a".to_string()], vec!["tie_b".to_string()]],
            hints.into_iter().map(|x| x.path).collect::<Vec<_>>()
        );
        Ok(())
    }

    #[test]
    fn test_rewrite_json2_v1_batch_to_target_layout() -> Result<(), Box<dyn std::error::Error>> {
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
        let values = [
            json!({"kind": "a", "extra": {"x": 1}}),
            json!({"kind": "b", "extra": {"x": 2}}),
        ];
        let source_settings = JsonSettings::default();
        let source_extension =
            Json2ExtensionType::new(Arc::new(JsonMetadata::new_v1(source_settings.clone())));
        let mut source_column = ColumnSchema::new(
            "j",
            ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new())),
            true,
        );
        source_column.with_extension_type(&source_extension);
        let mut source_builder = source_column.data_type.create_mutable_vector(values.len());
        for value in &values {
            let value = source_settings.encode(value.clone())?;
            source_builder.try_push_value_ref(&value.as_value_ref())?;
        }
        let source = source_builder.to_vector().to_arrow_array();
        let field =
            Field::new("j", source.data_type().clone(), true).with_extension_type(source_extension);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![source])?;

        for strings in [JsonStringEncoding::Utf8, JsonStringEncoding::Utf8View] {
            let plans = HashMap::from([(
                "j".to_string(),
                Json2RewritePlan {
                    strings,
                    logical_settings: settings.clone(),
                    target_layout: settings.clone(),
                },
            )]);
            let target = json2_physical_data_type_with_strings(&settings, strings);
            let expected_schema = rewrite_json2_schema(batch.schema_ref(), &plans);
            let batch = rewrite_json2_batch(batch.clone(), &plans)?;
            assert_eq!(batch.schema(), expected_schema);
            let field = batch.schema_ref().field(0);
            assert!(Json2PhysicalLayout::try_from_root(field)?.is_version_2());
            assert_eq!(&target, field.data_type());
            let projected =
                JsonArray::from(batch.column(0)).project_to_v2(field, &ArrowDataType::Binary)?;
            let projected = JsonArray::from(&projected);
            for (i, expected) in values.iter().enumerate() {
                assert_eq!(expected, &projected.try_get_value(i)?);
            }
        }
        Ok(())
    }

    #[test]
    fn test_rewrite_json2_v2_source_to_narrower_target() -> Result<(), Box<dyn std::error::Error>> {
        let target_settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["kind".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?;
        let target_extension =
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(target_settings.clone())));
        let target_type = json2_physical_data_type(&target_settings);
        let plans = HashMap::from([(
            "j".to_string(),
            Json2RewritePlan {
                strings: JsonStringEncoding::Utf8View,
                logical_settings: target_settings.clone(),
                target_layout: target_settings,
            },
        )]);

        let source_settings = JsonSettings::try_new(
            vec![
                JsonTypeHint {
                    path: vec!["kind".to_string()],
                    data_type: ConcreteDataType::string_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
                JsonTypeHint {
                    path: vec!["source_only".to_string()],
                    data_type: ConcreteDataType::int64_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
            ],
            None,
        )?;
        let source_extension =
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(source_settings.clone())));
        let mut source_column = ColumnSchema::new(
            "j",
            ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new())),
            true,
        );
        source_column.with_extension_type(&source_extension);
        let expected = json!({
            "kind": "a",
            "source_only": 7,
            "dynamic": {"nested": true}
        });
        let mut builder = source_column.create_mutable_vector(1);
        let value = source_settings.encode(expected.clone())?;
        builder.try_push_value_ref(&value.as_value_ref())?;
        let source = builder.to_vector().to_arrow_array();
        let source_field =
            Field::new("j", source.data_type().clone(), true).with_extension_type(source_extension);
        let source =
            JsonArray::from(&source).project_to_v2(&source_field, &ArrowDataType::Binary)?;
        let field = Field::new("j", ArrowDataType::Binary, true)
            .with_extension_type(target_extension.clone());
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![source])?;

        let batch = rewrite_json2_batch(batch, &plans)?;
        let field = batch.schema_ref().field(0);
        assert!(Json2PhysicalLayout::try_from_root(field)?.is_version_2());
        assert_eq!(&target_type, field.data_type());
        let ArrowDataType::Struct(fields) = field.data_type() else {
            unreachable!()
        };
        assert_eq!(
            vec![JSON2_REMAINDER_FIELD_NAME, "kind"],
            fields.iter().map(|x| x.name().as_str()).collect::<Vec<_>>()
        );

        let projected =
            JsonArray::from(batch.column(0)).project_to_v2(field, &ArrowDataType::Binary)?;
        assert_eq!(expected, JsonArray::from(&projected).try_get_value(0)?);

        let first_schema = batch.schema();
        let field =
            Field::new("j", ArrowDataType::Binary, true).with_extension_type(target_extension);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![projected])?;
        let batch = rewrite_json2_batch(batch, &plans)?;
        assert_eq!(first_schema, batch.schema());

        let field = batch.schema_ref().field(0);
        let projected =
            JsonArray::from(batch.column(0)).project_to_v2(field, &ArrowDataType::Binary)?;
        assert_eq!(expected, JsonArray::from(&projected).try_get_value(0)?);
        Ok(())
    }

    #[test]
    fn test_rewrite_json2_v2_source_to_wider_target() -> Result<(), Box<dyn std::error::Error>> {
        let logical_settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["kind".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?;
        let target_layout = JsonSettings::try_new(
            vec![
                JsonTypeHint {
                    path: vec!["kind".to_string()],
                    data_type: ConcreteDataType::string_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
                JsonTypeHint {
                    path: vec!["promoted".to_string()],
                    data_type: ConcreteDataType::int64_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
            ],
            Some(0),
        )?;
        let target_type = json2_physical_data_type(&target_layout);
        let plans = HashMap::from([(
            "j".to_string(),
            Json2RewritePlan {
                strings: JsonStringEncoding::Utf8View,
                logical_settings: logical_settings.clone(),
                target_layout,
            },
        )]);

        let extension =
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(logical_settings.clone())));
        let mut column = ColumnSchema::new(
            "j",
            ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new())),
            true,
        );
        column.with_extension_type(&extension);
        let expected = json!({
            "kind": "a",
            "promoted": 7,
            "dynamic": {"nested": true}
        });
        let mut builder = column.create_mutable_vector(1);
        let value = logical_settings.encode(expected.clone())?;
        builder.try_push_value_ref(&value.as_value_ref())?;
        let source = builder.to_vector().to_arrow_array();
        assert_eq!(
            &json2_physical_data_type(&logical_settings),
            source.data_type()
        );
        let field =
            Field::new("j", source.data_type().clone(), true).with_extension_type(extension);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![source])?;

        let batch = rewrite_json2_batch(batch, &plans)?;
        let field = batch.schema_ref().field(0);
        assert_eq!(&target_type, field.data_type());
        let ArrowDataType::Struct(fields) = field.data_type() else {
            unreachable!()
        };
        assert_eq!(
            vec![JSON2_REMAINDER_FIELD_NAME, "kind", "promoted"],
            fields.iter().map(|x| x.name().as_str()).collect::<Vec<_>>()
        );

        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::StructArray>()
            .unwrap();
        let promoted = array
            .column_by_name("promoted")
            .unwrap()
            .as_any()
            .downcast_ref::<datatypes::arrow::array::Int64Array>()
            .unwrap();
        assert_eq!(7, promoted.value(0));

        let projected =
            JsonArray::from(batch.column(0)).project_to_v2(field, &ArrowDataType::Binary)?;
        assert_eq!(expected, JsonArray::from(&projected).try_get_value(0)?);
        Ok(())
    }
}
