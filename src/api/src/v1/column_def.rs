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

use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datatypes::schema::{
    COMMENT_KEY, COMPRESSION_KEY, ColumnDefaultConstraint, ColumnSchema, CompressionOptions,
    FULLTEXT_KEY, FulltextAnalyzer, FulltextBackend, FulltextOptions, INVERTED_INDEX_KEY, Metadata,
    SKIPPING_INDEX_KEY, SkippingIndexOptions, SkippingIndexType,
};
use greptime_proto::v1::{
    Analyzer, FulltextBackend as PbFulltextBackend, SkippingIndexType as PbSkippingIndexType,
};
use snafu::ResultExt;

use crate::error::{self, ConvertColumnDefaultConstraintSnafu, Result};
use crate::helper::ColumnDataTypeWrapper;
use crate::v1::{ColumnDef, ColumnOptions, SemanticType};

/// Key used to store fulltext options in gRPC column options.
const FULLTEXT_GRPC_KEY: &str = "fulltext";
/// Key used to store inverted index options in gRPC column options.
const INVERTED_INDEX_GRPC_KEY: &str = "inverted_index";
/// Key used to store skip index options in gRPC column options.
const SKIPPING_INDEX_GRPC_KEY: &str = "skipping_index";
/// Key used to store SST compression options in gRPC column options.
const COMPRESSION_GRPC_KEY: &str = "compression";

#[cfg(feature = "enterprise")]
use datatypes::schema::{HLL_KEY, KLL_KEY, MG_KEY};

const COLUMN_OPTION_MAPPINGS: &[(&str, &str)] = &[
    #[cfg(feature = "enterprise")]
    ("hll", HLL_KEY),
    #[cfg(feature = "enterprise")]
    ("kll", KLL_KEY),
    #[cfg(feature = "enterprise")]
    ("mg", MG_KEY),
    (FULLTEXT_GRPC_KEY, FULLTEXT_KEY),
    (INVERTED_INDEX_GRPC_KEY, INVERTED_INDEX_KEY),
    (SKIPPING_INDEX_GRPC_KEY, SKIPPING_INDEX_KEY),
    (COMPRESSION_GRPC_KEY, COMPRESSION_KEY),
    (EXTENSION_TYPE_NAME_KEY, EXTENSION_TYPE_NAME_KEY),
    (EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_METADATA_KEY),
];

/// Tries to construct a `ColumnSchema` from the given  `ColumnDef`.
pub fn try_as_column_schema(column_def: &ColumnDef) -> Result<ColumnSchema> {
    let data_type = ColumnDataTypeWrapper::try_new(
        column_def.data_type,
        column_def.datatype_extension.clone(),
    )?
    .try_into()?;

    let constraint = if column_def.default_constraint.is_empty() {
        None
    } else {
        Some(
            ColumnDefaultConstraint::try_from(column_def.default_constraint.as_slice()).context(
                error::ConvertColumnDefaultConstraintSnafu {
                    column: &column_def.name,
                },
            )?,
        )
    };

    let mut metadata = collect_column_options(column_def.options.as_ref());
    if !column_def.comment.is_empty() {
        metadata.insert(COMMENT_KEY.to_string(), column_def.comment.clone());
    }
    let mut schema = ColumnSchema::new(&column_def.name, data_type, column_def.is_nullable)
        .with_metadata(metadata);
    if let Some(ext) = schema
        .try_json2_list_extension()
        .context(error::InvalidJsonNativeTypeSnafu)?
    {
        schema.with_extension_type(&ext);
    }
    schema
        .compression_options()
        .context(error::InvalidColumnCompressionSnafu {
            column: &column_def.name,
        })?;
    if let Some(fulltext) =
        schema
            .fulltext_options()
            .context(error::InvalidColumnFulltextSnafu {
                column: &column_def.name,
            })?
    {
        fulltext
            .check_positions()
            .context(error::InvalidColumnFulltextSnafu {
                column: &column_def.name,
            })?;
    }
    schema
        .with_time_index(column_def.semantic_type() == SemanticType::Timestamp)
        .with_default_constraint(constraint)
        .context(error::InvalidColumnDefaultConstraintSnafu {
            column: &column_def.name,
        })
}

/// Tries to construct a `ColumnDef` from the given `ColumnSchema`.
///
/// TODO(weny): Add tests for this function.
pub fn try_as_column_def(column_schema: &ColumnSchema, is_primary_key: bool) -> Result<ColumnDef> {
    let column_datatype =
        ColumnDataTypeWrapper::try_from(column_schema.data_type.clone()).map(|w| w.to_parts())?;

    let semantic_type = if column_schema.is_time_index() {
        SemanticType::Timestamp
    } else if is_primary_key {
        SemanticType::Tag
    } else {
        SemanticType::Field
    } as i32;
    let comment = column_schema
        .metadata()
        .get(COMMENT_KEY)
        .cloned()
        .unwrap_or_default();

    let default_constraint = match column_schema.default_constraint() {
        None => vec![],
        Some(v) => v
            .clone()
            .try_into()
            .context(ConvertColumnDefaultConstraintSnafu {
                column: &column_schema.name,
            })?,
    };
    let options = options_from_column_schema(column_schema);
    Ok(ColumnDef {
        name: column_schema.name.clone(),
        data_type: column_datatype.0 as i32,
        is_nullable: column_schema.is_nullable(),
        default_constraint,
        semantic_type,
        comment,
        datatype_extension: column_datatype.1,
        options,
    })
}

/// Collect the [ColumnOptions] into the [Metadata] that can be used in, for example, [ColumnSchema].
pub fn collect_column_options(column_options: Option<&ColumnOptions>) -> Metadata {
    let Some(ColumnOptions { options }) = column_options else {
        return Metadata::default();
    };

    let mut metadata = Metadata::with_capacity(options.len());
    for &(x, y) in COLUMN_OPTION_MAPPINGS {
        if let Some(v) = options.get(x) {
            metadata.insert(y.to_string(), v.clone());
        }
    }
    metadata
}

/// Constructs a `ColumnOptions` from the given `ColumnSchema`.
pub fn options_from_column_schema(column_schema: &ColumnSchema) -> Option<ColumnOptions> {
    let mut options = ColumnOptions::default();
    for &(key, metadata_key) in COLUMN_OPTION_MAPPINGS {
        if let Some(value) = column_schema.metadata().get(metadata_key) {
            options.options.insert(key.to_string(), value.clone());
        }
    }

    (!options.options.is_empty()).then_some(options)
}

/// Checks if the `ColumnOptions` contains fulltext options.
pub fn contains_fulltext(options: &Option<ColumnOptions>) -> bool {
    options
        .as_ref()
        .is_some_and(|o| o.options.contains_key(FULLTEXT_GRPC_KEY))
}

/// Checks if the `ColumnOptions` contains skipping index options.
pub fn contains_skipping(options: &Option<ColumnOptions>) -> bool {
    options
        .as_ref()
        .is_some_and(|o| o.options.contains_key(SKIPPING_INDEX_GRPC_KEY))
}

/// Tries to construct a `ColumnOptions` from the given `FulltextOptions`.
pub fn options_from_fulltext(fulltext: &FulltextOptions) -> Result<Option<ColumnOptions>> {
    let mut options = ColumnOptions::default();

    let v = serde_json::to_string(fulltext).context(error::SerializeJsonSnafu)?;
    options.options.insert(FULLTEXT_GRPC_KEY.to_string(), v);

    Ok((!options.options.is_empty()).then_some(options))
}

/// Tries to construct a `ColumnOptions` from the given `SkippingIndexOptions`.
pub fn options_from_skipping(skipping: &SkippingIndexOptions) -> Result<Option<ColumnOptions>> {
    let mut options = ColumnOptions::default();

    let v = serde_json::to_string(skipping).context(error::SerializeJsonSnafu)?;
    options
        .options
        .insert(SKIPPING_INDEX_GRPC_KEY.to_string(), v);

    Ok((!options.options.is_empty()).then_some(options))
}

/// Tries to construct a `ColumnOptions` from the given `CompressionOptions`.
pub fn options_from_compression(compression: &CompressionOptions) -> Result<ColumnOptions> {
    let mut options = ColumnOptions::default();
    let v = serde_json::to_string(compression).context(error::SerializeJsonSnafu)?;
    options.options.insert(COMPRESSION_GRPC_KEY.to_string(), v);
    Ok(options)
}

/// Tries to construct a `ColumnOptions` for inverted index.
pub fn options_from_inverted() -> ColumnOptions {
    let mut options = ColumnOptions::default();
    options
        .options
        .insert(INVERTED_INDEX_GRPC_KEY.to_string(), "true".to_string());
    options
}

/// Tries to construct a `FulltextAnalyzer` from the given analyzer.
pub fn as_fulltext_option_analyzer(analyzer: Analyzer) -> FulltextAnalyzer {
    match analyzer {
        Analyzer::English => FulltextAnalyzer::English,
        Analyzer::Chinese => FulltextAnalyzer::Chinese,
    }
}

/// Tries to construct a `FulltextBackend` from the given backend.
pub fn as_fulltext_option_backend(backend: PbFulltextBackend) -> FulltextBackend {
    match backend {
        PbFulltextBackend::Bloom => FulltextBackend::Bloom,
        PbFulltextBackend::Tantivy => FulltextBackend::Tantivy,
    }
}

/// Tries to construct a `SkippingIndexType` from the given skipping index type.
pub fn as_skipping_index_type(skipping_index_type: PbSkippingIndexType) -> SkippingIndexType {
    match skipping_index_type {
        PbSkippingIndexType::BloomFilter => SkippingIndexType::BloomFilter,
    }
}

/// Converts fulltext options for a JSON2 type hint to the wire representation.
pub fn json_fulltext_options_to_proto(
    options: FulltextOptions,
) -> crate::v1::JsonFulltextIndexOptions {
    crate::v1::JsonFulltextIndexOptions {
        analyzer: match options.analyzer {
            FulltextAnalyzer::English => Analyzer::English.into(),
            FulltextAnalyzer::Chinese => Analyzer::Chinese.into(),
        },
        case_sensitive: options.case_sensitive,
        backend: match options.backend {
            FulltextBackend::Bloom => PbFulltextBackend::Bloom.into(),
            FulltextBackend::Tantivy => PbFulltextBackend::Tantivy.into(),
        },
        granularity: options.granularity,
        false_positive_rate: options.false_positive_rate(),
        positions: options.positions,
    }
}

/// Validates fulltext options received for a JSON2 type hint.
/// The presence of these options enables the fulltext index.
pub fn json_fulltext_options_from_proto(
    options: crate::v1::JsonFulltextIndexOptions,
) -> datatypes::error::Result<FulltextOptions> {
    let analyzer = Analyzer::try_from(options.analyzer).map_err(|_| {
        datatypes::error::InvalidFulltextOptionSnafu {
            msg: format!("Unknown fulltext analyzer: {}", options.analyzer),
        }
        .build()
    })?;
    let backend = PbFulltextBackend::try_from(options.backend).map_err(|_| {
        datatypes::error::InvalidFulltextOptionSnafu {
            msg: format!("Unknown fulltext backend: {}", options.backend),
        }
        .build()
    })?;
    FulltextOptions::new(
        true,
        as_fulltext_option_analyzer(analyzer),
        options.case_sensitive,
        as_fulltext_option_backend(backend),
        options.granularity,
        options.false_positive_rate,
    )?
    .with_positions(options.positions)
}

/// Validates skipping options received for a JSON2 type hint.
pub fn json_skipping_options_from_proto(
    options: crate::v1::JsonSkippingIndexOptions,
) -> datatypes::error::Result<SkippingIndexOptions> {
    let index_type = PbSkippingIndexType::try_from(options.index_type).map_err(|_| {
        datatypes::error::InvalidSkippingIndexOptionSnafu {
            msg: format!("Unknown skipping index type: {}", options.index_type),
        }
        .build()
    })?;
    SkippingIndexOptions::new(
        options.granularity,
        options.false_positive_rate,
        as_skipping_index_type(index_type),
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_schema::Field;
    use common_base::readable_size::ReadableSize;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::error::Result as DatatypesResult;
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::{JsonSettings, JsonTypeHint};
    use datatypes::schema::{CompressionOptions, FulltextAnalyzer, FulltextBackend};
    use datatypes::types::json_type::JsonNativeType;
    use datatypes::value::{ListValue, Value};
    use prost::Message;
    use serde_json::json;

    use super::*;
    use crate::helper::{pb_value_to_value_ref, to_grpc_value};
    use crate::v1::{ColumnDataType, Value as PbValue};

    #[test]
    fn json_fulltext_options_roundtrip() {
        for backend in [FulltextBackend::Bloom, FulltextBackend::Tantivy] {
            let options =
                FulltextOptions::new(true, FulltextAnalyzer::Chinese, true, backend, 8, 0.05)
                    .unwrap();
            let wire = json_fulltext_options_to_proto(options.clone());
            assert_eq!(options, json_fulltext_options_from_proto(wire).unwrap());
            let mut invalid = wire;
            invalid.backend = 99;
            assert!(json_fulltext_options_from_proto(invalid).is_err());
            let mut invalid = wire;
            invalid.analyzer = 99;
            assert!(json_fulltext_options_from_proto(invalid).is_err());
            let mut invalid = wire;
            invalid.granularity = 0;
            assert!(json_fulltext_options_from_proto(invalid).is_err());
        }
    }

    #[cfg(not(feature = "enterprise"))]
    #[test]
    fn sketch_column_options_are_enterprise_only() {
        let options = ColumnOptions {
            options: ["hll", "kll", "mg"]
                .map(|key| (key.to_owned(), "{}".to_owned()))
                .into(),
        };
        assert!(collect_column_options(Some(&options)).is_empty());
    }

    #[cfg(feature = "enterprise")]
    #[test]
    fn sketch_column_options_roundtrip() {
        let schema = ColumnSchema::new("tag", ConcreteDataType::string_datatype(), true)
            .with_metadata(HashMap::from([
                (HLL_KEY.to_string(), r#"{"precision":12}"#.to_string()),
                (KLL_KEY.to_string(), r#"{"capacity":128}"#.to_string()),
                (MG_KEY.to_string(), r#"{"capacity":32}"#.to_string()),
            ]));
        let def = try_as_column_def(&schema, true).unwrap();
        assert_eq!(
            &collect_column_options(def.options.as_ref()),
            schema.metadata()
        );
        assert_eq!(try_as_column_schema(&def).unwrap(), schema);
    }

    fn json2_list_column() -> ColumnSchema {
        let item = Arc::new(ConcreteDataType::json2(JsonNativeType::Null));
        ColumnSchema::new("events", ConcreteDataType::list_datatype(item), true)
    }

    #[test]
    fn json2_list_missing_options() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let column = json2_list_column();
        let mut def = try_as_column_def(&column, false)?;
        def.options = None;
        let restored = try_as_column_schema(&def)?;
        assert_eq!(restored, column);
        assert_eq!(
            ColumnSchema::try_from(&Field::try_from(&restored)?)?,
            restored
        );
        Ok(())
    }

    #[test]
    fn json2_list_invalid_options() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut def = try_as_column_def(&json2_list_column(), false)?;
        let options = &mut def.options.as_mut().ok_or("missing options")?.options;
        options.insert(EXTENSION_TYPE_METADATA_KEY.into(), "{bad".into());
        assert!(try_as_column_schema(&def).is_err());

        for key in [EXTENSION_TYPE_NAME_KEY, EXTENSION_TYPE_METADATA_KEY] {
            let mut partial = try_as_column_def(&json2_list_column(), false)?;
            partial
                .options
                .as_mut()
                .ok_or("missing options")?
                .options
                .remove(key);
            assert!(try_as_column_schema(&partial).is_err());
        }

        let mut legacy = json2_list_column();
        legacy.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new_v1(
            JsonSettings::default(),
        ))));
        let def = try_as_column_def(&legacy, false)?;
        assert!(try_as_column_schema(&def).is_err());
        Ok(())
    }

    fn string_hint(path: Vec<String>, budget: u32) -> DatatypesResult<JsonSettings> {
        JsonSettings::try_new(
            vec![JsonTypeHint {
                path,
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(budget),
        )
    }

    #[test]
    fn json2_list_rejects_hint_conflicts_before_finish()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let item = Arc::new(ConcreteDataType::json2(JsonNativeType::Null));
        let raw = JsonSettings::new_v2();
        let good = raw.encode(json!({"user":{"name":"ok"}}))?;
        let row = Value::List(ListValue::new(vec![good.clone()], item.clone()));
        let wire = to_grpc_value(row.clone());
        for budget in [0, 10] {
            let settings = string_hint(vec!["user".into(), "name".into()], budget)?;
            let mut column = json2_list_column();
            column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                settings,
            ))));
            let def = try_as_column_def(&column, false)?;
            let ext = def.datatype_extension.as_ref();
            let mut builder = column.create_mutable_vector_for_write(2);
            builder.try_push_value_ref(&pb_value_to_value_ref(&wire, ext)?)?;
            for bad in [json!({"user":{"name":42}}), json!({"user":42})] {
                let invalid = to_grpc_value(Value::List(ListValue::new(
                    vec![good.clone(), raw.encode(bad)?],
                    item.clone(),
                )));
                assert!(
                    builder
                        .try_push_value_ref(&pb_value_to_value_ref(&invalid, ext)?)
                        .is_err()
                );
                assert_eq!(builder.len(), 1);
                assert_eq!(builder.to_vector_cloned().try_get(0)?, row);
            }
            builder.try_push_value_ref(&pb_value_to_value_ref(&wire, ext)?)?;
            let vector = builder.to_vector();
            assert_eq!(vector.try_get(0)?, row);
            assert_eq!(vector.try_get(1)?, row);
        }
        Ok(())
    }

    #[test]
    fn json2_list_schema_and_rows_roundtrip() -> std::result::Result<(), Box<dyn std::error::Error>>
    {
        let item = Arc::new(ConcreteDataType::json2(JsonNativeType::Null));
        let settings = string_hint(vec!["name".into()], 0)?;
        let row = Value::List(ListValue::new(
            vec![
                settings.encode(json!({"name":"start","extra":{"x":42}}))?,
                Value::Null,
            ],
            item.clone(),
        ));
        let mut column = json2_list_column();
        column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            settings,
        ))));
        let def = try_as_column_def(&column, false)?;
        let def = ColumnDef::decode(def.encode_to_vec().as_slice())?;
        let restored = try_as_column_schema(&def)?;
        assert_eq!(restored, column);

        let mut builder = restored.create_mutable_vector_for_write(3);
        let rows = [Value::Null, Value::List(ListValue::new(vec![], item)), row];
        for row in &rows {
            let wire = to_grpc_value(row.clone());
            let wire = PbValue::decode(wire.encode_to_vec().as_slice())?;
            builder.try_push_value_ref(&pb_value_to_value_ref(
                &wire,
                def.datatype_extension.as_ref(),
            )?)?;
        }
        let vector = builder.to_vector();
        for (i, expected) in rows.into_iter().enumerate() {
            assert_eq!(vector.try_get(i)?, expected);
        }
        Ok(())
    }

    #[test]
    fn test_try_as_column_schema() {
        let column_def = ColumnDef {
            name: "test".to_string(),
            data_type: ColumnDataType::String as i32,
            is_nullable: true,
            default_constraint: ColumnDefaultConstraint::Value("test_default".into())
                .try_into()
                .unwrap(),
            semantic_type: SemanticType::Field as i32,
            comment: "test_comment".to_string(),
            datatype_extension: None,
            options: Some(ColumnOptions {
                options: HashMap::from([
                    (
                        FULLTEXT_GRPC_KEY.to_string(),
                        "{\"enable\":true}".to_string(),
                    ),
                    (INVERTED_INDEX_GRPC_KEY.to_string(), "true".to_string()),
                ]),
            }),
        };

        let schema = try_as_column_schema(&column_def).unwrap();
        assert_eq!(schema.name, "test");
        assert_eq!(schema.data_type, ConcreteDataType::string_datatype());
        assert!(!schema.is_time_index());
        assert!(schema.is_nullable());
        assert_eq!(
            schema.default_constraint().unwrap(),
            &ColumnDefaultConstraint::Value("test_default".into())
        );
        assert_eq!(schema.metadata().get(COMMENT_KEY).unwrap(), "test_comment");
        assert_eq!(
            schema.fulltext_options().unwrap().unwrap(),
            FulltextOptions {
                enable: true,
                ..Default::default()
            }
        );
        assert!(schema.is_inverted_indexed());
    }

    #[test]
    fn test_compression_options_round_trip() {
        let options = CompressionOptions {
            level: Some(3),
            page_size: Some(ReadableSize::mb(8)),
            ..Default::default()
        };
        let schema = ColumnSchema::new("test", ConcreteDataType::string_datatype(), true)
            .with_compression_options(options)
            .unwrap();

        let column_def = try_as_column_def(&schema, false).unwrap();
        let schema = try_as_column_schema(&column_def).unwrap();
        assert_eq!(Some(options), schema.compression_options().unwrap());

        let metadata = collect_column_options(column_def.options.as_ref());
        assert!(metadata.contains_key(COMPRESSION_KEY));
    }

    #[test]
    fn test_reject_invalid_compression_metadata() {
        use common_error::ext::ErrorExt;
        use common_error::status_code::StatusCode;

        for (data_type, json) in [
            (ConcreteDataType::string_datatype(), r#"{"level":23}"#),
            (ConcreteDataType::string_datatype(), r#"{"level":0}"#),
            (ConcreteDataType::string_datatype(), r#"{"page_size":"0B"}"#),
            (ConcreteDataType::string_datatype(), r#"{"type":"lz4"}"#),
            (ConcreteDataType::string_datatype(), "not json"),
            (
                ConcreteDataType::list_datatype(std::sync::Arc::new(
                    ConcreteDataType::string_datatype(),
                )),
                r#"{"level":3}"#,
            ),
        ] {
            let schema =
                ColumnSchema::new("test", data_type, true).with_metadata(HashMap::from([(
                    COMPRESSION_KEY.to_string(),
                    json.to_string(),
                )]));
            let column_def = try_as_column_def(&schema, false).unwrap();
            let err = try_as_column_schema(&column_def).unwrap_err();
            assert_eq!(StatusCode::InvalidArguments, err.status_code(), "{json}");
        }
    }

    #[test]
    fn test_reject_positions_on_bloom() {
        use common_error::ext::ErrorExt;
        use common_error::status_code::StatusCode;

        let bloom = r#"{"enable":true,"backend":"bloom","positions":true}"#;
        let schema =
            ColumnSchema::new("test", ConcreteDataType::string_datatype(), true).with_metadata(
                HashMap::from([(FULLTEXT_KEY.to_string(), bloom.to_string())]),
            );
        let column_def = try_as_column_def(&schema, false).unwrap();
        let err = try_as_column_schema(&column_def).unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());

        let options = |backend: PbFulltextBackend| crate::v1::JsonFulltextIndexOptions {
            backend: backend.into(),
            granularity: 1,
            false_positive_rate: 0.01,
            positions: true,
            ..Default::default()
        };
        assert!(json_fulltext_options_from_proto(options(PbFulltextBackend::Bloom)).is_err());
        assert!(
            json_fulltext_options_from_proto(options(PbFulltextBackend::Tantivy))
                .unwrap()
                .positions
        );
    }

    #[test]
    fn test_options_from_column_schema() {
        let schema = ColumnSchema::new("test", ConcreteDataType::string_datatype(), true);
        let options = options_from_column_schema(&schema);
        assert!(options.is_none());

        let mut schema = ColumnSchema::new("test", ConcreteDataType::string_datatype(), true)
            .with_fulltext_options(FulltextOptions::new_unchecked(
                true,
                FulltextAnalyzer::English,
                false,
                FulltextBackend::Bloom,
                10240,
                0.01,
            ))
            .unwrap();
        schema.set_inverted_index(true);
        let options = options_from_column_schema(&schema).unwrap();
        assert_eq!(
            options.options.get(FULLTEXT_GRPC_KEY).unwrap(),
            "{\"enable\":true,\"analyzer\":\"English\",\"case-sensitive\":false,\"backend\":\"bloom\",\"granularity\":10240,\"false-positive-rate-in-10000\":100}"
        );
        assert_eq!(
            options.options.get(INVERTED_INDEX_GRPC_KEY).unwrap(),
            "true"
        );
    }

    #[test]
    fn test_options_with_fulltext() {
        let fulltext = FulltextOptions::new_unchecked(
            true,
            FulltextAnalyzer::English,
            false,
            FulltextBackend::Bloom,
            10240,
            0.01,
        );
        let options = options_from_fulltext(&fulltext).unwrap().unwrap();
        assert_eq!(
            options.options.get(FULLTEXT_GRPC_KEY).unwrap(),
            "{\"enable\":true,\"analyzer\":\"English\",\"case-sensitive\":false,\"backend\":\"bloom\",\"granularity\":10240,\"false-positive-rate-in-10000\":100}"
        );
    }

    #[test]
    fn test_contains_fulltext() {
        let options = ColumnOptions {
            options: HashMap::from([(
                FULLTEXT_GRPC_KEY.to_string(),
                "{\"enable\":true}".to_string(),
            )]),
        };
        assert!(contains_fulltext(&Some(options)));

        let options = ColumnOptions {
            options: HashMap::new(),
        };
        assert!(!contains_fulltext(&Some(options)));

        assert!(!contains_fulltext(&None));
    }
}
