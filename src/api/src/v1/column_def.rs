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
    PATH_INDEX_KEY, SKIPPING_INDEX_KEY, SkippingIndexOptions, SkippingIndexType,
};
use greptime_proto::v1::{
    Analyzer, FulltextBackend as PbFulltextBackend, SkippingIndexType as PbSkippingIndexType,
};
use snafu::{IntoError, ResultExt};

use crate::error::{self, ConvertColumnDefaultConstraintSnafu, Result};
use crate::helper::ColumnDataTypeWrapper;
use crate::v1::{ColumnDef, ColumnOptions, SemanticType};

/// Key used to store fulltext options in gRPC column options.
const FULLTEXT_GRPC_KEY: &str = "fulltext";
/// Key used to store inverted index options in gRPC column options.
const INVERTED_INDEX_GRPC_KEY: &str = "inverted_index";
/// Key used to store skip index options in gRPC column options.
const SKIPPING_INDEX_GRPC_KEY: &str = "skipping_index";
const PATH_INDEX_GRPC_KEY: &str = "path_index";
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
    (PATH_INDEX_GRPC_KEY, PATH_INDEX_KEY),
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
    let schema = ColumnSchema::new(&column_def.name, data_type, column_def.is_nullable)
        .with_metadata(metadata);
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
    validate_path_index(&schema, column_def.semantic_type)?;
    schema
        .with_time_index(column_def.semantic_type() == SemanticType::Timestamp)
        .with_default_constraint(constraint)
        .context(error::InvalidColumnDefaultConstraintSnafu {
            column: &column_def.name,
        })
}

fn validate_path_index(schema: &ColumnSchema, semantic_type: i32) -> Result<()> {
    let path_index = schema
        .path_index_options()
        .context(error::InvalidColumnPathIndexSnafu {
            column: &schema.name,
        })?;
    if path_index.is_some() && semantic_type != SemanticType::Field as i32 {
        let source = datatypes::error::InvalidSkippingIndexOptionSnafu {
            msg: "path index requires a field column".to_string(),
        }
        .build();
        return Err(error::InvalidColumnPathIndexSnafu {
            column: &schema.name,
        }
        .into_error(source));
    }
    Ok(())
}

/// Tries to construct a `ColumnDef` from the given `ColumnSchema`.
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
    validate_path_index(column_schema, semantic_type)?;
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
    use common_base::readable_size::ReadableSize;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::{JsonSettings, JsonTypeHint};
    use datatypes::schema::{CompressionOptions, FulltextAnalyzer, FulltextBackend};
    use datatypes::types::json_type::JsonNativeType;

    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;
    use crate::v1::ColumnDataType;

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
    fn test_path_index_column_def_roundtrip() {
        let path = SkippingIndexOptions::new(64, 0.01, SkippingIndexType::BloomFilter).unwrap();
        let skipping =
            SkippingIndexOptions::new(128, 0.02, SkippingIndexType::BloomFilter).unwrap();
        let hint = SkippingIndexOptions::new(256, 0.01, SkippingIndexType::BloomFilter).unwrap();
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["message".to_string()],
                data_type: ConcreteDataType::string_datatype(),
                inverted_index: true,
                skipping_index: Some(hint),
                fulltext_index: None,
            }],
            Some(7),
        )
        .unwrap();
        for native_type in [JsonNativeType::Null, JsonNativeType::object()] {
            let mut schema =
                ColumnSchema::new("payload", ConcreteDataType::json2(native_type), true);
            schema.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                settings.clone(),
            ))));
            let absent = try_as_column_def(&schema, false).unwrap();
            assert!(
                !absent
                    .options
                    .as_ref()
                    .unwrap()
                    .options
                    .contains_key(PATH_INDEX_GRPC_KEY)
            );
            assert_eq!(schema, try_as_column_schema(&absent).unwrap());
            let schema = schema
                .with_path_index_options(path.clone())
                .unwrap()
                .with_skipping_options(skipping.clone())
                .unwrap();
            let def = try_as_column_def(&schema, false).unwrap();
            let options = &def.options.as_ref().unwrap().options;
            assert_eq!(r#"{"granularity":64}"#, options[PATH_INDEX_GRPC_KEY]);
            assert_eq!(
                options[PATH_INDEX_GRPC_KEY],
                schema.metadata()[PATH_INDEX_KEY]
            );
            assert_eq!(
                options[SKIPPING_INDEX_GRPC_KEY],
                schema.metadata()[SKIPPING_INDEX_KEY]
            );
            assert_eq!(
                options[EXTENSION_TYPE_METADATA_KEY],
                schema.metadata()[EXTENSION_TYPE_METADATA_KEY]
            );
            let decoded = try_as_column_schema(&def).unwrap();
            assert_eq!(schema, decoded);
            assert_eq!(Some(path.clone()), decoded.path_index_options().unwrap());
            assert_eq!(
                Some(skipping.clone()),
                decoded.skipping_index_options().unwrap()
            );
            let reencoded = try_as_column_def(&decoded, false).unwrap();
            assert_eq!(def, reencoded);
        }
    }

    #[test]
    fn test_reject_invalid_path_index_column_defs() {
        use common_error::ext::ErrorExt;
        use common_error::status_code::StatusCode;

        let options = SkippingIndexOptions::default();
        let mut schema = ColumnSchema::new(
            "payload",
            ConcreteDataType::json2(JsonNativeType::object()),
            true,
        );
        schema.with_extension_type(&Json2ExtensionType::default());
        let valid = try_as_column_def(
            &schema.with_path_index_options(options.clone()).unwrap(),
            false,
        )
        .unwrap();
        for invalid in [
            "not json",
            "{}",
            "[1]",
            r#"{"granularity":0}"#,
            r#"{"granularity":1,"false-positive-rate-in-10000":100}"#,
            r#"{"granularity":1,"false-positive-rate-in-10000":200}"#,
            r#"{"granularity":1,"false-positive-rate-in-10000":10001}"#,
            r#"{"granularity":1,"false_positive_rate":0.01}"#,
            r#"{"granularity":1,"index-type":"BloomFilter"}"#,
            r#"{"granularity":1,"backend":"BloomFilter"}"#,
            r#"{"granularity":1,"unknown":true}"#,
        ] {
            let mut def = valid.clone();
            def.options
                .as_mut()
                .unwrap()
                .options
                .insert(PATH_INDEX_GRPC_KEY.to_string(), invalid.to_string());
            let err = try_as_column_schema(&def).unwrap_err();
            assert!(matches!(err, error::Error::InvalidColumnPathIndex { .. }));
            assert_eq!(StatusCode::InvalidArguments, err.status_code(), "{invalid}");
        }
        for semantic_type in [SemanticType::Tag as i32, SemanticType::Timestamp as i32, 99] {
            let mut def = valid.clone();
            def.semantic_type = semantic_type;
            let err = try_as_column_schema(&def).unwrap_err();
            assert!(matches!(err, error::Error::InvalidColumnPathIndex { .. }));
            assert_eq!(StatusCode::InvalidArguments, err.status_code());
        }
        for data_type in [
            ConcreteDataType::string_datatype(),
            ConcreteDataType::json_datatype(),
        ] {
            let schema = ColumnSchema::new("payload", data_type, true);
            let mut def = try_as_column_def(&schema, false).unwrap();
            def.options
                .get_or_insert_with(ColumnOptions::default)
                .options
                .insert(
                    PATH_INDEX_GRPC_KEY.to_string(),
                    r#"{"granularity":10240}"#.to_string(),
                );
            let err = try_as_column_schema(&def).unwrap_err();
            assert!(matches!(err, error::Error::InvalidColumnPathIndex { .. }));
            assert_eq!(StatusCode::InvalidArguments, err.status_code());
        }

        let schema = try_as_column_schema(&valid).unwrap();
        assert!(try_as_column_def(&schema, true).is_err());
        assert!(try_as_column_def(&schema.with_time_index(true), false).is_err());
        let malformed = ColumnSchema::new(
            "payload",
            ConcreteDataType::json2(JsonNativeType::object()),
            true,
        )
        .with_metadata(HashMap::from([(
            PATH_INDEX_KEY.to_string(),
            "not json".to_string(),
        )]));
        let err = try_as_column_def(&malformed, false).unwrap_err();
        assert!(matches!(err, error::Error::InvalidColumnPathIndex { .. }));
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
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
