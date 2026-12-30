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

//! Dispatches built-in planning and shares column metadata policy.

mod bloom;
mod fulltext;
mod inverted;

use std::sync::Arc;

use common_error::ext::BoxedError;
use index::target::{IndexTarget, JsonPathTarget};

use crate::config::{
    BloomFilterConfig, CreateMode, FulltextIndexConfig, IndexBuildMode, InvertedIndexConfig,
    JsonPathIndexConfig,
};
use crate::sst::file::FileMeta;
use crate::sst::index::IndexBuildType;
use crate::sst::index::handler::builtin::bloom::BloomPlan;
use crate::sst::index::handler::builtin::fulltext::FulltextPlan;
use crate::sst::index::handler::builtin::inverted::InvertedPlan;
use crate::sst::index::handler::{
    IndexKindHandler, PlanContext, PlanEntry, PlanScope, PlannedIndex,
};
use crate::sst::index::kind::IndexKind;

/// Configuration for one of the existing file-level built-in creators.
#[derive(Debug, Clone)]
pub(crate) enum BuiltinIndexHandler {
    Inverted {
        config: InvertedIndexConfig,
        default_mode: IndexBuildMode,
    },
    Fulltext {
        config: FulltextIndexConfig,
        default_mode: IndexBuildMode,
    },
    Bloom {
        config: BloomFilterConfig,
        json_path_index: JsonPathIndexConfig,
        default_mode: IndexBuildMode,
    },
}

impl IndexKindHandler for BuiltinIndexHandler {
    fn kinds(&self) -> &[IndexKind] {
        match self {
            Self::Inverted { .. } => &[IndexKind::Inverted],
            Self::Fulltext { .. } => &[IndexKind::Fulltext],
            Self::Bloom { .. } => &[IndexKind::Bloom],
        }
    }

    fn validate(&self, _context: &PlanContext<'_>) -> Result<(), BoxedError> {
        // Built-in options retain their existing schema/build-time validation.
        // Planning here would make region creation reject inputs it previously accepted.
        Ok(())
    }

    fn plan(&self, context: &PlanContext<'_>) -> Result<Option<Arc<dyn PlannedIndex>>, BoxedError> {
        self.plan_in_scope(context, PlanScope::Enabled)
    }

    fn plan_in_scope(
        &self,
        context: &PlanContext<'_>,
        scope: PlanScope,
    ) -> Result<Option<Arc<dyn PlannedIndex>>, BoxedError> {
        match self {
            Self::Inverted {
                config,
                default_mode,
            } => InvertedPlan::plan(config, *default_mode, scope, context)
                .map(|plan| plan.map(|plan| plan as Arc<dyn PlannedIndex>)),
            Self::Fulltext {
                config,
                default_mode,
            } => FulltextPlan::plan(config, *default_mode, scope, context),
            Self::Bloom {
                config,
                json_path_index,
                default_mode,
            } => BloomPlan::plan(config, json_path_index, *default_mode, scope, context),
        }
    }
}

/// Resolves whether a built-in index is created in this planning scope.
pub(crate) fn created_in_scope(
    create_on_flush: CreateMode,
    create_on_compaction: CreateMode,
    build_type: &IndexBuildType,
    default_mode: IndexBuildMode,
    scope: PlanScope,
) -> bool {
    match scope {
        PlanScope::All => true,
        PlanScope::Enabled => match build_type {
            IndexBuildType::Flush => create_on_flush.auto(),
            IndexBuildType::Compact => create_on_compaction.auto(),
            IndexBuildType::Manual | IndexBuildType::SchemaChange => true,
        },
        PlanScope::Mode(mode) => match build_type {
            IndexBuildType::Flush => create_on_flush.resolve(default_mode) == Some(mode),
            IndexBuildType::Compact => create_on_compaction.resolve(default_mode) == Some(mode),
            // Repairs and schema changes always plan a complete rebuild.
            IndexBuildType::Manual | IndexBuildType::SchemaChange => true,
        },
    }
}

fn json_path_indexes<'a>(
    kind: IndexKind,
    targets: impl Iterator<Item = &'a IndexTarget> + 'a,
) -> Box<dyn Iterator<Item = (IndexKind, &'a JsonPathTarget)> + 'a> {
    Box::new(targets.filter_map(move |target| match target {
        IndexTarget::JsonPath(path) => Some((kind, path)),
        IndexTarget::ColumnId(_) | IndexTarget::JsonPathSet(_) => None,
    }))
}

fn target_column_id(target: &IndexTarget) -> store_api::storage::ColumnId {
    match target {
        IndexTarget::ColumnId(id) | IndexTarget::JsonPathSet(id) => *id,
        IndexTarget::JsonPath(path) => path.column_id(),
    }
}

fn normalize_entries(entries: &mut Vec<PlanEntry>) {
    entries.sort_by_key(|entry| (entry.column_id, entry.format_version));
    entries.dedup_by(|a, b| {
        if a.column_id == b.column_id {
            b.format_version = b.format_version.max(a.format_version);
            true
        } else {
            false
        }
    });
}

/// A background pass can repair only its own targets. In particular a missing
/// synchronous or disabled index must not trigger another background upload.
fn builtin_is_current<'a>(
    file: &FileMeta,
    context: &PlanContext<'_>,
    kind: IndexKind,
    mut targets: impl Iterator<
        Item = (
            &'a IndexTarget,
            Option<&'a datatypes::schema::FulltextOptions>,
        ),
    >,
) -> bool {
    use crate::sst::index::fulltext_index::{FULLTEXT_BLOOM_VERSION, FULLTEXT_NATIVE_VERSION};
    use datatypes::schema::FulltextBackend;

    if matches!(
        context.build_type,
        IndexBuildType::Manual | IndexBuildType::SchemaChange
    ) {
        return file.is_index_consistent_with_region(
            &context.metadata.column_metadatas,
            context.index_options,
        );
    }
    let kind = kind.index_type();
    let built: std::collections::HashMap<_, _> = file
        .indexes
        .iter()
        .filter(|index| index.created_indexes.contains(&kind))
        .map(|index| ((index.column_id, index.json_path.as_deref()), index))
        .collect();
    targets.all(|(target, options)| {
        let (id, path) = match target {
            IndexTarget::JsonPathSet(id) => return file.json_path_set_bloom_columns.contains(id),
            IndexTarget::ColumnId(id) => (*id, None),
            IndexTarget::JsonPath(path) => (path.column_id(), Some(path.path())),
        };
        let native = options.is_some_and(|opts| opts.backend != FulltextBackend::Bloom);
        let Some(index) = built.get(&(id, path)) else {
            return (path.is_some() || native)
                && file.json_path_index_skips.iter().any(|skip| {
                    skip.column_id == id
                        && skip.index_type == kind
                        && skip.path == path.unwrap_or_default()
                });
        };
        match options {
            None => true,
            Some(opts) if native => {
                index.fulltext_bloom_version == FULLTEXT_NATIVE_VERSION
                    && (!opts.positions || index.fulltext_positions)
            }
            Some(_) => index.fulltext_bloom_version >= FULLTEXT_BLOOM_VERSION,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::region::options::IndexOptions;
    use crate::test_util::sst_util;

    #[test]
    fn test_path_set_uses_root_column_but_is_not_preflighted_as_a_hint() {
        let column = IndexTarget::ColumnId(7);
        let path = IndexTarget::new_json_path(7, vec!["field".into()]).unwrap();
        let path_set = IndexTarget::JsonPathSet(7);
        let targets = [column, path.clone(), path_set];

        assert_eq!(target_column_id(&targets[0]), 7);
        assert_eq!(target_column_id(&targets[1]), 7);
        assert_eq!(target_column_id(&targets[2]), 7);
        assert_eq!(
            json_path_indexes(IndexKind::Bloom, targets.iter()).collect::<Vec<_>>(),
            vec![(
                IndexKind::Bloom,
                match &path {
                    IndexTarget::JsonPath(path) => path,
                    _ => panic!("expected JSON path target"),
                },
            )]
        );
    }

    #[test]
    fn test_builtin_validation_preserves_build_time_option_errors() {
        for (handler, key) in [
            (
                BuiltinIndexHandler::Fulltext {
                    config: FulltextIndexConfig::default(),
                    default_mode: IndexBuildMode::Sync,
                },
                datatypes::schema::FULLTEXT_KEY,
            ),
            (
                BuiltinIndexHandler::Bloom {
                    config: BloomFilterConfig::default(),
                    json_path_index: JsonPathIndexConfig::default(),
                    default_mode: IndexBuildMode::Sync,
                },
                datatypes::schema::SKIPPING_INDEX_KEY,
            ),
        ] {
            let mut metadata = sst_util::sst_region_metadata();
            let column = metadata
                .column_metadatas
                .iter_mut()
                .find(|column| column.semantic_type == api::v1::SemanticType::Field)
                .unwrap();
            column.column_schema =
                column
                    .column_schema
                    .clone()
                    .with_metadata(std::collections::HashMap::from([(
                        key.to_string(),
                        "invalid json".to_string(),
                    )]));
            let metadata = Arc::new(metadata);
            let options = IndexOptions::default();
            let context = PlanContext {
                metadata: &metadata,
                index_options: &options,
                build_type: IndexBuildType::Flush,
                existing_indexes: &[],
            };
            assert!(handler.validate(&context).is_ok());
            assert!(handler.plan(&context).is_err());
        }
    }

    #[test]
    fn test_builtin_planning_reports_invalid_options() {
        for (handler, key) in [
            (
                BuiltinIndexHandler::Fulltext {
                    config: FulltextIndexConfig::default(),
                    default_mode: IndexBuildMode::Sync,
                },
                datatypes::schema::FULLTEXT_KEY,
            ),
            (
                BuiltinIndexHandler::Bloom {
                    config: BloomFilterConfig::default(),
                    json_path_index: JsonPathIndexConfig::default(),
                    default_mode: IndexBuildMode::Sync,
                },
                datatypes::schema::SKIPPING_INDEX_KEY,
            ),
        ] {
            let mut metadata = sst_util::sst_region_metadata();
            let column = metadata
                .column_metadatas
                .iter_mut()
                .find(|column| column.semantic_type == api::v1::SemanticType::Field)
                .unwrap();
            column.column_schema =
                column
                    .column_schema
                    .clone()
                    .with_metadata(std::collections::HashMap::from([(
                        key.to_string(),
                        "invalid json".to_string(),
                    )]));
            let metadata = Arc::new(metadata);
            let options = IndexOptions::default();
            let context = PlanContext {
                metadata: &metadata,
                index_options: &options,
                build_type: IndexBuildType::Flush,
                existing_indexes: &[],
            };
            assert!(handler.plan(&context).is_err());
        }
    }

    #[test]
    fn test_flush_plans_json_path_set_independently_from_bloom() {
        use datatypes::schema::SkippingIndexOptions;

        let (mut metadata, _) = sst_util::new_json2_record_batch().unwrap();
        Arc::make_mut(&mut metadata).column_metadatas[0]
            .column_schema
            .set_path_index_options(&SkippingIndexOptions::default())
            .unwrap();
        let options = IndexOptions::default();
        let context = PlanContext {
            metadata: &metadata,
            index_options: &options,
            build_type: IndexBuildType::Flush,
            existing_indexes: &[],
        };

        let plan_for = |bloom: CreateMode, json_path: CreateMode, scope| {
            let bloom_config = BloomFilterConfig {
                create_on_flush: bloom,
                ..Default::default()
            };
            let json_config = JsonPathIndexConfig {
                create_on_flush: json_path,
                ..Default::default()
            };
            let handler = BuiltinIndexHandler::Bloom {
                config: bloom_config,
                json_path_index: json_config,
                default_mode: IndexBuildMode::Sync,
            };
            handler.plan_in_scope(&context, scope).unwrap()
        };

        // A flush no longer defers the remainder path-set target.
        let plan = plan_for(CreateMode::Auto, CreateMode::Auto, PlanScope::Enabled).unwrap();
        assert_eq!(plan.entries().len(), 1);
        assert_eq!(plan.entries()[0].column_id, 0);
        assert_eq!(plan.entries()[0].kind, IndexKind::Bloom);

        // Disabling Bloom does not disable the JSON path-set index.
        assert!(plan_for(CreateMode::Disable, CreateMode::Auto, PlanScope::Enabled).is_some());
        // Disabling the JSON path index suppresses its path-set target.
        assert!(plan_for(CreateMode::Auto, CreateMode::Disable, PlanScope::Enabled).is_none());
        assert!(plan_for(CreateMode::Disable, CreateMode::Disable, PlanScope::Enabled).is_none());
    }

    #[test]
    fn test_builtin_plan_scope_resolves_create_modes() {
        use datatypes::schema::SkippingIndexOptions;

        let (mut metadata, _) = sst_util::new_json2_record_batch().unwrap();
        Arc::make_mut(&mut metadata).column_metadatas[0]
            .column_schema
            .set_path_index_options(&SkippingIndexOptions::default())
            .unwrap();
        let options = IndexOptions::default();
        let json_config = JsonPathIndexConfig {
            create_on_flush: CreateMode::Async,
            ..Default::default()
        };
        let handler = BuiltinIndexHandler::Bloom {
            config: BloomFilterConfig::default(),
            json_path_index: json_config,
            default_mode: IndexBuildMode::Sync,
        };
        let context = PlanContext {
            metadata: &metadata,
            index_options: &options,
            build_type: IndexBuildType::Flush,
            existing_indexes: &[],
        };

        assert!(
            handler
                .plan_in_scope(&context, PlanScope::Mode(IndexBuildMode::Sync))
                .unwrap()
                .is_none()
        );
        assert!(
            handler
                .plan_in_scope(&context, PlanScope::Mode(IndexBuildMode::Async))
                .unwrap()
                .is_some()
        );
        // A manual rebuild ignores the phase create mode.
        let manual = PlanContext {
            build_type: IndexBuildType::Manual,
            ..context
        };
        assert!(
            handler
                .plan_in_scope(&manual, PlanScope::Mode(IndexBuildMode::Sync))
                .unwrap()
                .is_some()
        );
        assert!(
            handler
                .plan_in_scope(&manual, PlanScope::All)
                .unwrap()
                .is_some()
        );
    }
}
