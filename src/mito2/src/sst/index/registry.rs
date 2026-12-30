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

//! Ordered registration and planning of index implementations.

use std::sync::Arc;

use common_error::ext::BoxedError;
use common_telemetry::warn;
use snafu::{IntoError, ResultExt};
use store_api::metadata::RegionMetadataRef;

use crate::config::{
    BloomFilterConfig, CreateMode, FulltextIndexConfig, IndexBuildMode, InvertedIndexConfig,
    JsonPathIndexConfig, MitoConfig,
};
use crate::error::{Error, ExternalSnafu, InvalidConfigSnafu};
use crate::region::options::IndexOptions;
use crate::sst::file::{FileMeta, IndexType};
use crate::sst::index::IndexBuildType;
use crate::sst::index::handler::builtin::BuiltinIndexHandler;
use crate::sst::index::handler::{
    IndexKindHandler, IndexKindProviderRef, PlanContext, PlanEntry, PlanScope, PlannedIndex,
};
use crate::sst::index::kind::{ExtensionIndexKind, IndexKind};

/// Shared registry installed by the engine and its embedding application.
pub type IndexRegistryRef = Arc<IndexRegistry>;

/// One handler's planning result, retained until all handlers of the pass ran.
type HandlerPlan = Result<Option<Arc<dyn PlannedIndex>>, BoxedError>;

/// Per-phase create modes of the four built-in indexes, in the order
/// inverted, full-text, bloom and JSON path-set.
#[derive(Debug, Clone, Copy)]
struct BuiltinCreateModes {
    flush: [CreateMode; 4],
    compact: [CreateMode; 4],
}

/// One handler per owner; related algorithms may share one creator and row traversal.
#[derive(Debug, Clone)]
pub struct IndexRegistry {
    handlers: Vec<Arc<dyn IndexKindHandler>>,
    /// Engine-wide default build mode followed by [`CreateMode::Auto`].
    default_mode: IndexBuildMode,
    /// Build side this registry plans: synchronous by default, asynchronous
    /// after [`Self::background`].
    mode: IndexBuildMode,
    create_modes: BuiltinCreateModes,
}

impl IndexRegistry {
    /// Registers the existing built-in creators in their established order.
    pub fn new(
        inverted: InvertedIndexConfig,
        fulltext: FulltextIndexConfig,
        bloom: BloomFilterConfig,
    ) -> Self {
        Self::new_with_modes(
            inverted,
            fulltext,
            bloom,
            JsonPathIndexConfig::default(),
            IndexBuildMode::default(),
        )
    }

    /// Registers the built-in creators with per-phase create modes.
    ///
    /// `default` is the engine-wide build mode that [`CreateMode::Auto`]
    /// follows. The returned registry plans the synchronous side of a split
    /// build; [`Self::background`] returns a shallow clone that plans the
    /// asynchronous side.
    pub fn new_with_modes(
        inverted: InvertedIndexConfig,
        fulltext: FulltextIndexConfig,
        bloom: BloomFilterConfig,
        json_path_index: JsonPathIndexConfig,
        default: IndexBuildMode,
    ) -> Self {
        let create_modes = BuiltinCreateModes {
            flush: [
                inverted.create_on_flush,
                fulltext.create_on_flush,
                bloom.create_on_flush,
                json_path_index.create_on_flush,
            ],
            compact: [
                inverted.create_on_compaction,
                fulltext.create_on_compaction,
                bloom.create_on_compaction,
                json_path_index.create_on_compaction,
            ],
        };
        Self {
            handlers: vec![
                Arc::new(BuiltinIndexHandler::Inverted {
                    config: inverted,
                    default_mode: default,
                }),
                Arc::new(BuiltinIndexHandler::Fulltext {
                    config: fulltext,
                    default_mode: default,
                }),
                Arc::new(BuiltinIndexHandler::Bloom {
                    config: bloom,
                    json_path_index,
                    default_mode: default,
                }),
            ],
            default_mode: default,
            mode: IndexBuildMode::Sync,
            create_modes,
        }
    }

    /// Returns a shallow clone that plans only asynchronous indexes.
    ///
    /// Manual and schema-change rebuilds still plan every configured index.
    pub fn background(&self) -> Self {
        let mut background = self.clone();
        background.mode = IndexBuildMode::Async;
        background
    }

    /// Async builds retain blobs owned by other policies. Scalar Bloom and
    /// JSON path sets share a kind, so even disabling just one can otherwise
    /// drop its blobs when catching up a file written in another phase.
    pub(crate) fn preserves_other_indexes(&self, build_type: &IndexBuildType) -> bool {
        let modes = match build_type {
            IndexBuildType::Flush => &self.create_modes.flush,
            IndexBuildType::Compact => &self.create_modes.compact,
            IndexBuildType::Manual | IndexBuildType::SchemaChange => return false,
        };
        let mut has_sync = false;
        let mut has_async = false;
        for mode in modes {
            match mode.resolve(self.default_mode) {
                Some(IndexBuildMode::Sync) => has_sync = true,
                Some(IndexBuildMode::Async) => has_async = true,
                None => {}
            }
        }
        has_async
            && (has_sync
                || modes[2].resolve(self.default_mode) != modes[3].resolve(self.default_mode))
    }

    /// Assembles the configured built-ins and the injected provider.
    ///
    /// The returned registry plans the synchronous side; use [`Self::background`]
    /// for the asynchronous side of a split build.
    pub(crate) fn from_config(
        config: &MitoConfig,
        provider: Option<IndexKindProviderRef>,
    ) -> crate::error::Result<Self> {
        Self::new_with_modes(
            config.inverted_index.clone(),
            config.fulltext_index.clone(),
            config.bloom_filter_index.clone(),
            config.json_path_index.clone(),
            config.index.build_mode,
        )
        .with_provider(provider)
        .with_context(|_| ExternalSnafu {
            context: "registering index handlers".to_string(),
        })
    }

    /// Adds the embedding application's handlers after the built-in configuration.
    pub fn with_provider(
        mut self,
        provider: Option<IndexKindProviderRef>,
    ) -> Result<Self, BoxedError> {
        if let Some(provider) = provider {
            for handler in provider.handlers() {
                self.register(handler)?;
            }
        }
        Ok(self)
    }

    /// Validates required providers and their options before creating a new region.
    /// Built-in handlers preserve their existing schema/build-time validation.
    pub fn validate(&self, context: &PlanContext<'_>) -> Result<(), BoxedError> {
        self.validate_schema_kinds(context.metadata)?;
        for handler in &self.handlers {
            handler.validate(context)?;
        }
        Ok(())
    }

    /// Installs a handler, rejecting empty or overlapping kind ownership.
    pub fn register(&mut self, handler: Arc<dyn IndexKindHandler>) -> Result<(), BoxedError> {
        self.validate_registration(handler.kinds())?;
        self.handlers.push(handler);
        self.handlers
            .sort_by_key(|handler| handler.kinds().iter().min().copied());
        Ok(())
    }

    /// Rejects required extension indexes whose implementation is unavailable.
    /// Checks current schema options and both file-level and column-level metadata.
    pub fn validate_required_kinds<'a>(
        &self,
        metadata: &RegionMetadataRef,
        files: impl IntoIterator<Item = &'a FileMeta>,
    ) -> Result<(), BoxedError> {
        self.validate_schema_kinds(metadata)?;
        self.validate_file_kinds(files)
    }

    /// Reports unavailable sketches without blocking compaction after a downgrade.
    /// Logs each missing kind at most once for this input group.
    pub(crate) fn warn_missing_compaction_handlers<'a>(
        &self,
        metadata: &RegionMetadataRef,
        files: impl IntoIterator<Item = &'a FileMeta>,
    ) {
        let missing = ExtensionIndexKind::ALL
            .map(|kind| !self.has_handler(IndexKind::Extension(kind).index_type()));
        if !missing.iter().any(|missing| *missing) {
            return;
        }
        let mut requested = ExtensionIndexKind::ALL.map(|kind| {
            metadata.column_metadatas.iter().any(|column| {
                column
                    .column_schema
                    .metadata()
                    .contains_key(kind.required_metadata_key())
            })
        });
        for file in files {
            for (position, kind) in ExtensionIndexKind::ALL.iter().enumerate() {
                if missing[position] && !requested[position] {
                    let index_type = IndexKind::Extension(*kind).index_type();
                    requested[position] = file.available_indexes.contains(&index_type)
                        || file
                            .indexes
                            .iter()
                            .any(|column| column.created_indexes.contains(&index_type));
                }
            }
        }
        for (position, kind) in ExtensionIndexKind::ALL.iter().enumerate() {
            if missing[position] && requested[position] {
                warn!(
                    "Compacting without unavailable sketch provider, region_id: {}, kind: {}; output will omit this sketch",
                    metadata.region_id,
                    kind.as_str()
                );
            }
        }
    }

    /// Rejects unavailable implementations for indexes being replaced.
    fn validate_file_kinds<'a>(
        &self,
        files: impl IntoIterator<Item = &'a FileMeta>,
    ) -> Result<(), BoxedError> {
        for file in files {
            for kind in file.available_indexes.iter().chain(
                file.indexes
                    .iter()
                    .flat_map(|column| &column.created_indexes),
            ) {
                self.validate_required_kind(*kind)?;
            }
        }
        Ok(())
    }

    /// Prepares each handler once. Construction failures retain the existing
    /// built-in test panic and production skip policy. Other failures are retained
    /// for the caller to check before publishing rebuilt indexes. Required-provider
    /// validation belongs to the operation entry point, before calling this method.
    pub fn plan(&self, context: &PlanContext<'_>) -> IndexBuildPlan {
        let include = |kinds: &[IndexKind]| {
            context.build_type != IndexBuildType::Flush
                || kinds.iter().all(|kind| kind.is_builtin())
        };
        let rebuilding = matches!(
            context.build_type,
            IndexBuildType::Manual | IndexBuildType::SchemaChange
        );
        let base_scope = if rebuilding {
            PlanScope::All
        } else {
            PlanScope::Mode(self.mode)
        };

        let mut results: Vec<Option<HandlerPlan>> =
            (0..self.handlers.len()).map(|_| None).collect();

        // Plan extension handlers first: an output file that also carries an
        // extension index keeps the legacy synchronous full build so a later
        // background replacement cannot erase its extension blobs.
        let mut has_extension_plan = false;
        for (position, handler) in self.handlers.iter().enumerate() {
            if !include(handler.kinds()) || handler.kinds().iter().any(|kind| kind.is_builtin()) {
                continue;
            }
            let result = Self::plan_handler(handler.as_ref(), context, PlanScope::All);
            if matches!(result, Ok(Some(_))) {
                has_extension_plan = true;
            }
            results[position] = Some(result);
        }
        let builtin_scope =
            if has_extension_plan && !rebuilding && matches!(self.mode, IndexBuildMode::Sync) {
                PlanScope::Enabled
            } else {
                base_scope
            };
        for (position, handler) in self.handlers.iter().enumerate() {
            if !include(handler.kinds()) || !handler.kinds().iter().all(|kind| kind.is_builtin()) {
                continue;
            }
            results[position] = Some(Self::plan_handler(handler.as_ref(), context, builtin_scope));
        }
        self.collect_plans(context, results)
    }

    /// Plans extension sidecars for a Narthex samples file.
    ///
    /// Narthex sidecars carry only extension indexes, so neither flush nor compaction
    /// may use the format-agnostic [`Self::plan`] entry point.
    pub(crate) fn plan_narthex_sample_indexes(
        &self,
        metadata: &RegionMetadataRef,
        index_options: &IndexOptions,
        build_type: IndexBuildType,
    ) -> IndexBuildPlan {
        let context = PlanContext {
            metadata,
            index_options,
            build_type,
            existing_indexes: &[],
        };
        self.plan_matching(&context, |kinds| {
            kinds.iter().all(|kind| !kind.is_builtin())
        })
    }

    fn plan_matching(
        &self,
        context: &PlanContext<'_>,
        include: impl Fn(&[IndexKind]) -> bool,
    ) -> IndexBuildPlan {
        let results = self
            .handlers
            .iter()
            .map(|handler| {
                include(handler.kinds())
                    .then(|| Self::plan_handler(handler.as_ref(), context, PlanScope::All))
            })
            .collect();
        self.collect_plans(context, results)
    }

    fn plan_handler(
        handler: &dyn IndexKindHandler,
        context: &PlanContext<'_>,
        scope: PlanScope,
    ) -> HandlerPlan {
        handler.plan_in_scope(context, scope).and_then(|plan| {
            if let Some(plan) = &plan {
                Self::validate_plan(handler, plan.as_ref())?;
            }
            Ok(plan)
        })
    }

    fn collect_plans(
        &self,
        context: &PlanContext<'_>,
        results: Vec<Option<HandlerPlan>>,
    ) -> IndexBuildPlan {
        let mut planned = Vec::new();
        let mut failure = None;
        for (handler, result) in self.handlers.iter().zip(results) {
            let Some(result) = result else {
                continue;
            };
            match result {
                Ok(Some(plan)) => planned.push(plan),
                Ok(None) => {}
                Err(err) => {
                    Self::record_planning_error(handler.as_ref(), context, err, &mut failure);
                }
            }
        }
        IndexBuildPlan { planned, failure }
    }

    fn validate_registration(&self, kinds: &[IndexKind]) -> Result<(), BoxedError> {
        if kinds.is_empty()
            || kinds
                .iter()
                .enumerate()
                .any(|(i, kind)| kinds[..i].contains(kind))
        {
            return Err(BoxedError::new(
                InvalidConfigSnafu {
                    reason: "index handler kinds must be nonempty and unique",
                }
                .build(),
            ));
        }
        if kinds.iter().any(|kind| kind.is_builtin()) && kinds.iter().any(|kind| !kind.is_builtin())
        {
            return Err(BoxedError::new(
                InvalidConfigSnafu {
                    reason: "index handler cannot mix built-in and extension kinds",
                }
                .build(),
            ));
        }
        if kinds.iter().any(|kind| self.has_handler(kind.index_type())) {
            return Err(BoxedError::new(
                InvalidConfigSnafu {
                    reason: "index handler kind is already registered",
                }
                .build(),
            ));
        }
        Ok(())
    }

    fn has_handler(&self, kind: IndexType) -> bool {
        self.handlers.iter().any(|handler| {
            handler
                .kinds()
                .iter()
                .any(|owned| owned.index_type() == kind)
        })
    }

    fn validate_plan(
        handler: &dyn IndexKindHandler,
        plan: &dyn PlannedIndex,
    ) -> Result<(), BoxedError> {
        let kinds = plan.kinds();
        if kinds.is_empty()
            || kinds
                .iter()
                .enumerate()
                .any(|(i, kind)| kinds[..i].contains(kind) || !handler.kinds().contains(kind))
            || plan
                .entries()
                .iter()
                .any(|entry| !kinds.contains(&entry.kind))
        {
            return Err(BoxedError::new(
                InvalidConfigSnafu {
                    reason: "index plan kinds must be nonempty, unique, owned by the handler, and include every entry kind",
                }
                .build(),
            ));
        }
        Ok(())
    }

    fn record_planning_error(
        handler: &dyn IndexKindHandler,
        context: &PlanContext<'_>,
        err: BoxedError,
        failure: &mut Option<Arc<Error>>,
    ) {
        if handler.kinds().iter().all(|kind| kind.is_builtin()) && cfg!(any(test, feature = "test"))
        {
            panic!(
                "Failed to prepare built-in index, region_id: {}, err: {err}",
                context.metadata.region_id
            );
        }
        warn!(err; "Failed to prepare index, region_id: {}, kinds: {:?}", context.metadata.region_id, handler.kinds());
        failure.get_or_insert_with(|| {
            Arc::new(
                ExternalSnafu {
                    context: "index planning".to_string(),
                }
                .into_error(err),
            )
        });
    }

    pub(crate) fn validate_schema_kinds(
        &self,
        metadata: &RegionMetadataRef,
    ) -> Result<(), BoxedError> {
        for column in &metadata.column_metadatas {
            let schema = &column.column_schema;
            for kind in ExtensionIndexKind::ALL {
                if schema.metadata().contains_key(kind.required_metadata_key()) {
                    self.validate_required_kind(IndexKind::Extension(kind).index_type())?;
                }
            }
        }
        Ok(())
    }

    fn validate_required_kind(&self, kind: IndexType) -> Result<(), BoxedError> {
        if ExtensionIndexKind::ALL
            .iter()
            .any(|extension| IndexKind::Extension(*extension).index_type() == kind)
            && !self.has_handler(kind)
        {
            return Err(BoxedError::new(
                InvalidConfigSnafu {
                    reason: format!("required index {kind:?} has no registered handler"),
                }
                .build(),
            ));
        }
        Ok(())
    }
}

/// Typed plans retained across output files of one operation.
#[derive(Debug, Clone, Default)]
pub struct IndexBuildPlan {
    planned: Vec<Arc<dyn PlannedIndex>>,
    failure: Option<Arc<Error>>,
}

impl IndexBuildPlan {
    /// Reports preparation failure separately from a successful empty plan.
    pub fn check_success(&self) -> Result<(), Arc<Error>> {
        self.failure.clone().map_or(Ok(()), Err)
    }

    /// Plans in execution order, grouped by owner rather than by column.
    pub fn planned(&self) -> &[Arc<dyn PlannedIndex>] {
        &self.planned
    }

    /// Whether no handler requested work, including metadata-only maintenance.
    pub fn is_empty(&self) -> bool {
        self.planned.is_empty()
    }

    /// All requested column formats.
    pub fn entries(&self) -> impl Iterator<Item = &PlanEntry> {
        self.planned.iter().flat_map(|plan| plan.entries())
    }

    /// Whether any planned implementation can reuse persisted input indexes.
    pub fn needs_input_reuse(&self) -> bool {
        self.planned.iter().any(|plan| plan.needs_input_reuse())
    }

    /// Whether every handler considers the published file current.
    pub fn is_current(&self, file: &FileMeta, context: &PlanContext<'_>) -> bool {
        let rebuilding = matches!(
            context.build_type,
            IndexBuildType::Manual | IndexBuildType::SchemaChange
        );
        // After the last JSON path index is disabled, the SST may still contain it.
        // With no built-in plan to check the file, rebuild checks it here.
        if rebuilding
            && !self
                .planned
                .iter()
                .any(|plan| plan.kinds().iter().any(|kind| kind.is_builtin()))
            && !file.is_index_consistent_with_region(
                &context.metadata.column_metadatas,
                context.index_options,
            )
        {
            return false;
        }
        let has_removed_extensions = rebuilding
            && ExtensionIndexKind::ALL.iter().any(|kind| {
                let index_type = IndexKind::Extension(*kind).index_type();
                let configured = |column_id| {
                    context
                        .metadata
                        .column_by_id(column_id)
                        .is_some_and(|column| {
                            column
                                .column_schema
                                .metadata()
                                .contains_key(kind.required_metadata_key())
                        })
                };
                let mut has_column_descriptor = false;
                for column in &file.indexes {
                    if column.created_indexes.contains(&index_type) {
                        has_column_descriptor = true;
                        if !configured(column.column_id) {
                            return true;
                        }
                    }
                }
                // Legacy file-level descriptors cannot identify individual columns.
                !has_column_descriptor
                    && file.available_indexes.contains(&index_type)
                    && !context.metadata.column_metadatas.iter().any(|column| {
                        column
                            .column_schema
                            .metadata()
                            .contains_key(kind.required_metadata_key())
                    })
            });
        self.failure.is_none()
            && !has_removed_extensions
            && self
                .planned
                .iter()
                .all(|plan| plan.is_current(file, context))
    }
}

#[cfg(test)]
mod tests {
    use store_api::storage::ColumnId;

    use super::*;
    use crate::sst::index::kind::ExtensionIndexKind;

    #[derive(Debug)]
    struct TestHandler(Vec<IndexKind>);

    impl IndexKindHandler for TestHandler {
        fn kinds(&self) -> &[IndexKind] {
            &self.0
        }

        fn validate(&self, _: &PlanContext<'_>) -> Result<(), BoxedError> {
            Ok(())
        }

        fn plan(&self, _: &PlanContext<'_>) -> Result<Option<Arc<dyn PlannedIndex>>, BoxedError> {
            Ok(None)
        }
    }

    #[derive(Debug)]
    struct TestPlan {
        kinds: Vec<IndexKind>,
        entries: Vec<PlanEntry>,
    }

    #[async_trait::async_trait]
    impl PlannedIndex for TestPlan {
        fn kinds(&self) -> &[IndexKind] {
            &self.kinds
        }
        fn entries(&self) -> &[PlanEntry] {
            &self.entries
        }
        async fn build(
            &self,
            _: &crate::sst::index::handler::BuildContext<'_>,
        ) -> Result<Option<Box<dyn crate::sst::index::handler::IndexCreator>>, BoxedError> {
            unreachable!("admission must not construct creators")
        }

        fn is_current(&self, _: &FileMeta, _: &PlanContext<'_>) -> bool {
            false
        }
    }

    #[test]
    fn test_registration_preserves_grouped_owner_and_rejects_overlap() {
        let mut registry =
            IndexRegistry::new(Default::default(), Default::default(), Default::default());
        let kinds = vec![
            IndexKind::Extension(ExtensionIndexKind::Hll),
            IndexKind::Extension(ExtensionIndexKind::Kll),
            IndexKind::Extension(ExtensionIndexKind::Mg),
        ];
        registry
            .register(Arc::new(TestHandler(kinds.clone())))
            .unwrap();
        assert_eq!(registry.handlers.len(), 4);
        assert_eq!(registry.handlers[3].kinds(), kinds);
        for invalid in [vec![], vec![kinds[0]], vec![IndexKind::Fulltext]] {
            assert!(registry.register(Arc::new(TestHandler(invalid))).is_err());
            assert_eq!(registry.handlers.len(), 4);
        }
    }

    #[test]
    fn test_registration_rejects_duplicates_within_one_owner() {
        let mut registry =
            IndexRegistry::new(Default::default(), Default::default(), Default::default());
        let kind = IndexKind::Extension(ExtensionIndexKind::Hll);
        assert!(
            registry
                .register(Arc::new(TestHandler(vec![kind, kind])))
                .is_err()
        );
        assert_eq!(registry.handlers.len(), 3);
    }

    #[derive(Debug)]
    struct PlannedHandler {
        owned: Vec<IndexKind>,
        plan: Arc<TestPlan>,
    }

    impl IndexKindHandler for PlannedHandler {
        fn kinds(&self) -> &[IndexKind] {
            &self.owned
        }

        fn validate(&self, _: &PlanContext<'_>) -> Result<(), BoxedError> {
            Ok(())
        }

        fn plan(&self, _: &PlanContext<'_>) -> Result<Option<Arc<dyn PlannedIndex>>, BoxedError> {
            Ok(Some(self.plan.clone()))
        }
    }

    #[test]
    fn flush_plans_extensions_only_for_sample_files() {
        let kind = IndexKind::Extension(ExtensionIndexKind::Kll);
        let mut registry =
            IndexRegistry::new(Default::default(), Default::default(), Default::default());
        registry.handlers.clear();
        registry
            .register(Arc::new(PlannedHandler {
                owned: vec![kind],
                plan: Arc::new(TestPlan {
                    kinds: vec![kind],
                    entries: vec![PlanEntry {
                        column_id: 0,
                        kind,
                        format_version: 1,
                    }],
                }),
            }))
            .unwrap();
        let metadata = Arc::new(crate::test_util::sst_util::sst_region_metadata());
        let options = IndexOptions::default();
        let context = PlanContext {
            metadata: &metadata,
            index_options: &options,
            build_type: IndexBuildType::Flush,
            existing_indexes: &[],
        };
        assert!(registry.plan(&context).is_empty());
        let plan = registry.plan_narthex_sample_indexes(&metadata, &options, IndexBuildType::Flush);
        plan.check_success().unwrap();
        assert_eq!(
            plan.entries().map(|entry| entry.kind).collect::<Vec<_>>(),
            [kind]
        );
    }

    #[test]
    fn test_plans_validate_ownership_without_removing_valid_plans() {
        let hll = IndexKind::Extension(ExtensionIndexKind::Hll);
        let kll = IndexKind::Extension(ExtensionIndexKind::Kll);
        let metadata = Arc::new(crate::test_util::sst_util::sst_region_metadata());
        let options = Default::default();
        let context = PlanContext {
            metadata: &metadata,
            index_options: &options,
            build_type: crate::sst::index::IndexBuildType::Compact,
            existing_indexes: &[],
        };
        for (kinds, entry_kind, invalid) in [
            (vec![], hll, true),
            (vec![hll, hll], hll, true),
            (vec![kll], kll, true),
            (vec![hll], kll, true),
            (vec![hll], hll, false),
        ] {
            let mut registry =
                IndexRegistry::new(Default::default(), Default::default(), Default::default());
            registry
                .register(Arc::new(PlannedHandler {
                    owned: vec![hll, IndexKind::Extension(ExtensionIndexKind::Mg)],
                    plan: Arc::new(TestPlan {
                        kinds,
                        entries: vec![PlanEntry {
                            column_id: 0,
                            kind: entry_kind,
                            format_version: 1,
                        }],
                    }),
                }))
                .unwrap();
            registry
                .register(Arc::new(PlannedHandler {
                    owned: vec![kll],
                    plan: Arc::new(TestPlan {
                        kinds: vec![kll],
                        entries: vec![PlanEntry {
                            column_id: 0,
                            kind: kll,
                            format_version: 1,
                        }],
                    }),
                }))
                .unwrap();
            let plan = registry.plan(&context);
            assert_eq!(plan.check_success().is_err(), invalid);
            assert_eq!(
                plan.entries()
                    .filter(|entry| !entry.kind.is_builtin())
                    .map(|entry| entry.kind)
                    .collect::<Vec<_>>(),
                if invalid { vec![kll] } else { vec![hll, kll] }
            );
            assert_eq!(registry.handlers.len(), 5);
        }
    }

    #[test]
    fn test_registration_rejects_mixed_builtin_and_extension_owner() {
        let mut registry =
            IndexRegistry::new(Default::default(), Default::default(), Default::default());
        registry.handlers.clear();
        assert!(
            registry
                .register(Arc::new(TestHandler(vec![
                    IndexKind::Inverted,
                    IndexKind::Extension(ExtensionIndexKind::Hll),
                ])))
                .is_err()
        );
        assert!(registry.handlers.is_empty());
    }

    fn metadata_with_all_builtin_targets() -> RegionMetadataRef {
        use api::v1::SemanticType;
        use datatypes::data_type::ConcreteDataType;
        use datatypes::schema::{
            ColumnSchema, FulltextOptions, SkippingIndexOptions, SkippingIndexType,
        };
        use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
        use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
        use store_api::storage::RegionId;

        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        let mut json = ColumnSchema::new(
            "j",
            ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new())),
            true,
        );
        json.set_path_index_options(&SkippingIndexOptions::default())
            .unwrap();
        builder.push_column_metadata(ColumnMetadata {
            column_schema: json,
            semantic_type: SemanticType::Field,
            column_id: 0,
        });
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("bloom", ConcreteDataType::string_datatype(), true)
                .with_skipping_options(SkippingIndexOptions::new_unchecked(
                    16,
                    0.01,
                    SkippingIndexType::BloomFilter,
                ))
                .unwrap(),
            semantic_type: SemanticType::Field,
            column_id: 1,
        });
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("text", ConcreteDataType::string_datatype(), true)
                .with_fulltext_options(FulltextOptions {
                    enable: true,
                    ..Default::default()
                })
                .unwrap(),
            semantic_type: SemanticType::Field,
            column_id: 2,
        });
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("inverted", ConcreteDataType::string_datatype(), true)
                .with_inverted_index(true),
            semantic_type: SemanticType::Field,
            column_id: 3,
        });
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 4,
        });
        Arc::new(builder.build().unwrap())
    }

    fn registry_with_modes(
        modes: [(CreateMode, CreateMode); 4],
        default: IndexBuildMode,
    ) -> IndexRegistry {
        let [
            (inverted_flush, inverted_compact),
            (fulltext_flush, fulltext_compact),
            (bloom_flush, bloom_compact),
            (json_flush, json_compact),
        ] = modes;
        let inverted = InvertedIndexConfig {
            create_on_flush: inverted_flush,
            create_on_compaction: inverted_compact,
            ..Default::default()
        };
        let fulltext = FulltextIndexConfig {
            create_on_flush: fulltext_flush,
            create_on_compaction: fulltext_compact,
            ..Default::default()
        };
        let bloom = BloomFilterConfig {
            create_on_flush: bloom_flush,
            create_on_compaction: bloom_compact,
            ..Default::default()
        };
        let json_path = JsonPathIndexConfig {
            create_on_flush: json_flush,
            create_on_compaction: json_compact,
            ..Default::default()
        };
        IndexRegistry::new_with_modes(inverted, fulltext, bloom, json_path, default)
    }

    fn planned_entries(plan: &IndexBuildPlan) -> Vec<(IndexKind, ColumnId)> {
        let mut entries: Vec<_> = plan
            .entries()
            .map(|entry| (entry.kind, entry.column_id))
            .collect();
        entries.sort();
        entries
    }

    fn plan_context<'a>(
        metadata: &'a RegionMetadataRef,
        index_options: &'a IndexOptions,
        build_type: IndexBuildType,
    ) -> PlanContext<'a> {
        PlanContext {
            metadata,
            index_options,
            build_type,
            existing_indexes: &[],
        }
    }

    #[test]
    fn test_new_preserves_full_builtin_planning() {
        let metadata = metadata_with_all_builtin_targets();
        let options = IndexOptions::default();
        let registry = IndexRegistry::new(
            InvertedIndexConfig::default(),
            FulltextIndexConfig::default(),
            BloomFilterConfig::default(),
        );
        let expected = vec![
            (IndexKind::Inverted, 3),
            (IndexKind::Fulltext, 2),
            (IndexKind::Bloom, 0),
            (IndexKind::Bloom, 1),
        ];
        for build_type in [
            IndexBuildType::Flush,
            IndexBuildType::Compact,
            IndexBuildType::Manual,
            IndexBuildType::SchemaChange,
        ] {
            let context = plan_context(&metadata, &options, build_type.clone());
            let plan = registry.plan(&context);
            plan.check_success().unwrap();
            assert_eq!(planned_entries(&plan), expected, "{build_type:?}");
        }

        // Default create modes are `auto` and follow the sync default, so the
        // background side has nothing to build for flush/compaction.
        let background = registry.background();
        assert!(Arc::ptr_eq(&registry.handlers[0], &background.handlers[0]));
        for build_type in [IndexBuildType::Flush, IndexBuildType::Compact] {
            let context = plan_context(&metadata, &options, build_type);
            assert!(background.plan(&context).is_empty());
        }
        for build_type in [IndexBuildType::Manual, IndexBuildType::SchemaChange] {
            let context = plan_context(&metadata, &options, build_type);
            let plan = background.plan(&context);
            assert_eq!(planned_entries(&plan), expected);
        }
    }

    #[test]
    fn test_from_config_plans_sync_side_by_default() {
        let metadata = metadata_with_all_builtin_targets();
        let options = IndexOptions::default();
        let full = vec![
            (IndexKind::Inverted, 3),
            (IndexKind::Fulltext, 2),
            (IndexKind::Bloom, 0),
            (IndexKind::Bloom, 1),
        ];

        let config = MitoConfig::default();
        let registry = IndexRegistry::from_config(&config, None).unwrap();
        let flush = plan_context(&metadata, &options, IndexBuildType::Flush);
        assert_eq!(planned_entries(&registry.plan(&flush)), full);
        assert!(registry.background().plan(&flush).is_empty());

        let config = MitoConfig {
            index: crate::config::IndexConfig {
                build_mode: IndexBuildMode::Async,
                ..Default::default()
            },
            ..Default::default()
        };
        let registry = IndexRegistry::from_config(&config, None).unwrap();
        assert!(registry.plan(&flush).is_empty());
        assert_eq!(planned_entries(&registry.background().plan(&flush)), full);
    }

    #[test]
    fn test_new_with_modes_routes_sync_and_background() {
        let metadata = metadata_with_all_builtin_targets();
        let options = IndexOptions::default();
        let registry = registry_with_modes(
            [
                (CreateMode::Sync, CreateMode::Async),
                (CreateMode::Async, CreateMode::Sync),
                (CreateMode::Sync, CreateMode::Async),
                (CreateMode::Async, CreateMode::Sync),
            ],
            IndexBuildMode::Sync,
        );
        let background = registry.background();
        assert!(Arc::ptr_eq(&registry.handlers[0], &background.handlers[0]));

        // Flush: inverted and whole-column bloom build synchronously;
        // full-text and the JSON remainder path-set build in the background.
        let flush = plan_context(&metadata, &options, IndexBuildType::Flush);
        assert_eq!(
            planned_entries(&registry.plan(&flush)),
            vec![(IndexKind::Inverted, 3), (IndexKind::Bloom, 1)]
        );
        assert_eq!(
            planned_entries(&background.plan(&flush)),
            vec![(IndexKind::Fulltext, 2), (IndexKind::Bloom, 0)]
        );

        // Compaction swaps the per-index modes.
        let compact = plan_context(&metadata, &options, IndexBuildType::Compact);
        assert_eq!(
            planned_entries(&registry.plan(&compact)),
            vec![(IndexKind::Fulltext, 2), (IndexKind::Bloom, 0)]
        );
        assert_eq!(
            planned_entries(&background.plan(&compact)),
            vec![(IndexKind::Inverted, 3), (IndexKind::Bloom, 1)]
        );

        // Rebuilds always plan every configured index on either side.
        let full = vec![
            (IndexKind::Inverted, 3),
            (IndexKind::Fulltext, 2),
            (IndexKind::Bloom, 0),
            (IndexKind::Bloom, 1),
        ];
        for build_type in [IndexBuildType::Manual, IndexBuildType::SchemaChange] {
            let context = plan_context(&metadata, &options, build_type);
            assert_eq!(planned_entries(&registry.plan(&context)), full);
            assert_eq!(planned_entries(&background.plan(&context)), full);
        }
    }

    #[test]
    fn test_background_currency_only_requires_its_targets() {
        let metadata = metadata_with_all_builtin_targets();
        let options = IndexOptions::default();
        let registry = registry_with_modes(
            [
                (CreateMode::Sync, CreateMode::Sync),
                (CreateMode::Disable, CreateMode::Disable),
                (CreateMode::Disable, CreateMode::Disable),
                (CreateMode::Async, CreateMode::Sync),
            ],
            IndexBuildMode::Sync,
        )
        .background();
        let flush = plan_context(&metadata, &options, IndexBuildType::Flush);
        let plan = registry.plan(&flush);
        let mut file = FileMeta::default();
        assert!(!plan.is_current(&file, &flush));
        file.json_path_set_bloom_columns.push(0);
        assert!(plan.is_current(&file, &flush));
        let manual = plan_context(&metadata, &options, IndexBuildType::Manual);
        assert!(!registry.plan(&manual).is_current(&file, &manual));
    }

    #[test]
    fn test_manual_and_schema_change_ignore_create_modes() {
        let metadata = metadata_with_all_builtin_targets();
        let options = IndexOptions::default();
        let registry = registry_with_modes(
            [(CreateMode::Disable, CreateMode::Disable); 4],
            IndexBuildMode::Sync,
        );
        for build_type in [IndexBuildType::Flush, IndexBuildType::Compact] {
            let context = plan_context(&metadata, &options, build_type);
            assert!(registry.plan(&context).is_empty());
            assert!(registry.background().plan(&context).is_empty());
        }
        let full = vec![
            (IndexKind::Inverted, 3),
            (IndexKind::Fulltext, 2),
            (IndexKind::Bloom, 0),
            (IndexKind::Bloom, 1),
        ];
        for build_type in [IndexBuildType::Manual, IndexBuildType::SchemaChange] {
            let context = plan_context(&metadata, &options, build_type);
            assert_eq!(planned_entries(&registry.plan(&context)), full);
            assert_eq!(planned_entries(&registry.background().plan(&context)), full);
        }
    }

    #[test]
    fn test_preserves_other_indexes() {
        let sync_default = registry_with_modes(
            [(CreateMode::Auto, CreateMode::Auto); 4],
            IndexBuildMode::Sync,
        );
        for build_type in [
            IndexBuildType::Flush,
            IndexBuildType::Compact,
            IndexBuildType::Manual,
            IndexBuildType::SchemaChange,
        ] {
            assert!(
                !sync_default.preserves_other_indexes(&build_type),
                "{build_type:?}"
            );
        }

        let async_default = registry_with_modes(
            [(CreateMode::Auto, CreateMode::Auto); 4],
            IndexBuildMode::Async,
        );
        assert!(!async_default.preserves_other_indexes(&IndexBuildType::Flush));
        assert!(!async_default.preserves_other_indexes(&IndexBuildType::Compact));

        for disabled in [2, 3] {
            let mut modes = [(CreateMode::Auto, CreateMode::Auto); 4];
            modes[disabled].0 = CreateMode::Disable;
            let registry = registry_with_modes(modes, IndexBuildMode::Async);
            assert!(registry.preserves_other_indexes(&IndexBuildType::Flush));
            assert!(!registry.preserves_other_indexes(&IndexBuildType::Compact));
        }

        let mixed = registry_with_modes(
            [
                (CreateMode::Sync, CreateMode::Sync),
                (CreateMode::Async, CreateMode::Auto),
                (CreateMode::Auto, CreateMode::Disable),
                (CreateMode::Disable, CreateMode::Async),
            ],
            IndexBuildMode::Sync,
        );
        assert!(mixed.preserves_other_indexes(&IndexBuildType::Flush));
        assert!(mixed.preserves_other_indexes(&IndexBuildType::Compact));
        assert!(!mixed.preserves_other_indexes(&IndexBuildType::Manual));
        assert!(!mixed.preserves_other_indexes(&IndexBuildType::SchemaChange));
        assert!(
            mixed
                .background()
                .preserves_other_indexes(&IndexBuildType::Flush)
        );
    }

    #[test]
    fn test_extension_file_keeps_full_synchronous_builtin_plan() {
        let metadata = metadata_with_all_builtin_targets();
        let options = IndexOptions::default();
        // Every built-in is asynchronous on compaction.
        let mut registry = registry_with_modes(
            [(CreateMode::Auto, CreateMode::Async); 4],
            IndexBuildMode::Sync,
        );
        let compact = plan_context(&metadata, &options, IndexBuildType::Compact);
        assert!(registry.plan(&compact).is_empty());

        let kind = IndexKind::Extension(ExtensionIndexKind::Hll);
        registry
            .register(Arc::new(PlannedHandler {
                owned: vec![kind],
                plan: Arc::new(TestPlan {
                    kinds: vec![kind],
                    entries: vec![PlanEntry {
                        column_id: 1,
                        kind,
                        format_version: 1,
                    }],
                }),
            }))
            .unwrap();

        // An extension index in the same output file forces the legacy full
        // synchronous build of every enabled built-in.
        let plan = registry.plan(&compact);
        plan.check_success().unwrap();
        let entries = planned_entries(&plan);
        let builtin: Vec<_> = entries
            .iter()
            .copied()
            .filter(|(kind, _)| kind.is_builtin())
            .collect();
        assert_eq!(
            builtin,
            vec![
                (IndexKind::Inverted, 3),
                (IndexKind::Fulltext, 2),
                (IndexKind::Bloom, 0),
                (IndexKind::Bloom, 1),
            ]
        );
        assert!(entries.contains(&(kind, 1)));

        // Flush still ignores extension handlers.
        let flush = plan_context(&metadata, &options, IndexBuildType::Flush);
        let flush_plan = registry.plan(&flush);
        assert!(!flush_plan.entries().any(|entry| entry.kind == kind));
    }
}
