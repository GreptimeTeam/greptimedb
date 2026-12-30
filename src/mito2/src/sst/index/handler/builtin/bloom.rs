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

//! Planning and creator adapter for the bloom index.

use std::sync::Arc;

use async_trait::async_trait;
use common_error::ext::BoxedError;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::schema::SkippingIndexOptions;
use index::target::{IndexTarget, JsonPathTarget};

use crate::config::{BloomFilterConfig, IndexBuildMode, JsonPathIndexConfig};
use crate::read::Batch;
use crate::sst::file::FileMeta;
use crate::sst::index::CompletedEntry;
use crate::sst::index::bloom_filter::creator::BloomFilterIndexer;
use crate::sst::index::handler::builtin::{
    builtin_is_current, created_in_scope, normalize_entries, target_column_id,
};
use crate::sst::index::handler::{
    BuildContext, IndexCreator, PlanContext, PlanEntry, PlanScope, PlannedIndex,
};
use crate::sst::index::kind::IndexKind;
use crate::sst::index::puffin_manager::SstPuffinWriter;

/// Resolved column targets and configuration shared across output files.
#[derive(Debug)]
pub(crate) struct BloomPlan {
    config: BloomFilterConfig,
    entries: Vec<PlanEntry>,
    targets: Vec<(IndexTarget, SkippingIndexOptions)>,
}

impl BloomPlan {
    /// Resolves targets without opening SST data or creating output files.
    pub(crate) fn plan(
        config: &BloomFilterConfig,
        json_path_index: &JsonPathIndexConfig,
        default_mode: IndexBuildMode,
        scope: PlanScope,
        context: &PlanContext<'_>,
    ) -> Result<Option<Arc<dyn PlannedIndex>>, BoxedError> {
        let create_bloom = created_in_scope(
            config.create_on_flush,
            config.create_on_compaction,
            &context.build_type,
            default_mode,
            scope,
        );
        let create_json_path = created_in_scope(
            json_path_index.create_on_flush,
            json_path_index.create_on_compaction,
            &context.build_type,
            default_mode,
            scope,
        );
        if !create_bloom && !create_json_path {
            return Ok(None);
        }
        let mut targets = Vec::new();
        let mut entries = Vec::new();
        for column in &context.metadata.column_metadatas {
            for (target, options) in BloomFilterIndexer::targets(column).map_err(BoxedError::new)? {
                let create = match target {
                    IndexTarget::JsonPathSet(_) => create_json_path,
                    IndexTarget::ColumnId(_) | IndexTarget::JsonPath(_) => create_bloom,
                };
                if !create {
                    continue;
                }
                entries.push(PlanEntry {
                    column_id: target_column_id(&target),
                    kind: IndexKind::Bloom,
                    format_version: 0,
                });
                targets.push((target, options));
            }
        }
        normalize_entries(&mut entries);
        if entries.is_empty() {
            return Ok(None);
        }
        Ok(Some(Arc::new(Self {
            config: config.clone(),
            entries,
            targets,
        })))
    }
}

#[async_trait]
impl PlannedIndex for BloomPlan {
    fn kinds(&self) -> &[IndexKind] {
        &[IndexKind::Bloom]
    }

    fn entries(&self) -> &[PlanEntry] {
        &self.entries
    }

    fn json_path_indexes(&self) -> Box<dyn Iterator<Item = (IndexKind, &JsonPathTarget)> + '_> {
        super::json_path_indexes(
            IndexKind::Bloom,
            self.targets.iter().map(|(target, _)| target),
        )
    }

    async fn build(
        &self,
        context: &BuildContext<'_>,
    ) -> Result<Option<Box<dyn IndexCreator>>, BoxedError> {
        let targets = self
            .targets
            .iter()
            .filter(|(target, _)| !context.should_skip(IndexKind::Bloom, target))
            .cloned()
            .collect();
        let budget = self.config.mem_threshold_on_create();
        let Some(mut creator) = BloomFilterIndexer::new_with_targets(
            context.output.file_id(),
            context.metadata,
            context.intermediate_manager.clone(),
            budget,
            targets,
        )
        .map_err(BoxedError::new)?
        else {
            return Ok(None);
        };
        creator
            .reuse_path_prefix(context, &self.targets, budget)
            .await;
        Ok(Some(Box::new(creator)))
    }

    fn is_current(&self, file: &FileMeta, context: &PlanContext<'_>) -> bool {
        builtin_is_current(
            file,
            context,
            IndexKind::Bloom,
            self.targets.iter().map(|target| (&target.0, None)),
        )
    }
}

#[async_trait]
impl IndexCreator for BloomFilterIndexer {
    async fn update(&mut self, batch: &mut Batch) -> Result<(), BoxedError> {
        Self::update(self, batch).await.map_err(BoxedError::new)
    }

    async fn update_flat(&mut self, batch: &RecordBatch) -> Result<(), BoxedError> {
        Self::update_flat(self, batch)
            .await
            .map_err(BoxedError::new)
    }

    async fn finish(
        &mut self,
        writer: &mut SstPuffinWriter,
    ) -> Result<Vec<CompletedEntry>, BoxedError> {
        let targets: Vec<_> = Self::indexed_targets(self).cloned().collect();
        let (_, bytes) = Self::finish(self, writer).await.map_err(BoxedError::new)?;
        if bytes == 0 {
            return Ok(Vec::new());
        }
        // A path index can only learn while serializing that it cannot afford its blob.
        let skipped: Vec<_> = Self::skipped_targets(self).cloned().collect();
        Ok(targets
            .into_iter()
            .filter(|target| !skipped.contains(target))
            .map(|target| CompletedEntry {
                fulltext_positions: false,
                target,
                kind: IndexKind::Bloom,
                format_version: 0,
            })
            .collect())
    }

    async fn abort(&mut self) -> Result<(), BoxedError> {
        Self::abort(self).await.map_err(BoxedError::new)
    }

    fn skipped_targets(&self) -> Vec<IndexTarget> {
        Self::skipped_targets(self).cloned().collect()
    }

    fn memory_usage(&self) -> usize {
        Self::memory_usage(self)
    }

    fn indexed_targets(&self) -> Vec<IndexTarget> {
        Self::indexed_targets(self).cloned().collect()
    }

    fn needs_dense_pk(&self) -> bool {
        true
    }
}
