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

use api::v1::SemanticType;
use async_trait::async_trait;
use common_catalog::consts::{MITO_ENGINE, MITO2_ENGINE};
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::info;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ensure};
use store_api::metadata::{ColumnMetadata, RegionMetadata};
use store_api::metric_engine_consts::is_metric_engine;
use store_api::storage::RegionId;
use strum::AsRefStr;

use crate::error::{self, MissingColumnIdsSnafu, Result};
use crate::reconciliation::reconcile_table::reconcile_regions::ReconcileRegions;
use crate::reconciliation::reconcile_table::{ReconcileTableContext, State, TableMetadataState};
use crate::reconciliation::utils::{
    ResolveColumnMetadataResult, build_reconciliation_column_metadata,
    check_column_metadatas_consistent, reorder_tag_columns, resolve_column_metadatas_with_latest,
    resolve_column_metadatas_with_metasrv,
};

/// Strategy for resolving column metadata inconsistencies.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, Default, AsRefStr)]
pub enum ResolveStrategy {
    #[default]
    /// Trusts the latest column metadata from datanode.
    UseLatest,

    /// Always uses the column metadata from metasrv.
    UseMetasrv,

    /// Aborts the resolution process if inconsistencies are detected.
    AbortOnConflict,
}

impl From<api::v1::meta::ResolveStrategy> for ResolveStrategy {
    fn from(strategy: api::v1::meta::ResolveStrategy) -> Self {
        match strategy {
            api::v1::meta::ResolveStrategy::UseMetasrv => Self::UseMetasrv,
            api::v1::meta::ResolveStrategy::UseLatest => Self::UseLatest,
            api::v1::meta::ResolveStrategy::AbortOnConflict => Self::AbortOnConflict,
        }
    }
}

/// State responsible for resolving inconsistencies in column metadata across physical regions.
#[derive(Debug, Serialize, Deserialize)]
pub struct ResolveColumnMetadata {
    strategy: ResolveStrategy,
    region_metadata: Vec<RegionMetadata>,
}

impl ResolveColumnMetadata {
    pub fn new(strategy: ResolveStrategy, region_metadata: Vec<RegionMetadata>) -> Self {
        Self {
            strategy,
            region_metadata,
        }
    }

    fn reconcile_regions(
        &self,
        ctx: &mut ReconcileTableContext,
        columns: Vec<ColumnMetadata>,
        region_ids: Vec<RegionId>,
    ) -> Result<(Box<dyn State>, Status)> {
        let state = if ctx.supports_sync_columns_primary_key() == Some(true) {
            let meta = ctx.build_table_meta(&columns)?;
            let state = ReconcileRegions::from_table_meta(columns, &meta, &self.region_metadata)?;
            ctx.volatile_ctx.table_meta = Some(meta);
            state
        } else {
            if ctx.needs_legacy_primary_key_check() {
                ensure!(
                    self.can_sync_legacy_primary_key(&columns),
                    error::ColumnMetadataConflictsSnafu {
                        table_name: ctx.table_name().to_string(),
                        table_id: ctx.table_id(),
                    }
                );
            }
            ReconcileRegions::new(columns, region_ids)
        };
        Ok(state.into_next_state(ctx))
    }

    fn can_sync_legacy_primary_key(&self, columns: &[ColumnMetadata]) -> bool {
        // Legacy SyncColumns derives the key from the tags only when the columns change.
        self.region_metadata.iter().all(|region| {
            let tag_ids = columns
                .iter()
                .filter(|c| c.semantic_type == SemanticType::Tag)
                .map(|c| c.column_id);
            tag_ids.eq(region.primary_key.iter().copied()) || region.column_metadatas != columns
        })
    }
}

#[async_trait]
#[typetag::serde]
impl State for ResolveColumnMetadata {
    async fn next(
        &mut self,
        ctx: &mut ReconcileTableContext,
        _procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        let table_id = ctx.persistent_ctx.table_id;
        let table_name = &ctx.persistent_ctx.table_name;

        let table_info_value = ctx
            .table_metadata_manager
            .table_info_manager()
            .get(table_id)
            .await?
            .with_context(|| error::TableNotFoundSnafu {
                table_name: table_name.to_string(),
            })?;
        let engine = table_info_value.table_info.meta.engine.as_str();
        let check_latest_column_order = is_metric_engine(engine)
            || (matches!(engine, MITO_ENGINE | MITO2_ENGINE)
                && ctx.needs_legacy_primary_key_check());
        ctx.persistent_ctx.table_info_value = Some(table_info_value);

        if let Some(column_metadatas) = check_column_metadatas_consistent(&self.region_metadata) {
            // The consistent regions share their key: order the tags as the regions keep them, which
            // also checks that the region's primary key matches its tag columns. Column order still
            // comes from the stored `TableInfo`; see `build_table_meta_from_column_metadatas`.
            let column_metadatas =
                reorder_tag_columns(&column_metadatas, &self.region_metadata[0].primary_key)?;

            info!(
                "Column metadatas are consistent for table: {}, table_id: {}.",
                table_name, table_id
            );

            ctx.volatile_ctx.result_summary.record_resolved_columns(
                TableMetadataState::Consistent,
                None,
                Some(column_metadatas.len()),
            );

            // Update metrics.
            ctx.mut_metrics().resolve_column_metadata_result =
                Some(ResolveColumnMetadataResult::Consistent);
            // A partial reorder would make AbortOnConflict reject its own changes on recovery.
            if matches!(self.strategy, ResolveStrategy::AbortOnConflict) {
                return Ok(ReconcileRegions::new(column_metadatas, vec![]).into_next_state(ctx));
            }
            return self.reconcile_regions(ctx, column_metadatas, vec![]);
        };

        ctx.volatile_ctx
            .result_summary
            .record_metadata_state(TableMetadataState::Inconsistent);

        match self.strategy {
            ResolveStrategy::UseMetasrv => {
                let table_info_value = ctx.persistent_ctx.table_info_value.as_ref().unwrap();
                let name_to_ids = table_info_value
                    .table_info
                    .name_to_ids()
                    .context(MissingColumnIdsSnafu)?;
                let column_metadata = build_reconciliation_column_metadata(
                    table_info_value.table_info.meta.schema.column_schemas(),
                    &table_info_value.table_info.meta.primary_key_indices,
                    &name_to_ids,
                )?;

                let region_ids =
                    resolve_column_metadatas_with_metasrv(&column_metadata, &self.region_metadata)?;

                ctx.volatile_ctx.result_summary.record_resolved_columns(
                    TableMetadataState::Inconsistent,
                    Some(self.strategy),
                    Some(column_metadata.len()),
                );

                // Update metrics.
                let metrics = ctx.mut_metrics();
                metrics.resolve_column_metadata_result =
                    Some(ResolveColumnMetadataResult::Inconsistent(self.strategy));
                self.reconcile_regions(ctx, column_metadata, region_ids)
            }
            ResolveStrategy::UseLatest => {
                let (column_metadatas, mut region_ids) =
                    resolve_column_metadatas_with_latest(&self.region_metadata)?;
                // Legacy SyncColumns encodes the key in tag order. Even the latest
                // region may need reordering before the next DDL compares schemas.
                if check_latest_column_order {
                    region_ids.extend(
                        self.region_metadata
                            .iter()
                            .filter(|region| region.column_metadatas != column_metadatas)
                            .map(|region| region.region_id),
                    );
                }

                ctx.volatile_ctx.result_summary.record_resolved_columns(
                    TableMetadataState::Inconsistent,
                    Some(self.strategy),
                    Some(column_metadatas.len()),
                );

                // Update metrics.
                let metrics = ctx.mut_metrics();
                metrics.resolve_column_metadata_result =
                    Some(ResolveColumnMetadataResult::Inconsistent(self.strategy));
                self.reconcile_regions(ctx, column_metadatas, region_ids)
            }
            ResolveStrategy::AbortOnConflict => {
                let table_name = table_name.to_string();

                ctx.volatile_ctx
                    .result_summary
                    .record_resolution_strategy(self.strategy);

                // Update metrics.
                let metrics = ctx.mut_metrics();
                metrics.resolve_column_metadata_result =
                    Some(ResolveColumnMetadataResult::Inconsistent(self.strategy));
                error::ColumnMetadataConflictsSnafu {
                    table_name,
                    table_id,
                }
                .fail()
            }
        }
    }
}
