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

use async_trait::async_trait;
use common_catalog::consts::METRIC_ENGINE;
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::info;
use serde::{Deserialize, Serialize};
use snafu::OptionExt;
use store_api::metadata::{ColumnMetadata, RegionMetadata};
use store_api::metric_engine_consts::is_metric_engine;
use store_api::storage::RegionId;
use strum::AsRefStr;

use crate::error::{self, MissingColumnIdsSnafu, Result};
use crate::reconciliation::reconcile_table::reconcile_regions::ReconcileRegions;
use crate::reconciliation::reconcile_table::update_table_info::UpdateTableInfo;
use crate::reconciliation::reconcile_table::{ReconcileTableContext, State, TableMetadataState};
use crate::reconciliation::utils::{
    PartialRegionMetadata, ResolveColumnMetadataResult, build_reconciliation_column_metadata,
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
    fn reconcile_regions(
        &self,
        ctx: &mut ReconcileTableContext,
        columns: Vec<ColumnMetadata>,
        region_ids: Vec<RegionId>,
    ) -> Result<(Box<dyn State>, Status)> {
        // Safety: fetched before resolving the columns.
        let info = ctx.persistent_ctx.table_info_value.as_ref().unwrap();
        if is_metric_engine(&info.table_info.meta.engine)
            && ctx.volatile_ctx.supports_sync_columns_primary_key == Some(true)
        {
            // Split creates regions in table order. Keep the checkpoint in key order
            // for older procedures, and send the two orders separately on the wire.
            let meta = ctx.build_table_meta(&columns)?;
            let mut ordered = columns.clone();
            ordered.sort_by_key(|c| meta.schema.column_index_by_name(&c.column_schema.name));
            let primary_key = meta
                .primary_key_indices
                .iter()
                .map(|&i| meta.column_ids[i])
                .collect::<Vec<_>>();
            let target = PartialRegionMetadata {
                column_metadatas: &ordered,
                primary_key: &primary_key,
                table_id: ctx.table_id(),
            };
            // The strategy already checked column invariants. Compare the final
            // order too, including on the region selected by UseLatest.
            let region_ids = self
                .region_metadata
                .iter()
                .filter(|region| PartialRegionMetadata::from(*region) != target)
                .map(|region| region.region_id)
                .collect::<Vec<_>>();
            ctx.volatile_ctx.table_meta = Some(meta);
            if !region_ids.is_empty() {
                let state = ReconcileRegions::new(columns, region_ids)
                    .with_sync_columns(&ordered, primary_key)?;
                return Ok((Box::new(state), Status::executing(true)));
            }
        } else if !region_ids.is_empty() {
            return Ok((
                Box::new(ReconcileRegions::new(columns, region_ids)),
                Status::executing(true),
            ));
        }
        Ok((
            Box::new(UpdateTableInfo::new(info.clone(), columns)),
            Status::executing(false),
        ))
    }

    pub fn new(strategy: ResolveStrategy, region_metadata: Vec<RegionMetadata>) -> Self {
        Self {
            strategy,
            region_metadata,
        }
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
        let is_metric = table_info_value.table_info.meta.engine == METRIC_ENGINE;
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
                // The target follows primary key order. Even the latest metric
                // region may store internal tags in a different order. Logical
                // DDL compares the complete physical schemas across leaders.
                if is_metric {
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
