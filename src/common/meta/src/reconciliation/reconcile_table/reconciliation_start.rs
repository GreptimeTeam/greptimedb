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

use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::info;
use serde::{Deserialize, Serialize};
use snafu::ensure;

use crate::ddl::utils::ensure_region_leaders;
use crate::ddl::utils::region_metadata_lister::RegionMetadataLister;
use crate::error::{self, Result};
use crate::metrics::{self};
use crate::reconciliation::reconcile_table::resolve_column_metadata::ResolveColumnMetadata;
use crate::reconciliation::reconcile_table::{
    ReconcileTableContext, ReconcileTableProcedure, RegionScan, State,
};

/// The start state of the reconciliation procedure.
///
/// This state is used to prepare the table for reconciliation.
/// It will:
/// 1. Check the table id and table name consistency.
/// 2. Ensures the table is a physical table.
/// 3. Check the owner of any table poison before repairing the regions.
/// 4. List the region metadatas for the physical table.
#[derive(Debug, Serialize, Deserialize)]
pub struct ReconciliationStart;

#[async_trait::async_trait]
#[typetag::serde]
impl State for ReconciliationStart {
    async fn next(
        &mut self,
        ctx: &mut ReconcileTableContext,
        procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        let table_id = ctx.table_id();

        let (physical_table_id, physical_table_route) = ctx
            .table_metadata_manager
            .table_route_manager()
            .get_physical_table_route(table_id)
            .await?;
        ensure!(
            physical_table_id == table_id,
            error::UnexpectedSnafu {
                err_msg: format!(
                    "Reconcile table only works for physical table, but got logical table: {}, table_id: {}",
                    ctx.table_name(),
                    table_id
                ),
            }
        );

        let stale_poison = ctx.check_poison(procedure_ctx).await?;
        if stale_poison.is_some() {
            // ListMetadata skips routes without a leader. A partial scan cannot clear poison.
            ensure_region_leaders(table_id, &physical_table_route.region_routes)?;
        }

        info!(
            "Reconciling table: {}, table_id: {}, procedure_id: {}",
            ctx.table_name(),
            table_id,
            procedure_ctx.procedure_id
        );
        // TODO(weny): Repairs the table route if needed.
        let region_metadata_lister = RegionMetadataLister::new(ctx.node_manager.clone());

        let (region_metadatas, supports_sync_columns_primary_key) = {
            let _timer = metrics::METRIC_META_RECONCILIATION_LIST_REGION_METADATA_DURATION
                .with_label_values(&[metrics::TABLE_TYPE_PHYSICAL])
                .start_timer();
            // Always list region metadatas for the physical table.
            region_metadata_lister
                .list_with_sync_columns_primary_key_support(
                    physical_table_id,
                    &physical_table_route.region_routes,
                )
                .await?
        };
        ctx.volatile_ctx
            .result_summary
            .record_scanned_regions(region_metadatas.len());

        ensure!(!region_metadatas.is_empty(), {
            metrics::METRIC_META_RECONCILIATION_STATS
                .with_label_values(&[
                    ReconcileTableProcedure::TYPE_NAME,
                    metrics::TABLE_TYPE_PHYSICAL,
                    metrics::STATS_TYPE_NO_REGION_METADATA,
                ])
                .inc();

            error::UnexpectedSnafu {
                err_msg: format!(
                    "No region metadata found for table: {}, table_id: {}",
                    ctx.table_name(),
                    table_id
                ),
            }
        });

        ensure!(region_metadatas.iter().all(|r| r.is_some()), {
            metrics::METRIC_META_RECONCILIATION_STATS
                .with_label_values(&[
                    ReconcileTableProcedure::TYPE_NAME,
                    metrics::TABLE_TYPE_PHYSICAL,
                    metrics::STATS_TYPE_REGION_NOT_OPEN,
                ])
                .inc();

            error::UnexpectedSnafu {
                err_msg: format!(
                    "Some regions are not opened, table: {}, table_id: {}",
                    ctx.table_name(),
                    table_id
                ),
            }
        });

        ctx.volatile_ctx.region_scan = Some(RegionScan {
            supports_sync_columns_primary_key,
            stale_poison,
        });
        ctx.volatile_ctx.result_summary.mark_start_completed();

        // Persist the physical table route.
        // TODO(weny): refetch the physical table route if repair is needed.
        ctx.persistent_ctx.physical_table_route = Some(physical_table_route);
        let region_metadatas = region_metadatas.into_iter().map(|r| r.unwrap()).collect();
        Ok((
            Box::new(ResolveColumnMetadata::new(
                ctx.persistent_ctx.resolve_strategy,
                region_metadatas,
            )),
            // We don't persist the state of this step.
            Status::executing(false),
        ))
    }
}
