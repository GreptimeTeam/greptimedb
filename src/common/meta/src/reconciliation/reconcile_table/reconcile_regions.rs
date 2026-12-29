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

use api::v1::region::region_request::Body;
use api::v1::region::{
    AlterRequest, RegionRequest, RegionRequestHeader, SyncColumns, alter_request,
};
use async_trait::async_trait;
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::tracing_context::TracingContext;
use futures::future;
use serde::{Deserialize, Serialize};
use snafu::OptionExt;
use store_api::metadata::{ColumnMetadata, RegionMetadata};
use store_api::metric_engine_consts::TABLE_COLUMN_METADATA_EXTENSION_KEY;
use store_api::storage::RegionId;
use table::metadata::TableMeta;

use crate::ddl::create_table::template::build_region_column_defs;
use crate::ddl::utils::{add_peer_context_if_needed, extract_column_metadatas};
use crate::error::{Result, UnexpectedSnafu};
use crate::reconciliation::reconcile_table::reconciliation_start::ReconciliationStart;
use crate::reconciliation::reconcile_table::update_table_info::UpdateTableInfo;
use crate::reconciliation::reconcile_table::{ReconcileTableContext, State};
use crate::reconciliation::utils::reorder_tag_columns;
use crate::rpc::router::{find_leaders, region_distribution};

#[derive(Debug, Serialize, Deserialize)]
pub struct ReconcileRegions {
    column_metadatas: Vec<ColumnMetadata>,
    region_ids: HashSet<RegionId>,
    #[serde(skip)]
    sync_columns: Option<SyncColumns>,
}

impl ReconcileRegions {
    pub fn new(column_metadatas: Vec<ColumnMetadata>, region_ids: Vec<RegionId>) -> Self {
        Self {
            column_metadatas,
            region_ids: region_ids.into_iter().collect(),
            sync_columns: None,
        }
    }

    /// Uses the same column order as Split while keeping the checkpoint in key order.
    pub(crate) fn from_table_meta(
        column_metadatas: Vec<ColumnMetadata>,
        meta: &TableMeta,
        regions: &[RegionMetadata],
    ) -> Result<Self> {
        // Keep region comments intact. The catalog can have newer column comments.
        let mut ordered = column_metadatas.iter().collect::<Vec<_>>();
        for column in &column_metadatas {
            // Safety: the table schema was built from these columns.
            let index = meta
                .schema
                .column_index_by_name(&column.column_schema.name)
                .unwrap();
            ordered[index] = column;
        }
        let primary_key = meta
            .primary_key_indices
            .iter()
            .map(|&i| meta.column_ids[i])
            .collect::<Vec<_>>();
        let region_ids = regions
            .iter()
            .filter(|region| {
                region.primary_key != primary_key
                    || !region.column_metadatas.iter().eq(ordered.iter().copied())
            })
            .map(|region| region.region_id)
            .collect::<HashSet<_>>();
        let sync_columns = if region_ids.is_empty() {
            None
        } else {
            Some(SyncColumns {
                column_defs: build_region_column_defs(ordered)?,
                primary_key,
            })
        };
        Ok(Self {
            column_metadatas,
            region_ids,
            sync_columns,
        })
    }

    /// Skips region dispatch when every region already has the target schema.
    pub(crate) fn into_next_state(self, ctx: &ReconcileTableContext) -> (Box<dyn State>, Status) {
        if self.region_ids.is_empty() {
            // Safety: column resolution loaded the table info.
            let info = ctx.persistent_ctx.table_info_value.as_ref().unwrap();
            return (
                Box::new(UpdateTableInfo::new(info.clone(), self.column_metadatas)),
                Status::executing(false),
            );
        }
        (Box::new(self), Status::executing(true))
    }
}

#[async_trait]
#[typetag::serde]
impl State for ReconcileRegions {
    async fn next(
        &mut self,
        ctx: &mut ReconcileTableContext,
        _procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        // A restored procedure must check the current leaders' capabilities again.
        if ctx.supports_sync_columns_primary_key().is_none() {
            return Ok((Box::new(ReconciliationStart), Status::executing(false)));
        }
        if ctx.volatile_ctx.table_meta.is_none() {
            ctx.volatile_ctx.table_meta = Some(ctx.build_table_meta(&self.column_metadatas)?);
        }
        let table_id = ctx.table_id();
        let sync_columns = match &self.sync_columns {
            Some(request) => request,
            None => &SyncColumns {
                column_defs: build_region_column_defs(&self.column_metadatas)?,
                primary_key: vec![],
            },
        };

        // Sends sync column metadatas to datanode.
        // Safety: The physical table route is set in `ReconciliationStart` state.
        let region_routes = &ctx
            .persistent_ctx
            .physical_table_route
            .as_ref()
            .unwrap()
            .region_routes;
        let region_distribution = region_distribution(region_routes);
        let leaders = find_leaders(region_routes)
            .into_iter()
            .map(|p| (p.id, p))
            .collect::<HashMap<_, _>>();
        let mut sync_column_tsks = Vec::with_capacity(self.region_ids.len());
        for (datanode_id, region_role_set) in region_distribution {
            if region_role_set.leader_regions.is_empty() {
                continue;
            }
            // Safety: It contains all leaders in the region routes.
            let peer = leaders.get(&datanode_id).unwrap();
            for region_id in region_role_set.leader_regions {
                let region_id = RegionId::new(ctx.persistent_ctx.table_id, region_id);
                if self.region_ids.contains(&region_id) {
                    let requester = ctx.node_manager.datanode(peer).await;
                    let request = make_alter_region_request(region_id, sync_columns);
                    let peer = peer.clone();

                    sync_column_tsks.push(async move {
                        requester
                            .handle(request)
                            .await
                            .map_err(add_peer_context_if_needed(peer))
                    });
                }
            }
        }

        let results = future::join_all(sync_column_tsks).await;
        let updated_region_count = results.iter().filter(|result| result.is_ok()).count();
        ctx.volatile_ctx
            .result_summary
            .record_updated_regions(updated_region_count);
        let mut results = results.into_iter().collect::<Result<Vec<_>>>()?;

        // Ensures all the column metadatas are the same.
        let column_metadatas =
            extract_column_metadatas(&mut results, TABLE_COLUMN_METADATA_EXTENSION_KEY)?.context(
                UnexpectedSnafu {
                    err_msg: format!(
                        "The table column metadata schemas from datanodes are not the same, table: {}, table_id: {}",
                        ctx.table_name(),
                        table_id
                    ),
                },
            )?;

        ctx.volatile_ctx
            .result_summary
            .mark_region_phase_completed();

        let column_metadatas = if sync_columns.primary_key.is_empty() {
            column_metadatas
        } else {
            reorder_tag_columns(&column_metadatas, &sync_columns.primary_key)?
        };
        // Rebuild the cached table metadata if SyncColumns returned a different schema.
        if column_metadatas != self.column_metadatas {
            ctx.volatile_ctx.table_meta = None;
        }
        // The synced columns may come from the regions rather than the table info
        // (`UseLatest`), so the table info has to follow them. `UpdateTableInfo`
        // skips the write when nothing changed.
        // Safety: fetched in the above.
        let table_info_value = ctx.persistent_ctx.table_info_value.clone().unwrap();
        Ok((
            Box::new(UpdateTableInfo::new(table_info_value, column_metadatas)),
            Status::executing(true),
        ))
    }
}

/// Makes an alter region request to sync columns.
fn make_alter_region_request(region_id: RegionId, sync_columns: &SyncColumns) -> RegionRequest {
    let kind = alter_request::Kind::SyncColumns(sync_columns.clone());

    let alter_request = AlterRequest {
        region_id: region_id.as_u64(),
        schema_version: 0,
        kind: Some(kind),
    };

    RegionRequest {
        header: Some(RegionRequestHeader {
            tracing_context: TracingContext::from_current_span().to_w3c(),
            ..Default::default()
        }),
        body: Some(Body::Alter(alter_request)),
    }
}
