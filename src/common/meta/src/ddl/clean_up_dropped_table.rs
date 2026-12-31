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
use common_procedure::error::{FromJsonSnafu, ToJsonSnafu};
use common_procedure::{
    Context as ProcedureContext, Error as ProcedureError, LockKey, Procedure,
    Result as ProcedureResult, Status,
};
use common_telemetry::info;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use table::metadata::TableId;

use crate::ddl::DdlContext;
use crate::ddl::drop_table::executor::DropTableExecutor;
use crate::ddl::utils::convert_region_routes_to_detecting_regions;
use crate::error::Result;
use crate::key::dropped_table::DroppedTableValue;
use crate::lock_key::{CatalogLock, SchemaLock, TableLock};

/// Deletes everything that a table recorded by
/// [`DroppedTableManager::record`](crate::key::dropped_table::DroppedTableManager::record) left.
///
/// It has a single step, which starts over from the record every time. The record is deleted last, so
/// the next round of the GC tries again if anything fails.
pub(crate) struct CleanUpDroppedTableProcedure {
    context: DdlContext,
    data: CleanUpDroppedTableData,
}

#[derive(Debug, Serialize, Deserialize)]
struct CleanUpDroppedTableData {
    catalog: String,
    schema: String,
    table_id: TableId,
    /// Leaves the table alone if it was dropped later, in milliseconds since the Unix epoch.
    dropped_before: i64,
}

impl CleanUpDroppedTableProcedure {
    pub(crate) const TYPE_NAME: &'static str = "metasrv-procedure::CleanUpDroppedTable";

    pub(crate) fn new(table: &DroppedTableValue, dropped_before: i64, context: DdlContext) -> Self {
        Self {
            context,
            data: CleanUpDroppedTableData {
                catalog: table.table_name.catalog_name.clone(),
                schema: table.table_name.schema_name.clone(),
                table_id: table.table_id,
                dropped_before,
            },
        }
    }

    pub(crate) fn from_json(json: &str, context: DdlContext) -> ProcedureResult<Self> {
        let data = serde_json::from_str(json).context(FromJsonSnafu)?;
        Ok(Self { context, data })
    }

    async fn clean_up(&self) -> Result<()> {
        let table_id = self.data.table_id;
        let table_metadata_manager = &self.context.table_metadata_manager;
        let dropped_table_manager = table_metadata_manager.dropped_table_manager();
        let Some(mut table) = dropped_table_manager.get(table_id).await? else {
            return Ok(());
        };
        // The table may have been dropped again while this procedure waited for the lock.
        if table.dropped_at >= self.data.dropped_before {
            return Ok(());
        }
        if table_metadata_manager
            .is_dropped_table_kept(table_id)
            .await?
        {
            return dropped_table_manager.delete(table_id).await;
        }

        // Nothing can restore the table from here on.
        table_metadata_manager
            .delete_dropped_table_metadata(&table)
            .await?;

        let executor = DropTableExecutor::new(table.table_name.clone(), table_id, false);
        executor.invalidate_table_cache(&self.context).await?;

        let region_routes = &mut table.table_route.region_routes;
        table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .remap_region_routes(region_routes)
            .await?;
        // Regions that the failed drop left open refuse the cleanup.
        executor
            .on_drop_regions(
                &self.context.node_manager,
                &self.context.leader_region_registry,
                region_routes,
                false,
                true,
                false,
            )
            .await?;
        executor
            .on_cleanup_regions_offline(
                &self.context.node_manager,
                &self.context.leader_region_registry,
                region_routes,
                &table.region_info,
            )
            .await?;
        self.context
            .deregister_failure_detectors(convert_region_routes_to_detecting_regions(region_routes))
            .await;
        dropped_table_manager.delete(table_id).await?;
        info!(
            "Cleaned up dropped table {}, table_id: {table_id}",
            table.table_name
        );
        Ok(())
    }
}

#[async_trait]
impl Procedure for CleanUpDroppedTableProcedure {
    fn type_name(&self) -> &str {
        Self::TYPE_NAME
    }

    async fn execute(&mut self, _: &ProcedureContext) -> ProcedureResult<Status> {
        self.clean_up().await.map_err(ProcedureError::external)?;
        Ok(Status::done())
    }

    fn dump(&self) -> ProcedureResult<String> {
        serde_json::to_string(&self.data).context(ToJsonSnafu)
    }

    fn lock_key(&self) -> LockKey {
        let data = &self.data;
        // `DROP DATABASE` holds the lock of the schema, but not those of the tables.
        LockKey::new(vec![
            CatalogLock::Read(&data.catalog).into(),
            SchemaLock::read(&data.catalog, &data.schema).into(),
            TableLock::Write(data.table_id).into(),
        ])
    }
}
