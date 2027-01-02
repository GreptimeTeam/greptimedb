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

mod check;
mod metadata;
mod region_request;
mod update_metadata;

use api::v1::CreateTableExpr;
use async_trait::async_trait;
use common_event_recorder::Event;
use common_procedure::error::{FromJsonSnafu, Result as ProcedureResult, ToJsonSnafu};
use common_procedure::{
    Context as ProcedureContext, EventContext, EventTrigger, LockKey, Procedure, ProcedureState,
    Status,
};
pub use region_request::create_region_request_builder;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use store_api::metadata::ColumnMetadata;
use store_api::storage::RegionNumber;
use strum::AsRefStr;
use table::metadata::{TableId, TableInfo};

use crate::ddl::DdlContext;
use crate::ddl::event::table::{TableDdlEvent, TableDdlEventType, TableDdlLocator};
use crate::ddl::utils::metric_column_ids::{
    MetricColumnIds, invalidate_calibration, submit_region_requests,
};
use crate::ddl::utils::{ensure_schema_exists, map_to_procedure_error};
use crate::error::Result;
use crate::key::table_route::TableRouteValue;
use crate::lock_key::{CatalogLock, SchemaLock, TableLock, TableNameLock};
use crate::metrics;
use crate::poison_key::table_poison_key;
use crate::rpc::ddl::CreateTableTask;
use crate::rpc::router::find_leaders;

/// Maximum number of logical table metadata transactions submitted concurrently.
///
/// Each transaction contains one chunk of at most `max_txn_ops / 3` tables.
pub(crate) const MAX_CONCURRENT_LOGICAL_TABLE_METADATA_TXN_CHUNKS: usize = 4;

pub struct CreateLogicalTablesProcedure {
    pub context: DdlContext,
    pub data: CreateTablesData,
}

impl CreateLogicalTablesProcedure {
    pub const TYPE_NAME: &'static str = "metasrv-procedure::CreateLogicalTables";

    pub fn new(
        tasks: Vec<CreateTableTask>,
        physical_table_id: TableId,
        context: DdlContext,
    ) -> Self {
        Self {
            context,
            data: CreateTablesData {
                state: CreateTablesState::Prepare,
                tasks,
                table_ids_already_exists: vec![],
                physical_table_id,
                physical_region_numbers: vec![],
                physical_columns: vec![],
                column_ids: MetricColumnIds::default(),
                physical_partition_columns: vec![],
            },
        }
    }

    pub fn from_json(json: &str, context: DdlContext) -> ProcedureResult<Self> {
        let data = serde_json::from_str(json).context(FromJsonSnafu)?;
        Ok(Self { context, data })
    }

    /// On the prepares step, it performs:
    /// - Checks that the schema and physical table exist.
    /// - Checks whether logical tables exist.
    /// - Allocates the table ids.
    /// - Modify tasks to sort logical columns on their names.
    ///
    /// Abort(non-retry):
    /// - The physical table does not exist.
    /// - Failed to check whether tables exist.
    /// - One of logical tables has existing, and the table creation task without setting `create_if_not_exists`.
    pub(crate) async fn on_prepare(&mut self) -> Result<Status> {
        self.check_input_tasks()?;
        if let Some(first) = self.data.tasks.first() {
            ensure_schema_exists(
                &self.context.table_metadata_manager,
                &first.create_table.catalog_name,
                &first.create_table.schema_name,
            )
            .await?;
        }
        // Sets physical region numbers
        let (physical, routes) = self.fill_physical_table_info().await?;
        // Add the physical table's user partition columns to logical table schemas.
        self.merge_partition_columns_into_logical_tables()?;
        // Checks if the tables exist
        self.check_tables_already_exist().await?;

        // If all tables already exist, returns the table_ids.
        if self
            .data
            .table_ids_already_exists
            .iter()
            .all(Option::is_some)
        {
            return Ok(Status::done_with_output(
                self.data
                    .table_ids_already_exists
                    .drain(..)
                    .flatten()
                    .collect::<Vec<_>>(),
            ));
        }

        // Match the column order sent to legacy datanodes.
        for task in &mut self.data.tasks {
            task.sort_columns();
        }

        let names = create_column_names(&self.data.tasks, &self.data.table_ids_already_exists);
        self.data.column_ids =
            MetricColumnIds::prepare(&self.context.node_manager, &physical, &routes, names).await?;
        // A retryable calibration failure must not consume another batch of IDs.
        self.allocate_table_ids().await?;
        self.data.state = CreateTablesState::DatanodeCreateRegions;
        Ok(Status::executing(true))
    }

    /// Creates logical regions using the checkpointed column IDs.
    pub async fn on_datanode_create_regions(&mut self, ctx: &ProcedureContext) -> Result<Status> {
        let (_, physical_table_route) = self
            .context
            .table_metadata_manager
            .table_route_manager()
            .get_physical_table_route(self.data.physical_table_id)
            .await?;

        let routes = &physical_table_route.region_routes;
        if self.data.column_ids.needs_prepare() {
            let names = create_column_names(&self.data.tasks, &self.data.table_ids_already_exists);
            self.data.column_ids = MetricColumnIds::prepare_for_recovery(
                &self.context,
                self.data.physical_table_id,
                routes,
                names,
            )
            .await?;
            if self.data.column_ids.has_mapping() {
                // Persist the reconstructed mapping before any region write can land.
                return Ok(Status::executing(true));
            }
        }
        let mut requests = Vec::new();
        for peer in find_leaders(routes) {
            if let Some(request) = self.make_request(&peer, routes)? {
                requests.push((peer, request));
            }
        }
        self.data.physical_columns = submit_region_requests(
            &mut self.data.column_ids,
            ctx,
            &self.context,
            self.data.physical_table_id,
            routes,
            requests,
        )
        .await?;
        self.data.state = CreateTablesState::CreateMetadata;
        Ok(Status::executing(true))
    }

    /// Creates table metadata for logical tables and update corresponding physical
    /// table's metadata.
    ///
    /// Abort(not-retry):
    /// - Failed to create table metadata.
    pub async fn on_create_metadata(&mut self) -> Result<Status> {
        let physical_table_name = self.update_physical_table_metadata().await?;
        let table_ids = self.create_logical_tables_metadata().await;
        // The physical update is committed even if a logical metadata batch failed.
        let invalidation = match physical_table_name {
            Some(name) => self.invalidate_physical_table_cache(name).await,
            None => Ok(()),
        };
        // Only release the poison on broadcast failure if both writes succeeded.
        let table_ids = table_ids?;
        invalidation.map_err(crate::error::Error::with_clean_poisons)?;
        Ok(Status::done_with_output(table_ids))
    }

    fn event_locators(&self) -> impl Iterator<Item = TableDdlLocator> + '_ {
        self.data.tasks.iter().map(|task| {
            TableDdlLocator::new(
                &task.create_table.catalog_name,
                &task.create_table.schema_name,
                &task.create_table.table_name,
            )
            .with_physical_table_id(self.data.physical_table_id)
        })
    }
}

#[async_trait]
impl Procedure for CreateLogicalTablesProcedure {
    fn type_name(&self) -> &str {
        Self::TYPE_NAME
    }

    async fn execute(&mut self, ctx: &ProcedureContext) -> ProcedureResult<Status> {
        let state = &self.data.state;

        let _timer = metrics::METRIC_META_PROCEDURE_CREATE_TABLES
            .with_label_values(&[state.as_ref()])
            .start_timer();

        match state {
            CreateTablesState::Prepare => self.on_prepare().await,
            CreateTablesState::DatanodeCreateRegions => self.on_datanode_create_regions(ctx).await,
            CreateTablesState::CreateMetadata => self.on_create_metadata().await,
        }
        .map_err(map_to_procedure_error)
    }

    fn dump(&self) -> ProcedureResult<String> {
        serde_json::to_string(&self.data).context(ToJsonSnafu)
    }

    fn rollback_supported(&self) -> bool {
        self.data.column_ids.needs_recalibration()
            && matches!(
                self.data.state,
                CreateTablesState::DatanodeCreateRegions | CreateTablesState::CreateMetadata
            )
    }

    async fn rollback(&mut self, _: &ProcedureContext) -> ProcedureResult<()> {
        invalidate_calibration(&self.context, self.data.physical_table_id)
            .await
            .map_err(map_to_procedure_error)
    }

    fn poison_keys(&self) -> common_procedure::PoisonKeys {
        common_procedure::PoisonKeys::new([table_poison_key(self.data.physical_table_id)])
    }

    fn lock_key(&self) -> LockKey {
        // CatalogLock, SchemaLock,
        // TableLock
        // TableNameLock(s)
        let mut lock_key = Vec::with_capacity(2 + 1 + self.data.tasks.len());
        let table_ref = self.data.tasks[0].table_ref();
        lock_key.push(CatalogLock::Read(table_ref.catalog).into());
        lock_key.push(SchemaLock::read(table_ref.catalog, table_ref.schema).into());
        lock_key.push(TableLock::Write(self.data.physical_table_id).into());

        for task in &self.data.tasks {
            lock_key.push(
                TableNameLock::new(
                    &task.create_table.catalog_name,
                    &task.create_table.schema_name,
                    &task.create_table.table_name,
                )
                .into(),
            );
        }
        LockKey::new(lock_key)
    }

    fn event(&self, ctx: &EventContext<'_>) -> Option<Box<dyn Event>> {
        if !ctx
            .event_type_filter
            .allows(TableDdlEventType::CreateLogicalTables.as_str())
        {
            return None;
        }
        let event = match &ctx.trigger {
            EventTrigger::Submitted => TableDdlEvent::create_logical_tables_submitted(
                self.event_locators(),
                self.data.tasks.len(),
            ),
            EventTrigger::Succeeded => match ctx.lifecycle_state {
                ProcedureState::Done {
                    output: Some(output),
                } => output
                    .downcast_ref::<Vec<TableId>>()
                    .map(|table_ids| {
                        debug_assert_eq!(self.data.tasks.len(), table_ids.len());
                        let locators = self
                            .event_locators()
                            .zip(table_ids)
                            .map(|(locator, table_id)| locator.with_table_id(*table_id));
                        TableDdlEvent::create_logical_tables_succeeded(locators)
                    })
                    .unwrap_or_else(|| {
                        TableDdlEvent::lifecycle(
                            TableDdlEventType::CreateLogicalTables,
                            self.event_locators(),
                        )
                    }),
                _ => TableDdlEvent::lifecycle(
                    TableDdlEventType::CreateLogicalTables,
                    self.event_locators(),
                ),
            },
            _ => TableDdlEvent::lifecycle(
                TableDdlEventType::CreateLogicalTables,
                self.event_locators(),
            ),
        };

        Some(Box::new(event))
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CreateTablesData {
    state: CreateTablesState,
    tasks: Vec<CreateTableTask>,
    table_ids_already_exists: Vec<Option<TableId>>,
    physical_table_id: TableId,
    physical_region_numbers: Vec<RegionNumber>,
    physical_columns: Vec<ColumnMetadata>,
    #[serde(default)]
    column_ids: MetricColumnIds,
    /// Partition column names of the physical table.
    ///
    /// Procedures persisted before engine identity columns were filtered may store them
    /// here, so the merge re-checks the names instead of trusting this list.
    physical_partition_columns: Vec<String>,
}

impl CreateTablesData {
    pub fn state(&self) -> &CreateTablesState {
        &self.state
    }

    fn all_create_table_exprs(&self) -> Vec<&CreateTableExpr> {
        self.tasks
            .iter()
            .map(|task| &task.create_table)
            .collect::<Vec<_>>()
    }

    /// Returns the remaining tasks.
    /// The length of tasks must be greater than 0.
    fn remaining_tasks(&self) -> Vec<(TableInfo, TableRouteValue)> {
        self.tasks
            .iter()
            .zip(self.table_ids_already_exists.iter())
            .flat_map(|(task, table_id)| {
                if table_id.is_none() {
                    let table_info = task.table_info.clone();
                    let table_route = TableRouteValue::logical(self.physical_table_id);
                    Some((table_info, table_route))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, AsRefStr)]
pub enum CreateTablesState {
    /// Prepares to create the tables
    Prepare,
    /// Creates regions on the Datanode
    DatanodeCreateRegions,
    /// Creates metadata
    CreateMetadata,
}

fn create_column_names<'a>(
    tasks: &'a [CreateTableTask],
    existing_table_ids: &[Option<TableId>],
) -> Vec<&'a str> {
    tasks
        .iter()
        .zip(existing_table_ids)
        .filter(|(_, existing)| existing.is_none())
        .flat_map(|(task, _)| {
            task.table_info
                .meta
                .schema
                .column_schemas()
                .iter()
                .map(|c| c.name.as_str())
        })
        .collect()
}
