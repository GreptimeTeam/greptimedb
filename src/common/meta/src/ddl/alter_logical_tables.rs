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

mod executor;
mod update_metadata;
mod validator;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use common_procedure::error::{FromJsonSnafu, Result as ProcedureResult, ToJsonSnafu};
use common_procedure::{Context, EventContext, EventTrigger, LockKey, Procedure, Status};
use common_telemetry::{debug, info};
pub use executor::make_alter_region_request;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use store_api::metadata::ColumnMetadata;
use strum::AsRefStr;
use table::metadata::{TableId, TableInfo};

use crate::cache_invalidator::Context as CacheContext;
use crate::ddl::DdlContext;
use crate::ddl::alter_logical_tables::executor::AlterLogicalTablesExecutor;
use crate::ddl::alter_logical_tables::validator::{
    AlterLogicalTableValidator, ValidatorResult, retain_unskipped,
};
use crate::ddl::event::table::{
    TableDdlEvent, TableDdlEventType, TableDdlLocator, alter_table_kind_name,
};
use crate::ddl::utils::map_to_procedure_error;
use crate::ddl::utils::metric_column_ids::{
    MetricColumnIds, invalidate_calibration, submit_region_requests,
};
use crate::error::Result;
use crate::instruction::CacheIdent;
use crate::key::DeserializedValueWithBytes;
use crate::key::table_info::TableInfoValue;
use crate::key::table_route::PhysicalTableRouteValue;
use crate::lock_key::{CatalogLock, SchemaLock, TableLock};
use crate::metrics;
use crate::poison_key::table_poison_key;
use crate::rpc::ddl::AlterTableTask;
use crate::rpc::router::{find_leaders, region_distribution};

pub struct AlterLogicalTablesProcedure {
    pub context: DdlContext,
    pub data: AlterTablesData,
    // Rebuild from the checkpoint on recovery instead of persisting a second schema.
    pending_updates: Option<Vec<(DeserializedValueWithBytes<TableInfoValue>, TableInfo)>>,
    /// Physical table route cache.
    pub physical_table_route: Option<PhysicalTableRouteValue>,
}

/// Builds the validator from the [`AlterTablesData`].
fn build_validator_from_alter_table_data<'a>(
    data: &'a AlterTablesData,
) -> AlterLogicalTableValidator<'a> {
    let physical_table_id = data.physical_table_id;
    let alters = data
        .tasks
        .iter()
        .map(|task| &task.alter_table)
        .collect::<Vec<_>>();
    AlterLogicalTableValidator::new(physical_table_id, alters, &data.logical_table_ids)
}

/// Builds the executor from the [`AlterTablesData`].
fn build_executor_from_alter_expr<'a>(data: &'a AlterTablesData) -> AlterLogicalTablesExecutor<'a> {
    debug_assert_eq!(data.tasks.len(), data.table_info_values.len());
    let alters = data
        .tasks
        .iter()
        .zip(data.table_info_values.iter())
        .map(|(task, table_info)| (table_info.table_info.ident.table_id, &task.alter_table))
        .collect::<Vec<_>>();
    AlterLogicalTablesExecutor::new(alters, &data.column_ids)
}

fn add_column_names<'a>(tasks: impl Iterator<Item = &'a AlterTableTask>) -> Vec<&'a str> {
    tasks
        .flat_map(|task| {
            let Some(api::v1::alter_table_expr::Kind::AddColumns(add)) = &task.alter_table.kind
            else {
                unreachable!("validated logical ALTER")
            };
            add.add_columns
                .iter()
                .filter_map(|c| c.column_def.as_ref().map(|def| def.name.as_str()))
        })
        .collect()
}

impl AlterLogicalTablesProcedure {
    pub const TYPE_NAME: &'static str = "metasrv-procedure::AlterLogicalTables";

    pub fn new(
        tasks: Vec<AlterTableTask>,
        physical_table_id: TableId,
        logical_table_ids: Vec<TableId>,
        context: DdlContext,
    ) -> Self {
        Self {
            context,
            data: AlterTablesData {
                state: AlterTablesState::Prepare,
                updated_on: DateTime::default(),
                tasks,
                table_info_values: vec![],
                physical_table_id,
                logical_table_ids,
                physical_table_info: None,
                physical_columns: vec![],
                column_ids: MetricColumnIds::default(),
                table_cache_keys_to_invalidate: vec![],
            },
            pending_updates: None,
            physical_table_route: None,
        }
    }

    pub fn from_json(json: &str, context: DdlContext) -> ProcedureResult<Self> {
        let data = serde_json::from_str(json).context(FromJsonSnafu)?;
        Ok(Self {
            context,
            data,
            pending_updates: None,
            physical_table_route: None,
        })
    }

    pub(crate) async fn on_prepare(&mut self) -> Result<Status> {
        let validator = build_validator_from_alter_table_data(&self.data);
        let ValidatorResult {
            num_skipped,
            skip_alter,
            table_info_values,
            physical_table_info,
            physical_table_route,
        } = validator
            .validate(&self.context.table_metadata_manager)
            .await?;

        let num_tasks = self.data.tasks.len();
        if num_skipped == num_tasks {
            info!("All the alter tasks are finished, will skip the procedure.");
            let cache_ident_keys = AlterLogicalTablesExecutor::build_cache_ident_keys(
                &physical_table_info,
                &table_info_values
                    .iter()
                    .map(|v| v.get_inner_ref())
                    .collect::<Vec<_>>(),
            );
            self.data.table_cache_keys_to_invalidate = cache_ident_keys;
            // Re-invalidate the table cache
            self.data.state = AlterTablesState::InvalidateTableCache;
            return Ok(Status::executing(true));
        } else if num_skipped > 0 {
            info!(
                "There are {} alter tasks, {} of them were already finished.",
                num_tasks, num_skipped
            );
        }

        // A failed calibration retries Prepare with the original pinned table IDs.
        let names = add_column_names(
            self.data
                .tasks
                .iter()
                .zip(&skip_alter)
                .filter(|(_, skip)| !**skip)
                .map(|(task, _)| task),
        );
        self.data.column_ids = MetricColumnIds::prepare(
            &self.context.node_manager,
            &physical_table_info,
            &physical_table_route.region_routes,
            names,
        )
        .await?;
        retain_unskipped(&mut self.data.tasks, &skip_alter);
        self.data.physical_table_info = Some(physical_table_info);
        self.data.table_info_values = table_info_values;
        debug_assert_eq!(self.data.tasks.len(), self.data.table_info_values.len());
        // A concurrent ALTER may have installed only part of this batch.
        self.data.updated_on = Utc::now();
        self.pending_updates = Some(self.build_update_metadata()?);
        self.physical_table_route = Some(physical_table_route);
        self.data.state = AlterTablesState::SubmitAlterRegionRequests;
        Ok(Status::executing(true))
    }

    pub(crate) async fn on_submit_alter_region_requests(
        &mut self,
        ctx: &Context,
    ) -> Result<Status> {
        self.fetch_physical_table_route_if_non_exist().await?;
        // Safety: fetched in `fetch_physical_table_route_if_non_exist`.
        let region_routes = &self.physical_table_route.as_ref().unwrap().region_routes;
        if self.data.column_ids.needs_prepare() {
            let names = add_column_names(self.data.tasks.iter());
            self.data.column_ids = MetricColumnIds::prepare_for_recovery(
                &self.context,
                self.data.physical_table_id,
                region_routes,
                names,
            )
            .await?;
            if self.data.column_ids.has_mapping() {
                // Persist the reconstructed mapping before any region write can land.
                return Ok(Status::executing(true));
            }
        }

        let executor = build_executor_from_alter_expr(&self.data);
        let distribution = region_distribution(region_routes);
        let requests = find_leaders(region_routes)
            .into_iter()
            .map(|peer| {
                let request = executor.make_request(&distribution[&peer.id].leader_regions)?;
                Ok((peer, request))
            })
            .collect::<Result<Vec<_>>>()?;
        self.data.physical_columns = submit_region_requests(
            &mut self.data.column_ids,
            ctx,
            &self.context,
            self.data.physical_table_id,
            region_routes,
            requests,
        )
        .await?;
        self.data.state = AlterTablesState::UpdateMetadata;
        Ok(Status::executing(true))
    }

    pub(crate) async fn on_update_metadata(&mut self) -> Result<Status> {
        self.update_physical_table_metadata().await?;
        self.update_logical_tables_metadata().await?;

        let logical_table_info_values = self
            .data
            .table_info_values
            .iter()
            .map(|v| v.get_inner_ref())
            .collect::<Vec<_>>();

        let cache_ident_keys = AlterLogicalTablesExecutor::build_cache_ident_keys(
            self.data.physical_table_info.as_ref().unwrap(),
            &logical_table_info_values,
        );
        self.data.table_cache_keys_to_invalidate = cache_ident_keys;
        self.data.clear_metadata_fields();

        self.data.state = AlterTablesState::InvalidateTableCache;
        // Keep the poison until both metadata updates commit. Otherwise a later
        // batch could reuse an ID or observe a stale logical schema.
        Ok(Status::executing_with_clean_poisons(true))
    }

    pub(crate) async fn on_invalidate_table_cache(&mut self) -> Result<Status> {
        let to_invalidate = &self.data.table_cache_keys_to_invalidate;

        let ctx = CacheContext {
            subject: Some(format!(
                "Invalidate table cache by altering logical tables, physical_table_id: {}",
                self.data.physical_table_id,
            )),
        };

        self.context
            .cache_invalidator
            .invalidate(&ctx, to_invalidate)
            .await?;
        Ok(Status::done())
    }

    /// Fetches the physical table route if it is not already fetched.
    async fn fetch_physical_table_route_if_non_exist(&mut self) -> Result<()> {
        if self.physical_table_route.is_none() {
            let (_, physical_table_route) = self
                .context
                .table_metadata_manager
                .table_route_manager()
                .get_physical_table_route(self.data.physical_table_id)
                .await?;
            self.physical_table_route = Some(physical_table_route);
        }

        Ok(())
    }
}

#[async_trait]
impl Procedure for AlterLogicalTablesProcedure {
    fn type_name(&self) -> &str {
        Self::TYPE_NAME
    }

    async fn execute(&mut self, ctx: &Context) -> ProcedureResult<Status> {
        let state = &self.data.state;

        let step = state.as_ref();

        let _timer = metrics::METRIC_META_PROCEDURE_ALTER_TABLE
            .with_label_values(&[step])
            .start_timer();
        debug!(
            "Executing alter logical tables procedure, state: {:?}",
            state
        );

        match state {
            AlterTablesState::Prepare => self.on_prepare().await,
            AlterTablesState::SubmitAlterRegionRequests => {
                self.on_submit_alter_region_requests(ctx).await
            }
            AlterTablesState::UpdateMetadata => self.on_update_metadata().await,
            AlterTablesState::InvalidateTableCache => self.on_invalidate_table_cache().await,
        }
        .inspect_err(|_| {
            // Reset the physical table route cache.
            self.physical_table_route = None;
        })
        .map_err(map_to_procedure_error)
    }

    fn dump(&self) -> ProcedureResult<String> {
        serde_json::to_string(&self.data).context(ToJsonSnafu)
    }

    fn rollback_supported(&self) -> bool {
        self.data.column_ids.needs_recalibration()
            && matches!(
                self.data.state,
                AlterTablesState::SubmitAlterRegionRequests | AlterTablesState::UpdateMetadata
            )
    }

    async fn rollback(&mut self, _: &Context) -> ProcedureResult<()> {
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
        let mut lock_key = Vec::with_capacity(2 + 1 + self.data.logical_table_ids.len());
        let table_ref = self.data.tasks[0].table_ref();
        lock_key.push(CatalogLock::Read(table_ref.catalog).into());
        lock_key.push(SchemaLock::read(table_ref.catalog, table_ref.schema).into());
        lock_key.push(TableLock::Write(self.data.physical_table_id).into());
        if self.data.logical_table_ids.is_empty() {
            // Pre-upgrade procedure state has no `logical_table_ids`, but a
            // dump taken after `Prepare` still carries the resolved table
            // snapshots — recover the logical locks from them.
            lock_key.extend(
                self.data
                    .table_info_values
                    .iter()
                    .map(|table| TableLock::Write(table.table_info.ident.table_id).into()),
            );
        } else {
            lock_key.extend(
                self.data
                    .logical_table_ids
                    .iter()
                    .map(|table_id| TableLock::Write(*table_id).into()),
            );
        }

        LockKey::new(lock_key)
    }

    fn event(&self, ctx: &EventContext<'_>) -> Option<Box<dyn common_event_recorder::Event>> {
        if !ctx
            .event_type_filter
            .allows(TableDdlEventType::AlterLogicalTables.as_str())
        {
            return None;
        }
        if ctx.trigger != EventTrigger::Submitted {
            return Some(Box::new(TableDdlEvent::lifecycle(
                TableDdlEventType::AlterLogicalTables,
                self.data.tasks.iter().map(|task| {
                    let table_ref = task.table_ref();
                    TableDdlLocator::new(table_ref.catalog, table_ref.schema, table_ref.table)
                        .with_physical_table_id(self.data.physical_table_id)
                }),
            )));
        }

        let locators = self.data.tasks.iter().map(|task| {
            let table_ref = task.table_ref();
            TableDdlLocator::new(table_ref.catalog, table_ref.schema, table_ref.table)
                .with_physical_table_id(self.data.physical_table_id)
        });
        let kinds = self
            .data
            .tasks
            .iter()
            .filter_map(|task| task.alter_table.kind.as_ref())
            .filter_map(alter_table_kind_name);
        Some(Box::new(TableDdlEvent::alter_logical_tables_submitted(
            locators,
            self.data.tasks.len(),
            kinds,
        )))
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AlterTablesData {
    state: AlterTablesState,
    /// Batch timestamp reused on retry so the metadata matches the CAS value.
    #[serde(default = "Utc::now")]
    updated_on: DateTime<Utc>,
    tasks: Vec<AlterTableTask>,
    /// Table info values before the alter operation.
    /// Corresponding one-to-one with the AlterTableTask in tasks.
    table_info_values: Vec<DeserializedValueWithBytes<TableInfoValue>>,
    /// Physical table info
    physical_table_id: TableId,
    /// Logical table ids resolved at submission time, so `lock_key` can name
    /// them before `Prepare` runs (procedure locks are fixed at submission).
    /// Empty when restored from pre-upgrade procedure state.
    #[serde(default)]
    logical_table_ids: Vec<TableId>,
    physical_table_info: Option<DeserializedValueWithBytes<TableInfoValue>>,
    physical_columns: Vec<ColumnMetadata>,
    #[serde(default)]
    column_ids: MetricColumnIds,
    table_cache_keys_to_invalidate: Vec<CacheIdent>,
}

impl AlterTablesData {
    /// Clears metadata snapshots after the update metadata step.
    ///
    /// Keep the tasks and physical table ID until the procedure finishes: lifecycle
    /// events use them to retain the logical table locator.
    fn clear_metadata_fields(&mut self) {
        self.table_info_values.clear();
        self.physical_table_info = None;
        self.physical_columns.clear();
        self.column_ids = MetricColumnIds::default();
    }
}

#[derive(Debug, Serialize, Deserialize, AsRefStr)]
enum AlterTablesState {
    /// Prepares to alter the table
    Prepare,
    SubmitAlterRegionRequests,
    /// Updates table metadata.
    UpdateMetadata,
    /// Broadcasts the invalidating table cache instruction.
    InvalidateTableCache,
}
