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

use std::sync::Arc;

use common_error::ext::BoxedError;
use common_meta::key::schema_name::SchemaNameKey;
use common_query::Output;
use common_telemetry::tracing;
use session::context::QueryContextRef;
use session::table_name::table_idents_to_full_name;
use snafu::{OptionExt, ResultExt};
use sql::ast::ObjectNamePartExt;
use sql::statements::OptionMap;
use sql::statements::show::{
    ShowColumns, ShowCreateFlow, ShowCreateView, ShowDatabases, ShowFlowStatus, ShowFlows,
    ShowIndex, ShowKind, ShowProcessList, ShowRegion, ShowTableStatus, ShowTables, ShowVariables,
    ShowViews,
};
use store_api::metric_engine_consts::{LOGICAL_TABLE_METADATA_KEY, is_metric_engine};
use store_api::mito_engine_options::SST_FORMAT_KEY;
use table::TableRef;
use table::metadata::{TableInfoRef, TableType};
use table::table_name::TableName;

use crate::error::{
    self, CatalogSnafu, ExecLogicalPlanSnafu, ExecuteStatementSnafu, ExternalSnafu,
    FindViewInfoSnafu, InvalidSqlSnafu, Result, TableMetadataManagerSnafu, ViewInfoNotFoundSnafu,
    ViewNotFoundSnafu,
};
use crate::statement::StatementExecutor;
use crate::statement::partition::create_partitions_stmt;

impl StatementExecutor {
    #[tracing::instrument(skip_all)]
    pub(super) async fn show_databases(
        &self,
        stmt: ShowDatabases,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_databases(stmt, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub(super) async fn show_tables(
        &self,
        stmt: ShowTables,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_tables(stmt, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub(super) async fn show_table_status(
        &self,
        stmt: ShowTableStatus,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_table_status(stmt, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub(super) async fn show_columns(
        &self,
        stmt: ShowColumns,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_columns(stmt, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub(super) async fn show_index(
        &self,
        stmt: ShowIndex,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_index(stmt, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(ExecuteStatementSnafu)
    }

    pub(super) async fn show_region(
        &self,
        stmt: ShowRegion,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_region(stmt, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn show_create_database(
        &self,
        database_name: &str,
        opts: OptionMap,
        query_ctx: &QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_create_database(database_name, opts, query_ctx)
            .context(ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn show_create_table(
        &self,
        table_name: TableName,
        table: TableRef,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        let mut table_info = table.table_info();
        let partition_column_names: Vec<_> =
            table_info.meta.partition_column_names().cloned().collect();

        if let Some(latest) = self
            .table_metadata_manager
            .table_info_manager()
            .get(table_info.table_id())
            .await
            .context(TableMetadataManagerSnafu)?
        {
            let mut latest_info = latest.into_inner().table_info;

            if !partition_column_names.is_empty() {
                latest_info.meta.partition_key_indices = partition_column_names
                    .iter()
                    .filter_map(|name| latest_info.meta.schema.column_index_by_name(name.as_str()))
                    .collect();
            }

            table_info = Arc::new(latest_info);
        }

        table_info = self
            .with_current_physical_table_info(&table_name, table_info)
            .await?;

        if table_info.table_type != TableType::Base {
            return error::ShowCreateTableBaseOnlySnafu {
                table_name: table_name.to_string(),
                table_type: table_info.table_type,
            }
            .fail();
        }

        let schema_options = self
            .table_metadata_manager
            .schema_manager()
            .get(SchemaNameKey {
                catalog: &table_name.catalog_name,
                schema: &table_name.schema_name,
            })
            .await
            .context(TableMetadataManagerSnafu)?
            .map(|v| v.into_inner());

        let partition_info = self
            .partition_manager
            .find_physical_partition_info(table_info.table_id())
            .await
            .context(error::FindTablePartitionRuleSnafu {
                table_name: &table_name.table_name,
            })?;

        let partitions = create_partitions_stmt(&mut table_info, &partition_info.partitions)?;

        query::sql::show_create_table(table_info, schema_options, partitions, query_ctx)
            .context(ExecuteStatementSnafu)
    }

    /// `show_create_table` receives `table` from the catalog view (which already carries
    /// the current physical table name), but re-reading the latest `TableInfo` replaces
    /// `table_info` wholesale and drops that refresh. Re-resolve the physical table by
    /// route and return a display copy of `table_info` with `on_physical_table` set to
    /// the current physical table name and `sst_format` copied from the physical table's
    /// DDL option, dropping a stale `sst_format` when the physical table is gone.
    ///
    /// That `sst_format` is the physical table's declared option, not a read of its data
    /// region manifest: a physical table created with an explicit `primary_key` retains
    /// that option even though the metric engine normalizes its new data region to flat,
    /// and the options alone cannot distinguish that case from a later ALTER to
    /// `primary_key`.
    async fn with_current_physical_table_info(
        &self,
        table_name: &TableName,
        mut table_info: TableInfoRef,
    ) -> Result<TableInfoRef> {
        if !is_metric_engine(&table_info.meta.engine)
            || !table_info
                .meta
                .options
                .extra_options
                .contains_key(LOGICAL_TABLE_METADATA_KEY)
        {
            return Ok(table_info);
        }

        let (physical_table_id, _) = self
            .partition_manager
            .find_physical_table_route_with_id(table_info.table_id())
            .await
            .context(error::FindTablePartitionRuleSnafu {
                table_name: &table_name.table_name,
            })?;

        let Some(physical) = self
            .table_metadata_manager
            .table_info_manager()
            .get(physical_table_id)
            .await
            .context(TableMetadataManagerSnafu)?
        else {
            if table_info
                .meta
                .options
                .extra_options
                .contains_key(SST_FORMAT_KEY)
            {
                Arc::make_mut(&mut table_info)
                    .meta
                    .options
                    .extra_options
                    .remove(SST_FORMAT_KEY);
            }
            return Ok(table_info);
        };

        let physical_table_info = physical.into_inner().table_info;
        let sst_format = physical_table_info.meta.options.physical_sst_format();

        let extra_options = &mut Arc::make_mut(&mut table_info).meta.options.extra_options;
        extra_options.insert(
            LOGICAL_TABLE_METADATA_KEY.to_string(),
            physical_table_info.name,
        );
        extra_options.insert(SST_FORMAT_KEY.to_string(), sst_format.to_string());
        Ok(table_info)
    }

    #[tracing::instrument(skip_all)]
    pub async fn show_create_table_for_pg(
        &self,
        table_name: TableName,
        table: TableRef,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        let table_info = table.table_info();
        if table_info.table_type != TableType::Base {
            return error::ShowCreateTableBaseOnlySnafu {
                table_name: table_name.to_string(),
                table_type: table_info.table_type,
            }
            .fail();
        }

        query::sql::show_create_foreign_table_for_pg(table, query_ctx)
            .context(ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn show_create_view(
        &self,
        show: ShowCreateView,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        let (catalog, schema, view) = table_idents_to_full_name(&show.view_name, &query_ctx)
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;

        let table_ref = self
            .catalog_manager
            .table(&catalog, &schema, &view, Some(&query_ctx))
            .await
            .context(CatalogSnafu)?
            .context(ViewNotFoundSnafu { view_name: &view })?;

        let view_id = table_ref.table_info().ident.table_id;

        let view_info = self
            .view_info_manager
            .get(view_id)
            .await
            .context(FindViewInfoSnafu { view_name: &view })?
            .context(ViewInfoNotFoundSnafu { view_name: &view })?;

        query::sql::show_create_view(show.view_name, &view_info.definition, query_ctx)
            .context(error::ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub(super) async fn show_views(
        &self,
        stmt: ShowViews,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_views(stmt, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub(super) async fn show_flows(
        &self,
        stmt: ShowFlows,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_flows(stmt, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub(super) async fn show_flow_status(
        &self,
        stmt: ShowFlowStatus,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_flow_status(stmt, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(ExecuteStatementSnafu)
    }

    #[cfg(feature = "enterprise")]
    #[tracing::instrument(skip_all)]
    pub(super) async fn show_triggers(
        &self,
        stmt: sql::statements::show::trigger::ShowTriggers,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_triggers(stmt, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn show_create_flow(
        &self,
        show: ShowCreateFlow,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        let obj_name = &show.flow_name;
        let (catalog_name, flow_name) = match &obj_name.0[..] {
            [flow] => (query_ctx.current_catalog().to_string(), flow.to_string_unquoted()),
            [catalog, flow] => (catalog.to_string_unquoted(), flow.to_string_unquoted()),
            _ => {
                return InvalidSqlSnafu {
                    err_msg: format!(
                        "expect flow name to be <catalog>.<flow_name> or <flow_name>, actual: {obj_name}",
                    ),
                }
                .fail()
            }
        };

        let flow_name_val = self
            .flow_metadata_manager
            .flow_name_manager()
            .get(&catalog_name, &flow_name)
            .await
            .context(error::TableMetadataManagerSnafu)?
            .context(error::FlowNotFoundSnafu {
                flow_name: &flow_name,
            })?;

        let flow_val = self
            .flow_metadata_manager
            .flow_info_manager()
            .get(flow_name_val.flow_id())
            .await
            .context(error::TableMetadataManagerSnafu)?
            .context(error::FlowNotFoundSnafu {
                flow_name: &flow_name,
            })?;

        query::sql::show_create_flow(flow_val, query_ctx).context(error::ExecuteStatementSnafu)
    }

    #[cfg(feature = "enterprise")]
    #[tracing::instrument(skip_all)]
    pub async fn show_create_trigger(
        &self,
        show: sql::statements::show::trigger::ShowCreateTrigger,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        let Some(trigger_querier) = self.trigger_querier.as_ref() else {
            return error::MissingTriggerQuerierSnafu.fail();
        };

        let obj_name = &show.trigger_name;
        let (catalog_name, trigger_name) = match &obj_name.0[..] {
            [trigger] => (query_ctx.current_catalog().to_string(), trigger.to_string_unquoted()),
            [catalog, trigger] => (catalog.to_string_unquoted(), trigger.to_string_unquoted()),
            _ => {
                return InvalidSqlSnafu {
                    err_msg: format!(
                        "expect trigger name to be <catalog>.<trigger_name> or <trigger_name>, actual: {obj_name}",
                    ),
                }
                .fail()
            }
        };
        trigger_querier
            .show_create_trigger(&catalog_name, &trigger_name, &query_ctx)
            .await
            .context(error::TriggerQuerierSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub fn show_variable(&self, stmt: ShowVariables, query_ctx: QueryContextRef) -> Result<Output> {
        if let Some(output) = query::sql::show_query_option(
            stmt.clone(),
            query_ctx.clone(),
            self.query_engine.as_ref(),
        )
        .context(error::ExecuteStatementSnafu)?
        {
            return Ok(output);
        }
        query::sql::show_variable(stmt, query_ctx).context(error::ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn show_collation(
        &self,
        kind: ShowKind,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_collations(kind, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(error::ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn show_charset(&self, kind: ShowKind, query_ctx: QueryContextRef) -> Result<Output> {
        query::sql::show_charsets(kind, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(error::ExecuteStatementSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn show_status(&self, query_ctx: QueryContextRef) -> Result<Output> {
        query::sql::show_status(query_ctx)
            .await
            .context(error::ExecuteStatementSnafu)
    }
    pub async fn show_search_path(&self, query_ctx: QueryContextRef) -> Result<Output> {
        query::sql::show_search_path(query_ctx)
            .await
            .context(error::ExecuteStatementSnafu)
    }

    pub async fn show_processlist(
        &self,
        stmt: ShowProcessList,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        query::sql::show_processlist(stmt, &self.query_engine, &self.catalog_manager, query_ctx)
            .await
            .context(ExecLogicalPlanSnafu)
    }
}
