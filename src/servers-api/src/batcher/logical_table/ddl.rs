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

//! Automatic schema changes for the shared Prometheus and OTLP logical table batcher.

#[cfg(test)]
mod tests;

use async_trait::async_trait;
use catalog::CatalogManagerRef;
use operator::batcher::DdlBatchHandler;
use operator::batcher::logical_table::{
    LogicalTableAlter, LogicalTableCreate, SchemaChange, execute_ddl_batch, split_ddl_batches,
};
use operator::insert::is_bulk_logical_table;
use session::context::QueryContextRef;
use snafu::ResultExt;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use table::metadata::TableInfoRef;
use table::requests::SEMANTIC_PER_TABLE_INDEX_KEY;
use table::table_name::TableName;

use crate::batcher::logical_table::{
    LogicalTablePendingRowsBatcher, PendingRowsSchemaAltererRef, physical_table_name,
};
use crate::error::{self, Error, Result};
use crate::metrics::PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED;

type DdlRequest = operator::batcher::logical_table::DdlRequest<Error>;

impl LogicalTablePendingRowsBatcher {
    /// Waits for the shared DDL result before the caller refreshes its schemas.
    /// Returns the batch error or a channel error if the worker exits without replying.
    pub(crate) async fn submit_ddl(
        &self,
        ctx: &QueryContextRef,
        change: SchemaChange,
    ) -> Result<()> {
        let (request, rx) = DdlRequest::new(change);
        // Per-table options already travel with CREATE. They must not split
        // otherwise compatible contexts or leak from one submission to another.
        let mut ddl_ctx = ctx.clone();
        if ctx.extension(SEMANTIC_PER_TABLE_INDEX_KEY).is_some() {
            Arc::make_mut(&mut ddl_ctx).remove_extension(SEMANTIC_PER_TABLE_INDEX_KEY);
        }
        self.ddl_batcher
            .submit(physical_table_name(ctx), ddl_ctx, request)
            .await;
        rx.await
            .map_err(|_| error::BatcherChannelClosedSnafu.build())?
            .context(error::LogicalTableDdlSnafu)
    }
}

/// Executes merged schema changes through the frontend schema adapter.
pub(crate) struct LogicalTableDdlHandler {
    catalog_manager: CatalogManagerRef,
    schema_alterer: PendingRowsSchemaAltererRef,
}

impl LogicalTableDdlHandler {
    /// Uses the catalog to recheck pending tags before submitting changes.
    pub(crate) fn new(
        catalog_manager: CatalogManagerRef,
        schema_alterer: PendingRowsSchemaAltererRef,
    ) -> Self {
        Self {
            catalog_manager,
            schema_alterer,
        }
    }

    async fn create_tables(
        &self,
        ctx: &QueryContextRef,
        tables: Vec<LogicalTableCreate>,
    ) -> Result<()> {
        let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
            .with_label_values(&["align_batch_create_tables"])
            .start_timer();
        // The frontend rechecks existence before CREATE. Each caller reads the
        // winner back and submits any tags still missing from its own rows.
        self.schema_alterer
            .create_tables_if_missing_batch(
                ctx.current_catalog(),
                &ctx.current_schema(),
                &tables,
                ctx.clone(),
            )
            .await
    }

    async fn resolve_alters(
        &self,
        ctx: &QueryContextRef,
        requests: &[DdlRequest],
    ) -> Result<HashMap<String, TableInfoRef>> {
        let mut seen = HashSet::new();
        let schema = ctx.current_schema();
        let names = requests
            .iter()
            .flat_map(DdlRequest::alters)
            .filter(|table| seen.insert(&table.name))
            .map(|table| TableName::new(ctx.current_catalog(), &schema, &table.name))
            .collect::<Vec<_>>();
        if names.is_empty() {
            return Ok(HashMap::new());
        }
        let resolved = self
            .catalog_manager
            .tables_by_names(&names, Some(ctx))
            .await?;
        Ok(names
            .into_iter()
            .zip(resolved)
            .filter_map(|(name, table)| table.map(|table| (name.table_name, table.table_info())))
            .collect())
    }

    async fn alter_tables(
        &self,
        ctx: &QueryContextRef,
        mut tables: Vec<LogicalTableAlter>,
        resolved: &HashMap<String, TableInfoRef>,
    ) -> Result<()> {
        let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
            .with_label_values(&["align_batch_add_missing_columns"])
            .start_timer();
        for table in &mut tables {
            if let Some(info) = resolved.get(&table.name) {
                table
                    .columns
                    .retain(|column| info.meta.schema.column_schema_by_name(column).is_none());
            }
        }
        tables.retain(|table| !table.columns.is_empty());
        if tables.is_empty() {
            return Ok(());
        }
        self.schema_alterer
            .add_missing_prom_tag_columns_batch(
                ctx.current_catalog(),
                &ctx.current_schema(),
                &tables,
                ctx.clone(),
            )
            .await
    }
}

#[async_trait]
impl DdlBatchHandler for LogicalTableDdlHandler {
    type Request = DdlRequest;

    async fn execute(&self, ctx: QueryContextRef, requests: Vec<DdlRequest>) {
        for batch in split_ddl_batches(requests) {
            let resolved = match self.resolve_alters(&ctx, &batch).await {
                Ok(tables) => tables,
                Err(error) => {
                    let error = Arc::new(error);
                    for request in batch {
                        request.reject(error.clone());
                    }
                    continue;
                }
            };
            // Reject a stale submission before merging any of its columns.
            let requests = batch
                .into_iter()
                .filter_map(|request| {
                    let stale = request.alters().iter().find(|table| {
                        resolved.get(&table.name).is_none_or(|info| {
                            info.table_id() != table.table_id
                                || !is_bulk_logical_table(info, physical_table_name(&ctx))
                        })
                    });
                    if let Some(table) = stale {
                        let error = error::LogicalTableChangedSnafu {
                            reason: format!("ALTER target '{}' changed", table.name),
                        }
                        .build();
                        request.reject(Arc::new(error));
                        None
                    } else {
                        Some(request)
                    }
                })
                .collect();
            execute_ddl_batch(requests, |change| async {
                match change {
                    SchemaChange::Create(tables) => self.create_tables(&ctx, tables).await,
                    SchemaChange::Alter(tables) => self.alter_tables(&ctx, tables, &resolved).await,
                }
            })
            .await;
        }
    }
}
