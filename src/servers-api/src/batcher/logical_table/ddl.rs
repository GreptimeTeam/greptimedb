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

use api::v1::ColumnSchema;
use async_trait::async_trait;
use catalog::CatalogManagerRef;
use operator::batcher::DdlBatchHandler;
use operator::batcher::logical_table::{SchemaChange, execute_ddl_batch};
use session::context::QueryContextRef;
use snafu::ResultExt;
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
        self.ddl_batcher
            .submit(physical_table_name(ctx), ctx.clone(), request)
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
        tables: Vec<(String, Vec<ColumnSchema>)>,
    ) -> Result<()> {
        let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
            .with_label_values(&["align_batch_create_tables"])
            .start_timer();
        let creates = tables
            .iter()
            .map(|(name, schema)| (name.as_str(), schema.as_slice()))
            .collect::<Vec<_>>();
        // The frontend rechecks existence before CREATE. Each caller reads the
        // winner back and submits any tags still missing from its own rows.
        self.schema_alterer
            .create_tables_if_missing_batch(
                ctx.current_catalog(),
                &ctx.current_schema(),
                &creates,
                ctx.clone(),
            )
            .await
    }

    async fn alter_tables(
        &self,
        ctx: &QueryContextRef,
        mut tables: Vec<(String, Vec<String>)>,
    ) -> Result<()> {
        let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
            .with_label_values(&["align_batch_add_missing_columns"])
            .start_timer();
        let catalog = ctx.current_catalog();
        let schema = ctx.current_schema();
        // A preceding batch may already have added some or all requested tags.
        let names = tables
            .iter()
            .map(|(name, _)| TableName::new(catalog, &schema, name))
            .collect::<Vec<_>>();
        let resolved = self
            .catalog_manager
            .tables_by_names(&names, Some(ctx))
            .await?;
        for ((_, columns), table) in tables.iter_mut().zip(resolved) {
            if let Some(table) = table {
                let info = table.table_info();
                columns.retain(|column| info.meta.schema.column_schema_by_name(column).is_none());
            }
        }
        let alters = tables
            .iter()
            .filter(|(_, columns)| !columns.is_empty())
            .map(|(name, columns)| (name.as_str(), columns.as_slice()))
            .collect::<Vec<_>>();
        if alters.is_empty() {
            return Ok(());
        }
        self.schema_alterer
            .add_missing_prom_tag_columns_batch(catalog, &schema, &alters, ctx.clone())
            .await
    }
}

#[async_trait]
impl DdlBatchHandler for LogicalTableDdlHandler {
    type Request = DdlRequest;

    async fn execute(&self, ctx: QueryContextRef, requests: Vec<DdlRequest>) {
        execute_ddl_batch(requests, |change| {
            let ctx = &ctx;
            async move {
                match change {
                    SchemaChange::Create(tables) => self.create_tables(ctx, tables).await,
                    SchemaChange::Alter(tables) => self.alter_tables(ctx, tables).await,
                }
            }
        })
        .await;
    }
}
