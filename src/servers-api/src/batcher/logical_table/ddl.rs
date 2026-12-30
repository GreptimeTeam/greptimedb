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

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use catalog::CatalogManagerRef;
use operator::batcher::DdlBatchHandler;
use operator::batcher::logical_table::{
    DdlStage, LogicalTableAlter, LogicalTableChanges, LogicalTableCreate, LogicalTableDdl,
    execute_ddl_batch,
};
use operator::batcher::metadata;
use operator::insert::is_bulk_logical_table;
use session::context::QueryContextRef;
use snafu::ResultExt;
use table::metadata::{TableId, TableInfoRef};
use table::requests::SEMANTIC_PER_TABLE_INDEX_KEY;

use crate::batcher::logical_table::{
    LogicalTablePendingRowsBatcher, PendingRowsSchemaAltererRef, physical_table_name,
};
use crate::error::{self, Error, Result};
use crate::metrics::PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED;

type DdlRequest = operator::batcher::logical_table::DdlRequest<Error>;

impl LogicalTablePendingRowsBatcher {
    /// Submits both phases together and returns only this caller's resolved tables.
    /// Returns the batch error or a channel error if the worker exits without replying.
    pub(crate) async fn submit_ddl(
        &self,
        ctx: &QueryContextRef,
        changes: LogicalTableChanges,
    ) -> Result<Vec<TableInfoRef>> {
        let (request, completion) = DdlRequest::new(changes);
        // Per-table options already travel with CREATE. They must not split
        // otherwise compatible contexts or leak from one submission to another.
        let mut ddl_ctx = ctx.clone();
        if ctx.extension(SEMANTIC_PER_TABLE_INDEX_KEY).is_some() {
            Arc::make_mut(&mut ddl_ctx).remove_extension(SEMANTIC_PER_TABLE_INDEX_KEY);
        }
        self.ddl_batcher
            .submit(physical_table_name(ctx), ddl_ctx, request)
            .await;
        completion
            .await
            .map_err(|_| error::BatcherChannelClosedSnafu.build())?
            .context(error::LogicalTableDdlSnafu)
    }
}

/// Executes merged schema changes through the frontend schema adapter.
#[derive(Clone)]
pub(crate) struct LogicalTableDdlHandler {
    catalog_manager: CatalogManagerRef,
    schema_alterer: PendingRowsSchemaAltererRef,
    table_ids: metadata::TableIdReader,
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
            table_ids: metadata::TableIdReader::new(1, 128),
        }
    }
}

#[async_trait]
impl DdlBatchHandler for LogicalTableDdlHandler {
    type Request = DdlRequest;

    async fn execute(&self, ctx: QueryContextRef, requests: Vec<DdlRequest>) {
        execute_ddl_batch(
            &LogicalTableDdlContext {
                handler: self.clone(),
                ctx,
            },
            requests,
        )
        .await;
    }
}

#[derive(Clone)]
struct LogicalTableDdlContext {
    handler: LogicalTableDdlHandler,
    ctx: QueryContextRef,
}

impl LogicalTableDdlContext {
    fn resolver(&self) -> metadata::LogicalTableResolver<'_> {
        metadata::LogicalTableResolver::new(self.handler.catalog_manager.as_ref(), &self.ctx)
    }
}

impl LogicalTableDdl for LogicalTableDdlContext {
    type Error = Error;

    async fn create(&self, tables: &[LogicalTableCreate]) -> Result<()> {
        let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
            .with_label_values(&["align_batch_create_tables"])
            .start_timer();
        self.handler
            .schema_alterer
            .create_tables_if_missing_batch(
                self.ctx.current_catalog(),
                &self.ctx.current_schema(),
                tables,
                self.ctx.clone(),
            )
            .await
    }

    async fn alter(&self, tables: &[LogicalTableAlter]) -> Result<()> {
        let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
            .with_label_values(&["align_batch_add_missing_columns"])
            .start_timer();
        self.handler
            .schema_alterer
            .add_missing_prom_tag_columns_batch(
                self.ctx.current_catalog(),
                &self.ctx.current_schema(),
                tables,
                self.ctx.clone(),
            )
            .await
    }

    async fn current_table_ids(
        &self,
        tables: &[LogicalTableAlter],
    ) -> Option<Vec<Option<TableId>>> {
        self.resolver()
            .current_table_ids(&self.handler.table_ids, tables)
            .await
    }

    async fn lookup_tables(
        &self,
        names: Vec<String>,
        stage: DdlStage,
    ) -> Result<HashMap<String, TableInfoRef>> {
        let stage = match stage {
            DdlStage::AfterCreate => "align_resolve_table_after_create",
            DdlStage::BeforeAlter => "align_batch_recheck_alter",
            DdlStage::AfterAlter => "align_resolve_table_after_schema_alter",
        };
        let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
            .with_label_values(&[stage])
            .start_timer();
        Ok(self.resolver().refresh(names).await?)
    }

    fn check_binding(
        &self,
        name: &str,
        expected: Option<TableId>,
        current: Option<&TableInfoRef>,
    ) -> Result<TableInfoRef> {
        if let Some(info) = metadata::bound_table(current, expected)
            && is_bulk_logical_table(info, physical_table_name(&self.ctx))
        {
            return Ok(info.clone());
        }
        error::LogicalTableChangedSnafu {
            reason: format!("destination changed for '{name}'"),
        }
        .fail()
    }

    fn missing_tags(&self, table: &LogicalTableCreate, info: &TableInfoRef) -> Result<Vec<String>> {
        crate::prom_row_builder::identify_missing_columns_from_proto(
            &table.columns,
            &info.meta.schema,
        )
    }
}
