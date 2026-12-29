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

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use api::v1::{ColumnSchema, SemanticType};
use async_trait::async_trait;
use catalog::CatalogManagerRef;
use operator::batcher::DdlBatchHandler;
use operator::statement::ddl::validate_table_name;
use session::context::QueryContextRef;
use snafu::ResultExt;
use table::table_name::TableName;
use tokio::sync::oneshot;

use crate::batcher::logical_table::{
    LogicalTablePendingRowsBatcher, PendingRowsSchemaAltererRef, physical_table_name,
};
use crate::error::{self, Error, Result};
use crate::metrics::PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED;

/// One request's missing logical tables or tag columns for a physical table.
pub(crate) enum SchemaChange {
    Create(Vec<(String, Vec<ColumnSchema>)>),
    Alter(Vec<(String, Vec<String>)>),
}

type ResponseSender = oneshot::Sender<Result<(), Arc<Error>>>;

/// A schema change and the completion channel for its originating request.
pub(crate) struct DdlRequest {
    change: SchemaChange,
    response: ResponseSender,
}

impl LogicalTablePendingRowsBatcher {
    /// Waits for the shared DDL result before the caller refreshes its schemas.
    /// Returns the batch error or a channel error if the worker exits without replying.
    pub(crate) async fn submit_ddl(
        &self,
        ctx: &QueryContextRef,
        change: SchemaChange,
    ) -> Result<()> {
        let (response, rx) = oneshot::channel();
        self.ddl_batcher
            .submit(
                physical_table_name(ctx),
                ctx.clone(),
                DdlRequest { change, response },
            )
            .await;
        rx.await
            .map_err(|_| error::BatcherChannelClosedSnafu.build())?
            .context(error::LogicalTableDdlSnafu)
    }
}

/// Merges compatible CREATE schemas and deduplicates ALTER tags per table.
/// Conflicting CREATE definitions execute separately, each with its own waiters.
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
        tables: &HashMap<String, LogicalTableSchema>,
    ) -> Result<()> {
        let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
            .with_label_values(&["align_batch_create_tables"])
            .start_timer();
        let creates = tables
            .iter()
            .map(|(name, schema)| (name.as_str(), schema.columns.as_slice()))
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
        tables: HashMap<String, Vec<String>>,
    ) -> Result<()> {
        let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
            .with_label_values(&["align_batch_add_missing_columns"])
            .start_timer();
        let catalog = ctx.current_catalog();
        let schema = ctx.current_schema();
        // A preceding batch may already have added some or all requested tags.
        let mut tables = tables.into_iter().collect::<Vec<_>>();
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
        let mut creates = HashMap::<String, LogicalTableSchema>::new();
        let mut alters = HashMap::<String, Vec<String>>::new();
        let mut create_waiters = Vec::new();
        let mut alter_waiters = Vec::new();
        for DdlRequest { change, response } in requests {
            match change {
                SchemaChange::Create(tables) => {
                    // Reject the whole submission before any of its tables join another request.
                    if let Err(err) = tables
                        .iter()
                        .try_for_each(|(name, _)| validate_table_name(name))
                    {
                        let _ = response.send(Err(Arc::new(err.into())));
                        continue;
                    }
                    if tables.iter().any(|(name, columns)| {
                        creates
                            .get(name)
                            .is_some_and(|schema| !schema.compatible(columns))
                    }) {
                        notify(
                            std::mem::take(&mut create_waiters),
                            self.create_tables(&ctx, &creates).await,
                        );
                        creates.clear();
                    }
                    for (name, columns) in tables {
                        match creates.entry(name) {
                            Entry::Vacant(entry) => {
                                entry.insert(LogicalTableSchema::new(columns));
                            }
                            Entry::Occupied(mut entry) => entry.get_mut().merge(columns),
                        }
                    }
                    create_waiters.push(response);
                }
                SchemaChange::Alter(tables) => {
                    for (name, columns) in tables {
                        alters.entry(name).or_default().extend(columns);
                    }
                    alter_waiters.push(response);
                }
            }
        }
        if !create_waiters.is_empty() {
            notify(create_waiters, self.create_tables(&ctx, &creates).await);
        }
        if !alter_waiters.is_empty() {
            for columns in alters.values_mut() {
                let mut seen = HashSet::new();
                columns.retain(|name| seen.insert(name.clone()));
            }
            notify(alter_waiters, self.alter_tables(&ctx, alters).await);
        }
    }
}

/// Keeps the first request's column order and appends new tags in arrival order.
struct LogicalTableSchema {
    columns: Vec<ColumnSchema>,
    positions: HashMap<String, usize>,
    non_tags: Vec<usize>,
}

impl LogicalTableSchema {
    fn new(columns: Vec<ColumnSchema>) -> Self {
        let mut positions = HashMap::with_capacity(columns.len());
        let mut non_tags = Vec::new();
        for (idx, column) in columns.iter().enumerate() {
            positions.insert(column.column_name.clone(), idx);
            if column.semantic_type != SemanticType::Tag as i32 {
                non_tags.push(idx);
            }
        }
        Self {
            columns,
            positions,
            non_tags,
        }
    }

    // Keep conflicting column definitions in separate executions. The caller
    // reconciles with the actual catalog schema after CREATE IF NOT EXISTS.
    fn compatible(&self, columns: &[ColumnSchema]) -> bool {
        self.non_tags
            .iter()
            .map(|&idx| &self.columns[idx])
            .eq(columns
                .iter()
                .filter(|col| col.semantic_type != SemanticType::Tag as i32))
            && columns.iter().all(|column| {
                self.positions
                    .get(&column.column_name)
                    .is_none_or(|&idx| self.columns[idx] == *column)
            })
    }

    fn merge(&mut self, columns: Vec<ColumnSchema>) {
        for column in columns {
            if !self.positions.contains_key(&column.column_name) {
                self.positions
                    .insert(column.column_name.clone(), self.columns.len());
                self.columns.push(column);
            }
        }
    }
}

fn notify(waiters: Vec<ResponseSender>, result: Result<()>) {
    let result = result.map_err(Arc::new);
    for waiter in waiters {
        let _ = waiter.send(result.clone());
    }
}
