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
use std::sync::Arc;

use api::v1::{ColumnSchema, RowInsertRequests, Rows, SemanticType};
use async_trait::async_trait;
use common_time::timestamp::TimeUnit;
use datatypes::schema::SchemaRef;
use operator::batcher::logical_table::{
    LogicalTableAlter, LogicalTableChanges, LogicalTableCreate,
};
use operator::insert::{
    apply_per_table_semantic_options, is_bulk_logical_table, parse_per_table_semantic_index,
};
use session::context::QueryContextRef;
use snafu::OptionExt;
use table::metadata::TableId;
use table::table_name::TableName;

use crate::batcher::logical_table::LogicalTablePendingRowsBatcher;
use crate::batcher::logical_table::batch_convert::RecordBatchWithTsIdx;
use crate::error;
use crate::error::Result;
use crate::http::prom_store::physical_table_name;
use crate::metrics::PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED;
use crate::prom_row_builder::{
    build_prom_create_table_schema_from_proto, identify_missing_columns_from_proto,
    rows_to_aligned_record_batch,
};

#[async_trait]
pub trait PendingRowsSchemaAlterer: Send + Sync {
    /// Returns whether `ctx` permits creating and altering tables. The batcher
    /// cannot honor a disabled auto-create policy, so such requests keep the
    /// ordinary insert path.
    fn auto_create_enabled(&self, ctx: &QueryContextRef) -> bool;

    /// Batch-create multiple logical tables that are missing.
    async fn create_tables_if_missing_batch(
        &self,
        catalog: &str,
        schema: &str,
        tables: &[LogicalTableCreate],
        ctx: QueryContextRef,
    ) -> Result<()>;

    /// Batch-alter multiple logical tables to add missing tag columns.
    async fn add_missing_prom_tag_columns_batch(
        &self,
        catalog: &str,
        schema: &str,
        tables: &[LogicalTableAlter],
        ctx: QueryContextRef,
    ) -> Result<()>;
}

pub type PendingRowsSchemaAltererRef = Arc<dyn PendingRowsSchemaAlterer>;

/// Intermediate planning state for resolving and preparing logical tables
/// before row-to-batch alignment.
struct TableResolutionPlan {
    /// Resolved table schema and table id by logical table name.
    region_schemas: HashMap<String, (SchemaRef, TableId)>,
    changes: LogicalTableChanges,
}

impl LogicalTablePendingRowsBatcher {
    /// Converts proto `RowInsertRequests` directly into aligned `RecordBatch`es
    /// in a single pass, handling table creation, schema alteration, column
    /// renaming, reordering, and null-filling without building intermediate
    /// RecordBatches.
    pub(in crate::batcher::logical_table) async fn build_and_align_table_batches(
        &self,
        requests: &RowInsertRequests,
        ctx: &QueryContextRef,
    ) -> Result<(Vec<(String, u32, RecordBatchWithTsIdx)>, usize)> {
        let schema = ctx.current_schema();

        let (table_rows, total_rows) = Self::collect_non_empty_table_rows(requests);
        if total_rows == 0 {
            return Ok((Vec::new(), 0));
        }

        let mut plan = self
            .plan_table_resolution(&schema, ctx, &table_rows)
            .await?;

        // New tables are created on the request's selected physical table;
        // their time index must use the physical table's unit (a missing
        // physical table is auto-created in the configured auto-create unit
        // by the schema alterer, matching the fallback here).
        if !plan.changes.creates.is_empty() {
            let physical_unit = self.physical_time_index_unit_or_default(ctx).await;
            let index = parse_per_table_semantic_index(ctx);
            for table in &mut plan.changes.creates {
                align_create_schema_time_index(&mut table.columns, physical_unit);
                apply_per_table_semantic_options(
                    &mut table.semantic_options,
                    index.as_ref(),
                    &schema,
                    &table.name,
                );
            }
        }

        if !plan.changes.is_empty() {
            let resolved = self.submit_ddl(ctx, plan.changes).await?;
            for info in resolved {
                plan.region_schemas.insert(
                    info.name.clone(),
                    (info.meta.schema.clone(), info.table_id()),
                );
            }
        }

        let aligned_batches = Self::build_aligned_batches(&table_rows, &plan.region_schemas)?;

        Ok((aligned_batches, total_rows))
    }
}

/// Rewrites the time index column of a create-table schema to `unit`, if the
/// schema carries a timestamp column in another unit.
fn align_create_schema_time_index(request_schema: &mut [ColumnSchema], unit: TimeUnit) {
    for column in request_schema {
        if column.semantic_type == SemanticType::Timestamp as i32 {
            column.datatype = api::helper::timestamp_datatype(unit) as i32;
            column.datatype_extension = None;
        }
    }
}

impl LogicalTablePendingRowsBatcher {
    /// Extracts non-empty `(table_name, rows)` pairs and computes total row
    /// count across the retained entries.
    fn collect_non_empty_table_rows(requests: &RowInsertRequests) -> (Vec<(&str, &Rows)>, usize) {
        let mut table_rows: Vec<(&str, &Rows)> = Vec::with_capacity(requests.inserts.len());
        let mut total_rows = 0;

        for request in &requests.inserts {
            let Some(rows) = &request.rows else {
                continue;
            };
            if rows.rows.is_empty() {
                continue;
            }

            total_rows += rows.rows.len();
            table_rows.push((request.table_name.as_str(), rows));
        }

        (table_rows, total_rows)
    }
}

impl LogicalTablePendingRowsBatcher {
    /// Resolves table metadata and classifies each table into existing,
    /// to-create, and to-alter groups used by subsequent DDL steps.
    async fn plan_table_resolution(
        &self,
        schema: &str,
        ctx: &QueryContextRef,
        table_rows: &[(&str, &Rows)],
    ) -> Result<TableResolutionPlan> {
        let mut plan = TableResolutionPlan {
            region_schemas: HashMap::with_capacity(table_rows.len()),
            changes: LogicalTableChanges::default(),
        };

        let resolved_tables = {
            let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
                .with_label_values(&["align_resolve_table"])
                .start_timer();
            let catalog = ctx.current_catalog();
            if let [(name, _)] = table_rows {
                // Keep the common single-metric lookup borrowed. Building a
                // qualified TableName here would copy all three components.
                vec![
                    self.catalog_manager
                        .table(catalog, schema, name, Some(ctx))
                        .await?,
                ]
            } else {
                let mut names = Vec::with_capacity(table_rows.len());
                let mut seen = HashSet::new();
                for &(name, _) in table_rows {
                    if !seen.insert(name) {
                        return error::InvalidPromRemoteRequestSnafu {
                            msg: format!("Found duplicated table name in RowInsertRequest: {name}"),
                        }
                        .fail();
                    }
                    names.push(TableName::new(catalog, schema, name));
                }
                self.catalog_manager
                    .tables_by_names(&names, Some(ctx))
                    .await?
            }
        };

        for ((table_name, rows), table) in table_rows.iter().zip(resolved_tables) {
            let rows_schema = &rows.schema;
            if let Some(table) = table {
                let table_info = table.table_info();
                if !is_bulk_logical_table(&table_info, physical_table_name(ctx)) {
                    return error::LogicalTableChangedSnafu {
                        reason: format!("incompatible destination for {table_name}"),
                    }
                    .fail();
                }
                let table_id = table_info.ident.table_id;
                let region_schema = &table_info.meta.schema;

                let missing_columns = {
                    let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
                        .with_label_values(&["align_identify_missing_columns"])
                        .start_timer();
                    identify_missing_columns_from_proto(rows_schema, region_schema.as_ref())?
                };
                if missing_columns.is_empty() {
                    plan.region_schemas
                        .insert((*table_name).to_string(), (region_schema.clone(), table_id));
                } else {
                    plan.changes.alters.push(LogicalTableAlter {
                        name: (*table_name).to_string(),
                        table_id,
                        columns: missing_columns,
                    });
                }
            } else {
                let request_schema = {
                    let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
                        .with_label_values(&["align_build_create_table_schema"])
                        .start_timer();
                    build_prom_create_table_schema_from_proto(rows_schema)?
                };
                plan.changes.creates.push(LogicalTableCreate {
                    name: (*table_name).to_string(),
                    columns: request_schema,
                    ..Default::default()
                });
            }
        }

        Ok(plan)
    }
}

impl LogicalTablePendingRowsBatcher {
    /// Converts proto rows to `RecordBatch` values aligned to resolved region
    /// schemas and returns `(table_name, table_id, batch)` tuples.
    pub(in crate::batcher::logical_table) fn build_aligned_batches(
        table_rows: &[(&str, &Rows)],
        region_schemas: &HashMap<String, (SchemaRef, TableId)>,
    ) -> Result<Vec<(String, u32, RecordBatchWithTsIdx)>> {
        let mut aligned_batches = Vec::with_capacity(table_rows.len());
        for (table_name, rows) in table_rows {
            let (region_schema, table_id) =
                region_schemas
                    .get(*table_name)
                    .with_context(|| error::UnexpectedResultSnafu {
                        reason: format!("Region schema not resolved for table: {}", table_name),
                    })?;

            let record_batch = {
                let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
                    .with_label_values(&["align_rows_to_record_batch"])
                    .start_timer();
                rows_to_aligned_record_batch(rows, region_schema)?
            };
            aligned_batches.push((table_name.to_string(), *table_id, record_batch));
        }

        Ok(aligned_batches)
    }
}

#[cfg(test)]
mod tests {

    use api::v1::value::ValueData;
    use api::v1::{
        ColumnDataType, ColumnSchema, Row, RowInsertRequest, RowInsertRequests, Rows, SemanticType,
        Value,
    };
    use arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
    use common_query::prelude::greptime_timestamp;

    use crate::batcher::logical_table::LogicalTablePendingRowsBatcher;
    use crate::batcher::logical_table::batch_convert::TableBatch;
    use crate::batcher::logical_table::flow_notifier::extract_timestamps;
    use crate::prom_row_builder::rows_to_aligned_record_batch;

    #[test]
    fn test_extract_timestamps_uses_aligned_custom_timestamp_index() {
        let rows = Rows {
            schema: vec![
                ColumnSchema {
                    column_name: greptime_timestamp().to_string(),
                    datatype: ColumnDataType::TimestampMillisecond as i32,
                    semantic_type: SemanticType::Timestamp as i32,
                    ..Default::default()
                },
                ColumnSchema {
                    column_name: "host".to_string(),
                    datatype: ColumnDataType::String as i32,
                    semantic_type: SemanticType::Tag as i32,
                    ..Default::default()
                },
                ColumnSchema {
                    column_name: "greptime_value".to_string(),
                    datatype: ColumnDataType::Float64 as i32,
                    semantic_type: SemanticType::Field as i32,
                    ..Default::default()
                },
            ],
            rows: vec![
                Row {
                    values: vec![
                        Value {
                            value_data: Some(ValueData::TimestampMillisecondValue(1000)),
                        },
                        Value {
                            value_data: Some(ValueData::StringValue("host-1".to_string())),
                        },
                        Value {
                            value_data: Some(ValueData::F64Value(1.0)),
                        },
                    ],
                },
                Row {
                    values: vec![
                        Value {
                            value_data: Some(ValueData::TimestampMillisecondValue(2000)),
                        },
                        Value {
                            value_data: Some(ValueData::StringValue("host-2".to_string())),
                        },
                        Value {
                            value_data: Some(ValueData::F64Value(2.0)),
                        },
                    ],
                },
            ],
        };
        let target_schema = ArrowSchema::new(vec![
            Field::new("host", ArrowDataType::Utf8, true),
            Field::new(
                "timestamp",
                ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("greptime_value", ArrowDataType::Float64, true),
        ]);
        let batch = rows_to_aligned_record_batch(
            &rows,
            &datatypes::schema::Schema::try_from(target_schema).unwrap(),
        )
        .unwrap();
        assert_eq!(1, batch.timestamp_index);
        let table_batch = TableBatch {
            table_name: "cpu".to_string(),
            table_id: 42,
            row_count: batch.batch.num_rows(),
            batches: vec![batch],
        };

        assert_eq!(vec![1000, 2000], extract_timestamps(&table_batch));
    }

    #[test]
    fn test_collect_non_empty_table_rows_filters_empty_payloads() {
        let requests = RowInsertRequests {
            inserts: vec![
                RowInsertRequest {
                    table_name: "cpu".to_string(),
                    rows: Some(mock_rows(2, "host")),
                },
                RowInsertRequest {
                    table_name: "mem".to_string(),
                    rows: Some(mock_rows(0, "host")),
                },
                RowInsertRequest {
                    table_name: "disk".to_string(),
                    rows: None,
                },
            ],
        };

        let (table_rows, total_rows) =
            LogicalTablePendingRowsBatcher::collect_non_empty_table_rows(&requests);

        assert_eq!(2, total_rows);
        assert_eq!(1, table_rows.len());
        assert_eq!("cpu", table_rows[0].0);
        assert_eq!(2, table_rows[0].1.rows.len());
    }

    fn mock_rows(row_count: usize, schema_name: &str) -> Rows {
        Rows {
            schema: vec![ColumnSchema {
                column_name: schema_name.to_string(),
                ..Default::default()
            }],
            rows: (0..row_count).map(|_| Row { values: vec![] }).collect(),
        }
    }
}
