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

//! Elasticsearch index templates and index mappings, stored in
//! `greptime_private.elasticsearch_metadata` of each catalog:
//!
//! | column | type | |
//! | --- | --- | --- |
//! | `kind` | string, tag | `index_template`, `template`, `index` or `data_stream` |
//! | `db` | string, tag | the database the template or index belongs to |
//! | `name` | string, tag | the template or index name |
//! | `body` | string | the JSON document as the client sent it |
//! | `ts` | timestamp(ms), time index | always 0, so a write replaces the row with the same key |

use std::collections::HashMap;
use std::sync::Arc;

use api::v1::value::ValueData;
use api::v1::{
    ColumnDataType, ColumnDef, ColumnSchema as PbColumnSchema, Row, RowInsertRequest,
    RowInsertRequests, Rows, SemanticType,
};
use auth::{LOG_WRITE, PermissionReq};
use common_catalog::consts::{
    DEFAULT_PRIVATE_SCHEMA_NAME, ELASTICSEARCH_METADATA_TABLE_NAME, default_engine,
};
use common_error::ext::BoxedError;
use common_meta::rpc::ddl::TriggerReason;
use common_query::OutputData;
use common_recordbatch::util as record_util;
use common_time::FOREVER;
use datafusion::common::TableReference;
use datafusion::datasource::DefaultTableSource;
use datafusion::logical_expr::col;
use datafusion_expr::{DmlStatement, Expr, LogicalPlan, lit};
use datatypes::arrow::array::{Array, AsArray};
use servers_api::error::{
    CollectRecordbatchSnafu, DataFusionSnafu, ExecuteQuerySnafu, NotSupportedSnafu,
    Result as ServerResult, TableNotFoundSnafu,
};
use servers_api::query_handler::ElasticsearchMetadataKind;
use session::context::{QueryContextBuilder, QueryContextRef};
use snafu::{OptionExt, ResultExt};
use table::TableRef;
use table::requests::TTL_KEY;
use table::table::adapter::DfTableProviderAdapter;

use crate::instance::Instance;

const KIND_COLUMN: &str = "kind";
const DB_COLUMN: &str = "db";
const NAME_COLUMN: &str = "name";
const BODY_COLUMN: &str = "body";
const TS_COLUMN: &str = "ts";

fn columns() -> [(&'static str, ColumnDataType, SemanticType); 5] {
    [
        (KIND_COLUMN, ColumnDataType::String, SemanticType::Tag),
        (DB_COLUMN, ColumnDataType::String, SemanticType::Tag),
        (NAME_COLUMN, ColumnDataType::String, SemanticType::Tag),
        (BODY_COLUMN, ColumnDataType::String, SemanticType::Field),
        (
            TS_COLUMN,
            ColumnDataType::TimestampMillisecond,
            SemanticType::Timestamp,
        ),
    ]
}

impl Instance {
    /// Templates are part of the Elasticsearch ingestion API that log shippers call with
    /// their write credentials, so every operation needs the log write permission.
    fn check_elasticsearch_metadata_permission(&self, ctx: &QueryContextRef) -> ServerResult<()> {
        self.check_permission(ctx, PermissionReq::Action(LOG_WRITE))
    }

    async fn elasticsearch_metadata_table(
        &self,
        ctx: &QueryContextRef,
    ) -> ServerResult<Option<TableRef>> {
        Ok(self
            .catalog_manager
            .table(
                ctx.current_catalog(),
                DEFAULT_PRIVATE_SCHEMA_NAME,
                ELASTICSEARCH_METADATA_TABLE_NAME,
                Some(ctx),
            )
            .await?)
    }

    async fn create_elasticsearch_metadata_table_if_not_exists(
        &self,
        ctx: &QueryContextRef,
    ) -> ServerResult<TableRef> {
        if let Some(table) = self.elasticsearch_metadata_table(ctx).await? {
            return Ok(table);
        }

        let catalog = ctx.current_catalog();
        let mut create_table_expr = api::v1::CreateTableExpr {
            catalog_name: catalog.to_string(),
            schema_name: DEFAULT_PRIVATE_SCHEMA_NAME.to_string(),
            table_name: ELASTICSEARCH_METADATA_TABLE_NAME.to_string(),
            desc: "Elasticsearch index templates and index mappings".to_string(),
            column_defs: columns()
                .into_iter()
                .map(|(name, data_type, semantic_type)| ColumnDef {
                    name: name.to_string(),
                    data_type: data_type as i32,
                    is_nullable: false,
                    default_constraint: vec![],
                    semantic_type: semantic_type as i32,
                    comment: String::new(),
                    datatype_extension: None,
                    options: None,
                })
                .collect(),
            time_index: TS_COLUMN.to_string(),
            primary_keys: vec![
                KIND_COLUMN.to_string(),
                DB_COLUMN.to_string(),
                NAME_COLUMN.to_string(),
            ],
            create_if_not_exists: true,
            table_options: HashMap::from([(TTL_KEY.to_string(), FOREVER.to_string())]),
            table_id: None,
            engine: default_engine().to_string(),
        };
        self.statement_executor
            .create_table_inner(
                &mut create_table_expr,
                None,
                ctx.clone(),
                TriggerReason::AutoCreate,
            )
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?;

        self.elasticsearch_metadata_table(ctx)
            .await?
            .context(TableNotFoundSnafu {
                catalog: catalog.to_string(),
                schema: DEFAULT_PRIVATE_SCHEMA_NAME.to_string(),
                table: ELASTICSEARCH_METADATA_TABLE_NAME.to_string(),
            })
    }

    /// The table lives in the caller's catalog; reads and writes to it run in that
    /// catalog's private schema.
    fn elasticsearch_metadata_ctx(table: &TableRef) -> QueryContextRef {
        let info = table.table_info();
        QueryContextBuilder::default()
            .current_catalog(info.catalog_name.clone())
            .current_schema(info.schema_name.clone())
            .build()
            .into()
    }

    pub(crate) async fn put_elasticsearch_metadata_inner(
        &self,
        kind: ElasticsearchMetadataKind,
        db: &str,
        name: &str,
        body: &str,
        ctx: QueryContextRef,
    ) -> ServerResult<()> {
        self.check_elasticsearch_metadata_permission(&ctx)?;
        let table = self
            .create_elasticsearch_metadata_table_if_not_exists(&ctx)
            .await?;

        let schema = columns()
            .into_iter()
            .map(|(name, datatype, semantic_type)| PbColumnSchema {
                column_name: name.to_string(),
                datatype: datatype.into(),
                semantic_type: semantic_type.into(),
                ..Default::default()
            })
            .collect();
        let row = Row {
            values: vec![
                ValueData::StringValue(kind.as_str().to_string()).into(),
                ValueData::StringValue(db.to_string()).into(),
                ValueData::StringValue(name.to_string()).into(),
                ValueData::StringValue(body.to_string()).into(),
                ValueData::TimestampMillisecondValue(0).into(),
            ],
        };
        let requests = RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: ELASTICSEARCH_METADATA_TABLE_NAME.to_string(),
                rows: Some(Rows {
                    schema,
                    rows: vec![row],
                }),
            }],
        };
        self.inserter
            .handle_row_inserts(
                requests,
                Self::elasticsearch_metadata_ctx(&table),
                &self.statement_executor,
                false,
                false,
            )
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?;
        Ok(())
    }

    fn elasticsearch_metadata_filter(
        kind: ElasticsearchMetadataKind,
        db: &str,
        name: Option<&str>,
    ) -> Expr {
        let filter = col(KIND_COLUMN)
            .eq(lit(kind.as_str()))
            .and(col(DB_COLUMN).eq(lit(db)));
        match name {
            Some(name) => filter.and(col(NAME_COLUMN).eq(lit(name))),
            None => filter,
        }
    }

    pub(crate) async fn list_elasticsearch_metadata_inner(
        &self,
        kind: ElasticsearchMetadataKind,
        db: &str,
        name: Option<&str>,
        ctx: QueryContextRef,
    ) -> ServerResult<Vec<(String, String)>> {
        self.check_elasticsearch_metadata_permission(&ctx)?;
        let Some(table) = self.elasticsearch_metadata_table(&ctx).await? else {
            return Ok(vec![]);
        };

        let dataframe = self
            .query_engine
            .read_table(table.clone())
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?
            .filter(Self::elasticsearch_metadata_filter(kind, db, name))
            .context(DataFusionSnafu)?
            .select_columns(&[NAME_COLUMN, BODY_COLUMN])
            .context(DataFusionSnafu)?;
        let output = self
            .query_engine
            .execute(
                dataframe.into_parts().1,
                Self::elasticsearch_metadata_ctx(&table),
            )
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?
            .map_dictionary_to_values()
            .context(CollectRecordbatchSnafu)?;
        let stream = match output.data {
            OutputData::Stream(stream) => stream,
            OutputData::RecordBatches(batches) => batches.as_stream(),
            OutputData::AffectedRows(_) => {
                return NotSupportedSnafu {
                    feat: "affected rows from a scan of greptime_private.elasticsearch_metadata",
                }
                .fail();
            }
        };
        let batches = record_util::collect(stream)
            .await
            .context(CollectRecordbatchSnafu)?;

        let mut documents = Vec::new();
        for batch in &batches {
            let (Some(names), Some(bodies)) = (
                batch.column(0).as_string_opt::<i32>(),
                batch.column(1).as_string_opt::<i32>(),
            ) else {
                return NotSupportedSnafu {
                    feat: "non-string columns in greptime_private.elasticsearch_metadata",
                }
                .fail();
            };
            for i in 0..names.len() {
                documents.push((names.value(i).to_string(), bodies.value(i).to_string()));
            }
        }
        documents.sort_unstable();
        Ok(documents)
    }

    pub(crate) async fn delete_elasticsearch_metadata_inner(
        &self,
        kind: ElasticsearchMetadataKind,
        db: &str,
        name: &str,
        ctx: QueryContextRef,
    ) -> ServerResult<bool> {
        if self
            .list_elasticsearch_metadata_inner(kind, db, Some(name), ctx.clone())
            .await?
            .is_empty()
        {
            return Ok(false);
        }
        // The list above found the row, so the table exists.
        let table = self
            .elasticsearch_metadata_table(&ctx)
            .await?
            .context(TableNotFoundSnafu {
                catalog: ctx.current_catalog().to_string(),
                schema: DEFAULT_PRIVATE_SCHEMA_NAME.to_string(),
                table: ELASTICSEARCH_METADATA_TABLE_NAME.to_string(),
            })?;
        let info = table.table_info();
        let rows = self
            .query_engine
            .read_table(table.clone())
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?
            .filter(Self::elasticsearch_metadata_filter(kind, db, Some(name)))
            .context(DataFusionSnafu)?;
        let plan = LogicalPlan::Dml(DmlStatement::new(
            TableReference::full(
                info.catalog_name.clone(),
                info.schema_name.clone(),
                info.name.clone(),
            ),
            Arc::new(DefaultTableSource::new(Arc::new(
                DfTableProviderAdapter::new(table.clone()),
            ))),
            datafusion_expr::WriteOp::Delete,
            Arc::new(rows.into_parts().1),
        ));
        self.query_engine
            .execute(plan, Self::elasticsearch_metadata_ctx(&table))
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?;
        Ok(true)
    }
}
