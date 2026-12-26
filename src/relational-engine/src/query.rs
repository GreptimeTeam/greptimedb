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

//! Scan entry point: builds the remote `SELECT`, freezes the column mapping,
//! and hands the remote connection over to the streaming task.

use std::sync::Arc;

use common_recordbatch::SendableRecordBatchStream;
use common_relational::{RemoteTable, TargetError};
use datatypes::schema::SchemaRef;
use snafu::{ResultExt, ensure};
use store_api::storage::ScanRequest;

use crate::error::{ProjectSchemaSnafu, ProjectionOutOfBoundsSnafu, Result};
use crate::mysql::{connection, filter, stream};
use crate::region::RelationalRegion;

#[derive(Debug)]
pub(crate) struct RelationalScanPlan {
    opts: mysql_async::Opts,
    connection: String,
    remote_table: String,
    sql: String,
    params: Vec<mysql_async::Value>,
    schema: SchemaRef,
    scan_to_remote: Vec<Option<usize>>,
}

impl RelationalScanPlan {
    pub(crate) fn into_stream(self) -> SendableRecordBatchStream {
        stream::create_stream(
            self.opts,
            self.connection,
            self.remote_table,
            self.sql,
            self.params,
            self.schema,
            self.scan_to_remote,
        )
    }
}

impl RelationalRegion {
    pub async fn prepare_scan(&self, request: ScanRequest) -> Result<RelationalScanPlan> {
        let options = self.relational_options()?;

        use crate::error::{InvalidRemoteTableSnafu, MissingRemoteSchemaSnafu, UnsupportedSnafu};
        let target = RemoteTable::parse(&options.connection, &options.remote_table).map_err(
            |err| match err {
                TargetError::MissingDatabase => MissingRemoteSchemaSnafu {
                    remote_table: options.remote_table.clone(),
                }
                .build(),
                TargetError::InvalidTable => InvalidRemoteTableSnafu {
                    remote_table: options.remote_table.clone(),
                }
                .build(),
                _ => UnsupportedSnafu {
                    operation: "Invalid relational connection or target".to_string(),
                }
                .build(),
            },
        )?;
        let RemoteTable::MySql {
            database, table, ..
        } = target
        else {
            return UnsupportedSnafu {
                operation: "PostgreSQL external table scans are not supported yet".to_string(),
            }
            .fail();
        };

        // Eagerly parse the DSN and resolve the host, so a bad connection
        // surfaces here rather than as a first-batch stream error.
        let opts = connection::build_mysql_opts(&options.connection).await?;

        // Honor the requested projection: the scan stream must emit the
        // projected schema — DataFusion's `MergeScan` validates it against the
        // plan and does not project for us. The SQL still selects only the
        // remote columns the projection references (synthetic columns excluded).
        let scan_schema = match request.projection.as_deref() {
            Some(projection) => {
                let bounds = self.metadata.schema.num_columns();
                for index in projection {
                    ensure!(
                        *index < bounds,
                        ProjectionOutOfBoundsSnafu {
                            column_index: *index,
                            bounds,
                        }
                    );
                }
                Arc::new(
                    self.metadata
                        .schema
                        .try_project(projection)
                        .context(ProjectSchemaSnafu)?,
                )
            }
            None => self.metadata.schema.clone(),
        };
        let column_schemas = scan_schema.column_schemas().to_vec();

        // Freeze the remote column mapping. A relational external table has
        // exactly one synthetic column — the time index (`greptime_timestamp`,
        // identified by `is_time_index()`), which is filled from its default at
        // flush time; every other column is a real remote column. `scan_to_remote`
        // and the SQL `SELECT` list are derived in the same region-schema order,
        // so they cannot drift.
        let mut select_names: Vec<String> = Vec::new();
        let scan_to_remote: Vec<Option<usize>> = column_schemas
            .iter()
            .map(|column| {
                if column.is_time_index() {
                    None
                } else {
                    let idx = select_names.len();
                    select_names.push(column.name.clone());
                    Some(idx)
                }
            })
            .collect();

        let (where_clause, params) = filter::build_where(&request.filters, &self.metadata.schema);
        let sql =
            connection::build_select_sql(&database, &table, &select_names, where_clause.as_deref());

        Ok(RelationalScanPlan {
            opts,
            connection: options.connection,
            remote_table: options.remote_table,
            sql,
            params,
            schema: scan_schema,
            scan_to_remote,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::region::RelationalRegionRef;
    use crate::test_util::{new_test_column_metadata, new_test_object_store, new_test_options};
    use datafusion_expr::{Expr, col, lit};
    use store_api::region_request::{PathType, RegionCreateRequest};
    use store_api::storage::RegionId;

    use super::*;

    /// Builds a region whose timestamp column is the synthetic time index,
    /// mirroring a real external table (`ts` + remote `host`/`val` columns).
    async fn test_region() -> RelationalRegionRef {
        let (_dir, object_store) = new_test_object_store("test_prepare_scan_pushdown");
        let mut columns = new_test_column_metadata();
        columns[0].column_schema = columns[0].column_schema.clone().with_time_index(true);
        let request = RegionCreateRequest {
            engine: "relational".to_string(),
            column_metadatas: columns,
            primary_key: vec![1],
            options: new_test_options(),
            table_dir: "pushdown_region_dir/".to_string(),
            path_type: PathType::Bare,
            partition_expr_json: Some("".to_string()),
            requirements: Default::default(),
        };
        RelationalRegion::create(RegionId::new(1, 0), request, &object_store)
            .await
            .unwrap()
    }

    fn scan_with(filters: Vec<Expr>) -> ScanRequest {
        ScanRequest {
            filters,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_prepare_scan_pushes_int_comparison() {
        let region = test_region().await;
        let plan = region
            .prepare_scan(scan_with(vec![col("val").eq(lit(42i64))]))
            .await
            .unwrap();
        assert_eq!(
            plan.sql,
            "SELECT `host`, `val` FROM `db`.`remote_table` WHERE `val` = ?"
        );
        assert_eq!(plan.params, vec![mysql_async::Value::Int(42)]);
    }

    #[tokio::test]
    async fn test_prepare_scan_skips_non_pushable_filter() {
        let region = test_region().await;
        // String comparisons are deferred for charset/collation reasons (see
        // `filter::is_string_type`), so `host <> 'web'` is not pushed; the
        // pushable `val = 42` is still pushed.
        let plan = region
            .prepare_scan(scan_with(vec![
                col("val").eq(lit(42i64)),
                col("host").not_eq(lit("web")),
            ]))
            .await
            .unwrap();
        assert_eq!(
            plan.sql,
            "SELECT `host`, `val` FROM `db`.`remote_table` WHERE `val` = ?"
        );
        assert_eq!(plan.params, vec![mysql_async::Value::Int(42)]);
    }

    #[tokio::test]
    async fn test_prepare_scan_no_pushdown_for_string_or_time_index() {
        let region = test_region().await;

        // String `<>` is not pushed at all.
        let plan = region
            .prepare_scan(scan_with(vec![col("host").not_eq(lit("web"))]))
            .await
            .unwrap();
        assert!(
            !plan.sql.contains("WHERE"),
            "unexpected pushdown: {}",
            plan.sql
        );
        assert!(plan.params.is_empty());

        // A filter on the synthetic time index is structurally rejected (the
        // remote table has no such column).
        let plan = region
            .prepare_scan(scan_with(vec![col("ts").is_not_null()]))
            .await
            .unwrap();
        assert!(
            !plan.sql.contains("WHERE"),
            "unexpected pushdown: {}",
            plan.sql
        );
        assert!(plan.params.is_empty());
    }

    #[tokio::test]
    async fn test_prepare_scan_pushes_multiple_numeric_filters() {
        let region = test_region().await;
        let plan = region
            .prepare_scan(scan_with(vec![
                col("val").gt_eq(lit(10i64)),
                col("val").lt(lit(20i64)),
            ]))
            .await
            .unwrap();
        assert_eq!(
            plan.sql,
            "SELECT `host`, `val` FROM `db`.`remote_table` WHERE `val` >= ? AND `val` < ?"
        );
        assert_eq!(
            plan.params,
            vec![mysql_async::Value::Int(10), mysql_async::Value::Int(20),]
        );
    }
}
