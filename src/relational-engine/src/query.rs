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
use datatypes::schema::{Schema, SchemaRef};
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
    pub(crate) fn create_stream(&self) -> SendableRecordBatchStream {
        stream::create_stream(
            self.opts.clone(),
            self.connection.clone(),
            self.remote_table.clone(),
            self.sql.clone(),
            self.params.clone(),
            self.schema.clone(),
            self.scan_to_remote.clone(),
        )
    }
}

impl RelationalRegion {
    pub async fn prepare_scan(&self, request: ScanRequest) -> Result<RelationalScanPlan> {
        let options = self.relational_options()?;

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

        // The predicate translator must see only the real remote columns: a
        // filter on the synthetic time index (`greptime_timestamp`, filled
        // locally) must fail the existence check rather than be pushed as a
        // remote `WHERE` against a column the remote table does not have.
        let remote_schema = Schema::new(
            self.metadata
                .schema
                .column_schemas()
                .iter()
                .filter(|column| !column.is_time_index())
                .cloned()
                .collect(),
        );
        let (where_clause, params) = filter::build_where(&request.filters, &remote_schema);
        let sql = connection::build_select_sql(
            &options.remote_table,
            &opts,
            &select_names,
            where_clause.as_deref(),
        )?;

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
