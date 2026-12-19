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

use api::v1::RowInsertRequests;
use api::v1::greptime_request::Request;
use api::v1::query_request::Query;
use async_trait::async_trait;
use catalog::memory::MemoryCatalogManager;
use catalog::system_schema::SystemSchemaProvider;
use catalog::system_schema::pg_catalog::PGCatalogProvider;
use catalog::{CatalogManager, CatalogManagerRef, RegisterTableRequest};
use common_catalog::consts::{DEFAULT_CATALOG_NAME, PG_CATALOG_NAME};
use common_error::ext::BoxedError;
use common_grpc::flight::do_put::DoPutResponse;
use common_query::Output;
use datafusion_expr::LogicalPlan;
use futures_util::TryFutureExt;
use query::options::QueryOptions;
use query::parser::{PromQuery, QueryStatement};
use query::query_engine::DescribeResult;
use query::{QueryEngineFactory, QueryEngineRef};
use servers::error::{ExecuteQuerySnafu, NotSupportedSnafu, Result};
use servers::query_handler::CopyInHandler;
use servers::query_handler::grpc::GrpcQueryHandler;
use servers::query_handler::sql::{ServerSqlQueryHandlerRef, SqlQueryHandler};
use session::context::QueryContextRef;
use snafu::{ResultExt, ensure};
use sql::parser::{ParseOptions, ParserContext};
use sql::statements::statement::Statement;
use table::TableRef;
use table::metadata::TableInfoRef;

mod http;
mod interceptor;
mod mysql;
mod postgres;
mod prom_remote_write;
mod prom_remote_write_v2_test;
mod tls;

/// An [`OpenTelemetryProtocolHandler`] test double that counts signal
/// invocations and never ingests anything: flushed OTLP copies complete
/// immediately, and tests can assert whether ingestion was reached at
/// all.
pub struct CountingOtlpHandler {
    calls: std::sync::atomic::AtomicUsize,
    pipeline_options: pipeline::PipelineOptions,
}

impl CountingOtlpHandler {
    pub fn new() -> Self {
        Self {
            calls: std::sync::atomic::AtomicUsize::new(0),
            pipeline_options: pipeline::PipelineOptions::default(),
        }
    }

    pub fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn invoked(&self) {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Default for CountingOtlpHandler {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl servers::query_handler::PipelineHandler for CountingOtlpHandler {
    async fn insert(&self, _input: RowInsertRequests, _ctx: QueryContextRef) -> Result<Output> {
        unimplemented!("not part of this test double")
    }

    async fn insert_all(
        &self,
        _inputs: Vec<(QueryContextRef, RowInsertRequests)>,
    ) -> Result<Vec<Result<Output>>> {
        unimplemented!("not part of this test double")
    }

    fn check_pipeline_query_permission(
        &self,
        _query_ctx: &QueryContextRef,
        _name: Option<&str>,
    ) -> Result<()> {
        Ok(())
    }

    async fn get_pipeline(
        &self,
        _name: &str,
        _version: pipeline::PipelineVersion,
        _query_ctx: QueryContextRef,
    ) -> Result<std::sync::Arc<pipeline::Pipeline>> {
        unimplemented!("not part of this test double")
    }

    async fn insert_pipeline(
        &self,
        _name: &str,
        _content_type: &str,
        _pipeline: &str,
        _query_ctx: QueryContextRef,
    ) -> Result<pipeline::PipelineInfo> {
        unimplemented!("not part of this test double")
    }

    async fn delete_pipeline(
        &self,
        _name: &str,
        _version: pipeline::PipelineVersion,
        _query_ctx: QueryContextRef,
    ) -> Result<Option<()>> {
        unimplemented!("not part of this test double")
    }

    async fn get_table(
        &self,
        _table: &str,
        _query_ctx: &session::context::QueryContext,
    ) -> std::result::Result<Option<std::sync::Arc<table::Table>>, catalog::error::Error> {
        Ok(None)
    }

    fn pipeline_options(&self) -> &pipeline::PipelineOptions {
        &self.pipeline_options
    }

    fn build_pipeline(&self, _pipeline: &str) -> Result<pipeline::Pipeline> {
        unimplemented!("not part of this test double")
    }

    async fn get_pipeline_str(
        &self,
        _name: &str,
        _version: pipeline::PipelineVersion,
        _query_ctx: QueryContextRef,
    ) -> Result<(String, datatypes::timestamp::TimestampNanosecond)> {
        unimplemented!("not part of this test double")
    }
}

#[async_trait]
impl servers::query_handler::OpenTelemetryProtocolHandler for CountingOtlpHandler {
    async fn metrics(
        &self,
        _request: otel_arrow_rust::proto::opentelemetry::collector::metrics::v1::ExportMetricsServiceRequest,
        _ctx: QueryContextRef,
        _memory_limiter: Option<(servers::request_memory_limiter::ServerMemoryLimiter, u64)>,
    ) -> Result<servers::query_handler::MetricsIngestOutcome> {
        self.invoked();
        Ok(Default::default())
    }

    async fn traces(
        &self,
        _pipeline_handler: servers::query_handler::PipelineHandlerRef,
        _request: opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest,
        _pipeline: pipeline::PipelineWay,
        _pipeline_params: pipeline::GreptimePipelineParams,
        _table_name: String,
        _ctx: QueryContextRef,
    ) -> Result<servers::query_handler::TraceIngestOutcome> {
        self.invoked();
        Ok(Default::default())
    }

    async fn logs(
        &self,
        _pipeline_handler: servers::query_handler::PipelineHandlerRef,
        _request: opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest,
        _pipeline: pipeline::PipelineWay,
        _pipeline_params: pipeline::GreptimePipelineParams,
        _table_name: String,
        _ctx: QueryContextRef,
    ) -> Result<Vec<Output>> {
        self.invoked();
        Ok(vec![Output::new_with_affected_rows(0)])
    }
}

pub struct DummyInstance {
    query_engine: QueryEngineRef,
}

impl DummyInstance {
    fn new(query_engine: QueryEngineRef) -> Self {
        Self { query_engine }
    }

    pub fn catalog_manager(&self) -> CatalogManagerRef {
        self.query_engine.engine_state().catalog_manager().clone()
    }
}

/// A [`CopyInHandler`] test double: resolves tables through the catalog
/// manager and records the insert requests instead of writing them.
pub struct RecordingCopyInHandler {
    catalog_manager: CatalogManagerRef,
    pub requests: std::sync::Mutex<Vec<RowInsertRequests>>,
}

impl RecordingCopyInHandler {
    pub fn new(catalog_manager: CatalogManagerRef) -> Self {
        Self {
            catalog_manager,
            requests: Default::default(),
        }
    }
}

#[async_trait]
impl CopyInHandler for RecordingCopyInHandler {
    // The catalog restriction is an Instance concern; this test double
    // records writes and accepts every scope.
    async fn copy_in_validate_scope(
        &self,
        _catalog: &str,
        _schema: &str,
        _query_ctx: QueryContextRef,
    ) -> Result<()> {
        Ok(())
    }

    async fn copy_in_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        _query_ctx: QueryContextRef,
    ) -> Result<Option<TableInfoRef>> {
        Ok(self
            .catalog_manager
            .table(catalog, schema, table, None)
            .await
            .unwrap()
            .map(|table| table.table_info()))
    }

    async fn copy_in_insert(
        &self,
        requests: RowInsertRequests,
        _query_ctx: QueryContextRef,
    ) -> Result<Output> {
        let rows: usize = requests
            .inserts
            .iter()
            .map(|insert| {
                insert
                    .rows
                    .as_ref()
                    .map(|rows| rows.rows.len())
                    .unwrap_or(0)
            })
            .sum();
        self.requests.lock().unwrap().push(requests);
        Ok(Output::new_with_affected_rows(rows))
    }
}

#[async_trait]
impl SqlQueryHandler for DummyInstance {
    async fn do_query(&self, query: &str, query_ctx: QueryContextRef) -> Vec<Result<Output>> {
        let mut results = vec![];

        let statements = ParserContext::create_with_dialect(
            query,
            query_ctx.sql_dialect(),
            ParseOptions::default(),
        )
        .map(|x| x.into_iter().map(QueryStatement::Sql).collect::<Vec<_>>())
        .unwrap();

        for statement in &statements {
            let result = self
                .query_engine
                .planner()
                .plan(statement, query_ctx.clone())
                .and_then(|plan| self.query_engine.execute(plan, query_ctx.clone()))
                .await
                .map_err(BoxedError::new)
                .context(ExecuteQuerySnafu);
            results.push(result);
        }

        results
    }

    async fn do_analyze_stream_query(
        &self,
        query: &str,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        let mut statements = ParserContext::create_with_dialect(
            query,
            query_ctx.sql_dialect(),
            ParseOptions::default(),
        )
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)?;
        ensure!(
            statements.len() == 1,
            NotSupportedSnafu {
                feat: "execute multiple statements in analyze stream query"
            }
        );

        let mut statement = statements.remove(0);
        let Statement::Explain(explain) = &mut statement else {
            return NotSupportedSnafu {
                feat: "non EXPLAIN ANALYZE VERBOSE analyze stream query",
            }
            .fail();
        };
        ensure!(
            explain.analyze && explain.verbose,
            NotSupportedSnafu {
                feat: "non EXPLAIN ANALYZE VERBOSE analyze stream query"
            }
        );
        match &explain.format {
            None => {}
            Some(format) if format.to_string().eq_ignore_ascii_case("json") => {
                explain.format = None;
            }
            Some(_) => {
                return NotSupportedSnafu {
                    feat: "non-JSON analyze stream format",
                }
                .fail();
            }
        }
        query_ctx.set_explain_format("JSON".to_string());

        self.query_engine
            .planner()
            .plan(&QueryStatement::Sql(statement), query_ctx.clone())
            .and_then(|plan| self.query_engine.execute(plan, query_ctx.clone()))
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)
    }

    async fn do_exec_plan(
        &self,
        plan: LogicalPlan,
        _stmt: Option<Statement>,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        Ok(self.query_engine.execute(plan, query_ctx).await.unwrap())
    }

    async fn do_promql_query(&self, _: &PromQuery, _: QueryContextRef) -> Vec<Result<Output>> {
        unimplemented!()
    }

    async fn do_describe(
        &self,
        stmt: Statement,
        query_ctx: QueryContextRef,
    ) -> Result<Option<DescribeResult>> {
        if matches!(stmt, Statement::Query(_) | Statement::Explain(_)) {
            let plan = self
                .query_engine
                .planner()
                .plan(&QueryStatement::Sql(stmt), query_ctx.clone())
                .await
                .unwrap();
            let schema = self.query_engine.describe(plan, query_ctx).await.unwrap();
            Ok(Some(schema))
        } else {
            Ok(None)
        }
    }

    async fn is_valid_schema(&self, catalog: &str, schema: &str) -> Result<bool> {
        self.query_engine
            .engine_state()
            .catalog_manager()
            .schema_exists(catalog, schema, None)
            .await
            .map_err(common_error::ext::BoxedError::new)
            .context(servers::error::CheckDatabaseValiditySnafu)
    }
}

#[async_trait]
impl GrpcQueryHandler for DummyInstance {
    async fn do_query(&self, request: Request, ctx: QueryContextRef) -> Result<Output> {
        let output = match request {
            Request::Inserts(_)
            | Request::Deletes(_)
            | Request::RowInserts(_)
            | Request::RowDeletes(_) => unimplemented!(),
            Request::Query(query_request) => {
                let query = query_request.query.unwrap();
                match query {
                    Query::Sql(sql) => {
                        let mut result = SqlQueryHandler::do_query(self, &sql, ctx).await;
                        ensure!(
                            result.len() == 1,
                            NotSupportedSnafu {
                                feat: "execute multiple statements in SQL query string through GRPC interface"
                            }
                        );
                        result.remove(0)?
                    }
                    Query::LogicalPlan(_) | Query::InsertIntoPlan(_) => unimplemented!(),
                    Query::PromRangeQuery(promql) => {
                        let prom_query = PromQuery {
                            query: promql.query,
                            start: promql.start,
                            end: promql.end,
                            step: promql.step,
                            lookback: promql.lookback,
                            alias: None,
                        };
                        let mut result =
                            SqlQueryHandler::do_promql_query(self, &prom_query, ctx).await;
                        ensure!(
                            result.len() == 1,
                            NotSupportedSnafu {
                                feat: "execute multiple statements in PromQL query string through GRPC interface"
                            }
                        );
                        result.remove(0)?
                    }
                }
            }
            Request::Ddl(_) => unimplemented!(),
        };
        Ok(output)
    }

    fn handle_put_record_batch_stream(
        &self,
        _stream: servers::grpc::flight::PutRecordBatchRequestStream,
        _ctx: QueryContextRef,
    ) -> std::pin::Pin<Box<dyn futures::Stream<Item = Result<DoPutResponse>> + Send>> {
        unimplemented!()
    }
}

fn create_testing_instance(table: TableRef) -> DummyInstance {
    let catalog_manager = MemoryCatalogManager::new_with_table(table);
    let pg_catalog = PGCatalogProvider::new(
        DEFAULT_CATALOG_NAME.to_string(),
        Arc::downgrade(&(catalog_manager.clone() as Arc<dyn CatalogManager>)),
    );
    for table in pg_catalog.tables().values() {
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: PG_CATALOG_NAME.to_string(),
                table_name: table.table_info().name.clone(),
                table_id: table.table_info().ident.table_id,
                table: table.clone(),
            })
            .unwrap();
    }

    let query_engine = QueryEngineFactory::new(
        catalog_manager,
        None,
        None,
        None,
        None,
        false,
        QueryOptions::default(),
    )
    .query_engine();
    DummyInstance::new(query_engine)
}

fn create_testing_sql_query_handler(table: TableRef) -> ServerSqlQueryHandlerRef {
    Arc::new(create_testing_instance(table)) as _
}
