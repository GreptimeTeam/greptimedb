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

use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use api::helper::from_pb_time_ranges;
use api::v1::ddl_request::{Expr as DdlExpr, Expr};
use api::v1::greptime_request::Request;
use api::v1::query_request::Query;
use api::v1::{
    DeleteRequests, DropFlowExpr, InsertIntoPlan, InsertRequests, RowDeleteRequests,
    RowInsertRequests,
};
use async_stream::try_stream;
use async_trait::async_trait;
use auth::{
    PermissionChecker, PermissionCheckerRef, PermissionReq, PermissionResp, PermissionTableTarget,
    PermissionTableTargets,
};
use common_error::GREPTIME_DB_HEADER_ERROR_CODE;
use common_error::ext::BoxedError;
use common_grpc::flight::do_put::DoPutResponse;
use common_meta::rpc::ddl::TriggerReason;
use common_query::Output;
use common_query::logical_plan::add_insert_to_logical_plan;
use common_telemetry::tracing::{self};
use datafusion::datasource::DefaultTableSource;
use futures::Stream;
use futures::stream::StreamExt;
use query::parser::PromQuery;
use servers_api::error as server_error;
use servers_api::http::prom_store::PHYSICAL_TABLE_PARAM;
use servers_api::interceptor::{GrpcQueryInterceptor, GrpcQueryInterceptorRef};
use servers_api::query_handler::grpc::GrpcQueryHandler;
use session::context::QueryContextRef;
use session::hints::PROMQL_SERIES_FRAME;
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use table::TableRef;
use table::table::adapter::DfTableProviderAdapter;
use table::table_name::TableName;

use crate::error::{
    CatalogSnafu, DataFusionSnafu, Error, ExecLogicalPlanSnafu, ExternalSnafu,
    IncompleteGrpcRequestSnafu, NotSupportedSnafu, PermissionSnafu, PlanStatementSnafu, Result,
    SubstraitDecodeLogicalPlanSnafu, TableNotFoundSnafu, TableOperationSnafu,
};
use crate::instance::{Instance, attach_timer};
use crate::metrics::{
    GRPC_HANDLE_PLAN_ELAPSED, GRPC_HANDLE_PROMQL_ELAPSED, GRPC_HANDLE_SQL_ELAPSED,
};

#[async_trait]
impl GrpcQueryHandler for Instance {
    async fn do_query(
        &self,
        request: Request,
        ctx: QueryContextRef,
    ) -> server_error::Result<Output> {
        let result: Result<Output> = async {
            // Resolve a Flow's declared memory budget once, here, before anything
            // captures the context: table lookup captures it (the computed
            // semantic-graph tables keep it while resolving and re-enter the engine
            // with it later), and so does every nested execution this request fans
            // out into. A scope attached only in `engine_context` never reaches a
            // context captured before `engine_context` runs, so each of those
            // executions would derive an independent full budget instead of sharing
            // one. The context is copied, never mutated in place, and comes back
            // unchanged when the request declares no budget.
            //
            // Resolution is fallible and runs before the statement is dispatched:
            // a budget this build does not support must fail the request here,
            // because not every statement reaches `engine_context` (a literal
            // `INSERT ... VALUES` is written through the statement executor's fast
            // path). A limit that is not enforced must not look like one that is.
            let ctx = self
                .query_engine()
                .with_flow_memory_scope_fallible(ctx)
                .context(ExecLogicalPlanSnafu)?;
            if !self.is_suspended() {
                self.maybe_bind_default_schema(&ctx).await?;
            }
            let interceptor_ref = self.plugins.get::<GrpcQueryInterceptorRef<Error>>();
            let interceptor = interceptor_ref.as_ref();
            interceptor.pre_execute(&request, ctx.clone())?;

            if !matches!(
                &request,
                Request::Query(query_request)
                    if matches!(&query_request.query, Some(Query::Sql(_)))
            ) {
                self.plugins
                    .get::<PermissionCheckerRef>()
                    .as_ref()
                    .check_permission_with_context(
                        ctx.current_user(),
                        PermissionReq::GrpcRequest(&request),
                        Some(&ctx.current_schema()),
                    )
                    .context(PermissionSnafu)?;

                if let Some(checker) = self.plugins.get::<PermissionCheckerRef>()
                    && checker.uses_table_targets()
                {
                    let targets = checker.grpc_table_targets(
                        &request,
                        ctx.current_catalog(),
                        &ctx.current_schema(),
                    );
                    self.check_resolved_table_permission(
                        &ctx,
                        PermissionReq::GrpcRequest(&request),
                        targets,
                    )
                    .await?;
                }
            }

            let output = match request {
                Request::Inserts(requests) => self.handle_inserts(requests, ctx.clone()).await?,
                Request::RowInserts(requests) => match ctx.extension(PHYSICAL_TABLE_PARAM) {
                    Some(physical_table) => {
                        self.handle_metric_row_inserts(
                            requests,
                            ctx.clone(),
                            physical_table.to_string(),
                        )
                        .await?
                    }
                    None => {
                        self.handle_row_inserts(requests, ctx.clone(), false, false)
                            .await?
                    }
                },
                Request::Deletes(requests) => self.handle_deletes(requests, ctx.clone()).await?,
                Request::RowDeletes(requests) => self.handle_row_deletes(requests, ctx.clone()).await?,
                Request::Query(query_request) => {
                    let query = query_request.query.context(IncompleteGrpcRequestSnafu {
                        err_msg: "Missing field 'QueryRequest.query'",
                    })?;
                    match query {
                        Query::Sql(sql) => {
                            let timer = GRPC_HANDLE_SQL_ELAPSED.start_timer();
                            let mut result = self.do_query_inner(&sql, ctx.clone()).await;
                            ensure!(
                                result.len() == 1,
                                NotSupportedSnafu {
                                    feat: "execute multiple statements in SQL query string through GRPC interface"
                                }
                            );
                            let output = result.remove(0)?;
                            attach_timer(output, timer)
                        }
                        Query::LogicalPlan(plan) => {
                            // this path is useful internally when flownode needs to execute a logical plan through gRPC interface
                            let timer = GRPC_HANDLE_PLAN_ELAPSED.start_timer();

                            // use dummy catalog to provide table
                            let engine_ctx = self
                                .query_engine()
                                .engine_context(ctx.clone())
                                .context(PlanStatementSnafu)?;
                            let ctx = engine_ctx.query_ctx();
                            let plan_decoder = engine_ctx
                                .new_plan_decoder()
                                .context(PlanStatementSnafu)?;

                            let dummy_catalog_list =
                                Arc::new(catalog::table_source::dummy_catalog::DummyCatalogList::new_with_query_ctx(
                                    self.catalog_manager().clone(),
                                    ctx.clone(),
                                ));

                            let logical_plan = plan_decoder
                                .decode(bytes::Bytes::from(plan), dummy_catalog_list, true)
                                .await
                                .context(SubstraitDecodeLogicalPlanSnafu)?;
                            let output =
                                self.do_exec_plan_inner(logical_plan, None, ctx.clone()).await?;

                            attach_timer(output, timer)
                        }
                        Query::InsertIntoPlan(insert) => {
                            self.handle_insert_plan(insert, ctx.clone()).await?
                        }
                        Query::PromRangeQuery(promql) => {
                            let timer = GRPC_HANDLE_PROMQL_ELAPSED.start_timer();
                            let prom_query = PromQuery {
                                query: promql.query,
                                start: promql.start,
                                end: promql.end,
                                step: promql.step,
                                lookback: promql.lookback,
                                alias: None,
                            };
                            let mut prom_ctx = ctx.clone();
                            if ctx.extension(PROMQL_SERIES_FRAME) == Some("v1") {
                                Arc::make_mut(&mut prom_ctx).request_promql_series_frame();
                            }
                            let mut result =
                                self.do_promql_query_inner(&prom_query, prom_ctx).await;
                            ensure!(
                                result.len() == 1,
                                NotSupportedSnafu {
                                    feat: "execute multiple statements in PromQL query string through GRPC interface"
                                }
                            );
                            let output = result.remove(0)?;
                            attach_timer(output, timer)
                        }
                    }
                }
                Request::Ddl(request) => {
                    let mut expr = request.expr.context(IncompleteGrpcRequestSnafu {
                        err_msg: "'expr' is absent in DDL request",
                    })?;

                    fill_catalog_and_schema_from_context(&mut expr, &ctx);

                    match expr {
                        DdlExpr::CreateTable(mut expr) => {
                            // Direct gRPC DDL bypasses the SQL parser, so validate the
                            // request here (e.g. the time index must be a timestamp).
                            operator::expr_helper::validate_create_expr(&expr)?;
                            let _ = self
                                .statement_executor
                                .create_table_inner(
                                    &mut expr,
                                    None,
                                    ctx.clone(),
                                    TriggerReason::Manual,
                                )
                                .await?;
                            Output::new_with_affected_rows(0)
                        }
                        DdlExpr::AlterDatabase(expr) => {
                            let _ = self
                                .statement_executor
                                .alter_database_inner(expr, ctx.clone())
                                .await?;
                            Output::new_with_affected_rows(0)
                        }
                        DdlExpr::AlterTable(expr) => {
                            self.statement_executor
                                .alter_table_inner(expr, ctx.clone(), TriggerReason::Manual)
                                .await?
                        }
                        DdlExpr::CreateDatabase(expr) => {
                            self.statement_executor
                                .create_database(
                                    &expr.schema_name,
                                    expr.create_if_not_exists,
                                    expr.options,
                                    ctx.clone(),
                                )
                                .await?
                        }
                        DdlExpr::DropTable(expr) => {
                            let table_name =
                                TableName::new(&expr.catalog_name, &expr.schema_name, &expr.table_name);
                            self.statement_executor
                                .drop_table(table_name, expr.drop_if_exists, ctx.clone())
                                .await?
                        }
                        DdlExpr::TruncateTable(expr) => {
                            let table_name =
                                TableName::new(&expr.catalog_name, &expr.schema_name, &expr.table_name);
                            let time_ranges = from_pb_time_ranges(expr.time_ranges.unwrap_or_default())
                                .map_err(BoxedError::new)
                                .context(ExternalSnafu)?;
                            self.statement_executor
                                .truncate_table(table_name, time_ranges, ctx.clone())
                                .await?
                        }
                        DdlExpr::CreateFlow(expr) => {
                            let allow_sink_create = if let Some(sink) = expr.sink_table_name.as_ref()
                            {
                                self.can_create_flow_sinks(
                                    &ctx,
                                    sink.catalog_name.clone(),
                                    sink.schema_name.clone(),
                                    sink.table_name.clone(),
                                    expr.flow_options.get("incremental").map(String::as_str),
                                    expr.flow_options
                                        .get("incremental_result_view")
                                        .map(String::as_str),
                                )
                                .await?
                            } else {
                                true
                            };
                            self.statement_executor
                                .create_flow_inner_with_sink_create_permission(
                                    expr,
                                    allow_sink_create,
                                    ctx.clone(),
                                )
                                .await?
                        }
                        DdlExpr::DropFlow(DropFlowExpr {
                            catalog_name,
                            flow_name,
                            drop_if_exists,
                            ..
                        }) => {
                            self.statement_executor
                                .drop_flow(catalog_name, flow_name, drop_if_exists, ctx.clone())
                                .await?
                        }
                        DdlExpr::CreateView(expr) => {
                            let _ = self
                                .statement_executor
                                .create_view_by_expr(expr, ctx.clone())
                                .await?;

                            Output::new_with_affected_rows(0)
                        }
                        DdlExpr::DropView(expr) => {
                            self.statement_executor
                                .drop_view(
                                    expr.catalog_name,
                                    expr.schema_name,
                                    expr.view_name,
                                    expr.drop_if_exists,
                                    ctx.clone(),
                                )
                                .await?
                        }
                        DdlExpr::CommentOn(expr) => {
                            self.statement_executor
                                .comment_by_expr(expr, ctx.clone())
                                .await?
                        }
                    }
                }
            };

            let output = interceptor.post_execute(output, ctx)?;
            Ok(output)
        }
        .await;

        result
            .map_err(BoxedError::new)
            .context(server_error::ExecuteGrpcQuerySnafu)
    }

    fn handle_put_record_batch_stream(
        &self,
        stream: servers_api::grpc::flight::PutRecordBatchRequestStream,
        ctx: QueryContextRef,
    ) -> Pin<Box<dyn Stream<Item = server_error::Result<DoPutResponse>> + Send>> {
        Box::pin(
            self.handle_put_record_batch_stream_inner(stream, ctx)
                .map(|result| {
                    result
                        .map_err(BoxedError::new)
                        .context(server_error::ExecuteGrpcRequestSnafu)
                }),
        )
    }
}

fn fill_catalog_and_schema_from_context(ddl_expr: &mut DdlExpr, ctx: &QueryContextRef) {
    let catalog = ctx.current_catalog();
    let schema = ctx.current_schema();

    macro_rules! check_and_fill {
        ($expr:ident) => {
            if $expr.catalog_name.is_empty() {
                $expr.catalog_name = catalog.to_string();
            }
            if $expr.schema_name.is_empty() {
                $expr.schema_name = schema.clone();
            }
        };
    }

    match ddl_expr {
        Expr::CreateDatabase(_) | Expr::AlterDatabase(_) => { /* do nothing*/ }
        Expr::CreateTable(expr) => {
            check_and_fill!(expr);
        }
        Expr::AlterTable(expr) => {
            check_and_fill!(expr);
        }
        Expr::DropTable(expr) => {
            check_and_fill!(expr);
        }
        Expr::TruncateTable(expr) => {
            check_and_fill!(expr);
        }
        Expr::CreateFlow(expr) => {
            if expr.catalog_name.is_empty() {
                expr.catalog_name = catalog.to_string();
            }
            if let Some(sink) = expr.sink_table_name.as_mut() {
                check_and_fill!(sink);
            }
        }
        Expr::DropFlow(expr) => {
            if expr.catalog_name.is_empty() {
                expr.catalog_name = catalog.to_string();
            }
        }
        Expr::CreateView(expr) => {
            check_and_fill!(expr);
        }
        Expr::DropView(expr) => {
            check_and_fill!(expr);
        }
        Expr::CommentOn(expr) => {
            check_and_fill!(expr);
        }
    }
}

impl Instance {
    pub(crate) fn check_table_permission(
        &self,
        ctx: &QueryContextRef,
        req: PermissionReq<'_>,
        targets: PermissionTableTargets,
    ) -> auth::error::Result<PermissionResp> {
        self.plugins
            .get::<PermissionCheckerRef>()
            .as_ref()
            .check_permission_with_table_targets(
                ctx.current_user(),
                req,
                targets,
                Some(&ctx.current_schema()),
            )
    }

    /// Checks every logical table targeted by normalized row inserts.
    pub(crate) fn check_row_insert_permission(
        &self,
        requests: &RowInsertRequests,
        ctx: &QueryContextRef,
        req: PermissionReq<'_>,
    ) -> auth::error::Result<PermissionResp> {
        let catalog = ctx.current_catalog();
        let schema = ctx.current_schema();
        let targets = PermissionTableTargets::from_row_insert_requests(catalog, &schema, requests);

        self.check_table_permission(ctx, req, targets)
    }

    fn handle_put_record_batch_stream_inner(
        &self,
        mut stream: servers_api::grpc::flight::PutRecordBatchRequestStream,
        ctx: QueryContextRef,
    ) -> Pin<Box<dyn Stream<Item = Result<DoPutResponse>> + Send>> {
        // Clone all necessary data to make it 'static
        let catalog_manager = self.catalog_manager().clone();
        let plugins = self.plugins.clone();
        let inserter = self.inserter.clone();
        let statement_executor = self.statement_executor.clone();
        let ctx = ctx.clone();
        let mut table_ref: Option<TableRef> = None;
        let mut table_checked = false;

        Box::pin(try_stream! {
            // Process each request in the stream
            while let Some(request_result) = stream.next().await {
                let request = request_result.map_err(map_flight_stream_error)?;

                // Resolve table and check permissions on first RecordBatch (after schema is received)
                if !table_checked {
                    let table_name = &request.table_name;

                    plugins
                        .get::<PermissionCheckerRef>()
                        .as_ref()
                        .check_permission(
                            ctx.current_user(),
                            PermissionReq::BulkInsert {
                                catalog: &table_name.catalog_name,
                                schema: &table_name.schema_name,
                                table: &table_name.table_name,
                            },
                        )
                        .context(PermissionSnafu)?;

                    // Resolve table reference
                    let table = catalog_manager
                        .table(
                            &table_name.catalog_name,
                            &table_name.schema_name,
                            &table_name.table_name,
                            None,
                        )
                        .await
                        .context(CatalogSnafu)?
                        .with_context(|| TableNotFoundSnafu {
                            table_name: table_name.to_string(),
                        })?;

                    let target = PermissionTableTarget::new(
                        &table_name.catalog_name,
                        &table_name.schema_name,
                        &table_name.table_name,
                    )
                    .with_physical_metric_table(table.table_info().is_physical_table());
                    plugins.get::<PermissionCheckerRef>().as_ref()
                        .check_permission_with_table_targets(
                            ctx.current_user(),
                            PermissionReq::BulkInsert {
                                catalog: &table_name.catalog_name,
                                schema: &table_name.schema_name,
                                table: &table_name.table_name,
                            },
                            PermissionTableTargets::resolved(vec![target]),
                            Some(&ctx.current_schema()),
                        ).context(PermissionSnafu)?;

                    // Check permissions for the table
                    let interceptor_ref = plugins.get::<GrpcQueryInterceptorRef<Error>>();
                    let interceptor = interceptor_ref.as_ref();
                    interceptor.pre_bulk_insert(table.clone(), ctx.clone())?;

                    // The client sends the schema lazily after the stream handshake.
                    // Reconcile it once, before writing the first batch.
                    table_ref = Some(
                        inserter
                            .ensure_bulk_insert_schema(
                                table,
                                request.record_batch.schema().as_ref(),
                                &ctx,
                                statement_executor.as_ref(),
                            )
                            .await
                            .context(TableOperationSnafu)?,
                    );

                    table_checked = true;
                }

                let request_id = request.request_id;
                let start = Instant::now();
                let rows = {
                    // Owning the request in this block releases its memory guard once the
                    // insert finishes. Otherwise the guard lives across the `yield` until the
                    // consumer polls again, which a client that reads responses late delays.
                    let request = request;
                    inserter
                        .handle_bulk_insert(
                            table_ref.clone().unwrap(),
                            request.flight_data,
                            request.record_batch,
                            request.schema_bytes,
                            ctx.skip_wal(),
                            ctx.channel(),
                        )
                        .await
                        .context(TableOperationSnafu)?
                };
                let elapsed_secs = start.elapsed().as_secs_f64();
                yield DoPutResponse::new(request_id, rows, elapsed_secs);
            }
        })
    }

    async fn handle_insert_plan(
        &self,
        insert: InsertIntoPlan,
        ctx: QueryContextRef,
    ) -> Result<Output> {
        let timer = GRPC_HANDLE_PLAN_ELAPSED.start_timer();
        let table_name = insert.table_name.context(IncompleteGrpcRequestSnafu {
            err_msg: "'table_name' is absent in InsertIntoPlan",
        })?;

        // use dummy catalog to provide table
        let engine_ctx = self
            .query_engine()
            .engine_context(ctx.clone())
            .context(PlanStatementSnafu)?;
        let ctx = engine_ctx.query_ctx();
        let plan_decoder = engine_ctx.new_plan_decoder().context(PlanStatementSnafu)?;

        let dummy_catalog_list = Arc::new(
            catalog::table_source::dummy_catalog::DummyCatalogList::new_with_query_ctx(
                self.catalog_manager().clone(),
                ctx.clone(),
            ),
        );

        // no optimize yet since we still need to add stuff
        let logical_plan = plan_decoder
            .decode(
                bytes::Bytes::from(insert.logical_plan),
                dummy_catalog_list,
                false,
            )
            .await
            .context(SubstraitDecodeLogicalPlanSnafu)?;

        let table = self
            .catalog_manager()
            .table(
                &table_name.catalog_name,
                &table_name.schema_name,
                &table_name.table_name,
                None,
            )
            .await
            .context(CatalogSnafu)?
            .with_context(|| TableNotFoundSnafu {
                table_name: [
                    table_name.catalog_name.clone(),
                    table_name.schema_name.clone(),
                    table_name.table_name.clone(),
                ]
                .join("."),
            })?;
        let table_provider = Arc::new(DfTableProviderAdapter::new(table));
        let table_source = Arc::new(DefaultTableSource::new(table_provider));

        let insert_into = add_insert_to_logical_plan(table_name, table_source, logical_plan)
            .context(SubstraitDecodeLogicalPlanSnafu)?;

        let engine_ctx = self
            .query_engine()
            .engine_context(ctx.clone())
            .context(PlanStatementSnafu)?;
        let ctx = engine_ctx.query_ctx();
        let state = engine_ctx.state();
        // Analyze the plan
        let analyzed_plan = state
            .analyzer()
            .execute_and_check(insert_into, state.config_options(), |_, _| {})
            .context(DataFusionSnafu)?;

        // Optimize the plan
        let optimized_plan = state.optimize(&analyzed_plan).context(DataFusionSnafu)?;

        let output = self
            .do_exec_plan_inner(optimized_plan, None, ctx.clone())
            .await?;

        Ok(attach_timer(output, timer))
    }
    #[tracing::instrument(skip_all)]
    pub async fn handle_inserts(
        &self,
        requests: InsertRequests,
        ctx: QueryContextRef,
    ) -> Result<Output> {
        self.inserter
            .handle_column_inserts(requests, ctx, self.statement_executor.as_ref())
            .await
            .context(TableOperationSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn handle_row_inserts(
        &self,
        requests: RowInsertRequests,
        ctx: QueryContextRef,
        accommodate_existing_schema: bool,
        is_single_value: bool,
    ) -> Result<Output> {
        self.inserter
            .handle_row_inserts(
                requests,
                ctx,
                self.statement_executor.as_ref(),
                accommodate_existing_schema,
                is_single_value,
            )
            .await
            .context(TableOperationSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn handle_influx_row_inserts(
        &self,
        requests: RowInsertRequests,
        ctx: QueryContextRef,
    ) -> Result<Output> {
        self.inserter
            .handle_last_non_null_inserts(
                requests,
                ctx,
                self.statement_executor.as_ref(),
                true,
                // Influx protocol may writes multiple fields (values).
                false,
            )
            .await
            .context(TableOperationSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn handle_metric_row_inserts(
        &self,
        requests: RowInsertRequests,
        ctx: QueryContextRef,
        physical_table: String,
    ) -> Result<Output> {
        self.inserter
            .handle_metric_row_inserts(requests, ctx, &self.statement_executor, physical_table)
            .await
            .context(TableOperationSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn handle_deletes(
        &self,
        requests: DeleteRequests,
        ctx: QueryContextRef,
    ) -> Result<Output> {
        self.deleter
            .handle_column_deletes(requests, ctx)
            .await
            .context(TableOperationSnafu)
    }

    #[tracing::instrument(skip_all)]
    pub async fn handle_row_deletes(
        &self,
        requests: RowDeleteRequests,
        ctx: QueryContextRef,
    ) -> Result<Output> {
        self.deleter
            .handle_row_deletes(requests, ctx)
            .await
            .context(TableOperationSnafu)
    }
}

fn map_flight_stream_error(e: tonic::Status) -> crate::error::Error {
    // Only a classified server error can tell us it is safe to retry. A bare
    // transport failure may arrive after earlier batches were written.
    if e.metadata().contains_key(GREPTIME_DB_HEADER_ERROR_CODE) {
        ExternalSnafu.into_error(BoxedError::new(client::Error::from(e)))
    } else {
        IncompleteGrpcRequestSnafu {
            err_msg: format!("Stream error: {e:?}"),
        }
        .build()
    }
}

#[cfg(test)]
mod tests {
    use common_error::ext::{ErrorExt, RetryHint};
    use common_error::status_code::StatusCode;
    use snafu::IntoError;

    use super::map_flight_stream_error;

    #[test]
    fn test_map_flight_stream_error_does_not_advise_replaying_a_partial_write() {
        let disconnected = tonic::Status::unavailable("stream interrupted");
        let err = map_flight_stream_error(disconnected);
        assert_eq!(err.retry_hint(), RetryHint::NonRetryable);

        let status = common_error::status_code::with_error_metadata(
            tonic::Status::resource_exhausted("memory in use"),
            StatusCode::RateLimited,
            RetryHint::NonRetryable,
        );
        let err = map_flight_stream_error(status);
        assert_eq!(err.status_code(), StatusCode::RateLimited);
        assert_eq!(err.retry_hint(), RetryHint::NonRetryable);
    }

    #[test]
    fn test_map_flight_stream_error_preserves_client_and_memory_errors() {
        let missing_descriptor =
            tonic::Status::failed_precondition("table to put is not found in flight descriptor");
        let err = map_flight_stream_error(missing_descriptor);
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert_eq!(err.retry_hint(), RetryHint::NonRetryable);

        let oversized_memory_err = servers_api::error::MemoryLimitExceededSnafu.into_error(
            common_memory_manager::Error::MemoryLimitExceeded {
                requested_bytes: 2048,
                limit_bytes: 1024,
            },
        );
        let status = tonic::Status::from(oversized_memory_err);
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        let err = map_flight_stream_error(status);
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert_eq!(err.retry_hint(), RetryHint::NonRetryable);

        let contended_memory_err = servers_api::error::MemoryLimitExceededSnafu.into_error(
            common_memory_manager::Error::MemoryLimitExceeded {
                requested_bytes: 512,
                limit_bytes: 1024,
            },
        );
        let err = map_flight_stream_error(tonic::Status::from(contended_memory_err));
        assert_eq!(err.status_code(), StatusCode::RateLimited);
        assert_eq!(err.retry_hint(), RetryHint::Retryable);

        let reason =
            "Error, decoded message length too large: found 2048 bytes, the limit is: 1024 bytes";
        let err = map_flight_stream_error(tonic::Status::out_of_range(reason));
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert_eq!(err.retry_hint(), RetryHint::NonRetryable);
        assert!(err.output_msg().contains(reason));

        let reason =
            "Error decompressing: size limit, of 1024 bytes, exceeded while decompressing message";
        let err = map_flight_stream_error(tonic::Status::resource_exhausted(reason));
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert_eq!(err.retry_hint(), RetryHint::NonRetryable);
        assert!(err.output_msg().contains(reason));
    }
}
