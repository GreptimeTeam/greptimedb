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

pub mod builder;
mod copy_in;
mod dashboard;
mod entity_graph;
mod exemplar;
mod export_database;
mod grpc;
mod import_packed;
mod influxdb;
mod jaeger;
mod log_handler;
mod logical_batcher;
mod logs;
mod metadata_visibility;
mod opentsdb;
mod otlp;
pub mod prom_store;
mod promql;
mod promql_rollup_cache;
mod query_option_value;
mod region_query;
mod schema_selection;

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock, atomic};
use std::time::{Duration, SystemTime};

use async_stream::stream;
use async_trait::async_trait;
use auth::{
    COPY_TO, PROMQL_QUERY, PermissionChecker, PermissionCheckerRef, PermissionReq,
    PermissionTableTarget, PermissionTableTargets, TableTargetPrecheck,
};
use catalog::CatalogManagerRef;
use catalog::process_manager::{
    ProcessManagerRef, QueryStatement as CatalogQueryStatement, SlowQueryRecorder, SlowQueryTimer,
    Ticket,
};
use client::OutputData;
use common_base::Plugins;
use common_base::cancellation::CancellableFuture;
use common_batcher::request_limiter::RequestLimiter;
use common_error::ext::{BoxedError, ErrorExt};
use common_event_recorder::EventRecorderRef;
use common_meta::cache::TableFlownodeSetCacheRef;
use common_meta::cache_invalidator::CacheInvalidatorRef;
use common_meta::key::TableMetadataManagerRef;
use common_meta::node_manager::NodeManagerRef;
use common_meta::procedure_executor::ProcedureExecutorRef;
use common_query::{Output, OutputMeta};
use common_recordbatch::error::StreamTimeoutSnafu;
use common_recordbatch::{RecordBatchStreamWrapper, SendableRecordBatchStream};
use common_telemetry::logging::SlowQueryOptions;
use common_telemetry::{debug, error, tracing};
use datafusion::dataframe::DataFrame;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_expr::LogicalPlan;
use futures::TryStreamExt;
use futures::{Stream, StreamExt, future};
use operator::delete::DeleterRef;
use operator::insert::InserterRef;
use operator::statement::{StatementExecutor, StatementExecutorRef};
use partition::manager::PartitionRuleManagerRef;
use pipeline::pipeline_operator::PipelineOperator;
use prometheus::HistogramTimer;
// The absolute path names the `promql` crate, not this module's `promql` submodule.
use promql_parser::label::{METRIC_NAME, MatchOp, Matcher};
use promql_parser::util::ExprVisitor;
use query::QueryEngineRef;
use query::metrics::OnDone;
use query::parser::{PromQuery, QueryStatement};
use query::query_engine::DescribeResult;
use query::query_engine::options::{QueryOptions, validate_catalog_and_schema};
use servers_api::batcher::logical_table::LogicalTablePendingRowsBatcher;
use servers_api::error::{self as server_error, AuthSnafu, ExecuteQuerySnafu};
use servers_api::interceptor::{
    PromQueryInterceptor, PromQueryInterceptorRef, SqlQueryInterceptor, SqlQueryInterceptorRef,
};
use servers_api::prometheus::MAX_METRICS_NUM;
use servers_api::prometheus_handler::{
    MetadataPurpose, MetadataQueryResult, MetadataQueryTime, MetadataSelector, ParsedPromQuery,
    PrometheusHandler, resolve_schema_from_matchers,
};
use servers_api::query_handler::sql::SqlQueryHandler;
use servers_api::request_memory_limiter::ServerMemoryLimiter;
use session::context::{Channel, MetricDiscoveryScope, QueryContextRef};
use session::table_name::table_idents_to_full_name;
use snafu::prelude::*;
use sql::ast::ObjectNamePartExt;
use sql::dialect::Dialect;
use sql::parser::{ParseOptions, ParserContext};
use sql::statements::comment::CommentObject;
use sql::statements::copy::{Copy, CopyDatabase, CopyTable};
use sql::statements::statement::Statement;
use sql::statements::tql::Tql;
use sql::util::{
    StatementTables, extract_tables_from_prom_expr_checked, extract_tables_from_prom_expr_partial,
    extract_tables_from_statement, walk_prom_expr,
};
use sqlparser::ast::{AnalyzeFormat, ObjectName};
use tracing::Span;

use crate::error::{
    self, CatalogSnafu, CollectRecordbatchSnafu, Error, ExecLogicalPlanSnafu, ExecutePromqlSnafu,
    ExternalSnafu, InvalidSqlSnafu, ParseSqlSnafu, PermissionSnafu, PlanStatementSnafu, Result,
    SqlExecInterceptedSnafu, StatementTimeoutSnafu, TableOperationSnafu,
};
use crate::promql_query_cache::PromqlRollupCache;
use crate::service_config::InfluxdbMergeMode;
use crate::stream_wrapper::CancellableStreamWrapper;

fn deduplicate_permission_targets(targets: PermissionTableTargets) -> PermissionTableTargets {
    let PermissionTableTargets::Resolved(mut targets) = targets else {
        return PermissionTableTargets::Unresolved;
    };
    if targets.len() > 1 {
        let mut seen = HashSet::with_capacity(targets.len());
        targets.retain(|target| seen.insert(target.clone()));
    }
    PermissionTableTargets::resolved(targets)
}

/// The frontend instance contains necessary components, and implements many
/// traits, like [`servers_api::query_handler::grpc::GrpcQueryHandler`],
/// [`servers_api::query_handler::sql::SqlQueryHandler`], etc.
#[derive(Clone)]
pub struct Instance {
    server_memory_limiter: ServerMemoryLimiter,
    frontend_peer_addr: String,
    catalog_manager: CatalogManagerRef,
    pipeline_operator: Arc<PipelineOperator>,
    statement_executor: Arc<StatementExecutor>,
    query_engine: QueryEngineRef,
    plugins: Plugins,
    inserter: InserterRef,
    logical_batcher: Arc<OnceLock<Option<Arc<LogicalTablePendingRowsBatcher>>>>,
    deleter: DeleterRef,
    table_metadata_manager: TableMetadataManagerRef,
    event_recorder: EventRecorderRef,
    slow_query_recorder: EventRecorderRef,
    process_manager: ProcessManagerRef,
    slow_query_options: SlowQueryOptions,
    influxdb_default_merge_mode: InfluxdbMergeMode,
    trace_ingest_chunk_size: usize,
    trace_aux_cache: otlp::TraceAuxCache,
    trace_aux_limiter: Option<RequestLimiter>,
    otlp_resource_info: bool,
    otlp_store_exemplars: bool,
    suspend: Arc<AtomicBool>,
    /// The frontend-local rollup cache of PromQL range queries, when one is
    /// installed.
    ///
    /// Disabled by default. [`crate::frontend::FrontendOptions::promql_rollup_cache`]
    /// installs it; a request that misses fills it itself, so nothing else has to run
    /// for it to serve.
    promql_rollup_cache: Option<Arc<PromqlRollupCache>>,
}

const _: fn(&Instance) = |this| {
    fn assert_send_sync<T: Send + Sync>(_: &T) {}
    let Instance {
        server_memory_limiter,
        frontend_peer_addr,
        catalog_manager,
        pipeline_operator,
        statement_executor,
        query_engine,
        plugins,
        inserter,
        logical_batcher,
        deleter,
        table_metadata_manager,
        event_recorder,
        slow_query_recorder,
        process_manager,
        slow_query_options,
        influxdb_default_merge_mode,
        trace_ingest_chunk_size,
        trace_aux_cache,
        trace_aux_limiter,
        otlp_resource_info,
        otlp_store_exemplars,
        suspend,
        promql_rollup_cache,
    } = this;
    assert_send_sync(server_memory_limiter);
    assert_send_sync(frontend_peer_addr);
    assert_send_sync(catalog_manager);
    assert_send_sync(pipeline_operator);
    assert_send_sync(statement_executor);
    assert_send_sync(query_engine);
    assert_send_sync(plugins);
    assert_send_sync(inserter);
    assert_send_sync(logical_batcher);
    assert_send_sync(deleter);
    assert_send_sync(table_metadata_manager);
    assert_send_sync(event_recorder);
    assert_send_sync(slow_query_recorder);
    assert_send_sync(process_manager);
    assert_send_sync(slow_query_options);
    assert_send_sync(influxdb_default_merge_mode);
    assert_send_sync(trace_ingest_chunk_size);
    assert_send_sync(trace_aux_cache);
    assert_send_sync(trace_aux_limiter);
    assert_send_sync(otlp_resource_info);
    assert_send_sync(otlp_store_exemplars);
    assert_send_sync(suspend);
    assert_send_sync(promql_rollup_cache);
};

// SAFETY: Every field of `Instance` is verified `Send + Sync` by the exhaustive
// destructuring above.
unsafe impl Send for Instance {}
unsafe impl Sync for Instance {}

impl Instance {
    /// Returns the memory pool shared by protocol admission and table-batch conversion.
    pub fn server_memory_limiter(&self) -> &ServerMemoryLimiter {
        &self.server_memory_limiter
    }

    pub fn frontend_peer_addr(&self) -> &str {
        &self.frontend_peer_addr
    }

    pub fn catalog_manager(&self) -> &CatalogManagerRef {
        &self.catalog_manager
    }

    pub fn query_engine(&self) -> &QueryEngineRef {
        &self.query_engine
    }

    pub fn plugins(&self) -> &Plugins {
        &self.plugins
    }

    fn check_permission(
        &self,
        ctx: &QueryContextRef,
        req: PermissionReq<'_>,
    ) -> server_error::Result<()> {
        self.plugins
            .get::<PermissionCheckerRef>()
            .as_ref()
            .check_permission(ctx.current_user(), req)
            .context(AuthSnafu)?;
        Ok(())
    }

    pub fn statement_executor(&self) -> &StatementExecutorRef {
        &self.statement_executor
    }

    pub fn table_metadata_manager(&self) -> &TableMetadataManagerRef {
        &self.table_metadata_manager
    }

    pub fn inserter(&self) -> &InserterRef {
        &self.inserter
    }

    pub fn process_manager(&self) -> &ProcessManagerRef {
        &self.process_manager
    }

    /// Returns the event recorder configured for this frontend instance.
    pub fn event_recorder(&self) -> EventRecorderRef {
        self.event_recorder.clone()
    }

    pub fn node_manager(&self) -> &NodeManagerRef {
        self.inserter.node_manager()
    }

    pub fn partition_manager(&self) -> &PartitionRuleManagerRef {
        self.inserter.partition_manager()
    }

    pub fn table_flownode_set_cache(&self) -> &TableFlownodeSetCacheRef {
        self.inserter.table_flownode_set_cache()
    }

    pub fn cache_invalidator(&self) -> &CacheInvalidatorRef {
        self.statement_executor.cache_invalidator()
    }

    pub fn procedure_executor(&self) -> &ProcedureExecutorRef {
        self.statement_executor.procedure_executor()
    }

    /// The rollup cache a range query may be served from, when one is installed.
    pub fn promql_rollup_cache(&self) -> Option<&Arc<PromqlRollupCache>> {
        self.promql_rollup_cache.as_ref()
    }

    /// Adds one span to an enabled rollup cache for tests of the reset endpoint.
    #[cfg(feature = "testing")]
    pub fn seed_promql_rollup_cache(&self) {
        use common_recordbatch::RecordBatches;

        use crate::promql_query_cache::Fill;
        use crate::promql_query_cache::test_support::{identity, span};

        let cache = self.promql_rollup_cache().expect("rollup cache is enabled");
        cache.publish(
            &Arc::new(identity()),
            Fill::new(span(0, 5), RecordBatches::empty()),
        );
    }

    /// Empties this frontend's local rollup cache.
    ///
    /// The cache is process-local. This does not affect other frontends, source
    /// data, or in-flight queries; those either finish with their own plan or
    /// refill the cache on their next read.
    pub fn clear_promql_rollup_cache(&self) {
        if let Some(cache) = self.promql_rollup_cache.as_ref() {
            cache.clear();
        }
    }

    pub fn suspend_state(&self) -> Arc<AtomicBool> {
        self.suspend.clone()
    }

    /// Returns whether the frontend has suspended request handling.
    pub fn is_suspended(&self) -> bool {
        self.suspend.load(atomic::Ordering::Relaxed)
    }
}

fn parse_stmt(sql: &str, dialect: &(dyn Dialect + Send + Sync)) -> Result<Vec<Statement>> {
    ParserContext::create_with_dialect(sql, dialect, ParseOptions::default()).context(ParseSqlSnafu)
}

fn is_explain_analyze_verbose(stmt: &Statement) -> bool {
    matches!(stmt, Statement::Explain(explain) if explain.analyze && explain.verbose)
        || matches!(stmt, Statement::Tql(Tql::Analyze(analyze)) if analyze.is_verbose)
}

fn validate_analyze_stream_statement(stmt: &mut Statement) -> Result<()> {
    let (is_verbose, format) = match stmt {
        Statement::Explain(explain) => (explain.analyze && explain.verbose, &mut explain.format),
        Statement::Tql(Tql::Analyze(analyze)) => (analyze.is_verbose, &mut analyze.format),
        _ => {
            return InvalidSqlSnafu {
                err_msg: "only EXPLAIN ANALYZE VERBOSE or TQL ANALYZE VERBOSE statement is supported",
            }
            .fail();
        }
    };

    ensure!(
        is_verbose,
        InvalidSqlSnafu {
            err_msg: "statement must be EXPLAIN ANALYZE VERBOSE or TQL ANALYZE VERBOSE"
        }
    );
    match format {
        None | Some(AnalyzeFormat::JSON) => {
            // Keep explicit FORMAT JSON accepted, but pass JSON through
            // QueryContext.explain_format instead of the statement to avoid
            // the planner's current `EXPLAIN VERBOSE with FORMAT` limitation.
            *format = None;
            Ok(())
        }
        Some(_) => InvalidSqlSnafu {
            err_msg: "only FORMAT JSON is supported for EXPLAIN ANALYZE VERBOSE or TQL ANALYZE VERBOSE",
        }
        .fail(),
    }
}

impl Instance {
    fn slow_query_timer(
        &self,
        statement: impl FnOnce() -> CatalogQueryStatement,
        query_ctx: &QueryContextRef,
    ) -> Option<SlowQueryTimer> {
        self.slow_query_options.enable.then(|| {
            SlowQueryTimer::new(
                statement(),
                query_ctx.current_schema(),
                self.slow_query_options.threshold,
                self.slow_query_options.sample_ratio,
                self.slow_query_options.record_type,
                self.slow_query_recorder.clone(),
            )
        })
    }

    fn register_query(
        &self,
        query_ctx: &QueryContextRef,
        schemas: Vec<String>,
        query: String,
        slow_query_timer: Option<SlowQueryTimer>,
    ) -> Ticket {
        self.process_manager.register_query(
            query_ctx.current_catalog().to_string(),
            schemas,
            query,
            query_ctx.conn_info().to_string(),
            Some(query_ctx.process_id()),
            slow_query_timer,
        )
    }

    /// Resolves the request's Flow memory scope before a statement or a plan is
    /// dispatched, so every nested execution of the request shares one budget
    /// (see `QueryEngine::with_flow_memory_scope_fallible`).
    ///
    /// The resolution is fallible and rejects a budget this build cannot enforce
    /// or cannot parse: not every statement reaches `engine_context` (a literal
    /// `INSERT ... VALUES` is written through the statement executor's fast
    /// path), so relying on the engine to refuse it later would let such a
    /// statement run unbudgeted. A request that declares no budget, or whose
    /// context already carries a scope, comes back unchanged.
    fn attach_flow_memory_scope(&self, query_ctx: QueryContextRef) -> Result<QueryContextRef> {
        self.query_engine()
            .with_flow_memory_scope_fallible(query_ctx)
            .context(ExecLogicalPlanSnafu)
    }

    async fn query_statement(&self, stmt: Statement, query_ctx: QueryContextRef) -> Result<Output> {
        check_permission(self.plugins.clone(), &stmt, &query_ctx)?;
        let query_ctx = if matches!(&stmt, Statement::SetVariables(_)) {
            query_ctx
        } else {
            let snapshot = Arc::new(
                query_ctx
                    .query_option_snapshot()
                    .map_err(|error| {
                        query::error::InvalidQueryContextExtensionSnafu {
                            reason: error.to_string(),
                        }
                        .build()
                    })
                    .context(PlanStatementSnafu)?,
            );
            if !matches!(&stmt, Statement::Explain(e) if e.analyze)
                && !matches!(&stmt, Statement::Tql(Tql::Analyze(_)))
            {
                snapshot.clear_explain_options();
            }
            if !matches!(
                &stmt,
                Statement::Explain(_) | Statement::Tql(Tql::Explain(_) | Tql::Analyze(_))
            ) {
                snapshot.clear_explain_format();
            }
            snapshot
        };

        let query_interceptor = self.plugins.get::<SqlQueryInterceptorRef<Error>>();
        let query_interceptor = query_interceptor.as_ref();

        let timeout = derive_timeout(stmt.is_readonly(), &query_ctx);
        if should_track_statement_process(&stmt) {
            let slow_query_timer =
                self.slow_query_timer(|| CatalogQueryStatement::Sql(stmt.clone()), &query_ctx);
            let timeout_recorder = is_explain_analyze_verbose(&stmt)
                .then(|| slow_query_timer.as_ref().map(SlowQueryTimer::recorder))
                .flatten();
            let ticket = self.register_query(
                &query_ctx,
                vec![query_ctx.current_schema()],
                stmt.to_string(),
                slow_query_timer,
            );

            let exec = Box::pin(self.exec_statement(stmt, query_ctx, query_interceptor));
            let query_fut = exec_with_timeout(timeout, exec, timeout_recorder);
            exec_tracked(ticket, query_fut, CancellableStreamWrapper::new).await
        } else {
            let exec = Box::pin(self.exec_statement(stmt, query_ctx, query_interceptor));
            exec_with_timeout(timeout, exec, None).await
        }
    }

    async fn exec_statement(
        &self,
        stmt: Statement,
        query_ctx: QueryContextRef,
        query_interceptor: Option<&SqlQueryInterceptorRef<Error>>,
    ) -> Result<Output> {
        let query_ctx = self.attach_flow_memory_scope(query_ctx)?;
        match stmt {
            Statement::Query(_) | Statement::Explain(_) | Statement::Delete(_) => {
                // TODO: remove this when format is supported in datafusion
                if let Statement::Explain(explain) = &stmt
                    && let Some(format) = explain.format()
                {
                    query_ctx.set_explain_format(format.to_string());
                }

                self.plan_and_exec_sql(stmt, &query_ctx, query_interceptor)
                    .await
            }
            Statement::Tql(tql) => {
                self.plan_and_exec_tql(&query_ctx, query_interceptor, tql)
                    .await
            }
            _ => {
                query_interceptor.pre_execute(Some(&stmt), None, query_ctx.clone())?;
                if let Statement::SetVariables(set) = &stmt
                    && query_ctx.channel() == Channel::Postgres
                    && let Some(schemas) = set.search_path()
                {
                    return self.set_search_path(schemas, query_ctx).await;
                }
                if let Statement::Use(schema) = &stmt {
                    self.authorize_database(query_ctx.current_catalog(), schema, &query_ctx)
                        .await?;
                }
                if let Statement::Copy(sql::statements::copy::Copy::CopyDatabase(
                    CopyDatabase::From(arg),
                )) = &stmt
                    && arg.with.get("metric_data_layout").is_some()
                {
                    return self
                        .copy_packed_database(arg.clone(), &stmt, query_ctx)
                        .await;
                }
                if let Statement::Copy(sql::statements::copy::Copy::CopyDatabase(CopyDatabase::To(
                    arg,
                ))) = &stmt
                    && export_database::parse_metric_export_requested(&arg.with)?
                {
                    return self.copy_metric_database(arg.clone(), query_ctx).await;
                }
                if let Statement::Copy(sql::statements::copy::Copy::CopyDatabase(copy)) = &stmt {
                    return self.copy_database(copy.clone(), &stmt, query_ctx).await;
                }
                #[cfg(feature = "enterprise")]
                if let Statement::UndropTable(undrop) = &stmt {
                    let prepared = self
                        .statement_executor
                        .prepare_undrop_table(undrop, &query_ctx)
                        .await?;
                    let info = prepared.table_info();
                    let target = PermissionTableTarget::new(
                        &info.catalog_name,
                        &info.schema_name,
                        &info.name,
                    )
                    .with_physical_metric_table(info.is_physical_table());
                    self.check_table_permission(
                        &query_ctx,
                        PermissionReq::SqlStatement(&stmt),
                        PermissionTableTargets::resolved(vec![target]),
                    )
                    .context(PermissionSnafu)?;
                    return self
                        .statement_executor
                        .undrop_table(prepared, query_ctx)
                        .await
                        .context(TableOperationSnafu);
                }
                if let Statement::CreateFlow(stmt) = stmt {
                    let (catalog, schema, table) = session::table_name::table_idents_to_full_name(
                        &stmt.sink_table_name,
                        &query_ctx,
                    )
                    .map_err(BoxedError::new)
                    .context(crate::error::ExternalSnafu)?;
                    let allow_sink_create = self
                        .can_create_flow_sinks(
                            &query_ctx,
                            catalog,
                            schema,
                            table,
                            stmt.flow_options.get("incremental"),
                            stmt.flow_options.get("incremental_result_view"),
                        )
                        .await?;
                    return self
                        .statement_executor
                        .create_flow_with_sink_create_permission(stmt, allow_sink_create, query_ctx)
                        .await
                        .context(TableOperationSnafu);
                }
                self.statement_executor
                    .execute_sql(stmt, query_ctx)
                    .await
                    .context(TableOperationSnafu)
            }
        }
    }

    async fn plan_and_exec_sql(
        &self,
        stmt: Statement,
        query_ctx: &QueryContextRef,
        query_interceptor: Option<&SqlQueryInterceptorRef<Error>>,
    ) -> Result<Output> {
        let stmt = QueryStatement::Sql(stmt);
        let plan = self
            .statement_executor
            .plan(&stmt, query_ctx.clone())
            .await?;
        let QueryStatement::Sql(stmt) = stmt else {
            unreachable!()
        };
        query_interceptor.pre_execute(Some(&stmt), Some(&plan), query_ctx.clone())?;

        self.statement_executor
            .exec_plan(plan, query_ctx.clone())
            .await
            .context(TableOperationSnafu)
    }

    async fn plan_and_exec_tql(
        &self,
        query_ctx: &QueryContextRef,
        query_interceptor: Option<&SqlQueryInterceptorRef<Error>>,
        tql: Tql,
    ) -> Result<Output> {
        let plan = self
            .statement_executor
            .plan_tql(tql.clone(), query_ctx)
            .await?;
        query_interceptor.pre_execute(
            Some(&Statement::Tql(tql)),
            Some(&plan),
            query_ctx.clone(),
        )?;
        self.statement_executor
            .exec_plan(plan, query_ctx.clone())
            .await
            .context(TableOperationSnafu)
    }
}

/// If the relevant variables are set, the timeout is enforced for all PostgreSQL statements.
/// For MySQL, it applies only to read-only statements.
fn derive_timeout(readonly: bool, query_ctx: &QueryContextRef) -> Option<Duration> {
    let query_timeout = query_ctx.query_timeout()?;
    if query_timeout.is_zero() {
        return None;
    }
    match query_ctx.channel() {
        Channel::Mysql if readonly => Some(query_timeout),
        Channel::Postgres => Some(query_timeout),
        _ => None,
    }
}

/// Runs `exec` within `timeout`, which also bounds reading a stream output.
///
/// `exec` is boxed because an async fn keeps its future argument and the awaited copy
/// side by side, and the statement futures are large enough to overflow the stack in
/// debug builds.
async fn exec_with_timeout(
    timeout: Option<Duration>,
    exec: Pin<Box<impl Future<Output = Result<Output>>>>,
    timeout_recorder: Option<SlowQueryRecorder>,
) -> Result<Output> {
    let Some(timeout) = timeout else {
        return exec.await.and_then(map_query_output);
    };
    let start = tokio::time::Instant::now();
    let output = tokio::time::timeout(timeout, exec)
        .await
        .map_err(|_| StatementTimeoutSnafu.build())??;
    let output = map_query_output(output)?;
    let remaining_timeout = timeout.checked_sub(start.elapsed()).unwrap_or_default();
    attach_timeout(output, remaining_timeout, timeout_recorder)
}

/// Runs a query registered under `ticket` so that killing it cancels the run. A
/// stream output takes the ticket, keeping the query listed until the stream is dropped.
async fn exec_tracked(
    ticket: Ticket,
    query: impl Future<Output = Result<Output>>,
    wrap_stream: fn(SendableRecordBatchStream, Ticket) -> CancellableStreamWrapper,
) -> Result<Output> {
    let Output { meta, data } = CancellableFuture::new(query, ticket.cancellation_handle.clone())
        .await
        .map_err(|_| error::CancelledSnafu.build())??;
    let data = match data {
        OutputData::Stream(stream) => OutputData::Stream(Box::pin(wrap_stream(stream, ticket))),
        other => other,
    };
    Ok(Output { data, meta })
}

fn record_explain_analyze_timeout(
    recorder: Option<&SlowQueryRecorder>,
    plan: Option<&Arc<dyn ExecutionPlan>>,
) {
    let Some(recorder) = recorder else {
        return;
    };
    let metrics = plan
        .and_then(|plan| query::analyze_plan_metrics_to_json_value(plan, true).ok())
        .unwrap_or_else(|| serde_json::json!([]));
    recorder.force_record_with_payload(serde_json::json!({
        "timed_out": true,
        "metrics": metrics,
    }));
}

fn attach_timeout(
    output: Output,
    mut timeout: Duration,
    timeout_recorder: Option<SlowQueryRecorder>,
) -> Result<Output> {
    if timeout.is_zero() {
        return StatementTimeoutSnafu.fail();
    }

    let plan = timeout_recorder
        .as_ref()
        .and_then(|_| output.meta.plan.clone());
    let output = match output.data {
        OutputData::AffectedRows(_) | OutputData::RecordBatches(_) => output,
        OutputData::Stream(mut stream) => {
            let schema = stream.schema();
            let s = Box::pin(stream! {
                let mut start = tokio::time::Instant::now();
                while let Some(item) = tokio::time::timeout(timeout, stream.next()).await.map_err(|_| {
                    record_explain_analyze_timeout(timeout_recorder.as_ref(), plan.as_ref());
                    StreamTimeoutSnafu.build()
                })? {
                    yield item;

                    let now = tokio::time::Instant::now();
                    timeout = timeout.checked_sub(now - start).unwrap_or(Duration::ZERO);
                    start = now;
                    // tokio::time::timeout may not return an error immediately when timeout is 0.
                    if timeout.is_zero() {
                        record_explain_analyze_timeout(timeout_recorder.as_ref(), plan.as_ref());
                        StreamTimeoutSnafu.fail()?;
                    }
                }
            }) as Pin<Box<dyn Stream<Item = _> + Send>>;
            let stream = RecordBatchStreamWrapper {
                schema,
                stream: s,
                output_ordering: None,
                metrics: Default::default(),
                span: Span::current(),
            };
            Output::new(OutputData::Stream(Box::pin(stream)), output.meta)
        }
    };

    Ok(output)
}

/// Information-schema-backed `SHOW` variants whose output schema is derived
/// from a [`DataFrame`] during `Describe`.
#[derive(Debug, Clone, Copy)]
enum DescribableShow<'a> {
    Databases(&'a sql::statements::show::ShowDatabases),
    Tables(&'a sql::statements::show::ShowTables),
    Views(&'a sql::statements::show::ShowViews),
    Flows(&'a sql::statements::show::ShowFlows),
    Columns(&'a sql::statements::show::ShowColumns),
    TableStatus(&'a sql::statements::show::ShowTableStatus),
    Charset(&'a sql::statements::show::ShowKind),
    Collation(&'a sql::statements::show::ShowKind),
    Index(&'a sql::statements::show::ShowIndex),
    Region(&'a sql::statements::show::ShowRegion),
    Processlist(&'a sql::statements::show::ShowProcessList),
    #[cfg(feature = "enterprise")]
    Triggers(&'a sql::statements::show::trigger::ShowTriggers),
}

impl<'a> DescribableShow<'a> {
    fn from_statement(stmt: &'a Statement) -> Option<Self> {
        Some(match stmt {
            Statement::ShowDatabases(show) => Self::Databases(show),
            Statement::ShowTables(show) => Self::Tables(show),
            Statement::ShowViews(show) => Self::Views(show),
            Statement::ShowFlows(show) => Self::Flows(show),
            Statement::ShowColumns(show) => Self::Columns(show),
            Statement::ShowTableStatus(show) => Self::TableStatus(show),
            Statement::ShowCharset(kind) => Self::Charset(kind),
            Statement::ShowCollation(kind) => Self::Collation(kind),
            Statement::ShowIndex(show) => Self::Index(show),
            Statement::ShowRegion(show) => Self::Region(show),
            Statement::ShowProcesslist(show) => Self::Processlist(show),
            #[cfg(feature = "enterprise")]
            Statement::ShowTriggers(show) => Self::Triggers(show),
            _ => return None,
        })
    }
}

impl Instance {
    async fn copy_database(
        &self,
        copy: CopyDatabase,
        stmt: &Statement,
        ctx: QueryContextRef,
    ) -> Result<Output> {
        self.plugins
            .get::<PermissionCheckerRef>()
            .as_ref()
            .check_permission_with_context(
                ctx.current_user(),
                PermissionReq::SqlStatement(stmt),
                Some(&ctx.current_schema()),
            )
            .context(PermissionSnafu)?;
        match copy {
            CopyDatabase::To(arg) => {
                let req = operator::statement::to_copy_database_request(arg, &ctx)?;
                let tables = self
                    .statement_executor
                    .capture_database_export_tables(&req, None, &ctx)
                    .await?;
                let targets = PermissionTableTargets::resolved(
                    tables
                        .iter()
                        .map(|table| {
                            let info = table.table_info();
                            PermissionTableTarget::new(
                                &info.catalog_name,
                                &info.schema_name,
                                &info.name,
                            )
                        })
                        .collect(),
                );
                self.check_table_permission(
                    &ctx,
                    PermissionReq::SqlStatement(stmt),
                    targets.clone(),
                )
                .context(PermissionSnafu)?;
                self.check_table_permission(&ctx, PermissionReq::Action(COPY_TO), targets)
                    .context(PermissionSnafu)?;
                self.statement_executor
                    .copy_database_to_tables(req, tables, ctx)
                    .await
                    .context(TableOperationSnafu)
            }
            CopyDatabase::From(arg) => {
                let req = operator::statement::to_copy_database_request(arg, &ctx)?;
                let requests = self
                    .statement_executor
                    .prepare_database_import(&req)
                    .await?;
                let targets = PermissionTableTargets::resolved(
                    requests
                        .iter()
                        .map(|request| {
                            PermissionTableTarget::new(
                                &request.catalog_name,
                                &request.schema_name,
                                &request.table_name,
                            )
                        })
                        .collect(),
                );
                self.check_resolved_table_permission(
                    &ctx,
                    PermissionReq::SqlStatement(stmt),
                    targets,
                )
                .await?;
                self.statement_executor
                    .copy_database_from_requests(req, requests, ctx)
                    .await
                    .context(TableOperationSnafu)
            }
        }
    }

    /// Authorizes `stmt` and returns the context to plan it with: the one given, carrying the
    /// metric discovery scope this authorization resolved when the statement evaluates TQL.
    async fn check_sql_permission(
        &self,
        stmt: &Statement,
        query_ctx: &QueryContextRef,
    ) -> Result<QueryContextRef> {
        self.check_unselected_database(stmt, query_ctx).await?;
        self.plugins
            .get::<PermissionCheckerRef>()
            .as_ref()
            .check_permission_with_context(
                query_ctx.current_user(),
                PermissionReq::SqlStatement(stmt),
                Some(&query_ctx.current_schema()),
            )
            .context(PermissionSnafu)?;

        // Database COPY needs the full table set before table-target authorization.
        if matches!(stmt, Statement::Copy(Copy::CopyDatabase(_))) {
            return Ok(query_ctx.clone());
        }
        // A live table with this name may be unrelated. Authorize the tombstone at execution.
        #[cfg(feature = "enterprise")]
        if matches!(stmt, Statement::UndropTable(_)) {
            return Ok(query_ctx.clone());
        }

        let full_names = |names: HashSet<ObjectName>, query_ctx: &QueryContextRef| {
            names
                .into_iter()
                .map(|name| {
                    table_idents_to_full_name(&name, query_ctx).map(|(catalog, schema, table)| {
                        PermissionTableTarget::new(catalog, schema, table)
                    })
                })
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(BoxedError::new)
                .context(ExternalSnafu)
        };
        let (tables, exprs) = extract_tables_from_statement(stmt);
        let req = PermissionReq::SqlStatement(stmt);
        let mut query_ctx = query_ctx.clone();
        let discovery = if exprs.is_empty() {
            MetricDiscoveryVisitor::default()
        } else {
            let visitor = MetricDiscoveryVisitor::walk(&exprs, query_ctx.current_schema());
            self.prepare_metric_discovery_scope_with(&visitor, req.clone(), &mut query_ctx)
                .await?;
            visitor
        };
        let targets = match tables {
            StatementTables::Complete(names) => {
                PermissionTableTargets::resolved(full_names(names, &query_ctx)?)
            }
            StatementTables::NeedsMetricDiscovery(names) => {
                if let Some(discovered) =
                    discovery.discovery_targets(query_ctx.metric_discovery_scope())
                {
                    let mut resolved = full_names(names, &query_ctx)?;
                    resolved.extend(discovered);
                    PermissionTableTargets::resolved(resolved)
                } else {
                    PermissionTableTargets::Unresolved
                }
            }
            StatementTables::Unresolved => PermissionTableTargets::Unresolved,
        };
        if matches!(
            stmt,
            Statement::Copy(Copy::CopyTable(CopyTable::To(_)) | Copy::CopyQueryTo(_))
        ) {
            // COPY retains its write permission requirement and also reads source data.
            self.check_resolved_table_permissions(
                &query_ctx,
                [PermissionReq::Action(COPY_TO), req],
                targets,
            )
            .await?;
        } else {
            self.check_resolved_table_permission(&query_ctx, req, targets)
                .await?;
        }
        Ok(query_ctx)
    }

    #[tracing::instrument(skip_all, name = "SqlQueryHandler::do_analyze_stream_query")]
    async fn do_analyze_stream_query_inner(
        &self,
        query: &str,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        ensure!(!self.is_suspended(), error::SuspendedSnafu);

        let query_interceptor_opt = self.plugins.get::<SqlQueryInterceptorRef<Error>>();
        let query_interceptor = query_interceptor_opt.as_ref();
        let query = query_interceptor.pre_parsing(query, query_ctx.clone())?;
        let mut stmts = parse_stmt(query.as_ref(), query_ctx.sql_dialect())
            .and_then(|stmts| query_interceptor.post_parsing(stmts, query_ctx.clone()))?;

        ensure!(
            stmts.len() == 1,
            InvalidSqlSnafu {
                err_msg: "only a single EXPLAIN ANALYZE VERBOSE or TQL ANALYZE VERBOSE statement is supported"
            }
        );
        let mut stmt = stmts.remove(0);
        validate_analyze_stream_statement(&mut stmt)?;
        query_ctx.set_explain_format(AnalyzeFormat::JSON.to_string());

        let query_ctx = self.check_sql_permission(&stmt, &query_ctx).await?;
        check_permission(self.plugins.clone(), &stmt, &query_ctx)?;
        let slow_query_timer = should_track_statement_process(&stmt)
            .then(|| self.slow_query_timer(|| CatalogQueryStatement::Sql(stmt.clone()), &query_ctx))
            .flatten();
        let ticket = self.register_query(
            &query_ctx,
            vec![query_ctx.current_schema()],
            stmt.to_string(),
            slow_query_timer,
        );
        let query_fut = exec_with_timeout(
            derive_timeout(stmt.is_readonly(), &query_ctx),
            Box::pin(self.exec_statement(stmt, query_ctx.clone(), query_interceptor)),
            None,
        );
        let output = exec_tracked(
            ticket,
            query_fut,
            CancellableStreamWrapper::new_cancel_on_drop,
        )
        .await?;
        query_interceptor.post_execute(output, query_ctx)
    }

    async fn batch_create_logical_tables(
        &self,
        query: &str,
        query_ctx: QueryContextRef,
    ) -> Result<Vec<Output>> {
        use servers_api::query_handler::sql::{
            MAX_LOGICAL_TABLE_DDL_BYTES, MAX_LOGICAL_TABLE_DDL_STATEMENTS,
        };
        ensure!(!self.is_suspended(), error::SuspendedSnafu);
        let query_ctx = self.attach_flow_memory_scope(query_ctx)?;
        ensure!(
            query.len() <= MAX_LOGICAL_TABLE_DDL_BYTES,
            InvalidSqlSnafu {
                err_msg: "logical-table DDL exceeds 1 MiB"
            }
        );
        let interceptor = self.plugins.get::<SqlQueryInterceptorRef<Error>>();
        let interceptor = interceptor.as_ref();
        let query = interceptor.pre_parsing(query, query_ctx.clone())?;
        ensure!(
            query.len() <= MAX_LOGICAL_TABLE_DDL_BYTES,
            InvalidSqlSnafu {
                err_msg: "logical-table DDL exceeds 1 MiB"
            }
        );
        let statements = parse_stmt(query.as_ref(), query_ctx.sql_dialect()).map_err(|_| {
            InvalidSqlSnafu {
                err_msg: "invalid logical-table DDL",
            }
            .build()
        })?;
        ensure!(
            !statements.is_empty() && statements.len() <= MAX_LOGICAL_TABLE_DDL_STATEMENTS,
            InvalidSqlSnafu {
                err_msg: "logical-table batch requires 1 to 128 statements"
            }
        );
        let original_statements = interceptor.map(|_| statements.clone());
        let statements = interceptor.post_parsing(statements, query_ctx.clone())?;
        ensure!(
            !statements.is_empty() && statements.len() <= MAX_LOGICAL_TABLE_DDL_STATEMENTS,
            InvalidSqlSnafu {
                err_msg: "logical-table batch requires 1 to 128 statements"
            }
        );
        let measure_rewritten_sql = || {
            let mut remaining = MAX_LOGICAL_TABLE_DDL_BYTES - (statements.len() - 1);
            statements.iter().all(|statement| {
                matches!(statement, Statement::CreateTable(create) if create.consume_sql_size_budget(&mut remaining))
            })
        };
        ensure!(
            original_statements
                .as_ref()
                .is_none_or(|original| original == &statements)
                || measure_rewritten_sql(),
            InvalidSqlSnafu {
                err_msg: "invalid or oversized rewritten logical-table DDL"
            }
        );
        for statement in &statements {
            ensure!(
                matches!(statement, Statement::CreateTable(_)),
                InvalidSqlSnafu {
                    err_msg: "batch requires explicit Metric logical CREATE TABLE statements"
                }
            );
            interceptor.pre_execute(Some(statement), None, query_ctx.clone())?;
        }
        for statement in &statements {
            self.check_sql_permission(statement, &query_ctx).await?;
            check_permission(self.plugins.clone(), statement, &query_ctx)?;
        }
        let count = statements.len();
        let creates = statements
            .into_iter()
            .filter_map(|statement| {
                if let Statement::CreateTable(create) = statement {
                    Some(create)
                } else {
                    None
                }
            })
            .collect();
        self.statement_executor
            .batch_create_logical_tables(creates, query_ctx.clone())
            .await
            .context(TableOperationSnafu)?;
        (0..count)
            .map(|_| interceptor.post_execute(Output::new_with_affected_rows(0), query_ctx.clone()))
            .collect()
    }

    #[tracing::instrument(skip_all, name = "SqlQueryHandler::do_query")]
    async fn do_query_inner(&self, query: &str, query_ctx: QueryContextRef) -> Vec<Result<Output>> {
        if self.is_suspended() {
            return vec![error::SuspendedSnafu {}.fail()];
        }

        // Resolve the Flow memory scope before parsing so the interceptor chain,
        // plan composition and table lookup of this request all share one budget.
        // `exec_statement` attaches it again for the entries that dispatch without
        // parsing SQL (`do_analyze_stream_query`); the second call is a no-op.
        let query_ctx = match self.attach_flow_memory_scope(query_ctx) {
            Ok(query_ctx) => query_ctx,
            Err(e) => return vec![Err(e)],
        };

        if let Err(e) = self.maybe_bind_default_schema(&query_ctx).await {
            return vec![Err(e)];
        }

        let query_interceptor_opt = self.plugins.get::<SqlQueryInterceptorRef<Error>>();
        let query_interceptor = query_interceptor_opt.as_ref();
        let query = match query_interceptor.pre_parsing(query, query_ctx.clone()) {
            Ok(q) => q,
            Err(e) => return vec![Err(e)],
        };

        let stmts = match parse_stmt(query.as_ref(), query_ctx.sql_dialect()) {
            Ok(stmts) => stmts,
            Err(e) => return vec![Err(e)],
        };

        match query_interceptor.post_parsing(stmts, query_ctx.clone()) {
            Ok(stmts) => {
                if stmts.is_empty() {
                    return vec![
                        InvalidSqlSnafu {
                            err_msg: "empty statements",
                        }
                        .fail(),
                    ];
                }

                let mut results = Vec::with_capacity(stmts.len());
                for mut stmt in stmts {
                    if let Err(e) = self.bind_pg_catalog_reads(&mut stmt, &query_ctx).await {
                        results.push(Err(e));
                        break;
                    }
                    let stmt_ctx = match self.check_sql_permission(&stmt, &query_ctx).await {
                        Ok(stmt_ctx) => stmt_ctx,
                        Err(e) => {
                            results.push(Err(e));
                            break;
                        }
                    };

                    match self.query_statement(stmt.clone(), stmt_ctx).await {
                        Ok(output) => {
                            let output_result =
                                query_interceptor.post_execute(output, query_ctx.clone());
                            results.push(output_result);
                        }
                        Err(e) => {
                            if e.status_code().should_log_error() {
                                error!(e; user = query_ctx.current_user().username(), protocol = %query_ctx.channel(),
                                    catalog = query_ctx.current_catalog(), schema = %query_ctx.current_schema(),
                                    process_id = query_ctx.process_id(), "Failed to execute query: {stmt}");
                            } else {
                                debug!("Failed to execute query: {stmt}, {e}");
                            }
                            results.push(Err(e));
                            break;
                        }
                    }
                }
                results
            }
            Err(e) => {
                vec![Err(e)]
            }
        }
    }

    async fn exec_plan(&self, plan: LogicalPlan, query_ctx: QueryContextRef) -> Result<Output> {
        self.query_engine
            .execute(plan, query_ctx)
            .await
            .context(ExecLogicalPlanSnafu)
    }

    async fn do_exec_plan_inner(
        &self,
        plan: LogicalPlan,
        stmt: Option<Statement>,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        ensure!(!self.is_suspended(), error::SuspendedSnafu);
        let query_ctx = self.attach_flow_memory_scope(query_ctx)?;
        let query_ctx = Arc::new(
            query_ctx
                .query_option_snapshot()
                .map_err(|error| {
                    query::error::InvalidQueryContextExtensionSnafu {
                        reason: error.to_string(),
                    }
                    .build()
                })
                .context(PlanStatementSnafu)?,
        );
        if !matches!(&plan, LogicalPlan::Analyze(_)) {
            query_ctx.clear_explain_options();
        }
        if !matches!(&plan, LogicalPlan::Explain(_) | LogicalPlan::Analyze(_))
            && !matches!(
                &stmt,
                Some(Statement::Explain(_) | Statement::Tql(Tql::Explain(_) | Tql::Analyze(_)))
            )
        {
            query_ctx.clear_explain_format();
        }
        if let Some(stmt) = &stmt {
            self.check_unselected_database(stmt, &query_ctx).await?;
        } else if matches!(
            query_ctx.channel(),
            Channel::Mysql | Channel::HttpSql | Channel::Grpc
        ) && query_ctx.current_schema().is_empty()
        {
            return Err(BoxedError::new(
                session::SessionError::NoDatabaseSelected {},
            ))
            .context(ExternalSnafu);
        }

        let query_interceptor_opt = self.plugins.get::<SqlQueryInterceptorRef<Error>>();
        let query_interceptor = query_interceptor_opt.as_ref();

        query_interceptor.pre_execute(stmt.as_ref(), Some(&plan), query_ctx.clone())?;

        // SQL EXPLAIN and TQL EXPLAIN/ANALYZE formats are consumed from the
        // query context at execution time (see `optimize_physical_plan`);
        // re-apply the side effect of planning that was lost when the plan was
        // built during Describe. `explain_format` is per-query state, so this
        // never overwrites anything.
        match &stmt {
            Some(Statement::Explain(explain)) => {
                if let Some(format) = explain.format() {
                    query_ctx.set_explain_format(format.to_string());
                }
            }
            Some(Statement::Tql(tql)) => {
                let format = match tql {
                    Tql::Explain(explain) => explain.format.as_ref(),
                    Tql::Analyze(analyze) => analyze.format.as_ref(),
                    Tql::Eval(_) => None,
                };
                if let Some(format) = format {
                    query_ctx.set_explain_format(format.to_string());
                }
            }
            _ => {}
        }

        let query = stmt
            .as_ref()
            .map(|s| s.to_string())
            .unwrap_or_else(|| plan.display_indent().to_string());

        let timeout = derive_timeout(is_readonly_plan(&plan), &query_ctx);
        let result = if should_track_plan_process(stmt.as_ref(), &plan) {
            let slow_query_timer =
                self.slow_query_timer(|| CatalogQueryStatement::Plan(query.clone()), &query_ctx);
            let timeout_recorder = stmt
                .as_ref()
                .is_some_and(is_explain_analyze_verbose)
                .then(|| slow_query_timer.as_ref().map(SlowQueryTimer::recorder))
                .flatten();
            let ticket = self.register_query(
                &query_ctx,
                vec![query_ctx.current_schema()],
                query,
                slow_query_timer,
            );

            let exec = Box::pin(self.exec_plan(plan, query_ctx.clone()));
            let query_fut = exec_with_timeout(timeout, exec, timeout_recorder);
            exec_tracked(ticket, query_fut, CancellableStreamWrapper::new).await
        } else {
            let exec = Box::pin(self.exec_plan(plan, query_ctx.clone()));
            exec_with_timeout(timeout, exec, None).await
        };

        result.and_then(|output| query_interceptor.post_execute(output, query_ctx))
    }

    #[tracing::instrument(skip_all, name = "SqlQueryHandler::do_promql_query")]
    async fn do_promql_query_inner(
        &self,
        query: &PromQuery,
        query_ctx: QueryContextRef,
    ) -> Vec<Result<Output>> {
        if self.is_suspended() {
            return vec![error::SuspendedSnafu {}.fail()];
        }

        // check will be done in prometheus handler's do_query
        let result = PrometheusHandler::do_query(self, query, query_ctx)
            .await
            .with_context(|_| ExecutePromqlSnafu {
                query: format!("{query:?}"),
            });
        vec![result]
    }

    /// Builds the [`DataFrame`] for an information-schema-backed `SHOW`
    /// statement. The future is boxed to keep `do_describe_inner`'s state
    /// machine small.
    fn show_statement_dataframe<'a>(
        &'a self,
        show: DescribableShow<'a>,
        query_ctx: &'a QueryContextRef,
    ) -> Pin<Box<dyn Future<Output = query::error::Result<DataFrame>> + Send + 'a>> {
        Box::pin(async move {
            let engine = &self.query_engine;
            let catalog_manager = self.catalog_manager();
            let ctx = query_ctx.clone();
            match show {
                DescribableShow::Databases(show) => {
                    query::sql::show_databases_dataframe(show, engine, catalog_manager, ctx).await
                }
                DescribableShow::Tables(show) => {
                    query::sql::show_tables_dataframe(show, engine, catalog_manager, ctx).await
                }
                DescribableShow::Views(show) => {
                    query::sql::show_views_dataframe(show, engine, catalog_manager, ctx).await
                }
                DescribableShow::Flows(show) => {
                    query::sql::show_flows_dataframe(show, engine, catalog_manager, ctx).await
                }
                DescribableShow::Columns(show) => {
                    query::sql::show_columns_dataframe(show, engine, catalog_manager, ctx).await
                }
                DescribableShow::TableStatus(show) => {
                    query::sql::show_table_status_dataframe(show, engine, catalog_manager, ctx)
                        .await
                }
                DescribableShow::Charset(kind) => {
                    query::sql::show_charsets_dataframe(kind, engine, catalog_manager, ctx).await
                }
                DescribableShow::Collation(kind) => {
                    query::sql::show_collations_dataframe(kind, engine, catalog_manager, ctx).await
                }
                DescribableShow::Index(show) => {
                    query::sql::show_index_dataframe(show, engine, catalog_manager, ctx).await
                }
                DescribableShow::Region(show) => {
                    query::sql::show_region_dataframe(show, engine, catalog_manager, ctx).await
                }
                DescribableShow::Processlist(show) => {
                    query::sql::show_processlist_dataframe(show, engine, catalog_manager, ctx).await
                }
                #[cfg(feature = "enterprise")]
                DescribableShow::Triggers(show) => {
                    query::sql::show_triggers_dataframe(show, engine, catalog_manager, ctx).await
                }
            }
        })
    }

    async fn do_describe_inner(
        &self,
        stmt: Statement,
        query_ctx: QueryContextRef,
    ) -> Result<Option<DescribeResult>> {
        ensure!(!self.is_suspended(), error::SuspendedSnafu);
        self.check_unselected_database(&stmt, &query_ctx).await?;

        let query_interceptor_opt = self.plugins.get::<SqlQueryInterceptorRef<Error>>();
        let query_interceptor = query_interceptor_opt.as_ref();
        let mut stmts = query_interceptor.post_parsing(vec![stmt], query_ctx.clone())?;
        ensure!(
            stmts.len() == 1,
            InvalidSqlSnafu {
                err_msg: "prepared statement must rewrite to a single statement"
            }
        );
        let mut stmt = stmts.remove(0);

        // EXPLAIN / EXPLAIN ANALYZE wrap an inner statement; describe them when the
        // wrapped statement is something we already plan (so that bind parameters
        // in the inner query get their types inferred). See #8029.
        let is_inner_plannable = |s: &Statement| {
            matches!(
                s,
                Statement::Insert(_) | Statement::Query(_) | Statement::Delete(_)
            )
        };
        let plannable = is_inner_plannable(&stmt)
            || matches!(&stmt, Statement::Explain(explain) if is_inner_plannable(explain.statement.as_ref()));

        if let Statement::Tql(tql) = stmt {
            // TQL produces a logical plan; describe it from the plan so the
            // extended-protocol RowDescription matches the executed DataRows.
            let query_ctx = self
                .check_sql_permission(&Statement::Tql(tql.clone()), &query_ctx)
                .await?;
            let plan = self.statement_executor.plan_tql(tql, &query_ctx).await?;
            return self
                .query_engine
                .describe(plan, query_ctx)
                .await
                .map(Some)
                .context(error::DescribeStatementSnafu);
        }

        // Describe SHOW statements from the same projection the executor builds.
        if let Some(show) = DescribableShow::from_statement(&stmt) {
            self.check_sql_permission(&stmt, &query_ctx).await?;
            let dataframe = self
                .show_statement_dataframe(show, &query_ctx)
                .await
                .context(PlanStatementSnafu)?;
            let plan = dataframe.into_unoptimized_plan();
            return self
                .query_engine
                .describe(plan, query_ctx)
                .await
                .map(Some)
                .context(error::DescribeStatementSnafu);
        }

        if plannable {
            self.bind_pg_catalog_reads(&mut stmt, &query_ctx).await?;
            let query_ctx = self.check_sql_permission(&stmt, &query_ctx).await?;

            let plan = self
                .query_engine
                .planner()
                .plan(&QueryStatement::Sql(stmt), query_ctx.clone())
                .await
                .context(PlanStatementSnafu)?;
            self.query_engine
                .describe(plan, query_ctx)
                .await
                .map(Some)
                .context(error::DescribeStatementSnafu)
        } else {
            Ok(None)
        }
    }

    pub(crate) async fn is_valid_schema_inner(&self, catalog: &str, schema: &str) -> Result<bool> {
        self.catalog_manager
            .schema_exists(catalog, schema, None)
            .await
            .context(error::CatalogSnafu)
    }
}

#[async_trait]
impl SqlQueryHandler for Instance {
    fn supports_metric_batch_ddl(&self) -> bool {
        true
    }

    async fn create_logical_tables(
        &self,
        query: &str,
        query_ctx: QueryContextRef,
    ) -> server_error::Result<Vec<Output>> {
        self.batch_create_logical_tables(query, query_ctx)
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)
    }

    async fn do_query(
        &self,
        query: &str,
        query_ctx: QueryContextRef,
    ) -> Vec<server_error::Result<Output>> {
        self.do_query_inner(query, query_ctx)
            .await
            .into_iter()
            .map(|result| result.map_err(BoxedError::new).context(ExecuteQuerySnafu))
            .collect()
    }

    async fn do_analyze_stream_query(
        &self,
        query: &str,
        query_ctx: QueryContextRef,
    ) -> server_error::Result<Output> {
        self.do_analyze_stream_query_inner(query, query_ctx)
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)
    }

    async fn do_exec_plan(
        &self,
        plan: LogicalPlan,
        stmt: Option<Statement>,
        query_ctx: QueryContextRef,
    ) -> server_error::Result<Output> {
        // Prepared statements reach here with a plan built before their current execution.
        let plan = query::plan::refresh_partition_columns(plan, &self.catalog_manager, &query_ctx)
            .await
            .map_err(BoxedError::new)
            .context(server_error::ExecutePlanSnafu)?;
        self.do_exec_plan_inner(plan, stmt, query_ctx)
            .await
            .map_err(BoxedError::new)
            .context(server_error::ExecutePlanSnafu)
    }

    async fn do_promql_query(
        &self,
        query: &PromQuery,
        query_ctx: QueryContextRef,
    ) -> Vec<server_error::Result<Output>> {
        self.do_promql_query_inner(query, query_ctx)
            .await
            .into_iter()
            .map(|result| result.map_err(BoxedError::new).context(ExecuteQuerySnafu))
            .collect()
    }

    async fn do_describe(
        &self,
        stmt: Statement,
        query_ctx: QueryContextRef,
    ) -> server_error::Result<Option<DescribeResult>> {
        self.do_describe_inner(stmt, query_ctx)
            .await
            .map_err(BoxedError::new)
            .context(server_error::DescribeStatementSnafu)
    }

    async fn is_valid_schema(&self, catalog: &str, schema: &str) -> server_error::Result<bool> {
        self.is_valid_schema_inner(catalog, schema)
            .await
            .map_err(BoxedError::new)
            .context(server_error::CheckDatabaseValiditySnafu)
    }
}

/// Expands scan-time dictionaries only when a query result leaves the frontend.
pub(crate) fn map_query_output(output: Output) -> Result<Output> {
    output
        .map_dictionary_to_values()
        .context(CollectRecordbatchSnafu)
}

/// Attaches a timer to the output and observes it once the output is exhausted.
pub fn attach_timer(output: Output, timer: HistogramTimer) -> Output {
    match output.data {
        OutputData::AffectedRows(_) | OutputData::RecordBatches(_) => output,
        OutputData::Stream(stream) => {
            let stream = OnDone::new(stream, move || {
                timer.observe_duration();
            });
            Output::new(OutputData::Stream(Box::pin(stream)), output.meta)
        }
    }
}

impl Instance {
    fn check_prom_query_privilege(&self, query_ctx: &QueryContextRef) -> server_error::Result<()> {
        self.plugins
            .get::<PermissionCheckerRef>()
            .as_ref()
            .check_permission(
                query_ctx.current_user(),
                PermissionReq::Action(PROMQL_QUERY),
            )
            .context(AuthSnafu)?;
        Ok(())
    }

    fn prom_expr_permission_targets(
        &self,
        expr: &promql_parser::parser::Expr,
        query_ctx: &QueryContextRef,
    ) -> server_error::Result<Option<Vec<PermissionTableTarget>>> {
        extract_tables_from_prom_expr_checked(expr)
            .map(|tables| {
                tables
                    .map(|name| {
                        table_idents_to_full_name(&name, query_ctx).map(
                            |(catalog, schema, table)| {
                                PermissionTableTarget::new(catalog, schema, table)
                            },
                        )
                    })
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(BoxedError::new)
                    .context(ExecuteQuerySnafu)
            })
            .transpose()
    }

    async fn is_physical_query_permission_target(
        &self,
        target: &PermissionTableTarget,
        query_ctx: &QueryContextRef,
    ) -> Result<bool> {
        self.catalog_manager
            .table(
                &target.catalog,
                &target.schema,
                &target.table,
                Some(query_ctx),
            )
            .await
            .map(|table| table.is_some_and(|table| table.table_info().is_physical_table()))
            .context(CatalogSnafu)
    }

    pub(crate) async fn check_resolved_table_permission(
        &self,
        ctx: &QueryContextRef,
        req: PermissionReq<'_>,
        targets: PermissionTableTargets,
    ) -> Result<()> {
        self.check_resolved_table_permissions(ctx, [req], targets)
            .await
    }

    pub(crate) async fn can_create_flow_sink(
        &self,
        ctx: &QueryContextRef,
        catalog: String,
        schema: String,
        table: String,
    ) -> Result<bool> {
        let req = api::v1::greptime_request::Request::Ddl(api::v1::DdlRequest {
            expr: Some(api::v1::ddl_request::Expr::CreateTable(
                api::v1::CreateTableExpr {
                    catalog_name: catalog.clone(),
                    schema_name: schema.clone(),
                    table_name: table.clone(),
                    ..Default::default()
                },
            )),
        });
        let targets = PermissionTableTargets::Resolved(vec![PermissionTableTarget {
            catalog,
            schema,
            table,
            is_physical_metric_table: false,
        }]);
        match self
            .check_resolved_table_permission(ctx, PermissionReq::GrpcRequest(&req), targets)
            .await
        {
            Ok(()) => Ok(true),
            Err(Error::Permission { source, .. })
                if source.status_code()
                    == common_error::status_code::StatusCode::PermissionDenied =>
            {
                Ok(false)
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) async fn can_create_flow_sinks(
        &self,
        ctx: &QueryContextRef,
        catalog: String,
        schema: String,
        sink_table: String,
        incremental_flag: Option<&str>,
        incremental_result_view: Option<&str>,
    ) -> Result<bool> {
        if !self
            .can_create_flow_sink(ctx, catalog.clone(), schema.clone(), sink_table.clone())
            .await?
        {
            return Ok(false);
        }
        let is_incremental =
            incremental_flag.is_some_and(|value| value.trim().eq_ignore_ascii_case("true"));
        if !is_incremental {
            return Ok(true);
        }
        let result_view = incremental_result_view
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("{sink_table}_result"));
        self.can_create_flow_sink(ctx, catalog, schema, result_view)
            .await
    }

    async fn check_resolved_table_permissions<const N: usize>(
        &self,
        ctx: &QueryContextRef,
        requests: [PermissionReq<'_>; N],
        targets: PermissionTableTargets,
    ) -> Result<()> {
        let checker = self.plugins.get::<PermissionCheckerRef>();
        if checker.is_none() {
            return Ok(());
        }
        let checker = checker.as_ref();
        let mut targets = if checker.uses_table_targets() {
            deduplicate_permission_targets(targets)
        } else {
            targets
        };

        let user = ctx.current_user();
        let current_schema = ctx.current_schema();
        let check = |req, targets| {
            checker
                .check_permission_with_table_targets(
                    user.clone(),
                    req,
                    targets,
                    Some(current_schema.as_str()),
                )
                .map(|_| ())
                .context(PermissionSnafu)
        };
        let mut looked_up = HashSet::new();
        for (i, req) in requests.into_iter().enumerate() {
            match checker
                .precheck_table_targets(
                    user.clone(),
                    req.clone(),
                    &targets,
                    Some(current_schema.as_str()),
                )
                .context(PermissionSnafu)?
            {
                TableTargetPrecheck::Allow => continue,
                TableTargetPrecheck::Reject => {
                    unreachable!("Option<&PermissionCheckerRef> maps Reject to PermissionDenied")
                }
                TableTargetPrecheck::NeedsPhysicalResolution(indices) => {
                    self.resolve_physical_permission_targets(
                        ctx,
                        &mut targets,
                        indices,
                        &mut looked_up,
                    )
                    .await?;
                }
            }

            if i + 1 == N {
                return check(req, targets);
            }
            check(req, targets.clone())?;
        }
        Ok(())
    }

    async fn resolve_physical_permission_targets(
        &self,
        ctx: &QueryContextRef,
        targets: &mut PermissionTableTargets,
        mut indices: Vec<usize>,
        looked_up: &mut HashSet<usize>,
    ) -> Result<()> {
        const CONCURRENCY: usize = 8;

        if let PermissionTableTargets::Resolved(resolved) = targets {
            if let Some(index) = indices.iter().find(|&&index| index >= resolved.len()) {
                return auth::error::InternalStateSnafu {
                    msg: format!(
                        "permission target precheck returned out-of-bounds index {index} for {} targets",
                        resolved.len()
                    ),
                }
                .fail()
                .context(PermissionSnafu);
            }
            indices.retain(|index| looked_up.insert(*index));
            // Bound catalog load and inspect results in target order to preserve serial semantics.
            for chunk in indices.chunks(CONCURRENCY) {
                let results =
                    future::join_all(chunk.iter().map(|&index| {
                        self.is_physical_query_permission_target(&resolved[index], ctx)
                    }))
                    .await;
                for (&index, result) in chunk.iter().zip(results) {
                    if result? {
                        resolved[index].is_physical_metric_table = true;
                    }
                }
            }
        } else if !indices.is_empty() {
            return auth::error::InternalStateSnafu {
                msg: "permission target precheck returned indices for unresolved targets"
                    .to_string(),
            }
            .fail()
            .context(PermissionSnafu);
        }

        Ok(())
    }

    pub(crate) async fn check_server_table_permission(
        &self,
        ctx: &QueryContextRef,
        req: PermissionReq<'_>,
        targets: PermissionTableTargets,
    ) -> server_error::Result<()> {
        match self
            .check_resolved_table_permission(ctx, req, targets)
            .await
        {
            Ok(()) => Ok(()),
            Err(Error::Permission { source, .. }) => Err(source).context(AuthSnafu),
            Err(err) => Err(BoxedError::new(err)).context(ExecuteQuerySnafu),
        }
    }

    fn prom_queries_permission_targets(
        &self,
        queries: &[ParsedPromQuery],
        query_ctx: &QueryContextRef,
    ) -> server_error::Result<PermissionTableTargets> {
        let mut targets = Vec::new();
        let mut resolved = true;

        for query in queries {
            let QueryStatement::Promql(eval_stmt, _) = query.statement() else {
                unreachable!("query is parsed from promql");
            };

            if let Some(query_targets) =
                self.prom_expr_permission_targets(&eval_stmt.expr, query_ctx)?
            {
                targets.extend(query_targets);
            } else {
                resolved = false;
            }
        }

        Ok(if resolved {
            PermissionTableTargets::resolved(targets)
        } else {
            PermissionTableTargets::Unresolved
        })
    }
}

/// What one PromQL expression needs in order to be answered by discovering metrics.
#[derive(Debug, Default)]
struct MetricDiscoveryVisitor {
    needs_discovery: bool,
    /// True only while every selector that names no exact table is one discovery can answer. If
    /// any selector is not discoverable, the check must stay unresolved rather than be replaced by
    /// a set that silently stops naming a table the query reads.
    all_unresolved_are_discoverable: bool,
    name_matchers: HashMap<String, Vec<Vec<Matcher>>>,
    current_schema: String,
    /// Addresses of the label selectors of `info` calls, which the walk reaches after their call.
    /// Compared only, never read through; plain integers keep the visitor `Send` across awaits.
    info_label_selectors: Vec<usize>,
}

impl MetricDiscoveryVisitor {
    fn new(current_schema: String) -> Self {
        Self {
            all_unresolved_are_discoverable: true,
            current_schema,
            ..Default::default()
        }
    }

    fn walk(exprs: &[promql_parser::parser::Expr], current_schema: String) -> Self {
        let mut visitor = Self::new(current_schema);
        for expr in exprs {
            let _ = walk_prom_expr(&mut visitor, expr);
        }
        visitor
    }

    /// The tables discovery adds to the statically named ones of a query whose table extraction
    /// is unresolved, or `None` when something other than discovery left it unresolved.
    fn discovery_targets(
        &self,
        scope: &MetricDiscoveryScope,
    ) -> Option<Vec<PermissionTableTarget>> {
        if !self.needs_discovery || !self.all_unresolved_are_discoverable {
            return None;
        }
        match scope {
            MetricDiscoveryScope::Allowed(allowed) => Some(allowed.iter().cloned().collect()),
            // The named tables alone, because a selector that cannot be resolved statically is
            // what left the query unresolved: the complete extraction would answer "no tables",
            // dropping the named ones that the same query also reads.
            MetricDiscoveryScope::Unrestricted => Some(Vec::new()),
            MetricDiscoveryScope::Unavailable => None,
        }
    }

    /// The planner reads the info table this selector stands for and never discovers with it, so
    /// it must not authorize a schema here. A shape the table extractor leaves unresolved keeps
    /// the whole expression unresolved.
    fn inspect_info_labels(&mut self, args: &[Box<promql_parser::parser::Expr>]) {
        let Some(promql_parser::parser::Expr::VectorSelector(labels)) =
            args.get(1).map(|labels| labels.as_ref())
        else {
            return;
        };
        self.info_label_selectors
            .push(std::ptr::from_ref(labels) as usize);
        let names = labels.matchers.find_matchers(METRIC_NAME);
        let exact_name =
            labels.name.is_some() || (names.len() == 1 && names[0].op == MatchOp::Equal);
        self.all_unresolved_are_discoverable &=
            exact_name || sql::util::reads_default_info_metric(args);
    }

    /// Whether this selector is answered by enumerating the schema's metric tables.
    ///
    /// The planner decides the same thing before it scans anything, and the two answers have to
    /// match: this walk authorizes what the planner will scan, so a selector the planner declines
    /// must not authorize a whole schema here. It is one function in `query`, called from both.
    fn is_discovery_selector(selector: &promql_parser::parser::VectorSelector) -> bool {
        query::promql::planner::discovers_metric_name(selector)
    }

    fn inspect_selector(&mut self, selector: &promql_parser::parser::VectorSelector) {
        let names = selector.matchers.find_matchers(METRIC_NAME);
        let exact_name =
            selector.name.is_some() || (names.len() == 1 && names[0].op == MatchOp::Equal);
        let discover = Self::is_discovery_selector(selector);
        if !exact_name {
            self.all_unresolved_are_discoverable &= discover;
        }
        if !discover {
            return;
        }
        self.needs_discovery = true;
        let effective_schema = selector
            .matchers
            .matchers
            .iter()
            .rev()
            .find(|m| {
                (m.name == "__schema__" || m.name == "__database__") && m.op == MatchOp::Equal
            })
            .map(|m| m.value.clone())
            .unwrap_or_else(|| self.current_schema.clone());
        self.name_matchers
            .entry(effective_schema)
            .or_default()
            .push(names);
    }
}

impl ExprVisitor for MetricDiscoveryVisitor {
    type Error = std::convert::Infallible;

    fn pre_visit(
        &mut self,
        expr: &promql_parser::parser::Expr,
    ) -> std::result::Result<bool, Self::Error> {
        match expr {
            promql_parser::parser::Expr::Call(call) if call.func.name == "info" => {
                self.inspect_info_labels(&call.args.args);
            }
            promql_parser::parser::Expr::VectorSelector(selector)
                if !self
                    .info_label_selectors
                    .contains(&(std::ptr::from_ref(selector) as usize)) =>
            {
                self.inspect_selector(selector);
            }
            promql_parser::parser::Expr::MatrixSelector(selector) => {
                self.inspect_selector(&selector.vs);
            }
            _ => {}
        }
        Ok(true)
    }
}

impl Instance {
    /// Bounds the metric tables this request may discover by the caller's grants.
    /// `Unavailable` would make the planner decline discovery entirely, so this always resolves to
    /// something explicit.
    async fn prepare_metric_discovery_scope(
        &self,
        expr: &promql_parser::parser::Expr,
        query_ctx: &mut QueryContextRef,
    ) -> server_error::Result<MetricDiscoveryVisitor> {
        let visitor =
            MetricDiscoveryVisitor::walk(std::slice::from_ref(expr), query_ctx.current_schema());
        self.prepare_metric_discovery_scope_with(
            &visitor,
            PermissionReq::Action(PROMQL_QUERY),
            query_ctx,
        )
        .await
        .or_else(|error| match error {
            Error::Permission { source, .. } => Err(source).context(AuthSnafu),
            error => Err(BoxedError::new(error)).context(ExecuteQuerySnafu),
        })?;
        Ok(visitor)
    }

    /// [`Self::prepare_metric_discovery_scope`] for the expressions one request evaluates, keeping
    /// each discovered table that `req` may read.
    async fn prepare_metric_discovery_scope_with(
        &self,
        visitor: &MetricDiscoveryVisitor,
        req: PermissionReq<'_>,
        query_ctx: &mut QueryContextRef,
    ) -> Result<()> {
        // Automatic and explicit Native discovery are both grants-bounded. Only an explicit
        // Legacy choice opts out and keeps the old unrestricted discovery.
        let native_discovery_allowed =
            query::promql::planner::native_promql_resolved(query_ctx, true)
                .map_err(BoxedError::new)
                .context(ExternalSnafu)?;
        if !native_discovery_allowed {
            Arc::make_mut(query_ctx).set_metric_discovery_scope(MetricDiscoveryScope::Unrestricted);
            return Ok(());
        }
        let checker = self.plugins.get::<PermissionCheckerRef>();
        if !checker.as_ref().uses_table_targets() {
            Arc::make_mut(query_ctx).set_metric_discovery_scope(MetricDiscoveryScope::Unrestricted);
            return Ok(());
        }
        if !visitor.needs_discovery {
            return Ok(());
        }
        let mut allowed = HashSet::new();
        for (schema, name_matcher_sets) in &visitor.name_matchers {
            let mut tables = self
                .catalog_manager
                .tables(query_ctx.current_catalog(), schema, Some(query_ctx))
                .try_collect::<Vec<_>>()
                .await
                .context(CatalogSnafu)?;
            tables.sort_by_key(|table| table.table_info().name.clone());
            for table in tables {
                let info = table.table_info();
                if info.meta.engine != store_api::metric_engine_consts::METRIC_ENGINE_NAME
                    || info.is_physical_table()
                {
                    continue;
                }
                if info.catalog_name != query_ctx.current_catalog() || info.schema_name != *schema {
                    continue;
                }
                if !name_matcher_sets.iter().any(|matchers| {
                    matchers
                        .iter()
                        .all(|matcher| matcher.is_match(info.name.as_str()))
                }) {
                    continue;
                }
                let target = PermissionTableTarget::new(
                    query_ctx.current_catalog(),
                    schema.as_str(),
                    info.name.as_str(),
                );
                match checker.as_ref().check_permission_with_table_targets(
                    query_ctx.current_user(),
                    req.clone(),
                    PermissionTableTargets::resolved(vec![target.clone()]),
                    Some(schema.as_str()),
                ) {
                    Ok(_) => {
                        allowed.insert(target);
                    }
                    // A denied metric is not discoverable; other permission errors still fail.
                    Err(error)
                        if error.status_code()
                            == common_error::status_code::StatusCode::PermissionDenied => {}
                    Err(error) => return Err(error).context(PermissionSnafu),
                }
            }
        }
        Arc::make_mut(query_ctx).set_metric_discovery_scope(MetricDiscoveryScope::Allowed(allowed));
        Ok(())
    }

    /// Fails closed: a path that must have set the scope and did not is an internal error, not a
    /// silent return to an unfiltered discovery.
    fn validate_metric_discovery_scope(
        visitor: &MetricDiscoveryVisitor,
        scope: &MetricDiscoveryScope,
    ) -> server_error::Result<()> {
        if visitor.needs_discovery && matches!(scope, MetricDiscoveryScope::Unavailable) {
            return Err(server_error::Error::Internal {
                err_msg: "Metric discovery reached without an authorization scope".to_string(),
            });
        }
        Ok(())
    }

    /// The statically named tables of an expression, kept even when another selector cannot be
    /// resolved. The complete extractor would answer "no tables at all" for that expression and
    /// drop these, which is how a mixed query lost the tables it names explicitly.
    fn prom_expr_permission_targets_partial(
        &self,
        expr: &promql_parser::parser::Expr,
        query_ctx: &QueryContextRef,
    ) -> server_error::Result<Vec<PermissionTableTarget>> {
        extract_tables_from_prom_expr_partial(expr)
            .into_iter()
            .map(|name| {
                table_idents_to_full_name(&name, query_ctx).map(|(catalog, schema, table)| {
                    PermissionTableTarget::new(catalog, schema, table)
                })
            })
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)
    }
}

#[async_trait]
impl PrometheusHandler for Instance {
    async fn query_exemplars(
        &self,
        query: servers_api::exemplar::query::Query,
        ctx: QueryContextRef,
    ) -> server_error::Result<Vec<servers_api::exemplar::query::Series>> {
        self.query_exemplars_inner(query, ctx).await
    }

    #[tracing::instrument(skip_all)]
    async fn do_query(
        &self,
        query: &PromQuery,
        query_ctx: QueryContextRef,
    ) -> server_error::Result<Output> {
        let query = ParsedPromQuery::parse(query.clone(), &query_ctx)?;
        self.do_query_parsed(query, query_ctx).await
    }

    #[tracing::instrument(skip_all)]
    async fn do_query_parsed(
        &self,
        query: ParsedPromQuery,
        query_ctx: QueryContextRef,
    ) -> server_error::Result<Output> {
        let interceptor = self
            .plugins
            .get::<PromQueryInterceptorRef<server_error::Error>>();

        self.check_prom_query_privilege(&query_ctx)?;

        let parsed_expr = match query.statement() {
            QueryStatement::Promql(eval_stmt, _) => &eval_stmt.expr,
            _ => unreachable!("query is parsed from promql"),
        };
        // Resolve discovery and static targets before handing the expression to the planner.
        let mut scoped_ctx = query_ctx.clone();
        let visitor = self
            .prepare_metric_discovery_scope(parsed_expr, &mut scoped_ctx)
            .await?;
        let query_ctx = scoped_ctx;
        Self::validate_metric_discovery_scope(&visitor, query_ctx.metric_discovery_scope())?;
        let mut targets =
            self.prom_queries_permission_targets(std::slice::from_ref(&query), &query_ctx)?;
        if matches!(targets, PermissionTableTargets::Unresolved)
            && let Some(discovered) = visitor.discovery_targets(query_ctx.metric_discovery_scope())
        {
            let mut resolved =
                self.prom_expr_permission_targets_partial(parsed_expr, &query_ctx)?;
            resolved.extend(discovered);
            targets = PermissionTableTargets::resolved(resolved);
        }
        self.check_query_target_permission(targets, &query_ctx)
            .await?;

        let requires_output_ordering = query.requires_output_ordering();
        let (query, stmt) = query.into_parts();

        let QueryStatement::Promql(eval_stmt, alias) = &stmt else {
            unreachable!("query is parsed from promql");
        };
        let cached_alias = alias.clone();

        let plan = self
            .statement_executor
            .plan(&stmt, query_ctx.clone())
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?;

        let plan = if requires_output_ordering {
            plan
        } else {
            promql::remove_output_sort(plan)
        };

        interceptor.pre_execute(&query, &eval_stmt.expr, Some(&plan), query_ctx.clone())?;

        // Take the EvalStmt from the original QueryStatement and use it to create the
        // CatalogQueryStatement. It is copied rather than moved, because the statement
        // passed the `let else` above and the range path may still read it below.
        let query_statement = CatalogQueryStatement::Promql(eval_stmt.clone(), alias.clone());
        let raw_query = query_statement.to_string();

        let slow_query_timer = self.slow_query_timer(|| query_statement, &query_ctx);
        let ticket = self.register_query(
            &query_ctx,
            vec![query_ctx.current_schema()],
            raw_query,
            slow_query_timer,
        );

        // A range query over a whole evaluation grid is the one shape the rollup cache
        // serves. It is consulted after authorization, after `pre_execute`, and under the
        // same process-list ticket, so a cached answer passes exactly the checks an
        // executed one does; anything the cache declines keeps the original plan below.
        //
        // The whole cached path is one cancellable future: it awaits catalog reads that
        // resolve the request's source tables before any window is planned, and a read
        // that never answers must still be woken by a `KILL`.
        let cached = CancellableFuture::new(
            self.cached_range_output(
                &query,
                eval_stmt,
                cached_alias,
                requires_output_ordering,
                &plan,
                &query_ctx,
                ticket.cancellation_handle.clone(),
            ),
            ticket.cancellation_handle.clone(),
        )
        .await
        .map_err(|_| servers_api::error::CancelledSnafu.build())??;

        let output = match cached {
            Some(rows) => Output {
                data: OutputData::RecordBatches(rows),
                // Every row was read into memory above, so the merged answer carries no
                // stretches of one plan to point at.
                meta: OutputMeta::default(),
            },
            None => {
                let query_fut = self.statement_executor.exec_plan(plan, query_ctx.clone());

                let output = CancellableFuture::new(query_fut, ticket.cancellation_handle.clone())
                    .await
                    .map_err(|_| servers_api::error::CancelledSnafu.build())?
                    .map_err(BoxedError::new)
                    .context(ExecuteQuerySnafu)?;
                map_query_output(output)
                    .map_err(BoxedError::new)
                    .context(ExecuteQuerySnafu)?
            }
        };
        let Output { meta, data } = output;
        let data = match data {
            OutputData::Stream(stream) => {
                OutputData::Stream(Box::pin(CancellableStreamWrapper::new(stream, ticket)))
            }
            other => other,
        };
        let output = Output { data, meta };
        Ok(interceptor.post_execute(output, query_ctx)?)
    }

    async fn pre_execute_unplanned(
        &self,
        query: &ParsedPromQuery,
        query_ctx: QueryContextRef,
    ) -> server_error::Result<()> {
        let interceptor = self
            .plugins
            .get::<PromQueryInterceptorRef<server_error::Error>>();
        let QueryStatement::Promql(eval_stmt, _) = query.statement() else {
            unreachable!("query is parsed from promql")
        };
        interceptor.pre_execute(query.query(), &eval_stmt.expr, None, query_ctx)
    }

    async fn uses_fused_series_planner(
        &self,
        query_ctx: &QueryContextRef,
    ) -> server_error::Result<bool> {
        query::promql::planner::native_promql_resolved(query_ctx, true)
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)
    }

    async fn check_query_permission(
        &self,
        queries: &[PromQuery],
        query_ctx: &QueryContextRef,
    ) -> server_error::Result<()> {
        let queries = queries
            .iter()
            .cloned()
            .map(|query| ParsedPromQuery::parse(query, query_ctx))
            .collect::<server_error::Result<Vec<_>>>()?;
        self.check_query_permission_parsed(&queries, query_ctx)
            .await
    }

    async fn check_query_permission_parsed(
        &self,
        queries: &[ParsedPromQuery],
        query_ctx: &QueryContextRef,
    ) -> server_error::Result<()> {
        self.check_prom_query_privilege(query_ctx)?;
        let targets = self.prom_queries_permission_targets(queries, query_ctx)?;
        self.check_query_target_permission(targets, query_ctx).await
    }

    async fn check_query_target_permission(
        &self,
        targets: PermissionTableTargets,
        query_ctx: &QueryContextRef,
    ) -> server_error::Result<()> {
        self.check_server_table_permission(query_ctx, PermissionReq::Action(PROMQL_QUERY), targets)
            .await
    }

    fn native_promql_enabled(&self, query_ctx: &QueryContextRef) -> server_error::Result<bool> {
        query::promql::planner::native_promql_resolved(
            query_ctx,
            self.query_engine
                .engine_state()
                .experimental_native_promql(),
        )
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)
    }

    async fn filter_metadata_metric_names(
        &self,
        metric_names: Vec<String>,
        schema: &str,
        query_ctx: &QueryContextRef,
    ) -> server_error::Result<Vec<String>> {
        promql::filter_metadata_metric_names(self, metric_names, schema, query_ctx).await
    }

    async fn filter_metadata_schema_names(
        &self,
        schema_names: Vec<String>,
        query_ctx: &QueryContextRef,
    ) -> server_error::Result<Vec<String>> {
        promql::filter_metadata_schema_names(self, schema_names, query_ctx).await
    }

    async fn query_metric_names(
        &self,
        matchers: Vec<Matcher>,
        schema: &str,
        ctx: &QueryContextRef,
    ) -> server_error::Result<Vec<String>> {
        let names = self
            .handle_query_metric_names(matchers, schema, ctx)
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?;
        ensure!(
            names.len() <= MAX_METRICS_NUM,
            server_error::InvalidQuerySnafu {
                reason: format!(
                    "PromQL discovery exceeds the limit of {MAX_METRICS_NUM} metrics; narrow the name matcher"
                ),
            }
        );
        Ok(names)
    }

    async fn discovery_narthex_table(
        &self,
        static_targets: &[PermissionTableTarget],
    ) -> server_error::Result<Option<String>> {
        self.handle_discovery_narthex_table(static_targets).await
    }

    async fn query_metric_names_by_labels(
        &self,
        matchers: Vec<Matcher>,
        schema: &str,
        start: SystemTime,
        end: SystemTime,
        ctx: &QueryContextRef,
    ) -> server_error::Result<Vec<String>> {
        self.handle_query_metric_names_by_labels(matchers, schema, start, end, ctx)
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)
    }

    async fn query_label_values(
        &self,
        metric: String,
        label_name: String,
        matchers: Vec<Matcher>,
        start: SystemTime,
        end: SystemTime,
        ctx: &QueryContextRef,
    ) -> server_error::Result<Vec<String>> {
        let schema =
            resolve_schema_from_matchers(&matchers)?.unwrap_or_else(|| ctx.current_schema());
        let target = PermissionTableTarget::new(ctx.current_catalog(), schema.as_str(), &metric);
        self.check_query_target_permission(
            PermissionTableTargets::resolved(vec![target.clone()]),
            ctx,
        )
        .await?;

        self.handle_query_label_values(target, label_name, matchers, start, end, ctx)
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)
    }

    async fn query_metadata(
        &self,
        selectors: Vec<MetadataSelector>,
        purpose: MetadataPurpose,
        time: MetadataQueryTime,
        ctx: &QueryContextRef,
    ) -> server_error::Result<MetadataQueryResult> {
        self.handle_query_metadata(purpose, selectors, time, ctx)
            .await
    }

    fn catalog_manager(&self) -> CatalogManagerRef {
        self.catalog_manager.clone()
    }
}

/// Validate `stmt.database` permission if it's presented.
macro_rules! validate_db_permission {
    ($stmt: expr, $query_ctx: expr) => {
        if let Some(database) = &$stmt.database {
            validate_catalog_and_schema($query_ctx.current_catalog(), &database.value, $query_ctx)
                .map_err(BoxedError::new)
                .context(SqlExecInterceptedSnafu)?;
        }
    };
}

pub fn check_permission(
    plugins: Plugins,
    stmt: &Statement,
    query_ctx: &QueryContextRef,
) -> Result<()> {
    let need_validate = plugins
        .get::<QueryOptions>()
        .map(|opts| opts.disallow_cross_catalog_query)
        .unwrap_or_default();

    if !need_validate {
        return Ok(());
    }

    match stmt {
        // Will be checked in execution.
        // TODO(dennis): add a hook for admin commands.
        Statement::Admin(_) => {}
        // These are executed by query engine, and will be checked there.
        Statement::Query(_)
        | Statement::Explain(_)
        | Statement::Tql(_)
        | Statement::Delete(_)
        | Statement::DeclareCursor(_)
        | Statement::Copy(sql::statements::copy::Copy::CopyQueryTo(_)) => {}
        // database ops won't be checked
        Statement::CreateDatabase(_)
        | Statement::ShowDatabases(_)
        | Statement::DropDatabase(_)
        | Statement::AlterDatabase(_)
        | Statement::DropFlow(_)
        | Statement::Use(_) => {}
        #[cfg(feature = "enterprise")]
        Statement::DropTrigger(_) => {}
        Statement::ShowCreateDatabase(stmt) => {
            validate_database(&stmt.database_name, query_ctx)?;
        }
        Statement::ShowCreateTable(stmt) => {
            validate_param(&stmt.table_name, query_ctx)?;
        }
        Statement::ShowCreateFlow(stmt) => {
            validate_catalog_scoped_object(&stmt.flow_name, "flow", query_ctx)?;
        }
        #[cfg(feature = "enterprise")]
        Statement::ShowCreateTrigger(stmt) => {
            validate_catalog_scoped_object(&stmt.trigger_name, "trigger", query_ctx)?;
        }
        Statement::ShowCreateView(stmt) => {
            validate_param(&stmt.view_name, query_ctx)?;
        }
        Statement::CreateExternalTable(stmt) => {
            validate_param(&stmt.name, query_ctx)?;
        }
        Statement::CreateFlow(stmt) => {
            // TODO: should also validate source table name here?
            validate_param(&stmt.sink_table_name, query_ctx)?;
        }
        #[cfg(feature = "enterprise")]
        Statement::CreateTrigger(stmt) => {
            validate_param(&stmt.trigger_name, query_ctx)?;
        }
        Statement::CreateView(stmt) => {
            validate_param(&stmt.name, query_ctx)?;
        }
        Statement::AlterTable(stmt) => {
            validate_param(stmt.table_name(), query_ctx)?;
        }
        #[cfg(feature = "enterprise")]
        Statement::AlterTrigger(_) => {}
        // set/show variable now only alter/show variable in session
        Statement::SetVariables(_) | Statement::ShowVariables(_) => {}
        // show charset and show collation won't be checked
        Statement::ShowCharset(_) | Statement::ShowCollation(_) => {}

        Statement::Comment(comment) => match &comment.object {
            CommentObject::Table(table) => validate_param(table, query_ctx)?,
            CommentObject::Column { table, .. } => validate_param(table, query_ctx)?,
            CommentObject::Flow(flow) => validate_catalog_scoped_object(flow, "flow", query_ctx)?,
        },

        Statement::Insert(insert) => {
            let name = insert.table_name().context(ParseSqlSnafu)?;
            validate_param(name, query_ctx)?;
        }
        Statement::CreateTable(stmt) => {
            validate_param(&stmt.name, query_ctx)?;
        }
        Statement::CreateTableLike(stmt) => {
            validate_param(&stmt.table_name, query_ctx)?;
            validate_param(&stmt.source_name, query_ctx)?;
        }
        Statement::DropTable(drop_stmt) => {
            for table_name in drop_stmt.table_names() {
                validate_param(table_name, query_ctx)?;
            }
        }
        #[cfg(feature = "enterprise")]
        Statement::UndropTable(stmt) => {
            validate_param(stmt.table_name(), query_ctx)?;
        }
        Statement::DropView(stmt) => {
            validate_param(&stmt.view_name, query_ctx)?;
        }
        Statement::ShowTables(stmt) => {
            validate_db_permission!(stmt, query_ctx);
        }
        Statement::ShowTableStatus(stmt) => {
            validate_db_permission!(stmt, query_ctx);
        }
        Statement::ShowColumns(stmt) => {
            validate_db_permission!(stmt, query_ctx);
        }
        Statement::ShowIndex(stmt) => {
            validate_db_permission!(stmt, query_ctx);
        }
        Statement::ShowRegion(stmt) => {
            validate_db_permission!(stmt, query_ctx);
        }
        Statement::ShowViews(stmt) => {
            validate_db_permission!(stmt, query_ctx);
        }
        Statement::ShowFlows(stmt) => {
            validate_db_permission!(stmt, query_ctx);
        }
        Statement::ShowFlowStatus(_stmt) => {
            // Flow statistics are organized based on the catalog dimension and
            // filtered by the current catalog, so there is no need to check the
            // permission of the database(schema).
        }
        #[cfg(feature = "enterprise")]
        Statement::ShowTriggers(_stmt) => {
            // The trigger is organized based on the catalog dimension, so there
            // is no need to check the permission of the database(schema).
        }
        Statement::ShowStatus(_stmt) => {}
        Statement::ShowSearchPath(_stmt) => {}
        Statement::DescribeTable(stmt) => {
            validate_param(stmt.name(), query_ctx)?;
        }
        Statement::Copy(sql::statements::copy::Copy::CopyTable(stmt)) => match stmt {
            CopyTable::To(copy_table_to) => validate_param(&copy_table_to.table_name, query_ctx)?,
            CopyTable::From(copy_table_from) => {
                validate_param(&copy_table_from.table_name, query_ctx)?
            }
        },
        Statement::Copy(sql::statements::copy::Copy::CopyDatabase(copy_database)) => {
            match copy_database {
                CopyDatabase::To(stmt) => validate_database(&stmt.database_name, query_ctx)?,
                CopyDatabase::From(stmt) => validate_database(&stmt.database_name, query_ctx)?,
            }
        }
        Statement::TruncateTable(stmt) => {
            validate_param(stmt.table_name(), query_ctx)?;
        }
        // cursor operations are always allowed once it's created
        Statement::FetchCursor(_) | Statement::CloseCursor(_) => {}
        // User can only kill process in their own catalog.
        Statement::Kill(_) => {}
        // SHOW PROCESSLIST
        Statement::ShowProcesslist(_) => {}
    }
    Ok(())
}

fn validate_param(name: &ObjectName, query_ctx: &QueryContextRef) -> Result<()> {
    let (catalog, schema, _) = table_idents_to_full_name(name, query_ctx)
        .map_err(BoxedError::new)
        .context(ExternalSnafu)?;

    validate_catalog_and_schema(&catalog, &schema, query_ctx)
        .map_err(BoxedError::new)
        .context(SqlExecInterceptedSnafu)
}

fn validate_catalog_scoped_object(
    name: &ObjectName,
    kind: &str,
    query_ctx: &QueryContextRef,
) -> Result<()> {
    let catalog = match &name.0[..] {
        [_object] => query_ctx.current_catalog().to_string(),
        [catalog, _object] => catalog.to_string_unquoted(),
        _ => {
            return InvalidSqlSnafu {
                err_msg: format!(
                    "expect {kind} name to be <catalog>.<{kind}_name> or <{kind}_name>, actual: {name}",
                ),
            }
            .fail();
        }
    };

    let schema = query_ctx.current_schema();

    validate_catalog_and_schema(&catalog, &schema, query_ctx)
        .map_err(BoxedError::new)
        .context(SqlExecInterceptedSnafu)
}

fn validate_database(name: &ObjectName, query_ctx: &QueryContextRef) -> Result<()> {
    let (catalog, schema) = match &name.0[..] {
        [schema] => (
            query_ctx.current_catalog().to_string(),
            schema.to_string_unquoted(),
        ),
        [catalog, schema] => (catalog.to_string_unquoted(), schema.to_string_unquoted()),
        _ => InvalidSqlSnafu {
            err_msg: format!(
                "expect database name to be <catalog>.<schema> or <schema>, actual: {name}",
            ),
        }
        .fail()?,
    };

    validate_catalog_and_schema(&catalog, &schema, query_ctx)
        .map_err(BoxedError::new)
        .context(SqlExecInterceptedSnafu)
}

fn is_readonly_plan(plan: &LogicalPlan) -> bool {
    !matches!(plan, LogicalPlan::Dml(_) | LogicalPlan::Ddl(_))
}

fn should_track_statement_process(stmt: &Statement) -> bool {
    stmt.is_readonly()
        || matches!(stmt, Statement::Insert(insert) if insert.has_non_values_query_source())
}

fn should_track_plan_process(stmt: Option<&Statement>, plan: &LogicalPlan) -> bool {
    is_readonly_plan(plan)
        || matches!(stmt, Some(Statement::Insert(insert)) if insert.has_non_values_query_source())
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::collections::HashMap;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use api::prom_store::remote::label_matcher::Type as PromMatcherType;
    use api::prom_store::remote::{
        Label, LabelMatcher, Query as RemoteQuery, ReadRequest, ReadResponse, Sample,
    };
    use api::v1::greptime_request::Request;
    use api::v1::meta::{ProcedureDetailResponse, ReconcileRequest, ReconcileResponse};
    use api::v1::query_request::Query;
    use auth::{
        DASHBOARD_DELETE, DASHBOARD_QUERY, DASHBOARD_SAVE, JAEGER_QUERY, PIPELINE_DELETE,
        PIPELINE_INSERT, PIPELINE_QUERY, PermissionAction, PermissionResp, UserInfo, UserInfoRef,
    };
    use catalog::process_manager::{ProcessManager, QueryStatement, SlowQueryTimer};
    use common_base::Plugins;
    use common_base::cancellation::CancellationHandle;
    use common_catalog::consts::DEFAULT_PRIVATE_SCHEMA_NAME;
    use common_error::ext::{BoxedError, ErrorExt, PlainError};
    use common_error::status_code::StatusCode;
    use common_event_recorder::{Event, EventRecorder, EventTypeFilter, EventTypeFilterRef};
    use common_frontend::slow_query_event::SlowQueryEvent;
    use common_meta::cache::LayeredCacheRegistryBuilder;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::procedure_executor::{ExecutorContext, ProcedureExecutor};
    use common_meta::rpc::ddl::{DdlTask, SubmitDdlTaskRequest, SubmitDdlTaskResponse};
    use common_meta::rpc::procedure::{
        MigrateRegionRequest, MigrateRegionResponse, ProcedureStateResponse,
    };
    use common_query::prelude::greptime_value;
    use common_query::{Output, OutputMeta};
    use common_recordbatch::{
        OrderOption, RecordBatch, RecordBatchStream, RecordBatches, SendableRecordBatchStream,
    };
    use common_telemetry::logging::SlowQueriesRecordType;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion_expr::dml::InsertOp;
    use datafusion_expr::{LogicalPlanBuilder, LogicalTableSource};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema as GtSchema, SchemaRef as GtSchemaRef};
    use datatypes::vectors::{
        Float64Vector, StringVector, TimestampMillisecondVector, TimestampNanosecondVector,
        VectorRef,
    };
    use log_query::LogQuery;
    use promql_parser::parser::EvalStmt;
    use prost::Message;
    use query::query_engine::options::QueryOptions;
    use servers::query_handler::{
        DashboardHandler, JaegerQueryHandler, LogQueryHandler, PipelineHandler, PipelineHandlerRef,
        PromStoreProtocolHandler,
    };
    use session::context::{Channel, ConnInfo, QueryContext, QueryContextBuilder};
    use snafu::{Location, Snafu};
    use sql::dialect::GreptimeDbDialect;
    use store_api::data_source::DataSource;
    use store_api::metric_engine_consts::{
        LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY,
    };
    use store_api::storage::ScanRequest;
    use strfmt::Format;
    use table::metadata::{
        FilterPushDownType, TableId, TableInfo, TableInfoBuilder, TableMetaBuilder, TableType,
    };
    use table::table_name::TableName;
    use table::test_util::{EmptyTable, MemTable};
    use table::{Table, TableRef};
    use tokio::sync::{mpsc, oneshot};
    use tower::ServiceExt;

    use crate::frontend::FrontendOptions;
    use crate::instance::builder::FrontendBuilder;
    use crate::instance::*;

    /// The id the `cpu` metric table of [`metric_instance`] is registered under.
    const CPU_TABLE_ID: TableId = 1024;

    fn parse_test_sql(sql: &str) -> Vec<Statement> {
        parse_stmt(sql, &GreptimeDbDialect {}).unwrap()
    }

    #[derive(Debug, Default)]
    struct RecordingSlowQueryEventRecorder {
        queries: std::sync::Mutex<Vec<String>>,
        payloads: std::sync::Mutex<Vec<serde_json::Value>>,
    }

    impl EventRecorder for RecordingSlowQueryEventRecorder {
        fn record(&self, event: Box<dyn Event>) {
            let event = event
                .as_any()
                .downcast_ref::<SlowQueryEvent>()
                .expect("expected a slow query event");
            self.queries.lock().unwrap().push(event.query.clone());
            self.payloads.lock().unwrap().push(event.payload.clone());
        }

        fn event_type_filter(&self) -> EventTypeFilterRef {
            Arc::new(EventTypeFilter::All)
        }

        fn close(&self) {}
    }

    #[test]
    fn test_validate_analyze_stream_statement_strictness() {
        for sql in [
            "select 1",
            "explain analyze select 1",
            "explain analyze verbose format text select 1",
            "explain analyze verbose format graphviz select 1",
            "TQL ANALYZE (0, 10, '5s') physical_metric",
            "TQL EXPLAIN VERBOSE (0, 10, '5s') physical_metric",
            "TQL ANALYZE VERBOSE FORMAT TEXT (0, 10, '5s') physical_metric",
        ] {
            let mut stmts = parse_test_sql(sql);
            assert!(
                validate_analyze_stream_statement(&mut stmts[0]).is_err(),
                "{sql}"
            );
        }

        for sql in [
            "explain analyze verbose select 1",
            "explain analyze verbose format json select 1",
            "TQL ANALYZE VERBOSE (0, 10, '5s') physical_metric",
            "TQL ANALYZE VERBOSE FORMAT JSON (0, 10, '5s') physical_metric",
        ] {
            let mut stmts = parse_test_sql(sql);
            assert!(
                validate_analyze_stream_statement(&mut stmts[0]).is_ok(),
                "{sql}"
            );
            match &stmts[0] {
                Statement::Explain(explain) => assert!(explain.format.is_none()),
                Statement::Tql(Tql::Analyze(analyze)) => assert!(analyze.format.is_none()),
                _ => unreachable!(),
            }
        }

        assert_eq!(
            parse_test_sql("explain analyze verbose select 1; select 2").len(),
            2
        );

        assert!(is_explain_analyze_verbose(
            &parse_test_sql("explain analyze verbose select 1")[0]
        ));
        assert!(is_explain_analyze_verbose(
            &parse_test_sql("TQL ANALYZE VERBOSE (0, 10, '5s') physical_metric")[0]
        ));
        for sql in [
            "select 1",
            "explain select 1",
            "explain analyze select 1",
            "explain verbose select 1",
            "TQL ANALYZE (0, 10, '5s') physical_metric",
            "TQL EXPLAIN VERBOSE (0, 10, '5s') physical_metric",
        ] {
            assert!(
                !is_explain_analyze_verbose(&parse_test_sql(sql)[0]),
                "{sql}"
            );
        }
    }

    #[derive(Debug, Snafu)]
    enum TestError {
        #[snafu(display("Failed to build test cache registry"))]
        BuildCacheRegistry {
            source: cache::error::Error,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Failed to build test table meta for table: {table_name}"))]
        BuildTableMeta {
            table_name: String,
            source: table::metadata::TableMetaBuilderError,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Failed to build test table info for table: {table_name}"))]
        BuildTableInfo {
            table_name: String,
            source: table::metadata::TableInfoBuilderError,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Failed to register test table: {table_name}"))]
        RegisterTable {
            table_name: String,
            source: catalog::error::Error,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Failed to build test frontend instance"))]
        BuildFrontend {
            source: crate::error::Error,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Expected exactly one output for SQL `{sql}`, got {actual}"))]
        UnexpectedOutputCount {
            sql: String,
            actual: usize,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Failed to execute SQL `{sql}`"))]
        ExecuteSql {
            sql: String,
            source: crate::error::Error,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Timed out waiting for insert-select start notification"))]
        InsertStartTimeout {
            source: tokio::time::error::Elapsed,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Insert-select start notification channel closed"))]
        InsertStartChannelClosed {
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Failed to release blocking insert-select interceptor"))]
        ReleaseBlockedInsert {
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Timed out waiting for insert-select source to be polled"))]
        SourcePollTimeout {
            source: tokio::time::error::Elapsed,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Insert-select source poll notification channel closed"))]
        SourcePollChannelClosed {
            source: oneshot::error::RecvError,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Timed out waiting for insert task to finish"))]
        InsertTaskTimeout {
            source: tokio::time::error::Elapsed,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Insert task panicked"))]
        InsertTaskPanic {
            source: tokio::task::JoinError,
            #[snafu(implicit)]
            location: Location,
        },

        #[snafu(display("Expected insert-select to be cancelled"))]
        InsertSelectNotCancelled {
            #[snafu(implicit)]
            location: Location,
        },
    }

    type TestResult<T> = std::result::Result<T, TestError>;

    fn parse_one_sql(sql: &str) -> Statement {
        parse_stmt(sql, &GreptimeDbDialect {}).unwrap().remove(0)
    }

    fn test_query_ctx(process_id: u32) -> QueryContextRef {
        Arc::new(
            QueryContextBuilder::default()
                .channel(Channel::Mysql)
                .conn_info(ConnInfo::new(None, Channel::Mysql))
                .process_id(process_id)
                .build(),
        )
    }

    #[derive(Debug)]
    struct AdminUserInfo;

    impl UserInfo for AdminUserInfo {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn username(&self) -> &str {
            "admin"
        }

        fn is_admin(&self) -> bool {
            true
        }
    }

    /// A checker that authorizes per table and counts the grants it was asked for, so a test can
    /// state that a path did (or did not) ask.
    #[derive(Default)]
    struct CountingPermissionChecker {
        table_target_checks: atomic::AtomicUsize,
    }

    impl CountingPermissionChecker {
        fn table_target_checks(&self) -> usize {
            self.table_target_checks.load(atomic::Ordering::Relaxed)
        }
    }

    impl PermissionChecker for CountingPermissionChecker {
        fn check_permission(
            &self,
            _user_info: UserInfoRef,
            _req: PermissionReq,
        ) -> auth::error::Result<PermissionResp> {
            Ok(PermissionResp::Allow)
        }

        fn check_permission_with_table_targets(
            &self,
            _user_info: UserInfoRef,
            _req: PermissionReq,
            _targets: PermissionTableTargets,
            _current_schema: Option<&str>,
        ) -> auth::error::Result<PermissionResp> {
            self.table_target_checks
                .fetch_add(1, atomic::Ordering::Relaxed);
            Ok(PermissionResp::Allow)
        }

        fn uses_table_targets(&self) -> bool {
            true
        }
    }

    struct RejectUnresolvedPermissionChecker;

    impl PermissionChecker for RejectUnresolvedPermissionChecker {
        fn check_permission(
            &self,
            _user_info: UserInfoRef,
            _req: PermissionReq,
        ) -> auth::error::Result<PermissionResp> {
            Ok(PermissionResp::Allow)
        }

        fn check_permission_with_table_targets(
            &self,
            _user_info: UserInfoRef,
            _req: PermissionReq,
            targets: PermissionTableTargets,
            _current_schema: Option<&str>,
        ) -> auth::error::Result<PermissionResp> {
            let reject = match targets {
                PermissionTableTargets::Unresolved => true,
                PermissionTableTargets::Resolved(targets) => targets
                    .iter()
                    .any(|target| target.table == "denied" || target.is_physical_metric_table),
            };
            Ok(if reject {
                PermissionResp::Reject
            } else {
                PermissionResp::Allow
            })
        }
    }

    struct RejectCombinedTargets(&'static [&'static str]);

    impl PermissionChecker for RejectCombinedTargets {
        fn check_permission(
            &self,
            _: UserInfoRef,
            _: PermissionReq,
        ) -> auth::error::Result<PermissionResp> {
            Ok(PermissionResp::Allow)
        }

        fn check_permission_with_table_targets(
            &self,
            _: UserInfoRef,
            _: PermissionReq,
            targets: PermissionTableTargets,
            _: Option<&str>,
        ) -> auth::error::Result<PermissionResp> {
            let has = |table: &str| match &targets {
                PermissionTableTargets::Unresolved => true,
                PermissionTableTargets::Resolved(targets) => {
                    targets.iter().any(|target| target.table == table)
                }
            };
            Ok(if self.0.iter().all(|table| has(table)) {
                PermissionResp::Reject
            } else {
                PermissionResp::Allow
            })
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct CheckedAction {
        action: PermissionAction,
        targets: Option<PermissionTableTargets>,
        catalog: Option<String>,
        resource_name: Option<String>,
    }

    #[derive(Default)]
    struct RejectEndpointPermissionChecker {
        checks: std::sync::Mutex<Vec<CheckedAction>>,
    }

    impl RejectEndpointPermissionChecker {
        fn reject(
            &self,
            action: PermissionAction,
            targets: Option<PermissionTableTargets>,
            catalog: Option<&str>,
            resource_name: Option<&str>,
        ) -> PermissionResp {
            self.checks.lock().unwrap().push(CheckedAction {
                action,
                targets,
                catalog: catalog.map(str::to_owned),
                resource_name: resource_name.map(str::to_owned),
            });
            PermissionResp::Reject
        }

        fn take_check(&self) -> CheckedAction {
            let mut checks = self.checks.lock().unwrap();
            assert_eq!(1, checks.len());
            checks.pop().unwrap()
        }
    }

    impl PermissionChecker for RejectEndpointPermissionChecker {
        fn check_permission(
            &self,
            _user_info: UserInfoRef,
            req: PermissionReq,
        ) -> auth::error::Result<PermissionResp> {
            Ok(match req {
                PermissionReq::Action(action) => self.reject(action, None, None, None),
                PermissionReq::Pipeline {
                    catalog,
                    action,
                    name,
                }
                | PermissionReq::Dashboard {
                    catalog,
                    action,
                    name,
                } => self.reject(action, None, Some(catalog), name),
                _ => PermissionResp::Allow,
            })
        }

        fn check_permission_with_table_targets(
            &self,
            _user_info: UserInfoRef,
            req: PermissionReq,
            targets: PermissionTableTargets,
            _current_schema: Option<&str>,
        ) -> auth::error::Result<PermissionResp> {
            Ok(match req {
                PermissionReq::Action(action) => self.reject(action, Some(targets), None, None),
                PermissionReq::Pipeline {
                    catalog,
                    action,
                    name,
                }
                | PermissionReq::Dashboard {
                    catalog,
                    action,
                    name,
                } => self.reject(action, Some(targets), Some(catalog), name),
                _ => PermissionResp::Allow,
            })
        }
    }

    struct WriteOnlyPermissionChecker;

    impl PermissionChecker for WriteOnlyPermissionChecker {
        fn check_permission(
            &self,
            _user_info: UserInfoRef,
            req: PermissionReq,
        ) -> auth::error::Result<PermissionResp> {
            Ok(if req.is_readonly() {
                PermissionResp::Reject
            } else {
                PermissionResp::Allow
            })
        }

        fn check_permission_with_table_targets(
            &self,
            user_info: UserInfoRef,
            req: PermissionReq,
            _targets: PermissionTableTargets,
            _current_schema: Option<&str>,
        ) -> auth::error::Result<PermissionResp> {
            self.check_permission(user_info, req)
        }
    }

    #[derive(Default)]
    struct TargetIndependentPermissionChecker {
        checks: atomic::AtomicUsize,
    }

    impl PermissionChecker for TargetIndependentPermissionChecker {
        fn check_permission(
            &self,
            _user_info: UserInfoRef,
            _req: PermissionReq,
        ) -> auth::error::Result<PermissionResp> {
            self.checks.fetch_add(1, atomic::Ordering::Relaxed);
            Ok(PermissionResp::Allow)
        }

        fn uses_table_targets(&self) -> bool {
            false
        }

        fn check_permission_with_table_targets(
            &self,
            user_info: UserInfoRef,
            req: PermissionReq,
            _targets: PermissionTableTargets,
            _current_schema: Option<&str>,
        ) -> auth::error::Result<PermissionResp> {
            self.check_permission(user_info, req)
        }
    }

    struct BlockingInsertSelectInterceptor {
        started_tx: mpsc::UnboundedSender<()>,
        finish_rx: std::sync::Mutex<Option<oneshot::Receiver<()>>>,
    }

    impl BlockingInsertSelectInterceptor {
        fn new(started_tx: mpsc::UnboundedSender<()>, finish_rx: oneshot::Receiver<()>) -> Self {
            Self {
                started_tx,
                finish_rx: std::sync::Mutex::new(Some(finish_rx)),
            }
        }
    }

    impl SqlQueryInterceptor for BlockingInsertSelectInterceptor {
        type Error = Error;

        fn pre_execute(
            &self,
            statement: Option<&Statement>,
            _plan: Option<&LogicalPlan>,
            _query_ctx: QueryContextRef,
        ) -> Result<()> {
            let Some(Statement::Insert(insert)) = statement else {
                return Ok(());
            };
            if !insert.has_non_values_query_source() {
                return Ok(());
            }

            let finish_rx = self.finish_rx.lock().unwrap().take().unwrap();
            let _ = self.started_tx.send(());
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current()
                    .block_on(finish_rx)
                    .unwrap();
            });
            Ok(())
        }
    }

    struct PendingRecordBatchStream {
        schema: GtSchemaRef,
        polled_tx: Option<oneshot::Sender<()>>,
        _finish_tx: oneshot::Sender<()>,
        finish_rx: Pin<Box<oneshot::Receiver<()>>>,
    }

    impl RecordBatchStream for PendingRecordBatchStream {
        fn schema(&self) -> GtSchemaRef {
            self.schema.clone()
        }

        fn output_ordering(&self) -> Option<&[OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<common_recordbatch::adapter::RecordBatchMetrics> {
            None
        }
    }

    impl Stream for PendingRecordBatchStream {
        type Item = common_recordbatch::error::Result<RecordBatch>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if let Some(polled_tx) = self.polled_tx.take() {
                let _ = polled_tx.send(());
            }

            match self.finish_rx.as_mut().poll(cx) {
                Poll::Ready(_) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    impl Unpin for PendingRecordBatchStream {}

    #[test]
    fn test_record_explain_analyze_timeout_uses_empty_metrics_without_plan() {
        let event_recorder = Arc::new(RecordingSlowQueryEventRecorder::default());
        let timer = SlowQueryTimer::new(
            QueryStatement::Plan("EXPLAIN ANALYZE VERBOSE SELECT 1".to_string()),
            "public".to_string(),
            Duration::from_secs(3600),
            0.0,
            SlowQueriesRecordType::SystemTable,
            event_recorder.clone(),
        );
        let timeout_recorder = timer.recorder();

        record_explain_analyze_timeout(Some(&timeout_recorder), None);
        drop(timer);

        let payloads = event_recorder.payloads.lock().unwrap();
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0]["timed_out"], true);
        assert_eq!(payloads[0]["metrics"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn test_attach_timeout_records_explain_analyze_metrics() {
        let event_recorder = Arc::new(RecordingSlowQueryEventRecorder::default());
        let timer = SlowQueryTimer::new(
            QueryStatement::Plan("EXPLAIN ANALYZE VERBOSE SELECT 1".to_string()),
            "public".to_string(),
            Duration::from_secs(3600),
            0.0,
            SlowQueriesRecordType::SystemTable,
            event_recorder.clone(),
        );
        let timeout_recorder = timer.recorder();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        let (finish_tx, finish_rx) = oneshot::channel();
        let stream = PendingRecordBatchStream {
            schema: Arc::new(GtSchema::new(vec![])),
            polled_tx: None,
            _finish_tx: finish_tx,
            finish_rx: Box::pin(finish_rx),
        };
        let output = Output::new(
            OutputData::Stream(Box::pin(stream)),
            OutputMeta::new_with_plan(plan),
        );
        let output =
            attach_timeout(output, Duration::from_millis(10), Some(timeout_recorder)).unwrap();
        let OutputData::Stream(mut stream) = output.data else {
            unreachable!();
        };

        let err = stream.next().await.unwrap().unwrap_err();
        assert_eq!(err.to_string(), "Stream timeout");
        drop(stream);
        drop(timer);

        let payloads = event_recorder.payloads.lock().unwrap();
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0]["timed_out"], true);
        assert!(
            payloads[0]["metrics"]
                .as_array()
                .is_some_and(|metrics| !metrics.is_empty())
        );
    }

    struct PendingDataSource {
        schema: GtSchemaRef,
        polled_tx: std::sync::Mutex<Option<oneshot::Sender<()>>>,
    }

    impl DataSource for PendingDataSource {
        fn get_stream(
            &self,
            _request: ScanRequest,
        ) -> std::result::Result<SendableRecordBatchStream, BoxedError> {
            let (finish_tx, finish_rx) = oneshot::channel();
            let mut polled_tx = self.polled_tx.lock().map_err(|_| {
                BoxedError::new(PlainError::new(
                    "pending data source lock poisoned".to_string(),
                    StatusCode::Unexpected,
                ))
            })?;
            Ok(Box::pin(PendingRecordBatchStream {
                schema: self.schema.clone(),
                polled_tx: polled_tx.take(),
                _finish_tx: finish_tx,
                finish_rx: Box::pin(finish_rx),
            }))
        }
    }

    struct NoopProcedureExecutor;

    #[async_trait::async_trait]
    impl ProcedureExecutor for NoopProcedureExecutor {
        async fn submit_ddl_task(
            &self,
            _ctx: ExecutorContext,
            _request: SubmitDdlTaskRequest,
        ) -> common_meta::error::Result<SubmitDdlTaskResponse> {
            common_meta::error::UnsupportedSnafu {
                operation: "submit_ddl_task",
            }
            .fail()
        }

        async fn migrate_region(
            &self,
            _ctx: &ExecutorContext,
            _request: MigrateRegionRequest,
        ) -> common_meta::error::Result<MigrateRegionResponse> {
            common_meta::error::UnsupportedSnafu {
                operation: "migrate_region",
            }
            .fail()
        }

        async fn reconcile(
            &self,
            _ctx: &ExecutorContext,
            _request: ReconcileRequest,
        ) -> common_meta::error::Result<ReconcileResponse> {
            common_meta::error::UnsupportedSnafu {
                operation: "reconcile",
            }
            .fail()
        }

        async fn query_procedure_state(
            &self,
            _ctx: &ExecutorContext,
            _pid: &str,
        ) -> common_meta::error::Result<ProcedureStateResponse> {
            common_meta::error::UnsupportedSnafu {
                operation: "query_procedure_state",
            }
            .fail()
        }

        async fn list_procedures(
            &self,
            _ctx: &ExecutorContext,
        ) -> common_meta::error::Result<ProcedureDetailResponse> {
            common_meta::error::UnsupportedSnafu {
                operation: "list_procedures",
            }
            .fail()
        }
    }

    /// A test [`ProcedureExecutor`] that completes create/drop DDL tasks against the
    /// in-memory catalog, mimicking what the meta DDL procedures do in production.
    /// This allows happy-path DDL requests (create/drop table/view) to be exercised
    /// end to end through the gRPC ingress.
    struct MockProcedureExecutor {
        catalog_manager: Arc<catalog::memory::MemoryCatalogManager>,
        next_table_id: std::sync::atomic::AtomicU32,
        submitted: std::sync::Mutex<Vec<DdlTask>>,
    }

    impl MockProcedureExecutor {
        fn new(catalog_manager: Arc<catalog::memory::MemoryCatalogManager>) -> Self {
            Self {
                catalog_manager,
                next_table_id: std::sync::atomic::AtomicU32::new(1026),
                submitted: std::sync::Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl ProcedureExecutor for MockProcedureExecutor {
        async fn submit_ddl_task(
            &self,
            _ctx: ExecutorContext,
            request: SubmitDdlTaskRequest,
        ) -> common_meta::error::Result<SubmitDdlTaskResponse> {
            self.submitted.lock().unwrap().push(request.task.clone());
            match request.task {
                DdlTask::CreateTable(task) => {
                    let table_id = self
                        .next_table_id
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let mut table_info = task.table_info;
                    table_info.ident.table_id = table_id;
                    self.catalog_manager
                        .register_table_sync(catalog::RegisterTableRequest {
                            catalog: table_info.catalog_name.clone(),
                            schema: table_info.schema_name.clone(),
                            table_name: table_info.name.clone(),
                            table_id,
                            table: table::dist_table::DistTable::table(Arc::new(table_info)),
                        })
                        .map_err(BoxedError::new)
                        .context(common_meta::error::ExternalSnafu)?;
                    Ok(SubmitDdlTaskResponse {
                        key: Vec::new(),
                        table_ids: vec![table_id],
                    })
                }
                DdlTask::CreateView(task) => {
                    let view_id = self
                        .next_table_id
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let mut view_info = task.view_info;
                    view_info.ident.table_id = view_id;
                    self.catalog_manager
                        .register_table_sync(catalog::RegisterTableRequest {
                            catalog: task.create_view.catalog_name.clone(),
                            schema: task.create_view.schema_name.clone(),
                            table_name: task.create_view.view_name.clone(),
                            table_id: view_id,
                            table: table::dist_table::DistTable::table(Arc::new(view_info)),
                        })
                        .map_err(BoxedError::new)
                        .context(common_meta::error::ExternalSnafu)?;
                    Ok(SubmitDdlTaskResponse {
                        key: Vec::new(),
                        table_ids: vec![view_id],
                    })
                }
                DdlTask::DropView(task) => {
                    self.catalog_manager
                        .deregister_table_sync(catalog::DeregisterTableRequest {
                            catalog: task.catalog.clone(),
                            schema: task.schema.clone(),
                            table_name: task.view.clone(),
                        })
                        .map_err(BoxedError::new)
                        .context(common_meta::error::ExternalSnafu)?;
                    Ok(SubmitDdlTaskResponse::default())
                }
                DdlTask::CreateFlow(_) => Ok(SubmitDdlTaskResponse::default()),
                other => common_meta::error::UnsupportedSnafu {
                    operation: format!("mock submit_ddl_task: {other:?}"),
                }
                .fail(),
            }
        }

        async fn migrate_region(
            &self,
            _ctx: &ExecutorContext,
            _request: MigrateRegionRequest,
        ) -> common_meta::error::Result<MigrateRegionResponse> {
            common_meta::error::UnsupportedSnafu {
                operation: "migrate_region",
            }
            .fail()
        }

        async fn reconcile(
            &self,
            _ctx: &ExecutorContext,
            _request: ReconcileRequest,
        ) -> common_meta::error::Result<ReconcileResponse> {
            common_meta::error::UnsupportedSnafu {
                operation: "reconcile",
            }
            .fail()
        }

        async fn query_procedure_state(
            &self,
            _ctx: &ExecutorContext,
            _pid: &str,
        ) -> common_meta::error::Result<ProcedureStateResponse> {
            common_meta::error::UnsupportedSnafu {
                operation: "query_procedure_state",
            }
            .fail()
        }

        async fn list_procedures(
            &self,
            _ctx: &ExecutorContext,
        ) -> common_meta::error::Result<ProcedureDetailResponse> {
            common_meta::error::UnsupportedSnafu {
                operation: "list_procedures",
            }
            .fail()
        }
    }

    fn test_cache_registry(
        kv_backend: common_meta::kv_backend::KvBackendRef,
    ) -> TestResult<common_meta::cache::LayeredCacheRegistryRef> {
        Ok(Arc::new(
            cache::with_default_composite_cache_registry(
                LayeredCacheRegistryBuilder::default()
                    .add_cache_registry(cache::build_fundamental_cache_registry(kv_backend)),
            )
            .context(BuildCacheRegistrySnafu)?
            .build(),
        ))
    }

    fn test_table_info(table_id: u32, table_name: &str) -> TestResult<TableInfo> {
        let schema = Arc::new(GtSchema::new(vec![
            ColumnSchema::new("id", ConcreteDataType::int32_datatype(), false),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        ]));
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![0])
            .value_indices(vec![1])
            .next_column_id(1024)
            .build()
            .with_context(|_| BuildTableMetaSnafu {
                table_name: table_name.to_string(),
            })?;

        TableInfoBuilder::new(table_name, table_meta)
            .table_id(table_id)
            .build()
            .with_context(|_| BuildTableInfoSnafu {
                table_name: table_name.to_string(),
            })
    }

    fn test_table(table_id: u32, table_name: &str) -> TestResult<table::TableRef> {
        let table_info = test_table_info(table_id, table_name)?;
        Ok(EmptyTable::from_table_info(&table_info))
    }

    #[tokio::test]
    async fn test_bulk_insert_releases_memory_quota_before_response_is_consumed() {
        use common_grpc::flight::{FlightEncoder, FlightMessage};
        use servers::query_handler::grpc::GrpcQueryHandler;
        use servers_api::grpc::flight::PutRecordBatchRequestStream;
        use servers_api::request_memory_limiter::ServerMemoryLimiter;

        let table_info = test_table_info(1024, "bulk").unwrap();
        let catalog = catalog::memory::MemoryCatalogManager::new_with_table(
            test_table(1024, "bulk").unwrap(),
        );
        let kv = Arc::new(MemoryKvBackend::new());
        let instance = FrontendBuilder::new(
            FrontendOptions::default(),
            kv.clone(),
            test_cache_registry(kv).unwrap(),
            catalog,
            Arc::new(client::client_manager::NodeClients::default()),
            Arc::new(NoopProcedureExecutor),
            Arc::new(ProcessManager::new("bulk-memory".into(), None)),
        )
        .try_build()
        .await
        .unwrap();

        let schema = table_info.meta.schema.arrow_schema().clone();
        let mut schema_data = FlightEncoder::default().encode_schema(&schema);
        schema_data.flight_descriptor = Some(arrow_flight::FlightDescriptor::new_path(vec![
            "bulk".to_string(),
        ]));
        // An empty batch completes without a datanode, but its flight data still takes quota.
        let batch = datafusion::arrow::record_batch::RecordBatch::new_empty(schema);
        let mut flight_data = vec![schema_data];
        flight_data.extend(FlightEncoder::default().encode(FlightMessage::RecordBatch(batch)));

        let limiter = ServerMemoryLimiter::new(1 << 20, Default::default());
        let requests = PutRecordBatchRequestStream::new(
            futures::stream::iter(flight_data.into_iter().map(Ok)),
            "greptime".to_string(),
            "public".to_string(),
            Some(limiter.clone()),
        )
        .await
        .unwrap();
        let mut responses = instance.handle_put_record_batch_stream(requests, QueryContext::arc());
        responses.next().await.unwrap().unwrap();

        // The stream is not polled again until the client reads this response.
        assert_eq!(limiter.used_bytes(), 0);
    }

    fn test_physical_table(table_id: u32, table_name: &str) -> TestResult<table::TableRef> {
        let mut table_info = test_table_info(table_id, table_name)?;
        table_info
            .meta
            .options
            .extra_options
            .insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new());
        Ok(EmptyTable::from_table_info(&table_info))
    }

    fn test_logical_table(table_id: u32, table_name: &str) -> TestResult<table::TableRef> {
        let mut table_info = test_table_info(table_id, table_name)?;
        table_info.meta.engine = METRIC_ENGINE_NAME.to_string();
        table_info.meta.options.extra_options.insert(
            LOGICAL_TABLE_METADATA_KEY.to_string(),
            "physical_metric".to_string(),
        );
        Ok(EmptyTable::from_table_info(&table_info))
    }

    /// A metric table of one series whose rows are exactly `rows`.
    ///
    /// A PromQL range query reads a table through its time index and its value
    /// columns, which a table's metadata names, so the fixture states both: the
    /// `ts` column is the time index and `cpu` is the single value column. Every
    /// scan sees the same rows, which is what makes a cached answer and an executed
    /// one comparable.
    fn test_metric_table_with_rows(rows: Vec<(i64, f64)>) -> TableRef {
        let schema = Arc::new(GtSchema::new(vec![
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("cpu", ConcreteDataType::float64_datatype(), false),
        ]));
        let (timestamps, values): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
        let recordbatch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(timestamps)) as VectorRef,
                Arc::new(Float64Vector::from_vec(values)) as VectorRef,
            ],
        )
        .unwrap();
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            // No tag columns: the fixture is one series.
            .primary_key_indices(vec![])
            .value_indices(vec![1])
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::new("cpu", table_meta)
            .table_id(1024)
            .catalog_name("greptime")
            .schema_name("public")
            .build()
            .unwrap();
        Arc::new(Table::new(
            Arc::new(table_info),
            FilterPushDownType::Unsupported,
            Arc::new(StaticRowsDataSource { recordbatch }),
        ))
    }

    /// A data source that answers every scan with the same rows.
    struct StaticRowsDataSource {
        recordbatch: RecordBatch,
    }

    impl StaticRowsDataSource {
        /// The fixture has no storage error of its own, so a failure to lay its one
        /// batch out is reported as the test bug it is.
        fn boxed(error: impl std::fmt::Display) -> BoxedError {
            BoxedError::new(PlainError::new(error.to_string(), StatusCode::Unexpected))
        }
    }

    impl DataSource for StaticRowsDataSource {
        fn get_stream(
            &self,
            request: ScanRequest,
        ) -> std::result::Result<SendableRecordBatchStream, BoxedError> {
            let projected = match request.projection.as_deref() {
                Some(indices) => self
                    .recordbatch
                    .df_record_batch()
                    .project(indices)
                    .map_err(Self::boxed)?,
                None => self.recordbatch.df_record_batch().clone(),
            };
            let schema = Arc::new(GtSchema::try_from(projected.schema()).map_err(Self::boxed)?);
            let recordbatch = RecordBatch::from_df_record_batch(schema.clone(), projected);
            Ok(RecordBatches::try_new(schema, vec![recordbatch])
                .map_err(Self::boxed)?
                .as_stream())
        }
    }

    /// Runs one PromQL request and returns the rows it answered with, in order.
    async fn promql_rows(
        instance: &Instance,
        query: &PromQuery,
        ctx: QueryContextRef,
    ) -> TestResult<RecordBatches> {
        let output = PrometheusHandler::do_query(instance, query, ctx)
            .await
            .with_context(|_| ExecutePromqlSnafu {
                query: query.query.clone(),
            })
            .with_context(|_| ExecuteSqlSnafu {
                sql: query.query.clone(),
            })?;
        match output.data {
            OutputData::RecordBatches(rows) => Ok(rows),
            OutputData::Stream(stream) => RecordBatches::try_collect(stream)
                .await
                .context(CollectRecordbatchSnafu)
                .with_context(|_| ExecuteSqlSnafu {
                    sql: query.query.clone(),
                }),
            OutputData::AffectedRows(_) => unreachable!("a PromQL query returns rows"),
        }
    }

    /// The rows of a result, in order, as one printed table.
    ///
    /// The spans of a cached request read into several batches while a request that
    /// executed its whole plan reads into one, so comparing batch by batch would
    /// compare layouts rather than rows; one table prints the rows either way.
    fn printed(rows: &RecordBatches) -> String {
        rows.pretty_print().unwrap()
    }

    /// How many rows a result holds.
    ///
    /// A test that compares two answers states with it that the answer they agree on is
    /// not empty, which two empty answers would satisfy vacuously.
    fn row_count(rows: &RecordBatches) -> usize {
        rows.iter().map(|batch| batch.num_rows()).sum()
    }

    /// A range cache with no tail, so every point of a historical statement is cacheable
    /// in a test that runs at wall-clock time, and an hour-long ttl that outlives the test.
    fn test_promql_rollup_cache() -> Arc<crate::promql_query_cache::PromqlRollupCache> {
        let config = crate::promql_query_cache::PromqlRollupCacheConfig::new(
            1 << 20,
            Duration::ZERO,
            Duration::from_secs(3_600),
        )
        .unwrap();
        Arc::new(crate::promql_query_cache::PromqlRollupCache::new(config))
    }

    /// One-minute steps from 10:00, with a gap between minutes 12 and 19: a
    /// lookback of one minute leaves the points inside the gap without a sample.
    fn metric_rows() -> Vec<(i64, f64)> {
        const HEAD_MS: i64 = 36_000_000;
        (0..60i64)
            .filter(|minute| !(13..19).contains(minute))
            .map(|minute| (HEAD_MS + minute * 60_000, minute as f64))
            .collect()
    }

    /// The range query `expr` asks for: 10:00 to 10:59, one-minute steps, a
    /// one-minute lookback.
    fn metric_range_query(expr: &str) -> PromQuery {
        PromQuery {
            query: expr.to_string(),
            start: "36000".to_string(),
            end: "39540".to_string(),
            step: "60".to_string(),
            lookback: "60".to_string(),
            alias: None,
        }
    }

    /// An instance over [`test_metric_table_with_rows`], with `cache` installed
    /// when one is given.
    async fn metric_instance(
        promql_rollup_cache: Option<Arc<crate::promql_query_cache::PromqlRollupCache>>,
    ) -> TestResult<Instance> {
        let catalog_manager = catalog::memory::MemoryCatalogManager::new_with_table(
            test_metric_table_with_rows(metric_rows()),
        );
        test_instance_with_catalog_manager_and_cache(
            catalog_manager,
            test_table(1025, "target")?,
            Plugins::default(),
            None,
            Arc::new(NoopProcedureExecutor),
            promql_rollup_cache,
        )
        .await
    }

    #[test]
    fn range_query_identity_uses_all_source_pairs_across_sliding_windows() {
        let mut query = metric_range_query("sum(rate(cpu[5m]))");
        let stmt = EvalStmt {
            expr: promql_parser::parser::parse(&query.query).unwrap(),
            start: std::time::UNIX_EPOCH + Duration::from_secs(36_000),
            end: std::time::UNIX_EPOCH + Duration::from_secs(37_740),
            interval: Duration::from_secs(60),
            lookback_delta: Duration::from_secs(60),
        };
        let context = test_query_ctx(1);
        let plan = LogicalPlanBuilder::empty(false).build().unwrap();
        let sources = vec![
            ("cpu".to_string(), CPU_TABLE_ID),
            ("memory".to_string(), CPU_TABLE_ID + 1),
        ];
        let first =
            Instance::range_query_identity(&query, &stmt, None, &plan, &context, sources.clone())
                .expect("every source table pair is part of the identity");
        assert_eq!(first.source_tables, sources);

        query.start = "36300".to_string();
        query.end = "38040".to_string();
        let mut sliding = stmt.clone();
        sliding.start += Duration::from_secs(300);
        sliding.end += Duration::from_secs(300);
        let second = Instance::range_query_identity(
            &query,
            &sliding,
            None,
            &plan,
            &context,
            sources.clone(),
        )
        .expect("the sliding expression names the same sources");
        assert_eq!(first, second);
    }

    #[tokio::test]
    async fn rollup_sources_resolve_and_bypass_unknown_ones() -> TestResult<()> {
        let instance = metric_instance(None).await?;
        let context = test_query_ctx(1);
        let stmt = |text: &str| EvalStmt {
            expr: promql_parser::parser::parse(text).unwrap(),
            start: std::time::UNIX_EPOCH,
            end: std::time::UNIX_EPOCH + Duration::from_secs(300),
            interval: Duration::from_secs(60),
            lookback_delta: Duration::from_secs(60),
        };

        assert_eq!(
            Some(vec![
                ("cpu".to_string(), CPU_TABLE_ID),
                ("target".to_string(), 1025),
            ]),
            instance
                .promql_rollup_source_tables(&stmt("cpu + target"), &context)
                .await,
            "every source resolves in sorted order"
        );
        for text in ["cpu + memory", "cpu offset 1m", "{host=\"a\"}", "1"] {
            assert!(
                instance
                    .promql_rollup_source_tables(&stmt(text), &context)
                    .await
                    .is_none(),
                "{text}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn promql_rollup_cache_is_disabled_by_default() -> TestResult<()> {
        let instance = metric_instance(None).await?;

        assert!(instance.promql_rollup_cache().is_none());

        Ok(())
    }

    /// Runs the cached range path of `instance` the way a Prometheus range request
    /// reaches it: the statement is planned exactly as the original path plans it, and
    /// that plan is what the cache is consulted with.
    ///
    /// Answers the rows the cache served, or `None` when it declined and the original
    /// plan has to run. The ordering flag is the one the HTTP and gRPC Prometheus
    /// handlers mark: a request that demands execution order keeps its own plan.
    async fn run_cached_range(
        instance: &Instance,
        query: &PromQuery,
        ctx: QueryContextRef,
        requires_output_ordering: bool,
    ) -> TestResult<Option<RecordBatches>> {
        let parsed = ParsedPromQuery::parse(query.clone(), &ctx)
            .expect("the test query is a parsable PromQL statement");
        let (query, statement) = parsed.into_parts();
        let query::parser::QueryStatement::Promql(eval_stmt, alias) = &statement else {
            unreachable!("a PromQL query parses into a PromQL statement");
        };
        let plan = instance
            .statement_executor()
            .plan(&statement, ctx.clone())
            .await
            .expect("the test statement plans");
        instance
            .cached_range_output(
                &query,
                eval_stmt,
                alias.clone(),
                requires_output_ordering,
                &plan,
                &ctx,
                Arc::new(CancellationHandle::default()),
            )
            .await
            .context(ExecutePromqlSnafu {
                query: query.query.clone(),
            })
            .with_context(|_| ExecuteSqlSnafu {
                sql: query.query.clone(),
            })
    }

    /// [`run_cached_range`] on a request the cache must serve.
    async fn cached_rows(instance: &Instance, query: &PromQuery) -> TestResult<RecordBatches> {
        Ok(run_cached_range(instance, query, test_query_ctx(1), false)
            .await?
            .expect("the cache served the request"))
    }

    #[tokio::test]
    async fn a_range_query_fills_the_cache_and_the_next_one_is_served() -> TestResult<()> {
        let cached = metric_instance(Some(test_promql_rollup_cache())).await?;
        let cache = cached.promql_rollup_cache().unwrap().clone();
        let plain = metric_instance(None).await?;
        // A `rate` rather than a bare selector, which bypasses the cache before it is
        // ever consulted.
        let query = metric_range_query("rate(cpu[5m])");

        let cold = cached_rows(&cached, &query).await?;
        assert_eq!(
            1,
            cache.entry_count(),
            "the one span the request reads is what it stores"
        );
        assert_eq!(0, cache.hit_count(), "the first request served nothing");
        let warm = cached_rows(&cached, &query).await?;
        let uncached = promql_rows(&plain, &query, test_query_ctx(3)).await?;

        // The gap is in the answer: the points inside it have no pair of samples the
        // `rate` can fold, so the range query holds fewer rows than the sixty grid
        // points it evaluates, and more than none.
        let rows = row_count(&cold);
        assert!(
            rows > 0 && rows < 60,
            "the gap leaves points unanswered: {rows}"
        );
        assert_eq!(printed(&uncached), printed(&cold));
        assert_eq!(printed(&uncached), printed(&warm));
        assert_eq!(1, cache.hit_count(), "the warm request was served the span");
        Ok(())
    }

    #[tokio::test]
    async fn a_killed_request_drops_its_pending_source_lookup_and_fills_nothing() -> TestResult<()>
    {
        let cache = test_promql_rollup_cache();
        // The cache resolves the request's source tables through the catalog before it plans
        // or executes any window, so a lookup that never answers is where a `KILL` has to
        // reach the request.
        let gated = Arc::new(CountingCatalogManager::new(
            catalog::memory::MemoryCatalogManager::new_with_table(test_metric_table_with_rows(
                metric_rows(),
            )),
        ));
        let instance = test_instance_with_counting_catalog_and_cache(
            gated.clone(),
            Plugins::default(),
            Some(cache.clone()),
        )
        .await?;
        // Armed once the instance is built, so only the request's own lookup is held.
        gated.hold_table_id();

        let process_id = 7;
        // A `rate` rather than a bare selector, and unordered, so the request reaches the
        // cache instead of bypassing it earlier; one source table keeps the lookup single.
        let query = metric_range_query("rate(cpu[5m])");
        let parsed = ParsedPromQuery::parse(query, &test_query_ctx(process_id))
            .expect("the test query parses")
            .with_unordered_output();
        // The ticket is registered before the lookup, under the context's process id, so
        // killing that id reaches this request's handle.
        let kill = async {
            gated.table_id_entered.notified().await;
            let killed = instance
                .process_manager()
                .kill_local_process("greptime".to_string(), process_id)
                .await
                .expect("the process list is local");
            assert!(
                killed,
                "the request is registered while its source lookup is pending"
            );
        };

        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                PrometheusHandler::do_query_parsed(&instance, parsed, test_query_ctx(process_id)),
                kill,
            )
        })
        .await
        .expect("a killed request returns instead of staying at its lookup");

        let error = result.expect_err("a killed request is not an answer");
        assert!(
            matches!(error, server_error::Error::Cancelled { .. }),
            "the killed request reports the kill: {error}"
        );
        assert_eq!(
            1,
            gated.table_id_calls(),
            "the request was held at the lookup of its one source table"
        );
        assert_eq!(0, cache.entry_count(), "the killed request stored nothing");
        assert_eq!(0, cache.hit_count(), "the killed request served nothing");
        Ok(())
    }

    #[tokio::test]
    async fn every_bypass_reason_keeps_the_original_plan() -> TestResult<()> {
        let cached = metric_instance(Some(test_promql_rollup_cache())).await?;
        let cache = cached.promql_rollup_cache().unwrap().clone();
        let plain = metric_instance(None).await?;
        let cacheable = metric_range_query("rate(cpu[5m])");

        // One row per reason a range request keeps its own plan. `nocache` is the client's
        // request and the rest are what the request carries, so each row states the flag
        // and the context it needs and nothing else.
        let nocache = QueryContextBuilder::default()
            .set_extension(
                session::hints::PROMQL_ROLLUP_CACHE_NOCACHE.to_string(),
                "true".to_string(),
            )
            .build();
        let mut instant = cacheable.clone();
        instant.start = "36300".to_string();
        instant.end = instant.start.clone();
        let snapshot = QueryContext::with_db_name(None);
        snapshot.set_snapshot(1, 42);
        let sst_bounded = QueryContextBuilder::default()
            .sst_min_sequences(Arc::new(std::sync::RwLock::new(HashMap::from([(1, 90)]))))
            .build();
        let flow = QueryContextBuilder::default()
            .set_extension("flow.incremental_start".to_string(), "1".to_string())
            .build();

        for (reason, query, ctx, ordering) in [
            ("nocache", &cacheable, Arc::new(nocache), false),
            ("instant query", &instant, test_query_ctx(1), false),
            ("output ordering", &cacheable, test_query_ctx(1), true),
            ("snapshot", &cacheable, Arc::new(snapshot), false),
            ("SST bound", &cacheable, Arc::new(sst_bounded), false),
            ("flow bound", &cacheable, Arc::new(flow), false),
        ] {
            assert!(
                run_cached_range(&cached, query, ctx.clone(), ordering)
                    .await?
                    .is_none(),
                "{reason}: the cache must decline"
            );
            // The request still answers what the ordinary path answers, and it fills
            // nothing on the way.
            let answer = promql_rows(&cached, query, ctx.clone()).await?;
            let uncached = promql_rows(&plain, query, ctx).await?;
            assert!(
                row_count(&answer) > 0,
                "{reason}: the answers compared are not empty"
            );
            assert_eq!(printed(&uncached), printed(&answer), "{reason}");
            assert_eq!(0, cache.entry_count(), "{reason}: nothing may be filled");
            assert_eq!(0, cache.hit_count(), "{reason}: nothing may be served");
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_schema_override_range_query_bypasses_the_promql_rollup_cache() -> TestResult<()> {
        let cached = metric_instance(Some(test_promql_rollup_cache())).await?;
        let cache = cached.promql_rollup_cache().unwrap().clone();
        let plain = metric_instance(None).await?;

        // `__schema__` makes the planner read another schema, and the cache key only
        // names the current one. The expression is a `rate` around a named selector, so
        // what bypasses is the override making the selector not windowable rather than
        // the bare-selector heuristic.
        let overridden = metric_range_query(r#"rate(cpu{__schema__="public"}[5m])"#);
        let answer = promql_rows(&cached, &overridden, test_query_ctx(1)).await?;
        let uncached = promql_rows(&plain, &overridden, test_query_ctx(2)).await?;
        assert!(row_count(&answer) > 0, "the answers compared are not empty");
        assert_eq!(printed(&uncached), printed(&answer));
        assert!(
            run_cached_range(&cached, &overridden, test_query_ctx(3), false)
                .await?
                .is_none(),
            "a schema override is never planned into chunks"
        );
        assert_eq!(0, cache.entry_count(), "schema override fills nothing");
        Ok(())
    }

    #[tokio::test]
    async fn a_bare_selector_range_query_bypasses_the_promql_rollup_cache() -> TestResult<()> {
        // A bare selector is scan- and serialize-dominated, so a chunk served from memory
        // costs a copy and a merge of the cached payload (and the fill pays for both) on
        // top of a read that was already cheap: the cached path measured ~23% slower in a
        // local benchmark on a 2048-series selector. Such a request therefore keeps its
        // original plan and fills nothing. Parentheses only group, so they do not make a
        // selector cacheable again.
        let cached = metric_instance(Some(test_promql_rollup_cache())).await?;
        let cache = cached.promql_rollup_cache().unwrap().clone();
        let plain = metric_instance(None).await?;

        for expr in ["cpu", "((cpu))"] {
            let query = metric_range_query(expr);
            let cold = promql_rows(&cached, &query, test_query_ctx(1)).await?;
            let repeated = promql_rows(&cached, &query, test_query_ctx(2)).await?;
            let uncached = promql_rows(&plain, &query, test_query_ctx(3)).await?;

            assert_eq!(printed(&uncached), printed(&cold), "{expr}");
            assert_eq!(printed(&uncached), printed(&repeated), "{expr}");
            assert!(
                row_count(&cold) > 0,
                "{expr}: the answers compared are not empty"
            );
            assert!(
                run_cached_range(&cached, &query, test_query_ctx(4), false)
                    .await?
                    .is_none(),
                "{expr}: a bare selector keeps its own plan"
            );
        }
        assert_eq!(0, cache.entry_count(), "a bare selector fills nothing");
        assert_eq!(0, cache.hit_count(), "a bare selector is never served");

        Ok(())
    }

    #[tokio::test]
    async fn the_annotations_of_a_merged_answer_are_replayed_once() {
        // The response path reads the collector the request opened, so everything the
        // chunked execution recorded has to be replayed into it — once, however many
        // spans recorded the same message.
        let query_ctx = Arc::new(QueryContext::with("greptime", "public"));
        let annotations = crate::promql_query_cache::CachedAnnotations::new(
            vec![
                "b-warning".to_string(),
                "a-warning".to_string(),
                "a-warning".to_string(),
            ],
            vec!["an-info".to_string()],
        );

        // The response path holds the collector across the call, which is what keeps
        // the registry entry alive for the replay to write into.
        let collector = common_query::promql_annotations::promql_annotation_collector(
            query_ctx.remote_query_id().unwrap(),
        );
        Instance::record_annotations(&query_ctx, &annotations);
        Instance::record_annotations(&query_ctx, &annotations);

        let (mut warnings, mut infos) = (Vec::new(), Vec::new());
        collector.append_to(&mut warnings, &mut infos);
        assert_eq!(
            vec!["a-warning".to_string(), "b-warning".to_string()],
            warnings
        );
        assert_eq!(vec!["an-info".to_string()], infos);

        // The replay is per request: another request's collector is untouched, and a
        // request with nothing to report writes nothing.
        let other = Arc::new(QueryContext::with("greptime", "public"));
        let other_collector = common_query::promql_annotations::promql_annotation_collector(
            other.remote_query_id().unwrap(),
        );
        Instance::record_annotations(
            &other,
            &crate::promql_query_cache::CachedAnnotations::default(),
        );
        let (mut other_warnings, mut other_infos) = (Vec::new(), Vec::new());
        other_collector.append_to(&mut other_warnings, &mut other_infos);
        assert!(other_warnings.is_empty() && other_infos.is_empty());
    }

    fn test_metric_names_table(rows: &[(&str, &str)]) -> TableRef {
        let schema = Arc::new(GtSchema::new(vec![
            ColumnSchema::new("table_catalog", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("table_schema", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("table_name", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("engine", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("create_options", ConcreteDataType::string_datatype(), false),
        ]));
        let columns: Vec<VectorRef> = vec![
            Arc::new(StringVector::from(vec!["greptime".to_string(); rows.len()])),
            Arc::new(StringVector::from(vec!["public".to_string(); rows.len()])),
            Arc::new(StringVector::from(
                rows.iter()
                    .map(|(name, _)| (*name).to_string())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringVector::from(vec!["metric".to_string(); rows.len()])),
            Arc::new(StringVector::from(
                rows.iter()
                    .map(|(_, options)| (*options).to_string())
                    .collect::<Vec<_>>(),
            )),
        ];
        let record_batch = RecordBatch::new(schema, columns).unwrap();
        MemTable::new_with_catalog(
            "tables",
            record_batch,
            2048,
            "greptime".to_string(),
            "information_schema".to_string(),
        )
    }

    fn test_pipeline_table() -> TableRef {
        let schema = Arc::new(GtSchema::new(vec![
            ColumnSchema::new("name", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("schema", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("content_type", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("pipeline", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(
                "created_at",
                ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            )
            .with_time_index(true),
        ]));
        let columns: Vec<VectorRef> = vec![
            Arc::new(StringVector::from(vec!["pipeline"])),
            Arc::new(StringVector::from(vec!["public"])),
            Arc::new(StringVector::from(vec!["application/yaml"])),
            Arc::new(StringVector::from(vec![
                "transform:\n- field: ts\n  type: timestamp, ns\n  index: time\n",
            ])),
            Arc::new(TimestampNanosecondVector::from_values([1])),
        ];
        let record_batch = RecordBatch::new(schema, columns).unwrap();
        MemTable::new_with_catalog(
            "pipelines",
            record_batch,
            2049,
            "greptime".to_string(),
            DEFAULT_PRIVATE_SCHEMA_NAME.to_string(),
        )
    }

    struct CancellableExportSource {
        schema: GtSchemaRef,
        channels: std::sync::Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
    }

    impl DataSource for CancellableExportSource {
        fn get_stream(
            &self,
            _request: ScanRequest,
        ) -> std::result::Result<SendableRecordBatchStream, BoxedError> {
            let (started, release) = self.channels.lock().unwrap().take().unwrap();
            let schema = self.schema.clone();
            let stream = futures::stream::once(async move {
                started.send(()).unwrap();
                release.await.unwrap();
                Ok(RecordBatch::new_empty(schema))
            });
            Ok(Box::pin(RecordBatchStreamWrapper::new(
                self.schema.clone(),
                Box::pin(stream),
            )))
        }
    }

    #[tokio::test]
    async fn test_copy_database_enforces_read_and_write_targets() -> TestResult<()> {
        struct DatabaseCopyAcl {
            reject_read: bool,
        }
        impl PermissionChecker for DatabaseCopyAcl {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }
            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                req: PermissionReq,
                targets: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                let applies = match req {
                    PermissionReq::Action(action) => action == COPY_TO && self.reject_read,
                    PermissionReq::SqlStatement(Statement::Copy(Copy::CopyDatabase(_))) => {
                        !self.reject_read
                    }
                    _ => false,
                };
                let PermissionTableTargets::Resolved(targets) = targets else {
                    return Ok(PermissionResp::Reject);
                };
                Ok(
                    if applies
                        && targets.iter().any(|target| {
                            target.table == "denied" || target.is_physical_metric_table
                        })
                    {
                        PermissionResp::Reject
                    } else {
                        PermissionResp::Allow
                    },
                )
            }
        }
        for (table, direction, reject_read) in [
            (test_table(1024, "denied")?, "TO", true),
            (test_table(1024, "denied")?, "TO", false),
            (test_table(1024, "denied")?, "FROM", false),
            (test_physical_table(1024, "physical")?, "FROM", false),
            (test_table(1024, "source")?, "TO", true),
            (test_table(1024, "source")?, "TO", false),
            (test_table(1024, "source")?, "FROM", false),
        ] {
            let dir = common_test_util::temp_dir::create_temp_dir("copy_database_permissions");
            let name = table.table_info().name.clone();
            let catalog = catalog::memory::MemoryCatalogManager::new_with_table(table);
            catalog
                .register_table_sync(catalog::RegisterTableRequest {
                    catalog: "greptime".into(),
                    schema: "public".into(),
                    table_name: "allowed".into(),
                    table_id: 1025,
                    table: test_table(1025, "allowed")?,
                })
                .unwrap();
            if direction == "FROM" {
                std::fs::write(dir.path().join("allowed.parquet"), b"not parquet").unwrap();
                std::fs::write(dir.path().join(format!("{name}.parquet")), b"not parquet").unwrap();
            }
            let kv = Arc::new(MemoryKvBackend::new());
            let plugins = Plugins::new();
            plugins.insert::<PermissionCheckerRef>(Arc::new(DatabaseCopyAcl { reject_read }));
            let instance = FrontendBuilder::new(
                FrontendOptions::default(),
                kv.clone(),
                test_cache_registry(kv)?,
                catalog,
                Arc::new(client::client_manager::NodeClients::default()),
                Arc::new(NoopProcedureExecutor),
                Arc::new(ProcessManager::new("copy-permissions".into(), None)),
            )
            .with_plugin(plugins)
            .with_local_file_access(
                common_datasource::object_store::LocalFileAccess::sandboxed(dir.path()).unwrap(),
            )
            .try_build()
            .await
            .context(BuildFrontendSnafu)?;
            let location = reqwest::Url::from_directory_path(dir.path()).unwrap();
            let sql = format!(
                "COPY DATABASE public {direction} '{location}' WITH (continue_on_error='true')"
            );
            let result = instance
                .do_query_inner(&sql, QueryContext::arc())
                .await
                .remove(0);
            if name == "source" {
                assert!(result.is_ok(), "{result:?}");
            } else {
                assert_eq!(
                    StatusCode::PermissionDenied,
                    result.unwrap_err().status_code()
                );
                if direction == "TO" {
                    assert_eq!(0, std::fs::read_dir(dir.path()).unwrap().count());
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_metric_export_http_timeout_cancels_ordinary_source() {
        let destination = common_test_util::temp_dir::create_temp_dir("metric_export_timeout");
        let (started_tx, started_rx) = oneshot::channel();
        let (mut release_tx, release_rx) = oneshot::channel();
        let info = test_table_info(1024, "source").unwrap();
        let source = Arc::new(Table::new(
            Arc::new(info.clone()),
            FilterPushDownType::Unsupported,
            Arc::new(CancellableExportSource {
                schema: info.meta.schema.clone(),
                channels: std::sync::Mutex::new(Some((started_tx, release_rx))),
            }),
        ));
        let catalog = catalog::memory::MemoryCatalogManager::new_with_table(source);
        let kv = Arc::new(MemoryKvBackend::new());
        let instance = FrontendBuilder::new(
            FrontendOptions::default(),
            kv.clone(),
            test_cache_registry(kv).unwrap(),
            catalog,
            Arc::new(client::client_manager::NodeClients::default()),
            Arc::new(NoopProcedureExecutor),
            Arc::new(ProcessManager::new("export-timeout".into(), None)),
        )
        .with_local_file_access(
            common_datasource::object_store::LocalFileAccess::sandboxed(destination.path())
                .unwrap(),
        )
        .try_build()
        .await
        .unwrap();
        let server = servers::http::HttpServerBuilder::new(servers::http::HttpOptions {
            timeout: Duration::from_secs(2),
            ..Default::default()
        })
        .with_sql_handler(Arc::new(instance))
        .build();
        let app = server.build(server.make_app()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let uri = reqwest::Url::from_directory_path(destination.path()).unwrap();
        let sql = format!(
            "COPY DATABASE greptime.public TO '{uri}' WITH (experimental_metric_export='true')"
        );
        let request = tokio::spawn(async move {
            reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .post(format!("http://{addr}/v1/sql"))
                .form(&[("sql", sql)])
                .send()
                .await
                .unwrap()
        });
        tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .unwrap()
            .unwrap();
        let response = request.await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::REQUEST_TIMEOUT);
        tokio::time::timeout(Duration::from_secs(5), release_tx.closed())
            .await
            .unwrap();
        assert!(!destination.path().join("source.parquet").exists());
        server_task.abort();
    }

    fn pending_table(
        table_id: u32,
        table_name: &str,
        polled_tx: oneshot::Sender<()>,
    ) -> TestResult<table::TableRef> {
        let table_info = test_table_info(table_id, table_name)?;
        let data_source = Arc::new(PendingDataSource {
            schema: table_info.meta.schema.clone(),
            polled_tx: std::sync::Mutex::new(Some(polled_tx)),
        });

        Ok(Arc::new(Table::new(
            Arc::new(table_info),
            FilterPushDownType::Unsupported,
            data_source,
        )))
    }

    async fn test_instance_with_tables(
        source_table: TableRef,
        target_table: TableRef,
    ) -> TestResult<Instance> {
        test_instance_with_plugins(source_table, target_table, Plugins::new()).await
    }

    async fn test_instance_with_insert_select_interceptor(
        interceptor: SqlQueryInterceptorRef<Error>,
    ) -> TestResult<Instance> {
        let plugins = Plugins::new();
        plugins.insert::<SqlQueryInterceptorRef<Error>>(interceptor);

        test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            plugins,
        )
        .await
    }

    async fn test_instance_with_plugins(
        source_table: TableRef,
        target_table: TableRef,
        plugins: Plugins,
    ) -> TestResult<Instance> {
        test_instance_with_plugins_and_metric_names(source_table, target_table, plugins, None).await
    }

    async fn test_instance_with_plugins_and_metric_names(
        source_table: TableRef,
        target_table: TableRef,
        plugins: Plugins,
        metric_names_table: Option<TableRef>,
    ) -> TestResult<Instance> {
        let catalog_manager = catalog::memory::MemoryCatalogManager::new_with_table(source_table);
        test_instance_with_catalog_manager(
            catalog_manager,
            target_table,
            plugins,
            metric_names_table,
            Arc::new(NoopProcedureExecutor),
        )
        .await
    }

    /// Builds a test frontend `Instance` over the given (already source-registered)
    /// catalog manager, completing DDL tasks through `procedure_executor`.
    async fn test_instance_with_catalog_manager(
        catalog_manager: Arc<catalog::memory::MemoryCatalogManager>,
        target_table: TableRef,
        plugins: Plugins,
        metric_names_table: Option<TableRef>,
        procedure_executor: ProcedureExecutorRef,
    ) -> TestResult<Instance> {
        test_instance_with_catalog_manager_and_cache(
            catalog_manager,
            target_table,
            plugins,
            metric_names_table,
            procedure_executor,
            None,
        )
        .await
    }

    /// [`test_instance_with_catalog_manager`] with the rollup cache the PromQL range
    /// path serves from, when a test installs one.
    async fn test_instance_with_catalog_manager_and_cache(
        catalog_manager: Arc<catalog::memory::MemoryCatalogManager>,
        target_table: TableRef,
        plugins: Plugins,
        metric_names_table: Option<TableRef>,
        procedure_executor: ProcedureExecutorRef,
        promql_rollup_cache: Option<Arc<crate::promql_query_cache::PromqlRollupCache>>,
    ) -> TestResult<Instance> {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let process_manager = Arc::new(ProcessManager::new("test-frontend".to_string(), None));
        let target_table_name = "target";
        catalog_manager
            .register_table_sync(catalog::RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "public".to_string(),
                table_name: target_table_name.to_string(),
                table_id: 1025,
                table: target_table,
            })
            .with_context(|_| RegisterTableSnafu {
                table_name: target_table_name.to_string(),
            })?;
        if let Some(table) = metric_names_table {
            catalog_manager
                .deregister_table_sync(catalog::DeregisterTableRequest {
                    catalog: "greptime".to_string(),
                    schema: "information_schema".to_string(),
                    table_name: "tables".to_string(),
                })
                .unwrap();
            catalog_manager
                .register_table_sync(catalog::RegisterTableRequest {
                    catalog: "greptime".to_string(),
                    schema: "information_schema".to_string(),
                    table_name: "tables".to_string(),
                    table_id: 2048,
                    table,
                })
                .unwrap();
        }
        catalog_manager.register_process_list_table(process_manager.clone());

        let cache_registry = test_cache_registry(kv_backend.clone())?;

        let builder = FrontendBuilder::new(
            FrontendOptions::default(),
            kv_backend,
            cache_registry,
            catalog_manager,
            Arc::new(client::client_manager::NodeClients::default()),
            procedure_executor,
            process_manager,
        )
        .with_plugin(plugins);
        let builder = match promql_rollup_cache {
            Some(cache) => builder.with_promql_rollup_cache(cache),
            None => builder,
        };
        builder.try_build().await.context(BuildFrontendSnafu)
    }

    async fn execute_sql_maybe_prepared(
        instance: &Instance,
        sql: &str,
        query_ctx: QueryContextRef,
        prepared: bool,
    ) -> TestResult<Output> {
        if !prepared {
            return execute_one_sql(instance, sql, query_ctx).await;
        }
        let stmt = parse_one_sql(sql);
        let described = instance
            .do_describe_inner(stmt.clone(), query_ctx.clone())
            .await
            .context(ExecuteSqlSnafu { sql })?
            .unwrap();
        instance
            .do_exec_plan_inner(described.logical_plan, Some(stmt), query_ctx)
            .await
            .context(ExecuteSqlSnafu { sql })
    }

    async fn execute_one_sql(
        instance: &Instance,
        sql: &str,
        query_ctx: QueryContextRef,
    ) -> TestResult<Output> {
        let mut results = instance.do_query_inner(sql, query_ctx).await;
        ensure!(
            results.len() == 1,
            UnexpectedOutputCountSnafu {
                sql: sql.to_string(),
                actual: results.len(),
            }
        );
        results.remove(0).with_context(|_| ExecuteSqlSnafu {
            sql: sql.to_string(),
        })
    }

    fn assert_permission_denied<T>(result: servers::error::Result<T>) {
        let err = match result {
            Ok(_) => panic!("request should be rejected"),
            Err(err) => err,
        };
        assert_eq!(StatusCode::PermissionDenied, err.status_code());
    }

    fn assert_action_checked(
        checker: &RejectEndpointPermissionChecker,
        action: PermissionAction,
        targets: Option<PermissionTableTargets>,
    ) {
        assert_eq!(
            CheckedAction {
                action,
                targets,
                catalog: None,
                resource_name: None,
            },
            checker.take_check()
        );
    }

    fn assert_resource_action_checked(
        checker: &RejectEndpointPermissionChecker,
        action: PermissionAction,
        resource_name: Option<&str>,
    ) {
        assert_eq!(
            CheckedAction {
                action,
                targets: None,
                catalog: Some("greptime".to_string()),
                resource_name: resource_name.map(str::to_owned),
            },
            checker.take_check()
        );
    }

    #[tokio::test]
    async fn database_export_authorizes_all_tables_before_preparation() -> TestResult<()> {
        struct ExportAcl(std::sync::Mutex<Vec<PermissionTableTargets>>);
        impl PermissionChecker for ExportAcl {
            fn check_permission(
                &self,
                _: UserInfoRef,
                req: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                assert!(matches!(
                    req,
                    PermissionReq::SqlStatement(Statement::Copy(
                        sql::statements::copy::Copy::CopyDatabase(
                            sql::statements::copy::CopyDatabase::To(_)
                        )
                    ))
                ));
                Ok(PermissionResp::Allow)
            }
            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                req: PermissionReq,
                targets: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                self.0.lock().unwrap().push(targets.clone());
                let PermissionTableTargets::Resolved(tables) = targets else {
                    panic!("unresolved export")
                };
                if req.is_readonly() {
                    assert!(matches!(req, PermissionReq::Action(action) if action == COPY_TO));
                    // The first table is readable; the later table has only write access.
                    Ok(if tables.iter().any(|t| t.table == "target") {
                        PermissionResp::Reject
                    } else {
                        PermissionResp::Allow
                    })
                } else {
                    self.check_permission(QueryContext::arc().current_user(), req)
                }
            }
        }
        let checker = Arc::new(ExportAcl(Default::default()));
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker.clone());
        let instance = test_instance_with_plugins(
            test_logical_table(1024, "source")?,
            test_table(1025, "target")?,
            plugins,
        )
        .await?;
        let req = table::requests::CopyDatabaseRequest {
            catalog_name: "greptime".into(),
            schema_name: "public".into(),
            location: "invalid-destination".into(),
            with: Default::default(),
            connection: Default::default(),
            time_range: None,
        };
        let result = instance
            .export_database_for_test(
                req.clone(),
                None,
                &tokio_util::sync::CancellationToken::new(),
                QueryContext::arc(),
            )
            .await;
        assert!(matches!(result, Err(Error::Permission { .. })));
        let expected = PermissionTableTargets::resolved(vec![
            PermissionTableTarget::new("greptime", "public", "source"),
            PermissionTableTarget::new("greptime", "public", "target"),
        ]);
        assert_eq!(*checker.0.lock().unwrap(), vec![expected.clone(), expected]);
        // An empty selection must still check the operation privilege.
        instance
            .plugins
            .map_mut::<PermissionCheckerRef, _, _>(|checker| {
                *checker.unwrap() = Arc::new(WriteOnlyPermissionChecker)
            });
        let result = instance
            .export_database_for_test(
                req,
                Some(&[]),
                &tokio_util::sync::CancellationToken::new(),
                QueryContext::arc(),
            )
            .await;
        assert!(matches!(result, Err(Error::Permission { .. })));
        Ok(())
    }

    #[tokio::test]
    async fn test_prom_remote_read_with_custom_timestamp_and_value_columns() -> TestResult<()> {
        let schema = Arc::new(GtSchema::new(vec![
            ColumnSchema::new(
                "custom_ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("custom_value", ConcreteDataType::float64_datatype(), false),
        ]));
        let recordbatch = RecordBatch::new(
            schema,
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(vec![1000, 2000, 3000])) as VectorRef,
                Arc::new(Float64Vector::from_vec(vec![1.0, 2.0, 3.0])) as VectorRef,
            ],
        )
        .unwrap();
        let instance = test_instance_with_tables(
            MemTable::table("custom_metric", recordbatch),
            test_table(1025, "target")?,
        )
        .await?;

        let response = PromStoreProtocolHandler::read(
            &instance,
            ReadRequest {
                queries: vec![RemoteQuery {
                    start_timestamp_ms: 1500,
                    end_timestamp_ms: 2500,
                    matchers: vec![LabelMatcher {
                        r#type: PromMatcherType::Eq as i32,
                        name: servers::prom_store::METRIC_NAME_LABEL.to_string(),
                        value: "custom_metric".to_string(),
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            },
            test_query_ctx(1),
        )
        .await
        .unwrap();
        let body = servers::prom_store::snappy_decompress(&response.body).unwrap();
        let response = ReadResponse::decode(body.as_slice()).unwrap();

        assert_eq!(1, response.results.len());
        assert_eq!(1, response.results[0].timeseries.len());
        let timeseries = &response.results[0].timeseries[0];
        assert_eq!(
            vec![Label {
                name: servers::prom_store::METRIC_NAME_LABEL.to_string(),
                value: "custom_metric".to_string(),
            }],
            timeseries.labels
        );
        assert_eq!(
            vec![Sample {
                value: 2.0,
                timestamp: 2000,
            }],
            timeseries.samples
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_prom_remote_read_prefers_default_value_column() -> TestResult<()> {
        let schema = Arc::new(GtSchema::new(vec![
            ColumnSchema::new(
                "custom_ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("extra_field", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(
                greptime_value(),
                ConcreteDataType::float64_datatype(),
                false,
            ),
        ]));
        let recordbatch = RecordBatch::new(
            schema,
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(vec![1000, 2000, 3000])) as VectorRef,
                Arc::new(StringVector::from(vec!["99", "99", "99"])) as VectorRef,
                Arc::new(Float64Vector::from_vec(vec![1.0, 2.0, 3.0])) as VectorRef,
            ],
        )
        .unwrap();
        let instance = test_instance_with_tables(
            MemTable::table("multi_field_metric", recordbatch),
            test_table(1025, "target")?,
        )
        .await?;

        let response = PromStoreProtocolHandler::read(
            &instance,
            ReadRequest {
                queries: vec![RemoteQuery {
                    start_timestamp_ms: 1500,
                    end_timestamp_ms: 2500,
                    matchers: vec![LabelMatcher {
                        r#type: PromMatcherType::Eq as i32,
                        name: servers::prom_store::METRIC_NAME_LABEL.to_string(),
                        value: "multi_field_metric".to_string(),
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            },
            test_query_ctx(1),
        )
        .await
        .unwrap();
        let body = servers::prom_store::snappy_decompress(&response.body).unwrap();
        let response = ReadResponse::decode(body.as_slice()).unwrap();

        assert_eq!(1, response.results.len());
        assert_eq!(1, response.results[0].timeseries.len());
        let timeseries = &response.results[0].timeseries[0];
        assert_eq!(
            vec![
                Label {
                    name: servers::prom_store::METRIC_NAME_LABEL.to_string(),
                    value: "multi_field_metric".to_string(),
                },
                Label {
                    name: "extra_field".to_string(),
                    value: "99".to_string(),
                },
            ],
            timeseries.labels
        );
        assert_eq!(
            vec![Sample {
                value: 2.0,
                timestamp: 2000,
            }],
            timeseries.samples
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_prom_remote_read_rejects_ambiguous_value_columns() -> TestResult<()> {
        let schema = Arc::new(GtSchema::new(vec![
            ColumnSchema::new(
                "custom_ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("field_a", ConcreteDataType::float64_datatype(), false),
            ColumnSchema::new("field_b", ConcreteDataType::float64_datatype(), false),
        ]));
        let recordbatch = RecordBatch::new(
            schema,
            vec![
                Arc::new(TimestampMillisecondVector::from_vec(vec![1000])) as VectorRef,
                Arc::new(Float64Vector::from_vec(vec![1.0])) as VectorRef,
                Arc::new(Float64Vector::from_vec(vec![2.0])) as VectorRef,
            ],
        )
        .unwrap();
        let instance = test_instance_with_tables(
            MemTable::table("ambiguous_metric", recordbatch),
            test_table(1025, "target")?,
        )
        .await?;

        let err = PromStoreProtocolHandler::read(
            &instance,
            ReadRequest {
                queries: vec![RemoteQuery {
                    matchers: vec![LabelMatcher {
                        r#type: PromMatcherType::Eq as i32,
                        name: servers::prom_store::METRIC_NAME_LABEL.to_string(),
                        value: "ambiguous_metric".to_string(),
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            },
            test_query_ctx(1),
        )
        .await
        .err()
        .expect("ambiguous value columns should fail remote read");

        assert_eq!(StatusCode::InvalidArguments, err.status_code());
        assert!(format!("{err:?}").contains("Ambiguous value column"));

        Ok(())
    }

    #[tokio::test]
    async fn test_restricted_endpoint_handlers_check_permissions() -> TestResult<()> {
        let checker = Arc::new(RejectEndpointPermissionChecker::default());
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker.clone());
        let instance = test_instance_with_plugins(
            test_table(1024, "denied")?,
            test_table(1025, "target")?,
            plugins,
        )
        .await?;
        let mut ctx = test_query_ctx(1);
        Arc::get_mut(&mut ctx).unwrap().set_extension(
            servers::http::jaeger::JAEGER_QUERY_TABLE_NAME_KEY,
            "denied".to_string(),
        );
        let jaeger_targets = Some(PermissionTableTargets::resolved(vec![
            PermissionTableTarget::new("greptime", "public", "denied"),
        ]));

        assert_permission_denied(JaegerQueryHandler::get_services(&instance, ctx.clone()).await);
        assert_action_checked(&checker, JAEGER_QUERY, jaeger_targets.clone());
        assert_permission_denied(
            JaegerQueryHandler::get_operations(&instance, ctx.clone(), "service", None).await,
        );
        assert_action_checked(&checker, JAEGER_QUERY, jaeger_targets.clone());
        assert_permission_denied(
            JaegerQueryHandler::get_trace(&instance, ctx.clone(), "trace", None, None, None).await,
        );
        assert_action_checked(&checker, JAEGER_QUERY, jaeger_targets.clone());
        assert_permission_denied(
            JaegerQueryHandler::find_traces(
                &instance,
                ctx.clone(),
                servers::http::jaeger::QueryTraceParams {
                    service_name: Some("service".to_string()),
                    ..Default::default()
                },
            )
            .await,
        );
        assert_action_checked(&checker, JAEGER_QUERY, jaeger_targets);

        assert_permission_denied(
            PipelineHandler::get_pipeline_str(&instance, "pipeline", None, ctx.clone()).await,
        );
        assert_resource_action_checked(&checker, PIPELINE_QUERY, Some("pipeline"));
        assert_permission_denied(
            PipelineHandler::insert_pipeline(
                &instance,
                "pipeline",
                "application/yaml",
                "",
                ctx.clone(),
            )
            .await,
        );
        assert_resource_action_checked(&checker, PIPELINE_INSERT, Some("pipeline"));
        assert_permission_denied(
            PipelineHandler::delete_pipeline(&instance, "pipeline", None, ctx.clone()).await,
        );
        assert_resource_action_checked(&checker, PIPELINE_DELETE, Some("pipeline"));
        let app = axum::Router::new()
            .route(
                "/pipelines/_dryrun",
                axum::routing::post(servers::http::event::pipeline_dryrun),
            )
            .with_state(servers::http::event::LogState {
                log_handler: Arc::new(instance.clone()),
                log_validator: None,
                ingest_interceptor: None,
            })
            .layer(axum::Extension((*ctx).clone()));
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::post("/pipelines/_dryrun")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(
                        r#"{"pipeline":"version: 2","data":"[]"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(axum::http::StatusCode::FORBIDDEN, response.status());
        assert_resource_action_checked(&checker, PIPELINE_QUERY, None);

        let named_body_response = app
            .clone()
            .oneshot(
                axum::http::Request::post("/pipelines/_dryrun")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(
                        r#"{"pipeline_name":"pipeline","data":"[]"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            axum::http::StatusCode::FORBIDDEN,
            named_body_response.status()
        );
        assert_resource_action_checked(&checker, PIPELINE_QUERY, Some("pipeline"));

        let named_query_response = app
            .oneshot(
                axum::http::Request::post("/pipelines/_dryrun?pipeline_name=pipeline")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from("[]"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            axum::http::StatusCode::FORBIDDEN,
            named_query_response.status()
        );
        assert_resource_action_checked(&checker, PIPELINE_QUERY, Some("pipeline"));

        assert_permission_denied(
            DashboardHandler::save(&instance, "dashboard", "{}", ctx.clone()).await,
        );
        assert_resource_action_checked(&checker, DASHBOARD_SAVE, Some("dashboard"));
        assert_permission_denied(DashboardHandler::list(&instance, ctx.clone()).await);
        assert_resource_action_checked(&checker, DASHBOARD_QUERY, None);
        assert_permission_denied(
            DashboardHandler::delete(&instance, "dashboard", ctx.clone()).await,
        );
        assert_resource_action_checked(&checker, DASHBOARD_DELETE, Some("dashboard"));

        Ok(())
    }

    #[tokio::test]
    async fn test_dashboard_list_and_named_pipeline_dryrun_enforce_targets() -> TestResult<()> {
        struct NamedResourcePermissionChecker;

        impl PermissionChecker for NamedResourcePermissionChecker {
            fn check_permission(
                &self,
                user_info: UserInfoRef,
                req: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                match req {
                    PermissionReq::Dashboard {
                        catalog: "broken",
                        action: DASHBOARD_QUERY,
                        name: None,
                    } => Ok(PermissionResp::Allow),
                    PermissionReq::Dashboard {
                        catalog: "broken",
                        action: DASHBOARD_QUERY,
                        name: Some("ops_overview"),
                    } => auth::error::InternalStateSnafu {
                        msg: "acl backend unavailable".to_string(),
                    }
                    .fail(),
                    PermissionReq::Dashboard {
                        catalog: "denied_access",
                        action: DASHBOARD_QUERY,
                        name: None,
                    } => auth::error::AccessDeniedSnafu {
                        catalog: "denied_access".to_string(),
                        schema: common_catalog::consts::DEFAULT_SCHEMA_NAME.to_string(),
                        username: user_info.username().to_string(),
                    }
                    .fail(),
                    PermissionReq::Dashboard {
                        catalog,
                        action: DASHBOARD_QUERY,
                        name: Some("exec_secret"),
                    } => auth::error::AccessDeniedSnafu {
                        catalog: catalog.to_string(),
                        schema: "secret".to_string(),
                        username: user_info.username().to_string(),
                    }
                    .fail(),
                    PermissionReq::Dashboard {
                        catalog: "greptime",
                        action: DASHBOARD_QUERY,
                        name: None | Some("ops_overview"),
                    }
                    | PermissionReq::Dashboard {
                        catalog: "other",
                        action: DASHBOARD_QUERY,
                        name: None | Some("other_overview"),
                    }
                    | PermissionReq::Pipeline {
                        catalog: "greptime",
                        action: PIPELINE_QUERY,
                        name: Some("pipeline" | "allowed_pipe"),
                    } => Ok(PermissionResp::Allow),
                    _ => Ok(PermissionResp::Reject),
                }
            }

            fn check_permission_with_table_targets(
                &self,
                user_info: UserInfoRef,
                req: PermissionReq,
                _targets: PermissionTableTargets,
                _current_schema: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                self.check_permission(user_info, req)
            }
        }

        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(NamedResourcePermissionChecker));
        let instance = test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            plugins,
        )
        .await?;

        let catalog_manager = instance
            .catalog_manager()
            .as_any()
            .downcast_ref::<catalog::memory::MemoryCatalogManager>()
            .unwrap();
        for extra_catalog in ["other", "broken"] {
            catalog_manager
                .register_catalog_sync(extra_catalog)
                .unwrap();
            for schema in [
                common_catalog::consts::DEFAULT_SCHEMA_NAME,
                DEFAULT_PRIVATE_SCHEMA_NAME,
            ] {
                catalog_manager
                    .register_schema_sync(catalog::RegisterSchemaRequest {
                        catalog: extra_catalog.to_string(),
                        schema: schema.to_string(),
                    })
                    .unwrap();
            }
        }

        let dashboard_schema = Arc::new(GtSchema::new(vec![
            ColumnSchema::new("name", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("definition", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(
                "created_at",
                ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            )
            .with_time_index(true),
        ]));
        let make_dashboard_table = |catalog: &str, table_id: TableId, names: Vec<&str>| {
            let definitions: Vec<&str> = names.iter().map(|_| "{\"a\":1}").collect();
            let timestamps: Vec<i64> = (1..=names.len() as i64).map(|i| i * 1000).collect();
            let batch = RecordBatch::new(
                dashboard_schema.clone(),
                vec![
                    Arc::new(StringVector::from(names)) as VectorRef,
                    Arc::new(StringVector::from(definitions)) as VectorRef,
                    Arc::new(TimestampNanosecondVector::from_vec(timestamps)) as VectorRef,
                ],
            )
            .unwrap();
            MemTable::new_with_catalog(
                "dashboard",
                batch,
                table_id,
                catalog.to_string(),
                DEFAULT_PRIVATE_SCHEMA_NAME.to_string(),
            )
        };
        let pipeline_schema = Arc::new(GtSchema::new(vec![
            ColumnSchema::new("name", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("schema", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("content_type", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("pipeline", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(
                "created_at",
                ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            )
            .with_time_index(true),
        ]));
        let make_pipeline_table = |catalog: &str, table_id: TableId| {
            let batch = RecordBatch::new(
                pipeline_schema.clone(),
                vec![
                    Arc::new(StringVector::from(vec!["pipeline"])) as VectorRef,
                    Arc::new(StringVector::from(vec!["public"])) as VectorRef,
                    Arc::new(StringVector::from(vec!["application/yaml"])) as VectorRef,
                    Arc::new(StringVector::from(vec![
                        "transform:\n- field: ts\n  type: timestamp, ns\n  index: time\n",
                    ])) as VectorRef,
                    Arc::new(TimestampNanosecondVector::from_values([1])) as VectorRef,
                ],
            )
            .unwrap();
            MemTable::new_with_catalog(
                "pipelines",
                batch,
                table_id,
                catalog.to_string(),
                DEFAULT_PRIVATE_SCHEMA_NAME.to_string(),
            )
        };

        for (catalog, table_id, names) in [
            (
                "greptime",
                2050,
                vec!["ops_overview", "other_overview", "exec_secret"],
            ),
            (
                "other",
                2051,
                vec!["ops_overview", "other_overview", "exec_secret"],
            ),
            ("broken", 2052, vec!["ops_overview"]),
        ] {
            catalog_manager
                .register_table_sync(catalog::RegisterTableRequest {
                    catalog: catalog.to_string(),
                    schema: DEFAULT_PRIVATE_SCHEMA_NAME.to_string(),
                    table_name: "dashboard".to_string(),
                    table_id,
                    table: make_dashboard_table(catalog, table_id, names),
                })
                .with_context(|_| RegisterTableSnafu {
                    table_name: "dashboard".to_string(),
                })?;
        }
        for (catalog, table_id) in [("greptime", 2053), ("other", 2054)] {
            catalog_manager
                .register_table_sync(catalog::RegisterTableRequest {
                    catalog: catalog.to_string(),
                    schema: DEFAULT_PRIVATE_SCHEMA_NAME.to_string(),
                    table_name: "pipelines".to_string(),
                    table_id,
                    table: make_pipeline_table(catalog, table_id),
                })
                .with_context(|_| RegisterTableSnafu {
                    table_name: "pipelines".to_string(),
                })?;
        }

        // Same dashboard/pipeline names across catalogs are authorized independently.
        let ctx = test_query_ctx(1);
        let listed = DashboardHandler::list(&instance, ctx.clone())
            .await
            .unwrap();
        assert_eq!(1, listed.len());
        assert_eq!("ops_overview", listed[0].name);

        let other_ctx: QueryContextRef =
            QueryContext::with("other", common_catalog::consts::DEFAULT_SCHEMA_NAME).into();
        let other_listed = DashboardHandler::list(&instance, other_ctx.clone())
            .await
            .unwrap();
        assert_eq!(1, other_listed.len());
        assert_eq!("other_overview", other_listed[0].name);

        assert!(
            PipelineHandler::get_pipeline_str(&instance, "pipeline", None, ctx.clone())
                .await
                .is_ok()
        );
        assert_permission_denied(
            PipelineHandler::get_pipeline_str(&instance, "pipeline", None, other_ctx).await,
        );

        // Non-denial ACL errors during per-item dashboard filtering must propagate, not return 200.
        let broken_ctx: QueryContextRef =
            QueryContext::with("broken", common_catalog::consts::DEFAULT_SCHEMA_NAME).into();
        let list_err = DashboardHandler::list(&instance, broken_ctx)
            .await
            .unwrap_err();
        assert_eq!(StatusCode::Unexpected, list_err.status_code());
        assert_eq!(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            axum::response::IntoResponse::into_response(list_err).status()
        );

        let denied_access_ctx: QueryContextRef =
            QueryContext::with("denied_access", common_catalog::consts::DEFAULT_SCHEMA_NAME).into();
        let denied_access_err = DashboardHandler::list(&instance, denied_access_ctx)
            .await
            .unwrap_err();
        assert_eq!(StatusCode::AccessDenied, denied_access_err.status_code());
        assert_eq!(
            axum::http::StatusCode::FORBIDDEN,
            axum::response::IntoResponse::into_response(denied_access_err).status()
        );

        let app = axum::Router::new()
            .route(
                "/pipelines/_dryrun",
                axum::routing::post(servers::http::event::pipeline_dryrun),
            )
            .with_state(servers::http::event::LogState {
                log_handler: Arc::new(instance.clone()),
                log_validator: None,
                ingest_interceptor: None,
            })
            .layer(axum::Extension((*ctx).clone()));
        let allowed_named = app
            .clone()
            .oneshot(
                axum::http::Request::post("/pipelines/_dryrun")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(
                        r#"{"pipeline_name":"pipeline","data":"[{\"ts\":1}]"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(axum::http::StatusCode::OK, allowed_named.status());

        let allowed_query_param = app
            .clone()
            .oneshot(
                axum::http::Request::post("/pipelines/_dryrun?pipeline_name=pipeline")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(r#"[{"ts":1}]"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(axum::http::StatusCode::OK, allowed_query_param.status());

        let denied_inline = app
            .clone()
            .oneshot(
                axum::http::Request::post("/pipelines/_dryrun")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(
                        r#"{"pipeline":"transform:\n- field: ts\n  type: timestamp, ns\n  index: time\n","data":"[{\"ts\":1}]"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(axum::http::StatusCode::FORBIDDEN, denied_inline.status());

        let denied_named = app
            .clone()
            .oneshot(
                axum::http::Request::post("/pipelines/_dryrun")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(
                        r#"{"pipeline_name":"secret_pipe","data":"[{\"a\":1}]"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(axum::http::StatusCode::FORBIDDEN, denied_named.status());

        let denied_query_param = app
            .oneshot(
                axum::http::Request::post("/pipelines/_dryrun?pipeline_name=secret_pipe")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(r#"[{"a":1}]"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            axum::http::StatusCode::FORBIDDEN,
            denied_query_param.status()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_write_only_ingestion_loads_named_pipeline() -> TestResult<()> {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(WriteOnlyPermissionChecker));
        let instance = test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            plugins,
        )
        .await?;
        instance
            .catalog_manager()
            .as_any()
            .downcast_ref::<catalog::memory::MemoryCatalogManager>()
            .unwrap()
            .register_table_sync(catalog::RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: DEFAULT_PRIVATE_SCHEMA_NAME.to_string(),
                table_name: "pipelines".to_string(),
                table_id: 2049,
                table: test_pipeline_table(),
            })
            .with_context(|_| RegisterTableSnafu {
                table_name: "pipelines".to_string(),
            })?;
        let ctx = test_query_ctx(1);
        let handler: PipelineHandlerRef = Arc::new(instance.clone());
        assert!(
            instance
                .pipeline_operator
                .get_pipeline_table_from_cache("greptime")
                .is_none()
        );

        handler
            .get_pipeline("pipeline", None, ctx.clone())
            .await
            .unwrap();
        let cached_table = instance
            .pipeline_operator
            .get_pipeline_table_from_cache("greptime")
            .expect("pipeline table should be cached after first lookup");

        handler
            .get_pipeline("pipeline", None, ctx.clone())
            .await
            .unwrap();
        let cached_table_again = instance
            .pipeline_operator
            .get_pipeline_table_from_cache("greptime")
            .expect("pipeline table should remain cached on second lookup");
        assert!(Arc::ptr_eq(&cached_table, &cached_table_again));

        assert_permission_denied(
            PipelineHandler::get_pipeline_str(&instance, "pipeline", None, ctx.clone()).await,
        );

        let app = axum::Router::new()
            .route(
                "/pipelines/_dryrun",
                axum::routing::post(servers::http::event::pipeline_dryrun),
            )
            .with_state(servers::http::event::LogState {
                log_handler: handler,
                log_validator: None,
                ingest_interceptor: None,
            })
            .layer(axum::Extension((*ctx).clone()));
        let inline_response = app
            .clone()
            .oneshot(
                axum::http::Request::post("/pipelines/_dryrun")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(
                        r#"{"pipeline":"version: 2","data":"[]"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(axum::http::StatusCode::FORBIDDEN, inline_response.status());

        let named_response = app
            .oneshot(
                axum::http::Request::post("/pipelines/_dryrun")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(
                        r#"{"pipeline_name":"pipeline","data":"[]"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(axum::http::StatusCode::FORBIDDEN, named_response.status());

        Ok(())
    }

    /// Captures the context SQL execution receives, i.e. the context planning,
    /// table lookup and every nested engine execution run under.
    struct CapturingQueryContextInterceptor {
        captured: std::sync::Mutex<Option<QueryContextRef>>,
    }

    impl CapturingQueryContextInterceptor {
        fn new() -> Self {
            Self {
                captured: std::sync::Mutex::new(None),
            }
        }

        /// The context SQL execution received, or `None` when the request never
        /// got past the entry (it is refused before parsing).
        fn take(&self) -> Option<QueryContextRef> {
            self.captured.lock().unwrap().take()
        }

        /// Like [`Self::take`], for a request that must have reached execution.
        fn take_captured(&self) -> QueryContextRef {
            self.take().expect("the query reached execution")
        }
    }

    impl SqlQueryInterceptor for CapturingQueryContextInterceptor {
        type Error = Error;

        fn pre_parsing<'a>(
            &self,
            query: &'a str,
            query_ctx: QueryContextRef,
        ) -> Result<std::borrow::Cow<'a, str>> {
            *self.captured.lock().unwrap() = Some(query_ctx);
            Ok(std::borrow::Cow::Borrowed(query))
        }
    }

    /// A Flow's declared memory budget must be resolved at the request entry: the
    /// context is captured during table lookup - before `engine_context` runs -
    /// and re-entered later, so a scope attached only there would never reach it.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn test_grpc_do_query_attaches_flow_memory_scope_before_execution() -> TestResult<()> {
        let interceptor = Arc::new(CapturingQueryContextInterceptor::new());
        let instance = test_instance_with_insert_select_interceptor(interceptor.clone()).await?;

        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(
                    query::options::FLOW_MAX_MEMORY_BYTES.to_string(),
                    "4096".to_string(),
                )
                .set_extension(query::options::FLOW_ID.to_string(), "42".to_string())
                .build(),
        );
        let request = Request::Query(api::v1::QueryRequest {
            query: Some(Query::Sql("SELECT 1".to_string())),
        });
        servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            request,
            query_ctx.clone(),
        )
        .await
        .unwrap();

        // The captured context - the one planning and table lookup see - carries
        // the scope the entry resolved, on a copy of the incoming context.
        let captured = interceptor.take_captured();
        assert!(!Arc::ptr_eq(&captured, &query_ctx));
        let scope = captured
            .memory_scope()
            .expect("scope is recorded before planning");
        assert_eq!("flow:42", scope.label());
        assert!(matches!(
            scope.pool().memory_limit(),
            datafusion::execution::memory_pool::MemoryLimit::Finite(4096)
        ));
        // The caller's context is not mutated: a live pool never leaks out of the
        // request.
        assert!(query_ctx.memory_scope().is_none());

        // Entering the engine again with that captured context - what a nested
        // execution does - reuses one and the same pool.
        let first = instance
            .query_engine()
            .engine_context(captured.clone())
            .unwrap();
        let nested = instance
            .query_engine()
            .engine_context(first.query_ctx().clone())
            .unwrap();
        let first_pool = first.query_ctx().memory_scope().expect("scope").pool();
        let nested_pool = nested.query_ctx().memory_scope().expect("scope").pool();
        assert!(Arc::ptr_eq(&first_pool, &nested_pool));
        assert!(Arc::ptr_eq(&first_pool, &scope.pool()));

        // Shared budget: what the first entry reserved is gone from the second.
        let reservation = datafusion::execution::memory_pool::MemoryConsumer::new("flow_42")
            .register(&first_pool);
        reservation.try_grow(4096).unwrap();
        assert_eq!(4096, nested_pool.reserved());

        Ok(())
    }

    /// `max_memory` is an enterprise flow option: a default build must fail a
    /// request that declares a budget instead of running it on the node pool,
    /// where the missing limit would be invisible.
    #[cfg(not(feature = "enterprise"))]
    #[tokio::test]
    async fn test_grpc_do_query_rejects_flow_memory_budget_on_default_build() -> TestResult<()> {
        let interceptor = Arc::new(CapturingQueryContextInterceptor::new());
        let instance = test_instance_with_insert_select_interceptor(interceptor.clone()).await?;

        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(
                    query::options::FLOW_MAX_MEMORY_BYTES.to_string(),
                    "4096".to_string(),
                )
                .set_extension(query::options::FLOW_ID.to_string(), "42".to_string())
                .build(),
        );
        let request = Request::Query(api::v1::QueryRequest {
            query: Some(Query::Sql("SELECT 1".to_string())),
        });
        let err = servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            request,
            query_ctx.clone(),
        )
        .await
        .unwrap_err();

        assert_eq!(StatusCode::Unsupported, err.status_code());
        assert!(
            err.output_msg()
                .contains("flow option `max_memory` requires the enterprise edition"),
            "unexpected error: {}",
            err.output_msg()
        );
        // The request entry never mutates the caller's context...
        assert!(query_ctx.memory_scope().is_none());
        // ...and the request is refused by the entry: SQL execution never starts,
        // so no statement can run under the budget the build cannot enforce.
        assert!(interceptor.take().is_none());

        Ok(())
    }

    /// A literal `INSERT ... VALUES` is served by the statement executor's fast
    /// path, which never builds an engine context: the statement dispatch point
    /// is the only place a budget this build cannot enforce can refuse it.
    #[cfg(not(feature = "enterprise"))]
    #[tokio::test]
    async fn test_literal_insert_with_flow_memory_budget_is_rejected_at_entry() -> TestResult<()> {
        let interceptor = Arc::new(CapturingQueryContextInterceptor::new());
        let instance = test_instance_with_insert_select_interceptor(interceptor.clone()).await?;

        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(
                    query::options::FLOW_MAX_MEMORY_BYTES.to_string(),
                    "1024".to_string(),
                )
                .build(),
        );
        let err = match insert_literal_into_target(&instance, query_ctx.clone()).await {
            Ok(_) => panic!("a budget this build cannot enforce must refuse the insert"),
            Err(TestError::ExecuteSql { source, .. }) => source,
            Err(e) => return Err(e),
        };

        // The refusal is the engine's `UnsupportedFlowMemoryBudget`, surfaced by
        // the dispatch point before the statement reached the write path.
        assert_eq!(StatusCode::Unsupported, err.status_code());
        assert!(
            matches!(
                &err,
                Error::ExecLogicalPlan {
                    source: query::error::Error::UnsupportedFlowMemoryBudget { .. },
                    ..
                }
            ),
            "unexpected error: {err:?}"
        );
        assert!(
            err.output_msg()
                .contains("flow option `max_memory` requires the enterprise edition"),
            "unexpected error: {}",
            err.output_msg()
        );
        // The statement never reached parsing - let alone the write path - so no
        // row could have been written.
        assert!(interceptor.take().is_none());
        assert_eq!(0, count_target_rows(&instance).await?);
        // The caller's context is left alone.
        assert!(query_ctx.memory_scope().is_none());

        Ok(())
    }

    /// The same literal insert without a declared budget is unaffected: the entry
    /// resolution is a no-op, so the statement is dispatched exactly as before.
    #[tokio::test]
    async fn test_literal_insert_without_flow_memory_budget_is_dispatched() -> TestResult<()> {
        let interceptor = Arc::new(CapturingQueryContextInterceptor::new());
        let instance = test_instance_with_insert_select_interceptor(interceptor.clone()).await?;

        let outcome = insert_literal_into_target(&instance, test_query_ctx(1)).await;

        // The statement ran: parsing saw the context, so the entry did not refuse
        // a request that declares no budget.
        let captured = interceptor.take_captured();
        assert!(captured.memory_scope().is_none());
        // The test instance has no datanode to route the write to, so the insert
        // itself cannot complete here; what matters for this test is that it is
        // not refused with the enterprise-only error.
        match outcome {
            Ok(output) => assert!(matches!(output.data, OutputData::AffectedRows(_))),
            Err(TestError::ExecuteSql { source, .. }) => assert_ne!(
                StatusCode::Unsupported,
                source.status_code(),
                "a request that declares no budget must not be rejected: {source}"
            ),
            Err(e) => return Err(e),
        }
        assert_eq!(0, count_target_rows(&instance).await?);

        Ok(())
    }

    /// The pg extended protocol hands a pre-built plan to `do_exec_plan`, which
    /// parses nothing: that dispatch point must refuse a budget this build cannot
    /// enforce just like the SQL entry does.
    #[cfg(not(feature = "enterprise"))]
    #[tokio::test]
    async fn test_do_exec_plan_rejects_flow_memory_budget_on_default_build() -> TestResult<()> {
        let instance = test_instance_with_insert_select_interceptor(Arc::new(
            CapturingQueryContextInterceptor::new(),
        ))
        .await?;
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(
                    query::options::FLOW_MAX_MEMORY_BYTES.to_string(),
                    "1024".to_string(),
                )
                .build(),
        );

        // Prepared statements are described first and executed later, with the
        // plan built here; only the execution is refused.
        let stmt = parse_one_sql(INSERT_TARGET_SQL);
        let described = instance
            .do_describe_inner(stmt.clone(), query_ctx.clone())
            .await
            .context(ExecuteSqlSnafu {
                sql: INSERT_TARGET_SQL,
            })?
            .expect("the insert describes to a plan");
        let err = match instance
            .do_exec_plan_inner(described.logical_plan, Some(stmt), query_ctx.clone())
            .await
        {
            Ok(_) => panic!("a budget this build cannot enforce must refuse the plan"),
            Err(err) => err,
        };

        assert_eq!(StatusCode::Unsupported, err.status_code());
        assert!(
            matches!(
                &err,
                Error::ExecLogicalPlan {
                    source: query::error::Error::UnsupportedFlowMemoryBudget { .. },
                    ..
                }
            ),
            "unexpected error: {err:?}"
        );
        // Nothing was written and the caller's context is untouched.
        assert_eq!(0, count_target_rows(&instance).await?);
        assert!(query_ctx.memory_scope().is_none());

        Ok(())
    }

    /// On an enterprise build the declared budget is accepted, so the same
    /// literal insert is dispatched instead of being refused.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn test_literal_insert_with_flow_memory_budget_is_dispatched_on_enterprise()
    -> TestResult<()> {
        let interceptor = Arc::new(CapturingQueryContextInterceptor::new());
        let instance = test_instance_with_insert_select_interceptor(interceptor.clone()).await?;

        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(
                    query::options::FLOW_MAX_MEMORY_BYTES.to_string(),
                    "1024".to_string(),
                )
                .set_extension(query::options::FLOW_ID.to_string(), "42".to_string())
                .build(),
        );
        let outcome = insert_literal_into_target(&instance, query_ctx).await;

        // Accepted at the entry: the statement is executed under the Flow's pool.
        let captured = interceptor.take_captured();
        assert_eq!("flow:42", captured.memory_scope().expect("scope").label());
        match outcome {
            Ok(output) => assert!(matches!(output.data, OutputData::AffectedRows(_))),
            Err(TestError::ExecuteSql { source, .. }) => assert_ne!(
                StatusCode::Unsupported,
                source.status_code(),
                "an enterprise build accepts the budget, so it must not be rejected: {source}"
            ),
            Err(e) => return Err(e),
        }

        Ok(())
    }

    /// The literal `INSERT ... VALUES` the entry-level budget check must cover: it
    /// takes the statement executor's fast path and never builds an engine
    /// context.
    const INSERT_TARGET_SQL: &str = "INSERT INTO target(id, ts) VALUES (1, '2026-01-01 00:00:00')";

    async fn insert_literal_into_target(
        instance: &Instance,
        query_ctx: QueryContextRef,
    ) -> TestResult<Output> {
        execute_one_sql(instance, INSERT_TARGET_SQL, query_ctx).await
    }

    /// Counts the rows of the `target` table through the ordinary SQL path, so a
    /// test can assert that a refused insert wrote nothing.
    async fn count_target_rows(instance: &Instance) -> TestResult<u64> {
        let output =
            execute_one_sql(instance, "SELECT count(*) FROM target", test_query_ctx(7)).await?;
        let pretty = output.data.pretty_print().await;
        // The single value row is the only line that parses as a number; the
        // header and the table borders do not.
        let count = pretty
            .lines()
            .find_map(|line| line.trim().trim_matches('|').trim().parse::<u64>().ok());
        Ok(count.unwrap_or_else(|| panic!("unexpected count output:\n{pretty}")))
    }

    #[tokio::test]
    async fn test_copy_export_read_action_has_source_targets() -> TestResult<()> {
        let checker = Arc::new(RejectEndpointPermissionChecker::default());
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker.clone());
        let instance = test_instance_with_plugins(
            test_table(1024, "source")?,
            test_physical_table(1025, "target")?,
            plugins,
        )
        .await?;
        for (sql, name, physical) in [
            ("COPY source TO '/unused.parquet'", "source", false),
            (
                "COPY (SELECT * FROM source) TO '/unused.parquet'",
                "source",
                false,
            ),
            ("COPY target TO '/unused.parquet'", "target", true),
        ] {
            assert_eq!(
                StatusCode::PermissionDenied,
                instance
                    .check_sql_permission(&parse_one_sql(sql), &QueryContext::arc())
                    .await
                    .unwrap_err()
                    .status_code(),
            );
            assert_action_checked(
                &checker,
                COPY_TO,
                Some(PermissionTableTargets::resolved(vec![
                    PermissionTableTarget::new("greptime", "public", name)
                        .with_physical_metric_table(physical),
                ])),
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_copy_export_requires_read_and_write_permission() -> TestResult<()> {
        use auth::UserProvider;

        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(auth::DefaultPermissionChecker::arc());
        let instance = test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            plugins,
        )
        .await?;
        let provider = auth::static_user_provider_from_option(
            "static_user_provider:cmd:reader:ro=pwd,writer:wo=pwd,owner:rw=pwd",
        )
        .unwrap();
        for (username, can_export, can_import) in [
            ("reader", false, false),
            ("writer", false, true),
            ("owner", true, true),
        ] {
            let ctx = QueryContext::arc();
            ctx.set_current_user(
                provider
                    .authenticate(
                        auth::Identity::UserId(username, None),
                        auth::Password::PlainText("pwd".to_string().into()),
                    )
                    .await
                    .unwrap(),
            );
            for sql in [
                "COPY source TO '/unused.parquet'",
                "COPY (SELECT * FROM source) TO '/unused.parquet'",
            ] {
                let result = instance
                    .check_sql_permission(&parse_one_sql(sql), &ctx)
                    .await;
                if can_export {
                    result.unwrap();
                } else {
                    assert_eq!(
                        StatusCode::PermissionDenied,
                        result.unwrap_err().status_code()
                    );
                }
            }
            let result = instance
                .check_sql_permission(&parse_one_sql("COPY target FROM '/unused.parquet'"), &ctx)
                .await;
            if can_import {
                result.unwrap();
            } else {
                assert_eq!(
                    StatusCode::PermissionDenied,
                    result.unwrap_err().status_code()
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_pg_catalog_read_resolution() -> TestResult<()> {
        let mut info = test_table_info(1024, "pg_class")?;
        info.schema_name = "pg_catalog".into();
        let instance = test_instance_with_tables(
            EmptyTable::from_table_info(&info),
            test_table(1025, "target")?,
        )
        .await?;
        let ctx = Arc::new(QueryContext::with_channel(
            "greptime",
            "public",
            Channel::Postgres,
        ));
        for prepared in [true, false] {
            for sql in [
                "SELECT id FROM PG_CLASS",
                r#"SELECT id FROM "pg_class""#,
                "WITH pg_class AS (SELECT id AS alias_id FROM pg_class) SELECT alias_id FROM pg_class",
                "INSERT INTO target SELECT * FROM pg_class",
            ] {
                execute_sql_maybe_prepared(&instance, sql, ctx.clone(), prepared).await?;
            }
            for sql in [
                r#"SELECT id FROM "PG_CLASS""#,
                "SELECT id FROM public.pg_class",
            ] {
                assert!(
                    execute_sql_maybe_prepared(&instance, sql, ctx.clone(), prepared)
                        .await
                        .is_err(),
                    "{sql}"
                );
            }
        }
        let mysql = Arc::new(QueryContext::with_channel(
            "greptime",
            "public",
            Channel::Mysql,
        ));
        assert!(
            execute_one_sql(&instance, "SELECT id FROM pg_class", mysql)
                .await
                .is_err()
        );

        ctx.set_current_schema("pg_catalog");
        let results = instance
            .do_query_inner("USE public; SELECT id FROM pg_class", ctx.clone())
            .await;
        assert!(matches!(results.as_slice(), [Ok(_), Ok(_)]), "{results:?}");

        ctx.set_current_schema("missing");
        let results = instance
            .do_query_inner("DESC pg_class; SELECT 1", ctx)
            .await;
        assert!(
            matches!(results.as_slice(), [Err(Error::Catalog { .. })]),
            "{results:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_pg_catalog_read_targets() -> TestResult<()> {
        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "pg_tables")?);
        let catalog = Arc::new(CountingCatalogManager::new(catalog));
        let instance = test_instance_with_counting_catalog(catalog.clone(), Plugins::new()).await?;
        let ctx = Arc::new(QueryContext::with_channel(
            "greptime",
            "public",
            Channel::Postgres,
        ));
        for (expected, checks) in [
            (
                r#"SELECT * FROM pg_catalog.PG_CLASS, pg_catalog."pg_class", "PG_CLASS", pg_tables"#,
                2,
            ),
            (
                "SELECT * FROM pg_unknown, public.pg_roles, greptime.public.pg_roles, pg_roles()",
                0,
            ),
            ("EXPLAIN SELECT * FROM pg_catalog.pg_class", 1),
            (
                "DECLARE pg_class CURSOR FOR SELECT * FROM pg_catalog.pg_class",
                1,
            ),
            (
                "CREATE VIEW pg_class AS SELECT * FROM pg_catalog.pg_class",
                1,
            ),
            ("COPY (SELECT * FROM pg_catalog.pg_class) TO STDOUT", 1),
            ("INSERT INTO pg_class VALUES (1)", 0),
            (
                "INSERT INTO pg_class SELECT * FROM pg_catalog.pg_class, pg_tables",
                2,
            ),
            (
                "WITH pg_class AS (SELECT 1) INSERT INTO pg_roles SELECT * FROM pg_class, pg_catalog.pg_roles",
                1,
            ),
            (
                "WITH pg_class AS (SELECT 1) INSERT INTO pg_class SELECT * FROM pg_class, pg_catalog.pg_roles",
                1,
            ),
            ("DELETE FROM pg_class", 0),
            ("DELETE FROM pg_class USING pg_catalog.pg_roles", 1),
            (
                "DELETE FROM pg_class WHERE id IN (SELECT oid FROM pg_catalog.pg_class)",
                1,
            ),
            (
                "WITH src AS (SELECT * FROM pg_catalog.pg_class) DELETE FROM pg_class",
                1,
            ),
            (
                "EXPLAIN INSERT INTO pg_class SELECT * FROM pg_catalog.pg_class",
                1,
            ),
            ("COPY pg_class FROM 'data.csv'", 0),
            ("TQL EVAL (0, 10, '5s') pg_class", 0),
        ] {
            catalog.reset_counts();
            let mut stmt = parse_one_sql(&expected.replace("pg_catalog.", ""));
            instance
                .bind_pg_catalog_reads(&mut stmt, &ctx)
                .await
                .unwrap();
            assert_eq!(stmt, parse_one_sql(expected), "{expected}");
            assert_eq!(
                catalog.table_exists_calls.load(atomic::Ordering::Relaxed),
                checks,
                "{expected}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_sql_schema_selection_authorizes_before_mutation() -> TestResult<()> {
        struct SchemaProvider;
        #[async_trait::async_trait]
        impl auth::UserProvider for SchemaProvider {
            fn name(&self) -> &str {
                "schema-test"
            }
            async fn authenticate(
                &self,
                _: auth::Identity<'_>,
                _: auth::Password<'_>,
            ) -> auth::error::Result<UserInfoRef> {
                unreachable!("the request already has an authenticated user")
            }
            async fn authorize(
                &self,
                _: &str,
                schema: &str,
                _: &UserInfoRef,
            ) -> auth::error::Result<()> {
                if schema == "backend_error" {
                    return auth::error::InternalStateSnafu {
                        msg: "backend unavailable",
                    }
                    .fail();
                }
                if matches!(schema, "public" | "allowed" | "allowed_missing" | "admin") {
                    Ok(())
                } else {
                    auth::error::PermissionDeniedSnafu.fail()
                }
            }
        }
        let plugins = Plugins::new();
        plugins.insert::<auth::UserProviderRef>(Arc::new(SchemaProvider));
        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
        for schema in ["denied", "allowed", "admin"] {
            catalog
                .register_schema_sync(catalog::RegisterSchemaRequest {
                    catalog: "greptime".to_string(),
                    schema: schema.to_string(),
                })
                .unwrap();
        }
        let instance = test_instance_with_catalog_manager(
            catalog,
            test_table(1025, "target")?,
            plugins,
            None,
            Arc::new(NoopProcedureExecutor),
        )
        .await?;
        for sql in [
            "Use denied",
            " USE denied",
            "/* switch */ USE denied",
            "USE public; Use denied",
            "USE missing",
        ] {
            let ctx = Arc::new(QueryContext::with_channel(
                "greptime",
                "public",
                Channel::Postgres,
            ));
            let results = instance.do_query_inner(sql, ctx.clone()).await;
            assert_eq!(
                StatusCode::PermissionDenied,
                results.last().unwrap().as_ref().unwrap_err().status_code(),
                "{sql}"
            );
            assert_eq!("public", ctx.current_schema());
        }
        for sql in ["USE allowed", "SET search_path TO allowed"] {
            let ctx = Arc::new(QueryContext::with_channel(
                "greptime",
                "public",
                Channel::Postgres,
            ));
            assert!(
                instance
                    .do_query_inner(sql, ctx.clone())
                    .await
                    .remove(0)
                    .is_ok()
            );
            assert_eq!("allowed", ctx.current_schema());
        }
        let ctx = Arc::new(QueryContext::with_channel(
            "greptime",
            "public",
            Channel::Postgres,
        ));
        let error = instance
            .do_query_inner("USE allowed_missing", ctx.clone())
            .await
            .remove(0)
            .unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, error.status_code());
        assert_eq!("public", ctx.current_schema());
        for (sql, expected) in [
            ("SET search_path TO denied, public", "public"),
            ("SET search_path TO DEFAULT", "admin"),
            ("SET search_path TO allowed_missing, allowed", "allowed"),
            (
                "SET search_path TO denied, allowed_missing, public",
                "public",
            ),
            (r#"SET search_path TO "$user", public"#, "admin"),
            (r#"SET "search_path" TO denied, allowed"#, "allowed"),
            ("SET SEARCH_PATH TO 'denied'", ""),
            ("SET search_path TO allowed_missing", ""),
            ("SET search_path TO ''", ""),
            ("SET search_path TO allowed; SET search_path TO denied", ""),
        ] {
            let ctx = Arc::new(QueryContext::with_channel(
                "greptime",
                "public",
                Channel::Postgres,
            ));
            ctx.set_current_user(Arc::new(AdminUserInfo));
            let results = instance.do_query_inner(sql, ctx.clone()).await;
            assert!(
                results.iter().all(|result| matches!(
                    result,
                    Ok(Output {
                        data: OutputData::AffectedRows(0),
                        ..
                    })
                )),
                "{sql}: {results:?}"
            );
            assert_eq!(expected, ctx.current_schema(), "{sql}");
        }

        let ctx = Arc::new(QueryContext::with_channel(
            "greptime",
            "public",
            Channel::Postgres,
        ));
        // The default user's schema is absent or unauthorized, so public remains usable.
        assert!(
            instance
                .do_query_inner(r#"SET search_path TO "$user", public"#, ctx.clone())
                .await
                .remove(0)
                .is_ok()
        );
        assert_eq!("public", ctx.current_schema());
        assert!(
            instance
                .do_query_inner("SET search_path TO DEFAULT", ctx.clone())
                .await
                .remove(0)
                .is_ok()
        );
        assert_eq!("public", ctx.current_schema());
        let error = instance
            .do_query_inner("SET search_path TO backend_error, allowed", ctx.clone())
            .await
            .remove(0)
            .unwrap_err();
        assert_eq!(StatusCode::Unexpected, error.status_code());
        assert_eq!("public", ctx.current_schema());
        Ok(())
    }

    #[tokio::test]
    async fn test_unselected_database_catalog_scoped_permissions() -> TestResult<()> {
        struct SqlChecker {
            allow: bool,
        }

        impl PermissionChecker for SqlChecker {
            fn check_permission(
                &self,
                _user_info: UserInfoRef,
                req: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                assert!(matches!(req, PermissionReq::SqlStatement(_)));
                Ok(if self.allow {
                    PermissionResp::Allow
                } else {
                    PermissionResp::Reject
                })
            }

            fn check_permission_with_table_targets(
                &self,
                user_info: UserInfoRef,
                req: PermissionReq,
                _targets: PermissionTableTargets,
                current_schema: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                assert_eq!(current_schema, Some(""));
                self.check_permission(user_info, req)
            }
        }

        for allow in [false, true] {
            let plugins = Plugins::new();
            plugins.insert::<PermissionCheckerRef>(Arc::new(SqlChecker { allow }));
            let instance = test_instance_with_plugins(
                test_table(1024, "source")?,
                test_table(1025, "target")?,
                plugins,
            )
            .await?;
            for channel in [Channel::Mysql, Channel::HttpSql, Channel::Grpc] {
                let ctx = Arc::new(QueryContext::with_channel("greptime", "", channel));
                for sql in [
                    "SHOW CREATE FLOW greptime.rollup",
                    "SHOW CREATE FLOW rollup",
                    "DROP FLOW rollup",
                    "COMMENT ON FLOW rollup IS 'desc'",
                    #[cfg(feature = "enterprise")]
                    "SHOW CREATE TRIGGER greptime.my_trigger",
                    #[cfg(feature = "enterprise")]
                    "SHOW CREATE TRIGGER my_trigger",
                    #[cfg(feature = "enterprise")]
                    "DROP TRIGGER my_trigger",
                    #[cfg(feature = "enterprise")]
                    "ALTER TRIGGER my_trigger RENAME TO renamed_trigger",
                ] {
                    let result = instance
                        .check_sql_permission(&parse_one_sql(sql), &ctx)
                        .await;
                    if allow {
                        assert!(result.is_ok(), "{channel:?} {sql}: {result:?}");
                    } else {
                        assert_eq!(
                            StatusCode::PermissionDenied,
                            result.unwrap_err().status_code(),
                            "{channel:?} {sql}"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_catalog_scoped_cross_catalog_validation() {
        let plugins = Plugins::new();
        plugins.insert(QueryOptions {
            disallow_cross_catalog_query: true,
        });
        let ctx = Arc::new(QueryContext::with("greptime", ""));
        for (local, foreign) in [
            (
                "SHOW CREATE FLOW greptime.rollup",
                "SHOW CREATE FLOW other.rollup",
            ),
            (
                "COMMENT ON FLOW greptime.rollup IS 'desc'",
                "COMMENT ON FLOW other.rollup IS 'desc'",
            ),
            #[cfg(feature = "enterprise")]
            (
                "SHOW CREATE TRIGGER greptime.my_trigger",
                "SHOW CREATE TRIGGER other.my_trigger",
            ),
        ] {
            check_permission(plugins.clone(), &parse_one_sql(local), &ctx).unwrap();
            let err = check_permission(plugins.clone(), &parse_one_sql(foreign), &ctx).unwrap_err();
            assert_eq!(StatusCode::AccessDenied, err.status_code(), "{foreign}");
        }
    }

    #[tokio::test]
    async fn test_unselected_database_across_mysql_http_and_grpc_channels() -> TestResult<()> {
        let plugins = Plugins::new();
        plugins.insert::<auth::UserProviderRef>(Arc::new(auth::tests::MockUserProvider::default()));
        let instance = test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            plugins,
        )
        .await?;
        for channel in [Channel::Mysql, Channel::HttpSql, Channel::Grpc] {
            let ctx = Arc::new(QueryContext::with_channel("greptime", "", channel));
            for sql in [
                "SELECT * FROM source",
                "INSERT INTO source VALUES (1, 0)",
                "CREATE TABLE t (ts TIMESTAMP TIME INDEX)",
                "SHOW TABLES",
                "TRUNCATE TABLE source",
                "SHOW CREATE TABLE source",
                "COPY source TO '/tmp/out'",
                "SELECT flush_table('public.source')",
            ] {
                let result = instance.do_query_inner(sql, ctx.clone()).await.remove(0);
                let error = match result {
                    Err(error) => Err::<(), _>(BoxedError::new(error))
                        .context(servers::error::ExecuteQuerySnafu)
                        .unwrap_err(),
                    Ok(output) => {
                        let OutputData::Stream(stream) = output.data else {
                            panic!("Expected a query stream: {sql}");
                        };
                        common_recordbatch::util::collect(stream)
                            .await
                            .context(servers::error::CollectRecordbatchSnafu)
                            .unwrap_err()
                    }
                };
                let (kind, message) = servers::mysql::writer::handle_err(error, ctx.clone());
                assert_eq!(1046, kind as u16, "{channel:?} {sql}: {message}");
                assert!(
                    message.contains("No database selected"),
                    "{channel:?} {message}"
                );
            }
            let output = instance
                .do_query_inner(
                    "SELECT 1, DATABASE() IS NULL AS no_database, SCHEMA() IS NULL AS no_schema",
                    ctx.clone(),
                )
                .await
                .remove(0)
                .unwrap();
            assert_eq!(2, output.data.pretty_print().await.matches("true").count());
            for sql in [
                "SELECT * FROM denied.source",
                "SHOW TABLES FROM denied",
                "USE denied",
            ] {
                let error = instance
                    .do_query_inner(sql, ctx.clone())
                    .await
                    .remove(0)
                    .unwrap_err();
                assert_eq!(
                    StatusCode::AccessDenied,
                    error.status_code(),
                    "{channel:?} {sql}: {error}"
                );
                assert!(ctx.current_schema().is_empty());
            }
            for sql in [
                "SELECT * FROM public.source",
                "SHOW TABLES FROM public",
                "SET time_zone = '+00:00'",
            ] {
                assert!(
                    instance
                        .do_query_inner(sql, ctx.clone())
                        .await
                        .remove(0)
                        .is_ok(),
                    "{channel:?} {sql}"
                );
            }
            let plan = instance
                .do_describe_inner(parse_one_sql("SELECT * FROM public.source"), ctx.clone())
                .await
                .unwrap()
                .unwrap()
                .logical_plan;
            instance
                .do_exec_plan_inner(
                    plan.clone(),
                    Some(parse_one_sql("SELECT * FROM public.source")),
                    ctx.clone(),
                )
                .await
                .unwrap();
            let error = instance
                .do_describe_inner(parse_one_sql("SELECT * FROM denied.source"), ctx.clone())
                .await
                .unwrap_err();
            assert_eq!(StatusCode::AccessDenied, error.status_code());
            assert!(ctx.current_schema().is_empty());
            let error = instance
                .do_exec_plan_inner(plan.clone(), None, ctx.clone())
                .await
                .unwrap_err();
            assert_eq!(StatusCode::DatabaseNotFound, error.status_code());
            let current_user = ctx.current_user();
            ctx.set_current_user(Arc::new(AdminUserInfo));
            let error = instance
                .do_exec_plan_inner(
                    plan,
                    Some(parse_one_sql("SELECT * FROM public.source")),
                    ctx.clone(),
                )
                .await
                .unwrap_err();
            assert_eq!(StatusCode::AccessDenied, error.status_code());
            ctx.set_current_user(current_user);
            instance
                .do_query_inner("USE public", ctx.clone())
                .await
                .remove(0)
                .unwrap();
            assert_eq!("public", ctx.current_schema());
            instance
                .do_query_inner("SELECT * FROM source", ctx)
                .await
                .remove(0)
                .unwrap();
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_empty_search_path_statements() -> TestResult<()> {
        let instance = test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            Plugins::new(),
        )
        .await?;
        let ctx = Arc::new(QueryContext::with_channel(
            "greptime",
            "public",
            Channel::Postgres,
        ));
        instance
            .do_query_inner("SET search_path TO ''", ctx.clone())
            .await
            .remove(0)
            .unwrap();
        let tables = instance
            .do_query_inner("SHOW TABLES", ctx.clone())
            .await
            .remove(0)
            .unwrap()
            .data
            .pretty_print()
            .await;
        assert!(
            !tables.contains("source") && !tables.contains("target"),
            "{tables}"
        );
        let error = instance
            .do_query_inner("INSERT INTO source VALUES (1, 0)", ctx.clone())
            .await
            .remove(0)
            .unwrap_err();
        assert!(
            matches!(error, Error::TableOperation { source: operator::error::Error::TableNotFound { ref table_name, .. }, .. } if table_name == "greptime..source"),
            "{error:?}"
        );
        for sql in [
            "CREATE TABLE no_schema (ts TIMESTAMP TIME INDEX)",
            "ALTER TABLE source ADD COLUMN no_schema_column INT",
            "CREATE VIEW no_schema_view AS SELECT 1 AS n",
            "CREATE FLOW no_schema_flow SINK TO sink AS SELECT * FROM public.source",
            "CREATE FLOW no_schema_flow SINK TO public.sink AS SELECT * FROM source",
        ] {
            let error = instance
                .do_query_inner(sql, ctx.clone())
                .await
                .remove(0)
                .unwrap_err();
            assert!(
                matches!(error, Error::TableOperation { source: operator::error::Error::SchemaNotFound { ref schema_info, .. }, .. } if schema_info.is_empty()),
                "{sql}: {error:?}"
            );
        }

        for sql in ["SELECT * FROM source", "DELETE FROM source"] {
            assert!(
                instance
                    .do_query_inner(sql, ctx.clone())
                    .await
                    .remove(0)
                    .is_err(),
                "{sql}"
            );
        }
        let output = instance
            .do_query_inner(
                "SELECT current_schema() IS NULL AS empty, current_schemas(false) AS schemas",
                ctx.clone(),
            )
            .await
            .remove(0)
            .unwrap();
        let printed = output.data.pretty_print().await;
        assert!(
            printed.contains("true") && printed.contains("[]"),
            "{printed}"
        );
        let output = instance
            .do_query_inner("DROP TABLE IF EXISTS source", ctx.clone())
            .await
            .remove(0)
            .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(0)));
        instance
            .do_query_inner("USE public", ctx.clone())
            .await
            .remove(0)
            .unwrap();
        assert!(
            instance
                .do_query_inner("SELECT * FROM source", ctx)
                .await
                .remove(0)
                .is_ok()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_operator_rejects_search_path_without_frontend() -> TestResult<()> {
        let instance = test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            Plugins::new(),
        )
        .await?;
        let ctx = Arc::new(QueryContext::with_channel(
            "greptime",
            "public",
            Channel::Postgres,
        ));
        let error = instance
            .statement_executor
            .execute_sql(parse_one_sql("SET search_path TO denied"), ctx.clone())
            .await
            .unwrap_err();
        assert!(matches!(error, operator::error::Error::NotSupported { .. }));
        assert_eq!("public", ctx.current_schema());
        Ok(())
    }

    #[tokio::test]
    async fn test_write_only_grpc_sql_is_checked_after_parsing() -> TestResult<()> {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(WriteOnlyPermissionChecker));
        let instance = test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            plugins,
        )
        .await?;

        let insert = Request::Query(api::v1::QueryRequest {
            query: Some(Query::Sql(
                "INSERT INTO target SELECT * FROM source".to_string(),
            )),
        });
        servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            insert,
            QueryContext::arc(),
        )
        .await
        .unwrap();

        let select = Request::Query(api::v1::QueryRequest {
            query: Some(Query::Sql("SELECT * FROM source".to_string())),
        });
        assert_permission_denied(
            servers::query_handler::grpc::GrpcQueryHandler::do_query(
                &instance,
                select,
                QueryContext::arc(),
            )
            .await,
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_target_independent_checker_skips_target_resolution() -> TestResult<()> {
        let physical_table = "physical_metric";
        let checker = Arc::new(TargetIndependentPermissionChecker::default());
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker.clone());
        let catalog = catalog::memory::MemoryCatalogManager::new_with_table(test_physical_table(
            1024,
            physical_table,
        )?);
        catalog
            .register_table_sync(catalog::RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "public".to_string(),
                table_name: "target".to_string(),
                table_id: 1025,
                table: test_table(1025, "target")?,
            })
            .with_context(|_| RegisterTableSnafu {
                table_name: "target".to_string(),
            })?;
        let counting_catalog = Arc::new(CountingCatalogManager::new(catalog));
        let instance =
            test_instance_with_counting_catalog(counting_catalog.clone(), plugins).await?;
        counting_catalog.reset_counts();

        let ctx = test_query_ctx(1);
        let physical_target = PermissionTableTarget::new("greptime", "public", physical_table);
        instance
            .check_resolved_table_permission(
                &ctx,
                PermissionReq::Action(PROMQL_QUERY),
                PermissionTableTargets::resolved(vec![physical_target]),
            )
            .await
            .unwrap();
        assert_eq!(0, counting_catalog.total_table_lookups());
        assert_eq!(1, checker.checks.load(atomic::Ordering::Relaxed));
        assert_eq!(
            vec![physical_table.to_string(), "target".to_string()],
            PrometheusHandler::filter_metadata_metric_names(
                &instance,
                vec![physical_table.to_string(), "target".to_string()],
                "public",
                &ctx,
            )
            .await
            .unwrap()
        );
        assert_eq!(0, counting_catalog.total_table_lookups());
        assert_eq!(2, checker.checks.load(atomic::Ordering::Relaxed));

        Ok(())
    }

    #[tokio::test]
    async fn test_query_permission_targets_are_deduplicated() -> TestResult<()> {
        struct RecordingTargetChecker(std::sync::Mutex<Vec<PermissionTableTargets>>);
        impl PermissionChecker for RecordingTargetChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                targets: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                self.0.lock().unwrap().push(targets);
                Ok(PermissionResp::Allow)
            }
        }

        let checker = Arc::new(RecordingTargetChecker(Default::default()));
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker.clone());
        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
        catalog
            .register_table_sync(catalog::RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "public".to_string(),
                table_name: "target".to_string(),
                table_id: 1025,
                table: test_table(1025, "target")?,
            })
            .with_context(|_| RegisterTableSnafu {
                table_name: "target".to_string(),
            })?;
        let counting_catalog = Arc::new(CountingCatalogManager::new(catalog));
        let instance =
            test_instance_with_counting_catalog(counting_catalog.clone(), plugins).await?;
        counting_catalog.reset_counts();
        let ctx = test_query_ctx(1);
        let target = PermissionTableTarget::new("greptime", "public", "target");

        instance
            .check_resolved_table_permission(
                &ctx,
                PermissionReq::Action(PROMQL_QUERY),
                PermissionTableTargets::resolved(vec![target.clone(), target.clone()]),
            )
            .await
            .unwrap();
        assert_eq!(1, counting_catalog.table_calls());
        assert_eq!(0, counting_catalog.table_id_calls());
        assert_eq!(0, counting_catalog.table_info_by_id_calls());
        assert_eq!(
            *checker.0.lock().unwrap(),
            vec![PermissionTableTargets::Resolved(vec![target])]
        );

        counting_catalog.reset_counts();
        instance
            .check_sql_permission(&parse_one_sql("COPY target TO '/unused.parquet'"), &ctx)
            .await
            .unwrap();
        assert_eq!(1, counting_catalog.total_table_lookups());
        assert_eq!(3, checker.0.lock().unwrap().len());

        Ok(())
    }

    #[tokio::test]
    async fn test_physical_target_permission_reaches_checker() -> TestResult<()> {
        struct PhysicalChecker {
            allow: bool,
        }
        impl PermissionChecker for PhysicalChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn grpc_table_targets(
                &self,
                request: &api::v1::greptime_request::Request,
                catalog: &str,
                schema: &str,
            ) -> PermissionTableTargets {
                let api::v1::greptime_request::Request::Ddl(ddl) = request else {
                    panic!("expected DDL")
                };
                let Some(api::v1::ddl_request::Expr::CommentOn(comment)) = &ddl.expr else {
                    panic!("expected comment")
                };
                PermissionTableTargets::resolved(vec![PermissionTableTarget::new(
                    catalog,
                    schema,
                    &comment.object_name,
                )])
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                targets: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                let PermissionTableTargets::Resolved(targets) = targets else {
                    panic!("physical target must retain its identity")
                };
                assert_eq!(targets.len(), 1);
                assert_eq!(targets[0].catalog, "greptime");
                assert_eq!(targets[0].schema, "public");
                assert_eq!(targets[0].table, "physical_metric");
                assert!(targets[0].is_physical_metric_table);
                Ok(if self.allow {
                    PermissionResp::Allow
                } else {
                    PermissionResp::Reject
                })
            }
        }
        for allow in [true, false] {
            let plugins = Plugins::new();
            plugins.insert::<PermissionCheckerRef>(Arc::new(PhysicalChecker { allow }));
            let instance = test_instance_with_plugins(
                test_physical_table(1024, "physical_metric")?,
                test_table(1025, "target")?,
                plugins,
            )
            .await?;
            let ctx = test_query_ctx(1);
            for sql in [
                "SHOW CREATE TABLE physical_metric",
                "SELECT * FROM physical_metric",
            ] {
                let result = instance
                    .check_sql_permission(&parse_one_sql(sql), &ctx)
                    .await;
                assert_eq!(allow, result.is_ok());
                if let Err(error) = result {
                    assert_eq!(StatusCode::PermissionDenied, error.status_code());
                }
            }
            if !allow {
                let request = api::v1::greptime_request::Request::Ddl(api::v1::DdlRequest {
                    expr: Some(api::v1::ddl_request::Expr::CommentOn(
                        api::v1::CommentOnExpr {
                            object_name: "physical_metric".to_string(),
                            object_type: api::v1::CommentObjectType::Table as i32,
                            ..Default::default()
                        },
                    )),
                });
                let err = servers::query_handler::grpc::GrpcQueryHandler::do_query(
                    &instance, request, ctx,
                )
                .await
                .unwrap_err();
                assert_eq!(StatusCode::PermissionDenied, err.status_code());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_physical_query_targets_fail_closed() -> TestResult<()> {
        let physical_table = "physical_metric";
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RejectUnresolvedPermissionChecker));
        let instance = test_instance_with_plugins(
            test_physical_table(1024, physical_table)?,
            test_table(1025, "target")?,
            plugins,
        )
        .await?;

        let ctx = test_query_ctx(1);
        let logical_target = PermissionTableTarget::new("greptime", "public", "target");
        instance
            .check_resolved_table_permission(
                &ctx,
                PermissionReq::Action(PROMQL_QUERY),
                PermissionTableTargets::resolved(vec![logical_target.clone()]),
            )
            .await
            .unwrap();
        let physical_target = PermissionTableTarget::new("greptime", "public", physical_table)
            .with_physical_metric_table(true);
        let err = instance
            .check_resolved_table_permission(
                &ctx,
                PermissionReq::Action(PROMQL_QUERY),
                PermissionTableTargets::resolved(vec![
                    logical_target,
                    PermissionTableTarget::new("greptime", "public", physical_table),
                ]),
            )
            .await
            .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, err.status_code());
        assert_eq!(
            vec!["target".to_string()],
            PrometheusHandler::filter_metadata_metric_names(
                &instance,
                vec!["target".to_string(), "denied".to_string()],
                "public",
                &ctx,
            )
            .await
            .unwrap()
        );

        let query = PromQuery {
            query: physical_table.to_string(),
            ..Default::default()
        };
        let err = PrometheusHandler::check_query_target_permission(
            &instance,
            PermissionTableTargets::resolved(vec![physical_target]),
            &ctx,
        )
        .await
        .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, err.status_code());
        let err = PrometheusHandler::check_query_permission(
            &instance,
            std::slice::from_ref(&query),
            &ctx,
        )
        .await
        .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, err.status_code());
        let err = PrometheusHandler::do_query(&instance, &query, ctx.clone())
            .await
            .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, err.status_code());

        for sql in [
            "SELECT * FROM physical_metric",
            "TQL EVAL (0, 10, '5s') physical_metric",
            "INSERT INTO target SELECT * FROM physical_metric",
        ] {
            let mut results = instance.do_query_inner(sql, ctx.clone()).await;
            assert_eq!(1, results.len(), "{sql}");
            let err = results.remove(0).unwrap_err();
            assert_eq!(StatusCode::PermissionDenied, err.status_code(), "{sql}");
        }
        let err = LogQueryHandler::query(
            &instance,
            LogQuery {
                table: TableName::new("greptime", "public", physical_table),
                ..Default::default()
            },
            ctx.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, err.status_code());
        let err = instance
            .do_describe_inner(parse_one_sql("SELECT * FROM physical_metric"), ctx.clone())
            .await
            .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, err.status_code());

        let request = ReadRequest {
            queries: vec![RemoteQuery {
                matchers: vec![LabelMatcher {
                    r#type: PromMatcherType::Eq as i32,
                    name: servers::prom_store::METRIC_NAME_LABEL.to_string(),
                    value: physical_table.to_string(),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let Err(err) = PromStoreProtocolHandler::read(&instance, request, ctx.clone()).await else {
            panic!("physical remote-read target must be rejected");
        };
        assert_eq!(StatusCode::PermissionDenied, err.status_code());

        let err = PrometheusHandler::query_label_values(
            &instance,
            physical_table.to_string(),
            "host".to_string(),
            vec![],
            SystemTime::UNIX_EPOCH,
            SystemTime::UNIX_EPOCH,
            &ctx,
        )
        .await
        .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, err.status_code());

        Ok(())
    }

    #[tokio::test]
    async fn test_non_exact_query_discovery_keeps_denied_targets_for_batch_check() -> TestResult<()>
    {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RejectCombinedTargets(&[
            "static_target",
            "denied",
            "target",
        ])));
        let instance = test_instance_with_plugins_and_metric_names(
            test_logical_table(1024, "denied")?,
            test_logical_table(1025, "target")?,
            plugins,
            Some(test_metric_names_table(&[
                ("denied", "on_physical_table=physical_metric"),
                ("target", "on_physical_table=physical_metric"),
            ])),
        )
        .await?;
        let ctx = test_query_ctx(1);

        let names = instance
            .query_metric_names(
                vec![Matcher::new(MatchOp::NotEqual, "__name__", "")],
                "public",
                &ctx,
            )
            .await
            .unwrap();
        assert_eq!(2, names.len());
        let queries = names
            .iter()
            .map(|name| {
                ParsedPromQuery::parse(metric_range_query(&format!("static_target + {name}")), &ctx)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let error = instance
            .check_query_permission_parsed(&queries, &ctx)
            .await
            .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, error.status_code());
        Ok(())
    }

    #[tokio::test]
    async fn test_discovery_expansion_limit_rejects_instead_of_truncating() -> TestResult<()> {
        let names = (0..=MAX_METRICS_NUM)
            .map(|i| format!("metric_{i}"))
            .collect::<Vec<_>>();
        let rows = names
            .iter()
            .map(|name| (name.as_str(), "on_physical_table=physical_metric"))
            .collect::<Vec<_>>();
        let instance = test_instance_with_plugins_and_metric_names(
            test_logical_table(1024, "metric_0")?,
            test_logical_table(1025, "target")?,
            Plugins::new(),
            Some(test_metric_names_table(&rows)),
        )
        .await?;
        let ctx = test_query_ctx(1);
        let names = instance
            .query_metric_names(
                vec![Matcher::new(MatchOp::NotEqual, "__name__", "metric_0")],
                "public",
                &ctx,
            )
            .await
            .unwrap();
        assert_eq!(MAX_METRICS_NUM, names.len());
        let error = instance
            .query_metric_names(
                vec![Matcher::new(MatchOp::NotEqual, "__name__", "")],
                "public",
                &ctx,
            )
            .await
            .unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, error.status_code());
        assert!(error.output_msg().contains(&MAX_METRICS_NUM.to_string()));
        Ok(())
    }

    #[tokio::test]
    async fn test_discovery_fails_closed_on_missing_physical_binding() -> TestResult<()> {
        let instance =
            test_metric_discovery_instance(Arc::new(RejectUnresolvedPermissionChecker)).await?;
        let absent = [PermissionTableTarget::new(
            "greptime",
            "public",
            "missing_metric",
        )];
        assert_eq!(
            None,
            instance.discovery_narthex_table(&absent).await.unwrap()
        );
        let missing_owner = [PermissionTableTarget::new(
            "greptime",
            "public",
            "cpu_usage",
        )];
        let error = instance
            .discovery_narthex_table(&missing_owner)
            .await
            .unwrap_err();
        assert_eq!(StatusCode::Unexpected, error.status_code());
        Ok(())
    }

    /// `info` reads `target_info` without naming it. With a label selector the query used to be
    /// answered as a discovery over the tables the caller may read, which never named it either.
    #[tokio::test]
    async fn test_info_query_checks_the_info_table() -> TestResult<()> {
        struct DenyInfoTable;

        impl PermissionChecker for DenyInfoTable {
            fn check_permission(
                &self,
                _user_info: UserInfoRef,
                _req: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn check_permission_with_table_targets(
                &self,
                _user_info: UserInfoRef,
                _req: PermissionReq,
                targets: PermissionTableTargets,
                _current_schema: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                let reject = match targets {
                    PermissionTableTargets::Unresolved => true,
                    PermissionTableTargets::Resolved(targets) => {
                        targets.iter().any(|target| target.table == "target_info")
                    }
                };
                Ok(if reject {
                    PermissionResp::Reject
                } else {
                    PermissionResp::Allow
                })
            }
        }

        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(DenyInfoTable));
        let instance = test_instance_with_plugins_and_metric_names(
            test_logical_table(1024, "target_info")?,
            test_logical_table(1025, "target")?,
            plugins,
            None,
        )
        .await?;
        let ctx = Arc::new(
            QueryContextBuilder::default()
                .channel(Channel::Mysql)
                .conn_info(ConnInfo::new(None, Channel::Mysql))
                .extensions(HashMap::from([(
                    query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY.to_string(),
                    "true".to_string(),
                )]))
                .build(),
        );

        for promql in [
            "info(target)",
            r#"info(target, {version="v1"})"#,
            "quantile(scalar(info(target)), target)",
            r#"quantile(scalar(info(target, {version="v1"})), target)"#,
            // Not a shape that reads `target_info`, and not a discovery either: unresolved.
            r#"info(target, {__schema__="public", version="v1"})"#,
        ] {
            let query = PromQuery {
                query: promql.to_string(),
                ..Default::default()
            };
            let err = PrometheusHandler::do_query(&instance, &query, ctx.clone())
                .await
                .unwrap_err();
            assert_eq!(StatusCode::PermissionDenied, err.status_code(), "{promql}");
        }

        Ok(())
    }

    #[test]
    fn test_should_track_statement_process() {
        assert!(should_track_statement_process(&parse_one_sql(
            "SELECT * FROM demo"
        )));
        assert!(should_track_statement_process(&parse_one_sql(
            "INSERT INTO demo SELECT * FROM source"
        )));
        assert!(!should_track_statement_process(&parse_one_sql(
            "INSERT INTO demo VALUES (1)"
        )));
        assert!(!should_track_statement_process(&parse_one_sql(
            "INSERT INTO demo VALUES (now())"
        )));
    }

    #[test]
    fn test_should_track_plan_process() {
        let select_stmt = parse_one_sql("SELECT * FROM demo");
        let insert_select_stmt = parse_one_sql("INSERT INTO demo SELECT * FROM source");
        let insert_values_stmt = parse_one_sql("INSERT INTO demo VALUES (now())");

        let empty_plan = LogicalPlanBuilder::empty(false).build().unwrap();
        assert!(should_track_plan_process(Some(&select_stmt), &empty_plan));
        assert!(should_track_plan_process(
            Some(&insert_select_stmt),
            &insert_dml_plan()
        ));
        assert!(!should_track_plan_process(
            Some(&insert_values_stmt),
            &insert_dml_plan()
        ));
        assert!(!should_track_plan_process(None, &insert_dml_plan()));
    }

    #[tokio::test]
    async fn test_exemplar_physical_target_and_missing_schema() -> TestResult<()> {
        use servers::exemplar::query::Query as ExemplarQuery;

        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RejectUnresolvedPermissionChecker));
        let instance = test_instance_with_plugins(
            test_physical_table(1024, "physical_metric")?,
            test_table(1025, "target")?,
            plugins,
        )
        .await?;
        let query = async |schema: &str| {
            let query = ExemplarQuery::parse("physical_metric".into(), "0", "1", schema).unwrap();
            instance.query_exemplars(query, QueryContext::arc()).await
        };
        assert_eq!(
            query("public").await.unwrap_err().status_code(),
            StatusCode::PermissionDenied
        );
        assert!(query("missing").await.unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_pre_write_exemplars_empty_physical_table() -> TestResult<()> {
        use std::collections::BTreeMap;
        use std::sync::Mutex;

        use operator::insert::{Exemplar, ExemplarBatch};
        use servers_api::http::prom_store::PHYSICAL_TABLE_PARAM;

        struct RecordingChecker {
            seen: Arc<Mutex<Vec<String>>>,
        }

        impl PermissionChecker for RecordingChecker {
            fn check_permission(
                &self,
                _user_info: UserInfoRef,
                _req: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn check_permission_with_table_targets(
                &self,
                _user_info: UserInfoRef,
                _req: PermissionReq,
                targets: PermissionTableTargets,
                _current_schema: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                let PermissionTableTargets::Resolved(targets) = targets else {
                    return Ok(PermissionResp::Reject);
                };
                let mut seen = self.seen.lock().unwrap();
                let mut denied = false;
                for target in targets {
                    if target.table == "denied" {
                        denied = true;
                    }
                    seen.push(target.table);
                }
                Ok(if denied {
                    PermissionResp::Reject
                } else {
                    PermissionResp::Allow
                })
            }
        }

        let seen = Arc::new(Mutex::new(Vec::new()));
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RecordingChecker { seen: seen.clone() }));
        let instance = test_instance_with_plugins(
            test_physical_table(1024, "physical_metric")?,
            test_logical_table(1025, "target")?,
            plugins,
        )
        .await?;

        let mut ctx = QueryContext::with("greptime", "public");
        ctx.set_extension(PHYSICAL_TABLE_PARAM, "");
        let ctx = Arc::new(ctx);

        let batch = |metric: &str| {
            ExemplarBatch::try_new(vec![Exemplar {
                metric: metric.into(),
                series_labels: Arc::new(BTreeMap::new()),
                timestamp: 1,
                value: 1.0,
                labels: BTreeMap::new(),
            }])
            .unwrap()
        };

        // Existing logical metric routes to its physical backing's exemplar table.
        PromStoreProtocolHandler::pre_write_exemplars(&instance, &batch("target"), ctx.clone())
            .await
            .unwrap();
        assert_eq!(
            std::mem::take(&mut *seen.lock().unwrap()),
            vec![
                "target".to_string(),
                "physical_metric_metrics_exemplar".to_string()
            ]
        );

        // Unauthorized missing metric fails permission check without passing `_metrics_exemplar`.
        let err =
            PromStoreProtocolHandler::pre_write_exemplars(&instance, &batch("denied"), ctx.clone())
                .await
                .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::PermissionDenied);
        assert_eq!(
            std::mem::take(&mut *seen.lock().unwrap()),
            vec!["denied".to_string()]
        );

        // Authorized missing metric fails with InvalidTableName without passing `_metrics_exemplar`.
        let err = PromStoreProtocolHandler::pre_write_exemplars(
            &instance,
            &batch("missing"),
            ctx.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert!(
            err.output_msg().contains("Invalid table name"),
            "{}",
            err.output_msg()
        );
        assert_eq!(
            std::mem::take(&mut *seen.lock().unwrap()),
            vec!["missing".to_string()]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_exemplar_slow_query() -> TestResult<()> {
        use servers::exemplar::query::Query as ExemplarQuery;

        for invalid_destination in [false, true] {
            let table_name = if invalid_destination {
                "physical_metric_metrics_exemplar"
            } else {
                "source"
            };
            let mut instance = test_instance_with_tables(
                test_table(1024, table_name)?,
                test_logical_table(1025, "target")?,
            )
            .await?;
            let recorder = Arc::new(RecordingSlowQueryEventRecorder::default());
            instance.slow_query_recorder = recorder.clone();
            instance.slow_query_options.sample_ratio = 1.0;
            instance.slow_query_options.record_type = SlowQueriesRecordType::SystemTable;

            for (enabled, threshold, should_record) in [
                (true, Duration::ZERO, true),
                (false, Duration::ZERO, false),
                (true, Duration::from_secs(3600), false),
            ] {
                instance.slow_query_options.enable = enabled;
                instance.slow_query_options.threshold = threshold;
                let query =
                    ExemplarQuery::parse("target".into(), "-0.001", "0.001", "public").unwrap();
                let result = instance.query_exemplars(query, QueryContext::arc()).await;
                if invalid_destination {
                    assert_eq!(
                        result.unwrap_err().status_code(),
                        StatusCode::InvalidArguments
                    );
                } else {
                    assert!(result.unwrap().is_empty());
                }

                let queries = std::mem::take(&mut *recorder.queries.lock().unwrap());
                let expected = if should_record {
                    vec!["query_exemplars(target, start_ns=-1000000, end_ns=1999999)"]
                } else {
                    vec![]
                };
                assert_eq!(
                    queries, expected,
                    "invalid_destination={invalid_destination}, enabled={enabled}, threshold={threshold:?}"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_insert_select_slow_query() -> TestResult<()> {
        let mut instance =
            test_instance_with_tables(test_table(1024, "source")?, test_table(1025, "target")?)
                .await?;
        let recorder = Arc::new(RecordingSlowQueryEventRecorder::default());
        instance.slow_query_recorder = recorder.clone();
        let sql = "INSERT INTO target SELECT * FROM source";

        for prepared in [false, true] {
            for (enabled, threshold, should_record) in [
                (true, Duration::ZERO, true),
                (false, Duration::ZERO, false),
                (true, Duration::from_secs(3600), false),
            ] {
                instance.slow_query_options.enable = enabled;
                instance.slow_query_options.threshold = threshold;
                let output =
                    execute_sql_maybe_prepared(&instance, sql, test_query_ctx(42), prepared)
                        .await?;
                assert!(matches!(output.data, OutputData::AffectedRows(0)));

                let queries = std::mem::take(&mut *recorder.queries.lock().unwrap());
                let expected = if should_record { vec![sql] } else { vec![] };
                assert_eq!(
                    queries, expected,
                    "prepared={prepared}, enabled={enabled}, threshold={threshold:?}"
                );
            }
        }

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_insert_select_is_visible_in_show_processlist() -> TestResult<()> {
        let insert_sql = "INSERT INTO target SELECT * FROM source";
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let (finish_tx, finish_rx) = oneshot::channel();
        let interceptor = Arc::new(BlockingInsertSelectInterceptor::new(started_tx, finish_rx));
        let instance = Arc::new(test_instance_with_insert_select_interceptor(interceptor).await?);

        let insert_task = tokio::spawn({
            let instance = instance.clone();
            async move { execute_one_sql(&instance, insert_sql, test_query_ctx(4242)).await }
        });

        tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
            .await
            .context(InsertStartTimeoutSnafu)?
            .context(InsertStartChannelClosedSnafu)?;

        let output = execute_one_sql(&instance, "SHOW PROCESSLIST", test_query_ctx(43)).await?;
        let process_list = output.data.pretty_print().await;
        assert!(
            process_list.contains(insert_sql),
            "process list did not contain running insert:\n{process_list}"
        );

        finish_tx
            .send(())
            .map_err(|_| ReleaseBlockedInsertSnafu.build())?;
        insert_task.await.context(InsertTaskPanicSnafu)??;

        Ok(())
    }

    #[tokio::test]
    async fn test_show_processlist_catalog_scope() -> TestResult<()> {
        let instance =
            test_instance_with_tables(test_table(1024, "source")?, test_table(1025, "target")?)
                .await?;
        let _current_catalog = instance.process_manager().register_query(
            "greptime".to_string(),
            vec!["public".to_string()],
            "current_catalog_query".to_string(),
            String::new(),
            None,
            None,
        );
        let _other_catalog = instance.process_manager().register_query(
            "other".to_string(),
            vec!["public".to_string()],
            "other_catalog_query".to_string(),
            String::new(),
            None,
            None,
        );

        for sql in ["SHOW PROCESSLIST", "SHOW FULL PROCESSLIST"] {
            let output = execute_one_sql(&instance, sql, test_query_ctx(43)).await?;
            let process_list = output.data.pretty_print().await;
            assert!(
                process_list.contains("current_catalog_query"),
                "{process_list}"
            );
            assert!(
                !process_list.contains("other_catalog_query"),
                "{process_list}"
            );

            let admin_ctx = test_query_ctx(44);
            admin_ctx.set_current_user(Arc::new(AdminUserInfo));
            let output = execute_one_sql(&instance, sql, admin_ctx).await?;
            let process_list = output.data.pretty_print().await;
            assert!(
                process_list.contains("current_catalog_query"),
                "{process_list}"
            );
            assert!(
                process_list.contains("other_catalog_query"),
                "{process_list}"
            );
        }

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_kill_query_cancels_insert_select() -> TestResult<()> {
        assert_kill_cancels_insert_select("KILL QUERY 4242").await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_kill_process_id_cancels_insert_select() -> TestResult<()> {
        assert_kill_cancels_insert_select("KILL 'test-frontend/4242'").await
    }

    async fn assert_kill_cancels_insert_select(kill_sql: &str) -> TestResult<()> {
        let insert_sql = "INSERT INTO target SELECT * FROM source";
        let (source_polled_tx, source_polled_rx) = oneshot::channel();
        let instance = Arc::new(
            test_instance_with_tables(
                pending_table(1024, "source", source_polled_tx)?,
                test_table(1025, "target")?,
            )
            .await?,
        );

        let insert_task = tokio::spawn({
            let instance = instance.clone();
            async move { execute_one_sql(&instance, insert_sql, test_query_ctx(4242)).await }
        });

        tokio::time::timeout(Duration::from_secs(5), source_polled_rx)
            .await
            .context(SourcePollTimeoutSnafu)?
            .context(SourcePollChannelClosedSnafu)?;

        let output = execute_one_sql(&instance, kill_sql, test_query_ctx(43)).await?;
        assert!(matches!(output.data, OutputData::AffectedRows(1)));

        let insert_result = tokio::time::timeout(Duration::from_secs(5), insert_task)
            .await
            .context(InsertTaskTimeoutSnafu)?
            .context(InsertTaskPanicSnafu)?;
        let err = match insert_result {
            Ok(_) => return InsertSelectNotCancelledSnafu.fail(),
            Err(TestError::ExecuteSql { source, .. }) => source,
            Err(err) => return Err(err),
        };
        assert_eq!(StatusCode::Cancelled, err.status_code());

        let output = execute_one_sql(&instance, "SHOW PROCESSLIST", test_query_ctx(43)).await?;
        let process_list = output.data.pretty_print().await;
        assert!(
            !process_list.contains(insert_sql),
            "process list still contains killed insert:\n{process_list}"
        );

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_insert_select_timeout_depends_on_channel() -> TestResult<()> {
        let insert_sql = "INSERT INTO target SELECT * FROM source";
        for prepared in [false, true] {
            for channel in [Channel::Postgres, Channel::Mysql] {
                let (source_polled_tx, source_polled_rx) = oneshot::channel();
                let instance = Arc::new(
                    test_instance_with_tables(
                        pending_table(1024, "source", source_polled_tx)?,
                        test_table(1025, "target")?,
                    )
                    .await?,
                );
                let query_ctx = Arc::new(
                    QueryContextBuilder::default()
                        .channel(channel)
                        .conn_info(ConnInfo::new(None, channel))
                        .process_id(4242)
                        .build(),
                );
                query_ctx.set_query_timeout(Duration::from_millis(100));

                let insert_task = tokio::spawn({
                    let instance = instance.clone();
                    async move {
                        execute_sql_maybe_prepared(&instance, insert_sql, query_ctx, prepared).await
                    }
                });
                // MySQL enforces the session timeout on read-only statements only. Postgres may time
                // out before the source is polled, so only MySQL waits for the scan to start.
                if channel == Channel::Mysql {
                    tokio::time::timeout(Duration::from_secs(5), source_polled_rx)
                        .await
                        .context(SourcePollTimeoutSnafu)?
                        .context(SourcePollChannelClosedSnafu)?;
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    assert!(!insert_task.is_finished(), "prepared={prepared}");
                    let output =
                        execute_one_sql(&instance, "KILL QUERY 4242", test_query_ctx(43)).await?;
                    assert!(matches!(output.data, OutputData::AffectedRows(1)));
                }

                let insert_result = tokio::time::timeout(Duration::from_secs(5), insert_task)
                    .await
                    .context(InsertTaskTimeoutSnafu)?
                    .context(InsertTaskPanicSnafu)?;
                let Err(TestError::ExecuteSql { source: err, .. }) = insert_result else {
                    return InsertSelectNotCancelledSnafu.fail();
                };
                assert!(
                    matches!(
                        (channel, &err),
                        (Channel::Postgres, Error::StatementTimeout { .. })
                            | (Channel::Mysql, Error::Cancelled { .. })
                    ),
                    "prepared={prepared}: {err:?}"
                );

                let output =
                    execute_one_sql(&instance, "SHOW PROCESSLIST", test_query_ctx(43)).await?;
                let process_list = output.data.pretty_print().await;
                assert!(!process_list.contains(insert_sql), "{process_list}");
            }
        }

        Ok(())
    }

    fn insert_dml_plan() -> LogicalPlan {
        let schema = SchemaRef::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            true,
        )]));
        let target = Arc::new(LogicalTableSource::new(schema));
        let input = LogicalPlanBuilder::empty(false).build().unwrap();

        LogicalPlanBuilder::insert_into(input, "demo", target, InsertOp::Append)
            .unwrap()
            .build()
            .unwrap()
    }

    #[test]
    fn test_exec_validation() {
        let query_ctx = QueryContext::arc();
        let plugins: Plugins = Plugins::new();
        plugins.insert(QueryOptions {
            disallow_cross_catalog_query: true,
        });

        let sql = r#"
        SELECT * FROM demo;
        EXPLAIN SELECT * FROM demo;
        CREATE DATABASE test_database;
        SHOW DATABASES;
        "#;
        let stmts = parse_stmt(sql, &GreptimeDbDialect {}).unwrap();
        assert_eq!(stmts.len(), 4);
        for stmt in stmts {
            let re = check_permission(plugins.clone(), &stmt, &query_ctx);
            re.unwrap();
        }

        let sql = r#"
        SHOW CREATE TABLE demo;
        ALTER TABLE demo ADD COLUMN new_col INT;
        "#;
        let stmts = parse_stmt(sql, &GreptimeDbDialect {}).unwrap();
        assert_eq!(stmts.len(), 2);
        for stmt in stmts {
            let re = check_permission(plugins.clone(), &stmt, &query_ctx);
            re.unwrap();
        }

        fn replace_test(template_sql: &str, plugins: Plugins, query_ctx: &QueryContextRef) {
            // test right
            let right = vec![("", ""), ("", "public."), ("greptime.", "public.")];
            for (catalog, schema) in right {
                let sql = do_fmt(template_sql, catalog, schema);
                do_test(&sql, plugins.clone(), query_ctx, true);
            }

            let wrong = vec![
                ("wrongcatalog.", "public."),
                ("wrongcatalog.", "wrongschema."),
            ];
            for (catalog, schema) in wrong {
                let sql = do_fmt(template_sql, catalog, schema);
                do_test(&sql, plugins.clone(), query_ctx, false);
            }
        }

        fn do_fmt(template: &str, catalog: &str, schema: &str) -> String {
            let vars = HashMap::from([
                ("catalog".to_string(), catalog),
                ("schema".to_string(), schema),
            ]);
            template.format(&vars).unwrap()
        }

        fn do_test(sql: &str, plugins: Plugins, query_ctx: &QueryContextRef, is_ok: bool) {
            let stmt = &parse_stmt(sql, &GreptimeDbDialect {}).unwrap()[0];
            let re = check_permission(plugins, stmt, query_ctx);
            if is_ok {
                re.unwrap();
            } else {
                assert!(re.is_err());
            }
        }

        // test insert
        let sql = "INSERT INTO {catalog}{schema}monitor(host) VALUES ('host1');";
        replace_test(sql, plugins.clone(), &query_ctx);

        // test create table
        let sql = r#"CREATE TABLE {catalog}{schema}demo(
                            host STRING,
                            ts TIMESTAMP,
                            TIME INDEX (ts),
                            PRIMARY KEY(host)
                        ) engine=mito;"#;
        replace_test(sql, plugins.clone(), &query_ctx);

        // test drop table
        let sql = "DROP TABLE {catalog}{schema}demo;";
        replace_test(sql, plugins.clone(), &query_ctx);

        // test undrop table
        #[cfg(feature = "enterprise")]
        {
            let sql = "UNDROP TABLE {catalog}{schema}demo;";
            replace_test(sql, plugins.clone(), &query_ctx);
        }

        // test show tables
        let sql = "SHOW TABLES FROM public";
        let stmt = parse_stmt(sql, &GreptimeDbDialect {}).unwrap();
        check_permission(plugins.clone(), &stmt[0], &query_ctx).unwrap();

        let sql = "SHOW TABLES FROM private";
        let stmt = parse_stmt(sql, &GreptimeDbDialect {}).unwrap();
        let re = check_permission(plugins.clone(), &stmt[0], &query_ctx);
        assert!(re.is_ok());

        // test describe table
        let sql = "DESC TABLE {catalog}{schema}demo;";
        replace_test(sql, plugins.clone(), &query_ctx);

        let comment_flow_cases = [
            ("COMMENT ON FLOW my_flow IS 'comment';", true),
            ("COMMENT ON FLOW greptime.my_flow IS 'comment';", true),
            ("COMMENT ON FLOW wrongcatalog.my_flow IS 'comment';", false),
        ];
        for (sql, is_ok) in comment_flow_cases {
            let stmt = &parse_stmt(sql, &GreptimeDbDialect {}).unwrap()[0];
            let result = check_permission(plugins.clone(), stmt, &query_ctx);
            assert_eq!(result.is_ok(), is_ok);
        }

        let show_flow_cases = [
            ("SHOW CREATE FLOW my_flow;", true),
            ("SHOW CREATE FLOW greptime.my_flow;", true),
            ("SHOW CREATE FLOW wrongcatalog.my_flow;", false),
        ];
        for (sql, is_ok) in show_flow_cases {
            let stmt = &parse_stmt(sql, &GreptimeDbDialect {}).unwrap()[0];
            let result = check_permission(plugins.clone(), stmt, &query_ctx);
            assert_eq!(result.is_ok(), is_ok);
        }
    }

    /// A `DropView` DDL sent through the direct gRPC ingress must return an error
    /// (e.g. table not found) instead of panicking on `todo!()`.
    #[tokio::test]
    async fn qx_152_drop_view_via_grpc_ddl_returns_error_not_panic() -> TestResult<()> {
        let instance =
            test_instance_with_tables(test_table(1024, "source")?, test_table(1025, "target")?)
                .await?;

        let request = api::v1::greptime_request::Request::Ddl(api::v1::DdlRequest {
            expr: Some(api::v1::ddl_request::Expr::DropView(
                api::v1::DropViewExpr {
                    catalog_name: String::new(),
                    schema_name: String::new(),
                    view_name: "non_existent_view".to_string(),
                    view_id: None,
                    drop_if_exists: false,
                },
            )),
        });

        let result = servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            request,
            QueryContext::arc(),
        )
        .await;

        let err = match result {
            Ok(_) => panic!("DropView DDL request must return an error instead of panicking"),
            Err(err) => err,
        };
        assert_eq!(
            err.status_code(),
            StatusCode::TableNotFound,
            "dropping a non-existent view without IF EXISTS must report TableNotFound, got {err}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn logical_ddl_validates_and_authorizes_rewritten_batch_before_submission()
    -> TestResult<()> {
        struct Rewrite(&'static str);
        impl SqlQueryInterceptor for Rewrite {
            type Error = Error;
            fn pre_parsing<'a>(
                &self,
                query: &'a str,
                _: QueryContextRef,
            ) -> Result<std::borrow::Cow<'a, str>> {
                Ok(if self.0 == "sql_bytes" {
                    std::borrow::Cow::Owned(format!("{query}{}", " ".repeat(1024 * 1024 + 1)))
                } else {
                    std::borrow::Cow::Borrowed(query)
                })
            }
            fn pre_execute(
                &self,
                statement: Option<&Statement>,
                _: Option<&LogicalPlan>,
                _: QueryContextRef,
            ) -> Result<()> {
                ensure!(
                    !(self.0 == "pre_execute"
                        && matches!(statement,
                    Some(Statement::CreateTable(create)) if create.name.to_string() == "allowed2")),
                    InvalidSqlSnafu {
                        err_msg: "second member rejected by interceptor"
                    }
                );
                Ok(())
            }
            fn post_parsing(
                &self,
                mut statements: Vec<Statement>,
                _: QueryContextRef,
            ) -> Result<Vec<Statement>> {
                match self.0 {
                    "target" => {
                        statements[1] = parse_one_sql(
                            "CREATE TABLE denied (ts TIMESTAMP TIME INDEX) ENGINE=metric WITH (on_physical_table='phy')",
                        )
                    }
                    "count" => statements = (0..129).map(|i| parse_one_sql(&format!(
                        "CREATE TABLE allowed_{i} (ts TIMESTAMP TIME INDEX) ENGINE=metric WITH (on_physical_table='phy')"
                    ))).collect(),
                    "type" => statements[1] = parse_one_sql("SELECT 1"),
                    "secret_bytes" | "array_bytes" | "small_option" => {
                        if let Statement::CreateTable(create) = &mut statements[1] {
                            let value = "x".repeat(if self.0 == "small_option" { 10 } else { 2 * 1024 * 1024 });
                            if self.0 == "array_bytes" {
                                create.options.insert_options("non_scalar", vec![value.as_str()].into());
                            } else {
                                create.options.insert("secret_access_key".to_string(), value);
                            }
                        }
                    }
                    "partition_shape" => {
                        if let Statement::CreateTable(create) = &mut statements[1] {
                            create.partitions = Some(sql::statements::create::Partitions {
                                column_list: vec![],
                                exprs: vec![sqlparser::ast::Expr::Identifier(sqlparser::ast::Ident::new("hidden"))],
                            });
                        }
                    }
                    "vector_hidden" => {
                        statements[1] = parse_one_sql("CREATE TABLE allowed2 (ts TIMESTAMP TIME INDEX, v VECTOR(3)) ENGINE=metric WITH (on_physical_table='phy')");
                        if let Statement::CreateTable(create) = &mut statements[1] {
                            create.columns[1].column_def.options.push(sqlparser::ast::ColumnOptionDef {
                                name: None,
                                option: sqlparser::ast::ColumnOption::Comment("private-value".repeat(200_000)),
                            });
                        }
                    }
                    mode if mode.starts_with("fulltext_") || mode.starts_with("skipping_")
                        || mode.starts_with("inverted_") || mode.starts_with("vector_") => {
                        if let Statement::CreateTable(create) = &mut statements[1] {
                            let (kind, value_type) = mode.split_once('_').unwrap();
                            let value = "x".repeat(if value_type == "small" { 10 } else { 2 * 1024 * 1024 });
                            let extensions = &mut create.columns[1].extensions;
                            let options = match kind {
                                "fulltext" => &mut extensions.fulltext_index_options,
                                "skipping" => &mut extensions.skipping_index_options,
                                "inverted" => &mut extensions.inverted_index_options,
                                _ => &mut extensions.vector_options,
                            }.get_or_insert_default();
                            if kind == "vector" {
                                options.insert("dim".to_string(), "3".to_string());
                            }
                            if value_type == "array" {
                                options.insert_options("non_scalar", vec![value.as_str()].into());
                            } else {
                                options.insert("secret_access_key".to_string(), value);
                            }
                        }
                    }
                    "physical_null" | "physical_array" => {
                        let value = if self.0 == "physical_null" { "NULL" } else { "['x']" };
                        statements[1] = parse_one_sql(&format!(
                            "CREATE TABLE allowed2 (ts TIMESTAMP TIME INDEX) ENGINE=metric WITH (on_physical_table='phy', physical_metric_table={value})"
                        ));
                    }
                    "ast_bytes" => {
                        if let Statement::CreateTable(create) = &mut statements[1] {
                            create.name =
                                ObjectName(vec![sqlparser::ast::ObjectNamePart::Identifier(
                                    sqlparser::ast::Ident::new("t".repeat(1024 * 1024)),
                                )]);
                        }
                    }
                    _ => {}
                }
                Ok(statements)
            }
        }
        for mode in [
            "none",
            "target",
            "count",
            "type",
            "sql_bytes",
            "ast_bytes",
            "secret_bytes",
            "array_bytes",
            "small_option",
            "physical_null",
            "physical_array",
            "fulltext_secret",
            "fulltext_array",
            "fulltext_small",
            "skipping_secret",
            "skipping_array",
            "skipping_small",
            "inverted_secret",
            "inverted_array",
            "inverted_small",
            "vector_secret",
            "vector_array",
            "vector_small",
            "vector_hidden",
            "partition_shape",
            "pre_execute",
            "cross_catalog",
            "valid",
        ] {
            let catalog =
                catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
            let executor = Arc::new(MockProcedureExecutor::new(catalog.clone()));
            let plugins = Plugins::new();
            plugins.insert::<PermissionCheckerRef>(Arc::new(RejectUnresolvedPermissionChecker));
            plugins.insert::<SqlQueryInterceptorRef<Error>>(Arc::new(Rewrite(mode)));
            plugins.insert(QueryOptions {
                disallow_cross_catalog_query: mode == "cross_catalog",
            });
            let instance = test_instance_with_catalog_manager(
                catalog,
                test_table(1025, "target")?,
                plugins,
                None,
                executor.clone(),
            )
            .await?;
            let create = |name| {
                format!(
                    "CREATE TABLE {name} (ts TIMESTAMP TIME INDEX, host STRING) ENGINE=metric WITH (on_physical_table='phy')"
                )
            };
            let sql = format!(
                "{};{}",
                create("allowed"),
                create(match mode {
                    "none" => "denied",
                    "cross_catalog" => "other.public.allowed2",
                    _ => "allowed2",
                })
            );
            let result =
                SqlQueryHandler::create_logical_tables(&instance, &sql, QueryContext::arc()).await;
            let submits = matches!(mode, "valid" | "small_option")
                || (mode.ends_with("_small") && !mode.starts_with("vector_"));
            if matches!(mode, "none" | "target") {
                let err = result.unwrap_err();
                assert_eq!(
                    err.status_code(),
                    StatusCode::PermissionDenied,
                    "{mode}: {err}"
                );
            } else {
                assert_eq!(
                    result.unwrap_err().status_code(),
                    match mode {
                        _ if submits => StatusCode::Unsupported,
                        "cross_catalog" => StatusCode::AccessDenied,
                        _ => StatusCode::InvalidArguments,
                    },
                    "{mode}"
                );
            }
            assert_eq!(
                executor.submitted.lock().unwrap().len(),
                usize::from(submits),
                "{mode}"
            );
        }
        Ok(())
    }

    /// `DROP VIEW IF EXISTS` on a missing view through the direct gRPC ingress must
    /// succeed with 0 affected rows (no error, no DDL task submitted), instead of
    /// returning `TableNotFound`.
    #[tokio::test]
    async fn qx_152_drop_view_if_exists_missing_view_via_grpc_ddl_succeeds() -> TestResult<()> {
        let catalog_manager =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
        let procedure_executor = Arc::new(MockProcedureExecutor::new(catalog_manager.clone()));
        let instance = test_instance_with_catalog_manager(
            catalog_manager,
            test_table(1025, "target")?,
            Plugins::new(),
            None,
            procedure_executor.clone() as ProcedureExecutorRef,
        )
        .await?;

        let request = api::v1::greptime_request::Request::Ddl(api::v1::DdlRequest {
            expr: Some(api::v1::ddl_request::Expr::DropView(
                api::v1::DropViewExpr {
                    catalog_name: String::new(),
                    schema_name: String::new(),
                    view_name: "non_existent_view".to_string(),
                    view_id: None,
                    drop_if_exists: true,
                },
            )),
        });

        let result = servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            request,
            QueryContext::arc(),
        )
        .await;

        let output = match result {
            Ok(output) => output,
            Err(err) => {
                panic!("DROP VIEW IF EXISTS on a missing view must succeed, got error: {err}")
            }
        };
        assert!(
            matches!(output.data, OutputData::AffectedRows(0)),
            "DROP VIEW IF EXISTS on a missing view must report 0 affected rows"
        );
        assert!(
            procedure_executor.submitted.lock().unwrap().is_empty(),
            "DROP VIEW IF EXISTS on a missing view must not submit a DDL task"
        );
        Ok(())
    }

    /// A `CREATE VIEW` followed by `DROP VIEW` through the direct gRPC ingress must
    /// succeed end to end: the view is registered in the catalog and then removed.
    #[tokio::test]
    async fn qx_152_drop_existing_view_via_grpc_ddl_succeeds() -> TestResult<()> {
        let catalog_manager =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
        let procedure_executor = Arc::new(MockProcedureExecutor::new(catalog_manager.clone()));
        let instance = test_instance_with_catalog_manager(
            catalog_manager,
            test_table(1025, "target")?,
            Plugins::new(),
            None,
            procedure_executor.clone() as ProcedureExecutorRef,
        )
        .await?;

        // The default "greptime.public" schema must be visible to the kv-backed table
        // metadata manager for `CREATE VIEW`/`CREATE TABLE` to pass validation.
        instance
            .table_metadata_manager()
            .schema_manager()
            .create(
                common_meta::key::schema_name::SchemaNameKey::new("greptime", "public"),
                None,
                true,
            )
            .await
            .unwrap();

        let create_view_request = api::v1::greptime_request::Request::Ddl(api::v1::DdlRequest {
            expr: Some(api::v1::ddl_request::Expr::CreateView(
                api::v1::CreateViewExpr {
                    catalog_name: String::new(),
                    schema_name: String::new(),
                    view_name: "my_view".to_string(),
                    logical_plan: vec![1, 2, 3],
                    create_if_not_exists: false,
                    or_replace: false,
                    table_names: vec![],
                    columns: vec![],
                    plan_columns: vec![],
                    definition: "CREATE VIEW my_view AS SELECT * FROM source".to_string(),
                },
            )),
        });

        let output = match servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            create_view_request,
            QueryContext::arc(),
        )
        .await
        {
            Ok(output) => output,
            Err(err) => panic!("CREATE VIEW via gRPC DDL must succeed, got error: {err}"),
        };
        assert!(
            matches!(output.data, OutputData::AffectedRows(0)),
            "CREATE VIEW via gRPC DDL must report 0 affected rows"
        );

        // The view is registered in the catalog as a view.
        let view = instance
            .catalog_manager()
            .table("greptime", "public", "my_view", None)
            .await
            .unwrap()
            .expect("view should exist after CREATE VIEW");
        assert_eq!(view.table_info().table_type, TableType::View);

        let drop_view_request = api::v1::greptime_request::Request::Ddl(api::v1::DdlRequest {
            expr: Some(api::v1::ddl_request::Expr::DropView(
                api::v1::DropViewExpr {
                    catalog_name: String::new(),
                    schema_name: String::new(),
                    view_name: "my_view".to_string(),
                    view_id: None,
                    drop_if_exists: false,
                },
            )),
        });

        let output = match servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            drop_view_request,
            QueryContext::arc(),
        )
        .await
        {
            Ok(output) => output,
            Err(err) => panic!("DROP VIEW via gRPC DDL must succeed, got error: {err}"),
        };
        assert!(
            matches!(output.data, OutputData::AffectedRows(0)),
            "DROP VIEW via gRPC DDL must report 0 affected rows"
        );

        // The view is gone after the drop.
        assert!(
            instance
                .catalog_manager()
                .table("greptime", "public", "my_view", None)
                .await
                .unwrap()
                .is_none(),
            "view should be removed after DROP VIEW"
        );

        let submitted = procedure_executor.submitted.lock().unwrap();
        assert_eq!(
            submitted.len(),
            2,
            "expected create and drop view tasks, got {submitted:?}"
        );
        assert!(matches!(&submitted[0], DdlTask::CreateView(_)));
        assert!(matches!(&submitted[1], DdlTask::DropView(_)));
        Ok(())
    }

    /// A direct gRPC `CreateTable` whose time index column is not a timestamp must
    /// be rejected with `InvalidArguments` instead of panicking while building the schema.
    #[tokio::test]
    async fn qx_153_create_table_with_non_timestamp_time_index_via_grpc_returns_error()
    -> TestResult<()> {
        let instance =
            test_instance_with_tables(test_table(1024, "source")?, test_table(1025, "target")?)
                .await?;

        let request = api::v1::greptime_request::Request::Ddl(api::v1::DdlRequest {
            expr: Some(api::v1::ddl_request::Expr::CreateTable(
                api::v1::CreateTableExpr {
                    catalog_name: String::new(),
                    schema_name: String::new(),
                    table_name: "demo".to_string(),
                    desc: String::new(),
                    column_defs: vec![api::v1::ColumnDef {
                        name: "host".to_string(),
                        data_type: api::v1::ColumnDataType::String as i32,
                        is_nullable: true,
                        default_constraint: vec![],
                        semantic_type: 0,
                        comment: String::new(),
                        datatype_extension: None,
                        options: None,
                    }],
                    time_index: "host".to_string(),
                    primary_keys: vec![],
                    create_if_not_exists: false,
                    table_options: HashMap::new(),
                    table_id: None,
                    engine: "mito".to_string(),
                },
            )),
        });

        let result = servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            request,
            QueryContext::arc(),
        )
        .await;

        let err = match result {
            Ok(_) => panic!("CreateTable with a non-timestamp time index must be rejected"),
            Err(err) => err,
        };
        assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err}");
        Ok(())
    }

    /// A valid `CREATE TABLE` (timestamp time index) through the direct gRPC ingress
    /// must succeed, guarding that the `validate_create_expr` ingress check doesn't
    /// accidentally reject good requests.
    #[tokio::test]
    async fn qx_153_create_table_with_timestamp_time_index_via_grpc_succeeds() -> TestResult<()> {
        let catalog_manager =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
        let procedure_executor = Arc::new(MockProcedureExecutor::new(catalog_manager.clone()));
        let instance = test_instance_with_catalog_manager(
            catalog_manager,
            test_table(1025, "target")?,
            Plugins::new(),
            None,
            procedure_executor.clone() as ProcedureExecutorRef,
        )
        .await?;

        // The default "greptime.public" schema must be visible to the kv-backed table
        // metadata manager for `CREATE TABLE` to pass validation.
        instance
            .table_metadata_manager()
            .schema_manager()
            .create(
                common_meta::key::schema_name::SchemaNameKey::new("greptime", "public"),
                None,
                true,
            )
            .await
            .unwrap();

        let request = api::v1::greptime_request::Request::Ddl(api::v1::DdlRequest {
            expr: Some(api::v1::ddl_request::Expr::CreateTable(
                api::v1::CreateTableExpr {
                    catalog_name: String::new(),
                    schema_name: String::new(),
                    table_name: "demo".to_string(),
                    desc: String::new(),
                    column_defs: vec![
                        api::v1::ColumnDef {
                            name: "host".to_string(),
                            data_type: api::v1::ColumnDataType::String as i32,
                            is_nullable: true,
                            default_constraint: vec![],
                            semantic_type: 0,
                            comment: String::new(),
                            datatype_extension: None,
                            options: None,
                        },
                        api::v1::ColumnDef {
                            name: "ts".to_string(),
                            data_type: api::v1::ColumnDataType::TimestampMillisecond as i32,
                            is_nullable: true,
                            default_constraint: vec![],
                            semantic_type: 0,
                            comment: String::new(),
                            datatype_extension: None,
                            options: None,
                        },
                    ],
                    time_index: "ts".to_string(),
                    primary_keys: vec![],
                    create_if_not_exists: false,
                    table_options: HashMap::new(),
                    table_id: None,
                    engine: "mito".to_string(),
                },
            )),
        });

        let output = match servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            request,
            QueryContext::arc(),
        )
        .await
        {
            Ok(output) => output,
            Err(err) => panic!("CREATE TABLE via gRPC DDL must succeed, got error: {err}"),
        };
        assert!(
            matches!(output.data, OutputData::AffectedRows(0)),
            "CREATE TABLE via gRPC DDL must report 0 affected rows"
        );

        // The table is registered in the catalog.
        let table = instance
            .catalog_manager()
            .table("greptime", "public", "demo", None)
            .await
            .unwrap()
            .expect("table should exist after CREATE TABLE");
        assert_eq!(table.table_info().table_type, TableType::Base);

        let submitted = procedure_executor.submitted.lock().unwrap();
        assert_eq!(
            submitted.len(),
            1,
            "expected one create table task, got {submitted:?}"
        );
        assert!(matches!(&submitted[0], DdlTask::CreateTable(_)));
        Ok(())
    }

    #[tokio::test]
    async fn test_copy_in_checks_table_permissions() -> TestResult<()> {
        use servers::query_handler::CopyInHandler;

        for source in [
            test_table(1024, "denied")?,
            test_physical_table(1024, "physical")?,
        ] {
            let name = source.table_info().name.clone();
            let plugins = Plugins::new();
            plugins.insert::<PermissionCheckerRef>(Arc::new(RejectUnresolvedPermissionChecker));
            let instance =
                test_instance_with_plugins(source, test_table(1025, "target")?, plugins).await?;
            let ctx = QueryContext::arc();
            assert_permission_denied(
                instance
                    .copy_in_table("greptime", "public", &name, ctx.clone())
                    .await,
            );
            assert!(
                instance
                    .copy_in_table("greptime", "public", "target", ctx.clone())
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(
                instance
                    .copy_in_table("greptime", "public", "missing", ctx)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        Ok(())
    }

    /// COPY FROM STDIN must enforce the same cross-catalog restriction as
    /// SQL INSERT when `disallow_cross_catalog_query` is configured.
    #[tokio::test]
    async fn test_copy_in_cross_catalog_restriction() -> TestResult<()> {
        use catalog::memory::MemoryCatalogManager;
        use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
        use servers::query_handler::CopyInHandler;

        let catalog = MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
        // A table in another catalog.
        catalog.register_catalog_sync("other").unwrap();
        catalog
            .register_schema_sync(catalog::RegisterSchemaRequest {
                catalog: "other".to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
            })
            .unwrap();
        catalog
            .register_table_sync(catalog::RegisterTableRequest {
                catalog: "other".to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "copy_guard".to_string(),
                table_id: 2048,
                table: test_table(2048, "copy_guard")?,
            })
            .unwrap();
        let executor = Arc::new(MockProcedureExecutor::new(catalog.clone()));
        let plugins = Plugins::new();
        plugins.insert(QueryOptions {
            disallow_cross_catalog_query: true,
        });
        let instance = test_instance_with_catalog_manager(
            catalog,
            test_table(1025, "target")?,
            plugins,
            None,
            executor,
        )
        .await?;

        let ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));

        // Cross-catalog COPY is rejected before any data is streamed.
        let err = instance
            .copy_in_table("other", DEFAULT_SCHEMA_NAME, "copy_guard", ctx.clone())
            .await
            .unwrap_err();
        assert!(
            format!("{err:?}").contains("Illegal access to catalog"),
            "{err}"
        );

        // Same-catalog COPY resolves normally.
        let found = instance
            .copy_in_table(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "target", ctx)
            .await
            .unwrap();
        assert!(found.is_some());

        Ok(())
    }

    /// Scope-targeted COPY formats (OTLP logs/traces) run the same
    /// cross-catalog restriction through `copy_in_validate_scope` before
    /// any data is streamed.
    #[tokio::test]
    async fn test_copy_in_validate_scope_cross_catalog_restriction() -> TestResult<()> {
        use catalog::memory::MemoryCatalogManager;
        use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
        use servers::query_handler::CopyInHandler;

        let catalog = MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
        let executor = Arc::new(MockProcedureExecutor::new(catalog.clone()));
        let plugins = Plugins::new();
        plugins.insert(QueryOptions {
            disallow_cross_catalog_query: true,
        });
        let instance = test_instance_with_catalog_manager(
            catalog,
            test_table(1025, "target")?,
            plugins,
            None,
            executor,
        )
        .await?;

        let ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));

        // A target outside the session's catalog is rejected before any
        // data is streamed; a same-catalog schema is not.
        let err = instance
            .copy_in_validate_scope("other", DEFAULT_SCHEMA_NAME, ctx.clone())
            .await
            .unwrap_err();
        assert!(
            format!("{err:?}").contains("Illegal access to catalog"),
            "{err}"
        );
        instance
            .copy_in_validate_scope(DEFAULT_CATALOG_NAME, "other_schema", ctx.clone())
            .await
            .unwrap();

        // Without the restriction every scope validates.
        let plugins = Plugins::new();
        plugins.insert(QueryOptions {
            disallow_cross_catalog_query: false,
        });
        let catalog = MemoryCatalogManager::new_with_table(test_table(1026, "source")?);
        let instance = test_instance_with_catalog_manager(
            catalog.clone(),
            test_table(1027, "target")?,
            plugins,
            None,
            Arc::new(MockProcedureExecutor::new(catalog)),
        )
        .await?;
        instance
            .copy_in_validate_scope("other", DEFAULT_SCHEMA_NAME, ctx)
            .await
            .unwrap();

        Ok(())
    }

    const NATIVE_PROMQL_OPTION: &str = "query.experimental_native_promql";

    /// A frontend whose `public` schema holds two metric-engine logical tables, `cpu_usage` and
    /// `target`, with `checker` as its permission checker.
    async fn test_metric_discovery_instance(checker: PermissionCheckerRef) -> TestResult<Instance> {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker);
        test_instance_with_plugins_and_metric_names(
            test_logical_table(1024, "cpu_usage")?,
            test_logical_table(1025, "target")?,
            plugins,
            None,
        )
        .await
    }

    /// An expression that has to be answered by discovering the schema's metric tables: it names
    /// no exact metric, only a name matcher.
    fn discovery_metric_expr() -> promql_parser::parser::Expr {
        promql_parser::parser::parse(r#"{__name__=~"cpu.*"}"#).unwrap()
    }

    /// The tables a bounded scope allows, sorted so a test can state them.
    fn allowed_tables(scope: &MetricDiscoveryScope) -> Vec<String> {
        let MetricDiscoveryScope::Allowed(allowed) = scope else {
            panic!("expected a table-bounded discovery scope, got {scope:?}");
        };
        let mut tables = allowed
            .iter()
            .map(|target| target.table.clone())
            .collect::<Vec<_>>();
        tables.sort_unstable();
        tables
    }

    /// An instance whose engine-wide native PromQL default is `engine_default`.
    async fn test_instance_with_native_promql_default(
        engine_default: bool,
    ) -> TestResult<Instance> {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let process_manager = Arc::new(ProcessManager::new("native-default".to_string(), None));
        let catalog_manager = catalog::memory::MemoryCatalogManager::with_default_setup();
        catalog_manager.register_process_list_table(process_manager.clone());
        let mut options = FrontendOptions::default();
        options.query.experimental_native_promql = engine_default;
        FrontendBuilder::new(
            options,
            kv_backend.clone(),
            test_cache_registry(kv_backend)?,
            catalog_manager,
            Arc::new(client::client_manager::NodeClients::default()),
            Arc::new(NoopProcedureExecutor),
            process_manager,
        )
        .try_build()
        .await
        .context(BuildFrontendSnafu)
    }

    #[tokio::test]
    async fn test_uses_fused_series_planner_follows_the_stated_value_and_the_default()
    -> TestResult<()> {
        let instance = test_instance_with_native_promql_default(true).await?;
        let ctx = test_query_ctx(1);
        assert!(instance.uses_fused_series_planner(&ctx).await.unwrap());

        let instance = test_instance_with_native_promql_default(false).await?;
        let ctx = test_query_ctx(1);
        assert!(instance.uses_fused_series_planner(&ctx).await.unwrap());

        let mut ctx = test_query_ctx(1);
        ctx.configuration_parameter()
            .set_query_option(NATIVE_PROMQL_OPTION, "true")
            .unwrap();
        assert!(ctx.extension(NATIVE_PROMQL_OPTION).is_none());
        assert!(instance.uses_fused_series_planner(&ctx).await.unwrap());

        Arc::make_mut(&mut ctx)
            .set_extension(NATIVE_PROMQL_OPTION.to_string(), "false".to_string());
        assert!(!instance.uses_fused_series_planner(&ctx).await.unwrap());

        let ctx = test_query_ctx(1);
        ctx.configuration_parameter()
            .set_query_option(NATIVE_PROMQL_OPTION, "false")
            .unwrap();
        assert!(!instance.uses_fused_series_planner(&ctx).await.unwrap());

        Ok(())
    }

    #[tokio::test]
    async fn test_discovery_scope_follows_native_option_precedence() -> TestResult<()> {
        let counter = Arc::new(CountingPermissionChecker::default());
        let instance = test_metric_discovery_instance(counter.clone()).await?;
        let cpu = ["cpu_usage"];
        for (session, request, expected) in [
            (None, None, Some(&cpu[..])),
            (Some("true"), None, Some(&cpu[..])),
            (None, Some("true"), Some(&cpu[..])),
            (Some("false"), Some("true"), Some(&cpu[..])),
            (Some("false"), None, None),
            (None, Some("false"), None),
            (Some("true"), Some("false"), None),
        ] {
            let mut ctx = test_query_ctx(1);
            if let Some(value) = session {
                ctx.configuration_parameter()
                    .set_query_option(NATIVE_PROMQL_OPTION, value)
                    .unwrap();
            }
            if let Some(value) = request {
                Arc::make_mut(&mut ctx)
                    .set_extension(NATIVE_PROMQL_OPTION.to_string(), value.to_string());
            }
            let checks = counter.table_target_checks();
            instance
                .prepare_metric_discovery_scope(&discovery_metric_expr(), &mut ctx)
                .await
                .unwrap();
            assert_eq!(request, ctx.extension(NATIVE_PROMQL_OPTION));
            if let Some(expected) = expected {
                assert_eq!(
                    expected.iter().map(|t| t.to_string()).collect::<Vec<_>>(),
                    allowed_tables(ctx.metric_discovery_scope()),
                    "session={session:?}, request={request:?}"
                );
                assert!(
                    counter.table_target_checks() > checks,
                    "session={session:?}, request={request:?}: discovery must filter by grants"
                );
            } else {
                assert!(matches!(
                    ctx.metric_discovery_scope(),
                    MetricDiscoveryScope::Unrestricted
                ));
                assert_eq!(
                    0,
                    counter.table_target_checks() - checks,
                    "session={session:?}, request={request:?}"
                );
            }
        }
        Ok(())
    }

    /// A checker that decides without table targets needs no bound: there is nothing to narrow.
    #[tokio::test]
    async fn test_discovery_scope_stays_unrestricted_without_table_targets() -> TestResult<()> {
        let instance =
            test_metric_discovery_instance(Arc::new(TargetIndependentPermissionChecker::default()))
                .await?;
        let mut ctx = test_query_ctx(1);

        instance
            .prepare_metric_discovery_scope(&discovery_metric_expr(), &mut ctx)
            .await
            .unwrap();

        assert!(
            matches!(
                ctx.metric_discovery_scope(),
                MetricDiscoveryScope::Unrestricted
            ),
            "got {:?}",
            ctx.metric_discovery_scope()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_discovery_scope_does_not_state_the_native_option() -> TestResult<()> {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RejectUnresolvedPermissionChecker));
        let instance = test_instance_with_plugins_and_metric_names(
            test_logical_table(1024, "denied")?,
            test_logical_table(1025, "target")?,
            plugins,
            None,
        )
        .await?;
        assert!(
            !instance
                .query_engine()
                .engine_state()
                .experimental_native_promql(),
            "the fixture keeps the engine default off"
        );
        let mut ctx = test_query_ctx(1);
        assert!(ctx.extension(NATIVE_PROMQL_OPTION).is_none());

        instance
            .prepare_metric_discovery_scope(&discovery_metric_expr(), &mut ctx)
            .await
            .unwrap();

        assert_eq!(
            Vec::<String>::new(),
            allowed_tables(ctx.metric_discovery_scope()),
            "the denied matching metric is excluded"
        );
        assert!(
            ctx.extension(NATIVE_PROMQL_OPTION).is_none(),
            "computing the scope must not state the option"
        );
        assert_eq!(
            None,
            ctx.effective_query_options()
                .unwrap()
                .get(NATIVE_PROMQL_OPTION),
            "the route stays on the engine default"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_default_multi_discovery_filters_denied_matches() -> TestResult<()> {
        let instance =
            test_metric_discovery_instance(Arc::new(RejectCombinedTargets(&["cpu_usage"]))).await?;
        let expr = promql_parser::parser::parse(
            r#"sum({__name__=~"cpu.*"}) + sum({__name__=~"target.*"})"#,
        )
        .unwrap();
        let mut ctx = test_query_ctx(1);

        let visitor = instance
            .prepare_metric_discovery_scope(&expr, &mut ctx)
            .await
            .unwrap();

        assert_eq!(
            vec!["target".to_string()],
            allowed_tables(ctx.metric_discovery_scope())
        );
        let discovered = visitor
            .discovery_targets(ctx.metric_discovery_scope())
            .unwrap();
        assert_eq!(
            vec![PermissionTableTarget::new("greptime", "public", "target")],
            discovered
        );
        PrometheusHandler::check_query_target_permission(
            &instance,
            PermissionTableTargets::resolved(discovered),
            &ctx,
        )
        .await
        .unwrap();
        Ok(())
    }

    #[tokio::test]
    async fn test_default_discovery_all_denied_is_no_match() -> TestResult<()> {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RejectUnresolvedPermissionChecker));
        let instance = test_instance_with_plugins_and_metric_names(
            test_logical_table(1024, "denied")?,
            test_table(1025, "target")?,
            plugins,
            None,
        )
        .await?;
        let query = metric_range_query(r#"{__name__=~"denied.*"}"#);
        let expr = promql_parser::parser::parse(&query.query).unwrap();
        let mut scope_ctx = test_query_ctx(1);

        instance
            .prepare_metric_discovery_scope(&expr, &mut scope_ctx)
            .await
            .unwrap();
        assert!(allowed_tables(scope_ctx.metric_discovery_scope()).is_empty());

        let rows = promql_rows(&instance, &query, test_query_ctx(2)).await?;
        assert_eq!(0, row_count(&rows));
        Ok(())
    }

    #[tokio::test]
    async fn test_discovery_scope_propagates_checker_errors() -> TestResult<()> {
        struct FailingChecker;

        impl PermissionChecker for FailingChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                _: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                auth::error::InternalStateSnafu {
                    msg: "checker unavailable".to_string(),
                }
                .fail()
            }

            fn uses_table_targets(&self) -> bool {
                true
            }
        }

        let instance = test_metric_discovery_instance(Arc::new(FailingChecker)).await?;
        let mut ctx = test_query_ctx(1);

        let error = instance
            .prepare_metric_discovery_scope(&discovery_metric_expr(), &mut ctx)
            .await
            .unwrap_err();

        assert_eq!(StatusCode::Unexpected, error.status_code());
        Ok(())
    }

    #[tokio::test]
    async fn test_discovery_name_matchers_filter_before_combined_permission() -> TestResult<()> {
        let instance = test_metric_discovery_instance(Arc::new(RejectCombinedTargets(&[
            "cpu_usage",
            "target",
        ])))
        .await?;
        for (selector, expected) in [("cpu.*", vec!["cpu_usage"]), ("missing.*", vec![])] {
            for native in [None, Some("true")] {
                let mut ctx = test_query_ctx(1);
                if let Some(native) = native {
                    ctx.configuration_parameter()
                        .set_query_option(NATIVE_PROMQL_OPTION, native)
                        .unwrap();
                }
                let expr = promql_parser::parser::parse(&format!(r#"{{__name__=~"{selector}"}}"#))
                    .unwrap();
                let visitor = instance
                    .prepare_metric_discovery_scope(&expr, &mut ctx)
                    .await
                    .unwrap();
                assert_eq!(expected, allowed_tables(ctx.metric_discovery_scope()));
                let discovered = visitor
                    .discovery_targets(ctx.metric_discovery_scope())
                    .unwrap();
                PrometheusHandler::check_query_target_permission(
                    &instance,
                    PermissionTableTargets::resolved(discovered),
                    &ctx,
                )
                .await
                .unwrap();
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_multi_discovery_keeps_combined_target_permission() -> TestResult<()> {
        let instance = test_metric_discovery_instance(Arc::new(RejectCombinedTargets(&[
            "cpu_usage",
            "target",
        ])))
        .await?;
        let query = metric_range_query(r#"sum({__name__=~"cpu.*"}) + sum({__name__=~"target.*"})"#);
        for native in [None, Some("true")] {
            let ctx = test_query_ctx(1);
            if let Some(native) = native {
                ctx.configuration_parameter()
                    .set_query_option(NATIVE_PROMQL_OPTION, native)
                    .unwrap();
            }
            let error = PrometheusHandler::do_query(&instance, &query, ctx)
                .await
                .unwrap_err();
            assert_eq!(
                StatusCode::PermissionDenied,
                error.status_code(),
                "native={native:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_param_discovery_scope_excludes_denied_tables() -> TestResult<()> {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RejectCombinedTargets(&["cpu_denied"])));
        let catalog = catalog::memory::MemoryCatalogManager::new_with_table(test_logical_table(
            1024,
            "cpu_allowed",
        )?);
        catalog
            .register_table_sync(catalog::RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "public".to_string(),
                table_name: "cpu_denied".to_string(),
                table_id: 1026,
                table: test_logical_table(1026, "cpu_denied")?,
            })
            .unwrap();
        let instance = test_instance_with_catalog_manager(
            catalog,
            test_logical_table(1025, "target")?,
            plugins,
            None,
            Arc::new(NoopProcedureExecutor),
        )
        .await?;
        let expr =
            promql_parser::parser::parse(r#"quantile(scalar({__name__=~"cpu_.+"}), flat_metric)"#)
                .unwrap();
        for option in [None, Some("true")] {
            let mut ctx = test_query_ctx(1);
            if let Some(option) = option {
                ctx.configuration_parameter()
                    .set_query_option(NATIVE_PROMQL_OPTION, option)
                    .unwrap();
            }

            instance
                .prepare_metric_discovery_scope(&expr, &mut ctx)
                .await
                .unwrap();

            assert_eq!(
                vec!["cpu_allowed".to_string()],
                allowed_tables(ctx.metric_discovery_scope()),
                "option={option:?}"
            );
        }

        Ok(())
    }

    fn catalog_probe_plugins() -> Plugins {
        use datafusion::catalog::TableProvider;
        use datafusion::common::Result as DfResult;
        use datafusion::datasource::empty::EmptyTable;
        use query::query_engine::{TableFunctionArg, TableFunctionBinder, TableFunctionBinderRef};

        struct ViewProbe;

        #[async_trait::async_trait]
        impl TableFunctionBinder for ViewProbe {
            fn supports(&self, name: &str) -> bool {
                name == "view_probe"
            }

            async fn bind(
                &self,
                _: &str,
                _: Vec<TableFunctionArg>,
                _: QueryContextRef,
            ) -> DfResult<Arc<dyn TableProvider>> {
                let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
                Ok(Arc::new(EmptyTable::new(Arc::new(schema))))
            }
        }

        sql::util::register_table_literal_functions(&["view_probe"]);
        let plugins = Plugins::new();
        plugins.insert::<TableFunctionBinderRef>(Arc::new(ViewProbe));
        plugins
    }

    #[tokio::test]
    async fn test_catalog_table_function_flow_rejected_before_submission() -> TestResult<()> {
        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "view_probe")?);
        let executor = Arc::new(MockProcedureExecutor::new(catalog.clone()));
        let instance = test_instance_with_catalog_manager(
            catalog,
            test_table(1025, "target")?,
            catalog_probe_plugins(),
            None,
            executor.clone(),
        )
        .await?;
        let ctx = test_query_ctx(1);
        let plain = "CREATE FLOW f SINK TO target AS SELECT * FROM view_probe('target')";
        let scheduled = "CREATE FLOW g SINK TO target EVAL INTERVAL '10s' AS \
                         SELECT * FROM (SELECT * FROM view_probe('target')) t";
        let Statement::CreateFlow(flow) = parse_one_sql(scheduled) else {
            unreachable!()
        };
        let expr = operator::expr_helper::to_create_flow_task_expr(flow, &ctx).unwrap();
        let request = Request::Ddl(api::v1::DdlRequest {
            expr: Some(api::v1::ddl_request::Expr::CreateFlow(expr)),
        });
        let results = [
            instance.do_query_inner(plain, ctx.clone()).await.remove(0),
            instance
                .do_query_inner(scheduled, ctx.clone())
                .await
                .remove(0),
            instance
                .do_query_inner(
                    "CREATE FLOW pending SINK TO target WITH (defer_on_missing_source = true) \
                     AS WITH t AS (SELECT * FROM view_probe('missing')) SELECT * FROM t",
                    ctx.clone(),
                )
                .await
                .remove(0),
        ];
        let grpc = servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            request,
            ctx.clone(),
        )
        .await;
        assert_eq!(0, executor.submitted.lock().unwrap().len());
        assert_eq!(StatusCode::Unsupported, grpc.unwrap_err().status_code());
        for result in results {
            let err = result.unwrap_err();
            assert_eq!(StatusCode::Unsupported, err.status_code(), "{err:?}");
            assert!(
                err.output_msg()
                    .contains("catalog-bound table functions in CREATE FLOW")
            );
        }

        for sql in [
            "CREATE FLOW h SINK TO target EVAL INTERVAL '10s' AS SELECT * FROM view_probe",
            "CREATE FLOW series SINK TO target WITH (defer_on_missing_source = true) \
             AS SELECT * FROM generate_series(1, 3)",
        ] {
            execute_one_sql(&instance, sql, ctx.clone()).await?;
        }
        assert_eq!(2, executor.submitted.lock().unwrap().len());
        Ok(())
    }

    #[tokio::test]
    async fn test_catalog_table_function_view_rejected_before_persistence() -> TestResult<()> {
        let instance = test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            catalog_probe_plugins(),
        )
        .await?;
        let ctx = test_query_ctx(1);
        let sql = "CREATE VIEW bad_view AS SELECT (SELECT max(v) FROM view_probe('target')) AS v";
        let err = instance
            .do_query_inner(sql, ctx.clone())
            .await
            .remove(0)
            .unwrap_err();
        assert_eq!(StatusCode::Unsupported, err.status_code(), "{err:?}");
        assert!(
            err.output_msg()
                .contains("catalog-bound table functions in CREATE VIEW")
        );
        assert!(
            !instance
                .catalog_manager()
                .table_exists("greptime", "public", "bad_view", Some(&ctx))
                .await
                .unwrap()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_catalog_table_function_select_permission() -> TestResult<()> {
        sql::util::register_table_literal_functions(&["physical_probe"]);
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RejectUnresolvedPermissionChecker));
        let instance = test_instance_with_plugins_and_metric_names(
            test_physical_table(1024, "physical_probe")?,
            test_logical_table(1025, "target")?,
            plugins,
            None,
        )
        .await?;
        let ctx = test_query_ctx(1);
        // The user may read target, not the physical table named like the function.
        instance
            .check_sql_permission(
                &parse_one_sql("SELECT * FROM physical_probe('target')"),
                &ctx,
            )
            .await
            .unwrap();
        for sql in [
            "EXPLAIN SELECT * FROM physical_probe('public.physical_probe')",
            "SELECT * FROM physical_probe('target'), physical_probe",
            "SELECT * FROM physical_probe(concat('tar', 'get'))",
        ] {
            let err = instance
                .check_sql_permission(&parse_one_sql(sql), &ctx)
                .await
                .unwrap_err();
            assert_eq!(StatusCode::PermissionDenied, err.status_code(), "{sql}");
        }
        Ok(())
    }

    /// TQL discovers metrics as the Prometheus handler does: bounded by the tables the statement's
    /// own request may read, and that scope reaches planning. A table the statement names is still
    /// checked by name.
    #[tokio::test]
    async fn test_tql_discovery_is_bounded_by_the_statement_grants() -> TestResult<()> {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RejectUnresolvedPermissionChecker));
        let instance = test_instance_with_plugins_and_metric_names(
            test_logical_table(1024, "denied")?,
            test_logical_table(1025, "target")?,
            plugins,
            None,
        )
        .await?;
        let ctx = test_query_ctx(1);
        ctx.configuration_parameter()
            .set_query_option(NATIVE_PROMQL_OPTION, "true")
            .unwrap();

        for sql in [
            r#"TQL EVAL (0, 10, '5s') {__name__=~".+"}"#,
            r#"TQL EXPLAIN (0, 10, '5s') sum({__name__=~".+"})"#,
            r#"WITH t AS (TQL EVAL (0, 10, '5s') {__name__=~".+"}) SELECT * FROM t"#,
            r#"TQL EVAL (0, 10, '5s') quantile(scalar({__name__=~".+"}), target)"#,
            r#"TQL EVAL (0, 10, '5s') quantile(scalar(topk(scalar({__name__=~".+"}), target)), target)"#,
            r#"TQL EXPLAIN (0, 10, '5s') quantile(scalar({__name__=~".+"}), target)"#,
            r#"WITH t AS (TQL EVAL (0, 10, '5s') quantile(scalar({__name__=~".+"}), target)) SELECT * FROM t"#,
        ] {
            let planning_ctx = instance
                .check_sql_permission(&parse_one_sql(sql), &ctx)
                .await
                .unwrap();
            assert_eq!(
                vec!["target".to_string()],
                allowed_tables(planning_ctx.metric_discovery_scope()),
                "{sql}"
            );
        }

        for sql in [
            r#"TQL EVAL (0, 10, '5s') {__name__=~".+"} + denied"#,
            r#"TQL EVAL (0, 10, '5s') quantile(scalar(denied), target)"#,
            r#"TQL EVAL (0, 10, '5s') quantile(scalar(topk(scalar(target), denied)), target)"#,
        ] {
            let err = instance
                .check_sql_permission(&parse_one_sql(sql), &ctx)
                .await
                .unwrap_err();
            assert_eq!(StatusCode::PermissionDenied, err.status_code(), "{sql}");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_promql_aggregate_parameter_checks_query_targets() -> TestResult<()> {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RejectUnresolvedPermissionChecker));
        let instance = test_instance_with_plugins_and_metric_names(
            test_logical_table(1024, "denied")?,
            test_logical_table(1025, "target")?,
            plugins,
            None,
        )
        .await?;
        let ctx = test_query_ctx(1);

        for promql in [
            "topk(scalar(target), target)",
            "topk(scalar(topk(scalar(target), target)), target)",
        ] {
            let query = PromQuery {
                query: promql.to_string(),
                ..Default::default()
            };
            PrometheusHandler::check_query_permission(&instance, &[query], &ctx)
                .await
                .unwrap();
        }

        for promql in [
            "topk(scalar(denied), target)",
            "topk(scalar(topk(scalar(target), denied)), target)",
        ] {
            let query = PromQuery {
                query: promql.to_string(),
                ..Default::default()
            };
            let err = PrometheusHandler::check_query_permission(&instance, &[query], &ctx)
                .await
                .unwrap_err();
            assert_eq!(StatusCode::PermissionDenied, err.status_code(), "{promql}");
        }

        let query = PromQuery {
            query: "topk(scalar(denied), target)".to_string(),
            ..Default::default()
        };
        let err = PrometheusHandler::do_query(&instance, &query, ctx)
            .await
            .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, err.status_code());

        Ok(())
    }

    /// Automatic and explicit Native TQL both discover only readable logical metrics, so
    /// ordinary tables are not candidates on either route.
    #[tokio::test]
    async fn test_tql_discovery_excludes_ordinary_tables() -> TestResult<()> {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RejectUnresolvedPermissionChecker));
        let catalog = catalog::memory::MemoryCatalogManager::new_with_table(test_logical_table(
            1024,
            "cpu_metric",
        )?);
        for (table_id, table_name) in [
            (1026, "cpu_ordinary"),
            (1027, "denied"),
            (1028, "other_ordinary"),
        ] {
            catalog
                .register_table_sync(catalog::RegisterTableRequest {
                    catalog: "greptime".to_string(),
                    schema: "public".to_string(),
                    table_name: table_name.to_string(),
                    table_id,
                    table: test_table(table_id, table_name)?,
                })
                .with_context(|_| RegisterTableSnafu {
                    table_name: table_name.to_string(),
                })?;
        }
        let instance = test_instance_with_catalog_manager(
            catalog,
            test_logical_table(1025, "target")?,
            plugins,
            None,
            Arc::new(NoopProcedureExecutor),
        )
        .await?;
        let sql = r#"TQL EVAL (0, 10, '5s') {__name__=~"cpu_.*|denied"}"#;
        let statement = parse_one_sql(sql);
        let ctx = test_query_ctx(1);
        let planning_ctx = instance
            .check_sql_permission(&statement, &ctx)
            .await
            .unwrap();
        assert_eq!(
            vec!["cpu_metric".to_string()],
            allowed_tables(planning_ctx.metric_discovery_scope())
        );

        let native_ctx = test_query_ctx(1);
        native_ctx
            .configuration_parameter()
            .set_query_option(NATIVE_PROMQL_OPTION, "true")
            .unwrap();
        let native_planning_ctx = instance
            .check_sql_permission(&parse_one_sql(sql), &native_ctx)
            .await
            .unwrap();
        assert_eq!(
            vec!["cpu_metric".to_string()],
            allowed_tables(native_planning_ctx.metric_discovery_scope())
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_aggregate_parameter_discovery_scope_is_bounded() -> TestResult<()> {
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(RejectUnresolvedPermissionChecker));
        let instance = test_instance_with_plugins_and_metric_names(
            test_logical_table(1024, "denied")?,
            test_logical_table(1025, "target")?,
            plugins,
            None,
        )
        .await?;
        let ctx = test_query_ctx(1);
        ctx.configuration_parameter()
            .set_query_option(NATIVE_PROMQL_OPTION, "true")
            .unwrap();

        for promql in [
            r#"quantile(scalar({__name__=~"target.*"}), target)"#,
            r#"quantile(scalar(topk(scalar({__name__=~"target.*"}), target)), target)"#,
        ] {
            let expr = promql_parser::parser::parse(promql).unwrap();
            let mut expression_ctx = ctx.clone();
            let visitor = instance
                .prepare_metric_discovery_scope(&expr, &mut expression_ctx)
                .await
                .unwrap();
            assert_eq!(
                vec!["target".to_string()],
                allowed_tables(expression_ctx.metric_discovery_scope()),
                "{promql}"
            );
            assert!(
                Instance::validate_metric_discovery_scope(
                    &visitor,
                    &MetricDiscoveryScope::Unavailable
                )
                .is_err(),
                "{promql}"
            );
            assert!(
                Instance::validate_metric_discovery_scope(
                    &visitor,
                    expression_ctx.metric_discovery_scope()
                )
                .is_ok(),
                "{promql}"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_tql_discovery_preserves_sql_table_function_permissions() -> TestResult<()> {
        sql::util::register_table_literal_functions(&["hybrid_probe"]);
        let instance =
            test_metric_discovery_instance(Arc::new(RejectUnresolvedPermissionChecker)).await?;
        let ctx = test_query_ctx(1);
        ctx.configuration_parameter()
            .set_query_option(NATIVE_PROMQL_OPTION, "true")
            .unwrap();

        let metrics = r#"WITH t AS (TQL EVAL (0, 10, '5s') {__name__=~"cpu.*"})"#;
        for sql in [
            format!("{metrics} SELECT * FROM t, hybrid_probe(concat('tar', 'get'))"),
            format!(
                "{metrics}, s AS (SELECT * FROM hybrid_probe(concat('tar', 'get'))) \
                 SELECT * FROM t, s"
            ),
            format!("{metrics} SELECT * FROM t, hybrid_probe('denied')"),
        ] {
            let err = instance
                .check_sql_permission(&parse_one_sql(&sql), &ctx)
                .await
                .unwrap_err();
            assert_eq!(StatusCode::PermissionDenied, err.status_code(), "{sql}");
        }

        let sql = format!("{metrics} SELECT * FROM t, hybrid_probe('target')");
        let planning_ctx = instance
            .check_sql_permission(&parse_one_sql(&sql), &ctx)
            .await
            .unwrap();
        assert_eq!(
            vec!["cpu_usage".to_string()],
            allowed_tables(planning_ctx.metric_discovery_scope())
        );

        Ok(())
    }

    /// A TQL statement discovers only the tables its own SQL request may read, even where a
    /// PromQL grant would also allow one: the HTTP action must not widen what TQL reads.
    #[tokio::test]
    async fn test_tql_discovery_checks_the_statement_request() -> TestResult<()> {
        struct PromqlOnlyDenied;

        impl PermissionChecker for PromqlOnlyDenied {
            fn check_permission(
                &self,
                _user_info: UserInfoRef,
                _req: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn check_permission_with_table_targets(
                &self,
                _user_info: UserInfoRef,
                req: PermissionReq,
                targets: PermissionTableTargets,
                _current_schema: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                let reject = match targets {
                    PermissionTableTargets::Unresolved => true,
                    PermissionTableTargets::Resolved(targets) => {
                        matches!(req, PermissionReq::SqlStatement(_))
                            && targets.iter().any(|target| target.table == "denied")
                    }
                };
                Ok(if reject {
                    PermissionResp::Reject
                } else {
                    PermissionResp::Allow
                })
            }
        }

        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(PromqlOnlyDenied));
        let instance = test_instance_with_plugins_and_metric_names(
            test_logical_table(1024, "denied")?,
            test_logical_table(1025, "target")?,
            plugins,
            None,
        )
        .await?;
        let ctx = test_query_ctx(1);
        ctx.configuration_parameter()
            .set_query_option(NATIVE_PROMQL_OPTION, "true")
            .unwrap();

        let planning_ctx = instance
            .check_sql_permission(
                &parse_one_sql(r#"TQL EVAL (0, 10, '5s') {__name__=~".+"}"#),
                &ctx,
            )
            .await
            .unwrap();
        assert_eq!(
            vec!["target".to_string()],
            allowed_tables(planning_ctx.metric_discovery_scope())
        );

        Ok(())
    }

    struct CountingCatalogManager {
        inner: Arc<catalog::memory::MemoryCatalogManager>,
        schema_exists_calls: atomic::AtomicUsize,
        table_exists_calls: atomic::AtomicUsize,
        table_calls: atomic::AtomicUsize,
        table_id_calls: atomic::AtomicUsize,
        table_info_by_id_calls: atomic::AtomicUsize,
        /// Set by [`Self::hold_table_id`]: `table_id` then reports it was entered and stays
        /// pending, so a request can be cancelled while it waits for a source table's id.
        holding_table_id: atomic::AtomicBool,
        table_id_entered: tokio::sync::Notify,
    }

    impl CountingCatalogManager {
        fn new(inner: Arc<catalog::memory::MemoryCatalogManager>) -> Self {
            Self {
                inner,
                schema_exists_calls: atomic::AtomicUsize::new(0),
                table_exists_calls: atomic::AtomicUsize::new(0),
                table_calls: atomic::AtomicUsize::new(0),
                table_id_calls: atomic::AtomicUsize::new(0),
                table_info_by_id_calls: atomic::AtomicUsize::new(0),
                holding_table_id: atomic::AtomicBool::new(false),
                table_id_entered: tokio::sync::Notify::new(),
            }
        }

        /// Holds every later `table_id` lookup, so a test can cancel the request waiting on
        /// it instead of waiting for an answer that never comes.
        fn hold_table_id(&self) {
            self.holding_table_id.store(true, atomic::Ordering::Relaxed);
        }

        fn reset_counts(&self) {
            self.schema_exists_calls.store(0, atomic::Ordering::Relaxed);
            self.table_exists_calls.store(0, atomic::Ordering::Relaxed);
            self.table_calls.store(0, atomic::Ordering::Relaxed);
            self.table_id_calls.store(0, atomic::Ordering::Relaxed);
            self.table_info_by_id_calls
                .store(0, atomic::Ordering::Relaxed);
        }

        fn schema_exists_calls(&self) -> usize {
            self.schema_exists_calls.load(atomic::Ordering::Relaxed)
        }

        fn table_calls(&self) -> usize {
            self.table_calls.load(atomic::Ordering::Relaxed)
        }

        fn table_id_calls(&self) -> usize {
            self.table_id_calls.load(atomic::Ordering::Relaxed)
        }

        fn table_info_by_id_calls(&self) -> usize {
            self.table_info_by_id_calls.load(atomic::Ordering::Relaxed)
        }

        fn total_table_lookups(&self) -> usize {
            self.table_calls() + self.table_id_calls() + self.table_info_by_id_calls()
        }
    }

    #[async_trait::async_trait]
    impl catalog::CatalogManager for CountingCatalogManager {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn catalog_names(&self) -> catalog::error::Result<Vec<String>> {
            self.inner.catalog_names().await
        }

        async fn schema_names(
            &self,
            catalog: &str,
            query_ctx: Option<&QueryContext>,
        ) -> catalog::error::Result<Vec<String>> {
            self.inner.schema_names(catalog, query_ctx).await
        }

        async fn table_names(
            &self,
            catalog: &str,
            schema: &str,
            query_ctx: Option<&QueryContext>,
        ) -> catalog::error::Result<Vec<String>> {
            self.inner.table_names(catalog, schema, query_ctx).await
        }

        async fn catalog_exists(&self, catalog: &str) -> catalog::error::Result<bool> {
            self.inner.catalog_exists(catalog).await
        }

        async fn schema_exists(
            &self,
            catalog: &str,
            schema: &str,
            query_ctx: Option<&QueryContext>,
        ) -> catalog::error::Result<bool> {
            self.schema_exists_calls
                .fetch_add(1, atomic::Ordering::Relaxed);
            self.inner.schema_exists(catalog, schema, query_ctx).await
        }

        async fn table_exists(
            &self,
            catalog: &str,
            schema: &str,
            table: &str,
            query_ctx: Option<&QueryContext>,
        ) -> catalog::error::Result<bool> {
            self.table_exists_calls
                .fetch_add(1, atomic::Ordering::Relaxed);
            self.inner
                .table_exists(catalog, schema, table, query_ctx)
                .await
        }

        async fn table(
            &self,
            catalog: &str,
            schema: &str,
            table_name: &str,
            query_ctx: Option<&QueryContext>,
        ) -> catalog::error::Result<Option<TableRef>> {
            self.table_calls.fetch_add(1, atomic::Ordering::Relaxed);
            self.inner
                .table(catalog, schema, table_name, query_ctx)
                .await
        }

        async fn table_id(
            &self,
            catalog: &str,
            schema: &str,
            table_name: &str,
            query_ctx: Option<&QueryContext>,
        ) -> catalog::error::Result<Option<table::metadata::TableId>> {
            self.table_id_calls.fetch_add(1, atomic::Ordering::Relaxed);
            if self.holding_table_id.load(atomic::Ordering::Relaxed) {
                self.table_id_entered.notify_one();
                // Nothing but the request's cancellation ends this lookup.
                return std::future::pending().await;
            }
            self.inner
                .table_id(catalog, schema, table_name, query_ctx)
                .await
        }

        async fn table_info_by_id(
            &self,
            table_id: table::metadata::TableId,
        ) -> catalog::error::Result<Option<table::metadata::TableInfoRef>> {
            self.table_info_by_id_calls
                .fetch_add(1, atomic::Ordering::Relaxed);
            self.inner.table_info_by_id(table_id).await
        }

        async fn tables_by_ids(
            &self,
            catalog: &str,
            schema: &str,
            table_ids: &[table::metadata::TableId],
        ) -> catalog::error::Result<Vec<TableRef>> {
            self.inner.tables_by_ids(catalog, schema, table_ids).await
        }

        fn tables<'a>(
            &'a self,
            catalog: &'a str,
            schema: &'a str,
            query_ctx: Option<&'a QueryContext>,
        ) -> futures::stream::BoxStream<'a, catalog::error::Result<TableRef>> {
            self.inner.tables(catalog, schema, query_ctx)
        }
    }

    async fn test_instance_with_counting_catalog(
        catalog_manager: Arc<CountingCatalogManager>,
        plugins: Plugins,
    ) -> TestResult<Instance> {
        test_instance_with_counting_catalog_and_cache(catalog_manager, plugins, None).await
    }

    /// [`test_instance_with_counting_catalog`] with the rollup cache the PromQL range path
    /// serves from installed, when a test needs the catalog and the cache together.
    async fn test_instance_with_counting_catalog_and_cache(
        catalog_manager: Arc<CountingCatalogManager>,
        plugins: Plugins,
        promql_rollup_cache: Option<Arc<PromqlRollupCache>>,
    ) -> TestResult<Instance> {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let process_manager = Arc::new(ProcessManager::new("test-frontend".to_string(), None));
        catalog_manager
            .inner
            .register_process_list_table(process_manager.clone());
        let cache_registry = test_cache_registry(kv_backend.clone())?;

        let builder = FrontendBuilder::new(
            FrontendOptions::default(),
            kv_backend,
            cache_registry,
            catalog_manager,
            Arc::new(client::client_manager::NodeClients::default()),
            Arc::new(NoopProcedureExecutor),
            process_manager,
        )
        .with_plugin(plugins);
        let builder = match promql_rollup_cache {
            Some(cache) => builder.with_promql_rollup_cache(cache),
            None => builder,
        };
        builder.try_build().await.context(BuildFrontendSnafu)
    }

    #[tokio::test]
    async fn test_precheck_allow_skips_catalog_lookups() -> TestResult<()> {
        struct PrecheckAllowChecker;
        impl PermissionChecker for PrecheckAllowChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn precheck_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                _: &PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<TableTargetPrecheck> {
                Ok(TableTargetPrecheck::Allow)
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                _: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                panic!("check_permission_with_table_targets should be skipped on precheck Allow")
            }
        }

        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(PrecheckAllowChecker));
        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "target")?);
        let counting_catalog = Arc::new(CountingCatalogManager::new(catalog));
        let instance =
            test_instance_with_counting_catalog(counting_catalog.clone(), plugins).await?;
        counting_catalog.reset_counts();

        instance
            .check_resolved_table_permission(
                &test_query_ctx(1),
                PermissionReq::Action(PROMQL_QUERY),
                PermissionTableTargets::resolved(vec![PermissionTableTarget::new(
                    "greptime", "public", "target",
                )]),
            )
            .await
            .unwrap();
        assert_eq!(0, counting_catalog.total_table_lookups());
        Ok(())
    }

    #[tokio::test]
    async fn test_precheck_reject_skips_catalog_lookups() -> TestResult<()> {
        struct PrecheckRejectChecker;
        impl PermissionChecker for PrecheckRejectChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn precheck_table_targets(
                &self,
                _: UserInfoRef,
                req: PermissionReq,
                targets: &PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<TableTargetPrecheck> {
                Ok(match (req, targets) {
                    (PermissionReq::Action(COPY_TO), PermissionTableTargets::Resolved(_)) => {
                        TableTargetPrecheck::Allow
                    }
                    _ => TableTargetPrecheck::Reject,
                })
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                _: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                panic!("check_permission_with_table_targets should be skipped on precheck Reject")
            }
        }

        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(PrecheckRejectChecker));
        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "target")?);
        let counting_catalog = Arc::new(CountingCatalogManager::new(catalog));
        let instance =
            test_instance_with_counting_catalog(counting_catalog.clone(), plugins).await?;
        counting_catalog.reset_counts();

        let err = instance
            .check_resolved_table_permission(
                &test_query_ctx(1),
                PermissionReq::Action(PROMQL_QUERY),
                PermissionTableTargets::resolved(vec![PermissionTableTarget::new(
                    "greptime", "public", "target",
                )]),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Permission { .. }));
        assert_eq!(StatusCode::PermissionDenied, err.status_code());
        // A plugin can construct the public variant with an incomplete target.
        let err = instance
            .check_resolved_table_permission(
                &test_query_ctx(1),
                PermissionReq::Action(COPY_TO),
                PermissionTableTargets::Resolved(vec![PermissionTableTarget::new(
                    "greptime", "public", "",
                )]),
            )
            .await
            .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, err.status_code());
        let err = instance
            .check_sql_permission(
                &parse_one_sql("COPY target TO '/unused.parquet'"),
                &test_query_ctx(1),
            )
            .await
            .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, err.status_code());
        assert_eq!(0, counting_catalog.total_table_lookups());
        Ok(())
    }

    #[tokio::test]
    async fn test_precheck_partial_indices_only_resolves_listed_targets() -> TestResult<()> {
        struct PartialPrecheckChecker(std::sync::Mutex<Vec<PermissionTableTargets>>);
        impl PermissionChecker for PartialPrecheckChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn precheck_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                targets: &PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<TableTargetPrecheck> {
                let PermissionTableTargets::Resolved(targets) = targets else {
                    return Ok(TableTargetPrecheck::Reject);
                };
                if targets.len() == 2 {
                    Ok(TableTargetPrecheck::NeedsPhysicalResolution(vec![1]))
                } else {
                    Ok(TableTargetPrecheck::Allow)
                }
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                targets: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                self.0.lock().unwrap().push(targets);
                Ok(PermissionResp::Allow)
            }
        }

        let checker = Arc::new(PartialPrecheckChecker(Default::default()));
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker.clone());
        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "wide")?);
        catalog
            .register_table_sync(catalog::RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "public".to_string(),
                table_name: "narrow".to_string(),
                table_id: 1025,
                table: test_physical_table(1025, "narrow")?,
            })
            .with_context(|_| RegisterTableSnafu {
                table_name: "narrow".to_string(),
            })?;
        let counting_catalog = Arc::new(CountingCatalogManager::new(catalog));
        let instance =
            test_instance_with_counting_catalog(counting_catalog.clone(), plugins).await?;
        counting_catalog.reset_counts();

        instance
            .check_resolved_table_permission(
                &test_query_ctx(1),
                PermissionReq::Action(PROMQL_QUERY),
                PermissionTableTargets::resolved(vec![
                    PermissionTableTarget::new("greptime", "public", "wide"),
                    PermissionTableTarget::new("greptime", "public", "narrow"),
                ]),
            )
            .await
            .unwrap();
        assert_eq!(1, counting_catalog.table_calls());
        assert_eq!(0, counting_catalog.table_id_calls());
        assert_eq!(0, counting_catalog.table_info_by_id_calls());
        assert_eq!(
            *checker.0.lock().unwrap(),
            vec![PermissionTableTargets::Resolved(vec![
                PermissionTableTarget::new("greptime", "public", "wide"),
                PermissionTableTarget::new("greptime", "public", "narrow")
                    .with_physical_metric_table(true),
            ])]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_precheck_runs_once_for_multi_chunk_resolution() -> TestResult<()> {
        struct MultiChunkPrecheckChecker {
            precheck_calls: std::sync::Mutex<Vec<PermissionTableTargets>>,
            final_calls: std::sync::Mutex<Vec<PermissionTableTargets>>,
        }
        impl PermissionChecker for MultiChunkPrecheckChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn precheck_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                targets: &PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<TableTargetPrecheck> {
                self.precheck_calls.lock().unwrap().push(targets.clone());
                let PermissionTableTargets::Resolved(targets) = targets else {
                    return Ok(TableTargetPrecheck::Reject);
                };
                Ok(TableTargetPrecheck::NeedsPhysicalResolution(
                    (0..targets.len()).collect(),
                ))
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                targets: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                self.final_calls.lock().unwrap().push(targets);
                Ok(PermissionResp::Allow)
            }
        }

        let checker = Arc::new(MultiChunkPrecheckChecker {
            precheck_calls: Default::default(),
            final_calls: Default::default(),
        });
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker.clone());
        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_physical_table(1024, "t0")?);
        let mut targets = vec![PermissionTableTarget::new("greptime", "public", "t0")];
        for i in 1..10u32 {
            let name = format!("t{i}");
            catalog
                .register_table_sync(catalog::RegisterTableRequest {
                    catalog: "greptime".to_string(),
                    schema: "public".to_string(),
                    table_name: name.clone(),
                    table_id: 1024 + i,
                    table: test_table(1024 + i, &name)?,
                })
                .with_context(|_| RegisterTableSnafu { table_name: name })?;
            targets.push(PermissionTableTarget::new(
                "greptime",
                "public",
                format!("t{i}"),
            ));
        }
        let counting_catalog = Arc::new(CountingCatalogManager::new(catalog));
        let instance =
            test_instance_with_counting_catalog(counting_catalog.clone(), plugins).await?;
        counting_catalog.reset_counts();

        let mut request_targets = targets.clone();
        request_targets.push(targets[0].clone());
        instance
            .check_resolved_table_permission(
                &test_query_ctx(1),
                PermissionReq::Action(PROMQL_QUERY),
                PermissionTableTargets::resolved(request_targets),
            )
            .await
            .unwrap();
        assert_eq!(10, counting_catalog.table_calls());
        assert_eq!(0, counting_catalog.table_id_calls());
        assert_eq!(0, counting_catalog.table_info_by_id_calls());

        let precheck_calls = checker.precheck_calls.lock().unwrap();
        assert_eq!(1, precheck_calls.len());
        assert_eq!(
            PermissionTableTargets::Resolved(targets.clone()),
            precheck_calls[0]
        );

        let mut expected_final = targets;
        expected_final[0].is_physical_metric_table = true;
        let final_calls = checker.final_calls.lock().unwrap();
        assert_eq!(1, final_calls.len());
        assert_eq!(
            PermissionTableTargets::Resolved(expected_final),
            final_calls[0]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_target_independent_checker_preserves_target_hook_without_lookups()
    -> TestResult<()> {
        struct EndpointHookChecker {
            target_hook_calls: atomic::AtomicUsize,
        }
        impl PermissionChecker for EndpointHookChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn uses_table_targets(&self) -> bool {
                false
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                _: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                self.target_hook_calls
                    .fetch_add(1, atomic::Ordering::Relaxed);
                Ok(PermissionResp::Reject)
            }
        }

        let checker = Arc::new(EndpointHookChecker {
            target_hook_calls: atomic::AtomicUsize::new(0),
        });
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker.clone());
        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "target")?);
        let counting_catalog = Arc::new(CountingCatalogManager::new(catalog));
        let instance =
            test_instance_with_counting_catalog(counting_catalog.clone(), plugins).await?;
        counting_catalog.reset_counts();

        let err = instance
            .check_resolved_table_permission(
                &test_query_ctx(1),
                PermissionReq::Action(PROMQL_QUERY),
                PermissionTableTargets::resolved(vec![PermissionTableTarget::new(
                    "greptime", "public", "target",
                )]),
            )
            .await
            .unwrap_err();
        assert_eq!(StatusCode::PermissionDenied, err.status_code());
        assert_eq!(0, counting_catalog.total_table_lookups());
        assert_eq!(1, checker.target_hook_calls.load(atomic::Ordering::Relaxed));
        Ok(())
    }

    #[tokio::test]
    async fn test_precheck_out_of_bounds_index_returns_internal_error() -> TestResult<()> {
        struct BadIndexChecker;
        impl PermissionChecker for BadIndexChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn precheck_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                _: &PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<TableTargetPrecheck> {
                Ok(TableTargetPrecheck::NeedsPhysicalResolution(vec![99]))
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                _: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                unreachable!("must fail before check_permission_with_table_targets")
            }
        }

        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(Arc::new(BadIndexChecker));
        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "target")?);
        let counting_catalog = Arc::new(CountingCatalogManager::new(catalog));
        let instance =
            test_instance_with_counting_catalog(counting_catalog.clone(), plugins).await?;
        counting_catalog.reset_counts();
        let ctx = test_query_ctx(1);

        for targets in [
            PermissionTableTargets::resolved(vec![PermissionTableTarget::new(
                "greptime", "public", "target",
            )]),
            PermissionTableTargets::Unresolved,
        ] {
            let err = instance
                .check_resolved_table_permission(&ctx, PermissionReq::Action(PROMQL_QUERY), targets)
                .await
                .unwrap_err();
            assert!(matches!(err, Error::Permission { .. }));
            assert_eq!(StatusCode::Unexpected, err.status_code());
            assert_eq!(0, counting_catalog.total_table_lookups());
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_check_sql_permission_normalizes_unquoted_and_preserves_quoted() -> TestResult<()>
    {
        struct RecordingPhysicalChecker {
            resolved_targets: std::sync::Mutex<Vec<PermissionTableTargets>>,
        }

        impl PermissionChecker for RecordingPhysicalChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn precheck_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                targets: &PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<TableTargetPrecheck> {
                let PermissionTableTargets::Resolved(targets) = targets else {
                    return Ok(TableTargetPrecheck::Reject);
                };
                Ok(TableTargetPrecheck::NeedsPhysicalResolution(
                    (0..targets.len()).collect(),
                ))
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                targets: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                let denied = matches!(
                    &targets,
                    PermissionTableTargets::Resolved(list)
                        if list.iter().any(|t| t.schema == "public" && t.table == "readings")
                );
                self.resolved_targets.lock().unwrap().push(targets);
                Ok(if denied {
                    PermissionResp::Reject
                } else {
                    PermissionResp::Allow
                })
            }
        }

        let checker = Arc::new(RecordingPhysicalChecker {
            resolved_targets: Default::default(),
        });
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker.clone());

        let catalog = catalog::memory::MemoryCatalogManager::new_with_table(test_physical_table(
            1024, "readings",
        )?);
        catalog
            .register_table_sync(catalog::RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "public".to_string(),
                table_name: "Readings".to_string(),
                table_id: 1025,
                table: test_table(1025, "Readings")?,
            })
            .with_context(|_| RegisterTableSnafu {
                table_name: "Readings".to_string(),
            })?;
        let counting_catalog = Arc::new(CountingCatalogManager::new(catalog));
        let instance = test_instance_with_counting_catalog(counting_catalog, plugins).await?;
        let ctx = test_query_ctx(1);

        // Both unquoted spellings resolve to `readings`, look up the physical table `readings`,
        // and receive the same PermissionDenied decision.
        for sql in [
            "SELECT * FROM readings",
            "SELECT * FROM Readings",
            "SELECT * FROM Public.Readings",
        ] {
            let err = instance
                .check_sql_permission(&parse_one_sql(sql), &ctx)
                .await
                .unwrap_err();
            assert_eq!(StatusCode::PermissionDenied, err.status_code(), "{sql}");
        }

        // Quoted `"Readings"` preserves case, looks up non-physical `"Readings"`, and is allowed.
        instance
            .check_sql_permission(&parse_one_sql(r#"SELECT * FROM "Readings""#), &ctx)
            .await
            .unwrap();

        // TQL metric names stay case-sensitive.
        instance
            .check_sql_permission(&parse_one_sql("TQL EVAL (0, 10, '5s') Readings"), &ctx)
            .await
            .unwrap();

        let recorded = checker.resolved_targets.lock().unwrap();
        assert_eq!(
            *recorded,
            vec![
                PermissionTableTargets::Resolved(vec![
                    PermissionTableTarget::new("greptime", "public", "readings")
                        .with_physical_metric_table(true),
                ]),
                PermissionTableTargets::Resolved(vec![
                    PermissionTableTarget::new("greptime", "public", "readings")
                        .with_physical_metric_table(true),
                ]),
                PermissionTableTargets::Resolved(vec![
                    PermissionTableTarget::new("greptime", "public", "readings")
                        .with_physical_metric_table(true),
                ]),
                PermissionTableTargets::Resolved(vec![PermissionTableTarget::new(
                    "greptime", "public", "Readings"
                )]),
                PermissionTableTargets::Resolved(vec![PermissionTableTarget::new(
                    "greptime", "public", "Readings"
                )]),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_create_flow_sink_permission_preserves_checker_errors() -> TestResult<()> {
        #[derive(Clone)]
        enum SinkCreateMode {
            Deny,
            InternalError,
            BackendError,
            DenyOnResultView,
            ErrorOnResultView,
        }

        struct FlowSinkChecker {
            mode: std::sync::Mutex<SinkCreateMode>,
        }

        impl PermissionChecker for FlowSinkChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn grpc_table_targets(
                &self,
                request: &Request,
                _catalog: &str,
                _schema: &str,
            ) -> PermissionTableTargets {
                match request {
                    Request::Ddl(ddl)
                        if matches!(ddl.expr, Some(api::v1::ddl_request::Expr::CreateFlow(_))) =>
                    {
                        PermissionTableTargets::resolved(vec![])
                    }
                    _ => PermissionTableTargets::Unresolved,
                }
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                req: PermissionReq,
                targets: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                let PermissionReq::GrpcRequest(Request::Ddl(ddl)) = req else {
                    return Ok(PermissionResp::Allow);
                };
                let Some(api::v1::ddl_request::Expr::CreateTable(create_table)) = &ddl.expr else {
                    return Ok(PermissionResp::Allow);
                };
                let _ = targets;
                match self.mode.lock().unwrap().clone() {
                    SinkCreateMode::Deny => Ok(PermissionResp::Reject),
                    SinkCreateMode::InternalError => auth::error::InternalStateSnafu {
                        msg: "checker internal failure",
                    }
                    .fail(),
                    SinkCreateMode::BackendError => {
                        Err::<PermissionResp, _>(BoxedError::new(PlainError::new(
                            "auth backend unavailable".to_string(),
                            StatusCode::StorageUnavailable,
                        )))
                        .context(auth::error::AuthBackendSnafu)
                    }
                    SinkCreateMode::DenyOnResultView => {
                        if create_table.table_name.ends_with("_result") {
                            Ok(PermissionResp::Reject)
                        } else {
                            Ok(PermissionResp::Allow)
                        }
                    }
                    SinkCreateMode::ErrorOnResultView => {
                        if create_table.table_name.ends_with("_result") {
                            auth::error::InternalStateSnafu {
                                msg: "result view check failed",
                            }
                            .fail()
                        } else {
                            Ok(PermissionResp::Allow)
                        }
                    }
                }
            }
        }

        let checker = Arc::new(FlowSinkChecker {
            mode: std::sync::Mutex::new(SinkCreateMode::Deny),
        });
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker.clone());

        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
        let executor = Arc::new(MockProcedureExecutor::new(catalog.clone()));
        let instance = test_instance_with_catalog_manager(
            catalog,
            test_table(1025, "target")?,
            plugins,
            None,
            executor.clone(),
        )
        .await?;
        let ctx = test_query_ctx(1);

        let grpc_create_flow = |name: &str, incremental: bool| {
            let mut flow_options = std::collections::HashMap::new();
            if incremental {
                flow_options.insert("incremental".to_string(), "true".to_string());
            }
            Request::Ddl(api::v1::DdlRequest {
                expr: Some(api::v1::ddl_request::Expr::CreateFlow(
                    api::v1::CreateFlowExpr {
                        flow_name: name.to_string(),
                        source_table_names: vec![api::v1::TableName {
                            catalog_name: "greptime".to_string(),
                            schema_name: "public".to_string(),
                            table_name: "source".to_string(),
                        }],
                        sink_table_name: Some(api::v1::TableName {
                            catalog_name: "greptime".to_string(),
                            schema_name: "public".to_string(),
                            table_name: "target".to_string(),
                        }),
                        eval_interval: Some(api::v1::EvalInterval { seconds: 10 }),
                        sql: "SELECT id, ts FROM source".to_string(),
                        flow_options,
                        ..Default::default()
                    },
                )),
            })
        };

        // Denied `table.create` via SQL still submits the flow with `allow_sink_create = false`.
        execute_one_sql(
            &instance,
            "CREATE FLOW sql_denied_sink SINK TO target EVAL INTERVAL '10s' AS SELECT id, ts FROM source",
            ctx.clone(),
        )
        .await?;
        // Denied `table.create` via gRPC still submits the flow with `allow_sink_create = false`.
        servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            grpc_create_flow("grpc_denied_sink", false),
            ctx.clone(),
        )
        .await
        .unwrap();

        // Incremental result view denial returns `Ok(false)` instead of `Ok(true)`.
        *checker.mode.lock().unwrap() = SinkCreateMode::DenyOnResultView;
        assert!(
            !instance
                .can_create_flow_sinks(
                    &ctx,
                    "greptime".to_string(),
                    "public".to_string(),
                    "target".to_string(),
                    Some("true"),
                    None,
                )
                .await
                .unwrap()
        );

        {
            let mut submitted = executor.submitted.lock().unwrap();
            assert_eq!(2, submitted.len());
            for task in submitted.drain(..) {
                let DdlTask::CreateFlow(flow_task) = task else {
                    panic!("expected CreateFlow task");
                };
                assert!(!flow_task.allow_sink_create);
            }
        }

        // Non-PermissionDenied checker errors must propagate unchanged and submit no DDL task.
        for (mode, expected_status) in [
            (SinkCreateMode::InternalError, StatusCode::Unexpected),
            (SinkCreateMode::BackendError, StatusCode::StorageUnavailable),
        ] {
            *checker.mode.lock().unwrap() = mode;
            let sql_err = instance
                .do_query_inner(
                    "CREATE FLOW sql_err_sink SINK TO target EVAL INTERVAL '10s' AS SELECT id, ts FROM source",
                    ctx.clone(),
                )
                .await
                .remove(0)
                .unwrap_err();
            assert_eq!(expected_status, sql_err.status_code());

            let grpc_err = servers::query_handler::grpc::GrpcQueryHandler::do_query(
                &instance,
                grpc_create_flow("grpc_err_sink", false),
                ctx.clone(),
            )
            .await
            .unwrap_err();
            assert_eq!(expected_status, grpc_err.status_code());
            assert!(executor.submitted.lock().unwrap().is_empty());
        }

        // Incremental flow where the second sink probe (`_result` view) fails with a checker error
        // also propagates the original error and submits no DDL task.
        *checker.mode.lock().unwrap() = SinkCreateMode::ErrorOnResultView;
        let probe_err = instance
            .can_create_flow_sinks(
                &ctx,
                "greptime".to_string(),
                "public".to_string(),
                "target".to_string(),
                Some("true"),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(StatusCode::Unexpected, probe_err.status_code());

        let grpc_err = servers::query_handler::grpc::GrpcQueryHandler::do_query(
            &instance,
            grpc_create_flow("grpc_err_result", true),
            ctx,
        )
        .await
        .unwrap_err();
        assert_eq!(StatusCode::Unexpected, grpc_err.status_code());
        assert!(executor.submitted.lock().unwrap().is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn test_grpc_create_flow_qualifies_sink_once() -> TestResult<()> {
        struct RecordingSinkChecker {
            checked_sinks: std::sync::Mutex<Vec<(String, String, String)>>,
        }

        impl PermissionChecker for RecordingSinkChecker {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn grpc_table_targets(
                &self,
                request: &Request,
                _catalog: &str,
                _schema: &str,
            ) -> PermissionTableTargets {
                match request {
                    Request::Ddl(ddl)
                        if matches!(ddl.expr, Some(api::v1::ddl_request::Expr::CreateFlow(_))) =>
                    {
                        PermissionTableTargets::resolved(vec![])
                    }
                    _ => PermissionTableTargets::Unresolved,
                }
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                req: PermissionReq,
                targets: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                if let PermissionReq::GrpcRequest(Request::Ddl(ddl)) = req
                    && let Some(api::v1::ddl_request::Expr::CreateTable(create_table)) = &ddl.expr
                {
                    let PermissionTableTargets::Resolved(resolved) = &targets else {
                        panic!("expected resolved sink target");
                    };
                    assert_eq!(1, resolved.len());
                    assert_eq!(resolved[0].catalog, create_table.catalog_name);
                    assert_eq!(resolved[0].schema, create_table.schema_name);
                    assert_eq!(resolved[0].table, create_table.table_name);
                    self.checked_sinks.lock().unwrap().push((
                        create_table.catalog_name.clone(),
                        create_table.schema_name.clone(),
                        create_table.table_name.clone(),
                    ));
                }
                Ok(PermissionResp::Allow)
            }
        }

        let checker = Arc::new(RecordingSinkChecker {
            checked_sinks: Default::default(),
        });
        let plugins = Plugins::new();
        plugins.insert::<PermissionCheckerRef>(checker.clone());

        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
        let executor = Arc::new(MockProcedureExecutor::new(catalog.clone()));
        let instance = test_instance_with_catalog_manager(
            catalog,
            test_table(1025, "target")?,
            plugins,
            None,
            executor.clone(),
        )
        .await?;

        let ctx = QueryContextBuilder::default()
            .current_catalog("greptime".to_string())
            .current_schema("analytics".to_string())
            .build()
            .into();

        for (flow_name, sink_catalog, sink_schema, sink_table) in [
            ("flow_unqual", "", "", "unqual_sink"),
            ("flow_schema_qual", "", "explicit_db", "schema_qual_sink"),
            ("flow_full_qual", "other_cat", "other_db", "full_qual_sink"),
        ] {
            let request = Request::Ddl(api::v1::DdlRequest {
                expr: Some(api::v1::ddl_request::Expr::CreateFlow(
                    api::v1::CreateFlowExpr {
                        flow_name: flow_name.to_string(),
                        source_table_names: vec![api::v1::TableName {
                            catalog_name: "greptime".to_string(),
                            schema_name: "public".to_string(),
                            table_name: "source".to_string(),
                        }],
                        sink_table_name: Some(api::v1::TableName {
                            catalog_name: sink_catalog.to_string(),
                            schema_name: sink_schema.to_string(),
                            table_name: sink_table.to_string(),
                        }),
                        eval_interval: Some(api::v1::EvalInterval { seconds: 10 }),
                        sql: "SELECT id, ts FROM greptime.public.source".to_string(),
                        ..Default::default()
                    },
                )),
            });
            servers::query_handler::grpc::GrpcQueryHandler::do_query(
                &instance,
                request,
                Arc::clone(&ctx),
            )
            .await
            .unwrap();
        }

        let checked = checker.checked_sinks.lock().unwrap().clone();
        assert_eq!(
            checked,
            vec![
                (
                    "greptime".to_string(),
                    "analytics".to_string(),
                    "unqual_sink".to_string(),
                ),
                (
                    "greptime".to_string(),
                    "explicit_db".to_string(),
                    "schema_qual_sink".to_string(),
                ),
                (
                    "other_cat".to_string(),
                    "other_db".to_string(),
                    "full_qual_sink".to_string(),
                ),
            ]
        );

        let submitted = executor.submitted.lock().unwrap();
        assert_eq!(3, submitted.len());
        let expected_sinks = [
            TableName::new("greptime", "analytics", "unqual_sink"),
            TableName::new("greptime", "explicit_db", "schema_qual_sink"),
            TableName::new("other_cat", "other_db", "full_qual_sink"),
        ];
        for (task, expected_sink) in submitted.iter().zip(expected_sinks) {
            let DdlTask::CreateFlow(flow_task) = task else {
                panic!("expected CreateFlow task");
            };
            assert_eq!("greptime", flow_task.catalog_name);
            assert_eq!(expected_sink, flow_task.sink_table_name);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_do_describe_applies_post_parsing_and_permission_before_show_plan()
    -> TestResult<()> {
        struct ShowRewriteInterceptor;

        impl SqlQueryInterceptor for ShowRewriteInterceptor {
            type Error = Error;

            fn post_parsing(
                &self,
                statements: Vec<Statement>,
                query_ctx: QueryContextRef,
            ) -> Result<Vec<Statement>> {
                Ok(statements
                    .into_iter()
                    .map(|stmt| match stmt {
                        Statement::ShowTables(mut show) => {
                            if show.database.is_none() {
                                show.database =
                                    Some(sql::ast::Ident::new(query_ctx.current_schema()));
                            }
                            let Statement::ShowTables(filtered) =
                                parse_one_sql("SHOW TABLES WHERE Tables_in_public = 'source'")
                            else {
                                unreachable!()
                            };
                            show.kind = filtered.kind;
                            Statement::ShowTables(show)
                        }
                        Statement::ShowFlows(_) => {
                            parse_one_sql("SHOW FLOWS WHERE Flows = 'allowed_flow'")
                        }
                        #[cfg(feature = "enterprise")]
                        Statement::ShowTriggers(_) => {
                            parse_one_sql("SHOW TRIGGERS WHERE Triggers = 'allowed_trigger'")
                        }
                        other => other,
                    })
                    .collect())
            }
        }

        struct RejectShowFlowsChecker;

        impl auth::PermissionChecker for RejectShowFlowsChecker {
            fn check_permission(
                &self,
                _user_info: UserInfoRef,
                req: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                let denied = match req {
                    PermissionReq::SqlStatement(Statement::ShowFlows(_)) => true,
                    #[cfg(feature = "enterprise")]
                    PermissionReq::SqlStatement(Statement::ShowTriggers(_)) => true,
                    _ => false,
                };
                if denied {
                    Ok(PermissionResp::Reject)
                } else {
                    Ok(PermissionResp::Allow)
                }
            }

            fn check_permission_with_table_targets(
                &self,
                user_info: UserInfoRef,
                req: PermissionReq,
                _targets: PermissionTableTargets,
                _current_schema: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                self.check_permission(user_info, req)
            }
        }

        let flows_schema = Arc::new(GtSchema::new(vec![
            ColumnSchema::new("flow_name", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("table_catalog", ConcreteDataType::string_datatype(), false),
        ]));
        let flows_batch = RecordBatch::new(
            flows_schema,
            vec![
                Arc::new(StringVector::from(vec!["allowed_flow", "secret_flow"])) as VectorRef,
                Arc::new(StringVector::from(vec!["greptime", "greptime"])) as VectorRef,
            ],
        )
        .unwrap();
        let flows_table = MemTable::new_with_catalog(
            "flows",
            flows_batch,
            2049,
            "greptime".to_string(),
            "information_schema".to_string(),
        );

        let catalog_manager =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
        let _ = catalog_manager.deregister_table_sync(catalog::DeregisterTableRequest {
            catalog: "greptime".to_string(),
            schema: "information_schema".to_string(),
            table_name: "flows".to_string(),
        });
        catalog_manager
            .register_table_sync(catalog::RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "information_schema".to_string(),
                table_name: "flows".to_string(),
                table_id: 2049,
                table: flows_table,
            })
            .unwrap();

        #[cfg(feature = "enterprise")]
        {
            let triggers_schema = Arc::new(GtSchema::new(vec![ColumnSchema::new(
                "trigger_name",
                ConcreteDataType::string_datatype(),
                false,
            )]));
            let triggers_batch = RecordBatch::new(
                triggers_schema,
                vec![Arc::new(StringVector::from(vec![
                    "allowed_trigger",
                    "secret_trigger",
                ])) as VectorRef],
            )
            .unwrap();
            let triggers_table = MemTable::new_with_catalog(
                "triggers",
                triggers_batch,
                2051,
                "greptime".to_string(),
                "information_schema".to_string(),
            );
            let _ = catalog_manager.deregister_table_sync(catalog::DeregisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "information_schema".to_string(),
                table_name: "triggers".to_string(),
            });
            catalog_manager
                .register_table_sync(catalog::RegisterTableRequest {
                    catalog: "greptime".to_string(),
                    schema: "information_schema".to_string(),
                    table_name: "triggers".to_string(),
                    table_id: 2051,
                    table: triggers_table,
                })
                .unwrap();
        }

        let tables_schema = Arc::new(GtSchema::new(vec![
            ColumnSchema::new("table_name", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("table_schema", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("table_catalog", ConcreteDataType::string_datatype(), false),
        ]));
        let tables_batch = RecordBatch::new(
            tables_schema,
            vec![
                Arc::new(StringVector::from(vec!["source", "target"])) as VectorRef,
                Arc::new(StringVector::from(vec!["public", "public"])) as VectorRef,
                Arc::new(StringVector::from(vec!["greptime", "greptime"])) as VectorRef,
            ],
        )
        .unwrap();
        let tables_table = MemTable::new_with_catalog(
            "tables",
            tables_batch,
            2048,
            "greptime".to_string(),
            "information_schema".to_string(),
        );

        let plugins = Plugins::new();
        plugins.insert::<SqlQueryInterceptorRef<Error>>(Arc::new(ShowRewriteInterceptor));
        let instance = test_instance_with_catalog_manager(
            catalog_manager.clone(),
            test_table(1025, "target")?,
            plugins,
            Some(tables_table),
            Arc::new(NoopProcedureExecutor),
        )
        .await?;

        async fn exec_prepared_first_col(
            instance: &Instance,
            sql: &str,
            ctx: QueryContextRef,
        ) -> Vec<String> {
            let stmt = parse_one_sql(sql);
            let described = instance
                .do_describe_inner(stmt.clone(), ctx.clone())
                .await
                .unwrap()
                .expect("expected SHOW statement to produce a logical plan");
            let output = instance
                .do_exec_plan_inner(described.logical_plan, Some(stmt), ctx)
                .await
                .unwrap();
            let batches = match output.data {
                OutputData::RecordBatches(rbs) => rbs.take(),
                OutputData::Stream(stream) => {
                    common_recordbatch::util::collect(stream).await.unwrap()
                }
                other => panic!("unexpected output: {other:?}"),
            };
            batches
                .into_iter()
                .flat_map(|batch| {
                    let col = batch.column(0);
                    (0..col.len())
                        .map(|i| {
                            datatypes::arrow::util::display::array_value_to_string(col.as_ref(), i)
                                .unwrap()
                        })
                        .collect::<Vec<_>>()
                })
                .collect()
        }

        let ctx = test_query_ctx(1);
        assert_eq!(
            exec_prepared_first_col(&instance, "SHOW FLOWS", ctx.clone()).await,
            vec!["allowed_flow".to_string()]
        );
        assert_eq!(
            exec_prepared_first_col(&instance, "SHOW TABLES", ctx.clone()).await,
            vec!["source".to_string()]
        );
        #[cfg(feature = "enterprise")]
        assert_eq!(
            exec_prepared_first_col(&instance, "SHOW TRIGGERS", ctx.clone()).await,
            vec!["allowed_trigger".to_string()]
        );

        // MySQL unselected database check must run BEFORE post_parsing binds show.database.
        let mysql_empty_ctx: QueryContextRef = QueryContextBuilder::default()
            .current_catalog("greptime".to_string())
            .current_schema(String::new())
            .channel(Channel::Mysql)
            .build()
            .into();
        let err = instance
            .do_describe_inner(parse_one_sql("SHOW TABLES"), mysql_empty_ctx)
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::DatabaseNotFound);

        // Permission check must run BEFORE show_statement_dataframe builds a SHOW plan.
        let deny_plugins = Plugins::new();
        deny_plugins.insert::<SqlQueryInterceptorRef<Error>>(Arc::new(ShowRewriteInterceptor));
        deny_plugins.insert::<PermissionCheckerRef>(Arc::new(RejectShowFlowsChecker));
        let deny_instance = test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            deny_plugins,
        )
        .await?;
        let deny_err = deny_instance
            .do_describe_inner(parse_one_sql("SHOW FLOWS"), ctx.clone())
            .await
            .unwrap_err();
        assert_eq!(deny_err.status_code(), StatusCode::PermissionDenied);
        #[cfg(feature = "enterprise")]
        {
            let deny_trigger_err = deny_instance
                .do_describe_inner(parse_one_sql("SHOW TRIGGERS"), ctx)
                .await
                .unwrap_err();
            assert_eq!(deny_trigger_err.status_code(), StatusCode::PermissionDenied);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_do_describe_show_statement_coverage() -> TestResult<()> {
        let instance = test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            Plugins::new(),
        )
        .await?;
        #[cfg(feature = "enterprise")]
        {
            let catalog_manager = instance
                .catalog_manager()
                .as_any()
                .downcast_ref::<catalog::memory::MemoryCatalogManager>()
                .unwrap();
            let triggers_schema = Arc::new(GtSchema::new(vec![ColumnSchema::new(
                "trigger_name",
                ConcreteDataType::string_datatype(),
                false,
            )]));
            let triggers_batch = RecordBatch::new(
                triggers_schema,
                vec![Arc::new(StringVector::from(vec!["t1"])) as VectorRef],
            )
            .unwrap();
            let triggers_table = MemTable::new_with_catalog(
                "triggers",
                triggers_batch,
                2051,
                "greptime".to_string(),
                "information_schema".to_string(),
            );
            let _ = catalog_manager.deregister_table_sync(catalog::DeregisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "information_schema".to_string(),
                table_name: "triggers".to_string(),
            });
            catalog_manager
                .register_table_sync(catalog::RegisterTableRequest {
                    catalog: "greptime".to_string(),
                    schema: "information_schema".to_string(),
                    table_name: "triggers".to_string(),
                    table_id: 2051,
                    table: triggers_table,
                })
                .unwrap();
        }

        let ctx = test_query_ctx(1);
        let describable_sqls = [
            "SHOW DATABASES",
            "SHOW TABLES",
            "SHOW VIEWS",
            "SHOW FLOWS",
            "SHOW COLUMNS FROM source",
            "SHOW TABLE STATUS",
            "SHOW CHARSET",
            "SHOW COLLATION",
            "SHOW INDEX FROM source",
            "SHOW REGION FROM source",
            "SHOW PROCESSLIST",
            #[cfg(feature = "enterprise")]
            "SHOW TRIGGERS",
        ];
        for sql in describable_sqls {
            let stmt = parse_one_sql(sql);
            assert!(
                DescribableShow::from_statement(&stmt).is_some(),
                "expected DescribableShow::from_statement to match `{sql}`"
            );
            let described = instance
                .do_describe_inner(stmt, ctx.clone())
                .await
                .unwrap_or_else(|e| panic!("unexpected error describing `{sql}`: {e}"));
            assert!(
                described.is_some(),
                "expected do_describe_inner to produce a logical plan for `{sql}`"
            );
        }

        let non_describable_stmts = [
            parse_one_sql("SHOW VARIABLES system_time_zone"),
            parse_one_sql("SHOW STATUS"),
            Statement::ShowSearchPath(sql::statements::show::ShowSearchPath {}),
            parse_one_sql("SHOW CREATE DATABASE public"),
            parse_one_sql("SHOW CREATE TABLE source"),
            parse_one_sql("SHOW CREATE FLOW f"),
            parse_one_sql("SHOW CREATE VIEW v"),
            parse_one_sql("SHOW FLOW STATUS"),
            #[cfg(feature = "enterprise")]
            parse_one_sql("SHOW CREATE TRIGGER t"),
        ];
        for stmt in non_describable_stmts {
            let sql = stmt.to_string();
            assert!(
                DescribableShow::from_statement(&stmt).is_none(),
                "expected DescribableShow::from_statement to return None for `{sql}`"
            );
            let described = instance
                .do_describe_inner(stmt, ctx.clone())
                .await
                .unwrap_or_else(|e| panic!("unexpected error describing `{sql}`: {e}"));
            assert!(
                described.is_none(),
                "expected do_describe_inner to return None for `{sql}`"
            );
        }

        Ok(())
    }

    /// Records every PromQL hook call it receives and can refuse the request.
    struct RecordingPromQueryHook {
        calls: std::sync::Mutex<Vec<PromQueryHookCall>>,
        deny: bool,
    }

    #[derive(Debug, PartialEq)]
    struct PromQueryHookCall {
        query: String,
        plan_is_absent: bool,
        schema: String,
    }

    impl servers::interceptor::PromQueryInterceptor for RecordingPromQueryHook {
        type Error = servers::error::Error;

        fn pre_execute(
            &self,
            query: &PromQuery,
            _expr: &promql_parser::parser::Expr,
            plan: Option<&datafusion_expr::LogicalPlan>,
            query_ctx: QueryContextRef,
        ) -> std::result::Result<(), Self::Error> {
            self.calls.lock().unwrap().push(PromQueryHookCall {
                query: query.query.clone(),
                plan_is_absent: plan.is_none(),
                schema: query_ctx.current_schema(),
            });
            if self.deny {
                return Err(servers::error::Error::Auth {
                    location: Location::default(),
                    source: auth::error::PermissionDeniedSnafu.build(),
                });
            }
            Ok(())
        }
    }

    /// The Prometheus instant-query route served by `instance` itself.
    fn prom_instant_query_app(instance: &Instance) -> axum::Router {
        let handler: servers::prometheus_handler::PrometheusHandlerRef = Arc::new(instance.clone());
        let ctx = QueryContext::with(
            common_catalog::consts::DEFAULT_CATALOG_NAME,
            common_catalog::consts::DEFAULT_SCHEMA_NAME,
        );
        axum::Router::new()
            .route(
                "/v1/prometheus/api/v1/query",
                axum::routing::get(servers::http::prometheus::instant_query),
            )
            .with_state(handler)
            .layer(axum::Extension(ctx))
    }

    async fn get_prom_query(
        app: &axum::Router,
        uri: &str,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::get(uri)
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    async fn prom_string_instant_instance(
        hook: &Arc<RecordingPromQueryHook>,
    ) -> TestResult<Instance> {
        let plugins = Plugins::new();
        plugins.insert::<servers::interceptor::PromQueryInterceptorRef<servers::error::Error>>(
            hook.clone(),
        );
        test_instance_with_plugins(
            test_table(1024, "source")?,
            test_table(1025, "target")?,
            plugins,
        )
        .await
    }

    #[tokio::test]
    async fn test_prometheus_string_instant_query_runs_pre_execute_once() -> TestResult<()> {
        let hook = Arc::new(RecordingPromQueryHook {
            calls: Default::default(),
            deny: false,
        });
        let instance = prom_string_instant_instance(&hook).await?;
        let app = prom_instant_query_app(&instance);

        let (status, body) = get_prom_query(
            &app,
            "/v1/prometheus/api/v1/query?query=%22Foo%22&time=3000",
        )
        .await;
        assert_eq!(axum::http::StatusCode::OK, status);
        assert_eq!(
            serde_json::json!({
                "status": "success",
                "data": {"resultType": "string", "result": [3000.0, "Foo"]},
            }),
            body
        );

        let calls = hook.calls.lock().unwrap();
        assert_eq!(
            vec![PromQueryHookCall {
                query: r#""Foo""#.to_string(),
                plan_is_absent: true,
                schema: common_catalog::consts::DEFAULT_SCHEMA_NAME.to_string(),
            }],
            *calls
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_prometheus_string_instant_query_rejects_when_pre_execute_denies() -> TestResult<()>
    {
        let hook = Arc::new(RecordingPromQueryHook {
            calls: Default::default(),
            deny: true,
        });
        let instance = prom_string_instant_instance(&hook).await?;
        let app = prom_instant_query_app(&instance);

        let (status, body) = get_prom_query(
            &app,
            "/v1/prometheus/api/v1/query?query=%22Foo%22&time=3000",
        )
        .await;

        assert_eq!(axum::http::StatusCode::FORBIDDEN, status);
        assert_eq!("error", body["status"]);
        assert_eq!("PermissionDenied", body["errorType"]);
        assert!(body.get("data").is_none(), "no answer may leak: {body}");

        let calls = hook.calls.lock().unwrap();
        assert_eq!(1, calls.len());
        assert_eq!(r#""Foo""#, calls[0].query);
        assert!(calls[0].plan_is_absent);

        Ok(())
    }

    #[tokio::test]
    async fn test_grpc_sql_eager_default_schema_resolution() -> TestResult<()> {
        use api::v1::greptime_request::Request as GrpcRequest;
        use api::v1::query_request::Query as GrpcQuery;
        use api::v1::{GreptimeRequest, QueryRequest as ApiQueryRequest};
        use arrow_flight::Ticket;
        use prost::Message;
        use servers::grpc::FlightCompression;
        use servers::grpc::flight::FlightCraft;
        use servers::grpc::greptime_handler::GreptimeRequestHandler;
        use servers::interceptor::{GrpcQueryInterceptor, GrpcQueryInterceptorRef};
        use servers::metrics::METRIC_SERVER_GRPC_DB_REQUEST_TIMER;

        #[derive(Default)]
        struct Recorder {
            schemas: std::sync::Mutex<Vec<(&'static str, String)>>,
        }

        impl GrpcQueryInterceptor for Recorder {
            type Error = Error;

            fn pre_execute(&self, _: &GrpcRequest, ctx: QueryContextRef) -> Result<()> {
                self.schemas
                    .lock()
                    .unwrap()
                    .push(("grpc", ctx.current_schema()));
                Ok(())
            }
        }

        impl SqlQueryInterceptor for Recorder {
            type Error = Error;

            fn pre_parsing<'a>(
                &self,
                query: &'a str,
                ctx: QueryContextRef,
            ) -> Result<std::borrow::Cow<'a, str>> {
                self.schemas
                    .lock()
                    .unwrap()
                    .push(("pre", ctx.current_schema()));
                Ok(query.into())
            }

            fn post_parsing(
                &self,
                statements: Vec<Statement>,
                ctx: QueryContextRef,
            ) -> Result<Vec<Statement>> {
                self.schemas
                    .lock()
                    .unwrap()
                    .push(("post", ctx.current_schema()));
                Ok(statements)
            }
        }

        impl PermissionChecker for Recorder {
            fn check_permission(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }

            fn check_permission_with_context(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                schema: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                self.schemas
                    .lock()
                    .unwrap()
                    .push(("permission", schema.unwrap().to_string()));
                Ok(PermissionResp::Allow)
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                _: PermissionTableTargets,
                _: Option<&str>,
            ) -> auth::error::Result<PermissionResp> {
                Ok(PermissionResp::Allow)
            }
        }

        let recorder = Arc::new(Recorder::default());
        let plugins = Plugins::new();
        plugins.insert::<SqlQueryInterceptorRef<Error>>(recorder.clone());
        plugins.insert::<GrpcQueryInterceptorRef<Error>>(recorder.clone());
        plugins.insert::<PermissionCheckerRef>(recorder.clone());

        let catalog =
            catalog::memory::MemoryCatalogManager::new_with_table(test_table(1024, "source")?);
        let counting_catalog = Arc::new(CountingCatalogManager::new(catalog.clone()));
        // Re-bind `information_schema.schemata` to the live `counting_catalog` because
        // `MemoryCatalogManager::register_catalog_sync` downgrades a temporary `Arc` clone.
        {
            use catalog::system_schema::SystemSchemaProvider;

            let info_backend = Arc::new(MemoryKvBackend::new());
            let info_provider = catalog::information_schema::InformationSchemaProvider::new(
                "greptime".to_string(),
                Arc::downgrade(&(counting_catalog.clone() as catalog::CatalogManagerRef)),
                Arc::new(common_meta::key::flow::FlowMetadataManager::new(
                    info_backend.clone(),
                )),
                None,
                info_backend,
            );
            let schemata_table = info_provider
                .table(catalog::information_schema::SCHEMATA)
                .unwrap();
            catalog
                .deregister_table_sync(catalog::DeregisterTableRequest {
                    catalog: "greptime".to_string(),
                    schema: "information_schema".to_string(),
                    table_name: catalog::information_schema::SCHEMATA.to_string(),
                })
                .unwrap();
            catalog
                .register_table_sync(catalog::RegisterTableRequest {
                    catalog: "greptime".to_string(),
                    schema: "information_schema".to_string(),
                    table_name: catalog::information_schema::SCHEMATA.to_string(),
                    table_id: schemata_table.table_info().table_id(),
                    table: schemata_table,
                })
                .unwrap();
        }
        let instance =
            Arc::new(test_instance_with_counting_catalog(counting_catalog.clone(), plugins).await?);
        let grpc_handler =
            GreptimeRequestHandler::new(instance.clone(), None, None, FlightCompression::default());
        counting_catalog.reset_counts();

        let run_flight_sql = |sql: &str| {
            let grpc_handler = grpc_handler.clone();
            let req = GreptimeRequest {
                header: None,
                request: Some(GrpcRequest::Query(ApiQueryRequest {
                    query: Some(GrpcQuery::Sql(sql.to_string())),
                })),
            };
            async move {
                let resp = grpc_handler
                    .do_get(tonic::Request::new(Ticket::new(req.encode_to_vec())))
                    .await?;
                let mut stream = resp.into_inner();
                let mut items = Vec::new();
                while let Some(item) = stream.next().await {
                    items.push(item?);
                }
                Ok::<_, tonic::Status>(items)
            }
        };

        for (index, sql) in [
            "SELECT 1",
            "SHOW DATABASES",
            "SELECT DATABASE()",
            "SELECT * FROM source",
            "SELECT FROM",
        ]
        .into_iter()
        .enumerate()
        {
            let status = if sql == "SELECT FROM" {
                StatusCode::InvalidSyntax
            } else {
                StatusCode::Success
            };
            let timer = METRIC_SERVER_GRPC_DB_REQUEST_TIMER.with_label_values(&[
                "public",
                "query.sql",
                status.as_ref(),
            ]);
            let before = timer.get_sample_count();
            let result = run_flight_sql(sql).await;
            let mut expected = vec![
                ("grpc", "public".to_string()),
                ("pre", "public".to_string()),
            ];
            if status == StatusCode::InvalidSyntax {
                assert!(result.is_err());
            } else {
                result.unwrap();
                expected.extend([
                    ("post", "public".to_string()),
                    ("permission", "public".to_string()),
                ]);
            }
            assert!(timer.get_sample_count() > before, "{sql}");
            assert_eq!(index + 1, counting_catalog.schema_exists_calls(), "{sql}");
            assert_eq!(
                expected,
                std::mem::take(&mut *recorder.schemas.lock().unwrap()),
                "{sql}"
            );
        }

        // Direct SQL callers also resolve the schema before pre_parsing.
        let ctx_with_public = Arc::new(QueryContext::with_channel("greptime", "", Channel::Grpc));
        ctx_with_public.set_allow_default_schema_fallback(true);
        let output = instance
            .do_query_inner("SELECT DATABASE()", ctx_with_public)
            .await
            .remove(0)
            .unwrap();
        assert!(output.data.pretty_print().await.contains("public"));
        assert_eq!(
            recorder.schemas.lock().unwrap()[0],
            ("pre", "public".to_string())
        );

        let missing_catalog = catalog::memory::MemoryCatalogManager::new();
        missing_catalog.register_catalog_sync("greptime").unwrap();
        missing_catalog
            .register_schema_sync(catalog::RegisterSchemaRequest {
                catalog: "greptime".to_string(),
                schema: "information_schema".to_string(),
            })
            .unwrap();
        let counting_missing = Arc::new(CountingCatalogManager::new(missing_catalog));
        let missing_instance = Arc::new(
            test_instance_with_counting_catalog(counting_missing.clone(), Plugins::new()).await?,
        );
        counting_missing.reset_counts();

        let ctx_select_1 = Arc::new(QueryContext::with_channel("greptime", "", Channel::Grpc));
        ctx_select_1.set_allow_default_schema_fallback(true);
        missing_instance
            .do_query_inner("SELECT 1", ctx_select_1.clone())
            .await
            .remove(0)
            .unwrap();
        assert_eq!("", ctx_select_1.current_schema());
        assert_eq!(1, counting_missing.schema_exists_calls());

        let ctx_db = Arc::new(QueryContext::with_channel("greptime", "", Channel::Grpc));
        ctx_db.set_allow_default_schema_fallback(true);
        let db_out = missing_instance
            .do_query_inner("SELECT DATABASE() IS NULL", ctx_db)
            .await
            .remove(0)
            .unwrap();
        assert!(db_out.data.pretty_print().await.contains("true"));
        assert_eq!(2, counting_missing.schema_exists_calls());

        let ctx_table = Arc::new(QueryContext::with_channel("greptime", "", Channel::Grpc));
        ctx_table.set_allow_default_schema_fallback(true);
        let err = missing_instance
            .do_query_inner("SELECT * FROM source", ctx_table)
            .await
            .remove(0)
            .unwrap_err();
        assert_eq!(StatusCode::DatabaseNotFound, err.status_code());
        assert_eq!(3, counting_missing.schema_exists_calls());
        Ok(())
    }
}
