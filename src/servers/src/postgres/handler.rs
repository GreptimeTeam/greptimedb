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

use std::fmt::Debug;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use common_query::{Output, OutputData};
use common_recordbatch::RecordBatch;
use common_recordbatch::error::Result as RecordBatchResult;
use common_telemetry::{debug, info, tracing};
use datafusion::sql::sqlparser::ast::{CopyTarget, Statement as SqlParserStatement};
use datafusion_common::ParamValues;
use datafusion_expr::LogicalPlan;
use datafusion_pg_catalog::sql::PostgresCompatibilityParser;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{Schema, SchemaRef};
use futures::{Sink, SinkExt, Stream, StreamExt, future, stream};
use operator::statement::{admin_output_schema, ddl_procedure_id_schema};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{
    CopyResponse, DataRowEncoder, DescribePortalResponse, DescribeStatementResponse, FieldInfo,
    QueryResponse, Response, Tag,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::{ClientInfo, ErrorHandler, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::copy::CopyData;
use pgwire::messages::data::DataRow;
use query::dist_analyze_output_schema;
use query::planner::DfLogicalPlanner;
use query::query_engine::DescribeResult;
use query::sql::{
    DESCRIBE_TABLE_OUTPUT_SCHEMA, SHOW_CREATE_DATABASE_OUTPUT_SCHEMA,
    SHOW_CREATE_FLOW_OUTPUT_SCHEMA, SHOW_CREATE_TABLE_OUTPUT_SCHEMA,
    SHOW_CREATE_VIEW_OUTPUT_SCHEMA, show_variable_column_name,
};
use servers_api::error::{DataFusionSnafu, InferParameterTypesSnafu, Result};
use session::Session;
use session::context::QueryContextRef;
use snafu::ResultExt;
use sql::dialect::PostgreSqlDialect;
use sql::parser::{ParseOptions, ParserContext};
use sql::statements::statement::Statement;

use crate::SqlPlan;
use crate::postgres::copy_out::{
    ArrowCopyOutStream, CopyOutFormat, RowCopyFormat, arrow_copy_response,
    reject_unparsable_copy_to_stdout,
};
use crate::postgres::types::*;
use crate::postgres::utils::convert_err;
use crate::postgres::{PostgresServerHandlerInner, copy_in, fixtures};
use crate::query_handler::sql::ServerSqlQueryHandlerRef;

impl PostgresServerHandlerInner {
    /// Creates a query context carrying this connection's batching
    /// selection, so write paths can route through the pending-rows
    /// batcher when it is enabled.
    pub(super) fn new_query_context(&self) -> QueryContextRef {
        let mut ctx = self.session.new_query_context();
        Arc::make_mut(&mut ctx).set_batching_enabled(self.batching_enabled);
        ctx
    }
}

#[async_trait]
impl SimpleQueryHandler for PostgresServerHandlerInner {
    #[tracing::instrument(skip_all, fields(protocol = "postgres"))]
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let query_ctx = self.new_query_context();
        let db = query_ctx.get_db_string();
        let _timer = crate::metrics::METRIC_POSTGRES_QUERY_TIMER
            .with_label_values(&[crate::metrics::METRIC_POSTGRES_SIMPLE_QUERY, db.as_str()])
            .start_timer();

        if query.is_empty() {
            // early return if query is empty
            return Ok(vec![Response::EmptyQuery]);
        }

        // A leading COPY FROM STDIN takes over the connection for the copy
        // sub-protocol; it is parsed textually so the WITH clause may carry
        // options beyond sqlparser's COPY grammar. It must run alone.
        if let Some(copy_from_stdin) = copy_in::copy_from_stdin_from_sql(query)? {
            let response = self.begin_copy_in(copy_from_stdin).await?;
            send_warning_opt(client, query_ctx).await?;
            return Ok(vec![response]);
        }

        let parsed_query = self.query_parser.compatibility_parser.parse(query);

        // A COPY FROM STDIN trailing other statements must be rejected;
        // the textual scanner above only sees statement-leading COPYs.
        if let Ok(statements) = &parsed_query
            && statements.iter().any(copy_in::is_copy_from_stdin)
        {
            return Err(copy_in::copy_in_must_run_alone_error());
        }

        let queries = match &parsed_query {
            Ok(statements) => {
                // Comments, whitespace and empty statements also require EmptyQueryResponse.
                if statements.is_empty() {
                    return Ok(vec![Response::EmptyQuery]);
                }
                // Resolve every COPY OUT format before anything runs: an
                // unsupported one must fail the whole batch here, not only
                // its own statement after the rest of the batch executed.
                let sole_statement_sql = (statements.len() == 1).then_some(query);
                let mut queries = Vec::with_capacity(statements.len());
                for statement in statements {
                    queries.push((
                        statement_to_query(statement, sole_statement_sql),
                        copy_to_stdout_format(statement)?,
                    ));
                }
                queries
            }
            Err(_) => {
                // GreptimeDB's own parser may still run this batch, but it
                // turns COPY ... TO STDOUT into its inner query: no COPY
                // format can be resolved and no copy-out can be served.
                reject_unparsable_copy_to_stdout(query)?;
                vec![(query.to_string(), None)]
            }
        };

        // Fixture statements are answered one by one; the statements between
        // them run as one batch, so a fixture never swallows its neighbours.
        let mut results = Vec::with_capacity(queries.len());
        let mut batch = Vec::new();
        for (query, copy_format) in queries {
            if let Some(resps) = fixtures::process(&query, query_ctx.clone()) {
                self.run_simple_batch(std::mem::take(&mut batch), &query_ctx, &mut results)
                    .await?;
                results.extend(resps);
            } else {
                batch.push((query, copy_format));
            }
        }
        self.run_simple_batch(batch, &query_ctx, &mut results)
            .await?;

        send_warning_opt(client, query_ctx).await?;
        Ok(results)
    }
}

impl PostgresServerHandlerInner {
    /// Each entry carries the COPY OUT format `do_query` resolved for its
    /// statement, so an unsupported format was already rejected before any
    /// of the batch ran.
    async fn run_simple_batch(
        &self,
        batch: Vec<(String, Option<CopyOutFormat>)>,
        query_ctx: &QueryContextRef,
        results: &mut Vec<Response>,
    ) -> PgWireResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let query = batch
            .iter()
            .map(|(query, _)| query.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let outputs = self.query_handler.do_query(&query, query_ctx.clone()).await;
        for (idx, output) in outputs.into_iter().enumerate() {
            let copy_format = batch.get(idx).and_then(|(_, format)| *format);
            let resp = if let Some(format) = copy_format {
                output_to_copy_response(query_ctx.clone(), output, format)?
            } else {
                output_to_query_response(query_ctx.clone(), output, &Format::UnifiedText)?
            };
            results.push(resp);
        }
        Ok(())
    }
}

/// `sole_statement_sql` is the original SQL when it holds only `statement`.
fn statement_to_query(statement: &SqlParserStatement, sole_statement_sql: Option<&str>) -> String {
    // `copy_to_stdout_format` has resolved the options. GreptimeDB's parser
    // only skips `[WITH] (...)` after STDOUT, and sqlparser does not round-trip
    // every option value, so the reparsed query carries none of them.
    if let SqlParserStatement::Copy {
        target: CopyTarget::Stdout,
        options,
        legacy_options,
        ..
    } = statement
        && (!options.is_empty() || !legacy_options.is_empty())
    {
        let mut statement = statement.clone();
        if let SqlParserStatement::Copy {
            options,
            legacy_options,
            ..
        } = &mut statement
        {
            options.clear();
            legacy_options.clear();
        }
        return statement.to_string();
    }
    // sqlparser keeps only the words of a SHOW it does not know, e.g. `SHOW FLOWS LIKE 'f%'` loses the pattern.
    // Only a SHOW with a filter needs the original text: a plain variable SHOW
    // is rebuilt without comments, which the `^SHOW` fixture pattern relies on.
    if let SqlParserStatement::ShowVariable { variable } = statement
        && variable.iter().any(|word| {
            word.value.eq_ignore_ascii_case("like") || word.value.eq_ignore_ascii_case("where")
        })
        && let Some(sql) = sole_statement_sql
    {
        return sql.to_string();
    }
    if let SqlParserStatement::ShowVariable { variable } = statement
        && variable.len() > 1
        && (variable[0].value.eq_ignore_ascii_case("query")
            || variable[0].value.eq_ignore_ascii_case("datafusion"))
    {
        return format!(
            "SHOW {}",
            variable
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(".")
        );
    }
    statement.to_string()
}

async fn send_warning_opt<C>(client: &mut C, query_context: QueryContextRef) -> PgWireResult<()>
where
    C: Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    if let Some(warning) = query_context.warning() {
        client
            .feed(PgWireBackendMessage::NoticeResponse(
                ErrorInfo::new(
                    PgErrorSeverity::Warning.to_string(),
                    PgErrorCode::Ec01000.code(),
                    warning.clone(),
                )
                .into(),
            ))
            .await?;
    }

    Ok(())
}

pub(crate) fn output_to_query_response(
    query_ctx: QueryContextRef,
    output: Result<Output>,
    field_format: &Format,
) -> PgWireResult<Response> {
    match output {
        Ok(o) => match o.data {
            OutputData::AffectedRows(rows) => {
                Ok(Response::Execution(Tag::new("OK").with_rows(rows)))
            }
            OutputData::Stream(record_stream) => {
                let schema = record_stream.schema();
                recordbatches_to_query_response(query_ctx, record_stream, schema, field_format)
            }
            OutputData::RecordBatches(recordbatches) => {
                let schema = recordbatches.schema();
                recordbatches_to_query_response(
                    query_ctx,
                    recordbatches.as_stream(),
                    schema,
                    field_format,
                )
            }
        },
        Err(e) => Err(convert_err(e)),
    }
}

type RowStream<T> = Pin<Box<dyn Stream<Item = PgWireResult<T>> + Send + Unpin>>;

fn recordbatches_to_query_response<S>(
    query_ctx: QueryContextRef,
    recordbatches_stream: S,
    schema: SchemaRef,
    field_format: &Format,
) -> PgWireResult<Response>
where
    S: Stream<Item = RecordBatchResult<RecordBatch>> + Send + Unpin + 'static,
{
    let format_options = format_options_from_query_ctx(&query_ctx);
    let pg_schema = Arc::new(
        schema_to_pg(schema.as_ref(), field_format, Some(format_options)).map_err(convert_err)?,
    );

    let encoder = DataRowEncoder::new(pg_schema.clone());
    let row_stream = RecordBatchRowStream::new(
        pg_schema.clone(),
        schema.clone(),
        recordbatches_stream,
        encoder,
    );

    let data_row_stream: RowStream<DataRow> = Box::pin(
        row_stream
            .map(move |result| match result {
                Ok(rows) => Box::pin(stream::iter(rows.into_iter().map(Ok))) as RowStream<DataRow>,
                Err(e) => Box::pin(stream::once(future::ready(Err(e)))) as RowStream<DataRow>,
            })
            .flatten(),
    );

    Ok(Response::Query(QueryResponse::new(
        pg_schema,
        data_row_stream,
    )))
}

pub(crate) fn output_to_copy_response(
    query_ctx: QueryContextRef,
    output: Result<Output>,
    format: CopyOutFormat,
) -> PgWireResult<Response> {
    match output {
        Ok(o) => match o.data {
            OutputData::AffectedRows(_) => Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".to_string(),
                "42601".to_string(),
                "COPY cannot be used with non-query statements".to_string(),
            )))),
            OutputData::Stream(record_stream) => {
                let schema = record_stream.schema();
                recordbatches_to_copy_response(query_ctx, record_stream, schema, format)
            }
            OutputData::RecordBatches(recordbatches) => {
                let schema = recordbatches.schema();
                recordbatches_to_copy_response(query_ctx, recordbatches.as_stream(), schema, format)
            }
        },
        Err(e) => Err(convert_err(e)),
    }
}

/// Routes a record batch stream to its COPY OUT encoder: Arrow is a
/// self-describing byte stream; the row formats go through pgwire's
/// per-row encoders.
fn recordbatches_to_copy_response<S>(
    query_ctx: QueryContextRef,
    recordbatches_stream: S,
    schema: SchemaRef,
    format: CopyOutFormat,
) -> PgWireResult<Response>
where
    S: Stream<Item = RecordBatchResult<RecordBatch>> + Send + Unpin + 'static,
{
    match format.row() {
        None => Ok(Response::CopyOut(arrow_copy_response(
            schema.num_columns(),
            ArrowCopyOutStream::try_new(schema, recordbatches_stream)?,
        ))),
        Some(row) => {
            recordbatches_to_row_copy_response(query_ctx, recordbatches_stream, schema, row)
        }
    }
}

fn recordbatches_to_row_copy_response<S>(
    query_ctx: QueryContextRef,
    recordbatches_stream: S,
    schema: SchemaRef,
    format: RowCopyFormat,
) -> PgWireResult<Response>
where
    S: Stream<Item = RecordBatchResult<RecordBatch>> + Send + Unpin + 'static,
{
    let format_options = format_options_from_query_ctx(&query_ctx);
    let pg_fields = schema_to_pg(schema.as_ref(), &Format::UnifiedText, Some(format_options))
        .map_err(convert_err)?;

    // Render timestamps with an explicit session-timezone offset so the
    // exported text carries the instant unambiguously: the timezone-aware
    // COPY IN decoder honors embedded offsets, keeping COPY OUT -> COPY IN
    // round trips exact in non-UTC sessions (matching SQL INSERT parity).
    // This touches both halves of the encoder: the arrow schema drives
    // value conversion into a tz-aware DateTime, and the pg field type
    // selects the offset-bearing text format.
    let arrow_schema_override = copy_out_schema_with_timezone(&schema, &query_ctx);
    let pg_fields = if arrow_schema_override.is_some() {
        pg_fields
            .into_iter()
            .map(|mut field| {
                if field.datatype() == &Type::TIMESTAMP {
                    field = FieldInfo::new(
                        field.name().to_string(),
                        None,
                        None,
                        Type::TIMESTAMPTZ,
                        field.format(),
                    )
                    .with_type_size(field.type_size())
                    .with_type_modifier(field.type_modifier());
                }
                field
            })
            .collect::<Vec<_>>()
    } else {
        pg_fields
    };

    let pg_schema = Arc::new(pg_fields);
    let num_columns = pg_schema.len();
    let header = format.header(&pg_schema)?;
    let copy_encoder = format.encoder(pg_schema.clone());

    let row_stream = RecordBatchRowStream::new(
        pg_schema.clone(),
        schema.clone(),
        recordbatches_stream,
        copy_encoder,
    )
    .with_arrow_schema_override(arrow_schema_override);

    // The header is its own CopyData message, as in PostgreSQL. pgwire counts
    // it in the `COPY n` tag, so the tag is one more than the rows copied.
    let copy_stream: RowStream<CopyData> = Box::pin(
        stream::iter(header.map(Ok)).chain(
            row_stream
                .map(move |result| match result {
                    Ok(rows) => {
                        Box::pin(stream::iter(rows.into_iter().map(Ok))) as RowStream<CopyData>
                    }
                    Err(e) => Box::pin(stream::once(future::ready(Err(e)))) as RowStream<CopyData>,
                })
                .flatten(),
        ),
    );

    Ok(Response::CopyOut(CopyResponse::new(
        format.wire_format_code(),
        num_columns,
        copy_stream,
    )))
}

pub struct DefaultQueryParser {
    query_handler: ServerSqlQueryHandlerRef,
    session: Arc<Session>,
    compatibility_parser: PostgresCompatibilityParser,
}

impl DefaultQueryParser {
    pub fn new(query_handler: ServerSqlQueryHandlerRef, session: Arc<Session>) -> Self {
        DefaultQueryParser {
            query_handler,
            session,
            compatibility_parser: PostgresCompatibilityParser::new(),
        }
    }
}

/// A container type of parse result types
#[derive(Clone, Debug)]
pub struct PgSqlPlan {
    pub(crate) plan: SqlPlan,
    pub(crate) copy_to_stdout_format: Option<CopyOutFormat>,
    pub(crate) copy_from_stdin: Option<copy_in::CopyFromStdin>,
}

#[async_trait]
impl QueryParser for DefaultQueryParser {
    type Statement = PgSqlPlan;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>> {
        crate::metrics::METRIC_POSTGRES_PREPARED_COUNT.inc();
        let query_ctx = self.session.new_query_context();

        // do not parse if query is empty or matches rules
        if sql.is_empty() {
            return Ok(None);
        }

        if fixtures::matches(sql) {
            return Ok(Some(PgSqlPlan {
                plan: SqlPlan::Shortcut(sql.to_string()),
                copy_to_stdout_format: None,
                copy_from_stdin: None,
            }));
        }

        // A COPY FROM STDIN is parsed textually — not through sqlparser —
        // so the WITH clause may carry options beyond sqlparser's COPY
        // grammar; the extended query handler starts the copy sub-protocol
        // when the statement is executed.
        if let Some(copy_from_stdin) = copy_in::copy_from_stdin_from_sql(sql)? {
            return Ok(Some(PgSqlPlan {
                plan: SqlPlan::Shortcut(sql.to_string()),
                copy_to_stdout_format: None,
                copy_from_stdin: Some(copy_from_stdin),
            }));
        }

        let parsed_statements = self.compatibility_parser.parse(sql);
        let (sql, copy_to_stdout_format) = if let Ok(mut statements) = parsed_statements {
            if statements.is_empty() {
                return Ok(None);
            }
            if statements.len() > 1 {
                return Err(PgWireError::UserError(Box::new(
                    PgErrorCode::Ec42601.to_err_info(
                        "cannot insert multiple commands into a prepared statement".to_string(),
                    ),
                )));
            }
            let first_stmt = statements.remove(0);
            let format = copy_to_stdout_format(&first_stmt)?;
            (statement_to_query(&first_stmt, Some(sql)), format)
        } else {
            // bypass the error: it can run into error because of different
            // versions of sqlparser
            reject_unparsable_copy_to_stdout(sql)?;
            (sql.to_string(), None)
        };

        let mut stmts = ParserContext::create_with_dialect(
            &sql,
            &PostgreSqlDialect {},
            ParseOptions::default(),
        )
        .map_err(convert_err)?;
        if stmts.len() != 1 {
            Err(PgWireError::UserError(Box::new(ErrorInfo::from(
                PgErrorCode::Ec42P14,
            ))))
        } else {
            let stmt = stmts.remove(0);

            if let Some(logical_plan) = self
                .query_handler
                .do_describe(stmt.clone(), query_ctx)
                .await
                .map_err(convert_err)?
                .map(|DescribeResult { logical_plan }| logical_plan)
            {
                Ok(Some(PgSqlPlan {
                    plan: SqlPlan::Plan(logical_plan, stmt),
                    copy_to_stdout_format,
                    copy_from_stdin: None,
                }))
            } else {
                Ok(Some(PgSqlPlan {
                    plan: SqlPlan::Statement(stmt, sql),
                    copy_to_stdout_format,
                    copy_from_stdin: None,
                }))
            }
        }
    }

    fn get_parameter_types(&self, _stmt: &Self::Statement) -> PgWireResult<Vec<Type>> {
        // we have our own implementation of describes in ExtendedQueryHandler
        // so we don't use these methods
        Err(PgWireError::ApiError(
            "get_parameter_types is not expected to be called".into(),
        ))
    }

    fn get_result_schema(
        &self,
        _stmt: &Self::Statement,
        _column_format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        // we have our own implementation of describes in ExtendedQueryHandler
        // so we don't use these methods
        Err(PgWireError::ApiError(
            "get_result_schema is not expected to be called".into(),
        ))
    }
}

#[async_trait]
impl ExtendedQueryHandler for PostgresServerHandlerInner {
    type Statement = PgSqlPlan;
    type QueryParser = DefaultQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.query_parser.clone()
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let query_ctx = self.new_query_context();
        let db = query_ctx.get_db_string();
        let _timer = crate::metrics::METRIC_POSTGRES_QUERY_TIMER
            .with_label_values(&[crate::metrics::METRIC_POSTGRES_EXTENDED_QUERY, db.as_str()])
            .start_timer();

        let pg_sql_plan = &portal.statement.statement;
        let sql_plan = &pg_sql_plan.plan;

        // A COPY FROM STDIN takes over the connection for the copy
        // sub-protocol.
        if let Some(copy_from_stdin) = &pg_sql_plan.copy_from_stdin {
            let response = self.begin_copy_in(copy_from_stdin.clone()).await?;
            send_warning_opt(client, query_ctx).await?;
            return Ok(response);
        }

        let output = match sql_plan {
            SqlPlan::Shortcut(query) => {
                if let Some(mut resps) = fixtures::process(query, query_ctx.clone()) {
                    send_warning_opt(client, query_ctx).await?;
                    // if the statement matches our predefined rules, return it early
                    return Ok(resps.remove(0));
                } else {
                    // unreachable logic
                    return Ok(Response::EmptyQuery);
                }
            }
            SqlPlan::Plan(plan, stmt) => {
                let values = parameters_to_scalar_values(plan, portal)?;
                let plan = plan
                    .clone()
                    .replace_params_with_values(&ParamValues::List(
                        values.into_iter().map(Into::into).collect(),
                    ))
                    .context(DataFusionSnafu)
                    .map_err(convert_err)?;
                self.query_handler
                    .do_exec_plan(plan, Some(stmt.clone()), query_ctx.clone())
                    .await
            }
            SqlPlan::Statement(_stmt, query) => {
                // We won't replace params from statement manually any more.
                // Newer version of datafusion can generate plan for SELECT/INSERT/UPDATE/DELETE.
                // Only CREATE TABLE and others minor statements cannot generate sql plan,
                // in this case, we assume these statements will not carry parameters
                // and execute them directly.
                self.query_handler
                    .do_query(query, query_ctx.clone())
                    .await
                    .remove(0)
            }
        };

        send_warning_opt(client, query_ctx.clone()).await?;

        if let Some(format) = &pg_sql_plan.copy_to_stdout_format {
            output_to_copy_response(query_ctx, output, *format)
        } else {
            output_to_query_response(query_ctx, output, &portal.result_column_format)
        }
    }

    async fn do_describe_statement<C>(
        &self,
        _client: &mut C,
        stmt: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let sql_plan = &stmt.statement.plan;
        // client provided parameter types, can be empty if client doesn't try to parse statement
        let provided_param_types = &stmt.parameter_types;
        let server_inferenced_types = if let SqlPlan::Plan(plan, _) = &sql_plan {
            let param_types = DfLogicalPlanner::get_inferred_parameter_types(plan)
                .context(InferParameterTypesSnafu)
                .map_err(convert_err)?
                .into_iter()
                .map(|(k, v)| (k, v.map(|v| ConcreteDataType::from_arrow_type(&v))))
                .collect();

            let types = param_types_to_pg_types(&param_types).map_err(convert_err)?;

            Some(types)
        } else {
            None
        };

        let param_count = if provided_param_types.is_empty() {
            server_inferenced_types
                .as_ref()
                .map(|types| types.len())
                .unwrap_or(0)
        } else {
            provided_param_types.len()
        };

        let param_types = (0..param_count)
            .map(|i| {
                let client_type = provided_param_types.get(i);
                // use server type when client provided type is None (oid: 0 or other invalid values)
                match client_type {
                    Some(Some(client_type)) => client_type.clone(),
                    _ => server_inferenced_types
                        .as_ref()
                        .and_then(|types| types.get(i).cloned())
                        .unwrap_or(Type::UNKNOWN),
                }
            })
            .collect::<Vec<_>>();

        let fields = describe_fields(&stmt.statement, &Format::UnifiedText, &self.session)?;

        Ok(DescribeStatementResponse::new(param_types, fields))
    }

    async fn do_describe_portal<C>(
        &self,
        _client: &mut C,
        portal: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let format = &portal.result_column_format;

        let fields = describe_fields(&portal.statement.statement, format, &self.session)?;

        Ok(DescribePortalResponse::new(fields))
    }
}

fn describe_fields(
    pg_sql_plan: &PgSqlPlan,
    format: &Format,
    session: &Arc<Session>,
) -> PgWireResult<Vec<FieldInfo>> {
    // Only Arrow skips the field description: its payload is
    // self-describing and may hold types the PostgreSQL wire cannot carry,
    // so mapping its schema here would fail the prepare instead of the
    // export. The row formats keep describing their fields.
    if pg_sql_plan.copy_to_stdout_format == Some(CopyOutFormat::Arrow) {
        return Ok(vec![]);
    }
    let sql_plan = &pg_sql_plan.plan;
    match sql_plan {
        // Execution swaps in DistAnalyzeExec (stage/node/plan), whose schema
        // differs from the logical `Analyze` plan's (plan_type/plan).
        SqlPlan::Plan(LogicalPlan::Analyze(_), _) => {
            let schema: Schema =
                Schema::try_from(dist_analyze_output_schema()).map_err(convert_err)?;
            schema_to_pg(&schema, format, None).map_err(convert_err)
        }
        // query
        SqlPlan::Plan(plan, _) if !matches!(plan, LogicalPlan::Dml(_) | LogicalPlan::Ddl(_)) => {
            let schema: Schema = plan.schema().clone().try_into().map_err(convert_err)?;
            schema_to_pg(&schema, format, None).map_err(convert_err)
        }
        SqlPlan::Statement(Statement::ShowCreateDatabase(_), _) => {
            schema_to_pg(&SHOW_CREATE_DATABASE_OUTPUT_SCHEMA, format, None).map_err(convert_err)
        }
        SqlPlan::Statement(Statement::ShowCreateTable(_), _) => {
            schema_to_pg(&SHOW_CREATE_TABLE_OUTPUT_SCHEMA, format, None).map_err(convert_err)
        }
        SqlPlan::Statement(Statement::ShowCreateFlow(_), _) => {
            schema_to_pg(&SHOW_CREATE_FLOW_OUTPUT_SCHEMA, format, None).map_err(convert_err)
        }
        SqlPlan::Statement(Statement::ShowCreateView(_), _) => {
            schema_to_pg(&SHOW_CREATE_VIEW_OUTPUT_SCHEMA, format, None).map_err(convert_err)
        }
        #[cfg(feature = "enterprise")]
        SqlPlan::Statement(Statement::ShowCreateTrigger(_), _) => Ok(vec![
            FieldInfo::new(
                "name".to_string(),
                None,
                None,
                Type::TEXT,
                format.format_for(0),
            ),
            FieldInfo::new(
                "create_statement".to_string(),
                None,
                None,
                Type::TEXT,
                format.format_for(1),
            ),
        ]),
        // SHOW FLOW STATUS returns six columns; return their descriptions so
        // prepared/extended-protocol clients receive the correct row description.
        SqlPlan::Statement(Statement::ShowFlowStatus(_), _) => Ok(vec![
            FieldInfo::new(
                "flow_id".to_string(),
                None,
                None,
                Type::INT8, // matches type_gt_to_pg(UInt32) — do not use INT4
                format.format_for(0),
            ),
            FieldInfo::new(
                "flow_name".to_string(),
                None,
                None,
                Type::TEXT,
                format.format_for(1),
            ),
            FieldInfo::new(
                "start_time".to_string(),
                None,
                None,
                Type::TIMESTAMP,
                format.format_for(2),
            ),
            FieldInfo::new(
                "last_execution_time".to_string(),
                None,
                None,
                Type::TIMESTAMP,
                format.format_for(3),
            ),
            FieldInfo::new(
                "uptime_seconds".to_string(),
                None,
                None,
                Type::INT8,
                format.format_for(4),
            ),
            FieldInfo::new(
                "state_size".to_string(),
                None,
                None,
                Type::NUMERIC,
                format.format_for(5),
            ),
        ]),
        // we will not support other show statements for extended query protocol at least for now.
        // because the return columns is not predictable at this stage
        SqlPlan::Shortcut(query) => {
            // test if query caught by fixture
            if let Some(mut resp) = fixtures::process(query, session.new_query_context())
                && let Response::Query(query_response) = resp.remove(0)
            {
                Ok((*query_response.row_schema()).clone())
            } else {
                // fallback to NoData
                Ok(vec![])
            }
        }
        SqlPlan::Statement(Statement::ShowVariables(show), _) => Ok(vec![FieldInfo::new(
            show_variable_column_name(&show.variable),
            None,
            None,
            Type::TEXT,
            format.format_for(0),
        )]),
        // Mirrors `query::sql::show_status` (currently always empty).
        SqlPlan::Statement(Statement::ShowStatus(_), _) => Ok(vec![
            FieldInfo::new(
                "Variable_name".to_string(),
                None,
                None,
                Type::TEXT,
                format.format_for(0),
            ),
            FieldInfo::new(
                "Value".to_string(),
                None,
                None,
                Type::TEXT,
                format.format_for(1),
            ),
        ]),
        SqlPlan::Statement(Statement::ShowSearchPath(_), _) => Ok(vec![FieldInfo::new(
            "search_path".to_string(),
            None,
            None,
            Type::TEXT,
            format.format_for(0),
        )]),
        // Mirrors `query::sql::describe_table`.
        SqlPlan::Statement(Statement::DescribeTable(_), _) => {
            schema_to_pg(&DESCRIBE_TABLE_OUTPUT_SCHEMA, format, None).map_err(convert_err)
        }
        // Single column typed with the function's return type (see
        // `operator::statement::admin_output_schema`).
        SqlPlan::Statement(Statement::Admin(admin), _) => {
            let query_ctx = session.new_query_context();
            match admin_output_schema(admin, &query_ctx) {
                Some(schema) => schema_to_pg(&schema, format, None).map_err(convert_err),
                // Unresolvable; execution will surface the error.
                None => Ok(vec![]),
            }
        }
        // `TRUNCATE` and repartitioning `ALTER TABLE` with `wait = false`
        // return the procedure ID as one row.
        SqlPlan::Statement(stmt, _) if let Some(schema) = ddl_procedure_id_schema(stmt) => {
            schema_to_pg(&schema, format, None).map_err(convert_err)
        }
        // Describe from the declared cursor's schema.
        SqlPlan::Statement(Statement::FetchCursor(fetch), _) => {
            let cursor_name = fetch.cursor_name.to_string();
            match session.get_cursor(&cursor_name) {
                Some(cursor) => schema_to_pg(&cursor.schema(), format, None).map_err(convert_err),
                // Cursor not declared yet; execution will error.
                None => Ok(vec![]),
            }
        }
        _ => {
            // NoData
            Ok(vec![])
        }
    }
}

impl ErrorHandler for PostgresServerHandlerInner {
    fn on_error<C>(&self, _client: &C, error: &mut PgWireError)
    where
        C: ClientInfo,
    {
        match error {
            PgWireError::IoError(e) => debug!("Postgres client disconnected: {}", e),
            _ => info!("Postgres interface error: {}", error),
        }
    }
}

/// Rewrites timestamp fields of the table's arrow schema to carry the
/// session timezone, so COPY OUT renders them with an explicit offset
/// (`2024-01-01 08:00:00+08:00`). Returns `None` when there is nothing
/// to rewrite (no naive timestamps or a UTC session leaving output as-is
/// is fine either way — offsets are always unambiguous on re-import).
fn copy_out_schema_with_timezone(
    schema: &SchemaRef,
    query_ctx: &QueryContextRef,
) -> Option<Arc<arrow::datatypes::Schema>> {
    let timezone = query_ctx.timezone().to_string();
    let arrow_schema = schema.arrow_schema();
    let mut changed = false;
    let fields = arrow_schema
        .fields()
        .iter()
        .map(|field| match field.data_type() {
            arrow::datatypes::DataType::Timestamp(unit, None) => {
                changed = true;
                field
                    .as_ref()
                    .clone()
                    .with_data_type(arrow::datatypes::DataType::Timestamp(
                        *unit,
                        Some(Arc::from(timezone.as_str())),
                    ))
            }
            _ => field.as_ref().clone(),
        })
        .collect::<Vec<_>>();
    changed.then(|| Arc::new(arrow::datatypes::Schema::new(fields)))
}

/// The format of a `COPY ... TO STDOUT` statement, `None` for any other
/// statement.
fn copy_to_stdout_format(statement: &SqlParserStatement) -> PgWireResult<Option<CopyOutFormat>> {
    let SqlParserStatement::Copy {
        target,
        options,
        legacy_options,
        ..
    } = statement
    else {
        return Ok(None);
    };
    if !matches!(target, CopyTarget::Stdout) {
        return Ok(None);
    }
    CopyOutFormat::from_options(options, legacy_options).map(Some)
}

#[cfg(test)]
mod tests {
    use datafusion_pg_catalog::sql::PostgresCompatibilityParser;
    use sql::statements::show::ShowKind;

    use super::*;
    use crate::postgres::copy_out::DelimitedOptions;

    fn parse_copy_statement(sql: &str) -> SqlParserStatement {
        let parser = PostgresCompatibilityParser::new();
        let statements = parser.parse(sql).unwrap();
        statements.into_iter().next().unwrap()
    }

    fn copy_out_format(sql: &str) -> Option<CopyOutFormat> {
        copy_to_stdout_format(&parse_copy_statement(sql)).unwrap()
    }

    #[test]
    fn test_check_copy_out_with_csv_format() {
        assert_eq!(
            copy_out_format("COPY (SELECT 1) TO STDOUT WITH (FORMAT CSV)"),
            Some(CopyOutFormat::Csv(DelimitedOptions::CSV))
        );
    }

    #[test]
    fn test_check_copy_out_with_txt_format() {
        assert_eq!(
            copy_out_format("COPY (SELECT 1) TO STDOUT WITH (FORMAT TXT)"),
            Some(CopyOutFormat::Text(DelimitedOptions::TEXT))
        );
    }

    #[test]
    fn test_check_copy_out_with_binary_format() {
        assert_eq!(
            copy_out_format("COPY (SELECT 1) TO STDOUT WITH (FORMAT BINARY)"),
            Some(CopyOutFormat::Binary)
        );
    }

    #[test]
    fn test_check_copy_out_with_arrow_format() {
        assert_eq!(
            copy_out_format("COPY (SELECT 1) TO STDOUT WITH (FORMAT ARROW)"),
            Some(CopyOutFormat::Arrow)
        );
        assert_eq!(
            copy_out_format("COPY (SELECT 1) TO STDOUT (FORMAT arrow)"),
            Some(CopyOutFormat::Arrow)
        );
    }

    #[test]
    fn test_check_copy_out_rejects_unknown_format() {
        // Never pass an unrecognized format off as a text export.
        let err = copy_to_stdout_format(&parse_copy_statement(
            "COPY (SELECT 1) TO STDOUT WITH (FORMAT parquet)",
        ))
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("does not support format \"parquet\""),
            "{err}"
        );
    }

    #[test]
    fn test_check_copy_out_without_format() {
        assert_eq!(
            copy_out_format("COPY (SELECT 1) TO STDOUT"),
            Some(CopyOutFormat::Text(DelimitedOptions::TEXT))
        );
    }

    #[test]
    fn test_check_copy_out_to_file() {
        let statement =
            parse_copy_statement("COPY (SELECT 1) TO '/path/to/file.csv' WITH (FORMAT CSV)");
        assert_eq!(copy_to_stdout_format(&statement).unwrap(), None);
    }

    #[test]
    fn test_check_copy_out_case_insensitive() {
        assert_eq!(
            copy_out_format("COPY (SELECT 1) TO STDOUT WITH (FORMAT csv)"),
            Some(CopyOutFormat::Csv(DelimitedOptions::CSV))
        );

        assert_eq!(
            copy_out_format("COPY (SELECT 1) TO STDOUT WITH (FORMAT binary)"),
            Some(CopyOutFormat::Binary)
        );
    }

    /// Runs the `COPY ... TO STDOUT` statement `sql` over a fixed two-column
    /// result and returns the payload of each CopyData message.
    async fn copy_out(sql: &str) -> Vec<String> {
        use common_recordbatch::RecordBatches;
        use datatypes::schema::ColumnSchema;
        use datatypes::vectors::{Int64Vector, StringVector};
        use session::context::QueryContext;

        let format = copy_out_format(sql).unwrap();
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("v|al", ConcreteDataType::int64_datatype(), true),
        ]));
        let batches = RecordBatches::try_from_columns(
            schema,
            vec![
                Arc::new(StringVector::from(vec!["a,b|c"])) as _,
                Arc::new(Int64Vector::from_slice([1])) as _,
            ],
        )
        .unwrap();
        let Response::CopyOut(response) = output_to_copy_response(
            QueryContext::arc(),
            Ok(Output::new_with_record_batches(batches)),
            format,
        )
        .unwrap() else {
            panic!("expected a copy-out response");
        };
        response
            .data_stream
            .map(|data| String::from_utf8(data.unwrap().data.to_vec()).unwrap())
            .collect()
            .await
    }

    #[tokio::test]
    async fn test_copy_out_honors_delimiter_and_header() {
        // PostgreSQL sends the header and each row as separate CopyData messages.
        assert_eq!(
            copy_out("COPY (SELECT 1) TO STDOUT WITH (FORMAT csv, DELIMITER '|', HEADER)").await,
            ["host|\"v|al\"\n", "\"a,b|c\"|1\n"]
        );
        assert_eq!(
            copy_out("COPY (SELECT 1) TO STDOUT WITH (FORMAT csv, HEADER false)").await,
            ["\"a,b|c\",1\n"]
        );
        assert_eq!(
            copy_out("COPY (SELECT 1) TO STDOUT WITH (DELIMITER '|', HEADER true)").await,
            ["host|v\\|al\n", "a,b\\|c|1\n"]
        );
        // psql's \copy forwards its options in the pre-9.0 syntax.
        assert_eq!(
            copy_out("COPY (SELECT 1) TO STDOUT CSV HEADER").await,
            ["host,v|al\n", "\"a,b|c\",1\n"]
        );
        assert_eq!(
            copy_out("COPY (SELECT 1) TO STDOUT DELIMITER ';' CSV").await,
            ["a,b|c;1\n"]
        );
    }

    #[test]
    fn test_check_copy_out_rejects_options_it_cannot_honor() {
        for (sql, message) in [
            (
                "COPY (SELECT 1) TO STDOUT WITH (FORMAT csv, QUOTE '''')",
                "COPY TO STDOUT does not support option QUOTE",
            ),
            (
                "COPY (SELECT 1) TO STDOUT WITH (NULL 'x')",
                "COPY TO STDOUT does not support option NULL",
            ),
            (
                "COPY (SELECT 1) TO STDOUT CSV QUOTE '|'",
                "COPY TO STDOUT does not support option QUOTE",
            ),
            (
                "COPY (SELECT 1) TO STDOUT WITH (DELIMITER ',', HEADER, FORMAT binary)",
                "cannot specify DELIMITER in BINARY mode",
            ),
            (
                "COPY (SELECT 1) TO STDOUT WITH (FORMAT binary, HEADER)",
                "cannot specify HEADER in BINARY mode",
            ),
            (
                "COPY (SELECT 1) TO STDOUT WITH (FORMAT arrow, HEADER)",
                "cannot specify HEADER in ARROW mode",
            ),
            (
                "COPY (SELECT 1) TO STDOUT WITH (DELIMITER 'a')",
                "COPY delimiter cannot be \"a\"",
            ),
            (
                "COPY (SELECT 1) TO STDOUT WITH (FORMAT csv, DELIMITER '\"')",
                "COPY delimiter and quote must be different",
            ),
            (
                "COPY (SELECT 1) TO STDOUT WITH (FORMAT csv, DELIMITER '|', DELIMITER ',')",
                "conflicting or redundant options",
            ),
        ] {
            let err = copy_to_stdout_format(&parse_copy_statement(sql)).unwrap_err();
            assert!(err.to_string().contains(message), "{sql}: {err}");
        }

        let err = copy_to_stdout_format(&parse_copy_statement(
            "COPY (SELECT 1) TO STDOUT CREDENTIALS 'sentinel-secret'",
        ))
        .unwrap_err()
        .to_string();
        assert!(err.contains("does not support option CREDENTIALS"), "{err}");
        assert!(!err.contains("sentinel-secret"), "{err}");
    }

    #[test]
    fn test_copy_to_stdout_reparses_without_its_options() {
        for sql in [
            "COPY (SELECT 1) TO STDOUT CSV HEADER",
            "COPY (SELECT 1) TO STDOUT BINARY",
            "COPY (SELECT 1) TO STDOUT DELIMITER ';' CSV",
            "COPY (SELECT 1) TO STDOUT WITH (FORMAT csv, DELIMITER '''', HEADER)",
        ] {
            let statement = parse_copy_statement(sql);
            assert!(
                copy_to_stdout_format(&statement).unwrap().is_some(),
                "{sql}"
            );
            let query = statement_to_query(&statement, None);
            let statements = ParserContext::create_with_dialect(
                &query,
                &PostgreSqlDialect {},
                ParseOptions::default(),
            )
            .unwrap_or_else(|e| panic!("{sql} -> {query}: {e}"));
            assert_eq!(statements.len(), 1, "{sql} -> {query}");
            assert!(
                matches!(statements[0], Statement::Query(_)),
                "{sql} -> {query}"
            );
        }
    }

    #[test]
    fn test_show_variable_with_comment_still_matches_fixture() {
        let sql = "/* c */ SHOW client_encoding";
        let statement = PostgresCompatibilityParser::new()
            .parse(sql)
            .unwrap()
            .remove(0);
        let query = statement_to_query(&statement, Some(sql));
        assert!(
            fixtures::process(&query, session::context::QueryContext::arc()).is_some(),
            "{sql} -> {query}"
        );
    }

    #[test]
    fn test_show_flows_like_keeps_its_pattern() {
        for sql in ["SHOW FLOWS LIKE 'f%'", "SHOW FLOW STATUS LIKE 'f%'"] {
            let statement = PostgresCompatibilityParser::new()
                .parse(sql)
                .unwrap()
                .remove(0);
            let query = statement_to_query(&statement, Some(sql));
            let statements = ParserContext::create_with_dialect(
                &query,
                &PostgreSqlDialect {},
                ParseOptions::default(),
            )
            .unwrap_or_else(|e| panic!("{sql} -> {query}: {e}"));
            let kind = match &statements[..] {
                [Statement::ShowFlows(show)] => &show.kind,
                [Statement::ShowFlowStatus(show)] => &show.kind,
                other => panic!("{sql} -> {query}: {other:?}"),
            };
            assert!(
                matches!(kind, ShowKind::Like(pattern) if pattern.value == "f%"),
                "{sql} -> {query}: {kind:?}"
            );
        }
    }
}
