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

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use ::auth::{BEARER_TOKEN_USER, Identity, MysqlAuthMethod, Password, UserProviderRef};
use async_trait::async_trait;
use common_catalog::parse_optional_catalog_and_schema_from_db_string;
use common_error::ext::ErrorExt;
use common_frontend::metrics;
use common_query::Output;
use common_telemetry::{debug, error, tracing, warn};
use common_time::Timezone;
use datafusion_common::{ParamValues, ScalarValue};
use datafusion_expr::LogicalPlan;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::Schema;
use itertools::Itertools;
use mysql_common::Value as MysqlValue;
use opensrv_mysql::{
    AsyncMysqlShim, Column, ErrorKind, InitWriter, ParamParser, ParamValue, QueryResultWriter,
    StatementMetaWriter, ValueInner, to_naive_datetime,
};
use parking_lot::RwLock;
use query::planner::DfLogicalPlanner;
use query::query_engine::DescribeResult;
use rand::RngCore;
use session::context::{Channel, QueryContextRef};
use session::{Session, SessionRef};
use snafu::{ResultExt, ensure};
use sql::dialect::MySqlDialect;
use sql::parser::{ParseOptions, ParserContext};
use sql::statements::statement::Statement;
use tokio::io::AsyncWrite;

use crate::SqlPlan;
use crate::metrics::METRIC_AUTH_FAILURE;
use crate::mysql::helper::{self, format_placeholder, transform_placeholders_with_count};
use crate::mysql::writer;
use crate::mysql::writer::{create_mysql_column, handle_err};
use crate::query_handler::sql::ServerSqlQueryHandlerRef;
use servers_api::error::{
    self, DataFrameSnafu, InferParameterTypesSnafu, InvalidPrepareStatementSnafu, Result,
};

/// Parameters for the prepared statement
enum Params<'a> {
    /// Parameters passed through protocol
    ProtocolParams(Vec<ParamValue<'a>>),
    /// Parameters passed through cli
    CliParams(Vec<sql::ast::Expr>),
}

impl Params<'_> {
    fn len(&self) -> usize {
        match self {
            Params::ProtocolParams(params) => params.len(),
            Params::CliParams(params) => params.len(),
        }
    }
}

// An intermediate shim for executing MySQL queries.
pub struct MysqlInstanceShim {
    query_handler: ServerSqlQueryHandlerRef,
    salt: [u8; 20],
    session: SessionRef,
    user_provider: Option<UserProviderRef>,
    prepared_stmts: Arc<RwLock<HashMap<String, SqlPlan>>>,
    prepared_stmts_counter: AtomicU32,
    process_id: u32,
    prepared_stmt_cache_size: usize,
    batching_enabled: bool,
}

impl MysqlInstanceShim {
    pub fn create(
        query_handler: ServerSqlQueryHandlerRef,
        user_provider: Option<UserProviderRef>,
        client_addr: SocketAddr,
        process_id: u32,
        prepared_stmt_cache_size: usize,
    ) -> MysqlInstanceShim {
        // init a random salt
        let mut bs = vec![0u8; 20];
        let mut rng = rand::rng();
        rng.fill_bytes(bs.as_mut());

        let mut scramble: [u8; 20] = [0; 20];
        for i in 0..20 {
            scramble[i] = bs[i] & 0x7fu8;
            if scramble[i] == b'\0' || scramble[i] == b'$' {
                scramble[i] += 1;
            }
        }

        MysqlInstanceShim {
            query_handler,
            salt: scramble,
            session: Arc::new(Session::new(
                Some(client_addr),
                Channel::Mysql,
                Default::default(),
                process_id,
            )),
            user_provider,
            prepared_stmts: Default::default(),
            prepared_stmts_counter: AtomicU32::new(1),
            process_id,
            prepared_stmt_cache_size,
            batching_enabled: false,
        }
    }

    /// Enables ordinary-table batching for this connection.
    pub fn with_batching_enabled(mut self, enabled: bool) -> Self {
        self.batching_enabled = enabled;
        self
    }

    fn new_query_context(&self) -> QueryContextRef {
        let mut ctx = self.session.new_query_context();
        Arc::make_mut(&mut ctx).set_batching_enabled(self.batching_enabled);
        ctx
    }

    #[tracing::instrument(skip_all, name = "mysql::do_query")]
    async fn do_query(&self, query: &str, query_ctx: QueryContextRef) -> Vec<Result<Output>> {
        if let Some(output) =
            crate::mysql::federated::check(query, query_ctx.clone(), self.session.clone())
        {
            vec![Ok(output)]
        } else if is_comment_only_query(query) {
            // MySQL accepts queries containing only comments (`OPTION_FOUND_COMMENT`) with an OK
            // packet, while blank or semicolon-only queries still return an empty-query error.
            vec![Ok(Output::new_with_affected_rows(0))]
        } else {
            self.query_handler.do_query(query, query_ctx.clone()).await
        }
    }

    async fn authenticate_handshake_user(
        &self,
        auth_plugin: &str,
        username: &str,
        salt: &[u8],
        auth_data: &[u8],
        catalog: &str,
    ) -> Option<auth::UserInfoRef> {
        let Some(user_provider) = &self.user_provider else {
            return Some(auth::userinfo_by_name(Some(username.to_string())));
        };
        let addr = self
            .session
            .conn_info()
            .client_addr
            .map(|addr| addr.to_string());
        let result = if username == BEARER_TOKEN_USER {
            if auth_plugin != MysqlAuthMethod::CLEAR_PASSWORD_PLUGIN {
                warn!("Bearer-token MySQL authentication requires mysql_clear_password");
                return None;
            }
            let token = auth_data.strip_suffix(&[0]).unwrap_or(auth_data);
            let Ok(token) = std::str::from_utf8(token) else {
                warn!("Bearer token is not valid UTF-8");
                return None;
            };
            user_provider
                .authenticate_bearer_token(token, catalog)
                .await
        } else {
            let user_id = Identity::UserId(username, addr.as_deref());
            let password = match auth_plugin {
                MysqlAuthMethod::NATIVE_PASSWORD_PLUGIN => {
                    Password::MysqlNativePassword(auth_data, salt)
                }
                MysqlAuthMethod::CLEAR_PASSWORD_PLUGIN => {
                    // The raw bytes received could be represented in C-like string, ended in '\0'.
                    // We must "trim" it to get the real password string.
                    let password = auth_data.strip_suffix(&[0]).unwrap_or(auth_data);
                    Password::PlainText(String::from_utf8_lossy(password).to_string().into())
                }
                other => {
                    error!("Unsupported mysql auth plugin: {}", other);
                    return None;
                }
            };
            user_provider.authenticate(user_id, password).await
        };
        match result {
            Ok(user_info) => Some(user_info),
            Err(error) => {
                METRIC_AUTH_FAILURE
                    .with_label_values(&[error.status_code().as_ref()])
                    .inc();
                warn!(error; "Failed to auth");
                None
            }
        }
    }

    // on_init can write an ERR without ending the handshake. Validate here before
    // publishing the authenticated session or entering opensrv's command loop.
    async fn select_handshake_database(
        &self,
        catalog: &str,
        schema: String,
        user_info: &auth::UserInfoRef,
        explicit_database: bool,
    ) -> Option<String> {
        if let Some(provider) = &self.user_provider
            && let Err(error) = provider.authorize(catalog, &schema, user_info).await
        {
            let denied = matches!(
                error.status_code(),
                common_error::status_code::StatusCode::AccessDenied
                    | common_error::status_code::StatusCode::PermissionDenied
            );
            if !explicit_database && denied {
                debug!(user = user_info.username(), protocol = "mysql", catalog, schema = %schema,
                    reason = %error.status_code(),
                    "Default database not authorized; starting without a selected database");
                return Some(String::new());
            }
            METRIC_AUTH_FAILURE
                .with_label_values(&[error.status_code().as_ref()])
                .inc();
            if denied {
                warn!(user = user_info.username(), protocol = "mysql", catalog, schema = %schema,
                    reason = %error.status_code(), "Handshake database authorization denied");
            } else {
                error!(error; user = user_info.username(), protocol = "mysql", catalog, schema = %schema,
                    "Handshake database authorization failed");
            }
            return None;
        }
        if !explicit_database && schema.is_empty() {
            return Some(schema);
        }
        match self.query_handler.is_valid_schema(catalog, &schema).await {
            Ok(true) => Some(schema),
            Ok(false) if !explicit_database => {
                debug!(user = user_info.username(), protocol = "mysql", catalog, schema = %schema,
                    "Default database does not exist; starting without a selected database");
                Some(String::new())
            }
            Ok(false) => {
                warn!(user = user_info.username(), protocol = "mysql", catalog, schema = %schema,
                    "Unknown MySQL handshake database");
                None
            }
            Err(error) => {
                error!(error; user = user_info.username(), protocol = "mysql", catalog, schema = %schema,
                    "Failed to validate MySQL handshake database");
                None
            }
        }
    }

    /// Describe the statement
    async fn do_describe(
        &self,
        statement: Statement,
        query_ctx: QueryContextRef,
    ) -> Result<Option<DescribeResult>> {
        self.query_handler.do_describe(statement, query_ctx).await
    }

    /// Save query and logical plan with a given statement key
    fn save_plan(&self, plan: SqlPlan, stmt_key: String) -> Result<()> {
        let mut prepared_stmts = self.prepared_stmts.write();
        let max_capacity = self.prepared_stmt_cache_size;

        let is_update = prepared_stmts.contains_key(&stmt_key);

        if !is_update && prepared_stmts.len() >= max_capacity {
            return error::InternalSnafu {
                err_msg: format!(
                    "Prepared statement cache is full, max capacity: {}",
                    max_capacity
                ),
            }
            .fail();
        }

        let _ = prepared_stmts.insert(stmt_key, plan);
        Ok(())
    }

    /// Retrieve the query and logical plan by a given statement key
    fn plan(&self, stmt_key: &str) -> Option<SqlPlan> {
        let plan = self.prepared_stmts.read().get(stmt_key).cloned();
        metrics::record_cache_lookup("mysql_prepared_stmt", plan.is_some());
        plan
    }

    /// Save the prepared statement and return the parameters and result columns
    async fn do_prepare(
        &mut self,
        raw_query: &str,
        query_ctx: QueryContextRef,
        stmt_key: String,
    ) -> Result<(Vec<Column>, Vec<Column>)> {
        if crate::mysql::federated::check(raw_query, query_ctx.clone(), self.session.clone())
            .is_some()
        {
            self.save_plan(SqlPlan::Shortcut(raw_query.to_string()), stmt_key)
                .inspect_err(|e| {
                    error!(e; "Failed to save prepared statement");
                })?;
            return Ok((vec![], vec![]));
        }

        let statement = validate_query(raw_query).await?;

        // We have to transform the placeholder, because DataFusion only parses placeholders
        // in the form of "$i", it can't process "?" right now.
        let (statement, placeholder_count) = transform_placeholders_with_count(statement);
        let param_num = placeholder_count + 1;

        let describe_result = self
            .do_describe(statement.clone(), query_ctx.clone())
            .await?;
        let plan = describe_result.map(|DescribeResult { logical_plan }| logical_plan);

        let (params, can_cache_as_plan) = if let Some(plan) = &plan {
            let param_types = DfLogicalPlanner::get_inferred_parameter_types(plan)
                .context(InferParameterTypesSnafu)?
                .into_iter()
                .map(|(k, v)| (k, v.map(|v| ConcreteDataType::from_arrow_type(&v))))
                .collect();

            (
                prepared_params(&param_types, param_num)?,
                all_params_have_types(&param_types, param_num),
            )
        } else {
            (dummy_params(param_num)?, false)
        };

        let columns =
            plan.as_ref()
                .map(|plan| {
                    let schema: Schema = plan.schema().clone().try_into().map_err(
                        |e: datatypes::error::Error| {
                            error::InternalSnafu {
                                err_msg: e.to_string(),
                            }
                            .build()
                        },
                    )?;
                    schema
                        .column_schemas()
                        .iter()
                        .map(|column_schema| {
                            create_mysql_column(&column_schema.data_type, &column_schema.name)
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?
                .unwrap_or_default();

        match plan {
            Some(plan) if can_cache_as_plan => {
                self.save_plan(SqlPlan::Plan(plan, statement), stmt_key)
                    .inspect_err(|e| {
                        error!(e; "Failed to save prepared statement");
                    })?;
            }
            _ => {
                self.save_plan(
                    SqlPlan::Statement(statement, raw_query.to_string()),
                    stmt_key,
                )
                .inspect_err(|e| {
                    error!(e; "Failed to save prepared statement");
                })?;
            }
        }

        Ok((params, columns))
    }

    async fn do_execute(
        &mut self,
        query_ctx: QueryContextRef,
        stmt_key: String,
        params: Params<'_>,
    ) -> Result<Vec<std::result::Result<Output, error::Error>>> {
        let sql_plan = match self.plan(&stmt_key) {
            None => {
                return error::PrepareStatementNotFoundSnafu { name: stmt_key }.fail();
            }
            Some(sql_plan) => sql_plan,
        };

        let outputs = match sql_plan {
            SqlPlan::Plan(plan, stmt) => {
                let param_types = DfLogicalPlanner::get_inferred_parameter_types(&plan)
                    .context(InferParameterTypesSnafu)?
                    .into_iter()
                    .map(|(k, v)| (k, v.map(|v| ConcreteDataType::from_arrow_type(&v))))
                    .collect::<HashMap<_, _>>();

                if params.len() != param_types.len() {
                    return error::InternalSnafu {
                        err_msg: "Prepare statement params number mismatch".to_string(),
                    }
                    .fail();
                }

                let timezone = query_ctx.timezone();
                let replaced_plan = match params {
                    Params::ProtocolParams(params) => {
                        replace_params_with_values(&plan, param_types, &params, &timezone)
                    }
                    Params::CliParams(params) => {
                        replace_params_with_exprs(&plan, param_types, &params, &timezone)
                    }
                }?;

                debug!(
                    "Mysql execute prepared plan: {}",
                    replaced_plan.display_indent()
                );
                vec![
                    self.query_handler
                        .do_exec_plan(replaced_plan, Some(stmt), query_ctx.clone())
                        .await,
                ]
            }
            SqlPlan::Shortcut(query) => self.do_query(&query, query_ctx.clone()).await,
            SqlPlan::Statement(stmt, query) => {
                let param_strs = match params {
                    Params::ProtocolParams(params) => params
                        .iter()
                        .map(convert_param_value_to_string)
                        .collect::<Result<_>>()?,
                    Params::CliParams(params) => params.iter().map(|x| x.to_string()).collect(),
                };
                debug!(
                    "do_execute Replacing with Params: {:?}, Original Query: {}",
                    param_strs, query
                );
                let query = replace_params(param_strs, stmt, query)?;
                debug!("Mysql execute replaced query: {}", query);
                self.do_query(&query, query_ctx.clone()).await
            }
        };

        Ok(outputs)
    }

    /// Remove the prepared statement by a given statement key
    fn do_close(&mut self, stmt_key: String) {
        let mut guard = self.prepared_stmts.write();
        let _ = guard.remove(&stmt_key);
    }

    fn auth_plugin(&self) -> &'static str {
        self.user_provider
            .as_ref()
            .map(|provider| provider.mysql_auth_method())
            .unwrap_or(MysqlAuthMethod::NativePassword)
            .plugin_name()
    }
}

#[async_trait]
impl<W: AsyncWrite + Send + Sync + Unpin> AsyncMysqlShim<W> for MysqlInstanceShim {
    type Error = error::Error;

    fn version(&self) -> String {
        std::env::var("GREPTIMEDB_MYSQL_SERVER_VERSION").unwrap_or_else(|_| "8.4.2".to_string())
    }

    fn connect_id(&self) -> u32 {
        self.process_id
    }

    fn default_auth_plugin(&self) -> &str {
        self.auth_plugin()
    }

    async fn auth_plugin_for_username(&self, user: &[u8]) -> &'static str {
        if user == BEARER_TOKEN_USER.as_bytes() {
            return MysqlAuthMethod::ClearPassword.plugin_name();
        }
        if let Some(provider) = &self.user_provider {
            let username = String::from_utf8_lossy(user);
            match provider.mysql_auth_method_for_user(&username).await {
                Ok(method) => return method.plugin_name(),
                // This hook cannot return an error. Keep the default challenge;
                // authentication still validates the credentials separately.
                Err(e) => warn!(e; "Failed to select MySQL authentication method"),
            }
        }
        self.auth_plugin()
    }

    fn salt(&self) -> [u8; 20] {
        self.salt
    }

    async fn authenticate(
        &self,
        auth_plugin: &str,
        username: &[u8],
        salt: &[u8],
        auth_data: &[u8],
    ) -> bool {
        <Self as AsyncMysqlShim<W>>::authenticate_with_database(
            self,
            auth_plugin,
            username,
            salt,
            auth_data,
            None,
        )
        .await
    }

    async fn authenticate_with_database(
        &self,
        auth_plugin: &str,
        username: &[u8],
        salt: &[u8],
        auth_data: &[u8],
        database: Option<&[u8]>,
    ) -> bool {
        let database = match database.map(std::str::from_utf8).transpose() {
            Ok(database) => database,
            Err(_) => {
                warn!("MySQL database is not valid UTF-8");
                return false;
            }
        };
        let (catalog, schema) = if let Some(database) = database {
            let (catalog, schema) = parse_optional_catalog_and_schema_from_db_string(database);
            (catalog.unwrap_or_else(|| self.session.catalog()), schema)
        } else {
            (self.session.catalog(), self.session.schema())
        };
        // if not specified then **greptime** will be used
        let username = String::from_utf8_lossy(username);

        let Some(user_info) = self
            .authenticate_handshake_user(auth_plugin, &username, salt, auth_data, &catalog)
            .await
        else {
            return false;
        };
        let Some(schema) = self
            .select_handshake_database(&catalog, schema, &user_info, database.is_some())
            .await
        else {
            return false;
        };
        self.session.set_catalog(catalog);
        self.session.set_schema(schema);
        self.session.set_user_info(user_info);
        debug!(user = self.session.user_info().username(), protocol = "mysql",
            catalog = %self.session.catalog(), schema = %self.session.schema(),
            client_addr = ?self.session.conn_info().client_addr, "Handshake database selected");

        true
    }

    async fn on_prepare<'a>(
        &'a mut self,
        raw_query: &'a str,
        w: StatementMetaWriter<'a, W>,
    ) -> Result<()> {
        let query_ctx = self.new_query_context();
        let stmt_id = self.prepared_stmts_counter.fetch_add(1, Ordering::Relaxed);
        let stmt_key = uuid::Uuid::from_u128(stmt_id as u128).to_string();
        let (params, columns) = match self
            .do_prepare(raw_query, query_ctx.clone(), stmt_key)
            .await
        {
            Ok(x) => x,
            Err(e) => {
                let (kind, msg) = handle_err(e, query_ctx.clone());
                w.error(kind, msg.as_bytes()).await?;
                return Ok(());
            }
        };
        debug!("on_prepare: Params: {:?}, Columns: {:?}", params, columns);
        w.reply(stmt_id, &params, &columns).await?;
        crate::metrics::METRIC_MYSQL_PREPARED_COUNT
            .with_label_values(&[query_ctx.get_db_string().as_str()])
            .inc();
        return Ok(());
    }

    async fn on_execute<'a>(
        &'a mut self,
        stmt_id: u32,
        p: ParamParser<'a>,
        w: QueryResultWriter<'a, W>,
    ) -> Result<()> {
        self.session.clear_warnings();

        let query_ctx = self.new_query_context();
        let db = query_ctx.get_db_string();
        let _timer = crate::metrics::METRIC_MYSQL_QUERY_TIMER
            .with_label_values(&[crate::metrics::METRIC_MYSQL_BINQUERY, db.as_str()])
            .start_timer();

        let params: Vec<ParamValue> = p.into_iter().collect();
        let stmt_key = uuid::Uuid::from_u128(stmt_id as u128).to_string();

        let outputs = match self
            .do_execute(query_ctx.clone(), stmt_key, Params::ProtocolParams(params))
            .await
        {
            Ok(outputs) => outputs,
            Err(e) => {
                let (kind, err) = handle_err(e, query_ctx);
                debug!(
                    "Failed to execute prepared statement, kind: {:?}, err: {}",
                    kind, err
                );
                w.error(kind, err.as_bytes()).await?;
                return Ok(());
            }
        };

        writer::write_output_with_protocol(
            w,
            query_ctx,
            self.session.clone(),
            outputs,
            writer::ResultSetProtocol::Binary,
        )
        .await?;

        Ok(())
    }

    async fn on_close<'a>(&'a mut self, stmt_id: u32)
    where
        W: 'async_trait,
    {
        let stmt_key = uuid::Uuid::from_u128(stmt_id as u128).to_string();
        self.do_close(stmt_key);
    }

    #[tracing::instrument(skip_all, fields(protocol = "mysql"))]
    async fn on_query<'a>(
        &'a mut self,
        query: &'a str,
        writer: QueryResultWriter<'a, W>,
    ) -> Result<()> {
        let query_ctx = self.new_query_context();
        let db = query_ctx.get_db_string();
        let _timer = crate::metrics::METRIC_MYSQL_QUERY_TIMER
            .with_label_values(&[crate::metrics::METRIC_MYSQL_TEXTQUERY, db.as_str()])
            .start_timer();

        // Clear warnings for non SHOW WARNINGS queries
        let query_upcase = query.to_uppercase();
        if !query_upcase.starts_with("SHOW WARNINGS") {
            self.session.clear_warnings();
        }

        if query_upcase.starts_with("PREPARE ") {
            match ParserContext::parse_mysql_prepare_stmt(query, query_ctx.sql_dialect()) {
                Ok((stmt_name, stmt)) => {
                    let prepare_results =
                        self.do_prepare(&stmt, query_ctx.clone(), stmt_name).await;
                    match prepare_results {
                        Ok(_) => {
                            let outputs = vec![Ok(Output::new_with_affected_rows(0))];
                            writer::write_output(writer, query_ctx, self.session.clone(), outputs)
                                .await?;
                            return Ok(());
                        }
                        Err(e) => {
                            let kind = if writer::is_no_database_selected(&e) {
                                ErrorKind::ER_NO_DB_ERROR
                            } else {
                                ErrorKind::ER_SP_BADSTATEMENT
                            };
                            writer.error(kind, e.output_msg().as_bytes()).await?;
                            return Ok(());
                        }
                    }
                }
                Err(e) => {
                    writer
                        .error(ErrorKind::ER_PARSE_ERROR, e.output_msg().as_bytes())
                        .await?;
                    return Ok(());
                }
            }
        } else if query_upcase.starts_with("EXECUTE ") {
            match ParserContext::parse_mysql_execute_stmt(query, query_ctx.sql_dialect()) {
                Ok((stmt_name, params)) => {
                    let outputs = match self
                        .do_execute(query_ctx.clone(), stmt_name, Params::CliParams(params))
                        .await
                    {
                        Ok(outputs) => outputs,
                        Err(e) => {
                            let (kind, err) = handle_err(e, query_ctx);
                            debug!(
                                "Failed to execute prepared statement, kind: {:?}, err: {}",
                                kind, err
                            );
                            writer.error(kind, err.as_bytes()).await?;
                            return Ok(());
                        }
                    };
                    writer::write_output(writer, query_ctx, self.session.clone(), outputs).await?;

                    return Ok(());
                }
                Err(e) => {
                    writer
                        .error(ErrorKind::ER_PARSE_ERROR, e.output_msg().as_bytes())
                        .await?;
                    return Ok(());
                }
            }
        } else if query_upcase.starts_with("DEALLOCATE ") {
            match ParserContext::parse_mysql_deallocate_stmt(query, query_ctx.sql_dialect()) {
                Ok(stmt_name) => {
                    self.do_close(stmt_name);
                    let outputs = vec![Ok(Output::new_with_affected_rows(0))];
                    writer::write_output(writer, query_ctx, self.session.clone(), outputs).await?;
                    return Ok(());
                }
                Err(e) => {
                    writer
                        .error(ErrorKind::ER_PARSE_ERROR, e.output_msg().as_bytes())
                        .await?;
                    return Ok(());
                }
            }
        }

        let outputs = self.do_query(query, query_ctx.clone()).await;
        writer::write_output(writer, query_ctx, self.session.clone(), outputs).await?;

        Ok(())
    }

    async fn on_init<'a>(&'a mut self, database: &'a str, w: InitWriter<'a, W>) -> Result<()> {
        let (catalog_from_db, schema) = parse_optional_catalog_and_schema_from_db_string(database);
        let catalog = if let Some(catalog) = &catalog_from_db {
            catalog.clone()
        } else {
            self.session.catalog()
        };

        let user_info = &self.session.user_info();

        if let Some(schema_validator) = &self.user_provider
            && let Err(e) = schema_validator
                .authorize(&catalog, &schema, user_info)
                .await
        {
            METRIC_AUTH_FAILURE
                .with_label_values(&[e.status_code().as_ref()])
                .inc();
            if e.status_code().should_log_error() {
                error!(e; user = user_info.username(), protocol = "mysql", catalog = %catalog, schema = %schema,
                    client_addr = ?self.session.conn_info().client_addr, reason = %e.status_code(),
                    "Database selection authorization failed");
            } else {
                warn!(user = user_info.username(), protocol = "mysql", catalog = %catalog, schema = %schema,
                    previous_schema = %self.session.schema(), client_addr = ?self.session.conn_info().client_addr,
                    reason = %e.status_code(), "Database selection denied");
            }
            return w
                .error(
                    ErrorKind::ER_DBACCESS_DENIED_ERROR,
                    e.output_msg().as_bytes(),
                )
                .await
                .map_err(|e| e.into());
        }

        if !self
            .query_handler
            .is_valid_schema(&catalog, &schema)
            .await?
        {
            debug!(user = user_info.username(), protocol = "mysql", catalog = %catalog, schema = %schema,
                client_addr = ?self.session.conn_info().client_addr, reason = "schema_not_found",
                "Database selection failed");
            return w
                .error(
                    ErrorKind::ER_WRONG_DB_NAME,
                    format!("Unknown database '{}'", database).as_bytes(),
                )
                .await
                .map_err(|e| e.into());
        }

        let previous_catalog = self.session.catalog();
        let previous_schema = self.session.schema();
        if catalog_from_db.is_some() {
            self.session.set_catalog(catalog)
        }
        self.session.set_schema(schema);
        debug!(user = user_info.username(), protocol = "mysql", catalog = %self.session.catalog(),
            schema = %self.session.schema(), previous_catalog, previous_schema,
            client_addr = ?self.session.conn_info().client_addr, "Database selected");

        w.ok().await.map_err(|e| e.into())
    }
}

fn convert_param_value_to_string(param: &ParamValue) -> Result<String> {
    Ok(match param.value.into_inner() {
        ValueInner::Int(u) => u.to_string(),
        ValueInner::UInt(u) => u.to_string(),
        ValueInner::Double(u) => u.to_string(),
        ValueInner::NULL => "NULL".to_string(),
        // MySQL prepared fallback emits SQL text. Delegate bytes/string literal
        // escaping to mysql_common. `false` means normal MySQL backslash escapes;
        // if NO_BACKSLASH_ESCAPES is supported in this path later, wire the
        // session SQL mode here.
        ValueInner::Bytes(b) => MysqlValue::Bytes(b.to_vec()).as_sql(false),
        ValueInner::Date(b) => format!("'{}'", helper::date_param(b)?),
        ValueInner::Datetime(_) => {
            let datetime = to_naive_datetime(param.value).map_err(|e| {
                error::MysqlValueConversionSnafu {
                    err_msg: e.to_string(),
                }
                .build()
            })?;
            format!("'{datetime}'")
        }
        ValueInner::Time(b) => format_time_param(b)?,
    })
}

fn replace_params(params: Vec<String>, stmt: Statement, mut query: String) -> Result<String> {
    let spans = helper::placeholder_spans(stmt);
    ensure!(
        spans.len() == params.len(),
        error::InternalSnafu {
            err_msg: format!(
                "Prepared statement expected {} parameters but got {}",
                spans.len(),
                params.len()
            )
        }
    );

    let mut replacements = Vec::with_capacity(spans.len());
    for span in spans {
        let start = location_to_byte_offset(&query, span.start_line, span.start_column)
            .ok_or_else(|| {
                error::InternalSnafu {
                    err_msg: format!(
                        "Invalid placeholder start span: line {}, column {}",
                        span.start_line, span.start_column
                    ),
                }
                .build()
            })?;
        let end =
            location_to_byte_offset(&query, span.end_line, span.end_column).ok_or_else(|| {
                error::InternalSnafu {
                    err_msg: format!(
                        "Invalid placeholder end span: line {}, column {}",
                        span.end_line, span.end_column
                    ),
                }
                .build()
            })?;
        let param = span
            .index
            .checked_sub(1)
            .and_then(|idx| params.get(idx))
            .ok_or_else(|| {
                error::InternalSnafu {
                    err_msg: format!("Missing prepared statement parameter {}", span.index),
                }
                .build()
            })?;

        ensure!(
            start < end && end <= query.len(),
            error::InternalSnafu {
                err_msg: format!(
                    "Invalid placeholder byte span: {}..{} for query length {}",
                    start,
                    end,
                    query.len()
                )
            }
        );
        ensure!(
            query.get(start..end) == Some("?"),
            error::InternalSnafu {
                err_msg: format!(
                    "Prepared statement placeholder span maps to {:?} instead of '?'",
                    query.get(start..end)
                )
            }
        );

        replacements.push((start, end, param.clone()));
    }

    replacements.sort_unstable_by_key(|(start, _, _)| *start);
    for windows in replacements.windows(2) {
        ensure!(
            windows[0].1 <= windows[1].0,
            error::InternalSnafu {
                err_msg: "Overlapping placeholder spans in prepared statement".to_string()
            }
        );
    }

    // All spans are computed against the original query. Apply replacements
    // from right to left so changing one parameter's string length never shifts
    // the byte offsets of placeholders that have not been replaced yet.
    for (start, end, param) in replacements.into_iter().rev() {
        query.replace_range(start..end, &param);
    }

    Ok(query)
}

fn location_to_byte_offset(query: &str, line: u64, column: u64) -> Option<usize> {
    // sqlparser spans are 1-based line/column locations, and columns advance by
    // Rust `char`s rather than bytes. Convert them to byte offsets before using
    // `String::replace_range` on the original SQL text.
    if line == 0 || column == 0 {
        return None;
    }

    let mut current_line = 1;
    let mut current_column = 1;
    for (index, ch) in query.char_indices() {
        if current_line == line && current_column == column {
            return Some(index);
        }

        if ch == '\n' {
            current_line += 1;
            current_column = 1;
        } else {
            current_column += 1;
        }
    }

    // The exclusive end location of a trailing placeholder points just past
    // the last character, for example the end span of `SELECT ?`.
    (current_line == line && current_column == column).then_some(query.len())
}

/// Formats a TIME parameter as a `'[-]HH:MM:SS[.ffffff]'` literal, folding days into hours.
fn format_time_param(bytes: &[u8]) -> Result<String> {
    let micros = helper::time_param_micros(bytes)?;
    let sign = if micros < 0 { "-" } else { "" };
    let micros = micros.unsigned_abs();
    let (seconds, fraction) = (micros / 1_000_000, micros % 1_000_000);
    let hms = format!(
        "{sign}{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    Ok(if fraction == 0 {
        format!("'{hms}'")
    } else {
        format!("'{hms}.{fraction:06}'")
    })
}

fn replace_params_with_values(
    plan: &LogicalPlan,
    param_types: HashMap<String, Option<ConcreteDataType>>,
    params: &[ParamValue],
    timezone: &Timezone,
) -> Result<LogicalPlan> {
    debug!(
        "replace_params_with_values(param_types: {:#?}, params: {:#?}, plan: {:#?})",
        param_types,
        params
            .iter()
            .map(|x| format!("({:?}, {:?})", x.value, x.coltype))
            .join(", "),
        plan
    );
    replace_plan_params(plan, &param_types, params, |param, t| {
        helper::convert_value(param, t, timezone)
    })
}

fn replace_params_with_exprs(
    plan: &LogicalPlan,
    param_types: HashMap<String, Option<ConcreteDataType>>,
    params: &[sql::ast::Expr],
    timezone: &Timezone,
) -> Result<LogicalPlan> {
    debug!(
        "replace_params_with_exprs(param_types: {:#?}, params: {:#?}, plan: {:#?})",
        param_types,
        params.iter().map(|x| format!("({:?})", x)).join(", "),
        plan
    );
    replace_plan_params(plan, &param_types, params, |param, t| {
        helper::convert_expr_to_scalar_value(param, t, timezone)
    })
}

fn replace_plan_params<P>(
    plan: &LogicalPlan,
    param_types: &HashMap<String, Option<ConcreteDataType>>,
    params: &[P],
    convert: impl Fn(&P, &ConcreteDataType) -> Result<ScalarValue>,
) -> Result<LogicalPlan> {
    debug_assert_eq!(param_types.len(), params.len());

    let mut values = Vec::with_capacity(params.len());
    for (i, param) in params.iter().enumerate() {
        if let Some(Some(t)) = param_types.get(&format_placeholder(i + 1)) {
            values.push(convert(param, t)?.into());
        }
    }

    plan.clone()
        .replace_params_with_values(&ParamValues::List(values))
        .context(DataFrameSnafu)
}

/// Returns `true` if `query` contains at least one valid, terminated MySQL comment and no
/// executable statement.
///
/// Matches MySQL's `OPTION_FOUND_COMMENT` behavior: comment-only queries (including `-- c`,
/// `# c`, `/* c */`, and comments followed by `;`) are answered with an OK packet, while blank
/// or semicolon-only queries, leading `;` before a comment, executable `/*!...*/` comments,
/// optimizer hint `/*+...*/` comments, invalid `--` sequences, and unterminated block comments
/// fall through to the SQL parser.
fn is_comment_only_query(query: &str) -> bool {
    let is_mysql_space = |c: char| c.is_ascii_whitespace() || c == '\x0b';
    let mut rest = query.trim_start_matches(is_mysql_space);
    let mut found_comment = false;

    while !rest.is_empty() {
        if rest.starts_with("/*!") || rest.starts_with("/*+") {
            return false;
        }
        if let Some(tail) = rest.strip_prefix("/*") {
            let Some(end) = tail.find("*/") else {
                return false;
            };
            found_comment = true;
            rest = &tail[end + 2..];
        } else if rest.starts_with('#')
            // MySQL recognizes `--` as a comment only when followed by whitespace, a control
            // character, or EOF.
            || (rest.starts_with("--")
                && rest[2..]
                    .chars()
                    .next()
                    .is_none_or(|c| c.is_ascii_whitespace() || c.is_ascii_control()))
        {
            found_comment = true;
            let Some(end) = rest.find('\n') else {
                return true;
            };
            rest = &rest[end + 1..];
        } else if let Some(tail) = rest.strip_prefix(';') {
            if !found_comment {
                return false;
            }
            rest = tail;
        } else {
            return false;
        }
        rest = rest.trim_start_matches(is_mysql_space);
    }

    found_comment
}

async fn validate_query(query: &str) -> Result<Statement> {
    let statement =
        ParserContext::create_with_dialect(query, &MySqlDialect {}, ParseOptions::default());
    let mut statement = statement.map_err(|e| {
        InvalidPrepareStatementSnafu {
            err_msg: e.output_msg(),
        }
        .build()
    })?;

    ensure!(
        statement.len() == 1,
        InvalidPrepareStatementSnafu {
            err_msg: "prepare statement only support single statement".to_string(),
        }
    );

    let statement = statement.remove(0);

    Ok(statement)
}

fn dummy_params(index: usize) -> Result<Vec<Column>> {
    let mut params = Vec::with_capacity(index - 1);

    for _ in 1..index {
        params.push(create_mysql_column(&ConcreteDataType::null_datatype(), "")?);
    }

    Ok(params)
}

/// Parameters that the client must provide when executing the prepared statement.
fn prepared_params(
    param_types: &HashMap<String, Option<ConcreteDataType>>,
    param_num: usize,
) -> Result<Vec<Column>> {
    let mut params = Vec::with_capacity(param_num - 1);

    // Placeholder index starts from 1
    for i in 1..param_num {
        let column = if let Some(Some(t)) = param_types.get(&format_placeholder(i)) {
            create_mysql_column(t, "")?
        } else {
            create_mysql_column(&ConcreteDataType::null_datatype(), "")?
        };
        params.push(column);
    }

    Ok(params)
}

fn all_params_have_types(
    param_types: &HashMap<String, Option<ConcreteDataType>>,
    param_num: usize,
) -> bool {
    param_types.len() == param_num - 1
        && (1..param_num).all(|i| matches!(param_types.get(&format_placeholder(i)), Some(Some(_))))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use auth::UserProvider;
    use common_query::Output;
    use datafusion_expr::LogicalPlan;
    use query::parser::PromQuery;
    use query::query_engine::DescribeResult;
    use session::context::QueryContext;
    use sql::statements::statement::Statement;

    use super::*;
    use crate::error::Result;
    use crate::query_handler::sql::SqlQueryHandler;

    struct DummyQueryHandler;

    #[async_trait]
    impl SqlQueryHandler for DummyQueryHandler {
        async fn do_query(&self, _: &str, _: QueryContextRef) -> Vec<Result<Output>> {
            unimplemented!()
        }

        async fn do_analyze_stream_query(&self, _: &str, _: QueryContextRef) -> Result<Output> {
            unimplemented!()
        }

        async fn do_promql_query(&self, _: &PromQuery, _: QueryContextRef) -> Vec<Result<Output>> {
            unimplemented!()
        }

        async fn do_exec_plan(
            &self,
            _: LogicalPlan,
            _: Option<Statement>,
            _: QueryContextRef,
        ) -> Result<Output> {
            unimplemented!()
        }

        async fn do_describe(
            &self,
            _: Statement,
            _: QueryContextRef,
        ) -> Result<Option<DescribeResult>> {
            unimplemented!()
        }

        async fn is_valid_schema(&self, _: &str, schema: &str) -> Result<bool> {
            if schema == "backend_error" {
                return crate::error::InternalSnafu {
                    err_msg: "Schema backend unavailable",
                }
                .fail();
            }
            Ok(schema != "missing")
        }
    }

    fn create_shim() -> MysqlInstanceShim {
        MysqlInstanceShim::create(
            Arc::new(DummyQueryHandler),
            None,
            "127.0.0.1:3306".parse().unwrap(),
            1,
            1024,
        )
    }

    struct HandshakeUserProvider {
        inner: auth::tests::MockUserProvider,
        fail_authorization: bool,
    }

    #[async_trait]
    impl UserProvider for HandshakeUserProvider {
        fn name(&self) -> &str {
            "handshake_test"
        }

        async fn authenticate(
            &self,
            identity: Identity<'_>,
            password: Password<'_>,
        ) -> auth::error::Result<auth::UserInfoRef> {
            self.inner.authenticate(identity, password).await
        }

        async fn authorize(
            &self,
            catalog: &str,
            schema: &str,
            user_info: &auth::UserInfoRef,
        ) -> auth::error::Result<()> {
            if self.fail_authorization {
                auth::error::InternalStateSnafu {
                    msg: "Authorization backend unavailable",
                }
                .fail()
            } else {
                self.inner.authorize(catalog, schema, user_info).await
            }
        }
    }

    #[tokio::test]
    async fn test_handshake_database_selection() {
        for (allowed, default_schema, database, fail_authorization, expected_schema) in [
            ("allowed", "public", None, false, Some("")),
            ("allowed", "public", Some("denied"), false, None),
            ("allowed", "public", Some("allowed"), false, Some("allowed")),
            ("missing", "public", Some("missing"), false, None),
            ("public", "public", None, false, Some("public")),
            ("missing", "missing", None, false, Some("")),
            ("backend_error", "backend_error", None, false, None),
            ("public", "public", None, true, None),
        ] {
            let mut shim = create_shim();
            shim.session.set_schema(default_schema.to_string());
            shim.user_provider = Some(Arc::new(HandshakeUserProvider {
                inner: auth::tests::MockUserProvider {
                    schema: allowed.to_string(),
                    ..Default::default()
                },
                fail_authorization,
            }));
            let result =
                <MysqlInstanceShim as AsyncMysqlShim<tokio::io::Sink>>::authenticate_with_database(
                    &shim,
                    MysqlAuthMethod::CLEAR_PASSWORD_PLUGIN,
                    b"greptime",
                    &[],
                    b"greptime\0",
                    database.map(str::as_bytes),
                )
                .await;
            assert_eq!(expected_schema.is_some(), result, "{allowed}: {database:?}");
            assert_eq!(
                expected_schema.unwrap_or(default_schema),
                shim.session.schema()
            );
        }
    }

    #[tokio::test]
    async fn test_reject_invalid_handshake_database() {
        let shim = create_shim();
        assert!(
            !<MysqlInstanceShim as AsyncMysqlShim<tokio::io::Sink>>::authenticate_with_database(
                &shim,
                MysqlAuthMethod::NATIVE_PASSWORD_PLUGIN,
                b"greptime",
                &[],
                &[],
                Some(&[0xff]),
            )
            .await
        );
    }

    #[test]
    fn test_format_time_param() {
        let cases: [(&[u8], &str); 4] = [
            (&[], "'00:00:00'"),
            (&[0, 0, 0, 0, 0, 0, 0, 1], "'00:00:01'"),
            (
                &[0, 1, 0, 0, 0, 2, 3, 4, 0x20, 0xa1, 0x07, 0],
                "'26:03:04.500000'",
            ),
            (
                &[1, 1, 0, 0, 0, 2, 3, 4, 0x01, 0, 0, 0],
                "'-26:03:04.000001'",
            ),
        ];
        for (bytes, expected) in cases {
            assert_eq!(expected, format_time_param(bytes).unwrap(), "{bytes:?}");
        }
        assert!(format_time_param(&[0; 5]).is_err());
    }

    #[test]
    fn test_prepared_statement_cache_metrics() {
        use common_frontend::metrics::{CACHE_HIT, CACHE_MISS};

        let hits = CACHE_HIT.with_label_values(&["mysql_prepared_stmt"]);
        let misses = CACHE_MISS.with_label_values(&["mysql_prepared_stmt"]);
        let before = (hits.get(), misses.get());
        let mut shim = create_shim();
        assert!(shim.plan("stmt").is_none());
        shim.save_plan(SqlPlan::Shortcut("SELECT 1".into()), "stmt".into())
            .unwrap();
        assert!(shim.plan("stmt").is_some());
        shim.do_close("stmt".into());
        assert!(shim.plan("stmt").is_none());
        assert_eq!((hits.get(), misses.get()), (before.0 + 1, before.1 + 2));
    }

    #[test]
    fn test_batching_context() {
        for enabled in [false, true] {
            let shim = create_shim().with_batching_enabled(enabled);
            let ctx = shim.new_query_context();
            assert_eq!(ctx.batching_enabled(), enabled);
            assert!(!ctx.logical_batching_enabled());
            assert_eq!(ctx.channel(), Channel::Mysql);
        }
    }

    fn statement_with_transformed_placeholders(query: &str) -> Statement {
        let mut statements =
            ParserContext::create_with_dialect(query, &MySqlDialect {}, ParseOptions::default())
                .unwrap();
        assert_eq!(statements.len(), 1);
        transform_placeholders_with_count(statements.remove(0)).0
    }

    #[test]
    fn test_prepared_params_keep_unknown_type_placeholders() {
        let mut param_types = HashMap::new();
        param_types.insert(format_placeholder(1), None);
        param_types.insert(
            format_placeholder(2),
            Some(ConcreteDataType::int32_datatype()),
        );

        let params = prepared_params(&param_types, 3).unwrap();
        assert_eq!(params.len(), 2);
        assert!(!all_params_have_types(&param_types, 3));
    }

    #[test]
    fn test_replace_params_by_placeholder_span() {
        let query = "SELECT ?, ?".to_string();
        let stmt = statement_with_transformed_placeholders(&query);
        let params = vec!["'$2 should stay'".to_string(), "'value'".to_string()];

        assert_eq!(
            "SELECT '$2 should stay', 'value'",
            replace_params(params, stmt, query).unwrap()
        );

        let query = "SELECT ?, ?, ?".to_string();
        let stmt = statement_with_transformed_placeholders(&query);
        let params = vec![
            "'much longer than a placeholder'".to_string(),
            "0".to_string(),
            "'also much longer than a placeholder'".to_string(),
        ];

        assert_eq!(
            "SELECT 'much longer than a placeholder', 0, 'also much longer than a placeholder'",
            replace_params(params, stmt, query).unwrap()
        );

        let query = "SELECT '$1', \"$2\", `$3`, ?, ?".to_string();
        let stmt = statement_with_transformed_placeholders(&query);
        let params = vec!["'1'".to_string(), "'2'".to_string()];

        assert_eq!(
            "SELECT '$1', \"$2\", `$3`, '1', '2'",
            replace_params(params, stmt, query).unwrap()
        );

        let query = "SELECT /* ? */ ? -- ?\n, ?".to_string();
        let stmt = statement_with_transformed_placeholders(&query);
        let params = vec!["'first'".to_string(), "'second'".to_string()];

        assert_eq!(
            "SELECT /* ? */ 'first' -- ?\n, 'second'",
            replace_params(params, stmt, query).unwrap()
        );

        let query = "SELECT '中文', ?".to_string();
        let stmt = statement_with_transformed_placeholders(&query);
        let params = vec!["'value'".to_string()];

        assert_eq!(
            "SELECT '中文', 'value'",
            replace_params(params, stmt, query).unwrap()
        );

        let query = "SELECT '中文',\n  ?".to_string();
        let stmt = statement_with_transformed_placeholders(&query);
        let params = vec!["'value'".to_string()];

        assert_eq!(
            "SELECT '中文',\n  'value'",
            replace_params(params, stmt, query).unwrap()
        );

        let query = "SELECT 'x'\r\n, ?".to_string();
        let stmt = statement_with_transformed_placeholders(&query);
        let params = vec!["'crlf'".to_string()];

        assert_eq!(
            "SELECT 'x'\r\n, 'crlf'",
            replace_params(params, stmt, query).unwrap()
        );

        let query = "SELECT\t?".to_string();
        let stmt = statement_with_transformed_placeholders(&query);
        let params = vec!["NULL".to_string()];

        assert_eq!("SELECT\tNULL", replace_params(params, stmt, query).unwrap());

        let query = "SELECT CAST(? AS INT64), ? + (SELECT ?)".to_string();
        let stmt = statement_with_transformed_placeholders(&query);
        let params = vec!["1".to_string(), "2".to_string(), "3".to_string()];

        assert_eq!(
            "SELECT CAST(1 AS INT64), 2 + (SELECT 3)",
            replace_params(params, stmt, query).unwrap()
        );

        let query = "SET time_zone = ?".to_string();
        let stmt = statement_with_transformed_placeholders(&query);
        let params = vec!["'UTC'".to_string()];

        assert_eq!(
            "SET time_zone = 'UTC'",
            replace_params(params, stmt, query).unwrap()
        );
    }

    #[tokio::test]
    async fn test_prepare_federated_query() {
        let mut shim = create_shim();
        let query_ctx = QueryContext::arc();
        let stmt_key = "test_federated".to_string();

        let (params, columns) = shim
            .do_prepare(
                "SELECT @@version_comment",
                query_ctx.clone(),
                stmt_key.clone(),
            )
            .await
            .unwrap();

        assert!(params.is_empty());
        assert!(columns.is_empty());

        let plan = shim.plan(&stmt_key).unwrap();
        assert!(matches!(plan, SqlPlan::Shortcut(q) if q == "SELECT @@version_comment"));
    }

    #[tokio::test]
    async fn test_execute_federated_shortcut() {
        let mut shim = create_shim();
        let query_ctx = QueryContext::arc();
        let stmt_key = "test_federated_exec".to_string();

        shim.do_prepare(
            "SELECT @@version_comment",
            query_ctx.clone(),
            stmt_key.clone(),
        )
        .await
        .unwrap();

        let outputs = shim
            .do_execute(query_ctx.clone(), stmt_key, Params::CliParams(vec![]))
            .await
            .unwrap();

        assert_eq!(outputs.len(), 1);
        let output = outputs.into_iter().next().unwrap().unwrap();
        let pretty = output.data.pretty_print().await;
        assert!(pretty.contains("GreptimeDB"));
    }

    #[tokio::test]
    async fn test_prepare_non_federated_query_not_shortcut() {
        let mut shim = create_shim();
        let query_ctx = QueryContext::arc();
        let stmt_key = "test_non_federated".to_string();

        let result = shim
            .do_prepare("SET NAMES utf8", query_ctx.clone(), stmt_key.clone())
            .await;

        assert!(result.is_ok());
        let plan = shim.plan(&stmt_key).unwrap();
        assert!(matches!(plan, SqlPlan::Shortcut(_)));
    }

    #[tokio::test]
    async fn test_execute_set_shortcut() {
        let mut shim = create_shim();
        let query_ctx = QueryContext::arc();
        let stmt_key = "test_set_shortcut".to_string();

        shim.do_prepare("SET NAMES utf8", query_ctx.clone(), stmt_key.clone())
            .await
            .unwrap();

        let outputs = shim
            .do_execute(query_ctx.clone(), stmt_key, Params::CliParams(vec![]))
            .await
            .unwrap();

        assert_eq!(outputs.len(), 1);
        let output = outputs.into_iter().next().unwrap().unwrap();
        match output.data {
            common_query::OutputData::RecordBatches(batches) => {
                let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                assert_eq!(total_rows, 0);
            }
            other => panic!("Expected RecordBatches, got {:?}", other),
        }
    }

    struct ParsingQueryHandler {
        calls: Arc<AtomicU32>,
    }

    #[async_trait]
    impl SqlQueryHandler for ParsingQueryHandler {
        async fn do_query(&self, query: &str, query_ctx: QueryContextRef) -> Vec<Result<Output>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            match ParserContext::create_with_dialect(
                query,
                query_ctx.sql_dialect(),
                ParseOptions::default(),
            ) {
                Ok(stmts) if stmts.is_empty() => vec![
                    crate::error::InternalSnafu {
                        err_msg: "Invalid SQL, error: empty statements",
                    }
                    .fail(),
                ],
                Ok(_) => vec![Ok(Output::new_with_affected_rows(0))],
                Err(e) => vec![
                    crate::error::InternalSnafu {
                        err_msg: format!("syntax error: {e}"),
                    }
                    .fail(),
                ],
            }
        }

        async fn do_analyze_stream_query(&self, _: &str, _: QueryContextRef) -> Result<Output> {
            unimplemented!()
        }

        async fn do_promql_query(&self, _: &PromQuery, _: QueryContextRef) -> Vec<Result<Output>> {
            unimplemented!()
        }

        async fn do_exec_plan(
            &self,
            _: LogicalPlan,
            _: Option<Statement>,
            _: QueryContextRef,
        ) -> Result<Output> {
            unimplemented!()
        }

        async fn do_describe(
            &self,
            _: Statement,
            _: QueryContextRef,
        ) -> Result<Option<DescribeResult>> {
            unimplemented!()
        }

        async fn is_valid_schema(&self, _: &str, _: &str) -> Result<bool> {
            Ok(true)
        }
    }

    #[test]
    fn test_is_comment_only_query() {
        for query in [
            "-- c",
            "-- c\n",
            "-- c\r\n",
            "--",
            "--\tc",
            "--\x0bc",
            "\x0b-- c",
            "/* c */\x0b",
            "-- c\rSELECT 1",
            "# c",
            "#",
            "# c\n# d",
            "/* c */",
            "/**/",
            "/* a */ /* b */",
            "-- c\n# d\n/* e */",
            "  \t\n-- c",
            "      -- -----  ;",
            "-- --------\n;",
            "/* c */;",
            "/* c */ ; -- d",
            "-- /* unterminated",
            "# /* unterminated",
            "/* -- */",
            "/* # */",
            "/* a ; */",
            "/* 你好 */",
            "-- 你好",
        ] {
            assert!(is_comment_only_query(query), "expected true for {query:?}");
        }

        for query in [
            "",
            "   \t\r\n",
            ";",
            "        ;",
            "    \n    ;",
            "; -- c",
            "--x",
            "--1",
            "---",
            "/*/",
            "/* unterminated",
            "/* a */ /* unterminated",
            "/*!40101 SELECT 1 */",
            "/*!40101 */",
            "/* c */ /*!40101 SELECT 1 */",
            "/*+ MAX_EXECUTION_TIME(1000) */",
            "/*+ */",
            "/* c */ /*+ BKA(t1) */",
            "/* c */ SELECT 1",
            "-- c\nSELECT 1",
            "/* c */\n; SELECT 1",
            "/* outer /* inner */ tail",
            "\u{00a0}-- c",
            "SELECT 1",
        ] {
            assert!(
                !is_comment_only_query(query),
                "expected false for {query:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_do_query_comment_only_and_invalid_queries() {
        let calls = Arc::new(AtomicU32::new(0));
        let mut shim = MysqlInstanceShim::create(
            Arc::new(ParsingQueryHandler {
                calls: calls.clone(),
            }),
            None,
            "127.0.0.1:3306".parse().unwrap(),
            1,
            1024,
        );
        let query_ctx = shim.new_query_context();

        for query in [
            "-- c",
            "# c",
            "/* c */",
            "      -- -----  ;",
            "-- --------\n;",
            "/* c */;",
        ] {
            let before = calls.load(Ordering::SeqCst);
            let outputs = shim.do_query(query, query_ctx.clone()).await;
            assert_eq!(outputs.len(), 1, "unexpected output count for {query:?}");
            let output = outputs.into_iter().next().unwrap().unwrap();
            assert!(
                matches!(output.data, common_query::OutputData::AffectedRows(0)),
                "expected AffectedRows(0) for {query:?}"
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                before,
                "comment-only query should not reach query_handler: {query:?}"
            );
        }

        for query in ["", "   \t\r\n", ";", "        ;", "    \n    ;", "; -- c"] {
            let before = calls.load(Ordering::SeqCst);
            let outputs = shim.do_query(query, query_ctx.clone()).await;
            assert_eq!(outputs.len(), 1, "unexpected output count for {query:?}");
            let err = outputs.into_iter().next().unwrap().unwrap_err();
            assert!(
                err.to_string().contains("empty statements"),
                "expected empty statements error for {query:?}, got {err}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), before + 1, "{query:?}");
        }

        for query in ["/* unterminated", "/*/", "/* a */ /* unterminated", "--x"] {
            let before = calls.load(Ordering::SeqCst);
            let outputs = shim.do_query(query, query_ctx.clone()).await;
            assert_eq!(outputs.len(), 1, "unexpected output count for {query:?}");
            let err = outputs.into_iter().next().unwrap().unwrap_err();
            assert!(
                err.to_string().contains("syntax error"),
                "expected syntax error for {query:?}, got {err}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), before + 1, "{query:?}");
        }

        // Prepared statements must keep rejecting comment-only queries instead of saving a shortcut.
        for query in ["-- c", "# c", "/* c */"] {
            let err = shim
                .do_prepare(query, query_ctx.clone(), format!("stmt_{query}"))
                .await
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("prepare statement only support single statement"),
                "unexpected prepare error for {query:?}: {err}"
            );
        }
    }
}
