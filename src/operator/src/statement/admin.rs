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

mod event;
mod layer;

use std::sync::Arc;

use common_function::function::FunctionContext;
use common_function::function_registry::{FUNCTION_REGISTRY, get_admin_function};
use common_function::state::FunctionState;
use common_query::Output;
use common_recordbatch::{RecordBatch, RecordBatches};
use common_sql::convert::sql_value_to_value;
use common_telemetry::tracing;
use common_time::Timezone;
use datafusion_expr::TypeSignature;
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::data_type::DataType;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema, Schema};
use datatypes::value::Value;
use datatypes::vectors::VectorRef;
pub use layer::{
    AdminEventRecorderHandle, AdminFunctionLayer, AdminFunctionLayerRef,
    AdminFunctionRecordingLayer,
};
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt, ensure};
use sql::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Value as SqlValue,
};
use sql::statements::admin::Admin;
use sqlparser::ast::UnaryOperator;

use crate::error::{self, CastSnafu, ExecuteAdminFunctionSnafu, Result};
use crate::statement::StatementExecutor;

const DUMMY_COLUMN: &str = "<dummy>";

/// A request to execute one ADMIN function statement.
#[derive(Clone)]
pub struct AdminFunctionRequest {
    /// The parsed ADMIN statement to execute.
    pub statement: Admin,
    /// The query context of the request.
    pub query_ctx: QueryContextRef,
}

/// The client output and immediate typed result of one ADMIN function execution.
pub struct AdminFunctionResponse {
    /// The output returned to the client.
    pub output: Output,
    /// The typed immediate result exposed to outer layers.
    pub immediate_result: Option<Value>,
}

/// Executes an ADMIN function request.
#[async_trait::async_trait]
pub trait AdminFunctionService: Send + Sync {
    /// Executes an ADMIN function request.
    async fn call(&self, request: AdminFunctionRequest) -> Result<AdminFunctionResponse>;
}

/// A shared ADMIN function service.
pub type AdminFunctionServiceRef = Arc<dyn AdminFunctionService>;

#[derive(Clone)]
struct CoreAdminFunctionService {
    query_engine: query::QueryEngineRef,
}

/// Parts of an `ADMIN` call needed both for execution and schema derivation.
#[derive(Debug)]
struct ResolvedAdminFunction {
    admin_udf: datafusion_expr::ScalarUDF,
    fn_name: String,
    args: Vec<VectorRef>,
    arg_types: Vec<ArrowDataType>,
    ret_type: ArrowDataType,
}

/// Modifiers the SQL parser accepts on any function call, which `ADMIN`
/// executes as a bare call.
fn admin_function_modifiers(func: &Function) -> Vec<String> {
    let mut modifiers = Vec::new();
    if func.uses_odbc_syntax {
        modifiers.push("{fn ...}".to_string());
    }
    if !matches!(&func.parameters, FunctionArguments::None) {
        modifiers.push(format!("parametric arguments `{}`", func.parameters));
    }
    if let FunctionArguments::List(args) = &func.args {
        modifiers.extend(args.duplicate_treatment.as_ref().map(|t| t.to_string()));
        modifiers.extend(args.clauses.iter().map(|clause| clause.to_string()));
    }
    if !func.within_group.is_empty() {
        modifiers.push("WITHIN GROUP".to_string());
    }
    if func.filter.is_some() {
        modifiers.push("FILTER".to_string());
    }
    if let Some(null_treatment) = &func.null_treatment {
        modifiers.push(null_treatment.to_string());
    }
    if func.over.is_some() {
        modifiers.push("OVER".to_string());
    }
    modifiers
}

/// Resolves the function, parses its literal arguments and derives its
/// return type, without executing it.
fn resolve_admin_function(
    stmt: &Admin,
    query_ctx: &QueryContextRef,
    state: Arc<FunctionState>,
) -> Result<ResolvedAdminFunction> {
    let Admin::Func(func) = stmt;
    let modifiers = admin_function_modifiers(func);
    ensure!(
        modifiers.is_empty(),
        error::BuildAdminFunctionArgsSnafu {
            msg: format!(
                "ADMIN {} does not accept {}",
                func.name,
                modifiers.join("/")
            ),
        }
    );
    // the function name should be in lower case.
    let func_name = func.name.to_string().to_lowercase();
    let factory = get_admin_function(&func_name)
        .or_else(|| FUNCTION_REGISTRY.get_function(&func_name))
        .context(error::AdminFunctionNotFoundSnafu {
            name: func_name.clone(),
        })?;

    let func_ctx = FunctionContext {
        query_ctx: query_ctx.clone(),
        state,
    };

    let admin_udf = factory.provide(func_ctx);
    admin_udf
        .as_async()
        .context(error::AdminFunctionNotFoundSnafu { name: func_name })?;

    let fn_name = admin_udf.name().to_string();
    let signature = admin_udf.signature();

    // Parse function arguments
    let FunctionArguments::List(args) = &func.args else {
        return error::BuildAdminFunctionArgsSnafu {
            msg: format!("unsupported function args {} for {}", func.args, fn_name),
        }
        .fail();
    };
    // A signed numeric literal is a unary expression in sqlparser: accept one
    // leading sign per argument. Signed strings, nested signs, arithmetic and
    // casts stay rejected, as does anything that is not a literal.
    let mut owned_args = Vec::with_capacity(args.args.len());
    for arg in &args.args {
        let value = match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) => value.value.clone(),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::UnaryOp { op, expr })) => {
                let Expr::Value(value) = expr.as_ref() else {
                    return error::BuildAdminFunctionArgsSnafu {
                        msg: format!("unsupported function arg {arg} for {}", fn_name),
                    }
                    .fail();
                };
                let SqlValue::Number(raw, _) = &value.value else {
                    return error::BuildAdminFunctionArgsSnafu {
                        msg: format!("unsupported function arg {arg} for {}", fn_name),
                    }
                    .fail();
                };
                match op {
                    UnaryOperator::Plus => SqlValue::Number(raw.clone(), false),
                    UnaryOperator::Minus => SqlValue::Number(format!("-{raw}"), false),
                    _ => {
                        return error::BuildAdminFunctionArgsSnafu {
                            msg: format!("unsupported function arg {arg} for {}", fn_name),
                        }
                        .fail();
                    }
                }
            }
            _ => {
                return error::BuildAdminFunctionArgsSnafu {
                    msg: format!("unsupported function arg {arg} for {}", fn_name),
                }
                .fail();
            }
        };
        owned_args.push(value);
    }
    let arg_values = owned_args.iter().collect::<Vec<_>>();

    let args = args_to_vector(&signature.type_signature, &arg_values, query_ctx)?;
    let arg_types = args
        .iter()
        .map(|arg| arg.data_type().as_arrow_type())
        .collect::<Vec<_>>();
    let ret_type =
        admin_udf
            .return_type(&arg_types)
            .map_err(|e| error::Error::BuildAdminFunctionArgs {
                msg: format!(
                    "Failed to get return type of admin function {}: {}",
                    fn_name, e
                ),
            })?;

    Ok(ResolvedAdminFunction {
        admin_udf,
        fn_name,
        args,
        arg_types,
        ret_type,
    })
}

/// Output schema of an `ADMIN` statement, mirroring what
/// [`CoreAdminFunctionService::execute`] produces. `None` if the function
/// or arguments are unresolvable; execution will then surface the error.
pub fn admin_output_schema(stmt: &Admin, query_ctx: &QueryContextRef) -> Option<Schema> {
    let resolved =
        resolve_admin_function(stmt, query_ctx, Arc::new(FunctionState::default())).ok()?;
    Some(Schema::new(vec![ColumnSchema::new(
        // Use statement as the result column name
        stmt.to_string(),
        ConcreteDataType::from_arrow_type(&resolved.ret_type),
        false,
    )]))
}

impl CoreAdminFunctionService {
    fn new(query_engine: query::QueryEngineRef) -> Self {
        Self { query_engine }
    }

    async fn execute(&self, request: AdminFunctionRequest) -> Result<AdminFunctionResponse> {
        let AdminFunctionRequest {
            statement: stmt,
            query_ctx,
        } = request;

        let resolved = resolve_admin_function(
            &stmt,
            &query_ctx,
            self.query_engine.engine_state().function_state(),
        )?;
        let ResolvedAdminFunction {
            admin_udf,
            fn_name,
            args,
            arg_types,
            ret_type,
        } = resolved;
        let admin_async_fn = admin_udf
            .as_async()
            .context(error::AdminFunctionNotFoundSnafu {
                name: fn_name.clone(),
            })?;

        // Convert arguments to DataFusion ColumnarValue format
        let columnar_args: Vec<datafusion_expr::ColumnarValue> = args
            .iter()
            .map(|vector| datafusion_expr::ColumnarValue::Array(vector.to_arrow_array()))
            .collect();

        // Create ScalarFunctionArgs following the same pattern as udf.rs
        let func_args = datafusion::logical_expr::ScalarFunctionArgs {
            args: columnar_args,
            arg_fields: args
                .iter()
                .enumerate()
                .map(|(i, vector)| {
                    Arc::new(arrow::datatypes::Field::new(
                        format!("arg_{}", i),
                        arg_types[i].clone(),
                        vector.null_count() > 0,
                    ))
                })
                .collect(),
            return_field: Arc::new(arrow::datatypes::Field::new("result", ret_type, true)),
            number_rows: if args.is_empty() { 1 } else { args[0].len() },
            config_options: Arc::new(query_ctx.create_config_options()),
        };

        // Execute the async UDF
        let result_columnar = admin_async_fn
            .invoke_async_with_args(func_args)
            .await
            .with_context(|_| ExecuteAdminFunctionSnafu { msg: fn_name })?;

        // Convert result back to VectorRef
        let result_columnar: common_query::prelude::ColumnarValue =
            (&result_columnar).try_into().context(CastSnafu)?;

        let result_vector: VectorRef = result_columnar.try_into_vector(1).context(CastSnafu)?;
        let immediate_result = immediate_result(&result_vector);

        let column_schemas = vec![ColumnSchema::new(
            // Use statement as the result column name
            stmt.to_string(),
            result_vector.data_type(),
            false,
        )];
        let schema = Arc::new(Schema::new(column_schemas));
        let batch = RecordBatch::new(schema.clone(), vec![result_vector])
            .context(error::BuildRecordBatchSnafu)?;
        let batches =
            RecordBatches::try_new(schema, vec![batch]).context(error::BuildRecordBatchSnafu)?;

        Ok(AdminFunctionResponse {
            output: Output::new_with_record_batches(batches),
            immediate_result,
        })
    }
}

fn immediate_result(result_vector: &VectorRef) -> Option<Value> {
    (!result_vector.is_empty()).then(|| result_vector.get(0))
}

#[async_trait::async_trait]
impl AdminFunctionService for CoreAdminFunctionService {
    async fn call(&self, request: AdminFunctionRequest) -> Result<AdminFunctionResponse> {
        self.execute(request).await
    }
}

/// Creates the core ADMIN function service.
pub(crate) fn new_admin_function_service(
    query_engine: query::QueryEngineRef,
) -> AdminFunctionServiceRef {
    Arc::new(CoreAdminFunctionService::new(query_engine))
}

impl StatementExecutor {
    /// Executes the [`Admin`] statement and returns the output.
    #[tracing::instrument(skip_all)]
    pub(crate) async fn execute_admin_command(
        &self,
        stmt: Admin,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        self.admin_function_service
            .call(AdminFunctionRequest {
                statement: stmt,
                query_ctx,
            })
            .await
            .map(|response| response.output)
    }
}

/// Try to cast the arguments to vectors by function's signature.
fn args_to_vector(
    type_signature: &TypeSignature,
    args: &Vec<&SqlValue>,
    query_ctx: &QueryContextRef,
) -> Result<Vec<VectorRef>> {
    let tz = query_ctx.timezone();

    match type_signature {
        TypeSignature::Nullary => {
            ensure!(
                args.is_empty(),
                error::FunctionArityMismatchSnafu {
                    actual: args.len(),
                    expected: 0_usize,
                }
            );
            Ok(vec![])
        }

        TypeSignature::Variadic(valid_types) => {
            values_to_vectors_by_valid_types(valid_types, args, Some(&tz))
        }

        TypeSignature::Uniform(arity, valid_types) => {
            ensure!(
                *arity == args.len(),
                error::FunctionArityMismatchSnafu {
                    actual: args.len(),
                    expected: *arity,
                }
            );

            values_to_vectors_by_valid_types(valid_types, args, Some(&tz))
        }

        TypeSignature::Exact(data_types) => {
            ensure!(
                args.len() == data_types.len(),
                error::FunctionArityMismatchSnafu {
                    actual: args.len(),
                    expected: data_types.len(),
                }
            );
            values_to_vectors_by_exact_types(data_types, args, Some(&tz))
        }

        TypeSignature::VariadicAny => {
            let data_types = args
                .iter()
                .map(|value| try_get_data_type_for_sql_value(value))
                .collect::<Result<Vec<_>>>()?;

            values_to_vectors_by_exact_types(&data_types, args, Some(&tz))
        }

        TypeSignature::Any(arity) => {
            ensure!(
                *arity == args.len(),
                error::FunctionArityMismatchSnafu {
                    actual: args.len(),
                    expected: *arity,
                }
            );

            let data_types = args
                .iter()
                .map(|value| try_get_data_type_for_sql_value(value))
                .collect::<Result<Vec<_>>>()?;

            values_to_vectors_by_exact_types(&data_types, args, Some(&tz))
        }

        TypeSignature::OneOf(type_sigs) => {
            for type_sig in type_sigs {
                if let Ok(vectors) = args_to_vector(type_sig, args, query_ctx) {
                    return Ok(vectors);
                }
            }

            error::BuildAdminFunctionArgsSnafu {
                msg: "function signature not match",
            }
            .fail()
        }

        _ => error::BuildAdminFunctionArgsSnafu {
            msg: format!("unknown function type signature: {type_signature:?}"),
        }
        .fail(),
    }
}

/// Try to cast sql values to vectors by exact data types.
fn values_to_vectors_by_exact_types(
    exact_types: &[ArrowDataType],
    args: &[&SqlValue],
    tz: Option<&Timezone>,
) -> Result<Vec<VectorRef>> {
    args.iter()
        .zip(exact_types.iter())
        .map(|(value, data_type)| {
            let schema = ColumnSchema::new(
                DUMMY_COLUMN,
                ConcreteDataType::from_arrow_type(data_type),
                true,
            );
            let value = sql_value_to_value(&schema, value, tz, None, false)
                .context(error::SqlCommonSnafu)?;

            Ok(value_to_vector(value))
        })
        .collect()
}

/// Try to cast sql values to vectors by valid data types.
fn values_to_vectors_by_valid_types(
    valid_types: &[ArrowDataType],
    args: &[&SqlValue],
    tz: Option<&Timezone>,
) -> Result<Vec<VectorRef>> {
    args.iter()
        .map(|value| {
            for data_type in valid_types {
                let schema = ColumnSchema::new(
                    DUMMY_COLUMN,
                    ConcreteDataType::from_arrow_type(data_type),
                    true,
                );
                if let Ok(value) = sql_value_to_value(&schema, value, tz, None, false) {
                    return Ok(value_to_vector(value));
                }
            }

            error::BuildAdminFunctionArgsSnafu {
                msg: format!("failed to cast {value}"),
            }
            .fail()
        })
        .collect::<Result<Vec<_>>>()
}

/// Build a [`VectorRef`] from [`Value`]
fn value_to_vector(value: Value) -> VectorRef {
    let data_type = value.data_type();
    let mut mutable_vector = data_type.create_mutable_vector(1);
    mutable_vector.push_value_ref(&value.as_value_ref());

    mutable_vector.to_vector()
}

/// Try to infer the data type from sql value.
fn try_get_data_type_for_sql_value(value: &SqlValue) -> Result<ArrowDataType> {
    match value {
        SqlValue::Number(_, _) => Ok(ArrowDataType::Float64),
        SqlValue::Null => Ok(ArrowDataType::Null),
        SqlValue::Boolean(_) => Ok(ArrowDataType::Boolean),
        SqlValue::HexStringLiteral(_)
        | SqlValue::DoubleQuotedString(_)
        | SqlValue::SingleQuotedString(_) => Ok(ArrowDataType::Utf8),
        _ => error::BuildAdminFunctionArgsSnafu {
            msg: format!("unsupported sql value: {value}"),
        }
        .fail(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use common_function::state::FunctionState;
    use datafusion_expr::TypeSignature;
    use datatypes::arrow::datatypes::DataType as ArrowDataType;
    use datatypes::value::Value;
    use datatypes::vectors::{Int32Vector, VectorRef};
    use session::context::{Channel, QueryContext, QueryContextRef};
    use sql::ast::Value as SqlValue;
    use sql::dialect::GreptimeDbDialect;
    use sql::parser::{ParseOptions, ParserContext};
    use sql::statements::admin::Admin;
    use sql::statements::statement::Statement;

    use crate::error::Error;
    use crate::statement::admin::{
        AdminFunctionRequest, AdminFunctionResponse, admin_output_schema, args_to_vector,
        immediate_result, new_admin_function_service, resolve_admin_function,
    };

    fn parse_admin(sql: &str) -> Admin {
        let Statement::Admin(statement) =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap_or_else(|e| panic!("{sql} must parse: {e}"))
                .remove(0)
        else {
            panic!("{sql} must be an ADMIN statement");
        };
        statement
    }

    fn resolved_args(sql: &str) -> Result<Vec<Value>, Error> {
        resolve_admin_function(
            &parse_admin(sql),
            &QueryContext::arc(),
            Arc::new(FunctionState::default()),
        )
        .map(|resolved| resolved.args.iter().map(|arg| arg.get(0)).collect())
    }

    #[test]
    fn test_admin_rejects_statement_modifiers() {
        for (sql, modifier) in [
            ("ADMIN gc_regions(1) FILTER (WHERE false)", "FILTER"),
            ("ADMIN gc_regions(DISTINCT 1)", "DISTINCT"),
            ("ADMIN gc_regions(ALL 1)", "ALL"),
            ("ADMIN gc_regions(1 ORDER BY 1)", "ORDER BY 1"),
            ("ADMIN gc_regions(1 LIMIT 1)", "LIMIT 1"),
            (
                "ADMIN gc_regions(1) WITHIN GROUP (ORDER BY 1)",
                "WITHIN GROUP",
            ),
            ("ADMIN gc_regions(1) IGNORE NULLS", "IGNORE NULLS"),
            ("ADMIN gc_regions(1) OVER ()", "OVER"),
        ] {
            let error = resolved_args(sql).unwrap_err();
            let Error::BuildAdminFunctionArgs { msg } = &error else {
                panic!("{sql} must be rejected as unsupported arguments: {error}");
            };
            assert_eq!(
                format!("ADMIN gc_regions does not accept {modifier}"),
                *msg,
                "{sql}"
            );
        }
    }

    #[test]
    fn test_admin_signed_numeric_args_resolve() {
        // `gc_regions` takes any argument, so only the literal itself decides.
        for (sql, expected) in [
            ("ADMIN gc_regions(-1000)", -1000.0),
            ("ADMIN gc_regions(+1000)", 1000.0),
        ] {
            let args = resolved_args(sql).unwrap_or_else(|e| panic!("{sql} must resolve: {e}"));
            assert_eq!(vec![Value::from(expected)], args, "{sql}");
        }

        for sql in [
            "ADMIN gc_regions(-'1000')",
            "ADMIN gc_regions(- -1000)",
            "ADMIN gc_regions(1 + 1)",
        ] {
            let err = resolved_args(sql).unwrap_err();
            assert!(
                matches!(err, Error::BuildAdminFunctionArgs { .. }),
                "{sql}: {err}"
            );
        }
    }

    async fn call_admin(
        sql: &str,
        query_ctx: QueryContextRef,
    ) -> Result<AdminFunctionResponse, Error> {
        let query_engine = query::QueryEngineFactory::new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            None,
            None,
            None,
            None,
            false,
            query::options::QueryOptions::default(),
        )
        .query_engine();

        new_admin_function_service(query_engine)
            .call(AdminFunctionRequest {
                statement: parse_admin(sql),
                query_ctx,
            })
            .await
    }

    #[tokio::test]
    async fn test_admin_function_outside_the_default_catalog_is_permission_denied() {
        let other_catalog = Arc::new(QueryContext::with_channel(
            "other_catalog",
            "public",
            Channel::Postgres,
        ));

        let error = call_admin("ADMIN flush_flow('flow')", other_catalog)
            .await
            .err()
            .unwrap();
        assert_eq!(StatusCode::PermissionDenied, error.status_code());
    }

    #[test]
    fn test_args_to_vector_arity() {
        let query_ctx = QueryContext::arc();
        let value = SqlValue::SingleQuotedString("explicit-id".to_string());
        for (signature, expected) in [
            (TypeSignature::Nullary, 0),
            (TypeSignature::Exact(vec![]), 0),
            (TypeSignature::Exact(vec![ArrowDataType::Utf8]), 1),
            (TypeSignature::Exact(vec![ArrowDataType::Utf8; 2]), 2),
        ] {
            for actual in 0..=3 {
                let result = args_to_vector(&signature, &vec![&value; actual], &query_ctx);
                if actual == expected {
                    let vectors = result.unwrap();
                    assert_eq!(vectors.len(), expected);
                    for vector in vectors {
                        assert_eq!(vector.get(0), Value::from("explicit-id"));
                    }
                } else {
                    assert!(matches!(
                        result,
                        Err(Error::FunctionArityMismatch { actual: a, expected: e })
                            if a == actual && e == expected
                    ));
                }
            }
        }
    }

    #[test]
    fn test_admin_reconcile_catalog_nullary() {
        let Statement::Admin(statement) = ParserContext::create_with_dialect(
            "ADMIN reconcile_catalog()",
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap()
        .remove(0) else {
            panic!("expected ADMIN statement");
        };
        assert!(admin_output_schema(&statement, &QueryContext::arc()).is_some());
    }

    #[test]
    fn empty_admin_function_result_has_no_immediate_value() {
        let result_vector: VectorRef = Arc::new(Int32Vector::from(vec![]));

        assert_eq!(immediate_result(&result_vector), None);
    }
}
