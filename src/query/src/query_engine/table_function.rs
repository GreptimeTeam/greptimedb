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
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{ScanArgs, ScanResult, Session, TableProvider};
use datafusion::datasource::provider_as_source;
use datafusion::execution::context::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::{DFSchema, Result, ScalarValue, TableReference, not_impl_err, plan_err};
use datafusion_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion_expr::{Expr, LogicalPlanBuilder, TableProviderFilterPushDown, TableType};
use datafusion_sql::parser::Statement as DfStatement;
use datafusion_sql::planner::{ParserOptions, PlannerContext, SqlToRel};
use itertools::Itertools;
use session::context::QueryContextRef;
use sql::ast::normalize_ident;
use sql::util::{table_literal_function, table_literal_target};
use sqlparser::ast::{
    Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArgOperator, Statement, TableFactor,
    TableFunctionArgs, Value, Visit, Visitor, VisitorMut,
};

use crate::DfContextProviderAdapter;

/// A literal argument passed to a catalog table function.
#[derive(Debug, Clone)]
pub struct TableFunctionArg {
    /// Normalized argument name, or `None` for a positional argument.
    pub name: Option<String>,
    /// Value after literal folding.
    pub value: ScalarValue,
}

/// Table functions whose output schema requires asynchronous catalog lookup. Binding may
/// resolve and authorize inputs, but must defer all data reads to the returned provider.
/// Function names must be registered with [`sql::util::register_table_literal_functions`].
/// The first positional string literal names the catalog table to authorize and read.
#[async_trait]
pub trait TableFunctionBinder: Send + Sync {
    /// Whether this binder handles the registered function on this frontend.
    fn supports(&self, name: &str) -> bool;

    /// Resolves the output schema and returns a provider without reading any rows.
    /// Prepared statements can reuse this provider. Resolve relative time windows
    /// in `scan` using the execution session's statement clock.
    async fn bind(
        &self,
        name: &str,
        args: Vec<TableFunctionArg>,
        query_ctx: QueryContextRef,
    ) -> Result<Arc<dyn TableProvider>>;
}

/// Frontend plugin for binding registered catalog-dependent table functions.
pub type TableFunctionBinderRef = Arc<dyn TableFunctionBinder>;

impl dyn TableFunctionBinder + '_ {
    /// Checks for supported calls, including in subqueries, without binding or reading the catalog.
    pub fn contains_call(&self, node: &impl Visit) -> bool {
        node.visit(&mut Calls {
            binder: self,
            calls: Vec::new(),
        })
        .is_break()
    }
}

/// Binds supported calls and returns the remaining catalog references and a
/// statement-local relation planner. If no calls match, returns `None` so the
/// caller can use ordinary table-reference discovery.
pub(crate) async fn bound_relation_planners(
    stmt: &Statement,
    binder: &dyn TableFunctionBinder,
    context: &DfContextProviderAdapter,
    state: &SessionState,
    query_ctx: &QueryContextRef,
) -> Result<Option<(Vec<TableReference>, Arc<dyn RelationPlanner>)>> {
    if !binder.contains_call(stmt) {
        return Ok(None);
    }
    let mut calls = Calls {
        binder,
        calls: Vec::new(),
    };
    // Only the reference discovery copy omits bound calls. DataFusion still handles
    // CTE scopes and any bare references to catalog tables named like the functions.
    let mut catalog_stmt = Box::new(stmt.clone());
    if let ControlFlow::Break(name) =
        sqlparser::ast::VisitMut::visit(catalog_stmt.as_mut(), &mut calls)
    {
        return not_impl_err!("WITH ORDINALITY is not supported for {name}");
    }
    let tables = state.resolve_table_references(&DfStatement::Statement(catalog_stmt))?;
    let parser = SqlToRel::new_with_options(
        context,
        ParserOptions {
            map_string_types_to_utf8view: false,
            ..(&state.config_options().sql_parser).into()
        },
    );
    let schema = DFSchema::empty();
    let simplifier = context.function_arg_simplifier();
    let mut sources = HashMap::new();
    for (name, call) in calls.calls {
        let overloads = sources.entry(name).or_insert_with(HashMap::new);
        if overloads.contains_key(&call) {
            continue;
        }
        if call.settings.is_some() {
            return plan_err!("SETTINGS is not supported for {name}");
        }
        if table_literal_target(&call).is_none() {
            return plan_err!("{name} expects a single-quoted table name as its first argument");
        }
        let mut args = Vec::with_capacity(call.args.len());
        for arg in &call.args {
            let (key, expr) = match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => (None, expr),
                FunctionArg::Named {
                    name,
                    arg: FunctionArgExpr::Expr(expr),
                    operator: FunctionArgOperator::RightArrow,
                }
                | FunctionArg::ExprNamed {
                    name: SqlExpr::Identifier(name),
                    arg: FunctionArgExpr::Expr(expr),
                    operator: FunctionArgOperator::RightArrow,
                } => (Some(normalize_ident(name)), expr),
                _ => return plan_err!("Unsupported argument to {name}: {arg}"),
            };
            if expr.visit(&mut LiteralArgs).is_break() {
                return plan_err!("Arguments to {name} must be literals: {expr}");
            }
            let arg = parser.sql_to_expr(expr.clone(), &schema, &mut PlannerContext::new())?;
            let Expr::Literal(value, _) = simplifier.simplify(simplifier.coerce(arg, &schema)?)?
            else {
                return plan_err!("Arguments to {name} must be literals: {expr}");
            };
            args.push(TableFunctionArg { name: key, value });
        }
        let source = binder.bind(name, args, query_ctx.clone()).await?;
        overloads.insert(call, Arc::new(BoundTableProvider(source)));
    }
    Ok(Some((tables, Arc::new(BoundFunctions(sources)))))
}

struct Calls<'a> {
    binder: &'a dyn TableFunctionBinder,
    calls: Vec<(&'static str, TableFunctionArgs)>,
}

impl Visitor for Calls<'_> {
    type Break = ();

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        if let Some((name, _)) = table_literal_function(factor)
            && self.binder.supports(name)
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

impl VisitorMut for Calls<'_> {
    type Break = &'static str;

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Self::Break> {
        if let Some((name, _)) = table_literal_function(factor)
            && self.binder.supports(name)
            && let TableFactor::Table {
                args: Some(call),
                with_ordinality,
                ..
            } = std::mem::replace(
                factor,
                TableFactor::TableFunction {
                    expr: SqlExpr::Value(Value::Null.into()),
                    alias: None,
                },
            )
        {
            if with_ordinality {
                return ControlFlow::Break(name);
            }
            self.calls.push((name, call));
        }
        ControlFlow::Continue(())
    }
}

/// Restrict eager folding to literal constructors: do not execute a user function or
/// plan a subquery merely to discover the result schema (including under EXPLAIN).
struct LiteralArgs;

impl Visitor for LiteralArgs {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<()> {
        match expr {
            SqlExpr::Value(_)
            | SqlExpr::TypedString(_)
            | SqlExpr::Interval(_)
            | SqlExpr::Array(_)
            | SqlExpr::Cast { .. }
            | SqlExpr::UnaryOp { .. }
            | SqlExpr::Nested(_) => ControlFlow::Continue(()),
            _ => ControlFlow::Break(()),
        }
    }
}

#[derive(Debug)]
struct BoundFunctions(HashMap<&'static str, HashMap<TableFunctionArgs, Arc<BoundTableProvider>>>);

impl RelationPlanner for BoundFunctions {
    fn plan_relation(
        &self,
        relation: TableFactor,
        _: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning> {
        if let TableFactor::Table {
            name,
            alias,
            args: Some(args),
            ..
        } = &relation
            && let Some((function, _)) = table_literal_function(&relation)
            && let Some(source) = self.0.get(function).and_then(|calls| calls.get(args))
        {
            let plan = LogicalPlanBuilder::scan(
                TableReference::bare(format!("{name}({})", args.args.iter().format(", "))),
                provider_as_source(source.clone()),
                None,
            )?
            .build()?;
            return Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
                plan,
                alias.clone(),
            ))));
        }
        Ok(RelationPlanning::Original(Box::new(relation)))
    }
}

/// A bound function runs on the frontend; its scan name is not a region route.
#[derive(Debug)]
pub(crate) struct BoundTableProvider(pub(crate) Arc<dyn TableProvider>);

#[async_trait]
impl TableProvider for BoundTableProvider {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn table_type(&self) -> TableType {
        self.0.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.0.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.0.scan(state, projection, filters, limit).await
    }

    async fn scan_with_args<'a>(
        &self,
        state: &dyn Session,
        args: ScanArgs<'a>,
    ) -> Result<ScanResult> {
        self.0.scan_with_args(state, args).await
    }
}
