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

use std::collections::HashSet;
use std::fmt::{Display, Formatter};
use std::ops::ControlFlow;
use std::sync::{LazyLock, RwLock};

use promql_parser::label::{METRIC_NAME, MatchOp};
use promql_parser::parser::{
    Expr as PromExpr, MatrixSelector as PromMatrixSelector, VectorSelector as PromVectorSelector,
};
use promql_parser::util::{ExprVisitor, walk_expr};
use serde::Serialize;
use snafu::ensure;
use sqlparser::ast::{
    Array, Expr, FromTable, FunctionArg, FunctionArgExpr, Ident, ObjectName, ObjectNamePart,
    SqlOption, Statement as SpStatement, TableFactor, TableFunctionArgs, Value, ValueWithSpan,
    Visit as AstVisit, VisitMut as AstVisitMut, Visitor, VisitorMut,
};
use sqlparser_derive::{Visit, VisitMut};

use crate::ast::{ObjectNamePartExt, normalize_ident};
use crate::dialect::GreptimeDbDialect;
use crate::error::{InvalidExprAsOptionValueSnafu, InvalidSqlSnafu, Result};
use crate::parser::ParserContext;
use crate::parsers::with_tql_parser::CteContent;
use crate::statements::alter::AlterTableOperation;
use crate::statements::comment::CommentObject;
use crate::statements::copy::{Copy, CopyTable};
use crate::statements::create::SqlOrTql;
use crate::statements::query::Query;
use crate::statements::statement::Statement;
use crate::statements::tql::Tql;

const SCHEMA_MATCHER: &str = "__schema__";
const DATABASE_MATCHER: &str = "__database__";
const FIELD_MATCHER: &str = "__field__";
/// The table PromQL `info` reads when its label selector names no info metric.
pub const DEFAULT_INFO_METRIC: &str = "target_info";

/// Whether the arguments of PromQL `info` select [`DEFAULT_INFO_METRIC`]: no second argument, or
/// a label selector naming data labels only, with no name, modifier or `or`.
///
/// The planner accepts exactly this shape for the default metric, and authorization must agree:
/// a shape claimed here that the planner reads differently would resolve the wrong table.
pub fn reads_default_info_metric(args: &[Box<PromExpr>]) -> bool {
    match args.get(1).map(|expr| expr.as_ref()) {
        None => true,
        Some(PromExpr::VectorSelector(labels)) => {
            labels.name.is_none()
                && labels.offset.is_none()
                && labels.at.is_none()
                && labels.matchers.or_matchers.is_empty()
                && labels.matchers.matchers.iter().all(|matcher| {
                    ![METRIC_NAME, FIELD_MATCHER, SCHEMA_MATCHER, DATABASE_MATCHER]
                        .contains(&matcher.name.as_str())
                })
        }
        Some(_) => false,
    }
}

/// Format an [ObjectName] without any quote of its idents.
pub fn format_raw_object_name(name: &ObjectName) -> String {
    struct Inner<'a> {
        name: &'a ObjectName,
    }

    impl Display for Inner<'_> {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            let mut delim = "";
            for ident in self.name.0.iter() {
                write!(f, "{delim}")?;
                delim = ".";
                write!(f, "{}", ident.to_string_unquoted())?;
            }
            Ok(())
        }
    }

    format!("{}", Inner { name })
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Visit, VisitMut)]
pub struct OptionValue(Expr);

impl OptionValue {
    pub(crate) fn try_new(expr: Expr) -> Result<Self> {
        ensure!(
            matches!(
                expr,
                Expr::Value(_) | Expr::Identifier(_) | Expr::Array(_) | Expr::Struct { .. }
            ),
            InvalidExprAsOptionValueSnafu {
                error: format!("{expr} not accepted")
            }
        );
        Ok(Self(expr))
    }

    fn expr_as_string(expr: &Expr) -> Option<&str> {
        match expr {
            Expr::Value(ValueWithSpan { value, .. }) => match value {
                Value::SingleQuotedString(s)
                | Value::DoubleQuotedString(s)
                | Value::TripleSingleQuotedString(s)
                | Value::TripleDoubleQuotedString(s)
                | Value::SingleQuotedByteStringLiteral(s)
                | Value::DoubleQuotedByteStringLiteral(s)
                | Value::TripleSingleQuotedByteStringLiteral(s)
                | Value::TripleDoubleQuotedByteStringLiteral(s)
                | Value::SingleQuotedRawStringLiteral(s)
                | Value::DoubleQuotedRawStringLiteral(s)
                | Value::TripleSingleQuotedRawStringLiteral(s)
                | Value::TripleDoubleQuotedRawStringLiteral(s)
                | Value::EscapedStringLiteral(s)
                | Value::UnicodeStringLiteral(s)
                | Value::NationalStringLiteral(s)
                | Value::HexStringLiteral(s) => Some(s),
                Value::DollarQuotedString(s) => Some(&s.value),
                Value::Number(s, _) => Some(s),
                Value::Boolean(b) => Some(if *b { "true" } else { "false" }),
                _ => None,
            },
            Expr::Identifier(ident) => Some(&ident.value),
            _ => None,
        }
    }

    /// Convert the option value to a string.
    ///
    /// Notes: Not all values can be converted to a string, refer to [Self::expr_as_string] for more details.
    pub fn as_string(&self) -> Option<&str> {
        Self::expr_as_string(&self.0)
    }

    pub fn as_list(&self) -> Option<Vec<&str>> {
        let expr = &self.0;
        match expr {
            Expr::Value(_) | Expr::Identifier(_) => self.as_string().map(|s| vec![s]),
            Expr::Array(array) => array
                .elem
                .iter()
                .map(Self::expr_as_string)
                .collect::<Option<Vec<_>>>(),
            _ => None,
        }
    }
}

impl From<String> for OptionValue {
    fn from(value: String) -> Self {
        Self(Expr::Identifier(Ident::new(value)))
    }
}

impl From<&str> for OptionValue {
    fn from(value: &str) -> Self {
        Self(Expr::Identifier(Ident::new(value)))
    }
}

impl From<Vec<&str>> for OptionValue {
    fn from(value: Vec<&str>) -> Self {
        Self(Expr::Array(Array {
            elem: value
                .into_iter()
                .map(|x| Expr::Identifier(Ident::new(x)))
                .collect(),
            named: false,
        }))
    }
}

impl Display for OptionValue {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        if let Some(s) = self.as_string() {
            write!(f, "'{s}'")
        } else if let Expr::Array(array) = &self.0
            && array
                .elem
                .iter()
                .all(|expr| Self::expr_as_string(expr).is_some())
        {
            f.write_str("[")?;
            for (index, expr) in array.elem.iter().enumerate() {
                if index > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "'{}'", Self::expr_as_string(expr).unwrap())?;
            }
            f.write_str("]")
        } else {
            write!(f, "'{}'", self.0)
        }
    }
}

pub fn parse_option_string(option: SqlOption) -> Result<(String, OptionValue)> {
    let SqlOption::KeyValue { key, value } = option else {
        return InvalidSqlSnafu {
            msg: "Expecting a key-value pair in the option",
        }
        .fail();
    };
    let v = OptionValue::try_new(value)?;
    let k = key.value.to_lowercase();
    Ok((k, v))
}

/// Walk through a [Query] and extract all the tables referenced in it.
pub fn extract_tables_from_query(query: &SqlOrTql) -> impl Iterator<Item = ObjectName> {
    extract_tables_from_query_inner(query).0.into_iter()
}

/// Walk through a [Query] and extract its referenced tables, returning `None`
/// if any table reference cannot be resolved statically.
pub fn extract_tables_from_query_checked(
    query: &SqlOrTql,
) -> Option<impl Iterator<Item = ObjectName>> {
    let (names, complete) = extract_tables_from_query_inner(query);
    complete.then_some(names.into_iter())
}

/// Walks through a [`Statement`] and extracts all referenced tables, returning
/// `None` if any table reference cannot be resolved statically.
pub fn extract_tables_from_statement_checked(
    stmt: &Statement,
) -> Option<impl Iterator<Item = ObjectName>> {
    let mut names = HashSet::new();
    collect_statement_tables(stmt, &mut names, None).then_some(names.into_iter())
}

/// Statically named tables and whether metric discovery can complete the set.
pub enum StatementTables {
    Complete(HashSet<ObjectName>),
    /// Only TQL left references unresolved. The planner must still support their discovery.
    NeedsMetricDiscovery(HashSet<ObjectName>),
    Unresolved,
}

/// Collects statement targets and the TQL expressions evaluated by the query or `EXPLAIN`.
/// Discovery may supplement the named tables only when every SQL reference resolved.
pub fn extract_tables_from_statement(stmt: &Statement) -> (StatementTables, Vec<PromExpr>) {
    let mut names = HashSet::new();
    let mut exprs = Vec::new();
    if !collect_statement_tables(stmt, &mut names, Some(&mut exprs)) {
        return (StatementTables::Unresolved, exprs);
    }

    let mut complete = true;
    for expr in &exprs {
        complete &= extract_tables_from_prom_expr(expr, &mut names);
    }
    let tables = if complete {
        StatementTables::Complete(names)
    } else {
        StatementTables::NeedsMetricDiscovery(names)
    };
    (tables, exprs)
}

// Only a query (possibly under EXPLAIN) evaluates TQL with a discovery scope.
// Other statements and static callers resolve TQL immediately instead of deferring it.
fn collect_statement_tables(
    stmt: &Statement,
    names: &mut HashSet<ObjectName>,
    tql_exprs: Option<&mut Vec<PromExpr>>,
) -> bool {
    match stmt {
        Statement::Tql(tql) => extract_tables_from_tql(tql, names, tql_exprs),
        Statement::Insert(insert) => collect_relations(&insert.inner, names),
        Statement::Delete(delete) => collect_relations(&delete.inner, names),
        Statement::Query(query) => extract_tables_from_query_ast(query, names, tql_exprs),
        Statement::CreateTable(create) => {
            names.insert(create.name.clone());
            true
        }
        Statement::CreateExternalTable(create) => {
            names.insert(create.name.clone());
            true
        }
        Statement::AlterTable(alter) => {
            let current = alter.table_name().clone();
            names.insert(current.clone());
            if let AlterTableOperation::RenameTable { new_table_name } = alter.alter_operation() {
                let mut renamed = current;
                if let Some(last) = renamed.0.last_mut() {
                    *last =
                        ObjectNamePart::Identifier(Ident::with_quote('"', &new_table_name.value));
                }
                names.insert(renamed);
            }
            true
        }
        Statement::DropTable(drop) => {
            names.extend(drop.table_names().iter().cloned());
            true
        }
        #[cfg(feature = "enterprise")]
        Statement::UndropTable(undrop) => {
            names.insert(undrop.table_name().clone());
            true
        }
        Statement::TruncateTable(truncate) => {
            names.insert(truncate.table_name().clone());
            true
        }
        Statement::CreateTableLike(create) => {
            names.extend([create.table_name.clone(), create.source_name.clone()]);
            true
        }
        Statement::CreateView(create) => {
            names.insert(create.name.clone());
            collect_statement_tables(&create.query, names, None)
        }
        Statement::CreateFlow(create) => {
            names.insert(create.sink_table_name.clone());
            extract_tables_from_sql_or_tql(&create.query, names)
        }
        #[cfg(feature = "enterprise")]
        Statement::CreateTrigger(create) => {
            extract_tables_from_sql_or_tql(&create.trigger_on.query, names)
        }
        #[cfg(feature = "enterprise")]
        Statement::AlterTrigger(alter) => match &alter.operation.trigger_on {
            Some(trigger_on) => extract_tables_from_sql_or_tql(&trigger_on.query, names),
            None => true,
        },
        Statement::DropView(drop) => {
            names.insert(drop.view_name.clone());
            true
        }
        Statement::Explain(explain) => {
            collect_statement_tables(&explain.statement, names, tql_exprs)
        }
        Statement::DeclareCursor(cursor) => {
            extract_tables_from_query_ast(&cursor.query, names, None)
        }
        Statement::DescribeTable(describe) => {
            names.insert(describe.name().clone());
            true
        }
        Statement::ShowCreateTable(show) => {
            names.insert(show.table_name.clone());
            true
        }
        Statement::ShowCreateView(show) => {
            names.insert(show.view_name.clone());
            true
        }
        Statement::ShowColumns(show) => {
            names.insert(metadata_table_name(
                &show.table.value,
                show.database.as_ref().map(|d| d.value.as_str()),
            ));
            true
        }
        Statement::ShowIndex(show) => {
            names.insert(metadata_table_name(
                &show.table.value,
                show.database.as_ref().map(|d| d.value.as_str()),
            ));
            true
        }
        Statement::ShowRegion(show) => {
            names.insert(metadata_table_name(
                &show.table.value,
                show.database.as_ref().map(|d| d.value.as_str()),
            ));
            true
        }
        Statement::Comment(comment) => {
            if let CommentObject::Table(table) | CommentObject::Column { table, .. } =
                &comment.object
            {
                names.insert(table.clone());
            }
            true
        }
        Statement::Copy(Copy::CopyTable(copy)) => {
            let table = match copy {
                CopyTable::To(args) | CopyTable::From(args) => &args.table_name,
            };
            names.insert(table.clone());
            true
        }
        Statement::Copy(Copy::CopyQueryTo(copy)) => {
            collect_statement_tables(&copy.query, names, None)
        }
        Statement::Copy(Copy::CopyDatabase(_)) => true,
        Statement::DropDatabase(_)
        | Statement::DropFlow(_)
        | Statement::CreateDatabase(_)
        | Statement::AlterDatabase(_)
        | Statement::ShowDatabases(_)
        | Statement::ShowTables(_)
        | Statement::ShowTableStatus(_)
        | Statement::ShowCharset(_)
        | Statement::ShowCollation(_)
        | Statement::ShowCreateDatabase(_)
        | Statement::ShowCreateFlow(_)
        | Statement::ShowFlows(_)
        | Statement::ShowFlowStatus(_)
        | Statement::ShowStatus(_)
        | Statement::ShowSearchPath(_)
        | Statement::ShowViews(_)
        | Statement::SetVariables(_)
        | Statement::ShowVariables(_)
        | Statement::Use(_)
        | Statement::Admin(_)
        | Statement::FetchCursor(_)
        | Statement::CloseCursor(_)
        | Statement::Kill(_)
        | Statement::ShowProcesslist(_) => true,
        #[cfg(feature = "enterprise")]
        Statement::DropTrigger(_)
        | Statement::ShowCreateTrigger(_)
        | Statement::ShowTriggers(_) => true,
    }
}

fn extract_tables_from_query_ast(
    query: &Query,
    names: &mut HashSet<ObjectName>,
    mut tql_exprs: Option<&mut Vec<PromExpr>>,
) -> bool {
    let mut collector = RelationCollector::new(names);
    if let Some(hybrid) = &query.hybrid_cte {
        // These aliases shadow relation names, never catalog names inside string literals.
        collector.scope.ctes_in_scope.extend(
            hybrid
                .cte_tables
                .iter()
                .map(|cte| normalize_ident(&cte.name)),
        );
    }
    let mut complete = query.inner.visit(&mut collector).is_continue() && collector.complete;
    if let Some(hybrid) = &query.hybrid_cte {
        for cte in &hybrid.cte_tables {
            complete &= match &cte.content {
                CteContent::Sql(query) => collect_relations(query, names),
                CteContent::Tql(tql) => {
                    extract_tables_from_tql(tql, names, tql_exprs.as_deref_mut())
                }
            };
        }
    }
    complete
}

fn extract_tables_from_sql_or_tql(query: &SqlOrTql, names: &mut HashSet<ObjectName>) -> bool {
    let (query_names, complete) = extract_tables_from_query_inner(query);
    names.extend(query_names);
    complete
}

fn collect_relations(ast: &impl AstVisit, names: &mut HashSet<ObjectName>) -> bool {
    let mut collector = RelationCollector::new(names);
    ast.visit(&mut collector).is_continue() && collector.complete
}

fn metadata_table_name(table: &str, database: Option<&str>) -> ObjectName {
    let mut parts = Vec::with_capacity(usize::from(database.is_some()) + 1);
    parts.extend(database.map(|db| Ident::with_quote('"', db)));
    parts.push(Ident::with_quote('"', table));
    ObjectName::from(parts)
}

fn extract_tables_from_query_inner(query: &SqlOrTql) -> (HashSet<ObjectName>, bool) {
    let mut names = HashSet::new();

    let complete = match query {
        SqlOrTql::Sql(query, _) => extract_tables_from_query_ast(query, &mut names, None),
        SqlOrTql::Tql(tql, _) => extract_tables_from_tql(tql, &mut names, None),
    };

    (names, complete)
}

fn extract_tables_from_tql(
    tql: &Tql,
    names: &mut HashSet<ObjectName>,
    tql_exprs: Option<&mut Vec<PromExpr>>,
) -> bool {
    let promql = match tql {
        Tql::Eval(eval) => &eval.query,
        Tql::Explain(explain) => &explain.query,
        Tql::Analyze(analyze) => &analyze.query,
    };

    let Ok(expr) = promql_parser::parser::parse(promql) else {
        return false;
    };
    if let Some(exprs) = tql_exprs {
        exprs.push(expr);
        true
    } else {
        extract_tables_from_prom_expr(&expr, names)
    }
}

/// Extracts all tables referenced by a [`PromExpr`], returning `None`
/// if any table reference cannot be resolved statically.
pub fn extract_tables_from_prom_expr_checked(
    expr: &PromExpr,
) -> Option<impl Iterator<Item = ObjectName>> {
    let mut names = HashSet::new();
    extract_tables_from_prom_expr(expr, &mut names).then_some(names.into_iter())
}

/// Extracts the tables referenced by a [`PromExpr`] that can be resolved statically,
/// ignoring the ones that cannot.
pub fn extract_tables_from_prom_expr_partial(expr: &PromExpr) -> Vec<ObjectName> {
    let mut names = HashSet::new();
    extract_tables_from_prom_expr(expr, &mut names);
    names.into_iter().collect()
}

fn extract_tables_from_prom_expr(expr: &PromExpr, names: &mut HashSet<ObjectName>) -> bool {
    struct TableCollector<'a> {
        names: &'a mut HashSet<ObjectName>,
        complete: bool,
        /// The label selectors of `info` calls that name no metric. Their call has already
        /// recorded the table they read, and the walk reaches them after it.
        default_info_selectors: Vec<*const PromVectorSelector>,
    }

    impl TableCollector<'_> {
        /// `info` reads [`DEFAULT_INFO_METRIC`], a table that appears nowhere in the expression,
        /// when [`reads_default_info_metric`] holds for its arguments.
        fn visit_info(&mut self, args: &[Box<PromExpr>]) -> bool {
            if !reads_default_info_metric(args) {
                // Anything else is left to the walk: it records a metric the selector names and
                // reports every other shape as unresolved.
                return true;
            }
            if let Some(PromExpr::VectorSelector(labels)) = args.get(1).map(|expr| expr.as_ref()) {
                self.default_info_selectors.push(labels);
            }
            self.names
                .insert(ObjectName(vec![ObjectNamePart::Identifier(
                    Ident::with_quote('"', DEFAULT_INFO_METRIC),
                )]));
            true
        }
    }

    impl ExprVisitor for TableCollector<'_> {
        type Error = ();

        fn pre_visit(&mut self, expr: &PromExpr) -> std::result::Result<bool, Self::Error> {
            let complete = match expr {
                PromExpr::Aggregate(aggregate) => {
                    // promql-parser's walker omits aggregation parameters.
                    if let Some(param) = &aggregate.param {
                        let _ = walk_expr(self, param);
                    }
                    true
                }
                PromExpr::VectorSelector(selector)
                    if self
                        .default_info_selectors
                        .iter()
                        .any(|seen| std::ptr::eq(*seen, selector)) =>
                {
                    true
                }
                PromExpr::VectorSelector(selector) => {
                    extract_metric_name_from_vector_selector(selector, self.names)
                }
                PromExpr::Call(call) if call.func.name == "info" => {
                    self.visit_info(&call.args.args)
                }
                PromExpr::MatrixSelector(PromMatrixSelector { vs, .. }) => {
                    extract_metric_name_from_vector_selector(vs, self.names)
                }
                PromExpr::Extension(_) => false,
                _ => true,
            };
            self.complete &= complete;
            Ok(true)
        }
    }

    let mut collector = TableCollector {
        names,
        complete: true,
        default_info_selectors: Vec::new(),
    };
    let _ = walk_expr(&mut collector, expr);
    collector.complete
}

fn extract_metric_name_from_vector_selector(
    selector: &PromVectorSelector,
    names: &mut HashSet<ObjectName>,
) -> bool {
    if selector.name.is_none() && !selector.matchers.or_matchers.is_empty() {
        return false;
    }

    let metric_name = selector.name.clone().or_else(|| {
        let mut metric_name_matchers = selector.matchers.find_matchers(METRIC_NAME);
        if metric_name_matchers.len() == 1 && metric_name_matchers[0].op == MatchOp::Equal {
            metric_name_matchers.pop().map(|matcher| matcher.value)
        } else {
            None
        }
    });
    let Some(metric_name) = metric_name else {
        return false;
    };

    if selector.matchers.matchers.iter().any(|matcher| {
        (matcher.name == SCHEMA_MATCHER || matcher.name == DATABASE_MATCHER)
            && matcher.op != MatchOp::Equal
    }) {
        return false;
    }

    let schema_matcher = selector.matchers.matchers.iter().rev().find(|matcher| {
        matcher.op == MatchOp::Equal
            && (matcher.name == SCHEMA_MATCHER || matcher.name == DATABASE_MATCHER)
    });

    if let Some(schema) = schema_matcher {
        names.insert(ObjectName(vec![
            ObjectNamePart::Identifier(Ident::with_quote('"', &schema.value)),
            ObjectNamePart::Identifier(Ident::with_quote('"', metric_name)),
        ]));
    } else {
        names.insert(ObjectName(vec![ObjectNamePart::Identifier(
            Ident::with_quote('"', metric_name),
        )]));
    }
    true
}

/// translate the start location to the index in the sql string
pub fn location_to_index(sql: &str, location: &sqlparser::tokenizer::Location) -> usize {
    let mut index = 0;
    for (lno, line) in sql.lines().enumerate() {
        if lno + 1 == location.line as usize {
            index += location.column as usize;
            break;
        } else {
            index += line.len() + 1; // +1 for the newline
        }
    }
    // -1 because the index is 0-based
    // and the location is 1-based
    index - 1
}

// Tracks CTE aliases as sqlparser's visitor enters their query bodies.
struct QueryScope {
    cte_names: Vec<String>,
    next_cte: usize,
    recursive: bool,
    scope_start: usize,
    add_to_parent_after: Option<String>,
}

static TABLE_LITERAL_FUNCTIONS: LazyLock<RwLock<HashSet<&'static str>>> =
    LazyLock::new(Default::default);

/// Registers table functions whose first positional argument names a catalog table.
/// The function binder must enforce the same literal contract and authorize the
/// resolved metadata; this registration also exposes the target to statement ACLs.
pub fn register_table_literal_functions(names: &'static [&'static str]) {
    TABLE_LITERAL_FUNCTIONS
        .write()
        .unwrap()
        .extend(names.iter().copied());
}

/// Matches an unqualified call registered for both catalog binding and permission checks.
pub fn table_literal_function(factor: &TableFactor) -> Option<(&'static str, &TableFunctionArgs)> {
    let TableFactor::Table {
        name,
        args: Some(args),
        ..
    } = factor
    else {
        return None;
    };
    let [part] = name.0.as_slice() else {
        return None;
    };
    let registry = LazyLock::get(&TABLE_LITERAL_FUNCTIONS)?.read().unwrap();
    let name = registry.get(normalize_ident(part.as_ident()?).as_str())?;
    Some((*name, args))
}

/// Parses the catalog target named by the first positional string literal.
pub fn table_literal_target(args: &TableFunctionArgs) -> Option<ObjectName> {
    match args.args.first()? {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(table),
            ..
        }))) => ParserContext::parse_table_name_fully(table, &GreptimeDbDialect {}).ok(),
        _ => None,
    }
}

#[derive(Default)]
struct CteScope {
    ctes_in_scope: Vec<String>,
    query_scopes: Vec<QueryScope>,
    // A write target and a read can have the same name in the same statement.
    dml_target_factors: Vec<usize>,
    dml_target_stack: Vec<usize>,
    table_factor_relation: Option<usize>,
}

impl CteScope {
    fn for_statement(stmt: &Statement) -> Self {
        match stmt {
            Statement::Query(query) => Self::for_query(query),
            Statement::DeclareCursor(cursor) => Self::for_query(&cursor.query),
            Statement::Explain(explain) => Self::for_statement(&explain.statement),
            Statement::Copy(Copy::CopyQueryTo(copy)) => Self::for_statement(&copy.query),
            Statement::CreateView(view) => Self::for_statement(&view.query),
            Statement::CreateFlow(flow) => Self::for_sql_or_tql(&flow.query),
            #[cfg(feature = "enterprise")]
            Statement::CreateTrigger(trigger) => Self::for_sql_or_tql(&trigger.trigger_on.query),
            #[cfg(feature = "enterprise")]
            Statement::AlterTrigger(alter) => alter
                .operation
                .trigger_on
                .as_ref()
                .map_or_else(Self::default, |trigger_on| {
                    Self::for_sql_or_tql(&trigger_on.query)
                }),
            _ => Self::default(),
        }
    }

    fn for_sql_or_tql(query: &SqlOrTql) -> Self {
        match query {
            SqlOrTql::Sql(query, _) => Self::for_query(query),
            SqlOrTql::Tql(_, _) => Self::default(),
        }
    }

    fn for_query(query: &Query) -> Self {
        let mut scope = Self::default();
        // The planner registers TQL aliases before planning the SQL WITH clause and body.
        if let Some(with) = &query.hybrid_cte {
            scope
                .ctes_in_scope
                .extend(with.cte_tables.iter().map(|cte| normalize_ident(&cte.name)));
        }
        scope
    }

    fn enter_query(&mut self, query: &sqlparser::ast::Query) {
        // Query::visit enters WITH definitions in declaration order before its body.
        let parent_cte = self.query_scopes.last_mut().and_then(|scope| {
            let cte_name = scope.cte_names.get(scope.next_cte)?.clone();
            scope.next_cte += 1;
            Some((cte_name, scope.recursive))
        });

        let add_to_parent_after = match parent_cte {
            Some((cte_name, true)) => {
                self.ctes_in_scope.push(cte_name);
                None
            }
            Some((cte_name, false)) => Some(cte_name),
            None => None,
        };

        let scope_start = self.ctes_in_scope.len();
        let (cte_names, recursive) = if let Some(with) = &query.with {
            (
                with.cte_tables
                    .iter()
                    .map(|cte| normalize_ident(&cte.alias.name))
                    .collect(),
                with.recursive,
            )
        } else {
            (Vec::new(), false)
        };

        self.query_scopes.push(QueryScope {
            cte_names,
            next_cte: 0,
            recursive,
            scope_start,
            add_to_parent_after,
        });
    }

    fn exit_query(&mut self) {
        if let Some(scope) = self.query_scopes.pop() {
            self.ctes_in_scope.truncate(scope.scope_start);
            self.ctes_in_scope.extend(scope.add_to_parent_after);
        }
    }

    fn enter_statement(&mut self, stmt: &SpStatement) {
        self.dml_target_stack.push(self.dml_target_factors.len());
        match stmt {
            SpStatement::Delete(delete) => {
                let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) =
                    &delete.from;
                for table in from {
                    self.dml_target_factors
                        .push(std::ptr::from_ref(&table.relation).addr());
                }
            }
            SpStatement::Update(update) => self
                .dml_target_factors
                .push(std::ptr::from_ref(&update.table.relation).addr()),
            SpStatement::Merge(merge) => self
                .dml_target_factors
                .push(std::ptr::from_ref(&merge.table).addr()),
            _ => {}
        }
    }

    fn exit_statement(&mut self) {
        if let Some(start) = self.dml_target_stack.pop() {
            self.dml_target_factors.truncate(start);
        }
    }

    fn is_dml_target_factor(&self, factor: &TableFactor) -> bool {
        self.dml_target_factors
            .contains(&std::ptr::from_ref(factor).addr())
    }

    // sqlparser visits the factor's name again as a relation, even for table functions.
    fn mark_table_factor_relation(&mut self, name: &ObjectName) {
        self.table_factor_relation = Some(std::ptr::from_ref(name).addr());
    }

    fn consume_table_factor_relation(&mut self, relation: &ObjectName) -> bool {
        if self.table_factor_relation == Some(std::ptr::from_ref(relation).addr()) {
            self.table_factor_relation = None;
            return true;
        }
        false
    }

    fn is_cte(&self, relation: &ObjectName) -> bool {
        !self.ctes_in_scope.is_empty()
            && matches!(
                relation.0.as_slice(),
                [ObjectNamePart::Identifier(ident)] if self.ctes_in_scope.contains(&normalize_ident(ident))
            )
    }
}

struct RelationCollector<'a> {
    names: &'a mut HashSet<ObjectName>,
    scope: CteScope,
    complete: bool,
    #[cfg(test)]
    query_visits: usize,
}

impl<'a> RelationCollector<'a> {
    fn new(names: &'a mut HashSet<ObjectName>) -> Self {
        Self {
            names,
            scope: CteScope::default(),
            complete: true,
            #[cfg(test)]
            query_visits: 0,
        }
    }
}

impl Visitor for RelationCollector<'_> {
    type Break = ();

    fn pre_visit_statement(&mut self, stmt: &SpStatement) -> ControlFlow<Self::Break> {
        self.scope.enter_statement(stmt);
        ControlFlow::Continue(())
    }

    fn post_visit_statement(&mut self, _stmt: &SpStatement) -> ControlFlow<Self::Break> {
        self.scope.exit_statement();
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &sqlparser::ast::Query) -> ControlFlow<Self::Break> {
        #[cfg(test)]
        {
            self.query_visits += 1;
        }
        self.scope.enter_query(query);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &sqlparser::ast::Query) -> ControlFlow<Self::Break> {
        self.scope.exit_query();
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        let is_dml_target = self.scope.is_dml_target_factor(factor);
        if let TableFactor::Table { name, args, .. } = factor {
            self.scope.mark_table_factor_relation(name);
            if is_dml_target {
                self.names.insert(name.clone());
            } else if args.is_none() {
                if !self.scope.is_cte(name) {
                    self.names.insert(name.clone());
                }
            } else if let Some((_, call_args)) = table_literal_function(factor) {
                if let Some(table) = table_literal_target(call_args) {
                    self.names.insert(table);
                } else {
                    self.complete = false;
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<Self::Break> {
        if self.scope.consume_table_factor_relation(relation) {
            return ControlFlow::Continue(());
        }
        // INSERT targets are visited as relations without a table factor.
        self.names.insert(relation.clone());
        ControlFlow::Continue(())
    }
}

/// Visits read tables in a query and its subqueries, excluding CTE references and table functions.
pub fn visit_query_table_names_mut(query: &mut Query, mut visit: impl FnMut(&mut ObjectName)) {
    let mut visitor = TableNameVisitor {
        scope: CteScope::for_query(query),
        reads_only: true,
        visit: |name: &mut ObjectName| {
            visit(name);
            ControlFlow::<()>::Continue(())
        },
    };
    let _ = AstVisitMut::visit(&mut query.inner, &mut visitor);
}

/// Visits read tables in a statement and its subqueries, excluding write targets,
/// CTE references, and table function names.
pub fn visit_statement_read_table_names_mut(
    stmt: &mut Statement,
    mut visit: impl FnMut(&mut ObjectName),
) {
    let mut visitor = TableNameVisitor {
        scope: CteScope::for_statement(stmt),
        reads_only: true,
        visit: |name: &mut ObjectName| {
            visit(name);
            ControlFlow::<()>::Continue(())
        },
    };
    let _ = AstVisitMut::visit(stmt, &mut visitor);
}

/// Visits sqlparser relations in a statement, including write targets but excluding
/// CTE references and table function names. Subqueries in arguments are still visited.
pub fn visit_statement_relations_mut<B>(
    stmt: &mut Statement,
    visit: impl FnMut(&mut ObjectName) -> ControlFlow<B>,
) -> ControlFlow<B> {
    let mut visitor = TableNameVisitor {
        scope: CteScope::for_statement(stmt),
        reads_only: false,
        visit,
    };
    AstVisitMut::visit(stmt, &mut visitor)
}

struct TableNameVisitor<F> {
    scope: CteScope,
    reads_only: bool,
    visit: F,
}

impl<B, F: FnMut(&mut ObjectName) -> ControlFlow<B>> VisitorMut for TableNameVisitor<F> {
    type Break = B;

    fn pre_visit_statement(&mut self, stmt: &mut SpStatement) -> ControlFlow<Self::Break> {
        self.scope.enter_statement(stmt);
        ControlFlow::Continue(())
    }

    fn post_visit_statement(&mut self, _stmt: &mut SpStatement) -> ControlFlow<Self::Break> {
        self.scope.exit_statement();
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &mut sqlparser::ast::Query) -> ControlFlow<Self::Break> {
        self.scope.enter_query(query);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut sqlparser::ast::Query) -> ControlFlow<Self::Break> {
        self.scope.exit_query();
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Self::Break> {
        let is_dml_target = self.scope.is_dml_target_factor(factor);
        if let TableFactor::Table { name, args, .. } = factor {
            self.scope.mark_table_factor_relation(name);
            if is_dml_target {
                if !self.reads_only {
                    return (self.visit)(name);
                }
            } else if args.is_none() && !self.scope.is_cte(name) {
                return (self.visit)(name);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, relation: &mut ObjectName) -> ControlFlow<Self::Break> {
        if self.scope.consume_table_factor_relation(relation) {
            return ControlFlow::Continue(());
        }
        if !self.reads_only {
            return (self.visit)(relation);
        }
        ControlFlow::Continue(())
    }
}

/// Helper function for [extract_tables_from_query].
///
/// Handle [sqlparser::ast::Query].
pub fn extract_tables_from_sql_query_ast(query: &sqlparser::ast::Query) -> HashSet<ObjectName> {
    let mut names = HashSet::new();
    extract_tables_from_sql_query(query, &mut names);
    names
}

/// Walks any sqlparser AST node using [`RelationCollector`] so CTE aliases are
/// scoped accurately while collecting all referenced table relations.
pub fn collect_relations_from_ast(ast: &impl AstVisit) -> HashSet<ObjectName> {
    let mut names = HashSet::new();
    collect_relations(ast, &mut names);
    names
}

fn extract_tables_from_sql_query(query: &sqlparser::ast::Query, names: &mut HashSet<ObjectName>) {
    collect_relations(query, names);
}

#[cfg(test)]
mod tests {
    use itertools::Itertools;
    use sqlparser::tokenizer::Token;

    use super::*;
    use crate::dialect::GreptimeDbDialect;
    use crate::parser::{ParseOptions, ParserContext};
    use crate::statements::statement::Statement;

    #[test]
    fn test_location_to_index() {
        let testcases = vec![
            "SELECT * FROM t WHERE a = 1",
            // start or end with newline
            r"
SELECT *
FROM
t
WHERE a =
1
",
            r"SELECT *
FROM
t
WHERE a =
1
",
            r"
SELECT *
FROM
t
WHERE a =
1",
        ];

        for sql in testcases {
            let mut parser = ParserContext::new(&GreptimeDbDialect {}, sql).unwrap();
            loop {
                let token = parser.parser.next_token();
                if token == Token::EOF {
                    break;
                }
                let span = token.span;
                let subslice =
                    &sql[location_to_index(sql, &span.start)..location_to_index(sql, &span.end)];
                assert_eq!(token.to_string(), subslice);
            }
        }
    }

    #[test]
    fn test_extract_tables_from_tql_query() {
        let testcases = vec![
            (
                r#"
CREATE FLOW calc_reqs SINK TO cnt_reqs AS
TQL EVAL (now() - '15s'::interval, now(), '5s') count_values("status_code", http_requests);"#,
                vec!["http_requests".to_string()],
            ),
            (
                r#"
CREATE FLOW calc_reqs SINK TO cnt_reqs AS
TQL EVAL (now() - '15s'::interval, now(), '5s') count_values("status_code", {__name__="http_requests"});"#,
                vec!["http_requests".to_string()],
            ),
        ];

        for (sql, expected_tables) in testcases {
            let mut stmts = ParserContext::create_with_dialect(
                sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap();
            let Statement::CreateFlow(create_flow) = stmts.pop().unwrap() else {
                unreachable!()
            };

            let mut tables = extract_tables_from_query(&create_flow.query)
                .map(|table| format_raw_object_name(&table))
                .collect_vec();
            tables.sort();
            assert_eq!(expected_tables, tables);
        }
    }

    #[test]
    fn test_extract_tables_from_tql_query_completeness() {
        let testcases = [
            ("cpu", true, vec!["cpu"]),
            ("cpu + mem", true, vec!["cpu", "mem"]),
            (r#"cpu{__database__="private"}"#, true, vec!["private.cpu"]),
            ("1 + 2", true, vec![]),
            (r#"{__name__="cpu"}"#, true, vec!["cpu"]),
            (r#"cpu{job="api" or instance="host"}"#, true, vec!["cpu"]),
            (r#"cpu + {job="api"}"#, false, vec!["cpu"]),
            (r#"{__name__=~"cpu.*"}"#, false, vec![]),
            (r#"{__name__=~"cpu.*" or job="api"}"#, false, vec![]),
            (r#"cpu{__schema__=~"private.*"}"#, false, vec![]),
            // `info` reads `target_info` unless its label selector names the info metric.
            ("info(cpu)", true, vec!["cpu", "target_info"]),
            (
                r#"info(cpu, {version="v1"})"#,
                true,
                vec!["cpu", "target_info"],
            ),
            (
                r#"info(cpu, {__name__="build_info", version="v1"})"#,
                true,
                vec!["build_info", "cpu"],
            ),
            (r#"info(cpu, {__name__=~".+_info"})"#, false, vec!["cpu"]),
            // Shapes the planner declines stay unresolved instead of claiming `target_info`.
            (
                r#"info(cpu, {__schema__="private", version="v1"})"#,
                false,
                vec!["cpu"],
            ),
            (r#"info(cpu, {version="v1"} offset 1m)"#, false, vec!["cpu"]),
            (
                r#"info(cpu, {version="v1" or version="v2"})"#,
                false,
                vec!["cpu"],
            ),
            (
                "topk(scalar(limit_metric), requests)",
                true,
                vec!["limit_metric", "requests"],
            ),
            (
                r#"quantile(scalar(topk(scalar(inner_limit), limit_metric)), requests)"#,
                true,
                vec!["inner_limit", "limit_metric", "requests"],
            ),
            (
                r#"topk(scalar(limit_metric{__schema__="private"}), requests)"#,
                true,
                vec!["private.limit_metric", "requests"],
            ),
            (
                r#"quantile(scalar(info(cpu)), requests)"#,
                true,
                vec!["cpu", "requests", "target_info"],
            ),
            (
                r#"topk(scalar({__name__=~"limit.*"}), requests)"#,
                false,
                vec!["requests"],
            ),
            (
                r#"quantile(scalar(topk(scalar({__name__=~"limit.*"}), limit_metric)), requests)"#,
                false,
                vec!["limit_metric", "requests"],
            ),
        ];

        for (promql, expected_complete, expected_tables) in testcases {
            let expected_tables = expected_tables
                .into_iter()
                .map(str::to_string)
                .collect_vec();
            let sql = format!("TQL EVAL (0, 10, '5s') {promql}");
            let mut stmts = ParserContext::create_with_dialect(
                &sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap();
            let Statement::Tql(tql) = stmts.pop().unwrap() else {
                unreachable!()
            };

            let query = SqlOrTql::Tql(tql, sql);
            let (tables, complete) = extract_tables_from_query_inner(&query);
            let mut tables = tables
                .into_iter()
                .map(|table| format_raw_object_name(&table))
                .collect_vec();
            tables.sort();
            assert_eq!(expected_complete, complete, "{promql}");
            assert_eq!(expected_tables, tables, "{promql}");
            assert_eq!(
                expected_complete,
                extract_tables_from_query_checked(&query).is_some(),
                "{promql}"
            );

            let expr = promql_parser::parser::parse(promql).unwrap();
            let direct_tables = extract_tables_from_prom_expr_checked(&expr).map(|tables| {
                let mut tables = tables
                    .map(|table| format_raw_object_name(&table))
                    .collect_vec();
                tables.sort();
                tables
            });
            assert_eq!(
                expected_complete.then(|| expected_tables.clone()),
                direct_tables
            );
        }
    }

    #[test]
    fn test_catalog_table_function_permission_targets() {
        register_table_literal_functions(&["catalog_probe"]);
        for (sql, expected) in [
            (
                "SELECT * FROM CATALOG_PROBE('public.granted')",
                Some(vec!["public.granted"]),
            ),
            (
                "EXPLAIN SELECT * FROM catalog_probe('denied')",
                Some(vec!["denied"]),
            ),
            ("SELECT * FROM other_probe('public.granted')", Some(vec![])),
            (
                "SELECT * FROM catalog_probe('granted') a JOIN catalog_probe b ON a.id = b.id",
                Some(vec!["catalog_probe", "granted"]),
            ),
            (
                "WITH alias AS (SELECT 1) SELECT * FROM catalog_probe('alias')",
                Some(vec!["alias"]),
            ),
            (
                "WITH alias AS (TQL EVAL (0, 10, '5s') cpu) SELECT * FROM catalog_probe('alias')",
                Some(vec!["alias", "cpu"]),
            ),
            ("SELECT * FROM catalog_probe(concat('grant', 'ed'))", None),
            (
                "SELECT * FROM catalog_probe((SELECT table_name FROM granted))",
                None,
            ),
            ("SELECT * FROM catalog_probe('a.b trailing')", None),
            ("SELECT * FROM granted, catalog_probe(42)", None),
        ] {
            let stmt = ParserContext::create_with_dialect(
                sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap()
            .remove(0);
            let targets = extract_tables_from_statement_checked(&stmt).map(|names| {
                names
                    .map(|name| format_raw_object_name(&name))
                    .sorted()
                    .collect_vec()
            });
            assert_eq!(
                expected,
                targets
                    .as_ref()
                    .map(|list| list.iter().map(String::as_str).collect_vec()),
                "{sql}"
            );
        }
    }

    #[test]
    fn test_extract_tables_from_statement() {
        for (sql, expected) in [
            ("SELECT * FROM physical_metric", vec!["physical_metric"]),
            ("SELECT * FROM generate_series(1, 3)", vec![]),
            ("SELECT * FROM pg_catalog.pg_get_keywords()", vec![]),
            (
                "SELECT * FROM generate_series(1, (SELECT count(*) FROM db.metrics))",
                vec!["db.metrics"],
            ),
            (
                "SELECT * FROM generate_series(1, 3) AS s CROSS JOIN generate_series AS t",
                vec!["generate_series"],
            ),
            (
                "INSERT INTO target SELECT * FROM generate_series(1, 3)",
                vec!["target"],
            ),
            (
                "WITH dst AS (SELECT 1) INSERT INTO dst SELECT * FROM dst",
                vec!["dst"],
            ),
            (
                "WITH dst AS (SELECT * FROM physical_metric) DELETE FROM dst WHERE id IN (SELECT id FROM dst)",
                vec!["dst", "physical_metric"],
            ),
            (
                "WITH cte AS (SELECT * FROM physical_metric) DELETE FROM dst USING cte, other, generate_series(1, (SELECT count(*) FROM sub))",
                vec!["dst", "other", "physical_metric", "sub"],
            ),
            // DataFusion resolves DELETE targets as tables even with an argument list.
            ("DELETE FROM target()", vec!["target"]),
            (
                "WITH target AS (SELECT 1) DELETE FROM target()",
                vec!["target"],
            ),
            (
                "WITH s AS (SELECT * FROM generate_series(1, 3)) DELETE FROM target()",
                vec!["target"],
            ),
            (
                "INSERT INTO target SELECT * FROM physical_metric",
                vec!["physical_metric", "target"],
            ),
            (
                "INSERT INTO target WITH cte AS (SELECT * FROM physical_metric) SELECT * FROM cte",
                vec!["physical_metric", "target"],
            ),
            (
                "TQL EVAL (0, 10, '5s') physical_metric",
                vec!["physical_metric"],
            ),
            (
                "TQL EVAL (0, 10, '5s') quantile(scalar(limit_metric), requests)",
                vec!["limit_metric", "requests"],
            ),
            (
                "CREATE VIEW target AS SELECT * FROM physical_metric",
                vec!["physical_metric", "target"],
            ),
            ("ALTER TABLE old RENAME new", vec!["new", "old"]),
            #[cfg(feature = "enterprise")]
            ("UNDROP TABLE restored", vec!["restored"]),
            ("SHOW TABLES", vec![]),
        ] {
            let stmt = ParserContext::create_with_dialect(
                sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap()
            .remove(0);
            let mut tables = extract_tables_from_statement_checked(&stmt)
                .unwrap()
                .map(|table| format_raw_object_name(&table))
                .collect_vec();
            tables.sort();
            assert_eq!(expected, tables, "{sql}");
        }
    }

    #[test]
    fn test_extract_tables_from_chained_tql_ctes() {
        let sql = "WITH denied AS (TQL EVAL (0, 10, '5s') allowed), \
                   leak AS (TQL EVAL (0, 10, '5s') denied) \
                   SELECT * FROM leak";
        let mut stmts =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        let Statement::Query(query) = stmts.pop().unwrap() else {
            unreachable!()
        };

        let mut tables = extract_tables_from_query_checked(&SqlOrTql::Sql(*query, sql.to_string()))
            .unwrap()
            .map(|table| format_raw_object_name(&table))
            .collect_vec();
        tables.sort();
        assert_eq!(vec!["allowed".to_string(), "denied".to_string()], tables);
    }

    #[test]
    fn test_extract_tables_from_tql_aggregate_parameters() {
        let sql = r#"
WITH top AS (
    TQL EVAL (0, 10, '5s')
    quantile(scalar(topk(scalar(inner_limit), limit_metric)), requests)
)
SELECT * FROM top"#;
        let mut stmts =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        let stmt = stmts.pop().unwrap();
        let mut tables = extract_tables_from_statement_checked(&stmt)
            .unwrap()
            .map(|table| format_raw_object_name(&table))
            .collect_vec();
        tables.sort();
        assert_eq!(
            vec![
                "inner_limit".to_string(),
                "limit_metric".to_string(),
                "requests".to_string()
            ],
            tables
        );

        let sql = r#"TQL EVAL (0, 10, '5s')
quantile(scalar(topk(scalar({__name__=~"limit.*"}), limit_metric)), requests)"#;
        let stmt =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap()
                .remove(0);
        assert!(extract_tables_from_statement_checked(&stmt).is_none());
        let (tables, _) = extract_tables_from_statement(&stmt);
        let StatementTables::NeedsMetricDiscovery(tables) = tables else {
            panic!("expected partial tables to require metric discovery");
        };
        let mut tables = tables
            .into_iter()
            .map(|table| format_raw_object_name(&table))
            .collect_vec();
        tables.sort();
        assert_eq!(
            vec!["limit_metric".to_string(), "requests".to_string()],
            tables
        );
    }

    #[test]
    fn test_extract_tables_from_sql_query_with_derived_join() {
        let sql = r#"
CREATE FLOW flow_batch_join_subquery SINK TO flow_batch_join_sink
EVAL INTERVAL '1m' AS
SELECT a.symbol, b.mark_price
FROM (
    SELECT inst_id AS symbol, max(ts) AS mark_iv_ts
    FROM flow_batch_join_opt_summary
    GROUP BY inst_id
) a
LEFT JOIN (
    SELECT symbol, max(mark_price) AS mark_price
    FROM flow_batch_join_market_v5
    WHERE "type" = 'OPTION_MARK'
    GROUP BY symbol
) b ON a.symbol = b.symbol;
"#;
        let mut stmts =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        let Statement::CreateFlow(create_flow) = stmts.pop().unwrap() else {
            unreachable!()
        };

        let mut tables = extract_tables_from_query(&create_flow.query)
            .map(|table| format_raw_object_name(&table))
            .collect_vec();
        tables.sort();
        assert_eq!(
            vec![
                "flow_batch_join_market_v5".to_string(),
                "flow_batch_join_opt_summary".to_string(),
            ],
            tables
        );
    }

    #[test]
    fn test_extract_tables_from_sql_query_with_expression_subqueries() {
        let sql = r#"
SELECT
    (SELECT max(value) FROM scalar_source)
FROM outer_source
WHERE EXISTS (SELECT 1 FROM exists_source)
ORDER BY (SELECT max(value) FROM order_source);
"#;
        let mut stmts =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        let Statement::Query(query) = stmts.pop().unwrap() else {
            unreachable!()
        };

        let mut tables = extract_tables_from_query(&SqlOrTql::Sql(*query, sql.to_string()))
            .map(|table| format_raw_object_name(&table))
            .collect_vec();
        tables.sort();
        assert_eq!(
            vec![
                "exists_source".to_string(),
                "order_source".to_string(),
                "outer_source".to_string(),
                "scalar_source".to_string(),
            ],
            tables
        );
    }

    #[test]
    fn test_extract_tables_from_sql_query_with_cte_scopes() {
        let testcases = vec![
            (
                r#"
WITH source AS (
    SELECT * FROM source
)
SELECT * FROM source;
"#,
                vec!["source".to_string()],
            ),
            (
                r#"
WITH RECURSIVE source AS (
    SELECT * FROM source
)
SELECT * FROM source;
"#,
                vec![],
            ),
            (
                r#"
WITH first_cte AS (
    SELECT * FROM physical_source
), second_cte AS (
    SELECT * FROM first_cte
)
SELECT * FROM second_cte;
"#,
                vec!["physical_source".to_string()],
            ),
            (
                r#"
SELECT * FROM (
    WITH nested_cte AS (SELECT * FROM nested_source)
    SELECT * FROM nested_cte
);
"#,
                vec!["nested_source".to_string()],
            ),
            (
                r#"
SELECT * FROM (
    WITH nested_cte AS (SELECT * FROM nested_source)
    SELECT (SELECT * FROM nested_cte)
);
"#,
                vec!["nested_source".to_string()],
            ),
            // Identifiers fold ASCII only: a non-ASCII CTE name never shadows
            // the ASCII reference, and matches only its own spelling.
            (
                "WITH \u{212A}pi AS (SELECT 1) SELECT * FROM kpi;",
                vec!["kpi".to_string()],
            ),
            (
                "WITH \u{212A}pi AS (SELECT 1) SELECT * FROM \u{212A}PI;",
                vec![],
            ),
            (
                "SELECT * FROM (WITH \u{212A}pi AS (SELECT 1) SELECT * FROM kpi);",
                vec!["kpi".to_string()],
            ),
        ];

        for (sql, expected_tables) in testcases {
            let mut stmts = ParserContext::create_with_dialect(
                sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap();
            let Statement::Query(query) = stmts.pop().unwrap() else {
                unreachable!()
            };

            let mut tables = HashSet::new();
            extract_tables_from_sql_query(&query.inner, &mut tables);
            let mut tables = tables
                .into_iter()
                .map(|table| format_raw_object_name(&table))
                .collect_vec();
            tables.sort();
            assert_eq!(expected_tables, tables);
        }
    }

    #[test]
    fn test_visit_statement_relations_mut() {
        for expected in [
            "INSERT INTO db.dst SELECT * FROM series(1, (SELECT count(*) FROM db.series))",
            "WITH dst AS (SELECT 1) INSERT INTO db.dst SELECT * FROM dst",
            "WITH dst AS (SELECT * FROM db.src) DELETE FROM db.dst USING dst, db.other, series(1, 2)",
        ] {
            let sql = expected.replace("db.", "");
            let mut stmt = ParserContext::create_with_dialect(
                &sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap()
            .remove(0);
            let _ = visit_statement_relations_mut(&mut stmt, |name| {
                name.0
                    .insert(0, ObjectNamePart::Identifier(Ident::new("db")));
                ControlFlow::<()>::Continue(())
            });
            assert_eq!(stmt.to_string(), expected, "{sql}");
        }
    }

    #[test]
    fn test_visit_statement_read_table_names_mut() {
        for expected in [
            "INSERT INTO dst VALUES (1)",
            "INSERT INTO dst SELECT * FROM db.src",
            "INSERT INTO dst SELECT * FROM series(1, (SELECT count(*) FROM db.series))",
            "WITH cte AS (SELECT * FROM db.src) INSERT INTO dst SELECT * FROM cte, db.other",
            "WITH dst AS (SELECT 1) INSERT INTO dst SELECT * FROM dst, db.other",
            "DELETE FROM dst",
            "DELETE FROM dst USING db.src",
            "DELETE FROM dst WHERE id IN (SELECT id FROM db.src)",
            "WITH cte AS (SELECT * FROM db.src) DELETE FROM dst",
            "WITH dst AS (SELECT * FROM db.src) DELETE FROM dst USING dst, db.other, series(1, (SELECT count(*) FROM db.sub))",
            "WITH cte AS (SELECT 1) UPDATE dst SET id = src.id FROM db.src, cte",
            "WITH cte AS (SELECT 1) MERGE INTO dst USING db.src ON dst.id = src.id WHEN MATCHED THEN DELETE",
        ] {
            let sql = expected.replace("db.", "");
            let mut stmt = ParserContext::create_with_dialect(
                &sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap()
            .remove(0);
            visit_statement_read_table_names_mut(&mut stmt, |name| {
                name.0
                    .insert(0, ObjectNamePart::Identifier(Ident::new("db")));
            });
            assert_eq!(stmt.to_string(), expected, "{sql}");
        }
    }

    #[test]
    fn test_visit_statement_relations_mut_skips_hybrid_ctes() {
        let visit_and_prefix = |mut stmt: Statement| {
            let mut visited = Vec::new();
            let _ = visit_statement_relations_mut(&mut stmt, |name| {
                visited.push(format_raw_object_name(name));
                name.0
                    .insert(0, ObjectNamePart::Identifier(Ident::new("db")));
                ControlFlow::<()>::Continue(())
            });
            (stmt, visited)
        };

        let parse_one = |sql: &str| {
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap()
                .remove(0)
        };

        let (stmt, visited) = visit_and_prefix(parse_one(
            "CREATE FLOW calc_cte SINK TO metric_cte_sink EVAL INTERVAL '1m' AS WITH tql(ts, the_value) AS (TQL EVAL (now() - '1m'::interval, now(), '5s') metric_cte) SELECT * FROM tql",
        ));
        assert!(visited.is_empty(), "{visited:?}");
        let Statement::CreateFlow(flow) = stmt else {
            unreachable!()
        };
        let SqlOrTql::Sql(query, _) = flow.query.as_ref() else {
            unreachable!()
        };
        assert!(query.to_string().ends_with("SELECT * FROM tql"), "{query}");

        let (stmt, visited) = visit_and_prefix(parse_one(
            "CREATE FLOW calc_sql SINK TO metric_cte_sink EVAL INTERVAL '1m' AS SELECT * FROM real_tbl",
        ));
        assert_eq!(visited, vec!["real_tbl"]);
        let Statement::CreateFlow(flow) = stmt else {
            unreachable!()
        };
        let SqlOrTql::Sql(query, _) = flow.query.as_ref() else {
            unreachable!()
        };
        assert_eq!(query.to_string(), "SELECT * FROM db.real_tbl");

        let Statement::Query(hybrid_query) = parse_one(
            "WITH tql AS (TQL EVAL (0, 60, '5s') metric_cte) SELECT * FROM tql JOIN real_tbl ON true",
        ) else {
            unreachable!()
        };

        let cursor_stmt = Statement::DeclareCursor(crate::statements::cursor::DeclareCursor {
            cursor_name: ObjectName::from(vec![Ident::new("c")]),
            query: hybrid_query.clone(),
        });
        let (stmt, visited) = visit_and_prefix(cursor_stmt);
        assert_eq!(visited, vec!["real_tbl"]);
        assert_eq!(
            stmt.to_string(),
            "DECLARE c CURSOR FOR WITH tql AS (TQL EVAL (0, 60, '5s') metric_cte) SELECT * FROM tql JOIN db.real_tbl ON true"
        );

        #[cfg(feature = "enterprise")]
        {
            let Statement::CreateTrigger(mut create_trigger) = parse_one(
                "CREATE TRIGGER tr ON (SELECT 1) EVERY '1m'::INTERVAL NOTIFY (WEBHOOK am URL 'http://127.0.0.1:9093')",
            ) else {
                unreachable!()
            };
            create_trigger.trigger_on.query =
                SqlOrTql::Sql((*hybrid_query).clone(), hybrid_query.to_string());
            let (stmt, visited) = visit_and_prefix(Statement::CreateTrigger(create_trigger));
            assert_eq!(visited, vec!["real_tbl"]);
            let Statement::CreateTrigger(trigger) = stmt else {
                unreachable!()
            };
            let SqlOrTql::Sql(query, _) = &trigger.trigger_on.query else {
                unreachable!()
            };
            assert!(
                query
                    .to_string()
                    .ends_with("SELECT * FROM tql JOIN db.real_tbl ON true"),
                "{query}"
            );

            let Statement::AlterTrigger(mut alter_trigger) =
                parse_one("ALTER TRIGGER tr ON (SELECT 1) EVERY '1m'::INTERVAL")
            else {
                unreachable!()
            };
            alter_trigger.operation.trigger_on.as_mut().unwrap().query =
                SqlOrTql::Sql((*hybrid_query).clone(), hybrid_query.to_string());
            let (stmt, visited) = visit_and_prefix(Statement::AlterTrigger(alter_trigger));
            assert_eq!(visited, vec!["real_tbl"]);
            let Statement::AlterTrigger(alter) = stmt else {
                unreachable!()
            };
            let Some(trigger_on) = &alter.operation.trigger_on else {
                unreachable!()
            };
            let SqlOrTql::Sql(query, _) = &trigger_on.query else {
                unreachable!()
            };
            assert!(
                query
                    .to_string()
                    .ends_with("SELECT * FROM tql JOIN db.real_tbl ON true"),
                "{query}"
            );
        }
    }

    #[test]
    fn test_visit_query_table_names_mut() {
        for expected in [
            "WITH pg_class AS (SELECT relname FROM db.pg_class) SELECT * FROM pg_class",
            "WITH RECURSIVE pg_class AS (SELECT * FROM pg_class) SELECT * FROM pg_class",
            "WITH a AS (SELECT * FROM db.b), b AS (SELECT * FROM a) SELECT * FROM b",
            "SELECT * FROM (WITH t AS (SELECT 1) SELECT * FROM t) AS a JOIN db.t ON true",
            "SELECT * FROM pg_class((SELECT count(*) FROM db.pg_class))",
            "WITH pg_class AS (TQL EVAL (0, 10, '5s') pg_tables) SELECT * FROM pg_class JOIN db.pg_tables ON true",
        ] {
            let sql = expected.replace("db.", "");
            let mut stmts = ParserContext::create_with_dialect(
                &sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap();
            let Statement::Query(query) = &mut stmts[0] else {
                unreachable!()
            };
            visit_query_table_names_mut(query, |name| {
                name.0
                    .insert(0, ObjectNamePart::Identifier(Ident::new("db")));
            });
            assert_eq!(query.to_string(), expected);
        }
    }

    #[test]
    fn test_extract_tables_from_deeply_nested_ctes_visits_each_query_once() {
        let mut sql = "SELECT * FROM physical_source".to_string();
        for depth in 0..20 {
            sql = format!("WITH cte_{depth} AS ({sql}) SELECT * FROM cte_{depth}");
        }

        let mut stmts = ParserContext::create_with_dialect(
            &sql,
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap();
        let Statement::Query(query) = stmts.pop().unwrap() else {
            unreachable!()
        };

        let mut tables = HashSet::new();
        let query_visits = {
            let mut collector = RelationCollector::new(&mut tables);
            let _ = query.inner.visit(&mut collector);
            collector.query_visits
        };

        assert_eq!(21, query_visits);
        assert_eq!(
            vec!["physical_source"],
            tables
                .into_iter()
                .map(|table| format_raw_object_name(&table))
                .collect_vec()
        );
    }

    #[test]
    fn test_extract_tables_from_tql_query_with_schema_matcher() {
        let sql = r#"
CREATE FLOW calc_reqs SINK TO cnt_reqs AS
TQL EVAL (now() - '15s'::interval, now(), '5s') count_values("status_code", http_requests{__schema__="greptime_private"});"#;
        let mut stmts =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();
        let Statement::CreateFlow(create_flow) = stmts.pop().unwrap() else {
            unreachable!()
        };

        let mut tables = extract_tables_from_query(&create_flow.query)
            .map(|table| format_raw_object_name(&table))
            .collect_vec();
        tables.sort();
        assert_eq!(vec!["greptime_private.http_requests".to_string()], tables);
    }
}
