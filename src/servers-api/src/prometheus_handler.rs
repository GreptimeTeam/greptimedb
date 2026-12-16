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

//! prom supply the prometheus HTTP API Server compliance

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::SystemTime;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{
    Date32Type, Date64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, IntervalDayTimeType, IntervalMonthDayNanoType, IntervalYearMonthType,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_schema::{DataType, IntervalUnit};
use async_trait::async_trait;
use auth::{PermissionTableTarget, PermissionTableTargets};
use catalog::CatalogManagerRef;
use common_decimal::Decimal128;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_query::native_histogram::is_native_histogram_value_type;
use common_query::{Output, OutputData};
use common_recordbatch::{RecordBatch, RecordBatches};
use common_time::{Date, IntervalDayTime, IntervalMonthDayNano, IntervalYearMonth};
use datafusion_common::ScalarValue;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use datatypes::types::jsonb_to_string;
use futures::TryStreamExt;
use promql_parser::label::{METRIC_NAME, MatchOp, Matcher, Matchers};
use promql_parser::parser::{
    AggregateExpr, BinaryExpr, Call, Expr as PromqlExpr, MatrixSelector, ParenExpr, SubqueryExpr,
    UnaryExpr, VectorSelector,
};
use query::parser::{DEFAULT_LOOKBACK_STRING, PromQuery, QueryLanguageParser, QueryStatement};
use session::context::{QueryContext, QueryContextRef};
use snafu::{Location, OptionExt, ResultExt};
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME,
};
use table::TableRef;

use crate::error::{
    CollectRecordbatchSnafu, ConvertScalarValueSnafu, DataFusionSnafu, Error, ExecuteQuerySnafu,
    InvalidQuerySnafu, NotSupportedSnafu, ParsePromQLSnafu, Result, TableNotFoundSnafu,
    UnexpectedResultSnafu,
};
use crate::http::header::collect_plan_metrics;
use crate::prom_store::{FIELD_NAME_LABEL, METRIC_NAME_LABEL};

pub const PROMETHEUS_API_VERSION: &str = "v1";

const PROMQL_SCHEMA_MATCHERS: [&str; 2] = ["__database__", "__schema__"];

pub type PrometheusHandlerRef = Arc<dyn PrometheusHandler + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataPurpose {
    Labels,
    LabelValues(String),
    Series,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetadataSelector {
    pub query: String,
    pub schema: String,
    pub name_matchers: Vec<Matcher>,
    pub matchers: Vec<Matcher>,
    pub exact_metric: Option<String>,
    /// The parsed vector selector this selector came from.
    ///
    /// Plain `or` alternatives are split into one selector per alternative, so
    /// each plain selector carries a selector without modifiers. Otherwise it
    /// keeps the original `offset`, `@`, and `or` clauses, and is `None` for a
    /// PromQL expression that is not a vector selector. The handler decides
    /// from this shape and the table's ownership whether a metadata scan can
    /// answer it.
    pub vector_selector: Option<VectorSelector>,
}

impl MetadataSelector {
    /// Returns whether the selector is a plain vector selector that a metadata
    /// scan can evaluate without dropping a modifier or `or` alternative.
    pub fn is_plain(&self) -> bool {
        let Some(selector) = &self.vector_selector else {
            return false;
        };
        selector.offset.is_none()
            && selector.at.is_none()
            && selector.matchers.or_matchers.is_empty()
            && !selector
                .matchers
                .matchers
                .iter()
                .any(|matcher| matcher.name == FIELD_NAME_LABEL)
    }

    /// Whether a single non-equality metric name matcher may expand to
    /// authorized legacy Flat targets.
    pub fn is_legacy_series_expandable(&self) -> bool {
        matches!(
            self.name_matchers.as_slice(),
            [matcher] if matcher.op != MatchOp::Equal
        ) && self.vector_selector.as_ref().is_some_and(|selector| {
            selector.name.is_none() && selector.matchers.or_matchers.is_empty()
        })
    }
}

/// Time inputs for one batch metadata query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataQueryTime {
    /// Inclusive bounds for metadata scans; `None` keeps the request's bound absent.
    pub start: Option<SystemTime>,
    pub end: Option<SystemTime>,
    /// Defaulted bounds and lookback for legacy PromQL metadata queries.
    pub legacy_start: String,
    pub legacy_end: String,
    pub lookback: String,
}

impl MetadataQueryTime {
    /// Builds the query parameters shared by legacy metadata queries.
    pub fn prom_query(&self, query: String) -> PromQuery {
        PromQuery {
            query,
            start: self.legacy_start.clone(),
            end: self.legacy_end.clone(),
            step: DEFAULT_LOOKBACK_STRING.to_string(),
            lookback: self.lookback.clone(),
            alias: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct MetadataQueryResult {
    pub values: Vec<String>,
    pub series: Vec<(String, BTreeMap<String, String>)>,
    pub plan_metrics: HashMap<String, u64>,
}

pub fn metric_name_matches(table_name: &str, matchers: &[Matcher]) -> bool {
    matchers.iter().all(|matcher| match &matcher.op {
        MatchOp::Equal => table_name == matcher.value,
        MatchOp::NotEqual => table_name != matcher.value,
        MatchOp::Re(re) => re.is_match(table_name),
        MatchOp::NotRe(re) => !re.is_match(table_name),
    })
}

/// A Prometheus query paired with its parsed statement.
#[derive(Debug, Clone)]
pub struct ParsedPromQuery {
    query: PromQuery,
    statement: QueryStatement,
    requires_output_ordering: bool,
}

impl ParsedPromQuery {
    /// Parses a Prometheus query once for permission checking and execution.
    pub fn parse(query: PromQuery, query_ctx: &QueryContextRef) -> Result<Self> {
        let statement =
            QueryLanguageParser::parse_promql(&query, query_ctx).with_context(|_| {
                ParsePromQLSnafu {
                    query: query.clone(),
                }
            })?;
        Ok(Self {
            query,
            statement,
            requires_output_ordering: true,
        })
    }

    /// Returns the original query parameters.
    pub fn query(&self) -> &PromQuery {
        &self.query
    }

    /// Returns the parsed query statement.
    pub fn statement(&self) -> &QueryStatement {
        &self.statement
    }

    /// Returns whether the caller observes the query output in execution order.
    /// When it does not, the executor may drop the plan's output sort.
    pub fn requires_output_ordering(&self) -> bool {
        self.requires_output_ordering
    }

    /// Marks the output order as irrelevant to the caller.
    pub fn with_unordered_output(mut self) -> Self {
        self.requires_output_ordering = false;
        self
    }

    /// Returns the parsed PromQL expression.
    pub fn expr(&self) -> &PromqlExpr {
        let QueryStatement::Promql(eval_stmt, _) = &self.statement else {
            unreachable!("query is parsed from PromQL")
        };
        &eval_stmt.expr
    }

    pub fn update_expr(&mut self, update: impl FnOnce(&mut PromqlExpr)) {
        let QueryStatement::Promql(eval_stmt, _) = &mut self.statement else {
            unreachable!("query is parsed from PromQL")
        };
        update(&mut eval_stmt.expr);
        self.query.query = eval_stmt.expr.to_string();
    }

    /// Splits the parsed query into its original parameters and statement.
    pub fn into_parts(self) -> (PromQuery, QueryStatement) {
        (self.query, self.statement)
    }
}

/// Resolves the optional schema selector shared by Prometheus query paths.
///
/// Like the PromQL planner, the last equality matcher selects the schema.
pub fn resolve_schema_from_matchers(matchers: &[Matcher]) -> Result<Option<String>> {
    let mut schema = None;
    for matcher in matchers
        .iter()
        .filter(|matcher| PROMQL_SCHEMA_MATCHERS.contains(&matcher.name.as_str()))
    {
        if matcher.op != MatchOp::Equal || matcher.value.is_empty() {
            return Err(InvalidQuerySnafu {
                reason: format!(
                    "expected a non-empty equality matcher for '{}'",
                    matcher.name
                ),
            }
            .build());
        }
        schema = Some(matcher.value.clone());
    }
    Ok(schema)
}

fn find_metric_name_and_matchers<E, F>(expr: &PromqlExpr, f: F) -> Option<E>
where
    F: Fn(&Option<String>, &Matchers) -> Option<E> + Clone,
{
    match expr {
        PromqlExpr::Aggregate(AggregateExpr { expr, .. }) => find_metric_name_and_matchers(expr, f),
        PromqlExpr::Unary(UnaryExpr { expr }) => find_metric_name_and_matchers(expr, f),
        PromqlExpr::Binary(BinaryExpr { lhs, rhs, .. }) => {
            find_metric_name_and_matchers(lhs, f.clone()).or(find_metric_name_and_matchers(rhs, f))
        }
        PromqlExpr::Paren(ParenExpr { expr }) => find_metric_name_and_matchers(expr, f),
        PromqlExpr::Subquery(SubqueryExpr { expr, .. }) => find_metric_name_and_matchers(expr, f),
        PromqlExpr::NumberLiteral(_) => None,
        PromqlExpr::StringLiteral(_) => None,
        PromqlExpr::Extension(_) => None,
        PromqlExpr::VectorSelector(VectorSelector { name, matchers, .. }) => f(name, matchers),
        PromqlExpr::MatrixSelector(MatrixSelector { vs, .. }) => {
            let VectorSelector { name, matchers, .. } = vs;

            f(name, matchers)
        }
        PromqlExpr::Call(Call { args, .. }) => args
            .args
            .iter()
            .find_map(|e| find_metric_name_and_matchers(e, f.clone())),
    }
}

pub(crate) struct MetricNameDiscovery {
    pub(crate) name_matchers: Vec<Matcher>,
    pub(crate) schema: Option<String>,
}

/// Finds non-equality `__name__` matchers and their unambiguous schema.
pub(crate) fn find_metric_name_not_equal_matchers(
    expr: &PromqlExpr,
) -> Result<Option<MetricNameDiscovery>> {
    if find_metric_name_and_matchers(expr, |name, matchers| {
        (name.is_none() && !matchers.or_matchers.is_empty()).then_some(())
    })
    .is_some()
    {
        return Ok(None);
    }

    find_metric_name_and_matchers(expr, |name, matchers| {
        // Has name, ignore the matchers
        if name.is_some() {
            return None;
        }

        let name_matchers = matchers.find_matchers(METRIC_NAME);
        if name_matchers.len() != 1 || name_matchers[0].op == MatchOp::Equal {
            return None;
        }

        Some(
            resolve_schema_from_matchers(&matchers.matchers).map(|schema| MetricNameDiscovery {
                name_matchers,
                schema,
            }),
        )
    })
    .transpose()
}

pub fn expand_metric_name_queries(
    query: &ParsedPromQuery,
    metric_names: Vec<String>,
) -> Vec<ParsedPromQuery> {
    metric_names
        .into_iter()
        .map(|metric| {
            let mut query = query.clone();
            query.update_expr(|expr| update_metric_name_matcher(expr, &metric));
            query
        })
        .collect()
}

pub(crate) fn static_promql_targets(
    expr: &PromqlExpr,
    query_ctx: &QueryContext,
) -> Result<(PermissionTableTargets, usize)> {
    let mut targets = Vec::new();
    let mut unresolved_selectors = 0;
    collect_static_promql_targets(expr, query_ctx, &mut targets, &mut unresolved_selectors)?;
    Ok((
        PermissionTableTargets::resolved(targets),
        unresolved_selectors,
    ))
}

pub(crate) fn resolved_promql_targets(
    queries: &[ParsedPromQuery],
    query_ctx: &QueryContextRef,
) -> Option<Vec<PermissionTableTarget>> {
    let mut targets = Vec::new();
    for query in queries {
        let (PermissionTableTargets::Resolved(query_targets), unresolved_selectors) =
            static_promql_targets(query.expr(), query_ctx).ok()?
        else {
            return None;
        };
        if unresolved_selectors != 0 {
            return None;
        }
        for target in query_targets {
            if !targets.contains(&target) {
                targets.push(target);
            }
        }
    }
    Some(targets)
}

fn collect_static_promql_targets(
    expr: &PromqlExpr,
    query_ctx: &QueryContext,
    targets: &mut Vec<PermissionTableTarget>,
    unresolved_selectors: &mut usize,
) -> Result<()> {
    match expr {
        PromqlExpr::Aggregate(AggregateExpr { expr, .. })
        | PromqlExpr::Unary(UnaryExpr { expr })
        | PromqlExpr::Paren(ParenExpr { expr })
        | PromqlExpr::Subquery(SubqueryExpr { expr, .. }) => {
            collect_static_promql_targets(expr, query_ctx, targets, unresolved_selectors)?
        }
        PromqlExpr::Binary(BinaryExpr { lhs, rhs, .. }) => {
            collect_static_promql_targets(lhs, query_ctx, targets, unresolved_selectors)?;
            collect_static_promql_targets(rhs, query_ctx, targets, unresolved_selectors)?;
        }
        PromqlExpr::VectorSelector(selector) => {
            collect_static_vector_target(selector, query_ctx, targets, unresolved_selectors)?
        }
        PromqlExpr::MatrixSelector(MatrixSelector { vs, .. }) => {
            collect_static_vector_target(vs, query_ctx, targets, unresolved_selectors)?
        }
        PromqlExpr::Call(Call { args, .. }) => {
            for expr in &args.args {
                collect_static_promql_targets(expr, query_ctx, targets, unresolved_selectors)?;
            }
        }
        PromqlExpr::NumberLiteral(_) | PromqlExpr::StringLiteral(_) | PromqlExpr::Extension(_) => {}
    }
    Ok(())
}

fn collect_static_vector_target(
    selector: &VectorSelector,
    query_ctx: &QueryContext,
    targets: &mut Vec<PermissionTableTarget>,
    unresolved_selectors: &mut usize,
) -> Result<()> {
    if selector.name.is_none() && !selector.matchers.or_matchers.is_empty() {
        *unresolved_selectors += 1;
        return Ok(());
    }

    let metric = selector.name.clone().or_else(|| {
        let mut matchers = selector.matchers.find_matchers(METRIC_NAME);
        if matchers.len() == 1 && matchers[0].op == MatchOp::Equal {
            matchers.pop().map(|matcher| matcher.value)
        } else {
            None
        }
    });
    let Some(metric) = metric else {
        *unresolved_selectors += 1;
        return Ok(());
    };

    let schema = resolve_schema_from_matchers(&selector.matchers.matchers)?
        .unwrap_or_else(|| query_ctx.current_schema());
    targets.push(PermissionTableTarget::new(
        query_ctx.current_catalog(),
        schema,
        metric,
    ));
    Ok(())
}

/// Update the `__name__` matchers in expression into special value
/// Returns the updated expression.
fn update_metric_name_matcher(expr: &mut PromqlExpr, metric_name: &str) {
    match expr {
        PromqlExpr::Aggregate(AggregateExpr { expr, .. }) => {
            update_metric_name_matcher(expr, metric_name)
        }
        PromqlExpr::Unary(UnaryExpr { expr }) => update_metric_name_matcher(expr, metric_name),
        PromqlExpr::Binary(BinaryExpr { lhs, rhs, .. }) => {
            update_metric_name_matcher(lhs, metric_name);
            update_metric_name_matcher(rhs, metric_name);
        }
        PromqlExpr::Paren(ParenExpr { expr }) => update_metric_name_matcher(expr, metric_name),
        PromqlExpr::Subquery(SubqueryExpr { expr, .. }) => {
            update_metric_name_matcher(expr, metric_name)
        }
        PromqlExpr::VectorSelector(VectorSelector { name, matchers, .. }) => {
            if name.is_some() {
                return;
            }

            for m in &mut matchers.matchers {
                if m.name == METRIC_NAME && m.op != MatchOp::Equal {
                    m.op = MatchOp::Equal;
                    m.value = metric_name.to_string();
                }
            }
        }
        PromqlExpr::MatrixSelector(MatrixSelector { vs, .. }) => {
            let VectorSelector { name, matchers, .. } = vs;
            if name.is_some() {
                return;
            }

            for m in &mut matchers.matchers {
                if m.name == METRIC_NAME && m.op != MatchOp::Equal {
                    m.op = MatchOp::Equal;
                    m.value = metric_name.to_string();
                }
            }
        }
        PromqlExpr::Call(Call { args, .. }) => {
            args.args.iter_mut().for_each(|e| {
                update_metric_name_matcher(e, metric_name);
            });
        }
        PromqlExpr::NumberLiteral(_) | PromqlExpr::StringLiteral(_) | PromqlExpr::Extension(_) => {}
    }
}

#[async_trait]
pub trait PrometheusHandler {
    async fn query_exemplars(
        &self,
        _query: crate::exemplar::query::Query,
        _ctx: QueryContextRef,
    ) -> Result<Vec<crate::exemplar::query::Series>> {
        crate::error::NotSupportedSnafu {
            feat: "query_exemplars",
        }
        .fail()
    }

    async fn do_query(&self, query: &PromQuery, query_ctx: QueryContextRef) -> Result<Output>;

    /// Executes a query whose statement has already been parsed.
    async fn do_query_parsed(
        &self,
        query: ParsedPromQuery,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        self.do_query(query.query(), query_ctx).await
    }

    /// Runs `PromQueryInterceptor::pre_execute` with no plan, for answers built without one.
    async fn pre_execute_unplanned(
        &self,
        _query: &ParsedPromQuery,
        _query_ctx: QueryContextRef,
    ) -> Result<()> {
        Ok(())
    }

    /// Whether `query_ctx`'s statement is planned on the fused-series route. `false` keeps
    /// per-metric evaluation.
    async fn uses_fused_series_planner(&self, _query_ctx: &QueryContextRef) -> Result<bool> {
        Ok(false)
    }

    /// Checks access to every table referenced by a batch of PromQL queries.
    ///
    /// An empty batch still checks the operation privilege.
    async fn check_query_permission(
        &self,
        queries: &[PromQuery],
        query_ctx: &QueryContextRef,
    ) -> Result<()>;

    /// Checks access without parsing the queries again.
    async fn check_query_permission_parsed(
        &self,
        queries: &[ParsedPromQuery],
        query_ctx: &QueryContextRef,
    ) -> Result<()> {
        let queries = queries
            .iter()
            .map(|query| query.query().clone())
            .collect::<Vec<_>>();
        self.check_query_permission(&queries, query_ctx).await
    }

    /// Checks access to targets resolved by Prometheus metadata APIs.
    async fn check_query_target_permission(
        &self,
        targets: PermissionTableTargets,
        query_ctx: &QueryContextRef,
    ) -> Result<()>;

    /// Removes inaccessible names from non-physical table metadata enumeration results.
    async fn filter_metadata_metric_names(
        &self,
        metric_names: Vec<String>,
        schema: &str,
        query_ctx: &QueryContextRef,
    ) -> Result<Vec<String>>;

    /// Removes schemas the user cannot access from metadata enumeration results.
    async fn filter_metadata_schema_names(
        &self,
        schema_names: Vec<String>,
        query_ctx: &QueryContextRef,
    ) -> Result<Vec<String>>;

    /// Query metric table names by the `__name__` matchers.
    async fn query_metric_names(
        &self,
        matchers: Vec<Matcher>,
        schema: &str,
        ctx: &QueryContextRef,
    ) -> Result<Vec<String>>;

    /// Runs one batch metadata query over normalized selectors.
    async fn query_metadata(
        &self,
        _selectors: Vec<MetadataSelector>,
        _purpose: MetadataPurpose,
        _time: MetadataQueryTime,
        _ctx: &QueryContextRef,
    ) -> Result<MetadataQueryResult> {
        crate::error::NotSupportedSnafu {
            feat: "query_metadata",
        }
        .fail()
    }

    /// Query metric table names that carry data matching `matchers` in the time
    /// range. `matchers` must hold only ordinary label matchers: `__name__`
    /// names a table and the database and field matchers name no column, so the
    /// caller resolves all three before calling.
    ///
    /// Only metric engine tables are covered.
    async fn query_metric_names_by_labels(
        &self,
        matchers: Vec<Matcher>,
        schema: &str,
        start: SystemTime,
        end: SystemTime,
        ctx: &QueryContextRef,
    ) -> Result<Vec<String>>;

    fn catalog_manager(&self) -> CatalogManagerRef;
}

fn has_non_equal_metric_name_matcher(expr: &PromqlExpr) -> bool {
    find_metric_name_and_matchers(expr, |_name, matchers| {
        matchers
            .find_matchers(METRIC_NAME)
            .iter()
            .any(|matcher| matcher.op != MatchOp::Equal)
            .then_some(())
    })
    .is_some()
}

fn is_missing_table_error(error: &crate::error::Error) -> bool {
    matches!(
        error.status_code(),
        StatusCode::TableNotFound | StatusCode::TableColumnNotFound
    )
}

/// Executes parsed legacy metadata queries and prepends their finished results
/// to the metadata scan result.
pub async fn execute_legacy_metadata_queries(
    handler: &(dyn PrometheusHandler + Send + Sync),
    purpose: &MetadataPurpose,
    result: &mut MetadataQueryResult,
    queries: Vec<ParsedPromQuery>,
    query_ctx: &QueryContextRef,
) -> Result<()> {
    if queries.is_empty() || matches!(purpose, MetadataPurpose::LabelValues(_)) {
        return Ok(());
    }
    for query in &queries {
        if has_non_equal_metric_name_matcher(query.expr()) {
            let reason = match purpose {
                MetadataPurpose::Series => "series selector requires authorized metric names",
                _ => "selector requires authorized metric names",
            };
            return InvalidQuerySnafu {
                reason: reason.to_string(),
            }
            .fail();
        }
    }
    handler
        .check_query_permission_parsed(&queries, query_ctx)
        .await?;

    let mut legacy_values = Vec::new();
    let mut legacy_series = Vec::new();
    let mut metrics = HashMap::new();
    match purpose {
        MetadataPurpose::Labels => {
            let manager = handler.catalog_manager();
            let mut labels = match resolved_promql_targets(&queries, query_ctx) {
                Some(targets) => get_target_column_names(&targets, &manager, query_ctx)
                    .await
                    .map_err(BoxedError::new)
                    .context(ExecuteQuerySnafu)?,
                None => {
                    let schema = query_ctx.current_schema();
                    get_all_column_names(query_ctx.current_catalog(), &schema, &manager)
                        .await
                        .map_err(BoxedError::new)
                        .context(ExecuteQuerySnafu)?
                        .0
                }
            };
            labels.insert(METRIC_NAME.to_string());
            let mut fetched_labels = HashSet::new();
            fetched_labels.insert(METRIC_NAME.to_string());
            for query in queries {
                let output = handler.do_query_parsed(query, query_ctx.clone()).await;
                match retrieve_labels_name_from_query_result(
                    output,
                    &mut fetched_labels,
                    &mut metrics,
                )
                .await
                {
                    Ok(()) => {}
                    Err(error) if is_missing_table_error(&error) => {}
                    Err(error) => return Err(error),
                }
            }
            fetched_labels.retain(|label| labels.contains(label));
            legacy_values.extend(fetched_labels);
        }
        MetadataPurpose::Series => {
            for query in queries {
                let Some(target) = resolved_promql_targets(std::slice::from_ref(&query), query_ctx)
                    .and_then(|targets| match targets.as_slice() {
                        [target] => Some(target.clone()),
                        _ => None,
                    })
                else {
                    return InvalidQuerySnafu {
                        reason: "series selector must resolve exactly one metric table".to_string(),
                    }
                    .fail();
                };
                let output = handler.do_query_parsed(query, query_ctx.clone()).await;
                match retrieve_series_from_query_result(
                    output,
                    &mut legacy_series,
                    query_ctx,
                    &target,
                    &handler.catalog_manager(),
                    &mut metrics,
                )
                .await
                {
                    Ok(()) => {}
                    Err(error) if is_missing_table_error(&error) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        MetadataPurpose::LabelValues(_) => {}
    }

    legacy_values.append(&mut result.values);
    result.values = legacy_values;
    legacy_series.append(&mut result.series);
    result.series = legacy_series;
    for (name, value) in metrics {
        *result.plan_metrics.entry(name).or_default() += value;
    }
    Ok(())
}

/// Get all tag column name of the given schema
pub(crate) async fn get_all_column_names(
    catalog: &str,
    schema: &str,
    manager: &CatalogManagerRef,
) -> std::result::Result<(HashSet<String>, Vec<String>), catalog::error::Error> {
    let mut labels = HashSet::new();
    let mut table_names = Vec::new();
    let mut tables = manager.tables(catalog, schema, None);
    while let Some(table) = tables.try_next().await? {
        if is_internal_metric_table(&table) {
            continue;
        }
        table_names.push(table.table_info().name.clone());
        extend_tag_column_names(&mut labels, &table);
    }

    Ok((labels, table_names))
}

pub(crate) async fn get_target_column_names(
    targets: &[PermissionTableTarget],
    manager: &CatalogManagerRef,
    query_ctx: &QueryContext,
) -> std::result::Result<HashSet<String>, catalog::error::Error> {
    let mut labels = HashSet::new();
    for target in targets {
        if let Some(table) = manager
            .table(
                &target.catalog,
                &target.schema,
                &target.table,
                Some(query_ctx),
            )
            .await?
            && !is_internal_metric_table(&table)
        {
            extend_tag_column_names(&mut labels, &table);
        }
    }
    Ok(labels)
}

fn extend_tag_column_names(labels: &mut HashSet<String>, table: &TableRef) {
    labels.extend(table.primary_key_columns().filter_map(|column| {
        (column.name != DATA_SCHEMA_TABLE_ID_COLUMN_NAME
            && column.name != DATA_SCHEMA_TSID_COLUMN_NAME)
            .then_some(column.name)
    }));
}

pub(crate) fn is_internal_metric_table(table: &TableRef) -> bool {
    let info = table.table_info();
    info.is_physical_table() || info.name == common_catalog::consts::METRICS_EXEMPLARS_TABLE
}

async fn retrieve_series_from_query_result(
    result: Result<Output>,
    series: &mut Vec<(String, BTreeMap<String, String>)>,
    query_ctx: &QueryContext,
    target: &PermissionTableTarget,
    manager: &CatalogManagerRef,
    metrics: &mut HashMap<String, u64>,
) -> Result<()> {
    let result = result?;

    // fetch tag list
    let table = manager
        .table(
            &target.catalog,
            &target.schema,
            &target.table,
            Some(query_ctx),
        )
        .await?
        .with_context(|| TableNotFoundSnafu {
            catalog: &target.catalog,
            schema: &target.schema,
            table: &target.table,
        })?;
    let tag_columns = table
        .primary_key_columns()
        .map(|c| c.name)
        .collect::<HashSet<_>>();

    match result.data {
        OutputData::RecordBatches(batches) => {
            record_batches_to_series(batches, series, &target.table, &tag_columns)
        }
        OutputData::Stream(stream) => {
            let batches = RecordBatches::try_collect(stream)
                .await
                .context(CollectRecordbatchSnafu)?;
            record_batches_to_series(batches, series, &target.table, &tag_columns)
        }
        OutputData::AffectedRows(_) => Err(Error::UnexpectedResult {
            reason: "expected data result, but got affected rows".to_string(),
            location: Location::default(),
        }),
    }?;

    if let Some(ref plan) = result.meta.plan {
        collect_plan_metrics(plan, &mut [metrics]);
    }
    Ok(())
}

/// Retrieve labels name from query result
async fn retrieve_labels_name_from_query_result(
    result: Result<Output>,
    labels: &mut HashSet<String>,
    metrics: &mut HashMap<String, u64>,
) -> Result<()> {
    let result = result?;
    match result.data {
        OutputData::RecordBatches(batches) => record_batches_to_labels_name(batches, labels),
        OutputData::Stream(stream) => {
            let batches = RecordBatches::try_collect(stream)
                .await
                .context(CollectRecordbatchSnafu)?;
            record_batches_to_labels_name(batches, labels)
        }
        OutputData::AffectedRows(_) => UnexpectedResultSnafu {
            reason: "expected data result, but got affected rows".to_string(),
        }
        .fail(),
    }?;
    if let Some(ref plan) = result.meta.plan {
        collect_plan_metrics(plan, &mut [metrics]);
    }
    Ok(())
}

fn record_batches_to_series(
    batches: RecordBatches,
    series: &mut Vec<(String, BTreeMap<String, String>)>,
    table_name: &str,
    tag_columns: &HashSet<String>,
) -> Result<()> {
    for batch in batches.iter() {
        // project record batch to only contains tag columns
        let projection = batch
            .schema
            .column_schemas()
            .iter()
            .enumerate()
            .filter_map(|(idx, col)| {
                if tag_columns.contains(&col.name) {
                    Some(idx)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        let batch = batch
            .try_project(&projection)
            .context(CollectRecordbatchSnafu)?;

        let mut writer = RowWriter::new(table_name);
        writer.write(batch, series)?;
    }
    Ok(())
}

/// Retrieve labels name from record batches
fn record_batches_to_labels_name(
    batches: RecordBatches,
    labels: &mut HashSet<String>,
) -> Result<()> {
    let mut column_indices = Vec::new();
    let mut value_column_indices = Vec::new();
    for (i, column) in batches.schema().column_schemas().iter().enumerate() {
        if is_prometheus_value_column(&column.data_type) {
            value_column_indices.push(i);
        }
        column_indices.push(i);
    }

    if value_column_indices.is_empty() {
        return Err(Error::Internal {
            err_msg: "no value column found".to_string(),
        });
    }

    for batch in batches.iter() {
        let names = column_indices
            .iter()
            .map(|c| batches.schema().column_name_by_index(*c).to_string())
            .collect::<Vec<_>>();

        let value_columns = value_column_indices
            .iter()
            .map(|i| batch.column(*i))
            .collect::<Vec<_>>();

        for row_index in 0..batch.num_rows() {
            // if all value columns are null, skip this row
            if value_columns.iter().all(|c| c.is_null(row_index)) {
                continue;
            }

            // if a value is not null, record the tag name and return
            names.iter().for_each(|name| {
                let _ = labels.insert(name.clone());
            });
            return Ok(());
        }
    }
    Ok(())
}

fn is_prometheus_value_column(data_type: &ConcreteDataType) -> bool {
    matches!(data_type, ConcreteDataType::Float64(_)) || is_native_histogram_value_type(data_type)
}

/// Writer from a row in the record batch to a Prometheus time series:
///
/// `{__name__="<metric name>", <label name>="<label value>", ...}`
///
/// The metrics name is the table name; label names are the column names and
/// the label values are the corresponding row values (all are converted to strings).
struct RowWriter {
    table_name: String,
    metric: Option<String>,
    labels: BTreeMap<String, String>,
}

impl RowWriter {
    fn new(table_name: &str) -> Self {
        Self {
            table_name: table_name.to_string(),
            metric: None,
            labels: BTreeMap::new(),
        }
    }

    fn insert(&mut self, column: &str, value: impl ToString) {
        if column == METRIC_NAME_LABEL {
            self.metric = Some(value.to_string());
        } else {
            self.labels.insert(column.to_string(), value.to_string());
        }
    }

    fn insert_bytes(&mut self, column_schema: &ColumnSchema, bytes: &[u8]) -> Result<()> {
        let column_name = column_schema.name.as_str();

        if column_schema.data_type.is_json() {
            let s = jsonb_to_string(bytes).context(ConvertScalarValueSnafu)?;
            self.insert(column_name, s);
        } else {
            let hex = bytes
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<Vec<String>>()
                .join("");
            self.insert(column_name, hex);
        }
        Ok(())
    }

    fn finish(&mut self) -> (String, BTreeMap<String, String>) {
        let metric = self
            .metric
            .take()
            .unwrap_or_else(|| self.table_name.clone());
        let labels = std::mem::take(&mut self.labels);
        (metric, labels)
    }

    fn write(
        &mut self,
        record_batch: RecordBatch,
        series: &mut Vec<(String, BTreeMap<String, String>)>,
    ) -> Result<()> {
        let schema = record_batch.schema.clone();
        let record_batch = record_batch.into_df_record_batch();
        for i in 0..record_batch.num_rows() {
            for (j, array) in record_batch.columns().iter().enumerate() {
                let column = schema.column_name_by_index(j);

                // Prometheus has no NULL label value: an absent tag is an absent label.
                if array.is_null(i) {
                    continue;
                }

                match array.data_type() {
                    DataType::Null => {}
                    DataType::Boolean => {
                        let array = array.as_boolean();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::UInt8 => {
                        let array = array.as_primitive::<UInt8Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::UInt16 => {
                        let array = array.as_primitive::<UInt16Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::UInt32 => {
                        let array = array.as_primitive::<UInt32Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::UInt64 => {
                        let array = array.as_primitive::<UInt64Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Int8 => {
                        let array = array.as_primitive::<Int8Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Int16 => {
                        let array = array.as_primitive::<Int16Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Int32 => {
                        let array = array.as_primitive::<Int32Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Int64 => {
                        let array = array.as_primitive::<Int64Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Float32 => {
                        let array = array.as_primitive::<Float32Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Float64 => {
                        let array = array.as_primitive::<Float64Type>();
                        let v = array.value(i);
                        self.insert(column, v);
                    }
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                        let v = datatypes::arrow_array::string_array_value(array, i);
                        self.insert(column, v);
                    }
                    DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                        let v = datatypes::arrow_array::binary_array_value(array, i);
                        let column_schema = &schema.column_schemas()[j];
                        self.insert_bytes(column_schema, v)?;
                    }
                    DataType::Date32 => {
                        let array = array.as_primitive::<Date32Type>();
                        let v = Date::new(array.value(i));
                        self.insert(column, v);
                    }
                    DataType::Date64 => {
                        let array = array.as_primitive::<Date64Type>();
                        // `Date64` values are milliseconds representation of `Date32` values,
                        // according to its specification. So we convert the `Date64` value here to
                        // the `Date32` value to process them unified.
                        let v = Date::new((array.value(i) / 86_400_000) as i32);
                        self.insert(column, v);
                    }
                    DataType::Timestamp(_, _) => {
                        let v = datatypes::arrow_array::timestamp_array_value(array, i);
                        self.insert(column, v.to_iso8601_string());
                    }
                    DataType::Time32(_) | DataType::Time64(_) => {
                        let v = datatypes::arrow_array::time_array_value(array, i);
                        self.insert(column, v.to_iso8601_string());
                    }
                    DataType::Interval(interval_unit) => match interval_unit {
                        IntervalUnit::YearMonth => {
                            let array = array.as_primitive::<IntervalYearMonthType>();
                            let v: IntervalYearMonth = array.value(i).into();
                            self.insert(column, v.to_iso8601_string());
                        }
                        IntervalUnit::DayTime => {
                            let array = array.as_primitive::<IntervalDayTimeType>();
                            let v: IntervalDayTime = array.value(i).into();
                            self.insert(column, v.to_iso8601_string());
                        }
                        IntervalUnit::MonthDayNano => {
                            let array = array.as_primitive::<IntervalMonthDayNanoType>();
                            let v: IntervalMonthDayNano = array.value(i).into();
                            self.insert(column, v.to_iso8601_string());
                        }
                    },
                    DataType::Duration(_) => {
                        let d = datatypes::arrow_array::duration_array_value(array, i);
                        self.insert(column, d);
                    }
                    DataType::List(_) => {
                        let v = ScalarValue::try_from_array(array, i).context(DataFusionSnafu)?;
                        self.insert(column, v);
                    }
                    DataType::Struct(_) => {
                        let v = ScalarValue::try_from_array(array, i).context(DataFusionSnafu)?;
                        self.insert(column, v);
                    }
                    DataType::Decimal128(precision, scale) => {
                        let array = array.as_primitive::<Decimal128Type>();
                        let v = Decimal128::new(array.value(i), *precision, *scale);
                        self.insert(column, v);
                    }
                    _ => {
                        return NotSupportedSnafu {
                            feat: format!("convert {} to http value", array.data_type()),
                        }
                        .fail();
                    }
                }
            }

            series.push(self.finish())
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use catalog::memory::MemoryCatalogManager;
    use catalog::{RegisterSchemaRequest, RegisterTableRequest};
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
    use common_query::native_histogram::{
        CounterResetHint, NativeHistogram, build_histogram_array, native_histogram_value_type,
    };
    use common_query::prelude::greptime_native_histogram;
    use datatypes::schema::Schema;
    use datatypes::vectors::{StringVector, StructVector};
    use table::metadata::{TableInfoBuilder, TableMetaBuilder, TableType, TableVersion};
    use table::test_util::EmptyTable;

    use super::*;

    #[test]
    fn test_resolve_schema_from_matchers() {
        assert_eq!(resolve_schema_from_matchers(&[]).unwrap(), None);

        for label in ["__database__", "__schema__"] {
            let matchers = [Matcher::new(MatchOp::Equal, label, "private")];
            assert_eq!(
                resolve_schema_from_matchers(&matchers).unwrap(),
                Some("private".to_string())
            );
        }

        let matchers = [Matcher::new(
            MatchOp::Equal,
            "x_greptime_database",
            "private",
        )];
        assert_eq!(resolve_schema_from_matchers(&matchers).unwrap(), None);

        let matchers = [
            Matcher::new(MatchOp::Equal, "__database__", "private"),
            Matcher::new(MatchOp::Equal, "__schema__", "public"),
        ];
        assert_eq!(
            resolve_schema_from_matchers(&matchers).unwrap(),
            Some("public".to_string())
        );
    }

    #[test]
    fn test_resolve_schema_from_matchers_rejects_unsafe_matchers() {
        assert!(
            resolve_schema_from_matchers(&[Matcher::new(
                MatchOp::NotEqual,
                "__database__",
                "private",
            )])
            .is_err()
        );
        assert!(
            resolve_schema_from_matchers(&[Matcher::new(MatchOp::Equal, "__database__", "",)])
                .is_err()
        );
    }
    #[tokio::test]
    async fn test_get_target_column_names_uses_selected_schema() {
        let manager = MemoryCatalogManager::with_default_setup();
        manager
            .register_schema_sync(RegisterSchemaRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: "private".to_string(),
            })
            .unwrap();

        for (schema_name, tag_name, table_id) in [
            (DEFAULT_SCHEMA_NAME, "public_tag", 2048),
            ("private", "private_tag", 2049),
        ] {
            let schema = Arc::new(Schema::new(vec![
                ColumnSchema::new(
                    "greptime_timestamp",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                ColumnSchema::new(tag_name, ConcreteDataType::string_datatype(), false),
                ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true),
            ]));
            let meta = TableMetaBuilder::empty()
                .schema(schema)
                .primary_key_indices(vec![1])
                .engine("metric".to_string())
                .next_column_id(3)
                .build()
                .unwrap();
            let table_info = TableInfoBuilder::default()
                .table_id(table_id)
                .table_version(0 as TableVersion)
                .name("cpu")
                .catalog_name(DEFAULT_CATALOG_NAME)
                .schema_name(schema_name)
                .table_type(TableType::Base)
                .meta(meta)
                .build()
                .unwrap();
            manager
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: schema_name.to_string(),
                    table_name: "cpu".to_string(),
                    table_id,
                    table: EmptyTable::from_table_info(&table_info),
                })
                .unwrap();
        }

        let query_ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));
        let queries = [ParsedPromQuery::parse(
            PromQuery {
                query: r#"{__name__="cpu",__schema__="private"}"#.to_string(),
                ..Default::default()
            },
            &query_ctx,
        )
        .unwrap()];
        let targets = resolved_promql_targets(&queries, &query_ctx).unwrap();
        let manager: CatalogManagerRef = manager;

        assert_eq!(
            get_target_column_names(&targets, &manager, &query_ctx)
                .await
                .unwrap(),
            HashSet::from(["private_tag".to_string()])
        );
    }

    #[test]
    fn test_record_batches_to_labels_name_accepts_native_histogram_value() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(
                greptime_native_histogram(),
                native_histogram_value_type().clone(),
                true,
            ),
        ]));
        let batch = RecordBatch::new_empty(schema.clone());
        let batches = RecordBatches::try_new(schema.clone(), vec![batch]).unwrap();
        let mut labels = HashSet::new();

        record_batches_to_labels_name(batches, &mut labels).unwrap();

        assert!(labels.is_empty());

        let histogram = NativeHistogram {
            schema: 0,
            zero_threshold: 0.001,
            sum: 1.0,
            reset_hint: CounterResetHint::Unknown,
            start_timestamp: None,
            custom_values: vec![],
            positive_spans: vec![],
            negative_spans: vec![],
            count: 1.0,
            zero_count: 1.0,
            positive_buckets: vec![],
            negative_buckets: vec![],
        };
        let histogram_array = build_histogram_array(&[Some(histogram)]);
        let histogram_array = histogram_array
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .unwrap()
            .clone();
        let ConcreteDataType::Struct(histogram_type) = native_histogram_value_type().clone() else {
            unreachable!("native histogram type must be a struct")
        };
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(StringVector::from(vec![Some("localhost")])) as _,
                Arc::new(StructVector::try_new(histogram_type, histogram_array).unwrap()) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();

        record_batches_to_labels_name(batches, &mut labels).unwrap();

        assert_eq!(
            labels,
            HashSet::from(["host".to_string(), greptime_native_histogram().to_string(),])
        );
    }

    #[test]
    fn test_record_batches_to_series_omits_null_tags() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("job", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("az", ConcreteDataType::string_datatype(), true),
        ]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(StringVector::from(vec![Some("late"), None])) as _,
                Arc::new(StringVector::from(vec![None::<&str>, None])) as _,
            ],
        )
        .unwrap();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();
        let tag_columns = HashSet::from(["job".to_string(), "az".to_string()]);
        let mut series = Vec::new();

        record_batches_to_series(batches, &mut series, "series_api", &tag_columns).unwrap();

        assert_eq!(
            series,
            vec![
                (
                    "series_api".to_string(),
                    BTreeMap::from([("job".to_string(), "late".to_string())]),
                ),
                ("series_api".to_string(), BTreeMap::new()),
            ]
        );
    }
}
