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

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use auth::PermissionTableTargets;
use catalog::CatalogManagerRef;
use common_query::Output;
use common_recordbatch::RecordBatch;
use promql_parser::label::{MatchOp, Matcher};
use promql_parser::parser::Expr as PromqlExpr;
use query::parser::{PromQuery, QueryLanguageParser, QueryStatement};
use session::context::QueryContextRef;
use snafu::ResultExt;

use crate::error::{InvalidQuerySnafu, ParsePromQLSnafu, Result};

pub const PROMETHEUS_API_VERSION: &str = "v1";

const PROMQL_SCHEMA_MATCHERS: [&str; 2] = ["__database__", "__schema__"];

/// Whether `name` selects a schema in ordinary PromQL.
pub fn is_promql_schema_matcher(name: &str) -> bool {
    PROMQL_SCHEMA_MATCHERS.contains(&name)
}

pub type PrometheusHandlerRef = Arc<dyn PrometheusHandler + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataPurpose {
    Labels,
    LabelValues(String),
    Series,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetadataSelector {
    pub schema: String,
    pub name_matchers: Vec<Matcher>,
    pub matchers: Vec<Matcher>,
    pub exact_metric: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataQueryTime {
    pub start: Option<SystemTime>,
    pub end: Option<SystemTime>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct MetadataQueryResult {
    pub values: Vec<String>,
    pub series: Vec<(String, BTreeMap<String, String>)>,
}

pub fn metric_name_matches(table_name: &str, matchers: &[Matcher]) -> bool {
    matchers.iter().all(|matcher| match &matcher.op {
        MatchOp::Equal => table_name == matcher.value,
        MatchOp::NotEqual => table_name != matcher.value,
        MatchOp::Re(re) => re.is_match(table_name),
        MatchOp::NotRe(re) => !re.is_match(table_name),
    })
}

/// The request-private destination of a Prometheus range query's batches.
///
/// The HTTP response layer owns the per-series accumulator and hands one of these
/// to the handler. The sink contract is:
///
/// - When the rollup cache admits the request and there is a nonempty rest to
///   read, including a cold fill with no cached prefix, the handler merges the
///   cached prefix (if any) while the tail runs and each verified tail batch as
///   it arrives.
/// - The caller emits the sink buffer only when the handler returns
///   [`PrometheusRangeResult::Sinked`]. If a PromQL interceptor is installed, the
///   cache is off, or the request bypasses the cached path, the handler returns
///   [`PrometheusRangeResult::Output`] instead: the caller converts that ordinary
///   result and emits no partial sink buffer.
/// - If a request falls back to its original plan after merging into the sink,
///   the handler calls [`Self::discard`] first, so nothing merged into the sink is
///   emitted.
pub trait PrometheusRangeBatchSink: Send + Sync {
    /// Merges one batch into the request's response buffer.
    fn merge_batch(&self, batch: RecordBatch) -> Result<()>;

    /// Frees every batch merged so far before the request falls back to its own plan.
    fn discard(&self) {}
}

pub type PrometheusRangeBatchSinkRef = Arc<dyn PrometheusRangeBatchSink>;

/// What a handler did with a range query that was offered a sink, under the
/// [`PrometheusRangeBatchSink`] contract.
pub enum PrometheusRangeResult {
    /// The caller emits the finished sink buffer.
    Sinked,
    /// The caller emits this ordinary result instead of the sink buffer.
    Output(Output),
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
/// Only `__database__` and `__schema__` select a schema, as in the PromQL
/// planner; the last equality matcher selects the schema.
pub fn resolve_schema_from_matchers(matchers: &[Matcher]) -> Result<Option<String>> {
    let mut schema = None;
    for matcher in matchers
        .iter()
        .filter(|matcher| is_promql_schema_matcher(&matcher.name))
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

    /// Executes a parsed range query, reporting batches to `sink` under the
    /// [`PrometheusRangeBatchSink`] contract.
    ///
    /// The default implementation runs [`Self::do_query_parsed`] and returns its
    /// output, so only a caller that supplies a sink opts the handler in and every
    /// other consumer keeps its ordinary path.
    async fn do_range_query_with_sink(
        &self,
        query: ParsedPromQuery,
        query_ctx: QueryContextRef,
        _sink: PrometheusRangeBatchSinkRef,
    ) -> Result<PrometheusRangeResult> {
        let output = self.do_query_parsed(query, query_ctx).await?;
        Ok(PrometheusRangeResult::Output(output))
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

    /// Whether the effective native PromQL route is enabled for `query_ctx`.
    fn native_promql_enabled(&self, _query_ctx: &QueryContextRef) -> Result<bool> {
        Ok(false)
    }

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

    async fn query_label_values(
        &self,
        metric: String,
        label_name: String,
        matchers: Vec<Matcher>,
        start: SystemTime,
        end: SystemTime,
        ctx: &QueryContextRef,
    ) -> Result<Vec<String>>;

    fn catalog_manager(&self) -> CatalogManagerRef;
}

#[cfg(test)]
mod tests {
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
}
