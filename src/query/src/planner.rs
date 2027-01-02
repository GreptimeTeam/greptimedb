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

use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::str::FromStr;
use std::sync::Arc;

use arrow_schema::DataType;
use async_trait::async_trait;
use catalog_api::table_source::DfTableSourceProvider;
use common_error::ext::BoxedError;
use common_query::promql_annotations::promql_annotation_collector;
use common_telemetry::tracing;
use datafusion::common::{DFSchema, plan_err};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::SessionState;
use datafusion::sql::planner::PlannerContext;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{ScalarValue, ToDFSchema};
use datafusion_expr::expr::{Exists, InSubquery};
use datafusion_expr::{
    Analyze, Explain, ExplainFormat, Expr as DfExpr, LogicalPlan, LogicalPlanBuilder, PlanType,
    ToStringifiedPlan, col, ident,
};
use datafusion_sql::parser::Statement as DfStatement;
use datafusion_sql::planner::{IdentNormalizer, ParserOptions, SqlToRel};
use log_query::LogQuery;
use promql_parser::parser::EvalStmt;
use session::context::QueryContextRef;
use snafu::{ResultExt, ensure};
use sql::CteContent;
use sql::ast::Expr as SqlExpr;
use sql::statements::explain::ExplainStatement;
use sql::statements::query::Query;
use sql::statements::statement::Statement;
use sql::statements::tql::Tql;
use sqlparser::ast::{
    AccessExpr, ObjectName, ObjectNamePart, Value, VisitMut, VisitorMut, visit_expressions_mut,
};

use crate::error::{
    CteColumnSchemaMismatchSnafu, NativeColumnsNotPublishableSnafu, PlanSqlSnafu, QueryPlanSnafu,
    Result, SqlSnafu, UnimplementedSnafu,
};
use crate::log_query::planner::LogQueryPlanner;
use crate::optimizer::count_wildcard::CountWildcardToTimeIndexRule;
use crate::optimizer::expr_depth;
use crate::options::{NativePromqlExtension, ScheduledTimeExtension};
use crate::parser::{DEFAULT_LOOKBACK_STRING, PromQuery, QueryLanguageParser, QueryStatement};
use crate::promql::planner::PromPlanner;
use crate::query_engine::{DefaultPlanDecoder, QueryEngineState};
use crate::range_select::plan_rewrite::RangePlanRewriter;
use crate::{DfContextProviderAdapter, QueryEngineContext};

#[async_trait]
pub trait LogicalPlanner: Send + Sync {
    async fn plan(&self, stmt: &QueryStatement, query_ctx: QueryContextRef) -> Result<LogicalPlan>;

    /// Plans a flow's statement: its output columns are written to the sink rather than returned to
    /// a client. A PromQL statement may still run on the native route, but publishes the existing
    /// planner's column names and order on either route, as a TQL CTE does - and, unlike a CTE,
    /// publishes a count as the native `Float64` its `DOUBLE` sink column holds. A selector that
    /// names no metric has no existing columns and publishes the native route's own.
    async fn plan_relation(
        &self,
        stmt: &QueryStatement,
        query_ctx: QueryContextRef,
    ) -> Result<LogicalPlan>;

    async fn plan_logs_query(
        &self,
        query: LogQuery,
        query_ctx: QueryContextRef,
    ) -> Result<LogicalPlan>;

    fn optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan>;

    fn as_any(&self) -> &dyn Any;
}

/// Whether `plan` runs on the native fused-series route.
fn contains_native_fused(plan: &LogicalPlan) -> bool {
    if let LogicalPlan::Extension(extension) = plan
        && extension
            .node
            .as_any()
            .is::<promql::extension_plan::FusedSeries>()
    {
        return true;
    }
    plan.inputs()
        .iter()
        .any(|input| contains_native_fused(input))
}

/// Whether `expr` holds a selector that names no metric and is answered by discovering metric
/// tables. The label selector of `info` names no metric either, but it stands for the info table
/// rather than a discovery.
fn discovers_any_metric(expr: &promql_parser::parser::Expr) -> bool {
    use promql_parser::parser::Expr as PromExpr;

    #[derive(Default)]
    struct Visitor {
        discovers: bool,
        /// Addresses of `info` label selectors, compared only.
        info_label_selectors: Vec<usize>,
    }

    impl promql_parser::util::ExprVisitor for Visitor {
        type Error = std::convert::Infallible;

        fn pre_visit(&mut self, expr: &PromExpr) -> std::result::Result<bool, Self::Error> {
            match expr {
                PromExpr::Call(call) if call.func.name == "info" => {
                    if let Some(PromExpr::VectorSelector(labels)) =
                        call.args.args.get(1).map(|labels| labels.as_ref())
                    {
                        self.info_label_selectors
                            .push(std::ptr::from_ref(labels) as usize);
                    }
                }
                PromExpr::VectorSelector(selector)
                    if !self
                        .info_label_selectors
                        .contains(&(std::ptr::from_ref(selector) as usize)) =>
                {
                    self.discovers |= crate::promql::planner::discovers_metric_name(selector);
                }
                PromExpr::MatrixSelector(selector) => {
                    self.discovers |= crate::promql::planner::discovers_metric_name(&selector.vs);
                }
                _ => {}
            }
            Ok(!self.discovers)
        }
    }

    let mut visitor = Visitor::default();
    let _ = promql_parser::util::walk_expr(&mut visitor, expr);
    visitor.discovers
}

/// Whether `schema` is a series frame's declaration, which describes the columns below it.
fn publishes_series_frame(schema: &DFSchema) -> bool {
    schema
        .metadata()
        .keys()
        .any(|key| key.starts_with("greptime.series."))
}

/// SQL sees a CTE's exact schema. Flow sinks use the same column names and order, but
/// discard schema-level metadata and store nullable labels and DOUBLE values.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RelationReader {
    Cte,
    Flow,
}

fn publishes_flow_value(published: &DataType, wanted: &DataType, reader: RelationReader) -> bool {
    reader == RelationReader::Flow
        && published == &DataType::Float64
        && matches!(
            wanted,
            DataType::Int32 | DataType::Int64 | DataType::Float64
        )
}

/// Qualifiers are not compared: a CTE's plan is read through the alias the CTE registers, which
/// names every column after the CTE on both routes.
fn publishes_columns(published: &DFSchema, wanted: &DFSchema, reader: RelationReader) -> bool {
    published.fields().len() == wanted.fields().len()
        && (reader == RelationReader::Flow || published.metadata() == wanted.metadata())
        && published
            .iter()
            .zip(wanted.iter())
            .all(|((_, published), (_, wanted))| {
                let nullable_label = reader == RelationReader::Flow
                    && unwrap_dictionary(wanted.data_type()) == &DataType::Utf8;
                let same_type = published.data_type() == wanted.data_type()
                    && (nullable_label || published.is_nullable() == wanted.is_nullable());
                published.name() == wanted.name()
                    && published.metadata() == wanted.metadata()
                    && (same_type
                        || publishes_flow_value(published.data_type(), wanted.data_type(), reader))
            })
}

/// The type a column names once its dictionary encoding is taken off.
///
/// A label column is dictionary-encoded in the existing planner's plan and plain text in the fused
/// plan's. That is the one difference between the two answers for the same column that an
/// expression can carry: a cast reproduces the encoding, and the values stay the same strings.
fn unwrap_dictionary(data_type: &DataType) -> &DataType {
    let mut data_type = data_type;
    while let DataType::Dictionary(_, inner) = data_type {
        data_type = inner.as_ref();
    }
    data_type
}

/// The native plan, wrapped in the projection that publishes `legacy`'s columns over it.
///
/// A hybrid CTE registers the plan as a table the outer SQL query reads, so the columns this plan
/// publishes *are* the CTE's columns: their names, their order, their types, their nullability and
/// the metadata they carry are what the statement's SQL sees, and a column list the CTE declares is
/// applied to them by position. The two routes do not agree on that schema - the fused node takes
/// its names from the compiled tree and publishes the time index first, while the existing planner
/// names each value column after the expression it planned and publishes the labels first - so a CTE
/// answered natively would make one statement mean different things depending on which route planned
/// it. This wraps the native plan in the projection that publishes the existing planner's answer for
/// the same statement instead.
///
/// The per-row metric-name column a native rows answer declares is not published: the existing
/// planner never publishes one, so a column list the CTE declares (`tql (ts, val)`) and every
/// column the outer query reads stay the same on both routes. The name column serves the Prometheus
/// HTTP response, which reads the plan's own output rather than a CTE.
///
/// The projection is made of expressions - an alias per column, and a cast where the two routes carry
/// the same values in different Arrow types - because that is what survives analysis: the analyzer
/// rebuilds a projection's schema from its expressions, so anything the projection declared but its
/// expressions did not carry would be gone by the time the CTE's columns are read.
///
/// Columns are paired by the role they play in a rows answer rather than by type alone, because a
/// series usually carries several labels of the same type:
/// - the time index is the one column each plan marks as such, and is renamed if the routes name it
///   differently;
/// - a label is the native column of the same name, cast where only the dictionary encoding
///   differs. Every native label has to be published, or the existing plan answers rows without a
///   label the native answer keeps;
/// - the value columns are what is left on each side, paired in order, of the same type.
///
/// `None` says the plans admit no such pairing - the value columns differ in number or in type, a
/// label of one plan is missing from the other, or the result does not publish exactly the existing
/// columns - and the caller then refuses the statement rather than publish a column it cannot fill
/// faithfully.
fn publish_legacy_schema(
    native: LogicalPlan,
    legacy: &LogicalPlan,
    reader: RelationReader,
) -> Option<LogicalPlan> {
    let native_schema = native.schema().clone();
    let legacy_schema = legacy.schema();

    // A frame's declaration is schema metadata describing the columns under it, and a projection
    // that renames and reorders them cannot keep it. A statement that publishes one keeps the
    // existing plan.
    if publishes_series_frame(native_schema.as_ref()) {
        return None;
    }
    if publishes_columns(native_schema.as_ref(), legacy_schema.as_ref(), reader) {
        return Some(native);
    }
    // A statement that reads no data publishes two columns the routes mark and name differently;
    // that one shape is published here, and nothing wider.
    if let Some(published) = publish_empty_time_columns(&native, legacy) {
        return publishes_columns(published.schema().as_ref(), legacy_schema.as_ref(), reader)
            .then_some(published);
    }

    let is_time_index = |field: &arrow_schema::Field| {
        field
            .metadata()
            .contains_key(datatypes::schema::TIME_INDEX_KEY)
    };
    let native_fields = native_schema
        .iter()
        .map(|(qualifier, field)| (qualifier.cloned(), field))
        .collect::<Vec<_>>();
    let mut native_time = None;
    let mut native_tags = Vec::new();
    let mut native_values = Vec::new();
    // The native rows layout publishes every label as `Utf8` and every value as a float or a
    // histogram (`segment::fused_output_schema`), so the type alone tells the two apart.
    for (index, (_, field)) in native_fields.iter().enumerate() {
        if is_time_index(field) {
            if native_time.replace(index).is_some() {
                return None;
            }
        } else if datatypes::schema::is_metric_name_field(field) {
            // The per-row name serves the Prometheus response; the existing planner publishes none.
        } else if field.data_type() == &DataType::Utf8 {
            native_tags.push(index);
        } else {
            native_values.push(index);
        }
    }
    let native_time = native_time?;

    let mut source = vec![None; legacy_schema.fields().len()];
    let mut legacy_values = Vec::new();
    let mut paired_tags = 0;
    let mut legacy_time = false;
    for (legacy_index, (_, legacy_field)) in legacy_schema.iter().enumerate() {
        if is_time_index(legacy_field) {
            if legacy_time {
                return None;
            }
            legacy_time = true;
            source[legacy_index] = Some(native_time);
        } else if let Some(&native_index) = native_tags
            .iter()
            .find(|&&index| native_fields[index].1.name() == legacy_field.name())
        {
            paired_tags += 1;
            source[legacy_index] = Some(native_index);
        } else {
            legacy_values.push(legacy_index);
        }
    }
    if !legacy_time
        || paired_tags != native_tags.len()
        || legacy_values.len() != native_values.len()
    {
        return None;
    }
    for (legacy_index, native_index) in legacy_values.into_iter().zip(native_values) {
        source[legacy_index] = Some(native_index);
    }

    let mut exprs = Vec::with_capacity(source.len());
    for ((_, legacy_field), native_index) in legacy_schema.iter().zip(source) {
        let (native_qualifier, native_field) = &native_fields[native_index?];
        let same_value_type = unwrap_dictionary(native_field.data_type())
            == unwrap_dictionary(legacy_field.data_type());
        let flow_value =
            publishes_flow_value(native_field.data_type(), legacy_field.data_type(), reader);
        if !same_value_type && !flow_value {
            return None;
        }
        let column = DfExpr::Column(datafusion_common::Column::new(
            native_qualifier.clone(),
            native_field.name().clone(),
        ));
        let value = if native_field.data_type() == legacy_field.data_type() || flow_value {
            column
        } else {
            // A cast only adds or removes the dictionary encoding, so the values stay the same
            // strings.
            DfExpr::Cast(datafusion_expr::Cast::new(
                Box::new(column),
                legacy_field.data_type().clone(),
            ))
        };
        exprs.push(value.alias(legacy_field.name().clone()));
    }
    let plan = LogicalPlanBuilder::from(native)
        .project(exprs)
        .ok()?
        .build()
        .ok()?;
    // The published columns are the ones this set out to publish, or the native plan is not used at
    // all: what a CTE exposes may not change for a reason this did not predict.
    publishes_columns(plan.schema().as_ref(), legacy_schema.as_ref(), reader).then_some(plan)
}

/// Whether `native` and `legacy` are the two columns a no-input `time()` answer publishes: a
/// millisecond grid column marked as the time index beside one float, and the same column unmarked
/// beside one float.
///
/// The marking is what tells the two apart, and nothing else here is a time column: a plan that
/// marks its `time` on both sides is already paired by role, and one that marks neither has no grid
/// to publish.
fn is_empty_time_pair(native: &DFSchema, legacy: &DFSchema) -> bool {
    let (native_fields, legacy_fields) = (native.fields(), legacy.fields());
    if native_fields.len() != 2 || legacy_fields.len() != 2 {
        return false;
    }
    let millis = DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None);
    let marks_time_index = |field: &Arc<arrow_schema::Field>| {
        field
            .metadata()
            .contains_key(datatypes::schema::TIME_INDEX_KEY)
    };
    marks_time_index(&native_fields[0])
        && !marks_time_index(&legacy_fields[0])
        && native_fields[0].data_type() == &millis
        && legacy_fields[0].data_type() == &millis
        && !native_fields[0].is_nullable()
        && !legacy_fields[0].is_nullable()
        && native_fields[1].data_type() == &DataType::Float64
        && legacy_fields[1].data_type() == &DataType::Float64
}

/// The native plan, wrapped in the projection that publishes a no-input `time()` answer's columns.
///
/// A statement that reads no data is one node without a scan: the native node marks its `time` as
/// the time index and names its value after the expression, while `EmptyMetric` publishes an
/// unmarked millisecond `time` and the expression it planned. Both carry the same two values -
/// `time` in milliseconds there, and `time()` as that count over a thousand in the kernel - so this
/// maps those columns by role. It maps that one shape and no other: the native plan must be the
/// no-input `EvalTime` node, and [`is_empty_time_pair`] must hold for the two schemas.
fn publish_empty_time_columns(native: &LogicalPlan, legacy: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Extension(extension) = native else {
        return None;
    };
    let fused = extension
        .node
        .as_any()
        .downcast_ref::<promql::extension_plan::FusedSeries>()?;
    if !native.inputs().is_empty()
        || !matches!(
            fused.tree().root().expr,
            promql::native::plan::NativeExpr::EvalTime { date: None }
        )
    {
        return None;
    }
    let native_schema = native.schema();
    let legacy_schema = legacy.schema();
    if !is_empty_time_pair(native_schema.as_ref(), legacy_schema.as_ref()) {
        return None;
    }
    let (native_fields, legacy_fields) = (native_schema.fields(), legacy_schema.fields());
    let columns = vec![
        col(native_fields[0].name().clone()).alias(legacy_fields[0].name().clone()),
        col(native_fields[1].name().clone()).alias(legacy_fields[1].name().clone()),
    ];
    // The published schema is the existing one, byte for byte: its columns and the schema metadata
    // the empty node carries none of.
    let published = Arc::new(
        DFSchema::new_with_metadata(
            legacy_schema
                .iter()
                .map(|(qualifier, field)| (qualifier.cloned(), Arc::clone(field)))
                .collect(),
            legacy_schema.metadata().clone(),
        )
        .ok()?,
    );
    Some(LogicalPlan::Projection(
        datafusion_expr::Projection::try_new_with_schema(
            columns,
            Arc::new(native.clone()),
            published,
        )
        .ok()?,
    ))
}

/// The output name of a fused segment. A frame has no name column, but its series can
/// still carry different names into a later grouping.
#[derive(PartialEq, Eq)]
enum FlowName {
    Absent,
    Fixed(Arc<str>),
    UnknownConstant,
    Varying,
}

/// A final union matching without the name suppresses right rows with identical ordinary
/// labels. A later grouping can remove those distinguishing labels, so in that case all
/// operands must agree on one name (or all lack a name).
fn flow_union_name(
    node: &promql::native::plan::NativeNode,
    classify: &impl Fn(&promql::native::plan::NativeNode) -> FlowName,
    match_without_name: bool,
) -> FlowName {
    use promql::native::plan::{BoundVectorOp, NativeExpr, NativeType};
    use promql::vector_match::{MatchingLabels, SetOp};
    use promql_parser::label::METRIC_NAME;

    // Ordering and selecting a subset preserve the input's label sets.
    if let NativeExpr::ParameterizedTopK { input, .. }
    | NativeExpr::Vector {
        input,
        op:
            BoundVectorOp::Sort(_)
            | BoundVectorOp::TopK { .. }
            | BoundVectorOp::LimitK { .. }
            | BoundVectorOp::LimitRatio { .. },
    } = &node.expr
    {
        return flow_union_name(input, classify, match_without_name);
    }
    // A non-bool scalar comparison only filters the vector's samples.
    if let NativeExpr::Binary {
        left,
        right,
        matching,
    } = &node.expr
        && matching.op.is_comparison()
        && !matching.return_bool
    {
        match (&left.output, &right.output) {
            (NativeType::Scalar(_), NativeType::Samples(_)) => {
                return flow_union_name(right, classify, match_without_name);
            }
            (NativeType::Samples(_), NativeType::Scalar(_)) => {
                return flow_union_name(left, classify, match_without_name);
            }
            _ => {}
        }
    }
    let NativeExpr::Set { left, right, op } = &node.expr else {
        return classify(node);
    };
    if op.op != SetOp::Or {
        return classify(node);
    }
    let left = flow_union_name(left, classify, match_without_name);
    let right = flow_union_name(right, classify, match_without_name);
    if left == right && matches!(left, FlowName::Absent | FlowName::Fixed(_)) {
        return left;
    }
    if match_without_name
        && !matches!(&op.labels, MatchingLabels::On(names) if names.iter().any(|name| name.as_ref() == METRIC_NAME))
        && left != FlowName::Varying
        && right != FlowName::Varying
    {
        return FlowName::UnknownConstant;
    }
    FlowName::Varying
}

fn flow_name(plan: &LogicalPlan, binding: Option<&Arc<str>>) -> FlowName {
    use promql::extension_plan::{FusedOutputFormat, FusedSeries, RawSeriesSource};
    use promql::native::plan::{
        BoundVectorOp, NativeExpr, NativeNode, fused_output_tags, single_metric_name,
    };
    use promql_parser::label::METRIC_NAME;

    let extension = match plan {
        LogicalPlan::TableScan(_) => {
            return binding
                .cloned()
                .map_or(FlowName::UnknownConstant, FlowName::Fixed);
        }
        LogicalPlan::Extension(ext) => Some(ext.node.as_any()),
        _ => None,
    };
    if let Some(source) = extension.and_then(|ext| ext.downcast_ref::<RawSeriesSource>()) {
        return FlowName::Fixed(Arc::from(source.metric_name()));
    }
    let Some(fused) = extension.and_then(|ext| ext.downcast_ref::<FusedSeries>()) else {
        return match plan.inputs().as_slice() {
            [input] => flow_name(input, binding),
            _ => FlowName::Varying,
        };
    };
    let sources = fused
        .children()
        .iter()
        .map(|child| flow_name(child, fused.binding().metric_name.as_ref()))
        .collect::<Vec<_>>();
    let metrics = sources
        .iter()
        .map(|name| match name {
            FlowName::Fixed(metric) => Some(metric.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    let tags = |include: fn(&FlowName) -> bool| {
        sources
            .iter()
            .map(|name| {
                if include(name) {
                    vec![METRIC_NAME.to_string()]
                } else {
                    vec![]
                }
            })
            .collect::<Vec<_>>()
    };
    let named = tags(|name| *name != FlowName::Absent);
    let varying = tags(|name| *name == FlowName::Varying);
    let carries_name = |node: &NativeNode, tags: &[Vec<String>]| {
        fused_output_tags(node, tags).is_none_or(|tags| tags.iter().any(|tag| tag == METRIC_NAME))
    };
    let classify = |node: &NativeNode| {
        if let Some(metric) = single_metric_name(node, &metrics) {
            FlowName::Fixed(metric)
        } else if !carries_name(node, &named) {
            FlowName::Absent
        } else if !carries_name(node, &varying) {
            FlowName::UnknownConstant
        } else {
            FlowName::Varying
        }
    };
    let root = fused.tree().root();
    let name = classify(root);
    if name != FlowName::Varying {
        return name;
    }
    // `or` always declares a name, even for two unnamed results or two selectors of one
    // metric. Check the operands recursively, not the scans: `m or sum(m)` mixes named and
    // unnamed rows, and `(m or n) or o` nests one union in another.
    let plain = fused.format() == FusedOutputFormat::PlainRows;
    match &root.expr {
        NativeExpr::Aggregate { input, .. } => flow_union_name(input, &classify, false),
        // Writing sample values into `__name__` can create many names even from one metric.
        NativeExpr::Vector {
            input,
            op: BoundVectorOp::CountValues { label, .. },
        } if label.as_ref() != METRIC_NAME => flow_union_name(input, &classify, false),
        _ => flow_union_name(root, &classify, plain),
    }
}

pub struct DfLogicalPlanner {
    engine_state: Arc<QueryEngineState>,
    session_state: SessionState,
}

impl DfLogicalPlanner {
    pub fn new(engine_state: Arc<QueryEngineState>) -> Self {
        let session_state = engine_state.session_state();
        Self {
            engine_state,
            session_state,
        }
    }

    /// Derive a [`SessionState`] whose [`ExecutionProps`] includes
    /// `query_execution_start_time` if a scheduled time extension is present
    /// in the query context.
    fn derive_session_state_with_scheduled_time(
        &self,
        query_ctx: QueryContextRef,
    ) -> Result<QueryEngineContext> {
        let extensions = query_ctx.extensions();
        let mut state = match crate::options::parse_scheduled_time_datetime(&extensions)? {
            Some(dt) => {
                let execution_props = self
                    .session_state
                    .execution_props()
                    .clone()
                    .with_query_execution_start_time(dt);
                SessionStateBuilder::new_from_existing(self.session_state.clone())
                    .with_execution_props(execution_props)
                    .build()
            }
            None => self.session_state.clone(),
        };
        let query_ctx = self
            .engine_state
            .apply_query_options(&mut state, query_ctx)?;
        state.config_mut().set_extension(query_ctx.clone());
        state.config_mut().set_extension(self.engine_state.clone());
        state
            .config_mut()
            .options_mut()
            .extensions
            .insert(ScheduledTimeExtension {
                scheduled_time: crate::options::scheduled_time_from_ctx(&query_ctx),
            });
        let config_options = state.config_options().clone();
        let _ = state
            .execution_props_mut()
            .config_options
            .insert(config_options);
        Ok(QueryEngineContext::new(state, query_ctx))
    }

    /// Basically the same with `explain_to_plan` in DataFusion, but adapted to Greptime's
    /// `plan_sql` to support Greptime Statements.
    async fn explain_to_plan(
        &self,
        explain: &ExplainStatement,
        query_ctx: QueryContextRef,
    ) -> Result<LogicalPlan> {
        if matches!(explain.statement.as_ref(), Statement::Explain(_)) {
            return plan_err!("Nested EXPLAINs are not supported").context(PlanSqlSnafu);
        }
        let plan = self
            .plan_sql(&explain.statement, query_ctx.clone(), RelationReader::Cte)
            .await?;
        if matches!(plan, LogicalPlan::Explain(_) | LogicalPlan::Analyze(_)) {
            return plan_err!("Nested EXPLAINs are not supported").context(PlanSqlSnafu);
        }

        let verbose = explain.verbose;
        let analyze = explain.analyze;
        let format = explain.format.map(|f| f.to_string());

        let plan = Arc::new(plan);
        let schema = LogicalPlan::explain_schema();
        let schema = ToDFSchema::to_dfschema_ref(schema)?;

        if !analyze && verbose && format.is_some() {
            return plan_err!("EXPLAIN VERBOSE with FORMAT is not supported").context(PlanSqlSnafu);
        }

        if analyze {
            let analyze_explain_format = match explain.format {
                None | Some(sqlparser::ast::AnalyzeFormat::TEXT) => ExplainFormat::Indent,
                Some(sqlparser::ast::AnalyzeFormat::JSON) => ExplainFormat::PostgresJSON,
                Some(other) => {
                    return plan_err!(
                        "EXPLAIN ANALYZE does not support FORMAT {other}, expected TEXT or JSON"
                    )
                    .context(PlanSqlSnafu);
                }
            };
            if let Some(analyze_format) = explain.format {
                query_ctx.set_explain_format(analyze_format.to_string());
            }
            Ok(LogicalPlan::Analyze(Analyze {
                verbose,
                format: analyze_explain_format,
                input: plan,
                schema,
                analyze_level: None,
                analyze_categories: None,
            }))
        } else {
            let stringified_plans = vec![plan.to_stringified(PlanType::InitialLogicalPlan)];

            let ctx = self.derive_session_state_with_scheduled_time(query_ctx)?;
            let options = ctx.state().config().options();
            let format = format
                .map(|x| ExplainFormat::from_str(&x))
                .transpose()?
                .unwrap_or_else(|| options.explain.format.clone());

            Ok(LogicalPlan::Explain(Explain {
                verbose,
                explain_format: format,
                plan,
                stringified_plans,
                schema,
                logical_optimization_succeeded: false,
                show_statistics: None,
            }))
        }
    }

    /// Hybrid TQL CTEs inherit the enclosing statement's publication rules.
    #[tracing::instrument(skip_all)]
    #[async_recursion::async_recursion]
    async fn plan_sql(
        &self,
        stmt: &Statement,
        query_ctx: QueryContextRef,
        reader: RelationReader,
    ) -> Result<LogicalPlan> {
        let mut planner_context = PlannerContext::new();
        let mut stmt = Cow::Borrowed(stmt);
        let mut is_tql_cte = false;

        // handle explain before normal processing so we can explain Greptime Statements
        if let Statement::Explain(explain) = stmt.as_ref() {
            return self.explain_to_plan(explain, query_ctx).await;
        }

        // Check for hybrid CTEs before normal processing
        if self.has_hybrid_ctes(stmt.as_ref()) {
            let stmt_owned = stmt.into_owned();
            let mut query = match stmt_owned {
                Statement::Query(query) => query.as_ref().clone(),
                _ => unreachable!("has_hybrid_ctes should only return true for Query statements"),
            };
            self.plan_query_with_hybrid_ctes(
                &query,
                query_ctx.clone(),
                &mut planner_context,
                reader,
            )
            .await?;

            // remove the processed TQL CTEs from the query
            query.hybrid_cte = None;
            stmt = Cow::Owned(Statement::Query(Box::new(query)));
            is_tql_cte = true;
        }

        let mut df_stmt = stmt.as_ref().try_into().context(SqlSnafu)?;
        fold_identifiers_for_planning(&mut df_stmt);
        normalize_field_access_after_subscript(
            &mut df_stmt,
            self.session_state
                .config_options()
                .sql_parser
                .enable_ident_normalization,
        );

        // TODO(LFC): Remove this when Datafusion supports **both** the syntax and implementation of "explain with format".
        if let datafusion::sql::parser::Statement::Statement(stmt) = &mut df_stmt
            && matches!(
                stmt.as_ref(),
                datafusion::sql::sqlparser::ast::Statement::Explain { .. }
            )
        {
            UnimplementedSnafu {
                operation: "EXPLAIN with FORMAT using raw datafusion planner",
            }
            .fail()?;
        }

        let engine_context = self.derive_session_state_with_scheduled_time(query_ctx)?;
        let scheduled_state = engine_context.state().clone();
        let query_ctx = engine_context.query_ctx();
        let table_provider = DfTableSourceProvider::new(
            self.engine_state.catalog_manager().clone(),
            self.engine_state.disallow_cross_catalog_query(),
            query_ctx.clone(),
            Arc::new(DefaultPlanDecoder::new(
                scheduled_state.clone(),
                &query_ctx,
            )?),
            scheduled_state
                .config_options()
                .sql_parser
                .enable_ident_normalization,
        );

        let context_provider = DfContextProviderAdapter::try_new(
            self.engine_state.clone(),
            scheduled_state.clone(),
            Some(&df_stmt),
            query_ctx.clone(),
        )
        .await?;

        let config_options = scheduled_state.config().options();
        let parser_options = &config_options.sql_parser;
        let parser_options = ParserOptions {
            map_string_types_to_utf8view: false,
            ..parser_options.into()
        };

        let sql_to_rel = SqlToRel::new_with_options(&context_provider, parser_options);

        // this IF is to handle different version of ASTs
        let result = if is_tql_cte {
            let Statement::Query(query) = stmt.into_owned() else {
                unreachable!("is_tql_cte should only be true for Query statements");
            };
            let mut sqlparser_stmt = sqlparser::ast::Statement::Query(Box::new(query.inner));
            fold_statement_identifiers(&mut sqlparser_stmt);
            sql_to_rel
                .sql_statement_to_plan_with_context(sqlparser_stmt, &mut planner_context)
                .context(PlanSqlSnafu)?
        } else {
            sql_to_rel
                .statement_to_plan(df_stmt)
                .context(PlanSqlSnafu)?
        };

        expr_depth::validate_plan(&result)?;
        common_telemetry::debug!("Logical planner, statement to plan result: {result}");
        let plan = RangePlanRewriter::new(table_provider, query_ctx.clone())
            .rewrite(result)
            .await?;
        let plan = CountWildcardToTimeIndexRule::resolve_count_distinct_wildcard(plan)?;

        // Optimize logical plan by extension rules
        let plan = self
            .engine_state
            .optimize_by_extension_rules(plan, &engine_context)?;
        common_telemetry::debug!("Logical planner, optimize result: {plan}");

        Ok(plan)
    }

    /// Generate a relational expression from a SQL expression
    #[tracing::instrument(skip_all)]
    pub(crate) async fn sql_to_expr(
        &self,
        sql: SqlExpr,
        schema: &DFSchema,
        normalize_ident: bool,
        query_ctx: QueryContextRef,
    ) -> Result<DfExpr> {
        let engine_context = self.derive_session_state_with_scheduled_time(query_ctx)?;
        let query_ctx = engine_context.query_ctx();
        let context_provider = DfContextProviderAdapter::try_new(
            self.engine_state.clone(),
            engine_context.state().clone(),
            None,
            query_ctx,
        )
        .await?;

        let config_options = engine_context.state().config().options();
        let parser_options = &config_options.sql_parser;
        let parser_options: ParserOptions = ParserOptions {
            map_string_types_to_utf8view: false,
            enable_ident_normalization: normalize_ident,
            ..parser_options.into()
        };

        let sql_to_rel = SqlToRel::new_with_options(&context_provider, parser_options);

        Ok(sql_to_rel.sql_to_expr(sql, schema, &mut PlannerContext::new())?)
    }

    /// Plans a PromQL statement, offering it to the native fused-series route when the statement
    /// may take it and the query options it is planned with ask for it.
    ///
    /// `native_route_allowed` states whether the statement may take the route at all: it is off
    /// only when [`Self::plan_pql_relation`] plans the existing plan whose columns it publishes.
    /// Everything else the route depends on is read from the query options snapshot the
    /// statement is planned with, where every option is already resolved as request > session
    /// `SET` > engine default.
    #[tracing::instrument(skip_all)]
    async fn plan_pql(
        &self,
        stmt: &EvalStmt,
        query_ctx: QueryContextRef,
        native_route_allowed: bool,
    ) -> Result<LogicalPlan> {
        let engine_context = self.derive_session_state_with_scheduled_time(query_ctx)?;
        let query_ctx = engine_context.query_ctx();
        let mut scheduled_state = engine_context.state().clone();
        // Whether the statement is offered to the native fused-series compiler. This is the one
        // switch the route reads: it states what the query asks for, and no source of it is derived
        // from the fallback option, which answers a distributed plan that cannot be pushed down.
        let native_promql = scheduled_state
            .config_options()
            .extensions
            .get::<NativePromqlExtension>()
            .is_some_and(|options| options.requested);
        let promql_annotations = query_ctx.remote_query_id().map(promql_annotation_collector);
        if let Some(collector) = &promql_annotations {
            scheduled_state
                .config_mut()
                .options_mut()
                .extensions
                .insert(collector.clone());
        }
        let plan_decoder = Arc::new(DefaultPlanDecoder::new(
            scheduled_state.clone(),
            &query_ctx,
        )?);
        let table_provider = DfTableSourceProvider::new(
            self.engine_state.catalog_manager().clone(),
            self.engine_state.disallow_cross_catalog_query(),
            query_ctx.clone(),
            plan_decoder,
            scheduled_state
                .config_options()
                .sql_parser
                .enable_ident_normalization,
        );
        let native_requested = native_route_allowed && native_promql;
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            table_provider,
            stmt,
            &self.engine_state,
            promql_annotations,
            native_requested,
        )
        .await
        .map_err(BoxedError::new)
        .context(QueryPlanSnafu)?;

        let context = QueryEngineContext::new(scheduled_state, query_ctx);
        Ok(self
            .engine_state
            .optimize_by_extension_rules(plan, &context)?)
    }

    #[tracing::instrument(skip_all)]
    fn optimize_logical_plan(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        Ok(self.engine_state.optimize_logical_plan(plan)?)
    }

    /// Check if a statement contains hybrid CTEs (mix of SQL and TQL)
    fn has_hybrid_ctes(&self, stmt: &Statement) -> bool {
        if let Statement::Query(query) = stmt {
            query
                .hybrid_cte
                .as_ref()
                .map(|hybrid_cte| !hybrid_cte.cte_tables.is_empty())
                .unwrap_or(false)
        } else {
            false
        }
    }

    /// Plan a query with hybrid CTEs using DataFusion's native PlannerContext, each TQL CTE
    /// published for `reader`.
    async fn plan_query_with_hybrid_ctes(
        &self,
        query: &Query,
        query_ctx: QueryContextRef,
        planner_context: &mut PlannerContext,
        reader: RelationReader,
    ) -> Result<()> {
        let hybrid_cte = query.hybrid_cte.as_ref().unwrap();
        let ident_normalizer = IdentNormalizer::new(
            self.derive_session_state_with_scheduled_time(query_ctx.clone())?
                .state()
                .config_options()
                .sql_parser
                .enable_ident_normalization,
        );

        for cte in &hybrid_cte.cte_tables {
            match &cte.content {
                CteContent::Tql(tql) => {
                    // Plan TQL and register in PlannerContext
                    let mut logical_plan = self
                        .tql_to_logical_plan(tql, query_ctx.clone(), reader)
                        .await?;
                    if !cte.columns.is_empty() {
                        let schema = logical_plan.schema();
                        let schema_fields = schema.fields().to_vec();
                        ensure!(
                            schema_fields.len() == cte.columns.len(),
                            CteColumnSchemaMismatchSnafu {
                                cte_name: cte.name.value.clone(),
                                original: schema_fields
                                    .iter()
                                    .map(|field| field.name().clone())
                                    .collect::<Vec<_>>(),
                                expected: cte
                                    .columns
                                    .iter()
                                    .map(|column| column.to_string())
                                    .collect::<Vec<_>>(),
                            }
                        );
                        let aliases =
                            cte.columns
                                .iter()
                                .zip(schema_fields.iter())
                                .map(|(column, field)| {
                                    let name = column
                                        .0
                                        .iter()
                                        .filter_map(|part| part.as_ident())
                                        .map(|ident| ident_normalizer.normalize(ident.clone()))
                                        .collect::<Vec<_>>()
                                        .join(".");
                                    ident(field.name()).alias(name)
                                });
                        logical_plan = LogicalPlanBuilder::from(logical_plan)
                            .project(aliases)
                            .context(PlanSqlSnafu)?
                            .build()
                            .context(PlanSqlSnafu)?;
                    }

                    // Wrap in SubqueryAlias to ensure proper table qualification for CTE
                    logical_plan = LogicalPlan::SubqueryAlias(
                        datafusion_expr::SubqueryAlias::try_new(
                            Arc::new(logical_plan),
                            cte.name.value.clone(),
                        )
                        .context(PlanSqlSnafu)?,
                    );

                    planner_context.insert_cte(&cte.name.value, logical_plan);
                }
                CteContent::Sql(_) => {
                    // SQL CTEs should have been moved to the main query's WITH clause
                    // during parsing, so we shouldn't encounter them here
                    unreachable!("SQL CTEs should not be in hybrid_cte.cte_tables");
                }
            }
        }

        Ok(())
    }

    /// Plans a PromQL statement whose output is read by SQL: a hybrid CTE or a flow's sink rows.
    ///
    /// A flow's sink is a table, so the columns it publishes are also its rows' identity: a
    /// statement whose answer tells rows apart by the metric name is refused there, since the sink
    /// stores no such column; see [`flow_name`].
    async fn plan_pql_relation(
        &self,
        eval: &EvalStmt,
        query_ctx: QueryContextRef,
        reader: RelationReader,
    ) -> Result<LogicalPlan> {
        let plan = self.plan_pql(eval, query_ctx.clone(), true).await?;
        if !contains_native_fused(&plan) {
            // The route was not taken - it is off for this query - so this is the existing plan,
            // which already publishes the existing columns.
            return Ok(plan);
        }
        // The existing planner refuses a selector that names no metric, so the native answer's own
        // columns are the relation's. A series frame is not a table SQL reads, so it still goes to
        // the existing planner, which refuses it.
        if discovers_any_metric(&eval.expr) && !publishes_series_frame(plan.schema()) {
            return Ok(plan);
        }
        // A TQL alias can already have projected away the name column. Check the underlying
        // series before publishing either the native or the existing planner's columns.
        if reader == RelationReader::Flow && flow_name(&plan, None) == FlowName::Varying {
            return crate::error::FlowMetricNameRequiredSnafu.fail();
        }
        // The relation's columns are read elsewhere, and this route names and orders its output its
        // own way, so its own schema cannot stand in for the existing planner's: plan the statement
        // for that schema and publish it over the native answer. A statement whose columns that
        // projection cannot fill faithfully is refused: publishing the existing plan instead would
        // answer a statement this route was asked to plan.
        let existing = self.plan_pql(eval, query_ctx, false).await?;
        let native: Vec<String> = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        let expected: Vec<String> = existing
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        publish_legacy_schema(plan, &existing, reader)
            .ok_or_else(|| NativeColumnsNotPublishableSnafu { native, expected }.build())
    }

    /// Convert TQL to LogicalPlan directly, publishing the columns `reader` reads.
    async fn tql_to_logical_plan(
        &self,
        tql: &Tql,
        query_ctx: QueryContextRef,
        reader: RelationReader,
    ) -> Result<LogicalPlan> {
        match tql {
            Tql::Eval(eval) => {
                // Convert TqlEval to PromQuery then to QueryStatement::Promql
                let prom_query = PromQuery {
                    query: eval.query.clone(),
                    start: eval.start.clone(),
                    end: eval.end.clone(),
                    step: eval.step.clone(),
                    lookback: eval
                        .lookback
                        .clone()
                        .unwrap_or_else(|| DEFAULT_LOOKBACK_STRING.to_string()),
                    alias: eval.alias.clone(),
                };
                let stmt = QueryLanguageParser::parse_promql(&prom_query, &query_ctx)?;
                // A hybrid CTE registers this plan as a table the outer SQL query reads, so the
                // `FusedSeries` node sits under a SQL alias and projection instead of at the plan
                // root. Neither decides where a fused subtree runs: placement asks whether the
                // node's own contract allows a region to run it, and the column requirements a
                // node above makes are enforced by their lineage rather than by the shape of the
                // subtree they travel through, so an alias or projection over the CTE does not
                // block a multi-input fused subtree. The route is therefore offered here like it
                // is for a top-level statement.
                let QueryStatement::Promql(eval, _alias) = &stmt else {
                    unreachable!("a TQL eval parses to a PromQL statement");
                };
                self.plan_pql_relation(eval, query_ctx, reader).await
            }
            Tql::Explain(_) => UnimplementedSnafu {
                operation: "TQL EXPLAIN in CTEs",
            }
            .fail(),
            Tql::Analyze(_) => UnimplementedSnafu {
                operation: "TQL ANALYZE in CTEs",
            }
            .fail(),
        }
    }

    /// Extracts cast types for all placeholders in a logical plan.
    /// Returns a map where each placeholder ID is mapped to:
    /// - Some(DataType) if the placeholder is cast to a specific type
    /// - None if the placeholder exists but has no cast
    ///
    /// Example: `$1::TEXT` returns `{"$1": Some(DataType::Utf8)}`
    ///
    /// This function walks through all expressions in the logical plan,
    /// including subqueries, to identify placeholders and their cast types.
    fn extract_placeholder_cast_types(
        plan: &LogicalPlan,
    ) -> Result<HashMap<String, Option<DataType>>> {
        let mut placeholder_types = HashMap::new();

        Self::extract_from_plan(plan, &mut placeholder_types)?;

        Ok(placeholder_types)
    }

    fn extract_from_plan(
        plan: &LogicalPlan,
        placeholder_types: &mut HashMap<String, Option<DataType>>,
    ) -> Result<()> {
        plan.apply(|node| {
            for expr in node.expressions() {
                let _ = expr.apply(|e| {
                    // Handle casted placeholders
                    if let DfExpr::Cast(cast) = e
                        && let DfExpr::Placeholder(ph) = &*cast.expr
                    {
                        placeholder_types
                            .insert(ph.id.clone(), Some(cast.field.data_type().clone()));
                    }

                    // Handle arrow_cast(Placeholder, 'type_string') generated by SQL rewriter
                    if let DfExpr::ScalarFunction(scalar_func) = e
                        && scalar_func.name() == "arrow_cast"
                        && scalar_func.args.len() == 2
                        && let DfExpr::Placeholder(ph) = &scalar_func.args[0]
                        && let DfExpr::Literal(ScalarValue::Utf8(Some(type_str)), _) =
                            &scalar_func.args[1]
                        && let Ok(data_type) = type_str.parse::<DataType>()
                    {
                        placeholder_types.insert(ph.id.clone(), Some(data_type));
                    }

                    // Handle bare (non-casted) placeholders
                    if let DfExpr::Placeholder(ph) = e
                        && !placeholder_types.contains_key(&ph.id)
                    {
                        placeholder_types.insert(ph.id.clone(), None);
                    }

                    // Recurse into subquery plans embedded in expressions
                    match e {
                        DfExpr::Exists(Exists { subquery, .. })
                        | DfExpr::InSubquery(InSubquery { subquery, .. })
                        | DfExpr::ScalarSubquery(subquery) => {
                            Self::extract_from_plan(&subquery.subquery, placeholder_types)?;
                        }
                        _ => {}
                    }

                    Ok(TreeNodeRecursion::Continue)
                });
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(())
    }

    fn infer_limit_placeholder_types(
        plan: &LogicalPlan,
        placeholder_types: &mut HashMap<String, Option<DataType>>,
    ) -> Result<()> {
        plan.apply(|node| {
            if let LogicalPlan::Limit(limit) = node {
                for expr in limit.skip.iter().chain(limit.fetch.iter()) {
                    expr.apply(|e| {
                        if let DfExpr::Placeholder(ph) = e {
                            placeholder_types
                                .entry(ph.id.clone())
                                .and_modify(|existing| {
                                    if existing.is_none() {
                                        *existing = Some(DataType::Int64);
                                    }
                                })
                                .or_insert(Some(DataType::Int64));
                        }

                        Ok(TreeNodeRecursion::Continue)
                    })?;
                }
            }

            Ok(TreeNodeRecursion::Continue)
        })?;

        Ok(())
    }

    /// Gets inferred parameter types from a logical plan.
    /// Returns a map where each parameter ID is mapped to:
    /// - Some(DataType) if the parameter type could be inferred
    /// - None if the parameter type could not be inferred
    ///
    /// This function first uses DataFusion's `get_parameter_types()` to infer types.
    /// If any parameters have `None` values (i.e., DataFusion couldn't infer their types),
    /// it falls back to using `extract_placeholder_cast_types()` to detect explicit casts
    /// and applies context-specific inference such as LIMIT/OFFSET placeholders.
    ///
    /// This is because datafusion can only infer types for a limited cases.
    ///
    /// Example: For query `WHERE $1::TEXT AND $2`, DataFusion may not infer `$2`'s type,
    /// but this function will return `{"$1": Some(DataType::Utf8), "$2": None}`.
    pub fn get_inferred_parameter_types(
        plan: &LogicalPlan,
    ) -> Result<HashMap<String, Option<DataType>>> {
        let mut param_types = plan.get_parameter_types().context(PlanSqlSnafu)?;

        let has_none = param_types.values().any(|v| v.is_none());

        if has_none {
            let cast_types = Self::extract_placeholder_cast_types(plan)?;

            for (id, opt_type) in cast_types {
                param_types
                    .entry(id)
                    .and_modify(|existing| {
                        if existing.is_none() {
                            *existing = opt_type.clone();
                        }
                    })
                    .or_insert(opt_type);
            }

            Self::infer_limit_placeholder_types(plan, &mut param_types)?;
        }

        Ok(param_types)
    }
}

/// Normalizes dot field accesses that follow a subscript for DataFusion.
///
/// sqlparser represents `j.o.l[1].inner.l[2]` as a compound field access with
/// the following access chain:
///
/// ```text
/// Dot(Identifier("o")),
/// Dot(Identifier("l")),
/// Subscript(1),
/// Dot(Identifier("inner")),
/// Dot(Identifier("l")),
/// Subscript(2)
/// ```
///
/// DataFusion first resolves the leading `j.o.l` through
/// `JsonExprPlanner::plan_compound_identifier`, which produces an untyped
/// `json_get` with path `$.o.l`. Before invoking `JsonExprPlanner::plan_field_access`,
/// however, DataFusion eagerly converts every remaining access into a
/// `GetFieldAccess`. It accepts string values but not [`SqlExpr::Identifier`]s
/// in [`AccessExpr::Dot`] after a subscript. Without this normalization, that
/// conversion fails at `.inner`, and `plan_field_access` is never called, even
/// for the preceding `[1]`.
///
/// This function converts dot identifiers after the first subscript into
/// `Dot(Value(SingleQuotedString(...)))`, applying DataFusion's identifier
/// normalization before discarding whether each identifier was quoted. It
/// changes neither the SQL text nor the dot accesses into subscript nodes: the
/// resulting AST is conceptually `j.o.l[1].'inner'.'l'[2]`. DataFusion converts
/// the string-valued dot accesses into named field accesses, which
/// `plan_field_access` safely encodes as dot members, quoting names when needed. It can then extend the
/// JSON path to `$.o.l[1].inner.l[2]`.
///
/// This behavior is unchanged in the latest upstream releases checked here:
/// DataFusion 55.0.0 and sqlparser 0.62.0.
///
/// TODO(LFC): Remove this workaround after upstream supports dot identifiers after subscripts.
fn normalize_field_access_after_subscript(stmt: &mut DfStatement, normalize_ident: bool) {
    let DfStatement::Statement(stmt) = stmt else {
        return;
    };
    let normalizer = IdentNormalizer::new(normalize_ident);

    let _ = visit_expressions_mut(stmt.as_mut(), |expr| {
        let SqlExpr::CompoundFieldAccess { access_chain, .. } = expr else {
            return ControlFlow::<()>::Continue(());
        };
        let Some(index) = access_chain
            .iter()
            .position(|x| matches!(x, AccessExpr::Subscript(_)))
        else {
            return ControlFlow::Continue(());
        };

        for access in &mut access_chain[index + 1..] {
            let AccessExpr::Dot(SqlExpr::Identifier(ident)) = access else {
                continue;
            };
            let value = normalizer.normalize(ident.clone());
            *access = AccessExpr::Dot(SqlExpr::Value(
                Value::SingleQuotedString(value).with_span(ident.span),
            ));
        }
        ControlFlow::Continue(())
    });
}

/// Folds unquoted identifiers with GreptimeDB's identifier rule
/// ([sql::ast::normalize_ident], ASCII lowercase) before DataFusion plans the
/// statement.
///
/// DataFusion's own normalizer (`datafusion/sql/src/utils.rs`) also folds ASCII
/// only, and that fork is a dependency checkout, not part of this workspace.
/// Folding here first keeps planning on the same name DDL stored and
/// `table_idents_to_full_name` computed, including when DataFusion is configured
/// not to normalize. Only names that take part in resolution are folded -
/// relation names and column references - so aliases keep the spelling the user
/// wrote.
fn fold_identifiers_for_planning(stmt: &mut DfStatement) {
    let DfStatement::Statement(stmt) = stmt else {
        return;
    };
    fold_statement_identifiers(stmt.as_mut());
}

fn fold_statement_identifiers(stmt: &mut sqlparser::ast::Statement) {
    fn fold(ident: &mut sqlparser::ast::Ident) {
        ident.value = sql::ast::normalize_ident(ident);
    }

    struct FoldIdentifiers;

    impl VisitorMut for FoldIdentifiers {
        type Break = ();

        fn pre_visit_relation(&mut self, relation: &mut ObjectName) -> ControlFlow<Self::Break> {
            for part in &mut relation.0 {
                if let ObjectNamePart::Identifier(ident) = part {
                    fold(ident);
                }
            }
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<Self::Break> {
            match expr {
                SqlExpr::Identifier(ident) => fold(ident),
                SqlExpr::CompoundIdentifier(idents) => idents.iter_mut().for_each(fold),
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }

    let _ = stmt.visit(&mut FoldIdentifiers);
}

#[async_trait]
impl LogicalPlanner for DfLogicalPlanner {
    #[tracing::instrument(skip_all)]
    async fn plan(&self, stmt: &QueryStatement, query_ctx: QueryContextRef) -> Result<LogicalPlan> {
        match stmt {
            QueryStatement::Sql(stmt) => self.plan_sql(stmt, query_ctx, RelationReader::Cte).await,
            // The statement's own plan is what a region receives, so the native route is offered.
            QueryStatement::Promql(stmt, _alias) => self.plan_pql(stmt, query_ctx, true).await,
        }
    }

    async fn plan_relation(
        &self,
        stmt: &QueryStatement,
        query_ctx: QueryContextRef,
    ) -> Result<LogicalPlan> {
        match stmt {
            QueryStatement::Sql(stmt) => self.plan_sql(stmt, query_ctx, RelationReader::Flow).await,
            QueryStatement::Promql(stmt, _alias) => {
                self.plan_pql_relation(stmt, query_ctx, RelationReader::Flow)
                    .await
            }
        }
    }

    async fn plan_logs_query(
        &self,
        query: LogQuery,
        query_ctx: QueryContextRef,
    ) -> Result<LogicalPlan> {
        let engine_context = self.derive_session_state_with_scheduled_time(query_ctx)?;
        let query_ctx = engine_context.query_ctx();
        let state = engine_context.state().clone();
        let plan_decoder = Arc::new(DefaultPlanDecoder::new(state.clone(), &query_ctx)?);
        let table_provider = DfTableSourceProvider::new(
            self.engine_state.catalog_manager().clone(),
            self.engine_state.disallow_cross_catalog_query(),
            query_ctx,
            plan_decoder,
            state.config_options().sql_parser.enable_ident_normalization,
        );

        let mut planner = LogQueryPlanner::new(table_provider, state);
        planner
            .query_to_plan(query)
            .await
            .map_err(BoxedError::new)
            .context(QueryPlanSnafu)
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        self.optimize_logical_plan(plan)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::DataType;
    use catalog::RegisterTableRequest;
    use catalog::memory::MemoryCatalogManager;
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
    use common_query::OutputData;
    use common_recordbatch::RecordBatch;
    use common_recordbatch::util::collect_batches;
    use common_time::Timezone;
    use datafusion::physical_plan::ExecutionPlan;
    use datatypes::arrow::array::{Array, Float64Array, StringArray};
    use datatypes::extension::json::Json2ExtensionType;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::series::frame::{FrameContent, SeriesFrameDeclaration};
    use promql::range_eval::RangeFunction;
    use session::context::{
        MetricDiscoveryScope, QueryContext, QueryContextBuilder, QueryContextRef,
    };
    use store_api::metric_engine_consts::{
        DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME, LOGICAL_TABLE_METADATA_KEY,
        METRIC_ENGINE_NAME,
    };
    use table::metadata::{TableInfoBuilder, TableMetaBuilder};
    use table::test_util::EmptyTable;

    use super::*;
    use crate::datafusion::QUERY_FALLBACK_HINT;
    use crate::error::Error;
    use crate::parser::{PromQuery, QueryLanguageParser};
    use crate::promql::planner::NATIVE_PROMQL_EXTENSION_KEY;
    use crate::promql::planner::native::{take_native_attempts, take_reported_decline};
    use crate::{QueryEngineFactory, QueryEngineRef};

    async fn create_test_engine() -> QueryEngineRef {
        let columns = vec![
            ColumnSchema::new("id", ConcreteDataType::int32_datatype(), false),
            ColumnSchema::new("name", ConcreteDataType::string_datatype(), true),
        ];
        let schema = Arc::new(Schema::new(columns));
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![0])
            .value_indices(vec![1])
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::new("test", table_meta).build().unwrap();
        let table = EmptyTable::from_table_info(&table_info);

        crate::tests::new_query_engine_with_table(table)
    }

    async fn create_timestamp_test_engine() -> QueryEngineRef {
        let columns = vec![
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new(
                "st",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("note", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new(
                "ts_ns",
                ConcreteDataType::timestamp_nanosecond_datatype(),
                true,
            ),
        ];
        let schema = Arc::new(Schema::new(columns));
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![])
            .value_indices(vec![0, 1, 2, 3])
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::new("timestamps", table_meta)
            .build()
            .unwrap();
        let table = EmptyTable::from_table_info(&table_info);

        crate::tests::new_query_engine_with_table(table)
    }

    fn create_promql_test_engine() -> QueryEngineRef {
        create_promql_test_engine_with(crate::options::QueryOptions::default(), false)
    }

    /// The PromQL fixture, additionally stating the engine options and whether it plans distributed
    /// statements.
    fn create_promql_test_engine_with(
        query_options: crate::options::QueryOptions,
        with_dist_planner: bool,
    ) -> QueryEngineRef {
        create_promql_test_engine_with_tags(query_options, with_dist_planner, ["tag_0", "tag_1"])
    }

    /// [`create_promql_test_engine_with`], naming the two tag columns of both the physical and the
    /// logical metric table.
    fn create_promql_test_engine_with_tags(
        query_options: crate::options::QueryOptions,
        with_dist_planner: bool,
        tags: [&str; 2],
    ) -> QueryEngineRef {
        create_promql_test_engine_with_partitions(query_options, with_dist_planner, tags, None)
    }

    fn create_promql_test_engine_with_partitions(
        query_options: crate::options::QueryOptions,
        with_dist_planner: bool,
        tags: [&str; 2],
        partition_rule_manager: Option<partition::manager::PartitionRuleManagerRef>,
    ) -> QueryEngineRef {
        let catalog_manager = MemoryCatalogManager::with_default_setup();
        let physical_table_name = "phy";
        let physical_table_id = 999u32;

        let physical_schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            ColumnSchema::new(
                DATA_SCHEMA_TSID_COLUMN_NAME.to_string(),
                ConcreteDataType::uint64_datatype(),
                false,
            ),
            ColumnSchema::new(
                tags[0].to_string(),
                ConcreteDataType::string_datatype(),
                false,
            ),
            ColumnSchema::new(
                tags[1].to_string(),
                ConcreteDataType::string_datatype(),
                false,
            ),
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("field_0", ConcreteDataType::float64_datatype(), true),
        ]));
        let physical_meta = TableMetaBuilder::empty()
            .schema(physical_schema)
            .primary_key_indices(vec![0, 1, 2, 3])
            .value_indices(vec![4, 5])
            .engine(METRIC_ENGINE_NAME.to_string())
            .next_column_id(1024)
            .build()
            .unwrap();
        let physical_info = TableInfoBuilder::default()
            .table_id(physical_table_id)
            .name(physical_table_name)
            .meta(physical_meta)
            .build()
            .unwrap();
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: physical_table_name.to_string(),
                table_id: physical_table_id,
                table: EmptyTable::from_table_info(&physical_info),
            })
            .unwrap();

        let mut options = table::requests::TableOptions::default();
        options.extra_options.insert(
            LOGICAL_TABLE_METADATA_KEY.to_string(),
            physical_table_name.to_string(),
        );
        let logical_schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                tags[0].to_string(),
                ConcreteDataType::string_datatype(),
                false,
            ),
            ColumnSchema::new(
                tags[1].to_string(),
                ConcreteDataType::string_datatype(),
                false,
            ),
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("field_0", ConcreteDataType::float64_datatype(), true),
        ]));
        let logical_meta = TableMetaBuilder::empty()
            .schema(logical_schema)
            .primary_key_indices(vec![0, 1])
            .value_indices(vec![3])
            .engine(METRIC_ENGINE_NAME.to_string())
            .options(options)
            .next_column_id(1024)
            .build()
            .unwrap();
        let logical_info = TableInfoBuilder::default()
            .table_id(1024)
            .name("some_metric")
            .meta(logical_meta)
            .build()
            .unwrap();
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "some_metric".to_string(),
                table_id: 1024,
                table: EmptyTable::from_table_info(&logical_info),
            })
            .unwrap();
        let mut other_info = logical_info.clone();
        other_info.ident.table_id = 1025;
        other_info.name = "other_metric".to_string();
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: other_info.name.clone(),
                table_id: other_info.ident.table_id,
                table: EmptyTable::from_table_info(&other_info),
            })
            .unwrap();
        // A plain table partitioned on a field, so one series can span regions.
        let mut split_info = logical_info.clone();
        split_info.ident.table_id = 1026;
        split_info.name = "split_metric".to_string();
        split_info.meta.engine = common_catalog::consts::MITO_ENGINE.to_string();
        split_info.meta.options = Default::default();
        split_info.meta.partition_key_indices = vec![3];
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: split_info.name.clone(),
                table_id: split_info.ident.table_id,
                table: EmptyTable::from_table_info(&split_info),
            })
            .unwrap();
        // The same split table, with its time index renamed and partitioned by it.
        let mut split_ts_info = split_info.clone();
        split_ts_info.ident.table_id = 1030;
        split_ts_info.name = "split_ts_metric".to_string();
        split_ts_info.meta.partition_key_indices = vec![2];
        let mut split_ts_columns = split_info.meta.schema.column_schemas().to_vec();
        split_ts_columns
            .iter_mut()
            .find(|column| column.name == "timestamp")
            .expect("split_metric has a timestamp time index")
            .name = "ts".to_string();
        split_ts_info.meta.schema = Arc::new(Schema::new(split_ts_columns));
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: split_ts_info.name.clone(),
                table_id: split_ts_info.ident.table_id,
                table: EmptyTable::from_table_info(&split_ts_info),
            })
            .unwrap();
        // A plain table whose metadata partitions on a field, but whose single-region route keeps
        // every series together.
        let mut single_region_info = split_info.clone();
        single_region_info.ident.table_id = 1035;
        single_region_info.name = "single_region_metric".to_string();
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: single_region_info.name.clone(),
                table_id: single_region_info.ident.table_id,
                table: EmptyTable::from_table_info(&single_region_info),
            })
            .unwrap();
        // Unpartitioned Int64 field; a test changes its routes between logical and physical
        // planning, and the field fails the region-local optimization's float table shape.
        let mut rerouted_info = split_info.clone();
        rerouted_info.ident.table_id = 1029;
        rerouted_info.name = "rerouted_metric".to_string();
        rerouted_info.meta.partition_key_indices = vec![];
        let mut rerouted_columns = split_info.meta.schema.column_schemas().to_vec();
        rerouted_columns
            .iter_mut()
            .find(|column| column.name == "field_0")
            .unwrap()
            .data_type = ConcreteDataType::int64_datatype();
        rerouted_info.meta.schema = Arc::new(Schema::new(rerouted_columns));
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: rerouted_info.name.clone(),
                table_id: rerouted_info.ident.table_id,
                table: EmptyTable::from_table_info(&rerouted_info),
            })
            .unwrap();
        // Partitioned by a tag in its metadata; `create_routed_promql_test_engine` routes it by time.
        let mut ts_routed_info = split_info.clone();
        ts_routed_info.ident.table_id = 1028;
        ts_routed_info.name = "ts_routed_metric".to_string();
        ts_routed_info.meta.partition_key_indices = vec![0];
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: ts_routed_info.name.clone(),
                table_id: ts_routed_info.ident.table_id,
                table: EmptyTable::from_table_info(&ts_routed_info),
            })
            .unwrap();
        // A plain table of native histograms.
        let mut hist_info = split_info.clone();
        hist_info.ident.table_id = 1027;
        hist_info.name = "hist_metric".to_string();
        hist_info.meta.partition_key_indices = vec![];
        hist_info.meta.schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                tags[0].to_string(),
                ConcreteDataType::string_datatype(),
                false,
            ),
            ColumnSchema::new(
                tags[1].to_string(),
                ConcreteDataType::string_datatype(),
                false,
            ),
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new(
                common_query::prelude::greptime_native_histogram(),
                common_query::native_histogram::native_histogram_value_type().clone(),
                true,
            ),
        ]));
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: hist_info.name.clone(),
                table_id: hist_info.ident.table_id,
                table: EmptyTable::from_table_info(&hist_info),
            })
            .unwrap();
        let mut pair_info = split_info.clone();
        pair_info.ident.table_id = 1031;
        pair_info.name = "pair_metric".to_string();
        pair_info.meta.partition_key_indices = vec![0];
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: pair_info.name.clone(),
                table_id: pair_info.ident.table_id,
                table: EmptyTable::from_table_info(&pair_info),
            })
            .unwrap();
        let pair_table_schema = |tag_0_nullable: bool, tag_1_nullable: bool| {
            Arc::new(Schema::new(vec![
                ColumnSchema::new(
                    tags[0].to_string(),
                    ConcreteDataType::string_datatype(),
                    tag_0_nullable,
                ),
                ColumnSchema::new(
                    tags[1].to_string(),
                    ConcreteDataType::string_datatype(),
                    tag_1_nullable,
                ),
                ColumnSchema::new(
                    "timestamp",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                ColumnSchema::new("field_0", ConcreteDataType::float64_datatype(), true),
            ]))
        };
        let mut nullable_pair_info = split_info.clone();
        nullable_pair_info.ident.table_id = 1032;
        nullable_pair_info.name = "nullable_pair_metric".to_string();
        nullable_pair_info.meta.partition_key_indices = vec![0];
        nullable_pair_info.meta.schema = pair_table_schema(false, true);
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: nullable_pair_info.name.clone(),
                table_id: nullable_pair_info.ident.table_id,
                table: EmptyTable::from_table_info(&nullable_pair_info),
            })
            .unwrap();
        let mut nullable_partition_pair_info = split_info.clone();
        nullable_partition_pair_info.ident.table_id = 1033;
        nullable_partition_pair_info.name = "nullable_partition_pair_metric".to_string();
        nullable_partition_pair_info.meta.partition_key_indices = vec![0];
        nullable_partition_pair_info.meta.schema = pair_table_schema(true, false);
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: nullable_partition_pair_info.name.clone(),
                table_id: nullable_partition_pair_info.ident.table_id,
                table: EmptyTable::from_table_info(&nullable_partition_pair_info),
            })
            .unwrap();
        let mut triple_pair_info = pair_info.clone();
        triple_pair_info.ident.table_id = 1034;
        triple_pair_info.name = "triple_pair_metric".to_string();
        triple_pair_info.meta.primary_key_indices = vec![0, 1, 2];
        triple_pair_info.meta.value_indices = vec![4];
        triple_pair_info.meta.partition_key_indices = vec![0];
        triple_pair_info.meta.schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                tags[0].to_string(),
                ConcreteDataType::string_datatype(),
                false,
            ),
            ColumnSchema::new(
                tags[1].to_string(),
                ConcreteDataType::string_datatype(),
                false,
            ),
            ColumnSchema::new("tag_2", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("field_0", ConcreteDataType::float64_datatype(), true),
        ]));
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: triple_pair_info.name.clone(),
                table_id: triple_pair_info.ident.table_id,
                table: EmptyTable::from_table_info(&triple_pair_info),
            })
            .unwrap();
        let region_query_handler = partition_rule_manager.as_ref().map(|_| {
            Arc::new(crate::region_query::tests::PlanningOnlyRegionQueryHandler)
                as crate::region_query::RegionQueryHandlerRef
        });
        QueryEngineFactory::try_new_with_plugins(
            catalog_manager,
            partition_rule_manager,
            region_query_handler,
            None,
            None,
            None,
            with_dist_planner,
            Default::default(),
            query_options,
        )
        .unwrap()
        .query_engine()
    }

    fn test_region_route(
        table_id: u32,
        number: u32,
        expression: Option<partition::expr::PartitionExpr>,
    ) -> common_meta::rpc::router::RegionRoute {
        common_meta::rpc::router::RegionRoute {
            region: common_meta::rpc::router::Region {
                id: store_api::storage::RegionId::new(table_id, number),
                partition_expr: expression
                    .map(|expression| expression.as_json_str().unwrap())
                    .unwrap_or_default(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    async fn create_routed_promql_test_engine(
        query_options: crate::options::QueryOptions,
    ) -> (
        QueryEngineRef,
        Arc<common_meta::kv_backend::memory::MemoryKvBackend<common_meta::error::Error>>,
        common_meta::cache::TableRouteCacheRef,
    ) {
        use common_meta::key::TableMetadataManager;
        use common_meta::key::table_route::TableRouteValue;
        use common_meta::kv_backend::memory::MemoryKvBackend;
        use datatypes::value::Value;
        use partition::expr::col;

        let route = test_region_route;

        let backend = Arc::new(MemoryKvBackend::default());
        let table_route_cache = Arc::new(common_meta::cache::new_table_route_cache(
            "promql-planner-test-routes".to_string(),
            moka::future::CacheBuilder::new(16).build(),
            backend.clone(),
        ));
        let partition_info_cache = Arc::new(partition::cache::new_partition_info_cache(
            "promql-planner-test-partitions".to_string(),
            moka::future::CacheBuilder::new(16).build(),
            table_route_cache.clone(),
        ));
        let partition_rule_manager = Arc::new(partition::manager::PartitionRuleManager::new(
            backend.clone(),
            table_route_cache.clone(),
            partition_info_cache,
        ));
        let engine = create_promql_test_engine_with_partitions(
            query_options,
            true,
            ["tag_0", "tag_1"],
            Some(partition_rule_manager),
        );

        let metadata = TableMetadataManager::new(backend.clone());
        for (name, table_route) in [
            ("phy", TableRouteValue::physical(vec![route(999, 1, None)])),
            (
                "split_metric",
                TableRouteValue::physical(vec![
                    route(1026, 1, Some(col("field_0").lt(Value::Float64(0.0.into())))),
                    route(
                        1026,
                        2,
                        Some(col("field_0").gt_eq(Value::Float64(0.0.into()))),
                    ),
                ]),
            ),
            (
                "split_ts_metric",
                TableRouteValue::physical(vec![
                    route(1030, 1, Some(col("ts").lt(Value::Int64(0)))),
                    route(1030, 2, Some(col("ts").gt_eq(Value::Int64(0)))),
                ]),
            ),
            (
                "single_region_metric",
                TableRouteValue::physical(vec![route(1035, 1, None)]),
            ),
            (
                "hist_metric",
                TableRouteValue::physical(vec![route(1027, 1, None)]),
            ),
            (
                "rerouted_metric",
                TableRouteValue::physical(vec![route(1029, 1, None)]),
            ),
            (
                "ts_routed_metric",
                TableRouteValue::physical(vec![
                    route(1028, 1, Some(col("timestamp").lt(Value::Int64(0)))),
                    route(1028, 2, Some(col("timestamp").gt_eq(Value::Int64(0)))),
                ]),
            ),
            (
                "pair_metric",
                TableRouteValue::physical(vec![
                    route(1031, 1, Some(col("tag_0").lt(Value::String("m".into())))),
                    route(1031, 2, Some(col("tag_0").gt_eq(Value::String("m".into())))),
                ]),
            ),
            (
                "nullable_pair_metric",
                TableRouteValue::physical(vec![
                    route(1032, 1, Some(col("tag_0").lt(Value::String("m".into())))),
                    route(1032, 2, Some(col("tag_0").gt_eq(Value::String("m".into())))),
                ]),
            ),
            (
                "nullable_partition_pair_metric",
                TableRouteValue::physical(vec![
                    route(1033, 1, Some(col("tag_0").lt(Value::String("m".into())))),
                    route(1033, 2, Some(col("tag_0").gt_eq(Value::String("m".into())))),
                ]),
            ),
            (
                "triple_pair_metric",
                TableRouteValue::physical(vec![
                    route(1034, 1, Some(col("tag_0").lt(Value::String("m".into())))),
                    route(1034, 2, Some(col("tag_0").gt_eq(Value::String("m".into())))),
                ]),
            ),
        ] {
            let table = engine
                .engine_state()
                .catalog_manager()
                .table(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, name, None)
                .await
                .unwrap()
                .unwrap();
            metadata
                .create_table_metadata(
                    table.table_info().as_ref().clone(),
                    table_route,
                    Default::default(),
                )
                .await
                .unwrap();
        }
        (engine, backend, table_route_cache)
    }

    #[tokio::test]
    async fn test_json2_distinct_order_by() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut column = ColumnSchema::new("j", ConcreteDataType::json2(Default::default()), true);
        column.with_extension_type(&Json2ExtensionType::default());
        let columns = vec![column];
        let meta = TableMetaBuilder::empty()
            .schema(Arc::new(Schema::new(columns)))
            .primary_key_indices(vec![])
            .next_column_id(1)
            .build()?;
        let info = TableInfoBuilder::new("test", meta).build()?;
        let engine = crate::tests::new_query_engine_with_table(EmptyTable::from_table_info(&info));
        let ctx = QueryContext::arc();
        let planner = engine.planner();

        for (sql, expected) in [
            (
                "SELECT DISTINCT j.a.b FROM test ORDER BY j.a.b",
                "SELECT DISTINCT j.a.b FROM test ORDER BY 1",
            ),
            (
                r#"SELECT DISTINCT (t.j.a.b) AS "Value" FROM test t ORDER BY J.a.b DESC"#,
                r#"SELECT DISTINCT (t.j.a.b) AS "Value" FROM test t ORDER BY 1 DESC"#,
            ),
            (
                r#"SELECT DISTINCT j."a" FROM test ORDER BY test.j.a"#,
                r#"SELECT DISTINCT j."a" FROM test ORDER BY 1"#,
            ),
            (
                "SELECT DISTINCT j.arr[0] FROM test ORDER BY j.arr[0]",
                "SELECT DISTINCT j.arr[0] FROM test ORDER BY 1",
            ),
            (
                "SELECT DISTINCT t.j.a AS j FROM test t ORDER BY t.j.a",
                "SELECT DISTINCT t.j.a AS j FROM test t ORDER BY 1",
            ),
            (
                "SELECT DISTINCT j.a, j.b FROM test ORDER BY j.b NULLS FIRST, j.a DESC",
                "SELECT DISTINCT j.a, j.b FROM test ORDER BY 2 NULLS FIRST, 1 DESC",
            ),
        ] {
            let stmt = QueryLanguageParser::parse_sql(sql, &ctx)?;
            let expected = QueryLanguageParser::parse_sql(expected, &ctx)?;
            assert_eq!(
                planner.plan(&stmt, ctx.clone()).await?,
                planner.plan(&expected, ctx.clone()).await?,
                "{sql}"
            );
        }

        for sql in [
            "SELECT DISTINCT j.a FROM test ORDER BY j.b",
            r#"SELECT DISTINCT j.a FROM test ORDER BY j."A""#,
            "SELECT DISTINCT l.j.a FROM test l CROSS JOIN test r ORDER BY r.j.a",
            "SELECT DISTINCT j.missing.a FROM test j ORDER BY j.missing.b",
        ] {
            let stmt = QueryLanguageParser::parse_sql(sql, &ctx)?;
            let result = planner.plan(&stmt, ctx.clone()).await;
            let Err(Error::PlanSql { error, .. }) = &result else {
                panic!("Expected a SQL planning error for {sql}, got {result:?}");
            };
            assert!(
                error.to_string().contains("must appear in select list"),
                "{sql}: {error}"
            );
        }
        Ok(())
    }

    async fn parse_sql_to_plan(sql: &str) -> LogicalPlan {
        let stmt = QueryLanguageParser::parse_sql(sql, &QueryContext::arc()).unwrap();
        let engine = create_test_engine().await;
        engine
            .planner()
            .plan(&stmt, QueryContext::arc())
            .await
            .unwrap()
    }

    async fn parse_promql_to_plan(query: &str) -> LogicalPlan {
        let engine = create_promql_test_engine();
        let query_ctx = QueryContext::arc();
        plan_remote_native_promql(&engine, &query_ctx, query).await
    }

    /// Plans `rate(some_metric[5m])`, which the in-process fixture plans natively, stating the
    /// query options the caller asks for: the engine-wide defaults, one session `SET` and one
    /// request extension. These are the sources the planning snapshot resolves, in that order.
    async fn plan_native_promql_with_query_options(
        engine_options: crate::options::QueryOptions,
        session: Option<(&str, &str)>,
        request: Option<(&str, &str)>,
    ) -> crate::error::Result<String> {
        let engine = create_promql_test_engine_with(
            engine_options,
            // The route a deployed frontend plans: a distributed planner over its regions.
            true,
        );
        let mut builder = QueryContextBuilder::default();
        if let Some((key, value)) = request {
            builder = builder.set_extension(key.to_string(), value.to_string());
        }
        // The session state a query is sent with, as `SET` leaves it.
        let query_ctx = builder.build();
        if let Some((key, value)) = session {
            query_ctx
                .configuration_parameter()
                .set_query_option(key, value)
                .unwrap();
        }
        let query_ctx = Arc::new(query_ctx);
        let stmt = QueryLanguageParser::parse_promql(
            &PromQuery {
                query: "rate(some_metric[5m])".to_string(),
                start: "0".to_string(),
                end: "10".to_string(),
                step: "5s".to_string(),
                lookback: "300s".to_string(),
                alias: None,
            },
            &query_ctx,
        )
        .unwrap();

        engine
            .planner()
            .plan(&stmt, query_ctx)
            .await
            .map(|plan| plan.display_indent().to_string())
    }

    /// The native route follows the query options the snapshot resolves: the request, then the
    /// session `SET`, then the engine-wide default. Only that one value decides, so a session that
    /// says `true` routes natively with no request hint and the engine default off, and a request
    /// that says `false` leaves the route however the other two are set.
    #[tokio::test]
    async fn test_plan_pql_native_route_follows_query_options() {
        // (engine default, session `SET`, request hint, native route admitted)
        for (engine_default, session, request, native) in [
            // Nothing states the option: the engine default decides.
            (false, None, None, false),
            (true, None, None, true),
            // A session `SET` alone enables the route while the engine default stays off.
            (false, Some("true"), None, true),
            // A request over the session value, in both directions.
            (false, Some("true"), Some("false"), false),
            (false, Some("false"), Some("true"), true),
            // Over the engine default too, in both directions.
            (true, Some("false"), None, false),
            (true, Some("true"), Some("false"), false),
            (false, None, Some("true"), true),
        ] {
            let plan = plan_native_promql_with_query_options(
                crate::options::QueryOptions {
                    experimental_native_promql: engine_default,
                    ..Default::default()
                },
                session.map(|value| (NATIVE_PROMQL_EXTENSION_KEY, value)),
                request.map(|value| (NATIVE_PROMQL_EXTENSION_KEY, value)),
            )
            .await
            .unwrap();
            assert_eq!(
                plan.contains("FusedSeries"),
                native,
                "engine default={engine_default}, session={session:?}, request={request:?}: {plan}"
            );
        }
    }

    /// Plans `rate(some_metric[5m])` with the fallback option the caller states, while the native
    /// route is on and requested.
    async fn plan_native_promql_with_fallback(
        engine_fallback: bool,
        session_fallback: Option<bool>,
        request_fallback: Option<&str>,
    ) -> crate::error::Result<String> {
        plan_native_promql_with_query_options(
            crate::options::QueryOptions {
                allow_query_fallback: engine_fallback,
                experimental_native_promql: true,
                ..Default::default()
            },
            session_fallback.map(|value| {
                (
                    "query.allow_query_fallback",
                    if value { "true" } else { "false" },
                )
            }),
            request_fallback.map(|value| (QUERY_FALLBACK_HINT, value)),
        )
        .await
    }

    /// The fallback option answers a distributed plan that cannot be pushed down. It is no source
    /// of the native route, so whatever it says the statement is planned natively.
    #[tokio::test]
    async fn test_plan_pql_offers_the_native_route_whatever_the_fallback_says() {
        // (engine option, session variable, hint)
        for (engine, session, request) in [
            (false, None, None),
            (false, None, Some("false")),
            (false, Some(false), None),
            // A per-query source turns the fallback on.
            (false, Some(true), None),
            (false, None, Some("true")),
            (false, None, Some("TRUE")),
            (true, None, None),
            (true, None, Some("false")),
            (true, Some(true), Some("false")),
            (true, Some(false), None),
        ] {
            let plan = plan_native_promql_with_fallback(engine, session, request)
                .await
                .unwrap();
            assert!(
                plan.contains("FusedSeries"),
                "engine={engine}, session={session:?}, request={request:?}: {plan}"
            );
        }
    }

    /// The engine-wide option is the default a request or a session overrides: it is not a gate
    /// the request also has to pass. A default deployment stays on the legacy route when nothing
    /// is stated, and a client that asks for the native route gets it - which is the case that
    /// matters when this branch is merged back, because a client can always state the option.
    #[tokio::test]
    async fn test_engine_option_is_the_default_a_request_or_session_overrides() {
        const KEY: &str = "query.experimental_native_promql";
        // (engine option, session `SET`, request hint, native route planned)
        for (engine, session, request, native) in [
            // Nothing states the option, so the engine default answers.
            (false, None, None, false),
            (true, None, None, true),
            // A request that asks for the route gets it on a default deployment.
            (false, None, Some((KEY, "true")), true),
            // ... and a request that states `false` keeps the legacy route on an enabled one.
            (true, None, Some((KEY, "false")), false),
            // A session `SET` states it too, and the request outranks it in both directions.
            (false, Some((KEY, "true")), None, true),
            (true, Some((KEY, "false")), None, false),
            (false, Some((KEY, "false")), Some((KEY, "true")), true),
            (true, Some((KEY, "true")), Some((KEY, "false")), false),
        ] {
            let plan = plan_native_promql_with_query_options(
                crate::options::QueryOptions {
                    experimental_native_promql: engine,
                    ..Default::default()
                },
                session,
                request,
            )
            .await
            .unwrap();

            assert_eq!(
                plan.contains("FusedSeries"),
                native,
                "engine={engine}, session={session:?}, request={request:?}: {plan}"
            );
            assert_eq!(
                plan.contains("RawSeriesSource"),
                native,
                "engine={engine}, session={session:?}, request={request:?}: {plan}"
            );
        }
    }

    /// The fallback hint names a query option, so a value that is not a boolean is rejected instead
    /// of silently leaving the fallback off.
    #[tokio::test]
    async fn test_plan_pql_rejects_a_fallback_hint_that_is_not_a_boolean() {
        let error = plan_native_promql_with_fallback(false, None, Some("yes"))
            .await
            .unwrap_err();
        let message = error.to_string();
        assert!(message.contains("query_fallback"), "{message}");
        assert!(message.contains("Expected true or false"), "{message}");
    }

    fn native_promql_query_ctx() -> QueryContextRef {
        Arc::new(
            QueryContextBuilder::default()
                .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string())
                .build(),
        )
    }

    /// One deployment, one topology: an engine that plans regions reads every selector through one
    /// source per region, except the one float selector of a splittable aggregate or a direct
    /// float window whose routes keep each series in one region, and either deployment answers a
    /// statement it was offered for with the route's own fused node - the wrappers a statement
    /// root can carry included.
    #[tokio::test]
    async fn test_native_promql_plans_the_same_for_both_deployments() {
        let mut cases = vec![
            (
                false,
                "some_metric + other_metric".to_string(),
                None,
                None,
                true,
                "10",
            ),
            // Each side's instant selection runs in its own region, so the match reads
            // evaluated frames instead of raw sources.
            (
                true,
                "some_metric + other_metric".to_string(),
                None,
                None,
                false,
                "10",
            ),
            // A subquery root compiles its inner `rate` on the subquery's grid; the regions
            // evaluate that window on the child grid too, so no per-region source is needed.
            (
                false,
                "rate(some_metric[5m])[10m:1m]".to_string(),
                None,
                None,
                false,
                "0",
            ),
            (
                true,
                "rate(some_metric[5m])[10m:1m]".to_string(),
                None,
                None,
                false,
                "0",
            ),
            (true, "min(hist_metric)".to_string(), None, None, true, "10"),
            // A statement that reads no table has no region to read, and a wrapper over it - the
            // `EXPLAIN`/`ANALYZE` shell, or the `AS` alias's renamed projection - is planned
            // natively as well.
            (false, "time()".to_string(), None, None, false, "10"),
            (true, "time()".to_string(), None, None, false, "10"),
            (true, "time()".to_string(), Some("v"), None, false, "10"),
            (
                true,
                "time()".to_string(),
                None,
                Some(crate::parser::EXPLAIN_NODE_NAME),
                false,
                "10",
            ),
            (
                true,
                "time()".to_string(),
                None,
                Some(crate::parser::ANALYZE_NODE_NAME),
                false,
                "10",
            ),
        ];
        for function in [
            "rate",
            "increase",
            "irate",
            "delta",
            "avg_over_time",
            "max_over_time",
        ] {
            for (with_dist_planner, target, aggregate, sourced) in [
                // The routes keep every series of this one scan in one region, so the window
                // keeps the bare scan and evaluates where the series are read.
                (false, "some_metric", false, false),
                (true, "some_metric", false, false),
                // A partition column that is not a tag splits one series across regions.
                (true, "split_metric", false, true),
                // The metadata partitions by a tag, but the routes split each series by time.
                (true, "ts_routed_metric", false, true),
                // A plain MITO table whose metadata splits on a field, but whose single-region
                // route proves every series stays together, keeps the bare scan.
                (true, "single_region_metric", false, false),
                // A splittable aggregate keeps the bare scan on whole-series routes and keeps the
                // raw source where a series can span regions.
                (true, "some_metric", true, false),
                (true, "single_region_metric", true, false),
                (true, "split_metric", true, true),
                (true, "ts_routed_metric", true, true),
            ] {
                let window = format!("{function}({target}[5m])");
                let query = if aggregate {
                    format!("sum by (tag_0) ({window})")
                } else {
                    window
                };
                cases.push((with_dist_planner, query, None, None, sourced, "10"));
            }
        }
        for (with_dist_planner, query, alias, wrapper, sourced, end) in cases {
            let query = query.as_str();
            let query_options = crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            };
            let engine = if with_dist_planner {
                create_routed_promql_test_engine(query_options).await.0
            } else {
                create_promql_test_engine_with(query_options, false)
            };
            let query_ctx = native_promql_query_ctx();
            let stmt = QueryLanguageParser::parse_promql(
                &PromQuery {
                    query: query.to_string(),
                    start: "0".to_string(),
                    end: end.to_string(),
                    step: "5s".to_string(),
                    lookback: "300s".to_string(),
                    alias: alias.map(str::to_string),
                },
                &query_ctx,
            )
            .unwrap();
            let stmt = match wrapper {
                Some(name) => stmt
                    .post_process(HashMap::from([("name".to_string(), name.to_string())]))
                    .unwrap(),
                None => stmt,
            };
            let plan = engine.planner().plan(&stmt, query_ctx).await.unwrap();
            let display = plan.display_indent().to_string();
            let fused = fused_series_nodes(&plan);
            let context = format!(
                "with_dist_planner={with_dist_planner}, query={query}, alias={alias:?}, \
                 wrapper={wrapper:?}: {display}"
            );
            assert!(!fused.is_empty(), "{context}");
            assert!(
                !logical_plan_nodes(&plan)
                    .iter()
                    .any(|node| matches!(node, LogicalPlan::Join(_))),
                "{context}"
            );
            assert_eq!(display.contains("RawSeriesSource"), sourced, "{context}");
            if matches!(
                query,
                "rate(split_metric[5m])" | "rate(ts_routed_metric[5m])"
            ) {
                assert_eq!(1, fused.len(), "{query}: {display}");
                assert_eq!(
                    promql::extension_plan::FusedOutputFormat::PlainRows,
                    fused[0].format(),
                    "{query}: {display}"
                );
                let [window] = fused[0].children() else {
                    panic!("{query}: the window reads a raw source: {display}");
                };
                let LogicalPlan::Extension(extension) = window else {
                    panic!("{query}: the window reads a raw source: {display}");
                };
                assert!(
                    extension
                        .node
                        .as_any()
                        .is::<promql::extension_plan::RawSeriesSource>(),
                    "{query}: the window reads a raw source: {display}"
                );
            }
        }
    }

    /// A direct float window over a bare scan whose routes prove every series stays in one region
    /// runs its window on the regions and publishes rows from a frontend consumer: the producer is
    /// a `SeriesFrame` node bound to the scan's metric over that scan, and the consumer reads its
    /// evaluated frame as its one input.
    #[tokio::test]
    async fn test_direct_float_window_on_whole_series_routes_pushes_the_evaluated_frame() {
        use datatypes::series::time::GridSpec;

        let options = crate::options::QueryOptions {
            experimental_native_promql: true,
            ..Default::default()
        };
        let (engine, _, _) = create_routed_promql_test_engine(options.clone()).await;
        let query_ctx = native_promql_query_ctx();
        // The rows layout is the one the in-process engine publishes for the same statement.
        let standalone = create_promql_test_engine_with(options, false);
        for (name, function) in [
            ("rate", promql::range_eval::RangeFunction::Rate),
            ("increase", promql::range_eval::RangeFunction::Increase),
            ("irate", promql::range_eval::RangeFunction::Irate),
            ("delta", promql::range_eval::RangeFunction::Delta),
            (
                "avg_over_time",
                promql::range_eval::RangeFunction::AvgOverTime,
            ),
            (
                "max_over_time",
                promql::range_eval::RangeFunction::MaxOverTime,
            ),
        ] {
            let query = format!("{name}(some_metric[5m])");
            let plan = plan_remote_native_promql(&engine, &query_ctx, &query).await;
            let display = plan.display_indent().to_string();
            assert!(!display.contains("RawSeriesSource"), "{query}: {display}");
            let fused = fused_series_nodes(&plan);
            assert_eq!(2, fused.len(), "{query}: {display}");
            let consumer = fused
                .iter()
                .find(|node| {
                    matches!(
                        node.tree().root().expr,
                        promql::native::plan::NativeExpr::Input(_)
                    )
                })
                .expect("the rows consumer reads its producer's evaluated frame");
            let [producer_plan] = consumer.children() else {
                panic!("{query}: the producer is a FusedSeries node: {display}");
            };
            let producer = fused_node(producer_plan).expect("the consumer's child is the producer");
            assert_eq!(
                promql::extension_plan::FusedOutputFormat::SeriesFrame,
                producer.format(),
                "{query}: {display}"
            );
            assert_eq!(
                Some("some_metric"),
                producer.binding().metric_name.as_deref(),
                "{query}: {display}"
            );
            assert!(
                matches!(
                    &producer.tree().root().expr,
                    promql::native::plan::NativeExpr::Window { input, op }
                        if std::mem::discriminant(&op.function)
                            == std::mem::discriminant(&function)
                            && matches!(
                                &input.expr,
                                promql::native::plan::NativeExpr::Input(_)
                            )
                ),
                "{query}: the producer runs the window over its raw input: {display}"
            );
            assert!(
                matches!(producer.children(), [LogicalPlan::TableScan(_)]),
                "{query}: the producer reads the bare scan: {display}"
            );
            assert_eq!(
                vec!["timestamp", query.as_str(), "tag_0", "tag_1", "__name__"],
                plan.schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                "{query}: {display}"
            );

            let standalone_plan = plan_remote_native_promql(&standalone, &query_ctx, &query).await;
            assert_eq!(
                standalone_plan.schema().as_arrow(),
                plan.schema().as_arrow(),
                "{query}: the frontend consumer preserves the statement's rows layout"
            );
        }
        // A root subquery keeps its inner window over raw samples as the region's producer. A
        // window over a subquery reads an instant selection on the child grid, but its own output
        // grid has one point against five, so the cheapest legal cut runs it on the region too.
        for query in ["rate(some_metric[5m])[10m:1m]", "rate(some_metric[5m:1m])"] {
            let stmt = QueryLanguageParser::parse_promql(
                &PromQuery {
                    query: query.to_string(),
                    start: "300".to_string(),
                    end: "300".to_string(),
                    step: "5s".to_string(),
                    lookback: "300s".to_string(),
                    alias: None,
                },
                &query_ctx,
            )
            .unwrap();
            let plan = engine
                .planner()
                .plan(&stmt, query_ctx.clone())
                .await
                .unwrap();
            let display = plan.display_indent().to_string();
            assert!(!display.contains("RawSeriesSource"), "{query}: {display}");
            let fused = fused_series_nodes(&plan);
            assert_eq!(2, fused.len(), "{query}: {display}");
            let rows = fused
                .iter()
                .find(|node| node.format() == promql::extension_plan::FusedOutputFormat::PlainRows)
                .expect("the rows consumer answers the statement");
            let [producer_plan] = rows.children() else {
                panic!("{query}: the rows consumer reads one producer frame: {display}");
            };
            let producer = fused_node(producer_plan).expect("the rows consumer reads its producer");
            assert_eq!(
                promql::extension_plan::FusedOutputFormat::SeriesFrame,
                producer.format(),
                "{query}: {display}"
            );
            assert_eq!(
                Some("some_metric"),
                producer.binding().metric_name.as_deref(),
                "{query}: {display}"
            );
            assert!(
                matches!(producer.children(), [LogicalPlan::TableScan(_)]),
                "{query}: the producer reads the bare scan: {display}"
            );
            assert!(
                matches!(
                    rows.tree().root().expr,
                    promql::native::plan::NativeExpr::Input(_)
                ),
                "{query}: the frontend consumer reads the evaluated frame: {display}"
            );
            match query {
                "rate(some_metric[5m])[10m:1m]" => assert!(
                    matches!(
                        &producer.tree().root().expr,
                        promql::native::plan::NativeExpr::Window { input, op }
                            if op.input_grid.is_none()
                                && matches!(
                                    &input.expr,
                                    promql::native::plan::NativeExpr::Input(_)
                                )
                    ),
                    "{query}: the inner window reads raw samples in the region: {display}"
                ),
                "rate(some_metric[5m:1m])" => {
                    let promql::native::plan::NativeExpr::Window { input, op } =
                        &producer.tree().root().expr
                    else {
                        panic!("{query}: the regional producer runs the window: {display}");
                    };
                    assert_eq!(
                        promql::range_eval::RangeFunction::Rate,
                        op.function,
                        "{query}: the regional producer runs `rate`: {display}"
                    );
                    assert_eq!(
                        GridSpec::try_new(300_000, 5_000, 1).unwrap(),
                        op.output_grid.spec(),
                        "{query}: the region publishes the statement grid: {display}"
                    );
                    assert_eq!(
                        Some(GridSpec::try_new(60_000, 60_000, 5).unwrap()),
                        op.input_grid.as_ref().map(|grid| grid.spec()),
                        "{query}: the window declares its child grid: {display}"
                    );
                    let promql::native::plan::NativeExpr::Instant {
                        input: raw_input,
                        op: instant,
                    } = &input.expr
                    else {
                        panic!("{query}: the window reads the child instant selection: {display}");
                    };
                    assert_eq!(
                        GridSpec::try_new(60_000, 60_000, 5).unwrap(),
                        instant.output_grid.spec(),
                        "{query}: the instant selection runs on the child grid: {display}"
                    );
                    assert!(
                        matches!(&raw_input.expr, promql::native::plan::NativeExpr::Input(_)),
                        "{query}: the instant selection reads raw samples: {display}"
                    );
                }
                _ => unreachable!(),
            }
        }
    }

    /// The direct float window queries over `target` the routing tests plan.
    fn direct_float_window_queries(target: &str) -> Vec<(String, RangeFunction)> {
        let selector = format!("{target}[5m]");
        vec![
            (format!("rate({selector})"), RangeFunction::Rate),
            (format!("increase({selector})"), RangeFunction::Increase),
            (format!("irate({selector})"), RangeFunction::Irate),
            (format!("delta({selector})"), RangeFunction::Delta),
            (
                format!("avg_over_time({selector})"),
                RangeFunction::AvgOverTime,
            ),
            (
                format!("max_over_time({selector})"),
                RangeFunction::MaxOverTime,
            ),
            (
                format!("first_over_time({selector})"),
                RangeFunction::FirstOverTime,
            ),
            (
                format!("last_over_time({selector})"),
                RangeFunction::LastOverTime,
            ),
            (
                format!("quantile_over_time(0.5, {selector})"),
                RangeFunction::QuantileOverTime(0.5),
            ),
        ]
    }

    /// The region evaluates the entire pointwise chain, leaving only frame-to-row conversion
    /// on the frontend. Adding a new label preserves the original series keys.
    #[tokio::test]
    async fn test_math_over_direct_float_window_pushes_the_evaluated_frame() {
        use promql::extension_plan::{
            FusedOutputFormat, IdentityCompletion, SeriesRepartitionExec, SeriesRouting,
        };
        use promql::native::plan::NativeExpr;

        let options = crate::options::QueryOptions {
            experimental_native_promql: true,
            ..Default::default()
        };
        let (engine, _, _) = create_routed_promql_test_engine(options.clone()).await;
        let query_ctx = native_promql_query_ctx();
        let standalone = create_promql_test_engine_with(options, false);
        let state = engine.engine_state().session_state();
        for query in [
            "abs(rate(some_metric[5m]))",
            "clamp_min(rate(some_metric[5m]), 0.08)",
            "clamp_max(rate(some_metric[5m]), 0.08)",
            "clamp_min(increase(some_metric[5m]), 0.08)",
            "abs(irate(some_metric[5m]))",
            "clamp_max(delta(some_metric[5m]), 0.08)",
            "abs(avg_over_time(some_metric[5m]))",
            "clamp_min(max_over_time(some_metric[5m]), 0.08)",
            "clamp_min(abs(rate(some_metric[5m])), 0.08)",
            "clamp_min(rate(some_metric[5m]), time())",
            r#"clamp_min(label_join(rate(some_metric[5m]), "l", "-", "tag_0"), 0.08)"#,
        ] {
            let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
            let local = plan_remote_native_promql(&standalone, &query_ctx, query).await;
            assert_eq!(
                local.schema().as_arrow(),
                plan.schema().as_arrow(),
                "{query}"
            );
            let nodes = fused_series_nodes(&plan);
            let [consumer, producer] = nodes.as_slice() else {
                panic!(
                    "{query}: expected a rows consumer and a frame producer: {}",
                    plan.display_indent()
                );
            };
            assert_eq!(consumer.format(), FusedOutputFormat::PlainRows, "{query}");
            assert!(
                matches!(consumer.tree().root().expr, NativeExpr::Input(_)),
                "{query}"
            );
            assert_eq!(producer.format(), FusedOutputFormat::SeriesFrame, "{query}");
            assert_eq!(
                producer.binding().metric_name.as_deref(),
                Some("some_metric"),
                "{query}"
            );
            // Nothing in the standalone expression, including a data-free parameter, may be
            // left above the exchange.
            assert_eq!(
                producer.tree(),
                fused_series_nodes(&local)[0].tree(),
                "{query}"
            );

            let physical = state.create_physical_plan(&plan).await.unwrap();
            let mut wires = Vec::new();
            physical
                .apply(|node| {
                    if node
                        .downcast_ref::<crate::dist_plan::MergeScanExec>()
                        .is_some()
                    {
                        let frame = SeriesFrameDeclaration::parse(node.schema().as_ref()).unwrap();
                        wires.push(frame.content());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            assert_eq!(wires, [FrameContent::Evaluated], "{query}");
        }

        // Replacing tag_1 can collapse series that differ only in that label. Collect the
        // rewritten keys across partitions before applying the outer clamp.
        let query = r#"clamp_min(label_join(rate(some_metric[5m]), "tag_1", "-", "tag_0"), 0.08)"#;
        let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
        let physical = state.create_physical_plan(&plan).await.unwrap();
        assert!(
            physical
                .exists(|node| {
                    Ok(node
                        .downcast_ref::<SeriesRepartitionExec>()
                        .is_some_and(|router| {
                            matches!(router.routing_policy(), SeriesRouting::CanonicalLabels)
                                && router.identity_completion() == IdentityCompletion::MergeInputs
                        }))
                })
                .unwrap(),
            "{query}: expected canonical label collection"
        );
    }

    /// A direct float window whose table splits series across regions, or whose routes do not
    /// prove whole series, keeps the raw source reassembly: the window sits above a
    /// `RawSeriesSource` and no evaluated-frame producer is built.
    #[tokio::test]
    async fn test_direct_float_window_on_split_or_unproved_routes_keeps_the_raw_source() {
        let options = crate::options::QueryOptions {
            experimental_native_promql: true,
            ..Default::default()
        };
        let (engine, _, _) = create_routed_promql_test_engine(options).await;
        let query_ctx = native_promql_query_ctx();
        for target in ["split_metric", "ts_routed_metric"] {
            let mut queries = direct_float_window_queries(target)
                .into_iter()
                .map(|(query, _)| query)
                .collect::<Vec<_>>();
            queries.push(format!("clamp_min(rate({target}[5m]), 0.08)"));
            queries.push(format!("abs(rate({target}[5m]))"));
            queries.push(format!("clamp_max(rate({target}[5m]), 0.08)"));
            queries.push(format!("clamp_min(increase({target}[5m]), 0.08)"));
            for query in queries {
                let plan = plan_remote_native_promql(&engine, &query_ctx, &query).await;
                let display = plan.display_indent().to_string();
                let fused = fused_series_nodes(&plan);
                assert_eq!(1, fused.len(), "{query}: {display}");
                assert_eq!(
                    promql::extension_plan::FusedOutputFormat::PlainRows,
                    fused[0].format(),
                    "{query}: {display}"
                );
                let children = fused[0].children();
                assert_eq!(1, children.len(), "{query}: {display}");
                let LogicalPlan::Extension(extension) = &children[0] else {
                    panic!("{query}: the window reads a raw source: {display}");
                };
                assert!(
                    extension
                        .node
                        .as_any()
                        .is::<promql::extension_plan::RawSeriesSource>(),
                    "{query}: the window reads a raw source: {display}"
                );
            }
        }
    }

    /// A plain MITO table whose metadata splits on a field but whose single-region route proves
    /// every series stays together folds its splittable aggregate as a `Partial` over the bare
    /// scan on the region.
    #[tokio::test]
    async fn test_native_plain_mito_single_region_route_folds_partial_on_bare_scan() {
        use promql::native::plan::AggregateStage;

        let (engine, _, _) = create_routed_promql_test_engine(crate::options::QueryOptions {
            experimental_native_promql: true,
            ..Default::default()
        })
        .await;
        let query_ctx = native_promql_query_ctx();
        let query = "sum by (tag_0) (rate(single_region_metric[5m]))";
        let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
        let display = plan.display_indent().to_string();
        assert!(!display.contains("RawSeriesSource"), "{query}: {display}");
        let partial = fused_series_nodes(&plan)
            .into_iter()
            .find(|node| fused_stage(node, AggregateStage::Partial))
            .unwrap_or_else(|| panic!("{query}: the region folds a `Partial`: {display}"));
        assert!(
            matches!(partial.children(), [LogicalPlan::TableScan(_)]),
            "{query}: the `Partial` reads the bare scan: {display}"
        );
        let physical = engine
            .engine_state()
            .session_state()
            .create_physical_plan(&plan)
            .await
            .unwrap_or_else(|error| panic!("{query}: physical planning failed: {error}"));
        let mut wires = Vec::new();
        physical
            .apply(|node| {
                if node
                    .downcast_ref::<crate::dist_plan::MergeScanExec>()
                    .is_some()
                {
                    wires.push(frame_content(node, query));
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(wires, [FrameContent::AggregateState], "{query}");
    }

    /// Plans `query` on `engine` over `[0, 10]` at a 5 s step with a 300 s lookback,
    /// with the native route requested.
    async fn plan_remote_native_promql(
        engine: &QueryEngineRef,
        query_ctx: &QueryContextRef,
        query: &str,
    ) -> LogicalPlan {
        let stmt = QueryLanguageParser::parse_promql(
            &PromQuery {
                query: query.to_string(),
                start: "0".to_string(),
                end: "10".to_string(),
                step: "5s".to_string(),
                lookback: "300s".to_string(),
                alias: None,
            },
            query_ctx,
        )
        .unwrap();
        engine
            .planner()
            .plan(&stmt, query_ctx.clone())
            .await
            .unwrap()
    }

    fn frame_content(physical: &Arc<dyn ExecutionPlan>, query: &str) -> FrameContent {
        SeriesFrameDeclaration::parse(physical.schema().as_ref())
            .unwrap_or_else(|error| panic!("{query}: frame declaration: {error}"))
            .content()
    }

    /// The regional `topk` candidates a plan holds: a ranking of a bare scan's evaluated
    /// per-series prefix, not the global ranking over the merged candidate frame.
    fn topk_candidates(plan: &LogicalPlan) -> Vec<&promql::extension_plan::FusedSeries> {
        use promql::extension_plan::FusedOutputFormat;
        use promql::native::plan::{BoundVectorOp, NativeExpr};

        fused_series_nodes(plan)
            .into_iter()
            .filter(|fused| {
                matches!(
                    &fused.tree().root().expr,
                    NativeExpr::Vector {
                        input,
                        op: BoundVectorOp::TopK { .. },
                    } if !matches!(input.expr, NativeExpr::Input(_))
                ) && matches!(fused.children(), [LogicalPlan::TableScan(_)])
                    && fused.format() == FusedOutputFormat::SeriesFrame
            })
            .collect()
    }

    /// A plan is shaped on the routes and table layout logical planning read. If
    /// physical planning reads a route layout that no longer matches, the plan is
    /// refused with `RequestOutdated` for native PromQL and ordinary SQL alike,
    /// instead of aggregating or scanning a stale set of regions. A missing route
    /// still fails the region-local plan rather than planning it locally.
    #[tokio::test]
    async fn test_native_regional_partial_rechecks_routes_at_physical_planning() {
        use common_error::ext::{ErrorExt, RetryHint};
        use common_error::status_code::StatusCode;
        use common_meta::instruction::CacheIdent;
        use common_meta::key::table_route::{TableRouteKey, TableRouteValue};
        use common_meta::key::{MetadataKey, MetadataValue};
        use common_meta::kv_backend::KvBackend;
        use common_meta::rpc::store::PutRequest;
        use datatypes::value::Value;
        use partition::expr::col;

        let (engine, backend, routes) =
            create_routed_promql_test_engine(crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            })
            .await;
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string())
                .build(),
        );
        let mut plans = Vec::new();
        for query in [
            "sum(rerouted_metric)",
            "topk(1, rerouted_metric)",
            "rate(rerouted_metric[5m])",
            "clamp_min(rate(rerouted_metric[5m]), 0.08)",
            "abs(rate(rerouted_metric[5m]))",
            "clamp_max(rate(rerouted_metric[5m]), 0.08)",
            "clamp_min(increase(rerouted_metric[5m]), 0.08)",
            "increase(rerouted_metric[5m])",
        ] {
            let stmt = QueryLanguageParser::parse_promql(
                &PromQuery {
                    query: query.to_string(),
                    start: "300".to_string(),
                    end: "300".to_string(),
                    step: "1s".to_string(),
                    lookback: "300s".to_string(),
                    alias: None,
                },
                &query_ctx,
            )
            .unwrap();
            let plan = engine
                .planner()
                .plan(&stmt, query_ctx.clone())
                .await
                .unwrap();
            assert!(
                !plan
                    .display_indent()
                    .to_string()
                    .contains("RawSeriesSource"),
                "{query}: {}",
                plan.display_indent()
            );
            plans.push((query, plan));
        }
        let topk_stmt = QueryLanguageParser::parse_promql(
            &PromQuery {
                query: "topk(1, rate(rerouted_metric[5m]))".to_string(),
                start: "300".to_string(),
                end: "300".to_string(),
                step: "1s".to_string(),
                lookback: "300s".to_string(),
                alias: None,
            },
            &query_ctx,
        )
        .unwrap();
        let topk_plan = engine
            .planner()
            .plan(&topk_stmt, query_ctx.clone())
            .await
            .unwrap();
        assert_eq!(
            1,
            topk_candidates(&topk_plan).len(),
            "{}",
            topk_plan.display_indent()
        );
        let sql_stmt = QueryLanguageParser::parse_sql(
            "SELECT tag_0, timestamp, field_0 FROM rerouted_metric",
            &query_ctx,
        )
        .unwrap();
        let sql_plan = engine
            .planner()
            .plan(&sql_stmt, query_ctx.clone())
            .await
            .unwrap();
        let state = engine.engine_state().session_state();
        for (query, plan) in &plans {
            state
                .create_physical_plan(plan)
                .await
                .unwrap_or_else(|error| panic!("{query}: {error}"));
        }
        let topk = state.create_physical_plan(&topk_plan).await.unwrap();
        let mut wires = Vec::new();
        topk.apply(|node| {
            if node
                .downcast_ref::<crate::dist_plan::MergeScanExec>()
                .is_some()
            {
                let frame = SeriesFrameDeclaration::parse(node.schema().as_ref()).unwrap();
                wires.push(frame.content());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(wires, [FrameContent::Evaluated]);
        state.create_physical_plan(&sql_plan).await.unwrap();

        let split_by_time = TableRouteValue::physical(vec![
            test_region_route(1029, 1, Some(col("timestamp").lt(Value::Int64(150_000)))),
            test_region_route(1029, 2, Some(col("timestamp").gt_eq(Value::Int64(150_000)))),
        ]);
        backend
            .put(
                PutRequest::new()
                    .with_key(TableRouteKey::new(1029).to_bytes())
                    .with_value(split_by_time.try_as_raw_value().unwrap()),
            )
            .await
            .unwrap();
        routes
            .invalidate(&[CacheIdent::TableId(1029)])
            .await
            .unwrap();

        for (query, plan) in &plans {
            let error =
                crate::error::Error::from(state.create_physical_plan(plan).await.unwrap_err());
            assert_eq!(
                error.status_code(),
                StatusCode::RequestOutdated,
                "{query}: {error}"
            );
            assert_eq!(error.retry_hint(), RetryHint::Retryable, "{query}: {error}");
        }
        for plan in [&topk_plan, &sql_plan] {
            let error =
                crate::error::Error::from(state.create_physical_plan(plan).await.unwrap_err());
            assert_eq!(error.status_code(), StatusCode::RequestOutdated, "{error}");
            assert_eq!(error.retry_hint(), RetryHint::Retryable, "{error}");
        }

        backend
            .delete(&TableRouteKey::new(1029).to_bytes(), false)
            .await
            .unwrap();
        routes
            .invalidate(&[CacheIdent::TableId(1029)])
            .await
            .unwrap();
        for (query, plan) in &plans {
            let error = state.create_physical_plan(plan).await.unwrap_err();
            assert!(
                error.to_string().contains("Partition rule manager error"),
                "{query}: {error}"
            );
        }
    }

    /// A single-source prefix ranks per region as a `topk` candidate, and the
    /// matching global ranking consumes the candidate frame before `sum`; a route that splits a
    /// series across regions ranks raw fragments with no candidate frame.
    #[tokio::test]
    async fn test_native_topk_candidate_placement_requires_proven_whole_series_routes() {
        use promql::native::plan::{BoundVectorOp, NativeExpr};

        let (engine, _, _) = create_routed_promql_test_engine(crate::options::QueryOptions {
            experimental_native_promql: true,
            ..Default::default()
        })
        .await;
        let query_ctx = native_promql_query_ctx();
        for (query, under_sum, candidates_expected, sourced) in [
            ("sum(topk(1, abs(some_metric)))", true, true, false),
            ("topk(2, rate(some_metric[5m]))", false, true, false),
            ("sum(topk(1, abs(ts_routed_metric)))", true, false, true),
            ("topk(2, rate(ts_routed_metric[5m]))", false, false, true),
            (
                r#"topk(1, abs(label_join(some_metric, "l", "-", "tag_0")))"#,
                false,
                false,
                false,
            ),
        ] {
            let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
            let display = plan.display_indent().to_string();
            assert_eq!(
                display.contains("RawSeriesSource"),
                sourced,
                "{query}: {display}"
            );
            let candidates = topk_candidates(&plan);
            let fused = fused_series_nodes(&plan);
            let root = fused[0].tree().root();
            if !candidates_expected {
                assert!(
                    candidates.is_empty(),
                    "{query}: no isolated regional ranking candidate: {display}"
                );
                if !sourced {
                    assert!(
                        matches!(&root.expr, NativeExpr::Vector { input, op: BoundVectorOp::TopK { .. } }
                            if matches!(input.expr, NativeExpr::Input(_))),
                        "{query}: the frontend ranks the regional frame: {display}"
                    );
                }
                continue;
            }
            let [candidate] = candidates.as_slice() else {
                panic!("{query}: the region runs one topk candidate: {display}");
            };
            let NativeExpr::Vector { op, .. } = &candidate.tree().root().expr else {
                unreachable!("topk_candidates matched a ranking");
            };
            // A statement over one source reads the one frame its cut replaces, so its own ranking
            // is the candidate's one consumer.
            let global = match (&root.expr, under_sum) {
                (NativeExpr::Aggregate { input, .. }, true) => &input.expr,
                (expr, false) => expr,
                _ => panic!("{query}: sum stays above the ranking: {display}"),
            };
            assert!(
                matches!(
                    global,
                    NativeExpr::Vector { op: global_op, input }
                        if global_op == op && matches!(input.expr, NativeExpr::Input(_))
                ),
                "{query}: the matching global ranking reads the candidate frame: {display}"
            );
        }
    }

    /// A ranking composed with another operand runs on the region that reads its own source,
    /// whichever side of the composition it is written on, and the frontend keeps one ranking over
    /// the frames it publishes.
    ///
    /// The candidate's frame is ranked by a stage of its own: that stage is the candidate's one
    /// consumer, the pairing the dist planner proves before it moves a candidate below a merge
    /// scan. A route that does not prove the series whole, or an input the ranking cannot carry,
    /// keeps the ranking in the frontend and nothing in a region.
    #[tokio::test]
    async fn test_native_topk_candidate_ranks_a_composed_statement_on_the_regions() {
        use promql::native::plan::{AggregateStage, NativeExpr};

        let (engine, _, _) = create_routed_promql_test_engine(crate::options::QueryOptions {
            experimental_native_promql: true,
            ..Default::default()
        })
        .await;
        let query_ctx = native_promql_query_ctx();
        for (query, on_left) in [
            (
                "topk(5, rate(some_metric[5m])) / \
                 on(tag_0) group_left() sum by(tag_0)(rate(other_metric[5m]))",
                true,
            ),
            (
                "sum by(tag_0)(rate(other_metric[5m])) / \
                 on(tag_0) group_right() topk(5, rate(some_metric[5m]))",
                false,
            ),
        ] {
            let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
            let display = plan.display_indent().to_string();
            // The other operand keeps the placement it would have alone: its fold exports
            // `Partial` state from the region that reads it, and the frontend folds the `Final`.
            let statement = fused_series_nodes(&plan)
                .first()
                .copied()
                .unwrap_or_else(|| panic!("{query}: {display}"));
            let other = statement
                .children()
                .iter()
                .find(|child| {
                    !fused_series_nodes(child).into_iter().any(|fused| {
                        matches!(&fused.tree().root().expr,
                            NativeExpr::Vector { input, .. }
                                if matches!(input.expr, NativeExpr::Input(_)))
                    })
                })
                .unwrap_or_else(|| {
                    panic!("{query}: the match reads the other side's frame: {display}")
                });
            let (final_node, partial) = side_state_split(other, query, "the other side", &display);
            assert!(
                fused_stage(final_node, AggregateStage::Final),
                "{query}: the other side answers the `Final` stage: {display}"
            );
            assert!(
                fused_stage(partial, AggregateStage::Partial),
                "{query}: the other side exports `Partial` state from its region: {display}"
            );
            let analyzed = analyzed_plan(plan);
            let (candidate, stage) = regional_candidate(&analyzed).unwrap_or_else(|| {
                panic!(
                    "{query}: the region ranks one candidate: {}",
                    analyzed.display_indent()
                )
            });
            // The region ranks the window it reads, not the window alone.
            assert!(
                matches!(
                    &candidate.tree().root().expr,
                    NativeExpr::Vector { input, .. }
                        if matches!(&input.expr, NativeExpr::Window { input, .. }
                            if matches!(input.expr, NativeExpr::Input(_)))
                ),
                "{query}: the region ranks its own window: {}",
                candidate.tree()
            );
            // The stage is the candidate's one consumer, and it keeps the candidate's ranking.
            assert!(
                matches!(
                    &stage.tree().root().expr,
                    NativeExpr::Vector { op: global, input }
                        if matches!(&input.expr, NativeExpr::Input(bound) if bound.source_index == 0)
                            && matches!(&candidate.tree().root().expr,
                                NativeExpr::Vector { op, .. } if op == global)
                ),
                "{query}: the frontend keeps the statement's ranking: {display}"
            );
            // The statement's own tree reads that frame instead of ranking it again, on the side
            // the query wrote.
            let root = fused_series_nodes(&analyzed)
                .first()
                .copied()
                .unwrap_or_else(|| panic!("{query}: {display}"));
            let NativeExpr::Binary { left, right, .. } = &root.tree().root().expr else {
                panic!("{query}: the statement's operands are one match: {display}");
            };
            let ranked = if on_left { left } else { right };
            assert!(
                !root
                    .tree()
                    .root()
                    .any(&|node| matches!(&node.expr, NativeExpr::Vector { .. })),
                "{query}: the ranking runs in its own stage: {display}"
            );
            let NativeExpr::Input(bound) = &ranked.expr else {
                panic!("{query}: the match reads the ranked frame: {display}");
            };
            let producing = root
                .children()
                .get(bound.source_index)
                .unwrap_or_else(|| panic!("{query}: the ranked frame is a root child: {display}"));
            let consumed = fused_series_nodes(producing).into_iter().next();
            assert!(
                consumed.is_some_and(|fused| std::ptr::eq(fused, stage)),
                "{query}: the ranking stage is the operand the query ranked: {display}"
            );
        }
        // Rewriting an existing label requires a merge only on the rewritten operand.
        let ranked = "topk(5, rate(some_metric[5m]))";
        let rewritten =
            r#"sum by(tag_0)(label_replace(other_metric, "tag_0", "x", "tag_0", "(.*)"))"#;
        for query in [
            format!("{ranked} / on(tag_0) group_left() {rewritten}"),
            format!("{rewritten} / on(tag_0) group_right() {ranked}"),
        ] {
            let plan = plan_remote_native_promql(&engine, &query_ctx, &query).await;
            let analyzed = analyzed_plan(plan);
            assert!(
                fused_series_nodes(&analyzed).iter().any(|stage| stage
                    .tree()
                    .root()
                    .any(&|node| matches!(node.expr, NativeExpr::Merge { .. }))),
                "{query}: missing canonical merge: {}",
                analyzed.display_indent()
            );
            let (candidate, stage) = regional_candidate(&analyzed).unwrap_or_else(|| {
                panic!(
                    "{query}: missing regional ranking: {}",
                    analyzed.display_indent()
                )
            });
            assert!(
                promql::native::plan::paired_candidate_ranking(
                    candidate.tree().root(),
                    stage.tree().root()
                ),
                "{query}: missing matching global ranking"
            );
        }
        for query in [
            "topk(5, rate(ts_routed_metric[5m])) / \
             on(tag_0) group_left() sum by(tag_0)(rate(other_metric[5m]))",
            r#"topk(5, label_join(some_metric, "l", "-", "tag_0")) / on(tag_0) group_left() sum by(tag_0)(rate(other_metric[5m]))"#,
        ] {
            let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
            let analyzed = analyzed_plan(plan);
            assert!(
                regional_candidate(&analyzed).is_none(),
                "{query}: no ranking runs below a merge scan: {}",
                analyzed.display_indent()
            );
        }
    }

    /// `plan` with the distributed analyzer applied, which is where a candidate becomes a region's
    /// work: only the pairing proof moves one below its merge scan.
    fn analyzed_plan(plan: LogicalPlan) -> LogicalPlan {
        datafusion_optimizer::analyzer::AnalyzerRule::analyze(
            &crate::dist_plan::DistPlannerAnalyzer::default(),
            plan,
            &datafusion_common::config::ConfigOptions::default(),
        )
        .expect("the distributed analyzer accepts the plan")
    }

    /// The candidate a plan runs in a region, and the ranking stage that consumes its frame: the
    /// stage's only child is the merge scan the candidate is the input of.
    fn regional_candidate(
        plan: &LogicalPlan,
    ) -> Option<(
        &promql::extension_plan::FusedSeries,
        &promql::extension_plan::FusedSeries,
    )> {
        use promql::native::plan::{BoundVectorOp, NativeExpr};

        let stage = fused_series_nodes(plan).into_iter().find(|fused| {
            matches!(&fused.tree().root().expr,
                NativeExpr::Vector { op: BoundVectorOp::TopK { .. }, input }
                    if matches!(input.expr, NativeExpr::Input(_)))
                && matches!(fused.children(), [LogicalPlan::Extension(extension)]
                    if extension.node.as_any().is::<crate::dist_plan::MergeScanLogicalPlan>())
        })?;
        let [LogicalPlan::Extension(merge)] = stage.children() else {
            return None;
        };
        let merge = merge
            .node
            .as_any()
            .downcast_ref::<crate::dist_plan::MergeScanLogicalPlan>()?;
        let candidate = fused_series_nodes(merge.input())
            .into_iter()
            .find(|fused| {
                matches!(&fused.tree().root().expr,
                    NativeExpr::Vector { input, .. } if !matches!(input.expr, NativeExpr::Input(_)))
            })?;
        Some((candidate, stage))
    }

    /// A selector that matches no metric table answers nothing, and the rest of the statement still
    /// places: the proven side evaluates its window where its samples are read, and the empty side
    /// folds in the frontend over the typed empty input.
    ///
    /// A typed empty input reads no rows, so it has no source to run a `Partial` above. A state
    /// boundary taken for it cannot be built, which used to drop every cut of the statement with
    /// it and leave the window above the regions.
    #[tokio::test]
    async fn test_native_match_with_a_typed_empty_side_keeps_the_window_on_the_regions() {
        use promql::native::plan::NativeExpr;

        let (engine, _, _) = create_routed_promql_test_engine(crate::options::QueryOptions {
            experimental_native_promql: true,
            ..Default::default()
        })
        .await;
        let query_ctx = native_promql_query_ctx();
        let query = "rate(some_metric[5m]) * on(tag_0) group_left() max by(tag_0)(missing_metric)";
        let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
        let display = plan.display_indent().to_string();
        assert!(!display.contains("RawSeriesSource"), "{query}: {display}");
        let window = fused_series_nodes(&plan).into_iter().find(|fused| {
            matches!(
                &fused.tree().root().expr,
                NativeExpr::Window { input, op }
                    if matches!(input.expr, NativeExpr::Input(_))
                        && std::mem::discriminant(&op.function)
                            == std::mem::discriminant(&promql::range_eval::RangeFunction::Rate)
            )
        });
        let window =
            window.unwrap_or_else(|| panic!("{query}: the region evaluates the window: {display}"));
        assert!(
            matches!(window.children(), [LogicalPlan::TableScan(_)]),
            "{query}: the window reads the bare scan: {display}"
        );
        assert!(
            logical_plan_nodes(&plan)
                .into_iter()
                .any(|node| matches!(node, LogicalPlan::EmptyRelation(_))),
            "{query}: the empty side reads the empty relation: {display}"
        );
        assert!(
            fused_series_nodes(&plan)
                .into_iter()
                .all(|fused| !fused.reads_aggregate_state()),
            "{query}: no side exports aggregate state: {display}"
        );
    }

    fn fused_node(plan: &LogicalPlan) -> Option<&promql::extension_plan::FusedSeries> {
        match plan {
            LogicalPlan::Extension(extension) => extension
                .node
                .as_any()
                .downcast_ref::<promql::extension_plan::FusedSeries>(
            ),
            _ => None,
        }
    }

    fn fused_stage(
        fused: &promql::extension_plan::FusedSeries,
        stage: promql::native::plan::AggregateStage,
    ) -> bool {
        matches!(
            &fused.tree().root().expr,
            promql::native::plan::NativeExpr::Aggregate { op, .. } if op.stage == stage
        )
    }

    /// The `Final` node one side of a composed statement reads, and the state producer below it.
    fn side_state_split<'a>(
        child: &'a LogicalPlan,
        query: &str,
        side: &str,
        display: &str,
    ) -> (
        &'a promql::extension_plan::FusedSeries,
        &'a promql::extension_plan::FusedSeries,
    ) {
        let final_node = fused_node(child)
            .unwrap_or_else(|| panic!("{query}: {side} reads no frame: {display}"));
        let [partial_plan] = final_node.children() else {
            panic!("{query}: {side} `Final` reads one state producer: {display}");
        };
        let partial = fused_node(partial_plan)
            .unwrap_or_else(|| panic!("{query}: {side} reads no state producer: {display}"));
        (final_node, partial)
    }

    /// Each fold either side of a binary is a subtree of its own: both prove the routes of their
    /// own scan, push their own `Partial` state from the regions, and publish the `Final` frame
    /// the frontend matches by label.
    #[tokio::test]
    async fn test_native_subtree_aggregates_push_each_side() {
        use promql::native::plan::{AggregateStage, NativeExpr};
        use promql::vector_match::BinaryOp;

        let (engine, _backend, _routes) =
            create_routed_promql_test_engine(crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            })
            .await;
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string())
                .build(),
        );
        // `expect_scale` comes from the statement, not from the plan: a plan that drops the
        // multiplication, or adds one, fails instead of deciding what the test checks.
        for (query, expect_scale) in [
            (
                "sum by (tag_0) (rate(some_metric[5m])) / sum by (tag_0) (rate(other_metric[5m]))",
                false,
            ),
            (
                "sum by (tag_0) (rate(some_metric[5m])) / \
                 sum by (tag_0) (rate(other_metric[5m])) * 100",
                true,
            ),
        ] {
            let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
            let display = plan.display_indent().to_string();
            let root = fused_series_nodes(&plan)
                .first()
                .copied()
                .unwrap_or_else(|| panic!("{query}: {display}"));
            let NativeExpr::Binary {
                left,
                right,
                matching,
            } = &root.tree().root().expr
            else {
                panic!("{query}: the root matches the two frames: {display}");
            };
            // A scalar beside the match broadcasts in the frame that already matches the two
            // sides: it scales the matched value in place and reads no frame of its own.
            let (left, right, matching) = if expect_scale {
                assert_eq!(
                    BinaryOp::Mul,
                    matching.op,
                    "{query}: the statement multiplies the match: {display}"
                );
                assert!(
                    matches!(&right.expr, NativeExpr::Scalar(scalar) if scalar.value == 100.0),
                    "{query}: `* 100` scales the matched value with the scalar on the right: \
                     {display}"
                );
                let NativeExpr::Binary {
                    left,
                    right,
                    matching,
                } = &left.expr
                else {
                    panic!("{query}: the scaled value is the match of the two sides: {display}");
                };
                (left, right, matching)
            } else {
                (left, right, matching)
            };
            assert_eq!(
                BinaryOp::Div,
                matching.op,
                "{query}: the match divides the two sides: {display}"
            );
            assert!(
                matches!(left.expr, NativeExpr::Input(_))
                    && matches!(right.expr, NativeExpr::Input(_)),
                "{query}: the match reads the two side frames: {display}"
            );
            let [left_plan, right_plan] = root.children() else {
                panic!("{query}: the root reads the two frames: {display}");
            };
            for (side, child, metric) in [
                ("left", left_plan, "some_metric"),
                ("right", right_plan, "other_metric"),
            ] {
                let (final_node, partial) = side_state_split(child, query, side, &display);
                assert!(
                    final_node.reads_aggregate_state()
                        && fused_stage(final_node, AggregateStage::Final),
                    "{query}: {side} answers the `Final` stage: {display}"
                );
                assert!(
                    fused_stage(partial, AggregateStage::Partial),
                    "{query}: {side} answers the `Partial` stage: {display}"
                );
                assert_eq!(
                    Some(metric),
                    partial.binding().metric_name.as_deref(),
                    "{query}: {side} folds its own metric: {display}"
                );
                let [scan] = partial.children() else {
                    panic!("{query}: {side} `Partial` reads one input: {display}");
                };
                // The routes keep each series in one region, so the region folds the prefix itself.
                assert!(
                    matches!(scan, LogicalPlan::TableScan(_)),
                    "{query}: {side} `Partial` reads the bare scan: {display}"
                );
            }
            let expression = promql_parser::parser::parse(query).unwrap().to_string();
            assert_eq!(
                vec!["timestamp", expression.as_str(), "tag_0", "__name__"],
                plan.schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                "{query}: {display}"
            );
        }
    }

    /// A side whose routes may split a series keeps its raw source merging the fragments above
    /// the regions, while the other side folds on the regions: each subtree decides its own
    /// placement, and neither answer changes.
    ///
    /// A fold above the match reads both answers, so one operand's unproven routes decide that
    /// operand's placement alone: the count stays above the match instead of refusing the whole
    /// tree.
    #[tokio::test]
    async fn test_native_subtree_aggregates_fall_back_per_side() {
        use promql::native::plan::{AggregateKind, AggregateStage, NativeExpr};
        use promql::vector_match::BinaryOp;

        let (engine, _backend, _routes) =
            create_routed_promql_test_engine(crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            })
            .await;
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string())
                .build(),
        );
        for (query, pushed_side_reads_a_scan) in [
            // `ts_routed_metric` is partitioned by `tag_0` in its metadata, but its routes split
            // each series by time: the right side's fragments merge above the regions.
            (
                "sum by (tag_0) (rate(some_metric[5m])) / sum by (tag_0) (rate(ts_routed_metric[5m]))",
                [true, false],
            ),
            // `split_metric` is partitioned on a field, so a series spans regions on the left.
            (
                "sum by (tag_0) (rate(split_metric[5m])) / sum by (tag_0) (rate(some_metric[5m]))",
                [false, true],
            ),
        ] {
            let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
            let display = plan.display_indent().to_string();
            let root = fused_series_nodes(&plan)
                .first()
                .copied()
                .unwrap_or_else(|| panic!("{query}: {display}"));
            let [left_plan, right_plan] = root.children() else {
                panic!("{query}: the root reads the two frames: {display}");
            };
            for (side, child, reads_a_scan) in [
                ("left", left_plan, pushed_side_reads_a_scan[0]),
                ("right", right_plan, pushed_side_reads_a_scan[1]),
            ] {
                let (final_node, partial) = side_state_split(child, query, side, &display);
                assert!(
                    fused_stage(final_node, AggregateStage::Final),
                    "{query}: {side} answers the `Final` stage: {display}"
                );
                assert!(
                    fused_stage(partial, AggregateStage::Partial),
                    "{query}: {side} answers the `Partial` stage: {display}"
                );
                let [input] = partial.children() else {
                    panic!("{query}: {side} `Partial` reads one input: {display}");
                };
                assert_eq!(
                    reads_a_scan,
                    matches!(input, LogicalPlan::TableScan(_)),
                    "{query}: {side} keeps the fragment-merge of its own routes: {display}"
                );
            }
        }

        let query = "count(sum by (tag_0) (rate(some_metric[5m])) / \
                     sum by (tag_0) (rate(ts_routed_metric[5m])))";
        let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
        let display = plan.display_indent().to_string();
        // The count folds the matched value, so the statement keeps the whole tree: the match may
        // publish a frame of its own below the count, which this walk follows instead of pinning
        // how many frames the statement's width adds.
        let folds_count = |fused: &promql::extension_plan::FusedSeries| {
            fused.tree().root().any(&|node| {
                matches!(&node.expr, NativeExpr::Aggregate { op, .. }
                    if op.kind == AggregateKind::Count && op.stage == AggregateStage::Complete)
            })
        };
        let divides = |fused: &promql::extension_plan::FusedSeries| {
            fused.tree().root().any(&|node| {
                matches!(&node.expr, NativeExpr::Binary { left, right, matching }
                    if matching.op == BinaryOp::Div
                        && matches!(left.expr, NativeExpr::Input(_))
                        && matches!(right.expr, NativeExpr::Input(_)))
            })
        };
        let root = fused_series_nodes(&plan)
            .first()
            .copied()
            .unwrap_or_else(|| panic!("{query}: {display}"));
        assert!(
            folds_count(root),
            "{query}: the count folds the two sides' answers: {display}"
        );
        let mut matched = root;
        while !divides(matched) {
            let [child] = matched.children() else {
                panic!("{query}: the count reads the match of the two sides: {display}");
            };
            matched = fused_node(child)
                .unwrap_or_else(|| panic!("{query}: the match publishes a frame: {display}"));
        }
        let [left_plan, right_plan] = matched.children() else {
            panic!("{query}: the match reads the two frames: {display}");
        };
        for (side, child, reads_a_scan) in [("left", left_plan, true), ("right", right_plan, false)]
        {
            let (final_node, partial) = side_state_split(child, query, side, &display);
            assert!(
                final_node.reads_aggregate_state()
                    && fused_stage(final_node, AggregateStage::Final),
                "{query}: {side} answers the `Final` stage: {display}"
            );
            assert!(
                fused_stage(partial, AggregateStage::Partial),
                "{query}: {side} answers the `Partial` stage: {display}"
            );
            let [input] = partial.children() else {
                panic!("{query}: {side} `Partial` reads one input: {display}");
            };
            assert_eq!(
                reads_a_scan,
                matches!(input, LogicalPlan::TableScan(_)),
                "{query}: {side} folds where its series are read: {display}"
            );
            if !reads_a_scan {
                assert!(
                    matches!(input, LogicalPlan::Extension(extension)
                        if extension.node.as_any().is::<promql::extension_plan::RawSeriesSource>()),
                    "{query}: {side} folds the raw source of its own routes: {display}"
                );
            }
            assert!(
                fused_series_nodes(child)
                    .into_iter()
                    .all(|fused| !folds_count(fused)),
                "{query}: the count stays above the match, not in {side}: {display}"
            );
        }
    }

    /// A whole-series sibling ships evaluated frames while a split sibling ships raw frames and
    /// evaluates its window on the frontend; the statement names the first operand's time column.
    #[tokio::test]
    async fn test_native_operand_windows_place_by_table_routes() {
        let (engine, _backend, _routes) =
            create_routed_promql_test_engine(crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            })
            .await;
        let query_ctx = native_promql_query_ctx();
        for (query, expected_time, expected_wires, mixed_frontend_root) in [
            (
                "abs(clamp_min(rate(some_metric[5m]), 0)) / rate(split_ts_metric[5m])",
                "timestamp",
                vec![(999, FrameContent::Evaluated), (1030, FrameContent::Raw)],
                false,
            ),
            (
                "rate(split_ts_metric[5m]) / abs(clamp_min(rate(some_metric[5m]), 0))",
                "ts",
                vec![(999, FrameContent::Evaluated), (1030, FrameContent::Raw)],
                false,
            ),
            (
                "abs(rate(some_metric[5m]) / on(tag_0, tag_1) rate(other_metric[5m]))",
                "timestamp",
                vec![(999, FrameContent::Evaluated); 2],
                false,
            ),
            (
                "rate(some_metric[5m]) / quantile_over_time(time() / 120, split_metric[5m])",
                "timestamp",
                vec![(999, FrameContent::Evaluated), (1026, FrameContent::Raw)],
                true,
            ),
            (
                "quantile_over_time(time() / 120, split_metric[5m]) / rate(some_metric[5m])",
                "timestamp",
                vec![(999, FrameContent::Evaluated), (1026, FrameContent::Raw)],
                true,
            ),
            (
                "rate(some_metric[5m]) / quantile_over_time(time() / 120, split_ts_metric[5m])",
                "timestamp",
                vec![(999, FrameContent::Evaluated), (1030, FrameContent::Raw)],
                true,
            ),
            (
                "quantile_over_time(time() / 120, split_ts_metric[5m]) / rate(some_metric[5m])",
                "ts",
                vec![(999, FrameContent::Evaluated), (1030, FrameContent::Raw)],
                true,
            ),
        ] {
            let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
            let physical = engine
                .engine_state()
                .session_state()
                .create_physical_plan(&plan)
                .await
                .unwrap_or_else(|error| panic!("{query}: physical planning failed: {error}"));
            let mut wires = Vec::new();
            let mut frontend_roots = Vec::new();
            physical
                .apply(|node| {
                    if let Some(fused) =
                        node.downcast_ref::<promql::extension_plan::FusedSeriesExec>()
                        && !fused.hands_over_series()
                        && fused.children().len() == 2
                    {
                        frontend_roots.push(
                            fused
                                .children()
                                .iter()
                                .map(|child| frame_content(child, query))
                                .collect::<Vec<_>>(),
                        );
                    }
                    if let Some(merge) = node.downcast_ref::<crate::dist_plan::MergeScanExec>() {
                        let regions = merge.regions();
                        assert!(!regions.is_empty(), "{query}: a merge scan reads regions");
                        let table = regions[0].table_id();
                        assert!(
                            regions.iter().all(|region| region.table_id() == table),
                            "{query}: one merge scan reads one table"
                        );
                        wires.push((table, frame_content(node, query)));
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            wires.sort_by_key(|(table, _)| *table);
            assert_eq!(
                expected_wires, wires,
                "{query}: merge scan wire content by table"
            );
            let root_contents = frontend_roots.first().unwrap_or_else(|| {
                panic!("{query}: the division runs on the frontend: {physical:?}")
            });
            if mixed_frontend_root {
                assert!(
                    root_contents.contains(&FrameContent::Raw)
                        && root_contents.contains(&FrameContent::Evaluated),
                    "{query}: the frontend root mixes raw and evaluated frames: {root_contents:?}"
                );
            }
            assert_eq!(
                expected_time,
                plan.schema().field(0).name().as_str(),
                "{query}: statement time column"
            );
        }
    }

    /// A nested three-window match keeps both frontend matching policies while every window ships
    /// evaluated from its region.
    #[tokio::test]
    async fn test_native_nested_match_keeps_frontend_policies_and_evaluated_windows() {
        use promql::extension_plan::{InputLocality, input_locality};
        use promql::native::plan::NativeExpr;
        use promql::vector_match::{BinaryOp, MatchingLabels};

        let (engine, _backend, _routes) =
            create_routed_promql_test_engine(crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            })
            .await;
        let query_ctx = native_promql_query_ctx();
        let query = "(rate(some_metric[5m]) + on(tag_0) rate(other_metric[5m])) / \
                     on(tag_1) rate(some_metric[5m])";
        let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
        let policies = fused_series_nodes(&plan)
            .into_iter()
            .filter_map(|fused| {
                let root = fused.tree().root();
                match (&root.expr, input_locality(root)) {
                    (NativeExpr::Binary { matching, .. }, InputLocality::MatchingLocal(policy)) => {
                        Some((matching.op, policy))
                    }
                    _ => None,
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(
            policies,
            [
                (BinaryOp::Div, MatchingLabels::On(vec![Arc::from("tag_1")])),
                (BinaryOp::Add, MatchingLabels::On(vec![Arc::from("tag_0")])),
            ],
            "{query}: {}",
            plan.display_indent()
        );

        let physical = engine
            .engine_state()
            .session_state()
            .create_physical_plan(&plan)
            .await
            .unwrap_or_else(|error| panic!("{query}: physical planning failed: {error}"));
        let mut wires = Vec::new();
        let mut frontend_matches = 0;
        physical
            .apply(|node| {
                if let Some(fused) = node.downcast_ref::<promql::extension_plan::FusedSeriesExec>()
                {
                    frontend_matches += usize::from(fused.children().len() == 2);
                }
                if let Some(merge) = node.downcast_ref::<crate::dist_plan::MergeScanExec>() {
                    assert_eq!(1, merge.regions().len(), "{query}: one fixture region");
                    wires.push((merge.regions()[0].table_id(), frame_content(node, query)));
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(
            vec![(999, FrameContent::Evaluated); 3],
            wires,
            "{query}: three evaluated frames from the regions"
        );
        assert_eq!(2, frontend_matches, "{query}: {physical:?}");
    }

    /// A side whose fold may not run on the regions keeps its own shape above them, while the
    /// other side still folds on the regions.
    ///
    /// A histogram's skipped-sample infos go to the collector of the process that folds it, so its
    /// `Partial` reads the merged raw source; a selector matching no table is a canonical
    /// label-set merge, which no split crosses, so that side keeps the segment it plans itself.
    #[tokio::test]
    async fn test_native_subtree_aggregates_keep_unpushed_sides_above_regions() {
        use promql::native::plan::{AggregateStage, NativeExpr};
        use promql::vector_match::BinaryOp;

        let (engine, _backend, _routes) =
            create_routed_promql_test_engine(crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            })
            .await;
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string())
                .build(),
        );
        let query = "sum by (tag_0) (hist_metric) / sum by (tag_0) (rate(some_metric[5m]))";
        let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
        let display = plan.display_indent().to_string();
        assert!(display.contains("RawSeriesSource"), "{query}: {display}");
        let root = fused_series_nodes(&plan)
            .first()
            .copied()
            .unwrap_or_else(|| panic!("{query}: {display}"));
        let [left_plan, right_plan] = root.children() else {
            panic!("{query}: the root reads the two frames: {display}");
        };
        for (side, child, folds_on_regions) in
            [("left", left_plan, false), ("right", right_plan, true)]
        {
            let (final_node, partial) = side_state_split(child, query, side, &display);
            assert!(
                fused_stage(final_node, AggregateStage::Final),
                "{query}: {side} answers the `Final` stage: {display}"
            );
            assert!(
                fused_stage(partial, AggregateStage::Partial),
                "{query}: {side} answers the `Partial` stage: {display}"
            );
            let [input] = partial.children() else {
                panic!("{query}: {side} `Partial` reads one input: {display}");
            };
            assert_eq!(
                folds_on_regions,
                matches!(input, LogicalPlan::TableScan(_)),
                "{query}: {side}: {display}"
            );
        }

        let query = "sum by (tag_0) (rate(missing_metric[5m])) / \
                     sum by (tag_0) (rate(some_metric[5m]))";
        let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
        let display = plan.display_indent().to_string();
        assert!(display.contains("EmptyRelation"), "{query}: {display}");
        let root = fused_series_nodes(&plan)
            .first()
            .copied()
            .unwrap_or_else(|| panic!("{query}: {display}"));
        // A frame's children follow `source_index`, not the order the operator reads its sides.
        let NativeExpr::Binary {
            left,
            right,
            matching,
        } = &root.tree().root().expr
        else {
            panic!("{query}: the root divides the two frames: {display}");
        };
        assert_eq!(
            BinaryOp::Div,
            matching.op,
            "{query}: the root divides the two frames: {display}"
        );
        let (left_input, right_input) = match (&left.expr, &right.expr) {
            (NativeExpr::Input(left), NativeExpr::Input(right)) => (left, right),
            _ => panic!("{query}: the division reads both side frames: {display}"),
        };
        assert_ne!(
            left_input.source_index, right_input.source_index,
            "{query}: the division reads two frames: {display}"
        );
        assert_eq!(
            2,
            root.children().len(),
            "{query}: the root reads the two frames: {display}"
        );
        let left_plan = root
            .children()
            .get(left_input.source_index)
            .unwrap_or_else(|| panic!("{query}: the empty side reads a root child: {display}"));
        let right_plan = root
            .children()
            .get(right_input.source_index)
            .unwrap_or_else(|| panic!("{query}: the proven side reads a root child: {display}"));
        let left = fused_node(left_plan).unwrap_or_else(|| panic!("{query}: {display}"));
        assert!(
            !left.reads_aggregate_state() && fused_stage(left, AggregateStage::Complete),
            "{query}: the empty side folds in the one execution it plans itself: {display}"
        );
        let [segment_plan] = left.children() else {
            panic!("{query}: the empty side folds one segment: {display}");
        };
        let segment = fused_node(segment_plan).unwrap_or_else(|| panic!("{query}: {display}"));
        assert!(
            segment.is_canonical_producer()
                && segment
                    .tree()
                    .to_string()
                    .contains("Merge: canonical label-set merge"),
            "{query}: the empty side keeps its canonical merge above the regions: {display}"
        );
        assert!(
            logical_plan_nodes(left_plan)
                .into_iter()
                .any(|node| matches!(node, LogicalPlan::EmptyRelation(_))),
            "{query}: the empty side reads the empty relation: {display}"
        );
        let (final_node, partial) = side_state_split(right_plan, query, "right", &display);
        assert!(
            fused_stage(final_node, AggregateStage::Final)
                && fused_stage(partial, AggregateStage::Partial),
            "{query}: the proven side still folds on the regions: {display}"
        );
        let [scan] = partial.children() else {
            panic!("{query}: right `Partial` reads one input: {display}");
        };
        assert!(
            matches!(scan, LogicalPlan::TableScan(_)),
            "{query}: right `Partial` reads the bare scan: {display}"
        );
    }

    /// A chain of folds the route refuses costs one composition attempt per operator, whatever
    /// hangs below it.
    ///
    /// `abs` over a histogram fold declares no field kind, so the leaf refuses the route and so
    /// does every `+` above it: both the composition and the whole-expression attempt of each
    /// level decline. Offering the composition again below the whole-expression attempt plans each
    /// level's subtree twice, which is one attempt per operator path instead of per operator.
    #[tokio::test]
    async fn test_native_subtree_aggregates_offer_each_composition_once() {
        let (engine, _backend, _routes) =
            create_routed_promql_test_engine(crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            })
            .await;
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string())
                .build(),
        );
        let mut query = "abs(sum(hist_metric))".to_string();
        let mut attempts = Vec::new();
        for _ in 0..5 {
            query = format!("{query} + sum by (tag_0) (rate(other_metric[5m]))");
            let _ = take_native_attempts();
            let _ = take_reported_decline();
            let stmt = QueryLanguageParser::parse_promql(
                &PromQuery {
                    query: query.clone(),
                    start: "0".to_string(),
                    end: "10".to_string(),
                    step: "5s".to_string(),
                    lookback: "300s".to_string(),
                    alias: None,
                },
                &query_ctx,
            )
            .unwrap();
            let error = engine
                .planner()
                .plan(&stmt, query_ctx.clone())
                .await
                .expect_err("the native route refuses a fold with no field kind");
            assert_eq!(
                Some("root_declares_no_field_kind"),
                take_reported_decline(),
                "`{query}` reports the cause its composition gives: {error}"
            );
            attempts.push(take_native_attempts());
        }
        assert_eq!(
            vec![2, 3, 4, 5, 6],
            attempts,
            "one native attempt per operator above the refused leaf"
        );
    }

    /// General binary placement runs whole in the regions when its matching signature retains the
    /// physical partition keys: more than two tags, default/`on`/`ignoring` matching, operators
    /// other than addition, windowed operands and metric-engine tables all qualify; a nullable
    /// ignored key still admits the pair. Losing a partition key, a nullable partition key, a
    /// partition on a non-tag field or a route that rewrites the routing key keeps the pair off
    /// the regions and evaluates each whole-series selector in its own region.
    #[tokio::test]
    async fn test_native_regional_binary_pair_admits_only_retained_key_routing() {
        let (engine, _backend, _routes) =
            create_routed_promql_test_engine(crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            })
            .await;
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string())
                .build(),
        );
        let state = engine.engine_state().session_state();
        for (case, query, expected_tags, dropped, filters) in [
            (
                "ignoring",
                r#"pair_metric{tag_1="a"} + ignoring(tag_1) pair_metric{tag_1="b"}"#,
                &["tag_0"][..],
                Some("tag_1"),
                ["a", "b"],
            ),
            (
                "nullable_ignored",
                r#"nullable_pair_metric{tag_1="a"} + ignoring(tag_1) nullable_pair_metric{tag_1="b"}"#,
                &["tag_0"][..],
                Some("tag_1"),
                ["a", "b"],
            ),
            (
                "three_tags",
                r#"triple_pair_metric{tag_1="a"} + ignoring(tag_1) triple_pair_metric{tag_1="b"}"#,
                &["tag_0", "tag_2"][..],
                Some("tag_1"),
                ["a", "b"],
            ),
            (
                "on_retained",
                r#"pair_metric{tag_1="a"} + on(tag_0) pair_metric{tag_1="b"}"#,
                &["tag_0"][..],
                Some("tag_1"),
                ["a", "b"],
            ),
            (
                "default_match",
                r#"pair_metric{tag_1="a"} + pair_metric{tag_1="a"}"#,
                &["tag_0", "tag_1"][..],
                None,
                ["a", "a"],
            ),
            (
                "subtract",
                r#"pair_metric{tag_1="a"} - ignoring(tag_1) pair_metric{tag_1="b"}"#,
                &["tag_0"][..],
                Some("tag_1"),
                ["a", "b"],
            ),
            (
                "window_on_retained",
                r#"last_over_time(pair_metric{tag_1="a"}[5m]) + on(tag_0) last_over_time(pair_metric{tag_1="b"}[5m])"#,
                &["tag_0"][..],
                Some("tag_1"),
                ["a", "b"],
            ),
            (
                "metric_engine",
                r#"some_metric{tag_1="a"} + ignoring(tag_1) some_metric{tag_1="b"}"#,
                &["tag_0"][..],
                Some("tag_1"),
                ["a", "b"],
            ),
            (
                "timestamp",
                r#"timestamp(pair_metric{tag_1="a"} + ignoring(tag_1) pair_metric{tag_1="b"})"#,
                &["tag_0"][..],
                Some("tag_1"),
                ["a", "b"],
            ),
            (
                "clamp_min_time",
                r#"clamp_min(pair_metric{tag_1="a"} + ignoring(tag_1) pair_metric{tag_1="b"}, time())"#,
                &["tag_0"][..],
                Some("tag_1"),
                ["a", "b"],
            ),
            (
                "multiply_time",
                r#"(pair_metric{tag_1="a"} + ignoring(tag_1) pair_metric{tag_1="b"}) * time()"#,
                &["tag_0"][..],
                Some("tag_1"),
                ["a", "b"],
            ),
        ] {
            let admitted = plan_remote_native_promql(&engine, &query_ctx, query).await;
            let display = admitted.display_indent().to_string();
            assert!(!display.contains("RawSeriesSource"), "{case}: {display}");
            assert!(display.contains("FusedSeries"), "{case}: {display}");
            let fields = admitted
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>();
            for tag in expected_tags {
                assert!(fields.contains(tag), "{case}: {fields:?}");
            }
            if let Some(dropped) = dropped {
                assert!(!fields.contains(&dropped), "{case}: {fields:?}");
            }
            state.create_physical_plan(&admitted).await.unwrap();
            let analyzed = state
                .analyzer()
                .execute_and_check(admitted.clone(), state.config_options(), |_, _| {})
                .unwrap();
            let merge_scans = logical_plan_nodes(&analyzed)
                .into_iter()
                .filter_map(|node| match node {
                    LogicalPlan::Extension(extension) => extension
                        .node
                        .as_any()
                        .downcast_ref::<crate::dist_plan::MergeScanLogicalPlan>(
                    ),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(1, merge_scans.len(), "{case}: {analyzed}");
            let LogicalPlan::Extension(extension) = merge_scans[0].input() else {
                panic!("{case}: the admitted pair must be one MergeScan remote input: {analyzed}");
            };
            let fused = extension
                .node
                .as_any()
                .downcast_ref::<promql::extension_plan::FusedSeries>()
                .expect("the remote input must stay a FusedSeries");
            let [
                LogicalPlan::TableScan(first),
                LogicalPlan::TableScan(second),
            ] = fused.children()
            else {
                panic!("{case}: the admitted pair must keep both scans: {analyzed}");
            };
            for (scan, fixed) in [(first, filters[0]), (second, filters[1])] {
                assert!(
                    scan.filters.iter().any(|filter| {
                        let DfExpr::BinaryExpr(binary) = filter else {
                            return false;
                        };
                        binary.op == datafusion_expr::Operator::Eq
                            && matches!(
                                (binary.left.as_ref(), binary.right.as_ref()),
                                (
                                    DfExpr::Column(column),
                                    DfExpr::Literal(ScalarValue::Utf8(Some(value)), _),
                                ) if column.name.as_str() == "tag_1" && value.as_str() == fixed
                            )
                    }),
                    "{case}: the admitted pair must keep both selector filters in one remote input: {analyzed}"
                );
            }
        }

        // Ignoring or omitting the partition column, or using a nullable partition key, keeps the
        // pair unadmitted, so each selector is evaluated independently in its own region and only
        // the match stays on the frontend.
        let ignored = plan_remote_native_promql(
            &engine,
            &query_ctx,
            r#"pair_metric{tag_0="a"} + ignoring(tag_0) pair_metric{tag_0="b"}"#,
        )
        .await;
        let on_drops_partition = plan_remote_native_promql(
            &engine,
            &query_ctx,
            r#"pair_metric{tag_0="a"} + on(tag_1) pair_metric{tag_0="b"}"#,
        )
        .await;
        let nullable_partition = plan_remote_native_promql(
            &engine,
            &query_ctx,
            r#"nullable_partition_pair_metric{tag_1="a"} + ignoring(tag_1) nullable_partition_pair_metric{tag_1="b"}"#,
        )
        .await;
        for (case, plan) in [
            ("ignored", ignored),
            ("on_drops_partition", on_drops_partition),
            ("nullable_partition", nullable_partition),
        ] {
            let display = plan.display_indent().to_string();
            assert!(!display.contains("RawSeriesSource"), "{case}: {display}");
            let fused = fused_series_nodes(&plan);
            assert_eq!(3, fused.len(), "{case}: {display}");
            assert_eq!(
                promql::extension_plan::FusedOutputFormat::PlainRows,
                fused[0].format(),
                "{case}: {display}"
            );
            for child in fused[0].children() {
                let LogicalPlan::Extension(extension) = child else {
                    panic!("{case}: the frontend pair reads evaluated producers: {display}");
                };
                let producer = extension
                    .node
                    .as_any()
                    .downcast_ref::<promql::extension_plan::FusedSeries>()
                    .unwrap_or_else(|| panic!("{case}: expected fused producer: {display}"));
                assert_eq!(
                    promql::extension_plan::FusedOutputFormat::SeriesFrame,
                    producer.format(),
                    "{case}: each selector exports an evaluated frame: {display}"
                );
                assert!(
                    matches!(producer.children(), [LogicalPlan::TableScan(_)]),
                    "{case}: the producer reads its own bare scan: {display}"
                );
                assert!(
                    matches!(
                        &producer.tree().root().expr,
                        promql::native::plan::NativeExpr::Instant { .. }
                    ),
                    "{case}: the producer evaluates the selector's instant prefix: {display}"
                );
            }
            let analyzed = state
                .analyzer()
                .execute_and_check(plan.clone(), state.config_options(), |_, _| {})
                .unwrap();
            let merge_scans = logical_plan_nodes(&analyzed)
                .into_iter()
                .filter_map(|node| match node {
                    LogicalPlan::Extension(extension) => extension
                        .node
                        .as_any()
                        .downcast_ref::<crate::dist_plan::MergeScanLogicalPlan>(
                    ),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(2, merge_scans.len(), "{case}: {analyzed}");
            for merge_scan in merge_scans {
                let LogicalPlan::Extension(extension) = merge_scan.input() else {
                    panic!("{case}: each selector evaluates in its own region input: {analyzed}");
                };
                let producer = extension
                    .node
                    .as_any()
                    .downcast_ref::<promql::extension_plan::FusedSeries>()
                    .unwrap_or_else(|| {
                        panic!("{case}: the remote input is the selector producer: {analyzed}")
                    });
                assert_eq!(
                    promql::extension_plan::FusedOutputFormat::SeriesFrame,
                    producer.format(),
                    "{case}: {analyzed}"
                );
                assert!(
                    matches!(producer.children(), [LogicalPlan::TableScan(_)]),
                    "{case}: the selector producer reads one scan: {analyzed}"
                );
            }
        }

        // A partition column that is not a tag splits each series across regions, and a route
        // that repartitions by time rewrites the actual routing key; neither selector prefix can
        // be placed independently and both stay raw.
        let split = plan_remote_native_promql(
            &engine,
            &query_ctx,
            r#"split_metric{tag_1="a"} + ignoring(tag_1) split_metric{tag_1="b"}"#,
        )
        .await;
        let route_rewrites_key = plan_remote_native_promql(
            &engine,
            &query_ctx,
            r#"ts_routed_metric{tag_1="a"} + ignoring(tag_1) ts_routed_metric{tag_1="b"}"#,
        )
        .await;
        for (case, plan) in [
            ("split_series", split),
            ("route_rewrites_key", route_rewrites_key),
        ] {
            let display = plan.display_indent().to_string();
            assert!(display.contains("RawSeriesSource"), "{case}: {display}");
            assert_eq!(1, fused_series_nodes(&plan).len(), "{case}: {display}");
        }
    }

    #[tokio::test]
    async fn test_native_regional_binary_pair_under_nonlocal_aggregate_keeps_both_cuts() {
        let (engine, _backend, _routes) =
            create_routed_promql_test_engine(crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            })
            .await;
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string())
                .build(),
        );
        let state = engine.engine_state().session_state();
        for query in [
            r#"sum(pair_metric{tag_1="a"} + ignoring(tag_1) pair_metric{tag_1="b"})"#,
            r#"sum(timestamp(pair_metric{tag_1="a"} + ignoring(tag_1) pair_metric{tag_1="b"}))"#,
            r#"sum(clamp_min(pair_metric{tag_1="a"} + ignoring(tag_1) pair_metric{tag_1="b"}, time()))"#,
            r#"sum((pair_metric{tag_1="a"} + ignoring(tag_1) pair_metric{tag_1="b"}) * time())"#,
        ] {
            let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
            let display = plan.display_indent().to_string();
            assert!(!display.contains("RawSeriesSource"), "{query}: {display}");
            let fused = fused_series_nodes(&plan);
            let Some(root) = fused.first() else {
                panic!("{query}: the nonlocal aggregate answers the statement: {display}");
            };
            assert_eq!(
                promql::extension_plan::FusedOutputFormat::PlainRows,
                root.format(),
                "{query}: {display}"
            );
            assert!(
                matches!(
                    &root.tree().root().expr,
                    promql::native::plan::NativeExpr::Aggregate { .. }
                ),
                "{query}: the nonlocal parent stays the aggregate: {display}"
            );
            let producers = fused
                .iter()
                .filter(|producer| matches!(producer.children(), [LogicalPlan::TableScan(_)]))
                .collect::<Vec<_>>();
            assert_eq!(
                2,
                producers.len(),
                "{query}: each evaluated cut reads one bare scan: {display}"
            );
            for producer in producers {
                assert_eq!(
                    promql::extension_plan::FusedOutputFormat::SeriesFrame,
                    producer.format(),
                    "{query}: each evaluated cut exports a frame: {display}"
                );
                assert!(
                    matches!(
                        &producer.tree().root().expr,
                        promql::native::plan::NativeExpr::Instant { .. }
                    ),
                    "{query}: each evaluated cut evaluates its selector: {display}"
                );
            }
            state.create_physical_plan(&plan).await.unwrap();
            let analyzed = state
                .analyzer()
                .execute_and_check(plan.clone(), state.config_options(), |_, _| {})
                .unwrap();
            let merge_scans = logical_plan_nodes(&analyzed)
                .into_iter()
                .filter_map(|node| match node {
                    LogicalPlan::Extension(extension) => extension
                        .node
                        .as_any()
                        .downcast_ref::<crate::dist_plan::MergeScanLogicalPlan>(
                    ),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(2, merge_scans.len(), "{query}: {analyzed}");
            for merge_scan in merge_scans {
                let LogicalPlan::Extension(extension) = merge_scan.input() else {
                    panic!("{query}: each evaluated cut has a region input: {analyzed}");
                };
                assert!(
                    extension
                        .node
                        .as_any()
                        .is::<promql::extension_plan::FusedSeries>(),
                    "{query}: the region input is an evaluated cut: {analyzed}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_native_regional_binary_pair_keeps_subquery_window_and_selector_cuts() {
        let (engine, _backend, _routes) =
            create_routed_promql_test_engine(crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            })
            .await;
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string())
                .build(),
        );
        let query = r#"last_over_time(pair_metric{tag_1="a"}[5m:1m]) + ignoring(tag_1) pair_metric{tag_1="b"}"#;
        let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
        let display = plan.display_indent().to_string();
        assert!(!display.contains("RawSeriesSource"), "{query}: {display}");

        let producers = fused_series_nodes(&plan)
            .into_iter()
            .filter(|producer| matches!(producer.children(), [LogicalPlan::TableScan(_)]))
            .collect::<Vec<_>>();
        assert!(
            producers.iter().any(|producer| {
                producer.format() == promql::extension_plan::FusedOutputFormat::SeriesFrame
                    && matches!(
                        &producer.tree().root().expr,
                        promql::native::plan::NativeExpr::Window { input, op }
                            if matches!(op.function, RangeFunction::LastOverTime)
                                && op.input_grid.is_some()
                                && matches!(
                                    &input.expr,
                                    promql::native::plan::NativeExpr::Instant { .. }
                                )
                    )
            }),
            "{query}: the region window stays an evaluated producer: {display}"
        );
        assert!(
            producers.iter().any(|producer| {
                producer.format() == promql::extension_plan::FusedOutputFormat::SeriesFrame
                    && matches!(
                        &producer.tree().root().expr,
                        promql::native::plan::NativeExpr::Instant { .. }
                    )
            }),
            "{query}: the selector stays an evaluated producer: {display}"
        );

        let state = engine.engine_state().session_state();
        state.create_physical_plan(&plan).await.unwrap();
    }

    /// Physical planning revalidates the complete route by the retained key: a route that still
    /// matches the captured layout and table shape is refused when one leader is staging, and a
    /// missing route never falls back locally.
    #[tokio::test]
    async fn test_native_regional_binary_pair_rechecks_full_route_at_physical_planning() {
        use common_error::ext::{ErrorExt, RetryHint};
        use common_error::status_code::StatusCode;
        use common_meta::instruction::CacheIdent;
        use common_meta::key::table_route::{TableRouteKey, TableRouteValue};
        use common_meta::key::{MetadataKey, MetadataValue};
        use common_meta::kv_backend::KvBackend;
        use common_meta::rpc::store::PutRequest;
        use datatypes::value::Value;
        use partition::expr::col;

        let (engine, backend, routes) =
            create_routed_promql_test_engine(crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            })
            .await;
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string())
                .build(),
        );
        let plan = plan_remote_native_promql(
            &engine,
            &query_ctx,
            r#"pair_metric{tag_1="a"} + ignoring(tag_1) pair_metric{tag_1="b"}"#,
        )
        .await;
        assert!(
            !plan
                .display_indent()
                .to_string()
                .contains("RawSeriesSource"),
            "{}",
            plan.display_indent()
        );
        let state = engine.engine_state().session_state();
        state.create_physical_plan(&plan).await.unwrap();

        // Both routes keep the captured tag_0 layout while the table keeps its admitted shape, so
        // the layout and table-shape guards accept the route; the staging leader is the only reason
        // the retained-key proof of the full route fails.
        let mut staged_route =
            test_region_route(1031, 1, Some(col("tag_0").lt(Value::String("m".into()))));
        staged_route.set_leader_staging();
        let staged = TableRouteValue::physical(vec![
            staged_route,
            test_region_route(1031, 2, Some(col("tag_0").gt_eq(Value::String("m".into())))),
        ]);
        backend
            .put(
                PutRequest::new()
                    .with_key(TableRouteKey::new(1031).to_bytes())
                    .with_value(staged.try_as_raw_value().unwrap()),
            )
            .await
            .unwrap();
        routes
            .invalidate(&[CacheIdent::TableId(1031)])
            .await
            .unwrap();

        let error = crate::error::Error::from(state.create_physical_plan(&plan).await.unwrap_err());
        assert_eq!(error.status_code(), StatusCode::RequestOutdated, "{error}");
        assert_eq!(error.retry_hint(), RetryHint::Retryable, "{error}");

        backend
            .delete(&TableRouteKey::new(1031).to_bytes(), false)
            .await
            .unwrap();
        routes
            .invalidate(&[CacheIdent::TableId(1031)])
            .await
            .unwrap();
        let error = state.create_physical_plan(&plan).await.unwrap_err();
        assert!(
            error.to_string().contains("Partition rule manager error"),
            "{error}"
        );
    }

    /// A same-table pair whose route has no retained-key proof requires the complete physical
    /// route to have one region: both a bare pair and a pair a flow node admits by shape before
    /// the route is known, over a table whose Int64 field fails the region-local optimization's
    /// float shape. A flow node plans without a distributed planner, so the frontend places the
    /// encoded pair; a single-region route owns every row and skips the table-shape proof, while
    /// a two-region route must reject it even when the route still matches the captured layout,
    /// rather than falling back locally.
    #[tokio::test]
    async fn test_native_same_table_pair_requires_single_region_route() {
        use common_error::ext::{ErrorExt, RetryHint};
        use common_error::status_code::StatusCode;
        use common_meta::instruction::CacheIdent;
        use common_meta::key::table_route::{TableRouteKey, TableRouteValue};
        use common_meta::key::{MetadataKey, MetadataValue};
        use common_meta::kv_backend::KvBackend;
        use common_meta::rpc::store::PutRequest;

        let query_options = crate::options::QueryOptions {
            experimental_native_promql: true,
            ..Default::default()
        };
        let (engine, backend, routes) =
            create_routed_promql_test_engine(query_options.clone()).await;
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string())
                .build(),
        );
        let flow_engine = create_promql_test_engine_with(query_options, false);
        let mut plans = Vec::new();
        for query in [
            "rerouted_metric + rerouted_metric offset 1m",
            "rerouted_metric - ignoring(tag_0) rerouted_metric",
            r#"rerouted_metric{tag_1="a"} + ignoring(tag_1) rerouted_metric{tag_1="b"}"#,
            r#"label_replace(rerouted_metric + rerouted_metric, "__unit__", "s", "tag_0", ".*")"#,
        ] {
            let plan = plan_remote_native_promql(&flow_engine, &query_ctx, query).await;
            let fused = fused_series_nodes(&plan);
            assert_eq!(1, fused.len(), "{query}: {}", plan.display_indent());
            let children = fused[0].children();
            assert_eq!(2, children.len(), "{query}: {}", plan.display_indent());
            assert!(
                children
                    .iter()
                    .all(|child| matches!(child, LogicalPlan::TableScan(_))),
                "{query}: {}",
                plan.display_indent()
            );
            plans.push(plan);
        }

        let state = engine.engine_state().session_state();
        for plan in &plans {
            state.create_physical_plan(plan).await.unwrap();
        }

        // Both legacy bounds still match the unpartitioned captured layout; the bare pairs then
        // fail the single-region requirement and the shape-admitted pair fails the table-shape
        // and retained-key proof.
        let mut first = test_region_route(1029, 1, None);
        first.region.partition_expr = r#"{"Value":{"UInt32":10}}"#.to_string();
        let mut second = test_region_route(1029, 2, None);
        second.region.partition_expr = r#""MaxValue""#.to_string();
        let two_regions = TableRouteValue::physical(vec![first, second]);
        backend
            .put(
                PutRequest::new()
                    .with_key(TableRouteKey::new(1029).to_bytes())
                    .with_value(two_regions.try_as_raw_value().unwrap()),
            )
            .await
            .unwrap();
        routes
            .invalidate(&[CacheIdent::TableId(1029)])
            .await
            .unwrap();

        for plan in &plans {
            let error =
                crate::error::Error::from(state.create_physical_plan(plan).await.unwrap_err());
            assert_eq!(error.status_code(), StatusCode::RequestOutdated, "{error}");
            assert_eq!(error.retry_hint(), RetryHint::Retryable, "{error}");
        }
    }

    /// A query context that asks for the native route and states what a nameless selector may
    /// discover; the default context declines discovery altogether.
    fn native_query_ctx(scope: MetricDiscoveryScope) -> QueryContextRef {
        let mut ctx = (*QueryContext::arc()).clone();
        ctx.set_metric_discovery_scope(scope);
        ctx.set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), "true".to_string());
        Arc::new(ctx)
    }

    fn native_discovery_query_ctx() -> QueryContextRef {
        native_query_ctx(MetricDiscoveryScope::Unrestricted)
    }

    /// The engine's physical plan for `plan` and the batches it answers.
    async fn execute_plan(
        engine: &QueryEngineRef,
        plan: LogicalPlan,
        query_ctx: &QueryContextRef,
    ) -> (
        Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        Vec<RecordBatch>,
    ) {
        let output = engine.execute(plan, query_ctx.clone()).await.unwrap();
        let physical = output
            .meta
            .plan
            .expect("the engine reports its physical plan");
        let batches = match output.data {
            OutputData::Stream(stream) => collect_batches(stream).await.unwrap(),
            OutputData::RecordBatches(batches) => batches,
            other => panic!("a PromQL query answers rows, not {other:?}"),
        }
        .take();
        (physical, batches)
    }

    /// Every node name in the tree rooted at `root`, the root included.
    fn physical_plan_names(
        root: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    ) -> Vec<String> {
        let mut names = Vec::new();
        let mut stack = vec![Arc::clone(root)];
        while let Some(node) = stack.pop() {
            names.push(node.name().to_string());
            stack.extend(node.children().into_iter().cloned());
        }
        names
    }

    /// Every logical plan node below `root`, the root included.
    fn logical_plan_nodes(root: &LogicalPlan) -> Vec<&LogicalPlan> {
        let mut nodes = Vec::new();
        let mut stack = vec![root];
        while let Some(node) = stack.pop() {
            nodes.push(node);
            stack.extend(node.inputs());
        }
        nodes
    }

    fn fused_series_nodes(plan: &LogicalPlan) -> Vec<&promql::extension_plan::FusedSeries> {
        logical_plan_nodes(plan)
            .into_iter()
            .filter_map(|node| match node {
                LogicalPlan::Extension(extension) => extension
                    .node
                    .as_any()
                    .downcast_ref::<promql::extension_plan::FusedSeries>(
                ),
                _ => None,
            })
            .collect()
    }

    fn numeric_values(batches: &[RecordBatch], column: &str) -> Vec<f64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name(column)
                    .unwrap_or_else(|| panic!("no `{column}` column"))
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    fn label_values(batches: &[RecordBatch], column: &str) -> Vec<String> {
        batches
            .iter()
            .flat_map(|batch| {
                let array = batch
                    .column_by_name(column)
                    .unwrap_or_else(|| panic!("no `{column}` column"))
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("a label column is Utf8");
                (0..array.len())
                    .map(|row| array.value(row).to_string())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Asserts `plan` is a native plan that reads no region, and that every fused node in it binds
    /// no metric: a data-free or zero-match statement has no table to name.
    fn assert_regionless_native_plan(plan: &LogicalPlan, query: &str) {
        let display = plan.display_indent().to_string();
        assert!(display.contains("FusedSeries"), "{query}: {display}");
        for absent in ["TableScan", "MergeScan", "RawSeriesSource"] {
            assert!(
                !display.contains(absent),
                "{query} contains {absent}: {display}"
            );
        }
        let fused = fused_series_nodes(plan);
        assert!(!fused.is_empty(), "{query}: {display}");
        for node in fused {
            assert_eq!(
                None,
                node.binding().metric_name,
                "{query} bound a metric to an input that reads no table: {display}"
            );
        }
    }

    /// Asserts every empty input under `plan` declares the typed empty raw series frame: the
    /// planner's own definition of that input, and the frame a scan would have declared, so the
    /// physical planner reads it as a frame producer instead of looking for a scan below it.
    fn assert_typed_empty_inputs(plan: &LogicalPlan, query: &str) {
        let empty = logical_plan_nodes(plan)
            .into_iter()
            .filter(|node| matches!(node, LogicalPlan::EmptyRelation(_)))
            .collect::<Vec<_>>();
        assert!(!empty.is_empty(), "{query} has no empty input");
        for node in empty {
            assert!(
                crate::promql::planner::native::is_typed_empty_input(node),
                "{query}: {node:?}"
            );
            let LogicalPlan::EmptyRelation(relation) = node else {
                unreachable!();
            };
            assert!(!relation.produce_one_row, "{query}: {relation:?}");
            let schema = relation.schema.as_arrow();
            for (key, expected) in [
                ("greptime.series.content", "raw"),
                ("greptime.series.labels", "explicit"),
                ("greptime.series.ordering", "contiguous"),
            ] {
                assert_eq!(
                    Some(expected),
                    schema.metadata().get(key).map(String::as_str),
                    "{query}: {key}"
                );
            }
            // The one value field the empty input is bound to, named as the route names a value.
            let fields = schema.field_with_name("fields").expect("a series frame");
            let arrow_schema::DataType::Struct(payloads) = fields.data_type() else {
                panic!("{query}: {fields:?}");
            };
            assert_eq!(
                vec!["value"],
                payloads
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                "{query}"
            );
        }
    }

    /// Asserts the physical plan of a regionless native statement: the fused node runs on the
    /// frontend and no region read is planned.
    fn assert_regionless_physical_plan(
        physical: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        query: &str,
    ) {
        let names = physical_plan_names(physical);
        assert!(
            names.iter().any(|name| name == "FusedSeriesExec"),
            "{query} is evaluated on the frontend by the fused node: {physical:?}"
        );
        assert!(
            !names.iter().any(|name| name == "MergeScanExec"),
            "{query} reads no region: {physical:?}"
        );
    }

    /// A statement that reads no table plans natively over the wire, where there is no region to
    /// place anything in: the frontend evaluates the fused node with expression-named values.
    #[tokio::test]
    async fn test_remote_native_promql_plans_a_data_free_statement_natively() {
        let engine = create_promql_test_engine_with(
            crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            },
            false,
        );
        let query_ctx = native_discovery_query_ctx();
        for (query, expected_values, expected_labels, name_column) in [
            // `time()` answers the evaluation grid in seconds. It is a scalar root: it publishes
            // one value and no series, so its rows layout declares no name column.
            ("time()", &[0.0, 5.0, 10.0][..], &[][..], false),
            // `vector(1)` is a samples root: its rows layout declares the per-row name column,
            // which names no row because the vector carries no series identity.
            ("vector(1)", &[1.0, 1.0, 1.0][..], &[][..], true),
            (
                r#"label_replace(vector(1), "host", "host1", "", "")"#,
                &[1.0, 1.0, 1.0][..],
                &[("host", "host1")][..],
                true,
            ),
            // A synthesized `__tsid` is published under the statement's own columns: the stripping
            // projection above the node is read through rather than mistaken for a remote plan.
            (
                r#"label_replace(vector(1), "__tsid", "x", "", "")"#,
                &[1.0, 1.0, 1.0][..],
                &[][..],
                true,
            ),
        ] {
            let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
            let display = plan.display_indent().to_string();
            assert_regionless_native_plan(&plan, query);
            assert!(
                !display.contains("greptime_value"),
                "{query} keeps the native value column: {display}"
            );
            // A data-free statement has no input at all, so nothing is scanned or left empty. The
            // value is named after the expression, and a samples root's rows keep the name column
            // last.
            let expression = promql_parser::parser::parse(query).unwrap().to_string();
            let mut expected_columns = vec!["time", expression.as_str()];
            expected_columns.extend(expected_labels.iter().map(|(name, _)| *name));
            if name_column {
                expected_columns.push("__name__");
            }
            assert_eq!(
                expected_columns,
                plan.schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                "{query}: {display}"
            );
            let (physical, batches) = execute_plan(&engine, plan, &query_ctx).await;
            assert_regionless_physical_plan(&physical, query);
            assert_eq!(
                expected_values,
                numeric_values(&batches, &expression).as_slice(),
                "{query}: {batches:?}"
            );
            for (label, value) in expected_labels {
                assert_eq!(
                    vec![value.to_string(); batches_row_count(&batches)],
                    label_values(&batches, label),
                    "{query}: label `{label}`: {batches:?}"
                );
            }
        }
    }

    /// The rows every batch of `batches` holds.
    fn batches_row_count(batches: &[RecordBatch]) -> usize {
        batches.iter().map(|batch| batch.num_rows()).sum()
    }

    /// A nameless selector that matches no metric table has no region to read either, so the typed
    /// empty input it is planned as stays that input and the node above it is evaluated on the
    /// frontend. Binding a metric to it is what used to turn this statement into an internal error.
    #[tokio::test]
    async fn test_remote_native_promql_plans_a_zero_match_selector_natively() {
        let engine = create_promql_test_engine_with(
            crate::options::QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            },
            false,
        );
        let query_ctx = native_discovery_query_ctx();
        for (query, expected_rows, expected_labels) in [
            // The selection itself, over the typed empty frame.
            (r#"{job="api"}"#, 0, &[][..]),
            // A whole-vector operation over it, which the route plans as a segment: its parent node
            // reads the segment's own fused node.
            (r#"sort({job="api"})"#, 0, &[][..]),
            // A fold splits into a `Final` half over the `Partial` half that reads the input.
            (r#"sum({job="api"})"#, 0, &[][..]),
            // `absent` answers one series per evaluation point over zero input, labelled by the
            // selector's matchers. The grid holds three points.
            (r#"absent({job="api"})"#, 3, &[("job", "api")][..]),
        ] {
            let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
            let display = plan.display_indent().to_string();
            assert_regionless_native_plan(&plan, query);
            assert!(
                display.contains("EmptyRelation"),
                "{query} keeps the typed empty input: {display}"
            );
            assert_typed_empty_inputs(&plan, query);
            let (physical, batches) = execute_plan(&engine, plan, &query_ctx).await;
            assert_regionless_physical_plan(&physical, query);
            // No table matched, so the answer is the empty vector, not an error.
            assert_eq!(
                expected_rows,
                batches_row_count(&batches),
                "{query} answered rows over a selector that matches no metric: {physical:?}"
            );
            for (label, value) in expected_labels {
                assert_eq!(
                    vec![value.to_string(); expected_rows],
                    label_values(&batches, label),
                    "{query}: label `{label}`: {batches:?}"
                );
            }
        }

        // An allowlist that admits no metric at all reaches the same empty input: the answer comes
        // from the statement, not from whatever the catalog holds.
        let query_ctx = native_query_ctx(MetricDiscoveryScope::allowed(std::iter::empty()));
        let query = r#"{job="api"}"#;
        let plan = plan_remote_native_promql(&engine, &query_ctx, query).await;
        assert_regionless_native_plan(&plan, "denied discovery");
        assert_typed_empty_inputs(&plan, "denied discovery");
        let (physical, batches) = execute_plan(&engine, plan, &query_ctx).await;
        assert_regionless_physical_plan(&physical, "denied discovery");
        assert_eq!(
            0,
            batches_row_count(&batches),
            "denied discovery: {physical:?}"
        );
    }

    /// Plans `sql` and runs the DataFusion analyzer, which is where
    /// `InsertAssignmentRule` sits. Planning alone stops short of it, so these
    /// assertions would not see the assignment rewrite at all.
    async fn analyze_insert(
        engine: &QueryEngineRef,
        sql: &str,
        query_ctx: &QueryContextRef,
    ) -> String {
        let stmt = QueryLanguageParser::parse_sql(sql, query_ctx).unwrap();
        let plan = engine
            .planner()
            .plan(&stmt, query_ctx.clone())
            .await
            .unwrap();
        let context = engine.engine_context(query_ctx.clone()).unwrap();
        let state = context.state();
        state
            .analyzer()
            .execute_and_check(plan, state.config_options(), |_, _| {})
            .unwrap()
            .display_indent_schema()
            .to_string()
    }

    #[tokio::test]
    async fn test_insert_timestamp_literals_use_query_timezone() {
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .timezone(Timezone::from_tz_string("Asia/Shanghai").unwrap())
                .build(),
        );
        let engine = create_timestamp_test_engine().await;

        for (sql, expected_timestamps) in [
            (
                "INSERT INTO timestamps (ts, st) \
                 VALUES ('2026-08-02 12:00:00.001', now())",
                &[1_785_643_200_001_i64][..],
            ),
            (
                "INSERT INTO timestamps (ts, st) \
                 SELECT '2026-08-03 12:00:00.001', now()",
                &[1_785_729_600_001_i64][..],
            ),
            (
                "INSERT INTO timestamps (ts, st) \
                 SELECT '2026-08-04 12:00:00.001', now() LIMIT 1",
                &[1_785_816_000_001_i64][..],
            ),
            (
                "INSERT INTO timestamps (ts, st) \
                 SELECT * FROM (\
                     SELECT '2026-08-05 12:00:00.001', now()\
                 ) AS source",
                &[1_785_902_400_001_i64][..],
            ),
            (
                "INSERT INTO timestamps (ts, st) \
                 SELECT '2026-08-18 12:00:00.001', max(st) \
                 FROM timestamps GROUP BY note",
                &[1_787_025_600_001_i64][..],
            ),
            (
                "INSERT INTO timestamps (ts, st) \
                 SELECT c, s FROM (\
                     SELECT '2026-08-13 12:00:00.001' AS c, now() AS s\
                 ) AS t WHERE c > '2026-01-01'",
                &[1_786_593_600_001_i64][..],
            ),
            (
                "INSERT INTO timestamps (ts, st) \
                 SELECT c, s FROM (\
                     SELECT '2026-08-14 12:00:00.001' AS c, now() AS s\
                 ) AS t ORDER BY c",
                &[1_786_680_000_001_i64][..],
            ),
            (
                "INSERT INTO timestamps (ts, st) \
                 SELECT DISTINCT c, s FROM (\
                     SELECT '2026-08-15 12:00:00.001' AS c, now() AS s\
                 ) AS t",
                &[1_786_766_400_001_i64][..],
            ),
        ] {
            let plan = analyze_insert(&engine, sql, &query_ctx).await;

            for expected_timestamp in expected_timestamps {
                assert!(
                    plan.contains(&format!("TimestampMillisecond({expected_timestamp}, None)")),
                    "{plan}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_insert_explicit_timestamp_cast_keeps_datafusion_semantics() {
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .timezone(Timezone::from_tz_string("Asia/Shanghai").unwrap())
                .build(),
        );
        let engine = create_timestamp_test_engine().await;
        let sql = "INSERT INTO timestamps (ts, st) \
                   VALUES (CAST('2026-08-08 12:00:00.001' AS TIMESTAMP), now())";
        let plan = analyze_insert(&engine, sql, &query_ctx).await;

        // An explicit cast reaches the analyzer as an `arrow_cast` call rather
        // than an `Expr::Cast`, which is how it stays out of the rewrite.
        assert!(
            plan.contains("arrow_cast(Utf8(\"2026-08-08 12:00:00.001\")"),
            "{plan}"
        );
        // 12:00:00.001 read as Shanghai local time; the source query keeps UTC.
        assert!(
            !plan.contains("TimestampMillisecond(1786104000001, None)"),
            "{plan}"
        );
    }

    #[tokio::test]
    async fn test_insert_converts_source_literal_shared_by_several_columns() {
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .timezone(Timezone::from_tz_string("Asia/Shanghai").unwrap())
                .build(),
        );
        let engine = create_timestamp_test_engine().await;

        // Rewriting `c` in place would also retype `note` and truncate `ts_ns`.
        for (sql, expected) in [
            (
                "INSERT INTO timestamps (ts, note) SELECT a, b FROM (\
                     SELECT c AS a, c AS b FROM (\
                         SELECT '2026-08-12 12:00:00.001' AS c\
                     ) AS t1\
                 ) AS t2",
                &[
                    "TimestampMillisecond(1786507200001, None)",
                    "[a:Utf8, b:Utf8]",
                ][..],
            ),
            (
                "INSERT INTO timestamps (ts, ts_ns) SELECT a, b FROM (\
                     SELECT c AS a, c AS b FROM (\
                         SELECT '2026-08-12 12:00:00.123456789' AS c\
                     ) AS t1\
                 ) AS t2",
                &[
                    "TimestampMillisecond(1786507200123, None)",
                    "TimestampNanosecond(1786507200123456789, None)",
                ][..],
            ),
        ] {
            let plan = analyze_insert(&engine, sql, &query_ctx).await;

            for expected in expected {
                assert!(plan.contains(expected), "{plan}");
            }
        }
    }

    #[tokio::test]
    async fn test_insert_union_converts_via_assignment_cast() {
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .timezone(Timezone::from_tz_string("Asia/Shanghai").unwrap())
                .build(),
        );
        let engine = create_timestamp_test_engine().await;
        // Branches disagree, so the conversion stays as a cast on the
        // assignment instead of folding. One cast covers every branch, which is
        // why a NULL branch no longer cancels the conversion for the column and
        // why UNION's dedup keys stay on the original strings.
        for sql in [
            "INSERT INTO timestamps (ts, st) \
             SELECT '2026-08-06 12:00:00.001', now() \
             UNION ALL \
             SELECT '2026-08-07 12:00:00.001', NULL",
            "INSERT INTO timestamps (ts, st) \
             SELECT '2026-08-16 12:00:00.001', now() \
             UNION \
             SELECT '2026-08-17 12:00:00.001', now()",
        ] {
            let plan = analyze_insert(&engine, sql, &query_ctx).await;

            assert!(
                plan.contains("AS Timestamp(ms, \"Asia/Shanghai\")"),
                "{plan}"
            );
            // The branches themselves are untouched.
            assert!(
                plan.contains("Utf8(\"2026-08-07 12:00:00.001\")")
                    || plan.contains("Utf8(\"2026-08-17 12:00:00.001\")"),
                "{plan}"
            );
        }
    }

    #[tokio::test]
    async fn test_insert_mixed_union_keeps_source_coercion() {
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .timezone(Timezone::from_tz_string("Asia/Shanghai").unwrap())
                .build(),
        );
        let engine = create_timestamp_test_engine().await;
        let sql = "INSERT INTO timestamps (ts, st) \
                   SELECT '2026-08-10 12:00:00.001', now() \
                   UNION ALL \
                   SELECT CAST('2026-08-11 12:00:00.001' AS TIMESTAMP), now()";
        let plan = analyze_insert(&engine, sql, &query_ctx).await;

        assert!(
            !plan.contains("TimestampMillisecond(1786334400001, None)"),
            "{plan}"
        );
        assert!(
            plan.contains("arrow_cast(Utf8(\"2026-08-11 12:00:00.001\")"),
            "{plan}"
        );
        // TypeCoercion has already settled this union to timestamp, so the
        // assignment has nothing left to reinterpret. Retargeting the cast here
        // would leave a Timestamp(None) -> Timestamp(Some(tz)) step behind,
        // which shifts the value instead of relabelling it.
        assert!(!plan.contains("Asia/Shanghai"), "{plan}");
    }

    #[tokio::test]
    async fn test_extract_placeholder_cast_types_multiple() {
        let plan = parse_sql_to_plan(
            "SELECT $1::INT, $2::TEXT, $3, $4::INTEGER FROM test WHERE $5::FLOAT > 0",
        )
        .await;
        let types = DfLogicalPlanner::extract_placeholder_cast_types(&plan).unwrap();

        assert_eq!(types.len(), 5);
        assert_eq!(types.get("$1"), Some(&Some(DataType::Int32)));
        assert_eq!(types.get("$2"), Some(&Some(DataType::Utf8)));
        assert_eq!(types.get("$3"), Some(&None));
        assert_eq!(types.get("$4"), Some(&Some(DataType::Int32)));
        assert_eq!(types.get("$5"), Some(&Some(DataType::Float32)));
    }

    #[tokio::test]
    async fn test_get_inferred_parameter_types_fallback_for_udf_args() {
        // datafusion is not able to infer type for scalar function arguments
        let plan = parse_sql_to_plan(
            "SELECT parse_ident($1), parse_ident($2::TEXT) FROM test WHERE id > $3",
        )
        .await;
        let types = DfLogicalPlanner::get_inferred_parameter_types(&plan).unwrap();

        assert_eq!(types.len(), 3);

        let type_1 = types.get("$1").unwrap();
        let type_2 = types.get("$2").unwrap();
        let type_3 = types.get("$3").unwrap();

        assert!(type_1.is_none(), "Expected $1 to be None");
        assert_eq!(type_2, &Some(DataType::Utf8));
        assert_eq!(type_3, &Some(DataType::Int32));
    }

    #[tokio::test]
    async fn test_get_inferred_parameter_types_limit_offset() {
        let plan = parse_sql_to_plan("SELECT id FROM test LIMIT $1 OFFSET $2").await;
        let types = DfLogicalPlanner::get_inferred_parameter_types(&plan).unwrap();

        assert_eq!(types.get("$1"), Some(&Some(DataType::Int64)));
        assert_eq!(types.get("$2"), Some(&Some(DataType::Int64)));
    }

    #[tokio::test]
    async fn test_plan_pql_applies_extension_rules() {
        for inner_agg in ["count", "sum", "avg", "min", "max", "stddev", "stdvar"] {
            let plan = parse_promql_to_plan(&format!(
                "sum(irate(some_metric[1h])) / scalar(count({inner_agg}(some_metric) by (tag_0)))"
            ))
            .await;
            let plan_str = plan.display_indent_schema().to_string();
            assert!(plan_str.contains("Distinct:"), "{inner_agg}: {plan_str}");
        }
    }

    #[tokio::test]
    async fn test_plan_pql_filters_null_only_groups_for_non_count_inner_aggs() {
        let count_plan = parse_promql_to_plan("scalar(count(count(some_metric) by (tag_0)))").await;
        let count_plan_str = count_plan.display_indent_schema().to_string();
        assert!(
            !count_plan_str.contains("field_0 IS NOT NULL"),
            "{count_plan_str}"
        );

        for inner_agg in ["sum", "avg", "min", "max", "stddev", "stdvar"] {
            let plan = parse_promql_to_plan(&format!(
                "scalar(count({inner_agg}(some_metric) by (tag_0)))"
            ))
            .await;
            let plan_str = plan.display_indent_schema().to_string();
            assert!(
                plan_str.contains("field_0 IS NOT NULL"),
                "{inner_agg}: {plan_str}"
            );
        }
    }

    #[tokio::test]
    async fn test_plan_pql_skips_extension_rules_for_non_direct_or_unsupported_inner_agg() {
        for query in [
            "sum(irate(some_metric[1h])) / scalar(count(sum(irate(some_metric[1h])) by (tag_0)))",
            "sum(irate(some_metric[1h])) / scalar(count(group(some_metric) by (tag_0)))",
        ] {
            let plan = parse_promql_to_plan(query).await;
            let plan_str = plan.display_indent_schema().to_string();
            assert!(!plan_str.contains("Distinct:"), "{query}: {plan_str}");
        }
    }

    #[tokio::test]
    async fn test_plan_sql_does_not_apply_nested_count_rule() {
        let plan = parse_sql_to_plan(
            "SELECT id, count(inner_count) \
             FROM ( \
                 SELECT id, count(name) AS inner_count \
                 FROM test \
                 GROUP BY id \
                 ORDER BY id \
                 LIMIT 1000000 \
             ) t \
             GROUP BY id \
             ORDER BY id",
        )
        .await;

        let plan_str = plan.display_indent_schema().to_string();
        assert!(!plan_str.contains("Distinct:"), "{plan_str}");
    }

    #[tokio::test]
    async fn test_get_inferred_parameter_types_subquery() {
        let plan = parse_sql_to_plan(
            r#"SELECT * FROM test WHERE id = (SELECT id FROM test CROSS JOIN (SELECT parse_ident($1::TEXT) AS parts) p LIMIT 1)"#,
        ).await;
        let types = DfLogicalPlanner::get_inferred_parameter_types(&plan).unwrap();

        assert_eq!(types.len(), 1);
        let type_1 = types.get("$1").unwrap();
        assert_eq!(type_1, &Some(DataType::Utf8));
    }

    #[tokio::test]
    async fn test_get_inferred_parameter_types_insert() {
        let plan = parse_sql_to_plan("INSERT INTO test (id, name) VALUES ($1, $2), ($3, $4)").await;
        let types = DfLogicalPlanner::get_inferred_parameter_types(&plan).unwrap();

        assert_eq!(types.len(), 4);
        assert_eq!(types.get("$1"), Some(&Some(DataType::Int32)));
        assert_eq!(types.get("$2"), Some(&Some(DataType::Utf8)));
        assert_eq!(types.get("$3"), Some(&Some(DataType::Int32)));
        assert_eq!(types.get("$4"), Some(&Some(DataType::Utf8)));
    }

    /// A plan that publishes `columns` as its output, one literal per column, named and typed as
    /// the column is.
    fn plan_publishing(columns: &[(&str, ScalarValue)]) -> LogicalPlan {
        let exprs = columns
            .iter()
            .map(|(name, value)| DfExpr::Literal(value.clone(), None).alias(*name))
            .collect::<Vec<_>>();
        LogicalPlanBuilder::empty(false)
            .project(exprs)
            .unwrap()
            .build()
            .unwrap()
    }

    /// [`plan_publishing`], declaring what a plan of either route declares: the time index marked as
    /// one, and the schema version GreptimeDB's schemas carry.
    fn plan_publishing_marked(columns: &[(&str, ScalarValue)], time_index: &str) -> LogicalPlan {
        plan_publishing_with_metadata(
            columns,
            time_index,
            std::collections::HashMap::from([(
                datatypes::schema::VERSION_KEY.to_string(),
                datatypes::schema::Schema::INITIAL_VERSION.to_string(),
            )]),
        )
    }

    /// [`plan_publishing_marked`], declaring `metadata` as the schema metadata. The existing
    /// planner's histogram fold rebuilds its schema with none.
    fn plan_publishing_with_metadata(
        columns: &[(&str, ScalarValue)],
        time_index: &str,
        metadata: std::collections::HashMap<String, String>,
    ) -> LogicalPlan {
        let plan = plan_publishing(columns);
        let LogicalPlan::Projection(projection) = plan else {
            unreachable!("plan_publishing builds a projection")
        };
        let fields = projection
            .schema
            .iter()
            .map(|(_, field)| {
                let field =
                    if field.name() == time_index {
                        Arc::new(field.as_ref().clone().with_metadata(
                            std::collections::HashMap::from([(
                                datatypes::schema::TIME_INDEX_KEY.to_string(),
                                "true".to_string(),
                            )]),
                        ))
                    } else if field.name() == "__name__" {
                        // The native rows layout marks the column that names each row.
                        Arc::new(field.as_ref().clone().with_metadata(
                            std::collections::HashMap::from([(
                                datatypes::schema::METRIC_NAME_KEY.to_string(),
                                "true".to_string(),
                            )]),
                        ))
                    } else {
                        Arc::clone(field)
                    };
                (None, field)
            })
            .collect::<Vec<_>>();
        let schema = Arc::new(DFSchema::new_with_metadata(fields, metadata).unwrap());
        LogicalPlan::Projection(
            datafusion_expr::Projection::try_new_with_schema(
                projection.expr.clone(),
                projection.input.clone(),
                schema,
            )
            .unwrap(),
        )
    }

    /// The label column the existing planner publishes: dictionary-encoded text.
    fn dictionary_label(value: &str) -> ScalarValue {
        ScalarValue::Dictionary(
            Box::new(DataType::UInt32),
            Box::new(ScalarValue::Utf8(Some(value.to_string()))),
        )
    }

    /// The names of a plan's output columns, in order.
    fn column_names(plan: &LogicalPlan) -> Vec<String> {
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect()
    }

    fn time_value() -> ScalarValue {
        ScalarValue::TimestampMillisecond(Some(0), None)
    }

    /// The native answer for the statement these tests use: time index first, the value under the
    /// tree's own field name, the labels last.
    fn native_answer() -> LogicalPlan {
        plan_publishing_marked(
            &[
                ("ts", time_value()),
                ("val", ScalarValue::Float64(Some(2.0))),
                ("host", ScalarValue::Utf8(Some("a".to_string()))),
            ],
            "ts",
        )
    }

    /// The existing planner's answer for the same statement: labels first, then the time index, then
    /// the value named after the expression it planned, with the label dictionary-encoded.
    fn existing_answer() -> LogicalPlan {
        plan_publishing_marked(
            &[
                ("host", dictionary_label("a")),
                ("ts", time_value()),
                ("lhs.val + rhs.val", ScalarValue::Float64(Some(2.0))),
            ],
            "ts",
        )
    }

    /// A CTE publishes the existing planner's columns over a native plan as well.
    ///
    /// The fused plan publishes the time index first, the value under the tree's field name and the
    /// labels last, in plain text; the existing planner publishes the labels first, then the time
    /// index, then the value under the name of the expression it planned, in dictionary-encoded text.
    /// What a CTE exposes is the second one, whichever route answered the statement, because a CTE's
    /// columns are SQL-visible - and a column list the CTE declares is applied to them by position.
    #[test]
    fn a_cte_publishes_the_existing_planners_columns_over_a_native_plan() {
        let native = native_answer();
        let existing = existing_answer();

        let published = publish_legacy_schema(native, &existing, RelationReader::Cte)
            .expect("every column has one answer in the other plan");

        assert_eq!(
            column_names(&published),
            vec!["host", "ts", "lhs.val + rhs.val"],
            "the CTE publishes the existing planner's column order and names"
        );
        assert!(
            publishes_columns(
                published.schema().as_ref(),
                existing.schema().as_ref(),
                RelationReader::Cte,
            ),
            "and every column it publishes: name, order, type, nullability and metadata: {}",
            published.schema()
        );
        assert_eq!(
            published
                .schema()
                .field_with_name(None, "host")
                .unwrap()
                .data_type(),
            &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
            "a label is published as the encoding the existing planner publishes"
        );
        let LogicalPlan::Projection(projection) = &published else {
            panic!("the native plan is wrapped in a projection: {published}");
        };
        assert_eq!(
            column_names(projection.input.as_ref()),
            vec!["ts", "val", "host"],
            "the native plan is kept as the projection's input"
        );
    }

    /// A native answer's per-row name column is not published by the CTE.
    ///
    /// The existing planner publishes no such column, and a column list the CTE declares names
    /// exactly the existing planner's columns, so `tql (ts, val)` over one metric must still see two.
    #[test]
    fn a_cte_does_not_publish_the_native_name_column() {
        let native = plan_publishing_marked(
            &[
                ("ts", time_value()),
                ("val", ScalarValue::Float64(Some(2.0))),
                ("host", ScalarValue::Utf8(Some("a".to_string()))),
                (
                    "__name__",
                    ScalarValue::Utf8(Some("cte_native".to_string())),
                ),
            ],
            "ts",
        );
        let existing = existing_answer();

        let published = publish_legacy_schema(native, &existing, RelationReader::Cte)
            .expect("the name column does not compete with a label");

        assert!(
            publishes_columns(
                published.schema().as_ref(),
                existing.schema().as_ref(),
                RelationReader::Cte,
            ),
            "the CTE publishes exactly the existing planner's columns: {}",
            published.schema()
        );
    }

    /// What the CTE publishes survives the analyzer, which rebuilds every projection from its
    /// expressions.
    ///
    /// The declared schema of a projection is not what analysis keeps: the analyzer calls
    /// `with_new_exprs`, which rebuilds the projection and derives its schema from the expressions
    /// and their input. So the columns have to be carried by the expressions themselves - an alias
    /// per column and a cast for the encoding - or they are gone by the time the CTE is read.
    #[test]
    fn what_a_cte_publishes_survives_the_analyzer_rebuilding_the_projection() {
        let existing = existing_answer();
        let published =
            publish_legacy_schema(native_answer(), &existing, RelationReader::Cte).unwrap();

        // The rebuild `DistPlannerAnalyzer` performs on every projection it visits.
        let rebuilt = published
            .with_new_exprs(
                published.expressions(),
                published.inputs().into_iter().cloned().collect(),
            )
            .unwrap();

        assert!(
            publishes_columns(
                rebuilt.schema().as_ref(),
                existing.schema().as_ref(),
                RelationReader::Cte,
            ),
            "the rebuilt projection publishes the same columns: {}",
            rebuilt.schema()
        );
        assert_eq!(
            rebuilt.to_string(),
            published.to_string(),
            "and the same expressions"
        );
    }

    /// The no-input `time()` pair is the only one the narrow publication accepts.
    ///
    /// The rule opens for exactly one shape: a marked millisecond grid column beside one float, on
    /// the native side, against the same column unmarked beside one float on the existing side.
    /// Every near miss - both sides marked, an integer value, a third column, a microsecond or a
    /// nullable grid - stays unpublishable, which is what keeps it from publishing a relation whose
    /// columns really do differ.
    #[test]
    fn only_the_no_input_time_pair_is_published_by_the_narrow_rule() {
        use std::collections::HashMap;

        use arrow_schema::Field;

        let millis = || DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None);
        let grid = |marked: bool| {
            let field = Field::new("time", millis(), false);
            let field = if marked {
                field.with_metadata(HashMap::from([(
                    datatypes::schema::TIME_INDEX_KEY.to_string(),
                    "true".to_string(),
                )]))
            } else {
                field
            };
            (None, Arc::new(field))
        };
        let value =
            |name: &str, data_type: DataType| (None, Arc::new(Field::new(name, data_type, true)));
        let schema = |fields: Vec<(Option<datafusion_common::TableReference>, Arc<Field>)>| {
            Arc::new(DFSchema::new_with_metadata(fields, HashMap::new()).unwrap())
        };
        let native = schema(vec![grid(true), value("time()", DataType::Float64)]);
        let legacy = schema(vec![
            grid(false),
            value("time / Float64(1000)", DataType::Float64),
        ]);
        assert!(
            is_empty_time_pair(native.as_ref(), legacy.as_ref()),
            "the empty `time()` pair is published"
        );

        // Both sides marking their grid is already paired by role, and neither side marking one has
        // no grid to publish.
        assert!(!is_empty_time_pair(
            native.as_ref(),
            schema(vec![
                grid(true),
                value("time / Float64(1000)", DataType::Float64),
            ])
            .as_ref()
        ));
        assert!(!is_empty_time_pair(
            schema(vec![grid(false), value("time()", DataType::Float64),]).as_ref(),
            legacy.as_ref()
        ));
        // A value the two routes type differently is not the same answer.
        assert!(!is_empty_time_pair(
            native.as_ref(),
            schema(vec![
                grid(false),
                value("time / Float64(1000)", DataType::Int64)
            ])
            .as_ref()
        ));
        // A third column is a different answer, whatever its type.
        assert!(!is_empty_time_pair(
            native.as_ref(),
            schema(vec![
                grid(false),
                value("time / Float64(1000)", DataType::Float64),
                value("host", DataType::Utf8),
            ])
            .as_ref()
        ));
        // The grid must be the millisecond one both routes compute on, and non-null.
        assert!(!is_empty_time_pair(
            native.as_ref(),
            schema(vec![
                (
                    None,
                    Arc::new(Field::new(
                        "time",
                        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                        false,
                    )),
                ),
                value("time / Float64(1000)", DataType::Float64),
            ])
            .as_ref()
        ));
        assert!(!is_empty_time_pair(
            Arc::new(
                DFSchema::new_with_metadata(
                    vec![
                        (
                            None,
                            Arc::new(Field::new("time", millis(), true).with_metadata(
                                HashMap::from([(
                                    datatypes::schema::TIME_INDEX_KEY.to_string(),
                                    "true".to_string(),
                                )]),
                            )),
                        ),
                        value("time()", DataType::Float64),
                    ],
                    HashMap::new(),
                )
                .unwrap(),
            )
            .as_ref(),
            legacy.as_ref()
        ));
    }

    /// A TQL CTE's declared column list is applied to the columns the TQL plan publishes, each
    /// referenced by the name it stores: `Tag` and `tag` are two different tag columns. The
    /// delimiters a declaration carries stay in the statement: the alias is the declared
    /// identifier's value, so an outer select names the column without them.
    #[tokio::test]
    async fn a_tql_cte_projects_the_columns_it_aliases() {
        let engine = create_promql_test_engine_with_tags(
            crate::options::QueryOptions::default(),
            false,
            ["Tag", "tag"],
        );
        let query_ctx = QueryContext::arc();
        let prom_query = |query: &str| PromQuery {
            query: query.to_string(),
            start: "0".to_string(),
            end: "10".to_string(),
            step: "5s".to_string(),
            lookback: "300s".to_string(),
            alias: None,
        };

        let tql_stmt =
            QueryLanguageParser::parse_promql(&prom_query("some_metric"), &query_ctx).unwrap();
        let tql_plan = engine
            .planner()
            .plan(&tql_stmt, query_ctx.clone())
            .await
            .unwrap();
        let fields = tql_plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert!(fields.iter().any(|field| field == "Tag"), "{fields:?}");

        let aliases = fields
            .iter()
            .enumerate()
            .map(|(index, field)| match field.as_str() {
                "Tag" | "tag" => format!("\"{field}\""),
                _ => format!("\"c{index}\""),
            })
            .collect::<Vec<_>>();
        let stmt = QueryLanguageParser::parse_sql(
            &format!(
                "WITH tql ({}) AS (TQL EVAL (0, 10, '5s') some_metric) SELECT \"Tag\", \"tag\" FROM tql",
                aliases.join(", ")
            ),
            &query_ctx,
        )
        .unwrap();
        let plan = engine
            .planner()
            .plan(&stmt, query_ctx.clone())
            .await
            .unwrap();

        let cte = logical_plan_nodes(&plan)
            .into_iter()
            .find_map(|node| match node {
                LogicalPlan::SubqueryAlias(alias) if alias.alias.table() == "tql" => {
                    Some(alias.input.clone())
                }
                _ => None,
            })
            .expect("the CTE is registered under its own name");
        let LogicalPlan::Projection(projection) = cte.as_ref() else {
            panic!("the CTE aliases its columns: {cte}");
        };
        let sources = projection
            .expr
            .iter()
            .map(|expr| match expr {
                DfExpr::Alias(alias) => match alias.expr.as_ref() {
                    DfExpr::Column(column) => column.name().to_string(),
                    other => panic!("the CTE projects a column: {other}"),
                },
                other => panic!("the CTE aliases every column: {other}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(sources, fields, "each alias binds its own column: {plan}");

        // The outer select names both columns without the delimiters of their declaration.
        let returned = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            vec!["Tag", "tag"],
            returned,
            "the aliases are read by name: {plan}"
        );
        let selected = logical_plan_nodes(&plan)
            .into_iter()
            .find_map(|node| match node {
                LogicalPlan::Projection(projection)
                    if projection
                        .expr
                        .iter()
                        .all(|expr| matches!(expr, DfExpr::Column(_))) =>
                {
                    Some(
                        projection
                            .expr
                            .iter()
                            .map(|expr| match expr {
                                DfExpr::Column(column) => column.flat_name(),
                                other => panic!("the select reads a column: {other}"),
                            })
                            .collect::<Vec<_>>(),
                    )
                }
                _ => None,
            })
            .expect("the select projects its columns");
        assert_eq!(
            vec!["tql.Tag".to_string(), "tql.tag".to_string()],
            selected,
            "each select resolves to the alias it spells: {plan}"
        );

        let (physical, _) = execute_plan(&engine, plan, &query_ctx).await;
        let answered = physical.schema();
        let answered = answered
            .fields()
            .iter()
            .map(|field| (field.name().as_str(), field.data_type().clone()))
            .collect::<Vec<_>>();
        assert_eq!(
            vec![("Tag", DataType::Utf8), ("tag", DataType::Utf8)],
            answered,
            "the answer carries the aliased columns: {physical:?}"
        );
    }

    /// A TQL CTE's declared column list holds the outer SQL's identifiers: an unquoted `Foo` and a
    /// quoted `"Foo"` name two different columns, and each binds the source column at its position.
    #[tokio::test]
    async fn a_tql_cte_declaration_normalizes_like_the_outer_sql() {
        let engine = create_promql_test_engine_with_tags(
            crate::options::QueryOptions::default(),
            false,
            ["Tag", "tag"],
        );
        let query_ctx = QueryContext::arc();
        let prom_query = PromQuery {
            query: "1".to_string(),
            start: "0".to_string(),
            end: "10".to_string(),
            step: "5s".to_string(),
            lookback: "300s".to_string(),
            alias: None,
        };

        let tql_stmt = QueryLanguageParser::parse_promql(&prom_query, &query_ctx).unwrap();
        let fields = engine
            .planner()
            .plan(&tql_stmt, query_ctx.clone())
            .await
            .unwrap()
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(vec!["time", "value"], fields);

        let count_stmt = QueryLanguageParser::parse_sql(
            r#"WITH c(Foo, "Foo") AS (TQL EVAL (0, 10, '5s') 1) SELECT count(*) FROM c"#,
            &query_ctx,
        )
        .unwrap();
        let count_plan = engine
            .planner()
            .plan(&count_stmt, query_ctx.clone())
            .await
            .unwrap();
        assert_eq!(1, count_plan.schema().fields().len(), "{count_plan}");

        let stmt = QueryLanguageParser::parse_sql(
            r#"WITH c(Foo, "Foo") AS (TQL EVAL (0, 10, '5s') 1) SELECT foo, "Foo" FROM c"#,
            &query_ctx,
        )
        .unwrap();
        let plan = engine
            .planner()
            .plan(&stmt, query_ctx.clone())
            .await
            .unwrap();

        let cte = logical_plan_nodes(&plan)
            .into_iter()
            .find_map(|node| match node {
                LogicalPlan::SubqueryAlias(alias) if alias.alias.table() == "c" => {
                    Some(alias.input.clone())
                }
                _ => None,
            })
            .expect("the CTE is registered under its own name");
        let LogicalPlan::Projection(projection) = cte.as_ref() else {
            panic!("the CTE aliases its columns: {cte}");
        };
        let aliases = projection
            .expr
            .iter()
            .map(|expr| match expr {
                DfExpr::Alias(alias) => {
                    let DfExpr::Column(column) = alias.expr.as_ref() else {
                        panic!("the CTE projects a column, not {}", alias.expr);
                    };
                    (alias.name.clone(), column.name().to_string())
                }
                other => panic!("the CTE aliases every column: {other}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(
            vec![
                ("foo".to_string(), fields[0].clone()),
                ("Foo".to_string(), fields[1].clone()),
            ],
            aliases,
            "each declared name binds the column at its position: {cte}"
        );

        let selected = logical_plan_nodes(&plan)
            .into_iter()
            .find_map(|node| match node {
                LogicalPlan::Projection(projection)
                    if projection
                        .expr
                        .iter()
                        .all(|expr| matches!(expr, DfExpr::Column(_))) =>
                {
                    Some(
                        projection
                            .expr
                            .iter()
                            .map(|expr| match expr {
                                DfExpr::Column(column) => column.flat_name(),
                                other => panic!("the select reads a column: {other}"),
                            })
                            .collect::<Vec<_>>(),
                    )
                }
                _ => None,
            })
            .expect("the select projects its columns");
        assert_eq!(
            vec!["c.foo".to_string(), "c.Foo".to_string()],
            selected,
            "the select resolves to the names it spells: {plan}"
        );

        let (_, batches) = execute_plan(&engine, plan, &query_ctx).await;
        let time = batches
            .first()
            .expect("the answer carries rows")
            .column_by_name("foo")
            .expect("the answer names the declared column");
        assert!(
            matches!(time.data_type(), DataType::Timestamp(..)),
            "the first declared name carries the time column: {:?}",
            time.data_type()
        );
        assert_eq!(
            vec![1.0, 1.0, 1.0],
            numeric_values(&batches, "Foo"),
            "the second declared name carries the value column"
        );
    }

    #[tokio::test]
    async fn only_flow_ctes_accept_native_float_counts() {
        let engine = create_promql_test_engine();
        let planner = engine.planner();
        let ctx = native_promql_query_ctx();
        let stmt = QueryLanguageParser::parse_sql(
            "WITH q AS (TQL EVAL (0, 10, '5s') count(some_metric)) SELECT * FROM q",
            &ctx,
        )
        .unwrap();
        let existing = planner.plan(&stmt, QueryContext::arc()).await.unwrap();
        let flow = planner.plan_relation(&stmt, ctx.clone()).await.unwrap();
        assert!(contains_native_fused(&flow));
        assert_eq!(column_names(&existing), column_names(&flow));
        assert!(
            flow.schema()
                .fields()
                .iter()
                .any(|f| f.data_type() == &DataType::Float64)
        );

        // Ordinary SQL must not silently substitute a floating-point column for an integer.
        let err = planner.plan(&stmt, ctx).await.unwrap_err();
        assert!(err.to_string().contains("cannot be published"), "{err}");
    }

    /// A statement whose columns do not pair publishes no plan.
    ///
    /// Publishing a column this cannot fill would change what the CTE means, so such a shape maps
    /// to `None` and the caller refuses the statement rather than publish another route's answer.
    #[test]
    fn a_shape_with_no_faithful_column_mapping_publishes_nothing() {
        // One native value column cannot fill two of the existing plan's value columns.
        let two_values = plan_publishing_marked(
            &[
                ("host", dictionary_label("a")),
                ("ts", time_value()),
                ("lhs.val + rhs.val", ScalarValue::Float64(Some(2.0))),
                ("lhs.val - rhs.val", ScalarValue::Float64(Some(0.0))),
            ],
            "ts",
        );
        for reader in [RelationReader::Cte, RelationReader::Flow] {
            assert!(publish_legacy_schema(native_answer(), &two_values, reader).is_none());
        }

        // A label the native answer keeps and the existing answer does not publish has nothing to
        // be published under.
        let extra_label = plan_publishing_marked(
            &[
                ("ts", time_value()),
                ("val", ScalarValue::Float64(Some(2.0))),
                ("host", ScalarValue::Utf8(Some("a".to_string()))),
                ("dc", ScalarValue::Utf8(Some("x".to_string()))),
            ],
            "ts",
        );
        for reader in [RelationReader::Cte, RelationReader::Flow] {
            assert!(
                publish_legacy_schema(extra_label.clone(), &existing_answer(), reader).is_none()
            );
        }
    }

    #[test]
    fn a_flow_accepts_integer_counts_and_calendar_values_as_doubles() {
        for value in [ScalarValue::Int64(Some(2)), ScalarValue::Int32(Some(2))] {
            let existing = plan_publishing_marked(
                &[
                    ("host", dictionary_label("a")),
                    ("ts", time_value()),
                    ("val", value),
                ],
                "ts",
            );
            assert!(
                publish_legacy_schema(native_answer(), &existing, RelationReader::Cte).is_none()
            );
            assert!(
                publish_legacy_schema(native_answer(), &existing, RelationReader::Flow).is_some()
            );
        }
    }

    #[test]
    fn a_flow_accepts_nullable_native_labels_for_not_null_tags() {
        let native = || {
            plan_publishing_marked(
                &[
                    ("ts", time_value()),
                    ("val", ScalarValue::Float64(Some(2.0))),
                    ("host", ScalarValue::Utf8(None)),
                ],
                "ts",
            )
        };
        let existing = existing_answer();
        assert!(publish_legacy_schema(native(), &existing, RelationReader::Cte).is_none());
        assert!(publish_legacy_schema(native(), &existing, RelationReader::Flow).is_some());
    }

    #[test]
    fn a_flow_accepts_nullable_native_values_for_non_nullable_expressions() {
        // Arithmetic over a count can produce a non-nullable Float64 on the existing route.
        let answer = |value| {
            plan_publishing_marked(
                &[("ts", time_value()), ("val", ScalarValue::Float64(value))],
                "ts",
            )
        };
        let existing = answer(Some(2.0));
        assert!(publish_legacy_schema(answer(None), &existing, RelationReader::Cte).is_none());
        assert!(publish_legacy_schema(answer(None), &existing, RelationReader::Flow).is_some());
    }

    #[test]
    fn a_flow_publishes_the_existing_planners_columns_and_the_natives_value() {
        let native = plan_publishing_marked(
            &[
                ("ts", time_value()),
                ("count(m.val)", ScalarValue::Float64(None)),
                ("code", ScalarValue::Utf8(Some("500".to_string()))),
                ("__name__", ScalarValue::Utf8(Some("m".to_string()))),
            ],
            "ts",
        );
        let existing = plan_publishing_marked(
            &[
                ("code", dictionary_label("500")),
                ("ts", time_value()),
                ("count(m.val)", ScalarValue::Int64(Some(2))),
            ],
            "ts",
        );

        assert!(
            publish_legacy_schema(native.clone(), &existing, RelationReader::Cte).is_none(),
            "a CTE reads the count's integer and the native float as different columns"
        );
        let published = publish_legacy_schema(native, &existing, RelationReader::Flow)
            .expect("the sink's value column is DOUBLE on either route");
        assert_eq!(
            column_names(&published),
            vec!["code", "ts", "count(m.val)"],
            "the sink keeps the existing planner's column order and names"
        );
        assert_eq!(
            published
                .schema()
                .field_with_name(None, "count(m.val)")
                .unwrap()
                .data_type(),
            &DataType::Float64,
            "the sink keeps the native value type: {}",
            published.schema()
        );
        let LogicalPlan::Projection(projection) = &published else {
            panic!("the native plan is wrapped in a projection: {published}");
        };
        assert!(
            matches!(
                &projection.expr[2],
                DfExpr::Alias(alias) if matches!(alias.expr.as_ref(), DfExpr::Column(_))
            ),
            "the count is published as it is, not cast: {published}"
        );
    }

    #[test]
    fn a_flow_publishes_columns_across_a_schema_metadata_difference() {
        let columns = [
            ("ts", time_value()),
            ("val", ScalarValue::Float64(Some(2.0))),
        ];
        let native = plan_publishing_marked(&columns, "ts");
        let existing =
            plan_publishing_with_metadata(&columns, "ts", std::collections::HashMap::new());

        assert!(
            publish_legacy_schema(native.clone(), &existing, RelationReader::Cte).is_none(),
            "a CTE's schema metadata is the statement's"
        );
        let published = publish_legacy_schema(native, &existing, RelationReader::Flow)
            .expect("the sink keeps no schema metadata");
        assert_eq!(column_names(&published), vec!["ts", "val"]);
    }

    /// Labels are paired by name, so a series with several labels of the same type still pairs, and
    /// each label keeps its own values.
    #[test]
    fn labels_of_one_type_are_paired_by_name() {
        let native = plan_publishing_marked(
            &[
                ("ts", time_value()),
                ("rate(pf[2m])", ScalarValue::Float64(Some(2.0))),
                ("loc", ScalarValue::Utf8(Some("A".to_string()))),
                ("sensor", ScalarValue::Utf8(Some("s1".to_string()))),
                ("__name__", ScalarValue::Utf8(Some("pf".to_string()))),
            ],
            "ts",
        );
        let existing = plan_publishing_marked(
            &[
                ("sensor", dictionary_label("s1")),
                ("ts", time_value()),
                (
                    "prom_rate(ts_range,value,ts,Int64(120000))",
                    ScalarValue::Float64(Some(2.0)),
                ),
                ("loc", dictionary_label("A")),
            ],
            "ts",
        );

        let published = publish_legacy_schema(native, &existing, RelationReader::Cte)
            .expect("each label has one native column of its name");

        assert!(
            publishes_columns(
                published.schema().as_ref(),
                existing.schema().as_ref(),
                RelationReader::Cte,
            ),
            "{}",
            published.schema()
        );
        let LogicalPlan::Projection(projection) = &published else {
            panic!("the native plan is wrapped in a projection: {published}");
        };
        let sources = projection
            .expr
            .iter()
            .map(|expr| {
                let mut columns = expr.column_refs().into_iter();
                let column = columns.next().unwrap().name.clone();
                assert!(columns.next().is_none());
                column
            })
            .collect::<Vec<_>>();
        assert_eq!(sources, vec!["sensor", "ts", "rate(pf[2m])", "loc"]);
    }

    /// The time index is paired by its marker, so a native answer that had to name its grid
    /// differently publishes it under the existing planner's name.
    #[test]
    fn the_time_index_is_paired_by_its_marker() {
        let renamed_time = plan_publishing_marked(
            &[
                ("native_time_0", time_value()),
                ("val", ScalarValue::Float64(Some(2.0))),
                ("host", ScalarValue::Utf8(Some("a".to_string()))),
            ],
            "native_time_0",
        );
        let existing = plan_publishing_marked(
            &[
                ("host", dictionary_label("a")),
                ("ts", time_value()),
                ("val", ScalarValue::Float64(Some(2.0))),
            ],
            "ts",
        );
        let published =
            publish_legacy_schema(renamed_time, &existing, RelationReader::Cte).unwrap();
        assert!(publishes_columns(
            published.schema().as_ref(),
            existing.schema().as_ref(),
            RelationReader::Cte,
        ));
    }

    #[tokio::test]
    async fn test_get_inferred_parameter_types_arrow_cast() {
        let plan = parse_sql_to_plan("SELECT $1::INT64, $2::FLOAT64, $3::INT16, $4::INT32, $5::UINT8, $6::UINT16, $7::UINT32").await;
        let types = DfLogicalPlanner::get_inferred_parameter_types(&plan).unwrap();

        assert_eq!(types.get("$1"), Some(&Some(DataType::Int64)));
        assert_eq!(types.get("$2"), Some(&Some(DataType::Float64)));
        assert_eq!(types.get("$3"), Some(&Some(DataType::Int16)));
        assert_eq!(types.get("$4"), Some(&Some(DataType::Int32)));
        assert_eq!(types.get("$5"), Some(&Some(DataType::UInt8)));
        assert_eq!(types.get("$6"), Some(&Some(DataType::UInt16)));
        assert_eq!(types.get("$7"), Some(&Some(DataType::UInt32)));

        let plan = parse_sql_to_plan("SELECT $1::INT8, $2::FLOAT8, $3::INT2, $4::INT8").await;
        let types = DfLogicalPlanner::get_inferred_parameter_types(&plan).unwrap();

        assert_eq!(types.get("$1"), Some(&Some(DataType::Int64)));
        assert_eq!(types.get("$2"), Some(&Some(DataType::Float64)));
        assert_eq!(types.get("$3"), Some(&Some(DataType::Int16)));
    }

    /// A derived column keeps the name the subquery published, so a reference to
    /// it must fold the same way: an alias folded on one side only leaves the
    /// column unresolved.
    #[tokio::test]
    async fn test_subquery_alias_and_reference_fold_together() {
        for (sql, expected) in [
            ("SELECT KPI FROM (SELECT 1 AS KPI) t", "kpi"),
            ("SELECT Значение FROM (SELECT 1 AS Значение) t", "Значение"),
        ] {
            let plan = parse_sql_to_plan(sql).await;

            assert_eq!(1, plan.schema().fields().len(), "{sql}");
            assert_eq!(
                expected,
                plan.schema().field(0).name(),
                "{sql}\n{}",
                plan.display_indent()
            );
        }
    }

    /// A flow's statement, as the operator hands it to [`LogicalPlanner::plan_relation`].
    fn flow_statement(query: &str, query_ctx: &QueryContextRef) -> QueryStatement {
        flow_statement_as(query, None, query_ctx)
    }

    fn flow_statement_as(
        query: &str,
        alias: Option<&str>,
        query_ctx: &QueryContextRef,
    ) -> QueryStatement {
        let prom_query = PromQuery {
            query: query.to_string(),
            start: "0".to_string(),
            end: "10".to_string(),
            step: "5s".to_string(),
            lookback: "300s".to_string(),
            alias: alias.map(str::to_string),
        };
        QueryLanguageParser::parse_promql(&prom_query, query_ctx).unwrap()
    }

    #[tokio::test]
    async fn flow_preserves_series_identity_when_dropping_metric_names() {
        let engine = create_promql_test_engine();
        let planner = engine.planner();
        let ctx = native_promql_query_ctx();
        // Classify the native output directly: a legacy projection can reject or rename
        // this destination before the flow's identity check runs.
        let stmt = flow_statement(
            r#"count_values("__name__", some_metric{tag_0="a"} or some_metric{tag_0="b"})"#,
            &ctx,
        );
        let plan = planner.plan(&stmt, ctx.clone()).await.unwrap();
        assert!(contains_native_fused(&plan));
        assert!(flow_name(&plan, None) == FlowName::Varying);

        for query in [
            "sum by (__name__) (some_metric or other_metric)",
            "count by (__name__) (some_metric or other_metric)",
            r#"count_values by (__name__) ("code", some_metric or other_metric)"#,
            "sum by (__name__) (some_metric or sum(some_metric))",
            "sum by (__name__) (some_metric or vector(0))",
            "sum by (__name__) (some_metric or other_metric or some_metric)",
            "sum by (__name__) (sum(some_metric) or other_metric or vector(0))",
            "sort(sum by (__name__) (some_metric or other_metric))",
            "some_metric or on(__name__) other_metric",
            "(some_metric or other_metric) or on(__name__) some_metric",
            "some_metric or (other_metric or on(__name__) some_metric)",
            r#"label_replace(some_metric or other_metric, "tag_0", "same", "tag_0", ".*")"#,
        ] {
            let stmt = flow_statement(query, &ctx);
            let err = planner.plan_relation(&stmt, ctx.clone()).await.unwrap_err();
            let message = common_error::ext::ErrorExt::output_msg(&err);
            assert!(
                message.contains("Cannot drop `__name__`"),
                "{query}: {message}"
            );
        }
        for query in [
            "sum by (__name__) (some_metric)",
            r#"sum by (__name__) (some_metric{tag_0="a"} or some_metric{tag_0="b"})"#,
            r#"sum by (__name__) (some_metric{tag_0="a"} or some_metric{tag_0="b"} or some_metric)"#,
            r#"count_values by (__name__) ("code", some_metric or some_metric)"#,
            "sum by (__name__) (rate(some_metric[1m]) or rate(other_metric[1m]))",
            r#"some_metric or other_metric or some_metric{tag_0="a"}"#,
            "sum by (tag_0) (some_metric) or sum by (tag_0) (other_metric) or sum by (tag_0) (some_metric)",
            "sum(some_metric) or sum(other_metric) or vector(0)",
            "sum by (__name__) (sum(some_metric) or sum(other_metric) or vector(0))",
            "some_metric or other_metric",
            "sum(sum by (__name__) (some_metric or other_metric))",
            "sum by (tag_0) (some_metric or other_metric)",
        ] {
            let stmt = flow_statement(query, &ctx);
            let plan = planner
                .plan_relation(&stmt, ctx.clone())
                .await
                .unwrap_or_else(|err| panic!("{query}: {err}"));
            assert!(contains_native_fused(&plan), "{query}: {plan}");
        }

        for query in [
            "sum by (__name__) (some_metric or other_metric)",
            "count by (__name__) (some_metric or other_metric)",
            "sort(sum by (__name__) (some_metric or other_metric))",
            "sort(some_metric or on(__name__) other_metric)",
            "(some_metric or on(__name__) other_metric) > 0",
            "0 < sum by (__name__) (some_metric or other_metric)",
        ] {
            let stmt = flow_statement_as(query, Some("n"), &ctx);
            let err = planner.plan_relation(&stmt, ctx.clone()).await.unwrap_err();
            let message = common_error::ext::ErrorExt::output_msg(&err);
            assert!(
                message.contains("Cannot drop `__name__`"),
                "{query} AS n: {message}"
            );
        }
        for query in [
            "sum by (__name__) (some_metric)",
            r#"sum by (__name__) (some_metric{tag_0="a"} or some_metric{tag_0="b"})"#,
            "some_metric or other_metric",
            "sort(some_metric or other_metric)",
            "topk(5, some_metric or other_metric)",
            "(some_metric or other_metric) > 0",
            "0 < (some_metric or other_metric)",
        ] {
            let stmt = flow_statement_as(query, Some("n"), &ctx);
            let plan = planner
                .plan_relation(&stmt, ctx.clone())
                .await
                .unwrap_or_else(|err| panic!("{query} AS n: {err}"));
            assert!(contains_native_fused(&plan), "{query} AS n: {plan}");
        }
        let stmt = QueryLanguageParser::parse_sql(
            "WITH q AS (TQL EVAL (0, 10, '5s') sum by (__name__) (some_metric or other_metric)) SELECT * FROM q",
            &ctx,
        ).unwrap();
        assert!(planner.plan_relation(&stmt, ctx.clone()).await.is_err());
        assert!(contains_native_fused(
            &planner.plan(&stmt, ctx).await.unwrap()
        ));
    }
}
