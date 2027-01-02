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

//! The native fused-series route of the PromQL planner.
//!
//! [`PromPlanner::try_plan_native_fused`] offers the whole statement to the native compiler and,
//! when it is accepted, plans it as [`FusedSeries`] nodes over the selectors' table scans.
//! For splittable aggregates, a `Partial` producer sends state through `SeriesRepartitionExec`
//! to a `Final` consumer. Aggregates without mergeable state, such as `quantile`, can still be
//! planned over segments. A statement the native route declines is not planned at all: the offer
//! fails with the cause the route recorded.
//!
//! The row output schema is the time index, then the value fields, then the tags: the same shape a
//! `SeriesNormalize` output has. A statement that reads no data is planned as one node without a
//! scan.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common_catalog::consts::{FILE_ENGINE, METRIC_ENGINE, MITO_ENGINE, MITO2_ENGINE};
use common_query::native_histogram::native_histogram_value_type;
use common_query::series_frame::frame_schema_with;
use common_telemetry::debug;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, TimeUnit as ArrowTimeUnit};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DFSchemaRef, TableReference};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::TableSource;
use datafusion::logical_expr::{
    EmptyRelation, Extension, LogicalPlan, LogicalPlanBuilder, TableScanBuilder, Union,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr as DfExpr;
use datafusion_expr::Expr;
use datatypes::data_type::DataType as _;
use datatypes::series::frame::FrameLabelMode;
use datatypes::series::samples::{FieldSpec, SeriesSchema};
use datatypes::series::time::EvalGrid;
use datatypes::series::{OMITTED_LABELS_DIGEST, SeriesOrdering};
use futures::future::BoxFuture;
use promql::extension_plan::{
    FieldKind, FrameRedeclare, FusedOutputFormat, FusedSeries, FusedSeriesBinding, FusedSeriesExec,
    InputLocality, RawSeriesSource, RowSeriesSource, input_locality, keys_survive_metadata_drop,
    matching_operands_drop_key,
};
use promql::native::label_demand::{
    DroppedLabels, LabelDemand, SERIES_ID_LABEL, is_stand_in, matching_label_demands,
    source_label_demands,
};
use promql::native::plan::{
    BoundInput, InstantValue, NativeExpr, NativeNode, NativeTree, NativeType,
    binary_output_field_kind, fused_output_tags, native_tree_failure, native_tree_supported,
    pointwise_input, uniform_field_kind,
};
use promql::native::segment::{
    self, ColocationRoute, NATIVE_ORDERING, RegionalBinaryPair, RegionalPlacement, SelectorRoute,
    build_regional_binary_pair, canonical_boundary_stages, canonical_local_prefix,
    contains_canonical_merge, contains_global_consumer, evaluated_frame_stages,
    region_local_segment, regional_placement, segment_tree, with_row_name_column,
};
// Re-exported for the dist planner's commutativity check, `crate::planner` and tests.
pub(crate) use promql::native::segment::{
    is_sourced_plan, is_typed_empty_input, pointwise_operand,
};
use promql::raw_time::RawTimeUnit;
use promql_parser::label::{METRIC_NAME, MatchOp, Matcher, Matchers};
use promql_parser::parser::value::ValueType;
use promql_parser::parser::{
    EvalStmt, Expr as PromExpr, MatrixSelector, ParenExpr, SubqueryExpr, VectorSelector,
};
use session::context::{MetricDiscoveryScope, QueryContextRef};
use snafu::ResultExt;
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME, LOGICAL_TABLE_METADATA_KEY,
    METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY, is_metric_engine_internal_column,
};
use table::metadata::TableInfo;

use crate::dist_plan::requires_single_region_route;
use crate::parser::AliasExpr;
use crate::promql::error::{
    DataFusionPlanningSnafu, NativeDeclinedSnafu, Result, TimeIndexNotFoundSnafu,
    UnsupportedExprSnafu,
};
use crate::promql::native_compile::{
    CompiledInput, CompiledInputOrigin, CompiledTree, InfoInput, bind_evaluated_binary,
    bind_evaluated_broadcast, compile_selectors_with_grid, compile_statement_with_grid, info_input,
    native_vector_matching, statement_grid, subquery_child_grid,
};
use crate::promql::planner::{
    DB_COLUMN_MATCHER, DEFAULT_FIELD_COLUMN, DEFAULT_TIME_INDEX_COLUMN, FIELD_COLUMN_MATCHER,
    GrownStack, PromPlanner, SCHEMA_COLUMN_MATCHER,
};
use crate::query_engine::QueryEngineState;

/// The query option that turns the native fused-series route on for one query.
///
/// Set per request (HTTP hints header, gRPC context key) or per session
/// (`SET query.experimental_native_promql = ...`); the engine-wide
/// [`QueryOptions::experimental_native_promql`] is the default. The planner reads the resolved
/// [`NativePromqlExtension`](crate::options::NativePromqlExtension), not this key.
///
/// [`QueryOptions::experimental_native_promql`]: crate::options::QueryOptions::experimental_native_promql
pub const NATIVE_PROMQL_EXTENSION_KEY: &str = "query.experimental_native_promql";

/// Whether the query options of one query ask for the native fused-series route.
///
/// The snapshot only holds validated booleans, so a case-insensitive `true` comparison suffices.
pub(crate) fn native_promql_requested(query_ctx: &QueryContextRef) -> bool {
    query_ctx
        .extension(NATIVE_PROMQL_EXTENSION_KEY)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

/// Whether one query asks for the native fused-series route: the value in
/// [`QueryContext::query_option_snapshot`] if stated, otherwise `engine_default`.
///
/// For callers that decide before planning, e.g. the frontend scoping metric discovery.
pub fn native_promql_resolved(
    query_ctx: &QueryContextRef,
    engine_default: bool,
) -> crate::error::Result<bool> {
    let snapshot = query_ctx.query_option_snapshot().map_err(|error| {
        crate::error::InvalidQueryContextExtensionSnafu {
            reason: error.to_string(),
        }
        .build()
    })?;
    Ok(
        match snapshot.extensions().get(NATIVE_PROMQL_EXTENSION_KEY) {
            Some(value) => value.eq_ignore_ascii_case("true"),
            None => engine_default,
        },
    )
}

/// Whether `plan` is a native raw PromQL plan whose region reads can share one query-wide body
/// budget without deadlock.
///
/// That holds for a chain of [`FusedSeriesExec`] nodes: each drains its inputs while polling, so a
/// region body holding a permit keeps progressing. Any other multi-input node disqualifies the
/// plan.
pub(crate) fn native_raw_plan_bounds_region_reads(plan: &Arc<dyn ExecutionPlan>) -> bool {
    fn walk(node: &dyn ExecutionPlan, fused: &mut usize) -> bool {
        let is_fused = node.is::<FusedSeriesExec>();
        if is_fused {
            *fused += 1;
        }
        if node.children().len() > 1 && !is_fused {
            return false;
        }
        node.children()
            .iter()
            .all(|child| walk(child.as_ref(), fused))
    }

    let mut fused = 0;
    walk(plan.as_ref(), &mut fused) && fused > 0
}

/// One prepared occurrence of a selector.
#[derive(Clone)]
struct PreparedInput {
    scan: LogicalPlan,
    /// The raw-series layout.
    schema: Arc<SeriesSchema>,
    metric: Option<Arc<str>>,
    time: String,
    tags: Vec<String>,
    /// The table is split into regions along a partition column.
    partitioned: bool,
    /// A partition column is not a tag, so one series can span regions.
    split_series: bool,
    /// A verified rewrite onto a physical Narthex metric table filtered by `__table_id`.
    verified_narthex: bool,
}

/// The inputs a statement prepared, and what they agree on.
struct PreparedInputs {
    inputs: Vec<PreparedInput>,
    regional_groups: HashMap<usize, (DiscoveredScanGroup, Matchers, Vec<AlternativeGroup>)>,
    logical_ids_differ: bool,
    statement_kind: Option<FieldKind>,
}

/// One selector occurrence as the compiler binds it.
struct SelectorIdentity {
    name: Option<String>,
    matchers: Matchers,
    offset_ms: i64,
    /// The raw anchor, not anchor minus offset, as the compiler records it.
    at_ms: Option<i64>,
}

/// A physical table a discovered metric scans, resolved once per backing table.
#[derive(Clone)]
struct DiscoveredPhysical {
    table_ref: TableReference,
    source: Arc<dyn TableSource>,
    schema: datafusion::arrow::datatypes::SchemaRef,
    table: table::TableRef,
}

/// One logical metric a discovered scan answers for.
struct DiscoveredMember {
    metric: Arc<str>,
    logical_id: u32,
    tags: Vec<String>,
    projected_names: Vec<String>,
}

/// One scan shared by the compatible discovered metrics it was built for.
struct DiscoveredScanGroup {
    physical: DiscoveredPhysical,
    /// The value fields this group reads from its physical table.
    fields: Vec<String>,
    members: Vec<DiscoveredMember>,
}

/// The canonical layout a discovered selector publishes; a group naming its value field
/// differently re-declares it to this layout.
struct DiscoveredLayout {
    schema: Arc<SeriesSchema>,
    fields: Vec<String>,
    time: String,
    /// The first discovered metric's name, bound when the selector reads only that metric.
    metric: Arc<str>,
}

/// The output tags, row tags, value fields and time column a statement's rows layout publishes.
type RowsLayout = (Vec<String>, Vec<String>, Vec<String>, String);

/// The metric name, time index column and tag columns one source is bound to.
type SourceBinding = (Option<Arc<str>>, String, Vec<String>);

/// A fully placed native operand and the evaluated layout its frame carries.
struct NativeFramePlan {
    plan: LogicalPlan,
    output: NativeType,
    tags: Vec<String>,
    kind: FieldKind,
    time: String,
    grid: Arc<EvalGrid>,
}

enum NativePlanned {
    Rows(LogicalPlan),
    Frame(NativeFramePlan),
}

fn native_planned(
    plan: LogicalPlan,
    metadata: Option<(NativeType, Vec<String>)>,
    kind: FieldKind,
    time: String,
    grid: Arc<EvalGrid>,
) -> NativePlanned {
    match metadata {
        Some((output, tags)) => NativePlanned::Frame(NativeFramePlan {
            plan,
            output,
            tags,
            kind,
            time,
            grid,
        }),
        None => NativePlanned::Rows(plan),
    }
}

thread_local! {
    /// The cause recorded by the last refusal, reported by the offer that receives its `None`.
    ///
    /// Refusals happen in plain functions that can only return `None`, so the cause travels beside
    /// it. One statement is planned on one thread.
    static NATIVE_DECLINE: std::cell::Cell<Option<&'static str>> =
        const { std::cell::Cell::new(None) };
    /// Native attempts made on this thread; tests use it to bound planning work on refused chains.
    #[cfg(test)]
    static NATIVE_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The cause last reported for a refused offer, for tests.
    #[cfg(test)]
    static REPORTED_DECLINE: std::cell::Cell<Option<&'static str>> =
        const { std::cell::Cell::new(None) };
}

/// The cause reported when a refusal was answered without recording one.
const NATIVE_DECLINE_UNRECORDED: &str = "cause_not_recorded";

/// Records `reason` as the cause the offer reports, replacing the one an attempt left behind.
fn record_native_decline(reason: &'static str) {
    NATIVE_DECLINE.with(|record| record.set(Some(reason)));
}

/// Refuses the expression, recording `reason` as the cause the offer will fail with.
fn declined<T>(reason: &'static str) -> Option<T> {
    record_native_decline(reason);
    None
}

/// Takes the cause the last refusal recorded, if it recorded one.
fn take_native_decline() -> Option<&'static str> {
    NATIVE_DECLINE.with(|record| record.replace(None))
}

/// The refusal of a statement the route was offered and cannot plan, reported with `reason`.
pub(super) fn declined_statement(reason: &'static str) -> crate::promql::error::Error {
    debug!("Native PromQL route declined this expression ({reason})");
    crate::metrics::NATIVE_PROMQL_DECLINED_TOTAL
        .with_label_values(&[reason])
        .inc();
    #[cfg(test)]
    REPORTED_DECLINE.with(|reported| reported.set(Some(reason)));
    NativeDeclinedSnafu {
        reason: reason.to_string(),
    }
    .build()
}

/// Clears the attempt count and answers how many attempts this thread made since the last call.
#[cfg(test)]
pub(crate) fn take_native_attempts() -> usize {
    NATIVE_ATTEMPTS.with(|attempts| attempts.replace(0))
}

/// Takes the cause the route last reported for a refused offer.
#[cfg(test)]
pub(crate) fn take_reported_decline() -> Option<&'static str> {
    REPORTED_DECLINE.with(|reported| reported.replace(None))
}

/// The labels each source occurrence of `fused` carries, including `__name__` when the node binds
/// a metric name.
pub(crate) fn fused_source_tags(fused: &FusedSeries) -> Vec<Vec<String>> {
    let binding = fused.binding();
    let mut tags = binding.tags.clone();
    if binding.metric_name.is_some() && !tags.iter().any(|tag| tag == METRIC_NAME) {
        tags.push(METRIC_NAME.to_string());
    }
    let source_count = fused
        .tree()
        .root()
        .inputs()
        .into_iter()
        .map(|input| input.source_index + 1)
        .max()
        .unwrap_or_default();
    vec![tags; source_count]
}

/// The regional match over `fused`, when it pairs two same-table scans. The result names the
/// labels its matching determines and both operands and result keep unchanged.
pub(crate) fn regional_binary_pair(fused: &FusedSeries) -> Option<RegionalBinaryPair> {
    if fused.format() != FusedOutputFormat::PlainRows
        || fused.is_canonical_producer()
        || fused.reads_aggregate_state()
    {
        return None;
    }
    let children = fused.children();
    if children.len() != 2 || !same_table_scans(children) {
        return None;
    }
    let source_tags = fused_source_tags(fused);
    build_regional_binary_pair(fused.tree().root(), &source_tags)
}

/// What the native region-local nodes of a plan require of the physical route.
#[derive(Default)]
pub(crate) struct RegionalRoute {
    pair: Option<RegionalBinaryPair>,
    single_region: bool,
    whole_series: bool,
}

impl RegionalRoute {
    /// The admitted regional binary pair, if the plan holds one.
    pub(crate) fn pair(&self) -> Option<&RegionalBinaryPair> {
        self.pair.as_ref()
    }

    /// Whether a bare multi-scan node that no matching key routes together
    /// requires the complete physical route to have one region.
    pub(crate) fn requires_single_region(&self) -> bool {
        self.single_region
    }

    /// Whether a native node over bare scans requires routes that keep every series in one region.
    pub(crate) fn requires_whole_series_routes(&self) -> bool {
        self.whole_series
    }
}

/// Whether `fused` reads bare table scans and so needs every series to stay in one region.
pub(crate) fn requires_whole_series_route(fused: &FusedSeries) -> bool {
    !fused.is_canonical_producer()
        && !fused.children().is_empty()
        && fused
            .children()
            .iter()
            .all(|child| matches!(child, LogicalPlan::TableScan(_)))
}

/// The regional and whole-series route requirements anywhere in `plan`.
///
/// The first admitted pair ends the walk.
pub(crate) fn regional_route_on_plan(
    plan: &LogicalPlan,
) -> datafusion::common::Result<RegionalRoute> {
    let mut route = RegionalRoute::default();
    plan.apply(|plan| {
        if let LogicalPlan::Extension(extension) = plan
            && let Some(fused) = extension.node.as_any().downcast_ref::<FusedSeries>()
        {
            let pair = regional_binary_pair(fused);
            if pair.is_none() && requires_single_region_route(fused) {
                route.single_region = true;
            }
            route.whole_series |= requires_whole_series_route(fused);
            if let Some(pair) = pair {
                route.pair = Some(pair);
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(route)
}

/// The physical partition keys of a plain table layout that a match can carry unchanged: each
/// must be a non-null string tag column and not a reserved `__` label.
fn regional_routing_keys(table_info: &TableInfo) -> Option<Vec<String>> {
    let meta = &table_info.meta;
    let columns = meta.schema.column_schemas();
    let partition_keys = &meta.partition_key_indices;
    if partition_keys.is_empty() {
        return None;
    }
    let mut keys = Vec::with_capacity(partition_keys.len());
    for &index in partition_keys {
        let column = columns.get(index)?;
        if column.is_time_index()
            || column.is_nullable()
            || !column.data_type.is_string()
            || column.name.is_empty()
            || column.name.starts_with("__")
            || keys.iter().any(|key| key == &column.name)
        {
            return None;
        }
        keys.push(column.name.clone());
    }
    Some(keys)
}

/// The physical partition keys when the resolved table is a plain layout and an admitted pair
/// determines and keeps every one of them unchanged.
pub(crate) fn regional_binary_pair_table_matches(
    table_info: &TableInfo,
    pair: &RegionalBinaryPair,
) -> Option<Vec<String>> {
    let keys = regional_routing_keys(table_info)?;
    keys.iter().all(|key| pair.preserves(key)).then_some(keys)
}

impl PromPlanner {
    /// Selects the fields a selector reads and refuses a missing, text or empty selection.
    fn admit_selected_fields<'a>(
        field_column_matcher: Option<&[Matcher]>,
        table_fields: &[String],
        field_data_type: impl Fn(&str) -> Option<&'a ArrowDataType>,
    ) -> Option<Vec<String>> {
        let reads_a_field_selection = field_column_matcher.is_some();
        let selected_fields = match field_column_matcher {
            Some(field_matchers) => {
                let Ok(fields) = Self::field_columns_selected_by(field_matchers, table_fields)
                else {
                    return declined("field_selector_names_a_column_the_table_lacks");
                };
                fields
            }
            None => table_fields.to_vec(),
        };
        let mut fields = Vec::with_capacity(selected_fields.len());
        for name in &selected_fields {
            let Some(data_type) = field_data_type(name.as_str()) else {
                return declined("field_missing_from_source_schema");
            };
            if Self::string_value_data_type(data_type).is_none() {
                fields.push(name.clone());
            }
        }
        if fields.len() != selected_fields.len() {
            return declined(if reads_a_field_selection {
                "field_selector_names_a_text_column"
            } else {
                "text_field_is_not_a_table_key"
            });
        }
        if fields.is_empty() {
            return declined("selector_reads_no_field");
        }
        Some(fields)
    }

    /// Builds the scan of the one logical table the current context is bound to. The caller has
    /// already preprocessed this selector's matchers and set the context to its table. Only a named
    /// selector takes the no-row shortcut; a discovered table always yields a scan its caller wraps.
    async fn prepare_one_scan(
        &mut self,
        matchers: Matchers,
        alternative_groups: &[AlternativeGroup],
        logical_scan_id: &mut Option<u32>,
        logical_ids_differ: &mut bool,
        statement_kind: &mut Option<FieldKind>,
        named_selector: bool,
    ) -> Result<Option<PreparedInput>> {
        let (Some(metric), Some(time)) = (
            self.ctx.table_name.clone(),
            self.ctx.time_index_column.clone(),
        ) else {
            return Ok(declined("selector_without_table_or_time_index"));
        };
        let tags = self.ctx.tag_columns.clone();
        let reads_a_field_selection = self.ctx.field_column_matcher.is_some();
        // Built by the existing path's method so both paths read the same columns.
        let table_ref = self.table_ref()?;
        let mut input = self.create_table_scan_plan(table_ref).await?;
        let selector_reads_no_row = named_selector
            && selector_matches_no_row(&matchers, alternative_groups, input.schema());
        let Some(fields) = Self::admit_selected_fields(
            self.ctx.field_column_matcher.as_deref(),
            &self.ctx.field_columns,
            |name| Self::field_column_type(input.schema(), name),
        ) else {
            return Ok(None);
        };
        let mut read: Vec<&str> = tags.iter().map(String::as_str).collect();
        read.push(time.as_str());
        read.extend(fields.iter().map(String::as_str));
        let input_schema = input.schema();
        if row_matchers_need_a_dropped_column(
            &matchers,
            alternative_groups,
            |name| Self::find_case_sensitive_column(input_schema, name),
            &read,
        ) {
            return Ok(declined(
                "field_selector_and_row_matcher_need_different_columns",
            ));
        }
        let logical_scan = metric_scan_and_table_id(&input);
        let has_verified_metric_rewrite = logical_scan.is_some();
        let verified_logical_id = logical_scan.as_ref().map(|(_, _, id)| *id);
        // Two logical tables over one physical table scan the same table; only their ids tell the
        // metrics apart.
        if let Some(table_id) = verified_logical_id
            && !selector_reads_no_row
        {
            match *logical_scan_id {
                None => *logical_scan_id = Some(table_id),
                Some(first) if first != table_id => *logical_ids_differ = true,
                Some(_) => {}
            }
        }
        let scan = match logical_scan {
            Some((mut scan, predicate, _)) => {
                let Some(projection) =
                    field_first_projection(&scan, &fields, &self.ctx.field_columns)
                else {
                    return Ok(declined("field_missing_from_source_schema"));
                };
                scan.filters.push(predicate);
                scan = TableScanBuilder::from(scan)
                    .with_projection(Some(projection))
                    .build()
                    .context(DataFusionPlanningSnafu)?;
                input = LogicalPlan::TableScan(scan.clone());
                scan
            }
            None => {
                // The existing plan reads a time index in another unit than milliseconds under a
                // projection that casts or reorders it. The raw series scan and a row source read
                // the column as stored, so this route takes the scan below it.
                if let LogicalPlan::Projection(projection) = &input
                    && let LogicalPlan::TableScan(scan) = projection.input.as_ref()
                {
                    input = LogicalPlan::TableScan(scan.clone());
                }
                match &input {
                    LogicalPlan::TableScan(plain) => {
                        let plain = plain.clone();
                        // A plain scan reads every column; narrowing it means projecting the
                        // selection, since the raw series scan reports one field per field column it
                        // is handed.
                        if !reads_a_field_selection {
                            plain
                        } else {
                            let Some(projection) =
                                field_first_projection(&plain, &fields, &self.ctx.field_columns)
                            else {
                                return Ok(declined("field_missing_from_source_schema"));
                            };
                            let scan = TableScanBuilder::from(plain)
                                .with_projection(Some(projection))
                                .build()
                                .context(DataFusionPlanningSnafu)?;
                            input = LogicalPlan::TableScan(scan.clone());
                            scan
                        }
                    }
                    _ => return Ok(declined("selector_plan_is_not_a_table_scan")),
                }
            }
        };
        let table = self.table_from_source(&scan.source)?;
        let table_meta = &table.table_info().meta;
        let partitioned = table_meta.partition_column_names().next().is_some();
        let verified_narthex_metric = has_verified_metric_rewrite
            && table_meta.engine == METRIC_ENGINE_NAME
            && table_meta.options.is_narthex_physical_table();
        // Checked here because a physical-planning refusal is an error, not a fallback. A
        // file-engine table reads through a `RowSeriesSource`, which sorts its rows into series; a
        // metric-engine selector needs its verified logical rewrite or names the physical table.
        //
        // A physical table keys series by `__table_id` and `__tsid`, which are not labels, so two
        // logical tables with equal labels store two series under one label set. Prometheus answers
        // one series per label set, so such a selector reads through a source that merges them. A
        // logical selector's scan is already rewritten to the physical table, so only a scan
        // without that rewrite names it.
        let reads_rows = table_meta.engine == FILE_ENGINE;
        let physical_metric_table = !has_verified_metric_rewrite
            && table_meta.engine == METRIC_ENGINE_NAME
            && table_meta
                .options
                .extra_options
                .contains_key(PHYSICAL_TABLE_METADATA_KEY);
        if !reads_rows
            && (!supports_native_raw_series(&table_meta.engine)
                || (table_meta.engine == METRIC_ENGINE_NAME
                    && !has_verified_metric_rewrite
                    && !physical_metric_table))
        {
            return Ok(declined("engine_without_raw_series_scanner"));
        }
        // This route names every series it reads by the table, so a tag column named `__name__` has no
        // label to be read as, and dropping it would merge the series it tells apart.
        if tags.iter().any(|tag| tag == METRIC_NAME) {
            return Ok(declined("tag_named_metric_name"));
        }
        // Admitted: such inputs are read through a raw source, which reconciles the fragments.
        let split_series = !table_meta
            .partition_column_names()
            .all(|column| tags.iter().any(|tag| tag == column));
        // Every field must read as one kind: `Float64` or the native histogram struct; any other
        // type, or a statement whose fields disagree, refuses the statement. The raw scan casts
        // numeric fields to `Float64`, and the answer publishes `Float64` even where the existing
        // plan keeps the field's own type, as in the Prometheus data model.
        let read_types = fields
            .iter()
            .map(|field| Self::field_column_type(input.schema(), field).map(read_field_type))
            .collect::<Vec<_>>();
        let Some(field_kind) =
            uniform_field_kind(read_types.iter().map(|data_type| data_type.as_ref()))
        else {
            return Ok(declined("mixed_field_kinds"));
        };
        if statement_kind.is_some_and(|kind| kind != field_kind) {
            return Ok(declined("selectors_disagree_on_field_kind"));
        }
        *statement_kind = Some(field_kind);
        let series_schema = Arc::new(SeriesSchema {
            fields: fields
                .iter()
                .map(|name| FieldSpec {
                    name: Arc::from(name.as_str()),
                })
                .collect::<Vec<_>>()
                .into(),
            eval_grid: None,
        });
        // The time filter is added after compiling, once the occurrence's window is known.
        if !reads_rows && !matches!(input, LogicalPlan::TableScan(_)) {
            return Ok(declined("selector_plan_is_not_a_table_scan"));
        }
        if selector_reads_no_row {
            let empty = typed_empty_frame(&series_schema)?;
            return Ok(Some(PreparedInput {
                scan: empty,
                schema: series_schema,
                metric: Some(Arc::from(metric)),
                time,
                tags,
                partitioned: false,
                split_series: false,
                verified_narthex: false,
            }));
        }
        if reads_rows {
            input = row_source_input(input, &tags, &time, &fields, matchers, alternative_groups)?;
            input = LogicalPlan::Extension(Extension {
                node: Arc::new(
                    RowSeriesSource::try_new(
                        Arc::from(metric.as_str()),
                        tags.clone(),
                        time.clone(),
                        fields.clone(),
                        input,
                    )
                    .context(DataFusionPlanningSnafu)?,
                ),
            });
        } else {
            let mut filters = Self::matchers_to_expr(matchers, input.schema())?;
            filters.extend(alternative_conjuncts(alternative_groups, input.schema())?);
            if let LogicalPlan::TableScan(table_scan) = &mut input {
                table_scan.filters.append(&mut filters);
            }
            if physical_metric_table {
                let source = RawSeriesSource::try_new(
                    Arc::from(metric.as_str()),
                    tags.clone(),
                    fields.clone(),
                    input,
                )
                .context(DataFusionPlanningSnafu)?
                .with_label_set_merge();
                input = LogicalPlan::Extension(Extension {
                    node: Arc::new(source),
                });
            }
        }
        Ok(Some(PreparedInput {
            scan: input,
            schema: series_schema,
            metric: Some(Arc::from(metric)),
            time,
            tags,
            partitioned,
            split_series,
            verified_narthex: verified_narthex_metric,
        }))
    }

    /// Plans a discovered selector's logical metrics, grouping compatible metrics on one physical
    /// table before building one scan for their group.
    async fn prepare_discovered_metrics(
        &mut self,
        metrics: Vec<table::TableRef>,
        matchers: &Matchers,
        alternative_groups: &[AlternativeGroup],
        logical_scan_id: &mut Option<u32>,
        logical_ids_differ: &mut bool,
        statement_kind: &mut Option<FieldKind>,
    ) -> Result<Option<(PreparedInput, Option<DiscoveredScanGroup>)>> {
        let schema_name = self.ctx.schema_name.clone();
        let field_column_matcher = self.ctx.field_column_matcher.clone();
        let single_metric = metrics.len() == 1;
        let mut groups: Vec<DiscoveredScanGroup> = Vec::new();
        let mut shared_groups: std::collections::HashMap<u32, usize> =
            std::collections::HashMap::new();
        let mut physical_cache: std::collections::HashMap<String, Option<DiscoveredPhysical>> =
            std::collections::HashMap::new();
        let mut layout: Option<DiscoveredLayout> = None;
        let mut selector_tags: Vec<String> = Vec::new();
        let mut discovered_partitioned = false;
        let mut discovered_split_series = false;
        let mut discovered_narthex = true;
        for table in metrics {
            let info = table.table_info();
            let logical_name = info.name.as_str();
            let logical_schema = table.schema();
            let Some(time_column) = logical_schema.timestamp_column() else {
                let table_ref = if let Some(schema_name) = &schema_name {
                    TableReference::partial(schema_name.as_str(), logical_name)
                } else {
                    TableReference::bare(logical_name)
                };
                return TimeIndexNotFoundSnafu {
                    table: table_ref.to_quoted_string(),
                }
                .fail();
            };
            let time = time_column.name.clone();
            let logical_fields: Vec<String> = info.meta.field_column_names().cloned().collect();
            let tags: Vec<String> = info
                .meta
                .row_key_column_names()
                .filter(|column| {
                    column.as_str() != DATA_SCHEMA_TABLE_ID_COLUMN_NAME
                        && column.as_str() != DATA_SCHEMA_TSID_COLUMN_NAME
                })
                .cloned()
                .collect();
            let physical = if info.meta.engine == METRIC_ENGINE_NAME {
                match info
                    .meta
                    .options
                    .extra_options
                    .get(LOGICAL_TABLE_METADATA_KEY)
                {
                    Some(physical_name) => {
                        let reads_backing_from_itself = physical_name.as_str() == logical_name;
                        let cached = if reads_backing_from_itself {
                            None
                        } else {
                            physical_cache.get(physical_name.as_str()).cloned()
                        };
                        match cached {
                            Some(resolved) => resolved,
                            None => {
                                let logical_ref = if let Some(schema_name) = &schema_name {
                                    TableReference::partial(schema_name.as_str(), logical_name)
                                } else {
                                    TableReference::bare(logical_name)
                                };
                                let resolved =
                                    match self.metric_physical_scan(&logical_ref, &table).await? {
                                        Some((table_ref, source)) => {
                                            let schema = source.schema();
                                            Some(DiscoveredPhysical {
                                                table_ref,
                                                table: self.table_from_source(&source)?,
                                                source,
                                                schema,
                                            })
                                        }
                                        None => None,
                                    };
                                if !reads_backing_from_itself {
                                    physical_cache.insert(physical_name.clone(), resolved.clone());
                                }
                                resolved
                            }
                        }
                    }
                    None => None,
                }
            } else {
                None
            };
            let Some(physical) = physical else {
                return Ok(declined("discovered_metric_has_no_physical_backing"));
            };
            let physical_schema = physical.schema.clone();
            let physical_table_schema = physical.table.schema_ref();
            for column in logical_fields
                .iter()
                .chain(tags.iter())
                .chain(std::iter::once(&time))
            {
                if !physical_table_schema.contains_column(column.as_str()) {
                    return Err(DataFusionError::Plan(format!("No field named {column}.")))
                        .context(DataFusionPlanningSnafu);
                }
            }
            let Some(fields) = Self::admit_selected_fields(
                field_column_matcher.as_deref(),
                &logical_fields,
                |name| {
                    physical_table_schema
                        .column_index_by_name(name)
                        .map(|index| physical_schema.field(index).data_type())
                },
            ) else {
                return Ok(None);
            };
            let mut read: Vec<&str> = tags.iter().map(String::as_str).collect();
            read.push(time.as_str());
            read.extend(fields.iter().map(String::as_str));
            if row_matchers_need_a_dropped_column(
                matchers,
                alternative_groups,
                |name| {
                    if is_metric_engine_internal_column(name) {
                        return None;
                    }
                    logical_fields
                        .iter()
                        .chain(tags.iter())
                        .chain(std::iter::once(&time))
                        .find(|column| column.as_str() == name)
                        .cloned()
                },
                &read,
            ) {
                return Ok(declined(
                    "field_selector_and_row_matcher_need_different_columns",
                ));
            }
            let logical_id = info.ident.table_id;
            match *logical_scan_id {
                None => *logical_scan_id = Some(logical_id),
                Some(first) if first != logical_id => *logical_ids_differ = true,
                Some(_) => {}
            }
            let mut projected_names = fields.clone();
            for name in tags
                .iter()
                .map(String::as_str)
                .chain(std::iter::once(time.as_str()))
                .chain([
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                    DATA_SCHEMA_TSID_COLUMN_NAME,
                ])
            {
                if logical_fields.iter().any(|field| field.as_str() == name) {
                    continue;
                }
                if physical_table_schema.contains_column(name) {
                    projected_names.push(name.to_string());
                }
            }
            let reads_non_nullable_string_tag = projected_names.iter().any(|name| {
                physical_table_schema
                    .column_index_by_name(name.as_str())
                    .is_some_and(|index| {
                        let field = physical_schema.field(index);
                        !field.is_nullable()
                            && Self::string_value_data_type(field.data_type()).is_some()
                    })
            });
            let physical_info = physical.table.table_info();
            let table_meta = &physical_info.meta;
            let partitioned = table_meta.partition_column_names().next().is_some();
            if !supports_native_raw_series(&table_meta.engine) {
                return Ok(declined("engine_without_raw_series_scanner"));
            }
            if tags.iter().any(|tag| tag == METRIC_NAME) {
                return Ok(declined("tag_named_metric_name"));
            }
            let split_series = !table_meta
                .partition_column_names()
                .all(|column| tags.iter().any(|tag| tag == column));
            let read_types = fields
                .iter()
                .map(|field| {
                    physical_table_schema
                        .column_index_by_name(field.as_str())
                        .map(|index| read_field_type(physical_schema.field(index).data_type()))
                })
                .collect::<Vec<_>>();
            let Some(field_kind) =
                uniform_field_kind(read_types.iter().map(|data_type| data_type.as_ref()))
            else {
                return Ok(declined("mixed_field_kinds"));
            };
            if statement_kind.is_some_and(|kind| kind != field_kind) {
                return Ok(declined("selectors_disagree_on_field_kind"));
            }
            *statement_kind = Some(field_kind);
            let metric: Arc<str> = Arc::from(logical_name);
            layout.get_or_insert_with(|| DiscoveredLayout {
                schema: Arc::new(SeriesSchema {
                    fields: fields
                        .iter()
                        .map(|name| FieldSpec {
                            name: Arc::from(name.as_str()),
                        })
                        .collect::<Vec<_>>()
                        .into(),
                    eval_grid: None,
                }),
                fields: fields.clone(),
                time: time.clone(),
                metric: Arc::clone(&metric),
            });
            discovered_partitioned |= partitioned;
            discovered_split_series |= split_series;
            discovered_narthex &= table_meta.engine == METRIC_ENGINE_NAME
                && table_meta.options.is_narthex_physical_table();
            selector_tags.extend(tags.iter().cloned());
            selector_tags.push(METRIC_NAME.to_string());
            let key = (physical_info.meta.engine == METRIC_ENGINE_NAME
                && physical_info.is_physical_table()
                && !reads_non_nullable_string_tag)
                .then_some(physical_info.ident.table_id);
            let member = DiscoveredMember {
                metric,
                logical_id,
                tags,
                projected_names,
            };
            if let Some(key) = key
                && let Some(group) = shared_groups
                    .get(&key)
                    .and_then(|&index| groups.get_mut(index))
            {
                group.members.push(member);
                continue;
            }
            if groups.len() >= MAX_DISCOVERED_SCANS {
                return Err(DataFusionError::Plan(format!(
                    "the selector plans more than {MAX_DISCOVERED_SCANS} independent scans; narrow it"
                )))
                .context(DataFusionPlanningSnafu);
            }
            if let Some(key) = key {
                shared_groups.insert(key, groups.len());
            }
            groups.push(DiscoveredScanGroup {
                physical,
                fields: fields.clone(),
                members: vec![member],
            });
        }
        let Some(DiscoveredLayout {
            schema,
            fields,
            time,
            metric: first_metric,
        }) = layout
        else {
            return Ok(declined("discovered_selectors_disagree_on_their_layout"));
        };
        selector_tags.sort();
        selector_tags.dedup();
        let metric = single_metric.then_some(first_metric);
        let mut sources = Vec::with_capacity(groups.len());
        for group in &groups {
            let group_fields = group.fields.clone();
            let (source, unit) = self.plan_discovered_scan_group(
                group,
                &group.members,
                matchers,
                alternative_groups,
                None,
            )?;
            sources.push((source, group_fields, unit));
        }
        // Bound each scan in its stored unit, but publish one unit above the union.
        let union_unit =
            RawTimeUnit::finest(sources.iter().map(|(_, _, unit)| *unit)).unwrap_or_default();
        let mut plans = Vec::with_capacity(sources.len());
        for (source, group_fields, unit) in sources {
            let time_unit = (unit != union_unit).then_some((unit, union_unit));
            let source = if group_fields == fields && time_unit.is_none() {
                source
            } else if fields.len() == 1 && group_fields.len() == 1 {
                LogicalPlan::Extension(Extension {
                    node: Arc::new(
                        FrameRedeclare::try_new(source, fields[0].clone(), time_unit)
                            .context(DataFusionPlanningSnafu)?,
                    ),
                })
            } else {
                return Err(DataFusionError::Plan(format!(
                    "discovered metric has an unsupported field layout; expected {:?}, found {:?}",
                    fields, group_fields,
                )))
                .context(DataFusionPlanningSnafu);
            };
            plans.push(source);
        }
        let mut plans = plans.into_iter();
        let Some(first) = plans.next() else {
            return Err(DataFusionError::Internal(
                "discovered selector has no source plan".into(),
            ))
            .context(DataFusionPlanningSnafu);
        };
        let plan = if plans.len() == 0 {
            first
        } else {
            let union = std::iter::once(first).chain(plans).map(Arc::new).collect();
            LogicalPlan::Union(
                Union::try_new_with_loose_types(union).context(DataFusionPlanningSnafu)?,
            )
        };
        // Only a single physical group can supply independent regional producers.
        let regional = match groups.as_slice() {
            [group] if (2..=MAX_DISCOVERED_SCANS).contains(&group.members.len()) => groups.pop(),
            _ => None,
        };
        Ok(Some((
            PreparedInput {
                scan: plan,
                schema,
                metric,
                time,
                tags: selector_tags,
                partitioned: discovered_partitioned,
                split_series: discovered_split_series,
                verified_narthex: discovered_narthex,
            },
            regional,
        )))
    }

    /// Builds the one source a compatible group of discovered metrics reads.
    fn plan_discovered_scan_group(
        &self,
        group: &DiscoveredScanGroup,
        members: &[DiscoveredMember],
        matchers: &Matchers,
        alternative_groups: &[AlternativeGroup],
        time_filter: Option<DfExpr>,
    ) -> Result<(LogicalPlan, RawTimeUnit)> {
        let DiscoveredScanGroup {
            physical, fields, ..
        } = group;
        let source_table_schema = physical.table.schema_ref();
        let mut projection = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for field in fields {
            let Some(index) = source_table_schema.column_index_by_name(field.as_str()) else {
                return Err(DataFusionError::Plan(format!(
                    "discovered field {field} is missing from the physical table"
                )))
                .context(DataFusionPlanningSnafu);
            };
            if seen.insert(index) {
                projection.push(index);
            }
        }
        let field_count = projection.len();
        for member in members {
            for name in &member.projected_names {
                if let Some(index) = source_table_schema.column_index_by_name(name)
                    && seen.insert(index)
                {
                    projection.push(index);
                }
            }
        }
        projection[field_count..].sort_unstable();
        let Some(first_member) = members.first() else {
            return Err(DataFusionError::Internal(
                "discovered scan group has no member".into(),
            ))
            .context(DataFusionPlanningSnafu);
        };
        let mut scan = TableScanBuilder::new(physical.table_ref.clone(), physical.source.clone())
            .with_projection(Some(projection))
            .build()
            .context(DataFusionPlanningSnafu)?;
        let projected_scan = LogicalPlan::TableScan(scan.clone());
        let scan_schema = projected_scan.schema();
        let id_column = DfExpr::Column(Column::from_name(DATA_SCHEMA_TABLE_ID_COLUMN_NAME));
        let id_filter = if let [member] = members {
            id_column.eq(datafusion::prelude::lit(member.logical_id))
        } else {
            let ids = members
                .iter()
                .map(|member| datafusion::prelude::lit(member.logical_id))
                .collect();
            id_column.in_list(ids, false)
        };
        let mut filters = vec![id_filter];
        filters.extend(Self::matchers_to_expr(matchers.clone(), scan_schema)?);
        filters.extend(alternative_conjuncts(alternative_groups, scan_schema)?);
        filters.extend(time_filter);
        scan.filters = filters;
        let unit = RawTimeUnit::from(self.scan_time_unit(&scan)?);
        let scan_plan = LogicalPlan::TableScan(scan);
        let source = if members.len() == 1 {
            let mut tags = first_member.tags.clone();
            tags.push(METRIC_NAME.to_string());
            RawSeriesSource::try_new(
                Arc::clone(&first_member.metric),
                tags,
                fields.clone(),
                scan_plan,
            )
            .context(DataFusionPlanningSnafu)?
        } else {
            let mut tags = Vec::new();
            let mut bindings = Vec::with_capacity(members.len());
            for member in members {
                tags.extend(member.tags.iter().cloned());
                bindings.push((member.logical_id, Arc::clone(&member.metric)));
            }
            tags.push(METRIC_NAME.to_string());
            tags.sort();
            tags.dedup();
            RawSeriesSource::try_new_with_bindings(bindings, tags, fields.clone(), scan_plan)
                .context(DataFusionPlanningSnafu)?
        };
        Ok((
            LogicalPlan::Extension(Extension {
                node: Arc::new(source),
            }),
            unit,
        ))
    }

    /// Whether every series of `scan` stays in one region, and the route it proves: its table
    /// identity and physical partition keys, which are empty when the complete route is one region.
    async fn table_route_facts(
        &self,
        scan: &LogicalPlan,
        query_engine_state: &QueryEngineState,
    ) -> Result<(bool, Option<ColocationRoute>)> {
        let (LogicalPlan::TableScan(scan), Some(partition_rule_manager)) =
            (scan, query_engine_state.partition_rule_manager())
        else {
            return Ok((false, None));
        };
        let table = self.table_from_source(&scan.source)?;
        let info = table.table_info();
        let Some((physical_table_id, physical_table_route)) =
            crate::dist_plan::table_series_disjoint(
                query_engine_state.catalog_manager(),
                partition_rule_manager,
                &info,
            )
            .await
        else {
            return Ok((false, None));
        };
        if physical_table_id != info.ident.table_id {
            return Ok((true, None));
        }
        let partition_keys = if crate::dist_plan::physical_route_single_region(
            physical_table_id,
            &physical_table_route.region_routes,
        ) {
            Vec::new()
        } else {
            let Some(partition_keys) = regional_routing_keys(info.as_ref()) else {
                return Ok((true, None));
            };
            partition_keys
        };
        Ok((
            true,
            Some(ColocationRoute {
                table_id: info.ident.table_id,
                partition_keys: partition_keys.into(),
            }),
        ))
    }

    /// The unit of the time index `scan` reads.
    fn scan_time_unit(&self, scan: &datafusion::logical_expr::TableScan) -> Result<ArrowTimeUnit> {
        let table = self.table_from_source(&scan.source)?;
        match table
            .schema()
            .timestamp_column()
            .map(|column| column.data_type.as_arrow_type())
        {
            Some(ArrowDataType::Timestamp(unit, _)) => Ok(unit),
            _ => TimeIndexNotFoundSnafu {
                table: scan.table_name.to_string(),
            }
            .fail(),
        }
    }

    /// Offers a statement root to the native route, including a TQL `AS` alias over the expression
    /// it names.
    ///
    /// An alias is not a PromQL shape: it renames the answer's one value column. So the aliased
    /// expression is offered, and its rows are laid out the way the existing planner's
    /// `apply_alias` publishes them - the value under the alias, then the labels the answer
    /// carries, then the time index - which a flow sinking the answer into a table relies on.
    pub(super) async fn try_plan_native_statement(
        &mut self,
        prom_expr: &PromExpr,
        query_engine_state: &QueryEngineState,
    ) -> Result<Option<LogicalPlan>> {
        if self.table_provider.query_ctx().promql_series_frame() {
            if !self.native_fused || prom_expr.value_type() != ValueType::Vector {
                return Err(declined_statement("series_frame_requires_native_vector"));
            }
            return self
                .plan_native_root(
                    prom_expr,
                    query_engine_state,
                    FusedOutputFormat::SeriesFrame,
                )
                .await;
        }
        let PromExpr::Extension(extension) = prom_expr else {
            return self
                .try_plan_native_fused(prom_expr, query_engine_state)
                .await;
        };
        let Some(alias) = extension.expr.as_any().downcast_ref::<AliasExpr>() else {
            // A wrapper such as `EXPLAIN` is not a native expression: the existing planner plans it
            // and offers what it wraps below.
            return Ok(None);
        };
        let statement_ctx = self.ctx.clone();
        let Some(plan) = self
            .try_plan_native_fused(&alias.expr, query_engine_state)
            .await?
        else {
            return Ok(None);
        };
        // Planning the whole expression preserves label order (e.g. `by` vs `topk by`)
        // and the time column name. Its input tags are not necessarily output labels:
        // `absent` only publishes labels from equality matchers on a selector.
        let native_ctx = std::mem::replace(&mut self.ctx, statement_ctx);
        let native_fused = std::mem::replace(&mut self.native_fused, false);
        let planned = self
            .prom_expr_to_plan(&alias.expr, query_engine_state)
            .await;
        self.native_fused = native_fused;
        let existing = std::mem::replace(&mut self.ctx, native_ctx);
        let (labels, time) = match planned {
            Ok(_) => (existing.tag_columns, existing.time_index_column),
            // The native plan already succeeded. Legacy may not support the expression.
            Err(_) => (Vec::new(), None),
        };
        aliased_rows(plan, &alias.alias, &labels, time.as_deref()).map(Some)
    }

    /// Plans `prom_expr` natively, or fails with the cause it recorded; `Ok(None)` means the route
    /// was never requested.
    pub(super) async fn try_plan_native_fused(
        &mut self,
        prom_expr: &PromExpr,
        query_engine_state: &QueryEngineState,
    ) -> Result<Option<LogicalPlan>> {
        // Not a decline: the route was never requested, so nothing is reported.
        if !self.native_fused {
            return Ok(None);
        }
        self.plan_native_root(prom_expr, query_engine_state, FusedOutputFormat::PlainRows)
            .await
    }

    async fn plan_native_root(
        &mut self,
        prom_expr: &PromExpr,
        query_engine_state: &QueryEngineState,
        format: FusedOutputFormat,
    ) -> Result<Option<LogicalPlan>> {
        // A cause recorded before this offer cannot describe it.
        let _ = take_native_decline();
        let planned = self
            .try_plan_native(prom_expr, query_engine_state, format, &LabelDemand::All)
            .await?;
        match (format, planned) {
            (FusedOutputFormat::PlainRows, Some(NativePlanned::Rows(plan))) => Ok(Some(plan)),
            (FusedOutputFormat::SeriesFrame, Some(NativePlanned::Frame(frame))) => {
                Ok(Some(frame.plan))
            }
            _ => Err(declined_statement(
                take_native_decline().unwrap_or(NATIVE_DECLINE_UNRECORDED),
            )),
        }
    }

    /// One native attempt at `prom_expr` in the requested output format.
    ///
    /// Offers the whole expression first: every operand that can run where its series are read is
    /// cut out of that one tree, so a fold stays a stage of the statement rather than an execution
    /// of its own. The composition of the frames its operands answer is the fallback, for a
    /// statement the whole-tree attempt cannot bind - operands of different field kinds, which one
    /// tree cannot read together. Restores the planner context afterwards, so a refused attempt
    /// leaves nothing behind.
    ///
    /// Boxed because it recurses through [`Self::try_plan_native_composed_binary`], and polled
    /// through [`GrownStack`], which grows the stack for that recursion.
    ///
    /// `demand` is the labels the caller reads from the answer. A frame can lack the others.
    fn try_plan_native<'a>(
        &'a mut self,
        prom_expr: &'a PromExpr,
        query_engine_state: &'a QueryEngineState,
        format: FusedOutputFormat,
        demand: &'a LabelDemand,
    ) -> BoxFuture<'a, Result<Option<NativePlanned>>> {
        #[cfg(test)]
        NATIVE_ATTEMPTS.with(|attempts| attempts.set(attempts.get() + 1));
        Box::pin(GrownStack::new(async move {
            let saved = self.ctx.clone();
            let whole = Box::pin(self.try_plan_native_fused_with_context(
                prom_expr,
                query_engine_state,
                format,
                demand,
            ))
            .await;
            self.ctx = saved.clone();
            match whole {
                Ok(Some(planned)) => return Ok(Some(planned)),
                Ok(None) => {}
                Err(error) => return Err(error),
            }
            let composed = self
                .try_plan_native_composed_binary(prom_expr, query_engine_state, format)
                .await;
            self.ctx = saved;
            composed
        }))
    }

    /// Combines two native operands without a legacy join.
    ///
    /// A scalar operand enters the node as the compiled scalar rather than as an input; a shape the
    /// kernels refuse declines with the cause the route records, never to the existing plan.
    async fn try_plan_native_composed_binary(
        &mut self,
        expr: &PromExpr,
        query_engine_state: &QueryEngineState,
        format: FusedOutputFormat,
    ) -> Result<Option<NativePlanned>> {
        // No decline recorded: the whole-expression attempt already recorded the cause.
        if self.ctx.start != self.ctx.stmt_start || self.ctx.end != self.ctx.stmt_end {
            return Ok(None);
        }
        let mut inner = expr;
        while let PromExpr::Paren(paren) = inner {
            inner = &paren.expr;
        }
        let PromExpr::Binary(binary) = inner else {
            return Ok(None);
        };
        let saved = self.ctx.clone();
        // Only vector sides are offered as frames below: a scalar is bound afterwards, against the
        // grid the frame it meets answers on.
        let is_scalar = |operand: &PromExpr| operand.value_type() == ValueType::Scalar;
        let (left_scalar, right_scalar) = (is_scalar(&binary.lhs), is_scalar(&binary.rhs));
        if left_scalar && right_scalar {
            return Ok(None);
        }
        let demands = if left_scalar || right_scalar {
            [LabelDemand::All, LabelDemand::All]
        } else {
            match native_vector_matching(binary) {
                Some(matching) => matching_label_demands(&matching, &LabelDemand::All).into(),
                None => [LabelDemand::All, LabelDemand::All],
            }
        };
        let mut frames: [Option<NativeFramePlan>; 2] = [None, None];
        for (index, operand) in [&binary.lhs, &binary.rhs].into_iter().enumerate() {
            if is_scalar(operand) {
                continue;
            }
            let _ = take_native_decline();
            let planned = self
                .try_plan_native(
                    operand,
                    query_engine_state,
                    FusedOutputFormat::SeriesFrame,
                    &demands[index],
                )
                .await;
            let cause = take_native_decline();
            self.ctx = saved.clone();
            let Some(NativePlanned::Frame(frame)) = planned? else {
                return Ok(declined(cause.unwrap_or(if index == 0 {
                    "left_operand_is_not_a_frame"
                } else {
                    "right_operand_is_not_a_frame"
                })));
            };
            frames[index] = Some(frame);
        }
        self.ctx = saved;
        let evaluated = |source_index, output: &NativeType| NativeNode {
            expr: NativeExpr::Input(BoundInput {
                source_index,
                output: output.clone(),
                ordering: SeriesOrdering::Contiguous,
                time_unit: Default::default(),
            }),
            output: output.clone(),
        };
        let [left_frame, right_frame] = frames;
        let (tree, children, source_tags, time, grid, kinds) = match (left_frame, right_frame) {
            (Some(left), Some(right)) => {
                if left.grid.spec() != right.grid.spec() {
                    return Ok(declined("operand_grids_differ"));
                }
                let NativeFramePlan {
                    plan: left_plan,
                    output: left_output,
                    tags: left_tags,
                    kind: left_kind,
                    time: left_time,
                    grid: left_grid,
                } = left;
                let NativeFramePlan {
                    plan: right_plan,
                    output: right_output,
                    tags: right_tags,
                    kind: right_kind,
                    ..
                } = right;
                let tree = match bind_evaluated_binary(
                    binary,
                    evaluated(0, &left_output),
                    evaluated(1, &right_output),
                ) {
                    Ok(tree) => tree,
                    Err(DataFusionError::NotImplemented(_)) => {
                        return Ok(declined("no_kernel_for_the_operator_pair"));
                    }
                    Err(error) => return Err(error).context(DataFusionPlanningSnafu),
                };
                (
                    tree,
                    vec![left_plan, right_plan],
                    vec![left_tags, right_tags],
                    left_time,
                    left_grid,
                    (left_kind, right_kind),
                )
            }
            // One side is a scalar: a broadcast over the frame side, which is then the node's only
            // input, while the scalar enters as the compiled node beside it.
            (left, right) => {
                let Some(frame) = left.or(right) else {
                    return Ok(declined("composition_has_no_frame_operand"));
                };
                let scalar_expr = if left_scalar {
                    &binary.lhs
                } else {
                    &binary.rhs
                };
                let Some(scalar) = self.native_scalar_operand(scalar_expr, &frame.grid)? else {
                    return Ok(None);
                };
                let NativeFramePlan {
                    plan,
                    output,
                    tags,
                    kind,
                    time,
                    grid,
                } = frame;
                let vector = evaluated(0, &output);
                let (left, right) = if left_scalar {
                    (scalar, vector)
                } else {
                    (vector, scalar)
                };
                let kinds = if left_scalar {
                    (FieldKind::Float, kind)
                } else {
                    (kind, FieldKind::Float)
                };
                let tree = match bind_evaluated_broadcast(binary, left, right) {
                    Ok(tree) => tree,
                    Err(DataFusionError::NotImplemented(_)) => {
                        return Ok(declined("no_kernel_for_the_operator_pair"));
                    }
                    Err(error) => return Err(error).context(DataFusionPlanningSnafu),
                };
                (tree, vec![plan], vec![tags], time, grid, kinds)
            }
        };
        Self::publish_native_composition(
            expr,
            format,
            tree,
            &source_tags,
            children,
            time,
            grid,
            kinds,
        )
    }

    /// The scalar node a composition broadcasts over its vector side, or `None` when this route
    /// does not bind one.
    fn native_scalar_operand(
        &self,
        expr: &PromExpr,
        grid: &Arc<EvalGrid>,
    ) -> Result<Option<NativeNode>> {
        let Some(stmt) = self.native_statement(expr) else {
            return Ok(declined("scalar_operand_has_no_evaluation_grid"));
        };
        let Ok(statement) = statement_grid(&stmt) else {
            return Ok(declined("statement_grid_unavailable"));
        };
        if statement.spec() != grid.spec() {
            return Ok(declined("operand_grids_differ"));
        }
        let compiled = match compile_statement_with_grid(&stmt, statement) {
            Ok(compiled) => compiled,
            Err(DataFusionError::NotImplemented(_)) => {
                return Ok(declined("scalar_operand_has_no_kernel"));
            }
            Err(error) => return Err(error).context(DataFusionPlanningSnafu),
        };
        if !compiled.inputs.is_empty() {
            return Ok(declined("scalar_operand_is_not_data_free"));
        }
        let tree = compiled.tree;
        let evaluated = matches!(
            &tree.root().output,
            NativeType::Scalar(scalar) if scalar.spec() == grid.spec()
        );
        if !evaluated {
            return Ok(declined("scalar_operand_is_not_a_scalar"));
        }
        Ok(Some(tree.root().clone()))
    }

    /// Publishes a bound composition as one node over `children`.
    ///
    /// `kinds` are the pair's kinds in the order the operands were written, a scalar side being a
    /// float; `source_tags` names each child's labels.
    #[allow(clippy::too_many_arguments)]
    fn publish_native_composition(
        expr: &PromExpr,
        format: FusedOutputFormat,
        tree: NativeTree,
        source_tags: &[Vec<String>],
        children: Vec<LogicalPlan>,
        time: String,
        grid: Arc<EvalGrid>,
        kinds: (FieldKind, FieldKind),
    ) -> Result<Option<NativePlanned>> {
        let NativeExpr::Binary { matching, .. } = &tree.root().expr else {
            return Ok(declined("bound_root_is_not_the_binary"));
        };
        let Some(root_kind) = binary_output_field_kind(
            kinds.0,
            kinds.1,
            matching.op,
            matching.return_bool,
            matching.fill,
        ) else {
            return Ok(declined("no_output_kind_for_the_pair"));
        };
        if let Some(reason) = native_tree_failure(&tree) {
            return Ok(declined(reason));
        }
        let expression = expr.to_string();
        let metadata = match format {
            FusedOutputFormat::PlainRows => None,
            FusedOutputFormat::SeriesFrame => {
                let Some(tags) = fused_output_tags(tree.root(), source_tags) else {
                    return Ok(declined("composition_has_no_output_labels"));
                };
                Some((tree.root().output.clone(), tags))
            }
        };
        let output_schema = match format {
            FusedOutputFormat::PlainRows => {
                let Some(schema) =
                    Self::fused_root_schema(&expression, &tree, source_tags, &time, root_kind)?
                else {
                    return Ok(declined("composition_has_no_value_columns"));
                };
                schema
            }
            FusedOutputFormat::SeriesFrame => {
                let frame = match FusedSeries::series_frame_schema(&tree) {
                    Ok(frame) => frame,
                    Err(DataFusionError::Plan(_)) => {
                        return Ok(declined("composition_cannot_declare_a_frame"));
                    }
                    Err(error) => return Err(error).context(DataFusionPlanningSnafu),
                };
                Arc::new(
                    DFSchema::try_from(frame.as_ref().clone()).context(DataFusionPlanningSnafu)?,
                )
            }
        };
        let Ok(node) = FusedSeries::try_new_with_format(
            Arc::from(expression.as_str()),
            tree,
            FusedSeriesBinding {
                grid: Arc::clone(&grid),
                time_index: time.clone(),
                tags: Vec::new(),
                metric_name: None,
            },
            children,
            output_schema,
            format,
        ) else {
            return Ok(declined("fused_node_refuses_the_composition"));
        };
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });
        Ok(Some(native_planned(plan, metadata, root_kind, time, grid)))
    }

    /// Plans `prom_expr` as one native node, or returns `None` with the cause the route recorded.
    ///
    /// The expression text names the value columns. Table, time index, tag and field columns come
    /// from the planner's resolved selector context.
    async fn try_plan_native_fused_with_context(
        &mut self,
        prom_expr: &PromExpr,
        query_engine_state: &QueryEngineState,
        format: FusedOutputFormat,
        demand: &LabelDemand,
    ) -> Result<Option<NativePlanned>> {
        // 1. Statement: the evaluation grid, effective expression, and selector occurrences.
        // The whole expression, even when a subquery root compiles only its inner one.
        let expression = prom_expr.to_string();
        // A matrix root is planned only as an instant-query subquery, on its child grid. A range
        // selector root is planned as the one-millisecond subquery over its window, whose bare
        // selector, read with no lookback, finds exactly the window's samples.
        let sample_window = root_matrix_selector(prom_expr).map(|selector| SubqueryExpr {
            expr: Box::new(PromExpr::VectorSelector(VectorSelector {
                offset: None,
                at: None,
                ..selector.vs.clone()
            })),
            offset: selector.vs.offset.clone(),
            at: selector.vs.at.clone(),
            range: selector.range,
            step: Some(Duration::from_millis(1)),
        });
        // The existing planner reads a window under a millisecond as 0 ms, the samples exactly at
        // the evaluation time; a subquery grid needs a positive range.
        if sample_window
            .as_ref()
            .is_some_and(|window| window.range.as_millis() == 0)
        {
            return Ok(declined("range_selector_window_under_a_millisecond"));
        }
        let subquery_root = root_subquery(prom_expr).or(sample_window.as_ref());
        if prom_expr.value_type() == ValueType::Matrix
            && (subquery_root.is_none() || self.ctx.start != self.ctx.end)
        {
            return Ok(declined("matrix_root_without_a_grid"));
        }

        let Some(stmt) = self.native_statement(prom_expr) else {
            return Ok(declined("statement_has_no_evaluation_grid"));
        };
        // A subquery root whose grid names no evaluation point answers nothing; `@ start()` and
        // `@ end()` still resolve against the statement's bounds.
        let child_grid = match subquery_root {
            Some(subquery) => {
                let Ok(outer) = statement_grid(&stmt) else {
                    return Ok(declined("subquery_outer_grid_unavailable"));
                };
                Some(
                    subquery_child_grid(&stmt, &outer, subquery)
                        .context(DataFusionPlanningSnafu)?
                        .grid,
                )
            }
            None => None,
        };
        let reads_nothing = child_grid.as_ref().is_some_and(|grid| grid.spec().len == 0);
        let effective_expr = match subquery_root {
            Some(subquery) => subquery.expr.as_ref(),
            None => &stmt.expr,
        };
        // Each selector records whether `rate` or `increase` reads it, so `rate(a) / b` stays
        // admissible when only `b` has delta temporality.
        let mut selectors = Vec::new();
        let mut set_operations = Vec::new();
        let mut matching_pairs = Vec::new();
        if !collect_selectors_with_set_operations(
            &stmt,
            effective_expr,
            &mut selectors,
            &mut set_operations,
            &mut matching_pairs,
        ) {
            return Ok(declined("selector_walk_refuses_the_statement"));
        }
        let Ok(statement) = statement_grid(&stmt) else {
            return Ok(declined("statement_grid_unavailable"));
        };
        // Every lowering below publishes on this grid, the child grid for a subquery root.
        let grid = child_grid.unwrap_or(statement);
        if selectors.is_empty() {
            return Self::plan_data_free_statement(
                &expression,
                &stmt,
                effective_expr,
                sample_window.is_some(),
                reads_nothing,
                &grid,
                format,
            );
        }

        // 2. Input preparation: one input per selector occurrence, plus its row filters and the
        // layouts of the empty inputs.
        let Some(PreparedInputs {
            mut inputs,
            logical_ids_differ,
            statement_kind,
            regional_groups,
        }) = self.prepare_selector_inputs(&selectors).await?
        else {
            return Ok(None);
        };
        Self::push_scan_matching_filters(&matching_pairs, &mut inputs)?;
        // `absent_over_time` keeps `__name__`, which a bare scan takes from the binding's metric. A
        // nameless input that is neither sourced nor empty has no name to bind.
        if reads_presence(prom_expr)
            && inputs.iter().any(|input| {
                !is_typed_empty_input(&input.scan)
                    && input.metric.is_none()
                    && !is_sourced_plan(&input.scan)
            })
        {
            return Ok(declined("presence_over_a_nameless_selector"));
        }
        resolve_empty_input_layouts(&mut inputs, &set_operations)?;

        // 3. Compilation: bind the selectors and push each input's scan bounds to its scan.
        // The compiler binds selectors in the same pre-order as
        // `collect_selectors_with_set_operations`; a mismatch is an internal error.
        let identities = self.selector_identities(&selectors)?;
        let Some(mut compiled) = Self::compile_native_inputs(
            &stmt,
            effective_expr,
            sample_window.is_some(),
            &grid,
            &inputs,
            &identities,
            statement_kind,
        )?
        else {
            return Ok(None);
        };
        // A range selector root drops rows stale in any field, so it does not also become stored
        // rows. Rows answer the statement; a frame is a binary operand and keeps reading samples.
        if sample_window.is_some() {
            compiled.tree = matrix_rows(&compiled.tree).context(DataFusionPlanningSnafu)?;
        } else if format == FusedOutputFormat::PlainRows
            && let Some(tree) = stored_rows(&compiled.tree).context(DataFusionPlanningSnafu)?
        {
            compiled.tree = tree;
        }
        // The output time column keeps the name the prepared sources publish; remapping a
        // selector to a typed empty frame must not change it.
        let statement_time = inputs
            .iter()
            .find(|input| has_known_layout(input))
            .or_else(|| inputs.first())
            .map(|input| input.time.clone());
        let mut used_inputs = Vec::with_capacity(compiled.inputs.len());
        for (index, compiled_input) in compiled.inputs.iter().enumerate() {
            if compiled_input.source_index != index {
                return Ok(declined("compiled_sources_out_of_order"));
            }
            match &compiled_input.origin {
                CompiledInputOrigin::Selector { binding_index, .. } => {
                    let Some(entry) = inputs.get(*binding_index) else {
                        return Err(DataFusionError::Internal(
                            "the compiled tree reads a selector the planner did not prepare".into(),
                        ))
                        .context(DataFusionPlanningSnafu);
                    };
                    used_inputs.push(entry.clone());
                }
                CompiledInputOrigin::TypedEmpty {
                    layout_binding,
                    tags,
                    ..
                } => {
                    let (metric, time) = layout_binding
                        .and_then(|binding| inputs.get(binding))
                        .map(|input| (input.metric.clone(), input.time.clone()))
                        .unwrap_or_else(|| (None, DEFAULT_TIME_INDEX_COLUMN.to_string()));
                    let Some(tags) = tags else {
                        return Ok(declined("typed_empty_has_no_output_tags"));
                    };
                    let schema = Arc::clone(&compiled_input.schema);
                    used_inputs.push(PreparedInput {
                        scan: typed_empty_frame(&schema)?,
                        schema,
                        metric,
                        time,
                        tags: tags.clone(),
                        partitioned: false,
                        split_series: false,
                        verified_narthex: false,
                    });
                }
            }
        }
        inputs = used_inputs;
        // Scans over more than one table (or more than one metric logical table id) are read
        // through their own sources and the node runs above the regions. Empty inputs read no
        // table.
        let cross_table = !same_table_scans(
            inputs
                .iter()
                .map(|input| &input.scan)
                .filter(|scan| !is_typed_empty_input(scan)),
        ) || logical_ids_differ;
        let has_known_layout_input = inputs.iter().any(has_known_layout);
        let Some(metric_tags_input) = inputs
            .iter()
            .find(|input| !is_typed_empty_input(&input.scan))
            .or_else(|| inputs.first())
        else {
            return Ok(declined("statement_prepared_no_readable_input"));
        };
        let Some(time) = statement_time else {
            return Ok(declined("statement_prepared_no_readable_input"));
        };
        let (metric, tags) = (
            metric_tags_input.metric.clone(),
            metric_tags_input.tags.clone(),
        );
        let multi_input = inputs.len() > 1;
        // The tags each input declares for the output layout. With several inputs, `__name__` is
        // declared so a grouping keeps two metrics apart; a single input only gets it appended by
        // `with_row_name_column`.
        let source_tags = inputs
            .iter()
            .map(|input| input_tag_layout(input, multi_input))
            .collect::<Vec<_>>();
        // Each input's runtime label set, `__name__` included for a metric-bound scan.
        let runtime_source_tags = inputs
            .iter()
            .map(|input| input_tag_layout(input, true))
            .collect::<Vec<_>>();
        // The one metric each input is bound to, `None` for a multi-metric discovered selector. The
        // canonical pass uses it to decide whether dropping `__name__` can merge series.
        let runtime_source_metrics = inputs
            .iter()
            .map(|input| input.metric.clone())
            .collect::<Vec<_>>();
        let any_partitioned = inputs.iter().any(|input| input.partitioned);
        let source_kind = |index: usize| match compiled.inputs.get(index).map(|input| &input.origin)
        {
            Some(CompiledInputOrigin::TypedEmpty { output_kind, .. }) => *output_kind,
            Some(CompiledInputOrigin::Selector { .. }) | None => statement_kind,
        };
        // The root's kind, which every output column follows; it can differ from the inputs'
        // (`count_over_time(h[5m])` is a float).
        let root_kind = match statement_kind {
            Some(FieldKind::Histogram) => match compiled
                .tree
                .root()
                .output_field_kind_by_source(&source_kind)
            {
                Some(root_kind) => root_kind,
                None => return Ok(declined("root_declares_no_field_kind")),
            },
            Some(FieldKind::Float) | None => FieldKind::Float,
        };
        // Before any placement or scan work, the answer is the statement's own layout without rows.
        if reads_nothing {
            let Some((_, row_tags, root_fields, rows_time)) = rows_layout(
                &expression,
                compiled.tree.root(),
                &source_tags,
                None,
                time,
                has_known_layout_input,
            ) else {
                return Ok(None);
            };
            let Some(schema) =
                fused_output_schema(&expression, &root_fields, &row_tags, &rows_time, root_kind)?
            else {
                return Ok(declined("output_column_names_collide"));
            };
            return Ok(Some(NativePlanned::Rows(LogicalPlan::EmptyRelation(
                EmptyRelation {
                    produce_one_row: false,
                    schema,
                },
            ))));
        }
        let input_time_units = self.bind_input_time_bounds(&compiled.inputs, &mut inputs)?;
        compiled.tree = NativeTree::try_new(
            compiled
                .tree
                .root()
                .with_input_time_units(&input_time_units),
        )
        .context(DataFusionPlanningSnafu)?;
        if let Some(reason) = Self::time_units_refusal(
            &compiled.tree,
            &source_kind,
            sample_window.is_some(),
            &input_time_units,
        ) {
            return Ok(declined(reason));
        }

        // 4. Canonicalization: label layouts and the label rewrites that can merge series.
        // Inserts a `NativeExpr::Merge` where a label rewrite can give two series one label set.
        let tree = match promql::native::canonicalize::merge_label_rewrites(
            &compiled.tree,
            &runtime_source_tags,
            &runtime_source_metrics,
        ) {
            Ok(tree) => tree,
            Err(_) => return Ok(declined("label_rewrites_do_not_merge")),
        };
        let root = tree.root();

        // 5. Placement: existing legality, route proofs, and the regional placement choice.
        let per_partition = region_local_segment(root);
        let locality = input_locality(root);
        let computed_key_case =
            matches!(locality, InputLocality::SinglePartition) && matching_operands_drop_key(root);
        let required_placement = !per_partition || computed_key_case;
        // Each occurrence reads through its own `RawSeriesSource`, with the node above the regions,
        // when the scans span tables or the planner is distributed. With several occurrences, a
        // partitioned table, work that is not per-partition, or an empty frame does the same
        // (physical planning accepts all frames or all bare scans, not a mix). A canonical merge
        // over a partitioned table needs every region's pieces, so it forces sources for one
        // selector too.
        let spans_regions = query_engine_state.with_dist_planner();
        let canonical_merge = contains_canonical_merge(root);
        // A single bare scan can stay bare when the routes prove no series spans regions: the
        // table metadata cannot, as a logical metric table may miss physical partition columns.
        let single_bare_scan = spans_regions
            && !cross_table
            && selectors.len() == 1
            && !canonical_merge
            && !inputs
                .iter()
                .any(|input| is_sourced_plan(&input.scan) || is_typed_empty_input(&input.scan))
            && native_tree_supported(&tree);
        // The trees a splittable fold runs as, if the existing split admits it. A shape the split
        // cannot carry leaves this `None`; an error keeps its original report point. A tree whose
        // inputs are all evaluated frames has none to split: `split_aggregate` refuses that tree
        // rather than declining it.
        let single_input = selectors.len() == 1;
        let reads_raw_series = tree.root().inputs().into_iter().any(|input| {
            input
                .output
                .samples()
                .is_some_and(|schema| schema.eval_grid.is_none())
        });
        let split = if required_placement && single_input && reads_raw_series {
            FusedSeries::split_aggregate(&tree, &time)
        } else {
            Ok(None)
        };
        let split_candidate = matches!(&split, Ok(Some(_)));
        let bare_scans = inputs
            .iter()
            .map(|input| input.scan.clone())
            .collect::<Vec<_>>();
        // A splittable aggregate over one bare scan, or over a discovered selector's per-metric
        // bare scans of one physical table, can run its `Partial` on the regions and ship aggregate
        // state instead of raw samples to the `Final` above them. A `Partial` cannot reconcile a
        // series split across regions, so the routes must prove none is. Histogram inputs stay
        // above too: the infos a `Partial` records on skipped histogram samples go to the
        // collector of the process that runs it.
        // The shared source can prove routing, but its placeholder name cannot bind a
        // regional producer. Keep name-grouped folds on the shared restoration path.
        let routing_scan = |index: usize| {
            let scan = &bare_scans[index];
            if let LogicalPlan::Extension(extension) = scan
                && let Some(source) = extension.node.as_any().downcast_ref::<RawSeriesSource>()
                && source.restores_bound_names()
            {
                let CompiledInputOrigin::Selector { binding_index, .. } =
                    &compiled.inputs[index].origin
                else {
                    return None;
                };
                if source.merges_label_sets()
                    || !regional_groups.contains_key(binding_index)
                    || (split_candidate
                        && fused_output_tags(root, &source_tags)
                            .is_some_and(|tags| tags.iter().any(|tag| tag == METRIC_NAME)))
                {
                    return None;
                }
                return Some(source.input());
            }
            segment::discovered_raw_sources(scan)?
                .into_iter()
                .next()
                .map(RawSeriesSource::input)
        };
        let (partial_candidate, partial_on_regions) = {
            let discovered =
                if split_candidate && spans_regions && statement_kind == Some(FieldKind::Float) {
                    routing_scan(0)
                } else {
                    None
                };
            let partial_candidate = (single_bare_scan || discovered.is_some())
                && native_tree_supported(&tree)
                && statement_kind != Some(FieldKind::Histogram)
                && required_placement
                && split_candidate;
            let partial_input = discovered.unwrap_or(&bare_scans[0]);
            let partial_on_regions = if partial_candidate {
                self.table_route_facts(partial_input, query_engine_state)
                    .await?
                    .0
            } else {
                false
            };
            (partial_candidate, partial_on_regions)
        };
        let placement =
            if spans_regions && !partial_candidate && statement_kind == Some(FieldKind::Float) {
                let allow_colocation = !cross_table && format == FusedOutputFormat::PlainRows;
                let routes = self
                    .resolve_selector_routes(
                        &inputs,
                        &routing_scan,
                        allow_colocation,
                        query_engine_state,
                    )
                    .await?;
                // A merge inside the ranked prefix already fails isolated_candidate_ranking.
                // A merge in another operand must not block this candidate.
                let candidates = subquery_root.is_none();
                // A route that proves nothing still leaves the subtrees that need no proof: a
                // fold cut as a state boundary above the source that reconciles its series.
                regional_placement(&tree, &routes, &runtime_source_tags, candidates)
                    .context(DataFusionPlanningSnafu)?
            } else {
                None
            };
        let narrow_partial_projection = partial_on_regions
            && single_bare_scan
            && statement_kind == Some(FieldKind::Float)
            && inputs.len() == 1
            && {
                let input = &inputs[0];
                input.verified_narthex && matches!(&input.scan, LogicalPlan::TableScan(_))
            };
        // Only materialize member scans for an actual regional cut. Rebuild the matchers
        // against each member's projection so absent labels still compare as empty strings.
        for (index, input) in compiled.inputs.iter().enumerate() {
            if !partial_on_regions && !placement.as_ref().is_some_and(|p| p.cuts_source(index)) {
                continue;
            }
            let CompiledInputOrigin::Selector {
                binding_index,
                requirement,
            } = &input.origin
            else {
                continue;
            };
            let Some((group, matchers, alternatives)) = regional_groups.get(binding_index) else {
                continue;
            };
            let (start, end, inclusive) = requirement
                .raw_scan_bounds()
                .context(DataFusionPlanningSnafu)?;
            let Some(LogicalPlan::TableScan(scan)) = routing_scan(index) else {
                continue;
            };
            let filter = scan_time_filter(
                start,
                end,
                inclusive,
                &inputs[index].time,
                self.scan_time_unit(scan)?,
            );
            let mut plans = Vec::with_capacity(group.members.len());
            for member in &group.members {
                let (plan, _) = self.plan_discovered_scan_group(
                    group,
                    std::slice::from_ref(member),
                    matchers,
                    alternatives,
                    Some(filter.clone()),
                )?;
                plans.push(Arc::new(plan));
            }
            inputs[index].scan = LogicalPlan::Union(
                Union::try_new_with_loose_types(plans).context(DataFusionPlanningSnafu)?,
            );
        }
        let regional_pair_placed = placement
            .as_ref()
            .is_some_and(RegionalPlacement::is_regional_pair);
        let placed_root = placement.as_ref().is_some_and(RegionalPlacement::at_root)
            && (regional_pair_placed || !required_placement);
        let window_on_regions = single_bare_scan && placed_root;
        let regional_scan = partial_on_regions || window_on_regions || regional_pair_placed;
        let per_source_inputs = !placed_root
            && (cross_table
                || (spans_regions && !regional_scan)
                || (any_partitioned && canonical_merge)
                || (multi_input
                    && (any_partitioned
                        || required_placement
                        || inputs.iter().any(|input| is_typed_empty_input(&input.scan)))));
        // Every proof above used the complete labels. From here on the inputs read only the labels
        // the tree needs. One node over several bare scans binds one tag list for all of them.
        let demands =
            source_label_demands(&tree, demand, &runtime_source_tags, &runtime_source_metrics);
        let mut bare_scans = bare_scans;
        let narrowed =
            read_only_needed_labels(&mut inputs, &mut bare_scans, demands, !per_source_inputs)?;
        let tags = inputs
            .iter()
            .find(|input| !is_typed_empty_input(&input.scan))
            .or_else(|| inputs.first())
            .map_or(tags, |input| input.tags.clone());
        let source_tags = inputs
            .iter()
            .map(|input| input_tag_layout(input, multi_input))
            .collect::<Vec<_>>();
        if narrowed
            && format == FusedOutputFormat::PlainRows
            && fused_output_tags(root, &source_tags)
                .is_some_and(|tags| tags.iter().any(|tag| is_stand_in(tag)))
        {
            return Err(DataFusionError::Internal(format!(
                "`{expression}` publishes the label that stands for its omitted labels"
            )))
            .context(DataFusionPlanningSnafu);
        }
        let any_split_series = !regional_scan && inputs.iter().any(|input| input.split_series);
        let per_source = inputs
            .iter()
            .map(|input| (input.metric.clone(), input.time.clone(), input.tags.clone()))
            .collect::<Vec<_>>();
        // A `Partial` producer reads the region's bare scan, so only a verified rewrite may narrow
        // what that scan projects.
        let narrowable = inputs
            .iter()
            .map(|input| input.verified_narthex)
            .collect::<Vec<_>>();
        let children = source_input_children(inputs, per_source_inputs, regional_scan)?;

        // 6. Plan Construction: the output layout and the stage chains that publish it.
        let frame_metadata = if format == FusedOutputFormat::SeriesFrame {
            let NativeType::Samples(schema) = &root.output else {
                return Ok(declined("frame_operand_is_not_samples"));
            };
            if schema.eval_grid.is_none() {
                return Ok(declined("frame_operand_has_no_grid"));
            }
            // A frame carries no name column of its own.
            let Some(output_tags) = fused_output_tags(root, &source_tags) else {
                return Ok(declined("root_has_no_output_labels"));
            };
            Some((root.output.clone(), output_tags))
        } else {
            None
        };
        // A tree over more than one input reads its inputs' partitions in the order they became
        // ready, which decides nothing: `limitk` picks its members by the hash of their labels, so
        // a group gathered in any order keeps the same ones. No other operation is left to that
        // order: a shape whose own selection or fold would be is refused where it is bound, by
        // `native_tree_supported` or by its node's `validate`.
        //
        // The native output schema can name only compiled value fields, the time index and the tag
        // columns a source declares, and `source_tags` declares the metric name of every occurrence of
        // a statement reading more than one input - the label a grouping by `__name__` keeps, so that
        // the groups two metrics form stay apart. A discovered source declares `__name__` because the
        // name tells two metrics with equal labels apart (#10106); a named source needs the column for
        // the same reason, so it is declared rather than refused. A statement reading one input binds
        // one metric, whose grouping by that name cannot separate two rows it names alike; there the
        // column is the appended one, and no shape needs refusing.
        //
        // Catch the shape refusals before choosing native execution: errors raised during physical
        // planning cannot fall back. This includes unsupported aggregates and `topk`/`bottomk`,
        // `limitk` or `count_values` groupings; it does not cover data-dependent errors raised while
        // executing the tree. A plan split over regions commits to the fused node without the split
        // or a segment above it, so it checks itself the same way before that choice.
        if (multi_input || per_source_inputs)
            && let Some(reason) = native_tree_failure(&tree)
        {
            return Ok(declined(reason));
        }
        if required_placement {
            // Prefer the aggregate split, which exports state rather than samples; segmentation
            // below is the fallback.
            if let Some((partial, final_tree)) = split.context(DataFusionPlanningSnafu)? {
                // Built from the complete tree, since the partial stage may add labels. The split
                // is validated against the row layout in either format.
                let Some(value_schema) =
                    Self::fused_root_schema(&expression, &tree, &source_tags, &time, root_kind)?
                else {
                    return Ok(declined("root_has_no_value_columns"));
                };
                if format == FusedOutputFormat::SeriesFrame && frame_metadata.is_none() {
                    return Ok(declined("frame_operand_needs_an_evaluated_layout"));
                }
                let inputs = if partial_on_regions
                    && let Some(sources) = segment::discovered_raw_sources(&children[0])
                {
                    sources
                        .into_iter()
                        .map(|source| partial_source(source, narrowable[0], &partial))
                        .collect::<Result<Vec<_>>>()?
                } else {
                    let Some(rawinput) = children.into_iter().next() else {
                        return Ok(declined("split_aggregate_has_no_input"));
                    };
                    let mut tags = tags.clone();
                    let rawinput = if narrow_partial_projection {
                        let scan = narrow_partial_scan(rawinput, &partial, &tags)?;
                        tags.retain(|tag| tag != SERIES_ID_LABEL);
                        scan
                    } else {
                        rawinput
                    };
                    vec![segment::DiscoveredRawSource {
                        input: rawinput,
                        tags,
                        metric: metric.clone(),
                    }]
                };
                let node = plan_split_aggregate(
                    Arc::from(expression.as_str()),
                    partial,
                    final_tree,
                    FusedSeriesBinding {
                        grid: Arc::clone(&grid),
                        time_index: time.clone(),
                        tags,
                        metric_name: metric,
                    },
                    inputs,
                    value_schema,
                    format,
                )?;
                let plan = LogicalPlan::Extension(Extension {
                    node: Arc::new(node),
                });
                return Ok(Some(native_planned(
                    plan,
                    frame_metadata,
                    root_kind,
                    time,
                    grid,
                )));
            }
        }
        let Some((output_tags, row_tags, root_fields, time)) = rows_layout(
            &expression,
            tree.root(),
            &source_tags,
            frame_metadata.as_ref().map(|(_, tags)| tags.as_slice()),
            time,
            has_known_layout_input,
        ) else {
            return Ok(None);
        };

        let mut children = children;
        let mut source_tags = source_tags;
        // Only a placed state boundary rewrites the inputs and labels this restore keeps, so a
        // placement without one keeps both as they are.
        let unplaced = placement
            .as_ref()
            .is_some_and(|placement| !placement.state_cuts().is_empty())
            .then(|| (children.clone(), source_tags.clone()));
        // A state boundary keeps its fold in the frontend: the producer exports the state it
        // folded - a region's partitions, or the source that reconciles a series' fragments - and
        // the `Final` built here folds every contribution of a group before the statement's own
        // tree reads the operand.
        let has_state_cuts = unplaced.is_some();
        let mut state_cuts_placed = true;
        if let Some(placement) = &placement {
            for cut in placement.state_cuts() {
                let Some(child) = children.get(cut.source) else {
                    state_cuts_placed = false;
                    break;
                };
                let Some((plan, tags)) = plan_state_cut(
                    cut,
                    child,
                    &per_source,
                    narrowable.get(cut.source).copied().unwrap_or(false),
                    &source_tags,
                    &expression,
                    root_kind,
                )?
                else {
                    state_cuts_placed = false;
                    break;
                };
                children[cut.source] = plan;
                source_tags[cut.source] = tags;
            }
        }
        let frontend = if state_cuts_placed {
            placement
                .map(|placement| {
                    placement.into_frontend(
                        &mut children,
                        &mut source_tags,
                        &per_source,
                        &grid,
                        fused_output_tags,
                    )
                })
                .transpose()
                .context(DataFusionPlanningSnafu)?
                .flatten()
        } else {
            None
        };
        if frontend.is_none()
            && let Some((unplaced_children, unplaced_tags)) = unplaced
        {
            // Nothing was placed: the statement keeps the tree it compiled, over its inputs as
            // built.
            children = unplaced_children;
            source_tags = unplaced_tags;
        }
        let placed_operands = frontend.is_some();
        let tree = frontend.unwrap_or(tree);
        // A root canonical merge keeps the scan width: each partition merges its pieces and a
        // canonical router collects each label set across partitions. The per-series input of a
        // proven prefix runs in the regions, so the merge reads their evaluated frames; a label
        // rewrite stays in the frontend above those frames, and only an unproven route falls back
        // to the raw sources.
        let placed_prefix = matches!(&tree.root().expr, NativeExpr::Merge { input }
            if evaluated_pointwise_operand(input));
        let boundary_tags = if placed_prefix {
            fused_output_tags(tree.root(), &source_tags).unwrap_or_else(|| tags.clone())
        } else {
            tags.clone()
        };
        if selectors.len() == 1
            && matches!(&tree.root().expr, NativeExpr::Merge { input }
                if (pointwise_operand(input) || placed_prefix)
                    && canonical_local_prefix(input)
                    && !contains_global_consumer(input))
            && let Some((plan, _)) = canonical_boundary_stages(
                Arc::from(expression.as_str()),
                &tree,
                &children,
                &source_tags,
                &time,
                &boundary_tags,
                &metric,
                format,
                root_kind,
                fused_output_tags,
                expression_field_names,
            )
        {
            return Ok(Some(native_planned(
                plan,
                frame_metadata,
                root_kind,
                time,
                grid,
            )));
        }
        // Cutting the guard into a separate segment would read its source twice.
        let shared = if per_source_inputs
            && !has_state_cuts
            && !canonical_merge
            && !regional_pair_placed
            && statement_kind == Some(FieldKind::Float)
        {
            shared_guard_tree(&tree, &compiled.inputs, &children)
        } else {
            None
        };
        let shared_guard = shared.is_some();
        let tree = if let Some(shared) = shared {
            children.pop();
            shared
        } else {
            tree
        };
        if !shared_guard
            && !regional_pair_placed
            && (required_placement
                || matches!(locality, InputLocality::SinglePartition)
                || placed_operands)
        {
            let segment_metric = if cross_table { None } else { metric.clone() };
            // Once placement has produced its operands, or a scan may hold only a fragment of a
            // series, a cut reads the inputs the caller built rather than choosing its own scan.
            let direct_scans = !placed_operands
                && !any_split_series
                && !(per_source_inputs
                    && ((spans_regions && statement_kind == Some(FieldKind::Float))
                        || any_partitioned));
            let segment_bare_scans = if direct_scans {
                Some(bare_scans.as_slice())
            } else {
                None
            };
            let plan = segment_tree(
                Arc::from(expression.as_str()),
                &tree,
                &children,
                &source_tags,
                segment_bare_scans,
                &per_source,
                &grid,
                &time,
                &tags,
                &segment_metric,
                format,
                canonical_merge,
                root_kind,
                fused_output_tags,
                expression_field_names,
                PromPlanner::segmented_root_schema,
            );
            if let Some(plan) = plan {
                return Ok(Some(native_planned(
                    plan,
                    frame_metadata,
                    root_kind,
                    time,
                    grid,
                )));
            }
            // One bare scan does not prove its region holds every contribution a cross-series
            // consumer needs; a per-source input reads frames from every region above the merge.
            if required_placement && !multi_input && !per_source_inputs {
                return Ok(declined("cross_series_consumer_over_one_scan"));
            }
        }
        let output_schema = match format {
            FusedOutputFormat::PlainRows => {
                let Some(schema) =
                    fused_output_schema(&expression, &root_fields, &row_tags, &time, root_kind)?
                else {
                    return Ok(declined("output_column_names_collide"));
                };
                schema
            }
            FusedOutputFormat::SeriesFrame => {
                let frame =
                    FusedSeries::series_frame_schema(&tree).context(DataFusionPlanningSnafu)?;
                Arc::new(
                    DFSchema::try_from(frame.as_ref().clone()).context(DataFusionPlanningSnafu)?,
                )
            }
        };
        if window_on_regions {
            let [child] = children.as_slice() else {
                return Err(DataFusionError::Internal(
                    "a regional window over one bare scan reads one child".to_string(),
                ))
                .context(DataFusionPlanningSnafu);
            };
            let plan = evaluated_frame_stages(
                Arc::from(expression.as_str()),
                tree,
                child.clone(),
                FusedSeriesBinding {
                    grid: Arc::clone(&grid),
                    time_index: time.clone(),
                    tags,
                    metric_name: metric,
                },
                format,
                output_schema,
                &output_tags,
            )
            .context(DataFusionPlanningSnafu)?;
            let Some(plan) = plan else {
                return Ok(declined("evaluated_frame_stages_unavailable"));
            };
            return Ok(Some(native_planned(
                plan,
                frame_metadata,
                root_kind,
                time,
                grid,
            )));
        }
        // `RawSeriesSource` children carry their own metric and labels.
        let (tags, metric) = if per_source_inputs {
            (Vec::new(), None)
        } else {
            (tags, metric)
        };
        let publish_grid = Arc::clone(&grid);
        let node = FusedSeries::try_new_with_format(
            Arc::from(expression.as_str()),
            tree,
            FusedSeriesBinding {
                grid: publish_grid,
                time_index: time.clone(),
                tags,
                metric_name: metric,
            },
            children,
            output_schema,
            format,
        )
        .context(DataFusionPlanningSnafu)?;
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });
        Ok(Some(native_planned(
            plan,
            frame_metadata,
            root_kind,
            time,
            grid,
        )))
    }

    /// Plans a statement that reads no selector on its evaluation grid.
    fn plan_data_free_statement(
        expression: &str,
        stmt: &EvalStmt,
        effective_expr: &PromExpr,
        range_window: bool,
        reads_nothing: bool,
        grid: &Arc<EvalGrid>,
        format: FusedOutputFormat,
    ) -> Result<Option<NativePlanned>> {
        let mut compile_stmt = stmt.clone();
        compile_stmt.expr = effective_expr.clone();
        if range_window {
            compile_stmt.lookback_delta = Duration::ZERO;
        }
        let compiled = match compile_statement_with_grid(&compile_stmt, Arc::clone(grid)) {
            Ok(compiled) => compiled,
            Err(DataFusionError::NotImplemented(_)) => {
                return Ok(declined("no_kernel_for_the_statement_shape"));
            }
            Err(error) => return Err(error).context(DataFusionPlanningSnafu),
        };
        let tree = compiled.tree;
        let mut children = Vec::with_capacity(compiled.inputs.len());
        let mut source_tags = Vec::with_capacity(compiled.inputs.len());
        for input in compiled.inputs.iter() {
            match &input.origin {
                CompiledInputOrigin::TypedEmpty { tags, .. } => {
                    let Some(tags) = tags else {
                        return Ok(declined("data_free_root_has_no_labels"));
                    };
                    children.push(typed_empty_frame(&input.schema)?);
                    source_tags.push(tags.clone());
                }
                CompiledInputOrigin::Selector { .. } => {
                    return Err(DataFusionError::Internal(
                        "a data-free statement compiled a selector input".into(),
                    ))
                    .context(DataFusionPlanningSnafu);
                }
            }
        }
        // A frame consumer decodes series, and a composition binds a scalar side as the scalar
        // it is, so a scalar published as a frame could not be read.
        let evaluated = matches!(
            &tree.root().output,
            NativeType::Samples(schema) if schema.eval_grid.is_some()
        );
        if format == FusedOutputFormat::SeriesFrame && !evaluated {
            return Ok(declined("frame_operand_is_not_evaluated"));
        }
        let Some(output_tags) = fused_output_tags(tree.root(), &source_tags) else {
            return Ok(declined("data_free_root_has_no_labels"));
        };
        let Some(values) = native_root_fields(tree.root()) else {
            return Ok(declined("data_free_root_has_no_value_columns"));
        };
        let value_names = expression_field_names(expression, &values);
        let time_index = free_time_index(DEFAULT_TIME_INDEX_COLUMN, &value_names, &output_tags);
        let metadata = match format {
            FusedOutputFormat::PlainRows => None,
            FusedOutputFormat::SeriesFrame => {
                Some((tree.root().output.clone(), output_tags.clone()))
            }
        };
        // A statement without selectors answers float fields, including over typed empty
        // subquery inputs.
        let output_schema = match format {
            FusedOutputFormat::PlainRows => {
                let Some(schema) = fused_output_schema(
                    expression,
                    &values,
                    &with_row_name_column(tree.root(), output_tags.clone()),
                    &time_index,
                    FieldKind::Float,
                )?
                else {
                    return Ok(declined("output_column_names_collide"));
                };
                schema
            }
            FusedOutputFormat::SeriesFrame => {
                let frame =
                    FusedSeries::series_frame_schema(&tree).context(DataFusionPlanningSnafu)?;
                Arc::new(
                    DFSchema::try_from(frame.as_ref().clone()).context(DataFusionPlanningSnafu)?,
                )
            }
        };
        // The body is still planned for the statement's layout, but no rows are published.
        if reads_nothing {
            return Ok(Some(NativePlanned::Rows(LogicalPlan::EmptyRelation(
                EmptyRelation {
                    produce_one_row: false,
                    schema: output_schema,
                },
            ))));
        }
        let node = FusedSeries::try_new_with_format(
            Arc::from(expression),
            tree,
            FusedSeriesBinding {
                grid: Arc::clone(grid),
                time_index: time_index.clone(),
                tags: Vec::new(),
                metric_name: None,
            },
            children,
            output_schema,
            format,
        )
        .context(DataFusionPlanningSnafu)?;
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });
        Ok(Some(native_planned(
            plan,
            metadata,
            FieldKind::Float,
            time_index,
            Arc::clone(grid),
        )))
    }

    /// Prepares one input for each selector occurrence on the planner context, restoring the
    /// context before a refusal or error reaches the caller.
    async fn prepare_selector_inputs(
        &mut self,
        selectors: &[Cow<'_, VectorSelector>],
    ) -> Result<Option<PreparedInputs>> {
        let original_context = self.ctx.clone();
        let preparation: Result<Option<PreparedInputs>> = async {
            let mut prepared: Vec<PreparedInput> = Vec::new();
            let mut regional_groups = HashMap::new();
            let mut logical_scan_id: Option<u32> = None;
            let mut logical_ids_differ = false;
            // Selectors must agree on one field kind.
            let mut statement_kind: Option<FieldKind> = None;
            for selector in selectors {
                self.ctx = original_context.clone();
                let Some(alternatives) = AlternativeFilters::of_selector(selector) else {
                    return Ok(declined("or_matchers_name_different_tables"));
                };
                if let Some(reason) = alternatives.merge_refusal() {
                    return Ok(declined(reason));
                }
                // A nameless selector enumerates the schema's logical metric tables. Compatible
                // metrics on one physical table share a scan, and the groups union into one input.
                let prepared_input = if discovers_metric_name(selector) {
                    let Some((matchers, metrics)) =
                        self.discover_metric_tables(&alternatives).await?
                    else {
                        return Ok(None);
                    };
                    if metrics.is_empty() {
                        Some(empty_discovered_input(
                            self.ctx
                                .time_index_column
                                .clone()
                                .unwrap_or_else(|| DEFAULT_TIME_INDEX_COLUMN.to_string()),
                            empty_discovered_series_schema(empty_discovered_fields(
                                self.ctx.field_column_matcher.as_deref(),
                            )),
                        )?)
                    } else {
                        let Some((one, regional)) = self
                            .prepare_discovered_metrics(
                                metrics,
                                &matchers,
                                &alternatives.groups,
                                &mut logical_scan_id,
                                &mut logical_ids_differ,
                                &mut statement_kind,
                            )
                            .await?
                        else {
                            return Ok(None);
                        };
                        if let Some(group) = regional {
                            regional_groups.insert(
                                prepared.len(),
                                (group, matchers, alternatives.groups.clone()),
                            );
                        }
                        Some(one)
                    }
                } else {
                    self.prepare_named_selector_input(
                        selector,
                        &alternatives,
                        &mut logical_scan_id,
                        &mut logical_ids_differ,
                        &mut statement_kind,
                    )
                    .await?
                };
                let Some(input) = prepared_input else {
                    return Ok(None);
                };
                prepared.push(input);
            }
            Ok(Some(PreparedInputs {
                inputs: prepared,
                regional_groups,
                logical_ids_differ,
                statement_kind,
            }))
        }
        .await;
        self.ctx = original_context;
        preparation
    }

    /// Enumerates the schema's logical metric tables that a discovered selector's matchers keep.
    async fn discover_metric_tables(
        &mut self,
        alternatives: &AlternativeFilters,
    ) -> Result<Option<(Matchers, Vec<table::TableRef>)>> {
        let name_matchers = alternatives.shared.find_matchers(METRIC_NAME);
        let mut ordinary_matchers = alternatives.shared.clone();
        ordinary_matchers
            .matchers
            .retain(|matcher| matcher.name != METRIC_NAME);
        // Name matchers filter table names, not rows. The placeholder name keeps preprocessing
        // from failing with `NoMetricMatcher`.
        let matchers =
            match self.preprocess_label_matchers(&ordinary_matchers, &Some(String::new())) {
                Ok(m) => m,
                Err(_) => return Ok(declined("discovery_matchers_cannot_be_preprocessed")),
            };
        let effective_schema = self
            .ctx
            .schema_name
            .clone()
            .unwrap_or_else(|| self.table_provider.query_ctx().current_schema());
        // A table the caller may not see never becomes a source, so its name reaches neither the
        // plan nor an error.
        let scope = self.table_provider.query_ctx().metric_discovery_scope();
        if matches!(scope, MetricDiscoveryScope::Unavailable) {
            return Ok(declined("metric_discovery_unavailable"));
        }
        let mut metrics = self
            .table_provider
            .logical_metric_tables(&effective_schema)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))
            .context(DataFusionPlanningSnafu)?;
        if let MetricDiscoveryScope::Allowed(allowed) = scope {
            let catalog = self.table_provider.query_ctx().current_catalog();
            let permitted = allowed
                .iter()
                .map(|target| {
                    (
                        target.catalog.as_str(),
                        target.schema.as_str(),
                        target.table.as_str(),
                    )
                })
                .collect::<std::collections::HashSet<_>>();
            metrics.retain(|table| {
                let info = table.table_info();
                // Reject metadata that disagrees with where the table was enumerated.
                info.catalog_name == catalog
                    && info.schema_name == effective_schema
                    && permitted.contains(&(
                        info.catalog_name.as_str(),
                        info.schema_name.as_str(),
                        info.name.as_str(),
                    ))
            });
        }
        metrics.retain(|table| {
            name_matchers
                .iter()
                .all(|matcher| matcher.is_match(&table.table_info().name))
        });
        // A label a table does not carry reads as the empty string on every one of its rows, so a
        // matcher that rejects the empty string cannot match anything there.
        metrics.retain(|table| {
            let schema = table.schema();
            let keeps = |matchers: &Matchers| {
                matchers.matchers.iter().all(|matcher| {
                    matcher.is_match("") || schema.column_schema_by_name(&matcher.name).is_some()
                })
            };
            keeps(&matchers)
                && (alternatives.groups.is_empty()
                    || alternatives
                        .groups
                        .iter()
                        .map(|group| &group.rows)
                        .any(keeps))
        });
        // A discovered table carries one value field, so a `__field__` selection
        // decides whether the table is a source of this selector at all: the `=~`
        // matchers union, a `!~` matcher leaves out the tables its regex selects, and
        // a selection no field passes matches no table.
        if let Some(matchers) = self.ctx.field_column_matcher.as_deref() {
            let carries = |table: &table::TableRef, matcher: &Matcher| {
                table
                    .table_info()
                    .meta
                    .field_column_names()
                    .any(|column| matcher.is_match(column))
            };
            if let [field] = matchers
                && field.op == MatchOp::Equal
            {
                metrics.retain(|table| carries(table, field));
            } else if !matchers
                .iter()
                .any(|matcher| matches!(matcher.op, MatchOp::Equal | MatchOp::NotEqual))
            {
                // Known limitation: a literal `!=` is not treated as a literal `!~`.
                // It names a column the table must carry, so discovery leaves every
                // candidate to the per-table resolution, where a table without the
                // column declines with `field_selector_names_a_column_the_table_lacks`
                // and a table whose one field is that column reads no field.
                let keeps = |table: &table::TableRef| {
                    // `is_match` states what each operator selects, `!~` included. A
                    // `=~` matcher selecting the field keeps the table, as
                    // `field_columns_selected_by` unions them, a `!~` matcher
                    // selecting it drops the table, and stated positives selecting
                    // nothing leave the table no source - where discovery stops short
                    // of reading every field.
                    let info = table.table_info();
                    let field = info
                        .meta
                        .field_column_names()
                        .next()
                        .expect("a logical metric table carries one value field");
                    let stated = matchers
                        .iter()
                        .any(|matcher| matches!(matcher.op, MatchOp::Re(_)));
                    let selected = matchers.iter().any(|matcher| {
                        matches!(matcher.op, MatchOp::Re(_)) && matcher.is_match(field)
                    });
                    let left = matchers
                        .iter()
                        .filter(|matcher| matches!(matcher.op, MatchOp::NotRe(_)))
                        .all(|matcher| matcher.is_match(field));
                    left && (!stated || selected)
                };
                metrics.retain(keeps);
            }
        }
        metrics.sort_by_key(|table| table.table_info().name.clone());
        Ok(Some((matchers, metrics)))
    }

    /// Prepares one named selector's input from its resolved table.
    async fn prepare_named_selector_input(
        &mut self,
        selector: &VectorSelector,
        alternatives: &AlternativeFilters,
        logical_scan_id: &mut Option<u32>,
        logical_ids_differ: &mut bool,
        statement_kind: &mut Option<FieldKind>,
    ) -> Result<Option<PreparedInput>> {
        let matchers = match self.preprocess_label_matchers(&alternatives.shared, &selector.name) {
            Ok(m) => m,
            Err(_) => return Ok(declined("selector_matchers_cannot_be_preprocessed")),
        };
        if self.setup_context().await?.is_some() {
            // A missing table answers the empty vector, as the existing planner's `EmptyMetric`
            // does, so a `__field__` matcher does not decline here. The placeholder field is never
            // published.
            return empty_discovered_input(
                self.ctx
                    .time_index_column
                    .clone()
                    .unwrap_or_else(|| DEFAULT_TIME_INDEX_COLUMN.to_string()),
                empty_discovered_series_schema(vec![DEFAULT_FIELD_COLUMN.to_string()]),
            )
            .map(Some);
        }
        self.prepare_one_scan(
            matchers,
            &alternatives.groups,
            logical_scan_id,
            logical_ids_differ,
            statement_kind,
            true,
        )
        .await
    }

    /// Pushes matching label filters into the two bare scans each recorded layer compares.
    ///
    /// A layer is read on its own: what may cross a match is decided by that layer's own matching
    /// and by the two operands it joins, so a statement with several matches copies each layer's
    /// matchers into that layer's two scans and no further.
    fn push_scan_matching_filters(
        matching_pairs: &[(&PromExpr, usize)],
        prepared: &mut [PreparedInput],
    ) -> Result<()> {
        // Selectors keep their original identity and labels for native compilation.
        for (expr, start) in matching_pairs {
            let Some(pair) = prepared.get_mut(*start..*start + 2) else {
                continue;
            };
            let Some(matchers) = ({
                let (left, right) = (&pair[0], &pair[1]);
                let (LogicalPlan::TableScan(_), LogicalPlan::TableScan(_)) =
                    (&left.scan, &right.scan)
                else {
                    continue;
                };
                super::matching_filters::native_scan_matchers(
                    expr,
                    &left.tags,
                    &right.tags,
                    |label| {
                        Self::scan_label_is_string(left.scan.schema(), label)
                            && Self::scan_label_is_string(right.scan.schema(), label)
                    },
                )
            }) else {
                continue;
            };
            for (input, matchers) in pair.iter_mut().zip(matchers) {
                let mut filters =
                    Self::matchers_to_expr(Matchers::new(matchers), input.scan.schema())?;
                if let LogicalPlan::TableScan(table_scan) = &mut input.scan {
                    table_scan.filters.append(&mut filters);
                }
            }
        }
        Ok(())
    }

    /// The identities the compiler binds the statement's selector occurrences to.
    fn selector_identities(
        &self,
        selectors: &[Cow<'_, VectorSelector>],
    ) -> Result<Vec<SelectorIdentity>> {
        selectors
            .iter()
            .map(|selector| {
                let offset_ms = selector
                    .offset
                    .as_ref()
                    .map(|o| match o {
                        promql_parser::parser::Offset::Pos(d) => d.as_millis() as i64,
                        promql_parser::parser::Offset::Neg(d) => -(d.as_millis() as i64),
                    })
                    .unwrap_or_default();
                Ok(SelectorIdentity {
                    name: selector.name.clone(),
                    matchers: selector.matchers.clone(),
                    offset_ms,
                    at_ms: self.at_ref_time(&selector.at, &None)?,
                })
            })
            .collect::<Result<Vec<_>>>()
    }

    /// Compiles the statement's selectors against the prepared inputs' layouts.
    fn compile_native_inputs(
        stmt: &EvalStmt,
        effective_expr: &PromExpr,
        range_window: bool,
        grid: &Arc<EvalGrid>,
        prepared: &[PreparedInput],
        identities: &[SelectorIdentity],
        statement_kind: Option<FieldKind>,
    ) -> Result<Option<CompiledTree>> {
        let bind_index = std::cell::Cell::new(0usize);
        let mut compile_stmt = stmt.clone();
        compile_stmt.expr = effective_expr.clone();
        if range_window {
            compile_stmt.lookback_delta = Duration::ZERO;
        }
        // Each selector's runtime label names, `__name__` included for a metric-bound scan; a typed
        // empty subquery body derives the labels it publishes from them while it is compiled.
        let selector_tags = prepared
            .iter()
            .map(|input| input_tag_layout(input, true))
            .collect::<Vec<_>>();
        let compiled = match compile_selectors_with_grid(
            &compile_stmt,
            &|req| {
                let i = bind_index.get();
                bind_index.set(i + 1);
                let (Some(input), Some(identity)) = (prepared.get(i), identities.get(i)) else {
                    return Err(DataFusionError::Internal(
                        "a selector was bound that the planner did not prepare".into(),
                    ));
                };
                if identity.name != req.metric
                    || identity.matchers != req.matchers
                    || identity.offset_ms != req.offset_ms
                    || identity.at_ms != req.at_ms
                {
                    return Err(DataFusionError::Internal(
                        "the compiler and the planner walk the selectors differently".into(),
                    ));
                }
                Ok(Arc::clone(&input.schema))
            },
            NATIVE_ORDERING,
            Arc::clone(grid),
            // An aggregate's state depends on it: a `sum` over histograms is not a float sum.
            statement_kind,
            &selector_tags,
        ) {
            Ok(compiled) => compiled,
            Err(DataFusionError::NotImplemented(_)) => {
                return Ok(declined("no_kernel_for_the_statement_shape"));
            }
            Err(e) => return Err(e).context(DataFusionPlanningSnafu),
        };
        // Every prepared selector is bound once; a typed empty subquery body binds its selectors
        // into one input, so `compiled.inputs` is not the binding count.
        if bind_index.get() != prepared.len() {
            return Err(DataFusionError::Internal(format!(
                "the compiler bound {} selectors but the planner prepared {}",
                bind_index.get(),
                prepared.len()
            )))
            .context(DataFusionPlanningSnafu);
        }
        Ok(Some(compiled))
    }

    /// Pushes each compiled input's scan bounds to its scan and reports its time unit.
    fn bind_input_time_bounds(
        &self,
        compiled_inputs: &[CompiledInput],
        prepared: &mut [PreparedInput],
    ) -> Result<Vec<RawTimeUnit>> {
        // The unit each input hands its timestamps over in, which its evaluation is bound to.
        let mut input_time_units = Vec::with_capacity(prepared.len());
        for (index, (compiled_input, input)) in
            compiled_inputs.iter().zip(prepared.iter_mut()).enumerate()
        {
            let CompiledInputOrigin::Selector { requirement, .. } = &compiled_input.origin else {
                input_time_units.push(RawTimeUnit::Millisecond);
                continue;
            };
            let (start, end, inclusive) = requirement
                .raw_scan_bounds()
                .context(DataFusionPlanningSnafu)?;
            let PreparedInput { scan, time, .. } = input;
            if let LogicalPlan::Extension(extension) = scan
                && let Some(source) = extension.node.as_any().downcast_ref::<RawSeriesSource>()
            {
                let mut input = source.input().clone();
                let LogicalPlan::TableScan(table_scan) = &mut input else {
                    return Err(DataFusionError::Internal(
                        "RawSeriesSource input is not a TableScan".into(),
                    ))
                    .context(DataFusionPlanningSnafu);
                };
                let unit = self.scan_time_unit(table_scan)?;
                table_scan
                    .filters
                    .push(scan_time_filter(start, end, inclusive, time, unit));
                input_time_units.push(RawTimeUnit::from(unit));
                let replacement = extension
                    .node
                    .with_exprs_and_inputs(vec![], vec![input])
                    .context(DataFusionPlanningSnafu)?;
                *scan = LogicalPlan::Extension(Extension { node: replacement });
            } else if let LogicalPlan::Union(union) = scan {
                // Discovered metrics may name their time columns differently, so each source is
                // bounded on its own column.
                let mut union_unit = None;
                for child in &mut union.inputs {
                    // A child that re-declares its value field reads through the same source
                    // below the re-declaration.
                    let Some((redeclare, extension)) = discovered_child_source(child.as_ref())
                    else {
                        return Err(DataFusionError::Internal(format!(
                            "Union child at {index} is not a RawSeriesSource for time-bound pushdown"
                        )))
                        .context(DataFusionPlanningSnafu);
                    };
                    let redeclare = redeclare.map(|wrapper| Arc::clone(&wrapper.node));
                    let source = extension
                        .node
                        .as_any()
                        .downcast_ref::<RawSeriesSource>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(format!(
                                "Union child at {index} is not a RawSeriesSource for time-bound pushdown"
                            ))
                        })
                        .context(DataFusionPlanningSnafu)?;
                    let mut input = source.input().clone();
                    let LogicalPlan::TableScan(table_scan) = &mut input else {
                        return Err(DataFusionError::Internal(format!(
                            "RawSeriesSource child at {index} is not backed by a TableScan"
                        )))
                        .context(DataFusionPlanningSnafu);
                    };
                    let source_time = table_scan
                        .projected_schema
                        .fields()
                        .iter()
                        .find(|field| {
                            matches!(
                                field.data_type(),
                                datafusion::arrow::datatypes::DataType::Timestamp(_, _)
                            )
                        })
                        .map(|field| field.name().clone());
                    let Some(source_time) = source_time else {
                        return Err(DataFusionError::Internal(format!(
                            "RawSeriesSource child at {index} has no timestamp column"
                        )))
                        .context(DataFusionPlanningSnafu);
                    };
                    // Each source is bounded in its own unit, which is the unit its scan stores.
                    let unit = self.scan_time_unit(table_scan)?;
                    let stored = RawTimeUnit::from(unit);
                    union_unit = RawTimeUnit::finest(union_unit.into_iter().chain([stored]));
                    let source_filter = scan_time_filter(start, end, inclusive, &source_time, unit);
                    table_scan.filters.push(source_filter);
                    let replacement = extension
                        .node
                        .with_exprs_and_inputs(vec![], vec![input])
                        .context(DataFusionPlanningSnafu)?;
                    let mut rebuilt = LogicalPlan::Extension(Extension { node: replacement });
                    if let Some(redeclare) = redeclare {
                        let node = redeclare
                            .with_exprs_and_inputs(vec![], vec![rebuilt])
                            .context(DataFusionPlanningSnafu)?;
                        rebuilt = LogicalPlan::Extension(Extension { node });
                    }
                    *child = Arc::new(rebuilt);
                }
                input_time_units.push(union_unit.unwrap_or_default());
            } else if let LogicalPlan::Extension(extension) = scan
                && let Some(source) = extension.node.as_any().downcast_ref::<RowSeriesSource>()
            {
                let (bound, unit) = bind_row_source_filters(source, start, end, inclusive, time)
                    .context(DataFusionPlanningSnafu)?;
                *scan = bound;
                input_time_units.push(RawTimeUnit::from(unit));
            } else if let LogicalPlan::TableScan(table_scan) = scan {
                let unit = self.scan_time_unit(table_scan)?;
                table_scan
                    .filters
                    .push(scan_time_filter(start, end, inclusive, time, unit));
                input_time_units.push(RawTimeUnit::from(unit));
            } else if let LogicalPlan::EmptyRelation(_) = scan {
                // The typed empty input hands over no timestamps.
                input_time_units.push(RawTimeUnit::Millisecond);
            } else {
                return Err(DataFusionError::Internal(format!(
                    "the child at {index} is not the table scan this route prepared"
                )))
                .context(DataFusionPlanningSnafu);
            }
        }
        Ok(input_time_units)
    }

    /// The refusal of a compiled tree whose input time units its evaluation cannot consume.
    fn time_units_refusal(
        tree: &NativeTree,
        source_kind: &dyn Fn(usize) -> Option<FieldKind>,
        range_window: bool,
        input_time_units: &[RawTimeUnit],
    ) -> Option<&'static str> {
        // A `smoothed` window interpolates between the samples at its boundaries and an `anchored`
        // window picks them, on the payload milliseconds the window carries (`extended_rate`),
        // which samples finer than a millisecond share. `@` and `offset` are not affected: the
        // offset is applied on the raw ticks before the payloads are formed.
        if tree.root().any(&|node| {
            matches!(&node.expr, NativeExpr::Window { input, op }
                if op.window.modifier.is_some()
                    && matches!(&input.expr, NativeExpr::Input(input)
                        if !input.time_unit.is_whole_millis()))
        }) {
            return Some("experimental_range_modifier_over_a_sub_millisecond_time_index");
        }
        // A window retains a histogram sample with the window time it was read at, which only a raw
        // input finer than a millisecond produces; `RangeEvaluator::ingest` has no such form.
        if tree.root().any(&|node| {
            matches!(
                &node.expr,
                NativeExpr::Window { input, .. } | NativeExpr::ParameterizedWindow { input, .. }
                    if input
                        .output
                        .samples()
                        .is_some_and(|schema| schema.eval_grid.is_none())
                        && input.output_field_kind_by_source(source_kind)
                            == Some(FieldKind::Histogram)
                        && input
                            .inputs()
                            .into_iter()
                            .any(|input| !input.time_unit.is_whole_millis())
            )
        }) {
            return Some("histogram_over_a_sub_millisecond_time_index");
        }
        // A range selector root reads its window on a one-millisecond grid with no lookback, which
        // selects only the samples exactly on a grid point and would drop those between two.
        if range_window && input_time_units.iter().any(|unit| !unit.is_whole_millis()) {
            return Some("range_selector_root_over_a_sub_millisecond_time_index");
        }
        None
    }

    async fn resolve_selector_routes<'a>(
        &self,
        prepared: &[PreparedInput],
        routing_scan: &impl Fn(usize) -> Option<&'a LogicalPlan>,
        allow_colocation: bool,
        query_engine_state: &QueryEngineState,
    ) -> Result<Vec<SelectorRoute>> {
        let mut routes = vec![SelectorRoute::default(); prepared.len()];
        let mut tables: HashMap<_, (bool, Option<ColocationRoute>)> = HashMap::new();
        for (index, input) in prepared.iter().enumerate() {
            if is_typed_empty_input(&input.scan) {
                routes[index] = SelectorRoute {
                    typed_empty: true,
                    ..Default::default()
                };
                continue;
            }
            // A bare scan of one named metric is the one producer a ranking candidate can stand
            // on: a source below this one answers one frame per metric it discovered.
            let (table_name, bare_scan, named_bare_scan) = match &input.scan {
                LogicalPlan::TableScan(table) if input.metric.is_some() => {
                    (&table.table_name, &input.scan, true)
                }
                _ => {
                    let Some(bare_scan @ LogicalPlan::TableScan(table)) = routing_scan(index)
                    else {
                        continue;
                    };
                    (&table.table_name, bare_scan, false)
                }
            };
            let (proved, colocation) = if let Some(cached) = tables.get(table_name).cloned() {
                cached
            } else {
                let facts = self
                    .table_route_facts(bare_scan, query_engine_state)
                    .await?;
                tables.insert(table_name.clone(), facts.clone());
                facts
            };
            if !input.split_series || proved {
                routes[index] = SelectorRoute {
                    whole_series: proved,
                    keys_survive_metadata_drop: keys_survive_metadata_drop(
                        // A discovered source names its metric separately; that synthetic
                        // name is not one of its stored key tags.
                        input
                            .tags
                            .iter()
                            .map(String::as_str)
                            .filter(|tag| *tag != METRIC_NAME),
                    ),
                    colocation: allow_colocation.then_some(colocation).flatten(),
                    typed_empty: false,
                    named_bare_scan,
                };
            }
        }
        Ok(routes)
    }

    /// The columns a [`FusedSeries`] node over `tree` produces.
    ///
    /// `Ok(None)` when the root is not a value the node can publish, its tags cannot be derived, or
    /// two of its columns share a name.
    fn fused_root_schema(
        expression: &str,
        tree: &NativeTree,
        source_tags: &[Vec<String>],
        time: &str,
        root_kind: FieldKind,
    ) -> Result<Option<DFSchemaRef>> {
        let output_tags = match &tree.root().output {
            NativeType::Scalar(_) => Vec::new(),
            NativeType::Samples(_) => {
                let Some(tags) = fused_output_tags(tree.root(), source_tags) else {
                    return Ok(None);
                };
                with_row_name_column(tree.root(), tags)
            }
            NativeType::AggregateState(_) => return Ok(None),
        };
        let Some(root_fields) = native_root_fields(tree.root()) else {
            return Ok(None);
        };
        // `root_kind` comes from the uncut tree: after segmentation an input leaf no longer shows
        // that `count_over_time(h[5m])` turned histograms into floats.
        fused_output_schema(expression, &root_fields, &output_tags, time, root_kind)
    }

    /// The rows layout a segmented statement root publishes, under the segment builders' callback.
    ///
    /// Segments cannot carry this crate's error type, so an undeclarable layout is a decline.
    fn segmented_root_schema(
        expression: &str,
        tree: &NativeTree,
        source_tags: &[Vec<String>],
        time: &str,
        root_kind: FieldKind,
    ) -> Option<DFSchemaRef> {
        Self::fused_root_schema(expression, tree, source_tags, time, root_kind)
            .ok()
            .flatten()
    }

    /// The statement being planned, rebuilt from the evaluation numbers the planner holds.
    ///
    /// `None` when the bounds are not representable as a [`SystemTime`].
    fn native_statement(&self, prom_expr: &PromExpr) -> Option<EvalStmt> {
        let start = epoch_millis(self.ctx.stmt_start)?;
        let end = epoch_millis(self.ctx.stmt_end)?;
        Some(EvalStmt {
            expr: prom_expr.clone(),
            start,
            end,
            interval: Duration::from_millis(self.ctx.interval as u64),
            lookback_delta: Duration::from_millis(self.ctx.lookback_delta as u64),
        })
    }
}

/// The typed empty input of a discovered selector that matched no metric table: an empty raw-series
/// frame with explicit labels, no metric name, and `schema`'s fields.
fn empty_discovered_input(time_index: String, schema: Arc<SeriesSchema>) -> Result<PreparedInput> {
    let input = typed_empty_frame(&schema)?;
    Ok(PreparedInput {
        scan: input,
        schema,
        metric: None,
        time: time_index,
        tags: Vec::new(),
        partitioned: false,
        split_series: false,
        verified_narthex: false,
    })
}

/// An empty explicit-label series frame declaring `schema`; a raw or evaluated schema decides its
/// content.
fn typed_empty_frame(schema: &SeriesSchema) -> Result<LogicalPlan> {
    let frame = frame_schema_with(schema, FrameLabelMode::Explicit, None, NATIVE_ORDERING)
        .context(DataFusionPlanningSnafu)?;
    Ok(LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema: Arc::new(
            DFSchema::try_from(frame.as_ref().clone()).context(DataFusionPlanningSnafu)?,
        ),
    }))
}

/// The raw series schema of an [`empty_discovered_input`] declaring `fields`.
fn empty_discovered_series_schema(fields: Vec<String>) -> Arc<SeriesSchema> {
    Arc::new(SeriesSchema {
        fields: fields
            .iter()
            .map(|name| FieldSpec {
                name: Arc::from(name.as_str()),
            })
            .collect::<Vec<_>>()
            .into(),
        eval_grid: None,
    })
}

/// The value fields an input that reads no table declares.
///
/// The fields named by `=` `__field__` matchers, or the default field when no matcher states a
/// name.
fn empty_discovered_fields(matchers: Option<&[Matcher]>) -> Vec<String> {
    let Some(matchers) = matchers else {
        return vec![DEFAULT_FIELD_COLUMN.to_string()];
    };
    let mut fields = Vec::with_capacity(matchers.len());
    for matcher in matchers
        .iter()
        .filter(|matcher| matcher.op == MatchOp::Equal)
    {
        if !fields.iter().any(|field| field == &matcher.value) {
            fields.push(matcher.value.clone());
        }
    }
    if fields.is_empty() {
        fields.push(DEFAULT_FIELD_COLUMN.to_string());
    }
    fields
}

/// Share the denominator only after placement. A region may have cut the comparison
/// together with its input; keep the unfiltered producer and run the comparison here.
fn shared_guard_tree(
    tree: &NativeTree,
    inputs: &[CompiledInput],
    children: &[LogicalPlan],
) -> Option<NativeTree> {
    let [_, denominator, guard] = children else {
        return None;
    };
    let [_, b, c] = inputs else {
        return None;
    };
    let (
        CompiledInputOrigin::Selector {
            requirement: first, ..
        },
        CompiledInputOrigin::Selector {
            requirement: second,
            ..
        },
    ) = (&b.origin, &c.origin)
    else {
        return None;
    };
    if first.metric.is_none() || first != second {
        return None;
    }
    let NativeExpr::Set { left, right, op } = &tree.root().expr else {
        return None;
    };
    if op.op != promql::vector_match::SetOp::And
        || op.labels != promql::vector_match::MatchingLabels::Ignoring(Vec::new())
    {
        return None;
    }
    let mut ratio = left.as_ref();
    while let NativeExpr::Binary { left, right, .. } = &ratio.expr
        && matches!(right.expr, NativeExpr::Scalar(_))
    {
        ratio = left;
    }
    let NativeExpr::Binary {
        left: numerator,
        right: divisor,
        matching,
    } = &ratio.expr
    else {
        return None;
    };
    if matching.op != promql::vector_match::BinaryOp::Div
        || matching.labels != op.labels
        || matching.cardinality != promql::vector_match::Cardinality::OneToOne
        || matching.fill != Default::default()
    {
        return None;
    }
    let direct = |node: &NativeNode| match &node.expr {
        NativeExpr::Instant { input, .. } | NativeExpr::Window { input, .. } => {
            matches!(input.expr, NativeExpr::Input(_))
        }
        NativeExpr::Input(_) => true,
        _ => false,
    };
    if !direct(numerator)
        || !direct(divisor)
        || !tree
            .root()
            .inputs()
            .iter()
            .map(|input| input.source_index)
            .eq([0, 1, 2])
    {
        return None;
    }
    let comparison = match &right.expr {
        NativeExpr::Binary { left, .. }
            if denominator == guard
                && direct(left)
                && left.inputs().iter().all(|input| input.source_index == 2)
                && segment::reindex_single_source(left, 2)
                    == segment::reindex_single_source(divisor, 1) =>
        {
            &right.expr
        }
        NativeExpr::Input(_) if matches!(divisor.expr, NativeExpr::Input(_)) => {
            let (LogicalPlan::Extension(a), LogicalPlan::Extension(b)) = (denominator, guard)
            else {
                return None;
            };
            let a = a.node.as_any().downcast_ref::<FusedSeries>()?;
            let b = b.node.as_any().downcast_ref::<FusedSeries>()?;
            let NativeExpr::Binary { left, .. } = &b.tree().root().expr else {
                return None;
            };
            if a.binding() != b.binding()
                || a.children() != b.children()
                || a.tree().root() != left.as_ref()
                || !direct(left)
            {
                return None;
            }
            &b.tree().root().expr
        }
        _ => return None,
    };
    let NativeExpr::Binary {
        right: threshold,
        matching,
        ..
    } = comparison
    else {
        return None;
    };
    if !matching.op.is_comparison()
        || matching.return_bool
        || !matches!(threshold.expr, NativeExpr::Scalar(_))
    {
        return None;
    }
    let mut root = tree.root().clone();
    let NativeExpr::Set { right, .. } = &mut root.expr else {
        return None;
    };
    right.expr =
        comparison.with_children(vec![divisor.as_ref().clone(), threshold.as_ref().clone()]);
    let tree = NativeTree::try_new(root).ok()?;
    matches!(input_locality(tree.root()), InputLocality::MatchingLocal(_)).then_some(tree)
}

/// The children one statement's fused node reads: prepared scans, empty frames, or the raw series
/// source that reconciles an input's fragments.
fn source_input_children(
    prepared: Vec<PreparedInput>,
    per_source_inputs: bool,
    regional_scan: bool,
) -> Result<Vec<LogicalPlan>> {
    prepared
        .into_iter()
        .map(|input| {
            let PreparedInput {
                scan,
                schema,
                metric,
                tags,
                split_series,
                ..
            } = input;
            if is_typed_empty_input(&scan) {
                return Ok(scan);
            }
            // A split series always needs a raw source to reconcile its fragments, even when
            // the plan is not split over regions.
            if (!per_source_inputs && (regional_scan || !split_series)) || is_sourced_plan(&scan) {
                return Ok(scan);
            }
            let Some(metric) = metric else {
                return Err(DataFusionError::Internal(
                    "a prepared selector has no metric name".into(),
                ));
            };
            let fields = schema
                .fields
                .iter()
                .map(|field| field.name.to_string())
                .collect();
            Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(RawSeriesSource::try_new(metric, tags, fields, scan)?),
            }))
        })
        .collect::<std::result::Result<Vec<_>, DataFusionError>>()
        .context(DataFusionPlanningSnafu)
}

/// Whether `expr` asks for `absent_over_time`, whose window is read through a fold that keeps the
/// metric name.
fn reads_presence(expr: &PromExpr) -> bool {
    #[derive(Default)]
    struct Presence(bool);

    impl promql_parser::util::ExprVisitor for Presence {
        type Error = std::convert::Infallible;

        fn pre_visit(&mut self, expr: &PromExpr) -> std::result::Result<bool, Self::Error> {
            if matches!(expr, PromExpr::Call(call) if call.func.name == "absent_over_time") {
                self.0 = true;
            }
            Ok(true)
        }
    }

    let mut presence = Presence::default();
    let _ = promql_parser::util::walk_expr(&mut presence, expr);
    presence.0
}

/// The raw source a discovered union child reads, and the re-declaration above it.
fn discovered_child_source(plan: &LogicalPlan) -> Option<(Option<&Extension>, &Extension)> {
    let LogicalPlan::Extension(extension) = plan else {
        return None;
    };
    if extension.node.as_any().is::<RawSeriesSource>() {
        return Some((None, extension));
    }
    if !extension.node.as_any().is::<FrameRedeclare>() {
        return None;
    }
    let inputs = plan.inputs();
    let [input] = inputs.as_slice() else {
        return None;
    };
    let LogicalPlan::Extension(source) = *input else {
        return None;
    };
    source
        .node
        .as_any()
        .is::<RawSeriesSource>()
        .then_some((Some(extension), source))
}

/// Reads every tag as its text with `NULL` as `''`, since Prometheus treats an empty label as
/// absent, and applies the matchers above the scan: a file-engine scan uses filters only to prune.
fn row_source_input(
    scan: LogicalPlan,
    tags: &[String],
    time: &str,
    fields: &[String],
    matchers: Matchers,
    alternative_groups: &[AlternativeGroup],
) -> Result<LogicalPlan> {
    let column = |name: &str| DfExpr::Column(datafusion::common::Column::from_name(name));
    let mut exprs = tags
        .iter()
        .map(|tag| {
            datafusion::functions::core::expr_fn::coalesce(vec![
                datafusion_expr::cast(column(tag), ArrowDataType::Utf8),
                datafusion_expr::lit(""),
            ])
            .alias(tag)
        })
        .collect::<Vec<_>>();
    exprs.push(column(time));
    exprs.extend(fields.iter().map(|field| column(field)));
    let projected = LogicalPlanBuilder::from(scan)
        .project(exprs)
        .context(DataFusionPlanningSnafu)?
        .build()
        .context(DataFusionPlanningSnafu)?;
    let mut filters = PromPlanner::matchers_to_expr(matchers, projected.schema())?;
    filters.extend(alternative_conjuncts(
        alternative_groups,
        projected.schema(),
    )?);
    let Some(predicate) = datafusion_expr::utils::conjunction(filters) else {
        return Ok(projected);
    };
    LogicalPlanBuilder::from(projected)
        .filter(predicate)
        .context(DataFusionPlanningSnafu)?
        .build()
        .context(DataFusionPlanningSnafu)
}

/// Filters a row source by the selector's time range, in milliseconds, and returns the source with
/// the unit of its time index. The range is also pushed into the scan so the file engine can prune
/// files and row groups.
fn bind_row_source_filters(
    source: &RowSeriesSource,
    start: i64,
    end: i64,
    inclusive: bool,
    time: &str,
) -> std::result::Result<(LogicalPlan, ArrowTimeUnit), DataFusionError> {
    use datafusion::common::tree_node::Transformed;

    let unit = match source
        .input()
        .schema()
        .field_with_unqualified_name(time)?
        .data_type()
    {
        ArrowDataType::Timestamp(unit, _) => *unit,
        other => {
            return Err(DataFusionError::Internal(format!(
                "row source time index {time:?} is {other}, not a timestamp"
            )));
        }
    };
    let time_filter = scan_time_filter(start, end, inclusive, time, unit);
    let input = source
        .input()
        .clone()
        .transform_down(|plan| match plan {
            LogicalPlan::TableScan(mut scan) => {
                scan.filters.push(time_filter.clone());
                Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
            }
            other => Ok(Transformed::no(other)),
        })?
        .data;
    let input = LogicalPlanBuilder::from(input)
        .filter(time_filter)?
        .build()?;
    let source = LogicalPlan::Extension(Extension {
        node: Arc::new(
            datafusion::logical_expr::UserDefinedLogicalNodeCore::with_exprs_and_inputs(
                source,
                vec![],
                vec![input],
            )?,
        ),
    });
    Ok((source, unit))
}

/// `millis` from the Unix epoch, negative included; `None` when [`SystemTime`] cannot represent it.
fn epoch_millis(millis: i64) -> Option<SystemTime> {
    if millis.is_negative() {
        UNIX_EPOCH.checked_sub(Duration::from_millis(millis.unsigned_abs()))
    } else {
        UNIX_EPOCH.checked_add(Duration::from_millis(millis as u64))
    }
}

/// `tree` with its root instant selection reporting the selected rows as stored, `None` when the
/// root is not a selection of samples. The existing planner answers a selected row whose fields
/// are all null with that row; a selection of samples drops it. See [`InstantValue::Row`] for the
/// start of a delta histogram.
fn stored_rows(tree: &NativeTree) -> std::result::Result<Option<NativeTree>, DataFusionError> {
    if !matches!(
        &tree.root().expr,
        NativeExpr::Instant { op, .. } if op.value == InstantValue::Sample
    ) {
        return Ok(None);
    }
    let mut root = tree.root().clone();
    if let NativeExpr::Instant { op, .. } = &mut root.expr {
        op.value = InstantValue::Row;
    }
    NativeTree::try_new(root).map(Some)
}

/// `tree`, a range selector root's instant selection, reporting the window's rows as the existing
/// planner does; see [`InstantValue::MatrixRows`].
fn matrix_rows(tree: &NativeTree) -> std::result::Result<NativeTree, DataFusionError> {
    let mut root = tree.root().clone();
    let NativeExpr::Instant { op, .. } = &mut root.expr else {
        return Err(DataFusionError::Internal(
            "a range selector root compiles to an instant selection".to_string(),
        ));
    };
    op.value = InstantValue::MatrixRows;
    NativeTree::try_new(root)
}

/// Finds a range selector at the statement root, treating parentheses as transparent.
fn root_matrix_selector(expr: &PromExpr) -> Option<&MatrixSelector> {
    match expr {
        PromExpr::MatrixSelector(selector) => Some(selector),
        PromExpr::Paren(paren) => root_matrix_selector(&paren.expr),
        _ => None,
    }
}

/// Project the value, native labels in the existing order, then the time index.
/// Labels absent from the existing layout follow in native order.
fn aliased_rows(
    plan: LogicalPlan,
    alias: &str,
    labels: &[String],
    time: Option<&str>,
) -> Result<LogicalPlan> {
    let mut columns = plan
        .schema()
        .iter()
        .filter(|(_, field)| field.name() != METRIC_NAME)
        .map(|(qualifier, field)| {
            (
                Column::from((qualifier, field)),
                field.data_type() == &ArrowDataType::Utf8,
            )
        });
    let Some((native_time, _)) = columns.next() else {
        return Err(DataFusionError::Plan(
            "a native rows answer has no time index".to_string(),
        ))
        .context(DataFusionPlanningSnafu);
    };
    // Only a label is published as a string, so the remaining columns are the value columns.
    let (mut label_columns, values): (Vec<_>, Vec<_>) =
        columns.partition(|(_, is_label)| *is_label);
    let [value] = values.as_slice() else {
        return UnsupportedExprSnafu {
            name: "alias on multi-value result",
        }
        .fail();
    };
    // The labels the existing plan reports keep its order; the others follow in the answer's.
    let order = |name: &str| {
        labels
            .iter()
            .position(|label| label == name)
            .unwrap_or(labels.len())
    };
    label_columns.sort_by_key(|(column, _)| order(&column.name));
    // A label named after the existing index leaves the answer's own name, which the rows layout
    // already keeps apart.
    let time = match time {
        Some(time) if !label_columns.iter().any(|(column, _)| column.name == time) => time,
        _ => native_time.name.as_str(),
    }
    .to_string();
    let projection = std::iter::once(DfExpr::Column(value.0.clone()).alias(alias))
        .chain(
            label_columns
                .into_iter()
                .map(|(column, _)| DfExpr::Column(column)),
        )
        .chain(std::iter::once(DfExpr::Column(native_time).alias(time)));
    LogicalPlanBuilder::from(plan)
        .project(projection)
        .and_then(LogicalPlanBuilder::build)
        .context(DataFusionPlanningSnafu)
}

/// Finds a subquery at the statement root, treating parentheses as transparent.
fn root_subquery(expr: &PromExpr) -> Option<&SubqueryExpr> {
    match expr {
        PromExpr::Subquery(subquery) => Some(subquery),
        PromExpr::Paren(paren) => root_subquery(&paren.expr),
        _ => None,
    }
}

/// The native root's value field names.
fn native_root_fields(node: &NativeNode) -> Option<Vec<String>> {
    match &node.output {
        NativeType::Samples(schema) => Some(
            schema
                .fields
                .iter()
                .map(|field| field.name.to_string())
                .collect(),
        ),
        NativeType::Scalar(_) => Some(vec![DEFAULT_FIELD_COLUMN.to_string()]),
        NativeType::AggregateState(_) => None,
    }
}

/// The names an expression gives the value columns of `fields`.
///
/// One value is named after the expression; several are named `<expression>.<field>`.
fn expression_field_names(expression: &str, fields: &[String]) -> Vec<String> {
    fields
        .iter()
        .map(|field| {
            if fields.len() == 1 {
                expression.to_string()
            } else {
                format!("{expression}.{field}")
            }
        })
        .collect()
}

/// The column a rows layout publishes its grid under, moved off any column it would collide with.
///
/// Used only for synthetic time columns (data-free trees and statements over empty inputs); on a
/// collision the grid moves to the first free `native_time_N`.
fn free_time_index(time_index: &str, value_names: &[String], tags: &[String]) -> String {
    let taken = |candidate: &str| value_names.iter().chain(tags).any(|name| name == candidate);
    if !taken(time_index) {
        return time_index.to_string();
    }
    (0usize..)
        .map(|index| format!("native_time_{index}"))
        .find(|candidate| !taken(candidate))
        .expect("the time column candidate sequence is unbounded")
}

/// The columns a [`FusedSeries`] node produces: its time index, one column per value, then its
/// tags.
///
/// Values are named by [`expression_field_names`]; the layout is
/// [`segment::fused_output_schema`]'s. `None` when a column name repeats: a value is named after
/// the expression, which can be the time index's or a tag's name, while the existing plan names
/// its value after the field and answers such a statement.
fn fused_output_schema(
    expression: &str,
    fields: &[String],
    tags: &[String],
    time_index: &str,
    field_kind: FieldKind,
) -> Result<Option<DFSchemaRef>> {
    let value_names = expression_field_names(expression, fields);
    let mut names = std::collections::HashSet::with_capacity(value_names.len() + tags.len() + 1);
    let distinct = std::iter::once(time_index)
        .chain(value_names.iter().map(String::as_str))
        .chain(tags.iter().map(String::as_str))
        .all(|name| names.insert(name));
    if !distinct {
        return Ok(None);
    }
    segment::fused_output_schema(&value_names, tags, time_index, field_kind)
        .map(Some)
        .context(DataFusionPlanningSnafu)
}

/// Drops the labels that `demands` does not name from the verified Narthex inputs, and from the
/// bare scans they were built from.
///
/// A narrowed input gains a label that stands for the dropped ones: [`OMITTED_LABELS_DIGEST`] if the tree
/// compares label sets, for which the scan still reads them, and [`SERIES_ID_LABEL`] otherwise.
/// Inputs that are `shared` must keep one tag list, so each of them gets the labels any of them
/// needs.
///
/// Returns whether any input was narrowed.
fn read_only_needed_labels(
    inputs: &mut [PreparedInput],
    bare_scans: &mut [LogicalPlan],
    mut demands: HashMap<usize, LabelDemand>,
    shared: bool,
) -> Result<bool> {
    if shared
        && let Some(all) = demands
            .values()
            .cloned()
            .reduce(|left, right| left.union(&right))
    {
        demands
            .values_mut()
            .for_each(|demand| *demand = all.clone());
    }
    let mut narrowed = false;
    for (index, (input, bare_scan)) in inputs.iter_mut().zip(bare_scans).enumerate() {
        if !input.verified_narthex {
            continue;
        }
        let Some(dropped) = demands
            .get(&index)
            .and_then(|demand| demand.dropped(&input.tags))
        else {
            continue;
        };
        input.scan = drop_labels(&input.scan, &dropped)?;
        *bare_scan = drop_labels(bare_scan, &dropped)?;
        input.tags = dropped.kept(&input.tags);
        narrowed = true;
    }
    Ok(narrowed)
}

/// Rebuilds a prepared Narthex input so that its series do not have the `dropped` labels, and its
/// scans read them only to compare them. The region digests every label column that the scan
/// projects and the series do not have, so the projection then stays complete.
///
/// Filters stay: a region resolves a filter's columns without projecting them.
fn drop_labels(plan: &LogicalPlan, dropped: &DroppedLabels) -> Result<LogicalPlan> {
    if let LogicalPlan::TableScan(scan) = plan {
        if dropped.compared {
            return Ok(plan.clone());
        }
        let schema = scan.source.schema();
        let mut projection = scan
            .projection
            .clone()
            .unwrap_or_else(|| (0..schema.fields().len()).collect());
        projection.retain(|&index| !dropped.labels.contains(schema.field(index).name()));
        let tsid = schema
            .index_of(SERIES_ID_LABEL)
            .map_err(DataFusionError::from)
            .context(DataFusionPlanningSnafu)?;
        if !projection.contains(&tsid) {
            projection.push(tsid);
        }
        return TableScanBuilder::from(scan.clone())
            .with_projection(Some(projection))
            .build()
            .map(LogicalPlan::TableScan)
            .context(DataFusionPlanningSnafu);
    }
    let inputs = plan
        .inputs()
        .into_iter()
        .map(|input| drop_labels(input, dropped))
        .collect::<Result<Vec<_>>>()?;
    if let LogicalPlan::Extension(extension) = plan
        && let Some(source) = extension.node.as_any().downcast_ref::<RawSeriesSource>()
        && let [input] = inputs.as_slice()
    {
        let source = source.with_tags(dropped.kept(source.tags()), input.clone());
        return Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(source),
        }));
    }
    plan.with_new_exprs(plan.expressions(), inputs)
        .context(DataFusionPlanningSnafu)
}

/// The region input of one metric's `Partial` producer, narrowed when its rewrite is verified.
fn partial_source(
    source: &RawSeriesSource,
    narrow: bool,
    partial: &NativeTree,
) -> Result<segment::DiscoveredRawSource> {
    let mut source = segment::DiscoveredRawSource::from(source);
    if narrow {
        source.input = narrow_partial_scan(source.input, partial, &source.tags)?;
        source.tags.retain(|tag| tag != SERIES_ID_LABEL);
    }
    Ok(source)
}

/// Narrows a verified regional `Partial` producer's table scan to the columns its prefix reads.
///
/// The scan keeps its existing source indices, their field-first order, its non-tag columns and
/// its filters; only bound tags the admitted prefix does not read leave the projection.
fn narrow_partial_scan(
    rawinput: LogicalPlan,
    partial: &NativeTree,
    tags: &[String],
) -> Result<LogicalPlan> {
    let LogicalPlan::TableScan(scan) = rawinput else {
        return Ok(rawinput);
    };
    // The region digests the labels that the scan projects and `tags` lacks.
    if tags.iter().any(|tag| tag == OMITTED_LABELS_DIGEST) {
        return Ok(LogicalPlan::TableScan(scan));
    }
    let Some(needed) = FusedSeries::local_partial_reads(partial, tags) else {
        return Ok(LogicalPlan::TableScan(scan));
    };
    let bound_labels: HashSet<&str> = tags
        .iter()
        .map(String::as_str)
        .filter(|tag| *tag != SERIES_ID_LABEL)
        .collect();
    let source_schema = scan.source.schema();
    let read_indices = scan
        .projection
        .clone()
        .unwrap_or_else(|| (0..source_schema.fields().len()).collect());
    let projection = read_indices
        .into_iter()
        .filter(|&index| {
            let name = source_schema.field(index).name();
            !bound_labels.contains(name.as_str()) || needed.contains(name.as_str())
        })
        .collect::<Vec<_>>();
    let scan = TableScanBuilder::from(scan)
        .with_projection(Some(projection))
        .build()
        .context(DataFusionPlanningSnafu)?;
    Ok(LogicalPlan::TableScan(scan))
}

/// `frame_tags` replaces the tags derived from the root when a frame already carries them. A
/// synthetic time column (when no input reads a table) moves off a value or tag collision.
fn rows_layout(
    expression: &str,
    root: &NativeNode,
    source_tags: &[Vec<String>],
    frame_tags: Option<&[String]>,
    time: String,
    has_known_layout_input: bool,
) -> Option<RowsLayout> {
    let output_tags = match &root.output {
        NativeType::Scalar(_) => Vec::new(),
        NativeType::Samples(_) => match frame_tags {
            Some(tags) => tags.to_vec(),
            None => match fused_output_tags(root, source_tags) {
                Some(tags) => tags,
                None => return declined("root_has_no_output_labels"),
            },
        },
        NativeType::AggregateState(_) => {
            return declined("aggregate_state_is_not_a_statement_answer");
        }
    };
    let row_tags = with_row_name_column(root, output_tags.clone());
    let Some(root_fields) = native_root_fields(root) else {
        return declined("root_has_no_value_columns");
    };
    let time = if has_known_layout_input {
        time
    } else {
        let value_names = expression_field_names(expression, &root_fields);
        if value_names
            .iter()
            .any(|name| row_tags.iter().any(|tag| tag == name))
        {
            return declined("value_column_collides_with_a_tag");
        }
        free_time_index(&time, &value_names, &row_tags)
    };
    Some((output_tags, row_tags, root_fields, time))
}

/// Builds the two stages one placed state boundary runs in.
///
/// A route that proves the source's series whole puts `cut.partial` in the region: it runs over the
/// bare scans `child` reads, narrowed to the columns that prefix and fold read where the rewrite is
/// verified, and exports the state each partition folded. A route that does not prove that keeps
/// both halves above the source reconciling the series' fragments, so the `Partial` reads whole
/// series there; it reads `child` as built, neither narrowed nor over a bare scan, whose partition
/// holds only that region's rows.
///
/// The returned plan runs `cut.final_tree` over that state, so its output frame is the answer the
/// statement's own tree binds for this operand. `Ok(None)` when `child` cannot feed the `Partial`
/// half or the operand's value layout cannot be declared; construction failures are errors.
/// `root_kind` is the statement's uncut output kind, which types that layout's value columns.
fn plan_state_cut(
    cut: &segment::RegionalStateCut,
    child: &LogicalPlan,
    per_source: &[SourceBinding],
    narrow: bool,
    source_tags: &[Vec<String>],
    expression: &str,
    root_kind: FieldKind,
) -> Result<Option<(LogicalPlan, Vec<String>)>> {
    let segment::RegionalStateCut {
        source,
        node,
        partial,
        final_tree,
        region_local,
    } = cut;
    let Some((metric, time_index, binding_tags)) = per_source.get(*source) else {
        return Err(DataFusionError::Internal(format!(
            "a state boundary names source {source}, which the planner did not prepare"
        )))
        .context(DataFusionPlanningSnafu);
    };
    let Some(tags) = fused_output_tags(node, source_tags) else {
        return Ok(None);
    };
    let Some(grid) = node.output.grid() else {
        return Ok(None);
    };
    let grid = Arc::clone(grid);
    let Ok(partial) = NativeTree::try_new(segment::reindex_single_source(partial.root(), *source))
    else {
        return Ok(None);
    };
    let inputs = if *region_local {
        let Some(discovered) = segment::discovered_raw_sources(child) else {
            return Ok(None);
        };
        discovered
            .into_iter()
            .map(|source| partial_source(source, narrow, &partial))
            .collect::<Result<Vec<_>>>()?
    } else if is_sourced_plan(child) {
        vec![segment::DiscoveredRawSource {
            input: child.clone(),
            tags: binding_tags.clone(),
            metric: metric.clone(),
        }]
    } else {
        return Ok(None);
    };
    // The split's state width follows the row layout of the operand the statement wrote; a frame
    // schema would hide its values inside one struct column.
    let Some(root_fields) = native_root_fields(node) else {
        return Ok(None);
    };
    let Some(value_schema) = fused_output_schema(
        expression,
        &root_fields,
        &with_row_name_column(node, tags.clone()),
        time_index,
        root_kind,
    )?
    else {
        return Ok(None);
    };
    // A frame names each series' own metric only when a tag column carries it.
    let metric_name = if tags.iter().any(|tag| tag == METRIC_NAME) {
        metric.clone()
    } else {
        None
    };
    let node = plan_split_aggregate(
        Arc::from(expression),
        partial,
        final_tree.clone(),
        FusedSeriesBinding {
            grid,
            time_index: time_index.clone(),
            tags: tags.clone(),
            metric_name,
        },
        inputs,
        value_schema,
        FusedOutputFormat::SeriesFrame,
    )?;
    let plan = LogicalPlan::Extension(Extension {
        node: Arc::new(node),
    });
    Ok(Some((plan, tags)))
}

/// Builds the two nodes a split native aggregate runs in.
///
/// A state-exporting [`FusedSeries`] runs the per-series prefix and the `Partial` aggregate over
/// each input in `inputs`, bound to that input's metric and tags. One partial feeds the returned
/// node's `Final` aggregate directly; several are unioned without deduplicating their state
/// frames, and the single `Final` merges every group's contributions. The returned node runs the
/// `Final` aggregate and the suffix in `format` under `binding`. The physical planner puts a
/// `SeriesRepartitionExec` between them. `value_schema`'s value columns must match the partial
/// state's accumulator count.
fn plan_split_aggregate(
    promql: Arc<str>,
    partial: NativeTree,
    final_tree: NativeTree,
    binding: FusedSeriesBinding,
    inputs: Vec<segment::DiscoveredRawSource>,
    value_schema: DFSchemaRef,
    format: FusedOutputFormat,
) -> Result<FusedSeries> {
    let NativeType::AggregateState(state) = &partial.root().output else {
        return Err(DataFusionError::Plan(format!(
            "the partial tree for `{promql}` does not produce aggregate state"
        )))
        .context(DataFusionPlanningSnafu);
    };
    // Value columns are all floats or all histograms, which need not match the state's kind.
    let histogram_type = native_histogram_value_type().as_arrow_type();
    let values = value_schema
        .fields()
        .iter()
        .filter(|field| {
            field.data_type() == &ArrowDataType::Float64 || field.data_type() == &histogram_type
        })
        .count();
    let accumulators = state.accumulators.len();
    if values != accumulators {
        return Err(DataFusionError::Plan(format!(
            "the partial state for `{promql}` has {accumulators} accumulator(s), but the output schema declares \
             {values} value column(s)"
        )))
        .context(DataFusionPlanningSnafu);
    }
    // The cut aggregate's grid differs from the statement's when a subquery above the cut re-grids.
    let grid = Arc::clone(&state.grid);
    let mut partials = Vec::with_capacity(inputs.len());
    let produce = |tree: NativeTree, input: segment::DiscoveredRawSource| -> Result<LogicalPlan> {
        let node = FusedSeries::try_new_state_export(
            Arc::clone(&promql),
            tree,
            FusedSeriesBinding {
                grid: Arc::clone(&grid),
                time_index: binding.time_index.clone(),
                tags: input.tags,
                metric_name: input.metric,
            },
            vec![input.input],
        )
        .context(DataFusionPlanningSnafu)?;
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        }))
    };
    for input in inputs {
        partials.push(produce(partial.clone(), input)?);
    }
    let state_input = if partials.len() == 1 {
        partials.remove(0)
    } else {
        LogicalPlan::Union(
            Union::try_new_with_loose_types(partials.into_iter().map(Arc::new).collect())
                .context(DataFusionPlanningSnafu)?,
        )
    };
    let output_schema = match format {
        FusedOutputFormat::PlainRows => value_schema,
        FusedOutputFormat::SeriesFrame => {
            let frame =
                FusedSeries::series_frame_schema(&final_tree).context(DataFusionPlanningSnafu)?;
            Arc::new(DFSchema::try_from(frame.as_ref().clone()).context(DataFusionPlanningSnafu)?)
        }
    };
    FusedSeries::try_new_with_format(
        promql,
        final_tree,
        binding,
        vec![state_input],
        output_schema,
        format,
    )
    .context(DataFusionPlanningSnafu)
}

/// Whether `node` is a pointwise operand whose samples are already evaluated on a grid.
fn evaluated_pointwise_operand(node: &NativeNode) -> bool {
    match &node.expr {
        NativeExpr::Input(_) => node
            .output
            .samples()
            .is_some_and(|schema| schema.eval_grid.is_some()),
        NativeExpr::Instant { input, .. } | NativeExpr::Window { input, .. } => {
            evaluated_pointwise_operand(input)
        }
        expr => pointwise_input(expr, |_, child| child.is_data_free())
            .is_some_and(|(_, input)| evaluated_pointwise_operand(input)),
    }
}

/// The time-range filter a selector's scan reads, from the millisecond bounds its compiled
/// requirement names, over a time index stored in `unit`.
fn scan_time_filter(
    start: i64,
    end: i64,
    inclusive: bool,
    time_column: &str,
    unit: ArrowTimeUnit,
) -> DfExpr {
    use datafusion::scalar::ScalarValue;

    let column = DfExpr::Column(datafusion::common::Column::from_name(time_column));
    if unit == ArrowTimeUnit::Millisecond {
        let lower = DfExpr::Literal(ScalarValue::TimestampMillisecond(Some(start), None), None);
        let upper = DfExpr::Literal(ScalarValue::TimestampMillisecond(Some(end), None), None);
        let lower = if inclusive {
            column.clone().gt_eq(lower)
        } else {
            column.clone().gt(lower)
        };
        return lower.and(column.lt_eq(upper));
    }
    // The bounds are on the window time `ceil(s)` the evaluation places a sample at
    // (`promql::raw_time`): `ceil(s) >= start` holds iff `s > start - 1ms`, `ceil(s) > start` iff
    // `s > start`, and `ceil(s) <= end` iff `s <= end`. In ticks, `s > l` iff
    // `tick > floor(l / tick)` and `s <= e` iff `tick <= floor(e / tick)`.
    let nanos_per_tick: i128 = match unit {
        ArrowTimeUnit::Second => 1_000_000_000,
        ArrowTimeUnit::Millisecond => 1_000_000,
        ArrowTimeUnit::Microsecond => 1_000,
        ArrowTimeUnit::Nanosecond => 1,
    };
    let ticks = |millis: i128| (millis * 1_000_000).div_euclid(nanos_per_tick);
    let literal = |tick: i64| {
        let value = match unit {
            ArrowTimeUnit::Second => ScalarValue::TimestampSecond(Some(tick), None),
            ArrowTimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(tick), None),
            ArrowTimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(tick), None),
            ArrowTimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(tick), None),
        };
        DfExpr::Literal(value, None)
    };
    let lower = ticks(i128::from(start) - i128::from(inclusive));
    let upper = ticks(i128::from(end));
    if lower >= i128::from(i64::MAX) || upper < i128::from(i64::MIN) {
        return datafusion::prelude::lit(false);
    }
    let lower = (lower >= i128::from(i64::MIN)).then(|| column.clone().gt(literal(lower as i64)));
    let upper = (upper <= i128::from(i64::MAX)).then(|| column.lt_eq(literal(upper as i64)));
    match (lower, upper) {
        (Some(lower), Some(upper)) => lower.and(upper),
        (Some(bound), None) | (None, Some(bound)) => bound,
        (None, None) => datafusion::prelude::lit(true),
    }
}

/// Whether `plan` was built by the native fused-series route.
///
/// The native route is the one that builds a [`FusedSeries`] node; the legacy route never
/// does, so the absence of one is what makes a plan the legacy one. Both routes evaluate
/// the same expression on the same grid, so the plan itself is what tells them apart.
pub fn plan_is_native(plan: &LogicalPlan) -> bool {
    if let LogicalPlan::Extension(extension) = plan {
        let name = extension.node.name();
        if name == FusedSeries::name() || name == RawSeriesSource::name() {
            return true;
        }
    }
    plan.inputs().into_iter().any(plan_is_native)
}

/// Whether every plan is a scan of the same table, ignoring filters, projections and bounds.
pub(crate) fn same_table_scans<'a>(plans: impl IntoIterator<Item = &'a LogicalPlan>) -> bool {
    let mut table = None;
    plans.into_iter().all(|plan| {
        let LogicalPlan::TableScan(scan) = plan else {
            return false;
        };
        *table.get_or_insert(&scan.table_name) == &scan.table_name
    })
}

/// The most independent scans one discovered selector may plan; more is a planning error.
pub(crate) const MAX_DISCOVERED_SCANS: usize = 1024;

/// What a selector reads, and the rows each of its `or` alternatives keeps.
///
/// Alternatives are row filters over one table, so they become one scan's predicate rather than one
/// scan each: a scan per group would report a twice-kept series twice and hand rows in group order.
/// What the groups must agree on is what is read: an alternative's `__field__` selection and its
/// `__name__` / `__schema__` / `__database__` are its own, so one scan refuses what they disagree on.
#[derive(Debug, Clone)]
pub(crate) struct AlternativeFilters {
    pub(crate) shared: Matchers,
    /// One per alternative; empty when the selector states no alternatives.
    pub(crate) groups: Vec<AlternativeGroup>,
    alternative_names_a_table: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AlternativeGroup {
    rows: Matchers,
    /// The `__field__` matchers this group states; `None` reads every field.
    fields: Option<Vec<Matcher>>,
}

fn names_what_is_read(matcher: &Matcher) -> bool {
    matches!(
        matcher.name.as_str(),
        FIELD_COLUMN_MATCHER | METRIC_NAME | SCHEMA_COLUMN_MATCHER | DB_COLUMN_MATCHER
    )
}

/// The selection plus `matcher`'s column, or `None` when it disagrees about the table.
fn merge_into_selection(selection: &mut Vec<Matcher>, matcher: &Matcher) -> Option<()> {
    match matcher.name.as_str() {
        FIELD_COLUMN_MATCHER => {
            if !selection.contains(matcher) {
                selection.push(matcher.clone());
            }
        }
        _ => match selection.iter().find(|held| held.name == matcher.name) {
            Some(held) if held != matcher => return None,
            Some(_) => {}
            None => selection.push(matcher.clone()),
        },
    }
    Some(())
}

impl AlternativeFilters {
    /// Splits `selector`'s matchers into what it reads and the rows each group keeps.
    pub(crate) fn of_selector(selector: &VectorSelector) -> Option<Self> {
        if selector.matchers.or_matchers.is_empty() {
            return Some(Self {
                shared: selector.matchers.clone(),
                groups: Vec::new(),
                alternative_names_a_table: false,
            });
        }
        // promql-parser moves the matchers before the first `or` into that `or`'s own group, so
        // `selector.matchers.matchers` is empty here and every matcher arrives through a group.
        let mut selection = Vec::new();
        let mut alternative_names_a_table = false;
        let mut groups: Vec<AlternativeGroup> =
            Vec::with_capacity(selector.matchers.or_matchers.len());
        for group in &selector.matchers.or_matchers {
            let mut rows = Vec::new();
            let mut fields = Vec::new();
            for matcher in group {
                if matcher.name == FIELD_COLUMN_MATCHER {
                    merge_into_selection(&mut selection, matcher)?;
                    fields.push(matcher.clone());
                } else if names_what_is_read(matcher) {
                    merge_into_selection(&mut selection, matcher)?;
                    alternative_names_a_table = true;
                } else {
                    rows.push(matcher.clone());
                }
            }
            let group = AlternativeGroup {
                rows: Matchers::new(rows),
                fields: (!fields.is_empty()).then_some(fields),
            };
            if !groups.contains(&group) {
                groups.push(group);
            }
        }
        Some(Self {
            shared: Matchers::new(selection),
            groups,
            alternative_names_a_table,
        })
    }

    pub(crate) fn merge_refusal(&self) -> Option<&'static str> {
        if self.alternative_names_a_table {
            return Some("or_alternatives_name_a_table");
        }
        if !self
            .groups
            .windows(2)
            .all(|pair| pair[0].fields == pair[1].fields)
        {
            return Some("or_alternatives_select_different_fields");
        }
        None
    }
}

/// The conjuncts a selector's alternatives add to its scan.
///
/// A group with no row filter keeps every row the shared matchers keep, so nothing narrows the scan.
pub(crate) fn alternative_conjuncts(
    groups: &[AlternativeGroup],
    schema: &DFSchemaRef,
) -> Result<Vec<DfExpr>> {
    let conjunctions = groups
        .iter()
        .map(|group| {
            Ok(PromPlanner::matchers_to_expr(group.rows.clone(), schema)?
                .into_iter()
                .reduce(|left, right| left.and(right)))
        })
        .collect::<Result<Vec<Option<DfExpr>>>>()?;
    match conjunctions.len() {
        0 => Ok(Vec::new()),
        1 => Ok(conjunctions.into_iter().flatten().collect()),
        _ => {
            if conjunctions.iter().any(Option::is_none) {
                return Ok(Vec::new());
            }
            Ok(conjunctions
                .into_iter()
                .flatten()
                .reduce(|left, right| left.or(right))
                .into_iter()
                .collect())
        }
    }
}

/// Whether a row matcher names a column the selector's own projection drops: `read` is what the
/// projection keeps, and a column the table lacks stays the empty label Prometheus compares against.
fn row_matchers_need_a_dropped_column(
    matchers: &Matchers,
    groups: &[AlternativeGroup],
    find_column: impl Fn(&str) -> Option<String>,
    read: &[&str],
) -> bool {
    let named = matchers
        .matchers
        .iter()
        .chain(groups.iter().flat_map(|group| group.rows.matchers.iter()))
        .filter(|matcher| !names_what_is_read(matcher))
        .filter_map(|matcher| find_column(&matcher.name));
    named
        .into_iter()
        .any(|column| !read.contains(&column.as_str()))
}

/// Whether no row `schema` reads can satisfy the selector's matchers: a label the table lacks reads
/// as the empty string, so a matcher that rejects the empty string rules every row out. A selector
/// with `or` alternatives stays alive while any one group can match.
fn selector_matches_no_row(
    matchers: &Matchers,
    groups: &[AlternativeGroup],
    schema: &DFSchemaRef,
) -> bool {
    let keeps = |matchers: &Matchers| {
        matchers.matchers.iter().all(|matcher| {
            matcher.is_match("")
                || PromPlanner::find_case_sensitive_column(schema, &matcher.name).is_some()
        })
    };
    !keeps(matchers) || (!groups.is_empty() && !groups.iter().any(|group| keeps(&group.rows)))
}

/// Whether a selector names no single table and has to enumerate the schema's metric tables.
///
/// The matchers inside a selector's `or` alternatives are row filters, so it still needs discovery.
///
/// Public so the authorization layer gives the same answer as the planner.
pub fn discovers_metric_name(selector: &VectorSelector) -> bool {
    let name_matchers = selector.matchers.find_matchers(METRIC_NAME);
    let has_non_equal_name_matcher = name_matchers
        .iter()
        .any(|matcher| !matches!(&matcher.op, MatchOp::Equal));
    let has_exact_name_matcher = name_matchers.len() == 1 && !has_non_equal_name_matcher;
    selector.name.is_none()
        && !has_exact_name_matcher
        && (name_matchers.len() > 1
            || has_non_equal_name_matcher
            || selector
                .matchers
                .matchers
                .iter()
                .chain(selector.matchers.or_matchers.iter().flatten())
                .any(|matcher| {
                    ![
                        SCHEMA_COLUMN_MATCHER,
                        DB_COLUMN_MATCHER,
                        FIELD_COLUMN_MATCHER,
                        METRIC_NAME,
                    ]
                    .contains(&matcher.name.as_str())
                }))
}

/// One side of a set operation, as the slice of the pre-order selector list it reads.
///
/// The slice is the side's whole subtree, so it also says whether the side reads a table at all.
#[derive(Clone, Copy, Debug)]
struct SetOperand {
    start: usize,
    end: usize,
}

/// One set operation in the statement and the two operands it compares.
#[derive(Clone, Copy, Debug)]
struct SetOperation {
    lhs: SetOperand,
    rhs: SetOperand,
}

/// Collects selectors into `out` in the order the compiler binds them, each with whether `rate` or
/// `increase` reads it, records set operations as ranges of `out`, and records the binary layers
/// whose two sides hold one selector each, with the index of the left one's occurrence in `out`.
/// `false` declines the statement.
fn collect_selectors_with_set_operations<'a>(
    stmt: &EvalStmt,
    expr: &'a PromExpr,
    out: &mut Vec<Cow<'a, VectorSelector>>,
    set_operations: &mut Vec<SetOperation>,
    matching_pairs: &mut Vec<(&'a PromExpr, usize)>,
) -> bool {
    match expr {
        PromExpr::VectorSelector(selector) => out.push(Cow::Borrowed(selector)),
        PromExpr::MatrixSelector(MatrixSelector { vs, .. }) => out.push(Cow::Borrowed(vs)),
        PromExpr::Paren(ParenExpr { expr }) => {
            return collect_selectors_with_set_operations(
                stmt,
                expr,
                out,
                set_operations,
                matching_pairs,
            );
        }
        PromExpr::Call(call) if call.func.name == "info" => {
            let Ok(InfoInput { selector, .. }) = info_input(stmt, &call.args.args) else {
                return false;
            };
            if !collect_selectors_with_set_operations(
                stmt,
                &call.args.args[0],
                out,
                set_operations,
                matching_pairs,
            ) {
                return false;
            }
            out.push(Cow::Owned(selector));
        }
        PromExpr::Binary(binary) => {
            let lhs_start = out.len();
            if !collect_selectors_with_set_operations(
                stmt,
                &binary.lhs,
                out,
                set_operations,
                matching_pairs,
            ) {
                return false;
            }
            let lhs_end = out.len();
            if !collect_selectors_with_set_operations(
                stmt,
                &binary.rhs,
                out,
                set_operations,
                matching_pairs,
            ) {
                return false;
            }
            if binary.op.is_set_operator() {
                set_operations.push(SetOperation {
                    lhs: SetOperand {
                        start: lhs_start,
                        end: lhs_end,
                    },
                    rhs: SetOperand {
                        start: lhs_end,
                        end: out.len(),
                    },
                });
            } else if lhs_end == lhs_start + 1 && out.len() == lhs_end + 1 {
                // The layer a matcher may cross: both sides read one series occurrence each, and
                // they occupy the two adjacent inputs its scans are filtered on.
                matching_pairs.push((expr, lhs_start));
            }
            return true;
        }
        PromExpr::NumberLiteral(_) => return true,
        PromExpr::Unary(unary) => {
            return collect_selectors_with_set_operations(
                stmt,
                &unary.expr,
                out,
                set_operations,
                matching_pairs,
            );
        }
        // The compiler binds the vector (last argument) before the parameters.
        PromExpr::Call(call)
            if matches!(call.func.name, "histogram_quantile" | "histogram_fraction") =>
        {
            let Some((vector, parameters)) = call.args.args.split_last() else {
                return false;
            };
            return collect_selectors_with_set_operations(
                stmt,
                vector,
                out,
                set_operations,
                matching_pairs,
            ) && parameters.iter().all(|parameter| {
                collect_selectors_with_set_operations(
                    stmt,
                    parameter,
                    out,
                    set_operations,
                    matching_pairs,
                )
            });
        }
        // The compiler binds the matrix before a `quantile_over_time` φ, which it reads per point.
        PromExpr::Call(call) if call.func.name == "quantile_over_time" => {
            let Some((matrix, parameters)) = call.args.args.split_last() else {
                return false;
            };
            return collect_selectors_with_set_operations(
                stmt,
                matrix,
                out,
                set_operations,
                matching_pairs,
            ) && parameters.iter().all(|parameter| {
                collect_selectors_with_set_operations(
                    stmt,
                    parameter,
                    out,
                    set_operations,
                    matching_pairs,
                )
            });
        }
        PromExpr::Call(call) => {
            if matches!(call.func.name, "label_replace" | "label_join") {
                let arity_valid = if call.func.name == "label_replace" {
                    call.args.args.len() == 5
                } else {
                    call.args.args.len() >= 3
                };
                return arity_valid
                    && matches!(call.args.args.first(), Some(arg) if matches!(arg.value_type(), ValueType::Vector | ValueType::Matrix))
                    && collect_selectors_with_set_operations(
                        stmt,
                        &call.args.args[0],
                        out,
                        set_operations,
                        matching_pairs,
                    );
            }
            for arg in &call.args.args {
                if !collect_selectors_with_set_operations(
                    stmt,
                    arg,
                    out,
                    set_operations,
                    matching_pairs,
                ) {
                    return false;
                }
            }
        }
        // The compiler binds an aggregate's input before its parameter.
        PromExpr::Aggregate(aggregate) => {
            return collect_selectors_with_set_operations(
                stmt,
                &aggregate.expr,
                out,
                set_operations,
                matching_pairs,
            ) && match &aggregate.param {
                Some(param) => collect_selectors_with_set_operations(
                    stmt,
                    param,
                    out,
                    set_operations,
                    matching_pairs,
                ),
                None => true,
            };
        }
        PromExpr::Subquery(subquery) => {
            return collect_selectors_with_set_operations(
                stmt,
                &subquery.expr,
                out,
                set_operations,
                matching_pairs,
            );
        }
        _ => {}
    }
    true
}

/// The tags one input reports, with `__name__` added for a metric-bound input when asked.
fn input_tag_layout(input: &PreparedInput, with_metric_name: bool) -> Vec<String> {
    let mut tags = input.tags.clone();
    if with_metric_name && input.metric.is_some() && !tags.iter().any(|tag| tag == METRIC_NAME) {
        tags.push(METRIC_NAME.to_string());
    }
    tags
}

/// Whether `input`'s fields are its own rather than borrowed from a sibling.
///
/// A real input reads its table. A named selector's typed empty was laid out by its table before
/// the shortcut returned it and carries the selector's metric; the placeholders for a missing table
/// or an empty discovery carry none.
fn has_known_layout(input: &PreparedInput) -> bool {
    !is_typed_empty_input(&input.scan) || input.metric.is_some()
}

/// The index of the input with a known layout each unknown empty input is laid out by, in
/// `prepared` order.
///
/// An operand without a known layout takes the layout of the first input with one in the other
/// operand, since set operators pair fields by position. `None` for an empty input with no such
/// operand.
fn local_empty_layouts(
    set_operations: &[SetOperation],
    prepared: &[PreparedInput],
) -> Vec<Option<usize>> {
    let mut layouts = vec![None; prepared.len()];
    let known = |index: usize| prepared.get(index).is_some_and(has_known_layout);
    // Operations are recorded inside out, so the innermost one decides first.
    for operation in set_operations {
        for (operand, sibling) in [
            (operation.lhs, operation.rhs),
            (operation.rhs, operation.lhs),
        ] {
            if (operand.start..operand.end).any(&known) {
                continue;
            }
            let Some(source) = (sibling.start..sibling.end).find(|index| known(*index)) else {
                continue;
            };
            for index in operand.start..operand.end {
                let Some(layout) = layouts.get_mut(index) else {
                    continue;
                };
                if layout.is_none() {
                    *layout = Some(source);
                }
            }
        }
    }
    layouts
}

/// Lays out every empty input whose own table left it no fields from the first known layout in its
/// set-operation sibling, or the statement's first known layout.
fn resolve_empty_input_layouts(
    prepared: &mut [PreparedInput],
    set_operations: &[SetOperation],
) -> Result<()> {
    // An unknown empty selector takes its field layout from the first selector with a known
    // layout in the other operand of its enclosing set operation, since set operators pair
    // fields by position. Otherwise it takes the statement's first known layout, or keeps the
    // default when every selector is unknown. A typed empty whose own table selects its fields
    // keeps that layout.
    let local_layouts = local_empty_layouts(set_operations, prepared);
    let statement_layout = prepared
        .iter()
        .find(|input| has_known_layout(input))
        .map(|input| Arc::clone(&input.schema));
    for index in 0..prepared.len() {
        if has_known_layout(&prepared[index]) {
            continue;
        }
        let Some(schema) = local_layouts[index]
            .map(|sibling| Arc::clone(&prepared[sibling].schema))
            .or_else(|| statement_layout.as_ref().map(Arc::clone))
        else {
            continue;
        };
        prepared[index].scan = typed_empty_frame(&schema)?;
        prepared[index].schema = Arc::clone(&schema);
    }
    Ok(())
}

/// Whether `engine` can serve raw series frames to the fused-series node.
///
/// Decided by engine name so logical planning does not probe a region.
fn supports_native_raw_series(engine: &str) -> bool {
    matches!(engine, MITO_ENGINE | MITO2_ENGINE | METRIC_ENGINE)
}

/// The type the raw series scan hands one field to the fused node as.
///
/// The type the raw scan hands over for a field: `Float64` for a numeric one; any other type is
/// returned unchanged for the field-kind guard.
fn read_field_type(data_type: &ArrowDataType) -> ArrowDataType {
    if is_raw_numeric(data_type) {
        ArrowDataType::Float64
    } else {
        data_type.clone()
    }
}

/// Whether a field of this type is one the raw series scan casts to `Float64`.
///
/// Decimals are excluded: neither route reads them as floats.
fn is_raw_numeric(data_type: &ArrowDataType) -> bool {
    matches!(
        data_type,
        ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::UInt8
            | ArrowDataType::UInt16
            | ArrowDataType::UInt32
            | ArrowDataType::UInt64
            | ArrowDataType::Float16
            | ArrowDataType::Float32
    )
}

/// Recognizes the metric logical-table scan emitted by `create_table_scan_plan` and returns the
/// physical scan, its `__table_id = <id>` predicate, and the id.
fn metric_scan_and_table_id(
    plan: &LogicalPlan,
) -> Option<(datafusion::logical_expr::TableScan, Expr, u32)> {
    let plan = match plan {
        LogicalPlan::Projection(projection) => projection.input.as_ref(),
        plan => plan,
    };
    let plan = match plan {
        LogicalPlan::SubqueryAlias(alias) => alias.input.as_ref(),
        plan => plan,
    };
    let LogicalPlan::Filter(filter) = plan else {
        return None;
    };
    let Expr::BinaryExpr(binary) = &filter.predicate else {
        return None;
    };
    if binary.op != datafusion::logical_expr::Operator::Eq
        || !matches!(binary.left.as_ref(), Expr::Column(column) if column.name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
    {
        return None;
    }
    let Expr::Literal(datafusion::scalar::ScalarValue::UInt32(Some(table_id)), _) =
        binary.right.as_ref()
    else {
        return None;
    };
    let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
        return None;
    };
    Some((scan.clone(), filter.predicate.clone(), *table_id))
}

/// The scan projection that reads `fields` followed by the scan's non-field columns: the region scan
/// requires the requested field sequence to match its projection exactly, so a field column `fields`
/// does not name is dropped rather than read beside the selection.
fn field_first_projection(
    scan: &datafusion::logical_expr::TableScan,
    fields: &[String],
    table_fields: &[String],
) -> Option<Vec<usize>> {
    let source_schema = scan.source.schema();
    let mut projection = fields
        .iter()
        .map(|field| source_schema.index_of(field).ok())
        .collect::<Option<Vec<_>>>()?;
    let read_indices = scan
        .projection
        .clone()
        .unwrap_or_else(|| (0..source_schema.fields().len()).collect());
    for index in read_indices {
        let is_field = table_fields
            .iter()
            .any(|field| field == source_schema.field(index).name());
        if !is_field && !projection.contains(&index) {
            projection.push(index);
        }
    }
    Some(projection)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use std::time::{Duration, UNIX_EPOCH};

    use datafusion::arrow::datatypes::TimeUnit as ArrowTimeUnit;
    use datafusion::physical_plan::ExecutionPlan;
    use datatypes::series::SeriesOrdering;
    use datatypes::series::samples::{FieldSpec, SeriesSchema};
    use promql::native::plan::{
        NativeExpr, NativeNode, NativeTree, fused_output_tags, reads_across_series,
    };
    use promql::native::segment::{cut_segments, independent_scan_pair, region_local_segment};
    use session::context::QueryContextBuilder;

    use super::{
        ArrowDataType, FieldKind, METRIC_NAME, NATIVE_PROMQL_EXTENSION_KEY, NativeType,
        PromPlanner, collect_selectors_with_set_operations, fused_output_schema,
        native_promql_requested, native_promql_resolved, native_raw_plan_bounds_region_reads,
        scan_time_filter,
    };

    /// The switch resolves from the two sources planning reads: what the query states (a request
    /// value over the session `SET` it inherits), and the engine default when it states nothing.
    /// The frontend reads the same resolver before a plan exists, so a query that never asks for
    /// the route is not bounded for discovery and one that does is.
    #[test]
    fn the_route_switch_resolves_over_the_engine_default() {
        const KEY: &str = "query.experimental_native_promql";
        for (engine_default, session, request, resolved) in [
            // Nothing is stated, so the engine default answers.
            (false, None, None, false),
            (true, None, None, true),
            // A session `SET` states it, and a request value outranks it in both directions.
            (false, Some("true"), None, true),
            (true, Some("false"), None, false),
            (false, Some("false"), Some("true"), true),
            (true, Some("true"), Some("false"), false),
            // The value is compared literally, as planning compares it.
            (false, None, Some("TRUE"), true),
        ] {
            let mut ctx = QueryContextBuilder::default().build();
            if let Some(value) = session {
                ctx.configuration_parameter()
                    .set_query_option(KEY, value)
                    .unwrap();
            }
            if let Some(value) = request {
                ctx.set_extension(KEY.to_string(), value.to_string());
            }
            assert_eq!(
                resolved,
                native_promql_resolved(&Arc::new(ctx), engine_default).unwrap(),
                "engine={engine_default}, session={session:?}, request={request:?}"
            );
        }
    }

    #[test]
    fn native_raw_region_read_budget_needs_the_native_topology() {
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "ts",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]));
        let scan = || {
            Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                schema.clone(),
            )) as Arc<dyn ExecutionPlan>
        };

        // No `FusedSeriesExec`: nothing here reads regions the way the budget assumes.
        assert!(!native_raw_plan_bounds_region_reads(&scan()));
        // A union drains its inputs one after another, so a body budget could stall it.
        let union = datafusion::physical_plan::union::UnionExec::try_new(vec![scan(), scan()])
            .expect("two inputs");
        assert!(!native_raw_plan_bounds_region_reads(&union));
    }

    fn compiled_test_tree(query: &str) -> NativeTree {
        compiled_test_tree_with_fields(query, &["v0"])
    }

    fn compiled_test_tree_with_fields(query: &str, fields: &[&str]) -> NativeTree {
        let statement = promql_parser::parser::EvalStmt {
            expr: promql_parser::parser::parse(query).unwrap(),
            start: UNIX_EPOCH,
            end: UNIX_EPOCH + Duration::from_secs(10),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(5),
        };
        let schema = Arc::new(SeriesSchema {
            fields: fields
                .iter()
                .map(|name| FieldSpec {
                    name: (*name).into(),
                })
                .collect::<Vec<_>>()
                .into(),
            eval_grid: None,
        });
        crate::promql::native_compile::compile_selectors(
            &statement,
            &|_| Ok(Arc::clone(&schema)),
            SeriesOrdering::KeyThenTime,
            Some(FieldKind::Float),
        )
        .unwrap()
        .tree
    }

    fn input_sources(root: &NativeNode) -> Vec<usize> {
        root.inputs()
            .into_iter()
            .map(|input| input.source_index)
            .collect()
    }

    /// The selectors `query` names, in the order the compiler binds them.
    fn collected_selectors(query: &str) -> Vec<String> {
        let expr = promql_parser::parser::parse(query).expect("the query parses");
        let statement = promql_parser::parser::EvalStmt {
            expr: expr.clone(),
            start: UNIX_EPOCH,
            end: UNIX_EPOCH + Duration::from_secs(10),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(5),
        };
        let mut selectors = Vec::new();
        assert!(collect_selectors_with_set_operations(
            &statement,
            &expr,
            &mut selectors,
            &mut Vec::new(),
            &mut Vec::new(),
        ));
        selectors
            .iter()
            .map(|selector| selector.name.clone().unwrap_or_default())
            .collect()
    }

    /// The metric names the compiler binds selectors to, in the order it binds them.
    fn compiled_selector_order(query: &str) -> Vec<String> {
        let statement = promql_parser::parser::EvalStmt {
            expr: promql_parser::parser::parse(query).expect("the query parses"),
            start: UNIX_EPOCH,
            end: UNIX_EPOCH + Duration::from_secs(10),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(5),
        };
        let schema = Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec { name: "v0".into() }]),
            eval_grid: None,
        });
        let bound = std::cell::RefCell::new(Vec::new());
        crate::promql::native_compile::compile_selectors(
            &statement,
            &|requirement| {
                bound
                    .borrow_mut()
                    .push(requirement.metric.clone().unwrap_or_default());
                Ok(Arc::clone(&schema))
            },
            SeriesOrdering::KeyThenTime,
            Some(FieldKind::Float),
        )
        .expect("the compiler binds every selector of this query");
        bound.into_inner()
    }

    #[test]
    fn selector_walk_keeps_plain_selector_identity() {
        for (query, expected) in [
            ("timestamp((x @ 2 offset -1s))", vec!["x"]),
            ("abs(timestamp(x @ 2 offset -1s))", vec!["x"]),
            ("timestamp(x @ start() offset 1s)", vec!["x"]),
            ("timestamp(x @ end() offset -1s)", vec!["x"]),
            (
                "timestamp(x @ 2 offset 1s) + y @ 2 offset 1s",
                vec!["x", "y"],
            ),
        ] {
            assert_eq!(collected_selectors(query), expected, "{query}");
        }
    }

    #[test]
    fn collect_selectors_descends_into_aggregate_inputs() {
        for query in [
            "sum(x)",
            "sum by (job) (x)",
            "sum without (instance) (rate(x[5m]))",
        ] {
            assert_eq!(collected_selectors(query), vec!["x"], "{query}");
        }
        // A parameter is an expression of its own, and the compiler compiles the input before it,
        // so a parameter that reads a selector is a second source bound after the input. The order
        // here is that binding order, which is the one the planner prepares its scans in.
        for (query, expected) in [
            ("topk(scalar(a), b)", vec!["b", "a"]),
            ("bottomk(scalar(a), b)", vec!["b", "a"]),
            // A literal parameter and a label parameter contribute no selector at all.
            ("topk(3, b)", vec!["b"]),
            ("count_values(\"x\", b)", vec!["b"]),
            (
                "histogram_quantile(scalar(a), sum by (le) (rate(h[5m])))",
                vec!["h", "a"],
            ),
            (
                "histogram_fraction(scalar(a), scalar(b), sum by (le) (rate(h[5m])))",
                vec!["h", "a", "b"],
            ),
        ] {
            assert_eq!(collected_selectors(query), expected, "{query}");
            // The walk's contract is the compiler's binding order, so the two are compared rather
            // than kept in step by hand.
            assert_eq!(
                collected_selectors(query),
                compiled_selector_order(query),
                "{query}: the walk and the compiler must bind the same selectors in the same order"
            );
        }
    }

    /// The compiler retains both source indices for independent selector occurrences.
    #[test]
    fn independent_scan_pair_keeps_both_numbered_occurrences() {
        for query in [
            "x + on(host) x",
            "x - (x * 2)",
            "rate(x[5s]) + rate(x[10s] offset 2s)",
            "x == on(host) x",
            "x > bool x",
            "2 * (x != on(host) x)",
            "x + on() x",
            "2 * (x > on() x)",
            "x + ignoring(host) x",
            "x * on(host) group_left x",
            "x * on(host) group_right x",
        ] {
            let tree = compiled_test_tree(query);
            assert_eq!(input_sources(tree.root()), vec![0, 1], "{query}");
            assert!(independent_scan_pair(tree.root()), "{query}");
        }
        assert!(!independent_scan_pair(
            compiled_test_tree("sum(x) + x").root()
        ));
    }

    #[test]
    fn independent_scan_pair_admits_nested_matches() {
        for query in [
            "x + y + z",
            "(x - y) / on(host) z",
            "x / on(host) y * on(host) z",
            "abs(x - y) + 2 * z",
            "(x and y) or z",
            "(x + y) unless on(host) z",
            "(x == on(host) y) + z",
            "x > bool y + z",
            "(x * on(host) group_left y) + z",
            "(x * on(host) group_right y) + z",
            "(x + on() y) + z",
            "(x > on() y) + z",
        ] {
            let tree = compiled_test_tree(query);
            assert_eq!(input_sources(tree.root()), vec![0, 1, 2], "{query}");
            assert!(independent_scan_pair(tree.root()), "{query}");
        }
        assert!(!independent_scan_pair(
            compiled_test_tree("x + y + sum(z)").root()
        ));
    }

    #[test]
    fn match_output_tags_follow_promql_vector_matching() {
        let tags = vec!["host".to_string(), "kind".to_string()];
        let sources = [tags.clone(), tags.clone()];
        let on = compiled_test_tree("x + on(host) x");
        assert_eq!(
            Some(vec!["host".to_string()]),
            fused_output_tags(on.root(), &sources)
        );
        let ignoring = compiled_test_tree("x + x");
        assert_eq!(
            Some(tags.clone()),
            fused_output_tags(ignoring.root(), &sources)
        );
        let empty_on = compiled_test_tree("x + on() x");
        assert_eq!(Some(vec![]), fused_output_tags(empty_on.root(), &sources));

        // Two tables with different tags: the left side's labels pass through a wrapper and a
        // match, and `or` adds the labels only the right side carries.
        let sources = [
            vec!["host".to_string(), "kind".to_string()],
            vec!["host".to_string(), "zone".to_string()],
        ];
        let wrapped = compiled_test_tree("100 * (1 - x / on(host) y)");
        assert_eq!(
            Some(vec!["host".to_string()]),
            fused_output_tags(wrapped.root(), &sources)
        );
        let and = compiled_test_tree("x and on(host) y");
        assert_eq!(
            Some(sources[0].clone()),
            fused_output_tags(and.root(), &sources)
        );
        let or = compiled_test_tree("x or y");
        // `or` reports the series of both sides, so it reports each row's own name as well.
        assert_eq!(
            Some(vec![
                "host".to_string(),
                "kind".to_string(),
                "zone".to_string(),
                "__name__".to_string()
            ]),
            fused_output_tags(or.root(), &sources)
        );
        // An unmatched right series answers with its own matching labels under a left fill.
        let fill = compiled_test_tree("x + fill_left(0) y");
        assert_eq!(
            Some(vec![
                "host".to_string(),
                "kind".to_string(),
                "zone".to_string()
            ]),
            fused_output_tags(fill.root(), &sources)
        );
        let fill_on = compiled_test_tree("x + on(host) fill(0) y");
        assert_eq!(
            Some(vec!["host".to_string()]),
            fused_output_tags(fill_on.root(), &sources)
        );
        // Group modifiers retain the many-side labels and copy declared labels from the one side.
        let group_sources = [
            vec![
                "cluster".into(),
                "namespace".into(),
                "pod".into(),
                "container".into(),
            ],
            vec![
                "cluster".into(),
                "namespace".into(),
                "pod".into(),
                "workload".into(),
                "workload_type".into(),
            ],
        ];
        let group_left = compiled_test_tree(
            "x * on(cluster, namespace, pod) group_left(workload, workload_type) y",
        );
        assert_eq!(
            Some(
                vec![
                    "cluster",
                    "namespace",
                    "pod",
                    "container",
                    "workload",
                    "workload_type"
                ]
                .into_iter()
                .map(String::from)
                .collect()
            ),
            fused_output_tags(group_left.root(), &group_sources)
        );
        let group_right =
            compiled_test_tree("x * on(cluster, namespace, pod) group_right(container) y");
        assert_eq!(
            Some(
                vec![
                    "cluster",
                    "namespace",
                    "pod",
                    "workload",
                    "workload_type",
                    "container"
                ]
                .into_iter()
                .map(String::from)
                .collect()
            ),
            fused_output_tags(group_right.root(), &group_sources)
        );
        for query in [
            "x * on() group_left(workload) y",
            "x * on() group_right(container) y",
        ] {
            let tree = compiled_test_tree(query);
            let expected = if query.contains("group_left") {
                vec!["cluster", "namespace", "pod", "container", "workload"]
            } else {
                vec![
                    "cluster",
                    "namespace",
                    "pod",
                    "workload",
                    "workload_type",
                    "container",
                ]
            };
            let expected = Some(expected.into_iter().map(String::from).collect());
            assert_eq!(expected, fused_output_tags(tree.root(), &group_sources));
        }
        // An outer match narrows the labels the inner one already narrowed.
        let sources = [
            vec!["host".to_string(), "kind".to_string(), "zone".to_string()],
            vec!["host".to_string(), "kind".to_string()],
            vec!["host".to_string(), "az".to_string()],
        ];
        for (query, expected) in [
            ("(x - y) / on(host) z", vec!["host"]),
            ("x + ignoring(zone) y + ignoring(kind) z", vec!["host"]),
            // `or` reports the series of both sides, so each row's own name comes with them.
            (
                "x / on(host, kind) y or z",
                vec!["host", "kind", "az", "__name__"],
            ),
        ] {
            assert_eq!(
                Some(expected.into_iter().map(String::from).collect::<Vec<_>>()),
                fused_output_tags(compiled_test_tree(query).root(), &sources),
                "{query}"
            );
        }
        // An aggregate reports the grouping labels its input carries: `by` keeps exactly those, and
        // `without` keeps the rest and drops the metric name. `x` is bound to the three tag columns
        // below, so `without (instance)` keeps all three: `instance` is not one of them.
        for (query, expected) in [
            ("sum by (host) (x)", vec!["host"]),
            ("sum without (instance) (x)", vec!["host", "kind", "zone"]),
            ("sum(x)", Vec::new()),
        ] {
            let aggregate = compiled_test_tree(query);
            assert_eq!(
                Some(expected.into_iter().map(String::from).collect::<Vec<_>>()),
                fused_output_tags(aggregate.root(), &sources),
                "{query}"
            );
        }
        // Whole-vector operators that retain series keep the input labels, while `absent` derives
        // its output names from the compiler-bound label set and `count_values` adds its value tag.
        let hostname_source = [vec!["hostname".to_string()]];
        for query in [
            "topk(10, sum by (hostname) (rate(x[5m])))",
            "bottomk(10, sum by (hostname) (rate(x[5m])))",
            "limitk(10, sum by (hostname) (rate(x[5m])))",
            "limit_ratio(0.5, sum by (hostname) (rate(x[5m])))",
            "sort(sum by (hostname) (rate(x[5m])))",
        ] {
            assert_eq!(
                Some(vec!["hostname".to_string()]),
                fused_output_tags(compiled_test_tree(query).root(), &hostname_source),
                "{query}"
            );
        }
        let absent = compiled_test_tree("absent(x{host=\"a\", job=\"b\"})");
        assert_eq!(
            Some(vec!["host".to_string(), "job".to_string()]),
            fused_output_tags(absent.root(), &sources)
        );
        // A per-point `k` keeps the input's labels too: it selects the same series the bound form
        // selects, so it reports the same set. Its parameter reads a source of its own, so this
        // tree binds two.
        assert_eq!(
            Some(vec!["hostname".to_string()]),
            fused_output_tags(
                compiled_test_tree("topk(scalar(x), sum by (hostname) (rate(x[5m])))").root(),
                &[vec!["hostname".to_string()], vec!["hostname".to_string()]],
            ),
            "a per-point k reports its input's labels"
        );
        let count_values =
            compiled_test_tree("count_values by (host) (\"sample\", sum by (host) (x))");
        assert_eq!(
            Some(vec!["host".to_string(), "sample".to_string()]),
            fused_output_tags(count_values.root(), &sources)
        );
        // A destination already present in the grouping is reported once, not duplicated.
        let count_values = compiled_test_tree("count_values by (host) (\"host\", x)");
        assert_eq!(
            Some(vec!["host".to_string()]),
            fused_output_tags(count_values.root(), &sources)
        );
        // Selecting some series keeps each one's own labels, whatever the grouping was.
        let topk = compiled_test_tree("topk(1, x)");
        assert_eq!(
            Some(sources[0].clone()),
            fused_output_tags(topk.root(), &sources),
            "topk keeps the labels of the series it selects"
        );
        for query in [
            r#"label_replace(x, "dst", "$1", "src", "(.*)")"#,
            r#"label_join(x, "dst", "-", "src", "src")"#,
        ] {
            let rewrite = compiled_test_tree(query);
            assert_eq!(
                Some(
                    vec!["host", "kind", "zone", "dst"]
                        .into_iter()
                        .map(String::from)
                        .collect()
                ),
                fused_output_tags(rewrite.root(), &sources),
                "{query}"
            );
        }
    }

    /// Pins the placement flip the name-preserving window unification caused. The inner window of a
    /// subquery over an evaluated selector now answers `Some(true)`, so the outer window does not
    /// read across series and both are region-local. While the inner window answered `Some(false)`
    /// the outer one crossed series and was placed on the frontend above the `MergeScan`; a
    /// regression in that unification shows up here as a frontend placement.
    #[test]
    fn nested_name_keeping_windows_are_region_local() {
        let tree = compiled_test_tree("max_over_time(last_over_time(some_metric[5m:1m])[10m:1m])");
        assert!(
            !reads_across_series(tree.root()),
            "nested name-keeping windows answer one series per label set"
        );
        assert!(
            region_local_segment(tree.root()),
            "the dist analyzer must place the nested windows region-side"
        );
    }

    #[test]
    fn recursive_segmentation_rewrites_nested_cuts_with_dense_inputs() {
        let tree = compiled_test_tree("sum(abs(rate(x[1m])))");
        let segment = cut_segments(tree.root(), true);
        assert!(!segment.cut.is_empty());
        assert_eq!(segment.cut.len(), 1);
        assert_eq!(vec![0], input_sources(&segment.cut[0]));
    }

    #[test]
    fn regional_placement_turns_proven_instant_prefixes_into_evaluated_cuts() {
        use promql::native::segment::{SelectorRoute, regional_placement};

        for query in ["quantile(0.9, x)", "sum(topk(1, x))"] {
            let tree = compiled_test_tree(query);
            let routes = [SelectorRoute {
                whole_series: true,
                keys_survive_metadata_drop: true,
                named_bare_scan: true,
                ..Default::default()
            }];
            let placement = regional_placement(&tree, &routes, &[], true)
                .unwrap()
                .unwrap_or_else(|| panic!("`{query}` has a proven instant prefix"));
            assert!(
                !placement.at_root(),
                "`{query}` cuts its instant prefix as a regional producer and gathers above it"
            );
        }
    }

    #[test]
    fn segmentation_leaves_a_data_free_only_candidate_unchanged() {
        for query in ["sum(vector(1))", "sum(abs(vector(1)))"] {
            let tree = compiled_test_tree(query);
            let segment = cut_segments(tree.root(), false);
            assert!(segment.sources.is_empty(), "{query}");
            assert!(segment.cut.is_empty(), "{query}");
            assert_eq!(
                tree.to_string(),
                NativeTree::try_new(segment.node).unwrap().to_string(),
                "{query}"
            );
        }
    }

    #[test]
    fn group_left_copies_included_labels_into_output_tags() {
        let sources = [
            vec!["pod".into(), "workload".into()],
            vec!["pod".into(), "container".into()],
        ];
        let tree = compiled_test_tree("x * on(pod) group_left(container) y");
        assert_eq!(
            Some(vec!["pod".into(), "workload".into(), "container".into()]),
            fused_output_tags(tree.root(), &sources)
        );
    }

    #[test]
    fn output_tags_without_grouping_drops_metric_name() {
        let sources = [vec![
            "instance".to_string(),
            METRIC_NAME.to_string(),
            "job".to_string(),
        ]];

        let sum = compiled_test_tree("sum without (instance) (x)");
        assert_eq!(
            Some(vec!["job".to_string()]),
            fused_output_tags(sum.root(), &sources)
        );

        let count_values = compiled_test_tree("count_values without (instance) (\"sample\", x)");
        assert_eq!(
            Some(vec!["job".to_string(), "sample".to_string()]),
            fused_output_tags(count_values.root(), &sources)
        );

        let count_values =
            compiled_test_tree("count_values without (sample, instance) (\"sample\", x)");
        assert_eq!(
            Some(vec!["job".to_string()]),
            fused_output_tags(count_values.root(), &sources)
        );
    }

    /// A rows layout declares the per-row name column, and only a rows layout does.
    ///
    /// The walk is the authority on the name's values - it keeps it exactly where the operator
    /// keeps it - so the column it is read from has to exist whether the walk kept the name or
    /// dropped it.
    #[test]
    fn rows_layouts_declare_the_name_column() {
        let one = || vec![vec!["host".to_string()]];
        let two = || vec![vec!["host".to_string()], vec!["host".to_string()]];
        for (query, sources) in [
            ("x", one()),
            ("abs(x)", one()),
            ("rate(x[5m])", one()),
            ("sum(x)", one()),
            // A set operation binds one source per occurrence.
            ("x or y", two()),
        ] {
            let tree = compiled_test_tree(query);
            let schema =
                PromPlanner::fused_root_schema(query, &tree, &sources, "ts", FieldKind::Float)
                    .unwrap()
                    .unwrap_or_else(|| panic!("{query}: a samples root declares a rows layout"));
            let names = schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>();
            assert_eq!(Some(&METRIC_NAME), names.last(), "{query}: {names:?}");
            assert_eq!(
                1,
                names.iter().filter(|name| **name == METRIC_NAME).count(),
                "{query}: one name column: {names:?}"
            );
            let name = schema.field_with_unqualified_name(METRIC_NAME).unwrap();
            assert!(
                datatypes::schema::is_metric_name_field(name),
                "{query}: the column is the layout's name column"
            );
            assert_eq!(ArrowDataType::Utf8, *name.data_type(), "{query}");
        }
        let scalar = compiled_test_tree("1 + 2");
        let schema = PromPlanner::fused_root_schema("1 + 2", &scalar, &[], "ts", FieldKind::Float)
            .unwrap()
            .unwrap();
        assert_eq!(
            // A scalar root declares no name column, and its one value is named after the
            // expression, as every other rows layout names its values.
            vec!["ts", "1 + 2"],
            schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>()
        );
    }

    /// A label set that already names the metric keeps the one column it has.
    #[test]
    fn a_present_name_tag_is_not_declared_twice() {
        let sources = [vec!["host".to_string(), METRIC_NAME.to_string()]];
        let tree = compiled_test_tree("x");
        let schema = PromPlanner::fused_root_schema("x", &tree, &sources, "ts", FieldKind::Float)
            .unwrap()
            .unwrap();
        assert_eq!(
            vec!["ts", "x", "host", METRIC_NAME],
            schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>()
        );
    }

    /// The value columns are named after the expression, so a tree whose own field is named
    /// `__name__` still publishes that value under the expression's name - the name column is the
    /// layout's own. A time index of that name collides with it, which is no layout to publish.
    #[test]
    fn a_time_index_named_after_the_metric_name_collides() {
        let sources = [vec!["host".to_string()]];
        // The field is renamed by the expression, so it no longer stands where the name column is.
        let tree = compiled_test_tree_with_fields("x", &[METRIC_NAME]);
        let schema = PromPlanner::fused_root_schema("x", &tree, &sources, "ts", FieldKind::Float)
            .unwrap()
            .unwrap_or_else(|| panic!("the value is named after the expression"));
        assert_eq!(
            vec!["ts", "x", "host", METRIC_NAME],
            schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>()
        );
        let tree = compiled_test_tree("x");
        assert!(
            PromPlanner::fused_root_schema("x", &tree, &sources, METRIC_NAME, FieldKind::Float)
                .unwrap()
                .is_none(),
            "a time index named after the metric collides with the name column"
        );
    }

    /// A `__name__` rewrite publishes a name column, canonicalizes the complete runtime label set,
    /// and leaves the name dropped wherever a kernel computes a value of its own.
    #[test]
    fn name_rewrite_publishes_a_column_and_is_canonicalized() {
        let columns = [vec!["host".to_string(), "kind".to_string()]];
        let runtime = [vec![
            "host".to_string(),
            "kind".to_string(),
            METRIC_NAME.to_string(),
        ]];
        let tree =
            compiled_test_tree(r#"label_replace(x, "__name__", "same", "__name__", "(.*)")"#);
        assert_eq!(
            Some(vec!["host".into(), "kind".into(), METRIC_NAME.into()]),
            fused_output_tags(tree.root(), &columns),
            "a written name is a column the output publishes"
        );
        let collected = promql::native::canonicalize::merge_label_rewrites(&tree, &runtime, &[])
            .expect("the pass produces a legal tree");
        assert!(
            matches!(collected.root().expr, NativeExpr::Merge { .. }),
            "a name rewrite writes an existing runtime label: {collected}"
        );
        assert_eq!(
            fused_output_tags(tree.root(), &columns),
            fused_output_tags(collected.root(), &columns),
            "collecting the pieces does not change the columns"
        );

        // A delete-only rewrite over a scan whose columns carry no name publishes none.
        let deleted = compiled_test_tree(r#"label_replace(x, "__name__", "", "__name__", "(.*)")"#);
        assert_eq!(
            Some(vec!["host".into(), "kind".into()]),
            fused_output_tags(deleted.root(), &columns)
        );

        // A kernel that computes a value of its own drops the name a rewrite below it wrote.
        for query in [
            r#"abs(label_replace(x, "__name__", "same", "__name__", "(.*)"))"#,
            r#"histogram_count(label_replace(x, "__name__", "same", "__name__", "(.*)"))"#,
            r#"timestamp(label_replace(x, "__name__", "same", "__name__", "(.*)"))"#,
            r#"sum(label_replace(x, "__name__", "same", "__name__", "(.*)"))"#,
        ] {
            let tree = compiled_test_tree(query);
            let tags = fused_output_tags(tree.root(), &columns)
                .unwrap_or_else(|| panic!("{query} derives its columns"));
            assert!(
                !tags.iter().any(|tag| tag == METRIC_NAME),
                "{query}: {tags:?}"
            );
        }
    }

    /// A name write is collected even above a kernel that dropped the name: the scan below it can
    /// still hold several metrics whose ordinary labels are equal, so writing one name can fold
    /// them into one identity. The output still publishes the written name.
    #[test]
    fn a_name_rewrite_above_a_dropped_name_is_collected() {
        let runtime = [vec![
            "host".to_string(),
            "kind".to_string(),
            METRIC_NAME.to_string(),
        ]];
        let tree =
            compiled_test_tree(r#"label_replace(abs(x), "__name__", "same", "missing", "(.*)")"#);
        let collected = promql::native::canonicalize::merge_label_rewrites(&tree, &runtime, &[])
            .expect("the pass produces a legal tree");
        assert!(
            matches!(collected.root().expr, NativeExpr::Merge { .. }),
            "the merge sits above the name rewrite: {collected}"
        );
        assert_eq!(
            2,
            collected.to_string().matches("Merge").count(),
            "the name rewrite and the name drop below it are each collected: {collected}"
        );
        // The rewrite writes a name over a dropped one, so the output publishes a name column.
        assert_eq!(
            Some(vec!["host".into(), "kind".into(), METRIC_NAME.into()]),
            fused_output_tags(collected.root(), &[vec!["host".into(), "kind".into()]])
        );

        // A fresh ordinary destination above the same kernel is still uncollected: no scan can
        // carry an ordinary label it does not declare.
        let fresh = compiled_test_tree(r#"label_replace(abs(x), "dst", "$1", "host", "(.*)")"#);
        let collected = promql::native::canonicalize::merge_label_rewrites(&fresh, &runtime, &[])
            .expect("the pass produces a legal tree");
        assert_eq!(
            1,
            collected.to_string().matches("Merge").count(),
            "the fresh ordinary destination adds no collection of its own, and `abs` keeps the one \
             its name drop needs: {collected}"
        );
    }

    #[test]
    fn group_right_copies_included_labels_into_output_tags() {
        let sources = [
            vec!["pod".into(), "container".into()],
            vec!["pod".into(), "workload".into()],
        ];
        let tree = compiled_test_tree("x * on(pod) group_right(container) y");
        assert_eq!(
            Some(vec!["pod".into(), "workload".into(), "container".into()]),
            fused_output_tags(tree.root(), &sources)
        );
    }

    /// `group_left(__name__)` copies the one side's name onto an arithmetic result: the operation
    /// drops the name before it copies an included label, so the copied name is a column. A one
    /// side without a name cannot provide one, so the column leaves the set.
    #[test]
    fn an_included_metric_name_is_an_output_column() {
        let sources = [
            vec!["host".to_string()],
            vec!["host".to_string(), METRIC_NAME.to_string()],
        ];
        let included = compiled_test_tree(
            r#"x * on(host) group_left(__name__) label_replace(y, "__name__", "renamed", "__name__", "(.*)")"#,
        );
        assert_eq!(
            Some(vec!["host".to_string(), METRIC_NAME.to_string()]),
            fused_output_tags(included.root(), &sources)
        );
        let unnamed = compiled_test_tree(r#"x * on(host) group_left(__name__) y"#);
        assert_eq!(
            Some(vec!["host".to_string()]),
            fused_output_tags(
                unnamed.root(),
                &[vec!["host".to_string()], vec!["host".to_string()]]
            )
        );
    }

    #[test]
    fn numeric_aggregate_projection_keeps_grouping_tags_and_value_schema() {
        let sources = [vec![
            "host".to_string(),
            "kind".to_string(),
            "zone".to_string(),
        ]];
        for query in [
            "sum by (host, zone) ((x))",
            "min by (host, zone) ((x))",
            "max without (kind) ((x))",
        ] {
            let tree = compiled_test_tree(query);
            let NativeType::Samples(schema) = &tree.root().output else {
                panic!("{query} must produce evaluated samples");
            };
            assert_eq!(1, schema.fields.len(), "{query}");
            assert_eq!("v0", schema.fields[0].name.as_ref(), "{query}");
            let tags = fused_output_tags(tree.root(), &sources).unwrap();
            assert_eq!(
                vec!["host", "zone"],
                tags.iter().map(String::as_str).collect::<Vec<_>>(),
                "{query}"
            );
        }

        let tree = compiled_test_tree_with_fields("sum by (zone, host) ((x))", &["v0", "v1"]);
        let NativeType::Samples(schema) = &tree.root().output else {
            panic!("multi-field aggregate must produce evaluated samples");
        };
        assert_eq!(
            vec!["v0", "v1"],
            schema
                .fields
                .iter()
                .map(|field| field.name.as_ref())
                .collect::<Vec<_>>()
        );
        let expression = "sum by (zone, host) ((x))";
        let output = fused_output_schema(
            expression,
            &["v0".to_string(), "v1".to_string()],
            &["zone".to_string(), "host".to_string()],
            "ts",
            FieldKind::Float,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            vec![
                "ts".to_string(),
                format!("{expression}.v0"),
                format!("{expression}.v1"),
                "zone".to_string(),
                "host".to_string(),
            ],
            output
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            *output.field(0).data_type()
        );
        assert_eq!(ArrowDataType::Float64, *output.field(1).data_type());
        assert_eq!(ArrowDataType::Float64, *output.field(2).data_type());
        assert_eq!(ArrowDataType::Utf8, *output.field(3).data_type());
        assert_eq!(ArrowDataType::Utf8, *output.field(4).data_type());
    }

    #[test]
    fn histogram_quantile_output_tags_drop_bucket_and_metadata_labels() {
        let sources = [vec![
            "le".to_string(),
            "__name__".to_string(),
            "__type__".to_string(),
            "__unit__".to_string(),
            "job".to_string(),
        ]];
        let tree = compiled_test_tree("histogram_quantile(0.9, x)");
        assert_eq!(
            Some(vec!["job".to_string()]),
            fused_output_tags(tree.root(), &sources)
        );
    }

    /// A map that only computes values passes its input's labels through unchanged.
    #[test]
    fn match_output_tags_pass_through_pointwise_math() {
        let sources = [vec!["host".to_string(), "kind".to_string()]];
        let tree = compiled_test_tree("abs(x) * 2");
        assert_eq!(
            Some(vec!["host".to_string(), "kind".to_string()]),
            fused_output_tags(tree.root(), &sources)
        );
    }

    #[test]
    fn millisecond_scan_bounds_preserve_open_closed_and_maximum_edges() {
        let inclusive = scan_time_filter(0, 10, true, "ts", ArrowTimeUnit::Millisecond).to_string();
        assert!(inclusive.contains(">="), "{inclusive}");
        assert!(inclusive.contains("<="), "{inclusive}");

        let exclusive =
            scan_time_filter(0, 10, false, "ts", ArrowTimeUnit::Millisecond).to_string();
        assert!(exclusive.contains("> "), "{exclusive}");
        assert!(!exclusive.contains(">="), "{exclusive}");
        assert!(exclusive.contains("<="), "{exclusive}");

        let maximum = scan_time_filter(i64::MAX, i64::MAX, false, "ts", ArrowTimeUnit::Millisecond)
            .to_string();
        assert!(maximum.contains("> "), "{maximum}");
        assert!(!maximum.contains(">="), "{maximum}");
        assert!(maximum.contains("<="), "{maximum}");
    }

    #[test]
    fn native_promql_requested_is_false_when_extension_is_absent() {
        let query_ctx = Arc::new(QueryContextBuilder::default().build());

        assert!(!native_promql_requested(&query_ctx));
    }

    #[test]
    fn native_promql_requested_accepts_true_case_insensitively() {
        for value in ["true", "TRUE", "TrUe"] {
            let query_ctx = Arc::new(
                QueryContextBuilder::default()
                    .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), value.to_string())
                    .build(),
            );

            assert!(native_promql_requested(&query_ctx), "value: {value}");
        }
    }

    #[test]
    fn native_promql_requested_rejects_false_values() {
        for value in ["false", "FALSE", "False"] {
            let query_ctx = Arc::new(
                QueryContextBuilder::default()
                    .set_extension(NATIVE_PROMQL_EXTENSION_KEY.to_string(), value.to_string())
                    .build(),
            );

            assert!(!native_promql_requested(&query_ctx), "value: {value:?}");
        }
    }
}
