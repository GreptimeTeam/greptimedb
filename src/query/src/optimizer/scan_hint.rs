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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use api::v1::SemanticType;
use arrow_schema::SortOptions;
use common_function::aggrs::aggr_wrapper::{
    aggr_state_func_name, classify_builtin_stat_aggr, get_aggr_func,
};
use common_recordbatch::OrderOption;
use common_recordbatch::filter::SimpleFilterEvaluator;
use common_time::range::TimestampRange;
use common_time::timestamp::TimeUnit as CommonTimeUnit;
use datafusion::datasource::{DefaultTableSource, provider_as_source};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeRewriter};
use datafusion_common::{Column, ExprSchema, Result};
use datafusion_expr::expr::{NullTreatment, Sort};
use datafusion_expr::{Aggregate, Expr, Filter, LogicalPlan, Operator, TableScan, utils};
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};
use datatypes::arrow::datatypes::{DataType, TimeUnit as ArrowTimeUnit};
use datatypes::schema::{FulltextBackend, STRING_DICTIONARY_TYPE};
use promql::extension_plan::{
    FusedSeries, InstantManipulate, RawSeriesSource, SeriesDivide, SeriesNormalize,
};
use promql::native::plan::{AggregateStage, InstantValue, NativeExpr};
use promql::raw_time::RawTimeUnit;
use store_api::metadata::RegionMetadata;
use store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME;
use store_api::storage::{
    ColumnStatFlags, MetadataAggrHint, StatAggrKind, TimeSeriesDistribution, TimeSeriesRowSelector,
    TimeTopK,
};
use table::predicate::{build_time_range_predicate, implied_time_range_from_exprs};

use crate::dummy_catalog::DummyTableProvider;
use crate::optimizer::apply_scan_type_hint;
use crate::optimizer::json_type_concretize::json_dictionary_hint;

/// This rule will traverse the plan to collect necessary hints for leaf
/// table scan node and set them in [`ScanRequest`]. Hints include:
/// - the nearest order requirement to the leaf table scan node as ordering hint.
/// - the group by columns when all aggregate functions are `last_value` as
///   time series row selector hint.
/// - the per-series distribution when the leaf table scan node is the input of a
///   [`FusedSeries`] or [`RawSeriesSource`] node, which read the raw series frames a
///   region only packs for that distribution.
///
/// [`ScanRequest`]: store_api::storage::ScanRequest
#[derive(Debug)]
pub struct ScanHintRule;

impl OptimizerRule for ScanHintRule {
    fn name(&self) -> &str {
        "ScanHintRule"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        Self::optimize(plan)
    }
}

/// A filter over a scan, `[empty projection] -> filter -> [projection] ->
/// scan`, whose conjuncts include `matches_term` calls, negated calls, and
/// disjunctions of calls, with at least one of them not negated. The
/// projection under the filter may only hold columns and `lower(column)`,
/// which common subexpression elimination extracts from several calls on one
/// column. The engine and the physical rule check the exact shape of each
/// call.
struct TermFilter<'a> {
    filter: &'a Filter,
    scan: &'a TableScan,
    /// Columns the calls read, with the aliases they read through.
    term_columns: HashSet<String>,
    /// Whether the filter has other conjuncts. They neither call
    /// `matches_term` nor read a term column.
    has_others: bool,
}

fn term_filter(input: &LogicalPlan) -> Option<TermFilter<'_>> {
    let input = match input {
        LogicalPlan::Projection(projection) if projection.expr.is_empty() => {
            projection.input.as_ref()
        }
        input => input,
    };
    let LogicalPlan::Filter(filter) = input else {
        return None;
    };
    let mut aliases = HashMap::new();
    let input = match filter.input.as_ref() {
        LogicalPlan::Projection(projection)
            if projection.expr.iter().all(|expr| match expr {
                Expr::Column(_) => true,
                Expr::Alias(alias) => matches!(
                    alias.expr.as_ref(),
                    Expr::ScalarFunction(f)
                        if f.name() == "lower" && matches!(f.args.as_slice(), [Expr::Column(_)])
                ),
                _ => false,
            }) =>
        {
            for expr in &projection.expr {
                if let Expr::Alias(alias) = expr {
                    aliases.insert(alias.name.as_str(), alias.expr.as_ref());
                }
            }
            projection.input.as_ref()
        }
        input => input,
    };
    let LogicalPlan::TableScan(scan) = input else {
        return None;
    };
    let is_term =
        |expr: &Expr| matches!(expr, Expr::ScalarFunction(f) if f.name() == "matches_term");
    let column_names = |expr: &Expr| -> Result<HashSet<String>> {
        let mut columns = HashSet::default();
        utils::expr_to_columns(expr, &mut columns)?;
        let mut names = HashSet::default();
        for column in columns {
            if let Some(aliased) = aliases.get(column.name.as_str()) {
                let mut inner = HashSet::default();
                utils::expr_to_columns(aliased, &mut inner)?;
                names.extend(inner.into_iter().map(|column: Column| column.name));
            }
            names.insert(column.name);
        }
        Ok(names)
    };
    let mut positive = false;
    let mut term_columns = HashSet::default();
    let mut others = Vec::new();
    for expr in utils::split_conjunction(&filter.predicate) {
        let (negated, inner) = match expr {
            Expr::Not(inner) => (true, inner.as_ref()),
            expr => (false, expr),
        };
        if utils::split_binary(inner, Operator::Or)
            .into_iter()
            .all(is_term)
        {
            positive |= !negated;
            term_columns.extend(column_names(inner).ok()?);
        } else {
            others.push(expr);
        }
    }
    if !positive {
        return None;
    }
    for expr in &others {
        if expr.exists(|expr| Ok(is_term(expr))).ok()?
            || !column_names(expr).ok()?.is_disjoint(&term_columns)
        {
            return None;
        }
    }
    Some(TermFilter {
        filter,
        scan,
        term_columns,
        has_others: !others.is_empty(),
    })
}

/// Columns of `predicate` that appear only compared with literals by `=`,
/// `<>`, `IN`, or a null test, the comparisons Arrow evaluates on dictionary
/// values. Returns `None` if the predicate has no such column.
fn literal_compared_columns(predicate: &Expr) -> Option<HashSet<Column>> {
    fn literal(expr: &Expr) -> bool {
        matches!(expr, Expr::Literal(..))
    }
    let mut compared = HashSet::new();
    let mut others = HashSet::new();
    predicate
        .apply(|expr| {
            let column = match expr {
                Expr::BinaryExpr(binary)
                    if matches!(binary.op, Operator::Eq | Operator::NotEq) =>
                {
                    match (binary.left.as_ref(), binary.right.as_ref()) {
                        (Expr::Column(column), other) | (other, Expr::Column(column))
                            if literal(other) =>
                        {
                            Some(column)
                        }
                        _ => None,
                    }
                }
                Expr::InList(in_list) if in_list.list.iter().all(literal) => {
                    match in_list.expr.as_ref() {
                        Expr::Column(column) => Some(column),
                        _ => None,
                    }
                }
                Expr::IsNull(inner) | Expr::IsNotNull(inner) => match inner.as_ref() {
                    Expr::Column(column) => Some(column),
                    _ => None,
                },
                Expr::Column(column) => {
                    others.insert(column.clone());
                    None
                }
                _ => None,
            };
            Ok(match column {
                Some(column) => {
                    compared.insert(column.clone());
                    TreeNodeRecursion::Jump
                }
                None => TreeNodeRecursion::Continue,
            })
        })
        .ok()?;
    compared.retain(|column| !others.contains(column));
    (!compared.is_empty()).then_some(compared)
}

/// Replaces the table scan at the bottom of a single-input chain.
fn replace_scan(plan: &LogicalPlan, scan: LogicalPlan) -> Result<LogicalPlan> {
    if matches!(plan, LogicalPlan::TableScan(_)) {
        return Ok(scan);
    }
    let [input] = plan.inputs()[..] else {
        return datafusion_common::internal_err!("expected a single-input chain above the scan");
    };
    plan.with_new_exprs(plan.expressions(), vec![replace_scan(input, scan)?])
}

impl ScanHintRule {
    fn optimize(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let mut rewriter = ScanHintRewriter::default();
        // The extension's input is included by DataFusion's normal TreeNode
        // rewrite, so this is one scoped recursive walk (subquery expressions
        // are included by the dedicated API as well).
        plan.rewrite_with_subqueries(&mut rewriter)
    }

    fn group_hint<'a>(
        agg: &'a Aggregate,
        scan: &TableScan,
    ) -> Result<Option<(&'a Column, DataType)>> {
        let [group] = agg.group_expr.as_slice() else {
            return Ok(None);
        };
        let group = match group {
            Expr::Alias(alias) => alias.expr.as_ref(),
            expr => expr,
        };
        let Expr::ScalarFunction(marker) = group else {
            return Ok(None);
        };
        if marker.name() != "to_low_cardinality" || !scan.filters.is_empty() || scan.fetch.is_some()
        {
            return Ok(None);
        }
        let [key] = marker.args.as_slice() else {
            return Ok(None);
        };
        let (root, ty) = match key {
            Expr::Column(root)
                if scan
                    .projected_schema
                    .field_from_column(root)?
                    .data_type()
                    .is_string() =>
            {
                (root, STRING_DICTIONARY_TYPE.clone())
            }
            Expr::ScalarFunction(_) => {
                let Some(hint) = json_dictionary_hint(key)? else {
                    return Ok(None);
                };
                hint
            }
            _ => return Ok(None),
        };
        if agg
            .aggr_expr
            .iter()
            .any(|expr| expr.column_refs().contains(root))
        {
            return Ok(None);
        }
        Ok(Some((root, ty)))
    }

    /// Request dictionary keys for grouping directly over a scan. Ungrouped
    /// counts can also request metadata for a filter of only `matches_term` conditions.
    fn set_aggregate_hint(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(mut aggregate) = plan else {
            return Ok(Transformed::no(plan));
        };
        let (scan, term_filtered) = match aggregate.input.as_ref() {
            LogicalPlan::TableScan(scan) => (scan, false),
            input if aggregate.group_expr.is_empty() => {
                match term_filter(input).filter(|term| !term.has_others) {
                    Some(term) => (term.scan, true),
                    None => return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate))),
                }
            }
            _ => return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate))),
        };
        if !aggregate.group_expr.is_empty() {
            let Some((root, ty)) = Self::group_hint(&aggregate, scan)? else {
                return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
            };
            let mut scan = scan.clone();
            let changed = apply_scan_type_hint(&mut scan, |p| {
                p.with_physical_type_hint(root.name.clone(), ty)
            })?;
            if changed {
                aggregate.input = Arc::new(LogicalPlan::TableScan(scan));
            }
            return Ok(Transformed::new_transformed(
                LogicalPlan::Aggregate(aggregate),
                changed,
            ));
        }
        if aggregate.aggr_expr.is_empty() || scan.fetch.is_some() {
            return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
        }
        let Some(source) = scan.source.downcast_ref::<DefaultTableSource>() else {
            return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
        };
        let Some(provider) = source.table_provider.downcast_ref::<DummyTableProvider>() else {
            return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
        };
        if !provider.needs_metadata_aggr_hint() {
            return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
        }
        let metadata = provider.region_metadata();
        let time_index = metadata.time_index_column();
        let time_index_name = &time_index.column_schema.name;
        let mut hint = MetadataAggrHint::default();
        for expr in &aggregate.aggr_expr {
            let Some(function) = get_aggr_func(expr) else {
                return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
            };
            if function.params.distinct
                || function.params.filter.is_some()
                || !function.params.order_by.is_empty()
            {
                return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
            }
            match classify_builtin_stat_aggr(&function.func) {
                Some(StatAggrKind::Count) => {
                    let count_all_rows = match function.params.args.as_slice() {
                        [] => true,
                        // Only a literal argument survives the filter unchanged
                        // for the physical rule to prove.
                        [Expr::Column(column)] => !term_filtered && &column.name == time_index_name,
                        [Expr::Literal(value, _)] => !value.is_null(),
                        _ => false,
                    };
                    if !count_all_rows {
                        return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                    }
                    hint = hint.with_exact_rows(true);
                }
                Some(StatAggrKind::Min) if !term_filtered => {
                    let is_time_index = matches!(
                        function.params.args.as_slice(),
                        [Expr::Column(column)] if &column.name == time_index_name
                    );
                    if !is_time_index {
                        return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                    }
                    hint = hint.with_column(time_index.column_id, ColumnStatFlags::min());
                }
                Some(StatAggrKind::Max) if !term_filtered => {
                    let is_time_index = matches!(
                        function.params.args.as_slice(),
                        [Expr::Column(column)] if &column.name == time_index_name
                    );
                    if !is_time_index {
                        return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                    }
                    hint = hint.with_column(time_index.column_id, ColumnStatFlags::max());
                }
                _ => return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate))),
            }
        }
        if hint.is_empty() {
            return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
        }
        let provider = provider.clone_for_scan()?;
        provider.with_metadata_aggr_hint(hint);
        let mut scan = scan.clone();
        scan.source = provider_as_source(Arc::new(provider));
        let scan = LogicalPlan::TableScan(scan);
        let input = if term_filtered {
            replace_scan(&aggregate.input, scan)?
        } else {
            scan
        };
        aggregate.input = Arc::new(input);
        Ok(Transformed::yes(LogicalPlan::Aggregate(aggregate)))
    }

    /// Asks the engine to read the rows of a `matches_term` filter from
    /// postings when `plan` reads no column the calls read (see
    /// [`TermFilter`]). An aggregate or a projection of other columns needs
    /// no text values.
    fn set_select_term_rows_hint(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let input = match &plan {
            LogicalPlan::Aggregate(aggregate) => Some(aggregate.input.as_ref()),
            plan => Self::plain_projection_input(plan),
        };
        let Some(input) = input else {
            return Ok(Transformed::no(plan));
        };
        let Some(term) = term_filter(input).filter(|term| term.scan.fetch.is_none()) else {
            return Ok(Transformed::no(plan));
        };
        let Some(provider) =
            Self::dummy_provider(term.scan).filter(|provider| provider.needs_select_term_rows())
        else {
            return Ok(Transformed::no(plan));
        };
        if !Self::has_native_postings(&provider.region_metadata(), &term.term_columns)
            || Self::output_reads_any(&plan, &term.term_columns)?
        {
            return Ok(Transformed::no(plan));
        }
        Self::with_select_term_rows(&plan, input, term.scan, provider)
    }

    /// Asks the scan to read string fields that only a filter compares with
    /// literals as dictionaries, so the comparison runs once per distinct
    /// value instead of materializing every row's string. The plan must be an
    /// aggregate or a projection, which pass on only their own expressions, so
    /// no node above sees the dictionary type.
    fn set_filter_dictionary_hint(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let input = match &plan {
            LogicalPlan::Aggregate(aggregate) => aggregate.input.as_ref(),
            LogicalPlan::Projection(projection) => projection.input.as_ref(),
            _ => return Ok(Transformed::no(plan)),
        };
        let LogicalPlan::Filter(filter) = input else {
            return Ok(Transformed::no(plan));
        };
        let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
            return Ok(Transformed::no(plan));
        };
        if scan.fetch.is_some() {
            return Ok(Transformed::no(plan));
        }
        let Some(mut columns) = literal_compared_columns(&filter.predicate) else {
            return Ok(Transformed::no(plan));
        };
        let mut referenced = HashSet::default();
        for expr in plan.expressions() {
            utils::expr_to_columns(&expr, &mut referenced)?;
        }
        columns.retain(|column| {
            !referenced.contains(column)
                && scan
                    .projected_schema
                    .field_from_column(column)
                    .is_ok_and(|field| field.data_type() == &DataType::Utf8)
        });
        if columns.is_empty() {
            return Ok(Transformed::no(plan));
        }
        let mut scan = scan.clone();
        let changed = apply_scan_type_hint(&mut scan, |p| {
            let mut changed = false;
            for column in &columns {
                changed |=
                    p.with_physical_type_hint(column.name.clone(), STRING_DICTIONARY_TYPE.clone())?;
            }
            Ok(changed)
        })?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        let filter = LogicalPlan::Filter(Filter::try_new(
            filter.predicate.clone(),
            Arc::new(LogicalPlan::TableScan(scan)),
        )?);
        Ok(Transformed::yes(
            plan.with_new_exprs(plan.expressions(), vec![filter])?,
        ))
    }

    /// The physical rule maps only plain column projections onto the proven
    /// scan.
    fn plain_projection_input(plan: &LogicalPlan) -> Option<&LogicalPlan> {
        match plan {
            LogicalPlan::Projection(projection)
                if projection
                    .expr
                    .iter()
                    .all(|expr| matches!(expr, Expr::Column(_))) =>
            {
                Some(&projection.input)
            }
            _ => None,
        }
    }

    fn dummy_provider(scan: &TableScan) -> Option<&DummyTableProvider> {
        scan.source
            .downcast_ref::<DefaultTableSource>()?
            .table_provider
            .downcast_ref::<DummyTableProvider>()
    }

    /// Whether one of `columns` has native postings of lowered terms, the only
    /// postings that select rows.
    fn has_native_postings(metadata: &RegionMetadata, columns: &HashSet<String>) -> bool {
        columns.iter().any(|name| {
            metadata
                .column_by_name(name)
                .and_then(|column| column.column_schema.fulltext_options().ok().flatten())
                .is_some_and(|options| {
                    options.enable
                        && options.backend != FulltextBackend::Bloom
                        && !options.case_sensitive
                })
        })
    }

    /// Whether `plan` reads one of `columns`.
    fn output_reads_any(plan: &LogicalPlan, columns: &HashSet<String>) -> Result<bool> {
        let mut referenced = HashSet::default();
        for expr in plan.expressions() {
            utils::expr_to_columns(&expr, &mut referenced)?;
        }
        Ok(referenced
            .iter()
            .any(|column: &Column| columns.contains(&column.name)))
    }

    fn with_select_term_rows(
        plan: &LogicalPlan,
        input: &LogicalPlan,
        scan: &TableScan,
        provider: &DummyTableProvider,
    ) -> Result<Transformed<LogicalPlan>> {
        let provider = provider.clone_for_scan()?;
        provider.with_select_term_rows();
        let mut scan = scan.clone();
        scan.source = provider_as_source(Arc::new(provider));
        let input = replace_scan(input, LogicalPlan::TableScan(scan))?;
        Ok(Transformed::yes(
            plan.with_new_exprs(plan.expressions(), vec![input])?,
        ))
    }

    /// Tells the engine the first `fetch` rows by time index a sort keeps of
    /// a filter of only `matches_term` conditions over the scan (see
    /// [`TermFilter`]),
    /// so it can skip reading the other columns of rows that can't be among
    /// them. The engine takes the scan's filters as the whole predicate, so
    /// every conjunct of the filter must be one the scan received.
    fn set_time_topk_hint(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Sort(sort) = &plan else {
            return Ok(Transformed::no(plan));
        };
        // Limit pushdown already folds an offset into the fetch.
        let (Some(fetch), Some(first)) = (sort.fetch.filter(|fetch| *fetch > 0), sort.expr.first())
        else {
            return Ok(Transformed::no(plan));
        };
        let Expr::Column(key) = &first.expr else {
            return Ok(Transformed::no(plan));
        };
        // Plain columns keep their names, so the key names a scan column.
        let input = Self::plain_projection_input(&sort.input).unwrap_or(sort.input.as_ref());
        let Some(TermFilter { filter, scan, .. }) =
            term_filter(input).filter(|term| !term.has_others && term.scan.fetch.is_none())
        else {
            return Ok(Transformed::no(plan));
        };
        let Some(provider) = Self::dummy_provider(scan).filter(|p| p.needs_time_topk()) else {
            return Ok(Transformed::no(plan));
        };
        if key.name
            != provider
                .region_metadata()
                .time_index_column()
                .column_schema
                .name
        {
            return Ok(Transformed::no(plan));
        }
        // Common subexpression elimination may alias `lower(column)` below
        // the filter.
        let aliases: HashMap<String, Expr> = match filter.input.as_ref() {
            LogicalPlan::Projection(projection) => projection
                .expr
                .iter()
                .filter_map(|expr| match expr {
                    Expr::Alias(alias) => Some((alias.name.clone(), alias.expr.as_ref().clone())),
                    _ => None,
                })
                .collect(),
            _ => HashMap::new(),
        };
        // The key must be the time index the scan reads, not an alias of it.
        if aliases.contains_key(&key.name) {
            return Ok(Transformed::no(plan));
        }
        let pushed: Vec<&Expr> = scan
            .filters
            .iter()
            .flat_map(|expr| utils::split_conjunction(expr))
            .collect();
        for leaf in utils::split_conjunction(&filter.predicate) {
            let leaf = leaf
                .clone()
                .transform(|expr| match &expr {
                    Expr::Column(column) => match aliases.get(&column.name) {
                        Some(aliased) => Ok(Transformed::yes(aliased.clone())),
                        None => Ok(Transformed::no(expr)),
                    },
                    _ => Ok(Transformed::no(expr)),
                })?
                .data;
            if !pushed.contains(&&leaf) {
                return Ok(Transformed::no(plan));
            }
        }
        let provider = provider.clone_for_scan()?;
        provider.with_time_topk(TimeTopK {
            fetch,
            descending: !first.asc,
        });
        let mut scan = scan.clone();
        scan.source = provider_as_source(Arc::new(provider));
        Ok(Transformed::yes(replace_scan(
            &plan,
            LogicalPlan::TableScan(scan),
        )?))
    }

    fn set_hints(
        plan: LogicalPlan,
        rewriter: &mut ScanHintRewriter,
        fused_series_input: FusedSeriesInputHint,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::TableScan(mut table_scan) = plan else {
            return Ok(Transformed::no(plan));
        };
        let Some(source) = table_scan.source.downcast_ref::<DefaultTableSource>() else {
            return Ok(Transformed::no(LogicalPlan::TableScan(table_scan)));
        };
        // The provider in the region server is [DummyTableProvider].
        let Some(original) = source.table_provider.downcast_ref::<DummyTableProvider>() else {
            return Ok(Transformed::no(LogicalPlan::TableScan(table_scan)));
        };

        // File scans follow file order and leave time-series row selection to the query.
        if original.is_file_engine() {
            return Ok(Transformed::no(LogicalPlan::TableScan(table_scan)));
        }

        // Relational (external table) scans return rows in the remote MySQL
        // order, not time-ordered, so no time-series row selector or ordering
        // hint can be applied: `ORDER BY ... LIMIT` / `last_value` would select
        // the wrong rows.
        if original.is_relational_engine() {
            return Ok(Transformed::no(LogicalPlan::TableScan(table_scan)));
        }

        // Attached scan filters are checked below; residual Filter nodes are
        // rejected by the single-evaluation path allowlist.
        let legacy_last_row = rewriter.inside_single_evaluation
            && Self::filters_preserve_last_row(&table_scan, original);
        let native_last_row = fused_series_input.instant.is_some_and(|instant| {
            Self::native_instant_filters_preserve_last_row(&table_scan, original, instant)
        });
        let use_last_row = legacy_last_row || native_last_row;

        let has_hint = rewriter.order_expr.is_some()
            || rewriter.ts_row_selector.is_some()
            || use_last_row
            || fused_series_input.per_series;
        if !has_hint {
            return Ok(Transformed::no(LogicalPlan::TableScan(table_scan)));
        }

        // A provider can be used by several TableScan nodes. Fork its request
        // for every hinted use-site before applying hints, rather than mutating
        // the shared catalog provider. This keeps order and aggregate hints
        // local as well as the new LastRow hint.
        let adapter = original.clone_for_scan()?;
        Self::apply_hints(&adapter, rewriter);
        if fused_series_input.per_series {
            // The scan below a `FusedSeries` node reads packs of raw series, which a region only
            // produces for a per-series request; the existing PromQL pipeline asks for the same
            // distribution through a sort on `(series key, time)`, which the native node does not
            // have below it. Applying it after the order hints makes the plan shape the deciding
            // one: the node's own input is what reads the frames.
            adapter.with_distribution(TimeSeriesDistribution::PerSeries);
        }
        if use_last_row {
            // Apply the instant-derived hint after the aggregate hint. Both
            // select LastRow today, and this ordering preserves the existing
            // aggregate selector when the instant guard rejects a scan.
            adapter.with_time_series_selector_hint(TimeSeriesRowSelector::LastRow {
                after_merge: true,
            });
        }
        table_scan.source = provider_as_source(Arc::new(adapter));
        Ok(Transformed::yes(LogicalPlan::TableScan(table_scan)))
    }

    /// Checks whether attached scan predicates permit instant-derived LastRow selection.
    ///
    /// Selecting the newest row too early can discard an older matching sample if a
    /// predicate later rejects that row. Only recognized tag/time predicates are
    /// allowed: tags select whole series, and supported time predicates constrain
    /// the scan window before row selection. Field or unrecognized predicates are
    /// conservatively rejected.
    ///
    /// This checks only attached predicates; the path allowlist separately rejects
    /// residual Filter nodes between InstantManipulate and the scan.
    fn filters_preserve_last_row(
        table_scan: &datafusion_expr::logical_plan::TableScan,
        provider: &DummyTableProvider,
    ) -> bool {
        let metadata = provider.region_metadata();
        for filter in &table_scan.filters {
            let Some(filter) = SimpleFilterEvaluator::try_new(filter) else {
                return false;
            };
            let Some(column_metadata) = metadata.column_by_name(filter.column_name()) else {
                return false;
            };
            if !matches!(
                column_metadata.semantic_type,
                SemanticType::Tag | SemanticType::Timestamp
            ) {
                return false;
            }
        }
        true
    }

    /// Checks attached predicates for a native single-point instant selection.
    ///
    /// The raw-series reader replays residual predicates after its merge, so all
    /// relevant timestamp predicates must already be implied by the scan window,
    /// and the window must prove no row after the instant can be returned. Tag
    /// predicates select whole series; without a time predicate there is no such
    /// upper bound.
    fn native_instant_filters_preserve_last_row(
        table_scan: &datafusion_expr::logical_plan::TableScan,
        provider: &DummyTableProvider,
        instant: NativeInstantSelection,
    ) -> bool {
        if !Self::filters_preserve_last_row(table_scan, provider) {
            return false;
        }
        let metadata = provider.region_metadata();
        let time_index = metadata.time_index_column();
        let time_name = &time_index.column_schema.name;
        let time_unit = metadata.time_index_type().unit();
        if instant.time_unit != RawTimeUnit::from(time_unit.as_arrow_time_unit()) {
            return false;
        }
        let time_exprs: Vec<&Expr> = table_scan
            .filters
            .iter()
            .flat_map(utils::split_conjunction)
            .filter(|filter| {
                let columns = filter.column_refs();
                !columns.is_empty()
                    && columns
                        .iter()
                        .all(|column| column.name.as_str() == time_name.as_str())
            })
            .collect();
        let Some(implied) = implied_time_range_from_exprs(time_name, time_unit, &time_exprs) else {
            return false;
        };
        let scan_range = build_time_range_predicate(time_name, time_unit, &table_scan.filters);
        if scan_range.and(&implied) != scan_range {
            return false;
        }
        instant_upper_bound_covers_range(instant.instant_ms, time_unit, &implied)
    }

    fn apply_hints(adapter: &DummyTableProvider, rewriter: &mut ScanHintRewriter) {
        if let Some(order_expr) = &rewriter.order_expr {
            Self::set_order_hint(adapter, order_expr);
        }
        if let Some((group_by_cols, order_by_col)) = &rewriter.ts_row_selector {
            Self::set_time_series_row_selector_hint(adapter, group_by_cols, order_by_col);
        }
    }

    fn set_order_hint(adapter: &DummyTableProvider, order_expr: &Vec<Sort>) {
        let mut opts = Vec::with_capacity(order_expr.len());
        for sort in order_expr {
            let name = match sort.expr.try_as_col() {
                Some(col) => col.name.clone(),
                None => return,
            };
            opts.push(OrderOption {
                name,
                options: SortOptions {
                    descending: !sort.asc,
                    nulls_first: sort.nulls_first,
                },
            });
        }
        adapter.with_ordering_hint(&opts);

        let region_metadata = adapter.region_metadata();
        let time_index_name = region_metadata
            .time_index_column()
            .column_schema
            .name
            .as_str();
        let sort_cols = order_expr
            .iter()
            .filter_map(|s| s.expr.try_as_col())
            .collect::<Vec<_>>();

        // Special-case metric engine: when the nearest sort requirement is `__tsid, <time index>`,
        // we can safely enable per-series distribution hint so the region can use `SeriesScan`.
        //
        // This pattern is produced by promql planning when `__tsid` is available and is used as the
        // series identifier (instead of expanding to all tag columns).
        if sort_cols.len() == 2
            && sort_cols[0].name == DATA_SCHEMA_TSID_COLUMN_NAME
            && sort_cols[1].name == time_index_name
        {
            adapter.with_distribution(TimeSeriesDistribution::PerSeries);
            return;
        }

        let mut sort_expr_cursor = sort_cols.into_iter();
        // ignore table without pk
        if region_metadata.primary_key.is_empty() {
            return;
        }
        let mut pk_column_iter = region_metadata.primary_key_columns();
        let mut curr_sort_expr = sort_expr_cursor.next();
        let mut curr_pk_col = pk_column_iter.next();

        while let (Some(sort_expr), Some(pk_col)) = (curr_sort_expr, curr_pk_col) {
            if sort_expr.name == pk_col.column_schema.name {
                curr_sort_expr = sort_expr_cursor.next();
                curr_pk_col = pk_column_iter.next();
            } else {
                return;
            }
        }

        let next_remaining = sort_expr_cursor.next();
        match (curr_sort_expr, next_remaining) {
            (Some(expr), None)
                if expr.name == region_metadata.time_index_column().column_schema.name =>
            {
                adapter.with_distribution(TimeSeriesDistribution::PerSeries);
            }
            (None, _) => adapter.with_distribution(TimeSeriesDistribution::PerSeries),
            (Some(_), _) => {}
        }
    }

    fn set_time_series_row_selector_hint(
        adapter: &DummyTableProvider,
        group_by_cols: &HashSet<Column>,
        order_by_col: &Column,
    ) {
        let region_metadata = adapter.region_metadata();
        let mut should_set_selector_hint = true;
        // check if order_by column is time index
        if let Some(column_metadata) = region_metadata.column_by_name(&order_by_col.name) {
            if column_metadata.semantic_type != SemanticType::Timestamp {
                should_set_selector_hint = false;
            }
        } else {
            should_set_selector_hint = false;
        }

        // check if all group_by columns are primary key
        for col in group_by_cols {
            let Some(column_metadata) = region_metadata.column_by_name(&col.name) else {
                should_set_selector_hint = false;
                break;
            };
            if column_metadata.semantic_type != SemanticType::Tag {
                should_set_selector_hint = false;
                break;
            }
        }

        if should_set_selector_hint {
            adapter.with_time_series_selector_hint(TimeSeriesRowSelector::LastRow {
                after_merge: false,
            });
        }
    }
}

/// Traverse and apply hints with state scoped to the current logical-plan path.
///
/// Rewriting the scan while walking down the tree is important: the state then
/// describes the actual parent path of that scan, and a shared provider is forked
/// at that exact use-site. No traversal-order identity is involved.
#[derive(Default)]
struct ScanHintRewriter {
    order_expr: Option<Vec<Sort>>,
    order_stack: Vec<Option<Vec<Sort>>>,
    ts_row_selector: Option<(HashSet<Column>, Column)>,
    ts_stack: Vec<Option<(HashSet<Column>, Column)>>,
    inside_single_evaluation: bool,
    single_evaluation_stack: Vec<bool>,
    /// What the node being visited inherits from a [`FusedSeries`] or [`RawSeriesSource`] edge.
    ///
    /// The state only describes that one edge: it is set while a `FusedSeries` node is visited, so
    /// the node visited next — that node's own input — sees it, and a node further down does not.
    fused_series_input: FusedSeriesInputHint,
    fused_series_input_stack: Vec<FusedSeriesInputHint>,
}

#[derive(Clone, Copy, Default)]
struct FusedSeriesInputHint {
    /// The input is read by a fused-series node and asks for per-series scan distribution.
    per_series: bool,
    /// The direct single-point instant selection this edge starts, when eligible.
    instant: Option<NativeInstantSelection>,
}

#[derive(Clone, Copy)]
struct NativeInstantSelection {
    instant_ms: i64,
    time_unit: RawTimeUnit,
}

impl TreeNodeRewriter for ScanHintRewriter {
    type Node = LogicalPlan;

    fn f_down(&mut self, node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        self.order_stack.push(self.order_expr.clone());
        self.ts_stack.push(self.ts_row_selector.clone());
        self.single_evaluation_stack
            .push(self.inside_single_evaluation);
        self.fused_series_input_stack.push(self.fused_series_input);
        // Read the edge this node sits on before recording what this node is, so a `FusedSeries`
        // node hands the hint to its own input and to nothing below it.
        let parent_fused_input = self.fused_series_input;
        let fused_series_input = std::mem::replace(
            &mut self.fused_series_input,
            match &node {
                LogicalPlan::Extension(extension)
                    if extension.node.as_any().is::<FusedSeries>() =>
                {
                    let instant = extension
                        .node
                        .as_any()
                        .downcast_ref::<FusedSeries>()
                        .and_then(native_instant_selection);
                    FusedSeriesInputHint {
                        per_series: true,
                        instant,
                    }
                }
                LogicalPlan::Extension(extension)
                    if extension.node.as_any().is::<RawSeriesSource>() =>
                {
                    FusedSeriesInputHint {
                        per_series: true,
                        instant: parent_fused_input.instant,
                    }
                }
                _ => FusedSeriesInputHint::default(),
            },
        );
        if let LogicalPlan::Sort(sort) = &node {
            self.order_expr = Some(sort.expr.clone());
        }
        if let LogicalPlan::Extension(extension) = &node
            && let Some(instant) = extension.node.as_any().downcast_ref::<InstantManipulate>()
        {
            self.inside_single_evaluation = instant.is_single_evaluation();
        } else if self.inside_single_evaluation {
            // This allowlist is coupled to the controlled PromQL planner. It
            // permits only nodes known to preserve the newest row per series;
            // every other node is a sticky boundary until a nested instant
            // extension establishes a new evaluation scope.
            self.inside_single_evaluation = single_evaluation_node_allowed(&node);
        }
        if let LogicalPlan::Aggregate(aggregate) = &node {
            self.ts_row_selector = Self::extract_last_value_selector(aggregate);
        }

        let is_branching = matches!(
            node,
            LogicalPlan::Subquery(_) | LogicalPlan::SubqueryAlias(_)
        ) || node.inputs().len() > 1;
        if is_branching {
            self.ts_row_selector = None;
        }
        if let LogicalPlan::Filter(filter) = &node
            && let Some(group_by_exprs) = &self.ts_row_selector
        {
            let mut referenced = HashSet::default();
            utils::expr_to_columns(&filter.predicate, &mut referenced)?;
            if !referenced.is_subset(&group_by_exprs.0) {
                self.ts_row_selector = None;
            }
        }

        let topk = ScanHintRule::set_time_topk_hint(node)?;
        let counted = ScanHintRule::set_aggregate_hint(topk.data)?;
        let selected = ScanHintRule::set_select_term_rows_hint(counted.data)?;
        let dictionary = ScanHintRule::set_filter_dictionary_hint(selected.data)?;
        let hinted = ScanHintRule::set_hints(dictionary.data, self, fused_series_input)?;
        Ok(Transformed::new(
            hinted.data,
            topk.transformed
                || counted.transformed
                || selected.transformed
                || dictionary.transformed
                || hinted.transformed,
            hinted.tnr,
        ))
    }

    fn f_up(&mut self, node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        if let Some(previous) = self.order_stack.pop() {
            self.order_expr = previous;
        }
        if let Some(previous) = self.ts_stack.pop() {
            self.ts_row_selector = previous;
        }
        if let Some(previous) = self.single_evaluation_stack.pop() {
            self.inside_single_evaluation = previous;
        }
        if let Some(previous) = self.fused_series_input_stack.pop() {
            self.fused_series_input = previous;
        }
        Ok(Transformed::no(node))
    }
}

/// Returns the instant selection timestamp and raw time unit when `fused` is a direct
/// single-point native instant selection over raw input, optionally under a regional partial
/// aggregate.
///
/// A range evaluation, zero lookback, or an anchored/offset selector can read older or future rows
/// for another selection window, so only a single-point, unshifted, positive-lookback selection
/// with a provable upper scan bound is eligible.
fn native_instant_selection(fused: &FusedSeries) -> Option<NativeInstantSelection> {
    if fused.children().len() != 1 {
        return None;
    }
    let root = fused.tree().root();
    let (input, op) = match &root.expr {
        NativeExpr::Instant { input, op } => (input, op),
        NativeExpr::Aggregate { input, op } if op.stage == AggregateStage::Partial => {
            let NativeExpr::Instant { input, op } = &input.expr else {
                return None;
            };
            (input, op)
        }
        _ => return None,
    };
    if !matches!(
        op.value,
        InstantValue::Sample | InstantValue::Row | InstantValue::Timestamp
    ) || op.offset_ms != 0
        || op.at_ms.is_some()
        || op.lookback_ms <= 0
    {
        return None;
    }
    let grid = op.output_grid.spec();
    if grid.len != 1 {
        return None;
    }
    let NativeExpr::Input(bound) = &input.expr else {
        return None;
    };
    Some(NativeInstantSelection {
        instant_ms: grid.start_ms,
        time_unit: bound.time_unit,
    })
}

/// Whether every stored tick in `range` has window time at or before `instant_ms`.
fn instant_upper_bound_covers_range(
    instant_ms: i64,
    time_unit: CommonTimeUnit,
    range: &TimestampRange,
) -> bool {
    let Some(end) = range.end().as_ref() else {
        return false;
    };
    if end.unit() != time_unit {
        return false;
    }
    let max_tick = (i128::from(instant_ms) * 1_000_000).div_euclid(i128::from(time_unit.factor()));
    i128::from(end.value()) <= max_tick + 1
}

/// Returns whether a plan node can occur on the scan path of a controlled
/// PromQL single evaluation without changing which row is newest per series.
fn single_evaluation_node_allowed(node: &LogicalPlan) -> bool {
    match node {
        LogicalPlan::TableScan(_) | LogicalPlan::SubqueryAlias(_) => true,
        LogicalPlan::Sort(sort) => sort.fetch.is_none(),
        LogicalPlan::Projection(projection) => projection
            .expr
            .iter()
            .all(|expr| single_evaluation_projection_expr_allowed(expr, projection)),
        LogicalPlan::Extension(extension) => {
            let extension = extension.node.as_any();
            extension.is::<SeriesDivide>()
                || extension
                    .downcast_ref::<SeriesNormalize>()
                    .is_some_and(|normalize| !normalize.filter_stale_markers())
        }
        _ => false,
    }
}

/// This whitelist assumes the planner preserves time-index and series identity;
/// it is not a proof that an arbitrary plan does so.
///
/// Identity projections preserve the selected samples. Only the planner's named
/// seconds/milliseconds-to-milliseconds casts are accepted; a microsecond or
/// nanosecond cast could collapse a future sample onto the evaluation boundary.
fn single_evaluation_projection_expr_allowed(
    expr: &Expr,
    projection: &datafusion_expr::logical_plan::Projection,
) -> bool {
    match expr {
        Expr::Column(_) => true,
        Expr::Alias(alias) => match alias.expr.as_ref() {
            Expr::Column(column) => alias.name == column.name,
            Expr::Cast(cast) => {
                let Expr::Column(column) = cast.expr.as_ref() else {
                    return false;
                };
                alias.name == column.name
                    && matches!(
                        cast.field.data_type(),
                        DataType::Timestamp(ArrowTimeUnit::Millisecond, None)
                    )
                    && matches!(
                        projection
                            .input
                            .schema()
                            .qualified_field_from_column(column),
                        Ok((_, field))
                            if matches!(field.data_type(), DataType::Timestamp(ArrowTimeUnit::Second | ArrowTimeUnit::Millisecond, None))
                    )
            }
            _ => false,
        },
        _ => false,
    }
}

impl ScanHintRewriter {
    fn extract_last_value_selector(
        aggregate: &datafusion_expr::logical_plan::Aggregate,
    ) -> Option<(HashSet<Column>, Column)> {
        let mut order_by_expr = None;
        if aggregate.aggr_expr.is_empty() {
            return None;
        }
        for expr in &aggregate.aggr_expr {
            let Expr::AggregateFunction(func) = expr else {
                return None;
            };
            if (func.func.name() != "last_value"
                && func.func.name() != aggr_state_func_name("last_value"))
                || func.params.filter.is_some()
                || func.params.distinct
                // A shared final-row selector would discard earlier nonnull values.
                || func.params.null_treatment == Some(NullTreatment::IgnoreNulls)
            {
                return None;
            }
            let order_by = &func.params.order_by;
            if order_by.len() != 1 || !order_by[0].asc {
                return None;
            }
            if let Some(existing) = &order_by_expr {
                if existing != &order_by[0] {
                    return None;
                }
            } else {
                order_by_expr = Some(order_by[0].clone());
            }
        }
        let Expr::Column(order_by_col) = order_by_expr?.expr else {
            return None;
        };
        let mut group_by_cols = HashSet::with_capacity(aggregate.group_expr.len());
        for expr in &aggregate.group_expr {
            let Expr::Column(col) = expr else {
                return None;
            };
            group_by_cols.insert(col.clone());
        }
        Some((group_by_cols, order_by_col))
    }
}

#[cfg(test)]
mod test {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use common_catalog::consts::MITO_ENGINE;
    use datafusion::functions_aggregate::first_last::last_value_udaf;
    use datafusion::functions_aggregate::min_max::max_udaf;
    use datafusion::functions_window::row_number::RowNumber;
    use datafusion::logical_expr::expr::WindowFunction;
    use datafusion::logical_expr::{WindowFrame, WindowFunctionDefinition};
    use datafusion::prelude::JoinType;
    use datafusion_common::tree_node::TreeNodeRecursion;
    use datafusion_common::{DFSchema, DFSchemaRef};
    use datafusion_expr::expr::{
        AggregateFunction, AggregateFunctionParams, Cast, NullTreatment, WindowFunctionParams,
    };
    use datafusion_expr::expr_fn::scalar_subquery;
    use datafusion_expr::{Extension, LogicalPlan, LogicalPlanBuilder, col, lit};
    use datafusion_optimizer::OptimizerContext;
    use datatypes::arrow::datatypes::{DataType, Field, TimeUnit};
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::series::SeriesOrdering;
    use datatypes::series::samples::{FieldSpec, SeriesSchema};
    use promql::extension_plan::{FusedSeries, FusedSeriesBinding, RangeManipulate};
    use promql::native::plan::NativeTree;
    use promql_parser::parser;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME;
    use store_api::storage::{RegionId, TimeSeriesRowSelector};

    use super::*;
    use crate::promql::native_compile::{compile, statement_grid};

    fn scan_requests(plan: &LogicalPlan) -> Vec<store_api::storage::ScanRequest> {
        scan_requests_with_names(plan)
            .into_iter()
            .map(|(_, request)| request)
            .collect()
    }

    fn scan_requests_with_names(
        plan: &LogicalPlan,
    ) -> Vec<(String, store_api::storage::ScanRequest)> {
        let mut requests = Vec::new();
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && let Some(source) = scan.source.downcast_ref::<DefaultTableSource>()
                && let Some(provider) = source.table_provider.downcast_ref::<DummyTableProvider>()
            {
                requests.push((scan.table_name.to_string(), provider.scan_request()));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        requests
    }

    fn instant_plan(provider: Arc<DummyTableProvider>, end: i64) -> LogicalPlan {
        instant_plan_named(provider, "t", end)
    }

    fn instant_plan_with_filters(
        provider: Arc<DummyTableProvider>,
        filters: Vec<Expr>,
    ) -> LogicalPlan {
        let scan = scan_plan(provider, "t");
        let LogicalPlan::TableScan(mut scan) = scan else {
            unreachable!();
        };
        scan.filters = filters;
        instant_over(1000, LogicalPlan::TableScan(scan))
    }

    fn scan_plan(provider: Arc<DummyTableProvider>, table_name: &str) -> LogicalPlan {
        LogicalPlanBuilder::scan(
            table_name,
            Arc::new(DefaultTableSource::new(provider)),
            None,
        )
        .unwrap()
        .build()
        .unwrap()
    }

    fn mock_table_provider_with_timestamp(
        region_id: RegionId,
        timestamp_type: ConcreteDataType,
    ) -> DummyTableProvider {
        let mut builder = RegionMetadataBuilder::new(region_id);
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("k0", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("ts", timestamp_type, false),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("v0", ConcreteDataType::float64_datatype(), false),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .primary_key(vec![1]);
        let metadata = Arc::new(builder.build().unwrap());
        let engine = Arc::new(MetaRegionEngine::with_metadata(metadata.clone()));
        DummyTableProvider::new(region_id, engine, metadata)
    }

    fn last_value_aggregate(input: LogicalPlan) -> LogicalPlan {
        last_value_aggregate_with_null_treatments(input, [None, None])
    }

    fn last_value_aggregate_with_null_treatments(
        input: LogicalPlan,
        null_treatments: [Option<NullTreatment>; 2],
    ) -> LogicalPlan {
        let aggregate = LogicalPlanBuilder::from(input)
            .aggregate(
                vec![col("k0")],
                vec![
                    Expr::AggregateFunction(AggregateFunction {
                        func: last_value_udaf(),
                        params: AggregateFunctionParams {
                            args: vec![col("v0")],
                            distinct: false,
                            filter: None,
                            order_by: vec![Sort {
                                expr: col("ts"),
                                asc: true,
                                nulls_first: true,
                            }],
                            null_treatment: null_treatments[0],
                        },
                    }),
                    Expr::AggregateFunction(AggregateFunction {
                        func: last_value_udaf(),
                        params: AggregateFunctionParams {
                            args: vec![col("ts")],
                            distinct: false,
                            filter: None,
                            order_by: vec![Sort {
                                expr: col("ts"),
                                asc: true,
                                nulls_first: true,
                            }],
                            null_treatment: null_treatments[1],
                        },
                    }),
                ],
            )
            .unwrap()
            .build()
            .unwrap();
        let timestamp = aggregate.schema().field(2).name().clone();

        LogicalPlanBuilder::from(aggregate)
            .project(vec![col("k0"), col(timestamp).alias("ts")])
            .unwrap()
            .build()
            .unwrap()
    }

    fn single_evaluation(input: LogicalPlan) -> LogicalPlan {
        instant_over(1000, input)
    }

    /// Instant evaluation of `input` from 1000 to `end` with a 1000 ms step and lookback.
    fn instant_over(end: i64, input: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(InstantManipulate::new(
                1000,
                end,
                1000,
                1000,
                0,
                "ts".to_string(),
                vec![],
                Some("v0".to_string()),
                input,
            )),
        })
    }

    fn instant_with_expression_subquery(
        outer_provider: Arc<DummyTableProvider>,
        inner_plan: LogicalPlan,
        outer_end: i64,
    ) -> LogicalPlan {
        let outer_scan = scan_plan(outer_provider, "outer");
        let input = LogicalPlanBuilder::from(outer_scan)
            .project(vec![
                col("ts"),
                col("v0"),
                scalar_subquery(Arc::new(inner_plan)),
            ])
            .unwrap()
            .build()
            .unwrap();
        instant_over(outer_end, input)
    }

    fn instant_plan_named(
        provider: Arc<DummyTableProvider>,
        table_name: &str,
        end: i64,
    ) -> LogicalPlan {
        let input = LogicalPlanBuilder::scan(
            table_name,
            Arc::new(DefaultTableSource::new(provider)),
            None,
        )
        .unwrap()
        .build()
        .unwrap();
        instant_over(end, input)
    }
    use crate::optimizer::test_util::{
        MetaRegionEngine, mock_table_provider, mock_table_provider_with_tsid,
    };

    #[test]
    fn time_topk_hint_requires_the_time_index_key() {
        use datafusion::functions::string::expr_fn::lower;
        use datafusion_expr::{ColumnarValue, Volatility, create_udf};

        let region_id = RegionId::new(1, 1);
        let metadata = mock_table_provider(region_id).region_metadata();
        let provider = Arc::new(DummyTableProvider::new(
            region_id,
            Arc::new(
                MetaRegionEngine::with_metadata(metadata.clone()).with_engine_name(MITO_ENGINE),
            ),
            metadata,
        ));
        let matches_term = create_udf(
            "matches_term",
            vec![DataType::Utf8, DataType::Utf8],
            DataType::Boolean,
            Volatility::Immutable,
            Arc::new(|_: &[ColumnarValue]| -> Result<ColumnarValue> {
                unreachable!("a logical hint does not evaluate the function")
            }),
        );
        let term = |expr: Expr| matches_term.call(vec![expr, lit("error")]);
        // CSE extracts `lower(k0)` below the filter; an alias named after the
        // time index must not pass for it.
        for (alias, expected) in [
            (
                "__common_expr_1",
                Some(TimeTopK {
                    fetch: 1,
                    descending: true,
                }),
            ),
            ("ts", None),
        ] {
            let mut exprs = vec![lower(col("k0")).alias(alias)];
            if alias != "ts" {
                exprs.push(col("ts"));
            }
            let plan = LogicalPlanBuilder::scan_with_filters(
                "t",
                Arc::new(DefaultTableSource::new(provider.clone())),
                None,
                vec![term(lower(col("t.k0")))],
            )
            .unwrap()
            .project(exprs)
            .unwrap()
            .filter(term(col(alias)))
            .unwrap()
            .sort_with_limit(vec![col("ts").sort(false, true)], Some(1))
            .unwrap()
            .build()
            .unwrap();
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;
            assert_eq!(scan_requests(&rewritten)[0].time_topk, expected, "{alias}");
        }
    }

    #[test]
    fn metadata_aggr_hint_is_scoped_and_restricted() {
        use common_function::aggrs::aggr_wrapper::StateWrapper;
        use datafusion::functions_aggregate::count::count_udaf;
        use datafusion::functions_aggregate::expr_fn::{count, count_distinct};
        use datafusion_expr::{AggregateUDF, Volatility, create_udaf};

        let region_id = RegionId::new(1, 1);
        let metadata = mock_table_provider(region_id).region_metadata();
        let provider = Arc::new(DummyTableProvider::new(
            region_id,
            Arc::new(MetaRegionEngine::with_metadata(metadata.clone()).with_engine_name("mito")),
            metadata,
        ));
        let user_count = create_udaf(
            "count",
            vec![DataType::Int64],
            Arc::new(DataType::Int64),
            Volatility::Immutable,
            Arc::new(|_| unreachable!("a logical hint does not instantiate the function")),
            Arc::new(vec![DataType::Int64]),
        );
        let builtin_state =
            AggregateUDF::from(StateWrapper::new(count_udaf().as_ref().clone()).unwrap());
        let user_state = AggregateUDF::from(StateWrapper::new(user_count.clone()).unwrap());
        for (groups, function, expected) in [
            (vec![], count(col("ts")), true),
            (vec![], count(lit(1i64)), true),
            (vec![], count(col("v0")), false),
            (vec![], count_distinct(col("ts")), false),
            (vec![col("k0")], count(col("ts")), false),
            (vec![], builtin_state.call(vec![lit(1i64)]), true),
            (vec![], user_count.call(vec![lit(2i64)]), false),
            (vec![], user_state.call(vec![lit(2i64)]), false),
        ] {
            let plan = LogicalPlanBuilder::from(scan_plan(provider.clone(), "t"))
                .aggregate(groups, vec![function])
                .unwrap()
                .build()
                .unwrap();
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;
            assert_eq!(
                scan_requests(&rewritten)[0].metadata_aggr_hint.is_some(),
                expected
            );
            assert!(provider.scan_request().metadata_aggr_hint.is_none());
            assert!(!ScanHintRule::optimize(rewritten).unwrap().transformed);
        }
        let plan = LogicalPlanBuilder::from(scan_plan(provider.clone(), "t"))
            .limit(0, Some(1))
            .unwrap()
            .aggregate(Vec::<Expr>::new(), vec![count(col("ts"))])
            .unwrap()
            .build()
            .unwrap();
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;
        assert!(scan_requests(&rewritten)[0].metadata_aggr_hint.is_none());
        let plan = LogicalPlanBuilder::from(scan_plan(provider, "t"))
            .filter(col("v0").gt(lit(1.0)))
            .unwrap()
            .aggregate(Vec::<Expr>::new(), vec![count(col("ts"))])
            .unwrap()
            .build()
            .unwrap();
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;
        assert!(scan_requests(&rewritten)[0].metadata_aggr_hint.is_none());
    }

    #[test]
    fn metadata_aggr_hint_supports_min_max_ts_and_multi_aggregates() {
        use common_function::aggrs::aggr_wrapper::StateWrapper;
        use datafusion::functions_aggregate::expr_fn::{count, max, min};
        use datafusion::functions_aggregate::min_max::min_udaf;
        use datafusion_expr::{AggregateUDF, Volatility, create_udaf};

        let region_id = RegionId::new(1, 1);
        let metadata = mock_table_provider(region_id).region_metadata();
        let ts_id = metadata.time_index_column().column_id;
        let provider = Arc::new(DummyTableProvider::new(
            region_id,
            Arc::new(MetaRegionEngine::with_metadata(metadata.clone()).with_engine_name("mito")),
            metadata,
        ));

        let ts_type = DataType::Timestamp(TimeUnit::Millisecond, None);
        let user_min = create_udaf(
            "min",
            vec![ts_type.clone()],
            Arc::new(ts_type.clone()),
            Volatility::Immutable,
            Arc::new(|_| unreachable!("a logical hint does not instantiate the function")),
            Arc::new(vec![ts_type]),
        );
        let builtin_min_state =
            AggregateUDF::from(StateWrapper::new(min_udaf().as_ref().clone()).unwrap());
        let builtin_max_state =
            AggregateUDF::from(StateWrapper::new(max_udaf().as_ref().clone()).unwrap());
        let user_min_state = AggregateUDF::from(StateWrapper::new(user_min.clone()).unwrap());

        let min_max_flags = ColumnStatFlags::min().union(ColumnStatFlags::max());
        for (exprs, expected) in [
            (
                vec![min(col("ts")).alias("min_ts")],
                Some(MetadataAggrHint::default().with_column(ts_id, ColumnStatFlags::min())),
            ),
            (
                vec![max(col("ts"))],
                Some(MetadataAggrHint::default().with_column(ts_id, ColumnStatFlags::max())),
            ),
            (
                vec![
                    count(lit(1i64)),
                    min(col("ts")).alias("a"),
                    max(col("ts")).alias("b"),
                    min(col("ts")).alias("dup"),
                ],
                Some(MetadataAggrHint::row_count().with_column(ts_id, min_max_flags)),
            ),
            (
                vec![
                    builtin_min_state.call(vec![col("ts")]),
                    builtin_max_state.call(vec![col("ts")]),
                ],
                Some(MetadataAggrHint::default().with_column(ts_id, min_max_flags)),
            ),
            // Non-time columns and mixed unsupported aggregates must fail closed.
            (vec![min(col("v0"))], None),
            (vec![max(col("k0"))], None),
            (vec![min(col("ts")), max(col("v0"))], None),
            (vec![user_min.call(vec![col("ts")])], None),
            (vec![user_min_state.call(vec![col("ts")])], None),
        ] {
            let plan = LogicalPlanBuilder::from(scan_plan(provider.clone(), "t"))
                .aggregate(Vec::<Expr>::new(), exprs)
                .unwrap()
                .build()
                .unwrap();
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;
            assert_eq!(scan_requests(&rewritten)[0].metadata_aggr_hint, expected);
            assert!(provider.scan_request().metadata_aggr_hint.is_none());
        }

        // Distinct, FILTER, and ORDER BY on MIN/MAX must also be rejected.
        let distinct_min = Expr::AggregateFunction(AggregateFunction::new_udf(
            min_udaf(),
            vec![col("ts")],
            true,
            None,
            vec![],
            None,
        ));
        let filtered_min = Expr::AggregateFunction(AggregateFunction::new_udf(
            min_udaf(),
            vec![col("ts")],
            false,
            Some(Box::new(col("k0").eq(lit("a")))),
            vec![],
            None,
        ));
        let ordered_max = Expr::AggregateFunction(AggregateFunction::new_udf(
            max_udaf(),
            vec![col("ts")],
            false,
            None,
            vec![Sort::new(col("ts"), true, true)],
            None,
        ));
        for aggr in [distinct_min, filtered_min, ordered_max] {
            let plan = LogicalPlanBuilder::from(scan_plan(provider.clone(), "t"))
                .aggregate(Vec::<Expr>::new(), vec![aggr])
                .unwrap()
                .build()
                .unwrap();
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;
            assert!(scan_requests(&rewritten)[0].metadata_aggr_hint.is_none());
        }
    }

    #[test]
    fn single_evaluation_sets_last_row_on_the_rewritten_scan() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = instant_plan(provider.clone(), 1000);
        let rewritten = ScanHintRule
            .rewrite(plan, &OptimizerContext::default())
            .unwrap()
            .data;

        assert_eq!(
            scan_requests(&rewritten)[0].series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );

        assert_eq!(provider.scan_request().series_row_selector, None);
    }

    #[test]
    fn single_evaluation_limit_sort_does_not_set_last_row_below_limit() {
        let mut selectors = Vec::new();
        for input in [
            // Instant(1000, lookback=1000) -> Limit(0, 1) -> Sort(ts ASC) -> Scan.
            LogicalPlanBuilder::from(scan_plan(
                Arc::new(mock_table_provider(RegionId::new(1, 1))),
                "t",
            ))
            .sort(vec![col("ts").sort(true, false)])
            .unwrap()
            .limit(0, Some(1))
            .unwrap()
            .build()
            .unwrap(),
            // Sort.fetch is a limit embedded in the Sort node and has the same boundary.
            LogicalPlanBuilder::from(scan_plan(
                Arc::new(mock_table_provider(RegionId::new(1, 1))),
                "t",
            ))
            .sort_with_limit(vec![col("ts").sort(true, false)], Some(1))
            .unwrap()
            .build()
            .unwrap(),
        ] {
            let rewritten = ScanHintRule::optimize(single_evaluation(input))
                .unwrap()
                .data;
            selectors.push(scan_requests(&rewritten)[0].series_row_selector);
        }

        // With samples (ts=100, v=10) and (ts=900, v=1), an unhinted ascending
        // sort/limit pipeline returns 10. LastRow at the scan instead leaves only
        // (900, 1) before the limit. A LastRow scan hint cannot cross either limit.
        assert_eq!(selectors, vec![None, None]);
    }

    #[test]
    fn single_evaluation_allows_controlled_promql_selector_chain() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let projection = LogicalPlanBuilder::from(scan_plan(provider, "t"))
            .project(vec![
                col("k0").alias("k0"),
                Expr::Cast(Cast::new(
                    Box::new(col("ts")),
                    DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                ))
                .alias("ts"),
                col("v0"),
            ])
            .unwrap()
            .sort(vec![col("ts").sort(true, false)])
            .unwrap()
            .build()
            .unwrap();
        let divide = LogicalPlan::Extension(Extension {
            node: Arc::new(SeriesDivide::new(
                vec!["k0".to_string()],
                "ts".to_string(),
                projection,
            )),
        });
        let normalize = LogicalPlan::Extension(Extension {
            node: Arc::new(SeriesNormalize::new(
                42,
                "ts",
                false,
                vec!["k0".to_string()],
                divide,
            )),
        });
        let rewritten = ScanHintRule::optimize(single_evaluation(normalize))
            .unwrap()
            .data;

        assert_eq!(
            scan_requests(&rewritten)[0].series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
    }

    #[test]
    fn single_evaluation_filtering_normalize_does_not_set_last_row() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let normalize = LogicalPlan::Extension(Extension {
            node: Arc::new(SeriesNormalize::new(
                42,
                "ts",
                true,
                vec!["k0".to_string()],
                scan_plan(provider, "t"),
            )),
        });
        let rewritten = ScanHintRule::optimize(single_evaluation(normalize))
            .unwrap()
            .data;

        // An older finite sample can precede a newest stale marker. LastRow
        // would discard that sample before SeriesNormalize filters the marker.
        assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);
    }

    #[test]
    fn single_evaluation_rejects_row_changing_nodes() {
        let provider = || Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let window = LogicalPlanBuilder::from(scan_plan(provider(), "window"))
            .window(vec![Expr::WindowFunction(Box::new(WindowFunction {
                fun: WindowFunctionDefinition::WindowUDF(Arc::new(RowNumber::new().into())),
                params: WindowFunctionParams {
                    args: vec![],
                    partition_by: vec![col("k0")],
                    order_by: vec![col("ts").sort(true, true)],
                    window_frame: WindowFrame::new(Some(true)),
                    filter: None,
                    null_treatment: None,
                    distinct: false,
                },
            }))])
            .unwrap()
            .build()
            .unwrap();
        let join = LogicalPlanBuilder::from(scan_plan(provider(), "left"))
            .join(
                scan_plan(provider(), "right"),
                JoinType::Inner,
                (Vec::<Column>::new(), Vec::<Column>::new()),
                None,
            )
            .unwrap()
            .project(vec![
                Expr::Column(Column::new(Some("left"), "ts")),
                Expr::Column(Column::new(Some("left"), "v0")),
            ])
            .unwrap()
            .build()
            .unwrap();
        let nonlast_aggregate = LogicalPlanBuilder::from(scan_plan(provider(), "aggregate"))
            .aggregate(
                vec![col("k0")],
                vec![
                    Expr::AggregateFunction(AggregateFunction {
                        func: max_udaf(),
                        params: AggregateFunctionParams {
                            args: vec![col("v0")],
                            distinct: false,
                            filter: None,
                            order_by: vec![],
                            null_treatment: None,
                        },
                    }),
                    Expr::AggregateFunction(AggregateFunction {
                        func: max_udaf(),
                        params: AggregateFunctionParams {
                            args: vec![col("ts")],
                            distinct: false,
                            filter: None,
                            order_by: vec![],
                            null_treatment: None,
                        },
                    })
                    .alias("ts"),
                ],
            )
            .unwrap()
            .build()
            .unwrap();
        let range = LogicalPlan::Extension(Extension {
            node: Arc::new(
                RangeManipulate::new(
                    1000,
                    1000,
                    1000,
                    0,
                    1000,
                    "ts".to_string(),
                    vec!["v0".to_string()],
                    scan_plan(provider(), "range"),
                )
                .unwrap(),
            ),
        });

        for (plan, scan_count) in [(window, 1), (join, 2), (nonlast_aggregate, 1), (range, 1)] {
            let rewritten = ScanHintRule::optimize(single_evaluation(plan))
                .unwrap()
                .data;
            assert_eq!(
                scan_requests(&rewritten)
                    .into_iter()
                    .map(|request| request.series_row_selector)
                    .collect::<Vec<_>>(),
                vec![None; scan_count]
            );
        }
    }

    #[test]
    fn last_value_null_treatment_controls_selector() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));

        for treatment in [None, Some(NullTreatment::RespectNulls)] {
            let rewritten = ScanHintRule::optimize(last_value_aggregate_with_null_treatments(
                scan_plan(provider.clone(), "t"),
                [treatment, treatment],
            ))
            .unwrap()
            .data;
            assert_eq!(
                scan_requests(&rewritten)[0].series_row_selector,
                Some(TimeSeriesRowSelector::LastRow { after_merge: false })
            );
        }

        // One IGNORE NULLS member prevents the shared scan selector for every
        // aggregate in the group, including the member that respects nulls.
        let rewritten = ScanHintRule::optimize(last_value_aggregate_with_null_treatments(
            scan_plan(provider, "t"),
            [None, Some(NullTreatment::IgnoreNulls)],
        ))
        .unwrap()
        .data;
        assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);
    }

    #[test]
    fn single_evaluation_last_value_aggregate_keeps_legacy_selector() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let rewritten = ScanHintRule::optimize(single_evaluation(last_value_aggregate(scan_plan(
            provider, "t",
        ))))
        .unwrap()
        .data;

        assert_eq!(
            scan_requests(&rewritten)[0].series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: false })
        );
    }

    #[test]
    fn single_evaluation_allows_second_to_millisecond_time_index_cast() {
        let provider = Arc::new(mock_table_provider_with_timestamp(
            RegionId::new(1, 1),
            ConcreteDataType::timestamp_second_datatype(),
        ));
        let input = LogicalPlanBuilder::from(scan_plan(provider, "t"))
            .project(vec![
                Expr::Cast(Cast::new(
                    Box::new(Expr::Column(Column::new(Some("t"), "ts"))),
                    DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                ))
                .alias("ts"),
            ])
            .unwrap()
            .build()
            .unwrap();
        let rewritten = ScanHintRule::optimize(single_evaluation(input))
            .unwrap()
            .data;

        assert_eq!(
            scan_requests(&rewritten)[0].series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
    }

    #[test]
    fn single_evaluation_uses_last_row_for_microsecond_and_nanosecond_time_indexes() {
        for timestamp_type in [
            ConcreteDataType::timestamp_microsecond_datatype(),
            ConcreteDataType::timestamp_nanosecond_datatype(),
        ] {
            let direct_provider = Arc::new(mock_table_provider_with_timestamp(
                RegionId::new(1, 1),
                timestamp_type.clone(),
            ));
            let direct =
                ScanHintRule::optimize(single_evaluation(scan_plan(direct_provider, "direct")))
                    .unwrap()
                    .data;
            assert_eq!(
                scan_requests(&direct)[0].series_row_selector,
                Some(TimeSeriesRowSelector::LastRow { after_merge: true })
            );

            let projection_provider = Arc::new(mock_table_provider_with_timestamp(
                RegionId::new(1, 1),
                timestamp_type,
            ));
            let projection = LogicalPlanBuilder::from(scan_plan(projection_provider, "projection"))
                .project(vec![col("ts")])
                .unwrap()
                .build()
                .unwrap();
            let projected = ScanHintRule::optimize(single_evaluation(projection))
                .unwrap()
                .data;
            assert_eq!(
                scan_requests(&projected)[0].series_row_selector,
                Some(TimeSeriesRowSelector::LastRow { after_merge: true })
            );
        }
    }

    #[test]
    fn single_evaluation_rejects_lossy_microsecond_and_nanosecond_time_index_casts() {
        for timestamp_type in [
            ConcreteDataType::timestamp_microsecond_datatype(),
            ConcreteDataType::timestamp_nanosecond_datatype(),
        ] {
            let provider = Arc::new(mock_table_provider_with_timestamp(
                RegionId::new(1, 1),
                timestamp_type,
            ));
            let input = LogicalPlanBuilder::from(scan_plan(provider, "t"))
                .project(vec![
                    Expr::Cast(Cast::new(
                        Box::new(Expr::Column(Column::new(Some("t"), "ts"))),
                        DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                    ))
                    .alias("ts"),
                ])
                .unwrap()
                .build()
                .unwrap();
            let rewritten = ScanHintRule::optimize(single_evaluation(input))
                .unwrap()
                .data;

            assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);
        }
    }

    #[test]
    fn single_evaluation_rejects_unresolved_time_index_cast_qualifier() {
        let provider = Arc::new(mock_table_provider_with_timestamp(
            RegionId::new(1, 1),
            ConcreteDataType::timestamp_second_datatype(),
        ));
        let input = LogicalPlanBuilder::from(scan_plan(provider, "t"))
            .project(vec![col("ts")])
            .unwrap()
            .build()
            .unwrap();
        let LogicalPlan::Projection(projection) = input else {
            unreachable!();
        };
        let unresolved_cast = Expr::Cast(Cast::new(
            Box::new(Expr::Column(Column::new(Some("missing"), "ts"))),
            DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        ))
        .alias("ts");

        assert!(!single_evaluation_projection_expr_allowed(
            &unresolved_cast,
            &projection
        ));
    }

    #[test]
    fn single_evaluation_rejects_projection_expressions_that_change_rows() {
        let invalid_projections = [
            vec![col("ts").alias("renamed"), col("ts")],
            vec![
                Expr::BinaryExpr(datafusion_expr::expr::BinaryExpr::new(
                    Box::new(col("v0")),
                    datafusion_expr::Operator::Plus,
                    Box::new(lit(1.0_f64)),
                ))
                .alias("v0"),
                col("ts"),
            ],
            vec![
                Expr::Cast(Cast::new(
                    Box::new(col("ts")),
                    DataType::Timestamp(ArrowTimeUnit::Second, None),
                ))
                .alias("ts"),
            ],
            vec![
                Expr::Cast(Cast::new(Box::new(col("v0")), DataType::Int64)).alias("v0"),
                col("ts"),
            ],
            vec![
                Expr::Cast(Cast::new(
                    Box::new(col("ts")),
                    DataType::Timestamp(ArrowTimeUnit::Microsecond, None),
                ))
                .alias("ts"),
            ],
            vec![
                Expr::Cast(Cast::new(
                    Box::new(col("ts")),
                    DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
                ))
                .alias("ts"),
            ],
        ];

        for expressions in invalid_projections {
            let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
            let input = LogicalPlanBuilder::from(scan_plan(provider, "t"))
                .project(expressions)
                .unwrap()
                .build()
                .unwrap();
            let rewritten = ScanHintRule::optimize(single_evaluation(input))
                .unwrap()
                .data;

            assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);
        }
    }

    #[test]
    fn range_evaluation_does_not_set_last_row() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = instant_plan(provider.clone(), 2000);
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;

        assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);

        assert_eq!(provider.scan_request().series_row_selector, None);
    }

    #[test]
    fn outer_residual_filter_does_not_block_last_row() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = LogicalPlanBuilder::from(single_evaluation(scan_plan(provider, "t")))
            .filter(col("v0").gt(lit(1.0_f64)))
            .unwrap()
            .build()
            .unwrap();
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;

        assert_eq!(
            scan_requests(&rewritten)[0].series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
    }

    #[test]
    fn branch_local_residual_filter_isolation_in_both_orders() {
        for filtered_first in [true, false] {
            let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
            let filtered = single_evaluation(
                LogicalPlanBuilder::from(scan_plan(provider.clone(), "filtered"))
                    .filter(col("v0").gt(lit(1.0_f64)))
                    .unwrap()
                    .build()
                    .unwrap(),
            );
            let plain = single_evaluation(scan_plan(provider.clone(), "plain"));
            let union = if filtered_first {
                LogicalPlanBuilder::from(filtered)
                    .union(plain)
                    .unwrap()
                    .build()
                    .unwrap()
            } else {
                LogicalPlanBuilder::from(plain)
                    .union(filtered)
                    .unwrap()
                    .build()
                    .unwrap()
            };
            let rewritten = ScanHintRule::optimize(union).unwrap().data;
            let requests = scan_requests_with_names(&rewritten)
                .into_iter()
                .collect::<HashMap<_, _>>();

            assert_eq!(requests["filtered"].series_row_selector, None);
            assert_eq!(
                requests["plain"].series_row_selector,
                Some(TimeSeriesRowSelector::LastRow { after_merge: true })
            );
            assert_eq!(provider.scan_request().series_row_selector, None);
        }
    }

    #[test]
    fn union_inside_single_evaluation_blocks_both_branches() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let union = LogicalPlanBuilder::from(scan_plan(provider.clone(), "left"))
            .union(scan_plan(provider, "right"))
            .unwrap()
            .build()
            .unwrap();
        let rewritten = ScanHintRule::optimize(single_evaluation(union))
            .unwrap()
            .data;

        assert_eq!(
            scan_requests(&rewritten)
                .into_iter()
                .map(|request| request.series_row_selector)
                .collect::<Vec<_>>(),
            vec![None, None]
        );
    }

    #[test]
    fn residual_time_filters_do_not_set_last_row() {
        for predicate in [
            col("ts").lt(lit(1_i64)),
            Expr::Cast(Cast::new(Box::new(col("ts")), DataType::Int64)).gt(lit(1_i64)),
        ] {
            let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
            let input = LogicalPlanBuilder::from(scan_plan(provider, "t"))
                .filter(predicate)
                .unwrap()
                .build()
                .unwrap();
            let rewritten = ScanHintRule::optimize(single_evaluation(input))
                .unwrap()
                .data;

            assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);
        }
    }

    #[test]
    fn inner_single_evaluation_resets_residual_filter() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let filtered = LogicalPlanBuilder::from(single_evaluation(scan_plan(provider, "t")))
            .filter(col("v0").gt(lit(1.0_f64)))
            .unwrap()
            .build()
            .unwrap();
        let rewritten = ScanHintRule::optimize(single_evaluation(filtered))
            .unwrap()
            .data;

        assert_eq!(
            scan_requests(&rewritten)[0].series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
    }

    #[test]
    fn single_evaluation_scan_filters_decide_last_row() {
        let last_row = Some(TimeSeriesRowSelector::LastRow { after_merge: true });
        let cases = [
            (col("k0").eq(lit("tag")), last_row),
            (col("ts").gt_eq(lit(1_i64)), last_row),
            (
                Expr::Cast(Cast::new(Box::new(col("ts")), DataType::Int64)).gt(lit(1_i64)),
                None,
            ),
            (col("ts").gt(col("k0")), None),
            (col("v0").gt(lit(1.0_f64)), None),
            (col("unknown").eq(lit(1_i64)), None),
        ];
        for (filter, expected) in cases {
            let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
            let plan = instant_plan_with_filters(provider, vec![filter.clone()]);
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;

            assert_eq!(
                scan_requests(&rewritten)[0].series_row_selector,
                expected,
                "{filter}"
            );
        }
    }

    #[test]
    fn expression_subquery_isolated_from_outer_single_evaluation() {
        let outer_provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let inner_provider = Arc::new(mock_table_provider(RegionId::new(2, 1)));
        let plan = instant_with_expression_subquery(
            outer_provider.clone(),
            instant_plan_named(inner_provider, "inner", 2000),
            1000,
        );
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;

        let requests = scan_requests_with_names(&rewritten)
            .into_iter()
            .collect::<HashMap<_, _>>();
        assert_eq!(requests["outer"].series_row_selector, None);
        assert_eq!(requests["inner"].series_row_selector, None);
    }

    #[test]
    fn expression_subquery_can_start_its_own_single_evaluation() {
        let outer_provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let inner_provider = Arc::new(mock_table_provider(RegionId::new(2, 1)));
        let plan = instant_with_expression_subquery(
            outer_provider,
            instant_plan_named(inner_provider, "inner", 1000),
            1000,
        );
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;

        let requests = scan_requests_with_names(&rewritten)
            .into_iter()
            .collect::<HashMap<_, _>>();
        assert_eq!(requests["outer"].series_row_selector, None);
        assert_eq!(
            requests["inner"].series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
    }

    #[test]
    fn nested_single_outer_range_inner_does_not_set_inner_last_row() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = instant_plan_named(provider.clone(), "nested", 2000);
        let plan = instant_over(1000, plan);
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;
        assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);
        assert_eq!(provider.scan_request().series_row_selector, None);
    }

    #[test]
    fn nested_range_outer_single_inner_sets_inner_last_row() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = instant_plan_named(provider.clone(), "nested", 1000);
        let plan = instant_over(2000, plan);
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;
        assert_eq!(
            scan_requests(&rewritten)[0].series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
    }

    #[test]
    fn shared_provider_isolated_between_single_and_range_scans() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = LogicalPlanBuilder::from(instant_plan(provider.clone(), 1000))
            .union(instant_plan(provider.clone(), 2000))
            .unwrap()
            .build()
            .unwrap();
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;
        let requests = scan_requests(&rewritten);

        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
        assert_eq!(requests[1].series_row_selector, None);
        assert_eq!(provider.scan_request().series_row_selector, None);
    }

    #[test]
    fn set_order_hint() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let table_source = Arc::new(DefaultTableSource::new(provider.clone()));
        let plan = LogicalPlanBuilder::scan("t", table_source, None)
            .unwrap()
            .sort(vec![col("ts").sort(true, false)])
            .unwrap()
            .sort(vec![col("ts").sort(false, true)])
            .unwrap()
            .build()
            .unwrap();

        let rewritten = ScanHintRule::optimize(plan).unwrap().data;

        // should read the first (with `.sort(true, false)`) sort option
        let scan_req = scan_requests(&rewritten)[0].clone();
        assert_eq!(
            OrderOption {
                name: "ts".to_string(),
                options: SortOptions {
                    descending: false,
                    nulls_first: false
                }
            },
            scan_req.output_ordering.as_ref().unwrap()[0]
        );
    }

    #[test]
    fn set_time_series_row_selector_hint() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = last_value_aggregate(scan_plan(provider.clone(), "t"));

        let rewritten = ScanHintRule::optimize(plan).unwrap().data;

        let scan_req = scan_requests(&rewritten)[0].clone();
        assert_eq!(
            scan_req.series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: false })
        );
    }

    #[test]
    fn set_order_hint_sets_per_series_distribution_for_tsid_sort() {
        let provider = Arc::new(mock_table_provider_with_tsid(RegionId::new(1, 1)));
        let table_source = Arc::new(DefaultTableSource::new(provider.clone()));
        let plan = LogicalPlanBuilder::scan("t", table_source, None)
            .unwrap()
            .sort(vec![
                col(DATA_SCHEMA_TSID_COLUMN_NAME).sort(true, true),
                col("ts").sort(true, true),
            ])
            .unwrap()
            .build()
            .unwrap();

        let rewritten = ScanHintRule::optimize(plan).unwrap().data;

        let scan_req = scan_requests(&rewritten)[0].clone();
        assert_eq!(
            scan_req.distribution,
            Some(TimeSeriesDistribution::PerSeries)
        );
    }

    /// A `FusedSeries` node over `input`, bound to the tree a bare selector compiles to.
    ///
    /// The rule reads the plan shape, not what the node computes, so the simplest shape the
    /// compiler accepts is enough for these tests.
    fn fused_series(input: LogicalPlan) -> LogicalPlan {
        let stmt = promql_parser::parser::EvalStmt {
            expr: parser::parse("some_metric").unwrap(),
            start: UNIX_EPOCH,
            end: UNIX_EPOCH
                .checked_add(Duration::from_secs(100_000))
                .unwrap(),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(1),
        };
        let series_schema = Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec { name: "v0".into() }]),
            eval_grid: None,
        });
        let tree = compile(
            &stmt,
            Arc::clone(&series_schema),
            SeriesOrdering::KeyThenTime,
        )
        .unwrap();
        let binding = FusedSeriesBinding {
            grid: statement_grid(&stmt).unwrap(),
            metric_name: Some("some_metric".into()),
            time_index: "ts".to_string(),
            tags: Vec::new(),
        };
        let output_schema: DFSchemaRef = Arc::new(
            DFSchema::new_with_metadata(
                vec![
                    (None, Arc::new(Field::new("v0", DataType::Float64, true))),
                    (
                        None,
                        Arc::new(Field::new(
                            "ts",
                            DataType::Timestamp(TimeUnit::Millisecond, None),
                            false,
                        )),
                    ),
                ],
                Default::default(),
            )
            .unwrap(),
        );

        LogicalPlan::Extension(Extension {
            node: Arc::new(
                FusedSeries::try_new(
                    Arc::from("some_metric"),
                    tree,
                    binding,
                    vec![input],
                    output_schema,
                )
                .unwrap(),
            ),
        })
    }

    /// The region only packs raw series frames for a per-series request, and the node below is
    /// what reads them, so the node's own input asks for that distribution.
    #[test]
    fn a_scan_under_fused_series_asks_for_the_per_series_distribution() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = fused_series(scan_plan(provider.clone(), "t"));

        let rewritten = ScanHintRule::optimize(plan).unwrap().data;

        assert_eq!(
            scan_requests(&rewritten)[0].distribution,
            Some(TimeSeriesDistribution::PerSeries)
        );
        // The hint belongs to this use-site only, never to the shared catalog provider.
        assert_eq!(provider.scan_request().distribution, None);
    }

    /// The ordinary path: a scan with no fused node above it is left exactly as it was.
    #[test]
    fn a_scan_not_under_fused_series_keeps_its_request() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = scan_plan(provider.clone(), "t");

        let rewritten = ScanHintRule::optimize(plan).unwrap().data;

        assert_eq!(scan_requests(&rewritten)[0].distribution, None);
        assert_eq!(provider.scan_request().distribution, None);
    }

    /// Only the node's own input is a raw series reader; a scan further down feeds something else
    /// and keeps the request it had.
    #[test]
    fn a_scan_below_fused_series_input_keeps_its_request() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let scan = scan_plan(provider.clone(), "t");
        let input = LogicalPlanBuilder::from(scan)
            .project(vec![col("ts"), col("v0")])
            .unwrap()
            .build()
            .unwrap();
        let plan = fused_series(input);

        let rewritten = ScanHintRule::optimize(plan).unwrap().data;

        assert_eq!(scan_requests(&rewritten)[0].distribution, None);
    }

    fn timestamp_expr(unit: ArrowTimeUnit, value: i64) -> Expr {
        let scalar = match unit {
            ArrowTimeUnit::Second => {
                datafusion_common::ScalarValue::TimestampSecond(Some(value), None)
            }
            ArrowTimeUnit::Millisecond => {
                datafusion_common::ScalarValue::TimestampMillisecond(Some(value), None)
            }
            ArrowTimeUnit::Microsecond => {
                datafusion_common::ScalarValue::TimestampMicrosecond(Some(value), None)
            }
            ArrowTimeUnit::Nanosecond => {
                datafusion_common::ScalarValue::TimestampNanosecond(Some(value), None)
            }
        };
        lit(scalar)
    }

    fn epoch_millis(millis: i64) -> SystemTime {
        if millis >= 0 {
            UNIX_EPOCH
                .checked_add(Duration::from_millis(millis as u64))
                .unwrap()
        } else {
            UNIX_EPOCH
                .checked_sub(Duration::from_millis(millis.unsigned_abs()))
                .unwrap()
        }
    }

    fn planner_scan_bounds(unit: ArrowTimeUnit, instant_ms: i64, lookback_ms: i64) -> Expr {
        let nanos_per_tick: i128 = match unit {
            ArrowTimeUnit::Second => 1_000_000_000,
            ArrowTimeUnit::Millisecond => 1_000_000,
            ArrowTimeUnit::Microsecond => 1_000,
            ArrowTimeUnit::Nanosecond => 1,
        };
        let tick = |millis: i64| -> i64 {
            i64::try_from((i128::from(millis) * 1_000_000).div_euclid(nanos_per_tick)).unwrap()
        };
        col("ts")
            .gt(timestamp_expr(unit, tick(instant_ms - lookback_ms)))
            .and(col("ts").lt_eq(timestamp_expr(unit, tick(instant_ms))))
    }

    fn ms_bounds(lower_ms: i64, upper_ms: i64) -> Expr {
        col("ts")
            .gt(timestamp_expr(ArrowTimeUnit::Millisecond, lower_ms))
            .and(col("ts").lt_eq(timestamp_expr(ArrowTimeUnit::Millisecond, upper_ms)))
    }

    fn native_plan_for_stmt(
        provider: Arc<DummyTableProvider>,
        query: &str,
        stmt: promql_parser::parser::EvalStmt,
        filters: Vec<Expr>,
        input_time_unit: Option<RawTimeUnit>,
    ) -> LogicalPlan {
        let series_schema = Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec { name: "v0".into() }]),
            eval_grid: None,
        });
        let mut tree = compile(
            &stmt,
            Arc::clone(&series_schema),
            SeriesOrdering::KeyThenTime,
        )
        .unwrap();
        let input_time_unit = input_time_unit.unwrap_or_else(|| {
            RawTimeUnit::from(
                provider
                    .region_metadata()
                    .time_index_type()
                    .unit()
                    .as_arrow_time_unit(),
            )
        });
        tree = NativeTree::try_new(tree.root().with_input_time_units(&[input_time_unit])).unwrap();
        let mut scan = scan_plan(provider, "t");
        if let LogicalPlan::TableScan(table_scan) = &mut scan {
            table_scan.filters = filters;
        }
        let binding = FusedSeriesBinding {
            grid: statement_grid(&stmt).unwrap(),
            metric_name: Some("some_metric".into()),
            time_index: "ts".to_string(),
            tags: Vec::new(),
        };
        let output_schema: DFSchemaRef = Arc::new(
            DFSchema::new_with_metadata(
                vec![
                    (None, Arc::new(Field::new("v0", DataType::Float64, true))),
                    (
                        None,
                        Arc::new(Field::new(
                            "ts",
                            DataType::Timestamp(TimeUnit::Millisecond, None),
                            false,
                        )),
                    ),
                ],
                Default::default(),
            )
            .unwrap(),
        );
        LogicalPlan::Extension(Extension {
            node: Arc::new(
                FusedSeries::try_new(Arc::from(query), tree, binding, vec![scan], output_schema)
                    .unwrap(),
            ),
        })
    }

    fn native_instant_plan(
        provider: Arc<DummyTableProvider>,
        query: &str,
        instant_ms: i64,
        lookback_ms: u64,
        filters: Vec<Expr>,
    ) -> LogicalPlan {
        native_instant_plan_with_unit(provider, query, instant_ms, lookback_ms, filters, None)
    }

    fn native_instant_plan_with_unit(
        provider: Arc<DummyTableProvider>,
        query: &str,
        instant_ms: i64,
        lookback_ms: u64,
        filters: Vec<Expr>,
        input_time_unit: Option<RawTimeUnit>,
    ) -> LogicalPlan {
        let instant = epoch_millis(instant_ms);
        let stmt = promql_parser::parser::EvalStmt {
            expr: parser::parse(query).unwrap(),
            start: instant,
            end: instant,
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_millis(lookback_ms),
        };
        native_plan_for_stmt(provider, query, stmt, filters, input_time_unit)
    }

    fn native_partial_plan(
        provider: Arc<DummyTableProvider>,
        query: &str,
        instant_ms: i64,
        lookback_ms: u64,
        filters: Vec<Expr>,
    ) -> LogicalPlan {
        let plan = native_instant_plan(provider, query, instant_ms, lookback_ms, filters);
        let LogicalPlan::Extension(Extension { node }) = plan else {
            unreachable!();
        };
        let fused = node.as_any().downcast_ref::<FusedSeries>().unwrap();
        let (partial, _) = FusedSeries::split_aggregate(fused.tree(), "ts")
            .unwrap()
            .expect("aggregate splits");
        let binding = fused.binding().clone();
        let child = fused.children()[0].clone();
        LogicalPlan::Extension(Extension {
            node: Arc::new(
                FusedSeries::try_new_state_export(
                    Arc::from(fused.promql()),
                    partial,
                    binding,
                    vec![child],
                )
                .unwrap(),
            ),
        })
    }

    fn native_range_plan(
        provider: Arc<DummyTableProvider>,
        query: &str,
        end_secs: u64,
        filters: Vec<Expr>,
    ) -> LogicalPlan {
        let stmt = promql_parser::parser::EvalStmt {
            expr: parser::parse(query).unwrap(),
            start: UNIX_EPOCH,
            end: UNIX_EPOCH
                .checked_add(Duration::from_secs(end_secs))
                .unwrap(),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(1),
        };
        native_plan_for_stmt(provider, query, stmt, filters, None)
    }

    #[test]
    fn native_instant_tag_and_repeated_bounds_set_last_row() {
        let bounds = planner_scan_bounds(ArrowTimeUnit::Millisecond, 0, 1000);
        let safe_upper = col("ts").lt_eq(timestamp_expr(ArrowTimeUnit::Millisecond, 0));
        for filters in [
            vec![bounds.clone(), col("k0").eq(lit("tag"))],
            vec![bounds.clone(), bounds.clone()],
            vec![safe_upper.clone(), ms_bounds(-1000, 0), ms_bounds(-1000, 5)],
            vec![bounds, safe_upper],
        ] {
            let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
            let plan = native_instant_plan(provider, "some_metric", 0, 1000, filters);
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;

            assert_eq!(
                scan_requests(&rewritten)[0].series_row_selector,
                Some(TimeSeriesRowSelector::LastRow { after_merge: true })
            );
        }
    }

    #[test]
    fn native_instant_negative_instant_and_exclusive_bound_set_last_row() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = native_instant_plan(
            provider.clone(),
            "some_metric",
            -1,
            1000,
            vec![planner_scan_bounds(ArrowTimeUnit::Millisecond, -1, 1000)],
        );
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;
        assert_eq!(
            scan_requests(&rewritten)[0].series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
        assert_eq!(provider.scan_request().series_row_selector, None);

        for (upper_ms, expected) in [(1, true), (2, false)] {
            let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
            let plan = native_instant_plan(
                provider,
                "some_metric",
                0,
                1000,
                vec![col("ts").lt(timestamp_expr(ArrowTimeUnit::Millisecond, upper_ms))],
            );
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;
            assert_eq!(
                scan_requests(&rewritten)[0].series_row_selector,
                expected.then_some(TimeSeriesRowSelector::LastRow { after_merge: true }),
                "upper < {upper_ms}"
            );
        }
    }

    #[test]
    fn native_instant_units_require_stored_unit_upper_bound() {
        for (unit, timestamp_type, future_tick) in [
            (
                ArrowTimeUnit::Second,
                ConcreteDataType::timestamp_second_datatype(),
                2,
            ),
            (
                ArrowTimeUnit::Microsecond,
                ConcreteDataType::timestamp_microsecond_datatype(),
                1_000_001,
            ),
            (
                ArrowTimeUnit::Nanosecond,
                ConcreteDataType::timestamp_nanosecond_datatype(),
                1_000_000_001,
            ),
        ] {
            let provider =
                mock_table_provider_with_timestamp(RegionId::new(1, 1), timestamp_type.clone());
            let plan = native_instant_plan(
                Arc::new(provider),
                "some_metric",
                1000,
                1000,
                vec![planner_scan_bounds(unit, 1000, 1000)],
            );
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;
            assert_eq!(
                scan_requests(&rewritten)[0].series_row_selector,
                Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
                "{unit:?}"
            );

            let provider = mock_table_provider_with_timestamp(RegionId::new(1, 1), timestamp_type);
            let future = col("ts")
                .gt(timestamp_expr(unit, 0))
                .and(col("ts").lt_eq(timestamp_expr(unit, future_tick)));
            let plan =
                native_instant_plan(Arc::new(provider), "some_metric", 1000, 1000, vec![future]);
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;
            assert_eq!(
                scan_requests(&rewritten)[0].series_row_selector,
                None,
                "{unit:?}"
            );
        }

        let provider = mock_table_provider_with_timestamp(
            RegionId::new(1, 1),
            ConcreteDataType::timestamp_microsecond_datatype(),
        );
        let plan = native_instant_plan_with_unit(
            Arc::new(provider),
            "some_metric",
            1000,
            1000,
            vec![planner_scan_bounds(ArrowTimeUnit::Microsecond, 1000, 1000)],
            Some(RawTimeUnit::Millisecond),
        );
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;
        assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);
    }

    #[test]
    fn native_instant_unsafe_filters_do_not_set_last_row() {
        let bounds = planner_scan_bounds(ArrowTimeUnit::Millisecond, 0, 1000);
        let ts = |value| timestamp_expr(ArrowTimeUnit::Millisecond, value);
        let cast = Expr::Cast(Cast::new(
            Box::new(col("ts")),
            DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        ))
        .gt_eq(ts(0));
        for unsafe_filter in [
            col("ts").not_eq(ts(0)),
            col("ts").gt_eq(ts(0)).or(col("ts").lt_eq(ts(5))),
            col("v0").gt(lit(1.0_f64)),
            col("ts").gt(col("k0")),
            cast,
            col("unknown").eq(lit(1_i64)),
        ] {
            let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
            let plan = native_instant_plan(
                provider.clone(),
                "some_metric",
                0,
                1000,
                vec![bounds.clone(), unsafe_filter],
            );
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;

            assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);
            assert_eq!(provider.scan_request().series_row_selector, None);
        }
    }

    #[test]
    fn native_instant_unbounded_and_future_bounds_do_not_set_last_row() {
        for filters in [
            vec![],
            vec![col("ts").gt(timestamp_expr(ArrowTimeUnit::Millisecond, -1000))],
            vec![col("k0").eq(lit("tag"))],
            vec![ms_bounds(-1000, 1)],
            vec![ms_bounds(-1000, 5)],
            vec![ms_bounds(-1000, 1), ms_bounds(-1000, 1)],
        ] {
            let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
            let plan = native_instant_plan(provider, "some_metric", 0, 1000, filters);
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;

            assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);
        }
    }

    #[test]
    fn native_instant_overflow_and_zero_lookback_do_not_set_last_row() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let overflow = col("ts").lt_eq(timestamp_expr(ArrowTimeUnit::Millisecond, i64::MAX));
        let plan = native_instant_plan(provider.clone(), "some_metric", 0, 1000, vec![overflow]);
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;
        assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);

        let zero_bound = col("ts")
            .gt_eq(timestamp_expr(ArrowTimeUnit::Millisecond, 0))
            .and(col("ts").lt_eq(timestamp_expr(ArrowTimeUnit::Millisecond, 0)));
        let plan = native_instant_plan(provider, "some_metric", 0, 0, vec![zero_bound]);
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;
        assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);
    }

    #[test]
    fn native_instant_non_single_point_or_non_direct_shapes_do_not_set_last_row() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = native_range_plan(
            provider.clone(),
            "some_metric",
            100,
            vec![ms_bounds(-1000, 100_000)],
        );
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;
        assert_eq!(scan_requests(&rewritten)[0].series_row_selector, None);

        for (query, filters) in [
            ("some_metric offset 1m", vec![ms_bounds(-61_000, -60_000)]),
            ("some_metric @ 300", vec![ms_bounds(299_000, 300_000)]),
            (
                "timestamp(some_metric offset 1m)",
                vec![ms_bounds(-61_000, -60_000)],
            ),
            ("rate(some_metric[5m])", vec![ms_bounds(-300_000, 0)]),
        ] {
            let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
            let plan = native_instant_plan(provider, query, 0, 1000, filters);
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;
            assert_eq!(
                scan_requests(&rewritten)[0].series_row_selector,
                None,
                "{query}"
            );
        }
    }

    #[test]
    fn native_instant_under_partial_aggregate_sets_last_row() {
        for query in [
            "count(some_metric)",
            "sum by (k0) (some_metric)",
            "avg without (k0) (some_metric)",
        ] {
            let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
            let plan = native_partial_plan(
                provider.clone(),
                query,
                0,
                1000,
                vec![planner_scan_bounds(ArrowTimeUnit::Millisecond, 0, 1000)],
            );
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;

            assert_eq!(
                scan_requests(&rewritten)[0].series_row_selector,
                Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
                "{query}"
            );
            assert_eq!(provider.scan_request().series_row_selector, None, "{query}");
        }
    }

    #[test]
    fn native_instant_partial_aggregate_keeps_safety_and_placement_checks() {
        let bounds = || vec![planner_scan_bounds(ArrowTimeUnit::Millisecond, 0, 1000)];
        let provider = || Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plans = [
            (
                "complete aggregate",
                native_instant_plan(provider(), "count(some_metric)", 0, 1000, bounds()),
            ),
            (
                "unsafe upper bound",
                native_partial_plan(
                    provider(),
                    "sum by (k0) (some_metric)",
                    0,
                    1000,
                    vec![ms_bounds(-1000, 1)],
                ),
            ),
            (
                "unsafe field filter",
                native_partial_plan(
                    provider(),
                    "sum by (k0) (some_metric)",
                    0,
                    1000,
                    vec![
                        planner_scan_bounds(ArrowTimeUnit::Millisecond, 0, 1000),
                        col("v0").gt(lit(1.0_f64)),
                    ],
                ),
            ),
            (
                "offset selector",
                native_partial_plan(
                    provider(),
                    "sum by (k0) (some_metric offset 1m)",
                    0,
                    1000,
                    vec![ms_bounds(-61_000, -60_000)],
                ),
            ),
            (
                "range prefix",
                native_partial_plan(
                    provider(),
                    "sum by (k0) (rate(some_metric[5m]))",
                    0,
                    1000,
                    vec![ms_bounds(-300_000, 0)],
                ),
            ),
        ];
        for (label, plan) in plans {
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;
            assert_eq!(
                scan_requests(&rewritten)[0].series_row_selector,
                None,
                "{label}"
            );
        }
    }

    #[test]
    fn native_instant_timestamp_value_sets_last_row() {
        let provider = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let plan = native_instant_plan(
            provider,
            "timestamp(some_metric)",
            0,
            1000,
            vec![planner_scan_bounds(ArrowTimeUnit::Millisecond, 0, 1000)],
        );
        let rewritten = ScanHintRule::optimize(plan).unwrap().data;

        assert_eq!(
            scan_requests(&rewritten)[0].series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
    }

    #[test]
    fn filter_dictionary_hint_covers_columns_only_compared_with_literals() {
        use datafusion::functions_aggregate::expr_fn::count;
        use datafusion_expr::in_list;

        let region_id = RegionId::new(1, 1);
        let mut builder = RegionMetadataBuilder::new(region_id);
        for (id, name, data_type, semantic_type) in [
            (1, "k0", ConcreteDataType::string_datatype(), SemanticType::Tag),
            (
                2,
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                SemanticType::Timestamp,
            ),
            (3, "level", ConcreteDataType::string_datatype(), SemanticType::Field),
            (4, "service", ConcreteDataType::string_datatype(), SemanticType::Field),
        ] {
            builder.push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(name, data_type, id != 2),
                semantic_type,
                column_id: id,
            });
        }
        builder.primary_key(vec![1]);
        let metadata = Arc::new(builder.build().unwrap());
        let provider = Arc::new(DummyTableProvider::new(
            region_id,
            Arc::new(MetaRegionEngine::with_metadata(metadata.clone()).with_engine_name("mito")),
            metadata,
        ));
        let hinted = |plan: LogicalPlan| {
            let rewritten = ScanHintRule::optimize(plan).unwrap().data;
            let mut names: Vec<_> = scan_requests(&rewritten)[0]
                .physical_type_hints
                .keys()
                .cloned()
                .collect();
            names.sort();
            names
        };
        let filtered = |predicate: Expr| {
            LogicalPlanBuilder::from(scan_plan(provider.clone(), "t"))
                .filter(predicate)
                .unwrap()
        };
        let count_by = |predicate: Expr, groups: Vec<Expr>| {
            filtered(predicate)
                .aggregate(groups, vec![count(lit(1i64))])
                .unwrap()
                .build()
                .unwrap()
        };

        assert_eq!(hinted(count_by(col("level").eq(lit("ERROR")), vec![])), ["level"]);
        assert_eq!(
            hinted(count_by(
                in_list(col("level"), vec![lit("ERROR"), lit("WARN")], false)
                    .and(lit("x").not_eq(col("service")))
                    .and(col("k0").is_not_null()),
                vec![],
            )),
            ["level", "service"]
        );
        // The group reads `service`, so only `level` is hinted.
        assert_eq!(
            hinted(count_by(
                col("level").eq(lit("ERROR")).and(col("service").eq(lit("api"))),
                vec![col("service")],
            )),
            ["level"]
        );
        // A non-literal comparison reads the strings.
        assert!(
            hinted(count_by(
                col("level")
                    .eq(lit("ERROR"))
                    .or(col("level").like(lit("E%"))),
                vec![],
            ))
            .is_empty()
        );
        assert!(hinted(count_by(col("level").eq(col("service")), vec![])).is_empty());
        // A projection that outputs the column, or a node that passes it on.
        let projected = filtered(col("level").eq(lit("ERROR")))
            .project(vec![col("ts"), col("level")])
            .unwrap()
            .build()
            .unwrap();
        assert!(hinted(projected).is_empty());
        let limited = filtered(col("level").eq(lit("ERROR")))
            .limit(0, Some(10))
            .unwrap()
            .project(vec![col("ts")])
            .unwrap()
            .build()
            .unwrap();
        assert!(hinted(limited).is_empty());
        let projected = filtered(col("level").eq(lit("ERROR")))
            .project(vec![col("ts")])
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(hinted(projected), ["level"]);
    }
}
