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

//! Materialized broadcast join rewrite for `INNER`, `LEFT`, `RIGHT` and ordinary `SEMI`/`ANTI`
//! joins of two distributed scans.
//!
//! The rewrite itself lives in
//! [`DatafusionQueryEngine::create_physical_plan`](crate::datafusion::DatafusionQueryEngine),
//! which runs it on the optimized plan when the session sets `experimental_dist_join`. This module
//! collects the candidate joins of a plan ([`candidate_joins`]), prices them from the region
//! statistics of the query ([`DistJoinStats`]) and decides whether those statistics favor a
//! broadcast build side ([`DistJoinStats::favors_right_build`]) of at most
//! `MAX_BROADCAST_BUILD_BYTES`. The plan it runs on already carries the `MergeScan` boundaries
//! `DistPlannerAnalyzer` assigns; the broadcast stage the rewrite builds publishes no remote
//! dynamic filter producer id.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use common_meta::datanode::RegionStat;
use common_meta::rpc::router::RegionRoute;
use datafusion::datasource::DefaultTableSource;
use datafusion_expr::utils::{can_hash, find_valid_equijoin_key_pair, split_conjunction};
use datafusion_expr::{
    Expr, ExprSchemable, Join, JoinType, LogicalPlan, Operator, Projection, TableScan,
};
use store_api::region_engine::RegionRole;
use store_api::storage::RegionId;
use table::metadata::{TableId, TableType};
use table::table::adapter::DfTableProviderAdapter;

use crate::dist_plan::{MergeScanLogicalPlan, PredicateExtractor, RouteLayout};

/// Region count and disk usage for one side of a broadcast candidate.
///
/// Disk bytes are summed from each priced region's own reported size rather than the filtered
/// input size: a partition predicate narrower than a selected region still pays that region's
/// full reported size, while shared SSTs owned by another region are counted only when their
/// owner is in the priced set and still references them (not after the owner compacts them away
/// or a merge removes it from the route).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DistJoinTableStats {
    /// Sum of approximate disk bytes reported by the priced regions. May exceed the filtered
    /// input when a partition predicate is narrower than a region, and omits shared SSTs whose
    /// owner is not priced or no longer references them.
    pub total_bytes: u64,
    /// Number of regions included in this price.
    pub region_count: usize,
}

/// The sorted region selection and route layout that pruning selected for one candidate table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PricedJoinRegions {
    pub regions: Vec<RegionId>,
    pub route_layout: RouteLayout,
}

/// Selected-region probe price and physical routing snapshot for one pruned table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SelectedProbeStats {
    /// Selected-region disk bytes and region count, consulted only when this table is priced as
    /// the probe side.
    pub stats: DistJoinTableStats,
    /// Sorted region IDs and route layout that `stats` priced, revalidated against the broadcast
    /// `MergeScanExec` after physical planning.
    pub regions: Vec<RegionId>,
    pub route_layout: RouteLayout,
}

/// Per-table statistics fetched for the cost heuristic of one query.
///
/// Built when
/// [`DatafusionQueryEngine::create_physical_plan`](crate::datafusion::DatafusionQueryEngine)
/// sees the session opt-in (`SET experimental_dist_join = true`) on a plausible candidate join,
/// and passed to the rewrite of the same call.
#[derive(Debug, Clone, Default)]
pub(crate) struct DistJoinStats {
    /// Whole-table statistics per table id of the candidate tables of the query. Always used to
    /// price the build side (and check [`MAX_BROADCAST_BUILD_BYTES`]), and used to price the
    /// probe side when no entry is recorded in [`Self::selected_probes`].
    pub tables: BTreeMap<TableId, DistJoinTableStats>,
    /// Selected-region probe statistics and route layout per pruned table when selected-region
    /// costing was used.
    pub selected_probes: BTreeMap<TableId, SelectedProbeStats>,
}

/// Upper bound on the disk bytes of a broadcast build table, checked while the rewrite is
/// planned.
///
/// The build side is materialized in the frontend's memory, so the rewrite is only planned when
/// the statistics of the build table stay at or below this bound; a larger build table keeps the
/// frontend join. This is the planning bound on the on-disk bytes of the build table, not the
/// limit of the running query: the materialized rows travel as one encoded region request, whose
/// 512 MiB cap (`MAX_BROADCAST_PAYLOAD_BYTES`) fails the query with `ResourcesExhausted` above it.
/// The layer that adds the fallback also charges the build batches to the query memory pool, which
/// can reject them and undo the rewrite once.
pub(crate) const MAX_BROADCAST_BUILD_BYTES: u64 = 64 * 1024 * 1024;

impl DistJoinStats {
    /// Pricing statistics for `table_id` when it acts as the probe side: uses selected-region
    /// statistics when available, otherwise falls back to whole-table statistics.
    pub fn probe_stats(&self, table_id: TableId) -> Option<DistJoinTableStats> {
        self.selected_probes
            .get(&table_id)
            .map(|selected| selected.stats)
            .or_else(|| self.tables.get(&table_id).copied())
    }

    /// Pricing statistics for `table_id` when it acts as the build side: always whole-table
    /// statistics so shared SSTs read by a pruned region (such as a `SPLIT PARTITION` child) are
    /// counted while their owner region is in the route and still references them (once the owner
    /// compacts them away or a merge removes it from the route, no region reports them).
    pub fn build_stats(&self, table_id: TableId) -> Option<DistJoinTableStats> {
        self.tables.get(&table_id).copied()
    }

    /// Whether `build` should be the build side of a materialized broadcast join whose probe side
    /// is `probe`.
    ///
    /// The probe side selects the regions the join runs on, and the build side is read from
    /// every one of them. The heuristic compares the whole-table disk bytes of the build table
    /// per probe region, `N_probe * B_build`, with the disk bytes of the probe side, `P_probe`
    /// (selected regions when pruned by a partition-only filter, otherwise the whole table), and
    /// only takes the rewrite when the product is strictly smaller. Those sizes are the
    /// approximate disk sizes the regions report, not a measured or predicted amount of network
    /// traffic. Pricing the build side from the whole table keeps pruned build tables on their
    /// whole-table plans until region stats count referenced files; an underpriced probe region
    /// can lose a broadcast that whole-table pricing plans rather than underprice a build.
    ///
    /// A missing table or an overflowing product means "no". A zero `total_bytes` never gets
    /// here: every region in the price needs a nonzero report.
    pub fn favors_right_build(&self, probe: TableId, build: TableId) -> bool {
        let (Some(probe), Some(build)) = (self.probe_stats(probe), self.build_stats(build)) else {
            return false;
        };
        let Some(per_probe_region_bytes) =
            (probe.region_count as u64).checked_mul(build.total_bytes)
        else {
            return false;
        };

        per_probe_region_bytes < probe.total_bytes
    }
}

/// The two base tables of one plausible candidate join of the cost heuristic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CandidateJoin {
    /// The base table of the left side of the join.
    pub left: TableId,
    /// The base table of the right side of the join.
    pub right: TableId,
}

/// Returns the candidate joins of the analyzed `plan`, i.e. of its `EXPLAIN`/`EXPLAIN ANALYZE`
/// input: the `INNER`, `LEFT`, `RIGHT`, `LEFT`/`RIGHT` `SEMI` and `LEFT`/`RIGHT` `ANTI` joins
/// whose condition compares two sides that each resolve to a single physical base table, with
/// two different tables on the two sides.
///
/// A join of one table with itself, e.g. under two aliases, can never satisfy `N * B < B`, so it
/// is left out and its statistics are never fetched. A null-aware join loses its flag on the way
/// through the Substrait payload, so it is left out as well.
///
/// The plan is the one the analyzer leaves: `EXISTS`/`IN` subqueries are decorrelated into the
/// tree, so the joins they carry are part of the traversal, and the condition of a comma join or
/// of an `ON` clause is pushed into the join, so it is in `on` or in `filter`. Both shapes count.
/// A `USING` join is left out, because the rewrite only accepts `JoinConstraint::On`. This only
/// decides whose statistics are worth fetching; the rewrite still requires the distributed
/// `MergeScan` shape and usable statistics for the two tables.
pub(crate) fn candidate_joins(plan: &LogicalPlan) -> Vec<CandidateJoin> {
    fn collect(plan: &LogicalPlan, candidates: &mut Vec<CandidateJoin>) {
        if let LogicalPlan::Join(join) = plan
            && crate::datafusion::is_broadcast_join_eligible(join)
            && has_join_equality(join)
            && let (Some(left), Some(right)) = (
                side_base_table_id(&join.left),
                side_base_table_id(&join.right),
            )
            && left != right
        {
            candidates.push(CandidateJoin { left, right });
        }

        for input in plan.inputs() {
            collect(input, candidates);
        }
    }

    let plan = match plan {
        LogicalPlan::Explain(explain) => explain.plan.as_ref(),
        LogicalPlan::Analyze(analyze) => analyze.input.as_ref(),
        plan => plan,
    };
    let mut candidates = Vec::new();
    collect(plan, &mut candidates);
    candidates
}

/// Whether the join compares its two inputs with a hashable equality, in `on` or in `filter`.
///
/// Mirrors the rules that shape an analyzed join: `ExtractEquijoinPredicate` fills `on`, and
/// `PushDownFilter` leaves the residual predicates in `filter`.
/// [`find_valid_equijoin_key_pair`] rejects top-level equalities that do not compare the two
/// inputs (constants, same-side columns), and `can_hash` rejects operand types a hash join
/// cannot use.
fn has_join_equality(join: &Join) -> bool {
    let is_equijoin_key = |left: &Expr, right: &Expr| {
        let Ok(Some((left, right))) =
            find_valid_equijoin_key_pair(left, right, join.left.schema(), join.right.schema())
        else {
            return false;
        };
        let (Ok(left_type), Ok(right_type)) = (
            left.get_type(join.left.schema()),
            right.get_type(join.right.schema()),
        ) else {
            return false;
        };

        can_hash(&left_type) && can_hash(&right_type)
    };

    if join
        .on
        .iter()
        .any(|(left, right)| is_equijoin_key(left, right))
    {
        return true;
    }

    join.filter.as_ref().is_some_and(|filter| {
        split_conjunction(filter).into_iter().any(|expr| {
            matches!(
                expr,
                Expr::BinaryExpr(binary)
                    if binary.op == Operator::Eq && is_equijoin_key(&binary.left, &binary.right)
            )
        })
    })
}

/// The physical base table of a join side, which may be aliased, filtered or projected.
pub(crate) fn side_base_table_id(plan: &LogicalPlan) -> Option<TableId> {
    match plan {
        LogicalPlan::TableScan(scan) => physical_base_table_id(scan),
        LogicalPlan::Projection(projection) => side_base_table_id(&projection.input),
        LogicalPlan::Filter(filter) => side_base_table_id(&filter.input),
        LogicalPlan::SubqueryAlias(alias) => side_base_table_id(&alias.input),
        // The analyzed plan of a distributed query reads each side of a join through a merge
        // scan, which keeps its input out of `LogicalPlan::inputs`.
        LogicalPlan::Extension(extension) => extension
            .node
            .as_any()
            .downcast_ref::<MergeScanLogicalPlan>()
            .and_then(|merge_scan| side_base_table_id(merge_scan.input())),
        _ => None,
    }
}

/// Returns the two scan inputs of a single partition-filtered inner equijoin over distinct
/// physical tables. An outer filter, a repeated relation or a second join keeps whole-table
/// prices because [`DistJoinStats`] records one price per table ID.
pub(crate) fn partition_join_scans(mut plan: &LogicalPlan) -> Option<[&LogicalPlan; 2]> {
    let join = loop {
        plan = match plan {
            LogicalPlan::Analyze(node) => &node.input,
            LogicalPlan::Projection(node) => &node.input,
            LogicalPlan::SubqueryAlias(node) => &node.input,
            LogicalPlan::Aggregate(node) => &node.input,
            LogicalPlan::Sort(node) if node.fetch.is_none() => &node.input,
            LogicalPlan::Join(join) => break join,
            _ => return None,
        };
    };
    if join.join_type != JoinType::Inner
        || join.on.is_empty()
        || join.filter.is_some()
        || join.null_aware
        || join.null_equality != datafusion_common::NullEquality::NullEqualsNothing
    {
        return None;
    }

    let (left, left_filtered) = partition_scan(&join.left, join.on.iter().map(|(key, _)| key))?;
    let (right, right_filtered) = partition_scan(&join.right, join.on.iter().map(|(_, key)| key))?;
    if (!left_filtered && !right_filtered)
        || side_base_table_id(left)? == side_base_table_id(right)?
    {
        return None;
    }
    Some([left, right])
}

fn partition_scan<'a>(
    mut side: &'a LogicalPlan,
    keys: impl Iterator<Item = &'a Expr>,
) -> Option<(&'a LogicalPlan, bool)> {
    // A filter outside the boundary can name a computed or renamed column.
    let scan = loop {
        side = match side {
            LogicalPlan::Projection(node)
                if node.expr.iter().all(|e| matches!(e, Expr::Column(_))) =>
            {
                &node.input
            }
            LogicalPlan::SubqueryAlias(node) => &node.input,
            LogicalPlan::Extension(ext) => {
                break ext.node.as_any().downcast_ref::<MergeScanLogicalPlan>()?;
            }
            _ => return None,
        };
    };
    if scan.is_placeholder() {
        return None;
    }
    let mut plan = scan.input();
    let mut filters = Vec::new();
    let source = loop {
        plan = match plan {
            LogicalPlan::Projection(node)
                if filters.is_empty() && node.expr.iter().all(|e| matches!(e, Expr::Column(_))) =>
            {
                &node.input
            }
            LogicalPlan::SubqueryAlias(node) => &node.input,
            LogicalPlan::Filter(node) => {
                filters.push(&node.predicate);
                &node.input
            }
            LogicalPlan::TableScan(node) if node.fetch.is_none() => {
                filters.extend(&node.filters);
                break node.source.downcast_ref::<DefaultTableSource>()?;
            }
            _ => return None,
        };
    };
    if filters.is_empty() {
        return Some((scan.input(), false));
    }
    let provider = source
        .table_provider
        .downcast_ref::<DfTableProviderAdapter>()?;
    let info = provider.table().table_info();
    let columns = info.meta.partition_column_names().cloned().collect();
    // FilterNullJoinKeys adds redundant IS NOT NULL predicates for nullable
    // equijoin columns before MergeScan wrapping. Only ignore those keys.
    let keys = keys
        .filter_map(|expr| match expr {
            Expr::Column(col) => Some(col.name.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    let mut filtered = false;
    for expr in filters.into_iter().flat_map(split_conjunction) {
        if let Expr::IsNotNull(inner) = expr
            && let Expr::Column(col) = inner.as_ref()
            && keys.contains(&col.name.as_str())
        {
            continue;
        }
        if !PredicateExtractor::is_partition_predicate(expr, &columns) {
            return None;
        }
        filtered = true;
    }
    Some((scan.input(), filtered))
}

/// The table id of a scan of a physical base table, the only tables the cost heuristic prices.
fn physical_base_table_id(scan: &TableScan) -> Option<TableId> {
    let source = scan.source.downcast_ref::<DefaultTableSource>()?;
    let provider = source
        .table_provider
        .downcast_ref::<DfTableProviderAdapter>()?;
    let table = provider.table();

    (table.table_type() == TableType::Base).then(|| table.table_info().table_id())
}

/// Totals the `approximate_bytes` of the `expected_regions` from the `reports` of their table.
///
/// Returns `None`, i.e. no usable statistics, unless every expected region has exactly one
/// ordinary leader report with a known, non-zero size: a missing or duplicate leader report, a
/// zero size, or an overflowing sum does not describe the table well enough to compare it with
/// another one.
///
/// A zero size means "unknown", not "empty": an external `file` table's engine reports no
/// statistic and the datanode heartbeat substitutes `0`, and a `metric` table whose sub-region
/// statistics are missing does the same. Such a table must not pass as a free build side.
pub(crate) fn aggregate_region_stats(
    expected_regions: &[RegionId],
    reports: &[&RegionStat],
) -> Option<DistJoinTableStats> {
    let expected = expected_regions.iter().copied().collect::<BTreeSet<_>>();
    if expected.is_empty() {
        return None;
    }

    let mut sizes = BTreeMap::new();
    for report in reports {
        if !expected.contains(&report.id) || report.role != RegionRole::Leader {
            continue;
        }
        // A second leader report leaves the size of the region unknown.
        if sizes.insert(report.id, report.approximate_bytes).is_some() {
            return None;
        }
        if report.approximate_bytes == 0 {
            return None;
        }
    }
    if sizes.len() != expected.len() {
        return None;
    }

    let mut total_bytes = 0u64;
    for bytes in sizes.values() {
        total_bytes = total_bytes.checked_add(*bytes)?;
    }

    Some(DistJoinTableStats {
        total_bytes,
        region_count: expected.len(),
    })
}

/// The expected region ids of a physical table route.
///
/// Returns `None` when the route lists no region: the heuristic compares the complete region list
/// of one table with another table.
pub(crate) fn expected_region_ids(routes: &[RegionRoute]) -> Option<Vec<RegionId>> {
    let regions = routes
        .iter()
        .map(|route| route.region.id)
        .collect::<Vec<_>>();

    (!regions.is_empty()).then_some(regions)
}

pub(crate) fn restore_join_schema(
    join: Join,
    schema: datafusion_common::DFSchemaRef,
) -> Option<LogicalPlan> {
    let left_len = join.right.schema().fields().len();
    let right_len = join.left.schema().fields().len();
    if schema.fields().len() != left_len + right_len {
        return None;
    }

    let columns = schema.columns();
    for (index, column) in columns.iter().enumerate() {
        let intended_index = if index < left_len {
            right_len + index
        } else {
            index - left_len
        };
        if join
            .schema
            .columns()
            .iter()
            .filter(|candidate| *candidate == column)
            .count()
            != 1
            || join.schema.maybe_index_of_column(column) != Some(intended_index)
        {
            return None;
        }
    }

    Some(LogicalPlan::Projection(Projection::new_from_schema(
        Arc::new(LogicalPlan::Join(join)),
        schema,
    )))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
    use common_meta::datanode::RegionManifestInfo;
    use common_meta::rpc::router::Region;
    use datafusion::datasource::DefaultTableSource;
    use datafusion_common::{Column, DFSchemaRef, NullEquality, TableReference};
    use datafusion_expr::JoinConstraint;
    use datafusion_expr::{Expr, JoinType, LogicalPlanBuilder, build_join_schema, col, lit};
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, SchemaBuilder, SchemaRef};
    use pretty_assertions::assert_eq;
    use table::TableRef;
    use table::metadata::TableId;
    use table::table::adapter::DfTableProviderAdapter;
    use table::test_util::EmptyTable;
    use table::test_util::table_info::test_table_info;

    use super::*;

    /// Two-column schema (`number`, `host`) shared by the test tables.
    fn test_schema() -> SchemaRef {
        let schema = SchemaBuilder::try_from_columns(vec![
            ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
        ])
        .unwrap()
        .build()
        .unwrap();
        Arc::new(schema)
    }

    /// Base table named `name`.
    fn test_table(table_id: TableId, name: &str) -> TableRef {
        let info = test_table_info(
            table_id,
            name,
            DEFAULT_SCHEMA_NAME,
            DEFAULT_CATALOG_NAME,
            test_schema(),
        );
        EmptyTable::from_table_info(&info)
    }

    /// Scan plan whose alias and base table name may differ.
    fn table_scan(alias: &str, table_id: TableId, table_name: &str) -> LogicalPlan {
        let source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(test_table(table_id, table_name)),
        )));
        LogicalPlanBuilder::scan_with_filters(alias, source, None, vec![])
            .unwrap()
            .build()
            .unwrap()
    }

    /// `t1 <join_type> JOIN t2` on `number`, with the whole `ON` clause in `filter` as
    /// `LogicalPlanBuilder::join_on` builds it.
    fn join_plan(join_type: JoinType) -> LogicalPlan {
        LogicalPlanBuilder::from(table_scan("t1", 1, "t1"))
            .join_on(
                table_scan("t2", 2, "t2"),
                join_type,
                vec![col("t1.number").eq(col("t2.number"))],
            )
            .unwrap()
            .build()
            .unwrap()
    }

    /// One read of the analyzed plan of a distributed query: the table under a merge scan.
    fn merge_scan(input: LogicalPlan) -> LogicalPlan {
        MergeScanLogicalPlan::new(input, false).into_logical_plan()
    }

    /// Builds an inner equi-join with the join keys in `on`, as the analyzer leaves them.
    fn inner_join(
        left: LogicalPlan,
        right: LogicalPlan,
        left_key: Expr,
        right_key: Expr,
    ) -> LogicalPlan {
        let schema = build_join_schema(left.schema(), right.schema(), &JoinType::Inner).unwrap();
        LogicalPlan::Join(Join {
            left: Arc::new(left),
            right: Arc::new(right),
            on: vec![(left_key, right_key)],
            filter: None,
            join_type: JoinType::Inner,
            join_constraint: JoinConstraint::On,
            schema: DFSchemaRef::new(schema),
            null_equality: NullEquality::NullEqualsNothing,
            null_aware: false,
        })
    }

    /// Original output columns with the same basename but distinct qualifiers remain
    /// addressable in the reversed join and preserve their source positions.
    #[test]
    fn restore_join_schema_supports_same_basename_under_distinct_qualifiers() {
        let left = table_scan("large", 1, "large");
        let right = table_scan("small", 2, "small");
        let original_schema = DFSchemaRef::new(
            build_join_schema(left.schema(), right.schema(), &JoinType::Inner).unwrap(),
        );
        let swapped = LogicalPlan::Join(
            Join::try_new(
                Arc::new(right),
                Arc::new(left),
                vec![(col("small.number"), col("large.number"))],
                None,
                JoinType::Inner,
                JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        );

        let LogicalPlan::Join(swapped_join) = swapped else {
            unreachable!("the schema restoration test constructs a join");
        };
        let restored = restore_join_schema(swapped_join, original_schema.clone()).unwrap();

        assert_eq!(&original_schema, restored.schema());
        let LogicalPlan::Projection(projection) = restored else {
            panic!("expected output-order restoration projection");
        };
        assert_eq!(
            original_schema.columns(),
            projection
                .expr
                .iter()
                .map(|expr| {
                    match expr {
                        Expr::Column(column) => column.clone(),
                        other => panic!("expected column projection, got {other}"),
                    }
                })
                .collect::<Vec<_>>()
        );
    }

    /// Bare and partial references with the same table name are distinct for DFSchema's
    /// exact-name uniqueness check, but `resolved_eq` treats them as the same qualifier.
    /// The first matching swapped position is wrong for one original field, so restoration
    /// must decline.
    #[test]
    fn restore_join_schema_rejects_resolved_qualifier_ambiguity() {
        let left = table_scan("same", 1, "large");
        let source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(test_table(2, "small")),
        )));
        let right = LogicalPlanBuilder::scan(
            TableReference::partial(DEFAULT_SCHEMA_NAME, "same"),
            source,
            None,
        )
        .unwrap()
        .build()
        .unwrap();
        let original_schema = DFSchemaRef::new(
            build_join_schema(left.schema(), right.schema(), &JoinType::Inner).unwrap(),
        );
        let swapped = Join::try_new(
            Arc::new(right),
            Arc::new(left),
            vec![],
            None,
            JoinType::Inner,
            JoinConstraint::On,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap();

        assert!(restore_join_schema(swapped, original_schema).is_none());
    }

    /// A region report of the tests: one ordinary leader with `bytes` approximate disk bytes.
    fn region_stat(region_id: RegionId, bytes: u64, role: RegionRole) -> RegionStat {
        RegionStat {
            id: region_id,
            rcus: 0,
            wcus: 0,
            approximate_bytes: bytes,
            engine: "mito".to_string(),
            role,
            num_rows: 0,
            memtable_size: 0,
            manifest_size: 0,
            sst_size: 0,
            sst_num: 0,
            index_size: 0,
            region_manifest: RegionManifestInfo::Mito {
                manifest_version: 0,
                flushed_entry_id: 0,
                file_removed_cnt: 0,
            },
            written_bytes: 0,
            ingested_parquet_bytes: 0,
            query_cpu_time: 0,
            query_scanned_bytes: 0,
            data_topic_latest_entry_id: 0,
            metadata_topic_latest_entry_id: 0,
            min_timestamp: None,
            max_timestamp: None,
            has_pending_tails: false,
            compaction_progress: None,
        }
    }

    /// Statistics of one table, as [`DistJoinStats`] reads them.
    fn table_stats(total_bytes: u64, region_count: usize) -> DistJoinTableStats {
        DistJoinTableStats {
            total_bytes,
            region_count,
        }
    }

    /// Statistics of the given tables.
    fn stats(tables: &[(TableId, DistJoinTableStats)]) -> DistJoinStats {
        DistJoinStats {
            tables: tables.iter().copied().collect(),
            selected_probes: BTreeMap::new(),
        }
    }

    /// A region route of the tests.
    fn region_route(region_id: RegionId) -> RegionRoute {
        RegionRoute {
            region: Region {
                id: region_id,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// The heuristic favors the build side only when the product of the build bytes per probe
    /// region is strictly smaller than the probe bytes, and never with a missing table or an
    /// overflowing product.
    #[test]
    fn favors_right_build_compares_product_with_probe_bytes() {
        let cases = [
            // 2 probe regions * 1_000 bytes of build = 2_000 < 10_000.
            (
                Some(table_stats(10_000, 2)),
                Some(table_stats(1_000, 1)),
                true,
            ),
            // 10 * 1_000 == 10_000: not strictly smaller.
            (
                Some(table_stats(10_000, 10)),
                Some(table_stats(1_000, 1)),
                false,
            ),
            // 10 * 1_001 > 10_000.
            (
                Some(table_stats(10_000, 10)),
                Some(table_stats(1_001, 1)),
                false,
            ),
            // 2 * u64::MAX overflows.
            (
                Some(table_stats(u64::MAX, 2)),
                Some(table_stats(u64::MAX, 1)),
                false,
            ),
        ];

        for (probe, build, expected) in cases {
            let mut tables = BTreeMap::new();
            if let Some(probe) = probe {
                tables.insert(1, probe);
            }
            if let Some(build) = build {
                tables.insert(2, build);
            }

            assert_eq!(
                expected,
                DistJoinStats {
                    tables,
                    selected_probes: BTreeMap::new(),
                }
                .favors_right_build(1, 2),
                "probe: {probe:?}, build: {build:?}"
            );
        }
    }

    /// A table without statistics selects neither side.
    #[test]
    fn favors_right_build_requires_both_tables() {
        let stats = stats(&[(1, table_stats(10_000, 2))]);

        assert!(!stats.favors_right_build(1, 2));
        assert!(!stats.favors_right_build(2, 1));
        assert!(!stats.favors_right_build(3, 4));
    }

    /// The reports of one table, as [`aggregate_region_stats`] takes them.
    fn reports_of_table(reports: &[RegionStat]) -> Vec<&RegionStat> {
        reports.iter().collect()
    }

    /// The aggregation needs exactly one ordinary leader report per expected region, and ignores
    /// the reports of other tables.
    #[test]
    fn aggregate_region_stats_requires_one_leader_per_region() {
        let regions = vec![RegionId::new(1, 1), RegionId::new(1, 2)];
        let reports = vec![
            region_stat(RegionId::new(1, 1), 100, RegionRole::Leader),
            region_stat(RegionId::new(1, 2), 200, RegionRole::Leader),
            // Reports of other tables and of non-leaders are ignored.
            region_stat(RegionId::new(2, 1), 1_000, RegionRole::Leader),
            region_stat(RegionId::new(1, 3), 7, RegionRole::Follower),
        ];

        assert_eq!(
            Some(table_stats(300, 2)),
            aggregate_region_stats(&regions, &reports_of_table(&reports))
        );
    }

    /// An incomplete or unusable description of the expected regions is not compared with another
    /// table.
    #[test]
    fn aggregate_region_stats_rejects_incomplete_or_unusable_reports() {
        let regions = vec![RegionId::new(1, 1), RegionId::new(1, 2)];
        let leader = |number: u32, bytes: u64| {
            region_stat(RegionId::new(1, number), bytes, RegionRole::Leader)
        };
        let cases = [
            ("missing report", regions.clone(), vec![leader(1, 100)]),
            (
                "duplicate report",
                regions.clone(),
                vec![leader(1, 100), leader(1, 100), leader(2, 200)],
            ),
            (
                "follower instead of leader",
                regions.clone(),
                vec![
                    region_stat(RegionId::new(1, 1), 100, RegionRole::Follower),
                    leader(2, 200),
                ],
            ),
            (
                "staging leader instead of leader",
                regions.clone(),
                vec![
                    region_stat(RegionId::new(1, 1), 100, RegionRole::StagingLeader),
                    leader(2, 200),
                ],
            ),
            (
                "zero bytes",
                regions.clone(),
                vec![leader(1, 0), leader(2, 200)],
            ),
            (
                "overflowing sum",
                regions.clone(),
                vec![leader(1, u64::MAX), leader(2, 1)],
            ),
            ("no expected region", vec![], vec![leader(1, 100)]),
        ];

        for (name, regions, reports) in cases {
            assert_eq!(
                None,
                aggregate_region_stats(&regions, &reports_of_table(&reports)),
                "case: {name}"
            );
        }
    }

    /// Selected-region pricing applies only to the probe side; the build side stays on
    /// whole-table statistics, so shared SSTs still referenced by their owner region remain
    /// counted on the build side while an underpriced pruned probe only skips a broadcast.
    #[test]
    fn selected_probe_prices_probe_only_and_keeps_build_whole_table() {
        let layout = |table_id: TableId, region_numbers: &[u32]| {
            let routes = region_numbers
                .iter()
                .map(|&n| region_route(RegionId::new(table_id, n)))
                .collect::<Vec<_>>();
            RouteLayout::new(table_id, table_id, &routes)
        };

        // Pruned hot probe (1 region, 6_000) vs whole-table build (5_500): broadcast build to
        // probe, while whole-table pricing (2 * 5_500 >= 10_000) would not.
        let hot_probe = DistJoinStats {
            tables: BTreeMap::from([(1, table_stats(10_000, 2)), (2, table_stats(5_500, 1))]),
            selected_probes: BTreeMap::from([(
                1,
                SelectedProbeStats {
                    stats: table_stats(6_000, 1),
                    regions: vec![RegionId::new(1, 2)],
                    route_layout: layout(1, &[1, 2]),
                },
            )]),
        };
        assert_eq!(hot_probe.probe_stats(1), Some(table_stats(6_000, 1)));
        assert_eq!(hot_probe.build_stats(1), Some(table_stats(10_000, 2)));
        assert!(hot_probe.favors_right_build(1, 2));
        assert!(!hot_probe.favors_right_build(2, 1));

        // Pruned small/split-child build (selected 4_096, whole 70 MiB + 4 KiB) must be priced
        // from the whole table when evaluated as the build side, even against a 10 MiB probe.
        let mib = 1024 * 1024;
        let pruned_build = DistJoinStats {
            tables: BTreeMap::from([
                (1, table_stats(10 * mib, 1)),
                (2, table_stats(70 * mib + 4_096, 2)),
            ]),
            selected_probes: BTreeMap::from([(
                2,
                SelectedProbeStats {
                    stats: table_stats(4_096, 1),
                    regions: vec![RegionId::new(2, 2)],
                    route_layout: layout(2, &[1, 2]),
                },
            )]),
        };
        assert_eq!(
            pruned_build.build_stats(2),
            Some(table_stats(70 * mib + 4_096, 2))
        );
        assert_eq!(pruned_build.probe_stats(2), Some(table_stats(4_096, 1)));
        // Neither orientation favors broadcast: table 2 as build uses whole-table 70+ MiB, and
        // table 2 as probe is underpriced at 4 KiB which only skips a broadcast.
        assert!(!pruned_build.favors_right_build(1, 2));
        assert!(!pruned_build.favors_right_build(2, 1));

        // A pruned probe whose unselected region lacks a report has no whole-table entry, so it
        // can still act as the probe side but never as the build side.
        let probe_without_whole = DistJoinStats {
            tables: BTreeMap::from([(2, table_stats(1_000, 1))]),
            selected_probes: BTreeMap::from([(
                1,
                SelectedProbeStats {
                    stats: table_stats(6_000, 1),
                    regions: vec![RegionId::new(1, 2)],
                    route_layout: layout(1, &[1, 2]),
                },
            )]),
        };
        assert!(probe_without_whole.favors_right_build(1, 2));
        assert!(!probe_without_whole.favors_right_build(2, 1));
    }

    /// A physical table route provides the expected regions, and only when it lists one.
    #[test]
    fn expected_region_ids_of_physical_route() {
        let routes = vec![
            region_route(RegionId::new(7, 1)),
            region_route(RegionId::new(7, 2)),
        ];

        assert_eq!(
            Some(vec![RegionId::new(7, 1), RegionId::new(7, 2)]),
            expected_region_ids(&routes)
        );
        assert_eq!(None, expected_region_ids(&[]));
    }

    /// Both shapes of a join condition are covered: the equality in `on`, and the `join_on` shape,
    /// whose whole `ON` clause is still in `filter`, including the input of an `EXPLAIN`.
    #[test]
    fn candidate_joins_of_both_plan_shapes() {
        // The equality in `on`.
        let on_shape = inner_join(
            table_scan("t1", 1, "t1"),
            table_scan("t2", 2, "t2"),
            col("t1.number"),
            col("t2.number"),
        );
        assert!(
            matches!(&on_shape, LogicalPlan::Join(join) if !join.on.is_empty()),
            "expected the equality in `on`, got: {on_shape}"
        );
        assert_eq!(
            vec![CandidateJoin { left: 1, right: 2 }],
            candidate_joins(&on_shape)
        );

        // The plan of `LogicalPlanBuilder::join_on`, as the SQL planner leaves it: the whole `ON`
        // clause is the `filter`.
        let filter_shape = join_plan(JoinType::Inner);
        assert!(
            matches!(&filter_shape, LogicalPlan::Join(join) if join.on.is_empty() && join.filter.is_some()),
            "expected the join to carry its condition in `filter`, got: {filter_shape}"
        );
        assert_eq!(
            vec![CandidateJoin { left: 1, right: 2 }],
            candidate_joins(&filter_shape)
        );

        // The input of an EXPLAIN.
        let explain = LogicalPlanBuilder::from(filter_shape.clone())
            .explain(false, false)
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(candidate_joins(&filter_shape), candidate_joins(&explain));

        // A join without an equality is not a candidate, in either shape.
        let cross = LogicalPlanBuilder::from(table_scan("t1", 1, "t1"))
            .join_on(
                table_scan("t2", 2, "t2"),
                JoinType::Inner,
                vec![col("t1.number").gt(col("t2.number"))],
            )
            .unwrap()
            .build()
            .unwrap();
        assert!(candidate_joins(&cross).is_empty());

        // `LEFT`, `RIGHT`, `SEMI` and `ANTI` joins are candidates too: the rewrite materializes
        // the side opposite to the one the join outputs or keeps, so both tables of the pair are
        // priced.
        for join_type in [
            JoinType::Left,
            JoinType::Right,
            JoinType::LeftSemi,
            JoinType::RightSemi,
            JoinType::LeftAnti,
            JoinType::RightAnti,
        ] {
            let outer = LogicalPlanBuilder::from(table_scan("t1", 1, "t1"))
                .join_on(
                    table_scan("t2", 2, "t2"),
                    join_type,
                    vec![col("t1.number").eq(col("t2.number"))],
                )
                .unwrap()
                .build()
                .unwrap();
            assert_eq!(
                vec![CandidateJoin { left: 1, right: 2 }],
                candidate_joins(&outer),
                "case: {join_type:?}"
            );
        }

        // The joins a broadcast cannot serve are no candidates either.
        for join_type in [JoinType::Full, JoinType::LeftMark, JoinType::RightMark] {
            let unsupported = LogicalPlanBuilder::from(table_scan("t1", 1, "t1"))
                .join_on(
                    table_scan("t2", 2, "t2"),
                    join_type,
                    vec![col("t1.number").eq(col("t2.number"))],
                )
                .unwrap()
                .build()
                .unwrap();
            assert!(
                candidate_joins(&unsupported).is_empty(),
                "case: {join_type:?}"
            );
        }

        // A null-aware anti join loses its flag on the Substrait round trip.
        let null_aware = join_plan(JoinType::LeftAnti);
        let LogicalPlan::Join(mut join) = null_aware else {
            panic!("expected a join");
        };
        join.null_aware = true;
        assert!(candidate_joins(&LogicalPlan::Join(join)).is_empty());

        // The join of two joins is no candidate itself (its sides are not base tables), while the
        // candidates of its inputs are collected: the rewrite applies at every join node.
        let other = inner_join(
            table_scan("t3", 3, "t3"),
            table_scan("t4", 4, "t4"),
            col("t3.number"),
            col("t4.number"),
        );
        let nested = inner_join(
            join_plan(JoinType::Inner),
            other,
            col("t1.number"),
            col("t3.number"),
        );
        assert_eq!(
            vec![
                CandidateJoin { left: 1, right: 2 },
                CandidateJoin { left: 3, right: 4 }
            ],
            candidate_joins(&nested)
        );
    }

    /// The analyzed plan of a distributed query reads each side of a join through the merge scan
    /// that keeps its input out of `LogicalPlan::inputs`: the side still resolves to its base
    /// table, including below the filters a merge scan carries.
    #[test]
    fn candidate_joins_of_analyzed_plan() {
        let analyzed = inner_join(
            merge_scan(
                LogicalPlanBuilder::from(table_scan("t1", 1, "t1"))
                    .filter(col("t1.number").gt(lit(0u32)))
                    .unwrap()
                    .build()
                    .unwrap(),
            ),
            merge_scan(table_scan("t2", 2, "t2")),
            col("t1.number"),
            col("t2.number"),
        );

        assert_eq!(
            vec![CandidateJoin { left: 1, right: 2 }],
            candidate_joins(&analyzed)
        );
    }

    /// Candidate joins need a real cross-input equijoin: constants, same-side equalities and
    /// non-equality conditions are no candidates, while a cross-input equality stays one next to
    /// residual predicates.
    #[test]
    fn candidate_joins_require_cross_input_equijoin() {
        let candidates_of = |on: Vec<Expr>| {
            let plan = LogicalPlanBuilder::from(table_scan("t1", 1, "t1"))
                .join_on(table_scan("t2", 2, "t2"), JoinType::Inner, on)
                .unwrap()
                .build()
                .unwrap();

            candidate_joins(&plan)
        };
        let cases = [
            (
                "cross-input equality",
                vec![col("t1.number").eq(col("t2.number"))],
                true,
            ),
            (
                "reversed cross-input equality",
                vec![col("t2.number").eq(col("t1.number"))],
                true,
            ),
            (
                "cross-input equality with residual predicate",
                vec![
                    col("t1.number").eq(col("t2.number")),
                    col("t1.number").gt(lit(1u32)),
                ],
                true,
            ),
            ("constants", vec![lit(1u32).eq(lit(1u32))], false),
            (
                "same-side equality",
                vec![col("t1.number").eq(col("t1.number"))],
                false,
            ),
            (
                "column against constant",
                vec![col("t1.number").eq(lit(1u32))],
                false,
            ),
            (
                "cross-input non-equality",
                vec![col("t1.number").gt(col("t2.number"))],
                false,
            ),
        ];

        for (name, on, expected) in cases {
            let expected = if expected {
                vec![CandidateJoin { left: 1, right: 2 }]
            } else {
                Vec::new()
            };
            assert_eq!(expected, candidates_of(on), "case: {name}");
        }
    }

    /// The two sides of a candidate join must be two different physical tables: the aliased
    /// self-join `logs AS l JOIN logs AS r` can never satisfy `N * B < B`, so it is no candidate,
    /// while the same shape over two tables stays one. Rejecting a self-join keeps the candidates
    /// of its inputs.
    #[test]
    fn candidate_joins_reject_same_physical_table() {
        let self_join = inner_join(
            table_scan("l", 7, "logs"),
            table_scan("r", 7, "logs"),
            col("l.number"),
            col("r.number"),
        );
        let aliased_tables = inner_join(
            table_scan("l", 7, "logs"),
            table_scan("r", 8, "archive"),
            col("l.number"),
            col("r.number"),
        );
        let legitimate = inner_join(
            table_scan("t1", 1, "t1"),
            table_scan("t2", 2, "t2"),
            col("t1.number"),
            col("t2.number"),
        );
        let mixed = inner_join(
            self_join.clone(),
            legitimate,
            col("l.number"),
            col("t1.number"),
        );

        let cases = [
            ("aliased self-join", self_join, vec![]),
            (
                "aliased different tables",
                aliased_tables,
                vec![CandidateJoin { left: 7, right: 8 }],
            ),
            (
                "self-join next to a legitimate join",
                mixed,
                vec![CandidateJoin { left: 1, right: 2 }],
            ),
        ];

        for (name, plan, expected) in cases {
            assert_eq!(expected, candidate_joins(&plan), "case: {name}");
        }
    }

    /// `JOIN ... USING (number)` carries its key as a `USING` constraint, which the rewrite does
    /// not accept: the join is no candidate, so a query whose only join is a `USING` join never
    /// fetches the cluster-wide statistics.
    #[test]
    fn candidate_joins_reject_using_constraint() {
        let using = LogicalPlanBuilder::from(table_scan("t1", 1, "t1"))
            .join_using(
                table_scan("t2", 2, "t2"),
                JoinType::Inner,
                vec![Column::new_unqualified("number")],
            )
            .unwrap()
            .build()
            .unwrap();
        assert!(
            matches!(&using, LogicalPlan::Join(join)
                if join.join_constraint == JoinConstraint::Using && !join.on.is_empty()),
            "expected the join keys of a USING join in `on`, got: {using}"
        );

        assert!(candidate_joins(&using).is_empty());
    }

    fn partitioned_scan(alias: &str, table_id: TableId, filters: Vec<Expr>) -> LogicalPlan {
        let mut info = test_table_info(
            table_id,
            alias,
            DEFAULT_SCHEMA_NAME,
            DEFAULT_CATALOG_NAME,
            test_schema(),
        );
        info.meta.partition_key_indices = vec![1]; // `host`
        let source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(EmptyTable::from_table_info(&info)),
        )));
        LogicalPlanBuilder::scan_with_filters(alias, source, None, filters)
            .unwrap()
            .build()
            .unwrap()
    }

    #[test]
    fn partition_join_scans_accepts_partition_only_filters_and_null_join_key_guards() {
        let probe = merge_scan(partitioned_scan(
            "probe",
            1,
            vec![
                col("probe.host").eq(lit("z")),
                col("probe.number").is_not_null(),
            ],
        ));
        let build = merge_scan(table_scan("build", 2, "build"));
        let join = inner_join(probe, build, col("probe.number"), col("build.number"));
        let wrapped = LogicalPlanBuilder::from(join)
            .project(vec![col("probe.number"), col("build.host")])
            .unwrap()
            .sort(vec![col("probe.number").sort(true, true)])
            .unwrap()
            .build()
            .unwrap();

        let scans = partition_join_scans(&wrapped).expect("expected eligible partition join");
        assert_eq!(side_base_table_id(scans[0]), Some(1));
        assert_eq!(side_base_table_id(scans[1]), Some(2));

        // Composite partition key `(number, host)` where only `host` is constrained via `IN` / `OR`.
        let composite_schema = Arc::new(
            SchemaBuilder::try_from_columns(vec![
                ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
                ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
                ColumnSchema::new("payload", ConcreteDataType::uint32_datatype(), true),
            ])
            .unwrap()
            .build()
            .unwrap(),
        );
        let composite_scan = |filters: Vec<Expr>| {
            let mut info = test_table_info(
                1,
                "probe",
                DEFAULT_SCHEMA_NAME,
                DEFAULT_CATALOG_NAME,
                composite_schema.clone(),
            );
            info.meta.partition_key_indices = vec![0, 1]; // `(number, host)`
            let source = Arc::new(DefaultTableSource::new(Arc::new(
                DfTableProviderAdapter::new(EmptyTable::from_table_info(&info)),
            )));
            merge_scan(
                LogicalPlanBuilder::scan_with_filters("probe", source, None, filters)
                    .unwrap()
                    .build()
                    .unwrap(),
            )
        };
        for pred in [
            col("probe.host").in_list(vec![lit("a"), lit("z")], false),
            col("probe.host")
                .eq(lit("a"))
                .or(col("probe.host").eq(lit("z"))),
        ] {
            let join = inner_join(
                composite_scan(vec![pred.clone()]),
                merge_scan(table_scan("build", 2, "build")),
                col("probe.number"),
                col("build.number"),
            );
            assert!(
                partition_join_scans(&join).is_some(),
                "composite partition filter `{pred}` should be eligible"
            );
        }

        // Disjunction mixing a partition column and a non-partition column must be rejected.
        let mixed_or = inner_join(
            composite_scan(vec![
                col("probe.host")
                    .eq(lit("z"))
                    .or(col("probe.payload").gt(lit(5_u32))),
            ]),
            merge_scan(table_scan("build", 2, "build")),
            col("probe.number"),
            col("build.number"),
        );
        assert!(partition_join_scans(&mixed_or).is_none());
    }

    #[test]
    fn partition_join_scans_rejects_non_partition_filters_and_disallowed_shapes() {
        let partition_pred = col("probe.host").eq(lit("z"));
        let valid_probe = || merge_scan(partitioned_scan("probe", 1, vec![partition_pred.clone()]));
        let valid_build = || merge_scan(table_scan("build", 2, "build"));

        // Non-partition conjunct alongside partition filter.
        let mixed_filter = inner_join(
            merge_scan(partitioned_scan(
                "probe",
                1,
                vec![partition_pred.clone(), col("probe.number").gt(lit(5_u32))],
            )),
            valid_build(),
            col("probe.number"),
            col("build.number"),
        );
        // `IS NOT NULL` on a non-join-key, non-partition column must not be ignored.
        let non_key_not_null = inner_join(
            merge_scan(partitioned_scan(
                "probe",
                1,
                vec![partition_pred.clone(), col("probe.number").is_not_null()],
            )),
            merge_scan(partitioned_scan("build", 2, vec![])),
            col("probe.host"),
            col("build.host"),
        );
        // Unfiltered on both sides.
        let unfiltered = inner_join(
            merge_scan(partitioned_scan("probe", 1, vec![])),
            valid_build(),
            col("probe.number"),
            col("build.number"),
        );
        // Self-join on the same physical table ID.
        let self_join = inner_join(
            valid_probe(),
            merge_scan(partitioned_scan("other", 1, vec![])),
            col("probe.number"),
            col("other.number"),
        );
        // Outer filter above the join.
        let outer_filter = LogicalPlanBuilder::from(inner_join(
            valid_probe(),
            valid_build(),
            col("probe.number"),
            col("build.number"),
        ))
        .filter(col("build.number").gt(lit(1_u32)))
        .unwrap()
        .build()
        .unwrap();
        // Outer limit / TopK sort above the join.
        let outer_topk = LogicalPlanBuilder::from(inner_join(
            valid_probe(),
            valid_build(),
            col("probe.number"),
            col("build.number"),
        ))
        .sort_with_limit(vec![col("probe.number").sort(true, true)], Some(5))
        .unwrap()
        .build()
        .unwrap();
        // Placeholder MergeScan.
        let placeholder = inner_join(
            MergeScanLogicalPlan::new(partitioned_scan("probe", 1, vec![partition_pred]), true)
                .into_logical_plan(),
            valid_build(),
            col("probe.number"),
            col("build.number"),
        );

        for (name, plan) in [
            ("mixed filter", mixed_filter),
            ("non-key IS NOT NULL", non_key_not_null),
            ("unfiltered", unfiltered),
            ("self-join", self_join),
            ("outer filter", outer_filter),
            ("outer topk", outer_topk),
            ("placeholder merge scan", placeholder),
        ] {
            assert!(
                partition_join_scans(&plan).is_none(),
                "case `{name}` should fall back to whole-table pricing"
            );
        }
    }
}
