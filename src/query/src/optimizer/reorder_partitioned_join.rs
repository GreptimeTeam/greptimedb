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

use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::expressions::Column;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::{
    ProjectionExec, ProjectionExpr, remove_unnecessary_projections,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
};
use datafusion_common::Result;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};

use crate::dist_plan::{JoinScanBoundsOptions, MergeScanExec, MergeSortExec};

/// Builds a partitioned hash join on the smaller of two comparable scan bounds.
/// DataFusion and the PromQL rule have already decided the partition mode.
#[derive(Debug)]
pub(crate) struct ReorderPartitionedJoin;

impl PhysicalOptimizerRule for ReorderPartitionedJoin {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.join_reordering
            || config
                .extensions
                .get::<JoinScanBoundsOptions>()
                .is_none_or(|options| !options.enabled)
        {
            return Ok(plan);
        }
        plan.transform_down(reorder_join).data()
    }

    fn name(&self) -> &str {
        "ReorderPartitionedJoin"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn is_swappable_partitioned_join(join: &HashJoinExec) -> bool {
    *join.partition_mode() == PartitionMode::Partitioned
        && join.join_type().supports_swap()
        && !join.null_aware
        && join.dynamic_expressions_produced().is_empty()
        && matches!(
            (row_bound(join.left()), row_bound(join.right())),
            (Some(left), Some(right)) if right < left
        )
}

fn projection_overrides_metadata(proj: &ProjectionExec) -> Result<bool> {
    let input_schema = proj.input().schema();
    let output_schema = proj.schema();
    if input_schema.metadata() != output_schema.metadata() {
        return Ok(true);
    }
    for (expr, output_field) in proj.expr().iter().zip(output_schema.fields()) {
        if expr.expr.return_field(input_schema.as_ref())?.metadata() != output_field.metadata() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Peels a contiguous chain of non-metadata-overriding `ProjectionExec`s directly above a
/// `HashJoinExec`.
fn peel_parent_projections(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<Option<(Vec<&ProjectionExec>, &HashJoinExec)>> {
    let mut projections = Vec::new();
    let mut current = plan;
    while let Some(proj) = current.downcast_ref::<ProjectionExec>() {
        if projection_overrides_metadata(proj)? {
            return Ok(None);
        }
        projections.push(proj);
        current = proj.input();
    }
    if projections.is_empty() {
        return Ok(None);
    }
    Ok(current
        .downcast_ref::<HashJoinExec>()
        .map(|join| (projections, join)))
}

fn reorder_join(plan: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if let Some((projections, join)) = peel_parent_projections(&plan)?
        && is_swappable_partitioned_join(join)
        && join.left().schema().metadata() != join.right().schema().metadata()
    {
        let original_join_schema = join.schema();
        let swapped = join.swap_inputs(PartitionMode::Partitioned)?;
        if swapped.schema().as_ref() != original_join_schema.as_ref() {
            // Schema metadata changed across the swap (e.g. `greptime:version` on an altered
            // table). Collapse and embed parent projections into the swapped join before
            // installing the metadata override, otherwise `ProjectionExec::overrides_metadata`
            // blocks DataFusion's `ProjectionPushdown` from embedding output pruning.
            let expected_schema = plan.schema();
            let mut current = swapped;
            for proj in projections.into_iter().rev() {
                current = Arc::new(ProjectionExec::try_new(
                    proj.expr().iter().cloned(),
                    current,
                )?);
            }
            while current.is::<ProjectionExec>() {
                let transformed = remove_unnecessary_projections(current)?;
                current = transformed.data;
                if !transformed.transformed {
                    break;
                }
            }
            let preserved = preserve_join_schema(current, &expected_schema)?;
            return Ok(Transformed::new(preserved, true, TreeNodeRecursion::Jump));
        }

        // Metadata stayed unchanged (e.g. Left <-> Right), so keep the parent projections
        // intact for DataFusion's normal `ProjectionPushdown` pass without re-swapping.
        let mut current = swapped;
        for proj in projections.into_iter().rev() {
            current = Arc::new(proj.clone()).replace_children(
                vec![current],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
        }
        return Ok(Transformed::new(current, true, TreeNodeRecursion::Jump));
    }

    if let Some(join) = plan.downcast_ref::<HashJoinExec>()
        && is_swappable_partitioned_join(join)
    {
        let original_schema = join.schema();
        let swapped = join.swap_inputs(PartitionMode::Partitioned)?;
        let preserved = preserve_join_schema(swapped, &original_schema)?;
        return Ok(Transformed::new(preserved, true, TreeNodeRecursion::Jump));
    }
    Ok(Transformed::no(plan))
}

/// Restores the original join output schema metadata after swapping inputs.
///
/// DataFusion's `build_join_schema` resolves colliding schema metadata keys (such as
/// `greptime:version`) in favor of the left input on symmetric joins (`Inner`/`Full`).
/// When `swap_inputs` flips which side wins, rebuild or wrap the projection with
/// `expected_schema`'s metadata so `ReorderPartitionedJoin::schema_check()` and downstream
/// physical optimizers observe the exact original schema.
fn preserve_join_schema(
    swapped: Arc<dyn ExecutionPlan>,
    expected_schema: &SchemaRef,
) -> Result<Arc<dyn ExecutionPlan>> {
    if swapped.schema().as_ref() == expected_schema.as_ref() {
        return Ok(swapped);
    }

    let projection = if let Some(proj) = swapped.downcast_ref::<ProjectionExec>() {
        ProjectionExec::try_new_with_schema_metadata(
            proj.expr().iter().cloned(),
            Arc::clone(proj.input()),
            expected_schema.as_ref(),
        )?
    } else {
        let exprs = expected_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| ProjectionExpr {
                expr: Arc::new(Column::new(field.name(), index)),
                alias: field.name().clone(),
            })
            .collect::<Vec<_>>();
        ProjectionExec::try_new_with_schema_metadata(exprs, swapped, expected_schema.as_ref())?
    };

    Ok(Arc::new(projection))
}

/// Only follow operators that preserve rows or impose an explicit cap.
/// In particular, a residual FilterExec makes the scan sizes incomparable.
fn row_bound(mut plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    let mut cap = usize::MAX;
    loop {
        if let Some(scan) = plan.downcast_ref::<MergeScanExec>() {
            return Some(scan.join_row_bound()?.min(cap));
        }
        if let Some(limit) = plan.downcast_ref::<GlobalLimitExec>() {
            if limit.skip() != 0 {
                return None;
            }
            if let Some(fetch) = limit.fetch() {
                cap = cap.min(fetch);
            }
        } else if plan.is::<LocalLimitExec>() || plan.is::<SortExec>() || plan.is::<MergeSortExec>()
        {
            // Local limits and partition-preserving TopK apply fetch independently;
            // MergeSortExec merges into a single partition (partition_count() == 1),
            // so its fetch is a global cap.
            if let Some(fetch) = plan.fetch()
                && let Some(total) = fetch.checked_mul(plan.output_partitioning().partition_count())
            {
                cap = cap.min(total);
            }
        } else if !plan.is::<ProjectionExec>() && !plan.is::<RepartitionExec>() {
            return None;
        }
        plan = *plan.children().first()?;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_schema::{DataType, Field, Schema, SortOptions, TimeUnit};
    use datafusion::datasource::DefaultTableSource;
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::joins::JoinOn;
    use datafusion_common::{JoinType, NullEquality};
    use datafusion_expr::LogicalPlanBuilder;
    use datafusion_physical_expr::{LexOrdering, PhysicalSortExpr};
    use datatypes::schema::VERSION_KEY;
    use session::context::QueryContext;
    use store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME;
    use store_api::region_engine::RegionScanBounds;
    use store_api::storage::RegionId;
    use table::table_name::TableName;

    use super::*;
    use crate::optimizer::test_util::sort_by;
    use crate::query_engine::QueryEngineState;
    use crate::region_query::tests::PlanningOnlyRegionQueryHandler;

    fn enable_bounds(config: &mut ConfigOptions) {
        config.extensions.insert(JoinScanBoundsOptions {
            enabled: true,
            ..Default::default()
        });
    }

    fn scan(rows: Option<u64>, with_labels: bool) -> Arc<dyn ExecutionPlan> {
        scan_with_metadata(rows, with_labels, HashMap::new())
    }

    fn scan_with_metadata(
        rows: Option<u64>,
        with_labels: bool,
        metadata: HashMap<String, String>,
    ) -> Arc<dyn ExecutionPlan> {
        let mut fields = vec![
            Field::new(DATA_SCHEMA_TSID_COLUMN_NAME, DataType::UInt64, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("value", DataType::Float64, true),
        ];
        if with_labels {
            fields.push(Field::new("host", DataType::Utf8, true));
        }
        let schema = Arc::new(Schema::new_with_metadata(fields, metadata));
        let source = Arc::new(DefaultTableSource::new(Arc::new(EmptyTable::new(
            schema.clone(),
        ))));
        let plan = LogicalPlanBuilder::scan("t", source, None)
            .unwrap()
            .build()
            .unwrap();
        let scan = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("catalog", "schema", "t"),
            (0..4).map(|id| RegionId::new(1024, id)).collect(),
            plan,
            &schema,
            Arc::new(PlanningOnlyRegionQueryHandler),
            QueryContext::arc(),
            4,
            None,
            false,
        )
        .unwrap()
        .with_resolved_scan_bounds(rows.map(|max_rows| RegionScanBounds {
            max_rows,
            scan_cost_bytes: max_rows,
        }));
        Arc::new(scan)
    }

    fn join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        mode: PartitionMode,
    ) -> Arc<dyn ExecutionPlan> {
        let on: JoinOn = vec![
            (
                Arc::new(Column::new(DATA_SCHEMA_TSID_COLUMN_NAME, 0)),
                Arc::new(Column::new(DATA_SCHEMA_TSID_COLUMN_NAME, 0)),
            ),
            (
                Arc::new(Column::new("ts", 1)),
                Arc::new(Column::new("ts", 1)),
            ),
        ];
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &JoinType::Inner,
                Some(vec![0, 1, 2]),
                mode,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    #[test]
    fn test_join_selection_limits_are_per_output_partition() {
        let input = scan(Some(500_000), true);
        let local: Arc<dyn ExecutionPlan> = Arc::new(LocalLimitExec::new(input.clone(), 200_000));
        let global: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(input.clone(), 0, Some(200_000)));
        let offset: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(input.clone(), 1, Some(1)));
        let overflow: Arc<dyn ExecutionPlan> =
            Arc::new(LocalLimitExec::new(input.clone(), usize::MAX));
        let topk = sort_by(input.clone(), Column::new("ts", 1), false).with_fetch(Some(100_000));
        let partitioned: Arc<dyn ExecutionPlan> =
            Arc::new(topk.clone().with_preserve_partitioning(true));
        let single: Arc<dyn ExecutionPlan> = Arc::new(topk);
        assert_eq!(row_bound(&local), Some(500_000));
        assert_eq!(row_bound(&global), Some(200_000));
        assert_eq!(row_bound(&offset), None);
        assert_eq!(row_bound(&overflow), Some(500_000));
        assert_eq!(row_bound(&partitioned), Some(400_000));
        assert_eq!(row_bound(&single), Some(100_000));

        let right = scan(Some(300_000), false);
        let mut config = ConfigOptions::default();
        enable_bounds(&mut config);
        for (left, expected) in [(local, 300_000), (global, 200_000)] {
            let plan = join(left, right.clone(), PartitionMode::Partitioned);
            let optimized = ReorderPartitionedJoin.optimize(plan, &config).unwrap();
            let join = optimized.downcast_ref::<HashJoinExec>().unwrap();
            assert_eq!(row_bound(join.left()), Some(expected));
            assert_eq!(join.partition_mode(), &PartitionMode::Partitioned);
        }
    }

    #[test]
    fn test_join_selection_preserves_order_without_comparable_bounds() {
        let larger = scan(Some(1000), true);
        let smaller = scan(Some(10), false);
        let missing = scan(None, true);
        let mut config = ConfigOptions::default();
        enable_bounds(&mut config);
        for (left, right, mode) in [
            (larger.clone(), smaller.clone(), PartitionMode::CollectLeft),
            (larger.clone(), smaller.clone(), PartitionMode::Auto),
            (
                larger.clone(),
                scan(Some(1000), false),
                PartitionMode::Partitioned,
            ),
            (missing.clone(), smaller.clone(), PartitionMode::Partitioned),
            (larger.clone(), missing, PartitionMode::Partitioned),
            (smaller.clone(), larger.clone(), PartitionMode::Partitioned),
        ] {
            let original = join(left, right, mode);
            let result = ReorderPartitionedJoin
                .optimize(original.clone(), &config)
                .unwrap();
            assert!(Arc::ptr_eq(&result, &original));
        }
        let original = join(larger, smaller, PartitionMode::Partitioned);
        config.optimizer.join_reordering = false;
        let mut disabled = ConfigOptions::default();
        disabled.extensions.insert(JoinScanBoundsOptions::default());
        for options in [ConfigOptions::default(), disabled, config] {
            let result = ReorderPartitionedJoin
                .optimize(original.clone(), &options)
                .unwrap();
            assert!(Arc::ptr_eq(&result, &original));
        }
    }

    #[tokio::test]
    async fn test_join_selection_after_promql_narrow_join_keeps_partitioned_mode() {
        let engine = QueryEngineState::new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            None,
            None,
            None,
            None,
            None,
            true,
            Default::default(),
            Default::default(),
        );
        let mut state = engine.session_state();
        enable_bounds(state.config_mut().options_mut());
        state.config_mut().options_mut().execution.target_partitions = 4;
        let mut plan = join(
            scan(Some(500_000), true),
            scan(Some(4), false),
            PartitionMode::Partitioned,
        );
        let schema = plan.schema();
        // Running the new rule before PromqlTsidNarrowJoin would put the
        // three-column scan on the left too early and trigger CollectLeft.
        for rule in state.physical_optimizers() {
            plan = rule.optimize(plan, state.config_options()).unwrap();
        }
        assert_eq!(plan.schema(), schema);
        let mut seen = false;
        plan.apply(|node| {
            if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                assert_eq!(join.partition_mode(), &PartitionMode::Partitioned);
                assert_eq!(join.left().schema().fields().len(), 3);
                assert_eq!(join.right().schema().fields().len(), 4);
                seen = true;
            }
            Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert!(seen);
    }

    #[tokio::test]
    async fn test_join_selection_preserves_schema_metadata_across_unequal_versions() {
        let engine = QueryEngineState::new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            None,
            None,
            None,
            None,
            None,
            true,
            Default::default(),
            Default::default(),
        );
        let mut state = engine.session_state();
        enable_bounds(state.config_mut().options_mut());
        state.config_mut().options_mut().execution.target_partitions = 4;

        let left_meta = HashMap::from([(VERSION_KEY.to_string(), "0".to_string())]);
        let right_meta = HashMap::from([(VERSION_KEY.to_string(), "1".to_string())]);
        let left = scan_with_metadata(Some(500_000), true, left_meta);
        let right = scan_with_metadata(Some(4), false, right_meta);

        let on: JoinOn = vec![
            (
                Arc::new(Column::new(DATA_SCHEMA_TSID_COLUMN_NAME, 0)),
                Arc::new(Column::new(DATA_SCHEMA_TSID_COLUMN_NAME, 0)),
            ),
            (
                Arc::new(Column::new("ts", 1)),
                Arc::new(Column::new("ts", 1)),
            ),
        ];

        for projection in [None, Some(vec![0, 1, 2])] {
            let mut plan: Arc<dyn ExecutionPlan> = Arc::new(
                HashJoinExec::try_new(
                    left.clone(),
                    right.clone(),
                    on.clone(),
                    None,
                    &JoinType::Inner,
                    projection.clone(),
                    PartitionMode::Partitioned,
                    NullEquality::NullEqualsNothing,
                    false,
                )
                .unwrap(),
            );
            let original_schema = plan.schema();
            assert_eq!(
                original_schema
                    .metadata()
                    .get(VERSION_KEY)
                    .map(String::as_str),
                Some("0")
            );

            for rule in state.physical_optimizers() {
                let before_schema = plan.schema();
                plan = rule.optimize(plan, state.config_options()).unwrap();
                if rule.schema_check() {
                    assert_eq!(
                        plan.schema().metadata(),
                        before_schema.metadata(),
                        "rule {} changed schema metadata for projection={projection:?}",
                        rule.name()
                    );
                    assert_eq!(
                        plan.schema().fields(),
                        before_schema.fields(),
                        "rule {} changed schema fields for projection={projection:?}",
                        rule.name()
                    );
                }
            }

            assert_eq!(plan.schema(), original_schema);
            let mut swapped = false;
            plan.apply(|node| {
                if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                    assert_eq!(join.partition_mode(), &PartitionMode::Partitioned);
                    assert_eq!(join.left().schema().fields().len(), 3);
                    assert_eq!(
                        join.left()
                            .schema()
                            .metadata()
                            .get(VERSION_KEY)
                            .map(String::as_str),
                        Some("1")
                    );
                    assert_eq!(join.right().schema().fields().len(), 4);
                    swapped = true;
                }
                Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
            })
            .unwrap();
            assert!(
                swapped,
                "expected join to swap for projection={projection:?}"
            );
        }
    }

    #[test]
    fn test_join_selection_handles_merge_sort_exec_bounds() {
        let ordering = LexOrdering::new(vec![PhysicalSortExpr {
            expr: Arc::new(Column::new("ts", 1)),
            options: SortOptions::default(),
        }])
        .unwrap();

        let bounded = scan(Some(500_000), true);
        let unbounded_merge: Arc<dyn ExecutionPlan> =
            Arc::new(MergeSortExec::new(ordering.clone(), bounded.clone(), None));
        let capped_merge: Arc<dyn ExecutionPlan> = Arc::new(MergeSortExec::new(
            ordering.clone(),
            bounded.clone(),
            Some(100_000),
        ));
        let loose_merge: Arc<dyn ExecutionPlan> = Arc::new(MergeSortExec::new(
            ordering.clone(),
            bounded,
            Some(1_000_000),
        ));
        let missing_merge: Arc<dyn ExecutionPlan> = Arc::new(MergeSortExec::new(
            ordering.clone(),
            scan(None, true),
            Some(100_000),
        ));

        // MergeSortExec merges all input partitions into a single sorted stream, so
        // fetch is a global cap rather than multiplied by the child's 4 partitions.
        assert_eq!(row_bound(&unbounded_merge), Some(500_000));
        assert_eq!(row_bound(&capped_merge), Some(100_000));
        assert_eq!(row_bound(&loose_merge), Some(500_000));
        assert_eq!(row_bound(&missing_merge), None);

        let mut config = ConfigOptions::default();
        enable_bounds(&mut config);

        // Smaller MergeSortExec on the right (capped by global fetch 100_000 < 300_000) swaps left.
        let swapped = ReorderPartitionedJoin
            .optimize(
                join(
                    scan(Some(300_000), false),
                    capped_merge,
                    PartitionMode::Partitioned,
                ),
                &config,
            )
            .unwrap();
        let swapped_join = swapped.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(row_bound(swapped_join.left()), Some(100_000));
        assert!(swapped_join.left().is::<MergeSortExec>());
        assert_eq!(swapped_join.partition_mode(), &PartitionMode::Partitioned);

        // Smaller scan bound on the right (4 < 500_000) swaps left when left is a MergeSortExec.
        let swapped_from_left = ReorderPartitionedJoin
            .optimize(
                join(
                    loose_merge,
                    scan(Some(4), false),
                    PartitionMode::Partitioned,
                ),
                &config,
            )
            .unwrap();
        let swapped_from_left_join = swapped_from_left.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(row_bound(swapped_from_left_join.left()), Some(4));
        assert!(swapped_from_left_join.right().is::<MergeSortExec>());
        assert_eq!(
            swapped_from_left_join.partition_mode(),
            &PartitionMode::Partitioned
        );

        // Smaller scan bound under MergeSortExec with loose fetch on the right swaps left.
        let small_merge: Arc<dyn ExecutionPlan> = Arc::new(MergeSortExec::new(
            ordering,
            scan(Some(4), false),
            Some(1_000_000),
        ));
        let swapped_small_merge = ReorderPartitionedJoin
            .optimize(
                join(
                    scan(Some(500_000), true),
                    small_merge,
                    PartitionMode::Partitioned,
                ),
                &config,
            )
            .unwrap();
        let swapped_small_merge_join = swapped_small_merge.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(row_bound(swapped_small_merge_join.left()), Some(4));
        assert!(swapped_small_merge_join.left().is::<MergeSortExec>());
    }

    #[tokio::test]
    async fn test_join_selection_preserves_output_pruning_across_unequal_versions() {
        let engine = QueryEngineState::new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            None,
            None,
            None,
            None,
            None,
            true,
            Default::default(),
            Default::default(),
        );
        let mut state = engine.session_state();
        enable_bounds(state.config_mut().options_mut());
        state.config_mut().options_mut().execution.target_partitions = 4;

        let left_meta = HashMap::from([(VERSION_KEY.to_string(), "0".to_string())]);
        let right_meta = HashMap::from([(VERSION_KEY.to_string(), "1".to_string())]);
        // `left` has 4 fields (`__tsid`, `ts`, `value`, `host`), `right` has 3 fields.
        let left = scan_with_metadata(Some(500_000), true, left_meta);
        let right = scan_with_metadata(Some(4), false, right_meta);

        let on: JoinOn = vec![
            (
                Arc::new(Column::new(DATA_SCHEMA_TSID_COLUMN_NAME, 0)),
                Arc::new(Column::new(DATA_SCHEMA_TSID_COLUMN_NAME, 0)),
            ),
            (
                Arc::new(Column::new("ts", 1)),
                Arc::new(Column::new("ts", 1)),
            ),
        ];

        // After swapping (`right` 3 cols then `left` 4 cols), original `left.host` (index 3)
        // moves to index 6 and `left.value` (index 2) moves to index 5.
        let cases = [
            ("empty_projection_count_star", vec![vec![]], vec![]),
            (
                "single_column_projection",
                vec![vec![ProjectionExpr {
                    expr: Arc::new(Column::new("host", 3)),
                    alias: "host".to_string(),
                }]],
                vec![6],
            ),
            (
                "chained_projections",
                vec![
                    vec![
                        ProjectionExpr {
                            expr: Arc::new(Column::new("value", 2)),
                            alias: "value".to_string(),
                        },
                        ProjectionExpr {
                            expr: Arc::new(Column::new("host", 3)),
                            alias: "host".to_string(),
                        },
                    ],
                    vec![ProjectionExpr {
                        expr: Arc::new(Column::new("host", 1)),
                        alias: "host".to_string(),
                    }],
                ],
                vec![6],
            ),
        ];

        for (name, layers, expected_join_proj) in cases {
            let mut plan: Arc<dyn ExecutionPlan> = Arc::new(
                HashJoinExec::try_new(
                    left.clone(),
                    right.clone(),
                    on.clone(),
                    None,
                    &JoinType::Inner,
                    None,
                    PartitionMode::Partitioned,
                    NullEquality::NullEqualsNothing,
                    false,
                )
                .unwrap(),
            );
            for exprs in layers {
                plan = Arc::new(ProjectionExec::try_new(exprs, plan).unwrap());
            }
            let original_schema = plan.schema();
            assert_eq!(
                original_schema
                    .metadata()
                    .get(VERSION_KEY)
                    .map(String::as_str),
                Some("0"),
                "{name}"
            );

            for rule in state.physical_optimizers() {
                let before_schema = plan.schema();
                plan = rule.optimize(plan, state.config_options()).unwrap();
                if rule.schema_check() {
                    assert_eq!(
                        plan.schema(),
                        before_schema,
                        "rule {} changed schema for {name}",
                        rule.name()
                    );
                }
            }

            assert_eq!(plan.schema(), original_schema, "{name}");
            let mut found_join = false;
            plan.apply(|node| {
                if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                    assert_eq!(join.partition_mode(), &PartitionMode::Partitioned, "{name}");
                    assert_eq!(join.left().schema().fields().len(), 3, "{name}");
                    assert_eq!(join.right().schema().fields().len(), 4, "{name}");
                    assert_eq!(
                        join.projection.as_deref(),
                        Some(expected_join_proj.as_slice()),
                        "expected pruned embedded projection on swapped HashJoinExec for {name}"
                    );
                    found_join = true;
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            assert!(found_join, "expected HashJoinExec in {name}");
        }
    }
}
