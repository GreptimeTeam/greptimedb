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

//! Runs the join-key bucket wrapper over every key bucket and time segment.
//!
//! The stage handler evaluates the filters of the plan it receives on a small
//! `(ts, host, v)` fixture, so each key bucket by six-hour window cell serves one
//! row: the buckets emit one group each, the joins under them match four rows,
//! and only a run that reaches the last bucket proves its regions.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use async_trait::async_trait;
use common_meta::peer::Peer;
use common_query::request::QueryRequest;
use common_recordbatch::adapter::{RecordBatchMetrics, RegionWatermarkEntry};
use common_recordbatch::{OrderOption, RecordBatch, RecordBatchStream, SendableRecordBatchStream};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::create_physical_expr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datatypes::arrow::array::{Array, BooleanArray, Int64Array, TimestampMillisecondArray};
use datatypes::arrow::compute::filter_record_batch;
use datatypes::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datatypes::schema::{Schema, SchemaRef};
use futures::{Stream, StreamExt};
use session::ReadPreference;

use super::*;
use crate::optimizer::slice_agg_cache::slicing_range;
use crate::optimizer::time_range_chunk::TimeRangeJoinChunk;
use crate::options::TimeRangeChunkOptions;
use crate::region_query::{RegionQueryHandler, RegionQueryHandlerRef, RegionQueryTarget};

/// The region each remote stage reads, and the sequence each proves.
const REGION_ID: u32 = 1024;
const REGION_SEQ: u64 = 7;
/// The only key cut: `host < 2` and `host >= 2`.
const HOST_CUT: i64 = 2;
const HOUR_MS: i64 = 3_600_000;

/// One row per host in each of the two six-hour windows of the staged range.
const FIXTURE: [(i64, i64, i64); 4] = [
    (HOUR_MS, 1, 1),
    (7 * HOUR_MS, 1, 3),
    (HOUR_MS, 2, 10),
    (7 * HOUR_MS, 2, 30),
];

/// A stage handler that really filters the fixture with the request it receives.
#[derive(Default)]
struct FixtureRegionQueryHandler {
    /// One entry per served row: its stage, its six-hour window and its key.
    served: Mutex<Vec<(String, i64, i64)>>,
    requests: Mutex<Vec<(RegionId, LogicalPlan, api::v1::SnapshotSequences)>>,
    regions_per_stage: u32,
    include_bucket_inputs: bool,
}

impl FixtureRegionQueryHandler {
    fn served(&self) -> Vec<(String, i64, i64)> {
        let mut served = self.served.lock().unwrap().clone();
        served.sort();
        served
    }

    fn serve(&self, plan: &LogicalPlan, region_id: RegionId) -> SendableRecordBatchStream {
        let (scan, filters) = remote_scan(plan);
        let mut batch = filtered(plan, &filters);
        // Region 1 has no fixture rows; it is still read to check partial snapshot maps.
        if region_id.region_number() != 0 {
            batch = batch.slice(0, 0);
        }
        let window = slicing_range(&scan.filters, "ts", TimeUnit::Millisecond)
            .map(|(lower, _, _)| lower)
            .expect("a remote plan narrows the time range");
        let host = column::<Int64Array>(&batch, 1);
        {
            let mut served = self.served.lock().unwrap();
            for row in 0..batch.num_rows() {
                served.push((scan.table_name.to_string(), window, host.value(row)));
            }
        }
        let schema = Arc::new(Schema::try_from(batch.schema()).expect("a Greptime schema"));
        Box::pin(FixtureStageStream {
            schema: Arc::clone(&schema),
            batches: vec![RecordBatch::from_df_record_batch(schema, batch)].into_iter(),
            metrics: stage_metrics(region_id),
        })
    }
}

#[async_trait]
impl RegionQueryHandler for FixtureRegionQueryHandler {
    async fn select_target(
        &self,
        _read_preference: ReadPreference,
        _region_id: RegionId,
    ) -> crate::error::Result<RegionQueryTarget> {
        Ok(RegionQueryTarget::new(Peer {
            id: 1,
            addr: "127.0.0.1:3001".to_string(),
        }))
    }

    async fn do_get(
        &self,
        _target: &RegionQueryTarget,
        request: QueryRequest,
    ) -> crate::error::Result<SendableRecordBatchStream> {
        let sequences = request
            .header
            .as_ref()
            .and_then(|header| header.query_context.as_ref())
            .and_then(|ctx| ctx.snapshot_seqs.clone())
            .expect("MergeScan sends its query context");
        self.requests
            .lock()
            .unwrap()
            .push((request.region_id, request.plan.clone(), sequences));
        Ok(self.serve(&request.plan, request.region_id))
    }

    async fn handle_remote_dyn_filter_update(
        &self,
        _target: &RegionQueryTarget,
        _query_id: String,
        _update: api::v1::region::RemoteDynFilterUpdate,
    ) -> crate::error::Result<()> {
        unimplemented!("the fixture captures no remote dynamic filter")
    }

    async fn handle_remote_dyn_filter_unregister(
        &self,
        _target: &RegionQueryTarget,
        _query_id: String,
        _unregister: api::v1::region::RemoteDynFilterUnregister,
    ) -> crate::error::Result<()> {
        unimplemented!("the fixture captures no remote dynamic filter")
    }
}

/// The batches one region read returned, beside the watermark it proved.
struct FixtureStageStream {
    schema: SchemaRef,
    batches: std::vec::IntoIter<RecordBatch>,
    metrics: RecordBatchMetrics,
}

impl Stream for FixtureStageStream {
    type Item = common_recordbatch::error::Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.batches.next().map(Ok))
    }
}

impl RecordBatchStream for FixtureStageStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        None
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        Some(self.metrics.clone())
    }
}

fn stage_metrics(region_id: RegionId) -> RecordBatchMetrics {
    RecordBatchMetrics {
        region_watermarks: vec![RegionWatermarkEntry {
            region_id: region_id.as_u64(),
            watermark: Some(REGION_SEQ),
        }],
        ..Default::default()
    }
}

/// The table a remote plan reads, with every filter the request carries.
fn remote_scan(plan: &LogicalPlan) -> (&TableScan, Vec<Expr>) {
    let (mut scan, mut filters) = (None, Vec::new());
    plan.apply(|node| {
        match node {
            LogicalPlan::TableScan(table_scan) => {
                scan = Some(table_scan);
                filters.extend(table_scan.filters.iter().cloned());
            }
            LogicalPlan::Filter(filter) => filters.push(filter.predicate.clone()),
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("a remote plan is walkable");
    (scan.expect("a remote plan reads one table"), filters)
}

/// Keeps the fixture rows that every filter of the request accepts.
fn filtered(plan: &LogicalPlan, filters: &[Expr]) -> ArrowRecordBatch {
    let mut batch = ArrowRecordBatch::try_new(
        plan.schema().as_arrow().clone().into(),
        vec![
            Arc::new(TimestampMillisecondArray::from(
                FIXTURE.map(|row| row.0).to_vec(),
            )),
            Arc::new(Int64Array::from(FIXTURE.map(|row| row.1).to_vec())),
            Arc::new(Int64Array::from(FIXTURE.map(|row| row.2).to_vec())),
        ],
    )
    .expect("the fixture rows are the ts, host and v the plan reads");
    for predicate in filters {
        let physical = create_physical_expr(
            predicate,
            plan.schema(),
            &Default::default(),
            &PhysicalPlanningContext::default(),
        )
        .expect("a remote filter plans physically");
        let mask = physical
            .evaluate(&batch)
            .expect("the filter evaluates on the fixture")
            .into_array(batch.num_rows())
            .expect("the filter yields a mask");
        let mask = mask
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("a filter compares rows");
        batch = filter_record_batch(&batch, mask).expect("the mask selects fixture rows");
    }
    batch
}

fn column<T: Array + 'static>(batch: &ArrowRecordBatch, index: usize) -> &T {
    batch
        .column(index)
        .as_any()
        .downcast_ref::<T>()
        .expect("a fixture column of its own type")
}

fn sum_of(column: &str, index: usize, input: &ArrowSchemaRef) -> AggregateFunctionExpr {
    AggregateExprBuilder::new(sum_udaf(), vec![plain_column(column, index)])
        .schema(Arc::clone(input))
        .alias("sum_v")
        .build()
        .expect("a two-stage sum")
}

fn remote_stage(
    provider: &Arc<DfTableProviderAdapter>,
    handler: &Arc<FixtureRegionQueryHandler>,
    query_ctx: &QueryContextRef,
    alias: &str,
) -> Arc<dyn ExecutionPlan> {
    let plan = group_key_remote_plan(provider, alias);
    let schema = plan.schema().as_arrow().clone();
    let stage = MergeScanExec::new(
        &SessionStateBuilder::new().build(),
        TableName::new("greptime", "public", "t"),
        (0..handler.regions_per_stage.max(1))
            .map(|n| RegionId::new(REGION_ID, n))
            .collect(),
        plan,
        &schema,
        Arc::clone(handler) as RegionQueryHandlerRef,
        Arc::clone(query_ctx),
        1,
        None,
        false,
    )
    .unwrap();
    let stage = if handler.include_bucket_inputs {
        stage.with_test_bucket_plan_input(
            store_api::region_engine::RegionScanBounds {
                max_rows: 4,
                scan_cost_bytes: 192,
            },
            1,
            store_api::region_engine::FirstKeyRange::new(
                ScalarValue::Int64(Some(1)),
                ScalarValue::Int64(Some(2)),
            ),
        )
    } else {
        stage
    };
    Arc::new(stage)
}

/// Sums the joined values per host, partially away and finally once each host is gathered.
fn grouped_join_plan(
    provider: &Arc<DfTableProviderAdapter>,
    handler: &Arc<FixtureRegionQueryHandler>,
    query_ctx: &QueryContextRef,
) -> Arc<dyn ExecutionPlan> {
    // Both sides hash on the join keys, so a partition holds the same keys on either side.
    let hash = |input: Arc<dyn ExecutionPlan>| {
        let keys = vec![
            plain_column("ts", 0),
            plain_column("host", GROUP_KEY_HOST_INDEX),
        ];
        Arc::new(RepartitionExec::try_new(input, Partitioning::Hash(keys, 2)).unwrap())
            as Arc<dyn ExecutionPlan>
    };
    let join: Arc<dyn ExecutionPlan> = HashJoinExecBuilder::new(
        hash(remote_stage(provider, handler, query_ctx, "l")),
        hash(remote_stage(provider, handler, query_ctx, "r")),
        group_key_join_on(),
        JoinType::Inner,
    )
    .with_partition_mode(PartitionMode::Partitioned)
    .build_exec()
    .unwrap();
    let partial: Arc<dyn ExecutionPlan> = Arc::new(
        AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(
                plain_column("host", GROUP_KEY_HOST_INDEX),
                "host".to_string(),
            )]),
            vec![Arc::new(sum_of("v", 2, &join.schema()))],
            vec![None],
            Arc::clone(&join),
            join.schema(),
        )
        .unwrap(),
    );
    let repartition: Arc<dyn ExecutionPlan> = Arc::new(
        RepartitionExec::try_new(
            Arc::clone(&partial),
            Partitioning::Hash(vec![plain_column("host", 0)], 2),
        )
        .unwrap(),
    );
    // The partial stage outputs the accumulator state of the sum, under its state name.
    let sum_state = repartition.schema().field(1).name().clone();
    Arc::new(
        AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            PhysicalGroupBy::new_single(vec![(plain_column("host", 0), "host".to_string())]),
            vec![Arc::new(sum_of(&sum_state, 1, &repartition.schema()))],
            vec![None],
            Arc::clone(&repartition),
            repartition.schema(),
        )
        .unwrap(),
    )
}

#[allow(clippy::too_many_arguments)]
fn single_join_plan(
    provider: &Arc<DfTableProviderAdapter>,
    handler: &Arc<FixtureRegionQueryHandler>,
    query_ctx: &QueryContextRef,
    on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)>,
    group_by: PhysicalGroupBy,
    right_partitions: usize,
    group_host: bool,
) -> Arc<dyn ExecutionPlan> {
    let left: Arc<dyn ExecutionPlan> = Arc::new(CooperativeExec::new(remote_stage(
        provider, handler, query_ctx, "l",
    )));
    let right_plan = group_key_remote_plan(provider, "r");
    let right_schema = right_plan.schema().as_arrow().clone();
    let right: Arc<dyn ExecutionPlan> = Arc::new(
        MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("greptime", "public", "t"),
            (0..right_partitions)
                .map(|region| RegionId::new(REGION_ID, region as u32))
                .collect(),
            right_plan,
            &right_schema,
            Arc::clone(handler) as RegionQueryHandlerRef,
            Arc::clone(query_ctx),
            right_partitions,
            None,
            false,
        )
        .unwrap(),
    );
    let right: Arc<dyn ExecutionPlan> = Arc::new(CooperativeExec::new(right));
    let join: Arc<dyn ExecutionPlan> = HashJoinExecBuilder::new(left, right, on, JoinType::Inner)
        .with_partition_mode(PartitionMode::CollectLeft)
        .with_projection(Some(vec![1, 0, 2, 5]))
        .build_exec()
        .unwrap();
    let join: Arc<dyn ExecutionPlan> = Arc::new(
        ProjectionExec::try_new(
            vec![
                (plain_column("host", 0), "host".to_string()),
                (plain_column("ts", 1), "ts".to_string()),
                (plain_column("v", 2), "v".to_string()),
                (plain_column("v", 3), "right_v".to_string()),
            ],
            join,
        )
        .unwrap(),
    );
    let aggregate: Arc<dyn ExecutionPlan> = Arc::new(
        AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![Arc::new(sum_of("right_v", 3, &join.schema()))],
            vec![None],
            Arc::clone(&join),
            join.schema(),
        )
        .unwrap(),
    );
    let host = if group_host { "host" } else { "v" };
    Arc::new(
        ProjectionExec::try_new(
            vec![
                (plain_column(host, 0), host.to_string()),
                (plain_column("sum_v", 2), "sum_v".to_string()),
            ],
            aggregate,
        )
        .unwrap(),
    )
}

fn fixture_binned_ts(column_index: usize) -> Arc<dyn PhysicalExpr> {
    let stride = ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(
        0,
        0,
        300 * 1_000_000_000,
    )));
    let return_field = Arc::new(ArrowField::new(
        "binned",
        ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        false,
    ));
    Arc::new(ScalarFunctionExpr::new(
        "date_bin",
        Arc::new(ScalarUDF::new_from_impl(DateBinFunc::new())),
        vec![
            lit(stride),
            plain_column("ts", column_index),
            lit(ScalarValue::TimestampNanosecond(Some(0), None)),
        ],
        return_field,
        Arc::new(ConfigOptions::default()),
    ))
}

fn single_group_by() -> PhysicalGroupBy {
    PhysicalGroupBy::new_single(vec![
        (plain_column("host", 0), "host".to_string()),
        (fixture_binned_ts(1), "binned".to_string()),
    ])
}

fn wrap_keys(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let mut config = ConfigOptions::default();
    config.extensions.insert(TimeRangeChunkOptions {
        join: true,
        group_key_bucket: true,
        bucket_budget_bytes: None,
    });
    key_bucket::try_wrap(plan, &config, |key, _| {
        assert_eq!(
            key.left.scan_column(),
            "host",
            "the bucket key is the join key"
        );
        vec![ScalarValue::Int64(Some(HOST_CUT))]
    })
    .expect("a group key over two remote stages wraps")
    .expect("the cut points bucket the aggregation")
}

fn template_join(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    find_join_candidate_with_mode(plan, true)
        .expect("the fixture plan is readable")
        .expect("the fixture keeps one inner join")
}

fn template_stages(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn ExecutionPlan>> {
    let (left, right) =
        join_merge_scans(&template_join(plan)).expect("the join reads two remote stages");
    vec![left, right]
}

fn reported_watermarks(stage: &Arc<dyn ExecutionPlan>) -> Vec<RegionWatermarkEntry> {
    stage
        .downcast_ref::<MergeScanExec>()
        .expect("a template remote stage")
        .sub_stage_metrics()
        .into_iter()
        .flat_map(|metrics| metrics.region_watermarks)
        .collect()
}

/// The figures the buckets recorded for the nodes of the aggregation they replaced.
fn key_bucket_figures(plan: &Arc<dyn ExecutionPlan>) -> Vec<CollectedNodeMetrics> {
    plan.downcast_ref::<key_bucket::KeyBucketSourceExec>()
        .expect("the key bucket wrapper replaced the final aggregation")
        .node_metrics()
}

/// The rows a stage reported itself, which it shares with the segments that ran for it.
fn stage_rows(stage: &Arc<dyn ExecutionPlan>) -> usize {
    stage
        .metrics()
        .and_then(|metrics| metrics.output_rows())
        .unwrap_or_default()
}

/// The rows `node` reported to the plan, as the template node a bucket rebuilt it from.
fn node_rows(figures: &[CollectedNodeMetrics], node: &Arc<dyn ExecutionPlan>) -> usize {
    figures
        .iter()
        .find(|collected| Arc::ptr_eq(&collected.node, node))
        .map_or(0, |collected| {
            collected
                .metrics
                .iter()
                .find(|metric| metric.value().name() == "output_rows")
                .map_or(0, |metric| metric.value().as_usize())
        })
}

async fn collect_rows(plan: Arc<dyn ExecutionPlan>) -> Vec<(i64, i64)> {
    let context = SessionStateBuilder::new().build().task_ctx();
    let mut stream = execute_stream(plan, context).expect("the wrapper runs");
    let mut rows = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.expect("a bucket batch");
        let host = column::<Int64Array>(&batch, 0);
        let sum = column::<Int64Array>(&batch, 1);
        for row in 0..batch.num_rows() {
            rows.push((host.value(row), sum.value(row)));
        }
    }
    rows.sort();
    rows
}

#[test]
fn single_collect_left_requires_matching_group_key_and_one_partition() {
    let provider = group_key_table_provider();
    let query_ctx = QueryContext::arc();
    let handler = Arc::new(FixtureRegionQueryHandler::default());
    let config = ConfigOptions::default();
    let wrap = |plan: &Arc<dyn ExecutionPlan>| {
        key_bucket::try_wrap(plan, &config, |_, _| {
            vec![ScalarValue::Int64(Some(HOST_CUT))]
        })
        .unwrap()
    };
    let valid = single_join_plan(
        &provider,
        &handler,
        &query_ctx,
        group_key_join_on(),
        single_group_by(),
        1,
        true,
    );
    let mut chunk_config = ConfigOptions::default();
    chunk_config.extensions.insert(TimeRangeChunkOptions {
        join: true,
        group_key_bucket: true,
        bucket_budget_bytes: None,
    });
    let mut actual_segments = None;
    assert!(
        key_bucket::try_wrap(&valid, &chunk_config, |_, shape| {
            actual_segments = Some(shape.segments);
            vec![ScalarValue::Int64(Some(HOST_CUT))]
        })
        .unwrap()
        .is_some()
    );
    assert_eq!(actual_segments, Some(1));
    assert!(try_wrap_join(&valid, &chunk_config).unwrap().is_none());
    let unsupported_flow = single_join_plan(
        &provider,
        &handler,
        &query_context_with(&[
            (FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY),
            (FLOW_INCREMENTAL_AFTER_SEQS, r#"{"1024":7}"#),
        ]),
        group_key_join_on(),
        single_group_by(),
        1,
        true,
    );
    assert!(wrap(&unsupported_flow).is_none());

    let without_join_key = single_join_plan(
        &provider,
        &handler,
        &query_ctx,
        ts_join_on(),
        single_group_by(),
        1,
        true,
    );
    assert!(wrap(&without_join_key).is_none());
    let wrong_pair = single_join_plan(
        &provider,
        &handler,
        &query_ctx,
        vec![
            (plain_column("ts", 0), plain_column("ts", 0)),
            (plain_column("host", 1), plain_column("v", 2)),
        ],
        single_group_by(),
        1,
        true,
    );
    assert!(wrap(&wrong_pair).is_none());
    let computed_pair = single_join_plan(
        &provider,
        &handler,
        &query_ctx,
        vec![
            (
                Arc::new(BinaryExpr::new(
                    plain_column("host", 1),
                    Operator::Plus,
                    lit(ScalarValue::Int64(Some(0))),
                )),
                plain_column("host", 1),
            ),
            (plain_column("ts", 0), plain_column("ts", 0)),
        ],
        single_group_by(),
        1,
        true,
    );
    assert!(wrap(&computed_pair).is_none());

    let without_group_key = single_join_plan(
        &provider,
        &handler,
        &query_ctx,
        group_key_join_on(),
        PhysicalGroupBy::new_single(vec![
            (plain_column("v", 2), "v".to_string()),
            (fixture_binned_ts(1), "binned".to_string()),
        ]),
        1,
        false,
    );
    assert!(wrap(&without_group_key).is_none());

    let multiple_partitions = single_join_plan(
        &provider,
        &handler,
        &query_ctx,
        group_key_join_on(),
        single_group_by(),
        2,
        true,
    );
    assert!(wrap(&multiple_partitions).is_none());
}

#[tokio::test]
async fn single_collect_left_buckets_preserve_results_watermarks_and_metrics() {
    let provider = group_key_table_provider();
    let query_ctx = query_context_with(&[(FLOW_RETURN_REGION_SEQ, "true")]);
    let handler = Arc::new(FixtureRegionQueryHandler::default());
    let original = single_join_plan(
        &provider,
        &handler,
        &query_ctx,
        group_key_join_on(),
        single_group_by(),
        1,
        true,
    );
    let expected = collect_rows(original).await;
    assert_eq!(expected, vec![(1, 1), (1, 3), (2, 10), (2, 30)]);

    let handler = Arc::new(FixtureRegionQueryHandler::default());
    let plan = single_join_plan(
        &provider,
        &handler,
        &query_ctx,
        group_key_join_on(),
        single_group_by(),
        1,
        true,
    );
    let wrapped = wrap_keys(&plan);
    let bucket = Arc::clone(wrapped.children()[0]);
    let incompatible = single_join_plan(
        &provider,
        &handler,
        &query_ctx,
        vec![
            (plain_column("host", 1), plain_column("host", 1)),
            (plain_column("ts", 0), plain_column("ts", 0)),
        ],
        single_group_by(),
        1,
        true,
    );
    let incompatible_aggregate = Arc::clone(incompatible.children()[0]);
    assert!(
        Arc::clone(&bucket)
            .replace_children(
                vec![incompatible_aggregate],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .is_err()
    );
    let reset = reset_plan_states(Arc::clone(&bucket)).unwrap();
    let reset = Arc::clone(&wrapped)
        .replace_children(
            vec![reset],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .unwrap();
    assert_eq!(collect_rows(reset).await, expected);
    assert!(
        template_stages(&wrapped)
            .iter()
            .all(|stage| stage_rows(stage) == 0 && reported_watermarks(stage).is_empty())
    );
    assert_eq!(collect_rows(Arc::clone(&wrapped)).await, expected);
    let join = template_join(&wrapped);
    let join_exec = join.downcast_ref::<HashJoinExec>().unwrap();
    assert_eq!(*join_exec.partition_mode(), PartitionMode::CollectLeft);
    assert!(
        join_exec
            .projection
            .as_ref()
            .unwrap()
            .iter()
            .copied()
            .eq([1, 0, 2, 5])
    );
    assert!(
        join.children()
            .iter()
            .all(|child| child.is::<CooperativeExec>())
    );
    let figures = key_bucket_figures(&bucket);
    assert_eq!(node_rows(&figures, &join), 4);
    for stage in template_stages(&wrapped) {
        assert_eq!(stage_rows(&stage), 4);
        let watermarks = reported_watermarks(&stage);
        assert!(!watermarks.is_empty());
        assert!(watermarks.iter().all(|entry| *entry
            == RegionWatermarkEntry {
                region_id: RegionId::new(REGION_ID, 0).as_u64(),
                watermark: Some(REGION_SEQ),
            }));
    }
    let served = handler.served();
    assert_eq!(served.len(), 16);
    for stage in ["l", "r"] {
        for host in [1, 2] {
            assert_eq!(
                served
                    .iter()
                    .filter(|(name, window, key)| name == stage && *window == 0 && *key == host)
                    .count(),
                4
            );
        }
    }

    let handler = Arc::new(FixtureRegionQueryHandler::default());
    let plan = single_join_plan(
        &provider,
        &handler,
        &query_ctx,
        group_key_join_on(),
        single_group_by(),
        1,
        true,
    );
    let wrapped = wrap_keys(&plan);
    let stages = template_stages(&wrapped);
    let context = SessionStateBuilder::new().build().task_ctx();
    let mut stream = execute_stream(wrapped, context).unwrap();
    while stream.next().await.unwrap().unwrap().num_rows() == 0 {}
    drop(stream);
    for stage in stages {
        assert!(
            reported_watermarks(&stage)
                .iter()
                .all(|entry| entry.watermark.is_none())
        );
    }
}

#[tokio::test]
async fn budgeted_key_buckets_preserve_partial_snapshot_sequences_on_every_region_read() {
    let provider = group_key_table_provider();
    let region0 = RegionId::new(REGION_ID, 0);
    let region1 = RegionId::new(REGION_ID, 1);
    let unrelated = RegionId::new(REGION_ID + 1, 0);
    let expected = HashMap::from([(region0.as_u64(), 7), (unrelated.as_u64(), 19)]);
    let mut config = ConfigOptions::default();
    config.extensions.insert(TimeRangeChunkOptions {
        join: false,
        group_key_bucket: true,
        bucket_budget_bytes: Some(128),
    });

    // A partial explicit map, a terminal watermark plus that map, and an ordinary read.
    for (snapshot, watermark) in [(true, false), (true, true), (false, false)] {
        let mut ctx = QueryContext::arc().as_ref().clone();
        if snapshot {
            for (&region, &sequence) in &expected {
                ctx.set_snapshot(region, sequence);
            }
        }
        if watermark {
            ctx.set_extension(FLOW_RETURN_REGION_SEQ, "true");
        }
        let ctx = Arc::new(ctx);
        let handler = Arc::new(FixtureRegionQueryHandler {
            regions_per_stage: 2,
            include_bucket_inputs: true,
            ..Default::default()
        });
        let plan = grouped_join_plan(&provider, &handler, &ctx);
        let wrapped = TimeRangeJoinChunk.optimize(plan, &config).unwrap();
        assert!(
            wrapped.is::<key_bucket::KeyBucketSourceExec>(),
            "the finite budget admits key bucketing"
        );
        assert_eq!(collect_rows(wrapped).await, vec![(1, 4), (2, 40)]);

        let expected_seqs = if snapshot {
            expected.clone()
        } else {
            HashMap::new()
        };
        let requests = handler.requests.lock().unwrap();
        assert_eq!(requests.len(), 8, "two stages, buckets, and regions");
        let mut seen = HashMap::new();
        for (region, plan, sequences) in requests.iter() {
            assert_eq!(sequences.snapshot_seqs, expected_seqs);
            assert!(sequences.sst_min_sequences.is_empty());
            let (scan, _) = remote_scan(plan);
            let mut bucket_filters = Vec::new();
            plan.apply(|node| {
                if let LogicalPlan::Filter(filter) = node {
                    bucket_filters.push(filter.predicate.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            assert_eq!(bucket_filters.len(), 1);
            let (qualifier, field) = scan.projected_schema.qualified_field(GROUP_KEY_HOST_INDEX);
            let key = Expr::Column(match qualifier {
                Some(qualifier) => Column::new(Some(qualifier.clone()), field.name().as_str()),
                None => Column::new_unqualified(field.name().as_str()),
            });
            let cut = Expr::Literal(ScalarValue::Int64(Some(2)), None);
            let first = binary_expr(
                key.clone().is_null(),
                Operator::Or,
                binary_expr(key.clone(), Operator::Lt, cut.clone()),
            );
            let second = binary_expr(key, Operator::GtEq, cut);
            let side = scan.table_name.to_string();
            let predicate = bucket_filters.pop().unwrap();
            let bucket = if predicate == first {
                0
            } else {
                assert_eq!(predicate, second);
                1
            };
            *seen.entry((side, *region, bucket)).or_insert(0) += 1;
        }
        for side in ["l", "r"] {
            for region in [region0, region1] {
                for bucket in [0, 1] {
                    assert_eq!(seen.get(&(side.to_string(), region, bucket)), Some(&1));
                }
            }
        }
        assert_eq!(ctx.snapshots(), expected_seqs);
    }
}

#[tokio::test]
async fn key_buckets_run_every_key_and_window_and_prove_regions_only_on_eof() {
    common_telemetry::init_default_ut_logging();

    let provider = group_key_table_provider();
    let query_ctx = query_context_with(&[(FLOW_RETURN_REGION_SEQ, "true")]);

    let handler = Arc::new(FixtureRegionQueryHandler::default());
    let plan = grouped_join_plan(&provider, &handler, &query_ctx);
    let wrapped = wrap_keys(&plan);
    let rows = collect_rows(Arc::clone(&wrapped)).await;
    // Every figure and watermark below is read from the wrapper's own template, whose leaves
    // are the stages it drives and not copies of them.
    let join = template_join(&wrapped);
    let stages = template_stages(&wrapped);
    let figures = key_bucket_figures(&wrapped);

    let mut expected = Vec::new();
    for stage in ["l", "r"] {
        for window in [0, SEGMENT_SPAN_MS] {
            for host in [1, 2] {
                expected.push((stage.to_string(), window, host));
            }
        }
    }
    assert_eq!(handler.served(), expected);
    assert_eq!(rows, vec![(1, 4), (2, 40)], "one group per key bucket");

    // One row per key bucket and window runs the join and reaches every node under it.
    assert_eq!(node_rows(&figures, &join), 4, "one match per cell");
    for input in join.children() {
        assert_eq!(
            node_rows(&figures, input),
            4,
            "each stage row is repartitioned"
        );
    }
    for stage in &stages {
        assert_eq!(stage_rows(stage), 4, "a stage reads one row per cell");
        let reported = reported_watermarks(stage);
        assert!(!reported.is_empty(), "the run reached the last bucket");
        assert!(
            reported.iter().all(|entry| *entry
                == RegionWatermarkEntry {
                    region_id: RegionId::new(REGION_ID, 0).as_u64(),
                    watermark: Some(REGION_SEQ),
                }),
            "{reported:?}"
        );
    }
    let final_aggregate = wrapped
        .children()
        .into_iter()
        .next()
        .expect("the wrapper drives the final aggregation");
    let aggregate_input = final_aggregate
        .children()
        .into_iter()
        .next()
        .expect("the final aggregation reads its repartition");
    assert!(
        aggregate_input.is::<RepartitionExec>(),
        "the aggregation input is the repartition of its groups"
    );
    assert!(
        node_rows(&figures, aggregate_input) > 0,
        "the aggregation input is not empty"
    );

    let handler = Arc::new(FixtureRegionQueryHandler::default());
    let plan = grouped_join_plan(&provider, &handler, &query_ctx);
    let wrapped = wrap_keys(&plan);
    let stages = template_stages(&wrapped);
    let context = SessionStateBuilder::new().build().task_ctx();
    let mut stream = execute_stream(wrapped, context).expect("the wrapper runs, once");
    let mut first_bucket_rows = 0;
    while first_bucket_rows == 0 {
        first_bucket_rows = stream
            .next()
            .await
            .expect("the first bucket emits its group")
            .expect("a bucket batch")
            .num_rows();
    }
    drop(stream);
    for stage in &stages {
        assert!(
            reported_watermarks(stage)
                .iter()
                .all(|entry| entry.watermark.is_none()),
            "a bucket that never finished reports no watermark"
        );
    }
}
