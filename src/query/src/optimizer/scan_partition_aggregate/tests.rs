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
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use api::v1::SemanticType;
use arrow::array::{Int64Array, TimestampMillisecondArray};
use async_trait::async_trait;
use common_error::ext::BoxedError;
use common_recordbatch::{RecordBatch, RecordBatches, SendableRecordBatchStream};
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datafusion::catalog::Session;
use datafusion::config::ConfigOptions;
use datafusion::datasource::{DefaultTableSource, TableProvider};
use datafusion::execution::context::SessionConfig;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::displayable;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    ReplaceChildrenOptions,
};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use datafusion_common::{Column, Result as DfResult, ScalarValue};
use datafusion_expr::{
    Expr, LogicalPlanBuilder, Operator, TableProviderFilterPushDown, TableType, binary_expr, lit,
};
use datatypes::arrow::datatypes::{
    DataType, SchemaRef as ArrowSchemaRef, TimeUnit as ArrowTimeUnit,
};
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::{ColumnSchema, SchemaRef as RegionSchemaRef};
use datatypes::vectors::{TimestampMillisecondVector, VectorRef};
use futures::StreamExt;
use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder, RegionMetadataRef};
use store_api::region_engine::{
    PartitionRange, PrepareRequest, QueryScanContext, RegionScanner, ScannerProperties,
};
use store_api::storage::{RegionId, ScanRequest, TimeSeriesDistribution};
use table::table::scan::RegionScanExec;

use super::throttle::ThrottleExec;
use super::{
    MAX_SCAN_PARTITIONS, ScanPartitionAggregate, ScanPartitionAggregateOptions,
    aggregate_candidate_scan, partition_time_envelopes, scan_partitions_are_time_disjoint,
};

const HOUR_MS: i64 = 3_600_000;
const TWO_HOURS_MS: i64 = 2 * HOUR_MS;
const SIX_HOURS_MS: i64 = 6 * HOUR_MS;

fn partition_range(identifier: usize, start: i64, end: i64) -> PartitionRange {
    PartitionRange {
        start: Timestamp::new(start, TimeUnit::Millisecond),
        end: Timestamp::new(end, TimeUnit::Millisecond),
        num_rows: 1,
        identifier,
        num_rows_unknown: false,
    }
}

fn two_hour_ranges(count: usize) -> Vec<PartitionRange> {
    (0..count)
        .map(|index| {
            let start = index as i64 * TWO_HOURS_MS;
            partition_range(index, start, start + TWO_HOURS_MS)
        })
        .collect()
}

fn two_hour_partitions(count: usize) -> Vec<Vec<PartitionRange>> {
    two_hour_ranges(count)
        .into_iter()
        .map(|range| vec![range])
        .collect()
}

fn rows_for_six_hours() -> Vec<i64> {
    vec![
        0,
        1_000,
        TWO_HOURS_MS,
        TWO_HOURS_MS + 1_000,
        2 * TWO_HOURS_MS,
        2 * TWO_HOURS_MS + 1_000,
    ]
}

#[derive(Debug)]
struct TestScanner {
    metadata: RegionMetadataRef,
    rows: Vec<i64>,
    properties: ScannerProperties,
    scanner_name: &'static str,
    prepare_calls: Arc<AtomicUsize>,
    partition_calls: Arc<AtomicUsize>,
    scanned_partitions: Arc<Mutex<Vec<usize>>>,
    scanned_ranges: Arc<Mutex<Vec<Vec<PartitionRange>>>>,
}

impl DisplayAs for TestScanner {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        write!(f, "{}", self.scanner_name)
    }
}

impl RegionScanner for TestScanner {
    fn name(&self) -> &str {
        self.scanner_name
    }

    fn properties(&self) -> &ScannerProperties {
        &self.properties
    }

    fn schema(&self) -> RegionSchemaRef {
        Arc::new(self.metadata.schema.try_project(&[0]).unwrap())
    }

    fn metadata(&self) -> RegionMetadataRef {
        Arc::clone(&self.metadata)
    }

    fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
        self.prepare_calls.fetch_add(1, Ordering::Relaxed);
        self.properties.prepare(request);
        Ok(())
    }

    fn scan_partition(
        &self,
        _ctx: &QueryScanContext,
        _metrics: &ExecutionPlanMetricsSet,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, BoxedError> {
        self.partition_calls.fetch_add(1, Ordering::Relaxed);
        self.scanned_partitions.lock().unwrap().push(partition);
        let ranges = self
            .properties
            .partitions
            .get(partition)
            .cloned()
            .unwrap_or_default();
        self.scanned_ranges.lock().unwrap().push(ranges.clone());
        let rows: Vec<i64> = self
            .rows
            .iter()
            .copied()
            .filter(|ts| {
                ranges
                    .iter()
                    .any(|range| *ts >= range.start.value() && *ts < range.end.value())
            })
            .collect();
        let schema = RegionScanner::schema(self);
        let vectors: Vec<VectorRef> = vec![Arc::new(TimestampMillisecondVector::from_slice(&rows))];
        let batch = RecordBatch::new(schema.clone(), vectors).unwrap();
        Ok(RecordBatches::try_new(schema, vec![batch])
            .unwrap()
            .as_stream())
    }

    fn has_predicate_without_region(&self) -> bool {
        false
    }

    fn add_dyn_filter_to_predicate(
        &mut self,
        filter_exprs: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Vec<bool> {
        vec![false; filter_exprs.len()]
    }

    fn set_logical_region(&mut self, logical_region: bool) {
        self.properties.set_logical_region(logical_region);
    }

    fn set_query_load_region_id(&mut self, region_id: RegionId) {
        self.properties.set_query_load_region_id(region_id);
    }
}

#[derive(Debug)]
struct TestTableProvider {
    metadata: RegionMetadataRef,
    rows: Arc<Vec<i64>>,
    request_template: ScanRequest,
    initial_partitions: Vec<Vec<PartitionRange>>,
    scanner_name: &'static str,
    scan_calls: Arc<AtomicUsize>,
    prepare_calls: Arc<AtomicUsize>,
    partition_calls: Arc<AtomicUsize>,
    scanned_partitions: Arc<Mutex<Vec<usize>>>,
    scanned_ranges: Arc<Mutex<Vec<Vec<PartitionRange>>>>,
}

impl TestTableProvider {
    fn new(
        rows: Vec<i64>,
        request_template: ScanRequest,
        initial_partitions: Vec<Vec<PartitionRange>>,
    ) -> Self {
        // Only storage metadata identifies the time index; Arrow need not carry the marker.
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 1));
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 1,
        });
        Self {
            metadata: Arc::new(builder.build().unwrap()),
            rows: Arc::new(rows),
            request_template,
            initial_partitions,
            scanner_name: "SeqScan",
            scan_calls: Arc::new(AtomicUsize::new(0)),
            prepare_calls: Arc::new(AtomicUsize::new(0)),
            partition_calls: Arc::new(AtomicUsize::new(0)),
            scanned_partitions: Arc::new(Mutex::new(Vec::new())),
            scanned_ranges: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn with_scanner_name(mut self, scanner_name: &'static str) -> Self {
        self.scanner_name = scanner_name;
        self
    }
}

#[async_trait]
impl TableProvider for TestTableProvider {
    fn schema(&self) -> ArrowSchemaRef {
        self.metadata.schema.arrow_schema().clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.scan_calls.fetch_add(1, Ordering::Relaxed);
        let mut request = self.request_template.clone();
        request.projection = projection.cloned();
        request.filters = filters.to_vec();
        request.limit = limit;
        let range = crate::optimizer::slice_agg_cache::slicing_range(
            &request.filters,
            "ts",
            TimeUnit::Millisecond,
        )
        .map(|(start, end, _)| (start, end))
        .unwrap_or((i64::MIN, i64::MAX));
        let rows = self
            .rows
            .iter()
            .copied()
            .filter(|ts| *ts >= range.0 && *ts < range.1)
            .collect();
        let scanner = TestScanner {
            metadata: Arc::clone(&self.metadata),
            rows,
            properties: ScannerProperties::new(self.initial_partitions.clone(), false, 0),
            scanner_name: self.scanner_name,
            prepare_calls: Arc::clone(&self.prepare_calls),
            partition_calls: Arc::clone(&self.partition_calls),
            scanned_partitions: Arc::clone(&self.scanned_partitions),
            scanned_ranges: Arc::clone(&self.scanned_ranges),
        };
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(RegionScanExec::new(Box::new(scanner), request, None)?);
        Ok(scan)
    }
}

fn test_session() -> SessionState {
    let config = SessionConfig::new().with_target_partitions(2);
    SessionStateBuilder::new()
        .with_default_features()
        .with_config(config)
        .build()
}

fn timestamp_literal(value: i64, data_type: &DataType) -> Expr {
    let tz = match data_type {
        DataType::Timestamp(_, tz) => tz.clone(),
        _ => None,
    };
    Expr::Literal(ScalarValue::TimestampMillisecond(Some(value), tz), None)
}

async fn build_plan(
    session: &SessionState,
    provider: Arc<TestTableProvider>,
    range: (i64, i64),
) -> Arc<dyn ExecutionPlan> {
    let data_type = DataType::Timestamp(ArrowTimeUnit::Millisecond, None);
    let ts = Expr::Column(Column::from_name("ts"));
    let filters = vec![
        binary_expr(
            ts.clone(),
            Operator::GtEq,
            timestamp_literal(range.0, &data_type),
        ),
        binary_expr(ts, Operator::Lt, timestamp_literal(range.1, &data_type)),
    ];
    let provider: Arc<dyn TableProvider> = provider;
    let source = Arc::new(DefaultTableSource::new(provider));
    let logical = LogicalPlanBuilder::scan_with_filters("t", source, Some(vec![0]), filters)
        .unwrap()
        .aggregate(
            vec![Expr::Column(Column::from_name("ts"))],
            vec![count(lit(1_i64))],
        )
        .unwrap()
        .build()
        .unwrap();
    DefaultPhysicalPlanner::default()
        .create_physical_plan(&logical, session)
        .await
        .unwrap()
}

struct TestFixture {
    physical: Arc<dyn ExecutionPlan>,
    provider: Arc<TestTableProvider>,
    session: SessionState,
}

async fn wrap_fixture(provider: TestTableProvider, range: (i64, i64)) -> TestFixture {
    let session = test_session();
    let provider = Arc::new(provider);
    let physical = build_plan(&session, Arc::clone(&provider), range).await;
    TestFixture {
        physical,
        provider,
        session,
    }
}

fn rule_config(max_active: usize) -> ConfigOptions {
    let mut config = ConfigOptions::default();
    config
        .extensions
        .insert(ScanPartitionAggregateOptions { max_active });
    config
}

fn rewrite(plan: &Arc<dyn ExecutionPlan>, max_active: usize) -> Arc<dyn ExecutionPlan> {
    ScanPartitionAggregate
        .optimize(Arc::clone(plan), &rule_config(max_active))
        .unwrap()
}

fn find_node(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Option<Arc<dyn ExecutionPlan>> {
    if plan.name() == name {
        return Some(Arc::clone(plan));
    }
    for child in plan.children() {
        if let Some(found) = find_node(child, name) {
            return Some(found);
        }
    }
    None
}

async fn collect_counts(plan: &Arc<dyn ExecutionPlan>, session: &SessionState) -> Vec<(i64, i64)> {
    let mut stream = plan.execute(0, session.task_ctx()).unwrap();
    let mut actual = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let ts = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        let count = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            actual.push((ts.value(i), count.value(i)));
        }
    }
    actual.sort_unstable();
    actual
}

fn assert_unchanged(fixture: &TestFixture, name: &str) {
    let rewritten = rewrite(&fixture.physical, 1);
    assert!(Arc::ptr_eq(&rewritten, &fixture.physical), "{name}");
    assert_eq!(
        fixture.provider.prepare_calls.load(Ordering::Relaxed),
        0,
        "{name}"
    );
}

#[test]
fn one_time_envelope_per_scan_partition() {
    let envelopes =
        partition_time_envelopes(&two_hour_partitions(3), TimeUnit::Millisecond).unwrap();
    assert_eq!(envelopes.len(), 3);
    assert_eq!(
        envelopes
            .iter()
            .map(|envelope| envelope.scan_partition)
            .collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    assert_eq!(envelopes[0].lo.value(), 0);
    assert_eq!(envelopes[0].hi.value(), TWO_HOURS_MS);
    assert_eq!(envelopes[2].hi.value(), SIX_HOURS_MS);

    // An original partition with several ranges stays one scan partition
    // that spans the envelope of its ranges, even when they are unordered.
    let partitions = vec![
        vec![partition_range(0, 20, 30), partition_range(1, 0, 10)],
        vec![partition_range(2, 40, 50)],
    ];
    let envelopes = partition_time_envelopes(&partitions, TimeUnit::Millisecond).unwrap();
    assert_eq!(envelopes.len(), 2);
    assert_eq!(
        (
            envelopes[0].scan_partition,
            envelopes[0].lo.value(),
            envelopes[0].hi.value()
        ),
        (0, 0, 30)
    );
    assert_eq!(
        (
            envelopes[1].scan_partition,
            envelopes[1].lo.value(),
            envelopes[1].hi.value()
        ),
        (1, 40, 50)
    );

    // Envelopes are sorted by time while keeping the original partition number.
    let partitions = vec![
        vec![partition_range(0, 100, 110)],
        vec![partition_range(1, 0, 10)],
        vec![partition_range(2, 50, 60)],
    ];
    let envelopes = partition_time_envelopes(&partitions, TimeUnit::Millisecond).unwrap();
    assert_eq!(
        envelopes
            .iter()
            .map(|envelope| envelope.scan_partition)
            .collect::<Vec<_>>(),
        vec![1, 2, 0]
    );

    // Adjacent envelopes only share an endpoint and stay disjoint.
    let partitions = vec![
        vec![partition_range(0, 0, 10)],
        vec![partition_range(1, 10, 20)],
    ];
    assert_eq!(
        partition_time_envelopes(&partitions, TimeUnit::Millisecond)
            .unwrap()
            .len(),
        2
    );

    // A single partition is not eligible, even when it holds several ranges.
    assert!(
        partition_time_envelopes(
            &[vec![partition_range(0, 0, 10), partition_range(1, 20, 30)]],
            TimeUnit::Millisecond
        )
        .is_none()
    );
    assert!(partition_time_envelopes(&[], TimeUnit::Millisecond).is_none());

    // Cross-partition overlap rejects even when only inner ranges meet.
    let partitions = vec![
        vec![partition_range(0, 0, 10), partition_range(1, 20, 30)],
        vec![partition_range(2, 15, 25)],
    ];
    assert!(partition_time_envelopes(&partitions, TimeUnit::Millisecond).is_none());
    let partitions = vec![
        vec![partition_range(0, 0, 10)],
        vec![partition_range(1, 5, 15)],
    ];
    assert!(partition_time_envelopes(&partitions, TimeUnit::Millisecond).is_none());

    // An empty partition has no time envelope.
    assert!(
        partition_time_envelopes(
            &[vec![], vec![partition_range(1, 0, 10)]],
            TimeUnit::Millisecond
        )
        .is_none()
    );

    // Invalid and saturated ranges are rejected.
    assert!(
        partition_time_envelopes(
            &[
                vec![partition_range(0, 0, 10)],
                vec![partition_range(1, 10, 10)]
            ],
            TimeUnit::Millisecond
        )
        .is_none()
    );
    assert!(
        partition_time_envelopes(
            &[
                vec![partition_range(0, 0, 10)],
                vec![PartitionRange {
                    start: Timestamp::new(20, TimeUnit::Second),
                    end: Timestamp::new(30, TimeUnit::Second),
                    ..partition_range(1, 0, 0)
                }],
            ],
            TimeUnit::Millisecond
        )
        .is_none()
    );
    assert!(
        partition_time_envelopes(
            &[
                vec![partition_range(0, 0, 10)],
                vec![partition_range(1, 10, i64::MAX)],
            ],
            TimeUnit::Millisecond
        )
        .is_none()
    );

    let too_many: Vec<Vec<PartitionRange>> = (0..=MAX_SCAN_PARTITIONS)
        .map(|index| {
            vec![partition_range(
                index,
                index as i64 * 10,
                (index as i64 + 1) * 10,
            )]
        })
        .collect();
    assert!(partition_time_envelopes(&too_many, TimeUnit::Millisecond).is_none());
}

#[test]
fn disjointness_check_matches_partition_time_envelopes() {
    let partitions = two_hour_partitions(3);
    assert!(scan_partitions_are_time_disjoint(
        &partitions,
        TimeUnit::Millisecond
    ));
    assert_eq!(
        scan_partitions_are_time_disjoint(&partitions, TimeUnit::Millisecond),
        partition_time_envelopes(&partitions, TimeUnit::Millisecond).is_some()
    );
    let overlap = vec![
        vec![partition_range(0, 0, 10)],
        vec![partition_range(1, 5, 15)],
    ];
    assert!(!scan_partitions_are_time_disjoint(
        &overlap,
        TimeUnit::Millisecond
    ));
    assert!(!scan_partitions_are_time_disjoint(
        &[],
        TimeUnit::Millisecond
    ));
}

#[tokio::test]
async fn native_range_reuses_scan_and_preserves_group_counts() {
    let ranges = two_hour_ranges(3);
    let partitions = vec![vec![ranges[2]], vec![ranges[0]], vec![ranges[1]]];
    let mut rows = rows_for_six_hours();
    rows.push(rows[0]);
    let provider = TestTableProvider::new(rows.clone(), ScanRequest::default(), partitions.clone());
    let fixture = wrap_fixture(provider, (0, SIX_HOURS_MS)).await;
    let rewritten = rewrite(&fixture.physical, 1);

    assert!(!Arc::ptr_eq(&rewritten, &fixture.physical));
    assert_eq!(rewritten.output_partitioning().partition_count(), 1);
    let display = displayable(rewritten.as_ref()).indent(false).to_string();
    assert!(display.contains("mode=SinglePartitioned"), "{display}");
    assert!(display.contains("ThrottleExec: limit=1"), "{display}");
    assert!(
        display.contains("RangePartitionRemapExec: partitions=3, map=[1, 2, 0]"),
        "{display}"
    );
    assert_eq!(display.matches("SeqScan").count(), 1, "{display}");
    assert!(!display.contains("RepartitionExec"), "{display}");

    // The real scan remains a visible child and keeps its original partitions.
    let remap = find_node(&rewritten, "RangePartitionRemapExec").expect("remap node");
    assert_eq!(remap.output_partitioning().partition_count(), 3);
    let scan = Arc::clone(remap.children()[0]);
    assert!(scan.downcast_ref::<RegionScanExec>().is_some());
    let scan_ref = scan.downcast_ref::<RegionScanExec>().unwrap();
    assert_eq!(scan_ref.get_uncollapsed_partition_ranges(), partitions);
    assert_eq!(fixture.provider.scan_calls.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.provider.prepare_calls.load(Ordering::Relaxed), 0);

    let actual = collect_counts(&rewritten, &fixture.session).await;
    let mut expected = rows_for_six_hours()
        .into_iter()
        .map(|ts| (ts, if ts == rows[0] { 2 } else { 1 }))
        .collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(actual, expected);
    assert_eq!(fixture.provider.prepare_calls.load(Ordering::Relaxed), 0);
    // Scan partitions execute in time order: original partitions 1, 2, then 0.
    assert_eq!(
        *fixture.provider.scanned_partitions.lock().unwrap(),
        vec![1, 2, 0]
    );
}

#[tokio::test]
async fn max_active_throttles_without_changing_scan_partition_count() {
    let rows = vec![
        0,
        1_000,
        TWO_HOURS_MS,
        TWO_HOURS_MS + 1_000,
        2 * TWO_HOURS_MS,
        2 * TWO_HOURS_MS + 1_000,
        3 * TWO_HOURS_MS,
        3 * TWO_HOURS_MS + 1_000,
    ];
    let ranges = two_hour_ranges(4);
    let partitions = vec![
        vec![ranges[3]],
        vec![ranges[0]],
        vec![ranges[2]],
        vec![ranges[1]],
    ];
    let provider = TestTableProvider::new(rows.clone(), ScanRequest::default(), partitions);
    let fixture = wrap_fixture(provider, (0, 4 * TWO_HOURS_MS)).await;
    let rewritten = rewrite(&fixture.physical, 2);

    assert_eq!(rewritten.output_partitioning().partition_count(), 1);
    let display = displayable(rewritten.as_ref()).indent(false).to_string();
    assert!(display.contains("ThrottleExec: limit=2"), "{display}");
    assert!(
        display.contains("RangePartitionRemapExec: partitions=4, map=[1, 3, 2, 0]"),
        "{display}"
    );
    let remap = find_node(&rewritten, "RangePartitionRemapExec").expect("remap node");
    assert_eq!(remap.output_partitioning().partition_count(), 4);

    let actual = collect_counts(&rewritten, &fixture.session).await;
    let mut expected = rows.into_iter().map(|ts| (ts, 1)).collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(actual, expected);
    assert_eq!(fixture.provider.prepare_calls.load(Ordering::Relaxed), 0);
    assert_eq!(fixture.provider.partition_calls.load(Ordering::Relaxed), 4);
}

#[tokio::test]
async fn rule_is_disabled_without_positive_max_active() {
    let fixture = wrap_fixture(
        TestTableProvider::new(
            rows_for_six_hours(),
            ScanRequest::default(),
            two_hour_partitions(3),
        ),
        (0, SIX_HOURS_MS),
    )
    .await;
    let rewritten = rewrite(&fixture.physical, 0);
    assert!(Arc::ptr_eq(&rewritten, &fixture.physical));

    let disabled = ScanPartitionAggregate
        .optimize(Arc::clone(&fixture.physical), &ConfigOptions::default())
        .unwrap();
    assert!(Arc::ptr_eq(&disabled, &fixture.physical));
    assert_eq!(fixture.provider.prepare_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn aggregate_candidate_scan_reports_original_scan() {
    let fixture = wrap_fixture(
        TestTableProvider::new(
            rows_for_six_hours(),
            ScanRequest::default(),
            two_hour_partitions(3),
        ),
        (0, SIX_HOURS_MS),
    )
    .await;
    let (ptr, unit) = aggregate_candidate_scan(&fixture.physical).expect("candidate scan");
    assert_eq!(unit, TimeUnit::Millisecond);
    let scan = find_node(&fixture.physical, "RegionScanExec").expect("scan node");
    let scan_ref = scan.downcast_ref::<RegionScanExec>().unwrap();
    assert_eq!(ptr, scan_ref as *const RegionScanExec);
    assert!(scan_partitions_are_time_disjoint(
        &scan_ref.get_uncollapsed_partition_ranges(),
        unit
    ));
}

#[tokio::test]
async fn preserves_multi_range_partition_and_maps_out_of_order_partitions() {
    let r0 = partition_range(0, 0, 10);
    let r1 = partition_range(1, 5, 15);
    let r2 = partition_range(2, 30, 40);
    let partitions = vec![vec![r2], vec![r0.clone(), r1.clone()]];
    let provider = TestTableProvider::new(
        vec![0, 6, 31, 35],
        ScanRequest::default(),
        partitions.clone(),
    );
    let fixture = wrap_fixture(provider, (0, 40)).await;
    let rewritten = rewrite(&fixture.physical, 1);

    let display = displayable(rewritten.as_ref()).indent(false).to_string();
    assert!(
        display.contains("RangePartitionRemapExec: partitions=2, map=[1, 0]"),
        "{display}"
    );
    let remap = find_node(&rewritten, "RangePartitionRemapExec").expect("remap node");
    let scan = Arc::clone(remap.children()[0]);
    assert_eq!(
        scan.downcast_ref::<RegionScanExec>()
            .unwrap()
            .get_uncollapsed_partition_ranges(),
        partitions
    );

    let actual = collect_counts(&rewritten, &fixture.session).await;
    assert_eq!(actual, vec![(0, 1), (6, 1), (31, 1), (35, 1)]);
    assert_eq!(
        *fixture.provider.scanned_ranges.lock().unwrap(),
        vec![vec![r0, r1], vec![r2]]
    );
}

#[tokio::test]
async fn remap_revalidates_replaced_scan_child() {
    let rows = rows_for_six_hours();
    let partitions = two_hour_partitions(3);
    let fixture = wrap_fixture(
        TestTableProvider::new(rows.clone(), ScanRequest::default(), partitions.clone()),
        (0, SIX_HOURS_MS),
    )
    .await;
    let rewritten = rewrite(&fixture.physical, 1);
    let remap = find_node(&rewritten, "RangePartitionRemapExec").expect("remap node");

    let same_provider =
        TestTableProvider::new(rows.clone(), ScanRequest::default(), partitions.clone());
    let same_scan = same_provider
        .scan(&fixture.session, Some(&vec![0]), &[], None)
        .await
        .unwrap();
    let replaced = Arc::clone(&remap)
        .replace_children(
            vec![same_scan],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .unwrap();
    assert!(find_node(&replaced, "RegionScanExec").is_some());

    // Identical projected ts and ranges, but the ranges describe event_time.
    let mut provider = same_provider;
    let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 2));
    for (column_id, name, semantic_type) in [
        (1, "ts", SemanticType::Field),
        (2, "event_time", SemanticType::Timestamp),
    ] {
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                name,
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type,
            column_id,
        });
    }
    provider.metadata = Arc::new(builder.build().unwrap());
    let other_scan = provider
        .scan(&fixture.session, Some(&vec![0]), &[], None)
        .await
        .unwrap();
    assert_eq!(other_scan.schema(), remap.schema());
    assert!(
        Arc::clone(&remap)
            .replace_children(
                vec![other_scan],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute)
            )
            .is_err()
    );

    let changed_provider =
        TestTableProvider::new(rows, ScanRequest::default(), two_hour_partitions(2));
    let changed_scan = changed_provider
        .scan(&fixture.session, Some(&vec![0]), &[], None)
        .await
        .unwrap();
    let err = Arc::clone(&remap)
        .replace_children(
            vec![changed_scan],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .err()
        .expect("changed scan must be rejected");
    assert!(err.to_string().contains("scan child changed"), "{err}");
}

#[tokio::test]
async fn rewrite_preserves_scan_snapshot_fields() {
    for (snapshot_on_scan, memtable_max_sequence) in [(true, None), (false, Some(42u64))] {
        let request = ScanRequest {
            snapshot_on_scan,
            memtable_max_sequence,
            ..Default::default()
        };
        let fixture = wrap_fixture(
            TestTableProvider::new(rows_for_six_hours(), request, two_hour_partitions(3)),
            (0, SIX_HOURS_MS),
        )
        .await;
        let rewritten = rewrite(&fixture.physical, 1);
        assert!(!Arc::ptr_eq(&rewritten, &fixture.physical));
        let scan = find_node(&rewritten, "RegionScanExec").expect("scan node");
        let scan_ref = scan.downcast_ref::<RegionScanExec>().unwrap();
        assert_eq!(scan_ref.request().snapshot_on_scan, snapshot_on_scan);
        assert_eq!(
            scan_ref.request().memtable_max_sequence,
            memtable_max_sequence
        );
        assert_eq!(fixture.provider.prepare_calls.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn cross_partition_overlap_stays_unchanged_without_prepare() {
    let r0 = partition_range(0, 0, 10);
    let r1 = partition_range(1, 5, 15);
    let fixture = wrap_fixture(
        TestTableProvider::new(
            vec![0, 6, 7],
            ScanRequest::default(),
            vec![vec![r0], vec![r1]],
        ),
        (0, 15),
    )
    .await;
    assert_unchanged(&fixture, "overlap");
}

#[tokio::test]
async fn ineligible_scan_and_partition_shapes_stay_unchanged() {
    let invalid_partitions = vec![
        (
            "single_partition",
            vec![vec![partition_range(0, 0, TWO_HOURS_MS)]],
        ),
        (
            "single_partition_multiple_ranges",
            vec![vec![
                partition_range(0, 0, TWO_HOURS_MS),
                partition_range(1, TWO_HOURS_MS, 2 * TWO_HOURS_MS),
            ]],
        ),
        (
            "empty_partition",
            vec![vec![], vec![partition_range(1, 0, TWO_HOURS_MS)]],
        ),
        (
            "zero_width_range",
            vec![
                vec![partition_range(0, 0, TWO_HOURS_MS)],
                vec![partition_range(1, TWO_HOURS_MS, TWO_HOURS_MS)],
            ],
        ),
        (
            "saturated_end",
            vec![
                vec![partition_range(0, 0, TWO_HOURS_MS)],
                vec![partition_range(1, TWO_HOURS_MS, i64::MAX)],
            ],
        ),
        ("empty_scan", vec![]),
    ];
    for (name, partitions) in invalid_partitions {
        let fixture = wrap_fixture(
            TestTableProvider::new(rows_for_six_hours(), ScanRequest::default(), partitions),
            (0, SIX_HOURS_MS),
        )
        .await;
        assert_unchanged(&fixture, name);
    }

    let scan_cases: [(&str, ScanRequest, &'static str); 3] = [
        (
            "skip_sst",
            ScanRequest {
                skip_sst_files: true,
                ..Default::default()
            },
            "SeqScan",
        ),
        (
            "distribution",
            ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                ..Default::default()
            },
            "SeqScan",
        ),
        ("series_scanner", ScanRequest::default(), "SeriesScan"),
    ];
    for (name, request, scanner_name) in scan_cases {
        let fixture = wrap_fixture(
            TestTableProvider::new(rows_for_six_hours(), request, two_hour_partitions(3))
                .with_scanner_name(scanner_name),
            (0, SIX_HOURS_MS),
        )
        .await;
        assert_unchanged(&fixture, name);
    }
}

#[tokio::test]
async fn rewritten_root_is_a_throttled_aggregate() {
    let rows = rows_for_six_hours();
    let fixture = wrap_fixture(
        TestTableProvider::new(rows, ScanRequest::default(), two_hour_partitions(3)),
        (0, SIX_HOURS_MS),
    )
    .await;
    let rewritten = rewrite(&fixture.physical, 1);
    let throttle = rewritten.downcast_ref::<ThrottleExec>().expect("throttle");
    let input = Arc::clone(throttle.input());
    assert!(
        input
            .downcast_ref::<datafusion::physical_plan::aggregates::AggregateExec>()
            .is_some()
    );
    assert_eq!(fixture.provider.prepare_calls.load(Ordering::Relaxed), 0);
}
