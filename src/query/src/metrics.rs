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

use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use common_recordbatch::adapter::{PieceWatermark, RecordBatchMetrics};
use common_recordbatch::{OrderOption, RecordBatch, RecordBatchStream, SendableRecordBatchStream};
use datafusion::physical_plan::ExecutionPlan;
use datatypes::schema::SchemaRef;
use futures::Stream;
use futures_util::ready;
use lazy_static::lazy_static;
use prometheus::*;
use session::context::QueryContextRef;

use crate::dist_plan::MergeScanExec;
use crate::error::Result;
use crate::options::FlowQueryExtensions;

lazy_static! {
    /// Timer of different stages in query.
    pub static ref QUERY_STAGE_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_query_stage_elapsed",
        "query engine time elapsed during each stage",
        &["stage"],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    pub static ref PARSE_SQL_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["parse_sql"]);
    pub static ref PARSE_PROMQL_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["parse_promql"]);
    pub(crate) static ref ANALYZE_LOGICAL_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["analyze_logicalplan"]);
    pub static ref OPTIMIZE_LOGICAL_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["optimize_logicalplan"]);
    pub static ref OPTIMIZE_PHYSICAL_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["optimize_physicalplan"]);
    pub static ref CREATE_PHYSICAL_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["create_physicalplan"]);
    pub(crate) static ref BUILD_PHYSICAL_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["build_physicalplan"]);
    pub static ref EXEC_PLAN_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["execute_plan"]);
    pub static ref MERGE_SCAN_POLL_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["merge_scan_poll"]);

    pub static ref MERGE_SCAN_REGIONS: Histogram = register_histogram!(
        "greptime_query_merge_scan_regions",
        "query merge scan regions"
    )
    .unwrap();
    pub static ref MERGE_SCAN_ERRORS_TOTAL: IntCounter = register_int_counter!(
        "greptime_query_merge_scan_errors_total",
        "query merge scan errors total"
    )
    .unwrap();
    pub static ref PUSH_DOWN_FALLBACK_ERRORS_TOTAL: IntCounter = register_int_counter!(
        "greptime_push_down_fallback_errors_total",
        "query push down fallback errors total"
    )
    .unwrap();

    pub static ref QUERY_MEMORY_POOL_USAGE_BYTES: IntGauge = register_int_gauge!(
        "greptime_query_memory_pool_usage_bytes",
        "current query memory pool usage in bytes"
    )
    .unwrap();

    pub static ref QUERY_MEMORY_POOL_REJECTED_TOTAL: IntCounter = register_int_counter!(
        "greptime_query_memory_pool_rejected_total",
        "total number of query memory allocations rejected"
    )
    .unwrap();

    /// Remote dynamic filter fanout RPC results, labeled with status.
    pub static ref REMOTE_DYN_FILTER_UPDATE_RPC_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_query_remote_dyn_filter_update_rpc_total",
        "remote dynamic filter fanout RPC results",
        &["status"]
    )
    .unwrap();

    /// Remote dynamic filter fanout payload bytes.
    pub static ref REMOTE_DYN_FILTER_PAYLOAD_BYTES: Histogram = register_histogram!(
        "greptime_query_remote_dyn_filter_payload_bytes",
        "remote dynamic filter fanout payload bytes",
        vec![
            128.0, 256.0, 512.0, 1024.0, 2048.0, 4096.0, 8192.0, 16384.0, 32768.0,
            65536.0, 131072.0, 262144.0, 524288.0,
        ]
    )
    .unwrap();

    /// Remote dynamic filter encode results, labeled with result.
    pub static ref REMOTE_DYN_FILTER_ENCODE_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_query_remote_dyn_filter_encode_total",
        "remote dynamic filter encode results",
        &["result"]
    )
    .unwrap();

    /// Statements the native PromQL route refused, by the cause it recorded.
    ///
    /// A refused statement fails: no other route plans it, so the counter and the log line beside
    /// it are what make its rate observable per cause.
    pub static ref NATIVE_PROMQL_DECLINED_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_query_native_promql_declined_total",
        "native PromQL expressions the route refused, by cause",
        &["reason"]
    )
    .unwrap();

    /// Statements whose metadata drop the native PromQL planner could not prove for its key
    /// columns, by reason.
    ///
    /// A plan-time risk hint, not a record of work done. The canonical pass decides a drop from the
    /// labels a tree reports; the one fact those labels cannot state is the scan's key columns: a
    /// primary-key column that holds `NULL` in one series and `''` in another decodes to an absent
    /// and to an empty label, and a name-dropping kernel drops the empty one with the metadata
    /// labels, so two such series can leave it as one label set. Nothing is collected for that pair,
    /// so this counts the statements where it is possible at all.
    ///
    /// The statement is counted when *every* input's key columns lack the proof - the fact is taken
    /// as an `all` over the inputs, like the flag that reports it. Being counted therefore does not
    /// mean a collision happens: the pair needs two stored series that agree on every other label,
    /// and it says nothing about whether anything was collected above them.
    pub static ref DUPLICATE_LABELSET_CHECK_UNPROVED_TOTAL: IntCounterVec =
        register_int_counter_vec!(
            "greptime_query_duplicate_labelset_check_unproved_total",
            "native PromQL statements whose metadata drop its key columns could not prove, by reason",
            &["reason"]
        )
        .unwrap();
}

/// A stream to call the callback once a RecordBatch stream is done.
pub struct OnDone<F> {
    stream: SendableRecordBatchStream,
    callback: Option<F>,
}

impl<F> OnDone<F> {
    /// Attaches a `callback` to invoke once the `stream` is terminated.
    pub fn new(stream: SendableRecordBatchStream, callback: F) -> Self {
        Self {
            stream,
            callback: Some(callback),
        }
    }
}

impl<F: FnOnce() + Unpin> RecordBatchStream for OnDone<F> {
    fn name(&self) -> &str {
        self.stream.name()
    }

    fn schema(&self) -> SchemaRef {
        self.stream.schema()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.stream.output_ordering()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        self.stream.metrics()
    }
}

impl<F: FnOnce() + Unpin> Stream for OnDone<F> {
    type Item = common_recordbatch::error::Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match ready!(Pin::new(&mut self.stream).poll_next(cx)) {
            Some(rb) => Poll::Ready(Some(rb)),
            None => {
                if let Some(callback) = self.callback.take() {
                    callback();
                }
                Poll::Ready(None)
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

pub struct RegionWatermarkMetricsStream {
    stream: SendableRecordBatchStream,
    plan: Arc<dyn ExecutionPlan>,
}

impl RegionWatermarkMetricsStream {
    pub fn new(stream: SendableRecordBatchStream, plan: Arc<dyn ExecutionPlan>) -> Self {
        Self { stream, plan }
    }
}

impl RecordBatchStream for RegionWatermarkMetricsStream {
    fn name(&self) -> &str {
        self.stream.name()
    }

    fn schema(&self) -> SchemaRef {
        self.stream.schema()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.stream.output_ordering()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        let mut metrics = self.stream.metrics()?;
        let report = collect_plan_scan_report(self.plan.clone());
        if !report.piece_watermarks.is_empty() {
            metrics.piece_watermarks = report.piece_watermarks;
        }
        if let Some(scanned_regions) = report.scanned_regions {
            metrics.scanned_regions = Some(scanned_regions);
        }
        Some(metrics)
    }
}

impl Stream for RegionWatermarkMetricsStream {
    type Item = common_recordbatch::error::Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.stream).poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

/// Returns whether terminal region watermark metrics should be collected for the query context.
pub fn should_collect_region_watermark_from_query_ctx(query_ctx: &QueryContextRef) -> Result<bool> {
    Ok(
        FlowQueryExtensions::parse_flow_extensions(&query_ctx.extensions())?
            .is_some_and(|extensions| extensions.should_collect_region_watermark()),
    )
}

/// Attaches terminal region watermark metrics to `stream` when collection is requested.
pub fn maybe_attach_region_watermark_metrics(
    stream: SendableRecordBatchStream,
    plan: Arc<dyn ExecutionPlan>,
    should_collect_region_watermark: bool,
) -> SendableRecordBatchStream {
    if should_collect_region_watermark {
        Box::pin(RegionWatermarkMetricsStream::new(stream, plan))
    } else {
        stream
    }
}

pub fn terminal_recordbatch_metrics_from_plan(
    plan: Arc<dyn ExecutionPlan>,
) -> Option<RecordBatchMetrics> {
    let report = collect_plan_scan_report(plan);
    if report.piece_watermarks.is_empty() {
        None
    } else {
        Some(RecordBatchMetrics {
            piece_watermarks: report.piece_watermarks,
            scanned_regions: report.scanned_regions,
            ..Default::default()
        })
    }
}

/// Collects terminal record-batch metrics from `plan` only when requested.
pub fn terminal_recordbatch_metrics_from_plan_if_requested(
    plan: Option<Arc<dyn ExecutionPlan>>,
    should_collect_region_watermark: bool,
) -> Option<RecordBatchMetrics> {
    if should_collect_region_watermark {
        plan.and_then(terminal_recordbatch_metrics_from_plan)
    } else {
        None
    }
}

/// The key of one piece: the region that ran the scan, the region that allocated the delivered
/// rows' sequences, and the creator-side expression those rows belong to.
type PieceKey = (u64, u64, Option<String>);

/// What a plan proves about the regions it read, independently of what those regions reported.
struct PlanScanReport {
    /// What each region scan delivered, piece by piece, across the plan's merge scans.
    piece_watermarks: Vec<PieceWatermark>,
    /// The regions the plan asked for a scan of, or `None` when the plan holds no merge scan to
    /// state them with.
    scanned_regions: Option<Vec<u64>>,
}

/// Collects the plan's own statement of the regions it read together with what they delivered.
///
/// The two are one walk because they are two views of one plan: `piece_watermarks` comes from what
/// the branches reported, `scanned_regions` from the regions the merge scans were built over. The
/// second does not shrink when a branch reports nothing, which is what lets a consumer of the
/// first see a region that went unstated instead of reading the report as complete.
fn collect_plan_scan_report(plan: Arc<dyn ExecutionPlan>) -> PlanScanReport {
    let mut merged = BTreeMap::<PieceKey, BTreeSet<u64>>::new();
    let mut scanned_regions = BTreeSet::<u64>::new();
    let mut states_plan = false;
    let mut stack = vec![plan];

    while let Some(plan) = stack.pop() {
        if let Some(merge_scan) = plan.downcast_ref::<MergeScanExec>()
            && !merge_scan.is_flow_sink_scan()
        {
            states_plan = true;
            scanned_regions.extend(merge_scan.regions().iter().map(|region| region.as_u64()));
            merge_merge_scan_piece_watermarks(&mut merged, merge_scan.sub_stage_metrics());
        }
        stack.extend(plan.children().into_iter().cloned());
    }

    PlanScanReport {
        piece_watermarks: finalize_piece_watermarks(merged),
        scanned_regions: states_plan.then(|| scanned_regions.into_iter().collect()),
    }
}

/// Merges a batch of piece watermarks into the merged state, keeping every stated boundary.
///
/// Two reports of one `(scanned_region, creator, partition_expr)` are two statements about the
/// same rows, and nothing in them says which of the two this plan covered: the greater would
/// claim delivery of a range one branch never read, and the lesser would shrink the range the
/// other branch did read. Both are therefore kept as stated, so a consumer that needs one
/// boundary for a piece sees the disagreement and refuses it instead of folding it away here.
fn merge_piece_watermarks(
    merged: &mut BTreeMap<PieceKey, BTreeSet<u64>>,
    pieces: impl IntoIterator<Item = PieceWatermark>,
) {
    for PieceWatermark {
        scanned_region,
        creator,
        partition_expr,
        seq_h,
    } in pieces
    {
        merged
            .entry((scanned_region, creator, partition_expr))
            .or_default()
            .insert(seq_h);
    }
}

/// Merges what the branches of one merge scan reported.
///
/// A region the merge scan read whose branches reported no piece of it states nothing: it either
/// delivered nothing *and* proved so, or it never reported through this protocol at all (an older
/// datanode in a rolling upgrade sends region-keyed watermarks, which decode to no piece). A
/// number invented for it — 0 or otherwise — would be accepted as delivery proven up to that
/// number, so the region is left unstated and the consumer sees a region it cannot place instead
/// of a bound it never proved. [`PlanScanReport::scanned_regions`] is what names that region for
/// the consumer: the plan still lists it, so "unstated" is visible rather than self-consistent.
fn merge_merge_scan_piece_watermarks(
    merged: &mut BTreeMap<PieceKey, BTreeSet<u64>>,
    sub_stage_metrics: impl IntoIterator<Item = RecordBatchMetrics>,
) {
    for metrics in sub_stage_metrics {
        merge_piece_watermarks(merged, metrics.piece_watermarks);
    }
}

fn finalize_piece_watermarks(merged: BTreeMap<PieceKey, BTreeSet<u64>>) -> Vec<PieceWatermark> {
    let mut report = Vec::with_capacity(merged.len());
    for ((scanned_region, creator, partition_expr), boundaries) in merged {
        for seq_h in boundaries {
            report.push(PieceWatermark {
                scanned_region,
                creator,
                partition_expr: partition_expr.clone(),
                seq_h,
            });
        }
    }
    report
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    use api::v1::region::{RemoteDynFilterUnregister, RemoteDynFilterUpdate};
    use async_trait::async_trait;
    use common_meta::peer::Peer;
    use common_query::request::QueryRequest;
    use common_recordbatch::adapter::PieceWatermarkAccumulator;
    use datafusion::arrow::datatypes::Schema as ArrowSchema;
    use datafusion::execution::{SessionStateBuilder, TaskContext};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion_expr::LogicalPlanBuilder;
    use futures_util::StreamExt;
    use session::ReadPreference;
    use session::context::{QueryContext, QueryContextBuilder};
    use store_api::storage::RegionId;
    use table::table_name::TableName;

    use super::*;
    use crate::dist_plan::RemoteDynFilterProducerId;
    use crate::options::{FLOW_RETURN_REGION_SEQ, FLOW_SINK_TABLE_ID};
    use crate::region_query::RegionQueryHandler;

    struct NoopRegionQueryHandler;

    #[async_trait]
    impl RegionQueryHandler for NoopRegionQueryHandler {
        async fn select_target(
            &self,
            _read_preference: ReadPreference,
            _region_id: RegionId,
        ) -> Result<crate::region_query::RegionQueryTarget> {
            unreachable!("metrics tests should not execute remote queries")
        }

        async fn do_get(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _request: common_query::request::QueryRequest,
        ) -> Result<SendableRecordBatchStream> {
            unreachable!("metrics tests should not execute remote queries")
        }

        async fn handle_remote_dyn_filter_update(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _update: RemoteDynFilterUpdate,
        ) -> Result<()> {
            unreachable!("metrics tests should not send remote dyn filter updates")
        }

        async fn handle_remote_dyn_filter_unregister(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _unregister: RemoteDynFilterUnregister,
        ) -> Result<()> {
            unreachable!("metrics tests should not send remote dyn filter unregisters")
        }
    }

    /// One report of a scan of `region` that delivered its own numbers up to each stated bound.
    fn metrics_claiming_own_watermarks(entries: &[(u64, u64)]) -> RecordBatchMetrics {
        RecordBatchMetrics {
            piece_watermarks: entries
                .iter()
                .map(|(region_id, seq_h)| PieceWatermark {
                    scanned_region: *region_id,
                    creator: *region_id,
                    partition_expr: None,
                    seq_h: *seq_h,
                })
                .collect(),
            ..Default::default()
        }
    }

    fn own_piece(region_id: u64, seq_h: u64) -> PieceWatermark {
        PieceWatermark {
            scanned_region: region_id,
            creator: region_id,
            partition_expr: None,
            seq_h,
        }
    }

    fn test_merge_scan_exec(table_id: u32, query_ctx: QueryContextRef) -> Arc<dyn ExecutionPlan> {
        let session_state = SessionStateBuilder::new().with_default_features().build();
        let plan = LogicalPlanBuilder::empty(false).build().unwrap();
        let schema = ArrowSchema::empty();

        Arc::new(
            MergeScanExec::new(
                &session_state,
                TableName::new("greptime", "public", "test"),
                vec![RegionId::new(table_id, 0)],
                plan,
                &schema,
                Arc::new(NoopRegionQueryHandler),
                query_ctx,
                1,
                Some(RemoteDynFilterProducerId::new(0)),
                false,
            )
            .unwrap(),
        )
    }

    fn flow_query_ctx_with_sink_table_id(sink_table_id: u32) -> QueryContextRef {
        Arc::new(
            QueryContextBuilder::default()
                .set_extension(FLOW_RETURN_REGION_SEQ.to_string(), "true".to_string())
                .set_extension(FLOW_SINK_TABLE_ID.to_string(), sink_table_id.to_string())
                .build(),
        )
    }

    #[test]
    fn terminal_metrics_returns_none_without_merge_scan() {
        let plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(ArrowSchema::empty())));
        assert!(terminal_recordbatch_metrics_from_plan(plan).is_none());
    }

    /// Whether the plan under test is the scan of the flow's sink table.
    fn is_flow_sink_scan(plan: &Arc<dyn ExecutionPlan>) -> bool {
        plan.downcast_ref::<MergeScanExec>()
            .expect("the plan under test is a merge scan")
            .is_flow_sink_scan()
    }

    /// The scan of the sink table itself is skipped, which is the only scan the flow-sink
    /// extension takes out of the report.
    #[test]
    fn terminal_metrics_skip_flow_sink_merge_scan_regions() {
        let query_ctx = flow_query_ctx_with_sink_table_id(42);
        let plan = test_merge_scan_exec(42, query_ctx);

        assert!(is_flow_sink_scan(&plan));
        assert!(terminal_recordbatch_metrics_from_plan(plan).is_none());
    }

    /// A scan of another table is a source of the flow and is not skipped. No branch of it
    /// reported a piece, so it states no bound at all: a region whose delivery nothing proved is
    /// left unnamed instead of being named with a number no scan delivered.
    #[test]
    fn terminal_metrics_keep_source_merge_scan_regions_with_sink_extension() {
        let query_ctx = flow_query_ctx_with_sink_table_id(42);
        let plan = test_merge_scan_exec(43, query_ctx);

        assert!(!is_flow_sink_scan(&plan));
        assert!(terminal_recordbatch_metrics_from_plan(plan).is_none());
    }

    /// A region the merge scan read that no branch reported says nothing about its delivery — it
    /// may have delivered nothing, or it may not have reported at all, as an older datanode in a
    /// rolling upgrade does. Either way it is left unnamed: naming it with `0` would state a
    /// delivery that was never proved, and a consumer advancing its cursor to `0` reads its rows
    /// again.
    #[test]
    fn merge_merge_scan_piece_watermarks_leaves_unreported_regions_unstated() {
        let mut merged = BTreeMap::new();

        merge_merge_scan_piece_watermarks(&mut merged, std::iter::empty());

        assert!(finalize_piece_watermarks(merged).is_empty());
    }

    #[test]
    fn merge_merge_scan_piece_watermarks_keeps_matching_delivered_values() {
        let mut merged = BTreeMap::new();

        merge_merge_scan_piece_watermarks(
            &mut merged,
            [
                metrics_claiming_own_watermarks(&[(42, 7)]),
                metrics_claiming_own_watermarks(&[(42, 7)]),
            ],
        );

        assert_eq!(finalize_piece_watermarks(merged), vec![own_piece(42, 7)]);
    }

    /// Two branches of one holder state that holder's numbering read to 7 and to 9, which is two
    /// statements about the same rows: the report keeps both, so a consumer that needs one bound
    /// for the piece sees the disagreement and refuses the round instead of skipping rows only one
    /// branch read.
    #[test]
    fn merge_merge_scan_piece_watermarks_keeps_a_divergent_own_bound() {
        let branch = |seq_h: u64| {
            let report = Arc::new(PieceWatermarkAccumulator::new(9));
            report.state(9, None, seq_h);
            RecordBatchMetrics {
                piece_watermarks: report.report(),
                ..Default::default()
            }
        };

        for reports in [[7, 9], [9, 7]] {
            let mut merged = BTreeMap::new();

            merge_merge_scan_piece_watermarks(&mut merged, reports.map(branch));

            assert_eq!(
                finalize_piece_watermarks(merged),
                vec![own_piece(9, 7), own_piece(9, 9)],
                "two boundaries of one piece are kept as stated, in either order"
            );
        }
    }

    /// Two reports of one foreign piece state delivery of `(C, 7]` and `(C, 9]` of the creator's
    /// numbering. Nothing in them says which of the two the plan covered, so the report keeps both
    /// rather than claiming the union: a consumer refusing one piece with two boundaries can retry,
    /// a consumer handed the greater one would skip the rows only the lesser read.
    #[test]
    fn merge_merge_scan_piece_watermarks_keeps_a_divergent_foreign_delivery() {
        for reports in [[7, 9], [9, 7]] {
            let mut merged = BTreeMap::new();

            merge_merge_scan_piece_watermarks(
                &mut merged,
                reports.map(|seq_h| RecordBatchMetrics {
                    piece_watermarks: vec![PieceWatermark {
                        scanned_region: 3,
                        creator: 1,
                        partition_expr: None,
                        seq_h,
                    }],
                    ..Default::default()
                }),
            );

            let divergent = |seq_h: u64| PieceWatermark {
                scanned_region: 3,
                creator: 1,
                partition_expr: None,
                seq_h,
            };
            assert_eq!(
                finalize_piece_watermarks(merged),
                vec![divergent(7), divergent(9)],
                "two reports of one foreign piece are kept as stated, in either order"
            );
        }
    }

    /// A foreign delivery never stands in for the holder's own bound: an own bound a branch left
    /// unproved stays unproved, however far the other creator got.
    #[test]
    fn merge_merge_scan_piece_watermarks_keeps_an_unproved_own_bound_unproved() {
        let mut merged = BTreeMap::new();

        merge_merge_scan_piece_watermarks(
            &mut merged,
            [RecordBatchMetrics {
                piece_watermarks: vec![
                    PieceWatermark {
                        scanned_region: 3,
                        creator: 1,
                        partition_expr: None,
                        seq_h: 9,
                    },
                    own_piece(3, 0),
                ],
                ..Default::default()
            }],
        );

        assert_eq!(
            finalize_piece_watermarks(merged),
            vec![
                PieceWatermark {
                    scanned_region: 3,
                    creator: 1,
                    partition_expr: None,
                    seq_h: 9,
                },
                own_piece(3, 0),
            ],
            "the greater rule of a foreign delivery does not widen an unproved own bound"
        );
    }

    /// Two creators of one holder are two pieces: what one delivered says nothing about the other.
    #[test]
    fn merge_merge_scan_piece_watermarks_keeps_creators_apart() {
        let mut merged = BTreeMap::new();
        let pieces = |creator: u64, seq_h: u64| RecordBatchMetrics {
            piece_watermarks: vec![PieceWatermark {
                scanned_region: 3,
                creator,
                partition_expr: None,
                seq_h,
            }],
            ..Default::default()
        };

        merge_merge_scan_piece_watermarks(&mut merged, [pieces(1, 9), pieces(3, 2)]);

        assert_eq!(
            finalize_piece_watermarks(merged),
            vec![
                PieceWatermark {
                    scanned_region: 3,
                    creator: 1,
                    partition_expr: None,
                    seq_h: 9,
                },
                own_piece(3, 2),
            ]
        );
    }

    /// A region one merge scan read but a branch of it did not report states nothing, and stating
    /// nothing never lowers what another branch of the same region delivered.
    #[test]
    fn merge_merge_scan_piece_watermarks_missing_branch_does_not_lower_a_delivery() {
        let mut merged = BTreeMap::new();

        merge_merge_scan_piece_watermarks(
            &mut merged,
            [metrics_claiming_own_watermarks(&[(9, 21)])],
        );
        merge_merge_scan_piece_watermarks(&mut merged, std::iter::empty());

        assert_eq!(finalize_piece_watermarks(merged), vec![own_piece(9, 21)]);
    }

    /// A region branch that states terminal metrics when it ends, without delivering a row.
    struct ReportedRegionStream {
        schema: datatypes::schema::SchemaRef,
        metrics: RecordBatchMetrics,
    }

    impl Stream for ReportedRegionStream {
        type Item = common_recordbatch::error::Result<RecordBatch>;

        fn poll_next(
            self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            Poll::Ready(None)
        }
    }

    impl RecordBatchStream for ReportedRegionStream {
        fn schema(&self) -> datatypes::schema::SchemaRef {
            self.schema.clone()
        }

        fn output_ordering(&self) -> Option<&[OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<RecordBatchMetrics> {
            Some(self.metrics.clone())
        }
    }

    /// Answers each region with the metrics that region's datanode reported, and no row.
    struct ReportingRegionQueryHandler {
        schema: datatypes::schema::SchemaRef,
        reported: HashMap<u64, RecordBatchMetrics>,
    }

    #[async_trait]
    impl RegionQueryHandler for ReportingRegionQueryHandler {
        async fn select_target(
            &self,
            _read_preference: ReadPreference,
            _region_id: RegionId,
        ) -> Result<crate::region_query::RegionQueryTarget> {
            Ok(crate::region_query::RegionQueryTarget::new(Peer {
                id: 1,
                addr: "127.0.0.1:1".to_string(),
            }))
        }

        async fn do_get(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            request: QueryRequest,
        ) -> Result<SendableRecordBatchStream> {
            Ok(Box::pin(ReportedRegionStream {
                schema: self.schema.clone(),
                metrics: self
                    .reported
                    .get(&request.region_id.as_u64())
                    .cloned()
                    .unwrap_or_default(),
            }))
        }

        async fn handle_remote_dyn_filter_update(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _update: RemoteDynFilterUpdate,
        ) -> Result<()> {
            unreachable!("metrics tests should not send remote dyn filter updates")
        }

        async fn handle_remote_dyn_filter_unregister(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _unregister: RemoteDynFilterUnregister,
        ) -> Result<()> {
            unreachable!("metrics tests should not send remote dyn filter unregisters")
        }
    }

    /// The plan read two regions; region 1's branch states its own delivery up to 10, and region
    /// 2's branch states nothing at all, as a datanode that still answers in the pre-upgrade shape
    /// does. The plan is the only side that still names region 2, and it does: the terminal
    /// report keeps it in `scanned_regions` while the pieces state only what region 1 delivered.
    ///
    /// Without that statement a consumer comparing the two reported sets finds them equal and
    /// advances past region 2, which is the hole this test holds shut.
    #[tokio::test]
    async fn terminal_metrics_name_a_planned_region_that_reported_nothing() {
        let session_state = SessionStateBuilder::new().with_default_features().build();
        let plan = LogicalPlanBuilder::empty(false).build().unwrap();
        let arrow_schema = ArrowSchema::empty();
        let schema = Arc::new(datatypes::schema::Schema::new(vec![]));
        let reported_region = RegionId::new(1, 0).as_u64();
        let silent_region = RegionId::new(1, 1).as_u64();
        let handler = Arc::new(ReportingRegionQueryHandler {
            schema,
            reported: HashMap::from([(
                reported_region,
                RecordBatchMetrics {
                    piece_watermarks: vec![own_piece(reported_region, 10)],
                    ..Default::default()
                },
            )]),
        });

        let exec: Arc<dyn ExecutionPlan> = Arc::new(
            MergeScanExec::new(
                &session_state,
                TableName::new("greptime", "public", "test"),
                vec![
                    RegionId::from_u64(reported_region),
                    RegionId::from_u64(silent_region),
                ],
                plan,
                &arrow_schema,
                handler,
                QueryContext::arc(),
                1,
                None,
                false,
            )
            .unwrap(),
        );

        let mut stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        while stream.next().await.is_some() {}

        let metrics = terminal_recordbatch_metrics_from_plan(exec).unwrap();
        assert_eq!(
            metrics.piece_watermarks,
            vec![own_piece(reported_region, 10)],
            "only the branch that reported states a delivery"
        );
        assert_eq!(
            metrics.scanned_regions,
            Some(vec![reported_region, silent_region]),
            "the plan states the region that reported nothing"
        );
    }

    #[test]
    fn merge_merge_scan_piece_watermarks_missing_branch_does_not_lower_a_delivery_in_any_order() {
        let mut merged = BTreeMap::new();

        merge_merge_scan_piece_watermarks(&mut merged, std::iter::empty());
        merge_merge_scan_piece_watermarks(
            &mut merged,
            [metrics_claiming_own_watermarks(&[(9, 21)])],
        );

        assert_eq!(finalize_piece_watermarks(merged), vec![own_piece(9, 21)]);
    }
}
