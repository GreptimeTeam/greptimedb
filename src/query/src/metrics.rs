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

use std::collections::BTreeMap;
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
    pub static ref OPTIMIZE_LOGICAL_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["optimize_logicalplan"]);
    pub static ref OPTIMIZE_PHYSICAL_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["optimize_physicalplan"]);
    pub static ref CREATE_PHYSICAL_ELAPSED: Histogram = QUERY_STAGE_ELAPSED
        .with_label_values(&["create_physicalplan"]);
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
        let piece_watermarks = collect_piece_watermarks(self.plan.clone());
        if !piece_watermarks.is_empty() {
            metrics.piece_watermarks = piece_watermarks;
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
    let piece_watermarks = collect_piece_watermarks(plan);
    if piece_watermarks.is_empty() {
        None
    } else {
        Some(RecordBatchMetrics {
            piece_watermarks,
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

/// Collects what each region scan delivered, piece by piece, across the plan's merge scans.
fn collect_piece_watermarks(plan: Arc<dyn ExecutionPlan>) -> Vec<PieceWatermark> {
    let mut merged = BTreeMap::<PieceKey, u64>::new();
    let mut stack = vec![plan];

    while let Some(plan) = stack.pop() {
        if let Some(merge_scan) = plan.downcast_ref::<MergeScanExec>()
            && !merge_scan.is_flow_sink_scan()
        {
            merge_merge_scan_piece_watermarks(&mut merged, merge_scan.sub_stage_metrics());
        }
        stack.extend(plan.children().into_iter().cloned());
    }

    finalize_piece_watermarks(merged)
}

/// Merge a batch of piece watermarks into the global merged state.
///
/// Two reports of one `(scanned_region, creator, partition_expr)` state delivery of
/// `creator:(SeqC, seq_h]` each, so their union is `creator:(SeqC, max]`: taking the lesser would
/// shrink the interval a recompute reads and skip rows.
fn merge_piece_watermarks(
    merged: &mut BTreeMap<PieceKey, u64>,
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
            .and_modify(|existing| *existing = (*existing).max(seq_h))
            .or_insert(seq_h);
    }
}

/// Merges what the branches of one merge scan reported.
///
/// A region the merge scan read whose branches reported no piece of it states nothing: it either
/// delivered nothing *and* proved so, or it never reported through this protocol at all (an older
/// datanode in a rolling upgrade sends region-keyed watermarks, which decode to no piece). A
/// number invented for it — 0 or otherwise — would be accepted as delivery proven up to that
/// number, so the region is left unstated and the consumer sees a region it cannot place instead
/// of a bound it never proved.
fn merge_merge_scan_piece_watermarks(
    merged: &mut BTreeMap<PieceKey, u64>,
    sub_stage_metrics: impl IntoIterator<Item = RecordBatchMetrics>,
) {
    for metrics in sub_stage_metrics {
        merge_piece_watermarks(merged, metrics.piece_watermarks);
    }
}

fn finalize_piece_watermarks(merged: BTreeMap<PieceKey, u64>) -> Vec<PieceWatermark> {
    merged
        .into_iter()
        .map(
            |((scanned_region, creator, partition_expr), seq_h)| PieceWatermark {
                scanned_region,
                creator,
                partition_expr,
                seq_h,
            },
        )
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use api::v1::region::{RemoteDynFilterUnregister, RemoteDynFilterUpdate};
    use async_trait::async_trait;
    use common_recordbatch::adapter::PieceWatermarkAccumulator;
    use datafusion::arrow::datatypes::Schema as ArrowSchema;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion_expr::LogicalPlanBuilder;
    use session::ReadPreference;
    use session::context::QueryContextBuilder;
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

    /// Two branches of one holder delivered up to 7 and up to 9 of that holder's numbering, and
    /// both scans closed at 20: a scan that delivered rows of its own states what it delivered,
    /// and the union of `(9, 7]` and `(9, 9]` is `(9, 9]`.
    #[test]
    fn merge_merge_scan_piece_watermarks_keeps_the_greatest_delivery_of_one_holder() {
        let branch = |seq_h: u64| {
            let report = Arc::new(PieceWatermarkAccumulator::new(9));
            report.record(9, None, seq_h);
            report.name_whole_domain(20, None);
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
                vec![own_piece(9, 9)],
                "two deliveries of one holder keep the greater, in either order"
            );
        }
    }

    /// Two reports of one foreign piece state delivery of `(C, 7]` and `(C, 9]` of the creator's
    /// numbering, whose union is `(C, 9]`: the greater is what a recompute can safely skip past.
    #[test]
    fn merge_merge_scan_piece_watermarks_keeps_the_greatest_foreign_delivery() {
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

            assert_eq!(
                finalize_piece_watermarks(merged),
                vec![PieceWatermark {
                    scanned_region: 3,
                    creator: 1,
                    partition_expr: None,
                    seq_h: 9,
                }],
                "two reports of one foreign piece keep the greater, in either order"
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
