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

#[cfg(test)]
use std::cell::Cell;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ahash::HashMap;
use arrow_schema::{
    ArrowError, DataType as ArrowDataType, Field, Schema as ArrowSchema,
    SchemaRef as ArrowSchemaRef, SortOptions,
};
use async_stream::stream;
use bytes::Bytes;
use common_catalog::parse_catalog_and_schema_from_db_string;
use common_error::ext::{BoxedError, ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use common_meta::rpc::router::RegionRoute;
use common_plugins::GREPTIME_EXEC_READ_COST;
use common_query::request::QueryRequest;
use common_recordbatch::adapter::{RecordBatchMetrics, region_scan_output_bytes};
use common_telemetry::tracing_context::TracingContext;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, MetricsSet, Time,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream, StatisticsArgs,
    apply_expression_roots,
};
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Result, Statistics};
use datafusion_expr::{Expr, FetchType, LogicalPlan};
use datafusion_physical_expr::{EquivalenceProperties, PhysicalSortExpr};
use datatypes::extension::json::is_any_json_extension_type;
use datatypes::series::frame::SeriesFrameDeclaration;
use greptime_proto::v1::region::RegionRequestHeader;
use meter_core::data::ReadItem;
use meter_macros::read_meter;
use partition::expr::PartitionExpr;
use partition::manager::PartitionRuleManagerRef;
use promql::extension_plan::{FusedSeries, RawSeriesSource};
use session::context::{
    FLIGHT_METRICS_HEARTBEAT_INTERVAL, QueryContextRef,
    SUPPORT_FLIGHT_METRICS_BEFORE_BATCH_EXTENSION_KEY,
};
use store_api::metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME;
use store_api::metrics::{
    REGION_QUERY_CPU_TIME, REGION_QUERY_SCANNED_BYTES, region_query_load_label,
};
use store_api::storage::{RegionId, RegionNumber, ScanReadPolicy, TableId};
use table::table_name::TableName;
use tokio::sync::OnceCell;
use tokio::time;
use tokio::time::Instant;
use tracing::{Instrument, Span};

use crate::dist_plan::analyzer::utils::patch_batch_timezone;
use crate::dist_plan::dyn_filter_bridge::{
    CapturedDynFilter, capture_remote_dyn_filters_for_pushdown,
    query_context_with_refreshed_initial_dyn_filter_regs,
    register_dyn_filter_subscribers_for_region, register_remote_dyn_filters,
    resolve_scalar_subquery_dyn_filters,
};
use crate::dist_plan::{
    BroadcastMaterializeError, FilterId, MaterializeExec, MaterializedInput,
    RemoteDynFilterProducerId, RemoteDynFilterRegistryLease, Subscriber,
    remote_plan_preserves_scan_upper_bound,
};
use crate::metrics::{MERGE_SCAN_ERRORS_TOTAL, MERGE_SCAN_POLL_ELAPSED, MERGE_SCAN_REGIONS};
use crate::options::{
    FlowQueryExtensions, remote_dyn_filter_pushdown_enabled_from_extensions, scan_read_policy,
};
use crate::promql::planner::native::requires_whole_series_route;
use crate::query_engine::{DefaultSerializer, QueryEngineState};
use crate::region_query::{RegionQueryHandlerRef, RegionReadLimiter};
use crate::table_progress::RegionTableProgress;

/// Regions that a bulk scan may read at once to pass the tables together. Each one takes
/// memory for the batches it has read ahead.
const MAX_REGIONS_READ_BY_TABLE: usize = 64;

fn query_engine_state_from_task_context(context: &TaskContext) -> Option<Arc<QueryEngineState>> {
    context.session_config().get_extension()
}

pub(crate) fn requires_whole_series_routes(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|node| {
        Ok(matches!(node, LogicalPlan::Extension(extension)
        if extension
            .node
            .as_any()
            .downcast_ref::<FusedSeries>()
            .is_some_and(requires_whole_series_route)))
    })
}

/// Partition layout of a table route captured by a distributed scan.
///
/// The layout compares region numbers and their partition rules, ignoring
/// leader placement and the route version: a leader failover leaves it
/// unchanged, while a repartition that reuses a region number for another
/// partition changes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RouteLayout {
    table_id: TableId,
    physical_table_id: TableId,
    regions: Vec<RegionPartitionLayout>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RegionPartitionLayout {
    region_number: RegionNumber,
    partition_expr: String,
    staging: bool,
}

impl RouteLayout {
    pub(crate) fn new(
        table_id: TableId,
        physical_table_id: TableId,
        routes: &[RegionRoute],
    ) -> Self {
        let mut regions = routes
            .iter()
            .map(|route| RegionPartitionLayout {
                region_number: route.region.id.region_number(),
                partition_expr: normalized_partition_expr(&route.region.partition_expr()),
                staging: route.is_leader_staging(),
            })
            .collect::<Vec<_>>();
        regions.sort_unstable_by(|left, right| {
            (left.region_number, &left.partition_expr, left.staging).cmp(&(
                right.region_number,
                &right.partition_expr,
                right.staging,
            ))
        });
        Self {
            table_id,
            physical_table_id,
            regions,
        }
    }

    pub(crate) fn table_id(&self) -> TableId {
        self.table_id
    }

    pub(crate) fn matches(&self, physical_table_id: TableId, routes: &[RegionRoute]) -> bool {
        let current = Self::new(self.table_id, physical_table_id, routes);
        self.physical_table_id == current.physical_table_id
            && self.regions.len() == current.regions.len()
            && self
                .regions
                .iter()
                .zip(&current.regions)
                .all(|(left, right)| {
                    left.region_number == right.region_number
                        && left.partition_expr == right.partition_expr
                        && left.staging == right.staging
                })
    }
}

fn normalized_partition_expr(expr: &str) -> String {
    if expr.is_empty() {
        return String::new();
    }
    PartitionExpr::from_json_str(expr)
        .ok()
        .flatten()
        .and_then(|expr| expr.as_json_str().ok())
        .unwrap_or_else(|| expr.to_string())
}

pub(crate) fn routes_changed_error(table: &TableName) -> DataFusionError {
    crate::error::RoutesChangedDuringPlanningSnafu {
        table: table.to_string(),
    }
    .build()
    .into()
}

fn is_stale_region_target(error: &impl ErrorExt) -> bool {
    error.retry_hint() == RetryHint::RetryAfterRouteRefresh
        && matches!(
            error.status_code(),
            StatusCode::RegionNotReady | StatusCode::RegionNotFound
        )
}

async fn refresh_region_route(
    manager: &PartitionRuleManagerRef,
    layout: &RouteLayout,
    table: &TableName,
) -> Result<()> {
    manager
        .invalidate_physical_route(layout.physical_table_id)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    verify_route_layout(manager, layout, table).await
}

async fn verify_route_layout(
    partition_rule_manager: &PartitionRuleManagerRef,
    layout: &RouteLayout,
    table: &TableName,
) -> Result<()> {
    match partition_rule_manager
        .find_physical_table_route_with_id(layout.table_id())
        .await
    {
        Ok((physical_table_id, route))
            if layout.matches(physical_table_id, &route.region_routes) =>
        {
            Ok(())
        }
        Ok((physical_table_id, route)) => {
            common_telemetry::debug!(
                table = %table,
                expected_physical_table_id = layout.physical_table_id,
                actual_physical_table_id = physical_table_id,
                expected_regions = ?layout.regions,
                actual_regions = ?route.region_routes.iter().map(|route| route.region.id).collect::<Vec<_>>(),
                "MergeScan route layout changed after physical planning"
            );
            Err(routes_changed_error(table))
        }
        Err(error) => {
            common_telemetry::debug!(
                table = %table,
                error = %error,
                "Failed to reload the MergeScan route layout"
            );
            Err(routes_changed_error(table))
        }
    }
}

/// Returns a deterministic upper bound on rows emitted by the remote plan for
/// one region.
///
/// Only explicit caps and row-non-increasing wrappers are followed. Nodes that
/// may multiply rows fail open, so the result remains a sound upper bound.
fn remote_plan_row_bound(plan: &LogicalPlan) -> Option<usize> {
    match plan {
        LogicalPlan::Limit(limit) => {
            let input_bound = remote_plan_row_bound(&limit.input);
            match limit.get_fetch_type() {
                Ok(FetchType::Literal(Some(fetch))) => {
                    Some(input_bound.map_or(fetch, |bound| bound.min(fetch)))
                }
                _ => input_bound,
            }
        }
        LogicalPlan::Sort(sort) => {
            let input_bound = remote_plan_row_bound(&sort.input);
            sort.fetch
                .map(|fetch| input_bound.map_or(fetch, |bound| bound.min(fetch)))
                .or(input_bound)
        }
        LogicalPlan::Projection(projection) => remote_plan_row_bound(&projection.input),
        LogicalPlan::Filter(filter) => remote_plan_row_bound(&filter.input),
        LogicalPlan::SubqueryAlias(alias) => remote_plan_row_bound(&alias.input),
        LogicalPlan::Window(window) => remote_plan_row_bound(&window.input),
        LogicalPlan::Repartition(repartition) => remote_plan_row_bound(&repartition.input),
        LogicalPlan::Distinct(distinct) => remote_plan_row_bound(distinct.input()),
        LogicalPlan::Aggregate(aggregate) => {
            if aggregate
                .group_expr
                .iter()
                .any(|expr| matches!(expr, Expr::GroupingSet(_)))
            {
                None
            } else if aggregate.group_expr.is_empty() {
                Some(1)
            } else {
                remote_plan_row_bound(&aggregate.input)
            }
        }
        _ => None,
    }
}

fn pushdown_phase_slot(phase: FilterPushdownPhase) -> usize {
    match phase {
        FilterPushdownPhase::Pre => 0,
        FilterPushdownPhase::Post => 1,
    }
}

/// Producer-local ordinals must be unique across phases because they are part of the
/// remote filter id; pre-phase filters use the upper half of the `u32` ordinal space.
fn first_producer_local_ordinal(phase: FilterPushdownPhase) -> usize {
    match phase {
        FilterPushdownPhase::Pre => 1 << 31,
        FilterPushdownPhase::Post => 0,
    }
}

fn remote_dyn_filter_enabled(query_ctx: &QueryContextRef) -> Result<bool> {
    remote_dyn_filter_pushdown_enabled_from_extensions(&query_ctx.extensions())
        .map_err(|err| DataFusionError::External(Box::new(err)))
}

fn remote_schema_mismatch(message: impl Into<String>) -> DataFusionError {
    DataFusionError::ArrowError(Box::new(ArrowError::SchemaError(message.into())), None)
}

fn record_merge_scan_schema_error() {
    MERGE_SCAN_ERRORS_TOTAL.inc();

    #[cfg(test)]
    TEST_MERGE_SCAN_SCHEMA_ERRORS.with(|count| count.set(count.get() + 1));
}

#[cfg(test)]
thread_local! {
    // Prometheus counters are process-global and tests run concurrently. This
    // companion counter is incremented at the exact production increment site
    // and is scoped to the polling test thread, making delta assertions stable.
    static TEST_MERGE_SCAN_SCHEMA_ERRORS: Cell<u64> = const { Cell::new(0) };
}

#[cfg(test)]
fn merge_scan_schema_error_count_for_test() -> u64 {
    TEST_MERGE_SCAN_SCHEMA_ERRORS.with(Cell::get)
}

/// Returns true when the field is a JSON column, identified either by its
/// Arrow extension type (`greptime.json` / `greptime.json2`) or by its
/// `greptime:type=Json` marker.
fn is_json_field(field: &Field) -> bool {
    is_any_json_extension_type(field)
        || field
            .metadata()
            .get(datatypes::schema::TYPE_KEY)
            .map(String::as_ref)
            == Some("Json")
}

/// Returns true when the remote field's nullability fits the expected field.
///
/// The remote physical optimizer may narrow a nullable column to non-nullable,
/// as DataFusion's own schema invariant permits: `AggregateStatistics`
/// replaces an aggregate over an empty region with a non-null literal. Batches
/// are rebuilt with the expected schema, so the narrowing does not leak.
/// Widening is rejected. Nested field nullability is part of the data type and
/// still has to match exactly.
fn nullability_compatible(expected_field: &Field, actual_field: &Field) -> bool {
    expected_field.is_nullable() || !actual_field.is_nullable()
}

/// Returns true when two fields describe the same column semantics: same
/// name, same data type, and compatible nullability.
///
/// Arrow `Field` metadata is auxiliary information (indexing, encoding,
/// compression hints, ...) and does not participate in the comparison. This
/// applies to every field, JSON columns included: JSON identity keys
/// (`greptime:type`, `ARROW:extension:metadata`) are never compared here.
/// The wire/decoded physical-type difference of JSON columns is exempted
/// separately by [`json_fields_compatible`].
fn fields_semantically_equal(expected_field: &Field, actual_field: &Field) -> bool {
    expected_field.name() == actual_field.name()
        && expected_field.data_type() == actual_field.data_type()
        && nullability_compatible(expected_field, actual_field)
}

/// Returns true when two fields are semantically equivalent JSON columns.
///
/// A JSON column is carried on the wire in its binary-encoded form (e.g.
/// `Binary` + `ARROW:extension:name=greptime.json` / `greptime:type=Json`) and,
/// after decoding on the remote side, in a concretized structured form (e.g.
/// `Struct(...)` / `List(...)` carrying the same extension metadata). Both forms
/// describe the same column, so the raw arrow data type must not be compared
/// directly. The JSON extension identity (`greptime:type`) and the JSON2
/// settings (`ARROW:extension:metadata`, e.g. type hints) are the semantic
/// parts of the field and must match.
fn json_fields_compatible(expected_field: &Field, actual_field: &Field) -> bool {
    is_json_field(expected_field)
        && is_json_field(actual_field)
        && expected_field.name() == actual_field.name()
        && nullability_compatible(expected_field, actual_field)
        // Both must carry the same JSON marker.
        && expected_field.metadata().get(datatypes::schema::TYPE_KEY)
            == actual_field.metadata().get(datatypes::schema::TYPE_KEY)
        // JSON2 settings (type hints etc.) must match.
        && expected_field
            .metadata()
            .get(arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY)
            == actual_field
                .metadata()
                .get(arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY)
}

/// Validates the remote schema before positional column handling.
///
/// Two invariants apply, and the series-frame one is decided first:
///
/// * A schema carrying any `greptime.series.*` top-level marker on either side
///   is a series frame and is checked for exact identity: every reserved
///   top-level `greptime.series.*` marker must match in both directions and
///   every field must be equal, nested field metadata included. This compares
///   identity, not frame validity.
/// * Every other schema is an ordinary SQL schema and takes the lenient
///   comparison below. Field metadata (indexing/encoding/compression hints) is
///   non-semantic at this boundary and is ignored: two fields are equal when
///   their name and data type match and their nullability is compatible (see
///   [`fields_semantically_equal`]). A timestamp timezone difference is the only
///   intentional exception, accepted when the fields share the same timestamp
///   unit, distinct timezones, equal name, and compatible nullability.
///   Top-level Arrow schema metadata is non-semantic at this boundary as well.
///   JSON columns are compared semantically (see [`json_fields_compatible`])
///   because their wire and decoded representations use different physical
///   arrow types.
fn validate_remote_schema(
    expected: &ArrowSchema,
    actual: &ArrowSchema,
    source: &str,
) -> Result<()> {
    let has_series_frame_metadata = expected
        .metadata()
        .keys()
        .chain(actual.metadata().keys())
        .any(|key| key.starts_with("greptime.series."));
    if has_series_frame_metadata {
        let reserved_metadata_matches = expected
            .metadata()
            .iter()
            .filter(|(key, _)| key.starts_with("greptime.series."))
            .all(|(key, value)| actual.metadata().get(key) == Some(value))
            && actual
                .metadata()
                .iter()
                .filter(|(key, _)| key.starts_with("greptime.series."))
                .all(|(key, value)| expected.metadata().get(key) == Some(value));
        if !reserved_metadata_matches || expected.fields() != actual.fields() {
            return Err(remote_schema_mismatch(format!(
                "MergeScan {source} series frame schema mismatch"
            )));
        }
        return Ok(());
    }

    if expected.fields().len() != actual.fields().len() {
        return Err(remote_schema_mismatch(format!(
            "MergeScan {source} schema field count mismatch: expected {}, actual {}",
            expected.fields().len(),
            actual.fields().len()
        )));
    }

    for (index, (expected_field, actual_field)) in expected
        .fields()
        .iter()
        .zip(actual.fields().iter())
        .enumerate()
    {
        // Field metadata does not participate in the semantic comparison.
        if fields_semantically_equal(expected_field, actual_field) {
            continue;
        }

        // JSON columns are equivalent in their binary wire form and their
        // decoded structured form; compare them semantically instead of
        // comparing the raw arrow data type.
        if json_fields_compatible(expected_field, actual_field) {
            continue;
        }

        // Intentionally mirrors Arrow Field equality properties, except timezone.
        let timezone_only_difference = matches!(
            (expected_field.data_type(), actual_field.data_type()),
            (
                ArrowDataType::Timestamp(expected_unit, expected_timezone),
                ArrowDataType::Timestamp(actual_unit, actual_timezone),
            ) if expected_unit == actual_unit
                && expected_timezone != actual_timezone
                && expected_field.name() == actual_field.name()
                && nullability_compatible(expected_field, actual_field)
        );
        if !timezone_only_difference {
            return Err(remote_schema_mismatch(format!(
                "MergeScan {source} schema field mismatch at position {index}: expected {:?}, actual {:?}",
                expected_field, actual_field
            )));
        }
    }

    Ok(())
}

fn acquire_remote_dyn_filter_registry_lease(
    context: &TaskContext,
    query_ctx: &QueryContextRef,
    captured_dyn_filters: &[CapturedDynFilter],
) -> Option<RemoteDynFilterRegistryLease> {
    if captured_dyn_filters.is_empty() {
        return None;
    }

    let query_id = query_ctx.remote_query_id_value()?;
    let query_engine_state = query_engine_state_from_task_context(context)?;
    Some(
        query_engine_state
            .dyn_filter_registry_manager()
            .acquire_lease(query_id),
    )
}

fn register_remote_dyn_filters_for_region(
    remote_dyn_filter_registry_lease: Option<&RemoteDynFilterRegistryLease>,
    captured_dyn_filters: &[CapturedDynFilter],
) {
    if let Some(remote_dyn_filter_registry_lease) = remote_dyn_filter_registry_lease {
        register_remote_dyn_filters(
            remote_dyn_filter_registry_lease.registry(),
            captured_dyn_filters,
        );
    }
}

struct SubscriberRollbackGuard<'a> {
    registry: &'a crate::dist_plan::QueryDynFilterRegistry,
    added: Vec<(FilterId, Subscriber)>,
}

impl<'a> SubscriberRollbackGuard<'a> {
    fn new(
        registry: &'a crate::dist_plan::QueryDynFilterRegistry,
        added: Vec<(FilterId, Subscriber)>,
    ) -> Self {
        Self { registry, added }
    }

    fn accept(mut self) -> Vec<(FilterId, Subscriber)> {
        std::mem::take(&mut self.added)
    }
}

impl Drop for SubscriberRollbackGuard<'_> {
    fn drop(&mut self) {
        for (filter_id, subscriber) in &self.added {
            self.registry.remove_subscriber(filter_id, subscriber);
        }
    }
}

/// Upper bound on the encoded payload of one broadcast build side.
///
/// A region request carries the whole encoded remote join in one gRPC message, and the default
/// transport limit is 512 MiB (`common_grpc::channel_manager::DEFAULT_MAX_GRPC_SEND_MESSAGE_SIZE`).
/// The build side is bounded by its on-disk size while the plan is built, which uncompressed IPC
/// can expand beyond that limit, so the size of the payload is checked before it is shipped.
///
/// The bound is that default constant rather than the configured `[datanode] client` limit: this
/// stage is planned here from a `SessionState`, the query context and the [`RegionQueryHandler`],
/// none of which carries the datanode client options, and the frontend builds its datanode
/// channels from `NodeClients::default()`. A deployment that raises the configured limit therefore
/// keeps this planning bound; one that lowers it fails at the transport instead.
///
/// [`RegionQueryHandler`]: crate::region_query::RegionQueryHandler
pub(crate) const MAX_BROADCAST_PAYLOAD_BYTES: usize = 512 * 1024 * 1024;

/// Rejects an encoded remote plan that no region request can carry.
///
/// The rejection is a [`BroadcastMaterializeError`]: only the broadcast stage ships such a payload,
/// and a payload above the transport limit is a reason to run the query without the materialized
/// build side instead of failing it.
fn ensure_broadcast_payload_fits(
    payload: usize,
) -> std::result::Result<(), BroadcastMaterializeError> {
    if payload <= MAX_BROADCAST_PAYLOAD_BYTES {
        return Ok(());
    }

    Err(BroadcastMaterializeError::PayloadTooLarge {
        payload,
        limit: MAX_BROADCAST_PAYLOAD_BYTES,
    })
}

/// The broadcast variant additionally owns the [`MaterializeExec`] that evaluates the build
/// side on the frontend, and the shared payload of the bound remote join. Both are computed
/// once and reused by every output partition.
#[derive(Clone)]
pub(crate) struct MergeScanBroadcast {
    /// Evaluates the build side once; the batches become the data slot of the remote join.
    materialize: Arc<MaterializeExec>,
    /// The same stage as a plan node, so it can be exposed through `children()`.
    materialize_plan: Arc<dyn ExecutionPlan>,
    /// The terminal outcome of encoding the remote join with the data slot bound, shared by
    /// every region request.
    ///
    /// The `Err` is cached too, so a payload no region request can carry fails once for the
    /// whole stage instead of being re-encoded by every partition that waits on the cell.
    prepared: Arc<OnceCell<std::result::Result<Bytes, Arc<DataFusionError>>>>,
}

impl MergeScanBroadcast {
    pub(crate) fn new(materialize: Arc<MaterializeExec>) -> Self {
        Self::with_prepared(materialize, Arc::new(OnceCell::new()))
    }

    fn with_prepared(
        materialize: Arc<MaterializeExec>,
        prepared: Arc<OnceCell<std::result::Result<Bytes, Arc<DataFusionError>>>>,
    ) -> Self {
        let materialize_plan: Arc<dyn ExecutionPlan> = materialize.clone();
        Self {
            materialize,
            materialize_plan,
            prepared,
        }
    }
}

impl std::fmt::Debug for MergeScanBroadcast {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergeScanBroadcast")
            .field("materialize", &self.materialize)
            .field("prepared", &self.prepared)
            .finish()
    }
}

#[derive(Clone)]
pub struct MergeScanExec {
    table: TableName,
    regions: Vec<RegionId>,
    plan: LogicalPlan,
    arrow_schema: ArrowSchemaRef,
    remote_schema: ArrowSchemaRef,
    region_query_handler: RegionQueryHandlerRef,
    metric: ExecutionPlanMetricsSet,
    scan_metric: MergeScanMetric,
    properties: Arc<PlanProperties>,
    /// Metrics from sub stages
    sub_stage_metrics: Arc<Mutex<HashMap<RegionId, Arc<RecordBatchMetrics>>>>,
    /// Metrics for each partition
    partition_metrics: Arc<Mutex<ScanProgress>>,
    query_ctx: QueryContextRef,
    /// Optional because RDF must fail open: missing ids skip RDF but keep normal query execution.
    remote_dyn_filter_producer_id: Option<RemoteDynFilterProducerId>,
    /// Filters captured by each filter pushdown phase, indexed by [`pushdown_phase_slot`].
    /// The pre-optimization phase carries `FilterExec` predicates (e.g. scalar subquery
    /// filters) and the post-optimization phase carries dynamic filters from joins and TopK.
    captured_remote_dyn_filters: Arc<Mutex<[Vec<CapturedDynFilter>; 2]>>,
    target_partition: usize,
    enable_per_region_metrics: bool,
    /// Row bound and scan cost for this occurrence, separate from DataFusion statistics.
    resolved_scan_bounds: Option<store_api::region_engine::RegionScanBounds>,
    /// The local build side when this stage is a materialized broadcast join.
    broadcast: Option<MergeScanBroadcast>,
    /// The route layout this stage selected its regions from.
    route_layout: Option<RouteLayout>,
    /// Which tables each region has passed, if the stage reads a physical metric table in
    /// table order.
    table_progress: Option<Arc<RegionTableProgress>>,
}

impl std::fmt::Debug for MergeScanExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergeScanExec")
            .field("table", &self.table)
            .field("regions", &self.regions)
            .field("plan", &self.plan)
            .field("broadcast", &self.broadcast)
            .finish()
    }
}

impl MergeScanExec {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        session_state: &SessionState,
        table: TableName,
        regions: Vec<RegionId>,
        plan: LogicalPlan,
        arrow_schema: &ArrowSchema,
        region_query_handler: RegionQueryHandlerRef,
        query_ctx: QueryContextRef,
        target_partition: usize,
        remote_dyn_filter_producer_id: Option<RemoteDynFilterProducerId>,
        enable_per_region_metrics: bool,
    ) -> Result<Self> {
        let remote_schema = Arc::new(arrow_schema.clone());
        let arrow_schema = Arc::new(arrow_schema.clone());
        // A bulk scan of a physical metric table reads all regions at once, so that they
        // pass each table together.
        let reads_by_table = scan_read_policy(&query_ctx) == ScanReadPolicy::BulkOnce
            && regions.len() <= MAX_REGIONS_READ_BY_TABLE
            && arrow_schema
                .column_with_name(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                .is_some();
        let target_partition = if reads_by_table {
            target_partition.max(regions.len())
        } else {
            target_partition
        };
        let output_partition_count = Self::output_partition_count(regions.len(), target_partition);
        let table_progress = reads_by_table.then(|| {
            Arc::new(RegionTableProgress::new(
                regions.len(),
                output_partition_count,
            ))
        });

        // States the output ordering of the plan.
        //
        // When the input plan is a sort, we can use the sort ordering as the output ordering
        // if the target partition is greater than the number of regions, which means we won't
        // break the ordering on merging (of MergeScan).
        //
        // Otherwise, we need to use the default ordering.
        let eq_properties = if let LogicalPlan::Sort(sort) = &plan
            && output_partition_count >= regions.len()
        {
            let lex_ordering = sort
                .expr
                .iter()
                .map(|sort_expr| {
                    let physical_expr = session_state
                        .create_physical_expr(sort_expr.expr.clone(), plan.schema())?;
                    Ok(PhysicalSortExpr::new(
                        physical_expr,
                        SortOptions {
                            descending: !sort_expr.asc,
                            nulls_first: sort_expr.nulls_first,
                        },
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            EquivalenceProperties::new_with_orderings(arrow_schema.clone(), vec![lex_ordering])
        } else {
            EquivalenceProperties::new(arrow_schema.clone())
        };

        // Region stripes are positional, not hash buckets; do not advertise a hash distribution.
        let partitioning = Partitioning::UnknownPartitioning(output_partition_count);

        let properties = Arc::new(PlanProperties::new(
            eq_properties,
            partitioning,
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let metric = ExecutionPlanMetricsSet::new();
        let scan_metric = MergeScanMetric::new(&metric);
        Ok(Self {
            table,
            regions,
            plan,
            arrow_schema,
            remote_schema,
            region_query_handler,
            metric,
            scan_metric,
            sub_stage_metrics: Arc::default(),
            partition_metrics: Arc::default(),
            properties,
            query_ctx,
            remote_dyn_filter_producer_id,
            captured_remote_dyn_filters: Arc::default(),
            target_partition,
            enable_per_region_metrics,
            resolved_scan_bounds: None,
            broadcast: None,
            route_layout: None,
            table_progress,
        })
    }

    /// Attaches planning-time row bound and scan cost resolved for this occurrence.
    pub fn with_resolved_scan_bounds(
        mut self,
        bounds: Option<store_api::region_engine::RegionScanBounds>,
    ) -> Self {
        self.resolved_scan_bounds = bounds;
        self
    }

    /// Returns the planning-time row bound and scan cost resolved for this occurrence.
    pub fn resolved_scan_bounds(&self) -> Option<store_api::region_engine::RegionScanBounds> {
        self.resolved_scan_bounds
    }

    /// Declares that this stage ships a materialized build side to its regions.
    ///
    /// The stage keeps owning the local [`MaterializeExec`], so it waits for the build side
    /// and encodes the bound remote join instead of planning anything new.
    pub(crate) fn with_broadcast(mut self, broadcast: MergeScanBroadcast) -> Self {
        self.broadcast = Some(broadcast);
        self
    }

    /// Locks the stage to the route layout its regions were selected from.
    ///
    /// Execution reloads the route and fails with `RequestOutdated` if the
    /// layout changed, even when the old region ids are still present.
    pub(crate) fn with_route_layout(mut self, layout: RouteLayout) -> Self {
        self.route_layout = Some(layout);
        self
    }

    pub(crate) fn route_layout(&self) -> Option<&RouteLayout> {
        self.route_layout.as_ref()
    }

    /// Redeclares only a direct raw source when its selected regions may split a key.
    ///
    /// Refuses a region plan that needs whole-series routes when they may split a series: the
    /// native planner takes its route proof at logical planning, and nothing above the regions
    /// can regroup a series split since.
    pub(crate) fn with_raw_series_disjoint(mut self, disjoint: bool) -> Result<Self> {
        if !disjoint && requires_whole_series_routes(&self.plan)? {
            return Err(routes_changed_error(&self.table));
        }
        if !disjoint
            && matches!(&self.plan, LogicalPlan::Extension(extension)
            if extension.node.as_any().is::<RawSeriesSource>())
        {
            SeriesFrameDeclaration::parse(self.remote_schema.as_ref())
                .map_err(|error| DataFusionError::Plan(error.to_string()))?;
            let mut metadata = self.arrow_schema.metadata().clone();
            metadata.insert("greptime.series.ordering".into(), "interleaved".into());
            self.arrow_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
                self.arrow_schema.fields().clone(),
                metadata,
            ));
            let equivalence = self
                .properties
                .equivalence_properties()
                .clone()
                .with_new_schema(self.arrow_schema.clone())?;
            self.properties = Arc::new(
                self.properties
                    .as_ref()
                    .clone()
                    .with_eq_properties(equivalence),
            );
        }
        Ok(self)
    }

    /// Returns which tables each region has passed, if the stage reads in table order.
    pub(crate) fn table_progress(&self) -> Option<Arc<RegionTableProgress>> {
        self.table_progress.clone()
    }

    /// Conservative row-count upper bound for all selected regions.
    ///
    /// This is not an expected cardinality: DataFusion receives it as an
    /// inexact estimate only because `Statistics` has no upper-bound precision.
    fn estimated_num_rows(&self) -> Precision<usize> {
        if self.regions.is_empty() {
            return Precision::Inexact(0);
        }

        let Some(rows_per_region) = remote_plan_row_bound(&self.plan) else {
            return Precision::Absent;
        };
        rows_per_region
            .checked_mul(self.regions.len())
            .map_or(Precision::Absent, Precision::Inexact)
    }

    /// Bounds the size of this join input for ordering only. A newer read view
    /// can see more rows, so this must never affect DataFusion's CollectLeft
    /// decision or the selectivity applied by a parent filter.
    pub(crate) fn join_row_bound(&self) -> Option<usize> {
        let rows = usize::try_from(self.resolved_scan_bounds?.max_rows).ok()?;
        if self.broadcast.is_some() || !remote_plan_preserves_scan_upper_bound(&self.plan) {
            return None;
        }
        Some(
            self.estimated_num_rows()
                .get_value()
                .map_or(rows, |cap| rows.min(*cap)),
        )
    }

    /// Number of partitions populated by the region striping in [`Self::to_stream`].
    fn output_partition_count(num_regions: usize, target_partition: usize) -> usize {
        num_regions.max(1).min(target_partition.max(1))
    }

    /// Encodes the remote join once per stage; every region request reuses the bytes.
    pub(crate) fn encode_plan(plan: &LogicalPlan) -> Result<Bytes> {
        DefaultSerializer::encoder()
            .encode(plan)
            .map_err(|error| DataFusionError::External(Box::new(error)))
    }

    pub fn to_stream(
        &self,
        context: Arc<TaskContext>,
        partition: usize,
    ) -> Result<SendableRecordBatchStream> {
        // prepare states to move
        let regions = self.regions.clone();
        let region_query_handler = self.region_query_handler.clone();
        let metric = self.scan_metric.clone();
        let arrow_schema = self.arrow_schema.clone();
        let remote_schema = self.remote_schema.clone();
        let query_ctx = self.query_ctx.clone();
        let sub_stage_metrics_moved = self.sub_stage_metrics.clone();
        let partition_metrics_moved = self.partition_metrics.clone();
        let plan = self.plan.clone();
        let broadcast = self.broadcast.clone();
        let table = self.table.clone();
        let route_layout = self.route_layout.clone();
        let table_progress = self.table_progress.clone();
        let engine_state = query_engine_state_from_task_context(context.as_ref());
        let target_partition =
            Self::output_partition_count(self.regions.len(), self.target_partition);
        let remote_dyn_filter_enabled = remote_dyn_filter_enabled(&self.query_ctx)?;
        let captured_remote_dyn_filters = if remote_dyn_filter_enabled {
            self.captured_remote_dyn_filters()
        } else {
            Vec::new()
        };
        resolve_scalar_subquery_dyn_filters(&captured_remote_dyn_filters);
        let dbname = context.task_id().unwrap_or_default();
        let tracing_context = TracingContext::from_json(context.session_id().as_str());
        let current_channel = self.query_ctx.channel();
        let read_preference = self.query_ctx.read_preference();
        let explain_verbose = self.query_ctx.explain_verbose();
        let is_explain_analyze = self.query_ctx.is_explain_analyze();
        let live_analyze_metrics = explain_verbose && self.query_ctx.live_analyze_metrics_enabled();
        let remote_dyn_filter_registry_lease = acquire_remote_dyn_filter_registry_lease(
            context.as_ref(),
            &query_ctx,
            &captured_remote_dyn_filters,
        );
        // The query's own bound on region reads in flight; see [`RegionReadLimiter`].
        let region_read_limiter = context
            .session_config()
            .get_extension::<RegionReadLimiter>();

        let stream = Box::pin(stream!({
            let remote_dyn_filter_registry_lease = remote_dyn_filter_registry_lease;
            // only report metrics once for each MergeScan
            if partition == 0 {
                MERGE_SCAN_REGIONS.observe(regions.len() as f64);
            }

            let route = engine_state
                .as_ref()
                .and_then(|state| state.partition_rule_manager())
                .zip(route_layout.as_ref());
            if let Some((manager, layout)) = route {
                verify_route_layout(manager, layout, &table).await?;
            }

            let mut timer = PartitionTimer::new(metric.clone());

            // A broadcast stage waits for the local build side and encodes the remote join
            // with the data slot bound. Both are shared by every partition, and this runs
            // before any region-read permit is taken: a rejected build side must not hold
            // the query's read slots or send a probe request. Binding replaces the data
            // slot payload only, so the plan shape stays the one that was analyzed.
            //
            // Probe-region pruning can leave the stage without a region. The template keeps the
            // probe side, and its build side is the data slot: an inner join joins no row
            // whatever the build side holds, and an outer join preserves the probe side, so an
            // empty probe side yields no row either way. Evaluating and encoding the build side
            // would then be work no region can use, and could surface an error the empty result
            // never raises. The stage keeps its single empty partition (see
            // `output_partition_count`), so ending here is the empty result, not a truncated
            // one.
            let (plan, prepared_plan) = match &broadcast {
                Some(_) if regions.is_empty() => return,
                Some(broadcast) => {
                    let batches = broadcast.materialize.materialize(context.clone()).await?;
                    let bound_plan = MaterializedInput::bind_batches(plan, batches)?;
                    let encode_input = bound_plan.clone();
                    let prepared = broadcast
                        .prepared
                        .get_or_init(move || async move {
                            let payload = Self::encode_plan(&encode_input).map_err(|error| {
                                Arc::new(DataFusionError::External(Box::new(
                                    BroadcastMaterializeError::Encode {
                                        message: error.to_string(),
                                    },
                                )))
                            })?;
                            ensure_broadcast_payload_fits(payload.len()).map_err(|error| {
                                Arc::new(DataFusionError::External(Box::new(error)))
                            })?;
                            Ok::<Bytes, Arc<DataFusionError>>(payload)
                        })
                        .await
                        .clone()
                        .map_err(|error| DataFusionError::from(&error))?;
                    (bound_plan, Some(prepared))
                }
                None => (plan, None),
            };

            let mut pending_regions = regions
                .iter()
                .copied()
                .enumerate()
                .skip(partition)
                .step_by(target_partition)
                .peekable();
            let leader_read = read_preference == session::ReadPreference::Leader;
            let mut retrying = false;
            // Keep the current region pending until EOF. A new attempt must rebind
            // all remote filters to the newly selected peer and reacquire its permit.
            'regions: while let Some(&(region_index, region_id)) = pending_regions.peek() {
                if retrying
                    && leader_read
                    && let Some((manager, layout)) = route
                {
                    refresh_region_route(manager, layout, &table).await?;
                }
                let mut can_retry = !retrying && route.is_some();
                let region_span = tracing_context.attach(tracing::info_span!(
                    parent: &Span::current(),
                    "merge_scan_region",
                    region_id = %region_id,
                    partition = partition
                ));
                let region_start = Instant::now();
                register_remote_dyn_filters_for_region(
                    remote_dyn_filter_registry_lease.as_ref(),
                    &captured_remote_dyn_filters,
                );
                let select_target_start = Instant::now();
                let target = region_query_handler
                    .select_target(read_preference, region_id)
                    .instrument(region_span.clone())
                    .await
                    .map_err(|e| {
                        MERGE_SCAN_ERRORS_TOTAL.inc();
                        DataFusionError::External(Box::new(e))
                    })?;
                let select_target_cost = select_target_start.elapsed();
                let mut subscriber_rollback =
                    remote_dyn_filter_registry_lease.as_ref().map(|lease| {
                        SubscriberRollbackGuard::new(
                            lease.registry(),
                            register_dyn_filter_subscribers_for_region(
                                lease.registry(),
                                region_id,
                                target.clone(),
                                &captured_remote_dyn_filters,
                            ),
                        )
                    });
                let mut region_query_ctx = query_context_with_refreshed_initial_dyn_filter_regs(
                    &query_ctx,
                    region_id,
                    &captured_remote_dyn_filters,
                );
                if live_analyze_metrics || is_explain_analyze {
                    let remote_query_id = region_query_ctx.remote_query_id().map(str::to_string);
                    if let Some(remote_query_id) = remote_query_id {
                        region_query_ctx.set_extension(
                            SUPPORT_FLIGHT_METRICS_BEFORE_BATCH_EXTENSION_KEY,
                            remote_query_id,
                        );
                    }
                }
                let request = QueryRequest {
                    header: Some(RegionRequestHeader {
                        tracing_context: tracing_context.to_w3c(),
                        dbname: dbname.clone(),
                        query_context: Some((&region_query_ctx).into()),
                    }),
                    region_id,
                    plan: plan.clone(),
                    // In-process routes inject sources into the logical form, remote routes
                    // ship the bytes encoded once for this stage.
                    prepared_plan: prepared_plan.clone(),
                };
                if explain_verbose {
                    common_telemetry::info!(
                        "Merge scan one region, partition: {}, region_id: {}",
                        partition,
                        region_id
                    );
                }

                // Hold the permit until this region's body is drained or dropped: the bound
                // counts reads in flight, whichever scan or partition started them.
                let _region_read_permit = match region_read_limiter.as_ref() {
                    Some(limiter) => Some(limiter.acquire().await),
                    None => None,
                };
                let do_get_start = Instant::now();
                let do_get_result = region_query_handler
                    .do_get(&target, request)
                    .instrument(region_span.clone())
                    .await;
                if let Err(error) = &do_get_result {
                    drop(subscriber_rollback.take());
                    // Follower discovery already applies its own retry policy.
                    if can_retry && leader_read && is_stale_region_target(error) {
                        retrying = true;
                        continue 'regions;
                    }
                }
                let broadcast_stage = broadcast.is_some();
                let mut stream = do_get_result.map_err(|e| {
                    MERGE_SCAN_ERRORS_TOTAL.inc();
                    let source = BoxedError::new(e);
                    // Only a broadcast stage can be replaced by the plan without it, and the
                    // region fails here before it produced a batch, so nothing of the stage
                    // reached the client: a datanode that cannot decode the payload of the build
                    // side (a rolling upgrade) fails at this point, and every probe region decodes
                    // a full copy.
                    //
                    // The status code says whether the payload is what the region could not take,
                    // and `Unexpected` is the only one it reports for that here: decoding a plan
                    // fails that way both for a node the datanode does not know and for payload
                    // bytes that fail Arrow IPC decoding. Every other code belongs to the region
                    // itself - busy, not ready, or short of memory while the stream is polled -
                    // and replaying the whole query would add load without removing the cause.
                    if broadcast_stage && source.status_code() == StatusCode::Unexpected {
                        return DataFusionError::External(Box::new(
                            BroadcastMaterializeError::RemoteRegion { source },
                        ));
                    }
                    DataFusionError::External(Box::new(source))
                })?;

                // Only retire registrations added by this attempt. A duplicate
                // may still be serving another stream on the same peer.
                let mut accepted = subscriber_rollback.map(SubscriberRollbackGuard::accept);
                let mut advertised_schema = stream.schema().arrow_schema().clone();
                validate_remote_schema(
                    remote_schema.as_ref(),
                    advertised_schema.as_ref(),
                    "advertised remote stream",
                )
                .inspect_err(|_| record_merge_scan_schema_error())?;
                let do_get_cost = select_target_cost + do_get_start.elapsed();

                if let Some(remote_dyn_filter_registry_lease) =
                    remote_dyn_filter_registry_lease.as_ref()
                {
                    remote_dyn_filter_registry_lease
                        .ensure_fanout_task(region_query_handler.clone());
                }

                timer.mark_ready();
                if explain_verbose {
                    partition_metrics_moved.lock().unwrap().open_region(
                        partition,
                        region_id,
                        do_get_cost,
                        &timer,
                    );
                }

                let mut poll_duration = Duration::ZERO;
                let mut poll_timer = Instant::now();
                let terminal_metrics = loop {
                    // A Flight poll can consume Metrics and then return Pending while
                    // waiting for data. Preserve that snapshot before cancellation
                    // without looking ahead or publishing it to accounting.
                    let next = std::future::poll_fn(|cx| {
                        let result = stream.as_mut().poll_next(cx);
                        if explain_verbose
                            && result.is_pending()
                            && let Some(metrics) = stream.metrics()
                        {
                            partition_metrics_moved.lock().unwrap().observe(
                                partition,
                                None,
                                Some(Arc::new(metrics)),
                                &timer,
                            );
                        }
                        result
                    })
                    .instrument(region_span.clone());
                    let batch = if live_analyze_metrics {
                        match time::timeout(FLIGHT_METRICS_HEARTBEAT_INTERVAL, next).await {
                            Ok(batch) => batch,
                            Err(_) => {
                                if let Some(metrics) = stream.metrics() {
                                    let metrics = Arc::new(metrics);
                                    sub_stage_metrics_moved
                                        .lock()
                                        .unwrap()
                                        .insert(region_id, metrics.clone());
                                    partition_metrics_moved.lock().unwrap().observe(
                                        partition,
                                        None,
                                        Some(metrics),
                                        &timer,
                                    );
                                }
                                continue;
                            }
                        }
                    } else {
                        next.await
                    };
                    let Some(batch) = batch else {
                        if let Some(progress) = &table_progress {
                            progress.advance(region_index, u32::MAX);
                        }
                        // The remote Flight stream publishes its terminal metrics
                        // immediately after EOF. Capture them before leaving the
                        // loop so the final verbose snapshot is not lost.
                        let terminal = stream.metrics().map(Arc::new);
                        if let Some(metrics) = &terminal {
                            let load = region_scan_load(metrics);
                            let (c, s) = parse_catalog_and_schema_from_db_string(&dbname);
                            let value = read_meter!(c, s, load, current_channel as u8);
                            metric.record_greptime_exec_cost(value as usize);
                            sub_stage_metrics_moved
                                .lock()
                                .unwrap()
                                .insert(region_id, metrics.clone());
                        }
                        break terminal;
                    };
                    let poll_elapsed = poll_timer.elapsed();
                    poll_duration += poll_elapsed;

                    if let Err(error) = &batch
                        && can_retry
                        && ((leader_read && is_stale_region_target(error))
                            || (!leader_read
                                && region_query_handler
                                    .should_retry_stream(read_preference, error)))
                    {
                        if let (Some(lease), Some(added)) =
                            (&remote_dyn_filter_registry_lease, accepted)
                        {
                            for (filter_id, subscriber) in added {
                                lease.registry().retire_subscriber(&filter_id, &subscriber);
                            }
                        }
                        retrying = true;
                        continue 'regions;
                    }
                    // The first delivered batch commits this attempt, even if empty.
                    can_retry = false;
                    accepted = None;
                    let batch = batch
                        .map_err(|e| DataFusionError::External(Box::new(BoxedError::new(e))))?;
                    let df_batch = batch.into_df_record_batch();
                    if !Arc::ptr_eq(&advertised_schema, df_batch.schema_ref()) {
                        validate_remote_schema(
                            remote_schema.as_ref(),
                            df_batch.schema_ref().as_ref(),
                            "remote record batch",
                        )
                        .inspect_err(|_| record_merge_scan_schema_error())?;
                        advertised_schema = df_batch.schema_ref().clone();
                    }
                    let num_rows = df_batch.num_rows();
                    let batch = patch_batch_timezone(
                        arrow_schema.clone(),
                        df_batch.columns().to_vec(),
                        num_rows,
                    )?;
                    metric.record_output_batch_rows(batch.num_rows());
                    timer.mark_first_consume();

                    let snapshot = stream.metrics().map(Arc::new);
                    if let Some(metrics) = &snapshot {
                        if let Some(progress) = &table_progress
                            && let Some(watermark) = metrics.table_watermark
                        {
                            progress.advance(region_index, watermark);
                        }
                        sub_stage_metrics_moved
                            .lock()
                            .unwrap()
                            .insert(region_id, metrics.clone());
                    }
                    if explain_verbose {
                        // A bounded parent may never poll us again after this yield.
                        partition_metrics_moved.lock().unwrap().observe(
                            partition,
                            Some(poll_duration),
                            snapshot,
                            &timer,
                        );
                    }

                    yield Ok(batch);
                    // reset poll timer
                    poll_timer = Instant::now();
                };
                // Also record on an exhausted stream that yielded no batch.
                timer.mark_first_consume();
                let total_cost = region_start.elapsed();

                {
                    let mut progress = partition_metrics_moved.lock().unwrap();
                    let metrics = progress
                        .partitions
                        .entry(partition)
                        .or_insert_with(|| PartitionMetrics::new(partition, explain_verbose));
                    metrics.first_consume_time = timer.first_consume.unwrap_or_default();
                    metrics.finish_region(
                        region_id,
                        poll_duration,
                        do_get_cost,
                        total_cost,
                        terminal_metrics,
                    );
                }

                if explain_verbose {
                    common_telemetry::info!(
                        "Merge scan finish one region, partition: {}, region_id: {}, poll_duration: {:?}, first_consume: {:?}, do_get_cost: {:?}",
                        partition,
                        region_id,
                        poll_duration,
                        timer.first_consume,
                        do_get_cost
                    );
                }

                MERGE_SCAN_POLL_ELAPSED.observe(poll_duration.as_secs_f64());
                pending_regions.next();
                retrying = false;
            }

            // Finish partition metrics and log results
            let partition_finish_time = timer.mark_finish();
            {
                let mut partition_metrics_guard = partition_metrics_moved.lock().unwrap();
                if let Some(partition_metrics) =
                    partition_metrics_guard.partitions.get_mut(&partition)
                {
                    partition_metrics.set_timings(
                        timer.ready.unwrap_or_default(),
                        timer.first_consume.unwrap_or_default(),
                        partition_finish_time,
                    );
                    partition_metrics.finish();
                }
            }
        }));

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.arrow_schema.clone(),
            stream,
        )))
    }

    fn captured_remote_dyn_filters(&self) -> Vec<CapturedDynFilter> {
        self.captured_remote_dyn_filters.lock().unwrap().concat()
    }

    pub fn sub_stage_metrics(&self) -> Vec<RecordBatchMetrics> {
        self.sorted_sub_stage_metrics()
            .into_iter()
            .map(Arc::unwrap_or_clone)
            .collect()
    }

    fn sorted_sub_stage_metrics(&self) -> Vec<Arc<RecordBatchMetrics>> {
        let sub_stage_metrics = self.sub_stage_metrics.lock().unwrap();
        let mut metrics: Vec<_> = sub_stage_metrics.iter().collect();
        metrics.sort_unstable_by_key(|(region_id, _)| **region_id);
        metrics
            .into_iter()
            .map(|(_, metrics)| metrics.clone())
            .collect()
    }

    pub fn table(&self) -> &TableName {
        &self.table
    }

    pub fn regions(&self) -> &[RegionId] {
        &self.regions
    }

    pub fn is_flow_sink_scan(&self) -> bool {
        let Some(sink_table_id) =
            FlowQueryExtensions::parse_flow_extensions(&self.query_ctx.extensions())
                .ok()
                .flatten()
                .and_then(|extensions| extensions.sink_table_id)
        else {
            return false;
        };

        !self.regions.is_empty()
            && self
                .regions
                .iter()
                .all(|region_id| region_id.table_id() == sink_table_id)
    }

    pub fn partition_count(&self) -> usize {
        Self::output_partition_count(self.regions.len(), self.target_partition)
    }

    pub fn region_count(&self) -> usize {
        self.regions.len()
    }

    /// The bounded parent may finish while buffered readers are still being
    /// cancelled. Both stages and the successful HTTP terminal event must see
    /// the same region snapshot without waiting for those readers.
    pub(crate) fn finish_analyze(&self) {
        let mut progress = self.partition_metrics.lock().unwrap();
        progress.terminal = Some(progress.snapshot());
    }

    fn partition_metrics(&self) -> Arc<[PartitionMetrics]> {
        let progress = self.partition_metrics.lock().unwrap();
        progress
            .terminal
            .clone()
            .unwrap_or_else(|| progress.snapshot())
    }

    /// Returns the plans in region order. Compact reports keep their existing
    /// metrics-only semantics, including periodic HTTP snapshots.
    pub(crate) fn analyze_regions(&self, verbose: bool) -> Vec<RemotePlan> {
        if !verbose || !self.query_ctx.explain_verbose() {
            return self
                .sorted_sub_stage_metrics()
                .into_iter()
                .map(RemotePlan::Available)
                .collect();
        }
        let partitions = self.partition_metrics();
        let mut regions = partitions
            .iter()
            .flat_map(|p| &p.region_metrics)
            .collect::<Vec<_>>();
        regions.sort_unstable_by_key(|r| r.region_id);
        regions
            .into_iter()
            .map(|region| region.plan.clone())
            .collect()
    }
}

/// Only verbose scans publish a region before EOF. The ordinary counters and
/// watermarks continue to use the actual remote metrics, never this view.
#[derive(Default)]
struct ScanProgress {
    partitions: HashMap<usize, PartitionMetrics>,
    terminal: Option<Arc<[PartitionMetrics]>>,
}

impl ScanProgress {
    fn open_region(
        &mut self,
        partition: usize,
        region_id: RegionId,
        do_get_cost: Duration,
        timer: &PartitionTimer,
    ) {
        let pm = self
            .partitions
            .entry(partition)
            .or_insert_with(|| PartitionMetrics::new(partition, true));
        pm.ready_time = timer.ready.unwrap_or_default();
        pm.current = Some(RegionMetrics {
            region_id,
            poll_duration: None,
            do_get_cost,
            total_cost: None,
            plan: RemotePlan::Unavailable(region_id),
        });
    }

    fn observe(
        &mut self,
        partition: usize,
        poll_duration: Option<Duration>,
        metrics: Option<Arc<RecordBatchMetrics>>,
        timer: &PartitionTimer,
    ) {
        if let Some(pm) = self.partitions.get_mut(&partition)
            && let Some(current) = &mut pm.current
        {
            if let Some(elapsed) = poll_duration {
                current.poll_duration = Some(elapsed);
                pm.first_consume_time = timer.first_consume.unwrap_or_default();
            }
            if let Some(plan) = metrics.filter(|m| has_plan(m)) {
                current.plan = RemotePlan::Partial(current.region_id, plan);
            }
        }
    }

    fn snapshot(&self) -> Arc<[PartitionMetrics]> {
        let mut partitions = self.partitions.values().cloned().collect::<Vec<_>>();
        for pm in &mut partitions {
            // An open stream alone doesn't establish participation. A batch
            // (including a zero-row batch), a real plan or EOF does.
            if let Some(current) = pm
                .current
                .take_if(|r| r.poll_duration.is_some() || matches!(r.plan, RemotePlan::Partial(..)))
            {
                pm.add_region_metrics(current);
            }
        }
        partitions.sort_unstable_by_key(|pm| pm.partition);
        partitions.into()
    }
}

impl Drop for ScanProgress {
    fn drop(&mut self) {
        for pm in self.partitions.values().filter(|pm| !pm.finished) {
            pm.log_metrics();
        }
    }
}

fn has_plan(metrics: &RecordBatchMetrics) -> bool {
    metrics
        .plan_metrics
        .iter()
        .any(|p| p.level == 0 && !p.plan.is_empty())
}

/// A region observed by this scan. Only EOF provides a total cost.
#[derive(Debug, Clone)]
struct RegionMetrics {
    region_id: RegionId,
    poll_duration: Option<Duration>,
    do_get_cost: Duration,
    total_cost: Option<Duration>,
    plan: RemotePlan,
}

/// A display-only classification. Missing plans never enter the map used
/// by query load reporting and Flow watermark collection.
#[derive(Debug, Clone)]
pub(crate) enum RemotePlan {
    Available(Arc<RecordBatchMetrics>),
    Partial(RegionId, Arc<RecordBatchMetrics>),
    Unavailable(RegionId),
}

impl RemotePlan {
    fn status(&self) -> Option<&'static str> {
        match self {
            Self::Available(_) => None,
            Self::Partial(..) => Some("partial"),
            Self::Unavailable(_) => Some("unavailable"),
        }
    }
}

/// Metrics for a partition of a MergeScanExec.
#[derive(Debug, Clone)]
struct PartitionMetrics {
    partition: usize,
    region_metrics: Vec<RegionMetrics>,
    current: Option<RegionMetrics>,
    total_poll_duration: Duration,
    total_do_get_cost: Duration,
    total_regions: usize,
    /// Time until this partition's scan is ready to emit data.
    ready_time: Duration,
    /// Time until this partition's first stream poll resolves (a batch or exhausted).
    first_consume_time: Duration,
    /// Time until this partition's scan finishes execution.
    finish_time: Duration,
    explain_verbose: bool,
    finished: bool,
}

impl PartitionMetrics {
    fn new(partition: usize, explain_verbose: bool) -> Self {
        Self {
            partition,
            region_metrics: Vec::new(),
            current: None,
            total_poll_duration: Duration::ZERO,
            total_do_get_cost: Duration::ZERO,
            total_regions: 0,
            ready_time: Duration::ZERO,
            first_consume_time: Duration::ZERO,
            finish_time: Duration::ZERO,
            explain_verbose,
            finished: false,
        }
    }

    fn finish_region(
        &mut self,
        region_id: RegionId,
        poll_duration: Duration,
        do_get_cost: Duration,
        total_cost: Duration,
        metrics: Option<Arc<RecordBatchMetrics>>,
    ) {
        let current = self.current.take();
        let plan = match metrics {
            Some(m) if self.explain_verbose && has_plan(&m) => RemotePlan::Available(m),
            _ => current.map_or(RemotePlan::Unavailable(region_id), |region| region.plan),
        };
        self.add_region_metrics(RegionMetrics {
            region_id,
            poll_duration: Some(poll_duration),
            do_get_cost,
            total_cost: Some(total_cost),
            plan,
        });
    }

    fn add_region_metrics(&mut self, region_metrics: RegionMetrics) {
        self.total_poll_duration += region_metrics.poll_duration.unwrap_or_default();
        self.total_do_get_cost += region_metrics.do_get_cost;
        self.total_regions += 1;
        self.region_metrics.push(region_metrics);
    }

    /// Set the per-partition timings captured during streaming.
    fn set_timings(
        &mut self,
        ready_time: Duration,
        first_consume_time: Duration,
        finish_time: Duration,
    ) {
        self.ready_time = ready_time;
        self.first_consume_time = first_consume_time;
        self.finish_time = finish_time;
    }

    /// Finish the partition metrics and log the results.
    fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.log_metrics();
    }

    /// Log partition metrics based on explain_verbose level.
    fn log_metrics(&self) {
        if self.explain_verbose {
            common_telemetry::info!(
                "MergeScan partition {} finished: {} regions, total_poll_duration: {:?}, total_do_get_cost: {:?}, ready_time: {:?}, first_consume_time: {:?}, finish_time: {:?}",
                self.partition,
                self.total_regions,
                self.total_poll_duration,
                self.total_do_get_cost,
                self.ready_time,
                self.first_consume_time,
                self.finish_time
            );
        } else {
            common_telemetry::debug!(
                "MergeScan partition {} finished: {} regions, total_poll_duration: {:?}, total_do_get_cost: {:?}, ready_time: {:?}, first_consume_time: {:?}, finish_time: {:?}",
                self.partition,
                self.total_regions,
                self.total_poll_duration,
                self.total_do_get_cost,
                self.ready_time,
                self.first_consume_time,
                self.finish_time
            );
        }
    }
}

impl ExecutionPlan for MergeScanExec {
    fn schema(&self) -> ArrowSchemaRef {
        self.arrow_schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    /// A plain merge scan reads the regions itself, so it is a leaf. The broadcast variant
    /// also owns the local [`MaterializeExec`] it drives before talking to the regions.
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        match &self.broadcast {
            Some(broadcast) => vec![&broadcast.materialize_plan],
            None => vec![],
        }
    }

    /// The broadcast variant reads its build side once, on partition 0, so a round-robin
    /// repartition above the stage would add partitions that never execute.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        match &self.broadcast {
            Some(_) => vec![false],
            None => vec![],
        }
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
        ) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let captured_remote_dyn_filters = self.captured_remote_dyn_filters();
        apply_expression_roots(
            captured_remote_dyn_filters
                .into_iter()
                .map(|captured_dyn_filter| {
                    captured_dyn_filter.alive_dyn_filter
                        as Arc<dyn datafusion_physical_expr::PhysicalExpr>
                }),
            f,
        )
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // DataFusion will swap children unconditionally, but a plain merge scan is a leaf,
        // so there is nothing to rebuild.
        if self.broadcast.is_none() {
            return Ok(self);
        }
        if children.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "MergeScanExec with a materialized build side expects exactly one child, got {}",
                children.len()
            )));
        }
        let child = children.swap_remove(0);
        // The rewritten child is the authoritative stage: a reset recursive term hands over a
        // fresh stage whose evaluation cell is empty, so the old one must not be kept.
        let materialize = child
            .downcast_ref::<MaterializeExec>()
            .map(|stage| Arc::new(stage.clone()))
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "MergeScanExec with a materialized build side expects a MaterializeExec child, got {}",
                    child.name()
                ))
            })?;
        // The batches and the encoded payload are two caches of one evaluation: binding the
        // new stage must drop the payload of the previous one.
        let mut broadcast = MergeScanBroadcast::new(materialize);
        broadcast.materialize_plan = child;

        let mut rebuilt = (*self).clone();
        rebuilt.broadcast = Some(broadcast);
        Ok(Arc::new(rebuilt))
    }

    #[allow(deprecated)]
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let parent_filters = child_pushdown_result
            .parent_filters
            .into_iter()
            .map(|filter| filter.filter)
            .collect::<Vec<_>>();

        if !remote_dyn_filter_enabled(&self.query_ctx)? {
            // Reject remote pushdown instead of pretending success: this keeps
            // DataFusion/local dynamic filter semantics intact while disabling
            // only FE -> DN remote dynamic filter propagation.
            self.captured_remote_dyn_filters.lock().unwrap()[pushdown_phase_slot(phase)].clear();
            let new_self = Arc::new(self.clone());

            return Ok(FilterPushdownPropagation {
                filters: parent_filters.into_iter().map(|_| PushedDown::No).collect(),
                updated_node: Some(new_self),
            });
        }

        let Some(remote_dyn_filter_producer_id) = self.remote_dyn_filter_producer_id else {
            // Missing RDF identity disables only RDF, not normal execution. A broadcast stage
            // never has one on purpose, so only an unexpected missing id is reported.
            if self.broadcast.is_none() {
                common_telemetry::warn!(
                    "MergeScan remote dynamic filter producer id is not assigned; skipping remote dynamic filter pushdown"
                );
            }
            self.captured_remote_dyn_filters.lock().unwrap()[pushdown_phase_slot(phase)].clear();
            let new_self = Arc::new(self.clone());

            return Ok(FilterPushdownPropagation {
                filters: parent_filters.into_iter().map(|_| PushedDown::No).collect(),
                updated_node: Some(new_self),
            });
        };
        let slot = pushdown_phase_slot(phase);
        let mut captured_remote_dyn_filters = self.captured_remote_dyn_filters.lock().unwrap();
        let remote_dyn_filter_pushdown = capture_remote_dyn_filters_for_pushdown(
            remote_dyn_filter_producer_id,
            first_producer_local_ordinal(phase),
            &captured_remote_dyn_filters[1 - slot],
            parent_filters,
        );
        captured_remote_dyn_filters[slot] = remote_dyn_filter_pushdown.captured_dyn_filters;
        drop(captured_remote_dyn_filters);
        let new_self = Arc::new(self.clone());

        Ok(FilterPushdownPropagation {
            filters: remote_dyn_filter_pushdown.pushed_down,
            updated_node: Some(new_self),
        })
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.to_stream(context, partition)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metric.clone_inner())
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        if args.partition().is_some() {
            return Ok(Arc::new(Statistics::new_unknown(&self.arrow_schema)));
        }

        let mut statistics = Statistics::new_unknown(&self.arrow_schema);
        statistics.num_rows = self.estimated_num_rows();
        Ok(Arc::new(statistics))
    }

    fn name(&self) -> &str {
        "MergeScanExec"
    }
}

impl DisplayAs for MergeScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "MergeScanExec: peers=[")?;
        for region_id in self.regions.iter() {
            write!(f, "{}, ", region_id)?;
        }
        write!(f, "]")?;

        if matches!(t, DisplayFormatType::Verbose) {
            let partition_metrics = self.partition_metrics();
            if !partition_metrics.is_empty() {
                write!(f, ", metrics={{")?;
                for (i, pm) in partition_metrics.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(
                        f,
                        "\"partition_{}\":{{\"regions\":{},\"total_poll_duration\":\"{:?}\",\"total_do_get_cost\":\"{:?}\",\"ready_time\":\"{:?}\"",
                        pm.partition,
                        pm.total_regions,
                        pm.total_poll_duration,
                        pm.total_do_get_cost,
                        pm.ready_time
                    )?;
                    if let Some(opened) = &pm.current {
                        write!(f, ",\"opened_region\":\"{}\"", opened.region_id)?;
                    }
                    if pm.finished || pm.region_metrics.iter().any(|r| r.poll_duration.is_some()) {
                        write!(f, ",\"first_consume_time\":\"{:?}\"", pm.first_consume_time)?;
                    }
                    if pm.finished {
                        write!(f, ",\"finish_time\":\"{:?}\"", pm.finish_time)?;
                    }
                    write!(f, ",\"region_metrics\":[")?;
                    for (j, rm) in pm.region_metrics.iter().enumerate() {
                        if j > 0 {
                            write!(f, ",")?;
                        }
                        write!(f, "{{\"region_id\":\"{}\"", rm.region_id)?;
                        if let Some(duration) = rm.poll_duration {
                            write!(f, ",\"poll_duration\":\"{duration:?}\"")?;
                        }
                        write!(f, ",\"do_get_cost\":\"{:?}\"", rm.do_get_cost)?;
                        if let Some(duration) = rm.total_cost {
                            write!(f, ",\"total_cost\":\"{duration:?}\"")?;
                        }
                        if pm.explain_verbose
                            && let Some(status) = rm.plan.status()
                        {
                            write!(f, ",\"metrics_status\":\"{status}\"")?;
                        }
                        write!(f, "}}")?;
                    }
                    write!(f, "]}}")?;
                }
                write!(f, "}}")?;
            }
        }

        Ok(())
    }
}

fn region_scan_load(metrics: &RecordBatchMetrics) -> ReadItem {
    ReadItem {
        cpu_time: metrics.elapsed_compute as u64,
        table_scan: region_scan_output_bytes(metrics) as u64,
    }
}

fn report_region_query_load(region_id: RegionId, load: &ReadItem) {
    let region_id = region_query_load_label(region_id);
    REGION_QUERY_CPU_TIME
        .with_label_values(&[&region_id])
        .inc_by(load.cpu_time);
    REGION_QUERY_SCANNED_BYTES
        .with_label_values(&[&region_id])
        .inc_by(load.table_scan);
}

fn query_load_region_id(default_region_id: RegionId, metrics: &RecordBatchMetrics) -> RegionId {
    metrics
        .query_load_region_id
        .map(RegionId::from_u64)
        .unwrap_or(default_region_id)
}

impl Drop for MergeScanExec {
    fn drop(&mut self) {
        // Per-region Prometheus metrics can have high cardinality, so they are
        // controlled by `enable_per_region_metrics`. Region-owned counters for
        // heartbeat reporting are updated on datanodes when query metrics resolve.
        if !self.enable_per_region_metrics {
            return;
        }

        let metrics = self.sub_stage_metrics.lock().unwrap();
        for (region_id, metrics) in metrics.iter() {
            let load = region_scan_load(metrics);
            report_region_query_load(query_load_region_id(*region_id, metrics), &load);
        }
    }
}

/// Operator-level metrics shared by all output partitions.
///
/// Partitions scan their regions concurrently, so the three times hold the slowest
/// partition's value rather than DataFusion's default sum, which would read like wall
/// clock but grow with the partition count. Per-partition values are in
/// [`PartitionMetrics`] under `EXPLAIN ANALYZE VERBOSE`.
#[derive(Debug, Clone)]
struct MergeScanMetric {
    /// Elapsed time till a partition got its first region stream.
    ready_time: Time,
    /// Elapsed time till a partition's first batch was consumed.
    first_consume_time: Time,
    /// Elapsed time till a partition finished or was dropped.
    finish_time: Time,
    /// Count of rows fetched from remote
    output_rows: Count,

    /// Gauge for greptime plan execution cost metrics for output
    greptime_exec_cost: Gauge,
    /// Serializes the read-compare-add in [`Self::raise_to`]; `Time` has no atomic max.
    max_lock: Arc<Mutex<()>>,
}

impl MergeScanMetric {
    pub fn new(metric: &ExecutionPlanMetricsSet) -> Self {
        Self {
            ready_time: MetricBuilder::new(metric).subset_time("ready_time", 1),
            first_consume_time: MetricBuilder::new(metric).subset_time("first_consume_time", 1),
            finish_time: MetricBuilder::new(metric).subset_time("finish_time", 1),
            output_rows: MetricBuilder::new(metric).output_rows(1),
            greptime_exec_cost: MetricBuilder::new(metric).gauge(GREPTIME_EXEC_READ_COST, 1),
            max_lock: Arc::default(),
        }
    }

    fn record_ready(&self, elapsed: Duration) {
        self.raise_to(&self.ready_time, elapsed);
    }

    fn record_first_consume(&self, elapsed: Duration) {
        self.raise_to(&self.first_consume_time, elapsed);
    }

    fn record_finish(&self, elapsed: Duration) {
        self.raise_to(&self.finish_time, elapsed);
    }

    fn raise_to(&self, time: &Time, elapsed: Duration) {
        let _guard = self.max_lock.lock().unwrap();
        let current = Duration::from_nanos(time.value() as u64);
        if elapsed > current {
            time.add_duration(elapsed - current);
        }
    }

    pub fn record_output_batch_rows(&self, num_rows: usize) {
        self.output_rows.add(num_rows);
    }

    pub fn record_greptime_exec_cost(&self, metrics: usize) {
        self.greptime_exec_cost.add(metrics);
    }
}

/// One partition's checkpoints, reported to the operator metric once each.
struct PartitionTimer {
    metric: MergeScanMetric,
    start: Instant,
    ready: Option<Duration>,
    first_consume: Option<Duration>,
    finish: Option<Duration>,
}

impl PartitionTimer {
    fn new(metric: MergeScanMetric) -> Self {
        Self {
            metric,
            start: Instant::now(),
            ready: None,
            first_consume: None,
            finish: None,
        }
    }

    fn mark_ready(&mut self) {
        if self.ready.is_none() {
            let elapsed = self.start.elapsed();
            self.metric.record_ready(elapsed);
            self.ready = Some(elapsed);
        }
    }

    fn mark_first_consume(&mut self) {
        if self.first_consume.is_none() {
            let elapsed = self.start.elapsed();
            self.metric.record_first_consume(elapsed);
            self.first_consume = Some(elapsed);
        }
    }

    fn mark_finish(&mut self) -> Duration {
        let elapsed = self.start.elapsed();
        self.metric.record_finish(elapsed);
        self.finish = Some(elapsed);
        elapsed
    }
}

impl Drop for PartitionTimer {
    /// Checkpoints not reached when the stream ends, fails, or is dropped (e.g. LIMIT)
    /// record the elapsed time so far, so a slow partition still counts.
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        if self.ready.is_none() {
            self.metric.record_ready(elapsed);
        }
        if self.first_consume.is_none() {
            self.metric.record_first_consume(elapsed);
        }
        if self.finish.is_none() {
            self.metric.record_finish(elapsed);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap as StdHashMap;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    use arrow::array::{Array, Float64Array, Int64Array, TimestampMillisecondArray};
    use arrow::buffer::{Buffer, ScalarBuffer};
    use arrow_schema::{DataType as TestArrowDataType, Field, TimeUnit};
    use async_trait::async_trait;
    use common_base::Plugins;
    use common_error::ext::{ErrorExt, PlainError};
    use common_error::mock::MockError;
    use common_error::status_code::StatusCode;
    use common_meta::cache::{TableRouteCacheRef, new_table_route_cache};
    use common_meta::instruction::CacheIdent;
    use common_meta::key::table_route::TableRouteKey;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::key::{MetadataKey, MetadataValue};
    use common_meta::kv_backend::KvBackendRef;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{Region, RegionRoute};
    use common_meta::rpc::store::PutRequest;
    use common_query::request::{
        INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY, InitialDynFilterRegs,
    };
    use common_recordbatch::adapter::{PlanMetrics, RecordBatchMetrics};
    use common_recordbatch::{
        DfRecordBatch, EmptyRecordBatchStream, RecordBatch, RecordBatchStream,
    };
    use datafusion::config::ConfigOptions;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::Partitioning;
    use datafusion::physical_plan::filter_pushdown::ChildFilterPushdownResult;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::{StatisticsArgs, StatisticsContext};
    use datafusion_common::DFSchema;
    use datafusion_expr::{JoinType, LogicalPlanBuilder, UserDefinedLogicalNodeCore, col, lit};
    use datafusion_physical_expr::PhysicalExpr;
    use datafusion_physical_expr::expressions::{
        Column, DynamicFilterPhysicalExpr, lit as physical_lit,
    };
    use datatypes::prelude::{ConcreteDataType, VectorRef};
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::series::SeriesOrdering;
    use datatypes::series::frame::{self, FrameLabelMode};
    use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
    use datatypes::series::samples::{
        DenseSamplesRef, FieldSpec, SampleRef, Samples, SeriesFields, SeriesSchema,
    };
    use datatypes::value::Value;
    use datatypes::vectors::{Int64Vector, StringVector, TimestampMillisecondVector};
    use futures_util::{Stream, StreamExt, TryStreamExt};
    use moka::future::CacheBuilder;
    use partition::cache::new_partition_info_cache;
    use partition::expr::col as partition_col;
    use partition::manager::PartitionRuleManager;
    use session::ReadPreference;
    use session::context::QueryContext;
    use session::query_id::QueryId;
    use snafu::IntoError;
    use table::table::scan::REGION_SCAN_EXEC_NAME;
    use table::table_name::TableName;
    use tokio::sync::{Notify, oneshot};
    use uuid::Uuid;

    use super::*;
    use crate::dist_plan::materialize_exec::test_support::CountingBuild;
    use crate::dist_plan::{DynFilterRegistryManager, MergeScanLogicalPlan};
    use crate::options::{QueryOptions, with_bulk_once_scans};
    use crate::query_engine::{QueryEngineContext, QueryEngineState};
    use crate::region_query::RegionQueryHandler;

    fn test_target(id: u64) -> crate::region_query::RegionQueryTarget {
        crate::region_query::RegionQueryTarget::new(Peer {
            id,
            addr: format!("127.0.0.1:{id}"),
        })
    }

    fn test_query_id(value: u128) -> QueryId {
        QueryId::from(Uuid::from_u128(value))
    }

    fn merge_scan_exec_with_sorted_input(
        region_count: u64,
        target_partition: usize,
    ) -> MergeScanExec {
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i64).alias("ts")])
            .unwrap()
            .sort(vec![col("ts").sort(false, true)])
            .unwrap()
            .build()
            .unwrap();
        let regions = (0..region_count)
            .map(|region_number| RegionId::new(1024, region_number as u32))
            .collect();

        merge_scan_exec_with_plan(regions, plan, target_partition)
    }

    fn merge_scan_exec_with_plan(
        regions: Vec<RegionId>,
        plan: LogicalPlan,
        target_partition: usize,
    ) -> MergeScanExec {
        let session_state = SessionStateBuilder::new().build();
        let schema = plan.schema().as_arrow().clone();

        MergeScanExec::new(
            &session_state,
            // The table name is not relevant to these ordering metadata tests;
            // `MergeScanExec::new` requires one to model the production plan.
            TableName::new("catalog", "schema", "table"),
            regions,
            plan,
            &schema,
            Arc::new(TestRegionQueryHandler::default()),
            QueryContext::arc(),
            target_partition,
            None,
            false,
        )
        .unwrap()
    }

    #[test]
    fn bulk_scans_of_metric_tables_read_all_regions_at_once() {
        let query_ctx = QueryContext::arc();
        let bulk_once = with_bulk_once_scans(&query_ctx);
        let table_id = DATA_SCHEMA_TABLE_ID_COLUMN_NAME;
        for (query_ctx, column, regions, partitions, by_table) in [
            (&bulk_once, table_id, 64, 64, true),
            // More regions are read a few at a time, and report no progress.
            (&bulk_once, table_id, 65, 4, false),
            (&bulk_once, "host", 16, 4, false),
            (&query_ctx, table_id, 16, 4, false),
        ] {
            let plan = LogicalPlanBuilder::empty(true)
                .project(vec![lit(1u32).alias(column)])
                .unwrap()
                .build()
                .unwrap();
            let schema = plan.schema().as_arrow().clone();
            let exec = MergeScanExec::new(
                &SessionStateBuilder::new().build(),
                TableName::new("catalog", "schema", "table"),
                (0..regions).map(|i| RegionId::new(1024, i)).collect(),
                plan,
                &schema,
                Arc::new(TestRegionQueryHandler::default()),
                query_ctx.clone(),
                4,
                None,
                false,
            )
            .unwrap();
            let count = exec.properties().output_partitioning().partition_count();
            assert_eq!(
                (count, exec.table_progress().is_some()),
                (partitions, by_table)
            );
        }
    }

    fn merge_scan_statistics(exec: &MergeScanExec) -> Arc<Statistics> {
        StatisticsContext::new()
            .compute(exec, &StatisticsArgs::new())
            .unwrap()
    }

    fn task_context_with_engine_state(
        state: Arc<QueryEngineState>,
        query_ctx: QueryContextRef,
    ) -> Arc<TaskContext> {
        let mut session_state = state.session_state();
        session_state.config_mut().set_extension(state);
        QueryEngineContext::new(session_state, query_ctx).build_task_ctx()
    }

    fn remote_dyn_filter_test_exec(
        handler: crate::region_query::RegionQueryHandlerRef,
        query_ctx: QueryContextRef,
    ) -> MergeScanExec {
        let session_state = SessionStateBuilder::new().build();
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i32).alias("col1")])
            .unwrap()
            .build()
            .unwrap();
        let schema = plan.schema().as_arrow().clone();

        MergeScanExec::new(
            &session_state,
            TableName::new("catalog", "schema", "table"),
            vec![RegionId::new(1024, 1)],
            plan,
            &schema,
            handler,
            query_ctx,
            1,
            Some(RemoteDynFilterProducerId::new(42)),
            false,
        )
        .unwrap()
    }

    fn install_remote_dyn_filter(exec: &MergeScanExec) -> Arc<DynamicFilterPhysicalExpr> {
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("host", 0)) as Arc<_>],
            physical_lit(true) as _,
        ));
        exec.handle_child_pushdown_result(
            FilterPushdownPhase::Post,
            ChildPushdownResult {
                parent_filters: vec![ChildFilterPushdownResult {
                    filter: dyn_filter.clone() as Arc<dyn datafusion_physical_expr::PhysicalExpr>,
                    child_results: vec![PushedDown::Yes],
                }],
                self_filters: Vec::new(),
            },
            &ConfigOptions::new(),
        )
        .unwrap();
        dyn_filter
    }

    fn query_engine_state(
        handler: crate::region_query::RegionQueryHandlerRef,
    ) -> Arc<QueryEngineState> {
        Arc::new(QueryEngineState::new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            None,
            Some(handler),
            None,
            None,
            None,
            false,
            Plugins::default(),
            QueryOptions::default(),
        ))
    }

    async fn route_query_engine_state(
        table_id: u32,
        routes: Vec<RegionRoute>,
    ) -> (Arc<QueryEngineState>, TableRouteCacheRef, KvBackendRef) {
        let backend: KvBackendRef =
            Arc::new(MemoryKvBackend::<common_meta::error::Error>::default());
        put_route(&backend, table_id, routes).await;
        let table_route_cache: TableRouteCacheRef = Arc::new(new_table_route_cache(
            "merge-scan-route-test-routes".to_string(),
            CacheBuilder::new(16).build(),
            backend.clone(),
        ));
        let partition_info_cache = Arc::new(new_partition_info_cache(
            "merge-scan-route-test-partitions".to_string(),
            CacheBuilder::new(16).build(),
            table_route_cache.clone(),
        ));
        let partition_rule_manager = Arc::new(PartitionRuleManager::new(
            backend.clone(),
            table_route_cache.clone(),
            partition_info_cache,
        ));
        let state = Arc::new(QueryEngineState::new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            Some(partition_rule_manager),
            Some(Arc::new(TestRegionQueryHandler::default())),
            None,
            None,
            None,
            false,
            Plugins::default(),
            QueryOptions::default(),
        ));
        (state, table_route_cache, backend)
    }

    fn route_partition(table_id: u32, region_number: u32, expr: Option<&str>) -> RegionRoute {
        RegionRoute {
            region: Region {
                id: RegionId::new(table_id, region_number),
                partition_expr: expr.unwrap_or_default().to_string(),
                ..Default::default()
            },
            leader_peer: Some(Peer {
                id: 1,
                addr: "127.0.0.1:1".to_string(),
            }),
            ..Default::default()
        }
    }

    async fn put_route(backend: &KvBackendRef, table_id: u32, routes: Vec<RegionRoute>) {
        backend
            .put(
                PutRequest::new()
                    .with_key(TableRouteKey::new(table_id).to_bytes())
                    .with_value(
                        TableRouteValue::physical(routes)
                            .try_as_raw_value()
                            .unwrap(),
                    ),
            )
            .await
            .unwrap();
    }

    async fn replace_route(
        backend: &KvBackendRef,
        route_cache: &TableRouteCacheRef,
        table_id: u32,
        routes: Vec<RegionRoute>,
    ) {
        put_route(backend, table_id, routes).await;
        route_cache
            .invalidate(&[CacheIdent::TableId(table_id)])
            .await
            .unwrap();
    }

    #[test]
    fn route_layout_ignores_leader_changes_and_detects_reused_region_ids() {
        let table_id = 1024;
        let old_routes = vec![route_partition(table_id, 1, None)];
        let layout = RouteLayout::new(table_id, table_id, &old_routes);

        let mut leader_changed = old_routes.clone();
        leader_changed[0].leader_peer = Some(Peer {
            id: 2,
            addr: "127.0.0.1:2".to_string(),
        });
        leader_changed[0].leader_state = Some(common_meta::rpc::router::LeaderState::Downgrading);
        assert!(layout.matches(table_id, &leader_changed));

        let lower = partition_col("ts")
            .lt(Value::Int64(150_000))
            .as_json_str()
            .unwrap();
        let upper = partition_col("ts")
            .gt_eq(Value::Int64(150_000))
            .as_json_str()
            .unwrap();
        let split_routes = vec![
            route_partition(table_id, 1, Some(&lower)),
            route_partition(table_id, 2, Some(&upper)),
        ];
        assert!(!layout.matches(table_id, &split_routes));

        let mut staging = old_routes.clone();
        staging[0].set_leader_staging();
        assert!(!layout.matches(table_id, &staging));
    }

    #[tokio::test]
    async fn merge_scan_rejects_the_route_layout_after_a_leader_change_allows_it() {
        let table_id = 1024;
        let region_id = RegionId::new(table_id, 1);
        let old_routes = vec![route_partition(table_id, 1, None)];
        let (state, route_cache, backend) =
            route_query_engine_state(table_id, old_routes.clone()).await;
        let batch = record_batch(
            int64_schema(&["a", "b"]),
            vec![
                Arc::new(Int64Vector::from_slice([11])) as _,
                Arc::new(Int64Vector::from_slice([12])) as _,
            ],
        );
        let handler = Arc::new(TestRegionQueryHandler::new([(region_id, batch.clone())]));
        let exec =
            merge_scan_exec_with_handler(vec![region_id], expected_int64_schema(), handler, 1)
                .with_route_layout(RouteLayout::new(table_id, table_id, &old_routes));

        let mut leader_changed = old_routes.clone();
        leader_changed[0].leader_peer = Some(Peer {
            id: 2,
            addr: "127.0.0.1:2".to_string(),
        });
        replace_route(&backend, &route_cache, table_id, leader_changed).await;
        let task_ctx = task_context_with_engine_state(state.clone(), QueryContext::arc());
        let batches = exec
            .execute(0, task_ctx)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);

        let mut reused_id = old_routes.clone();
        reused_id[0].region.partition_expr = partition_col("ts")
            .lt(Value::Int64(150_000))
            .as_json_str()
            .unwrap();
        replace_route(&backend, &route_cache, table_id, reused_id).await;
        let exec = merge_scan_exec_with_handler(
            vec![region_id],
            expected_int64_schema(),
            Arc::new(TestRegionQueryHandler::new([(region_id, batch)])),
            1,
        )
        .with_route_layout(RouteLayout::new(table_id, table_id, &old_routes));
        let task_ctx = task_context_with_engine_state(state, QueryContext::arc());
        let error = exec
            .execute(0, task_ctx)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert_eq!(
            crate::error::Error::from(error).status_code(),
            StatusCode::RequestOutdated
        );
    }

    fn empty_record_batch_stream(
        request: &common_query::request::QueryRequest,
    ) -> common_recordbatch::SendableRecordBatchStream {
        let arrow_schema = request.plan.schema().as_arrow().clone();
        Box::pin(EmptyRecordBatchStream::new(Arc::new(
            datatypes::schema::Schema::try_from(Arc::new(arrow_schema)).unwrap(),
        )))
    }

    fn pending_record_batch_stream(
        request: &common_query::request::QueryRequest,
    ) -> common_recordbatch::SendableRecordBatchStream {
        let stream = futures_util::stream::pending::<
            datafusion_common::Result<datafusion::arrow::record_batch::RecordBatch>,
        >();
        let arrow_schema = request.plan.schema().as_arrow().clone();
        let stream = RecordBatchStreamAdapter::new(Arc::new(arrow_schema), stream);
        Box::pin(
            common_recordbatch::adapter::RecordBatchStreamAdapter::try_new(Box::pin(stream))
                .unwrap(),
        )
    }

    #[test]
    fn merge_scan_does_not_advertise_ordering_when_partition_may_merge_regions() {
        let exec = merge_scan_exec_with_sorted_input(3, 2);

        assert!(
            exec.properties().output_ordering().is_none(),
            "target_partition < region_count means one output partition may concatenate multiple sorted region streams"
        );
    }

    #[test]
    fn merge_scan_advertises_ordering_when_each_partition_reads_at_most_one_region() {
        let exec = merge_scan_exec_with_sorted_input(3, 3);

        assert!(exec.properties().output_ordering().is_some());
    }

    #[test]
    fn merge_scan_advertises_ordering_when_partitions_exceed_regions() {
        let exec = merge_scan_exec_with_sorted_input(3, 4);

        assert!(exec.properties().output_ordering().is_some());
    }

    #[test]
    fn merge_scan_reports_populated_partition_count() {
        let cases = [(0, 10, 1), (1, 10, 1), (3, 2, 2), (5, 10, 5), (3, 0, 1)];

        for (region_count, target, expected) in cases {
            let exec = merge_scan_exec_with_sorted_input(region_count, target);
            assert_eq!(exec.partition_count(), expected);
            assert_eq!(
                exec.properties().output_partitioning().partition_count(),
                expected
            );
            assert!(matches!(
                exec.properties().output_partitioning(),
                Partitioning::UnknownPartitioning(count) if *count == expected
            ));
        }
    }

    /// The broadcast variant materializes the build side and encodes the bound remote join
    /// once, no matter how many output partitions ask for it.
    #[tokio::test]
    async fn merge_scan_broadcast_shares_one_materialization_and_one_encoded_plan() {
        let slot_schema = int64_schema(&["a", "b"]);
        let slot = MaterializedInput::new(
            Arc::new(DFSchema::try_from(slot_schema.arrow_schema().as_ref().clone()).unwrap()),
            Vec::new(),
        );
        let remote_plan = slot.into_logical_plan();
        let build_batch = record_batch(
            slot_schema.clone(),
            vec![
                Arc::new(Int64Vector::from_slice([1, 2])) as _,
                Arc::new(Int64Vector::from_slice([3, 4])) as _,
            ],
        );
        let (build, executions) = CountingBuild::new(
            vec![build_batch.into_df_record_batch()],
            slot_schema.arrow_schema().clone(),
        );
        let materialize = Arc::new(MaterializeExec::new(build));

        let regions = vec![RegionId::new(1024, 1), RegionId::new(1024, 2)];
        let handler = Arc::new(TestRegionQueryHandler::new(vec![
            (
                RegionId::new(1024, 1),
                record_batch(
                    slot_schema.clone(),
                    vec![
                        Arc::new(Int64Vector::from_slice([10])) as _,
                        Arc::new(Int64Vector::from_slice([11])) as _,
                    ],
                ),
            ),
            (
                RegionId::new(1024, 2),
                record_batch(
                    slot_schema.clone(),
                    vec![
                        Arc::new(Int64Vector::from_slice([20])) as _,
                        Arc::new(Int64Vector::from_slice([21])) as _,
                    ],
                ),
            ),
        ]));
        let exec = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("catalog", "schema", "table"),
            regions,
            remote_plan,
            slot_schema.arrow_schema().as_ref(),
            handler.clone(),
            QueryContext::arc(),
            2,
            None,
            false,
        )
        .unwrap()
        .with_broadcast(MergeScanBroadcast::new(materialize));

        // The merge stage owns the local build side, so plan traversal sees it.
        assert_eq!(1, exec.children().len());

        let context = Arc::new(TaskContext::default());
        let first: Vec<_> = exec
            .execute(0, context.clone())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let second: Vec<_> = exec
            .execute(1, context)
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_int64_batch(&first[0], (10, 11));
        assert_int64_batch(&second[0], (20, 21));
        assert_eq!(
            1,
            executions.load(Ordering::SeqCst),
            "two partitions must share one evaluation of the build side"
        );

        let requests = handler.requests.lock().unwrap();
        assert_eq!(2, requests.len());
        let payloads = requests
            .iter()
            .map(|request| {
                let slot = MaterializedInput::find_slot(&request.plan)
                    .expect("the shipped logical plan carries the bound data slot");
                assert_eq!(
                    2,
                    slot.batches()[0].num_rows(),
                    "the shipped logical plan carries the bound batches of the build side"
                );
                request
                    .prepared_plan
                    .clone()
                    .expect("a broadcast stage ships the encoded join")
            })
            .collect::<Vec<_>>();
        assert!(
            payloads
                .windows(2)
                .all(|pair| std::ptr::eq::<[u8]>(pair[0].as_ref(), pair[1].as_ref())),
            "both partitions ship the same encoded payload"
        );
    }

    /// Probe-region pruning can leave the stage without a region. The template is an inner join
    /// over the probe fragment, so an empty probe side joins nothing whatever the build side
    /// holds: the stage ends without evaluating the build side, encoding the join or dispatching
    /// a region request, and still exposes its single empty output partition.
    #[tokio::test]
    async fn merge_scan_broadcast_skips_an_empty_region_set() {
        let slot_schema = int64_schema(&["a", "b"]);
        let slot = MaterializedInput::new(
            Arc::new(DFSchema::try_from(slot_schema.arrow_schema().as_ref().clone()).unwrap()),
            Vec::new(),
        );
        let remote_plan = slot.into_logical_plan();
        let build_batch = record_batch(
            slot_schema.clone(),
            vec![
                Arc::new(Int64Vector::from_slice([1, 2])) as _,
                Arc::new(Int64Vector::from_slice([3, 4])) as _,
            ],
        );
        let (build, executions) = CountingBuild::new(
            vec![build_batch.into_df_record_batch()],
            slot_schema.arrow_schema().clone(),
        );
        let materialize = Arc::new(MaterializeExec::new(build));
        let handler = Arc::new(TestRegionQueryHandler::new(vec![]));
        let exec = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("catalog", "schema", "table"),
            // No probe region survived pruning.
            Vec::new(),
            remote_plan,
            slot_schema.arrow_schema().as_ref(),
            handler.clone(),
            QueryContext::arc(),
            2,
            None,
            false,
        )
        .unwrap()
        .with_broadcast(MergeScanBroadcast::new(materialize));

        assert_eq!(
            1,
            exec.properties().output_partitioning().partition_count(),
            "the empty stage keeps one output partition"
        );

        let batches = exec
            .execute(0, Arc::new(TaskContext::default()))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(batches.is_empty(), "an empty probe side yields no batch");
        assert_eq!(
            0,
            executions.load(Ordering::SeqCst),
            "the build side must not be evaluated for an empty probe side"
        );
        assert!(
            handler.requests.lock().unwrap().is_empty(),
            "the empty stage must not dispatch a region request"
        );
        assert!(
            exec.broadcast.as_ref().unwrap().prepared.get().is_none(),
            "the empty stage must not encode the remote join"
        );
    }

    /// The shared payload cell caches the terminal outcome of encoding, the failure included: a
    /// remote join no region request can carry fails once for the whole stage instead of being
    /// re-encoded by every partition that waits on the cell.
    #[tokio::test]
    async fn merge_scan_broadcast_caches_the_failed_payload() {
        let host_schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "host",
            ConcreteDataType::string_datatype(),
            true,
        )]));
        let slot = MaterializedInput::new(
            Arc::new(DFSchema::try_from(host_schema.arrow_schema().as_ref().clone()).unwrap()),
            Vec::new(),
        );
        // The pinned Substrait producer rejects `SIMILAR TO`, so encoding this join fails.
        let remote_plan = LogicalPlanBuilder::from(slot.into_logical_plan())
            .filter(datafusion_expr::Expr::SimilarTo(datafusion_expr::Like {
                negated: false,
                expr: Box::new(col("host")),
                pattern: Box::new(lit("p%")),
                escape_char: None,
                case_insensitive: false,
            }))
            .unwrap()
            .build()
            .unwrap();
        assert!(
            MergeScanExec::encode_plan(&remote_plan).is_err(),
            "the fixture must be a remote join the producer rejects"
        );

        let build_batch = record_batch(
            host_schema.clone(),
            vec![Arc::new(StringVector::from_slice(&["a"])) as _],
        );
        let (build, _executions) = CountingBuild::new(
            vec![build_batch.into_df_record_batch()],
            host_schema.arrow_schema().clone(),
        );
        let materialize = Arc::new(MaterializeExec::new(build));
        let handler = Arc::new(TestRegionQueryHandler::new(vec![]));
        let exec = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("catalog", "schema", "table"),
            vec![RegionId::new(1024, 1), RegionId::new(1024, 2)],
            remote_plan,
            host_schema.arrow_schema().as_ref(),
            handler.clone(),
            QueryContext::arc(),
            2,
            None,
            false,
        )
        .unwrap()
        .with_broadcast(MergeScanBroadcast::new(materialize));
        let prepared = exec.broadcast.as_ref().unwrap().prepared.clone();

        let context = Arc::new(TaskContext::default());
        let first = exec
            .execute(0, context.clone())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await;
        assert!(first.is_err(), "an unencodable remote join fails the stage");
        let Some(Err(first_error)) = prepared.get().cloned() else {
            panic!("the terminal encoding outcome is cached, the failure included");
        };

        let second = exec
            .execute(1, context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await;
        assert!(
            second.is_err(),
            "the second partition observes the same failure"
        );
        let Some(Err(second_error)) = prepared.get().cloned() else {
            panic!("the terminal encoding outcome stays cached");
        };
        assert!(
            Arc::ptr_eq(&first_error, &second_error),
            "the second partition reuses the cached failure instead of encoding again"
        );
        assert!(
            handler.requests.lock().unwrap().is_empty(),
            "a rejected payload must not reach a region"
        );
    }

    /// A broadcast stage ships no remote dynamic filter: its output holds the columns of both
    /// joined tables, so a filter on a name both sides share (`ts`) cannot be remapped to the
    /// right side in the region, and pushing it would silently drop valid rows.
    #[tokio::test]
    async fn merge_scan_broadcast_pushes_no_remote_dyn_filter_on_a_shared_column_name() {
        // The join of the two tables shares the column name `ts`: `d.ts` and `b.ts` are two
        // fields named `ts`, exactly like the remote join of a probe and a build table.
        let side = |alias: &str, value: i64| {
            LogicalPlanBuilder::empty(true)
                .project(vec![lit(value).alias("ts")])
                .unwrap()
                .alias(alias)
                .unwrap()
                .build()
                .unwrap()
        };
        let remote_plan = LogicalPlanBuilder::from(side("d", 1))
            .join_on(
                side("b", 2),
                JoinType::Inner,
                vec![col("d.ts").eq(col("b.ts"))],
            )
            .unwrap()
            .build()
            .unwrap();
        let schema = Arc::new(remote_plan.schema().as_arrow().clone());
        let (build, _executions) = CountingBuild::new(Vec::new(), schema.clone());
        let exec = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("catalog", "schema", "table"),
            vec![RegionId::new(1024, 1)],
            remote_plan,
            schema.as_ref(),
            Arc::new(TestRegionQueryHandler::new(Vec::new())),
            QueryContext::arc(),
            1,
            // A broadcast stage never has an RDF producer id.
            None,
            false,
        )
        .unwrap()
        .with_broadcast(MergeScanBroadcast::new(Arc::new(MaterializeExec::new(
            build,
        ))));

        // The filter above the join names `ts`; the two sides share that name.
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("ts", 1)) as Arc<_>],
            physical_lit(true) as _,
        ));
        let propagation = exec
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter: dyn_filter as Arc<dyn datafusion_physical_expr::PhysicalExpr>,
                        child_results: vec![PushedDown::Yes],
                    }],
                    self_filters: Vec::new(),
                },
                &ConfigOptions::new(),
            )
            .unwrap();

        assert!(
            matches!(propagation.filters.as_slice(), [PushedDown::No]),
            "the filter must not be pushed down, got {:?}",
            propagation.filters
        );
        assert!(
            exec.captured_remote_dyn_filters().is_empty(),
            "no filter may be shipped to the regions of a broadcast stage"
        );
    }

    /// The recursive executor resets the plan of the recursive term before every iteration, so a
    /// broadcast stage inside the term has to adopt the reset build side. Keeping the stage the
    /// plan was built with rebroadcasts the batches and the encoded payload of the first
    /// iteration.
    #[tokio::test]
    async fn merge_scan_broadcast_rebinds_the_build_side_of_every_recursive_iteration() {
        use datafusion::physical_plan::collect;
        use datafusion::physical_plan::filter::FilterExec;
        use datafusion::physical_plan::joins::CrossJoinExec;
        use datafusion::physical_plan::projection::ProjectionExec;
        use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
        use datafusion::physical_plan::work_table::WorkTableExec;
        use datafusion_common::ScalarValue;
        use datafusion_expr::Operator;
        use datafusion_physical_expr::expressions::BinaryExpr;

        use crate::dist_plan::materialize_exec::test_support::IncrementingBuild;

        // `WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT t.n + 1 FROM t, probe WHERE t.n < 3)`.
        let cte_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "n",
            ArrowDataType::Int64,
            false,
        )]));
        let slot_schema = int64_schema(&["slot"]);
        let seed = DfRecordBatch::try_new(
            cte_schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        let (seed_exec, _seed_executions) = CountingBuild::new(vec![seed], cte_schema.clone());
        let static_term: Arc<dyn ExecutionPlan> = seed_exec;

        // The build side of the broadcast is the probe column, so every iteration reads a
        // different value: the number of the execution of the build side.
        let (build, build_executions) = IncrementingBuild::new(slot_schema.arrow_schema().clone());
        let handler = Arc::new(SlotEchoRegionQueryHandler::default());
        let merge_scan = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("catalog", "schema", "table"),
            vec![RegionId::new(1024, 1)],
            MaterializedInput::new(
                Arc::new(DFSchema::try_from(slot_schema.arrow_schema().as_ref().clone()).unwrap()),
                Vec::new(),
            )
            .into_logical_plan(),
            slot_schema.arrow_schema().as_ref(),
            handler.clone(),
            QueryContext::arc(),
            1,
            None,
            false,
        )
        .unwrap()
        .with_broadcast(MergeScanBroadcast::new(Arc::new(MaterializeExec::new(
            build,
        ))));

        let work_table: Arc<dyn ExecutionPlan> =
            Arc::new(WorkTableExec::new("t".to_string(), cte_schema.clone(), None).unwrap());
        let join: Arc<dyn ExecutionPlan> =
            Arc::new(CrossJoinExec::new(work_table, Arc::new(merge_scan)));
        let stop: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("n", 0)),
            Operator::Lt,
            physical_lit(ScalarValue::Int64(Some(3))),
        ));
        let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(stop, join).unwrap());
        let next: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("n", 0)),
                        Operator::Plus,
                        physical_lit(ScalarValue::Int64(Some(1))),
                    )) as Arc<dyn PhysicalExpr>,
                    "n".to_string(),
                )],
                filtered,
            )
            .unwrap(),
        );

        let exec = Arc::new(
            RecursiveQueryExec::try_new(
                "t".to_string(),
                cte_schema.clone(),
                static_term,
                next,
                false,
            )
            .unwrap(),
        );
        let batches = collect(exec, Arc::new(TaskContext::default()))
            .await
            .unwrap();
        assert_eq!(
            vec![1, 2, 3],
            int64_column_values(&batches),
            "the recursive term counts up to the stop predicate"
        );
        assert_eq!(
            3,
            build_executions.load(Ordering::SeqCst),
            "every iteration evaluates the build side again"
        );

        let requests = handler.requests.lock().unwrap();
        assert_eq!(3, requests.len(), "one probe request per iteration");
        for (iteration, request) in requests.iter().enumerate().take(2) {
            let expected = vec![iteration as i64 + 1];
            assert_eq!(
                expected,
                slot_values(&request.plan),
                "iteration {iteration} ships the batches it materialized"
            );
            assert_eq!(
                expected,
                encoded_slot_values(
                    request
                        .prepared_plan
                        .as_ref()
                        .expect("a broadcast stage ships the encoded join")
                ),
                "iteration {iteration} encodes the batches it materialized"
            );
        }
    }

    /// The values of the data slot of a plan.
    fn slot_values(plan: &LogicalPlan) -> Vec<i64> {
        let slot = MaterializedInput::find_slot(plan).expect("the plan carries the data slot");
        int64_column_values(slot.batches())
    }

    /// The values of the first column of arrow batches.
    fn int64_column_values(batches: &[DfRecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("the batches of these tests hold one int64 column")
                    .values()
                    .iter()
                    .copied()
            })
            .collect()
    }

    /// The values of the data slot of an encoded remote plan, as the region server reads them.
    fn encoded_slot_values(prepared: &Bytes) -> Vec<i64> {
        use prost::Message;
        use substrait::substrait_proto_df::proto::plan_rel;
        use substrait::substrait_proto_df::proto::rel::RelType;
        use substrait::substrait_proto_df::proto::{Plan, RelRoot};

        let plan = Plan::decode(prepared.as_ref()).expect("the payload is an encoded plan");
        let relation = plan
            .relations
            .into_iter()
            .next()
            .expect("an encoded plan has a root relation");
        let root = match relation.rel_type.expect("a relation kind") {
            plan_rel::RelType::Root(root) => root,
            plan_rel::RelType::Rel(rel) => RelRoot {
                input: Some(rel),
                names: Vec::new(),
            },
        };
        let rel = root.input.expect("the root relation has an input");
        let Some(RelType::ExtensionLeaf(leaf)) = rel.rel_type else {
            panic!("the probe plan of these tests is a single data slot");
        };
        let detail = leaf.detail.expect("the data slot carries its batches");
        assert_eq!(MaterializedInput::NAME, detail.type_url);
        let batches = MaterializedInput::decode_batches(detail.value.as_ref()).unwrap();
        int64_column_values(&batches)
    }

    /// Echoes the first value of the data slot the frontend shipped and records every request.
    #[derive(Default)]
    struct SlotEchoRegionQueryHandler {
        requests: Mutex<Vec<common_query::request::QueryRequest>>,
    }

    #[async_trait]
    impl RegionQueryHandler for SlotEchoRegionQueryHandler {
        async fn select_target(
            &self,
            _read_preference: ReadPreference,
            _region_id: RegionId,
        ) -> crate::error::Result<crate::region_query::RegionQueryTarget> {
            Ok(test_target(1))
        }

        async fn do_get(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            request: common_query::request::QueryRequest,
        ) -> crate::error::Result<common_recordbatch::SendableRecordBatchStream> {
            let echoed = slot_values(&request.plan);
            self.requests.lock().unwrap().push(request);

            let schema = int64_schema(&["slot"]);
            let batch = record_batch(
                schema.clone(),
                vec![Arc::new(Int64Vector::from_slice(echoed)) as _],
            );
            Ok(Box::pin(TestRecordBatchStream {
                schema,
                batches: vec![Ok(batch)],
                progress: Default::default(),
            }))
        }

        async fn handle_remote_dyn_filter_update(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _update: api::v1::region::RemoteDynFilterUpdate,
        ) -> crate::error::Result<()> {
            unimplemented!("test only")
        }

        async fn handle_remote_dyn_filter_unregister(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _unregister: api::v1::region::RemoteDynFilterUnregister,
        ) -> crate::error::Result<()> {
            unimplemented!("test only")
        }
    }

    #[test]
    fn merge_scan_reports_only_deterministic_plan_bounds() {
        use datafusion::functions_aggregate::expr_fn::count;
        use datafusion_expr::GroupingSet;

        let regions = vec![RegionId::new(1024, 1), RegionId::new(1024, 2)];
        let limited = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i64).alias("col")])
            .unwrap()
            .limit(0, Some(50))
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            merge_scan_statistics(&merge_scan_exec_with_plan(regions.clone(), limited, 10))
                .num_rows,
            Precision::Inexact(100)
        );

        let large_bound = i32::MAX as usize + 1;
        let large_limit = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i64).alias("col")])
            .unwrap()
            .limit(0, Some(large_bound))
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            merge_scan_statistics(&merge_scan_exec_with_plan(
                vec![RegionId::new(1024, 1)],
                large_limit,
                10,
            ))
            .num_rows,
            Precision::Inexact(large_bound)
        );

        let uncapped = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i64).alias("col")])
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            merge_scan_statistics(&merge_scan_exec_with_plan(
                regions.clone(),
                uncapped.clone(),
                10,
            ))
            .num_rows,
            Precision::Absent
        );
        assert_eq!(
            merge_scan_statistics(&merge_scan_exec_with_plan(Vec::new(), uncapped, 10)).num_rows,
            Precision::Inexact(0)
        );

        let global_aggregate = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i64).alias("col")])
            .unwrap()
            .limit(0, Some(0))
            .unwrap()
            .aggregate(Vec::<Expr>::new(), vec![count(lit(1))])
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            merge_scan_statistics(&merge_scan_exec_with_plan(
                regions.clone(),
                global_aggregate,
                10,
            ))
            .num_rows,
            Precision::Inexact(2)
        );

        let grouping_sets = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i64).alias("col")])
            .unwrap()
            .limit(0, Some(50))
            .unwrap()
            .aggregate(
                vec![Expr::GroupingSet(GroupingSet::GroupingSets(vec![
                    vec![],
                    vec![col("col")],
                ]))],
                Vec::<Expr>::new(),
            )
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            merge_scan_statistics(&merge_scan_exec_with_plan(regions, grouping_sets, 10)).num_rows,
            Precision::Absent
        );
    }

    #[test]
    fn sub_stage_metrics_are_sorted_by_region_id() {
        let exec = merge_scan_exec_with_sorted_input(0, 1);
        let higher_region = RegionId::new(1024, 2);
        let lower_region = RegionId::new(1024, 1);
        let higher_metrics = RecordBatchMetrics {
            plan_metrics: vec![PlanMetrics {
                plan: "higher region".to_string(),
                plan_name: "higher region".to_string(),
                level: 0,
                metrics: Vec::new(),
                native: None,
                estimated_rows: None,
            }],
            ..Default::default()
        };
        let lower_metrics = RecordBatchMetrics {
            plan_metrics: vec![PlanMetrics {
                plan: "lower region".to_string(),
                plan_name: "lower region".to_string(),
                level: 0,
                metrics: Vec::new(),
                native: None,
                estimated_rows: None,
            }],
            ..Default::default()
        };

        let mut sub_stage_metrics = exec.sub_stage_metrics.lock().unwrap();
        sub_stage_metrics.insert(higher_region, Arc::new(higher_metrics));
        sub_stage_metrics.insert(lower_region, Arc::new(lower_metrics));
        drop(sub_stage_metrics);

        let metrics = exec.sub_stage_metrics();
        let plans: Vec<_> = metrics
            .iter()
            .map(|metrics| metrics.plan_metrics[0].plan.as_str())
            .collect();

        assert_eq!(plans, ["lower region", "higher region"]);
    }

    #[test]
    fn remote_dyn_filter_producer_registration_defers_subscriber_registration() {
        let registry_manager = Arc::new(DynFilterRegistryManager::default());
        let query_ctx = QueryContext::arc();
        let query_id = query_ctx
            .remote_query_id_value()
            .expect("query context must have remote query id");
        let lease = registry_manager.acquire_lease(query_id);
        let region_id = RegionId::new(1024, 7);
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("host", 0)) as Arc<_>],
            physical_lit(true) as _,
        )) as Arc<dyn datafusion_physical_expr::PhysicalExpr>;
        let captured = capture_remote_dyn_filters_for_pushdown(
            RemoteDynFilterProducerId::new(42),
            0,
            &[],
            vec![dyn_filter],
        );
        assert_eq!(captured.captured_dyn_filters.len(), 1);

        register_remote_dyn_filters_for_region(Some(&lease), &captured.captured_dyn_filters);
        let region_query_ctx = query_context_with_refreshed_initial_dyn_filter_regs(
            &query_ctx,
            region_id,
            &captured.captured_dyn_filters,
        );

        let entries = lease.registry().entries();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].subscribers().is_empty());
        assert!(
            !entries[0].fanout_started_for_test(),
            "fanout must start only after do_get succeeds"
        );
        assert!(
            region_query_ctx
                .extension(INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY)
                .is_some(),
            "initial RDF registrations must be present in the do_get query context"
        );
    }

    /// The first error of a merge scan whose only region fails `do_get` with `status_code`.
    async fn first_error_of_a_failed_do_get(
        handler: Arc<FailingRegionQueryHandler>,
        broadcast: bool,
    ) -> common_recordbatch::error::Error {
        let query_ctx = QueryContext::arc();
        let state = Arc::new(QueryEngineState::new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            None,
            Some(handler.clone()),
            None,
            None,
            None,
            false,
            Plugins::default(),
            QueryOptions::default(),
        ));
        let task_ctx = task_context_with_engine_state(state, query_ctx.clone());

        let slot_schema = int64_schema(&["a", "b"]);
        let slot = MaterializedInput::new(
            Arc::new(DFSchema::try_from(slot_schema.arrow_schema().as_ref().clone()).unwrap()),
            Vec::new(),
        );
        let remote_plan = slot.into_logical_plan();
        let mut exec = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("catalog", "schema", "table"),
            vec![RegionId::new(1024, 1)],
            remote_plan,
            slot_schema.arrow_schema().as_ref(),
            handler,
            query_ctx,
            1,
            None,
            false,
        )
        .unwrap();
        if broadcast {
            let build_batch = record_batch(
                slot_schema.clone(),
                vec![
                    Arc::new(Int64Vector::from_slice([1, 2])) as _,
                    Arc::new(Int64Vector::from_slice([3, 4])) as _,
                ],
            );
            let (build, _) = CountingBuild::new(
                vec![build_batch.into_df_record_batch()],
                slot_schema.arrow_schema().clone(),
            );
            exec = exec.with_broadcast(MergeScanBroadcast::new(Arc::new(MaterializeExec::new(
                build,
            ))));
        }

        let mut stream = common_recordbatch::adapter::RecordBatchStreamAdapter::try_new(
            exec.to_stream(task_ctx, 0).unwrap(),
        )
        .unwrap();
        stream.next().await.unwrap().unwrap_err()
    }

    /// A broadcast stage falls back to the plan without the build side only when the region could
    /// not decode the payload, which is the only failure decoding reports here (`Unexpected`). A
    /// region that fails for a reason of its own is not replayed: the plan without the build side
    /// would reach the same region and replay the whole query against a failing datanode.
    #[tokio::test]
    async fn failed_do_get_carries_the_marker_only_for_a_payload_it_cannot_decode() {
        let error = first_error_of_a_failed_do_get(
            Arc::new(FailingRegionQueryHandler::with_status_code(
                StatusCode::Unexpected,
            )),
            true,
        )
        .await;
        assert!(
            BroadcastMaterializeError::is_in_chain(&error),
            "a region that cannot decode the payload must fall back, got: {error}"
        );

        for status_code in [StatusCode::RequestOutdated, StatusCode::RegionBusy] {
            let error = first_error_of_a_failed_do_get(
                Arc::new(FailingRegionQueryHandler::with_status_code(status_code)),
                true,
            )
            .await;
            assert!(
                !BroadcastMaterializeError::is_in_chain(&error),
                "a {status_code:?} failure of a region must not replay the query, got: {error}"
            );
            assert_eq!(error.status_code(), status_code);
        }

        let error = first_error_of_a_failed_do_get(
            Arc::new(FailingRegionQueryHandler::with_status_code(
                StatusCode::Unexpected,
            )),
            false,
        )
        .await;
        assert!(
            !BroadcastMaterializeError::is_in_chain(&error),
            "a stage without a build side has nothing to fall back to, got: {error}"
        );
        assert_eq!(error.status_code(), StatusCode::Unexpected);
    }

    #[tokio::test]
    async fn failed_do_get_preserves_status_code_and_rolls_back_subscriber() {
        let handler = Arc::new(FailingRegionQueryHandler::default());
        let query_ctx = QueryContext::arc();
        let state = Arc::new(QueryEngineState::new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            None,
            Some(handler.clone()),
            None,
            None,
            None,
            false,
            Plugins::default(),
            QueryOptions::default(),
        ));
        let lease = state
            .acquire_remote_dyn_filter_registry_lease(&query_ctx)
            .unwrap();
        handler.set_registry(lease.registry_arc_for_test());
        let task_ctx = task_context_with_engine_state(state, query_ctx.clone());
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i32).alias("col1")])
            .unwrap()
            .build()
            .unwrap();
        let schema = plan.schema().as_arrow().clone();
        let exec = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("catalog", "schema", "table"),
            vec![RegionId::new(1024, 1)],
            plan,
            &schema,
            handler.clone(),
            query_ctx,
            1,
            Some(RemoteDynFilterProducerId::new(42)),
            false,
        )
        .unwrap();
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("host", 0)) as Arc<_>],
            physical_lit(true) as _,
        )) as Arc<dyn datafusion_physical_expr::PhysicalExpr>;
        exec.handle_child_pushdown_result(
            FilterPushdownPhase::Post,
            ChildPushdownResult {
                parent_filters: vec![ChildFilterPushdownResult {
                    filter: dyn_filter,
                    child_results: vec![PushedDown::Yes],
                }],
                self_filters: Vec::new(),
            },
            &ConfigOptions::new(),
        )
        .unwrap();

        let mut stream = common_recordbatch::adapter::RecordBatchStreamAdapter::try_new(
            exec.to_stream(task_ctx, 0).unwrap(),
        )
        .unwrap();
        let error = stream.next().await.unwrap().unwrap_err();
        assert_eq!(error.status_code(), StatusCode::RequestOutdated);
        assert_eq!(handler.do_get_calls.load(Ordering::SeqCst), 1);
        assert!(handler.saw_subscriber.load(Ordering::SeqCst));

        let entries = lease.registry().entries();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].subscribers().is_empty());
        assert!(!entries[0].fanout_started_for_test());
    }

    async fn stale_route_fixture() -> (RegionId, RouteLayout, Arc<QueryEngineState>, RecordBatch) {
        let table_id = 1024;
        let region_id = RegionId::new(table_id, 1);
        let mut routes = vec![route_partition(table_id, 1, None)];
        let layout = RouteLayout::new(table_id, table_id, &routes);
        let (state, _, backend) = route_query_engine_state(table_id, routes.clone()).await;
        let manager = state.partition_rule_manager().unwrap().clone();

        // Prime the cache, then move the leader without notifying the frontend.
        let old_peer = manager.find_region_leader(region_id).await.unwrap();
        assert_eq!(old_peer.id, 1);
        routes[0].leader_peer = Some(test_target(2).peer().clone());
        put_route(&backend, table_id, routes).await;

        let batch = record_batch(
            int64_schema(&["a", "b"]),
            vec![
                Arc::new(Int64Vector::from_slice([11])) as _,
                Arc::new(Int64Vector::from_slice([12])) as _,
            ],
        );
        (region_id, layout, state, batch)
    }

    #[tokio::test]
    async fn stale_do_get_refreshes_cached_leader() {
        let (region_id, layout, state, batch) = stale_route_fixture().await;
        let handler = Arc::new(TestRegionQueryHandler {
            routing: Some(TestRouting {
                manager: state.partition_rule_manager().unwrap().clone(),
                missing_peer: 1,
                targets: Mutex::default(),
            }),
            ..TestRegionQueryHandler::new([(region_id, batch)])
        });
        let exec = merge_scan_exec_with_handler(
            vec![region_id],
            expected_int64_schema(),
            handler.clone(),
            1,
        )
        .with_route_layout(layout);
        let ctx = task_context_with_engine_state(state, QueryContext::arc());
        let batches = exec
            .execute(0, ctx)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let routing = handler.routing.as_ref().unwrap();
        assert_eq!(*routing.targets.lock().unwrap(), [1, 2]);
        assert_eq!(batches.len(), 1);
        assert_int64_batch(&batches[0], (11, 12));
    }

    #[tokio::test]
    async fn stream_retry_keeps_the_route_and_stops_after_an_empty_batch() {
        // The OSS common-session crate only defines Leader. The enterprise
        // workspace supplies the follower preference for the same query tests.
        let mut cases = vec![(ReadPreference::Leader, false)];
        if let Ok(follower) = "follower".parse::<ReadPreference>() {
            cases.extend([(follower, false), (follower, true)]);
        }
        for (preference, emit_empty) in cases {
            let (region_id, layout, state, batch) = stale_route_fixture().await;
            let mut batches = Vec::new();
            if emit_empty {
                batches.push(Ok(RecordBatch::new_empty(batch.schema.clone())));
            }
            let cause =
                MockError::new(StatusCode::RegionNotReady).with_retry_hint(RetryHint::Retryable);
            batches.push(Err(
                common_recordbatch::error::ExternalSnafu.into_error(BoxedError::new(cause))
            ));
            let handler = Arc::new(TestRegionQueryHandler {
                routing: Some(TestRouting {
                    manager: state.partition_rule_manager().unwrap().clone(),
                    missing_peer: 2,
                    targets: Mutex::default(),
                }),
                first_stream: Mutex::new(Some(TestRecordBatchStream {
                    schema: batch.schema.clone(),
                    batches,
                    progress: Default::default(),
                })),
                ..TestRegionQueryHandler::new([(region_id, batch)])
            });
            let exec = merge_scan_exec_with_handler(
                vec![region_id],
                expected_int64_schema(),
                handler.clone(),
                1,
            )
            .with_route_layout(layout);
            exec.query_ctx.set_read_preference(preference);
            let ctx = task_context_with_engine_state(state, exec.query_ctx.clone());
            let mut stream = exec.execute(0, ctx).unwrap();
            let routing = handler.routing.as_ref().unwrap();
            if emit_empty {
                assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 0);
            }
            if preference == ReadPreference::Leader || emit_empty {
                assert!(stream.next().await.unwrap().is_err());
                assert_eq!(*routing.targets.lock().unwrap(), [1]);
            } else {
                assert_int64_batch(&stream.next().await.unwrap().unwrap(), (11, 12));
                assert!(stream.next().await.is_none());
                assert_eq!(*routing.targets.lock().unwrap(), [1, 1]);
            }
        }
    }

    #[tokio::test]
    async fn verbose_merge_scan_counts_an_empty_batch_once_after_route_refresh() {
        let (region_id, layout, state, batch) = stale_route_fixture().await;
        let cause = MockError::new(StatusCode::RegionNotReady)
            .with_retry_hint(RetryHint::RetryAfterRouteRefresh);
        let mut handler = TestRegionQueryHandler {
            routing: Some(TestRouting {
                manager: state.partition_rule_manager().unwrap().clone(),
                missing_peer: 0,
                targets: Mutex::default(),
            }),
            first_stream: Mutex::new(Some(TestRecordBatchStream {
                schema: batch.schema.clone(),
                batches: vec![Err(
                    common_recordbatch::error::ExternalSnafu.into_error(BoxedError::new(cause))
                )],
                progress: Default::default(),
            })),
            ..TestRegionQueryHandler::new([(region_id, RecordBatch::new_empty(batch.schema))])
        };
        // A second poll of the successful stream would reveal a plan and block.
        let progress = &mut handler.responses.get_mut(&region_id).unwrap().progress;
        progress.tail = Some(remote_metrics("UnreadExec", 0));
        progress.pending = true;
        let handler = Arc::new(handler);
        let scan = merge_scan_exec_with_handler(
            vec![region_id],
            expected_int64_schema(),
            handler.clone(),
            1,
        )
        .with_route_layout(layout);
        scan.query_ctx.set_explain_verbose(true);
        let ctx = task_context_with_engine_state(state, scan.query_ctx.clone());
        let mut stream = scan.execute(0, ctx).unwrap();
        let batch = time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("a zero-row batch must be yielded without waiting for metrics")
            .unwrap()
            .unwrap();
        assert_eq!(batch.num_rows(), 0);
        drop(stream);

        let routing = handler.routing.as_ref().unwrap();
        assert_eq!(*routing.targets.lock().unwrap(), [1, 2]);
        // The new leader must receive the same pre-batch metrics capability.
        for request in handler.requests.lock().unwrap().iter() {
            let header = request.header.as_ref().unwrap();
            let ctx = header.query_context.as_ref().unwrap();
            assert_eq!(
                ctx.extensions[SUPPORT_FLIGHT_METRICS_BEFORE_BATCH_EXTENSION_KEY],
                scan.query_ctx.remote_query_id().unwrap()
            );
        }
        assert!(matches!(
            scan.analyze_regions(true).as_slice(),
            [RemotePlan::Unavailable(id)] if *id == region_id
        ));
        assert!(scan.sub_stage_metrics().is_empty());
    }

    #[tokio::test]
    async fn stale_target_retries_once_only_before_the_first_batch() {
        let region_id = RegionId::new(1024, 1);
        let routes = vec![route_partition(1024, 1, None)];
        let layout = RouteLayout::new(1024, 1024, &routes);
        let (state, _, _) = route_query_engine_state(1024, routes).await;
        for (emit_first, hint, attempts) in [
            (false, RetryHint::RetryAfterRouteRefresh, 2),
            (true, RetryHint::RetryAfterRouteRefresh, 1),
            (false, RetryHint::NonRetryable, 1),
        ] {
            let schema = int64_schema(&["a", "b"]);
            let mut batches = Vec::new();
            if emit_first {
                batches.push(Ok(record_batch(
                    schema.clone(),
                    vec![
                        Arc::new(Int64Vector::from_slice([11])) as _,
                        Arc::new(Int64Vector::from_slice([12])) as _,
                    ],
                )));
            }
            let cause = MockError::new(StatusCode::RegionNotReady).with_retry_hint(hint);
            batches.push(Err(
                common_recordbatch::error::ExternalSnafu.into_error(BoxedError::new(cause))
            ));
            let handler = Arc::new(TestRegionQueryHandler::with_responses([(
                region_id, schema, batches,
            )]));
            let exec = merge_scan_exec_with_handler(
                vec![region_id],
                expected_int64_schema(),
                handler.clone(),
                1,
            )
            .with_route_layout(layout.clone());
            let ctx = task_context_with_engine_state(state.clone(), QueryContext::arc());
            let mut stream = exec.execute(0, ctx).unwrap();
            if emit_first {
                assert_int64_batch(&stream.next().await.unwrap().unwrap(), (11, 12));
            }
            assert!(stream.next().await.unwrap().is_err());
            assert_eq!(handler.requests.lock().unwrap().len(), attempts);
        }
    }

    #[tokio::test]
    async fn repartitioned_merge_scan_later_stream_error_preserves_status_code() {
        let region_id = RegionId::new(1024, 1);
        let handler = Arc::new(TestRegionQueryHandler::with_responses(vec![(
            region_id,
            int64_schema(&["a", "b"]),
            vec![Err(common_recordbatch::error::ExternalSnafu.into_error(
                BoxedError::new(PlainError::new(
                    "neutral stream error".to_string(),
                    StatusCode::RequestOutdated,
                )),
            ))],
        )]));
        let merge_scan = Arc::new(merge_scan_exec_with_handler(
            vec![region_id],
            expected_int64_schema(),
            handler,
            1,
        ));
        let repartition =
            RepartitionExec::try_new(merge_scan, Partitioning::RoundRobinBatch(2)).unwrap();
        assert_eq!(
            repartition
                .properties()
                .output_partitioning()
                .partition_count(),
            2
        );

        let mut stream = common_recordbatch::adapter::RecordBatchStreamAdapter::try_new(
            repartition
                .execute(0, Arc::new(TaskContext::default()))
                .unwrap(),
        )
        .unwrap();

        let error = stream.next().await.unwrap().unwrap_err();
        assert_eq!(error.status_code(), StatusCode::RequestOutdated);
    }

    #[tokio::test]
    async fn aborting_pending_do_get_poll_rolls_back_subscriber_without_starting_fanout() {
        let handler = Arc::new(PendingDoGetHandler::default());
        let query_ctx = QueryContext::arc();
        let state = query_engine_state(handler.clone());
        let lease = state
            .acquire_remote_dyn_filter_registry_lease(&query_ctx)
            .unwrap();
        let exec = remote_dyn_filter_test_exec(handler.clone(), query_ctx.clone());
        install_remote_dyn_filter(&exec);
        let stream = exec
            .to_stream(task_context_with_engine_state(state, query_ctx), 0)
            .unwrap();

        let poll = tokio::spawn(async move {
            let mut stream = stream;
            stream.next().await
        });
        handler.do_get_entered.notified().await;
        let entries = lease.registry().entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].subscribers().len(), 1);
        assert!(!entries[0].fanout_started_for_test());

        poll.abort();
        assert!(poll.await.unwrap_err().is_cancelled());

        assert!(entries[0].subscribers().is_empty());
        assert!(!entries[0].fanout_started_for_test());
    }

    #[tokio::test]
    async fn failed_do_get_preserves_preexisting_duplicate_subscriber() {
        let handler = Arc::new(FailingRegionQueryHandler::default());
        let query_ctx = QueryContext::arc();
        let state = query_engine_state(handler.clone());
        let lease = state
            .acquire_remote_dyn_filter_registry_lease(&query_ctx)
            .unwrap();
        let exec = remote_dyn_filter_test_exec(handler.clone(), query_ctx.clone());
        install_remote_dyn_filter(&exec);

        register_remote_dyn_filters_for_region(Some(&lease), &exec.captured_remote_dyn_filters());
        let entry = lease.registry().entries().pop().unwrap();
        let subscriber = Subscriber::new(RegionId::new(1024, 1), test_target(1));
        assert!(matches!(
            lease
                .registry()
                .register_subscriber(entry.filter_id(), subscriber.clone()),
            crate::dist_plan::SubscriberRegistration::Added
        ));

        let mut stream = exec
            .to_stream(task_context_with_engine_state(state, query_ctx), 0)
            .unwrap();
        assert!(stream.next().await.unwrap().is_err());

        assert_eq!(entry.subscribers(), vec![subscriber]);
        assert!(!entry.fanout_started_for_test());
    }

    #[tokio::test]
    async fn failed_target_selection_registers_no_subscriber_or_fanout() {
        let handler = Arc::new(SelectTargetErrorHandler::default());
        let query_ctx = QueryContext::arc();
        let state = query_engine_state(handler.clone());
        let lease = state
            .acquire_remote_dyn_filter_registry_lease(&query_ctx)
            .unwrap();
        let exec = remote_dyn_filter_test_exec(handler.clone(), query_ctx.clone());
        install_remote_dyn_filter(&exec);

        let mut stream = exec
            .to_stream(task_context_with_engine_state(state, query_ctx), 0)
            .unwrap();
        assert!(stream.next().await.unwrap().is_err());

        assert_eq!(handler.select_target_calls.load(Ordering::SeqCst), 1);
        assert_eq!(handler.do_get_calls.load(Ordering::SeqCst), 0);
        let entries = lease.registry().entries();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].subscribers().is_empty());
        assert!(!entries[0].fanout_started_for_test());
    }

    #[tokio::test]
    async fn frozen_target_is_reused_for_do_get_update_and_unregister() {
        check_filter_targets(false).await;
    }

    #[tokio::test]
    async fn stale_stream_retires_only_the_old_filter_target() {
        tokio::time::timeout(Duration::from_secs(10), check_filter_targets(true))
            .await
            .unwrap();
    }

    async fn check_filter_targets(retry: bool) {
        let (first_update_entered_tx, first_update_entered_rx) = oneshot::channel();
        let (release_first_update_tx, release_first_update_rx) = oneshot::channel();
        let (second_update_entered_tx, second_update_entered_rx) = oneshot::channel();
        let (release_second_update_tx, release_second_update_rx) = oneshot::channel();
        let (unregister_tx, unregister_rx) = oneshot::channel();
        let mut handler = RoutingRegionQueryHandler::new(
            first_update_entered_tx,
            release_first_update_rx,
            second_update_entered_tx,
            release_second_update_rx,
            unregister_tx,
        );
        handler.fail_first_stream = retry;
        let handler = Arc::new(handler);
        let query_ctx = QueryContext::arc();
        let routes = vec![route_partition(1024, 1, None)];
        let layout = RouteLayout::new(1024, 1024, &routes);
        let (state, _, _) = route_query_engine_state(1024, routes).await;
        let lease = state
            .acquire_remote_dyn_filter_registry_lease(&query_ctx)
            .unwrap();
        let exec = remote_dyn_filter_test_exec(handler.clone(), query_ctx.clone())
            .with_route_layout(layout);
        let dyn_filter = install_remote_dyn_filter(&exec);

        let stream = exec
            .to_stream(task_context_with_engine_state(state, query_ctx), 0)
            .unwrap();
        let poll = tokio::spawn(async move {
            let mut stream = stream;
            stream.next().await
        });
        handler.do_get_entered.notified().await;
        let targets = if retry { vec![1, 2] } else { vec![1] };
        assert_eq!(handler.do_get_targets(), targets);

        let active = if retry { 2 } else { 1 };
        let entries = lease.registry().entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].subscribers(),
            vec![Subscriber::new(RegionId::new(1024, 1), test_target(active))]
        );
        first_update_entered_rx.await.unwrap();
        dyn_filter.update(physical_lit(false) as _).unwrap();
        release_first_update_tx.send(()).unwrap();
        second_update_entered_rx.await.unwrap();
        // An update already in flight when the first stream failed may finish.
        let updates = handler.update_targets();
        assert_eq!(updates.len(), 2);
        assert_eq!(updates[1], active);
        assert!(targets.contains(&updates[0]));

        poll.abort();
        assert!(poll.await.unwrap_err().is_cancelled());
        drop(exec);
        drop(dyn_filter);
        release_second_update_tx.send(()).unwrap();
        unregister_rx.await.unwrap();
        let mut unregistered = handler.unregister_targets();
        unregistered.sort_unstable();
        assert_eq!(unregistered, targets);
        drop(lease);
    }

    #[tokio::test]
    async fn immediate_eof_do_get_receives_refreshed_remote_dyn_filter_snapshot() {
        let handler = Arc::new(ImmediateEofRegionQueryHandler::default());
        let query_ctx = QueryContext::arc();
        let state = query_engine_state(handler.clone());
        let exec = remote_dyn_filter_test_exec(handler.clone(), query_ctx.clone());
        let dyn_filter = install_remote_dyn_filter(&exec);
        dyn_filter.update(physical_lit(false) as _).unwrap();

        let mut stream = exec
            .to_stream(task_context_with_engine_state(state, query_ctx), 0)
            .unwrap();
        assert!(stream.next().await.is_none());

        let registrations = handler.registrations();
        assert_eq!(registrations.regs.len(), 1);
        let snapshot = registrations.regs[0].initial_snapshot.as_ref().unwrap();
        assert!(snapshot.generation > 0);
        assert!(!snapshot.is_complete);
        assert_eq!(
            snapshot
                .payload
                .decode_datafusion_expr(
                    &TaskContext::default(),
                    &ArrowSchema::new(vec![arrow_schema::Field::new(
                        "host",
                        arrow_schema::DataType::Boolean,
                        false,
                    )]),
                    common_query::request::REMOTE_DYN_FILTER_PAYLOAD_MAX_BYTES,
                )
                .unwrap()
                .to_string(),
            "false"
        );
    }

    #[test]
    fn remote_dyn_filter_registry_cleanup_waits_for_last_query_scoped_stream_drop() {
        let registry_manager = Arc::new(DynFilterRegistryManager::default());
        let query_id = test_query_id(1);

        let first = registry_manager.acquire_lease(query_id);
        let second = registry_manager.acquire_lease(query_id);

        drop(first);
        assert_eq!(registry_manager.registry_count(), 1);

        drop(second);
        assert_eq!(registry_manager.registry_count(), 0);
    }

    struct TestRegionResponse {
        advertised_schema: Arc<Schema>,
        batches: Vec<common_recordbatch::error::Result<RecordBatch>>,
        progress: TestProgress,
    }

    struct TestRouting {
        manager: PartitionRuleManagerRef,
        missing_peer: u64,
        targets: Mutex<Vec<u64>>,
    }

    #[derive(Default)]
    struct TestRegionQueryHandler {
        first_stream: Mutex<Option<TestRecordBatchStream>>,
        routing: Option<TestRouting>,
        responses: HashMap<RegionId, TestRegionResponse>,
        do_get_delay: Duration,
        requests: Mutex<Vec<common_query::request::QueryRequest>>,
    }

    impl TestRegionQueryHandler {
        fn new(responses: impl IntoIterator<Item = (RegionId, RecordBatch)>) -> Self {
            let responses = responses
                .into_iter()
                .map(|(region_id, batch)| {
                    (
                        region_id,
                        TestRegionResponse {
                            advertised_schema: batch.schema.clone(),
                            batches: vec![Ok(batch)],
                            progress: Default::default(),
                        },
                    )
                })
                .collect();
            Self {
                responses,
                ..Default::default()
            }
        }

        fn with_responses(
            responses: impl IntoIterator<
                Item = (
                    RegionId,
                    Arc<Schema>,
                    Vec<common_recordbatch::error::Result<RecordBatch>>,
                ),
            >,
        ) -> Self {
            let responses = responses
                .into_iter()
                .map(|(region_id, advertised_schema, batches)| {
                    (
                        region_id,
                        TestRegionResponse {
                            advertised_schema,
                            batches,
                            progress: Default::default(),
                        },
                    )
                })
                .collect();
            Self {
                responses,
                ..Default::default()
            }
        }
    }

    #[derive(Clone, Default)]
    struct TestProgress {
        metrics: Option<RecordBatchMetrics>,
        tail: Option<RecordBatchMetrics>,
        pending: bool,
        dropped: Option<Arc<Notify>>,
    }

    struct TestRecordBatchStream {
        schema: Arc<Schema>,
        batches: Vec<common_recordbatch::error::Result<RecordBatch>>,
        progress: TestProgress,
    }

    impl Drop for TestRecordBatchStream {
        fn drop(&mut self) {
            if let Some(notify) = &self.progress.dropped {
                notify.notify_one();
            }
        }
    }

    impl Stream for TestRecordBatchStream {
        type Item = common_recordbatch::error::Result<RecordBatch>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if !self.batches.is_empty() {
                return Poll::Ready(Some(self.batches.remove(0)));
            }
            if let Some(metrics) = self.progress.tail.take() {
                self.progress.metrics = Some(metrics);
            }
            if self.progress.pending {
                return Poll::Pending;
            }
            Poll::Ready(None)
        }
    }

    impl RecordBatchStream for TestRecordBatchStream {
        fn schema(&self) -> Arc<Schema> {
            self.schema.clone()
        }

        fn output_ordering(&self) -> Option<&[common_recordbatch::OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<RecordBatchMetrics> {
            self.progress.metrics.clone()
        }
    }

    struct FailingRegionQueryHandler {
        do_get_calls: AtomicUsize,
        saw_subscriber: std::sync::atomic::AtomicBool,
        registry: std::sync::Mutex<Option<Arc<crate::dist_plan::QueryDynFilterRegistry>>>,
        do_get_status_code: StatusCode,
    }

    impl Default for FailingRegionQueryHandler {
        fn default() -> Self {
            Self::with_status_code(StatusCode::RequestOutdated)
        }
    }

    impl FailingRegionQueryHandler {
        fn with_status_code(do_get_status_code: StatusCode) -> Self {
            Self {
                do_get_calls: AtomicUsize::new(0),
                saw_subscriber: std::sync::atomic::AtomicBool::new(false),
                registry: std::sync::Mutex::new(None),
                do_get_status_code,
            }
        }

        fn set_registry(&self, registry: Arc<crate::dist_plan::QueryDynFilterRegistry>) {
            *self.registry.lock().unwrap() = Some(registry);
        }
    }

    #[async_trait]
    impl RegionQueryHandler for FailingRegionQueryHandler {
        async fn select_target(
            &self,
            _read_preference: ReadPreference,
            _region_id: RegionId,
        ) -> crate::error::Result<crate::region_query::RegionQueryTarget> {
            Ok(test_target(1))
        }

        async fn do_get(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _request: common_query::request::QueryRequest,
        ) -> crate::error::Result<common_recordbatch::SendableRecordBatchStream> {
            self.do_get_calls.fetch_add(1, Ordering::SeqCst);
            self.saw_subscriber.store(
                self.registry
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|registry| {
                        registry
                            .entries()
                            .iter()
                            .any(|entry| !entry.subscribers().is_empty())
                    }),
                Ordering::SeqCst,
            );
            Err(crate::error::Error::QueryExecution {
                source: BoxedError::new(PlainError::new(
                    "neutral do_get error".to_string(),
                    self.do_get_status_code,
                )),
                location: snafu::Location::default(),
            })
        }

        async fn handle_remote_dyn_filter_update(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _update: api::v1::region::RemoteDynFilterUpdate,
        ) -> crate::error::Result<()> {
            unimplemented!("test only")
        }

        async fn handle_remote_dyn_filter_unregister(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _unregister: api::v1::region::RemoteDynFilterUnregister,
        ) -> crate::error::Result<()> {
            unimplemented!("test only")
        }
    }

    #[derive(Default)]
    struct PendingDoGetHandler {
        do_get_entered: Notify,
        never_complete: Notify,
    }

    #[async_trait]
    impl RegionQueryHandler for PendingDoGetHandler {
        async fn select_target(
            &self,
            _read_preference: ReadPreference,
            _region_id: RegionId,
        ) -> crate::error::Result<crate::region_query::RegionQueryTarget> {
            Ok(test_target(1))
        }

        async fn do_get(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _request: common_query::request::QueryRequest,
        ) -> crate::error::Result<common_recordbatch::SendableRecordBatchStream> {
            self.do_get_entered.notify_one();
            self.never_complete.notified().await;
            unreachable!("the test aborts the pending do_get future")
        }

        async fn handle_remote_dyn_filter_update(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _update: api::v1::region::RemoteDynFilterUpdate,
        ) -> crate::error::Result<()> {
            unreachable!("fanout must not start while do_get is pending")
        }

        async fn handle_remote_dyn_filter_unregister(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _unregister: api::v1::region::RemoteDynFilterUnregister,
        ) -> crate::error::Result<()> {
            unreachable!("fanout must not start while do_get is pending")
        }
    }

    #[derive(Default)]
    struct SelectTargetErrorHandler {
        select_target_calls: AtomicUsize,
        do_get_calls: AtomicUsize,
    }

    #[async_trait]
    impl RegionQueryHandler for SelectTargetErrorHandler {
        async fn select_target(
            &self,
            _read_preference: ReadPreference,
            _region_id: RegionId,
        ) -> crate::error::Result<crate::region_query::RegionQueryTarget> {
            self.select_target_calls.fetch_add(1, Ordering::SeqCst);
            crate::error::UnimplementedSnafu {
                operation: "test target selection failure",
            }
            .fail()
        }

        async fn do_get(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _request: common_query::request::QueryRequest,
        ) -> crate::error::Result<common_recordbatch::SendableRecordBatchStream> {
            self.do_get_calls.fetch_add(1, Ordering::SeqCst);
            unreachable!("do_get must not run after select_target fails")
        }

        async fn handle_remote_dyn_filter_update(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _update: api::v1::region::RemoteDynFilterUpdate,
        ) -> crate::error::Result<()> {
            unreachable!("fanout must not start after select_target fails")
        }

        async fn handle_remote_dyn_filter_unregister(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _unregister: api::v1::region::RemoteDynFilterUnregister,
        ) -> crate::error::Result<()> {
            unreachable!("fanout must not start after select_target fails")
        }
    }

    struct RoutingRegionQueryHandler {
        fail_first_stream: bool,
        route: Mutex<crate::region_query::RegionQueryTarget>,
        do_get_entered: Notify,
        do_get_targets: Mutex<Vec<u64>>,
        update_targets: Mutex<Vec<u64>>,
        unregister_targets: Mutex<Vec<u64>>,
        update_calls: AtomicUsize,
        first_update_entered_tx: Mutex<Option<oneshot::Sender<()>>>,
        release_first_update_rx: Mutex<Option<oneshot::Receiver<()>>>,
        second_update_entered_tx: Mutex<Option<oneshot::Sender<()>>>,
        release_second_update_rx: Mutex<Option<oneshot::Receiver<()>>>,
        unregister_tx: Mutex<Option<oneshot::Sender<()>>>,
    }

    impl RoutingRegionQueryHandler {
        fn new(
            first_update_entered_tx: oneshot::Sender<()>,
            release_first_update_rx: oneshot::Receiver<()>,
            second_update_entered_tx: oneshot::Sender<()>,
            release_second_update_rx: oneshot::Receiver<()>,
            unregister_tx: oneshot::Sender<()>,
        ) -> Self {
            Self {
                fail_first_stream: false,
                route: Mutex::new(test_target(1)),
                do_get_entered: Notify::new(),
                do_get_targets: Mutex::new(Vec::new()),
                update_targets: Mutex::new(Vec::new()),
                unregister_targets: Mutex::new(Vec::new()),
                update_calls: AtomicUsize::new(0),
                first_update_entered_tx: Mutex::new(Some(first_update_entered_tx)),
                release_first_update_rx: Mutex::new(Some(release_first_update_rx)),
                second_update_entered_tx: Mutex::new(Some(second_update_entered_tx)),
                release_second_update_rx: Mutex::new(Some(release_second_update_rx)),
                unregister_tx: Mutex::new(Some(unregister_tx)),
            }
        }

        fn do_get_targets(&self) -> Vec<u64> {
            self.do_get_targets.lock().unwrap().clone()
        }

        fn update_targets(&self) -> Vec<u64> {
            self.update_targets.lock().unwrap().clone()
        }

        fn unregister_targets(&self) -> Vec<u64> {
            self.unregister_targets.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl RegionQueryHandler for RoutingRegionQueryHandler {
        async fn select_target(
            &self,
            _read_preference: ReadPreference,
            _region_id: RegionId,
        ) -> crate::error::Result<crate::region_query::RegionQueryTarget> {
            let mut route = self.route.lock().unwrap();
            let target = route.clone();
            *route = test_target(2);
            Ok(target)
        }

        async fn do_get(
            &self,
            target: &crate::region_query::RegionQueryTarget,
            request: common_query::request::QueryRequest,
        ) -> crate::error::Result<common_recordbatch::SendableRecordBatchStream> {
            self.do_get_targets.lock().unwrap().push(target.peer().id);
            if self.fail_first_stream && target.peer().id == 1 {
                let cause = MockError::new(StatusCode::RegionNotReady)
                    .with_retry_hint(RetryHint::RetryAfterRouteRefresh);
                return Ok(Box::pin(TestRecordBatchStream {
                    schema: empty_record_batch_stream(&request).schema(),
                    batches: vec![Err(
                        common_recordbatch::error::ExternalSnafu.into_error(BoxedError::new(cause))
                    )],
                    progress: Default::default(),
                }));
            }
            self.do_get_entered.notify_one();
            Ok(pending_record_batch_stream(&request))
        }

        async fn handle_remote_dyn_filter_update(
            &self,
            target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _update: api::v1::region::RemoteDynFilterUpdate,
        ) -> crate::error::Result<()> {
            self.update_targets.lock().unwrap().push(target.peer().id);
            match self.update_calls.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    if let Some(tx) = self.first_update_entered_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let release = { self.release_first_update_rx.lock().unwrap().take() };
                    if let Some(release) = release {
                        let _ = release.await;
                    }
                }
                1 => {
                    if let Some(tx) = self.second_update_entered_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let release = { self.release_second_update_rx.lock().unwrap().take() };
                    if let Some(release) = release {
                        let _ = release.await;
                    }
                }
                _ => {}
            }
            Ok(())
        }

        async fn handle_remote_dyn_filter_unregister(
            &self,
            target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _unregister: api::v1::region::RemoteDynFilterUnregister,
        ) -> crate::error::Result<()> {
            self.unregister_targets
                .lock()
                .unwrap()
                .push(target.peer().id);
            if self.unregister_targets().len() == self.do_get_targets().len()
                && let Some(tx) = self.unregister_tx.lock().unwrap().take()
            {
                let _ = tx.send(());
            }
            Ok(())
        }
    }

    #[derive(Default)]
    struct ImmediateEofRegionQueryHandler {
        registrations: Mutex<Option<InitialDynFilterRegs>>,
    }

    impl ImmediateEofRegionQueryHandler {
        fn registrations(&self) -> InitialDynFilterRegs {
            self.registrations.lock().unwrap().clone().unwrap()
        }
    }

    #[async_trait]
    impl RegionQueryHandler for ImmediateEofRegionQueryHandler {
        async fn select_target(
            &self,
            _read_preference: ReadPreference,
            _region_id: RegionId,
        ) -> crate::error::Result<crate::region_query::RegionQueryTarget> {
            Ok(test_target(1))
        }

        async fn do_get(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            request: common_query::request::QueryRequest,
        ) -> crate::error::Result<common_recordbatch::SendableRecordBatchStream> {
            let registrations = request
                .header
                .clone()
                .and_then(|header| header.query_context)
                .and_then(|query_context| {
                    query_context
                        .extensions
                        .get(INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY)
                        .cloned()
                })
                .map(|serialized| InitialDynFilterRegs::from_extension_value(&serialized).unwrap())
                .unwrap();
            *self.registrations.lock().unwrap() = Some(registrations);
            Ok(empty_record_batch_stream(&request))
        }

        async fn handle_remote_dyn_filter_update(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _update: api::v1::region::RemoteDynFilterUpdate,
        ) -> crate::error::Result<()> {
            Ok(())
        }

        async fn handle_remote_dyn_filter_unregister(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _unregister: api::v1::region::RemoteDynFilterUnregister,
        ) -> crate::error::Result<()> {
            Ok(())
        }
    }

    #[async_trait]
    impl RegionQueryHandler for TestRegionQueryHandler {
        fn should_retry_stream(&self, preference: ReadPreference, error: &dyn ErrorExt) -> bool {
            assert_ne!(preference, ReadPreference::Leader);
            error.retry_hint() == RetryHint::Retryable
        }

        async fn select_target(
            &self,
            _read_preference: ReadPreference,
            region_id: RegionId,
        ) -> crate::error::Result<crate::region_query::RegionQueryTarget> {
            if let Some(routing) = &self.routing {
                let peer = routing.manager.find_region_leader(region_id).await.unwrap();
                return Ok(crate::region_query::RegionQueryTarget::new(peer));
            }
            Ok(test_target(1))
        }

        async fn do_get(
            &self,
            target: &crate::region_query::RegionQueryTarget,
            request: common_query::request::QueryRequest,
        ) -> crate::error::Result<common_recordbatch::SendableRecordBatchStream> {
            if let Some(routing) = &self.routing {
                routing.targets.lock().unwrap().push(target.peer().id);
                if target.peer().id == routing.missing_peer {
                    let cause = MockError::new(StatusCode::RegionNotFound)
                        .with_retry_hint(RetryHint::RetryAfterRouteRefresh);
                    return Err(crate::error::RegionQuerySnafu.into_error(BoxedError::new(cause)));
                }
            }
            if !self.do_get_delay.is_zero() {
                tokio::time::sleep(self.do_get_delay).await;
            }
            self.requests.lock().unwrap().push(request.clone());
            if let Some(stream) = self.first_stream.lock().unwrap().take() {
                return Ok(Box::pin(stream));
            }
            let response = self
                .responses
                .get(&request.region_id)
                .expect("test handler needs a response for every requested region");
            Ok(Box::pin(TestRecordBatchStream {
                schema: response.advertised_schema.clone(),
                progress: response.progress.clone(),
                batches: response
                    .batches
                    .iter()
                    .map(|batch| match batch {
                        Ok(batch) => Ok(batch.clone()),
                        Err(error) => Err(common_recordbatch::error::ExternalSnafu.into_error(
                            BoxedError::new(
                                MockError::new(error.status_code())
                                    .with_retry_hint(error.retry_hint()),
                            ),
                        )),
                    })
                    .collect(),
            }))
        }

        async fn handle_remote_dyn_filter_update(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _update: api::v1::region::RemoteDynFilterUpdate,
        ) -> crate::error::Result<()> {
            unimplemented!("test only")
        }

        async fn handle_remote_dyn_filter_unregister(
            &self,
            _target: &crate::region_query::RegionQueryTarget,
            _query_id: String,
            _unregister: api::v1::region::RemoteDynFilterUnregister,
        ) -> crate::error::Result<()> {
            unimplemented!("test only")
        }
    }

    fn int64_schema(columns: &[&str]) -> Arc<Schema> {
        Arc::new(Schema::new(
            columns
                .iter()
                .map(|name| ColumnSchema::new(*name, ConcreteDataType::int64_datatype(), false))
                .collect(),
        ))
    }

    fn record_batch(schema: Arc<Schema>, columns: Vec<VectorRef>) -> RecordBatch {
        RecordBatch::new(schema, columns).expect("test record batch must match its schema")
    }

    fn expected_int64_schema() -> ArrowSchema {
        int64_schema(&["a", "b"]).arrow_schema().as_ref().clone()
    }

    fn merge_scan_exec(
        responses: Vec<(RegionId, RecordBatch)>,
        expected_schema: ArrowSchema,
        target_partition: usize,
    ) -> MergeScanExec {
        let regions = responses.iter().map(|(region_id, _)| *region_id).collect();
        merge_scan_exec_with_handler(
            regions,
            expected_schema,
            Arc::new(TestRegionQueryHandler::new(responses)),
            target_partition,
        )
    }

    fn merge_scan_exec_with_handler(
        regions: Vec<RegionId>,
        expected_schema: ArrowSchema,
        handler: Arc<TestRegionQueryHandler>,
        target_partition: usize,
    ) -> MergeScanExec {
        let plan = LogicalPlanBuilder::empty(true).build().unwrap();
        MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("catalog", "schema", "table"),
            regions,
            plan,
            &expected_schema,
            handler,
            QueryContext::arc(),
            target_partition,
            None,
            false,
        )
        .unwrap()
    }

    async fn collect_merge_scan(
        exec: MergeScanExec,
    ) -> datafusion_common::Result<Vec<DfRecordBatch>> {
        exec.execute(0, Arc::new(TaskContext::default()))?
            .try_collect()
            .await
    }

    fn assert_int64_batch(batch: &DfRecordBatch, values: (i64, i64)) {
        assert_eq!(batch.schema().as_ref(), &expected_int64_schema());
        let a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let b = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!((a.value(0), b.value(0)), values);
    }

    fn remote_metrics(name: &str, rows: usize) -> RecordBatchMetrics {
        RecordBatchMetrics {
            plan_metrics: vec![PlanMetrics {
                plan: name.to_string(),
                plan_name: name.to_string(),
                metrics: vec![("output_rows".to_string(), rows)],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn analyze_scan(
        progress: TestProgress,
        partitions: usize,
    ) -> (Arc<MergeScanExec>, Arc<TestRegionQueryHandler>) {
        let schema = int64_schema(&["v"]);
        let batch = |values: &[i64]| {
            record_batch(
                schema.clone(),
                vec![Arc::new(Int64Vector::from_slice(values))],
            )
        };
        let regions = [RegionId::new(1024, 0), RegionId::new(1024, 1)];
        let mut handler = TestRegionQueryHandler::new([
            (regions[0], batch(&[1, 2, 3, 4, 6, 10])),
            (regions[1], batch(&[5, 20])),
        ]);
        handler
            .responses
            .get_mut(&regions[0])
            .unwrap()
            .progress
            .metrics = Some(remote_metrics("LeftExec", 6));
        handler.responses.get_mut(&regions[1]).unwrap().progress = progress;
        let handler = Arc::new(handler);
        let scan = merge_scan_exec_with_handler(
            regions.to_vec(),
            schema.arrow_schema().as_ref().clone(),
            handler.clone(),
            partitions,
        );
        scan.query_ctx.set_explain_verbose(true);
        (Arc::new(scan), handler)
    }

    fn bounded_plan(scan: Arc<MergeScanExec>, limit: usize) -> Arc<dyn ExecutionPlan> {
        use datafusion::physical_plan::limit::GlobalLimitExec;
        use datafusion_physical_expr::LexOrdering;

        use crate::dist_plan::MergeSortExec;

        let order =
            LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("v", 0)))])
                .unwrap();
        let merge = MergeSortExec::new(order, scan, Some(limit + 2));
        Arc::new(GlobalLimitExec::new(Arc::new(merge), 2, Some(limit)))
    }

    #[tokio::test]
    async fn bounded_merge_verbose_accounts_for_both_regions() {
        use arrow::array::StringArray;
        use datafusion::physical_plan::collect;
        use sqlparser::ast::AnalyzeFormat;

        use crate::analyze::DistAnalyzeExec;

        for (limit, snapshot, status) in [
            (4, None, "unavailable"),
            (4, Some(remote_metrics("SnapshotExec", 2)), "partial"),
            (10, Some(remote_metrics("SnapshotExec", 1)), ""),
        ] {
            let early = limit == 4;
            let dropped = Arc::new(Notify::new());
            let progress = TestProgress {
                metrics: snapshot,
                tail: (!early).then(|| remote_metrics("FinalExec", 2)),
                pending: early,
                dropped: Some(dropped.clone()),
            };
            let (scan, _) = analyze_scan(progress.clone(), 2);
            let ctx = Arc::new(TaskContext::default());
            let batches = time::timeout(
                Duration::from_secs(3),
                collect(bounded_plan(scan, limit), ctx.clone()),
            )
            .await
            .expect("bounded merge must not drain the pending input")
            .unwrap();
            let expected = if early {
                vec![3, 4, 5, 6]
            } else {
                vec![3, 4, 5, 6, 10, 20]
            };
            assert_eq!(int64_column_values(&batches), expected);
            time::timeout(Duration::from_secs(3), dropped.notified())
                .await
                .unwrap();

            let (scan, _) = analyze_scan(progress, 2);
            let analyze = Arc::new(DistAnalyzeExec::new(
                bounded_plan(scan.clone(), limit),
                true,
                AnalyzeFormat::TEXT,
            ));
            let batches = time::timeout(Duration::from_secs(3), collect(analyze, ctx))
                .await
                .unwrap()
                .unwrap();
            let plans = batches[0]
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let local = plans.value(0);
            for region in scan.regions() {
                assert_eq!(
                    local.matches(&format!(r#""region_id":"{region}""#)).count(),
                    1,
                    "{local}"
                );
            }
            assert_eq!(plans.len(), 4, "{plans:?}");
            let right = plans.value(2);
            if early {
                assert!(
                    local.contains(&format!(r#""metrics_status":"{status}""#)),
                    "{local}"
                );
                assert!(right.contains(&scan.regions()[1].to_string()), "{right}");
                assert!(
                    right.contains(&format!("metrics_status={status}")),
                    "{right}"
                );
                if status == "unavailable" {
                    assert!(!right.contains("output_rows"));
                    assert!(!right.contains("estimated_rows"));
                    assert!(
                        scan.sub_stage_metrics()
                            .iter()
                            .all(|m| !m.plan_metrics.is_empty())
                    );
                } else {
                    assert!(right.contains("SnapshotExec") && right.contains("output_rows: 2"));
                    assert!(right.contains("estimated_rows: Absent"), "{right}");
                }
            } else {
                assert!(right.contains("FinalExec") && right.contains("output_rows: 2"));
                assert!(right.contains("estimated_rows: Absent"), "{right}");
                assert!(!local.contains("metrics_status"));
                assert!(!right.contains("SnapshotExec"));
            }
        }
    }

    #[tokio::test]
    async fn verbose_merge_scan_preserves_metrics_received_while_pending() {
        let (scan, _) = analyze_scan(
            TestProgress {
                tail: Some(remote_metrics("PendingExec", 2)),
                pending: true,
                ..Default::default()
            },
            2,
        );
        let mut stream = scan.execute(1, Arc::new(TaskContext::default())).unwrap();
        stream.next().await.unwrap().unwrap();
        assert!(futures::poll!(stream.next()).is_pending());
        drop(stream);

        let plan: Arc<dyn ExecutionPlan> = scan.clone();
        let stages = crate::analyze_plan_metrics_to_json_value(&plan, true).unwrap();
        assert_eq!(stages[1]["plan"]["name"], "PendingExec");
        assert_eq!(stages[1]["plan"]["metrics_status"], "partial");
        assert_eq!(
            stages[1]["plan"]["region_id"],
            scan.regions()[1].to_string()
        );
        assert!(scan.sub_stage_metrics().is_empty());
    }

    #[tokio::test]
    async fn verbose_merge_scan_skips_unopened_region() {
        let (scan, handler) = analyze_scan(TestProgress::default(), 1);
        let mut stream = scan.execute(0, Arc::new(TaskContext::default())).unwrap();
        stream.next().await.unwrap().unwrap();
        drop(stream);
        assert_eq!(handler.requests.lock().unwrap().len(), 1);
        let plan: Arc<dyn ExecutionPlan> = scan.clone();
        let stages = crate::analyze_plan_metrics_to_json_value(&plan, true).unwrap();
        let local = stages[0]["plan"]["param"].as_str().unwrap();
        assert_eq!(local.matches("\"region_id\"").count(), 1, "{local}");
        assert_eq!(stages.as_array().unwrap().len(), 2);
        assert_eq!(
            stages[1]["plan"]["region_id"],
            scan.regions()[0].to_string()
        );
    }

    #[tokio::test]
    async fn verbose_merge_scan_terminal_snapshot_survives_late_eof() {
        let (scan, _) = analyze_scan(
            TestProgress {
                metrics: Some(remote_metrics("BeforeEof", 1)),
                tail: Some(remote_metrics("AfterEof", 2)),
                ..Default::default()
            },
            2,
        );
        let mut stream = scan.execute(1, Arc::new(TaskContext::default())).unwrap();
        stream.next().await.unwrap().unwrap();
        let plan: Arc<dyn ExecutionPlan> = scan.clone();
        // Model a buffered reader completing a poll between Stage 0 and Stage 1.
        scan.finish_analyze();
        let before = crate::analyze_plan_metrics_to_json_value(&plan, true).unwrap();
        assert!(stream.next().await.is_none());
        let after = crate::analyze_plan_metrics_to_json_value(&plan, true).unwrap();
        assert_eq!(before[0]["plan"]["param"], after[0]["plan"]["param"]);
        assert_eq!(before[1], after[1]);
        assert_eq!(after[1]["plan"]["name"], "BeforeEof");
        assert_eq!(after[1]["plan"]["metrics_status"], "partial");
        // Taking a report must not freeze operational metrics.
        assert_eq!(scan.sub_stage_metrics()[0].plan_metrics[0].plan, "AfterEof");
    }

    #[tokio::test]
    async fn verbose_merge_scan_json_only_emits_real_plans() {
        use arrow::array::{StringArray, UInt32Array};
        use common_recordbatch::adapter::EstimatedRows;
        use datafusion::physical_plan::collect;
        use serde_json::json;
        use sqlparser::ast::AnalyzeFormat;

        use crate::analyze::DistAnalyzeExec;

        let mut partial = remote_metrics("RightExec", 2);
        partial.plan_metrics[0].estimated_rows = Some(EstimatedRows::Inexact(6));
        for (metrics, status) in [(None, "unavailable"), (Some(partial), "partial")] {
            let (scan, _) = analyze_scan(
                TestProgress {
                    metrics,
                    pending: true,
                    ..Default::default()
                },
                2,
            );
            let plan: Arc<dyn ExecutionPlan> = Arc::new(DistAnalyzeExec::new(
                bounded_plan(scan.clone(), 4),
                true,
                AnalyzeFormat::JSON,
            ));
            let batches = time::timeout(
                Duration::from_secs(3),
                collect(plan.clone(), Arc::new(TaskContext::default())),
            )
            .await
            .unwrap()
            .unwrap();
            let output = &batches[0];
            let plans = output
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let nodes = output
                .column(1)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap();
            let terminal = crate::analyze_plan_metrics_to_json_value(&plan, true).unwrap();
            let stages = terminal.as_array().unwrap();
            assert_eq!(stages.len(), if status == "partial" { 3 } else { 2 });
            assert_eq!(stages.len() + 1, output.num_rows());
            let periodic = crate::analyze_plan_metrics_to_json_value(&plan, false).unwrap();
            assert_eq!(periodic.as_array().unwrap().len(), stages.len());
            for stage in periodic.as_array().unwrap() {
                assert!(stage["plan"].get("estimated_rows").is_none());
                assert!(stage["plan"].get("metrics_status").is_none());
            }
            for (i, stage) in stages.iter().enumerate() {
                assert!(plans.value(i).starts_with(r#"{"name":"#));
                let tree: serde_json::Value = serde_json::from_str(plans.value(i)).unwrap();
                assert_eq!(stage["node"], nodes.value(i));
                assert!(tree["name"].is_string() && tree["children"].is_array());
                assert!(tree["output_rows"].is_u64() && tree["elapsed_compute"].is_u64());
                if i == 0 {
                    assert_eq!(
                        tree["estimated_rows"],
                        json!({"rows": 4, "precision": "inexact"})
                    );
                    assert_eq!(stage["plan"]["estimated_rows"], tree["estimated_rows"]);
                    let merge = &tree["children"][0]["children"][0];
                    let param = merge["param"].as_str().unwrap();
                    assert_eq!(stage["plan"]["children"][0]["children"][0]["param"], param);
                    let (_, details) = param.split_once(", metrics=").unwrap();
                    let details: serde_json::Value = serde_json::from_str(details).unwrap();
                    let region = &details["partition_1"]["region_metrics"][0];
                    assert_eq!(region["region_id"], scan.regions()[1].to_string());
                    assert_eq!(region["metrics_status"], status);
                    assert!(region.get("total_cost").is_none());
                } else {
                    assert_eq!(stage["plan"], tree);
                    if i == 1 {
                        assert_eq!(
                            tree["estimated_rows"],
                            json!({"rows": null, "precision": "absent"})
                        );
                    } else {
                        assert_eq!(tree["metrics_status"], "partial");
                        assert_eq!(tree["region_id"], scan.regions()[1].to_string());
                        assert_eq!(
                            tree["estimated_rows"],
                            json!({"rows": 6, "precision": "inexact"})
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn verbose_merge_scan_distinguishes_opened_from_empty() {
        let schema = int64_schema(&["v"]);
        let region = RegionId::new(1024, 0);
        for pending in [false, true] {
            let mut handler =
                TestRegionQueryHandler::with_responses([(region, schema.clone(), vec![])]);
            let progress = &mut handler.responses.get_mut(&region).unwrap().progress;
            progress.pending = pending;
            progress.tail = (!pending).then(|| remote_metrics("EmptyExec", 0));
            let scan = Arc::new(merge_scan_exec_with_handler(
                vec![region],
                schema.arrow_schema().as_ref().clone(),
                Arc::new(handler),
                1,
            ));
            scan.query_ctx.set_explain_verbose(true);
            let mut stream = scan.execute(0, Arc::new(TaskContext::default())).unwrap();
            assert_eq!(futures::poll!(stream.next()).is_pending(), pending);
            drop(stream);
            let plan: Arc<dyn ExecutionPlan> = scan;
            let stages = crate::analyze_plan_metrics_to_json_value(&plan, true).unwrap();
            let param = stages[0]["plan"]["param"].as_str().unwrap();
            let (_, details) = param.split_once(", metrics=").unwrap();
            let details: serde_json::Value = serde_json::from_str(details).unwrap();
            let partition = &details["partition_0"];
            if pending {
                assert_eq!(partition["opened_region"], region.to_string());
                assert_eq!(partition["regions"], 0);
                assert_eq!(stages.as_array().unwrap().len(), 1);
            } else {
                assert_eq!(partition["regions"], 1);
                assert_eq!(stages[1]["plan"]["name"], "EmptyExec");
                assert_eq!(stages[1]["plan"]["output_rows"], 0);
                assert!(stages[1]["plan"].get("metrics_status").is_none());
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn merge_scan_times_do_not_sum_concurrent_partitions() {
        let batch = || {
            record_batch(
                int64_schema(&["a", "b"]),
                vec![
                    Arc::new(Int64Vector::from_slice([11])) as _,
                    Arc::new(Int64Vector::from_slice([12])) as _,
                ],
            )
        };
        let regions = (0..4).map(|n| RegionId::new(1024, n)).collect::<Vec<_>>();
        let handler = TestRegionQueryHandler {
            do_get_delay: Duration::from_millis(50),
            ..TestRegionQueryHandler::new(regions.iter().map(|region_id| (*region_id, batch())))
        };
        let exec =
            merge_scan_exec_with_handler(regions, expected_int64_schema(), Arc::new(handler), 4);

        let start = std::time::Instant::now();
        let partitions = (0..4).map(|partition| {
            let stream = exec
                .execute(partition, Arc::new(TaskContext::default()))
                .unwrap();
            tokio::spawn(stream.try_collect::<Vec<_>>())
        });
        for partition in futures::future::join_all(partitions).await {
            partition.unwrap().unwrap();
        }
        let wall = start.elapsed();

        let metrics = exec.metrics().unwrap().aggregate_by_name();
        let nanos =
            |name| Duration::from_nanos(metrics.sum_by_name(name).unwrap().as_usize() as u64);
        for name in ["ready_time", "first_consume_time", "finish_time"] {
            assert!(
                nanos(name) >= Duration::from_millis(50),
                "{name}: {:?}",
                nanos(name)
            );
            assert!(
                nanos(name) <= wall,
                "{name}: {:?} > wall {wall:?}",
                nanos(name)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn merge_scan_times_count_partitions_dropped_before_ready() {
        let region = RegionId::new(1024, 0);
        let batch = record_batch(
            int64_schema(&["a", "b"]),
            vec![
                Arc::new(Int64Vector::from_slice([11])) as _,
                Arc::new(Int64Vector::from_slice([12])) as _,
            ],
        );
        let handler = TestRegionQueryHandler {
            do_get_delay: Duration::from_secs(10),
            ..TestRegionQueryHandler::new([(region, batch)])
        };
        let exec = merge_scan_exec_with_handler(
            vec![region],
            expected_int64_schema(),
            Arc::new(handler),
            1,
        );

        let mut stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        let waited = Duration::from_millis(30);
        // PartitionTimer starts on the first poll, while the region request is pending.
        let mut next = stream.next();
        assert!(futures::poll!(&mut next).is_pending());
        tokio::time::advance(waited).await;
        assert!(futures::poll!(next).is_pending());
        drop(stream);

        let metrics = exec.metrics().unwrap().aggregate_by_name();
        for name in ["ready_time", "first_consume_time", "finish_time"] {
            let time = Duration::from_nanos(metrics.sum_by_name(name).unwrap().as_usize() as u64);
            assert_eq!(time, waited, "{name}");
        }
    }

    #[tokio::test]
    async fn qbs_merge_scan_remote_schema_identity_canonical_single_region() {
        let batch = record_batch(
            int64_schema(&["a", "b"]),
            vec![
                Arc::new(Int64Vector::from_slice([11])) as _,
                Arc::new(Int64Vector::from_slice([12])) as _,
            ],
        );
        let batches = collect_merge_scan(merge_scan_exec(
            vec![(RegionId::new(1024, 1), batch)],
            expected_int64_schema(),
            1,
        ))
        .await
        .unwrap();
        assert_eq!(batches.len(), 1);
        assert_int64_batch(&batches[0], (11, 12));
    }

    #[tokio::test]
    async fn qbs_merge_scan_remote_schema_identity_canonical_two_regions() {
        let batch = || {
            record_batch(
                int64_schema(&["a", "b"]),
                vec![
                    Arc::new(Int64Vector::from_slice([11])) as _,
                    Arc::new(Int64Vector::from_slice([12])) as _,
                ],
            )
        };
        let batches = collect_merge_scan(merge_scan_exec(
            vec![
                (RegionId::new(1024, 1), batch()),
                (RegionId::new(1024, 2), batch()),
            ],
            expected_int64_schema(),
            1,
        ))
        .await
        .unwrap();
        assert_eq!(batches.len(), 2);
        for batch in &batches {
            assert_int64_batch(batch, (11, 12));
        }
    }

    #[tokio::test]
    async fn qbs_merge_scan_remote_schema_identity_swapped_columns_never_relabels_positionally() {
        let batch = record_batch(
            int64_schema(&["b", "a"]),
            vec![
                Arc::new(Int64Vector::from_slice([2002])) as _,
                Arc::new(Int64Vector::from_slice([1002])) as _,
            ],
        );
        assert!(
            collect_merge_scan(merge_scan_exec(
                vec![(RegionId::new(1024, 1), batch)],
                expected_int64_schema(),
                1,
            ))
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn qbs_merge_scan_remote_schema_identity_allows_timestamp_timezone_only_patch() {
        let remote_arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "ts",
            TestArrowDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
        )]));
        let remote_schema = Arc::new(Schema::try_from(remote_arrow_schema).unwrap());
        let timestamp_array: Arc<dyn arrow::array::Array> =
            Arc::new(TimestampMillisecondArray::from(vec![1002]).with_timezone("UTC"));
        let timestamp = TimestampMillisecondVector::try_from_arrow_array(timestamp_array).unwrap();
        let batch = record_batch(remote_schema, vec![Arc::new(timestamp) as _]);
        let expected_schema = ArrowSchema::new(vec![Field::new(
            "ts",
            TestArrowDataType::Timestamp(TimeUnit::Millisecond, Some("Asia/Shanghai".into())),
            false,
        )]);
        let batches = collect_merge_scan(merge_scan_exec(
            vec![(RegionId::new(1024, 1), batch)],
            expected_schema.clone(),
            1,
        ))
        .await
        .unwrap();
        assert_eq!(batches[0].schema().as_ref(), &expected_schema);
    }

    #[tokio::test]
    async fn qbs_merge_scan_remote_schema_identity_emits_expected_schema_on_nullability_narrowing()
    {
        let batch = record_batch(
            int64_schema(&["a", "b"]),
            vec![
                Arc::new(Int64Vector::from_slice([11])) as _,
                Arc::new(Int64Vector::from_slice([12])) as _,
            ],
        );
        let expected_schema = ArrowSchema::new(vec![
            Field::new("a", TestArrowDataType::Int64, true),
            Field::new("b", TestArrowDataType::Int64, false),
        ]);
        let batches = collect_merge_scan(merge_scan_exec(
            vec![(RegionId::new(1024, 1), batch)],
            expected_schema.clone(),
            1,
        ))
        .await
        .unwrap();
        assert_eq!(batches[0].schema().as_ref(), &expected_schema);
    }

    #[tokio::test]
    async fn qbs_merge_scan_remote_schema_identity_rejects_incompatible_type() {
        let batch = record_batch(
            Arc::new(Schema::new(vec![
                ColumnSchema::new("a", ConcreteDataType::string_datatype(), false),
                ColumnSchema::new("b", ConcreteDataType::int64_datatype(), false),
            ])),
            vec![
                Arc::new(StringVector::from_slice(&["not-an-int"])) as _,
                Arc::new(Int64Vector::from_slice([12])) as _,
            ],
        );
        assert!(
            collect_merge_scan(merge_scan_exec(
                vec![(RegionId::new(1024, 1), batch)],
                expected_int64_schema(),
                1,
            ))
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn qbs_merge_scan_remote_schema_identity_rejects_too_few_columns() {
        let batch = record_batch(
            int64_schema(&["a"]),
            vec![Arc::new(Int64Vector::from_slice([11])) as _],
        );
        assert!(
            collect_merge_scan(merge_scan_exec(
                vec![(RegionId::new(1024, 1), batch)],
                expected_int64_schema(),
                1,
            ))
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn qbs_merge_scan_remote_schema_identity_rejects_too_many_columns() {
        let batch = record_batch(
            int64_schema(&["a", "b", "extra"]),
            vec![
                Arc::new(Int64Vector::from_slice([11])) as _,
                Arc::new(Int64Vector::from_slice([12])) as _,
                Arc::new(Int64Vector::from_slice([13])) as _,
            ],
        );
        assert!(
            collect_merge_scan(merge_scan_exec(
                vec![(RegionId::new(1024, 1), batch)],
                expected_int64_schema(),
                1,
            ))
            .await
            .is_err()
        );
    }

    #[test]
    fn merge_scan_remote_schema_identity_allows_top_level_metadata_mismatch() {
        let fields = expected_int64_schema().fields().clone();
        let expected = ArrowSchema::new_with_metadata(
            fields.clone(),
            StdHashMap::from([("greptime:version".to_string(), "1".to_string())]),
        );
        let actual = ArrowSchema::new_with_metadata(
            fields,
            StdHashMap::from([("greptime:version".to_string(), "0".to_string())]),
        );
        assert!(validate_remote_schema(&expected, &actual, "test").is_ok());
    }

    /// Builds the metadata of a JSON column field. `wire_form` mirrors the
    /// binary-encoded representation (adds `ARROW:extension:name`), while the
    /// decoded structured form only carries the semantic keys.
    fn json_field_metadata(wire_form: bool, json_settings: &str) -> StdHashMap<String, String> {
        let mut metadata = StdHashMap::from([
            (datatypes::schema::TYPE_KEY.to_string(), "Json".to_string()),
            (
                arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY.to_string(),
                json_settings.to_string(),
            ),
        ]);
        if wire_form {
            metadata.insert(
                arrow_schema::extension::EXTENSION_TYPE_NAME_KEY.to_string(),
                "greptime.json".to_string(),
            );
        }
        metadata
    }

    #[test]
    fn merge_scan_remote_schema_identity_accepts_json_wire_binary_vs_decoded_struct() {
        // The merge-scan (expected) side carries a JSON2 column in its binary
        // wire form (Binary + `ARROW:extension:name`); the remote decoded
        // stream carries the concretized structured form (Struct + the same
        // semantic extension metadata, without the arrow extension name). This
        // mirrors the failing `json2_limit` case: the two representations must
        // validate as equal.
        let json_settings = r#"{"json_settings":{"type_hints":[]}}"#;
        let expected = ArrowSchema::new(vec![
            Field::new("j", TestArrowDataType::Binary, true)
                .with_metadata(json_field_metadata(true, json_settings)),
        ]);
        let actual =
            ArrowSchema::new(vec![
                Field::new(
                    "j",
                    TestArrowDataType::Struct(arrow_schema::Fields::from(vec![Arc::new(
                        Field::new("a", TestArrowDataType::Utf8View, true),
                    )])),
                    true,
                )
                .with_metadata(json_field_metadata(false, json_settings)),
            ]);
        assert!(validate_remote_schema(&expected, &actual, "test").is_ok());
    }

    #[test]
    fn merge_scan_remote_schema_identity_accepts_json_decoded_struct_vs_wire_binary() {
        // The reverse direction: expected side is the decoded structured form
        // while the actual remote stream advertises the binary wire form.
        let json_settings = r#"{"json_settings":{"type_hints":[]}}"#;
        let expected =
            ArrowSchema::new(vec![
                Field::new(
                    "j",
                    TestArrowDataType::Struct(arrow_schema::Fields::from(vec![Arc::new(
                        Field::new("a", TestArrowDataType::Utf8View, true),
                    )])),
                    true,
                )
                .with_metadata(json_field_metadata(false, json_settings)),
            ]);
        let actual = ArrowSchema::new(vec![
            Field::new("j", TestArrowDataType::Binary, true)
                .with_metadata(json_field_metadata(true, json_settings)),
        ]);
        assert!(validate_remote_schema(&expected, &actual, "test").is_ok());
    }

    #[test]
    fn merge_scan_remote_schema_identity_rejects_json_fields_with_different_json_settings() {
        // JSON2 settings (type hints) are semantic: two JSON columns with
        // different settings describe different logical structures and must be
        // rejected.
        let expected = ArrowSchema::new(vec![
            Field::new("j", TestArrowDataType::Binary, true).with_metadata(json_field_metadata(
                true,
                r#"{"json_settings":{"type_hints":[["a",{"JsonType":"Int64"}]]}}"#,
            )),
        ]);
        let actual =
            ArrowSchema::new(vec![
                Field::new(
                    "j",
                    TestArrowDataType::Struct(arrow_schema::Fields::from(vec![Arc::new(
                        Field::new("a", TestArrowDataType::Utf8View, true),
                    )])),
                    true,
                )
                .with_metadata(json_field_metadata(
                    false,
                    r#"{"json_settings":{"type_hints":[["a",{"JsonType":"String"}]]}}"#,
                )),
            ]);
        assert!(validate_remote_schema(&expected, &actual, "test").is_err());
    }

    #[test]
    fn merge_scan_remote_schema_identity_ignores_json_extension_metadata_when_physical_type_matches()
     {
        // Field metadata (including the JSON extension identity) is not part
        // of the semantic field identity: a JSON column in its binary wire
        // form and a plain Binary column share the same name, physical type,
        // and nullability, so they validate as equal.
        let expected = ArrowSchema::new(vec![
            Field::new("j", TestArrowDataType::Binary, true).with_metadata(json_field_metadata(
                true,
                r#"{"json_settings":{"type_hints":[]}}"#,
            )),
        ]);
        let actual = ArrowSchema::new(vec![Field::new("j", TestArrowDataType::Binary, true)]);
        assert!(validate_remote_schema(&expected, &actual, "test").is_ok());

        // The JSON compatibility exemption is scoped to JSON columns only: a
        // pair of non-JSON fields with different physical types is still
        // rejected even though one side is Binary.
        let plain_binary = ArrowSchema::new(vec![Field::new("v", TestArrowDataType::Binary, true)]);
        let plain_struct = ArrowSchema::new(vec![Field::new(
            "v",
            TestArrowDataType::Struct(arrow_schema::Fields::from(vec![Arc::new(Field::new(
                "a",
                TestArrowDataType::Utf8View,
                true,
            ))])),
            true,
        )]);
        assert!(validate_remote_schema(&plain_binary, &plain_struct, "test").is_err());
    }

    #[test]
    fn merge_scan_remote_schema_identity_ignores_field_metadata_but_rejects_nullability_widening() {
        let expected = expected_int64_schema();
        let metadata_mismatch = ArrowSchema::new_with_metadata(
            vec![
                expected
                    .field(0)
                    .as_ref()
                    .clone()
                    .with_metadata(StdHashMap::from([(
                        "remote".to_string(),
                        "different".to_string(),
                    )])),
                expected.field(1).as_ref().clone(),
            ],
            expected.metadata().clone(),
        );
        let nullability_mismatch = ArrowSchema::new_with_metadata(
            vec![
                expected.field(0).as_ref().clone().with_nullable(true),
                expected.field(1).as_ref().clone(),
            ],
            expected.metadata().clone(),
        );
        // Field metadata is auxiliary and does not participate in the
        // semantic field comparison.
        assert!(validate_remote_schema(&expected, &metadata_mismatch, "test").is_ok());
        assert!(validate_remote_schema(&expected, &nullability_mismatch, "test").is_err());
    }

    #[test]
    fn merge_scan_remote_schema_identity_accepts_top_level_nullability_narrowing_only() {
        let state_type = |child_nullable| {
            TestArrowDataType::Struct(arrow_schema::Fields::from(vec![Field::new(
                "min[value]",
                TestArrowDataType::Int64,
                child_nullable,
            )]))
        };
        let schema = |nullable, child_nullable| {
            ArrowSchema::new(vec![Field::new(
                "__min_state(t.v)",
                state_type(child_nullable),
                nullable,
            )])
        };

        // `AggregateStatistics` turns the state aggregate over an empty region
        // into a non-null struct literal.
        assert!(validate_remote_schema(&schema(true, true), &schema(false, true), "test").is_ok());
        assert!(validate_remote_schema(&schema(false, true), &schema(true, true), "test").is_err());
        assert!(validate_remote_schema(&schema(true, true), &schema(true, false), "test").is_err());
    }

    #[test]
    fn merge_scan_remote_schema_identity_ignores_skipping_index_field_metadata() {
        // Regression: a remote stream may advertise auxiliary field metadata
        // (e.g. `greptime:skipping_index`) that the expected schema does not
        // carry. Field metadata is not part of the semantic field identity
        // (name + data type + nullability) and must not fail validation.
        let skipping_index_metadata = StdHashMap::from([(
            "greptime:skipping_index".to_string(),
            r#"{"granularity":1,"false-positive-rate-in-10000":100,"index-type":"BloomFilter"}"#
                .to_string(),
        )]);
        let expected =
            ArrowSchema::new(vec![Field::new("value", TestArrowDataType::Float64, true)]);
        let actual_with_metadata = ArrowSchema::new(vec![
            Field::new("value", TestArrowDataType::Float64, true)
                .with_metadata(skipping_index_metadata),
        ]);
        assert!(validate_remote_schema(&expected, &actual_with_metadata, "test").is_ok());

        // A real data type mismatch is still rejected.
        let wrong_type =
            ArrowSchema::new(vec![Field::new("value", TestArrowDataType::Int64, true)]);
        assert!(validate_remote_schema(&expected, &wrong_type, "test").is_err());

        // A name mismatch is still rejected.
        let wrong_name =
            ArrowSchema::new(vec![Field::new("other", TestArrowDataType::Float64, true)]);
        assert!(validate_remote_schema(&expected, &wrong_name, "test").is_err());
    }

    #[test]
    fn merge_scan_remote_schema_identity_rejects_timestamp_timezone_plus_field_mismatches() {
        let expected = ArrowSchema::new(vec![Field::new(
            "ts",
            TestArrowDataType::Timestamp(TimeUnit::Millisecond, Some("Asia/Shanghai".into())),
            false,
        )]);
        let different_unit = ArrowSchema::new(vec![Field::new(
            "ts",
            TestArrowDataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
            false,
        )]);
        let different_name = ArrowSchema::new(vec![Field::new(
            "other",
            TestArrowDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
        )]);
        let nullability = ArrowSchema::new(vec![Field::new(
            "ts",
            TestArrowDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            true,
        )]);
        let metadata = ArrowSchema::new(vec![
            Field::new(
                "ts",
                TestArrowDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                false,
            )
            .with_metadata(StdHashMap::from([(
                "remote".to_string(),
                "different".to_string(),
            )])),
        ]);
        for actual in [&different_unit, &different_name, &nullability] {
            assert!(validate_remote_schema(&expected, actual, "test").is_err());
        }
        // Field metadata is non-semantic and is ignored even for timezone
        // pairs: a metadata difference on an otherwise timezone-only
        // difference is accepted.
        assert!(validate_remote_schema(&expected, &metadata, "test").is_ok());
    }

    #[test]
    fn merge_scan_remote_schema_identity_returns_arrow_schema_error() {
        let expected = expected_int64_schema();
        let actual = ArrowSchema::new(vec![Field::new("other", TestArrowDataType::Int64, false)]);
        match validate_remote_schema(&expected, &actual, "test").unwrap_err() {
            DataFusionError::ArrowError(error, None) => match error.as_ref() {
                ArrowError::SchemaError(message) => {
                    assert!(message.contains("field count mismatch"))
                }
                error => panic!("expected ArrowError::SchemaError, got {error:?}"),
            },
            error => panic!("expected DataFusionError::ArrowError(_, None), got {error:?}"),
        }
    }

    #[tokio::test]
    async fn merge_scan_remote_schema_identity_rejects_incompatible_empty_advertised_schema() {
        let region_id = RegionId::new(1024, 1);
        let exec = merge_scan_exec_with_handler(
            vec![region_id],
            expected_int64_schema(),
            Arc::new(TestRegionQueryHandler::with_responses(vec![(
                region_id,
                int64_schema(&["a"]),
                vec![],
            )])),
            1,
        );
        let errors_before = merge_scan_schema_error_count_for_test();
        assert!(collect_merge_scan(exec).await.is_err());
        assert_eq!(merge_scan_schema_error_count_for_test(), errors_before + 1);
    }

    #[tokio::test]
    async fn merge_scan_remote_schema_identity_rejects_empty_raw_frame_metadata_mismatch() {
        let region_id = RegionId::new(1024, 1);
        let raw = raw_test_series_schema();
        let decode = raw_test_label_decode();
        let frame = frame::series_frame_schema(&raw, FrameLabelMode::Key, Some(&decode)).unwrap();
        let metadata = frame.metadata().clone();
        let mut cases = Vec::new();
        for (key, value) in [
            ("greptime.series.layout", "v0"),
            ("greptime.series.content", "other"),
            ("greptime.series.labels", "explicit"),
            ("greptime.series.time", "other"),
        ] {
            let mut changed = metadata.clone();
            changed.insert(key.to_string(), value.to_string());
            cases.push((metadata.clone(), changed));
        }
        let mut extra = metadata.clone();
        extra.insert("greptime.series.grid.future".to_string(), "v1".to_string());
        cases.push((metadata.clone(), extra));
        let mut removed = metadata.clone();
        removed.remove("greptime.series.layout");
        cases.push((metadata.clone(), removed));
        cases.push((metadata.clone(), StdHashMap::new()));
        let mut actual_only = StdHashMap::new();
        actual_only.insert("greptime.series.content".to_string(), "raw".to_string());
        cases.push((StdHashMap::new(), actual_only));
        let mut expected_unknown = metadata.clone();
        expected_unknown.insert("greptime.series.future".to_string(), "v1".to_string());
        cases.push((expected_unknown, metadata.clone()));

        for (case_index, (expected_metadata, actual_metadata)) in cases.into_iter().enumerate() {
            let expected =
                ArrowSchema::new_with_metadata(frame.fields().clone(), expected_metadata);
            let advertised = Arc::new(
                Schema::try_from(Arc::new(ArrowSchema::new_with_metadata(
                    frame.fields().clone(),
                    actual_metadata,
                )))
                .unwrap(),
            );
            let errors_before = merge_scan_schema_error_count_for_test();
            let result = collect_merge_scan(merge_scan_exec_with_handler(
                vec![region_id],
                expected,
                Arc::new(TestRegionQueryHandler::with_responses(vec![(
                    region_id,
                    advertised,
                    vec![],
                )])),
                1,
            ))
            .await;
            assert!(result.is_err(), "metadata case {case_index} must fail");
            assert_eq!(
                merge_scan_schema_error_count_for_test(),
                errors_before + 1,
                "metadata case {case_index}"
            );
        }
    }

    /// The frame's label decode description is compared as an exact string, so two sides that
    /// derive it from equal bindings must produce byte-identical text, and any textual difference
    /// must be a mismatch rather than a silent re-decode under one side.
    #[test]
    fn merge_scan_compares_label_decode_metadata_as_exact_text() {
        use common_query::series_frame::{
            label_decode_spec, raw_series_frame_schema_with_ordering,
        };
        use datatypes::series::SeriesOrdering;
        use datatypes::series::frame::series_frame_label_decode;

        let raw = raw_test_series_schema();
        // Two bindings that are equal but not the same allocation: the expectation and the
        // advertised schema are built independently, as on a frontend and a datanode.
        let binding = || {
            let mut builder =
                store_api::metadata::RegionMetadataBuilder::new(RegionId::new(1024, 1));
            builder
                .push_column_metadata(store_api::metadata::ColumnMetadata {
                    column_schema: datatypes::schema::ColumnSchema::new(
                        "host",
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    semantic_type: api::v1::SemanticType::Tag,
                    column_id: 7,
                })
                .push_column_metadata(store_api::metadata::ColumnMetadata {
                    column_schema: datatypes::schema::ColumnSchema::new(
                        "ts",
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                    semantic_type: api::v1::SemanticType::Timestamp,
                    column_id: 8,
                })
                .primary_key(vec![7]);
            store_api::region_engine::RawLabelSource::PrimaryKey {
                metric_name: "cpu_usage".into(),
                physical_metadata: Arc::new(builder.build().unwrap()),
                logical_tags: Arc::from([store_api::region_engine::BoundTag {
                    column_id: 7,
                    name: "host".into(),
                }]),
            }
        };
        let expected_binding = binding();
        let actual_binding = binding();
        assert_eq!(
            label_decode_spec(&expected_binding),
            label_decode_spec(&actual_binding)
        );
        let expected = raw_series_frame_schema_with_ordering(
            &raw,
            &expected_binding,
            SeriesOrdering::KeyThenTime,
        )
        .unwrap();
        let actual = raw_series_frame_schema_with_ordering(
            &raw,
            &actual_binding,
            SeriesOrdering::KeyThenTime,
        )
        .unwrap();
        let key = "greptime.series.label_decode";
        assert_eq!(expected.metadata().get(key), actual.metadata().get(key));
        assert!(
            expected.metadata()[key].contains("\"encoding\":\"dense\""),
            "the description is plain compact JSON: {}",
            expected.metadata()[key]
        );
        assert!(
            validate_remote_schema(&expected, &actual, "test").is_ok(),
            "equal bindings must compare equal"
        );

        // Semantically equal but textually different descriptions are rejected: the reserved
        // metadata is compared as exact text, not parsed and compared structurally.
        let mut spaced_metadata = expected.metadata().clone();
        let spaced_text = spaced_metadata[key].replacen(':', ": ", 1);
        assert_ne!(spaced_text, spaced_metadata[key]);
        spaced_metadata.insert(key.to_string(), spaced_text);
        let spaced = ArrowSchema::new_with_metadata(expected.fields().clone(), spaced_metadata);
        assert_eq!(
            series_frame_label_decode(&spaced)
                .unwrap()
                .map(|decode| decode.version),
            Some(1),
            "the spaced text is still a valid description"
        );
        assert!(validate_remote_schema(&expected, &spaced, "test").is_err());
    }

    /// The key layout a key frame over [`raw_test_series_schema`] declares.
    ///
    /// A key-encoded frame cannot be declared without the description that decodes its key, and the
    /// merge-scan tests never decode a key with it, so it only has to be self-consistent.
    fn raw_test_label_decode() -> frame::LabelDecodeSpec {
        frame::LabelDecodeSpec {
            version: frame::LABEL_DECODE_VERSION,
            metric_name: "cpu_usage".to_string(),
            encoding: frame::LabelDecodeEncoding::Dense,
            primary_key: vec![frame::LabelDecodeColumn {
                column_id: 1,
                name: "host".to_string(),
                physical_type: ConcreteDataType::string_datatype(),
            }],
            logical_tags: vec![frame::LabelDecodeTag {
                column_id: 1,
                name: "host".to_string(),
            }],
        }
    }

    fn raw_test_series_schema() -> SeriesSchema {
        SeriesSchema {
            fields: vec![
                FieldSpec {
                    name: Arc::from("value"),
                },
                FieldSpec {
                    name: Arc::from("other"),
                },
            ]
            .into(),
            eval_grid: None,
        }
    }

    /// Exercise the distributed analyzer's real recovery projection with the pinned physical
    /// planner. This documents the declaration that the query planner must repair at Fused input.
    #[tokio::test]
    async fn analyzer_recovery_projection_stamps_logical_raw_ordering() {
        use crate::dist_plan::DistPlannerAnalyzer;
        use crate::optimizer::test_util::mock_table_provider;
        use common_query::series_frame::series_frame_ordering;
        use datafusion::catalog::Session;
        use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
        use datafusion::physical_planner::{
            DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner,
        };
        use datafusion_expr::{Extension, UserDefinedLogicalNode};
        use datafusion_optimizer::analyzer::AnalyzerRule;

        struct RawMergePlanner;
        #[async_trait]
        impl ExtensionPlanner for RawMergePlanner {
            async fn plan_extension(
                &self,
                _planner: &dyn PhysicalPlanner,
                node: &dyn UserDefinedLogicalNode,
                _logical_inputs: &[&LogicalPlan],
                _physical_inputs: &[Arc<dyn ExecutionPlan>],
                session: &dyn Session,
                _planning_ctx: &PhysicalPlanningContext,
            ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
                let Some(scan) = node.as_any().downcast_ref::<MergeScanLogicalPlan>() else {
                    return Ok(None);
                };
                let session = session.as_any().downcast_ref::<SessionState>().unwrap();
                let exec = MergeScanExec::new(
                    session,
                    TableName::new("c", "s", "t"),
                    vec![RegionId::new(1024, 1), RegionId::new(1024, 2)],
                    scan.input().clone(),
                    UserDefinedLogicalNode::schema(scan).as_arrow(),
                    Arc::new(TestRegionQueryHandler::default()),
                    QueryContext::arc(),
                    2,
                    None,
                    false,
                )?
                .with_raw_series_disjoint(false)?;
                Ok(Some(Arc::new(exec)))
            }
        }
        let table = LogicalPlanBuilder::scan(
            "metric",
            Arc::new(datafusion::datasource::DefaultTableSource::new(Arc::new(
                mock_table_provider(RegionId::new(1024, 1)),
            ))),
            None,
        )
        .unwrap()
        .build()
        .unwrap();
        let raw = LogicalPlan::Extension(Extension {
            node: Arc::new(
                RawSeriesSource::try_new(
                    Arc::from("metric"),
                    vec!["host".into()],
                    vec!["v0".into()],
                    table,
                )
                .unwrap(),
            ),
        });
        // The analyzer expands a raw source into a merge scan. The recovery projection the Fused
        // planner repairs is the one the physical planner derives from the source's own frame
        // schema, not an extra analyzer node.
        let analyzed = DistPlannerAnalyzer::default()
            .analyze(raw, &ConfigOptions::default())
            .unwrap();
        assert_eq!(
            series_frame_ordering(analyzed.schema().as_arrow()).unwrap(),
            SeriesOrdering::Contiguous
        );
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_physical_optimizer_rules(vec![])
            .build();
        let planner =
            DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(RawMergePlanner)]);
        let physical = planner
            .create_physical_plan(&analyzed, &state)
            .await
            .unwrap();
        // The analyzer hands the raw frame boundary to the physical planner unchanged: no recovery
        // projection is inserted, so the merge scan's own declaration is what a fused consumer
        // sees.
        let merge = physical
            .downcast_ref::<MergeScanExec>()
            .expect("the analyzed raw source plans as the merge scan itself");
        assert_eq!(
            series_frame_ordering(merge.schema().as_ref()).unwrap(),
            SeriesOrdering::Interleaved
        );
        assert_eq!(
            series_frame_ordering(physical.schema().as_ref()).unwrap(),
            SeriesOrdering::Interleaved
        );
    }

    fn raw_metric_source() -> RawSeriesSource {
        RawSeriesSource::try_new(
            Arc::from("metric"),
            vec![],
            vec!["value".into(), "other".into()],
            LogicalPlanBuilder::empty(false).build().unwrap(),
        )
        .unwrap()
    }

    fn metric_fragment(
        schema: &Arc<ArrowSchema>,
        identity: impl Into<datatypes::series::raw::SeriesIdentity>,
        time: i64,
        name: &str,
    ) -> DfRecordBatch {
        use datatypes::series::SeriesLabels;
        let raw = raw_test_series_schema();
        let chunk = RawSeriesChunk::try_new(
            &raw,
            identity,
            Some(SeriesLabels::try_new(Some(Arc::from(name)), vec![]).unwrap()),
            RawTimestamps::try_new(ScalarBuffer::from(vec![time])).unwrap(),
            SeriesFields::try_from_vec(vec![
                Samples::from_float(Float64Array::from(vec![1.0])),
                Samples::from_float(Float64Array::from(vec![1.0])),
            ])
            .unwrap(),
            true,
        )
        .unwrap();
        let packed = frame::pack_raw_series_chunk(&raw, FrameLabelMode::Explicit, None, &chunk)
            .unwrap()
            .remove(0);
        DfRecordBatch::try_new(schema.clone(), packed.columns().to_vec()).unwrap()
    }

    fn assert_single_chain(batches: &[DfRecordBatch]) {
        let raw = raw_test_series_schema();
        let chunks = batches
            .iter()
            .flat_map(|batch| {
                frame::unpack_raw_series_frame(&raw, FrameLabelMode::Explicit, None, batch).unwrap()
            })
            .collect::<Vec<_>>();
        let times = chunks
            .iter()
            .flat_map(|chunk| (0..chunk.time.len()).map(|i| chunk.time.timestamp(i).unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(times, vec![10, 20]);
        assert_eq!(chunks.iter().filter(|chunk| chunk.is_last).count(), 1);
    }

    #[tokio::test]
    async fn raw_region_root_series_frame_output_preserves_chains() {
        use crate::optimizer::series_frame_output::SeriesFrameOutput;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::physical_optimizer::PhysicalOptimizerRule;
        use promql::extension_plan::{IdentityCompletion, SeriesRepartitionExec};

        let logical = raw_metric_source();
        let remote_schema = Arc::new(
            UserDefinedLogicalNodeCore::schema(&logical)
                .as_arrow()
                .clone(),
        );
        let batch = |time| metric_fragment(&remote_schema, Buffer::from(vec![1u8]), time, "metric");
        let input = Arc::new(DataSourceExec::new(Arc::new(
            MemorySourceConfig::try_new(
                &[vec![batch(10)], vec![batch(20)]],
                remote_schema.clone(),
                None,
            )
            .unwrap(),
        ))) as Arc<dyn ExecutionPlan>;
        let root = logical.to_per_series_execution_plan(input).unwrap();
        let output = SeriesFrameOutput
            .optimize(root, &ConfigOptions::default())
            .unwrap();
        let router = output.downcast_ref::<SeriesRepartitionExec>().unwrap();
        assert_eq!(
            router.identity_completion(),
            IdentityCompletion::MergeInputs
        );
        assert_eq!(output.schema(), remote_schema);
        let batches = datafusion::physical_plan::collect(output, Arc::new(TaskContext::default()))
            .await
            .unwrap();
        assert_single_chain(&batches);
    }

    #[tokio::test]
    async fn merge_scan_groups_metric_fragments_across_regions() {
        check_metric_fragments("metric").await;
        check_metric_fragments("collision").await;
    }

    #[tokio::test]
    async fn raw_identity_mismatch_in_first_region_fails() {
        use datafusion_expr::Extension;
        let source = LogicalPlan::Extension(Extension {
            node: Arc::new(raw_metric_source()),
        });
        let key = Arc::new(source.schema().as_arrow().clone());
        let metric = frame::SeriesIdentityEncoding::MetricId.declare(key.clone());
        let region = RegionId::new(1024, 1);
        for (planned, actual) in [(&key, &metric), (&metric, &key)] {
            let batch = DfRecordBatch::new_empty(actual.clone());
            let response = RecordBatch::from_df_record_batch(
                Arc::new(Schema::try_from(actual.clone()).unwrap()),
                batch,
            );
            let exec = MergeScanExec::new(
                &SessionStateBuilder::new().build(),
                TableName::new("c", "s", "t"),
                vec![region],
                source.clone(),
                planned,
                Arc::new(TestRegionQueryHandler::new([(region, response)])),
                QueryContext::arc(),
                1,
                None,
                false,
            )
            .unwrap();
            let err = datafusion::physical_plan::collect(
                Arc::new(exec),
                Arc::new(TaskContext::default()),
            )
            .await
            .unwrap_err();
            assert!(
                err.to_string()
                    .contains("advertised remote stream series frame schema mismatch"),
                "{err}"
            );
        }
    }

    async fn check_metric_fragments(remote_name: &str) {
        use arrow::ipc::reader::StreamReader;
        use arrow::ipc::writer::StreamWriter;
        use datafusion_expr::Extension;
        use datatypes::series::raw::{MetricSeriesId, SeriesIdentity};
        use promql::extension_plan::SeriesRepartitionExec;

        let source = LogicalPlan::Extension(Extension {
            node: Arc::new(raw_metric_source()),
        });
        let advertised = frame::SeriesIdentityEncoding::MetricId
            .declare(Arc::new(source.schema().as_arrow().clone()));
        let id = MetricSeriesId {
            table_id: 42,
            tsid: 7,
        };
        let fragment =
            |time, name: &str| metric_fragment(&advertised, SeriesIdentity::Metric(id), time, name);
        // Keep one region in memory and cross the Arrow IPC boundary for the other.
        let local = fragment(10, "metric");
        let mut bytes = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut bytes, &advertised).unwrap();
            writer.write(&fragment(20, remote_name)).unwrap();
            writer.finish().unwrap();
        }
        let remote = StreamReader::try_new(bytes.as_slice(), None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let response = |batch: DfRecordBatch| {
            RecordBatch::from_df_record_batch(
                Arc::new(Schema::try_from(batch.schema()).unwrap()),
                batch,
            )
        };
        let regions = [RegionId::new(1024, 1), RegionId::new(1024, 2)];
        let exec = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("c", "s", "t"),
            regions.to_vec(),
            source,
            &advertised,
            Arc::new(TestRegionQueryHandler::new([
                (regions[0], response(local)),
                (regions[1], response(remote)),
            ])),
            QueryContext::arc(),
            2,
            None,
            false,
        )
        .unwrap()
        .with_raw_series_disjoint(false)
        .unwrap();
        let router = SeriesRepartitionExec::try_new(Arc::new(exec), 1).unwrap();
        let batches =
            datafusion::physical_plan::collect(Arc::new(router), Arc::new(TaskContext::default()))
                .await
                .unwrap();
        if remote_name == "metric" {
            assert_single_chain(&batches);
        } else {
            let raw = raw_test_series_schema();
            let chunks = batches
                .iter()
                .flat_map(|batch| {
                    frame::unpack_raw_series_frame(&raw, FrameLabelMode::Explicit, None, batch)
                        .unwrap()
                })
                .collect::<Vec<_>>();
            assert_eq!(chunks.len(), 1);
            let chunk = &chunks[0];
            assert!(chunk.is_last);
            assert_eq!(chunk.time.len(), 1);
            let name = chunk.metric.as_ref().unwrap().name().unwrap();
            assert!(matches!(
                (name, chunk.time.timestamp(0)),
                ("metric", Some(10)) | ("collision", Some(20))
            ));
        }
    }

    #[tokio::test]
    async fn stale_route_rejects_whole_series_fused_plan() {
        use crate::dist_plan::commutativity::tests::{fused_series_plan, table_scan_plan};

        let plan = fused_series_plan(table_scan_plan());
        assert!(
            requires_whole_series_routes(&plan).unwrap(),
            "physical planning recognizes a whole-series fused plan over a bare scan"
        );

        let session_state = SessionStateBuilder::new().build();
        let schema = plan.schema().as_arrow().clone();
        let exec = MergeScanExec::new(
            &session_state,
            TableName::new("catalog", "schema", "some_metric"),
            vec![RegionId::new(1024, 1), RegionId::new(1024, 2)],
            plan,
            &schema,
            Arc::new(TestRegionQueryHandler::default()),
            QueryContext::arc(),
            2,
            None,
            false,
        )
        .unwrap();
        let error = exec
            .with_raw_series_disjoint(false)
            .expect_err("a split route must not run the whole-series fused plan");
        let error = crate::error::Error::from(error);
        assert_eq!(error.status_code(), StatusCode::RequestOutdated);
    }

    #[tokio::test]
    async fn direct_raw_merge_validates_remote_then_exposes_fragmented_batches() {
        use common_query::series_frame::series_frame_ordering;
        use datafusion_expr::Extension;
        use datatypes::series::SeriesLabels;

        let source = LogicalPlan::Extension(Extension {
            node: Arc::new(raw_metric_source()),
        });
        let mut metadata = source.schema().as_arrow().metadata().clone();
        metadata.insert("test.frame.producer".into(), "preserve-me".into());
        let remote = Arc::new(ArrowSchema::new_with_metadata(
            source.schema().as_arrow().fields().clone(),
            metadata,
        ));
        let advertised = Arc::new(Schema::try_from(remote.clone()).unwrap());
        let raw = raw_test_series_schema();
        let chunk = RawSeriesChunk::try_new(
            &raw,
            Buffer::from(vec![1u8]),
            Some(SeriesLabels::try_new(Some(Arc::from("metric")), vec![]).unwrap()),
            RawTimestamps::try_new(ScalarBuffer::from(vec![10, 20])).unwrap(),
            SeriesFields::try_from_vec(vec![
                Samples::from_float(Float64Array::from(vec![1.0, 2.0])),
                Samples::from_float(Float64Array::from(vec![3.0, 4.0])),
            ])
            .unwrap(),
            true,
        )
        .unwrap();
        let packed = frame::pack_raw_series_chunk(&raw, FrameLabelMode::Explicit, None, &chunk)
            .unwrap()
            .remove(0);
        let packed = DfRecordBatch::try_new(remote.clone(), packed.columns().to_vec()).unwrap();
        let region = RegionId::new(1024, 1);
        for disjoint in [true, false] {
            let batch = RecordBatch::from_df_record_batch(advertised.clone(), packed.clone());
            let exec = MergeScanExec::new(
                &SessionStateBuilder::new().build(),
                TableName::new("c", "s", "t"),
                vec![region, RegionId::new(1024, 2)],
                source.clone(),
                &remote,
                Arc::new(TestRegionQueryHandler::with_responses(vec![(
                    region,
                    advertised.clone(),
                    vec![Ok(batch)],
                )])),
                QueryContext::arc(),
                2,
                None,
                false,
            )
            .unwrap()
            .with_raw_series_disjoint(disjoint)
            .unwrap();
            assert_eq!(exec.region_count(), 2);
            assert_eq!(exec.partition_count(), 2);
            assert_eq!(exec.remote_schema.as_ref(), remote.as_ref());
            assert_eq!(
                exec.schema().metadata().get("test.frame.producer"),
                Some(&"preserve-me".to_string())
            );
            let expected = if disjoint {
                SeriesOrdering::Contiguous
            } else {
                SeriesOrdering::Interleaved
            };
            assert_eq!(
                series_frame_ordering(exec.schema().as_ref()).unwrap(),
                expected
            );
            let schema = exec.schema();
            let batches = collect_merge_scan(exec).await.unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].schema(), schema);
            assert!(Arc::ptr_eq(&packed.columns()[0], &batches[0].columns()[0]));
        }
        let mut wrong_metadata = remote.metadata().clone();
        wrong_metadata.insert(
            "greptime.series.ordering".into(),
            "read_key_then_time".into(),
        );
        let wrong = Arc::new(
            Schema::try_from(Arc::new(ArrowSchema::new_with_metadata(
                remote.fields().clone(),
                wrong_metadata,
            )))
            .unwrap(),
        );
        let exec = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("c", "s", "t"),
            vec![region],
            source,
            &remote,
            Arc::new(TestRegionQueryHandler::with_responses(vec![(
                region,
                wrong,
                vec![],
            )])),
            QueryContext::arc(),
            1,
            None,
            false,
        )
        .unwrap()
        .with_raw_series_disjoint(false)
        .unwrap();
        assert!(
            collect_merge_scan(exec).await.is_err(),
            "the exposed schema must not weaken remote validation"
        );
    }

    #[tokio::test]
    async fn merge_scan_remote_schema_identity_rejects_later_raw_frame_inner_metadata_mismatch() {
        let region_id = RegionId::new(1024, 1);
        let raw = raw_test_series_schema();
        let mode = FrameLabelMode::Key;
        let decode = raw_test_label_decode();
        let frame = frame::series_frame_schema(&raw, mode, Some(&decode)).unwrap();
        let mut changed_metadata = frame.metadata().clone();
        changed_metadata.insert("greptime.series.marker".to_string(), "changed".to_string());
        let changed_schema = Arc::new(ArrowSchema::new_with_metadata(
            frame.fields().clone(),
            changed_metadata,
        ));
        let chunk = |values: [f64; 2], times: [i64; 2], last| {
            RawSeriesChunk::try_new(
                &raw,
                Buffer::from(vec![1u8, 2, 3]),
                None,
                RawTimestamps::try_new(ScalarBuffer::from(times.to_vec())).unwrap(),
                SeriesFields::try_from_vec(vec![
                    Samples::from_float(Float64Array::from(values.to_vec())),
                    Samples::from_float(Float64Array::from(vec![4.0, 5.0])),
                ])
                .unwrap(),
                last,
            )
            .unwrap()
        };
        let first = frame::pack_raw_series_chunk(
            &raw,
            mode,
            Some(&decode),
            &chunk([1.0, 2.0], [10, 20], false),
        )
        .unwrap()
        .remove(0);
        let mut second = frame::pack_raw_series_chunk(
            &raw,
            mode,
            Some(&decode),
            &chunk([3.0, 4.0], [30, 40], true),
        )
        .unwrap()
        .remove(0);
        second = DfRecordBatch::try_new(changed_schema, second.columns().to_vec()).unwrap();
        let advertised = Arc::new(Schema::try_from(frame.clone()).unwrap());
        let first = RecordBatch::from_df_record_batch(advertised.clone(), first);
        let second = RecordBatch::from_df_record_batch(advertised.clone(), second);
        let errors_before = merge_scan_schema_error_count_for_test();
        let exec = merge_scan_exec_with_handler(
            vec![region_id],
            frame.as_ref().clone(),
            Arc::new(TestRegionQueryHandler::with_responses(vec![(
                region_id,
                advertised,
                vec![Ok(first), Ok(second)],
            )])),
            1,
        );
        let mut stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        let emitted = stream.next().await.unwrap().unwrap();
        let decoded = frame::unpack_raw_series_frame(&raw, mode, Some(&decode), &emitted).unwrap();
        assert_eq!(decoded[0].time.timestamp(0), Some(10));
        assert!(matches!(
            decoded[0].fields.get(0).unwrap().sample(0),
            SampleRef::Float(1.0)
        ));
        assert!(stream.next().await.unwrap().is_err());
        assert!(stream.next().await.is_none());
        assert_eq!(merge_scan_schema_error_count_for_test(), errors_before + 1);
    }

    #[tokio::test]
    async fn merge_scan_remote_schema_identity_rejects_raw_frame_field_metadata_mismatch() {
        let region_id = RegionId::new(1024, 1);
        let raw = raw_test_series_schema();
        let expected =
            frame::series_frame_schema(&raw, FrameLabelMode::Key, Some(&raw_test_label_decode()))
                .unwrap();
        let frame_metadata = expected.metadata().clone();
        let fields = expected.fields().to_vec();
        let mut field_cases = Vec::new();
        let mut direct_metadata = fields.clone();
        direct_metadata[0] = Arc::new(fields[0].as_ref().clone().with_metadata(StdHashMap::from(
            [("semantic".to_string(), "changed".to_string())],
        )));
        field_cases.push(direct_metadata);

        let mut nested_metadata = fields.clone();
        let TestArrowDataType::Struct(children) = fields[2].data_type() else {
            panic!("raw frame time field must be a struct");
        };
        let mut children = children.to_vec();
        children[0] = children[0]
            .as_ref()
            .clone()
            .with_metadata(StdHashMap::from([(
                "semantic".to_string(),
                "changed".to_string(),
            )]))
            .into();
        nested_metadata[2] = fields[2]
            .as_ref()
            .clone()
            .with_data_type(TestArrowDataType::Struct(children.into()))
            .into();
        field_cases.push(nested_metadata);

        let mut changed_name = fields.clone();
        changed_name[0] = fields[0]
            .as_ref()
            .clone()
            .with_name("other".to_string())
            .into();
        field_cases.push(changed_name);
        let mut changed_type = fields.clone();
        changed_type[0] = fields[0]
            .as_ref()
            .clone()
            .with_data_type(TestArrowDataType::LargeBinary)
            .into();
        field_cases.push(changed_type);
        let mut changed_nullability = fields;
        changed_nullability[0] = changed_nullability[0]
            .as_ref()
            .clone()
            .with_nullable(true)
            .into();
        field_cases.push(changed_nullability);

        for (case_index, actual_fields) in field_cases.into_iter().enumerate() {
            let advertised = Arc::new(
                Schema::try_from(Arc::new(ArrowSchema::new_with_metadata(
                    actual_fields,
                    frame_metadata.clone(),
                )))
                .unwrap(),
            );
            let errors_before = merge_scan_schema_error_count_for_test();
            let result = collect_merge_scan(merge_scan_exec_with_handler(
                vec![region_id],
                expected.as_ref().clone(),
                Arc::new(TestRegionQueryHandler::with_responses(vec![(
                    region_id,
                    advertised,
                    vec![],
                )])),
                1,
            ))
            .await;
            assert!(result.is_err(), "field schema case {case_index} must fail");
            assert_eq!(
                merge_scan_schema_error_count_for_test(),
                errors_before + 1,
                "field schema case {case_index}"
            );
        }
    }

    #[tokio::test]
    async fn merge_scan_remote_schema_identity_preserves_valid_raw_frame_payload() {
        let region_id = RegionId::new(1024, 1);
        let raw = raw_test_series_schema();
        let decode = raw_test_label_decode();
        let expected_frame =
            frame::series_frame_schema(&raw, FrameLabelMode::Key, Some(&decode)).unwrap();
        let mut expected_metadata = expected_frame.metadata().clone();
        expected_metadata.insert("application.note".to_string(), "expected".to_string());
        let expected = Arc::new(ArrowSchema::new_with_metadata(
            expected_frame.fields().clone(),
            expected_metadata,
        ));
        let remote_schema = Arc::new(Schema::try_from(expected_frame.clone()).unwrap());
        let chunk = RawSeriesChunk::try_new(
            &raw,
            Buffer::from(vec![1u8, 2, 3]),
            None,
            RawTimestamps::try_new(ScalarBuffer::from(vec![10, 20])).unwrap(),
            SeriesFields::try_from_vec(vec![
                Samples::from_float(Float64Array::from(vec![Some(-0.0), None])),
                Samples::from_float(Float64Array::from(vec![
                    Some(f64::from_bits(0x7ff8_0000_0000_0042)),
                    Some(3.5),
                ])),
            ])
            .unwrap(),
            true,
        )
        .unwrap();
        let packed =
            frame::pack_raw_series_chunk(&raw, FrameLabelMode::Key, Some(&decode), &chunk).unwrap();
        let inner = packed.into_iter().next().unwrap();
        let original_columns = inner.columns().to_vec();
        let batch = RecordBatch::from_df_record_batch(remote_schema.clone(), inner);
        let result = collect_merge_scan(merge_scan_exec_with_handler(
            vec![region_id],
            expected.as_ref().clone(),
            Arc::new(TestRegionQueryHandler::with_responses(vec![(
                region_id,
                remote_schema,
                vec![Ok(batch)],
            )])),
            1,
        ))
        .await
        .unwrap();
        assert_eq!(result.len(), 1);
        for (original, returned) in original_columns.iter().zip(result[0].columns()) {
            assert!(Arc::ptr_eq(original, returned));
        }
        let decoded =
            frame::unpack_raw_series_frame(&raw, FrameLabelMode::Key, Some(&decode), &result[0]);
        let decoded = decoded.unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(
            decoded[0].identity.primary_key().unwrap().as_slice(),
            &[1, 2, 3]
        );
        assert!(decoded[0].is_last);
        assert_eq!(decoded[0].time.timestamp(0), Some(10));
        assert_eq!(decoded[0].time.timestamp(1), Some(20));
        match decoded[0].fields.get(0).unwrap().dense().unwrap() {
            DenseSamplesRef::Float(values) => {
                assert_eq!(values.value(0).to_bits(), (-0.0f64).to_bits());
                assert!(values.is_null(1));
            }
            _ => panic!("expected float samples"),
        }
        match decoded[0].fields.get(1).unwrap().dense().unwrap() {
            DenseSamplesRef::Float(values) => {
                assert_eq!(values.value(0).to_bits(), 0x7ff8_0000_0000_0042);
                assert_eq!(values.value(1), 3.5);
            }
            _ => panic!("expected float samples"),
        }
    }

    #[tokio::test]
    async fn merge_scan_remote_schema_identity_allows_top_level_metadata_version_mismatch() {
        let fields = expected_int64_schema().fields().clone();
        let expected = ArrowSchema::new_with_metadata(
            fields.clone(),
            StdHashMap::from([("greptime:version".to_string(), "1".to_string())]),
        );
        let remote_schema = Arc::new(
            Schema::try_from(Arc::new(ArrowSchema::new_with_metadata(
                fields,
                StdHashMap::from([("greptime:version".to_string(), "0".to_string())]),
            )))
            .unwrap(),
        );
        let batch = record_batch(
            remote_schema.clone(),
            vec![
                Arc::new(Int64Vector::from_slice([11])) as _,
                Arc::new(Int64Vector::from_slice([12])) as _,
            ],
        );
        let batches = collect_merge_scan(merge_scan_exec_with_handler(
            vec![RegionId::new(1024, 1)],
            expected.clone(),
            Arc::new(TestRegionQueryHandler::with_responses(vec![(
                RegionId::new(1024, 1),
                remote_schema,
                vec![Ok(batch)],
            )])),
            1,
        ))
        .await
        .unwrap();
        assert_eq!(batches[0].schema().as_ref(), &expected);
    }

    #[tokio::test]
    async fn merge_scan_remote_schema_identity_rejects_advertised_schema_inner_batch_mismatch() {
        let region_id = RegionId::new(1024, 1);
        let advertised_schema = int64_schema(&["a", "b"]);
        let inner_batch = record_batch(
            int64_schema(&["b", "a"]),
            vec![
                Arc::new(Int64Vector::from_slice([12])) as _,
                Arc::new(Int64Vector::from_slice([11])) as _,
            ],
        )
        .into_df_record_batch();
        let inner_schema = inner_batch.schema_ref().clone();
        let batch = RecordBatch::from_df_record_batch(advertised_schema.clone(), inner_batch);
        assert!(Arc::ptr_eq(
            advertised_schema.arrow_schema(),
            batch.schema.arrow_schema()
        ));
        assert!(!Arc::ptr_eq(
            advertised_schema.arrow_schema(),
            &inner_schema
        ));
        let exec = merge_scan_exec_with_handler(
            vec![region_id],
            expected_int64_schema(),
            Arc::new(TestRegionQueryHandler::with_responses(vec![(
                region_id,
                advertised_schema,
                vec![Ok(batch)],
            )])),
            1,
        );
        let errors_before = merge_scan_schema_error_count_for_test();
        assert!(collect_merge_scan(exec).await.is_err());
        assert_eq!(merge_scan_schema_error_count_for_test(), errors_before + 1);
    }

    #[tokio::test]
    async fn merge_scan_remote_schema_identity_rejects_unchecked_inner_extra_column() {
        let region_id = RegionId::new(1024, 1);
        let advertised_schema = int64_schema(&["a", "b"]);
        let inner_batch = record_batch(
            int64_schema(&["a", "b", "extra"]),
            vec![
                Arc::new(Int64Vector::from_slice([11])) as _,
                Arc::new(Int64Vector::from_slice([12])) as _,
                Arc::new(Int64Vector::from_slice([13])) as _,
            ],
        )
        .into_df_record_batch();
        assert!(!Arc::ptr_eq(
            advertised_schema.arrow_schema(),
            inner_batch.schema_ref()
        ));
        let batch = RecordBatch::from_df_record_batch(advertised_schema.clone(), inner_batch);
        let exec = merge_scan_exec_with_handler(
            vec![region_id],
            expected_int64_schema(),
            Arc::new(TestRegionQueryHandler::with_responses(vec![(
                region_id,
                advertised_schema,
                vec![Ok(batch)],
            )])),
            1,
        );
        assert!(collect_merge_scan(exec).await.is_err());
    }

    #[tokio::test]
    async fn merge_scan_remote_schema_identity_validates_structurally_equal_distinct_batch_schema()
    {
        let region_id = RegionId::new(1024, 1);
        let advertised_schema = int64_schema(&["a", "b"]);
        let inner_schema = Arc::new(
            Schema::try_from(Arc::new(advertised_schema.arrow_schema().as_ref().clone())).unwrap(),
        );
        let inner_batch = record_batch(
            inner_schema,
            vec![
                Arc::new(Int64Vector::from_slice([11])) as _,
                Arc::new(Int64Vector::from_slice([12])) as _,
            ],
        )
        .into_df_record_batch();
        assert_eq!(advertised_schema.arrow_schema(), inner_batch.schema_ref());
        assert!(!Arc::ptr_eq(
            advertised_schema.arrow_schema(),
            inner_batch.schema_ref()
        ));
        let batch = RecordBatch::from_df_record_batch(advertised_schema.clone(), inner_batch);
        let batches = collect_merge_scan(merge_scan_exec_with_handler(
            vec![region_id],
            expected_int64_schema(),
            Arc::new(TestRegionQueryHandler::with_responses(vec![(
                region_id,
                advertised_schema,
                vec![Ok(batch)],
            )])),
            1,
        ))
        .await
        .unwrap();
        assert_eq!(batches.len(), 1);
        assert_int64_batch(&batches[0], (11, 12));
    }

    #[test]
    fn merge_scan_apply_expressions_exposes_remote_dyn_filter_id() {
        let query_ctx = QueryContext::arc();
        let exec =
            remote_dyn_filter_test_exec(Arc::new(TestRegionQueryHandler::default()), query_ctx);
        let dyn_filter = install_remote_dyn_filter(&exec);
        let expected_expression_id = dyn_filter.expression_id();
        let mut expression_ids = Vec::new();

        exec.apply_expressions(&mut |expr| {
            expression_ids.push(expr.expression_id());
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();

        assert_eq!(expression_ids, vec![expected_expression_id]);
    }

    #[test]
    fn remote_dyn_filter_preflight_removes_parent_filter_after_dn_runtime_is_ready() {
        let remote_dyn_filter_producer_id = RemoteDynFilterProducerId::new(42);
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i32).alias("col1")])
            .unwrap()
            .build()
            .unwrap();

        let schema = plan.schema().as_arrow().clone();
        let table = TableName::new("catalog", "schema", "table");
        let regions = vec![RegionId::new(1024, 1)];
        let query_ctx = QueryContext::arc();
        let session_state = SessionStateBuilder::new().build();
        let handler = Arc::new(TestRegionQueryHandler::default());
        let exec = MergeScanExec::new(
            &session_state,
            table,
            regions,
            plan,
            &schema,
            handler,
            query_ctx,
            1,
            Some(remote_dyn_filter_producer_id),
            false,
        )
        .unwrap();
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("host", 0)) as Arc<_>],
            physical_lit(true) as _,
        )) as Arc<dyn datafusion_physical_expr::PhysicalExpr>;

        let propagation = exec
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter: dyn_filter,
                        child_results: vec![PushedDown::Yes],
                    }],
                    self_filters: Vec::new(),
                },
                &ConfigOptions::new(),
            )
            .unwrap();

        assert_eq!(exec.captured_remote_dyn_filters().len(), 1);
        assert!(matches!(propagation.filters.as_slice(), [PushedDown::Yes]));
    }

    #[test]
    fn scan_output_bytes_uses_plan_name() {
        let metrics = RecordBatchMetrics {
            plan_metrics: vec![PlanMetrics {
                plan: "SeqScan: region=1".to_string(),
                plan_name: REGION_SCAN_EXEC_NAME.to_string(),
                level: 0,
                metrics: vec![("output_bytes".to_string(), 42)],
                native: None,
                estimated_rows: None,
            }],
            ..Default::default()
        };

        assert_eq!(region_scan_output_bytes(&metrics), 42);
    }

    #[test]
    fn scan_output_bytes_defaults_to_zero_without_region_scan() {
        let metrics = RecordBatchMetrics {
            plan_metrics: vec![PlanMetrics {
                plan: "ProjectionExec".to_string(),
                plan_name: "ProjectionExec".to_string(),
                level: 0,
                metrics: vec![("output_bytes".to_string(), 42)],
                native: None,
                estimated_rows: None,
            }],
            ..Default::default()
        };

        assert_eq!(region_scan_output_bytes(&metrics), 0);
    }

    #[test]
    fn scan_output_bytes_sums_multiple_region_scans() {
        let metrics = RecordBatchMetrics {
            plan_metrics: vec![
                PlanMetrics {
                    plan: "RegionScanExec: region=1".to_string(),
                    plan_name: REGION_SCAN_EXEC_NAME.to_string(),
                    level: 0,
                    metrics: vec![("output_bytes".to_string(), 42)],
                    native: None,
                    estimated_rows: None,
                },
                PlanMetrics {
                    plan: "RegionScanExec: region=2".to_string(),
                    plan_name: REGION_SCAN_EXEC_NAME.to_string(),
                    level: 0,
                    metrics: vec![("output_bytes".to_string(), 18)],
                    native: None,
                    estimated_rows: None,
                },
            ],
            ..Default::default()
        };

        assert_eq!(region_scan_output_bytes(&metrics), 60);
    }

    #[test]
    fn merge_scan_reports_region_query_load_on_drop() {
        use store_api::metrics::{REGION_QUERY_CPU_TIME, REGION_QUERY_SCANNED_BYTES};

        // Each query-load test uses a distinct table ID because the region
        // counters are process-global and tests can run concurrently.
        let region_id = RegionId::new(7001, 10002);
        let region_id_label = region_id.to_string();
        let labels = [&region_id_label];
        let _ = REGION_QUERY_CPU_TIME.remove_label_values(&labels);
        let _ = REGION_QUERY_SCANNED_BYTES.remove_label_values(&labels);

        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i32).alias("col1")])
            .unwrap()
            .build()
            .unwrap();
        let schema = plan.schema().as_arrow().clone();
        let exec = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("catalog", "schema", "table"),
            vec![region_id],
            plan,
            &schema,
            Arc::new(TestRegionQueryHandler::default()),
            QueryContext::arc(),
            1,
            None,
            true,
        )
        .unwrap();

        let metrics = RecordBatchMetrics {
            elapsed_compute: 42,
            plan_metrics: vec![PlanMetrics {
                plan: "RegionScanExec: region=1".to_string(),
                plan_name: REGION_SCAN_EXEC_NAME.to_string(),
                level: 0,
                metrics: vec![("output_bytes".to_string(), 24)],
                native: None,
                estimated_rows: None,
            }],
            ..Default::default()
        };
        exec.sub_stage_metrics
            .lock()
            .unwrap()
            .insert(region_id, Arc::new(metrics));

        assert_eq!(REGION_QUERY_CPU_TIME.with_label_values(&labels).get(), 0);
        assert_eq!(
            REGION_QUERY_SCANNED_BYTES.with_label_values(&labels).get(),
            0
        );

        drop(exec);

        assert_eq!(REGION_QUERY_CPU_TIME.with_label_values(&labels).get(), 42);
        assert_eq!(
            REGION_QUERY_SCANNED_BYTES.with_label_values(&labels).get(),
            24
        );

        let _ = REGION_QUERY_CPU_TIME.remove_label_values(&labels);
        let _ = REGION_QUERY_SCANNED_BYTES.remove_label_values(&labels);
    }

    #[test]
    fn merge_scan_reports_query_load_with_metrics_region_id() {
        use store_api::metrics::{REGION_QUERY_CPU_TIME, REGION_QUERY_SCANNED_BYTES};

        let logical_region_id = RegionId::new(7002, 10002);
        let physical_region_id = RegionId::new(7002, 1);
        let logical_region_id_label = logical_region_id.to_string();
        let physical_region_id_label = physical_region_id.to_string();
        let logical_labels = [&logical_region_id_label];
        let physical_labels = [&physical_region_id_label];
        let _ = REGION_QUERY_CPU_TIME.remove_label_values(&logical_labels);
        let _ = REGION_QUERY_SCANNED_BYTES.remove_label_values(&logical_labels);
        let _ = REGION_QUERY_CPU_TIME.remove_label_values(&physical_labels);
        let _ = REGION_QUERY_SCANNED_BYTES.remove_label_values(&physical_labels);

        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i32).alias("col1")])
            .unwrap()
            .build()
            .unwrap();
        let schema = plan.schema().as_arrow().clone();
        let exec = MergeScanExec::new(
            &SessionStateBuilder::new().build(),
            TableName::new("catalog", "schema", "table"),
            vec![logical_region_id],
            plan,
            &schema,
            Arc::new(TestRegionQueryHandler::default()),
            QueryContext::arc(),
            1,
            None,
            true,
        )
        .unwrap();

        let metrics = RecordBatchMetrics {
            elapsed_compute: 42,
            query_load_region_id: Some(physical_region_id.as_u64()),
            plan_metrics: vec![PlanMetrics {
                plan: "RegionScanExec: region=1".to_string(),
                plan_name: REGION_SCAN_EXEC_NAME.to_string(),
                level: 0,
                metrics: vec![("output_bytes".to_string(), 24)],
                native: None,
                estimated_rows: None,
            }],
            ..Default::default()
        };
        exec.sub_stage_metrics
            .lock()
            .unwrap()
            .insert(logical_region_id, Arc::new(metrics));

        drop(exec);

        assert_eq!(
            REGION_QUERY_CPU_TIME
                .with_label_values(&logical_labels)
                .get(),
            0
        );
        assert_eq!(
            REGION_QUERY_SCANNED_BYTES
                .with_label_values(&logical_labels)
                .get(),
            0
        );
        assert_eq!(
            REGION_QUERY_CPU_TIME
                .with_label_values(&physical_labels)
                .get(),
            42
        );
        assert_eq!(
            REGION_QUERY_SCANNED_BYTES
                .with_label_values(&physical_labels)
                .get(),
            24
        );

        let _ = REGION_QUERY_CPU_TIME.remove_label_values(&logical_labels);
        let _ = REGION_QUERY_SCANNED_BYTES.remove_label_values(&logical_labels);
        let _ = REGION_QUERY_CPU_TIME.remove_label_values(&physical_labels);
        let _ = REGION_QUERY_SCANNED_BYTES.remove_label_values(&physical_labels);
    }

    fn join_test_scan() -> LogicalPlan {
        use datafusion::datasource::DefaultTableSource;
        use datafusion::datasource::empty::EmptyTable;

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("host", ArrowDataType::Utf8, false),
            Field::new("val", ArrowDataType::Int64, false),
        ]));
        let source = Arc::new(DefaultTableSource::new(Arc::new(EmptyTable::new(schema))));
        LogicalPlanBuilder::scan("t", source, None)
            .unwrap()
            .build()
            .unwrap()
    }

    #[test]
    fn test_merge_scan_join_bounds_are_separate_from_statistics() {
        use datafusion::functions_aggregate::expr_fn::count;
        use store_api::region_engine::RegionScanBounds;

        let base_scan = join_test_scan();
        let regions = vec![
            RegionId::new(1024, 1),
            RegionId::new(1024, 2),
            RegionId::new(1024, 3),
        ];

        // Only the ordering rule can see scan bounds.
        let exec_bounded = merge_scan_exec_with_plan(regions.clone(), base_scan.clone(), 4)
            .with_resolved_scan_bounds(Some(RegionScanBounds {
                max_rows: 120,
                scan_cost_bytes: 9_600,
            }));
        let stats = merge_scan_statistics(&exec_bounded);
        assert_eq!(exec_bounded.join_row_bound(), Some(120));
        assert_eq!(stats.num_rows, Precision::Absent);
        assert_eq!(stats.total_byte_size, Precision::Absent);

        // 2. With `LIMIT 20` across 3 regions (structural bound = 60), `join_row_bound()`
        // tightens `120` to `min(120, 60) == 60`. When bounds are missing (`None`), the
        // statistics keep `Inexact(60)` while `join_row_bound()` returns `None`.
        let limited_scan = LogicalPlanBuilder::from(base_scan.clone())
            .limit(0, Some(20))
            .unwrap()
            .build()
            .unwrap();
        let exec_limited_with_bounds =
            merge_scan_exec_with_plan(regions.clone(), limited_scan.clone(), 4)
                .with_resolved_scan_bounds(Some(RegionScanBounds {
                    max_rows: 120,
                    scan_cost_bytes: 9_600,
                }));
        assert_eq!(
            merge_scan_statistics(&exec_limited_with_bounds).num_rows,
            Precision::Inexact(60)
        );
        assert_eq!(exec_limited_with_bounds.join_row_bound(), Some(60));
        let exec_limited_missing = merge_scan_exec_with_plan(regions.clone(), limited_scan, 4);
        assert_eq!(
            merge_scan_statistics(&exec_limited_missing).num_rows,
            Precision::Inexact(60)
        );

        assert_eq!(exec_limited_missing.join_row_bound(), None);

        // 3. Empty-input scalar `COUNT(*)` fails `remote_plan_preserves_scan_upper_bound` and
        // preserves `Inexact(regions.len())` (3), never `Inexact(0)`.
        let scalar_count = LogicalPlanBuilder::from(base_scan.clone())
            .aggregate(Vec::<Expr>::new(), vec![count(lit(1))])
            .unwrap()
            .build()
            .unwrap();
        let exec_scalar_count = merge_scan_exec_with_plan(regions.clone(), scalar_count, 4)
            .with_resolved_scan_bounds(Some(RegionScanBounds {
                max_rows: 0,
                scan_cost_bytes: 0,
            }));
        assert_eq!(
            merge_scan_statistics(&exec_scalar_count).num_rows,
            Precision::Inexact(3)
        );

        assert_eq!(exec_scalar_count.join_row_bound(), None);
    }

    #[test]
    fn test_join_selection_skips_local_residual_filter() {
        use datafusion::physical_optimizer::PhysicalOptimizerRule;
        use datafusion::physical_optimizer::join_selection::JoinSelection;
        use datafusion::physical_plan::filter::FilterExec;
        use datafusion::physical_plan::joins::{HashJoinExec, JoinOn, PartitionMode};
        use datafusion_common::JoinType;
        use datafusion_physical_expr::expressions::{Column, LikeExpr, Literal};
        use store_api::region_engine::RegionScanBounds;

        use crate::optimizer::reorder_partitioned_join::ReorderPartitionedJoin;

        let base_scan = join_test_scan();
        let regions = vec![RegionId::new(1024, 1), RegionId::new(1024, 2)];
        let left_merge = Arc::new(
            merge_scan_exec_with_plan(regions.clone(), base_scan.clone(), 4)
                .with_resolved_scan_bounds(Some(RegionScanBounds {
                    max_rows: 500_000,
                    scan_cost_bytes: 4_000_000,
                })),
        );
        assert_eq!(
            merge_scan_statistics(&left_merge).num_rows,
            Precision::Absent
        );

        // Leaking the bound would let FilterExec scale it to 100,000 and
        // select CollectLeft. Looking through this filter would also swap
        // the raw 500,000-row side with the 200,000-row side.
        let pred: Arc<dyn datafusion_physical_expr::PhysicalExpr> = Arc::new(LikeExpr::new(
            false,
            false,
            Arc::new(Column::new("host", 0)),
            Arc::new(Literal::new(datafusion_common::ScalarValue::Utf8(Some(
                "a%".to_string(),
            )))),
        ));
        let filtered_left: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(pred, left_merge).unwrap());
        let filter_stats = StatisticsContext::new()
            .compute(filtered_left.as_ref(), &StatisticsArgs::new())
            .unwrap();
        assert_eq!(filter_stats.num_rows, Precision::Absent);

        let right_merge: Arc<dyn ExecutionPlan> = Arc::new(
            merge_scan_exec_with_plan(regions, base_scan, 4).with_resolved_scan_bounds(Some(
                RegionScanBounds {
                    max_rows: 200_000,
                    scan_cost_bytes: 16_000_000,
                },
            )),
        );
        let on: JoinOn = vec![(
            Arc::new(Column::new("host", 0)),
            Arc::new(Column::new("host", 0)),
        )];
        let initial_join: Arc<dyn ExecutionPlan> = Arc::new(
            HashJoinExec::try_new(
                filtered_left,
                right_merge,
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::Auto,
                datafusion_common::NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        );
        let mut cfg = datafusion::config::ConfigOptions::default();
        cfg.execution.target_partitions = 4;
        cfg.extensions
            .insert(crate::dist_plan::JoinScanBoundsOptions {
                enabled: true,
                ..Default::default()
            });
        let optimized = JoinSelection::new().optimize(initial_join, &cfg).unwrap();
        let optimized = ReorderPartitionedJoin.optimize(optimized, &cfg).unwrap();
        let join = optimized.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(*join.partition_mode(), PartitionMode::Partitioned);
        assert!(join.left().is::<FilterExec>());
    }
}
