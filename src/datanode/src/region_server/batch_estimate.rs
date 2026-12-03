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

//! Batch memory-only scan row estimation handler on [`RegionServer`].

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::{FlightDescriptor, FlightInfo};
use async_trait::async_trait;
use bytes::Bytes;
use common_query::request::{
    BatchScanEstimateRequest, BatchScanEstimateWireRequest, BatchScanEstimateWireResponse,
};
use common_telemetry::debug;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider, TableProvider};
use datafusion::datasource::empty::EmptyTable;
use datafusion::error::Result as DfResult;
use datafusion_common::Column;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_expr::utils::expr_to_columns;
use datafusion_expr::{BinaryExpr, Expr, FetchType, LogicalPlan, Operator, SkipType};
use datatypes::arrow::datatypes::{Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use query::dist_plan::query_context_has_sequence_or_flow_fences;
use servers::error::SuspendedSnafu;
use session::context::{QueryContext, QueryContextRef};
use snafu::ensure;
use store_api::region_engine::{ExpectedScanColumn, RegionScanEstimateRequest};
use store_api::storage::RegionId;
use tonic::{Response, Result as TonicResult, Status as TonicStatus};

use crate::region_server::catalog::InternalTableKind;
use crate::region_server::{RegionEngineWithStatus, RegionServer};

#[derive(Clone, Debug)]
struct ExtractedScanPlan {
    expected_columns: Vec<ExpectedScanColumn>,
    filters: Vec<Expr>,
    limit: Option<usize>,
}

/// Pure in-memory catalog list backed only by the caller's captured Arrow table schema.
///
/// Never touches [`NameAwareCatalogList`](crate::region_server::catalog::NameAwareCatalogList),
/// never inspects storage, never binds to `region_ids[0]`, and preserves the exact Arrow types
/// encoded by the frontend.
#[derive(Clone, Debug)]
struct SchemaOnlyCatalogList {
    catalog: Arc<SchemaOnlyCatalogProvider>,
}

impl SchemaOnlyCatalogList {
    fn new(schema: ArrowSchemaRef) -> Self {
        let schema_provider = Arc::new(SchemaOnlySchemaProvider {
            table: Arc::new(EmptyTable::new(schema)),
        });
        Self {
            catalog: Arc::new(SchemaOnlyCatalogProvider { schema_provider }),
        }
    }
}

impl CatalogProviderList for SchemaOnlyCatalogList {
    fn register_catalog(
        &self,
        _name: String,
        _catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        None
    }

    fn catalog_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn catalog(&self, _name: &str) -> Option<Arc<dyn CatalogProvider>> {
        Some(self.catalog.clone())
    }
}

#[derive(Clone, Debug)]
struct SchemaOnlyCatalogProvider {
    schema_provider: Arc<SchemaOnlySchemaProvider>,
}

impl CatalogProvider for SchemaOnlyCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn schema(&self, _name: &str) -> Option<Arc<dyn SchemaProvider>> {
        Some(self.schema_provider.clone())
    }
}

#[derive(Clone, Debug)]
struct SchemaOnlySchemaProvider {
    table: Arc<dyn TableProvider>,
}

#[async_trait]
impl SchemaProvider for SchemaOnlySchemaProvider {
    fn table_names(&self) -> Vec<String> {
        Vec::new()
    }

    async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        if InternalTableKind::is_reserved_name(name) {
            return Ok(None);
        }
        Ok(Some(self.table.clone()))
    }

    fn table_exist(&self, name: &str) -> bool {
        !InternalTableKind::is_reserved_name(name)
    }
}

impl RegionServer {
    /// Estimates expected output rows for a batch of regions sharing a remote scan subplan.
    ///
    /// Never acquires the query execution semaphore (`self.inner.parallelism`), never mutates
    /// [`QueryContext`] snapshot or remote dynamic filter state, and degrades unsupported or
    /// unavailable regions to `None`.
    pub async fn handle_batch_estimate(
        &self,
        request: BatchScanEstimateRequest,
    ) -> Vec<(RegionId, Option<u64>)> {
        let deadline = Instant::now() + request.timeout;
        let query_ctx = match request
            .header
            .as_ref()
            .map(QueryContext::try_from)
            .transpose()
        {
            Ok(Some(ctx)) => Arc::new(ctx),
            Ok(None) => QueryContext::arc(),
            Err(err) => {
                debug!(
                    "Batch scan estimate rejected invalid QueryContext header: {}",
                    err
                );
                return unknown_estimates(&request.region_ids);
            }
        };
        self.handle_batch_estimate_with_deadline(request, query_ctx, deadline)
            .await
    }

    pub(crate) async fn handle_flight_batch_estimate(
        &self,
        descriptor: FlightDescriptor,
    ) -> TonicResult<Response<FlightInfo>> {
        ensure!(!self.is_suspended(), SuspendedSnafu);

        if descriptor.r#type != DescriptorType::Cmd as i32 {
            return Err(TonicStatus::invalid_argument(
                "Expected Cmd FlightDescriptor for batch scan estimate",
            ));
        }

        let wire_request = BatchScanEstimateWireRequest::from_slice(descriptor.cmd.as_ref())
            .map_err(TonicStatus::invalid_argument)?;
        let timeout = wire_request.timeout();
        let deadline = Instant::now() + timeout;
        let region_ids = wire_request.decoded_region_ids();

        if region_ids.is_empty() || timeout.is_zero() || Instant::now() >= deadline {
            return encode_flight_estimate_response(&unknown_estimates(&region_ids));
        }

        let header = wire_request
            .decode_header()
            .map_err(TonicStatus::invalid_argument)?;
        let table_schema = wire_request
            .decode_table_schema()
            .map_err(TonicStatus::invalid_argument)?;

        let query_ctx = match header.as_ref().map(QueryContext::try_from).transpose() {
            Ok(Some(ctx)) => Arc::new(ctx),
            Ok(None) => QueryContext::arc(),
            Err(err) => {
                debug!(
                    "Flight batch scan estimate degraded on QueryContext conversion: {}",
                    err
                );
                return encode_flight_estimate_response(&unknown_estimates(&region_ids));
            }
        };
        if query_context_has_sequence_or_flow_fences(&query_ctx) {
            return encode_flight_estimate_response(&unknown_estimates(&region_ids));
        }

        let engine_ctx = match self.inner.query_engine.engine_context(query_ctx.clone()) {
            Ok(ctx) => ctx,
            Err(err) => {
                debug!(
                    "Flight batch scan estimate degraded on engine_context: {}",
                    err
                );
                return encode_flight_estimate_response(&unknown_estimates(&region_ids));
            }
        };

        let decoder = match engine_ctx.new_plan_decoder() {
            Ok(decoder) => decoder,
            Err(err) => {
                debug!(
                    "Flight batch scan estimate degraded on plan decoder creation: {}",
                    err
                );
                return encode_flight_estimate_response(&unknown_estimates(&region_ids));
            }
        };

        // Decode the shared Substrait plan exactly once against a pure in-memory schema source.
        let catalog_list = Arc::new(SchemaOnlyCatalogList::new(table_schema.clone()));
        let plan = match decoder
            .decode(
                Bytes::from(wire_request.substrait_plan),
                catalog_list,
                false,
            )
            .await
        {
            Ok(plan) => plan,
            Err(err) => {
                debug!(
                    "Flight batch scan estimate degraded on Substrait plan decode: {}",
                    err
                );
                return encode_flight_estimate_response(&unknown_estimates(&region_ids));
            }
        };

        let request = BatchScanEstimateRequest {
            header,
            table_id: wire_request.table_id,
            table_schema,
            region_ids,
            plan: Arc::new(plan),
            timeout,
            max_work_units: wire_request.max_work_units,
        };
        let estimates = self
            .handle_batch_estimate_with_deadline(request, query_ctx, deadline)
            .await;
        encode_flight_estimate_response(&estimates)
    }

    async fn handle_batch_estimate_with_deadline(
        &self,
        request: BatchScanEstimateRequest,
        query_ctx: QueryContextRef,
        deadline: Instant,
    ) -> Vec<(RegionId, Option<u64>)> {
        if self.is_suspended()
            || request.region_ids.is_empty()
            || Instant::now() >= deadline
            || query_context_has_sequence_or_flow_fences(&query_ctx)
        {
            return unknown_estimates(&request.region_ids);
        }

        let Some(extracted) =
            extract_estimable_scan_plan(request.plan.as_ref(), request.table_schema.as_ref())
        else {
            return unknown_estimates(&request.region_ids);
        };

        let table_id = request.table_id;
        let mut remaining_work_units = request.max_work_units;
        let region_consumed = Arc::new(AtomicUsize::new(0));
        let mut out = Vec::with_capacity(request.region_ids.len());

        for &region_id in &request.region_ids {
            if region_id.table_id() != table_id
                || Instant::now() >= deadline
                || remaining_work_units == Some(0)
            {
                out.push((region_id, None));
                continue;
            }
            if query_ctx.get_snapshot(region_id.as_u64()).is_some()
                || query_ctx.sst_min_sequence(region_id.as_u64()).is_some()
            {
                out.push((region_id, None));
                continue;
            }

            let engine = match self.inner.region_map.get(&region_id) {
                Some(entry) => match entry.value() {
                    RegionEngineWithStatus::Ready(engine) => engine.clone(),
                    RegionEngineWithStatus::Registering(_)
                    | RegionEngineWithStatus::Deregistering(_) => {
                        out.push((region_id, None));
                        continue;
                    }
                },
                None => {
                    out.push((region_id, None));
                    continue;
                }
            };

            region_consumed.store(0, Ordering::Relaxed);
            let engine_req = RegionScanEstimateRequest {
                expected_columns: extracted.expected_columns.clone(),
                filters: extracted.filters.clone(),
                limit: extracted.limit,
                deadline: Some(deadline),
                max_work_units: remaining_work_units,
                consumed_work_units: remaining_work_units.map(|_| region_consumed.clone()),
            };
            let result = engine.estimate_scan_rows(region_id, engine_req).await;
            if let Some(rem) = &mut remaining_work_units {
                let used = region_consumed.load(Ordering::Relaxed).max(1);
                *rem = rem.saturating_sub(used);
            }
            match result {
                Ok(Some(rows)) => {
                    let capped = match extracted.limit {
                        Some(fetch) => rows.min(u64::try_from(fetch).unwrap_or(u64::MAX)),
                        None => rows,
                    };
                    out.push((region_id, Some(capped)));
                }
                Ok(None) | Err(_) => out.push((region_id, None)),
            }
        }

        out
    }
}

fn unknown_estimates(region_ids: &[RegionId]) -> Vec<(RegionId, Option<u64>)> {
    region_ids.iter().map(|&id| (id, None)).collect()
}

fn encode_flight_estimate_response(
    estimates: &[(RegionId, Option<u64>)],
) -> TonicResult<Response<FlightInfo>> {
    let bytes = BatchScanEstimateWireResponse::from_estimates(estimates)
        .to_bytes()
        .map_err(TonicStatus::internal)?;
    Ok(Response::new(
        FlightInfo::new().with_app_metadata(Bytes::from(bytes)),
    ))
}

fn update_min_limit(slot: &mut Option<usize>, candidate: usize) {
    *slot = Some(slot.map_or(candidate, |cur| cur.min(candidate)));
}

fn split_conjunction_expr(expr: &Expr, out: &mut Vec<Expr>) {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => {
            split_conjunction_expr(left, out);
            split_conjunction_expr(right, out);
        }
        other => out.push(other.clone()),
    }
}

fn expr_has_disallowed_nodes(expr: &Expr) -> bool {
    let mut disallowed = false;
    let _ = expr.apply(|node| {
        if matches!(
            node,
            Expr::ScalarSubquery(_)
                | Expr::InSubquery(_)
                | Expr::Exists(_)
                | Expr::OuterReferenceColumn(_, _)
                | Expr::Placeholder(_)
                | Expr::AggregateFunction(_)
                | Expr::WindowFunction(_)
                | Expr::GroupingSet(_)
        ) {
            disallowed = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    disallowed
}

fn unqualify_expr_columns(expr: Expr) -> DfResult<Expr> {
    Ok(expr
        .transform_up(|node| match node {
            Expr::Column(col) if col.relation.is_some() => Ok(Transformed::yes(Expr::Column(
                Column::new_unqualified(col.name),
            ))),
            other => Ok(Transformed::no(other)),
        })?
        .data)
}

/// Strictly validates the remote subplan top-down and extracts its static scan parameters.
///
/// Allowed operator chain:
/// optional outer literal `Limit(skip=0, fetch=Some(k))` -> pure column `Projection` /
/// `SubqueryAlias` / `Sort` -> `Filter` -> `TableScan`.
///
/// Rejects `Aggregate`, `Window`, `Distinct`, `Join`, `skip > 0`, non-column `Projection`,
/// and any `Limit` / `Sort(fetch)` / `TableScan(fetch)` appearing below a `Filter`.
fn extract_estimable_scan_plan(
    plan: &LogicalPlan,
    table_schema: &ArrowSchema,
) -> Option<ExtractedScanPlan> {
    let mut seen_filter = false;
    let mut per_region_limit: Option<usize> = None;
    let mut raw_filters: Vec<Expr> = Vec::new();
    let mut referenced_columns: BTreeSet<String> = BTreeSet::new();
    let mut cur = plan;

    loop {
        match cur {
            LogicalPlan::Limit(limit) => {
                if seen_filter {
                    return None;
                }
                match limit.get_skip_type() {
                    Ok(SkipType::Literal(0)) => {}
                    _ => return None,
                }
                match limit.get_fetch_type() {
                    Ok(FetchType::Literal(Some(fetch))) => {
                        update_min_limit(&mut per_region_limit, fetch);
                    }
                    Ok(FetchType::Literal(None)) => {}
                    _ => return None,
                }
                cur = &limit.input;
            }
            LogicalPlan::Sort(sort) => {
                if let Some(fetch) = sort.fetch {
                    if seen_filter {
                        return None;
                    }
                    update_min_limit(&mut per_region_limit, fetch);
                }
                for sort_expr in &sort.expr {
                    if expr_has_disallowed_nodes(&sort_expr.expr) {
                        return None;
                    }
                    let mut cols = std::collections::HashSet::new();
                    expr_to_columns(&sort_expr.expr, &mut cols).ok()?;
                    for col in cols {
                        referenced_columns.insert(col.name);
                    }
                }
                cur = &sort.input;
            }
            LogicalPlan::SubqueryAlias(alias) => {
                cur = &alias.input;
            }
            LogicalPlan::Projection(proj) => {
                for expr in &proj.expr {
                    match expr {
                        Expr::Column(col) => {
                            referenced_columns.insert(col.name.clone());
                        }
                        Expr::Alias(alias) => match alias.expr.as_ref() {
                            Expr::Column(col) => {
                                if seen_filter && alias.name != col.name {
                                    return None;
                                }
                                referenced_columns.insert(col.name.clone());
                            }
                            _ => return None,
                        },
                        _ => return None,
                    }
                }
                cur = &proj.input;
            }
            LogicalPlan::Filter(filter) => {
                seen_filter = true;
                if expr_has_disallowed_nodes(&filter.predicate) {
                    return None;
                }
                split_conjunction_expr(&filter.predicate, &mut raw_filters);
                cur = &filter.input;
            }
            LogicalPlan::TableScan(scan) => {
                if InternalTableKind::is_reserved_name(scan.table_name.table()) {
                    return None;
                }
                if let Some(fetch) = scan.fetch {
                    if seen_filter {
                        return None;
                    }
                    update_min_limit(&mut per_region_limit, fetch);
                }
                for filter in &scan.filters {
                    if expr_has_disallowed_nodes(filter) {
                        return None;
                    }
                    split_conjunction_expr(filter, &mut raw_filters);
                }

                if let Some(projection) = &scan.projection {
                    let source_schema = scan.source.schema();
                    for &idx in projection {
                        let field = source_schema.fields().get(idx)?;
                        referenced_columns.insert(field.name().clone());
                    }
                } else {
                    for field in scan.projected_schema.fields() {
                        referenced_columns.insert(field.name().clone());
                    }
                }

                let mut deduped_filters = Vec::with_capacity(raw_filters.len());
                for expr in raw_filters {
                    let expr = unqualify_expr_columns(expr).ok()?;
                    let mut cols = std::collections::HashSet::new();
                    expr_to_columns(&expr, &mut cols).ok()?;
                    for col in cols {
                        referenced_columns.insert(col.name);
                    }
                    if !deduped_filters.contains(&expr) {
                        deduped_filters.push(expr);
                    }
                }

                let mut expected_columns = Vec::with_capacity(referenced_columns.len());
                for col_name in referenced_columns {
                    let field = table_schema.field_with_name(&col_name).ok()?;
                    expected_columns.push(ExpectedScanColumn {
                        name: field.name().clone(),
                        data_type: field.data_type().clone(),
                        is_nullable: field.is_nullable(),
                    });
                }

                return Some(ExtractedScanPlan {
                    expected_columns,
                    filters: deduped_filters,
                    limit: per_region_limit,
                });
            }
            _ => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use api::v1::helper::row;
    use api::v1::value::ValueData;
    use api::v1::{Rows, SemanticType};
    use arrow_flight::flight_service_server::FlightServiceServer;
    use client::Client;
    use client::region::RegionRequester;
    use common_grpc::channel_manager::ChannelManager;
    use common_meta::node_manager::Datanode;
    use common_runtime::runtime::BuilderBuild;
    use datafusion::functions_aggregate::count::count;
    use datafusion_common::ScalarValue;
    use datafusion_expr::{LogicalPlanBuilder, LogicalTableSource, col, lit};
    use datatypes::arrow::datatypes::{DataType, Field, TimeUnit};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use mito2::config::MitoConfig;
    use mito2::test_util::{TestEnv, flush_region, put_rows, rows_schema};
    use query::QueryEngineFactory;
    use query::dummy_catalog::DummyCatalogManager;
    use query::options::QueryOptions;
    use servers::grpc::FlightCompression;
    use servers::grpc::flight::{FlightCraft, FlightCraftRef, FlightCraftWrapper};
    use store_api::metadata::ColumnMetadata;
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::{PathType, RegionCreateRequest, RegionRequest};
    use tokio::net::TcpListener;

    use super::*;
    use crate::event_listener::NoopRegionServerEventListener;
    use crate::region_server::DummyTableProviderFactory;

    fn events_arrow_schema() -> ArrowSchemaRef {
        Arc::new(ArrowSchema::new(vec![
            Field::new("device_id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]))
    }

    fn build_events_create(table_dir: &str) -> RegionCreateRequest {
        let mut options = std::collections::HashMap::new();
        options.insert("append_mode".to_string(), "true".to_string());
        RegionCreateRequest {
            engine: "mito".to_string(),
            column_metadatas: vec![
                ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "device_id",
                        ConcreteDataType::int64_datatype(),
                        false,
                    ),
                    semantic_type: SemanticType::Tag,
                    column_id: 0,
                },
                ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "label",
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    semantic_type: SemanticType::Field,
                    column_id: 1,
                },
                ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "ts",
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                    semantic_type: SemanticType::Timestamp,
                    column_id: 2,
                },
            ],
            primary_key: vec![0],
            options,
            table_dir: table_dir.to_string(),
            path_type: PathType::Bare,
            partition_expr_json: None,
            requirements: Default::default(),
        }
    }

    fn ts_ms(ms: i64) -> Expr {
        Expr::Literal(ScalarValue::TimestampMillisecond(Some(ms), None), None)
    }

    #[test]
    fn subplan_whitelist_accepts_valid_shapes_and_rejects_disallowed_plans() {
        let schema = events_arrow_schema();
        let source = Arc::new(LogicalTableSource::new(schema.clone()));

        // Valid: Limit(0, 50) -> Projection -> SubqueryAlias -> Filter -> TableScan(with duplicate filter)
        let pred = col("ts")
            .gt_eq(ts_ms(0))
            .and(col("ts").lt(ts_ms(1000)))
            .and(col("device_id").is_not_null());
        let valid = LogicalPlanBuilder::scan_with_filters(
            "events",
            source.clone(),
            Some(vec![0, 1, 2]),
            vec![col("device_id").is_not_null()],
        )
        .unwrap()
        .filter(pred)
        .unwrap()
        .alias("e")
        .unwrap()
        .project(vec![col("e.device_id"), col("e.label"), col("e.ts")])
        .unwrap()
        .limit(0, Some(50))
        .unwrap()
        .build()
        .unwrap();

        let extracted = extract_estimable_scan_plan(&valid, schema.as_ref()).expect("valid scan");
        assert_eq!(extracted.limit, Some(50));
        // `device_id IS NOT NULL` appeared in both TableScan.filters and outer Filter; must deduplicate to 3 conjuncts!
        assert_eq!(extracted.filters.len(), 3);
        assert_eq!(extracted.expected_columns.len(), 3);

        // Reject: skip > 0
        let skip_plan = LogicalPlanBuilder::scan("events", source.clone(), None)
            .unwrap()
            .limit(1, Some(50))
            .unwrap()
            .build()
            .unwrap();
        assert!(extract_estimable_scan_plan(&skip_plan, schema.as_ref()).is_none());

        // Reject: Filter above Limit
        let filter_over_limit = LogicalPlanBuilder::scan("events", source.clone(), None)
            .unwrap()
            .limit(0, Some(5))
            .unwrap()
            .filter(col("device_id").is_not_null())
            .unwrap()
            .build()
            .unwrap();
        assert!(extract_estimable_scan_plan(&filter_over_limit, schema.as_ref()).is_none());

        // Reject: Aggregate
        let agg_plan = LogicalPlanBuilder::scan("events", source.clone(), None)
            .unwrap()
            .aggregate(vec![col("device_id")], vec![count(col("ts"))])
            .unwrap()
            .limit(0, Some(5))
            .unwrap()
            .build()
            .unwrap();
        assert!(extract_estimable_scan_plan(&agg_plan, schema.as_ref()).is_none());

        // Reject: Distinct
        let distinct_plan = LogicalPlanBuilder::scan("events", source.clone(), None)
            .unwrap()
            .distinct()
            .unwrap()
            .build()
            .unwrap();
        assert!(extract_estimable_scan_plan(&distinct_plan, schema.as_ref()).is_none());

        // Reject: non-column Projection expression
        let computed_proj = LogicalPlanBuilder::scan("events", source.clone(), None)
            .unwrap()
            .project(vec![col("device_id") + lit(1i64)])
            .unwrap()
            .build()
            .unwrap();
        assert!(extract_estimable_scan_plan(&computed_proj, schema.as_ref()).is_none());

        // Reject: reserved internal inspection table
        let inspect_plan = LogicalPlanBuilder::scan(
            store_api::sst_entry::StorageSstEntry::reserved_table_name_for_inspection(),
            source,
            None,
        )
        .unwrap()
        .build()
        .unwrap();
        assert!(extract_estimable_scan_plan(&inspect_plan, schema.as_ref()).is_none());
    }

    #[tokio::test]
    async fn flight_get_flight_info_forwards_through_arc_and_bypasses_query_semaphore() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                default_flat_format: true,
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;

        let r0 = RegionId::new(200, 0);
        let r1 = RegionId::new(200, 1);
        let wrong_table_region = RegionId::new(201, 0);

        for (region_id, dir, count) in [(r0, "events_r0", 400i64), (r1, "events_r1", 600i64)] {
            let create = build_events_create(dir);
            let schema = rows_schema(&create);
            engine
                .handle_request(region_id, RegionRequest::Create(create))
                .await
                .unwrap();
            let rows = (0..count)
                .map(|i| {
                    row(vec![
                        ValueData::I64Value(i % 50),
                        ValueData::StringValue("lbl".to_string()),
                        ValueData::TimestampMillisecondValue(i * 10),
                    ])
                })
                .collect();
            put_rows(&engine, region_id, Rows { schema, rows }).await;
            flush_region(&engine, region_id, None).await;
        }

        let catalog_manager = DummyCatalogManager::arc();
        let query_engine = QueryEngineFactory::new(
            catalog_manager,
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();
        let runtime = common_runtime::Builder::default()
            .worker_threads(2)
            .build()
            .unwrap();
        // Configure max_concurrent_queries = 1 and exhaust the semaphore to prove
        // `handle_batch_estimate` never acquires execution permits.
        let mut region_server = RegionServer::with_table_provider(
            query_engine,
            runtime,
            Box::new(NoopRegionServerEventListener),
            Arc::new(DummyTableProviderFactory),
            1,
            Duration::from_millis(1),
            FlightCompression::default(),
        );
        let engine_ref: store_api::region_engine::RegionEngineRef = Arc::new(engine);
        region_server.register_engine(engine_ref.clone());
        region_server.register_test_region(r0, engine_ref.clone());
        region_server.register_test_region(r1, engine_ref);
        let _held_permit = region_server
            .inner
            .parallelism
            .as_ref()
            .unwrap()
            .acquire()
            .await
            .expect("exhaust query semaphore");

        // Serve through `FlightCraftRef` (`Arc<dyn FlightCraft>`) + `FlightCraftWrapper`
        // to exercise all three `FlightCraft` forwarding layers over real TCP gRPC!
        let craft_ref: FlightCraftRef = Arc::new(region_server);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server_handle = tokio::spawn(async move {
            let incoming = async_stream::stream! {
                loop {
                    yield listener.accept().await.map(|(stream, _)| stream);
                }
            };
            tonic::transport::Server::builder()
                .add_service(FlightServiceServer::new(FlightCraftWrapper(craft_ref)))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });

        let client = Client::with_query_and_control_managers(
            ChannelManager::new(),
            ChannelManager::new(),
            vec![addr],
        );
        let requester = RegionRequester::new(client, false, false);

        let schema = events_arrow_schema();
        let source = Arc::new(LogicalTableSource::new(schema.clone()));
        let scan_plan = LogicalPlanBuilder::scan("events", source, Some(vec![0, 1, 2]))
            .unwrap()
            .filter(col("ts").gt_eq(ts_ms(0)).and(col("ts").lt(ts_ms(10_000))))
            .unwrap()
            .alias("e")
            .unwrap()
            .project(vec![col("e.device_id"), col("e.label"), col("e.ts")])
            .unwrap()
            .build()
            .unwrap();

        let estimates = requester
            .handle_batch_estimate(BatchScanEstimateRequest {
                header: None,
                table_id: 200,
                table_schema: schema.clone(),
                region_ids: vec![r0, r1, wrong_table_region],
                plan: Arc::new(scan_plan.clone()),
                timeout: Duration::from_secs(2),
                max_work_units: Some(4096),
            })
            .await
            .unwrap();

        assert_eq!(
            estimates,
            vec![(r0, Some(400)), (r1, Some(600)), (wrong_table_region, None),]
        );

        // Also verify outer `Limit(0, 250)` caps per-region estimates (`min(400, 250) = 250`, `min(600, 250) = 250`).
        let limited_plan = LogicalPlanBuilder::from(scan_plan.clone())
            .limit(0, Some(250))
            .unwrap()
            .build()
            .unwrap();
        let capped = requester
            .handle_batch_estimate(BatchScanEstimateRequest {
                header: None,
                table_id: 200,
                table_schema: schema.clone(),
                region_ids: vec![r0, r1],
                plan: Arc::new(limited_plan),
                timeout: Duration::from_secs(2),
                max_work_units: Some(4096),
            })
            .await
            .unwrap();
        assert_eq!(capped, vec![(r0, Some(250)), (r1, Some(250))]);

        // [P1-1] Nullability mismatch (`label` claimed NOT NULL in caller schema while nullable in region) -> None!
        let mismatched_nullability_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("device_id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let null_mismatch = requester
            .handle_batch_estimate(BatchScanEstimateRequest {
                header: None,
                table_id: 200,
                table_schema: mismatched_nullability_schema,
                region_ids: vec![r0, r1],
                plan: Arc::new(scan_plan.clone()),
                timeout: Duration::from_secs(2),
                max_work_units: Some(4096),
            })
            .await
            .unwrap();
        assert_eq!(null_mismatch, vec![(r0, None), (r1, None)]);

        // [P1-3] QueryContext carrying snapshot sequence fences or FlowQueryExtensions -> rejected!
        let fenced_qc = QueryContext::arc();
        fenced_qc.set_snapshot(r0.as_u64(), 10);
        let fenced_header = Some(api::v1::region::RegionRequestHeader {
            query_context: Some(fenced_qc.as_ref().into()),
            ..Default::default()
        });
        let fenced_resp = requester
            .handle_batch_estimate(BatchScanEstimateRequest {
                header: fenced_header,
                table_id: 200,
                table_schema: schema.clone(),
                region_ids: vec![r0, r1],
                plan: Arc::new(scan_plan.clone()),
                timeout: Duration::from_secs(2),
                max_work_units: Some(4096),
            })
            .await
            .unwrap();
        assert_eq!(fenced_resp, vec![(r0, None), (r1, None)]);

        // [P2-2] Cross-region shared `max_work_units` budget: each region has 1 SST + 1 row group = 2 units.
        // With `max_work_units = Some(3)`, `r0` consumes 2 units (`Some(400)`) leaving 1 unit, so `r1` degrades to `None`!
        let shared_budget = requester
            .handle_batch_estimate(BatchScanEstimateRequest {
                header: None,
                table_id: 200,
                table_schema: schema.clone(),
                region_ids: vec![r0, r1],
                plan: Arc::new(scan_plan),
                timeout: Duration::from_secs(2),
                max_work_units: Some(3),
            })
            .await
            .unwrap();
        assert_eq!(shared_budget, vec![(r0, Some(400)), (r1, None)]);

        server_handle.abort();

        // Verify graceful degradation when talking to an unimplemented FlightCraft server (e.g. legacy Datanode).
        struct LegacyUnimplementedFlight;
        #[async_trait]
        impl FlightCraft for LegacyUnimplementedFlight {
            async fn do_get(
                &self,
                _request: tonic::Request<arrow_flight::Ticket>,
            ) -> TonicResult<Response<servers::grpc::flight::TonicStream<arrow_flight::FlightData>>>
            {
                Err(TonicStatus::unimplemented("legacy"))
            }
        }
        let legacy_ref: FlightCraftRef = Arc::new(LegacyUnimplementedFlight);
        let legacy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let legacy_addr = legacy_listener.local_addr().unwrap().to_string();
        let legacy_handle = tokio::spawn(async move {
            let incoming = async_stream::stream! {
                loop {
                    yield legacy_listener.accept().await.map(|(stream, _)| stream);
                }
            };
            tonic::transport::Server::builder()
                .add_service(FlightServiceServer::new(FlightCraftWrapper(legacy_ref)))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let legacy_client = Client::with_query_and_control_managers(
            ChannelManager::new(),
            ChannelManager::new(),
            vec![legacy_addr],
        );
        let legacy_requester = RegionRequester::new(legacy_client, false, false);
        let degraded = legacy_requester
            .handle_batch_estimate(BatchScanEstimateRequest {
                header: None,
                table_id: 200,
                table_schema: schema,
                region_ids: vec![r0],
                plan: Arc::new(LogicalPlanBuilder::empty(false).build().unwrap()),
                timeout: Duration::from_secs(1),
                max_work_units: None,
            })
            .await
            .unwrap();
        assert!(degraded.is_empty());
        legacy_handle.abort();
    }
}
