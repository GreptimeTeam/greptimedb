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

//! Dummy catalog for region server.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex};

use api::v1::SemanticType;
use async_trait::async_trait;
use catalog_api::error::Result as CatalogResult;
use catalog_api::{CatalogManager, CatalogManagerRef};
use common_catalog::consts::FILE_ENGINE;
use common_catalog::consts::RELATIONAL_ENGINE;
use common_recordbatch::OrderOption;
use common_recordbatch::filter::SimpleFilterEvaluator;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider, Session};
use datafusion::datasource::TableProvider;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_common::DataFusionError;
use datafusion_expr::{Expr, TableProviderFilterPushDown, TableType};
use datatypes::arrow::datatypes::{DataType as ArrowDataType, SchemaRef};
use datatypes::data_type::DataType;
use datatypes::types::json_type::JsonNativeType;
use datatypes::value::Value;
use futures::stream::BoxStream;
use session::context::{QueryContext, QueryContextRef};
use session::hints::{PROMETHEUS_METADATA_LABEL_QUERY, PROMETHEUS_METADATA_LABEL_QUERY_VALUE};
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME, is_metric_engine,
    is_metric_engine_internal_column,
};
use store_api::region_engine::RegionEngineRef;
use store_api::storage::consts::{ReservedColumnId, is_internal_column};
use store_api::storage::{
    ColumnId, MetadataAggrHint, MetadataTagScan, RegionId, ScanRequest, TimeSeriesDistribution,
    TimeSeriesRowSelector,
};
use table::TableRef;
use table::metadata::{TableId, TableInfoRef};
use table::table::adapter::{dictionary_encode_string_columns, supports_pk_dictionary_encoding};
use table::table::scan::RegionScanExec;

use crate::error::{GetRegionMetadataSnafu, Result};
use crate::optimizer::slice_agg_cache::{slice_agg_cache_enabled, slicing_range};
use crate::options::{FlowIncrementalMode, FlowQueryExtensions, scan_read_policy};

/// Returns the non-empty allowed ids of the single exact `__table_id`
/// restriction in `filters`. Equality, equality-OR, and standalone non-negated
/// native UInt32 IN lists are accepted; every other shape is refused.
pub(crate) fn table_id_restriction_ids(filters: &[Expr]) -> Option<Vec<TableId>> {
    let mut ids = None;
    for expr in filters
        .iter()
        .flat_map(datafusion_expr::utils::split_conjunction)
    {
        if !expr
            .column_refs()
            .iter()
            .any(|column| column.name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
        {
            continue;
        }
        if ids.is_some() {
            return None;
        }
        let filter = SimpleFilterEvaluator::try_new_with_column_type(expr, &|name| {
            (name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME).then_some(ArrowDataType::UInt32)
        })?;
        if filter.column_name() != DATA_SCHEMA_TABLE_ID_COLUMN_NAME {
            return None;
        }
        let values = if filter.is_eq() {
            vec![filter.literal_value()?]
        } else {
            filter.literal_list_values()?
        };
        if values.is_empty() {
            return None;
        }
        let mut allowed = Vec::with_capacity(values.len());
        for value in values {
            let Value::UInt32(id) = value else {
                return None;
            };
            allowed.push(id);
        }
        ids = Some(allowed);
    }
    ids
}

fn prometheus_metadata_refusal(reason: &'static str) -> DataFusionError {
    DataFusionError::Plan(format!(
        "Refusing {PROMETHEUS_METADATA_LABEL_QUERY}={PROMETHEUS_METADATA_LABEL_QUERY_VALUE} \
         scan without a metadata-only answer: {reason}"
    ))
}

/// Resolve to the given region (specified by [RegionId]) unconditionally.
#[derive(Clone, Debug)]
pub struct DummyCatalogList {
    catalog: DummyCatalogProvider,
}

impl DummyCatalogList {
    /// Creates a new catalog list with the given table provider.
    pub fn with_table_provider(table_provider: Arc<dyn TableProvider>) -> Self {
        let schema_provider = DummySchemaProvider {
            table: table_provider,
        };
        let catalog_provider = DummyCatalogProvider {
            schema: schema_provider,
        };
        Self {
            catalog: catalog_provider,
        }
    }
}

impl CatalogProviderList for DummyCatalogList {
    fn register_catalog(
        &self,
        _name: String,
        _catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        None
    }

    fn catalog_names(&self) -> Vec<String> {
        vec![]
    }

    fn catalog(&self, _name: &str) -> Option<Arc<dyn CatalogProvider>> {
        Some(Arc::new(self.catalog.clone()))
    }
}

/// A dummy catalog provider for [DummyCatalogList].
#[derive(Clone, Debug)]
struct DummyCatalogProvider {
    schema: DummySchemaProvider,
}

impl CatalogProvider for DummyCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        vec![]
    }

    fn schema(&self, _name: &str) -> Option<Arc<dyn SchemaProvider>> {
        Some(Arc::new(self.schema.clone()))
    }
}

/// A dummy schema provider for [DummyCatalogList].
#[derive(Clone, Debug)]
struct DummySchemaProvider {
    table: Arc<dyn TableProvider>,
}

#[async_trait]
impl SchemaProvider for DummySchemaProvider {
    fn table_names(&self) -> Vec<String> {
        vec![]
    }

    async fn table(
        &self,
        _name: &str,
    ) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        Ok(Some(self.table.clone()))
    }

    fn table_exist(&self, _name: &str) -> bool {
        true
    }
}

/// For [TableProvider] and [DummyCatalogList]
#[derive(Clone)]
pub struct DummyTableProvider {
    region_id: RegionId,
    engine: RegionEngineRef,
    metadata: RegionMetadataRef,
    /// Keeping a mutable request makes it possible to change in the optimize phase.
    scan_request: Arc<Mutex<ScanRequest>>,
    query_ctx: Option<QueryContextRef>,
}

impl fmt::Debug for DummyTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DummyTableProvider")
            .field("region_id", &self.region_id)
            .field("metadata", &self.metadata)
            .field("scan_request", &self.scan_request)
            .finish()
    }
}

impl DummyTableProvider {
    /// Adds the time index to a scan that the slice aggregate cache may rewrite but whose
    /// projection drops it, since the cache groups rows by time slice. Returns the original
    /// projection, which the caller restores on top of the scan.
    fn carry_time_index_for_slicing(
        &self,
        state: &dyn Session,
        request: &mut ScanRequest,
    ) -> Option<Vec<usize>> {
        if !slice_agg_cache_enabled(state.config_options()) {
            return None;
        }
        let projection = request.projection.as_mut()?;
        let ts_index = self.metadata.time_index_column_pos();
        if projection.contains(&ts_index) {
            return None;
        }
        let ts = self.metadata.time_index_column();
        let unit = ts.column_schema.data_type.as_timestamp()?.unit();
        slicing_range(&request.filters, &ts.column_schema.name, unit)?;
        let original = projection.clone();
        projection.push(ts_index);
        Some(original)
    }

    fn has_prometheus_metadata_label_query_marker(&self) -> bool {
        self.query_ctx.as_ref().is_some_and(|query_ctx| {
            query_ctx.extension(PROMETHEUS_METADATA_LABEL_QUERY)
                == Some(PROMETHEUS_METADATA_LABEL_QUERY_VALUE)
        })
    }

    /// Whether this provider backs a logical metric region, which has no
    /// engine-reserved internal tag columns.
    fn is_logical_metric_provider(&self) -> bool {
        is_metric_engine(self.engine.name())
            && self
                .metadata
                .column_by_name(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                .is_none()
            && self
                .metadata
                .column_by_name(DATA_SCHEMA_TSID_COLUMN_NAME)
                .is_none()
    }

    /// Whether this provider backs a physical metric region carrying the
    /// engine-reserved `__table_id` tag column.
    fn is_physical_metric_provider(&self) -> bool {
        is_metric_engine(self.engine.name())
            && self.has_reserved_metric_tag_column(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ReservedColumnId::table_id(),
                ArrowDataType::UInt32,
            )
    }

    fn has_reserved_metric_tag_column(
        &self,
        name: &str,
        column_id: ColumnId,
        data_type: ArrowDataType,
    ) -> bool {
        self.metadata.column_by_name(name).is_some_and(|column| {
            column.column_id == column_id
                && column.semantic_type == SemanticType::Tag
                && column.column_schema.data_type.as_arrow_type() == data_type
                && !column.column_schema.is_nullable()
        })
    }

    fn is_metadata_tag_projection(&self, projection: &[usize], physical: bool) -> bool {
        let mut seen = HashSet::with_capacity(projection.len());
        let mut table_id_columns = 0;
        for &index in projection {
            if !seen.insert(index) {
                return false;
            }
            let Some(column) = self.metadata.column_metadatas.get(index) else {
                return false;
            };
            if column.column_id == ReservedColumnId::table_id() {
                if !physical
                    || column.column_schema.name != DATA_SCHEMA_TABLE_ID_COLUMN_NAME
                    || column.semantic_type != SemanticType::Tag
                    || column.column_schema.data_type.as_arrow_type() != ArrowDataType::UInt32
                    || column.column_schema.is_nullable()
                {
                    return false;
                }
                table_id_columns += 1;
            } else if column.semantic_type != SemanticType::Tag
                || ReservedColumnId::is_reserved(column.column_id)
                || is_internal_column(&column.column_schema.name)
                || is_metric_engine_internal_column(&column.column_schema.name)
            {
                return false;
            }
        }
        table_id_columns == if physical { 1 } else { 0 }
    }

    fn prometheus_metadata_tag_scan(
        &self,
        projection: Option<&Vec<usize>>,
        request: &ScanRequest,
    ) -> datafusion::error::Result<Option<MetadataTagScan>> {
        if !self.has_prometheus_metadata_label_query_marker() {
            return Ok(None);
        }
        let Some(projection) = projection else {
            return Err(prometheus_metadata_refusal("the scan has no projection"));
        };
        if self.is_logical_metric_provider() {
            if !self.is_metadata_tag_projection(projection, false) {
                return Err(prometheus_metadata_refusal(
                    "the logical projection is not a plain tag projection",
                ));
            }
            return Ok(Some(MetadataTagScan::Logical(self.region_id.table_id())));
        }
        if !self.is_physical_metric_provider() {
            return Err(prometheus_metadata_refusal(
                "the region engine does not expose metric metadata",
            ));
        }
        if !self.is_metadata_tag_projection(projection, true) {
            return Err(prometheus_metadata_refusal(
                "the physical projection is not __table_id plus plain tags",
            ));
        }
        let allowed_table_ids = table_id_restriction_ids(&request.filters).ok_or_else(|| {
            prometheus_metadata_refusal("the physical scan lacks an exact __table_id restriction")
        })?;
        Ok(Some(MetadataTagScan::Physical(allowed_table_ids)))
    }
}

#[async_trait]
impl TableProvider for DummyTableProvider {
    fn schema(&self) -> SchemaRef {
        let schema = self.metadata.schema.arrow_schema();
        if !supports_pk_dictionary_encoding(self.engine.name()) {
            return schema.clone();
        }
        dictionary_encode_string_columns(schema, |index| {
            self.metadata.column_metadatas[index].semantic_type == SemanticType::Tag
        })
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let mut request = self.scan_request.lock().unwrap().clone();
        request.projection = projection.cloned();
        request.filters = filters.to_vec();
        request.limit = limit;
        let sliced_projection = if self.has_prometheus_metadata_label_query_marker() {
            None
        } else {
            self.carry_time_index_for_slicing(state, &mut request)
        };
        if let Some(query_ctx) = &self.query_ctx {
            let is_sink_scan = is_sink_scan(query_ctx, self.region_id)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            apply_cached_snapshot_to_request(query_ctx, self.region_id, is_sink_scan, &mut request);
        }
        if let Some(metadata_tag_scan) = self.prometheus_metadata_tag_scan(projection, &request)? {
            request.metadata_tag_scan = Some(metadata_tag_scan);
        }

        let scanner = self
            .engine
            .handle_query(self.region_id, request.clone())
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        if request.snapshot_on_scan
            && let Some(query_ctx) = &self.query_ctx
            && let Some(snapshot_sequence) = scanner.snapshot_sequence()
        {
            bind_snapshot_bound_region_seq(query_ctx, self.region_id, snapshot_sequence)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }

        let query_memory_tracker = self.engine.query_memory_tracker();
        let mut scan_exec = RegionScanExec::new(scanner, request, query_memory_tracker)?;
        if let Some(query_ctx) = &self.query_ctx {
            scan_exec.set_explain_verbose(query_ctx.explain_verbose());
        }
        let scan_exec: Arc<dyn ExecutionPlan> = Arc::new(scan_exec);
        let Some(projection) = sliced_projection else {
            return Ok(scan_exec);
        };
        let scan_schema = scan_exec.schema();
        let exprs = projection
            .iter()
            .map(|&index| {
                let name = &self.metadata.column_metadatas[index].column_schema.name;
                let position = scan_schema.index_of(name)?;
                Ok((
                    Arc::new(Column::new(name, position)) as Arc<dyn PhysicalExpr>,
                    name.clone(),
                ))
            })
            .collect::<datafusion::error::Result<Vec<_>>>()?;
        Ok(Arc::new(ProjectionExec::try_new(exprs, scan_exec)?))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        // File readers may use predicates for pruning without filtering individual rows.
        if self.is_file_engine() {
            return Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()]);
        }

        // The relational engine never evaluates filters (zero pushdown): its
        // synthetic `greptime_timestamp` time index is always `Timestamp(0)`, so
        // a `Tag`/`Timestamp` simple predicate must not be declared `Exact` —
        // that would let DataFusion drop the residual filter while the engine
        // returns unfiltered rows.
        if self.is_relational_engine() {
            return Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()]);
        }

        let supported = filters
            .iter()
            .map(|e| {
                // Simple filter on primary key columns are precisely evaluated.
                if let Some(simple_filter) =
                    SimpleFilterEvaluator::try_new_with_column_type(e, &|name| {
                        self.metadata
                            .column_by_name(name)
                            .map(|column| column.column_schema.data_type.as_arrow_type())
                    })
                {
                    if self
                        .metadata
                        .column_by_name(simple_filter.column_name())
                        .and_then(|c| {
                            (c.semantic_type == SemanticType::Tag
                                || c.semantic_type == SemanticType::Timestamp)
                                .then_some(())
                        })
                        .is_some()
                    {
                        TableProviderFilterPushDown::Exact
                    } else {
                        TableProviderFilterPushDown::Inexact
                    }
                } else {
                    TableProviderFilterPushDown::Inexact
                }
            })
            .collect();
        Ok(supported)
    }
}

impl DummyTableProvider {
    /// Creates a new provider.
    pub fn new(region_id: RegionId, engine: RegionEngineRef, metadata: RegionMetadataRef) -> Self {
        let preserve_pk_dictionary_encoding = supports_pk_dictionary_encoding(engine.name());
        Self {
            region_id,
            engine,
            metadata,
            scan_request: Arc::new(Mutex::new(ScanRequest {
                preserve_pk_dictionary_encoding,
                ..Default::default()
            })),
            query_ctx: None,
        }
    }

    pub fn region_metadata(&self) -> RegionMetadataRef {
        self.metadata.clone()
    }

    /// Returns whether this provider scans File Engine regions.
    pub(crate) fn is_file_engine(&self) -> bool {
        self.engine.name() == FILE_ENGINE
    }

    /// Whether this provider backs a relational (external table) region.
    pub(crate) fn is_relational_engine(&self) -> bool {
        self.engine.name() == RELATIONAL_ENGINE
    }

    /// Sets the ordering hint of the query to the provider.
    pub fn with_ordering_hint(&self, order_opts: &[OrderOption]) {
        self.scan_request.lock().unwrap().output_ordering = Some(order_opts.to_vec());
    }

    /// Sets the distribution hint of the query to the provider.
    pub fn with_distribution(&self, distribution: TimeSeriesDistribution) {
        self.scan_request.lock().unwrap().distribution = Some(distribution);
    }

    /// Sets the time series selector hint of the query to the provider.
    pub fn with_time_series_selector_hint(&self, selector: TimeSeriesRowSelector) {
        self.scan_request.lock().unwrap().series_row_selector = Some(selector);
    }

    /// Clones this provider for one logical table-scan use-site.
    ///
    /// The optimizer may attach different hints to scans that share the same
    /// catalog provider, so the per-scan request must not share its mutex.
    pub fn clone_for_scan(&self) -> Self {
        Self {
            scan_request: Arc::new(Mutex::new(self.scan_request.lock().unwrap().clone())),
            ..self.clone()
        }
    }

    pub fn with_sequence(&self, sequence: u64) {
        self.scan_request.lock().unwrap().memtable_max_sequence = Some(sequence);
    }

    pub(crate) fn with_json_type_hint(&self, hint: HashMap<String, JsonNativeType>) {
        self.scan_request.lock().unwrap().json_type_hint = hint;
    }

    /// Whether this Mito-backed scan still needs a metadata-aggregation hint.
    /// Optimizer passes may revisit the same aggregate; an already hinted
    /// provider is left alone.
    pub(crate) fn needs_metadata_aggr_hint(&self) -> bool {
        self.metadata_aggr_hint_allowed()
            && self
                .scan_request
                .lock()
                .unwrap()
                .metadata_aggr_hint
                .is_none()
    }

    /// Requests metadata-statistics preparation from engines that scan through
    /// Mito. The metric engine forwards the request to its data region, whose
    /// statistics must absorb the added table-id filter before publication.
    pub(crate) fn with_metadata_aggr_hint(&self, hint: MetadataAggrHint) {
        if self.metadata_aggr_hint_allowed() && !hint.is_empty() {
            self.scan_request.lock().unwrap().metadata_aggr_hint = Some(hint);
        }
    }

    fn metadata_aggr_hint_allowed(&self) -> bool {
        !self.has_prometheus_metadata_label_query_marker()
            && matches!(self.engine.name(), "mito" | "metric")
    }

    #[cfg(test)]
    pub(crate) fn with_query_context(mut self, query_ctx: QueryContextRef) -> Self {
        self.query_ctx = Some(query_ctx);
        self
    }

    /// Gets the scan request of the provider.
    #[cfg(test)]
    pub fn scan_request(&self) -> ScanRequest {
        self.scan_request.lock().unwrap().clone()
    }
}

pub struct DummyTableProviderFactory;

impl DummyTableProviderFactory {
    pub async fn create_table_provider(
        &self,
        region_id: RegionId,
        engine: RegionEngineRef,
        query_ctx: Option<QueryContextRef>,
    ) -> Result<DummyTableProvider> {
        let metadata =
            engine
                .get_metadata(region_id)
                .await
                .with_context(|_| GetRegionMetadataSnafu {
                    engine: engine.name(),
                    region_id,
                })?;

        let mut scan_request = if let Some(ctx) = query_ctx.as_ref() {
            scan_request_from_query_context(region_id, ctx)?
        } else {
            ScanRequest::default()
        };
        scan_request.preserve_pk_dictionary_encoding =
            supports_pk_dictionary_encoding(engine.name());

        Ok(DummyTableProvider {
            region_id,
            engine,
            metadata,
            scan_request: Arc::new(Mutex::new(scan_request)),
            query_ctx,
        })
    }
}

fn scan_request_from_query_context(
    region_id: RegionId,
    query_ctx: &QueryContext,
) -> Result<ScanRequest> {
    let decision = decide_flow_scan(query_ctx, region_id)?;
    Ok(build_scan_request(query_ctx, region_id, &decision))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FlowScanDecision {
    /// Whether this region is the flow sink-table scan.
    /// Sink scans intentionally bypass incremental and snapshot-binding semantics.
    is_sink_scan: bool,
    /// Whether this scan should bind a memtable upper bound when opening the scan.
    /// This is only the initial intent; if a cached bound already exists in `query_ctx`,
    /// we reuse that cached bound instead and clear this flag.
    snapshot_on_scan: bool,
    /// Optional lower exclusive memtable sequence bound for incremental reads.
    /// When set, only rows with sequence strictly greater than this bound are read from memtables.
    memtable_min_sequence: Option<u64>,
    /// Optional cached per-region snapshot already bound in `query_ctx`.
    /// When present, this becomes the effective memtable upper bound and suppresses
    /// binding a new snapshot on scan open.
    memtable_max_sequence: Option<u64>,
    /// Whether to skip SST files for memtable-only incremental source scans.
    skip_sst_files: bool,
    /// Whether this source scan must enforce the exact sequence range.
    exact_sequence_range: bool,
}

impl FlowScanDecision {
    fn plain_scan() -> Self {
        Self {
            is_sink_scan: true,
            snapshot_on_scan: false,
            memtable_min_sequence: None,
            memtable_max_sequence: None,
            skip_sst_files: false,
            exact_sequence_range: false,
        }
    }
}

fn decide_flow_scan(query_ctx: &QueryContext, region_id: RegionId) -> Result<FlowScanDecision> {
    let Some(flow_extensions) =
        FlowQueryExtensions::parse_flow_extensions(&query_ctx.extensions())?
    else {
        return Ok(FlowScanDecision {
            is_sink_scan: false,
            snapshot_on_scan: false,
            memtable_min_sequence: None,
            memtable_max_sequence: query_ctx.get_snapshot(region_id.as_u64()),
            skip_sst_files: false,
            exact_sequence_range: false,
        });
    };

    // Sink-table scans intentionally bypass all flow scan semantics. They should
    // behave like plain reads and must not participate in incremental lower bounds
    // or per-region snapshot binding/reuse.
    if flow_extensions.sink_table_id == Some(region_id.table_id()) {
        return Ok(FlowScanDecision::plain_scan());
    }

    let apply_incremental = flow_extensions.validate_for_scan(region_id)?;

    let memtable_min_sequence = if apply_incremental {
        flow_extensions
            .incremental_after_seqs
            .as_ref()
            .and_then(|seqs| seqs.get(&region_id.as_u64()))
            .copied()
    } else {
        None
    };

    let memtable_max_sequence = query_ctx.get_snapshot(region_id.as_u64());

    // `skip_sst_files` is only valid for memtable-only incremental deltas,
    // identified by a lower checkpoint bound. A snapshot upper bound without an
    // incremental lower bound is a fenced full-snapshot read and must keep SSTs
    // in the scan so mito can reject stale upper bounds after H has been flushed
    // into SSTs, instead of silently bypassing the stale-fence check. If a future
    // incremental delta also carries an upper bound, the lower-bound stale check
    // still proves whether memtable-only is safe.
    let skip_sst_files = apply_incremental
        && memtable_min_sequence.is_some()
        && flow_extensions.incremental_mode == Some(FlowIncrementalMode::MemtableOnly);

    Ok(FlowScanDecision {
        is_sink_scan: false,
        snapshot_on_scan: memtable_max_sequence.is_none()
            && flow_extensions.should_collect_region_watermark(),
        memtable_min_sequence,
        memtable_max_sequence,
        skip_sst_files,
        exact_sequence_range: apply_incremental
            && flow_extensions.incremental_mode == Some(FlowIncrementalMode::SequenceRange),
    })
}

fn build_scan_request(
    query_ctx: &QueryContext,
    region_id: RegionId,
    decision: &FlowScanDecision,
) -> ScanRequest {
    // Build the initial scan request from the final decision known at provider creation
    // time. A later scan may still refresh `memtable_max_sequence` if another source scan
    // has bound a snapshot into `query_ctx` after this provider was created.
    ScanRequest {
        sst_min_sequence: (!decision.is_sink_scan && !decision.exact_sequence_range)
            .then(|| query_ctx.sst_min_sequence(region_id.as_u64()))
            .flatten(),
        skip_sst_files: decision.skip_sst_files,
        snapshot_on_scan: decision.snapshot_on_scan,
        exact_sequence_range: decision.exact_sequence_range,
        memtable_min_sequence: decision.memtable_min_sequence,
        memtable_max_sequence: decision.memtable_max_sequence,
        read_policy: scan_read_policy(query_ctx),
        ..Default::default()
    }
}

fn is_sink_scan(query_ctx: &QueryContext, region_id: RegionId) -> Result<bool> {
    Ok(
        FlowQueryExtensions::parse_flow_extensions(&query_ctx.extensions())?
            .is_some_and(|exts| exts.sink_table_id == Some(region_id.table_id())),
    )
}

fn apply_cached_snapshot_to_request(
    query_ctx: &QueryContext,
    region_id: RegionId,
    is_sink_scan: bool,
    scan_request: &mut ScanRequest,
) {
    if is_sink_scan {
        return;
    }

    if let Some(snapshot_sequence) = query_ctx.get_snapshot(region_id.as_u64()) {
        // Reuse the previously bound per-region snapshot instead of rebinding a new
        // upper bound on scan open. This refresh is still needed at scan time because
        // the provider's cached request may have been built before another source scan
        // bound the shared query-level snapshot into `query_ctx`.
        scan_request.memtable_max_sequence = Some(snapshot_sequence);
        scan_request.snapshot_on_scan = false;
    }
}

fn bind_snapshot_bound_region_seq(
    query_ctx: &QueryContext,
    region_id: RegionId,
    snapshot_sequence: u64,
) -> Result<u64> {
    if let Some(existing) = query_ctx.get_snapshot(region_id.as_u64()) {
        if existing != snapshot_sequence {
            return crate::error::ConflictingSnapshotSequenceSnafu {
                region_id,
                existing,
                new: snapshot_sequence,
            }
            .fail();
        }
        Ok(existing)
    } else {
        query_ctx.set_snapshot(region_id.as_u64(), snapshot_sequence);
        Ok(snapshot_sequence)
    }
}

#[async_trait]
impl TableProviderFactory for DummyTableProviderFactory {
    async fn create(
        &self,
        region_id: RegionId,
        engine: RegionEngineRef,
        ctx: Option<QueryContextRef>,
    ) -> Result<Arc<dyn TableProvider>> {
        let provider = self.create_table_provider(region_id, engine, ctx).await?;
        Ok(Arc::new(provider))
    }
}

#[async_trait]
pub trait TableProviderFactory: Send + Sync {
    async fn create(
        &self,
        region_id: RegionId,
        engine: RegionEngineRef,
        ctx: Option<QueryContextRef>,
    ) -> Result<Arc<dyn TableProvider>>;
}

pub type TableProviderFactoryRef = Arc<dyn TableProviderFactory>;

/// A dummy catalog manager that always returns empty results.
///
/// Used to fill the arg of `QueryEngineFactory::try_new_with_plugins` in datanode.
pub struct DummyCatalogManager;

impl DummyCatalogManager {
    /// Returns a new `CatalogManagerRef` instance.
    pub fn arc() -> CatalogManagerRef {
        Arc::new(Self)
    }
}

#[async_trait::async_trait]
impl CatalogManager for DummyCatalogManager {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn catalog_names(&self) -> CatalogResult<Vec<String>> {
        Ok(vec![])
    }

    async fn schema_names(
        &self,
        _catalog: &str,
        _query_ctx: Option<&QueryContext>,
    ) -> CatalogResult<Vec<String>> {
        Ok(vec![])
    }

    async fn table_names(
        &self,
        _catalog: &str,
        _schema: &str,
        _query_ctx: Option<&QueryContext>,
    ) -> CatalogResult<Vec<String>> {
        Ok(vec![])
    }

    async fn catalog_exists(&self, _catalog: &str) -> CatalogResult<bool> {
        Ok(false)
    }

    async fn schema_exists(
        &self,
        _catalog: &str,
        _schema: &str,
        _query_ctx: Option<&QueryContext>,
    ) -> CatalogResult<bool> {
        Ok(false)
    }

    async fn table_exists(
        &self,
        _catalog: &str,
        _schema: &str,
        _table: &str,
        _query_ctx: Option<&QueryContext>,
    ) -> CatalogResult<bool> {
        Ok(false)
    }

    async fn table(
        &self,
        _catalog: &str,
        _schema: &str,
        _table_name: &str,
        _query_ctx: Option<&QueryContext>,
    ) -> CatalogResult<Option<TableRef>> {
        Ok(None)
    }

    async fn table_id(
        &self,
        _catalog: &str,
        _schema: &str,
        _table_name: &str,
        _query_ctx: Option<&QueryContext>,
    ) -> CatalogResult<Option<TableId>> {
        Ok(None)
    }

    async fn table_info_by_id(&self, _table_id: TableId) -> CatalogResult<Option<TableInfoRef>> {
        Ok(None)
    }

    async fn tables_by_ids(
        &self,
        _catalog: &str,
        _schema: &str,
        _table_ids: &[TableId],
    ) -> CatalogResult<Vec<TableRef>> {
        Ok(vec![])
    }

    fn tables<'a>(
        &'a self,
        _catalog: &'a str,
        _schema: &'a str,
        _query_ctx: Option<&'a QueryContext>,
    ) -> BoxStream<'a, CatalogResult<TableRef>> {
        Box::pin(futures::stream::empty())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};

    use api::region::RegionResponse;
    use async_trait::async_trait;
    use common_error::ext::{BoxedError, ErrorExt};
    use common_error::status_code::StatusCode;
    use common_recordbatch::RecordBatches;
    use session::context::QueryContextBuilder;
    use store_api::region_engine::{
        RegionEngine, RegionRole, RegionScannerRef, RegionStatistic, RemapManifestsRequest,
        RemapManifestsResponse, SetRegionRoleStateResponse, SettableRegionRoleState,
        SinglePartitionScanner, SyncRegionFromRequest, SyncRegionFromResponse,
    };
    use store_api::region_request::RegionRequest;
    use store_api::storage::{ScanReadPolicy, SequenceNumber};

    use super::*;
    use crate::error::Error;
    use crate::options::{
        FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE,
        FLOW_RETURN_REGION_SEQ, FLOW_SINK_TABLE_ID, SliceAggCacheExtension, with_bulk_once_scans,
    };

    #[test]
    fn test_relational_engine_filters_never_exact() {
        use datafusion_expr::{col, lit};

        let provider =
            crate::optimizer::test_util::mock_relational_table_provider(RegionId::new(1, 1));
        // `k0` (Tag) and `ts` (Timestamp) predicates would be declared `Exact`
        // for a regular engine. The relational engine must never declare
        // `Exact`: its synthetic time index is always `Timestamp(0)`, so
        // dropping the residual filter would silently return unfiltered rows.
        let filters = [
            col("k0").eq(lit("tag")),
            col("ts").gt(lit(1_i64)),
            col("v0").gt(lit(1.0_f64)),
        ];
        let result = provider
            .supports_filters_pushdown(&filters.iter().collect::<Vec<_>>())
            .unwrap();
        assert_eq!(result, vec![TableProviderFilterPushDown::Inexact; 3]);
    }

    #[test]
    fn test_nullable_label_filter_pushdown() {
        use datafusion_expr::{Cast, col, lit};
        use datatypes::arrow::datatypes::DataType as ArrowDataType;

        let provider = crate::optimizer::test_util::mock_table_provider(RegionId::new(1, 1));
        let cast_label = Expr::Cast(Cast::new(Box::new(col("k0")), ArrowDataType::Utf8));
        let cast_field = Expr::Cast(Cast::new(Box::new(col("v0")), ArrowDataType::Utf8));
        let filters = [
            col("k0").is_null().or(col("k0").not_eq(lit("lo"))),
            col("k0").is_null().or(cast_label.not_eq(lit("lo"))),
            col("k0").is_null().or(col("v0").not_eq(lit(1.0))),
            cast_field.eq(lit("1")),
            col("k0").in_list(vec![lit(""), lit("lo")], false),
            col("k0").in_list(vec![lit(""), lit("lo")], true),
        ];
        assert_eq!(
            provider
                .supports_filters_pushdown(&filters.iter().collect::<Vec<_>>())
                .unwrap(),
            vec![
                TableProviderFilterPushDown::Exact,
                TableProviderFilterPushDown::Exact,
                TableProviderFilterPushDown::Inexact,
                TableProviderFilterPushDown::Inexact,
                TableProviderFilterPushDown::Exact,
                TableProviderFilterPushDown::Inexact,
            ]
        );
    }

    fn test_region_id() -> RegionId {
        RegionId::new(1024, 1)
    }

    /// Returns the read policy of the region scan for a query context received by a datanode.
    fn read_policy_from_wire(wire: api::v1::QueryContext) -> ScanReadPolicy {
        let query_ctx = QueryContext::try_from(wire).unwrap();
        query_ctx.effective_query_options().unwrap();
        let request = scan_request_from_query_context(test_region_id(), &query_ctx);
        request.unwrap().read_policy
    }

    #[test]
    fn test_scan_read_policy_wire_roundtrip() {
        let query_ctx = QueryContext::with("greptime", "public");
        let bulk_once = with_bulk_once_scans(&query_ctx);
        assert_eq!(
            ScanReadPolicy::BulkOnce,
            read_policy_from_wire(bulk_once.as_ref().into())
        );
        assert_eq!(
            ScanReadPolicy::Default,
            read_policy_from_wire((&query_ctx).into())
        );

        // Standalone scans read the context in process.
        let request = scan_request_from_query_context(test_region_id(), &bulk_once).unwrap();
        assert_eq!(ScanReadPolicy::BulkOnce, request.read_policy);
    }

    #[test]
    fn test_scan_read_policy_ignores_client_extension_from_old_frontend() {
        use session::hints::{REMOTE_QUERY_ID_EXTENSION_KEY, SCAN_READ_POLICY_EXTENSION_KEY};

        let other_query = with_bulk_once_scans(&QueryContext::with("greptime", "public"));
        let replayed = other_query
            .extension(SCAN_READ_POLICY_EXTENSION_KEY)
            .unwrap();
        for client_value in ["bulk_once", "bulk_once:", replayed] {
            // An old frontend assigns the query ID and forwards the unknown extension as is.
            let mut wire = api::v1::QueryContext::from(&QueryContext::with("greptime", "public"));
            wire.extensions.insert(
                SCAN_READ_POLICY_EXTENSION_KEY.to_string(),
                client_value.to_string(),
            );
            assert_eq!(
                ScanReadPolicy::Default,
                read_policy_from_wire(wire.clone()),
                "{client_value}"
            );

            wire.extensions.remove(REMOTE_QUERY_ID_EXTENSION_KEY);
            assert_eq!(
                ScanReadPolicy::Default,
                read_policy_from_wire(wire),
                "{client_value} without a query ID"
            );
        }

        // Empty or non-UUID remote query IDs must never enable BulkOnce even when
        // the policy extension matches the raw string.
        for invalid_id in ["", "not-a-uuid"] {
            let mut wire = api::v1::QueryContext::from(&QueryContext::with("greptime", "public"));
            wire.extensions.insert(
                REMOTE_QUERY_ID_EXTENSION_KEY.to_string(),
                invalid_id.to_string(),
            );
            wire.extensions.insert(
                SCAN_READ_POLICY_EXTENSION_KEY.to_string(),
                format!("bulk_once:{invalid_id}"),
            );
            assert_eq!(
                ScanReadPolicy::Default,
                read_policy_from_wire(wire.clone()),
                "invalid remote_query_id={invalid_id:?}"
            );

            let invalid_ctx = QueryContext::try_from(wire).unwrap();
            assert_eq!(
                ScanReadPolicy::Default,
                scan_read_policy(&with_bulk_once_scans(&invalid_ctx)),
                "with_bulk_once_scans with invalid remote_query_id={invalid_id:?}"
            );
        }
    }

    fn marked_logical_metric_provider(
        region_id: RegionId,
        marker: Option<&str>,
    ) -> DummyTableProvider {
        let metadata =
            crate::optimizer::test_util::mock_table_provider(region_id).region_metadata();
        let engine = Arc::new(
            crate::optimizer::test_util::MetaRegionEngine::with_metadata(metadata.clone())
                .with_engine_name("metric"),
        );
        let provider = DummyTableProvider::new(region_id, engine, metadata);
        let Some(marker) = marker else {
            return provider;
        };
        let query_ctx = QueryContextBuilder::default()
            .set_extension(
                PROMETHEUS_METADATA_LABEL_QUERY.to_string(),
                marker.to_string(),
            )
            .build();
        provider.with_query_context(Arc::new(query_ctx))
    }

    fn physical_region_metadata(region_id: RegionId) -> RegionMetadataRef {
        use datatypes::prelude::ConcreteDataType;
        use datatypes::schema::ColumnSchema;
        use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};

        let mut builder = RegionMetadataBuilder::new(region_id);
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                    ConcreteDataType::uint32_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: ReservedColumnId::table_id(),
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    DATA_SCHEMA_TSID_COLUMN_NAME,
                    ConcreteDataType::uint64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: ReservedColumnId::tsid(),
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("pod", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("job", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 3,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("v0", ConcreteDataType::float64_datatype(), false),
                semantic_type: SemanticType::Field,
                column_id: 4,
            })
            .primary_key(vec![
                ReservedColumnId::table_id(),
                ReservedColumnId::tsid(),
                1,
                2,
            ]);
        Arc::new(builder.build().unwrap())
    }

    fn physical_metric_provider(
        region_id: RegionId,
        metadata: RegionMetadataRef,
        engine: &'static str,
    ) -> DummyTableProvider {
        let engine = Arc::new(
            crate::optimizer::test_util::MetaRegionEngine::with_metadata(metadata.clone())
                .with_engine_name(engine),
        );
        DummyTableProvider::new(region_id, engine, metadata)
    }

    #[test]
    fn test_physical_metadata_distinct_requires_exact_u32_table_id_restriction() {
        use datafusion_common::ScalarValue;
        use datafusion_expr::{col, lit};

        let table_id = || col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        let eq = |id: u32| table_id().eq(lit(id));
        let or = |a: u32, b: u32| eq(a).or(eq(b));
        let in_list =
            |ids: &[u32]| table_id().in_list(ids.iter().map(|&id| lit(id)).collect(), false);
        assert_eq!(table_id_restriction_ids(&[eq(10)]), Some(vec![10]));
        assert_eq!(table_id_restriction_ids(&[or(10, 11)]), Some(vec![10, 11]));
        assert_eq!(
            table_id_restriction_ids(&[col("job").eq(lit("demo")), or(10, 11)]),
            Some(vec![10, 11])
        );
        assert_eq!(table_id_restriction_ids(&[in_list(&[10])]), Some(vec![10]));
        assert_eq!(
            table_id_restriction_ids(&[in_list(&[10, 11, 12, 13, 14])]),
            Some(vec![10, 11, 12, 13, 14])
        );
        assert_eq!(
            table_id_restriction_ids(&[col("job").eq(lit("demo")), in_list(&[10, 11, 12, 13])]),
            Some(vec![10, 11, 12, 13])
        );
        assert_eq!(table_id_restriction_ids(&[]), None);
        for filters in [
            vec![col("job").eq(lit("demo"))],
            vec![eq(10), eq(11)],
            vec![eq(10), eq(10)],
            vec![table_id().not_eq(lit(10u32))],
            vec![table_id().gt(lit(10u32))],
            vec![table_id().eq(lit(10i64))],
            vec![table_id().eq(lit(10u32)).or(col("job").eq(lit("demo")))],
            vec![table_id().in_list(vec![lit(10u32), lit(11u32)], true)],
            vec![table_id().in_list(Vec::<Expr>::new(), false)],
            vec![table_id().in_list(vec![lit(10u32), lit(ScalarValue::UInt32(None))], false)],
            vec![table_id().in_list(vec![lit(10u32), lit(11i64)], false)],
            vec![table_id().in_list(vec![lit(10u32), col("job")], false)],
            vec![in_list(&[10, 11]), in_list(&[10, 11])],
            vec![in_list(&[10, 11]).or(eq(12))],
            vec![eq(10).or(in_list(&[11, 12]))],
            vec![in_list(&[10, 11]).or(col("job").eq(lit("demo")))],
        ] {
            assert_eq!(table_id_restriction_ids(&filters), None, "{filters:?}");
        }
    }

    #[test]
    fn test_physical_metric_provider_requires_reserved_table_id_column() {
        let region_id = test_region_id();
        let metadata = physical_region_metadata(region_id);
        assert!(
            physical_metric_provider(region_id, metadata.clone(), "metric")
                .is_physical_metric_provider()
        );
        assert!(
            !physical_metric_provider(region_id, metadata, "mito").is_physical_metric_provider()
        );
        let logical = crate::optimizer::test_util::mock_table_provider(region_id).region_metadata();
        assert!(
            !physical_metric_provider(region_id, logical, "metric").is_physical_metric_provider()
        );
    }

    #[test]
    fn test_metadata_tag_projection_gate() {
        let region_id = test_region_id();
        let provider =
            physical_metric_provider(region_id, physical_region_metadata(region_id), "metric");
        let table_index = provider
            .metadata
            .column_index_by_name(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
            .unwrap();
        let pod_index = provider.metadata.column_index_by_name("pod").unwrap();
        let ts_index = provider.metadata.column_index_by_name("ts").unwrap();
        let tsid_index = provider
            .metadata
            .column_index_by_name(DATA_SCHEMA_TSID_COLUMN_NAME)
            .unwrap();
        assert!(provider.is_metadata_tag_projection(&[table_index, pod_index], true));
        assert!(provider.is_metadata_tag_projection(&[table_index], true));
        assert!(provider.is_metadata_tag_projection(&[pod_index], false));
        assert!(provider.is_metadata_tag_projection(&[], false));
        assert!(!provider.is_metadata_tag_projection(&[pod_index], true));
        assert!(!provider.is_metadata_tag_projection(&[table_index, table_index], true));
        assert!(!provider.is_metadata_tag_projection(&[table_index, tsid_index], true));
        assert!(!provider.is_metadata_tag_projection(&[table_index, ts_index], true));
        assert!(!provider.is_metadata_tag_projection(&[], true));

        let marked = provider_with_marker(provider);
        let request = ScanRequest {
            filters: vec![
                datafusion_expr::col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME).in_list(
                    vec![datafusion_expr::lit(10u32), datafusion_expr::lit(11u32)],
                    false,
                ),
            ],
            ..Default::default()
        };
        let target = marked
            .prometheus_metadata_tag_scan(Some(&vec![table_index, pod_index]), &request)
            .unwrap()
            .expect("marked physical projection with exact id filter");
        assert_eq!(target, MetadataTagScan::Physical(vec![10, 11]));
        assert!(
            marked
                .prometheus_metadata_tag_scan(
                    Some(&vec![table_index, pod_index]),
                    &ScanRequest::default()
                )
                .is_err(),
            "physical metadata scans require an exact __table_id restriction"
        );
        assert!(
            marked
                .prometheus_metadata_tag_scan(Some(&vec![pod_index]), &request)
                .is_err(),
            "physical metadata scans require the __table_id projection"
        );
    }

    fn provider_with_marker(provider: DummyTableProvider) -> DummyTableProvider {
        let query_ctx = QueryContextBuilder::default()
            .set_extension(
                PROMETHEUS_METADATA_LABEL_QUERY.to_string(),
                PROMETHEUS_METADATA_LABEL_QUERY_VALUE.to_string(),
            )
            .build();
        provider.with_query_context(Arc::new(query_ctx))
    }

    struct RecordingEngine {
        metadata: RegionMetadataRef,
        request: Mutex<Option<ScanRequest>>,
    }

    #[async_trait]
    impl RegionEngine for RecordingEngine {
        fn name(&self) -> &str {
            "metric"
        }

        async fn handle_request(
            &self,
            _region_id: RegionId,
            _request: RegionRequest,
        ) -> std::result::Result<RegionResponse, BoxedError> {
            unimplemented!()
        }

        async fn get_committed_sequence(
            &self,
            _region_id: RegionId,
        ) -> std::result::Result<SequenceNumber, BoxedError> {
            unimplemented!()
        }

        async fn handle_query(
            &self,
            _region_id: RegionId,
            request: ScanRequest,
        ) -> std::result::Result<RegionScannerRef, BoxedError> {
            *self.request.lock().unwrap() = Some(request);
            let batches = RecordBatches::try_new(self.metadata.schema.clone(), vec![]).unwrap();
            Ok(Box::new(SinglePartitionScanner::new(
                batches.as_stream(),
                false,
                self.metadata.clone(),
                None,
            )))
        }

        async fn get_metadata(
            &self,
            _region_id: RegionId,
        ) -> std::result::Result<RegionMetadataRef, BoxedError> {
            Ok(self.metadata.clone())
        }

        fn region_statistic(&self, _region_id: RegionId) -> Option<RegionStatistic> {
            None
        }

        async fn stop(&self) -> std::result::Result<(), BoxedError> {
            Ok(())
        }

        fn set_region_role(
            &self,
            _region_id: RegionId,
            _role: RegionRole,
        ) -> std::result::Result<(), BoxedError> {
            unimplemented!()
        }

        fn set_region_role_with_lease(
            &self,
            _region_id: RegionId,
            _role: RegionRole,
            _sent_at: std::time::Instant,
            _deadline: std::time::Instant,
            _candidate_lease_id: Option<u64>,
        ) -> std::result::Result<bool, BoxedError> {
            unimplemented!()
        }

        async fn sync_region(
            &self,
            _region_id: RegionId,
            _request: SyncRegionFromRequest,
        ) -> std::result::Result<SyncRegionFromResponse, BoxedError> {
            unimplemented!()
        }

        async fn remap_manifests(
            &self,
            _request: RemapManifestsRequest,
        ) -> std::result::Result<RemapManifestsResponse, BoxedError> {
            unimplemented!()
        }

        async fn set_region_role_state_gracefully(
            &self,
            _region_id: RegionId,
            _region_role_state: SettableRegionRoleState,
        ) -> std::result::Result<SetRegionRoleStateResponse, BoxedError> {
            unimplemented!()
        }

        fn role(&self, _region_id: RegionId) -> Option<RegionRole> {
            None
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    #[tokio::test]
    async fn test_marked_metadata_tag_scan_gates_and_skips_metadata_aggr_hint() {
        let region_id = test_region_id();
        let state = datafusion::prelude::SessionContext::new().state();
        let tag_projection = vec![0];
        let unmarked = marked_logical_metric_provider(region_id, None);
        assert_eq!(
            unmarked
                .prometheus_metadata_tag_scan(Some(&tag_projection), &ScanRequest::default())
                .unwrap(),
            None,
            "an unmarked scan keeps the ordinary scan path"
        );
        assert!(unmarked.needs_metadata_aggr_hint());

        let provider =
            marked_logical_metric_provider(region_id, Some(PROMETHEUS_METADATA_LABEL_QUERY_VALUE));
        assert_eq!(
            provider
                .prometheus_metadata_tag_scan(Some(&tag_projection), &ScanRequest::default())
                .unwrap(),
            Some(MetadataTagScan::Logical(region_id.table_id()))
        );
        assert_eq!(
            provider
                .prometheus_metadata_tag_scan(Some(&vec![]), &ScanRequest::default())
                .unwrap(),
            Some(MetadataTagScan::Logical(region_id.table_id()))
        );
        assert!(!provider.needs_metadata_aggr_hint());
        provider.with_metadata_aggr_hint(MetadataAggrHint::row_count());
        assert!(provider.scan_request().metadata_aggr_hint.is_none());

        let field_projection = vec![2];
        assert!(
            provider
                .prometheus_metadata_tag_scan(Some(&field_projection), &ScanRequest::default())
                .is_err()
        );
        let err = provider
            .scan(&state, Some(&field_projection), &[], None)
            .await
            .expect_err("an unsupported marked scan must fail before reaching the engine");
        assert!(
            matches!(&err, DataFusionError::Plan(message) if message.contains("without a metadata-only answer")),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_marked_scan_sets_local_hint_for_normal_region_scan_exec() {
        let region_id = test_region_id();
        let metadata =
            crate::optimizer::test_util::mock_table_provider(region_id).region_metadata();
        let state = datafusion::prelude::SessionContext::new().state();
        let projection = vec![0];
        for (marker, expected) in [
            (None, None),
            (
                Some(PROMETHEUS_METADATA_LABEL_QUERY_VALUE),
                Some(MetadataTagScan::Logical(region_id.table_id())),
            ),
        ] {
            let engine = Arc::new(RecordingEngine {
                metadata: metadata.clone(),
                request: Mutex::new(None),
            });
            let provider = DummyTableProvider::new(region_id, engine.clone(), metadata.clone());
            let provider = match marker {
                Some(marker) => provider.with_query_context(Arc::new(
                    QueryContextBuilder::default()
                        .set_extension(
                            PROMETHEUS_METADATA_LABEL_QUERY.to_string(),
                            marker.to_string(),
                        )
                        .build(),
                )),
                None => provider,
            };
            let plan = provider
                .scan(&state, Some(&projection), &[], None)
                .await
                .unwrap();
            let scan = plan
                .downcast_ref::<RegionScanExec>()
                .expect("marked and unmarked scans keep the normal RegionScanExec");
            assert_eq!(scan.request().metadata_tag_scan, expected);
            assert_eq!(
                engine
                    .request
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .metadata_tag_scan,
                expected
            );
        }
    }

    #[tokio::test]
    async fn test_marked_metadata_scan_ignores_slice_agg_cache() {
        use datafusion_common::ScalarValue;
        use datafusion_expr::{col, lit};

        let region_id = test_region_id();
        let metadata =
            crate::optimizer::test_util::mock_table_provider(region_id).region_metadata();
        let mut state = datafusion::prelude::SessionContext::new().state();
        state
            .config_mut()
            .options_mut()
            .extensions
            .insert(SliceAggCacheExtension { enabled: true });
        let projection = vec![0];
        let filters = [
            col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(1_000), None))),
            col("ts").lt(lit(ScalarValue::TimestampMillisecond(Some(2_000), None))),
        ];

        let marked_engine = Arc::new(RecordingEngine {
            metadata: metadata.clone(),
            request: Mutex::new(None),
        });
        let marked = provider_with_marker(DummyTableProvider::new(
            region_id,
            marked_engine.clone(),
            metadata.clone(),
        ));
        let plan = marked
            .scan(&state, Some(&projection), &filters, None)
            .await
            .expect("a marked metadata scan is not rejected when slice caching is enabled");
        let scan = plan
            .downcast_ref::<RegionScanExec>()
            .expect("a marked metadata scan is not sliced");
        assert_eq!(
            scan.request().metadata_tag_scan,
            Some(MetadataTagScan::Logical(region_id.table_id()))
        );
        assert_eq!(scan.request().projection, Some(projection.clone()));
        let recorded = marked_engine.request.lock().unwrap().clone().unwrap();
        assert_eq!(recorded.projection, Some(projection.clone()));
        assert_eq!(
            recorded.metadata_tag_scan,
            Some(MetadataTagScan::Logical(region_id.table_id()))
        );

        let unmarked_engine = Arc::new(RecordingEngine {
            metadata: metadata.clone(),
            request: Mutex::new(None),
        });
        let unmarked = DummyTableProvider::new(region_id, unmarked_engine.clone(), metadata);
        let plan = unmarked
            .scan(&state, Some(&projection), &filters, None)
            .await
            .unwrap();
        let outer = plan
            .downcast_ref::<ProjectionExec>()
            .expect("an ordinary scan with finite time bounds still slices");
        let scan = outer.input().downcast_ref::<RegionScanExec>().unwrap();
        assert_eq!(scan.request().projection, Some(vec![0, 1]));
        assert_eq!(scan.request().metadata_tag_scan, None);
        let recorded = unmarked_engine.request.lock().unwrap().clone().unwrap();
        assert_eq!(recorded.projection, Some(vec![0, 1]));
        assert_eq!(recorded.metadata_tag_scan, None);
    }

    #[test]
    fn test_scan_request_from_query_context_uses_snapshot_bound_intent() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([(
                "flow.return_region_seq".to_string(),
                "true".to_string(),
            )]))
            .snapshot_seqs(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                42_u64,
            )]))))
            .sst_min_sequences(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                7_u64,
            )]))))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(!request.snapshot_on_scan);
        assert_eq!(request.memtable_max_sequence, Some(42));
        assert_eq!(request.sst_min_sequence, Some(7));
    }

    #[test]
    fn test_terminal_watermark_context_source_and_sink_scan_semantics() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([(
                FLOW_RETURN_REGION_SEQ.to_string(),
                "true".to_string(),
            )]))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(request.snapshot_on_scan);
        assert_eq!(request.memtable_min_sequence, None);
        assert_eq!(request.memtable_max_sequence, None);
        assert_eq!(request.sst_min_sequence, None);

        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (FLOW_RETURN_REGION_SEQ.to_string(), "true".to_string()),
                (
                    FLOW_SINK_TABLE_ID.to_string(),
                    region_id.table_id().to_string(),
                ),
            ]))
            .snapshot_seqs(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                88_u64,
            )]))))
            .sst_min_sequences(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                77_u64,
            )]))))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(!request.snapshot_on_scan);
        assert_eq!(request.memtable_min_sequence, None);
        assert_eq!(request.memtable_max_sequence, None);
        assert_eq!(request.sst_min_sequence, None);
    }

    #[test]
    fn test_scan_request_from_incremental_context_uses_snapshot_bound_intent() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([(
                "flow.incremental_after_seqs".to_string(),
                format!(r#"{{"{}":10}}"#, region_id.as_u64()),
            )]))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(request.snapshot_on_scan);
        assert_eq!(request.memtable_min_sequence, Some(10));
        assert_eq!(request.memtable_max_sequence, None);
    }

    #[test]
    fn test_scan_request_from_sequence_range_context_uses_exact_source_scan() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (
                    FLOW_INCREMENTAL_MODE.to_string(),
                    FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
                ),
                (
                    FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                    format!(r#"{{"{}":10}}"#, region_id.as_u64()),
                ),
            ]))
            .snapshot_seqs(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                42_u64,
            )]))))
            .sst_min_sequences(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                7_u64,
            )]))))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(request.exact_sequence_range);
        assert!(!request.skip_sst_files);
        assert_eq!(request.memtable_min_sequence, Some(10));
        assert_eq!(request.memtable_max_sequence, Some(42));
        assert_eq!(request.sst_min_sequence, None);
    }

    #[test]
    fn test_scan_request_from_sequence_range_context_binds_snapshot_on_scan() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (
                    FLOW_INCREMENTAL_MODE.to_string(),
                    FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
                ),
                (
                    FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                    format!(r#"{{"{}":10}}"#, region_id.as_u64()),
                ),
            ]))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(request.exact_sequence_range);
        assert!(request.snapshot_on_scan);
        assert_eq!(request.memtable_min_sequence, Some(10));
        assert_eq!(request.memtable_max_sequence, None);
        assert!(!request.skip_sst_files);
    }

    #[test]
    fn test_scan_request_from_query_context_keeps_snapshot_fields() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .snapshot_seqs(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                100,
            )]))))
            .sst_min_sequences(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                90,
            )]))))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();
        assert_eq!(request.memtable_max_sequence, Some(100));
        assert_eq!(request.sst_min_sequence, Some(90));
        assert_eq!(request.memtable_min_sequence, None);
        assert!(!request.snapshot_on_scan);
        assert!(!request.skip_sst_files);
    }

    #[test]
    fn test_scan_request_from_query_context_reuses_existing_snapshot_for_incremental_scan() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (
                    FLOW_INCREMENTAL_MODE.to_string(),
                    "memtable_only".to_string(),
                ),
                (
                    FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                    format!(r#"{{"{}":10}}"#, region_id.as_u64()),
                ),
            ]))
            .snapshot_seqs(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                42_u64,
            )]))))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert_eq!(request.memtable_min_sequence, Some(10));
        assert_eq!(request.memtable_max_sequence, Some(42));
        assert!(!request.snapshot_on_scan);
        assert!(request.skip_sst_files);
    }

    #[test]
    fn test_apply_cached_snapshot_to_request_updates_cached_scan_request() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .snapshot_seqs(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                88_u64,
            )]))))
            .build();
        let mut request = ScanRequest {
            snapshot_on_scan: true,
            ..Default::default()
        };

        apply_cached_snapshot_to_request(&query_ctx, region_id, false, &mut request);

        assert_eq!(request.memtable_max_sequence, Some(88));
        assert!(!request.snapshot_on_scan);
    }

    #[test]
    fn test_apply_cached_snapshot_to_request_preserves_exact_sequence_range() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .snapshot_seqs(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                10_u64,
            )]))))
            .build();
        let mut request = ScanRequest {
            memtable_min_sequence: Some(10),
            snapshot_on_scan: true,
            exact_sequence_range: true,
            ..Default::default()
        };

        apply_cached_snapshot_to_request(&query_ctx, region_id, false, &mut request);

        assert_eq!(request.memtable_min_sequence, Some(10));
        assert_eq!(request.memtable_max_sequence, Some(10));
        assert!(request.exact_sequence_range);
        assert!(!request.skip_sst_files);
        assert_eq!(request.sst_min_sequence, None);
        assert!(!request.snapshot_on_scan);
    }

    #[test]
    fn test_apply_cached_snapshot_to_request_skips_sink_scan() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .snapshot_seqs(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                88_u64,
            )]))))
            .build();
        let mut request = ScanRequest {
            snapshot_on_scan: true,
            ..Default::default()
        };

        apply_cached_snapshot_to_request(&query_ctx, region_id, true, &mut request);

        assert_eq!(request.memtable_max_sequence, None);
        assert!(request.snapshot_on_scan);
    }

    #[test]
    fn test_bind_snapshot_bound_region_seq_reuses_existing_snapshot() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .snapshot_seqs(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                42_u64,
            )]))))
            .build();

        let err = bind_snapshot_bound_region_seq(&query_ctx, region_id, 99).unwrap_err();

        assert!(matches!(err, Error::ConflictingSnapshotSequence { .. }));
        assert_eq!(query_ctx.get_snapshot(region_id.as_u64()), Some(42));
    }

    #[test]
    fn test_bind_snapshot_bound_region_seq_sets_snapshot_once() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default().build();

        let seq = bind_snapshot_bound_region_seq(&query_ctx, region_id, 99).unwrap();

        assert_eq!(seq, 99);
        assert_eq!(query_ctx.get_snapshot(region_id.as_u64()), Some(99));
    }

    #[test]
    fn test_scan_request_from_query_context_applies_incremental_after_seq_for_source_scan() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (
                    FLOW_INCREMENTAL_MODE.to_string(),
                    "memtable_only".to_string(),
                ),
                (
                    FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                    format!(r#"{{"{}":55}}"#, region_id.as_u64()),
                ),
            ]))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();
        assert_eq!(request.memtable_min_sequence, Some(55));
        assert_eq!(request.sst_min_sequence, None);
        assert!(request.skip_sst_files);
        assert!(!request.exact_sequence_range);
    }

    #[test]
    fn test_scan_request_from_sequence_range_context_excludes_sink_scan() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (
                    FLOW_INCREMENTAL_MODE.to_string(),
                    FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
                ),
                (
                    FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                    format!(r#"{{"{}":55}}"#, region_id.as_u64()),
                ),
                (
                    FLOW_SINK_TABLE_ID.to_string(),
                    region_id.table_id().to_string(),
                ),
            ]))
            .snapshot_seqs(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                88_u64,
            )]))))
            .sst_min_sequences(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                77_u64,
            )]))))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(!request.exact_sequence_range);
        assert!(!request.skip_sst_files);
        assert_eq!(request.memtable_min_sequence, None);
        assert_eq!(request.memtable_max_sequence, None);
        assert_eq!(request.sst_min_sequence, None);
    }

    #[test]
    fn test_scan_request_from_query_context_does_not_apply_incremental_for_sink_table() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (
                    FLOW_INCREMENTAL_MODE.to_string(),
                    "memtable_only".to_string(),
                ),
                (
                    FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                    format!(r#"{{"{}":55}}"#, region_id.as_u64()),
                ),
                (
                    FLOW_SINK_TABLE_ID.to_string(),
                    region_id.table_id().to_string(),
                ),
            ]))
            .snapshot_seqs(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                88_u64,
            )]))))
            .sst_min_sequences(Arc::new(RwLock::new(HashMap::from([(
                region_id.as_u64(),
                77_u64,
            )]))))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();
        assert_eq!(request.memtable_min_sequence, None);
        assert_eq!(request.memtable_max_sequence, None);
        assert_eq!(request.sst_min_sequence, None);
        assert!(!request.skip_sst_files);
        assert!(!request.snapshot_on_scan);
    }

    #[test]
    fn test_scan_request_from_query_context_rejects_missing_memtable_only_region() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (
                    FLOW_INCREMENTAL_MODE.to_string(),
                    "memtable_only".to_string(),
                ),
                (
                    FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                    r#"{"9":55}"#.to_string(),
                ),
            ]))
            .build();

        let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();
        assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
    }

    #[test]
    fn test_scan_request_from_sequence_range_rejects_missing_source_bound() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (
                    FLOW_INCREMENTAL_MODE.to_string(),
                    FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
                ),
                (
                    FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                    r#"{"9":55}"#.to_string(),
                ),
            ]))
            .build();

        let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();
        assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    }

    #[test]
    fn test_scan_request_from_query_context_rejects_invalid_incremental_json() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([(
                FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                "not-json".to_string(),
            )]))
            .build();

        let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();
        assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    }

    #[test]
    fn test_scan_request_from_query_context_rejects_invalid_sink_table_id() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([(
                FLOW_SINK_TABLE_ID.to_string(),
                "abc".to_string(),
            )]))
            .build();

        let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();
        assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    }
}
