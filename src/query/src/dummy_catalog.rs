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
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use api::v1::SemanticType;
use async_trait::async_trait;
use catalog_api::error::Result as CatalogResult;
use catalog_api::{CatalogManager, CatalogManagerRef};
use common_catalog::consts::FILE_ENGINE;
use common_catalog::consts::RELATIONAL_ENGINE;
use common_recordbatch::filter::SimpleFilterEvaluator;
use common_recordbatch::{DfRecordBatch, OrderOption};
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider, Session};
use datafusion::datasource::TableProvider;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::{RecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion_common::DataFusionError;
use datafusion_expr::{Expr, TableProviderFilterPushDown, TableType};
use datatypes::arrow::array::{Array, UInt32Array};
use datatypes::arrow::datatypes::{Schema as ArrowSchema, SchemaRef};
use datatypes::data_type::DataType;
use datatypes::types::json_type::JsonNativeType;
use futures::Stream;
use futures::stream::BoxStream;
use session::context::{QueryContext, QueryContextRef};
use session::hints::{PROMETHEUS_METADATA_DISTINCT, PROMETHEUS_METADATA_DISTINCT_VALUE};
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME, is_metric_engine,
};
use store_api::region_engine::{
    LiveSeriesTagBatches, LiveSeriesTagReservation, RegionEngineRef, RegionScanner,
};
use store_api::storage::consts::{ReservedColumnId, is_internal_column};
use store_api::storage::{
    MetadataAggrHint, RegionId, ScanRequest, TimeSeriesDistribution, TimeSeriesRowSelector,
};
use table::TableRef;
use table::metadata::{TableId, TableInfoRef};
use table::table::adapter::{dictionary_encode_string_columns, supports_pk_dictionary_encoding};
use table::table::scan::RegionScanExec;

use crate::error::{GetRegionMetadataSnafu, Result};
use crate::optimizer::slice_agg_cache::{slice_agg_cache_enabled, slicing_range};
use crate::options::{FlowIncrementalMode, FlowQueryExtensions, scan_read_policy};

/// Per-scan cap for the metadata-only tag fast path, which must stay bounded
/// even when the query memory pool is unbounded.
const PROMETHEUS_METADATA_DISTINCT_MAX_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
struct MaterializedTags {
    batches: Vec<DfRecordBatch>,
    _reservation: LiveSeriesTagReservation,
}

#[derive(Debug)]
struct MaterializedTagsPartition {
    schema: SchemaRef,
    materialized: Arc<MaterializedTags>,
}

impl PartitionStream for MaterializedTagsPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        Box::pin(MaterializedTagsStream {
            schema: self.schema.clone(),
            batches: self.materialized.batches.clone().into_iter(),
            _materialized: self.materialized.clone(),
        })
    }
}

struct MaterializedTagsStream {
    schema: SchemaRef,
    batches: std::vec::IntoIter<DfRecordBatch>,
    _materialized: Arc<MaterializedTags>,
}

impl Stream for MaterializedTagsStream {
    type Item = datafusion::error::Result<DfRecordBatch>;

    fn poll_next(
        self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        Poll::Ready(this.batches.next().map(Ok))
    }
}

impl RecordBatchStream for MaterializedTagsStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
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

    async fn prometheus_metadata_distinct_scan(
        &self,
        scanner: &mut dyn RegionScanner,
        projection: Option<&Vec<usize>>,
        request: &ScanRequest,
        sliced: bool,
        memory_pool: &Arc<dyn MemoryPool>,
        max_bytes: usize,
    ) -> datafusion::error::Result<Option<Arc<dyn ExecutionPlan>>> {
        if !request.prometheus_metadata_distinct
            || !self.has_prometheus_metadata_distinct_marker()
            || !self.is_logical_metric_provider()
            || sliced
            || request.limit.is_some()
            || request.metadata_aggr_hint.is_some()
            || request.memtable_max_sequence.is_some()
            || request.memtable_min_sequence.is_some()
            || request.sst_min_sequence.is_some()
            || request.skip_sst_files
            || request.snapshot_on_scan
            || request.exact_sequence_range
            || request.series_row_selector.is_some()
            || request.distribution.is_some()
            || request.output_ordering.is_some()
        {
            return Ok(None);
        }
        let Some(projection) = projection else {
            return Ok(None);
        };
        let Some(expected_schema) = self.prometheus_metadata_distinct_schema(projection) else {
            return Ok(None);
        };
        let scanner_schema = scanner.schema();
        let scanner_arrow_schema = scanner_schema.arrow_schema();
        if scanner_arrow_schema.fields().len() != expected_schema.fields().len() {
            return Ok(None);
        }
        let scanner_metadata = scanner.metadata();
        let mut tag_ids = Vec::with_capacity(expected_schema.fields().len());
        for (expected, actual) in expected_schema
            .fields()
            .iter()
            .zip(scanner_arrow_schema.fields().iter())
        {
            if expected.name() != actual.name() || expected.data_type() != actual.data_type() {
                return Ok(None);
            }
            let Some(column) = scanner_metadata.column_by_name(expected.name()) else {
                return Ok(None);
            };
            if column.semantic_type != SemanticType::Tag {
                return Ok(None);
            }
            tag_ids.push(column.column_id);
        }
        let table_id = self.region_id.table_id();
        let batches = match scanner
            .read_live_series_tags(&tag_ids, table_id, memory_pool, max_bytes)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?
        {
            Some(batches) => batches,
            None => return Ok(None),
        };
        let Some((batches, reservation)) =
            self.convert_prometheus_metadata_distinct_batches(&expected_schema, batches, table_id)
        else {
            return Ok(None);
        };
        let partition: Arc<dyn PartitionStream> = Arc::new(MaterializedTagsPartition {
            schema: expected_schema.clone(),
            materialized: Arc::new(MaterializedTags {
                batches,
                _reservation: reservation,
            }),
        });
        let Ok(exec) =
            StreamingTableExec::try_new(expected_schema, vec![partition], None, None, false, None)
        else {
            return Ok(None);
        };
        let exec: Arc<dyn ExecutionPlan> = Arc::new(exec);
        Ok(Some(exec))
    }

    fn prometheus_metadata_distinct_schema(&self, projection: &[usize]) -> Option<SchemaRef> {
        let schema = self.schema();
        let mut seen = HashSet::with_capacity(projection.len());
        let mut fields = Vec::with_capacity(projection.len());
        for &index in projection {
            if !seen.insert(index) {
                return None;
            }
            let column = self.metadata.column_metadatas.get(index)?;
            if column.semantic_type != SemanticType::Tag
                || ReservedColumnId::is_reserved(column.column_id)
                || is_internal_column(&column.column_schema.name)
            {
                return None;
            }
            fields.push(schema.fields().get(index)?.clone());
        }
        Some(Arc::new(ArrowSchema::new_with_metadata(
            fields,
            schema.metadata().clone(),
        )))
    }

    fn convert_prometheus_metadata_distinct_batches(
        &self,
        expected_schema: &SchemaRef,
        source: LiveSeriesTagBatches,
        table_id: u32,
    ) -> Option<(Vec<DfRecordBatch>, LiveSeriesTagReservation)> {
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = source;
        let mut output = Vec::with_capacity(batches.len());
        for raw in batches {
            let batch = self.convert_prometheus_metadata_distinct_batch(
                expected_schema,
                &raw.batch,
                table_id,
            )?;
            let bytes = batch.get_array_memory_size();
            if !reservation.try_charge(bytes) {
                return None;
            }
            output.push(batch);
            reservation.release(raw.charged_bytes);
            drop(raw.batch);
        }
        Some((output, reservation))
    }

    fn convert_prometheus_metadata_distinct_batch(
        &self,
        expected_schema: &SchemaRef,
        batch: &DfRecordBatch,
        table_id: u32,
    ) -> Option<DfRecordBatch> {
        let expected_columns = expected_schema.fields().len();
        let schema = batch.schema();
        if schema.fields().len() != expected_columns + 1 {
            return None;
        }
        let table_ids = batch.column(0).as_any().downcast_ref::<UInt32Array>()?;
        if table_ids.null_count() != 0 || table_ids.values().iter().any(|&value| value != table_id)
        {
            return None;
        }
        let mut columns = Vec::with_capacity(expected_columns);
        for (column_index, field) in expected_schema.fields().iter().enumerate() {
            let batch_index = column_index + 1;
            if schema.field(batch_index).name() != field.name() {
                return None;
            }
            let array = batch.column(batch_index);
            let array = if array.data_type() == field.data_type() {
                array.clone()
            } else {
                datatypes::arrow::compute::cast(array.as_ref(), field.data_type()).ok()?
            };
            columns.push(array);
        }
        DfRecordBatch::try_new(expected_schema.clone(), columns).ok()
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
        let sliced_projection = self.carry_time_index_for_slicing(state, &mut request);
        if let Some(query_ctx) = &self.query_ctx {
            let is_sink_scan = is_sink_scan(query_ctx, self.region_id)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            apply_cached_snapshot_to_request(query_ctx, self.region_id, is_sink_scan, &mut request);
        }

        let mut scanner = self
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

        let memory_pool = state.runtime_env().memory_pool.clone();
        if let Some(exec) = self
            .prometheus_metadata_distinct_scan(
                scanner.as_mut(),
                projection,
                &request,
                sliced_projection.is_some(),
                &memory_pool,
                PROMETHEUS_METADATA_DISTINCT_MAX_BYTES,
            )
            .await?
        {
            return Ok(exec);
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

    /// Whether this provider scans a logical metric-engine region. A physical
    /// metric stream carries the engine's reserved internal tag columns.
    pub(crate) fn is_logical_metric_provider(&self) -> bool {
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

    /// Whether this scan's query context carries the v1 Prometheus metadata
    /// distinct marker.
    pub(crate) fn has_prometheus_metadata_distinct_marker(&self) -> bool {
        self.query_ctx.as_ref().is_some_and(|query_ctx| {
            query_ctx.extension(PROMETHEUS_METADATA_DISTINCT)
                == Some(PROMETHEUS_METADATA_DISTINCT_VALUE)
        })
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

    pub(crate) fn has_prometheus_metadata_distinct_hint(&self) -> bool {
        self.scan_request
            .lock()
            .unwrap()
            .prometheus_metadata_distinct
    }

    pub(crate) fn set_prometheus_metadata_distinct_hint(&self, enabled: bool) {
        self.scan_request
            .lock()
            .unwrap()
            .prometheus_metadata_distinct = enabled;
    }

    pub fn with_sequence(&self, sequence: u64) {
        self.scan_request.lock().unwrap().memtable_max_sequence = Some(sequence);
    }

    #[cfg(test)]
    pub(crate) fn with_query_context(mut self, query_ctx: QueryContextRef) -> Self {
        self.query_ctx = Some(query_ctx);
        self
    }

    pub(crate) fn with_json_type_hint(&self, hint: HashMap<String, JsonNativeType>) {
        self.scan_request.lock().unwrap().json_type_hint = hint;
    }

    /// Whether this Mito-backed scan still needs a metadata-aggregation hint.
    /// Optimizer passes may revisit the same aggregate; an already hinted
    /// provider is left alone.
    pub(crate) fn needs_metadata_aggr_hint(&self) -> bool {
        self.aggregates_from_mito()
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
        if self.aggregates_from_mito() && !hint.is_empty() {
            self.scan_request.lock().unwrap().metadata_aggr_hint = Some(hint);
        }
    }

    fn aggregates_from_mito(&self) -> bool {
        matches!(self.engine.name(), "mito" | "metric")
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

    use common_error::ext::{BoxedError, ErrorExt};
    use common_error::status_code::StatusCode;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::physical_plan::display::{DisplayAs, DisplayFormatType};
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use futures::TryStreamExt;
    use futures::future::BoxFuture;
    use session::context::QueryContextBuilder;
    use store_api::region_engine::{
        LiveSeriesTagBatch, PrepareRequest, QueryScanContext, ScannerProperties,
    };
    use store_api::storage::{ColumnId, ScanReadPolicy, TableId};

    use super::*;
    use crate::error::Error;
    use crate::options::{
        FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE,
        FLOW_RETURN_REGION_SEQ, FLOW_SINK_TABLE_ID, with_bulk_once_scans,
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

    #[test]
    fn test_prometheus_metadata_distinct_batches_match_dictionary_schema_and_table_id() {
        use datatypes::arrow::array::{ArrayRef, StringArray};
        use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field};

        let metadata =
            crate::optimizer::test_util::mock_table_provider(test_region_id()).region_metadata();
        let engine = Arc::new(
            crate::optimizer::test_util::MetaRegionEngine::with_metadata(metadata.clone())
                .with_engine_name("metric"),
        );
        let provider = DummyTableProvider::new(metadata.region_id, engine, metadata);
        let expected = provider
            .prometheus_metadata_distinct_schema(&[0])
            .expect("tag projection is metadata distinct eligible");
        assert_eq!(
            expected.field(0).data_type(),
            &ArrowDataType::Dictionary(
                Box::new(ArrowDataType::UInt32),
                Box::new(ArrowDataType::Utf8)
            )
        );
        let batch_schema = Arc::new(ArrowSchema::new(vec![
            Field::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ArrowDataType::UInt32,
                false,
            ),
            Field::new("k0", ArrowDataType::Utf8, true),
        ]));
        let table_id = provider.region_id.table_id();
        let batch = DfRecordBatch::try_new(
            batch_schema,
            vec![
                Arc::new(UInt32Array::from(vec![table_id])) as ArrayRef,
                Arc::new(StringArray::from(vec!["a"])) as ArrayRef,
            ],
        )
        .unwrap();
        let raw_bytes = batch.get_array_memory_size();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let reservation = LiveSeriesTagReservation::new(&pool, 1024 * 1024);
        assert!(reservation.try_charge(raw_bytes));
        let (converted, reservation) = provider
            .convert_prometheus_metadata_distinct_batches(
                &expected,
                LiveSeriesTagBatches {
                    batches: vec![LiveSeriesTagBatch {
                        batch: batch.clone(),
                        charged_bytes: raw_bytes,
                    }],
                    reservation,
                },
                table_id,
            )
            .expect("matching table id and schema convert");
        let converted_bytes = converted[0].get_array_memory_size();
        assert_eq!(converted[0].schema(), expected);
        assert_eq!(converted[0].num_rows(), 1);
        assert_eq!(converted_bytes, reservation.size());
        assert_eq!(converted_bytes, pool.reserved());
        drop(converted);
        drop(reservation);
        assert_eq!(0, pool.reserved());

        let reservation = LiveSeriesTagReservation::new(&pool, 1024 * 1024);
        assert!(reservation.try_charge(raw_bytes));
        assert!(
            provider
                .convert_prometheus_metadata_distinct_batches(
                    &expected,
                    LiveSeriesTagBatches {
                        batches: vec![LiveSeriesTagBatch {
                            batch,
                            charged_bytes: raw_bytes,
                        }],
                        reservation,
                    },
                    table_id + 1,
                )
                .is_none()
        );
        assert_eq!(0, pool.reserved());
    }

    #[derive(Debug)]
    struct LiveTagScanner {
        schema: SchemaRef,
        metadata: RegionMetadataRef,
        properties: ScannerProperties,
        batches: Vec<DfRecordBatch>,
    }

    impl DisplayAs for LiveTagScanner {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "LiveTagScanner")
        }
    }

    impl RegionScanner for LiveTagScanner {
        fn name(&self) -> &str {
            "LiveTagScanner"
        }

        fn properties(&self) -> &ScannerProperties {
            &self.properties
        }

        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn metadata(&self) -> RegionMetadataRef {
            self.metadata.clone()
        }

        fn prepare(&mut self, _request: PrepareRequest) -> std::result::Result<(), BoxedError> {
            Ok(())
        }

        fn scan_partition(
            &self,
            _ctx: &QueryScanContext,
            _metrics_set: &ExecutionPlanMetricsSet,
            _partition: usize,
        ) -> std::result::Result<common_recordbatch::SendableRecordBatchStream, BoxedError>
        {
            unimplemented!()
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

        fn set_logical_region(&mut self, _logical_region: bool) {}

        fn set_query_load_region_id(&mut self, _region_id: RegionId) {}

        fn read_live_series_tags(
            &self,
            _tag_ids: &[ColumnId],
            _table_id: TableId,
            memory_pool: &Arc<dyn MemoryPool>,
            max_bytes: usize,
        ) -> BoxFuture<'static, std::result::Result<Option<LiveSeriesTagBatches>, BoxedError>>
        {
            let batches = self.batches.clone();
            let reservation = LiveSeriesTagReservation::new(memory_pool, max_bytes);
            Box::pin(async move {
                let mut materialized = Vec::with_capacity(batches.len());
                for batch in batches {
                    let charged_bytes = batch.get_array_memory_size();
                    if !reservation.try_charge(charged_bytes) {
                        return Ok(None);
                    }
                    materialized.push(LiveSeriesTagBatch {
                        batch,
                        charged_bytes,
                    });
                }
                Ok(Some(LiveSeriesTagBatches {
                    batches: materialized,
                    reservation,
                }))
            })
        }
    }

    #[tokio::test]
    async fn test_prometheus_metadata_distinct_scan_bounds_and_releases_materialization() {
        use datatypes::arrow::array::{ArrayRef, StringArray};
        use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field};

        let metadata =
            crate::optimizer::test_util::mock_table_provider(test_region_id()).region_metadata();
        let engine = Arc::new(
            crate::optimizer::test_util::MetaRegionEngine::with_metadata(metadata.clone())
                .with_engine_name("metric"),
        );
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([(
                PROMETHEUS_METADATA_DISTINCT.to_string(),
                PROMETHEUS_METADATA_DISTINCT_VALUE.to_string(),
            )]))
            .build();
        let provider = DummyTableProvider::new(metadata.region_id, engine, metadata.clone())
            .with_query_context(query_ctx);
        let expected = provider
            .prometheus_metadata_distinct_schema(&[0])
            .expect("tag projection is metadata distinct eligible");
        let table_id = provider.region_id.table_id();
        let raw_schema = Arc::new(ArrowSchema::new(vec![
            Field::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ArrowDataType::UInt32,
                false,
            ),
            Field::new("k0", ArrowDataType::Utf8, true),
        ]));
        let raw_batch = DfRecordBatch::try_new(
            raw_schema,
            vec![
                Arc::new(UInt32Array::from(vec![table_id])) as ArrayRef,
                Arc::new(StringArray::from(vec!["a"])) as ArrayRef,
            ],
        )
        .unwrap();
        let expected_bytes = provider
            .convert_prometheus_metadata_distinct_batch(&expected, &raw_batch, table_id)
            .expect("raw batch converts")
            .get_array_memory_size();
        let request = ScanRequest {
            prometheus_metadata_distinct: true,
            ..Default::default()
        };
        let projection = vec![0];

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let mut scanner = LiveTagScanner {
            schema: expected.clone(),
            metadata: metadata.clone(),
            properties: ScannerProperties::new(vec![], false, 0),
            batches: vec![raw_batch.clone()],
        };
        let plan = provider
            .prometheus_metadata_distinct_scan(
                &mut scanner,
                Some(&projection),
                &request,
                false,
                &pool,
                PROMETHEUS_METADATA_DISTINCT_MAX_BYTES,
            )
            .await
            .unwrap()
            .expect("bounded materialization succeeds");
        assert_eq!(expected_bytes, pool.reserved());
        let stream = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
        assert_eq!(expected_bytes, pool.reserved());
        drop(plan);
        assert_eq!(
            expected_bytes,
            pool.reserved(),
            "opened stream keeps the materialization charged"
        );
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        assert_eq!(1, batches.len());
        assert_eq!(1, batches[0].num_rows());
        assert_eq!(0, pool.reserved());

        let tiny_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
        let mut scanner = LiveTagScanner {
            schema: expected.clone(),
            metadata: metadata.clone(),
            properties: ScannerProperties::new(vec![], false, 0),
            batches: vec![raw_batch.clone()],
        };
        assert!(
            provider
                .prometheus_metadata_distinct_scan(
                    &mut scanner,
                    Some(&projection),
                    &request,
                    false,
                    &tiny_pool,
                    PROMETHEUS_METADATA_DISTINCT_MAX_BYTES,
                )
                .await
                .unwrap()
                .is_none(),
            "a bounded pool refuses the raw materialization"
        );
        assert_eq!(0, tiny_pool.reserved());

        let cap_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let mut scanner = LiveTagScanner {
            schema: expected,
            metadata,
            properties: ScannerProperties::new(vec![], false, 0),
            batches: vec![raw_batch.clone()],
        };
        let raw_bytes = raw_batch.get_array_memory_size();
        assert!(expected_bytes > 0);
        assert!(
            provider
                .prometheus_metadata_distinct_scan(
                    &mut scanner,
                    Some(&projection),
                    &request,
                    false,
                    &cap_pool,
                    raw_bytes,
                )
                .await
                .unwrap()
                .is_none(),
            "converted output refused while raw is live falls back"
        );
        assert_eq!(0, cap_pool.reserved());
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
