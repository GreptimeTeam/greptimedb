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
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};

use api::v1::SemanticType;
use async_trait::async_trait;
use catalog::error::Result as CatalogResult;
use catalog::{CatalogManager, CatalogManagerRef};
use common_catalog::consts::FILE_ENGINE;
use common_catalog::consts::RELATIONAL_ENGINE;
use common_recordbatch::OrderOption;
use common_recordbatch::filter::SimpleFilterEvaluator;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider, Session};
use datafusion::datasource::TableProvider;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::DataFusionError;
use datafusion_expr::{Expr, TableProviderFilterPushDown, TableType};
use datatypes::arrow::datatypes::SchemaRef;
use datatypes::data_type::DataType;
use datatypes::types::json_type::JsonNativeType;
use futures::stream::BoxStream;
use session::context::{QueryContext, QueryContextRef};
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::RegionEngineRef;
use store_api::storage::{
    CursorShard, RegionId, ScanRequest, TimeSeriesDistribution, TimeSeriesRowSelector,
};
use table::TableRef;
use table::metadata::{TableId, TableInfoRef};
use table::table::adapter::{dictionary_encode_string_columns, supports_pk_dictionary_encoding};
use table::table::scan::RegionScanExec;

use crate::error::{GetRegionMetadataSnafu, InvalidQueryContextExtensionSnafu, Result};
use crate::options::{
    FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE,
    FLOW_READ_ROW_SEQUENCE, FlowIncrementalMode, FlowQueryExtensions,
};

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
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let mut request = self.scan_request.lock().unwrap().clone();
        request.projection = projection.cloned();
        request.filters = filters.to_vec();
        request.limit = limit;
        if let Some(query_ctx) = &self.query_ctx {
            let is_sink_scan = is_sink_scan(query_ctx, self.region_id)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            apply_cached_snapshot_to_request(query_ctx, self.region_id, is_sink_scan, &mut request);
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
        Ok(Arc::new(scan_exec))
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

    /// Whether this Mito-backed scan still needs a count hint. Optimizer passes
    /// may revisit the same aggregate; an already hinted provider is left alone.
    pub(crate) fn needs_metadata_aggr_hint(&self) -> bool {
        self.aggregates_from_mito() && !self.scan_request.lock().unwrap().metadata_aggr_hint
    }

    /// Requests exact-count preparation from engines that scan through Mito.
    /// The metric engine forwards the request to its data region, whose count
    /// must absorb the added table-id filter before it is published.
    pub(crate) fn with_metadata_aggr_hint(&self) {
        if self.aggregates_from_mito() {
            self.scan_request.lock().unwrap().metadata_aggr_hint = true;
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
    /// Whether the read bounds rows with cursor shards instead of the handle's admission
    /// barrier, so a file adopted from another region is split into consumed and unconsumed
    /// rows.
    read_row_sequence: bool,
    /// The cursor shards the executing holder reads, keyed by the region that allocated the
    /// numbers. Only a physical row-sequence read carries them.
    creator_cursor_shards: Option<Arc<BTreeMap<u64, Vec<CursorShard>>>>,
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
            read_row_sequence: false,
            creator_cursor_shards: None,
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
            read_row_sequence: false,
            creator_cursor_shards: None,
        });
    };

    // Sink-table scans intentionally bypass all flow scan semantics. They should
    // behave like plain reads and must not participate in incremental lower bounds
    // or per-region snapshot binding/reuse.
    if flow_extensions.sink_table_id == Some(region_id.table_id()) {
        return Ok(FlowScanDecision::plain_scan());
    }

    let apply_incremental = flow_extensions.validate_for_scan(region_id)?;

    let memtable_max_sequence = query_ctx.get_snapshot(region_id.as_u64());

    // Only an exact incremental delta can bound rows by a shard cursor: a memtable-only read never
    // carries row sequences, so it must not opt into a physical-sequence read. A round that states
    // no incremental mode is a full or bootstrap one, and whatever it states about shards only
    // decides how each delivered row is reported — a round that states none still reports the
    // shards the engine derives from the rows it delivers — so the opt-in itself is the whole
    // request, and there is no stated range for it to apply.
    let read_row_sequence = match flow_extensions.incremental_mode {
        Some(FlowIncrementalMode::SequenceRange) => {
            apply_incremental && flow_extensions.read_row_sequence
        }
        Some(FlowIncrementalMode::MemtableOnly) => false,
        None => flow_extensions.read_row_sequence,
    };

    let exact_sequence_range = apply_incremental
        && flow_extensions.incremental_mode == Some(FlowIncrementalMode::SequenceRange);

    // A read that states its shards only to report what it delivers bounds no row by them, so it
    // takes no floor: a full or bootstrap round delivers every row its filters select, and a floor
    // would drop the rows below it from a snapshot meant to deliver all of them.
    let reports_shards_without_bounding = read_row_sequence && !exact_sequence_range;

    // A region's own memtables and files carry numbers this region allocated, but a region-level
    // bound cannot tell which shard a row belongs to, so it starts after the least advanced one.
    // Another creator's shards bound numbers this region never allocated, so they are no floor
    // here, and the holder's own snapshot stays the upper bound it always was.
    let memtable_min_sequence = if apply_incremental && !reports_shards_without_bounding {
        flow_extensions.own_cursor(region_id)
    } else {
        None
    };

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

    // request built from region-level numbers cannot carry. Refuse it rather than read it
    // without what it states.
    if flow_extensions.states_shard_cursors() && !read_row_sequence {
        return InvalidQueryContextExtensionSnafu {
            reason: format!(
                "{} states per-shard cursors, which only a physical shard read enforces: \
                 {}=true is required, and {}={} bounds rows by them.",
                FLOW_INCREMENTAL_AFTER_SEQS,
                FLOW_READ_ROW_SEQUENCE,
                FLOW_INCREMENTAL_MODE,
                FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE
            ),
        }
        .fail();
    }

    Ok(FlowScanDecision {
        is_sink_scan: false,
        snapshot_on_scan: memtable_max_sequence.is_none()
            && flow_extensions.should_collect_region_watermark(),
        memtable_min_sequence,
        memtable_max_sequence,
        skip_sst_files,
        exact_sequence_range,
        read_row_sequence,
        // A physical-sequence read is the only read that compares a row of an adopted file
        // against the domain its number came from, so it is the only one that needs the shards of
        // the creator it adopted from. The entries selected are this holder's own; grouping them
        // by creator is this lowering, not a second map on the wire.
        creator_cursor_shards: if read_row_sequence {
            flow_extensions.holder_cursor_shards(region_id)
        } else {
            None
        },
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
        read_row_sequence: decision.read_row_sequence,
        creator_cursor_shards: decision.creator_cursor_shards.clone(),
        memtable_min_sequence: decision.memtable_min_sequence,
        memtable_max_sequence: decision.memtable_max_sequence,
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
/// Used to fill the arg of `QueryEngineFactory::new_with_plugins` in datanode.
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

    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use session::context::QueryContextBuilder;

    use super::*;
    use crate::error::Error;
    use crate::options::{
        FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE,
        FLOW_READ_ROW_SEQUENCE, FLOW_RETURN_REGION_SEQ, FLOW_SINK_TABLE_ID,
    };
    use datatypes::value::Value;
    use partition::expr::{Operand, col as partition_col};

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
                TableProviderFilterPushDown::Inexact,
                TableProviderFilterPushDown::Inexact,
            ]
        );
    }

    fn test_region_id() -> RegionId {
        RegionId::new(1024, 1)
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

    /// The identity of one half-open expression slice `k0 >= lo AND k0 < hi`, in the form the
    /// extension carries it.
    fn slice_expr(lo: u64, hi: u64) -> String {
        partition_col("k0")
            .gt_eq(Operand::Value(Value::UInt64(lo)))
            .and(partition_col("k0").lt(Operand::Value(Value::UInt64(hi))))
            .as_json_str()
            .unwrap()
    }

    /// A `sequence_range` query context that opts into a physical row-sequence read.
    fn opted_in_sequence_range_context(
        after_seqs: String,
        snapshot_seqs: &[(RegionId, u64)],
    ) -> QueryContext {
        QueryContextBuilder::default()
            .extensions(HashMap::from([
                (
                    FLOW_INCREMENTAL_MODE.to_string(),
                    FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
                ),
                (FLOW_INCREMENTAL_AFTER_SEQS.to_string(), after_seqs),
                (FLOW_READ_ROW_SEQUENCE.to_string(), "true".to_string()),
            ]))
            .snapshot_seqs(Arc::new(RwLock::new(
                snapshot_seqs
                    .iter()
                    .map(|(id, seq)| (id.as_u64(), *seq))
                    .collect::<HashMap<u64, u64>>(),
            )))
            .build()
    }

    fn shards_of(request: &ScanRequest) -> BTreeMap<u64, Vec<CursorShard>> {
        request
            .creator_cursor_shards
            .as_deref()
            .cloned()
            .unwrap_or_default()
    }

    /// Two shards of one creator reach the scan request with their own bounds: a single
    /// region-level lower/upper bound would deliver the rows of the shard it dropped, or drop
    /// those of the shard still owed.
    #[test]
    fn test_scan_request_from_sequence_range_context_carries_every_shard() {
        let region_id = test_region_id();
        let low = slice_expr(0, 50);
        let high = slice_expr(50, 100);
        let query_ctx = opted_in_sequence_range_context(
            format!(
                r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":{},"seq":10,"until":20}},{{"creator":{},"expr":{},"seq":30,"until":45}}]}}}}"#,
                region_id.as_u64(),
                region_id.as_u64(),
                serde_json::to_string(&low).unwrap(),
                region_id.as_u64(),
                serde_json::to_string(&high).unwrap()
            ),
            &[(region_id, 60)],
        );

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(request.read_row_sequence);
        assert!(request.exact_sequence_range);
        assert_eq!(
            shards_of(&request),
            BTreeMap::from([(
                region_id.as_u64(),
                vec![
                    CursorShard::new(region_id.as_u64(), Some(low), 10).with_until(20),
                    CursorShard::new(region_id.as_u64(), Some(high), 30).with_until(45),
                ]
            )])
        );
        // The request envelope is the least advanced shard, not the cursor of any row.
        assert_eq!(request.memtable_min_sequence, Some(10));
        assert_eq!(request.memtable_max_sequence, Some(60));
    }

    /// A creator's bounds state the numbers that creator allocated, so neither the holding
    /// region's snapshot nor its own floor may cap them.
    #[test]
    fn test_scan_request_from_sequence_range_context_keeps_a_foreign_creator_bounds() {
        let region_id = test_region_id();
        let foreign_region_id = RegionId::new(region_id.table_id(), 2);
        let low = slice_expr(0, 50);
        let query_ctx = opted_in_sequence_range_context(
            format!(
                r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":null,"seq":5,"until":50}},{{"creator":{},"expr":{},"seq":2,"until":900}}]}}}}"#,
                region_id.as_u64(),
                region_id.as_u64(),
                foreign_region_id.as_u64(),
                serde_json::to_string(&low).unwrap()
            ),
            &[(region_id, 100)],
        );

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert_eq!(
            shards_of(&request),
            BTreeMap::from([
                (
                    region_id.as_u64(),
                    vec![CursorShard::whole_domain(region_id.as_u64(), 5).with_until(50)]
                ),
                (
                    foreign_region_id.as_u64(),
                    vec![
                        CursorShard::new(foreign_region_id.as_u64(), Some(low), 2).with_until(900)
                    ]
                ),
            ]),
            "the holder's snapshot and floor bound only the rows the holder allocated"
        );
        assert_eq!(request.memtable_min_sequence, Some(5));
        assert_eq!(request.memtable_max_sequence, Some(100));
    }

    /// Each holder reads the shards stated for it and no other: two holders may each owe a shard
    /// of the same creator, and one holder may owe shards of several creators. A shard states the
    /// creator it belongs to and is compared against that creator's numbers, never across
    /// creators.
    #[test]
    fn test_scan_request_from_sequence_range_context_selects_the_executing_holders_shards() {
        let region_id = test_region_id();
        let other_holder_id = RegionId::new(region_id.table_id(), 2);
        let shared_creator_id = RegionId::new(region_id.table_id(), 3);
        let foreign_creator_id = RegionId::new(region_id.table_id(), 4);
        let low = slice_expr(0, 50);
        let high = slice_expr(50, 100);
        let query_ctx = opted_in_sequence_range_context(
            format!(
                r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":{},"seq":10,"until":20}},{{"creator":{},"expr":null,"seq":40}}]}},"{}":{{"version":3,"shards":[{{"creator":{},"expr":{},"seq":30,"until":45}},{{"creator":{},"expr":null,"seq":2,"until":9}}]}}}}"#,
                region_id.as_u64(),
                shared_creator_id.as_u64(),
                serde_json::to_string(&low).unwrap(),
                region_id.as_u64(),
                other_holder_id.as_u64(),
                shared_creator_id.as_u64(),
                serde_json::to_string(&high).unwrap(),
                foreign_creator_id.as_u64(),
            ),
            &[(region_id, 60), (other_holder_id, 70)],
        );

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert_eq!(
            shards_of(&request),
            BTreeMap::from([
                (
                    region_id.as_u64(),
                    vec![CursorShard::whole_domain(region_id.as_u64(), 40)]
                ),
                (
                    shared_creator_id.as_u64(),
                    vec![
                        CursorShard::new(shared_creator_id.as_u64(), Some(low), 10).with_until(20)
                    ]
                ),
            ]),
            "the other holder's shard of the same creator is not this read's"
        );
        // The creator is stated by each shard and survives the lowering: the entry of region 3
        // carries region 3, and the holder's own shard names the holder, which allocated its
        // numbers. Nothing is attributed from the key the shard was grouped under.
        let stated = request.creator_cursor_shards.as_deref().unwrap();
        assert_eq!(
            stated[&shared_creator_id.as_u64()]
                .first()
                .map(|shard| shard.creator),
            Some(shared_creator_id.as_u64()),
            "the foreign shard keeps the region that allocated its numbers"
        );
        assert_eq!(
            stated[&region_id.as_u64()]
                .first()
                .map(|shard| shard.creator),
            Some(region_id.as_u64()),
            "the holder's own shard names the holder, which allocated its numbers"
        );
        assert_eq!(request.memtable_min_sequence, Some(40));
        assert_eq!(request.memtable_max_sequence, Some(60));

        let other_request = scan_request_from_query_context(other_holder_id, &query_ctx).unwrap();

        assert_eq!(
            shards_of(&other_request),
            BTreeMap::from([
                (
                    shared_creator_id.as_u64(),
                    vec![
                        CursorShard::new(shared_creator_id.as_u64(), Some(high), 30).with_until(45)
                    ]
                ),
                (
                    foreign_creator_id.as_u64(),
                    vec![CursorShard::whole_domain(foreign_creator_id.as_u64(), 2).with_until(9)]
                ),
            ])
        );
        assert_eq!(
            other_request.memtable_min_sequence, None,
            "another creator's numbers are no floor for the rows this holder allocated"
        );
        assert_eq!(other_request.memtable_max_sequence, Some(70));
    }

    /// Routing decides which regions take part, not the payload. A holder the payload does not
    /// name still reads an exact physical shard read whose shard map is explicitly empty: the
    /// engine refuses that against the layout it holds, so the read neither silently returns
    /// nothing new nor fails here as if the region were missing from the payload.
    #[test]
    fn test_scan_request_from_sequence_range_context_lowers_an_unlisted_holder_to_no_shard() {
        let region_id = test_region_id();
        let listed_holder_id = RegionId::new(region_id.table_id(), 2);
        let query_ctx = opted_in_sequence_range_context(
            format!(
                r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":null,"seq":10,"until":20}}]}}}}"#,
                listed_holder_id.as_u64(),
                listed_holder_id.as_u64(),
            ),
            &[(region_id, 60)],
        );

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(request.read_row_sequence);
        assert!(request.exact_sequence_range);
        assert_eq!(
            request.creator_cursor_shards,
            Some(Arc::new(BTreeMap::new())),
            "an empty shard map is stated, not left absent"
        );
        assert_eq!(request.memtable_min_sequence, None);
        assert_eq!(request.memtable_max_sequence, Some(60));
        assert!(!request.skip_sst_files);
        assert_eq!(request.sst_min_sequence, None);
    }

    /// A region stated as one number is its complete value domain, which is what the engine
    /// reads as a whole-domain shard.
    #[test]
    fn test_scan_request_from_sequence_range_context_reads_a_scalar_as_whole_domain() {
        let region_id = test_region_id();
        let query_ctx = opted_in_sequence_range_context(
            format!(r#"{{"{}":10}}"#, region_id.as_u64()),
            &[(region_id, 42)],
        );

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(request.read_row_sequence);
        assert_eq!(
            shards_of(&request),
            BTreeMap::from([(
                region_id.as_u64(),
                vec![CursorShard::whole_domain(region_id.as_u64(), 10)]
            )])
        );
        assert_eq!(request.memtable_min_sequence, Some(10));
        assert_eq!(request.memtable_max_sequence, Some(42));
        assert_eq!(request.sst_min_sequence, None);
    }

    /// Two spellings of one holder id state that holder twice: the cursor bounded by 9 would be
    /// replaced by the whole-domain scalar 2, so no request is built from the payload.
    #[test]
    fn test_scan_request_from_sequence_range_context_refuses_an_aliased_holder() {
        let region_id = test_region_id();
        let foreign_region_id = RegionId::new(region_id.table_id(), 2);
        let bounded = format!(
            r#"{{"version":3,"shards":[{{"creator":{},"expr":null,"seq":2,"until":9}}]}}"#,
            foreign_region_id.as_u64()
        );

        for after_seqs in [
            format!(
                r#"{{"{}":5,"{}":{},"0{}":2}}"#,
                region_id.as_u64(),
                foreign_region_id.as_u64(),
                bounded,
                foreign_region_id.as_u64()
            ),
            format!(
                r#"{{"{}":5,"0{}":2,"{}":{}}}"#,
                region_id.as_u64(),
                foreign_region_id.as_u64(),
                foreign_region_id.as_u64(),
                bounded
            ),
        ] {
            let query_ctx =
                opted_in_sequence_range_context(after_seqs.clone(), &[(region_id, 100)]);

            let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();

            assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
            assert_eq!(err.status_code(), StatusCode::InvalidArguments);
            let message = format!("{err}");
            assert!(
                message.contains("Duplicate holder region id"),
                "{after_seqs}: {message}"
            );
        }
    }

    /// The opt-in does not replace the holder's snapshot binding: without a cached bound the
    /// scan still binds one on open, so a stale upper bound is still rejected by the engine.
    #[test]
    fn test_scan_request_from_sequence_range_context_still_binds_the_holder_snapshot() {
        let region_id = test_region_id();
        let query_ctx =
            opted_in_sequence_range_context(format!(r#"{{"{}":10}}"#, region_id.as_u64()), &[]);

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(request.read_row_sequence);
        assert!(request.snapshot_on_scan);
        assert_eq!(request.memtable_max_sequence, None);
        assert_eq!(request.memtable_min_sequence, Some(10));
        assert!(!request.skip_sst_files);
    }

    /// A region-level payload that does not opt in keeps the legacy sequence-range read: no
    /// physical row sequences, no cursor shards, and the same envelope it always carried. A
    /// shard payload in the same mode is refused instead (see the refusal test below).
    #[test]
    fn test_scan_request_from_sequence_range_context_without_the_opt_in_stays_legacy() {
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

        assert!(!request.read_row_sequence);
        assert_eq!(request.creator_cursor_shards, None);
        assert!(request.exact_sequence_range);
        assert_eq!(request.memtable_min_sequence, Some(10));
        assert!(request.snapshot_on_scan);
    }

    /// Historical memtable-only reads never read physical row sequences, even when the query
    /// states the opt-in.
    #[test]
    fn test_scan_request_from_memtable_only_context_never_reads_row_sequence() {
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
                (FLOW_READ_ROW_SEQUENCE.to_string(), "true".to_string()),
            ]))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(!request.read_row_sequence);
        assert_eq!(request.creator_cursor_shards, None);
        assert!(request.skip_sst_files);
        assert!(!request.exact_sequence_range);
        assert_eq!(request.memtable_min_sequence, Some(55));
    }

    /// A full or bootstrap round opts into the physical row sequence without stating a mode: it
    /// reads every row its filters select, so the read bounds no row and states no floor, and it
    /// carries no shard until a round reports one.
    #[test]
    fn test_scan_request_from_a_full_round_opt_in_without_cursors_reads_the_physical_sequence() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (FLOW_RETURN_REGION_SEQ.to_string(), "true".to_string()),
                (FLOW_READ_ROW_SEQUENCE.to_string(), "true".to_string()),
            ]))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(request.read_row_sequence);
        assert!(!request.exact_sequence_range);
        assert_eq!(request.creator_cursor_shards, None);
        assert!(request.snapshot_on_scan);
        assert_eq!(request.memtable_min_sequence, None);
    }

    /// A sink scan keeps behaving like a plain read, shard cursors included, and a shard payload
    /// neither reaches it nor refuses it.
    #[test]
    fn test_scan_request_from_sequence_range_context_keeps_sink_scans_plain() {
        let region_id = test_region_id();
        let shards = format!(
            r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":null,"seq":10,"until":20}}]}}}}"#,
            region_id.as_u64(),
            region_id.as_u64()
        );

        let opted_in = opted_in_sequence_range_context(shards.clone(), &[(region_id, 60)]);
        let unopted = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (FLOW_INCREMENTAL_AFTER_SEQS.to_string(), shards),
                (
                    FLOW_SINK_TABLE_ID.to_string(),
                    region_id.table_id().to_string(),
                ),
            ]))
            .build();

        for mut query_ctx in [opted_in, unopted] {
            query_ctx.set_extension(
                FLOW_SINK_TABLE_ID.to_string(),
                region_id.table_id().to_string(),
            );

            let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

            assert!(!request.read_row_sequence);
            assert_eq!(request.creator_cursor_shards, None);
            assert_eq!(request.memtable_min_sequence, None);
            assert_eq!(request.memtable_max_sequence, None);
            assert!(!request.exact_sequence_range);
        }
    }

    /// A payload that states an inverted bound is refused where the read is lowered, so no
    /// ScanRequest is built from it: reading it as unbounded would widen the delta.
    #[test]
    fn test_scan_request_from_sequence_range_context_refuses_an_inverted_bound() {
        let region_id = test_region_id();
        let query_ctx = opted_in_sequence_range_context(
            format!(
                r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":null,"seq":10,"until":9}}]}}}}"#,
                region_id.as_u64(),
                region_id.as_u64()
            ),
            &[(region_id, 60)],
        );

        let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();
        assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert!(format!("{err}").contains("below its own cursor"));
    }

    /// A field the lowering does not read may state a bound, so it is refused instead of
    /// dropped.
    #[test]
    fn test_scan_request_from_sequence_range_context_refuses_an_unread_field() {
        let region_id = test_region_id();
        let query_ctx = opted_in_sequence_range_context(
            format!(
                r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":null,"seq":10,"upper":20}}]}}}}"#,
                region_id.as_u64(),
                region_id.as_u64()
            ),
            &[(region_id, 60)],
        );

        let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();
        assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
        assert!(format!("{err}").contains("unknown field"));
    }

    /// Two shards of one creator for the same value domain state two different cursors, and
    /// nothing says which one bounds a row.
    #[test]
    fn test_scan_request_from_sequence_range_context_refuses_an_ambiguous_shard() {
        let region_id = test_region_id();
        let expr = slice_expr(0, 50);
        let query_ctx = opted_in_sequence_range_context(
            format!(
                r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":{},"seq":10}},{{"creator":{},"expr":{},"seq":4}}]}}}}"#,
                region_id.as_u64(),
                region_id.as_u64(),
                serde_json::to_string(&expr).unwrap(),
                region_id.as_u64(),
                serde_json::to_string(&expr).unwrap()
            ),
            &[(region_id, 60)],
        );

        let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();
        assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
        assert!(format!("{err}").contains("more than one cursor"));
    }

    /// A shard payload states expressions and upper bounds that a request built from
    /// region-level numbers cannot carry. Without the opt-in the lowering refuses it instead of
    /// reading it as the region-level minimum.
    #[test]
    fn test_scan_request_from_sequence_range_context_refuses_shards_without_the_opt_in() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (
                    FLOW_INCREMENTAL_MODE.to_string(),
                    FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string(),
                ),
                (
                    FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                    format!(
                        r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":null,"seq":10,"until":20}}]}}}}"#,
                        region_id.as_u64(),
                        region_id.as_u64()
                    ),
                ),
            ]))
            .build();

        let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();
        assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        let message = format!("{err}");
        assert!(message.contains(FLOW_READ_ROW_SEQUENCE), "{message}");
        assert!(message.contains(FLOW_INCREMENTAL_AFTER_SEQS), "{message}");
    }

    /// A mode that never reads row sequences cannot enforce a shard payload either, even when
    /// the query states the opt-in.
    #[test]
    fn test_scan_request_from_memtable_only_context_refuses_shards() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (
                    FLOW_INCREMENTAL_MODE.to_string(),
                    "memtable_only".to_string(),
                ),
                (
                    FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                    format!(
                        r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":null,"seq":10,"until":20}}]}}}}"#,
                        region_id.as_u64(),
                        region_id.as_u64()
                    ),
                ),
                (FLOW_READ_ROW_SEQUENCE.to_string(), "true".to_string()),
            ]))
            .build();

        let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();
        assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    }

    /// A shard payload that states no mode is a full round's, and a full round that does not opt
    /// into the physical row sequence cannot enforce one: refused rather than read as the
    /// region-level minimum the shard form exists to replace.
    #[test]
    fn test_scan_request_from_incremental_context_refuses_shards_without_the_opt_in() {
        let region_id = test_region_id();
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([(
                FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                format!(
                    r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":null,"seq":10}}]}}}}"#,
                    region_id.as_u64(),
                    region_id.as_u64()
                ),
            )]))
            .build();

        let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();
        assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    }

    /// A repeated field inside a shard is refused at the lowering: raw JSON is required to state
    /// it, and a covering map would keep the last `until` and widen the read.
    #[test]
    fn test_scan_request_from_sequence_range_context_refuses_a_repeated_shard_field() {
        let region_id = test_region_id();
        let query_ctx = opted_in_sequence_range_context(
            format!(
                r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":null,"seq":10,"until":20,"until":60}}]}}}}"#,
                region_id.as_u64(),
                region_id.as_u64()
            ),
            &[(region_id, 60)],
        );

        let err = scan_request_from_query_context(region_id, &query_ctx).unwrap_err();
        assert!(matches!(err, Error::InvalidQueryContextExtension { .. }));
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert!(format!("{err}").contains("duplicate field"));
    }

    /// The lowering carries the shards without the terminal-watermark (report) intent: no
    /// `flow.return_region_seq` is stated, and nothing about the shards depends on it.
    #[test]
    fn test_scan_request_from_sequence_range_context_carries_shards_without_the_watermark_intent() {
        let region_id = test_region_id();
        let low = slice_expr(0, 50);
        let query_ctx = opted_in_sequence_range_context(
            format!(
                r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":{},"seq":10,"until":20}}]}}}}"#,
                region_id.as_u64(),
                region_id.as_u64(),
                serde_json::to_string(&low).unwrap()
            ),
            &[(region_id, 60)],
        );

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(!query_ctx.extensions().contains_key(FLOW_RETURN_REGION_SEQ));
        assert!(request.read_row_sequence);
        assert_eq!(
            shards_of(&request),
            BTreeMap::from([(
                region_id.as_u64(),
                vec![CursorShard::new(region_id.as_u64(), Some(low), 10).with_until(20)]
            )])
        );
    }

    /// A full or bootstrap round states shards without an incremental mode: the scan reads the
    /// physical sequence so each delivered row is reported under its shard, and states no exact
    /// range, so no row is bounded by a cursor it states.
    #[test]
    fn test_scan_request_from_a_full_round_context_states_pieces_without_a_bound() {
        let region_id = test_region_id();
        let low = slice_expr(0, 50);
        let query_ctx = QueryContextBuilder::default()
            .extensions(HashMap::from([
                (FLOW_RETURN_REGION_SEQ.to_string(), "true".to_string()),
                (FLOW_READ_ROW_SEQUENCE.to_string(), "true".to_string()),
                (
                    FLOW_INCREMENTAL_AFTER_SEQS.to_string(),
                    format!(
                        r#"{{"{}":{{"version":3,"shards":[{{"creator":{},"expr":{},"seq":10}}]}}}}"#,
                        region_id.as_u64(),
                        region_id.as_u64(),
                        serde_json::to_string(&low).unwrap()
                    ),
                ),
            ]))
            .build();

        let request = scan_request_from_query_context(region_id, &query_ctx).unwrap();

        assert!(request.read_row_sequence);
        assert!(
            !request.exact_sequence_range,
            "a full round states no range to bound its shards with"
        );
        assert_eq!(request.memtable_min_sequence, None);
        assert!(request.snapshot_on_scan);
        assert_eq!(
            shards_of(&request),
            BTreeMap::from([(
                region_id.as_u64(),
                vec![CursorShard::new(region_id.as_u64(), Some(low), 10)]
            )])
        );
    }
}
