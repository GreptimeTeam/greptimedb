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

pub(crate) mod exemplar;
mod otlp;

pub use exemplar::{Exemplar, ExemplarBatch, TsidHash, is_reserved_exemplar_tag};
pub use otlp::MetricInsertPreflight;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use ahash::{HashMap, HashMapExt, HashSet, HashSetExt};
use api::v1::alter_table_expr::Kind;
use api::v1::column_def::{options_from_compression, options_from_skipping, try_as_column_def};
use api::v1::flow::{DirtyWindowRequest, DirtyWindowRequests};
use api::v1::region::{
    InsertRequest as RegionInsertRequest, InsertRequests as RegionInsertRequests, RegionRequest,
    RegionRequestHeader,
};
use api::v1::value::ValueData;
use api::v1::{
    AlterTableExpr, ColumnDataType, ColumnSchema, CreateTableExpr, InsertRequests,
    RowInsertRequest, RowInsertRequests, Rows, SemanticType,
};
use arrow::array::BooleanArray;
use arrow::datatypes::{DataType as ArrowDataType, Schema as ArrowSchema};
use arrow::record_batch::RecordBatch;
use arrow_schema::extension::ExtensionType;
use catalog::CatalogManagerRef;
use client::{OutputData, OutputMeta};
use common_base::readable_size::ReadableSize;
use common_catalog::consts::{
    DEFAULT_PRIVATE_SCHEMA_NAME, PARENT_SPAN_ID_COLUMN, SERVICE_NAME_COLUMN, SPAN_ID_COLUMN,
    TIMESTAMP_END_COLUMN, TRACE_ID_COLUMN, TRACE_TABLE_NAME, TRACE_TABLE_NAME_SESSION_KEY,
    default_engine, is_ddl_reserved_table, metrics_exemplar_table_name,
    metrics_native_histogram_table_name, trace_operations_table_name, trace_services_table_name,
};
use common_event_recorder::DEFAULT_EVENTS_TABLE_NAME;
use common_frontend::slow_query_event::SLOW_QUERY_TABLE_NAME;
use common_grpc_expr::util::ColumnExpr;
use common_meta::cache::TableFlownodeSetCacheRef;
use common_meta::datanode::REGION_STATS_HISTORY_TABLE_NAME;
use common_meta::node_manager::NodeManagerRef;
use common_meta::peer::Peer;
use common_meta::rpc::ddl::TriggerReason;
use common_query::Output;
use common_query::native_histogram::{
    is_native_histogram_value_type, native_histogram_column_schema, native_histogram_value_type,
};
use common_query::prelude::{
    EXEMPLAR_METRIC_COLUMN, greptime_exemplar_labels, greptime_native_histogram,
    greptime_timestamp, greptime_value,
};
use common_telemetry::tracing_context::TracingContext;
use common_telemetry::{debug, error, warn};
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datatypes::schema::{
    ColumnDefaultConstraint, ColumnEncoding, CompressionOptions, Schema, SkippingIndexOptions,
};
use futures_util::{StreamExt, future, stream};
use meter_core::data::MeterRecord;
use meter_macros::write_meter;
use partition::manager::PartitionRuleManagerRef;
use session::context::QueryContextRef;
use session::hints::EXPERIMENTAL_NARTHEX_EXTENSION_KEY;
use snafu::ResultExt;
use snafu::prelude::*;
use sql::partition::partition_rule_for_hexstring;
use sql::statements::create::Partitions;
use sql::statements::insert::Insert;
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME, LOGICAL_TABLE_METADATA_KEY,
    METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY,
};
use store_api::mito_engine_options::{
    APPEND_MODE_KEY, COMPACTION_OPTION_KEYS, COMPACTION_TWCS_PREFIX, COMPACTION_TYPE,
    COMPACTION_TYPE_TWCS, MERGE_MODE_KEY, SKIP_WAL_KEY, SST_FORMAT_KEY, TTL_KEY,
};
use store_api::storage::consts::ReservedColumnId;
use store_api::storage::{RegionId, RegionNumber, TableId};
use table::TableRef;
use table::metadata::{TableInfo, TableInfoRef};
use table::requests::{
    AUTO_CREATE_TABLE_KEY, InsertRequest as TableInsertRequest, SEMANTIC_PER_TABLE_INDEX_KEY,
    SEMANTIC_PIPELINE, TABLE_DATA_MODEL, TABLE_DATA_MODEL_METRICS_EXEMPLAR_V1,
    TABLE_DATA_MODEL_TRACE_V1, TABLE_DATA_MODEL_TRACE_V2, TRACE_TABLE_PARTITIONS_HINT_KEY,
    VALID_TABLE_OPTION_KEYS, is_semantic_option_key, validate_semantic_option,
};
use table::table_name::TableName;
use table::table_reference::TableReference;
use tokio_util::sync::CancellationToken;

use crate::batcher::{ConversionMemoryLimiter, PendingRowsBatcher, PendingRowsPermit};
use crate::error::{
    CatalogSnafu, ColumnOptionsSnafu, CreatePartitionRulesSnafu, InvalidInsertRequestSnafu,
    JoinTaskSnafu, RequestInsertsSnafu, Result, TableNotFoundSnafu, WriteRejectedSnafu,
};
use crate::expr_helper;
use crate::region_req_factory::RegionRequestFactory;
use crate::req_convert::TablePartitioner;
use crate::req_convert::common::partitioner::{Partitioner, PendingKeys};
use crate::req_convert::common::preprocess_row_insert_requests;
use crate::req_convert::insert::{
    ColumnToRow, ImpureDefaultFiller, RowToRegion, StatementToRegion, TableToRegion,
    estimated_exemplar_record_batch_bytes, estimated_sparse_record_batch_bytes,
    exemplars_to_sparse_record_batch, fill_reqs_with_impure_default, rows_to_record_batch,
    sparse_rows_to_record_batch,
};
use crate::statement::StatementExecutor;
use crate::statement::ddl::is_retention_ttl;
use crate::write_dispatcher::{WriteDispatcher, WriteDispatcherRef};

pub struct Inserter {
    catalog_manager: CatalogManagerRef,
    pub(crate) partition_manager: PartitionRuleManagerRef,
    pub(crate) node_manager: NodeManagerRef,
    pub(crate) write_dispatcher: WriteDispatcherRef,
    pub(crate) table_flownode_set_cache: TableFlownodeSetCacheRef,
    /// Server-side upper bound for auto table creation on write.
    /// When `false`, missing tables are never auto-created regardless of the
    /// per-request `auto_create_table` hint. When `true`, the hint still applies.
    auto_create_table: bool,
    /// Time index unit for physical metric tables created by auto table creation.
    /// New logical tables created under such a physical table inherit its unit,
    /// so all metric-engine ingestion paths write timestamps in this unit.
    /// Defaults to milliseconds for compatibility.
    auto_create_physical_table_timestamp_unit: TimeUnit,
    pending_rows_batcher: Option<Arc<dyn PendingRowsBatcher>>,
    conversion_memory_limiter: Option<Arc<dyn ConversionMemoryLimiter>>,
    /// Timestamps handed to detached flow dirty-window notifications that have
    /// not finished yet. Bounds how much marker data in-flight notifications may
    /// keep alive, see [`MAX_PENDING_NOTIFICATION_TIMESTAMPS`].
    notification_pending_timestamps: Arc<AtomicU64>,
}

pub type InserterRef = Arc<Inserter>;

/// Hint for the table type to create automatically.
#[derive(Clone)]
pub enum AutoCreateTableType {
    /// A logical table with the physical table name.
    Logical(String),
    /// A physical table.
    Physical,
    /// The ordinary sparse append table for metric exemplars.
    Exemplar,
    /// A log table which is append-only.
    Log,
    /// A table that merges rows by `last_non_null` strategy.
    LastNonNull,
    /// Create table that build index and default partition rules on trace_id
    Trace { alter_existing: bool },
}

impl AutoCreateTableType {
    pub fn as_str(&self) -> &'static str {
        match self {
            AutoCreateTableType::Logical(_) => "logical",
            AutoCreateTableType::Physical => "physical",
            AutoCreateTableType::Exemplar => "exemplar",
            AutoCreateTableType::Log => "log",
            AutoCreateTableType::LastNonNull => "last_non_null",
            AutoCreateTableType::Trace { .. } => "trace",
        }
    }

    fn alter_existing(&self) -> bool {
        !matches!(
            self,
            Self::Trace {
                alter_existing: false
            }
        )
    }
}

/// Split insert requests into normal and instant requests.
///
/// Where instant requests are requests with ttl=instant,
/// and normal requests are requests with ttl set to other values.
///
/// This is used to split requests for different processing.
#[derive(Clone, Default)]
pub struct InstantAndNormalInsertRequests {
    /// Requests with normal ttl.
    pub normal_requests: RegionInsertRequests,
    /// Requests with ttl=instant.
    /// Discarded at the frontend: they never reach a memtable and never mark flow windows dirty.
    pub instant_requests: RegionInsertRequests,
    pub(crate) pending_keys: PendingKeys,
}

/// Metric writes bound to the same resolved tables used by their exemplars.
#[derive(Default)]
pub struct PreparedMetricInserts {
    requests: InstantAndNormalInsertRequests,
    table_infos: HashMap<TableId, TableInfoRef>,
}

impl PreparedMetricInserts {
    /// Returns the source tables captured during routing, including auto-created tables.
    pub fn source_tables(&self) -> impl Iterator<Item = &TableInfoRef> {
        self.table_infos.values()
    }
}

impl Inserter {
    /// Checks the assumptions of the logical bulk path without changing tables.
    /// Unsupported requests retain ordinary insertion, including schema policy,
    /// defaults, instant TTL and row-based Flow delivery.
    pub async fn can_batch_metric_rows(
        &self,
        requests: &RowInsertRequests,
        ctx: &QueryContextRef,
        physical_table: &str,
    ) -> Result<bool> {
        if self.auto_create_disabled_reason(ctx)?.is_some() || ctx.extension(TTL_KEY).is_some() {
            return Ok(false);
        }
        let schema = ctx.current_schema();
        let mut names = Vec::with_capacity(requests.inserts.len());
        for request in &requests.inserts {
            // The logical bulk encoder only supports scalar metric schemas;
            // any time index unit is accepted — requests are converted to the
            // destination table's unit during batch alignment.
            // Check new tables too, before catalog lookup or schema changes.
            if request.rows.as_ref().is_some_and(|rows| {
                rows.schema.iter().any(|column| {
                    column.datatype_extension.is_some()
                        || !matches!(
                            ColumnDataType::try_from(column.datatype),
                            Ok(ColumnDataType::TimestampSecond
                                | ColumnDataType::TimestampMillisecond
                                | ColumnDataType::TimestampMicrosecond
                                | ColumnDataType::TimestampNanosecond
                                | ColumnDataType::Float64
                                | ColumnDataType::String)
                        )
                })
            }) {
                return Ok(false);
            }

            names.push(TableName::new(
                ctx.current_catalog(),
                &schema,
                &request.table_name,
            ));
        }
        let tables = self
            .catalog_manager
            .tables_by_names(&names, None)
            .await
            .context(CatalogSnafu)?;
        for table in tables.into_iter().flatten() {
            let info = table.table_info();
            if !is_bulk_logical_table(&info, physical_table)
                || info
                    .meta
                    .schema
                    .column_schemas()
                    .iter()
                    .any(|column| column.default_constraint().is_some())
            {
                return Ok(false);
            }
            // Physical metric tags are nullable even when their logical schema
            // is not. Arrow alignment is stricter than ordinary metric insertion.
            if info
                .meta
                .primary_key_indices
                .iter()
                .any(|&index| !info.meta.schema.column_schemas()[index].is_nullable())
            {
                return Ok(false);
            }
            // The Flow cache does not render the flow type, so every Flow source
            // stays on the row-insert path instead of the batched bulk path.
            match self.table_flownode_set_cache.get(info.table_id()).await {
                Ok(None) => {}
                Ok(Some(flows)) if flows.is_empty() => {}
                _ => return Ok(false),
            }
        }
        Ok(true)
    }

    /// Meters an original logical-table request before bulk routing, without
    /// cloning its rows or changing the request boundary used for accounting.
    pub async fn meter_row_inserts(
        requests: &mut RowInsertRequests,
        ctx: &QueryContextRef,
    ) -> Result<u64> {
        let metered = InstantAndNormalInsertRequests {
            normal_requests: RegionInsertRequests {
                requests: requests
                    .inserts
                    .iter_mut()
                    .map(|request| RegionInsertRequest {
                        rows: request.rows.take(),
                        ..Default::default()
                    })
                    .collect(),
            },
            instant_requests: RegionInsertRequests::default(),
            pending_keys: Default::default(),
        };
        let cost = write_meter!(
            ctx.current_catalog(),
            ctx.current_schema(),
            metered,
            ctx.write_rows_to_admit(
                ctx.current_catalog(),
                &ctx.current_schema(),
                count_insert_rows(&metered)?
            ),
            ctx.channel() as u8
        )
        .await
        .context(WriteRejectedSnafu);
        for (request, region) in requests
            .inserts
            .iter_mut()
            .zip(metered.normal_requests.requests)
        {
            request.rows = region.rows;
        }
        cost
    }

    /// Creates a row inserter with the default write dispatcher.
    pub fn new(
        catalog_manager: CatalogManagerRef,
        partition_manager: PartitionRuleManagerRef,
        node_manager: NodeManagerRef,
        table_flownode_set_cache: TableFlownodeSetCacheRef,
        auto_create_table: bool,
    ) -> Self {
        Self {
            write_dispatcher: Arc::new(WriteDispatcher::new(
                node_manager.clone(),
                partition_manager.clone(),
            )),
            catalog_manager,
            partition_manager,
            node_manager,
            table_flownode_set_cache,
            auto_create_table,
            auto_create_physical_table_timestamp_unit: TimeUnit::Millisecond,
            pending_rows_batcher: None,
            conversion_memory_limiter: None,
            notification_pending_timestamps: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Sets the time index unit for auto-created physical metric tables.
    pub fn with_auto_create_physical_table_timestamp_unit(mut self, unit: TimeUnit) -> Self {
        self.auto_create_physical_table_timestamp_unit = unit;
        self
    }

    /// Installs the shared dispatcher used by direct writes and batch flushes.
    pub fn with_write_dispatcher(mut self, dispatcher: WriteDispatcherRef) -> Self {
        self.write_dispatcher = dispatcher;
        self
    }

    /// Installs the shared batcher; callers explicitly select its ingestion entry point.
    pub fn with_pending_rows_batcher(
        mut self,
        batcher: Option<Arc<dyn PendingRowsBatcher>>,
    ) -> Self {
        self.pending_rows_batcher = batcher;
        self
    }

    /// Installs a non-blocking memory limiter for unbatched sparse conversion paths.
    pub fn with_conversion_memory_limiter(
        mut self,
        limiter: Option<Arc<dyn ConversionMemoryLimiter>>,
    ) -> Self {
        self.conversion_memory_limiter = limiter;
        self
    }

    pub async fn handle_column_inserts(
        &self,
        requests: InsertRequests,
        ctx: QueryContextRef,
        statement_executor: &StatementExecutor,
    ) -> Result<Output> {
        let row_inserts = ColumnToRow::convert(requests)?;
        self.handle_row_inserts(row_inserts, ctx, statement_executor, false, false)
            .await
    }

    /// Handles row inserts request and creates a physical table on demand.
    pub async fn handle_row_inserts(
        &self,
        mut requests: RowInsertRequests,
        ctx: QueryContextRef,
        statement_executor: &StatementExecutor,
        accommodate_existing_schema: bool,
        is_single_value: bool,
    ) -> Result<Output> {
        preprocess_row_insert_requests(&mut requests.inserts)?;
        self.handle_row_inserts_with_create_type(
            requests,
            ctx,
            statement_executor,
            AutoCreateTableType::Physical,
            accommodate_existing_schema,
            is_single_value,
        )
        .await
    }

    /// Inserts exemplars using sparse bulk ingestion, Flow dirty-window notification, and
    /// nanosecond auto-create defaults.
    ///
    /// Exemplars whose source cannot be resolved, or whose inherited tags the destination
    /// lacks, are dropped instead of failing the batch. Drops are counted only once the
    /// write succeeds, so a client retrying a failed request does not count them again. When
    /// the output carries write completions, as confirmed writes do, the drops are counted
    /// once those completions are awaited and report no error.
    pub async fn handle_exemplar_inserts(
        &self,
        mut exemplars: ExemplarBatch,
        ctx: QueryContextRef,
        statement_executor: &StatementExecutor,
        sources: &[TableInfoRef],
    ) -> Result<Output> {
        if exemplars.is_empty() {
            return meter_empty_exemplar_write(&ctx).await;
        }

        let resolved = self
            .resolve_exemplar_sources(&exemplars, &ctx, sources, statement_executor)
            .await?;
        let mut drops = ExemplarDrops {
            unresolved_source: exemplars
                .retain(|exemplar| resolved.contains_key(exemplar.metric.as_ref())),
            missing_destination_tag: 0,
        };
        if exemplars.is_empty() {
            return Ok(drops.record_on_success(meter_empty_exemplar_write(&ctx).await?));
        }

        let groups =
            exemplars.partition_by_destination(|metric| &resolved[metric].destination_table)?;
        let resolved_table_ids = resolved
            .into_iter()
            .map(|(name, source)| (name, source.table_id))
            .collect();
        let mut schema_requests = RowInsertRequests::default();
        for (name, group) in &groups {
            schema_requests.inserts.push(RowInsertRequest {
                table_name: name.clone(),
                rows: Some(Rows {
                    schema: group.request_schema()?,
                    rows: Vec::new(),
                }),
            });
        }
        let CreateAlterTableResult {
            instant_table_ids,
            table_infos,
        } = self
            .create_or_alter_tables_on_demand(
                &mut schema_requests,
                &ctx,
                AutoCreateTableType::Exemplar,
                statement_executor,
                false,
                false,
                None,
            )
            .await?;
        let mut destinations = table_infos
            .into_values()
            .map(|info| (info.name.clone(), info))
            .collect::<HashMap<_, _>>();
        let mut outputs = Vec::<Output>::with_capacity(groups.len());
        for (name, mut group) in groups {
            let result = async {
                let destination = destinations
                    .remove(&name)
                    .context(TableNotFoundSnafu { table_name: name })?;
                let schema = &destination.meta.schema;
                if group
                    .distinct_tags()
                    .iter()
                    .any(|tag| !schema.contains_column(tag))
                {
                    drops.missing_destination_tag += group.retain(|exemplar| {
                        exemplar
                            .series_labels
                            .keys()
                            .all(|tag| schema.contains_column(tag))
                    });
                    if group.is_empty() {
                        return Ok(None);
                    }
                }
                let instant = instant_table_ids.contains(&destination.table_id());
                self.execute_exemplar_write(
                    group,
                    &resolved_table_ids,
                    destination,
                    instant,
                    ctx.clone(),
                )
                .await
                .map(Some)
            }
            .await;
            match result {
                Ok(Some(output)) => outputs.push(output),
                Ok(None) => (),
                Err(error) => {
                    record_exemplar_failure(&mut outputs, error, &ctx).await?;
                    break;
                }
            }
        }
        let output = match merge_exemplar_outputs(outputs) {
            Some(output) => output,
            None => meter_empty_exemplar_write(&ctx).await?,
        };
        Ok(drops.record_on_success(output))
    }

    /// Resolves the pinned ID and exemplar destination of each writable source.
    ///
    /// Sources that are missing, are not logical metric-engine tables, or need new tags while
    /// automatic DDL is disabled are left out of the result.
    async fn resolve_exemplar_sources(
        &self,
        exemplars: &ExemplarBatch,
        ctx: &QueryContextRef,
        sources: &[TableInfoRef],
        statement_executor: &StatementExecutor,
    ) -> Result<HashMap<String, ResolvedExemplarSource>> {
        let mut resolved = HashMap::new();
        let mut tables = HashMap::new();
        for info in sources.iter().filter(|info| {
            info.catalog_name == ctx.current_catalog() && info.schema_name == ctx.current_schema()
        }) {
            if let Some(previous) = tables.insert(info.name.clone(), info.clone()) {
                ensure!(
                    previous.table_id() == info.table_id(),
                    InvalidInsertRequestSnafu {
                        reason: format!(
                            "exemplar source {} changed during write preparation",
                            info.name
                        ),
                    }
                );
            }
        }

        for name in exemplars.sources() {
            if !tables.contains_key(name) {
                let Some(table) = self
                    .get_table(ctx.current_catalog(), &ctx.current_schema(), name)
                    .await?
                else {
                    debug!("Dropping exemplars of missing source {name}");
                    continue;
                };
                tables.insert(name.clone(), table.table_info());
            }
            let info = &tables[name];
            if let Some(phy) = info
                .meta
                .options
                .extra_options
                .get(LOGICAL_TABLE_METADATA_KEY)
                && info.meta.engine == METRIC_ENGINE_NAME
                && !phy.is_empty()
            {
                resolved.insert(
                    name.clone(),
                    ResolvedExemplarSource {
                        table_id: info.table_id(),
                        destination_table: metrics_exemplar_table_name(phy),
                    },
                );
            }
        }

        let mut required_tags = BTreeMap::<String, BTreeSet<String>>::new();
        let mut last_series: Option<(&str, &BTreeMap<String, String>)> = None;
        for exemplar in exemplars
            .exemplars()
            .iter()
            .filter(|exemplar| resolved.contains_key(exemplar.metric.as_ref()))
        {
            let series_ref: &BTreeMap<String, String> = &exemplar.series_labels;
            if let Some((prev_metric, prev_series)) = last_series
                && prev_metric == exemplar.metric.as_ref()
                && std::ptr::eq(prev_series, series_ref)
            {
                continue;
            }
            let tags = required_tags
                .entry(exemplar.metric.to_string())
                .or_default();
            for name in series_ref.keys() {
                if !tags.contains(name) {
                    tags.insert(name.clone());
                }
            }
            last_series = Some((exemplar.metric.as_ref(), series_ref));
        }

        let mut alters = Vec::new();
        let mut refresh = Vec::new();
        for (name, tags) in required_tags {
            let info = &tables[&name];
            let tags = tags
                .into_iter()
                .map(|name| api::v1::helper::tag_column_schema(&name, ColumnDataType::String))
                .collect::<Vec<_>>();
            if let Some(add_columns) = exemplar_source_add_columns(info, &tags)? {
                if self.auto_create_disabled_reason(ctx)?.is_some() {
                    debug!(
                        "Dropping exemplars of source {name}, which requires new tags while automatic DDL is disabled"
                    );
                    resolved.remove(&name);
                    continue;
                }
                alters.push((
                    info.table_id(),
                    AlterTableExpr {
                        catalog_name: info.catalog_name.clone(),
                        schema_name: info.schema_name.clone(),
                        table_name: name,
                        kind: Some(Kind::AddColumns(add_columns)),
                    },
                ));
                refresh.push((info.clone(), tags));
            }
        }
        if !alters.is_empty() {
            // Validate all affected destinations before changing any source schema.
            let destinations = alters
                .iter()
                .map(|(_, alter)| &resolved[&alter.table_name].destination_table)
                .collect::<BTreeSet<_>>();
            for name in destinations {
                if let Some(table) = self
                    .get_table(ctx.current_catalog(), &ctx.current_schema(), name)
                    .await?
                {
                    validate_exemplar_table(&table.table_info())?;
                }
            }
            statement_executor
                .alter_logical_tables_with_ids(alters, ctx.clone(), TriggerReason::AutoAlter)
                .await?;
            for (pinned, tags) in refresh {
                let table = self
                    .get_table(&pinned.catalog_name, &pinned.schema_name, &pinned.name)
                    .await?
                    .with_context(|| InvalidInsertRequestSnafu {
                        reason: format!(
                            "exemplar source {} disappeared during reconciliation",
                            pinned.name
                        ),
                    })?;
                let info = table.table_info();
                ensure!(
                    info.table_id() == pinned.table_id(),
                    InvalidInsertRequestSnafu {
                        reason: format!(
                            "exemplar source {} changed during reconciliation",
                            pinned.name
                        ),
                    }
                );
                // Concurrent ADD IF NOT EXISTS can succeed on names alone; verify their definitions.
                ensure!(
                    exemplar_source_add_columns(&info, &tags)?.is_none(),
                    InvalidInsertRequestSnafu {
                        reason: format!(
                            "exemplar source {} is still missing inherited tags",
                            pinned.name
                        ),
                    }
                );
            }
        }
        Ok(resolved)
    }

    /// Meters the exemplar rows before they are persisted or discarded.
    async fn meter_exemplars(
        &self,
        exemplars: &ExemplarBatch,
        resolved_table_ids: &HashMap<String, TableId>,
        destination: &TableInfoRef,
        is_instant: bool,
        ctx: &QueryContextRef,
    ) -> Result<u64> {
        let catalog = destination.catalog_name.as_str();
        let schema = destination.schema_name.clone();
        let rows_to_admit = ctx.write_rows_to_admit(catalog, &schema, exemplars.len() as u64);
        let metered = build_exemplar_metered_requests(
            exemplars.to_unpadded_region_requests(resolved_table_ids, destination)?,
            is_instant,
        );
        write_meter!(catalog, schema, metered, rows_to_admit, ctx.channel() as u8)
            .await
            .context(WriteRejectedSnafu)
    }

    async fn execute_exemplar_write(
        &self,
        exemplars: ExemplarBatch,
        resolved_table_ids: &HashMap<String, TableId>,
        destination: TableInfoRef,
        is_instant: bool,
        ctx: QueryContextRef,
    ) -> Result<Output> {
        let is_instant = is_instant || destination.is_ttl_instant_table();
        let has_flow = self.table_has_flow(destination.table_id()).await;

        if is_instant {
            exemplars.validate_destination_tags(&destination.name, |tag| {
                destination.meta.schema.contains_column(tag)
            })?;
            if !has_flow {
                exemplars.validate_for_destination(resolved_table_ids, &destination)?;
            }
            let write_cost = self
                .meter_exemplars(&exemplars, resolved_table_ids, &destination, true, &ctx)
                .await?;
            return Ok(Output::new(
                OutputData::AffectedRows(0),
                OutputMeta::new_with_cost(write_cost as _),
            ));
        }

        if !has_flow && let Some(batcher) = self.table_batcher(&destination, &ctx) {
            let estimated_bytes = if batcher.memory_limit_bytes() != 0 {
                estimated_exemplar_record_batch_bytes(&exemplars, &destination)
            } else {
                Some(0)
            };
            let permit = batcher
                .acquire(
                    estimated_bytes.unwrap_or(usize::MAX),
                    ctx.held_memory_bytes(),
                )
                .await?;
            let batch =
                exemplars_to_sparse_record_batch(&exemplars, resolved_table_ids, &destination)?;
            let write_cost = self
                .meter_exemplars(&exemplars, resolved_table_ids, &destination, false, &ctx)
                .await?;

            let mut target_ctx = ctx.fork();
            target_ctx.set_current_catalog(&destination.catalog_name);
            target_ctx.set_current_schema(&destination.schema_name);
            let output = batcher
                .submit(destination, batch, Arc::new(target_ctx), permit)
                .await;
            return collect_batcher_outputs(vec![output], write_cost as _, &ctx).await;
        }

        let permit = self.reserve_conversion_memory_with(
            || estimated_exemplar_record_batch_bytes(&exemplars, &destination),
            &ctx,
        )?;
        let batch = exemplars_to_sparse_record_batch(&exemplars, resolved_table_ids, &destination)?;
        let write_cost = self
            .meter_exemplars(&exemplars, resolved_table_ids, &destination, false, &ctx)
            .await?;

        self.dispatch_sparse_bulk_batch(
            &destination,
            batch,
            &ctx,
            ctx.skip_wal(),
            write_cost as _,
            permit,
        )
        .await
    }

    /// Handles row inserts request and creates a log table on demand.
    pub async fn handle_log_inserts(
        &self,
        requests: RowInsertRequests,
        ctx: QueryContextRef,
        statement_executor: &StatementExecutor,
    ) -> Result<Output> {
        self.handle_row_inserts_with_create_type(
            requests,
            ctx,
            statement_executor,
            AutoCreateTableType::Log,
            false,
            false,
        )
        .await
    }

    pub async fn handle_trace_inserts(
        &self,
        requests: RowInsertRequests,
        ctx: QueryContextRef,
        statement_executor: &StatementExecutor,
    ) -> Result<Output> {
        self.handle_row_inserts_with_create_type(
            requests,
            ctx,
            statement_executor,
            AutoCreateTableType::Trace {
                alter_existing: true,
            },
            false,
            false,
        )
        .await
    }

    /// Handles row inserts request and creates a table with `last_non_null` merge mode on demand.
    pub async fn handle_last_non_null_inserts(
        &self,
        requests: RowInsertRequests,
        ctx: QueryContextRef,
        statement_executor: &StatementExecutor,
        accommodate_existing_schema: bool,
        is_single_value: bool,
    ) -> Result<Output> {
        self.handle_row_inserts_with_create_type(
            requests,
            ctx,
            statement_executor,
            AutoCreateTableType::LastNonNull,
            accommodate_existing_schema,
            is_single_value,
        )
        .await
    }

    /// Handles row inserts request with specified [AutoCreateTableType].
    async fn handle_row_inserts_with_create_type(
        &self,
        mut requests: RowInsertRequests,
        ctx: QueryContextRef,
        statement_executor: &StatementExecutor,
        create_type: AutoCreateTableType,
        accommodate_existing_schema: bool,
        is_single_value: bool,
    ) -> Result<Output> {
        let skip_wal = ctx.skip_wal();
        let batcher = self
            .pending_rows_batcher
            .as_ref()
            .filter(|_| ctx.batching_enabled());

        // remove empty requests
        requests.inserts.retain(|req| {
            req.rows
                .as_ref()
                .map(|r| !r.rows.is_empty())
                .unwrap_or_default()
        });
        validate_column_count_match(&requests)?;

        let CreateAlterTableResult {
            instant_table_ids,
            table_infos,
        } = self
            .create_or_alter_tables_on_demand(
                &mut requests,
                &ctx,
                create_type,
                statement_executor,
                accommodate_existing_schema,
                is_single_value,
                None,
            )
            .await?;

        // Instant tables have no persisted data for dirty-window Flow to read.
        // Metric tables keep their existing dedicated ingestion path.
        // Subscribed Flow sources stay off the batcher so their writes mark windows dirty.
        if let Some(batcher) = batcher
            && instant_table_ids.is_empty()
            && table_infos
                .values()
                .all(|info| info.meta.engine == default_engine())
            && !self.any_table_has_flow(table_infos.keys().copied()).await
        {
            return self
                .submit_pending_rows(requests, table_infos, skip_wal, ctx, batcher)
                .await;
        }

        if table_infos.values().any(|info| info.is_sparse_mito_table()) {
            return self
                .dispatch_direct_sparse_row_inserts(
                    requests,
                    table_infos,
                    instant_table_ids,
                    skip_wal,
                    &ctx,
                )
                .await;
        }

        let name_to_info = table_infos
            .values()
            .map(|info| (info.name.clone(), info.clone()))
            .collect::<HashMap<_, _>>();
        let inserts = RowToRegion::new(
            name_to_info,
            instant_table_ids,
            self.partition_manager.as_ref(),
        )
        .convert(requests, skip_wal)
        .await?;

        self.do_request(inserts, &table_infos, &ctx).await
    }

    async fn submit_pending_rows(
        &self,
        mut requests: RowInsertRequests,
        table_infos: HashMap<TableId, Arc<TableInfo>>,
        skip_wal: bool,
        ctx: QueryContextRef,
        batcher: &Arc<dyn PendingRowsBatcher>,
    ) -> Result<Output> {
        // All entry points, including single-table and SQL writes, skip empty input
        // before evaluating defaults or converting prepared rows.
        requests.inserts.retain(|request| {
            request
                .rows
                .as_ref()
                .is_some_and(|rows| !rows.rows.is_empty())
        });
        let by_name = table_infos
            .values()
            .map(|info| (info.name.as_str(), info))
            .collect::<HashMap<_, _>>();
        let mut estimated_bytes = Some(0usize);
        for request in &mut requests.inserts {
            let table_info =
                by_name
                    .get(request.table_name.as_str())
                    .context(TableNotFoundSnafu {
                        table_name: &request.table_name,
                    })?;
            let Some(rows) = &mut request.rows else {
                continue;
            };
            ImpureDefaultFiller::new((*table_info).clone())?.fill_rows(rows);
            if batcher.memory_limit_bytes() != 0 {
                let item_bytes = if table_info.is_sparse_mito_table() {
                    estimated_sparse_record_batch_bytes(rows, table_info)
                } else {
                    crate::req_convert::insert::estimated_record_batch_bytes(rows, table_info)
                };
                estimated_bytes = estimated_bytes.and_then(|bytes| bytes.checked_add(item_bytes?));
            }
        }
        // Reserve once for the whole request before constructing any Arrow arrays.
        // PB rows and the converted batches coexist, so this is additional memory.
        let permit = if requests.inserts.is_empty() {
            None
        } else {
            Some(
                batcher
                    .acquire(
                        estimated_bytes.unwrap_or(usize::MAX),
                        ctx.held_memory_bytes(),
                    )
                    .await?,
            )
        };
        let mut prepared = Vec::with_capacity(requests.inserts.len());
        for request in &requests.inserts {
            let table_info = by_name[request.table_name.as_str()];
            if let Some(rows) = &request.rows {
                let batch = if table_info.is_sparse_mito_table() {
                    sparse_rows_to_record_batch(rows, table_info)?
                } else {
                    rows_to_record_batch(rows, table_info)?
                };
                prepared.push(((*table_info).clone(), batch));
            }
        }
        // Preserve the existing meter input and original request boundary. These
        // envelopes are only for accounting; routing happens after batching.
        let metered = InstantAndNormalInsertRequests {
            normal_requests: RegionInsertRequests {
                requests: requests
                    .inserts
                    .into_iter()
                    .map(|request| RegionInsertRequest {
                        rows: request.rows,
                        ..Default::default()
                    })
                    .collect(),
            },
            instant_requests: RegionInsertRequests::default(),
            pending_keys: Default::default(),
        };
        let table_info = table_infos.values().next();
        let catalog = table_info.map_or(ctx.current_catalog(), |info| info.catalog_name.as_str());
        let schema =
            table_info.map_or_else(|| ctx.current_schema(), |info| info.schema_name.clone());
        let write_cost = write_meter!(
            catalog,
            &schema,
            metered,
            ctx.write_rows_to_admit(catalog, &schema, count_insert_rows(&metered)?),
            ctx.channel() as u8
        )
        .await
        .context(WriteRejectedSnafu)?;
        prepared.retain(|(_, batch)| batch.num_rows() != 0);
        let results = if let Some(permit) = permit {
            // One original request shares admission across all table submissions.
            let submissions = prepared.into_iter().map(|(info, batch)| {
                // Route to the same target database used for admission above.
                let mut target_ctx = ctx.fork();
                target_ctx.set_current_catalog(&info.catalog_name);
                target_ctx.set_current_schema(&info.schema_name);
                target_ctx.set_skip_wal(skip_wal);
                batcher.submit(info, batch, Arc::new(target_ctx), permit.clone())
            });
            // Observe every table completion even when another table fails.
            future::join_all(submissions).await
        } else {
            Vec::new()
        };
        collect_batcher_outputs(results, write_cost as _, &ctx).await
    }

    /// Handles row inserts request with metric engine.
    ///
    /// Resolves or creates `physical_table` only when a logical target is missing.
    /// Existing targets retain their backing tables and time-index units.
    pub async fn handle_metric_row_inserts(
        &self,
        requests: RowInsertRequests,
        ctx: QueryContextRef,
        statement_executor: &StatementExecutor,
        physical_table: String,
    ) -> Result<Output> {
        let prepared = self
            .prepare_metric_row_inserts(requests, ctx.clone(), statement_executor, physical_table)
            .await?;
        self.handle_prepared_metric_inserts(prepared, ctx).await
    }

    /// Resolves schemas and routes metric rows before dependent exemplar writes start.
    pub async fn prepare_metric_row_inserts(
        &self,
        mut requests: RowInsertRequests,
        ctx: QueryContextRef,
        statement_executor: &StatementExecutor,
        physical_table: String,
    ) -> Result<PreparedMetricInserts> {
        let skip_wal = ctx.skip_wal();

        // remove empty requests
        requests.inserts.retain(|req| {
            req.rows
                .as_ref()
                .map(|r| !r.rows.is_empty())
                .unwrap_or_default()
        });
        validate_column_count_match(&requests)?;

        let targets = self
            .resolve_metric_targets(
                &requests,
                &ctx,
                &physical_table,
                None,
                Some(statement_executor),
            )
            .await?;
        let CreateAlterTableResult {
            instant_table_ids,
            table_infos,
        } = self
            .create_or_alter_tables_on_demand(
                &mut requests,
                &ctx,
                AutoCreateTableType::Logical(physical_table),
                statement_executor,
                true,
                true,
                Some(&targets),
            )
            .await?;
        if narthex_requested(&ctx) {
            // Another writer may have created a destination on a non-Narthex
            // physical table after the preflight check.
            self.ensure_narthex_backing(&ctx, None, table_infos.values().map(|info| info.as_ref()))
                .await?;
        }
        let name_to_info = table_infos
            .values()
            .map(|info| (info.name.clone(), info.clone()))
            .collect::<HashMap<_, _>>();
        let inserts = RowToRegion::new(name_to_info, instant_table_ids, &self.partition_manager)
            .convert(requests, skip_wal)
            .await?;

        Ok(PreparedMetricInserts {
            requests: inserts,
            table_infos,
        })
    }

    /// Dispatches metric rows using the source table definitions captured during preparation.
    pub async fn handle_prepared_metric_inserts(
        &self,
        prepared: PreparedMetricInserts,
        ctx: QueryContextRef,
    ) -> Result<Output> {
        self.do_request(prepared.requests, &prepared.table_infos, &ctx)
            .await
    }

    fn table_batcher(
        &self,
        table_info: &TableInfoRef,
        ctx: &QueryContextRef,
    ) -> Option<&Arc<dyn PendingRowsBatcher>> {
        self.pending_rows_batcher.as_ref().filter(|_| {
            ctx.batching_enabled()
                && !table_info.is_ttl_instant_table()
                && table_info.meta.engine == default_engine()
        })
    }

    async fn submit_table_rows(
        &self,
        rows: Rows,
        table_info: TableInfoRef,
        skip_wal: bool,
        ctx: QueryContextRef,
        batcher: &Arc<dyn PendingRowsBatcher>,
    ) -> Result<Output> {
        let requests = RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: table_info.name.clone(),
                rows: Some(rows),
            }],
        };
        let table_infos = HashMap::from_iter([(table_info.table_id(), table_info)]);
        self.submit_pending_rows(requests, table_infos, skip_wal, ctx, batcher)
            .await
    }

    async fn table_has_flow(&self, table_id: TableId) -> bool {
        match self.table_flownode_set_cache.get(table_id).await {
            Ok(None) => false,
            Ok(Some(flows)) if flows.is_empty() => false,
            _ => true,
        }
    }

    async fn any_table_has_flow(&self, table_ids: impl IntoIterator<Item = TableId>) -> bool {
        stream::iter(table_ids)
            .map(|table_id| self.table_has_flow(table_id))
            .buffer_unordered(MAX_CONCURRENT_FLOW_LOOKUPS)
            .any(future::ready)
            .await
    }

    async fn eligible_table_batcher(
        &self,
        table_info: &TableInfoRef,
        ctx: &QueryContextRef,
    ) -> Option<&Arc<dyn PendingRowsBatcher>> {
        let batcher = self.table_batcher(table_info, ctx)?;
        (!self.table_has_flow(table_info.table_id()).await).then_some(batcher)
    }

    fn reserve_conversion_memory_with(
        &self,
        estimate: impl FnOnce() -> Option<usize>,
        ctx: &QueryContextRef,
    ) -> Result<Option<PendingRowsPermit>> {
        let Some(limiter) = &self.conversion_memory_limiter else {
            return Ok(None);
        };
        if limiter.limit_bytes() == 0 {
            return Ok(None);
        }
        let bytes = estimate().unwrap_or(usize::MAX);
        Ok(Some(limiter.reserve(bytes, ctx.held_memory_bytes())?))
    }

    async fn dispatch_single_sparse_table_rows(
        &self,
        rows: Rows,
        table_info: TableInfoRef,
        skip_wal: bool,
        ctx: &QueryContextRef,
    ) -> Result<Output> {
        let mut instant_table_ids = HashSet::new();
        if table_info.is_ttl_instant_table() {
            instant_table_ids.insert(table_info.table_id());
        }
        let requests = RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: table_info.name.clone(),
                rows: Some(rows),
            }],
        };
        let table_infos = HashMap::from_iter([(table_info.table_id(), table_info)]);
        self.dispatch_direct_sparse_row_inserts(
            requests,
            table_infos,
            instant_table_ids,
            skip_wal,
            ctx,
        )
        .await
    }

    async fn dispatch_direct_sparse_row_inserts(
        &self,
        mut requests: RowInsertRequests,
        table_infos: HashMap<TableId, Arc<TableInfo>>,
        instant_table_ids: HashSet<TableId>,
        skip_wal: bool,
        ctx: &QueryContextRef,
    ) -> Result<Output> {
        requests
            .inserts
            .retain(|req| req.rows.as_ref().is_some_and(|rows| !rows.rows.is_empty()));
        let table_info = table_infos.values().next();
        let catalog = table_info.map_or(ctx.current_catalog(), |info| info.catalog_name.as_str());
        let schema =
            table_info.map_or_else(|| ctx.current_schema(), |info| info.schema_name.clone());

        if requests.inserts.is_empty() {
            let metered = InstantAndNormalInsertRequests::default();
            let write_cost = write_meter!(
                catalog,
                schema.clone(),
                metered,
                ctx.write_rows_to_admit(catalog, &schema, 0),
                ctx.channel() as u8
            )
            .await
            .context(WriteRejectedSnafu)?;
            return Ok(Output::new(
                OutputData::AffectedRows(0),
                OutputMeta::new_with_cost(write_cost as _),
            ));
        }

        let by_name = table_infos
            .values()
            .map(|info| (info.name.clone(), info.clone()))
            .collect::<HashMap<_, _>>();
        let is_instant_table = |info: &TableInfo| {
            instant_table_ids.contains(&info.table_id()) || info.is_ttl_instant_table()
        };
        for request in &mut requests.inserts {
            let info = by_name
                .get(&request.table_name)
                .context(TableNotFoundSnafu {
                    table_name: &request.table_name,
                })?;
            if !is_instant_table(info)
                && let Some(rows) = &mut request.rows
            {
                ImpureDefaultFiller::new(info.clone())?.fill_rows(rows);
            }
        }

        let permit = self.reserve_conversion_memory_with(
            || {
                let mut total = 0usize;
                for request in &requests.inserts {
                    let info = by_name.get(&request.table_name)?;
                    if !is_instant_table(info)
                        && info.is_sparse_mito_table()
                        && let Some(rows) = &request.rows
                    {
                        total =
                            total.checked_add(estimated_sparse_record_batch_bytes(rows, info)?)?;
                    }
                }
                Some(total)
            },
            ctx,
        )?;

        let mut sparse_batches = Vec::new();
        let mut sparse_envelopes = Vec::new();
        let mut metered = InstantAndNormalInsertRequests::default();
        for request in requests.inserts {
            let info = &by_name[&request.table_name];
            let Some(rows) = request.rows else {
                continue;
            };
            let is_instant = is_instant_table(info);
            if info.is_sparse_mito_table() {
                if !is_instant {
                    sparse_batches.push((info.clone(), sparse_rows_to_record_batch(&rows, info)?));
                }
                let region_req = RegionInsertRequest {
                    region_id: RegionId::new(info.table_id(), 0).as_u64(),
                    rows: Some(rows),
                    ..Default::default()
                };
                if is_instant {
                    metered.instant_requests.requests.push(region_req);
                } else {
                    sparse_envelopes.push(region_req);
                }
            } else {
                Partitioner::new(&self.partition_manager)
                    .append_inserts(info, rows, skip_wal, &mut metered, is_instant)
                    .await?;
            }
        }

        // The suffix is needed for Metering only. Its rows go to storage as Arrow batches.
        let dense_request_count = metered.normal_requests.requests.len();
        metered.normal_requests.requests.extend(sparse_envelopes);
        let write_cost = write_meter!(
            catalog,
            schema.clone(),
            metered,
            ctx.write_rows_to_admit(catalog, &schema, count_insert_rows(&metered)?),
            ctx.channel() as u8
        )
        .await
        .context(WriteRejectedSnafu)?;

        drop(metered.instant_requests);
        let mut dense_inserts = metered.normal_requests;
        dense_inserts.requests.truncate(dense_request_count);

        // Each group notifies the flows of the entries storage acknowledges in it,
        // so one group's failure cannot suppress another group's markers.
        let mut results = Vec::new();
        for (info, batch) in sparse_batches {
            results.push(
                self.dispatch_sparse_bulk_batch(&info, batch, ctx, skip_wal, 0, permit.clone())
                    .await,
            );
        }
        if !dense_inserts.requests.is_empty() {
            let flow_notification_task = FlowNotificationTask::new(
                &self.table_flownode_set_cache,
                table_infos.clone(),
                dense_inserts
                    .requests
                    .iter()
                    .map(|request| RegionId::from_u64(request.region_id).table_id()),
            )
            .await;
            let notifications = flow_notification_task.row_notifications(&dense_inserts.requests);
            metered.pending_keys.apply(&mut dense_inserts);
            results.push(
                self.dispatch_normal_region_requests(
                    dense_inserts,
                    0,
                    ctx,
                    flow_notification_task,
                    notifications,
                )
                .await,
            );
        }
        collect_batcher_outputs(results, write_cost as usize, ctx).await
    }

    async fn dispatch_sparse_bulk_batch(
        &self,
        table_info: &TableInfoRef,
        batch: RecordBatch,
        ctx: &QueryContextRef,
        skip_wal: bool,
        write_cost: usize,
        permit: Option<PendingRowsPermit>,
    ) -> Result<Output> {
        let partitioner = TablePartitioner::try_new(&self.partition_manager, table_info)
            .await
            .context(crate::error::InvalidPartitionSnafu)?;
        let flow_notification_task = FlowNotificationTask::new(
            &self.table_flownode_set_cache,
            HashMap::from_iter([(table_info.table_id(), table_info.clone())]),
            std::iter::once(table_info.table_id()),
        )
        .await;
        let header = Some(RegionRequestHeader {
            tracing_context: TracingContext::from_current_span().to_w3c(),
            dbname: ctx.get_db_string(),
            ..Default::default()
        });
        // One split feeds both the payloads and their markers. Each marker is looked
        // up by the region of the request it was extracted from, so neither the mask
        // nor the marker order can attach a marker to another region's payload.
        let masks = partitioner.bulk_insert_masks(&batch)?;
        let markers = if flow_notification_task.has_subscribers() {
            masks
                .iter()
                .filter(|(_, mask)| !mask.select_none())
                .map(|(region, mask)| {
                    (
                        RegionId::new(table_info.table_id(), *region),
                        flow_notification_task.bulk_entry(table_info.table_id(), &batch, mask),
                    )
                })
                .collect::<HashMap<_, _>>()
        } else {
            HashMap::new()
        };
        let marker = |region_id: u64| markers.get(&RegionId::from_u64(region_id)).cloned();

        if ctx.confirmed_writes() {
            let num_rows = batch.num_rows();
            let (writes, notifications) = partitioner
                .build_tracked_bulk_insert_requests(
                    batch,
                    masks,
                    vec![0; num_rows],
                    None,
                    skip_wal,
                )?
                .into_iter()
                .map(|(request, owners)| {
                    let notification = marker(request.region_id);
                    (
                        crate::write_dispatcher::TrackedWrite {
                            request: RegionRequest {
                                header: header.clone(),
                                body: Some(api::v1::region::region_request::Body::BulkInsert(
                                    request,
                                )),
                            },
                            owners,
                        },
                        notification,
                    )
                })
                .unzip();
            return self
                .execute_tracked_writes(
                    writes,
                    ctx,
                    write_cost,
                    permit,
                    flow_notification_task,
                    notifications,
                )
                .await;
        }

        let requests = partitioner
            .build_bulk_insert_requests(batch, masks, None, skip_wal)?
            .into_iter()
            .map(|request| {
                let notification = marker(request.region_id);
                (
                    RegionRequest {
                        header: header.clone(),
                        body: Some(api::v1::region::region_request::Body::BulkInsert(request)),
                    },
                    notification.into_iter().map(Some).collect(),
                )
            })
            .collect();
        self.execute_untracked_writes(requests, ctx, write_cost, permit, flow_notification_task)
            .await
    }

    pub async fn handle_table_insert(
        &self,
        request: TableInsertRequest,
        ctx: QueryContextRef,
    ) -> Result<Output> {
        let catalog = request.catalog_name.as_str();
        let schema = request.schema_name.as_str();
        let table_name = request.table_name.as_str();
        let table = self.get_table(catalog, schema, table_name).await?;
        let table = table.with_context(|| TableNotFoundSnafu {
            table_name: common_catalog::format_full_table_name(catalog, schema, table_name),
        })?;
        let table_info = table.table_info();

        let converter = TableToRegion::new(&table_info, &self.partition_manager);
        let skip_wal = request.skip_wal;
        let rows = converter.prepare(request)?;
        if let Some(batcher) = self.eligible_table_batcher(&table_info, &ctx).await {
            return self
                .submit_table_rows(rows, table_info, skip_wal, ctx, batcher)
                .await;
        }
        if table_info.is_sparse_mito_table() {
            return self
                .dispatch_single_sparse_table_rows(rows, table_info, skip_wal, &ctx)
                .await;
        }
        let inserts = converter.partition(rows, skip_wal).await?;

        let table_infos = HashMap::from_iter([(table_info.table_id(), table_info.clone())]);

        self.do_request(inserts, &table_infos, &ctx).await
    }

    pub async fn handle_statement_insert(
        &self,
        insert: &Insert,
        ctx: &QueryContextRef,
    ) -> Result<Output> {
        let converter =
            StatementToRegion::new(self.catalog_manager.as_ref(), &self.partition_manager, ctx);
        let (rows, table_info) = converter.prepare(insert, ctx).await?;
        if let Some(batcher) = self.eligible_table_batcher(&table_info, ctx).await {
            return self
                .submit_table_rows(rows, table_info, ctx.skip_wal(), ctx.clone(), batcher)
                .await;
        }
        if table_info.is_sparse_mito_table() {
            return self
                .dispatch_single_sparse_table_rows(rows, table_info, ctx.skip_wal(), ctx)
                .await;
        }
        let inserts = converter.partition(rows, table_info.clone(), ctx).await?;

        let table_infos = HashMap::from_iter([(table_info.table_id(), table_info.clone())]);

        self.do_request(inserts, &table_infos, ctx).await
    }
}

/// Admits a finite request before it is split into internal writes.
/// The returned context preserves accounting while preventing a second row debit.
pub async fn admit_write(rows: u64, ctx: &QueryContextRef) -> Result<QueryContextRef> {
    // The zero value is WCU: this record only admits rows. Actual inserts retain
    // their existing WCU accounting, so charging here would count it twice.
    write_meter!(MeterRecord::new(
        ctx.current_catalog().to_string(),
        ctx.current_schema(),
        0,
        ctx.write_rows_to_admit(ctx.current_catalog(), &ctx.current_schema(), rows),
        ctx.channel() as u8,
    ))
    .await
    .context(WriteRejectedSnafu)?;
    Ok(Arc::new(ctx.with_write_admission()))
}

/// Admits all database totals before dispatching any batch of a finite request.
/// Each batch keeps its own protocol options and target database.
/// Admits a finite set of per-request row counts across one shared per-database
/// pass and marks every context to prevent a duplicate downstream row debit.
pub async fn admit_insert_row_counts<'a>(
    batches: impl IntoIterator<Item = (&'a mut QueryContextRef, u64)>,
) -> Result<()> {
    let batches: Vec<(&'a mut QueryContextRef, u64)> = batches.into_iter().collect();
    let mut totals = BTreeMap::<_, (QueryContextRef, u64)>::new();
    for (ctx, rows) in &batches {
        let catalog = ctx.current_catalog();
        let schema = ctx.current_schema();

        if ctx.write_rows_to_admit(catalog, &schema, 1) == 0 {
            continue;
        }
        let (_, total) = totals
            .entry((catalog.to_string(), schema.clone()))
            .or_insert_with(|| ((*ctx).clone(), 0));
        *total = total
            .checked_add(*rows)
            .context(InvalidInsertRequestSnafu {
                reason: "Insert row count exceeds u64::MAX",
            })?;
    }
    for (ctx, rows) in totals.values() {
        admit_write(*rows, ctx).await?;
    }
    for (ctx, _) in batches {
        *ctx = Arc::new(ctx.with_write_admission());
    }
    Ok(())
}

pub async fn admit_row_insert_batches(
    batches: &mut [(QueryContextRef, RowInsertRequests)],
) -> Result<()> {
    let mut counts = Vec::with_capacity(batches.len());
    for (_, requests) in batches.iter() {
        let mut total = 0u64;
        for rows in requests.inserts.iter().filter_map(|r| r.rows.as_ref()) {
            total =
                total
                    .checked_add(rows.rows.len() as u64)
                    .context(InvalidInsertRequestSnafu {
                        reason: "Insert row count exceeds u64::MAX",
                    })?;
        }
        counts.push(total);
    }
    admit_insert_row_counts(
        batches
            .iter_mut()
            .zip(counts)
            .map(|((ctx, _), count)| (ctx, count)),
    )
    .await
}

/// Keep partial progress for confirmed callers. Other callers receive the dispatch
/// error only after previously accepted writes settle.
async fn record_exemplar_failure(
    outputs: &mut Vec<Output>,
    error: crate::error::Error,
    ctx: &QueryContextRef,
) -> Result<()> {
    if ctx.confirmed_writes() && !outputs.is_empty() {
        outputs.push(collect_batcher_outputs(vec![Err(error)], 0, ctx).await?);
        return Ok(());
    }
    for output in outputs.drain(..) {
        output.write_progress().await;
    }
    Err(error)
}

fn merge_exemplar_outputs(outputs: Vec<Output>) -> Option<Output> {
    if outputs.len() <= 1 {
        return outputs.into_iter().next();
    }
    let mut rows = 0;
    let mut sync_rows = 0;
    let mut meta = OutputMeta::default();
    for output in outputs {
        let (count, cost) = output.extract_rows_and_cost();
        rows += count;
        meta.cost += cost;
        if output.meta.write_completions.is_empty() {
            sync_rows += count;
        }
        meta.write_completions.extend(output.meta.write_completions);
    }
    // write_progress counts only completions when any are present.
    if sync_rows > 0 && !meta.write_completions.is_empty() {
        meta.write_completions
            .push(common_query::WriteCompletion::with_progress(
                std::future::ready(common_query::WriteProgress {
                    affected_rows: sync_rows,
                    error: None,
                }),
            ));
    }
    Some(Output::new(OutputData::AffectedRows(rows), meta))
}

struct ResolvedExemplarSource {
    table_id: TableId,
    destination_table: String,
}

/// Exemplars dropped from one write, by reason, waiting for the write to succeed.
struct ExemplarDrops {
    unresolved_source: usize,
    missing_destination_tag: usize,
}

impl ExemplarDrops {
    /// Records the drops once `output`'s write is known to have succeeded: right away when
    /// it carries no write completions, otherwise when its merged completions report no
    /// error. A confirmed write that fails returns `Ok` with the failure in its completions.
    fn record_on_success(self, mut output: Output) -> Output {
        if output.meta.write_completions.is_empty() {
            self.record();
            return output;
        }
        let completions = std::mem::take(&mut output.meta.write_completions);
        output
            .meta
            .write_completions
            .push(common_query::WriteCompletion::with_progress(async move {
                let mut progress = common_query::WriteProgress::default();
                for completion in completions {
                    progress.merge(completion.progress().await);
                }
                if progress.error.is_none() {
                    self.record();
                }
                progress
            }));
        output
    }

    fn record(&self) {
        for (reason, dropped) in [
            ("unresolved_source", self.unresolved_source),
            ("missing_destination_tag", self.missing_destination_tag),
        ] {
            if dropped > 0 {
                crate::metrics::EXEMPLAR_DROPPED_ROW_COUNT
                    .with_label_values(&[reason])
                    .inc_by(dropped as u64);
            }
        }
    }
}

/// Meters an exemplar write that stores no rows.
async fn meter_empty_exemplar_write(ctx: &QueryContextRef) -> Result<Output> {
    let catalog = ctx.current_catalog();
    let schema = ctx.current_schema();
    let metered = InstantAndNormalInsertRequests::default();
    let write_cost = write_meter!(
        catalog,
        schema.clone(),
        metered,
        ctx.write_rows_to_admit(catalog, &schema, 0),
        ctx.channel() as u8
    )
    .await
    .context(WriteRejectedSnafu)?;
    Ok(Output::new(
        OutputData::AffectedRows(0),
        OutputMeta::new_with_cost(write_cost as _),
    ))
}

fn build_exemplar_metered_requests(
    requests: Vec<RegionInsertRequest>,
    is_instant: bool,
) -> InstantAndNormalInsertRequests {
    let wrapped = RegionInsertRequests { requests };
    if is_instant {
        InstantAndNormalInsertRequests {
            normal_requests: RegionInsertRequests::default(),
            instant_requests: wrapped,
            pending_keys: Default::default(),
        }
    } else {
        InstantAndNormalInsertRequests {
            normal_requests: wrapped,
            instant_requests: RegionInsertRequests::default(),
            pending_keys: Default::default(),
        }
    }
}

async fn collect_batcher_outputs(
    results: Vec<Result<Output>>,
    write_cost: usize,
    ctx: &QueryContextRef,
) -> Result<Output> {
    let mut affected_rows = 0;
    let mut meta = OutputMeta::new_with_cost(write_cost);
    let mut first_error = None;
    for result in results {
        match result {
            Ok(output) => {
                affected_rows += output.extract_rows_and_cost().0;
                meta.write_completions.extend(output.meta.write_completions);
            }
            Err(error) if ctx.confirmed_writes() => {
                meta.write_completions
                    .push(common_query::WriteCompletion::with_progress(async move {
                        common_query::WriteProgress::failed(common_error::ext::BoxedError::new(
                            error,
                        ))
                    }));
            }
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    if let Some(error) = first_error {
        for completion in meta.write_completions {
            let _ = completion.wait().await;
        }
        return Err(error);
    }
    Ok(Output::new(OutputData::AffectedRows(affected_rows), meta))
}

fn count_insert_rows(requests: &InstantAndNormalInsertRequests) -> Result<u64> {
    requests
        .normal_requests
        .requests
        .iter()
        .chain(&requests.instant_requests.requests)
        .filter_map(|request| request.rows.as_ref())
        .try_fold(0u64, |total, rows| {
            total
                .checked_add(rows.rows.len() as u64)
                .context(InvalidInsertRequestSnafu {
                    reason: "Insert row count exceeds u64::MAX",
                })
        })
}

impl Inserter {
    async fn do_request(
        &self,
        requests: InstantAndNormalInsertRequests,
        table_infos: &HashMap<TableId, Arc<TableInfo>>,
        ctx: &QueryContextRef,
    ) -> Result<Output> {
        // Fill impure default values in the request
        let requests = fill_reqs_with_impure_default(table_infos, requests)?;

        // All tables in a batch resolve to the same database. Qualified SQL
        // inserts may target a different database than the session's current one.
        let table_info = table_infos.values().next();
        let catalog = table_info.map_or(ctx.current_catalog(), |info| info.catalog_name.as_str());
        let schema =
            table_info.map_or_else(|| ctx.current_schema(), |info| info.schema_name.clone());
        let write_cost = write_meter!(
            catalog,
            schema.clone(),
            requests,
            ctx.write_rows_to_admit(catalog, &schema, count_insert_rows(&requests)?),
            ctx.channel() as u8
        )
        .await
        .context(WriteRejectedSnafu)?;

        let InstantAndNormalInsertRequests {
            mut normal_requests,
            instant_requests: _,
            pending_keys,
        } = requests;

        // Instant rows are discarded instead of stored and are never notified.
        let flow_notification_task = FlowNotificationTask::new(
            &self.table_flownode_set_cache,
            table_infos.clone(),
            normal_requests
                .requests
                .iter()
                .map(|request| RegionId::from_u64(request.region_id).table_id()),
        )
        .await;
        let notifications = flow_notification_task.row_notifications(&normal_requests.requests);
        pending_keys.apply(&mut normal_requests);

        self.dispatch_normal_region_requests(
            normal_requests,
            write_cost as _,
            ctx,
            flow_notification_task,
            notifications,
        )
        .await
    }

    async fn execute_tracked_writes(
        &self,
        writes: Vec<crate::write_dispatcher::TrackedWrite>,
        ctx: &QueryContextRef,
        write_cost: usize,
        permit: Option<PendingRowsPermit>,
        flow_notification_task: FlowNotificationTask,
        notifications: crate::write_dispatcher::EntryNotifications,
    ) -> Result<Output> {
        let dispatcher = self.write_dispatcher.clone();
        let (writes, progress) = dispatcher
            .prepare_tracked_with(writes, 1, notifications)
            .await;
        let cancellation = CancellationToken::new();
        let _guard = cancellation.clone().drop_guard();
        let counter = ctx.write_progress().cloned();
        let node_manager = self.node_manager.clone();
        let notification_pending_timestamps = self.notification_pending_timestamps.clone();
        let progress = common_runtime::spawn_global(async move {
            let _permit = permit;
            let progress = dispatcher
                .execute_tracked(writes, progress, None, Some(&cancellation))
                .await;
            if let Some(counter) = counter {
                counter.add_written(progress.iter().map(|part| part.affected_rows).sum());
            }
            // Dispatch work outlives the caller, so acknowledged entries are
            // notified here instead of after the caller folds the output.
            flow_notification_task
                .notify_acknowledged(node_manager, notification_pending_timestamps);
            progress
        })
        .await
        .context(JoinTaskSnafu)?
        .into_iter()
        .fold(
            common_query::WriteProgress::default(),
            |mut result, part| {
                result.merge(part);
                result
            },
        );
        crate::metrics::DIST_INGEST_ROW_COUNT
            .with_label_values(&[ctx.get_db_string().as_str()])
            .inc_by(progress.affected_rows as u64);
        let mut meta = OutputMeta::new_with_cost(write_cost);
        let rows = progress.affected_rows;
        meta.write_completions
            .push(common_query::WriteCompletion::with_progress(async move {
                progress
            }));
        Ok(Output::new(OutputData::AffectedRows(rows), meta))
    }

    async fn execute_untracked_writes(
        &self,
        requests: Vec<(RegionRequest, crate::write_dispatcher::EntryNotifications)>,
        ctx: &QueryContextRef,
        write_cost: usize,
        permit: Option<PendingRowsPermit>,
        flow_notification_task: FlowNotificationTask,
    ) -> Result<Output> {
        let dispatcher = self.write_dispatcher.clone();
        let writes = dispatcher.prepare_with(requests).await?;
        // Dropping the caller stops retries without abandoning in-flight writes.
        let cancellation = CancellationToken::new();
        let _guard = cancellation.clone().drop_guard();
        let progress = ctx.write_progress().cloned();
        let node_manager = self.node_manager.clone();
        let notification_pending_timestamps = self.notification_pending_timestamps.clone();
        let result = common_runtime::spawn_global(async move {
            let _permit = permit;
            let result = dispatcher
                .execute_with_progress(writes, None, Some(&cancellation), progress)
                .await;
            // A partly failed request still persists the entries it acknowledged.
            flow_notification_task
                .notify_acknowledged(node_manager, notification_pending_timestamps);
            result
        })
        .await
        .context(JoinTaskSnafu)?;
        let affected_rows = result.context(RequestInsertsSnafu)?.affected_rows;
        crate::metrics::DIST_INGEST_ROW_COUNT
            .with_label_values(&[ctx.get_db_string().as_str()])
            .inc_by(affected_rows as u64);
        Ok(Output::new(
            OutputData::AffectedRows(affected_rows),
            OutputMeta::new_with_cost(write_cost),
        ))
    }

    async fn dispatch_normal_region_requests(
        &self,
        normal_requests: RegionInsertRequests,
        write_cost: usize,
        ctx: &QueryContextRef,
        flow_notification_task: FlowNotificationTask,
        notifications: crate::write_dispatcher::EntryNotifications,
    ) -> Result<Output> {
        let request_factory = RegionRequestFactory::new(RegionRequestHeader {
            tracing_context: TracingContext::from_current_span().to_w3c(),
            dbname: ctx.get_db_string(),
            ..Default::default()
        });
        if ctx.confirmed_writes() {
            let writes = normal_requests
                .requests
                .into_iter()
                .map(|request| {
                    let rows = request.rows.as_ref().map_or(0, |rows| rows.rows.len());
                    crate::write_dispatcher::TrackedWrite {
                        request: request_factory.build_insert(RegionInsertRequests {
                            requests: vec![request],
                        }),
                        owners: vec![0; rows],
                    }
                })
                .collect();
            return self
                .execute_tracked_writes(
                    writes,
                    ctx,
                    write_cost,
                    None,
                    flow_notification_task,
                    notifications,
                )
                .await;
        }
        let request = request_factory.build_insert(normal_requests);
        self.execute_untracked_writes(
            vec![(request, notifications)],
            ctx,
            write_cost,
            None,
            flow_notification_task,
        )
        .await
    }

    /// Returns `Some(reason)` if the config or request hint disables automatic
    /// table creation. Exempt private system tables are handled by
    /// [`Self::is_auto_create_exempt_private_table`].
    pub fn auto_create_disabled_reason(
        &self,
        ctx: &QueryContextRef,
    ) -> Result<Option<&'static str>> {
        let auto_create_table_hint = ctx
            .extension(AUTO_CREATE_TABLE_KEY)
            .map(|v| v.parse::<bool>())
            .transpose()
            .map_err(|_| {
                InvalidInsertRequestSnafu {
                    reason: "`auto_create_table` hint must be a boolean",
                }
                .build()
            })?
            .unwrap_or(true);
        Ok(if !self.auto_create_table {
            Some("auto-create table is disabled by frontend config")
        } else if !auto_create_table_hint {
            Some("`auto_create_table` hint is disabled")
        } else {
            None
        })
    }

    /// Returns whether a private system table may infer and reconcile its schema
    /// even when automatic table creation is disabled.
    fn is_auto_create_exempt_private_table(schema: &str, table: &str) -> bool {
        schema == DEFAULT_PRIVATE_SCHEMA_NAME
            && matches!(
                table,
                DEFAULT_EVENTS_TABLE_NAME | SLOW_QUERY_TABLE_NAME | REGION_STATS_HISTORY_TABLE_NAME
            )
    }

    /// Adds missing columns from a bulk stream's schema and returns the refreshed table.
    /// Call once when initializing the stream, before writing its first batch.
    /// Does not infer new nested or dictionary columns.
    pub async fn ensure_bulk_insert_schema(
        &self,
        table: TableRef,
        request_schema: &ArrowSchema,
        ctx: &QueryContextRef,
        statement_executor: &StatementExecutor,
    ) -> Result<TableRef> {
        let table_info = table.table_info();
        if self.auto_create_disabled_reason(ctx)?.is_some()
            && !Self::is_auto_create_exempt_private_table(&table_info.schema_name, &table_info.name)
        {
            return Ok(table);
        }

        let table_schema = table.schema();
        let schema = request_schema
            .fields()
            .iter()
            .filter(|field| table_schema.column_schema_by_name(field.name()).is_none())
            .map(|field| {
                let data_type = field.data_type();
                // Dictionary values can reach the same infallible child-type conversion
                // as nested types, even when Arrow's is_nested() returns false.
                ensure!(
                    !data_type.is_nested() && !matches!(data_type, ArrowDataType::Dictionary(..)),
                    crate::error::NotSupportedSnafu {
                        feat: format!(
                            "automatically adding bulk insert column '{}' with type {:?}",
                            field.name(),
                            data_type
                        ),
                    }
                );
                let column = datatypes::schema::ColumnSchema::try_from(field.as_ref())
                    .context(crate::error::ConvertSchemaSnafu)?;
                // Arrow fields do not carry primary-key semantics. New columns are
                // fields, unless explicitly marked as a time index.
                let column_def =
                    try_as_column_def(&column, false).context(crate::error::ColumnDataTypeSnafu)?;
                Ok(ColumnSchema {
                    column_name: column_def.name,
                    datatype: column_def.data_type,
                    semantic_type: column_def.semantic_type,
                    datatype_extension: column_def.datatype_extension,
                    options: column_def.options,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let Some(alter_expr) = self.get_alter_table_expr_on_demand(&schema, &table, ctx, true)?
        else {
            return Ok(table);
        };

        statement_executor
            .alter_table_inner(alter_expr, ctx.clone(), TriggerReason::AutoAlter)
            .await?;
        self.get_table(
            &table_info.catalog_name,
            &table_info.schema_name,
            &table_info.name,
        )
        .await?
        .with_context(|| TableNotFoundSnafu {
            table_name: table_info.full_table_name(),
        })
    }

    /// Ensures a trace table has the request-global schema without requiring a
    /// padded data row to drive on-demand creation or alteration. When
    /// `alter_existing` is false, a table created after planning is left for the
    /// caller to re-plan.
    pub async fn ensure_trace_table_on_demand(
        &self,
        table_name: &str,
        request_schema: Vec<ColumnSchema>,
        alter_existing: bool,
        ctx: &QueryContextRef,
        statement_executor: &StatementExecutor,
    ) -> Result<()> {
        let mut requests = RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: table_name.to_string(),
                rows: Some(api::v1::Rows {
                    schema: request_schema,
                    rows: Vec::new(),
                }),
            }],
        };
        self.create_or_alter_tables_on_demand(
            &mut requests,
            ctx,
            AutoCreateTableType::Trace { alter_existing },
            statement_executor,
            false,
            false,
            None,
        )
        .await?;
        Ok(())
    }

    /// Creates or alter tables on demand:
    /// - if table does not exist, create table by inferred CreateExpr from the first request for it,
    ///   then check every request for it against the table that exists after the CREATE, which a
    ///   concurrent writer may have created with other columns
    /// - if table exist, check if schema matches. If any new column found, alter table by inferred `AlterExpr`
    ///
    /// Each altered table gets one `AlterExpr` with the new columns of all its requests.
    ///
    /// Returns a mapping from table name to table id, where table name is the table name involved in the requests.
    /// This mapping is used in the conversion of RowToRegion.
    ///
    /// `accommodate_existing_schema` is used to determine if the existing schema should override the new schema.
    /// It only works for TIME_INDEX and single VALUE columns. This is for the case where the user creates a table with
    /// custom schema, and then inserts data with endpoints that have default schema setting, like prometheus
    /// remote write. This will modify the `RowInsertRequests` in place.
    /// `is_single_value` indicates whether the default schema only contains single value column so we can accommodate it.
    ///
    /// `targets` supplies each selected physical table's time-index
    /// unit for new logical tables. Existing logical targets always use their
    /// own unit, even when this argument is `None` because no new target needs
    /// the selected backing table. Rows for a new table keep their unit until
    /// the CREATE returns, and are then converted once to the unit of the table
    /// that exists.
    #[allow(clippy::too_many_arguments)]
    async fn create_or_alter_tables_on_demand(
        &self,
        requests: &mut RowInsertRequests,
        ctx: &QueryContextRef,
        auto_create_table_type: AutoCreateTableType,
        statement_executor: &StatementExecutor,
        accommodate_existing_schema: bool,
        is_single_value: bool,
        targets: Option<&LogicalCreateTargets>,
    ) -> Result<CreateAlterTableResult> {
        let is_exemplar = matches!(&auto_create_table_type, AutoCreateTableType::Exemplar);
        let _timer = crate::metrics::CREATE_ALTER_ON_DEMAND
            .with_label_values(&[auto_create_table_type.as_str()])
            .start_timer();
        let catalog = ctx.current_catalog();
        let schema = ctx.current_schema();

        let auto_create_disabled_reason = self.auto_create_disabled_reason(ctx)?;
        let mut table_infos = HashMap::new();
        let mut create_tables = vec![];
        let mut queued_creates = HashSet::new();
        let mut alter_tables = vec![];
        let mut need_refresh_table_infos = HashSet::new();
        let mut instant_table_ids = HashSet::new();
        let mut per_table_semantics: Option<Option<PerTableSemanticIndex>> = None;
        // Requests whose tables are created below, by index. They are checked
        // against the table that exists after the CREATE.
        let mut created_table_requests = vec![];

        for (index, req) in requests.inserts.iter_mut().enumerate() {
            // Mixed batches need a per-table decision so an exempt table cannot authorize others.
            let auto_create_allowed = auto_create_disabled_reason.is_none()
                || Self::is_auto_create_exempt_private_table(&schema, &req.table_name);
            let table = match targets.and_then(|targets| targets.observations.get(&req.table_name))
            {
                Some(Some(table)) => Some(table.clone()),
                // Only deferred CREATE IF NOT EXISTS reads back the catalog winner.
                Some(None)
                    if auto_create_allowed && !is_ddl_reserved_table(&schema, &req.table_name) =>
                {
                    None
                }
                _ => self.get_table(catalog, &schema, &req.table_name).await?,
            };
            match table {
                Some(table) => {
                    let table_info = table.table_info();
                    if targets.is_some() {
                        ensure_logical_destination(!table_info.is_physical_table())?;
                    }
                    if matches!(auto_create_table_type, AutoCreateTableType::Exemplar) {
                        validate_exemplar_table(&table_info)?;
                    }
                    if matches!(auto_create_table_type, AutoCreateTableType::Trace { .. }) {
                        validate_trace_table_model(&table_info, ctx)?;
                    }
                    if table_info.is_ttl_instant_table() {
                        instant_table_ids.insert(table_info.table_id());
                    }
                    let rows = req.rows.as_mut().context(InvalidInsertRequestSnafu {
                        reason: "missing insert rows",
                    })?;
                    // Metric path: an existing destination table keeps its
                    // own time index unit (it may be bound to another
                    // physical table than the one selected by this request).
                    if matches!(auto_create_table_type, AutoCreateTableType::Logical(_))
                        && let Some(target_unit) = table_time_index_unit(&table)
                    {
                        convert_rows_time_unit(rows, target_unit)?;
                    }
                    accommodate_existing_table_schema(
                        &mut rows.schema,
                        &table,
                        accommodate_existing_schema,
                        is_single_value,
                    )?;
                    if auto_create_allowed
                        && let Some(alter_expr) = self.get_alter_table_expr_on_demand(
                            &rows.schema,
                            &table,
                            ctx,
                            auto_create_table_type.alter_existing(),
                        )?
                    {
                        merge_alter_table_expr(&mut alter_tables, alter_expr);
                        need_refresh_table_infos.insert((
                            catalog.to_string(),
                            schema.clone(),
                            req.table_name.clone(),
                        ));
                    } else {
                        table_infos.insert(table_info.table_id(), table_info);
                    }
                }
                // A DDL-reserved table's definition never derives from the
                // write request; the system creates it canonically, below the
                // user-DDL guard that rejects the generic create path.
                None if is_ddl_reserved_table(&schema, &req.table_name) => {
                    let table = statement_executor
                        .create_declared_relationships_table(catalog, ctx.clone())
                        .await?;
                    let table_info = table.table_info();
                    if table_info.is_ttl_instant_table() {
                        instant_table_ids.insert(table_info.table_id());
                    }
                    table_infos.insert(table_info.table_id(), table_info);
                }
                None if !auto_create_allowed
                    && let Some(disabled_reason) = auto_create_disabled_reason =>
                {
                    return InvalidInsertRequestSnafu {
                        reason: format!(
                            "Table `{}` does not exist, and {}",
                            req.table_name, disabled_reason,
                        ),
                    }
                    .fail();
                }
                None => {
                    // The first request for a missing table defines its CREATE.
                    if queued_creates.insert(req.table_name.as_str()) {
                        let semantic_index = per_table_semantics
                            .get_or_insert_with(|| parse_per_table_semantic_index(ctx))
                            .as_ref();
                        let schema = &req
                            .rows
                            .as_ref()
                            .context(InvalidInsertRequestSnafu {
                                reason: "missing insert rows",
                            })?
                            .schema;
                        let logical;
                        let (create_type, unit) = if let Some(targets) = targets {
                            let target =
                                targets.target_for(classify_metric_sample_kind(schema)?)?;
                            logical = AutoCreateTableType::Logical(target.physical_table.clone());
                            (&logical, target.time_index_unit)
                        } else {
                            (
                                &auto_create_table_type,
                                is_exemplar.then_some(TimeUnit::Nanosecond),
                            )
                        };
                        let mut create_expr = self.get_create_table_expr_on_demand(
                            &req.table_name,
                            schema,
                            create_type,
                            ctx,
                            semantic_index,
                        )?;
                        // Metric path: a new table uses the selected physical
                        // table's unit. The rows keep their own unit until the
                        // table that exists after the CREATE is known.
                        if let Some(physical_unit) = unit {
                            set_time_index_unit(&mut create_expr, physical_unit);
                        }
                        create_tables.push(create_expr);
                    }
                    created_table_requests.push(index);
                }
            }
        }

        let mut created_tables = HashMap::with_capacity(create_tables.len());
        match auto_create_table_type {
            AutoCreateTableType::Logical(_) => {
                if !create_tables.is_empty() {
                    // Creates logical tables in batch. They are read back from the
                    // catalog, so a table that a concurrent writer created comes
                    // with its actual schema.
                    let mut groups = BTreeMap::<String, Vec<_>>::new();
                    for expr in create_tables {
                        groups
                            .entry(
                                expr.table_options
                                    .get(LOGICAL_TABLE_METADATA_KEY)
                                    .cloned()
                                    .context(crate::error::UnexpectedSnafu {
                                        violated: "missing physical table for logical metric",
                                    })?,
                            )
                            .or_default()
                            .push(expr);
                    }
                    let tables =
                        future::try_join_all(groups.into_values().map(|group| {
                            self.create_logical_tables(group, ctx, statement_executor)
                        }))
                        .await?;
                    for table in tables.into_iter().flatten() {
                        created_tables.insert(table.table_info().name.clone(), table);
                    }
                }
            }
            AutoCreateTableType::Physical
            | AutoCreateTableType::Exemplar
            | AutoCreateTableType::Log
            | AutoCreateTableType::LastNonNull => {
                // Auto-created tables must not be TTL-instant tables.
                for create_table in create_tables {
                    let table = self
                        .create_physical_table(
                            create_table,
                            None,
                            ctx,
                            statement_executor,
                            Some(&auto_create_table_type),
                        )
                        .await?;
                    if is_exemplar {
                        validate_exemplar_table(&table.table_info())?;
                    }
                    created_tables.insert(table.table_info().name.clone(), table);
                }
            }

            AutoCreateTableType::Trace { .. } if auto_create_disabled_reason.is_none() => {
                let trace_table_name = ctx
                    .extension(TRACE_TABLE_NAME_SESSION_KEY)
                    .unwrap_or(TRACE_TABLE_NAME);

                let trace_table_partitions = if let Some(trace_table_partitions) =
                    ctx.extension(TRACE_TABLE_PARTITIONS_HINT_KEY)
                {
                    let p = trace_table_partitions.parse::<u32>().map_err(|_| {
                        InvalidInsertRequestSnafu {
                            reason: format!(
                                "Failed to parse trace_table_partitions: {}",
                                trace_table_partitions
                            ),
                        }
                        .build()
                    })?;
                    Some(p)
                } else {
                    None
                };

                // note that auto create table shouldn't be ttl instant table
                // for it's a very unexpected behavior and should be set by user explicitly
                for mut create_table in create_tables {
                    if create_table.table_name == trace_services_table_name(trace_table_name)
                        || create_table.table_name == trace_operations_table_name(trace_table_name)
                    {
                        // Disable append mode for auxiliary tables (services/operations) since they require upsert behavior.
                        create_table
                            .table_options
                            .insert(APPEND_MODE_KEY.to_string(), "false".to_string());
                        // Remove `ttl` key from table options if it exists
                        create_table.table_options.remove(TTL_KEY);

                        let table = self
                            .create_physical_table(
                                create_table,
                                None,
                                ctx,
                                statement_executor,
                                None,
                            )
                            .await?;
                        created_tables.insert(table.table_info().name.clone(), table);
                    } else {
                        // prebuilt partition rules for uuid data: see the function
                        // for more information
                        let partitions = if matches!(trace_table_partitions, Some(0) | Some(1)) {
                            // disable partitions
                            None
                        } else {
                            let p = partition_rule_for_hexstring(
                                TRACE_ID_COLUMN,
                                trace_table_partitions,
                            )
                            .context(CreatePartitionRulesSnafu)?;
                            Some(p)
                        };

                        // add skip index to
                        // - trace_id: when searching by trace id
                        // - parent_span_id: when searching root span
                        // - span_name: when searching certain types of span
                        let index_columns =
                            [TRACE_ID_COLUMN, PARENT_SPAN_ID_COLUMN, SERVICE_NAME_COLUMN];
                        for index_column in index_columns {
                            if let Some(col) = create_table
                                .column_defs
                                .iter_mut()
                                .find(|c| c.name == index_column)
                            {
                                col.options =
                                    options_from_skipping(&SkippingIndexOptions::default())
                                        .context(ColumnOptionsSnafu)?;
                            } else {
                                warn!(
                                    "Column {} not found when creating index for trace table: {}.",
                                    index_column, create_table.table_name
                                );
                            }
                        }

                        // Span ids and end timestamps rarely repeat within an SST, so a
                        // dictionary costs more than it saves. Small span id pages let
                        // lookups by trace id decode only the pages holding matched rows.
                        let id_compression = CompressionOptions {
                            encoding: Some(ColumnEncoding::Plain),
                            page_size: Some(ReadableSize::kb(64)),
                            ..Default::default()
                        };
                        let compressed_columns = [
                            (SPAN_ID_COLUMN, id_compression),
                            (PARENT_SPAN_ID_COLUMN, id_compression),
                            (
                                TIMESTAMP_END_COLUMN,
                                CompressionOptions {
                                    encoding: Some(ColumnEncoding::DeltaBinaryPacked),
                                    ..Default::default()
                                },
                            ),
                        ];
                        for (name, compression) in compressed_columns {
                            if let Some(col) =
                                create_table.column_defs.iter_mut().find(|c| c.name == name)
                            {
                                let compression = options_from_compression(&compression)
                                    .context(ColumnOptionsSnafu)?;
                                col.options
                                    .get_or_insert_with(Default::default)
                                    .options
                                    .extend(compression.options);
                            }
                        }

                        // use table_options to mark table model version
                        create_table.table_options.insert(
                            TABLE_DATA_MODEL.to_string(),
                            ctx.extension(SEMANTIC_PIPELINE)
                                .unwrap_or(TABLE_DATA_MODEL_TRACE_V1)
                                .to_string(),
                        );
                        let table = self
                            .create_physical_table(
                                create_table,
                                partitions,
                                ctx,
                                statement_executor,
                                Some(&auto_create_table_type),
                            )
                            .await?;
                        created_tables.insert(table.table_info().name.clone(), table);
                    }
                }
            }
            AutoCreateTableType::Trace { .. } => {}
        }

        for index in created_table_requests {
            let req = &mut requests.inserts[index];
            let table = created_tables
                .get(&req.table_name)
                .context(TableNotFoundSnafu {
                    table_name: &req.table_name,
                })?;
            let rows = req.rows.as_mut().context(InvalidInsertRequestSnafu {
                reason: "missing insert rows",
            })?;
            if targets.is_some() {
                ensure_logical_destination(!table.table_info().is_physical_table())?;
            }
            // Metric path: convert the rows once, to the unit of the table that
            // exists after the CREATE.
            if matches!(auto_create_table_type, AutoCreateTableType::Logical(_))
                && let Some(target_unit) = table_time_index_unit(table)
            {
                convert_rows_time_unit(rows, target_unit)?;
            }
            accommodate_existing_table_schema(
                &mut rows.schema,
                table,
                accommodate_existing_schema,
                is_single_value,
            )?;
            if let Some(alter_expr) = self.get_alter_table_expr_on_demand(
                &rows.schema,
                table,
                ctx,
                auto_create_table_type.alter_existing(),
            )? {
                merge_alter_table_expr(&mut alter_tables, alter_expr);
                need_refresh_table_infos.insert((
                    catalog.to_string(),
                    schema.clone(),
                    req.table_name.clone(),
                ));
            }
        }
        for table in created_tables.into_values() {
            let table_info = table.table_info();
            if table_info.is_ttl_instant_table() {
                instant_table_ids.insert(table_info.table_id());
            }
            table_infos.insert(table_info.table_id(), table_info);
        }

        if !alter_tables.is_empty() {
            if matches!(auto_create_table_type, AutoCreateTableType::Logical(_)) {
                // Alter logical tables in batch.
                statement_executor
                    .alter_logical_tables(alter_tables, ctx.clone(), TriggerReason::AutoAlter)
                    .await?;
            } else {
                for alter_expr in alter_tables {
                    statement_executor
                        .alter_table_inner(alter_expr, ctx.clone(), TriggerReason::AutoAlter)
                        .await?;
                }
            }
        }

        // refresh table infos for altered tables
        for (catalog, schema, table_name) in need_refresh_table_infos {
            let table = self
                .get_table(&catalog, &schema, &table_name)
                .await?
                .context(TableNotFoundSnafu {
                    table_name: common_catalog::format_full_table_name(
                        &catalog,
                        &schema,
                        &table_name,
                    ),
                })?;
            let table_info = table.table_info();
            if is_exemplar {
                validate_exemplar_table(&table_info)?;
            }
            table_infos.insert(table_info.table_id(), table.table_info());
        }

        if is_exemplar {
            for info in table_infos.values() {
                if let Some(unit) = info
                    .meta
                    .schema
                    .timestamp_column()
                    .and_then(|column| column.data_type.as_timestamp())
                    .map(|timestamp| timestamp.unit())
                {
                    for request in &mut requests.inserts {
                        if request.table_name == info.name
                            && let Some(rows) = request.rows.as_mut()
                        {
                            convert_rows_time_unit(rows, unit)?;
                        }
                    }
                }
            }
        }

        Ok(CreateAlterTableResult {
            instant_table_ids,
            table_infos,
        })
    }

    /// Returns the physical metric table in the context's schema, creating it
    /// when missing and auto-create is enabled.
    pub async fn create_physical_table_on_demand(
        &self,
        ctx: &QueryContextRef,
        physical_table: String,
        statement_executor: &StatementExecutor,
    ) -> Result<TableRef> {
        let existing = self
            .get_table(
                ctx.current_catalog(),
                &ctx.current_schema(),
                &physical_table,
            )
            .await?;
        let table = match existing {
            Some(table) => table,
            None => {
                let target = resolve_metric_physical_target(
                    &physical_table,
                    None,
                    narthex_requested(ctx),
                    MetricSampleKind::Float,
                )?;
                self.create_metric_physical_table(ctx, &target, None, statement_executor)
                    .await?
            }
        };
        resolve_metric_physical_target(
            &physical_table,
            Some(&table),
            narthex_requested(ctx),
            MetricSampleKind::Float,
        )?;
        Ok(table)
    }

    /// Validates Narthex routing, including [metrics_native_histogram_table_name],
    /// before Prometheus remote write dispatches any batch, short-circuiting non-Narthex
    /// selections and Auto-mode scalar-only writes to an existing float Narthex table.
    pub async fn ensure_narthex_metric_targets(
        &self,
        requests: &RowInsertRequests,
        ctx: &QueryContextRef,
        physical_table: &str,
    ) -> Result<()> {
        let base = if narthex_requested(ctx) {
            None
        } else {
            let Some(table) = self
                .get_table(ctx.current_catalog(), &ctx.current_schema(), physical_table)
                .await?
            else {
                return Ok(());
            };
            let info = table.table_info();
            if info.meta.engine != METRIC_ENGINE_NAME
                || !info.meta.options.is_narthex_physical_table()
            {
                return Ok(());
            }
            let (has_histogram, _) = classify_table_field_kinds(&info);
            if !has_histogram {
                let mut scalar_only = true;
                for req in &requests.inserts {
                    let Some(rows) = req.rows.as_ref().filter(|rows| !rows.rows.is_empty()) else {
                        continue;
                    };
                    ensure_logical_destination(req.table_name != physical_table)?;
                    if classify_metric_sample_kind(&rows.schema)? != MetricSampleKind::Float {
                        scalar_only = false;
                        break;
                    }
                }
                if scalar_only {
                    return Ok(());
                }
            }
            Some(table)
        };
        self.resolve_metric_targets(requests, ctx, physical_table, base, None)
            .await?;
        Ok(())
    }

    /// Resolves physical target tables for logical metric writes, creating missing
    /// physical tables when `executor` is [`Some`] or running as a read-only
    /// protocol preflight when `executor` is [`None`].
    async fn resolve_metric_targets(
        &self,
        requests: &RowInsertRequests,
        ctx: &QueryContextRef,
        name: &str,
        base: Option<TableRef>,
        executor: Option<&StatementExecutor>,
    ) -> Result<LogicalCreateTargets> {
        let catalog = ctx.current_catalog();
        let schema = ctx.current_schema();
        let requested = narthex_requested(ctx);
        let mut observations: HashMap<String, Option<TableRef>> = HashMap::new();
        let mut missing = HashMap::new();
        let mut needs_float = false;
        let mut needs_histogram = false;
        for request in &requests.inserts {
            let Some(rows) = request.rows.as_ref().filter(|rows| !rows.rows.is_empty()) else {
                continue;
            };
            let metric = request.table_name.as_str();
            let table = match observations.get(metric) {
                Some(table) => table,
                None => observations
                    .entry(metric.to_string())
                    .or_insert(self.get_table(catalog, &schema, metric).await?),
            };
            if let Some(table) = table {
                ensure_logical_destination(!table.table_info().is_physical_table())?;
                continue;
            }
            let kind = classify_metric_sample_kind(&rows.schema)?;
            ensure!(
                missing.insert(metric, kind).is_none_or(|old| old == kind),
                InvalidInsertRequestSnafu {
                    reason: format!(
                        "Table `{metric}` cannot mix native histogram and float sample fields"
                    )
                }
            );
            match kind {
                MetricSampleKind::Float => needs_float = true,
                MetricSampleKind::NativeHistogram => needs_histogram = true,
            }
        }
        if requested && executor.is_none() {
            let destinations = observations
                .values()
                .flatten()
                .map(|table| table.table_info())
                .collect::<Vec<_>>();
            self.ensure_narthex_backing(
                ctx,
                missing.is_empty().then_some(name),
                destinations.iter().map(AsRef::as_ref),
            )
            .await?;
        }
        if missing.is_empty() {
            let mut targets = LogicalCreateTargets::default();
            if executor.is_some() {
                targets.observations = observations;
            }
            return Ok(targets);
        }
        let mut base = match base {
            Some(table) => Some(table),
            None => self.get_table(catalog, &schema, name).await?,
        };
        let resolve = |base: Option<&TableRef>, sample| {
            let target = resolve_metric_physical_target(name, base, requested, sample)?;
            ensure_logical_destination(!missing.contains_key(target.physical_table.as_str()))?;
            Ok::<_, crate::error::Error>(target)
        };
        let resolve_all = |base: Option<&TableRef>| -> Result<LogicalCreateTargets> {
            let float = needs_float
                .then(|| resolve(base, MetricSampleKind::Float))
                .transpose()?;
            let histogram = needs_histogram
                .then(|| resolve(base, MetricSampleKind::NativeHistogram))
                .transpose()?;
            if let (Some(float), Some(histogram)) = (&float, &histogram)
                && float.physical_table == histogram.physical_table
                && float.kind != histogram.kind
            {
                return InvalidInsertRequestSnafu {
                    reason: format!("Physical table `{name}` cannot store both float and native histogram samples in Narthex; select a different float physical table"),
                }.fail();
            }
            Ok(LogicalCreateTargets {
                observations: HashMap::new(),
                float,
                histogram,
            })
        };
        let mut targets = resolve_all(base.as_ref())?;
        let mut physical_created = false;
        let lookup_companion = async |target: &PhysicalCreateTarget| -> Result<Option<TableRef>> {
            let table = self
                .get_table(catalog, &schema, &target.physical_table)
                .await?;
            if let Some(table) = &table {
                validate_narthex_histogram_physical_table(&table.table_info())?;
            }
            Ok(table)
        };
        // Check collisions before a mixed batch creates its scalar table.
        let mut existing_companion = if let Some(target) = &targets.histogram
            && target.physical_table != name
        {
            lookup_companion(target).await?
        } else {
            None
        };
        // Re-resolve against the catalog winner. Auto may have lost to a Narthex writer.
        if base.is_none()
            && let Some(selected) = targets.float.as_ref().or(targets.histogram.as_ref())
            && selected.physical_table == name
            && let Some(executor) = executor
        {
            base = Some(
                self.create_metric_physical_table(ctx, selected, None, executor)
                    .await?,
            );
            physical_created = true;
            let resolved = resolve_all(base.as_ref())?;
            if !requested
                && let Some(target) = &resolved.histogram
                && target.physical_table != name
            {
                existing_companion = lookup_companion(target).await?;
            }
            targets = resolved;
        }
        if let Some(target) = &mut targets.histogram
            && target.physical_table != name
        {
            let table = match existing_companion {
                Some(table) => table,
                None => {
                    let Some(executor) = executor else {
                        return Ok(targets);
                    };
                    let created = self
                        .create_metric_physical_table(
                            ctx,
                            target,
                            base.as_ref().map(|t| t.table_info()),
                            executor,
                        )
                        .await?;
                    physical_created = true;
                    validate_narthex_histogram_physical_table(&created.table_info())?;
                    created
                }
            };
            target.time_index_unit = table_time_index_unit(&table);
            if base.is_none()
                && executor.is_some()
                && let Some(winner) = self.get_table(catalog, &schema, name).await?
            {
                ensure_narthex_physical_table(&winner.table_info())?;
            }
        }
        // Physical DDL can invalidate even previously existing destinations.
        if executor.is_some() && !physical_created {
            targets.observations = observations;
        }
        Ok(targets)
    }

    async fn ensure_narthex_backing<'a>(
        &self,
        ctx: &QueryContextRef,
        selected_physical_table: Option<&str>,
        destinations: impl IntoIterator<Item = &'a TableInfo>,
    ) -> Result<()> {
        let mut physical_tables = HashSet::new();
        if let Some(physical_table) = selected_physical_table {
            physical_tables.insert(physical_table.to_string());
        }
        for info in destinations {
            let physical = info
                .meta
                .options
                .extra_options
                .get(LOGICAL_TABLE_METADATA_KEY)
                .with_context(|| InvalidInsertRequestSnafu {
                    reason: format!(
                        "Table `{}` is not a metric logical table; \
                         write experimental_narthex requests to a new database",
                        info.name
                    ),
                })?;
            physical_tables.insert(physical.clone());
        }
        let catalog = ctx.current_catalog();
        let schema = ctx.current_schema();
        for physical in physical_tables {
            if let Some(table) = self.get_table(catalog, &schema, &physical).await? {
                ensure_narthex_physical_table(&table.table_info())?;
            }
        }
        Ok(())
    }

    async fn create_metric_physical_table(
        &self,
        ctx: &QueryContextRef,
        target: &PhysicalCreateTarget,
        base: Option<TableInfoRef>,
        statement_executor: &StatementExecutor,
    ) -> Result<TableRef> {
        let catalog_name = ctx.current_catalog();
        let schema_name = ctx.current_schema();
        let physical_table = target.physical_table.as_str();
        // Gate here too, otherwise a disabled switch would still leak the physical table.
        if let Some(disabled_reason) = self.auto_create_disabled_reason(ctx)? {
            return InvalidInsertRequestSnafu {
                reason: format!(
                    "Physical table `{physical_table}` does not exist, and {disabled_reason}"
                ),
            }
            .fail();
        }

        let table = TableReference::full(catalog_name, &schema_name, physical_table);
        let unit = self.auto_create_physical_table_timestamp_unit;
        let mut expr = if target.kind == MetricPhysicalSchemaKind::NarthexHistogram {
            build_companion_histogram_create_table_expr(&table, base.as_deref(), unit, ctx)?
        } else {
            let mut expr =
                build_metric_physical_create_table_expr_with_kind(&table, unit, target.kind)?;
            apply_retention_ttl_hint(&mut expr.table_options, ctx);
            expr
        };
        statement_executor
            .create_table_with_auto_options(
                &mut expr,
                None,
                ctx.clone(),
                TriggerReason::AutoCreate,
                Some(&AutoCreateTableType::Physical),
            )
            .await?;
        // CREATE IF NOT EXISTS can return local metadata with a concurrent winner's id.
        self.get_table(catalog_name, &schema_name, physical_table)
            .await?
            .context(TableNotFoundSnafu {
                table_name: physical_table,
            })
    }

    async fn get_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<TableRef>> {
        self.catalog_manager
            .table(catalog, schema, table, None)
            .await
            .context(CatalogSnafu)
    }

    fn get_create_table_expr_on_demand(
        &self,
        table_name: &str,
        request_schema: &[ColumnSchema],
        create_type: &AutoCreateTableType,
        ctx: &QueryContextRef,
        semantic_index: Option<&PerTableSemanticIndex>,
    ) -> Result<CreateTableExpr> {
        let schema = ctx.current_schema();
        let mut table_options = std::collections::HashMap::with_capacity(4);
        fill_table_options_for_create(&mut table_options, create_type, ctx);
        if !matches!(create_type, AutoCreateTableType::Exemplar) {
            apply_per_table_semantic_options(
                &mut table_options,
                semantic_index,
                ctx.current_schema().as_str(),
                table_name,
            );
        }

        let engine_name = if let AutoCreateTableType::Logical(_) = create_type {
            // engine should be metric engine when creating logical tables.
            METRIC_ENGINE_NAME
        } else {
            default_engine()
        };

        let table_ref = TableReference::full(ctx.current_catalog(), &schema, table_name);
        let mut create_table_expr =
            build_create_table_expr(&table_ref, request_schema, engine_name)?;

        if matches!(create_type, AutoCreateTableType::Exemplar) {
            // Preserve the stored schema order without shifting every incoming row.
            create_table_expr
                .column_defs
                .sort_by_key(|column| column.name != DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
            create_table_expr
                .primary_keys
                .sort_by_key(|name| name != DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
            for column in &mut create_table_expr.column_defs {
                if [
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                    DATA_SCHEMA_TSID_COLUMN_NAME,
                ]
                .contains(&column.name.as_str())
                {
                    column.is_nullable = false;
                }
            }
        }

        // extension set by the Splunk HEC handler for identity path
        if ctx.extension(SPLUNK_PK_METADATA_ORDER_KEY).is_some() {
            reorder_splunk_primary_keys(&mut create_table_expr.primary_keys);
        }

        debug!("Ensuring table `{table_ref}` exists for insert");
        create_table_expr.table_options.extend(table_options);
        Ok(create_table_expr)
    }

    /// Returns an alter table expression for columns in `request_schema` that
    /// are missing from `table`. Call [`accommodate_existing_table_schema`]
    /// first when the caller needs existing-table sample-kind validation or
    /// column renaming.
    fn get_alter_table_expr_on_demand(
        &self,
        request_schema: &[ColumnSchema],
        table: &TableRef,
        ctx: &QueryContextRef,
        alter_existing: bool,
    ) -> Result<Option<AlterTableExpr>> {
        if !alter_existing {
            return Ok(None);
        }

        let catalog_name = ctx.current_catalog();
        let schema_name = ctx.current_schema();
        let table_name = table.table_info().name.clone();

        // Never auto-alter a system-defined table to fit a write; a request
        // with unknown columns fails instead.
        if is_ddl_reserved_table(&schema_name, &table_name) {
            return Ok(None);
        }

        let column_exprs = ColumnExpr::from_column_schemas(request_schema);
        let Some(add_columns) =
            expr_helper::extract_add_columns_expr(&table.schema(), column_exprs)?
        else {
            return Ok(None);
        };

        Ok(Some(AlterTableExpr {
            catalog_name: catalog_name.to_string(),
            schema_name,
            table_name,
            kind: Some(Kind::AddColumns(add_columns)),
        }))
    }

    /// Creates a table with options.
    ///
    /// Returns the table read back from the catalog: a CREATE that loses to a
    /// concurrent writer returns its own schema with the winner's table ID.
    async fn create_physical_table(
        &self,
        mut create_table_expr: CreateTableExpr,
        partitions: Option<Partitions>,
        ctx: &QueryContextRef,
        statement_executor: &StatementExecutor,
        auto_type: Option<&AutoCreateTableType>,
    ) -> Result<TableRef> {
        let res = statement_executor
            .create_table_with_auto_options(
                &mut create_table_expr,
                partitions,
                ctx.clone(),
                TriggerReason::AutoCreate,
                auto_type,
            )
            .await;

        let table_ref = TableReference::full(
            &create_table_expr.catalog_name,
            &create_table_expr.schema_name,
            &create_table_expr.table_name,
        );

        match res {
            Ok(_) => {
                let table = self
                    .get_table(table_ref.catalog, table_ref.schema, table_ref.table)
                    .await?
                    .with_context(|| TableNotFoundSnafu {
                        table_name: table_ref.to_string(),
                    })?;
                validate_trace_table_model(&table.table_info(), ctx)?;
                Ok(table)
            }
            Err(err) => {
                error!(err; "Failed to create table {}", table_ref);
                Err(err)
            }
        }
    }

    async fn create_logical_tables(
        &self,
        create_table_exprs: Vec<CreateTableExpr>,
        ctx: &QueryContextRef,
        statement_executor: &StatementExecutor,
    ) -> Result<Vec<TableRef>> {
        let res = statement_executor
            .create_logical_tables(&create_table_exprs, ctx.clone(), TriggerReason::AutoCreate)
            .await;

        match res {
            Ok(res) => Ok(res),
            Err(err) => {
                let failed_tables = create_table_exprs
                    .into_iter()
                    .map(|expr| {
                        format!(
                            "{}.{}.{}",
                            expr.catalog_name, expr.schema_name, expr.table_name
                        )
                    })
                    .collect::<Vec<_>>();
                error!(
                    err;
                    "Failed to create logical tables {:?}",
                    failed_tables
                );
                Err(err)
            }
        }
    }

    /// Returns the dispatcher shared with batching execution paths.
    pub fn write_dispatcher(&self) -> &WriteDispatcherRef {
        &self.write_dispatcher
    }

    pub fn node_manager(&self) -> &NodeManagerRef {
        &self.node_manager
    }

    pub fn partition_manager(&self) -> &PartitionRuleManagerRef {
        &self.partition_manager
    }

    pub fn table_flownode_set_cache(&self) -> &TableFlownodeSetCacheRef {
        &self.table_flownode_set_cache
    }
}

/// Validates an existing table's sample-field kind and renames timestamp or
/// single-value columns in `request_schema` to match `table`'s existing schema.
fn accommodate_existing_table_schema(
    request_schema: &mut [ColumnSchema],
    table: &TableRef,
    accommodate_existing_schema: bool,
    is_single_value: bool,
) -> Result<()> {
    let table_info = table.table_info();
    if is_ddl_reserved_table(&table_info.schema_name, &table_info.name) {
        return Ok(());
    }

    let field_col_name = if is_single_value {
        let request_single_field = single_request_field_column(request_schema);
        let request_is_native_histogram =
            request_single_field.is_some_and(is_native_histogram_request_column);
        let table_single_field = single_table_field_column(table);
        let table_is_native_histogram = table_single_field
            .as_ref()
            .is_some_and(|col| is_native_histogram_value_type(&col.data_type));
        ensure!(
            request_is_native_histogram == table_is_native_histogram,
            InvalidInsertRequestSnafu {
                reason: format!(
                    "Table `{}` cannot mix native histogram and float sample fields",
                    table_info.name
                ),
            }
        );
        request_single_field
            .and(table_single_field)
            .map(|col| col.name)
    } else {
        None
    };

    if !accommodate_existing_schema {
        return Ok(());
    }

    let table_schema = table.schema();
    let ts_col_name = table_schema.timestamp_column().map(|c| c.name.as_str());
    for col in request_schema {
        match col.semantic_type {
            // Only protocol-generated sample columns are renamed, so explicit
            // client column names are never redirected to another column.
            x if x == SemanticType::Timestamp as i32 => {
                if let Some(ts_name) = ts_col_name
                    && col.column_name == greptime_timestamp()
                {
                    col.column_name = ts_name.to_string();
                }
            }
            x if x == SemanticType::Field as i32 => {
                if let Some(ref field_name) = field_col_name
                    && (col.column_name == greptime_value()
                        || col.column_name == greptime_native_histogram())
                {
                    col.column_name = field_name.clone();
                }
            }
            _ => {}
        }
    }

    Ok(())
}

/// Merges `alter_expr` into the pending ALTER of the same table, so each table
/// gets one `AddColumns`. An ALTER LOGICAL TABLES procedure reads the metadata
/// of each table once and fails on a second ALTER of the same table.
fn merge_alter_table_expr(alter_tables: &mut Vec<AlterTableExpr>, alter_expr: AlterTableExpr) {
    let pending = alter_tables
        .iter_mut()
        .find(|pending| pending.table_name == alter_expr.table_name)
        .and_then(|pending| pending.kind.as_mut());
    if let Some(Kind::AddColumns(pending)) = pending
        && let Some(Kind::AddColumns(add_columns)) = alter_expr.kind
    {
        for add_column in add_columns.add_columns {
            let name = add_column.column_def.as_ref().map(|def| &def.name);
            if !pending
                .add_columns
                .iter()
                .any(|column| column.column_def.as_ref().map(|def| &def.name) == name)
            {
                pending.add_columns.push(add_column);
            }
        }
    } else {
        alter_tables.push(alter_expr);
    }
}

fn single_request_field_column(request_schema: &[ColumnSchema]) -> Option<&ColumnSchema> {
    let mut fields = request_schema
        .iter()
        .filter(|col| col.semantic_type == SemanticType::Field as i32);
    let first = fields.next()?;
    fields.next().is_none().then_some(first)
}

/// Returns whether `col` carries the native histogram struct schema,
/// short-circuiting non-struct columns before cloning `datatype_extension`.
fn is_native_histogram_request_column(col: &ColumnSchema) -> bool {
    col.datatype == ColumnDataType::Struct as i32
        && api::helper::is_column_type_value_eq(
            col.datatype,
            col.datatype_extension.clone(),
            native_histogram_value_type(),
        )
}

/// Returns the table's time index unit, if any. A metric table without a
/// timestamp column is left alone by the unit alignment: the metric engine
/// rejects it anyway.
fn table_time_index_unit(table: &TableRef) -> Option<TimeUnit> {
    table_info_time_index_unit(&table.table_info())
}

fn table_info_time_index_unit(info: &TableInfo) -> Option<TimeUnit> {
    info.meta
        .schema
        .timestamp_column()
        .and_then(|col| col.data_type.as_timestamp().map(|ts| ts.unit()))
}

fn set_time_index_unit(create_table_expr: &mut CreateTableExpr, unit: TimeUnit) {
    if let Some(column) = create_table_expr
        .column_defs
        .iter_mut()
        .find(|column| column.name == create_table_expr.time_index)
    {
        column.data_type = api::helper::timestamp_datatype(unit) as i32;
        // Timestamp columns never carry a datatype extension.
        column.datatype_extension = None;
    }
}

fn convert_rows_time_unit(rows: &mut Rows, target_unit: TimeUnit) -> Result<()> {
    let Some(ts_index) = rows
        .schema
        .iter()
        .position(|col| col.semantic_type == SemanticType::Timestamp as i32)
    else {
        return Ok(());
    };
    let Some(source_unit) = ColumnDataType::try_from(rows.schema[ts_index].datatype)
        .ok()
        .and_then(api::helper::timestamp_unit)
    else {
        return Ok(());
    };
    if source_unit == target_unit {
        return Ok(());
    }

    rows.schema[ts_index].datatype = api::helper::timestamp_datatype(target_unit) as i32;
    // Timestamp columns never carry a datatype extension.
    rows.schema[ts_index].datatype_extension = None;

    // Note: the schema is rewritten before the rows are converted, so an
    // overflow error mid-batch leaves this request half-converted. That is
    // harmless: the error aborts the whole insert request.
    //
    // `validate_column_count_match` guarantees every row carries exactly one
    // value per schema column, so the time index position is directly in
    // bounds; no per-value search is needed.
    for row in &mut rows.rows {
        debug_assert_eq!(row.values.len(), rows.schema.len());
        let value = &mut row.values[ts_index];
        let Some(value_data) = value.value_data.take() else {
            continue;
        };
        value.value_data =
            convert_timestamp_value_data(value_data, source_unit, target_unit, ts_index)?;
    }
    Ok(())
}

fn convert_timestamp_value_data(
    value_data: ValueData,
    source_unit: TimeUnit,
    target_unit: TimeUnit,
    column_index: usize,
) -> Result<Option<ValueData>> {
    let timestamp = match value_data {
        ValueData::TimestampSecondValue(v) => Timestamp::new_second(v),
        ValueData::TimestampMillisecondValue(v) => Timestamp::new_millisecond(v),
        ValueData::TimestampMicrosecondValue(v) => Timestamp::new_microsecond(v),
        ValueData::TimestampNanosecondValue(v) => Timestamp::new_nanosecond(v),
        // Null or non-timestamp value; nothing to convert.
        other => return Ok(Some(other)),
    };
    let converted = timestamp
        .convert_to(target_unit)
        .with_context(|| InvalidInsertRequestSnafu {
            reason: format!(
                "timestamp column {column_index} value {} in unit {source_unit:?} overflows when converting to unit {target_unit:?}",
                timestamp.value()
            ),
        })?;
    Ok(api::helper::to_grpc_value(datatypes::value::Value::Timestamp(converted)).value_data)
}

fn single_table_field_column(table: &TableRef) -> Option<datatypes::schema::ColumnSchema> {
    let mut fields = table.field_columns();
    let first = fields.next()?;
    fields.next().is_none().then_some(first)
}

fn validate_column_count_match(requests: &RowInsertRequests) -> Result<()> {
    for request in &requests.inserts {
        let rows = request.rows.as_ref().context(InvalidInsertRequestSnafu {
            reason: "missing insert rows",
        })?;
        let column_count = rows.schema.len();
        rows.rows.iter().try_for_each(|r| {
            ensure!(
                r.values.len() == column_count,
                InvalidInsertRequestSnafu {
                    reason: format!(
                        "column count mismatch, columns: {}, values: {}",
                        column_count,
                        r.values.len()
                    )
                }
            );
            Ok(())
        })?;
    }
    Ok(())
}

fn exemplar_source_add_columns(
    info: &TableInfo,
    tags: &[ColumnSchema],
) -> Result<Option<api::v1::AddColumns>> {
    for tag in tags {
        if let Some(index) = info.meta.schema.column_index_by_name(&tag.column_name) {
            let column = &info.meta.schema.column_schemas()[index];
            // Existing source defaults may already be part of the normalized series identity.
            ensure!(
                info.meta.primary_key_indices.contains(&index) && column.data_type.is_string(),
                InvalidInsertRequestSnafu {
                    reason: format!(
                        "exemplar source {} column {} must be a string tag",
                        info.name, tag.column_name
                    ),
                }
            );
        }
    }
    expr_helper::extract_add_columns_expr(&info.meta.schema, ColumnExpr::from_column_schemas(tags))
}

/// Validates the fixed exemplar contract before writing or scanning a shared table.
pub fn validate_exemplar_table(table: &TableInfo) -> Result<()> {
    let meta = &table.meta;
    let options = &meta.options.extra_options;
    if let Some(actual) = meta.options.data_model() {
        ensure!(
            actual == TABLE_DATA_MODEL_METRICS_EXEMPLAR_V1,
            InvalidInsertRequestSnafu {
                reason: format!(
                    "Exemplar table `{}` uses {actual}, expected {TABLE_DATA_MODEL_METRICS_EXEMPLAR_V1}",
                    table.name,
                ),
            }
        );
    }
    ensure!(
        meta.engine == default_engine()
            && options
                .get(APPEND_MODE_KEY)
                .is_some_and(|v| v.eq_ignore_ascii_case("true"))
            && options
                .get(store_api::metric_engine_consts::PRIMARY_KEY_ENCODING)
                .is_some_and(|v| v.eq_ignore_ascii_case("sparse")),
        InvalidInsertRequestSnafu {
            reason: format!(
                "{} requires Mito, append_mode=true and primary_key_encoding=sparse",
                table.name
            )
        }
    );
    let columns = meta.schema.column_schemas();
    let lookup = |name: &str| {
        columns
            .iter()
            .enumerate()
            .find(|(_, c)| c.name == name)
            .with_context(|| InvalidInsertRequestSnafu {
                reason: format!("missing exemplar column {name}"),
            })
    };
    let (_, timestamp) = lookup(greptime_timestamp())?;
    for (position, name, id, data_type) in [
        (
            0,
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            ReservedColumnId::table_id(),
            datatypes::prelude::ConcreteDataType::uint32_datatype(),
        ),
        (
            1,
            DATA_SCHEMA_TSID_COLUMN_NAME,
            ReservedColumnId::tsid(),
            datatypes::prelude::ConcreteDataType::uint64_datatype(),
        ),
    ] {
        let (index, column) = lookup(name)?;
        ensure!(
            meta.primary_key_indices.get(position) == Some(&index)
                && meta.column_ids.get(index) == Some(&id)
                && column.data_type == data_type
                && !column.is_nullable()
                && column.default_constraint().is_none(),
            InvalidInsertRequestSnafu {
                reason: format!("invalid exemplar source identity column {name}"),
            }
        );
    }
    ensure!(
        timestamp.is_time_index() && timestamp.data_type.is_timestamp(),
        InvalidInsertRequestSnafu {
            reason: "invalid exemplar time index"
        }
    );
    let (metric_index, metric) = lookup(EXEMPLAR_METRIC_COLUMN)?;
    ensure!(
        metric.data_type.is_string() && meta.primary_key_indices.contains(&metric_index),
        InvalidInsertRequestSnafu {
            reason: "exemplar metric name must be a string tag"
        }
    );
    let (value_index, value) = lookup(greptime_value())?;
    ensure!(
        value.data_type == datatypes::prelude::ConcreteDataType::float64_datatype()
            && !meta.primary_key_indices.contains(&value_index),
        InvalidInsertRequestSnafu {
            reason: "exemplar value must be a DOUBLE field"
        }
    );
    let (labels_index, labels) = lookup(greptime_exemplar_labels())?;
    ensure!(
        labels.data_type.is_json2() && !meta.primary_key_indices.contains(&labels_index),
        InvalidInsertRequestSnafu {
            reason: format!("{} must be a JSON2 field", greptime_exemplar_labels())
        }
    );
    if let Some(extension) = labels
        .extension_type::<datatypes::extension::json::Json2ExtensionType>()
        .map_err(|error| {
            InvalidInsertRequestSnafu {
                reason: error.to_string(),
            }
            .build()
        })?
    {
        ensure!(
            extension
                .metadata()
                .json_settings()
                .type_hints()
                .iter()
                .all(|hint| hint.path.len() == 1 && hint.data_type.is_string()),
            InvalidInsertRequestSnafu {
                reason: "exemplar JSON2 hints must preserve string labels"
            }
        );
    }
    for (index, column) in columns.iter().enumerate() {
        if [
            greptime_timestamp(),
            greptime_value(),
            EXEMPLAR_METRIC_COLUMN,
            greptime_exemplar_labels(),
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            DATA_SCHEMA_TSID_COLUMN_NAME,
        ]
        .contains(&column.name.as_str())
        {
            continue;
        }
        ensure!(
            meta.primary_key_indices.contains(&index)
                && column.data_type.is_string()
                && column.is_nullable(),
            InvalidInsertRequestSnafu {
                reason: "inherited exemplar labels must be nullable string tags"
            }
        );
        // An absent inherited label must remain absent from the source series identity,
        // and lets sparse keys prepared before an append-only tag ALTER stay valid.
        ensure!(
            matches!(
                column.default_constraint(),
                None | Some(ColumnDefaultConstraint::Value(
                    datatypes::value::Value::Null
                ))
            ),
            InvalidInsertRequestSnafu {
                reason: "inherited exemplar labels must not have non-NULL defaults"
            }
        );
    }
    Ok(())
}

/// Rejects writes from a different built-in trace model before schema mutation.
/// Unstamped, explicitly created tables remain subject to normal schema validation.
pub fn validate_trace_table_model(table_info: &TableInfo, ctx: &QueryContextRef) -> Result<()> {
    let Some(expected @ (TABLE_DATA_MODEL_TRACE_V1 | TABLE_DATA_MODEL_TRACE_V2)) =
        ctx.extension(SEMANTIC_PIPELINE)
    else {
        return Ok(());
    };
    if let Some(actual) = table_info.meta.options.data_model() {
        ensure!(
            actual == expected,
            InvalidInsertRequestSnafu {
                reason: format!(
                    "Trace table `{}` uses {actual}, but the request uses {expected}",
                    table_info.name,
                ),
            }
        );
    }
    Ok(())
}

/// Copies a retention `ttl` hint onto a physical metric table being created.
/// Only `ttl` is copied: other ingest hints must not land on the shared physical
/// table, and `ttl=instant` stays on the logical table, so an instant write is
/// discarded instead of persisted.
/// Once the physical table exists, the hint has no effect.
pub fn apply_retention_ttl_hint(
    table_options: &mut std::collections::HashMap<String, String>,
    ctx: &QueryContextRef,
) {
    if let Some(ttl) = ctx.extension(TTL_KEY).filter(|ttl| is_retention_ttl(ttl)) {
        table_options.insert(TTL_KEY.to_string(), ttl.to_string());
    }
}

/// Fill table options for a new table by create type.
pub fn fill_table_options_for_create(
    table_options: &mut std::collections::HashMap<String, String>,
    create_type: &AutoCreateTableType,
    ctx: &QueryContextRef,
) {
    for key in VALID_TABLE_OPTION_KEYS {
        if let Some(value) = ctx.extension(key) {
            table_options.insert(key.to_string(), value.to_string());
        }
    }

    if !matches!(create_type, AutoCreateTableType::Logical(_)) {
        let mut has_twcs_option = false;
        for key in COMPACTION_OPTION_KEYS {
            if let Some(value) = ctx.extension(key) {
                has_twcs_option |= key.starts_with(COMPACTION_TWCS_PREFIX);
                table_options.insert(key.to_string(), value.to_string());
            }
        }
        if has_twcs_option {
            table_options
                .entry(COMPACTION_TYPE.to_string())
                .or_insert_with(|| COMPACTION_TYPE_TWCS.to_string());
        }
    }

    // Semantic keys use their own vocabulary instead of the fixed option list.
    for (key, value) in ctx.extensions() {
        if is_semantic_option_key(&key) && validate_semantic_option(&key, &value) {
            table_options.insert(key, value);
        }
    }

    match create_type {
        AutoCreateTableType::Logical(physical_table) => {
            table_options.insert(
                LOGICAL_TABLE_METADATA_KEY.to_string(),
                physical_table.clone(),
            );
        }
        AutoCreateTableType::Exemplar => {
            table_options.retain(|key, _| {
                !is_semantic_option_key(key)
                    && key != SEMANTIC_PER_TABLE_INDEX_KEY
                    && key != LOGICAL_TABLE_METADATA_KEY
                    && key != PHYSICAL_TABLE_METADATA_KEY
                    && key != MERGE_MODE_KEY
                    && key != "otlp_metric_compat"
            });
            table_options.insert(APPEND_MODE_KEY.to_string(), "true".to_string());
            table_options.insert(
                store_api::metric_engine_consts::PRIMARY_KEY_ENCODING.to_string(),
                "sparse".to_string(),
            );
            table_options.insert(
                TABLE_DATA_MODEL.to_string(),
                TABLE_DATA_MODEL_METRICS_EXEMPLAR_V1.to_string(),
            );
        }
        AutoCreateTableType::Physical => {
            if let Some(append_mode) = ctx.extension(APPEND_MODE_KEY) {
                table_options.insert(APPEND_MODE_KEY.to_string(), append_mode.to_string());
            }
            if let Some(merge_mode) = ctx.extension(MERGE_MODE_KEY) {
                table_options.insert(MERGE_MODE_KEY.to_string(), merge_mode.to_string());
            }
        }
        // Set append_mode to true for log table.
        // because log tables should keep rows with the same ts and tags.
        AutoCreateTableType::Log => {
            table_options.insert(APPEND_MODE_KEY.to_string(), "true".to_string());
        }
        AutoCreateTableType::LastNonNull => {
            if ctx
                .extension(APPEND_MODE_KEY)
                .is_some_and(|value| value.eq_ignore_ascii_case("true"))
            {
                table_options.insert(APPEND_MODE_KEY.to_string(), "true".to_string());
                table_options.insert(MERGE_MODE_KEY.to_string(), "last_row".to_string());
            } else {
                if let Some(append_mode) = ctx.extension(APPEND_MODE_KEY) {
                    table_options.insert(APPEND_MODE_KEY.to_string(), append_mode.to_string());
                }
                if let Some(merge_mode) = ctx.extension(MERGE_MODE_KEY) {
                    table_options.insert(MERGE_MODE_KEY.to_string(), merge_mode.to_string());
                } else {
                    table_options.insert(MERGE_MODE_KEY.to_string(), "last_non_null".to_string());
                }
            }
        }
        AutoCreateTableType::Trace { .. } => {
            table_options.insert(APPEND_MODE_KEY.to_string(), "true".to_string());
        }
    }
}

/// Aligns implicit auto-create defaults with inherited database options so
/// `create_non_logic_table` cannot produce an invalid `append_mode`/`merge_mode` pair.
pub(crate) fn reconcile_auto_create_schema_options(
    table_options: &mut std::collections::HashMap<String, String>,
    create_type: &AutoCreateTableType,
    ctx: &QueryContextRef,
    schema_options: &common_meta::key::schema_name::SchemaNameValue,
) {
    let schema_append_true = schema_options
        .extra_options
        .get(APPEND_MODE_KEY)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    let schema_merge_non_last_row = schema_options
        .extra_options
        .get(MERGE_MODE_KEY)
        .is_some_and(|value| !value.eq_ignore_ascii_case("last_row"));
    match create_type {
        AutoCreateTableType::LastNonNull => {
            if ctx.extension(MERGE_MODE_KEY).is_none()
                && !ctx
                    .extension(APPEND_MODE_KEY)
                    .is_some_and(|value| value.eq_ignore_ascii_case("true"))
            {
                if schema_options.extra_options.contains_key(MERGE_MODE_KEY) {
                    table_options.remove(MERGE_MODE_KEY);
                } else if !table_options.contains_key(APPEND_MODE_KEY) && schema_append_true {
                    table_options.insert(MERGE_MODE_KEY.to_string(), "last_row".to_string());
                }
            }
        }
        AutoCreateTableType::Exemplar
        | AutoCreateTableType::Log
        | AutoCreateTableType::Trace { .. }
        | AutoCreateTableType::Physical => {}
        AutoCreateTableType::Logical(_) => return,
    }
    if table_options
        .get(APPEND_MODE_KEY)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        && !table_options.contains_key(MERGE_MODE_KEY)
        && schema_merge_non_last_row
    {
        table_options.insert(MERGE_MODE_KEY.to_string(), "last_row".to_string());
    } else if table_options
        .get(MERGE_MODE_KEY)
        .is_some_and(|value| !value.eq_ignore_ascii_case("last_row"))
        && !table_options.contains_key(APPEND_MODE_KEY)
        && schema_append_true
    {
        table_options.insert(APPEND_MODE_KEY.to_string(), "false".to_string());
    }
}

/// Checks the binding required to encode a logical table directly into physical regions.
pub fn is_bulk_logical_table(info: &TableInfo, physical_table: &str) -> bool {
    info.meta.engine == METRIC_ENGINE_NAME
        && !info.is_ttl_instant_table()
        && info
            .meta
            .options
            .extra_options
            .get(LOGICAL_TABLE_METADATA_KEY)
            .map(String::as_str)
            == Some(physical_table)
}

/// The parsed per-table semantic index: `{schema -> {table -> {key -> value}}}`,
/// produced by the OTLP metrics encode path (where one metric can fan out into
/// several tables with distinct keys) and the Prometheus remote write v2 path
/// (where per-series metadata declares type/unit, and a series may override its
/// target schema).
pub type PerTableSemanticIndex = BTreeMap<String, BTreeMap<String, BTreeMap<String, String>>>;

/// Parses the per-table semantic index off the context extension. Call once per
/// create-planning round: a first write creating N tables would otherwise
/// re-parse the whole index N times. `None` when the request carries no index
/// (logs, traces, Prom RW v1) or it fails to parse.
pub fn parse_per_table_semantic_index(ctx: &QueryContextRef) -> Option<PerTableSemanticIndex> {
    let raw = ctx.extension(SEMANTIC_PER_TABLE_INDEX_KEY)?;
    match serde_json::from_str(raw) {
        Ok(index) => Some(index),
        Err(_) => {
            warn!("failed to parse semantic per-table index, skipping per-table options");
            None
        }
    }
}

/// Folds the semantic keys of the table being created into `table_options`.
///
/// Common keys shared by every table in a request travel as plain semantic
/// extensions and are handled by [`fill_table_options_for_create`]; this
/// carries only the per-table tail and is applied after it, so a per-table
/// value (e.g. `declared` quality) wins. Keys are re-checked against the
/// vocabulary defensively.
pub fn apply_per_table_semantic_options(
    table_options: &mut std::collections::HashMap<String, String>,
    index: Option<&PerTableSemanticIndex>,
    schema: &str,
    table_name: &str,
) {
    let Some(entry) = index
        .and_then(|index| index.get(schema))
        .and_then(|tables| tables.get(table_name))
    else {
        return;
    };
    for (key, value) in entry {
        if is_semantic_option_key(key) && validate_semantic_option(key, value) {
            table_options.insert(key.clone(), value.clone());
        }
    }
}

/// Physical metric table schema layout determined by the underlying storage format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricPhysicalSchemaKind {
    /// Parquet physical table carrying both float (`greptime_value`) and native
    /// histogram (`greptime_native_histogram`) sample fields.
    ParquetBoth,
    /// Single-field Narthex physical table carrying float (`greptime_value`) samples.
    NarthexFloat,
    /// Single-field Narthex table for native histograms, either the scalar table's
    /// [metrics_native_histogram_table_name] or an explicitly selected histogram table.
    NarthexHistogram,
}

/// Returns whether a normalized [RowInsertRequest] carries a single native histogram field.
pub fn is_native_histogram_row_insert_request(req: &RowInsertRequest) -> bool {
    req.rows
        .as_ref()
        .and_then(|rows| single_request_field_column(&rows.schema))
        .is_some_and(is_native_histogram_request_column)
}

/// Builds a [CreateTableExpr] for an auto-created physical metric table with
/// the given [TimeUnit] and the float (`greptime_value`) sample field.
/// A Parquet table also gets the native histogram (`greptime_native_histogram`)
/// field; Narthex storage accepts only one value field.
pub fn build_metric_physical_create_table_expr(
    table: &TableReference<'_>,
    unit: TimeUnit,
    narthex: bool,
) -> Result<CreateTableExpr> {
    build_metric_physical_create_table_expr_with_kind(
        table,
        unit,
        if narthex {
            MetricPhysicalSchemaKind::NarthexFloat
        } else {
            MetricPhysicalSchemaKind::ParquetBoth
        },
    )
}

/// Builds a metric physical [CreateTableExpr] with the sample fields supported by `kind`
/// ([MetricPhysicalSchemaKind]).
pub fn build_metric_physical_create_table_expr_with_kind(
    table: &TableReference<'_>,
    unit: TimeUnit,
    kind: MetricPhysicalSchemaKind,
) -> Result<CreateTableExpr> {
    let mut default_schema = vec![ColumnSchema {
        column_name: greptime_timestamp().to_string(),
        datatype: api::helper::timestamp_datatype(unit) as _,
        semantic_type: SemanticType::Timestamp as _,
        datatype_extension: None,
        options: None,
    }];
    if kind != MetricPhysicalSchemaKind::NarthexHistogram {
        default_schema.push(ColumnSchema {
            column_name: greptime_value().to_string(),
            datatype: ColumnDataType::Float64 as _,
            semantic_type: SemanticType::Field as _,
            datatype_extension: None,
            options: None,
        });
    }
    if kind != MetricPhysicalSchemaKind::NarthexFloat {
        default_schema.push(native_histogram_column_schema().map_err(|err| {
            InvalidInsertRequestSnafu {
                reason: err.to_string(),
            }
            .build()
        })?);
    }
    let mut create_table_expr =
        build_create_table_expr(table, &default_schema, METRIC_ENGINE_NAME)?;
    create_table_expr
        .table_options
        .insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), "true".to_string());
    if kind != MetricPhysicalSchemaKind::ParquetBoth {
        create_table_expr
            .table_options
            .insert(SST_FORMAT_KEY.to_string(), NARTHEX_SST_FORMAT.to_string());
    }
    Ok(create_table_expr)
}

/// Sample value family carried by a single-value metric write request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum MetricSampleKind {
    /// Scalar `Float64` sample (`greptime_value`).
    Float,
    /// Prometheus/OTLP native histogram struct sample (`greptime_native_histogram`).
    NativeHistogram,
}

struct PhysicalCreateTarget {
    physical_table: String,
    time_index_unit: Option<TimeUnit>,
    kind: MetricPhysicalSchemaKind,
}

#[derive(Default)]
struct LogicalCreateTargets {
    observations: HashMap<String, Option<TableRef>>,
    float: Option<PhysicalCreateTarget>,
    histogram: Option<PhysicalCreateTarget>,
}

impl LogicalCreateTargets {
    fn target_for(&self, kind: MetricSampleKind) -> Result<&PhysicalCreateTarget> {
        match kind {
            MetricSampleKind::Float => self.float.as_ref(),
            MetricSampleKind::NativeHistogram => self.histogram.as_ref(),
        }
        .context(crate::error::TableUnavailableSnafu {
            reason: "metric destination disappeared during creation; retry the write",
        })
    }
}

/// Resolves the target physical metric table name and [MetricPhysicalSchemaKind] for
/// `sample`. Narthex histograms use [metrics_native_histogram_table_name] unless
/// the selected table already stores histograms. The caller looks up redirected targets.
fn resolve_metric_physical_target(
    name: &str,
    base: Option<&TableRef>,
    requested: bool,
    sample: MetricSampleKind,
) -> Result<PhysicalCreateTarget> {
    ensure!(
        !name.is_empty(),
        crate::error::InvalidTableNameSnafu { table_name: name }
    );
    let mut physical_table = name.to_string();
    let mut kind = MetricPhysicalSchemaKind::ParquetBoth;
    let mut narthex = requested;
    let mut stores_histogram = false;
    if let Some(table) = base {
        let info = table.table_info();
        ensure!(
            info.meta.engine == METRIC_ENGINE_NAME && info.is_physical_table(),
            InvalidInsertRequestSnafu {
                reason: format!("Selected physical table `{name}` is not a physical metric table")
            }
        );
        if requested {
            ensure_narthex_physical_table(&info)?;
        }
        narthex = info.meta.options.is_narthex_physical_table();
        if narthex && let fields @ (true, _) = classify_table_field_kinds(&info) {
            stores_histogram = true;
            ensure!(
                sample == MetricSampleKind::NativeHistogram,
                InvalidInsertRequestSnafu {
                    reason: format!(
                        "Physical table `{name}` stores native histograms and cannot host float logical tables; target a float physical table instead"
                    )
                }
            );
            validate_histogram_fields(&info, fields)?;
        }
    }
    if narthex {
        kind = match sample {
            MetricSampleKind::Float => MetricPhysicalSchemaKind::NarthexFloat,
            MetricSampleKind::NativeHistogram => {
                if !stores_histogram {
                    physical_table = metrics_native_histogram_table_name(name);
                }
                MetricPhysicalSchemaKind::NarthexHistogram
            }
        };
    }
    Ok(PhysicalCreateTarget {
        physical_table,
        kind,
        time_index_unit: base.and_then(table_time_index_unit),
    })
}

fn build_companion_histogram_create_table_expr(
    table: &TableReference<'_>,
    base: Option<&TableInfo>,
    default_unit: TimeUnit,
    ctx: &QueryContextRef,
) -> Result<CreateTableExpr> {
    let unit = base
        .and_then(table_info_time_index_unit)
        .unwrap_or(default_unit);
    let mut expr = build_metric_physical_create_table_expr_with_kind(
        table,
        unit,
        MetricPhysicalSchemaKind::NarthexHistogram,
    )?;
    let opts = &mut expr.table_options;
    if let Some(ttl) = base
        .and_then(|info| info.meta.options.ttl)
        .filter(|ttl| !ttl.is_instant())
    {
        opts.insert(TTL_KEY.into(), ttl.to_string());
    } else {
        apply_retention_ttl_hint(opts, ctx);
    }
    if let Some(info) = base {
        let options = &info.meta.options;
        if options.skip_wal {
            opts.insert(SKIP_WAL_KEY.into(), "true".into());
        }
        for key in COMPACTION_OPTION_KEYS
            .into_iter()
            .chain([APPEND_MODE_KEY, MERGE_MODE_KEY])
        {
            if let Some(value) = options.extra_options.get(key) {
                opts.insert(key.into(), value.clone());
            }
        }
    }
    Ok(expr)
}

fn classify_metric_sample_kind(schema: &[ColumnSchema]) -> Result<MetricSampleKind> {
    let mut fields = schema
        .iter()
        .filter(|col| col.semantic_type == SemanticType::Field as i32);
    if fields.any(is_native_histogram_request_column) {
        ensure!(
            single_request_field_column(schema).is_some(),
            InvalidInsertRequestSnafu {
                reason: "cannot mix native histogram and float sample fields"
            }
        );
        Ok(MetricSampleKind::NativeHistogram)
    } else {
        Ok(MetricSampleKind::Float)
    }
}

fn classify_table_field_kinds(info: &TableInfo) -> (bool, bool) {
    let cols = info.meta.schema.column_schemas();
    let mut is_pk = vec![false; cols.len()];
    for &idx in &info.meta.primary_key_indices {
        if let Some(slot) = is_pk.get_mut(idx) {
            *slot = true;
        }
    }
    let (mut has_histogram, mut has_non_histogram) = (false, false);
    for (idx, col) in cols.iter().enumerate() {
        if is_pk[idx] || col.is_time_index() {
            continue;
        }
        let histogram = is_native_histogram_value_type(&col.data_type);
        has_histogram |= histogram;
        has_non_histogram |= !histogram;
    }
    (has_histogram, has_non_histogram)
}

fn validate_narthex_histogram_physical_table(info: &TableInfo) -> Result<()> {
    validate_histogram_fields(info, classify_table_field_kinds(info))
}

fn validate_histogram_fields(
    info: &TableInfo,
    (has_histogram, has_non_histogram): (bool, bool),
) -> Result<()> {
    let conflict = if info.meta.engine != METRIC_ENGINE_NAME || !info.is_physical_table() {
        "is not a physical metric table"
    } else if !info.meta.options.is_narthex_physical_table() {
        "does not use Narthex storage"
    } else if !has_histogram {
        "has no native histogram field"
    } else if has_non_histogram {
        "contains a non-histogram field"
    } else if info
        .meta
        .schema
        .column_schema_by_name(greptime_native_histogram())
        .is_none_or(|col| !is_native_histogram_value_type(&col.data_type))
    {
        "does not expose `greptime_native_histogram`"
    } else {
        return Ok(());
    };
    InvalidInsertRequestSnafu {
        reason: format!(
            "Physical table `{}` {conflict}; select another table with an explicit physical_table override",
            info.name
        ),
    }
    .fail()
}

fn ensure_logical_destination(valid: bool) -> Result<()> {
    ensure!(
        valid,
        InvalidInsertRequestSnafu {
            reason: "direct writes to a physical metric table are forbidden"
        }
    );
    Ok(())
}

const NARTHEX_SST_FORMAT: &str = "narthex";

fn narthex_requested(ctx: &QueryContextRef) -> bool {
    ctx.extension(EXPERIMENTAL_NARTHEX_EXTENSION_KEY) == Some("true")
}

fn ensure_narthex_physical_table(info: &TableInfo) -> Result<()> {
    ensure!(
        info.meta.engine == METRIC_ENGINE_NAME && info.meta.options.is_narthex_physical_table(),
        InvalidInsertRequestSnafu {
            reason: format!(
                "Physical table `{}` does not use Narthex storage; \
                 write experimental_narthex requests to a new physical table or database",
                info.name
            ),
        }
    );
    Ok(())
}

pub fn build_create_table_expr(
    table: &TableReference,
    request_schema: &[ColumnSchema],
    engine: &str,
) -> Result<CreateTableExpr> {
    expr_helper::create_table_expr_by_column_schemas(table, request_schema, engine, None)
}

/// `QueryContext` extension key the Splunk HEC handler sets (to `"true"`) on its identity
/// path to request metadata-first primary-key ordering at table creation. It is absent for
/// user-supplied pipelines, so their primary-key order is left untouched.
pub const SPLUNK_PK_METADATA_ORDER_KEY: &str = "splunk_pk_metadata_order";

/// Moves Splunk's metadata tags (`host`, `source`, `sourcetype`) to the front of the
/// primary key, keeping the relative order of the remaining tags.
fn reorder_splunk_primary_keys(primary_keys: &mut [String]) {
    const LEAD: [&str; 3] = ["host", "source", "sourcetype"];
    // Stable sort: `LEAD` columns move to the front in `host`/`source`/`sourcetype` order;
    // every other column keeps its existing relative position.
    primary_keys.sort_by_key(|name| {
        LEAD.iter()
            .position(|&lead| lead == name.as_str())
            .unwrap_or(LEAD.len())
    });
}

/// Result of `create_or_alter_tables_on_demand`.
#[cfg_attr(test, derive(Debug))]
struct CreateAlterTableResult {
    /// table ids of ttl=instant tables.
    instant_table_ids: HashSet<TableId>,
    /// Table Info of the created tables.
    table_infos: HashMap<TableId, Arc<TableInfo>>,
}

/// Upper bound of dirty timestamps buffered by detached flow notifications on
/// this frontend.
///
/// Timestamps retained by in-flight marker RPCs count against this bound. A
/// notification that would exceed it is best-effort dropped while the source
/// write continues, because the write has already been acknowledged.
const MAX_PENDING_NOTIFICATION_TIMESTAMPS: usize = 1_000_000;

/// How often at most each notification event is reported.
const NOTIFICATION_LOG_INTERVAL: Duration = Duration::from_secs(10);
const NOTIFICATION_LOG_NEVER_REPORTED: u64 = u64::MAX;

struct NotificationLog {
    last_log_millis: AtomicU64,
    events: AtomicU64,
}

impl NotificationLog {
    const fn new() -> Self {
        Self {
            last_log_millis: AtomicU64::new(NOTIFICATION_LOG_NEVER_REPORTED),
            events: AtomicU64::new(0),
        }
    }

    /// Returns the count since the previous report, including this event, to
    /// the single caller that claims the interval.
    fn claim_report(&self, now_millis: u64) -> Option<u64> {
        self.events.fetch_add(1, Ordering::Relaxed);
        let last = self.last_log_millis.load(Ordering::Relaxed);
        if last != NOTIFICATION_LOG_NEVER_REPORTED
            && now_millis.saturating_sub(last) < NOTIFICATION_LOG_INTERVAL.as_millis() as u64
        {
            return None;
        }
        if self
            .last_log_millis
            .compare_exchange(last, now_millis, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return None;
        }
        Some(self.events.swap(0, Ordering::Relaxed))
    }
}

static NOTIFICATION_DROP_LOG: NotificationLog = NotificationLog::new();
static NOTIFICATION_FAILURE_LOG: NotificationLog = NotificationLog::new();

/// Milliseconds since the first call, so the drop log is rate limited on a
/// monotonic clock instead of the wall clock, which can jump.
fn notification_log_millis() -> u64 {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    START.elapsed().as_millis() as u64
}

// A cold table needs a prefix scan to discover its flow partitions.
const MAX_CONCURRENT_FLOW_LOOKUPS: usize = 8;

/// Collects the markers of the entries storage acknowledged in one write group.
#[derive(Default)]
struct FlowAckSink {
    acknowledged: std::sync::Mutex<Vec<(TableId, Arc<[i64]>)>>,
}

impl FlowAckSink {
    fn record(&self, table_id: TableId, timestamps: Arc<[i64]>) {
        self.acknowledged
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((table_id, timestamps));
    }

    fn take(&self) -> Vec<(TableId, Arc<[i64]>)> {
        std::mem::take(
            &mut *self
                .acknowledged
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        )
    }
}

/// Expected rows and, for a subscribed table, the timestamps of a rebuilt
/// single-entry request's actual payload.
///
/// `table_info` must be the refreshed metadata the rebuilt payload is stored
/// with: the datanode fills omitted columns from its current schema.
fn rebuilt_entry(
    body: &api::v1::region::region_request::Body,
    table_info: &TableInfo,
    table_id: TableId,
    subscribed: bool,
) -> Option<(usize, Option<Vec<i64>>)> {
    match body {
        api::v1::region::region_request::Body::Inserts(inserts) => {
            let rows = inserts.requests.first()?.rows.as_ref()?;
            let expected_rows = rows.rows.len();
            let timestamps = if subscribed {
                match row_timestamps(rows, &table_info.meta.schema) {
                    Ok(timestamps) => Some(timestamps),
                    Err(error) => {
                        report_notification_failure(|| {
                            format!("table {table_id} is not notified: {error}")
                        });
                        None
                    }
                }
            } else {
                None
            };
            Some((expected_rows, timestamps))
        }
        _ => None,
    }
}

/// Markers of one write entry: the rows it carries and, for a subscribed table,
/// its timestamps. Storage must acknowledge exactly those rows before they count.
struct FlowEntryNotification {
    table_id: TableId,
    expected_rows: usize,
    /// `None` when the table has no Flow subscriber: the entry only validates the
    /// acknowledgement group.
    timestamps: Option<Arc<[i64]>>,
    sink: Arc<FlowAckSink>,
    context: Arc<HashMap<TableId, Arc<TableInfo>>>,
}

impl crate::write_dispatcher::EntryNotification for FlowEntryNotification {
    fn expected_rows(&self) -> usize {
        self.expected_rows
    }

    fn acknowledge(&self) {
        if let Some(timestamps) = &self.timestamps {
            self.sink.record(self.table_id, Arc::clone(timestamps));
        }
    }

    fn rebuild(
        &self,
        body: &api::v1::region::region_request::Body,
        table_info: &TableInfo,
    ) -> Option<Arc<dyn crate::write_dispatcher::EntryNotification>> {
        let (expected_rows, timestamps) =
            rebuilt_entry(body, table_info, self.table_id, self.timestamps.is_some())?;
        Some(Arc::new(Self {
            table_id: self.table_id,
            expected_rows,
            timestamps: timestamps.map(Arc::from),
            sink: self.sink.clone(),
            context: self.context.clone(),
        }))
    }

    fn rebuild_bulk(
        &self,
        batch: &RecordBatch,
        masks: &std::collections::HashMap<RegionNumber, partition::partition::RegionMask>,
    ) -> Option<
        std::collections::HashMap<
            RegionNumber,
            Arc<dyn crate::write_dispatcher::EntryNotification>,
        >,
    > {
        let subscribed = self.timestamps.is_some();
        let table_info = self.context.get(&self.table_id)?;
        let time_index = if subscribed {
            table_info.meta.schema.timestamp_column()
        } else {
            None
        };
        Some(
            masks
                .iter()
                .filter(|(_, mask)| !mask.select_none())
                .map(|(region, mask)| {
                    let timestamps = time_index.and_then(|time_index| {
                        batch_row_timestamps(batch, &time_index.name, Some(mask.array()))
                            .ok()
                            .map(Arc::from)
                    });
                    let notification: Arc<dyn crate::write_dispatcher::EntryNotification> =
                        Arc::new(Self {
                            table_id: self.table_id,
                            expected_rows: mask.selected_rows(),
                            timestamps,
                            sink: self.sink.clone(),
                            context: self.context.clone(),
                        });
                    (*region, notification)
                })
                .collect(),
        )
    }
}

/// Dirty-window notification data for one persisted write group.
///
/// Flows are resolved before any timestamp is extracted, so a write to a table
/// without subscribers never pays for extraction, and each write entry keeps its
/// own markers until storage acknowledges exactly it.
struct FlowNotificationTask {
    /// Distinct flownode peers per source table with a subscribed flow.
    flows: HashMap<TableId, Vec<Peer>>,
    sink: Arc<FlowAckSink>,
    context: Arc<HashMap<TableId, Arc<TableInfo>>>,
}

impl FlowNotificationTask {
    async fn new(
        cache: &TableFlownodeSetCacheRef,
        table_infos: HashMap<TableId, Arc<TableInfo>>,
        table_ids: impl Iterator<Item = TableId>,
    ) -> Self {
        let flows = resolve_flow_peers(cache, table_ids).await;
        Self {
            flows,
            sink: Arc::new(FlowAckSink::default()),
            context: Arc::new(table_infos),
        }
    }

    /// Whether `table_id` has at least one Flow subscriber.
    fn is_subscribed(&self, table_id: TableId) -> bool {
        self.flows.contains_key(&table_id)
    }

    /// Whether this write group has any Flow subscriber at all.
    fn has_subscribers(&self) -> bool {
        !self.flows.is_empty()
    }

    /// One marker per row-insert entry, or no markers at all when this group has no
    /// subscriber: the dispatcher then keeps its plain send path instead of opting
    /// the request into per-entry partial results.
    fn row_notifications(
        &self,
        requests: &[RegionInsertRequest],
    ) -> crate::write_dispatcher::EntryNotifications {
        if !self.has_subscribers() {
            return Vec::new();
        }
        requests
            .iter()
            .map(|request| Some(self.row_entry(request)))
            .collect()
    }

    /// Builds the marker of one row-insert entry from the rows that are about to
    /// be persisted.
    fn row_entry(
        &self,
        request: &RegionInsertRequest,
    ) -> Arc<dyn crate::write_dispatcher::EntryNotification> {
        let table_id = RegionId::from_u64(request.region_id).table_id();
        let subscribed = self.is_subscribed(table_id);
        let rows = request.rows.as_ref().filter(|rows| !rows.rows.is_empty());
        let expected_rows = rows.map_or(0, |rows| rows.rows.len());
        let timestamps = rows.and_then(|rows| {
            if !subscribed {
                return None;
            }
            let Some(table_info) = self.context.get(&table_id) else {
                report_notification_failure(|| format!("no table info for table {table_id}"));
                return None;
            };
            match row_timestamps(rows, &table_info.meta.schema) {
                Ok(timestamps) => Some(Arc::from(timestamps)),
                Err(error) => {
                    report_notification_failure(|| {
                        format!("table {table_id} is not notified: {error}")
                    });
                    None
                }
            }
        });
        Arc::new(FlowEntryNotification {
            table_id,
            expected_rows,
            timestamps,
            sink: self.sink.clone(),
            context: self.context.clone(),
        })
    }

    /// Builds the marker of one bulk region from the batch rows it selects.
    fn bulk_entry(
        &self,
        table_id: TableId,
        batch: &RecordBatch,
        mask: &partition::partition::RegionMask,
    ) -> Arc<dyn crate::write_dispatcher::EntryNotification> {
        let subscribed = self.is_subscribed(table_id);
        let timestamps = if subscribed {
            self.context.get(&table_id).and_then(|table_info| {
                table_info
                    .meta
                    .schema
                    .timestamp_column()
                    .and_then(|time_index| {
                        batch_row_timestamps(batch, &time_index.name, Some(mask.array()))
                            .ok()
                            .map(Arc::from)
                    })
            })
        } else {
            None
        };
        Arc::new(FlowEntryNotification {
            table_id,
            expected_rows: mask.selected_rows(),
            timestamps,
            sink: self.sink.clone(),
            context: self.context.clone(),
        })
    }

    /// Timestamps of one table this task would notify, used by tests.
    #[cfg(test)]
    fn subscribed_tables(&self) -> Vec<TableId> {
        let mut tables = self.flows.keys().copied().collect::<Vec<_>>();
        tables.sort_unstable();
        tables
    }

    /// Sends the acknowledged entries' timestamps to the tables' flow peers.
    fn notify_acknowledged(
        self,
        node_manager: NodeManagerRef,
        notification_pending_timestamps: Arc<AtomicU64>,
    ) {
        let mut by_table: HashMap<TableId, Vec<Arc<[i64]>>> = HashMap::new();
        for (table_id, timestamps) in self.sink.take() {
            by_table.entry(table_id).or_default().push(timestamps);
        }
        let mut requests: HashMap<Peer, DirtyWindowRequests> = HashMap::new();
        for (table_id, timestamps) in by_table {
            let Some(peers) = self.flows.get(&table_id) else {
                continue;
            };
            // Acknowledged markers stay shared while they are buffered; each peer
            // materializes its own vector only here, when the RPC is built.
            for peer in peers {
                requests
                    .entry(peer.clone())
                    .or_default()
                    .requests
                    .push(DirtyWindowRequest {
                        table_id,
                        timestamps: timestamps
                            .iter()
                            .flat_map(|timestamps| timestamps.iter().copied())
                            .collect(),
                        time_ranges: Vec::new(),
                    });
            }
        }
        notify_flows(requests, node_manager, notification_pending_timestamps);
    }
}

/// Resolves the distinct flow peers of `table_ids` with bounded concurrency.
///
/// Only tables that have at least one peer are returned; lookup failures are
/// logged and leave their table unnotified.
async fn resolve_flow_peers(
    cache: &TableFlownodeSetCacheRef,
    table_ids: impl Iterator<Item = TableId>,
) -> HashMap<TableId, Vec<Peer>> {
    let table_ids = table_ids.collect::<HashSet<_>>();
    let mut lookups = stream::iter(table_ids)
        .map(|table_id| async move { (table_id, cache.get(table_id).await) })
        .buffer_unordered(MAX_CONCURRENT_FLOW_LOOKUPS);
    let mut flows: HashMap<TableId, Vec<Peer>> = HashMap::new();
    while let Some((table_id, result)) = lookups.next().await {
        let peers = match result {
            Ok(peers) => peers.unwrap_or_default(),
            Err(err) => {
                report_notification_failure(|| {
                    format!("failed to look up the flows of table {table_id}: {err}")
                });
                continue;
            }
        };
        // Several flow partitions of one table may share a flownode.
        let peers = peers
            .values()
            .collect::<HashSet<_>>()
            .into_iter()
            .cloned()
            .collect::<Vec<_>>();
        if !peers.is_empty() {
            flows.insert(table_id, peers);
        }
    }
    flows
}

/// Sends one best-effort notification per peer.
///
/// A notification that would push the shared budget past
/// [`MAX_PENDING_NOTIFICATION_TIMESTAMPS`] is dropped, never rejected: the source rows are
/// already persisted.
fn notify_flows(
    requests: HashMap<Peer, DirtyWindowRequests>,
    node_manager: NodeManagerRef,
    notification_pending_timestamps: Arc<AtomicU64>,
) {
    for (peer, requests) in requests {
        let num_timestamps = dirty_timestamps_len(&requests);
        if num_timestamps == 0 {
            continue;
        }

        // Reserve the cloned per-peer payload before spawning, so the budget
        // covers every timestamp this notification keeps alive.
        let pending = reserve_notification_pending_timestamps(
            &notification_pending_timestamps,
            num_timestamps,
        );
        if pending > MAX_PENDING_NOTIFICATION_TIMESTAMPS as u64 {
            release_notification_pending_timestamps(
                &notification_pending_timestamps,
                num_timestamps,
            );
            crate::metrics::DIST_MIRROR_DROPPED_ROW_COUNT.inc_by(num_timestamps);
            if let Some(events) = NOTIFICATION_DROP_LOG.claim_report(notification_log_millis()) {
                warn!(
                    "Flow dirty-window notification dropped: {} pending timestamps exceeds limit {}, {} drop events since last report",
                    pending, MAX_PENDING_NOTIFICATION_TIMESTAMPS, events
                );
            }
            continue;
        }

        let node_manager = node_manager.clone();
        let notification_pending_timestamps = notification_pending_timestamps.clone();
        common_runtime::spawn_global(async move {
            let result = node_manager
                .flownode(&peer)
                .await
                .handle_mark_window_dirty(requests)
                .await;

            match result {
                Ok(_) => {
                    crate::metrics::DIST_MIRROR_ROW_COUNT.inc_by(num_timestamps);
                }
                Err(err) => {
                    if let Some(events) = claim_notification_failure_report() {
                        error!(
                            err;
                            "Failed to mark flow windows dirty on flownode {} ({}), {} notification failures since last report",
                            peer.id, peer.addr, events
                        );
                    }
                }
            }
            // Release the reservation on both the success and the failure
            // path, otherwise a broken flownode would fill the budget forever.
            release_notification_pending_timestamps(
                &notification_pending_timestamps,
                num_timestamps,
            );
        });
    }
}

/// Claims the failure report interval, returning the events since the last report.
///
/// Callers must claim before formatting, so a suppressed report costs nothing.
fn claim_notification_failure_report() -> Option<u64> {
    NOTIFICATION_FAILURE_LOG.claim_report(notification_log_millis())
}

/// Reports a failed best-effort flow notification at most once per interval.
fn report_notification_failure(message: impl FnOnce() -> String) {
    if let Some(events) = claim_notification_failure_report() {
        error!(
            "Failed to mark flow windows dirty: {} ({events} notification failures since last report)",
            message()
        );
    }
}

/// Timestamps carried by `requests`.
fn dirty_timestamps_len(requests: &DirtyWindowRequests) -> u64 {
    requests
        .requests
        .iter()
        .map(|request| request.timestamps.len() as u64)
        .sum()
}

/// Extracts the time index values of `rows` in the native unit of `schema`'s
/// time index column.
///
/// The rows may omit that column, in which case its constant default applies;
/// impure defaults must have been filled before. An explicit null is invalid
/// rather than defaulted, and fails the whole request this helper is called for.
fn row_timestamps(rows: &Rows, schema: &Schema) -> Result<Vec<i64>> {
    let time_index = schema
        .timestamp_column()
        .context(InvalidInsertRequestSnafu {
            reason: "table has no time index column".to_string(),
        })?;
    let name = &time_index.name;
    // The time index is addressed by name: rows may list their columns in any order.
    let value_index = rows
        .schema
        .iter()
        .position(|column| column.column_name == *name);
    let default_timestamp = if value_index.is_some() {
        None
    } else {
        ensure!(
            !time_index.is_default_impure(),
            InvalidInsertRequestSnafu {
                reason: format!(
                    "time index column {name} has an impure default that was not filled"
                )
            }
        );
        let default_value = time_index.create_default().map_err(|error| {
            InvalidInsertRequestSnafu {
                reason: error.to_string(),
            }
            .build()
        })?;
        let timestamp = default_value
            .and_then(|value| value.as_timestamp())
            .context(InvalidInsertRequestSnafu {
                reason: format!("time index column {name} has no timestamp default"),
            })?;
        Some(timestamp)
    };
    let unit = time_index
        .data_type
        .as_timestamp()
        .map(|timestamp| timestamp.unit());

    let mut timestamps = Vec::with_capacity(rows.rows.len());
    for row in &rows.rows {
        let timestamp = if let Some(index) = value_index {
            let value = row
                .values
                .get(index)
                .with_context(|| InvalidInsertRequestSnafu {
                    reason: format!("row is missing a value for time index column {name}"),
                })?;
            pb_timestamp(value).with_context(|| InvalidInsertRequestSnafu {
                reason: format!("time index column {name} has a null or non-timestamp value"),
            })?
        } else {
            default_timestamp.with_context(|| InvalidInsertRequestSnafu {
                reason: format!("row is missing time index column {name}"),
            })?
        };
        let timestamp = match unit {
            Some(unit) => {
                timestamp
                    .convert_to(unit)
                    .with_context(|| InvalidInsertRequestSnafu {
                        reason: format!(
                            "timestamp {} overflows the unit of time index column {name}",
                            timestamp.value()
                        ),
                    })?
            }
            None => timestamp,
        };
        timestamps.push(timestamp.value());
    }
    Ok(timestamps)
}

/// Reads a protobuf timestamp value.
///
/// Only the timestamp variants are accepted, so a malformed composite column is a
/// preparation error instead of a panic.
fn pb_timestamp(value: &api::v1::Value) -> Option<Timestamp> {
    match value.value_data.as_ref()? {
        ValueData::TimestampSecondValue(value) => Some(Timestamp::new_second(*value)),
        ValueData::TimestampMillisecondValue(value) => Some(Timestamp::new_millisecond(*value)),
        // `Datetime` is the legacy microsecond precision timestamp.
        ValueData::DatetimeValue(value) | ValueData::TimestampMicrosecondValue(value) => {
            Some(Timestamp::new_microsecond(*value))
        }
        ValueData::TimestampNanosecondValue(value) => Some(Timestamp::new_nanosecond(*value)),
        _ => None,
    }
}

/// Extracts the time index values of an Arrow batch, restricted to `mask` when set.
fn batch_row_timestamps(
    batch: &RecordBatch,
    time_index_name: &str,
    mask: Option<&BooleanArray>,
) -> Result<Vec<i64>> {
    let column = batch
        .column_by_name(time_index_name)
        .with_context(|| InvalidInsertRequestSnafu {
            reason: format!("batch has no time index column {time_index_name}"),
        })?
        .clone();
    let column = match mask {
        Some(mask) => arrow::compute::filter(column.as_ref(), mask).map_err(|error| {
            InvalidInsertRequestSnafu {
                reason: error.to_string(),
            }
            .build()
        })?,
        None => column,
    };
    let mut timestamps = Vec::with_capacity(column.len());
    datatypes::timestamp::append_timestamps(&column, &mut timestamps).context(
        InvalidInsertRequestSnafu {
            reason: format!("time index column {time_index_name} is not a timestamp"),
        },
    )?;
    Ok(timestamps)
}

/// Reserves `timestamps` of the pending notification budget and returns the
/// resulting pending count. The caller must [`release_notification_pending_timestamps`]
/// exactly these timestamps once they are no longer buffered, whether it spawns
/// the notification or drops it.
fn reserve_notification_pending_timestamps(
    notification_pending_timestamps: &AtomicU64,
    timestamps: u64,
) -> u64 {
    let pending =
        notification_pending_timestamps.fetch_add(timestamps, Ordering::Relaxed) + timestamps;
    // Keep the gauge in step by applying the same increment, never by setting an
    // absolute value: another task may move the budget in between.
    crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.add(timestamps as i64);
    pending
}

/// Releases `timestamps` of the pending notification budget.
///
/// Every release mirrors the reservation it hands back, so a well-behaved
/// release never subtracts more than is pending; the saturating update only
/// keeps a duplicated release from wrapping the shared budget around.
fn release_notification_pending_timestamps(
    notification_pending_timestamps: &AtomicU64,
    timestamps: u64,
) {
    let prev = notification_pending_timestamps
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |pending| {
            Some(pending.saturating_sub(timestamps))
        })
        .unwrap_or_else(|prev| prev);
    // Subtract from the gauge with the opposite sign of
    // [`reserve_notification_pending_timestamps`]; reading the budget here and `set`-ting it
    // would publish a stale value whenever another task releases concurrently.
    let released = timestamps.min(prev);
    if released > 0 {
        crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.sub(released as i64);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::future::Future;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::task::Poll;

    use api::helper::ColumnDataTypeWrapper;
    use api::region::RegionResponse;
    use api::v1::flow::FlowResponse;
    use api::v1::helper::{field_column_schema, time_index_column_schema};
    use api::v1::{Row, RowInsertRequest, Rows, Value};
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
    use common_error::ext::{ErrorExt, RetryHint};
    use common_error::mock::MockError;
    use common_error::status_code::StatusCode;
    use common_meta::cache::new_table_flownode_set_cache;
    use common_meta::cache_invalidator::DummyCacheInvalidator;
    use common_meta::ddl::test_util::datanode_handler::NaiveDatanodeHandler;
    use common_meta::instruction::{CacheIdent, CreateFlow};
    use common_meta::node_manager::{
        Datanode, DatanodeManager, DatanodeRef, FlownodeManager, FlownodeRef,
    };
    use common_meta::test_util::{MockDatanodeManager, MockFlownodeHandler, MockFlownodeManager};
    use common_query::prelude::greptime_native_histogram;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use moka::future::Cache;
    use session::context::QueryContext;
    use table::TableRef;
    use table::dist_table::DummyDataSource;
    use table::metadata::{TableInfoBuilder, TableMetaBuilder, TableType};
    use tokio::sync::{Semaphore, mpsc};

    use crate::insert::*;
    use crate::test_util::{
        create_partition_rule_manager, new_test_table_info, prepare_mocked_backend,
    };
    use crate::write_dispatcher::{TrackedWrite, WriteRetryOptions};

    async fn cache_test_flow(cache: &TableFlownodeSetCacheRef, flow: CreateFlow) {
        cache.get_many(&flow.source_table_ids).await.unwrap();
        cache
            .invalidate(&[CacheIdent::CreateFlow(flow)])
            .await
            .unwrap();
    }

    fn make_table_ref_with_schema(
        ts_name: &str,
        field_name: &str,
        field_type: ConcreteDataType,
    ) -> TableRef {
        make_custom_table_ref(
            1,
            DEFAULT_SCHEMA_NAME,
            "test_table",
            "mito",
            ts_name,
            TimeUnit::Millisecond,
            &[(field_name, field_type)],
            &[],
        )
    }

    fn make_metric_physical_table_ref_with_time_unit(unit: TimeUnit) -> TableRef {
        make_custom_table_ref(
            1,
            DEFAULT_SCHEMA_NAME,
            "greptime_physical_table",
            "metric",
            greptime_timestamp(),
            unit,
            &[(greptime_value(), ConcreteDataType::float64_datatype())],
            &[],
        )
    }

    fn ms_row_insert_request(timestamp_ms: i64) -> RowInsertRequest {
        ms_row_insert_request_named("my_metric", timestamp_ms)
    }

    fn ms_row_insert_request_named(table: &str, timestamp_ms: i64) -> RowInsertRequest {
        RowInsertRequest {
            table_name: table.to_string(),
            rows: Some(Rows {
                schema: vec![
                    time_index_column_schema(
                        greptime_timestamp(),
                        ColumnDataType::TimestampMillisecond,
                    ),
                    field_column_schema(greptime_value(), ColumnDataType::Float64),
                ],
                rows: vec![Row {
                    values: vec![
                        Value {
                            value_data: Some(ValueData::TimestampMillisecondValue(timestamp_ms)),
                        },
                        Value {
                            value_data: Some(ValueData::F64Value(1.0)),
                        },
                    ],
                }],
            }),
        }
    }

    /// Converts the time index column of each request to `target_unit`.
    fn convert_row_insert_requests_time_unit(
        requests: &mut RowInsertRequests,
        target_unit: TimeUnit,
    ) -> Result<()> {
        for request in &mut requests.inserts {
            let Some(rows) = request.rows.as_mut() else {
                continue;
            };
            convert_rows_time_unit(rows, target_unit)?;
        }
        Ok(())
    }

    #[test]
    fn test_convert_row_insert_requests_time_unit_noop_when_matching() {
        let mut requests = RowInsertRequests {
            inserts: vec![ms_row_insert_request(123)],
        };
        convert_row_insert_requests_time_unit(&mut requests, TimeUnit::Millisecond).unwrap();
        let rows = requests.inserts[0].rows.as_ref().unwrap();
        assert_eq!(
            rows.schema[0].datatype,
            ColumnDataType::TimestampMillisecond as i32
        );
        assert!(matches!(
            rows.rows[0].values[0].value_data,
            Some(ValueData::TimestampMillisecondValue(123))
        ));
    }

    #[test]
    fn test_convert_row_insert_requests_time_unit_widens_losslessly() {
        let mut requests = RowInsertRequests {
            inserts: vec![ms_row_insert_request(123)],
        };
        convert_row_insert_requests_time_unit(&mut requests, TimeUnit::Microsecond).unwrap();
        let rows = requests.inserts[0].rows.as_ref().unwrap();
        assert_eq!(
            rows.schema[0].datatype,
            ColumnDataType::TimestampMicrosecond as i32
        );
        assert!(matches!(
            rows.rows[0].values[0].value_data,
            Some(ValueData::TimestampMicrosecondValue(123_000))
        ));
    }

    #[test]
    fn test_convert_row_insert_requests_time_unit_truncates_on_narrowing() {
        // 123_456_789 ns floors to 123_456 us and 123 ms; negative values
        // floor towards negative infinity, matching `Timestamp::convert_to`.
        let requests = |value_ns: i64| RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: "my_metric".to_string(),
                rows: Some(Rows {
                    schema: vec![
                        time_index_column_schema(
                            greptime_timestamp(),
                            ColumnDataType::TimestampNanosecond,
                        ),
                        field_column_schema(greptime_value(), ColumnDataType::Float64),
                    ],
                    rows: vec![Row {
                        values: vec![
                            Value {
                                value_data: Some(ValueData::TimestampNanosecondValue(value_ns)),
                            },
                            Value {
                                value_data: Some(ValueData::F64Value(1.0)),
                            },
                        ],
                    }],
                }),
            }],
        };

        let mut reqs = requests(123_456_789);
        convert_row_insert_requests_time_unit(&mut reqs, TimeUnit::Microsecond).unwrap();
        let rows = reqs.inserts[0].rows.as_ref().unwrap();
        assert!(matches!(
            rows.rows[0].values[0].value_data,
            Some(ValueData::TimestampMicrosecondValue(123_456))
        ));

        let mut reqs = requests(123_456_789);
        convert_row_insert_requests_time_unit(&mut reqs, TimeUnit::Millisecond).unwrap();
        let rows = reqs.inserts[0].rows.as_ref().unwrap();
        assert!(matches!(
            rows.rows[0].values[0].value_data,
            Some(ValueData::TimestampMillisecondValue(123))
        ));

        let mut reqs = requests(-123_456_789);
        convert_row_insert_requests_time_unit(&mut reqs, TimeUnit::Microsecond).unwrap();
        let rows = reqs.inserts[0].rows.as_ref().unwrap();
        assert!(matches!(
            rows.rows[0].values[0].value_data,
            Some(ValueData::TimestampMicrosecondValue(-123_457))
        ));
    }

    #[test]
    fn test_convert_row_insert_requests_time_unit_overflow() {
        let mut requests = RowInsertRequests {
            inserts: vec![ms_row_insert_request(i64::MAX)],
        };
        let err =
            convert_row_insert_requests_time_unit(&mut requests, TimeUnit::Nanosecond).unwrap_err();
        assert!(err.to_string().contains("overflows"), "{err}");
    }

    #[test]
    fn test_table_time_index_unit() {
        assert_eq!(
            table_time_index_unit(&make_metric_physical_table_ref_with_time_unit(
                TimeUnit::Microsecond
            )),
            Some(TimeUnit::Microsecond)
        );
        assert_eq!(
            table_time_index_unit(&make_metric_physical_table_ref_with_time_unit(
                TimeUnit::Millisecond
            )),
            Some(TimeUnit::Millisecond)
        );
    }

    #[tokio::test]
    async fn test_accommodate_existing_schema_and_reject_kind_changes() {
        let ts_name = "my_ts";
        let field_name = "my_field";
        let table =
            make_table_ref_with_schema(ts_name, field_name, ConcreteDataType::float64_datatype());

        let mut req_schema = vec![
            time_index_column_schema(greptime_timestamp(), ColumnDataType::TimestampMillisecond),
            field_column_schema(greptime_value(), ColumnDataType::Float64),
        ];
        let ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));

        let kv_backend = prepare_mocked_backend().await;
        let inserter = Inserter::new(
            catalog::memory::MemoryCatalogManager::new(),
            create_partition_rule_manager(kv_backend.clone()).await,
            Arc::new(MockDatanodeManager::new(NaiveDatanodeHandler)),
            Arc::new(new_table_flownode_set_cache(
                String::new(),
                Cache::new(100),
                kv_backend.clone(),
            )),
            true,
        );
        // Do not apply an absent-table plan to a table that appeared concurrently.
        assert!(
            inserter
                .get_alter_table_expr_on_demand(&req_schema, &table, &ctx, false)
                .unwrap()
                .is_none()
        );
        accommodate_existing_table_schema(&mut req_schema, &table, true, true).unwrap();
        let alter_expr = inserter
            .get_alter_table_expr_on_demand(&req_schema, &table, &ctx, true)
            .unwrap();
        assert!(alter_expr.is_none());

        assert_eq!(req_schema[0].column_name, ts_name);
        assert_eq!(req_schema[1].column_name, field_name);

        // Explicit client column names are never redirected to another column.
        let mut custom_schema = vec![
            time_index_column_schema("ts_custom", ColumnDataType::TimestampMillisecond),
            field_column_schema("memory_usage", ColumnDataType::Float64),
        ];
        accommodate_existing_table_schema(&mut custom_schema, &table, true, true).unwrap();
        assert_eq!(
            schema_column_names(&custom_schema),
            vec!["ts_custom", "memory_usage"]
        );

        let (datatype, datatype_extension) =
            ColumnDataTypeWrapper::try_from(native_histogram_value_type().clone())
                .unwrap()
                .into_parts();
        let mut histogram_schema = vec![
            time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
            api::v1::ColumnSchema {
                column_name: greptime_native_histogram().to_string(),
                datatype: datatype as i32,
                semantic_type: SemanticType::Field as i32,
                datatype_extension,
                options: None,
            },
        ];
        let error = accommodate_existing_table_schema(&mut histogram_schema, &table, false, true)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cannot mix native histogram and float sample fields")
        );

        let histogram_table = make_table_ref_with_schema(
            "ts",
            greptime_native_histogram(),
            native_histogram_value_type().clone(),
        );
        let mut sample_schema = vec![
            time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
            field_column_schema(greptime_value(), ColumnDataType::Float64),
        ];
        let error =
            accommodate_existing_table_schema(&mut sample_schema, &histogram_table, false, true)
                .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cannot mix native histogram and float sample fields")
        );

        // Multiple incoming fields against a single destination field must not redirect either field.
        let mut multi_field_schema = vec![
            time_index_column_schema(greptime_timestamp(), ColumnDataType::TimestampMillisecond),
            field_column_schema("f1", ColumnDataType::Float64),
            field_column_schema("f2", ColumnDataType::Float64),
        ];
        accommodate_existing_table_schema(&mut multi_field_schema, &table, true, true).unwrap();
        assert_eq!(
            schema_column_names(&multi_field_schema),
            vec![ts_name, "f1", "f2"]
        );
    }

    #[test]
    fn test_native_histogram_detection_survives_prefix_change() {
        // Model a persisted schema from before the prefix changed without mutating global state.
        let stored_field = "legacy_native_histogram";
        let table = make_table_ref_with_schema(
            "custom_timestamp",
            stored_field,
            native_histogram_value_type().clone(),
        );
        let (datatype, datatype_extension) =
            ColumnDataTypeWrapper::try_from(native_histogram_value_type().clone())
                .unwrap()
                .into_parts();
        let incoming_hist_field = greptime_native_histogram();
        assert_ne!(incoming_hist_field, stored_field);

        let mut histogram_schema = vec![
            time_index_column_schema(greptime_timestamp(), ColumnDataType::TimestampMillisecond),
            api::v1::ColumnSchema {
                column_name: incoming_hist_field.to_string(),
                datatype: datatype as i32,
                semantic_type: SemanticType::Field as i32,
                datatype_extension,
                options: None,
            },
        ];
        accommodate_existing_table_schema(&mut histogram_schema, &table, true, true).unwrap();
        assert_eq!(
            schema_column_names(&histogram_schema),
            vec!["custom_timestamp", stored_field]
        );

        let mut float_schema = vec![
            time_index_column_schema("incoming_ts", ColumnDataType::TimestampMillisecond),
            field_column_schema(greptime_value(), ColumnDataType::Float64),
        ];
        let err =
            accommodate_existing_table_schema(&mut float_schema, &table, true, true).unwrap_err();
        assert!(
            err.to_string()
                .contains("cannot mix native histogram and float sample fields"),
            "{err}"
        );
    }

    #[derive(Clone)]
    struct GatedDatanodeHandler {
        started: mpsc::UnboundedSender<u32>,
        completed: mpsc::UnboundedSender<u32>,
        release: Arc<Semaphore>,
    }

    #[async_trait::async_trait]
    impl Datanode for GatedDatanodeHandler {
        async fn handle_request(
            &self,
            request: Arc<api::v1::region::RegionRequest>,
        ) -> common_meta::error::Result<RegionResponse> {
            let Some(api::v1::region::region_request::Body::Inserts(requests)) = &request.body
            else {
                panic!("expected inserts");
            };
            let region = RegionId::from(requests.requests[0].region_id).region_number();
            self.started.send(region).unwrap();
            self.release.acquire().await.unwrap().forget();
            self.completed.send(region).unwrap();
            if region == 2 {
                Err(common_meta::error::Error::retry_later(MockError::new(
                    StatusCode::RegionBusy,
                )))
            } else {
                Ok(RegionResponse::new(1))
            }
        }

        async fn handle_query(
            &self,
            _request: common_query::request::QueryRequest,
        ) -> common_meta::error::Result<common_recordbatch::SendableRecordBatchStream> {
            unreachable!()
        }
    }

    #[async_trait::async_trait]
    impl DatanodeManager for GatedDatanodeHandler {
        async fn datanode(&self, _peer: &Peer) -> DatanodeRef {
            Arc::new(self.clone())
        }
    }

    #[async_trait::async_trait]
    impl FlownodeManager for GatedDatanodeHandler {
        async fn flownode(&self, _peer: &Peer) -> FlownodeRef {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn test_insert_cancellation_drains_inflight_writes() {
        for confirmed in [false, true] {
            for max_retries in [0, 2] {
                let mut inserter = batcher_test_inserter().await;
                let (started, mut starts) = mpsc::unbounded_channel();
                let (completed, mut completions) = mpsc::unbounded_channel();
                let release = Arc::new(Semaphore::new(0));
                let node_manager = Arc::new(GatedDatanodeHandler {
                    started,
                    completed,
                    release: release.clone(),
                });
                inserter.node_manager = node_manager.clone();
                let dispatcher = Arc::new(
                    WriteDispatcher::new(node_manager, inserter.partition_manager.clone())
                        .with_retry(
                            WriteRetryOptions {
                                max_retries,
                                initial_backoff: Duration::ZERO,
                                max_backoff: Duration::ZERO,
                                ..Default::default()
                            },
                            inserter.catalog_manager.clone(),
                            Arc::new(DummyCacheInvalidator),
                        ),
                );
                let inserter = inserter.with_write_dispatcher(dispatcher);
                let table_infos = HashMap::from_iter([(
                    1,
                    Arc::new(new_test_table_info(1, "table_1", [1].into_iter())),
                )]);
                let counter = Arc::new(session::write_progress::WriteProgress::default());
                let mut ctx = QueryContext::arc().fork();
                ctx.set_write_progress(counter.clone());
                let ctx = Arc::new(ctx);
                let ctx = if confirmed {
                    Arc::new(ctx.with_confirmed_writes())
                } else {
                    ctx
                };
                let requests = InstantAndNormalInsertRequests {
                    normal_requests: RegionInsertRequests {
                        requests: [1, 2]
                            .map(|region| RegionInsertRequest {
                                region_id: RegionId::new(1, region).as_u64(),
                                rows: Some(Rows {
                                    schema: vec![],
                                    rows: vec![Row { values: vec![] }],
                                }),
                                ..Default::default()
                            })
                            .to_vec(),
                    },
                    instant_requests: RegionInsertRequests::default(),
                    pending_keys: Default::default(),
                };
                let caller =
                    tokio::spawn(
                        async move { inserter.do_request(requests, &table_infos, &ctx).await },
                    );
                for _ in 0..2 {
                    tokio::time::timeout(Duration::from_secs(5), starts.recv())
                        .await
                        .unwrap()
                        .unwrap();
                }
                caller.abort();
                assert!(caller.await.unwrap_err().is_cancelled());
                release.add_permits(2);
                // Closing the channel proves the detached dispatcher has finished.
                let mut completed = tokio::time::timeout(Duration::from_secs(5), async {
                    let mut regions = Vec::new();
                    while let Some(region) = completions.recv().await {
                        regions.push(region);
                    }
                    regions
                })
                .await
                .unwrap();
                completed.sort_unstable();
                assert_eq!(
                    completed,
                    vec![1, 2],
                    "confirmed={confirmed}, retries={max_retries}"
                );
                assert!(
                    starts.try_recv().is_err(),
                    "cancelled caller started another retry"
                );
                assert_eq!(counter.written(), 1);
            }
        }
    }

    #[tokio::test]
    async fn test_tracked_cancellation_stops_backoff() {
        let inserter = batcher_test_inserter().await;
        let (started, mut starts) = mpsc::unbounded_channel();
        let (completed, mut completions) = mpsc::unbounded_channel();
        let node_manager = Arc::new(GatedDatanodeHandler {
            started,
            completed,
            release: Arc::new(Semaphore::new(2)),
        });
        let dispatcher = WriteDispatcher::new(node_manager, inserter.partition_manager.clone())
            .with_retry(
                WriteRetryOptions {
                    max_retries: 2,
                    initial_backoff: Duration::from_secs(60),
                    max_backoff: Duration::from_secs(60),
                    ..Default::default()
                },
                inserter.catalog_manager.clone(),
                Arc::new(DummyCacheInvalidator),
            );
        let factory = RegionRequestFactory::new(RegionRequestHeader::default());
        let requests = [1, 2]
            .into_iter()
            .map(|region| TrackedWrite {
                request: factory.build_insert(RegionInsertRequests {
                    requests: vec![RegionInsertRequest {
                        region_id: RegionId::new(1, region).as_u64(),
                        ..Default::default()
                    }],
                }),
                owners: vec![(region - 1) as usize],
            })
            .collect();
        let (writes, progress) = dispatcher.prepare_tracked(requests, 2).await;
        let cancellation = CancellationToken::new();
        let execute = dispatcher.execute_tracked(writes, progress, None, Some(&cancellation));
        tokio::pin!(execute);
        // Wait for both sends to complete before cancelling the backoff.
        tokio::time::timeout(
            Duration::from_secs(1),
            future::poll_fn(|cx| {
                assert!(execute.as_mut().poll(cx).is_pending());
                if completions.len() == 2 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await
        .unwrap();
        for region in [1, 2] {
            assert_eq!(starts.try_recv().unwrap(), region);
            assert_eq!(completions.try_recv().unwrap(), region);
        }
        cancellation.cancel();
        let progress = tokio::time::timeout(Duration::from_secs(1), execute)
            .await
            .unwrap();
        assert_eq!(progress[0].affected_rows, 1);
        assert!(progress[0].error.is_none());
        assert_eq!(progress[1].affected_rows, 0);
        assert_eq!(
            progress[1].error.as_ref().unwrap().retry_hint(),
            RetryHint::Retryable
        );
        assert!(starts.try_recv().is_err());
    }

    fn test_exemplar_table_info(
        id: TableId,
        catalog: &str,
        schema: &str,
        extra_tags: &[&str],
        instant: bool,
    ) -> TableInfoRef {
        use common_query::prelude::greptime_exemplar_labels;
        use common_time::ttl::TimeToLive;
        use datatypes::schema::{ColumnSchema, Schema};
        use table::metadata::{TableInfoBuilder, TableMetaBuilder};

        let mut labels_col = ColumnSchema::new(
            greptime_exemplar_labels(),
            datatypes::data_type::ConcreteDataType::json2(
                datatypes::types::json_type::JsonNativeType::Null,
            ),
            true,
        );
        labels_col.with_extension_type(&datatypes::extension::json::Json2ExtensionType::new(
            Arc::new(datatypes::extension::json::JsonMetadata::new(
                datatypes::json::JsonSettings::new_v2(),
            )),
        ));
        let mut columns = vec![
            ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                datatypes::data_type::ConcreteDataType::uint32_datatype(),
                false,
            ),
            ColumnSchema::new(
                DATA_SCHEMA_TSID_COLUMN_NAME,
                datatypes::data_type::ConcreteDataType::uint64_datatype(),
                false,
            ),
            ColumnSchema::new(
                EXEMPLAR_METRIC_COLUMN,
                datatypes::data_type::ConcreteDataType::string_datatype(),
                true,
            ),
        ];
        for &tag in extra_tags {
            columns.push(ColumnSchema::new(
                tag,
                datatypes::data_type::ConcreteDataType::string_datatype(),
                true,
            ));
        }
        let pk_len = columns.len();
        columns.push(
            ColumnSchema::new(
                greptime_timestamp(),
                datatypes::data_type::ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            )
            .with_time_index(true),
        );
        columns.push(ColumnSchema::new(
            greptime_value(),
            datatypes::data_type::ConcreteDataType::float64_datatype(),
            true,
        ));
        columns.push(labels_col);
        let column_ids: Vec<u32> = std::iter::once(ReservedColumnId::table_id())
            .chain(std::iter::once(ReservedColumnId::tsid()))
            .chain(10..10 + (columns.len() as u32 - 2))
            .collect();
        let next_column_id = *column_ids.last().unwrap() + 1;
        let mut info = TableInfoBuilder::default()
            .table_id(id)
            .table_version(0)
            .name(metrics_exemplar_table_name("phy"))
            .catalog_name(catalog)
            .schema_name(schema)
            .meta(
                TableMetaBuilder::empty()
                    .schema(Arc::new(Schema::new(columns)))
                    .primary_key_indices((0..pk_len).collect())
                    .column_ids(column_ids)
                    .next_column_id(next_column_id)
                    .engine("mito")
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap();
        info.meta
            .options
            .extra_options
            .insert(APPEND_MODE_KEY.to_string(), "true".to_string());
        info.meta.options.extra_options.insert(
            store_api::metric_engine_consts::PRIMARY_KEY_ENCODING.to_string(),
            "sparse".to_string(),
        );
        info.meta.options.extra_options.insert(
            TABLE_DATA_MODEL.to_string(),
            TABLE_DATA_MODEL_METRICS_EXEMPLAR_V1.to_string(),
        );
        if instant {
            info.meta.options.ttl = Some(TimeToLive::Instant);
        }
        Arc::new(info)
    }

    async fn register_unpartitioned_table_route(
        kv_backend: &common_meta::kv_backend::KvBackendRef,
        table_info: &TableInfo,
    ) {
        register_table_route(kv_backend, table_info, 1).await;
    }

    async fn register_table_route(
        kv_backend: &common_meta::kv_backend::KvBackendRef,
        table_info: &TableInfo,
        region_number: u32,
    ) {
        common_meta::key::TableMetadataManager::new(kv_backend.clone())
            .create_table_metadata(
                table_info.clone(),
                common_meta::key::table_route::TableRouteValue::physical(vec![
                    common_meta::rpc::router::RegionRoute {
                        region: common_meta::rpc::router::Region {
                            id: RegionId::new(table_info.table_id(), region_number),
                            name: "r0".to_string(),
                            attrs: BTreeMap::new(),
                            partition_expr: String::new(),
                        },
                        leader_peer: Some(common_meta::peer::Peer::new(1, "")),
                        follower_peers: vec![],
                        leader_state: None,
                        leader_down_since: None,
                        write_route_policy: None,
                    },
                ]),
                std::collections::HashMap::new(),
            )
            .await
            .unwrap();
    }

    // Keep global meter registration in one test, isolated by nextest's per-test process.
    #[tokio::test]
    async fn test_write_meter_admission() {
        use std::cell::Cell;
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

        use api::region::RegionResponse;
        use api::v1::region::region_request::Body;
        use arrow::array::{Int32Array, TimestampMillisecondArray};
        use arrow::record_batch::RecordBatch;
        use bytes::Bytes;
        use common_error::ext::{ErrorExt, RetryHint};
        use common_error::status_code::StatusCode;
        use common_grpc::flight::{FlightEncoder, FlightMessage};
        use common_meta::ddl::test_util::datanode_handler::DatanodeWatcher;
        use futures::future::BoxFuture;
        use meter_core::ItemCalculator;
        use meter_core::collect::{Collect, WriteRejected};
        use meter_core::data::MeterRecord;
        use meter_core::global::global_registry;
        use session::context::Channel;

        const CATALOG: &str = "write_meter_test";

        #[derive(Default)]
        struct Meter {
            reject: AtomicBool,
            attempts: Mutex<Vec<MeterRecord>>,
            accepted_value: AtomicU64,
        }

        impl Collect for Meter {
            fn on_write(
                &self,
                record: MeterRecord,
            ) -> BoxFuture<'_, std::result::Result<(), WriteRejected>> {
                Box::pin(async move {
                    if record.catalog != CATALOG {
                        return Ok(());
                    }
                    let value = record.value;
                    self.attempts.lock().unwrap().push(record);
                    if self.reject.load(Ordering::Relaxed) {
                        return Err(WriteRejected::new("database row quota exhausted"));
                    }
                    self.accepted_value.fetch_add(value, Ordering::Relaxed);
                    Ok(())
                })
            }

            fn on_read(&self, _: MeterRecord) {}
        }

        impl ItemCalculator<InstantAndNormalInsertRequests> for Meter {
            fn calc(&self, _: &InstantAndNormalInsertRequests) -> u64 {
                17
            }
        }

        let kv_backend = prepare_mocked_backend().await;
        let partition_manager = create_partition_rule_manager(kv_backend.clone()).await;
        let (sender, mut dispatched) = tokio::sync::mpsc::channel(16);
        let watcher = DatanodeWatcher::new(sender).with_handler(|_, request| {
            let rows = match request.body.unwrap() {
                Body::Inserts(requests) => requests
                    .requests
                    .iter()
                    .filter_map(|request| request.rows.as_ref())
                    .map(|rows| rows.rows.len())
                    .sum(),
                // The bulk batches below each contain two rows.
                Body::BulkInsert(_) => 2,
                body => panic!("unexpected request: {body:?}"),
            };
            Ok(RegionResponse::new(rows))
        });
        let inserter = Inserter::new(
            catalog::memory::MemoryCatalogManager::new(),
            partition_manager,
            Arc::new(MockDatanodeManager::new(watcher)),
            Arc::new(new_table_flownode_set_cache(
                String::new(),
                Cache::new(100),
                kv_backend.clone(),
            )),
            true,
        );
        let mut table_info = new_test_table_info(1, "table_1", [1].into_iter());
        table_info.catalog_name = CATALOG.to_string();
        table_info.schema_name = "target_db".to_string();
        let table_info = Arc::new(table_info);
        let table_infos = HashMap::from_iter([(1, table_info.clone())]);
        let ctx = Arc::new(QueryContext::with_channel(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            Channel::Postgres,
        ));
        let rows_request = || {
            // Flow targets are resolved from the persisted rows' time index, so the
            // rows carry one.
            let build = |num_rows| RegionInsertRequests {
                requests: vec![RegionInsertRequest {
                    region_id: RegionId::new(1, 1).as_u64(),
                    rows: Some(Rows {
                        schema: vec![time_index_column_schema(
                            "ts",
                            ColumnDataType::TimestampMillisecond,
                        )],
                        rows: vec![
                            api::v1::Row {
                                values: vec![ValueData::TimestampMillisecondValue(1).into()],
                            };
                            num_rows
                        ],
                    }),
                    ..Default::default()
                }],
            };
            InstantAndNormalInsertRequests {
                normal_requests: build(3),
                instant_requests: build(2),
                pending_keys: Default::default(),
            }
        };

        // No collector or calculator: ordinary OSS insertion still succeeds.
        let output = inserter
            .do_request(rows_request(), &table_infos, &ctx)
            .await
            .unwrap();
        assert_eq!(output.meta.cost, 0);
        assert!(matches!(output.data, OutputData::AffectedRows(3)));
        dispatched.try_recv().unwrap();

        let meter = Arc::new(Meter::default());
        global_registry().set_collector(meter.clone());
        global_registry().register_calculator(meter.clone());
        // The dependency controls noop mode; exercise both builds with this test.
        let enabled = Cell::new(false);
        write_meter!({
            enabled.set(true);
            MeterRecord::new("probe".into(), "probe".into(), 0, 0, 0)
        })
        .await
        .unwrap();
        let enabled = enabled.get();

        let output = inserter
            .do_request(rows_request(), &table_infos, &ctx)
            .await
            .unwrap();
        assert_eq!(output.meta.cost, if enabled { 17 } else { 0 });
        assert!(matches!(output.data, OutputData::AffectedRows(3)));
        dispatched.try_recv().unwrap();
        let flow_cache = inserter.table_flownode_set_cache();
        assert!(flow_cache.contains_key(&1));
        common_meta::cache_invalidator::CacheInvalidator::invalidate_all(flow_cache.as_ref())
            .unwrap();
        meter.reject.store(true, Ordering::Relaxed);
        let result = inserter
            .do_request(rows_request(), &table_infos, &ctx)
            .await;
        if enabled {
            let error = result.unwrap_err();
            assert_eq!(error.status_code(), StatusCode::RateLimited);
            assert_eq!(error.retry_hint(), RetryHint::Retryable);
            assert!(error.to_string().contains("database row quota exhausted"));
            assert!(dispatched.try_recv().is_err());
            assert!(
                !flow_cache.contains_key(&1),
                "rejected write reached flow notification"
            );
            assert_eq!(meter.accepted_value.load(Ordering::Relaxed), 17);
            let attempts = meter.attempts.lock().unwrap();
            assert_eq!(attempts.len(), 2);
            for record in attempts.iter() {
                assert_eq!(record.catalog, CATALOG);
                assert_eq!(record.schema, "target_db");
                assert_eq!(
                    (record.rows, record.value, record.source),
                    (5, 17, Channel::Postgres as u8)
                );
            }
        } else {
            assert_eq!(result.unwrap().meta.cost, 0);
            dispatched.try_recv().unwrap();
            assert!(meter.attempts.lock().unwrap().is_empty());
        }
        meter.attempts.lock().unwrap().clear();

        // Rejection must precede queue submission, but conversion memory is reserved first.
        if enabled {
            let batcher: Arc<dyn PendingRowsBatcher> = Arc::new(UnexpectedBatcher {
                allow_acquire: true,
            });
            let rows = Rows {
                schema: vec![
                    api::v1::helper::tag_column_schema("a", ColumnDataType::Int32),
                    time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
                    field_column_schema("b", ColumnDataType::Int32),
                ],
                rows: vec![api::v1::Row {
                    values: vec![
                        api::v1::value::ValueData::I32Value(60).into(),
                        Value {
                            value_data: Some(api::v1::value::ValueData::TimestampMillisecondValue(
                                0,
                            )),
                        },
                        api::v1::value::ValueData::I32Value(0).into(),
                    ],
                }],
            };
            let error = inserter
                .submit_table_rows(
                    rows,
                    table_info.clone(),
                    ctx.skip_wal(),
                    ctx.clone(),
                    &batcher,
                )
                .await
                .unwrap_err();
            assert_eq!(error.status_code(), StatusCode::RateLimited);
            let mut attempts = meter.attempts.lock().unwrap();
            assert_eq!(attempts.len(), 1);
            assert_eq!(attempts[0].catalog, CATALOG);
            assert_eq!(attempts[0].schema, "target_db");
            assert_eq!(attempts[0].rows, 1);
            attempts.clear();
        }

        let table = Arc::new(table::Table::new(
            table_info.clone(),
            table::metadata::FilterPushDownType::Unsupported,
            Arc::new(DummyDataSource),
        ));
        let batch = RecordBatch::try_new(
            table_info.meta.schema.arrow_schema().clone(),
            vec![
                Arc::new(Int32Array::from(vec![60, 70])),
                Arc::new(TimestampMillisecondArray::from(vec![0, 1])),
                Arc::new(Int32Array::from(vec![0, 0])),
            ],
        )
        .unwrap();
        let bulk_insert = |batch: RecordBatch| {
            let flight_data = FlightEncoder::default()
                .encode(FlightMessage::RecordBatch(batch.clone()))
                .into_iter()
                .next()
                .unwrap();
            inserter.handle_bulk_insert(
                table.clone(),
                flight_data,
                batch,
                Bytes::new(),
                false,
                Channel::Grpc,
            )
        };
        // Empty batches bypass admission even while the collector rejects.
        assert_eq!(bulk_insert(batch.slice(0, 0)).await.unwrap(), 0);
        assert!(meter.attempts.lock().unwrap().is_empty());
        assert!(dispatched.try_recv().is_err());

        // A collector change between batches takes effect on the very next batch.
        for reject in [false, true, false] {
            meter.reject.store(reject, Ordering::Relaxed);
            let result = bulk_insert(batch.clone()).await;
            if enabled && reject {
                let error = result.unwrap_err();
                assert_eq!(error.status_code(), StatusCode::RateLimited);
                assert_eq!(error.retry_hint(), RetryHint::Retryable);
                assert!(dispatched.try_recv().is_err());
            } else {
                assert_eq!(result.unwrap(), 2);
                dispatched.try_recv().unwrap();
            }
        }
        {
            let attempts = meter.attempts.lock().unwrap();
            assert_eq!(attempts.len(), if enabled { 3 } else { 0 });
            for record in attempts.iter() {
                assert_eq!(record.catalog, CATALOG);
                assert_eq!(record.schema, "target_db");
                assert_eq!(
                    (record.rows, record.value, record.source),
                    (2, 0, Channel::Grpc as u8)
                );
            }
        }
        assert_eq!(
            meter.accepted_value.load(Ordering::Relaxed),
            if enabled { 17 } else { 0 }
        );

        // Aggregate repeated database targets and retain admission across nested
        // batching without changing the caller's reusable context.
        meter.attempts.lock().unwrap().clear();
        let original = Arc::new(QueryContext::with_channel(
            CATALOG,
            "a",
            Channel::Prometheus,
        ));
        let mut batches = ["a", "b", "a"].map(|schema| {
            let ctx = if schema == "a" {
                original.clone()
            } else {
                Arc::new(QueryContext::with_channel(
                    CATALOG,
                    schema,
                    Channel::Prometheus,
                ))
            };
            (
                ctx,
                RowInsertRequests {
                    inserts: vec![RowInsertRequest {
                        table_name: "data".into(),
                        rows: Some(Rows {
                            schema: vec![],
                            rows: vec![api::v1::Row::default(); 2],
                        }),
                    }],
                },
            )
        });
        admit_row_insert_batches(&mut batches).await.unwrap();
        admit_row_insert_batches(&mut batches).await.unwrap();
        assert_eq!(original.write_rows_to_admit(CATALOG, "a", 4), 4);
        for (ctx, _) in &batches {
            assert_eq!(
                ctx.write_rows_to_admit(CATALOG, &ctx.current_schema(), 2),
                0
            );
            assert_eq!(ctx.channel(), Channel::Prometheus);
        }
        {
            let attempts = meter.attempts.lock().unwrap();
            let totals = attempts
                .iter()
                .map(|r| (r.schema.as_str(), r.rows, r.value))
                .collect::<Vec<_>>();
            assert_eq!(
                totals,
                if enabled {
                    vec![("a", 4, 0), ("b", 2, 0)]
                } else {
                    vec![]
                }
            );
        }
        meter.attempts.lock().unwrap().clear();
        meter.reject.store(false, Ordering::Relaxed);
        let ctx = Arc::new(QueryContext::with_channel(
            CATALOG,
            "logical",
            Channel::Otlp,
        ));
        let admitted = admit_write(2, &ctx).await.unwrap();
        let mut requests = RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: "metric".to_string(),
                rows: Some(Rows {
                    schema: vec![],
                    rows: vec![api::v1::Row::default(); 2],
                }),
            }],
        };
        let original = requests.clone();
        let cost = Inserter::meter_row_inserts(&mut requests, &admitted)
            .await
            .unwrap();
        assert_eq!(cost, if enabled { 17 } else { 0 });
        assert_eq!(requests, original);
        let records = meter
            .attempts
            .lock()
            .unwrap()
            .iter()
            .map(|record| (record.rows, record.value))
            .collect::<Vec<_>>();
        assert_eq!(
            records,
            if enabled {
                vec![(2, 0), (0, 17)]
            } else {
                vec![]
            }
        );
        meter.reject.store(true, Ordering::Relaxed);
        let result = Inserter::meter_row_inserts(&mut requests, &admitted).await;
        if enabled {
            assert_eq!(result.unwrap_err().status_code(), StatusCode::RateLimited);
        } else {
            assert_eq!(result.unwrap(), 0);
        }
        assert_eq!(requests, original);

        // Verify direct sparse writes and exemplar writes meter through `InstantAndNormalInsertRequests`.
        {
            use datatypes::schema::{ColumnSchema, Schema};

            meter.attempts.lock().unwrap().clear();
            meter.reject.store(false, Ordering::Relaxed);

            let mut sparse_info = new_test_table_info(10, "table_10", [1].into_iter());
            sparse_info.catalog_name = CATALOG.to_string();
            sparse_info.schema_name = "target_db".to_string();
            sparse_info.meta.engine = default_engine().to_string();
            sparse_info.meta.schema = Arc::new(Schema::new(vec![
                ColumnSchema::new(
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                    datatypes::data_type::ConcreteDataType::uint32_datatype(),
                    false,
                ),
                ColumnSchema::new(
                    DATA_SCHEMA_TSID_COLUMN_NAME,
                    datatypes::data_type::ConcreteDataType::uint64_datatype(),
                    false,
                ),
                ColumnSchema::new(
                    "ts",
                    datatypes::data_type::ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                ColumnSchema::new(
                    "val",
                    datatypes::data_type::ConcreteDataType::float64_datatype(),
                    true,
                ),
            ]));
            sparse_info.meta.primary_key_indices = vec![0, 1];
            sparse_info.meta.column_ids =
                vec![ReservedColumnId::table_id(), ReservedColumnId::tsid(), 2, 3];
            sparse_info.meta.options.extra_options.insert(
                store_api::metric_engine_consts::PRIMARY_KEY_ENCODING.to_string(),
                "sparse".to_string(),
            );
            let sparse_info = Arc::new(sparse_info);
            register_unpartitioned_table_route(&kv_backend, &sparse_info).await;
            let sparse_rows = Rows {
                schema: vec![
                    api::v1::helper::tag_column_schema(
                        DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                        ColumnDataType::Uint32,
                    ),
                    api::v1::helper::tag_column_schema(
                        DATA_SCHEMA_TSID_COLUMN_NAME,
                        ColumnDataType::Uint64,
                    ),
                    time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
                    field_column_schema("val", ColumnDataType::Float64),
                ],
                rows: vec![
                    api::v1::Row {
                        values: vec![
                            ValueData::U32Value(10).into(),
                            ValueData::U64Value(20).into(),
                            ValueData::TimestampMillisecondValue(1).into(),
                            ValueData::F64Value(1.5).into(),
                        ],
                    },
                    api::v1::Row {
                        values: vec![
                            ValueData::U32Value(10).into(),
                            ValueData::U64Value(21).into(),
                            ValueData::TimestampMillisecondValue(2).into(),
                            ValueData::F64Value(2.5).into(),
                        ],
                    },
                ],
            };
            let sparse_ctx = Arc::new(QueryContext::with_channel(
                CATALOG,
                "target_db",
                Channel::Postgres,
            ));
            let mixed = RowInsertRequests {
                inserts: vec![
                    RowInsertRequest {
                        table_name: sparse_info.name.clone(),
                        rows: Some(sparse_rows.clone()),
                    },
                    RowInsertRequest {
                        table_name: table_info.name.clone(),
                        rows: Some(Rows {
                            schema: vec![api::v1::helper::tag_column_schema(
                                "a",
                                ColumnDataType::Int32,
                            )],
                            rows: [1, 11, 101]
                                .into_iter()
                                .map(|a| Row {
                                    values: vec![ValueData::I32Value(a).into()],
                                })
                                .collect(),
                        }),
                    },
                ],
            };
            let infos = HashMap::from_iter([
                (sparse_info.table_id(), sparse_info.clone()),
                (table_info.table_id(), table_info.clone()),
            ]);
            for confirmed in [false, true] {
                for skip_wal in [false, true] {
                    let ctx = Arc::new(if confirmed {
                        sparse_ctx.with_confirmed_writes()
                    } else {
                        sparse_ctx.fork()
                    });
                    ctx.set_skip_wal(!skip_wal);
                    let out = inserter
                        .dispatch_direct_sparse_row_inserts(
                            mixed.clone(),
                            infos.clone(),
                            HashSet::new(),
                            skip_wal,
                            &ctx,
                        )
                        .await
                        .unwrap();
                    assert!(matches!(out.data, OutputData::AffectedRows(5)));
                    assert_eq!(out.meta.cost, if enabled { 17 } else { 0 });
                    let records = std::mem::take(&mut *meter.attempts.lock().unwrap());
                    assert_eq!(records.len(), usize::from(enabled));
                    if enabled {
                        assert_eq!((records[0].rows, records[0].value), (5, 17));
                    }

                    let mut bulk_requests = 0;
                    let mut dense_rows = 0;
                    while let Ok((_, request)) = dispatched.try_recv() {
                        match request.body.unwrap() {
                            Body::BulkInsert(bulk) => {
                                assert_eq!(
                                    RegionId::from_u64(bulk.region_id).table_id(),
                                    sparse_info.table_id()
                                );
                                assert_eq!(bulk.skip_wal, skip_wal);
                                bulk_requests += 1;
                            }
                            Body::Inserts(inserts) => {
                                for insert in inserts.requests {
                                    assert_eq!(
                                        RegionId::from_u64(insert.region_id).table_id(),
                                        table_info.table_id()
                                    );
                                    assert_eq!(insert.skip_wal, skip_wal);
                                    dense_rows += insert.rows.unwrap().rows.len();
                                }
                            }
                            body => panic!("unexpected request: {body:?}"),
                        }
                    }
                    assert_eq!((bulk_requests, dense_rows), (1, 3));
                }
            }

            meter.reject.store(true, Ordering::Relaxed);
            let err_or_ok = inserter
                .dispatch_single_sparse_table_rows(sparse_rows, sparse_info, false, &sparse_ctx)
                .await;
            if enabled {
                assert_eq!(
                    err_or_ok.unwrap_err().status_code(),
                    StatusCode::RateLimited
                );
                assert!(dispatched.try_recv().is_err());
            } else {
                assert_eq!(err_or_ok.unwrap().meta.cost, 0);
                dispatched.try_recv().unwrap();
            }

            // Exemplar batch WCU metering.
            meter.attempts.lock().unwrap().clear();
            meter.reject.store(false, Ordering::Relaxed);
            let exemplar_info = test_exemplar_table_info(11, CATALOG, "target_db", &[], false);
            register_unpartitioned_table_route(&kv_backend, &exemplar_info).await;
            let ex_batch = ExemplarBatch::try_new(vec![
                Exemplar {
                    metric: "cpu".into(),
                    series_labels: BTreeMap::new().into(),
                    timestamp: 1_000,
                    value: 1.0,
                    labels: BTreeMap::new(),
                },
                Exemplar {
                    metric: "cpu".into(),
                    series_labels: BTreeMap::new().into(),
                    timestamp: 2_000,
                    value: 2.0,
                    labels: BTreeMap::new(),
                },
            ])
            .unwrap();
            let resolved = HashMap::from_iter([("cpu".to_string(), 100)]);
            let ex_ctx = Arc::new(QueryContext::with_channel(
                CATALOG,
                "target_db",
                Channel::Otlp,
            ));
            let ex_out = inserter
                .execute_exemplar_write(
                    ex_batch.clone(),
                    &resolved,
                    exemplar_info.clone(),
                    false,
                    ex_ctx.clone(),
                )
                .await
                .unwrap();
            assert_eq!(ex_out.meta.cost, if enabled { 17 } else { 0 });
            dispatched.try_recv().unwrap();
            {
                let attempts = meter.attempts.lock().unwrap();
                assert_eq!(attempts.len(), if enabled { 1 } else { 0 });
                if enabled {
                    assert_eq!((attempts[0].rows, attempts[0].value), (2, 17));
                }
            }
            meter.reject.store(true, Ordering::Relaxed);
            let rejected = inserter
                .execute_exemplar_write(ex_batch, &resolved, exemplar_info, false, ex_ctx)
                .await;
            if enabled {
                assert_eq!(rejected.unwrap_err().status_code(), StatusCode::RateLimited);
                assert!(dispatched.try_recv().is_err());
            } else {
                assert_eq!(rejected.unwrap().meta.cost, 0);
                dispatched.try_recv().unwrap();
            }
        }
    }

    #[test]
    fn test_trace_create_options_copy_compaction_hints() {
        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        ctx.set_extension("compaction.twcs.time_window", "1h");
        ctx.set_extension("compaction.twcs.max_output_file_size", "256MB");
        ctx.set_extension("compaction.twcs.remote_compaction", "true");
        ctx.set_extension("compaction.unknown", "ignored");
        let ctx = Arc::new(ctx);
        let mut table_options = Default::default();

        fill_table_options_for_create(
            &mut table_options,
            &AutoCreateTableType::Trace {
                alter_existing: true,
            },
            &ctx,
        );

        assert_eq!(
            Some("twcs"),
            table_options.get(COMPACTION_TYPE).map(String::as_str)
        );
        assert_eq!(
            Some("1h"),
            table_options
                .get("compaction.twcs.time_window")
                .map(String::as_str)
        );
        assert_eq!(
            Some("256MB"),
            table_options
                .get("compaction.twcs.max_output_file_size")
                .map(String::as_str)
        );
        assert_eq!(
            Some("true"),
            table_options
                .get("compaction.twcs.remote_compaction")
                .map(String::as_str)
        );
        assert!(!table_options.contains_key("compaction.unknown"));
    }

    #[test]
    fn test_validate_exemplar_table_rejects_legacy_tag_default() {
        let mut info = test_exemplar_table_info(
            12,
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            &["site"],
            false,
        );
        let mut columns = info.meta.schema.column_schemas().to_vec();
        let site = info.meta.schema.column_index_by_name("site").unwrap();
        columns[site] = columns[site]
            .clone()
            .with_default_constraint(Some(ColumnDefaultConstraint::Value(
                datatypes::value::Value::from("east"),
            )))
            .unwrap();
        Arc::make_mut(&mut info).meta.schema = Arc::new(Schema::new(columns));

        let err = validate_exemplar_table(&info).unwrap_err();
        assert!(err.to_string().contains("non-NULL defaults"), "{err:?}");
    }

    #[test]
    fn test_exemplar_create_options_isolate_metric_context() {
        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        for (key, value) in [
            (APPEND_MODE_KEY, "false"),
            (MERGE_MODE_KEY, "last_non_null"),
            (PHYSICAL_TABLE_METADATA_KEY, "true"),
            (LOGICAL_TABLE_METADATA_KEY, "physical_metrics"),
            ("otlp_metric_compat", "prometheus"),
            (table::requests::SEMANTIC_SIGNAL_TYPE, "metric"),
            (SEMANTIC_PER_TABLE_INDEX_KEY, "{}"),
            (TABLE_DATA_MODEL, TABLE_DATA_MODEL_TRACE_V1),
            ("ttl", "7d"),
            ("compaction.twcs.time_window", "1h"),
        ] {
            ctx.set_extension(key, value);
        }
        let mut options = Default::default();
        fill_table_options_for_create(&mut options, &AutoCreateTableType::Exemplar, &Arc::new(ctx));
        assert_eq!(
            options,
            std::collections::HashMap::from([
                (APPEND_MODE_KEY.into(), "true".into()),
                (
                    store_api::metric_engine_consts::PRIMARY_KEY_ENCODING.into(),
                    "sparse".into()
                ),
                (
                    TABLE_DATA_MODEL.into(),
                    TABLE_DATA_MODEL_METRICS_EXEMPLAR_V1.into()
                ),
                ("ttl".into(), "7d".into()),
                (COMPACTION_TYPE.into(), "twcs".into()),
                ("compaction.twcs.time_window".into(), "1h".into()),
            ])
        );
    }

    #[test]
    fn test_validate_exemplar_table_data_model() {
        let stamped =
            test_exemplar_table_info(1, DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, &[], false);
        validate_exemplar_table(&stamped).unwrap();

        let mut unstamped = (*stamped).clone();
        unstamped
            .meta
            .options
            .extra_options
            .remove(TABLE_DATA_MODEL);
        validate_exemplar_table(&unstamped).unwrap();

        let mut mismatched = (*stamped).clone();
        mismatched.meta.options.extra_options.insert(
            TABLE_DATA_MODEL.to_string(),
            TABLE_DATA_MODEL_TRACE_V1.to_string(),
        );
        let err = validate_exemplar_table(&mismatched).unwrap_err();
        assert!(
            err.to_string()
                .contains("expected greptime_metrics_exemplar_v1"),
            "{err}"
        );
    }

    #[test]
    fn test_skip_wal_does_not_change_table_options() {
        check_skip_wal_does_not_change_table_options(false);
        check_skip_wal_does_not_change_table_options(true);
    }

    fn check_skip_wal_does_not_change_table_options(skip_wal: bool) {
        let ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));
        ctx.set_skip_wal(skip_wal);
        let mut options = Default::default();
        fill_table_options_for_create(&mut options, &AutoCreateTableType::Physical, &ctx);
        assert!(!options.contains_key(session::hints::INSERT_SKIP_WAL_HINT));
        assert!(!options.contains_key("skip_wal"));
    }

    #[test]
    fn test_last_non_null_create_options_preserve_default_without_append_mode() {
        let ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));
        let mut table_options = Default::default();

        fill_table_options_for_create(&mut table_options, &AutoCreateTableType::LastNonNull, &ctx);

        assert_eq!(
            Some("last_non_null"),
            table_options.get(MERGE_MODE_KEY).map(String::as_str)
        );
        assert!(!table_options.contains_key(APPEND_MODE_KEY));
    }

    #[test]
    fn test_fill_table_options_copies_semantic_extensions() {
        use table::requests::{
            SEMANTIC_METRIC_TYPE, SEMANTIC_PER_TABLE_INDEX_KEY, SEMANTIC_SIGNAL_TYPE,
            SEMANTIC_SOURCE, SEMANTIC_SOURCE_VERSION, SIGNAL_TYPE_METRIC, SOURCE_OPENTELEMETRY,
        };

        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        ctx.set_extension(SEMANTIC_SIGNAL_TYPE, SIGNAL_TYPE_METRIC);
        ctx.set_extension(SEMANTIC_SOURCE, SOURCE_OPENTELEMETRY);
        ctx.set_extension(SEMANTIC_SOURCE_VERSION, "2.0");
        ctx.set_extension(SEMANTIC_METRIC_TYPE, "bogus");
        // The internal transport key must NOT be copied into table options.
        ctx.set_extension(SEMANTIC_PER_TABLE_INDEX_KEY, "{}");
        let ctx = Arc::new(ctx);
        let mut table_options = Default::default();

        fill_table_options_for_create(&mut table_options, &AutoCreateTableType::Physical, &ctx);

        assert_eq!(
            Some(SIGNAL_TYPE_METRIC),
            table_options.get(SEMANTIC_SIGNAL_TYPE).map(String::as_str)
        );
        assert_eq!(
            Some(SOURCE_OPENTELEMETRY),
            table_options.get(SEMANTIC_SOURCE).map(String::as_str)
        );
        assert_eq!(
            Some("2.0"),
            table_options
                .get(SEMANTIC_SOURCE_VERSION)
                .map(String::as_str)
        );
        assert!(!table_options.contains_key(SEMANTIC_METRIC_TYPE));
        assert!(!table_options.contains_key(SEMANTIC_PER_TABLE_INDEX_KEY));
    }

    #[test]
    fn test_apply_retention_ttl_hint_copies_only_retention_ttl() {
        let mut instant_ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        instant_ctx.set_extension(TTL_KEY, "instant");
        instant_ctx.set_extension(APPEND_MODE_KEY, "true");
        let instant_ctx = Arc::new(instant_ctx);
        let mut instant_options = std::collections::HashMap::new();
        apply_retention_ttl_hint(&mut instant_options, &instant_ctx);
        assert!(instant_options.is_empty());

        let mut retention_ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        retention_ctx.set_extension(TTL_KEY, "7d");
        retention_ctx.set_extension(APPEND_MODE_KEY, "true");
        let retention_ctx = Arc::new(retention_ctx);
        let mut retention_options = std::collections::HashMap::new();
        apply_retention_ttl_hint(&mut retention_options, &retention_ctx);
        assert_eq!(
            retention_options.get(TTL_KEY).map(String::as_str),
            Some("7d")
        );
        assert!(!retention_options.contains_key(APPEND_MODE_KEY));
    }

    #[test]
    fn test_apply_per_table_semantic_options() {
        use table::requests::{
            SEMANTIC_METRIC_TYPE, SEMANTIC_METRIC_UNIT, SEMANTIC_PER_TABLE_INDEX_KEY,
        };

        let index = format!(
            r#"{{
            "{DEFAULT_SCHEMA_NAME}": {{
                "http_requests_total": {{
                    "greptime.semantic.metric.type": "counter",
                    "greptime.semantic.metric.unit": "By",
                    "greptime.semantic.metric.type_BOGUS": "x"
                }},
                "other_table": {{
                    "greptime.semantic.metric.type": "gauge"
                }}
            }},
            "other_schema": {{
                "http_requests_total": {{
                    "greptime.semantic.metric.type": "gauge"
                }}
            }}
        }}"#
        );
        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        ctx.set_extension(SEMANTIC_PER_TABLE_INDEX_KEY, index);
        let ctx = Arc::new(ctx);

        let index = parse_per_table_semantic_index(&ctx);
        assert!(index.is_some());
        let index = index.as_ref();

        let mut table_options = std::collections::HashMap::new();
        apply_per_table_semantic_options(
            &mut table_options,
            index,
            DEFAULT_SCHEMA_NAME,
            "http_requests_total",
        );
        // The write schema's entry applies — not other_schema's `gauge`.
        assert_eq!(
            table_options.get(SEMANTIC_METRIC_TYPE).map(String::as_str),
            Some("counter")
        );
        assert_eq!(
            table_options.get(SEMANTIC_METRIC_UNIT).map(String::as_str),
            Some("By")
        );
        // The unknown key is rejected by the vocabulary check; other tables' keys
        // never appear.
        assert!(!table_options.contains_key("greptime.semantic.metric.type_BOGUS"));
        assert_eq!(table_options.len(), 2);

        let mut empty = std::collections::HashMap::new();
        apply_per_table_semantic_options(&mut empty, index, DEFAULT_SCHEMA_NAME, "not_in_index");
        assert!(empty.is_empty());

        // A schema with no entry is a no-op even when the table name matches
        // elsewhere.
        let mut opts = std::collections::HashMap::new();
        apply_per_table_semantic_options(
            &mut opts,
            index,
            "schema_without_entry",
            "http_requests_total",
        );
        assert!(opts.is_empty());

        // No extension at all parses to no index (e.g. logs / Prom RW v1).
        let bare = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));
        assert!(parse_per_table_semantic_index(&bare).is_none());
        let mut opts = std::collections::HashMap::new();
        apply_per_table_semantic_options(
            &mut opts,
            None,
            DEFAULT_SCHEMA_NAME,
            "http_requests_total",
        );
        assert!(opts.is_empty());
    }

    #[test]
    fn test_last_non_null_create_options_preserve_default_with_append_mode_false() {
        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        ctx.set_extension(APPEND_MODE_KEY, "false");
        let ctx = Arc::new(ctx);
        let mut table_options = Default::default();

        fill_table_options_for_create(&mut table_options, &AutoCreateTableType::LastNonNull, &ctx);

        assert_eq!(
            table_options.get(APPEND_MODE_KEY).map(String::as_str),
            Some("false")
        );
        assert_eq!(
            Some("last_non_null"),
            table_options.get(MERGE_MODE_KEY).map(String::as_str)
        );
    }

    #[test]
    fn test_last_non_null_create_options_use_configured_merge_mode() {
        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        ctx.set_extension(MERGE_MODE_KEY, "last_row");
        let ctx = Arc::new(ctx);
        let mut table_options = Default::default();

        fill_table_options_for_create(&mut table_options, &AutoCreateTableType::LastNonNull, &ctx);

        assert_eq!(
            Some("last_row"),
            table_options.get(MERGE_MODE_KEY).map(String::as_str)
        );
        assert!(!table_options.contains_key(APPEND_MODE_KEY));
    }

    #[test]
    fn test_last_non_null_create_options_use_last_row_with_append_mode_true() {
        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        ctx.set_extension(APPEND_MODE_KEY, "true");
        let ctx = Arc::new(ctx);
        let mut table_options = Default::default();

        fill_table_options_for_create(&mut table_options, &AutoCreateTableType::LastNonNull, &ctx);

        assert_eq!(
            Some("true"),
            table_options.get(APPEND_MODE_KEY).map(String::as_str)
        );
        assert_eq!(
            Some("last_row"),
            table_options.get(MERGE_MODE_KEY).map(String::as_str)
        );
    }

    #[derive(Default)]
    struct UnexpectedBatcher {
        allow_acquire: bool,
    }

    #[async_trait::async_trait]
    impl PendingRowsBatcher for UnexpectedBatcher {
        async fn acquire(&self, _: usize, _: u64) -> Result<crate::batcher::PendingRowsPermit> {
            assert!(
                self.allow_acquire,
                "empty writes must not acquire batch admission"
            );
            Ok(Arc::new(()))
        }

        async fn submit(
            &self,
            _table_info: TableInfoRef,
            _batch: arrow::record_batch::RecordBatch,
            _ctx: QueryContextRef,
            _permit: crate::batcher::PendingRowsPermit,
        ) -> Result<Output> {
            panic!("writes must not submit a batch")
        }
    }

    async fn batcher_test_inserter() -> Inserter {
        let kv_backend = prepare_mocked_backend().await;
        Inserter::new(
            catalog::memory::MemoryCatalogManager::new(),
            create_partition_rule_manager(kv_backend.clone()).await,
            Arc::new(MockDatanodeManager::new(NaiveDatanodeHandler)),
            Arc::new(new_table_flownode_set_cache(
                String::new(),
                Cache::new(100),
                kv_backend,
            )),
            true,
        )
    }

    #[tokio::test]
    async fn test_logical_batcher_eligibility() {
        use catalog::RegisterTableRequest;
        use catalog::memory::MemoryCatalogManager;
        use common_meta::kv_backend::KvBackendRef;
        use common_meta::kv_backend::memory::MemoryKvBackend;
        use datatypes::schema::{ColumnDefaultConstraint, SchemaBuilder};
        let requests = RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: "test_table".to_string(),
                rows: None,
            }],
        };
        let original =
            make_table_ref_with_schema("ts", "value", ConcreteDataType::float64_datatype())
                .table_info();
        for case in [
            "eligible",
            "physical",
            "ordinary",
            "instant",
            "disabled",
            "hint",
            "flow",
            "required_tag",
            "default",
        ] {
            let mut info = (*original).clone();
            info.meta.engine = METRIC_ENGINE_NAME.to_string();
            info.meta.options.extra_options.insert(
                LOGICAL_TABLE_METADATA_KEY.to_string(),
                "physical".to_string(),
            );
            let mut ctx = QueryContext::arc().fork();
            match case {
                "physical" => {
                    info.meta
                        .options
                        .extra_options
                        .insert(LOGICAL_TABLE_METADATA_KEY.to_string(), "other".to_string());
                }
                "ordinary" => info.meta.engine = "mito".to_string(),
                "instant" => info.meta.options.ttl = Some(common_time::ttl::TimeToLive::Instant),
                "hint" => ctx.set_extension(AUTO_CREATE_TABLE_KEY, "false"),
                "required_tag" | "default" => {
                    let mut columns = info.meta.schema.column_schemas().to_vec();
                    let mut tag = ColumnSchema::new(
                        "tag",
                        ConcreteDataType::string_datatype(),
                        case != "required_tag",
                    );
                    if case == "default" {
                        tag = tag
                            .with_default_constraint(Some(ColumnDefaultConstraint::null_value()))
                            .unwrap();
                    }
                    columns.push(tag);
                    info.meta.schema = Arc::new(
                        SchemaBuilder::try_from_columns(columns)
                            .unwrap()
                            .build()
                            .unwrap(),
                    );
                    info.meta.primary_key_indices = vec![2];
                }
                _ => {}
            }
            let catalog = MemoryCatalogManager::with_default_setup();
            let table = Arc::new(table::Table::new(
                Arc::new(info),
                table::metadata::FilterPushDownType::Unsupported,
                Arc::new(DummyDataSource),
            ));
            catalog
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: "test_table".to_string(),
                    table_id: 1,
                    table,
                })
                .unwrap();
            let mut inserter = batcher_test_inserter().await;
            inserter.catalog_manager = catalog;
            inserter.auto_create_table = case != "disabled";
            let kv_backend: KvBackendRef = Arc::new(MemoryKvBackend::default());
            inserter.table_flownode_set_cache = Arc::new(new_table_flownode_set_cache(
                String::new(),
                Cache::new(10),
                kv_backend,
            ));
            if case == "flow" {
                cache_test_flow(
                    &inserter.table_flownode_set_cache,
                    CreateFlow {
                        flow_id: 1,
                        source_table_ids: vec![1],
                        partition_to_peer_mapping: vec![(0, Peer::empty(1))],
                    },
                )
                .await;
            }
            assert_eq!(
                inserter
                    .can_batch_metric_rows(&requests, &Arc::new(ctx), "physical")
                    .await
                    .unwrap(),
                case == "eligible",
                "{case}"
            );
        }
    }

    #[tokio::test]
    async fn test_batcher_meter_preserves_request() {
        let mut requests = RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: "sample".to_string(),
                rows: Some(Rows {
                    schema: vec![],
                    rows: vec![api::v1::Row {
                        values: vec![Value {
                            value_data: Some(api::v1::value::ValueData::F64Value(1.5)),
                        }],
                    }],
                }),
            }],
        };
        let expected = requests.clone();
        Inserter::meter_row_inserts(&mut requests, &QueryContext::arc())
            .await
            .unwrap();
        assert_eq!(requests, expected);
    }

    #[tokio::test]
    async fn test_instant_table_bypasses_batcher() {
        let batcher: Arc<dyn PendingRowsBatcher> = Arc::new(UnexpectedBatcher::default());
        let inserter = batcher_test_inserter()
            .await
            .with_pending_rows_batcher(Some(batcher));
        let mut ctx = session::context::QueryContextBuilder::default().build();
        ctx.set_batching_enabled(true);
        let ctx = Arc::new(ctx);
        let table = make_table_ref_with_schema("ts", "value", ConcreteDataType::float64_datatype())
            .table_info();
        assert!(inserter.table_batcher(&table, &ctx).is_some());
        let mut instant = (*table).clone();
        instant.meta.options.ttl = Some(common_time::ttl::TimeToLive::Instant);
        assert!(inserter.table_batcher(&Arc::new(instant), &ctx).is_none());
    }

    #[tokio::test]
    async fn test_empty_prepared_rows_skip_batcher() {
        let inserter = batcher_test_inserter().await;
        let table = make_table_ref_with_schema("ts", "value", ConcreteDataType::float64_datatype())
            .table_info();
        let batcher: Arc<dyn PendingRowsBatcher> = Arc::new(UnexpectedBatcher::default());
        let ctx = QueryContext::arc();
        let output = inserter
            .submit_table_rows(
                Rows {
                    schema: vec![],
                    rows: vec![],
                },
                table.clone(),
                ctx.skip_wal(),
                ctx.clone(),
                &batcher,
            )
            .await
            .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(0)));
        let output = inserter
            .submit_pending_rows(
                RowInsertRequests {
                    inserts: vec![RowInsertRequest {
                        table_name: table.name.clone(),
                        rows: None,
                    }],
                },
                HashMap::from_iter([(table.table_id(), table)]),
                ctx.skip_wal(),
                ctx,
                &batcher,
            )
            .await
            .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(0)));
    }

    /// Flownode handler that keeps dirty-window notifications in flight until
    /// the test releases the gate, so the pending budget can be observed
    /// deterministically.
    #[derive(Clone)]
    struct GatedFlownodeHandler {
        gate: Arc<tokio::sync::Semaphore>,
    }

    #[async_trait::async_trait]
    impl MockFlownodeHandler for GatedFlownodeHandler {
        async fn handle_mark_window_dirty(
            &self,
            _peer: &Peer,
            _requests: api::v1::flow::DirtyWindowRequests,
        ) -> common_meta::error::Result<FlowResponse> {
            let _permit = self.gate.acquire().await.unwrap();
            Ok(FlowResponse::default())
        }
    }

    fn flownode_peer() -> Peer {
        Peer {
            id: 1,
            addr: "127.0.0.1:4001".to_string(),
        }
    }

    /// Rejected payload entries of one attempt, with their storage errors.
    type AttemptRejections = Vec<(usize, common_meta::error::Error)>;

    #[derive(Clone)]
    struct RecordingNodeManager {
        datanode_dispatch: tokio::sync::mpsc::UnboundedSender<usize>,
        flownode_dispatch: mpsc::UnboundedSender<(Peer, api::v1::flow::DirtyWindowRequests)>,
        gates: Arc<std::sync::Mutex<HashMap<u64, Arc<tokio::sync::Semaphore>>>>,
        fail_flownode: bool,
        fail_datanode: bool,
        /// Region the datanode reports as a partial failure while storing the rest.
        reject_region: Option<u64>,
        /// Entry indices rejected on each attempt, with their storage errors.
        reject_entries: Arc<std::sync::Mutex<std::collections::VecDeque<AttemptRejections>>>,
        /// Acknowledge the request without storing any row.
        zero_ack: bool,
    }

    #[async_trait::async_trait]
    impl common_meta::node_manager::DatanodeManager for RecordingNodeManager {
        async fn datanode(&self, peer: &Peer) -> common_meta::node_manager::DatanodeRef {
            Arc::new(RecordingNode {
                peer: peer.clone(),
                manager: self.clone(),
            })
        }
    }

    #[async_trait::async_trait]
    impl common_meta::node_manager::FlownodeManager for RecordingNodeManager {
        async fn flownode(&self, peer: &Peer) -> common_meta::node_manager::FlownodeRef {
            Arc::new(RecordingNode {
                peer: peer.clone(),
                manager: self.clone(),
            })
        }
    }

    struct RecordingNode {
        peer: Peer,
        manager: RecordingNodeManager,
    }

    #[async_trait::async_trait]
    impl common_meta::node_manager::Datanode for RecordingNode {
        async fn handle_request(
            &self,
            _request: Arc<api::v1::region::RegionRequest>,
        ) -> common_meta::error::Result<api::region::RegionResponse> {
            let rows = match _request.body.as_ref() {
                Some(api::v1::region::region_request::Body::Inserts(requests)) => requests
                    .requests
                    .iter()
                    .filter_map(|request| request.rows.as_ref())
                    .map(|rows| rows.rows.len())
                    .sum(),
                Some(api::v1::region::region_request::Body::BulkInsert(bulk)) => {
                    let Some(api::v1::region::bulk_insert_request::Body::ArrowIpc(ipc)) =
                        bulk.body.as_ref()
                    else {
                        return Ok(api::region::RegionResponse::new(0));
                    };
                    common_grpc::flight::FlightDecoder::try_from_schema_bytes(&ipc.schema)
                        .and_then(|mut decoder| {
                            decoder.try_decode_record_batch(&ipc.data_header, &ipc.payload)
                        })
                        .map(|batch| batch.num_rows())
                        .unwrap_or(0)
                }
                _ => 0,
            };
            let _ = self.manager.datanode_dispatch.send(rows);
            if self.manager.zero_ack {
                return Ok(api::region::RegionResponse::new(0));
            }
            // Rejected payload indices fail independently, even when their region IDs match.
            let rejections = self
                .manager
                .reject_entries
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .pop_front()
                .unwrap_or_default();
            let rejected = self.manager.reject_region.and_then(|region| {
                match &_request.body {
                    Some(api::v1::region::region_request::Body::Inserts(requests)) => requests
                        .requests
                        .iter()
                        .position(|request| request.region_id == region)
                        .map(|index| {
                            let failed = requests.requests[index]
                                .rows
                                .as_ref()
                                .map_or(0, |rows| rows.rows.len());
                            (index, failed)
                        }),
                    // One bulk payload is one entry holding a single region's rows.
                    Some(api::v1::region::region_request::Body::BulkInsert(bulk)) => {
                        (bulk.region_id == region).then_some((0, rows))
                    }
                    _ => None,
                }
            });
            if let Some((index, failed)) = rejected {
                return Err(common_meta::error::Error::PartialRegion {
                    response: Box::new(api::region::BatchRegionResponse {
                        affected_rows: rows.saturating_sub(failed),
                        extensions: Default::default(),
                        failures: vec![(
                            index,
                            common_meta::error::UnexpectedSnafu {
                                err_msg: "test region rejection".to_string(),
                            }
                            .build(),
                        )],
                    }),
                });
            }
            if !rejections.is_empty() {
                let failed = rejections
                    .iter()
                    .map(|(index, _)| *index)
                    .collect::<std::collections::HashSet<_>>();
                let acknowledged = match &_request.body {
                    Some(api::v1::region::region_request::Body::Inserts(requests)) => requests
                        .requests
                        .iter()
                        .enumerate()
                        .filter(|(index, _)| !failed.contains(index))
                        .map(|(_, request)| request.rows.as_ref().map_or(0, |rows| rows.rows.len()))
                        .sum(),
                    _ => 0,
                };
                return Err(common_meta::error::Error::PartialRegion {
                    response: Box::new(api::region::BatchRegionResponse {
                        affected_rows: acknowledged,
                        extensions: Default::default(),
                        failures: rejections,
                    }),
                });
            }
            if self.manager.fail_datanode {
                return Err(common_meta::error::UnexpectedSnafu {
                    err_msg: "test datanode failure".to_string(),
                }
                .build());
            }
            Ok(api::region::RegionResponse::new(rows))
        }

        async fn handle_query(
            &self,
            _request: common_query::request::QueryRequest,
        ) -> common_meta::error::Result<common_recordbatch::SendableRecordBatchStream> {
            unreachable!()
        }
    }

    #[async_trait::async_trait]
    impl common_meta::node_manager::Flownode for RecordingNode {
        async fn handle(
            &self,
            _request: api::v1::flow::FlowRequest,
        ) -> common_meta::error::Result<FlowResponse> {
            unreachable!()
        }

        async fn handle_inserts(
            &self,
            _request: api::v1::region::InsertRequests,
        ) -> common_meta::error::Result<FlowResponse> {
            unreachable!("row-payload Flow mirroring must not be used")
        }

        async fn handle_mark_window_dirty(
            &self,
            request: api::v1::flow::DirtyWindowRequests,
        ) -> common_meta::error::Result<FlowResponse> {
            let _ = self
                .manager
                .flownode_dispatch
                .send((self.peer.clone(), request));
            if self.manager.fail_flownode {
                return Err(common_meta::error::UnexpectedSnafu {
                    err_msg: "test flownode failure".to_string(),
                }
                .build());
            }
            let gate = self
                .manager
                .gates
                .lock()
                .unwrap()
                .get(&self.peer.id)
                .cloned();
            if let Some(gate) = gate {
                let _permit = gate.acquire().await.unwrap();
            }
            Ok(FlowResponse::default())
        }
    }

    /// One region insert whose rows carry the `ts` time index in milliseconds.
    fn timestamp_insert(table_id: TableId, region: u32, timestamps: &[i64]) -> RegionInsertRequest {
        RegionInsertRequest {
            region_id: RegionId::new(table_id, region).as_u64(),
            rows: Some(Rows {
                schema: vec![time_index_column_schema(
                    "ts",
                    ColumnDataType::TimestampMillisecond,
                )],
                rows: timestamps
                    .iter()
                    .map(|timestamp| Row {
                        values: vec![ValueData::TimestampMillisecondValue(*timestamp).into()],
                    })
                    .collect(),
            }),
            ..Default::default()
        }
    }

    fn timestamp_value(unit: TimeUnit, value: i64) -> Value {
        match unit {
            TimeUnit::Second => ValueData::TimestampSecondValue(value).into(),
            TimeUnit::Millisecond => ValueData::TimestampMillisecondValue(value).into(),
            TimeUnit::Microsecond => ValueData::TimestampMicrosecondValue(value).into(),
            TimeUnit::Nanosecond => ValueData::TimestampNanosecondValue(value).into(),
        }
    }

    fn timestamp_inserts(table_id: TableId, timestamps: &[i64]) -> RegionInsertRequests {
        RegionInsertRequests {
            requests: vec![timestamp_insert(table_id, 1, timestamps)],
        }
    }

    /// A table whose `ts` time index is the one `timestamp_insert` writes.
    fn source_table_info(table_id: TableId) -> Arc<TableInfo> {
        Arc::new(new_test_table_info(table_id, "source", [1].into_iter()))
    }

    fn dirty_window_requests(
        peer: &Peer,
        num_timestamps: usize,
    ) -> HashMap<Peer, DirtyWindowRequests> {
        HashMap::from_iter([(
            peer.clone(),
            DirtyWindowRequests {
                requests: vec![DirtyWindowRequest {
                    table_id: 1,
                    timestamps: vec![0; num_timestamps],
                    time_ranges: vec![],
                }],
            },
        )])
    }

    /// Serializes the notification metric tests below: the metrics are process-wide
    /// singletons, so these tests would otherwise observe each other's updates
    /// when the test binary runs tests in parallel (they are isolated per
    /// process only under nextest).
    static MIRROR_METRIC_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    async fn lock_notification_metrics() -> tokio::sync::MutexGuard<'static, ()> {
        MIRROR_METRIC_TEST_LOCK.lock().await
    }

    // The tests below share the process-wide notification metrics, so they take
    // `MIRROR_METRIC_TEST_LOCK` and assert on the difference their own budget
    // publishes instead of on absolute values.
    #[tokio::test]
    async fn flow_notification_budget_drops_markers_without_failing_the_write() {
        let _guard = lock_notification_metrics().await;
        let kv_backend = prepare_mocked_backend().await;
        let partition_manager = create_partition_rule_manager(kv_backend.clone()).await;
        let (datanode_tx, mut datanode_rx) = tokio::sync::mpsc::unbounded_channel();
        let (flownode_tx, mut flownode_rx) = tokio::sync::mpsc::unbounded_channel();
        let node_manager = Arc::new(RecordingNodeManager {
            datanode_dispatch: datanode_tx,
            flownode_dispatch: flownode_tx,
            gates: Arc::new(std::sync::Mutex::new(HashMap::new())),
            fail_flownode: false,
            fail_datanode: false,
            reject_region: None,
            reject_entries: Arc::new(std::sync::Mutex::new(Default::default())),
            zero_ack: false,
        });
        let flow_cache_backend = prepare_mocked_backend().await;
        let inserter = Inserter::new(
            catalog::memory::MemoryCatalogManager::new(),
            partition_manager,
            node_manager,
            Arc::new(new_table_flownode_set_cache(
                String::new(),
                Cache::new(10),
                flow_cache_backend,
            )),
            true,
        );
        let peer = flownode_peer();
        cache_test_flow(
            &inserter.table_flownode_set_cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1, 2],
                partition_to_peer_mapping: vec![(0, peer)],
            },
        )
        .await;
        let mut normal_info = new_test_table_info(1, "normal_table", [1].into_iter());
        normal_info.catalog_name = DEFAULT_CATALOG_NAME.to_string();
        normal_info.schema_name = DEFAULT_SCHEMA_NAME.to_string();
        let mut instant_info = new_test_table_info(2, "instant_table", [1].into_iter());
        instant_info.meta.options.ttl = Some(common_time::ttl::TimeToLive::Instant);
        let table_infos =
            HashMap::from_iter([(1, Arc::new(normal_info)), (2, Arc::new(instant_info))]);
        let ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));
        let make_request = |normal: &[i64], instant: &[i64]| InstantAndNormalInsertRequests {
            normal_requests: if normal.is_empty() {
                RegionInsertRequests::default()
            } else {
                timestamp_inserts(1, normal)
            },
            pending_keys: Default::default(),
            instant_requests: if instant.is_empty() {
                RegionInsertRequests::default()
            } else {
                timestamp_inserts(2, instant)
            },
        };

        // A full budget drops the notification of a persisted write; the write itself succeeds.
        let pending = inserter.notification_pending_timestamps.clone();
        crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT
            .add(MAX_PENDING_NOTIFICATION_TIMESTAMPS as i64);
        pending.store(
            MAX_PENDING_NOTIFICATION_TIMESTAMPS as u64,
            Ordering::Relaxed,
        );
        let gauge_with_full_budget = crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get();
        let dropped_before = crate::metrics::DIST_MIRROR_DROPPED_ROW_COUNT.get();
        let result = inserter
            .do_request(make_request(&[7, 8, 9], &[4, 5]), &table_infos, &ctx)
            .await
            .unwrap();
        assert!(matches!(result.data, OutputData::AffectedRows(3)));
        assert_eq!(3, datanode_rx.try_recv().unwrap());
        assert!(flownode_rx.try_recv().is_err());
        assert_eq!(
            crate::metrics::DIST_MIRROR_DROPPED_ROW_COUNT.get(),
            dropped_before + 3,
            "only the persisted rows are dropped"
        );
        // The dropped notification must not leak its reservation.
        assert_eq!(
            MAX_PENDING_NOTIFICATION_TIMESTAMPS as u64,
            pending.load(Ordering::Relaxed)
        );
        assert_eq!(
            gauge_with_full_budget,
            crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get(),
            "a dropped notification must not change the pending gauge"
        );
        pending.store(0, Ordering::Relaxed);
        crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT
            .sub(MAX_PENDING_NOTIFICATION_TIMESTAMPS as i64);

        // Instant rows are discarded instead of stored, so they are never notified.
        let result = inserter
            .do_request(make_request(&[], &[1, 2]), &table_infos, &ctx)
            .await
            .unwrap();
        assert!(matches!(result.data, OutputData::AffectedRows(0)));
        assert!(datanode_rx.try_recv().is_err());
        assert!(flownode_rx.try_recv().is_err());
        assert_eq!(
            crate::metrics::DIST_MIRROR_DROPPED_ROW_COUNT.get(),
            dropped_before + 3
        );
    }

    #[tokio::test]
    async fn flow_notification_new_counts_regions_and_peer_clones() {
        let peer1 = flownode_peer();
        let peer2 = Peer {
            id: 2,
            addr: "127.0.0.1:4002".to_string(),
        };
        let cache_backend = prepare_mocked_backend().await;
        let cache = Arc::new(new_table_flownode_set_cache(
            String::new(),
            Cache::new(10),
            cache_backend,
        ));
        cache_test_flow(
            &cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, peer1.clone()), (1, peer2.clone())],
            },
        )
        .await;
        // Two entries of the SAME region still keep their own timestamps.
        let requests = [
            timestamp_insert(1, 0, &[-3, 1]),
            timestamp_insert(1, 0, &[5]),
        ];
        let table_infos = HashMap::from_iter([(1, source_table_info(1))]);
        let task = FlowNotificationTask::new(
            &cache,
            table_infos,
            requests
                .iter()
                .map(|request| RegionId::from_u64(request.region_id).table_id()),
        )
        .await;
        for request in &requests {
            task.row_entry(request).acknowledge();
        }
        assert_eq!(vec![(1, vec![-3, 1]), (1, vec![5])], drained_markers(&task));
        let mut peers = task.flows[&1].clone();
        peers.sort_by_key(|peer| peer.id);
        assert_eq!(vec![peer1, peer2], peers);
    }

    #[tokio::test]
    async fn flow_notification_sends_the_same_markers_to_every_peer_of_a_source() {
        let _guard = lock_notification_metrics().await;
        let kv_backend = prepare_mocked_backend().await;
        let (inserter, _datanode_rx, mut flownode_rx) =
            ack_test_inserter(&kv_backend, 0, None, Vec::new(), false).await;
        let peer1 = flownode_peer();
        let peer2 = Peer {
            id: 2,
            addr: "127.0.0.1:4002".to_string(),
        };
        cache_test_flow(
            &inserter.table_flownode_set_cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, peer1.clone()), (1, peer2.clone())],
            },
        )
        .await;
        let mut info = new_test_table_info(1, "source", [1].into_iter());
        info.catalog_name = DEFAULT_CATALOG_NAME.to_string();
        info.schema_name = DEFAULT_SCHEMA_NAME.to_string();
        let table_infos = HashMap::from_iter([(1, Arc::new(info))]);
        let ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));
        inserter
            .do_request(
                InstantAndNormalInsertRequests {
                    normal_requests: timestamp_inserts(1, &[10, 70_000]),
                    instant_requests: RegionInsertRequests::default(),
                    pending_keys: Default::default(),
                },
                &table_infos,
                &ctx,
            )
            .await
            .unwrap();
        // Every peer of the source receives the same payload exactly once.
        let mut received = HashMap::new();
        for _ in 0..2 {
            let (peer, notified) = tokio::time::timeout(Duration::from_secs(5), flownode_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(1, notified.requests.len());
            assert_eq!(1, notified.requests[0].table_id);
            received.insert(peer.id, notified.requests[0].timestamps.clone());
        }
        let mut expected = HashMap::new();
        expected.insert(peer1.id, vec![10, 70_000]);
        expected.insert(peer2.id, vec![10, 70_000]);
        assert_eq!(expected, received);
        settle_flow_budget(&inserter).await;
        assert!(flownode_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn flow_notification_bounds_and_deduplicates_cold_lookups() {
        let (started, mut loads) = tokio::sync::mpsc::unbounded_channel();
        let cache = Arc::new(common_meta::cache::CacheContainer::new(
            "test".into(),
            Cache::new(32),
            Arc::new(move |&id| {
                let (resume, gate) = tokio::sync::oneshot::channel();
                started.send((id, resume)).unwrap();
                Box::pin(async move {
                    gate.await.unwrap();
                    Ok(Some(Default::default()))
                })
            }),
            common_meta::instruction::CacheIdent::table_id_key,
        ));
        let table_infos = HashMap::from_iter((1..=12).map(|id| (id, source_table_info(id))));
        let requests: Vec<_> = (1..=12)
            .flat_map(|id| (0..2).map(move |region| timestamp_insert(id, region, &[7])))
            .collect();
        let mut task = Box::pin(FlowNotificationTask::new(
            &cache,
            table_infos,
            requests
                .iter()
                .map(|request| RegionId::from_u64(request.region_id).table_id()),
        ));
        let mut seen = BTreeSet::new();
        // Every table occurs twice. Only eight distinct misses may start before one completes.
        for expected in [8, 4] {
            assert!(futures_util::poll!(&mut task).is_pending());
            let mut gates = Vec::new();
            while let Ok((id, resume)) = loads.try_recv() {
                assert!(seen.insert(id));
                gates.push(resume);
            }
            assert_eq!(gates.len(), expected);
            for gate in gates {
                gate.send(()).unwrap();
            }
        }
        assert!(task.await.flows.is_empty());
        assert_eq!(seen.len(), 12);
    }

    #[tokio::test]
    async fn dirty_marker_uses_native_time_index_and_preserves_row_order() {
        use datatypes::schema::SchemaBuilder;

        let cache_backend = prepare_mocked_backend().await;
        let cache = Arc::new(new_table_flownode_set_cache(
            String::new(),
            Cache::new(10),
            cache_backend,
        ));
        let peer = flownode_peer();
        cache_test_flow(
            &cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, peer.clone())],
            },
        )
        .await;

        for (unit, datatype, values, expected) in [
            (
                TimeUnit::Second,
                ColumnDataType::TimestampSecond,
                vec![-2, -2, -3],
                vec![-2, -2, -3],
            ),
            (
                TimeUnit::Millisecond,
                ColumnDataType::TimestampMillisecond,
                vec![-23, -23, -31],
                vec![-23, -23, -31],
            ),
            (
                TimeUnit::Microsecond,
                ColumnDataType::TimestampMicrosecond,
                vec![-23_001, -23_001, -31_009],
                vec![-23_001, -23_001, -31_009],
            ),
            (
                TimeUnit::Nanosecond,
                ColumnDataType::TimestampNanosecond,
                vec![-23_000_001, -23_000_001, -31_000_009],
                vec![-23_000_001, -23_000_001, -31_000_009],
            ),
        ] {
            let mut info = new_test_table_info(1, "source", [1].into_iter());
            info.meta.schema = Arc::new(
                SchemaBuilder::try_from_columns(vec![
                    ColumnSchema::new("b", ConcreteDataType::int32_datatype(), true),
                    ColumnSchema::new(
                        "actual_ts",
                        ConcreteDataType::timestamp_datatype(unit),
                        false,
                    )
                    .with_time_index(true),
                ])
                .unwrap()
                .build()
                .unwrap(),
            );
            let request = RegionInsertRequest {
                region_id: RegionId::new(1, 1).as_u64(),
                rows: Some(Rows {
                    schema: vec![
                        field_column_schema("payload", ColumnDataType::Int32),
                        time_index_column_schema("unrelated_timestamp", datatype),
                        time_index_column_schema("actual_ts", datatype),
                    ],
                    rows: values
                        .iter()
                        .map(|value| Row {
                            values: vec![
                                ValueData::I32Value(7).into(),
                                timestamp_value(unit, 999),
                                timestamp_value(unit, *value),
                            ],
                        })
                        .collect(),
                }),
                ..Default::default()
            };
            let table_infos = HashMap::from_iter([(1, Arc::new(info))]);
            let task = FlowNotificationTask::new(
                &cache,
                table_infos,
                std::iter::once(RegionId::from_u64(request.region_id).table_id()),
            )
            .await;
            task.row_entry(&request).acknowledge();
            assert_eq!(vec![peer.clone()], task.flows[&1]);
            // Negative, repeated and unsorted timestamps survive in row order.
            assert_eq!(vec![(1, expected)], drained_markers(&task));
        }
    }

    #[tokio::test]
    async fn dirty_marker_fills_constant_defaults_and_skips_invalid_timestamps() {
        use datatypes::schema::{ColumnDefaultConstraint, SchemaBuilder};
        use datatypes::value::Value as DataValue;

        let cache_backend = prepare_mocked_backend().await;
        let cache = Arc::new(new_table_flownode_set_cache(
            String::new(),
            Cache::new(10),
            cache_backend,
        ));
        let peer = flownode_peer();
        cache_test_flow(
            &cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, peer.clone())],
            },
        )
        .await;

        let source_info = |default: Option<ColumnDefaultConstraint>| {
            let mut time_index = ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true);
            if let Some(default) = default {
                time_index = time_index.with_default_constraint(Some(default)).unwrap();
            }
            let mut info = new_test_table_info(1, "source", [1].into_iter());
            info.meta.schema = Arc::new(
                SchemaBuilder::try_from_columns(vec![
                    ColumnSchema::new("a", ConcreteDataType::int32_datatype(), true),
                    time_index,
                ])
                .unwrap()
                .build()
                .unwrap(),
            );
            Arc::new(info)
        };
        let request =
            |schema: Vec<api::v1::ColumnSchema>, values: Vec<Value>| RegionInsertRequest {
                region_id: RegionId::new(1, 1).as_u64(),
                rows: Some(Rows {
                    schema,
                    rows: vec![Row { values }],
                }),
                ..Default::default()
            };
        let field = field_column_schema("a", ColumnDataType::Int32);
        let field_value: Value = ValueData::I32Value(1).into();
        let timestamp_column = time_index_column_schema("ts", ColumnDataType::TimestampMillisecond);
        let omitted = request(vec![field.clone()], vec![field_value.clone()]);

        // A row that omits the time index takes its constant default.
        let constant = source_info(Some(ColumnDefaultConstraint::Value(DataValue::Timestamp(
            Timestamp::new_millisecond(197_000),
        ))));
        let task = FlowNotificationTask::new(
            &cache,
            HashMap::from_iter([(1, constant.clone())]),
            std::iter::once(1),
        )
        .await;
        task.row_entry(&omitted).acknowledge();
        assert_eq!(vec![(1, vec![197_000])], drained_markers(&task));

        // An impure default is filled before the write, so the row carries the value.
        let impure = source_info(Some(ColumnDefaultConstraint::Function("now()".into())));
        let supplied = request(
            vec![field.clone(), timestamp_column.clone()],
            vec![
                field_value.clone(),
                timestamp_value(TimeUnit::Millisecond, 123_456_789),
            ],
        );
        let task = FlowNotificationTask::new(
            &cache,
            HashMap::from_iter([(1, impure.clone())]),
            std::iter::once(1),
        )
        .await;
        task.row_entry(&supplied).acknowledge();
        assert_eq!(vec![(1, vec![123_456_789])], drained_markers(&task));

        // An explicit null is invalid rather than defaulted: only its notification is skipped.
        let explicit_null = request(
            vec![field.clone(), timestamp_column],
            vec![field_value, Value::default()],
        );
        let task = FlowNotificationTask::new(
            &cache,
            HashMap::from_iter([(1, constant)]),
            std::iter::once(1),
        )
        .await;
        task.row_entry(&explicit_null).acknowledge();
        assert!(drained_markers(&task).is_empty());

        // A missing time index without a filled default is skipped as well.
        for no_default in [source_info(None), impure] {
            let task = FlowNotificationTask::new(
                &cache,
                HashMap::from_iter([(1, no_default)]),
                std::iter::once(1),
            )
            .await;
            task.row_entry(&omitted).acknowledge();
            assert!(drained_markers(&task).is_empty());
        }
    }

    #[tokio::test]
    async fn do_request_marks_dirty_only_after_storage_ack() {
        let _guard = lock_notification_metrics().await;
        let kv_backend = prepare_mocked_backend().await;
        let partition_manager = create_partition_rule_manager(kv_backend.clone()).await;
        let (datanode_tx, mut datanode_rx) = tokio::sync::mpsc::unbounded_channel();
        let (flownode_tx, mut flownode_rx) = tokio::sync::mpsc::unbounded_channel();
        let node_manager = |fail_datanode| {
            Arc::new(RecordingNodeManager {
                datanode_dispatch: datanode_tx.clone(),
                flownode_dispatch: flownode_tx.clone(),
                gates: Arc::new(std::sync::Mutex::new(HashMap::new())),
                fail_flownode: false,
                fail_datanode,
                reject_region: None,
                reject_entries: Arc::new(std::sync::Mutex::new(Default::default())),
                zero_ack: false,
            })
        };
        let inserter_with = |node_manager: NodeManagerRef| {
            let inserter = Inserter::new(
                catalog::memory::MemoryCatalogManager::new(),
                partition_manager.clone(),
                node_manager.clone(),
                Arc::new(new_table_flownode_set_cache(
                    String::new(),
                    Cache::new(10),
                    kv_backend.clone(),
                )),
                true,
            );
            let dispatcher = Arc::new(
                WriteDispatcher::new(node_manager, inserter.partition_manager.clone()).with_retry(
                    WriteRetryOptions {
                        max_retries: 0,
                        initial_backoff: Duration::ZERO,
                        max_backoff: Duration::ZERO,
                        ..Default::default()
                    },
                    inserter.catalog_manager.clone(),
                    Arc::new(DummyCacheInvalidator),
                ),
            );
            inserter.with_write_dispatcher(dispatcher)
        };
        let inserter = inserter_with(node_manager(false));
        let peer = flownode_peer();
        cache_test_flow(
            &inserter.table_flownode_set_cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, peer.clone())],
            },
        )
        .await;
        let mut info = new_test_table_info(1, "source", [1].into_iter());
        info.catalog_name = DEFAULT_CATALOG_NAME.to_string();
        info.schema_name = DEFAULT_SCHEMA_NAME.to_string();
        let table_infos = HashMap::from_iter([(1, Arc::new(info))]);
        let ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ));
        let make_request = || InstantAndNormalInsertRequests {
            normal_requests: timestamp_inserts(1, &[-1, 3]),
            instant_requests: RegionInsertRequests::default(),
            pending_keys: Default::default(),
        };

        // A persisted write marks the written timestamps dirty, without row payloads.
        let output = inserter
            .do_request(make_request(), &table_infos, &ctx)
            .await
            .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(2)));
        assert_eq!(2, datanode_rx.try_recv().unwrap());
        let (notified_peer, notified) =
            tokio::time::timeout(Duration::from_secs(5), flownode_rx.recv())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(peer.id, notified_peer.id);
        assert_eq!(1, notified.requests.len());
        assert_eq!(1, notified.requests[0].table_id);
        assert_eq!(vec![-1, 3], notified.requests[0].timestamps);
        assert!(notified.requests[0].time_ranges.is_empty());
        // Let the spawned notification publish its metrics before the next phase.
        settle_flow_budget(&inserter).await;

        // The same flow watches the failing inserter, so its rejected write would have a
        // marker to send if the acknowledgement were skipped.
        let failing = inserter_with(node_manager(true));
        cache_test_flow(
            &failing.table_flownode_set_cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, peer.clone())],
            },
        )
        .await;
        let error = failing
            .do_request(make_request(), &table_infos, &ctx)
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), StatusCode::Unexpected);
        assert_eq!(2, datanode_rx.try_recv().unwrap());
        settle_flow_budget(&failing).await;
        assert!(flownode_rx.try_recv().is_err());
    }

    /// Builds an inserter with the requested retry and storage acknowledgement behavior.
    async fn ack_test_inserter(
        kv_backend: &common_meta::kv_backend::KvBackendRef,
        max_retries: usize,
        reject_region: Option<u64>,
        reject_entries: Vec<Vec<(usize, common_meta::error::Error)>>,
        zero_ack: bool,
    ) -> (
        Inserter,
        mpsc::UnboundedReceiver<usize>,
        mpsc::UnboundedReceiver<(Peer, api::v1::flow::DirtyWindowRequests)>,
    ) {
        let partition_manager = create_partition_rule_manager(kv_backend.clone()).await;
        let (datanode_tx, datanode_rx) = mpsc::unbounded_channel();
        let (flownode_tx, flownode_rx) = mpsc::unbounded_channel();
        let node_manager = Arc::new(RecordingNodeManager {
            datanode_dispatch: datanode_tx,
            flownode_dispatch: flownode_tx,
            gates: Arc::new(std::sync::Mutex::new(HashMap::new())),
            fail_flownode: false,
            fail_datanode: false,
            reject_region,
            reject_entries: Arc::new(std::sync::Mutex::new(reject_entries.into_iter().collect())),
            zero_ack,
        });
        let inserter = Inserter::new(
            catalog::memory::MemoryCatalogManager::new(),
            partition_manager.clone(),
            node_manager.clone(),
            Arc::new(new_table_flownode_set_cache(
                String::new(),
                Cache::new(10),
                kv_backend.clone(),
            )),
            true,
        );
        let dispatcher = Arc::new(
            WriteDispatcher::new(node_manager, partition_manager).with_retry(
                WriteRetryOptions {
                    max_retries,
                    initial_backoff: Duration::ZERO,
                    max_backoff: Duration::ZERO,
                    ..Default::default()
                },
                inserter.catalog_manager.clone(),
                Arc::new(DummyCacheInvalidator),
            ),
        );
        (
            inserter.with_write_dispatcher(dispatcher),
            datanode_rx,
            flownode_rx,
        )
    }

    async fn settle_flow_budget(inserter: &Inserter) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while inserter
            .notification_pending_timestamps
            .load(Ordering::Relaxed)
            != 0
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the notification did not settle"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Drains a task's acknowledged markers into plain vectors for comparison.
    fn drained_markers(task: &FlowNotificationTask) -> Vec<(TableId, Vec<i64>)> {
        task.sink
            .take()
            .into_iter()
            .map(|(table_id, timestamps)| (table_id, timestamps.to_vec()))
            .collect()
    }

    #[tokio::test]
    async fn entry_identity_marks_only_acknowledged_entries() {
        let _guard = lock_notification_metrics().await;
        // Two entries of the SAME region in distinct windows: a region id cannot tell
        // them apart, entry identity must.
        let entries = || {
            vec![
                timestamp_insert(1, 1, &[10]),
                timestamp_insert(1, 1, &[70_000]),
            ]
        };
        let request = |entries: Vec<RegionInsertRequest>| InstantAndNormalInsertRequests {
            normal_requests: RegionInsertRequests { requests: entries },
            instant_requests: RegionInsertRequests::default(),
            pending_keys: Default::default(),
        };

        // Both stored: both windows are marked, in both modes.
        for confirmed in [false, true] {
            let kv_backend = prepare_mocked_backend().await;
            let (inserter, mut datanode_rx, mut flownode_rx) =
                ack_test_inserter(&kv_backend, 0, None, Vec::new(), false).await;
            let peer = flownode_peer();
            cache_test_flow(
                &inserter.table_flownode_set_cache,
                CreateFlow {
                    flow_id: 1,
                    source_table_ids: vec![1],
                    partition_to_peer_mapping: vec![(0, peer)],
                },
            )
            .await;
            let mut info = new_test_table_info(1, "source", [1].into_iter());
            info.catalog_name = DEFAULT_CATALOG_NAME.to_string();
            info.schema_name = DEFAULT_SCHEMA_NAME.to_string();
            let table_infos = HashMap::from_iter([(1, Arc::new(info))]);
            let ctx = Arc::new(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            ));
            let ctx = if confirmed {
                Arc::new(ctx.with_confirmed_writes())
            } else {
                ctx
            };
            inserter
                .do_request(request(entries()), &table_infos, &ctx)
                .await
                .unwrap();
            while datanode_rx.try_recv().is_ok() {}
            let (_, notified) = tokio::time::timeout(Duration::from_secs(5), flownode_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(1, notified.requests.len(), "confirmed={confirmed}");
            assert_eq!(1, notified.requests[0].table_id, "confirmed={confirmed}");
            assert_eq!(
                vec![10, 70_000],
                notified.requests[0].timestamps,
                "confirmed={confirmed}"
            );
            settle_flow_budget(&inserter).await;
        }

        // A rejected entry leaves only the other entry's window marked.
        for max_retries in [0, 1] {
            for confirmed in [false, true] {
                for reject in [0, 1] {
                    let kv_backend = prepare_mocked_backend().await;
                    let (inserter, mut datanode_rx, mut flownode_rx) = ack_test_inserter(
                        &kv_backend,
                        max_retries,
                        None,
                        vec![vec![(
                            reject,
                            if max_retries > 0 {
                                common_meta::error::Error::RetryLater {
                                    source: common_error::ext::BoxedError::new(
                                        common_meta::error::UnexpectedSnafu {
                                            err_msg: "test entry rejection".to_string(),
                                        }
                                        .build(),
                                    ),
                                    clean_poisons: false,
                                }
                            } else {
                                common_meta::error::UnexpectedSnafu {
                                    err_msg: "test entry rejection".to_string(),
                                }
                                .build()
                            },
                        )]],
                        false,
                    )
                    .await;
                    cache_test_flow(
                        &inserter.table_flownode_set_cache,
                        CreateFlow {
                            flow_id: 1,
                            source_table_ids: vec![1],
                            partition_to_peer_mapping: vec![(0, flownode_peer())],
                        },
                    )
                    .await;
                    let mut info = new_test_table_info(1, "source", [1].into_iter());
                    info.catalog_name = DEFAULT_CATALOG_NAME.to_string();
                    info.schema_name = DEFAULT_SCHEMA_NAME.to_string();
                    let table_infos = HashMap::from_iter([(1, Arc::new(info))]);
                    let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
                    ctx.set_write_progress(Arc::new(
                        session::write_progress::WriteProgress::default(),
                    ));
                    let ctx = Arc::new(ctx);
                    let progress = ctx.write_progress().cloned();
                    let ctx = if confirmed {
                        Arc::new(ctx.with_confirmed_writes())
                    } else {
                        ctx
                    };
                    let result = inserter
                        .do_request(request(entries()), &table_infos, &ctx)
                        .await;
                    // Without retries a confirmed write sends one request per entry, so the
                    // harness rejection (a payload index inside that single entry) removes the
                    // first entry. Retrying stores the rejection too, so both entries are then
                    // reported once each: no entry is marked twice.
                    let rejected = if confirmed && max_retries == 0 {
                        0
                    } else {
                        reject
                    };
                    let mut expected = vec![if rejected == 0 { 70_000 } else { 10 }];
                    if max_retries == 0 {
                        if confirmed {
                            let output = result.unwrap();
                            assert!(matches!(output.data, OutputData::AffectedRows(1)));
                            let progress = output.write_progress().await;
                            assert_eq!(progress.affected_rows, 1);
                            assert!(progress.error.is_some());
                        } else {
                            let error = result.unwrap_err();
                            assert_eq!(error.status_code(), StatusCode::Unexpected);
                            assert_eq!(progress.unwrap().written(), 1);
                        }
                    } else {
                        let output = result.unwrap();
                        assert!(matches!(output.data, OutputData::AffectedRows(2)));
                        if confirmed {
                            let progress = output.write_progress().await;
                            assert_eq!(progress.affected_rows, 2);
                            assert!(progress.error.is_none());
                        }
                        expected.push(if rejected == 0 { 10 } else { 70_000 });
                    }
                    while datanode_rx.try_recv().is_ok() {}
                    let (_, mut notified) =
                        tokio::time::timeout(Duration::from_secs(5), flownode_rx.recv())
                            .await
                            .unwrap()
                            .unwrap();
                    notified.requests[0]
                        .timestamps
                        .sort_unstable_by_key(|timestamp| *timestamp);
                    expected.sort_unstable();
                    assert_eq!(
                        expected, notified.requests[0].timestamps,
                        "confirmed={confirmed}, retries={max_retries}, reject={reject}"
                    );
                    settle_flow_budget(&inserter).await;
                }
            }
        }

        // Confirmed writes of one region each: only the region storage kept is marked.
        let kv_backend = prepare_mocked_backend().await;
        let (inserter, mut datanode_rx, mut flownode_rx) = ack_test_inserter(
            &kv_backend,
            0,
            Some(RegionId::new(1, 2).as_u64()),
            Vec::new(),
            false,
        )
        .await;
        cache_test_flow(
            &inserter.table_flownode_set_cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, flownode_peer())],
            },
        )
        .await;
        let mut info = new_test_table_info(1, "source", [1].into_iter());
        info.catalog_name = DEFAULT_CATALOG_NAME.to_string();
        info.schema_name = DEFAULT_SCHEMA_NAME.to_string();
        let table_infos = HashMap::from_iter([(1, Arc::new(info))]);
        let ctx = Arc::new(
            QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME).with_confirmed_writes(),
        );
        let output = inserter
            .do_request(
                request(vec![
                    timestamp_insert(1, 1, &[10]),
                    timestamp_insert(1, 2, &[70_000]),
                ]),
                &table_infos,
                &ctx,
            )
            .await
            .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(1)));
        while datanode_rx.try_recv().is_ok() {}
        let (_, notified) = tokio::time::timeout(Duration::from_secs(5), flownode_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(vec![10], notified.requests[0].timestamps);
        settle_flow_budget(&inserter).await;
    }

    #[tokio::test]
    async fn failed_write_notifies_nothing() {
        let _guard = lock_notification_metrics().await;
        let kv_backend = prepare_mocked_backend().await;
        let (inserter, _datanode_rx, mut flownode_rx) =
            ack_test_inserter(&kv_backend, 0, None, Vec::new(), true).await;
        cache_test_flow(
            &inserter.table_flownode_set_cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, flownode_peer())],
            },
        )
        .await;
        let mut info = new_test_table_info(1, "source", [1].into_iter());
        info.catalog_name = DEFAULT_CATALOG_NAME.to_string();
        info.schema_name = DEFAULT_SCHEMA_NAME.to_string();
        let table_infos = HashMap::from_iter([(1, Arc::new(info))]);
        let request = InstantAndNormalInsertRequests {
            normal_requests: timestamp_inserts(1, &[10]),
            instant_requests: RegionInsertRequests::default(),
            pending_keys: Default::default(),
        };

        for confirmed in [false, true] {
            let ctx = Arc::new(QueryContext::with(
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
            ));
            let ctx = if confirmed {
                Arc::new(ctx.with_confirmed_writes())
            } else {
                ctx
            };
            let result = inserter
                .do_request(request.clone(), &table_infos, &ctx)
                .await;
            if let Ok(output) = result {
                // Storage acknowledged no rows, so nothing is persisted or marked.
                assert!(
                    matches!(output.data, OutputData::AffectedRows(0)),
                    "confirmed={confirmed}"
                );
            }
            assert!(flownode_rx.try_recv().is_err(), "confirmed={confirmed}");
        }
    }

    #[tokio::test]
    async fn test_mixed_sparse_write_notifies_the_acknowledged_group() {
        use api::v1::helper::tag_column_schema;
        use datatypes::schema::{ColumnDefaultConstraint, Schema};

        let _guard = lock_notification_metrics().await;
        let kv_backend = prepare_mocked_backend().await;
        // Row inserts of an unpartitioned table are split to region 0.
        let rejected = RegionId::new(11, 0).as_u64();
        let (inserter, mut datanode_rx, mut flownode_rx) =
            ack_test_inserter(&kv_backend, 0, Some(rejected), Vec::new(), false).await;
        cache_test_flow(
            &inserter.table_flownode_set_cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![10, 11],
                partition_to_peer_mapping: vec![(0, flownode_peer())],
            },
        )
        .await;

        // A persisted sparse source and a dense table in one batch; the dense write is rejected.
        let mut sparse = new_test_table_info(10, "sparse", std::iter::empty());
        sparse.meta.engine = default_engine().into();
        sparse.meta.schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            ColumnSchema::new(
                DATA_SCHEMA_TSID_COLUMN_NAME,
                ConcreteDataType::uint64_datatype(),
                false,
            ),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true)
            .with_default_constraint(Some(ColumnDefaultConstraint::Function("now()".into())))
            .unwrap(),
        ]));
        sparse.meta.column_ids = vec![ReservedColumnId::table_id(), ReservedColumnId::tsid(), 2];
        sparse.meta.primary_key_indices = vec![0, 1];
        sparse.meta.partition_key_indices.clear();
        sparse.meta.options.extra_options.insert(
            store_api::metric_engine_consts::PRIMARY_KEY_ENCODING.into(),
            "sparse".into(),
        );
        let mut dense = new_test_table_info(11, "dense", std::iter::empty());
        dense.meta.engine = default_engine().into();
        dense.meta.partition_key_indices.clear();

        register_unpartitioned_table_route(&kv_backend, &sparse).await;
        register_table_route(&kv_backend, &dense, 0).await;
        let mut infos = HashMap::new();
        let mut requests = RowInsertRequests::default();
        for table in [sparse, dense] {
            infos.insert(table.table_id(), Arc::new(table));
        }
        requests.inserts.push(RowInsertRequest {
            table_name: "sparse".to_string(),
            rows: Some(Rows {
                schema: vec![
                    tag_column_schema(DATA_SCHEMA_TABLE_ID_COLUMN_NAME, ColumnDataType::Uint32),
                    tag_column_schema(DATA_SCHEMA_TSID_COLUMN_NAME, ColumnDataType::Uint64),
                ],
                rows: vec![Row {
                    values: vec![ValueData::U32Value(1).into(), ValueData::U64Value(2).into()],
                }],
            }),
        });
        requests.inserts.push(RowInsertRequest {
            table_name: "dense".to_string(),
            rows: Some(Rows {
                schema: vec![
                    field_column_schema("a", ColumnDataType::Int32),
                    time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
                ],
                rows: vec![Row {
                    values: vec![
                        ValueData::I32Value(1).into(),
                        ValueData::TimestampMillisecondValue(70_000).into(),
                    ],
                }],
            }),
        });

        let error = inserter
            .dispatch_direct_sparse_row_inserts(
                requests,
                infos,
                HashSet::new(),
                false,
                &QueryContext::arc(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), StatusCode::Unexpected, "{error}");
        // The sparse group was stored, so only its flow is marked.
        assert_eq!(1, datanode_rx.try_recv().unwrap());
        let (_, notified) = tokio::time::timeout(Duration::from_secs(5), flownode_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(1, notified.requests.len());
        assert_eq!(10, notified.requests[0].table_id);
        assert_eq!(1, notified.requests[0].timestamps.len());
        assert!(notified.requests[0].time_ranges.is_empty());
        settle_flow_budget(&inserter).await;
        assert!(flownode_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn dirty_marker_extracts_only_subscribed_tables() {
        let cache_backend = prepare_mocked_backend().await;
        let cache = Arc::new(new_table_flownode_set_cache(
            String::new(),
            Cache::new(10),
            cache_backend,
        ));
        cache_test_flow(
            &cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, flownode_peer())],
            },
        )
        .await;
        let requests = [timestamp_insert(1, 0, &[10]), timestamp_insert(2, 0, &[20])];
        let table_infos =
            HashMap::from_iter([(1, source_table_info(1)), (2, source_table_info(2))]);
        let task = FlowNotificationTask::new(
            &cache,
            table_infos,
            requests
                .iter()
                .map(|request| RegionId::from_u64(request.region_id).table_id()),
        )
        .await;
        assert_eq!(vec![1], task.subscribed_tables());
        // The unsubscribed table contributes no markers even though its rows are valid.
        for request in &requests {
            task.row_entry(request).acknowledge();
        }
        assert_eq!(vec![(1, vec![10])], drained_markers(&task));
    }

    #[tokio::test]
    async fn dirty_marker_rejects_non_timestamp_values() {
        use datatypes::schema::SchemaBuilder;

        let mut info = new_test_table_info(1, "source", [1].into_iter());
        info.meta.schema = Arc::new(
            SchemaBuilder::try_from_columns(vec![
                ColumnSchema::new("a", ConcreteDataType::int32_datatype(), true),
                ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
            ])
            .unwrap()
            .build()
            .unwrap(),
        );
        let rows = |value: Value| Rows {
            schema: vec![
                field_column_schema("a", ColumnDataType::Int32),
                time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
            ],
            rows: vec![Row {
                values: vec![ValueData::I32Value(1).into(), value],
            }],
        };
        // A list without its datatype extension must be a preparation error, not a panic.
        for value in [
            ValueData::ListValue(api::v1::ListValue { items: vec![] }).into(),
            ValueData::StringValue("not a timestamp".to_string()).into(),
            Value::default(),
        ] {
            let error = row_timestamps(&rows(value), &info.meta.schema).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("has a null or non-timestamp value"),
                "unexpected: {error}"
            );
        }
        assert_eq!(
            vec![42],
            row_timestamps(
                &rows(ValueData::TimestampMillisecondValue(42).into()),
                &info.meta.schema
            )
            .unwrap()
        );
    }

    #[tokio::test]
    async fn dirty_marker_reads_legacy_datetime_timestamps_as_microseconds() {
        let info = new_test_table_info(1, "source", [1].into_iter());
        // `Datetime` is the legacy microsecond timestamp a pre-upgrade peer can send.
        let rows = Rows {
            schema: vec![
                field_column_schema("a", ColumnDataType::Int32),
                time_index_column_schema("ts", ColumnDataType::Datetime),
            ],
            rows: vec![-1_000, 0, 42_000, 42_000]
                .into_iter()
                .map(|timestamp| Row {
                    values: vec![
                        ValueData::I32Value(1).into(),
                        ValueData::DatetimeValue(timestamp).into(),
                    ],
                })
                .collect(),
        };
        assert_eq!(
            vec![-1, 0, 42, 42],
            row_timestamps(&rows, &info.meta.schema).unwrap()
        );
    }

    #[tokio::test]
    async fn batch_eligibility_checks_flows_and_fails_closed() {
        let kv_backend = prepare_mocked_backend().await;
        let partition_manager = create_partition_rule_manager(kv_backend.clone()).await;
        let inserter_with_cache = |flow_cache| {
            Inserter::new(
                catalog::memory::MemoryCatalogManager::new(),
                partition_manager.clone(),
                Arc::new(MockDatanodeManager::new(NaiveDatanodeHandler)),
                flow_cache,
                true,
            )
        };

        // Subscribed flow source forces batching bypass.
        let subscribed_cache = Arc::new(new_table_flownode_set_cache(
            String::new(),
            Cache::new(32),
            kv_backend,
        ));
        assert!(
            !inserter_with_cache(subscribed_cache.clone())
                .any_table_has_flow(1..=4)
                .await
        );
        cache_test_flow(
            &subscribed_cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![2],
                partition_to_peer_mapping: vec![(0, flownode_peer())],
            },
        )
        .await;
        assert!(
            inserter_with_cache(subscribed_cache)
                .any_table_has_flow(1..=4)
                .await
        );

        // Lookup error fails closed and bypasses batching.
        let failing_cache = Arc::new(common_meta::cache::CacheContainer::new(
            "test_failing".into(),
            Cache::new(32),
            Arc::new(move |&id| {
                Box::pin(async move {
                    if id == 2 {
                        common_meta::error::UnexpectedSnafu { err_msg: "kv down" }.fail()
                    } else {
                        Ok(None)
                    }
                })
            }),
            common_meta::instruction::CacheIdent::table_id_key,
        ));
        assert!(
            inserter_with_cache(failing_cache)
                .any_table_has_flow(1..=4)
                .await
        );
    }

    #[tokio::test]
    async fn flow_notification_dropped_when_pending_exceeds_limit() {
        let _guard = lock_notification_metrics().await;
        let pending = Arc::new(AtomicU64::new(MAX_PENDING_NOTIFICATION_TIMESTAMPS as u64));
        let dropped_before = crate::metrics::DIST_MIRROR_DROPPED_ROW_COUNT.get();
        let gauge_before = crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get();
        let num_timestamps = 100;

        // The budget is already full, so nothing may be spawned for this notification.
        notify_flows(
            dirty_window_requests(&flownode_peer(), num_timestamps),
            Arc::new(MockDatanodeManager::new(NaiveDatanodeHandler)),
            pending.clone(),
        );

        assert_eq!(
            num_timestamps as u64,
            crate::metrics::DIST_MIRROR_DROPPED_ROW_COUNT.get() - dropped_before
        );
        // The dropped notification must not leak its reservation.
        assert_eq!(
            MAX_PENDING_NOTIFICATION_TIMESTAMPS as u64,
            pending.load(Ordering::Relaxed)
        );
        // The reservation taken before the limit check is released again, so the
        // gauge nets out and keeps matching the pending budget.
        assert_eq!(
            gauge_before,
            crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get(),
            "a dropped notification must not change the pending gauge"
        );
    }

    /// A source table mapped to several flownodes clones its markers per peer,
    /// so the reservation must cover every clone and each spawned task must hand
    /// back exactly its own share; otherwise the shared budget drifts.
    #[tokio::test]
    async fn flow_notification_reserves_and_releases_per_peer_shares() {
        let _guard = lock_notification_metrics().await;
        let per_peer_rows = 10;
        let total_rows = (2 * per_peer_rows) as u64;
        // Exactly enough room for the whole batch, cloned rows included.
        let start = MAX_PENDING_NOTIFICATION_TIMESTAMPS as u64 - total_rows;
        let pending = Arc::new(AtomicU64::new(start));
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let node_manager = Arc::new(MockFlownodeManager::new(GatedFlownodeHandler {
            gate: gate.clone(),
        }));

        let mut requests = dirty_window_requests(&flownode_peer(), per_peer_rows);
        requests.extend(dirty_window_requests(
            &Peer {
                id: 2,
                addr: "127.0.0.1:4002".to_string(),
            },
            per_peer_rows,
        ));

        let gauge_before = crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get();
        notify_flows(requests, node_manager, pending.clone());

        // Both per-peer payloads are counted, so the budget is exactly full
        // instead of over-reserved by the duplicated markers.
        assert_eq!(
            MAX_PENDING_NOTIFICATION_TIMESTAMPS as u64,
            pending.load(Ordering::Relaxed)
        );

        // Let both tasks finish and check that the budget lands back on its
        // starting value: over-releasing a shared reservation would saturate it.
        // The gauge is checked too because `release_notification_pending_timestamps` moves
        // the budget before the gauge; exiting on the budget alone could leak a
        // pending `gauge.sub` into the next test holding the metrics lock.
        gate.add_permits(2);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while pending.load(Ordering::Relaxed) != start
            || crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get() != gauge_before
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the notification tasks must release exactly their own shares"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    #[tokio::test]
    async fn flow_notification_fast_peer_releases_only_its_share_before_drop() {
        let _guard = lock_notification_metrics().await;
        let peer1 = flownode_peer();
        let peer2 = Peer {
            id: 2,
            addr: "127.0.0.1:4002".to_string(),
        };
        let gate1 = Arc::new(tokio::sync::Semaphore::new(0));
        let gate2 = Arc::new(tokio::sync::Semaphore::new(0));
        let gates = Arc::new(std::sync::Mutex::new(HashMap::from_iter([
            (peer1.id, gate1.clone()),
            (peer2.id, gate2.clone()),
        ])));
        let (datanode_tx, _datanode_rx) = tokio::sync::mpsc::unbounded_channel();
        let (flownode_tx, mut flownode_rx) = tokio::sync::mpsc::unbounded_channel();
        let node_manager = Arc::new(RecordingNodeManager {
            datanode_dispatch: datanode_tx,
            flownode_dispatch: flownode_tx,
            gates,
            fail_flownode: false,
            fail_datanode: false,
            reject_region: None,
            reject_entries: Arc::new(std::sync::Mutex::new(Default::default())),
            zero_ack: false,
        });
        let pending = Arc::new(AtomicU64::new(
            MAX_PENDING_NOTIFICATION_TIMESTAMPS as u64 - 20,
        ));
        let gauge_before = crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get();
        let mut requests = dirty_window_requests(&peer1, 10);
        requests.extend(dirty_window_requests(&peer2, 10));
        notify_flows(requests, node_manager.clone(), pending.clone());
        let (first, _) = tokio::time::timeout(Duration::from_secs(10), flownode_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let (second, _) = tokio::time::timeout(Duration::from_secs(10), flownode_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(first.id, second.id);
        let fast_gate = if first.id == peer1.id {
            gate1.clone()
        } else {
            gate2.clone()
        };
        let slow_gate = if first.id == peer1.id {
            gate2.clone()
        } else {
            gate1.clone()
        };
        fast_gate.add_permits(1);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while pending.load(Ordering::Relaxed) != MAX_PENDING_NOTIFICATION_TIMESTAMPS as u64 - 10 {
            assert!(
                std::time::Instant::now() < deadline,
                "fast peer did not release"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let dropped_before = crate::metrics::DIST_MIRROR_DROPPED_ROW_COUNT.get();
        notify_flows(
            dirty_window_requests(&peer1, 11),
            node_manager,
            pending.clone(),
        );
        assert_eq!(
            crate::metrics::DIST_MIRROR_DROPPED_ROW_COUNT.get(),
            dropped_before + 11
        );
        assert!(flownode_rx.try_recv().is_err());
        slow_gate.add_permits(1);
        while pending.load(Ordering::Relaxed) != MAX_PENDING_NOTIFICATION_TIMESTAMPS as u64 - 20
            || crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get() != gauge_before
        {
            assert!(
                std::time::Instant::now() < deadline,
                "slow peer did not release"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[tokio::test]
    async fn flow_notification_failure_releases_budget_and_gauge() {
        let _guard = lock_notification_metrics().await;
        let (datanode_tx, _datanode_rx) = tokio::sync::mpsc::unbounded_channel();
        let (flownode_tx, mut flownode_rx) = tokio::sync::mpsc::unbounded_channel();
        let node_manager = Arc::new(RecordingNodeManager {
            datanode_dispatch: datanode_tx,
            flownode_dispatch: flownode_tx,
            gates: Arc::new(std::sync::Mutex::new(HashMap::new())),
            fail_flownode: true,
            fail_datanode: false,
            reject_region: None,
            reject_entries: Arc::new(std::sync::Mutex::new(Default::default())),
            zero_ack: false,
        });
        let pending = Arc::new(AtomicU64::new(0));
        let gauge_before = crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get();
        notify_flows(
            dirty_window_requests(&flownode_peer(), 5),
            node_manager,
            pending.clone(),
        );
        let (peer, _) = tokio::time::timeout(Duration::from_secs(10), flownode_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(peer.id, flownode_peer().id);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while pending.load(Ordering::Relaxed) != 0
            || crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get() != gauge_before
        {
            assert!(
                std::time::Instant::now() < deadline,
                "failed task leaked reservation"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[tokio::test]
    async fn flow_notification_pending_counter_consistent() {
        let _guard = lock_notification_metrics().await;
        let pending = Arc::new(AtomicU64::new(0));
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let node_manager = Arc::new(MockFlownodeManager::new(GatedFlownodeHandler {
            gate: gate.clone(),
        }));

        // A notification without markers short-circuits and leaves the budget untouched.
        let gauge_before = crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get();
        notify_flows(HashMap::new(), node_manager.clone(), pending.clone());
        assert_eq!(0, pending.load(Ordering::Relaxed));
        assert_eq!(
            gauge_before,
            crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get(),
            "an empty batch must not touch the pending gauge"
        );

        let dropped_before = crate::metrics::DIST_MIRROR_DROPPED_ROW_COUNT.get();
        let num_rows = 7;

        notify_flows(
            dirty_window_requests(&flownode_peer(), num_rows),
            node_manager,
            pending.clone(),
        );

        // The spawned task is still waiting on the gated flownode, so the
        // reservation made by `detach` is the value observable here.
        assert_eq!(num_rows as u64, pending.load(Ordering::Relaxed));
        assert_eq!(
            num_rows as i64,
            crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get() - gauge_before,
            "the pending gauge must track the pending timestamps"
        );
        assert_eq!(
            dropped_before,
            crate::metrics::DIST_MIRROR_DROPPED_ROW_COUNT.get(),
            "a batch within the limit must not be counted as dropped"
        );

        // Release the in-flight task and wait for it to hand its reservation
        // back, so no task is left holding the shared metrics after this test.
        gate.add_permits(1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while pending.load(Ordering::Relaxed) != 0
            || crate::metrics::DIST_MIRROR_PENDING_ROW_COUNT.get() != gauge_before
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the notification task did not release its pending reservation"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    #[test]
    fn notification_logs_are_rate_limited() {
        let log = Arc::new(NotificationLog::new());
        assert_eq!(Some(1), log.claim_report(1_000));
        assert_eq!(None, log.claim_report(1_500));
        assert_eq!(None, log.claim_report(10_999));
        assert_eq!(Some(3), log.claim_report(11_000));
        assert_eq!(None, log.claim_report(11_001));
        assert_eq!(Some(2), log.claim_report(21_000));

        let concurrent = Arc::new(NotificationLog::new());
        assert_eq!(Some(1), concurrent.claim_report(50_000));
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let threads = (0..8)
            .map(|_| {
                let log = concurrent.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    log.claim_report(60_000)
                })
            })
            .collect::<Vec<_>>();
        let winners = threads
            .into_iter()
            .filter_map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(winners.len(), 1);
        assert!(concurrent.events.swap(0, Ordering::Relaxed) + winners[0] == 8);
    }

    async fn recording_inserter(
        kv_backend: &common_meta::kv_backend::KvBackendRef,
    ) -> (
        Inserter,
        mpsc::UnboundedReceiver<usize>,
        mpsc::UnboundedReceiver<(Peer, api::v1::flow::DirtyWindowRequests)>,
    ) {
        let partition_manager = create_partition_rule_manager(kv_backend.clone()).await;
        let (datanode_tx, datanode_rx) = mpsc::unbounded_channel();
        let (flownode_tx, flownode_rx) = mpsc::unbounded_channel();
        let node_manager = Arc::new(RecordingNodeManager {
            datanode_dispatch: datanode_tx,
            flownode_dispatch: flownode_tx,
            gates: Arc::new(std::sync::Mutex::new(HashMap::new())),
            fail_flownode: false,
            fail_datanode: false,
            reject_region: None,
            reject_entries: Arc::new(std::sync::Mutex::new(Default::default())),
            zero_ack: false,
        });
        let inserter = Inserter::new(
            catalog::memory::MemoryCatalogManager::new(),
            partition_manager,
            node_manager,
            Arc::new(new_table_flownode_set_cache(
                String::new(),
                Cache::new(10),
                kv_backend.clone(),
            )),
            true,
        );
        cache_test_flow(
            &inserter.table_flownode_set_cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![10, 11],
                partition_to_peer_mapping: vec![(0, flownode_peer())],
            },
        )
        .await;
        (inserter, datanode_rx, flownode_rx)
    }

    #[tokio::test]
    async fn test_mixed_sparse_write_marks_only_the_persisted_source() {
        use api::v1::helper::tag_column_schema;
        use common_time::ttl::TimeToLive;
        use datatypes::schema::{ColumnDefaultConstraint, Schema};

        let _guard = lock_notification_metrics().await;
        let kv_backend = prepare_mocked_backend().await;
        let (inserter, mut datanode_rx, mut flownode_rx) = recording_inserter(&kv_backend).await;
        let mut stored = new_test_table_info(10, "stored", std::iter::empty());
        stored.meta.engine = default_engine().into();
        stored.meta.schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            ColumnSchema::new(
                DATA_SCHEMA_TSID_COLUMN_NAME,
                ConcreteDataType::uint64_datatype(),
                false,
            ),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true)
            .with_default_constraint(Some(ColumnDefaultConstraint::Function("now()".into())))
            .unwrap(),
        ]));
        stored.meta.column_ids = vec![ReservedColumnId::table_id(), ReservedColumnId::tsid(), 2];
        stored.meta.primary_key_indices = vec![0, 1];
        stored.meta.partition_key_indices.clear();
        let mut instant = stored.clone();
        instant.ident.table_id = 11;
        instant.name = "instant".into();
        instant.meta.options.ttl = Some(TimeToLive::Instant);
        stored.meta.options.extra_options.insert(
            store_api::metric_engine_consts::PRIMARY_KEY_ENCODING.into(),
            "sparse".into(),
        );
        let mut infos = HashMap::new();
        let mut requests = RowInsertRequests::default();
        for table in [stored, instant] {
            register_unpartitioned_table_route(&kv_backend, &table).await;
            requests.inserts.push(RowInsertRequest {
                table_name: table.name.clone(),
                rows: Some(Rows {
                    schema: vec![
                        tag_column_schema(DATA_SCHEMA_TABLE_ID_COLUMN_NAME, ColumnDataType::Uint32),
                        tag_column_schema(DATA_SCHEMA_TSID_COLUMN_NAME, ColumnDataType::Uint64),
                    ],
                    rows: vec![Row {
                        values: vec![ValueData::U32Value(1).into(), ValueData::U64Value(2).into()],
                    }],
                }),
            });
            infos.insert(table.table_id(), Arc::new(table));
        }
        let output = inserter
            .dispatch_direct_sparse_row_inserts(
                requests,
                infos,
                HashSet::new(),
                false,
                &QueryContext::arc(),
            )
            .await
            .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(1)));
        assert_eq!(datanode_rx.try_recv().unwrap(), 1);
        let (_, notified) = tokio::time::timeout(Duration::from_secs(5), flownode_rx.recv())
            .await
            .unwrap()
            .unwrap();
        // The instant table is discarded instead of stored, so only the persisted
        // sparse source is marked dirty, with the impure default filled before it.
        assert_eq!(1, notified.requests.len());
        let marker = &notified.requests[0];
        assert_eq!(10, marker.table_id);
        assert_eq!(1, marker.timestamps.len());
        assert!(marker.time_ranges.is_empty());
        drop(inserter);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), flownode_rx.recv())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_exemplar_dirty_marker_and_instant_ttl_bypass() {
        let _guard = lock_notification_metrics().await;
        let kv_backend = prepare_mocked_backend().await;
        let (inserter, mut datanode_rx, mut flownode_rx) = recording_inserter(&kv_backend).await;
        let inserter = inserter.with_pending_rows_batcher(Some(Arc::new(UnexpectedBatcher {
            allow_acquire: false,
        })));

        let make_exemplar_table = |id: TableId, instant: bool| {
            test_exemplar_table_info(
                id,
                DEFAULT_CATALOG_NAME,
                DEFAULT_SCHEMA_NAME,
                &["job"],
                instant,
            )
        };

        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        ctx.set_batching_enabled(true);
        let ctx = Arc::new(ctx);
        let resolved = HashMap::from_iter([("cpu".to_string(), 100)]);
        let batch = |tag: &str| {
            ExemplarBatch::try_new(vec![Exemplar {
                metric: "cpu".into(),
                series_labels: BTreeMap::from([(tag.into(), "api".into())]).into(),
                timestamp: 1_000,
                value: 1.5,
                labels: BTreeMap::from([("trace_id".into(), "abc".into())]),
            }])
            .unwrap()
        };

        // An unreconciled destination rejects the same missing tag with and without a Flow.
        for id in [11, 12] {
            let error = inserter
                .execute_exemplar_write(
                    batch("host"),
                    &resolved,
                    make_exemplar_table(id, true),
                    true,
                    ctx.clone(),
                )
                .await
                .unwrap_err();
            assert!(error.to_string().contains("is missing tag host"), "{error}");
        }
        assert!(flownode_rx.try_recv().is_err());

        // A persisted subscribed exemplar table bypasses the batcher, marks its
        // timestamps dirty, and writes the datanode.
        let normal_dest = make_exemplar_table(10, false);
        register_unpartitioned_table_route(&kv_backend, &normal_dest).await;
        let output = inserter
            .execute_exemplar_write(batch("job"), &resolved, normal_dest, false, ctx.clone())
            .await
            .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(1)));
        assert_eq!(datanode_rx.try_recv().unwrap(), 1);
        let (_, notified) =
            tokio::time::timeout(std::time::Duration::from_secs(5), flownode_rx.recv())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(1, notified.requests.len());
        assert_eq!(10, notified.requests[0].table_id);
        assert_eq!(vec![1_000], notified.requests[0].timestamps);
        assert!(notified.requests[0].time_ranges.is_empty());

        // An instant-TTL exemplar table skips datanode storage and is never notified.
        let instant_dest = make_exemplar_table(11, true);
        register_unpartitioned_table_route(&kv_backend, &instant_dest).await;
        let output = inserter
            .execute_exemplar_write(batch("job"), &resolved, instant_dest, true, ctx)
            .await
            .unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(0)));
        assert!(datanode_rx.try_recv().is_err());
        assert!(flownode_rx.try_recv().is_err());

        drop(inserter);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), flownode_rx.recv())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[derive(Default)]
    pub(crate) struct RecordingDdlProcedureExecutor {
        on_create: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
        logical_winners: std::sync::Mutex<HashMap<String, TableRef>>,
        catalog: Option<Arc<catalog::memory::MemoryCatalogManager>>,
        requests: std::sync::Mutex<Vec<common_meta::rpc::ddl::SubmitDdlTaskRequest>>,
    }

    #[async_trait::async_trait]
    impl common_meta::procedure_executor::ProcedureExecutor for RecordingDdlProcedureExecutor {
        async fn submit_ddl_task(
            &self,
            _ctx: common_meta::procedure_executor::ExecutorContext,
            request: common_meta::rpc::ddl::SubmitDdlTaskRequest,
        ) -> common_meta::error::Result<common_meta::rpc::ddl::SubmitDdlTaskResponse> {
            let table_ids = match &request.task {
                common_meta::rpc::ddl::DdlTask::CreateTable(_) => {
                    let hook = self.on_create.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                    vec![50]
                }
                common_meta::rpc::ddl::DdlTask::CreateLogicalTables(tasks) => tasks
                    .iter()
                    .map(|task| {
                        let table = self
                            .logical_winners
                            .lock()
                            .unwrap()
                            .remove(&task.create_table.table_name)
                            .unwrap();
                        let info = table.table_info();
                        self.catalog
                            .as_ref()
                            .unwrap()
                            .register_table_sync(catalog::RegisterTableRequest {
                                catalog: info.catalog_name.clone(),
                                schema: info.schema_name.clone(),
                                table_name: info.name.clone(),
                                table_id: info.table_id(),
                                table,
                            })
                            .unwrap();
                        info.table_id()
                    })
                    .collect(),
                _ => Vec::new(),
            };
            self.requests.lock().unwrap().push(request);
            Ok(common_meta::rpc::ddl::SubmitDdlTaskResponse {
                table_ids,
                ..Default::default()
            })
        }

        async fn migrate_region(
            &self,
            _ctx: &common_meta::procedure_executor::ExecutorContext,
            _request: common_meta::rpc::procedure::MigrateRegionRequest,
        ) -> common_meta::error::Result<common_meta::rpc::procedure::MigrateRegionResponse>
        {
            unimplemented!()
        }

        async fn reconcile(
            &self,
            _ctx: &common_meta::procedure_executor::ExecutorContext,
            _request: api::v1::meta::ReconcileRequest,
        ) -> common_meta::error::Result<api::v1::meta::ReconcileResponse> {
            unimplemented!()
        }

        async fn query_procedure_state(
            &self,
            _ctx: &common_meta::procedure_executor::ExecutorContext,
            _pid: &str,
        ) -> common_meta::error::Result<common_meta::rpc::procedure::ProcedureStateResponse>
        {
            unimplemented!()
        }

        async fn list_procedures(
            &self,
            _ctx: &common_meta::procedure_executor::ExecutorContext,
        ) -> common_meta::error::Result<api::v1::meta::ProcedureDetailResponse> {
            unimplemented!()
        }
    }

    pub(crate) async fn make_ddl_test_harness(
        tables: &[&TableRef],
        auto_create_table: bool,
    ) -> (
        Arc<Inserter>,
        StatementExecutor,
        Arc<RecordingDdlProcedureExecutor>,
        Arc<catalog::memory::MemoryCatalogManager>,
        common_meta::kv_backend::KvBackendRef,
    ) {
        make_ddl_test_harness_with_node_manager(
            tables,
            auto_create_table,
            Arc::new(MockDatanodeManager::new(NaiveDatanodeHandler)),
        )
        .await
    }

    async fn make_ddl_test_harness_with_node_manager(
        tables: &[&TableRef],
        auto_create_table: bool,
        node_manager: common_meta::node_manager::NodeManagerRef,
    ) -> (
        Arc<Inserter>,
        StatementExecutor,
        Arc<RecordingDdlProcedureExecutor>,
        Arc<catalog::memory::MemoryCatalogManager>,
        common_meta::kv_backend::KvBackendRef,
    ) {
        let catalog = catalog::memory::MemoryCatalogManager::with_default_setup();
        for table in tables {
            let info = table.table_info();
            catalog
                .register_table_sync(catalog::RegisterTableRequest {
                    catalog: info.catalog_name.clone(),
                    schema: info.schema_name.clone(),
                    table_name: info.name.clone(),
                    table_id: info.table_id(),
                    table: (*table).clone(),
                })
                .unwrap();
        }
        let kv_backend = prepare_mocked_backend().await;
        let partition_manager = create_partition_rule_manager(kv_backend.clone()).await;
        let inserter = Arc::new(Inserter::new(
            catalog.clone(),
            partition_manager.clone(),
            node_manager,
            Arc::new(new_table_flownode_set_cache(
                String::new(),
                Cache::new(100),
                kv_backend.clone(),
            )),
            auto_create_table,
        ));
        let query_engine = query::QueryEngineFactory::new(
            catalog.clone(),
            None,
            None,
            None,
            None,
            false,
            query::options::QueryOptions::default(),
        )
        .query_engine();
        let procedure_executor = Arc::new(RecordingDdlProcedureExecutor {
            catalog: Some(catalog.clone()),
            ..Default::default()
        });
        let statement_executor = StatementExecutor::new(
            catalog.clone(),
            query_engine,
            procedure_executor.clone(),
            kv_backend.clone(),
            Arc::new(DummyCacheInvalidator),
            inserter.clone(),
            partition_manager,
            None,
            "127.0.0.1:4001".to_string(),
            common_datasource::object_store::LocalFileAccess::default(),
            common_datasource::object_store::RemoteStorageAccess::unrestricted(),
        );
        (
            inserter,
            statement_executor,
            procedure_executor,
            catalog,
            kv_backend,
        )
    }

    #[tokio::test]
    async fn test_mixed_case_sst_format_in_create_expr() {
        let (_, executor, ddl, _, _) = make_ddl_test_harness(&[], false).await;
        let name = TableReference::full(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "phy");
        let mut expr =
            build_metric_physical_create_table_expr(&name, TimeUnit::Millisecond, true).unwrap();
        expr.table_options = std::collections::HashMap::from([
            ("PHYSICAL_METRIC_TABLE".to_string(), "true".to_string()),
            ("SST_FORMAT".to_string(), "Narthex".to_string()),
            ("METRIC_TABLE_PARTITIONS".to_string(), "4".to_string()),
        ]);

        let table = executor
            .create_table_inner(&mut expr, None, QueryContext::arc(), TriggerReason::Manual)
            .await
            .unwrap();
        assert!(table.table_info().meta.options.is_narthex_physical_table());
        let requests = ddl.requests.lock().unwrap();
        let common_meta::rpc::ddl::DdlTask::CreateTable(task) = &requests[0].task else {
            panic!("expected a create table task");
        };
        assert_eq!(task.create_table.table_options[SST_FORMAT_KEY], "narthex");
        assert!(!task.create_table.table_options.contains_key("SST_FORMAT"));
        assert_eq!(task.partitions.len(), 4);
        assert!(
            !task
                .create_table
                .table_options
                .contains_key(table::requests::METRIC_TABLE_PARTITIONS_KEY)
        );
        assert!(
            !task
                .create_table
                .table_options
                .contains_key("METRIC_TABLE_PARTITIONS")
        );
    }

    #[tokio::test]
    async fn test_create_table_like_skips_legacy_mixed_case_ttl_option() {
        let (_, executor, _, _, _) = make_ddl_test_harness(&[], false).await;
        let src = make_custom_table_ref_with_options(
            1024,
            DEFAULT_SCHEMA_NAME,
            "legacy_src",
            common_catalog::consts::MITO_ENGINE,
            "ts",
            TimeUnit::Millisecond,
            &[("v", ConcreteDataType::int32_datatype())],
            &[],
            &[("TTL", "instant"), ("Extension.Key", "KeepCase")],
        );
        let mut create_stmt = query::sql::create_table_stmt(&src.table_info(), None, '"').unwrap();
        create_stmt.name = sql::ast::ObjectName(vec![sql::ast::ObjectNamePart::Identifier(
            sql::ast::Ident::new("legacy_dst"),
        )]);
        let ctx = QueryContext::arc();
        let mut create_expr = crate::expr_helper::create_to_expr(&create_stmt, &ctx).unwrap();
        let dst = executor
            .create_table_inner(&mut create_expr, None, ctx, TriggerReason::Manual)
            .await
            .unwrap();
        let dst_info = dst.table_info();
        assert!(!dst_info.is_ttl_instant_table());
        assert_eq!(dst_info.meta.options.ttl, None);
        assert!(!dst_info.meta.options.extra_options.contains_key("TTL"));
        assert_eq!(
            dst_info
                .meta
                .options
                .extra_options
                .get("Extension.Key")
                .map(String::as_str),
            Some("KeepCase")
        );
    }

    #[tokio::test]
    async fn test_legacy_mixed_case_schema_options_not_inherited_as_storage_options() {
        let (_, executor, _, _, kv_backend) = make_ddl_test_harness(&[], false).await;
        let schema_name = "legacy_schema_opts";
        let schema_manager = common_meta::key::schema_name::SchemaManager::new(kv_backend);
        schema_manager
            .create(
                common_meta::key::schema_name::SchemaNameKey::new(
                    DEFAULT_CATALOG_NAME,
                    schema_name,
                ),
                Some(common_meta::key::schema_name::SchemaNameValue {
                    ttl: None,
                    extra_options: std::collections::BTreeMap::from([
                        ("TTL".to_string(), "instant".to_string()),
                        ("COMPACTION.TYPE".to_string(), "twcs".to_string()),
                        ("INGEST_ROWS_RATE_LIMIT".to_string(), "100".to_string()),
                        ("append_mode".to_string(), "true".to_string()),
                        ("Extension.Key".to_string(), "KeepCase".to_string()),
                    ]),
                    create_procedure_id: None,
                }),
                false,
            )
            .await
            .unwrap();

        let parse_create = |sql: &str| match sql::parser::ParserContext::create_with_dialect(
            sql,
            &sql::dialect::GreptimeDbDialect {},
            sql::parser::ParseOptions::default(),
        )
        .unwrap()
        .remove(0)
        {
            sql::statements::statement::Statement::CreateTable(stmt) => stmt,
            other => panic!("expected CreateTable, got {other:?}"),
        };

        let table = executor
            .create_table(
                parse_create(&format!(
                    "CREATE TABLE {schema_name}.t_plain (ts TIMESTAMP TIME INDEX, v INT)"
                )),
                QueryContext::arc(),
            )
            .await
            .unwrap();
        let info = table.table_info();
        assert!(!info.is_ttl_instant_table());
        assert_eq!(info.meta.options.ttl, None);
        assert!(!info.meta.options.extra_options.contains_key("TTL"));
        assert!(!info.meta.options.extra_options.contains_key("ttl"));
        assert!(
            !info
                .meta
                .options
                .extra_options
                .contains_key("compaction.type")
        );
        assert!(
            !info
                .meta
                .options
                .extra_options
                .contains_key("ingest_rows_rate_limit")
        );
        assert_eq!(
            info.meta
                .options
                .extra_options
                .get("append_mode")
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            info.meta
                .options
                .extra_options
                .get("Extension.Key")
                .map(String::as_str),
            Some("KeepCase")
        );

        let table_explicit = executor
            .create_table(
                parse_create(&format!(
                    "CREATE TABLE {schema_name}.t_explicit (ts TIMESTAMP TIME INDEX, v INT) WITH (ttl = '7d')"
                )),
                QueryContext::arc(),
            )
            .await
            .unwrap();
        assert_eq!(
            table_explicit.table_info().meta.options.ttl,
            Some(common_time::TimeToLive::from_humantime_or_str("7d").unwrap())
        );
    }

    #[tokio::test]
    async fn test_auto_create_inherits_database_options() {
        let (_, executor, _, _, kv_backend) = make_ddl_test_harness(&[], false).await;
        let schema_name = "auto_create_schema_opts";
        let schema_manager = common_meta::key::schema_name::SchemaManager::new(kv_backend);
        schema_manager
            .create(
                common_meta::key::schema_name::SchemaNameKey::new(
                    DEFAULT_CATALOG_NAME,
                    schema_name,
                ),
                Some(common_meta::key::schema_name::SchemaNameValue {
                    ttl: None,
                    extra_options: std::collections::BTreeMap::from([
                        ("append_mode".to_string(), "true".to_string()),
                        ("skip_wal".to_string(), "true".to_string()),
                        ("COMPACTION.TYPE".to_string(), "twcs".to_string()),
                        ("INGEST_ROWS_RATE_LIMIT".to_string(), "100".to_string()),
                        ("Extension.Key".to_string(), "KeepCase".to_string()),
                    ]),
                    create_procedure_id: None,
                }),
                false,
            )
            .await
            .unwrap();

        let ctx = Arc::new(
            session::context::QueryContextBuilder::default()
                .current_catalog(DEFAULT_CATALOG_NAME.to_string())
                .current_schema(schema_name.to_string())
                .build(),
        );
        let schema_cols = vec![
            api::v1::ColumnSchema {
                column_name: "ts".to_string(),
                datatype: api::v1::ColumnDataType::TimestampMillisecond as i32,
                semantic_type: api::v1::SemanticType::Timestamp as i32,
                ..Default::default()
            },
            api::v1::ColumnSchema {
                column_name: "v".to_string(),
                datatype: api::v1::ColumnDataType::Int32 as i32,
                semantic_type: api::v1::SemanticType::Field as i32,
                ..Default::default()
            },
        ];
        let mut expr = build_create_table_expr(
            &TableReference::full(DEFAULT_CATALOG_NAME, schema_name, "t_proto"),
            &schema_cols,
            common_catalog::consts::MITO_ENGINE,
        )
        .unwrap();
        fill_table_options_for_create(
            &mut expr.table_options,
            &AutoCreateTableType::Physical,
            &ctx,
        );
        let table = executor
            .create_table_inner(&mut expr, None, ctx.clone(), TriggerReason::AutoCreate)
            .await
            .unwrap();
        let opts = &table.table_info().meta.options.extra_options;
        assert_eq!(opts.get("append_mode").map(String::as_str), Some("true"));
        assert_eq!(opts.get("skip_wal").map(String::as_str), Some("true"));
        assert_eq!(
            opts.get("Extension.Key").map(String::as_str),
            Some("KeepCase")
        );
        assert!(!opts.contains_key("compaction.type"));
        assert!(!opts.contains_key("ingest_rows_rate_limit"));

        // Reconciling LastNonNull against an append_mode=true database avoids merge_mode conflict.
        let schema_opts = executor
            .get_schema_options(DEFAULT_CATALOG_NAME, schema_name)
            .await
            .unwrap()
            .unwrap();
        let mut last_nn_opts = std::collections::HashMap::new();
        fill_table_options_for_create(&mut last_nn_opts, &AutoCreateTableType::LastNonNull, &ctx);
        reconcile_auto_create_schema_options(
            &mut last_nn_opts,
            &AutoCreateTableType::LastNonNull,
            &ctx,
            &schema_opts,
        );
        StatementExecutor::inherit_schema_table_options(&mut last_nn_opts, &schema_opts);
        assert_eq!(
            last_nn_opts.get(APPEND_MODE_KEY).map(String::as_str),
            Some("true")
        );
        assert_eq!(
            last_nn_opts.get(MERGE_MODE_KEY).map(String::as_str),
            Some("last_row")
        );

        let mut merge_only = schema_opts.clone();
        merge_only.extra_options.remove(APPEND_MODE_KEY);
        merge_only
            .extra_options
            .insert(MERGE_MODE_KEY.to_string(), "last_row".to_string());
        let mut last_nn_opts = std::collections::HashMap::new();
        fill_table_options_for_create(&mut last_nn_opts, &AutoCreateTableType::LastNonNull, &ctx);
        reconcile_auto_create_schema_options(
            &mut last_nn_opts,
            &AutoCreateTableType::LastNonNull,
            &ctx,
            &merge_only,
        );
        StatementExecutor::inherit_schema_table_options(&mut last_nn_opts, &merge_only);
        assert_eq!(
            last_nn_opts.get(MERGE_MODE_KEY).map(String::as_str),
            Some("last_row")
        );

        // Reconciling Log against a merge_mode=last_non_null database avoids append_mode conflict.
        let merge_schema = common_meta::key::schema_name::SchemaNameValue {
            ttl: None,
            extra_options: std::collections::BTreeMap::from([(
                MERGE_MODE_KEY.to_string(),
                "last_non_null".to_string(),
            )]),
            create_procedure_id: None,
        };
        let mut log_opts = std::collections::HashMap::new();
        fill_table_options_for_create(&mut log_opts, &AutoCreateTableType::Log, &ctx);
        reconcile_auto_create_schema_options(
            &mut log_opts,
            &AutoCreateTableType::Log,
            &ctx,
            &merge_schema,
        );
        assert_eq!(
            log_opts.get(APPEND_MODE_KEY).map(String::as_str),
            Some("true")
        );
        assert_eq!(
            log_opts.get(MERGE_MODE_KEY).map(String::as_str),
            Some("last_row")
        );

        // End-to-end single-snapshot path across auto-create types with conflicting DB defaults and ctx hints.
        let merge_schema_name = "auto_create_merge_opts";
        schema_manager
            .create(
                common_meta::key::schema_name::SchemaNameKey::new(
                    DEFAULT_CATALOG_NAME,
                    merge_schema_name,
                ),
                Some(merge_schema.clone()),
                false,
            )
            .await
            .unwrap();
        let make_ctx = |schema: &str, exts: &[(&str, &str)]| {
            let mut builder = session::context::QueryContextBuilder::default()
                .current_catalog(DEFAULT_CATALOG_NAME.to_string())
                .current_schema(schema.to_string());
            for (k, v) in exts {
                builder = builder.set_extension((*k).to_string(), (*v).to_string());
            }
            Arc::new(builder.build())
        };
        type AutoCase<'a> = (
            &'a str,
            &'a str,
            AutoCreateTableType,
            &'a [(&'a str, &'a str)],
            &'a str,
            &'a str,
        );
        let auto_cases: Vec<AutoCase<'_>> = vec![
            (
                schema_name,
                "t_lnn_default",
                AutoCreateTableType::LastNonNull,
                &[],
                "true",
                "last_row",
            ),
            (
                schema_name,
                "t_lnn_hint_append_false",
                AutoCreateTableType::LastNonNull,
                &[(APPEND_MODE_KEY, "false")],
                "false",
                "last_non_null",
            ),
            (
                schema_name,
                "t_lnn_hint_merge",
                AutoCreateTableType::LastNonNull,
                &[(MERGE_MODE_KEY, "last_non_null")],
                "false",
                "last_non_null",
            ),
            (
                schema_name,
                "t_phys_hint_merge",
                AutoCreateTableType::Physical,
                &[(MERGE_MODE_KEY, "last_non_null")],
                "false",
                "last_non_null",
            ),
            (
                merge_schema_name,
                "t_phys_hint_append",
                AutoCreateTableType::Physical,
                &[(APPEND_MODE_KEY, "true")],
                "true",
                "last_row",
            ),
            (
                merge_schema_name,
                "t_log_hint_merge",
                AutoCreateTableType::Log,
                &[(MERGE_MODE_KEY, "last_non_null")],
                "true",
                "last_row",
            ),
            (
                merge_schema_name,
                "t_exemplar_hint_merge",
                AutoCreateTableType::Exemplar,
                &[(MERGE_MODE_KEY, "last_non_null")],
                "true",
                "last_row",
            ),
            (
                merge_schema_name,
                "t_trace_hint_merge",
                AutoCreateTableType::Trace {
                    alter_existing: true,
                },
                &[(MERGE_MODE_KEY, "last_non_null")],
                "true",
                "last_row",
            ),
        ];
        for (target_schema, name, auto_type, exts, expected_append, expected_merge) in auto_cases {
            let case_ctx = make_ctx(target_schema, exts);
            let mut case_expr = build_create_table_expr(
                &TableReference::full(DEFAULT_CATALOG_NAME, target_schema, name),
                &schema_cols,
                common_catalog::consts::MITO_ENGINE,
            )
            .unwrap();
            fill_table_options_for_create(&mut case_expr.table_options, &auto_type, &case_ctx);
            let created = executor
                .create_table_with_auto_options(
                    &mut case_expr,
                    None,
                    case_ctx,
                    TriggerReason::AutoCreate,
                    Some(&auto_type),
                )
                .await
                .unwrap();
            let created_opts = &created.table_info().meta.options.extra_options;
            assert_eq!(
                created_opts.get(APPEND_MODE_KEY).map(String::as_str),
                Some(expected_append),
                "{name}"
            );
            assert_eq!(
                created_opts.get(MERGE_MODE_KEY).map(String::as_str),
                Some(expected_merge),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn test_alter_table_rejects_case_colliding_options_before_ddl() {
        let table = make_custom_table_ref_with_options(
            1024,
            DEFAULT_SCHEMA_NAME,
            "t_alter_collision",
            common_catalog::consts::MITO_ENGINE,
            "ts",
            TimeUnit::Millisecond,
            &[("v", ConcreteDataType::int32_datatype())],
            &["host"],
            &[("append_mode", "false"), ("merge_mode", "last_non_null")],
        );
        let (_, executor, ddl, _, _) = make_ddl_test_harness(&[&table], false).await;

        for options in [
            vec![
                api::v1::Option {
                    key: "ttl".to_string(),
                    value: "30d".to_string(),
                },
                api::v1::Option {
                    key: "TTL".to_string(),
                    value: "1d".to_string(),
                },
            ],
            vec![
                api::v1::Option {
                    key: "APPEND_MODE".to_string(),
                    value: "true".to_string(),
                },
                api::v1::Option {
                    key: "append_mode".to_string(),
                    value: "false".to_string(),
                },
            ],
        ] {
            let expr = AlterTableExpr {
                catalog_name: DEFAULT_CATALOG_NAME.to_string(),
                schema_name: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "t_alter_collision".to_string(),
                kind: Some(api::v1::alter_table_expr::Kind::SetTableOptions(
                    api::v1::SetTableOptions {
                        table_options: options,
                    },
                )),
            };
            let err = executor
                .alter_table_inner(expr, QueryContext::arc(), TriggerReason::Manual)
                .await
                .unwrap_err();
            assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        }
        assert!(ddl.requests.lock().unwrap().is_empty());
    }

    #[allow(clippy::too_many_arguments)]
    fn make_custom_table_ref_with_options(
        table_id: TableId,
        schema_name: &str,
        table_name: &str,
        engine: &str,
        ts_name: &str,
        ts_unit: TimeUnit,
        fields: &[(&str, ConcreteDataType)],
        tags: &[&str],
        extra_options: &[(&str, &str)],
    ) -> TableRef {
        let mut columns = vec![
            ColumnSchema::new(
                ts_name,
                ConcreteDataType::timestamp_datatype(ts_unit),
                false,
            )
            .with_time_index(true),
        ];
        let mut value_indices = Vec::with_capacity(fields.len());
        for (name, data_type) in fields {
            value_indices.push(columns.len());
            columns.push(ColumnSchema::new(*name, data_type.clone(), true));
        }
        let mut primary_key_indices = Vec::with_capacity(tags.len());
        for name in tags {
            primary_key_indices.push(columns.len());
            columns.push(ColumnSchema::new(
                *name,
                ConcreteDataType::string_datatype(),
                true,
            ));
        }
        let schema = datatypes::schema::SchemaBuilder::try_from_columns(columns)
            .unwrap()
            .build()
            .unwrap();
        let mut options = table::requests::TableOptions::default();
        for (key, value) in extra_options {
            options
                .extra_options
                .insert((*key).to_string(), (*value).to_string());
        }
        let meta = TableMetaBuilder::empty()
            .schema(Arc::new(schema))
            .primary_key_indices(primary_key_indices)
            .value_indices(value_indices)
            .engine(engine)
            .next_column_id(0)
            .options(options)
            .created_on(Default::default())
            .build()
            .unwrap();
        let info = Arc::new(
            TableInfoBuilder::default()
                .table_id(table_id)
                .table_version(0)
                .name(table_name)
                .schema_name(schema_name)
                .catalog_name(DEFAULT_CATALOG_NAME)
                .desc(None)
                .table_type(TableType::Base)
                .meta(meta)
                .build()
                .unwrap(),
        );
        Arc::new(table::Table::new(
            info,
            table::metadata::FilterPushDownType::Unsupported,
            Arc::new(DummyDataSource),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn make_custom_table_ref(
        table_id: TableId,
        schema_name: &str,
        table_name: &str,
        engine: &str,
        ts_name: &str,
        ts_unit: TimeUnit,
        fields: &[(&str, ConcreteDataType)],
        tags: &[&str],
    ) -> TableRef {
        make_custom_table_ref_with_options(
            table_id,
            schema_name,
            table_name,
            engine,
            ts_name,
            ts_unit,
            fields,
            tags,
            &[],
        )
    }

    fn float_request(
        table_name: &str,
        field_name: &str,
        tags: &[(&str, &str)],
    ) -> RowInsertRequest {
        let mut schema = vec![
            time_index_column_schema(greptime_timestamp(), ColumnDataType::TimestampMillisecond),
            field_column_schema(field_name, ColumnDataType::Float64),
        ];
        let mut values = vec![
            Value {
                value_data: Some(ValueData::TimestampMillisecondValue(1_000)),
            },
            Value {
                value_data: Some(ValueData::F64Value(42.5)),
            },
        ];
        for (tag_name, tag_value) in tags {
            schema.push(api::v1::helper::tag_column_schema(
                tag_name,
                ColumnDataType::String,
            ));
            values.push(Value {
                value_data: Some(ValueData::StringValue((*tag_value).to_string())),
            });
        }
        RowInsertRequest {
            table_name: table_name.to_string(),
            rows: Some(Rows {
                schema,
                rows: vec![Row { values }],
            }),
        }
    }

    fn schema_column_names(schema: &[api::v1::ColumnSchema]) -> Vec<&str> {
        schema.iter().map(|c| c.column_name.as_str()).collect()
    }

    pub(crate) fn prom_float_request(table_name: &str, tags: &[(&str, &str)]) -> RowInsertRequest {
        float_request(table_name, greptime_value(), tags)
    }

    pub(crate) fn prom_histogram_request(table_name: &str) -> RowInsertRequest {
        let (datatype, datatype_extension) =
            ColumnDataTypeWrapper::try_from(native_histogram_value_type().clone())
                .unwrap()
                .into_parts();
        RowInsertRequest {
            table_name: table_name.to_string(),
            rows: Some(Rows {
                schema: vec![
                    time_index_column_schema(
                        greptime_timestamp(),
                        ColumnDataType::TimestampMillisecond,
                    ),
                    api::v1::ColumnSchema {
                        column_name: greptime_native_histogram().to_string(),
                        datatype: datatype as i32,
                        semantic_type: SemanticType::Field as i32,
                        datatype_extension,
                        options: None,
                    },
                ],
                rows: vec![Row {
                    values: vec![
                        Value {
                            value_data: Some(ValueData::TimestampMillisecondValue(1_000)),
                        },
                        Value::default(),
                    ],
                }],
            }),
        }
    }

    pub(crate) fn metric_physical(name: &str, format: &str, histogram: bool) -> TableRef {
        let field = if histogram {
            (
                greptime_native_histogram(),
                native_histogram_value_type().clone(),
            )
        } else {
            (greptime_value(), ConcreteDataType::float64_datatype())
        };
        make_custom_table_ref_with_options(
            if name == "phy" { 49 } else { 50 },
            DEFAULT_SCHEMA_NAME,
            name,
            METRIC_ENGINE_NAME,
            greptime_timestamp(),
            TimeUnit::Microsecond,
            &[field],
            &["job"],
            &[
                (PHYSICAL_TABLE_METADATA_KEY, "true"),
                (SST_FORMAT_KEY, format),
            ],
        )
    }

    fn narthex_ctx() -> QueryContextRef {
        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        ctx.set_extension(EXPERIMENTAL_NARTHEX_EXTENSION_KEY, "true");
        Arc::new(ctx)
    }

    #[test]
    fn field_kinds_skip_time_and_unsorted_primary_keys() {
        let float = (greptime_value(), ConcreteDataType::float64_datatype());
        let histogram = (
            greptime_native_histogram(),
            native_histogram_value_type().clone(),
        );
        for (fields, expected) in [
            (vec![float.clone()], (false, true)),
            (vec![histogram.clone()], (true, false)),
            (vec![float, histogram], (true, true)),
        ] {
            let table = make_custom_table_ref(
                51,
                DEFAULT_SCHEMA_NAME,
                "phy",
                METRIC_ENGINE_NAME,
                greptime_timestamp(),
                TimeUnit::Millisecond,
                &fields,
                &["a", "b", "c", "d"],
            );
            let mut info = (*table.table_info()).clone();
            info.meta.primary_key_indices.swap(0, 3);
            info.meta.primary_key_indices.push(usize::MAX);
            assert_eq!(expected, classify_table_field_kinds(&info));
        }
    }

    pub(crate) fn logical_float(id: TableId, name: &str, backing: &str) -> TableRef {
        make_custom_table_ref_with_options(
            id,
            DEFAULT_SCHEMA_NAME,
            name,
            METRIC_ENGINE_NAME,
            greptime_timestamp(),
            TimeUnit::Microsecond,
            &[(greptime_value(), ConcreteDataType::float64_datatype())],
            &["job"],
            &[(LOGICAL_TABLE_METADATA_KEY, backing)],
        )
    }

    struct CountingCatalog {
        inner: CatalogManagerRef,
        calls: std::sync::Mutex<HashMap<String, usize>>,
    }

    #[async_trait::async_trait]
    impl catalog::CatalogManager for CountingCatalog {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn table(
            &self,
            catalog: &str,
            schema: &str,
            name: &str,
            ctx: Option<&QueryContext>,
        ) -> catalog::error::Result<Option<TableRef>> {
            *self
                .calls
                .lock()
                .unwrap()
                .entry(name.to_string())
                .or_default() += 1;
            self.inner.table(catalog, schema, name, ctx).await
        }

        async fn catalog_names(&self) -> catalog::error::Result<Vec<String>> {
            self.inner.catalog_names().await
        }

        async fn schema_names(
            &self,
            catalog: &str,
            ctx: Option<&QueryContext>,
        ) -> catalog::error::Result<Vec<String>> {
            self.inner.schema_names(catalog, ctx).await
        }

        async fn table_names(
            &self,
            catalog: &str,
            schema: &str,
            ctx: Option<&QueryContext>,
        ) -> catalog::error::Result<Vec<String>> {
            self.inner.table_names(catalog, schema, ctx).await
        }

        async fn catalog_exists(&self, catalog: &str) -> catalog::error::Result<bool> {
            self.inner.catalog_exists(catalog).await
        }

        async fn schema_exists(
            &self,
            catalog: &str,
            schema: &str,
            ctx: Option<&QueryContext>,
        ) -> catalog::error::Result<bool> {
            self.inner.schema_exists(catalog, schema, ctx).await
        }

        async fn table_exists(
            &self,
            catalog: &str,
            schema: &str,
            name: &str,
            ctx: Option<&QueryContext>,
        ) -> catalog::error::Result<bool> {
            self.inner.table_exists(catalog, schema, name, ctx).await
        }

        async fn table_info_by_id(
            &self,
            id: TableId,
        ) -> catalog::error::Result<Option<TableInfoRef>> {
            self.inner.table_info_by_id(id).await
        }

        async fn tables_by_ids(
            &self,
            catalog: &str,
            schema: &str,
            ids: &[TableId],
        ) -> catalog::error::Result<Vec<TableRef>> {
            self.inner.tables_by_ids(catalog, schema, ids).await
        }

        fn tables<'a>(
            &'a self,
            catalog: &'a str,
            schema: &'a str,
            ctx: Option<&'a QueryContext>,
        ) -> futures::stream::BoxStream<'a, catalog::error::Result<TableRef>> {
            self.inner.tables(catalog, schema, ctx)
        }
    }

    #[tokio::test]
    async fn metric_preparation_looks_up_each_destination_once() {
        let base = metric_physical("phy", "narthex", false);
        let cpu = logical_float(51, "cpu", "phy");
        let disk = logical_float(52, "disk", "phy");
        let (original, executor, ddl, catalog, backend) =
            make_ddl_test_harness(&[&base, &cpu, &disk], true).await;
        let counting = Arc::new(CountingCatalog {
            inner: catalog,
            calls: Default::default(),
        });
        // The executor keeps its own catalog for authoritative CREATE readbacks.
        let inserter = Inserter::new(
            counting.clone(),
            original.partition_manager.clone(),
            original.node_manager.clone(),
            original.table_flownode_set_cache.clone(),
            true,
        );
        for table in [
            cpu,
            disk,
            logical_float(53, "ram", "phy"),
            logical_float(54, "net", "phy"),
        ] {
            let info = table.table_info();
            register_unpartitioned_table_route(&backend, &info).await;
            if matches!(info.name.as_str(), "ram" | "net") {
                ddl.logical_winners
                    .lock()
                    .unwrap()
                    .insert(info.name.clone(), table);
            }
        }
        for names in [
            &["cpu", "disk", "cpu"][..],
            &["cpu", "disk", "ram", "net", "ram", "cpu"],
        ] {
            counting.calls.lock().unwrap().clear();
            let requests = RowInsertRequests {
                inserts: names
                    .iter()
                    .map(|name| prom_float_request(name, &[]))
                    .collect(),
            };
            inserter
                .prepare_metric_row_inserts(requests, default_ctx(), &executor, "phy".into())
                .await
                .unwrap();
            let calls = counting.calls.lock().unwrap();
            for name in names {
                assert_eq!(1, calls[*name], "{name}");
            }
        }
        assert_eq!(1, ddl.requests.lock().unwrap().len());
    }

    #[tokio::test]
    async fn auto_scalar_preflight_skips_logical_destination_lookups() {
        let base = metric_physical("phy", "narthex", false);
        let colliding_companion = metric_physical("phy_metrics_native_histogram", "parquet", false);
        let cpu = logical_float(51, "cpu", "phy");
        let disk = logical_float(52, "disk", "phy");
        let (original, _, _, catalog, _) =
            make_ddl_test_harness(&[&base, &colliding_companion, &cpu, &disk], true).await;
        let counting = Arc::new(CountingCatalog {
            inner: catalog,
            calls: Default::default(),
        });
        let inserter = Inserter::new(
            counting.clone(),
            original.partition_manager.clone(),
            original.node_manager.clone(),
            original.table_flownode_set_cache.clone(),
            true,
        );

        let scalar_requests = RowInsertRequests {
            inserts: vec![
                prom_float_request("cpu", &[]),
                prom_float_request("disk", &[]),
                prom_float_request("ram", &[]),
            ],
        };
        inserter
            .ensure_narthex_metric_targets(&scalar_requests, &default_ctx(), "phy")
            .await
            .unwrap();
        let calls = counting.calls.lock().unwrap().clone();
        assert_eq!(Some(&1), calls.get("phy"));
        assert!(!calls.contains_key("cpu"));
        assert!(!calls.contains_key("disk"));
        assert!(!calls.contains_key("ram"));

        let direct_physical = RowInsertRequests {
            inserts: vec![prom_float_request("phy", &[])],
        };
        let err = inserter
            .ensure_narthex_metric_targets(&direct_physical, &default_ctx(), "phy")
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("direct writes to a physical metric table"),
            "{err}"
        );

        // A histogram in Auto mode still runs full companion validation and catches collisions.
        let mixed_requests = RowInsertRequests {
            inserts: vec![
                prom_float_request("cpu", &[]),
                prom_histogram_request("latency"),
            ],
        };
        let err = inserter
            .ensure_narthex_metric_targets(&mixed_requests, &default_ctx(), "phy")
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("phy_metrics_native_histogram"), "{err}");
    }

    fn register_metric(catalog: &catalog::memory::MemoryCatalogManager, table: TableRef) {
        let info = table.table_info();
        catalog
            .register_table_sync(catalog::RegisterTableRequest {
                catalog: info.catalog_name.clone(),
                schema: info.schema_name.clone(),
                table_name: info.name.clone(),
                table_id: info.table_id(),
                table,
            })
            .unwrap();
    }

    #[tokio::test]
    async fn physical_create_invalidates_destination_observations() {
        let cpu = logical_float(51, "cpu", "other");
        let (inserter, executor, ddl, catalog, _) = make_ddl_test_harness(&[&cpu], true).await;
        *ddl.on_create.lock().unwrap() = Some(Box::new(move || {
            catalog
                .deregister_table_sync(catalog::DeregisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.into(),
                    schema: DEFAULT_SCHEMA_NAME.into(),
                    table_name: "cpu".into(),
                })
                .unwrap();
            register_metric(&catalog, metric_physical("phy", "narthex", false));
        }));
        let mut requests = RowInsertRequests {
            inserts: vec![
                prom_float_request("cpu", &[]),
                prom_float_request("ram", &[]),
            ],
        };
        let ctx = narthex_ctx();
        let targets = inserter
            .resolve_metric_targets(&requests, &ctx, "phy", None, Some(&executor))
            .await
            .unwrap();
        assert!(targets.observations.is_empty());
        for (id, name) in [(52, "cpu"), (53, "ram")] {
            ddl.logical_winners
                .lock()
                .unwrap()
                .insert(name.into(), logical_float(id, name, "phy"));
        }
        let result = inserter
            .create_or_alter_tables_on_demand(
                &mut requests,
                &ctx,
                AutoCreateTableType::Logical("phy".into()),
                &executor,
                true,
                true,
                Some(&targets),
            )
            .await
            .unwrap();
        assert!(result.table_infos.contains_key(&52));
        assert!(!result.table_infos.contains_key(&51));
    }

    #[tokio::test]
    async fn disabled_auto_create_rechecks_missing_destination() {
        let base = metric_physical("phy", "narthex", false);
        let (inserter, executor, ddl, catalog, _) = make_ddl_test_harness(&[&base], false).await;
        let mut requests = RowInsertRequests {
            inserts: vec![prom_float_request("cpu", &[])],
        };
        let ctx = default_ctx();
        let targets = inserter
            .resolve_metric_targets(&requests, &ctx, "phy", None, Some(&executor))
            .await
            .unwrap();
        assert!(targets.observations["cpu"].is_none());
        register_metric(&catalog, logical_float(51, "cpu", "phy"));
        let result = inserter
            .create_or_alter_tables_on_demand(
                &mut requests,
                &ctx,
                AutoCreateTableType::Logical("phy".into()),
                &executor,
                true,
                true,
                Some(&targets),
            )
            .await
            .unwrap();
        assert!(result.table_infos.contains_key(&51));
        assert!(ddl.requests.lock().unwrap().is_empty());
    }

    #[test]
    fn missing_metric_target_is_retryable() {
        let targets = LogicalCreateTargets::default();
        for kind in [MetricSampleKind::Float, MetricSampleKind::NativeHistogram] {
            let Err(err) = targets.target_for(kind) else {
                panic!("expected a missing target for {kind:?}");
            };
            assert_eq!(StatusCode::TableUnavailable, err.status_code());
            assert_eq!(RetryHint::Retryable, err.retry_hint());
        }
    }

    #[test]
    fn metric_target_matrix() {
        let companion = metrics_native_histogram_table_name("phy");
        let existing = metric_physical(&companion, "narthex", true);
        let reused = resolve_metric_physical_target(
            &companion,
            Some(&existing),
            false,
            MetricSampleKind::NativeHistogram,
        )
        .unwrap();
        assert_eq!(reused.physical_table, companion);
        for name in ["phy_a", "phy_b"] {
            let base = metric_physical(name, "narthex", false);
            let target = resolve_metric_physical_target(
                name,
                Some(&base),
                false,
                MetricSampleKind::NativeHistogram,
            )
            .unwrap();
            assert_eq!(
                format!("{name}_metrics_native_histogram"),
                target.physical_table
            );
        }

        let float = metric_physical("phy", "narthex", false);
        let hist = metric_physical("phy", "narthex", true);
        let renamed_hist = make_custom_table_ref_with_options(
            50,
            DEFAULT_SCHEMA_NAME,
            "phy",
            METRIC_ENGINE_NAME,
            greptime_timestamp(),
            TimeUnit::Microsecond,
            &[("my_hist", native_histogram_value_type().clone())],
            &["job"],
            &[
                (PHYSICAL_TABLE_METADATA_KEY, "true"),
                (SST_FORMAT_KEY, "narthex"),
            ],
        );
        let upper_narthex = metric_physical("phy", "Narthex", true);
        let parquet = metric_physical("phy", "parquet", false);
        let ordinary = make_cpu_table();
        for (base, requested, sample, expected) in [
            (
                None,
                false,
                MetricSampleKind::NativeHistogram,
                Some(("phy", MetricPhysicalSchemaKind::ParquetBoth)),
            ),
            (
                None,
                true,
                MetricSampleKind::Float,
                Some(("phy", MetricPhysicalSchemaKind::NarthexFloat)),
            ),
            (
                None,
                true,
                MetricSampleKind::NativeHistogram,
                Some((
                    "phy_metrics_native_histogram",
                    MetricPhysicalSchemaKind::NarthexHistogram,
                )),
            ),
            (Some(&ordinary), false, MetricSampleKind::Float, None),
            (
                Some(&parquet),
                true,
                MetricSampleKind::NativeHistogram,
                None,
            ),
            (
                Some(&parquet),
                false,
                MetricSampleKind::NativeHistogram,
                Some(("phy", MetricPhysicalSchemaKind::ParquetBoth)),
            ),
            (
                Some(&upper_narthex),
                true,
                MetricSampleKind::NativeHistogram,
                None,
            ),
            (
                Some(&upper_narthex),
                false,
                MetricSampleKind::NativeHistogram,
                Some(("phy", MetricPhysicalSchemaKind::ParquetBoth)),
            ),
            (
                Some(&float),
                false,
                MetricSampleKind::NativeHistogram,
                Some((
                    "phy_metrics_native_histogram",
                    MetricPhysicalSchemaKind::NarthexHistogram,
                )),
            ),
            (
                Some(&float),
                true,
                MetricSampleKind::Float,
                Some(("phy", MetricPhysicalSchemaKind::NarthexFloat)),
            ),
            (Some(&hist), true, MetricSampleKind::Float, None),
            (
                Some(&hist),
                false,
                MetricSampleKind::NativeHistogram,
                Some(("phy", MetricPhysicalSchemaKind::NarthexHistogram)),
            ),
            (Some(&renamed_hist), false, MetricSampleKind::Float, None),
            (
                Some(&renamed_hist),
                false,
                MetricSampleKind::NativeHistogram,
                None,
            ),
        ] {
            let result = resolve_metric_physical_target("phy", base, requested, sample);
            assert_eq!(
                expected,
                result
                    .as_ref()
                    .ok()
                    .map(|t| (t.physical_table.as_str(), t.kind))
            );
        }
        for requested in [false, true] {
            for sample in [MetricSampleKind::Float, MetricSampleKind::NativeHistogram] {
                let err = resolve_metric_physical_target("", None, requested, sample)
                    .err()
                    .unwrap();
                assert!(
                    matches!(err, crate::error::Error::InvalidTableName { ref table_name, .. } if table_name.is_empty()),
                    "requested={requested}, sample={sample:?}, err={err}"
                );
            }
        }
        for table in [ordinary, parquet, float, upper_narthex, renamed_hist] {
            let err = validate_narthex_histogram_physical_table(&table.table_info()).unwrap_err();
            assert!(err.to_string().contains("physical_table override"));
        }
    }

    #[test]
    fn companion_inherits_only_storage_options() {
        use common_time::ttl::TimeToLive;
        use store_api::mito_engine_options::TWCS_TIME_WINDOW;
        let mut base = (*metric_physical("phy", "narthex", false).table_info()).clone();
        let options = &mut base.meta.options;
        options.ttl = Some(TimeToLive::Duration(Duration::from_secs(7200)));
        options.skip_wal = true;
        for (key, value) in [
            (TWCS_TIME_WINDOW, "1h"),
            (APPEND_MODE_KEY, "false"),
            (MERGE_MODE_KEY, "last_row"),
            ("write_buffer_size", "4MB"),
            ("greptime.semantic.metric.type", "gauge"),
            (LOGICAL_TABLE_METADATA_KEY, "other"),
        ] {
            options.extra_options.insert(key.into(), value.into());
        }
        let table = TableReference::full(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            "phy_metrics_native_histogram",
        );
        let build = |base: &TableInfo| {
            build_companion_histogram_create_table_expr(
                &table,
                Some(base),
                TimeUnit::Millisecond,
                &default_ctx(),
            )
            .unwrap()
        };
        let expr = build(&base);
        assert_eq!(2, expr.column_defs.len());
        assert_eq!(
            ColumnDataType::TimestampMicrosecond as i32,
            expr.column_defs[0].data_type
        );
        assert_eq!(greptime_native_histogram(), expr.column_defs[1].name);
        let opts = expr.table_options;
        for (key, value) in [
            (TTL_KEY, "2h"),
            (SKIP_WAL_KEY, "true"),
            (SST_FORMAT_KEY, "narthex"),
            (PHYSICAL_TABLE_METADATA_KEY, "true"),
            (TWCS_TIME_WINDOW, "1h"),
            (APPEND_MODE_KEY, "false"),
            (MERGE_MODE_KEY, "last_row"),
        ] {
            assert_eq!(opts[key], value);
        }
        for key in [
            "write_buffer_size",
            "greptime.semantic.metric.type",
            LOGICAL_TABLE_METADATA_KEY,
        ] {
            assert!(!opts.contains_key(key));
        }
        base.meta.options.ttl = Some(TimeToLive::Instant);
        assert!(!build(&base).table_options.contains_key(TTL_KEY));
        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        ctx.set_extension(TTL_KEY, "7d");
        let ctx = Arc::new(ctx);
        for ttl in [None, Some(TimeToLive::Instant)] {
            base.meta.options.ttl = ttl;
            let expr = build_companion_histogram_create_table_expr(
                &table,
                Some(&base),
                TimeUnit::Millisecond,
                &ctx,
            )
            .unwrap();
            assert_eq!("7d", expr.table_options[TTL_KEY]);
        }
    }

    #[tokio::test]
    async fn metric_conflicts_precede_physical_ddl() {
        let (inserter, executor, ddl, _, _) = make_ddl_test_harness(&[], true).await;
        for inserts in [
            vec![prom_float_request("phy", &[])],
            vec![prom_histogram_request("phy_metrics_native_histogram")],
            vec![
                prom_histogram_request("latency"),
                prom_float_request("latency", &[]),
            ],
        ] {
            let req = RowInsertRequests { inserts };
            assert!(
                inserter
                    .resolve_metric_targets(&req, &narthex_ctx(), "phy", None, Some(&executor))
                    .await
                    .is_err()
            );
        }
        assert!(ddl.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn companion_collision_precedes_scalar_create() {
        let collision = metric_physical("phy_metrics_native_histogram", "narthex", false);
        let (inserter, executor, ddl, _, _) = make_ddl_test_harness(&[&collision], true).await;
        let req = RowInsertRequests {
            inserts: vec![
                prom_float_request("cpu", &[]),
                prom_histogram_request("latency"),
            ],
        };
        assert!(
            inserter
                .resolve_metric_targets(&req, &narthex_ctx(), "phy", None, Some(&executor))
                .await
                .is_err()
        );
        assert!(ddl.requests.lock().unwrap().is_empty());
        let ordinary = make_cpu_table();
        let (inserter, _, _, _, _) = make_ddl_test_harness(&[&ordinary], true).await;
        for name in ["cpu", "latency"] {
            inserter
                .ensure_narthex_metric_targets(&req, &default_ctx(), name)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn histogram_create_checks_concurrent_catalog_winners() {
        let req = RowInsertRequests {
            inserts: vec![prom_histogram_request("latency")],
        };
        for (winner, expected) in [
            ("narthex", true),
            ("parquet", false),
            ("collision", false),
            ("absent", true),
            ("auto", true),
        ] {
            let (inserter, executor, ddl, catalog, _) = make_ddl_test_harness(&[], true).await;
            // Publish the competing DDL after the frontend lookup, before the procedure returns.
            let weak = Arc::downgrade(&ddl);
            *ddl.on_create.lock().unwrap() = Some(Box::new(move || {
                let register = move |table: TableRef| {
                    let info = table.table_info();
                    catalog
                        .register_table_sync(catalog::RegisterTableRequest {
                            catalog: info.catalog_name.clone(),
                            schema: info.schema_name.clone(),
                            table_name: info.name.clone(),
                            table_id: info.table_id(),
                            table,
                        })
                        .unwrap();
                };
                if winner == "auto" {
                    register(metric_physical("phy", "narthex", false));
                    *weak.upgrade().unwrap().on_create.lock().unwrap() =
                        Some(Box::new(move || {
                            register(metric_physical(
                                "phy_metrics_native_histogram",
                                "narthex",
                                true,
                            ))
                        }));
                } else if winner == "collision" {
                    register(make_custom_table_ref(
                        50,
                        DEFAULT_SCHEMA_NAME,
                        "phy_metrics_native_histogram",
                        default_engine(),
                        "ts",
                        TimeUnit::Millisecond,
                        &[("val", ConcreteDataType::float64_datatype())],
                        &[],
                    ));
                } else {
                    register(metric_physical(
                        "phy_metrics_native_histogram",
                        "narthex",
                        true,
                    ));
                    if winner != "absent" {
                        register(metric_physical("phy", winner, false));
                    }
                }
            }));
            let ctx = if winner == "auto" {
                default_ctx()
            } else {
                narthex_ctx()
            };
            let result = inserter
                .resolve_metric_targets(&req, &ctx, "phy", None, Some(&executor))
                .await;
            assert_eq!(
                expected,
                result.is_ok(),
                "{winner}: {:?}",
                result.as_ref().err()
            );
            assert_eq!(
                if winner == "auto" { 2 } else { 1 },
                ddl.requests.lock().unwrap().len()
            );
            if let Ok(targets) = result {
                assert_eq!(
                    "phy_metrics_native_histogram",
                    targets.histogram.as_ref().unwrap().physical_table
                );
                assert_eq!(
                    Some(TimeUnit::Microsecond),
                    targets.histogram.unwrap().time_index_unit
                );
            }
        }
    }

    #[tokio::test]
    async fn mixed_logical_ddl_groups_and_validates_winners() {
        let base = metric_physical("phy", "narthex", false);
        let companion = metric_physical("phy_metrics_native_histogram", "narthex", true);
        for conflict in [false, true] {
            let (inserter, executor, ddl, _, _) =
                make_ddl_test_harness(&[&base, &companion], true).await;
            for (id, name, histogram) in [(51, "cpu", false), (52, "latency", !conflict)] {
                let physical = if histogram { &companion } else { &base };
                let mut info = (*physical.table_info()).clone();
                info.ident.table_id = id;
                info.name = name.into();
                let opts = &mut info.meta.options.extra_options;
                opts.clear();
                opts.insert(
                    LOGICAL_TABLE_METADATA_KEY.into(),
                    physical.table_info().name.clone(),
                );
                ddl.logical_winners.lock().unwrap().insert(
                    name.into(),
                    table::dist_table::DistTable::table(Arc::new(info)),
                );
            }
            let mut req = RowInsertRequests {
                inserts: vec![
                    prom_float_request("cpu", &[]),
                    prom_histogram_request("latency"),
                ],
            };
            let ctx = default_ctx();
            let targets = inserter
                .resolve_metric_targets(&req, &ctx, "phy", None, Some(&executor))
                .await
                .unwrap();
            let result = inserter
                .create_or_alter_tables_on_demand(
                    &mut req,
                    &ctx,
                    AutoCreateTableType::Logical("phy".into()),
                    &executor,
                    true,
                    true,
                    Some(&targets),
                )
                .await;
            if conflict {
                assert!(
                    result
                        .err()
                        .unwrap()
                        .to_string()
                        .contains("cannot mix native histogram")
                );
            } else {
                assert_eq!(2, result.unwrap().table_infos.len());
            }
            let mut groups = vec![];
            for request in ddl.requests.lock().unwrap().iter() {
                let common_meta::rpc::ddl::DdlTask::CreateLogicalTables(tasks) = &request.task
                else {
                    panic!("expected logical DDL")
                };
                assert_eq!(1, tasks.len());
                groups
                    .push(tasks[0].create_table.table_options[LOGICAL_TABLE_METADATA_KEY].clone());
            }
            groups.sort();
            assert_eq!(groups, ["phy", "phy_metrics_native_histogram"]);
        }
    }

    #[tokio::test]
    async fn otlp_companion_preflight_is_read_only() {
        let base = metric_physical("phy", "narthex", false);
        let collision = metric_physical("phy_metrics_native_histogram", "narthex", false);
        let hist = metric_physical("phy_metrics_native_histogram", "narthex", true);
        for (tables, selected, reject) in [
            (vec![&base], "phy", false),
            (vec![&base, &collision], "phy", true),
            (vec![&hist], "phy_metrics_native_histogram", false),
        ] {
            let (inserter, _, ddl, _, _) = make_ddl_test_harness(&tables, true).await;
            let mut batches = [prom_histogram_request("latency")];
            let plan = inserter
                .validate_and_normalize_otlp_metrics(&mut batches, &default_ctx(), true, selected)
                .await
                .unwrap();
            assert_eq!(
                reject,
                plan.rejections[0][0].is_some(),
                "{:?}",
                plan.rejections
            );
            if !reject {
                assert_eq!(
                    "phy_metrics_native_histogram",
                    plan.physical_tables["latency"]
                );
                assert_eq!(
                    ColumnDataType::TimestampMicrosecond as i32,
                    batches[0].rows.as_ref().unwrap().schema[0].datatype
                );
            }
            assert!(ddl.requests.lock().unwrap().is_empty());
        }
    }

    pub(crate) fn default_ctx() -> QueryContextRef {
        Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
        ))
    }

    fn make_cpu_table() -> TableRef {
        make_custom_table_ref(
            10,
            DEFAULT_SCHEMA_NAME,
            "cpu",
            "mito",
            "ts",
            TimeUnit::Millisecond,
            &[("val", ConcreteDataType::float64_datatype())],
            &["host"],
        )
    }

    #[tokio::test]
    async fn test_disabled_auto_create_accommodates_existing_schema() {
        let cpu_table = make_cpu_table();
        let (inserter, executor, ddl, _catalog, _kv_backend) =
            make_ddl_test_harness(&[&cpu_table], false).await;
        let ctx = default_ctx();

        let mut reqs = RowInsertRequests {
            inserts: vec![prom_float_request("cpu", &[("host", "h1")])],
        };
        let result = inserter
            .create_or_alter_tables_on_demand(
                &mut reqs,
                &ctx,
                AutoCreateTableType::Physical,
                &executor,
                true,
                true,
                None,
            )
            .await
            .unwrap();
        let rows = reqs.inserts[0].rows.as_ref().unwrap();
        assert_eq!(schema_column_names(&rows.schema), vec!["ts", "val", "host"]);
        rows_to_record_batch(rows, &result.table_infos[&10]).unwrap();

        let mut extra_tag = RowInsertRequests {
            inserts: vec![prom_float_request(
                "cpu",
                &[("host", "h1"), ("region", "us-east")],
            )],
        };
        let result = inserter
            .create_or_alter_tables_on_demand(
                &mut extra_tag,
                &ctx,
                AutoCreateTableType::Physical,
                &executor,
                true,
                true,
                None,
            )
            .await
            .unwrap();
        let err = rows_to_record_batch(
            extra_tag.inserts[0].rows.as_ref().unwrap(),
            &result.table_infos[&10],
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("Unknown input column region"),
            "{err}"
        );

        let mut missing = RowInsertRequests {
            inserts: vec![prom_float_request("missing_cpu", &[("host", "h1")])],
        };
        let err = inserter
            .create_or_alter_tables_on_demand(
                &mut missing,
                &ctx,
                AutoCreateTableType::Physical,
                &executor,
                true,
                true,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Table `missing_cpu` does not exist, and auto-create table is disabled"),
            "{err}"
        );
        assert!(ddl.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_disabled_auto_create_validates_native_histogram_kind_mismatch() {
        let cpu_table = make_cpu_table();
        let (inserter, executor, ddl, _catalog, _kv_backend) =
            make_ddl_test_harness(&[&cpu_table], false).await;

        let mut reqs = RowInsertRequests {
            inserts: vec![prom_histogram_request("cpu")],
        };
        let err = inserter
            .create_or_alter_tables_on_demand(
                &mut reqs,
                &default_ctx(),
                AutoCreateTableType::Physical,
                &executor,
                true,
                true,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("cannot mix native histogram and float sample fields"),
            "{err}"
        );
        assert!(ddl.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_disabled_auto_create_otlp_preflight_accommodates_logical_table() {
        let phy = make_custom_table_ref_with_options(
            70,
            DEFAULT_SCHEMA_NAME,
            "phy",
            METRIC_ENGINE_NAME,
            "ts",
            TimeUnit::Millisecond,
            &[("val", ConcreteDataType::float64_datatype())],
            &["host"],
            &[(PHYSICAL_TABLE_METADATA_KEY, "true")],
        );
        let cpu = make_custom_table_ref_with_options(
            71,
            DEFAULT_SCHEMA_NAME,
            "cpu",
            METRIC_ENGINE_NAME,
            "ts",
            TimeUnit::Millisecond,
            &[("val", ConcreteDataType::float64_datatype())],
            &["host"],
            &[(LOGICAL_TABLE_METADATA_KEY, "phy")],
        );
        let (inserter, _executor, _ddl, _catalog, _kv_backend) =
            make_ddl_test_harness(&[&phy, &cpu], false).await;

        let mut batches = vec![prom_float_request("cpu", &[("host", "h1")])];
        let preflight = inserter
            .validate_and_normalize_otlp_metrics(&mut batches, &default_ctx(), true, "phy")
            .await
            .unwrap();
        assert_eq!(preflight.rejections[0], vec![None]);
        assert_eq!(
            schema_column_names(&batches[0].rows.as_ref().unwrap().schema),
            vec!["ts", "val", "host"]
        );
    }

    /// Serializes the tests that read `EXEMPLAR_DROPPED_ROW_COUNT`, which is process-wide
    /// (one process per test only under nextest).
    static EXEMPLAR_DROP_METRIC_TEST_LOCK: tokio::sync::Mutex<()> =
        tokio::sync::Mutex::const_new(());

    fn exemplar_dropped_count(reason: &str) -> u64 {
        crate::metrics::EXEMPLAR_DROPPED_ROW_COUNT
            .with_label_values(&[reason])
            .get()
    }

    #[tokio::test]
    async fn test_exemplar_write_drops_unresolved_sources() {
        let _guard = EXEMPLAR_DROP_METRIC_TEST_LOCK.lock().await;
        let metric_table = |table_id: TableId, name: &str, tags: &[&str], option| {
            make_custom_table_ref_with_options(
                table_id,
                DEFAULT_SCHEMA_NAME,
                name,
                METRIC_ENGINE_NAME,
                "ts",
                TimeUnit::Millisecond,
                &[("val", ConcreteDataType::float64_datatype())],
                tags,
                &[option],
            )
        };
        let physical = metric_table(
            70,
            "phy",
            &["job", "host"],
            (PHYSICAL_TABLE_METADATA_KEY, "true"),
        );
        let cpu = metric_table(71, "cpu", &["job"], (LOGICAL_TABLE_METADATA_KEY, "phy"));
        let mem = metric_table(72, "mem", &["job"], (LOGICAL_TABLE_METADATA_KEY, "phy"));
        let disk = metric_table(
            73,
            "disk",
            &["job", "host"],
            (LOGICAL_TABLE_METADATA_KEY, "phy"),
        );
        let ordinary = make_custom_table_ref(
            74,
            DEFAULT_SCHEMA_NAME,
            "ordinary",
            default_engine(),
            "ts",
            TimeUnit::Millisecond,
            &[("val", ConcreteDataType::float64_datatype())],
            &["job"],
        );
        let destination = test_exemplar_table_info(
            75,
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            &["job"],
            false,
        );
        let destination_table = table::dist_table::DistTable::table(destination.clone());
        let (datanode_tx, mut datanode_rx) = mpsc::unbounded_channel();
        let (flownode_tx, _flownode_rx) = mpsc::unbounded_channel();
        let node_manager = Arc::new(RecordingNodeManager {
            datanode_dispatch: datanode_tx,
            flownode_dispatch: flownode_tx,
            gates: Arc::new(std::sync::Mutex::new(HashMap::new())),
            fail_flownode: false,
            fail_datanode: false,
            reject_region: None,
            reject_entries: Arc::new(std::sync::Mutex::new(Default::default())),
            zero_ack: false,
        });
        let (inserter, executor, ddl, _catalog, kv_backend) =
            make_ddl_test_harness_with_node_manager(
                &[&physical, &cpu, &mem, &disk, &ordinary, &destination_table],
                false,
                node_manager,
            )
            .await;
        register_unpartitioned_table_route(&kv_backend, &destination).await;

        let exemplar = |metric: &str, series_labels: &[(&str, &str)]| Exemplar {
            metric: metric.into(),
            series_labels: Arc::new(
                series_labels
                    .iter()
                    .map(|(name, value)| (name.to_string(), value.to_string()))
                    .collect(),
            ),
            timestamp: 1_000,
            value: 1.5,
            labels: BTreeMap::from([("trace_id".into(), "abc".into())]),
        };
        let exemplars = ExemplarBatch::try_new(vec![
            exemplar("cpu", &[("job", "api")]),
            // The source does not exist.
            exemplar("missing", &[("job", "api")]),
            // The source is not a logical metric-engine table.
            exemplar("ordinary", &[("job", "api")]),
            // The source needs a new tag while automatic DDL is disabled, so every
            // exemplar of it is dropped, including one that needs no new tag.
            exemplar("mem", &[("job", "api"), ("host", "h1")]),
            exemplar("mem", &[("job", "api")]),
            // The destination has no `host` tag and cannot be altered.
            exemplar("disk", &[("job", "api"), ("host", "h1")]),
            exemplar("disk", &[("job", "api")]),
        ])
        .unwrap();

        let output = inserter
            .handle_exemplar_inserts(exemplars, default_ctx(), &executor, &[])
            .await
            .unwrap();

        assert!(matches!(output.data, OutputData::AffectedRows(2)));
        assert_eq!(datanode_rx.try_recv().unwrap(), 2);
        assert!(datanode_rx.try_recv().is_err());
        assert!(ddl.requests.lock().unwrap().is_empty());
    }

    /// Source tables for the drop-count tests: logical `cpu{job}` and `disk{job, host}`.
    fn exemplar_drop_count_sources() -> [TableRef; 3] {
        let metric_table = |table_id: TableId, name: &str, tags: &[&str], option| {
            make_custom_table_ref_with_options(
                table_id,
                DEFAULT_SCHEMA_NAME,
                name,
                METRIC_ENGINE_NAME,
                "ts",
                TimeUnit::Millisecond,
                &[("val", ConcreteDataType::float64_datatype())],
                tags,
                &[option],
            )
        };
        let physical = metric_table(
            80,
            "phy",
            &["job", "host"],
            (PHYSICAL_TABLE_METADATA_KEY, "true"),
        );
        let cpu = metric_table(81, "cpu", &["job"], (LOGICAL_TABLE_METADATA_KEY, "phy"));
        let disk = metric_table(
            82,
            "disk",
            &["job", "host"],
            (LOGICAL_TABLE_METADATA_KEY, "phy"),
        );
        [physical, cpu, disk]
    }

    /// `cpu` resolves, `missing` has no source table, and `disk` carries `host`.
    fn exemplar_drop_count_batch() -> ExemplarBatch {
        let exemplar = |metric: &str, series_labels: &[(&str, &str)]| Exemplar {
            metric: metric.into(),
            series_labels: Arc::new(
                series_labels
                    .iter()
                    .map(|(name, value)| (name.to_string(), value.to_string()))
                    .collect(),
            ),
            timestamp: 1_000,
            value: 1.5,
            labels: BTreeMap::from([("trace_id".into(), "abc".into())]),
        };
        ExemplarBatch::try_new(vec![
            exemplar("cpu", &[("job", "api")]),
            exemplar("missing", &[("job", "api")]),
            exemplar("disk", &[("job", "api"), ("host", "h1")]),
        ])
        .unwrap()
    }

    #[tokio::test]
    async fn exemplar_outputs_include_synchronous_and_confirmed_rows() {
        let sync = Output::new(OutputData::AffectedRows(2), OutputMeta::new_with_cost(3));
        let mut pending = Output::new(OutputData::AffectedRows(4), OutputMeta::new_with_cost(5));
        pending
            .meta
            .write_completions
            .push(common_query::WriteCompletion::with_progress(
                std::future::ready(common_query::WriteProgress {
                    affected_rows: 4,
                    error: None,
                }),
            ));
        let output = merge_exemplar_outputs(vec![sync, pending]).unwrap();
        assert_eq!(output.extract_rows_and_cost(), (6, 8));
        assert_eq!(output.write_progress().await.into_result().unwrap(), 6);
    }

    #[tokio::test]
    async fn exemplar_partial_failure_preserves_confirmed_rows() {
        let ctx = Arc::new(default_ctx().with_confirmed_writes());
        let mut outputs = vec![Output::new_with_affected_rows(3)];
        let error = TableNotFoundSnafu {
            table_name: "phy_b_metrics_exemplar",
        }
        .build();
        record_exemplar_failure(&mut outputs, error, &ctx)
            .await
            .unwrap();
        let output = merge_exemplar_outputs(outputs).unwrap();
        let progress = ExemplarDrops {
            unresolved_source: 0,
            missing_destination_tag: 0,
        }
        .record_on_success(output)
        .write_progress()
        .await;
        assert_eq!(progress.affected_rows, 3);
        assert!(
            progress
                .error
                .unwrap()
                .to_string()
                .contains("phy_b_metrics_exemplar")
        );
    }

    #[tokio::test]
    async fn exemplar_destinations_follow_logical_backings() {
        let cpu = logical_float(51, "cpu", "phy_a");
        let disk = logical_float(52, "disk", "phy_b");
        let latency = make_custom_table_ref_with_options(
            53,
            DEFAULT_SCHEMA_NAME,
            "latency",
            METRIC_ENGINE_NAME,
            greptime_timestamp(),
            TimeUnit::Microsecond,
            &[(
                greptime_native_histogram(),
                native_histogram_value_type().clone(),
            )],
            &["job"],
            &[(LOGICAL_TABLE_METADATA_KEY, "phy_a_metrics_native_histogram")],
        );
        let (inserter, executor, _, _, _) =
            make_ddl_test_harness(&[&cpu, &disk, &latency], false).await;
        let batch = ExemplarBatch::try_new(
            ["cpu", "latency", "disk"]
                .into_iter()
                .map(|metric| Exemplar {
                    metric: metric.into(),
                    series_labels: BTreeMap::from([("job".into(), "api".into())]).into(),
                    timestamp: 1_000,
                    value: 1.5,
                    labels: BTreeMap::new(),
                })
                .collect(),
        )
        .unwrap();
        let resolved = inserter
            .resolve_exemplar_sources(&batch, &default_ctx(), &[], &executor)
            .await
            .unwrap();
        let groups = batch
            .partition_by_destination(|name| &resolved[name].destination_table)
            .unwrap();
        assert_eq!(
            groups["phy_a_metrics_exemplar"].sources(),
            &BTreeSet::from(["cpu".into(), "latency".into()])
        );
        assert_eq!(groups["phy_b_metrics_exemplar"].len(), 1);
    }

    #[tokio::test]
    async fn incompatible_exemplar_destination_precedes_source_alter() {
        let disk = logical_float(52, "disk", "phy_b");
        let collision = metric_physical("phy_b_metrics_exemplar", "narthex", false);
        let (inserter, executor, ddl, _, _) =
            make_ddl_test_harness(&[&disk, &collision], true).await;
        let error = inserter
            .handle_exemplar_inserts(exemplar_drop_count_batch(), default_ctx(), &executor, &[])
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("phy_b_metrics_exemplar requires Mito"),
            "{error}"
        );
        assert!(ddl.requests.lock().unwrap().is_empty());
    }

    /// A request that fails because the destination is missing and automatic DDL is
    /// disabled must not count the unresolved source it dropped, or every client retry
    /// counts it again.
    #[tokio::test]
    async fn test_exemplar_unresolved_source_count_skips_failed_destination() {
        let _guard = EXEMPLAR_DROP_METRIC_TEST_LOCK.lock().await;
        let [physical, cpu, disk] = exemplar_drop_count_sources();
        let (inserter, executor, _ddl, _catalog, _kv_backend) =
            make_ddl_test_harness(&[&physical, &cpu, &disk], false).await;
        let unresolved_before = exemplar_dropped_count("unresolved_source");
        let err = inserter
            .handle_exemplar_inserts(exemplar_drop_count_batch(), default_ctx(), &executor, &[])
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("auto-create table is disabled"),
            "{err}"
        );
        assert_eq!(
            exemplar_dropped_count("unresolved_source"),
            unresolved_before
        );
    }

    /// The exemplar destination with only the `job` tag, so `disk{host}` is dropped.
    fn exemplar_drop_count_destination() -> TableInfoRef {
        test_exemplar_table_info(
            83,
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            &["job"],
            false,
        )
    }

    /// Writes the drop-count batch and returns its written rows, or the write's error whether
    /// the call fails or, with confirmed writes, its write progress reports the failure.
    async fn write_exemplar_drop_count_batch(
        inserter: &Inserter,
        executor: &StatementExecutor,
        ctx: QueryContextRef,
    ) -> std::result::Result<usize, String> {
        match inserter
            .handle_exemplar_inserts(exemplar_drop_count_batch(), ctx, executor, &[])
            .await
        {
            Ok(output) => output
                .write_progress()
                .await
                .into_result()
                .map_err(|error| error.to_string()),
            Err(error) => Err(error.to_string()),
        }
    }

    /// The destination lacks `host`, so `disk` is dropped for a missing destination tag. A
    /// failed write counts neither drop, whether it returns `Err` or, with the confirmed
    /// writes remote write and OTLP use, reports the failure through its write progress. The
    /// retry against a healthy datanode counts each drop once.
    #[tokio::test]
    async fn test_exemplar_missing_destination_tag_count_skips_failed_write() {
        let _guard = EXEMPLAR_DROP_METRIC_TEST_LOCK.lock().await;
        let [physical, cpu, disk] = exemplar_drop_count_sources();
        let destination = exemplar_drop_count_destination();
        let destination_table = table::dist_table::DistTable::table(destination.clone());
        for ctx in [
            Arc::new(default_ctx().with_confirmed_writes()),
            default_ctx(),
        ] {
            let unresolved_before = exemplar_dropped_count("unresolved_source");
            let missing_tag_before = exemplar_dropped_count("missing_destination_tag");
            for is_datanode_failing in [true, false] {
                let (datanode_tx, _datanode_rx) = mpsc::unbounded_channel();
                let (flownode_tx, _flownode_rx) = mpsc::unbounded_channel();
                let node_manager = Arc::new(RecordingNodeManager {
                    datanode_dispatch: datanode_tx,
                    flownode_dispatch: flownode_tx,
                    gates: Arc::new(std::sync::Mutex::new(HashMap::new())),
                    fail_flownode: false,
                    fail_datanode: is_datanode_failing,
                    reject_region: None,
                    reject_entries: Arc::new(std::sync::Mutex::new(Default::default())),
                    zero_ack: false,
                });
                let (inserter, executor, _ddl, _catalog, kv_backend) =
                    make_ddl_test_harness_with_node_manager(
                        &[&physical, &cpu, &disk, &destination_table],
                        false,
                        node_manager,
                    )
                    .await;
                register_unpartitioned_table_route(&kv_backend, &destination).await;
                let written =
                    write_exemplar_drop_count_batch(&inserter, &executor, ctx.clone()).await;
                let confirmed = ctx.confirmed_writes();
                if is_datanode_failing {
                    assert!(written.is_err(), "confirmed: {confirmed}");
                    assert_eq!(
                        (
                            exemplar_dropped_count("unresolved_source"),
                            exemplar_dropped_count("missing_destination_tag"),
                        ),
                        (unresolved_before, missing_tag_before),
                        "drops counted for a failed write, confirmed: {confirmed}"
                    );
                } else {
                    assert_eq!(written, Ok(1), "confirmed: {confirmed}");
                }
            }
            assert_eq!(
                (
                    exemplar_dropped_count("unresolved_source"),
                    exemplar_dropped_count("missing_destination_tag"),
                ),
                (unresolved_before + 1, missing_tag_before + 1),
                "confirmed: {}",
                ctx.confirmed_writes()
            );
        }
    }

    struct FailingBatcher;

    #[async_trait::async_trait]
    impl PendingRowsBatcher for FailingBatcher {
        async fn acquire(&self, _: usize, _: u64) -> Result<PendingRowsPermit> {
            Ok(Arc::new(()))
        }

        async fn submit(
            &self,
            _table_info: TableInfoRef,
            _batch: arrow::record_batch::RecordBatch,
            _ctx: QueryContextRef,
            _permit: PendingRowsPermit,
        ) -> Result<Output> {
            InvalidInsertRequestSnafu {
                reason: "test batcher failure",
            }
            .fail()
        }
    }

    /// With confirmed writes, `collect_batcher_outputs` reports a batcher failure through the
    /// output's write progress, so the drops must wait for that progress as well.
    #[tokio::test]
    async fn test_exemplar_drop_count_skips_failed_confirmed_batch() {
        let _guard = EXEMPLAR_DROP_METRIC_TEST_LOCK.lock().await;
        let [physical, cpu, disk] = exemplar_drop_count_sources();
        let destination = exemplar_drop_count_destination();
        let destination_table = table::dist_table::DistTable::table(destination.clone());
        let (harness_inserter, executor, _ddl, catalog, kv_backend) =
            make_ddl_test_harness(&[&physical, &cpu, &disk, &destination_table], false).await;
        register_unpartitioned_table_route(&kv_backend, &destination).await;
        let inserter = Inserter::new(
            catalog,
            harness_inserter.partition_manager().clone(),
            Arc::new(MockDatanodeManager::new(NaiveDatanodeHandler)),
            Arc::new(new_table_flownode_set_cache(
                String::new(),
                Cache::new(100),
                kv_backend,
            )),
            false,
        )
        .with_pending_rows_batcher(Some(Arc::new(FailingBatcher)));
        let mut ctx = default_ctx().with_confirmed_writes();
        ctx.set_batching_enabled(true);
        let unresolved_before = exemplar_dropped_count("unresolved_source");
        let missing_tag_before = exemplar_dropped_count("missing_destination_tag");

        let written = write_exemplar_drop_count_batch(&inserter, &executor, Arc::new(ctx)).await;

        let error = written.unwrap_err();
        assert!(error.contains("test batcher failure"), "{error}");
        assert_eq!(
            (
                exemplar_dropped_count("unresolved_source"),
                exemplar_dropped_count("missing_destination_tag"),
            ),
            (unresolved_before, missing_tag_before)
        );
    }

    #[tokio::test]
    async fn test_reserved_table_keeps_canonical_schema_when_absent_and_present() {
        let (inserter, executor, ddl, catalog, kv_backend) =
            make_ddl_test_harness(&[], false).await;
        common_meta::key::TableMetadataManager::new(kv_backend)
            .schema_manager()
            .create(
                common_meta::key::schema_name::SchemaNameKey::new(
                    DEFAULT_CATALOG_NAME,
                    DEFAULT_PRIVATE_SCHEMA_NAME,
                ),
                None,
                true,
            )
            .await
            .unwrap();

        let make_reserved_reqs = || RowInsertRequests {
            inserts: vec![float_request(
                common_catalog::consts::SEMANTIC_RELATIONSHIPS_DECLARED_TABLE_NAME,
                "confidence",
                &[],
            )],
        };

        let ctx = Arc::new(QueryContext::with(
            DEFAULT_CATALOG_NAME,
            DEFAULT_PRIVATE_SCHEMA_NAME,
        ));

        let mut absent_reqs = make_reserved_reqs();
        let result = inserter
            .create_or_alter_tables_on_demand(
                &mut absent_reqs,
                &ctx,
                AutoCreateTableType::LastNonNull,
                &executor,
                true,
                false,
                None,
            )
            .await
            .unwrap();
        assert_eq!(ddl.requests.lock().unwrap().len(), 1);
        let absent_names =
            schema_column_names(&absent_reqs.inserts[0].rows.as_ref().unwrap().schema);
        assert_eq!(absent_names, vec![greptime_timestamp(), "confidence"]);
        let created_info = result.table_infos[&50].clone();
        assert_eq!(
            created_info
                .meta
                .schema
                .timestamp_column()
                .unwrap()
                .name
                .as_str(),
            common_catalog::consts::OBSERVED_AT_COLUMN
        );

        catalog
            .register_table_sync(catalog::RegisterTableRequest {
                catalog: created_info.catalog_name.clone(),
                schema: created_info.schema_name.clone(),
                table_name: created_info.name.clone(),
                table_id: created_info.table_id(),
                table: table::dist_table::DistTable::table(created_info),
            })
            .unwrap();
        ddl.requests.lock().unwrap().clear();

        let mut present_reqs = make_reserved_reqs();
        inserter
            .create_or_alter_tables_on_demand(
                &mut present_reqs,
                &ctx,
                AutoCreateTableType::LastNonNull,
                &executor,
                true,
                false,
                None,
            )
            .await
            .unwrap();
        assert!(ddl.requests.lock().unwrap().is_empty());
        assert_eq!(
            schema_column_names(&present_reqs.inserts[0].rows.as_ref().unwrap().schema),
            absent_names
        );
    }

    #[tokio::test]
    async fn test_existing_trace_table_malformed_partition_hint() {
        let trace_table = make_custom_table_ref(
            60,
            DEFAULT_SCHEMA_NAME,
            TRACE_TABLE_NAME,
            "mito",
            "timestamp",
            TimeUnit::Nanosecond,
            &[("span_name", ConcreteDataType::string_datatype())],
            &[],
        );
        let trace_schema = || {
            vec![
                time_index_column_schema("timestamp", ColumnDataType::TimestampNanosecond),
                field_column_schema("span_name", ColumnDataType::String),
                field_column_schema("extra_attr", ColumnDataType::String),
            ]
        };

        let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
        ctx.set_extension(TRACE_TABLE_PARTITIONS_HINT_KEY, "abc");
        let ctx = Arc::new(ctx);
        for auto_create_table in [true, false] {
            let (inserter, executor, ddl, _catalog, kv_backend) =
                make_ddl_test_harness(&[&trace_table], auto_create_table).await;
            register_unpartitioned_table_route(&kv_backend, &trace_table.table_info()).await;
            let result = inserter
                .ensure_trace_table_on_demand(
                    TRACE_TABLE_NAME,
                    trace_schema(),
                    true,
                    &ctx,
                    &executor,
                )
                .await;
            // Disabled auto-create never alters the table, so the hint is unused.
            if auto_create_table {
                let err = result.unwrap_err();
                assert!(
                    err.to_string()
                        .contains("Failed to parse trace_table_partitions: abc"),
                    "{err}"
                );
            } else {
                result.unwrap();
            }
            assert!(ddl.requests.lock().unwrap().is_empty());
        }
    }

    /// Registers a two-region sparse table partitioned by `a`: region 2 holds
    /// `a < 10` and region 1 holds `a >= 10`.
    async fn register_two_region_sparse_table(
        kv_backend: &common_meta::kv_backend::KvBackendRef,
        table_id: u32,
    ) -> Arc<TableInfo> {
        use common_meta::key::TableMetadataManager;
        use common_meta::key::table_route::TableRouteValue;
        use common_meta::rpc::router::{Region, RegionRoute};
        use partition::expr::{Operand, PartitionExpr, RestrictedOp};

        let mut info = new_test_table_info(table_id, "sparse_bulk", [1, 2].into_iter());
        info.meta.engine = default_engine().to_string();
        info.meta.options.extra_options.insert(
            store_api::metric_engine_consts::PRIMARY_KEY_ENCODING.into(),
            "sparse".into(),
        );
        let route = |region: u32, expr: PartitionExpr| RegionRoute {
            region: Region {
                id: RegionId::new(table_id, region),
                name: format!("r{region}"),
                attrs: BTreeMap::new(),
                partition_expr: expr.as_json_str().unwrap(),
            },
            leader_peer: Some(common_meta::peer::Peer::new(u64::from(region), "")),
            follower_peers: vec![],
            leader_state: None,
            leader_down_since: None,
            write_route_policy: None,
        };
        let below = PartitionExpr::new(
            Operand::Column("a".to_string()),
            RestrictedOp::Lt,
            Operand::Value(datatypes::value::Value::Int32(10)),
        );
        let above = PartitionExpr::new(
            Operand::Column("a".to_string()),
            RestrictedOp::GtEq,
            Operand::Value(datatypes::value::Value::Int32(10)),
        );
        TableMetadataManager::new(kv_backend.clone())
            .create_table_metadata(
                info.clone(),
                TableRouteValue::physical(vec![route(2, below), route(1, above)]),
                std::collections::HashMap::new(),
            )
            .await
            .unwrap();
        Arc::new(info)
    }

    #[tokio::test]
    async fn sparse_bulk_markers_follow_the_acknowledged_region() {
        use arrow::array::{Int32Array, TimestampMillisecondArray};
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};

        let _guard = lock_notification_metrics().await;
        let table_id = 20;
        let batch = || {
            let schema = Arc::new(ArrowSchema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new(
                    "ts",
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    false,
                ),
            ]));
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from(vec![1, 1, 20, 20])),
                    Arc::new(TimestampMillisecondArray::from(vec![10, 20, 70, 80])),
                ],
            )
            .unwrap()
        };
        // Both regions carry the same row count, so only the marker values can tell
        // which region storage actually acknowledged. Rejecting either region keeps
        // the successful sibling's own markers: no ordering can attach the other one.
        for (rejected, expected) in [(1u32, vec![10, 20]), (2, vec![70, 80])] {
            // Each attempt needs its own backend: the mocked one owns table metadata.
            let kv_backend = prepare_mocked_backend().await;
            let table_info = register_two_region_sparse_table(&kv_backend, table_id).await;
            let (inserter, mut datanode_rx, mut flownode_rx) = ack_test_inserter(
                &kv_backend,
                0,
                Some(RegionId::new(table_id, rejected).as_u64()),
                Vec::new(),
                false,
            )
            .await;
            cache_test_flow(
                &inserter.table_flownode_set_cache,
                CreateFlow {
                    flow_id: 1,
                    source_table_ids: vec![table_id],
                    partition_to_peer_mapping: vec![(0, flownode_peer())],
                },
            )
            .await;
            let mut ctx = QueryContext::with(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME);
            ctx.set_write_progress(Arc::new(session::write_progress::WriteProgress::default()));
            let progress = ctx.write_progress().cloned().unwrap();
            let ctx = Arc::new(ctx.with_confirmed_writes());
            let output = inserter
                .dispatch_sparse_bulk_batch(&table_info, batch(), &ctx, false, 0, None)
                .await
                .unwrap();
            assert!(
                matches!(output.data, OutputData::AffectedRows(2)),
                "rejected={rejected}"
            );
            assert_eq!(2, progress.written(), "rejected={rejected}");
            let mut dispatched = Vec::new();
            while let Ok(rows) = datanode_rx.try_recv() {
                dispatched.push(rows);
            }
            assert_eq!(vec![2, 2], dispatched, "rejected={rejected}");
            let (_, notified) = tokio::time::timeout(Duration::from_secs(5), flownode_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(1, notified.requests.len(), "rejected={rejected}");
            assert_eq!(table_id, notified.requests[0].table_id);
            assert_eq!(
                expected, notified.requests[0].timestamps,
                "rejected={rejected}"
            );
            assert!(flownode_rx.try_recv().is_err(), "rejected={rejected}");
            settle_flow_budget(&inserter).await;
        }
    }

    #[tokio::test]
    async fn rebuilt_entry_markers_follow_the_rebuilt_payload() {
        use api::v1::region::{InsertRequests as PayloadInserts, region_request::Body};

        let kv_backend = prepare_mocked_backend().await;
        let cache = Arc::new(new_table_flownode_set_cache(
            String::new(),
            Cache::new(10),
            kv_backend.clone(),
        ));
        cache_test_flow(
            &cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, flownode_peer())],
            },
        )
        .await;
        let table_infos = HashMap::from_iter([
            (
                1,
                Arc::new(new_test_table_info(1, "source", [1].into_iter())),
            ),
            (
                2,
                Arc::new(new_test_table_info(2, "plain", [1].into_iter())),
            ),
        ]);
        let body = |table_id: TableId, timestamps: &[i64]| {
            Body::Inserts(PayloadInserts {
                requests: vec![timestamp_insert(table_id, 1, timestamps)],
            })
        };

        // The marker follows the payload the rebuilt entry will receive.
        let task = FlowNotificationTask::new(&cache, table_infos.clone(), std::iter::once(1)).await;
        let entry = task.row_entry(&timestamp_insert(1, 1, &[10]));
        let rebuilt = entry
            .rebuild(&body(1, &[70, 71]), &table_infos[&1])
            .expect("a subscribed entry is notified");
        assert_eq!(2, rebuilt.expected_rows());
        rebuilt.acknowledge();
        assert_eq!(vec![(1, vec![70, 71])], drained_markers(&task));

        // A table without a subscriber only keeps validating its acknowledgement size.
        let unsubscribed =
            FlowNotificationTask::new(&cache, table_infos.clone(), std::iter::once(2)).await;
        let entry = unsubscribed.row_entry(&timestamp_insert(2, 1, &[10]));
        let rebuilt = entry
            .rebuild(&body(2, &[70]), &table_infos[&2])
            .expect("an unsubscribed entry still groups its acknowledgement");
        assert_eq!(1, rebuilt.expected_rows());
        rebuilt.acknowledge();
        assert!(drained_markers(&unsubscribed).is_empty());
    }

    #[tokio::test]
    async fn rebuilt_entry_markers_use_the_refreshed_table_schema() {
        use api::v1::region::{InsertRequests as PayloadInserts, region_request::Body};
        use datatypes::schema::{ColumnDefaultConstraint, SchemaBuilder};
        use datatypes::value::Value as DataValue;

        let kv_backend = prepare_mocked_backend().await;
        let cache = Arc::new(new_table_flownode_set_cache(
            String::new(),
            Cache::new(10),
            kv_backend.clone(),
        ));
        cache_test_flow(
            &cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, flownode_peer())],
            },
        )
        .await;
        // A constant default the datanode fills in for an omitted time index once the
        // table is altered between the first attempt and the route refresh.
        let source_info = |default: i64| {
            let time_index = ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true)
            .with_default_constraint(Some(ColumnDefaultConstraint::Value(DataValue::Timestamp(
                Timestamp::new_millisecond(default),
            ))))
            .unwrap();
            let mut info = new_test_table_info(1, "source", [1].into_iter());
            info.meta.schema = Arc::new(
                SchemaBuilder::try_from_columns(vec![
                    ColumnSchema::new("a", ConcreteDataType::int32_datatype(), true),
                    time_index,
                ])
                .unwrap()
                .build()
                .unwrap(),
            );
            Arc::new(info)
        };
        let original = source_info(197_000);
        let refreshed = source_info(297_000);
        let omitted = RegionInsertRequest {
            region_id: RegionId::new(1, 1).as_u64(),
            rows: Some(Rows {
                schema: vec![field_column_schema("a", ColumnDataType::Int32)],
                rows: vec![Row {
                    values: vec![ValueData::I32Value(1).into()],
                }],
            }),
            ..Default::default()
        };
        let task = FlowNotificationTask::new(
            &cache,
            HashMap::from_iter([(1, original)]),
            std::iter::once(1),
        )
        .await;
        let entry = task.row_entry(&omitted);
        let body = Body::Inserts(PayloadInserts {
            requests: vec![omitted],
        });
        let rebuilt = entry
            .rebuild(&body, &refreshed)
            .expect("the refreshed entry is notified");
        assert_eq!(1, rebuilt.expected_rows());
        rebuilt.acknowledge();
        // The marker takes the refreshed default, not the stale one of the first attempt.
        assert_eq!(vec![(1, vec![297_000])], drained_markers(&task));
    }

    #[tokio::test]
    async fn unsubscribed_write_group_keeps_plain_dispatch() {
        let kv_backend = prepare_mocked_backend().await;
        let cache = Arc::new(new_table_flownode_set_cache(
            String::new(),
            Cache::new(10),
            kv_backend.clone(),
        ));
        cache_test_flow(
            &cache,
            CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1],
                partition_to_peer_mapping: vec![(0, flownode_peer())],
            },
        )
        .await;
        let table_infos = HashMap::from_iter([
            (
                1,
                Arc::new(new_test_table_info(1, "source", [1].into_iter())),
            ),
            (
                2,
                Arc::new(new_test_table_info(2, "plain", [1].into_iter())),
            ),
        ]);
        let requests = vec![timestamp_insert(1, 1, &[10]), timestamp_insert(1, 2, &[70])];

        let subscribed =
            FlowNotificationTask::new(&cache, table_infos.clone(), std::iter::once(1)).await;
        assert_eq!(
            requests.len(),
            subscribed.row_notifications(&requests).len()
        );

        // Table 2 has no flow: its own writes get no placeholder entry that would switch
        // them to the partial-result send path.
        let unsubscribed = FlowNotificationTask::new(&cache, table_infos, std::iter::once(2)).await;
        let plain_requests = vec![timestamp_insert(2, 1, &[10]), timestamp_insert(2, 2, &[70])];
        assert!(unsubscribed.row_notifications(&plain_requests).is_empty());
    }
}
