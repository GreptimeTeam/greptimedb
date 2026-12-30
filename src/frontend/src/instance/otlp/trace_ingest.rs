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

use std::collections::{BTreeMap, HashMap, HashSet, btree_map};
use std::mem;
use std::sync::Arc;

use api::helper::ColumnDataTypeWrapper;
use api::v1::alter_table_expr::Kind;
use api::v1::{
    AlterTableExpr, ColumnDataType, ColumnSchema, ModifyColumnType, ModifyColumnTypes,
    RowInsertRequest, RowInsertRequests, Rows, Value,
};
use client::Output;
use common_batcher::request_limiter::RequestLimiter;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_meta::rpc::ddl::TriggerReason;
use common_query::WriteCompletion;
use common_telemetry::{debug, warn};
use datatypes::prelude::ConcreteDataType;
use moka::sync::Cache;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use pipeline::PipelineWay;
use prometheus::IntCounter;
use servers_api::error::{self, Result as ServerResult};
use servers_api::otlp;
use servers_api::otlp::coerce::{
    coerce_value_data, is_supported_trace_coercion, trace_value_datatype,
};
use servers_api::otlp::trace::span::{TraceSpan, TraceSpanGroup};
use servers_api::otlp::trace::v1::{TraceBatchSchema, TraceBinaryType, TraceRetryColumns};
use servers_api::otlp::trace::{SERVICE_NAME_COLUMN, TraceAuxData};
use servers_api::query_handler::TraceIngestOutcome;
use session::context::QueryContextRef;
use snafu::{IntoError, ResultExt};
use table::requests::{
    SEMANTIC_ENTITY_SERVICE_ID, SEMANTIC_PIPELINE, SEMANTIC_SIGNAL_TYPE, SEMANTIC_SOURCE,
    SEMANTIC_TRACE_CONVENTIONS, SEMANTIC_VALUE_MIXED, SEMANTIC_VALUE_UNKNOWN, SIGNAL_TYPE_TRACE,
    SOURCE_OPENTELEMETRY, TABLE_DATA_MODEL_TRACE_V1, TABLE_DATA_MODEL_TRACE_V2,
};
use table::table_name::TableName;
use tokio::sync::OwnedSemaphorePermit;

use crate::instance::Instance;
use crate::instance::otlp::trace_semconv::trace_semconv_fixed_type;
use crate::instance::otlp::trace_types::{
    PendingTraceColumnRewrite, PreparedTraceColumnRewrites, TraceColumnRewriteError,
    choose_trace_reconcile_decision, enrich_trace_reconcile_error,
    is_trace_reconcile_candidate_type, prepare_trace_column_rewrites,
    prepare_trace_column_rewrites_with, push_observed_trace_type, truncate_for_diagnostics,
};
use crate::metrics::{
    OTLP_TRACE_AUX_CACHE_HIT, OTLP_TRACE_AUX_CACHE_MISS, OTLP_TRACES_FAILURE_COUNT,
    OTLP_TRACES_ROWS,
};

/// Confirmed auxiliary writes, shared across requests and instance clones.
///
/// External mutations do not invalidate cached keys, so ingestion can skip
/// recreating a deleted row until the key is evicted or the frontend restarts.
#[derive(Clone)]
pub(crate) struct TraceAuxCache {
    entries: Cache<TraceAuxCacheKey, ()>,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct TraceAuxCacheKey {
    table: Arc<TableName>,
    entry: TraceAuxEntry,
}

impl TraceAuxCacheKey {
    /// Estimated key memory, excluding cache and allocator overhead.
    fn size(&self) -> usize {
        let entry_size = match &self.entry {
            TraceAuxEntry::Service(service) => service.capacity(),
            TraceAuxEntry::Operation(service, span, kind) => {
                service.capacity() + span.capacity() + kind.capacity()
            }
        };
        // Charge the shared table name per entry to keep the estimate conservative.
        mem::size_of::<Self>()
            + mem::size_of::<TableName>()
            + self.table.catalog_name.capacity()
            + self.table.schema_name.capacity()
            + self.table.table_name.capacity()
            + entry_size
    }
}

#[derive(Clone, Hash, PartialEq, Eq)]
enum TraceAuxEntry {
    Service(String),
    Operation(String, String, String),
}

impl TraceAuxCache {
    /// Creates a cache with an estimated byte budget; zero disables caching.
    pub(crate) fn new(max_size: u64) -> Self {
        Self {
            entries: Cache::builder()
                .max_capacity(max_size)
                .weigher(|key: &TraceAuxCacheKey, _: &()| {
                    u32::try_from(key.size()).unwrap_or(u32::MAX)
                })
                .build(),
        }
    }

    /// Removes confirmed writes and returns keys to remember after insertion.
    /// Only the first cache check in a request supplies metrics.
    fn filter(
        &self,
        table: TableName,
        aux_data: &mut TraceAuxData,
        metrics: Option<(&IntCounter, &IntCounter)>,
    ) -> Vec<TraceAuxCacheKey> {
        let lookups = aux_data.services.len() + aux_data.operations.len();
        let table = Arc::new(table);
        let mut pending = Vec::new();
        let mut retain = |entry| {
            let key = TraceAuxCacheKey {
                table: table.clone(),
                entry,
            };
            if self.entries.get(&key).is_some() {
                false
            } else {
                pending.push(key);
                true
            }
        };
        aux_data
            .services
            .retain(|service| retain(TraceAuxEntry::Service(service.clone())));
        aux_data.operations.retain(|(service, span, kind)| {
            retain(TraceAuxEntry::Operation(
                service.clone(),
                span.clone(),
                kind.clone(),
            ))
        });
        if let Some((hits, misses)) = metrics {
            hits.inc_by((lookups - pending.len()) as u64);
            misses.inc_by(pending.len() as u64);
        }
        pending
    }

    fn record(&self, keys: Vec<TraceAuxCacheKey>) {
        for key in keys {
            self.entries.insert(key, ());
        }
    }

    /// Reserves background capacity only for misses, without holding a cache lock.
    async fn acquire_for_misses(
        &self,
        limiter: &RequestLimiter,
        table: TableName,
        mut aux_data: TraceAuxData,
        metrics: (&IntCounter, &IntCounter),
    ) -> ServerResult<Option<Arc<OwnedSemaphorePermit>>> {
        self.filter(table.clone(), &mut aux_data, Some(metrics));
        if aux_data.is_empty() {
            return Ok(None);
        }
        let permit = limiter
            .acquire()
            .await
            .map_err(|_| error::BatcherChannelClosedSnafu.build())?;
        // Another request may have confirmed these entries while admission waited.
        self.filter(table, &mut aux_data, None);
        Ok((!aux_data.is_empty()).then_some(permit))
    }
}

/// Merge converted V2 rows only when their fixed schemas agree.
fn merge_trace_v2_rows(rows: &mut Rows, batch: Rows) -> ServerResult<()> {
    if rows.schema.is_empty() {
        rows.schema = batch.schema;
    } else {
        snafu::ensure!(
            rows.schema == batch.schema,
            error::InternalSnafu {
                err_msg: "Trace V2 schema mismatch while merging spans",
            }
        );
    }
    rows.rows.extend(batch.rows);
    Ok(())
}

const TRACE_FAILURE_MESSAGE_LIMIT: usize = 4;

/// Maximum characters of a failure cause echoed to the client and the log.
const TRACE_FAILURE_CAUSE_LIMIT: usize = 256;

/// Determines how trace ingestion responds to a failure before a write is dispatched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChunkFailureReaction {
    RetryPerSpan,
    DiscardChunk,
    Propagate,
}

impl ChunkFailureReaction {
    fn as_metric_label(self) -> &'static str {
        match self {
            Self::RetryPerSpan => "retry_per_span",
            Self::DiscardChunk => "discard_chunk",
            Self::Propagate => "propagate_failure",
        }
    }
}

/// Shared dependencies and request metadata used while ingesting trace chunks.
struct TraceChunkIngestContext<'a> {
    pipeline: &'a PipelineWay,
    table_name: &'a str,
}

/// Accumulates trace outcomes, auxiliary rows, and bounded failure details.
struct TraceIngestState {
    needs_aux_write: bool,
    aux_data: TraceAuxData,
    pending_aux_data: Vec<(TraceAuxData, Vec<WriteCompletion>)>,
    outcome: TraceIngestOutcome,
    failure_messages: TraceFailureMessages,
}

impl TraceIngestState {
    fn add_aux_data(&mut self, aux_data: TraceAuxData, completions: Vec<WriteCompletion>) {
        if completions.is_empty() {
            self.aux_data.services.extend(aux_data.services);
            self.aux_data.operations.extend(aux_data.operations);
        } else if !aux_data.is_empty() {
            self.pending_aux_data.push((aux_data, completions));
        }
    }
}

/// Keeps confirmed chunks even if another chunk fails or loses its completion sender.
async fn confirmed_trace_aux_data(
    pending: Vec<(TraceAuxData, Vec<WriteCompletion>)>,
) -> TraceAuxData {
    let results = futures::future::join_all(pending.into_iter().map(
        |(aux_data, completions)| async move {
            for completion in completions {
                completion.wait().await?;
            }
            Ok::<_, BoxedError>(aux_data)
        },
    ))
    .await;
    let mut confirmed = TraceAuxData::default();
    for result in results {
        match result {
            Ok(aux_data) => {
                confirmed.services.extend(aux_data.services);
                confirmed.operations.extend(aux_data.operations);
            }
            Err(err) => {
                warn!(err; "Skipping auxiliary trace rows after asynchronous main write failure")
            }
        }
    }
    confirmed
}

/// Bounded, deduplicated failure details for one trace request.
///
/// Occurrences past [`TRACE_FAILURE_MESSAGE_LIMIT`] distinct failures are
/// counted but their keys are dropped: retaining them would let this state grow
/// with the number of distinct bad values in a request.
#[derive(Debug, Default)]
struct TraceFailureMessages {
    entries: Vec<TraceFailureEntry>,
    suppressed_occurrences: usize,
}

#[derive(Debug)]
struct TraceFailureEntry {
    label: &'static str,
    /// Untruncated: two causes can agree on a truncated prefix and differ
    /// exactly where the actionable detail is.
    key: String,
    message: String,
    occurrences: usize,
}

impl TraceFailureMessages {
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// How a v1 chunk should be reconciled when it is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TraceChunkSchemaState {
    Prepared,
    ReconcilePerChunk,
}

impl TraceChunkSchemaState {
    fn mark_for_reconcile(&mut self) {
        if matches!(self, Self::Prepared) {
            *self = Self::ReconcilePerChunk;
        }
    }
}

/// Sparse representation retained for a v1 trace chunk.
struct TraceChunkRetry {
    table_name: String,
    schema: Vec<ColumnSchema>,
    rows: Vec<TraceRetryRow>,
}

/// The projected retry values and identifying metadata for one span.
struct TraceRetryRow {
    span_metadata: TraceSpanMetadata,
    values: Vec<TraceRetryValue>,
}

/// One retry cell and the logical type to restore before insertion.
struct TraceRetryValue {
    column_index: usize,
    value: Value,
    schema_type: Option<TraceRetrySchemaType>,
}

/// The scalar or binary logical type recorded for a retry value.
enum TraceRetrySchemaType {
    Scalar(ColumnDataType),
    Binary(TraceBinaryType),
}

/// Span identity and operation fields retained after request conversion.
struct TraceSpanMetadata {
    trace_id: String,
    span_id: String,
    operation: Option<(String, String, String)>,
}

impl From<&TraceSpan> for TraceSpanMetadata {
    fn from(span: &TraceSpan) -> Self {
        Self {
            trace_id: span.trace_id.clone(),
            span_id: span.span_id.clone(),
            operation: span.service_name.as_ref().map(|service_name| {
                (
                    service_name.clone(),
                    span.span_name.clone(),
                    span.span_kind.clone(),
                )
            }),
        }
    }
}

impl TraceSpanMetadata {
    fn add_to_aux_data(self, aux_data: &mut TraceAuxData) {
        if let Some((service_name, span_name, span_kind)) = self.operation {
            aux_data.services.insert(service_name.clone());
            aux_data
                .operations
                .insert((service_name, span_name, span_kind));
        }
    }
}

impl TraceChunkRetry {
    fn try_new(
        table_name: String,
        rows: Rows,
        span_metadata: Vec<TraceSpanMetadata>,
        retry_columns: TraceRetryColumns,
    ) -> ServerResult<Self> {
        let Rows { schema, rows } = rows;
        let row_count = rows.len();
        if row_count != span_metadata.len() {
            return error::InternalSnafu {
                err_msg: format!(
                    "trace row count {} does not match span metadata count {}",
                    row_count,
                    span_metadata.len()
                ),
            }
            .fail();
        }

        let retry_columns_by_index = schema
            .iter()
            .map(|column| retry_columns.get(&column.column_name))
            .collect::<Vec<_>>();
        let mut fixed_columns = Vec::with_capacity(schema.len());
        let mut sparse_columns = vec![Vec::new(); rows.len()];
        for (column_index, retry_column) in retry_columns_by_index.iter().enumerate() {
            let Some(retry_column) = retry_column else {
                fixed_columns.push(column_index);
                continue;
            };
            for present_row in &retry_column.present_rows {
                if *present_row < sparse_columns.len() {
                    sparse_columns[*present_row].push(column_index);
                }
            }
        }

        let mut retry_rows = Vec::with_capacity(rows.len());
        for (row_index, (mut row, span_metadata)) in rows.into_iter().zip(span_metadata).enumerate()
        {
            if row.values.len() > schema.len() {
                return error::InternalSnafu {
                    err_msg: format!(
                        "trace row column count {} exceeds schema column count {}",
                        row.values.len(),
                        schema.len()
                    ),
                }
                .fail();
            }
            let sparse_row = &mut sparse_columns[row_index];
            let mut selected_columns = Vec::with_capacity(fixed_columns.len() + sparse_row.len());
            selected_columns.extend_from_slice(&fixed_columns);
            selected_columns.append(sparse_row);
            selected_columns.sort_unstable();
            selected_columns.dedup();

            let mut values = Vec::with_capacity(selected_columns.len());
            for column_index in selected_columns {
                let column = &schema[column_index];
                let value = row
                    .values
                    .get_mut(column_index)
                    .map(std::mem::take)
                    .unwrap_or_default();
                let value_type = value.value_data.as_ref().and_then(trace_value_datatype);
                let binary_type = if value_type == Some(ColumnDataType::Binary) {
                    retry_columns_by_index[column_index].and_then(|retry_column| {
                        retry_column
                            .binary_types
                            .binary_search_by_key(&row_index, |(row_index, _)| *row_index)
                            .ok()
                            .map(|index| retry_column.binary_types[index].1)
                    })
                } else {
                    None
                };
                let schema_type = binary_type.map(TraceRetrySchemaType::Binary).or_else(|| {
                    value_type
                        .filter(|datatype| {
                            is_trace_reconcile_candidate_type(*datatype)
                                && ColumnDataType::try_from(column.datatype).ok() != Some(*datatype)
                        })
                        .map(TraceRetrySchemaType::Scalar)
                });
                values.push(TraceRetryValue {
                    column_index,
                    value,
                    schema_type,
                });
            }
            retry_rows.push(TraceRetryRow {
                span_metadata,
                values,
            });
        }

        Ok(Self {
            table_name,
            schema,
            rows: retry_rows,
        })
    }

    fn dense_row(
        width: usize,
        cells: impl Iterator<Item = (usize, Value)>,
    ) -> ServerResult<api::v1::Row> {
        let mut values = vec![Value::default(); width];
        for (index, value) in cells {
            let Some(slot) = values.get_mut(index) else {
                return error::InternalSnafu {
                    err_msg: format!("trace retry column index {index} is out of bounds"),
                }
                .fail();
            };
            *slot = value;
        }
        Ok(api::v1::Row { values })
    }

    fn to_request(&self) -> ServerResult<RowInsertRequest> {
        let mut rows = Vec::with_capacity(self.rows.len());
        for row in &self.rows {
            rows.push(Self::dense_row(
                self.schema.len(),
                row.values
                    .iter()
                    .map(|cell| (cell.column_index, cell.value.clone())),
            )?);
        }
        Ok(RowInsertRequest {
            table_name: self.table_name.clone(),
            rows: Some(Rows {
                schema: self.schema.clone(),
                rows,
            }),
        })
    }

    fn into_request_and_metadata(self) -> ServerResult<(RowInsertRequest, Vec<TraceSpanMetadata>)> {
        let mut rows = Vec::with_capacity(self.rows.len());
        let mut metadata = Vec::with_capacity(self.rows.len());
        for row in self.rows {
            rows.push(Self::dense_row(
                self.schema.len(),
                row.values
                    .into_iter()
                    .map(|cell| (cell.column_index, cell.value)),
            )?);
            metadata.push(row.span_metadata);
        }
        Ok((
            RowInsertRequest {
                table_name: self.table_name,
                rows: Some(Rows {
                    schema: self.schema,
                    rows,
                }),
            },
            metadata,
        ))
    }

    fn into_single_span_chunks(self) -> ServerResult<Vec<Self>> {
        let Self {
            table_name,
            schema,
            rows,
        } = self;
        rows.into_iter()
            .map(|row| {
                let (span_metadata, rows_for_insert) = row.into_rows(&schema)?;
                Self::try_new(
                    table_name.clone(),
                    rows_for_insert,
                    vec![span_metadata],
                    TraceRetryColumns::default(),
                )
            })
            .collect()
    }

    #[cfg(test)]
    fn add_to_aux_data(self, aux_data: &mut TraceAuxData) {
        for row in self.rows {
            row.span_metadata.add_to_aux_data(aux_data);
        }
    }
}

impl TraceRetryRow {
    fn into_rows(self, schema: &[ColumnSchema]) -> ServerResult<(TraceSpanMetadata, Rows)> {
        let mut projected_schema = Vec::with_capacity(self.values.len());
        let mut projected_values = Vec::with_capacity(self.values.len());
        for retry_value in self.values {
            let Some(mut column) = schema.get(retry_value.column_index).cloned() else {
                return error::InternalSnafu {
                    err_msg: format!(
                        "trace fallback column index {} is out of bounds",
                        retry_value.column_index
                    ),
                }
                .fail();
            };
            match retry_value.schema_type {
                Some(TraceRetrySchemaType::Scalar(datatype)) => {
                    column.datatype = datatype as i32;
                    column.datatype_extension = None;
                }
                Some(TraceRetrySchemaType::Binary(binary_type)) => {
                    binary_type.apply_to_schema(&mut column);
                }
                None => {}
            }
            projected_schema.push(column);
            projected_values.push(retry_value.value);
        }

        Ok((
            self.span_metadata,
            Rows {
                schema: projected_schema,
                rows: vec![api::v1::Row {
                    values: projected_values,
                }],
            },
        ))
    }
}

/// Request-wide schema observations collected across all v1 trace chunks.
#[derive(Default)]
struct TraceRequestSchema {
    columns: Vec<TraceColumnRequestSchema>,
    column_indexes: HashMap<String, usize>,
}

/// Per-column observations and the resolved target type for a trace request.
struct TraceColumnRequestSchema {
    schema: ColumnSchema,
    batches: BTreeMap<usize, TraceBatchColumnObservation>,
    target_type: Option<ColumnDataType>,
}

/// The schema and value types observed for one column in one chunk.
struct TraceBatchColumnObservation {
    value_types: Vec<ColumnDataType>,
    schema_type: ColumnDataType,
    concrete_type: ConcreteDataType,
}

/// Maps incompatible columns to the chunk indexes that must use fallback.
type TraceSchemaExclusions = HashMap<String, HashSet<usize>>;

/// Table columns to add or widen before inserting the prepared chunks.
struct TraceTablePreAlter {
    ensure_columns: Vec<ColumnSchema>,
    modify_float64_columns: Vec<String>,
    alter_existing: bool,
}

/// Either a ready table-alter plan or the observations that cannot be unified.
enum TraceRequestSchemaPlan {
    Ready(TraceTablePreAlter),
    IncompatibleObservations(TraceSchemaExclusions),
}

impl TraceTablePreAlter {
    fn requires_ddl(&self) -> bool {
        !self.ensure_columns.is_empty() || !self.modify_float64_columns.is_empty()
    }
}

impl TraceRequestSchema {
    fn observe_batch_schema(
        &mut self,
        batch_index: usize,
        schema: &[ColumnSchema],
        batch_schema: &TraceBatchSchema,
    ) -> ServerResult<()> {
        for column in schema {
            if batch_schema.has_incompatible_logical_types_for(&column.column_name) {
                continue;
            }
            let observed_types = batch_schema.value_types(&column.column_name);
            self.observe_trace_column(batch_index, column, None)?;
            if let Some(observed_types) = observed_types {
                for value_type in observed_types {
                    self.observe_trace_column(batch_index, column, Some(*value_type))?;
                }
            }
        }
        Ok(())
    }

    fn observe_retry_chunk(
        &mut self,
        batch_index: usize,
        chunk: &TraceChunkRetry,
    ) -> ServerResult<()> {
        // Split chunks already carry row-projected schemas; untouched chunks keep
        // their original batch schema while observations stay sparse.
        for row in &chunk.rows {
            for retry_value in &row.values {
                let Some(column) = chunk.schema.get(retry_value.column_index) else {
                    return error::InternalSnafu {
                        err_msg: format!(
                            "trace retry column index {} is out of bounds",
                            retry_value.column_index
                        ),
                    }
                    .fail();
                };
                let value_type = retry_value
                    .value
                    .value_data
                    .as_ref()
                    .and_then(trace_value_datatype);
                self.observe_trace_column(batch_index, column, value_type)?;
            }
        }
        Ok(())
    }

    fn observe_trace_column(
        &mut self,
        batch_index: usize,
        schema: &ColumnSchema,
        value_type: Option<ColumnDataType>,
    ) -> ServerResult<()> {
        let column_schema = self.observe_column(schema);
        if let Ok(current_type) = ColumnDataType::try_from(schema.datatype) {
            let observation = match column_schema.batches.entry(batch_index) {
                btree_map::Entry::Occupied(entry) => entry.into_mut(),
                btree_map::Entry::Vacant(entry) => {
                    let wrapper =
                        ColumnDataTypeWrapper::new(current_type, schema.datatype_extension.clone());
                    entry.insert(TraceBatchColumnObservation {
                        value_types: Vec::new(),
                        schema_type: current_type,
                        concrete_type: ConcreteDataType::try_from(wrapper)?,
                    })
                }
            };
            push_observed_trace_type(&mut observation.value_types, current_type);
        }
        if let Some(value_type) = value_type {
            column_schema.observe_type(batch_index, value_type);
        }
        Ok(())
    }

    fn incompatible_schema_observations(
        &self,
        table_schema: Option<&datatypes::schema::Schema>,
    ) -> TraceSchemaExclusions {
        let mut exclusions = HashMap::new();
        for column in &self.columns {
            let existing_type = table_schema
                .and_then(|schema| schema.column_schema_by_name(&column.schema.column_name))
                .and_then(|table_col| {
                    ColumnDataTypeWrapper::try_from(table_col.data_type.clone())
                        .and_then(|wrapper| {
                            let datatype = wrapper.datatype();
                            Ok((datatype, ConcreteDataType::try_from(wrapper)?))
                        })
                        .ok()
                });
            let incompatible_batches = column.incompatible_schema_batches(existing_type);
            if !incompatible_batches.is_empty() {
                exclusions.insert(column.schema.column_name.clone(), incompatible_batches);
            }
        }
        exclusions
    }

    fn resolve_table_schema(
        &mut self,
        table_schema: Option<&datatypes::schema::Schema>,
    ) -> TraceRequestSchemaPlan {
        let mut pre_alter = TraceTablePreAlter {
            ensure_columns: Vec::new(),
            modify_float64_columns: Vec::new(),
            alter_existing: table_schema.is_some(),
        };

        for column in &mut self.columns {
            let Some(current_type) = ColumnDataType::try_from(column.schema.datatype).ok() else {
                continue;
            };
            let observed_types = column.observed_types();

            let existing_type = table_schema
                .and_then(|schema| schema.column_schema_by_name(&column.schema.column_name))
                .and_then(|table_col| {
                    ColumnDataTypeWrapper::try_from(table_col.data_type.clone())
                        .ok()
                        .map(|wrapper| wrapper.datatype())
                });
            let fixed_type = trace_semconv_fixed_type(&column.schema.column_name);

            let needs_reconcile = observed_types
                .iter()
                .copied()
                .any(is_trace_reconcile_candidate_type)
                || existing_type
                    .map(is_trace_reconcile_candidate_type)
                    .unwrap_or(false)
                || fixed_type.is_some();

            let target_type = if needs_reconcile {
                let decision = match choose_trace_reconcile_decision(
                    &column.schema.column_name,
                    &observed_types,
                    existing_type,
                ) {
                    Ok(decision) => decision,
                    Err(_) => {
                        return TraceRequestSchemaPlan::IncompatibleObservations(HashMap::from([
                            (
                                column.schema.column_name.clone(),
                                column.batches.keys().copied().collect(),
                            ),
                        ]));
                    }
                };
                decision
                    .map(|decision| {
                        if decision.requires_alter() {
                            pre_alter
                                .modify_float64_columns
                                .push(column.schema.column_name.clone());
                        }
                        decision.target_type()
                    })
                    .unwrap_or(current_type)
            } else {
                current_type
            };

            column.target_type = Some(target_type);

            if table_schema
                .map(|schema| {
                    schema
                        .column_schema_by_name(&column.schema.column_name)
                        .is_none()
                })
                .unwrap_or(false)
            {
                pre_alter.ensure_columns.push(column.target_schema());
            }
        }

        if table_schema.is_none() {
            pre_alter.ensure_columns = self
                .columns
                .iter()
                .map(TraceColumnRequestSchema::target_schema)
                .collect();
        }

        TraceRequestSchemaPlan::Ready(pre_alter)
    }

    fn prepare_retry_rewrite(
        &self,
        batch_index: usize,
        retry: &TraceChunkRetry,
    ) -> Result<Option<PreparedTraceColumnRewrites>, TraceColumnRewriteError> {
        let pending = self.pending_batch_rewrites(batch_index, &retry.schema);
        if pending.is_empty() {
            return Ok(None);
        }
        prepare_trace_column_rewrites_with(&retry.rows, pending, &retry.table_name, |row, index| {
            // try_new stores selected cells in ascending schema order.
            row.values
                .binary_search_by_key(&index, |cell| cell.column_index)
                .ok()
                .map(|i| &row.values[i].value)
        })
        .map(Some)
    }

    #[cfg(test)]
    fn prepare_request_rewrite(
        &self,
        batch_index: usize,
        request: &RowInsertRequest,
    ) -> Result<Option<PreparedTraceColumnRewrites>, TraceColumnRewriteError> {
        let Some(rows) = request.rows.as_ref() else {
            return Ok(None);
        };
        let pending_rewrites = self.pending_batch_rewrites(batch_index, &rows.schema);
        if pending_rewrites.is_empty() {
            return Ok(None);
        }
        prepare_trace_column_rewrites(&rows.rows, pending_rewrites, &request.table_name).map(Some)
    }

    fn apply_request_rewrite(
        request: &mut RowInsertRequest,
        prepared: PreparedTraceColumnRewrites,
    ) {
        if let Some(rows) = request.rows.as_mut() {
            prepared.apply(rows);
        }
    }

    fn pending_batch_rewrites(
        &self,
        batch_index: usize,
        schema: &[ColumnSchema],
    ) -> Vec<PendingTraceColumnRewrite> {
        let mut pending_rewrites = Vec::new();
        for (col_idx, col_schema) in schema.iter().enumerate() {
            let Some(global_idx) = self.column_indexes.get(&col_schema.column_name).copied() else {
                continue;
            };
            let global_column = &self.columns[global_idx];
            let Some(target_type) = global_column.target_type() else {
                continue;
            };
            if !global_column
                .batches
                .get(&batch_index)
                .is_some_and(|observation| {
                    observation
                        .value_types
                        .iter()
                        .any(|datatype| *datatype != target_type)
                })
            {
                continue;
            }
            pending_rewrites.push(PendingTraceColumnRewrite {
                col_idx,
                target_type,
                column_name: global_column.schema.column_name.clone(),
            });
        }

        pending_rewrites
    }

    #[cfg(test)]
    fn resolved_target_types(&self) -> Vec<Option<ColumnDataType>> {
        self.columns
            .iter()
            .map(|column| column.target_type)
            .collect()
    }

    fn observe_column(&mut self, schema: &ColumnSchema) -> &mut TraceColumnRequestSchema {
        if let Some(index) = self.column_indexes.get(&schema.column_name).copied() {
            return &mut self.columns[index];
        }

        let index = self.columns.len();
        self.columns.push(TraceColumnRequestSchema {
            schema: schema.clone(),
            batches: BTreeMap::new(),
            target_type: None,
        });
        self.column_indexes
            .insert(schema.column_name.clone(), index);
        &mut self.columns[index]
    }
}

impl TraceColumnRequestSchema {
    fn observe_type(&mut self, batch_index: usize, datatype: ColumnDataType) {
        if let Some(observation) = self.batches.get_mut(&batch_index) {
            push_observed_trace_type(&mut observation.value_types, datatype);
        }
    }

    fn observed_types(&self) -> Vec<ColumnDataType> {
        let mut observed_types = Vec::new();
        for datatype in self
            .batches
            .values()
            .flat_map(|observation| &observation.value_types)
        {
            push_observed_trace_type(&mut observed_types, *datatype);
        }
        observed_types
    }

    fn incompatible_schema_batches(
        &self,
        existing_type: Option<(ColumnDataType, ConcreteDataType)>,
    ) -> HashSet<usize> {
        let mut incompatible_batches = HashSet::new();
        if let Some((existing_datatype, existing_concrete_type)) = existing_type {
            for (batch_index, observation) in &self.batches {
                if trace_logical_types_incompatible(
                    observation.schema_type,
                    &observation.concrete_type,
                    existing_datatype,
                    &existing_concrete_type,
                ) {
                    incompatible_batches.insert(*batch_index);
                }
            }
            return incompatible_batches;
        }

        let mut reconcile_candidates = Vec::<&TraceBatchColumnObservation>::new();
        for observation in self
            .batches
            .values()
            .filter(|observation| is_trace_reconcile_candidate_type(observation.schema_type))
        {
            if !reconcile_candidates.iter().any(|candidate| {
                candidate.schema_type == observation.schema_type
                    && candidate.concrete_type == observation.concrete_type
            }) {
                reconcile_candidates.push(observation);
            }
        }
        if !reconcile_candidates.is_empty() {
            for (batch_index, observation) in &self.batches {
                if reconcile_candidates.iter().any(|candidate| {
                    trace_logical_types_incompatible(
                        observation.schema_type,
                        &observation.concrete_type,
                        candidate.schema_type,
                        &candidate.concrete_type,
                    )
                }) {
                    incompatible_batches.insert(*batch_index);
                }
            }
            return incompatible_batches;
        }

        let mut schemas = Vec::<(ColumnDataType, ConcreteDataType, bool)>::new();
        for observation in self.batches.values() {
            if schemas.iter().any(|(observed_datatype, observed_type, _)| {
                *observed_datatype == observation.schema_type
                    && observed_type == &observation.concrete_type
            }) {
                continue;
            }

            let mut conflicts = false;
            for (observed_datatype, observed_type, observed_conflicts) in &mut schemas {
                if trace_logical_types_incompatible(
                    *observed_datatype,
                    observed_type,
                    observation.schema_type,
                    &observation.concrete_type,
                ) {
                    *observed_conflicts = true;
                    conflicts = true;
                }
            }
            schemas.push((
                observation.schema_type,
                observation.concrete_type.clone(),
                conflicts,
            ));
        }

        for (batch_index, observation) in &self.batches {
            if schemas
                .iter()
                .any(|(observed_datatype, observed_type, conflict)| {
                    *observed_datatype == observation.schema_type
                        && observed_type == &observation.concrete_type
                        && *conflict
                })
            {
                incompatible_batches.insert(*batch_index);
            }
        }

        incompatible_batches
    }

    fn target_type(&self) -> Option<ColumnDataType> {
        self.target_type
            .or_else(|| ColumnDataType::try_from(self.schema.datatype).ok())
    }

    fn target_schema(&self) -> ColumnSchema {
        let mut schema = self.schema.clone();
        if let Some(target_type) = self.target_type() {
            schema.datatype = target_type as i32;
        }
        schema
    }
}

impl Instance {
    /// Ingest OTLP trace spans with chunk-level writes and span-level fallback on
    /// deterministic chunk failures.
    pub(super) async fn ingest_trace_spans(
        &self,
        pipeline: &PipelineWay,
        table_name: String,
        mut groups: Vec<TraceSpanGroup>,
        conventions: &str,
        ctx: QueryContextRef,
    ) -> ServerResult<TraceIngestOutcome> {
        let mut failure_messages = TraceFailureMessages::default();
        let rejected_spans = Self::reject_unrepresentable_spans(&mut groups, &mut failure_messages);
        let aux_limiter = self
            .trace_aux_limiter
            .as_ref()
            .filter(|_| ctx.batching_enabled());
        // Reserve once per request, before any main chunks are submitted. Main
        // batcher permits remain independent so multi-chunk requests can progress.
        let aux_permit = if let Some(limiter) = aux_limiter {
            let mut aux_data = TraceAuxData::default();
            for span in groups.iter().flat_map(|group| &group.spans) {
                aux_data.observe_span(span);
            }
            self.trace_aux_cache
                .acquire_for_misses(
                    limiter,
                    TableName::new(ctx.current_catalog(), ctx.current_schema(), &table_name),
                    aux_data,
                    (&OTLP_TRACE_AUX_CACHE_HIT, &OTLP_TRACE_AUX_CACHE_MISS),
                )
                .await?
        } else {
            None
        };
        // Requests without auxiliary admission first check the cache when preparing writes.
        let aux_cache_metrics = aux_limiter
            .is_none()
            .then_some((&*OTLP_TRACE_AUX_CACHE_HIT, &*OTLP_TRACE_AUX_CACHE_MISS));
        let is_trace_v1_model = matches!(pipeline, PipelineWay::OtlpTraceDirectV1);
        let data_model = match pipeline {
            PipelineWay::OtlpTraceDirectV1 => Some(TABLE_DATA_MODEL_TRACE_V1),
            PipelineWay::OtlpTraceDirectV2 => Some(TABLE_DATA_MODEL_TRACE_V2),
            _ => None,
        };

        // Only the main span table gets the identity; the derived `_services` /
        // `_operations` lookup tables keep the unstamped `ctx`.
        let main_ctx = {
            let mut c = (*ctx).clone();
            c.set_extension(SEMANTIC_SIGNAL_TYPE, SIGNAL_TYPE_TRACE);
            c.set_extension(SEMANTIC_SOURCE, SOURCE_OPENTELEMETRY);
            // `service_name` is a tag column in both trace models, so the main span
            // table declares the logical `service` entity (Layer 1 auto-stamp).
            c.set_extension(SEMANTIC_ENTITY_SERVICE_ID, SERVICE_NAME_COLUMN);
            if let Some(data_model) = data_model {
                c.set_extension(SEMANTIC_PIPELINE, data_model);
                c.set_extension(SEMANTIC_TRACE_CONVENTIONS, conventions);
            }
            Arc::new(c)
        };

        if data_model.is_some()
            && let Some(table) = self
                .catalog_manager
                .table(
                    ctx.current_catalog(),
                    &ctx.current_schema(),
                    &table_name,
                    None,
                )
                .await?
        {
            operator::insert::validate_trace_table_model(&table.table_info(), &main_ctx)?;
        }

        let ingest_ctx = TraceChunkIngestContext {
            pipeline,
            table_name: &table_name,
        };
        let mut ingest_state = TraceIngestState {
            // Confirmed hits stay satisfied for this request even if evicted
            // later: cache eviction does not delete the stored lookup rows.
            needs_aux_write: aux_limiter.is_none() || aux_permit.is_some(),
            aux_data: TraceAuxData::default(),
            pending_aux_data: Vec::new(),
            outcome: TraceIngestOutcome {
                rejected_spans,
                ..Default::default()
            },
            failure_messages,
        };

        let main_result: ServerResult<()> = async {
            if is_trace_v1_model {
                let mut request_schema = TraceRequestSchema::default();
                let mut chunks = Vec::new();
                let mut chunk_states = Vec::new();
                // Convert each chunk once, then retain only its sparse values while
                // request-wide schema planning runs.
                for chunk in chunk_spans_across_groups(groups, self.trace_ingest_chunk_size) {
                    let batch_index = chunks.len();
                    let span_metadata = chunk.iter().map(TraceSpanMetadata::from).collect();
                    let (table_data, batch_schema) =
                        otlp::trace::v1::v1_to_main_table_data_with_schema(chunk)?;
                    let (schema, rows) = table_data.into_schema_and_rows();
                    let has_incompatible_logical_types =
                        batch_schema.has_incompatible_logical_types();
                    if !has_incompatible_logical_types {
                        request_schema.observe_batch_schema(batch_index, &schema, &batch_schema)?;
                    }
                    let retry = TraceChunkRetry::try_new(
                        ingest_ctx.table_name.to_string(),
                        Rows { schema, rows },
                        span_metadata,
                        batch_schema.into_retry_columns(),
                    )?;
                    if has_incompatible_logical_types {
                        // A chunk schema cannot hold raw bytes and JSONB in one column.
                        // Plan each span on its own so the conflict only affects the
                        // spans that carry it, not the other columns of the chunk.
                        for retry in retry.into_single_span_chunks()? {
                            request_schema.observe_retry_chunk(chunks.len(), &retry)?;
                            chunks.push(retry);
                            chunk_states.push(TraceChunkSchemaState::Prepared);
                        }
                    } else {
                        chunks.push(retry);
                        chunk_states.push(TraceChunkSchemaState::Prepared);
                    }
                }

                if !chunks.is_empty() {
                    self.ingest_trace_v1_prepared_chunks(
                        &ingest_ctx,
                        request_schema,
                        chunks,
                        chunk_states,
                        main_ctx.clone(),
                        &mut ingest_state,
                    )
                    .await?;
                }
            } else {
                for chunk in chunk_spans_across_groups(groups, self.trace_ingest_chunk_size) {
                    self.ingest_trace_chunk(
                        &ingest_ctx,
                        chunk,
                        main_ctx.clone(),
                        &mut ingest_state,
                    )
                    .await?;
                }
            }

            Ok(())
        }
        .await;

        OTLP_TRACES_ROWS.inc_by(ingest_state.outcome.accepted_spans as u64);

        if !ingest_state.pending_aux_data.is_empty() {
            let pending = std::mem::take(&mut ingest_state.pending_aux_data);
            let instance = self.clone();
            let pipeline = match pipeline {
                PipelineWay::OtlpTraceDirectV1 => PipelineWay::OtlpTraceDirectV1,
                PipelineWay::OtlpTraceDirectV2 => PipelineWay::OtlpTraceDirectV2,
                _ => PipelineWay::OtlpTraceDirectV0,
            };
            let table_name = table_name.clone();
            let ctx = ctx.clone();
            common_runtime::spawn_ingest(async move {
                let _permit = aux_permit;
                let aux_data = confirmed_trace_aux_data(pending).await;
                let result: ServerResult<()> = async {
                    let (requests, keys) = instance.prepare_trace_aux_write(
                        aux_data,
                        &pipeline,
                        &table_name,
                        &ctx,
                        aux_cache_metrics,
                    )?;
                    if !requests.inserts.is_empty() {
                        instance
                            .insert_trace_aux_requests(requests, keys, &pipeline, ctx)
                            .await?;
                    }
                    Ok(())
                }
                .await;
                if let Err(err) = result {
                    OTLP_TRACES_FAILURE_COUNT
                        .with_label_values(&["aux_table_update_failed"])
                        .inc();
                    warn!(table_name, err = ?err, "Failed to write auxiliary trace rows after asynchronous main write");
                }
            });
        }

        if !ingest_state.aux_data.is_empty() {
            // Auxiliary trace tables are derived from accepted spans, so they
            // never create new accepted spans or affect rejected span counts.
            let aux_requests = self.prepare_trace_aux_write(
                std::mem::take(&mut ingest_state.aux_data),
                ingest_ctx.pipeline,
                ingest_ctx.table_name,
                &ctx,
                aux_cache_metrics,
            );

            match aux_requests {
                Ok((aux_requests, pending_aux_keys)) if !aux_requests.inserts.is_empty() => {
                    match self
                        .insert_trace_aux_requests(
                            aux_requests,
                            pending_aux_keys,
                            ingest_ctx.pipeline,
                            ctx,
                        )
                        .await
                    {
                        Ok(output) => {
                            Self::add_trace_write_cost(&mut ingest_state.outcome, output.meta.cost);
                        }
                        Err(err) => {
                            Self::push_trace_failure_message(
                                &mut ingest_state.failure_messages,
                                "aux_table_update_failed",
                                err.status_code().as_ref(),
                                format!(
                                    "Auxiliary trace tables were not fully updated ({})",
                                    err.status_code().as_ref()
                                ),
                            );
                        }
                    }
                }
                // Preserve the existing conversion-error behavior after a
                // successful main write, but never mask an earlier main error.
                Err(err) if main_result.is_ok() => return Err(err),
                Err(err) => Self::push_trace_failure_message(
                    &mut ingest_state.failure_messages,
                    "aux_table_update_failed",
                    err.status_code().as_ref(),
                    format!(
                        "Auxiliary trace tables were not fully updated ({})",
                        err.status_code().as_ref()
                    ),
                ),
                Ok(_) => {}
            }
        }

        main_result?;

        ingest_state.outcome.error_message = Self::finish_trace_failure_message(
            ingest_state.outcome.accepted_spans,
            ingest_state.outcome.rejected_spans,
            ingest_state.failure_messages,
        );

        if let Some(error_message) = &ingest_state.outcome.error_message {
            let accepted_spans = ingest_state.outcome.accepted_spans;
            let rejected_spans = ingest_state.outcome.rejected_spans;
            // A partial success repeats every export interval while the sender
            // keeps emitting the bad value, so only a fully rejected request is
            // worth a warning. Either way the detail reaches the sender: as an
            // OTLP partial success, or as the status message of a 400.
            //
            // The detail embeds attribute keys verbatim, so it goes out as a
            // Debug field; interpolating it would let a newline in an attribute
            // key forge log lines.
            if accepted_spans == 0 && rejected_spans > 0 {
                warn!(
                    table_name = ingest_ctx.table_name,
                    rejected_spans,
                    error_message = ?error_message,
                    "OTLP trace ingest rejected every span"
                );
            } else {
                debug!(
                    table_name = ingest_ctx.table_name,
                    accepted_spans,
                    rejected_spans,
                    error_message = ?error_message,
                    "OTLP trace ingest reported failures"
                );
            }
        }

        Ok(ingest_state.outcome)
    }

    /// Drops spans whose timestamps do not fit the signed nanoseconds stored in
    /// trace tables, recording each as rejected, so every data model reports
    /// them per span instead of failing a chunk after earlier chunks committed.
    fn reject_unrepresentable_spans(
        groups: &mut [TraceSpanGroup],
        failure_messages: &mut TraceFailureMessages,
    ) -> usize {
        let mut rejected = 0;
        for group in groups {
            group.spans.retain(|span| match span.timestamps_nano() {
                Ok(_) => true,
                Err(err) => {
                    rejected += 1;
                    let (cause, shown_cause) = Self::trace_failure_cause(&err);
                    Self::push_trace_failure_message(
                        failure_messages,
                        "span_rejected",
                        &cause,
                        format!(
                            "Rejected span {}:{}: {}",
                            span.trace_id, span.span_id, shown_cause
                        ),
                    );
                    false
                }
            });
        }
        rejected
    }

    fn prepare_trace_aux_write(
        &self,
        mut aux_data: TraceAuxData,
        pipeline: &PipelineWay,
        table_name: &str,
        ctx: &QueryContextRef,
        metrics: Option<(&IntCounter, &IntCounter)>,
    ) -> ServerResult<(RowInsertRequests, Vec<TraceAuxCacheKey>)> {
        let keys = self.trace_aux_cache.filter(
            TableName::new(ctx.current_catalog(), ctx.current_schema(), table_name),
            &mut aux_data,
            metrics,
        );
        if aux_data.is_empty() {
            return Ok((RowInsertRequests::default(), keys));
        }
        let (mut requests, _) =
            otlp::trace::to_grpc_insert_requests_for_aux_tables(aux_data, pipeline, table_name)?;
        // Remove fully cached tables before v1 reconciliation performs catalog lookups.
        requests.inserts.retain(|request| {
            request
                .rows
                .as_ref()
                .is_some_and(|rows| !rows.rows.is_empty())
        });
        Ok((requests, keys))
    }

    /// Checks deferred cache population without confusing visible rows with completion.
    #[cfg(feature = "testing")]
    pub fn trace_aux_data_cached_for_test(
        &self,
        table_name: &str,
        mut aux_data: TraceAuxData,
        ctx: &QueryContextRef,
    ) -> bool {
        self.trace_aux_cache
            .filter(
                TableName::new(ctx.current_catalog(), ctx.current_schema(), table_name),
                &mut aux_data,
                None,
            )
            .is_empty()
    }

    async fn insert_trace_aux_requests(
        &self,
        requests: RowInsertRequests,
        keys: Vec<TraceAuxCacheKey>,
        pipeline: &PipelineWay,
        ctx: QueryContextRef,
    ) -> ServerResult<Output> {
        // Cache entries require a completed write, even when main spans use
        // batching with early acknowledgement.
        let mut aux_ctx = ctx.fork();
        aux_ctx.set_batching_enabled(false);
        let output = self
            .insert_trace_requests(requests, pipeline, Arc::new(aux_ctx))
            .await?;
        // skip_wal writes are cached too, so after datanode data loss lookup
        // rows may stay missing until the entry is evicted or the frontend restarts.
        self.trace_aux_cache.record(keys);
        Ok(output)
    }

    /// Ingest one owned trace chunk so successful spans can be moved into the
    /// accepted set without extra cloning.
    async fn ingest_trace_chunk(
        &self,
        ingest_ctx: &TraceChunkIngestContext<'_>,
        mut chunk: Vec<TraceSpan>,
        ctx: QueryContextRef,
        ingest_state: &mut TraceIngestState,
    ) -> ServerResult<()> {
        // Try the fast path first so healthy batches keep their original
        // throughput and write amplification stays low.
        let convert = |spans: &[TraceSpan]| {
            otlp::trace::to_grpc_insert_requests_from_spans(
                spans,
                ingest_ctx.pipeline,
                ingest_ctx.table_name,
            )
        };
        let (requests, chunk_rows) = match convert(&chunk) {
            Ok(x) => x,
            Err(_) if matches!(ingest_ctx.pipeline, PipelineWay::OtlpTraceDirectV2) => {
                let mut rows = Rows {
                    rows: Vec::with_capacity(chunk.len()),
                    ..Default::default()
                };

                for span in std::mem::take(&mut chunk) {
                    let result = convert(std::slice::from_ref(&span));
                    match result {
                        Ok((requests, _)) => {
                            // V2 must always emit the same table and fixed column order.
                            for batch in requests.inserts.into_iter().filter_map(|r| r.rows) {
                                merge_trace_v2_rows(&mut rows, batch)?;
                            }
                            chunk.push(span);
                        }
                        Err(err) => {
                            ingest_state.outcome.rejected_spans += 1;

                            let (cause, shown_cause) = Self::trace_failure_cause(&err);
                            Self::push_trace_failure_message(
                                &mut ingest_state.failure_messages,
                                "span_rejected",
                                &cause,
                                format!(
                                    "Rejected span {}:{}: {}",
                                    span.trace_id, span.span_id, shown_cause
                                ),
                            );
                        }
                    }
                }

                if rows.rows.is_empty() {
                    return Ok(());
                }
                let chunk_rows = rows.rows.len();
                let requests = RowInsertRequests {
                    inserts: vec![RowInsertRequest {
                        table_name: ingest_ctx.table_name.to_string(),
                        rows: Some(rows),
                    }],
                };
                (requests, chunk_rows)
            }
            Err(e) => return Err(e),
        };

        let output = match self
            .insert_trace_requests(requests, ingest_ctx.pipeline, ctx)
            .await
        {
            Ok(output) => output,
            Err(err) => {
                // A distributed insert can partially commit before returning an
                // error, so retrying or rejecting the whole chunk is unsafe.
                Self::push_trace_failure_message(
                    &mut ingest_state.failure_messages,
                    ChunkFailureReaction::Propagate.as_metric_label(),
                    err.status_code().as_ref(),
                    format!(
                        "Propagating chunk write failure ({})",
                        err.status_code().as_ref()
                    ),
                );
                return Err(err);
            }
        };

        Self::add_trace_write_cost(&mut ingest_state.outcome, output.meta.cost);
        ingest_state.outcome.accepted_spans += chunk_rows;
        if ingest_state.needs_aux_write {
            let mut aux_data = TraceAuxData::default();
            for span in &chunk {
                aux_data.observe_span(span);
            }
            ingest_state.add_aux_data(aux_data, output.meta.write_completions);
        }

        Ok(())
    }

    async fn ingest_trace_v1_prepared_chunks(
        &self,
        ingest_ctx: &TraceChunkIngestContext<'_>,
        mut request_schema: TraceRequestSchema,
        mut chunks: Vec<TraceChunkRetry>,
        mut chunk_states: Vec<TraceChunkSchemaState>,
        ctx: QueryContextRef,
        ingest_state: &mut TraceIngestState,
    ) -> ServerResult<()> {
        if let Err(err) = self
            .prepare_trace_v1_request_schema(
                ingest_ctx.table_name,
                &mut request_schema,
                &mut chunks,
                &mut chunk_states,
                &ctx,
            )
            .await
        {
            if matches!(
                Self::classify_trace_prewrite_failure(err.status_code(), err.is_retryable()),
                ChunkFailureReaction::Propagate
            ) {
                return Err(err);
            }

            // Span-specific conversion failures were already isolated during
            // prevalidation. An error escaping request-wide schema preparation
            // applies to every remaining span, so repeating it per span cannot
            // recover valid data.
            let span_count = chunks.iter().map(|chunk| chunk.rows.len()).sum::<usize>();
            ingest_state.outcome.rejected_spans += span_count;
            let (cause, shown_cause) = Self::trace_failure_cause(&err);
            Self::push_trace_failure_message(
                &mut ingest_state.failure_messages,
                ChunkFailureReaction::DiscardChunk.as_metric_label(),
                // Merging discards of different sizes would make the reported
                // count times its occurrences wrong.
                &format!("{span_count}:{cause}"),
                format!(
                    "Discarded {} spans after pre-write request failure ({}): {}",
                    span_count,
                    err.status_code().as_ref(),
                    shown_cause
                ),
            );
            return Ok(());
        }

        for (batch_index, (retry, schema_state)) in chunks.into_iter().zip(chunk_states).enumerate()
        {
            self.ingest_trace_v1_chunk(
                &request_schema,
                batch_index,
                retry,
                schema_state,
                ctx.clone(),
                ingest_state,
            )
            .await?;
        }

        Ok(())
    }

    async fn ingest_trace_v1_chunk(
        &self,
        request_schema: &TraceRequestSchema,
        batch_index: usize,
        retry: TraceChunkRetry,
        mut schema_state: TraceChunkSchemaState,
        ctx: QueryContextRef,
        ingest_state: &mut TraceIngestState,
    ) -> ServerResult<()> {
        // A plan without DDL can skip prevalidation. Keep the sparse retry intact
        // until every coercion has succeeded.
        let rewrite =
            Self::plan_trace_v1_chunk(request_schema, batch_index, &retry, &mut schema_state)?;
        if schema_state == TraceChunkSchemaState::Prepared {
            let (mut request, metadata) = retry.into_request_and_metadata()?;
            if let Some(rewrite) = rewrite {
                TraceRequestSchema::apply_request_rewrite(&mut request, rewrite);
            }
            return self
                .dispatch_trace_v1_chunk(
                    RowInsertRequests {
                        inserts: vec![request],
                    },
                    metadata.into_iter(),
                    ctx,
                    ingest_state,
                )
                .await;
        }

        let span_count = retry.rows.len();
        let mut requests = RowInsertRequests {
            inserts: vec![retry.to_request()?],
        };
        if let Err(err) = self.reconcile_trace_column_types(&mut requests, &ctx).await {
            match Self::classify_trace_prewrite_failure(err.status_code(), err.is_retryable()) {
                ChunkFailureReaction::RetryPerSpan => {
                    Self::push_trace_failure_message(
                        &mut ingest_state.failure_messages,
                        ChunkFailureReaction::RetryPerSpan.as_metric_label(),
                        err.status_code().as_ref(),
                        format!("Chunk fallback triggered by {}", err.status_code().as_ref()),
                    );
                    return self
                        .ingest_trace_v1_rows_span_by_span(retry, ctx, ingest_state)
                        .await;
                }
                ChunkFailureReaction::DiscardChunk => {
                    ingest_state.outcome.rejected_spans += span_count;
                    let (cause, shown_cause) = Self::trace_failure_cause(&err);
                    Self::push_trace_failure_message(
                        &mut ingest_state.failure_messages,
                        ChunkFailureReaction::DiscardChunk.as_metric_label(),
                        // Chunks discarded for one cause differ in size; merging
                        // them would make the reported count times its
                        // occurrences wrong.
                        &format!("{span_count}:{cause}"),
                        format!(
                            "Discarded {} spans after pre-write chunk failure ({}): {}",
                            span_count,
                            err.status_code().as_ref(),
                            shown_cause
                        ),
                    );
                    return Ok(());
                }
                ChunkFailureReaction::Propagate => {
                    Self::push_trace_failure_message(
                        &mut ingest_state.failure_messages,
                        ChunkFailureReaction::Propagate.as_metric_label(),
                        err.status_code().as_ref(),
                        format!(
                            "Propagating pre-write chunk failure ({})",
                            err.status_code().as_ref()
                        ),
                    );
                    return Err(err);
                }
            }
        }

        self.dispatch_trace_v1_chunk(
            requests,
            retry.rows.into_iter().map(|row| row.span_metadata),
            ctx,
            ingest_state,
        )
        .await
    }

    async fn dispatch_trace_v1_chunk(
        &self,
        requests: RowInsertRequests,
        metadata: impl ExactSizeIterator<Item = TraceSpanMetadata>,
        ctx: QueryContextRef,
        ingest_state: &mut TraceIngestState,
    ) -> ServerResult<()> {
        let span_count = metadata.len();
        let output = match self
            .handle_trace_inserts(requests, ctx)
            .await
            .map_err(BoxedError::new)
            .context(error::ExecuteGrpcQuerySnafu)
        {
            Ok(output) => output,
            Err(err) => {
                // Do not retry after dispatch: writes to other peers may already
                // have committed even when the aggregate request returns an error.
                Self::push_trace_failure_message(
                    &mut ingest_state.failure_messages,
                    ChunkFailureReaction::Propagate.as_metric_label(),
                    err.status_code().as_ref(),
                    format!(
                        "Propagating chunk write failure ({})",
                        err.status_code().as_ref()
                    ),
                );
                return Err(err);
            }
        };

        Self::add_trace_write_cost(&mut ingest_state.outcome, output.meta.cost);
        ingest_state.outcome.accepted_spans += span_count;
        if ingest_state.needs_aux_write {
            let mut aux_data = TraceAuxData::default();
            for span in metadata {
                span.add_to_aux_data(&mut aux_data);
            }
            ingest_state.add_aux_data(aux_data, output.meta.write_completions);
        }

        Ok(())
    }

    async fn ingest_trace_v1_rows_span_by_span(
        &self,
        retry: TraceChunkRetry,
        ctx: QueryContextRef,
        ingest_state: &mut TraceIngestState,
    ) -> ServerResult<()> {
        for row in retry.rows {
            let (span, rows) = row.into_rows(&retry.schema)?;
            let mut requests = RowInsertRequests {
                inserts: vec![RowInsertRequest {
                    table_name: retry.table_name.clone(),
                    rows: Some(rows),
                }],
            };

            if let Err(err) = self.reconcile_trace_column_types(&mut requests, &ctx).await {
                if matches!(
                    Self::classify_trace_prewrite_failure(err.status_code(), err.is_retryable()),
                    ChunkFailureReaction::Propagate
                ) {
                    Self::push_trace_failure_message(
                        &mut ingest_state.failure_messages,
                        ChunkFailureReaction::Propagate.as_metric_label(),
                        err.status_code().as_ref(),
                        format!(
                            "Propagating pre-write span failure for {}:{} ({})",
                            span.trace_id,
                            span.span_id,
                            err.status_code().as_ref()
                        ),
                    );
                    return Err(err);
                }

                ingest_state.outcome.rejected_spans += 1;
                // Dedup on the cause, not the span id: one bad column rejects
                // every span and would otherwise fill the entry list.
                let (cause, shown_cause) = Self::trace_failure_cause(&err);
                Self::push_trace_failure_message(
                    &mut ingest_state.failure_messages,
                    "span_rejected",
                    &cause,
                    format!(
                        "Rejected span {}:{} ({}): {}",
                        span.trace_id,
                        span.span_id,
                        err.status_code().as_ref(),
                        shown_cause
                    ),
                );
                continue;
            }

            let output = match self
                .handle_trace_inserts(requests, ctx.clone())
                .await
                .map_err(BoxedError::new)
                .context(error::ExecuteGrpcQuerySnafu)
            {
                Ok(output) => output,
                Err(err) => {
                    Self::push_trace_failure_message(
                        &mut ingest_state.failure_messages,
                        ChunkFailureReaction::Propagate.as_metric_label(),
                        err.status_code().as_ref(),
                        format!(
                            "Propagating span write failure for {}:{} ({})",
                            span.trace_id,
                            span.span_id,
                            err.status_code().as_ref()
                        ),
                    );
                    return Err(err);
                }
            };

            Self::add_trace_write_cost(&mut ingest_state.outcome, output.meta.cost);
            ingest_state.outcome.accepted_spans += 1;
            if ingest_state.needs_aux_write {
                let mut aux_data = TraceAuxData::default();
                span.add_to_aux_data(&mut aux_data);
                ingest_state.add_aux_data(aux_data, output.meta.write_completions);
            }
        }

        Ok(())
    }

    /// Reconcile and insert one trace request batch.
    async fn insert_trace_requests(
        &self,
        mut requests: RowInsertRequests,
        pipeline: &PipelineWay,
        ctx: QueryContextRef,
    ) -> ServerResult<Output> {
        if matches!(pipeline, PipelineWay::OtlpTraceDirectV1) {
            self.reconcile_trace_column_types(&mut requests, &ctx)
                .await?;
        }
        if matches!(
            pipeline,
            PipelineWay::OtlpTraceDirectV1 | PipelineWay::OtlpTraceDirectV2
        ) {
            self.handle_trace_inserts(requests, ctx)
                .await
                .map_err(BoxedError::new)
                .context(error::ExecuteGrpcQuerySnafu)
        } else {
            self.handle_log_inserts(requests, ctx)
                .await
                .map_err(BoxedError::new)
                .context(error::ExecuteGrpcQuerySnafu)
        }
    }

    async fn plan_trace_v1_request_schema(
        &self,
        table_name: &str,
        request_schema: &mut TraceRequestSchema,
        ctx: &QueryContextRef,
    ) -> ServerResult<TraceRequestSchemaPlan> {
        let catalog = ctx.current_catalog();
        let schema = ctx.current_schema();
        let table = self
            .catalog_manager
            .table(catalog, &schema, table_name, None)
            .await?;
        if let Some(table) = &table {
            operator::insert::validate_trace_table_model(&table.table_info(), ctx)?;
        }
        let table_schema = table.as_ref().map(|table| table.schema());
        let exclusions = request_schema.incompatible_schema_observations(table_schema.as_deref());
        if !exclusions.is_empty() {
            return Ok(TraceRequestSchemaPlan::IncompatibleObservations(exclusions));
        }

        Ok(request_schema.resolve_table_schema(table_schema.as_deref()))
    }

    async fn prepare_trace_v1_request_schema(
        &self,
        table_name: &str,
        request_schema: &mut TraceRequestSchema,
        chunks: &mut Vec<TraceChunkRetry>,
        chunk_states: &mut Vec<TraceChunkSchemaState>,
        ctx: &QueryContextRef,
    ) -> ServerResult<()> {
        loop {
            // Fixed semconv targets are known before schema planning. Isolate invalid
            // values before they can affect conflict resolution or DDL.
            let exclusions = Self::prevalidate_trace_v1_fixed_columns(chunks, chunk_states)?;
            if !exclusions.is_empty() {
                Self::exclude_trace_v1_schema_observations(
                    request_schema,
                    chunks,
                    chunk_states,
                    &exclusions,
                )?;
                continue;
            }

            if request_schema.columns.is_empty() {
                return Ok(());
            }

            let pre_alter = match self
                .plan_trace_v1_request_schema(table_name, request_schema, ctx)
                .await?
            {
                TraceRequestSchemaPlan::Ready(pre_alter) => pre_alter,
                TraceRequestSchemaPlan::IncompatibleObservations(exclusions) => {
                    Self::exclude_trace_v1_schema_observations(
                        request_schema,
                        chunks,
                        chunk_states,
                        &exclusions,
                    )?;
                    continue;
                }
            };
            if pre_alter.requires_ddl() {
                let exclusions = Self::prevalidate_trace_v1_chunk_rewrites(
                    request_schema,
                    chunks,
                    chunk_states,
                )?;
                if !exclusions.is_empty() {
                    Self::exclude_trace_v1_schema_observations(
                        request_schema,
                        chunks,
                        chunk_states,
                        &exclusions,
                    )?;
                    continue;
                }

                self.apply_trace_v1_pre_alter(ctx, table_name, pre_alter)
                    .await?;
                let final_plan = self
                    .plan_trace_v1_request_schema(table_name, request_schema, ctx)
                    .await?;
                let schema_converged = matches!(
                    final_plan,
                    TraceRequestSchemaPlan::Ready(final_plan) if !final_plan.requires_ddl()
                );
                if !schema_converged {
                    for state in chunk_states.iter_mut() {
                        state.mark_for_reconcile();
                    }
                    return Ok(());
                }

                return Ok(());
            }

            return Ok(());
        }
    }

    fn prevalidate_trace_v1_fixed_columns(
        chunks: &[TraceChunkRetry],
        chunk_states: &[TraceChunkSchemaState],
    ) -> ServerResult<TraceSchemaExclusions> {
        let mut exclusions = HashMap::<String, HashSet<usize>>::new();
        for (batch_index, (chunk, state)) in chunks.iter().zip(chunk_states).enumerate() {
            if *state != TraceChunkSchemaState::Prepared {
                continue;
            }

            'rows: for row in &chunk.rows {
                for retry_value in &row.values {
                    let Some(column) = chunk.schema.get(retry_value.column_index) else {
                        return error::InternalSnafu {
                            err_msg: format!(
                                "trace retry column index {} is out of bounds",
                                retry_value.column_index
                            ),
                        }
                        .fail();
                    };
                    let Some(target_type) = trace_semconv_fixed_type(&column.column_name) else {
                        continue;
                    };
                    let Some(request_type) = retry_value
                        .value
                        .value_data
                        .as_ref()
                        .and_then(trace_value_datatype)
                    else {
                        continue;
                    };
                    if request_type != target_type
                        && coerce_value_data(
                            &retry_value.value.value_data,
                            target_type,
                            request_type,
                        )
                        .is_err()
                    {
                        exclusions
                            .entry(column.column_name.clone())
                            .or_default()
                            .insert(batch_index);
                        break 'rows;
                    }
                }
            }
        }
        Ok(exclusions)
    }

    fn prevalidate_trace_v1_chunk_rewrites(
        request_schema: &TraceRequestSchema,
        chunks: &[TraceChunkRetry],
        chunk_states: &mut [TraceChunkSchemaState],
    ) -> ServerResult<TraceSchemaExclusions> {
        let mut exclusions = HashMap::<String, HashSet<usize>>::new();
        for (batch_index, (chunk, state)) in chunks.iter().zip(chunk_states).enumerate() {
            if *state != TraceChunkSchemaState::Prepared {
                continue;
            }
            if let Err(failure) = request_schema.prepare_retry_rewrite(batch_index, chunk) {
                let column_name = Self::handle_trace_rewrite_failure(failure, state)?;
                exclusions
                    .entry(column_name)
                    .or_default()
                    .insert(batch_index);
            }
        }
        Ok(exclusions)
    }

    fn plan_trace_v1_chunk(
        request_schema: &TraceRequestSchema,
        batch_index: usize,
        retry: &TraceChunkRetry,
        state: &mut TraceChunkSchemaState,
    ) -> ServerResult<Option<PreparedTraceColumnRewrites>> {
        if *state != TraceChunkSchemaState::Prepared {
            return Ok(None);
        }
        match request_schema.prepare_retry_rewrite(batch_index, retry) {
            Ok(plan) => Ok(plan),
            Err(failure) => {
                Self::handle_trace_rewrite_failure(failure, state)?;
                Ok(None)
            }
        }
    }

    fn handle_trace_rewrite_failure(
        failure: TraceColumnRewriteError,
        state: &mut TraceChunkSchemaState,
    ) -> ServerResult<String> {
        if !matches!(
            Self::classify_trace_prewrite_failure(
                failure.error.status_code(),
                failure.error.is_retryable()
            ),
            ChunkFailureReaction::RetryPerSpan
        ) {
            return Err(failure.error);
        }
        state.mark_for_reconcile();
        Ok(failure.column_name)
    }

    #[cfg(test)]
    fn prepare_trace_v1_chunk_rewrite(
        request_schema: &TraceRequestSchema,
        batch_index: usize,
        request: &mut RowInsertRequest,
        state: &mut TraceChunkSchemaState,
    ) -> ServerResult<Option<String>> {
        if *state != TraceChunkSchemaState::Prepared {
            return Ok(None);
        }
        match request_schema.prepare_request_rewrite(batch_index, request) {
            Ok(Some(rewrite)) => {
                TraceRequestSchema::apply_request_rewrite(request, rewrite);
                Ok(None)
            }
            Ok(None) => Ok(None),
            Err(failure) => Self::handle_trace_rewrite_failure(failure, state).map(Some),
        }
    }

    fn exclude_trace_v1_schema_observations(
        request_schema: &mut TraceRequestSchema,
        chunks: &mut Vec<TraceChunkRetry>,
        chunk_states: &mut Vec<TraceChunkSchemaState>,
        exclusions: &TraceSchemaExclusions,
    ) -> ServerResult<()> {
        if chunks.len() != chunk_states.len() {
            return error::InternalSnafu {
                err_msg: format!(
                    "trace chunk count {} does not match state count {}",
                    chunks.len(),
                    chunk_states.len()
                ),
            }
            .fail();
        }

        let batch_indexes = exclusions
            .values()
            .flatten()
            .copied()
            .collect::<HashSet<_>>();
        let previous_chunks = std::mem::take(chunks);
        let previous_states = std::mem::take(chunk_states);
        for (batch_index, (chunk, mut state)) in
            previous_chunks.into_iter().zip(previous_states).enumerate()
        {
            if !batch_indexes.contains(&batch_index) {
                chunks.push(chunk);
                chunk_states.push(state);
            } else if chunk.rows.len() <= 1 {
                state.mark_for_reconcile();
                chunks.push(chunk);
                chunk_states.push(state);
            } else {
                let split_chunks = chunk.into_single_span_chunks()?;
                chunk_states.extend(std::iter::repeat_n(
                    TraceChunkSchemaState::Prepared,
                    split_chunks.len(),
                ));
                chunks.extend(split_chunks);
            }
        }

        *request_schema = TraceRequestSchema::default();
        for (batch_index, (chunk, state)) in chunks.iter().zip(chunk_states.iter()).enumerate() {
            if *state == TraceChunkSchemaState::Prepared {
                request_schema.observe_retry_chunk(batch_index, chunk)?;
            }
        }

        Ok(())
    }

    async fn apply_trace_v1_pre_alter(
        &self,
        ctx: &QueryContextRef,
        table_name: &str,
        pre_alter: TraceTablePreAlter,
    ) -> ServerResult<()> {
        let TraceTablePreAlter {
            ensure_columns,
            modify_float64_columns,
            alter_existing,
        } = pre_alter;

        if !ensure_columns.is_empty() {
            self.inserter
                .ensure_trace_table_on_demand(
                    table_name,
                    ensure_columns,
                    alter_existing,
                    ctx,
                    &self.statement_executor,
                )
                .await
                .map_err(BoxedError::new)
                .context(error::ExecuteGrpcQuerySnafu)?;
        }

        if !modify_float64_columns.is_empty() {
            self.alter_trace_table_columns_to_float64(ctx, table_name, &modify_float64_columns)
                .await?;
        }

        Ok(())
    }

    fn classify_trace_prewrite_failure(
        status: StatusCode,
        retryable: bool,
    ) -> ChunkFailureReaction {
        if retryable {
            return ChunkFailureReaction::Propagate;
        }

        match status {
            StatusCode::InvalidArguments
            | StatusCode::InvalidSyntax
            | StatusCode::Unsupported
            | StatusCode::TableNotFound
            | StatusCode::TableColumnNotFound => ChunkFailureReaction::RetryPerSpan,
            StatusCode::DatabaseNotFound => ChunkFailureReaction::DiscardChunk,
            _ => ChunkFailureReaction::Propagate,
        }
    }

    fn add_trace_write_cost(outcome: &mut TraceIngestOutcome, cost: usize) {
        outcome.write_cost += cost;
    }

    /// Returns the full cause of a pre-write failure and its display form.
    ///
    /// `output_msg` masks internal errors and unwraps the root cause. Dedup must
    /// key on the full text: two causes can agree on a truncated prefix and
    /// differ exactly where the actionable detail is.
    fn trace_failure_cause(err: &error::Error) -> (String, String) {
        let cause = err.output_msg();
        let display = truncate_for_diagnostics(&cause, TRACE_FAILURE_CAUSE_LIMIT);
        (cause, display)
    }

    /// Records one failure, merging repeats of `(label, key)` into a count.
    fn push_trace_failure_message(
        messages: &mut TraceFailureMessages,
        label: &'static str,
        key: &str,
        message: String,
    ) {
        OTLP_TRACES_FAILURE_COUNT.with_label_values(&[label]).inc();

        if let Some(entry) = messages
            .entries
            .iter_mut()
            .find(|entry| entry.label == label && entry.key == key)
        {
            entry.occurrences += 1;
            return;
        }

        if messages.entries.len() >= TRACE_FAILURE_MESSAGE_LIMIT {
            messages.suppressed_occurrences += 1;
            return;
        }

        messages.entries.push(TraceFailureEntry {
            label,
            key: key.to_string(),
            message,
            occurrences: 1,
        });
    }

    fn finish_trace_failure_message(
        accepted_spans: usize,
        rejected_spans: usize,
        messages: TraceFailureMessages,
    ) -> Option<String> {
        if rejected_spans == 0 && messages.is_empty() {
            return None;
        }

        let mut summary = format!(
            "Accepted {} spans, rejected {} spans",
            accepted_spans, rejected_spans
        );

        if !messages.is_empty() {
            let details = messages
                .entries
                .into_iter()
                .map(|entry| {
                    if entry.occurrences > 1 {
                        format!("{} (x{})", entry.message, entry.occurrences)
                    } else {
                        entry.message
                    }
                })
                .collect::<Vec<_>>()
                .join("; ");
            summary.push_str(": ");
            summary.push_str(&details);
        }

        if messages.suppressed_occurrences > 0 {
            summary.push_str(&format!(
                "; {} additional failures suppressed",
                messages.suppressed_occurrences
            ));
        }

        Some(summary)
    }

    /// Widen existing trace table columns to Float64 before request rewrite.
    async fn alter_trace_table_columns_to_float64(
        &self,
        ctx: &QueryContextRef,
        table_name: &str,
        column_names: &[String],
    ) -> ServerResult<()> {
        let catalog_name = ctx.current_catalog().to_string();
        let schema_name = ctx.current_schema();
        let alter_expr = AlterTableExpr {
            catalog_name: catalog_name.clone(),
            schema_name: schema_name.clone(),
            table_name: table_name.to_string(),
            kind: Some(Kind::ModifyColumnTypes(ModifyColumnTypes {
                modify_column_types: column_names
                    .iter()
                    .map(|column_name| ModifyColumnType {
                        column_name: column_name.clone(),
                        target_type: ColumnDataType::Float64 as i32,
                        target_type_extension: None,
                    })
                    .collect(),
            })),
        };

        if let Err(err) = self
            .statement_executor
            .alter_table_inner(alter_expr, ctx.clone(), TriggerReason::AutoAlter)
            .await
        {
            let table = self
                .catalog_manager
                .table(&catalog_name, &schema_name, table_name, None)
                .await
                .map_err(servers_api::error::Error::from)?;
            let alter_already_applied = table
                .map(|table| {
                    let table_schema = table.schema();
                    column_names.iter().all(|column_name| {
                        table_schema
                            .column_schema_by_name(column_name)
                            .and_then(|table_col| {
                                ColumnDataTypeWrapper::try_from(table_col.data_type.clone())
                                    .ok()
                                    .map(|wrapper| wrapper.datatype())
                            })
                            == Some(ColumnDataType::Float64)
                    })
                })
                .unwrap_or(false);

            if alter_already_applied {
                return Ok(());
            }

            warn!(
                table_name,
                columns = ?column_names,
                error = %err,
                "failed to widen trace columns before insert"
            );

            return Err(wrap_trace_alter_failure(err));
        }

        Ok(())
    }

    /// Coerce request column types and values to match the existing table schema
    /// for compatible type pairs. Existing table schema wins when present;
    /// otherwise the full request batch decides a stable target type.
    async fn reconcile_trace_column_types(
        &self,
        requests: &mut RowInsertRequests,
        ctx: &QueryContextRef,
    ) -> ServerResult<()> {
        let catalog = ctx.current_catalog();
        let schema = ctx.current_schema();

        for req in &mut requests.inserts {
            let table = self
                .catalog_manager
                .table(catalog, &schema, &req.table_name, None)
                .await?;

            let Some(rows) = req.rows.as_mut() else {
                continue;
            };

            let table_schema = table.map(|table| table.schema());
            let mut pending_rewrites = Vec::new();
            let mut pending_alter_columns = Vec::new();

            for (col_idx, col_schema) in rows.schema.iter().enumerate() {
                let Some(current_type) = ColumnDataType::try_from(col_schema.datatype).ok() else {
                    continue;
                };

                let mut observed_types = Vec::new();
                push_observed_trace_type(&mut observed_types, current_type);

                // Scan the full request first so the final type decision is not affected
                // by row order inside the batch.
                for row in &rows.rows {
                    let Some(value) = row
                        .values
                        .get(col_idx)
                        .and_then(|value| value.value_data.as_ref())
                    else {
                        continue;
                    };

                    let Some(value_type) = trace_value_datatype(value) else {
                        continue;
                    };
                    push_observed_trace_type(&mut observed_types, value_type);
                }

                let existing_schema_type = table_schema
                    .as_ref()
                    .and_then(|schema| schema.column_schema_by_name(&col_schema.column_name))
                    .and_then(|table_col| {
                        ColumnDataTypeWrapper::try_from(table_col.data_type.clone())
                            .and_then(|wrapper| {
                                let datatype = wrapper.datatype();
                                Ok((datatype, ConcreteDataType::try_from(wrapper)?))
                            })
                            .ok()
                    });
                let request_concrete_type = ConcreteDataType::try_from(
                    ColumnDataTypeWrapper::new(current_type, col_schema.datatype_extension.clone()),
                )?;
                if let Some((existing_datatype, existing_concrete_type)) =
                    existing_schema_type.as_ref()
                    && trace_logical_types_incompatible(
                        current_type,
                        &request_concrete_type,
                        *existing_datatype,
                        existing_concrete_type,
                    )
                {
                    return error::InvalidParameterSnafu {
                        reason: format!(
                            "incompatible logical types for trace column '{}' in table '{}'",
                            col_schema.column_name, req.table_name
                        ),
                    }
                    .fail();
                }
                let existing_type = existing_schema_type.map(|(datatype, _)| datatype);
                let fixed_type = trace_semconv_fixed_type(&col_schema.column_name);

                if !observed_types
                    .iter()
                    .copied()
                    .any(is_trace_reconcile_candidate_type)
                    && existing_type
                        .map(|datatype| !is_trace_reconcile_candidate_type(datatype))
                        .unwrap_or(true)
                    && fixed_type.is_none()
                {
                    continue;
                }

                // Decide the final type once per column, then rewrite all affected cells
                // together in one row pass below.
                let Some(decision) = choose_trace_reconcile_decision(
                    &col_schema.column_name,
                    &observed_types,
                    existing_type,
                )
                .map_err(|_| {
                    enrich_trace_reconcile_error(
                        &req.table_name,
                        &col_schema.column_name,
                        &observed_types,
                        existing_type,
                        fixed_type,
                    )
                })?
                else {
                    continue;
                };
                let target_type = decision.target_type();

                if !decision.requires_alter()
                    && observed_types
                        .iter()
                        .all(|observed| *observed == target_type)
                    && col_schema.datatype == target_type as i32
                {
                    continue;
                }

                if decision.requires_alter()
                    && !pending_alter_columns.contains(&col_schema.column_name)
                {
                    pending_alter_columns.push(col_schema.column_name.clone());
                }

                pending_rewrites.push(PendingTraceColumnRewrite {
                    col_idx,
                    target_type,
                    column_name: col_schema.column_name.clone(),
                });
            }

            if pending_rewrites.is_empty() {
                continue;
            }

            let prepared_rewrites =
                prepare_trace_column_rewrites(&rows.rows, pending_rewrites, &req.table_name)
                    .map_err(|failure| failure.error)?;

            if !pending_alter_columns.is_empty() {
                self.alter_trace_table_columns_to_float64(
                    ctx,
                    &req.table_name,
                    &pending_alter_columns,
                )
                .await?;
            }

            prepared_rewrites.apply(rows);
        }

        Ok(())
    }
}

fn trace_logical_types_incompatible(
    left_datatype: ColumnDataType,
    left_concrete_type: &ConcreteDataType,
    right_datatype: ColumnDataType,
    right_concrete_type: &ConcreteDataType,
) -> bool {
    if left_concrete_type == right_concrete_type {
        return false;
    }
    // A supported coercion in either direction means the two types can be
    // reconciled, so they are not logically incompatible. This lets a signed
    // request reach the coercion path instead of being excluded up front when
    // the existing column is unsigned (e.g. trace `duration_nano` written as
    // Int64 into an existing UInt64 column during the unsigned -> signed
    // transition).
    if is_supported_trace_coercion(left_datatype, right_datatype)
        || is_supported_trace_coercion(right_datatype, left_datatype)
    {
        return false;
    }
    left_datatype == right_datatype
        || !is_trace_reconcile_candidate_type(left_datatype)
        || !is_trace_reconcile_candidate_type(right_datatype)
}

/// Chunks the spans of all resource/scope groups together. Every span carries
/// its own resource and scope attributes, so a chunk may mix groups; chunking per
/// group instead would turn a collector batch of many small groups into many
/// tiny inserts, each fanned out to every trace partition.
fn chunk_spans_across_groups(
    groups: Vec<TraceSpanGroup>,
    chunk_size: usize,
) -> Vec<Vec<TraceSpan>> {
    chunk_owned(
        groups.into_iter().flat_map(|group| group.spans).collect(),
        chunk_size,
    )
}

fn chunk_owned<T>(items: Vec<T>, chunk_size: usize) -> Vec<Vec<T>> {
    if items.is_empty() {
        return Vec::new();
    }

    if chunk_size == 0 {
        return vec![items];
    }

    let mut chunks = Vec::with_capacity(items.len().div_ceil(chunk_size));
    let mut iter = items.into_iter();
    while iter.len() > 0 {
        chunks.push(iter.by_ref().take(chunk_size).collect());
    }
    chunks
}

/// Preserve the original alter failure status so chunk retry behavior stays correct.
fn wrap_trace_alter_failure<E>(err: E) -> servers_api::error::Error
where
    E: ErrorExt + Send + Sync + 'static,
{
    error::ExecuteGrpcQuerySnafu.into_error(BoxedError::new(err))
}

/// Derives `trace.conventions` from the request's resource/scope `schema_url`s.
/// A single distinct non-empty value is concrete; multiple distinct values are
/// `mixed`; none is `unknown`. `schema_url` is row-level in OTLP, so the
/// table-level value is best-effort per the RFC conflict rule.
pub(super) fn trace_conventions(request: &ExportTraceServiceRequest) -> String {
    let mut seen: Option<&str> = None;
    let mut mixed = false;

    for resource_spans in &request.resource_spans {
        let urls = std::iter::once(resource_spans.schema_url.as_str()).chain(
            resource_spans
                .scope_spans
                .iter()
                .map(|s| s.schema_url.as_str()),
        );
        for url in urls {
            if url.is_empty() {
                continue;
            }
            match seen {
                None => seen = Some(url),
                Some(prev) if prev == url => {}
                Some(_) => {
                    mixed = true;
                    break;
                }
            }
        }
        if mixed {
            break;
        }
    }

    if mixed {
        SEMANTIC_VALUE_MIXED.to_string()
    } else {
        seen.map(str::to_string)
            .unwrap_or_else(|| SEMANTIC_VALUE_UNKNOWN.to_string())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod retry_tests {
    use super::*;
    use api::v1::value::ValueData;
    use prost::Message;

    fn sparse_chunk(first: &str, second: &str) -> TraceChunkRetry {
        let schema = ["span_attributes.a", "span_attributes.b"]
            .map(|name| ColumnSchema {
                column_name: name.into(),
                datatype: ColumnDataType::String as i32,
                ..Default::default()
            })
            .to_vec();
        let rows = [first, second]
            .into_iter()
            .enumerate()
            .map(|(i, value)| TraceRetryRow {
                span_metadata: TraceSpanMetadata {
                    trace_id: "trace".into(),
                    span_id: i.to_string(),
                    operation: Some(("svc".into(), format!("op{i}"), "server".into())),
                },
                values: vec![TraceRetryValue {
                    column_index: 1 - i,
                    value: Value {
                        value_data: Some(ValueData::StringValue(value.into())),
                    },
                    schema_type: None,
                }],
            })
            .collect();
        TraceChunkRetry {
            table_name: "traces".into(),
            schema,
            rows,
        }
    }

    #[test]
    fn test_retry_moves_request_and_metadata() {
        let chunk = sparse_chunk("1", "2");
        let expected = chunk.to_request().unwrap().encode_to_vec();
        let mut expected_aux = TraceAuxData::default();
        chunk.add_to_aux_data(&mut expected_aux);
        let (request, metadata) = sparse_chunk("1", "2").into_request_and_metadata().unwrap();
        assert_eq!(expected, request.encode_to_vec());
        assert_eq!(metadata.len(), 2);
        let mut aux = TraceAuxData::default();
        for (i, span) in metadata.into_iter().enumerate() {
            assert_eq!(span.trace_id, "trace");
            assert_eq!(span.span_id, i.to_string());
            span.add_to_aux_data(&mut aux);
        }
        assert_eq!(aux.services, expected_aux.services);
        assert_eq!(aux.operations, expected_aux.operations);
    }

    #[test]
    fn test_sparse_rewrite_parity_and_prepared_fallback() {
        let chunk = sparse_chunk("1.5", "2.5");
        let mut schema = TraceRequestSchema::default();
        schema.observe_retry_chunk(0, &chunk).unwrap();
        let existing = datatypes::schema::SchemaBuilder::try_from_columns(
            chunk
                .schema
                .iter()
                .map(|col| {
                    datatypes::schema::ColumnSchema::new(
                        &col.column_name,
                        ConcreteDataType::float64_datatype(),
                        true,
                    )
                })
                .collect(),
        )
        .unwrap()
        .build()
        .unwrap();
        let TraceRequestSchemaPlan::Ready(plan) = schema.resolve_table_schema(Some(&existing))
        else {
            panic!("expected ready plan")
        };
        assert!(!plan.requires_ddl());
        let mut dense = chunk.to_request().unwrap();
        let mut sparse = chunk.to_request().unwrap();
        let expected = schema.prepare_request_rewrite(0, &dense).unwrap().unwrap();
        let actual = schema.prepare_retry_rewrite(0, &chunk).unwrap().unwrap();
        TraceRequestSchema::apply_request_rewrite(&mut dense, expected);
        TraceRequestSchema::apply_request_rewrite(&mut sparse, actual);
        assert_eq!(dense, sparse);
        let rows = &sparse.rows.as_ref().unwrap().rows;
        assert_eq!(rows[0].values[0].value_data, None);
        assert_eq!(rows[0].values[1].value_data, Some(ValueData::F64Value(1.5)));

        let bad = sparse_chunk("bad-b", "bad-a");
        let before = bad.to_request().unwrap();
        let expected = schema.prepare_request_rewrite(0, &before).unwrap_err();
        let actual = schema.prepare_retry_rewrite(0, &bad).unwrap_err();
        assert_eq!(actual.column_name, "span_attributes.b");
        assert_eq!(actual.column_name, expected.column_name);
        assert_eq!(actual.error.to_string(), expected.error.to_string());
        let mut state = TraceChunkSchemaState::Prepared;
        assert!(
            Instance::plan_trace_v1_chunk(&schema, 0, &bad, &mut state)
                .unwrap()
                .is_none()
        );
        assert_eq!(state, TraceChunkSchemaState::ReconcilePerChunk);
        assert_eq!(bad.to_request().unwrap(), before);
        let mut states = [TraceChunkSchemaState::Prepared];
        let exclusions =
            Instance::prevalidate_trace_v1_chunk_rewrites(&schema, &[bad], &mut states).unwrap();
        assert_eq!(states, [state]);
        assert_eq!(
            exclusions,
            HashMap::from([(actual.column_name, HashSet::from([0]))])
        );
    }
}
