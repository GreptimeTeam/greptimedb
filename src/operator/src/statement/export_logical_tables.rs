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

//! Internal physical-table export into logical-table Parquet files.
//!
//! Callers must authorize the captured tables and destination before invoking
//! this component, and keep the source stable. Each destination must be owned
//! exclusively by the export attempt. Completion and cleanup of closed files
//! belong to the caller's chunk protocol, not individual file completion.

mod demux;
mod exporter;
pub(crate) mod memory;
mod spill;
pub(crate) mod writers;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use arrow::array::{Array, ArrayRef, AsArray, ListArray, StructArray};
use arrow::buffer::OffsetBuffer;
use arrow::compute::{cast, take};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::downcast_dictionary_array;
use arrow::record_batch::RecordBatch;
use common_datasource::object_store::{
    LocalFileAccess, RemoteStorageAccess, build_backend_for_write,
};
use common_datasource::packed_writer::{self, PackedTableWriter, PackedWriterRef};
use common_datasource::parquet_row_group::{RowGroupEncoder, RowGroupFile};
use common_datasource::parquet_writer::{ParquetCreationPolicy, ParquetWriterLimits};
use common_meta::key::table_route::{TableRouteManager, TableRouteValue};
use common_query::OutputData;
use common_time::range::TimestampRange;
use datafusion::datasource::DefaultTableSource;
use datafusion_common::TableReference as DfTableReference;
use datafusion_expr::{LogicalPlan, LogicalPlanBuilder, col, lit};
use object_store::ObjectStore;
use object_store::layers::WrittenBytesLayer;
use query::options::with_bulk_once_scans;
use session::context::QueryContextRef;
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME as TABLE_ID, DATA_SCHEMA_TSID_COLUMN_NAME as TSID,
    LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY,
};
use table::TableRef;
use table::metadata::TableId;
use table::table::adapter::DfTableProviderAdapter;
use tokio_util::sync::CancellationToken;

use crate::error::{self, InvalidLogicalTableExportSnafu, LogicalTableExportResourceSnafu, Result};
use crate::statement::StatementExecutor;
use crate::statement::database_copy::DatabaseExportFile;
use crate::statement::export_logical_tables::exporter::TableExporter;
use crate::statement::export_logical_tables::spill::spill_compression;
use crate::statement::export_timing::{ExportJobStats, ExportJobTimer};

/// Default limits for streaming single-table packed Parquet exports via [`ParquetFileWriter`].
pub(crate) const PACKED_WRITER_LIMITS: ParquetWriterLimits = ParquetWriterLimits {
    row_group_rows: 1024 * 1024,
    flush_threshold_bytes: 8 * 1024 * 1024,
    // Row groups of narrow tables reach a limit after about 300,000 rows or
    // more, so this allows files of over 4 billion rows.
    max_row_groups: 16384,
};

/// Export preprocessing and per-file limits. Query memory remains governed by the
/// query engine.
/// Batch checks happen after allocation; flush thresholds are not hard RSS caps.
#[derive(Clone, Copy, Debug)]
pub struct LogicalTableExportLimits {
    /// Maximum retained scan batch before routing.
    pub input_batch_bytes: usize,
    /// Maximum estimated expanded logical values in one row group.
    pub conversion_bytes: usize,
    /// Scan memory that the buffered rows of a table may hold before they are encoded
    /// or spilled as one row group. Spilled rows are read back into row groups that
    /// only the row and value limits bound.
    pub row_group_memory_bytes: usize,
    /// Maximum rows in one Parquet row group.
    pub row_group_rows: usize,
    /// Maximum row groups retained in one Parquet file footer.
    pub max_row_groups: usize,
}

impl Default for LogicalTableExportLimits {
    fn default() -> Self {
        Self {
            input_batch_bytes: 64 * 1024 * 1024,
            conversion_bytes: 64 * 1024 * 1024,
            row_group_memory_bytes: 32 * 1024 * 1024,
            row_group_rows: PACKED_WRITER_LIMITS.row_group_rows,
            max_row_groups: PACKED_WRITER_LIMITS.max_row_groups,
        }
    }
}

impl LogicalTableExportLimits {
    pub(crate) fn writer_limits(&self) -> ParquetWriterLimits {
        ParquetWriterLimits {
            row_group_rows: self.row_group_rows,
            flush_threshold_bytes: self.row_group_memory_bytes,
            max_row_groups: self.max_row_groups,
        }
    }

    fn validate(self) -> Result<()> {
        ensure!(
            self.input_batch_bytes > 0
                && self.conversion_bytes > 0
                && self.row_group_memory_bytes > 0
                && self.row_group_rows > 0
                && self.max_row_groups > 0,
            InvalidLogicalTableExportSnafu {
                reason: "export limits must be positive"
            }
        );
        Ok(())
    }
}

/// Metadata captured for one physical table and its selected logical tables.
/// Construct one unit per physical table, schema and time chunk. Capturing these
/// references supplies no snapshot isolation or locking guarantee.
pub struct LogicalTableExport {
    physical_table: TableRef,
    scan_projection: Vec<usize>,
    logical_tables: Arc<BTreeMap<TableId, LogicalTableProjection>>,
}

pub(crate) struct LogicalTableProjection {
    name: String,
    output: DatabaseExportFile,
    schema: SchemaRef,
    projection: Vec<usize>,
}

impl LogicalTableExport {
    /// Capture schemas from selected Metric table references.
    /// Export validates their physical-table association against table routes.
    pub fn try_new(physical: TableRef, tables: &[TableRef]) -> Result<Self> {
        Self::try_new_in_directory(physical, tables, "")
    }

    pub(crate) fn try_new_in_directory(
        physical: TableRef,
        tables: &[TableRef],
        directory: &str,
    ) -> Result<Self> {
        let physical_info = physical.table_info();
        ensure!(
            physical_info.meta.engine == METRIC_ENGINE_NAME
                && physical_info
                    .meta
                    .options
                    .extra_options
                    .contains_key(PHYSICAL_TABLE_METADATA_KEY)
                && !tables.is_empty(),
            InvalidLogicalTableExportSnafu {
                reason: "expected a Metric physical table and selected logical tables"
            }
        );
        let physical_schema = physical.schema();
        let id_index = physical_schema.column_index_by_name(TABLE_ID).context(
            InvalidLogicalTableExportSnafu {
                reason: "physical schema has no __table_id",
            },
        )?;
        let mut scan_projection = BTreeSet::from([id_index]);
        let mut logical_tables = BTreeMap::new();
        for table in tables {
            let info = table.table_info();
            let name = &info.name;
            ensure!(
                info.catalog_name == physical_info.catalog_name
                    && info.schema_name == physical_info.schema_name
                    && info.meta.engine == METRIC_ENGINE_NAME
                    && info
                        .meta
                        .options
                        .extra_options
                        .contains_key(LOGICAL_TABLE_METADATA_KEY),
                InvalidLogicalTableExportSnafu {
                    reason: format!(
                        "{name} is not a Metric logical table in the physical table schema"
                    )
                }
            );
            let schema = table.schema().arrow_schema().clone();
            let indices = schema
                .fields()
                .iter()
                .map(|field| {
                    ensure!(
                        field.name() != TABLE_ID && field.name() != TSID,
                        InvalidLogicalTableExportSnafu {
                            reason: "logical schema contains internal Metric columns"
                        }
                    );
                    let index = physical_schema
                        .column_index_by_name(field.name())
                        .with_context(|| InvalidLogicalTableExportSnafu {
                            reason: format!("physical schema lacks {}", field.name()),
                        })?;
                    ensure!(
                        physical_schema.arrow_schema().field(index).data_type()
                            == field.data_type(),
                        InvalidLogicalTableExportSnafu {
                            reason: format!("physical/logical type mismatch for {}", field.name())
                        }
                    );
                    Ok(index)
                })
                .collect::<Result<Vec<_>>>()?;
            scan_projection.extend(indices.iter().copied());
            ensure!(
                logical_tables
                    .insert(
                        info.table_id(),
                        LogicalTableProjection {
                            name: name.clone(),
                            output: DatabaseExportFile::new(directory, name, ".parquet")?,
                            schema,
                            projection: indices,
                        }
                    )
                    .is_none(),
                InvalidLogicalTableExportSnafu {
                    reason: "duplicate logical table"
                }
            );
        }
        let scan_projection = scan_projection.into_iter().collect::<Vec<_>>();
        for file in logical_tables.values_mut() {
            for index in &mut file.projection {
                *index = scan_projection.binary_search(index).map_err(|_| {
                    error::UnexpectedSnafu {
                        violated: "logical column missing from physical projection",
                    }
                    .build()
                })?;
            }
        }
        Ok(Self {
            physical_table: physical,
            scan_projection,
            logical_tables: Arc::new(logical_tables),
        })
    }

    pub(crate) fn output_files(&self) -> impl Iterator<Item = &DatabaseExportFile> {
        self.logical_tables.values().map(|table| &table.output)
    }

    async fn validate_table_routes(&self, manager: &TableRouteManager) -> Result<()> {
        let table_ids = self.logical_tables.keys().copied().collect::<Vec<_>>();
        let routes = manager
            .table_route_storage()
            .batch_get(&table_ids)
            .await
            .context(error::TableMetadataManagerSnafu)?;
        let physical_table_id = self.physical_table.table_info().table_id();
        for (table_id, route) in table_ids.into_iter().zip(routes) {
            ensure!(
                matches!(route, Some(TableRouteValue::Logical(route)) if route.physical_table_id() == physical_table_id),
                InvalidLogicalTableExportSnafu {
                    reason: format!(
                        "logical table {table_id} does not belong to physical table {physical_table_id}"
                    )
                }
            );
        }
        Ok(())
    }

    fn build_plan(&self, time_range: Option<&TimestampRange>) -> Result<LogicalPlan> {
        let info = self.physical_table.table_info();
        let mut filters = self
            .physical_table
            .schema()
            .timestamp_column()
            .and_then(|column| {
                common_query::logical_plan::build_filter_from_timestamp(&column.name, time_range)
            })
            .into_iter()
            .collect::<Vec<_>>();
        if self.logical_tables.len() == 1
            && let Some((&id, _)) = self.logical_tables.first_key_value()
        {
            filters.push(col(TABLE_ID).eq(lit(id)));
        }
        let source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(self.physical_table.clone()),
        )));
        let mut builder = LogicalPlanBuilder::scan_with_filters(
            DfTableReference::full(
                info.catalog_name.clone(),
                info.schema_name.clone(),
                info.name.clone(),
            ),
            source,
            Some(self.scan_projection.clone()),
            filters.clone(),
        )
        .context(error::BuildDfLogicalPlanSnafu)?;
        for filter in filters {
            builder = builder
                .filter(filter)
                .context(error::BuildDfLogicalPlanSnafu)?;
        }
        builder.build().context(error::BuildDfLogicalPlanSnafu)
    }
}

/// Counts returned only after every selected logical file has been closed.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct LogicalTableExportSummary {
    pub rows: usize,
    pub skipped_rows: usize,
    pub files: usize,
}

impl StatementExecutor {
    /// Export selected logical tables to a fresh directory using one physical query.
    /// The caller bounds concurrent units and owns retry/cleanup of this directory.
    /// Cancellation waits for in-flight I/O before aborting the open files.
    /// Closed files remain an incomplete chunk until the caller publishes its
    /// completion state.
    #[allow(clippy::too_many_arguments)]
    pub async fn export_logical_tables(
        &self,
        unit: &LogicalTableExport,
        directory: &str,
        connection: &HashMap<String, String>,
        time_range: Option<&TimestampRange>,
        limits: LogicalTableExportLimits,
        cancellation: &CancellationToken,
        query_ctx: QueryContextRef,
    ) -> Result<LogicalTableExportSummary> {
        self.export_logical_tables_managed(
            unit,
            directory,
            connection,
            time_range,
            limits,
            &cancellation.child_token(),
            query_ctx,
            None,
        )
        .await
        .map(|(summary, _)| summary)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn export_logical_tables_managed(
        &self,
        unit: &LogicalTableExport,
        directory: &str,
        connection: &HashMap<String, String>,
        time_range: Option<&TimestampRange>,
        limits: LogicalTableExportLimits,
        cancellation: &CancellationToken,
        query_ctx: QueryContextRef,
        packed: Option<PackedWriterRef>,
    ) -> Result<(LogicalTableExportSummary, ExportJobStats)> {
        let timer = ExportJobTimer::start();
        limits.validate()?;
        let (exporter, stream) = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return error::LogicalTableExportCancelledSnafu.fail(),
            result = async {
                unit.validate_table_routes(self.table_metadata_manager.table_route_manager()).await?;
                let destination = LogicalExportDestination::new(directory, connection, &self.local_file_access, &self.remote_storage_access, packed, timer.written_bytes()).await?;
                let state = self.query_engine.engine_state().session_state();
                let disk = state.runtime_env().disk_manager.clone();
                let compression = spill_compression(state.config_options().execution.spill_compression);
                // Waits for other exports before the scan starts to hold resources.
                let exporter = TableExporter::try_new(unit.logical_tables.clone(), destination, limits, self.export_memory.clone(), disk, compression, cancellation).await?;
                let output = timer.scan(self.query_engine.execute(unit.build_plan(time_range)?, with_bulk_once_scans(&query_ctx)))
                    .await.context(error::ExecLogicalPlanSnafu)?;
                let stream = match output.data {
                    OutputData::Stream(stream) => stream,
                    OutputData::RecordBatches(batches) => batches.as_stream(),
                    _ => return error::UnexpectedSnafu { violated: "expected physical query rows" }.fail(),
                };
                Ok((exporter, timer.wrap(stream)))
            } => result?,
        };
        let summary = exporter.export(stream).await?;
        let name = format!(
            "{} ({} logical tables)",
            unit.physical_table.table_info().name,
            unit.logical_tables.len()
        );
        let stats = timer.finish(name, summary.rows);
        Ok((summary, stats))
    }
}

/// Uses a per-unit backend for files or the request-owned packed destination.
/// `written` receives the bytes this unit's streams hand to the pack.
#[derive(Clone)]
pub(crate) enum LogicalExportDestination {
    Object(ObjectStore),
    Packed {
        writer: PackedWriterRef,
        written: Arc<AtomicU64>,
    },
}

impl LogicalExportDestination {
    /// Counts the unit's written bytes into `written` for either destination.
    async fn new(
        directory: &str,
        connection: &HashMap<String, String>,
        local_file_access: &LocalFileAccess,
        remote_storage_access: &RemoteStorageAccess,
        packed: Option<PackedWriterRef>,
        written: &Arc<AtomicU64>,
    ) -> Result<Self> {
        if let Some(writer) = packed {
            return Ok(Self::Packed {
                writer,
                written: written.clone(),
            });
        }
        let store = build_backend_for_write(
            &format!("{}/", directory.trim_end_matches('/')),
            connection,
            local_file_access,
            remote_storage_access,
        )
        .await
        .context(error::BuildBackendSnafu)?;
        Ok(Self::Object(
            store.layer(WrittenBytesLayer::new(written.clone())),
        ))
    }
    /// Returns the most encoded bytes that one open file retains.
    fn max_retained_bytes(&self) -> usize {
        match self {
            Self::Object(store) => packed_writer::max_retained_bytes(store),
            Self::Packed { writer, .. } => writer.max_retained_bytes(),
        }
    }

    /// Opens the file of a table. An existing object is never overwritten.
    async fn open(
        &self,
        table_id: TableId,
        table: &LogicalTableProjection,
        limits: ParquetWriterLimits,
        max_pending_reorders: usize,
    ) -> Result<(RowGroupFile, RowGroupEncoder)> {
        let schema = table.schema.clone();
        let store = match self {
            Self::Object(store) => store,
            Self::Packed { writer, written } => {
                let packed =
                    PackedTableWriter::new(writer.clone(), table.name.clone(), table_id, false)
                        .with_written_bytes(written.clone());
                let path = packed.path().to_owned();
                return RowGroupFile::open_packed(
                    schema,
                    Some(limits),
                    max_pending_reorders,
                    packed,
                )
                .map_err(|error| map_writer_error(error, &path));
            }
        };
        let path = &table.output.path;
        let conditional = store.info().capability().write_with_if_not_exists();
        if !conditional {
            ensure!(
                !store
                    .exists(path)
                    .await
                    .context(error::ReadObjectSnafu { path })?,
                InvalidLogicalTableExportSnafu {
                    reason: format!("output already exists: {path}")
                }
            );
        }
        RowGroupFile::open_with_creation(
            schema,
            store.clone(),
            path,
            Some(limits),
            max_pending_reorders,
            if conditional {
                ParquetCreationPolicy::IfNotExists
            } else {
                ParquetCreationPolicy::Overwrite
            },
        )
        .await
        .map_err(|error| map_writer_error(error, path))
    }
}

fn check_cancelled(cancellation: &CancellationToken) -> Result<()> {
    ensure!(
        !cancellation.is_cancelled(),
        error::LogicalTableExportCancelledSnafu
    );
    Ok(())
}

/// Returns whether Parquet accepts `array` as a `target` column without expanding its
/// dictionary.
fn is_writable(array: &ArrayRef, target: &DataType) -> bool {
    match array.data_type() {
        DataType::Dictionary(_, value) => {
            value.as_ref() == target && matches!(target, DataType::Utf8 | DataType::LargeUtf8)
        }
        data_type => data_type == target,
    }
}

/// Converts projected scan rows to a logical `schema`, except for dictionaries that
/// Parquet accepts as they are.
fn convert_rows(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let fields = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, array)| {
            if is_writable(array, field.data_type()) {
                let data_type = array.data_type().clone();
                Arc::new(field.as_ref().clone().with_data_type(data_type))
            } else {
                field.clone()
            }
        })
        .collect::<Vec<_>>();
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    expand_export_batch(batch, Arc::new(schema))
}

/// Limits nested casts to selected children: Arrow's List cast otherwise expands
/// the entire values array, even when the parent has been sliced.
pub(crate) fn expand_export_batch(batch: &RecordBatch, schema: SchemaRef) -> Result<RecordBatch> {
    let arrays = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(array, field)| expand_export_array(array, field.data_type()))
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(schema, arrays).context(error::ComputeArrowSnafu)
}

fn expand_export_array(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target {
        return Ok(array.clone());
    }
    match (array.data_type(), target) {
        (DataType::Dictionary(_, _), _) => {
            downcast_dictionary_array! {
                array => {
                    // Select dictionary entries before recursively converting nested values.
                    let selected = take(array.values().as_ref(), array.keys(), None)
                        .context(error::ComputeArrowSnafu)?;
                    expand_export_array(&selected, target)
                },
                _ => error::UnexpectedSnafu { violated: "invalid dictionary array" }.fail(),
            }
        }
        (DataType::List(_), DataType::List(field)) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            let start = offsets[0];
            let end = offsets[list.len()];
            let values = list.values().slice(start as usize, (end - start) as usize);
            let values = expand_export_array(&values, field.data_type())?;
            let offsets = OffsetBuffer::new(
                offsets
                    .iter()
                    .map(|offset| offset - start)
                    .collect::<Vec<_>>()
                    .into(),
            );
            Ok(Arc::new(
                ListArray::try_new(field.clone(), offsets, values, list.nulls().cloned())
                    .context(error::ComputeArrowSnafu)?,
            ))
        }
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let array = array.as_struct();
            let columns = array
                .columns()
                .iter()
                .zip(fields)
                .map(|(array, field)| expand_export_array(array, field.data_type()))
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(
                StructArray::try_new(fields.clone(), columns, array.nulls().cloned())
                    .context(error::ComputeArrowSnafu)?,
            ))
        }
        _ => cast(array, target).context(error::ComputeArrowSnafu),
    }
}

pub(crate) fn map_writer_error(
    source: common_datasource::error::Error,
    path: &str,
) -> error::Error {
    match source {
        common_datasource::error::Error::ParquetWriteCancelled {} => {
            error::LogicalTableExportCancelledSnafu.build()
        }
        common_datasource::error::Error::InvalidParquetWriterLimits {} => {
            InvalidLogicalTableExportSnafu {
                reason: "Parquet writer limits must be positive",
            }
            .build()
        }
        common_datasource::error::Error::ParquetWriterResource { reason } => {
            LogicalTableExportResourceSnafu { reason }.build()
        }
        common_datasource::error::Error::WriteObject { error, .. }
            if error.kind() == object_store::ErrorKind::ConditionNotMatch =>
        {
            let reason = format!("output already exists: {path}");
            InvalidLogicalTableExportSnafu { reason }.build()
        }
        source => error::WriteStreamToFileSnafu { path }.into_error(source),
    }
}

// Count only selected logical values before dictionary expansion, including nested
// histogram lists/structs. Offset and validity overhead is charged per value.
fn estimate_value_size(array: &dyn Array, row: usize) -> Result<usize> {
    if array.is_null(row) && !matches!(array.data_type(), DataType::Struct(_) | DataType::List(_)) {
        return Ok(32);
    }
    let bytes = match array.data_type() {
        DataType::Boolean => 1,
        DataType::Null => 0,
        DataType::Utf8 => array.as_string::<i32>().value(row).len(),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row).len(),
        DataType::Utf8View => array.as_string_view().value(row).len(),
        DataType::Binary => array.as_binary::<i32>().value(row).len(),
        DataType::LargeBinary => array.as_binary::<i64>().value(row).len(),
        DataType::BinaryView => array.as_binary_view().value(row).len(),
        DataType::Struct(_) => {
            array
                .as_struct()
                .columns()
                .iter()
                .try_fold(0usize, |sum, child| {
                    Ok::<_, error::Error>(
                        sum.saturating_add(estimate_value_size(child.as_ref(), row)?),
                    )
                })?
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            (offsets[row] as usize..offsets[row + 1] as usize).try_fold(0usize, |sum, index| {
                Ok::<_, error::Error>(
                    sum.saturating_add(estimate_value_size(list.values().as_ref(), index)?),
                )
            })?
        }
        DataType::Dictionary(_, _) => {
            downcast_dictionary_array! {
                array => {
                    match array.key(row) {
                        Some(index) => estimate_value_size(array.values().as_ref(), index)?,
                        None => 0,
                    }
                },
                _ => return error::UnexpectedSnafu { violated: "invalid dictionary array" }.fail(),
            }
        }
        other => other
            .primitive_width()
            .with_context(|| InvalidLogicalTableExportSnafu {
                reason: format!("unsupported Metric Parquet type: {other}"),
            })?,
    };
    Ok(bytes.saturating_add(16))
}

/// Estimates a conservative byte upper bound with bounded work on an async task.
/// `None` means this path cannot estimate the batch, not that it exceeds a budget.
fn estimate_batch_bytes_upper_bound(
    batch: &RecordBatch,
    rows: usize,
    json_columns: &[usize],
) -> Result<Option<usize>> {
    let mut dictionary_values = 1024usize;
    let mut max_row_bytes = 0usize;
    for (index, array) in batch.columns().iter().enumerate() {
        let size = if let Some(width) = array.data_type().primitive_width() {
            (width + 16).max(32)
        } else if let Some(dictionary) = array.as_any_dictionary_opt()
            && dictionary.values().len() < rows
            && dictionary.values().len() <= dictionary_values
            && matches!(
                dictionary.values().data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
        {
            let values = dictionary.values();
            dictionary_values -= values.len();
            let max = (0..values.len()).try_fold(0usize, |max, row| {
                Ok::<_, error::Error>(max.max(estimate_value_size(values.as_ref(), row)?))
            })?;
            max.saturating_add(16).max(32)
        } else {
            return Ok(None);
        };
        let expansion = if json_columns.contains(&index) { 8 } else { 1 };
        max_row_bytes = max_row_bytes.saturating_add(size.saturating_mul(expansion));
    }
    Ok(max_row_bytes.checked_mul(rows))
}

pub(crate) fn rows_within_budget(
    batch: &RecordBatch,
    start: usize,
    end: usize,
    budget: usize,
    json_columns: &[usize],
) -> Result<(usize, usize)> {
    if start < end
        && let Some(bytes) = estimate_batch_bytes_upper_bound(batch, end - start, json_columns)?
        && bytes <= budget
    {
        return Ok((end - start, bytes));
    }
    let mut bytes = 0usize;
    let mut row = start;
    while row < end {
        let row_bytes =
            batch
                .columns()
                .iter()
                .enumerate()
                .try_fold(0usize, |sum, (index, array)| {
                    // JSON escaping and number formatting only expand JSON values.
                    let expansion = if json_columns.contains(&index) && !array.is_null(row) {
                        8
                    } else {
                        1
                    };
                    let size = estimate_value_size(array.as_ref(), row)?;
                    Ok::<_, error::Error>(sum.saturating_add(size.saturating_mul(expansion)))
                })?;
        if row_bytes > budget.saturating_sub(bytes) {
            break;
        }
        bytes += row_bytes;
        row += 1;
    }
    ensure!(
        row > start,
        LogicalTableExportResourceSnafu {
            reason: "one expanded logical row exceeds conversion byte budget"
        }
    );
    Ok((row - start, bytes))
}

#[cfg(test)]
mod tests;
