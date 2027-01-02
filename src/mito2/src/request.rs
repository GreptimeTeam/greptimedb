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

//! Worker requests.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use api::helper::{
    ColumnDataTypeWrapper, is_column_type_value_eq, is_semantic_type_eq, pb_value_to_value_ref,
    proto_value_type, proto_value_type_match,
};
use api::v1::column_def::options_from_column_schema;
use api::v1::value::ValueData;
use api::v1::{ColumnDataType, ColumnSchema, OpType, Rows, SemanticType, Value, WriteHint};
use common_telemetry::info;
use common_time::Timestamp;
use datatypes::arrow::array::{Array, ArrayRef, AsArray};
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::{ConcreteDataType, DataType};
use mito_codec::row_converter::sparse::{
    MAX_SPARSE_KEY_BYTES, SparsePrimaryKeyValidator, read_prevalidated_series_ids,
};
use partition::expr::PartitionExpr;
use prometheus::HistogramTimer;
use prost::Message;
use smallvec::SmallVec;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::ManifestVersion;
use store_api::codec::{PrimaryKeyEncoding, infer_primary_key_encoding_from_hint};
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataRef};
use store_api::region_engine::{
    MitoCopyRegionFromResponse, SetRegionRoleStateResponse, SettableRegionRoleState,
};
use store_api::region_request::{
    AffectedRows, ApplyStagingManifestRequest, EnterStagingRequest, RegionAlterRequest,
    RegionBuildIndexRequest, RegionBulkInsertsRequest, RegionCatchupRequest, RegionCleanUpRequest,
    RegionCloseRequest, RegionCompactRequest, RegionCreateRequest, RegionDropRequest,
    RegionFlushRequest, RegionOpenRequest, RegionRequest, RegionTruncateRequest,
    StagingPartitionDirective,
};
use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;
use store_api::storage::{FileId, RegionId, SequenceNumber};
use tokio::sync::oneshot::{self, Receiver, Sender};

use crate::compaction::{CompactionExecution, CompactionGuard, CompactionPickFinished};
use crate::error::{
    CompactRegionSnafu, ComputeArrowSnafu, ConvertColumnDataTypeSnafu, CreateDefaultSnafu,
    EncodeSnafu, Error, FillDefaultSnafu, FlushRegionSnafu, InvalidPartitionExprSnafu,
    InvalidRecordBatchSnafu, InvalidRequestSnafu, MissingPartitionExprSnafu, RecvSnafu, Result,
    UnexpectedSnafu,
};
use crate::flush::FlushReason;
use crate::manifest::action::{PendingTail, RegionEdit, TruncateKind};
use crate::memtable::MemtableId;
use crate::memtable::bulk::part::{BulkPart, replace_column};
use crate::memtable::time_partition::fits_time_partition;
use crate::metrics::COMPACTION_ELAPSED_TOTAL;
use crate::region::catchup::{CatchupPreparation, TakeoverPrepared};
use crate::region::options::RegionOptions;
use crate::region::{LeaderState, MitoRegionRef};
use crate::sst::file::{FileMeta, FileMetaRef};
use crate::sst::index::{IndexBuildType, ResultMpscSender};
use crate::wal::EntryId;
use crate::wal::entry_distributor::WalEntryReceiver;

/// Request to write a region.
#[derive(Debug)]
pub struct WriteRequest {
    /// Region to write.
    pub region_id: RegionId,
    /// Type of the write request.
    pub op_type: OpType,
    /// Rows to write.
    pub rows: Rows,
    /// Map column name to column index in `rows`.
    pub name_to_index: HashMap<String, usize>,
    /// Whether each column has null.
    pub has_null: Vec<bool>,
    /// Whether this insert should skip WAL. Never applies to deletes.
    pub skip_wal: bool,
    /// Write hint.
    pub hint: Option<WriteHint>,
    /// Region metadata on the time of this request is created.
    pub(crate) region_metadata: Option<RegionMetadataRef>,
    /// Partition expression version for the region.
    pub partition_expr_version: Option<u64>,
}

impl WriteRequest {
    /// Creates a new request.
    ///
    /// Returns `Err` if `rows` are invalid.
    pub fn new(
        region_id: RegionId,
        op_type: OpType,
        rows: Rows,
        region_metadata: Option<RegionMetadataRef>,
    ) -> Result<WriteRequest> {
        let mut name_to_index = HashMap::with_capacity(rows.schema.len());
        for (index, column) in rows.schema.iter().enumerate() {
            ensure!(
                name_to_index
                    .insert(column.column_name.clone(), index)
                    .is_none(),
                InvalidRequestSnafu {
                    region_id,
                    reason: format!("duplicate column {}", column.column_name),
                }
            );
            // Converting the type checks its extensions (e.g. decimal precision and scale) on
            // every path, including sparse writes that skip `check_schema`.
            ColumnDataTypeWrapper::try_new(column.datatype, column.datatype_extension.clone())
                .and_then(ConcreteDataType::try_from)
                .map_err(|err| {
                    InvalidRequestSnafu {
                        region_id,
                        reason: format!("invalid type for column {}: {err}", column.column_name),
                    }
                    .build()
                })?;
        }

        let mut has_null = vec![false; rows.schema.len()];
        for row in &rows.rows {
            ensure!(
                row.values.len() == rows.schema.len(),
                InvalidRequestSnafu {
                    region_id,
                    reason: format!(
                        "row has {} columns but schema has {}",
                        row.values.len(),
                        rows.schema.len()
                    ),
                }
            );

            for (i, (value, column_schema)) in row.values.iter().zip(&rows.schema).enumerate() {
                validate_proto_value(region_id, value, column_schema)?;

                if value.value_data.is_none() {
                    has_null[i] = true;
                }
            }
        }

        Ok(WriteRequest {
            region_id,
            op_type,
            rows,
            name_to_index,
            has_null,
            hint: None,
            skip_wal: false,
            region_metadata,
            partition_expr_version: None,
        })
    }

    /// Sets the request-level WAL policy.
    pub fn with_skip_wal(mut self, skip_wal: bool) -> Self {
        self.skip_wal = skip_wal;
        self
    }

    /// Sets the write hint.
    pub fn with_hint(mut self, hint: Option<WriteHint>) -> Self {
        self.hint = hint;
        self
    }

    pub fn with_partition_expr_version(mut self, partition_expr_version: Option<u64>) -> Self {
        self.partition_expr_version = partition_expr_version;
        self
    }

    /// Returns the encoding hint.
    pub fn primary_key_encoding(&self) -> PrimaryKeyEncoding {
        infer_primary_key_encoding_from_hint(self.hint.as_ref())
    }

    /// Rejects raw row keys for sparse destinations, and pre-encoded keys for dense destinations,
    /// before WAL admission.
    pub(crate) fn check_primary_key_encoding(&self, metadata: &RegionMetadata) -> Result<()> {
        ensure!(
            metadata.primary_key_encoding != PrimaryKeyEncoding::Sparse
                || self.primary_key_encoding() == PrimaryKeyEncoding::Sparse,
            InvalidRequestSnafu {
                region_id: self.region_id,
                reason: "sparse regions require pre-encoded primary keys",
            }
        );
        ensure!(
            metadata.primary_key_encoding == PrimaryKeyEncoding::Sparse
                || self.primary_key_encoding() != PrimaryKeyEncoding::Sparse,
            InvalidRequestSnafu {
                region_id: self.region_id,
                reason: "pre-encoded primary keys require a sparse region",
            }
        );
        if self.primary_key_encoding() == PrimaryKeyEncoding::Sparse
            && let Some(index) = self.column_index_by_name(PRIMARY_KEY_COLUMN_NAME)
        {
            ensure!(
                !self.rows.rows.iter().any(|row| matches!(
                    &row.values[index].value_data,
                    Some(ValueData::BinaryValue(key)) if key.len() > MAX_SPARSE_KEY_BYTES
                )),
                InvalidRequestSnafu {
                    region_id: self.region_id,
                    reason: oversized_sparse_key_reason(),
                }
            );
        }
        Ok(())
    }

    /// Rejects a sparse write whose rows do not carry a non-null time index in the second
    /// column, where the sparse row codec reads it. [`Self::check_schema`] validates dense writes;
    /// sparse writes skip that check.
    pub(crate) fn check_sparse_time_index(&self, metadata: &RegionMetadata) -> Result<()> {
        if self.primary_key_encoding() != PrimaryKeyEncoding::Sparse || self.rows.rows.is_empty() {
            return Ok(());
        }
        let name = &metadata.time_index_column().column_schema.name;
        ensure!(
            self.column_index_by_name(name) == Some(1),
            InvalidRequestSnafu {
                region_id: self.region_id,
                reason: format!(
                    "sparse rows require time index column {name} in the second column"
                ),
            }
        );
        ensure!(
            !self.has_null[1],
            InvalidRequestSnafu {
                region_id: self.region_id,
                reason: format!("column {name} is not null but input has null"),
            }
        );
        Ok(())
    }

    /// Rejects sparse rows whose first column isn't the encoded primary key, or whose encoded key
    /// is malformed, see [check_sparse_rows].
    pub(crate) fn check_sparse_keys(&self) -> Result<()> {
        if self.primary_key_encoding() != PrimaryKeyEncoding::Sparse || self.rows.rows.is_empty() {
            return Ok(());
        }
        ensure!(
            self.rows
                .schema
                .first()
                .is_some_and(|column| column.column_name == PRIMARY_KEY_COLUMN_NAME),
            InvalidRequestSnafu {
                region_id: self.region_id,
                reason: format!(
                    "sparse rows require column {PRIMARY_KEY_COLUMN_NAME} in the first column"
                ),
            }
        );
        check_sparse_rows(&self.rows)
    }

    /// Rejects rows with a timestamp that no memtable time partition holds. The memtable would
    /// refuse them after the WAL append, so the replay would meet them again.
    pub(crate) fn check_time_index(&self, metadata: &RegionMetadata) -> Result<()> {
        let time_index = &metadata.time_index_column().column_schema.name;
        // `name_to_index` only knows the columns the request sent, not the filled ones.
        let Some(index) = self
            .rows
            .schema
            .iter()
            .position(|column| column.column_name == *time_index)
        else {
            return Ok(());
        };
        let refused = self
            .rows
            .rows
            .iter()
            .find_map(|row| match row.values[index].value_data {
                Some(
                    ValueData::TimestampSecondValue(value)
                    | ValueData::TimestampMillisecondValue(value)
                    | ValueData::TimestampMicrosecondValue(value)
                    | ValueData::DatetimeValue(value)
                    | ValueData::TimestampNanosecondValue(value),
                ) if !fits_time_partition(value) => Some(value),
                _ => None,
            });
        match refused {
            Some(value) => Err(time_index_out_of_range(metadata, value)),
            None => Ok(()),
        }
    }

    /// Returns estimated size of the request.
    pub(crate) fn estimated_size(&self) -> usize {
        let row_size = self
            .rows
            .rows
            .first()
            .map(|row| row.encoded_len())
            .unwrap_or(0);
        row_size * self.rows.rows.len()
    }

    /// Gets column index by name.
    pub fn column_index_by_name(&self, name: &str) -> Option<usize> {
        self.name_to_index.get(name).copied()
    }

    /// Checks schema of rows is compatible with schema of the region.
    ///
    /// If column with default value is missing, it returns a special [FillDefault](crate::error::Error::FillDefault)
    /// error.
    pub(crate) fn check_schema(&self, metadata: &RegionMetadata) -> Result<()> {
        debug_assert_eq!(self.region_id, metadata.region_id);

        self.check_primary_key_encoding(metadata)?;
        let region_id = self.region_id;
        // Index all columns in rows.
        let rows_columns = self
            .rows
            .schema
            .iter()
            .map(|schema| {
                let column = RowColumn {
                    request: self,
                    schema,
                };
                (schema.column_name.as_str(), column)
            })
            .collect();
        let need_fill_default =
            check_request_columns(region_id, metadata, rows_columns, |column| {
                self.check_missing_column(column)
            })?;

        // If we need to fill default values, return a special error.
        ensure!(!need_fill_default, FillDefaultSnafu { region_id });

        Ok(())
    }

    /// Tries to fill missing columns.
    ///
    /// Currently, our protobuf format might be inefficient when we need to fill lots of null
    /// values.
    pub(crate) fn fill_missing_columns(&mut self, metadata: &RegionMetadata) -> Result<()> {
        debug_assert_eq!(self.region_id, metadata.region_id);

        let mut columns_to_fill = vec![];
        for column in &metadata.column_metadatas {
            if !self.name_to_index.contains_key(&column.column_schema.name) {
                columns_to_fill.push(column);
            }
        }
        self.fill_columns(columns_to_fill)?;

        Ok(())
    }

    /// Checks the schema and fill missing columns.
    pub(crate) fn maybe_fill_missing_columns(&mut self, metadata: &RegionMetadata) -> Result<()> {
        // Removes the columns filled for an older schema, so the request is checked
        // as sent and filled again for this schema.
        let num_columns = self.name_to_index.len();
        if self.rows.schema.len() > num_columns {
            self.rows.schema.truncate(num_columns);
            for row in &mut self.rows.rows {
                row.values.truncate(num_columns);
            }
        }
        if let Err(e) = self.check_schema(metadata) {
            if e.is_fill_default() {
                // TODO(yingwen): Add metrics for this case.
                // We need to fill default value. The write request may be a request
                // sent before changing the schema.
                self.fill_missing_columns(metadata)?;
            } else {
                return Err(e);
            }
        }

        Ok(())
    }

    /// Fills default value for specific `columns`.
    fn fill_columns(&mut self, columns: Vec<&ColumnMetadata>) -> Result<()> {
        let mut default_values = Vec::with_capacity(columns.len());
        let mut columns_to_fill = Vec::with_capacity(columns.len());
        for column in columns {
            let default_value = self.column_default_value(column)?;
            if default_value.value_data.is_some() {
                default_values.push(default_value);
                columns_to_fill.push(column);
            }
        }

        for row in &mut self.rows.rows {
            row.values.extend(default_values.iter().cloned());
        }

        for column in columns_to_fill {
            let (datatype, datatype_ext) =
                ColumnDataTypeWrapper::try_from(column.column_schema.data_type.clone())
                    .with_context(|_| ConvertColumnDataTypeSnafu {
                        reason: format!(
                            "no protobuf type for column {} ({:?})",
                            column.column_schema.name, column.column_schema.data_type
                        ),
                    })?
                    .to_parts();
            self.rows.schema.push(ColumnSchema {
                column_name: column.column_schema.name.clone(),
                datatype: datatype as i32,
                semantic_type: column.semantic_type as i32,
                datatype_extension: datatype_ext,
                options: options_from_column_schema(&column.column_schema),
            });
        }

        Ok(())
    }

    /// Checks whether we should allow a row doesn't provide this column.
    fn check_missing_column(&self, column: &ColumnMetadata) -> Result<()> {
        if self.op_type == OpType::Delete {
            if column.semantic_type == SemanticType::Field {
                // For delete request, all tags and timestamp is required. We don't fill default
                // tag or timestamp while deleting rows.
                return Ok(());
            } else {
                return InvalidRequestSnafu {
                    region_id: self.region_id,
                    reason: format!("delete requests need column {}", column.column_schema.name),
                }
                .fail();
            }
        }

        // Not a delete request. Checks whether they have default value.
        check_column_can_be_filled(self.region_id, column)
    }

    /// Returns the default value for specific column.
    fn column_default_value(&self, column: &ColumnMetadata) -> Result<Value> {
        let default_value = match self.op_type {
            OpType::Delete => {
                ensure!(
                    column.semantic_type == SemanticType::Field,
                    InvalidRequestSnafu {
                        region_id: self.region_id,
                        reason: format!(
                            "delete requests need column {}",
                            column.column_schema.name
                        ),
                    }
                );

                // For delete request, we need a default value for padding so we
                // can delete a row even a field doesn't have a default value. So the
                // value doesn't need to following the default value constraint of the
                // column.
                if column.column_schema.is_nullable() {
                    datatypes::value::Value::Null
                } else {
                    column.column_schema.data_type.default_value()
                }
            }
            OpType::Put => {
                // For put requests, we use the default value from column schema.
                if column.column_schema.is_default_impure() {
                    UnexpectedSnafu {
                        reason: format!(
                            "unexpected impure default value with region_id: {}, column: {}, default_value: {:?}",
                            self.region_id,
                            column.column_schema.name,
                            column.column_schema.default_constraint(),
                        ),
                    }
                    .fail()?
                }
                column
                    .column_schema
                    .create_default()
                    .context(CreateDefaultSnafu {
                        region_id: self.region_id,
                        column: &column.column_schema.name,
                    })?
                    // This column doesn't have default value.
                    .with_context(|| InvalidRequestSnafu {
                        region_id: self.region_id,
                        reason: format!(
                            "column {} does not have default value",
                            column.column_schema.name
                        ),
                    })?
            }
        };

        // Convert default value into proto's value.
        Ok(api::helper::to_grpc_value(default_value))
    }
}

/// A column of a write request, as [check_request_columns] sees it.
trait RequestColumn {
    /// Returns whether the column has the data type of `column`.
    fn has_type_of(&self, column: &ColumnMetadata) -> bool;

    /// Describes the data type of the column in errors.
    fn type_name(&self) -> String;

    /// Returns the semantic type of the column if the request carries one.
    fn semantic_type(&self) -> Option<i32>;

    /// Returns whether the column contains nulls.
    fn has_null(&self) -> bool;
}

/// Checks the columns of a write request against the region schema. Each column
/// must be a column of the region, have its data type and, if the request carries
/// one, its semantic type, and contain nulls only if the region column is
/// nullable. `check_missing` checks the region columns that the request doesn't
/// have. Returns whether there are such columns.
fn check_request_columns<C: RequestColumn>(
    region_id: RegionId,
    metadata: &RegionMetadata,
    mut columns: HashMap<&str, C>,
    mut check_missing: impl FnMut(&ColumnMetadata) -> Result<()>,
) -> Result<bool> {
    let mut has_missing = false;
    for column in &metadata.column_metadatas {
        let Some(input_col) = columns.remove(column.column_schema.name.as_str()) else {
            check_missing(column)?;
            has_missing = true;
            continue;
        };
        // Check data type.
        ensure!(
            input_col.has_type_of(column),
            InvalidRequestSnafu {
                region_id,
                reason: format!(
                    "column {} expect type {:?}, given: {}",
                    column.column_schema.name,
                    column.column_schema.data_type,
                    input_col.type_name(),
                )
            }
        );

        // Check semantic type.
        if let Some(semantic_type) = input_col.semantic_type() {
            ensure!(
                is_semantic_type_eq(semantic_type, column.semantic_type),
                InvalidRequestSnafu {
                    region_id,
                    reason: format!(
                        "column {} has semantic type {:?}, given: {}({})",
                        column.column_schema.name,
                        column.semantic_type,
                        api::v1::SemanticType::try_from(semantic_type)
                            .map(|v| v.as_str_name())
                            .unwrap_or("Unknown"),
                        semantic_type
                    ),
                }
            );
        }

        // Check nullable.
        ensure!(
            !input_col.has_null() || column.column_schema.is_nullable(),
            InvalidRequestSnafu {
                region_id,
                reason: format!(
                    "column {} is not null but input has null",
                    column.column_schema.name
                ),
            }
        );
    }

    // Checks all columns in the request exist in the region.
    if !columns.is_empty() {
        let names: Vec<_> = columns.into_keys().collect();
        return InvalidRequestSnafu {
            region_id,
            reason: format!("unknown columns: {:?}", names),
        }
        .fail();
    }

    Ok(has_missing)
}

/// Checks that a write may leave out `column`, which is then filled with its
/// default value or null.
fn check_column_can_be_filled(region_id: RegionId, column: &ColumnMetadata) -> Result<()> {
    ensure!(
        column.column_schema.is_nullable() || column.column_schema.default_constraint().is_some(),
        InvalidRequestSnafu {
            region_id,
            reason: format!("missing column {}", column.column_schema.name),
        }
    );
    Ok(())
}

/// A column of the rows of a [WriteRequest].
struct RowColumn<'a> {
    request: &'a WriteRequest,
    schema: &'a ColumnSchema,
}

impl RequestColumn for RowColumn<'_> {
    fn has_type_of(&self, column: &ColumnMetadata) -> bool {
        is_column_type_value_eq(
            self.schema.datatype,
            self.schema.datatype_extension.clone(),
            &column.column_schema.data_type,
        )
    }

    fn type_name(&self) -> String {
        format!(
            "{}({})",
            ColumnDataType::try_from(self.schema.datatype)
                .map(|v| v.as_str_name())
                .unwrap_or("Unknown"),
            self.schema.datatype,
        )
    }

    fn semantic_type(&self) -> Option<i32> {
        Some(self.schema.semantic_type)
    }

    fn has_null(&self) -> bool {
        // Safety: `name_to_index` has every column of the request.
        self.request.has_null[self.request.name_to_index[&self.schema.column_name]]
    }
}

/// A column of the batch of a bulk insert.
struct BulkColumn<'a> {
    array: &'a ArrayRef,
    field: &'a datatypes::arrow::datatypes::Field,
}

impl RequestColumn for BulkColumn<'_> {
    fn has_type_of(&self, column: &ColumnMetadata) -> bool {
        let actual = self.array.data_type();
        let data_type = &column.column_schema.data_type;
        // The memtables convert tags of any string encoding.
        if column.semantic_type == SemanticType::Tag && data_type.is_string() {
            return match actual {
                ArrowDataType::Dictionary(key, value) => key.is_integer() && value.is_string(),
                actual => actual.is_string(),
            };
        }
        if data_type.is_json2() && datatypes::extension::json::is_json2_extension_type(self.field) {
            return matches!(actual, ArrowDataType::Struct(_) | ArrowDataType::Null)
                && datatypes::extension::json::json2_remainder_field(self.field).is_ok()
                && datatypes::types::json_type::JsonNativeType::try_from(actual).is_ok();
        }
        *actual == data_type.as_arrow_type()
    }

    fn type_name(&self) -> String {
        self.array.data_type().to_string()
    }

    fn semantic_type(&self) -> Option<i32> {
        None
    }

    fn has_null(&self) -> bool {
        self.array.logical_null_count() > 0
    }
}

/// Checks the batch of a bulk insert against the region schema with the rules
/// [WriteRequest::check_schema] applies to rows: column names are unique, every
/// column is a column of the region with its Arrow type and contains nulls only
/// if the region column is nullable, and a missing column is nullable or has a
/// default value. Tags may use any string encoding. Sparse batches must carry the
/// tags in one encoded primary key column. Companion tag columns (for example,
/// `__table_id` for partition expressions) are allowed and checked against the
/// region schema; the encoded key remains authoritative for storage. Returns
/// whether the batch misses columns that the writer fills.
pub fn check_bulk_insert_batch(metadata: &RegionMetadata, batch: &RecordBatch) -> Result<bool> {
    let region_id = metadata.region_id;
    let sparse = metadata.primary_key_encoding == PrimaryKeyEncoding::Sparse;
    let mut primary_key = None;
    let mut columns = HashMap::with_capacity(batch.num_columns());
    for (field, array) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        let duplicate = if sparse && field.name() == PRIMARY_KEY_COLUMN_NAME {
            primary_key.replace(array).is_some()
        } else {
            columns
                .insert(field.name().as_str(), BulkColumn { array, field })
                .is_some()
        };
        ensure!(
            !duplicate,
            InvalidRequestSnafu {
                region_id,
                reason: format!("duplicate column {}", field.name()),
            }
        );
    }
    ensure!(
        !sparse || primary_key.is_some(),
        InvalidRequestSnafu {
            region_id,
            reason: "sparse regions require a pre-encoded __primary_key column",
        }
    );
    if let Some(primary_key) = primary_key {
        // The writer casts the encoded primary key to a dictionary of binary.
        let type_matches = match primary_key.data_type() {
            ArrowDataType::Binary => true,
            ArrowDataType::Dictionary(key, value) => {
                key.is_integer() && **value == ArrowDataType::Binary
            }
            _ => false,
        };
        ensure!(
            type_matches && primary_key.logical_null_count() == 0,
            InvalidRequestSnafu {
                region_id,
                reason: format!(
                    "column {PRIMARY_KEY_COLUMN_NAME} must be binary without nulls, given: {}",
                    primary_key.data_type()
                ),
            }
        );
        ensure!(
            !sparse_key_array_exceeds_limit(primary_key.as_ref()),
            InvalidRequestSnafu {
                region_id,
                reason: oversized_sparse_key_reason(),
            }
        );
    }
    let mut needs_fill = false;
    check_request_columns(region_id, metadata, columns, |column| {
        if primary_key.is_some() && column.semantic_type == SemanticType::Tag {
            Ok(())
        } else {
            needs_fill = true;
            check_column_can_be_filled(region_id, column)
        }
    })?;
    Ok(needs_fill)
}

/// Returns the error for a time index `value` that no memtable time partition holds.
pub(crate) fn time_index_out_of_range(metadata: &RegionMetadata, value: i64) -> Error {
    let timestamp = Timestamp::new(value, metadata.time_index_type().unit());
    InvalidRequestSnafu {
        region_id: metadata.region_id,
        reason: format!("Timestamp out of range: {timestamp:?}"),
    }
    .build()
}

/// Checks the encoded primary keys of sparse rows, skipping a key equal to the last validated key
/// with the same table id and TSID. The memtable reads the key from the first column whatever its
/// name, so this checks that column. Replayed rows from older releases may name it differently.
pub fn check_sparse_rows(rows: &Rows) -> Result<()> {
    // The ids are read before the key is validated. They only select the key to compare with, so
    // a key with wrong ids is validated again rather than skipped.
    let mut validated_by_series: hashbrown::HashMap<Option<(u32, u64)>, &[u8]> =
        hashbrown::HashMap::new();
    let mut validator = SparsePrimaryKeyValidator::default();
    for row in &rows.rows {
        let Some(ValueData::BinaryValue(key)) = row
            .values
            .first()
            .and_then(|value| value.value_data.as_ref())
        else {
            return InvalidRecordBatchSnafu {
                reason: "encoded primary key must be binary and not null",
            }
            .fail();
        };
        let series = read_prevalidated_series_ids(key);
        if validated_by_series.get(&series) != Some(&key.as_slice()) {
            validator.validate(key).context(EncodeSnafu)?;
            validated_by_series.insert(series, key);
        }
    }
    Ok(())
}

/// Casts the encoded sparse primary key column of a bulk batch to the dictionary that the
/// memtables store, and checks each key that a row references once. Returns the batch with the
/// cast column, so the conversion for the memtable doesn't deduplicate the keys again. An empty
/// batch, which the worker answers without writing, or a batch without the column is returned as
/// it is.
pub fn check_sparse_key_column(batch: RecordBatch) -> Result<RecordBatch> {
    if batch.num_rows() == 0 {
        return Ok(batch);
    }
    let Some((index, _)) = batch.schema_ref().column_with_name(PRIMARY_KEY_COLUMN_NAME) else {
        return Ok(batch);
    };
    let column = batch.column(index);
    let is_binary = match column.data_type() {
        ArrowDataType::Binary => true,
        ArrowDataType::Dictionary(_, value) => **value == ArrowDataType::Binary,
        _ => false,
    };
    ensure!(
        is_binary,
        InvalidRecordBatchSnafu {
            reason: "encoded primary keys must be binary",
        }
    );
    let keys = datatypes::arrow::compute::cast(column, &primary_key_dictionary_type())
        .context(ComputeArrowSnafu)?;
    validate_sparse_dictionary(keys.as_ref())?;
    replace_column(&batch, index, keys)
}

/// Returns the Arrow type of a primary key dictionary in the memtables.
fn primary_key_dictionary_type() -> ArrowDataType {
    ArrowDataType::Dictionary(
        Box::new(ArrowDataType::UInt32),
        Box::new(ArrowDataType::Binary),
    )
}

/// Validates each referenced key once; sliced dictionaries may retain unused invalid values.
fn validate_sparse_dictionary(keys: &dyn Array) -> Result<()> {
    ensure!(
        keys.logical_null_count() == 0,
        InvalidRecordBatchSnafu {
            reason: "encoded primary key must not be null",
        }
    );
    let dictionary = keys
        .as_dictionary_opt::<datatypes::arrow::datatypes::UInt32Type>()
        .context(InvalidRecordBatchSnafu {
            reason: "encoded primary keys must be a UInt32 binary dictionary",
        })?;
    let values = dictionary
        .values()
        .as_binary_opt::<i32>()
        .context(InvalidRecordBatchSnafu {
            reason: "encoded primary keys must be binary",
        })?;
    let mut validated = vec![false; values.len()];
    let mut validator = SparsePrimaryKeyValidator::default();
    for &index in dictionary.keys().values() {
        let index = index as usize;
        if !validated[index] {
            validator
                .validate(values.value(index))
                .context(EncodeSnafu)?;
            validated[index] = true;
        }
    }
    Ok(())
}

fn oversized_sparse_key_reason() -> String {
    format!("encoded sparse primary key exceeds {MAX_SPARSE_KEY_BYTES} bytes")
}

/// Checks lengths after the bulk schema has established the Binary key type.
fn sparse_key_array_exceeds_limit(keys: &dyn Array) -> bool {
    if let Some(dictionary) = keys.as_any_dictionary_opt() {
        let values = dictionary.values().as_binary::<i32>();
        values
            .iter()
            .flatten()
            .any(|key| key.len() > MAX_SPARSE_KEY_BYTES)
            && dictionary
                .normalized_keys()
                .into_iter()
                .any(|index| values.value_length(index) as usize > MAX_SPARSE_KEY_BYTES)
    } else {
        keys.as_binary::<i32>()
            .iter()
            .flatten()
            .any(|key| key.len() > MAX_SPARSE_KEY_BYTES)
    }
}

/// Validate proto value schema.
pub(crate) fn validate_proto_value(
    region_id: RegionId,
    value: &Value,
    column_schema: &ColumnSchema,
) -> Result<()> {
    if let Some(value_type) = proto_value_type(value) {
        let column_type = ColumnDataType::try_from(column_schema.datatype).map_err(|_| {
            InvalidRequestSnafu {
                region_id,
                reason: format!(
                    "column {} has unknown type {}",
                    column_schema.column_name, column_schema.datatype
                ),
            }
            .build()
        })?;
        ensure!(
            proto_value_type_match(column_type, value_type),
            InvalidRequestSnafu {
                region_id,
                reason: format!(
                    "value has type {:?}, but column {} has type {:?}({})",
                    value_type, column_schema.column_name, column_type, column_schema.datatype,
                ),
            }
        );
    }

    // List and struct values carry nested type extensions; decoding them here
    // lets `KeyValues` decode the stored rows without failing later.
    if matches!(
        value.value_data,
        Some(ValueData::ListValue(_) | ValueData::StructValue(_))
    ) {
        pb_value_to_value_ref(value, column_schema.datatype_extension.as_ref()).map_err(|err| {
            InvalidRequestSnafu {
                region_id,
                reason: format!(
                    "invalid value for column {}: {err}",
                    column_schema.column_name
                ),
            }
            .build()
        })?;
    }

    Ok(())
}

/// Oneshot output result sender.
#[derive(Debug)]
pub struct OutputTx(Sender<Result<AffectedRows>>);

impl OutputTx {
    /// Creates a new output sender.
    pub(crate) fn new(sender: Sender<Result<AffectedRows>>) -> OutputTx {
        OutputTx(sender)
    }

    /// Sends the `result`.
    pub(crate) fn send(self, result: Result<AffectedRows>) {
        // Ignores send result.
        let _ = self.0.send(result);
    }

    /// Returns whether nobody waits for the result any more.
    fn is_closed(&self) -> bool {
        self.0.is_closed()
    }
}

/// Optional output result sender.
#[derive(Debug)]
pub(crate) struct OptionOutputTx(Option<OutputTx>);

impl OptionOutputTx {
    /// Creates a sender.
    pub(crate) fn new(sender: Option<OutputTx>) -> OptionOutputTx {
        OptionOutputTx(sender)
    }

    /// Creates an empty sender.
    pub(crate) fn none() -> OptionOutputTx {
        OptionOutputTx(None)
    }

    /// Sends the `result` and consumes the inner sender.
    pub(crate) fn send_mut(&mut self, result: Result<AffectedRows>) {
        if let Some(sender) = self.0.take() {
            sender.send(result);
        }
    }

    /// Sends the `result` and consumes the sender.
    pub(crate) fn send(mut self, result: Result<AffectedRows>) {
        if let Some(sender) = self.0.take() {
            sender.send(result);
        }
    }

    /// Takes the inner sender.
    pub(crate) fn take_inner(&mut self) -> Option<OutputTx> {
        self.0.take()
    }

    /// Returns whether there is a sender and nobody waits for its result any more.
    pub(crate) fn is_closed(&self) -> bool {
        self.0.as_ref().is_some_and(|sender| sender.is_closed())
    }
}

impl From<Sender<Result<AffectedRows>>> for OptionOutputTx {
    fn from(sender: Sender<Result<AffectedRows>>) -> Self {
        Self::new(Some(OutputTx::new(sender)))
    }
}

impl OnFailure for OptionOutputTx {
    fn on_failure(&mut self, err: Error) {
        self.send_mut(Err(err));
    }
}

/// Callback on failure.
pub(crate) trait OnFailure {
    /// Handles `err` on failure.
    fn on_failure(&mut self, err: Error);
}

/// Sender and write request.
#[derive(Debug)]
pub(crate) struct SenderWriteRequest {
    /// Result sender.
    pub(crate) sender: OptionOutputTx,
    pub(crate) request: WriteRequest,
}

pub(crate) struct SenderBulkRequest {
    pub(crate) skip_wal: bool,
    pub(crate) sender: OptionOutputTx,
    pub(crate) region_id: RegionId,
    pub(crate) request: BulkPart,
    pub(crate) region_metadata: Option<RegionMetadataRef>,
    pub(crate) partition_expr_version: Option<u64>,
}

#[derive(Debug)]
pub(crate) struct BulkInsertRequest {
    pub(crate) metadata: Option<RegionMetadataRef>,
    pub(crate) request: RegionBulkInsertsRequest,
    pub(crate) sender: OptionOutputTx,
}

/// Request sent to a worker with timestamp
#[derive(Debug)]
pub(crate) struct WorkerRequestWithTime {
    pub(crate) request: WorkerRequest,
    pub(crate) created_at: Instant,
}

const _: fn(&WorkerRequestWithTime) = |this| {
    fn assert_send<T: Send>(_: &T) {}
    let WorkerRequestWithTime {
        request,
        created_at,
    } = this;
    assert_send(request);
    assert_send(created_at);
};

// SAFETY: The exhaustive destructuring above verifies at compile time that every field of
// `WorkerRequestWithTime` is `Send`. Explicit `Send` prevents rustc from re-traversing
// every `WorkerRequest` variant on each `mpsc::Sender<WorkerRequestWithTime>` auto-trait check.
unsafe impl Send for WorkerRequestWithTime {}

impl WorkerRequestWithTime {
    pub(crate) fn new(request: WorkerRequest) -> Self {
        Self {
            request,
            created_at: Instant::now(),
        }
    }
}

/// The requester owns the guard even while an active compaction is draining.
#[derive(Debug)]
pub(crate) struct PauseCompactionResponse {
    pub(crate) guard: CompactionGuard,
    pub(crate) idle: Option<Receiver<Result<()>>>,
}

impl PauseCompactionResponse {
    pub(crate) async fn wait(self) -> Result<CompactionGuard> {
        if let Some(idle) = self.idle {
            idle.await.context(RecvSnafu)??;
        }
        Ok(self.guard)
    }
}

/// Request sent to a worker
#[derive(Debug)]
pub(crate) enum WorkerRequest {
    /// Write to a region.
    Write(SenderWriteRequest),

    /// Writes of one request to regions of the same worker.
    BatchWrite(Vec<SenderWriteRequest>),

    /// Ddl request to a region.
    Ddl(SenderDdlRequest),

    /// Notifications from internal background jobs.
    Background {
        /// Id of the region to send.
        region_id: RegionId,
        /// Internal notification.
        notify: BackgroundNotify,
    },

    /// The internal commands.
    SetRegionRoleStateGracefully {
        /// Id of the region to send.
        region_id: RegionId,
        /// The [SettableRegionRoleState].
        region_role_state: SettableRegionRoleState,
        /// The sender of [SetReadonlyResponse].
        sender: Sender<SetRegionRoleStateResponse>,
    },

    /// Finalizes a promotion by a Leader lease without changing the role.
    FinalizeLeasePromotion {
        region_id: RegionId,
        sender: Sender<()>,
    },

    /// Stops admitting compactions and reports when the active cycle ends.
    PauseCompaction {
        region_id: RegionId,
        sender: Sender<Result<PauseCompactionResponse>>,
    },

    /// Cancels one live compaction on its owning worker.
    CancelCompaction {
        region_id: RegionId,
        task_id: String,
        sender: OptionOutputTx,
    },

    /// Discards the region's pending WAL tails that node `node_id` wrote.
    DiscardPendingTails {
        region_id: RegionId,
        node_id: u64,
        sender: OptionOutputTx,
    },

    /// Notify a worker to stop.
    Stop,

    /// Use [RegionEdit] to edit a region directly.
    EditRegion(RegionEditRequest),

    /// Keep the manifest of a region up to date.
    SyncRegion(RegionSyncRequest),

    /// Bulk inserts request and region metadata.
    BulkInserts(BulkInsertRequest),

    /// Remap manifests request.
    RemapManifests(RemapManifestsRequest),

    /// Copy region from request.
    CopyRegionFrom(CopyRegionFromRequest),
}

impl WorkerRequest {
    /// Creates a new open region request.
    pub(crate) fn new_open_region_request(
        region_id: RegionId,
        request: RegionOpenRequest,
        entry_receiver: Option<WalEntryReceiver>,
    ) -> (WorkerRequest, Receiver<Result<AffectedRows>>) {
        let (sender, receiver) = oneshot::channel();

        let worker_request = WorkerRequest::Ddl(SenderDdlRequest {
            region_id,
            sender: sender.into(),
            request: DdlRequest::Open((request, entry_receiver)),
        });

        (worker_request, receiver)
    }

    /// Creates a new catchup region request.
    pub(crate) fn new_catchup_region_request(
        region_id: RegionId,
        request: RegionCatchupRequest,
        preparation: CatchupPreparation,
    ) -> (WorkerRequest, Receiver<Result<AffectedRows>>) {
        let (sender, receiver) = oneshot::channel();
        let worker_request = WorkerRequest::Ddl(SenderDdlRequest {
            region_id,
            sender: sender.into(),
            request: DdlRequest::Catchup((request, preparation)),
        });
        (worker_request, receiver)
    }

    /// Converts request from a [RegionRequest].
    pub(crate) fn try_from_region_request(
        region_id: RegionId,
        value: RegionRequest,
        region_metadata: Option<RegionMetadataRef>,
    ) -> Result<(WorkerRequest, Receiver<Result<AffectedRows>>)> {
        let (sender, receiver) = oneshot::channel();
        let worker_request = match value {
            RegionRequest::Put(v) => {
                let mut write_request =
                    WriteRequest::new(region_id, OpType::Put, v.rows, region_metadata.clone())?
                        .with_hint(v.hint)
                        .with_skip_wal(v.skip_wal)
                        .with_partition_expr_version(v.partition_expr_version);
                write_request.check_sparse_keys()?;
                if write_request.primary_key_encoding() == PrimaryKeyEncoding::Dense
                    && let Some(region_metadata) = &region_metadata
                {
                    write_request.maybe_fill_missing_columns(region_metadata)?;
                }
                WorkerRequest::Write(SenderWriteRequest {
                    sender: sender.into(),
                    request: write_request,
                })
            }
            RegionRequest::Delete(v) => {
                let mut write_request =
                    WriteRequest::new(region_id, OpType::Delete, v.rows, region_metadata.clone())?
                        .with_hint(v.hint)
                        .with_partition_expr_version(v.partition_expr_version);
                write_request.check_sparse_keys()?;
                if write_request.primary_key_encoding() == PrimaryKeyEncoding::Dense
                    && let Some(region_metadata) = &region_metadata
                {
                    write_request.maybe_fill_missing_columns(region_metadata)?;
                }
                WorkerRequest::Write(SenderWriteRequest {
                    sender: sender.into(),
                    request: write_request,
                })
            }
            RegionRequest::Create(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::Create(v),
            }),
            RegionRequest::Drop(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::Drop(v),
            }),
            RegionRequest::Open(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::Open((v, None)),
            }),
            RegionRequest::CleanUp(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::OfflineCleanup(v),
            }),
            RegionRequest::Close(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::Close(v),
            }),
            RegionRequest::Alter(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::Alter(v),
            }),
            RegionRequest::Flush(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::Flush(v),
            }),
            RegionRequest::Compact(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::Compact(v),
            }),
            RegionRequest::CancelCompaction(v) => WorkerRequest::CancelCompaction {
                region_id,
                task_id: v.task_id,
                sender: sender.into(),
            },
            RegionRequest::DiscardPendingTails(v) => WorkerRequest::DiscardPendingTails {
                region_id,
                node_id: v.node_id,
                sender: sender.into(),
            },
            RegionRequest::BuildIndex(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::BuildIndex(v),
            }),
            RegionRequest::Truncate(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::Truncate(v),
            }),
            RegionRequest::Catchup(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::Catchup((v, CatchupPreparation::Nothing)),
            }),
            RegionRequest::EnterStaging(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::EnterStaging(v),
            }),
            RegionRequest::BulkInserts(mut region_bulk_inserts_request) => {
                // The worker answers empty batches without writing them.
                if let Some(region_metadata) = &region_metadata
                    && region_bulk_inserts_request.payload.num_rows() > 0
                    && check_bulk_insert_batch(
                        region_metadata,
                        &region_bulk_inserts_request.payload,
                    )?
                {
                    // Lets the worker fill the missing columns.
                    region_bulk_inserts_request.aligned_schema_version = None;
                }
                region_bulk_inserts_request.payload =
                    check_sparse_key_column(region_bulk_inserts_request.payload)?;
                WorkerRequest::BulkInserts(BulkInsertRequest {
                    metadata: region_metadata,
                    sender: sender.into(),
                    request: region_bulk_inserts_request,
                })
            }
            RegionRequest::ApplyStagingManifest(v) => WorkerRequest::Ddl(SenderDdlRequest {
                region_id,
                sender: sender.into(),
                request: DdlRequest::ApplyStagingManifest(v),
            }),
        };

        Ok((worker_request, receiver))
    }

    pub(crate) fn new_set_readonly_gracefully(
        region_id: RegionId,
        region_role_state: SettableRegionRoleState,
    ) -> (WorkerRequest, Receiver<SetRegionRoleStateResponse>) {
        let (sender, receiver) = oneshot::channel();

        (
            WorkerRequest::SetRegionRoleStateGracefully {
                region_id,
                region_role_state,
                sender,
            },
            receiver,
        )
    }

    pub(crate) fn new_sync_region_request(
        region_id: RegionId,
        manifest_version: ManifestVersion,
    ) -> (WorkerRequest, Receiver<Result<(ManifestVersion, bool)>>) {
        let (sender, receiver) = oneshot::channel();
        (
            WorkerRequest::SyncRegion(RegionSyncRequest {
                region_id,
                manifest_version,
                sender,
            }),
            receiver,
        )
    }

    /// Converts [RemapManifestsRequest] from a [RemapManifestsRequest](store_api::region_engine::RemapManifestsRequest).
    ///
    /// # Errors
    ///
    /// Returns an error if the partition expression is invalid or missing.
    /// Returns an error if the new partition expressions are not found for some regions.
    #[allow(clippy::type_complexity)]
    pub(crate) fn try_from_remap_manifests_request(
        store_api::region_engine::RemapManifestsRequest {
            region_id,
            input_regions,
            region_mapping,
            new_partition_exprs,
            validate_only,
            use_remap_staging_blob,
            split_phase,
        }: store_api::region_engine::RemapManifestsRequest,
    ) -> Result<(WorkerRequest, Receiver<Result<HashMap<RegionId, String>>>)> {
        let (sender, receiver) = oneshot::channel();
        let new_partition_exprs = new_partition_exprs
            .into_iter()
            .map(|(k, v)| {
                Ok((
                    k,
                    PartitionExpr::from_json_str(&v)
                        .context(InvalidPartitionExprSnafu { expr: v })?
                        .context(MissingPartitionExprSnafu { region_id: k })?,
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;

        let request = RemapManifestsRequest {
            region_id,
            input_regions,
            region_mapping,
            new_partition_exprs,
            validate_only,
            use_remap_staging_blob,
            split_phase,
            sender,
        };

        Ok((WorkerRequest::RemapManifests(request), receiver))
    }

    /// Converts [CopyRegionFromRequest] from a [MitoCopyRegionFromRequest](store_api::region_engine::MitoCopyRegionFromRequest).
    pub(crate) fn try_from_copy_region_from_request(
        region_id: RegionId,
        store_api::region_engine::MitoCopyRegionFromRequest {
            source_region_id,
            parallelism,
        }: store_api::region_engine::MitoCopyRegionFromRequest,
    ) -> Result<(WorkerRequest, Receiver<Result<MitoCopyRegionFromResponse>>)> {
        let (sender, receiver) = oneshot::channel();
        let request = CopyRegionFromRequest {
            region_id,
            source_region_id,
            parallelism,
            sender,
        };
        Ok((WorkerRequest::CopyRegionFrom(request), receiver))
    }
}

/// DDL request to a region.
#[derive(Debug)]
pub(crate) enum DdlRequest {
    Create(RegionCreateRequest),
    Drop(RegionDropRequest),
    Open((RegionOpenRequest, Option<WalEntryReceiver>)),
    OfflineCleanup(RegionCleanUpRequest),
    Close(RegionCloseRequest),
    Alter(RegionAlterRequest),
    Flush(RegionFlushRequest),
    Compact(RegionCompactRequest),
    BuildIndex(RegionBuildIndexRequest),
    Truncate(RegionTruncateRequest),
    Catchup((RegionCatchupRequest, CatchupPreparation)),
    EnterStaging(EnterStagingRequest),
    ApplyStagingManifest(ApplyStagingManifestRequest),
}

/// Sender and Ddl request.
#[derive(Debug)]
pub(crate) struct SenderDdlRequest {
    /// Region id of the request.
    pub(crate) region_id: RegionId,
    /// Result sender.
    pub(crate) sender: OptionOutputTx,
    /// Ddl request.
    pub(crate) request: DdlRequest,
}

/// What a task must do with its waiter if it fails or the region closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DdlWaitKind {
    Alter,
    Close,
    Truncate,
    EnterStaging,
}

/// A task can fail the caller or return its reply handle to the worker. The
/// operation itself never leaves the worker queue. Compaction may wrap the
/// handle to keep its scheduling fence until the final DDL result.
#[derive(Debug)]
pub(crate) struct DdlWaiter {
    pub(crate) region_id: RegionId,
    kind: DdlWaitKind,
    pub(crate) sender: OptionOutputTx,
    ready: Sender<OptionOutputTx>,
}

impl DdlWaiter {
    /// Leaves the request in the worker and gives its reply handle to the task.
    pub(crate) fn split(ddl: SenderDdlRequest) -> (Self, DdlRequest, Receiver<OptionOutputTx>) {
        let SenderDdlRequest {
            region_id,
            request,
            sender,
        } = ddl;
        let kind = match request {
            DdlRequest::Truncate(_) => DdlWaitKind::Truncate,
            DdlRequest::EnterStaging(_) => DdlWaitKind::EnterStaging,
            DdlRequest::Close(_) => DdlWaitKind::Close,
            DdlRequest::Alter(_) => DdlWaitKind::Alter,
            _ => unreachable!("only DDLs with prerequisites can register waiters"),
        };
        let (ready, rx) = oneshot::channel();
        (
            Self {
                region_id,
                kind,
                sender,
                ready,
            },
            request,
            rx,
        )
    }

    #[cfg(test)]
    pub(crate) fn kind(&self) -> DdlWaitKind {
        self.kind
    }

    pub(crate) fn cancels_flush(&self) -> bool {
        self.kind == DdlWaitKind::Truncate
    }

    /// Truncate does not need a successful flush. A Drop cancellation must
    /// also preserve earlier waiters until the drop marker commits.
    pub(crate) fn resume_after_flush_failure(&self, cancelled_by_drop: bool) -> bool {
        self.kind == DdlWaitKind::Truncate || cancelled_by_drop
    }

    pub(crate) fn succeeds_on_close(&self) -> bool {
        self.kind == DdlWaitKind::Close
    }

    pub(crate) fn cancels_uncommitted_units(&self) -> bool {
        self.kind == DdlWaitKind::EnterStaging
    }

    /// Returns the reply handle unless the region has already been retired.
    pub(crate) fn resume(self) {
        if let Err(sender) = self.ready.send(self.sender) {
            sender.send(
                crate::error::RegionNotFoundSnafu {
                    region_id: self.region_id,
                }
                .fail(),
            );
        }
    }
}

/// Notification from a background job.
#[derive(Debug)]
pub(crate) enum BackgroundNotify {
    /// Registers a loaded region and its scheduling state before acknowledging open.
    RegionOpened {
        region: MitoRegionRef,
        registered: Sender<()>,
    },
    /// Local unit publication and resource completion events.
    CompactionUnit(CompactionUnitNotification),
    /// A DDL released by compaction has actually completed, including failure.
    CompactionDdlComplete {
        generation: u64,
        request_index: usize,
    },
    /// Compaction planning has finished.
    CompactionPickFinished(CompactionPickFinished),
    /// Flush has finished.
    FlushFinished(FlushFinished),
    /// Flush has failed.
    FlushFailed(FlushFailed),
    /// Index build has finished.
    IndexBuildFinished(IndexBuildFinished),
    /// Index build has been stopped (aborted or succeeded).
    IndexBuildStopped(IndexBuildStopped),
    /// An index build must be retried against the latest schema generation.
    IndexBuildRetry(BuildIndexRequest),
    /// Compaction has finished.
    CompactionFinished(CompactionFinished),
    /// Compaction has failed.
    CompactionFailed(CompactionFailed),
    /// Truncate result.
    Truncate(TruncateResult),
    /// Discard unflushed data result.
    DiscardUnflushed(DiscardUnflushedResult),
    /// Region change result.
    RegionChange(RegionChangeResult),
    /// Region edit result.
    RegionEdit(RegionEditResult),
    /// Enter staging result.
    EnterStaging(EnterStagingResult),
    /// A child step of the active ApplyStagingManifest, not a new import.
    StagingEditReady(MitoRegionRef, RegionEditRequest),
    /// Releases the parent position even when fetching or committing failed.
    ApplyStagingFinished(MitoRegionRef),
    /// The region left [LeaderState::ENDING_STAGING](crate::region::LeaderState::ENDING_STAGING),
    /// so writes stalled meanwhile can be handled. The sender is notified once they are.
    StagingEnded(crate::region::RegionContextRef, oneshot::Sender<()>),
    /// Copy region result.
    CopyRegionFromFinished(CopyRegionFromFinished),
    /// A commit outside the worker fenced the region until it is reloaded.
    RegionFenced,
    /// The reload of a fenced region has finished.
    RegionReloaded {
        /// The instance the reload replaces.
        old: MitoRegionRef,
        /// The reloaded instance.
        result: Result<MitoRegionRef>,
    },
    /// The catchup again of a region that awaited its Leader lease has finished.
    CaughtUpAgain(CaughtUpAgain),
    /// A catchup committed the handover of a region, whose edit the worker applies.
    HandedOver(HandedOver),
    /// The region became writable and may have pending tails to replay, or work due once it is a
    /// writable leader with its Leader lease.
    RegionBecameWritable,
    /// A lease ended the region's wait for its Leader lease, so the work the wait deferred may
    /// start.
    LeaderLeaseWaitEnded,
    /// A save of the region's backfilled metadata found it not a writable leader with its
    /// Leader lease, so it saved nothing.
    BackfillDeferred {
        /// The instance the save ran on.
        region: MitoRegionRef,
    },
    /// A role change left the region unable to replay its tails (see
    /// [MitoRegion::can_replay_tails](crate::region::MitoRegion::can_replay_tails)); a running
    /// replay is cancelled.
    RegionCannotReplay {
        /// The instance the role change applied to.
        region: MitoRegionRef,
    },
    /// A tail replay published its result in the manifest.
    TailReplayCommitted {
        /// The instance the replay ran for.
        region: MitoRegionRef,
        /// The published edit.
        edit: RegionEdit,
        /// The tails the replay read, which the manifest recorded when the edit was published.
        tails: Vec<PendingTail>,
    },
    /// A tail replay ended.
    TailReplayEnded,
    /// An edit that discards pending tails was published in the manifest.
    PendingTailsDiscarded {
        /// The instance the tails were discarded from.
        region: MitoRegionRef,
        /// The published edit.
        edit: RegionEdit,
        /// The tails the manifest recorded when the edit was published.
        tails: Vec<PendingTail>,
        /// The number of tails the edit removed.
        discarded: usize,
        /// Receives `discarded`.
        sender: OptionOutputTx,
    },
}

impl BackgroundNotify {
    /// Whether the worker dispatches pending requests after handling this notification.
    ///
    /// This match is exhaustive so each notification declares its scheduling effect.
    pub(crate) fn should_dispatch_pending(&self) -> bool {
        match self {
            Self::CompactionUnit(_)
            | Self::CompactionDdlComplete { .. }
            | Self::CompactionPickFinished(_)
            | Self::FlushFinished(_)
            | Self::FlushFailed(_)
            | Self::CompactionFinished(_)
            | Self::CompactionFailed(_)
            | Self::Truncate(_)
            | Self::DiscardUnflushed(_)
            | Self::RegionChange(_)
            | Self::ApplyStagingFinished(_)
            | Self::StagingEnded(..)
            | Self::EnterStaging(_) => true,
            // Edit completion dispatches before scheduling compaction, after stalled writes.
            // A completion from an old instance must not dispatch the new instance's queue.
            Self::RegionEdit(_) | Self::StagingEditReady(..) => false,
            Self::RegionOpened { .. }
            | Self::IndexBuildFinished(_)
            | Self::IndexBuildStopped(_)
            | Self::IndexBuildRetry(_)
            | Self::CopyRegionFromFinished(_)
            | Self::RegionFenced
            | Self::RegionReloaded { .. }
            | Self::CaughtUpAgain(_)
            | Self::HandedOver(_)
            | Self::RegionBecameWritable
            | Self::LeaderLeaseWaitEnded
            | Self::BackfillDeferred { .. }
            | Self::RegionCannotReplay { .. }
            | Self::TailReplayCommitted { .. }
            | Self::TailReplayEnded
            | Self::PendingTailsDiscarded { .. } => false,
        }
    }
}

/// Notifies a flush job is finished.
#[derive(Debug)]
pub(crate) struct FlushFinished {
    pub(crate) origin: crate::region::RegionContextRef,
    /// Region id.
    pub(crate) region_id: RegionId,
    /// Reason to flush.
    pub(crate) flush_reason: FlushReason,
    /// Entry id of flushed data.
    pub(crate) flushed_entry_id: EntryId,
    /// Flush result senders.
    pub(crate) senders: Vec<OutputTx>,
    /// Flush timer.
    pub(crate) _timer: HistogramTimer,
    /// Region edit to apply.
    pub(crate) edit: RegionEdit,
    /// Rows the published series indexes claim, applied after the edit is visible.
    pub(crate) deltas: Vec<Arc<crate::series_index::cache::WrittenSeriesDelta>>,
    /// Memtables to remove.
    pub(crate) memtables_to_remove: SmallVec<[MemtableId; 2]>,
}

impl FlushFinished {
    /// Marks the flush job as successful and observes the timer.
    pub(crate) fn on_success(self) {
        for sender in self.senders {
            sender.send(Ok(0));
        }
    }

    /// Marks the flush job as failed with an error that other waiters share.
    pub(crate) fn on_shared_failure(&mut self, err: Arc<Error>) {
        for sender in self.senders.drain(..) {
            sender.send(Err(err.clone()).context(FlushRegionSnafu {
                region_id: self.region_id,
            }));
        }
    }
}

impl OnFailure for FlushFinished {
    fn on_failure(&mut self, err: Error) {
        self.on_shared_failure(Arc::new(err));
    }
}

/// Notifies a flush job is failed.
#[derive(Debug)]
pub(crate) struct FlushFailed {
    pub(crate) origin: crate::region::RegionContextRef,
    /// The error source of the failure.
    pub(crate) err: Arc<Error>,
    /// Flush result senders.
    pub(crate) senders: Vec<OutputTx>,
}

impl FlushFailed {
    /// Returns whether the flush was cancelled cooperatively.
    pub(crate) fn is_cancelled(&self) -> bool {
        matches!(self.err.as_ref(), Error::FlushCancelled { .. })
    }
}

#[derive(Debug)]
pub(crate) struct IndexBuildFinished {
    pub(crate) manifest_version: ManifestVersion,
    pub(crate) file_meta: FileMeta,
    /// Waiters of the build, notified after the worker applies the edit.
    pub(crate) result_senders: Vec<ResultMpscSender>,
}

/// Notifies an index build job has been stopped.
#[derive(Debug)]
pub(crate) struct IndexBuildStopped {
    pub(crate) file_id: FileId,
}

/// A batch unit event carries only identity, never an input reservation lease.
#[derive(Debug)]
pub(crate) enum CompactionUnitNotification {
    /// A persisted edit or error awaits worker apply or failure acknowledgement.
    Finished {
        plan_id: u64,
        remote: bool,
        result: std::result::Result<RegionEdit, Arc<Error>>,
        applied: tokio::sync::oneshot::Sender<()>,
    },
    /// The task has exited and released its owned resources.
    Released {
        /// Identifies the exited attempt, not the whole compaction request.
        plan_id: u64,
    },
}

/// Whole-plan remote completion from the remote job notifier. Local tasks use unit notifications.
#[derive(Debug)]
pub(crate) struct CompactionFinished {
    /// Region id.
    pub(crate) region_id: RegionId,
    /// Identity and reservation lease of the accepted execution.
    pub(crate) execution: CompactionExecution,
    /// Compaction result senders.
    pub(crate) senders: Vec<OutputTx>,
    /// Start time of compaction task.
    pub(crate) start_time: Instant,
    /// Region edit to apply.
    pub(crate) edit: RegionEdit,
}

impl CompactionFinished {
    pub fn on_success(self) {
        // only update compaction time on success
        COMPACTION_ELAPSED_TOTAL
            .with_label_values(&["remote"])
            .observe(self.start_time.elapsed().as_secs_f64());

        for sender in self.senders {
            sender.send(Ok(0));
        }
        info!("Successfully compacted region: {}", self.region_id);
    }
}

impl OnFailure for CompactionFinished {
    /// Compaction succeeded but failed to update manifest or region's already been dropped.
    fn on_failure(&mut self, err: Error) {
        let err = Arc::new(err);
        for sender in self.senders.drain(..) {
            sender.send(Err(err.clone()).context(CompactRegionSnafu {
                region_id: self.region_id,
            }));
        }
    }
}

/// A failing compaction result.
#[derive(Debug)]
pub(crate) struct CompactionFailed {
    pub(crate) region_id: RegionId,
    /// Identity and reservation lease of the accepted execution.
    pub(crate) execution: CompactionExecution,
    /// The error source of the failure.
    pub(crate) err: Arc<Error>,
}

/// Notifies the truncate result of a region.
#[derive(Debug)]
pub(crate) struct TruncateResult {
    pub(crate) origin: crate::region::RegionContextRef,
    /// Region id.
    pub(crate) region_id: RegionId,
    /// Result sender.
    pub(crate) sender: OptionOutputTx,
    /// Series indexes retired by a successful partial truncate.
    pub(crate) result: Result<Vec<crate::sst::file::RegionFileId>>,
    pub(crate) kind: TruncateKind,
}

/// Notifies the result of discarding unflushed data from a region.
#[derive(Debug)]
pub(crate) struct DiscardUnflushedResult {
    pub(crate) origin: crate::region::RegionContextRef,
    /// Region id.
    pub(crate) region_id: RegionId,
    /// Result sender.
    pub(crate) sender: OptionOutputTx,
    /// Manifest update result.
    pub(crate) result: Result<()>,
    /// Last WAL entry covered by the discard operation.
    pub(crate) discarded_entry_id: EntryId,
    /// Last sequence covered by the discard operation.
    pub(crate) discarded_sequence: SequenceNumber,
    /// Estimated number of discarded rows.
    pub(crate) discarded_rows: u64,
    /// Estimated number of discarded bytes.
    pub(crate) discarded_bytes: u64,
}

/// Notifies the region the result of writing region change action.
#[derive(Debug)]
pub(crate) struct RegionChangeResult {
    pub(crate) origin: crate::region::RegionContextRef,
    /// Region id.
    pub(crate) region_id: RegionId,
    /// The new region metadata to apply.
    pub(crate) new_meta: RegionMetadataRef,
    /// Result sender.
    pub(crate) sender: OptionOutputTx,
    /// Result from the manifest manager.
    pub(crate) result: Result<()>,
    /// Used for index build in schema change.
    pub(crate) need_index: bool,
    /// New options for the region.
    pub(crate) new_options: Option<RegionOptions>,
}

/// Notifies the region the result of entering staging.
#[derive(Debug)]
pub(crate) struct EnterStagingResult {
    pub(crate) origin: crate::region::RegionContextRef,
    /// Region id.
    pub(crate) region_id: RegionId,
    /// The new staging partition directive to apply.
    pub(crate) partition_directive: StagingPartitionDirective,
    /// Result sender.
    pub(crate) sender: OptionOutputTx,
    /// Result from the manifest manager.
    pub(crate) result: Result<()>,
}

#[derive(Debug)]
pub(crate) struct CopyRegionFromFinished {
    /// Region id.
    pub(crate) region_id: RegionId,
    /// Region edit to apply.
    pub(crate) edit: RegionEdit,
    /// Result sender.
    pub(crate) sender: Sender<Result<MitoCopyRegionFromResponse>>,
}

#[derive(Debug, Default)]
pub(crate) struct Waiters(SmallVec<[Sender<Result<()>>; 1]>);

impl Waiters {
    pub(crate) fn one(waiter: Sender<Result<()>>) -> Self {
        let mut waiters = SmallVec::new();
        waiters.push(waiter);
        Self(waiters)
    }

    pub(crate) fn reply_with<F: Fn() -> Result<()>>(self, f: F) {
        for tx in self.0 {
            let _ = tx.send(f());
        }
    }

    pub(crate) fn merge(&mut self, other: Self) {
        self.0.extend(other.0);
    }
}

/// Transient execution semantics; this is never serialized into the manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RegionEditKind {
    Ingest { partition_expr_version: u64 },
    Import { external: bool },
}

/// Request to edit a region directly.
#[derive(Debug)]
pub(crate) struct RegionEditRequest {
    pub(crate) stage_started: Instant,
    pub(crate) region_id: RegionId,
    pub(crate) kind: RegionEditKind,
    pub(crate) edit: RegionEdit,
    /// Whether to preload SST files into the write cache.
    pub(crate) preload_sst_cache: bool,
    /// The waiters that are waiting for this region edit's result.
    pub(crate) waiters: Waiters,
    /// The partition expression of the staging this edit belongs to, if any.
    /// The edit must not run unless the region is staging for that expression.
    pub(crate) staging_partition_expr: Option<String>,
}

impl RegionEditRequest {
    pub(crate) fn new(
        region_id: RegionId,
        edit: RegionEdit,
        preload_sst_cache: bool,
        waiter: Sender<Result<()>>,
    ) -> Self {
        Self {
            region_id,
            edit,
            preload_sst_cache,
            stage_started: Instant::now(),
            kind: RegionEditKind::Import { external: true },
            waiters: Waiters::one(waiter),
            staging_partition_expr: None,
        }
    }

    /// Binds the edit to the staging for `partition_expr`.
    pub(crate) fn for_staging(mut self, partition_expr: String) -> Self {
        self.kind = RegionEditKind::Import { external: false };
        self.staging_partition_expr = Some(partition_expr);
        self
    }
}

/// Whether the worker needs to install the edit in the in-memory version.
#[derive(Debug)]
pub(crate) enum RegionEditOutcome {
    Written,
}

/// Notifies the region of the result of editing its manifest.
#[derive(Debug)]
pub(crate) struct RegionEditResult {
    /// End of the direct edit task, before notifying the worker.
    pub(crate) published_at: Option<Instant>,
    /// Region id.
    pub(crate) region_id: RegionId,
    /// Prevents a delayed completion from mutating a reopened region with the same id.
    pub(crate) origin: MitoRegionRef,
    /// Result waiters.
    pub(crate) waiters: Waiters,
    /// Region edit to apply.
    pub(crate) edit: RegionEdit,
    /// Result from the manifest manager.
    pub(crate) result: std::result::Result<RegionEditOutcome, Arc<Error>>,
    /// Whether to preload files added by the edit into the write cache after applying it.
    pub(crate) preload_sst_cache: bool,
    /// State acquired by the worker. Series-index publication runs without
    /// acquiring an edit and must not finish another operation or drain its writes.
    pub(crate) editing: Option<LeaderState>,
}

#[derive(Debug)]
pub(crate) struct BuildIndexRequest {
    pub(crate) region_id: RegionId,
    pub(crate) build_type: IndexBuildType,
    /// files need to build index, empty means all.
    pub(crate) file_metas: Vec<FileMetaRef>,
    /// Waiters carried over from a previous build of the same files.
    pub(crate) result_senders: Vec<ResultMpscSender>,
}

/// The result of a catchup again, see `RegionWorkerLoop::catch_up_again`.
#[derive(Debug)]
pub(crate) struct CaughtUpAgain {
    /// The instance registered when the catchup began, which the catchup demoted unless it was
    /// in a transient leader state.
    pub(crate) old: MitoRegionRef,
    /// The manifest version of the old instance when the catchup began.
    pub(crate) manifest_version: ManifestVersion,
    /// The last sequence of the old instance when the catchup began, which every write moves.
    pub(crate) last_sequence: SequenceNumber,
    /// The replacement, caught up, or why the catchup failed.
    pub(crate) result: Result<MitoRegionRef>,
    /// Whether the catchup promotes the region.
    pub(crate) set_writable: bool,
    /// The candidate lease id of the catchup, which the promotion records.
    pub(crate) candidate_lease_id: Option<u64>,
    /// What the engine prepared for a takeover, which commits only after its version and while
    /// the latest lease is its candidate's.
    pub(crate) takeover: Option<TakeoverPrepared>,
    /// Receives the result of the catchup.
    pub(crate) sender: OptionOutputTx,
}

/// The handover a catchup committed for a region, see
/// [hand_over](crate::region::catchup::hand_over).
#[derive(Debug)]
pub(crate) struct HandedOver {
    /// The instance the catchup handed over.
    pub(crate) region: MitoRegionRef,
    /// The committed handover edit.
    pub(crate) edit: RegionEdit,
    /// The candidate lease id of the catchup, which the promotion records.
    pub(crate) candidate_lease_id: Option<u64>,
    /// Receives the result of the catchup.
    pub(crate) sender: OptionOutputTx,
}

#[derive(Debug)]
pub(crate) struct RegionSyncRequest {
    pub(crate) region_id: RegionId,
    pub(crate) manifest_version: ManifestVersion,
    /// Returns the latest manifest version and a boolean indicating whether new maniefst is installed.
    pub(crate) sender: Sender<Result<(ManifestVersion, bool)>>,
}

#[derive(Debug)]
pub(crate) struct RemapManifestsRequest {
    /// The [`RegionId`] of a staging region used to obtain table directory and storage configuration for the remap operation.
    pub(crate) region_id: RegionId,
    /// Regions to remap manifests from.
    pub(crate) input_regions: Vec<RegionId>,
    /// For each old region, which new regions should receive its files
    pub(crate) region_mapping: HashMap<RegionId, Vec<RegionId>>,
    /// New partition expressions for the new regions.
    pub(crate) new_partition_exprs: HashMap<RegionId, PartitionExpr>,
    /// Only verify the ownership rule of [`Self::region_id`] instead of remapping.
    pub(crate) validate_only: bool,
    pub(crate) use_remap_staging_blob: bool,
    /// Exports the region to new regions only, one phase at a time.
    pub(crate) split_phase: Option<store_api::region_engine::SplitPhase>,
    /// Sender for the result of the remap operation.
    ///
    /// The result is a map from region IDs to their corresponding staging manifest paths.
    pub(crate) sender: Sender<Result<HashMap<RegionId, String>>>,
}

#[derive(Debug)]
pub(crate) struct CopyRegionFromRequest {
    /// The [`RegionId`] of the target region.
    pub(crate) region_id: RegionId,
    /// The [`RegionId`] of the source region.
    pub(crate) source_region_id: RegionId,
    /// The parallelism of the copy operation.
    pub(crate) parallelism: usize,
    /// Result sender.
    pub(crate) sender: Sender<Result<MitoCopyRegionFromResponse>>,
}

#[cfg(test)]
mod tests {
    use api::v1::value::ValueData;
    use api::v1::{Row, SemanticType};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnDefaultConstraint;
    use mito_codec::test_util::i64_value;
    use store_api::metadata::RegionMetadataBuilder;
    use tokio::sync::oneshot;

    use super::*;
    use crate::error::Error;
    use crate::test_util::ts_ms_value;

    #[test]
    fn test_output_tx_is_closed() {
        assert!(!OptionOutputTx::none().is_closed());
        let (sender, receiver) = oneshot::channel();
        let sender = OptionOutputTx::from(sender);
        assert!(!sender.is_closed());
        drop(receiver);
        assert!(sender.is_closed());
    }

    #[test]
    fn test_sparse_write_requires_encoded_keys() {
        let metadata = crate::test_util::sst_util::sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        );
        for op in [OpType::Put, OpType::Delete] {
            for cached in [false, true] {
                let mut request = WriteRequest::new(
                    metadata.region_id,
                    op,
                    Rows::default(),
                    cached.then(|| Arc::new(metadata.clone())),
                )
                .unwrap();
                assert!(matches!(
                    request.check_primary_key_encoding(&metadata),
                    Err(Error::InvalidRequest { .. })
                ));
                request.hint = Some(WriteHint {
                    primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse.into(),
                });
                request.check_primary_key_encoding(&metadata).unwrap();
                request.check_sparse_time_index(&metadata).unwrap();
            }
        }
        let dense = crate::test_util::sst_util::sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Dense,
        );
        let mut request =
            WriteRequest::new(dense.region_id, OpType::Put, Rows::default(), None).unwrap();
        request.check_primary_key_encoding(&dense).unwrap();
        request.hint = Some(WriteHint {
            primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse.into(),
        });
        assert!(matches!(
            request.check_primary_key_encoding(&dense),
            Err(Error::InvalidRequest { .. })
        ));
        let empty = RecordBatch::new_empty(Arc::new(datatypes::arrow::datatypes::Schema::empty()));
        assert!(matches!(
            check_bulk_insert_batch(&metadata, &empty),
            Err(Error::InvalidRequest { .. })
        ));
    }

    /// Every key a row references is checked; unreferenced dictionary values are not.
    #[test]
    fn test_check_sparse_keys() {
        use common_error::ext::ErrorExt;
        use common_error::status_code::StatusCode;
        use datatypes::arrow::array::{BinaryArray, DictionaryArray, StringArray, UInt32Array};

        let mut key = Vec::new();
        mito_codec::row_converter::SparsePrimaryKeyCodec::schemaless()
            .encode_internal(123, 1, &mut key)
            .unwrap();
        let values = Arc::new(BinaryArray::from(vec![
            Some(key.as_slice()),
            Some(b"truncated".as_slice()),
            None,
        ]));
        let dictionary = |indices: Vec<Option<u32>>| {
            DictionaryArray::try_new(UInt32Array::from(indices), values.clone()).unwrap()
        };
        let check_keys = |keys: ArrayRef| {
            let field = datatypes::arrow::datatypes::Field::new(
                PRIMARY_KEY_COLUMN_NAME,
                keys.data_type().clone(),
                true,
            );
            let batch = RecordBatch::try_new(
                Arc::new(datatypes::arrow::datatypes::Schema::new(vec![field])),
                vec![keys],
            )
            .unwrap();
            check_sparse_key_column(batch)
        };
        let sliced = dictionary(vec![Some(1), Some(0), Some(0), Some(2)]).slice(1, 2);
        for key_type in [
            ArrowDataType::Int8,
            ArrowDataType::UInt32,
            ArrowDataType::Int64,
        ] {
            let keys = datatypes::arrow::compute::cast(
                &sliced,
                &ArrowDataType::Dictionary(Box::new(key_type), Box::new(ArrowDataType::Binary)),
            )
            .unwrap();
            let checked = check_keys(keys).unwrap();
            assert_eq!(
                &primary_key_dictionary_type(),
                checked.column(0).data_type()
            );
        }
        check_keys(Arc::new(BinaryArray::from_iter_values([&key, &key]))).unwrap();

        let rejected: [ArrayRef; 6] = [
            Arc::new(dictionary(vec![Some(0), Some(1)])),
            Arc::new(dictionary(vec![Some(0), Some(2)])),
            Arc::new(dictionary(vec![Some(0), None])),
            Arc::new(BinaryArray::from(vec![None::<&[u8]>; 2])),
            Arc::new(BinaryArray::from_iter_values([
                key.as_slice(),
                b"truncated",
            ])),
            Arc::new(StringArray::from(vec!["invalid"; 2])),
        ];
        for keys in rejected {
            let err = check_keys(keys).unwrap_err();
            assert_eq!(StatusCode::InvalidArguments, err.status_code(), "{err:?}");
        }

        let rows = |keys: Vec<Option<ValueData>>| Rows {
            schema: vec![ColumnSchema {
                column_name: PRIMARY_KEY_COLUMN_NAME.to_string(),
                datatype: ColumnDataType::Binary as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            }],
            rows: keys
                .into_iter()
                .map(|value_data| Row {
                    values: vec![Value { value_data }],
                })
                .collect(),
        };
        let binary = |key: &[u8]| Some(ValueData::BinaryValue(key.to_vec()));
        check_sparse_rows(&rows(vec![binary(&key), binary(&key)])).unwrap();
        for keys in [
            vec![binary(&key), binary(b"truncated")],
            vec![binary(&key), None],
            vec![Some(ValueData::StringValue("invalid".to_string()))],
        ] {
            let err = check_sparse_rows(&rows(keys)).unwrap_err();
            assert_eq!(StatusCode::InvalidArguments, err.status_code(), "{err:?}");
        }

        // The key is read from the first column whatever its name. A new write must name it
        // `__primary_key`; a replayed one is checked as it is.
        let mut renamed = rows(vec![binary(&key)]);
        renamed.schema[0].column_name = "key".to_string();
        check_sparse_rows(&renamed).unwrap();
        let mut request =
            WriteRequest::new(RegionId::new(1, 1), OpType::Put, renamed.clone(), None)
                .unwrap()
                .with_hint(Some(WriteHint {
                    primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse.into(),
                }));
        let err = request.check_sparse_keys().unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code(), "{err:?}");
        request.rows.rows.clear();
        request.check_sparse_keys().unwrap();
        renamed.rows[0].values[0] = Value {
            value_data: binary(b"truncated"),
        };
        check_sparse_rows(&renamed).unwrap_err();
    }

    #[test]
    fn test_check_sparse_rows_keys_sharing_series_ids() {
        use common_error::ext::ErrorExt;
        use common_error::status_code::StatusCode;

        let codec = mito_codec::row_converter::SparsePrimaryKeyCodec::schemaless();
        let mut bare_key = Vec::new();
        codec.encode_internal(123, 1, &mut bare_key).unwrap();
        let mut tagged_key = Vec::new();
        codec
            .encode_raw(123, 1, [(5, b"host".as_slice())], &mut tagged_key)
            .unwrap();
        let mut trailing_garbage = bare_key.clone();
        trailing_garbage.push(0xff);
        let too_short = &bare_key[..bare_key.len() - 1];

        let rows = |keys: &[&[u8]]| Rows {
            schema: vec![ColumnSchema {
                column_name: PRIMARY_KEY_COLUMN_NAME.to_string(),
                datatype: ColumnDataType::Binary as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            }],
            rows: keys
                .iter()
                .map(|key| Row {
                    values: vec![Value {
                        value_data: Some(ValueData::BinaryValue(key.to_vec())),
                    }],
                })
                .collect(),
        };
        // Different valid keys with the same table id and TSID are each accepted.
        check_sparse_rows(&rows(&[&bare_key, &tagged_key, &bare_key, &tagged_key])).unwrap();
        // A key with the ids of a validated key is still validated.
        for keys in [
            [bare_key.as_slice(), trailing_garbage.as_slice()],
            [tagged_key.as_slice(), trailing_garbage.as_slice()],
            [bare_key.as_slice(), too_short],
            [too_short, too_short],
        ] {
            let err = check_sparse_rows(&rows(&keys)).unwrap_err();
            assert_eq!(StatusCode::InvalidArguments, err.status_code(), "{err:?}");
        }
    }

    #[tokio::test]
    async fn test_cancel_compaction_is_worker_control_request() {
        let region_id = RegionId::new(7, 3);
        let (request, receiver) = WorkerRequest::try_from_region_request(
            region_id,
            RegionRequest::CancelCompaction(
                store_api::region_request::RegionCancelCompactionRequest {
                    task_id: "task-1".to_string(),
                },
            ),
            None,
        )
        .unwrap();
        let WorkerRequest::CancelCompaction {
            region_id: actual_region_id,
            task_id,
            sender,
        } = request
        else {
            panic!("cancellation must bypass the DDL queue");
        };
        assert_eq!(actual_region_id, region_id);
        assert_eq!(task_id, "task-1");
        sender.send(Ok(1));
        assert_eq!(receiver.await.unwrap().unwrap(), 1);
    }

    #[tokio::test]
    async fn test_discard_pending_tails_is_worker_control_request() {
        let region_id = RegionId::new(7, 3);
        let (request, receiver) = WorkerRequest::try_from_region_request(
            region_id,
            RegionRequest::DiscardPendingTails(
                store_api::region_request::RegionDiscardPendingTailsRequest { node_id: 5 },
            ),
            None,
        )
        .unwrap();
        let WorkerRequest::DiscardPendingTails {
            region_id: actual_region_id,
            node_id,
            sender,
        } = request
        else {
            panic!("a pending tails discard must bypass the DDL queue");
        };
        assert_eq!(actual_region_id, region_id);
        assert_eq!(node_id, 5);
        sender.send(Ok(2));
        assert_eq!(receiver.await.unwrap().unwrap(), 2);
    }

    fn new_column_schema(
        name: &str,
        data_type: ColumnDataType,
        semantic_type: SemanticType,
    ) -> ColumnSchema {
        ColumnSchema {
            column_name: name.to_string(),
            datatype: data_type as i32,
            semantic_type: semantic_type as i32,
            ..Default::default()
        }
    }

    fn check_invalid_request(err: &Error, expect: &str) {
        if let Error::InvalidRequest {
            region_id: _,
            reason,
            location: _,
        } = err
        {
            assert_eq!(reason, expect);
        } else {
            panic!("Unexpected error {err}")
        }
    }

    fn waiter() -> (Sender<Result<()>>, Receiver<Result<()>>) {
        oneshot::channel()
    }

    fn assert_waiter_ok(rx: &mut Receiver<Result<()>>) {
        rx.try_recv().unwrap().unwrap();
    }

    #[test]
    fn test_waiters_reply_with_single_waiter() {
        let (tx, mut rx) = waiter();
        Waiters::one(tx).reply_with(|| Ok(()));
        assert_waiter_ok(&mut rx);
    }

    #[test]
    fn test_waiters_reply_with_many_waiters() {
        let (tx1, mut rx1) = waiter();
        let (tx2, mut rx2) = waiter();
        let (tx3, mut rx3) = waiter();

        let waiters = Waiters(vec![tx1, tx2, tx3].into());
        waiters.reply_with(|| Ok(()));

        assert_waiter_ok(&mut rx1);
        assert_waiter_ok(&mut rx2);
        assert_waiter_ok(&mut rx3);
    }

    #[test]
    fn test_waiters_merge() {
        let (tx1, mut rx1) = waiter();
        let (tx2, mut rx2) = waiter();
        let (tx3, mut rx3) = waiter();
        let (tx4, mut rx4) = waiter();

        let mut waiters = Waiters::one(tx1);
        waiters.merge(Waiters::one(tx2));
        waiters.merge(Waiters(vec![tx3, tx4].into()));
        assert_eq!(4, waiters.0.len());

        waiters.reply_with(|| Ok(()));

        assert_waiter_ok(&mut rx1);
        assert_waiter_ok(&mut rx2);
        assert_waiter_ok(&mut rx3);
        assert_waiter_ok(&mut rx4);
    }

    #[test]
    fn test_write_request_duplicate_column() {
        let rows = Rows {
            schema: vec![
                new_column_schema("c0", ColumnDataType::Int64, SemanticType::Tag),
                new_column_schema("c0", ColumnDataType::Int64, SemanticType::Tag),
            ],
            rows: vec![],
        };

        let err = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap_err();
        check_invalid_request(&err, "duplicate column c0");
    }

    #[test]
    fn test_write_request_invalid_nested_decimal_value() {
        let list_rows = |datatype_extension| Rows {
            schema: vec![ColumnSchema {
                column_name: "c0".to_string(),
                datatype: ColumnDataType::List as i32,
                semantic_type: SemanticType::Field as i32,
                datatype_extension,
                ..Default::default()
            }],
            rows: vec![Row {
                values: vec![Value {
                    value_data: Some(ValueData::ListValue(api::v1::ListValue {
                        items: vec![Value {
                            value_data: Some(ValueData::Decimal128Value(api::v1::Decimal128 {
                                hi: 0,
                                lo: 1,
                            })),
                        }],
                    })),
                }],
            }],
        };

        // The column type itself is invalid.
        let (_, invalid_extension) = ColumnDataTypeWrapper::list_datatype(
            ColumnDataTypeWrapper::decimal128_datatype(65, 30),
        )
        .to_parts();
        let err = WriteRequest::new(
            RegionId::new(1, 1),
            OpType::Put,
            list_rows(invalid_extension),
            None,
        )
        .unwrap_err();
        check_invalid_request(
            &err,
            "invalid type for column c0: Invalid decimal precision 65 or scale 30",
        );

        // The column type converts, but the list value can't be decoded without its extension.
        let err =
            WriteRequest::new(RegionId::new(1, 1), OpType::Put, list_rows(None), None).unwrap_err();
        check_invalid_request(
            &err,
            "invalid value for column c0: Missing type extension for list value",
        );
    }

    #[test]
    fn test_valid_write_request() {
        let rows = Rows {
            schema: vec![
                new_column_schema("c0", ColumnDataType::Int64, SemanticType::Tag),
                new_column_schema("c1", ColumnDataType::Int64, SemanticType::Tag),
            ],
            rows: vec![Row {
                values: vec![i64_value(1), i64_value(2)],
            }],
        };

        let request = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap();
        assert_eq!(0, request.column_index_by_name("c0").unwrap());
        assert_eq!(1, request.column_index_by_name("c1").unwrap());
        assert_eq!(None, request.column_index_by_name("c2"));
    }

    #[test]
    fn test_write_request_column_num() {
        let rows = Rows {
            schema: vec![
                new_column_schema("c0", ColumnDataType::Int64, SemanticType::Tag),
                new_column_schema("c1", ColumnDataType::Int64, SemanticType::Tag),
            ],
            rows: vec![Row {
                values: vec![i64_value(1), i64_value(2), i64_value(3)],
            }],
        };

        let err = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap_err();
        check_invalid_request(&err, "row has 3 columns but schema has 2");
    }

    fn new_region_metadata() -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: datatypes::schema::ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: datatypes::schema::ColumnSchema::new(
                    "k0",
                    ConcreteDataType::int64_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 2,
            })
            .primary_key(vec![2]);
        builder.build().unwrap()
    }

    #[test]
    fn test_check_schema() {
        let rows = Rows {
            schema: vec![
                new_column_schema(
                    "ts",
                    ColumnDataType::TimestampMillisecond,
                    SemanticType::Timestamp,
                ),
                new_column_schema("k0", ColumnDataType::Int64, SemanticType::Tag),
            ],
            rows: vec![Row {
                values: vec![ts_ms_value(1), i64_value(2)],
            }],
        };
        let metadata = new_region_metadata();

        let request = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap();
        request.check_schema(&metadata).unwrap();
    }

    #[test]
    fn test_column_type() {
        let rows = Rows {
            schema: vec![
                new_column_schema("ts", ColumnDataType::Int64, SemanticType::Timestamp),
                new_column_schema("k0", ColumnDataType::Int64, SemanticType::Tag),
            ],
            rows: vec![Row {
                values: vec![i64_value(1), i64_value(2)],
            }],
        };
        let metadata = new_region_metadata();

        let request = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap();
        let err = request.check_schema(&metadata).unwrap_err();
        check_invalid_request(
            &err,
            "column ts expect type Timestamp(Millisecond(TimestampMillisecondType)), given: INT64(4)",
        );
    }

    #[test]
    fn test_semantic_type() {
        let rows = Rows {
            schema: vec![
                new_column_schema(
                    "ts",
                    ColumnDataType::TimestampMillisecond,
                    SemanticType::Tag,
                ),
                new_column_schema("k0", ColumnDataType::Int64, SemanticType::Tag),
            ],
            rows: vec![Row {
                values: vec![ts_ms_value(1), i64_value(2)],
            }],
        };
        let metadata = new_region_metadata();

        let request = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap();
        let err = request.check_schema(&metadata).unwrap_err();
        check_invalid_request(&err, "column ts has semantic type Timestamp, given: TAG(0)");
    }

    #[test]
    fn test_column_nullable() {
        let rows = Rows {
            schema: vec![
                new_column_schema(
                    "ts",
                    ColumnDataType::TimestampMillisecond,
                    SemanticType::Timestamp,
                ),
                new_column_schema("k0", ColumnDataType::Int64, SemanticType::Tag),
            ],
            rows: vec![Row {
                values: vec![Value { value_data: None }, i64_value(2)],
            }],
        };
        let metadata = new_region_metadata();

        let request = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap();
        let err = request.check_schema(&metadata).unwrap_err();
        check_invalid_request(&err, "column ts is not null but input has null");
    }

    #[test]
    fn test_column_default() {
        let rows = Rows {
            schema: vec![new_column_schema(
                "k0",
                ColumnDataType::Int64,
                SemanticType::Tag,
            )],
            rows: vec![Row {
                values: vec![i64_value(1)],
            }],
        };
        let metadata = new_region_metadata();

        let request = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap();
        let err = request.check_schema(&metadata).unwrap_err();
        check_invalid_request(&err, "missing column ts");
    }

    #[test]
    fn test_unknown_column() {
        let rows = Rows {
            schema: vec![
                new_column_schema(
                    "ts",
                    ColumnDataType::TimestampMillisecond,
                    SemanticType::Timestamp,
                ),
                new_column_schema("k0", ColumnDataType::Int64, SemanticType::Tag),
                new_column_schema("k1", ColumnDataType::Int64, SemanticType::Tag),
            ],
            rows: vec![Row {
                values: vec![ts_ms_value(1), i64_value(2), i64_value(3)],
            }],
        };
        let metadata = new_region_metadata();

        let request = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap();
        let err = request.check_schema(&metadata).unwrap_err();
        check_invalid_request(&err, r#"unknown columns: ["k1"]"#);
    }

    #[test]
    fn test_fill_impure_columns_err() {
        let rows = Rows {
            schema: vec![new_column_schema(
                "k0",
                ColumnDataType::Int64,
                SemanticType::Tag,
            )],
            rows: vec![Row {
                values: vec![i64_value(1)],
            }],
        };
        let metadata = {
            let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
            builder
                .push_column_metadata(ColumnMetadata {
                    column_schema: datatypes::schema::ColumnSchema::new(
                        "ts",
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    )
                    .with_default_constraint(Some(ColumnDefaultConstraint::Function(
                        "now()".to_string(),
                    )))
                    .unwrap(),
                    semantic_type: SemanticType::Timestamp,
                    column_id: 1,
                })
                .push_column_metadata(ColumnMetadata {
                    column_schema: datatypes::schema::ColumnSchema::new(
                        "k0",
                        ConcreteDataType::int64_datatype(),
                        true,
                    ),
                    semantic_type: SemanticType::Tag,
                    column_id: 2,
                })
                .primary_key(vec![2]);
            builder.build().unwrap()
        };

        let mut request = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap();
        let err = request.check_schema(&metadata).unwrap_err();
        assert!(err.is_fill_default());
        assert!(
            request
                .fill_missing_columns(&metadata)
                .unwrap_err()
                .to_string()
                .contains("unexpected impure default value with region_id")
        );
    }

    #[test]
    fn test_fill_missing_columns() {
        let rows = Rows {
            schema: vec![new_column_schema(
                "ts",
                ColumnDataType::TimestampMillisecond,
                SemanticType::Timestamp,
            )],
            rows: vec![Row {
                values: vec![ts_ms_value(1)],
            }],
        };
        let metadata = new_region_metadata();

        let mut request = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap();
        let err = request.check_schema(&metadata).unwrap_err();
        assert!(err.is_fill_default());
        request.fill_missing_columns(&metadata).unwrap();

        let expect_rows = Rows {
            schema: vec![new_column_schema(
                "ts",
                ColumnDataType::TimestampMillisecond,
                SemanticType::Timestamp,
            )],
            rows: vec![Row {
                values: vec![ts_ms_value(1)],
            }],
        };
        assert_eq!(expect_rows, request.rows);
    }

    fn builder_with_ts_tag() -> RegionMetadataBuilder {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: datatypes::schema::ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: datatypes::schema::ColumnSchema::new(
                    "k0",
                    ConcreteDataType::int64_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 2,
            })
            .primary_key(vec![2]);
        builder
    }

    fn region_metadata_two_fields() -> RegionMetadata {
        let mut builder = builder_with_ts_tag();
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: datatypes::schema::ColumnSchema::new(
                    "f0",
                    ConcreteDataType::int64_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            // Column is not nullable.
            .push_column_metadata(ColumnMetadata {
                column_schema: datatypes::schema::ColumnSchema::new(
                    "f1",
                    ConcreteDataType::int64_datatype(),
                    false,
                )
                .with_default_constraint(Some(ColumnDefaultConstraint::Value(
                    datatypes::value::Value::Int64(100),
                )))
                .unwrap(),
                semantic_type: SemanticType::Field,
                column_id: 4,
            });
        builder.build().unwrap()
    }

    #[test]
    fn test_fill_missing_for_delete() {
        let rows = Rows {
            schema: vec![new_column_schema(
                "ts",
                ColumnDataType::TimestampMillisecond,
                SemanticType::Timestamp,
            )],
            rows: vec![Row {
                values: vec![ts_ms_value(1)],
            }],
        };
        let metadata = region_metadata_two_fields();

        let mut request =
            WriteRequest::new(RegionId::new(1, 1), OpType::Delete, rows, None).unwrap();
        let err = request.check_schema(&metadata).unwrap_err();
        check_invalid_request(&err, "delete requests need column k0");
        let err = request.fill_missing_columns(&metadata).unwrap_err();
        check_invalid_request(&err, "delete requests need column k0");

        let rows = Rows {
            schema: vec![
                new_column_schema("k0", ColumnDataType::Int64, SemanticType::Tag),
                new_column_schema(
                    "ts",
                    ColumnDataType::TimestampMillisecond,
                    SemanticType::Timestamp,
                ),
            ],
            rows: vec![Row {
                values: vec![i64_value(100), ts_ms_value(1)],
            }],
        };
        let mut request =
            WriteRequest::new(RegionId::new(1, 1), OpType::Delete, rows, None).unwrap();
        let err = request.check_schema(&metadata).unwrap_err();
        assert!(err.is_fill_default());
        request.fill_missing_columns(&metadata).unwrap();

        let expect_rows = Rows {
            schema: vec![
                new_column_schema("k0", ColumnDataType::Int64, SemanticType::Tag),
                new_column_schema(
                    "ts",
                    ColumnDataType::TimestampMillisecond,
                    SemanticType::Timestamp,
                ),
                new_column_schema("f1", ColumnDataType::Int64, SemanticType::Field),
            ],
            // Column f1 is not nullable and we use 0 for padding.
            rows: vec![Row {
                values: vec![i64_value(100), ts_ms_value(1), i64_value(0)],
            }],
        };
        assert_eq!(expect_rows, request.rows);
    }

    #[test]
    fn test_fill_missing_without_default_in_delete() {
        let mut builder = builder_with_ts_tag();
        builder
            // f0 is nullable.
            .push_column_metadata(ColumnMetadata {
                column_schema: datatypes::schema::ColumnSchema::new(
                    "f0",
                    ConcreteDataType::int64_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            // f1 is not nullable and don't has default.
            .push_column_metadata(ColumnMetadata {
                column_schema: datatypes::schema::ColumnSchema::new(
                    "f1",
                    ConcreteDataType::int64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Field,
                column_id: 4,
            });
        let metadata = builder.build().unwrap();

        let rows = Rows {
            schema: vec![
                new_column_schema("k0", ColumnDataType::Int64, SemanticType::Tag),
                new_column_schema(
                    "ts",
                    ColumnDataType::TimestampMillisecond,
                    SemanticType::Timestamp,
                ),
            ],
            // Missing f0 (nullable), f1 (not nullable).
            rows: vec![Row {
                values: vec![i64_value(100), ts_ms_value(1)],
            }],
        };
        let mut request =
            WriteRequest::new(RegionId::new(1, 1), OpType::Delete, rows, None).unwrap();
        let err = request.check_schema(&metadata).unwrap_err();
        assert!(err.is_fill_default());
        request.fill_missing_columns(&metadata).unwrap();

        let expect_rows = Rows {
            schema: vec![
                new_column_schema("k0", ColumnDataType::Int64, SemanticType::Tag),
                new_column_schema(
                    "ts",
                    ColumnDataType::TimestampMillisecond,
                    SemanticType::Timestamp,
                ),
                new_column_schema("f1", ColumnDataType::Int64, SemanticType::Field),
            ],
            // Column f1 is not nullable and we use 0 for padding.
            rows: vec![Row {
                values: vec![i64_value(100), ts_ms_value(1), i64_value(0)],
            }],
        };
        assert_eq!(expect_rows, request.rows);
    }

    #[test]
    fn test_no_default() {
        let rows = Rows {
            schema: vec![new_column_schema(
                "k0",
                ColumnDataType::Int64,
                SemanticType::Tag,
            )],
            rows: vec![Row {
                values: vec![i64_value(1)],
            }],
        };
        let metadata = new_region_metadata();

        let mut request = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap();
        let err = request.fill_missing_columns(&metadata).unwrap_err();
        check_invalid_request(&err, "column ts does not have default value");
    }

    #[test]
    fn test_missing_and_invalid() {
        // Missing f0 and f1 has invalid type (string).
        let rows = Rows {
            schema: vec![
                new_column_schema("k0", ColumnDataType::Int64, SemanticType::Tag),
                new_column_schema(
                    "ts",
                    ColumnDataType::TimestampMillisecond,
                    SemanticType::Timestamp,
                ),
                new_column_schema("f1", ColumnDataType::String, SemanticType::Field),
            ],
            rows: vec![Row {
                values: vec![
                    i64_value(100),
                    ts_ms_value(1),
                    Value {
                        value_data: Some(ValueData::StringValue("xxxxx".to_string())),
                    },
                ],
            }],
        };
        let metadata = region_metadata_two_fields();

        let request = WriteRequest::new(RegionId::new(1, 1), OpType::Put, rows, None).unwrap();
        let err = request.check_schema(&metadata).unwrap_err();
        check_invalid_request(
            &err,
            "column f1 expect type Int64(Int64Type), given: STRING(12)",
        );
    }

    #[test]
    fn test_delete_request_defaults_to_writing_wal() {
        let (request, _receiver) = WorkerRequest::try_from_region_request(
            RegionId::new(1, 1),
            RegionRequest::Delete(store_api::region_request::RegionDeleteRequest {
                rows: Rows::default(),
                hint: None,
                partition_expr_version: None,
            }),
            None,
        )
        .unwrap();
        let WorkerRequest::Write(request) = request else {
            panic!("expected a write request");
        };
        assert_eq!(request.request.op_type, OpType::Delete);
        assert!(!request.request.skip_wal);
    }

    #[test]
    fn test_write_request_metadata() {
        let rows = Rows {
            schema: vec![
                new_column_schema("c0", ColumnDataType::Int64, SemanticType::Tag),
                new_column_schema("c1", ColumnDataType::Int64, SemanticType::Tag),
            ],
            rows: vec![Row {
                values: vec![i64_value(1), i64_value(2)],
            }],
        };

        let metadata = Arc::new(new_region_metadata());
        let request = WriteRequest::new(
            RegionId::new(1, 1),
            OpType::Put,
            rows,
            Some(metadata.clone()),
        )
        .unwrap();

        assert!(request.region_metadata.is_some());
        assert_eq!(
            request.region_metadata.unwrap().region_id,
            RegionId::new(1, 1)
        );
    }
}
