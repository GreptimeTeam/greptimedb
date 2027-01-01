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

//! Datanode cache inspection schemas and projected batches.

use std::sync::Arc;

use common_recordbatch::DfRecordBatch;
use common_time::Timestamp;
use datafusion_common::DataFusionError;
use datafusion_expr::LogicalPlan;
use datatypes::arrow::array::{ArrayRef, StringArray, UInt32Array, UInt64Array};
use datatypes::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datatypes::arrow::error::ArrowError;
use datatypes::prelude::ConcreteDataType as Ty;
use datatypes::schema::{ColumnSchema, Schema, SchemaRef};

use crate::inspect::{self, ProjectedBatchBuilder};
use crate::sst_entry::{
    FILE_FORMAT, FILE_ID, FILE_SIZE, INDEX_FILE_SIZE, MAX_TS, MIN_TS, NODE_ID, REGION_ID, TABLE_ID,
    timestamp_array,
};
use crate::storage::{FileId, RegionId, ScanRequest};

/// Name of the configured cache.
pub const CACHE_NAME: &str = "cache_name";
const CAPACITY: &str = "capacity";
const USED: &str = "used";
const ENTRIES: &str = "entries";
/// Resident bytes in the corresponding cache budget.
pub const CACHED_SIZE: &str = "cached_size";
/// Resident bytes in the corresponding cache budget.
pub const CACHED_INDEX_SIZE: &str = "cached_index_size";

/// Local budgets exposed by the engine and the groups accepted by CLEAR_CACHE.
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::EnumString, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case", ascii_case_insensitive)]
pub enum CacheTarget {
    All,
    Disk,
    Memory,
    WriteCacheData,
    WriteCacheIndex,
    Manifest,
    InvertedIndexMeta,
    InvertedIndexContent,
    BloomFilterIndexMeta,
    BloomFilterIndexContent,
    SstMeta,
    Vector,
    SelectorResult,
    PrefilterResult,
    SstDecodedMeta,
    SstPage,
    PuffinMetadata,
    RangeResult,
    IndexResult,
}

impl CacheTarget {
    /// Whether this selection includes the given individual budget.
    pub fn includes(self, budget: Self) -> bool {
        let disk = matches!(
            budget,
            Self::WriteCacheData | Self::WriteCacheIndex | Self::Manifest
        );
        match self {
            Self::All => true,
            Self::Disk => disk,
            Self::Memory => !disk,
            _ => self == budget,
        }
    }
}

/// Occupancy of one local cache budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheEntry {
    /// Reporting node.
    pub node_id: Option<u64>,
    /// Cache budget name.
    pub cache_name: &'static str,
    /// Configured capacity in bytes.
    pub capacity: u64,
    /// Approximate retained bytes.
    pub used: u64,
    /// Approximate number of retained entries.
    pub entries: u64,
}

/// Local file-cache residency of one visible logical file.
#[derive(Debug)]
pub struct SstCacheEntry {
    /// Reporting node.
    pub node_id: Option<u64>,
    /// Region referencing the physical file.
    pub region_id: RegionId,
    /// Physical file identifier.
    pub file_id: FileId,
    /// Storage format.
    pub file_format: &'static str,
    /// Inclusive time bounds.
    pub time_range: (Timestamp, Timestamp),
    /// Data bytes.
    pub file_size: u64,
    /// Resident data bytes.
    pub cached_size: u64,
    /// Index bytes.
    pub index_file_size: u64,
    /// Resident index bytes.
    pub cached_index_size: u64,
}

impl CacheEntry {
    /// Public inspection schema.
    pub fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            ColumnSchema::new(NODE_ID, Ty::uint64_datatype(), true),
            ColumnSchema::new(CACHE_NAME, Ty::string_datatype(), false),
            ColumnSchema::new(CAPACITY, Ty::uint64_datatype(), false),
            ColumnSchema::new(USED, Ty::uint64_datatype(), false),
            ColumnSchema::new(ENTRIES, Ty::uint64_datatype(), false),
        ]))
    }

    /// Internal table name for remote inspection.
    pub fn reserved_table_name_for_inspection() -> &'static str {
        "__inspect/__mito/__caches"
    }

    /// Applies filters before projection and limit.
    pub fn build_plan(request: ScanRequest) -> Result<LogicalPlan, DataFusionError> {
        inspect::build_plan(
            request,
            Self::reserved_table_name_for_inspection(),
            Self::schema(),
        )
    }
}

/// Builds projected batches for information_schema.node_caches.
pub struct CacheBatchBuilder {
    projected: ProjectedBatchBuilder,
}

impl CacheBatchBuilder {
    /// Prepares the projected schema once per scan.
    pub fn new(schema: ArrowSchemaRef) -> Self {
        Self {
            projected: ProjectedBatchBuilder::new(schema),
        }
    }

    /// Builds only requested columns.
    pub fn build(&self, entries: &[CacheEntry]) -> Result<DfRecordBatch, ArrowError> {
        self.projected.build(entries.len(), |name| {
            let array: ArrayRef = match name {
                NODE_ID => Arc::new(UInt64Array::from_iter(entries.iter().map(|e| e.node_id))),
                CACHE_NAME => Arc::new(StringArray::from_iter_values(
                    entries.iter().map(|e| e.cache_name),
                )),
                CAPACITY => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.capacity),
                )),
                USED => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.used),
                )),
                ENTRIES => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.entries),
                )),

                _ => {
                    return Err(ArrowError::SchemaError(format!(
                        "Unknown node_caches column: {name}"
                    )));
                }
            };
            Ok(array)
        })
    }
}

impl SstCacheEntry {
    /// Public inspection schema.
    pub fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            ColumnSchema::new(NODE_ID, Ty::uint64_datatype(), true),
            ColumnSchema::new(TABLE_ID, Ty::uint32_datatype(), false),
            ColumnSchema::new(REGION_ID, Ty::uint64_datatype(), false),
            ColumnSchema::new(FILE_ID, Ty::string_datatype(), false),
            ColumnSchema::new(FILE_FORMAT, Ty::string_datatype(), false),
            ColumnSchema::new(MIN_TS, Ty::timestamp_nanosecond_datatype(), true),
            ColumnSchema::new(MAX_TS, Ty::timestamp_nanosecond_datatype(), true),
            ColumnSchema::new(FILE_SIZE, Ty::uint64_datatype(), false),
            ColumnSchema::new(CACHED_SIZE, Ty::uint64_datatype(), false),
            ColumnSchema::new(INDEX_FILE_SIZE, Ty::uint64_datatype(), false),
            ColumnSchema::new(CACHED_INDEX_SIZE, Ty::uint64_datatype(), false),
        ]))
    }

    /// Internal table name for remote inspection.
    pub fn reserved_table_name_for_inspection() -> &'static str {
        "__inspect/__mito/__ssts_cache"
    }

    /// Applies filters before projection and limit.
    pub fn build_plan(request: ScanRequest) -> Result<LogicalPlan, DataFusionError> {
        inspect::build_plan(
            request,
            Self::reserved_table_name_for_inspection(),
            Self::schema(),
        )
    }
}

/// Builds projected batches for information_schema.ssts_cache.
pub struct SstCacheBatchBuilder {
    projected: ProjectedBatchBuilder,
}

impl SstCacheBatchBuilder {
    /// Prepares the projected schema once per scan.
    pub fn new(schema: ArrowSchemaRef) -> Self {
        Self {
            projected: ProjectedBatchBuilder::new(schema),
        }
    }

    /// Builds only requested columns.
    pub fn build(&self, entries: &[SstCacheEntry]) -> Result<DfRecordBatch, ArrowError> {
        self.projected.build(entries.len(), |name| {
            let array: ArrayRef = match name {
                NODE_ID => Arc::new(UInt64Array::from_iter(entries.iter().map(|e| e.node_id))),
                TABLE_ID => Arc::new(UInt32Array::from_iter_values(
                    entries.iter().map(|e| e.region_id.table_id()),
                )),
                REGION_ID => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.region_id.as_u64()),
                )),
                FILE_ID => Arc::new(StringArray::from_iter_values(
                    entries.iter().map(|e| e.file_id.to_string()),
                )),
                FILE_FORMAT => Arc::new(StringArray::from_iter_values(
                    entries.iter().map(|e| e.file_format),
                )),
                MIN_TS => timestamp_array(entries.iter().map(|e| e.time_range.0)),
                MAX_TS => timestamp_array(entries.iter().map(|e| e.time_range.1)),
                FILE_SIZE => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.file_size),
                )),
                CACHED_SIZE => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.cached_size),
                )),
                INDEX_FILE_SIZE => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.index_file_size),
                )),
                CACHED_INDEX_SIZE => Arc::new(UInt64Array::from_iter_values(
                    entries.iter().map(|e| e.cached_index_size),
                )),

                _ => {
                    return Err(ArrowError::SchemaError(format!(
                        "Unknown ssts_cache column: {name}"
                    )));
                }
            };
            Ok(array)
        })
    }
}
