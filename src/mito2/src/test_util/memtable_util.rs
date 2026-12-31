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

//! Memtable test utilities.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;

use api::helper::ColumnDataTypeWrapper;
use api::v1::value::ValueData;
use api::v1::{Row, Rows, SemanticType};
use common_time::Timestamp;
use datatypes::data_type::ConcreteDataType;
use datatypes::scalars::ScalarVector;
use datatypes::schema::ColumnSchema;
use datatypes::vectors::TimestampMillisecondVector;
use mito_codec::key_values::KeyValue;
use snafu::ensure;
use store_api::metadata::{
    ColumnMetadata, RegionMetadata, RegionMetadataBuilder, RegionMetadataRef,
};
use store_api::storage::{ColumnId, RegionId, SequenceNumber};

use crate::error::{Result, UnexpectedSnafu};
use crate::memtable::bulk::part::BulkPart;
use crate::memtable::{
    BoxedBatchIterator, KeyValues, Memtable, MemtableBuilder, MemtableId, MemtableRanges,
    MemtableRef, MemtableStats, RangesOptions,
};

/// Empty memtable for test.
#[derive(Debug, Default)]
pub struct EmptyMemtable {
    /// Id of this memtable.
    id: MemtableId,
    /// Time range to return.
    time_range: Option<(Timestamp, Timestamp)>,
    possibly_flushed: AtomicBool,
    /// Sequences of the parts that `write_bulk` got and the threads that wrote them, if the first
    /// one must fail.
    bulk_writes: Option<Mutex<Vec<(SequenceNumber, ThreadId)>>>,
}

impl EmptyMemtable {
    /// Returns a new memtable with specific `id`.
    pub fn new(id: MemtableId) -> EmptyMemtable {
        EmptyMemtable {
            id,
            time_range: None,
            possibly_flushed: AtomicBool::new(false),
            bulk_writes: None,
        }
    }

    pub(crate) fn fail_first_bulk_write(mut self) -> EmptyMemtable {
        self.bulk_writes = Some(Mutex::default());
        self
    }

    /// Returns the sequences of the parts that `write_bulk` got, including the failed one.
    pub(crate) fn bulk_writes(&self) -> Vec<SequenceNumber> {
        let bulk_writes = self.bulk_writes.as_ref().unwrap().lock().unwrap();
        bulk_writes.iter().map(|(sequence, _)| *sequence).collect()
    }

    /// Returns the threads that called `write_bulk`, one for each part.
    pub(crate) fn bulk_write_threads(&self) -> Vec<ThreadId> {
        let bulk_writes = self.bulk_writes.as_ref().unwrap().lock().unwrap();
        bulk_writes.iter().map(|(_, thread)| *thread).collect()
    }

    /// Attaches the time range to the memtable.
    pub fn with_time_range(mut self, time_range: Option<(Timestamp, Timestamp)>) -> EmptyMemtable {
        self.time_range = time_range;
        self
    }
}

impl Memtable for EmptyMemtable {
    fn id(&self) -> MemtableId {
        self.id
    }

    fn mark_possibly_flushed(&self) {
        self.possibly_flushed.store(true, Ordering::Relaxed);
    }

    fn is_possibly_flushed(&self) -> bool {
        self.possibly_flushed.load(Ordering::Relaxed)
    }

    fn write(&self, _kvs: &KeyValues) -> Result<()> {
        Ok(())
    }

    fn write_one(&self, _key_value: KeyValue) -> Result<()> {
        Ok(())
    }

    fn write_bulk(&self, part: BulkPart) -> Result<()> {
        let Some(bulk_writes) = &self.bulk_writes else {
            return Ok(());
        };
        let mut bulk_writes = bulk_writes.lock().unwrap();
        bulk_writes.push((part.sequence, std::thread::current().id()));
        ensure!(
            bulk_writes.len() > 1,
            UnexpectedSnafu {
                reason: "injected bulk write failure"
            }
        );
        Ok(())
    }

    fn ranges(
        &self,
        _projection: Option<&[ColumnId]>,
        _options: RangesOptions,
    ) -> Result<MemtableRanges> {
        Ok(MemtableRanges::default())
    }

    fn is_empty(&self) -> bool {
        true
    }

    fn freeze(&self) -> Result<()> {
        Ok(())
    }

    fn stats(&self) -> MemtableStats {
        MemtableStats::default().with_time_range(self.time_range)
    }

    fn min_sequence(&self) -> SequenceNumber {
        0
    }

    fn fork(&self, id: MemtableId, _metadata: &RegionMetadataRef) -> MemtableRef {
        Arc::new(EmptyMemtable::new(id))
    }
}

/// Empty memtable builder.
#[derive(Debug, Default)]
pub(crate) struct EmptyMemtableBuilder {}

impl MemtableBuilder for EmptyMemtableBuilder {
    fn build(&self, id: MemtableId, _metadata: &RegionMetadataRef) -> MemtableRef {
        Arc::new(EmptyMemtable::new(id))
    }

    fn use_bulk_insert(&self, _metadata: &RegionMetadataRef) -> bool {
        true
    }
}

/// Memtable builder that always returns the same memtable.
#[derive(Debug)]
pub(crate) struct SingleMemtableBuilder(pub(crate) Arc<EmptyMemtable>);

impl MemtableBuilder for SingleMemtableBuilder {
    fn build(&self, _id: MemtableId, _metadata: &RegionMetadataRef) -> MemtableRef {
        self.0.clone()
    }

    fn use_bulk_insert(&self, _metadata: &RegionMetadataRef) -> bool {
        true
    }
}

/// Creates a region metadata to test memtable with default pk.
///
/// The schema is `k0, k1, ts, v0, v1` and pk is `k0, k1`.
pub(crate) fn metadata_for_test() -> RegionMetadataRef {
    Arc::new(metadata_with_primary_key(vec![0, 1], false))
}

/// Creates a region metadata to test memtable and specific primary key.
///
/// If `enable_table_id` is false, the schema is `k0, k1, ts, v0, v1`.
/// If `enable_table_id` is true, the schema is `k0, __table_id, ts, v0, v1`.
pub fn metadata_with_primary_key(
    primary_key: Vec<ColumnId>,
    enable_table_id: bool,
) -> RegionMetadata {
    let mut builder = RegionMetadataBuilder::new(RegionId::new(123, 456));
    let maybe_table_id = if enable_table_id { "__table_id" } else { "k1" };
    builder
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("k0", ConcreteDataType::string_datatype(), false),
            semantic_type: semantic_type_of_column(0, &primary_key),
            column_id: 0,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                maybe_table_id,
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            semantic_type: semantic_type_of_column(1, &primary_key),
            column_id: 1,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 2,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("v0", ConcreteDataType::int64_datatype(), true),
            semantic_type: semantic_type_of_column(3, &primary_key),
            column_id: 3,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("v1", ConcreteDataType::float64_datatype(), true),
            semantic_type: semantic_type_of_column(4, &primary_key),
            column_id: 4,
        })
        .primary_key(primary_key);
    builder.build().unwrap()
}

fn semantic_type_of_column(column_id: ColumnId, primary_key: &[ColumnId]) -> SemanticType {
    if primary_key.contains(&column_id) {
        SemanticType::Tag
    } else {
        SemanticType::Field
    }
}

/// Builds key values with `len` rows for test.
pub fn build_key_values(
    schema: &RegionMetadataRef,
    k0: String,
    k1: u32,
    timestamps: &[i64],
    sequence: SequenceNumber,
) -> KeyValues {
    let values = timestamps.iter().map(|v| Some(*v as f64));

    build_key_values_with_ts_seq_values(
        schema,
        k0,
        k1,
        timestamps.iter().copied(),
        values,
        sequence,
    )
}

/// Builds key values with timestamps (ms) and sequences for test.
pub(crate) fn build_key_values_with_ts_seq_values(
    metadata: &RegionMetadataRef,
    k0: String,
    k1: u32,
    timestamps: impl Iterator<Item = i64>,
    values: impl Iterator<Item = Option<f64>>,
    sequence: SequenceNumber,
) -> KeyValues {
    let column_schema = region_metadata_to_row_schema(metadata);

    let rows = timestamps
        .zip(values)
        .map(|(ts, v)| Row {
            values: vec![
                api::v1::Value {
                    value_data: Some(ValueData::StringValue(k0.clone())),
                },
                api::v1::Value {
                    value_data: Some(ValueData::U32Value(k1)),
                },
                api::v1::Value {
                    value_data: Some(ValueData::TimestampMillisecondValue(ts)),
                },
                api::v1::Value {
                    value_data: Some(ValueData::I64Value(ts)),
                },
                api::v1::Value {
                    value_data: v.map(ValueData::F64Value),
                },
            ],
        })
        .collect();
    let mutation = api::v1::Mutation {
        op_type: 1,
        sequence,
        rows: Some(Rows {
            schema: column_schema,
            rows,
        }),
        write_hint: None,
    };
    KeyValues::new(metadata.as_ref(), mutation).unwrap()
}

/// Converts the region metadata to column schemas for a row.
pub fn region_metadata_to_row_schema(metadata: &RegionMetadataRef) -> Vec<api::v1::ColumnSchema> {
    metadata
        .column_metadatas
        .iter()
        .map(|c| api::v1::ColumnSchema {
            column_name: c.column_schema.name.clone(),
            datatype: ColumnDataTypeWrapper::try_from(c.column_schema.data_type.clone())
                .unwrap()
                .datatype() as i32,
            semantic_type: c.semantic_type as i32,
            ..Default::default()
        })
        .collect()
}

/// Collects timestamps from the batch iter.
pub(crate) fn collect_iter_timestamps(iter: BoxedBatchIterator) -> Vec<i64> {
    iter.flat_map(|batch| {
        batch
            .unwrap()
            .timestamps()
            .as_any()
            .downcast_ref::<TimestampMillisecondVector>()
            .unwrap()
            .iter_data()
            .collect::<Vec<_>>()
            .into_iter()
    })
    .map(|v| v.unwrap().0.value())
    .collect()
}
