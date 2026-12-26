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

#[cfg(any(test, feature = "test"))]
mod test_only;

use std::collections::HashSet;
use std::fmt::{Debug, Formatter};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use api::v1::OpType;
use datatypes::vectors::Helper;
use mito_codec::key_values::KeyValue;
use rayon::prelude::*;
use snafu::{OptionExt, ResultExt};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{ColumnId, SequenceNumber};

use crate::flush::WriteBufferManagerRef;
use crate::memtable::bulk::part::BulkPart;
use crate::memtable::stats::WriteMetrics;
use crate::memtable::time_series::Series;
use crate::memtable::{
    AllocTracker, BatchToRecordBatchContext, BoxedBatchIterator, IterBuilder, KeyValues,
    MemScanMetrics, Memtable, MemtableId, MemtableRange, MemtableRangeContext, MemtableRanges,
    MemtableRef, MemtableStats, RangesOptions, read_column_ids_from_projection,
};
use crate::metrics::MEMTABLE_ACTIVE_SERIES_COUNT;
use crate::read::Batch;
use crate::read::dedup::LastNonNullIter;
use crate::region::options::MergeMode;
use crate::{error, metrics};

pub struct SimpleBulkMemtable {
    id: MemtableId,
    region_metadata: RegionMetadataRef,
    alloc_tracker: AllocTracker,
    max_timestamp: AtomicI64,
    min_timestamp: AtomicI64,
    max_sequence: AtomicU64,
    min_sequence: AtomicU64,
    dedup: bool,
    merge_mode: MergeMode,
    num_rows: AtomicUsize,
    possibly_flushed: AtomicBool,
    has_delete: AtomicBool,
    series: RwLock<Series>,
}

impl Drop for SimpleBulkMemtable {
    fn drop(&mut self) {
        MEMTABLE_ACTIVE_SERIES_COUNT.dec();
    }
}

impl SimpleBulkMemtable {
    pub fn new(
        id: MemtableId,
        region_metadata: RegionMetadataRef,
        write_buffer_manager: Option<WriteBufferManagerRef>,
        dedup: bool,
        merge_mode: MergeMode,
    ) -> Self {
        let series = RwLock::new(Series::with_capacity(&region_metadata, 1024, 8192));

        Self {
            id,
            region_metadata,
            alloc_tracker: AllocTracker::new(write_buffer_manager),
            max_timestamp: AtomicI64::new(i64::MIN),
            min_timestamp: AtomicI64::new(i64::MAX),
            max_sequence: AtomicU64::new(0),
            min_sequence: AtomicU64::new(u64::MAX),
            dedup,
            merge_mode,
            num_rows: AtomicUsize::new(0),
            possibly_flushed: AtomicBool::new(false),
            has_delete: AtomicBool::new(false),
            series,
        }
    }

    fn build_projection(&self, projection: Option<&[ColumnId]>) -> HashSet<ColumnId> {
        if let Some(projection) = projection {
            projection.iter().copied().collect()
        } else {
            self.region_metadata
                .field_columns()
                .map(|c| c.column_id)
                .collect()
        }
    }

    fn write_key_value(&self, kv: KeyValue, stats: &mut WriteMetrics) {
        let ts = kv.timestamp();
        let sequence = kv.sequence();
        let op_type = kv.op_type();
        let mut series = self.series.write().unwrap();
        let size = series.push(ts, sequence, op_type, kv.fields());
        stats.value_bytes += size;
        // safety: timestamp of kv must be both present and a valid timestamp value.
        let ts = kv
            .timestamp()
            .try_into_timestamp()
            .unwrap()
            .unwrap()
            .value();
        stats.min_ts = stats.min_ts.min(ts);
        stats.max_ts = stats.max_ts.max(ts);
        stats.min_sequence = stats.min_sequence.min(sequence);
    }

    /// Updates memtable stats.
    fn update_stats(&self, stats: WriteMetrics) {
        self.alloc_tracker
            .on_allocation(stats.key_bytes + stats.value_bytes);
        self.num_rows.fetch_add(stats.num_rows, Ordering::SeqCst);
        self.max_timestamp.fetch_max(stats.max_ts, Ordering::SeqCst);
        self.min_timestamp.fetch_min(stats.min_ts, Ordering::SeqCst);
        self.max_sequence
            .fetch_max(stats.max_sequence, Ordering::SeqCst);
        self.min_sequence
            .fetch_min(stats.min_sequence, Ordering::SeqCst);
    }

    #[cfg(test)]
    fn schema(&self) -> &RegionMetadataRef {
        &self.region_metadata
    }
}

impl Debug for SimpleBulkMemtable {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimpleBulkMemtable").finish()
    }
}

impl Memtable for SimpleBulkMemtable {
    fn id(&self) -> MemtableId {
        self.id
    }

    fn mark_possibly_flushed(&self) {
        self.possibly_flushed.store(true, Ordering::Relaxed);
    }

    fn is_possibly_flushed(&self) -> bool {
        self.possibly_flushed.load(Ordering::Relaxed)
    }

    fn mark_delete(&self) {
        self.has_delete.store(true, Ordering::SeqCst);
    }

    fn write(&self, kvs: &KeyValues) -> error::Result<()> {
        let mut stats = WriteMetrics::default();
        let max_sequence = kvs.max_sequence();
        for kv in kvs.iter() {
            self.write_key_value(kv, &mut stats);
        }
        stats.max_sequence = max_sequence;
        stats.num_rows = kvs.num_rows();
        self.update_stats(stats);
        Ok(())
    }

    fn write_one(&self, kv: KeyValue) -> error::Result<()> {
        debug_assert_eq!(0, kv.num_primary_keys());
        let mut stats = WriteMetrics::default();
        self.write_key_value(kv, &mut stats);
        stats.num_rows = 1;
        stats.max_sequence = kv.sequence();
        self.update_stats(stats);
        Ok(())
    }

    fn write_bulk(&self, part: BulkPart) -> error::Result<()> {
        let rb = &part.batch;

        let ts = Helper::try_into_vector(
            rb.column_by_name(&self.region_metadata.time_index_column().column_schema.name)
                .with_context(|| error::InvalidRequestSnafu {
                    region_id: self.region_metadata.region_id,
                    reason: "Timestamp not found",
                })?,
        )
        .context(error::ConvertVectorSnafu)?;

        let sequence = part.sequence;

        let fields: Vec<_> = self
            .region_metadata
            .field_columns()
            .map(|f| {
                let array = rb.column_by_name(&f.column_schema.name).ok_or_else(|| {
                    error::InvalidRequestSnafu {
                        region_id: self.region_metadata.region_id,
                        reason: format!("Column {} not found", f.column_schema.name),
                    }
                    .build()
                })?;
                Helper::try_into_vector(array).context(error::ConvertVectorSnafu)
            })
            .collect::<error::Result<Vec<_>>>()?;

        let mut series = self.series.write().unwrap();
        let extend_timer = metrics::REGION_WORKER_HANDLE_WRITE_ELAPSED
            .with_label_values(&["bulk_extend"])
            .start_timer();
        series.extend(ts, OpType::Put as u8, sequence, fields)?;
        extend_timer.observe_duration();

        self.update_stats(WriteMetrics {
            key_bytes: 0,
            value_bytes: part.estimated_size(),
            min_ts: part.min_timestamp,
            max_ts: part.max_timestamp,
            num_rows: part.num_rows(),
            max_sequence: sequence,
            min_sequence: sequence,
        });
        Ok(())
    }

    fn ranges(
        &self,
        projection: Option<&[ColumnId]>,
        options: RangesOptions,
    ) -> error::Result<MemtableRanges> {
        let predicate = options.predicate;
        let sequence = options.sequence;
        let start_time = Instant::now();
        let read_column_ids = read_column_ids_from_projection(&self.region_metadata, projection);
        let projection = Arc::new(self.build_projection(projection));

        let values = self.series.read().unwrap().read_to_values();
        // Loaded after the snapshot: a delete in it was marked before its write.
        let put_only = !self.has_delete.load(Ordering::SeqCst);
        let max_sequence = self.max_sequence.load(Ordering::Relaxed);
        let min_sequence = self.min_sequence.load(Ordering::Relaxed);
        let batch_to_record_batch = Arc::new(BatchToRecordBatchContext::new(
            self.region_metadata.clone(),
            read_column_ids.clone(),
        ));

        let contexts = values
            .into_par_iter()
            .filter_map(|v| {
                let filtered = match v.to_batch(
                    &[],
                    &self.region_metadata,
                    &projection,
                    sequence,
                    self.dedup,
                    self.merge_mode,
                ) {
                    Ok(filtered) => filtered,
                    Err(e) => {
                        return Some(Err(e));
                    }
                };
                if filtered.is_empty() {
                    None
                } else {
                    Some(Ok(filtered))
                }
            })
            .map(|result| {
                result.map(|batch| {
                    let num_rows = batch.num_rows();
                    let estimated_bytes = batch.memory_size();
                    let batch_time_range = batch.first_timestamp().zip(batch.last_timestamp());

                    let range_stats = MemtableStats {
                        estimated_bytes,
                        decoded_bytes: None,
                        time_range: batch_time_range,
                        num_rows,
                        num_ranges: 1,
                        max_sequence,
                        min_sequence,
                        series_count: 1,
                        put_only,
                    };

                    let builder = BatchRangeBuilder {
                        batch,
                        merge_mode: self.merge_mode,
                        scan_cost: start_time.elapsed(),
                    };
                    (
                        range_stats,
                        batch_time_range,
                        Arc::new(MemtableRangeContext::new_with_batch_to_record_batch(
                            self.id,
                            Box::new(builder),
                            predicate.clone(),
                            Some(batch_to_record_batch.clone()),
                        )),
                    )
                })
            })
            .collect::<error::Result<Vec<_>>>()?;

        let has_fixed_rows = !self.dedup && sequence.is_none();
        let ranges = contexts
            .into_iter()
            .enumerate()
            .map(|(idx, (range_stats, batch_time_range, context))| {
                let matches_region_partition = has_fixed_rows
                    && predicate.region_partition_expr().is_some_and(|expr| {
                        crate::memtable::region_partition_holds(
                            expr,
                            &self.region_metadata,
                            batch_time_range,
                            None,
                        )
                    });
                let range = MemtableRange::new(context, range_stats)
                    .with_has_fixed_rows(has_fixed_rows)
                    .with_matches_region_partition(matches_region_partition);
                let range = match batch_time_range {
                    Some(tr) if tr.0 <= tr.1 => range.with_captured_time_range(tr),
                    _ => range,
                };
                (idx, range)
            })
            .collect();

        Ok(MemtableRanges { ranges })
    }

    fn is_empty(&self) -> bool {
        self.series.read().unwrap().is_empty()
    }

    fn freeze(&self) -> error::Result<()> {
        self.alloc_tracker.done_allocating();
        self.series.write().unwrap().freeze(&self.region_metadata);
        Ok(())
    }

    fn stats(&self) -> MemtableStats {
        let estimated_bytes = self.alloc_tracker.bytes_allocated();
        let num_rows = self.num_rows.load(Ordering::Relaxed);
        if num_rows == 0 {
            // no rows ever written
            return MemtableStats {
                estimated_bytes,
                decoded_bytes: None,
                time_range: None,
                num_rows: 0,
                num_ranges: 0,
                max_sequence: 0,
                min_sequence: 0,
                series_count: 0,
                put_only: false,
            };
        }
        let ts_type = self.region_metadata.time_index_type();
        let max_timestamp = ts_type.create_timestamp(self.max_timestamp.load(Ordering::Relaxed));
        let min_timestamp = ts_type.create_timestamp(self.min_timestamp.load(Ordering::Relaxed));
        MemtableStats {
            estimated_bytes,
            decoded_bytes: None,
            time_range: Some((min_timestamp, max_timestamp)),
            num_rows,
            num_ranges: 1,
            max_sequence: self.max_sequence.load(Ordering::Relaxed),
            min_sequence: self.min_sequence.load(Ordering::Relaxed),
            series_count: 1,
            put_only: !self.has_delete.load(Ordering::SeqCst),
        }
    }

    fn min_sequence(&self) -> SequenceNumber {
        if self.num_rows.load(Ordering::Relaxed) == 0 {
            return 0;
        }
        self.min_sequence.load(Ordering::Relaxed)
    }

    fn fork(&self, id: MemtableId, metadata: &RegionMetadataRef) -> MemtableRef {
        Arc::new(Self::new(
            id,
            metadata.clone(),
            self.alloc_tracker.write_buffer_manager(),
            self.dedup,
            self.merge_mode,
        ))
    }
}

#[derive(Clone)]
pub struct BatchRangeBuilder {
    pub batch: Batch,
    pub merge_mode: MergeMode,
    scan_cost: Duration,
}

impl IterBuilder for BatchRangeBuilder {
    fn build(&self, metrics: Option<MemScanMetrics>) -> error::Result<BoxedBatchIterator> {
        let batch = self.batch.clone();
        if let Some(metrics) = metrics {
            let inner = crate::memtable::MemScanMetricsData {
                total_series: 1,
                num_rows: batch.num_rows(),
                num_batches: 1,
                scan_cost: self.scan_cost,
                ..Default::default()
            };
            metrics.merge_inner(&inner);
        }

        let iter = Iter {
            batch: Some(Ok(batch)),
        };

        if self.merge_mode == MergeMode::LastNonNull {
            Ok(Box::new(LastNonNullIter::new(iter)))
        } else {
            Ok(Box::new(iter))
        }
    }
}

struct Iter {
    batch: Option<error::Result<Batch>>,
}

impl Iterator for Iter {
    type Item = error::Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.batch.take()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::helper::row;
    use api::v1::value::ValueData;
    use api::v1::{Mutation, OpType, Rows, SemanticType};
    use common_recordbatch::DfRecordBatch;
    use common_time::Timestamp;
    use datatypes::arrow::array::{ArrayRef, Float64Array, RecordBatch, TimestampMillisecondArray};
    use datatypes::arrow_array::StringArray;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::prelude::{ScalarVector, Vector};
    use datatypes::schema::ColumnSchema;
    use datatypes::value::Value;
    use datatypes::vectors::TimestampMillisecondVector;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::{RegionId, SequenceNumber, SequenceRange};

    use super::*;
    use crate::region::options::MergeMode;
    use crate::test_util::column_metadata_to_column_schema;

    fn new_test_metadata() -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::new(1.into());
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("f1", ConcreteDataType::float64_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("f2", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 3,
            });
        Arc::new(builder.build().unwrap())
    }

    fn new_test_memtable(dedup: bool, merge_mode: MergeMode) -> SimpleBulkMemtable {
        SimpleBulkMemtable::new(1, new_test_metadata(), None, dedup, merge_mode)
    }

    fn build_key_values(
        metadata: &RegionMetadataRef,
        sequence: SequenceNumber,
        row_values: &[(i64, f64, String)],
        op_type: OpType,
    ) -> KeyValues {
        let column_schemas: Vec<_> = metadata
            .column_metadatas
            .iter()
            .map(column_metadata_to_column_schema)
            .collect();

        let rows: Vec<_> = row_values
            .iter()
            .map(|(ts, f1, f2)| {
                row(vec![
                    ValueData::TimestampMillisecondValue(*ts),
                    ValueData::F64Value(*f1),
                    ValueData::StringValue(f2.clone()),
                ])
            })
            .collect();
        let mutation = Mutation {
            op_type: op_type as i32,
            sequence,
            rows: Some(Rows {
                schema: column_schemas,
                rows,
            }),
            write_hint: None,
        };
        KeyValues::new(metadata, mutation).unwrap()
    }

    #[test]
    fn test_freeze_releases_mutable_usage() {
        use crate::flush::WriteBufferManager;

        let manager = Arc::new(crate::flush::WriteBufferManagerImpl::new(1 << 30));
        let memtable = SimpleBulkMemtable::new(
            1,
            new_test_metadata(),
            Some(manager.clone()),
            false,
            MergeMode::LastRow,
        );
        let rows = [(1, 1.0, "a".to_string())];
        memtable
            .write(&build_key_values(memtable.schema(), 0, &rows, OpType::Put))
            .unwrap();
        let used = manager.memory_usage();
        assert!(used > 0);
        assert_eq!(used, manager.mutable_usage());

        memtable.freeze().unwrap();
        assert_eq!(0, manager.mutable_usage());
        assert_eq!(used, manager.memory_usage());

        drop(memtable);
        assert_eq!(0, manager.memory_usage());
    }

    #[test]
    fn test_min_sequence_covers_single_and_batch_writes_and_fork() {
        let memtable = new_test_memtable(true, MergeMode::LastNonNull);
        let schema = memtable.schema();
        let rows = [(1, 1.0, "a".to_string()), (2, 2.0, "b".to_string())];
        let newer = build_key_values(schema, 100, &rows, OpType::Put);
        assert_eq!(0, memtable.min_sequence());
        memtable.write(&newer).unwrap();
        assert_eq!(100, memtable.stats().min_sequence);
        assert_eq!(100, memtable.min_sequence());
        let older = build_key_values(schema, 10, &rows, OpType::Put);
        memtable.write_one(older.iter().next().unwrap()).unwrap();
        assert_eq!(10, memtable.stats().min_sequence);
        assert_eq!(10, memtable.min_sequence());
        assert_eq!(101, memtable.stats().max_sequence);
        let fork = memtable.fork(2, schema);
        assert!(fork.is_empty());
        assert_eq!(0, fork.min_sequence());
        fork.write(&newer).unwrap();
        assert_eq!(100, fork.stats().min_sequence);
        assert_eq!(100, fork.min_sequence());
    }

    #[test]
    fn test_write_and_iter() {
        let memtable = new_test_memtable(false, MergeMode::LastRow);
        memtable
            .write(&build_key_values(
                &memtable.region_metadata,
                0,
                &[(1, 1.0, "a".to_string())],
                OpType::Put,
            ))
            .unwrap();
        memtable
            .write(&build_key_values(
                &memtable.region_metadata,
                1,
                &[(2, 2.0, "b".to_string())],
                OpType::Put,
            ))
            .unwrap();

        let mut iter = memtable
            .ranges(None, RangesOptions::default())
            .unwrap()
            .build(None)
            .unwrap();
        let batch = iter.next().unwrap().unwrap();
        assert_eq!(2, batch.num_rows());
        assert_eq!(2, batch.fields().len());
        let ts_v = batch
            .timestamps()
            .as_any()
            .downcast_ref::<TimestampMillisecondVector>()
            .unwrap();
        assert_eq!(Value::Timestamp(Timestamp::new_millisecond(1)), ts_v.get(0));
        assert_eq!(Value::Timestamp(Timestamp::new_millisecond(2)), ts_v.get(1));
    }

    #[test]
    fn test_projection() {
        let memtable = new_test_memtable(false, MergeMode::LastRow);
        memtable
            .write(&build_key_values(
                &memtable.region_metadata,
                0,
                &[(1, 1.0, "a".to_string())],
                OpType::Put,
            ))
            .unwrap();

        let mut iter = memtable
            .ranges(None, RangesOptions::default())
            .unwrap()
            .build(None)
            .unwrap();
        let batch = iter.next().unwrap().unwrap();
        assert_eq!(1, batch.num_rows());
        assert_eq!(2, batch.fields().len());

        let ts_v = batch
            .timestamps()
            .as_any()
            .downcast_ref::<TimestampMillisecondVector>()
            .unwrap();
        assert_eq!(Value::Timestamp(Timestamp::new_millisecond(1)), ts_v.get(0));

        // Only project column 2 (f1)
        let projection = vec![2];
        let mut iter = memtable
            .ranges(Some(&projection), RangesOptions::default())
            .unwrap()
            .build(None)
            .unwrap();
        let batch = iter.next().unwrap().unwrap();

        assert_eq!(1, batch.num_rows());
        assert_eq!(1, batch.fields().len()); // only f1
        assert_eq!(2, batch.fields()[0].column_id);
    }

    #[test]
    fn test_dedup() {
        let memtable = new_test_memtable(true, MergeMode::LastRow);
        memtable
            .write(&build_key_values(
                &memtable.region_metadata,
                0,
                &[(1, 1.0, "a".to_string())],
                OpType::Put,
            ))
            .unwrap();
        memtable
            .write(&build_key_values(
                &memtable.region_metadata,
                1,
                &[(1, 2.0, "b".to_string())],
                OpType::Put,
            ))
            .unwrap();
        let mut iter = memtable
            .ranges(None, RangesOptions::default())
            .unwrap()
            .build(None)
            .unwrap();
        let batch = iter.next().unwrap().unwrap();

        assert_eq!(1, batch.num_rows()); // deduped to 1 row
        assert_eq!(2.0, batch.fields()[0].data.get(0).as_f64_lossy().unwrap()); // last write wins
    }

    #[test]
    fn test_write_one() {
        let memtable = new_test_memtable(false, MergeMode::LastRow);
        let kvs = build_key_values(
            &memtable.region_metadata,
            0,
            &[(1, 1.0, "a".to_string())],
            OpType::Put,
        );
        let kv = kvs.iter().next().unwrap();
        memtable.write_one(kv).unwrap();

        let mut iter = memtable
            .ranges(None, RangesOptions::default())
            .unwrap()
            .build(None)
            .unwrap();
        let batch = iter.next().unwrap().unwrap();
        assert_eq!(1, batch.num_rows());
    }

    #[tokio::test]
    async fn test_single_range() {
        let memtable = new_test_memtable(true, MergeMode::LastRow);
        let kvs = build_key_values(
            &memtable.region_metadata,
            0,
            &[(1, 1.0, "a".to_string())],
            OpType::Put,
        );
        memtable.write_one(kvs.iter().next().unwrap()).unwrap();

        let kvs = build_key_values(
            &memtable.region_metadata,
            1,
            &[(1, 2.0, "b".to_string())],
            OpType::Put,
        );
        memtable.write_one(kvs.iter().next().unwrap()).unwrap();
        memtable.freeze().unwrap();

        let ranges = memtable.ranges(None, RangesOptions::default()).unwrap();
        assert_eq!(ranges.ranges.len(), 1);
        let range = ranges.ranges.into_values().next().unwrap();
        let mut reader = range.context.builder.build(None).unwrap();

        let mut num_rows = 0;
        while let Some(b) = reader.next().transpose().unwrap() {
            num_rows += b.num_rows();
            assert_eq!(b.fields()[1].data.get(0).as_string(), Some("b".to_string()));
        }
        assert_eq!(num_rows, 1);
    }

    #[test]
    fn test_write_bulk() {
        let memtable = new_test_memtable(false, MergeMode::LastRow);
        let arrow_schema = memtable.schema().schema.arrow_schema().clone();
        let arrays = vec![
            Arc::new(TimestampMillisecondArray::from(vec![1, 2])) as ArrayRef,
            Arc::new(Float64Array::from(vec![1.0, 2.0])) as ArrayRef,
            Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
        ];
        let rb = DfRecordBatch::try_new(arrow_schema, arrays).unwrap();

        let part = BulkPart {
            batch: rb,
            sequence: 1,
            min_sequence: 1,
            min_timestamp: 1,
            max_timestamp: 2,
            timestamp_index: 0,
            raw_data: None,
        };
        memtable.write_bulk(part).unwrap();

        let mut iter = memtable
            .ranges(None, RangesOptions::default())
            .unwrap()
            .build(None)
            .unwrap();
        let batch = iter.next().unwrap().unwrap();
        assert_eq!(2, batch.num_rows());

        let stats = memtable.stats();
        assert_eq!(1, stats.max_sequence);
        assert_eq!(2, stats.num_rows);
        assert_eq!(
            Some((Timestamp::new_millisecond(1), Timestamp::new_millisecond(2))),
            stats.time_range
        );

        let kvs = build_key_values(
            &memtable.region_metadata,
            2,
            &[(3, 3.0, "c".to_string())],
            OpType::Put,
        );
        memtable.write(&kvs).unwrap();
        let mut iter = memtable
            .ranges(None, RangesOptions::default())
            .unwrap()
            .build(None)
            .unwrap();
        let batch = iter.next().unwrap().unwrap();
        assert_eq!(3, batch.num_rows());
        assert_eq!(
            vec![1, 2, 3],
            batch
                .timestamps()
                .as_any()
                .downcast_ref::<TimestampMillisecondVector>()
                .unwrap()
                .iter_data()
                .map(|t| { t.unwrap().0.value() })
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_is_empty() {
        let memtable = new_test_memtable(false, MergeMode::LastRow);
        assert!(memtable.is_empty());

        memtable
            .write(&build_key_values(
                &memtable.region_metadata,
                0,
                &[(1, 1.0, "a".to_string())],
                OpType::Put,
            ))
            .unwrap();
        assert!(!memtable.is_empty());
    }

    #[test]
    fn test_stats() {
        let memtable = new_test_memtable(false, MergeMode::LastRow);
        let stats = memtable.stats();
        assert_eq!(0, stats.num_rows);
        assert!(stats.time_range.is_none());

        memtable
            .write(&build_key_values(
                &memtable.region_metadata,
                0,
                &[(1, 1.0, "a".to_string())],
                OpType::Put,
            ))
            .unwrap();
        let stats = memtable.stats();
        assert_eq!(1, stats.num_rows);
        assert!(stats.time_range.is_some());
    }

    #[test]
    fn test_fork() {
        let memtable = new_test_memtable(false, MergeMode::LastRow);
        memtable
            .write(&build_key_values(
                &memtable.region_metadata,
                0,
                &[(1, 1.0, "a".to_string())],
                OpType::Put,
            ))
            .unwrap();

        let forked = memtable.fork(2, &memtable.region_metadata);
        assert!(forked.is_empty());
    }

    #[test]
    fn test_sequence_filter() {
        let memtable = new_test_memtable(false, MergeMode::LastRow);
        memtable
            .write(&build_key_values(
                &memtable.region_metadata,
                0,
                &[(1, 1.0, "a".to_string())],
                OpType::Put,
            ))
            .unwrap();
        memtable
            .write(&build_key_values(
                &memtable.region_metadata,
                1,
                &[(2, 2.0, "b".to_string())],
                OpType::Put,
            ))
            .unwrap();

        // Filter with sequence 0 should only return first write
        let mut iter = memtable
            .ranges(
                None,
                RangesOptions {
                    sequence: Some(SequenceRange::LtEq { max: 0 }),
                    ..Default::default()
                },
            )
            .unwrap()
            .build(None)
            .unwrap();
        let batch = iter.next().unwrap().unwrap();
        assert_eq!(1, batch.num_rows());
        assert_eq!(1.0, batch.fields()[0].data.get(0).as_f64_lossy().unwrap());
    }

    fn rb_with_large_string(
        ts: i64,
        string_len: i32,
        region_meta: &RegionMetadataRef,
    ) -> RecordBatch {
        let schema = region_meta.schema.arrow_schema().clone();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from_iter_values(
                    ["a".repeat(string_len as usize).clone()].into_iter(),
                )) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    [ts].into_iter(),
                )) as ArrayRef,
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_write_read_large_string() {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(123, 456));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("k0", ConcreteDataType::string_datatype(), false),
                semantic_type: SemanticType::Field,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .primary_key(vec![]);
        let region_meta = Arc::new(builder.build().unwrap());
        let memtable =
            SimpleBulkMemtable::new(0, region_meta.clone(), None, true, MergeMode::LastRow);
        memtable
            .write_bulk(BulkPart {
                batch: rb_with_large_string(0, i32::MAX, &region_meta),
                max_timestamp: 0,
                min_timestamp: 0,
                sequence: 0,
                min_sequence: 0,
                timestamp_index: 1,
                raw_data: None,
            })
            .unwrap();

        memtable.freeze().unwrap();
        memtable
            .write_bulk(BulkPart {
                batch: rb_with_large_string(1, 3, &region_meta),
                max_timestamp: 1,
                min_timestamp: 1,
                sequence: 1,
                min_sequence: 1,
                timestamp_index: 1,
                raw_data: None,
            })
            .unwrap();
        let MemtableRanges { ranges, .. } =
            memtable.ranges(None, RangesOptions::default()).unwrap();
        let mut rows = 0;
        for range in ranges.into_values() {
            let iter = range.build_iter().unwrap();
            for batch in iter {
                rows += batch.unwrap().num_rows();
            }
        }
        assert_eq!(rows, 2);
    }

    #[test]
    fn test_build_record_batch_iter_from_memtable() {
        let memtable = new_test_memtable(false, MergeMode::LastRow);

        let kvs = build_key_values(
            &memtable.region_metadata,
            0,
            &[(1, 1.0, "a".to_string()), (2, 2.0, "b".to_string())],
            OpType::Put,
        );
        memtable.write(&kvs).unwrap();

        let read_column_ids: Vec<ColumnId> = memtable
            .region_metadata
            .column_metadatas
            .iter()
            .map(|c| c.column_id)
            .collect();
        let ranges = memtable
            .ranges(Some(&read_column_ids), RangesOptions::default())
            .unwrap();
        assert!(!ranges.ranges.is_empty());

        let mut total_rows = 0;
        for range in ranges.ranges.into_values() {
            let mut iter = range.build_record_batch_iter(None, None).unwrap();
            while let Some(rb) = iter.next().transpose().unwrap() {
                total_rows += rb.num_rows();
                let schema = rb.schema();
                let column_names: Vec<_> =
                    schema.fields().iter().map(|f| f.name().as_str()).collect();
                assert_eq!(
                    column_names,
                    vec!["f1", "f2", "ts", "__primary_key", "__sequence", "__op_type"]
                );
            }
        }
        assert_eq!(2, total_rows);
    }

    #[test]
    fn test_ranges_uses_batch_time_bounds_and_respects_dedup() {
        use partition::expr::col as partition_col;
        use store_api::metadata::RegionMetadataBuilder;

        let base_meta = new_test_memtable(false, MergeMode::LastRow)
            .region_metadata
            .clone();
        let mut builder = RegionMetadataBuilder::from_existing((*base_meta).clone());
        let part_expr = partition_col("ts")
            .lt(Value::Timestamp(Timestamp::new_millisecond(100)))
            .as_json_str()
            .unwrap();
        builder.partition_expr_json(Some(part_expr));
        let partitioned_meta = Arc::new(builder.build().unwrap());

        let append_mem =
            SimpleBulkMemtable::new(1, partitioned_meta.clone(), None, false, MergeMode::LastRow);
        append_mem
            .write(&build_key_values(
                &partitioned_meta,
                0,
                &[(10, 1.0, "a".to_string()), (200, 2.0, "b".to_string())],
                OpType::Put,
            ))
            .unwrap();
        // Simulate a concurrent writer that appended ts = 200 to `series` before
        // `update_stats` widened the atomic min/max timestamps from [10, 10].
        append_mem.min_timestamp.store(10, Ordering::Relaxed);
        append_mem.max_timestamp.store(10, Ordering::Relaxed);

        let predicate =
            crate::read::scan_region::PredicateGroup::new(&partitioned_meta, &[]).unwrap();
        let ranges = append_mem
            .ranges(None, RangesOptions::default().with_predicate(predicate))
            .unwrap();
        let range = &ranges.ranges[&0];
        assert!(range.has_fixed_rows());
        assert_eq!(
            range.captured_time_range(),
            Some((
                Timestamp::new_millisecond(10),
                Timestamp::new_millisecond(200)
            ))
        );
        assert!(!range.matches_region_partition());

        // Under dedup = true, `has_fixed_rows` must stay false while `captured_time_range`
        // still bounds the materialized batch.
        let dedup_mem =
            SimpleBulkMemtable::new(2, partitioned_meta.clone(), None, true, MergeMode::LastRow);
        dedup_mem
            .write(&build_key_values(
                &partitioned_meta,
                0,
                &[(10, 1.0, "a".to_string()), (200, 2.0, "b".to_string())],
                OpType::Put,
            ))
            .unwrap();
        let dedup_ranges = dedup_mem.ranges(None, RangesOptions::default()).unwrap();
        let dedup_range = &dedup_ranges.ranges[&0];
        assert!(!dedup_range.has_fixed_rows());
        assert_eq!(
            dedup_range.captured_time_range(),
            Some((
                Timestamp::new_millisecond(10),
                Timestamp::new_millisecond(200)
            ))
        );
    }
}
