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

use std::collections::VecDeque;
use std::time::Instant;

use datatypes::arrow::array::BooleanArray;
use datatypes::arrow::record_batch::RecordBatch;
use mito_codec::row_converter::PrimaryKeyFilter;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use snafu::ResultExt;
use store_api::storage::SequenceRange;

use crate::error::{self, ComputeArrowSnafu, DecodeArrowRowGroupSnafu, DecodeSnafu};
use crate::memtable::bulk::context::{BulkIterContext, BulkIterContextRef};
use crate::memtable::bulk::part::ParquetBulkPart;
use crate::memtable::bulk::row_group_reader::MemtableRowGroupReaderBuilder;
use crate::memtable::{MemScanMetrics, MemScanMetricsData};
use crate::metrics::{READ_ROWS_TOTAL, READ_STAGE_ELAPSED};
use crate::series_index::samples::reader::NarthexBlocks;
use crate::sst::parquet::file_range::TagDecodeState;
use crate::sst::parquet::flat_format::{primary_key_column_index, sequence_column_index};
use crate::sst::parquet::prefilter::{CachedPrimaryKeyFilter, prefilter_flat_batch_by_primary_key};

/// Iterator for reading an encoded Parquet bulk part.
/// Narthex parts are dispatched by `EncodedBulkPart::read` through their sample
/// decoder and [`BulkPartBatchIter`] instead.
pub struct ParquetBulkPartIter {
    context: BulkIterContextRef,
    row_groups_to_read: VecDeque<usize>,
    current_reader: Option<ParquetRecordBatchReader>,
    builder: MemtableRowGroupReaderBuilder,
    /// Sequence number filter.
    sequence: Option<SequenceRange>,
    /// Cached skip_fields for current row group.
    current_skip_fields: bool,
    /// Primary key filter for prefiltering before convert_batch.
    pk_filter: Option<CachedPrimaryKeyFilter>,
    /// Metrics for this iterator.
    metrics: MemScanMetricsData,
    /// Optional memory scan metrics to report to.
    mem_scan_metrics: Option<MemScanMetrics>,
}

impl ParquetBulkPartIter {
    /// Creates an iterator for an encoded Parquet bulk part.
    pub fn try_new(
        part: &ParquetBulkPart,
        series_count: usize,
        context: BulkIterContextRef,
        mut row_groups_to_read: VecDeque<usize>,
        sequence: Option<SequenceRange>,
        mem_scan_metrics: Option<MemScanMetrics>,
    ) -> error::Result<Self> {
        let parquet_meta = part.metadata.clone();
        let data = part.data.clone();

        // TODO(fys): Nested projection pushdown to the memtable layer is not supported yet.
        let root_indices = context
            .read_format()
            .parquet_read_columns()
            .root_indices_iter();
        let projection_mask =
            ProjectionMask::roots(parquet_meta.file_metadata().schema_descr(), root_indices);
        let builder =
            MemtableRowGroupReaderBuilder::try_new(&context, projection_mask, parquet_meta, data)?;

        // Build PK filter if applicable (flat format with dictionary-encoded PKs).
        let pk_filter = context.build_pk_filter();

        let (init_reader, current_skip_fields) = match row_groups_to_read.pop_front() {
            Some(first_row_group) => {
                let skip_fields = context.pre_filter_mode().skip_fields();
                let reader = builder.build_row_group_reader(first_row_group, None)?;
                (Some(reader), skip_fields)
            }
            None => (None, false),
        };

        Ok(Self {
            context,
            row_groups_to_read,
            current_reader: init_reader,
            builder,
            sequence,
            current_skip_fields,
            pk_filter,
            metrics: MemScanMetricsData {
                total_series: series_count,
                ..Default::default()
            },
            mem_scan_metrics,
        })
    }

    fn report_mem_scan_metrics(&mut self) {
        if let Some(mem_scan_metrics) = self.mem_scan_metrics.take() {
            mem_scan_metrics.merge_inner(&self.metrics);
        }
    }

    /// Fetches next non-empty record batch.
    pub(crate) fn next_record_batch(&mut self) -> error::Result<Option<RecordBatch>> {
        let start = Instant::now();

        let Some(current) = &mut self.current_reader else {
            // All row group exhausted.
            self.metrics.scan_cost += start.elapsed();
            return Ok(None);
        };

        for batch in current {
            let batch = batch.context(DecodeArrowRowGroupSnafu)?;
            if let Some(batch) = apply_combined_filters(
                &self.context,
                &self.sequence,
                batch,
                self.current_skip_fields,
                self.pk_filter
                    .as_mut()
                    .map(|f| f as &mut dyn PrimaryKeyFilter),
                &mut self.metrics,
            )? {
                // Update metrics
                self.metrics.num_batches += 1;
                self.metrics.num_rows += batch.num_rows();
                self.metrics.scan_cost += start.elapsed();
                return Ok(Some(batch));
            }
        }

        // Previous row group exhausted, read next row group
        while let Some(next_row_group) = self.row_groups_to_read.pop_front() {
            // Compute skip_fields for this row group
            self.current_skip_fields = self.context.pre_filter_mode().skip_fields();

            let next_reader = self.builder.build_row_group_reader(next_row_group, None)?;
            let current = self.current_reader.insert(next_reader);

            for batch in current {
                let batch = batch.context(DecodeArrowRowGroupSnafu)?;
                if let Some(batch) = apply_combined_filters(
                    &self.context,
                    &self.sequence,
                    batch,
                    self.current_skip_fields,
                    self.pk_filter
                        .as_mut()
                        .map(|f| f as &mut dyn PrimaryKeyFilter),
                    &mut self.metrics,
                )? {
                    // Update metrics
                    self.metrics.num_batches += 1;
                    self.metrics.num_rows += batch.num_rows();
                    self.metrics.scan_cost += start.elapsed();
                    return Ok(Some(batch));
                }
            }
        }

        self.metrics.scan_cost += start.elapsed();
        Ok(None)
    }
}

impl Iterator for ParquetBulkPartIter {
    type Item = error::Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let result = self.next_record_batch().transpose();

        // Report metrics when iteration is complete
        if result.is_none() {
            self.report_mem_scan_metrics();
        }

        result
    }
}

impl Drop for ParquetBulkPartIter {
    fn drop(&mut self) {
        common_telemetry::debug!(
            "ParquetBulkPartIter region: {}, metrics: total_series={}, num_rows={}, num_batches={}, scan_cost={:?}, prefilter_cost={:?}, prefilter_rows_filtered={}",
            self.context.region_id(),
            self.metrics.total_series,
            self.metrics.num_rows,
            self.metrics.num_batches,
            self.metrics.scan_cost,
            self.metrics.prefilter_cost,
            self.metrics.prefilter_rows_filtered
        );

        // Report MemScanMetrics if not already reported
        self.report_mem_scan_metrics();

        READ_ROWS_TOTAL
            .with_label_values(&["bulk_memtable"])
            .inc_by(self.metrics.num_rows as u64);
        READ_STAGE_ELAPSED
            .with_label_values(&["scan_memtable"])
            .observe(self.metrics.scan_cost.as_secs_f64());
    }
}

/// Batches read by [BulkPartBatchIter].
pub(crate) enum BatchSource {
    /// Batches already in memory.
    Batches(VecDeque<RecordBatch>),
    /// Blocks of one series each, decoded only if their primary key passes the filter.
    Narthex(NarthexBlocks),
}

/// Iterator for reading record batches from a bulk part.
///
/// Iterates through one or more RecordBatches, applying filters and projections.
pub struct BulkPartBatchIter {
    source: BatchSource,
    /// Iterator context for filtering and projection.
    context: BulkIterContextRef,
    /// Sequence number filter.
    sequence: Option<SequenceRange>,
    /// Primary key filter for prefiltering before convert_batch.
    pk_filter: Option<CachedPrimaryKeyFilter>,
    /// Metrics for this iterator.
    metrics: MemScanMetricsData,
    /// Optional memory scan metrics to report to.
    mem_scan_metrics: Option<MemScanMetrics>,
}

impl BulkPartBatchIter {
    /// Creates a new [BulkPartBatchIter] from multiple RecordBatches.
    pub fn new(
        batches: Vec<RecordBatch>,
        context: BulkIterContextRef,
        sequence: Option<SequenceRange>,
        series_count: usize,
        mem_scan_metrics: Option<MemScanMetrics>,
    ) -> Self {
        Self::with_source(
            BatchSource::Batches(VecDeque::from(batches)),
            context,
            sequence,
            series_count,
            mem_scan_metrics,
        )
    }

    /// Creates a new [BulkPartBatchIter] reading from `source`.
    pub(crate) fn with_source(
        source: BatchSource,
        context: BulkIterContextRef,
        sequence: Option<SequenceRange>,
        series_count: usize,
        mem_scan_metrics: Option<MemScanMetrics>,
    ) -> Self {
        let pk_filter = context.build_pk_filter();

        Self {
            source,
            context,
            sequence,
            pk_filter,
            metrics: MemScanMetricsData {
                total_series: series_count,
                ..Default::default()
            },
            mem_scan_metrics,
        }
    }

    /// Creates a new [BulkPartBatchIter] from a single RecordBatch.
    pub fn from_single(
        record_batch: RecordBatch,
        context: BulkIterContextRef,
        sequence: Option<SequenceRange>,
        series_count: usize,
        mem_scan_metrics: Option<MemScanMetrics>,
    ) -> Self {
        Self::new(
            vec![record_batch],
            context,
            sequence,
            series_count,
            mem_scan_metrics,
        )
    }

    fn report_mem_scan_metrics(&mut self) {
        if let Some(mem_scan_metrics) = self.mem_scan_metrics.take() {
            mem_scan_metrics.merge_inner(&self.metrics);
        }
    }

    /// Applies projection to the RecordBatch if needed.
    fn apply_projection(&self, record_batch: RecordBatch) -> error::Result<RecordBatch> {
        let projection_indices = self
            .context
            .read_format()
            .parquet_read_columns()
            .root_indices();
        if projection_indices.len() == record_batch.num_columns() {
            return Ok(record_batch);
        }

        record_batch
            .project(projection_indices)
            .context(ComputeArrowSnafu)
    }

    /// Pulls the next batch from the source. Narthex batches already passed the primary
    /// key filter, so `process_batch` must not prefilter them again.
    fn next_source_batch(&mut self) -> Option<error::Result<RecordBatch>> {
        match &mut self.source {
            BatchSource::Batches(batches) => batches.pop_front().map(Ok),
            BatchSource::Narthex(blocks) => {
                let found = match self.pk_filter.as_mut() {
                    None => blocks.seek(&mut |_, _| Ok(true)),
                    Some(pk_filter) => {
                        let start = Instant::now();
                        let mut filtered = 0;
                        let found = blocks.seek(&mut |key, rows| {
                            let matched = pk_filter.matches(key).context(DecodeSnafu)?;
                            if !matched {
                                filtered += rows;
                            }
                            Ok(matched)
                        });
                        // `process_batch` never runs for the skipped blocks, so their cost
                        // belongs to the scan as well as to the prefilter.
                        let elapsed = start.elapsed();
                        self.metrics.prefilter_cost += elapsed;
                        self.metrics.scan_cost += elapsed;
                        self.metrics.prefilter_rows_filtered += filtered;
                        found
                    }
                };
                match found {
                    Ok(true) => Some(blocks.decode()),
                    Ok(false) => None,
                    Err(e) => Some(Err(e)),
                }
            }
        }
    }

    fn process_batch(&mut self, record_batch: RecordBatch) -> error::Result<Option<RecordBatch>> {
        let start = Instant::now();

        // Apply projection first.
        let projected_batch = self.apply_projection(record_batch)?;

        // Apply combined filtering (both predicate and sequence filters)
        let skip_fields = self.context.pre_filter_mode().skip_fields();
        let pk_filter = match self.source {
            BatchSource::Batches(_) => self.pk_filter.as_mut(),
            BatchSource::Narthex(_) => None,
        };

        let Some(filtered_batch) = apply_combined_filters(
            &self.context,
            &self.sequence,
            projected_batch,
            skip_fields,
            pk_filter.map(|f| f as &mut dyn PrimaryKeyFilter),
            &mut self.metrics,
        )?
        else {
            self.metrics.scan_cost += start.elapsed();
            return Ok(None);
        };

        // Update metrics
        self.metrics.num_batches += 1;
        self.metrics.num_rows += filtered_batch.num_rows();
        self.metrics.scan_cost += start.elapsed();

        Ok(Some(filtered_batch))
    }
}

impl Iterator for BulkPartBatchIter {
    type Item = error::Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        // Process batches until we find a non-empty one or run out
        while let Some(batch) = self.next_source_batch() {
            match batch.and_then(|batch| self.process_batch(batch)) {
                Ok(Some(result)) => return Some(Ok(result)),
                Ok(None) => continue, // This batch was filtered out, try next
                // Metrics are reported on exhaustion or drop, so batches read after an
                // error are still counted.
                Err(e) => return Some(Err(e)),
            }
        }

        // No more batches
        self.report_mem_scan_metrics();
        None
    }
}

impl Drop for BulkPartBatchIter {
    fn drop(&mut self) {
        common_telemetry::debug!(
            "BulkPartBatchIter region: {}, metrics: total_series={}, num_rows={}, num_batches={}, scan_cost={:?}, prefilter_cost={:?}, prefilter_rows_filtered={}",
            self.context.region_id(),
            self.metrics.total_series,
            self.metrics.num_rows,
            self.metrics.num_batches,
            self.metrics.scan_cost,
            self.metrics.prefilter_cost,
            self.metrics.prefilter_rows_filtered
        );

        // Report MemScanMetrics if not already reported
        self.report_mem_scan_metrics();

        READ_ROWS_TOTAL
            .with_label_values(&["bulk_memtable"])
            .inc_by(self.metrics.num_rows as u64);
        READ_STAGE_ELAPSED
            .with_label_values(&["scan_memtable"])
            .observe(self.metrics.scan_cost.as_secs_f64());
    }
}

/// Applies both predicate filtering and sequence filtering in a single pass.
/// Returns None if the filtered batch is empty.
///
/// # Panics
/// Panics if the format is not flat.
fn apply_combined_filters(
    context: &BulkIterContext,
    sequence: &Option<SequenceRange>,
    record_batch: RecordBatch,
    skip_fields: bool,
    pk_filter: Option<&mut dyn PrimaryKeyFilter>,
    metrics: &mut MemScanMetricsData,
) -> error::Result<Option<RecordBatch>> {
    // Apply PK prefilter on raw batch before convert_batch to reduce conversion overhead.
    let record_batch = if let Some(pk_filter) = pk_filter {
        let rows_before = record_batch.num_rows();
        let prefilter_start = Instant::now();
        let pk_col_idx = primary_key_column_index(record_batch.num_columns());
        match prefilter_flat_batch_by_primary_key(record_batch, pk_col_idx, pk_filter)? {
            Some(batch) => {
                metrics.prefilter_cost += prefilter_start.elapsed();
                metrics.prefilter_rows_filtered += rows_before - batch.num_rows();
                batch
            }
            None => {
                metrics.prefilter_cost += prefilter_start.elapsed();
                metrics.prefilter_rows_filtered += rows_before;
                return Ok(None);
            }
        }
    } else {
        record_batch
    };

    // Converts the format to the flat format.
    let record_batch = context.read_format().convert_batch(record_batch, None)?;

    let num_rows = record_batch.num_rows();
    let mut combined_filter = None;
    let mut tag_decode_state = TagDecodeState::new();

    // Apply predicate filters using the shared method.
    if !context.base.filters.is_empty() {
        let predicate_mask = context.base.compute_filter_mask_flat(
            &record_batch,
            skip_fields,
            false,
            &mut tag_decode_state,
        )?;
        // If predicate filters out the entire batch, return None early
        let Some(mask) = predicate_mask else {
            return Ok(None);
        };
        combined_filter = Some(BooleanArray::from(mask));
    }

    // Filters rows by the given `sequence`. Only preserves rows with sequence less than or equal to `sequence`.
    if let Some(sequence) = sequence {
        let sequence_column =
            record_batch.column(sequence_column_index(record_batch.num_columns()));
        let sequence_filter = sequence
            .filter(&sequence_column)
            .context(ComputeArrowSnafu)?;
        // Combine with existing filter using AND operation
        combined_filter = match combined_filter {
            None => Some(sequence_filter),
            Some(existing_filter) => {
                let and_result = datatypes::arrow::compute::and(&existing_filter, &sequence_filter)
                    .context(ComputeArrowSnafu)?;
                Some(and_result)
            }
        };
    }

    // Apply the combined filter if any filters were applied
    let Some(filter_array) = combined_filter else {
        // No filters applied, return original batch
        return Ok(Some(record_batch));
    };
    let select_count = filter_array.true_count();
    if select_count == 0 {
        return Ok(None);
    }
    if select_count == num_rows {
        return Ok(Some(record_batch));
    }
    let filtered_batch =
        datatypes::arrow::compute::filter_record_batch(&record_batch, &filter_array)
            .context(ComputeArrowSnafu)?;

    Ok(Some(filtered_batch))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::SemanticType;
    use datafusion_expr::{col, lit};
    use datatypes::arrow::array::{
        ArrayRef, BinaryArray, DictionaryArray, Int64Array, StringArray, UInt8Array, UInt32Array,
        UInt64Array,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Schema};
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::RegionId;
    use table::predicate::Predicate;

    use super::*;
    use crate::memtable::bulk::context::BulkIterContext;
    use crate::test_util::sst_util::new_primary_key;

    #[test]
    fn test_bulk_part_batch_iter() {
        // Create a simple schema
        let schema = Arc::new(Schema::new(vec![
            Field::new("key1", DataType::Utf8, false),
            Field::new("field1", DataType::Int64, false),
            Field::new(
                "timestamp",
                DataType::Timestamp(datatypes::arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "__primary_key",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Binary)),
                false,
            ),
            Field::new("__sequence", DataType::UInt64, false),
            Field::new("__op_type", DataType::UInt8, false),
        ]));

        // Create test data
        let key1 = Arc::new(StringArray::from_iter_values(["key1", "key2", "key3"]));
        let field1 = Arc::new(Int64Array::from(vec![11, 12, 13]));
        let timestamp = Arc::new(datatypes::arrow::array::TimestampMillisecondArray::from(
            vec![1000, 2000, 3000],
        ));

        // Create primary key dictionary array with properly encoded PKs
        use datatypes::arrow::array::{BinaryArray, DictionaryArray, UInt32Array};
        let pk1 = new_primary_key(&["key1"]);
        let pk2 = new_primary_key(&["key2"]);
        let pk3 = new_primary_key(&["key3"]);
        let values = Arc::new(BinaryArray::from_iter_values([
            pk1.as_slice(),
            pk2.as_slice(),
            pk3.as_slice(),
        ]));
        let keys = UInt32Array::from(vec![0, 1, 2]);
        let primary_key = Arc::new(DictionaryArray::new(keys, values));

        let sequence = Arc::new(UInt64Array::from(vec![1, 2, 3]));
        let op_type = Arc::new(UInt8Array::from(vec![1, 1, 1])); // PUT operations

        let record_batch = RecordBatch::try_new(
            schema,
            vec![
                key1,
                field1,
                timestamp,
                primary_key.clone(),
                sequence,
                op_type,
            ],
        )
        .unwrap();

        // Create a minimal region metadata for testing
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "key1",
                    ConcreteDataType::string_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "field1",
                    ConcreteDataType::int64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "timestamp",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .primary_key(vec![0]);

        let region_metadata = builder.build().unwrap();

        // Create context
        let context = Arc::new(
            BulkIterContext::new(
                Arc::new(region_metadata.clone()),
                None, // No projection
                None, // No predicate
                false,
                crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
            )
            .unwrap(),
        );
        // Iterates all rows.
        let iter =
            BulkPartBatchIter::from_single(record_batch.clone(), context.clone(), None, 0, None);
        let result: Vec<_> = iter.map(|rb| rb.unwrap()).collect();
        assert_eq!(1, result.len());
        assert_eq!(3, result[0].num_rows());
        assert_eq!(6, result[0].num_columns(),);

        // Creates iter with sequence filter (only include sequences <= 2)
        let iter = BulkPartBatchIter::from_single(
            record_batch.clone(),
            context,
            Some(SequenceRange::LtEq { max: 2 }),
            0,
            None,
        );
        let result: Vec<_> = iter.map(|rb| rb.unwrap()).collect();
        assert_eq!(1, result.len());
        let expect_sequence = Arc::new(UInt64Array::from(vec![1, 2])) as ArrayRef;
        assert_eq!(
            &expect_sequence,
            result[0].column(result[0].num_columns() - 2)
        );
        assert_eq!(6, result[0].num_columns());

        let context = Arc::new(
            BulkIterContext::new(
                Arc::new(region_metadata),
                Some(&[0, 2]),
                Some(Predicate::new(vec![col("key1").eq(lit("key2"))])),
                false,
                crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
            )
            .unwrap(),
        );
        // Creates iter with projection and predicate.
        let iter =
            BulkPartBatchIter::from_single(record_batch.clone(), context.clone(), None, 0, None);
        let result: Vec<_> = iter.map(|rb| rb.unwrap()).collect();
        assert_eq!(1, result.len());
        assert_eq!(1, result[0].num_rows());
        assert_eq!(5, result[0].num_columns());
        let expect_sequence = Arc::new(UInt64Array::from(vec![2])) as ArrayRef;
        assert_eq!(
            &expect_sequence,
            result[0].column(result[0].num_columns() - 2)
        );
    }

    #[test]
    fn test_bulk_part_batch_iter_multiple_batches() {
        // Create a simple schema
        let schema = Arc::new(Schema::new(vec![
            Field::new("key1", DataType::Utf8, false),
            Field::new("field1", DataType::Int64, false),
            Field::new(
                "timestamp",
                DataType::Timestamp(datatypes::arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "__primary_key",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Binary)),
                false,
            ),
            Field::new("__sequence", DataType::UInt64, false),
            Field::new("__op_type", DataType::UInt8, false),
        ]));

        // Create first batch with 2 rows
        let pk1 = new_primary_key(&["key1"]);
        let pk2 = new_primary_key(&["key2"]);
        let key1_1 = Arc::new(StringArray::from_iter_values(["key1", "key2"]));
        let field1_1 = Arc::new(Int64Array::from(vec![11, 12]));
        let timestamp_1 = Arc::new(datatypes::arrow::array::TimestampMillisecondArray::from(
            vec![1000, 2000],
        ));
        let values_1 = Arc::new(BinaryArray::from_iter_values([
            pk1.as_slice(),
            pk2.as_slice(),
        ]));
        let keys_1 = UInt32Array::from(vec![0, 1]);
        let primary_key_1 = Arc::new(DictionaryArray::new(keys_1, values_1));
        let sequence_1 = Arc::new(UInt64Array::from(vec![1, 2]));
        let op_type_1 = Arc::new(UInt8Array::from(vec![1, 1]));

        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                key1_1,
                field1_1,
                timestamp_1,
                primary_key_1,
                sequence_1,
                op_type_1,
            ],
        )
        .unwrap();

        // Create second batch with 3 rows
        let pk3 = new_primary_key(&["key3"]);
        let pk4 = new_primary_key(&["key4"]);
        let pk5 = new_primary_key(&["key5"]);
        let key1_2 = Arc::new(StringArray::from_iter_values(["key3", "key4", "key5"]));
        let field1_2 = Arc::new(Int64Array::from(vec![13, 14, 15]));
        let timestamp_2 = Arc::new(datatypes::arrow::array::TimestampMillisecondArray::from(
            vec![3000, 4000, 5000],
        ));
        let values_2 = Arc::new(BinaryArray::from_iter_values([
            pk3.as_slice(),
            pk4.as_slice(),
            pk5.as_slice(),
        ]));
        let keys_2 = UInt32Array::from(vec![0, 1, 2]);
        let primary_key_2 = Arc::new(DictionaryArray::new(keys_2, values_2));
        let sequence_2 = Arc::new(UInt64Array::from(vec![3, 4, 5]));
        let op_type_2 = Arc::new(UInt8Array::from(vec![1, 1, 1]));

        let batch2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                key1_2,
                field1_2,
                timestamp_2,
                primary_key_2,
                sequence_2,
                op_type_2,
            ],
        )
        .unwrap();

        // Create region metadata
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "key1",
                    ConcreteDataType::string_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "field1",
                    ConcreteDataType::int64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "timestamp",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .primary_key(vec![0]);

        let region_metadata = builder.build().unwrap();

        // Create context
        let context = Arc::new(
            BulkIterContext::new(
                Arc::new(region_metadata),
                None, // No projection
                None, // No predicate
                false,
                1,
            )
            .unwrap(),
        );

        // Create iterator with multiple batches
        let expect_batches = vec![batch1, batch2];
        let iter = BulkPartBatchIter::new(expect_batches.clone(), context.clone(), None, 0, None);

        // Existing valid Arrow batches retain their boundaries even when the merge hint is lower.
        let result: Vec<_> = iter.map(|rb| rb.unwrap()).collect();
        assert_eq!(expect_batches, result);
    }
}
