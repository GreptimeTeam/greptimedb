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

use std::ops::Range;
use std::result::Result as StdResult;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use api::v1::OpType;
use bytes::Bytes;
use common_datasource::file_format::parquet::LazyParquetFileReader;
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datatypes::arrow::array::{Array, AsArray};
use datatypes::arrow::datatypes::{DataType, UInt64Type};
use futures::future::BoxFuture;
use futures::{FutureExt, TryStreamExt};
use object_store::ObjectStore;
use object_store::util::is_object_storage;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::MetadataFetch;
use parquet::arrow::{ParquetRecordBatchStreamBuilder, ProjectionMask, parquet_to_arrow_schema};
use parquet::basic::{ConvertedType, LogicalType, TimeUnit as ParquetTimeUnit, Type};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{
    KeyValue, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData,
};
use parquet::file::statistics::Statistics;
use parquet::schema::types::SchemaDescriptor;
use snafu::{IntoError as _, OptionExt, ResultExt, ensure};
use store_api::metadata::{ColumnMetadata, RegionMetadata};
use store_api::storage::SequenceNumber;
use store_api::storage::consts::{
    OP_TYPE_COLUMN_NAME, PRIMARY_KEY_COLUMN_NAME, SEQUENCE_COLUMN_NAME,
};

use crate::error::{self, Result};
use crate::region::options::MergeMode;
use crate::sst::file::FileTimeRange;
use crate::sst::parquet::reader::MetadataCacheMetrics;

/// Presence certifies at most one physical row per (primary key, timestamp).
/// The value has no meaning. Any new claim must use a different key.
pub const DEDUPED_SST_KEY: &str = "greptimedb.deduped";

/// Whether the footer carries a writer's deduplication claim.
pub fn has_deduped_sst_marker(metadata: &ParquetMetaData) -> bool {
    metadata
        .file_metadata()
        .key_value_metadata()
        .is_some_and(|entries| entries.iter().any(|entry| entry.key == DEDUPED_SST_KEY))
}

/// The estimated size of the footer and metadata need to read from the end of parquet file.
const DEFAULT_PREFETCH_SIZE: u64 = 64 * 1024;
/// Maximum read-ahead beyond the bytes saved by reusing the cached suffix.
const MAX_EXTRA_PREFETCH_SIZE: u64 = 96 * 1024;

/// Byte ranges including read-ahead retained between Skip and Optional for a single SST scan.
/// The tail may also contain the offset index, which the Parquet reader can reuse.
#[derive(Default)]
pub(crate) struct FooterReads {
    file_size: Option<u64>,
    ranges: Vec<(Range<u64>, Bytes)>,
}

pub struct MetadataLoader<'a> {
    // An object store that supports async read
    object_store: ObjectStore,
    // The path of parquet file
    file_path: &'a str,
    // The size of parquet file
    file_size: u64,
    page_index_policy: PageIndexPolicy,
}

impl<'a> MetadataLoader<'a> {
    /// Create a new parquet metadata loader.
    pub fn new(
        object_store: ObjectStore,
        file_path: &'a str,
        file_size: u64,
    ) -> MetadataLoader<'a> {
        Self {
            object_store,
            file_path,
            file_size,
            page_index_policy: Default::default(),
        }
    }

    pub(crate) fn with_page_index_policy(&mut self, page_index_policy: PageIndexPolicy) {
        self.page_index_policy = page_index_policy;
    }

    /// Get the size of parquet file. If file_size is 0, stat the object store to get the size.
    async fn get_file_size(&self) -> Result<u64> {
        let file_size = match self.file_size {
            0 => self
                .object_store
                .stat(self.file_path)
                .await
                .context(error::OpenDalSnafu)?
                .content_length(),
            other => other,
        };
        Ok(file_size)
    }

    pub async fn load(&self, cache_metrics: &mut MetadataCacheMetrics) -> Result<ParquetMetaData> {
        self.load_with_footer(cache_metrics, None).await
    }

    pub(crate) async fn load_with_footer(
        &self,
        cache_metrics: &mut MetadataCacheMetrics,
        mut footer: Option<&mut FooterReads>,
    ) -> Result<ParquetMetaData> {
        let path = self.file_path;
        let file_size = match &mut footer {
            Some(f) => match f.file_size {
                Some(size) => size,
                None => *f.file_size.insert(self.get_file_size().await?),
            },
            None => self.get_file_size().await?,
        };
        let reader = ParquetMetaDataReader::new()
            .with_prefetch_hint(Some(DEFAULT_PREFETCH_SIZE as usize))
            // Mito uses offset indexes to translate row selections into byte ranges. It does not
            // consume Parquet column indexes, so decoding them only bloats the metadata cache.
            .with_column_index_policy(PageIndexPolicy::Skip)
            .with_offset_index_policy(self.page_index_policy);

        let num_reads = AtomicUsize::new(0);
        let bytes_read = AtomicU64::new(0);
        let replay = if self.page_index_policy == PageIndexPolicy::Optional {
            footer.take().map(std::mem::take)
        } else {
            None
        };
        let fetch = ObjectStoreFetch {
            object_store: &self.object_store,
            file_path: self.file_path,
            num_reads: &num_reads,
            bytes_read: &bytes_read,
            replay,
            capture: footer,
        };

        let metadata = reader
            .load_and_finish(fetch, file_size)
            .await
            .map_err(|e| match unbox_external_error(e) {
                Ok(os_err) => error::OpenDalSnafu {}.into_error(os_err),
                Err(parquet_err) => error::ReadParquetSnafu { path }.into_error(parquet_err),
            })?;

        cache_metrics.num_reads = num_reads.into_inner();
        cache_metrics.bytes_read = bytes_read.into_inner();

        Ok(metadata)
    }

    /// Reads the sequence column when the footer cannot bound its stored values.
    pub(crate) async fn read_max_row_sequence(
        &self,
        metadata: ParquetMetaData,
        sequence_column: usize,
    ) -> Result<SequenceNumber> {
        let metadata = ArrowReaderMetadata::try_new(Arc::new(metadata), ArrowReaderOptions::new())
            .context(error::ReadParquetSnafu {
                path: self.file_path,
            })?;
        let reader =
            LazyParquetFileReader::new(self.object_store.clone(), self.file_path.to_string(), None);
        let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, metadata);
        let projection = ProjectionMask::leaves(builder.parquet_schema(), [sequence_column]);
        let mut batches =
            builder
                .with_projection(projection)
                .build()
                .context(error::ReadParquetSnafu {
                    path: self.file_path,
                })?;
        let mut max_sequence = 0;
        while let Some(batch) = batches.try_next().await.context(error::ReadParquetSnafu {
            path: self.file_path,
        })? {
            let sequences = batch
                .column_by_name(SEQUENCE_COLUMN_NAME)
                .and_then(|column| column.as_primitive_opt::<UInt64Type>())
                .with_context(|| error::InvalidRecordBatchSnafu {
                    reason: format!("Expected a UInt64 sequence column in {}", self.file_path),
                })?;
            ensure!(
                sequences.null_count() == 0,
                error::InvalidRecordBatchSnafu {
                    reason: format!("Unexpected null sequence in {}", self.file_path),
                }
            );
            if let Some(&max) = sequences.values().iter().max() {
                max_sequence = max_sequence.max(max);
            }
        }
        Ok(max_sequence)
    }
}

/// Unpack ParquetError to get object_store::Error if possible.
fn unbox_external_error(e: ParquetError) -> StdResult<object_store::Error, ParquetError> {
    match e {
        ParquetError::External(boxed_err) => match boxed_err.downcast::<object_store::Error>() {
            Ok(os_err) => Ok(*os_err),
            Err(parquet_error) => Err(ParquetError::External(parquet_error)),
        },
        other => Err(other),
    }
}

/// Returns the leaf index of the top-level `__primary_key` column. A leaf name alone also
/// matches nested fields, such as a JSON child named `__primary_key`.
pub(crate) fn primary_key_leaf_index(schema: &SchemaDescriptor) -> Option<usize> {
    top_level_leaf_index(schema, PRIMARY_KEY_COLUMN_NAME, Type::BYTE_ARRAY)
}

/// Returns the leaf index of the unsigned sequence column in a Parquet SST.
pub(crate) fn sequence_leaf_index(schema: &SchemaDescriptor) -> Option<usize> {
    let index = top_level_leaf_index(schema, SEQUENCE_COLUMN_NAME, Type::INT64)?;
    let column = schema.column(index);
    let is_uint64 = match column.logical_type_ref() {
        Some(logical_type) => *logical_type == LogicalType::integer(64, false),
        None => column.converted_type() == ConvertedType::UINT_64,
    };
    is_uint64.then_some(index)
}

/// Returns a leaf only if exactly one top-level column has this name and type.
fn top_level_leaf_index(
    schema: &SchemaDescriptor,
    name: &str,
    physical_type: Type,
) -> Option<usize> {
    let mut matches = schema
        .columns()
        .iter()
        .enumerate()
        .filter(|(_, column)| matches!(column.path().parts(), [part] if part == name));
    let (index, column) = matches.next()?;
    (matches.next().is_none() && column.physical_type() == physical_type).then_some(index)
}

/// Whether the internal op-type statistics prove that every row is a put.
pub(crate) fn has_only_puts(row_groups: &[RowGroupMetaData]) -> bool {
    let Some(column) = row_groups.first().and_then(|group| {
        let schema = group.schema_descr();
        let index = top_level_leaf_index(schema, OP_TYPE_COLUMN_NAME, Type::INT32)?;
        let column = schema.column(index);
        let is_uint8 = match column.logical_type_ref() {
            Some(logical_type) => *logical_type == LogicalType::integer(8, false),
            None => column.converted_type() == ConvertedType::UINT_8,
        };
        is_uint8.then_some(index)
    }) else {
        return false;
    };
    let put = OpType::Put as i32;
    row_groups.iter().all(|group| {
        matches!(
            group.column(column).statistics(),
            Some(Statistics::Int32(stats))
                if stats.null_count_opt() == Some(0)
                    && stats.min_is_exact()
                    && stats.max_is_exact()
                    && stats.min_opt() == Some(&put)
                    && stats.max_opt() == Some(&put)
        )
    })
}

/// Adds the uniqueness claim to an output of a writer that folded versions.
/// LastNonNull may preserve multiple rows for a key across delete barriers.
pub(crate) fn deduped_sst_marker(
    merge_mode: Option<MergeMode>,
    row_groups: &[RowGroupMetaData],
) -> Option<KeyValue> {
    let deduped = match merge_mode? {
        MergeMode::LastRow => true,
        MergeMode::LastNonNull => has_only_puts(row_groups),
    };
    deduped.then(|| KeyValue::new(DEDUPED_SST_KEY.to_owned(), None))
}

/// Returns complete encoded primary-key endpoints, if all row groups provide them.
pub fn extract_primary_key_range(
    parquet_meta: &ParquetMetaData,
    region_metadata: &RegionMetadata,
) -> Option<(Bytes, Bytes)> {
    if region_metadata.primary_key.is_empty() {
        return None;
    }

    let pk_column_idx = primary_key_leaf_index(parquet_meta.file_metadata().schema_descr())?;

    let mut min: Option<Bytes> = None;
    let mut max: Option<Bytes> = None;

    for row_group in parquet_meta.row_groups() {
        let Statistics::ByteArray(stats) = row_group.column(pk_column_idx).statistics()? else {
            return None;
        };

        // Truncated bounds can end at a field boundary and masquerade as an
        // older Dense schema. Only complete endpoints can be schema-normalized.
        if !stats.min_is_exact() || !stats.max_is_exact() {
            return None;
        }
        let row_group_min = Bytes::copy_from_slice(stats.min_bytes_opt()?);
        let row_group_max = Bytes::copy_from_slice(stats.max_bytes_opt()?);
        min = Some(match min {
            Some(current) => current.min(row_group_min),
            None => row_group_min,
        });
        max = Some(match max {
            Some(current) => current.max(row_group_max),
            None => row_group_max,
        });
    }

    min.zip(max)
}

/// Resolves the physical leaf index and stored [`TimeUnit`] of `time_index` in `parquet_meta`.
pub(crate) fn time_index_leaf_and_unit(
    parquet_meta: &ParquetMetaData,
    time_index: &ColumnMetadata,
) -> Option<(usize, TimeUnit)> {
    let name = &time_index.column_schema.name;
    let file = parquet_meta.file_metadata();
    let index = top_level_leaf_index(file.schema_descr(), name, Type::INT64)?;
    let column = file.schema_descr().column(index);
    let unit = match (column.logical_type_ref(), column.converted_type()) {
        (Some(LogicalType::Timestamp(timestamp)), _) => match timestamp.unit {
            ParquetTimeUnit::MILLIS => TimeUnit::Millisecond,
            ParquetTimeUnit::MICROS => TimeUnit::Microsecond,
            ParquetTimeUnit::NANOS => TimeUnit::Nanosecond,
        },
        (None, ConvertedType::TIMESTAMP_MILLIS) => TimeUnit::Millisecond,
        (None, ConvertedType::TIMESTAMP_MICROS) => TimeUnit::Microsecond,
        (None, ConvertedType::NONE) => {
            // Parquet has no timestamp annotation for seconds. Arrow stores
            // the type in its schema metadata and leaves the INT64 unannotated.
            let schema =
                parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata()).ok()?;
            let DataType::Timestamp(unit, _) = schema.field_with_name(name).ok()?.data_type()
            else {
                return None;
            };
            TimeUnit::from(unit)
        }
        _ => return None,
    };
    Some((index, unit))
}

/// Returns exact time-index bounds with the unit stored in this SST.
pub fn extract_time_range(
    parquet_meta: &ParquetMetaData,
    time_index: &ColumnMetadata,
) -> Option<FileTimeRange> {
    let (index, unit) = time_index_leaf_and_unit(parquet_meta, time_index)?;
    if time_index.column_schema.data_type.as_timestamp()?.unit() != unit {
        return None;
    }

    let mut min = i64::MAX;
    let mut max = i64::MIN;
    for group in parquet_meta.row_groups() {
        let Statistics::Int64(stats) = group.column(index).statistics()? else {
            return None;
        };
        let (low, high) = (*stats.min_opt()?, *stats.max_opt()?);
        if low > high
            || !stats.min_is_exact()
            || !stats.max_is_exact()
            || stats.null_count_opt() != Some(0)
        {
            return None;
        }
        min = min.min(low);
        max = max.max(high);
    }
    (min <= max).then(|| (Timestamp::new(min, unit), Timestamp::new(max, unit)))
}

struct ObjectStoreFetch<'a> {
    object_store: &'a ObjectStore,
    file_path: &'a str,
    num_reads: &'a AtomicUsize,
    bytes_read: &'a AtomicU64,
    replay: Option<FooterReads>,
    capture: Option<&'a mut FooterReads>,
}

impl MetadataFetch for ObjectStoreFetch<'_> {
    fn fetch(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        async move {
            let mut request = range.clone();
            let mut suffix = Bytes::new();
            let retained = self.replay.as_ref().or(self.capture.as_deref());
            if let Some(footer) = retained {
                // A later capture can extend the initial tail further back. Check it
                // first so replay can reuse the full metadata instead of just its suffix.
                for (cached, bytes) in footer.ranges.iter().rev() {
                    if range.end > cached.end || range.end <= cached.start {
                        continue;
                    }
                    let end = (range.end - cached.start) as usize;
                    if range.start >= cached.start {
                        return Ok(bytes.slice((range.start - cached.start) as usize..end));
                    }
                    if !is_object_storage(self.object_store) {
                        continue;
                    }
                    // The prefix must end exactly where the suffix starts so the
                    // final slice is relative to request.start, even with read-ahead.
                    request.end = cached.start;
                    suffix = bytes.slice(..end);
                    break;
                }
            }
            if self.capture.is_some() && !suffix.is_empty() {
                // Offset indexes precede the metadata. Spend the saved overlap plus
                // at most 96 KiB, and never prefetch more than half the metadata.
                let ahead = ((range.end - range.start) / 2)
                    .min(suffix.len() as u64 + MAX_EXTRA_PREFETCH_SIZE);
                request.start = request.start.saturating_sub(ahead);
            }
            let data = self
                .object_store
                .read_with(self.file_path)
                .range(request.clone())
                .await
                .map_err(|e| ParquetError::External(Box::new(e)))?;
            self.num_reads.fetch_add(1, Ordering::Relaxed);
            self.bytes_read
                .fetch_add(data.len() as u64, Ordering::Relaxed);
            if data.len() as u64 != request.end - request.start {
                return Err(ParquetError::EOF("Short Parquet metadata read".into()));
            }
            let bytes = if suffix.is_empty() {
                data.to_bytes()
            } else {
                let mut bytes = Vec::with_capacity(data.len() + suffix.len());
                for chunk in data {
                    bytes.extend_from_slice(&chunk);
                }
                bytes.extend_from_slice(&suffix);
                Bytes::from(bytes)
            };
            if let Some(footer) = &mut self.capture {
                footer
                    .ranges
                    .push((request.start..range.end, bytes.clone()));
            }
            Ok(bytes.slice((range.start - request.start) as usize..))
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datatypes::arrow::array::{
        ArrayRef, BinaryArray, DictionaryArray, Int64Array, StructArray, UInt32Array,
    };
    use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
    use datatypes::arrow::record_batch::RecordBatch;
    use object_store::services::Memory;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::metadata::{KeyValue, ParquetMetaData};
    use parquet::file::properties::{EnabledStatistics, WriterProperties};

    use super::*;
    use crate::sst::parquet::PARQUET_METADATA_KEY;
    use crate::test_util::sst_util::sst_region_metadata;

    #[tokio::test]
    async fn test_deferred_metadata_caps_extra_prefetch() {
        let store = ObjectStore::new(Memory::default()).unwrap();
        let file = Bytes::from(vec![1; 1024 * 1024]);
        store.write("file", file.clone()).await.unwrap();
        let reads = AtomicUsize::new(0);
        let bytes = AtomicU64::new(0);
        let mut footer = FooterReads::default();
        let mut fetch = ObjectStoreFetch {
            object_store: &store,
            file_path: "file",
            num_reads: &reads,
            bytes_read: &bytes,
            replay: None,
            capture: Some(&mut footer),
        };
        let end = file.len() as u64;
        let tail = end - DEFAULT_PREFETCH_SIZE;
        fetch.fetch(tail..end).await.unwrap();
        // Neither the half-metadata limit nor the start of the file clips this read.
        let metadata = end / 2..end - 8;
        let len = metadata.end - metadata.start;
        assert_eq!(fetch.fetch(metadata).await.unwrap().len() as u64, len);
        assert_eq!(reads.load(Ordering::Relaxed), 2);
        assert_eq!(
            bytes.load(Ordering::Relaxed),
            // Pin the 96 KiB budget independently of the production constant.
            DEFAULT_PREFETCH_SIZE + len + 96 * 1024
        );
    }

    #[tokio::test]
    async fn test_partial_offset_index_fetch_reads_only_the_prefix() {
        let store = ObjectStore::new(Memory::default()).unwrap();
        store.write("file", b"abcdefgh".as_slice()).await.unwrap();
        let reads = AtomicUsize::new(0);
        let bytes = AtomicU64::new(0);
        let mut fetch = ObjectStoreFetch {
            object_store: &store,
            file_path: "file",
            num_reads: &reads,
            bytes_read: &bytes,
            replay: Some(FooterReads {
                file_size: Some(8),
                ranges: vec![(4..8, Bytes::from_static(b"efgh"))],
            }),
            capture: None,
        };
        assert_eq!(fetch.fetch(2..6).await.unwrap().as_ref(), b"cdef");
        assert_eq!(bytes.load(Ordering::Relaxed), 2);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        store.write("file", b"abc".as_slice()).await.unwrap();
        assert!(fetch.fetch(2..6).await.is_err());
    }

    fn build_test_parquet_bytes(
        include_primary_key: bool,
        primary_keys: &[&[u8]],
        row_group_sizes: &[usize],
        stats_enabled: EnabledStatistics,
    ) -> Vec<u8> {
        let total_rows = row_group_sizes.iter().sum::<usize>();
        let mut fields = vec![Field::new("field", ArrowDataType::Int64, true)];
        let mut columns: Vec<ArrayRef> =
            vec![Arc::new(Int64Array::from_iter_values(0..total_rows as i64))];
        if include_primary_key {
            assert_eq!(total_rows, primary_keys.len());
            fields.push(Field::new(
                "__primary_key",
                ArrowDataType::Dictionary(
                    Box::new(ArrowDataType::UInt32),
                    Box::new(ArrowDataType::Binary),
                ),
                false,
            ));
            let values = Arc::new(BinaryArray::from_iter_values(primary_keys.iter().copied()));
            let keys = UInt32Array::from_iter_values(0..primary_keys.len() as u32);
            columns.push(Arc::new(DictionaryArray::new(keys, values)));
        }

        let schema = Arc::new(Schema::new(fields));
        let region_metadata = Arc::new(sst_region_metadata());
        let key_value = KeyValue::new(
            PARQUET_METADATA_KEY.to_string(),
            region_metadata.to_json().unwrap(),
        );
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![key_value]))
            .set_statistics_enabled(stats_enabled)
            .build();

        let mut parquet_bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut parquet_bytes, schema.clone(), Some(props)).unwrap();
        let mut offset = 0;
        for row_group_size in row_group_sizes {
            let batch = RecordBatch::try_new(
                schema.clone(),
                columns
                    .iter()
                    .map(|column| column.slice(offset, *row_group_size))
                    .collect(),
            )
            .unwrap();
            writer.write(&batch).unwrap();
            offset += row_group_size;
        }
        writer.close().unwrap();

        parquet_bytes
    }

    fn build_test_metadata(
        include_primary_key: bool,
        primary_keys: &[&[u8]],
        row_group_sizes: &[usize],
        stats_enabled: EnabledStatistics,
    ) -> ParquetMetaData {
        ParquetRecordBatchReaderBuilder::try_new(Bytes::from(build_test_parquet_bytes(
            include_primary_key,
            primary_keys,
            row_group_sizes,
            stats_enabled,
        )))
        .unwrap()
        .metadata()
        .as_ref()
        .clone()
    }

    #[tokio::test]
    async fn test_read_max_row_sequence_without_statistics() {
        use datatypes::arrow::array::UInt64Array;

        let schema = Arc::new(Schema::new(vec![
            Field::new("field", ArrowDataType::Int64, false),
            Field::new(SEQUENCE_COLUMN_NAME, ArrowDataType::UInt64, false),
        ]));
        let properties = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), schema.clone(), Some(properties)).unwrap();
        for sequences in [[3, 9], [5, 7]] {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![100, 200])),
                    Arc::new(UInt64Array::from(sequences.to_vec())),
                ],
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.flush().unwrap();
        }
        let bytes = writer.into_inner().unwrap();
        let file_size = bytes.len() as u64;
        let store = ObjectStore::new(Memory::default()).unwrap();
        store.write("sequences.parquet", bytes).await.unwrap();
        let loader = MetadataLoader::new(store, "sequences.parquet", file_size);
        let metadata = loader
            .load(&mut MetadataCacheMetrics::default())
            .await
            .unwrap();
        let sequence_column = sequence_leaf_index(metadata.file_metadata().schema_descr()).unwrap();
        assert_eq!(
            loader
                .read_max_row_sequence(metadata, sequence_column)
                .await
                .unwrap(),
            9
        );
    }

    #[tokio::test]
    async fn test_metadata_loader_only_loads_offset_indexes() {
        let parquet_bytes = build_test_parquet_bytes(false, &[], &[4], EnabledStatistics::Page);
        let file_size = parquet_bytes.len() as u64;
        let file_path = "test.parquet";
        let object_store = ObjectStore::new(Memory::default()).unwrap();
        object_store.write(file_path, parquet_bytes).await.unwrap();

        let mut loader = MetadataLoader::new(object_store, file_path, file_size);
        loader.with_page_index_policy(PageIndexPolicy::Required);
        let metadata = loader
            .load(&mut MetadataCacheMetrics::default())
            .await
            .unwrap();

        assert!(metadata.column_index().is_none());
        assert!(metadata.offset_index().is_some());
    }

    #[test]
    fn test_extract_primary_key_range_returns_none_when_column_absent() {
        let metadata = build_test_metadata(false, &[], &[1], EnabledStatistics::Page);
        let region_metadata = sst_region_metadata();

        assert_eq!(None, extract_primary_key_range(&metadata, &region_metadata));
    }

    #[test]
    fn test_extract_primary_key_range_folds_row_group_stats() {
        let metadata = build_test_metadata(
            true,
            &[b"bbb", b"ccc", b"aaa", b"zzz"],
            &[2, 2],
            EnabledStatistics::Page,
        );
        let region_metadata = sst_region_metadata();

        assert_eq!(
            Some((Bytes::from_static(b"aaa"), Bytes::from_static(b"zzz"))),
            extract_primary_key_range(&metadata, &region_metadata)
        );
    }

    #[test]
    fn test_extract_primary_key_range_ignores_nested_primary_key_name() {
        let nested = Field::new("__primary_key", ArrowDataType::Binary, false);
        let json = StructArray::from(vec![(
            Arc::new(nested.clone()),
            Arc::new(BinaryArray::from_iter_values([b"jjj", b"kkk"])) as ArrayRef,
        )]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("json", ArrowDataType::Struct(vec![nested].into()), false),
            Field::new("__primary_key", ArrowDataType::Binary, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(json),
                Arc::new(BinaryArray::from_iter_values([b"aaa", b"zzz"])),
            ],
        )
        .unwrap();
        let mut parquet_bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut parquet_bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let metadata = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet_bytes))
            .unwrap()
            .metadata()
            .clone();

        assert_eq!(
            Some((Bytes::from_static(b"aaa"), Bytes::from_static(b"zzz"))),
            extract_primary_key_range(&metadata, &sst_region_metadata())
        );
    }

    #[test]
    fn test_extract_primary_key_range_rejects_truncated_statistics() {
        let key = vec![b'a'; 1024];
        let metadata = build_test_metadata(true, &[&key], &[1], EnabledStatistics::Page);
        assert_eq!(
            None,
            extract_primary_key_range(&metadata, &sst_region_metadata())
        );
    }

    #[test]
    fn test_extract_primary_key_range_returns_none_when_any_rg_stats_missing() {
        let metadata = build_test_metadata(
            true,
            &[b"bbb", b"ccc", b"aaa", b"zzz"],
            &[2, 2],
            EnabledStatistics::None,
        );
        let region_metadata = sst_region_metadata();

        assert_eq!(None, extract_primary_key_range(&metadata, &region_metadata));
    }
}
