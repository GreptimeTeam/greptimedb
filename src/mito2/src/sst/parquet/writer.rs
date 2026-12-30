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

//! Parquet writer.

use std::collections::HashMap;
use std::error::Error as StdError;
use std::future::Future;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use bytes::Bytes;
use common_base::cancellation::Cancelled;
use common_telemetry::debug;
use common_time::Timestamp;
use datatypes::arrow::array::{
    ArrayRef, BinaryArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt32Array,
};
use datatypes::arrow::compute::{max, min};
use datatypes::arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::extension::json::is_json2_extension_type;
use datatypes::vectors::json::{strip_remainder_shape_schema, stripped_remainder_shapes};
use futures::future::BoxFuture;
use object_store::{ObjectStore, Writer};
use parquet::arrow::AsyncArrowWriter;
use parquet::arrow::async_writer::AsyncFileWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::metadata::{KeyValue, ParquetMetaData, RowGroupMetaData};
use parquet::file::properties::WriterProperties;
use smallvec::smallvec;
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{FileId, SequenceNumber};
use tokio_util::sync::CancellationToken;

use crate::access_layer::{FilePathProvider, Metrics, SstInfoArray, TempFileCleaner};
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::RemoteWriteContext;
#[cfg(feature = "enterprise")]
use crate::cache::remote_write::RemoteSstBypass;
use crate::config::{IndexBuildMode, IndexConfig};
use crate::error::{
    ComputeArrowSnafu, Error, InvalidMetadataSnafu, InvalidRecordBatchSnafu, OpenDalSnafu, Result,
    UnexpectedSnafu, WriteParquetSnafu,
};
use crate::read::FlatSource;
use crate::region::options::MergeMode;
use crate::sst::file::{FileMeta, NarthexFileKind, RegionFileId};
use crate::sst::index::{Indexer, IndexerBuilder};
use crate::sst::parquet::flat_format::{
    FlatWriteFormat, primary_key_column_index, time_index_column_index,
};
use crate::sst::parquet::format::{PrimaryKeyArray, PrimaryKeyWriteFormat};
use crate::sst::parquet::metadata::deduped_sst_marker;
use crate::sst::parquet::parallel_writer::ParallelArrowWriter;
use crate::sst::parquet::{
    COLUMN_INDEX_TRUNCATE_LENGTH, PARQUET_METADATA_KEY, RowGroupValueBytes, SstInfo, WriteOptions,
    apply_column_compression, apply_float_field_encoding, apply_internal_column_encoding,
    large_value_fields, max_row_group_decoded_size, max_row_group_uncompressed_size,
    skip_statistics,
};
use crate::sst::upload::{self, UploadError};
use crate::sst::{
    DEFAULT_WRITE_CONCURRENCY, FlatSchemaOptions, SeriesEstimator, maybe_wrap_schema,
};

/// Converts a flat RecordBatch for writing to parquet.
enum FlatBatchConverter {
    /// Write as-is in flat format.
    Flat(FlatWriteFormat),
    /// Convert flat batch to primary-key format by stripping tag columns.
    PrimaryKey {
        format: PrimaryKeyWriteFormat,
        num_fields: usize,
    },
}

impl FlatBatchConverter {
    fn convert_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        match self {
            FlatBatchConverter::Flat(f) => f.convert_batch(batch),
            FlatBatchConverter::PrimaryKey { format, num_fields } => {
                format.convert_flat_batch(batch, *num_fields)
            }
        }
    }
}

/// Result of splitting a batch at the next series boundary.
enum SeriesBoundarySplit {
    /// The whole batch belongs to the current series and stays in the current file.
    Continue(RecordBatch),
    /// The batch crosses a series boundary.
    Split {
        /// Remaining rows of the current series, appended to the current file.
        current_file_tail: Option<RecordBatch>,
        /// Rows of the following series that start the next file.
        next_file_head: RecordBatch,
    },
}

/// Returns the dictionary keys and values of the encoded `__primary_key` column.
fn encoded_primary_keys(batch: &RecordBatch) -> Result<(&UInt32Array, &BinaryArray)> {
    let column = batch.column(primary_key_column_index(batch.num_columns()));
    let primary_keys = column
        .as_any()
        .downcast_ref::<PrimaryKeyArray>()
        .with_context(|| InvalidRecordBatchSnafu {
            reason: format!(
                "expected dictionary primary key column, got {:?}",
                column.data_type()
            ),
        })?;
    let values = primary_keys
        .values()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .with_context(|| InvalidRecordBatchSnafu {
            reason: format!(
                "expected binary primary key values, got {:?}",
                primary_keys.values().data_type()
            ),
        })?;
    Ok((primary_keys.keys(), values))
}

/// Splits `batch` at the first row whose encoded primary key differs from
/// `current_primary_key`, the last primary key written to the current file.
///
/// The writer finishes an oversized file at such a series boundary so that the
/// primary key ranges of output files never overlap, which allows pickers like
/// TWCS to detect overlapping files by their time and primary key ranges. A
/// series is never split in the middle: if no row starts a new series, the whole
/// batch stays in the current file even if it already exceeds the size limit.
fn split_at_next_series(
    batch: RecordBatch,
    current_primary_key: &[u8],
) -> Result<SeriesBoundarySplit> {
    let (keys, values) = encoded_primary_keys(&batch)?;
    let Some(offset) = (0..batch.num_rows())
        .find(|&row| values.value(keys.value(row) as usize) != current_primary_key)
    else {
        return Ok(SeriesBoundarySplit::Continue(batch));
    };

    let next_file_head = batch.slice(offset, batch.num_rows() - offset);
    let current_file_tail = (offset > 0).then(|| batch.slice(0, offset));
    Ok(SeriesBoundarySplit::Split {
        current_file_tail,
        next_file_head,
    })
}

/// Arrow writer of the current SST file.
enum SstArrowWriter<W> {
    /// Encodes on the writing task.
    Serial(AsyncArrowWriter<W>),
    /// Encodes the columns of each row group on blocking tasks.
    Parallel(ParallelArrowWriter<W>),
}

impl<W: AsyncFileWriter> SstArrowWriter<W> {
    async fn write(&mut self, batch: &RecordBatch) -> parquet::errors::Result<()> {
        match self {
            SstArrowWriter::Serial(writer) => writer.write(batch).await,
            SstArrowWriter::Parallel(writer) => writer.write(batch).await,
        }
    }

    async fn flush(&mut self) -> parquet::errors::Result<()> {
        match self {
            SstArrowWriter::Serial(writer) => writer.flush().await,
            SstArrowWriter::Parallel(writer) => writer.flush().await,
        }
    }

    fn append_key_value_metadata(&mut self, kv: KeyValue) {
        match self {
            SstArrowWriter::Serial(writer) => writer.append_key_value_metadata(kv),
            SstArrowWriter::Parallel(writer) => writer.append_key_value_metadata(kv),
        }
    }

    fn flushed_row_groups(&self) -> &[RowGroupMetaData] {
        match self {
            SstArrowWriter::Serial(writer) => writer.flushed_row_groups(),
            SstArrowWriter::Parallel(writer) => writer.flushed_row_groups(),
        }
    }

    async fn finish(&mut self) -> parquet::errors::Result<ParquetMetaData> {
        match self {
            SstArrowWriter::Serial(writer) => writer.finish().await,
            SstArrowWriter::Parallel(writer) => writer.finish().await,
        }
    }

    async fn abort(self) -> W {
        match self {
            SstArrowWriter::Serial(writer) => writer.into_inner(),
            SstArrowWriter::Parallel(writer) => writer.abort().await,
        }
    }
}

/// Parquet SST writer.
pub struct ParquetWriter<'a, F: WriterFactory, I: IndexerBuilder, P: FilePathProvider> {
    /// Path provider that creates SST and index file paths according to file id.
    path_provider: P,
    writer: Option<SstArrowWriter<SizeAwareWriter<F::Writer>>>,
    /// Current active file id.
    current_file: FileId,
    writer_factory: F,
    /// Region metadata of the source and the target SST.
    metadata: RegionMetadataRef,
    /// Global index config.
    index_config: IndexConfig,
    /// Indexer build that can create indexer for multiple files.
    indexer_builder: I,
    /// Current active indexer.
    current_indexer: Option<Indexer>,
    /// JSON2 path-term counters of the last finished indexer, for tests.
    ///
    /// Finishing the indexer drops the creators that hold the counters, so they are recorded
    /// here first.
    #[cfg(test)]
    json_path_term_stats: crate::sst::index::json_path::PathTermsStats,
    bytes_written: Arc<AtomicUsize>,
    /// Cleaner to remove temp files on failure.
    file_cleaner: Option<TempFileCleaner>,
    /// Write metrics
    metrics: &'a mut Metrics,
    write_guard: Option<Arc<dyn SstWriteGuard>>,
    cancellation: Option<CancellationToken>,
    /// Field columns of the current file that skip min/max statistics, picked from its first batch.
    large_value_columns: Vec<String>,
    /// Decoded value bytes per row group of the current file.
    row_group_value_bytes: Option<RowGroupValueBytes>,
    /// Authorization of a bypass to the shared cache, when the caller has one.
    #[cfg(feature = "enterprise")]
    remote_write: Option<Arc<RemoteWriteContext>>,
    /// Bypass of the file being written.
    #[cfg(feature = "enterprise")]
    bypass: Option<Arc<RemoteSstBypass>>,
}

/// Registers output ownership before either an SST or its index is created in storage.
#[async_trait::async_trait]
pub(crate) trait SstWriteGuard: Send + Sync {
    async fn before_create(&self, file_id: RegionFileId) -> Result<()>;

    /// Registers the format of a multi-object output before its first object is created.
    async fn before_create_narthex(
        &self,
        file_id: RegionFileId,
        kind: NarthexFileKind,
    ) -> Result<()>;

    /// Each writer hands off its part inventory before waiting for the other writer.
    fn narthex_samples_written(&self, _info: &crate::sst::parquet::SstInfo) {}

    /// Tracks the series-index parts even if the samples never finish.
    fn narthex_series_index_written(&self, _file: &FileMeta) {}
}

/// Optional ownership and cancellation for an SST write.
#[derive(Default)]
pub(crate) struct SstWriteContext {
    /// Registers output ownership before creating files, including cached files.
    pub(crate) guard: Option<Arc<dyn SstWriteGuard>>,
    /// Signals cancellation; the writer still drains encoders and aborts unfinished output.
    pub(crate) cancellation: Option<CancellationToken>,
    /// Authorization of a remote-cache bypass for outputs of this write.
    #[cfg(feature = "enterprise")]
    pub(crate) remote_write: Option<Arc<RemoteWriteContext>>,
}

pub trait WriterFactory {
    type Writer: AsyncFileWriter;

    /// Opens output with the same cancellation signal as its encoders.
    fn create(
        &mut self,
        file_path: &str,
        write_buffer_size: usize,
        cancellation: Option<&CancellationToken>,
    ) -> impl Future<Output = Result<Self::Writer>>;

    /// Aborts unfinished output after all encoders have stopped using it.
    fn abort(writer: Self::Writer) -> impl Future<Output = Result<()>>;
}

/// Bridges an OpenDAL [`Writer`] with Parquet's [`AsyncFileWriter`].
pub struct ObjectStoreWriter {
    inner: Writer,
    write_buffer_size: usize,
    cancellation: Option<CancellationToken>,
}

impl ObjectStoreWriter {
    pub(crate) fn new(
        inner: Writer,
        write_buffer_size: usize,
        cancellation: Option<CancellationToken>,
    ) -> Self {
        Self {
            inner,
            write_buffer_size,
            cancellation,
        }
    }

    pub(crate) fn into_inner(self) -> Writer {
        self.inner
    }

    async fn write_bytes(&mut self, bytes: Bytes) -> parquet::errors::Result<u64> {
        upload::write(
            &mut self.inner,
            bytes.into(),
            self.write_buffer_size,
            self.cancellation.as_ref(),
        )
        .await
        .map_err(map_upload_error)
    }
}

impl AsyncFileWriter for ObjectStoreWriter {
    fn write(&mut self, bytes: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            self.write_bytes(bytes).await?;
            Ok(())
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            self.inner
                .close()
                .await
                .map(|_| ())
                .map_err(|error| ParquetError::External(Box::new(error)))
        })
    }
}

fn map_upload_error(error: UploadError) -> ParquetError {
    match error {
        UploadError::Cancelled => ParquetError::External(Box::new(Cancelled)),
        UploadError::Read { source } | UploadError::Write { source } => {
            ParquetError::External(Box::new(source))
        }
    }
}

pub struct ObjectStoreWriterFactory {
    object_store: ObjectStore,
    concurrency: usize,
}

impl WriterFactory for ObjectStoreWriterFactory {
    type Writer = ObjectStoreWriter;

    async fn create(
        &mut self,
        file_path: &str,
        write_buffer_size: usize,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Self::Writer> {
        self.object_store
            .writer_with(file_path)
            .chunk(write_buffer_size)
            .concurrent(self.concurrency)
            .await
            .map(|writer| ObjectStoreWriter::new(writer, write_buffer_size, cancellation.cloned()))
            .context(OpenDalSnafu)
    }

    async fn abort(writer: Self::Writer) -> Result<()> {
        writer.into_inner().abort().await.context(OpenDalSnafu)
    }
}

impl<'a, I, P> ParquetWriter<'a, ObjectStoreWriterFactory, I, P>
where
    P: FilePathProvider,
    I: IndexerBuilder,
{
    pub(crate) fn with_write_concurrency(mut self, concurrency: usize) -> Self {
        self.writer_factory.concurrency = concurrency;
        self
    }

    pub async fn new_with_object_store(
        object_store: ObjectStore,
        metadata: RegionMetadataRef,
        index_config: IndexConfig,
        indexer_builder: I,
        path_provider: P,
        metrics: &'a mut Metrics,
    ) -> ParquetWriter<'a, ObjectStoreWriterFactory, I, P> {
        ParquetWriter::new(
            ObjectStoreWriterFactory {
                object_store,
                concurrency: DEFAULT_WRITE_CONCURRENCY,
            },
            metadata,
            index_config,
            indexer_builder,
            path_provider,
            metrics,
        )
        .await
    }

    pub(crate) fn with_file_cleaner(mut self, cleaner: TempFileCleaner) -> Self {
        self.file_cleaner = Some(cleaner);
        self
    }
}

impl<'a, F, I, P> ParquetWriter<'a, F, I, P>
where
    F: WriterFactory,
    I: IndexerBuilder,
    P: FilePathProvider,
{
    /// Creates a new parquet SST writer.
    pub async fn new(
        factory: F,
        metadata: RegionMetadataRef,
        index_config: IndexConfig,
        indexer_builder: I,
        path_provider: P,
        metrics: &'a mut Metrics,
    ) -> ParquetWriter<'a, F, I, P> {
        let init_file = FileId::random();

        ParquetWriter {
            path_provider,
            writer: None,
            current_file: init_file,
            writer_factory: factory,
            metadata,
            index_config,
            indexer_builder,
            // Build lazily with the actual row-group size, after the write guard.
            current_indexer: None,
            #[cfg(test)]
            json_path_term_stats: Default::default(),
            bytes_written: Arc::new(AtomicUsize::new(0)),
            file_cleaner: None,
            metrics,
            write_guard: None,
            cancellation: None,
            large_value_columns: Vec::new(),
            row_group_value_bytes: None,
            #[cfg(feature = "enterprise")]
            remote_write: None,
            #[cfg(feature = "enterprise")]
            bypass: None,
        }
    }

    pub(crate) fn with_cancellation(mut self, cancellation: Option<CancellationToken>) -> Self {
        self.cancellation = cancellation;
        self
    }

    fn check_cancelled(&self) -> Result<()> {
        ensure!(
            !self
                .cancellation
                .as_ref()
                .is_some_and(|handle| handle.is_cancelled()),
            crate::error::SstWriteCancelledSnafu
        );
        Ok(())
    }

    pub(crate) fn with_write_guard(mut self, guard: Option<Arc<dyn SstWriteGuard>>) -> Self {
        self.write_guard = guard;
        self
    }

    /// Sends each output to the shared cache in parallel with the object store.
    ///
    /// The authorization covers one merge plan; the writer still decides per
    /// file whether its actual window matches.
    #[cfg(feature = "enterprise")]
    pub(crate) fn with_remote_write(
        mut self,
        remote_write: Option<Arc<RemoteWriteContext>>,
    ) -> Self {
        self.remote_write = remote_write;
        self
    }

    /// Finishes current SST file and index file.
    async fn finish_current_file(
        &mut self,
        ssts: &mut SstInfoArray,
        stats: &mut SourceStats,
        dedup_mode: Option<MergeMode>,
    ) -> Result<()> {
        self.check_cancelled()?;
        // maybe_init_writer will re-create a new file.
        if self.writer.is_some() {
            let mut stats = mem::take(stats);
            // At least one row has been written.
            assert!(stats.num_rows > 0);

            debug!(
                "Finishing current file {}, file size: {}, num rows: {}",
                self.current_file,
                self.bytes_written.load(Ordering::Relaxed),
                stats.num_rows
            );

            // Finish indexer and writer.
            // safety: writer and index can only be both present or not.
            #[cfg(test)]
            {
                self.json_path_term_stats = self
                    .current_indexer
                    .as_ref()
                    .unwrap()
                    .json_path_term_stats();
            }
            let index_output = self.current_indexer.as_mut().unwrap().finish().await;
            self.check_cancelled()?;
            self.writer
                .as_mut()
                .context(UnexpectedSnafu {
                    reason: "Missing SST writer during finalization",
                })?
                .flush()
                .await
                .map_err(map_write_error)?;
            self.check_cancelled()?;
            // Keep the upload owned until finalization succeeds, so an error
            // still reaches the common abort path.
            let writer = self.writer.as_mut().context(UnexpectedSnafu {
                reason: "Missing SST writer during finalization",
            })?;
            for kv in self
                .row_group_value_bytes
                .take()
                .map(RowGroupValueBytes::into_key_values)
                .unwrap_or_default()
            {
                writer.append_key_value_metadata(kv);
            }
            if let Some(marker) = deduped_sst_marker(dedup_mode, writer.flushed_row_groups()) {
                writer.append_key_value_metadata(marker);
            }
            let parquet_metadata = writer.finish().await.map_err(map_write_error)?;
            self.writer.take();
            // A cancellation can land while the object store closes the upload.
            // Only a bypass has to act on it: its output would be cleaned up by
            // the caller, so it must not become visible in the shared cache.
            // Without a bypass the writer keeps its original post-upload
            // behavior for a file that is already durable.
            #[cfg(feature = "enterprise")]
            if self.bypass.is_some()
                && let Err(error) = self.check_cancelled()
            {
                if let Some(bypass) = self.bypass.take() {
                    bypass.abandon();
                }
                return Err(error);
            }
            let file_size = self.bytes_written.load(Ordering::Relaxed) as u64;

            // Safety: num rows > 0 so we must have min/max.
            let time_range = stats.time_range.unwrap();
            // Only a file the object store accepted, with the window the plan
            // authorized, is shared. Every other case closes the stream without
            // finishing it.
            #[cfg(feature = "enterprise")]
            if let Some(bypass) = self.bypass.take() {
                bypass.finish(file_size, time_range.1);
            }

            let max_row_group_uncompressed_size =
                max_row_group_uncompressed_size(&parquet_metadata);
            let max_row_group_decoded_size = max_row_group_decoded_size(&parquet_metadata);
            let num_series = stats.series_estimator.finish();
            ssts.push(SstInfo {
                file_id: self.current_file,
                time_range,
                file_size,
                max_row_group_uncompressed_size,
                max_row_group_decoded_size,
                num_rows: stats.num_rows,
                num_row_groups: parquet_metadata.num_row_groups() as u64,
                file_metadata: Some(Arc::new(parquet_metadata)),
                index_metadata: index_output,
                num_series,
                format: Default::default(),
            });
            self.current_file = FileId::random();
            self.bytes_written.store(0, Ordering::Relaxed)
        };

        Ok(())
    }

    /// Iterates FlatSource and writes all RecordBatch in flat format to Parquet file.
    ///
    /// The source must yield batches globally sorted by the encoded primary key.
    /// `opts.max_file_size` is a soft limit for regions with a primary key: the
    /// current file is finished at the next series boundary after exceeding the
    /// limit (see [split_at_next_series]), so a series larger than the limit
    /// stays in one file. Regions without a primary key are split at batch
    /// boundaries.
    ///
    /// Returns the [SstInfo] if the SST is written.
    pub async fn write_all_flat(
        &mut self,
        source: FlatSource,
        override_sequence: Option<SequenceNumber>,
        opts: &WriteOptions,
    ) -> Result<SstInfoArray> {
        let mut options = FlatSchemaOptions::from_encoding(self.metadata.primary_key_encoding);
        // A source may carry the writer-internal JSON2 remainder shapes; the file schema never does.
        let schema = strip_remainder_shape_schema(source.schema());

        if schema.fields().iter().any(is_json2_extension_type) {
            options.concretized_json_types = schema
                .fields()
                .iter()
                .filter(|&field| is_json2_extension_type(field))
                .map(|field| (field.name().clone(), field.data_type().clone()))
                .collect::<HashMap<_, _>>();
        }

        let converter = FlatBatchConverter::Flat(
            FlatWriteFormat::new(self.metadata.clone(), &options)
                .with_override_sequence(override_sequence),
        );
        let res = self.write_all_flat_inner(source, &converter, opts).await;
        if res.is_err() {
            self.abort_current_indexer().await;
            self.abort_current_file().await;
        }
        res
    }

    /// Iterates FlatSource and writes all RecordBatch in primary-key format to Parquet file.
    ///
    /// The source must yield batches globally sorted by the encoded primary key.
    /// See [Self::write_all_flat] for the `opts.max_file_size` semantics.
    ///
    /// Returns the [SstInfo] if the SST is written.
    pub async fn write_all_flat_as_primary_key(
        &mut self,
        source: FlatSource,
        override_sequence: Option<SequenceNumber>,
        opts: &WriteOptions,
    ) -> Result<SstInfoArray> {
        let num_fields = self.metadata.field_columns().count();
        let converter = FlatBatchConverter::PrimaryKey {
            format: PrimaryKeyWriteFormat::new(self.metadata.clone())
                .with_override_sequence(override_sequence),
            num_fields,
        };
        let res = self.write_all_flat_inner(source, &converter, opts).await;
        if res.is_err() {
            self.abort_current_indexer().await;
            self.abort_current_file().await;
        }
        res
    }

    async fn write_all_flat_inner(
        &mut self,
        mut source: FlatSource,
        converter: &FlatBatchConverter,
        opts: &WriteOptions,
    ) -> Result<SstInfoArray> {
        let mut results = smallvec![];
        let mut stats = SourceStats::default();
        let dedup_mode = source.dedup_mode();

        loop {
            let start = Instant::now();
            self.check_cancelled()?;
            let next = if let Some(cancellation) = &self.cancellation {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return crate::error::SstWriteCancelledSnafu.fail(),
                    next = source.next_batch() => next,
                }
            } else {
                source.next_batch().await
            };
            let batch = match next {
                Ok(Some(batch)) => batch,
                Ok(None) => break,
                Err(e) => {
                    self.abort_current_indexer().await;
                    return Err(e);
                }
            };
            self.metrics.iter_source += start.elapsed();

            if self.metadata.primary_key.is_empty() {
                self.append_flat_batch(&batch, converter, opts, &mut stats)
                    .await?;
                if self.exceeds_max_file_size(opts) {
                    self.finish_current_file(&mut results, &mut stats, dedup_mode)
                        .await?;
                }
            } else if self.exceeds_max_file_size(opts)
                && let Some(current_primary_key) = stats.last_primary_key.as_deref()
            {
                let series_split = match split_at_next_series(batch, current_primary_key) {
                    Ok(series_split) => series_split,
                    Err(e) => {
                        self.abort_current_indexer().await;
                        return Err(e);
                    }
                };
                match series_split {
                    SeriesBoundarySplit::Continue(batch) => {
                        self.append_flat_batch(&batch, converter, opts, &mut stats)
                            .await?;
                    }
                    SeriesBoundarySplit::Split {
                        current_file_tail,
                        next_file_head,
                    } => {
                        if let Some(tail) = current_file_tail {
                            self.append_flat_batch(&tail, converter, opts, &mut stats)
                                .await?;
                        }
                        self.finish_current_file(&mut results, &mut stats, dedup_mode)
                            .await?;
                        self.append_flat_batch(&next_file_head, converter, opts, &mut stats)
                            .await?;
                    }
                }
            } else {
                self.append_flat_batch(&batch, converter, opts, &mut stats)
                    .await?;
            }
        }

        self.finish_current_file(&mut results, &mut stats, dedup_mode)
            .await?;

        // object_store.write will make sure all bytes are written or an error is raised.
        Ok(results)
    }

    async fn append_flat_batch(
        &mut self,
        batch: &RecordBatch,
        converter: &FlatBatchConverter,
        opts: &WriteOptions,
        stats: &mut SourceStats,
    ) -> Result<()> {
        let result = async {
            self.check_cancelled()?;
            // A batch may carry the writer-internal JSON2 remainder shapes that only the path terms
            // layer reads; the file, the statistics and the other indexes never see them.
            let stripped = stripped_remainder_shapes(batch).context(ComputeArrowSnafu)?;
            let clean = stripped.as_ref().unwrap_or(batch);
            let arrow_batch = converter.convert_batch(clean)?;
            self.check_cancelled()?;
            let start = Instant::now();
            if self.writer.is_none() {
                // The first non-empty batch of a file decides which columns skip statistics.
                if arrow_batch.num_rows() == 0 {
                    return Ok(());
                }
                self.large_value_columns = large_value_fields(&self.metadata, &arrow_batch);
            }
            self.maybe_init_writer(arrow_batch.schema_ref(), opts)
                .await?
                .write(&arrow_batch)
                .await
                .map_err(map_write_error)?;
            if let Some(value_bytes) = &mut self.row_group_value_bytes {
                value_bytes.update(&arrow_batch);
            }
            self.metrics.write_batch += start.elapsed();

            self.check_cancelled()?;
            stats.update_flat(clean)?;
            let start = Instant::now();
            // The indexer exists once the first batch has been written. Outputs
            // with extensions build all indexes together, including in async mode.
            self.current_indexer
                .as_mut()
                .unwrap()
                .update_flat_with_shapes(batch, clean)
                .await;
            self.metrics.update_index += start.elapsed();
            Ok(())
        }
        .await;

        let result = match result {
            Ok(()) => Ok(()),
            Err(error) => Err(error),
        };
        if result.is_err() {
            self.abort_current_indexer().await;
        }
        result
    }

    fn exceeds_max_file_size(&self, opts: &WriteOptions) -> bool {
        opts.max_file_size
            .is_some_and(|max_size| self.bytes_written.load(Ordering::Relaxed) >= max_size)
    }

    /// Joins encoders before dropping the writer and deleting its failed output.
    async fn abort_current_file(&mut self) {
        #[cfg(feature = "enterprise")]
        if let Some(bypass) = self.bypass.take() {
            bypass.abandon();
        }
        if let Some(writer) = self.writer.take() {
            let output = writer.abort().await;
            if let Err(error) = F::abort(output.inner).await {
                common_telemetry::warn!(error; "Failed to abort SST writer, file: {}", self.current_file);
            }
        }
        if let Some(cleaner) = &self.file_cleaner {
            cleaner.clean_by_file_id(self.current_file).await;
        }
    }

    async fn abort_current_indexer(&mut self) {
        if let Some(mut indexer) = self.current_indexer.take() {
            indexer.abort().await;
        }
    }

    async fn maybe_init_writer(
        &mut self,
        schema: &SchemaRef,
        opts: &WriteOptions,
    ) -> Result<&mut SstArrowWriter<SizeAwareWriter<F::Writer>>> {
        self.check_cancelled()?;
        if let Some(ref mut w) = self.writer {
            Ok(w)
        } else {
            let json = self.metadata.to_json().context(InvalidMetadataSnafu)?;
            let key_value_meta = KeyValue::new(PARQUET_METADATA_KEY.to_string(), json);

            // TODO(yingwen): Find and set proper column encoding for internal columns: op type and tsid.
            let props_builder = WriterProperties::builder()
                .set_key_value_metadata(Some(vec![key_value_meta]))
                .set_compression(Compression::ZSTD(ZstdLevel::default()))
                .set_encoding(Encoding::PLAIN)
                .set_max_row_group_row_count(Some(opts.row_group_size))
                .set_column_index_truncate_length(COLUMN_INDEX_TRUNCATE_LENGTH)
                .set_statistics_truncate_length(None);
            let props_builder = apply_internal_column_encoding(props_builder, &self.metadata);
            let props_builder =
                skip_statistics(props_builder, &mem::take(&mut self.large_value_columns));
            self.row_group_value_bytes = Some(RowGroupValueBytes::new(opts.row_group_size));
            let props_builder = apply_float_field_encoding(
                props_builder,
                &self.metadata,
                opts.float_field_encoding,
            );
            let props_builder = apply_column_compression(props_builder, &self.metadata)?;
            let writer_props = props_builder.build();

            let sst_file_path = self.path_provider.build_sst_file_path(RegionFileId::new(
                self.metadata.region_id,
                self.current_file,
            ));
            if let Some(guard) = &self.write_guard {
                guard
                    .before_create(RegionFileId::new(
                        self.metadata.region_id,
                        self.current_file,
                    ))
                    .await?;
            }
            #[cfg(feature = "enterprise")]
            {
                self.bypass = self.remote_write.as_ref().map(|context| {
                    RemoteSstBypass::open(context, sst_file_path.clone(), self.metadata.region_id)
                });
            }
            let writer = SizeAwareWriter::new(
                self.writer_factory
                    .create(
                        &sst_file_path,
                        opts.write_buffer_size.as_bytes() as usize,
                        self.cancellation.as_ref(),
                    )
                    .await?,
                self.bytes_written.clone(),
                #[cfg(feature = "enterprise")]
                self.bypass.clone(),
            );
            let schema = maybe_wrap_schema(schema)?;
            let arrow_writer = if opts.encode_parallelism > 1
                && ParallelArrowWriter::<SizeAwareWriter<F::Writer>>::supports(&writer_props)
            {
                SstArrowWriter::Parallel(
                    ParallelArrowWriter::try_new(
                        writer,
                        schema,
                        writer_props,
                        opts.encode_parallelism,
                        opts.encode_runtime,
                    )
                    .map_err(map_write_error)?
                    .with_cancellation(self.cancellation.clone()),
                )
            } else {
                SstArrowWriter::Serial(
                    AsyncArrowWriter::try_new(writer, schema, Some(writer_props))
                        .map_err(map_write_error)?,
                )
            };
            self.writer = Some(arrow_writer);

            let mut indexer = self
                .indexer_builder
                .build(
                    RegionFileId::new(self.metadata.region_id, self.current_file),
                    0,
                    Some(opts.row_group_size),
                )
                .await;
            if matches!(self.index_config.build_mode, IndexBuildMode::Async)
                && !indexer.has_extension_creators()
            {
                indexer.abort_builtin_creators().await;
            }
            // Extensions share one Puffin with built-in indexes. When an extension
            // is active, finish all creators here instead of replacing its output
            // with a built-in-only Puffin in the background.
            self.current_indexer = Some(indexer);

            // safety: self.writer is assigned above
            Ok(self.writer.as_mut().unwrap())
        }
    }
}

/// Keeps cancellation inside the SST write error contract, including nested encoder errors.
fn map_write_error(error: ParquetError) -> Error {
    for source in std::iter::successors(Some(&error as &(dyn StdError + 'static)), |source| {
        (*source).source()
    }) {
        if source.is::<Cancelled>() {
            return crate::error::SstWriteCancelledSnafu.build();
        }
    }
    WriteParquetSnafu.into_error(error)
}

#[derive(Default)]
struct SourceStats {
    /// Number of rows fetched.
    num_rows: usize,
    /// Time range of fetched batches.
    time_range: Option<(Timestamp, Timestamp)>,
    /// Last primary key written to the current file.
    last_primary_key: Option<Bytes>,
    /// Series estimator for computing num_series.
    series_estimator: SeriesEstimator,
}

impl SourceStats {
    fn update_flat(&mut self, record_batch: &RecordBatch) -> Result<()> {
        if record_batch.num_rows() == 0 {
            return Ok(());
        }

        self.num_rows += record_batch.num_rows();
        self.series_estimator.update_flat(record_batch);
        let (keys, values) = encoded_primary_keys(record_batch)?;
        let key = keys.value(record_batch.num_rows() - 1);
        self.last_primary_key = Some(Bytes::copy_from_slice(values.value(key as usize)));

        // Get the timestamp column by index
        let time_index_col_idx = time_index_column_index(record_batch.num_columns());
        let timestamp_array = record_batch.column(time_index_col_idx);

        if let Some((min_in_batch, max_in_batch)) = timestamp_range_from_array(timestamp_array)? {
            if let Some(time_range) = &mut self.time_range {
                time_range.0 = time_range.0.min(min_in_batch);
                time_range.1 = time_range.1.max(max_in_batch);
            } else {
                self.time_range = Some((min_in_batch, max_in_batch));
            }
        }

        Ok(())
    }
}

/// Gets min and max timestamp from an timestamp array.
fn timestamp_range_from_array(
    timestamp_array: &ArrayRef,
) -> Result<Option<(Timestamp, Timestamp)>> {
    let (min_ts, max_ts) = match timestamp_array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => {
            let array = timestamp_array
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .unwrap();
            let min_val = min(array).map(Timestamp::new_second);
            let max_val = max(array).map(Timestamp::new_second);
            (min_val, max_val)
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let array = timestamp_array
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            let min_val = min(array).map(Timestamp::new_millisecond);
            let max_val = max(array).map(Timestamp::new_millisecond);
            (min_val, max_val)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let array = timestamp_array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            let min_val = min(array).map(Timestamp::new_microsecond);
            let max_val = max(array).map(Timestamp::new_microsecond);
            (min_val, max_val)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let array = timestamp_array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap();
            let min_val = min(array).map(Timestamp::new_nanosecond);
            let max_val = max(array).map(Timestamp::new_nanosecond);
            (min_val, max_val)
        }
        _ => {
            return UnexpectedSnafu {
                reason: format!(
                    "Unexpected data type of time index: {:?}",
                    timestamp_array.data_type()
                ),
            }
            .fail();
        }
    };

    // If min timestamp exists, max timestamp should also exist.
    Ok(min_ts.zip(max_ts))
}

/// Workaround for [AsyncArrowWriter] does not provide a method to
/// get total bytes written after close.
struct SizeAwareWriter<W> {
    inner: W,
    size: Arc<AtomicUsize>,
    /// Shared cache bypass of this file, when the write is authorized.
    #[cfg(feature = "enterprise")]
    bypass: Option<Arc<RemoteSstBypass>>,
}

impl<W> SizeAwareWriter<W> {
    fn new(
        inner: W,
        size: Arc<AtomicUsize>,
        #[cfg(feature = "enterprise")] bypass: Option<Arc<RemoteSstBypass>>,
    ) -> Self {
        Self {
            inner,
            size: size.clone(),
            #[cfg(feature = "enterprise")]
            bypass,
        }
    }
}

impl<W: AsyncFileWriter> AsyncFileWriter for SizeAwareWriter<W> {
    fn write(&mut self, bytes: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            let len = bytes.len();
            #[cfg(feature = "enterprise")]
            if let Some(bypass) = &self.bypass {
                // Queuing never blocks the upload; a full or closed queue drops
                // the bypass instead.
                bypass.write(&bytes);
            }
            self.inner.write(bytes).await?;
            self.size.fetch_add(len, Ordering::Relaxed);
            Ok(())
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        self.inner.complete()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    use common_base::readable_size::ReadableSize;
    use common_runtime::runtime::{BuilderBuild, RuntimeTrait};
    use object_store::layers::mock::{
        Metadata, MockLayerBuilder, ObservedWriter, WriterObservations, oio,
    };
    use object_store::services::Memory;
    use object_store::{Buffer, Error as ObjectStoreError, ErrorKind, Result as ObjectStoreResult};
    use parquet::arrow::ArrowWriter;
    use parquet::errors::ParquetError;
    use store_api::metadata::RegionMetadata;
    use store_api::region_request::PathType;
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    use super::*;
    #[cfg(feature = "enterprise")]
    use crate::access_layer::FilePathProvider;
    use crate::access_layer::{RegionFilePathFactory, WriteType};
    #[cfg(feature = "enterprise")]
    use crate::cache::remote_cache::{DEFAULT_BYPASS_PENDING_BYTES, DEFAULT_BYPASS_QUEUE_CAPACITY};
    #[cfg(feature = "enterprise")]
    use crate::cache::test_util::{InMemoryRemoteCache, finished_size};
    use crate::compaction::memory_manager::new_compaction_memory_manager;
    use crate::sst::FormatType;
    use crate::sst::parquet::tests::NoopIndexBuilder;
    use crate::test_util::TestEnv;
    #[cfg(feature = "enterprise")]
    use crate::test_util::sst_util::{
        build_test_binary_test_region_metadata, new_record_batch_with_binary_values,
    };
    use crate::test_util::sst_util::{new_record_batch_by_range, sst_region_metadata};

    struct GatedObjectStoreWriter {
        inner: oio::Writer,
        started: Option<oneshot::Sender<()>>,
        release: Option<oneshot::Receiver<()>>,
        completed: Arc<AtomicUsize>,
        write_error: Option<ObjectStoreError>,
    }

    impl oio::Write for GatedObjectStoreWriter {
        async fn write(&mut self, bytes: Buffer) -> ObjectStoreResult<()> {
            if let Some(started) = self.started.take() {
                started.send(()).unwrap();
                self.release.take().unwrap().await.unwrap();
            }
            if let Some(error) = self.write_error.take() {
                return Err(error);
            }
            self.inner.write(bytes).await?;
            self.completed.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        async fn close(&mut self) -> ObjectStoreResult<Metadata> {
            self.inner.close().await
        }

        async fn abort(&mut self) -> ObjectStoreResult<()> {
            self.inner.abort().await
        }
    }

    /// One authorized write, with the outputs and the bytes it uploaded.
    #[cfg(feature = "enterprise")]
    struct BypassWrite {
        cache: Arc<InMemoryRemoteCache>,
        ssts: SstInfoArray,
        /// Object-store bytes of each output, in write order.
        stored: Vec<Bytes>,
    }

    #[cfg(feature = "enterprise")]
    impl BypassWrite {
        fn stored_of(&self, index: usize) -> Bytes {
            self.stored[index].clone()
        }
    }

    /// Writes `batches` as one compaction output set with a write authorization.
    #[cfg(feature = "enterprise")]
    async fn write_with_bypass(
        metadata: RegionMetadataRef,
        authorized_window: i64,
        batches: Vec<RecordBatch>,
        opts: WriteOptions,
    ) -> BypassWrite {
        let store = ObjectStore::new(Memory::default()).unwrap();
        let region_id = metadata.region_id;
        let cache = Arc::new(InMemoryRemoteCache::default());
        let context = RemoteWriteContext {
            cache: cache.clone(),
            storage_name: None,
            logical_region_id: region_id,
            cache_window_start: authorized_window,
            time_window_size: 60,
            max_pending_bytes: DEFAULT_BYPASS_PENDING_BYTES,
            queue_capacity: DEFAULT_BYPASS_QUEUE_CAPACITY,
        };
        let path_provider = RegionFilePathFactory::new(String::new(), PathType::Bare);
        let mut metrics = Metrics::new(WriteType::Compaction);
        let mut writer = ParquetWriter::new_with_object_store(
            store.clone(),
            metadata,
            IndexConfig::default(),
            NoopIndexBuilder,
            path_provider.clone(),
            &mut metrics,
        )
        .await
        .with_remote_write(Some(Arc::new(context)));

        let schema = batches[0].schema();
        let source = FlatSource::new_stream(
            schema,
            Box::pin(async_stream::try_stream! {
                for batch in batches {
                    yield batch;
                }
            }),
        );
        let ssts = writer.write_all_flat(source, None, &opts).await.unwrap();
        let mut stored = Vec::with_capacity(ssts.len());
        for sst in &ssts {
            let path = path_provider.build_sst_file_path(RegionFileId::new(region_id, sst.file_id));
            stored.push(store.read(&path).await.unwrap().to_bytes());
        }
        BypassWrite {
            cache,
            ssts,
            stored,
        }
    }

    #[rstest::rstest]
    #[tokio::test]
    #[cfg(feature = "enterprise")]
    async fn test_sst_bypass_publishes_the_uploaded_file(
        #[values(1, 2)] encode_parallelism: usize,
    ) {
        // Timestamps 0..8ms fall into the 60s window starting at 0.
        let write = write_with_bypass(
            Arc::new(sst_region_metadata()),
            0,
            vec![new_record_batch_by_range(&["a", "b"], 0, 8)],
            WriteOptions {
                encode_parallelism,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(write.ssts.len(), 1);

        let recorded = write.cache.wait_streams(1).await;
        assert_eq!(recorded.len(), 1);
        assert_eq!(
            finished_size(&recorded[0]),
            Some(write.ssts[0].file_size),
            "the bypass must finish with the uploaded size"
        );
        let published = write.cache.published();
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].1.len() as u64, write.ssts[0].file_size);
        assert_eq!(
            published[0].1,
            write.stored_of(0),
            "shared bytes must equal the object store content"
        );
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn test_oversized_encoded_row_group_skips_cache_but_uploads_sst() {
        use rand::rngs::StdRng;
        use rand::{RngCore, SeedableRng};

        // Use incompressible data so the first row group alone exceeds the budget.
        let mut value = vec![0; DEFAULT_BYPASS_PENDING_BYTES + 64 * 1024];
        StdRng::seed_from_u64(42).fill_bytes(&mut value);
        let batch = new_record_batch_with_binary_values("a", &[value]);
        let mut write = write_with_bypass(
            build_test_binary_test_region_metadata(),
            0,
            vec![batch],
            WriteOptions {
                encode_parallelism: 2,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(write.ssts.len(), 1);
        let sst = &write.ssts[0];
        let metadata = sst.file_metadata.as_ref().unwrap();
        assert_eq!(metadata.num_row_groups(), 1);
        assert!(metadata.row_group(0).compressed_size() > DEFAULT_BYPASS_PENDING_BYTES as i64);
        assert_eq!(write.stored_of(0).len() as u64, sst.file_size);

        // The writer has dropped. Wait for the forwarding task to release its
        // cache reference before ruling out a late publication.
        timeout(Duration::from_secs(5), async {
            while Arc::get_mut(&mut write.cache).is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the bypass must release the cache");
        assert!(write.cache.published().is_empty());
    }

    #[tokio::test]
    #[cfg(feature = "enterprise")]
    async fn test_sst_bypass_skips_a_file_outside_the_authorized_window() {
        // The batch covers window 0, so a plan that authorized window 60 must
        // not publish it.
        let write = write_with_bypass(
            Arc::new(sst_region_metadata()),
            60,
            vec![new_record_batch_by_range(&["a", "b"], 0, 8)],
            WriteOptions::default(),
        )
        .await;
        write.cache.assert_nothing_published().await;
        assert!(
            write
                .cache
                .streams()
                .iter()
                .all(|stream| finished_size(stream).is_none()),
            "an output outside the authorized window must not finish"
        );
    }

    #[tokio::test]
    #[cfg(feature = "enterprise")]
    async fn test_sst_bypass_resets_between_scrolled_outputs() {
        // One call rolls over at the series boundary: the first file holds the
        // backfilled window, the second the authorized one. A writer that keeps
        // the first file's bypass or its decision publishes nothing.
        let write = write_with_bypass(
            Arc::new(sst_region_metadata()),
            120,
            vec![
                new_record_batch_by_range(&["a", "a"], 0, 1000),
                new_record_batch_by_range(&["a", "a"], 1000, 2000),
                // A later series starts in the next 60s window.
                new_record_batch_by_range(&["b", "b"], 120_000, 121_000),
            ],
            WriteOptions {
                row_group_size: 50,
                max_file_size: Some(1),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(write.ssts.len(), 2, "the size limit rolls over");
        assert_eq!(
            write.ssts[0].time_range.1,
            common_time::Timestamp::new_millisecond(1_999),
            "the first output stays in the backfilled window"
        );
        assert_eq!(
            write.ssts[1].time_range.1,
            common_time::Timestamp::new_millisecond(120_999),
            "the second output opens the authorized window"
        );

        // The authorized output is published; the first one never is.
        write.cache.wait_published(1).await;
        write.cache.wait_idle().await;
        let published = write.cache.published();
        assert_eq!(published.len(), 1, "only the authorized output is shared");
        assert_eq!(published[0].1, write.stored_of(1));
        assert!(
            !published
                .iter()
                .any(|(_, bytes)| *bytes == write.stored_of(0)),
            "the unauthorized output stays out of the cache"
        );
        assert!(
            write
                .cache
                .streams()
                .iter()
                .all(|stream| finished_size(stream)
                    .is_none_or(|size| size == write.ssts[1].file_size)),
            "only the authorized output may finish"
        );
    }

    /// Gates an upload's `close()` so a test can cancel inside it.
    #[cfg(feature = "enterprise")]
    struct CloseGatedWriter {
        inner: oio::Writer,
        started: Option<oneshot::Sender<()>>,
        release: Option<oneshot::Receiver<()>>,
    }

    #[cfg(feature = "enterprise")]
    impl CloseGatedWriter {
        fn new(
            inner: oio::Writer,
            gate: &Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
        ) -> Self {
            let (started, release) = gate.lock().unwrap().take().unwrap();
            Self {
                inner,
                started: Some(started),
                release: Some(release),
            }
        }
    }

    #[cfg(feature = "enterprise")]
    impl oio::Write for CloseGatedWriter {
        async fn write(&mut self, bytes: Buffer) -> ObjectStoreResult<()> {
            self.inner.write(bytes).await
        }

        async fn close(&mut self) -> ObjectStoreResult<Metadata> {
            if let Some(started) = self.started.take() {
                started.send(()).unwrap();
                self.release.take().unwrap().await.unwrap();
            }
            self.inner.close().await
        }

        async fn abort(&mut self) -> ObjectStoreResult<()> {
            self.inner.abort().await
        }
    }

    /// Fails the first upload write.
    #[cfg(feature = "enterprise")]
    struct FailingWriter {
        inner: oio::Writer,
    }

    #[cfg(feature = "enterprise")]
    impl oio::Write for FailingWriter {
        async fn write(&mut self, _bytes: Buffer) -> ObjectStoreResult<()> {
            Err(ObjectStoreError::new(
                ErrorKind::PermissionDenied,
                "injected upload failure",
            ))
        }

        async fn close(&mut self) -> ObjectStoreResult<Metadata> {
            self.inner.close().await
        }

        async fn abort(&mut self) -> ObjectStoreResult<()> {
            self.inner.abort().await
        }
    }

    #[tokio::test]
    #[cfg(feature = "enterprise")]
    async fn test_sst_bypass_is_dropped_when_the_upload_is_cancelled() {
        // The object store closes the upload after the writer's last
        // cancellation check; an output cancelled there is cleaned up by the
        // caller and must not be published.
        let cancellation = CancellationToken::new();
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let gate = Arc::new(Mutex::new(Some((started_tx, release_rx))));
        let gate_for_factory = gate.clone();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |_, _, inner| {
                Box::new(CloseGatedWriter::new(inner, &gate_for_factory))
            }))
            .build()
            .unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);

        let metadata = Arc::new(sst_region_metadata());
        let region_id = metadata.region_id;
        let cache = Arc::new(InMemoryRemoteCache::default());
        let mut metrics = Metrics::new(WriteType::Compaction);
        let mut writer = ParquetWriter::new_with_object_store(
            store,
            metadata,
            IndexConfig::default(),
            NoopIndexBuilder,
            RegionFilePathFactory::new(String::new(), PathType::Bare),
            &mut metrics,
        )
        .await
        .with_remote_write(Some(Arc::new(RemoteWriteContext {
            cache: cache.clone(),
            storage_name: None,
            logical_region_id: region_id,
            cache_window_start: 0,
            time_window_size: 60,
            max_pending_bytes: DEFAULT_BYPASS_PENDING_BYTES,
            queue_capacity: DEFAULT_BYPASS_QUEUE_CAPACITY,
        })))
        .with_cancellation(Some(cancellation.clone()));

        let batch = new_record_batch_by_range(&["a", "b"], 0, 8);
        let source = FlatSource::new_stream(
            batch.schema(),
            Box::pin(async_stream::try_stream! {
                yield batch;
            }),
        );
        let opts = WriteOptions::default();
        let mut write = Box::pin(writer.write_all_flat(source, None, &opts));
        tokio::select! {
            started = started_rx => started.unwrap(),
            result = &mut write => panic!("writer returned before closing the upload: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("writer never closed the upload"),
        }
        cancellation.cancel();
        release_tx.send(()).unwrap();

        let error = write.await.unwrap_err();
        assert!(
            matches!(error, crate::error::Error::SstWriteCancelled { .. }),
            "a cancellation during the upload must surface: {error:?}"
        );
        assert!(
            cache.published().is_empty(),
            "a cancelled output must not reach the shared cache"
        );
    }

    #[tokio::test]
    #[cfg(feature = "enterprise")]
    async fn test_cancelled_upload_without_a_bypass_returns_the_file() {
        // No shared cache: a cancellation that lands while the object store
        // closes the upload keeps the writer's original result, because the file
        // is already durable and no cache has to make a decision.
        let cancellation = CancellationToken::new();
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let gate = Arc::new(Mutex::new(Some((started_tx, release_rx))));
        let gate_for_factory = gate.clone();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |_, _, inner| {
                Box::new(CloseGatedWriter::new(inner, &gate_for_factory))
            }))
            .build()
            .unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);

        let mut metrics = Metrics::new(WriteType::Compaction);
        let mut writer = ParquetWriter::new_with_object_store(
            store,
            Arc::new(sst_region_metadata()),
            IndexConfig::default(),
            NoopIndexBuilder,
            RegionFilePathFactory::new(String::new(), PathType::Bare),
            &mut metrics,
        )
        .await
        .with_cancellation(Some(cancellation.clone()));

        let batch = new_record_batch_by_range(&["a", "b"], 0, 8);
        let source = FlatSource::new_stream(
            batch.schema(),
            Box::pin(async_stream::try_stream! {
                yield batch;
            }),
        );
        let opts = WriteOptions::default();
        let mut write = Box::pin(writer.write_all_flat(source, None, &opts));
        tokio::select! {
            started = started_rx => started.unwrap(),
            result = &mut write => panic!("writer returned before closing the upload: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("writer never closed the upload"),
        }
        cancellation.cancel();
        release_tx.send(()).unwrap();

        let ssts = write
            .await
            .expect("an upload that completed stays a result");
        assert_eq!(ssts.len(), 1);
        assert!(ssts[0].file_size > 0);
    }

    #[tokio::test]
    #[cfg(feature = "enterprise")]
    async fn test_sst_bypass_does_not_publish_a_failed_upload() {
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(|_, _, inner| Box::new(FailingWriter { inner })))
            .build()
            .unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        // A failed upload makes `write_all_flat` fail, so drive it directly.
        let metadata = Arc::new(sst_region_metadata());
        let region_id = metadata.region_id;
        let cache = Arc::new(InMemoryRemoteCache::default());
        let mut metrics = Metrics::new(WriteType::Compaction);
        let mut writer = ParquetWriter::new_with_object_store(
            store,
            metadata,
            IndexConfig::default(),
            NoopIndexBuilder,
            RegionFilePathFactory::new(String::new(), PathType::Bare),
            &mut metrics,
        )
        .await
        .with_remote_write(Some(Arc::new(RemoteWriteContext {
            cache: cache.clone(),
            storage_name: None,
            logical_region_id: region_id,
            cache_window_start: 0,
            time_window_size: 60,
            max_pending_bytes: DEFAULT_BYPASS_PENDING_BYTES,
            queue_capacity: DEFAULT_BYPASS_QUEUE_CAPACITY,
        })));
        let batch = new_record_batch_by_range(&["a", "b"], 0, 8);
        let source = FlatSource::new_stream(
            batch.schema(),
            Box::pin(async_stream::try_stream! {
                yield batch;
            }),
        );
        assert!(
            writer
                .write_all_flat(source, None, &WriteOptions::default())
                .await
                .is_err()
        );
        assert!(cache.published().is_empty());
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_object_store_writer_cancellation_between_chunks(
        #[values(false, true)] observe_cancellation: bool,
    ) {
        let cancellation = CancellationToken::new();
        let observations = Arc::new(Mutex::new(WriterObservations::default()));
        let completed = Arc::new(AtomicUsize::new(0));
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let gate = Mutex::new(Some((started_tx, release_rx)));
        let observed = observations.clone();
        let completed_writes = completed.clone();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |_, _, inner| {
                let (started, release) = gate.lock().unwrap().take().unwrap();
                Box::new(ObservedWriter::new(
                    Box::new(GatedObjectStoreWriter {
                        inner,
                        started: Some(started),
                        release: Some(release),
                        completed: completed_writes.clone(),
                        write_error: None,
                    }),
                    observed.clone(),
                ))
            }))
            .build()
            .unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        let inner = store
            .writer_with("output.parquet")
            .chunk(4)
            .concurrent(1)
            .await
            .unwrap();
        let mut writer =
            ObjectStoreWriter::new(inner, 4, observe_cancellation.then(|| cancellation.clone()));
        let data = Bytes::from(vec![42; 32]);
        let mut write = Box::pin(writer.write(data.clone()));
        assert!(futures::poll!(write.as_mut()).is_pending());
        timeout(Duration::from_secs(5), started_rx)
            .await
            .unwrap()
            .unwrap();
        cancellation.cancel();
        // A started storage write retains its owner until it completes.
        assert!(futures::poll!(write.as_mut()).is_pending());
        assert_eq!(0, completed.load(Ordering::Relaxed));
        release_tx.send(()).unwrap();
        let result = timeout(Duration::from_secs(5), write).await.unwrap();
        {
            let observed = observations.lock().unwrap();
            assert_eq!(0, observed.abort_calls);
            assert_eq!(0, observed.close_calls);
        }
        if observe_cancellation {
            assert!(
                matches!(result, Err(ParquetError::External(ref source)) if source.is::<Cancelled>())
            );
            assert_eq!(1, completed.load(Ordering::Relaxed));
            assert_eq!(vec![4], observations.lock().unwrap().write_sizes);
            // The caller owns abort; the adapter only reports cancellation.
            writer.into_inner().abort().await.unwrap();
            assert_eq!(1, observations.lock().unwrap().abort_calls);
            assert!(!store.exists("output.parquet").await.unwrap());
        } else {
            result.unwrap();
            writer.complete().await.unwrap();
            assert_eq!(data, store.read("output.parquet").await.unwrap().to_bytes());
            let observed = observations.lock().unwrap();
            assert_eq!(1, observed.close_calls);
            assert_eq!(0, observed.abort_calls);
            assert_eq!(vec![4; 8], observed.write_sizes);
        }
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_parquet_write_error_aborts_upload(
        #[values(1, 2)] parallelism: usize,
        #[values(false, true)] cancel_during_write: bool,
    ) {
        let cancellation = CancellationToken::new();
        let observations = Arc::new(Mutex::new(WriterObservations::default()));
        let completed = Arc::new(AtomicUsize::new(0));
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let gate = Mutex::new(Some((started_tx, release_rx)));
        let observed = observations.clone();
        let completed_writes = completed.clone();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |_, _, inner| {
                let (started, release) = gate.lock().unwrap().take().unwrap();
                Box::new(ObservedWriter::new(
                    Box::new(GatedObjectStoreWriter {
                        inner,
                        started: Some(started),
                        release: Some(release),
                        completed: completed_writes.clone(),
                        write_error: (!cancel_during_write).then(|| {
                            ObjectStoreError::new(
                                ErrorKind::PermissionDenied,
                                "injected upload failure",
                            )
                        }),
                    }),
                    observed.clone(),
                ))
            }))
            .build()
            .unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        let metadata = Arc::new(sst_region_metadata());
        let mut metrics = Metrics::new(WriteType::Compaction);
        let mut writer = ParquetWriter::new_with_object_store(
            store,
            metadata,
            IndexConfig::default(),
            NoopIndexBuilder,
            RegionFilePathFactory::new(String::new(), PathType::Bare),
            &mut metrics,
        )
        .await
        .with_write_concurrency(1)
        .with_cancellation(Some(cancellation.clone()));
        let batch = new_record_batch_by_range(&["a", "b"], 0, 8);
        let opts = WriteOptions {
            // A partial group reaches the upload through finish_current_file.
            row_group_size: batch.num_rows() + 1,
            write_buffer_size: ReadableSize(1),
            encode_parallelism: parallelism,
            ..Default::default()
        };
        let source_finished = Arc::new(AtomicBool::new(false));
        let finished = source_finished.clone();
        let source = FlatSource::new_stream(
            batch.schema(),
            Box::pin(async_stream::try_stream! {
                yield batch;
                finished.store(true, Ordering::Relaxed);
            }),
        );
        let mut write = Box::pin(writer.write_all_flat(source, None, &opts));
        tokio::select! {
            started = started_rx => started.unwrap(),
            result = &mut write => panic!("writer returned before the upload gate: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("writer did not reach the upload gate"),
        }
        assert!(source_finished.load(Ordering::Relaxed));
        if cancel_during_write {
            cancellation.cancel();
        }
        assert!(futures::poll!(write.as_mut()).is_pending());
        assert_eq!(0, observations.lock().unwrap().abort_calls);
        release_tx.send(()).unwrap();
        let error = timeout(Duration::from_secs(5), write)
            .await
            .unwrap()
            .unwrap_err();
        if cancel_during_write {
            assert!(
                matches!(error, Error::SstWriteCancelled { .. }),
                "{error:?}"
            );
        } else {
            assert!(matches!(error, Error::WriteParquet { .. }), "{error:?}");
            let source =
                std::iter::successors(Some(&error as &(dyn StdError + 'static)), |error| {
                    (*error).source()
                })
                .find_map(|error| error.downcast_ref::<ObjectStoreError>())
                .unwrap();
            assert_eq!(ErrorKind::PermissionDenied, source.kind());
            assert!(source.to_string().contains("injected upload failure"));
        }
        assert_eq!(
            usize::from(cancel_during_write),
            completed.load(Ordering::Relaxed)
        );
        let observed = observations.lock().unwrap();
        assert_eq!(vec![1], observed.write_sizes);
        assert_eq!(1, observed.abort_calls);
        assert_eq!(0, observed.close_calls);
        assert!(writer.writer.is_none());
        assert!(writer.current_indexer.is_none());
    }

    #[rstest::rstest]
    #[case::flat(FormatType::Flat)]
    #[case::primary_key(FormatType::PrimaryKey)]
    #[tokio::test]
    async fn test_encoding_error_classification(
        #[case] format: FormatType,
        #[values(false, true)] finish_file: bool,
        #[values(false, true)] cancelled: bool,
    ) {
        let mut env = TestEnv::new().await;
        let metadata = Arc::new(sst_region_metadata());
        let mut metrics = Metrics::new(WriteType::Compaction);
        let mut writer = ParquetWriter::new_with_object_store(
            env.init_object_store_manager(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            RegionFilePathFactory::new(String::new(), PathType::Bare),
            &mut metrics,
        )
        .await;
        let batch = new_record_batch_by_range(&["a", "b"], 0, 4);
        let converter = match format {
            FormatType::Narthex => unreachable!("Parquet writer test"),
            FormatType::Flat => FlatBatchConverter::Flat(FlatWriteFormat::new(
                metadata.clone(),
                &FlatSchemaOptions::default(),
            )),
            FormatType::PrimaryKey => FlatBatchConverter::PrimaryKey {
                format: PrimaryKeyWriteFormat::new(metadata.clone()),
                num_fields: metadata.field_columns().count(),
            },
        };
        let schema = converter.convert_batch(&batch).unwrap().schema();
        let opts = WriteOptions {
            // A full row group joins the previous task in append_flat_batch;
            // a partial group joins it in finish_current_file instead.
            row_group_size: batch.num_rows() + usize::from(finish_file),
            encode_parallelism: 2,
            ..Default::default()
        };
        let SstArrowWriter::Parallel(parallel) =
            writer.maybe_init_writer(&schema, &opts).await.unwrap()
        else {
            panic!("expected parallel encoding");
        };
        let task = common_runtime::spawn_blocking_compact(move || {
            let source: Box<dyn std::error::Error + Send + Sync> = if cancelled {
                Box::new(Cancelled)
            } else {
                Box::new(std::io::Error::other("encoding failed"))
            };
            Err(ParquetError::External(source))
        });
        // No SST-level cancellation handle: only the encoder's error can report cancellation.
        parallel.set_encoding_tasks_for_test(vec![task]);
        let source =
            FlatSource::new_stream(batch.schema(), Box::pin(futures::stream::iter([Ok(batch)])));
        let error = match format {
            FormatType::Narthex => unreachable!("Parquet writer test"),
            FormatType::Flat => writer.write_all_flat(source, None, &opts).await,
            FormatType::PrimaryKey => {
                writer
                    .write_all_flat_as_primary_key(source, None, &opts)
                    .await
            }
        }
        .unwrap_err();
        if cancelled {
            assert!(matches!(error, Error::SstWriteCancelled { .. }));
        } else {
            assert!(
                matches!(error, Error::WriteParquet { error: ParquetError::External(ref source), .. }
                if source.downcast_ref::<std::io::Error>().is_some_and(|error| error.to_string() == "encoding failed"))
            );
        }
        assert!(writer.writer.is_none());
        assert!(writer.current_indexer.is_none());
        assert_eq!(0, writer.bytes_written.load(Ordering::Relaxed));
    }

    #[rstest::rstest]
    #[case::flat(FormatType::Flat)]
    #[case::primary_key(FormatType::PrimaryKey)]
    #[tokio::test]
    async fn test_cancel_pending_source(
        #[case] format: FormatType,
        #[values(1, 2)] parallelism: usize,
    ) {
        let mut env = TestEnv::new().await;
        let metadata = Arc::new(sst_region_metadata());
        let cancellation = CancellationToken::new();
        let mut metrics = Metrics::new(WriteType::Compaction);
        let mut writer = ParquetWriter::new_with_object_store(
            env.init_object_store_manager(),
            metadata,
            IndexConfig::default(),
            NoopIndexBuilder,
            RegionFilePathFactory::new(String::new(), PathType::Bare),
            &mut metrics,
        )
        .await
        .with_cancellation(Some(cancellation.clone()));
        let batch = new_record_batch_by_range(&["a", "b"], 0, 4);
        let schema = batch.schema();
        let source = FlatSource::new_stream(
            schema,
            Box::pin(async_stream::try_stream! {
                yield batch;
                futures::future::pending::<()>().await;
            }),
        );
        let opts = WriteOptions {
            row_group_size: 8,
            encode_parallelism: parallelism,
            ..Default::default()
        };
        let mut write = Box::pin(async {
            match format {
                FormatType::Narthex => unreachable!("Parquet writer test"),
                FormatType::Flat => writer.write_all_flat(source, None, &opts).await,
                FormatType::PrimaryKey => {
                    writer
                        .write_all_flat_as_primary_key(source, None, &opts)
                        .await
                }
            }
        });
        assert!(futures::poll!(write.as_mut()).is_pending());
        cancellation.cancel();
        let error = timeout(Duration::from_secs(5), write)
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, Error::SstWriteCancelled { .. }));
        assert!(writer.writer.is_none());
    }

    /// Controlled comparison: identical batches and cancellation point, changing
    /// only whether the writer observes cancellation.
    #[rstest::rstest]
    #[case::flat(FormatType::Flat)]
    #[case::primary_key(FormatType::PrimaryKey)]
    #[tokio::test]
    async fn test_batch_cancellation_ablation(
        #[case] format: FormatType,
        #[values(1, 2)] parallelism: usize,
    ) {
        for enabled in [false, true] {
            let mut env = TestEnv::new().await;
            let cancellation = CancellationToken::new();
            let mut metrics = Metrics::new(WriteType::Compaction);
            let mut writer = ParquetWriter::new_with_object_store(
                env.init_object_store_manager(),
                Arc::new(sst_region_metadata()),
                IndexConfig::default(),
                NoopIndexBuilder,
                RegionFilePathFactory::new(String::new(), PathType::Bare),
                &mut metrics,
            )
            .await
            .with_cancellation(enabled.then(|| cancellation.clone()));
            let batch = new_record_batch_by_range(&["a", "b"], 0, 4);
            let consumed = Arc::new(AtomicUsize::new(0));
            let observed = consumed.clone();
            let source = FlatSource::new_stream(
                batch.schema(),
                Box::pin(async_stream::try_stream! {
                    for i in 0..32 {
                        if i == 1 { cancellation.cancel(); }
                        observed.fetch_add(1, Ordering::Relaxed);
                        yield new_record_batch_by_range(&["a", "b"], i * 8, i * 8 + 8);
                    }
                }),
            );
            let opts = WriteOptions {
                row_group_size: 8,
                encode_parallelism: parallelism,
                ..Default::default()
            };
            let result = match format {
                FormatType::Narthex => unreachable!("Parquet writer test"),
                FormatType::Flat => writer.write_all_flat(source, None, &opts).await,
                FormatType::PrimaryKey => {
                    writer
                        .write_all_flat_as_primary_key(source, None, &opts)
                        .await
                }
            };
            if enabled {
                assert!(result.is_err());
                assert_eq!(2, consumed.load(Ordering::Relaxed));
                assert!(writer.writer.is_none());
            } else {
                assert_eq!(
                    256,
                    result
                        .unwrap()
                        .iter()
                        .map(|info| info.num_rows)
                        .sum::<usize>()
                );
                assert_eq!(32, consumed.load(Ordering::Relaxed));
            }
        }
    }

    #[rstest::rstest]
    #[case::flat(FormatType::Flat)]
    #[case::primary_key(FormatType::PrimaryKey)]
    #[tokio::test]
    async fn test_source_error_waits_for_encoding_cleanup(
        #[case] format: FormatType,
        #[values(false, true)] cancel_source: bool,
    ) {
        let mut env = TestEnv::new().await;
        let metadata = Arc::new(sst_region_metadata());
        let cancellation = CancellationToken::new();
        let mut metrics = Metrics::new(WriteType::Compaction);
        let mut writer = ParquetWriter::new_with_object_store(
            env.init_object_store_manager(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            RegionFilePathFactory::new("".to_string(), PathType::Bare),
            &mut metrics,
        )
        .await
        .with_cancellation(Some(cancellation.clone()));
        let opts = WriteOptions {
            row_group_size: 8,
            encode_parallelism: 2,
            ..Default::default()
        };
        let batch = new_record_batch_by_range(&["a", "b"], 0, 4);
        let retained_field = Arc::downgrade(batch.column(2));
        let converter = match format {
            FormatType::Narthex => unreachable!("Parquet writer test"),
            FormatType::Flat => FlatBatchConverter::Flat(FlatWriteFormat::new(
                metadata.clone(),
                &FlatSchemaOptions::default(),
            )),
            FormatType::PrimaryKey => FlatBatchConverter::PrimaryKey {
                format: PrimaryKeyWriteFormat::new(metadata.clone()),
                num_fields: metadata.field_columns().count(),
            },
        };
        let encoding_batch = converter.convert_batch(&batch).unwrap();
        let encoding_schema = encoding_batch.schema();
        let (_, factory) = ArrowWriter::try_new(Vec::new(), encoding_schema.clone(), None)
            .unwrap()
            .into_serialized_writer()
            .unwrap();
        let columns = factory.create_column_writers(0).unwrap();
        let runtime: common_runtime::Runtime = common_runtime::Builder::default()
            .worker_threads(1)
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let queued_batch = encoding_batch.clone();
        let running = runtime.spawn_blocking(move || {
            started_tx.send(()).unwrap();
            release_rx.blocking_recv().unwrap();
            drop((encoding_batch, columns));
            Err(ParquetError::General(
                "cleanup encoding failure".to_string(),
            ))
        });
        timeout(Duration::from_secs(10), started_rx)
            .await
            .unwrap()
            .unwrap();
        let queued_started = Arc::new(AtomicBool::new(false));
        let queued_started_task = queued_started.clone();
        let queued = runtime.spawn_blocking(move || {
            queued_started_task.store(true, Ordering::SeqCst);
            drop(queued_batch);
            Ok((Vec::new(), Vec::new()))
        });
        let SstArrowWriter::Parallel(parallel) = writer
            .maybe_init_writer(&encoding_schema, &opts)
            .await
            .unwrap()
        else {
            panic!("expected parallel encoding");
        };
        // Controlled real tasks represent the previous row group in flight.
        parallel.set_encoding_tasks_for_test(vec![running, queued]);
        let source = FlatSource::new_stream(
            batch.schema(),
            Box::pin(async_stream::try_stream! {
                yield batch;
                if cancel_source { futures::future::pending::<()>().await; }
                Err(InvalidRecordBatchSnafu { reason: "source read failed" }.build())?;
            }),
        );
        let memory = new_compaction_memory_manager(1024 * 1024);
        let budget = memory.try_acquire(memory.limit_bytes()).unwrap();
        let mut write = Box::pin(async {
            let _budget = budget;
            match format {
                FormatType::Narthex => unreachable!("Parquet writer test"),
                FormatType::Flat => writer.write_all_flat(source, None, &opts).await,
                FormatType::PrimaryKey => {
                    writer
                        .write_all_flat_as_primary_key(source, None, &opts)
                        .await
                }
            }
        });
        // The next row group is buffered, then the source fails. No codec timing
        // or I/O wait can make the old indexer-only cleanup pass this assertion.
        assert!(futures::poll!(write.as_mut()).is_pending());
        if cancel_source {
            cancellation.cancel();
            assert!(futures::poll!(write.as_mut()).is_pending());
        }
        assert!(memory.try_acquire(memory.limit_bytes()).is_none());
        assert!(retained_field.upgrade().is_some());
        release_tx.send(()).unwrap();
        let error = timeout(Duration::from_secs(10), write)
            .await
            .unwrap()
            .unwrap_err();
        if cancel_source {
            assert!(matches!(error, Error::SstWriteCancelled { .. }));
        } else {
            assert!(
                matches!(error, Error::InvalidRecordBatch { reason, .. } if reason == "source read failed")
            );
        }
        assert!(!queued_started.load(Ordering::SeqCst));
        assert!(retained_field.upgrade().is_none());
        assert!(memory.try_acquire(memory.limit_bytes()).is_some());
        assert!(writer.writer.is_none());
        assert_eq!(0, writer.bytes_written.load(Ordering::Relaxed));
    }

    /// JSON settings that keep every path in the Variant remainder, so the writer captures
    /// a remainder shape for each row.
    fn json2_path_settings() -> datatypes::json::JsonSettings {
        datatypes::json::JsonSettings::try_new(Vec::new(), Some(0)).unwrap()
    }

    fn json2_path_metadata() -> std::result::Result<RegionMetadataRef, Box<dyn std::error::Error>> {
        use api::v1::SemanticType;
        use datatypes::data_type::ConcreteDataType;
        use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
        use datatypes::schema::{ColumnSchema, SkippingIndexOptions};
        use datatypes::types::json_type::JsonNativeType;
        use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
        use store_api::storage::RegionId;

        let mut json_column =
            ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
        json_column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            json2_path_settings(),
        ))));
        json_column.set_path_index_options(&SkippingIndexOptions::new(
            2,
            0.01,
            Default::default(),
        )?)?;
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: json_column,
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
            });
        Ok(Arc::new(builder.build()?))
    }

    /// Builds the flat batch of `documents` with the real JSON2 vector builder. When `shaped`
    /// is set, the builder captures the writer-internal remainder shape of every row.
    fn json2_path_batch(
        metadata: &RegionMetadata,
        documents: &[serde_json::Value],
        shaped: bool,
    ) -> std::result::Result<RecordBatch, Box<dyn std::error::Error>> {
        use api::v1::OpType;
        use datatypes::arrow::array::{
            BinaryDictionaryBuilder, TimestampMillisecondArray, UInt8Array, UInt64Array,
        };
        use datatypes::arrow::datatypes::UInt32Type;
        use datatypes::vectors::json::enable_json2_remainder_shape_capture;

        use crate::sst::to_flat_sst_arrow_schema;

        let settings = json2_path_settings();
        let mut builder = metadata.column_metadatas[0]
            .column_schema
            .create_mutable_vector_for_write(documents.len());
        if shaped {
            enable_json2_remainder_shape_capture(builder.as_mut(), documents.len());
        }
        for document in documents {
            let value = settings.encode(document.clone())?;
            builder.try_push_value_ref(&value.as_value_ref())?;
        }
        let json = builder.to_vector().to_arrow_array();

        let mut options = FlatSchemaOptions::default();
        options
            .concretized_json_types
            .insert("j".to_string(), json.data_type().clone());
        let schema = to_flat_sst_arrow_schema(metadata, &options);
        let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
        for _ in documents {
            keys.append(b"series")?;
        }
        Ok(RecordBatch::try_new(
            schema,
            vec![
                json,
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    0..documents.len() as i64,
                )),
                Arc::new(keys.finish()),
                Arc::new(UInt64Array::from_value(1, documents.len())),
                Arc::new(UInt8Array::from_value(OpType::Put as u8, documents.len())),
            ],
        )?)
    }

    /// Writes one flat SST with the real indexer builder and returns its index counters.
    async fn write_json2_path_sst(
        env: &TestEnv,
        store: ObjectStore,
        metadata: RegionMetadataRef,
        batch: RecordBatch,
        dir: &str,
    ) -> (SstInfo, crate::sst::index::json_path::PathTermsStats) {
        use crate::region::options::IndexOptions;
        use crate::sst::index::registry::IndexRegistry;
        use crate::sst::index::{IndexBuildType, IndexerBuilderImpl};
        use crate::test_util::sst_util::new_flat_source_from_record_batches;

        let path_provider = RegionFilePathFactory::new(dir.to_string(), PathType::Bare);
        let puffin_manager = env
            .get_puffin_manager()
            .build(store.clone(), path_provider.clone());
        let builder = IndexerBuilderImpl {
            index_build_inputs: None,
            build_type: IndexBuildType::Flush,
            metadata: metadata.clone(),
            puffin_manager,
            write_cache_enabled: false,
            intermediate_manager: env.get_intermediate_manager(),
            index_options: IndexOptions::default(),
            registry: Arc::new(IndexRegistry::new(
                Default::default(),
                Default::default(),
                Default::default(),
            )),
        };
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            store,
            metadata,
            IndexConfig::default(),
            builder,
            path_provider,
            &mut metrics,
        )
        .await;
        let source = new_flat_source_from_record_batches(vec![batch]);
        let info = writer
            .write_all_flat(source, None, &WriteOptions::default())
            .await
            .unwrap()
            .remove(0);
        // Finishing the file drops the indexer's creators, so read their counters from the writer.
        (info, writer.json_path_term_stats)
    }

    async fn open_json2_path_index(
        env: &TestEnv,
        store: ObjectStore,
        metadata: &RegionMetadataRef,
        info: &SstInfo,
        dir: &str,
    ) -> Vec<u8> {
        use common_base::range_read::RangeReader;
        use puffin::puffin_manager::{PuffinManager, PuffinReader};

        use crate::sst::file::{RegionFileId, RegionIndexId};

        let path_provider = RegionFilePathFactory::new(dir.to_string(), PathType::Bare);
        let manager = env.get_puffin_manager().build(store, path_provider);
        let index_id = RegionIndexId::new(RegionFileId::new(metadata.region_id, info.file_id), 0);
        let reader = manager.reader(&index_id).await.unwrap();
        let blob = reader.blob(&index::json_path::blob_name(0)).await.unwrap();
        let length = blob.metadata().length as u64;
        blob.reader()
            .await
            .unwrap()
            .read(0..length)
            .await
            .unwrap()
            .to_vec()
    }

    #[tokio::test]
    async fn test_json2_path_index_reads_writer_remainder_shapes() {
        use datatypes::arrow::array::StructArray;
        use datatypes::extension::json::JSON2_REMAINDER_FIELD_NAME;
        use datatypes::vectors::json::remainder_shape;
        use index::json_path::{Directory, Edge};
        use serde_json::json;

        use crate::access_layer::FilePathProvider;
        use crate::sst::file::RegionFileId;

        let mut env = TestEnv::new().await;
        let store = env.init_object_store_manager();
        let metadata = json2_path_metadata().unwrap();
        let documents = vec![
            json!({"a": {"x": 1}, "b": {"c": [1, 2]}}),
            json!({"a": {"y": 2}, "b": {"c": [3]}}),
            json!({"a": {"x": 3}, "b": {"c": [4]}}),
            json!({"a": {"y": 4}, "b": {"c": [5]}}),
        ];

        let plain = json2_path_batch(&metadata, &documents, false).unwrap();
        let shaped = json2_path_batch(&metadata, &documents, true).unwrap();
        let plain_schema = plain.schema();
        let plain_root = plain
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(remainder_shape(plain_root).is_none());
        let shaped_root = shaped
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(remainder_shape(shaped_root).is_some());
        let (shaped_info, shaped_stats) =
            write_json2_path_sst(&env, store.clone(), metadata.clone(), shaped, "json2-shape")
                .await;
        assert_eq!(shaped_info.num_rows, documents.len());
        assert_eq!(shaped_stats.rows, documents.len());
        assert_eq!(shaped_stats.shaped_rows, documents.len());
        assert_eq!(shaped_stats.fallback_rows, 0);
        assert_eq!(shaped_stats.unknown_rows, 0);
        assert_eq!(shaped_stats.registered_shapes, 4);
        assert_eq!(shaped_stats.skipped_registrations, 0);

        let (plain_info, plain_stats) =
            write_json2_path_sst(&env, store.clone(), metadata.clone(), plain, "json2-plain").await;
        assert_eq!(plain_info.num_rows, documents.len());
        assert_eq!(plain_stats.rows, documents.len());
        assert_eq!(plain_stats.shaped_rows, 0);
        assert_eq!(plain_stats.fallback_rows, documents.len());

        let shaped_blob =
            open_json2_path_index(&env, store.clone(), &metadata, &shaped_info, "json2-shape")
                .await;
        let plain_blob =
            open_json2_path_index(&env, store.clone(), &metadata, &plain_info, "json2-plain").await;
        let shaped_directory = Directory::parse(&shaped_blob, 0, documents.len() as u64).unwrap();
        let plain_directory = Directory::parse(&plain_blob, 0, documents.len() as u64).unwrap();
        for path in [
            vec![Edge::Field("a")],
            vec![Edge::Field("b"), Edge::Field("c"), Edge::ArrayElement],
            vec![Edge::Field("a"), Edge::Field("x")],
            vec![Edge::Field("a"), Edge::Field("y")],
            vec![Edge::Field("missing")],
        ] {
            assert_eq!(
                shaped_directory.lookup(&path),
                plain_directory.lookup(&path)
            );
        }
        assert_eq!(
            shaped_directory.lookup(&[Edge::Field("a")]),
            Some(std::iter::once(0..4).collect())
        );
        assert_eq!(
            shaped_directory.lookup(&[Edge::Field("a"), Edge::Field("x")]),
            Some(std::iter::once(0..4).collect())
        );
        assert_eq!(
            shaped_directory.lookup(&[Edge::Field("a"), Edge::Field("y")]),
            Some(std::iter::once(0..4).collect())
        );
        assert_eq!(
            shaped_directory.lookup(&[Edge::Field("missing")]),
            Some(vec![])
        );

        let path = RegionFilePathFactory::new("json2-shape".to_string(), PathType::Bare)
            .build_sst_file_path(RegionFileId::new(metadata.region_id, shaped_info.file_id));
        let bytes = store.read(&path).await.unwrap().to_bytes();
        let file_schema =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .schema()
                .clone();
        assert_eq!(file_schema.fields().len(), plain_schema.fields().len());
        let DataType::Struct(children) = file_schema.field(0).data_type() else {
            panic!("expected a JSON2 struct column");
        };
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].name().as_str(), JSON2_REMAINDER_FIELD_NAME);
        let parquet_schema = shaped_info
            .file_metadata
            .as_ref()
            .unwrap()
            .file_metadata()
            .schema_descr();
        assert!(
            parquet_schema
                .columns()
                .iter()
                .all(|column| column.name() != "__remainder_shape")
        );
    }
}
