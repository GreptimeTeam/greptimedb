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

use std::io::Write;

use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use futures::future::BoxFuture;
use object_store::{ObjectStore, Writer};
use parquet::arrow::ArrowWriter;
use parquet::arrow::async_writer::AsyncFileWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use snafu::{IntoError, ResultExt, ensure};
use tokio_util::sync::CancellationToken;

use crate::error::{self, Result};
use crate::packed_writer::{
    PackedTableWriter, max_retained_bytes, split_chunks, upload_chunk_bytes, upload_retained_bytes,
};

/// Destination creation policy; conditional failures never authorize path deletion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParquetCreationPolicy {
    Overwrite,
    IfNotExists,
}

/// Limits for one Parquet file. Flush thresholds are not hard memory caps.
///
/// The writer keeps the statistics and page indexes of all row groups until the file is
/// finished. A file with limits has statistics only for numbers and times, so that this
/// memory depends on the number of pages and not on the values. Truncated statistics do
/// not ensure that, since Parquet keeps a largest value that it cannot shorten.
#[derive(Clone, Copy, Debug)]
pub struct ParquetWriterLimits {
    /// Maximum rows in a row group.
    pub row_group_rows: usize,
    /// Flush when encoder memory or encoded size reaches this threshold.
    pub flush_threshold_bytes: usize,
    /// Maximum row groups retained in the file footer.
    pub max_row_groups: usize,
}

/// Encodes batches on a blocking runtime and writes one object-store file.
/// Callers must await each operation before aborting; dropping an in-flight
/// operation can leave a filesystem worker running after cleanup.
pub struct ParquetFileWriter {
    encoder: Option<ArrowWriter<Vec<u8>>>,
    output: ParquetOutput,
    rows: u64,
    limits: Option<ParquetWriterLimits>,
}

impl ParquetFileWriter {
    /// Open a file using COPY's encoding settings. Destination ownership and
    /// overwrite policy belong to the caller. None preserves Parquet's defaults.
    pub async fn open(
        schema: SchemaRef,
        store: ObjectStore,
        path: &str,
        concurrency: usize,
        limits: Option<ParquetWriterLimits>,
    ) -> Result<Self> {
        Self::open_with_creation(
            schema,
            store,
            path,
            concurrency,
            limits,
            ParquetCreationPolicy::Overwrite,
        )
        .await
    }

    /// Open with a conditional policy only when the caller verified backend support.
    pub async fn open_with_creation(
        schema: SchemaRef,
        store: ObjectStore,
        path: &str,
        concurrency: usize,
        limits: Option<ParquetWriterLimits>,
        creation: ParquetCreationPolicy,
    ) -> Result<Self> {
        let encoder = build_encoder(schema, limits, FloatEncoding::Dictionary, path)?;
        Ok(Self {
            encoder: Some(encoder),
            output: ParquetOutput::open(store, path, concurrency, creation).await?,
            rows: 0,
            limits,
        })
    }

    /// Encode into a request-owned pack or standalone destination.
    pub fn open_packed(
        schema: SchemaRef,
        limits: Option<ParquetWriterLimits>,
        packed: PackedTableWriter,
    ) -> Result<Self> {
        Ok(Self {
            encoder: Some(build_encoder(
                schema,
                limits,
                FloatEncoding::Dictionary,
                packed.path(),
            )?),
            output: ParquetOutput::packed(packed),
            rows: 0,
            limits,
        })
    }

    /// Write a batch, enforcing file limits across batch and row-group boundaries.
    pub async fn write(
        &mut self,
        batch: RecordBatch,
        cancellation: Option<&CancellationToken>,
    ) -> Result<()> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            check_cancelled(cancellation)?;
            let mut encoder = self.encoder.take().ok_or_else(|| {
                error::WriteParquetSnafu {
                    path: &self.output.path,
                }
                .into_error(ParquetError::General("Parquet writer is closed".into()))
            })?;
            let len = self.limits.map_or(batch.num_rows() - offset, |limits| {
                (limits.row_group_rows - encoder.in_progress_rows()).min(batch.num_rows() - offset)
            });
            let slice = batch.slice(offset, len);
            let limits = self.limits;
            let path = self.output.path.clone();
            let (encoder, bytes) = common_runtime::spawn_blocking_global(move || {
                if let Some(limits) = limits {
                    ensure!(
                        encoder.flushed_row_groups().len() < limits.max_row_groups,
                        error::ParquetWriterResourceSnafu {
                            reason: "Parquet row-group metadata budget exceeded"
                        }
                    );
                }
                encoder
                    .write(&slice)
                    .context(error::WriteParquetSnafu { path: &path })?;
                if limits.is_some_and(|limits| {
                    encoder.memory_size() >= limits.flush_threshold_bytes
                        || encoder.in_progress_size() >= limits.flush_threshold_bytes
                }) {
                    encoder
                        .flush()
                        .context(error::WriteParquetSnafu { path: &path })?;
                }
                // Draining preserves ArrowWriter's cumulative file offsets.
                let bytes = std::mem::take(encoder.inner_mut());
                Ok::<_, error::Error>((encoder, bytes))
            })
            .await
            .context(error::JoinHandleSnafu)??;
            self.encoder = Some(encoder);
            check_cancelled(cancellation)?;
            self.output.write(bytes.into()).await?;
            check_cancelled(cancellation)?;
            self.rows += len as u64;
            offset += len;
        }
        Ok(())
    }

    /// Write the footer and close the file. Retains the handle for cleanup on error.
    pub async fn finish(&mut self, cancellation: Option<&CancellationToken>) -> Result<()> {
        check_cancelled(cancellation)?;
        let mut encoder = self.encoder.take().ok_or_else(|| {
            error::WriteParquetSnafu {
                path: &self.output.path,
            }
            .into_error(ParquetError::General("Parquet writer is closed".into()))
        })?;
        let path = self.output.path.clone();
        let bytes = common_runtime::spawn_blocking_global(move || {
            encoder
                .finish()
                .context(error::WriteParquetSnafu { path: &path })?;
            Ok::<_, error::Error>(std::mem::take(encoder.inner_mut()))
        })
        .await
        .context(error::JoinHandleSnafu)??;
        self.output.write(bytes.into()).await?;
        check_cancelled(cancellation)?;
        self.output.close(self.rows, cancellation).await
    }

    /// Abort after all in-flight operations complete. Preserve ambiguous commits;
    /// conditional callers delegate cleanup exclusively to the backend.
    pub async fn abort(self) -> Result<()> {
        self.output.abort().await
    }
}

enum ParquetSink {
    Object { writer: Writer, store: ObjectStore },
    Packed(Box<PackedTableWriter>),
}

/// Destination of one Parquet stream, with the state its cleanup depends on.
pub(crate) struct ParquetOutput {
    sink: ParquetSink,
    path: String,
    creation: ParquetCreationPolicy,
    close_started: bool,
    written: u64,
}

impl ParquetOutput {
    pub(crate) async fn open(
        store: ObjectStore,
        path: &str,
        concurrency: usize,
        creation: ParquetCreationPolicy,
    ) -> Result<Self> {
        let writer = store
            .writer_with(path)
            .concurrent(concurrency)
            .chunk(upload_chunk_bytes(&store))
            .if_not_exists(creation == ParquetCreationPolicy::IfNotExists)
            .await
            .context(error::WriteObjectSnafu { path })?;
        Ok(Self {
            sink: ParquetSink::Object { writer, store },
            path: path.to_owned(),
            creation,
            close_started: false,
            written: 0,
        })
    }

    pub(crate) fn packed(packed: PackedTableWriter) -> Self {
        Self {
            path: packed.path().to_owned(),
            sink: ParquetSink::Packed(Box::new(packed)),
            creation: ParquetCreationPolicy::IfNotExists,
            close_started: false,
            written: 0,
        }
    }

    pub(crate) fn path(&self) -> &str {
        &self.path
    }

    /// Returns the bytes retained in memory before [`Self::close`], for a
    /// destination opened with an upload concurrency of one.
    pub(crate) fn buffered_bytes(&self) -> usize {
        match &self.sink {
            ParquetSink::Packed(packed) => packed.buffered_bytes(),
            ParquetSink::Object { store, .. } => upload_retained_bytes(
                store,
                self.creation == ParquetCreationPolicy::IfNotExists,
                self.written,
                upload_chunk_bytes(store),
            ),
        }
    }

    /// Returns the most bytes that [`Self::buffered_bytes`] reports from now on.
    pub(crate) fn max_retained_bytes(&self) -> usize {
        match &self.sink {
            ParquetSink::Packed(packed) => packed.max_retained_bytes(),
            ParquetSink::Object { store, .. } => max_retained_bytes(store),
        }
    }

    pub(crate) async fn write(&mut self, bytes: Bytes) -> Result<()> {
        let len = bytes.len() as u64;
        match &mut self.sink {
            ParquetSink::Packed(packed) => packed.write(bytes).await?,
            ParquetSink::Object { writer, store } => {
                let chunk_bytes = upload_chunk_bytes(store);
                let retained_bytes = upload_retained_bytes(
                    store,
                    self.creation == ParquetCreationPolicy::IfNotExists,
                    self.written + len,
                    chunk_bytes,
                );
                for chunk in split_chunks(bytes, self.written, chunk_bytes, retained_bytes) {
                    writer
                        .write(chunk)
                        .await
                        .context(error::WriteObjectSnafu { path: &self.path })?;
                }
            }
        }
        self.written += len;
        Ok(())
    }

    /// Publishes the stream. Retains the handle for [`Self::abort`] on error.
    pub(crate) async fn close(
        &mut self,
        rows: u64,
        cancellation: Option<&CancellationToken>,
    ) -> Result<()> {
        let writer = match &mut self.sink {
            ParquetSink::Packed(packed) => return packed.finish(rows, cancellation).await,
            ParquetSink::Object { writer, .. } => writer,
        };
        self.close_started = true;
        writer
            .close()
            .await
            .context(error::WriteObjectSnafu { path: &self.path })?;
        check_cancelled(cancellation)
    }

    /// Aborts the stream, preserving ambiguous commits.
    pub(crate) async fn abort(mut self) -> Result<()> {
        let (result, store) = match &mut self.sink {
            ParquetSink::Packed(packed) => return packed.abort().await,
            ParquetSink::Object { writer, store } => (writer.abort().await, store),
        };
        if self.creation == ParquetCreationPolicy::Overwrite
            && result.as_ref().is_err_and(|error| {
                error.kind() == object_store::ErrorKind::Unsupported
                    && (!self.close_started
                        || object_store::secure_fs::is_unsynced_overwrite_abort(error))
            })
        {
            let store = store.clone();
            let path = self.path.clone();
            // Secure filesystem writers require dropping the handle before deletion.
            drop(self);
            store
                .delete(&path)
                .await
                .context(error::WriteObjectSnafu { path })?;
        } else {
            result.context(error::WriteObjectSnafu { path: &self.path })?;
        }
        Ok(())
    }
}

/// How the floating point columns of a file are encoded.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum FloatEncoding {
    Dictionary,
    ByteStreamSplit,
}

/// Builds the encoder that defines the Parquet encoding of every export file.
pub(crate) fn build_encoder<W: Write + Send + Default>(
    schema: SchemaRef,
    limits: Option<ParquetWriterLimits>,
    floats: FloatEncoding,
    path: &str,
) -> Result<ArrowWriter<W>> {
    let mut props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_statistics_truncate_length(None)
        .set_column_index_truncate_length(None);
    if let Some(limits) = limits {
        ensure!(
            limits.row_group_rows > 0
                && limits.flush_threshold_bytes > 0
                && limits.max_row_groups > 0,
            error::InvalidParquetWriterLimitsSnafu
        );
        props = props
            .set_max_row_group_row_count(Some(limits.row_group_rows))
            .set_max_row_group_bytes(None)
            .set_statistics_enabled(EnabledStatistics::None);
        for field in schema.fields() {
            if field.data_type().is_primitive() {
                let column = ColumnPath::new(vec![field.name().clone()]);
                props = props.set_column_statistics_enabled(column, EnabledStatistics::Page);
            }
        }
    }
    for field in schema.fields() {
        if matches!(field.data_type(), DataType::Timestamp(_, _)) {
            let column = ColumnPath::new(vec![field.name().clone()]);
            props = props
                .set_column_dictionary_enabled(column.clone(), false)
                .set_column_encoding(column, Encoding::DELTA_BINARY_PACKED);
        } else if floats == FloatEncoding::ByteStreamSplit && field.data_type().is_floating() {
            let column = ColumnPath::new(vec![field.name().clone()]);
            props = props
                .set_column_dictionary_enabled(column.clone(), false)
                .set_column_encoding(column, Encoding::BYTE_STREAM_SPLIT);
        }
    }
    let encoder = ArrowWriter::try_new(W::default(), schema, Some(props.build()))
        .context(error::WriteParquetSnafu { path })?;
    Ok(encoder)
}

pub(crate) fn check_cancelled(cancellation: Option<&CancellationToken>) -> Result<()> {
    ensure!(
        cancellation.is_none_or(|token| !token.is_cancelled()),
        error::ParquetWriteCancelledSnafu
    );
    Ok(())
}

/// Bridges opendal [Writer] with parquet [AsyncFileWriter].
pub struct AsyncWriter {
    inner: Writer,
}

impl AsyncWriter {
    /// Create a [`AsyncWriter`] by given [`Writer`].
    pub fn new(writer: Writer) -> Self {
        Self { inner: writer }
    }
}

impl AsyncFileWriter for AsyncWriter {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            self.inner
                .write(bs)
                .await
                .map_err(|err| ParquetError::External(Box::new(err)))
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            self.inner
                .close()
                .await
                .map(|_| ())
                .map_err(|err| ParquetError::External(Box::new(err)))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, TimestampMillisecondArray};
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::file_format::parquet::stream_to_parquet;
    use crate::packed_writer::FS_WRITE_BYTES;

    fn batch() -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "value",
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)]))
                    as arrow::array::ArrayRef,
            ),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![1, 2, 3, 4])),
            ),
        ])
        .unwrap()
    }

    async fn read(store: &ObjectStore, path: &str) -> ParquetRecordBatchReaderBuilder<Bytes> {
        ParquetRecordBatchReaderBuilder::try_new(store.read(path).await.unwrap().to_bytes())
            .unwrap()
    }

    #[tokio::test]
    async fn abort_preserves_collisions_and_ambiguous_commits() {
        use object_store::layers::mock::{MockLayerBuilder, MockWriterFactory, oio};

        struct AmbiguousCommit(oio::Writer);
        impl oio::Write for AmbiguousCommit {
            async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
                self.0.write(bytes).await
            }
            async fn close(
                &mut self,
            ) -> object_store::Result<object_store::layers::mock::Metadata> {
                self.0.close().await?;
                Err(object_store::Error::new(
                    object_store::ErrorKind::Unexpected,
                    "lost close reply",
                ))
            }
            async fn abort(&mut self) -> object_store::Result<()> {
                Err(object_store::Error::new(
                    object_store::ErrorKind::Unsupported,
                    "cannot abort",
                ))
            }
        }

        for (creation, existing) in [
            (ParquetCreationPolicy::Overwrite, false),
            (ParquetCreationPolicy::IfNotExists, false),
            (ParquetCreationPolicy::IfNotExists, true),
        ] {
            let directory = common_test_util::temp_dir::create_temp_dir("conditional_parquet");
            let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
                .unwrap()
                .build_operator();
            let path = "conditional.parquet";
            if existing {
                store.write(path, "original").await.unwrap();
            }
            let factory: MockWriterFactory =
                Arc::new(|_, _, writer| Box::new(AmbiguousCommit(writer)));
            let store = store.layer(
                MockLayerBuilder::default()
                    .writer_factory(factory)
                    .build()
                    .unwrap(),
            );
            let mut writer = ParquetFileWriter::open_with_creation(
                batch().schema(),
                store.clone(),
                path,
                1,
                None,
                creation,
            )
            .await
            .unwrap();
            writer.write(batch(), None).await.unwrap();
            assert!(writer.finish(None).await.is_err());
            assert!(writer.abort().await.is_err());
            if existing {
                assert_eq!(
                    store.read(path).await.unwrap().to_bytes(),
                    Bytes::from_static(b"original")
                );
            } else {
                assert_eq!(
                    read(&store, path)
                        .await
                        .metadata()
                        .file_metadata()
                        .num_rows(),
                    4
                );
            }
        }
    }

    #[tokio::test]
    async fn overwrite_abort_deletes_after_unsynced_close() {
        use object_store::layers::mock::{MockLayerBuilder, MockWriterFactory, oio};

        struct FailedClose(oio::Writer);
        impl oio::Write for FailedClose {
            async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
                self.0.write(bytes).await
            }
            async fn close(
                &mut self,
            ) -> object_store::Result<object_store::layers::mock::Metadata> {
                Err(object_store::Error::new(
                    object_store::ErrorKind::Unexpected,
                    "close failed before sync",
                ))
            }
            async fn abort(&mut self) -> object_store::Result<()> {
                self.0.abort().await
            }
        }

        let directory = common_test_util::temp_dir::create_temp_dir("unsynced_parquet");
        let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
            .unwrap()
            .build_operator();
        let path = "partial.parquet";
        let factory: MockWriterFactory = Arc::new(|_, _, writer| Box::new(FailedClose(writer)));
        let store = store.layer(
            MockLayerBuilder::default()
                .writer_factory(factory)
                .build()
                .unwrap(),
        );
        let mut writer = ParquetFileWriter::open(batch().schema(), store.clone(), path, 1, None)
            .await
            .unwrap();
        writer.write(batch(), None).await.unwrap();
        assert!(writer.finish(None).await.is_err());
        assert!(store.exists(path).await.unwrap());
        writer.abort().await.unwrap();
        assert!(!store.exists(path).await.unwrap());
    }

    #[tokio::test]
    async fn large_footer_flush_uses_bounded_submissions_in_one_parquet_stream() {
        use std::sync::Mutex;

        use object_store::layers::mock::{
            MockLayerBuilder, MockWriterFactory, ObservedWriter, WriterObservations,
        };
        let directory = common_test_util::temp_dir::create_temp_dir("bounded_parquet");
        let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
            .unwrap()
            .build_operator();
        let observations = Arc::new(Mutex::new(WriterObservations::default()));
        let factory: MockWriterFactory = Arc::new({
            let observations = observations.clone();
            move |_, _, writer| Box::new(ObservedWriter::new(writer, observations.clone()))
        });
        let store = store.layer(
            MockLayerBuilder::default()
                .writer_factory(factory)
                .build()
                .unwrap(),
        );
        let mut state = 17u64;
        let values = (0..600_000)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as i64
            })
            .collect::<Vec<_>>();
        let array = Arc::new(Int64Array::from(values)) as arrow::array::ArrayRef;
        let batch = RecordBatch::try_from_iter([("a", array.clone()), ("b", array)]).unwrap();
        let mut writer =
            ParquetFileWriter::open(batch.schema(), store.clone(), "large.parquet", 1, None)
                .await
                .unwrap();
        // No storage-layer chunking: observe the application's actual submissions.
        writer.output.sink = ParquetSink::Object {
            writer: store.writer("large.parquet").await.unwrap(),
            store: store.clone(),
        };
        writer.write(batch.clone(), None).await.unwrap();
        writer.finish(None).await.unwrap();
        let sizes = observations.lock().unwrap().write_sizes.clone();
        let limit = FS_WRITE_BYTES;
        assert!(sizes.iter().sum::<usize>() > limit);
        assert!(sizes.iter().all(|size| *size <= limit), "{sizes:?}");
        let actual = read(&store, "large.parquet")
            .await
            .build()
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            arrow::compute::concat_batches(&batch.schema(), &actual).unwrap(),
            batch
        );
    }

    #[tokio::test]
    async fn row_and_byte_limits_split_batches() {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let batch = batch();
        for (row_group_rows, flush_threshold_bytes, split) in [(2, usize::MAX, 3), (100, 1, 2)] {
            let mut writer = ParquetFileWriter::open(
                batch.schema(),
                store.clone(),
                "groups.parquet",
                1,
                Some(ParquetWriterLimits {
                    row_group_rows,
                    flush_threshold_bytes,
                    max_row_groups: 2,
                }),
            )
            .await
            .unwrap();
            writer.write(batch.slice(0, split), None).await.unwrap();
            writer
                .write(batch.slice(split, batch.num_rows() - split), None)
                .await
                .unwrap();
            writer.finish(None).await.unwrap();
            let reader = read(&store, "groups.parquet").await;
            assert_eq!(reader.metadata().num_row_groups(), 2);
            for group in reader.metadata().row_groups() {
                assert_eq!(group.num_rows(), 2);
                assert!(
                    group
                        .columns()
                        .iter()
                        .all(|column| column.statistics().is_some())
                );
                let encodings = group.column(1).encodings().collect::<Vec<_>>();
                assert!(encodings.contains(&Encoding::DELTA_BINARY_PACKED));
                assert!(!encodings.contains(&Encoding::RLE_DICTIONARY));
                assert_eq!(
                    group.column(0).compression(),
                    Compression::ZSTD(ZstdLevel::default())
                );
            }
            let actual = reader
                .build()
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(
                arrow::compute::concat_batches(&batch.schema(), &actual).unwrap(),
                batch
            );
        }
    }

    #[tokio::test]
    async fn oversized_batch_stops_at_footer_limit_and_can_abort() {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let batch = batch();
        let mut writer = ParquetFileWriter::open(
            batch.schema(),
            store.clone(),
            "limited.parquet",
            1,
            Some(ParquetWriterLimits {
                row_group_rows: 2,
                flush_threshold_bytes: usize::MAX,
                max_row_groups: 1,
            }),
        )
        .await
        .unwrap();
        let err = writer.write(batch, None).await.unwrap_err();
        assert!(matches!(err, error::Error::ParquetWriterResource { .. }));
        assert_eq!(err.status_code(), StatusCode::Suspended);
        writer.abort().await.unwrap();
        assert!(!store.exists("limited.parquet").await.unwrap());
    }

    #[tokio::test]
    async fn copy_stream_preserves_values_and_empty_schema() {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let batch = batch();
        for (path, batches) in [
            ("copy.parquet", vec![batch.clone()]),
            ("empty.parquet", vec![]),
        ] {
            let stream = RecordBatchStreamAdapter::new(
                batch.schema(),
                futures::stream::iter(batches.clone().into_iter().map(Ok)),
            );
            assert_eq!(
                stream_to_parquet(Box::pin(stream), store.clone(), path, 2)
                    .await
                    .unwrap(),
                batches.iter().map(RecordBatch::num_rows).sum::<usize>()
            );
            let reader = read(&store, path).await;
            assert_eq!(reader.schema().fields(), batch.schema().fields());
            let actual = reader
                .build()
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(actual, batches);
        }
    }

    #[tokio::test]
    async fn failed_copy_preserves_untouched_securefs_destination() {
        let directory = common_test_util::temp_dir::create_temp_dir("copy_existing");
        let path = directory.path().join("existing.parquet");
        std::fs::write(&path, b"original bytes").unwrap();
        let access = crate::object_store::LocalFileAccess::sandboxed(directory.path()).unwrap();
        let store = crate::object_store::build_backend_for_write(
            &format!("{}/", directory.path().display()),
            &Default::default(),
            &access,
            &crate::object_store::RemoteStorageAccess::unrestricted(),
        )
        .await
        .unwrap();
        let stream = RecordBatchStreamAdapter::new(
            batch().schema(),
            futures::stream::iter(vec![Err(datafusion::error::DataFusionError::Execution(
                "injected input failure".into(),
            ))]),
        );
        let err = stream_to_parquet(Box::pin(stream), store, "existing.parquet", 1)
            .await
            .unwrap_err();
        assert!(matches!(err, error::Error::ReadRecordBatch { .. }));
        assert_eq!(std::fs::read(path).unwrap(), b"original bytes");
    }

    struct PausedFooterWriter {
        inner: object_store::layers::mock::oio::Writer,
        paused: bool,
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        closed: Arc<std::sync::atomic::AtomicBool>,
    }

    impl object_store::layers::mock::oio::Write for PausedFooterWriter {
        async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
            if !self.paused {
                self.paused = true;
                self.started.notify_one();
                self.release.notified().await;
            }
            self.inner.write(bytes).await
        }
        async fn close(&mut self) -> object_store::Result<object_store::layers::mock::Metadata> {
            self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
            self.inner.close().await
        }
        async fn abort(&mut self) -> object_store::Result<()> {
            self.inner.abort().await
        }
    }

    #[tokio::test]
    async fn cancellation_during_footer_write_waits_then_aborts_before_close() {
        use object_store::layers::mock::{MockLayerBuilder, MockWriterFactory};
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let factory: MockWriterFactory = Arc::new({
            let (started, release, closed) = (started.clone(), release.clone(), closed.clone());
            move |_, _, inner| {
                Box::new(PausedFooterWriter {
                    inner,
                    paused: false,
                    started: started.clone(),
                    release: release.clone(),
                    closed: closed.clone(),
                })
            }
        });
        let store = ObjectStore::new(object_store::services::Memory::default())
            .unwrap()
            .layer(
                MockLayerBuilder::default()
                    .writer_factory(factory)
                    .build()
                    .unwrap(),
            );
        let mut writer =
            ParquetFileWriter::open(batch().schema(), store.clone(), "cancel.parquet", 1, None)
                .await
                .unwrap();
        // Force footer bytes through the sink before its close operation.
        writer.output.sink = ParquetSink::Object {
            writer: store.writer_with("cancel.parquet").chunk(1).await.unwrap(),
            store: store.clone(),
        };
        let cancellation = CancellationToken::new();
        let result = {
            let finish = writer.finish(Some(&cancellation));
            tokio::pin!(finish);
            tokio::select! {
                result = &mut finish => panic!("finished before footer write: {result:?}"),
                _ = started.notified() => {},
            }
            cancellation.cancel();
            assert!(futures::poll!(&mut finish).is_pending());
            release.notify_one();
            finish.await
        };
        assert!(matches!(
            result,
            Err(error::Error::ParquetWriteCancelled {})
        ));
        assert!(!closed.load(std::sync::atomic::Ordering::SeqCst));
        writer.abort().await.unwrap();
        assert!(!store.exists("cancel.parquet").await.unwrap());
    }
}
