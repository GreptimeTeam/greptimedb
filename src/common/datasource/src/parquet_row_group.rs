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

//! Parquet files whose row groups are encoded independently of the file.
//!
//! A [`RowGroupEncoder`] encodes row groups on any thread and in any order. The
//! [`RowGroupFile`] it was opened with splices them in ordinal order, so an open
//! file holds no encoder. Strings in dictionaries are encoded by their runs of equal
//! values, mostly distinct floats are split into streams of bytes, and other columns are
//! encoded like by [`ParquetFileWriter`](crate::parquet_writer::ParquetFileWriter).

use std::collections::{BTreeMap, HashSet};
use std::io::Write;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, UInt32Array};
use arrow::datatypes::{DataType, FieldRef, Float32Type, Float64Type, SchemaRef, UInt32Type};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use object_store::ObjectStore;
use parquet::arrow::arrow_writer::{
    ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory, InMemoryPageStore, PageKey,
    PageStore, PageStoreArgs, PageStoreFactory, compute_leaves,
};
use parquet::errors::ParquetError;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::SchemaDescPtr;
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use tokio_util::sync::CancellationToken;

use crate::error::{self, Result};
use crate::packed_writer::{PackedTableWriter, WRITE_BYTES};
use crate::parquet_run_column::{RunColumnChunk, RunColumnWriter};
use crate::parquet_writer::{
    FloatEncoding, ParquetCreationPolicy, ParquetOutput, ParquetWriterLimits, build_encoder,
    check_cancelled,
};

/// One encoded row group, ready to be pushed into its [`RowGroupFile`].
pub struct EncodedRowGroup {
    /// Position of the row group in its file.
    pub ordinal: usize,
    pub rows: u64,
    /// Column chunks in leaf order.
    chunks: Vec<ColumnChunk>,
    /// Encoded size of all column chunks, which is also the memory their pages use.
    pub encoded_bytes: usize,
}

enum ColumnChunk {
    Arrow(ArrowColumnChunk),
    Runs(RunColumnChunk),
}

/// Writes one leaf column.
enum ColumnWriter {
    Arrow(ArrowColumnWriter),
    Runs(RunColumnWriter),
}

#[cfg(test)]
impl EncodedRowGroup {
    pub(crate) fn has_run_columns(&self) -> bool {
        let mut chunks = self.chunks.iter();
        chunks.any(|chunk| matches!(chunk, ColumnChunk::Runs(_)))
    }
}

/// Encodes row groups of one file. Clones share the same immutable state.
#[derive(Clone)]
pub struct RowGroupEncoder {
    factory: Arc<ArrowRowGroupWriterFactory>,
    columns: SchemaDescPtr,
    /// Creates the writers of floating point columns with mostly distinct values.
    split_factory: Arc<ArrowRowGroupWriterFactory>,
    schema: SchemaRef,
    path: Arc<str>,
    limits: Option<ParquetWriterLimits>,
}

impl RowGroupEncoder {
    /// Returns the path of the file, used as an error label.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Starts the row group at `ordinal`, whose rows are then written batch by batch.
    pub fn start(&self, ordinal: usize) -> Result<RowGroupBatchWriter> {
        let writers = self
            .factory
            .create_column_writers(ordinal)
            .context(error::WriteParquetSnafu { path: &*self.path })?;
        Ok(RowGroupBatchWriter {
            writers: writers.into_iter().map(ColumnWriter::Arrow).collect(),
            columns: self.columns.clone(),
            split_factory: self.split_factory.clone(),
            ordinal,
            rows: 0,
            schema: self.schema.clone(),
            path: self.path.clone(),
            limits: self.limits,
        })
    }

    /// Encodes `batches` as the row group at `ordinal`. This is CPU-bound, so
    /// async callers run it on a blocking runtime.
    pub fn encode(
        &self,
        ordinal: usize,
        batches: Vec<RecordBatch>,
        cancellation: Option<&CancellationToken>,
    ) -> Result<EncodedRowGroup> {
        let mut writer = self.start(ordinal)?;
        for batch in batches {
            writer.write_batch(&batch, cancellation)?;
        }
        writer.finish(cancellation)
    }
}

/// One row group that is encoded while its batches arrive, so that a caller needs
/// to hold only one batch at a time. This is CPU-bound, so async callers run it on
/// a blocking runtime. After an error the row group can only be dropped.
pub struct RowGroupBatchWriter {
    /// Column writers in leaf order.
    writers: Vec<ColumnWriter>,
    columns: SchemaDescPtr,
    split_factory: Arc<ArrowRowGroupWriterFactory>,
    ordinal: usize,
    rows: usize,
    schema: SchemaRef,
    path: Arc<str>,
    limits: Option<ParquetWriterLimits>,
}

impl RowGroupBatchWriter {
    /// Encodes the rows of `batch`.
    pub fn write_batch(
        &mut self,
        batch: &RecordBatch,
        cancellation: Option<&CancellationToken>,
    ) -> Result<()> {
        ensure!(
            batch.num_columns() == self.schema.fields().len(),
            error::InvalidRowGroupSnafu {
                path: &*self.path,
                reason: format!(
                    "expected {} columns, got {}",
                    self.schema.fields().len(),
                    batch.num_columns()
                ),
            }
        );
        let rows = self
            .rows
            .checked_add(batch.num_rows())
            .filter(|rows| {
                self.limits
                    .is_none_or(|limits| *rows <= limits.row_group_rows)
            })
            .context(error::ParquetWriterResourceSnafu {
                reason: "Parquet row group exceeds its row limit",
            })?;
        if self.rows == 0 {
            self.choose_float_encoding(batch)?;
        }
        let mut writers = self.writers.iter_mut().zip(self.columns.columns());
        let mut runs = KeyRuns::default();
        for (field, column) in self.schema.fields().iter().zip(batch.columns()) {
            ensure!(
                field.is_nullable() || column.logical_null_count() == 0,
                error::InvalidRowGroupSnafu {
                    path: &*self.path,
                    reason: format!("column '{}' is not nullable", field.name()),
                }
            );
            check_cancelled(cancellation)?;
            if !column.data_type().is_nested()
                && let Some((writer, descr)) = writers.next()
            {
                // Files without limits have statistics of strings, see `build_encoder`.
                if self.rows == 0
                    && self.limits.is_some()
                    && RunColumnWriter::supports(descr, column)
                {
                    *writer = RunColumnWriter::try_new(descr.clone())
                        .map(ColumnWriter::Runs)
                        .context(error::WriteParquetSnafu { path: &*self.path })?;
                }
                write_column(writer, field, column, &mut runs)
                    .context(error::WriteParquetSnafu { path: &*self.path })?;
                continue;
            }
            let leaves = compute_leaves(field, column)
                .context(error::WriteParquetSnafu { path: &*self.path })?;
            for (leaf, (writer, _)) in leaves.iter().zip(&mut writers) {
                check_cancelled(cancellation)?;
                if let ColumnWriter::Arrow(writer) = writer {
                    writer
                        .write(leaf)
                        .context(error::WriteParquetSnafu { path: &*self.path })?;
                }
            }
        }
        self.rows = rows;
        Ok(())
    }

    /// Replaces the writers of the columns whose values in the first `batch` are mostly
    /// distinct.
    fn choose_float_encoding(&mut self, batch: &RecordBatch) -> Result<()> {
        let mut split_writers = None;
        let mut leaf = 0;
        for (field, column) in self.schema.fields().iter().zip(batch.columns()) {
            if has_mostly_distinct_floats(column) {
                let writers = match &mut split_writers {
                    Some(writers) => writers,
                    None => {
                        let writers = self
                            .split_factory
                            .create_column_writers(self.ordinal)
                            .context(error::WriteParquetSnafu { path: &*self.path })?;
                        let writers = writers.into_iter().map(ColumnWriter::Arrow);
                        split_writers.insert(writers.collect::<Vec<_>>())
                    }
                };
                std::mem::swap(&mut self.writers[leaf], &mut writers[leaf]);
            }
            leaf += leaf_count(field.data_type());
        }
        Ok(())
    }

    /// Returns the memory that the column writers report for their buffers and pages.
    pub fn memory_size(&self) -> usize {
        self.writers
            .iter()
            .map(|writer| match writer {
                ColumnWriter::Arrow(writer) => writer.memory_size(),
                ColumnWriter::Runs(writer) => writer.memory_size(),
            })
            .sum()
    }

    /// Closes the column writers and returns the encoded row group.
    pub fn finish(self, cancellation: Option<&CancellationToken>) -> Result<EncodedRowGroup> {
        let mut chunks = Vec::with_capacity(self.writers.len());
        let mut encoded_bytes = 0;
        for writer in self.writers {
            check_cancelled(cancellation)?;
            let chunk = match writer {
                ColumnWriter::Arrow(writer) => writer.close().map(|chunk| {
                    encoded_bytes += chunk.close().bytes_written as usize;
                    ColumnChunk::Arrow(chunk)
                }),
                ColumnWriter::Runs(writer) => writer.close().map(|chunk| {
                    encoded_bytes += chunk.bytes_written();
                    ColumnChunk::Runs(chunk)
                }),
            };
            chunks.push(chunk.context(error::WriteParquetSnafu { path: &*self.path })?);
        }
        Ok(EncodedRowGroup {
            ordinal: self.ordinal,
            rows: self.rows as u64,
            chunks,
            encoded_bytes,
        })
    }
}

/// Runs of equal dictionary keys. The tags of a scan share one array of keys, so they
/// are found once for all tags.
#[derive(Default)]
struct KeyRuns {
    /// Start and length of the keys that `runs` belong to.
    keys: Option<(*const u32, usize, bool)>,
    runs: Vec<Range<usize>>,
}

impl KeyRuns {
    /// Returns the runs of `keys`. All keys must be alive while this value is used.
    fn of(&mut self, keys: &UInt32Array) -> &[Range<usize>] {
        let values = keys.values();
        let nullable = keys.null_count() > 0;
        let id = (values.as_ptr(), values.len(), nullable);
        if nullable || self.keys != Some(id) {
            self.keys = Some(id);
            self.runs.clear();
            let mut start = 0;
            for row in 1..=values.len() {
                if row == values.len()
                    || values[row] != values[start]
                    || (nullable && keys.is_valid(row) != keys.is_valid(start))
                {
                    self.runs.push(start..row);
                    start = row;
                }
            }
        }
        &self.runs
    }
}

/// Writes a column without nested values.
fn write_column(
    writer: &mut ColumnWriter,
    field: &FieldRef,
    column: &ArrayRef,
    runs: &mut KeyRuns,
) -> parquet::errors::Result<()> {
    match writer {
        ColumnWriter::Arrow(writer) => {
            for leaf in compute_leaves(field, column)? {
                writer.write(&leaf)?;
            }
            Ok(())
        }
        ColumnWriter::Runs(writer) => {
            let dictionary = column.as_dictionary_opt::<UInt32Type>();
            let runs = dictionary.map(|dictionary| runs.of(dictionary.keys()));
            writer.write(column, runs.unwrap_or_default())
        }
    }
}

/// Returns the number of Parquet columns that store values of `data_type`.
fn leaf_count(data_type: &DataType) -> usize {
    match data_type {
        DataType::Struct(fields) => fields.iter().map(|f| leaf_count(f.data_type())).sum(),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => leaf_count(field.data_type()),
        _ => 1,
    }
}

/// Samples floating point values across `column`. Returns whether most are distinct.
fn has_mostly_distinct_floats(column: &ArrayRef) -> bool {
    const SAMPLES: usize = 2048;
    let rows = (0..column.len()).step_by(column.len().div_ceil(SAMPLES).max(1));
    let rows = rows.filter(|row| column.is_valid(*row));
    let values: Vec<u64> = if let Some(values) = column.as_primitive_opt::<Float64Type>() {
        rows.map(|row| values.value(row).to_bits()).collect()
    } else if let Some(values) = column.as_primitive_opt::<Float32Type>() {
        rows.map(|row| values.value(row).to_bits().into()).collect()
    } else {
        return false;
    };
    let distinct = values.iter().collect::<HashSet<_>>().len();
    distinct * 2 > values.len()
}

/// Assembles encoded row groups into one Parquet file.
///
/// Callers must await each operation before aborting. After a failed write the
/// file can only be aborted.
pub struct RowGroupFile {
    /// Taken while bytes are in flight, so an interrupted write cannot be published.
    file_writer: Option<SerializedFileWriter<PartBuffer>>,
    output: ParquetOutput,
    limits: Option<ParquetWriterLimits>,
    next_ordinal: usize,
    /// Row groups waiting for an earlier ordinal.
    pending: BTreeMap<usize, EncodedRowGroup>,
    max_pending_reorders: usize,
    rows: u64,
}

impl RowGroupFile {
    /// Opens a file in a request-owned pack or standalone destination.
    pub fn open_packed(
        schema: SchemaRef,
        limits: Option<ParquetWriterLimits>,
        max_pending_reorders: usize,
        packed: PackedTableWriter,
    ) -> Result<(Self, RowGroupEncoder)> {
        let (file_writer, encoder) = build_row_group_encoder(schema, limits, packed.path())?;
        let output = ParquetOutput::packed(packed);
        Ok((
            Self::new(file_writer, output, limits, max_pending_reorders),
            encoder,
        ))
    }

    /// Opens a file at `path`. A conditional policy requires that the caller
    /// verified backend support.
    pub async fn open_with_creation(
        schema: SchemaRef,
        store: ObjectStore,
        path: &str,
        limits: Option<ParquetWriterLimits>,
        max_pending_reorders: usize,
        creation: ParquetCreationPolicy,
    ) -> Result<(Self, RowGroupEncoder)> {
        let (file_writer, encoder) = build_row_group_encoder(schema, limits, path)?;
        let output = ParquetOutput::open(store, path, 1, creation).await?;
        Ok((
            Self::new(file_writer, output, limits, max_pending_reorders),
            encoder,
        ))
    }

    fn new(
        file_writer: SerializedFileWriter<PartBuffer>,
        output: ParquetOutput,
        limits: Option<ParquetWriterLimits>,
        max_pending_reorders: usize,
    ) -> Self {
        Self {
            file_writer: Some(file_writer),
            output,
            limits,
            next_ordinal: 0,
            pending: BTreeMap::new(),
            max_pending_reorders,
            rows: 0,
        }
    }

    /// Returns the ordinal of the next row group to append. A producer that only
    /// encodes ordinals up to `next_ordinal() + max_pending_reorders` never
    /// exceeds the reorder limit.
    pub fn next_ordinal(&self) -> usize {
        self.next_ordinal
    }

    /// Returns the most encoded bytes the file retains from now on, without pending row
    /// groups. This shrinks once a packed file outgrows its pack, and never grows.
    pub fn max_retained_bytes(&self) -> usize {
        self.output.max_retained_bytes()
    }

    /// Appends `group` and any pending successors, or holds it until its
    /// predecessors arrive. Returns the encoded bytes the file now retains in
    /// memory, including pending row groups and unfinished upload parts.
    ///
    /// A rejected ordinal leaves the file unchanged.
    pub async fn push_encoded(
        &mut self,
        group: EncodedRowGroup,
        cancellation: Option<&CancellationToken>,
    ) -> Result<usize> {
        check_cancelled(cancellation)?;
        self.validate_ordinal(group.ordinal)?;
        self.pending.insert(group.ordinal, group);
        while let Some(group) = self.pending.remove(&self.next_ordinal) {
            let rows = group.rows;
            self.write_with(move |file_writer| append_row_group(file_writer, group))
                .await?;
            self.rows += rows;
            self.next_ordinal += 1;
            check_cancelled(cancellation)?;
        }
        let pending = self
            .pending
            .values()
            .map(|group| group.encoded_bytes)
            .sum::<usize>();
        Ok(pending + self.output.buffered_bytes())
    }

    /// Writes the footer and closes the file. Fails if a row group is missing.
    /// Retains the handle for [`Self::abort`] on error.
    pub async fn finish(&mut self, cancellation: Option<&CancellationToken>) -> Result<()> {
        check_cancelled(cancellation)?;
        ensure!(
            self.pending.is_empty(),
            error::InvalidRowGroupSnafu {
                path: self.output.path(),
                reason: format!("row group {} is missing", self.next_ordinal),
            }
        );
        self.write_with(|file_writer| file_writer.finish().map(drop))
            .await?;
        self.file_writer = None;
        check_cancelled(cancellation)?;
        self.output.close(self.rows, cancellation).await
    }

    /// Aborts after all in-flight operations complete, like
    /// [`ParquetFileWriter::abort`](crate::parquet_writer::ParquetFileWriter::abort).
    pub async fn abort(self) -> Result<()> {
        self.output.abort().await
    }

    fn validate_ordinal(&self, ordinal: usize) -> Result<()> {
        if self.file_writer.is_none() {
            return Err(error::WriteParquetSnafu {
                path: self.output.path(),
            }
            .into_error(ParquetError::General("Parquet writer is closed".into())));
        }
        ensure!(
            self.limits
                .is_none_or(|limits| ordinal < limits.max_row_groups),
            error::ParquetWriterResourceSnafu {
                reason: "Parquet row-group metadata budget exceeded"
            }
        );
        ensure!(
            ordinal >= self.next_ordinal && !self.pending.contains_key(&ordinal),
            error::InvalidRowGroupSnafu {
                path: self.output.path(),
                reason: format!("duplicate row group {ordinal}"),
            }
        );
        ensure!(
            ordinal == self.next_ordinal || self.pending.len() < self.max_pending_reorders,
            error::ParquetWriterResourceSnafu {
                reason: "Parquet row-group reorder limit exceeded"
            }
        );
        Ok(())
    }

    /// Runs `splice` on the blocking runtime, then writes the parts it produced.
    async fn write_with(
        &mut self,
        splice: impl FnOnce(&mut SerializedFileWriter<PartBuffer>) -> parquet::errors::Result<()>
        + Send
        + 'static,
    ) -> Result<()> {
        let mut file_writer = self.file_writer.take().ok_or_else(|| {
            error::WriteParquetSnafu {
                path: self.output.path(),
            }
            .into_error(ParquetError::General("Parquet writer is closed".into()))
        })?;
        let (file_writer, parts) = common_runtime::spawn_blocking_global(move || {
            splice(&mut file_writer)?;
            let parts = file_writer.inner_mut().take_parts();
            Ok((file_writer, parts))
        })
        .await
        .context(error::JoinHandleSnafu)?
        .context(error::WriteParquetSnafu {
            path: self.output.path(),
        })?;
        for part in parts {
            self.output.write(part).await?;
        }
        self.file_writer = Some(file_writer);
        Ok(())
    }
}

/// Collects a Parquet stream split at upload part boundaries. Each piece owns its
/// allocation, so a part the upload retains never pins a whole row group.
#[derive(Default)]
struct PartBuffer {
    parts: Vec<Vec<u8>>,
    /// Length of the stream, including parts already taken.
    written: usize,
}

impl PartBuffer {
    fn take_parts(&mut self) -> Vec<Bytes> {
        std::mem::take(&mut self.parts)
            .into_iter()
            .map(|part| part.into_boxed_slice().into())
            .collect()
    }
}

impl Write for PartBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let filled = self.written % WRITE_BYTES;
        let room = WRITE_BYTES - filled;
        let bytes = &bytes[..bytes.len().min(room)];
        match self.parts.last_mut() {
            Some(part) if filled > 0 => {
                if part.capacity() - part.len() < bytes.len() {
                    // Plain amortized growth could almost double a full part.
                    part.reserve_exact(part.len().max(bytes.len()).min(room));
                }
                part.extend_from_slice(bytes);
            }
            _ => self.parts.push(bytes.to_vec()),
        }
        self.written += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Stores each page in an allocation of its own size. Parquet allocates a
/// compressed dictionary page for its uncompressed size, and a page header for
/// 1 KiB, and would retain the unused capacity.
#[derive(Debug, Default)]
struct CompactPageStore(InMemoryPageStore);

impl PageStore for CompactPageStore {
    fn put(&mut self, page: Bytes) -> parquet::errors::Result<PageKey> {
        self.0.put(Bytes::copy_from_slice(&page))
    }

    fn take(&mut self, key: PageKey) -> parquet::errors::Result<Bytes> {
        self.0.take(key)
    }

    fn memory_size(&self) -> usize {
        self.0.memory_size()
    }
}

#[derive(Debug)]
struct CompactPageStoreFactory;

impl PageStoreFactory for CompactPageStoreFactory {
    fn create(&self, _args: &PageStoreArgs<'_>) -> parquet::errors::Result<Box<dyn PageStore>> {
        Ok(Box::<CompactPageStore>::default())
    }
}

fn build_row_group_encoder(
    schema: SchemaRef,
    limits: Option<ParquetWriterLimits>,
    path: &str,
) -> Result<(SerializedFileWriter<PartBuffer>, RowGroupEncoder)> {
    let (file_writer, factory) =
        build_encoder(schema.clone(), limits, FloatEncoding::Dictionary, path)?
            .into_serialized_writer()
            .context(error::WriteParquetSnafu { path })?;
    let split = FloatEncoding::ByteStreamSplit;
    let (_, split_factory) = build_encoder::<Vec<u8>>(schema.clone(), limits, split, path)?
        .into_serialized_writer()
        .context(error::WriteParquetSnafu { path })?;
    let pages = Arc::new(CompactPageStoreFactory);
    let encoder = RowGroupEncoder {
        columns: Arc::new(file_writer.schema_descr().clone()),
        factory: Arc::new(factory.with_page_store_factory(pages.clone())),
        split_factory: Arc::new(split_factory.with_page_store_factory(pages)),
        schema,
        path: path.into(),
        limits,
    };
    Ok((file_writer, encoder))
}

/// Splices `group` into the file, releasing each page once it is copied.
fn append_row_group(
    file_writer: &mut SerializedFileWriter<PartBuffer>,
    group: EncodedRowGroup,
) -> parquet::errors::Result<()> {
    let mut row_group = file_writer.next_row_group()?;
    for chunk in group.chunks {
        match chunk {
            ColumnChunk::Arrow(chunk) => chunk.append_to_row_group(&mut row_group)?,
            ColumnChunk::Runs(chunk) => chunk.append_to_row_group(&mut row_group)?,
        }
    }
    row_group.close()?;
    // The writer buffers small writes, which would hide them from the caller.
    file_writer.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use arrow::array::{
        Array, ArrayRef, DictionaryArray, Int64Array, StringArray, TimestampMillisecondArray,
    };
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit, UInt32Type};
    use object_store::layers::mock::{
        Metadata, MockLayerBuilder, MockWriterFactory, ObservedWriter, WriterObservations, oio,
    };
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::packed_snapshot::{ObjectKind, PACK_INDEX_FILE, PackIndex};
    use crate::packed_writer::{PackedWriter, PackedWriterRef};

    const ROWS: usize = 100;

    fn limits() -> ParquetWriterLimits {
        ParquetWriterLimits {
            row_group_rows: ROWS,
            flush_threshold_bytes: usize::MAX,
            max_row_groups: 8,
        }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("host", DataType::Utf8, true),
            Field::new("value", DataType::Int64, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]))
    }

    /// Returns the rows of one row group, with the tag as a dictionary like a
    /// Metric scan returns it or as the plain strings a reader returns.
    fn batch(group: usize, dictionary: bool) -> RecordBatch {
        let rows = group * ROWS..(group + 1) * ROWS;
        let hosts = rows
            .clone()
            .map(|row| (row % 7 != 0).then(|| format!("host-{}", row % 5)))
            .collect::<Vec<_>>();
        let hosts = hosts.iter().map(Option::as_deref);
        let (hosts, data_type): (ArrayRef, _) = if dictionary {
            let array = hosts.collect::<DictionaryArray<UInt32Type>>();
            let data_type = array.data_type().clone();
            (Arc::new(array), data_type)
        } else {
            (Arc::new(hosts.collect::<StringArray>()), DataType::Utf8)
        };
        let mut fields = schema().fields().to_vec();
        fields[0] = Arc::new(Field::new("host", data_type, true));
        RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            vec![
                hosts,
                Arc::new(
                    rows.clone()
                        .map(|row| (row % 3 != 0).then_some(row as i64))
                        .collect::<Int64Array>(),
                ),
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    rows.map(|row| row as i64),
                )),
            ],
        )
        .unwrap()
    }

    /// Returns a row group of incompressible values, about 8 bytes per row.
    fn random_batch(rows: usize) -> RecordBatch {
        let mut state = 17u64;
        let values = (0..rows).map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as i64
        });
        let values = Arc::new(Int64Array::from_iter_values(values)) as ArrayRef;
        RecordBatch::try_from_iter([("value", values)]).unwrap()
    }

    fn read(bytes: Bytes) -> (usize, Vec<RecordBatch>) {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let row_groups = reader.metadata().num_row_groups();
        let batches = reader
            .build()
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        (row_groups, batches)
    }

    #[tokio::test]
    async fn only_distinct_floats_are_split() {
        use arrow::array::{Float32Array, Float64Array, ListArray, StructArray};
        use parquet::basic::Encoding;

        const ROWS: usize = 5000;
        let lists = (0..ROWS).map(|row| Some([Some(row as i64), None]));
        let lists = ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>(lists);
        let lists = Arc::new(lists) as ArrayRef;
        // A column with two leaves.
        let nested = StructArray::try_from(vec![("a", lists.clone()), ("b", lists)]).unwrap();
        let distinct = (0..ROWS).map(|row| match row % 10 {
            0 => None,
            1 => Some(f64::from_bits(0x7ff8_0000_0000_0000 + row as u64)),
            _ => Some((row as f64).sqrt()),
        });
        // Runs of equal values, like an idle counter, and few values in any order.
        let runs = (0..ROWS).map(|row| (row / 500) as f64);
        let few = (0..ROWS).map(|row| (row * 7919 % 100) as f64 / 4.0);
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("nested", Arc::new(nested) as ArrayRef, true),
            (
                "distinct",
                Arc::new(distinct.collect::<Float64Array>()),
                true,
            ),
            ("runs", Arc::new(runs.collect::<Float64Array>()), true),
            ("few", Arc::new(few.collect::<Float64Array>()), true),
            (
                "distinct32",
                Arc::new(
                    (0..ROWS)
                        .map(|row| Some(row as f32))
                        .collect::<Float32Array>(),
                ),
                true,
            ),
            ("null", Arc::new(Float64Array::new_null(ROWS)), true),
        ])
        .unwrap();

        let store = memory_store();
        let (mut file, encoder) = RowGroupFile::open_with_creation(
            batch.schema(),
            store.clone(),
            "file.parquet",
            None,
            0,
            ParquetCreationPolicy::Overwrite,
        )
        .await
        .unwrap();
        // The first batch decides for the whole row group.
        let batches = vec![batch.clone(), batch.clone()];
        let group = encoder.encode(0, batches, None).unwrap();
        file.push_encoded(group, None).await.unwrap();
        file.finish(None).await.unwrap();

        let bytes = store.read("file.parquet").await.unwrap().to_bytes();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone()).unwrap();
        let row_group = reader.metadata().row_group(0);
        let split = row_group.columns().iter().map(|column| {
            column
                .encodings()
                .any(|encoding| encoding == Encoding::BYTE_STREAM_SPLIT)
        });
        assert_eq!(
            split.collect::<Vec<_>>(),
            [false, false, true, false, false, true, false]
        );
        let (_, written) = read(bytes);
        let written = arrow::compute::concat_batches(&batch.schema(), &written).unwrap();
        for (column, expected) in written.columns().iter().zip(batch.columns()) {
            for start in [0, ROWS] {
                assert_eq!(column.slice(start, ROWS).to_data(), expected.to_data());
            }
        }
    }

    fn memory_store() -> ObjectStore {
        ObjectStore::new(object_store::services::Memory::default()).unwrap()
    }

    async fn open(
        store: &ObjectStore,
        max_pending_reorders: usize,
    ) -> (RowGroupFile, RowGroupEncoder) {
        RowGroupFile::open_with_creation(
            schema(),
            store.clone(),
            "file.parquet",
            Some(limits()),
            max_pending_reorders,
            ParquetCreationPolicy::Overwrite,
        )
        .await
        .unwrap()
    }

    fn open_table(
        shared: &PackedWriterRef,
        id: u32,
        schema: SchemaRef,
    ) -> (RowGroupFile, RowGroupEncoder) {
        let table = PackedTableWriter::new(shared.clone(), format!("t{id}"), id, false);
        RowGroupFile::open_packed(schema, None, 4, table).unwrap()
    }

    /// Returns the Parquet stream and the object kind of every table.
    async fn finish_pack(
        store: &ObjectStore,
        shared: &PackedWriterRef,
    ) -> Vec<(ObjectKind, Bytes)> {
        shared.finish(&CancellationToken::new()).await.unwrap();
        let index = store.read(PACK_INDEX_FILE).await.unwrap().to_bytes();
        let index: PackIndex = serde_json::from_slice(&index).unwrap();
        let mut tables = Vec::new();
        for table in &index.tables {
            let object = index
                .objects
                .iter()
                .find(|object| object.path == table.object)
                .unwrap();
            let bytes = store.read(&table.object).await.unwrap().to_bytes();
            let bytes = bytes.slice(table.offset as usize..(table.offset + table.length) as usize);
            let (_, batches) = read(bytes.clone());
            let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
            assert_eq!(table.row_count, rows as u64);
            tables.push((object.kind, bytes));
        }
        tables
    }

    #[tokio::test]
    async fn row_groups_may_arrive_out_of_order() {
        let store = memory_store();
        let mut files = Vec::new();
        for ordinals in [[0, 1, 2], [2, 0, 1]] {
            let (mut file, encoder) = open(&store, 1).await;
            for ordinal in ordinals {
                // A row group may arrive as several batches.
                let rows = batch(ordinal, true);
                let mut writer = encoder.start(ordinal).unwrap();
                for (offset, len) in [(0, 30), (30, 1), (31, ROWS - 31)] {
                    writer.write_batch(&rows.slice(offset, len), None).unwrap();
                }
                let group = writer.finish(None).unwrap();
                file.push_encoded(group, None).await.unwrap();
            }
            assert_eq!(file.next_ordinal(), 3);
            file.finish(None).await.unwrap();
            files.push(store.read("file.parquet").await.unwrap().to_bytes());
        }
        assert!(files[0] == files[1], "files differ");
        let (row_groups, actual) = read(files.remove(0));
        assert_eq!(row_groups, 3);
        let expected = [0, 1, 2].map(|group| batch(group, false));
        assert_eq!(
            arrow::compute::concat_batches(&schema(), &actual).unwrap(),
            arrow::compute::concat_batches(&schema(), &expected).unwrap()
        );
    }

    #[tokio::test]
    async fn empty_files_are_readable() {
        let store = memory_store();
        let (mut file, _) = open(&store, 0).await;
        file.finish(None).await.unwrap();
        let bytes = store.read("file.parquet").await.unwrap().to_bytes();
        assert_eq!(read(bytes), (0, vec![]));

        let shared = PackedWriter::new(store.clone()).unwrap();
        let (mut file, _) = open_table(&shared, 0, schema());
        file.finish(None).await.unwrap();
        let tables = finish_pack(&store, &shared).await;
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].0, ObjectKind::Pack);
        assert_eq!(read(tables[0].1.clone()), (0, vec![]));
    }

    #[tokio::test]
    async fn packed_files_spill_past_one_part_and_report_retained_bytes() {
        let observations = Arc::new(Mutex::new(WriterObservations::default()));
        let factory: MockWriterFactory = Arc::new({
            let observations = observations.clone();
            move |_, _, writer| Box::new(ObservedWriter::new(writer, observations.clone()))
        });
        let store = memory_store().layer(
            MockLayerBuilder::default()
                .writer_factory(factory)
                .build()
                .unwrap(),
        );
        let uploaded = || {
            observations
                .lock()
                .unwrap()
                .write_sizes
                .iter()
                .sum::<usize>()
        };
        let shared = PackedWriter::new(store.clone()).unwrap();
        let group = random_batch(400_000);

        let (mut small, encoder) = open_table(&shared, 0, group.schema());
        let encoded = encoder.encode(0, vec![group.clone()], None).unwrap();
        let small_bytes = encoded.encoded_bytes;
        assert!(small_bytes < WRITE_BYTES);
        let retained = small.push_encoded(encoded, None).await.unwrap();
        assert!((small_bytes..small_bytes + 64).contains(&retained));
        small.finish(None).await.unwrap();

        let (mut large, encoder) = open_table(&shared, 1, group.schema());
        // A held row group counts as retained.
        let encoded = encoder.encode(1, vec![group.clone()], None).unwrap();
        assert_eq!(
            large.push_encoded(encoded, None).await.unwrap(),
            small_bytes
        );
        assert_eq!(uploaded(), 0);
        let mut retained = 0;
        for ordinal in [0, 2, 3, 4, 5, 6, 7] {
            let encoded = encoder.encode(ordinal, vec![group.clone()], None).unwrap();
            retained = large.push_encoded(encoded, None).await.unwrap();
        }
        // The upload queues the last part and may hold back the one before it.
        let uploaded_bytes = uploaded();
        assert!(uploaded_bytes >= 2 * WRITE_BYTES);
        assert_eq!(uploaded_bytes % WRITE_BYTES, 0);
        let held = 8 * small_bytes - uploaded_bytes + WRITE_BYTES;
        assert!((held..held + 64).contains(&retained), "{retained} {held}");
        large.finish(None).await.unwrap();

        let tables = finish_pack(&store, &shared).await;
        assert_eq!(tables[0].0, ObjectKind::Pack);
        assert_eq!(read(tables[0].1.clone()).0, 1);
        assert_eq!(tables[1].0, ObjectKind::Parquet);
        let (row_groups, actual) = read(tables[1].1.clone());
        assert_eq!(row_groups, 8);
        let expected = vec![group.clone(); 8];
        assert!(
            arrow::compute::concat_batches(&group.schema(), &actual).unwrap()
                == arrow::compute::concat_batches(&group.schema(), &expected).unwrap()
        );
        assert!(
            observations
                .lock()
                .unwrap()
                .write_sizes
                .iter()
                .all(|size| *size <= WRITE_BYTES)
        );
    }

    #[tokio::test]
    async fn invalid_ordinals_are_rejected_without_losing_the_file() {
        let store = memory_store();
        let (mut file, encoder) = open(&store, 2).await;
        let encode = |ordinal| encoder.encode(ordinal, vec![batch(0, true)], None).unwrap();
        for ordinal in [1, 2] {
            file.push_encoded(encode(ordinal), None).await.unwrap();
        }
        // The window holds two row groups.
        let error = file.push_encoded(encode(3), None).await.unwrap_err();
        assert!(matches!(error, error::Error::ParquetWriterResource { .. }));
        let error = file.push_encoded(encode(2), None).await.unwrap_err();
        assert!(matches!(error, error::Error::InvalidRowGroup { .. }));
        let error = file.finish(None).await.unwrap_err();
        assert!(matches!(error, error::Error::InvalidRowGroup { .. }));

        // The missing ordinal is accepted while the window is full.
        file.push_encoded(encode(0), None).await.unwrap();
        let error = file.push_encoded(encode(0), None).await.unwrap_err();
        assert!(matches!(error, error::Error::InvalidRowGroup { .. }));
        let error = file
            .push_encoded(encode(limits().max_row_groups), None)
            .await
            .unwrap_err();
        assert!(matches!(error, error::Error::ParquetWriterResource { .. }));
        file.finish(None).await.unwrap();
        let error = file.push_encoded(encode(4), None).await.unwrap_err();
        assert!(matches!(error, error::Error::WriteParquet { .. }));
        let bytes = store.read("file.parquet").await.unwrap().to_bytes();
        assert_eq!(read(bytes).0, 3);
    }

    #[tokio::test]
    async fn encoder_rejects_row_groups_the_file_cannot_hold() {
        let (_file, encoder) = open(&memory_store(), 0).await;
        let mut writer = encoder.start(0).unwrap();
        writer.write_batch(&batch(0, true), None).unwrap();
        // The batch that crosses the limit is rejected, whatever came before it.
        assert!(matches!(
            writer.write_batch(&batch(1, true).slice(0, 1), None),
            Err(error::Error::ParquetWriterResource { .. })
        ));
        let batch = batch(0, true).project(&[0, 1]).unwrap();
        assert!(matches!(
            encoder.encode(0, vec![batch], None),
            Err(error::Error::InvalidRowGroup { .. })
        ));
    }

    #[tokio::test]
    async fn tags_with_different_keys_have_their_own_runs() {
        let tag = |run: usize| {
            let values = (0..ROWS).map(|row| format!("value-{}", row / run));
            let values = values.collect::<Vec<_>>();
            values
                .iter()
                .map(|value| Some(value.as_str()))
                .collect::<DictionaryArray<UInt32Type>>()
        };
        let short = tag(3);
        // Like a Metric scan, two tags share the keys of `short`.
        let shared = short.with_values(Arc::new(StringArray::from_iter_values(
            (0..short.values().len()).map(|value| format!("other-{value}")),
        )));
        let columns: [ArrayRef; 4] = [
            Arc::new(short),
            Arc::new(tag(10)),
            Arc::new(shared),
            Arc::new(tag(1)),
        ];
        let names = ["a", "b", "c", "d"];
        let batch = RecordBatch::try_from_iter(names.into_iter().zip(columns)).unwrap();
        let fields = names.map(|name| Field::new(name, DataType::Utf8, true));
        let store = memory_store();
        let (mut file, encoder) = RowGroupFile::open_with_creation(
            Arc::new(Schema::new(fields.to_vec())),
            store.clone(),
            "file.parquet",
            Some(limits()),
            0,
            ParquetCreationPolicy::Overwrite,
        )
        .await
        .unwrap();
        let batches = vec![batch.slice(0, 41), batch.slice(41, ROWS - 41)];
        let group = encoder.encode(0, batches, None).unwrap();
        file.push_encoded(group, None).await.unwrap();
        file.finish(None).await.unwrap();
        let bytes = store.read("file.parquet").await.unwrap().to_bytes();
        let (_, restored) = read(bytes);
        let restored = arrow::compute::concat_batches(&restored[0].schema(), &restored).unwrap();
        for (expected, restored) in batch.columns().iter().zip(restored.columns()) {
            let expected = arrow::compute::cast(expected, &DataType::Utf8).unwrap();
            assert_eq!(&expected, restored);
        }
    }

    #[tokio::test]
    async fn encoder_rejects_logical_nulls_for_non_nullable_fields() {
        use arrow::array::{Array, DictionaryArray, StringArray, UInt32Array};
        use arrow::datatypes::{DataType, Field};

        // Nullable primitive column containing a null is rejected for a required field,
        // while a nullable column with no nulls is accepted.
        let required_int_schema =
            Arc::new(Schema::new(vec![Field::new("ts", DataType::Int64, false)]));
        let (_file, encoder) = RowGroupFile::open_with_creation(
            required_int_schema,
            memory_store(),
            "req_int.parquet",
            None,
            0,
            ParquetCreationPolicy::Overwrite,
        )
        .await
        .unwrap();
        let nullable_int_schema =
            Arc::new(Schema::new(vec![Field::new("ts", DataType::Int64, true)]));
        let batch_with_null = RecordBatch::try_new(
            nullable_int_schema.clone(),
            vec![Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef],
        )
        .unwrap();
        assert!(matches!(
            encoder.encode(0, vec![batch_with_null], None),
            Err(error::Error::InvalidRowGroup { .. })
        ));
        let batch_without_null = RecordBatch::try_new(
            nullable_int_schema,
            vec![Arc::new(Int64Array::from(vec![Some(1), Some(2)])) as ArrayRef],
        )
        .unwrap();
        encoder.encode(0, vec![batch_without_null], None).unwrap();

        // Dictionary column with non-null keys referencing a null value (null_count == 0,
        // logical_null_count == 1) is also rejected for a required field.
        let required_dict_schema = Arc::new(Schema::new(vec![Field::new(
            "tag",
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
            false,
        )]));
        let (_file, encoder) = RowGroupFile::open_with_creation(
            required_dict_schema,
            memory_store(),
            "req_dict.parquet",
            None,
            0,
            ParquetCreationPolicy::Overwrite,
        )
        .await
        .unwrap();
        let dict_with_null_value = DictionaryArray::try_new(
            UInt32Array::from(vec![0u32, 1u32]),
            Arc::new(StringArray::from(vec![Some("ok"), None])) as ArrayRef,
        )
        .unwrap();
        assert_eq!(dict_with_null_value.null_count(), 0);
        assert_eq!(dict_with_null_value.logical_null_count(), 1);
        let nullable_dict_schema = Arc::new(Schema::new(vec![Field::new(
            "tag",
            dict_with_null_value.data_type().clone(),
            true,
        )]));
        let dict_batch = RecordBatch::try_new(
            nullable_dict_schema,
            vec![Arc::new(dict_with_null_value) as ArrayRef],
        )
        .unwrap();
        assert!(matches!(
            encoder.encode(0, vec![dict_batch], None),
            Err(error::Error::InvalidRowGroup { .. })
        ));
    }

    #[tokio::test]
    async fn cancelled_files_abort_without_output() {
        let directory = common_test_util::temp_dir::create_temp_dir("cancelled-row-groups");
        let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
            .unwrap()
            .build_operator();
        let token = CancellationToken::new();
        let (mut file, encoder) = open(&store, 1).await;
        let group = encoder
            .encode(0, vec![batch(0, true)], Some(&token))
            .unwrap();
        file.push_encoded(group, Some(&token)).await.unwrap();
        let group = encoder.encode(1, vec![batch(1, true)], None).unwrap();
        let mut writing = encoder.start(2).unwrap();
        let rows = batch(2, true);
        writing
            .write_batch(&rows.slice(0, 50), Some(&token))
            .unwrap();
        let mut closing = encoder.start(3).unwrap();
        closing.write_batch(&batch(3, true), Some(&token)).unwrap();

        token.cancel();
        assert!(matches!(
            writing.write_batch(&rows.slice(50, 50), Some(&token)),
            Err(error::Error::ParquetWriteCancelled {})
        ));
        assert!(matches!(
            closing.finish(Some(&token)),
            Err(error::Error::ParquetWriteCancelled {})
        ));
        assert!(matches!(
            encoder.encode(2, vec![batch(2, true)], Some(&token)),
            Err(error::Error::ParquetWriteCancelled {})
        ));
        assert!(matches!(
            file.push_encoded(group, Some(&token)).await,
            Err(error::Error::ParquetWriteCancelled {})
        ));
        assert!(matches!(
            file.finish(Some(&token)).await,
            Err(error::Error::ParquetWriteCancelled {})
        ));
        file.abort().await.unwrap();
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }

    struct FailFirstWrite(Option<object_store::Error>, oio::Writer);

    impl oio::Write for FailFirstWrite {
        async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
            match self.0.take() {
                Some(error) => Err(error),
                None => self.1.write(bytes).await,
            }
        }

        async fn close(&mut self) -> object_store::Result<Metadata> {
            self.1.close().await
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.1.abort().await
        }
    }

    #[tokio::test]
    async fn file_with_a_failed_write_cannot_be_published() {
        let directory = common_test_util::temp_dir::create_temp_dir("failed-row-groups");
        let factory: MockWriterFactory = Arc::new(|_, _, writer| {
            let error = object_store::Error::new(
                object_store::ErrorKind::Unexpected,
                "injected write failure",
            );
            Box::new(FailFirstWrite(Some(error), writer))
        });
        let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
            .unwrap()
            .build_operator()
            .layer(
                MockLayerBuilder::default()
                    .writer_factory(factory)
                    .build()
                    .unwrap(),
            );
        let group = random_batch(400_000);
        let (mut file, encoder) = RowGroupFile::open_with_creation(
            group.schema(),
            store.clone(),
            "file.parquet",
            None,
            2,
            ParquetCreationPolicy::Overwrite,
        )
        .await
        .unwrap();
        let mut result = Ok(0);
        for ordinal in 0..4 {
            let group = encoder.encode(ordinal, vec![group.clone()], None).unwrap();
            result = file.push_encoded(group, None).await;
            if result.is_err() {
                break;
            }
        }
        assert!(matches!(result, Err(error::Error::WriteObject { .. })));
        let later = encoder
            .encode(file.next_ordinal() + 1, vec![group.clone()], None)
            .unwrap();
        assert!(matches!(
            file.push_encoded(later, None).await,
            Err(error::Error::WriteParquet { .. })
        ));
        assert!(file.finish(None).await.is_err());
        file.abort().await.unwrap();
        assert!(!store.exists("file.parquet").await.unwrap());
    }
}
