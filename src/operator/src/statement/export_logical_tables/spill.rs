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

//! Temporary files for the rows of tables that neither fit in memory nor have an
//! open file.
//!
//! Tables share a bounded number of files, so that any number of tables needs few
//! file descriptors. All rows of a table go to the same file. Each spilled buffer is
//! one Arrow IPC stream with the columns of its table only, and an index in memory
//! finds the streams of a table again. Rows are thus written and read once, however
//! many tables share a file.

use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::buffer::{Buffer, MutableBuffer};
use arrow::compute::concat_batches;
use arrow::error::ArrowError;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::writer::{IpcWriteOptions, StreamEncoder, StreamWriter};
use arrow_select::dictionary::garbage_collect_any_dictionary;
use datafusion::execution::{DiskManager, SpillFile};
use datafusion_common::config::SpillCompression;
use parking_lot::Mutex;
use snafu::{OptionExt, ResultExt, ensure};
use table::metadata::TableId;
use tokio::sync::OwnedSemaphorePermit;

use crate::error::{self, Result};
use crate::statement::export_logical_tables::demux::RowGroupSize;
use crate::statement::export_logical_tables::memory::{
    ChargedBatch, ExportMemory, batch_header_size,
};

const MAX_BUCKETS: usize = 64;

/// Returns the compression of export spill files if the query engine is configured with
/// `configured`. It does not compress by default, but uncompressed rows take several
/// times the space of the exported files.
pub(crate) fn spill_compression(configured: SpillCompression) -> SpillCompression {
    match configured {
        SpillCompression::Uncompressed => SpillCompression::Lz4Frame,
        SpillCompression::Lz4Frame | SpillCompression::Zstd => configured,
    }
}

/// The last bytes of every stream that [`StreamWriter`] finishes.
const END_OF_STREAM: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

/// Rows of one table in the file of its bucket.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SpillExtent {
    offset: u64,
    length: u64,
    /// Size of the rows once they are read back.
    pub(crate) size: RowGroupSize,
}

/// Spill files of one export. The disk manager of the query engine decides where they
/// are, how large they may grow, and whether spilling is enabled at all.
pub(crate) struct SpillBuckets {
    disk: Arc<DiskManager>,
    compression: SpillCompression,
    memory: Arc<ExportMemory>,
    /// Descriptors of the first bucket, which the export has whatever others hold.
    first_fds: Option<OwnedSemaphorePermit>,
    /// Buckets in use, or `None` once they are removed.
    buckets: Vec<Option<Arc<SpillBucket>>>,
}

impl SpillBuckets {
    pub(crate) fn new(
        disk: Arc<DiskManager>,
        compression: SpillCompression,
        memory: Arc<ExportMemory>,
        first_fds: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            disk,
            compression,
            memory,
            first_fds: Some(first_fds),
            buckets: Vec::new(),
        }
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.disk.tmp_files_enabled()
    }

    /// Returns the bucket for a table that has not spilled yet. This is a new one, unless
    /// there are many already or no descriptors are left for it.
    pub(crate) fn assign(&mut self, table_id: TableId) -> usize {
        if self.buckets.len() < MAX_BUCKETS
            && let Some(fds) = self
                .first_fds
                .take()
                .or_else(|| self.memory.try_reserve_spill_file())
        {
            self.buckets.push(Some(Arc::new(SpillBucket {
                disk: self.disk.clone(),
                compression: self.compression,
                file: Mutex::default(),
                _fds: fds,
            })));
            return self.buckets.len() - 1;
        }
        table_id as usize % self.buckets.len()
    }

    pub(crate) fn bucket(&self, bucket: usize) -> Result<Arc<SpillBucket>> {
        let bucket = self.buckets.get(bucket).cloned().flatten();
        bucket.context(error::UnexpectedSnafu {
            violated: "missing export spill file",
        })
    }

    /// Gives up a bucket. Dropping the returned reference deletes the file unless a
    /// reader still has it, so it must be dropped where file I/O may block. The same
    /// holds for `self` while it has buckets.
    pub(crate) fn remove(&mut self, bucket: usize) -> Option<Arc<SpillBucket>> {
        self.buckets.get_mut(bucket)?.take()
    }
}

/// A file for the rows of one or more tables.
pub(crate) struct SpillBucket {
    disk: Arc<DiskManager>,
    compression: SpillCompression,
    /// Created on first use. The lock is held only for file I/O, so that tables of
    /// different buckets are written in parallel.
    file: Mutex<Option<BucketFile>>,
    /// Released after the file is closed, since fields are dropped in order.
    _fds: OwnedSemaphorePermit,
}

struct BucketFile {
    file: Arc<dyn SpillFile>,
    length: u64,
    /// Opened on the first read and shared by all readers.
    reader: Option<Arc<PositionedFile>>,
}

impl SpillBucket {
    /// Appends the rows of one table and releases their memory. The copies of the rows
    /// that are made on the way are not charged. This is CPU-bound and blocks on file
    /// I/O.
    pub(crate) fn write(&self, rows: Vec<ChargedBatch>, size: RowGroupSize) -> Result<SpillExtent> {
        let batch = merge(&rows)?;
        // Arrow does not copy a single batch, so its charge has to outlast it.
        let shared_rows = (rows.len() == 1).then_some(rows);
        let options = IpcWriteOptions::default()
            .try_with_compression(self.compression.into())
            .context(error::ComputeArrowSnafu)?;
        let mut stream =
            StreamWriter::try_new_with_options(Vec::new(), batch.schema_ref(), options)
                .context(error::ComputeArrowSnafu)?;
        stream.write(&batch).context(error::ComputeArrowSnafu)?;
        let stream = stream.into_inner().context(error::ComputeArrowSnafu)?;
        let memory_bytes = self.read_memory_size(&batch, stream.len())?;
        drop(batch);
        drop(shared_rows);

        let mut file = self.file.lock();
        let file = match &mut *file {
            Some(file) => file,
            file => file.insert(BucketFile {
                file: self
                    .disk
                    .create_tmp_file("exporting logical tables")
                    .map_err(spill_error)?,
                length: 0,
                reader: None,
            }),
        };
        // The file has one descriptor for a writer or a reader, so the writer is closed
        // again right away, and a reader is closed before.
        file.reader = None;
        let mut writer = file.file.open_writer().map_err(spill_error)?;
        writer.write_all(&stream).map_err(spill_error)?;
        let extent = SpillExtent {
            offset: file.length,
            length: stream.len() as u64,
            size: RowGroupSize {
                memory_bytes,
                ..size
            },
        };
        file.length += extent.length;
        Ok(extent)
    }

    /// Returns the most memory that `batch` uses once it is read back from a stream of
    /// `stream_bytes`. What `batch` uses now may be much more, since it may be a slice.
    fn read_memory_size(&self, batch: &RecordBatch, stream_bytes: usize) -> Result<usize> {
        let buffers = match self.compression {
            // All columns share the memory of the stream.
            SpillCompression::Uncompressed => stream_bytes,
            // Arrow does not compress buffers that would grow. They share the memory of
            // the stream, and the others are decompressed next to it.
            SpillCompression::Lz4Frame | SpillCompression::Zstd => {
                // This encodes without copying any buffer.
                let uncompressed = StreamEncoder::try_new(batch.schema_ref())
                    .and_then(|mut encoder| encoder.encode(batch))
                    .context(error::ComputeArrowSnafu)?;
                stream_bytes
                    + uncompressed
                        .iter()
                        .map(|buffer| buffer.len())
                        .sum::<usize>()
            }
        };
        Ok(buffers + batch_header_size(batch))
    }

    /// Reads back the rows of one extent. Threads may read the same bucket at once, and
    /// all of them share one file descriptor. This blocks on file I/O.
    pub(crate) fn read_extent(&self, extent: SpillExtent) -> Result<RecordBatch> {
        let damaged = || error::UnexpectedSnafu {
            violated: format!(
                "export spill file is damaged, expected one batch of {} rows",
                extent.size.rows
            ),
        };
        let length = usize::try_from(extent.length)
            .ok()
            .filter(|length| *length >= END_OF_STREAM.len())
            .with_context(damaged)?;
        // Aligned memory lets the columns share it instead of copying it.
        let mut stream = MutableBuffer::from_len_zeroed(length);
        self.reader()?
            .read_exact_at(stream.as_slice_mut(), extent.offset)
            .map_err(ArrowError::from)
            .context(error::ComputeArrowSnafu)?;
        let stream = Buffer::from(stream);
        let end = length - END_OF_STREAM.len();
        // Arrow may panic on a stream whose end is overwritten.
        ensure!(stream[end..] == END_OF_STREAM, damaged());
        let mut messages = stream.slice_with_length(0, end);
        let mut decoder = StreamDecoder::new();
        let batch = decoder
            .decode(&mut messages)
            .context(error::ComputeArrowSnafu)?;
        // The decoder stops after the batch, which nothing may follow but the end of
        // the stream.
        batch
            .filter(|batch| messages.is_empty() && batch.num_rows() == extent.size.rows)
            .with_context(damaged)
    }

    /// Returns the reader of the file, and opens it on first use.
    fn reader(&self) -> Result<Arc<PositionedFile>> {
        let mut file = self.file.lock();
        let file = file.as_mut().context(error::UnexpectedSnafu {
            violated: "export spill file is missing",
        })?;
        if let Some(reader) = &file.reader {
            return Ok(reader.clone());
        }
        let path = file.file.path().context(error::UnexpectedSnafu {
            violated: "export spill file is not local",
        })?;
        let reader = PositionedFile::open(path)
            .map_err(ArrowError::from)
            .context(error::ComputeArrowSnafu)?;
        Ok(file.reader.insert(Arc::new(reader)).clone())
    }
}

/// A file that threads read at any offset, without a shared position where the
/// platform allows it.
struct PositionedFile {
    #[cfg(unix)]
    file: File,
    #[cfg(not(unix))]
    file: Mutex<File>,
}

impl PositionedFile {
    fn open(path: &Path) -> std::io::Result<Self> {
        let file = File::open(path)?;
        #[cfg(not(unix))]
        let file = Mutex::new(file);
        Ok(Self { file })
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            std::os::unix::fs::FileExt::read_exact_at(&self.file, buffer, offset)
        }
        #[cfg(not(unix))]
        {
            use std::io::{Read, Seek, SeekFrom};
            let mut file = self.file.lock();
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(buffer)
        }
    }
}

fn spill_error(source: impl std::fmt::Display) -> error::Error {
    error::LogicalTableExportResourceSnafu {
        reason: format!(
            "export memory is exhausted and rows cannot spill to disk, \
             export a shorter time range or allow more spill space: {source}"
        ),
    }
    .build()
}

/// Copies the rows into one batch without unused dictionary values.
fn merge(rows: &[ChargedBatch]) -> Result<RecordBatch> {
    let first = rows.first().context(error::UnexpectedSnafu {
        violated: "spilled an empty export buffer",
    })?;
    let schema = first.batch.schema();
    let batch = concat_batches(&schema, rows.iter().map(|rows| &rows.batch))
        .context(error::ComputeArrowSnafu)?;
    let columns = batch
        .columns()
        .iter()
        .map(|array| match array.as_any_dictionary_opt() {
            Some(dictionary) => garbage_collect_any_dictionary(dictionary),
            None => Ok(array.clone()),
        })
        .collect::<std::result::Result<Vec<_>, _>>()
        .context(error::ComputeArrowSnafu)?;
    RecordBatch::try_new(schema, columns).context(error::ComputeArrowSnafu)
}

#[cfg(test)]
mod tests {
    use arrow::array::{
        Array, ArrayRef, BooleanArray, DictionaryArray, Int64Array, ListArray, StringArray,
    };
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{Field, UInt32Type};
    use arrow_ipc::reader::StreamReader;
    use datafusion::execution::disk_manager::DiskManagerBuilder;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::statement::export_logical_tables::memory::{
        EXPORT_FDS, ExportMemoryLimits, batch_memory_size,
    };
    use crate::statement::export_logical_tables::tests::{AMPLE, TestResources};

    const COMPRESSIONS: [SpillCompression; 3] = [
        SpillCompression::Uncompressed,
        SpillCompression::Lz4Frame,
        SpillCompression::Zstd,
    ];

    /// Returns a bucket that has no other one next to it.
    async fn bucket(resources: &TestResources, compression: SpillCompression) -> Arc<SpillBucket> {
        let mut spill = buckets(resources, compression).await;
        let bucket = spill.assign(1);
        spill.remove(bucket).unwrap()
    }

    async fn buckets(resources: &TestResources, compression: SpillCompression) -> SpillBuckets {
        let (memory, disk) = (resources.memory.clone(), resources.disk.clone());
        let token = CancellationToken::new();
        let (_, fds) = memory.reserve_export(0, &token).await.unwrap();
        SpillBuckets::new(disk, compression, memory, fds)
    }

    async fn charged(resources: &TestResources, batch: &RecordBatch) -> ChargedBatch {
        let bytes = batch_memory_size(batch);
        let token = CancellationToken::new();
        let permit = resources.memory.admit_batch(bytes, &token).await.unwrap();
        ChargedBatch::new(batch.clone(), permit)
    }

    #[test]
    fn spill_files_are_always_compressed() {
        for (configured, expected) in [
            (SpillCompression::Uncompressed, SpillCompression::Lz4Frame),
            (SpillCompression::Lz4Frame, SpillCompression::Lz4Frame),
            (SpillCompression::Zstd, SpillCompression::Zstd),
        ] {
            assert_eq!(spill_compression(configured), expected);
        }
    }

    #[tokio::test]
    async fn damaged_files_are_rejected() {
        let resources = TestResources::default();
        let tags = ["a", "b", "a"].into_iter().cycle().take(300);
        let tags = tags.collect::<DictionaryArray<UInt32Type>>();
        let batch = RecordBatch::try_from_iter([("tag", Arc::new(tags) as ArrayRef)]).unwrap();
        let size = RowGroupSize {
            rows: 300,
            ..Default::default()
        };
        let mut lengths = Vec::new();
        for compression in COMPRESSIONS {
            let bucket = bucket(&resources, compression).await;
            let rows = || async { vec![charged(&resources, &batch).await] };
            let extent = bucket.write(rows().await, size).unwrap();
            let second = bucket.write(rows().await, size).unwrap();
            lengths.push(extent.length);
            let read = |extent| bucket.read_extent(extent);
            assert_eq!(read(extent).unwrap(), batch);
            assert_eq!(read(second).unwrap(), batch);

            // The bytes after the first stream are the start of the second one.
            for trailing in [1, 4, 8, second.length] {
                let mut longer = extent;
                longer.length += trailing;
                assert!(read(longer).is_err(), "{trailing} trailing bytes");
            }

            let mut more_rows = extent;
            more_rows.size.rows += 1;
            let error = read(more_rows).unwrap_err().to_string();
            assert!(
                error.contains("damaged, expected one batch of 301 rows"),
                "{error}"
            );

            // Some of these lengths are right after the schema, the dictionary or the
            // rows, where Arrow reports the end of the stream and no error.
            let file = bucket.file.lock().as_ref().unwrap().file.clone();
            let file = File::options()
                .write(true)
                .open(file.path().unwrap())
                .unwrap();
            for length in (0..extent.length).rev() {
                file.set_len(length).unwrap();
                assert!(read(extent).is_err(), "{length} of {} bytes", extent.length);
                // This fills the rest with zeros. Arrow takes four of them for the end of
                // the stream. They are also the last four bytes of an intact one.
                file.set_len(extent.length).unwrap();
                assert!(
                    read(extent).is_err() || length >= extent.length - 4,
                    "zeros after {length} of {} bytes",
                    extent.length
                );
            }
        }
        // The dictionary keys are compressed, so the loop has covered compressed buffers.
        assert!(
            lengths[1] < lengths[0] && lengths[2] < lengths[0],
            "{lengths:?}"
        );
    }

    #[tokio::test]
    async fn streams_with_more_than_one_end_are_rejected() {
        let resources = TestResources::default();
        let batch = message(300);
        let size = RowGroupSize {
            rows: 300,
            ..Default::default()
        };
        for compression in COMPRESSIONS {
            let bucket = bucket(&resources, compression).await;
            let extent = bucket
                .write(vec![charged(&resources, &batch).await], size)
                .unwrap();
            let path = bucket
                .file
                .lock()
                .as_ref()
                .unwrap()
                .file
                .path()
                .unwrap()
                .to_owned();
            let stream = std::fs::read(&path).unwrap();
            let messages = &stream[..stream.len() - END_OF_STREAM.len()];
            for ends in [
                [END_OF_STREAM, END_OF_STREAM].concat(),
                [[0; 4].as_slice(), &END_OF_STREAM].concat(),
            ] {
                let damaged = [messages, &ends].concat();
                let mut file = File::options().append(true).open(&path).unwrap();
                file.write_all(&damaged).unwrap();
                let offset = file.metadata().unwrap().len() - damaged.len() as u64;
                let damaged = SpillExtent {
                    offset,
                    length: damaged.len() as u64,
                    ..extent
                };
                assert!(
                    bucket.read_extent(damaged).is_err(),
                    "{compression:?} with ends {ends:?}"
                );
            }
            assert_eq!(bucket.read_extent(extent).unwrap(), batch);
        }
    }

    #[tokio::test]
    async fn rows_read_back_use_no_more_memory_than_reported() {
        const ROWS: usize = 20_000;
        let resources = TestResources::default();
        let mut state = 17u64;
        let random = (0..ROWS).map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as i64
        });
        // Arrow stores the random column as it is, and compresses the other one by little.
        let random = random.collect::<Vec<_>>();
        let sparse = random.iter().map(|value| value & 0xffff_ffff);
        let batch = RecordBatch::try_from_iter([
            (
                "random",
                Arc::new(Int64Array::from(random.clone())) as ArrayRef,
            ),
            ("sparse", Arc::new(Int64Array::from_iter_values(sparse))),
        ])
        .unwrap();
        for compression in COMPRESSIONS {
            let bucket = bucket(&resources, compression).await;
            for parts in [1, 4] {
                let mut rows = Vec::new();
                for part in 0..parts {
                    let part = batch.slice(part * ROWS / parts, ROWS / parts);
                    rows.push(charged(&resources, &part).await);
                }
                let size = RowGroupSize {
                    rows: ROWS,
                    ..Default::default()
                };
                let extent = bucket.write(rows, size).unwrap();
                assert_eq!(resources.memory.in_use().0, 0);
                let read = bucket.read_extent(extent).unwrap();
                assert!(read == batch);
                let (used, reported) = (batch_memory_size(&read), extent.size.memory_bytes);
                assert!(used <= reported, "{compression}: {used} {reported}");
            }
        }
    }

    /// Returns a batch whose columns share the memory of one message, like those that
    /// remote regions send.
    fn message(rows: usize) -> RecordBatch {
        let dictionary = |rows: usize, values: usize| {
            let values = (0..values).map(|value| format!("a-long-tag-value-{value:08}"));
            let values = values.collect::<Vec<_>>();
            let tags = (0..rows).map(|row| Some(values[row % values.len()].as_str()));
            Arc::new(tags.collect::<DictionaryArray<UInt32Type>>()) as ArrayRef
        };
        let labels = dictionary(3 * rows, 10);
        let labels = ListArray::new(
            Arc::new(Field::new_list_field(labels.data_type().clone(), true)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(3, rows)),
            labels,
            None,
        );
        let texts = (0..rows).map(|row| (row % 3 > 0).then(|| format!("text-{row}")));
        let flags = (0..rows).map(|row| (row % 5 > 0).then_some(row % 2 == 0));
        let batch = RecordBatch::try_from_iter([
            ("few_tags", dictionary(rows, 10)),
            ("many_tags", dictionary(rows, rows)),
            ("labels", Arc::new(labels) as ArrayRef),
            ("text", Arc::new(texts.collect::<StringArray>())),
            ("flag", Arc::new(flags.collect::<BooleanArray>())),
        ])
        .unwrap();
        let mut stream = StreamWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
        stream.write(&batch).unwrap();
        let stream = stream.into_inner().unwrap();
        let mut reader = StreamReader::try_new(stream.as_slice(), None).unwrap();
        reader.next().unwrap().unwrap()
    }

    #[tokio::test]
    async fn slices_report_only_the_rows_they_select() {
        const ROWS: usize = 20_000;
        let resources = TestResources::default();
        let batch = message(ROWS);
        for compression in COMPRESSIONS {
            let bucket = bucket(&resources, compression).await;
            for slices in [1, 3] {
                let mut rows = Vec::new();
                for slice in 0..slices {
                    let slice = batch.slice(1003 + slice * 4000, 100);
                    assert!(batch_memory_size(&slice) >= batch_memory_size(&batch) / 2);
                    rows.push(charged(&resources, &slice).await);
                }
                let batches = rows.iter().map(|rows| &rows.batch).collect::<Vec<_>>();
                let expected = concat_batches(&batch.schema(), batches).unwrap();
                let size = RowGroupSize {
                    rows: slices * 100,
                    ..Default::default()
                };
                let extent = bucket.write(rows, size).unwrap();
                let read = bucket.read_extent(extent).unwrap();
                assert!(read == expected);
                let (used, reported) = (batch_memory_size(&read), extent.size.memory_bytes);
                assert!(used <= reported, "{compression}: {used} {reported}");
                let limit = batch_memory_size(&batch) / 20;
                assert!(reported < limit, "{compression}: {reported} {limit}");
            }
        }
    }

    #[tokio::test]
    async fn threads_read_a_bucket_through_one_descriptor() {
        const THREADS: usize = 8;
        let resources = TestResources::default();
        let batch = message(2000);
        let size = RowGroupSize {
            rows: batch.num_rows(),
            ..Default::default()
        };
        let bucket = bucket(&resources, SpillCompression::Lz4Frame).await;
        let mut extents = Vec::new();
        for _ in 0..THREADS {
            let rows = vec![charged(&resources, &batch).await];
            extents.push(bucket.write(rows, size).unwrap());
        }
        let start = std::sync::Barrier::new(THREADS);
        let readers = std::thread::scope(|scope| {
            let threads = extents.iter().map(|extent| {
                scope.spawn(|| {
                    start.wait();
                    assert!(bucket.read_extent(*extent).unwrap() == batch);
                    bucket.reader().unwrap()
                })
            });
            let threads = threads.collect::<Vec<_>>();
            let readers = threads.into_iter().map(|thread| thread.join().unwrap());
            readers.collect::<Vec<_>>()
        });
        assert!(
            readers
                .iter()
                .all(|reader| Arc::ptr_eq(reader, &readers[0]))
        );

        // A write closes the reader, since the file has one descriptor for either.
        drop(readers);
        let extent = bucket.write(vec![charged(&resources, &batch).await], size);
        assert!(bucket.file.lock().as_ref().unwrap().reader.is_none());
        assert!(bucket.read_extent(extent.unwrap()).unwrap() == batch);
        assert!(bucket.read_extent(extents[0]).unwrap() == batch);
    }

    #[tokio::test]
    async fn tables_share_buckets_once_no_descriptors_are_left() {
        let resources = TestResources::new(
            ExportMemoryLimits {
                // Two exports may start, or one export may have two buckets.
                export_files: 2 * EXPORT_FDS as usize,
                ..AMPLE
            },
            DiskManagerBuilder::default(),
        );
        let available = || resources.memory.available_fds();
        let mut spill = buckets(&resources, SpillCompression::Lz4Frame).await;
        assert_eq!(available(), 4);
        // Another bucket would not leave enough for an export to start.
        assert_eq!([7, 8, 9].map(|table_id| spill.assign(table_id)), [0, 0, 0]);
        assert_eq!(available(), 4);

        let memory = resources.memory.clone();
        let token = CancellationToken::new();
        let second = memory.reserve_export(0, &token).await.unwrap();
        assert_eq!(spill.assign(10), 0);
        drop((second, spill));
        assert_eq!(available(), 6);
    }

    #[tokio::test]
    async fn merge_drops_large_unreferenced_dictionary_value_even_when_small() {
        let resources = TestResources::default();
        // Dictionary has fewer values (2) than rows (4), yet one value is a large
        // unreferenced string that must not be serialized to the spill file.
        let unused = "x".repeat(128 * 1024);
        let dict = DictionaryArray::<UInt32Type>::try_new(
            arrow::array::UInt32Array::from(vec![0u32; 4]),
            Arc::new(StringArray::from(vec!["ok", unused.as_str()])) as ArrayRef,
        )
        .unwrap();
        assert!(dict.values().len() <= dict.len());
        let batch = RecordBatch::try_from_iter([("tag", Arc::new(dict) as ArrayRef)]).unwrap();
        let rows = vec![charged(&resources, &batch).await];
        let bucket = bucket(&resources, SpillCompression::Uncompressed).await;
        let size = RowGroupSize {
            rows: batch.num_rows(),
            memory_bytes: batch_memory_size(&batch),
            value_bytes: 0,
        };
        let extent = bucket.write(rows, size).unwrap();
        assert!(
            extent.length < 8 * 1024,
            "spilled extent retained unreferenced dictionary value: {} bytes",
            extent.length
        );
        let read_back = bucket.read_extent(extent).unwrap();
        assert_eq!(read_back.num_rows(), 4);
        let dict_back = read_back
            .column(0)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .unwrap();
        assert_eq!(dict_back.values().len(), 1);
    }
}
