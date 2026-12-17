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
//! file descriptors. Each spilled buffer is one Arrow IPC stream with the columns of
//! its table only, and an index in memory finds the streams of a table again. Rows
//! are thus written and read once, however many tables share a file.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::compute::concat_batches;
use arrow::error::ArrowError;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_select::dictionary::garbage_collect_any_dictionary;
use datafusion::execution::{DiskManager, SpillFile, SpillWriter};
use datafusion_common::config::SpillCompression;
use snafu::{OptionExt, ResultExt};
use table::metadata::TableId;

use crate::error::{self, Result};
use crate::statement::export_logical_tables::demux::RowGroupSize;
use crate::statement::export_logical_tables::memory::{ChargedBatch, batch_memory_size};

const MAX_BUCKETS: usize = 64;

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

struct SpillBucket {
    file: Arc<dyn SpillFile>,
    writer: Box<dyn SpillWriter>,
    length: u64,
}

/// Spill files of one export, created on first use. The disk manager of the query
/// engine decides where they are, how large they may grow, and whether spilling is
/// enabled at all.
pub(crate) struct SpillBuckets {
    disk: Arc<DiskManager>,
    compression: SpillCompression,
    buckets: Vec<Option<SpillBucket>>,
}

impl SpillBuckets {
    pub(crate) fn new(
        disk: Arc<DiskManager>,
        compression: SpillCompression,
        tables: usize,
    ) -> Self {
        Self {
            disk,
            compression,
            buckets: std::iter::repeat_with(|| None)
                .take(tables.clamp(1, MAX_BUCKETS))
                .collect(),
        }
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.disk.tmp_files_enabled()
    }

    pub(crate) fn bucket_of(&self, table_id: TableId) -> usize {
        table_id as usize % self.buckets.len()
    }

    /// Appends the rows of one table to its bucket and releases their memory. The
    /// copies of the rows that are made on the way are not charged. This blocks on
    /// file I/O.
    pub(crate) fn write(
        &mut self,
        table_id: TableId,
        rows: Vec<ChargedBatch>,
        size: RowGroupSize,
    ) -> Result<SpillExtent> {
        let batch = merge(&rows)?;
        drop(rows);
        let options = IpcWriteOptions::default()
            .try_with_compression(self.compression.into())
            .context(error::ComputeArrowSnafu)?;
        let mut stream =
            StreamWriter::try_new_with_options(Vec::new(), batch.schema_ref(), options)
                .context(error::ComputeArrowSnafu)?;
        stream.write(&batch).context(error::ComputeArrowSnafu)?;
        let stream = stream.into_inner().context(error::ComputeArrowSnafu)?;

        let index = self.bucket_of(table_id);
        let bucket = match &mut self.buckets[index] {
            Some(bucket) => bucket,
            bucket => {
                let file = self
                    .disk
                    .create_tmp_file("exporting logical tables")
                    .map_err(spill_error)?;
                let writer = file.open_writer().map_err(spill_error)?;
                bucket.insert(SpillBucket {
                    file,
                    writer,
                    length: 0,
                })
            }
        };
        bucket.writer.write_all(&stream).map_err(spill_error)?;
        let extent = SpillExtent {
            offset: bucket.length,
            length: stream.len() as u64,
            size: RowGroupSize {
                memory_bytes: batch_memory_size(&batch).max(stream.len()),
                ..size
            },
        };
        bucket.length += extent.length;
        Ok(extent)
    }

    /// Returns a reader of `extents`, which are in the bucket of `table_id`. It keeps
    /// the file alive.
    pub(crate) fn reader(
        &self,
        table_id: TableId,
        extents: Vec<SpillExtent>,
    ) -> Result<SpillReader> {
        let bucket =
            self.buckets[self.bucket_of(table_id)]
                .as_ref()
                .context(error::UnexpectedSnafu {
                    violated: "missing export spill file",
                })?;
        Ok(SpillReader {
            file: bucket.file.clone(),
            extents,
        })
    }

    /// Deletes the file of `bucket` unless a reader still has it, which then deletes
    /// it. This blocks on file I/O.
    pub(crate) fn remove(&mut self, bucket: usize) {
        self.buckets[bucket] = None;
    }

    /// Deletes all files like [`Self::remove`].
    pub(crate) fn remove_all(&mut self) {
        self.buckets.fill_with(|| None);
    }
}

/// Reads spilled rows of one table. This may be the last owner of the file, so it must
/// be dropped where file I/O may block, like [`Self::read`] does.
pub(crate) struct SpillReader {
    file: Arc<dyn SpillFile>,
    extents: Vec<SpillExtent>,
}

impl SpillReader {
    /// Reads one batch for each extent, in order. This blocks on file I/O.
    pub(crate) fn read(self) -> Result<Vec<RecordBatch>> {
        let path = self.file.path().context(error::UnexpectedSnafu {
            violated: "export spill file is not local",
        })?;
        let file = File::open(path)
            .map_err(ArrowError::from)
            .context(error::ComputeArrowSnafu)?;
        let read = |extent: &SpillExtent| {
            // Arrow may panic on a stream whose end is overwritten.
            let mut end = END_OF_STREAM;
            let end_offset = extent.offset + extent.length - end.len() as u64;
            (&file).seek(SeekFrom::Start(end_offset))?;
            (&file).read_exact(&mut end)?;
            if end != END_OF_STREAM {
                return Ok(None);
            }
            (&file).seek(SeekFrom::Start(extent.offset))?;
            // Read without a buffer, so that the limit tells what the stream consumed.
            let mut stream = StreamReader::try_new((&file).take(extent.length), None)?;
            let batch = stream.next().transpose()?;
            // Arrow reports no error if bytes follow the end of the stream.
            let is_complete = stream.next().transpose()?.is_none() && stream.get_ref().limit() == 0;
            Ok::<_, ArrowError>(batch.filter(|_| is_complete))
        };
        self.extents
            .iter()
            .map(|extent| {
                read(extent)
                    .context(error::ComputeArrowSnafu)?
                    .filter(|batch| batch.num_rows() == extent.size.rows)
                    .with_context(|| error::UnexpectedSnafu {
                        violated: format!(
                            "export spill file is damaged, expected one batch of {} rows",
                            extent.size.rows
                        ),
                    })
            })
            .collect()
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
            Some(dictionary) if dictionary.values().len() > dictionary.len() => {
                garbage_collect_any_dictionary(dictionary)
            }
            _ => Ok(array.clone()),
        })
        .collect::<std::result::Result<Vec<_>, _>>()
        .context(error::ComputeArrowSnafu)?;
    RecordBatch::try_new(schema, columns).context(error::ComputeArrowSnafu)
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, DictionaryArray};
    use arrow::datatypes::UInt32Type;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::statement::export_logical_tables::tests::TestResources;

    #[tokio::test]
    async fn damaged_files_are_rejected() {
        let resources = TestResources::default();
        let tags = ["a", "b", "a"].into_iter();
        let tags = tags.collect::<DictionaryArray<UInt32Type>>();
        let batch = RecordBatch::try_from_iter([("tag", Arc::new(tags) as ArrayRef)]).unwrap();
        let bytes = batch_memory_size(&batch);
        let permit = resources
            .memory
            .admit_batch(bytes, &CancellationToken::new())
            .await
            .unwrap();
        let rows = || vec![ChargedBatch::new(batch.clone(), permit.clone())];
        let size = RowGroupSize {
            rows: 3,
            ..Default::default()
        };
        let compression = SpillCompression::Uncompressed;
        let mut spill = SpillBuckets::new(resources.disk.clone(), compression, 1);
        let extent = spill.write(1, rows(), size).unwrap();
        let second = spill.write(1, rows(), size).unwrap();
        let read = |extent| spill.reader(1, vec![extent]).unwrap().read();
        assert_eq!(read(extent).unwrap(), std::slice::from_ref(&batch));
        assert_eq!(read(second).unwrap(), std::slice::from_ref(&batch));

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
            error.contains("damaged, expected one batch of 4 rows"),
            "{error}"
        );

        // Some of these lengths are right after the schema, the dictionary or the rows,
        // where Arrow reports the end of the stream and no error.
        let path = spill.buckets[0].as_ref().unwrap().file.path().unwrap();
        let file = File::options().write(true).open(path).unwrap();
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
}
