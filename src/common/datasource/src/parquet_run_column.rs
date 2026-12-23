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

//! Encodes a string column as runs of equal values.
//!
//! The tags of a metric scan are the same for all samples of a series. The Arrow writer
//! of Parquet looks up the string of every row in its dictionary and then encodes one
//! index per row. [`RunColumnWriter`] does both once per run, and writes a standard
//! Parquet column chunk: a dictionary page and pages of run-length encoded indices, or
//! plain pages once the dictionary is full, like the Arrow writer. It writes no statistics.

use std::collections::HashMap;
use std::ops::Range;

use arrow::array::{Array, AsArray, StringArray};
use arrow::datatypes::{DataType, UInt32Type};
use bytes::Bytes;
use parquet::basic::{Compression, Encoding, Type, ZstdLevel};
use parquet::column::page::{CompressedPage, Page, PageWriter};
use parquet::column::writer::ColumnCloseResult;
use parquet::errors::{ParquetError, Result};
use parquet::file::metadata::{ColumnChunkMetaData, OffsetIndexBuilder};
use parquet::file::properties::{DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT, DEFAULT_PAGE_SIZE};
use parquet::file::writer::{SerializedPageWriter, SerializedRowGroupWriter, TrackedWrite};
use parquet::schema::types::ColumnDescPtr;

/// A run of rows with the same value, by the index of the value in the dictionary.
#[derive(Clone, Copy)]
struct Run {
    index: Option<u32>,
    rows: usize,
}

/// An encoded column chunk.
pub(crate) struct RunColumnChunk {
    data: Bytes,
    close: ColumnCloseResult,
}

impl RunColumnChunk {
    pub(crate) fn bytes_written(&self) -> usize {
        self.data.len()
    }

    pub(crate) fn append_to_row_group<W: std::io::Write + Send>(
        self,
        writer: &mut SerializedRowGroupWriter<'_, W>,
    ) -> Result<()> {
        writer.append_column(&self.data, self.close)
    }
}

/// Writes one column chunk of optional or required strings.
pub(crate) struct RunColumnWriter {
    descr: ColumnDescPtr,
    compressor: zstd::bulk::Compressor<'static>,
    /// Indices of the values in `dictionary`.
    indices: HashMap<Box<[u8]>, u32, ahash::RandomState>,
    /// Values of the dictionary page, each after its length.
    dictionary: Vec<u8>,
    /// Whether the dictionary is full, so that new pages hold plain values.
    plain: bool,
    page: PageBuilder,
    pages: Vec<CompressedPage>,
    offset_index: OffsetIndexBuilder,
    rows: usize,
}

/// Rows of the next data page.
#[derive(Default)]
struct PageBuilder {
    runs: Vec<Run>,
    /// Values of a plain page.
    plain: Vec<u8>,
    rows: usize,
}

impl RunColumnWriter {
    /// Returns whether `array` can be written as runs to the column of `descr`.
    pub(crate) fn supports(descr: &ColumnDescPtr, array: &dyn Array) -> bool {
        descr.physical_type() == Type::BYTE_ARRAY
            && descr.max_rep_level() == 0
            && descr.max_def_level() <= 1
            && matches!(array.data_type(), DataType::Dictionary(key, value)
                if **key == DataType::UInt32 && **value == DataType::Utf8)
    }

    pub(crate) fn try_new(descr: ColumnDescPtr) -> Result<Self> {
        let level = ZstdLevel::default().compression_level();
        Ok(Self {
            descr,
            compressor: zstd::bulk::Compressor::new(level)?,
            indices: HashMap::default(),
            dictionary: Vec::new(),
            plain: false,
            page: PageBuilder::default(),
            pages: Vec::new(),
            offset_index: OffsetIndexBuilder::new(),
            rows: 0,
        })
    }

    /// Appends `array`. The keys of a dictionary are equal within each of `runs`, which
    /// cover the array in order. `runs` is not used for plain strings.
    pub(crate) fn write(&mut self, array: &dyn Array, runs: &[Range<usize>]) -> Result<()> {
        if let Some(dictionary) = array.as_dictionary_opt::<UInt32Type>()
            && let Some(values) = dictionary.values().as_string_opt::<i32>()
        {
            for run in runs {
                let value = dictionary
                    .key(run.start)
                    .filter(|key| values.is_valid(*key))
                    .map(|key| values.value(key));
                self.push(value, run.len())?;
            }
            return Ok(());
        }
        let Some(strings) = array.as_any().downcast_ref::<StringArray>() else {
            return Err(ParquetError::General(format!(
                "cannot write {} as runs of strings",
                array.data_type()
            )));
        };
        let mut last: Option<(Option<&str>, usize)> = None;
        for value in strings {
            match &mut last {
                Some((previous, rows)) if *previous == value => *rows += 1,
                _ => {
                    if let Some((value, rows)) = last.replace((value, 1)) {
                        self.push(value, rows)?;
                    }
                }
            }
        }
        if let Some((value, rows)) = last {
            self.push(value, rows)?;
        }
        Ok(())
    }

    fn push(&mut self, value: Option<&str>, mut rows: usize) -> Result<()> {
        while rows > 0 {
            if self.page.rows >= DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT
                || self.page.plain.len() >= DEFAULT_PAGE_SIZE
            {
                self.flush_page()?;
            }
            let index = match value {
                Some(value) if !self.plain => {
                    let index = self.intern(value.as_bytes())?;
                    if index.is_none() {
                        // The page so far refers to the dictionary.
                        self.flush_page()?;
                        self.plain = true;
                    }
                    index
                }
                _ => None,
            };
            let mut len = rows.min(DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT - self.page.rows);
            if let Some(value) = value
                && self.plain
            {
                let width = value.len() + 4;
                let room = DEFAULT_PAGE_SIZE.saturating_sub(self.page.plain.len());
                len = len.min(room.div_ceil(width).max(1));
                for _ in 0..len {
                    let length = value.len() as u32;
                    self.page.plain.extend_from_slice(&length.to_le_bytes());
                    self.page.plain.extend_from_slice(value.as_bytes());
                }
            }
            // A plain page needs the runs only to tell which rows are null.
            let index = index.or(value.map(|_| 0));
            match self.page.runs.last_mut() {
                Some(run) if run.index == index => run.rows += len,
                _ => self.page.runs.push(Run { index, rows: len }),
            }
            self.page.rows += len;
            rows -= len;
        }
        Ok(())
    }

    /// Returns the index of `value`, or `None` if it is new and the dictionary is full.
    fn intern(&mut self, value: &[u8]) -> Result<Option<u32>> {
        if let Some(index) = self.indices.get(value) {
            return Ok(Some(*index));
        }
        if self.dictionary.len() >= DEFAULT_PAGE_SIZE {
            return Ok(None);
        }
        let index = self.indices.len() as u32;
        self.dictionary
            .extend_from_slice(&(value.len() as u32).to_le_bytes());
        self.dictionary.extend_from_slice(value);
        self.indices.insert(value.into(), index);
        Ok(Some(index))
    }

    fn flush_page(&mut self) -> Result<()> {
        if self.page.rows == 0 {
            return Ok(());
        }
        let page = std::mem::take(&mut self.page);
        let mut buffer = Vec::new();
        if self.descr.max_def_level() > 0 {
            buffer.extend_from_slice(&[0; 4]);
            let levels = page.runs.iter();
            let levels = levels.map(|run| (run.index.is_some() as u32, run.rows));
            encode_runs(levels, 1, &mut buffer);
            let length = (buffer.len() - 4) as u32;
            buffer[..4].copy_from_slice(&length.to_le_bytes());
        }
        let encoding = if self.plain {
            buffer.extend_from_slice(&page.plain);
            Encoding::PLAIN
        } else {
            let width = bit_width(self.indices.len());
            buffer.push(width);
            let indices = page.runs.iter();
            let indices = indices.filter_map(|run| Some((run.index?, run.rows)));
            encode_runs(indices, width, &mut buffer);
            Encoding::RLE_DICTIONARY
        };
        let uncompressed_size = buffer.len();
        let data_page = Page::DataPage {
            buf: self.compressor.compress(&buffer)?.into(),
            num_values: page.rows as u32,
            encoding,
            def_level_encoding: Encoding::RLE,
            rep_level_encoding: Encoding::RLE,
            statistics: None,
        };
        self.pages
            .push(CompressedPage::new(data_page, uncompressed_size));
        self.offset_index.append_row_count(page.rows as i64);
        self.rows += page.rows;
        Ok(())
    }

    /// Returns the memory of the dictionary and the pages.
    pub(crate) fn memory_size(&self) -> usize {
        let pages = self.pages.iter().map(CompressedPage::compressed_size);
        2 * self.dictionary.capacity()
            + self.indices.capacity() * size_of::<(Box<[u8]>, u32)>()
            + self.page.plain.capacity()
            + self.page.runs.capacity() * size_of::<Run>()
            + pages.sum::<usize>()
    }

    pub(crate) fn close(mut self) -> Result<RunColumnChunk> {
        self.flush_page()?;
        let mut sink = TrackedWrite::new(Vec::new());
        let mut writer = SerializedPageWriter::new(&mut sink);
        let mut uncompressed_size = 0;
        let mut dictionary_offset = None;
        let first = self.pages.first().map(CompressedPage::encoding);
        // A page without any value refers to the dictionary too.
        if first == Some(Encoding::RLE_DICTIONARY) {
            let page = Page::DictionaryPage {
                buf: self.compressor.compress(&self.dictionary)?.into(),
                num_values: self.indices.len() as u32,
                encoding: Encoding::PLAIN,
                is_sorted: false,
            };
            let page = CompressedPage::new(page, self.dictionary.len());
            let spec = writer.write_page(page)?;
            uncompressed_size += spec.uncompressed_size;
            dictionary_offset = Some(spec.offset as i64);
        }
        let mut data_offset = None;
        let mut encodings = vec![Encoding::PLAIN, Encoding::RLE];
        for page in self.pages {
            if !encodings.contains(&page.encoding()) {
                encodings.push(page.encoding());
            }
            let spec = writer.write_page(page)?;
            uncompressed_size += spec.uncompressed_size;
            data_offset.get_or_insert(spec.offset as i64);
            self.offset_index
                .append_offset_and_size(spec.offset as i64, spec.compressed_size as i32);
        }
        let data = Bytes::from(sink.into_inner()?);
        let metadata = ColumnChunkMetaData::builder(self.descr)
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_encodings(encodings)
            .set_total_compressed_size(data.len() as i64)
            .set_total_uncompressed_size(uncompressed_size as i64)
            .set_num_values(self.rows as i64)
            .set_data_page_offset(data_offset.unwrap_or(0))
            .set_dictionary_page_offset(dictionary_offset);
        let close = ColumnCloseResult {
            bytes_written: data.len() as u64,
            rows_written: self.rows as u64,
            metadata: metadata.build()?,
            bloom_filter: None,
            column_index: None,
            offset_index: Some(self.offset_index.build()),
        };
        Ok(RunColumnChunk { data, close })
    }
}

/// Returns the bits of the largest index of a dictionary with `len` values.
fn bit_width(len: usize) -> u8 {
    (usize::BITS - len.saturating_sub(1).leading_zeros()) as u8
}

/// Appends values in the hybrid encoding of run-length encoded and bit-packed values.
/// Runs of at least 8 values are run-length encoded.
fn encode_runs(runs: impl Iterator<Item = (u32, usize)>, width: u8, out: &mut Vec<u8>) {
    let mut packed = Vec::new();
    let mut runs = runs.peekable();
    while let Some((value, mut rows)) = runs.next() {
        // Neighbors are equal where a null row between them was left out.
        while let Some((_, more)) = runs.next_if(|(next, _)| *next == value) {
            rows += more;
        }
        // Bit-packed values come in groups of 8.
        let fill = rows.min(packed.len().next_multiple_of(8) - packed.len());
        packed.extend(std::iter::repeat_n(value, fill));
        rows -= fill;
        if rows >= 8 {
            pack(&mut packed, width, out);
            put_varint((rows as u64) << 1, out);
            let bytes = (width as usize).div_ceil(8);
            out.extend_from_slice(&value.to_le_bytes()[..bytes]);
        } else {
            packed.extend(std::iter::repeat_n(value, rows));
        }
    }
    let len = packed.len().next_multiple_of(8);
    packed.resize(len, 0);
    pack(&mut packed, width, out);
}

/// Appends `values`, a multiple of 8, as one bit-packed run.
fn pack(values: &mut Vec<u32>, width: u8, out: &mut Vec<u8>) {
    if values.is_empty() {
        return;
    }
    put_varint(((values.len() / 8) as u64) << 1 | 1, out);
    let (mut bits, mut filled) = (0u64, 0);
    for value in values.drain(..) {
        bits |= (value as u64) << filled;
        filled += width as usize;
        while filled >= 8 {
            out.push(bits as u8);
            bits >>= 8;
            filled -= 8;
        }
    }
}

fn put_varint(mut value: u64, out: &mut Vec<u8>) {
    while value > 0x7f {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, DictionaryArray, RecordBatch, UInt32Array};
    use arrow::datatypes::{Field, Schema, SchemaRef};
    use object_store::ObjectStore;
    use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
    use parquet::file::metadata::PageIndexPolicy;

    use crate::parquet_row_group::RowGroupFile;
    use crate::parquet_writer::{ParquetCreationPolicy, ParquetWriterLimits};

    use super::*;

    fn logical_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("tag", DataType::Utf8, true)]))
    }

    /// Writes `batches` as one row group, and returns the file and whether the column
    /// was written as runs.
    async fn write(batches: Vec<ArrayRef>) -> (Bytes, bool) {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let (mut file, encoder) = RowGroupFile::open_with_creation(
            logical_schema(),
            store.clone(),
            "f",
            Some(ParquetWriterLimits {
                row_group_rows: usize::MAX,
                flush_threshold_bytes: usize::MAX,
                max_row_groups: 1,
            }),
            0,
            ParquetCreationPolicy::Overwrite,
        )
        .await
        .unwrap();
        let batches = batches.into_iter().map(|array| {
            let field = Field::new("tag", array.data_type().clone(), true);
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap()
        });
        let group = encoder.encode(0, batches.collect(), None).unwrap();
        let runs = group.has_run_columns();
        file.push_encoded(group, None).await.unwrap();
        file.finish(None).await.unwrap();
        (store.read("f").await.unwrap().to_bytes(), runs)
    }

    fn read(bytes: Bytes) -> Vec<Option<String>> {
        // The offsets of all pages must be valid.
        let options = ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required);
        let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, options).unwrap();
        let mut rows = Vec::new();
        for batch in reader.build().unwrap() {
            let batch = batch.unwrap();
            let values = batch.column(0).as_string::<i32>().iter();
            rows.extend(values.map(|value| value.map(str::to_string)));
        }
        rows
    }

    fn dictionary(keys: Vec<Option<u32>>, values: Vec<Option<String>>) -> ArrayRef {
        let values = values.iter().map(Option::as_deref).collect::<StringArray>();
        Arc::new(DictionaryArray::new(
            UInt32Array::from(keys),
            Arc::new(values) as _,
        ))
    }

    fn rows(array: &ArrayRef) -> Vec<Option<String>> {
        let array = arrow::compute::cast(array, &DataType::Utf8).unwrap();
        let values = array.as_string::<i32>().iter();
        values.map(|value| value.map(str::to_string)).collect()
    }

    async fn check(batches: Vec<ArrayRef>) -> Bytes {
        let expected = batches.iter().flat_map(rows).collect::<Vec<_>>();
        let (bytes, runs) = write(batches).await;
        assert!(runs);
        assert!(read(bytes.clone()) == expected, "rows differ");
        bytes
    }

    #[tokio::test]
    async fn runs_of_any_length_are_read_back() {
        let mut state = 7u64;
        let mut random = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        // Lengths around a group of 8, and runs that span several pages.
        for longest in [1, 3, 9, 300, 50_000] {
            for distinct in [1, 2, 200, 70_000] {
                let mut batches = Vec::new();
                for _ in 0..3 {
                    let mut keys = Vec::new();
                    while keys.len() < 30_000 {
                        let key = random(distinct + 1) as u32;
                        let key = (u64::from(key) < distinct).then_some(key);
                        let len = 1 + random(longest) as usize;
                        keys.extend(std::iter::repeat_n(key, len));
                    }
                    // Null and equal values behind different keys.
                    let value = |i: u64| (i % 11 != 5).then(|| format!("value-{}", i / 2));
                    batches.push(dictionary(keys, (0..distinct).map(value).collect()));
                }
                check(batches).await;
            }
        }
    }

    #[tokio::test]
    async fn full_dictionaries_fall_back_to_plain_pages() {
        let values = (0..40_000).map(|i| Some(format!("{i:064}")));
        let keys = (0..40_000u32).flat_map(|i| [Some(i), Some(i), None]);
        let bytes = check(vec![
            dictionary(keys.collect(), values.collect()),
            dictionary(vec![Some(0); 50], vec![Some("last".to_string())]),
        ])
        .await;
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let column = reader.metadata().row_group(0).column(0);
        let encodings = column.encodings().collect::<Vec<_>>();
        assert!(encodings.contains(&Encoding::RLE_DICTIONARY));
        assert!(encodings.contains(&Encoding::PLAIN));
        assert!(column.statistics().is_none());
    }

    #[tokio::test]
    async fn columns_without_values_are_read_back() {
        check(vec![dictionary(vec![None; 100], vec![])]).await;
    }

    #[tokio::test]
    async fn plain_strings_may_follow_dictionaries() {
        let plain = StringArray::from(vec![Some("a"), Some("a"), None, Some("b")]);
        check(vec![
            dictionary(vec![None; 5], vec![]),
            dictionary(vec![Some(0); 20], vec![Some("a".to_string())]),
            Arc::new(plain),
        ])
        .await;
    }

    #[test]
    fn short_runs_are_bit_packed() {
        let mut out = Vec::new();
        encode_runs([(1, 3), (0, 2), (1, 20)].into_iter(), 1, &mut out);
        // One group of 8 with the first 3 of the 20 ones, and a run of the others.
        assert_eq!(out, vec![3, 0b1110_0111, 17 << 1, 1]);
    }
}
