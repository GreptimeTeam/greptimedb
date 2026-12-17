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

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use datafusion::execution::memory_pool::MemoryReservation;
use datatypes::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, DictionaryArray, RecordBatch, RecordBatchOptions,
    UInt32Array, UInt64Array,
};
use datatypes::arrow::buffer::Buffer;
use datatypes::arrow::compute::take;
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type};
use datatypes::arrow::ipc::{
    self,
    reader::read_record_batch,
    writer::{DictionaryTracker, EncodedData, IpcDataGenerator, IpcWriteContext, IpcWriteOptions},
};
use mito_codec::row_converter::sparse::{MAX_SPARSE_KEY_BYTES, read_prevalidated_series_ids};
use snafu::ResultExt;
use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;

use crate::cache::columnar::ObjectReader;
use crate::error::{OpenDalSnafu, Result};
use crate::metrics::ColumnarReadMetrics;
use crate::series_index::format::{SamplesBatch, SamplesReadRequest};
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples::metadata::{self, Bounds, Group, PageReference};
use crate::series_index::samples::reader::reserve_scan;
use crate::series_index::samples::{Manifest, MetricSeriesId, codec, invalid, require};

pub(super) const PAGE_ROWS: usize = 1024;
const KEY_BYTES: usize = 64 * 1024;
const KEY_COUNT: usize = 128;
const TARGET_SAMPLE_BYTES: usize = 16 * 1024 * 1024;
const MAX_SAMPLE_BYTES: usize = 128 * 1024 * 1024;
const MAX_KEY_AREA_BYTES: usize = 64 * 1024 * 1024;

fn failure(error: impl std::fmt::Display) -> crate::error::Error {
    invalid(format!("sample IPC: {error}"))
}

fn series_id(key: &[u8]) -> Result<MetricSeriesId> {
    let (table_id, tsid) = read_prevalidated_series_ids(key)
        .ok_or_else(|| invalid("invalid IPC sample series prefix"))?;
    Ok(MetricSeriesId { table_id, tsid })
}

pub(super) fn input_columns(
    batch: &RecordBatch,
    manifest: &Manifest,
) -> Result<(RecordBatch, usize)> {
    let key = batch
        .schema()
        .index_of(super::PRIMARY_KEY)
        .map_err(failure)?;
    let schema = manifest.schema();
    let fields = schema
        .fields()
        .iter()
        .skip(2)
        .take(3 + manifest.schema.fields.len())
        .cloned()
        .collect::<Vec<_>>();
    let arrays = fields
        .iter()
        .map(|field| {
            batch
                .column_by_name(field.name())
                .cloned()
                .ok_or_else(|| invalid("missing IPC sample column"))
        })
        .collect::<Result<Vec<_>>>()?;
    let samples = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(failure)?;
    Ok((samples, key))
}

struct Run {
    id: MetricSeriesId,
    end: u16,
}

struct Chunk {
    first: u16,
    offset: u64,
    stored: u32,
    decoded: u32,
}

pub(super) struct Encoder {
    options: IpcWriteOptions,
    ipc: IpcWriteContext,
    dictionaries: DictionaryTracker,
    key_compressor: zstd::bulk::Compressor<'static>,
    directory_compressor: zstd::bulk::Compressor<'static>,
    raw: Vec<u8>,
    stored: Vec<u8>,
    key_area: Vec<u8>,
    previous_key: Vec<u8>,
    previous_id: Option<MetricSeriesId>,
    pub(super) by_id: bool,
    #[cfg(test)]
    pub(crate) sample_bytes_limit: usize,
}

pub(super) struct EncodedPage {
    pub(super) sample: EncodedData,
    pub(super) key_area: Vec<u8>,
    pub(super) directory: Vec<u8>,
    pub(super) group: Group,
}

impl Encoder {
    pub(super) fn new() -> Result<Self> {
        Ok(Self {
            options: IpcWriteOptions::default(),
            ipc: IpcWriteContext::default(),
            dictionaries: DictionaryTracker::new(false),
            key_compressor: zstd::bulk::Compressor::new(1).map_err(failure)?,
            directory_compressor: zstd::bulk::Compressor::new(1).map_err(failure)?,
            raw: Vec::new(),
            stored: Vec::new(),
            key_area: Vec::new(),
            previous_key: Vec::new(),
            previous_id: None,
            by_id: true,
            #[cfg(test)]
            sample_bytes_limit: MAX_SAMPLE_BYTES,
        })
    }

    pub(super) fn page_rows(batch: &RecordBatch) -> usize {
        // Also bound pages for wide schemas and large variable-width arrays.
        let average = batch
            .get_array_memory_size()
            .div_ceil(batch.num_rows().max(1));
        PAGE_ROWS.min((TARGET_SAMPLE_BYTES / average.max(1)).max(1))
    }

    /// Returns `None` when the page needs a smaller row slice.
    pub(super) fn encode(
        &mut self,
        samples: &RecordBatch,
        keys: &dyn Array,
        first: usize,
        start: u64,
    ) -> Result<Option<EncodedPage>> {
        let dictionary = keys.as_any().downcast_ref::<DictionaryArray<UInt32Type>>();
        let mut runs = Vec::<Run>::new();
        let mut keys_in_page = Vec::<(&[u8], u16)>::new();
        if self.by_id {
            let ids = super::SampleIds::new(keys)?;
            for row in first..first + samples.num_rows() {
                let id = ids.id(row)?;
                let end = (row - first + 1) as u16;
                if let Some(last) = runs.last_mut() {
                    require(last.id <= id, "unsorted IPC page IDs")?;
                    if last.id == id {
                        last.end = end;
                        continue;
                    }
                }
                runs.push(Run { id, end });
            }
            require(
                self.previous_id.is_none_or(|id| id <= runs[0].id),
                "unsorted IPC page boundary",
            )?;
        } else {
            let binary = if let Some(dictionary) = dictionary {
                dictionary.values().as_any().downcast_ref::<BinaryArray>()
            } else {
                keys.as_any().downcast_ref::<BinaryArray>()
            }
            .ok_or_else(|| invalid("unsupported IPC key array"))?;
            let mut prior_index = None;
            for row in first..first + samples.num_rows() {
                require(keys.is_valid(row), "null IPC sample key")?;
                let index = dictionary.map_or(row, |dict| dict.keys().value(row) as usize);
                let end = (row - first + 1) as u16;
                if dictionary.is_some() && prior_index == Some(index) {
                    keys_in_page.last_mut().unwrap().1 = end;
                    continue;
                }
                require(
                    index < binary.len() && binary.is_valid(index),
                    "invalid IPC key dictionary entry",
                )?;
                let key = binary.value(index);
                match keys_in_page.last_mut() {
                    Some((last, count)) if *last == key => *count = end,
                    Some((last, _)) => {
                        require(*last < key, "unsorted IPC page keys")?;
                        keys_in_page.push((key, end));
                    }
                    None => keys_in_page.push((key, end)),
                }
                prior_index = Some(index);
            }
            require(
                self.previous_key.as_slice() <= keys_in_page[0].0,
                "unsorted IPC page boundary",
            )?;
        }
        let (dictionaries, data) = IpcDataGenerator::default()
            .encode(
                samples,
                &mut self.dictionaries,
                &self.options,
                &mut self.ipc,
            )
            .map_err(failure)?;
        require(dictionaries.is_empty(), "unexpected sample IPC dictionary")?;
        let metadata_len = data.ipc_message.len();
        let body_offset = 8 + metadata_len.next_multiple_of(8);
        let size = body_offset + data.arrow_data.len();
        #[cfg(not(test))]
        let sample_bytes_limit = MAX_SAMPLE_BYTES;
        #[cfg(test)]
        let sample_bytes_limit = self.sample_bytes_limit;
        if size > sample_bytes_limit {
            return Ok(None);
        }
        let payload_end = start + size as u64;
        self.key_area.clear();
        let mut chunks = Vec::new();
        runs.reserve(keys_in_page.len());
        let mut offset = 0;
        while offset < keys_in_page.len() {
            self.raw.clear();
            let first = offset;
            while let Some(&(key, end)) = keys_in_page.get(offset) {
                require(
                    key.len() <= MAX_SPARSE_KEY_BYTES,
                    "IPC key exceeds byte limit",
                )?;
                if first != offset
                    && (offset - first == KEY_COUNT || self.raw.len() + key.len() + 4 > KEY_BYTES)
                {
                    break;
                }
                self.raw.extend((key.len() as u32).to_le_bytes());
                self.raw.extend_from_slice(key);
                runs.push(Run {
                    id: series_id(key)?,
                    end,
                });
                offset += 1;
            }
            self.stored.clear();
            self.stored
                .reserve(zstd::zstd_safe::compress_bound(self.raw.len()));
            self.key_compressor
                .compress_to_buffer(&self.raw, &mut self.stored)
                .map_err(failure)?;
            chunks.push(Chunk {
                first: first as u16,
                offset: self.key_area.len() as u64,
                stored: self.stored.len() as u32,
                decoded: self.raw.len() as u32,
            });
            if self.key_area.len() + self.stored.len() > MAX_KEY_AREA_BYTES {
                return Ok(None);
            }
            self.key_area.extend_from_slice(&self.stored);
        }
        let key_end = payload_end + self.key_area.len() as u64;
        self.raw.clear();
        self.raw.extend((runs.len() as u16).to_le_bytes());
        self.raw.extend((chunks.len() as u16).to_le_bytes());
        for run in &runs {
            self.raw.extend(run.id.table_id.to_le_bytes());
            self.raw.extend(run.id.tsid.to_le_bytes());
            self.raw.extend(run.end.to_le_bytes());
        }
        for c in &chunks {
            self.raw.extend(c.first.to_le_bytes());
            self.raw.extend(c.offset.to_le_bytes());
            self.raw.extend(c.stored.to_le_bytes());
            self.raw.extend(c.decoded.to_le_bytes());
        }
        let (payload, bytes) = metadata::pack_page_into(
            &mut self.directory_compressor,
            &self.raw,
            &mut self.stored,
            key_end,
        )?;
        let (time, _) = datatypes::timestamp::timestamp_array_to_primitive(samples.column(0))
            .ok_or_else(|| invalid("IPC page lacks timestamp"))?;
        let min = time
            .values()
            .iter()
            .copied()
            .min()
            .ok_or_else(|| invalid("empty IPC page"))?;
        let max = time.values().iter().copied().max().unwrap();
        let bounds = Bounds {
            first: runs[0].id,
            last: runs.last().unwrap().id,
            min,
            max,
        };
        if self.by_id {
            self.previous_id = Some(bounds.last);
        } else {
            self.previous_key.clear();
            self.previous_key
                .extend_from_slice(keys_in_page.last().unwrap().0);
        }
        Ok(Some(EncodedPage {
            sample: data,
            key_area: std::mem::take(&mut self.key_area),
            directory: bytes.to_vec(),
            group: Group {
                start,
                rows: samples.num_rows() as u64,
                blocks: runs.len() as u64,
                root: PageReference { bounds, payload },
                depth: 1,
                payload_end,
                key_end,
                logical_key_end: key_end,
            },
        }))
    }
    pub(super) fn recycle_key_area(&mut self, bytes: Vec<u8>) {
        self.key_area = bytes;
    }
}

fn number<const N: usize>(bytes: &[u8], at: usize) -> Result<[u8; N]> {
    bytes
        .get(at..at + N)
        .ok_or_else(|| invalid("truncated IPC page directory"))?
        .try_into()
        .map_err(failure)
}

// Unfiltered scans can read the adjacent sample and key payloads with the directory.
pub(super) const MAX_COALESCED_GROUP: u64 = 256 * 1024;

pub(super) fn record_group_io(
    metrics: &mut ColumnarReadMetrics,
    reads: u64,
    bytes: usize,
    started: Instant,
) {
    *metrics.bytes.entry("ipc_group_read").or_default() += bytes as u64;
    *metrics.counts.entry("ipc_group_read").or_default() += reads;
    metrics.add_elapsed("ipc_group_range_wall", started.elapsed());
}

struct ReadChunk {
    rows: Range<usize>,
    first: usize,
    decoded: usize,
    range: Range<u64>,
}

fn key_window_range(chunks: &[ReadChunk]) -> Range<u64> {
    let mut window = chunks[0].range.clone();
    for next in &chunks[1..] {
        if next.range.start != window.end || next.range.end - window.start > MAX_COALESCED_GROUP {
            break;
        }
        window.end = next.range.end;
    }
    window
}

#[derive(Default)]
pub(super) struct Decoder {
    zstd: Option<zstd::bulk::Decompressor<'static>>,
    directory: codec::PayloadDecoder,
}

impl Decoder {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn read_group(
        &mut self,
        reader: &ObjectReader,
        group: &Group,
        prefetched: Option<Bytes>,
        request: &SamplesReadRequest,
        ids: Option<&[MetricSeriesId]>,
        projection: &[usize],
        schema: SchemaRef,
        disk_schema: SchemaRef,
        page_schema: Option<&SchemaRef>,
        metrics: &mut ColumnarReadMetrics,
        reservation: Option<&MemoryReservation>,
    ) -> Result<Vec<SamplesBatch>> {
        let directory_started = Instant::now();
        let reference = &group.root.payload;
        let end = reference.end()?;
        let needs_samples = projection.iter().any(|&column| column >= 2)
            || request.start.is_some()
            || request.end.is_some();
        let start = if needs_samples {
            group.start
        } else {
            group.payload_end
        };
        let by_id = group.payload_end == group.key_end
            || request.keys.as_ref().is_some_and(|keys| keys.by_id());
        let full_scan = ids.is_none() && request.table_id.is_none();
        // Cap extra key bytes independently of the full-scan window. Coalesce a small
        // group if several selected IDs would use its chunks.
        let selected_group = needs_samples
            && group.key_end - group.payload_end <= 32 * 1024
            && (ids.is_some_and(|ids| ids.len() == 1)
                || ids.is_some_and(|ids| {
                    let first = ids.partition_point(|id| *id < group.root.bounds.first);
                    ids.get(first + 3)
                        .is_some_and(|id| *id <= group.root.bounds.last)
                }));
        let whole = (!by_id || group.payload_end == group.key_end)
            && (full_scan || selected_group)
            && request.start.is_none()
            && request.end.is_none()
            && end
                .checked_sub(start)
                .is_some_and(|size| size <= MAX_COALESCED_GROUP);
        let whole = whole || prefetched.is_some();
        let window_start = if whole { start } else { reference.offset };
        let window_bytes = if prefetched.is_none() {
            (end - window_start) as usize
        } else {
            0
        };
        reserve_scan(reservation, window_bytes + reference.decoded as usize)?;
        let window = if let Some(bytes) = prefetched {
            bytes
        } else {
            let read_started = Instant::now();
            let window = reader.read(window_start..end).await.context(OpenDalSnafu)?;
            record_group_io(metrics, 1, window.len(), read_started);
            if whole {
                *metrics.counts.entry("payload_reads").or_default() += 1;
            }
            window
        };
        require(
            window.len() as u64 == end - window_start,
            "truncated IPC directory window",
        )?;
        if whole {
            *metrics.bytes.entry("fetched").or_default() += reference.offset - start;
        }
        let directory = window.slice((reference.offset - window_start) as usize..);
        let unpack_started = Instant::now();
        let index = reference.unpack_with_decoder(&directory, &mut self.directory)?;
        let prune_started = Instant::now();
        metrics.add_elapsed("ipc_directory_unpack", prune_started - unpack_started);
        let run_count = u16::from_le_bytes(number(index, 0)?) as usize;
        let chunk_count = u16::from_le_bytes(number(index, 2)?) as usize;
        require(
            run_count > 0
                && run_count as u64 == group.blocks
                && (chunk_count == 0) == (group.payload_end == group.key_end)
                && index.len() == 4 + run_count * 14 + chunk_count * 18,
            "invalid IPC directory length",
        )?;
        // One group reservation covers run bookkeeping, row indices and array headers.
        reserve_scan(
            reservation,
            run_count * (256 + projection.len() * 128)
                + group.rows.min(u16::MAX.into()) as usize * 32,
        )?;
        let (runs, _) = index[4..4 + run_count * 14].as_chunks::<14>();
        let id_at = |entry: &[u8; 14]| MetricSeriesId {
            table_id: u32::from_le_bytes(entry[..4].try_into().unwrap()),
            tsid: u64::from_le_bytes(entry[4..12].try_into().unwrap()),
        };
        let end_at = |entry: &[u8; 14]| u16::from_le_bytes([entry[12], entry[13]]);
        let point = ids.filter(|ids| ids.len() == 1).and_then(<[_]>::first);
        let (first, last) = if let Some(id) = point {
            // The writer sorts sparse keys by their big-endian table and series
            // prefix. Take the whole ID run to preserve exact-key collisions.
            let first = runs.partition_point(|entry| id_at(entry) < *id);
            let last = runs.partition_point(|entry| id_at(entry) <= *id);
            require(first <= last, "unordered IPC series runs")?;
            (first, last)
        } else {
            (0, run_count)
        };
        let mut selected = Vec::new();
        let mut previous = if first == 0 {
            0
        } else {
            end_at(&runs[first - 1])
        };
        for (i, entry) in (first..last).zip(&runs[first..last]) {
            let current = Run {
                id: id_at(entry),
                end: end_at(entry),
            };
            require(
                current.end > previous && u64::from(current.end) <= group.rows,
                "invalid IPC row span",
            )?;
            let start = previous;
            previous = current.end;
            if ids.is_none_or(|ids| ids.binary_search(&current.id).is_ok())
                && request.table_id.is_none_or(|id| id == current.id.table_id)
            {
                selected.push((i, start, current));
            }
        }
        require(
            u64::from(end_at(&runs[run_count - 1])) == group.rows,
            "invalid IPC group row count",
        )?;
        metrics.add_elapsed("ipc_directory_prune", prune_started.elapsed());
        metrics.add_elapsed("columnar_metadata_wall", directory_started.elapsed());
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        // The prepared merge can express a full scan as an exact-key set. A group whose
        // every directory run survives coarse pruning can still read a single payload window.
        let grouped_payload = if !by_id
            && !whole
            && selected.len() == run_count
            && group.key_end - start <= MAX_COALESCED_GROUP
        {
            reserve_scan(reservation, (group.key_end - start) as usize)?;
            let started = Instant::now();
            let bytes = reader
                .read(start..group.key_end)
                .await
                .context(OpenDalSnafu)?;
            require(
                bytes.len() as u64 == group.key_end - start,
                "truncated IPC payload window",
            )?;
            record_group_io(metrics, 1, bytes.len(), started);
            *metrics.bytes.entry("fetched").or_default() += bytes.len() as u64;
            *metrics.counts.entry("payload_reads").or_default() += 1;
            metrics.add_elapsed("columnar_payload_fetch_wall", started.elapsed());
            Some(bytes)
        } else {
            None
        };
        let payload_window = if whole {
            Some(&window)
        } else {
            grouped_payload.as_ref()
        };
        // Arrow Binary offsets are signed. Large keys still work through the series path.
        let page_batches = if page_schema.is_some() && needs_samples {
            let mut decoded_key_bytes = 0u64;
            for chunk in 0..chunk_count {
                let at = 4 + run_count * 14 + chunk * 18;
                decoded_key_bytes += u64::from(u32::from_le_bytes(number(index, at + 14)?));
            }
            decoded_key_bytes <= i32::MAX as u64
        } else {
            false
        };
        let mut keys = (page_batches && !by_id).then(BinaryBuilder::new);
        let mut row_indices = Vec::new();
        let mut key_indices = Vec::new();
        let mut tables = Vec::new();
        let mut tsids = Vec::new();
        let want_table = page_batches && projection.contains(&0);
        let want_tsid = page_batches && projection.contains(&1);
        let mut output = Vec::new();
        let mut position = 0;
        let mut chunks = Vec::with_capacity(chunk_count);
        for chunk_idx in 0..if by_id { 0 } else { chunk_count } {
            let at = 4 + run_count * 14 + chunk_idx * 18;
            let first = u16::from_le_bytes(number(index, at)?) as usize;
            let stored = u32::from_le_bytes(number(index, at + 10)?) as usize;
            let decoded = u32::from_le_bytes(number(index, at + 14)?) as usize;
            let offset = u64::from_le_bytes(number(index, at + 2)?);
            let end = if chunk_idx + 1 == chunk_count {
                run_count
            } else {
                u16::from_le_bytes(number(index, at + 18)?) as usize
            };
            require(
                first < end
                    && end <= run_count
                    && decoded <= MAX_SPARSE_KEY_BYTES + 4
                    && stored <= zstd::zstd_safe::compress_bound(decoded),
                "invalid IPC key chunk",
            )?;
            let next = position + selected[position..].partition_point(|(i, _, _)| *i < end);
            if next == position {
                continue;
            }
            require(selected[position].0 >= first, "invalid IPC key chunk order")?;
            let offset = group
                .payload_end
                .checked_add(offset)
                .ok_or_else(|| invalid("IPC key offset overflow"))?;
            let limit = offset
                .checked_add(stored as u64)
                .ok_or_else(|| invalid("IPC key range overflow"))?;
            require(limit <= group.key_end, "IPC key chunk outside key area")?;
            chunks.push(ReadChunk {
                rows: position..next,
                first,
                decoded,
                range: offset..limit,
            });
            position = next;
        }
        require(by_id || position == selected.len(), "missing IPC key chunk")?;
        let decoded_keys: usize = chunks.iter().map(|chunk| chunk.decoded).sum();
        let largest_key_frame = chunks.iter().map(|chunk| chunk.decoded).max().unwrap_or(0);
        let key_window_bytes = if !by_id && payload_window.is_none() {
            chunks
                .iter()
                .map(|chunk| (chunk.range.end - chunk.range.start) as usize)
                .max()
                .unwrap_or(0)
                .max((group.key_end - group.payload_end).min(MAX_COALESCED_GROUP) as usize)
        } else {
            0
        };
        // Decoded frames can back returned keys. A separate frame-sized allowance covers
        // scratch, and dictionary output can briefly retain the building and final buffers.
        let key_copies = if page_batches { 3 } else { 1 };
        reserve_scan(
            reservation,
            2 * key_window_bytes + largest_key_frame + decoded_keys * key_copies,
        )?;
        let mut raw = Vec::new();
        let mut key_window = Bytes::new();
        let mut key_range = 0..0;
        let batch = if !needs_samples {
            None
        } else {
            let len = group.payload_end - group.start;
            require(
                len <= MAX_SAMPLE_BYTES as u64,
                "IPC sample page exceeds byte limit",
            )?;
            // Arrow can retain the input and copy its columns for a scattered projection.
            let copies =
                usize::from(payload_window.is_none()) + 1 + usize::from(page_schema.is_some());
            reserve_scan(reservation, len as usize * copies)?;
            let sample_started = Instant::now();
            let payload = if let Some(bytes) = payload_window {
                bytes.slice(..len as usize)
            } else if by_id {
                let payload = reader
                    .read(group.start..group.payload_end)
                    .await
                    .context(OpenDalSnafu)?;
                *metrics.bytes.entry("fetched").or_default() += payload.len() as u64;
                *metrics.counts.entry("payload_reads").or_default() += 1;
                record_group_io(metrics, 1, payload.len(), sample_started);
                payload
            } else {
                // The directory already selected these key bytes. Both reads are required
                // and charged before either starts, even when a time bound clips all rows.
                key_range = key_window_range(&chunks);
                let (payload, keys) = futures::try_join!(
                    reader.read(group.start..group.payload_end),
                    reader.read(key_range.clone()),
                )
                .context(OpenDalSnafu)?;
                require(
                    keys.len() as u64 == key_range.end - key_range.start,
                    "truncated IPC key window",
                )?;
                key_window = keys;
                let bytes = payload.len() + key_window.len();
                *metrics.bytes.entry("fetched").or_default() += bytes as u64;
                *metrics.counts.entry("payload_reads").or_default() += 2;
                record_group_io(metrics, 2, bytes, sample_started);
                payload
            };
            metrics.add_elapsed("columnar_payload_fetch_wall", sample_started.elapsed());
            let decode_started = Instant::now();
            let batch = decode_batch(payload, disk_schema)?;
            metrics.add_elapsed("columnar_decode", decode_started.elapsed());
            require(
                batch.num_rows() as u64 == group.rows,
                "IPC batch row mismatch",
            )?;
            Some(batch)
        };
        let time = if request.start.is_some() || request.end.is_some() {
            Some(
                datatypes::timestamp::timestamp_array_to_primitive(
                    batch
                        .as_ref()
                        .ok_or_else(|| invalid("missing IPC sample page"))?
                        .column(0),
                )
                .ok_or_else(|| invalid("IPC batch lacks timestamp"))?
                .0,
            )
        } else {
            None
        };
        let mut metric_ids = Vec::new();
        if by_id {
            for (_, start, run) in &selected {
                let rows = usize::from(run.end - *start);
                let (low, high) = time.as_ref().map_or((0, rows), |time| {
                    let values = &time.values()[usize::from(*start)..usize::from(run.end)];
                    let low = request
                        .start
                        .map_or(0, |start| values.partition_point(|&v| v < start));
                    let high = request
                        .end
                        .map_or(rows, |end| values.partition_point(|&v| v < end));
                    (low, high)
                });
                if low >= high {
                    continue;
                }
                let count = high - low;
                let offset = usize::from(*start) + low;
                if page_batches {
                    metric_ids.extend(std::iter::repeat_n(
                        crate::read::flat_merge::metric_number(run.id),
                        count,
                    ));
                    row_indices.extend(offset as u32..(offset + count) as u32);
                    if want_table {
                        tables.extend(std::iter::repeat_n(run.id.table_id, count));
                    }
                    if want_tsid {
                        tsids.extend(std::iter::repeat_n(run.id.tsid, count));
                    }
                    continue;
                }
                let arrays = projection
                    .iter()
                    .map(|&index| match index {
                        0 => Arc::new(UInt32Array::from(vec![run.id.table_id; count])) as _,
                        1 => Arc::new(UInt64Array::from(vec![run.id.tsid; count])) as _,
                        index => batch
                            .as_ref()
                            .unwrap()
                            .column(index - 2)
                            .slice(offset, count),
                    })
                    .collect();
                let output_batch = RecordBatch::try_new_with_options(
                    schema.clone(),
                    arrays,
                    &RecordBatchOptions::new().with_row_count(Some(count)),
                )
                .map_err(failure)?;
                output.push(SamplesBatch::Metric {
                    batch: output_batch,
                    id: run.id,
                });
            }
        }
        for (index, chunk) in chunks.iter().enumerate() {
            let ReadChunk {
                rows,
                first,
                decoded,
                range,
            } = chunk;
            let first = *first;
            let decoded = *decoded;
            let key_started = Instant::now();
            let stored = if let Some(bytes) = payload_window {
                bytes.slice((range.start - start) as usize..(range.end - start) as usize)
            } else {
                if range.start < key_range.start || range.end > key_range.end {
                    key_range = key_window_range(&chunks[index..]);
                    key_window = reader.read(key_range.clone()).await.context(OpenDalSnafu)?;
                    require(
                        key_window.len() as u64 == key_range.end - key_range.start,
                        "truncated IPC key window",
                    )?;
                    *metrics.bytes.entry("fetched").or_default() += key_window.len() as u64;
                    *metrics.counts.entry("payload_reads").or_default() += 1;
                    record_group_io(metrics, 1, key_window.len(), key_started);
                }
                key_window.slice(
                    (range.start - key_range.start) as usize
                        ..(range.end - key_range.start) as usize,
                )
            };
            metrics.add_elapsed("columnar_payload_fetch_wall", key_started.elapsed());
            let key_decode_started = Instant::now();
            if self.zstd.is_none() {
                self.zstd = Some(zstd::bulk::Decompressor::new().map_err(failure)?);
            }
            raw.clear();
            raw.reserve_exact(decoded);
            self.zstd
                .as_mut()
                .unwrap()
                .decompress_to_buffer(&stored, &mut raw)
                .map_err(failure)?;
            metrics.add_elapsed("columnar_key_page_decode", key_decode_started.elapsed());
            require(
                raw.len() == decoded,
                "IPC key chunk decoded length mismatch",
            )?;
            // A lone selection should not pin an entire decoded key chunk.
            let shared =
                (!page_batches && rows.len() > 1).then(|| Bytes::from(std::mem::take(&mut raw)));
            let raw = shared.as_deref().unwrap_or(&raw);
            let output_started = Instant::now();
            let mut cursor = 0;
            let mut slot = first;
            for (i, start, run) in &selected[rows.clone()] {
                while slot < *i {
                    cursor += 4 + u32::from_le_bytes(number(raw, cursor)?) as usize;
                    slot += 1;
                }
                let len = u32::from_le_bytes(number(raw, cursor)?) as usize;
                let key = raw
                    .get(cursor + 4..cursor + 4 + len)
                    .ok_or_else(|| invalid("truncated IPC key"))?;
                if request
                    .keys
                    .as_ref()
                    .is_some_and(|keys| !keys.keys().contains(key))
                {
                    continue;
                }
                let rows = usize::from(run.end - *start);
                let (low, high) = time.as_ref().map_or((0, rows), |time| {
                    let values = &time.values()[usize::from(*start)..usize::from(run.end)];
                    let low = request
                        .start
                        .map_or(0, |start| values.partition_point(|&v| v < start));
                    let high = request
                        .end
                        .map_or(rows, |end| values.partition_point(|&v| v < end));
                    (low, high)
                });
                if low >= high {
                    continue;
                }
                let count = high - low;
                let offset = usize::from(*start) + low;
                if let Some(keys) = &mut keys {
                    require(
                        keys.values_slice().len() + key.len() <= i32::MAX as usize,
                        "IPC page key dictionary exceeds Arrow binary limit",
                    )?;
                    let index = keys.offsets_slice().len() as u32 - 1;
                    keys.append_value(key);
                    key_indices.extend(std::iter::repeat_n(index, count));
                    row_indices.extend(offset as u32..(offset + count) as u32);
                    if want_table {
                        tables.extend(std::iter::repeat_n(run.id.table_id, count));
                    }
                    if want_tsid {
                        tsids.extend(std::iter::repeat_n(run.id.tsid, count));
                    }
                    continue;
                }
                // The writer derives the directory ID from this exact key. The normal read
                // path trusts that mapping and uses the full bytes for collision-safe lookup.
                let key = match &shared {
                    Some(chunk) => chunk.slice(cursor + 4..cursor + 4 + len),
                    None => Bytes::copy_from_slice(key),
                };
                let key = ExactSeriesKey::from_ipc_directory(run.id, key);
                let arrays = projection
                    .iter()
                    .map(|&index| match index {
                        0 => Arc::new(UInt32Array::from(vec![run.id.table_id; count])) as _,
                        1 => Arc::new(UInt64Array::from(vec![run.id.tsid; count])) as _,
                        index => batch
                            .as_ref()
                            .unwrap()
                            .column(index - 2)
                            .slice(offset, count),
                    })
                    .collect();
                let output_batch = RecordBatch::try_new_with_options(
                    schema.clone(),
                    arrays,
                    &RecordBatchOptions::new().with_row_count(Some(count)),
                )
                .map_err(failure)?;
                output.push(SamplesBatch::Series {
                    batch: output_batch,
                    key,
                });
            }
            metrics.add_elapsed("columnar_ipc_key_and_batch", output_started.elapsed());
        }
        if !row_indices.is_empty() {
            let started = Instant::now();
            let batch = batch
                .as_ref()
                .ok_or_else(|| invalid("missing IPC sample page"))?;
            let first = row_indices[0] as usize;
            let count = row_indices.len();
            let contiguous = row_indices[count - 1] as usize - first + 1 == count;
            let rows = (!contiguous).then(|| UInt32Array::from(row_indices));
            let table: ArrayRef = Arc::new(UInt32Array::from(tables));
            let tsid: ArrayRef = Arc::new(UInt64Array::from(tsids));
            let mut columns = projection
                .iter()
                .map(|&index| match index {
                    0 => Ok(table.clone()),
                    1 => Ok(tsid.clone()),
                    index => {
                        let column = batch.column(index - 2);
                        match &rows {
                            Some(rows) => take(column.as_ref(), rows, None).map_err(failure),
                            None if count == batch.num_rows() => Ok(column.clone()),
                            None => Ok(column.slice(first, count)),
                        }
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            let schema = page_schema
                .ok_or_else(|| invalid("missing IPC page schema"))?
                .clone();
            let schema = if let Some(mut keys) = keys {
                let dictionary = DictionaryArray::<UInt32Type>::try_new(
                    UInt32Array::from(key_indices),
                    Arc::new(keys.finish()),
                )
                .map_err(failure)?;
                columns.push(Arc::new(dictionary));
                schema
            } else {
                columns.push(Arc::new(datatypes::arrow::array::Decimal128Array::from(
                    metric_ids,
                )));
                crate::read::flat_merge::metric_schema(&schema)
            };
            *metrics.counts.entry("ipc_flat_batches").or_default() += 1;
            output.push(SamplesBatch::Page(
                RecordBatch::try_new(schema, columns).map_err(failure)?,
            ));
            metrics.add_elapsed("columnar_ipc_key_and_batch", started.elapsed());
        }
        Ok(output)
    }
}

pub(super) fn decode_batch(bytes: Bytes, schema: SchemaRef) -> Result<RecordBatch> {
    let length = u64::from_le_bytes(number(&bytes, 0)?) as usize;
    require(
        length <= bytes.len().saturating_sub(8),
        "invalid IPC metadata length",
    )?;
    let offset = 8 + length.next_multiple_of(8);
    require(offset <= bytes.len(), "invalid IPC body offset")?;
    let data = Buffer::from(bytes);
    let message = ipc::root_as_message(&data[8..8 + length]).map_err(failure)?;
    let batch = message
        .header_as_record_batch()
        .ok_or_else(|| invalid("invalid IPC sample message"))?;
    read_record_batch(
        &data.slice(offset),
        batch,
        schema,
        &HashMap::new(),
        None,
        &message.version(),
    )
    .map_err(failure)
}

pub(super) fn disk_schema(schema: &Schema) -> SchemaRef {
    Arc::new(Schema::new(
        schema.fields()[2..schema.fields().len() - 1].to_vec(),
    ))
}

pub(super) fn flat_page_schema(projected: &Schema) -> SchemaRef {
    let mut fields = projected.fields().to_vec();
    fields.push(Arc::new(Field::new(
        PRIMARY_KEY_COLUMN_NAME,
        DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Binary)),
        false,
    )));
    Arc::new(Schema::new(fields))
}
