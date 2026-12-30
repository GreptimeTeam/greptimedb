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

//! Streaming sample writing with bounded blocks and owned outputs.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use common_time::timestamp::TimeUnit;
use datatypes::arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, StructArray, UInt8Array, UInt64Array,
};
use datatypes::arrow::compute::concat;
use datatypes::arrow::compute::kernels::coalesce::BatchCoalescer;
use datatypes::arrow::datatypes::DataType;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::DataType as _;
use datatypes::timestamp::timestamp_array_to_primitive;
use futures::FutureExt;
use object_store::ObjectStore;
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{FileId, consts};

use crate::cache::file_cache::FileType;
use crate::error::{ComputeArrowSnafu, Result, SerdeJsonSnafu};
use crate::metrics::{
    NARTHEX_REUSED_TIMESTAMP_BYTES, NARTHEX_REUSED_TIMESTAMPS, NARTHEX_SAMPLE_CHUNK_BYTES,
    NARTHEX_SAMPLE_CHUNKS,
};
use crate::read::FlatSource;
use crate::series_index::artifact_writer::{Outputs, PairWriteMetrics, StageTimer};
use crate::series_index::cache::{SeriesSelection, SeriesWriteDecision};
use crate::series_index::columnar::writer::{ColumnarWriter, timestamp_values};
use crate::series_index::format::FormatWriter;
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples::bulk::NarthexBulkPart;
use crate::series_index::samples::histogram::ChunkBound;
use crate::series_index::samples::ipc_pages;
use crate::series_index::samples::metadata::{
    self, Block, Column, KeyRef, Page, PageReference, PayloadReference,
};
use crate::series_index::samples::{
    ColumnarSamplesFormat, DECIMAL_FLOAT64_ENCODING, DECIMAL_PLANES_ENCODING, FLOAT64_ENCODING,
    GRID_TIME_ENCODING, MANIFEST_LIMIT, MAX_ROWS, Manifest, MemoryArtifact, MemorySamplePart,
    MetricSeriesId, Part, PartDescriptor, SHUFFLED_FLOAT64_ENCODING, SamplesLayout, SamplesSchema,
    TimestampColumn, TimestampUnit, ValueColumn, codec, histogram, invalid, require, valid_rows,
    validate_narthex_metadata,
};
use crate::sst::file::{NarthexSamplePartMeta, NarthexSamplesMeta};
use crate::sst::location::narthex_part_path;

use crate::sst::DEFAULT_WRITE_BUFFER_SIZE;

/// A partition-filtered merge can yield a batch per series. Repack those
/// fragments before layout sampling so the IPC encoder sees page-sized batches.
pub(crate) fn coalesce_compaction_batches(mut source: FlatSource) -> FlatSource {
    let schema = source.schema().clone();
    let mode = source.dedup_mode();
    let stream = async_stream::try_stream! {
        let mut pending = None;
        while let Some(batch) = source.next_batch().await? {
            if batch.num_rows() == 0 {
                continue;
            }
            let pages = pending.get_or_insert_with(|| {
                BatchCoalescer::new(batch.schema(), ipc_pages::PAGE_ROWS)
                    .with_biggest_coalesce_batch_size(Some(ipc_pages::PAGE_ROWS - 1))
            });
            pages.push_batch(batch).context(ComputeArrowSnafu)?;
            while let Some(page) = pages.next_completed_batch() {
                yield page;
            }
            // Variable-width columns can retain large buffers even for short slices.
            if pages.size() >= ipc_pages::TARGET_SAMPLE_BYTES {
                pages.finish_buffered_batch().context(ComputeArrowSnafu)?;
                if let Some(page) = pages.next_completed_batch() {
                    yield page;
                }
            }
        }
        if let Some(mut pages) = pending {
            pages.finish_buffered_batch().context(ComputeArrowSnafu)?;
            if let Some(page) = pages.next_completed_batch() {
                yield page;
            }
        }
    };
    FlatSource::new_stream(schema, Box::pin(stream)).with_dedup_mode(mode)
}

/// Both destinations receive exactly the same file framing and codec output.
enum Destination {
    Store {
        outputs: Outputs,
        parts: smallvec::SmallVec<[NarthexSamplePartMeta; 1]>,
    },
    Memory {
        current: Option<Vec<u8>>,
        parts: Vec<MemorySamplePart>,
        blocks: Vec<(usize, Block)>,
        series: Box<crate::series_index::columnar::writer::BulkSeriesEncoder>,
    },
}

impl Destination {
    fn series_timer(&self) -> Option<StageTimer<'_>> {
        match self {
            Self::Store { outputs, .. } => outputs.metrics.as_ref().map(|m| m.series()),
            Self::Memory { .. } => None,
        }
    }

    fn is_open(&self) -> bool {
        match self {
            Self::Store { outputs, .. } => outputs.active.is_some(),
            Self::Memory { current, .. } => current.is_some(),
        }
    }

    fn part_count(&self) -> usize {
        match self {
            Self::Store { parts, .. } => parts.len(),
            Self::Memory { parts, .. } => parts.len(),
        }
    }

    async fn open(&mut self, path: String) -> Result<()> {
        match self {
            Self::Store { outputs, .. } => outputs.open(path).await,
            Self::Memory { current, .. } => {
                *current = Some(Vec::new());
                Ok(())
            }
        }
    }

    async fn write(&mut self, bytes: Vec<u8>) -> Result<()> {
        match self {
            Self::Store { outputs, .. } => outputs.write(bytes.into()).await,
            Self::Memory { current, .. } => {
                current.as_mut().expect("open memory object").extend(bytes);
                Ok(())
            }
        }
    }

    async fn close(&mut self, part_id: u32, file_size: u64, tail_size: u64) -> Result<()> {
        match self {
            Self::Store { outputs, parts } => {
                outputs.close(FileType::Samples(part_id), file_size).await?;
                parts.push(NarthexSamplePartMeta {
                    file_size,
                    tail_size,
                });
            }
            Self::Memory { current, parts, .. } => {
                let bytes = Bytes::from(
                    current
                        .take()
                        .expect("open memory object")
                        .into_boxed_slice(),
                );
                parts.push(MemorySamplePart { bytes, tail_size });
            }
        }
        Ok(())
    }

    async fn cleanup(&mut self) -> Result<()> {
        if let Self::Store { outputs, .. } = self {
            outputs.cleanup().await?;
        }
        Ok(())
    }
}

/// Coalesces encoded columns across blocks before handing them to OpenDAL.
#[derive(Default)]
struct SampleBuffer {
    bytes: Vec<u8>,
}

impl SampleBuffer {
    async fn write(&mut self, outputs: &mut Destination, mut bytes: &[u8]) -> Result<()> {
        if let Destination::Memory { current, .. } = outputs {
            current
                .as_mut()
                .expect("open memory part")
                .extend_from_slice(bytes);
            return Ok(());
        }
        let capacity = DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize;
        while !bytes.is_empty() {
            if self.bytes.capacity() == 0 {
                self.bytes.reserve_exact(capacity);
            }
            let count = bytes.len().min(capacity - self.bytes.len());
            self.bytes.extend_from_slice(&bytes[..count]);
            bytes = &bytes[count..];
            if self.bytes.len() == capacity {
                self.flush(outputs).await?;
            }
        }
        Ok(())
    }

    async fn flush(&mut self, outputs: &mut Destination) -> Result<()> {
        if !self.bytes.is_empty() {
            outputs.write(std::mem::take(&mut self.bytes)).await?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct BlockScratch {
    nullable: Vec<Option<u64>>,
    decimals: codec::DecimalPacker,
    encoded: Vec<u8>,
    /// Timestamps written with their block because the shared area is full.
    time: Vec<u8>,
    compressed: Vec<u8>,
}

/// Distinct timestamps of the pending group up to a size limit, written behind its blocks. Series of
/// one scrape target have the same ones.
#[derive(Default)]
struct SharedTimes {
    encoded: Vec<u8>,
    /// Row count and payload by a hash of a few timestamps.
    payloads: HashMap<u64, (usize, PayloadReference)>,
    /// Blocks and stored bytes that referred to an earlier block, over all groups.
    reused: (u64, u64),
}

impl SharedTimes {
    /// Irregular timestamps repeat too rarely to buffer more of them. The last chunk may exceed it.
    const LIMIT: usize = 1024 * 1024;
    /// Added to offsets in `encoded` until the group is written.
    const PENDING: u64 = 1 << 63;

    /// Refers to equal timestamps of an earlier block or encodes them. Appends them to `own` when
    /// the shared area is full.
    fn place(
        &mut self,
        times: &[i64],
        compressor: &mut zstd::bulk::Compressor<'_>,
        own: &mut Vec<u8>,
        compressed: &mut Vec<u8>,
    ) -> Result<PayloadReference> {
        let mut hasher = DefaultHasher::new();
        times.len().hash(&mut hasher);
        times.last().hash(&mut hasher);
        for time in times.iter().step_by((times.len() / 16).max(1)) {
            time.hash(&mut hasher);
        }
        let hash = hasher.finish();
        if let Some(&(rows, payload)) = self.payloads.get(&hash)
            && rows == times.len()
        {
            let at = payload.offset as usize;
            let bytes = payload.unpack(&self.encoded[at..at + payload.stored as usize])?;
            let stored = codec::decode_numbers(&bytes, payload.encoding, rows)?;
            if stored.iter().zip(times).all(|(&a, &b)| a as i64 == b) {
                self.reused.0 += 1;
                self.reused.1 += u64::from(payload.stored);
                return Ok(PayloadReference {
                    offset: payload.offset + Self::PENDING,
                    ..payload
                });
            }
        }
        let shared = self.encoded.len() < Self::LIMIT;
        let out = if shared { &mut self.encoded } else { own };
        let start = out.len();
        let encoding = codec::append_time(times, out);
        let mut payload = metadata::pack_chunk_tail(compressor, out, compressed, start, encoding)?;
        if shared {
            self.payloads.insert(hash, (times.len(), payload));
            payload.offset += Self::PENDING;
        }
        Ok(payload)
    }

    fn clear(&mut self) {
        self.encoded.clear();
        self.payloads.clear();
    }
}

#[derive(Default)]
struct DescriptorScratch {
    raw: Vec<u8>,
    compressed: Vec<u8>,
}

/// Time bounds of a nonempty run: its first and last timestamps when `sorted`, otherwise its
/// minimum and maximum.
#[inline]
fn run_time_bounds(times: &[i64], sorted: bool) -> (i64, i64) {
    if sorted {
        let first = times[0];
        let last = times[times.len() - 1];
        debug_assert!(times.windows(2).all(|w| w[0] <= w[1]));
        return (first, last);
    }
    times[1..]
        .iter()
        .fold((times[0], times[0]), |(lower, upper), &time| {
            (lower.min(time), upper.max(time))
        })
}

/// Key columns of the pending block, which holds rows of the series in `SamplesWriter::last`.
#[derive(Default)]
struct PendingRows {
    timestamps: Vec<i64>,
    sequences: Vec<u64>,
    operations: Vec<u8>,
}
impl PendingRows {
    fn len(&self) -> usize {
        self.timestamps.len()
    }

    fn clear(&mut self) {
        self.timestamps.clear();
        self.sequences.clear();
        self.operations.clear();
    }
}
/// One field's values for the rows of the pending block, in row order.
enum PendingField {
    Float {
        /// Null rows hold an arbitrary value.
        values: Vec<f64>,
        /// Ascending positions of the null rows.
        nulls: Vec<usize>,
    },
    /// Runs of rows borrowed from input batches, concatenated once when the block is encoded.
    Histogram {
        runs: Vec<(ArrayRef, usize, usize)>,
        bound: ChunkBound,
    },
}
impl PendingField {
    fn clear(&mut self) {
        match self {
            Self::Float { values, nulls } => {
                values.clear();
                nulls.clear();
            }
            Self::Histogram { runs, bound } => {
                runs.clear();
                *bound = ChunkBound::default();
            }
        }
    }

    fn new(field: &ValueColumn) -> Self {
        if field.is_histogram() {
            Self::Histogram {
                runs: Vec::new(),
                bound: ChunkBound::default(),
            }
        } else {
            Self::Float {
                values: Vec::new(),
                nulls: Vec::new(),
            }
        }
    }

    fn append(&mut self, input: &FieldInput<'_>, rows: Range<usize>) -> Result<()> {
        match (self, input) {
            (Self::Float { values, nulls }, FieldInput::Float(array)) => {
                if array.null_count() > 0 {
                    let base = values.len();
                    nulls.extend(
                        rows.clone()
                            .filter(|&i| array.is_null(i))
                            .map(|i| base + i - rows.start),
                    );
                }
                values.extend_from_slice(&array.values()[rows]);
            }
            (Self::Histogram { runs, .. }, FieldInput::Histogram(array, _)) => {
                runs.push(((*array).clone(), rows.start, rows.len()));
            }
            _ => return Err(invalid("sample field kind changed between rows")),
        }
        Ok(())
    }
}
/// One input batch's column for a field.
enum FieldInput<'a> {
    Float(&'a Float64Array),
    Histogram(&'a ArrayRef, &'a StructArray),
}
pub(crate) struct SamplesWriter {
    ipc_encoder: Option<ipc_pages::Encoder>,
    options: ColumnarSamplesFormat,
    manifest: Manifest,
    prefix: String,
    outputs: Destination,
    compressor: zstd::bulk::Compressor<'static>,
    output_buffer: SampleBuffer,
    scratch: BlockScratch,
    descriptor: DescriptorScratch,
    /// Canonical sparse key of the series that owns `rows` and `last`.
    series_key: Option<ExactSeriesKey>,
    rows: PendingRows,
    /// Rows a block holds before its fields' own chunk limits apply.
    block_rows: usize,
    /// Field values of `rows`, one entry per manifest field.
    fields: Vec<PendingField>,
    last: Option<(MetricSeriesId, i64, u64)>,
    num_series: u64,
    ordinal: u64,
    leaves: Vec<Vec<Block>>,
    leaf_bytes: usize,
    descriptor_bytes: usize,
    position: u64,
    groups: Vec<metadata::Group>,
    group_rows: u64,
    group_blocks: u64,
    /// Exact keys for the active group. Pending blocks reference offsets
    /// within this buffer until the final payload position is known.
    keys: Vec<u8>,
    times: SharedTimes,
    /// Written chunks and their stored bytes by encoding.
    chunks: BTreeMap<u16, (u64, u64)>,
    /// Cache decisions of the series index this writer feeds.
    selection: SeriesSelection,
    /// Rows appended to the series index, ignoring skipped ones.
    index_rows: u64,
    failed: bool,
}
impl SamplesWriter {
    /// Generates historical fixtures for compatibility and corruption tests.
    #[cfg(test)]
    pub(super) fn legacy(
        options: ColumnarSamplesFormat,
        metadata: RegionMetadataRef,
        store: ObjectStore,
        prefix: &str,
        file_id: FileId,
    ) -> Result<Self> {
        let mut writer = Self::new(options, metadata, store, prefix, file_id)?;
        writer.manifest.schema.layout = if let Some(encoder) = &mut writer.ipc_encoder {
            encoder.by_id = false;
            SamplesLayout::ArrowIpc
        } else {
            SamplesLayout::SeriesBlocks
        };
        Ok(writer)
    }

    pub(crate) fn set_pair_metrics(&mut self, metrics: Arc<PairWriteMetrics>) {
        if let Destination::Store { outputs, .. } = &mut self.outputs {
            outputs.metrics = Some(metrics);
        }
    }

    #[cfg(feature = "enterprise")]
    pub(crate) fn set_remote_write(&mut self, remote: crate::cache::remote_write::RemoteParts) {
        if let Destination::Store { outputs, .. } = &mut self.outputs {
            outputs.remote = Some(Box::new(remote));
        }
    }

    #[cfg(feature = "enterprise")]
    pub(crate) fn set_time_end(&mut self, end: common_time::Timestamp) {
        if let Destination::Store { outputs, .. } = &mut self.outputs
            && let Some(remote) = &mut outputs.remote
        {
            remote.set_time_end(end);
        }
    }

    pub(crate) fn set_upload(&mut self, upload: crate::cache::write_cache::NarthexUpload) {
        if let Destination::Store { outputs, .. } = &mut self.outputs {
            outputs.upload = Some(upload);
        }
    }

    pub fn new(
        options: ColumnarSamplesFormat,
        metadata: RegionMetadataRef,
        store: ObjectStore,
        prefix: &str,
        file_id: FileId,
    ) -> Result<Self> {
        Self::with_destination(
            options,
            metadata,
            Destination::Store {
                outputs: Outputs::new(store),
                parts: Default::default(),
            },
            prefix,
            file_id,
        )
    }

    fn with_destination(
        options: ColumnarSamplesFormat,
        metadata: RegionMetadataRef,
        outputs: Destination,
        prefix: &str,
        file_id: FileId,
    ) -> Result<Self> {
        validate_narthex_metadata(&metadata)?;
        require(
            (1..=MAX_ROWS).contains(&options.block_rows)
                && (1..=metadata::ROOT_CAPACITY).contains(&options.root_capacity)
                && (188..=metadata::PAGE_LIMIT).contains(&options.page_bytes)
                && options.part_bytes > 0
                && options.metadata_bytes > 0,
            "invalid samples packing options",
        )?;
        let timestamp = metadata.time_index_column();
        let DataType::Timestamp(unit, None) = timestamp.column_schema.data_type.as_arrow_type()
        else {
            return Err(invalid("samples require a timestamp time index"));
        };
        let fields = metadata
            .field_columns()
            .map(ValueColumn::new)
            .collect::<Result<Vec<_>>>()?;
        let ipc_encoder = options
            .ipc_pages
            .then(ipc_pages::Encoder::new)
            .transpose()?;
        let pending_fields = fields.iter().map(PendingField::new).collect();
        let block_rows = (1..=options.block_rows)
            .rev()
            .find(|&rows| valid_rows(rows, fields.len()))
            .ok_or_else(|| invalid("too many sample fields"))?;
        let manifest = Manifest {
            file_id,
            schema: SamplesSchema {
                layout: if options.ipc_pages {
                    SamplesLayout::ArrowIpcId
                } else {
                    SamplesLayout::SeriesBlocksId
                },
                timestamp: TimestampColumn {
                    column_id: timestamp.column_id,
                    name: timestamp.column_schema.name.clone(),
                    unit: TimestampUnit::from_arrow(&unit),
                },
                fields,
            },
            files: Vec::new(),
        };
        manifest.validate_schema()?;
        require(
            prefix.ends_with('/') && !prefix.split('/').any(|part| part == ".."),
            "invalid samples output prefix",
        )?;
        Ok(Self {
            ipc_encoder,
            options,
            manifest,
            prefix: prefix.to_owned(),
            outputs,
            compressor: zstd::bulk::Compressor::new(1)
                .map_err(|e| invalid(format!("sample compression: {e}")))?,
            output_buffer: SampleBuffer::default(),
            scratch: BlockScratch::default(),
            descriptor: DescriptorScratch::default(),
            series_key: None,
            rows: PendingRows::default(),
            block_rows,
            fields: pending_fields,
            last: None,
            num_series: 0,
            ordinal: 0,
            leaves: Vec::new(),
            leaf_bytes: 12,
            descriptor_bytes: 0,
            position: 0,
            groups: Vec::new(),
            group_rows: 0,
            group_blocks: 0,
            keys: Vec::new(),
            times: SharedTimes::default(),
            chunks: BTreeMap::new(),
            selection: SeriesSelection::disabled(),
            index_rows: 0,
            failed: false,
        })
    }
    pub(crate) fn memory(
        metadata: RegionMetadataRef,
        options: ColumnarSamplesFormat,
    ) -> Result<Self> {
        let id = FileId::random();
        Self::with_destination(
            options,
            metadata.clone(),
            Destination::Memory {
                current: None,
                parts: Vec::new(),
                blocks: Vec::new(),
                series: Box::new(
                    crate::series_index::columnar::writer::BulkSeriesEncoder::new(&metadata),
                ),
            },
            "memory/",
            id,
        )
    }

    pub(crate) fn push_memory(&mut self, batch: &RecordBatch) -> Result<usize> {
        // The memory destination has no asynchronous I/O or task dependencies.
        self.write_with_index(batch, None)
            .now_or_never()
            .expect("memory writer is synchronous")
            .map(|batch| batch.num_rows())
    }

    pub(crate) fn finish_memory(mut self) -> Result<NarthexBulkPart> {
        self.finish_parts()
            .now_or_never()
            .expect("memory writer is synchronous")?;
        let Destination::Memory {
            parts,
            series,
            mut blocks,
            ..
        } = self.outputs
        else {
            unreachable!()
        };
        blocks.shrink_to_fit();
        Ok(NarthexBulkPart::new(MemoryArtifact {
            file_id: self.manifest.file_id,
            flush_outputs: Default::default(),
            parts,
            series: series.finish()?,
            blocks,
            fields: self.manifest.schema.fields,
        }))
    }

    #[cfg(test)]
    pub(crate) fn set_ipc_sample_bytes_limit(&mut self, limit: usize) {
        self.ipc_encoder.as_mut().unwrap().sample_bytes_limit = limit;
    }

    /// Distinct series emitted so far, including the current open block.
    pub(crate) fn num_series(&self) -> u64 {
        self.num_series
    }

    /// Different sparse keys can share an ID. Their timestamps can restart when
    /// the input switches keys. Keep the first labels and skip only rows that
    /// would break the encoded order. Compare IDs only on an order violation.
    fn ordered_batch<'a>(&mut self, batch: &'a RecordBatch) -> Result<Cow<'a, RecordBatch>> {
        if !self.manifest.schema.layout.by_id() || batch.num_rows() == 0 {
            return Ok(Cow::Borrowed(batch));
        }
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .ok_or_else(|| invalid(format!("missing sample input column {name}")))
        };
        let (times, _) = timestamp_values(column(&self.manifest.schema.timestamp.name)?)?;
        let seq = column(consts::SEQUENCE_COLUMN_NAME)?
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| invalid("invalid sample sequence type"))?;
        require(
            times.null_count() == 0 && seq.null_count() == 0,
            "null sample timestamp/sequence",
        )?;
        let ids = super::SampleIds::new(column(consts::PRIMARY_KEY_COLUMN_NAME)?.as_ref())?;
        let mut keep = None;
        let mut previous = None;
        for row in 0..batch.num_rows() {
            let time = times.value(row);
            let sequence = seq.value(row);
            let breaks_order = |t, s| time < t || (time == t && sequence > s);
            let skip = if let Some(i) = previous {
                breaks_order(times.value(i), seq.value(i)) && ids.id(i)? == ids.id(row)?
            } else if let Some((id, t, s)) = self.last {
                breaks_order(t, s) && id == ids.id(row)?
            } else {
                false
            };
            if skip {
                keep.get_or_insert_with(|| vec![true; batch.num_rows()])[row] = false;
            } else {
                previous = Some(row);
            }
        }
        // Block encoding tracks its own cursor as it fills blocks.
        if self.ipc_encoder.is_some()
            && let Some(i) = previous
        {
            self.last = Some((ids.id(i)?, times.value(i), seq.value(i)));
        }
        let Some(keep) = keep else {
            return Ok(Cow::Borrowed(batch));
        };
        let filtered = datatypes::arrow::compute::filter_record_batch(
            batch,
            &datatypes::arrow::array::BooleanArray::from(keep),
        )
        .context(ComputeArrowSnafu)?;
        crate::metrics::NARTHEX_OUT_OF_ORDER_SAMPLES_SKIPPED
            .inc_by((batch.num_rows() - filtered.num_rows()) as u64);
        Ok(Cow::Owned(filtered))
    }

    /// Feed the same ID runs to the optional series index without scanning the keys again.
    pub(crate) async fn write_with_index<'a>(
        &mut self,
        batch: &'a RecordBatch,
        index: Option<&mut ColumnarWriter>,
    ) -> Result<Cow<'a, RecordBatch>> {
        require(!self.failed, "sample writer failed previously")?;
        self.failed = true;
        let batch = self.ordered_batch(batch)?;
        if self.ipc_encoder.is_some() {
            self.write_ipc_batch(&batch, index).await?;
        } else {
            self.write_batch(&batch, index).await?;
        }
        self.failed = false;
        Ok(batch)
    }

    async fn write_ipc_batch(
        &mut self,
        batch: &RecordBatch,
        mut index: Option<&mut ColumnarWriter>,
    ) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let (samples, key) = ipc_pages::input_columns(batch, &self.manifest)?;
        let index_cols = if index.is_some() {
            Some((
                super::SampleIds::new(batch.column(key).as_ref())?,
                timestamp_values(samples.column(0))?,
            ))
        } else {
            None
        };
        let sorted_runs = self.manifest.schema.layout.by_id();
        let mut run_items = Vec::new();
        let mut run_decisions = Vec::new();
        let page_rows = ipc_pages::Encoder::page_rows(&samples);
        let mut offset = 0;
        while offset < samples.num_rows() {
            if !self.outputs.is_open() {
                let id = u32::try_from(self.outputs.part_count())
                    .map_err(|_| invalid("too many sample parts"))?;
                self.outputs
                    .open(narthex_part_path(&self.prefix, id as usize, "samples"))
                    .await?;
                self.output_buffer
                    .write(&mut self.outputs, metadata::HEADER)
                    .await?;
                self.position = metadata::HEADER_SIZE;
            }
            let mut rows = page_rows.min(samples.num_rows() - offset);
            let encoder = self.ipc_encoder.as_mut().unwrap();
            let page = loop {
                let input = samples.slice(offset, rows);
                if let Some(page) =
                    encoder.encode(&input, batch.column(key).as_ref(), offset, self.position)?
                {
                    break page;
                }
                require(rows > 1, "single IPC sample exceeds page byte limit")?;
                rows /= 2;
            };
            if let (Some(index), Some((ids, (times, unit)))) = (index.as_deref_mut(), &index_cols) {
                let _timer = self.outputs.series_timer();
                let time_values = times.values();
                let unit = *unit;
                if let Some(bounds) = self.selection.bounds() {
                    run_items.clear();
                    run_items.reserve(page.runs.len());
                    let mut first = offset;
                    for run in &page.runs {
                        let end = offset + usize::from(run.end);
                        let (lower, upper) = run_time_bounds(&time_values[first..end], sorted_runs);
                        run_items.push((
                            run.id,
                            (
                                common_time::Timestamp::new(lower, unit),
                                common_time::Timestamp::new(upper, unit),
                            ),
                        ));
                        first = end;
                    }
                    self.selection.decide_batch(&run_items, &mut run_decisions);
                    let mut first = offset;
                    for ((run, &(_, (min_ts, max_ts))), &decision) in page
                        .runs
                        .iter()
                        .zip(run_items.iter())
                        .zip(run_decisions.iter())
                    {
                        let end = offset + usize::from(run.end);
                        match decision {
                            SeriesWriteDecision::Skip => {}
                            SeriesWriteDecision::WriteTight => {
                                index
                                    .append_samples_with_bounds(
                                        run.id,
                                        ids.bytes(first)?,
                                        (end - first) as u64,
                                        min_ts,
                                        max_ts,
                                    )
                                    .await?;
                                self.index_rows += 1;
                            }
                            SeriesWriteDecision::WriteCover => {
                                index
                                    .append_covering_samples(
                                        run.id,
                                        ids.bytes(first)?,
                                        (end - first) as u64,
                                        bounds,
                                    )
                                    .await?;
                                self.index_rows += 1;
                            }
                        }
                        first = end;
                    }
                } else {
                    let mut first = offset;
                    for run in &page.runs {
                        let end = offset + usize::from(run.end);
                        let (lower, upper) = run_time_bounds(&time_values[first..end], sorted_runs);
                        index
                            .append_samples_with_bounds(
                                run.id,
                                ids.bytes(first)?,
                                (end - first) as u64,
                                common_time::Timestamp::new(lower, unit),
                                common_time::Timestamp::new(upper, unit),
                            )
                            .await?;
                        self.index_rows += 1;
                        first = end;
                    }
                }
            }
            let end = page.group.root.payload.end()?;
            let length = page.sample.ipc_message.len();
            self.output_buffer
                .write(&mut self.outputs, &(length as u64).to_le_bytes())
                .await?;
            self.output_buffer
                .write(&mut self.outputs, &page.sample.ipc_message)
                .await?;
            self.output_buffer
                .write(
                    &mut self.outputs,
                    &[0; 7][..length.next_multiple_of(8) - length],
                )
                .await?;
            self.output_buffer
                .write(&mut self.outputs, &page.sample.arrow_data)
                .await?;
            self.output_buffer
                .write(&mut self.outputs, &page.key_area)
                .await?;
            self.output_buffer
                .write(&mut self.outputs, &page.directory)
                .await?;
            self.num_series += page.new_series;
            encoder.recycle_key_area(page.key_area);
            offset += rows;
            self.groups.push(page.group);
            self.position = end;
            if self.position >= self.options.part_bytes || self.groups.len() == metadata::MAX_GROUPS
            {
                self.finish_part().await?;
            }
        }
        Ok(())
    }

    /// Appends one series run to the index, or omits it when a published row covers it.
    ///
    /// The selection and the row counter are passed separately so the caller keeps its own
    /// borrow of the encoder for the rest of the page.
    async fn append_index_run(
        selection: &mut SeriesSelection,
        index_rows: &mut u64,
        index: &mut ColumnarWriter,
        id: MetricSeriesId,
        key: &[u8],
        times: &[i64],
        unit: TimeUnit,
    ) -> Result<()> {
        if selection.bounds().is_none() {
            index.append_samples(id, key, times, unit).await?;
            *index_rows += 1;
            return Ok(());
        }
        let (lower, upper) = run_time_bounds(times, false);
        let min_ts = common_time::Timestamp::new(lower, unit);
        let max_ts = common_time::Timestamp::new(upper, unit);
        let range = (min_ts, max_ts);
        match selection.decide(id, range) {
            SeriesWriteDecision::Skip => {}
            SeriesWriteDecision::WriteTight => {
                index
                    .append_samples_with_bounds(id, key, times.len() as u64, min_ts, max_ts)
                    .await?;
                *index_rows += 1;
            }
            SeriesWriteDecision::WriteCover => {
                let bounds = selection
                    .bounds()
                    .ok_or_else(|| invalid("covering row without bucket bounds"))?;
                index
                    .append_covering_samples(id, key, times.len() as u64, bounds)
                    .await?;
                *index_rows += 1;
            }
        }
        Ok(())
    }

    /// Installs the cache decisions this writer applies to its index rows.
    pub(crate) fn set_series_selection(&mut self, selection: SeriesSelection) {
        self.selection = selection;
    }

    /// Index rows appended so far.
    pub(crate) fn index_rows(&self) -> u64 {
        self.index_rows
    }

    /// Takes the rows the finished file would publish.
    pub(crate) fn take_selection(&mut self) -> SeriesSelection {
        std::mem::replace(&mut self.selection, SeriesSelection::disabled())
    }

    async fn write_batch(
        &mut self,
        batch: &RecordBatch,
        mut index: Option<&mut ColumnarWriter>,
    ) -> Result<()> {
        require(batch.num_columns() >= 4, "samples require flat batches")?;
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .ok_or_else(|| invalid(format!("missing sample input column {name}")))
        };
        let time = column(&self.manifest.schema.timestamp.name)?;
        require(
            time.data_type()
                == &DataType::Timestamp(self.manifest.schema.timestamp.unit.arrow(), None)
                && time.null_count() == 0,
            "samples timestamp type/null mismatch",
        )?;
        let (times, unit) = timestamp_array_to_primitive(time)
            .ok_or_else(|| invalid("invalid sample timestamp array"))?;
        let sequence = column(consts::SEQUENCE_COLUMN_NAME)?
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| invalid("invalid sample sequence type"))?;
        let operations = column(consts::OP_TYPE_COLUMN_NAME)?
            .as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| invalid("invalid sample operation type"))?;
        require(
            sequence.null_count() == 0 && operations.null_count() == 0,
            "null sample sequence/operation",
        )?;
        let fields = self
            .manifest
            .schema
            .fields
            .iter()
            .map(|field| {
                let array = column(&field.name)?;
                let input = if field.is_histogram() {
                    array
                        .as_struct_opt()
                        .map(|s| FieldInput::Histogram(array, s))
                } else {
                    array.as_any().downcast_ref().map(FieldInput::Float)
                };
                input.ok_or_else(|| invalid("invalid sample field array"))
            })
            .collect::<Result<Vec<_>>>()?;
        let keys = column(consts::PRIMARY_KEY_COLUMN_NAME)?;
        let ids = super::SampleIds::new(keys.as_ref())?;
        let by_id = self.manifest.schema.layout.by_id();
        let mut row = 0;
        while row < batch.num_rows() {
            let (id, end) = ids.run(row, batch.num_rows())?;
            if let Some(index) = index.as_deref_mut() {
                let _timer = self.outputs.series_timer();
                let values = &times.values()[row..end];
                Self::append_index_run(
                    &mut self.selection,
                    &mut self.index_rows,
                    index,
                    id,
                    ids.bytes(row)?,
                    values,
                    TimeUnit::from(unit),
                )
                .await?;
            }
            while row < end {
                let key = ids.bytes(row)?;
                let (new_series, series_end) = if by_id {
                    (self.last.is_none_or(|(last, _, _)| id != last), end)
                } else {
                    // Historical layouts keep colliding keys of one ID as separate series.
                    let mut next = row + 1;
                    while next < end && ids.bytes(next)? == key {
                        next += 1;
                    }
                    let current = self.series_key.as_ref();
                    (current.is_none_or(|current| current.bytes() != key), next)
                };
                let ordered = |last: (i64, u64), i: usize| {
                    let time = times.values()[i];
                    time > last.0 || (time == last.0 && sequence.values()[i] <= last.1)
                };
                match self.last {
                    Some((last, _, _)) if new_series => {
                        let sorted = if by_id {
                            last < id
                        } else {
                            self.series_key
                                .as_ref()
                                .is_some_and(|prior| prior.bytes() < key)
                        };
                        require(sorted, "sample input is not sorted by primary key")?;
                        self.flush_block().await?;
                        self.ordinal = 0;
                    }
                    Some((_, time, seq)) => {
                        require(ordered((time, seq), row), "sample input is not sorted")?
                    }
                    None => {}
                }
                require(
                    (row + 1..series_end)
                        .all(|i| ordered((times.values()[i - 1], sequence.values()[i - 1]), i)),
                    "sample input is not sorted",
                )?;
                require(
                    operations.values()[row..series_end]
                        .iter()
                        .all(|&op| op <= 1),
                    "unknown sample operation",
                )?;
                self.num_series += u64::from(new_series);
                if !by_id && new_series {
                    self.series_key = ExactSeriesKey::from_prevalidated_sparse_key(key);
                }
                if let Destination::Memory { series, .. } = &mut self.outputs {
                    for i in row..series_end {
                        let key = if new_series && i == row { key } else { &[] };
                        series.push(id, key, times.values()[i])?;
                    }
                }
                while row < series_end {
                    let mut count = self.admit_rows(&fields, row..series_end);
                    if count == 0 {
                        self.flush_block().await?;
                        count = self.admit_rows(&fields, row..series_end);
                        require(count > 0, "native histogram sample exceeds the chunk limit")?;
                    }
                    let rows = row..row + count;
                    row = rows.end;
                    self.last = Some((id, times.values()[row - 1], sequence.values()[row - 1]));
                    let pending = &mut self.rows;
                    pending
                        .timestamps
                        .extend_from_slice(&times.values()[rows.clone()]);
                    pending
                        .sequences
                        .extend_from_slice(&sequence.values()[rows.clone()]);
                    pending
                        .operations
                        .extend_from_slice(&operations.values()[rows.clone()]);
                    for (pending, input) in self.fields.iter_mut().zip(&fields) {
                        pending.append(input, rows.clone())?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Returns how many leading `rows` fit the pending block, charging them to the bounds of
    /// its histogram chunks.
    fn admit_rows(&mut self, fields: &[FieldInput<'_>], rows: Range<usize>) -> usize {
        let count = (self.block_rows - self.rows.len()).min(rows.len());
        if fields
            .iter()
            .all(|input| matches!(input, FieldInput::Float(_)))
        {
            return count;
        }
        for (admitted, row) in rows.take(count).enumerate() {
            let Some(bounds) = self.histogram_bounds(fields, row) else {
                return admitted;
            };
            let pending = self.fields.iter_mut().filter_map(|field| match field {
                PendingField::Histogram { bound, .. } => Some(bound),
                PendingField::Float { .. } => None,
            });
            for (pending, bound) in pending.zip(bounds) {
                *pending = bound;
            }
        }
        count
    }

    /// Each histogram field's chunk bound with row `i` appended to the pending block, in field
    /// order, or `None` when one of those chunks would no longer fit.
    fn histogram_bounds(&self, fields: &[FieldInput<'_>], i: usize) -> Option<Vec<ChunkBound>> {
        self.fields
            .iter()
            .zip(fields)
            .filter_map(|(pending, input)| match (pending, input) {
                (PendingField::Histogram { bound, .. }, FieldInput::Histogram(_, array)) => {
                    Some(bound.with_row(array, i))
                }
                _ => None,
            })
            .collect()
    }

    async fn flush_block(&mut self) -> Result<()> {
        let Some((id, _, _)) = self.last.filter(|_| self.rows.len() > 0) else {
            return Ok(());
        };
        let key_len = self.series_key.as_ref().map_or(0, |key| key.bytes().len());
        let mut block = encode_block(
            id,
            &self.rows,
            &self.fields,
            key_len,
            &self.manifest,
            self.ordinal,
            &mut self.compressor,
            &mut self.scratch,
        )?;
        self.fields.iter_mut().for_each(PendingField::clear);
        let key_len = key_len as u64;
        self.ordinal = self
            .ordinal
            .checked_add(1)
            .ok_or_else(|| invalid("sample ordinal overflow"))?;
        let size = metadata::descriptor_bytes(block.columns.len());
        // The descriptor carries a fixed-size key reference, not the key, so this bound is a
        // function of the field count only: a key longer than a whole metadata page is no
        // longer a build failure, and only a narrower configured page can reject a descriptor.
        require(
            size + 12 <= self.options.page_bytes,
            "sample descriptor exceeds leaf limit",
        )?;
        let budget = self.options.metadata_bytes as u64;
        let new_series = block.ordinal == 0;
        let pending = self.descriptor_bytes as u64 + self.keys.len() as u64;
        // Prefer a series boundary after three quarters of the budget; a long series
        // may continue into the next group when the hard budget or leaf fanout is reached.
        let projected = pending + size as u64 + if new_series { key_len } else { 0 };
        if !self.leaves.is_empty()
            && ((new_series && pending >= budget - budget / 4)
                || projected > budget
                || (self.leaf_bytes + size > self.options.page_bytes
                    && self.leaves.len() == self.options.root_capacity))
        {
            self.finish_group().await?;
            if self.groups.len() == metadata::MAX_GROUPS {
                self.finish_part().await?;
            }
        }
        if !self.outputs.is_open() {
            let id = u32::try_from(self.outputs.part_count())
                .map_err(|_| invalid("too many sample parts"))?;
            self.outputs
                .open(narthex_part_path(&self.prefix, id as usize, "samples"))
                .await?;
            self.output_buffer
                .write(&mut self.outputs, metadata::HEADER)
                .await?;
            self.position = metadata::HEADER_SIZE;
        }
        self.scratch.time.clear();
        let reused = self.times.reused.0;
        let time = self.times.place(
            &self.rows.timestamps,
            &mut self.compressor,
            &mut self.scratch.time,
            &mut self.scratch.compressed,
        )?;
        self.rows.clear();
        let shared = usize::from(time.offset >= SharedTimes::PENDING);
        block.columns[0].payload = time;
        for column in &mut block.columns[shared..] {
            column.payload.offset = self.position;
            self.position = column.payload.end()?;
        }
        let reused = usize::from(self.times.reused.0 > reused);
        for column in &block.columns[reused..] {
            let (chunks, bytes) = self.chunks.entry(column.payload.encoding).or_default();
            *chunks += 1;
            *bytes += u64::from(column.payload.stored);
        }
        for bytes in [&self.scratch.time, &self.scratch.encoded] {
            self.output_buffer.write(&mut self.outputs, bytes).await?;
        }
        if !self.manifest.schema.layout.by_id() {
            if !new_series && let Some(previous) = self.leaves.last().and_then(|leaf| leaf.last()) {
                block.key = previous.key;
            } else {
                let key = self
                    .series_key
                    .as_ref()
                    .ok_or_else(|| invalid("sample block has no series key"))?
                    .bytes();
                block.key.offset = self.keys.len() as u64;
                self.keys.extend_from_slice(key);
            }
        }
        if self.leaves.is_empty() || self.leaf_bytes + size > self.options.page_bytes {
            self.leaves.push(Vec::new());
            self.leaf_bytes = 12;
        }
        self.leaf_bytes += size;
        self.descriptor_bytes += size;
        self.group_rows = self
            .group_rows
            .checked_add(u64::from(block.rows))
            .ok_or_else(|| invalid("sample row count overflow"))?;
        self.group_blocks += 1;
        self.leaves
            .last_mut()
            .ok_or_else(|| invalid("missing sample leaf"))?
            .push(block);
        let pending = (self.keys.len() + self.times.encoded.len()) as u64;
        if self.position.saturating_add(pending) >= self.options.part_bytes {
            self.finish_part().await?;
        }
        Ok(())
    }
    async fn write_page(&mut self, page: Page) -> Result<PageReference> {
        let bounds = page.bounds()?;
        page.encode_into(
            &mut self.descriptor.raw,
            self.manifest.schema.layout.by_id(),
        );
        let (payload, bytes) = metadata::pack_page_into(
            &mut self.compressor,
            &self.descriptor.raw,
            &mut self.descriptor.compressed,
            self.position,
        )?;
        self.position = payload.end()?;
        self.output_buffer.write(&mut self.outputs, bytes).await?;
        Ok(PageReference { bounds, payload })
    }
    async fn finish_group(&mut self) -> Result<()> {
        if self.leaves.is_empty() {
            return Ok(());
        }
        let shared_bytes = self.times.encoded.len() as u32;
        if shared_bytes > 0 {
            for block in self.leaves.iter_mut().flatten() {
                let offset = &mut block.columns[0].payload.offset;
                if *offset >= SharedTimes::PENDING {
                    *offset = *offset - SharedTimes::PENDING + self.position;
                }
            }
            self.output_buffer
                .write(&mut self.outputs, &self.times.encoded)
                .await?;
            self.position += self.times.encoded.len() as u64;
            self.times.clear();
        }
        let payload_end = self.position;
        let logical_key_end = payload_end
            .checked_add(self.keys.len() as u64)
            .ok_or_else(|| invalid("sample key offset overflow"))?;
        let frames = if self.manifest.schema.layout.by_id() {
            Vec::new()
        } else {
            super::key_pages::encode(&self.keys, &mut self.compressor)?
        };
        if let Destination::Memory { blocks, parts, .. } = &mut self.outputs {
            blocks.extend(
                self.leaves
                    .iter()
                    .flatten()
                    .cloned()
                    .map(|block| (parts.len(), block)),
            );
        }
        self.keys.clear();
        let key_end = payload_end
            .checked_add(frames.len() as u64)
            .ok_or_else(|| invalid("sample key area overflow"))?;
        self.output_buffer.write(&mut self.outputs, &frames).await?;
        self.position = key_end;
        let mut children = Vec::with_capacity(self.leaves.len());
        for mut leaf in std::mem::take(&mut self.leaves) {
            for block in &mut leaf {
                // All relative offsets lie within the key buffer whose end was checked above.
                block.key.offset += payload_end;
            }
            children.push(self.write_page(Page::Leaf(leaf)).await?);
        }
        let depth = if children.len() == 1 { 1 } else { 2 };
        let root = if depth == 1 {
            children.remove(0)
        } else {
            self.write_page(Page::Internal(children)).await?
        };
        let start = match self.groups.last() {
            Some(group) => group.root.payload.end()?,
            None => metadata::HEADER_SIZE,
        };
        self.groups.push(metadata::Group {
            start,
            rows: self.group_rows,
            blocks: self.group_blocks,
            root,
            depth,
            payload_end,
            key_end,
            logical_key_end,
            shared_bytes,
        });
        self.group_rows = 0;
        self.group_blocks = 0;
        self.descriptor_bytes = 0;
        self.leaf_bytes = 12;
        Ok(())
    }
    async fn finish_part(&mut self) -> Result<()> {
        self.finish_group().await?;
        let groups = std::mem::take(&mut self.groups);
        if groups.is_empty() {
            return Ok(());
        }
        let part_id = u32::try_from(self.outputs.part_count())
            .map_err(|_| invalid("too many sample parts"))?;
        let descriptor = PartDescriptor {
            file_id: self.manifest.file_id,
            schema: &self.manifest.schema,
            part: Part::from_groups(part_id, &groups)?,
            use_file_sequence: self.options.use_file_sequence,
        };
        let descriptor = serde_json::to_vec(&descriptor).context(SerdeJsonSnafu)?;
        require(
            descriptor.len() <= MANIFEST_LIMIT,
            "sample part descriptor exceeds limit",
        )?;
        let bytes = metadata::encode_part_tail(&groups, &descriptor);
        let tail_size = bytes.len() as u64;
        let file_size = self
            .position
            .checked_add(tail_size)
            .ok_or_else(|| invalid("sample part length overflow"))?;
        self.output_buffer.write(&mut self.outputs, &bytes).await?;
        self.output_buffer.flush(&mut self.outputs).await?;
        self.outputs.close(part_id, file_size, tail_size).await?;
        self.position = 0;
        Ok(())
    }
    async fn finish_parts(&mut self) -> Result<()> {
        require(!self.failed, "sample writer failed previously")?;
        self.flush_block().await?;
        self.finish_part().await?;
        for (&encoding, &(chunks, bytes)) in &self.chunks {
            let labels = encoding_labels(encoding);
            NARTHEX_SAMPLE_CHUNKS
                .with_label_values(&labels)
                .inc_by(chunks);
            NARTHEX_SAMPLE_CHUNK_BYTES
                .with_label_values(&labels)
                .inc_by(bytes);
        }
        NARTHEX_REUSED_TIMESTAMPS.inc_by(self.times.reused.0);
        NARTHEX_REUSED_TIMESTAMP_BYTES.inc_by(self.times.reused.1);
        Ok(())
    }

    async fn complete(&mut self) -> Result<(u64, NarthexSamplesMeta)> {
        self.finish_parts().await?;
        let Destination::Store { outputs, parts } = &mut self.outputs else {
            return Err(invalid("expected samples object store writer"));
        };
        let mut file_size = 0u64;
        for part in parts.iter() {
            file_size = file_size
                .checked_add(part.file_size)
                .ok_or_else(|| invalid("sample artifact size overflow"))?;
        }
        outputs.commit().await;
        #[cfg(feature = "enterprise")]
        if let Some(remote) = outputs.remote.take() {
            remote.commit(parts.iter().map(|part| part.file_size));
        }
        Ok((
            file_size,
            NarthexSamplesMeta {
                parts: std::mem::take(parts),
            },
        ))
    }
}

#[cfg(test)]
impl SamplesWriter {
    /// The current part's accounting, for the rollover tests: `(position, counted key bytes,
    /// blocks in the current group, finished parts)`.
    ///
    /// A key copy that is not counted defers the part boundary silently, and the parts it makes
    /// are still readable, so only the accounting itself shows the difference.
    pub(super) fn part_accounting(&self) -> (u64, u64, u64, usize) {
        (
            self.position,
            self.keys.len() as u64,
            self.group_blocks,
            self.outputs.part_count(),
        )
    }
}
#[async_trait]
impl FormatWriter for SamplesWriter {
    type Output = (u64, NarthexSamplesMeta);

    #[cfg(test)]
    async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.write_with_index(batch, None).await.map(|_| ())
    }
    async fn finish(mut self: Box<Self>) -> Result<Self::Output> {
        let result = self.complete().await;
        if result.is_err()
            && let Err(error) = self.outputs.cleanup().await
        {
            common_telemetry::warn!(error; "Cleaning failed samples build");
        }
        result
    }
    async fn abort(mut self: Box<Self>) -> Result<()> {
        self.outputs.cleanup().await
    }
}
const MIN_DENSE_FLOAT_ROWS: usize = 32;

/// Appends a null-free Float64 column. Values that are no short decimals keep their raw byte
/// planes.
fn pack_dense_float(
    values: &[f64],
    compressor: &mut zstd::bulk::Compressor<'_>,
    scratch: &mut BlockScratch,
) -> Result<PayloadReference> {
    let start = scratch.encoded.len();
    let mut pack = |encoded: &mut Vec<u8>, encoding| {
        metadata::pack_chunk_tail(
            compressor,
            encoded,
            &mut scratch.compressed,
            start,
            encoding,
        )
    };
    let Some(packed) = scratch.decimals.prepare(values) else {
        codec::append_shuffled_float(values, &mut scratch.encoded);
        return pack(&mut scratch.encoded, SHUFFLED_FLOAT64_ENCODING);
    };
    if packed != codec::LINEAR_DECIMAL_SIZE {
        scratch.decimals.append_planes(&mut scratch.encoded);
        let payload = pack(&mut scratch.encoded, DECIMAL_PLANES_ENCODING)?;
        // Packed deltas decode faster, so the planes have to save a fifth.
        if payload.stored as usize * 5 <= packed * 4 {
            return Ok(payload);
        }
        scratch.encoded.truncate(start);
    }
    scratch.decimals.append(&mut scratch.encoded);
    pack(&mut scratch.encoded, DECIMAL_FLOAT64_ENCODING)
}

/// Metric labels for the column and the encoding of a chunk.
fn encoding_labels(encoding: u16) -> [&'static str; 2] {
    match encoding {
        1 => ["timestamp", "constant_step"],
        2 => ["timestamp", "delta_of_delta"],
        GRID_TIME_ENCODING => ["timestamp", "grid"],
        3 => ["sequence", "constant"],
        4 => ["sequence", "delta"],
        6 => ["operation", "constant"],
        7 => ["operation", "raw"],
        FLOAT64_ENCODING => ["float64", "nullable_xor"],
        SHUFFLED_FLOAT64_ENCODING => ["float64", "byte_planes"],
        DECIMAL_FLOAT64_ENCODING => ["float64", "packed_decimal"],
        DECIMAL_PLANES_ENCODING => ["float64", "decimal_planes"],
        histogram::ENCODING => ["histogram", "arrow"],
        _ => ["unknown", "unknown"],
    }
}

#[allow(clippy::too_many_arguments)]
fn encode_block(
    id: MetricSeriesId,
    rows: &PendingRows,
    fields: &[PendingField],
    key_len: usize,
    manifest: &Manifest,
    ordinal: u64,
    compressor: &mut zstd::bulk::Compressor<'_>,
    scratch: &mut BlockScratch,
) -> Result<Block> {
    let (Some(&min), Some(&max)) = (rows.timestamps.first(), rows.timestamps.last()) else {
        return Err(invalid("empty sample block"));
    };
    let mut block = Block {
        id,
        key: KeyRef {
            offset: 0,
            length: u32::try_from(key_len)
                .map_err(|_| invalid("sample series key exceeds 4 GiB"))?,
        },
        min,
        max,
        ordinal,
        rows: rows.len() as u32,
        columns: Vec::new(),
    };
    let mut push = |role, id, payload, nulls| {
        block.columns.push(Column {
            role,
            id,
            payload,
            nulls,
        });
    };
    let out = &mut scratch.encoded;
    out.clear();
    let start = out.len();
    let compressed = &mut scratch.compressed;
    // The timestamps are encoded once the group of the block is known.
    let unplaced = PayloadReference {
        offset: 0,
        stored: 0,
        decoded: 0,
        encoding: 0,
        compression: 0,
    };
    push(1, manifest.schema.timestamp.column_id, unplaced, 0);
    let encoding = codec::append_sequence(&rows.sequences, out);
    let payload = metadata::pack_chunk_tail(compressor, out, compressed, start, encoding)?;
    push(2, 0, payload, 0);
    let start = out.len();
    let encoding = codec::append_operations(&rows.operations, out);
    let payload = metadata::pack_chunk_tail(compressor, out, compressed, start, encoding)?;
    push(3, 0, payload, 0);
    for (field, pending) in manifest.schema.fields.iter().zip(fields) {
        match pending {
            PendingField::Float { values, nulls } => {
                require(
                    values.len() == rows.len(),
                    "sample field row count mismatch",
                )?;
                if nulls.len() != rows.len() {
                    let start = scratch.encoded.len();
                    let payload = if nulls.is_empty() && rows.len() >= MIN_DENSE_FLOAT_ROWS {
                        pack_dense_float(values, compressor, scratch)?
                    } else {
                        scratch.nullable.clear();
                        scratch
                            .nullable
                            .extend(values.iter().map(|value| Some(value.to_bits())));
                        for &row in nulls {
                            scratch.nullable[row] = None;
                        }
                        codec::append_float(&scratch.nullable, &mut scratch.encoded);
                        metadata::pack_chunk_tail(
                            compressor,
                            &mut scratch.encoded,
                            &mut scratch.compressed,
                            start,
                            FLOAT64_ENCODING,
                        )?
                    };
                    push(4, field.column_id, payload, nulls.len() as u32);
                }
            }
            PendingField::Histogram { runs, .. } => {
                let slices = runs
                    .iter()
                    .map(|(array, start, len)| array.slice(*start, *len))
                    .collect::<Vec<_>>();
                let array = concat(&slices.iter().map(|a| a.as_ref()).collect::<Vec<_>>())
                    .context(ComputeArrowSnafu)?;
                let array = array
                    .as_struct_opt()
                    .ok_or_else(|| invalid("invalid native histogram sample array"))?;
                require(array.len() == rows.len(), "sample field row count mismatch")?;
                // An all-null field has no chunk, as for Float64 fields.
                if array.null_count() != rows.len() {
                    let start = scratch.encoded.len();
                    histogram::encode(array, &mut scratch.encoded)?;
                    let payload = metadata::pack_chunk_tail(
                        compressor,
                        &mut scratch.encoded,
                        &mut scratch.compressed,
                        start,
                        histogram::ENCODING,
                    )?;
                    push(4, field.column_id, payload, array.null_count() as u32);
                }
            }
        }
    }
    Ok(block)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dense_floats_take_the_expected_form() {
        let noisy = |i: u64| {
            let mixed = i.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            ((mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9) >> 44) as f64
        };
        let cases: [(&str, Vec<f64>, u16); 8] = [
            (
                "no short decimal",
                (0..2048).map(|i| noisy(i) / 3.0).collect(),
                SHUFFLED_FLOAT64_ENCODING,
            ),
            (
                "counter",
                (0..2048).map(|i| (i * 50 + i * i % 97) as f64).collect(),
                DECIMAL_PLANES_ENCODING,
            ),
            (
                "rare jumps",
                (0..2048)
                    .map(|i| (i / 100 % 2 * (64 << 20)) as f64)
                    .collect(),
                DECIMAL_PLANES_ENCODING,
            ),
            (
                "single spike",
                (0..2048).map(|i| f64::from(i == 1000)).collect(),
                DECIMAL_PLANES_ENCODING,
            ),
            (
                "random steps",
                (0..2048)
                    .scan(1e9, |value, i| {
                        *value += (noisy(i) / 256.0).floor();
                        Some(*value)
                    })
                    .collect(),
                DECIMAL_FLOAT64_ENCODING,
            ),
            (
                "random cycle",
                (0..2048).map(|i| noisy(i % 8)).collect(),
                DECIMAL_PLANES_ENCODING,
            ),
            (
                "alternating",
                (0..2048).map(|i| (i % 2 * 512) as f64).collect(),
                DECIMAL_PLANES_ENCODING,
            ),
            ("constant", vec![0.25; 2048], DECIMAL_FLOAT64_ENCODING),
        ];
        let mut compressor = zstd::bulk::Compressor::new(1).unwrap();
        // Blocks share the scratch, as they do in a file.
        let mut scratch = BlockScratch::default();
        for (name, values, encoding) in cases {
            scratch.encoded.clear();
            // The column follows others in the block buffer.
            scratch.encoded.extend([42; 13]);
            let payload = pack_dense_float(&values, &mut compressor, &mut scratch).unwrap();
            assert_eq!(encoding, payload.encoding, "{name}");
            assert_eq!(13, payload.offset);
            assert_eq!([42; 13], scratch.encoded[..13]);
            assert_eq!(13 + payload.stored as usize, scratch.encoded.len());

            let bytes = payload.unpack(&scratch.encoded[13..]).unwrap();
            let rows = values.len();
            let decoded = match payload.encoding {
                SHUFFLED_FLOAT64_ENCODING => codec::decode_shuffled_float(&bytes, rows, 0..rows),
                DECIMAL_FLOAT64_ENCODING => codec::decode_decimal_float(&bytes, rows, 0..rows),
                DECIMAL_PLANES_ENCODING => codec::decode_decimal_planes(&bytes, rows, 0..rows),
                other => panic!("{name}: unexpected encoding {other}"),
            }
            .unwrap();
            let bits = |values: &[f64]| values.iter().map(|v| v.to_bits()).collect::<Vec<_>>();
            assert_eq!(bits(&values), bits(&decoded), "{name}");
        }
    }

    fn outputs() -> (Destination, ObjectStore) {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        (
            Destination::Store {
                outputs: Outputs::new(store.clone()),
                parts: Default::default(),
            },
            store,
        )
    }

    #[tokio::test]
    async fn buffered_output_boundaries_and_parts() {
        let capacity = DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize;
        let (mut outputs, store) = outputs();
        let mut buffer = SampleBuffer::default();
        for size in [0, capacity - 1, capacity, capacity + 1, capacity * 2 + 13] {
            let path = format!("part-{size}");
            outputs.open(path.clone()).await.unwrap();
            let bytes: Vec<_> = (0..size).map(|i| (i % 251) as u8).collect();
            // Exercise both tiny fragments and an input larger than the staging buffer.
            let split = size.min(1000);
            for chunk in bytes[..split].chunks(7) {
                buffer.write(&mut outputs, chunk).await.unwrap();
            }
            buffer.write(&mut outputs, &bytes[split..]).await.unwrap();
            assert_eq!(buffer.bytes.len(), size % capacity);
            buffer.flush(&mut outputs).await.unwrap();
            outputs.close(0, 0, 0).await.unwrap();
            assert!(buffer.bytes.is_empty());
            assert_eq!(store.read(&path).await.unwrap().to_vec(), bytes);
        }
        outputs.cleanup().await.unwrap();
    }

    #[tokio::test]
    async fn abort_discards_pending_bytes() {
        let (mut outputs, store) = outputs();
        let mut buffer = SampleBuffer::default();
        outputs.open("part".into()).await.unwrap();
        buffer.write(&mut outputs, b"pending").await.unwrap();
        outputs.cleanup().await.unwrap();
        drop(buffer);
        assert!(!store.exists("part").await.unwrap());
    }

    /// Synthetic small-write benchmark; run explicitly with --ignored --nocapture.
    #[tokio::test]
    #[ignore]
    async fn benchmark_small_sample_writes() {
        common_telemetry::init_default_ut_logging();
        let capacity = DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize;
        let fragment = vec![42; 100];
        let count = capacity / fragment.len() + 1;
        for buffered in [false, true] {
            let (mut outputs, store) = outputs();
            outputs.open("bench".into()).await.unwrap();
            let mut buffer = SampleBuffer::default();
            let started = std::time::Instant::now();
            for _ in 0..count {
                if buffered {
                    buffer.write(&mut outputs, &fragment).await.unwrap();
                } else {
                    outputs.write(fragment.clone()).await.unwrap();
                }
            }
            buffer.flush(&mut outputs).await.unwrap();
            outputs.close(0, 0, 0).await.unwrap();
            common_telemetry::info!(
                "buffered={buffered}, elapsed={:?}, submitted_fragments={}",
                started.elapsed(),
                if buffered { 2 } else { count }
            );
            assert_eq!(
                store.read("bench").await.unwrap().len(),
                count * fragment.len()
            );
            outputs.cleanup().await.unwrap();
        }
    }
}
