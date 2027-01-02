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

//! Lazy, selective sample reads with independent traversal and pinned lifetimes.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use common_cache::paged::PageFetchStats;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datatypes::arrow::array::{
    Array, ArrayRef, BinaryArray, DictionaryArray, Float64Array, Int64Array,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt32Array, UInt64Array, new_null_array,
};
use datatypes::arrow::buffer::{Buffer, ScalarBuffer};
use datatypes::arrow::compute::{cast, take};
use datatypes::arrow::datatypes::{DataType, SchemaRef, UInt32Type};
use datatypes::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use snafu::ResultExt;
use store_api::storage::{RegionId, SequenceNumber, consts};
use tokio::sync::OnceCell;

use crate::cache::columnar::{
    self as metadata_cache, MetadataIdentity, NarthexCache, NarthexPartKey, ObjectReader, PartArea,
    SliceKind, SliceSpans,
};
use crate::error::{ComputeArrowSnafu, NewRecordBatchSnafu, OpenDalSnafu, Result};
use crate::read::scan_util::SamplesReadMetrics;
use crate::series_index::format::{
    FloatPutBlock, MergeSamples, PutSequence, SampleTimeView, SampleTimestamps, SamplesBatch,
    SamplesFormatReader, SamplesReadRequest,
};
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples::bulk::NarthexBulkPart;
use crate::series_index::samples::cached_page::Leaf;
use crate::series_index::samples::ipc_pages;
use crate::series_index::samples::metadata::{
    self, Areas, Block, BlockOrder, Bounds, Column, Page, PageReference, PayloadReference,
};
use crate::series_index::samples::{
    CachedPage, DECIMAL_FLOAT64_ENCODING, DECIMAL_PLANES_ENCODING, FLOAT64_ENCODING,
    GRID_TIME_ENCODING, Manifest, MetricSeriesId, PartDescriptor, SHUFFLED_FLOAT64_ENCODING,
    SamplesSchema, TimestampUnit, ValueColumn, codec, histogram, invalid, is_dense_float, require,
    unsupported,
};
use crate::sst::byte_range;
use crate::sst::file::{FileFormat, FileHandle, NarthexSamplePartMeta, NarthexSamplesMeta};
use crate::sst::location;

pub(crate) struct SamplesDescriptor {
    use_file_sequence: bool,
    inventory: NarthexSamplesMeta,
    tail_groups: Arc<Vec<metadata::PartTailIndex>>,
    manifest: Arc<Manifest>,
    schema: SchemaRef,
}

fn samples_meta(handle: &FileHandle) -> Result<&NarthexSamplesMeta> {
    let FileFormat::NarthexSamples(meta) = &handle.meta_ref().format else {
        return Err(invalid("expected Narthex samples file"));
    };
    Ok(meta)
}

fn decode_float_column(
    bytes: &[u8],
    encoding: u16,
    rows: usize,
    nulls: u32,
    selected: Range<usize>,
) -> Result<(ArrayRef, usize)> {
    if nulls == 0 {
        let (values, decoded_rows) = decode_nonnull_float_column(bytes, encoding, rows, selected)?;
        return Ok((Arc::new(Float64Array::new(values, None)), decoded_rows));
    }
    require(
        !is_dense_float(encoding),
        "null-free samples float chunk has nulls",
    )?;
    if encoding != FLOAT64_ENCODING {
        return Err(unsupported("samples Float64 encoding"));
    }
    let values = codec::decode_float(bytes, rows, nulls)?;
    Ok((
        Arc::new(Float64Array::from_iter(
            selected.map(|i| values[i].map(f64::from_bits)),
        )),
        rows,
    ))
}

fn decode_nonnull_float_column(
    bytes: &[u8],
    encoding: u16,
    rows: usize,
    selected: Range<usize>,
) -> Result<(ScalarBuffer<f64>, usize)> {
    match encoding {
        SHUFFLED_FLOAT64_ENCODING => {
            let values = codec::decode_shuffled_float(bytes, rows, selected)?;
            let decoded_rows = values.len();
            Ok((values.into(), decoded_rows))
        }
        DECIMAL_FLOAT64_ENCODING => {
            let (values, decoded_rows) = codec::decode_decimal_float(bytes, rows, selected)?;
            Ok((values.into(), decoded_rows))
        }
        DECIMAL_PLANES_ENCODING => {
            let end = selected.end;
            let values = codec::decode_decimal_planes(bytes, rows, selected)?;
            let decoded_rows = rows.min(end.div_ceil(codec::DECIMAL_RUN) * codec::DECIMAL_RUN);
            Ok((values.into(), decoded_rows))
        }
        FLOAT64_ENCODING => Ok((
            ScalarBuffer::from(codec::decode_nonnull_float(bytes, rows)?)
                .slice(selected.start, selected.len()),
            rows,
        )),
        _ => Err(unsupported("samples Float64 encoding")),
    }
}

/// Decodes the blocks of a [NarthexBulkPart], one batch per block.
pub(crate) struct NarthexBlocks {
    part: NarthexBulkPart,
    schema: SchemaRef,
    pub(crate) selection: crate::series_index::format::SampleSelection,
    next: usize,
    raw_key: Vec<u8>,
    labels: Option<crate::series_index::columnar::reader::MergeBlock>,
}

impl NarthexBlocks {
    /// Advances to the next block whose primary key and row count `keep` accepts, without
    /// decoding the blocks it passes over. Returns false when no block is left.
    pub(crate) fn seek(
        &mut self,
        keep: &mut dyn FnMut(&[u8], usize) -> Result<bool>,
    ) -> Result<bool> {
        while let Some((_, block)) = self.part.0.blocks.get(self.next) {
            if !self.selection.includes(block.id) {
                self.next += 1;
                continue;
            }
            self.raw_key = self.part.series().raw_key(block.id, &mut self.labels)?;
            match keep(&self.raw_key, block.rows as usize) {
                Ok(true) => return Ok(true),
                Ok(false) => self.next += 1,
                Err(e) => {
                    self.next += 1;
                    return Err(e);
                }
            }
        }
        Ok(false)
    }

    /// Decodes the block [Self::seek] stopped at and moves past it.
    pub(crate) fn decode(&mut self) -> Result<RecordBatch> {
        let (i, block) = &self.part.0.blocks[self.next];
        self.next += 1;
        decode_block(&self.part, &self.schema, *i, block, &self.raw_key)
    }
}

impl NarthexBulkPart {
    pub(crate) fn blocks(&self, schema: SchemaRef) -> NarthexBlocks {
        NarthexBlocks {
            part: self.clone(),
            schema,
            selection: Default::default(),
            next: 0,
            raw_key: Vec::new(),
            labels: None,
        }
    }

    /// Decodes the in-memory sample blocks one batch at a time.
    #[cfg(test)]
    pub(crate) fn read(&self, schema: SchemaRef) -> impl Iterator<Item = Result<RecordBatch>> {
        let mut blocks = self.blocks(schema);
        std::iter::from_fn(move || match blocks.seek(&mut |_, _| Ok(true)) {
            Ok(true) => Some(blocks.decode()),
            Ok(false) => None,
            Err(e) => Some(Err(e)),
        })
    }

    /// Decode only the selected blocks. The schema excludes the raw primary key.
    pub(crate) fn selected(
        &self,
        schema: SchemaRef,
        request: SamplesReadRequest,
    ) -> impl Iterator<Item = Result<SamplesBatch>> + use<> {
        let part = self.clone();
        (0..part.0.blocks.len()).filter_map(move |idx| {
            let (i, block) = &part.0.blocks[idx];
            if !request.includes(block.id) {
                return None;
            }
            Some(
                decode_block(&part, &schema, *i, block, &[]).map(|batch| SamplesBatch::Metric {
                    batch,
                    id: block.id,
                }),
            )
        })
    }
}

#[cfg(all(test, feature = "enterprise"))]
std::thread_local! {
    /// Leader-tail tests poll the in-memory decoder on the current thread.
    pub(crate) static DECODED_MEMTABLE_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn decode_block(
    part: &NarthexBulkPart,
    schema: &SchemaRef,
    i: usize,
    block: &Block,
    key: &[u8],
) -> Result<RecordBatch> {
    let rows = block.rows as usize;
    #[cfg(all(test, feature = "enterprise"))]
    DECODED_MEMTABLE_ROWS.set(DECODED_MEMTABLE_ROWS.get() + rows);
    let columns = schema
        .fields()
        .iter()
        .map(|field| -> Result<ArrayRef> {
            let ty = field.data_type();
            let name = field.name().as_str();
            if name == consts::PRIMARY_KEY_COLUMN_NAME {
                let keys = DictionaryArray::<UInt32Type>::new(
                    UInt32Array::from(vec![0; rows]),
                    Arc::new(BinaryArray::from_iter_values([key])),
                );
                if Array::data_type(&keys) == ty {
                    return Ok(Arc::new(keys));
                }
                return cast(&keys, ty).context(ComputeArrowSnafu);
            }
            let (role, id) = match name {
                consts::SEQUENCE_COLUMN_NAME => (2, 0),
                consts::OP_TYPE_COLUMN_NAME => (3, 0),
                _ if matches!(ty, DataType::Timestamp(_, _)) => (1, 0),
                _ => (
                    4,
                    part.0
                        .fields
                        .iter()
                        .find(|f| f.name == name)
                        .ok_or_else(|| invalid("unknown bulk samples field"))?
                        .column_id,
                ),
            };
            let Some(col) = block
                .columns
                .iter()
                .find(|c| c.role == role && (role != 4 || c.id == id))
            else {
                return Ok(new_null_array(ty, rows));
            };
            let payload = col.payload;
            let bytes = payload
                .unpack(&part.0.parts[i].bytes[payload.offset as usize..payload.end()? as usize])?;
            match role {
                1 => {
                    let times = codec::decode_numbers(&bytes, payload.encoding, rows)?
                        .into_iter()
                        .map(|v| v as i64)
                        .collect::<Vec<_>>();
                    cast(&Int64Array::from(times), ty).context(ComputeArrowSnafu)
                }
                2 => Ok(Arc::new(UInt64Array::from(codec::decode_numbers(
                    &bytes,
                    payload.encoding,
                    rows,
                )?))),
                3 => Ok(Arc::new(codec::decode_operations(
                    &bytes,
                    payload.encoding,
                    rows,
                )?)),
                _ if *ty == DataType::Float64 => {
                    decode_float_column(&bytes, payload.encoding, rows, col.nulls, 0..rows)
                        .map(|(array, _)| array)
                }
                _ => Ok(Arc::new(histogram::decode(&bytes, ty, rows, col.nulls)?)),
            }
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(schema.clone(), columns).context(NewRecordBatchSnafu)
}

type PartReaders = Arc<Vec<OnceCell<ObjectReader>>>;

pub(crate) struct SamplesReader {
    use_file_sequence: bool,
    tail_groups: Arc<Vec<metadata::PartTailIndex>>,
    store: ObjectStore,
    manifest: Arc<Manifest>,
    schema: SchemaRef,
    cache: Option<NarthexCache>,
    handle: FileHandle,
    parts: PartReaders,
    prefix: Arc<str>,
}
impl SamplesReader {
    /// A foreign file belongs to a different sequence domain, unless the target took it over
    /// from its split source. The sequence of any other file is normally only an upper bound;
    /// substitute it only when the producer opted in.
    /// A copied file has no sequence of its own and keeps the one it was read at.
    pub(crate) fn sequence_override(&self, target: RegionId) -> Option<SequenceNumber> {
        let file = self.handle.meta_ref();
        let admitted = !file.uses_local_sequence(target)
            || (!file.preserve_row_sequence && self.use_file_sequence);
        file.sequence
            .filter(|_| admitted)
            .or(file.copied_row_sequence)
            .map(|seq| seq.get())
    }

    pub(crate) async fn open_cached(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
        cache: Option<NarthexCache>,
    ) -> Result<Self> {
        Self::open_for_scan(store, handle, region_dir, cache, None).await
    }

    pub(crate) async fn open_for_scan(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
        cache: Option<NarthexCache>,
        reporter: Option<crate::read::scan_util::PartitionMetrics>,
    ) -> Result<Self> {
        let file = handle.meta_ref();
        require(file.valid_inventory(), "invalid sample tail inventory")?;
        let samples = samples_meta(&handle)?;
        let identity = MetadataIdentity::SamplesTails(handle.file_id());
        let prefix: Arc<str> = location::narthex_samples_dir(region_dir, file.file_id).into();
        // Object readers stay scan-local. The shared cache keeps only metadata.
        let opened_parts = Arc::new(OnceLock::new());
        let loader_parts = opened_parts.clone();
        let loader_store = store.clone();
        let loader_handle = handle.clone();
        let loader_cache = cache.clone();
        let loader_prefix = prefix.clone();
        let descriptor = metadata_cache::load(
            cache.as_ref(),
            identity,
            |descriptor: &SamplesDescriptor| {
                let SamplesDescriptor {
                    manifest, schema, ..
                } = descriptor;
                let inventory = &descriptor.inventory.parts;
                let inventory_heap_size = if inventory.spilled() {
                    inventory.capacity() * std::mem::size_of::<NarthexSamplePartMeta>()
                } else {
                    0
                };
                manifest.retained_size()
                    + std::mem::size_of::<NarthexSamplesMeta>()
                    + inventory_heap_size
                    + descriptor
                        .tail_groups
                        .iter()
                        .map(metadata::PartTailIndex::retained_size)
                        .sum::<usize>()
                    + 8 * std::mem::size_of::<usize>()
                    + std::mem::size_of::<datatypes::arrow::datatypes::Schema>()
                    + schema
                        .fields()
                        .iter()
                        .map(|field| field.size() + std::mem::size_of::<usize>())
                        .sum::<usize>()
            },
            move || async move {
                let (descriptor, readers) = Self::open_tail_descriptor(
                    loader_store,
                    loader_handle,
                    &loader_prefix,
                    loader_cache.as_ref(),
                    reporter.as_ref(),
                )
                .await?;
                let _ = loader_parts.set(readers);
                Ok(descriptor)
            },
        )
        .await?;
        let parts = if let Some(readers) = opened_parts.get() {
            readers.clone()
        } else {
            // A cache hit must agree with the part inventory on the current handle.
            require(
                descriptor.inventory == *samples,
                "sample tail part inventory mismatch",
            )?;
            Arc::new((0..samples.parts.len()).map(|_| OnceCell::new()).collect())
        };
        Ok(Self {
            store,
            handle,
            parts,
            prefix,
            use_file_sequence: descriptor.use_file_sequence,
            tail_groups: descriptor.tail_groups.clone(),
            manifest: descriptor.manifest.clone(),
            schema: descriptor.schema.clone(),
            cache,
        })
    }

    #[cfg(test)]
    pub(crate) async fn open(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
    ) -> Result<Self> {
        Self::open_cached(store, handle, region_dir, None).await
    }

    async fn open_tail_descriptor(
        store: ObjectStore,
        handle: FileHandle,
        prefix: &str,
        cache: Option<&NarthexCache>,
        reporter: Option<&crate::read::scan_util::PartitionMetrics>,
    ) -> Result<(SamplesDescriptor, PartReaders)> {
        let file = handle.meta_ref();
        let samples = samples_meta(&handle)?;
        let mut manifest: Option<Manifest> = None;
        let mut use_file_sequence = true;
        let mut directories = Vec::with_capacity(samples.parts.len());
        let mut readers = Vec::with_capacity(samples.parts.len());
        let mut reporter = SamplesReadMetrics::for_scan(reporter);
        let io = reporter.source_io();
        let metrics = &mut reporter.data;
        for (index, part) in samples.parts.iter().enumerate() {
            let tail_size = part.tail_size;
            let part_id = u32::try_from(index).map_err(|_| invalid("too many sample parts"))?;
            let start = part
                .file_size
                .checked_sub(tail_size)
                .filter(|&start| start >= metadata::HEADER_SIZE)
                .ok_or_else(|| invalid("sample metadata tail outside part"))?;
            require(
                tail_size
                    <= (super::MANIFEST_LIMIT
                        + metadata::MAX_GROUPS * metadata::GROUP_BYTES
                        + metadata::TAIL_TRAILER_SIZE) as u64,
                "sample metadata tail exceeds limit",
            )?;
            let path = location::narthex_part_path(prefix, index, "samples");
            let started = Instant::now();
            let reader = ObjectReader::open(
                cache,
                Some(&handle),
                crate::cache::file_cache::FileType::Samples(part_id),
                &store,
                &path,
                part.file_size,
            )
            .await?
            .with_io(io.clone());
            metrics.samples_part_reader += started.elapsed();
            let started = Instant::now();
            let tail = reader
                .read(SliceKind::Metadata, start..part.file_size)
                .await
                .context(OpenDalSnafu)?;
            metrics.samples_part_footer_read += started.elapsed();
            require(
                tail.len() as u64 == tail_size,
                "truncated sample metadata tail",
            )?;
            let started = Instant::now();
            let (directory, descriptor) = metadata::decode_part_tail(&tail)?;
            let descriptor: PartDescriptor<SamplesSchema> = serde_json::from_slice(descriptor)
                .map_err(|error| invalid(format!("invalid sample tail descriptor: {error}")))?;
            // Copies retain the immutable file ID and may change the owning region.
            require(
                descriptor.file_id == file.file_id,
                "sample tail descriptor identity mismatch",
            )?;
            use_file_sequence &= descriptor.use_file_sequence;
            let part = descriptor.part;
            require(
                part.part_id == part_id && part.min_timestamp <= part.max_timestamp,
                "sample tail part inventory mismatch",
            )?;
            // Detach from `tail` so cached descriptors never retain a larger backing buffer.
            let directory = metadata::PartTailIndex::new(
                bytes::Bytes::copy_from_slice(directory),
                start,
                &part,
            )?;
            if let Some(manifest) = &mut manifest {
                require(
                    manifest.schema == descriptor.schema
                        && manifest
                            .files
                            .last()
                            .is_some_and(|previous| previous.last <= part.first),
                    "inconsistent sample part tails",
                )?;
                manifest.files.push(part);
            } else {
                let descriptor = Manifest {
                    file_id: descriptor.file_id,
                    schema: descriptor.schema,
                    files: vec![part],
                };
                descriptor.validate_schema()?;
                manifest = Some(descriptor);
            }
            directories.push(directory);
            readers.push(OnceCell::new_with(Some(reader.with_io(None))));
            metrics.samples_part_index_decode += started.elapsed();
        }
        let manifest = manifest.ok_or_else(|| invalid("missing sample part tail"))?;
        Ok((
            SamplesDescriptor {
                use_file_sequence,
                inventory: samples.clone(),
                schema: manifest.schema(),
                manifest: Arc::new(manifest),
                tail_groups: Arc::new(directories),
            },
            Arc::new(readers),
        ))
    }
}
impl SamplesFormatReader for SamplesReader {
    fn supports_page_batches(&self) -> bool {
        self.manifest.schema.layout.ipc()
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn read(
        &self,
        request: SamplesReadRequest,
    ) -> Result<BoxStream<'static, Result<SamplesBatch>>> {
        Ok(Box::pin(
            self.read_for_merge(request, false)?
                .map(|result| result.and_then(MergeSamples::into_batch)),
        ))
    }

    fn read_for_merge(
        &self,
        request: SamplesReadRequest,
        allow_float_put: bool,
    ) -> Result<BoxStream<'static, Result<MergeSamples>>> {
        let id_layout = self.manifest.schema.layout.by_id();
        let by_id = id_layout || request.selection.by_id();
        let schema = self.schema();
        let mut projection = Vec::new();
        let mut seen = HashSet::new();
        for name in &request.projection {
            require(seen.insert(name), "duplicate sample projection")?;
            projection.push(
                schema
                    .index_of(name)
                    .map_err(|_| invalid(format!("unknown sample projection {name}")))?,
            );
        }
        require(
            !projection.contains(&self.manifest.primary_key_index()),
            "the exact series key is returned once per batch, not projected as a column",
        )?;
        require(
            request
                .start
                .zip(request.end)
                .is_none_or(|(start, end)| start <= end),
            "reversed sample time range",
        )?;
        let empty = request.selection.ids().is_some_and(<[_]>::is_empty)
            || request.start.zip(request.end).is_some_and(|(a, b)| a == b);
        let complete = request.selection.ids().is_none()
            && request.table_id.is_none()
            && request.start.is_none()
            && request.end.is_none();
        let projected = Arc::new(
            schema
                .project(&projection)
                .map_err(|e| invalid(format!("sample projection: {e}")))?,
        );
        let cache = self.cache.clone();
        let manifest = self.manifest.clone();
        let prefix = self.prefix.clone();
        let store = self.store.clone();
        let handle = self.handle.clone();
        let parts = self.parts.clone();
        let tail_groups = self.tail_groups.clone();
        if manifest.schema.layout.ipc() {
            let disk_schema = ipc_pages::disk_schema(&schema);
            let page_schema = request
                .page_batches
                .then(|| ipc_pages::flat_page_schema(&projected));
            return Ok(Box::pin(async_stream::try_stream! {
                if empty { return; }
                let ids = request.selection.ids();
                let samples = samples_meta(&handle)?;
                let mut decoder = ipc_pages::Decoder::default();
                let consumer = |name| {
                    request.memory_pool.as_ref().map(|pool| MemoryConsumer::new(name).register(pool))
                };
                let mut reporter = SamplesReadMetrics::for_scan(request.metrics.as_ref());
                let io = reporter.source_io();
                let metrics = &mut reporter.data;
                for part in &manifest.files {
                    let bounds = Bounds { first: part.first, last: part.last, min: part.min_timestamp, max: part.max_timestamp };
                    if !matches(bounds, &request, ids) { continue; }
                    let path = location::narthex_part_path(&prefix, part.part_id as usize, "samples");
                    let reader = parts[part.part_id as usize].get_or_try_init(|| async {
                        let part_open_started = Instant::now();
                        let result =
                        ObjectReader::open(cache.as_ref(), Some(&handle), crate::cache::file_cache::FileType::Samples(part.part_id), &store, &path, samples.parts[part.part_id as usize].file_size).await;
                        metrics.samples_part_reader += part_open_started.elapsed();
                        result
                    }).await?;
                    let reader = reader.clone().with_io(io.clone()).with_refill();
                    let object = NarthexPartKey { samples_location: Some((handle.region_id(), prefix.clone())), generation: manifest.file_id, part_id: part.part_id };
                    let descriptor = part.clone();
                    let meta = &samples.parts[part.part_id as usize];
                    let directory = &tail_groups[part.part_id as usize];
                    let point = ids.filter(|ids| ids.len() == 1).and_then(|ids| ids.first()).copied();
                    // A single-ID read keeps only the groups that hold the ID. An aligned
                    // page can still reach a neighbouring group, so a shared route then
                    // classifies each range it reads from the directory by byte position.
                    let groups = if let Some(id) = point {
                        Arc::new(directory.point(id)?)
                    } else {
                        let tail_groups = tail_groups.clone();
                        metadata_cache::load(
                            cache.as_ref(), MetadataIdentity::SamplesDirectory(object.clone()),
                            |groups: &Vec<metadata::Group>| groups.capacity() * std::mem::size_of::<metadata::Group>(),
                            move || async move { tail_groups[descriptor.part_id as usize].all(&descriptor) },
                        ).await?
                    };
                    let spans = if !reader.has_shared_cache() {
                        SliceSpans::Uniform(SliceKind::Data)
                    } else if point.is_some() {
                        SliceSpans::Directory(directory.clone())
                    } else {
                        // Every stream of a multi-ID scan sees the same groups, so it
                        // classifies against the shared list instead of building a table.
                        SliceSpans::Groups(groups.clone())
                    };
                    let area = PartArea::with_spans(
                        reader.clone(),
                        cache.clone(),
                        object,
                        0..meta.file_size,
                        spans,
                    );
                    // A full sample scan can stream adjacent groups with one bounded read.
                    let read_ahead = complete
                        && projection.iter().any(|&column| column >= 2);
                    let mut window = None;
                    let window_reservation = consumer("Narthex IPC read-ahead");
                    let mut window_offset = 0;
                    let mut window_limit = 0;
                    // Adjacent groups can share an exact-key boundary. Keep both
                    // ends inclusive so we retain every fragment of a selected series.
                    for (index, group) in groups.iter().enumerate() {
                        if !matches(group.root.bounds, &request, ids) { continue; }
                        if index >= window_limit {
                            window = None;
                            if let Some(reservation) = &window_reservation {
                                reservation.free();
                            }
                            if read_ahead {
                                let start = group.start;
                                let cap = start.saturating_add(ipc_pages::MAX_COALESCED_GROUP);
                                let mut limit = index;
                                let mut end = start;
                                for next in &groups[index..] {
                                    let next_end = next.root.payload.end()?;
                                    if next_end > cap { break; }
                                    limit += 1;
                                    end = next_end;
                                }
                                if limit > index + 1
                                    && reserve_scan(window_reservation.as_ref(), (end - start) as usize).is_ok()
                                {
                                    let started = Instant::now();
                                    let bytes = area
                                        .read_reserved(start..end, window_reservation.as_ref())
                                        .await
                                        .context(OpenDalSnafu)?;
                                    require(bytes.len() as u64 == end - start, "truncated IPC group window")?;
                                    ipc_pages::record_group_io(metrics, 1, bytes.len(), started);
                                    metrics.payload_reads += 1;
                                    window = Some(bytes);
                                    window_offset = start;
                                    window_limit = limit;
                                }
                            }
                        }
                        // The reservation follows the group through every yield.
                        let reservation = consumer("Narthex IPC group");
                        let prefetched = match &window {
                            Some(bytes) => Some(bytes.slice(
                                (group.start - window_offset) as usize
                                    ..(group.root.payload.end()? - window_offset) as usize,
                            )),
                            None => None,
                        };
                        for batch in decoder.read_group(&area, group, prefetched, &request, ids, &projection, projected.clone(), disk_schema.clone(), page_schema.as_ref(), metrics, reservation.as_ref()).await? {
                            metrics.batches += 1;
                            metrics.output_rows += batch.num_rows() as u64;
                            yield MergeSamples::Batch(batch);
                        }
                    }
                }
            }));
        }
        Ok(Box::pin(async_stream::try_stream! {
            let mut reporter = SamplesReadMetrics::for_scan(request.metrics.as_ref());
            let io = reporter.source_io();
            let metrics = &mut reporter.data;
            if empty { return; }
            let ids = request.selection.ids();
            let payload_projection = PayloadProjection::new(&projection, &manifest.schema.fields);
            let max_gap = prefetch_gap(&request, &manifest);
            let tail_skip = request.last_row_block_tail
                && manifest.schema.layout.by_id()
                && request.selection.by_id();
            let samples = samples_meta(&handle)?;
            // The stream reuses its output and read buffers. Only the synchronous decoder
            // uses the current worker's Zstd context, so waiting for I/O never pins it.
            let mut decoder = codec::PayloadDecoder::default();
            let mut scratch = ReadScratch::for_stream();
            scratch.times.pool = request.memory_pool.as_ref()
                .map(|pool| (pool.clone(), MemoryConsumer::new("ColumnarSamplesTimes").register(pool)));
            let mut current = Block::empty();
            // Holds the probed tail block while `current` holds the first block of its run.
            let mut tail_block = Block::empty();
            let current_reservation = request.memory_pool.as_ref()
                .map(|pool| MemoryConsumer::new("ColumnarSamplesBlock").register(pool));
            // Stays empty. Each block takes its own reservation from this registration and
            // releases it with its batch.
            let buffers_reservation = request.memory_pool.as_ref()
                .map(|pool| MemoryConsumer::new("ColumnarSamplesBuffers").register(pool));
            // Traversal state: the last block this stream visited, whatever it selected, and
            // whether it is the block immediately before the next one in the artifact.
            let mut previous: Option<BlockOrder> = None;
            let mut adjacent = true;
            // Content state: the last block whose exact key this stream loaded. Selection can
            // skip a block inside a page, a whole page, or a whole part, so this state is not
            // advanced by a block whose key was pruned: the two loaded keys on either side of a
            // gap are still compared with each other.
            let mut loaded_key: Option<BlockOrder> = None;
            // The last loaded key of the previous group, with the pool bytes it is charged. A
            // reference is a location inside one part, so the exact bytes are what decides
            // whether a series continues into another; this copy outlives every per-part
            // reservation, so it has a consumer of its own.
            let boundary_reservation = request.memory_pool.as_ref()
                .map(|pool| MemoryConsumer::new("ColumnarSamplesBoundaryKey").register(pool));
            let mut spanning_key: Option<Arc<ExactSeriesKey>> = None;
            let mut spanning_bytes = 0usize;
            let mut group_id = 0u64;
            for part in &manifest.files {
                let bounds = Bounds { first: part.first, last: part.last, min: part.min_timestamp, max: part.max_timestamp };
                if !matches(bounds, &request, ids) { adjacent = false; continue; }
                let path = location::narthex_part_path(&prefix, part.part_id as usize, "samples");
                // One lazy reader per accessed part, shared across this query's streams.
                let reader = parts[part.part_id as usize].get_or_try_init(|| async {
                    ObjectReader::open(cache.as_ref(), Some(&handle), crate::cache::file_cache::FileType::Samples(part.part_id), &store, &path, samples.parts[part.part_id as usize].file_size).await
                }).await?;
                let reader = &reader.clone().with_io(io.clone());
                let object = NarthexPartKey { samples_location: Some((handle.region_id(), prefix.clone())), generation: manifest.file_id, part_id: part.part_id };
                let metadata_started = Instant::now();
                let directories = tail_groups.clone();
                let descriptor = part.clone();
                let groups = metadata_cache::load(
                    cache.as_ref(), MetadataIdentity::SamplesDirectory(object.clone()),
                    |groups: &Vec<metadata::Group>| groups.capacity() * std::mem::size_of::<metadata::Group>(),
                    move || async move { directories[descriptor.part_id as usize].all(&descriptor) },
                ).await?;
                metrics.columnar_metadata_wall += metadata_started.elapsed();
                let selected = (0..groups.len()).filter(|&i| matches(groups[i].root.bounds, &request, ids));
                let roots = futures::stream::iter(selected).map(|index| {
                    let group = &groups[index];
                    let root = load_metadata_page(cache.as_ref(), reader, object.clone(), &group.root, group.depth, group.areas(), &manifest);
                    async move { Ok::<_, crate::error::Error>((index, root.await?)) }
                }).buffered(2);
                futures::pin_mut!(roots);
                let mut next_index = 0;
                loop {
                    // Only the wait counts, not the time the consumer spends on the previous group.
                    let wait_started = Instant::now();
                    let Some((index, root)) = roots.try_next().await? else { break };
                    let elapsed = wait_started.elapsed();
                    // A pruned group breaks adjacency even though neither its root nor its keys were read.
                    adjacent &= index == next_index;
                    next_index = index + 1;
                    group_id = group_id.checked_add(1).ok_or_else(|| invalid("too many sample groups"))?;
                    metrics.columnar_metadata_wall += elapsed;
                    let group = &groups[index];
                    let payload = PartArea::new(
                        reader.clone(),
                        cache.clone(),
                        object.clone(),
                        group.start..group.payload_end,
                        SliceKind::Data,
                    );
                    let keys = PartArea::new(
                        reader.clone(),
                        cache.clone(),
                        object.clone(),
                        group.payload_end..group.key_end,
                        SliceKind::Index,
                    );
                    let (mut active, children) = match root.children() { None => (Some(root.clone()), Vec::new()), Some(children) => (None, children.to_vec()) };
                    let leaves = futures::stream::iter(
                        (0..children.len()).filter(|&i| matches(children[i].bounds, &request, ids)),
                    ).map(|i| {
                        let page = load_metadata_page(cache.as_ref(), reader, object.clone(), &children[i], 1, group.areas(), &manifest);
                        async move { Ok::<_, crate::error::Error>((i, page.await?)) }
                    }).buffered(LEAF_READ_AHEAD);
                    futures::pin_mut!(leaves);
                    let mut next_leaf = 0;
                    let mut row_count = 0u64; let mut block_count = 0u64;
                    let mut payload_position = group.start;
                    // Offsets repeat in other parts.
                    scratch.times.clear();
                    // Exact keys live in the group's key area, outside every metadata page. Every
                    // block of one series references the same copy, so one load serves them all.
                    let keys_reservation = request.memory_pool.as_ref()
                        .map(|pool| MemoryConsumer::new("ColumnarSamplesKeys").register(pool));
                    // `KeyRef` is the cache key; its fields are readable, so the map needs no
                    // ordering or hashing of the reference type itself.
                    let mut group_keys = HashMap::<(u64, u32), Arc<ExactSeriesKey>>::new();
                    let mut frames = GroupKeyReader::default();
                    loop {
                        let page = if let Some(page) = active.take() { page } else {
                            let started = Instant::now();
                            let leaf = leaves.try_next().await?;
                            metrics.columnar_metadata_wall += started.elapsed();
                            let Some((leaf_index, page)) = leaf else {
                                adjacent &= next_leaf == children.len();
                                break;
                            };
                            adjacent &= leaf_index == next_leaf;
                            next_leaf = leaf_index + 1;
                            page
                        };
                        let leaf = page.leaf()?;
                        let table_span = request.table_id.filter(|_| ids.is_none())
                            .map(|table_id| leaf.table_span(table_id));
                        let tail_runs = tail_skip.then(|| {
                            leaf_tail_runs(
                                leaf,
                                &table_span,
                                &request,
                                ids,
                                &payload_projection,
                                &mut tail_block,
                            )
                        });
                        let mut prefetched = PrefetchedBlocks::default();
                        let mut pending_tail: Option<PendingTailBlock> = None;
                        for block_index in 0..leaf.len() {
                            let block = leaf.read(block_index, &mut current);
                            reserve_scratch(current_reservation.as_ref(), leaf.scratch_size(block) + leaf.scratch_size(&tail_block), &mut prefetched, &mut scratch, metrics)?;
                            row_count = row_count.checked_add(u64::from(block.rows)).ok_or_else(|| invalid("samples row count overflow"))?;
                            block_count += 1;
                            let tail_run = tail_runs.as_deref().and_then(|runs| tail_run_at(runs, block_index));
                            if pending_tail.as_ref().is_some_and(|pending| block_index > pending.result_index) {
                                pending_tail = None;
                            }
                            if let Some(run) = tail_run
                                && block_index == run.start
                            {
                                pending_tail = None;
                                let last = run.probe;
                                validate_leaf_run(
                                    leaf,
                                    block_index..last + 1,
                                    &mut tail_block,
                                    group_id,
                                    id_layout,
                                    complete,
                                    previous,
                                    adjacent,
                                    payload_position,
                                    group.payload_end,
                                )?;
                                let probe = leaf.read(last, &mut tail_block);
                                reserve_scratch(current_reservation.as_ref(), leaf.scratch_size(block) + leaf.scratch_size(probe), &mut prefetched, &mut scratch, metrics)?;
                                drop(std::mem::take(&mut prefetched));
                                scratch.release();
                                metrics.blocks += 1;
                                metrics.decoded_rows += u64::from(probe.rows);
                                let mut direct = PrefetchedBlocks::default();
                                let result = read_block(
                                    &payload,
                                    probe,
                                    None,
                                    &manifest,
                                    &request,
                                    allow_float_put,
                                    buffers_reservation.as_ref(),
                                    &projection,
                                    &payload_projection,
                                    projected.clone(),
                                    &mut direct,
                                    &mut scratch,
                                    &mut decoder,
                                    metrics,
                                )
                                .await;
                                scratch.release();
                                let result = result?;
                                if let Some((batch, reservation, true)) = result {
                                    pending_tail = Some(PendingTailBlock {
                                        result_index: last,
                                        batch,
                                        reservation,
                                    });
                                }
                            }
                            let order = block.order(group_id);
                            payload_position = validate_leaf_block(
                                block,
                                order,
                                id_layout,
                                complete,
                                previous,
                                adjacent,
                                payload_position,
                                group.payload_end,
                            )?;
                            let key_id = (block.key.offset, block.key.length);
                            let selected = leaf_block_selected(
                                block_index,
                                block.bounds(),
                                &table_span,
                                &request,
                                ids,
                            );
                            if selected && !by_id {
                                if let std::collections::hash_map::Entry::Vacant(slot) =
                                    group_keys.entry(key_id)
                                {
                                    let carried = spanning_key.as_ref().filter(|key|
                                        loaded_key.as_ref().is_some_and(|last| last.group() != group_id)
                                        && key.id() == block.id && key.bytes().len() == block.key.length as usize);
                                    let key = frames.key(&keys, group, block, carried, keys_reservation.as_ref(), metrics).await?;
                                    slot.insert(key);
                                }
                                let key = group_keys
                                    .get(&key_id)
                                    .ok_or_else(|| invalid("missing sample key"))?;
                                // A key that parses but claims another identifier is a malformed
                                // reference: ownership would silently point at the wrong series.
                                require(
                                    key.id() == block.id,
                                    "sample block series key disagrees with its identifier",
                                )?;
                                // Only the keys this stream loaded can be checked here: a reference
                                // is a location, and selection prunes blocks without reading theirs,
                                // so unvisited ranges are validated structurally only. The check is
                                // chained across such gaps - it compares the last *loaded* key, not
                                // the last visited block - so skipping a block cannot hide the keys
                                // on either side of it. Loaded keys must be nondecreasing, and a
                                // repeated key must continue its series instead of restarting it.
                                // That is also the only way a series that spans a group boundary is
                                // recognised: its two references name unrelated key areas.
                                if let Some(prior) = &loaded_key {
                                    let prior_key = if prior.group() == order.group() {
                                        let reference = prior.key();
                                        group_keys.get(&(reference.offset, reference.length))
                                    } else {
                                        spanning_key.as_ref()
                                    };
                                    if let Some(prior_key) = prior_key {
                                        // The exact-next-block rules only hold when nothing was
                                        // traversed in between; a gap still requires the order and
                                        // the ordinal to keep increasing.
                                        let consecutive =
                                            adjacent && previous.as_ref() == Some(prior);
                                        require(key >= prior_key, "unordered sample exact series keys")?;
                                        if key == prior_key {
                                            prior.continues(&order, consecutive)?;
                                        } else if consecutive {
                                            // A new series starts at ordinal zero, which the
                                            // structural check above only covers inside one group.
                                            require(block.ordinal == 0, "first sample block has nonzero ordinal")?;
                                        }
                                    }
                                }
                                loaded_key = Some(order);
                            }
                            let batch = if selected {
                                if pending_tail.as_ref().is_some_and(|pending| block_index < pending.result_index) {
                                    None
                                } else if let Some(pending) = pending_tail.take_if(|pending| block_index == pending.result_index) {
                                    Some((pending.batch, pending.reservation))
                                } else {
                                    let protected_tail_run = tail_run.is_some();
                                    if !protected_tail_run && block_index >= prefetched.end {
                                        // Release the previous window before reserving the next one.
                                        drop(std::mem::take(&mut prefetched));
                                        let protect_from = tail_runs.as_deref().and_then(|runs| next_tail_run_start(runs, block_index));
                                        prefetched = prefetch_blocks(&payload, leaf, block_index, &payload_projection, &request, ids, group.areas(), max_gap, protect_from, &scratch.times, metrics).await?;
                                    }
                                    metrics.blocks += 1;
                                    metrics.decoded_rows += u64::from(block.rows);
                                    let prepared = if protected_tail_run { None } else { prefetched.plan(block_index) };
                                    read_block(&payload, block, prepared, &manifest, &request, allow_float_put, buffers_reservation.as_ref(), &projection, &payload_projection, projected.clone(), &mut prefetched, &mut scratch, &mut decoder, metrics).await?.map(|(batch, reservation, _)| (batch, reservation))
                                }
                            } else { None };
                            // The block's payload slices are shared with the read-ahead window and
                            // the group cache, so they are dropped before the yield: the block's
                            // reservation is then the only charge alive with the batch.
                            scratch.release();
                            if let Some((batch, _reservation)) = batch {
                                metrics.batches += 1;
                                let (rows, output) = match batch {
                                    DecodedBlock::Arrow(batch) if by_id => (batch.num_rows(), MergeSamples::Batch(SamplesBatch::Metric { batch, id: block.id })),
                                    DecodedBlock::Arrow(batch) => {
                                        let key = group_keys.get(&key_id).ok_or_else(|| invalid("missing sample key"))?.as_ref().clone();
                                        (batch.num_rows(), MergeSamples::Batch(SamplesBatch::Series { batch, key }))
                                    },
                                    DecodedBlock::FloatPut(block) => (block.time.len(), MergeSamples::FloatPut { id: order.id(), block }),
                                };
                                metrics.output_rows += rows as u64;
                                yield output;
                            }
                            previous = Some(order); adjacent = true;
                        }
                    }
                    // The next group's references name its own key area, so the last loaded block's
                    // exact key is the only thing that can prove a series continues there. It is
                    // kept, with its own pool charge, only while another group remains to be read. A
                    // group that loaded nothing leaves the carried key alone: it is still the last
                    // key this stream read.
                    if let Some(loaded) = loaded_key.filter(|loaded| loaded.group() == group_id) {
                        let reference = loaded.key();
                        let more_groups = index + 1 < groups.len() || part.part_id as usize + 1 < manifest.files.len();
                        let retain = group_keys.get(&(reference.offset, reference.length)).filter(|_| more_groups);
                        retain_boundary_key(
                            boundary_reservation.as_ref(),
                            &mut spanning_bytes,
                            &mut spanning_key,
                            retain,
                            keys_reservation.as_ref(),
                        )?;
                    }
                    if complete { require(row_count == group.rows && block_count == group.blocks, "sample group totals mismatch")?; }
                }
                adjacent &= next_index == groups.len();
            }
        }))
    }
}

/// Retained bytes per cached key beyond the key bytes themselves: the boxed key and the
/// allocator's rounding of the key's own allocation. The map entry is not charged, matching the
/// per-block identity allowance, so a page of short keys still fits a small scan pool.
const KEY_ENTRY_BYTES: usize = std::mem::size_of::<ExactSeriesKey>() + BUFFER_ALIGNMENT;

/// Retained bytes of one cached key: its bytes, the boxed key, and the allocator's rounding.
fn retained_key_bytes(length: u32) -> usize {
    length as usize + KEY_ENTRY_BYTES
}

/// Replaces the exact key that carries one series across a group boundary.
///
/// Unlike the keys of a group's blocks, this copy outlives every per-group reservation, so it has a
/// consumer of its own: a replacement is charged before it is made, and the previous charge goes
/// back as soon as it is replaced or no longer needed.
fn retain_boundary_key(
    reservation: Option<&MemoryReservation>,
    charged: &mut usize,
    slot: &mut Option<Arc<ExactSeriesKey>>,
    key: Option<&Arc<ExactSeriesKey>>,
    group_pool: Option<&MemoryReservation>,
) -> Result<()> {
    if let Some(key) = key
        && slot
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(key, current))
    {
        return Ok(());
    }
    *slot = None;
    if let Some(reservation) = reservation {
        let _ = reservation.try_shrink(*charged);
    }
    *charged = 0;
    if let Some(key) = key {
        let bytes = retained_key_bytes(key.bytes().len() as u32);
        if let Some(pool) = group_pool {
            pool.shrink(bytes);
        }
        reserve_scan(reservation, bytes)?;
        *slot = Some(key.clone());
        *charged = bytes;
    }
    Ok(())
}

pub(crate) fn reserve_scan(reservation: Option<&MemoryReservation>, bytes: usize) -> Result<()> {
    if let Some(reservation) = reservation {
        reservation
            .try_grow(bytes)
            .context(crate::error::ScanMemoryExhaustedSnafu)?;
    }
    Ok(())
}

#[derive(Default)]
struct GroupKeyReader {
    offsets: Vec<u64>,
    cached: Option<(usize, bytes::Bytes)>,
}

impl GroupKeyReader {
    async fn load_directory(
        &mut self,
        reader: &PartArea,
        group: &metadata::Group,
        pool: Option<&MemoryReservation>,
        metrics: &mut SamplesReadMetrics,
    ) -> Result<()> {
        let logical = group.logical_key_end - group.payload_end;
        let count = logical.div_ceil(super::key_pages::PAGE_BYTES as u64);
        let bytes = count
            .checked_mul(4)
            .filter(|n| *n <= 8 * 1024 * 1024 && *n < group.key_end - group.payload_end)
            .ok_or_else(|| invalid("invalid key frame directory size"))?;
        reserve_scan(pool, (count as usize + 1) * 8 + bytes as usize)?;
        let range = group.payload_end..group.payload_end + bytes;
        let directory = fetch_ranges(
            reader,
            std::slice::from_ref(&range),
            MAX_READ_GAP,
            pool,
            metrics,
        )
        .await?
        .pop()
        .ok_or_else(|| invalid("missing sample key directory"))?;
        let offsets =
            super::key_pages::offsets(&directory, logical, group.payload_end..group.key_end)?;
        if let Some(pool) = pool {
            pool.shrink(bytes as usize);
        }
        self.offsets = offsets;
        Ok(())
    }

    async fn key(
        &mut self,
        reader: &PartArea,
        group: &metadata::Group,
        block: &Block,
        carried: Option<&Arc<ExactSeriesKey>>,
        pool: Option<&MemoryReservation>,
        metrics: &mut SamplesReadMetrics,
    ) -> Result<Arc<ExactSeriesKey>> {
        use super::key_pages::PAGE_BYTES;
        block.key.validate(group.keys())?;
        let mut position = block.key.offset - group.payload_end;
        let length = block.key.length as usize;
        let spans_frames = position % PAGE_BYTES as u64 + length as u64 > PAGE_BYTES as u64;
        let assembly_bytes = if spans_frames { length } else { 0 };
        let charge = retained_key_bytes(block.key.length) + assembly_bytes;
        if carried.is_none() {
            reserve_scan(pool, charge)?;
        }
        if self.offsets.is_empty() {
            self.load_directory(reader, group, pool, metrics).await?;
        }
        let mut assembled = Vec::new();
        let mut matching = carried;
        let mut consumed = 0;
        while consumed < length {
            let index = (position / PAGE_BYTES as u64) as usize;
            let within = (position % PAGE_BYTES as u64) as usize;
            if self.cached.as_ref().is_none_or(|(i, _)| *i != index) {
                if let Some((_, old)) = self.cached.take()
                    && let Some(pool) = pool
                {
                    pool.shrink(old.len());
                }
                let range = self.offsets[index]..self.offsets[index + 1];
                let decoded =
                    (group.logical_key_end - group.payload_end - index as u64 * PAGE_BYTES as u64)
                        .min(PAGE_BYTES as u64) as usize;
                let stored = (range.end - range.start) as usize;
                reserve_scan(pool, decoded)?;
                let page = if stored == decoded {
                    fetch_ranges(
                        reader,
                        std::slice::from_ref(&range),
                        MAX_READ_GAP,
                        pool,
                        metrics,
                    )
                    .await?
                    .pop()
                    .ok_or_else(|| invalid("missing sample key frame"))?
                } else {
                    let load = async {
                        reserve_scan(pool, stored)?;
                        let bytes = fetch_ranges(
                            reader,
                            std::slice::from_ref(&range),
                            MAX_READ_GAP,
                            pool,
                            metrics,
                        )
                        .await?
                        .pop()
                        .ok_or_else(|| invalid("missing sample key frame"))?;
                        let raw = zstd::bulk::decompress(&bytes, decoded)
                            .map_err(|e| invalid(format!("sample key decompression: {e}")))?;
                        require(raw.len() == decoded, "invalid decoded key frame length")?;
                        if let Some(pool) = pool {
                            pool.shrink(stored);
                        }
                        Ok(raw.into())
                    };
                    reader
                        .load_sample_key_frame(range.clone(), decoded, load)
                        .await?
                };
                self.cached = Some((index, page));
            }
            let (_, page) = self
                .cached
                .as_ref()
                .ok_or_else(|| invalid("missing key frame"))?;
            let take = (length - consumed).min(page.len() - within);
            let slice = &page[within..within + take];
            if let Some(prior) = matching
                && prior.bytes()[consumed..consumed + take] != *slice
            {
                reserve_scan(pool, charge)?;
                assembled.reserve_exact(assembly_bytes);
                assembled.extend_from_slice(&prior.bytes()[..consumed]);
                matching = None;
            }
            if matching.is_none() {
                if !spans_frames {
                    return Self::decode_key(slice).map(Arc::new);
                }
                if consumed == 0 {
                    assembled.reserve_exact(assembly_bytes);
                }
                assembled.extend_from_slice(slice);
            }
            consumed += take;
            position += take as u64;
        }
        if let Some(prior) = matching {
            return Ok(Arc::clone(prior));
        }
        let key = Self::decode_key(&assembled)?;
        if let Some(pool) = pool {
            pool.shrink(length);
        }
        Ok(Arc::new(key))
    }

    fn decode_key(bytes: &[u8]) -> Result<ExactSeriesKey> {
        ExactSeriesKey::from_prevalidated_sparse_key(bytes)
            .ok_or_else(|| invalid("truncated sample key prefix"))
    }
}

/// Reserves the memory of the blocks a stream unpacks into. They keep their allocation when a plain
/// leaf follows, so the reservation only grows. Read-ahead and kept timestamps make room for it.
fn reserve_scratch(
    reservation: Option<&MemoryReservation>,
    bytes: usize,
    prefetched: &mut PrefetchedBlocks,
    scratch: &mut ReadScratch,
    metrics: &mut SamplesReadMetrics,
) -> Result<()> {
    if let Some(reservation) = reservation
        && bytes > reservation.size()
        && reservation.try_resize(bytes).is_err()
    {
        release_read_ahead(prefetched, &mut scratch.buffers, metrics);
        scratch.times.clear();
        reservation
            .try_resize(bytes)
            .context(crate::error::ScanMemoryExhaustedSnafu)?;
    }
    Ok(())
}

fn leaf_block_selected(
    block_index: usize,
    bounds: Bounds,
    table_span: &Option<Range<usize>>,
    request: &SamplesReadRequest,
    ids: Option<&[MetricSeriesId]>,
) -> bool {
    match table_span {
        Some(span) => span.contains(&block_index) && overlaps_time(bounds.min, bounds.max, request),
        None => matches(bounds, request, ids),
    }
}

fn tail_probe_candidate(block: &Block, payload_projection: &PayloadProjection<'_>) -> bool {
    let PayloadFields::One {
        index,
        float_put: true,
    } = &payload_projection.fields
    else {
        return false;
    };
    block.rows > 2
        && block
            .columns
            .first()
            .is_some_and(|column| matches!(column.payload.encoding, 1 | 2 | GRID_TIME_ENCODING))
        && block
            .columns
            .get(1)
            .is_some_and(|column| matches!(column.payload.encoding, 3 | 4))
        && block
            .columns
            .get(2)
            .is_some_and(|column| column.payload.encoding == 6)
        && block
            .field_column(*index, payload_projection.manifest_fields)
            .is_some_and(|column| column.nulls == 0 && is_dense_float(column.payload.encoding))
}

fn leaf_tail_runs(
    leaf: Leaf<'_>,
    table_span: &Option<Range<usize>>,
    request: &SamplesReadRequest,
    ids: Option<&[MetricSeriesId]>,
    payload_projection: &PayloadProjection<'_>,
    scratch: &mut Block,
) -> Vec<TailRun> {
    let mut runs = Vec::new();
    let mut start = 0usize;
    while start < leaf.len() {
        let id = leaf.bounds(start).first;
        let mut end = start + 1;
        while end < leaf.len() && leaf.bounds(end).first == id {
            end += 1;
        }
        if end - start >= 2 {
            let mut selected = 0usize;
            let mut probe = None;
            for index in start..end {
                if leaf_block_selected(index, leaf.bounds(index), table_span, request, ids) {
                    selected += 1;
                    probe = Some(index);
                }
            }
            if selected >= 2
                && let Some(probe) = probe
                && tail_probe_candidate(leaf.read(probe, scratch), payload_projection)
            {
                runs.push(TailRun { start, end, probe });
            }
        }
        start = end;
    }
    runs
}

fn tail_run_at(runs: &[TailRun], block_index: usize) -> Option<TailRun> {
    let index = runs.partition_point(|run| run.end <= block_index);
    runs.get(index)
        .copied()
        .filter(|run| run.start <= block_index)
}

fn next_tail_run_start(runs: &[TailRun], start: usize) -> Option<usize> {
    let index = runs.partition_point(|run| run.end <= start);
    runs.get(index).map(|run| run.start.max(start))
}

#[allow(clippy::too_many_arguments)]
fn validate_leaf_block(
    block: &Block,
    order: BlockOrder,
    id_layout: bool,
    complete: bool,
    previous: Option<BlockOrder>,
    adjacent: bool,
    payload_position: u64,
    payload_end: u64,
) -> Result<u64> {
    if let Some(prior) = &previous {
        if id_layout {
            require(prior.id() <= order.id(), "unordered sample series IDs")?;
            if prior.id() == order.id() {
                prior.continues(&order, adjacent)?;
            } else if adjacent {
                require(block.ordinal == 0, "first sample block has nonzero ordinal")?;
            }
        } else if prior.group() == order.group() {
            prior.precedes(&order, adjacent)?;
        } else {
            require(prior.id() <= order.id(), "unordered sample series keys")?;
        }
    } else if complete {
        require(block.ordinal == 0, "initial sample ordinal is not zero")?;
    }
    block.validate_payloads(payload_position, payload_end)
}

#[allow(clippy::too_many_arguments)]
fn validate_leaf_run(
    leaf: Leaf<'_>,
    range: Range<usize>,
    scratch: &mut Block,
    group_id: u64,
    id_layout: bool,
    complete: bool,
    mut previous: Option<BlockOrder>,
    mut adjacent: bool,
    mut payload_position: u64,
    payload_end: u64,
) -> Result<()> {
    for index in range {
        let block = leaf.read(index, scratch);
        let order = block.order(group_id);
        payload_position = validate_leaf_block(
            block,
            order,
            id_layout,
            complete,
            previous,
            adjacent,
            payload_position,
            payload_end,
        )?;
        previous = Some(order);
        adjacent = true;
    }
    Ok(())
}

fn overlaps_time(min: i64, max: i64, request: &SamplesReadRequest) -> bool {
    !request.start.is_some_and(|start| max < start) && !request.end.is_some_and(|end| min >= end)
}

/// Bounds-only pruning. Selection itself is exact and decided by [`owns`].
fn matches(bounds: Bounds, request: &SamplesReadRequest, ids: Option<&[MetricSeriesId]>) -> bool {
    if !overlaps_time(bounds.min, bounds.max, request) {
        return false;
    }
    let mut first = bounds.first;
    let mut last = bounds.last;
    if let Some(table_id) = request.table_id {
        first = first.max(MetricSeriesId { table_id, tsid: 0 });
        last = last.min(MetricSeriesId {
            table_id,
            tsid: u64::MAX,
        });
    }
    if first > last {
        return false;
    }
    ids.is_none_or(|ids| {
        if let [id] = ids {
            return first <= *id && *id <= last;
        }
        ids.get(ids.partition_point(|id| *id < first))
            .is_some_and(|id| *id <= last)
    })
}

/// Reuses validated immutable metadata; traversal remains local to each stream.
async fn load_metadata_page(
    cache: Option<&NarthexCache>,
    reader: &ObjectReader,
    part: NarthexPartKey,
    reference: &PageReference,
    depth: u32,
    areas: Areas,
    manifest: &Arc<Manifest>,
) -> Result<Arc<CachedPage>> {
    let reader = reader.clone();
    let reference = *reference;
    let manifest = manifest.clone();
    // Packing only pays off for a page that stays in the cache.
    let retained = cache.is_some_and(NarthexCache::retains_metadata);
    metadata_cache::load(
        cache,
        MetadataIdentity::SamplesPage {
            part,
            reference,
            depth,
        },
        CachedPage::retained_size,
        move || async move {
            if reference.payload.encoding != 1 {
                return Err(unsupported("sample metadata codec"));
            }
            let bytes = reader
                .read(
                    SliceKind::Index,
                    reference.payload.offset..reference.payload.end()?,
                )
                .await
                .context(OpenDalSnafu)?;
            let page = Page::decode(
                &reference.payload.unpack(&bytes)?,
                &reference,
                depth,
                areas,
                &manifest,
            )?;
            Ok(if retained {
                CachedPage::new(page)
            } else {
                CachedPage::Plain(page)
            })
        },
    )
    .await
}
/// Payload slices of one block, keyed by their stored offset.
///
/// Refilled for every block, so it avoids the slower hash of the std map.
type ColumnBuffers = hashbrown::HashMap<u64, bytes::Bytes>;

/// Keep column loads separate from metadata for future Mito cache integration.
fn load_column_chunk<'a>(
    buffers: &'a ColumnBuffers,
    column: &Column,
    decoder: &'a mut codec::PayloadDecoder,
) -> Result<&'a [u8]> {
    let allowed = match column.role {
        1 => matches!(column.payload.encoding, 1 | 2 | GRID_TIME_ENCODING),
        2 => matches!(column.payload.encoding, 3 | 4),
        3 => matches!(column.payload.encoding, 6 | 7),
        4 => {
            matches!(
                column.payload.encoding,
                FLOAT64_ENCODING | histogram::ENCODING
            ) || is_dense_float(column.payload.encoding)
        }
        _ => false,
    };
    if !allowed {
        return Err(unsupported("samples column encoding"));
    }
    let bytes = buffers
        .get(&column.payload.offset)
        .ok_or_else(|| invalid("missing prefetched sample column"))?;
    column.payload.unpack_with_decoder(bytes, decoder)
}
/// Fixed per-column charge `arrow` reports beyond the column's own data.
///
/// `Array::get_array_memory_size` is `size_of::<Self>()` plus the buffer capacities, and
/// `RecordBatch::get_array_memory_size` sums those with no other term. `BinaryArray` is the
/// widest array type this reader can build, so its struct size bounds every projected column.
const ARRAY_HEADER_BYTES: usize = std::mem::size_of::<BinaryArray>();
/// Granularity `arrow_buffer` rounds every buffer allocation up to, so each column can retain up
/// to this much more than the bytes it holds.
const BUFFER_ALIGNMENT: usize = 64;

#[cfg(test)]
std::thread_local! {
    /// Scratch buffers this thread has built. A stream must build one and empty it between
    /// blocks, which nothing outside that stream reveals, so tests count the allocations
    /// directly. Thread-local for the same reason as the codec's context counter: a
    /// current-thread runtime polls a stream on one thread.
    static SCRATCHES_BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Test-only: scratch buffers this thread has built so far.
#[cfg(test)]
pub(crate) fn scratches_built() -> usize {
    SCRATCHES_BUILT.with(std::cell::Cell::get)
}

/// Per-stream scratch for decoding one block.
///
/// A block needs a handful of small containers. They keep their allocations across blocks, so a
/// stream builds them once instead of once per block; [`ReadScratch::release`] empties them
/// without giving the allocations back.
#[derive(Default)]
struct ReadScratch {
    /// Stored ranges of the columns this block decodes.
    ranges: Vec<Range<u64>>,
    /// [`Self::ranges`] after bounded gap coalescing.
    merged: Vec<Range<u64>>,
    /// This block's payload slices, keyed by their stored offset.
    buffers: ColumnBuffers,
    /// Projection indices in physical order.
    sorted: Vec<usize>,
    /// Projected arrays waiting for the batch's column order.
    arrays: BTreeMap<usize, ArrayRef>,
    times: GroupTimes,
}

/// Shared timestamps of the current group, kept for its later blocks while there is memory to spare.
/// The writer bounds their stored size.
///
/// The key is the whole reference: a block with a damaged one must not find the values of another.
#[derive(Default)]
struct GroupTimes {
    values: HashMap<PayloadReference, SharedTime>,
    decoded: usize,
    /// Whether a lookup found any of `values`.
    reused: bool,
    pool: Option<(Arc<dyn MemoryPool>, MemoryReservation)>,
}

#[derive(Clone)]
enum SharedTime {
    Stored(bytes::Bytes),
    Decoded(SampleTimestamps),
}

impl GroupTimes {
    /// At most 64 KiB each. Other timestamps are decoded for every block.
    const MAX_DECODED: usize = 64;
    /// Timestamps kept before the first reuse. Compaction reads many files at once, and timestamps
    /// that no other series has would fill memory.
    const MAX_UNUSED: usize = 128;
    /// Charged per entry. A map that has just grown has more than two buckets for each.
    const ENTRY_BYTES: usize = 3 * std::mem::size_of::<(PayloadReference, SharedTime)>();

    fn try_reserve(&self, bytes: usize) -> bool {
        let Some((pool, reservation)) = &self.pool else {
            return true;
        };
        // Leave half of the pool to reservations that scans cannot do without.
        if let MemoryLimit::Finite(limit) = pool.memory_limit()
            && pool.reserved().saturating_add(bytes) > limit / 2
        {
            return false;
        }
        reservation.try_grow(bytes).is_ok()
    }

    fn get(&mut self, payload: &PayloadReference) -> Option<SharedTime> {
        let time = self.values.get(payload).cloned();
        self.reused |= time.is_some();
        time
    }

    /// Keeps `values`, or a copy of the `stored` bytes when enough others are decoded.
    fn insert(&mut self, payload: PayloadReference, stored: &[u8], values: &SampleTimestamps) {
        if self.values.contains_key(&payload) {
            return;
        }
        if !self.reused && self.values.len() >= Self::MAX_UNUSED {
            self.drop_stored();
        }
        let bytes = match values {
            SampleTimestamps::Explicit(values) => values.inner().len(),
            SampleTimestamps::Regular(_) => 0,
        };
        let time =
            if self.decoded < Self::MAX_DECODED && self.try_reserve(Self::ENTRY_BYTES + bytes) {
                self.decoded += 1;
                SharedTime::Decoded(values.clone())
            } else if self.try_reserve(Self::ENTRY_BYTES + stored.len()) {
                SharedTime::Stored(bytes::Bytes::copy_from_slice(stored))
            } else {
                return;
            };
        self.values.insert(payload, time);
    }

    /// Makes room for later timestamps. The decoded ones stay, as every scrape target of a large
    /// cluster may come before the first one repeats.
    fn drop_stored(&mut self) {
        let mut freed = 0;
        self.values.retain(|_, time| match time {
            SharedTime::Decoded(_) => true,
            SharedTime::Stored(bytes) => {
                freed += Self::ENTRY_BYTES + bytes.len();
                false
            }
        });
        self.values.shrink_to_fit();
        if let Some((_, reservation)) = &self.pool {
            reservation.shrink(freed);
        }
    }

    fn clear(&mut self) {
        // Frees the buckets too, as they are no longer charged.
        self.values = HashMap::new();
        self.decoded = 0;
        self.reused = false;
        if let Some((_, reservation)) = &self.pool {
            reservation.free();
        }
    }
}

impl ReadScratch {
    /// Builds the one scratch a stream empties and reuses for every block it decodes. Reuse
    /// leaves no other trace outside the stream, so a test counts the constructions.
    fn for_stream() -> Self {
        #[cfg(test)]
        SCRATCHES_BUILT.with(|built| built.set(built.get() + 1));
        Self::default()
    }

    /// Empties every container and keeps the allocations for the next block.
    ///
    /// The payload slices are handed out before the batch is yielded, so they are dropped here
    /// rather than carried across the yield.
    fn release(&mut self) {
        self.ranges.clear();
        self.merged.clear();
        self.buffers.clear();
        self.sorted.clear();
        self.arrays.clear();
    }
}

fn timestamp_array(values: impl Iterator<Item = i64>, unit: TimestampUnit) -> ArrayRef {
    match unit {
        TimestampUnit::Second => Arc::new(TimestampSecondArray::from_iter_values(values)),
        TimestampUnit::Millisecond => Arc::new(TimestampMillisecondArray::from_iter_values(values)),
        TimestampUnit::Microsecond => Arc::new(TimestampMicrosecondArray::from_iter_values(values)),
        TimestampUnit::Nanosecond => Arc::new(TimestampNanosecondArray::from_iter_values(values)),
    }
}
enum DecodedBlock {
    Arrow(RecordBatch),
    FloatPut(FloatPutBlock),
}

struct PendingTailBlock {
    result_index: usize,
    batch: DecodedBlock,
    reservation: Option<MemoryReservation>,
}

#[derive(Clone, Copy)]
struct TailRun {
    start: usize,
    end: usize,
    probe: usize,
}

enum PayloadFields {
    None,
    One { index: usize, float_put: bool },
    Many(HashSet<u32>),
}

struct PayloadProjection<'a> {
    time: bool,
    sequence: bool,
    operation: bool,
    fields: PayloadFields,
    manifest_fields: &'a [ValueColumn],
}

impl<'a> PayloadProjection<'a> {
    fn new(projection: &[usize], manifest_fields: &'a [ValueColumn]) -> Self {
        let time = projection.contains(&2);
        let sequence = projection.contains(&3);
        let operation = projection.contains(&4);
        let mut selected = projection.iter().filter_map(|&column| {
            let index = column.checked_sub(5)?;
            manifest_fields.get(index).map(|field| (index, field))
        });
        let fields = match (selected.next(), selected.next()) {
            (Some((index, field)), None) => PayloadFields::One {
                index,
                float_put: time && sequence && operation && !field.is_histogram(),
            },
            (Some((_, first)), Some((_, second))) => PayloadFields::Many(
                [first.column_id, second.column_id]
                    .into_iter()
                    .chain(selected.map(|(_, field)| field.column_id))
                    .collect(),
            ),
            _ => PayloadFields::None,
        };
        Self {
            time,
            sequence,
            operation,
            fields,
            manifest_fields,
        }
    }

    fn columns<'b>(
        &'b self,
        block: &'b Block,
        needs_time: bool,
    ) -> impl Iterator<Item = &'b Column> {
        let (mandatory, fields) = block.columns.split_at(3);
        let values = match &self.fields {
            PayloadFields::None => &[],
            PayloadFields::One { index, .. } => block
                .field_column(*index, self.manifest_fields)
                .map(std::slice::from_ref)
                .unwrap_or_default(),
            PayloadFields::Many(_) => fields,
        };
        let values = values.iter().filter(|column| match &self.fields {
            PayloadFields::Many(ids) => ids.contains(&column.id),
            _ => true,
        });
        mandatory
            .iter()
            .zip([needs_time, self.sequence, self.operation])
            .filter_map(|(column, required)| required.then_some(column))
            .chain(values)
    }
}

#[allow(clippy::too_many_arguments)]
async fn read_block(
    reader: &PartArea,
    block: &Block,
    mut prepared: Option<PrefetchedBlock>,
    manifest: &Manifest,
    request: &SamplesReadRequest,
    allow_float_put: bool,
    buffers_reservation: Option<&MemoryReservation>,
    projection: &[usize],
    payload_projection: &PayloadProjection<'_>,
    schema: SchemaRef,
    prefetched: &mut PrefetchedBlocks,
    scratch: &mut ReadScratch,
    decoder: &mut codec::PayloadDecoder,
    metrics: &mut SamplesReadMetrics,
) -> Result<Option<(DecodedBlock, Option<MemoryReservation>, bool)>> {
    let boundary = request.start.is_some_and(|start| start > block.min)
        || request.end.is_some_and(|end| end <= block.max);
    let needs_time = boundary || payload_projection.time;
    let shared_time = needs_time && block.shares_time();
    let own_time = needs_time && !shared_time;
    let time_payload = block.columns[0].payload;
    let group_time = shared_time
        .then(|| scratch.times.get(&time_payload))
        .flatten();
    let reservation = buffers_reservation.map(MemoryReservation::new_empty);
    // Stored buffers, decompression, typed values, selection, and Arrow output coexist.
    // Reserve before any payload I/O/allocation. The reservation survives the yield.
    let mut columns = Vec::new();
    let payload_bytes = if let Some(plan) = &prepared {
        let time = if shared_time {
            payload_reservation_bytes(
                time_payload.stored as usize,
                time_payload.stored as usize,
                time_payload.decoded as usize,
                1,
            )
        } else {
            0
        };
        plan.payload_bytes + time
    } else {
        columns.extend(payload_projection.columns(block, own_time));
        scratch.ranges.clear();
        let mut stored = 0;
        let mut decoded = 0;
        // Shared timestamps lie behind the other columns.
        let time = shared_time.then_some(&block.columns[0]);
        for column in columns.iter().copied().chain(time) {
            scratch
                .ranges
                .push(column.payload.offset..column.payload.end()?);
            stored += column.payload.stored as usize;
            decoded += column.payload.decoded as usize;
        }
        merge_block_ranges_into(&scratch.ranges, columns.len(), &mut scratch.merged);
        let merged = scratch
            .merged
            .iter()
            .map(|range| (range.end - range.start) as usize)
            .sum();
        payload_reservation_bytes(merged, stored, decoded, scratch.ranges.len())
    };
    // Each batch carries one ID or one legacy key, regardless of its row count.
    let key_bytes = if block.key.length == 0 || request.selection.by_id() {
        std::mem::size_of::<MetricSeriesId>()
    } else {
        std::mem::size_of::<ExactSeriesKey>() + block.key.length as usize + BUFFER_ALIGNMENT
    };
    let bytes = payload_bytes
        + block.rows as usize * (32 * (projection.len() + 1) + std::mem::size_of::<usize>())
        + key_bytes
        // Each projected column also retains one array header and one allocation rounded up to
        // the allocator's granularity, which the per-row bytes above do not cover. A block with
        // one row and an empty projection selects no payload column at all, so this is the only
        // term that keeps its array accounted for.
        + projection.len() * (ARRAY_HEADER_BYTES + BUFFER_ALIGNMENT);
    if let Some(reservation) = &reservation {
        let mut result = reservation.try_grow(bytes);
        if result.is_err() && prefetched.reservation.is_some() {
            release_read_ahead(prefetched, &mut scratch.buffers, metrics);
            if prepared.take().is_some() {
                columns.extend(payload_projection.columns(block, own_time));
            }
            result = reservation.try_grow(bytes);
        }
        if result.is_err() {
            scratch.times.clear();
            result = reservation.try_grow(bytes);
        }
        result.context(crate::error::ScanMemoryExhaustedSnafu)?;
    }
    // The map keeps its allocation; the previous block's slices were already released.
    scratch.buffers.clear();
    let mut missing = Vec::new();
    if let Some(plan) = prepared {
        for (offset, bytes) in &mut prefetched.buffers[plan.ranges] {
            if let Some(bytes) = bytes.take() {
                scratch.buffers.insert(*offset, bytes);
            }
        }
    } else {
        for column in &columns {
            if let Some(bytes) = prefetched.take(column.payload.offset) {
                scratch.buffers.insert(column.payload.offset, bytes);
            }
        }
        if !boundary {
            missing.extend(&columns);
        } else if own_time {
            missing.push(&block.columns[0]);
        }
    }
    let stored_time = match &group_time {
        Some(SharedTime::Stored(bytes)) => Some(bytes.clone()),
        None if shared_time => prefetched.shared(time_payload.offset),
        _ => None,
    };
    let missing_time =
        (shared_time && group_time.is_none() && stored_time.is_none()).then_some(&block.columns[0]);
    if let Some(bytes) = stored_time {
        scratch.buffers.insert(time_payload.offset, bytes);
    }
    if !missing.is_empty() || missing_time.is_some() {
        fetch_columns(
            reader,
            &missing,
            missing_time,
            &mut scratch.buffers,
            reservation.as_ref(),
            metrics,
        )
        .await?;
    }
    let decode_started = Instant::now();
    let rows = block.rows as usize;
    let mut selected = 0..rows;
    let mut times = None;
    if needs_time {
        let column = &block.columns[0];
        let values = if let Some(SharedTime::Decoded(values)) = group_time {
            metrics.shared_times_reused += 1;
            values
        } else {
            let payload = load_column_chunk(&scratch.buffers, column, decoder)?;
            let values = if column.payload.encoding == 1 {
                SampleTimestamps::Regular(codec::decode_regular_time(payload, rows)?)
            } else {
                let decoded = codec::decode_numbers(payload, column.payload.encoding, rows)?;
                SampleTimestamps::Explicit(ScalarBuffer::from(Buffer::from_vec(decoded)))
            };
            if shared_time {
                metrics.shared_times_decoded += 1;
                let stored = &scratch.buffers[&time_payload.offset];
                scratch.times.insert(time_payload, stored, &values);
            }
            values
        };
        let timestamps = values.view();
        require(
            timestamps.len() == rows,
            "shared sample timestamp count mismatch",
        )?;
        require(
            timestamps.timestamp(0) == block.min && timestamps.timestamp(rows - 1) == block.max,
            "sample timestamp bounds mismatch",
        )?;
        if boundary {
            if let Some(start) = request.start {
                selected.start = timestamps.below(start);
            }
            if let Some(end) = request.end {
                selected.end = timestamps.below(end);
            }
        }
        if selected.is_empty() {
            metrics.columnar_decode += decode_started.elapsed();
            return Ok(None);
        }
        times = Some(values);
    }
    metrics.columnar_decode += decode_started.elapsed();
    if boundary {
        let remaining = columns
            .into_iter()
            .filter(|column| column.role != 1)
            .collect::<Vec<_>>();
        if !remaining.is_empty() {
            decoder.release();
            fetch_columns(
                reader,
                &remaining,
                None,
                &mut scratch.buffers,
                reservation.as_ref(),
                metrics,
            )
            .await?;
        }
    }
    // Adjacent blocks of one series satisfy prev.max <= block.min < penultimate < block.max <= next.min.
    // Disjoint sources leave the penultimate row unshadowable; the last row may tie the next block.
    let decode_started = Instant::now();
    let float_value = match &payload_projection.fields {
        PayloadFields::One {
            index,
            float_put: true,
        } => block
            .field_column(*index, payload_projection.manifest_fields)
            .filter(|column| column.nulls == 0),
        _ => None,
    };
    let float_put_request = allow_float_put
        && matches!(manifest.schema.timestamp.unit, TimestampUnit::Millisecond)
        && float_value.is_some_and(|column| {
            column.payload.encoding == FLOAT64_ENCODING || is_dense_float(column.payload.encoding)
        });
    let last_row_tail_request = request.last_row_block_tail
        && manifest.schema.layout.by_id()
        && request.selection.by_id()
        && selected.len() > 2
        && float_value.is_some_and(|column| is_dense_float(column.payload.encoding));
    let put_block = (float_put_request || last_row_tail_request)
        && times
            .as_ref()
            .is_some_and(|time| time.view().strictly_increasing(0..rows))
        && block.columns[2].payload.encoding == 6
        && {
            let operation = load_column_chunk(&scratch.buffers, &block.columns[2], decoder)?;
            require(
                operation.len() == 1 && operation[0] <= 1,
                "invalid constant sample operation",
            )?;
            operation[0] == api::v1::OpType::Put as u8
        };
    let strict_put_tail = last_row_tail_request && put_block;
    if strict_put_tail {
        selected = (selected.end - 2)..selected.end;
        metrics.last_row_tail_blocks += 1;
    }
    if float_put_request
        && put_block
        && let Some(value) = float_value
    {
        let column = &block.columns[1];
        let sequence = load_column_chunk(&scratch.buffers, column, decoder)?;
        let start = selected.start;
        let len = selected.len();
        let sequence = if column.payload.encoding == 3 {
            PutSequence::Constant(u64::from_le_bytes(
                sequence
                    .try_into()
                    .map_err(|_| invalid("invalid constant sample sequence"))?,
            ))
        } else {
            let values = codec::decode_numbers(sequence, column.payload.encoding, rows)?;
            let values = if strict_put_tail {
                ScalarBuffer::from(values[selected.clone()].to_vec())
            } else {
                ScalarBuffer::from(values).slice(start, len)
            };
            PutSequence::PerRow(values)
        };
        let payload = load_column_chunk(&scratch.buffers, value, decoder)?;
        let (values, decoded_rows) =
            decode_nonnull_float_column(payload, value.payload.encoding, rows, selected.clone())?;
        if strict_put_tail {
            metrics.last_row_tail_value_decoded_rows += decoded_rows as u64;
        }
        let time = match (
            strict_put_tail,
            times.ok_or_else(|| invalid("missing decoded sample time"))?,
        ) {
            (true, SampleTimestamps::Explicit(time)) => {
                SampleTimestamps::Explicit(ScalarBuffer::from(time[selected.clone()].to_vec()))
            }
            (_, time) => time.slice(selected),
        };
        metrics.float_put_blocks += 1;
        metrics.columnar_decode += decode_started.elapsed();
        return Ok(Some((
            DecodedBlock::FloatPut(FloatPutBlock {
                time,
                values,
                sequence,
            }),
            reservation,
            strict_put_tail,
        )));
    }
    scratch.arrays.clear();
    // Visit columns in physical order, regardless of requested output order.
    scratch.sorted.clear();
    scratch.sorted.extend_from_slice(projection);
    scratch.sorted.sort_unstable();
    // The exact key column is never projected: it is returned with the batch instead,
    // so a block of any row count carries one key in total.
    for &index in scratch.sorted.iter() {
        let array: ArrayRef = if index == 0 {
            Arc::new(UInt32Array::from(vec![block.id.table_id; selected.len()]))
        } else if index == 1 {
            Arc::new(UInt64Array::from(vec![block.id.tsid; selected.len()]))
        } else {
            match index {
                2 => {
                    let values = times
                        .as_ref()
                        .ok_or_else(|| invalid("missing decoded sample time"))?;
                    match values.view() {
                        SampleTimeView::Explicit(time) => timestamp_array(
                            time[selected.clone()].iter().copied(),
                            manifest.schema.timestamp.unit,
                        ),
                        SampleTimeView::Regular(time) => timestamp_array(
                            time.iter(selected.clone()),
                            manifest.schema.timestamp.unit,
                        ),
                    }
                }
                3 => {
                    let column = &block.columns[1];
                    let values = codec::decode_numbers(
                        load_column_chunk(&scratch.buffers, column, decoder)?,
                        column.payload.encoding,
                        block.rows as usize,
                    )?;
                    if let Some(times) = &times {
                        let ordered = match times.view() {
                            SampleTimeView::Explicit(times) => (1..values.len())
                                .all(|i| times[i - 1] != times[i] || values[i - 1] >= values[i]),
                            SampleTimeView::Regular(time) => {
                                time.strictly_increasing()
                                    || values.windows(2).all(|pair| pair[0] >= pair[1])
                            }
                        };
                        require(ordered, "unordered sample sequences")?;
                    }
                    let sequence = if strict_put_tail {
                        ScalarBuffer::from(values[selected.clone()].to_vec())
                    } else {
                        ScalarBuffer::from(values).slice(selected.start, selected.len())
                    };
                    Arc::new(UInt64Array::new(sequence, None))
                }
                4 => {
                    let column = &block.columns[2];
                    let values = codec::decode_operations(
                        load_column_chunk(&scratch.buffers, column, decoder)?,
                        column.payload.encoding,
                        block.rows as usize,
                    )?;
                    let operations = if strict_put_tail {
                        UInt8Array::from_iter_values(selected.clone().map(|i| values.value(i)))
                    } else {
                        // Sorted timestamps and half-open time clipping leave a contiguous slice.
                        values.slice(selected.start, selected.len())
                    };
                    Arc::new(operations)
                }
                field => {
                    let field_index = field - 5;
                    let field = manifest
                        .schema
                        .fields
                        .get(field_index)
                        .ok_or_else(|| invalid("unknown sample field"))?;
                    let column = block.field_column(field_index, &manifest.schema.fields);
                    if field.is_histogram() {
                        let data_type = schema
                            .field(
                                projection
                                    .iter()
                                    .position(|&p| p == index)
                                    .ok_or_else(|| invalid("unprojected sample field"))?,
                            )
                            .data_type();
                        match column {
                            Some(column) => {
                                let mut bytes =
                                    load_column_chunk(&scratch.buffers, column, decoder)?;
                                // Decoded histograms outgrow their chunk by far more than the
                                // per-row terms reserved above, so their values are charged
                                // from the chunk's own counts before they are built.
                                if let Some(reservation) = &reservation {
                                    let decoded =
                                        histogram::decoded_bytes(bytes, block.rows as usize)?;
                                    if reservation.try_grow(decoded).is_err() {
                                        release_read_ahead(
                                            prefetched,
                                            &mut scratch.buffers,
                                            metrics,
                                        );
                                        scratch.times.clear();
                                        reservation
                                            .try_grow(decoded)
                                            .context(crate::error::ScanMemoryExhaustedSnafu)?;
                                        // The release replaced the slices `bytes` borrowed.
                                        bytes =
                                            load_column_chunk(&scratch.buffers, column, decoder)?;
                                    }
                                }
                                let array: ArrayRef = Arc::new(histogram::decode(
                                    bytes,
                                    data_type,
                                    block.rows as usize,
                                    column.nulls,
                                )?);
                                if selected.len() == array.len() {
                                    array
                                } else {
                                    take(
                                        &array,
                                        &UInt32Array::from_iter_values(
                                            selected.clone().map(|i| i as u32),
                                        ),
                                        None,
                                    )
                                    .context(ComputeArrowSnafu)?
                                }
                            }
                            None => {
                                datatypes::arrow::array::new_null_array(data_type, selected.len())
                            }
                        }
                    } else if let Some(column) = column {
                        let (array, decoded_rows) = decode_float_column(
                            load_column_chunk(&scratch.buffers, column, decoder)?,
                            column.payload.encoding,
                            block.rows as usize,
                            column.nulls,
                            selected.clone(),
                        )?;
                        if strict_put_tail {
                            metrics.last_row_tail_value_decoded_rows += decoded_rows as u64;
                        }
                        array
                    } else {
                        Arc::new(Float64Array::from(vec![None::<f64>; selected.len()]))
                    }
                }
            }
        };
        scratch.arrays.insert(index, array);
    }
    let output = projection
        .iter()
        .map(|i| {
            scratch
                .arrays
                .remove(i)
                .ok_or_else(|| invalid("missing sample projected column"))
        })
        .collect::<Result<Vec<_>>>()?;
    let batch = RecordBatch::try_new_with_options(
        schema,
        output,
        &RecordBatchOptions::new().with_row_count(Some(selected.len())),
    )
    .context(NewRecordBatchSnafu)?;
    metrics.columnar_decode += decode_started.elapsed();
    Ok(Some((
        DecodedBlock::Arrow(batch),
        reservation,
        strict_put_tail,
    )))
}

/// Fetch selected ranges with bounded gap coalescing and shared-buffer slices.
/// The read window and scan reservation bound retained buffers;
/// OpenDAL bounds concurrency to 8.
async fn fetch_columns(
    reader: &PartArea,
    columns: &[&Column],
    shared_time: Option<&Column>,
    buffers: &mut ColumnBuffers,
    reservation: Option<&MemoryReservation>,
    metrics: &mut SamplesReadMetrics,
) -> Result<()> {
    let mut columns: Vec<_> = columns
        .iter()
        .copied()
        .filter(|c| !buffers.contains_key(&c.payload.offset))
        .collect();
    let own = columns.len();
    columns.extend(shared_time);
    if columns.is_empty() {
        return Ok(());
    }
    let ranges = columns
        .iter()
        .map(|column| Ok(column.payload.offset..column.payload.end()?))
        .collect::<Result<Vec<_>>>()?;
    let merge = || {
        let mut merged = Vec::new();
        merge_block_ranges_into(&ranges, own, &mut merged);
        merged
    };
    let fetched = fetch_merged_ranges(reader, &ranges, merge, reservation, metrics).await?;
    for (column, bytes) in columns.iter().zip(fetched) {
        buffers.insert(column.payload.offset, bytes);
    }
    Ok(())
}

/// Reads sorted ranges through the page cache, or returns `None` when the cache is off or the
/// scan has no memory for its aligned pages.
pub(super) async fn fetch_cached(
    reader: &PartArea,
    ranges: &[Range<u64>],
    reservation: Option<&MemoryReservation>,
) -> Result<Option<(Vec<bytes::Bytes>, PageFetchStats)>> {
    let Some(reservation) = reservation else {
        return reader.cached_ranges(ranges, None).await;
    };
    // Charge aligned I/O to the existing key, block, or read-ahead consumer.
    // The worker keeps this part of the charge if the requesting stream is dropped.
    let Some(bytes) = reader.sorted_page_fetch_bytes(ranges) else {
        return Ok(None);
    };
    if reservation.try_grow(bytes).is_err() {
        return Ok(None);
    }
    let charge = Arc::new(reservation.split(bytes));
    let cached = reader.cached_ranges(ranges, Some(charge.clone())).await?;
    // Retain only the requested bytes under the caller's original reservation.
    Ok(cached.map(|(buffers, stats)| {
        let buffers = buffers
            .iter()
            .map(|b| bytes::Bytes::copy_from_slice(b))
            .collect();
        (buffers, stats)
    }))
}

/// Fetches nearby ranges in bounded merged reads.
async fn fetch_ranges(
    reader: &PartArea,
    ranges: &[Range<u64>],
    max_gap: u64,
    reservation: Option<&MemoryReservation>,
    metrics: &mut SamplesReadMetrics,
) -> Result<Vec<bytes::Bytes>> {
    let merge = || merge_read_ranges(ranges, max_gap);
    fetch_merged_ranges(reader, ranges, merge, reservation, metrics).await
}

/// Fetches sorted `ranges` with the reads that `merge` returns. Each range lies inside one read.
async fn fetch_merged_ranges(
    reader: &PartArea,
    ranges: &[Range<u64>],
    merge: impl FnOnce() -> Vec<Range<u64>>,
    reservation: Option<&MemoryReservation>,
    metrics: &mut SamplesReadMetrics,
) -> Result<Vec<bytes::Bytes>> {
    metrics.column_ranges += ranges.len() as u64;
    metrics.requested_bytes += ranges.iter().map(|r| r.end - r.start).sum::<u64>();
    if ranges.is_empty() {
        return Ok(Vec::new());
    }

    // The page cache aligns its own reads. Only the direct path merges ranges here.
    let started = Instant::now();
    let cached = fetch_cached(reader, ranges, reservation).await?;
    if let Some((buffers, stats)) = cached {
        metrics.columnar_payload_fetch_wall += started.elapsed();
        metrics.payload_cache_misses += stats.cache_miss as u64;
        metrics.payload_reads += u64::from(stats.loaded_bytes() > 0);
        metrics.payload_cache_hits += stats.cache_hit as u64;
        metrics.fetched_bytes += stats.loaded_bytes();
        return Ok(buffers);
    }

    // Merging is bounded by [`MAX_READ_BYTES`], and a requested range never exceeds that, so
    // every range lies inside exactly one merged read.
    let merged = merge();
    metrics.payload_reads += 1;
    let fetched = reader.fetch(merged.clone()).await.context(OpenDalSnafu)?;
    metrics.columnar_payload_fetch_wall += started.elapsed();
    require(
        fetched.len() == merged.len(),
        "sample fetch response count mismatch",
    )?;
    let mut result = Vec::with_capacity(ranges.len());
    let mut index = 0;
    for (range, bytes) in merged.iter().zip(fetched) {
        require(
            bytes.len() as u64 == range.end - range.start,
            "sample range length mismatch",
        )?;
        metrics.fetched_bytes += bytes.len() as u64;
        while let Some(requested) = ranges.get(index) {
            if requested.start >= range.end {
                break;
            }
            require(
                requested.start >= range.start && requested.end <= range.end,
                "sample range outside fetched range",
            )?;
            result.push(bytes.slice(
                (requested.start - range.start) as usize..(requested.end - range.start) as usize,
            ));
            index += 1;
        }
    }
    require(index == ranges.len(), "missing sample range response")?;
    Ok(result)
}

const MAX_READ_GAP: u64 = 4 * 1024;
const MAX_READ_BYTES: u64 = 256 * 1024;

/// Leaf pages of one group requested before the scan reaches them.
const LEAF_READ_AHEAD: usize = 8;

/// A full scan can skip a value column between every pair of timestamp blocks.
/// Full-scan read-ahead shares [`byte_range::MERGE_GAP`] with the series reader
/// to amortize remote reads across skipped chunks. The window still caps bytes
/// fetched. Filtered scans and single-block retries keep the smaller gap.
fn prefetch_gap(request: &SamplesReadRequest, manifest: &Manifest) -> u64 {
    if request.selection.ids().is_some() || request.table_id.is_some() {
        return MAX_READ_GAP;
    }
    if (request.start.is_some() || request.end.is_some())
        && manifest.files.iter().any(|part| {
            request
                .start
                .is_some_and(|start| start > part.min_timestamp)
                || request.end.is_some_and(|end| end <= part.max_timestamp)
        })
    {
        return MAX_READ_GAP;
    }
    byte_range::MERGE_GAP as u64
}

/// Allows bounded over-read to amortize filesystem and scheduling costs.
fn can_merge_ranges(previous: &Range<u64>, next: &Range<u64>, max_gap: u64) -> bool {
    next.start
        .checked_sub(previous.end)
        .is_some_and(|gap| gap <= max_gap)
        && next
            .end
            .checked_sub(previous.start)
            .is_some_and(|bytes| bytes <= MAX_READ_BYTES)
}

fn merge_read_ranges(ranges: &[Range<u64>], max_gap: u64) -> Vec<Range<u64>> {
    let mut merged = Vec::new();
    merge_read_ranges_into(ranges, &mut merged, max_gap);
    merged
}

/// [`merge_read_ranges`] into a caller-owned buffer, so a stream coalesces into one allocation.
fn merge_read_ranges_into(ranges: &[Range<u64>], merged: &mut Vec<Range<u64>>, max_gap: u64) {
    merged.clear();
    for range in ranges {
        push_read_range(merged, range, max_gap);
    }
}

/// Merges the ranges of one block, of which those from `own` on are shared timestamps. Other blocks
/// lie in between. Reading them with every block would multiply the bytes read.
fn merge_block_ranges_into(ranges: &[Range<u64>], own: usize, merged: &mut Vec<Range<u64>>) {
    merge_read_ranges_into(&ranges[..own], merged, MAX_READ_GAP);
    for range in &ranges[own..] {
        push_read_range(merged, range, 0);
    }
}

fn push_read_range(merged: &mut Vec<Range<u64>>, range: &Range<u64>, max_gap: u64) {
    if let Some(previous) = merged.last_mut()
        && can_merge_ranges(previous, range, max_gap)
    {
        previous.end = range.end;
    } else {
        merged.push(range.clone());
    }
}

#[derive(Clone, Default)]
struct CoalescedReadSize {
    last: Option<Range<u64>>,
    bytes: usize,
}

impl CoalescedReadSize {
    fn push(&mut self, range: Range<u64>, max_gap: u64) {
        if let Some(previous) = self.last.as_mut()
            && can_merge_ranges(previous, &range, max_gap)
        {
            self.bytes += (range.end - previous.end) as usize;
            previous.end = range.end;
        } else {
            self.bytes += (range.end - range.start) as usize;
            self.last = Some(range);
        }
    }
}

fn payload_reservation_bytes(
    merged: usize,
    stored: usize,
    decoded: usize,
    columns: usize,
) -> usize {
    2 * (merged - stored) + stored + decoded + columns * 128
}

/// Drops the read-ahead window so a block that fits on its own can retry its reservation, and
/// keeps the next blocks from attempting the same window again.
///
/// A slice retains its whole shared fetch, whose charge leaves with the window, so the current
/// block's slices are copied out first. The block's own reservation already covers them.
fn release_read_ahead(
    prefetched: &mut PrefetchedBlocks,
    buffers: &mut ColumnBuffers,
    metrics: &mut SamplesReadMetrics,
) {
    metrics.prefetch_released += u64::from(!prefetched.buffers.is_empty());
    for (offset, bytes) in buffers.iter_mut() {
        if prefetched
            .buffers
            .binary_search_by_key(offset, |entry| entry.0)
            .is_ok()
        {
            *bytes = bytes::Bytes::copy_from_slice(bytes);
        }
    }
    *prefetched = PrefetchedBlocks {
        end: prefetched.end,
        ..Default::default()
    };
}

#[derive(Clone)]
struct PrefetchedBlock {
    index: usize,
    ranges: Range<usize>,
    payload_bytes: usize,
}

/// A bounded read-ahead window. Byte slices retain the shared fetched allocation,
/// so its reservation lives until the whole window is replaced or cancelled.
#[derive(Default)]
struct PrefetchedBlocks {
    end: usize,
    buffers: Vec<(u64, Option<bytes::Bytes>)>,
    plans: Vec<PrefetchedBlock>,
    next_plan: usize,
    next_buffer: usize,
    reservation: Option<MemoryReservation>,
}

impl PrefetchedBlocks {
    fn plan(&mut self, index: usize) -> Option<PrefetchedBlock> {
        while self
            .plans
            .get(self.next_plan)
            .is_some_and(|plan| plan.index < index)
        {
            self.next_plan += 1;
        }
        let plan = self.plans.get(self.next_plan)?;
        if plan.index == index {
            self.next_plan += 1;
            Some(plan.clone())
        } else {
            None
        }
    }

    fn take(&mut self, offset: u64) -> Option<bytes::Bytes> {
        let next = self.next_buffer;
        let index = if self
            .buffers
            .get(next)
            .is_some_and(|entry| entry.0 == offset)
        {
            next
        } else {
            self.buffers
                .binary_search_by_key(&offset, |entry| entry.0)
                .ok()?
        };
        self.next_buffer = index + 1;
        self.buffers[index].1.take()
    }

    /// Timestamps that other blocks of the window may need too.
    fn shared(&self, offset: u64) -> Option<bytes::Bytes> {
        let index = self
            .buffers
            .binary_search_by_key(&offset, |entry| entry.0)
            .ok()?;
        self.buffers[index].1.clone()
    }
}

/// Whether the window is expected to hold samples of a block it cuts. A window that reaches
/// either end of the block holds the sample there. Inside the block, one average sampling
/// interval is enough to hold a regular sample.
fn window_expects_samples(block: &Block, request: &SamplesReadRequest) -> bool {
    let start = request.start.map_or(block.min, |t| t.max(block.min));
    let end = request
        .end
        .map_or(block.max, |t| t.saturating_sub(1).min(block.max));
    if start == block.min || end == block.max {
        return true;
    }
    let covered = i128::from(end) - i128::from(start) + 1;
    let span = i128::from(block.max) - i128::from(block.min);
    covered * (i128::from(block.rows) - 1) >= span
}

#[allow(clippy::too_many_arguments)]
async fn prefetch_blocks(
    reader: &PartArea,
    leaf: Leaf<'_>,
    start: usize,
    payload_projection: &PayloadProjection<'_>,
    request: &SamplesReadRequest,
    ids: Option<&[MetricSeriesId]>,
    areas: Areas,
    max_gap: u64,
    protect_from: Option<usize>,
    times: &GroupTimes,
    metrics: &mut SamplesReadMetrics,
) -> Result<PrefetchedBlocks> {
    const MAX_BLOCKS: usize = 128;
    let mut ranges: Vec<Range<u64>> = Vec::new();
    let mut shared_times = BTreeMap::new();
    let mut shared_bytes = 0;
    let mut plans = Vec::new();
    let mut size = CoalescedReadSize::default();

    let mut end = start;
    let mut current = Block::empty();
    for index in start..leaf.len().min(start + MAX_BLOCKS) {
        if protect_from.is_some_and(|limit| index >= limit) {
            break;
        }
        if !matches(leaf.bounds(index), request, ids) {
            end += 1;
            continue;
        }
        let block = leaf.read(index, &mut current);
        let boundary = request.start.is_some_and(|t| t > block.min)
            || request.end.is_some_and(|t| t <= block.max);
        // A block the window may well miss reads its timestamps first, so its other columns
        // are fetched only if some rows are selected.
        let timestamps_only = boundary && !window_expects_samples(block, request);
        let needs_time = boundary || payload_projection.time;
        let selected = payload_projection
            .columns(block, needs_time && !block.shares_time())
            .filter(|column| !timestamps_only || column.role == 1);
        let mut next_size = size.clone();
        let mut block_size = CoalescedReadSize::default();
        let first = ranges.len();
        let mut stored = 0;
        let mut decoded = 0;
        for column in selected {
            column
                .payload
                .validate(areas.payload_start, areas.payload_end, false)?;
            let range = column.payload.offset..column.payload.end()?;
            next_size.push(range.clone(), max_gap);
            block_size.push(range.clone(), MAX_READ_GAP);
            ranges.push(range);
            stored += column.payload.stored as usize;
            decoded += column.payload.decoded as usize;
        }
        let time = &block.columns[0].payload;
        let new_time = needs_time
            && block.shares_time()
            && !times.values.contains_key(time)
            && !shared_times.contains_key(&time.offset);
        let time_bytes = if new_time { time.stored as usize } else { 0 };
        if next_size.bytes + shared_bytes + time_bytes > MAX_READ_BYTES as usize {
            ranges.truncate(first);
            break;
        }
        if new_time {
            time.validate(areas.payload_start, areas.payload_end, false)?;
            shared_times.insert(time.offset, *time);
            shared_bytes += time_bytes;
        }
        size = next_size;
        if !timestamps_only {
            plans.push(PrefetchedBlock {
                index: end,
                ranges: first..ranges.len(),
                payload_bytes: payload_reservation_bytes(
                    block_size.bytes,
                    stored,
                    decoded,
                    ranges.len() - first,
                ),
            });
        }
        end += 1;
    }
    // Not needed while the ranges are fetched.
    drop(current);
    // A single oversized block uses the existing per-block reservation and read path.
    let end = end.max(start + 1);
    let reservation = request
        .memory_pool
        .as_ref()
        .map(|pool| MemoryConsumer::new("ColumnarSamplesPrefetch").register(pool));
    let own_ranges = ranges.len();
    for time in shared_times.values() {
        ranges.push(time.offset..time.end()?);
    }
    // The leaf validates nonempty payloads in offset order across its blocks.
    // Selecting projected columns retains that order. Shared timestamps follow all blocks.
    require(
        ranges.is_sorted_by(|a, b| a.end <= b.start),
        "sample payload ranges overlap",
    )?;
    let mut merged = merge_read_ranges(&ranges[..own_ranges], max_gap);
    // Other windows read what lies before and between the shared timestamps. Reading small gaps
    // again costs less than another request.
    for range in &ranges[own_ranges..] {
        push_read_range(&mut merged, range, max_gap.min(MAX_READ_GAP));
    }
    let read_bytes = merged.iter().map(|r| r.end - r.start).sum::<u64>() as usize;
    // Include aligned payload buffers in the optional read-ahead reservation.
    if let Some(reservation) = &reservation
        && reservation
            .try_grow(
                2 * read_bytes
                    + ranges.len() * 256
                    + plans.capacity() * std::mem::size_of::<PrefetchedBlock>(),
            )
            .is_err()
    {
        metrics.prefetch_refused += 1;
        return Ok(PrefetchedBlocks {
            end,
            ..Default::default()
        });
    }
    let fetched = if ranges.is_empty() {
        Vec::new()
    } else {
        fetch_merged_ranges(reader, &ranges, || merged, reservation.as_ref(), metrics).await?
    };
    let buffers = ranges
        .iter()
        .zip(fetched)
        .map(|(range, bytes)| (range.start, Some(bytes)))
        .collect();
    Ok(PrefetchedBlocks {
        end,
        buffers,
        plans,
        reservation,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefetched_plans_cover_full_blocks_and_preserve_partial_reads() {
        let mut prefetched = PrefetchedBlocks {
            end: 11,
            buffers: vec![
                (1, Some(bytes::Bytes::from_static(b"partial"))),
                (3, Some(bytes::Bytes::from_static(b"full"))),
            ],
            plans: vec![PrefetchedBlock {
                index: 10,
                ranges: 1..2,
                payload_bytes: 23,
            }],
            ..Default::default()
        };
        assert!(prefetched.plan(8).is_none());
        assert!(prefetched.plan(9).is_none());
        assert_eq!(prefetched.take(1).unwrap(), b"partial".as_slice());
        let plan = prefetched.plan(10).unwrap();
        assert_eq!(plan.payload_bytes, 23);
        let (_, bytes) = &mut prefetched.buffers[plan.ranges][0];
        let mut current = ColumnBuffers::from([(3, bytes.take().unwrap())]);
        assert!(prefetched.take(3).is_none());
        release_read_ahead(&mut prefetched, &mut current, &mut Default::default());
        assert_eq!(prefetched.end, 11);
        assert!(prefetched.buffers.is_empty());
        assert_eq!(current[&3], b"full".as_slice());
    }

    #[test]
    fn field_lookup_uses_manifest_order_with_omitted_columns() {
        let field_ids = [19, 3, 22, 7];
        let fields = field_ids.map(|column_id| super::super::ValueColumn {
            column_id,
            name: format!("field_{column_id}"),
            data_type: "float64".to_string(),
        });
        let column = |role, id, offset| Column {
            role,
            id,
            payload: PayloadReference {
                offset,
                stored: 8,
                decoded: 8,
                encoding: FLOAT64_ENCODING,
                compression: 0,
            },
            nulls: 0,
        };
        for mask in 0..1 << fields.len() {
            let mut block = Block {
                id: MetricSeriesId {
                    table_id: 1,
                    tsid: 2,
                },
                key: metadata::KeyRef {
                    offset: 0,
                    length: 32,
                },
                min: 0,
                max: 0,
                ordinal: 0,
                rows: 1,
                columns: vec![column(1, 99, 0), column(2, 0, 8), column(3, 0, 16)],
            };
            for (index, &id) in field_ids.iter().enumerate() {
                if mask & (1 << index) != 0 {
                    block.columns.push(column(4, id, 24 + 16 * index as u64));
                }
            }
            for (index, &id) in field_ids.iter().enumerate() {
                let expected = (mask & (1 << index) != 0).then_some(id);
                assert_eq!(
                    block.field_column(index, &fields).map(|column| column.id),
                    expected
                );
                let projection = PayloadProjection::new(&[index + 5], &fields);
                let mut selected = projection.columns(&block, false);
                assert_eq!(selected.next().map(|column| column.id), expected);
                assert!(selected.next().is_none());
            }
        }
    }

    #[test]
    fn group_times_charge_their_map() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let mut times = GroupTimes {
            pool: Some((pool.clone(), MemoryConsumer::new("test").register(&pool))),
            ..Default::default()
        };
        let regular = SampleTimestamps::Regular(codec::decode_regular_time(&[0; 16], 1).unwrap());
        let payload = |offset| PayloadReference {
            offset,
            stored: 16,
            decoded: 16,
            encoding: 1,
            compression: 0,
        };
        let insert = |times: &mut GroupTimes| {
            for offset in 0..1000 {
                times.insert(payload(offset), &[0; 16], &regular);
            }
        };
        insert(&mut times);
        assert!(times.values.len() <= GroupTimes::MAX_UNUSED);
        // The first and the latest ones are kept.
        assert!(times.values.contains_key(&payload(0)));
        assert!(times.get(&payload(999)).is_some());
        insert(&mut times);
        assert_eq!(1000, times.values.len());
        let entry = std::mem::size_of::<(PayloadReference, SharedTime)>();
        assert!(pool.reserved() > times.values.capacity() * entry);
        times.clear();
        assert_eq!((0, 0), (pool.reserved(), times.values.capacity()));
        insert(&mut times);
        assert!(times.values.len() <= GroupTimes::MAX_UNUSED);
        assert!(pool.reserved() > times.values.capacity() * entry);
        times.clear();

        // Nothing is kept once other reservations take half of the pool.
        let other = MemoryConsumer::new("other").register(&pool);
        other.try_grow(512 * 1024).unwrap();
        insert(&mut times);
        assert!(times.values.is_empty());
    }

    #[test]
    fn coalesces_bounded_gaps_and_caps_reads() {
        let merge = |ranges: &[Range<u64>]| merge_read_ranges(ranges, MAX_READ_GAP);
        assert_eq!(vec![0..24], merge(&[0..4, 4..8, 8..12, 20..24]));
        assert!(merge(&[]).is_empty());
        assert_eq!(vec![0..8], merge(&[0..4, 5..8]));
        assert_eq!(vec![0..4, 8192..8200], merge(&[0..4, 8192..8200]));
        assert_eq!(
            vec![0..MAX_READ_BYTES, MAX_READ_BYTES..MAX_READ_BYTES + 1],
            merge_read_ranges(
                &[0..MAX_READ_BYTES, MAX_READ_BYTES..MAX_READ_BYTES + 1],
                byte_range::MERGE_GAP as u64
            )
        );
    }

    #[test]
    fn coalescing_reuses_the_caller_buffer() {
        let ranges = [0..4, 4..8, 100..104];
        // A buffer left full by a previous block must not leak into the next result.
        let mut merged = vec![0..1, 20..24, 60..64];
        merge_read_ranges_into(&ranges, &mut merged, MAX_READ_GAP);
        assert_eq!(merge_read_ranges(&ranges, MAX_READ_GAP), merged);
    }

    #[test]
    fn scratch_release_drops_contents_and_keeps_allocations() {
        let mut scratch = ReadScratch::default();
        scratch.ranges.push(0..4);
        scratch.merged.push(0..8);
        scratch
            .buffers
            .insert(0, bytes::Bytes::from_static(b"payload"));
        scratch.sorted.extend([1, 2, 5]);
        scratch
            .arrays
            .insert(2, Arc::new(UInt32Array::from(vec![1])) as ArrayRef);
        let ranges = scratch.ranges.capacity();
        let merged = scratch.merged.capacity();
        let buffers = scratch.buffers.capacity();
        let sorted = scratch.sorted.capacity();

        scratch.release();

        assert!(scratch.ranges.is_empty() && scratch.ranges.capacity() == ranges);
        assert!(scratch.merged.is_empty() && scratch.merged.capacity() == merged);
        assert!(scratch.buffers.is_empty() && scratch.buffers.capacity() == buffers);
        assert!(scratch.sorted.is_empty() && scratch.sorted.capacity() == sorted);
        assert!(scratch.arrays.is_empty());
    }
}
