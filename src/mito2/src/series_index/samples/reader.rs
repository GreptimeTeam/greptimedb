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

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashSet, btree_set};
use std::ops::{Bound, Range};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datatypes::arrow::array::{
    ArrayRef, BinaryArray, DictionaryArray, Float64Array, Int64Array, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt32Array,
    UInt64Array, new_null_array,
};
use datatypes::arrow::buffer::{Buffer, ScalarBuffer};
use datatypes::arrow::compute::{cast, take};
use datatypes::arrow::datatypes::{DataType, SchemaRef, UInt32Type};
use datatypes::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::ObjectStore;
use snafu::ResultExt;
use store_api::storage::consts;
use tokio::sync::OnceCell;

use crate::cache::columnar::{
    self as metadata_cache, MetadataCache, MetadataIdentity, MetadataPart, ObjectReader, PartArea,
    SampleDiscoveryCache,
};
use crate::error::{ComputeArrowSnafu, NewRecordBatchSnafu, OpenDalSnafu, Result};
use crate::metrics::ColumnarReadMetrics;
use crate::series_index::artifact::ArtifactFormat;
use crate::series_index::format::{
    DeferredPutSequence, FloatPutBlock, MergeSamples, PutSequence, SampleKeySelection,
    SampleTimeView, SampleTimestamps, SamplesBatch, SamplesFormatReader, SamplesReadRequest,
};
use crate::series_index::identity::{ExactSeriesKey, IdentityEncoding};
use crate::series_index::samples::bulk::NarthexBulkPart;
use crate::series_index::samples::metadata::{
    self, Areas, Block, BlockOrder, Bounds, Column, Page, PageReference,
};
use crate::series_index::samples::{
    FLOAT64_ENCODING, Manifest, MetricSeriesId, SHUFFLED_FLOAT64_ENCODING, TimestampUnit,
    ValueColumn, codec, histogram, invalid, require, unsupported,
};
use crate::series_index::samples::{SamplesLayout, ipc_pages};
use crate::sst::file::{FileFormat, FileHandle, NarthexSamplePartMeta, NarthexSamplesMeta};
use crate::sst::location;

pub(crate) struct SamplesDescriptor {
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
) -> Result<ArrayRef> {
    if nulls == 0 {
        return Ok(Arc::new(Float64Array::new(
            decode_nonnull_float_column(bytes, encoding, rows, selected)?,
            None,
        )));
    }
    require(
        encoding != SHUFFLED_FLOAT64_ENCODING,
        "shuffled samples float chunk has nulls",
    )?;
    if encoding != FLOAT64_ENCODING {
        return Err(unsupported("samples Float64 encoding"));
    }
    let values = codec::decode_float(bytes, rows, nulls)?;
    Ok(Arc::new(Float64Array::from_iter(
        selected.map(|i| values[i].map(f64::from_bits)),
    )))
}

fn decode_nonnull_float_column(
    bytes: &[u8],
    encoding: u16,
    rows: usize,
    selected: Range<usize>,
) -> Result<ScalarBuffer<f64>> {
    match encoding {
        SHUFFLED_FLOAT64_ENCODING => {
            Ok(codec::decode_shuffled_float(bytes, rows, selected)?.into())
        }
        FLOAT64_ENCODING => Ok(
            ScalarBuffer::from(codec::decode_nonnull_float(bytes, rows)?)
                .slice(selected.start, selected.len()),
        ),
        _ => Err(unsupported("samples Float64 encoding")),
    }
}

impl NarthexBulkPart {
    pub(crate) fn read(
        &self,
        schema: SchemaRef,
    ) -> impl Iterator<Item = Result<RecordBatch>> + Send + use<> {
        let part = self.clone();
        (0..part.0.blocks.len()).map(move |index| {
            let (i, block) = &part.0.blocks[index];
            let key = part.key(block);
            let rows = block.rows as usize;
            let columns = schema
                .fields()
                .iter()
                .map(|field| -> Result<ArrayRef> {
                    let ty = field.data_type();
                    let name = field.name().as_str();
                    if name == consts::PRIMARY_KEY_COLUMN_NAME {
                        let keys = DictionaryArray::<UInt32Type>::new(
                            UInt32Array::from(vec![0; rows]),
                            Arc::new(BinaryArray::from_iter_values([&key])),
                        );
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
                    let bytes = payload.unpack(
                        &part.0.parts[*i].bytes[payload.offset as usize..payload.end()? as usize],
                    )?;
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
                        }
                        _ => Ok(Arc::new(histogram::decode(&bytes, ty, rows, col.nulls)?)),
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            RecordBatch::try_new(schema.clone(), columns).context(NewRecordBatchSnafu)
        })
    }
}

type PartReaders = Arc<Vec<OnceCell<ObjectReader>>>;

pub(crate) struct SamplesReader {
    tail_groups: Arc<Vec<metadata::PartTailIndex>>,
    store: ObjectStore,
    manifest: Arc<Manifest>,
    schema: SchemaRef,
    cache: Option<MetadataCache>,
    handle: FileHandle,
    parts: PartReaders,
    prefix: Arc<str>,
}
impl SamplesReader {
    pub(crate) async fn open_cached(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
        cache: Option<MetadataCache>,
    ) -> Result<Self> {
        let file = handle.meta_ref();
        require(file.valid_inventory(), "invalid sample tail inventory")?;
        let samples = samples_meta(&handle)?;
        let identity = MetadataIdentity::SamplesTails(handle.file_id());
        let prefix: Arc<str> = location::narthex_file_dir(region_dir, file.file_id).into();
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
        cache: Option<&MetadataCache>,
    ) -> Result<(SamplesDescriptor, PartReaders)> {
        let file = handle.meta_ref();
        let samples = samples_meta(&handle)?;
        let mut manifest: Option<Manifest> = None;
        let mut directories = Vec::with_capacity(samples.parts.len());
        let mut readers = Vec::with_capacity(samples.parts.len());
        let mut metrics = ColumnarReadMetrics::default();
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
                crate::cache::file_cache::FileType::Samples(Some(part_id)),
                &store,
                &path,
                part.file_size,
            )
            .await?;
            metrics.add_elapsed("samples_part_reader", started.elapsed());
            let started = Instant::now();
            let tail = reader
                .read(start..part.file_size)
                .await
                .context(OpenDalSnafu)?;
            metrics.add_elapsed("samples_part_footer_read", started.elapsed());
            require(
                tail.len() as u64 == tail_size,
                "truncated sample metadata tail",
            )?;
            let started = Instant::now();
            let (directory, descriptor) = metadata::decode_part_tail(&tail)?;
            let directory_len = directory.len();
            let mut descriptor: Manifest = serde_json::from_slice(descriptor)
                .map_err(|error| invalid(format!("invalid sample tail descriptor: {error}")))?;
            // Copies retain the immutable file ID and may change the owning region.
            require(
                descriptor.format == ArtifactFormat::ColumnarSamples
                    && descriptor.identity_encoding == IdentityEncoding::CURRENT_SAMPLES
                    && descriptor.source_file_id == file.file_id
                    && descriptor.generation == file.file_id,
                "sample tail descriptor identity mismatch",
            )?;
            require(
                descriptor.files.len() == 1
                    && descriptor.files[0].part_id == part_id
                    && descriptor.files[0].num_rows >= descriptor.files[0].num_blocks
                    && descriptor.files[0].num_blocks > 0
                    && descriptor.files[0].min_timestamp <= descriptor.files[0].max_timestamp,
                "sample tail part inventory mismatch",
            )?;
            let expected = &descriptor.files[0];
            let directory =
                metadata::PartTailIndex::new(tail.slice(..directory_len), start, expected)?;
            let first = expected.first;
            if let Some(manifest) = &mut manifest {
                require(
                    manifest.layout == descriptor.layout
                        && manifest.timestamp == descriptor.timestamp
                        && manifest.fields == descriptor.fields
                        && manifest
                            .files
                            .last()
                            .is_some_and(|previous| previous.last <= first),
                    "inconsistent sample part tails",
                )?;
                manifest.files.append(&mut descriptor.files);
            } else {
                descriptor.validate_schema()?;
                manifest = Some(descriptor);
            }
            directories.push(directory);
            readers.push(OnceCell::new_with(Some(reader)));
            metrics.add_elapsed("samples_part_index_decode", started.elapsed());
        }
        let manifest = manifest.ok_or_else(|| invalid("missing sample part tail"))?;
        Ok((
            SamplesDescriptor {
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
    fn sample_discovery_cache(
        &self,
        table_id: Option<u32>,
        predicates: Vec<(u32, Box<str>)>,
    ) -> Option<SampleDiscoveryCache> {
        self.cache.as_ref()?.sample_discovery(
            self.handle.file_id(),
            self.manifest.generation,
            table_id,
            predicates,
        )
    }

    fn supports_page_batches(&self) -> bool {
        self.manifest.layout == SamplesLayout::ArrowIpc
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn read(
        &self,
        request: SamplesReadRequest,
    ) -> Result<BoxStream<'static, Result<SamplesBatch>>> {
        Ok(Box::pin(self.read_for_merge(request, false)?.and_then(
            |output| async move {
                match output {
                    MergeSamples::Batch(batch) => Ok(batch),
                    MergeSamples::FloatPut { .. } | MergeSamples::Key(_) => {
                        Err(invalid("expected Arrow samples"))
                    }
                }
            },
        )))
    }

    fn read_for_merge(
        &self,
        request: SamplesReadRequest,
        allow_float_put: bool,
    ) -> Result<BoxStream<'static, Result<MergeSamples>>> {
        self.read_selected::<false>(request, allow_float_put)
    }

    fn read_series_keys(
        &self,
        table_id: Option<u32>,
        memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> Result<BoxStream<'static, Result<ExactSeriesKey>>> {
        let stream = self.read_selected::<true>(
            SamplesReadRequest {
                table_id,
                memory_pool,
                ..Default::default()
            },
            false,
        )?;
        Ok(Box::pin(stream.and_then(|item| async move {
            match item {
                MergeSamples::Key(key) => Ok(key),
                _ => Err(invalid("expected a series discovery key")),
            }
        })))
    }
}

impl SamplesReader {
    fn read_selected<const KEYS_ONLY: bool>(
        &self,
        request: SamplesReadRequest,
        allow_float_put: bool,
    ) -> Result<BoxStream<'static, Result<MergeSamples>>> {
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
        let empty = request
            .keys
            .as_ref()
            .is_some_and(|keys| keys.ids().is_empty())
            || request.start.zip(request.end).is_some_and(|(a, b)| a == b);
        let complete = request.keys.is_none()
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
        if manifest.layout == SamplesLayout::ArrowIpc {
            let disk_schema = ipc_pages::disk_schema(&schema);
            let page_schema = request
                .page_batches
                .then(|| ipc_pages::flat_page_schema(&projected));
            return Ok(Box::pin(async_stream::try_stream! {
                if empty { return; }
                let ids = request.keys.as_deref().map(SampleKeySelection::ids);
                let samples = samples_meta(&handle)?;
                let mut decoder = ipc_pages::Decoder::default();
                let consumer = |name| {
                    request.memory_pool.as_ref().map(|pool| MemoryConsumer::new(name).register(pool))
                };
                let mut metrics = ColumnarReadMetrics::default();
                for part in &manifest.files {
                    let bounds = Bounds { first: part.first, last: part.last, min: part.min_timestamp, max: part.max_timestamp };
                    if !matches(bounds, &request, ids) { continue; }
                    let path = location::narthex_part_path(&prefix, part.part_id as usize, "samples");
                    let reader = parts[part.part_id as usize].get_or_try_init(|| async {
                        let part_open_started = Instant::now();
                        let result =
                        ObjectReader::open(cache.as_ref(), Some(&handle), crate::cache::file_cache::FileType::Samples(Some(part.part_id)), &store, &path, samples.parts[part.part_id as usize].file_size).await;
                        metrics.add_elapsed("samples_part_reader", part_open_started.elapsed());
                        result
                    }).await?;
                    let reader = reader.clone().with_refill();
                    let object = MetadataPart { samples_location: Some((handle.region_id(), prefix.clone())), generation: manifest.generation, part_id: part.part_id };
                    let descriptor = part.clone();
                    let point = ids.filter(|ids| ids.len() == 1).and_then(|ids| ids.first()).copied();
                    let groups = if let Some(id) = point {
                        Arc::new(tail_groups[part.part_id as usize].point(id)?)
                    } else {
                        let tail_groups = tail_groups.clone();
                        metadata_cache::load(
                            cache.as_ref(), MetadataIdentity::SamplesDirectory(object.clone()),
                            |groups: &Vec<metadata::Group>| groups.capacity() * std::mem::size_of::<metadata::Group>(),
                            move || async move { tail_groups[descriptor.part_id as usize].all(&descriptor) },
                        ).await?
                    };
                    // A full sample scan can stream adjacent groups with one bounded read.
                    // Keys-only discovery leaves samples on disk and uses group-local ranges.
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
                                    let bytes = reader.read(start..end).await.context(OpenDalSnafu)?;
                                    require(bytes.len() as u64 == end - start, "truncated IPC group window")?;
                                    ipc_pages::record_group_io(&mut metrics, bytes.len(), started);
                                    *metrics.counts.entry("payload_reads").or_default() += 1;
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
                        let directory_cache = cache.as_ref().map(|cache| (cache, &object));
                        for item in decoder.read_group::<KEYS_ONLY>(&reader, group, directory_cache, prefetched, &request, ids, &projection, projected.clone(), disk_schema.clone(), page_schema.as_ref(), &mut metrics, reservation.as_ref()).await? {
                            yield item;
                        }
                    }
                }
            }));
        }
        Ok(Box::pin(async_stream::try_stream! {
            let mut metrics = ColumnarReadMetrics::default();
            if empty { return; }
            let payload_projection = PayloadProjection::new(&projection, &manifest.fields);
            let allow_float_put = allow_float_put && matches!(manifest.timestamp.unit, TimestampUnit::Millisecond);
            let ids = request.keys.as_deref().map(SampleKeySelection::ids);
            let samples = samples_meta(&handle)?;
            // The stream reuses its output and read buffers. Only the synchronous decoder
            // uses the current worker's Zstd context, so waiting for I/O never pins it.
            let mut decoder = codec::PayloadDecoder::default();
            let mut scratch = ReadScratch::for_stream();
            // Each yielded block owns its charge under the stream's shared registration.
            let buffers_reservation = request.memory_pool.as_ref()
                .map(|pool| MemoryConsumer::new("ColumnarSamplesBuffers").register(pool));
            // Traversal state: the last block this stream visited, whatever it selected, and
            // whether it is the block immediately before the next one in the artifact.
            let mut previous: Option<BlockOrder> = None;
            let mut adjacent = true;
            let mut selected_indices = [0; metadata::MAX_LEAF_BLOCKS];
            // Key references are ordered within a group. Only the last loaded key can recur;
            // keep it across pruned blocks and group boundaries to check exact-key ordering.
            let mut loaded: Option<(BlockOrder, SelectedKey)> = None;
            let key_reservation = request.memory_pool.as_ref()
                .map(|pool| MemoryConsumer::new("ColumnarSamplesCurrentKey").register(pool));
            let mut group_id = 0u64;
            for part in &manifest.files {
                let bounds = Bounds { first: part.first, last: part.last, min: part.min_timestamp, max: part.max_timestamp };
                if !matches(bounds, &request, ids) { adjacent = false; continue; }
                let path = location::narthex_part_path(&prefix, part.part_id as usize, "samples");
                // One lazy reader per accessed part, shared across this query's streams.
                let reader = parts[part.part_id as usize].get_or_try_init(|| async {
                    ObjectReader::open(cache.as_ref(), Some(&handle), crate::cache::file_cache::FileType::Samples(Some(part.part_id)), &store, &path, samples.parts[part.part_id as usize].file_size).await
                }).await?;
                let object = MetadataPart { samples_location: Some((handle.region_id(), prefix.clone())), generation: manifest.generation, part_id: part.part_id };
                let metadata_started = Instant::now();
                let directories = tail_groups.clone();
                let descriptor = part.clone();
                let groups = metadata_cache::load(
                    cache.as_ref(), MetadataIdentity::SamplesDirectory(object.clone()),
                    |groups: &Vec<metadata::Group>| groups.capacity() * std::mem::size_of::<metadata::Group>(),
                    move || async move { directories[descriptor.part_id as usize].all(&descriptor) },
                ).await?;
                metrics.add_elapsed("columnar_metadata_wall", metadata_started.elapsed());
                for group in groups.iter() {
                    group_id = group_id.checked_add(1).ok_or_else(|| invalid("too many sample groups"))?;
                    if !matches(group.root.bounds, &request, ids) { adjacent = false; continue; }
                    let metadata_started = Instant::now();

                    let payload = PartArea::new(reader.clone(), cache.clone(), object.clone(), group.start..group.payload_end);
                    let keys = PartArea::new(reader.clone(), cache.clone(), object.clone(), group.payload_end..group.key_end);
                    let root = load_metadata_page(cache.as_ref(), reader, object.clone(), &group.root, group.depth, group.areas(), &manifest).await?;
                    metrics.add_elapsed("columnar_metadata_wall", metadata_started.elapsed());
                    let (mut active, children) = match root.as_ref() { Page::Leaf(_) => (Some(root.clone()), Vec::new()), Page::Internal(children) => (None, children.clone()) };
                    let mut children = children.into_iter(); let mut row_count = 0u64; let mut block_count = 0u64;
                    let mut payload_position = group.start;
                    let frame_reservation = request.memory_pool.as_ref()
                        .map(|pool| MemoryConsumer::new("ColumnarSamplesKeyFrames").register(pool));
                    let mut frames = GroupKeyReader {
                        selection: GroupKeySelection::new(
                            request.keys.as_deref().map(SampleKeySelection::keys),
                            group.blocks > 1,
                        ),
                        ..Default::default()
                    };
                    loop {
                        let page = if let Some(page) = active.take() { page } else {
                            let Some(child) = children.next() else { break; };
                            if !matches(child.bounds, &request, ids) { adjacent = false; continue; }
                            let started = Instant::now();
                            let page = load_metadata_page(cache.as_ref(), reader, object.clone(), &child, 1, group.areas(), &manifest).await?;
                            metrics.add_elapsed("columnar_metadata_wall", started.elapsed());
                            page
                        };
                        let blocks = match page.as_ref() { Page::Leaf(blocks) => blocks, Page::Internal(_) => Err(unsupported("internal child in sample depth-two tree"))? };
                        payload_position = leaf_payload_end(blocks, payload_position)?;
                        // Page::decode checked adjacent descriptors within the leaf.
                        let first = blocks.first().ok_or_else(|| invalid("empty sample leaf"))?;
                        let first_order = first.order(group_id);
                        if let Some(prior) = &previous {
                            if prior.group() == group_id {
                                prior.precedes(&first_order, adjacent)?;
                            } else {
                                // Key references belong to their own groups. Compare exact
                                // key bytes below when the request loads them.
                                require(prior.id() <= first_order.id(), "unordered sample series keys")?;
                            }
                        } else if complete {
                            require(first.ordinal == 0, "initial sample ordinal is not zero")?;
                        }
                        if complete {
                            block_count += blocks.len() as u64;
                            row_count = blocks.iter().try_fold(row_count, |rows, block| {
                                rows.checked_add(u64::from(block.rows))
                                    .ok_or_else(|| invalid("samples row count overflow"))
                            })?;
                        }
                        let selected = select_leaf_blocks(blocks, &request, ids, &mut selected_indices);
                        let mut prefetched = PrefetchedBlocks::default();
                        for (selected_index, &block_index) in selected.iter().enumerate() {
                            let block_index = usize::from(block_index);
                            let block = &blocks[block_index];
                            let order = if block_index == 0 { first_order } else { block.order(group_id) };
                            let (owner, same_reference) = {
                                let prior = loaded.as_ref();
                                let same_reference = prior.is_some_and(|(prior, _)| {
                                    prior.group() == order.group() && prior.key() == block.key
                                });
                                let new_key = if same_reference {
                                    None
                                } else {
                                    let carried = prior
                                        .filter(|(prior, key)| {
                                            prior.group() != order.group()
                                                && key.exact.id() == block.id
                                                && key.exact.bytes().len() == block.key.length as usize
                                        })
                                        .map(|(_, key)| &key.exact);
                                    match frames.key_from_current_frame(
                                        group.payload_end, block.key, carried, key_reservation.as_ref(),
                                    )? {
                                        CachedKey::Hit(key) => key,
                                        CachedKey::Miss => frames.key(
                                            &keys, group, block, carried,
                                            frame_reservation.as_ref(), key_reservation.as_ref(), &mut metrics,
                                        ).await?,
                                    }
                                };
                                let key = new_key.as_ref()
                                    .or_else(|| prior.map(|(_, key)| key))
                                    .ok_or_else(|| invalid("missing sample key"))?;
                                require(
                                    key.exact.id() == block.id,
                                    "sample block series key disagrees with its identifier",
                                )?;
                                // A repeated reference within this leaf already passed the
                                // time and ordinal checks when the metadata page was decoded.
                                if let Some((prior, prior_key)) = prior
                                    && !(same_reference && selected_index != 0)
                                {
                                    let consecutive = match block_index.checked_sub(1) {
                                        Some(index) => blocks[index].order(group_id) == *prior,
                                        None => adjacent && previous.as_ref() == Some(prior),
                                    };
                                    let order_by_key = if same_reference {
                                        Ordering::Equal
                                    } else {
                                        key.exact.cmp(&prior_key.exact)
                                    };
                                    match order_by_key {
                                        Ordering::Less => Err(invalid("unordered sample exact series keys"))?,
                                        Ordering::Equal => prior.continues(&order, consecutive)?,
                                        Ordering::Greater if consecutive => {
                                            require(block.ordinal == 0, "first sample block has nonzero ordinal")?;
                                        }
                                        Ordering::Greater => {}
                                    }
                                }
                                let owner = key.selected;
                                if let Some(key) = new_key {
                                    if let Some((_, prior)) = loaded.replace((order, key))
                                        && let Some(reservation) = &key_reservation
                                    {
                                        reservation.shrink(retained_key_bytes(prior.exact.bytes().len() as u32));
                                    }
                                } else if let Some((previous, _)) = loaded.as_mut() {
                                    *previous = order;
                                }
                                (owner, same_reference)
                            };
                            if !owner {
                                continue;
                            }
                            if KEYS_ONLY {
                                // The loaded key remains charged until this stream moves to
                                // another reference. No sample payload or empty Arrow batch is needed.
                                if !same_reference {
                                    let (_, key) = loaded.as_ref()
                                        .ok_or_else(|| invalid("missing sample key"))?;
                                    yield MergeSamples::Key(key.exact.clone());
                                }
                                continue;
                            }
                            if block_index >= prefetched.end {
                                // Release the previous window before reserving the next one.
                                drop(std::mem::take(&mut prefetched));
                                prefetched = prefetch_blocks(&payload, blocks, &selected[selected_index..], &payload_projection, &request, allow_float_put, &mut metrics).await?;
                            }
                            metrics.dense_blocks.blocks += 1;
                            metrics.dense_blocks.decoded_rows += u64::from(block.rows);
                            let batch = read_block(&payload, block, prefetched.plan(block_index), &manifest, &request, allow_float_put, buffers_reservation.as_ref(), &projection, &payload_projection, projected.clone(), &mut prefetched, &mut scratch, &mut decoder, &mut metrics).await?;
                            // The block's payload slices are shared with the read-ahead window and
                            // the group cache, so they are dropped before the yield: the block's
                            // reservation is then the only charge alive with the batch.
                            scratch.release();
                            if let Some((batch, _reservation)) = batch {
                                // `read_block` reserves the key bytes the batch can retain
                                // after the group or selection is released.
                                let (_, key) = loaded.as_ref()
                                    .ok_or_else(|| invalid("missing sample key"))?;
                                let key = key.exact.clone();
                                metrics.dense_blocks.batches += 1;
                                let (rows, output) = match batch {
                                    DecodedBlock::Arrow(batch) => (batch.num_rows(), MergeSamples::Batch(SamplesBatch::Series { batch, key })),
                                    DecodedBlock::FloatPut(block) => (block.time.len(), MergeSamples::FloatPut { key, block }),
                                };
                                metrics.dense_blocks.output_rows += rows as u64;
                                yield output;
                            }
                        }
                        // Boundary checks use the last physical descriptor, even if the
                        // request selected no rows in this leaf.
                        previous = blocks.last().map(|block| block.order(group_id));
                        adjacent = true;
                    }
                    if complete { require(row_count == group.rows && block_count == group.blocks, "sample group totals mismatch")?; }
                }
            }
        }))
    }
}
/// Leaf decoding validates every payload and its order within that page. Only the boundary
/// against the previous visited page is unknown when reading a decoded leaf.
fn leaf_payload_end(blocks: &[Block], previous_end: u64) -> Result<u64> {
    let first = blocks
        .first()
        .and_then(|block| block.columns.first())
        .ok_or_else(|| invalid("missing initial sample payload"))?;
    require(
        first.payload.offset >= previous_end,
        "sample payload outside area",
    )?;
    let last = blocks
        .last()
        .and_then(|block| block.columns.last())
        .ok_or_else(|| invalid("missing final sample payload"))?;
    last.payload.end()
}

/// The decoded identity and its membership in the request's exact selection.
pub(super) struct SelectedKey {
    exact: ExactSeriesKey,
    selected: bool,
}

/// Account for the exact identity, key bytes, and allocator rounding.
fn retained_key_bytes(length: u32) -> usize {
    length as usize + std::mem::size_of::<SelectedKey>() + BUFFER_ALIGNMENT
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
struct GroupKeyReader<'a> {
    selection: GroupKeySelection<'a>,
    offsets: Vec<u64>,
    cached: Option<(usize, bytes::Bytes)>,
}

#[derive(Default)]
struct GroupKeySelection<'a> {
    keys: Option<&'a BTreeSet<ExactSeriesKey>>,
    ordered: bool,
    remaining: Option<btree_set::Range<'a, ExactSeriesKey>>,
}

impl<'a> GroupKeySelection<'a> {
    fn new(keys: Option<&'a BTreeSet<ExactSeriesKey>>, multiple_blocks: bool) -> Self {
        Self {
            keys,
            ordered: multiple_blocks && keys.is_some_and(|keys| keys.len() > 1),
            remaining: None,
        }
    }

    fn find(&mut self, bytes: &[u8]) -> Option<&'a ExactSeriesKey> {
        let keys = self.keys?;
        if self.ordered {
            if let Some(remaining) = self.remaining.as_mut() {
                if let Some(key) = remaining.next()
                    && key.bytes() == bytes
                {
                    return Some(key);
                }
                // A gap can skip any number of selected keys. Bound the cost of
                // seeking by using indexed lookups for the rest of the group.
                self.ordered = false;
                self.remaining = None;
            } else {
                let mut remaining =
                    keys.range::<[u8], _>((Bound::Included(bytes), Bound::Unbounded));
                let matched = remaining.next().filter(|key| key.bytes() == bytes);
                self.ordered = matched.is_some();
                self.remaining = matched.map(|_| remaining);
                return matched;
            }
        }
        keys.get(bytes)
    }

    fn reuse_or_decode_key(&mut self, bytes: &[u8]) -> Result<SelectedKey> {
        // A coarse match may be a TSID collision. Only a match on every stored key byte
        // establishes ownership when the request selected exact keys.
        if let Some(key) = self.find(bytes) {
            return Ok(SelectedKey {
                exact: key.clone(),
                selected: true,
            });
        }
        let exact = ExactSeriesKey::from_prevalidated_sparse_key(bytes)
            .ok_or_else(|| invalid("truncated sample key prefix"))?;
        Ok(SelectedKey {
            exact,
            selected: self.keys.is_none(),
        })
    }
}

enum CachedKey {
    Hit(Option<SelectedKey>),
    Miss,
}

impl GroupKeyReader<'_> {
    /// Uses the stream's current decoded key frame without polling the frame loader.
    fn key_from_current_frame(
        &mut self,
        key_start: u64,
        key: metadata::KeyRef,
        carried: Option<&ExactSeriesKey>,
        key_pool: Option<&MemoryReservation>,
    ) -> Result<CachedKey> {
        use super::key_pages::PAGE_BYTES;

        let Some((index, page)) = self.cached.as_ref() else {
            return Ok(CachedKey::Miss);
        };
        // Pages enter the cache only after their logical length is validated.
        // References outside this frame go through the general loader.
        let Some(position) = key.offset.checked_sub(key_start) else {
            return Ok(CachedKey::Miss);
        };
        if key.length == 0 || position / PAGE_BYTES as u64 != *index as u64 {
            return Ok(CachedKey::Miss);
        }
        let start = (position % PAGE_BYTES as u64) as usize;
        let Some(bytes) = start
            .checked_add(key.length as usize)
            .and_then(|end| page.get(start..end))
        else {
            return Ok(CachedKey::Miss);
        };
        if carried.is_some_and(|prior| prior.bytes() == bytes) {
            return Ok(CachedKey::Hit(None));
        }
        reserve_scan(key_pool, retained_key_bytes(key.length))?;
        Ok(CachedKey::Hit(Some(
            self.selection.reuse_or_decode_key(bytes)?,
        )))
    }

    async fn load_directory(
        &mut self,
        reader: &PartArea,
        group: &metadata::Group,
        pool: Option<&MemoryReservation>,
        metrics: &mut ColumnarReadMetrics,
    ) -> Result<()> {
        let logical = group.logical_key_end - group.payload_end;
        let count = logical.div_ceil(super::key_pages::PAGE_BYTES as u64);
        let bytes = count
            .checked_mul(4)
            .filter(|n| *n <= 8 * 1024 * 1024 && *n < group.key_end - group.payload_end)
            .ok_or_else(|| invalid("invalid key frame directory size"))?;
        reserve_scan(pool, (count as usize + 1) * 8 + bytes as usize)?;
        let range = group.payload_end..group.payload_end + bytes;
        let directory = fetch_ranges(reader, std::slice::from_ref(&range), pool, metrics)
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

    /// Loads a new exact key, or returns no replacement if the key matches the carried one.
    #[allow(clippy::too_many_arguments)]
    async fn key(
        &mut self,
        reader: &PartArea,
        group: &metadata::Group,
        block: &Block,
        carried: Option<&ExactSeriesKey>,
        frame_pool: Option<&MemoryReservation>,
        key_pool: Option<&MemoryReservation>,
        metrics: &mut ColumnarReadMetrics,
    ) -> Result<Option<SelectedKey>> {
        use super::key_pages::PAGE_BYTES;
        block.key.validate(group.keys())?;
        let mut position = block.key.offset - group.payload_end;
        let length = block.key.length as usize;
        let spans_frames = position % PAGE_BYTES as u64 + length as u64 > PAGE_BYTES as u64;
        let assembly_bytes = if spans_frames { length } else { 0 };
        let charge = retained_key_bytes(block.key.length) + assembly_bytes;
        if carried.is_none() {
            reserve_scan(key_pool, charge)?;
        }
        if self.offsets.is_empty() {
            self.load_directory(reader, group, frame_pool, metrics)
                .await?;
        }
        let mut assembled = Vec::new();
        let mut matching = carried;
        let mut consumed = 0;
        while consumed < length {
            let index = (position / PAGE_BYTES as u64) as usize;
            let within = (position % PAGE_BYTES as u64) as usize;
            if self.cached.as_ref().is_none_or(|(i, _)| *i != index) {
                if let Some((_, old)) = self.cached.take()
                    && let Some(pool) = frame_pool
                {
                    pool.shrink(old.len());
                }
                let range = self.offsets[index]..self.offsets[index + 1];
                let decoded =
                    (group.logical_key_end - group.payload_end - index as u64 * PAGE_BYTES as u64)
                        .min(PAGE_BYTES as u64) as usize;
                let stored = (range.end - range.start) as usize;
                reserve_scan(frame_pool, decoded)?;
                let page = if stored == decoded {
                    fetch_ranges(reader, std::slice::from_ref(&range), frame_pool, metrics)
                        .await?
                        .pop()
                        .ok_or_else(|| invalid("missing sample key frame"))?
                } else {
                    let load = async {
                        reserve_scan(frame_pool, stored)?;
                        let bytes =
                            fetch_ranges(reader, std::slice::from_ref(&range), frame_pool, metrics)
                                .await?
                                .pop()
                                .ok_or_else(|| invalid("missing sample key frame"))?;
                        let raw = zstd::bulk::decompress(&bytes, decoded)
                            .map_err(|e| invalid(format!("sample key decompression: {e}")))?;
                        require(raw.len() == decoded, "invalid decoded key frame length")?;
                        if let Some(pool) = frame_pool {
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
                reserve_scan(key_pool, charge)?;
                assembled.reserve_exact(assembly_bytes);
                assembled.extend_from_slice(&prior.bytes()[..consumed]);
                matching = None;
            }
            if matching.is_none() {
                if !spans_frames {
                    return self.selection.reuse_or_decode_key(slice).map(Some);
                }
                if consumed == 0 {
                    assembled.reserve_exact(assembly_bytes);
                }
                assembled.extend_from_slice(slice);
            }
            consumed += take;
            position += take as u64;
        }
        if matching.is_some() {
            return Ok(None);
        }
        let key = self.selection.reuse_or_decode_key(&assembled)?;
        if let Some(pool) = key_pool {
            pool.shrink(length);
        }
        Ok(Some(key))
    }
}

/// Bounds-only pruning. The loaded key decides exact selection.
fn matches(bounds: Bounds, request: &SamplesReadRequest, ids: Option<&[MetricSeriesId]>) -> bool {
    if request.start.is_some_and(|start| bounds.max < start)
        || request.end.is_some_and(|end| bounds.min >= end)
    {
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
/// Lists the physical positions that overlap this request. The decoded page size bounds
/// the output, so selection can use one stream-local buffer without a heap allocation.
fn select_leaf_blocks<'a>(
    blocks: &[Block],
    request: &SamplesReadRequest,
    ids: Option<&[MetricSeriesId]>,
    selected: &'a mut [u16; metadata::MAX_LEAF_BLOCKS],
) -> &'a [u16] {
    let mut count = 0;
    let mut record = |index: usize| {
        selected[count] = index as u16;
        count += 1;
    };
    let (Some(first), Some(last)) = (blocks.first(), blocks.last()) else {
        return &[];
    };
    let Some(ids) = ids else {
        let mut start = 0;
        let mut end = blocks.len();
        if let Some(table_id) = request.table_id {
            if table_id < first.id.table_id || table_id > last.id.table_id {
                return &[];
            }
            // Blocks are ordered by table and series ID within the leaf.
            if first.id.table_id < table_id {
                start = blocks.partition_point(|block| block.id.table_id < table_id);
            }
            if last.id.table_id > table_id {
                end =
                    start + blocks[start..].partition_point(|block| block.id.table_id == table_id);
            }
        }
        for (index, block) in (start..end).zip(&blocks[start..end]) {
            if !request.start.is_some_and(|start| block.max < start)
                && !request.end.is_some_and(|end| block.min >= end)
            {
                record(index);
            }
        }
        return &selected[..count];
    };
    let mut lower = first.id;
    let mut upper = last.id;
    if let Some(table_id) = request.table_id {
        lower = lower.max(MetricSeriesId { table_id, tsid: 0 });
        upper = upper.min(MetricSeriesId {
            table_id,
            tsid: u64::MAX,
        });
    }
    if lower > upper {
        return &[];
    }
    let mut position = 0;
    let start = ids.partition_point(|id| *id < lower);
    for &id in ids[start..].iter().take_while(|&&id| id <= upper) {
        // Advance linearly for nearby IDs. Seek across larger nonmatching spans.
        for _ in 0..4 {
            if blocks.get(position).is_none_or(|block| block.id >= id) {
                break;
            }
            position += 1;
        }
        if blocks.get(position).is_some_and(|block| block.id < id) {
            position += blocks[position..].partition_point(|block| block.id < id);
        }
        while let Some(block) = blocks.get(position) {
            if block.id != id {
                break;
            }
            if !request.start.is_some_and(|start| block.max < start)
                && !request.end.is_some_and(|end| block.min >= end)
            {
                record(position);
            }
            position += 1;
        }
    }
    &selected[..count]
}

/// Reuses validated immutable metadata; traversal remains local to each stream.
async fn load_metadata_page(
    cache: Option<&MetadataCache>,
    reader: &ObjectReader,
    part: MetadataPart,
    reference: &PageReference,
    depth: u32,
    areas: Areas,
    manifest: &Arc<Manifest>,
) -> Result<Arc<Page>> {
    let reader = reader.clone();
    let reference = *reference;
    let manifest = manifest.clone();
    metadata_cache::load(
        cache,
        MetadataIdentity::SamplesPage {
            part,
            reference,
            depth,
        },
        Page::retained_size,
        move || async move {
            if reference.payload.encoding != 1 {
                return Err(unsupported("sample metadata codec"));
            }
            let bytes = reader
                .read(reference.payload.offset..reference.payload.end()?)
                .await
                .context(OpenDalSnafu)?;
            Page::decode(
                &reference.payload.unpack(&bytes)?,
                &reference,
                depth,
                areas,
                &manifest,
            )
        },
    )
    .await
}
/// Looks up a column's stored bytes in payload offset order.
fn payload_buffer(buffers: &[(u64, bytes::Bytes)], offset: u64) -> Option<&bytes::Bytes> {
    let index = buffers
        .binary_search_by_key(&offset, |entry| entry.0)
        .ok()?;
    Some(&buffers[index].1)
}

/// Finds a payload whose position is known from the reader projection.
fn payload_buffer_at(
    buffers: &[(u64, bytes::Bytes)],
    position: usize,
    offset: u64,
) -> Option<&bytes::Bytes> {
    let (actual_offset, bytes) = buffers.get(position)?;
    (*actual_offset == offset).then_some(bytes)
}

/// Reads a projected column, using its position when the projection fixes it.
fn load_column_chunk<'a>(
    buffers: &'a [(u64, bytes::Bytes)],
    column: &Column,
    position: Option<usize>,
    decoder: &'a mut codec::PayloadDecoder,
) -> Result<&'a [u8]> {
    let allowed = match column.role {
        1 => matches!(column.payload.encoding, 1 | 2),
        2 => matches!(column.payload.encoding, 3 | 4),
        3 => matches!(column.payload.encoding, 6 | 7),
        4 => matches!(
            column.payload.encoding,
            FLOAT64_ENCODING | histogram::ENCODING | SHUFFLED_FLOAT64_ENCODING
        ),
        _ => false,
    };
    if !allowed {
        return Err(unsupported("samples column encoding"));
    }
    let bytes = match position {
        Some(position) => payload_buffer_at(buffers, position, column.payload.offset),
        None => payload_buffer(buffers, column.payload.offset),
    }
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
    /// Ranges still missing from read-ahead.
    io_ranges: Vec<Range<u64>>,
    /// This block's payload slices, sorted by stored offset.
    buffers: Vec<(u64, bytes::Bytes)>,
    /// Physical column indices paired with their output position, sorted once per stream.
    sorted: Vec<(usize, usize)>,
    /// Projected arrays in the batch's output order, emptied by each successful decode.
    arrays: Vec<Option<ArrayRef>>,
}

impl ReadScratch {
    /// Builds the one scratch a stream empties and reuses for every block it decodes. Reuse
    /// leaves no other trace outside the stream, so a test counts the constructions.
    fn for_stream() -> Self {
        #[cfg(test)]
        SCRATCHES_BUILT.with(|built| built.set(built.get() + 1));
        Self::default()
    }

    /// Clears per-block payload slices and ranges, keeping the scratch allocations.
    ///
    /// Drop the payload slices before yielding the batch.
    fn release(&mut self) {
        self.ranges.clear();
        self.io_ranges.clear();
        self.buffers.clear();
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

enum PayloadFields {
    None,
    One { index: usize, float_put: bool },
    Many(Vec<u32>),
}

struct PayloadProjection<'a> {
    time: bool,
    sequence: bool,
    operation: bool,
    manifest_fields: &'a [ValueColumn],
    fields: PayloadFields,
}

impl<'a> PayloadProjection<'a> {
    fn new(projection: &[usize], manifest_fields: &'a [ValueColumn]) -> Self {
        let time = projection.contains(&2);
        let sequence = projection.contains(&3);
        let operation = projection.contains(&4);
        let mut selected = projection.iter().filter_map(|&physical| {
            let index = physical.checked_sub(5)?;
            manifest_fields.get(index).map(|field| (index, field))
        });
        let fields = match (selected.next(), selected.next()) {
            (Some((index, field)), None) => PayloadFields::One {
                index,
                float_put: time && sequence && operation && !field.is_histogram(),
            },
            (Some((_, first)), Some((_, second))) => {
                let mut ids = vec![first.column_id, second.column_id];
                ids.extend(selected.map(|(_, field)| field.column_id));
                ids.sort_unstable();
                PayloadFields::Many(ids)
            }
            _ => PayloadFields::None,
        };
        Self {
            time,
            sequence,
            operation,
            manifest_fields,
            fields,
        }
    }
}

/// A typed Put block cannot need its sequence when no other source can tie its time range.
/// Decoding still verifies the operation and that the timestamps are strictly increasing.
fn can_omit_sequence(
    block: &Block,
    projection: &PayloadProjection<'_>,
    request: &SamplesReadRequest,
    allow_float_put: bool,
) -> bool {
    allow_float_put
        && matches!(
            projection.fields,
            PayloadFields::One {
                float_put: true,
                ..
            }
        )
        && block.columns[2].payload.encoding == 6
        && request
            .sequence_ties
            .as_ref()
            .is_some_and(|ties| !ties.may_tie(block.min, block.max))
}

/// Appends the projected ranges and returns the payload portion of the block's read charge.
/// An omitted sequence is still charged because the Arrow fallback can fetch it later.
fn plan_block_payload(
    block: &Block,
    projection: &PayloadProjection<'_>,
    needs_time: bool,
    omit_sequence: bool,
    ranges: &mut Vec<Range<u64>>,
) -> Result<usize> {
    let first_range = ranges.len();
    let mut stored = 0u64;
    let mut decoded = 0usize;
    let mut coalesced = CoalescedReadSize::default();
    let mut append = |column: &Column, fetch: bool| -> Result<()> {
        let range = column.payload.offset..column.payload.end()?;
        coalesced.push(&range);
        if fetch {
            ranges.push(range);
        }
        stored += u64::from(column.payload.stored);
        decoded += column.payload.decoded as usize;
        Ok(())
    };
    // Leaf validation fixes the first three positions and preserves manifest field order.
    let (mandatory, fields) = block.columns.split_at(3);
    for (index, (column, required)) in mandatory
        .iter()
        .zip([needs_time, projection.sequence, projection.operation])
        .enumerate()
    {
        if required {
            append(column, !omit_sequence || index != 1)?;
        }
    }
    match &projection.fields {
        PayloadFields::None => {}
        PayloadFields::One { index, .. } => {
            if let Some(column) = block.field_column(*index, projection.manifest_fields) {
                append(column, true)?;
            }
        }
        PayloadFields::Many(ids) => {
            for column in fields {
                if ids.binary_search(&column.id).is_ok() {
                    append(column, true)?;
                }
            }
        }
    }
    Ok(2 * (coalesced.bytes - stored) as usize
        + stored as usize
        + decoded
        + (ranges.len() - first_range + usize::from(omit_sequence)) * 128)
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
    metrics: &mut ColumnarReadMetrics,
) -> Result<Option<(DecodedBlock, Option<MemoryReservation>)>> {
    let clips_start = request.start.is_some_and(|start| start > block.min);
    let clips_end = request.end.is_some_and(|end| end <= block.max);
    let boundary = clips_start || clips_end;
    // An overlapping block clipped on only one side has an endpoint in the query window.
    // When both sides are clipped, the window could fall entirely between samples.
    let timestamps_first = clips_start && clips_end;
    let needs_time = boundary || payload_projection.time;
    let reservation = buffers_reservation.map(MemoryReservation::new_empty);
    // Stored buffers, decompression, typed values, selection, and Arrow output coexist.
    // Reserve before any payload I/O/allocation. The reservation survives the yield.
    scratch.ranges.clear();
    let omit_sequence = prepared.as_ref().map_or_else(
        || can_omit_sequence(block, payload_projection, request, allow_float_put),
        |prepared| prepared.omit_sequence,
    );
    let payload_bytes = match &prepared {
        Some(prepared) => prepared.payload_bytes,
        None => plan_block_payload(
            block,
            payload_projection,
            needs_time,
            omit_sequence,
            &mut scratch.ranges,
        )?,
    };
    // The block's exact key is returned with the batch, once per block rather than once per
    // row, so it costs one key regardless of how many rows the block holds. Time pruning
    // cannot add output rows, so no per-row term is needed for identity at all.
    let key_bytes =
        std::mem::size_of::<ExactSeriesKey>() + block.key.length as usize + BUFFER_ALIGNMENT;
    let sequence_payload = block.columns[1].payload;
    let retained_sequence = if allow_float_put
        && !omit_sequence
        && request.defer_sequences
        && sequence_payload.encoding == 4
        && sequence_payload.compression == 1
    {
        sequence_payload.stored as usize
            + std::mem::size_of::<DeferredPutSequence>()
            + 3 * BUFFER_ALIGNMENT
    } else {
        0
    };
    let bytes = payload_bytes
        + retained_sequence
        + block.rows as usize * (32 * (projection.len() + 1) + std::mem::size_of::<usize>())
        + key_bytes
        // Each projected column also retains one array header and one allocation rounded up to
        // the allocator's granularity, which the per-row bytes above do not cover. A block with
        // one row and an empty projection selects no payload column at all, so this is the only
        // term that keeps its array accounted for.
        + projection.len() * (ARRAY_HEADER_BYTES + BUFFER_ALIGNMENT);
    if let Some(reservation) = &reservation {
        let mut result = reservation.try_grow(bytes);
        if result.is_err() && (!prefetched.buffers.is_empty() || !prefetched.plans.is_empty()) {
            release_read_ahead(prefetched, &mut scratch.buffers);
            if prepared.take().is_some() {
                plan_block_payload(
                    block,
                    payload_projection,
                    needs_time,
                    omit_sequence,
                    &mut scratch.ranges,
                )?;
            }
            result = reservation.try_grow(bytes);
        }
        result.context(crate::error::ScanMemoryExhaustedSnafu)?;
    }
    // The previous block's slices were released. The selected columns are in offset order.
    scratch.buffers.clear();
    if let Some(prepared) = prepared {
        prefetched.take_block(prepared.ranges, &mut scratch.buffers);
    } else {
        for range in &scratch.ranges {
            if let Some(bytes) = prefetched.take(range.start) {
                scratch.buffers.push((range.start, bytes));
            }
        }
    }
    if scratch.buffers.len() < scratch.ranges.len() {
        let initial_ranges = if timestamps_first {
            // The first column of a validated block holds timestamps.
            &scratch.ranges[..1]
        } else {
            &scratch.ranges
        };
        fetch_missing_columns(
            reader,
            initial_ranges,
            &mut scratch.io_ranges,
            &mut scratch.buffers,
            reservation.as_ref(),
            metrics,
        )
        .await?;
    }
    let mut decode_started = Instant::now();
    let rows = block.rows as usize;
    let mut selected = 0..rows;
    let mut times = None;
    if needs_time {
        // When requested, timestamps are the first payload in both full and partial reads.
        let column = &block.columns[0];
        let payload = load_column_chunk(&scratch.buffers, column, Some(0), decoder)?;
        let values = if column.payload.encoding == 1 {
            SampleTimestamps::Regular(codec::decode_regular_time(payload, rows)?)
        } else {
            let decoded = codec::decode_numbers(payload, column.payload.encoding, rows)?;
            SampleTimestamps::Explicit(ScalarBuffer::from(Buffer::from_vec(decoded)))
        };
        let timestamps = values.view();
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
            metrics.dense_blocks.record_decode(decode_started.elapsed());
            return Ok(None);
        }
        times = Some(values);
    }
    if timestamps_first && scratch.buffers.len() < scratch.ranges.len() {
        // Split the timer only when the timestamp probe requires another payload fetch.
        metrics.dense_blocks.record_decode(decode_started.elapsed());
        decoder.release_output();
        fetch_missing_columns(
            reader,
            &scratch.ranges[1..],
            &mut scratch.io_ranges,
            &mut scratch.buffers,
            reservation.as_ref(),
            metrics,
        )
        .await?;
        decode_started = Instant::now();
    }
    if allow_float_put
        && times
            .as_ref()
            .is_some_and(|time| time.view().strictly_increasing(0..rows))
        && block.columns[2].payload.encoding == 6
        && let PayloadFields::One {
            index: field_index,
            float_put: true,
        } = payload_projection.fields
        && let Some(value) = block.field_column(field_index, &manifest.fields)
        && value.nulls == 0
        && matches!(
            value.payload.encoding,
            FLOAT64_ENCODING | SHUFFLED_FLOAT64_ENCODING
        )
    {
        // The projected payloads preserve column order even when the sequence was omitted.
        let sequence_shift = usize::from(omit_sequence);
        let operation = load_column_chunk(
            &scratch.buffers,
            &block.columns[2],
            Some(2 - sequence_shift),
            decoder,
        )?;
        require(
            operation.len() == 1 && operation[0] <= 1,
            "invalid constant sample operation",
        )?;
        if operation[0] == api::v1::OpType::Put as u8 {
            let time = times.ok_or_else(|| invalid("missing decoded sample time"))?;
            let start = selected.start;
            let len = selected.len();
            let sequence_column = &block.columns[1];
            let sequence = if omit_sequence
                || request.sequence_ties.as_ref().is_some_and(|ties| {
                    let timestamps = time.view();
                    !ties.may_tie(
                        timestamps.timestamp(start),
                        timestamps.timestamp(selected.end - 1),
                    )
                }) {
                metrics.dense_blocks.float_put_sequences_elided += 1;
                metrics.dense_blocks.float_put_sequence_ranges_omitted += u64::from(omit_sequence);
                PutSequence::Constant(0)
            } else if retained_sequence != 0 {
                metrics.dense_blocks.float_put_sequences_deferred += 1;
                let payload = sequence_column.payload;
                let bytes = payload_buffer_at(&scratch.buffers, 1, payload.offset)
                    .ok_or_else(|| invalid("missing prefetched sample column"))?;
                // Retaining a slice would pin the entire shared read-ahead allocation.
                let bytes = bytes::Bytes::copy_from_slice(bytes);
                let reserved_bytes = retained_sequence
                    + payload.decoded as usize
                    + rows * std::mem::size_of::<u64>();
                PutSequence::Deferred(Arc::new(DeferredPutSequence::new(
                    reserved_bytes,
                    move || {
                        let mut decoder = codec::PayloadDecoder::default();
                        let sequence = payload.unpack_with_decoder(&bytes, &mut decoder)?;
                        let values = codec::decode_numbers(sequence, payload.encoding, rows)?;
                        Ok(ScalarBuffer::from(values).slice(start, len))
                    },
                )))
            } else {
                let column = sequence_column;
                let sequence = load_column_chunk(&scratch.buffers, column, Some(1), decoder)?;
                if column.payload.encoding == 3 {
                    PutSequence::Constant(u64::from_le_bytes(
                        sequence
                            .try_into()
                            .map_err(|_| invalid("invalid constant sample sequence"))?,
                    ))
                } else {
                    let values = codec::decode_numbers(sequence, column.payload.encoding, rows)?;
                    PutSequence::PerRow(ScalarBuffer::from(values).slice(start, len))
                }
            };
            let payload =
                load_column_chunk(&scratch.buffers, value, Some(3 - sequence_shift), decoder)?;
            let values = decode_nonnull_float_column(
                payload,
                value.payload.encoding,
                rows,
                selected.clone(),
            )?;
            let time = time.slice(selected);
            metrics.dense_blocks.float_put_blocks += 1;
            metrics.dense_blocks.record_decode(decode_started.elapsed());
            return Ok(Some((
                DecodedBlock::FloatPut(FloatPutBlock {
                    time,
                    values,
                    sequence,
                }),
                reservation,
            )));
        }
    }
    if omit_sequence {
        // A delete, repeated timestamp, or unsupported value shape needs the Arrow path.
        // Its original reservation already includes the sequence payload and decoded values.
        metrics.dense_blocks.record_decode(decode_started.elapsed());
        decoder.release_output();
        let range = sequence_payload.offset..sequence_payload.end()?;
        fetch_missing_columns(
            reader,
            std::slice::from_ref(&range),
            &mut scratch.io_ranges,
            &mut scratch.buffers,
            reservation.as_ref(),
            metrics,
        )
        .await?;
        decode_started = Instant::now();
    }
    // The stream's projection is fixed. Prepare the order on the first Arrow block.
    if scratch.sorted.is_empty() {
        scratch.sorted.extend(
            projection
                .iter()
                .copied()
                .enumerate()
                .map(|(output, physical)| (physical, output)),
        );
        scratch.sorted.sort_unstable();
        scratch.arrays.resize_with(projection.len(), || None);
    }
    // The exact key column is never projected: it is returned with the batch instead,
    // so a block of any row count carries one key in total.
    for &(index, output_index) in &scratch.sorted {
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
                            manifest.timestamp.unit,
                        ),
                        SampleTimeView::Regular(time) => {
                            timestamp_array(time.iter(selected.clone()), manifest.timestamp.unit)
                        }
                    }
                }
                3 => {
                    let column = &block.columns[1];
                    let values = codec::decode_numbers(
                        load_column_chunk(&scratch.buffers, column, None, decoder)?,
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
                    Arc::new(UInt64Array::new(
                        ScalarBuffer::from(values).slice(selected.start, selected.len()),
                        None,
                    ))
                }
                4 => {
                    let column = &block.columns[2];
                    let values = codec::decode_operations(
                        load_column_chunk(&scratch.buffers, column, None, decoder)?,
                        column.payload.encoding,
                        block.rows as usize,
                    )?;
                    // Sorted timestamps and half-open time clipping leave a contiguous slice.
                    Arc::new(values.slice(selected.start, selected.len()))
                }
                field => {
                    let field_index = field - 5;
                    let field = manifest
                        .fields
                        .get(field_index)
                        .ok_or_else(|| invalid("unknown sample field"))?;
                    let column = block.field_column(field_index, &manifest.fields);
                    if field.is_histogram() {
                        let data_type = schema.field(output_index).data_type();
                        match column {
                            Some(column) => {
                                let mut bytes =
                                    load_column_chunk(&scratch.buffers, column, None, decoder)?;
                                // Decoded histograms outgrow their chunk by far more than the
                                // per-row terms reserved above, so their values are charged
                                // from the chunk's own counts before they are built.
                                if let Some(reservation) = &reservation {
                                    let decoded =
                                        histogram::decoded_bytes(bytes, block.rows as usize)?;
                                    if reservation.try_grow(decoded).is_err() {
                                        release_read_ahead(prefetched, &mut scratch.buffers);
                                        reservation
                                            .try_grow(decoded)
                                            .context(crate::error::ScanMemoryExhaustedSnafu)?;
                                        // The release replaced the slices `bytes` borrowed.
                                        bytes = load_column_chunk(
                                            &scratch.buffers,
                                            column,
                                            None,
                                            decoder,
                                        )?;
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
                        decode_float_column(
                            load_column_chunk(&scratch.buffers, column, None, decoder)?,
                            column.payload.encoding,
                            block.rows as usize,
                            column.nulls,
                            selected.clone(),
                        )?
                    } else {
                        Arc::new(Float64Array::from(vec![None::<f64>; selected.len()]))
                    }
                }
            }
        };
        scratch.arrays[output_index] = Some(array);
    }
    let output = scratch
        .arrays
        .iter_mut()
        .map(|array| {
            array
                .take()
                .ok_or_else(|| invalid("missing sample projected column"))
        })
        .collect::<Result<Vec<_>>>()?;
    let batch = RecordBatch::try_new_with_options(
        schema,
        output,
        &RecordBatchOptions::new().with_row_count(Some(selected.len())),
    )
    .context(NewRecordBatchSnafu)?;
    metrics.dense_blocks.record_decode(decode_started.elapsed());
    Ok(Some((DecodedBlock::Arrow(batch), reservation)))
}

/// Fetch selected ranges with bounded gap coalescing and shared-buffer slices.
/// The read window and scan reservation bound retained buffers;
/// OpenDAL bounds concurrency to 8.
async fn fetch_missing_columns(
    reader: &PartArea,
    ranges: &[Range<u64>],
    missing: &mut Vec<Range<u64>>,
    buffers: &mut Vec<(u64, bytes::Bytes)>,
    reservation: Option<&MemoryReservation>,
    metrics: &mut ColumnarReadMetrics,
) -> Result<()> {
    missing.clear();
    missing.extend(
        ranges
            .iter()
            .filter(|range| payload_buffer(buffers, range.start).is_none())
            .cloned(),
    );
    let Some(first) = missing.first() else {
        return Ok(());
    };
    // A boundary block normally appends columns after its separately fetched timestamps.
    // Put the rare partial prefetch back in order if it carried any later column.
    let needs_sort = buffers.last().is_some_and(|entry| entry.0 > first.start);
    let fetched = fetch_ranges(reader, missing, reservation, metrics).await?;
    buffers.extend(missing.iter().map(|range| range.start).zip(fetched));
    if needs_sort {
        buffers.sort_unstable_by_key(|entry| entry.0);
    }
    Ok(())
}

/// Fetches nearby ranges in bounded merged reads.
async fn fetch_ranges(
    reader: &PartArea,
    ranges: &[std::ops::Range<u64>],
    reservation: Option<&MemoryReservation>,
    metrics: &mut ColumnarReadMetrics,
) -> Result<Vec<bytes::Bytes>> {
    *metrics.counts.entry("column_ranges").or_default() += ranges.len() as u64;
    *metrics.bytes.entry("requested").or_default() +=
        ranges.iter().map(|r| r.end - r.start).sum::<u64>();
    if ranges.is_empty() {
        return Ok(Vec::new());
    }

    // Count vector fetch calls on both paths. OpenDAL handles physical range coalescing.
    let started = Instant::now();
    let cached = if let Some(reservation) = reservation {
        // Charge aligned I/O to the existing key, block, or read-ahead consumer.
        // The worker keeps this part of the charge if the requesting stream is dropped.
        if let Some(bytes) = reader.sorted_page_fetch_bytes(ranges)
            && reservation.try_grow(bytes).is_ok()
        {
            let charge = Arc::new(reservation.split(bytes));
            reader
                .cached_ranges(ranges, Some(charge.clone()))
                .await?
                .map(|(buffers, stats)| {
                    // Retain only the requested bytes under the caller's original reservation.
                    (detach_cached_ranges(buffers), stats)
                })
        } else {
            None
        }
    } else {
        reader.cached_ranges(ranges, None).await?
    };
    if let Some((buffers, stats)) = cached {
        metrics.add_elapsed("columnar_payload_fetch_wall", started.elapsed());
        *metrics.counts.entry("payload_cache_misses").or_default() += stats.cache_miss as u64;
        *metrics.counts.entry("payload_reads").or_default() += u64::from(stats.loaded_bytes > 0);
        *metrics.counts.entry("payload_cache_hits").or_default() += stats.cache_hit as u64;
        *metrics.bytes.entry("fetched").or_default() += stats.loaded_bytes;
        return Ok(buffers);
    }

    // Merging is bounded by [`MAX_READ_BYTES`], and a requested range never exceeds that, so
    // every range lies inside exactly one merged read.
    let merged = merge_read_ranges(ranges);
    *metrics.counts.entry("payload_reads").or_default() += 1;
    let fetched = reader
        .reader
        .fetch(merged.clone())
        .await
        .context(OpenDalSnafu)?;
    metrics.add_elapsed("columnar_payload_fetch_wall", started.elapsed());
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
        *metrics.bytes.entry("fetched").or_default() += bytes.len() as u64;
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

/// Copies the requested slices out of the aligned page buffers before releasing their charge.
fn detach_cached_ranges(mut buffers: Vec<bytes::Bytes>) -> Vec<bytes::Bytes> {
    if buffers.len() <= 1 {
        if let Some(buffer) = buffers.first_mut() {
            *buffer = bytes::Bytes::copy_from_slice(buffer);
        }
        return buffers;
    }

    // The whole read already reserves the sum of the requested slice lengths. Pack them into
    // one allocation and keep their original order and sizes in the returned vector.
    let mut packed = bytes::BytesMut::with_capacity(buffers.iter().map(bytes::Bytes::len).sum());
    for buffer in &buffers {
        packed.extend_from_slice(buffer);
    }
    let packed = packed.freeze();
    let mut offset = 0;
    for buffer in &mut buffers {
        let end = offset + buffer.len();
        *buffer = packed.slice(offset..end);
        offset = end;
    }
    buffers
}

const MAX_READ_GAP: u64 = 4 * 1024;
const MAX_READ_BYTES: u64 = 256 * 1024;

/// Allows bounded over-read to amortize filesystem and scheduling costs.
fn can_merge_ranges(previous: &std::ops::Range<u64>, next: &std::ops::Range<u64>) -> bool {
    next.start
        .checked_sub(previous.end)
        .is_some_and(|gap| gap <= MAX_READ_GAP)
        && next
            .end
            .checked_sub(previous.start)
            .is_some_and(|bytes| bytes <= MAX_READ_BYTES)
}

/// Size of a projected read after bounded coalescing, including gaps.
#[derive(Clone, Default)]
struct CoalescedReadSize {
    last: Option<Range<u64>>,
    bytes: u64,
}

impl CoalescedReadSize {
    fn push(&mut self, range: &Range<u64>) {
        if let Some(last) = self.last.as_mut()
            && can_merge_ranges(last, range)
        {
            self.bytes += range.end - last.end;
            last.end = range.end;
        } else {
            self.bytes += range.end - range.start;
            self.last = Some(range.clone());
        }
    }
}

fn merge_read_ranges(ranges: &[std::ops::Range<u64>]) -> Vec<std::ops::Range<u64>> {
    let mut merged = Vec::new();
    merge_read_ranges_into(ranges, &mut merged);
    merged
}

/// [`merge_read_ranges`] into a caller-owned buffer, so a stream coalesces into one allocation.
fn merge_read_ranges_into(ranges: &[std::ops::Range<u64>], merged: &mut Vec<std::ops::Range<u64>>) {
    merged.clear();
    for range in ranges {
        if let Some(previous) = merged.last_mut()
            && can_merge_ranges(previous, range)
        {
            previous.end = range.end;
        } else {
            merged.push(range.clone());
        }
    }
}

/// Drops the read-ahead window so a block that fits on its own can retry its reservation, and
/// keeps the next blocks from attempting the same window again.
///
/// A slice retains its whole shared fetch, whose charge leaves with the window, so the current
/// block's slices are copied out first. The block's own reservation already covers them.
fn release_read_ahead(prefetched: &mut PrefetchedBlocks, buffers: &mut [(u64, bytes::Bytes)]) {
    for (offset, bytes) in buffers {
        // A consumed entry still marks a slice owned by this window.
        if prefetched
            .ranges
            .binary_search_by_key(offset, |range| range.start)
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
    omit_sequence: bool,
}

/// A bounded read-ahead window. Byte slices retain the shared fetched allocation;
/// the reservation therefore lives until the whole window is replaced or cancelled.
#[derive(Default)]
struct PrefetchedBlocks {
    end: usize,
    ranges: Vec<Range<u64>>,
    buffers: Vec<bytes::Bytes>,
    next: usize,
    plans: Vec<PrefetchedBlock>,
    next_plan: usize,
    _reservation: Option<MemoryReservation>,
}

impl PrefetchedBlocks {
    fn plan(&mut self, index: usize) -> Option<PrefetchedBlock> {
        let upcoming = &self.plans[self.next_plan..];
        if upcoming.first()?.index < index {
            // Exact-key ownership can skip some of the candidate blocks.
            self.next_plan += upcoming.partition_point(|plan| plan.index < index);
        }
        let plan = self.plans.get(self.next_plan)?;
        if plan.index != index {
            return None;
        }
        self.next_plan += 1;
        Some(plan.clone())
    }

    fn take_block(&mut self, ranges: Range<usize>, output: &mut Vec<(u64, bytes::Bytes)>) {
        self.next = ranges.end;
        let offsets = self.ranges[ranges.clone()].iter().map(|range| range.start);
        output.extend(offsets.zip(self.buffers[ranges].iter_mut().map(std::mem::take)));
    }

    /// Transfers the prefetched slice to its block. Each stored offset belongs to
    /// one block, and the window keeps the charge until its last slice is released.
    fn take(&mut self, offset: u64) -> Option<bytes::Bytes> {
        let next = self.next;
        let index = if self
            .ranges
            .get(next)
            .is_some_and(|range| range.start == offset)
        {
            next
        } else {
            self.ranges
                .binary_search_by_key(&offset, |range| range.start)
                .ok()?
        };
        self.next = index + 1;
        let bytes = &mut self.buffers[index];
        (!bytes.is_empty()).then(|| std::mem::take(bytes))
    }
}

async fn prefetch_blocks(
    reader: &PartArea,
    blocks: &[Block],
    selected: &[u16],
    payload_projection: &PayloadProjection<'_>,
    request: &SamplesReadRequest,
    allow_float_put: bool,
    metrics: &mut ColumnarReadMetrics,
) -> Result<PrefetchedBlocks> {
    const MAX_BLOCKS: usize = 128;
    let start = usize::from(selected[0]);
    let limit = (start + MAX_BLOCKS).min(blocks.len());
    let mut ranges = Vec::new();
    let mut plans = Vec::new();
    let mut coalesced = CoalescedReadSize::default();

    let mut end = limit;
    for index in selected
        .iter()
        .copied()
        .map(usize::from)
        .take_while(|&index| index < limit)
    {
        let block = &blocks[index];
        let clips_start = request.start.is_some_and(|t| t > block.min);
        let clips_end = request.end.is_some_and(|t| t <= block.max);
        // Read timestamps first where the query may fall between samples.
        let needs_time = clips_start || clips_end || payload_projection.time;
        let timestamps_first = clips_start && clips_end;
        let omit_sequence = can_omit_sequence(block, payload_projection, request, allow_float_put);
        let prior_ranges = ranges.len();
        let payload_bytes = if timestamps_first {
            // Leave the other ranges for the reader until the timestamp probe finds rows.
            let payload = &block.columns[0].payload;
            ranges.push(payload.offset..payload.end()?);
            None
        } else {
            Some(plan_block_payload(
                block,
                payload_projection,
                needs_time,
                omit_sequence,
                &mut ranges,
            )?)
        };
        let mut next_size = coalesced.clone();
        for range in &ranges[prior_ranges..] {
            next_size.push(range);
        }
        if next_size.bytes > MAX_READ_BYTES {
            ranges.truncate(prior_ranges);
            end = index;
            break;
        }
        coalesced = next_size;
        if let Some(payload_bytes) = payload_bytes {
            plans.push(PrefetchedBlock {
                index,
                ranges: prior_ranges..ranges.len(),
                payload_bytes,
                omit_sequence,
            });
        }
    }
    // A single oversized block uses the existing per-block reservation and read path.
    let end = end.max(start + 1);
    let reservation = request
        .memory_pool
        .as_ref()
        .map(|pool| MemoryConsumer::new("ColumnarSamplesPrefetch").register(pool));
    // Include aligned payload buffers in the optional read-ahead reservation.
    let bytes = coalesced.bytes as usize;
    if let Some(reservation) = &reservation
        && reservation
            .try_grow(
                2 * bytes
                    + ranges.len() * 256
                    + plans.capacity() * std::mem::size_of::<PrefetchedBlock>(),
            )
            .is_err()
    {
        return Ok(PrefetchedBlocks {
            end,
            ..Default::default()
        });
    }
    // The leaf validates nonempty payloads in offset order across its blocks.
    // Selecting projected columns retains that order.
    let buffers = if ranges.is_empty() {
        Vec::new()
    } else {
        fetch_ranges(reader, &ranges, reservation.as_ref(), metrics).await?
    };
    require(
        ranges.len() == buffers.len(),
        "sample read-ahead response count mismatch",
    )?;
    Ok(PrefetchedBlocks {
        end,
        ranges,
        buffers,
        plans,
        _reservation: reservation,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_key_selection_falls_back_after_a_gap() {
        let keys: BTreeSet<_> = [b"a", b"b", b"d"]
            .into_iter()
            .map(|bytes| {
                ExactSeriesKey::from_ipc_directory(
                    MetricSeriesId {
                        table_id: 1,
                        tsid: 7,
                    },
                    bytes::Bytes::from_static(bytes),
                )
            })
            .collect();
        let mut selection = GroupKeySelection::new(Some(&keys), true);

        assert_eq!(selection.find(b"a"), keys.get(&b"a"[..]));
        assert_eq!(selection.find(b"b"), keys.get(&b"b"[..]));
        assert!(selection.ordered);
        // The next selected key shares the same coarse ID but cannot own this key.
        assert!(selection.find(b"c").is_none());
        assert!(!selection.ordered);
        assert_eq!(selection.find(b"d"), keys.get(&b"d"[..]));
        assert_eq!(selection.find(b"a"), keys.get(&b"a"[..]));
    }

    #[test]
    fn current_key_frame_checks_exact_bytes_and_frame_boundaries() {
        let id = MetricSeriesId {
            table_id: 1,
            tsid: 7,
        };
        let exact = ExactSeriesKey::from_ipc_directory(id, bytes::Bytes::from_static(b"xyz"));
        let keys = BTreeSet::from([exact.clone()]);
        let mut reader = GroupKeyReader {
            selection: GroupKeySelection::new(Some(&keys), false),
            cached: Some((1, bytes::Bytes::from_static(b"__xyz"))),
            ..Default::default()
        };
        let base = 32;
        let offset = base + super::super::key_pages::PAGE_BYTES as u64 + 2;
        let key = metadata::KeyRef { offset, length: 3 };
        let CachedKey::Hit(Some(selected)) = reader
            .key_from_current_frame(base, key, None, None)
            .unwrap()
        else {
            panic!("expected the exact selected key in the current frame");
        };
        assert!(selected.selected);
        assert_eq!(selected.exact, exact);
        assert!(matches!(
            reader
                .key_from_current_frame(base, key, Some(&exact), None)
                .unwrap(),
            CachedKey::Hit(None)
        ));
        for key in [
            metadata::KeyRef { offset, length: 4 },
            metadata::KeyRef { offset, length: 0 },
            metadata::KeyRef {
                offset: 0,
                length: 3,
            },
            metadata::KeyRef {
                offset: base,
                length: 3,
            },
        ] {
            assert!(matches!(
                reader
                    .key_from_current_frame(base, key, None, None)
                    .unwrap(),
                CachedKey::Miss
            ));
        }
    }

    #[test]
    fn cached_ranges_preserve_slice_bounds_after_page_release() {
        struct Page {
            data: [u8; 10],
            released: Arc<std::sync::atomic::AtomicBool>,
        }

        impl AsRef<[u8]> for Page {
            fn as_ref(&self) -> &[u8] {
                &self.data
            }
        }

        impl Drop for Page {
            fn drop(&mut self) {
                self.released
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
        }

        for spans in [vec![], vec![2..5], vec![1..4, 4..4, 3..9, 0..1]] {
            let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let page = bytes::Bytes::from_owner(Page {
                data: *b"0123456789",
                released: released.clone(),
            });
            let slices = spans.iter().map(|span| page.slice(span.clone())).collect();
            drop(page);
            let detached = detach_cached_ranges(slices);
            assert!(released.load(std::sync::atomic::Ordering::Relaxed));
            assert_eq!(detached.len(), spans.len());
            for (buffer, span) in detached.into_iter().zip(spans) {
                assert_eq!(buffer.as_ref(), &b"0123456789"[span]);
            }
        }
    }

    #[test]
    fn selected_leaf_positions_keep_the_complete_coarse_collision_run() {
        let block = |table_id, tsid, min, max| Block {
            id: MetricSeriesId { table_id, tsid },
            key: metadata::KeyRef {
                offset: 0,
                length: 1,
            },
            min,
            max,
            ordinal: 0,
            rows: 1,
            columns: vec![],
        };
        let blocks = [
            block(1, 10, 0, 5),
            block(1, 30, 0, 5),
            block(1, 50, 0, 4),
            block(1, 50, 5, 10),
            block(1, 50, 11, 20),
            block(1, 70, 0, 5),
            block(2, 50, 5, 10),
        ];
        let ids = [
            MetricSeriesId {
                table_id: 1,
                tsid: 42,
            },
            MetricSeriesId {
                table_id: 1,
                tsid: 50,
            },
            MetricSeriesId {
                table_id: 2,
                tsid: 50,
            },
        ];
        let request = SamplesReadRequest {
            table_id: Some(1),
            start: Some(5),
            end: Some(11),
            ..Default::default()
        };
        let mut positions = [0; metadata::MAX_LEAF_BLOCKS];
        assert_eq!(
            select_leaf_blocks(&blocks, &request, Some(&ids), &mut positions),
            [3],
        );
        assert_eq!(
            select_leaf_blocks(&blocks, &request, None, &mut positions),
            [0, 1, 3, 5],
        );
        let owner = SamplesReadRequest {
            table_id: Some(2),
            ..request.clone()
        };
        assert_eq!(
            select_leaf_blocks(&blocks, &owner, None, &mut positions),
            [6],
        );
        let request = SamplesReadRequest {
            start: None,
            end: None,
            ..request
        };
        assert_eq!(
            select_leaf_blocks(&blocks, &request, Some(&ids), &mut positions),
            [2, 3, 4],
        );
        assert_eq!(
            select_leaf_blocks(&blocks, &request, None, &mut positions),
            [0, 1, 2, 3, 4, 5],
        );
    }

    #[test]
    fn prefetched_block_plan_preserves_sparse_and_partial_reads() {
        let mut prefetched = PrefetchedBlocks {
            ranges: vec![0..1, 2..3, 4..5, 6..7],
            buffers: [b"a", b"b", b"c", b"d"]
                .map(|bytes| bytes::Bytes::from_static(bytes))
                .to_vec(),
            plans: vec![
                PrefetchedBlock {
                    index: 10,
                    ranges: 0..1,
                    payload_bytes: 132,
                    omit_sequence: false,
                },
                PrefetchedBlock {
                    index: 15,
                    ranges: 2..4,
                    payload_bytes: 266,
                    omit_sequence: false,
                },
                PrefetchedBlock {
                    index: 17,
                    ranges: 4..4,
                    payload_bytes: 0,
                    omit_sequence: false,
                },
            ],
            ..Default::default()
        };
        // Exact-key filtering skipped block 10. Block 12 prefetched timestamps only.
        assert!(prefetched.plan(12).is_none());
        assert_eq!(prefetched.take(2).unwrap(), b"b".as_slice());

        let plan = prefetched.plan(15).unwrap();
        assert_eq!(plan.payload_bytes, 266);
        let mut buffers = Vec::new();
        prefetched.take_block(plan.ranges, &mut buffers);
        assert_eq!(
            buffers,
            [
                (4, bytes::Bytes::from_static(b"c")),
                (6, bytes::Bytes::from_static(b"d"))
            ],
        );

        let plan = prefetched.plan(17).unwrap();
        assert_eq!(plan.payload_bytes, 0);
        prefetched.take_block(plan.ranges, &mut buffers);
        assert_eq!(buffers.len(), 2);
        assert!(prefetched.plan(18).is_none());
    }

    #[test]
    fn read_ahead_release_preserves_window_end() {
        let allocation = bytes::Bytes::from(b"prefix sample suffix".to_vec());
        let source = allocation.slice(7..13);
        let mut prefetched = PrefetchedBlocks {
            end: 160,
            ranges: std::iter::once(0..6).collect(),
            buffers: vec![source.clone()],
            ..Default::default()
        };
        let bytes = prefetched.take(0).unwrap();
        assert_eq!(bytes.as_ptr(), source.as_ptr());
        assert!(prefetched.take(0).is_none());
        let mut buffers = vec![(0, bytes)];
        release_read_ahead(&mut prefetched, &mut buffers);
        assert!(prefetched.ranges.is_empty());
        assert!(prefetched.buffers.is_empty());
        assert_eq!(prefetched.end, 160);
        assert_eq!(buffers[0].1, b"sample".as_slice());
        assert_ne!(buffers[0].1.as_ptr(), source.as_ptr());
    }

    #[test]
    fn field_lookup_uses_manifest_order_with_omitted_columns() {
        let field_ids = [19, 3, 22, 7];
        let fields = field_ids.map(|column_id| super::super::ValueColumn {
            column_id,
            name: format!("field_{column_id}"),
            data_type: "float64".to_string(),
            nullable: true,
        });
        let column = |role, id, offset| Column {
            role,
            id,
            payload: metadata::PayloadReference {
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
                // A single selected field may be absent from a block. Time clipping can
                // still require the time payload even when it was not projected.
                let projection = PayloadProjection::new(&[5 + index, 3], &fields);
                let mut ranges = vec![100..108];
                let charge =
                    plan_block_payload(&block, &projection, true, false, &mut ranges).unwrap();
                let mut expected_ranges = vec![100..108, 0..8, 8..16];
                let mut expected_charge = 2 * (8 + 8 + 128);
                if expected.is_some() {
                    let offset = 24 + 16 * index as u64;
                    expected_ranges.push(offset..offset + 8);
                    expected_charge += 8 + 8 + 128 + 2 * (offset - 16) as usize;
                }
                assert_eq!(ranges, expected_ranges);
                assert_eq!(charge, expected_charge);
                let mut omitted_ranges = Vec::new();
                let omitted_charge =
                    plan_block_payload(&block, &projection, true, true, &mut omitted_ranges)
                        .unwrap();
                assert_eq!(omitted_charge, charge);
                assert!(
                    omitted_ranges
                        .iter()
                        .eq(ranges.iter().skip(1).filter(|range| range.start != 8))
                );
            }
        }
    }

    #[test]
    fn visited_sample_leaves_cannot_overlap() {
        let block = |offset| Block {
            id: MetricSeriesId {
                table_id: 1,
                tsid: 2,
            },
            key: metadata::KeyRef {
                offset: 400,
                length: 32,
            },
            min: 0,
            max: 0,
            ordinal: 0,
            rows: 1,
            columns: (1..=3)
                .map(|role| Column {
                    role,
                    id: 0,
                    payload: metadata::PayloadReference {
                        offset: offset + u64::from(role - 1) * 8,
                        stored: 8,
                        decoded: 8,
                        encoding: 1,
                        compression: 0,
                    },
                    nulls: 0,
                })
                .collect(),
        };
        let first_end = leaf_payload_end(&[block(20), block(50)], 10).unwrap();
        assert_eq!(first_end, 74);
        assert_eq!(leaf_payload_end(&[block(74)], first_end).unwrap(), 98);
        assert_eq!(leaf_payload_end(&[block(80)], first_end).unwrap(), 104);
        assert!(leaf_payload_end(&[block(73)], first_end).is_err());
    }

    #[test]
    fn coalesces_bounded_gaps_and_caps_reads() {
        assert_eq!(vec![0..24], merge_read_ranges(&[0..4, 4..8, 8..12, 20..24]));
        assert!(merge_read_ranges(&[]).is_empty());
        assert_eq!(vec![0..8], merge_read_ranges(&[0..4, 5..8]));
        assert_eq!(
            vec![0..4, 8192..8200],
            merge_read_ranges(&[0..4, 8192..8200])
        );
        assert_eq!(
            vec![0..MAX_READ_BYTES, MAX_READ_BYTES..MAX_READ_BYTES + 1],
            merge_read_ranges(&[0..MAX_READ_BYTES, MAX_READ_BYTES..MAX_READ_BYTES + 1])
        );
    }

    #[test]
    fn coalesced_size_matches_read_ranges_at_each_boundary() {
        let ranges = [
            0..8,
            10..64,
            64 + MAX_READ_GAP..8192,
            8192..MAX_READ_BYTES,
            MAX_READ_BYTES..MAX_READ_BYTES + 1,
            2 * MAX_READ_BYTES..2 * MAX_READ_BYTES + 250,
        ];
        let mut size = CoalescedReadSize::default();
        for (index, range) in ranges.iter().enumerate() {
            size.push(range);
            let expected = merge_read_ranges(&ranges[..=index])
                .iter()
                .map(|range| range.end - range.start)
                .sum::<u64>();
            assert_eq!(size.bytes, expected);
        }
    }

    #[test]
    fn coalescing_reuses_the_caller_buffer() {
        let ranges = [0..4, 4..8, 100..104];
        // A buffer left full by a previous block must not leak into the next result.
        let mut merged = vec![0..1, 20..24, 60..64];
        merge_read_ranges_into(&ranges, &mut merged);
        assert_eq!(merge_read_ranges(&ranges), merged);
    }

    #[test]
    fn scratch_release_drops_payloads_and_keeps_projection() {
        let mut scratch = ReadScratch::default();
        scratch.ranges.push(0..4);
        scratch.io_ranges.push(0..8);
        scratch
            .buffers
            .push((0, bytes::Bytes::from_static(b"payload")));
        let projection = [(1, 1), (2, 2), (5, 0)];
        scratch.sorted.extend(projection);
        scratch.arrays.resize_with(projection.len(), || None);
        let ranges = scratch.ranges.capacity();
        let io_ranges = scratch.io_ranges.capacity();
        let buffers = scratch.buffers.capacity();
        let sorted = scratch.sorted.capacity();

        scratch.release();

        assert!(scratch.ranges.is_empty() && scratch.ranges.capacity() == ranges);
        assert!(scratch.io_ranges.is_empty() && scratch.io_ranges.capacity() == io_ranges);
        assert!(scratch.buffers.is_empty() && scratch.buffers.capacity() == buffers);
        assert_eq!(scratch.sorted, projection);
        assert_eq!(scratch.sorted.capacity(), sorted);
        assert_eq!(scratch.arrays.len(), projection.len());
        assert!(scratch.arrays.iter().all(Option::is_none));
    }
}
