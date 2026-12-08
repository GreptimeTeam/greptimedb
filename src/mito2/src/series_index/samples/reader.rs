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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Range;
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
            let ids = request.keys.as_deref().map(SampleKeySelection::ids);
            let allow_float_put = allow_float_put && matches!(manifest.timestamp.unit, TimestampUnit::Millisecond);
            let payload_projection = PayloadProjection::new(&projection, &manifest.fields);
            let samples = samples_meta(&handle)?;
            // The stream reuses its output and read buffers. Only the synchronous decoder
            // uses the current worker's Zstd context, so waiting for I/O never pins it.
            let mut decoder = codec::PayloadDecoder::default();
            let mut scratch = ReadScratch::for_stream();
            // Only the consumer identity is hoisted: a reservation still belongs to one block's
            // batch, so it is registered per block and released with that batch.
            let buffers_consumer = request.memory_pool.as_ref()
                .map(|_| MemoryConsumer::new("ColumnarSamplesBuffers"));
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
                for (index, group) in groups.iter().enumerate() {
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
                    // Exact keys live in the group's key area, outside every metadata page. Every
                    // block of one series references the same copy, so one load serves them all.
                    let keys_reservation = request.memory_pool.as_ref()
                        .map(|pool| MemoryConsumer::new("ColumnarSamplesKeys").register(pool));
                    // `KeyRef` is the cache key; its fields are readable, so the map needs no
                    // ordering or hashing of the reference type itself.
                    let mut group_keys = HashMap::<(u64, u32), Arc<ExactSeriesKey>>::new();
                    let mut frames = GroupKeyReader {
                        selection: request.keys.as_deref().map(SampleKeySelection::keys),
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
                        let table_span = request.table_id.filter(|_| ids.is_none())
                            .map(|table_id| leaf_table_span(blocks, table_id));
                        let mut prefetched = PrefetchedBlocks::default();
                        for (block_index, block) in blocks.iter().enumerate() {
                            row_count = row_count.checked_add(u64::from(block.rows)).ok_or_else(|| invalid("samples row count overflow"))?;
                            block_count += 1;
                            let order = block.order(group_id);
                            if let Some(prior) = &previous {
                                if prior.group() == order.group() {
                                    // References name one group’s key area: only a block of the same
                                    // group may be compared with the previous block's reference.
                                    prior.precedes(&order, adjacent)?;
                                } else {
                                    // Across a group boundary the references name unrelated key areas,
                                    // so only the ordered identifier applies here. Whether the same
                                    // series continues is decided on the exact keys below.
                                    require(prior.id() <= order.id(), "unordered sample series keys")?;
                                }
                            } else if complete { require(block.ordinal == 0, "initial sample ordinal is not zero")?; }
                            for column in &block.columns {
                                column.payload.validate(payload_position, group.payload_end, false)?;
                                payload_position = column.payload.end()?;
                            }
                            // Ownership is exact, so it needs the block's key rather than its
                            // coarse identifier. Pruned blocks never load one, and every key this
                            // page selects was already fetched in one merged read.
                            let key_id = (block.key.offset, block.key.length);
                            let same_reference = KEYS_ONLY
                                && loaded_key.as_ref().is_some_and(|prior| {
                                    prior.group() == group_id && prior.key() == block.key
                                });
                            let mut owner = false;
                            let selected = match &table_span {
                                Some(span) => span.contains(&block_index)
                                    && overlaps_time(block.min, block.max, &request),
                                None => matches(block.bounds(), &request, ids),
                            };
                            if selected {
                                if let std::collections::hash_map::Entry::Vacant(slot) =
                                    group_keys.entry(key_id)
                                {
                                    let carried = spanning_key.as_ref().filter(|key|
                                        loaded_key.as_ref().is_some_and(|last| last.group() != group_id)
                                        && key.id() == block.id && key.bytes().len() == block.key.length as usize);
                                    block.key.validate(group.keys())?;
                                    let key = match frames.resident_key(group.payload_end, block.key, carried, keys_reservation.as_ref())? {
                                        Some(key) => key,
                                        None => frames.load_key(&keys, group, block.key, carried, keys_reservation.as_ref(), &mut metrics).await?,
                                    };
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
                                owner = owns(key.bytes(), &request);
                            }
                            if KEYS_ONLY {
                                // Keep the same descriptor validation without reading row payloads.
                                previous = Some(order);
                                adjacent = true;
                                if owner && !same_reference {
                                    let key = group_keys
                                        .get(&key_id)
                                        .ok_or_else(|| invalid("missing sample key"))?;
                                    yield MergeSamples::Key(key.as_ref().clone());
                                }
                                continue;
                            }
                            let batch = if owner {
                                if block_index >= prefetched.end {
                                    // Release the previous window before reserving the next one.
                                    drop(std::mem::take(&mut prefetched));
                                    prefetched = prefetch_blocks(&payload, blocks, block_index, &payload_projection, &request, ids, allow_float_put, group.areas(), &mut metrics).await?;
                                }
                                *metrics.counts.entry("blocks").or_default() += 1;
                                *metrics.counts.entry("decoded_rows").or_default() += u64::from(block.rows);
                                let prepared = prefetched.plan(block_index);
                                read_block(&payload, block, prepared, &manifest, &request, allow_float_put, buffers_consumer.as_ref(), &projection, &payload_projection, projected.clone(), &mut prefetched, &mut scratch, &mut decoder, &mut metrics).await?
                            } else { None };
                            // The block's payload slices are shared with the read-ahead window and
                            // the group cache, so they are dropped before the yield: the block's
                            // reservation is then the only charge alive with the batch.
                            scratch.release();
                            if let Some((batch, _reservation)) = batch {
                                // `read_block` reserves the key bytes the batch can retain
                                // after the group or selection is released.
                                let key = group_keys
                                    .get(&key_id)
                                    .ok_or_else(|| invalid("missing sample key"))?
                                    .as_ref().clone();
                                *metrics.counts.entry("batches").or_default() += 1;
                                let (rows, output) = match batch {
                                    DecodedBlock::Arrow(batch) => (batch.num_rows(), MergeSamples::Batch(SamplesBatch::Series { batch, key })),
                                    DecodedBlock::FloatPut(block) => (block.time.len(), MergeSamples::FloatPut { key, block }),
                                };
                                *metrics.counts.entry("output_rows").or_default() += rows as u64;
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
            }
        }))
    }
}
/// Every block records the exact series key that owns its rows. A coarse identifier
/// match is not ownership: a colliding partner shares the identifier.
fn owns(key: &[u8], request: &SamplesReadRequest) -> bool {
    request
        .keys
        .as_ref()
        .is_none_or(|keys| keys.keys().contains(key))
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
struct GroupKeyReader<'a> {
    selection: Option<&'a BTreeSet<ExactSeriesKey>>,
    offsets: Vec<u64>,
    cached: Option<(usize, bytes::Bytes)>,
}

impl GroupKeyReader<'_> {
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

    /// Resolves a validated key reference from the currently decoded frame, when it fits.
    fn resident_key(
        &self,
        key_start: u64,
        key: metadata::KeyRef,
        carried: Option<&Arc<ExactSeriesKey>>,
        pool: Option<&MemoryReservation>,
    ) -> Result<Option<Arc<ExactSeriesKey>>> {
        use super::key_pages::PAGE_BYTES;

        let Some((index, page)) = self.cached.as_ref() else {
            return Ok(None);
        };
        let position = key.offset - key_start;
        if position / PAGE_BYTES as u64 != *index as u64 {
            return Ok(None);
        }
        let start = (position % PAGE_BYTES as u64) as usize;
        let Some(bytes) = start
            .checked_add(key.length as usize)
            .and_then(|end| page.get(start..end))
        else {
            return Ok(None);
        };
        if let Some(prior) = carried.filter(|prior| prior.bytes() == bytes) {
            return Ok(Some(Arc::clone(prior)));
        }
        reserve_scan(pool, retained_key_bytes(key.length))?;
        self.reuse_or_decode_key(bytes)
            .map(|key| Some(Arc::new(key)))
    }

    async fn load_key(
        &mut self,
        reader: &PartArea,
        group: &metadata::Group,
        key: metadata::KeyRef,
        carried: Option<&Arc<ExactSeriesKey>>,
        pool: Option<&MemoryReservation>,
        metrics: &mut ColumnarReadMetrics,
    ) -> Result<Arc<ExactSeriesKey>> {
        use super::key_pages::PAGE_BYTES;
        let mut position = key.offset - group.payload_end;
        let length = key.length as usize;
        let spans_frames = position % PAGE_BYTES as u64 + length as u64 > PAGE_BYTES as u64;
        let assembly_bytes = if spans_frames { length } else { 0 };
        let charge = retained_key_bytes(key.length) + assembly_bytes;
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
                    fetch_ranges(reader, std::slice::from_ref(&range), pool, metrics)
                        .await?
                        .pop()
                        .ok_or_else(|| invalid("missing sample key frame"))?
                } else {
                    let load = async {
                        reserve_scan(pool, stored)?;
                        let bytes =
                            fetch_ranges(reader, std::slice::from_ref(&range), pool, metrics)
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
                    return self.reuse_or_decode_key(slice).map(Arc::new);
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
        let key = self.reuse_or_decode_key(&assembled)?;
        if let Some(pool) = pool {
            pool.shrink(length);
        }
        Ok(Arc::new(key))
    }

    fn reuse_or_decode_key(&self, bytes: &[u8]) -> Result<ExactSeriesKey> {
        // The complete stored key determines whether it shares discovery's identity.
        if let Some(key) = self.selection.and_then(|keys| keys.get(bytes)) {
            return Ok(key.clone());
        }
        ExactSeriesKey::from_prevalidated_sparse_key(bytes)
            .ok_or_else(|| invalid("truncated sample key prefix"))
    }
}

/// Leaf decoding validates ordering by table and series ID.
fn leaf_table_span(blocks: &[Block], table_id: u32) -> std::ops::Range<usize> {
    let start = blocks.partition_point(|block| block.id.table_id < table_id);
    let end = start + blocks[start..].partition_point(|block| block.id.table_id == table_id);
    start..end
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
/// Lists the physical positions that overlap this request. The decoded page size bounds
/// the output, so selection can use one stream-local buffer without a heap allocation.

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
/// Keep column loads separate from metadata for future Mito cache integration.
fn load_column_chunk<'a>(
    buffers: &'a HashMap<u64, bytes::Bytes>,
    column: &Column,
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
    ranges: Vec<std::ops::Range<u64>>,
    /// [`Self::ranges`] after bounded gap coalescing.
    merged: Vec<std::ops::Range<u64>>,
    /// This block's payload slices, keyed by their stored offset.
    buffers: HashMap<u64, bytes::Bytes>,
    /// Projection indices in physical order.
    sorted: Vec<usize>,
    /// Projected arrays waiting for the batch's column order.
    arrays: BTreeMap<usize, ArrayRef>,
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

/// The block cannot need a cross-source sequence when its stored time span is disjoint.
fn can_omit_sequence(block: &Block, request: &SamplesReadRequest, allow_float_put: bool) -> bool {
    allow_float_put
        && block.columns[2].payload.encoding == 6
        && request
            .sequence_ties
            .as_ref()
            .is_some_and(|ties| !ties.may_tie(block.min, block.max))
}

#[allow(clippy::too_many_arguments)]
async fn read_block(
    reader: &PartArea,
    block: &Block,
    mut prepared: Option<PrefetchedBlock>,
    manifest: &Manifest,
    request: &SamplesReadRequest,
    allow_float_put: bool,
    buffers_consumer: Option<&MemoryConsumer>,
    projection: &[usize],
    payload_projection: &PayloadProjection<'_>,
    schema: SchemaRef,
    prefetched: &mut PrefetchedBlocks,
    scratch: &mut ReadScratch,
    decoder: &mut codec::PayloadDecoder,
    metrics: &mut ColumnarReadMetrics,
) -> Result<Option<(DecodedBlock, Option<MemoryReservation>)>> {
    let boundary = request.start.is_some_and(|start| start > block.min)
        || request.end.is_some_and(|end| end <= block.max);
    let needs_time = boundary || payload_projection.time;
    let omit_sequence =
        payload_projection.sequence && can_omit_sequence(block, request, allow_float_put);
    let reservation = buffers_consumer
        .zip(request.memory_pool.as_ref())
        .map(|(consumer, pool)| consumer.clone_with_new_id().register(pool));
    // Stored buffers, decompression, typed values, selection, and Arrow output coexist.
    // Reserve before any payload I/O/allocation. The reservation survives the yield.
    let mut columns = Vec::new();
    let payload_bytes = if let Some(plan) = &prepared {
        plan.payload_bytes
    } else {
        columns.extend(payload_projection.columns(block, needs_time));
        scratch.ranges.clear();
        let mut stored = 0;
        let mut decoded = 0;
        for column in &columns {
            scratch
                .ranges
                .push(column.payload.offset..column.payload.end()?);
            stored += column.payload.stored as usize;
            decoded += column.payload.decoded as usize;
        }
        merge_read_ranges_into(&scratch.ranges, &mut scratch.merged);
        let merged = scratch
            .merged
            .iter()
            .map(|range| (range.end - range.start) as usize)
            .sum();
        payload_reservation_bytes(merged, stored, decoded, columns.len())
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
    let bytes = payload_bytes + retained_sequence
        + block.rows as usize * (32 * (projection.len() + 1) + std::mem::size_of::<usize>())
        + key_bytes
        // Each projected column also retains one array header and one allocation rounded up to
        // the allocator's granularity, which the per-row bytes above do not cover. A block with
        // one row and an empty projection selects no payload column at all, so this is the only
        // term that keeps its array accounted for.
        + projection.len() * (ARRAY_HEADER_BYTES + BUFFER_ALIGNMENT);
    if let Some(reservation) = &reservation {
        let mut result = reservation.try_grow(bytes);
        if result.is_err() && !prefetched.buffers.is_empty() {
            release_read_ahead(prefetched, &mut scratch.buffers);
            if prepared.take().is_some() {
                columns.extend(payload_projection.columns(block, needs_time));
            }
            result = reservation.try_grow(bytes);
        }
        result.context(crate::error::ScanMemoryExhaustedSnafu)?;
    }
    // Keep the full projection's reservation. The Arrow path can still fetch the sequence.
    if omit_sequence {
        columns.retain(|column| column.role != 2);
    }
    // The map keeps its allocation; the previous block's slices were already released.
    scratch.buffers.clear();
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
        if boundary {
            fetch_columns(
                reader,
                &[&block.columns[0]],
                &mut scratch.buffers,
                reservation.as_ref(),
                metrics,
            )
            .await?;
        } else {
            fetch_columns(
                reader,
                &columns,
                &mut scratch.buffers,
                reservation.as_ref(),
                metrics,
            )
            .await?;
        }
    }
    let decode_started = Instant::now();
    let rows = block.rows as usize;
    let mut selected = 0..rows;
    let mut times = None;
    if needs_time {
        let column = &block.columns[0];
        let payload = load_column_chunk(&scratch.buffers, column, decoder)?;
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
            metrics.add_elapsed("columnar_decode", decode_started.elapsed());
            return Ok(None);
        }
        times = Some(values);
    }
    metrics.add_elapsed("columnar_decode", decode_started.elapsed());
    if boundary {
        decoder.release();
        let remaining = columns
            .into_iter()
            .filter(|column| column.role != 1)
            .collect::<Vec<_>>();
        fetch_columns(
            reader,
            &remaining,
            &mut scratch.buffers,
            reservation.as_ref(),
            metrics,
        )
        .await?;
    }
    let mut decode_started = Instant::now();
    if allow_float_put
        && times
            .as_ref()
            .is_some_and(|time| time.view().strictly_increasing(0..rows))
        && block.columns[2].payload.encoding == 6
        && let PayloadFields::One {
            index,
            float_put: true,
        } = &payload_projection.fields
        && let Some(value) = block.field_column(*index, payload_projection.manifest_fields)
        && value.nulls == 0
        && matches!(
            value.payload.encoding,
            FLOAT64_ENCODING | SHUFFLED_FLOAT64_ENCODING
        )
    {
        let operation = load_column_chunk(&scratch.buffers, &block.columns[2], decoder)?;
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
                    !ties.may_tie(
                        time.view().timestamp(start),
                        time.view().timestamp(selected.end - 1),
                    )
                }) {
                if omit_sequence {
                    *metrics
                        .counts
                        .entry("float_put_sequence_ranges_omitted")
                        .or_default() += 1;
                }
                *metrics
                    .counts
                    .entry("float_put_sequences_elided")
                    .or_default() += 1;
                PutSequence::Constant(0)
            } else if retained_sequence != 0 {
                *metrics
                    .counts
                    .entry("float_put_sequences_deferred")
                    .or_default() += 1;
                let payload = sequence_column.payload;
                let bytes = scratch
                    .buffers
                    .get(&payload.offset)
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
                let sequence = load_column_chunk(&scratch.buffers, column, decoder)?;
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
            let payload = load_column_chunk(&scratch.buffers, value, decoder)?;
            let values = decode_nonnull_float_column(
                payload,
                value.payload.encoding,
                rows,
                selected.clone(),
            )?;
            let time = time.slice(selected);
            *metrics.counts.entry("float_put_blocks").or_default() += 1;
            metrics.add_elapsed("columnar_decode", decode_started.elapsed());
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
        // Deletes, repeated timestamps, or other shapes that need Arrow retain their sequences.
        metrics.add_elapsed("columnar_decode", decode_started.elapsed());
        decoder.release();
        fetch_columns(
            reader,
            &[&block.columns[1]],
            &mut scratch.buffers,
            reservation.as_ref(),
            metrics,
        )
        .await?;
        decode_started = Instant::now();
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
                    Arc::new(UInt64Array::new(
                        ScalarBuffer::from(values).slice(selected.start, selected.len()),
                        None,
                    ))
                }
                4 => {
                    let column = &block.columns[2];
                    let values = codec::decode_operations(
                        load_column_chunk(&scratch.buffers, column, decoder)?,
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
                                        release_read_ahead(prefetched, &mut scratch.buffers);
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
                        decode_float_column(
                            load_column_chunk(&scratch.buffers, column, decoder)?,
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
    metrics.add_elapsed("columnar_decode", decode_started.elapsed());
    Ok(Some((DecodedBlock::Arrow(batch), reservation)))
}

/// Fetch selected ranges with bounded gap coalescing and shared-buffer slices.
/// The read window and scan reservation bound retained buffers;
/// OpenDAL bounds concurrency to 8.
async fn fetch_columns(
    reader: &PartArea,
    columns: &[&Column],
    buffers: &mut HashMap<u64, bytes::Bytes>,
    reservation: Option<&MemoryReservation>,
    metrics: &mut ColumnarReadMetrics,
) -> Result<()> {
    let columns: Vec<_> = columns
        .iter()
        .copied()
        .filter(|c| !buffers.contains_key(&c.payload.offset))
        .collect();
    if columns.is_empty() {
        return Ok(());
    }
    let ranges = columns
        .iter()
        .map(|column| Ok(column.payload.offset..column.payload.end()?))
        .collect::<Result<Vec<_>>>()?;
    let fetched = fetch_ranges(reader, &ranges, reservation, metrics).await?;
    for (column, bytes) in columns.iter().zip(fetched) {
        buffers.insert(column.payload.offset, bytes);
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
                    let buffers = buffers
                        .iter()
                        .map(|b| bytes::Bytes::copy_from_slice(b))
                        .collect();
                    (buffers, stats)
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

#[derive(Clone, Default)]
struct CoalescedReadSize {
    last: Option<Range<u64>>,
    bytes: usize,
}

impl CoalescedReadSize {
    fn push(&mut self, range: Range<u64>) {
        if let Some(previous) = self.last.as_mut()
            && can_merge_ranges(previous, &range)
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
fn release_read_ahead(prefetched: &mut PrefetchedBlocks, buffers: &mut HashMap<u64, bytes::Bytes>) {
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
    _reservation: Option<MemoryReservation>,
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
}

#[allow(clippy::too_many_arguments)]
async fn prefetch_blocks(
    reader: &PartArea,
    blocks: &[Block],
    start: usize,
    payload_projection: &PayloadProjection<'_>,
    request: &SamplesReadRequest,
    ids: Option<&[MetricSeriesId]>,
    allow_float_put: bool,
    areas: Areas,
    metrics: &mut ColumnarReadMetrics,
) -> Result<PrefetchedBlocks> {
    const MAX_BLOCKS: usize = 128;
    let mut ranges = Vec::new();
    let mut plans = Vec::new();
    let mut size = CoalescedReadSize::default();

    let mut end = start;
    for block in blocks.iter().skip(start).take(MAX_BLOCKS) {
        if !matches(block.bounds(), request, ids) {
            end += 1;
            continue;
        }
        let boundary = request.start.is_some_and(|t| t > block.min)
            || request.end.is_some_and(|t| t <= block.max);
        let omit_sequence = can_omit_sequence(block, request, allow_float_put);
        // A boundary block keeps the per-block plan for timestamp pruning.
        let selected = payload_projection
            .columns(block, boundary || payload_projection.time)
            .filter(|column| !boundary || column.role == 1);
        let mut next_size = size.clone();
        let mut block_size = CoalescedReadSize::default();
        let first = ranges.len();
        let mut stored = 0;
        let mut decoded = 0;
        let mut charged_ranges = 0;
        for column in selected {
            column
                .payload
                .validate(areas.payload_start, areas.payload_end, false)?;
            let range = column.payload.offset..column.payload.end()?;
            block_size.push(range.clone());
            stored += column.payload.stored as usize;
            decoded += column.payload.decoded as usize;
            charged_ranges += 1;
            if !omit_sequence || column.role != 2 {
                next_size.push(range.clone());
                ranges.push(range);
            }
        }
        if next_size.bytes > MAX_READ_BYTES as usize {
            ranges.truncate(first);
            break;
        }
        size = next_size;
        if !boundary {
            plans.push(PrefetchedBlock {
                index: end,
                ranges: first..ranges.len(),
                payload_bytes: payload_reservation_bytes(
                    block_size.bytes,
                    stored,
                    decoded,
                    charged_ranges,
                ),
            });
        }
        end += 1;
    }
    // A single oversized block uses the existing per-block reservation and read path.
    let end = end.max(start + 1);
    let reservation = request
        .memory_pool
        .as_ref()
        .map(|pool| MemoryConsumer::new("ColumnarSamplesPrefetch").register(pool));
    // Include aligned payload buffers in the optional read-ahead reservation.
    if let Some(reservation) = &reservation
        && reservation
            .try_grow(
                2 * size.bytes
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
    let fetched = if ranges.is_empty() {
        Vec::new()
    } else {
        fetch_ranges(reader, &ranges, reservation.as_ref(), metrics).await?
    };
    let buffers = ranges
        .into_iter()
        .map(|range| range.start)
        .zip(fetched.into_iter().map(Some))
        .collect();
    Ok(PrefetchedBlocks {
        end,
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
        let mut current = HashMap::from([(3, bytes.take().unwrap())]);
        assert!(prefetched.take(3).is_none());
        release_read_ahead(&mut prefetched, &mut current);
        assert_eq!(prefetched.end, 11);
        assert!(prefetched.buffers.is_empty());
        assert_eq!(current[&3], b"full".as_slice());
    }

    #[test]
    fn resident_key_reuses_exact_carried_key_and_checks_frame_bounds() {
        let id = MetricSeriesId {
            table_id: 1,
            tsid: 7,
        };
        let bytes = bytes::Bytes::from_static(b"exact");
        let exact = Arc::new(ExactSeriesKey::from_ipc_directory(id, bytes.clone()));
        let selection = BTreeSet::from([exact.as_ref().clone()]);
        let reader = GroupKeyReader {
            selection: Some(&selection),
            cached: Some((1, bytes)),
            ..Default::default()
        };
        let base = 32;
        let offset = base + super::super::key_pages::PAGE_BYTES as u64;
        let key = metadata::KeyRef { offset, length: 5 };

        let carried = reader
            .resident_key(base, key, Some(&exact), None)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&carried, &exact));
        let selected = reader.resident_key(base, key, None, None).unwrap().unwrap();
        assert_eq!(selected, exact);

        for key in [
            metadata::KeyRef { offset, length: 6 },
            metadata::KeyRef {
                offset: base,
                length: 5,
            },
        ] {
            assert!(
                reader
                    .resident_key(base, key, None, None)
                    .unwrap()
                    .is_none()
            );
        }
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
                let projection = PayloadProjection::new(&[index + 5], &fields);
                let mut selected = projection.columns(&block, false);
                assert_eq!(selected.next().map(|column| column.id), expected);
                assert!(selected.next().is_none());
            }
        }
    }

    #[test]
    fn leaf_table_span_contains_only_requested_table_blocks() {
        let blocks = [1, 1, 3, 3, 4].map(|table_id| Block {
            id: MetricSeriesId { table_id, tsid: 0 },
            key: metadata::KeyRef {
                offset: 0,
                length: 1,
            },
            min: 0,
            max: 0,
            ordinal: 0,
            rows: 1,
            columns: vec![],
        });
        assert_eq!(leaf_table_span(&blocks, 0), 0..0);
        assert_eq!(leaf_table_span(&blocks, 1), 0..2);
        assert_eq!(leaf_table_span(&blocks, 2), 2..2);
        assert_eq!(leaf_table_span(&blocks, 3), 2..4);
        assert_eq!(leaf_table_span(&blocks, 4), 4..5);
        assert_eq!(leaf_table_span(&blocks, 5), 5..5);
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
    fn coalescing_reuses_the_caller_buffer() {
        let ranges = [0..4, 4..8, 100..104];
        // A buffer left full by a previous block must not leak into the next result.
        let mut merged = vec![0..1, 20..24, 60..64];
        merge_read_ranges_into(&ranges, &mut merged);
        assert_eq!(merge_read_ranges(&ranges), merged);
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
