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

//! Immutable Narthex reader metadata shares the decoded SST reservation.

use std::sync::Arc;

use bytes::{Buf, BufMut, Bytes};
use datafusion::execution::memory_pool::MemoryReservation;
use datatypes::arrow::datatypes::SchemaRef;

use snafu::IntoError;
use store_api::storage::FileId;

use crate::cache::file_cache::{FileCacheRef, FileType, IndexKey};
use crate::cache::index::result_cache::{IndexResultCache, SeriesIndexKey};
use crate::cache::write_cache::WriteCacheRef;
use crate::cache::{
    CacheManagerRef, CacheStrategy, MetaValue, NarthexPrefilterBlock, PrefilterKey,
    SstDecodedMetaCache, SstDecodedMetaKey,
};
use crate::error::Result;
use crate::metrics::{CACHE_HIT, CACHE_MISS, COLUMNAR_READ_COUNT};
use crate::series_index::MetricSeriesId;
use crate::series_index::columnar as series;
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples;
use crate::sst::file::RegionFileId;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct MetadataPart {
    pub(crate) samples_location: Option<(store_api::storage::RegionId, Arc<str>)>,
    pub(crate) generation: FileId,
    pub(crate) part_id: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum SampleKeyLayout {
    Dense,
    ArrowIpc,
}

// Published generations are immutable. A sample sidecar rebuild gets a new UUID
// even when its source SST is unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum MetadataIdentity {
    SeriesManifest(FileId),
    SamplesTails(RegionFileId),
    SampleDiscovery(Arc<SampleDiscoveryIdentity>),
    SeriesTrailer(MetadataPart),
    SamplesDirectory(MetadataPart),
    SamplesIpcMetadata {
        part: MetadataPart,
        range: std::ops::Range<u64>,
    },
    SamplesKeyFrame {
        part: MetadataPart,
        layout: SampleKeyLayout,
        range: std::ops::Range<u64>,
        decoded: usize,
    },
    SeriesPage {
        part: MetadataPart,
        reference: series::PageReference,
        depth: u32,
    },
    SamplesPage {
        part: MetadataPart,
        reference: samples::PageReference,
        depth: u32,
    },
}

pub(crate) const COLUMNAR_META: &str = "columnar_metadata";
const SAMPLE_KEY_FRAME: &str = "columnar_sample_key_frame";

#[derive(Clone)]
pub(crate) enum NarthexMetadata {
    SeriesManifest(Arc<(Arc<series::Manifest>, SchemaRef)>),
    SamplesTails(Arc<samples::reader::SamplesDescriptor>),
    SampleDiscovery(SampleDiscoveryKeys),
    SeriesTrailer(Arc<series::Trailer>),
    SamplesDirectory(Arc<Vec<samples::Group>>),
    SamplesIpcMetadata(Arc<bytes::Bytes>),
    SamplesKeyFrame(bytes::Bytes),
    SeriesPage(Arc<series::Page>),
    SamplesPage(Arc<samples::Page>),
}

pub(crate) trait MetadataValue: Sized {
    fn wrap(value: Arc<Self>) -> NarthexMetadata;
    fn extract(value: NarthexMetadata) -> Arc<Self>;
}

macro_rules! metadata_value {
    ($ty:ty, $variant:ident) => {
        impl MetadataValue for $ty {
            fn wrap(value: Arc<Self>) -> NarthexMetadata {
                NarthexMetadata::$variant(value)
            }
            fn extract(value: NarthexMetadata) -> Arc<Self> {
                let NarthexMetadata::$variant(value) = value else {
                    unreachable!("metadata identity selects its value kind")
                };
                value
            }
        }
    };
}
metadata_value!((Arc<series::Manifest>, SchemaRef), SeriesManifest);
metadata_value!(samples::reader::SamplesDescriptor, SamplesTails);
metadata_value!(series::Trailer, SeriesTrailer);
metadata_value!(Vec<samples::Group>, SamplesDirectory);
metadata_value!(bytes::Bytes, SamplesIpcMetadata);
metadata_value!(series::Page, SeriesPage);
metadata_value!(samples::Page, SamplesPage);

#[derive(Clone)]
pub(crate) struct DecodedValue {
    value: NarthexMetadata,
    pub(crate) weight: u32,
}
/// Cache context for immutable Narthex objects.
#[derive(Clone)]
pub(crate) struct MetadataCache {
    memory: Option<CacheManagerRef>,
    disk: Option<WriteCacheRef>,
    download_on_miss: bool,
}
impl CacheStrategy {
    pub(crate) fn columnar_metadata(&self) -> Option<MetadataCache> {
        match self {
            Self::EnableAll(manager) => Some(MetadataCache {
                memory: Some(manager.clone()),
                disk: manager.write_cache().cloned(),
                download_on_miss: true,
            }),
            Self::Compaction(manager) => MetadataCache::maintenance(manager.write_cache()),
            Self::Disabled => None,
        }
    }
}

/// Bounds one cache entry, including its matcher key.
const SAMPLE_DISCOVERY_MAX_BYTES: usize = 64 * 1024;
/// Bounds capture and the decoded form of a packed entry before charging the scan pool.
pub(crate) const SAMPLE_DISCOVERY_MAX_CAPTURE_BYTES: usize = 512 * 1024;
const PACKED_KEY_HEADER_BYTES: usize = 16;
const PACKED_KEY_CODEC_WORKSPACE: usize = 1024 * 1024;
const SAMPLE_DISCOVERY: &str = "columnar_sample_discovery_keys";

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SampleDiscoveryIdentity {
    file: RegionFileId,
    generation: FileId,
    table_id: Option<u32>,
    predicates: Box<[(u32, Box<str>)]>,
}

/// A lookup of exact keys matching stored tag equalities in one immutable SST.
pub(crate) struct SampleDiscoveryCache {
    cache: Arc<SstDecodedMetaCache>,
    key: SstDecodedMetaKey,
    key_bytes: usize,
}

#[derive(Clone)]
pub(crate) enum SampleDiscoveryKeys {
    TooLarge,
    Exact(Arc<[ExactSeriesKey]>),
    Packed {
        bytes: Bytes,
        decoded: usize,
        count: usize,
    },
}

impl SampleDiscoveryKeys {
    fn pack(
        keys: &[ExactSeriesKey],
        compressed_limit: usize,
        reservation: &MemoryReservation,
    ) -> std::result::Result<(Self, usize), &'static str> {
        let decoded = keys.iter().fold(0usize, |bytes, key| {
            bytes.saturating_add(PACKED_KEY_HEADER_BYTES.saturating_add(key.bytes().len()))
        });
        if decoded > SAMPLE_DISCOVERY_MAX_CAPTURE_BYTES || compressed_limit == 0 {
            return Err("prepare_discovery_cache_entry_too_large");
        }
        // Keep the capture, output and the level-one compressor's workspace covered while
        // packing. The packed entry is then charged to the metadata cache.
        reservation
            .try_grow(5 * decoded + 2 * compressed_limit + PACKED_KEY_CODEC_WORKSPACE)
            .map_err(|_| "prepare_discovery_cache_pack_reservation")?;
        let mut raw = Vec::with_capacity(decoded);
        for key in keys {
            raw.put_u32_le(key.bytes().len() as u32);
            raw.put_u32_le(key.id().table_id);
            raw.put_u64_le(key.id().tsid);
            raw.extend_from_slice(key.bytes());
        }
        let output =
            zstd::bulk::compress(&raw, 1).map_err(|_| "prepare_discovery_cache_pack_failure")?;
        let len = output.len();
        if len > compressed_limit {
            return Err("prepare_discovery_cache_pack_output");
        }
        let bytes = Bytes::from(output.into_boxed_slice());
        Ok((
            Self::Packed {
                bytes,
                decoded,
                count: keys.len(),
            },
            len,
        ))
    }

    fn unpack(bytes: &[u8], decoded: usize, count: usize) -> Option<Arc<[ExactSeriesKey]>> {
        if decoded > SAMPLE_DISCOVERY_MAX_CAPTURE_BYTES || count > decoded / PACKED_KEY_HEADER_BYTES
        {
            return None;
        }
        let mut raw = Bytes::from(zstd::bulk::decompress(bytes, decoded).ok()?);
        if raw.len() != decoded {
            return None;
        }
        let mut keys = Vec::with_capacity(count);
        for _ in 0..count {
            if raw.remaining() < PACKED_KEY_HEADER_BYTES {
                return None;
            }
            let len = raw.get_u32_le() as usize;
            let id = MetricSeriesId {
                table_id: raw.get_u32_le(),
                tsid: raw.get_u64_le(),
            };
            if len == 0 || len > raw.remaining() {
                return None;
            }
            keys.push(ExactSeriesKey::from_ipc_directory(id, raw.split_to(len)));
        }
        raw.is_empty().then(|| keys.into())
    }
}

pub(crate) enum SampleDiscoveryLookup {
    Miss,
    Keys(Arc<[ExactSeriesKey]>),
    SkipCapture,
}

impl SampleDiscoveryCache {
    pub(crate) async fn get(&self, reservation: &MemoryReservation) -> SampleDiscoveryLookup {
        let Some(MetaValue::Narthex(entry)) = self.cache.get(&self.key).await else {
            CACHE_MISS.with_label_values(&[SAMPLE_DISCOVERY]).inc();
            return SampleDiscoveryLookup::Miss;
        };
        let NarthexMetadata::SampleDiscovery(keys) = entry.value else {
            CACHE_MISS.with_label_values(&[SAMPLE_DISCOVERY]).inc();
            return SampleDiscoveryLookup::Miss;
        };
        let weight = entry.weight as usize;
        let (retained, scratch) = match &keys {
            SampleDiscoveryKeys::TooLarge => {
                CACHE_MISS.with_label_values(&[SAMPLE_DISCOVERY]).inc();
                COLUMNAR_READ_COUNT
                    .with_label_values(&["prepare_discovery_cache_oversized_hit"])
                    .inc();
                return SampleDiscoveryLookup::SkipCapture;
            }
            SampleDiscoveryKeys::Exact(_) => (0, 0),
            SampleDiscoveryKeys::Packed { decoded, count, .. } => {
                let slots = count.saturating_mul(size_of::<ExactSeriesKey>());
                (
                    decoded.saturating_add(slots),
                    slots.saturating_add(PACKED_KEY_CODEC_WORKSPACE),
                )
            }
        };
        CACHE_HIT.with_label_values(&[SAMPLE_DISCOVERY]).inc();
        let charge = weight.saturating_add(retained).saturating_add(scratch);
        if reservation.try_grow(charge).is_err() {
            COLUMNAR_READ_COUNT
                .with_label_values(&["prepare_discovery_cache_hit_reservation"])
                .inc();
            return SampleDiscoveryLookup::SkipCapture;
        }
        match keys {
            SampleDiscoveryKeys::TooLarge => unreachable!("already returned for a cache marker"),
            SampleDiscoveryKeys::Exact(keys) => SampleDiscoveryLookup::Keys(keys),
            SampleDiscoveryKeys::Packed {
                bytes,
                decoded,
                count,
            } => {
                if let Some(keys) = SampleDiscoveryKeys::unpack(&bytes, decoded, count) {
                    reservation.shrink(scratch);
                    SampleDiscoveryLookup::Keys(keys)
                } else {
                    reservation.shrink(charge);
                    COLUMNAR_READ_COUNT
                        .with_label_values(&["prepare_discovery_cache_unpack_failure"])
                        .inc();
                    SampleDiscoveryLookup::Miss
                }
            }
        }
    }

    /// An immutable equality match exceeded the capture or stored-entry bound.
    pub(crate) async fn record_oversized(&self) {
        if let Some(weight) = decoded_metadata_weight(&self.cache, self.key_bytes) {
            self.cache
                .insert(
                    self.key.clone(),
                    MetaValue::Narthex(DecodedValue {
                        value: NarthexMetadata::SampleDiscovery(SampleDiscoveryKeys::TooLarge),
                        weight,
                    }),
                )
                .await;
        }
    }

    pub(crate) async fn insert(
        self,
        keys: Vec<ExactSeriesKey>,
        bytes: usize,
        reservation: &MemoryReservation,
    ) {
        let scratch = reservation.new_empty();
        let (keys, bytes, packed) =
            if self.key_bytes.saturating_add(bytes) <= SAMPLE_DISCOVERY_MAX_BYTES {
                (SampleDiscoveryKeys::Exact(keys.into()), bytes, false)
            } else {
                match SampleDiscoveryKeys::pack(
                    &keys,
                    SAMPLE_DISCOVERY_MAX_BYTES.saturating_sub(self.key_bytes),
                    &scratch,
                ) {
                    Ok((keys, bytes)) => (keys, bytes, true),
                    Err(outcome) => {
                        COLUMNAR_READ_COUNT.with_label_values(&[outcome]).inc();
                        if matches!(
                            outcome,
                            "prepare_discovery_cache_entry_too_large"
                                | "prepare_discovery_cache_pack_output"
                        ) {
                            self.record_oversized().await;
                        }
                        return;
                    }
                }
            };
        let Some(weight) =
            decoded_metadata_weight(&self.cache, self.key_bytes.saturating_add(bytes))
        else {
            COLUMNAR_READ_COUNT
                .with_label_values(&["prepare_discovery_cache_capacity"])
                .inc();
            return;
        };
        self.cache
            .insert(
                self.key,
                MetaValue::Narthex(DecodedValue {
                    value: NarthexMetadata::SampleDiscovery(keys),
                    weight,
                }),
            )
            .await;
        let outcome = if packed {
            "prepare_discovery_cache_insert_packed"
        } else {
            "prepare_discovery_cache_insert"
        };
        COLUMNAR_READ_COUNT.with_label_values(&[outcome]).inc();
    }
}

/// An admissible decoded key frame in the shared SST metadata cache.
pub(crate) struct SampleKeyFrameCache<'a> {
    cache: &'a SstDecodedMetaCache,
    key: SstDecodedMetaKey,
    weight: u32,
    metric: &'static str,
}

impl SampleKeyFrameCache<'_> {
    pub(crate) async fn get(&self) -> Option<bytes::Bytes> {
        if let Some(MetaValue::Narthex(entry)) = self.cache.get(&self.key).await
            && let NarthexMetadata::SamplesKeyFrame(bytes) = entry.value
        {
            CACHE_HIT.with_label_values(&[self.metric]).inc();
            return Some(bytes);
        }
        CACHE_MISS.with_label_values(&[self.metric]).inc();
        None
    }

    pub(crate) async fn insert(self, bytes: bytes::Bytes) {
        self.cache
            .insert(
                self.key,
                MetaValue::Narthex(DecodedValue {
                    value: NarthexMetadata::SamplesKeyFrame(bytes),
                    weight: self.weight,
                }),
            )
            .await;
    }
}

impl MetadataCache {
    pub(crate) fn sample_discovery<'a>(
        &self,
        file: RegionFileId,
        generation: FileId,
        table_id: Option<u32>,
        predicates: impl Iterator<Item = Option<(u32, &'a str)>>,
    ) -> Option<SampleDiscoveryCache> {
        let cache = self.memory.as_ref()?.sst_decoded_meta_cache.as_ref()?;
        let mut key_bytes = size_of::<SampleDiscoveryIdentity>() + 4 * size_of::<usize>();
        let mut distinct = std::collections::BTreeSet::new();
        for predicate in predicates {
            let (id, value) = predicate?;
            if !distinct.insert((id, value)) {
                continue;
            }
            key_bytes = key_bytes
                .saturating_add(size_of::<(u32, Box<str>)>())
                .saturating_add(value.len());
            if key_bytes > SAMPLE_DISCOVERY_MAX_BYTES {
                return None;
            }
            decoded_metadata_weight(cache, key_bytes)?;
        }
        if distinct.is_empty() {
            return None;
        }
        let key = SstDecodedMetaKey::Narthex(MetadataIdentity::SampleDiscovery(Arc::new(
            SampleDiscoveryIdentity {
                file,
                generation,
                table_id,
                predicates: distinct
                    .into_iter()
                    .map(|(id, value)| (id, value.into()))
                    .collect(),
            },
        )));
        Some(SampleDiscoveryCache {
            cache: cache.clone(),
            key,
            key_bytes,
        })
    }

    pub(crate) fn sample_key_frame(
        &self,
        part: &MetadataPart,
        layout: SampleKeyLayout,
        range: std::ops::Range<u64>,
        decoded: usize,
    ) -> Option<SampleKeyFrameCache<'_>> {
        let cache = self.memory.as_ref()?.sst_decoded_meta_cache.as_ref()?;
        let weight = decoded_metadata_weight(cache, decoded)?;
        let key = SstDecodedMetaKey::Narthex(MetadataIdentity::SamplesKeyFrame {
            part: part.clone(),
            layout,
            range,
            decoded,
        });
        let metric = match layout {
            SampleKeyLayout::Dense => SAMPLE_KEY_FRAME,
            SampleKeyLayout::ArrowIpc => "columnar_ipc_sample_key_frame",
        };
        Some(SampleKeyFrameCache {
            cache,
            key,
            weight,
            metric,
        })
    }

    pub(crate) fn maintenance(disk: Option<&WriteCacheRef>) -> Option<Self> {
        Some(Self {
            memory: None,
            disk: Some(disk?.clone()),
            download_on_miss: false,
        })
    }

    pub(crate) fn preload(manager: &CacheManagerRef) -> Option<Self> {
        let cache = manager.sst_decoded_meta_cache.as_ref()?;
        if manager.columnar_load_metrics.is_none() || cache.weighted_size() >= cache.capacity() {
            return None;
        }
        Some(Self {
            memory: Some(manager.clone()),
            disk: manager.write_cache().cloned(),
            download_on_miss: false,
        })
    }
}

/// Reads each immutable object locally when resident. The remote reader retains
/// its coalescing options and serves the same ranges on eviction.
#[derive(Clone)]
pub(crate) struct ObjectReader {
    remote: object_store::Reader,
    refill_on_read: bool,
    refill: Option<Arc<NarthexRefill>>,
    local: Option<(FileCacheRef, IndexKey)>,
}

struct NarthexRefill {
    store: object_store::ObjectStore,
    path: String,
    size: u64,
    pin: crate::sst::file::FileHandle,
    queued: std::sync::atomic::AtomicBool,
}

impl ObjectReader {
    pub(crate) async fn open(
        cache: Option<&MetadataCache>,
        file: Option<&crate::sst::file::FileHandle>,
        kind: FileType,
        store: &object_store::ObjectStore,
        path: &str,
        size: u64,
    ) -> Result<Self> {
        use snafu::ResultExt;
        let download = cache.is_some_and(|c| c.download_on_miss);
        let local = cache
            .and_then(|c| c.disk.as_ref())
            .zip(file)
            .map(|(cache, file)| {
                let disk = cache.file_cache();
                let key = IndexKey::new(file.region_id(), file.file_id().file_id(), kind);
                (disk, key)
            });
        let refill = file.filter(|_| download && local.is_some()).map(|file| {
            Arc::new(NarthexRefill {
                store: store.clone(),
                path: path.to_owned(),
                size,
                pin: file.clone(),
                queued: false.into(),
            })
        });
        let gap = match kind {
            FileType::Series(_) => crate::sst::parquet::helper::MERGE_GAP,
            _ => 0,
        };
        let remote = store
            .reader_with(path)
            .concurrent(8)
            .chunk(256 * 1024)
            .gap(gap)
            .await
            .context(crate::error::OpenDalSnafu)?;
        Ok(Self {
            remote,
            refill_on_read: matches!(kind, FileType::Samples(None) | FileType::Series(None)),
            local,
            refill,
        })
    }

    /// Enables refill on a miss for payload reads.
    pub(crate) fn with_refill(mut self) -> Self {
        self.refill_on_read = true;
        self
    }

    fn queue_refill(&self) {
        if let (Some(refill), Some((disk, key))) = (&self.refill, &self.local)
            && !refill
                .queued
                .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            disk.queue_download(
                *key,
                refill.path.clone(),
                refill.store.clone(),
                refill.size,
                Some(refill.pin.clone()),
            );
        }
    }

    pub(crate) async fn fetch(
        &self,
        ranges: Vec<std::ops::Range<u64>>,
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        if let Some((cache, key)) = &self.local
            && let Some(bytes) = cache.read_ranges(*key, &ranges).await
        {
            return Ok(bytes);
        }
        if self.refill_on_read {
            self.queue_refill();
        }
        self.remote
            .fetch(ranges)
            .await
            .map(|buffers| buffers.into_iter().map(|b| b.to_bytes()).collect())
    }

    pub(crate) async fn read(
        &self,
        range: std::ops::Range<u64>,
    ) -> object_store::Result<bytes::Bytes> {
        if let Some((cache, key)) = &self.local
            && let Some(mut bytes) = cache.read_ranges(*key, std::slice::from_ref(&range)).await
        {
            return Ok(bytes.pop().unwrap());
        }
        if self.refill_on_read {
            self.queue_refill();
        }
        self.remote.read(range).await.map(|b| b.to_bytes())
    }
}

/// Byte ranges are relative to one validated payload or key area of an immutable part.
#[derive(Clone)]
pub(crate) struct PartArea {
    pub(crate) reader: ObjectReader,
    cache: Option<MetadataCache>,
    part: MetadataPart,
    bounds: std::ops::Range<u64>,
}

impl PartArea {
    pub(crate) fn new(
        reader: ObjectReader,
        cache: Option<MetadataCache>,
        part: MetadataPart,
        bounds: std::ops::Range<u64>,
    ) -> Self {
        Self {
            reader: reader.with_refill(),
            cache,
            part,
            bounds,
        }
    }

    pub(crate) fn prefilter(
        &self,
        block_offset: u64,
        exprs: &Arc<[datafusion::logical_expr::Expr]>,
    ) -> Option<(&CacheManagerRef, PrefilterKey)> {
        let context = self.cache.as_ref()?;
        let manager = context.memory.as_ref()?;
        manager.prefilter_result_cache.as_ref()?;
        let mut key = PrefilterKey::new(self.part.generation, 0, None, 0, Default::default());
        key.narthex_block = Some(NarthexPrefilterBlock {
            part_id: self.part.part_id,
            offset: block_offset,
            predicates: exprs.clone(),
        });
        Some((manager, key))
    }

    /// Returns the index result cache and the location of a series payload.
    pub(crate) fn series_index(&self, offset: u64) -> Option<(&IndexResultCache, SeriesIndexKey)> {
        let cache = self.cache.as_ref()?.memory.as_ref()?.index_result_cache()?;
        Some((
            cache,
            SeriesIndexKey {
                generation: self.part.generation,
                part_id: self.part.part_id,
                offset,
            },
        ))
    }

    /// Reuses decoded exact-key metadata within the existing SST metadata budget.
    /// The loader belongs to this scan, so its memory reservation and fetch metrics stay local.
    pub(crate) async fn load_sample_key_frame(
        &self,
        range: std::ops::Range<u64>,
        decoded: usize,
        loader: impl Future<Output = Result<bytes::Bytes>>,
    ) -> Result<bytes::Bytes> {
        let Some(entry) = self.cache.as_ref().and_then(|cache| {
            cache.sample_key_frame(&self.part, SampleKeyLayout::Dense, range, decoded)
        }) else {
            return loader.await;
        };
        if let Some(bytes) = entry.get().await {
            return Ok(bytes);
        }
        let bytes = loader.await?;
        entry.insert(bytes.clone()).await;
        Ok(bytes)
    }

    /// Peak temporary bytes for aligned pages and slices of ranges sorted by start.
    pub(crate) fn sorted_page_fetch_bytes(&self, ranges: &[std::ops::Range<u64>]) -> Option<usize> {
        let pages = self.cache.as_ref()?.memory.as_ref()?.page_cache.as_ref()?;
        let size = pages.page_size();
        let area_size = self.bounds.end - self.bounds.start;
        debug_assert!(ranges.is_sorted_by_key(|range| range.start));
        let mut covered_end = 0;
        let mut aligned_bytes = 0;
        let mut requested_bytes = 0;
        for range in ranges.iter().filter(|range| !range.is_empty()) {
            let start = range.start - self.bounds.start;
            let end = range.end - self.bounds.start;
            let aligned_start = start / size * size;
            let aligned_end = (end.div_ceil(size) * size).min(area_size);
            aligned_bytes += aligned_end.saturating_sub(aligned_start.max(covered_end));
            covered_end = covered_end.max(aligned_end);
            requested_bytes += end - start;
        }
        usize::try_from(2 * aligned_bytes + requested_bytes).ok()
    }

    /// A worker can outlive the requesting stream. Keep its read guard until I/O finishes.
    pub(crate) async fn cached_ranges(
        &self,
        ranges: &[std::ops::Range<u64>],
        guard: Option<Arc<dyn Send + Sync>>,
    ) -> Result<Option<(Vec<bytes::Bytes>, common_cache::paged::PageFetchStats)>> {
        let Some((manager, pages)) = self.cache.as_ref().and_then(|c| {
            let manager = c.memory.as_ref()?;
            Some((manager, manager.page_cache.as_ref()?))
        }) else {
            return Ok(None);
        };
        let relative = ranges
            .iter()
            .map(|r| r.start - self.bounds.start..r.end - self.bounds.start)
            .collect::<Vec<_>>();
        let reader = Arc::new(NarthexPageReader {
            reader: self.reader.clone(),
            bounds: self.bounds.clone(),
            _guard: guard,
        });
        pages
            .fetch_narthex(
                manager.narthex_load_pool(),
                self.part.clone(),
                self.bounds.clone(),
                &relative,
                reader,
            )
            .await
            .map(Some)
            .map_err(|error| {
                if let Some(source) = super::find_shared_page_source::<crate::error::Error>(&error)
                {
                    crate::error::ScanSeriesSnafu.into_error(source)
                } else {
                    crate::series_index::columnar::invalid(error.to_string())
                }
            })
    }
}

/// Keeps the read budget alive until a worker completes or drops this request.
struct NarthexPageReader {
    reader: ObjectReader,
    bounds: std::ops::Range<u64>,
    _guard: Option<Arc<dyn Send + Sync>>,
}

#[async_trait::async_trait]
impl common_base::range_read::RangeReader for NarthexPageReader {
    async fn metadata(&self) -> std::io::Result<common_base::range_read::Metadata> {
        Ok(common_base::range_read::Metadata {
            content_length: self.bounds.end - self.bounds.start,
        })
    }
    async fn read(&self, range: std::ops::Range<u64>) -> std::io::Result<bytes::Bytes> {
        self.reader
            .read(self.bounds.start + range.start..self.bounds.start + range.end)
            .await
            .map_err(narthex_page_io_error)
    }
    async fn read_vec(
        &self,
        ranges: &[std::ops::Range<u64>],
    ) -> std::io::Result<Vec<bytes::Bytes>> {
        let ranges = ranges
            .iter()
            .map(|r| self.bounds.start + r.start..self.bounds.start + r.end)
            .collect::<Vec<_>>();
        self.reader
            .fetch(ranges)
            .await
            .map_err(narthex_page_io_error)
    }
}

fn narthex_page_io_error(error: object_store::Error) -> std::io::Error {
    std::io::Error::other(Arc::new(crate::error::OpenDalSnafu.into_error(error)))
}

// Moka shares initializer errors with current waiters without caching them.
// Oversized values also take this path so current readers can still share them.
enum Uncached<T> {
    Value(Arc<T>),
    Error(Arc<crate::error::Error>),
}

/// Loads immutable metadata by generation and format. Page keys also include the parent
/// reference and traversal depth used to validate the decoded page.
/// Oversized entries bypass admission; disabled caches perform the same validation.
pub(crate) async fn load<T, F>(
    cache: Option<&MetadataCache>,
    identity: MetadataIdentity,
    weight: impl FnOnce(&T) -> usize + Send + 'static,
    loader: impl FnOnce() -> F + Clone + Send + 'static,
) -> Result<Arc<T>>
where
    T: MetadataValue + Send + Sync + 'static,
    F: Future<Output = Result<T>> + Send + 'static,
{
    let Some(manager) = cache.and_then(|c| c.memory.as_ref()) else {
        return loader().await.map(Arc::new);
    };
    let (Some(decoded), Some(metrics)) = (
        &manager.sst_decoded_meta_cache,
        &manager.columnar_load_metrics,
    ) else {
        return loader().await.map(Arc::new);
    };
    let key = SstDecodedMetaKey::Narthex(identity);
    if let Some(hit) = lookup(decoded, &key).await {
        return Ok(hit);
    }
    let job = {
        let decoded = decoded.clone();
        let metrics = metrics.clone();
        let worker_load = loader.clone();
        async move {
            load_cached(&decoded, &metrics, key, weight, async move {
                worker_load().await
            })
            .await
        }
    };
    match manager.narthex_load_pool().run(job).await {
        Some(result) => result,
        None => metrics.loads.observe(loader()).await.map(Arc::new),
    }
}

async fn lookup<T: MetadataValue>(
    cache: &SstDecodedMetaCache,
    key: &SstDecodedMetaKey,
) -> Option<Arc<T>> {
    if let Some(MetaValue::Narthex(hit)) = cache.get(key).await {
        CACHE_HIT.with_label_values(&[COLUMNAR_META]).inc();
        Some(T::extract(hit.value))
    } else {
        CACHE_MISS.with_label_values(&[COLUMNAR_META]).inc();
        None
    }
}

fn decoded_metadata_weight(cache: &SstDecodedMetaCache, bytes: usize) -> Option<u32> {
    let overhead = size_of::<SstDecodedMetaKey>() + size_of::<MetaValue>() + 2 * size_of::<usize>();
    u32::try_from(bytes.saturating_add(overhead))
        .ok()
        .filter(|&weight| u64::from(weight) <= cache.capacity())
}

async fn load_cached<T>(
    cache: &SstDecodedMetaCache,
    metrics: &common_cache::metrics::CacheMetrics,
    key: SstDecodedMetaKey,
    weight: impl FnOnce(&T) -> usize + Send,
    loader: impl Future<Output = Result<T>> + Send,
) -> Result<Arc<T>>
where
    T: MetadataValue + Send + Sync + 'static,
{
    let result = cache
        .try_get_with_unobserved(key, async {
            let value = Arc::new(
                metrics
                    .loads
                    .observe(loader)
                    .await
                    .map_err(|e| Uncached::Error(Arc::new(e)))?,
            );
            if let Some(weight) = decoded_metadata_weight(cache, weight(&value)) {
                Ok(MetaValue::Narthex(DecodedValue {
                    value: T::wrap(value),
                    weight,
                }))
            } else {
                Err(Uncached::Value(value))
            }
        })
        .await;
    match result {
        Ok(MetaValue::Narthex(entry)) => Ok(T::extract(entry.value)),
        Ok(MetaValue::Parquet(_)) => unreachable!("Narthex key contains Parquet metadata"),
        Err(result) => match result.as_ref() {
            Uncached::Value(value) => Ok(value.clone()),
            Uncached::Error(error) => Err(crate::error::LoadSstMetaSnafu.into_error(error.clone())),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::CacheManager;

    #[tokio::test]
    async fn decoded_series_can_use_the_only_page_load_worker() {
        let manager = CacheManager::builder()
            .index_result_cache_size(8192)
            .build();
        manager
            .narthex_load_pool
            .get_or_init(|| common_cache::LoadPool::new(std::num::NonZeroUsize::MIN, tokio::spawn));
        let cache = manager.index_result_cache().unwrap();
        let key = SeriesIndexKey {
            generation: FileId::random(),
            part_id: 0,
            offset: 0,
        };
        let value = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            cache.load_series_column(key, async {
                Ok(series::reader::Decoded::Null(
                    manager
                        .narthex_load_pool()
                        .run(async { 42_usize })
                        .await
                        .unwrap(),
                ))
            }),
        )
        .await
        .expect("decoded series load must leave a worker free for the page")
        .unwrap();
        assert!(matches!(*value, series::reader::Decoded::Null(42)));
    }

    #[tokio::test]
    async fn decoded_series_keys_distinguish_generation_and_representation() {
        use series::reader::{Decoded, DecodedProjection};

        let cache = IndexResultCache::new(8192);
        let key = SeriesIndexKey {
            generation: FileId::random(),
            part_id: 0,
            offset: 32,
        };
        let mut metrics = crate::metrics::ColumnarReadMetrics::default();
        for (key, rows) in [
            (key, 3),
            (
                SeriesIndexKey {
                    generation: FileId::random(),
                    ..key
                },
                4,
            ),
            (SeriesIndexKey { part_id: 1, ..key }, 5),
            (SeriesIndexKey { offset: 64, ..key }, 6),
            (key, 3),
        ] {
            let value = cache
                .load_series_column(key, async {
                    *metrics.counts.entry("series_column_reads").or_default() += 1;
                    Ok(Decoded::Null(rows))
                })
                .await
                .unwrap();
            assert!(matches!(*value, Decoded::Null(n) if n == rows));
        }
        assert_eq!(metrics.counts["series_column_reads"], 4);
        let block = cache
            .load_series_block(key, async {
                Ok(DecodedProjection::from([(
                    "tag".to_owned(),
                    Arc::new(Decoded::Null(7)),
                )]))
            })
            .await
            .unwrap();
        assert!(matches!(block["tag"].as_ref(), Decoded::Null(7)));
    }

    #[test]
    fn discovery_key_admission_stops_before_reading_unused_literals() {
        use store_api::storage::RegionId;

        let file = RegionFileId::new(RegionId::new(42, 0), FileId::random());
        let generation = FileId::random();
        let disabled = MetadataCache {
            memory: None,
            disk: None,
            download_on_miss: false,
        };
        let never_read = || std::iter::from_fn(|| panic!("unexpected discovery predicate"));
        assert!(
            disabled
                .sample_discovery(file, generation, None, never_read())
                .is_none()
        );

        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(128 * 1024)
                .build(),
        ));
        let cache = strategy.columnar_metadata().unwrap();
        let oversized = "a".repeat(SAMPLE_DISCOVERY_MAX_BYTES);
        let predicates = std::iter::once(Some((1, oversized.as_str()))).chain(never_read());
        assert!(
            cache
                .sample_discovery(file, generation, None, predicates)
                .is_none()
        );
    }

    #[tokio::test]
    async fn discovery_keys_are_scoped_to_file_generation_table_and_equalities() {
        use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};
        use store_api::storage::RegionId;

        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let reservation = MemoryConsumer::new("discovery test").register(&pool);

        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder().sst_meta_cache_size(8192).build(),
        ));
        let cache = strategy.columnar_metadata().unwrap();
        let file = RegionFileId::new(RegionId::new(42, 0), FileId::random());
        let generation = FileId::random();
        let lookup = |file, generation, table, predicates: Vec<(u32, &str)>| {
            cache
                .sample_discovery(file, generation, table, predicates.into_iter().map(Some))
                .unwrap()
        };
        let equalities = || vec![(1, "a"), (2, "b")];
        let initial = lookup(file, generation, Some(1), equalities());
        assert!(matches!(
            initial.get(&reservation).await,
            SampleDiscoveryLookup::Miss
        ));
        // An exhausted discovery can cache an empty set of matches.
        initial.insert(Vec::new(), 0, &reservation).await;
        let canonical = lookup(
            file,
            generation,
            Some(1),
            vec![(2, "b"), (1, "a"), (1, "a")],
        );
        assert!(
            matches!(canonical.get(&reservation).await, SampleDiscoveryLookup::Keys(keys) if keys.is_empty())
        );
        for miss in [
            lookup(file, generation, None, equalities()),
            lookup(file, FileId::random(), Some(1), equalities()),
            lookup(
                RegionFileId::new(file.region_id(), FileId::random()),
                generation,
                Some(1),
                equalities(),
            ),
            lookup(file, generation, Some(1), vec![(1, "b"), (2, "a")]),
        ] {
            assert!(matches!(
                miss.get(&reservation).await,
                SampleDiscoveryLookup::Miss
            ));
        }

        let oversized = || lookup(file, generation, Some(2), equalities());
        let key = ExactSeriesKey::from_ipc_directory(
            MetricSeriesId {
                table_id: 2,
                tsid: 4,
            },
            Bytes::from(vec![b'x'; SAMPLE_DISCOVERY_MAX_CAPTURE_BYTES]),
        );
        oversized()
            .insert(vec![key], SAMPLE_DISCOVERY_MAX_CAPTURE_BYTES, &reservation)
            .await;
        assert!(matches!(
            oversized().get(&reservation).await,
            SampleDiscoveryLookup::SkipCapture
        ));
        assert!(
            cache
                .sample_discovery(file, generation, Some(1), std::iter::empty())
                .is_none()
        );
    }

    #[tokio::test]
    async fn packed_discovery_keys_preserve_order_and_charge_the_decoded_batch() {
        use datafusion::execution::memory_pool::{
            GreedyMemoryPool, MemoryConsumer, MemoryPool, UnboundedMemoryPool,
        };
        use store_api::storage::RegionId;

        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let reservation = MemoryConsumer::new("discovery test").register(&pool);
        let tiny: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let tiny_reservation = MemoryConsumer::new("tiny discovery test").register(&tiny);
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder().sst_meta_cache_size(8192).build(),
        ));
        let cache = strategy.columnar_metadata().unwrap();
        let file = RegionFileId::new(RegionId::new(42, 0), FileId::random());
        let generation = FileId::random();
        let handle = || {
            cache
                .sample_discovery(file, generation, Some(1), std::iter::once(Some((1, "a"))))
                .unwrap()
        };
        let keys = (0..256)
            .map(|tsid| {
                let mut key = vec![b'a'; 512];
                key.extend_from_slice(&u64::to_be_bytes(tsid));
                ExactSeriesKey::from_ipc_directory(
                    MetricSeriesId { table_id: 1, tsid },
                    Bytes::from(key),
                )
            })
            .collect::<Vec<_>>();
        let bytes = keys
            .iter()
            .map(|key| key.bytes().len() + size_of::<ExactSeriesKey>())
            .sum();
        handle().insert(keys.clone(), bytes, &reservation).await;
        assert!(matches!(
            handle().get(&tiny_reservation).await,
            SampleDiscoveryLookup::SkipCapture
        ));
        let SampleDiscoveryLookup::Keys(decoded) = handle().get(&reservation).await else {
            panic!("expected a packed key hit");
        };
        assert!(
            decoded
                .iter()
                .map(|key| (key.id(), key.bytes()))
                .eq(keys.iter().map(|key| (key.id(), key.bytes())))
        );
        assert!(reservation.size() >= keys.iter().map(|key| key.bytes().len()).sum::<usize>());
    }

    #[tokio::test]
    async fn compressed_key_frames_are_reused_only_for_their_generation_and_range() {
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder().sst_meta_cache_size(8192).build(),
        ));
        let cache = strategy.columnar_metadata().unwrap();
        let store =
            object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let reader = ObjectReader::open(
            None,
            None,
            FileType::Samples(Some(0)),
            &store,
            "samples",
            128,
        )
        .await
        .unwrap();
        let mut part = PartArea::new(
            reader,
            Some(cache),
            MetadataPart {
                samples_location: None,
                generation: FileId::random(),
                part_id: 0,
            },
            0..128,
        );
        let first = bytes::Bytes::from_static(b"labels-a");
        assert_eq!(
            part.load_sample_key_frame(0..4, first.len(), async { Ok(first.clone()) })
                .await
                .unwrap(),
            first,
        );
        assert_eq!(
            part.load_sample_key_frame(0..4, first.len(), async {
                panic!("a warmed frame should bypass the loader")
            })
            .await
            .unwrap(),
            first,
        );
        let second = bytes::Bytes::from_static(b"labels-b");
        assert_eq!(
            part.load_sample_key_frame(4..8, second.len(), async { Ok(second.clone()) })
                .await
                .unwrap(),
            second,
        );
        let cache = part.cache.as_ref().unwrap();
        let ipc = || {
            cache
                .sample_key_frame(&part.part, SampleKeyLayout::ArrowIpc, 0..4, second.len())
                .unwrap()
        };
        assert!(
            ipc().get().await.is_none(),
            "IPC keys must not read the dense frame"
        );
        ipc().insert(second.clone()).await;
        assert_eq!(ipc().get().await.unwrap(), second);
        assert!(
            cache
                .sample_key_frame(&part.part, SampleKeyLayout::ArrowIpc, 0..4, usize::MAX)
                .is_none()
        );
        assert_eq!(
            part.load_sample_key_frame(0..4, first.len(), async {
                panic!("the dense key frame should survive the IPC admission")
            })
            .await
            .unwrap(),
            first,
        );

        part.part.generation = FileId::random();
        assert_eq!(
            part.load_sample_key_frame(0..4, second.len(), async { Ok(second.clone()) })
                .await
                .unwrap(),
            second,
        );
    }

    #[tokio::test]
    async fn oversized_metadata_is_returned_without_retention() {
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder().sst_meta_cache_size(8192).build(),
        ));
        let cache = strategy.columnar_metadata().unwrap();
        let generation = FileId::random();
        for expected in [1, 2] {
            let value = load(
                Some(&cache),
                MetadataIdentity::SamplesDirectory(MetadataPart {
                    samples_location: None,
                    generation,
                    part_id: 0,
                }),
                |_| usize::MAX,
                move || async move { Ok(Vec::<samples::Group>::with_capacity(expected)) },
            )
            .await
            .unwrap();
            assert_eq!(value.capacity(), expected);
        }
    }

    #[tokio::test]
    async fn lost_worker_reply_retries_metadata_without_caching() {
        let manager = CacheManager::builder().sst_meta_cache_size(8192).build();
        // The second load must succeed on the same worker that ran the panicking job.
        manager
            .narthex_load_pool
            .get_or_init(|| common_cache::LoadPool::new(std::num::NonZeroUsize::MIN, tokio::spawn));
        let strategy = CacheStrategy::EnableAll(Arc::new(manager));
        let cache = strategy.columnar_metadata().unwrap();
        let generation = FileId::random();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let loader = {
            let calls = calls.clone();
            move || async move {
                let attempt = calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                assert_ne!(attempt, 0, "worker lost during metadata read");
                Ok(Vec::<samples::Group>::with_capacity(attempt))
            }
        };
        let read = || {
            load(
                Some(&cache),
                MetadataIdentity::SamplesDirectory(MetadataPart {
                    samples_location: None,
                    generation,
                    part_id: 0,
                }),
                |_| 1,
                loader.clone(),
            )
        };
        assert_eq!(read().await.unwrap().capacity(), 1);
        assert_eq!(read().await.unwrap().capacity(), 2);
        assert_eq!(read().await.unwrap().capacity(), 2);
    }

    #[tokio::test]
    async fn paused_reader_shares_the_workers_load() {
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder().sst_meta_cache_size(8192).build(),
        ));
        let cache = strategy.columnar_metadata().unwrap();
        let generation = FileId::random();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let loader = {
            let started = started.clone();
            let release = release.clone();
            move || async move {
                started.notify_one();
                release.notified().await;
                Ok(Vec::<samples::Group>::new())
            }
        };
        let mut first = Box::pin(load(
            Some(&cache),
            MetadataIdentity::SamplesDirectory(MetadataPart {
                samples_location: None,
                generation,
                part_id: 0,
            }),
            |_| 1,
            loader,
        ));
        assert!(futures::poll!(&mut first).is_pending());
        started.notified().await;
        let mut second = Box::pin(load(
            Some(&cache),
            MetadataIdentity::SamplesDirectory(MetadataPart {
                samples_location: None,
                generation,
                part_id: 0,
            }),
            |_| 1,
            || async {
                Err::<Vec<samples::Group>, _>(crate::series_index::columnar::invalid(
                    "duplicate storage load",
                ))
            },
        ));
        assert!(futures::poll!(&mut second).is_pending());
        release.notify_one();
        let other = tokio::time::timeout(std::time::Duration::from_secs(5), second)
            .await
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&first.await.unwrap(), &other));
    }
}
