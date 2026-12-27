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

//! Cache for the engine.

pub(crate) mod cache_size;
pub(crate) mod columnar;

pub(crate) mod file_cache;
pub(crate) mod index;
mod local;
pub(crate) mod manifest_cache;
pub(crate) mod preload;
pub(crate) mod range_cache;
/// Optional shared cache for immutable physical objects.
#[cfg(feature = "enterprise")]
pub mod remote_cache;
#[cfg(feature = "enterprise")]
pub(crate) mod remote_write;
pub(crate) mod sst_page;
#[cfg(test)]
pub(crate) mod test_util;
pub(crate) mod window;
pub(crate) mod write_cache;

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::{io, mem};

use bytes::Bytes;
use common_base::readable_size::ReadableSize;
use common_cache::metrics::{CacheSizeMetric, CacheSizeRegistration};
use common_datasource::compression::CompressionType;
use common_runtime::Runtime;
use common_runtime::runtime::RuntimeTrait;
use common_telemetry::warn;
use datatypes::arrow::buffer::BooleanBuffer;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::types::json_type::JsonNativeType;
use datatypes::value::Value;
use datatypes::vectors::VectorRef;
use index::bloom_filter_index::{BloomFilterIndexCache, BloomFilterIndexCacheRef};
use index::result_cache::IndexResultCache;
use moka::notification::RemovalCause;
use moka::sync::Cache;
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::file::metadata::{
    FileMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader, ParquetMetaDataWriter,
};
use puffin::puffin_manager::cache::{PuffinMetadataCache, PuffinMetadataCacheRef};
use smallvec::SmallVec;
use snafu::{OptionExt, ResultExt};
use store_api::metadata::{RegionMetadata, RegionMetadataRef};
use store_api::storage::{
    ColumnId, ConcreteDataType, FileId, RegionId, ScanReadPolicy, SequenceNumber,
    TimeSeriesRowSelector,
};
pub use write_cache::{WriteCacheUploadStoreWrapper, WriteCacheUploadStoreWrapperRef};

use crate::cache::cache_size::parquet_meta_size;
use crate::cache::columnar::{COLUMNAR_META, DecodedValue, MetadataIdentity};
use crate::cache::index::inverted_index::{InvertedIndexCache, InvertedIndexCacheRef};
use crate::cache::range_cache::RangeScanCacheValue;
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::RemoteCacheRef;
use crate::cache::sst_page::SstPageCache;
use crate::cache::write_cache::WriteCacheRef;
use crate::error::{
    CompressObjectSnafu, DecompressObjectSnafu, InvalidMetadataSnafu, InvalidParquetSnafu,
    JoinSnafu, ReadParquetSnafu, Result, UnexpectedSnafu, WriteParquetSnafu,
};
use crate::memtable::record_batch_estimated_size;
use crate::metrics::{
    CACHE_BYTES, CACHE_EVICTION, CACHE_HIT, CACHE_MISS, SST_META_DECODED_BYTES,
    SST_META_DECODED_ENTRIES,
};
use crate::read::Batch;
use crate::read::range_cache::RangeScanCacheKey;
use crate::read::read_columns::JsonTargetTypes;
use crate::sst::file::{RegionFileId, RegionIndexId};
use crate::sst::parquet::PARQUET_METADATA_KEY;
use crate::sst::parquet::json_path_stats::PathStats;
use crate::sst::parquet::read_columns::ParquetReadColumns;
use crate::sst::parquet::reader::MetadataCacheMetrics;
use file_cache::IndexKey;
pub use file_cache::{FileType, IndexKey as FileCacheKey};
pub use local::{
    LocalFileCache, LocalFileCacheObserver, LocalFileCacheOptions, LocalFileError, LocalFileReader,
    LocalFileUsage, LocalFileWriter,
};

/// Finds a typed shared error through the range-reader I/O wrappers.
pub(crate) fn find_shared_page_source<E: std::error::Error + Send + Sync + 'static>(
    mut error: &io::Error,
) -> Option<Arc<E>> {
    loop {
        let source = error.get_ref()?;
        if let Some(source) = source.downcast_ref::<Arc<E>>() {
            return Some(source.clone());
        }
        if let Some(nested) = source.downcast_ref::<Arc<io::Error>>() {
            error = nested;
        } else {
            error = source.downcast_ref::<io::Error>()?;
        }
    }
}

/// Metrics type key for sst meta.
const SST_META_TYPE: &str = "sst_meta";
/// Metrics type key for the optional decoded SST metadata acceleration tier.
const SST_META_DECODED_TYPE: &str = "sst_meta_decoded";
/// Metrics type key for vector.
const VECTOR_TYPE: &str = "vector";
/// Metrics type key for files on the local store.
const FILE_TYPE: &str = "file";
/// Metrics type key for index files (puffin) on the local store.
const INDEX_TYPE: &str = "index";
/// Metrics type key for selector result cache.
const SELECTOR_RESULT_TYPE: &str = "selector_result";
/// Metrics type key for range scan result cache.
const RANGE_RESULT_TYPE: &str = "range_result";
/// Metrics type key for prefilter result cache.
const PREFILTER_RESULT_TYPE: &str = "prefilter_result";
const RANGE_RESULT_CONCAT_MEMORY_LIMIT: ReadableSize = ReadableSize::mb(512);
const RANGE_RESULT_CONCAT_MEMORY_PERMIT: ReadableSize = ReadableSize::kb(1);

#[derive(Debug)]
pub(crate) struct RangeResultMemoryLimiter {
    semaphore: Arc<tokio::sync::Semaphore>,
    permit_bytes: usize,
    total_permits: usize,
    /// Number of acquisitions that found too few permits and parked. Test-only
    /// signal to synchronize with a caller waiting inside [Self::acquire].
    #[cfg(test)]
    waited_acquires: std::sync::atomic::AtomicUsize,
}

impl Default for RangeResultMemoryLimiter {
    fn default() -> Self {
        Self::new(
            RANGE_RESULT_CONCAT_MEMORY_LIMIT.as_bytes() as usize,
            RANGE_RESULT_CONCAT_MEMORY_PERMIT.as_bytes() as usize,
        )
    }
}

impl RangeResultMemoryLimiter {
    pub(crate) fn new(limit_bytes: usize, permit_bytes: usize) -> Self {
        let permit_bytes = permit_bytes.max(1);
        let total_permits = limit_bytes
            .div_ceil(permit_bytes)
            .clamp(1, tokio::sync::Semaphore::MAX_PERMITS);
        Self {
            semaphore: Arc::new(tokio::sync::Semaphore::new(total_permits)),
            permit_bytes,
            total_permits,
            #[cfg(test)]
            waited_acquires: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    #[cfg(test)]
    pub(crate) fn permit_bytes(&self) -> usize {
        self.permit_bytes
    }

    #[cfg(test)]
    pub(crate) fn waited_acquires(&self) -> usize {
        self.waited_acquires
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }

    /// Never wait while holding a partial load: several partial loads could
    /// otherwise exhaust the budget and wait on each other indefinitely.
    pub(crate) fn try_acquire(&self, bytes: usize) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let permits = bytes.div_ceil(self.permit_bytes).max(1);
        if permits > self.total_permits {
            return None;
        }
        self.semaphore
            .clone()
            .try_acquire_many_owned(permits.try_into().ok()?)
            .ok()
    }

    pub(crate) async fn acquire(&self, bytes: usize) -> Result<tokio::sync::SemaphorePermit<'_>> {
        let permits = bytes.div_ceil(self.permit_bytes).max(1);
        if permits > self.total_permits {
            return UnexpectedSnafu {
                reason: format!(
                    "range result memory request of {bytes} bytes exceeds limiter capacity of {} bytes",
                    self.total_permits.saturating_mul(self.permit_bytes)
                ),
            }
            .fail();
        }
        // Nothing awaits between this check and the parking below, so an observed
        // increment means the caller is about to wait for the missing permits.
        #[cfg(test)]
        if self.semaphore.available_permits() < permits {
            self.waited_acquires
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }

        self.semaphore
            .acquire_many(permits as u32)
            .await
            .map_err(|_| {
                UnexpectedSnafu {
                    reason: "range result memory limiter is unexpectedly closed",
                }
                .build()
            })
    }
}

/// Cached SST metadata combines the parquet footer with the decoded region metadata.
///
/// The cached parquet footer strips the `greptime:metadata` JSON payload and stores the decoded
/// [RegionMetadata] separately so readers can skip repeated deserialization work.
#[derive(Debug)]
pub(crate) struct CachedSstMeta {
    parquet_metadata: Arc<ParquetMetaData>,
    parquet_metadata_size: usize,
    region_metadata: RegionMetadataRef,
    region_metadata_weight: usize,
    path_stats: Option<Box<PathStats>>,
    path_stats_weight: usize,
    page_index_policy: PageIndexPolicy,
}

/// Compact, authoritative form of one SST's metadata.
///
/// The entry contains a zstd-compressed, self-contained Parquet metadata stream. The decoded
/// representation is held weakly to coalesce concurrent decodes without retaining memory outside
/// the cache capacity.
#[derive(Debug)]
pub(crate) struct CompactSstMeta {
    encoded_metadata: Bytes,
    decoded_size: usize,
    region_metadata: Weak<RegionMetadata>,
    page_index_policy: PageIndexPolicy,
    decoded: tokio::sync::Mutex<Weak<CachedSstMeta>>,
}

/// Both forms produced by decoding metadata after a cache miss.
#[derive(Debug)]
pub(crate) struct PreparedSstMeta {
    pub(crate) compact: Arc<CompactSstMeta>,
    pub(crate) decoded: Arc<CachedSstMeta>,
}

impl PreparedSstMeta {
    pub(crate) fn decoded(&self) -> Arc<CachedSstMeta> {
        self.decoded.clone()
    }
}

/// Result of decoding SST metadata and attempting to encode its compact cache entry.
#[derive(Debug)]
pub(crate) enum SstMetaPreparation {
    /// Both cache representations are ready for admission.
    Prepared(PreparedSstMeta),
    /// The metadata is usable by the reader, but its compact cache encoding failed.
    DecodedOnly {
        decoded: Arc<CachedSstMeta>,
        encoding_error: crate::error::Error,
    },
}

impl SstMetaPreparation {
    pub(crate) fn decoded(&self) -> Arc<CachedSstMeta> {
        match self {
            Self::Prepared(metadata) => metadata.decoded(),
            Self::DecodedOnly { decoded, .. } => decoded.clone(),
        }
    }
}

impl CompactSstMeta {
    async fn decode(&self, runtime: &Runtime) -> Result<Arc<CachedSstMeta>> {
        let mut decoded_guard = self.decoded.lock().await;
        if let Some(decoded) = decoded_guard.upgrade() {
            return Ok(decoded);
        }

        let encoded_metadata = self.encoded_metadata.clone();
        let decoded_size = self.decoded_size;
        let region_metadata = self.region_metadata.upgrade();
        let page_index_policy = self.page_index_policy;
        let decoded = runtime
            .spawn_blocking(move || {
                let bytes = zstd::bulk::decompress(&encoded_metadata, decoded_size).context(
                    DecompressObjectSnafu {
                        compress_type: CompressionType::Zstd,
                        path: "cached SST metadata",
                    },
                )?;
                let bytes = Bytes::from(bytes);
                let mut reader = ParquetMetaDataReader::new()
                    .with_column_index_policy(PageIndexPolicy::Skip)
                    .with_offset_index_policy(page_index_policy);
                reader.try_parse(&bytes).context(ReadParquetSnafu {
                    path: "cached SST metadata",
                })?;
                let metadata = reader.finish().context(ReadParquetSnafu {
                    path: "cached SST metadata",
                })?;
                CachedSstMeta::try_new_with_page_index_policy(
                    "cached SST metadata",
                    metadata,
                    region_metadata,
                    page_index_policy,
                )
                .map(Arc::new)
            })
            .await
            .context(JoinSnafu)??;

        *decoded_guard = Arc::downgrade(&decoded);
        Ok(decoded)
    }

    fn satisfies_page_index_policy(&self, requested: PageIndexPolicy) -> bool {
        satisfies_page_index_policy(self.page_index_policy, requested)
    }
}

/// Decodes SST metadata on the given blocking runtime without preparing a compact cache entry.
pub(crate) async fn decode_sst_meta(
    file_path: &str,
    parquet_metadata: ParquetMetaData,
    region_metadata: Option<RegionMetadataRef>,
    page_index_policy: PageIndexPolicy,
    runtime: &Runtime,
) -> Result<Arc<CachedSstMeta>> {
    let file_path = file_path.to_string();
    runtime
        .spawn_blocking(move || {
            let parquet_metadata = strip_column_indexes(parquet_metadata);
            CachedSstMeta::try_new_with_page_index_policy(
                &file_path,
                parquet_metadata,
                region_metadata,
                page_index_policy,
            )
            .map(Arc::new)
        })
        .await
        .context(JoinSnafu)?
}

/// Decodes SST metadata and attempts to encode both cache representations on the given blocking runtime.
pub(crate) async fn prepare_sst_meta(
    file_path: &str,
    parquet_metadata: ParquetMetaData,
    region_metadata: Option<RegionMetadataRef>,
    page_index_policy: PageIndexPolicy,
    runtime: &Runtime,
) -> Result<SstMetaPreparation> {
    let file_path = file_path.to_string();
    runtime
        .spawn_blocking(move || {
            prepare_sst_meta_sync(
                &file_path,
                parquet_metadata,
                region_metadata,
                page_index_policy,
            )
        })
        .await
        .context(JoinSnafu)?
}

/// Synchronously prepares SST metadata. Callers must run this on a blocking runtime.
pub(crate) fn prepare_sst_meta_sync(
    file_path: &str,
    parquet_metadata: ParquetMetaData,
    region_metadata: Option<RegionMetadataRef>,
    page_index_policy: PageIndexPolicy,
) -> Result<SstMetaPreparation> {
    let parquet_metadata = strip_column_indexes(parquet_metadata);
    let cache_encoding = encode_compact_sst_meta(file_path, &parquet_metadata);
    finish_sst_meta_preparation(
        file_path,
        parquet_metadata,
        region_metadata,
        page_index_policy,
        cache_encoding,
    )
}

fn strip_column_indexes(parquet_metadata: ParquetMetaData) -> ParquetMetaData {
    // Defensively discard column indexes supplied by external metadata producers. Mito only
    // consumes offset indexes.
    let mut builder = parquet_metadata.into_builder();
    builder.take_column_index();
    builder.build()
}

fn encode_compact_sst_meta(
    file_path: &str,
    parquet_metadata: &ParquetMetaData,
) -> Result<(Bytes, usize)> {
    let mut encoded = Vec::new();
    ParquetMetaDataWriter::new(&mut encoded, parquet_metadata)
        .finish()
        .context(WriteParquetSnafu)?;
    let decoded_size = encoded.len();
    let encoded_metadata = zstd::bulk::compress(&encoded, 3).context(CompressObjectSnafu {
        compress_type: CompressionType::Zstd,
        path: file_path,
    })?;

    // `zstd::bulk::compress` allocates for the compression upper bound and leaves the excess
    // capacity in its `Vec`. Convert through a boxed slice so the retained allocation matches the
    // cache weight.
    Ok((
        Bytes::from(encoded_metadata.into_boxed_slice()),
        decoded_size,
    ))
}

fn finish_sst_meta_preparation(
    file_path: &str,
    parquet_metadata: ParquetMetaData,
    region_metadata: Option<RegionMetadataRef>,
    page_index_policy: PageIndexPolicy,
    cache_encoding: Result<(Bytes, usize)>,
) -> Result<SstMetaPreparation> {
    let decoded = Arc::new(CachedSstMeta::try_new_with_page_index_policy(
        file_path,
        parquet_metadata,
        region_metadata,
        page_index_policy,
    )?);
    let (encoded_metadata, decoded_size) = match cache_encoding {
        Ok(encoded) => encoded,
        Err(encoding_error) => {
            return Ok(SstMetaPreparation::DecodedOnly {
                decoded,
                encoding_error,
            });
        }
    };
    let compact = Arc::new(CompactSstMeta {
        encoded_metadata,
        decoded_size,
        region_metadata: Arc::downgrade(&decoded.region_metadata),
        page_index_policy,
        decoded: tokio::sync::Mutex::new(Arc::downgrade(&decoded)),
    });

    Ok(SstMetaPreparation::Prepared(PreparedSstMeta {
        compact,
        decoded,
    }))
}

impl CachedSstMeta {
    #[cfg(test)]
    pub(crate) fn try_new(file_path: &str, parquet_metadata: ParquetMetaData) -> Result<Self> {
        let page_index_policy = infer_loaded_page_index_policy(&parquet_metadata);
        Self::try_new_with_page_index_policy(file_path, parquet_metadata, None, page_index_policy)
    }

    pub(crate) fn try_new_with_page_index_policy(
        file_path: &str,
        parquet_metadata: ParquetMetaData,
        region_metadata: Option<RegionMetadataRef>,
        page_index_policy: PageIndexPolicy,
    ) -> Result<Self> {
        let file_metadata = parquet_metadata.file_metadata();
        let key_values = file_metadata
            .key_value_metadata()
            .context(InvalidParquetSnafu {
                file: file_path,
                reason: "missing key value meta",
            })?;
        let meta_value = key_values
            .iter()
            .find(|kv| kv.key == PARQUET_METADATA_KEY)
            .with_context(|| InvalidParquetSnafu {
                file: file_path,
                reason: format!("key {} not found", PARQUET_METADATA_KEY),
            })?;
        let json = meta_value
            .value
            .as_ref()
            .with_context(|| InvalidParquetSnafu {
                file: file_path,
                reason: format!("No value for key {}", PARQUET_METADATA_KEY),
            })?;
        let region_metadata = match region_metadata {
            Some(region_metadata) => region_metadata,
            None => Arc::new(
                store_api::metadata::RegionMetadata::from_json(json)
                    .context(InvalidMetadataSnafu)?,
            ),
        };
        // Keep the previous JSON-byte floor and charge the decoded structures as well.
        let region_metadata_weight = region_metadata.estimated_size().max(json.len());
        let path_stats = PathStats::from_metadata_for_cache(&parquet_metadata).map(Box::new);
        let path_stats_weight = path_stats
            .as_deref()
            .map_or(0, PathStats::estimated_heap_size);
        let parquet_metadata = Arc::new(strip_region_metadata_from_parquet(parquet_metadata));
        let parquet_metadata_size = parquet_meta_size(&parquet_metadata);

        Ok(Self {
            parquet_metadata,
            parquet_metadata_size,
            region_metadata,
            region_metadata_weight,
            path_stats,
            path_stats_weight,
            page_index_policy,
        })
    }

    pub(crate) fn path_stats(&self) -> Option<&PathStats> {
        self.path_stats.as_deref()
    }

    pub(crate) fn parquet_metadata(&self) -> Arc<ParquetMetaData> {
        self.parquet_metadata.clone()
    }

    /// Returns the immutable parquet metadata size computed when it was decoded.
    pub(crate) fn parquet_metadata_size(&self) -> usize {
        self.parquet_metadata_size
    }

    pub(crate) fn region_metadata(&self) -> RegionMetadataRef {
        self.region_metadata.clone()
    }

    fn satisfies_page_index_policy(&self, requested: PageIndexPolicy) -> bool {
        satisfies_page_index_policy(self.page_index_policy, requested)
    }
}

fn satisfies_page_index_policy(cached: PageIndexPolicy, requested: PageIndexPolicy) -> bool {
    match requested {
        PageIndexPolicy::Skip => true,
        PageIndexPolicy::Optional => cached != PageIndexPolicy::Skip,
        PageIndexPolicy::Required => cached == PageIndexPolicy::Required,
    }
}

fn infer_loaded_page_index_policy(parquet_metadata: &ParquetMetaData) -> PageIndexPolicy {
    if parquet_metadata.offset_index().is_some() {
        PageIndexPolicy::Optional
    } else {
        PageIndexPolicy::Skip
    }
}

fn strip_region_metadata_from_parquet(parquet_metadata: ParquetMetaData) -> ParquetMetaData {
    let file_metadata = parquet_metadata.file_metadata();
    let filtered_key_values = file_metadata.key_value_metadata().and_then(|key_values| {
        let filtered = key_values
            .iter()
            .filter(|kv| kv.key != PARQUET_METADATA_KEY)
            .cloned()
            .collect::<Vec<_>>();
        (!filtered.is_empty()).then_some(filtered)
    });
    let stripped_file_metadata = FileMetaData::new(
        file_metadata.version(),
        file_metadata.num_rows(),
        file_metadata.created_by().map(ToString::to_string),
        filtered_key_values,
        file_metadata.schema_descr_ptr(),
        file_metadata.column_orders().cloned(),
    );

    let mut builder = parquet_metadata.into_builder();
    let row_groups = builder.take_row_groups();
    let offset_index = builder.take_offset_index();

    parquet::file::metadata::ParquetMetaDataBuilder::new(stripped_file_metadata)
        .set_row_groups(row_groups)
        .set_offset_index(offset_index)
        .build()
}

fn removal_cause_str(cause: RemovalCause) -> &'static str {
    match cause {
        RemovalCause::Expired => "expired",
        RemovalCause::Explicit => "explicit",
        RemovalCause::Replaced => "replaced",
        RemovalCause::Size => "size",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct PrefilterRowSelector {
    row_count: usize,
    skip: bool,
}

// `parquet::arrow::arrow_reader::RowSelector` does not implement `Hash`, but
// prefilter cache keys must hash the upstream row-selection snapshot. Keep a
// local hashable mirror of the two fields that define selector semantics.
// TODO(yingwen): Remove this mirror if upstream `RowSelector` implements `Hash`.
impl From<&RowSelector> for PrefilterRowSelector {
    fn from(selector: &RowSelector) -> Self {
        Self {
            row_count: selector.row_count,
            skip: selector.skip,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct NarthexPrefilterBlock {
    part_id: u32,
    offset: u64,
    predicates: Arc<[datafusion::logical_expr::Expr]>,
}

/// Key for a cached prefilter result.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct PrefilterKey {
    narthex_block: Option<NarthexPrefilterBlock>,
    file_id: FileId,
    row_group_idx: u32,
    row_selection: Option<Arc<Vec<PrefilterRowSelector>>>,
    schema_version: u64,
    filter_exprs: SmallVec<[String; 1]>,
    mem_usage: usize,
}

impl PrefilterKey {
    pub(crate) fn row_selection_snapshot(
        row_selection: Option<&RowSelection>,
    ) -> Option<Arc<Vec<PrefilterRowSelector>>> {
        row_selection.map(|selection| {
            Arc::new(
                selection
                    .iter()
                    .map(PrefilterRowSelector::from)
                    .collect::<Vec<_>>(),
            )
        })
    }

    pub(crate) fn new(
        file_id: FileId,
        row_group_idx: u32,
        row_selection: Option<Arc<Vec<PrefilterRowSelector>>>,
        schema_version: u64,
        filter_exprs: SmallVec<[String; 1]>,
    ) -> Self {
        let row_selection_bytes = row_selection
            .as_ref()
            .map(|selection| selection.len() * mem::size_of::<PrefilterRowSelector>())
            .unwrap_or(0);
        let spilled_expr_bytes = if filter_exprs.spilled() {
            filter_exprs.capacity() * mem::size_of::<String>()
        } else {
            0
        };
        let expr_bytes = filter_exprs.iter().map(|s| s.capacity()).sum::<usize>();

        Self {
            narthex_block: None,
            file_id,
            row_group_idx,
            row_selection,
            schema_version,
            filter_exprs,
            mem_usage: mem::size_of::<Self>()
                + row_selection_bytes
                + spilled_expr_bytes
                + expr_bytes,
        }
    }

    fn mem_usage(&self) -> usize {
        use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion_expr::Expr;

        let mut bytes = self.mem_usage;
        if let Some(block) = &self.narthex_block {
            for predicate in block.predicates.iter() {
                predicate
                    .apply(|node| {
                        bytes += size_of::<Expr>()
                            + match node {
                                Expr::Literal(value, _) => value.size() - mem::size_of_val(value),
                                Expr::Column(column) => column.name.capacity(),
                                Expr::Cast(cast) => cast.field.size(),
                                _ => 0,
                            };
                        Ok(TreeNodeRecursion::Continue)
                    })
                    .expect("size calculation is infallible");
            }
        }
        bytes
    }
}

type PrefilterResultCache = Cache<PrefilterKey, Arc<BooleanBuffer>>;

fn new_prefilter_result_cache(capacity: u64) -> PrefilterResultCache {
    Cache::builder()
        .max_capacity(capacity)
        .weigher(prefilter_result_cache_weight)
        .eviction_listener(|k, v, cause| {
            let size = prefilter_result_cache_weight(&k, &v);
            CACHE_BYTES
                .with_label_values(&[PREFILTER_RESULT_TYPE])
                .sub(size.into());
            CACHE_EVICTION
                .with_label_values(&[PREFILTER_RESULT_TYPE, removal_cause_str(cause)])
                .inc();
        })
        .build()
}

fn prefilter_result_cache_weight(k: &PrefilterKey, v: &Arc<BooleanBuffer>) -> u32 {
    (k.mem_usage() + mem::size_of::<BooleanBuffer>() + v.values().len())
        .try_into()
        .unwrap_or(u32::MAX)
}

/// Cache strategies that may only enable a subset of caches.
#[derive(Clone)]
pub enum CacheStrategy {
    /// Strategy for normal operations.
    /// Doesn't disable any cache.
    EnableAll(CacheManagerRef),
    /// Strategy for compaction.
    /// Disables some caches during compaction to avoid affecting queries.
    /// Enables the write cache so that the compaction can read files cached
    /// in the write cache and write the compacted files back to the write cache.
    Compaction(CacheManagerRef),
    /// Strategy for a large scan that nothing is expected to repeat.
    /// Keeps metadata and index caches and reads hits from the write cache, but
    /// neither fills nor reads the page, result and vector caches, and doesn't
    /// download files into the write cache.
    BulkOnce(CacheManagerRef),
    /// Do not use any cache.
    Disabled,
}

impl CacheStrategy {
    /// Switches a normal strategy to [CacheStrategy::BulkOnce] for a
    /// [ScanReadPolicy::BulkOnce] scan.
    pub(crate) fn with_read_policy(self, policy: ScanReadPolicy) -> Self {
        match (self, policy) {
            (Self::EnableAll(manager), ScanReadPolicy::BulkOnce) => Self::BulkOnce(manager),
            (strategy, _) => strategy,
        }
    }

    /// Returns whether a read that misses the write cache may queue a download into it.
    pub(crate) fn download_on_miss(&self) -> bool {
        matches!(self, Self::EnableAll(_))
    }

    /// Returns the shared cache of immutable objects, if reads may use it.
    ///
    /// Every enabled strategy keeps it: queries and compaction read the same
    /// physical bytes, and a bypass write is authorized per output, not per
    /// strategy.
    #[cfg(feature = "enterprise")]
    pub(crate) fn remote_cache(&self) -> Option<&RemoteCacheRef> {
        match self {
            CacheStrategy::EnableAll(cache_manager)
            | CacheStrategy::Compaction(cache_manager)
            | CacheStrategy::BulkOnce(cache_manager) => cache_manager.remote_cache(),
            CacheStrategy::Disabled => None,
        }
    }

    /// Returns the runtime for CPU-bound SST metadata work for this request.
    pub(crate) fn sst_meta_runtime(&self) -> Runtime {
        match self {
            CacheStrategy::Compaction(_) => common_runtime::compact_runtime(),
            CacheStrategy::EnableAll(_) | CacheStrategy::BulkOnce(_) | CacheStrategy::Disabled => {
                common_runtime::global_runtime()
            }
        }
    }

    /// Returns whether the SST metadata cache is enabled for this strategy.
    pub(crate) fn sst_meta_cache_enabled(&self) -> bool {
        match self {
            CacheStrategy::EnableAll(cache_manager)
            | CacheStrategy::Compaction(cache_manager)
            | CacheStrategy::BulkOnce(cache_manager) => cache_manager.sst_meta_cache_enabled(),
            CacheStrategy::Disabled => false,
        }
    }

    #[cfg(test)]
    pub(crate) async fn get_or_load_sst_meta<F>(
        &self,
        file_id: RegionFileId,
        page_index_policy: PageIndexPolicy,
        load: F,
    ) -> Result<(Arc<CachedSstMeta>, bool)>
    where
        F: std::future::Future<Output = Result<(Arc<CachedSstMeta>, bool)>>,
    {
        self.get_or_load_observed_sst_meta(file_id, page_index_policy, async {
            (load.await, SstMetaResolution::default())
        })
        .await
        .0
    }

    /// Shares the resolved source on success and failure, without sharing I/O accounting.
    pub(crate) async fn get_or_load_observed_sst_meta<F>(
        &self,
        file_id: RegionFileId,
        page_index_policy: PageIndexPolicy,
        load: F,
    ) -> (Result<(Arc<CachedSstMeta>, bool)>, SstMetaResolution)
    where
        F: std::future::Future<Output = (Result<(Arc<CachedSstMeta>, bool)>, SstMetaResolution)>,
    {
        let cache = match self {
            Self::EnableAll(manager) | Self::Compaction(manager) | Self::BulkOnce(manager) => {
                manager.sst_decoded_meta_cache.as_ref()
            }
            Self::Disabled => None,
        };
        let Some(cache) = cache else {
            return load.await;
        };
        let key = SstDecodedMetaKey::new(file_id, page_index_policy);
        let result = cache
            .try_get_with(&key, async {
                let (result, resolution) = load.await;
                let (metadata, cache_miss) = result.map_err(|source| SstMetaLoadError {
                    source: Arc::new(source),
                    resolution,
                })?;
                let value = SstMetaLoadResult::new(metadata, cache_miss, resolution);
                Ok::<_, SstMetaLoadError>(MetaValue::from(DecodedMeta::Parquet(value)))
            })
            .await;
        match result.map(|value| value.metadata) {
            Ok(DecodedMeta::Narthex(_)) => unreachable!(),
            Ok(DecodedMeta::Parquet(value)) => (
                Ok((value.metadata.clone(), value.cache_miss)),
                value.resolution,
            ),
            Err(error) => (
                Err(error.source.clone()).context(crate::error::LoadSstMetaSnafu),
                error.resolution,
            ),
        }
    }

    /// Observes memory residency for this caller before sharing decode or I/O work.
    pub(crate) async fn observe_sst_meta(
        &self,
        file_id: RegionFileId,
        page_index_policy: PageIndexPolicy,
        metrics: &mut MetadataCacheMetrics,
    ) -> SstMetaObservation {
        match self {
            Self::EnableAll(manager) | Self::Compaction(manager) | Self::BulkOnce(manager) => {
                manager
                    .observe_sst_meta(file_id, page_index_policy, metrics)
                    .await
            }
            Self::Disabled => SstMetaObservation::Miss,
        }
    }

    /// Loads SST metadata from the decoded or compact memory cache without storage I/O.
    pub(crate) async fn load_sst_meta_from_memory(
        &self,
        file_id: RegionFileId,
        page_index_policy: PageIndexPolicy,
    ) -> Option<Arc<CachedSstMeta>> {
        let manager = match self {
            Self::EnableAll(manager) | Self::Compaction(manager) | Self::BulkOnce(manager) => {
                manager
            }
            Self::Disabled => return None,
        };
        match manager
            .observe_sst_meta(
                file_id,
                page_index_policy,
                &mut MetadataCacheMetrics::default(),
            )
            .await
        {
            SstMetaObservation::Decoded(decoded) => Some(decoded),
            SstMetaObservation::Compact(compact) => {
                let decoded = manager
                    .decode_compact_sst_meta(file_id, &compact, &self.sst_meta_runtime())
                    .await?;
                manager.put_sst_meta_data(file_id, decoded.clone()).await;
                Some(decoded)
            }
            SstMetaObservation::Miss => None,
        }
    }

    /// Resolves an observed metadata entry and updates this caller's cache metrics.
    pub(crate) async fn resolve_sst_meta(
        &self,
        observation: SstMetaObservation,
        file_id: RegionFileId,
        metrics: &mut MetadataCacheMetrics,
        page_index_policy: PageIndexPolicy,
    ) -> Option<Arc<CachedSstMeta>> {
        match self {
            Self::EnableAll(manager) | Self::Compaction(manager) | Self::BulkOnce(manager) => {
                manager
                    .resolve_sst_meta(
                        observation,
                        file_id,
                        metrics,
                        page_index_policy,
                        &self.sst_meta_runtime(),
                    )
                    .await
            }
            Self::Disabled => {
                metrics.cache_miss += 1;
                None
            }
        }
    }

    /// Calls [CacheManager::get_sst_meta_data_from_mem_cache()].
    pub(crate) async fn get_sst_meta_data_from_mem_cache(
        &self,
        file_id: RegionFileId,
        page_index_policy: PageIndexPolicy,
    ) -> Option<Arc<CachedSstMeta>> {
        match self {
            CacheStrategy::EnableAll(cache_manager)
            | CacheStrategy::Compaction(cache_manager)
            | CacheStrategy::BulkOnce(cache_manager) => {
                cache_manager
                    .get_sst_meta_data_from_mem_cache(file_id, page_index_policy)
                    .await
            }
            CacheStrategy::Disabled => None,
        }
    }

    /// Calls [CacheManager::get_parquet_meta_data_from_mem_cache()].
    pub async fn get_parquet_meta_data_from_mem_cache(
        &self,
        file_id: RegionFileId,
    ) -> Option<Arc<ParquetMetaData>> {
        self.get_sst_meta_data_from_mem_cache(file_id, PageIndexPolicy::Skip)
            .await
            .map(|metadata| metadata.parquet_metadata())
    }

    /// Calls [CacheManager::put_compact_sst_meta()].
    pub(crate) fn put_compact_sst_meta(
        &self,
        file_id: RegionFileId,
        metadata: Arc<CompactSstMeta>,
    ) {
        match self {
            CacheStrategy::EnableAll(cache_manager)
            | CacheStrategy::Compaction(cache_manager)
            | CacheStrategy::BulkOnce(cache_manager) => {
                cache_manager.put_compact_sst_meta(file_id, metadata);
            }
            CacheStrategy::Disabled => {}
        }
    }

    /// Calls [CacheManager::put_parquet_meta_data()].
    pub async fn put_parquet_meta_data(
        &self,
        file_id: RegionFileId,
        metadata: Arc<ParquetMetaData>,
        region_metadata: Option<RegionMetadataRef>,
    ) {
        match self {
            CacheStrategy::EnableAll(cache_manager)
            | CacheStrategy::Compaction(cache_manager)
            | CacheStrategy::BulkOnce(cache_manager) => {
                cache_manager
                    .put_parquet_meta_data(file_id, metadata, region_metadata)
                    .await;
            }
            CacheStrategy::Disabled => {}
        }
    }

    /// Calls [CacheManager::get_prefilter_result()].
    /// It returns None if the strategy is [CacheStrategy::Compaction] or [CacheStrategy::Disabled].
    pub(crate) fn get_prefilter_result(&self, key: &PrefilterKey) -> Option<Arc<BooleanBuffer>> {
        match self {
            CacheStrategy::EnableAll(cache_manager) => cache_manager.get_prefilter_result(key),
            CacheStrategy::Compaction(_) | CacheStrategy::BulkOnce(_) | CacheStrategy::Disabled => {
                None
            }
        }
    }

    /// Returns whether prefilter results are cached at all.
    pub(crate) fn has_prefilter_result_cache(&self) -> bool {
        match self {
            CacheStrategy::EnableAll(cache_manager) => {
                cache_manager.prefilter_result_cache.is_some()
            }
            CacheStrategy::Compaction(_) | CacheStrategy::BulkOnce(_) | CacheStrategy::Disabled => {
                false
            }
        }
    }

    /// Calls [CacheManager::contains_prefilter_result()].
    pub(crate) fn contains_prefilter_result(&self, key: &PrefilterKey) -> bool {
        match self {
            CacheStrategy::EnableAll(cache_manager) => cache_manager.contains_prefilter_result(key),
            CacheStrategy::Compaction(_) | CacheStrategy::BulkOnce(_) | CacheStrategy::Disabled => {
                false
            }
        }
    }

    /// Calls [CacheManager::put_prefilter_result()].
    /// It does nothing if the strategy isn't [CacheStrategy::EnableAll].
    pub(crate) fn put_prefilter_result(&self, key: PrefilterKey, result: Arc<BooleanBuffer>) {
        if let CacheStrategy::EnableAll(cache_manager) = self {
            cache_manager.put_prefilter_result(key, result);
        }
    }

    /// Calls [CacheManager::remove_parquet_meta_data()].
    pub async fn remove_parquet_meta_data(&self, file_id: RegionFileId) {
        match self {
            CacheStrategy::EnableAll(cache_manager) => {
                cache_manager.remove_parquet_meta_data(file_id).await;
            }
            CacheStrategy::Compaction(cache_manager) | CacheStrategy::BulkOnce(cache_manager) => {
                cache_manager.remove_parquet_meta_data(file_id).await;
            }
            CacheStrategy::Disabled => {}
        }
    }

    /// Calls [CacheManager::get_repeated_vector()].
    /// It returns None if the strategy is [CacheStrategy::Compaction] or [CacheStrategy::Disabled].
    pub fn get_repeated_vector(
        &self,
        data_type: &ConcreteDataType,
        value: &Value,
    ) -> Option<VectorRef> {
        match self {
            CacheStrategy::EnableAll(cache_manager) => {
                cache_manager.get_repeated_vector(data_type, value)
            }
            CacheStrategy::Compaction(_) | CacheStrategy::BulkOnce(_) | CacheStrategy::Disabled => {
                None
            }
        }
    }

    /// Calls [CacheManager::put_repeated_vector()].
    /// It does nothing if the strategy isn't [CacheStrategy::EnableAll].
    pub fn put_repeated_vector(&self, value: Value, vector: VectorRef) {
        if let CacheStrategy::EnableAll(cache_manager) = self {
            cache_manager.put_repeated_vector(value, vector);
        }
    }

    /// Returns the shared SST byte cache for normal query reads.
    pub(crate) fn sst_page_cache(&self) -> Option<&SstPageCache> {
        match self {
            Self::EnableAll(manager) => manager.page_cache.as_ref(),
            Self::Compaction(_) | Self::BulkOnce(_) | Self::Disabled => None,
        }
    }

    /// Calls [CacheManager::evict_puffin_cache()].
    pub async fn evict_puffin_cache(&self, file_id: RegionIndexId) {
        match self {
            CacheStrategy::EnableAll(cache_manager) => {
                cache_manager.evict_puffin_cache(file_id).await
            }
            CacheStrategy::Compaction(cache_manager) | CacheStrategy::BulkOnce(cache_manager) => {
                cache_manager.evict_puffin_cache(file_id).await
            }
            CacheStrategy::Disabled => {}
        }
    }

    /// Calls [CacheManager::get_selector_result()].
    /// It returns None if the strategy is [CacheStrategy::Compaction] or [CacheStrategy::Disabled].
    pub fn get_selector_result(
        &self,
        selector_key: &SelectorResultKey,
    ) -> Option<Arc<SelectorResultValue>> {
        match self {
            CacheStrategy::EnableAll(cache_manager) => {
                cache_manager.get_selector_result(selector_key)
            }
            CacheStrategy::Compaction(_) | CacheStrategy::BulkOnce(_) | CacheStrategy::Disabled => {
                None
            }
        }
    }

    /// Calls [CacheManager::put_selector_result()].
    /// It does nothing if the strategy isn't [CacheStrategy::EnableAll].
    pub fn put_selector_result(
        &self,
        selector_key: SelectorResultKey,
        result: Arc<SelectorResultValue>,
    ) {
        if let CacheStrategy::EnableAll(cache_manager) = self {
            cache_manager.put_selector_result(selector_key, result);
        }
    }

    /// Calls [CacheManager::get_range_result()].
    /// It returns None if the strategy is [CacheStrategy::Compaction] or [CacheStrategy::Disabled].
    #[cfg(test)]
    pub(crate) fn get_range_result(
        &self,
        key: &RangeScanCacheKey,
    ) -> Option<Arc<RangeScanCacheValue>> {
        match self {
            CacheStrategy::EnableAll(cache_manager) => cache_manager.get_range_result(key),
            CacheStrategy::Compaction(_) | CacheStrategy::BulkOnce(_) | CacheStrategy::Disabled => {
                None
            }
        }
    }

    /// Calls [CacheManager::put_range_result()].
    /// It does nothing if the strategy isn't [CacheStrategy::EnableAll].
    #[cfg(test)]
    pub(crate) fn put_range_result(
        &self,
        key: RangeScanCacheKey,
        result: Arc<RangeScanCacheValue>,
    ) {
        if let CacheStrategy::EnableAll(cache_manager) = self {
            cache_manager.put_range_result(key, result);
        }
    }

    pub(crate) fn range_result_cache(&self) -> Option<&RangeResultCacheRef> {
        match self {
            Self::EnableAll(manager) => manager.range_result_cache.as_ref(),
            Self::Compaction(_) | Self::BulkOnce(_) | Self::Disabled => None,
        }
    }

    /// Returns true if the range result cache is enabled.
    pub(crate) fn has_range_result_cache(&self) -> bool {
        match self {
            CacheStrategy::EnableAll(cache_manager) => cache_manager.has_range_result_cache(),
            CacheStrategy::Compaction(_) | CacheStrategy::BulkOnce(_) | CacheStrategy::Disabled => {
                false
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn range_concat_memory(&self) -> Option<&Arc<RangeResultMemoryLimiter>> {
        self.range_result_cache().map(|cache| cache.concat_memory())
    }

    /// Calls [CacheManager::write_cache()].
    /// It returns None if the strategy is [CacheStrategy::Disabled].
    pub fn write_cache(&self) -> Option<&WriteCacheRef> {
        match self {
            CacheStrategy::EnableAll(cache_manager) => cache_manager.write_cache(),
            CacheStrategy::Compaction(cache_manager) | CacheStrategy::BulkOnce(cache_manager) => {
                cache_manager.write_cache()
            }
            CacheStrategy::Disabled => None,
        }
    }

    /// Calls [CacheManager::index_cache()].
    /// It returns None if the strategy is [CacheStrategy::Compaction] or [CacheStrategy::Disabled].
    pub fn inverted_index_cache(&self) -> Option<&InvertedIndexCacheRef> {
        match self {
            CacheStrategy::EnableAll(cache_manager) | CacheStrategy::BulkOnce(cache_manager) => {
                cache_manager.inverted_index_cache()
            }
            CacheStrategy::Compaction(_) | CacheStrategy::Disabled => None,
        }
    }

    /// Calls [CacheManager::bloom_filter_index_cache()].
    /// It returns None if the strategy is [CacheStrategy::Compaction] or [CacheStrategy::Disabled].
    pub fn bloom_filter_index_cache(&self) -> Option<&BloomFilterIndexCacheRef> {
        match self {
            CacheStrategy::EnableAll(cache_manager) | CacheStrategy::BulkOnce(cache_manager) => {
                cache_manager.bloom_filter_index_cache()
            }
            CacheStrategy::Compaction(_) | CacheStrategy::Disabled => None,
        }
    }

    /// Calls [CacheManager::puffin_metadata_cache()].
    /// It returns None if the strategy is [CacheStrategy::Compaction] or [CacheStrategy::Disabled].
    pub fn puffin_metadata_cache(&self) -> Option<&PuffinMetadataCacheRef> {
        match self {
            CacheStrategy::EnableAll(cache_manager) | CacheStrategy::BulkOnce(cache_manager) => {
                cache_manager.puffin_metadata_cache()
            }
            CacheStrategy::Compaction(_) | CacheStrategy::Disabled => None,
        }
    }

    /// Calls [CacheManager::index_result_cache()].
    /// It returns None if the strategy is [CacheStrategy::Compaction],
    /// [CacheStrategy::BulkOnce], or [CacheStrategy::Disabled].
    pub fn index_result_cache(&self) -> Option<&IndexResultCache> {
        match self {
            CacheStrategy::EnableAll(cache_manager) => cache_manager.index_result_cache(),
            CacheStrategy::Compaction(_) | CacheStrategy::BulkOnce(_) | CacheStrategy::Disabled => {
                None
            }
        }
    }

    /// Triggers download if the strategy is [CacheStrategy::EnableAll] and write cache is available.
    ///
    /// Like [CacheStrategy::Compaction], [CacheStrategy::BulkOnce] populates the SST metadata
    /// cache without queueing background downloads so one-shot exports do not thrash local disk
    /// cache; a subsequent [CacheStrategy::EnableAll] scan hitting that cached metadata will
    /// therefore skip refill until the metadata entry is evicted.
    pub fn maybe_download_background(
        &self,
        index_key: IndexKey,
        remote_path: String,
        remote_store: ObjectStore,
        file_size: u64,
    ) {
        if let CacheStrategy::EnableAll(cache_manager) = self
            && let Some(write_cache) = cache_manager.write_cache()
        {
            write_cache.file_cache().maybe_download_background(
                index_key,
                remote_path,
                remote_store,
                file_size,
            );
        }
    }
}

/// Manages cached data for the engine.
///
/// All caches are disabled by default.
#[derive(Default)]
pub struct CacheManager {
    /// Cache for compact, authoritative SST metadata.
    sst_meta_cache: Option<SstMetaCache>,
    /// Unregisters compact metadata bytes when this manager is dropped.
    _sst_meta_size_registration: Option<CacheSizeRegistration>,
    /// Makes the capacity check and the insertion of a preloaded entry one step, because regions
    /// preload concurrently.
    sst_meta_preload_lock: Mutex<()>,
    /// Skips output metadata prewarming for caches used only by the current compaction.
    disable_sst_meta_cache_on_write: bool,
    /// Cache for decoded SST metadata, used only as an acceleration tier.
    sst_decoded_meta_cache: Option<Arc<SstDecodedMetaCache>>,
    /// Tracks the entries of `sst_decoded_meta_cache`.
    decoded_meta_usage: Arc<DecodedMetaUsage>,
    /// Unregisters the per-kind decoded metadata usage when this manager is dropped.
    _decoded_meta_usage_registrations: Vec<CacheSizeRegistration>,
    /// Drives decoded metadata and page misses independently of query readers.
    narthex_load_pool: OnceLock<common_cache::LoadPool>,
    /// Physical loads elected for decoded Narthex metadata.
    columnar_load_metrics: Option<Arc<common_cache::metrics::CacheMetrics>>,
    /// Cache for vectors.
    vector_cache: Option<VectorCache>,
    /// Cache for SST byte ranges.
    page_cache: Option<SstPageCache>,
    /// A Cache for writing files to object stores.
    write_cache: Option<WriteCacheRef>,
    /// Cache for inverted index.
    inverted_index_cache: Option<InvertedIndexCacheRef>,
    /// Cache for bloom filter index.
    bloom_filter_index_cache: Option<BloomFilterIndexCacheRef>,
    /// Puffin metadata cache.
    puffin_metadata_cache: Option<PuffinMetadataCacheRef>,
    /// Cache for time series selectors.
    selector_result_cache: Option<SelectorResultCache>,
    /// Cache for range scan outputs in flat format.
    range_result_cache: Option<RangeResultCacheRef>,
    /// Configured capacity for range scan outputs in flat format.
    #[cfg(test)]
    range_result_cache_size: u64,
    /// Cache for index result.
    index_result_cache: Option<IndexResultCache>,
    /// Cache for prefilter result.
    prefilter_result_cache: Option<PrefilterResultCache>,
    /// Optional shared cache of immutable physical objects.
    #[cfg(feature = "enterprise")]
    remote_cache: Option<RemoteCacheRef>,
}

pub type CacheManagerRef = Arc<CacheManager>;

/// Default number of Narthex cache loads that run at once.
const DEFAULT_NARTHEX_LOAD_WORKERS: NonZeroUsize = NonZeroUsize::new(384).unwrap();

/// Internal override, read once when the engine starts its Narthex load pool.
const NARTHEX_LOAD_WORKERS_ENV: &str = "GREPTIME_NARTHEX_CACHE_LOAD_WORKERS";

fn narthex_load_workers(value: Option<&str>) -> NonZeroUsize {
    if let Some(value) = value {
        if let Ok(workers) = value.parse::<NonZeroUsize>()
            && workers.get() <= tokio::sync::Semaphore::MAX_PERMITS
        {
            return workers;
        }
        warn!("Invalid {NARTHEX_LOAD_WORKERS_ENV}={value:?}; using {DEFAULT_NARTHEX_LOAD_WORKERS}");
    }
    DEFAULT_NARTHEX_LOAD_WORKERS
}

impl CacheManager {
    fn narthex_load_pool(&self) -> &common_cache::LoadPool {
        self.narthex_load_pool.get_or_init(|| {
            let value = std::env::var(NARTHEX_LOAD_WORKERS_ENV).ok();
            common_cache::LoadPool::new(
                narthex_load_workers(value.as_deref()),
                common_runtime::spawn_global,
            )
        })
    }

    /// Returns a builder to build the cache.
    pub fn builder() -> CacheManagerBuilder {
        CacheManagerBuilder::default()
    }

    /// Gets fused SST metadata with metrics tracking for direct cache tests.
    #[cfg(test)]
    pub(crate) async fn get_sst_meta_data(
        &self,
        file_id: RegionFileId,
        metrics: &mut MetadataCacheMetrics,
        page_index_policy: PageIndexPolicy,
        runtime: &Runtime,
    ) -> Option<Arc<CachedSstMeta>> {
        let observation = self
            .observe_sst_meta(file_id, page_index_policy, metrics)
            .await;
        self.resolve_sst_meta(observation, file_id, metrics, page_index_policy, runtime)
            .await
    }

    async fn observe_sst_meta(
        &self,
        file_id: RegionFileId,
        page_index_policy: PageIndexPolicy,
        metrics: &mut MetadataCacheMetrics,
    ) -> SstMetaObservation {
        let cache_key = SstMetaKey(file_id.region_id(), file_id.file_id());
        let compact = self
            .get_compact_sst_meta(&cache_key)
            .filter(|metadata| metadata.satisfies_page_index_policy(page_index_policy));
        let decoded = self
            .get_decoded_sst_meta(file_id, page_index_policy)
            .await
            .filter(|metadata| metadata.satisfies_page_index_policy(page_index_policy));
        let observation = match (compact, decoded) {
            (_, Some(decoded)) => SstMetaObservation::Decoded(decoded),
            (Some(compact), None) => SstMetaObservation::Compact(compact),
            (None, None) => SstMetaObservation::Miss,
        };
        observation.record(metrics);
        observation
    }

    async fn resolve_sst_meta(
        &self,
        observation: SstMetaObservation,
        file_id: RegionFileId,
        metrics: &mut MetadataCacheMetrics,
        page_index_policy: PageIndexPolicy,
        runtime: &Runtime,
    ) -> Option<Arc<CachedSstMeta>> {
        match observation {
            SstMetaObservation::Decoded(decoded) => return Some(decoded),
            SstMetaObservation::Compact(compact) => {
                if let Some(decoded) = self
                    .decode_compact_sst_meta(file_id, &compact, runtime)
                    .await
                {
                    return Some(decoded);
                }
            }
            SstMetaObservation::Miss => {}
        }

        let key = IndexKey::new(file_id.region_id(), file_id.file_id(), FileType::Parquet);
        if let Some(write_cache) = &self.write_cache {
            let file_cache = write_cache.file_cache();
            if self.sst_meta_cache_enabled() {
                if let Some(metadata) = file_cache
                    .get_sst_meta_data(key, metrics, page_index_policy, runtime)
                    .await
                {
                    metrics.file_cache_hit += 1;
                    let decoded = metadata.decoded();
                    match metadata {
                        SstMetaPreparation::Prepared(metadata) => {
                            self.put_compact_sst_meta(file_id, metadata.compact);
                        }
                        SstMetaPreparation::DecodedOnly { encoding_error, .. } => {
                            warn!(
                                encoding_error;
                                "Failed to encode file-cached SST metadata for memory cache, region_id: {}, file_id: {}",
                                file_id.region_id(),
                                file_id.file_id()
                            );
                        }
                    }
                    return Some(decoded);
                }
            } else if let Some(decoded) = file_cache
                .get_decoded_sst_meta_data(key, metrics, page_index_policy, runtime)
                .await
            {
                metrics.file_cache_hit += 1;
                return Some(decoded);
            }
        }

        metrics.cache_miss += 1;
        None
    }

    async fn decode_compact_sst_meta(
        &self,
        file_id: RegionFileId,
        compact: &CompactSstMeta,
        runtime: &Runtime,
    ) -> Option<Arc<CachedSstMeta>> {
        match compact.decode(runtime).await {
            Ok(decoded) => Some(decoded),
            Err(err) => {
                warn!(err; "Failed to decode compact SST metadata, region_id: {}, file_id: {}", file_id.region_id(), file_id.file_id());
                self.remove_parquet_meta_data(file_id).await;
                None
            }
        }
    }

    /// Gets already-decoded SST metadata from in-memory cache.
    /// This method does not perform I/O.
    pub(crate) async fn get_sst_meta_data_from_mem_cache(
        &self,
        file_id: RegionFileId,
        page_index_policy: PageIndexPolicy,
    ) -> Option<Arc<CachedSstMeta>> {
        let value = self
            .get_sst_meta_data_from_mem_cache_inner(file_id, page_index_policy)
            .await;
        update_hit_miss(value, SST_META_DECODED_TYPE)
    }

    async fn get_sst_meta_data_from_mem_cache_inner(
        &self,
        file_id: RegionFileId,
        page_index_policy: PageIndexPolicy,
    ) -> Option<Arc<CachedSstMeta>> {
        self.get_decoded_sst_meta(file_id, page_index_policy).await
    }

    /// Gets cached [ParquetMetaData] from in-memory cache.
    /// This method does not perform I/O.
    pub async fn get_parquet_meta_data_from_mem_cache(
        &self,
        file_id: RegionFileId,
    ) -> Option<Arc<ParquetMetaData>> {
        self.get_sst_meta_data_from_mem_cache(file_id, PageIndexPolicy::Skip)
            .await
            .map(|metadata| metadata.parquet_metadata())
    }

    /// Puts fused SST metadata into the cache.
    pub(crate) async fn put_sst_meta_data(
        &self,
        file_id: RegionFileId,
        metadata: Arc<CachedSstMeta>,
    ) {
        if let Some(cache) = &self.sst_decoded_meta_cache {
            let key = SstDecodedMetaKey::new(file_id, metadata.page_index_policy);
            let value = SstMetaLoadResult::new(metadata, false, SstMetaResolution::default());
            cache.insert(key, DecodedMeta::Parquet(value).into()).await;
        }
    }

    /// Puts a compact SST metadata entry into the cache.
    pub(crate) fn put_compact_sst_meta(
        &self,
        file_id: RegionFileId,
        metadata: Arc<CompactSstMeta>,
    ) {
        let key = SstMetaKey(file_id.region_id(), file_id.file_id());
        if let Some(cache) = &self.sst_meta_cache {
            cache.insert(key, metadata);
        }
    }

    fn get_compact_sst_meta(&self, key: &SstMetaKey) -> Option<Arc<CompactSstMeta>> {
        self.sst_meta_cache.as_ref()?.get(key)
    }

    async fn get_decoded_sst_meta(
        &self,
        file_id: RegionFileId,
        requested: PageIndexPolicy,
    ) -> Option<Arc<CachedSstMeta>> {
        let cache = self.sst_decoded_meta_cache.as_ref()?;
        for policy in [
            PageIndexPolicy::Skip,
            PageIndexPolicy::Optional,
            PageIndexPolicy::Required,
        ] {
            // The key describes the loading request, while compact metadata may
            // already contain stronger page-index guarantees.
            if let Some(entry) = cache.get(&SstDecodedMetaKey::new(file_id, policy)).await
                && let DecodedMeta::Parquet(value) = entry.metadata
                && value.metadata.satisfies_page_index_policy(requested)
            {
                return Some(value.metadata.clone());
            }
        }
        None
    }

    /// Gets and decodes only the compact tier without promoting into the decoded cache.
    ///
    /// This is used by startup preloading so inspecting already-cached metadata cannot consume the
    /// decoded reservation and prematurely stop compact preloading.
    pub(crate) async fn get_compact_sst_meta_data(
        &self,
        file_id: RegionFileId,
        page_index_policy: PageIndexPolicy,
    ) -> Option<Arc<CachedSstMeta>> {
        let key = SstMetaKey(file_id.region_id(), file_id.file_id());
        let compact = self
            .get_compact_sst_meta(&key)
            .filter(|metadata| metadata.satisfies_page_index_policy(page_index_policy))?;
        match compact.decode(&common_runtime::global_runtime()).await {
            Ok(metadata) => Some(metadata),
            Err(err) => {
                warn!(err; "Failed to decode compact SST metadata, region_id: {}, file_id: {}", file_id.region_id(), file_id.file_id());
                self.remove_parquet_meta_data(file_id).await;
                None
            }
        }
    }

    /// Puts [ParquetMetaData] into the cache.
    pub async fn put_parquet_meta_data(
        &self,
        file_id: RegionFileId,
        metadata: Arc<ParquetMetaData>,
        region_metadata: Option<RegionMetadataRef>,
    ) {
        if self.sst_decoded_meta_cache.is_some() {
            let file_path = format!(
                "region_id={}, file_id={}",
                file_id.region_id(),
                file_id.file_id()
            );
            let page_index_policy = infer_loaded_page_index_policy(&metadata);
            match decode_sst_meta(
                &file_path,
                Arc::unwrap_or_clone(metadata),
                region_metadata,
                page_index_policy,
                &common_runtime::global_runtime(),
            )
            .await
            {
                Ok(metadata) => self.put_sst_meta_data(file_id, metadata).await,
                Err(err) => warn!(
                    err; "Failed to decode region metadata while caching parquet metadata, region_id: {}, file_id: {}",
                    file_id.region_id(),
                    file_id.file_id()
                ),
            }
        }
    }

    /// Removes [ParquetMetaData] from the cache.
    pub async fn remove_parquet_meta_data(&self, file_id: RegionFileId) {
        let key = SstMetaKey(file_id.region_id(), file_id.file_id());
        if let Some(cache) = &self.sst_meta_cache {
            cache.remove(&key);
        }
        if let Some(cache) = &self.sst_decoded_meta_cache {
            for policy in [
                PageIndexPolicy::Skip,
                PageIndexPolicy::Optional,
                PageIndexPolicy::Required,
            ] {
                cache
                    .invalidate(&SstDecodedMetaKey::new(file_id, policy))
                    .await;
            }
        }
    }

    /// Removes the decoded metadata of a deleted Narthex file. Call it after the last reader
    /// releases the file, or the reader may load the metadata again. A load still in flight can
    /// insert its entry afterwards, which then stays until the cache evicts it.
    ///
    /// A copied region keeps the file ids of its source, so this can also drop the entries of a
    /// live copy. The copy loads them again.
    pub(crate) async fn remove_narthex_meta_data(&self, file_id: FileId) {
        if let Some(cache) = &self.sst_decoded_meta_cache {
            for key in self.decoded_meta_usage.file_keys(file_id) {
                cache.invalidate(key.as_ref()).await;
            }
        }
    }

    /// Caches compact SST metadata only if it fits in the remaining capacity.
    ///
    /// Returns whether the metadata was cached.
    pub(crate) fn put_compact_sst_meta_if_fits(
        &self,
        file_id: RegionFileId,
        metadata: Arc<CompactSstMeta>,
    ) -> bool {
        let Some(cache) = &self.sst_meta_cache else {
            return false;
        };
        let key = SstMetaKey(file_id.region_id(), file_id.file_id());
        let _guard = self.sst_meta_preload_lock.lock().unwrap();
        // `weighted_size` does not include writes that are still pending.
        cache.run_pending_tasks();
        let size = cache.weighted_size() + u64::from(meta_cache_weight(&key, &metadata));
        if cache
            .policy()
            .max_capacity()
            .is_some_and(|capacity| size > capacity)
        {
            return false;
        }
        cache.insert(key, metadata);
        true
    }

    /// Returns true if the in-memory SST meta cache is enabled.
    pub(crate) fn sst_meta_cache_enabled(&self) -> bool {
        self.sst_meta_cache.is_some()
    }

    /// Whether newly written SST metadata should be prepared for later readers.
    pub(crate) fn sst_meta_cache_on_write_enabled(&self) -> bool {
        self.sst_meta_cache_enabled() && !self.disable_sst_meta_cache_on_write
    }

    /// Gets a vector with repeated value for specific `key`.
    pub fn get_repeated_vector(
        &self,
        data_type: &ConcreteDataType,
        value: &Value,
    ) -> Option<VectorRef> {
        self.vector_cache.as_ref().and_then(|vector_cache| {
            let value = vector_cache.get(&(data_type.clone(), value.clone()));
            update_hit_miss(value, VECTOR_TYPE)
        })
    }

    /// Puts a vector with repeated value into the cache.
    pub fn put_repeated_vector(&self, value: Value, vector: VectorRef) {
        if let Some(cache) = &self.vector_cache {
            let key = (vector.data_type(), value);
            CACHE_BYTES
                .with_label_values(&[VECTOR_TYPE])
                .add(vector_cache_weight(&key, &vector).into());
            cache.insert(key, vector);
        }
    }

    /// Evicts every puffin-related cache entry for the given file.
    pub async fn evict_puffin_cache(&self, file_id: RegionIndexId) {
        if let Some(cache) = &self.bloom_filter_index_cache {
            cache.invalidate_file(file_id.file_id());
        }

        if let Some(cache) = &self.inverted_index_cache {
            cache.invalidate_file(file_id.file_id());
        }

        if let Some(cache) = &self.index_result_cache {
            cache.invalidate_file(file_id.file_id());
        }

        if let Some(cache) = &self.puffin_metadata_cache {
            // Evict this exact generation across all storage scopes and paths.
            if let Err(err) = cache.invalidate_file(&file_id.to_string()) {
                warn!(err; "Failed to invalidate Puffin metadata, file_id: {file_id}");
            }
        }

        if let Some(write_cache) = &self.write_cache {
            write_cache
                .remove(IndexKey::new(
                    file_id.region_id(),
                    file_id.file_id(),
                    FileType::Puffin(file_id.version),
                ))
                .await;
        }
    }

    /// Gets result of for the selector.
    pub fn get_selector_result(
        &self,
        selector_key: &SelectorResultKey,
    ) -> Option<Arc<SelectorResultValue>> {
        self.selector_result_cache
            .as_ref()
            .and_then(|selector_result_cache| selector_result_cache.get(selector_key))
    }

    /// Puts result of the selector into the cache.
    pub fn put_selector_result(
        &self,
        selector_key: SelectorResultKey,
        result: Arc<SelectorResultValue>,
    ) {
        if let Some(cache) = &self.selector_result_cache {
            CACHE_BYTES
                .with_label_values(&[SELECTOR_RESULT_TYPE])
                .add(selector_result_cache_weight(&selector_key, &result).into());
            cache.insert(selector_key, result);
        }
    }

    /// Retires decoded range results when an SST leaves the current version.
    pub(crate) fn invalidate_range_results(&self, file_id: FileId) {
        if let Some(worker) = &self.range_result_cache {
            worker.invalidate_file(file_id);
        }
    }

    /// Gets cached result for range scan.
    #[cfg(test)]
    pub(crate) fn get_range_result(
        &self,
        key: &RangeScanCacheKey,
    ) -> Option<Arc<RangeScanCacheValue>> {
        self.range_result_cache
            .as_ref()
            .and_then(|cache| update_hit_miss(cache.get(key), RANGE_RESULT_TYPE))
    }

    /// Puts range scan result into cache.
    #[cfg(test)]
    pub(crate) fn put_range_result(
        &self,
        key: RangeScanCacheKey,
        result: Arc<RangeScanCacheValue>,
    ) {
        if let Some(cache) = &self.range_result_cache {
            cache.insert(key, result);
        }
    }

    /// Returns true if the range result cache is enabled.
    pub(crate) fn has_range_result_cache(&self) -> bool {
        self.range_result_cache.is_some()
    }

    /// Returns the number of cached range-scan entries held by this manager.
    pub fn range_result_cache_entry_count(&self) -> u64 {
        self.range_result_cache
            .as_ref()
            .map_or(0, |cache| cache.entry_count())
    }

    #[cfg(test)]
    pub(crate) fn range_result_cache_size(&self) -> usize {
        self.range_result_cache_size as usize
    }

    /// Gets the write cache.
    pub(crate) fn write_cache(&self) -> Option<&WriteCacheRef> {
        self.write_cache.as_ref()
    }

    /// Gets the optional shared cache. `None` keeps every read and write on the
    /// object store.
    #[cfg(feature = "enterprise")]
    pub(crate) fn remote_cache(&self) -> Option<&RemoteCacheRef> {
        self.remote_cache.as_ref()
    }

    pub(crate) fn inverted_index_cache(&self) -> Option<&InvertedIndexCacheRef> {
        self.inverted_index_cache.as_ref()
    }

    pub(crate) fn bloom_filter_index_cache(&self) -> Option<&BloomFilterIndexCacheRef> {
        self.bloom_filter_index_cache.as_ref()
    }

    pub(crate) fn puffin_metadata_cache(&self) -> Option<&PuffinMetadataCacheRef> {
        self.puffin_metadata_cache.as_ref()
    }

    pub(crate) fn index_result_cache(&self) -> Option<&IndexResultCache> {
        self.index_result_cache.as_ref()
    }

    pub(crate) fn get_prefilter_result(&self, key: &PrefilterKey) -> Option<Arc<BooleanBuffer>> {
        self.prefilter_result_cache
            .as_ref()
            .and_then(|cache| update_hit_miss(cache.get(key), PREFILTER_RESULT_TYPE))
    }

    /// Returns whether a prefilter result is cached, without counting a hit or a miss.
    pub(crate) fn contains_prefilter_result(&self, key: &PrefilterKey) -> bool {
        self.prefilter_result_cache
            .as_ref()
            .is_some_and(|cache| cache.contains_key(key))
    }

    pub(crate) fn put_prefilter_result(&self, key: PrefilterKey, result: Arc<BooleanBuffer>) {
        if let Some(cache) = &self.prefilter_result_cache {
            CACHE_BYTES
                .with_label_values(&[PREFILTER_RESULT_TYPE])
                .add(prefilter_result_cache_weight(&key, &result).into());
            cache.insert(key, result);
        }
    }
}

/// Increases selector cache miss metrics.
pub fn selector_result_cache_miss() {
    CACHE_MISS.with_label_values(&[SELECTOR_RESULT_TYPE]).inc()
}

/// Increases selector cache hit metrics.
pub fn selector_result_cache_hit() {
    CACHE_HIT.with_label_values(&[SELECTOR_RESULT_TYPE]).inc()
}

/// Builder to construct a [CacheManager].
#[derive(Default)]
pub struct CacheManagerBuilder {
    sst_meta_cache_size: u64,
    disable_sst_meta_cache_on_write: bool,
    vector_cache_size: u64,
    page_cache_size: u64,
    index_metadata_size: u64,
    index_content_size: u64,
    index_content_page_size: u64,
    index_result_cache_size: u64,
    prefilter_result_cache_size: u64,
    puffin_metadata_size: u64,
    write_cache: Option<WriteCacheRef>,
    #[cfg(feature = "enterprise")]
    remote_cache: Option<RemoteCacheRef>,
    selector_result_cache_size: u64,
    range_result_cache_size: u64,
}

impl CacheManagerBuilder {
    /// Sets meta cache size.
    pub fn sst_meta_cache_size(mut self, bytes: u64) -> Self {
        self.sst_meta_cache_size = bytes;
        self
    }

    /// Keeps read-side metadata caching without prewarming newly written SSTs.
    pub(crate) fn disable_sst_meta_cache_on_write(mut self) -> Self {
        self.disable_sst_meta_cache_on_write = true;
        self
    }

    /// Sets vector cache size.
    pub fn vector_cache_size(mut self, bytes: u64) -> Self {
        self.vector_cache_size = bytes;
        self
    }

    /// Sets page cache size.
    pub fn page_cache_size(mut self, bytes: u64) -> Self {
        self.page_cache_size = bytes;
        self
    }

    /// Sets write cache.
    pub fn write_cache(mut self, cache: Option<WriteCacheRef>) -> Self {
        self.write_cache = cache;
        self
    }

    /// Sets the optional shared cache of immutable physical objects.
    #[cfg(feature = "enterprise")]
    pub fn remote_cache(mut self, cache: Option<RemoteCacheRef>) -> Self {
        self.remote_cache = cache;
        self
    }

    /// Sets cache size for index metadata.
    pub fn index_metadata_size(mut self, bytes: u64) -> Self {
        self.index_metadata_size = bytes;
        self
    }

    /// Sets cache size for index content.
    pub fn index_content_size(mut self, bytes: u64) -> Self {
        self.index_content_size = bytes;
        self
    }

    /// Sets page size for index content.
    pub fn index_content_page_size(mut self, bytes: u64) -> Self {
        self.index_content_page_size = bytes;
        self
    }

    /// Sets cache size for index result.
    pub fn index_result_cache_size(mut self, bytes: u64) -> Self {
        self.index_result_cache_size = bytes;
        self
    }

    /// Sets cache size for prefilter result.
    pub fn prefilter_result_cache_size(mut self, bytes: u64) -> Self {
        self.prefilter_result_cache_size = bytes;
        self
    }

    /// Sets cache size for puffin metadata.
    pub fn puffin_metadata_size(mut self, bytes: u64) -> Self {
        self.puffin_metadata_size = bytes;
        self
    }

    /// Sets selector result cache size.
    pub fn selector_result_cache_size(mut self, bytes: u64) -> Self {
        self.selector_result_cache_size = bytes;
        self
    }

    /// Sets range result cache size.
    pub fn range_result_cache_size(mut self, bytes: u64) -> Self {
        self.range_result_cache_size = bytes;
        self
    }

    /// Builds the [CacheManager].
    pub fn build(self) -> CacheManager {
        self.build_with_sst_meta_size_metric(CACHE_BYTES.bind(&[SST_META_TYPE]))
    }

    /// Builds a manager with a fixed SST page size independent of the environment.
    #[cfg(test)]
    pub(crate) fn build_with_page_cache(self, capacity: u64, page_size: u64) -> CacheManager {
        CacheManager {
            page_cache: Some(SstPageCache::new(capacity, page_size)),
            ..self.build()
        }
    }

    fn build_with_sst_meta_size_metric(
        self,
        sst_meta_size_metric: CacheSizeMetric,
    ) -> CacheManager {
        // Reserve a quarter of the configured capacity for the compact authoritative tier. This
        // prevents decoded acceleration entries from evicting metadata that would require storage
        // I/O to recover. A decoded Parquet footer takes several times the memory of its compact
        // form, and Narthex metadata only uses the decoded tier. Both reservations together equal
        // the configured limit.
        let compact_meta_capacity = self.sst_meta_cache_size.div_ceil(4);
        let decoded_meta_capacity = self.sst_meta_cache_size - compact_meta_capacity;
        let sst_meta_cache = (compact_meta_capacity != 0).then(|| {
            Cache::builder()
                .max_capacity(compact_meta_capacity)
                .weigher(meta_cache_weight)
                .eviction_listener(|_k, _v, cause| {
                    CACHE_EVICTION
                        .with_label_values(&[SST_META_TYPE, removal_cause_str(cause)])
                        .inc();
                })
                .build()
        });
        let sst_meta_size_registration = sst_meta_cache
            .clone()
            .map(|cache| sst_meta_size_metric.register(move || cache.weighted_size()));
        let decoded_meta_usage = Arc::new(DecodedMetaUsage::default());
        let sst_decoded_meta_cache = (decoded_meta_capacity != 0)
            .then(|| new_decoded_meta_cache(decoded_meta_capacity, &decoded_meta_usage));
        let decoded_meta_usage_registrations = if sst_decoded_meta_cache.is_some() {
            decoded_meta_usage.register()
        } else {
            Vec::new()
        };
        let columnar_load_metrics = (decoded_meta_capacity > 0)
            .then(|| crate::metrics::cache_loading_metrics(COLUMNAR_META));
        let vector_cache = (self.vector_cache_size != 0).then(|| {
            Cache::builder()
                .max_capacity(self.vector_cache_size)
                .weigher(vector_cache_weight)
                .eviction_listener(|k, v, cause| {
                    let size = vector_cache_weight(&k, &v);
                    CACHE_BYTES
                        .with_label_values(&[VECTOR_TYPE])
                        .sub(size.into());
                    CACHE_EVICTION
                        .with_label_values(&[VECTOR_TYPE, removal_cause_str(cause)])
                        .inc();
                })
                .build()
        });
        let page_cache =
            (self.page_cache_size != 0).then(|| SstPageCache::from_env(self.page_cache_size));
        let inverted_index_cache = InvertedIndexCache::new(
            self.index_metadata_size,
            self.index_content_size,
            self.index_content_page_size,
        );
        // TODO(ruihang): check if it's ok to reuse the same param with inverted index
        let bloom_filter_index_cache = BloomFilterIndexCache::new(
            self.index_metadata_size,
            self.index_content_size,
            self.index_content_page_size,
        );
        let index_result_cache = (self.index_result_cache_size != 0)
            .then(|| IndexResultCache::new(self.index_result_cache_size));
        let prefilter_result_cache = (self.prefilter_result_cache_size != 0)
            .then(|| new_prefilter_result_cache(self.prefilter_result_cache_size));
        let puffin_metadata_cache =
            PuffinMetadataCache::new(self.puffin_metadata_size, &CACHE_BYTES)
                .with_load_metrics(crate::metrics::cache_loading_metrics("puffin_metadata"));
        let selector_result_cache = (self.selector_result_cache_size != 0).then(|| {
            Cache::builder()
                .max_capacity(self.selector_result_cache_size)
                .weigher(selector_result_cache_weight)
                .eviction_listener(|k, v, cause| {
                    let size = selector_result_cache_weight(&k, &v);
                    CACHE_BYTES
                        .with_label_values(&[SELECTOR_RESULT_TYPE])
                        .sub(size.into());
                    CACHE_EVICTION
                        .with_label_values(&[SELECTOR_RESULT_TYPE, removal_cause_str(cause)])
                        .inc();
                })
                .build()
        });
        let range_result_cache = (self.range_result_cache_size != 0)
            .then(|| range_cache::RangeResultCache::new(self.range_result_cache_size));
        CacheManager {
            sst_meta_cache,
            sst_meta_preload_lock: Mutex::default(),
            _sst_meta_size_registration: sst_meta_size_registration,
            disable_sst_meta_cache_on_write: self.disable_sst_meta_cache_on_write,
            sst_decoded_meta_cache: sst_decoded_meta_cache.map(Arc::new),
            decoded_meta_usage,
            _decoded_meta_usage_registrations: decoded_meta_usage_registrations,
            narthex_load_pool: OnceLock::new(),
            columnar_load_metrics,
            vector_cache,
            page_cache,
            write_cache: self.write_cache,
            #[cfg(feature = "enterprise")]
            remote_cache: self.remote_cache,
            inverted_index_cache: Some(Arc::new(inverted_index_cache)),
            bloom_filter_index_cache: Some(Arc::new(bloom_filter_index_cache)),
            puffin_metadata_cache: Some(Arc::new(puffin_metadata_cache)),
            selector_result_cache,
            range_result_cache,
            #[cfg(test)]
            range_result_cache_size: self.range_result_cache_size,
            index_result_cache,
            prefilter_result_cache,
        }
    }
}

fn new_decoded_meta_cache(capacity: u64, usage: &Arc<DecodedMetaUsage>) -> SstDecodedMetaCache {
    let usage = usage.clone();
    common_cache::Cache::new(
        "sst_decoded_metadata",
        capacity,
        move |key, value: &MetaValue| value.register(key, &usage),
        |_key, _value, cause| {
            CACHE_EVICTION
                .with_label_values(&[SST_META_DECODED_TYPE, cause.as_str()])
                .inc();
        },
    )
    .with_size_metric(CACHE_BYTES.bind(&[SST_META_DECODED_TYPE]))
    .with_metrics(crate::metrics::cache_loading_metrics(SST_META_DECODED_TYPE))
}

fn meta_cache_weight(k: &SstMetaKey, v: &Arc<CompactSstMeta>) -> u32 {
    // We ignore the size of `Arc`. Region metadata is already present in the compressed Parquet
    // stream and is materialized only in the decoded acceleration tier.
    let size = k.estimated_size() + mem::size_of::<CompactSstMeta>() + v.encoded_metadata.len();
    u32::try_from(size).unwrap_or(u32::MAX)
}

fn decoded_meta_cache_weight(k: &SstDecodedMetaKey, v: &Arc<SstMetaLoadResult>) -> u32 {
    SstMetaLoadResult::weight(k, &v.metadata)
}

fn vector_cache_weight(_k: &(ConcreteDataType, Value), v: &VectorRef) -> u32 {
    // We ignore the heap size of `Value`.
    (mem::size_of::<ConcreteDataType>() + mem::size_of::<Value>() + v.memory_size()) as u32
}

fn selector_result_cache_weight(k: &SelectorResultKey, v: &Arc<SelectorResultValue>) -> u32 {
    (mem::size_of_val(k) + v.estimated_size()) as u32
}

fn range_result_cache_weight(k: &RangeScanCacheKey, v: &Arc<RangeScanCacheValue>) -> u32 {
    (k.estimated_size() + v.estimated_size()) as u32
}

/// Updates cache hit/miss metrics.
fn update_hit_miss<T>(value: Option<T>, cache_type: &str) -> Option<T> {
    if value.is_some() {
        CACHE_HIT.with_label_values(&[cache_type]).inc();
    } else {
        CACHE_MISS.with_label_values(&[cache_type]).inc();
    }
    value
}

/// Cache key (region id, file id) for SST meta.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct SstMetaKey(RegionId, FileId);

impl SstMetaKey {
    /// Returns memory used by the key (estimated).
    fn estimated_size(&self) -> usize {
        mem::size_of::<Self>()
    }
}

/// Cache key for time series row selector result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SelectorResultKey {
    /// Id of the SST file.
    pub file_id: FileId,
    /// Index of the row group.
    pub row_group_idx: usize,
    /// Time series row selector.
    pub selector: TimeSeriesRowSelector,
}

/// Result stored in the selector result cache.
pub enum SelectorResult {
    /// Batches in the primary key format.
    PrimaryKey(Vec<Batch>),
    /// Record batches in the flat format.
    Flat(Vec<RecordBatch>),
}

/// Cached result for time series row selector.
pub struct SelectorResultValue {
    /// Batches of rows selected by the selector.
    pub result: SelectorResult,
    /// The read columns of rows.
    pub read_cols: ParquetReadColumns,
    /// JSON2 target types used by flat-format reads.
    ///
    /// JSON2 projection is query-driven; the same parquet columns can produce
    /// different cached batches under different type hints.
    pub json_target_types: JsonTargetTypes,
    /// Sequence the reader wrote into the cached rows, which a reader with another
    /// sequence must not reuse. A foreign SST gets the sequence of the region reading it.
    pub override_sequence: Option<SequenceNumber>,
}

impl SelectorResultValue {
    /// Creates a new selector result value with primary key format.
    pub fn new(result: Vec<Batch>, read_cols: ParquetReadColumns) -> SelectorResultValue {
        SelectorResultValue {
            result: SelectorResult::PrimaryKey(result),
            read_cols,
            json_target_types: Arc::default(),
            override_sequence: None,
        }
    }

    /// Creates a new selector result value with flat format.
    pub fn new_flat(
        result: Vec<RecordBatch>,
        read_cols: ParquetReadColumns,
        json_target_types: JsonTargetTypes,
        override_sequence: Option<SequenceNumber>,
    ) -> SelectorResultValue {
        SelectorResultValue {
            result: SelectorResult::Flat(result),
            read_cols,
            json_target_types,
            override_sequence,
        }
    }

    /// Returns memory used by the value (estimated).
    fn estimated_size(&self) -> usize {
        let result_size: usize = match &self.result {
            SelectorResult::PrimaryKey(batches) => {
                batches.iter().map(|batch| batch.memory_size()).sum()
            }
            SelectorResult::Flat(batches) => batches.iter().map(record_batch_estimated_size).sum(),
        };
        result_size
            + self.json_target_types.len() * (size_of::<ColumnId>() + size_of::<JsonNativeType>())
    }
}

/// A caller's memory observation. Holding the entry avoids a second lookup after coordination.
pub(crate) enum SstMetaObservation {
    Decoded(Arc<CachedSstMeta>),
    Compact(Arc<CompactSstMeta>),
    Miss,
}

impl SstMetaObservation {
    fn record(&self, metrics: &mut MetadataCacheMetrics) {
        match self {
            Self::Decoded(_) | Self::Compact(_) => {
                metrics.mem_cache_hit += 1;
                CACHE_HIT.with_label_values(&[SST_META_TYPE]).inc();
                match self {
                    Self::Decoded(_) => CACHE_HIT.with_label_values(&[SST_META_DECODED_TYPE]).inc(),
                    _ => CACHE_MISS.with_label_values(&[SST_META_DECODED_TYPE]).inc(),
                }
            }
            Self::Miss => CACHE_MISS.with_label_values(&[SST_META_TYPE]).inc(),
        }
    }
}

/// Resolved cache source, not physical I/O. Also returned when the subsequent load fails.
/// A caller that observed a memory miss can find a completed value at the native recheck;
/// it reuses that value's source without executing its initializer. This does not prove
/// that the caller waited for an in-flight load or performed a file-cache lookup.
/// Ordinary memory hits return before this resolution is applied.
/// A default value means no file-cache resolution was needed (or known).
#[derive(Clone, Copy, Default)]
pub(crate) struct SstMetaResolution {
    pub(crate) file_cache_hit: usize,
    pub(crate) cache_miss: usize,
}

struct SstMetaLoadError {
    source: Arc<crate::error::Error>,
    resolution: SstMetaResolution,
}

/// Metadata returned by a shared load. Cache hits ignore the original load's miss flag.
struct SstMetaLoadResult {
    metadata: Arc<CachedSstMeta>,
    /// Preserves background-download eligibility for all requests sharing a storage load.
    cache_miss: bool,
    resolution: SstMetaResolution,
}

impl SstMetaLoadResult {
    fn weight(key: &SstDecodedMetaKey, metadata: &CachedSstMeta) -> u32 {
        let size = size_of_val(key)
            .saturating_add(size_of::<Self>())
            .saturating_add(size_of::<UsageRegistration>())
            .saturating_add(2 * size_of::<usize>())
            .saturating_add(size_of::<CachedSstMeta>())
            .saturating_add(metadata.parquet_metadata_size)
            .saturating_add(metadata.region_metadata_weight)
            .saturating_add(metadata.path_stats_weight);
        u32::try_from(size).unwrap_or(u32::MAX)
    }

    fn new(
        metadata: Arc<CachedSstMeta>,
        cache_miss: bool,
        resolution: SstMetaResolution,
    ) -> Arc<Self> {
        Arc::new(Self {
            metadata,
            cache_miss,
            resolution,
        })
    }
}

/// Separates loads that require different page-index guarantees.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum SstDecodedMetaKey {
    Parquet {
        file: SstMetaKey,
        policy: mem::Discriminant<PageIndexPolicy>,
    },
    Narthex(MetadataIdentity),
}

impl SstDecodedMetaKey {
    fn new(file: RegionFileId, policy: PageIndexPolicy) -> Self {
        Self::Parquet {
            file: SstMetaKey(file.region_id(), file.file_id()),
            policy: mem::discriminant(&policy),
        }
    }
}

/// Maps (region id, file id) to compact SST metadata.
type SstMetaCache = Cache<SstMetaKey, Arc<CompactSstMeta>>;
/// Maps (region id, file id) to decoded SST metadata retained as an acceleration tier.
type SstDecodedMetaCache = common_cache::Cache<SstDecodedMetaKey, MetaValue>;

/// A value of the decoded metadata cache.
#[derive(Clone)]
struct MetaValue {
    metadata: DecodedMeta,
    /// Set when the cache weighs the value.
    registration: Arc<OnceLock<UsageRegistration>>,
}

#[derive(Clone)]
enum DecodedMeta {
    Parquet(Arc<SstMetaLoadResult>),
    Narthex(DecodedValue),
}

impl From<DecodedMeta> for MetaValue {
    fn from(metadata: DecodedMeta) -> Self {
        Self {
            metadata,
            registration: Arc::default(),
        }
    }
}

impl MetaValue {
    /// Returns the weight of the value and records it in `usage` until the value is dropped.
    fn register(&self, key: &SstDecodedMetaKey, usage: &Arc<DecodedMetaUsage>) -> u32 {
        let weight = match &self.metadata {
            DecodedMeta::Parquet(value) => decoded_meta_cache_weight(key, value),
            DecodedMeta::Narthex(value) => value.weight,
        };
        self.registration
            .get_or_init(|| UsageRegistration::new(usage.clone(), key, weight));
        weight
    }
}

/// Counts one value in [`DecodedMetaUsage`] for as long as the value is alive.
///
/// The backend weighs a value before it waits for the lock of the key and reports no removal if
/// the insertion is cancelled there, so the usage cannot follow its callbacks.
struct UsageRegistration {
    usage: Arc<DecodedMetaUsage>,
    kind: usize,
    /// The key in the file index. Parquet keys are not indexed, as they follow from the file id.
    file_key: Option<(FileId, Arc<SstDecodedMetaKey>)>,
    weight: u32,
}

impl UsageRegistration {
    fn new(usage: Arc<DecodedMetaUsage>, key: &SstDecodedMetaKey, weight: u32) -> Self {
        let kind = decoded_meta_kind(key);
        let file_key = match key {
            SstDecodedMetaKey::Parquet { .. } => None,
            SstDecodedMetaKey::Narthex(identity) => {
                Some((identity.file_id(), Arc::new(key.clone())))
            }
        };
        {
            let mut entries = usage.0.lock().unwrap();
            let kind = &mut entries.kinds[kind];
            kind.entries += 1;
            kind.bytes += u64::from(weight);
            if let Some((file_id, key)) = &file_key {
                let keys = entries.files.entry(*file_id).or_default();
                *keys.entry(key.clone()).or_default() += 1;
            }
        }
        Self {
            usage,
            kind,
            file_key,
            weight,
        }
    }
}

impl Drop for UsageRegistration {
    fn drop(&mut self) {
        let mut entries = self.usage.0.lock().unwrap();
        let kind = &mut entries.kinds[self.kind];
        kind.entries -= 1;
        kind.bytes -= u64::from(self.weight);
        let Some((file_id, key)) = &self.file_key else {
            return;
        };
        let Some(keys) = entries.files.get_mut(file_id) else {
            return;
        };
        if let Some(values) = keys.get_mut(key) {
            *values -= 1;
            if *values == 0 {
                keys.remove(key);
            }
        }
        if keys.is_empty() {
            entries.files.remove(file_id);
        } else if keys.len() < keys.capacity() / 4 {
            // Entry weights only cover live keys, and a map never shrinks by itself.
            keys.shrink_to(keys.len() * 2);
        }
    }
}

/// Live values of one decoded metadata cache by kind and by file.
#[derive(Default)]
struct DecodedMetaUsage(Mutex<DecodedMetaEntries>);

#[derive(Default)]
struct DecodedMetaEntries {
    kinds: [KindUsage; DECODED_META_KINDS.len()],
    /// Keys of each Narthex file with their number of live values, to drop the entries when the file is
    /// deleted. Invalidating by predicate instead makes every cache hit evaluate it until the
    /// whole cache is scanned.
    files: HashMap<FileId, HashMap<Arc<SstDecodedMetaKey>, usize>>,
}

#[derive(Clone, Copy, Default)]
struct KindUsage {
    entries: u64,
    bytes: u64,
}

const DECODED_META_KINDS: [&str; 8] = [
    "parquet",
    "series_catalog",
    "samples_tails",
    "series_trailer",
    "samples_directory",
    "samples_key_frame",
    "series_page",
    "samples_page",
];

/// Returns the index of the key's kind in [`DECODED_META_KINDS`].
fn decoded_meta_kind(key: &SstDecodedMetaKey) -> usize {
    match key {
        SstDecodedMetaKey::Parquet { .. } => 0,
        SstDecodedMetaKey::Narthex(identity) => match identity {
            MetadataIdentity::SeriesCatalog(_) => 1,
            MetadataIdentity::SamplesTails(_) => 2,
            MetadataIdentity::SeriesTrailer(_) => 3,
            MetadataIdentity::SamplesDirectory(_) => 4,
            MetadataIdentity::SamplesKeyFrame { .. } => 5,
            MetadataIdentity::SeriesPage { .. } => 6,
            MetadataIdentity::SamplesPage { .. } => 7,
        },
    }
}

impl DecodedMetaUsage {
    fn file_keys(&self, file_id: FileId) -> Vec<Arc<SstDecodedMetaKey>> {
        let entries = self.0.lock().unwrap();
        let keys = entries.files.get(&file_id);
        keys.into_iter()
            .flat_map(|keys| keys.keys().cloned())
            .collect()
    }

    fn register(self: &Arc<Self>) -> Vec<CacheSizeRegistration> {
        DECODED_META_KINDS
            .iter()
            .enumerate()
            .flat_map(|(index, kind)| {
                let (entries, bytes) = (self.clone(), self.clone());
                [
                    SST_META_DECODED_ENTRIES
                        .bind(&[kind])
                        .register(move || entries.0.lock().unwrap().kinds[index].entries),
                    SST_META_DECODED_BYTES
                        .bind(&[kind])
                        .register(move || bytes.0.lock().unwrap().kinds[index].bytes),
                ]
            })
            .collect()
    }
}

/// Maps [Value] to a vector that holds this value repeatedly.
///
/// e.g. `"hello" => ["hello", "hello", "hello"]`
type VectorCache = Cache<(ConcreteDataType, Value), VectorRef>;
/// Maps (file id, row group id, time series row selector) to [SelectorResultValue].
type SelectorResultCache = Cache<SelectorResultKey, Arc<SelectorResultValue>>;
/// Maps partition-range scan key to cached flat batches.
type RangeResultCacheRef = Arc<range_cache::RangeResultCache>;

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use api::v1::SemanticType;
    use api::v1::index::{BloomFilterMeta, InvertedIndexMetas};
    use common_query::json_get::JsonPathSegment;
    use datatypes::schema::ColumnSchema;
    use datatypes::vectors::Int64Vector;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::KeyValue;
    use parquet::file::page_index::offset_index::{OffsetIndexMetaData, PageLocation};
    use parquet::file::properties::WriterProperties;
    use puffin::file_metadata::FileMetadata;
    use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
    use store_api::storage::ColumnId;

    use super::*;
    use crate::cache::index::bloom_filter_index::Tag;
    use crate::cache::index::result_cache::PredicateKey;
    use crate::cache::test_util::{
        parquet_meta, sst_parquet_meta, sst_parquet_meta_with_region_metadata,
    };
    use crate::read::range_cache::{RangeScanCacheKey, ScanRequestFingerprintBuilder};
    use crate::read::read_columns::ReadColumns;
    use crate::sst::parquet::JSON2_REMAINDER_PATHS_KEY;
    use crate::sst::parquet::json_path_stats::PathStatsBuilder;
    use crate::sst::parquet::json_path_stats::test_util::json2_batch_with_key;
    use crate::sst::parquet::row_selection::RowGroupSelection;

    #[test]
    fn test_narthex_load_workers() {
        let default = DEFAULT_NARTHEX_LOAD_WORKERS;
        assert_eq!(narthex_load_workers(None), default);
        assert_eq!(narthex_load_workers(Some("3")).get(), 3);
        for invalid in ["0", "-1", "many", &usize::MAX.to_string()] {
            assert_eq!(narthex_load_workers(Some(invalid)), default);
        }
    }

    #[test]
    fn test_find_shared_page_source() {
        let source = Arc::new(
            UnexpectedSnafu {
                reason: "page read failed",
            }
            .build(),
        );
        let direct = io::Error::other(source.clone());
        let nested = io::Error::other(Arc::new(io::Error::other(direct)));
        let retained = find_shared_page_source::<crate::error::Error>(&nested).unwrap();
        assert!(Arc::ptr_eq(&source, &retained));
        assert!(
            find_shared_page_source::<crate::error::Error>(&io::Error::other("untyped error"))
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_disable_cache() {
        let cache = CacheManager::default();
        assert!(cache.sst_meta_cache.is_none());
        assert!(cache.sst_decoded_meta_cache.is_none());
        assert!(cache.vector_cache.is_none());
        assert!(cache.page_cache.is_none());

        let region_id = RegionId::new(1, 1);
        let file_id = RegionFileId::new(region_id, FileId::random());
        let metadata = parquet_meta();
        let mut metrics = MetadataCacheMetrics::default();
        cache.put_parquet_meta_data(file_id, metadata, None).await;
        assert!(
            cache
                .get_sst_meta_data(
                    file_id,
                    &mut metrics,
                    Default::default(),
                    &common_runtime::global_runtime()
                )
                .await
                .is_none()
        );

        let value = Value::Int64(10);
        let vector: VectorRef = Arc::new(Int64Vector::from_slice([10, 10, 10, 10]));
        cache.put_repeated_vector(value.clone(), vector.clone());
        assert!(
            cache
                .get_repeated_vector(&ConcreteDataType::int64_datatype(), &value)
                .is_none()
        );

        assert!(cache.page_cache.is_none());

        assert!(cache.write_cache().is_none());
    }

    #[tokio::test]
    async fn test_sst_meta_load_coalescing() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let manager = Arc::new(CacheManager::builder().sst_meta_cache_size(2).build());
        let strategy = CacheStrategy::EnableAll(manager.clone());
        let (metadata, region) = sst_parquet_meta();
        let metadata = Arc::new(
            CachedSstMeta::try_new("test.parquet", Arc::unwrap_or_clone(metadata)).unwrap(),
        );
        let file_id = RegionFileId::new(region.region_id, FileId::random());
        let calls = AtomicUsize::new(0);
        let gate = tokio::sync::Notify::new();
        let load = || async {
            calls.fetch_add(1, Ordering::Relaxed);
            gate.notified().await;
            Ok((metadata.clone(), true))
        };
        let mut first =
            Box::pin(strategy.get_or_load_sst_meta(file_id, PageIndexPolicy::Skip, load()));
        let mut second =
            Box::pin(strategy.get_or_load_sst_meta(file_id, PageIndexPolicy::Skip, load()));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert_eq!(1, calls.load(Ordering::Relaxed));
        gate.notify_waiters();
        let (first, second) = tokio::join!(first, second);
        let first = first.unwrap();
        let second = second.unwrap();
        assert!(Arc::ptr_eq(&first.0, &second.0));
        assert!(
            first.1 && second.1,
            "all waiters preserve the remote miss flag"
        );

        // Moka applies capacity limits during maintenance, not synchronously on insertion.
        manager
            .sst_decoded_meta_cache
            .as_ref()
            .unwrap()
            .run_pending_tasks()
            .await;
        // An entry larger than the decoded reservation must not be retained.
        let mut next =
            Box::pin(strategy.get_or_load_sst_meta(file_id, PageIndexPolicy::Skip, load()));
        assert!(futures::poll!(&mut next).is_pending());
        assert_eq!(2, calls.load(Ordering::Relaxed));
        drop(next);
        manager
            .sst_decoded_meta_cache
            .as_ref()
            .unwrap()
            .run_pending_tasks()
            .await;
        assert_eq!(
            0,
            manager
                .sst_decoded_meta_cache
                .as_ref()
                .unwrap()
                .entry_count()
        );
    }

    #[tokio::test]
    async fn test_compact_sst_meta_stronger_policy_reused_from_skip_key() {
        for policy in [PageIndexPolicy::Optional, PageIndexPolicy::Required] {
            let manager = Arc::new(
                CacheManager::builder()
                    .sst_meta_cache_size(1024 * 1024)
                    .build(),
            );
            let strategy = CacheStrategy::EnableAll(manager.clone());
            let (metadata, region) = sst_parquet_meta();
            let file_id = RegionFileId::new(region.region_id, FileId::random());
            let prepared = prepare_sst_meta(
                "test.parquet",
                with_offset_indexes(Arc::unwrap_or_clone(metadata)),
                None,
                policy,
                &common_runtime::global_runtime(),
            )
            .await
            .unwrap();
            let SstMetaPreparation::Prepared(prepared) = prepared else {
                panic!("valid metadata should produce a compact entry");
            };
            manager.put_compact_sst_meta(file_id, prepared.compact);
            let mut metrics = MetadataCacheMetrics::default();
            let observation = strategy
                .observe_sst_meta(file_id, PageIndexPolicy::Skip, &mut metrics)
                .await;
            assert!(matches!(&observation, SstMetaObservation::Compact(_)));
            let (decoded, _) = strategy
                .get_or_load_sst_meta(file_id, PageIndexPolicy::Skip, async {
                    let value = strategy
                        .resolve_sst_meta(
                            observation,
                            file_id,
                            &mut MetadataCacheMetrics::default(),
                            PageIndexPolicy::Skip,
                        )
                        .await
                        .expect("compact entry must decode without storage I/O");
                    Ok((value, false))
                })
                .await
                .unwrap();
            assert!(decoded.satisfies_page_index_policy(policy));
            let cache = manager.sst_decoded_meta_cache.as_ref().unwrap();
            cache.run_pending_tasks().await;
            let weight = cache.weighted_size();
            assert_eq!(cache.entry_count(), 1);

            // Losing the compact copy must not force another decode or storage load.
            manager
                .sst_meta_cache
                .as_ref()
                .unwrap()
                .invalidate(&SstMetaKey(file_id.region_id(), file_id.file_id()));
            for requested in [PageIndexPolicy::Optional, policy] {
                let mut metrics = MetadataCacheMetrics::default();
                let observation = strategy
                    .observe_sst_meta(file_id, requested, &mut metrics)
                    .await;
                let SstMetaObservation::Decoded(cached) = observation else {
                    panic!("the completed Skip-key entry already satisfies this request");
                };
                assert!(Arc::ptr_eq(&decoded, &cached));
                assert_eq!(metrics.mem_cache_hit, 1);
                assert_eq!(metrics.cache_miss, 0);
            }
            cache.run_pending_tasks().await;
            assert_eq!(cache.entry_count(), 1);
            assert_eq!(cache.weighted_size(), weight);
            assert!(
                cache
                    .get(&SstDecodedMetaKey::new(file_id, PageIndexPolicy::Optional))
                    .await
                    .is_none()
            );
            assert!(
                cache
                    .get(&SstDecodedMetaKey::new(file_id, PageIndexPolicy::Required))
                    .await
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn test_async_sst_meta_policy_reuse_and_invalidation() {
        let manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .build(),
        );
        let strategy = CacheStrategy::EnableAll(manager.clone());
        let (parquet_metadata, region) = sst_parquet_meta();
        let file_id = RegionFileId::new(region.region_id, FileId::random());
        let policies = [
            PageIndexPolicy::Skip,
            PageIndexPolicy::Optional,
            PageIndexPolicy::Required,
        ];
        for loaded in policies {
            let metadata = Arc::new(
                CachedSstMeta::try_new_with_page_index_policy(
                    "test.parquet",
                    (*parquet_metadata).clone(),
                    None,
                    loaded,
                )
                .unwrap(),
            );
            let (result, miss) = strategy
                .get_or_load_sst_meta(file_id, loaded, async { Ok((metadata.clone(), true)) })
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&metadata, &result));
            assert!(miss);
            for requested in policies {
                let mut metrics = MetadataCacheMetrics::default();
                let cached = strategy
                    .observe_sst_meta(file_id, requested, &mut metrics)
                    .await;
                let cached = match cached {
                    SstMetaObservation::Decoded(value) => Some(value),
                    _ => None,
                };
                assert_eq!(
                    satisfies_page_index_policy(loaded, requested),
                    cached.is_some()
                );
                if let Some(cached) = cached {
                    assert!(Arc::ptr_eq(&metadata, &cached));
                    assert_eq!(1, metrics.mem_cache_hit);
                }
            }
            manager.remove_parquet_meta_data(file_id).await;
        }

        // Populate all policy keys before removing the file, not just the last inserted key.
        for loaded in policies {
            let metadata = Arc::new(
                CachedSstMeta::try_new_with_page_index_policy(
                    "test.parquet",
                    (*parquet_metadata).clone(),
                    None,
                    loaded,
                )
                .unwrap(),
            );
            manager.put_sst_meta_data(file_id, metadata).await;
        }
        manager.remove_parquet_meta_data(file_id).await;
        for requested in policies {
            assert!(
                manager
                    .get_sst_meta_data_from_mem_cache(file_id, requested)
                    .await
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn test_sst_meta_load_cancellation_and_policy_isolation() {
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .build(),
        ));
        let (metadata, region) = sst_parquet_meta();
        let metadata = Arc::new(
            CachedSstMeta::try_new("test.parquet", Arc::unwrap_or_clone(metadata)).unwrap(),
        );
        let file_id = RegionFileId::new(region.region_id, FileId::random());
        let mut first = Box::pin(strategy.get_or_load_sst_meta(
            file_id,
            PageIndexPolicy::Skip,
            std::future::pending(),
        ));
        assert!(futures::poll!(&mut first).is_pending());
        // A different policy or file does not wait for this load.
        for (id, policy) in [
            (file_id, PageIndexPolicy::Optional),
            (file_id, PageIndexPolicy::Required),
            (
                RegionFileId::new(region.region_id, FileId::random()),
                PageIndexPolicy::Skip,
            ),
        ] {
            let mut independent = Box::pin(
                strategy.get_or_load_sst_meta(id, policy, async { Ok((metadata.clone(), false)) }),
            );
            assert!(futures::poll!(&mut independent).is_ready());
        }
        let mut waiter = Box::pin(strategy.get_or_load_sst_meta(
            file_id,
            PageIndexPolicy::Skip,
            async { Ok((metadata.clone(), false)) },
        ));
        assert!(futures::poll!(&mut waiter).is_pending());
        drop(first);
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
            .await
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&metadata, &result.0));
    }

    #[tokio::test]
    async fn test_sst_meta_load_failure_retry_and_disabled_cache() {
        use common_error::ext::ErrorExt;

        let manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .build(),
        );
        let strategy = CacheStrategy::EnableAll(manager);
        let (metadata, region) = sst_parquet_meta();
        let metadata = Arc::new(
            CachedSstMeta::try_new("test.parquet", Arc::unwrap_or_clone(metadata)).unwrap(),
        );
        let file_id = RegionFileId::new(region.region_id, FileId::random());
        let gate = tokio::sync::Notify::new();
        let mut first = Box::pin(strategy.get_or_load_observed_sst_meta(
            file_id,
            PageIndexPolicy::Skip,
            async {
                gate.notified().await;
                (
                    UnexpectedSnafu {
                        reason: "load failed",
                    }
                    .fail(),
                    SstMetaResolution {
                        file_cache_hit: 0,
                        cache_miss: 1,
                    },
                )
            },
        ));
        let mut waiter = Box::pin(strategy.get_or_load_observed_sst_meta(
            file_id,
            PageIndexPolicy::Skip,
            async { panic!("waiter must share the failure") },
        ));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut waiter).is_pending());
        gate.notify_waiters();
        let (first, first_resolution) = first.await;
        let (second, second_resolution) = waiter.await;
        for resolution in [first_resolution, second_resolution] {
            assert_eq!(1, resolution.cache_miss);
            assert_eq!(0, resolution.file_cache_hit);
        }
        let first = first.unwrap_err();
        let second = second.unwrap_err();
        assert_eq!(first.status_code(), second.status_code());
        match (first, second) {
            (
                crate::error::Error::LoadSstMeta { source: a, .. },
                crate::error::Error::LoadSstMeta { source: b, .. },
            ) => assert!(Arc::ptr_eq(&a, &b)),
            errors => panic!("unexpected errors: {errors:?}"),
        }
        assert!(
            strategy
                .get_or_load_sst_meta(file_id, PageIndexPolicy::Skip, async {
                    Ok((metadata.clone(), true))
                })
                .await
                .is_ok()
        );

        for strategy in [
            CacheStrategy::Disabled,
            CacheStrategy::EnableAll(Arc::new(CacheManager::default())),
            CacheStrategy::EnableAll(Arc::new(
                CacheManager::builder().sst_meta_cache_size(1).build(),
            )),
        ] {
            let mut blocked = Box::pin(strategy.get_or_load_sst_meta(
                file_id,
                PageIndexPolicy::Skip,
                std::future::pending(),
            ));
            assert!(futures::poll!(&mut blocked).is_pending());
            let mut independent = Box::pin(strategy.get_or_load_sst_meta(
                file_id,
                PageIndexPolicy::Skip,
                async { Ok((metadata.clone(), true)) },
            ));
            assert!(futures::poll!(&mut independent).is_ready());
        }
    }

    #[test]
    fn test_compact_sst_meta_bytes_follow_cache_lifetime() {
        use common_cache::metrics::CacheSizeMetrics;
        use prometheus::Opts;
        use prometheus::core::Collector;

        let metrics =
            CacheSizeMetrics::new(Opts::new("test_compact_sst_meta_bytes", "test"), &["type"])
                .unwrap();
        let (metadata, region) = sst_parquet_meta();
        let SstMetaPreparation::Prepared(prepared) = prepare_sst_meta_sync(
            "test.parquet",
            Arc::unwrap_or_clone(metadata),
            None,
            PageIndexPolicy::Skip,
        )
        .unwrap() else {
            panic!("valid metadata should produce a compact entry");
        };
        let file_id = RegionFileId::new(region.region_id, FileId::random());
        let expected_bytes = f64::from(meta_cache_weight(
            &SstMetaKey(file_id.region_id(), file_id.file_id()),
            &prepared.compact,
        ));
        let make_cache = || {
            let manager = Arc::new(
                CacheManager::builder()
                    .sst_meta_cache_size(1024 * 1024)
                    .build_with_sst_meta_size_metric(metrics.bind(&[SST_META_TYPE])),
            );
            manager.put_compact_sst_meta(file_id, prepared.compact.clone());
            manager.sst_meta_cache.as_ref().unwrap().run_pending_tasks();
            manager
        };
        let sample = || {
            metrics.collect()[0].get_metric()[0]
                .get_gauge()
                .as_ref()
                .unwrap()
                .value()
        };
        let resident = make_cache();
        assert!(expected_bytes > 0.0);
        assert_eq!(expected_bytes, sample());

        // Repeated remote compactions must not leave byte counts after releasing their caches.
        for _ in 0..3 {
            let transient = make_cache();
            assert_eq!(2.0 * expected_bytes, sample());
            let reader = transient.clone();
            drop(transient);
            assert_eq!(2.0 * expected_bytes, sample());
            drop(reader);
            assert_eq!(expected_bytes, sample());
        }
        drop(resident);
        assert_eq!(0.0, sample());
    }

    fn samples_tails_key(file_id: FileId) -> SstDecodedMetaKey {
        SstDecodedMetaKey::Narthex(MetadataIdentity::SamplesTails(RegionFileId::new(
            RegionId::new(1, 1),
            file_id,
        )))
    }

    fn weighted_value(weight: u32) -> MetaValue {
        DecodedMeta::Narthex(DecodedValue::empty_directory(weight)).into()
    }

    fn total_usage(usage: &DecodedMetaUsage) -> (u64, u64) {
        let kinds = usage.0.lock().unwrap().kinds;
        kinds.iter().fold((0, 0), |(entries, bytes), kind| {
            (entries + kind.entries, bytes + kind.bytes)
        })
    }

    /// The backend frees removed values lazily, so the usage follows the cache with a delay.
    async fn wait_for_usage(
        cache: &SstDecodedMetaCache,
        usage: &DecodedMetaUsage,
        expected: impl Fn() -> (u64, u64),
    ) {
        let absent = samples_tails_key(FileId::random());
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                cache.run_pending_tasks().await;
                if total_usage(usage) == expected() {
                    break;
                }
                for _ in 0..200 {
                    cache.get(&absent).await;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{:?} != {:?}", total_usage(usage), expected()));
    }

    #[tokio::test]
    async fn test_decoded_meta_usage_by_kind() {
        let usage = Arc::new(DecodedMetaUsage::default());
        let cache = new_decoded_meta_cache(100, &usage);
        let file_id = FileId::random();
        let first = samples_tails_key(file_id);
        cache.insert(first.clone(), weighted_value(30)).await;
        cache.insert(first.clone(), weighted_value(40)).await;
        wait_for_usage(&cache, &usage, || (1, 40)).await;
        // Dropping the replaced value must not forget the key.
        assert_eq!(usage.file_keys(file_id), [Arc::new(first.clone())]);
        assert_eq!(usage.0.lock().unwrap().kinds[2].entries, 1);

        // Fill the cache past its capacity, so some entries are evicted or rejected.
        for _ in 0..50 {
            let key = samples_tails_key(FileId::random());
            cache.insert(key, weighted_value(30)).await;
        }
        wait_for_usage(&cache, &usage, || {
            (cache.entry_count(), cache.weighted_size())
        })
        .await;
        assert_eq!(
            usage.0.lock().unwrap().files.len() as u64,
            cache.entry_count()
        );

        cache.invalidate_if(|_, _| true).unwrap();
        wait_for_usage(&cache, &usage, || (0, 0)).await;
        assert!(usage.0.lock().unwrap().files.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_cancelled_insertion_leaves_no_decoded_meta_usage() {
        let usage = Arc::new(DecodedMetaUsage::default());
        let (removed, on_removed) = std::sync::mpsc::channel();
        let (release, on_release) = std::sync::mpsc::channel::<()>();
        let on_release = Mutex::new(on_release);
        let weigher_usage = usage.clone();
        let cache: SstDecodedMetaCache = common_cache::Cache::new(
            "test",
            100,
            move |key, value: &MetaValue| value.register(key, &weigher_usage),
            // Runs after the entry is gone, with the lock of the key still held.
            move |_, _, _| {
                removed.send(()).unwrap();
                on_release.lock().unwrap().recv().unwrap();
            },
        );
        let key = samples_tails_key(FileId::random());
        cache.insert(key.clone(), weighted_value(30)).await;
        let removal = tokio::spawn({
            let (cache, key) = (cache.clone(), key.clone());
            async move { cache.invalidate(&key).await }
        });
        on_removed.recv().unwrap();

        let mut insertion = Box::pin(cache.insert(key.clone(), weighted_value(40)));
        assert!(futures::poll!(&mut insertion).is_pending());
        // The listener still holds the removed value.
        assert_eq!(total_usage(&usage), (2, 70));
        drop(insertion);
        release.send(()).unwrap();
        removal.await.unwrap();

        wait_for_usage(&cache, &usage, || (0, 0)).await;
        assert!(usage.0.lock().unwrap().files.is_empty());
        assert!(cache.get(&key).await.is_none());
    }

    #[test]
    fn test_decoded_meta_usage_releases_key_memory() {
        let usage = Arc::new(DecodedMetaUsage::default());
        let part = crate::cache::columnar::NarthexPartKey {
            samples_location: None,
            generation: FileId::random(),
            part_id: 0,
        };
        let mut values: Vec<_> = (0..1000)
            .map(|start| {
                let key = SstDecodedMetaKey::Narthex(MetadataIdentity::SamplesKeyFrame {
                    part: part.clone(),
                    range: start..start + 1,
                    decoded: 1,
                });
                let value = weighted_value(1);
                value.register(&key, &usage);
                value
            })
            .collect();
        values.truncate(1);
        let capacity = usage.0.lock().unwrap().files[&part.generation].capacity();
        assert!(capacity < 16, "{capacity}");
    }

    #[tokio::test]
    async fn test_remove_narthex_meta_data_of_one_file() {
        let manager = CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .build();
        let cache = manager.sst_decoded_meta_cache.as_ref().unwrap();
        let [deleted, live] = [FileId::random(), FileId::random()];
        let keys = |file_id| {
            let part = crate::cache::columnar::NarthexPartKey {
                samples_location: None,
                generation: file_id,
                part_id: 0,
            };
            [
                MetadataIdentity::SamplesTails(RegionFileId::new(RegionId::new(1, 1), file_id)),
                MetadataIdentity::SamplesDirectory(part),
            ]
            .map(SstDecodedMetaKey::Narthex)
        };
        for key in [keys(deleted), keys(live)].into_iter().flatten() {
            for weight in [30, 40] {
                cache.insert(key.clone(), weighted_value(weight)).await;
            }
        }

        manager.remove_narthex_meta_data(deleted).await;
        cache.run_pending_tasks().await;
        for key in keys(deleted) {
            assert!(cache.get(&key).await.is_none());
        }
        for key in keys(live) {
            assert!(cache.get(&key).await.is_some());
        }
        assert_eq!(cache.weighted_size(), 80);
    }

    #[test]
    fn test_sst_meta_cache_splits_capacity() {
        let cache = CacheManager::builder().sst_meta_cache_size(101).build();
        assert_eq!(
            Some(26),
            cache
                .sst_meta_cache
                .as_ref()
                .unwrap()
                .policy()
                .max_capacity()
        );
        assert_eq!(
            75,
            cache.sst_decoded_meta_cache.as_ref().unwrap().capacity()
        );
        assert!(cache.columnar_load_metrics.is_some());
    }

    #[tokio::test]
    async fn test_parquet_meta_cache() {
        let cache = CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .build();
        let mut metrics = MetadataCacheMetrics::default();
        let region_id = RegionId::new(1, 1);
        let file_id = RegionFileId::new(region_id, FileId::random());
        assert!(
            cache
                .get_sst_meta_data(
                    file_id,
                    &mut metrics,
                    Default::default(),
                    &common_runtime::global_runtime()
                )
                .await
                .is_none()
        );
        let (metadata, region_metadata) = sst_parquet_meta();
        cache.put_parquet_meta_data(file_id, metadata, None).await;
        let cached = cache
            .get_sst_meta_data(
                file_id,
                &mut metrics,
                Default::default(),
                &common_runtime::global_runtime(),
            )
            .await
            .unwrap();
        assert_eq!(region_metadata, cached.region_metadata());
        assert!(
            cached
                .parquet_metadata()
                .file_metadata()
                .key_value_metadata()
                .is_none_or(|key_values| {
                    key_values
                        .iter()
                        .all(|key_value| key_value.key != PARQUET_METADATA_KEY)
                })
        );
        cache.remove_parquet_meta_data(file_id).await;
        assert!(
            cache
                .get_sst_meta_data(
                    file_id,
                    &mut metrics,
                    Default::default(),
                    &common_runtime::global_runtime()
                )
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_parquet_meta_cache_with_provided_region_metadata() {
        let cache = CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .build();
        let mut metrics = MetadataCacheMetrics::default();
        let region_id = RegionId::new(1, 1);
        let file_id = RegionFileId::new(region_id, FileId::random());
        let (metadata, region_metadata) = sst_parquet_meta();

        cache
            .put_parquet_meta_data(file_id, metadata, Some(region_metadata.clone()))
            .await;

        let cached = cache
            .get_sst_meta_data(
                file_id,
                &mut metrics,
                Default::default(),
                &common_runtime::global_runtime(),
            )
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&region_metadata, &cached.region_metadata()));
    }

    fn with_offset_indexes(metadata: ParquetMetaData) -> ParquetMetaData {
        let offset_indexes = metadata
            .row_groups()
            .iter()
            .map(|row_group| {
                row_group
                    .columns()
                    .iter()
                    .map(|_| OffsetIndexMetaData {
                        page_locations: vec![PageLocation {
                            offset: 42,
                            compressed_page_size: 128,
                            first_row_index: 0,
                        }],
                        unencoded_byte_array_data_bytes: None,
                    })
                    .collect()
            })
            .collect();
        metadata
            .into_builder()
            .set_offset_index(Some(offset_indexes))
            .build()
    }

    #[tokio::test]
    async fn test_compact_sst_meta_round_trip() {
        let cache = CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .build();
        let region_id = RegionId::new(1, 1);
        let file_id = RegionFileId::new(region_id, FileId::random());
        let (metadata, expected_region_metadata) = sst_parquet_meta();
        let metadata = Arc::unwrap_or_clone(metadata);
        let metadata = with_offset_indexes(metadata);
        let expected_rows = metadata.file_metadata().num_rows();
        let prepared = prepare_sst_meta(
            "test.parquet",
            metadata,
            None,
            PageIndexPolicy::Required,
            &common_runtime::global_runtime(),
        )
        .await
        .unwrap();
        let SstMetaPreparation::Prepared(prepared) = prepared else {
            panic!("valid metadata should produce a compact cache entry");
        };

        // Retain only the compact form so the lookup must exercise decompression and decoding.
        cache.put_compact_sst_meta(file_id, prepared.compact);
        let mut metrics = MetadataCacheMetrics::default();
        let cached = cache
            .get_sst_meta_data(
                file_id,
                &mut metrics,
                PageIndexPolicy::Required,
                &common_runtime::global_runtime(),
            )
            .await
            .unwrap();

        assert_eq!(1, metrics.mem_cache_hit);
        assert_eq!(0, metrics.cache_miss);
        assert_eq!(
            expected_rows,
            cached.parquet_metadata.file_metadata().num_rows()
        );
        assert!(cached.parquet_metadata.offset_index().is_some());
        assert!(
            cache
                .sst_decoded_meta_cache
                .as_ref()
                .unwrap()
                .get(&SstDecodedMetaKey::new(file_id, PageIndexPolicy::Required))
                .await
                .is_none(),
            "compact inspection must not fill the decoded reservation"
        );
        assert_eq!(expected_region_metadata, cached.region_metadata());
        assert!(
            cached
                .parquet_metadata
                .file_metadata()
                .key_value_metadata()
                .is_none_or(|key_values| key_values
                    .iter()
                    .all(|key_value| key_value.key != PARQUET_METADATA_KEY))
        );
    }

    #[tokio::test]
    async fn test_cache_encoding_failure_preserves_decoded_metadata() {
        let (metadata, expected_region_metadata) = sst_parquet_meta();
        let expected_rows = metadata.file_metadata().num_rows();
        let cache_encoding: Result<(Bytes, usize)> = Err(UnexpectedSnafu {
            reason: "injected compact metadata encoding failure",
        }
        .build());

        let preparation = finish_sst_meta_preparation(
            "test.parquet",
            Arc::unwrap_or_clone(metadata),
            None,
            PageIndexPolicy::Skip,
            cache_encoding,
        )
        .unwrap();
        let SstMetaPreparation::DecodedOnly {
            decoded,
            encoding_error,
        } = preparation
        else {
            panic!("cache encoding failure should return decoded-only metadata");
        };

        assert_eq!(
            expected_rows,
            decoded.parquet_metadata.file_metadata().num_rows()
        );
        assert_eq!(expected_region_metadata, decoded.region_metadata());
        assert!(
            encoding_error
                .to_string()
                .contains("injected compact metadata encoding failure")
        );
        let file_id = RegionFileId::new(expected_region_metadata.region_id, FileId::random());
        let manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .build(),
        );
        let strategy = CacheStrategy::EnableAll(manager.clone());
        let (shared, miss) = strategy
            .get_or_load_sst_meta(file_id, PageIndexPolicy::Skip, async {
                Ok((decoded.clone(), true))
            })
            .await
            .unwrap();
        assert!(miss);
        assert!(Arc::ptr_eq(&decoded, &shared));
        assert!(
            manager
                .get_compact_sst_meta(&SstMetaKey(file_id.region_id(), file_id.file_id()))
                .is_none()
        );
        let mut metrics = MetadataCacheMetrics::default();
        let SstMetaObservation::Decoded(cached) = strategy
            .observe_sst_meta(file_id, PageIndexPolicy::Skip, &mut metrics)
            .await
        else {
            panic!("decoded fallback must be retained without a compact entry");
        };
        assert!(Arc::ptr_eq(&decoded, &cached));
        assert_eq!(1, metrics.mem_cache_hit);
        assert_eq!(0, metrics.cache_miss);
    }

    #[tokio::test]
    async fn test_parquet_meta_cache_respects_page_index_policy() {
        let cache = CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .build();
        let region_id = RegionId::new(1, 1);
        let file_id = RegionFileId::new(region_id, FileId::random());
        let (metadata, _) = sst_parquet_meta();

        let skip_metadata = Arc::new(
            CachedSstMeta::try_new_with_page_index_policy(
                "test.parquet",
                Arc::unwrap_or_clone(metadata.clone()),
                None,
                PageIndexPolicy::Skip,
            )
            .unwrap(),
        );
        cache.put_sst_meta_data(file_id, skip_metadata).await;

        let mut metrics = MetadataCacheMetrics::default();
        assert!(
            cache
                .get_sst_meta_data(
                    file_id,
                    &mut metrics,
                    PageIndexPolicy::Optional,
                    &common_runtime::global_runtime()
                )
                .await
                .is_none()
        );
        assert_eq!(1, metrics.cache_miss);

        let optional_metadata = Arc::new(
            CachedSstMeta::try_new_with_page_index_policy(
                "test.parquet",
                Arc::unwrap_or_clone(metadata),
                None,
                PageIndexPolicy::Optional,
            )
            .unwrap(),
        );
        cache.put_sst_meta_data(file_id, optional_metadata).await;

        let mut metrics = MetadataCacheMetrics::default();
        assert!(
            cache
                .get_sst_meta_data(
                    file_id,
                    &mut metrics,
                    PageIndexPolicy::Optional,
                    &common_runtime::global_runtime()
                )
                .await
                .is_some()
        );
        assert_eq!(1, metrics.mem_cache_hit);

        let mut metrics = MetadataCacheMetrics::default();
        assert!(
            cache
                .get_sst_meta_data(
                    file_id,
                    &mut metrics,
                    PageIndexPolicy::Skip,
                    &common_runtime::global_runtime()
                )
                .await
                .is_some()
        );
        assert_eq!(1, metrics.mem_cache_hit);
    }

    fn json2_sst_metadata(key: &str, batches: usize) -> (ParquetMetaData, RegionMetadataRef) {
        let (region, batch) = json2_batch_with_key(key);
        let mut builder = PathStatsBuilder::new(1);
        for _ in 0..batches {
            builder.update(&batch);
        }
        let path_stats = builder.finish().expect("path statistics");
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1))
            .set_key_value_metadata(Some(vec![
                KeyValue::new(PARQUET_METADATA_KEY.to_string(), region.to_json().unwrap()),
                path_stats,
            ]))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        for _ in 0..batches {
            writer.write(&batch).unwrap();
        }
        (writer.close().unwrap(), region)
    }

    fn path_stats_value(metadata: &ParquetMetaData) -> Option<&str> {
        metadata
            .file_metadata()
            .key_value_metadata()?
            .iter()
            .find(|entry| entry.key == JSON2_REMAINDER_PATHS_KEY)?
            .value
            .as_deref()
    }

    fn replace_path_stats(metadata: ParquetMetaData, payload: Option<String>) -> ParquetMetaData {
        let file = metadata.file_metadata();
        let mut key_values = file.key_value_metadata().cloned().unwrap_or_default();
        key_values.retain(|entry| entry.key != JSON2_REMAINDER_PATHS_KEY);
        if let Some(payload) = payload {
            key_values.push(KeyValue::new(
                JSON2_REMAINDER_PATHS_KEY.to_string(),
                payload,
            ));
        }
        let file = FileMetaData::new(
            file.version(),
            file.num_rows(),
            file.created_by().map(ToString::to_string),
            Some(key_values),
            file.schema_descr_ptr(),
            file.column_orders().cloned(),
        );
        let mut builder = metadata.into_builder();
        let row_groups = builder.take_row_groups();
        let offset_index = builder.take_offset_index();
        parquet::file::metadata::ParquetMetaDataBuilder::new(file)
            .set_row_groups(row_groups)
            .set_offset_index(offset_index)
            .build()
    }

    #[test]
    fn test_decoded_meta_cache_weight_accounts_for_region_metadata() {
        let region_metadata = Arc::new(wide_region_metadata(128));
        let json_len = region_metadata.to_json().unwrap().len();
        let metadata = sst_parquet_meta_with_region_metadata(region_metadata.clone());
        let cached = Arc::new(
            CachedSstMeta::try_new("test.parquet", Arc::unwrap_or_clone(metadata)).unwrap(),
        );
        let key = SstDecodedMetaKey::new(
            RegionFileId::new(region_metadata.region_id, FileId::random()),
            PageIndexPolicy::Skip,
        );
        let value = SstMetaLoadResult::new(cached.clone(), false, SstMetaResolution::default());

        assert!(cached.region_metadata_weight > json_len);
        assert_eq!(cached.path_stats_weight, 0);
        assert_eq!(
            decoded_meta_cache_weight(&key, &value) as usize,
            size_of_val(&key)
                + size_of::<SstMetaLoadResult>()
                + size_of::<UsageRegistration>()
                + 2 * size_of::<usize>()
                + size_of::<CachedSstMeta>()
                + cached.parquet_metadata_size
                + cached.region_metadata_weight
                + cached.path_stats_weight
        );
        assert_eq!(
            cached.parquet_metadata_size,
            parquet_meta_size(&cached.parquet_metadata)
        );

        let usage = Arc::new(DecodedMetaUsage::default());
        let value = MetaValue::from(DecodedMeta::Parquet(value));
        let weight = value.register(&key, &usage);
        assert_eq!(total_usage(&usage), (1, u64::from(weight)));
        assert!(usage.0.lock().unwrap().files.is_empty());
    }

    #[test]
    fn test_decoded_meta_cache_weight_accounts_for_path_stats() {
        let (metadata, region) = json2_sst_metadata("a", 1);
        let raw = metadata.clone();
        let payload = path_stats_value(&metadata).unwrap().to_string();
        let without = Arc::new(
            CachedSstMeta::try_new("test.parquet", replace_path_stats(raw, None)).unwrap(),
        );
        let with = Arc::new(CachedSstMeta::try_new("test.parquet", metadata).unwrap());
        let stats = with.path_stats().expect("decoded path stats");
        assert!(stats.may_contain("j", 0, &[JsonPathSegment::Key("a".to_string())]));
        assert!(!stats.may_contain("j", 0, &[JsonPathSegment::Key("missing".to_string())]));
        assert!(without.path_stats().is_none());
        assert_eq!(without.path_stats_weight, 0);
        assert_eq!(with.path_stats_weight, stats.estimated_heap_size());
        assert_eq!(
            path_stats_value(&with.parquet_metadata),
            Some(payload.as_str())
        );

        let key = SstDecodedMetaKey::new(
            RegionFileId::new(region.region_id, FileId::random()),
            PageIndexPolicy::Skip,
        );
        let value = SstMetaLoadResult::new(with.clone(), false, SstMetaResolution::default());
        let without_value =
            SstMetaLoadResult::new(without.clone(), false, SstMetaResolution::default());
        let weight = decoded_meta_cache_weight(&key, &value) as usize;
        assert_eq!(
            weight,
            size_of_val(&key)
                + size_of::<SstMetaLoadResult>()
                + size_of::<UsageRegistration>()
                + 2 * size_of::<usize>()
                + size_of::<CachedSstMeta>()
                + with.parquet_metadata_size
                + with.region_metadata_weight
                + stats.estimated_heap_size()
        );
        assert!(weight > decoded_meta_cache_weight(&key, &without_value) as usize);
        let usage = Arc::new(DecodedMetaUsage::default());
        let value = MetaValue::from(DecodedMeta::Parquet(value));
        assert_eq!(value.register(&key, &usage) as usize, weight);
        assert_eq!(total_usage(&usage), (1, weight as u64));
        drop(value);
        assert_eq!(total_usage(&usage), (0, 0));

        let (larger, _) = json2_sst_metadata(&"long-key-".repeat(64), 8);
        let larger = CachedSstMeta::try_new("larger.parquet", larger).unwrap();
        assert!(larger.path_stats().unwrap().estimated_heap_size() > stats.estimated_heap_size());
        assert!(SstMetaLoadResult::weight(&key, &larger) as usize > weight);
    }

    #[test]
    fn test_cached_path_stats_payload_budget_and_malformed() {
        use crate::sst::parquet::json_path_stats::MAX_CACHED_PATH_STATS_PAYLOAD_BYTES;

        let (metadata, _) = json2_sst_metadata("a", 1);
        let payload = path_stats_value(&metadata).unwrap();
        let body = &payload[8..];
        for (len, expected) in [
            (MAX_CACHED_PATH_STATS_PAYLOAD_BYTES, true),
            (MAX_CACHED_PATH_STATS_PAYLOAD_BYTES + 1, false),
        ] {
            let body = format!("{body}{}", " ".repeat(len - 8 - body.len()));
            let padded = format!("{:08x}{body}", crc32fast::hash(body.as_bytes()));
            let raw = replace_path_stats(metadata.clone(), Some(padded.clone()));
            assert!(PathStats::from_metadata(&raw).is_some());
            let cached = CachedSstMeta::try_new("test.parquet", raw).unwrap();
            assert_eq!(cached.path_stats().is_some(), expected);
            assert_eq!(
                path_stats_value(&cached.parquet_metadata),
                Some(padded.as_str())
            );
        }
        let malformed = "00000000{}".to_string();
        let cached = CachedSstMeta::try_new(
            "test.parquet",
            replace_path_stats(metadata, Some(malformed.clone())),
        )
        .unwrap();
        assert!(cached.path_stats().is_none());
        assert_eq!(cached.path_stats_weight, 0);
        assert_eq!(
            path_stats_value(&cached.parquet_metadata),
            Some(malformed.as_str())
        );
    }

    #[tokio::test]
    async fn test_cached_path_stats_reused_and_preserved_in_compact_metadata() {
        let (metadata, region) = json2_sst_metadata("a", 1);
        let payload = path_stats_value(&metadata).unwrap().to_string();
        let prepared = prepare_sst_meta(
            "test.parquet",
            metadata,
            None,
            PageIndexPolicy::Skip,
            &common_runtime::global_runtime(),
        )
        .await
        .unwrap();
        let SstMetaPreparation::Prepared(prepared) = prepared else {
            panic!("valid metadata should produce a compact cache entry");
        };
        assert_eq!(
            path_stats_value(&prepared.decoded.parquet_metadata),
            Some(payload.as_str())
        );
        assert!(prepared.decoded.path_stats().is_some());
        drop(prepared.decoded);
        let decoded = prepared
            .compact
            .decode(&common_runtime::global_runtime())
            .await
            .unwrap();
        assert_eq!(
            path_stats_value(&decoded.parquet_metadata),
            Some(payload.as_str())
        );
        let stats = decoded.path_stats().expect("reconstructed path stats");
        assert!(stats.may_contain("j", 0, &[JsonPathSegment::Key("a".to_string())]));
        assert!(stats.may_contain("j", 1, &[JsonPathSegment::Key("a".to_string())]));
        assert!(!stats.may_contain("j", 1, &[JsonPathSegment::Key("missing".to_string())]));
        let weak_hit = prepared
            .compact
            .decode(&common_runtime::global_runtime())
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&decoded, &weak_hit));
        assert!(std::ptr::eq(stats, weak_hit.path_stats().unwrap()));

        let manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .build(),
        );
        let strategy = CacheStrategy::EnableAll(manager.clone());
        let file_id = RegionFileId::new(region.region_id, FileId::random());
        let (loaded, _) = strategy
            .get_or_load_sst_meta(file_id, PageIndexPolicy::Skip, async {
                Ok((decoded.clone(), true))
            })
            .await
            .unwrap();
        let SstMetaObservation::Decoded(hit) = strategy
            .observe_sst_meta(
                file_id,
                PageIndexPolicy::Skip,
                &mut MetadataCacheMetrics::default(),
            )
            .await
        else {
            panic!("decoded metadata should be reused");
        };
        assert!(Arc::ptr_eq(&loaded, &hit));
        assert!(std::ptr::eq(stats, hit.path_stats().unwrap()));
        manager
            .sst_decoded_meta_cache
            .as_ref()
            .unwrap()
            .run_pending_tasks()
            .await;
        assert_eq!(
            manager
                .sst_decoded_meta_cache
                .as_ref()
                .unwrap()
                .weighted_size(),
            u64::from(SstMetaLoadResult::weight(
                &SstDecodedMetaKey::new(file_id, PageIndexPolicy::Skip),
                &hit,
            ))
        );
    }

    #[test]
    fn test_decoded_meta_cache_weight_saturates_on_overflow() {
        let region_metadata = Arc::new(wide_region_metadata(1));
        let metadata = sst_parquet_meta_with_region_metadata(region_metadata.clone());
        let mut cached =
            CachedSstMeta::try_new("test.parquet", Arc::unwrap_or_clone(metadata)).unwrap();
        cached.region_metadata_weight = usize::MAX;
        let cached = Arc::new(cached);
        let key = SstDecodedMetaKey::new(
            RegionFileId::new(region_metadata.region_id, FileId::random()),
            PageIndexPolicy::Skip,
        );
        let value = SstMetaLoadResult::new(cached.clone(), false, SstMetaResolution::default());

        assert_eq!(u32::MAX, decoded_meta_cache_weight(&key, &value));
    }

    #[test]
    fn test_repeated_vector_cache() {
        let cache = CacheManager::builder().vector_cache_size(4096).build();
        let value = Value::Int64(10);
        assert!(
            cache
                .get_repeated_vector(&ConcreteDataType::int64_datatype(), &value)
                .is_none()
        );
        let vector: VectorRef = Arc::new(Int64Vector::from_slice([10, 10, 10, 10]));
        cache.put_repeated_vector(value.clone(), vector.clone());
        let cached = cache
            .get_repeated_vector(&ConcreteDataType::int64_datatype(), &value)
            .unwrap();
        assert_eq!(vector, cached);
    }

    #[test]
    fn test_selector_result_cache() {
        let cache = CacheManager::builder()
            .selector_result_cache_size(1000)
            .build();
        let file_id = FileId::random();
        let key = SelectorResultKey {
            file_id,
            row_group_idx: 0,
            selector: TimeSeriesRowSelector::LastRow { after_merge: false },
        };
        assert!(cache.get_selector_result(&key).is_none());
        let result = Arc::new(SelectorResultValue::new(
            Vec::new(),
            ParquetReadColumns::from_deduped(Vec::new()),
        ));
        cache.put_selector_result(key, result);
        assert!(cache.get_selector_result(&key).is_some());
    }

    #[test]
    fn test_prefilter_result_cache() {
        let disabled = CacheManager::builder().build();
        let file_id = FileId::random();
        let key = PrefilterKey::new(
            file_id,
            0,
            None,
            1,
            SmallVec::from_vec(vec!["tag_0 IN ([a])".to_string()]),
        );
        let selection = Arc::new(BooleanBuffer::new_set(3));

        disabled.put_prefilter_result(key.clone(), selection.clone());
        assert!(disabled.get_prefilter_result(&key).is_none());

        let cache = Arc::new(
            CacheManager::builder()
                .prefilter_result_cache_size(1000)
                .build(),
        );
        assert!(cache.get_prefilter_result(&key).is_none());
        cache.put_prefilter_result(key.clone(), selection.clone());
        assert_eq!(
            cache.get_prefilter_result(&key).unwrap().as_ref(),
            selection.as_ref()
        );

        let enable_all = CacheStrategy::EnableAll(cache.clone());
        assert!(enable_all.get_prefilter_result(&key).is_some());

        let compaction = CacheStrategy::Compaction(cache.clone());
        assert!(compaction.get_prefilter_result(&key).is_none());
        compaction.put_prefilter_result(key.clone(), selection.clone());
        assert!(cache.get_prefilter_result(&key).is_some());

        let disabled_strategy = CacheStrategy::Disabled;
        assert!(disabled_strategy.get_prefilter_result(&key).is_none());
        disabled_strategy.put_prefilter_result(key.clone(), selection);
        assert!(cache.get_prefilter_result(&key).is_some());
    }

    #[test]
    fn test_prefilter_key_distinguishes_dimensions() {
        let file_id = FileId::random();
        let row_selection = RowSelection::from(vec![RowSelector::skip(1), RowSelector::select(3)]);
        let other_row_selection =
            RowSelection::from(vec![RowSelector::skip(2), RowSelector::select(2)]);
        let row_selection = PrefilterKey::row_selection_snapshot(Some(&row_selection));
        let other_row_selection = PrefilterKey::row_selection_snapshot(Some(&other_row_selection));
        let base = PrefilterKey::new(
            file_id,
            0,
            row_selection.clone(),
            1,
            SmallVec::from_vec(vec!["tag_0 IN ([a])".to_string()]),
        );

        assert_ne!(
            base,
            PrefilterKey::new(
                FileId::random(),
                0,
                row_selection.clone(),
                1,
                SmallVec::from_vec(vec!["tag_0 IN ([a])".to_string()])
            )
        );
        assert_ne!(
            base,
            PrefilterKey::new(
                file_id,
                1,
                row_selection.clone(),
                1,
                SmallVec::from_vec(vec!["tag_0 IN ([a])".to_string()])
            )
        );
        assert_ne!(
            base,
            PrefilterKey::new(
                file_id,
                0,
                other_row_selection,
                1,
                SmallVec::from_vec(vec!["tag_0 IN ([a])".to_string()])
            )
        );
        assert_ne!(
            base,
            PrefilterKey::new(
                file_id,
                0,
                row_selection.clone(),
                1,
                SmallVec::from_vec(vec!["tag_0 IN ([b])".to_string()])
            )
        );
        assert_ne!(
            base,
            PrefilterKey::new(
                file_id,
                0,
                row_selection.clone(),
                2,
                SmallVec::from_vec(vec!["tag_0 IN ([a])".to_string()])
            )
        );
        let pk_group = PrefilterKey::new(
            file_id,
            0,
            row_selection,
            1,
            SmallVec::from_vec(vec![
                "tag_0 IN ([a])".to_string(),
                "tag_1 IN ([x])".to_string(),
            ]),
        );
        assert_ne!(base, pk_group);
    }

    #[test]
    fn test_range_result_cache() {
        let cache = Arc::new(
            CacheManager::builder()
                .range_result_cache_size(1024 * 1024)
                .build(),
        );

        let key = RangeScanCacheKey {
            region_id: RegionId::new(1, 1),
            row_groups: vec![(FileId::random(), 0)],
            scan: ScanRequestFingerprintBuilder {
                read_columns: ReadColumns::new(std::iter::empty()),
                read_column_types: vec![],
                filters: vec!["tag_0 = 1".to_string()],
                time_filters: vec![],
                series_row_selector: None,
                append_mode: false,
                filter_deleted: true,
                merge_mode: crate::region::options::MergeMode::LastRow,
                sequence_range: None,
                partition_expr_version: 0,
            }
            .build(),
        };
        let value = Arc::new(RangeScanCacheValue::empty());

        assert!(cache.get_range_result(&key).is_none());
        cache.put_range_result(key.clone(), value.clone());
        assert!(cache.get_range_result(&key).is_some());

        let enable_all = CacheStrategy::EnableAll(cache.clone());
        assert!(enable_all.get_range_result(&key).is_some());

        let compaction = CacheStrategy::Compaction(cache.clone());
        assert!(compaction.get_range_result(&key).is_none());
        compaction.put_range_result(key.clone(), value.clone());
        assert!(cache.get_range_result(&key).is_some());

        let disabled = CacheStrategy::Disabled;
        assert!(disabled.get_range_result(&key).is_none());
        disabled.put_range_result(key.clone(), value);
        assert!(cache.get_range_result(&key).is_some());
    }

    #[tokio::test]
    async fn test_bulk_once_strategy_keeps_only_metadata_caches() {
        use common_runtime::runtime::RuntimeTrait;

        let manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .vector_cache_size(4096)
                .page_cache_size(1024 * 1024)
                .index_metadata_size(4096)
                .index_content_size(4096)
                .index_result_cache_size(4096)
                .prefilter_result_cache_size(4096)
                .puffin_metadata_size(4096)
                .selector_result_cache_size(4096)
                .range_result_cache_size(1024 * 1024)
                .build(),
        );
        for (strategy, policy) in [
            (
                CacheStrategy::EnableAll(manager.clone()),
                ScanReadPolicy::Default,
            ),
            (
                CacheStrategy::Compaction(manager.clone()),
                ScanReadPolicy::BulkOnce,
            ),
            (CacheStrategy::Disabled, ScanReadPolicy::BulkOnce),
        ] {
            let before = std::mem::discriminant(&strategy);
            assert_eq!(
                before,
                std::mem::discriminant(&strategy.with_read_policy(policy))
            );
        }
        let bulk =
            CacheStrategy::EnableAll(manager.clone()).with_read_policy(ScanReadPolicy::BulkOnce);
        assert!(matches!(bulk, CacheStrategy::BulkOnce(_)));

        assert_eq!(
            common_runtime::global_runtime().name(),
            bulk.sst_meta_runtime().name()
        );
        assert!(bulk.sst_meta_cache_enabled());
        assert!(bulk.inverted_index_cache().is_some());
        assert!(bulk.bloom_filter_index_cache().is_some());
        assert!(bulk.puffin_metadata_cache().is_some());
        let file_id = RegionFileId::new(RegionId::new(1, 1), FileId::random());
        let (metadata, region_metadata) = sst_parquet_meta();
        bulk.put_parquet_meta_data(file_id, metadata, None).await;
        let cached = bulk
            .get_sst_meta_data_from_mem_cache(file_id, Default::default())
            .await
            .unwrap();
        assert_eq!(region_metadata, cached.region_metadata());

        assert!(bulk.sst_page_cache().is_none());
        assert!(bulk.range_result_cache().is_none());
        assert!(!bulk.has_range_result_cache());
        assert!(!bulk.has_prefilter_result_cache());
        assert!(bulk.index_result_cache().is_none());

        // Puts don't reach the manager, and gets ignore entries it holds.
        let value = Value::Int64(10);
        let vector: VectorRef = Arc::new(Int64Vector::from_slice([10, 10]));
        bulk.put_repeated_vector(value.clone(), vector.clone());
        assert!(
            manager
                .get_repeated_vector(&ConcreteDataType::int64_datatype(), &value)
                .is_none()
        );
        manager.put_repeated_vector(value.clone(), vector);
        assert!(
            bulk.get_repeated_vector(&ConcreteDataType::int64_datatype(), &value)
                .is_none()
        );

        let key = PrefilterKey::new(FileId::random(), 0, None, 1, SmallVec::new());
        let selection = Arc::new(BooleanBuffer::new_set(3));
        bulk.put_prefilter_result(key.clone(), selection.clone());
        assert!(manager.get_prefilter_result(&key).is_none());
        manager.put_prefilter_result(key.clone(), selection);
        assert!(bulk.get_prefilter_result(&key).is_none());
        assert!(!bulk.contains_prefilter_result(&key));

        let key = SelectorResultKey {
            file_id: FileId::random(),
            row_group_idx: 0,
            selector: TimeSeriesRowSelector::LastRow { after_merge: false },
        };
        let result = Arc::new(SelectorResultValue::new(
            Vec::new(),
            ParquetReadColumns::from_deduped(Vec::new()),
        ));
        bulk.put_selector_result(key, result.clone());
        assert!(manager.get_selector_result(&key).is_none());
        manager.put_selector_result(key, result);
        assert!(bulk.get_selector_result(&key).is_none());

        let key = RangeScanCacheKey {
            region_id: RegionId::new(1, 1),
            row_groups: vec![(FileId::random(), 0)],
            scan: ScanRequestFingerprintBuilder {
                read_columns: ReadColumns::new(std::iter::empty()),
                read_column_types: vec![],
                filters: vec!["tag_0 = 1".to_string()],
                time_filters: vec![],
                series_row_selector: None,
                append_mode: false,
                filter_deleted: true,
                merge_mode: crate::region::options::MergeMode::LastRow,
                sequence_range: None,
                partition_expr_version: 0,
            }
            .build(),
        };
        let value = Arc::new(RangeScanCacheValue::empty());
        bulk.put_range_result(key.clone(), value.clone());
        assert!(manager.get_range_result(&key).is_none());
        manager.put_range_result(key.clone(), value);
        assert!(bulk.get_range_result(&key).is_none());
    }

    #[test]
    fn test_range_result_cache_size_configures_limiter() {
        let cache_size = 3 * 1024_u64;
        let cache = CacheManager::builder()
            .range_result_cache_size(cache_size)
            .build();

        assert_eq!(cache.range_result_cache_size(), cache_size as usize);
        assert_eq!(
            cache
                .range_result_cache
                .as_ref()
                .unwrap()
                .concat_memory()
                .permit_bytes(),
            RANGE_RESULT_CONCAT_MEMORY_PERMIT.as_bytes() as usize
        );
        assert_eq!(
            cache
                .range_result_cache
                .as_ref()
                .unwrap()
                .concat_memory()
                .available_permits(),
            (cache_size as usize).div_ceil(RANGE_RESULT_CONCAT_MEMORY_PERMIT.as_bytes() as usize)
        );
    }

    #[tokio::test]
    async fn test_range_concat_memory_rejects_oversized_request() {
        let limiter = RangeResultMemoryLimiter::new(2 * 1024, 1024);
        assert_eq!(limiter.available_permits(), 2);

        let err = limiter.acquire(10 * 1024).await.unwrap_err();
        assert!(
            err.to_string().contains("exceeds limiter capacity"),
            "unexpected error: {err}"
        );
        assert_eq!(limiter.available_permits(), 2);
    }

    #[tokio::test]
    async fn test_range_concat_memory_allows_request_up_to_capacity() {
        let limiter = RangeResultMemoryLimiter::new(2 * 1024, 1024);
        let permit = limiter.acquire(2 * 1024).await.unwrap();
        assert_eq!(limiter.available_permits(), 0);
        drop(permit);
        assert_eq!(limiter.available_permits(), 2);
    }

    #[rstest::rstest]
    #[case::empty_result(0, Some(1))]
    #[case::rounded_result(1025, Some(2))]
    #[case::exhausted(4096, None)]
    #[case::oversized(usize::MAX, None)]
    #[test]
    fn test_range_result_memory_reservation_is_nonblocking(
        #[case] result_size: usize,
        #[case] expected_permits: Option<usize>,
    ) {
        let limiter = RangeResultMemoryLimiter::new(4096, 1024);
        let blocker = limiter.try_acquire(1024).unwrap();
        let result_permit = limiter.try_acquire(result_size);
        assert_eq!(
            result_permit.as_ref().map(|permit| permit.num_permits()),
            expected_permits
        );
        assert_eq!(
            limiter.available_permits(),
            3 - expected_permits.unwrap_or(0)
        );
        drop(result_permit);
        assert_eq!(limiter.available_permits(), 3);
        drop(blocker);
        assert_eq!(limiter.available_permits(), 4);
    }

    #[tokio::test]
    async fn test_evict_puffin_cache_clears_all_entries() {
        use std::collections::{BTreeMap, HashMap};

        use puffin::puffin_manager::file_key::{PuffinFileKey, PuffinStorageScope};

        let region_id = RegionId::new(1, 1);
        let index_id = RegionIndexId::new(RegionFileId::new(region_id, FileId::random()), 0);
        let file_key = PuffinFileKey::new(
            Arc::new(PuffinStorageScope::new(
                "memory".into(),
                "cache-test".into(),
                "/".into(),
            )),
            "table/index.puffin".into(),
            index_id,
        );
        let metadata_key = file_key.clone().map_handle(|id| id.to_string());
        let other_scope_key = PuffinFileKey::new(
            Arc::new(PuffinStorageScope::new(
                "memory".into(),
                "other-store".into(),
                "/".into(),
            )),
            "table/index.puffin".into(),
            index_id.to_string(),
        );
        let newer_metadata_key = file_key.clone().map_handle(|mut id| {
            id.version += 1;
            id.to_string()
        });
        let column_id: ColumnId = 1;

        // Budget for the actual keys and empty values used below, including all
        // three footer entries. Shared scopes are conservatively charged per key.
        let index_metadata_size = file_key.estimated_size()
            + ::index::target::IndexTarget::ColumnId(column_id).approx_mem_size()
            + std::mem::size_of::<Tag>()
            + std::mem::size_of::<BloomFilterMeta>()
            + std::mem::size_of::<InvertedIndexMetas>();
        let puffin_metadata_size: usize = [&metadata_key, &other_scope_key, &newer_metadata_key]
            .into_iter()
            .map(|key| {
                key.estimated_size()
                    + key.handle().capacity()
                    + FileMetadata {
                        blobs: Vec::new(),
                        properties: HashMap::new(),
                    }
                    .memory_usage()
            })
            .sum();
        let cache = Arc::new(
            CacheManager::builder()
                .index_metadata_size(index_metadata_size as u64)
                .index_content_size(128)
                .index_content_page_size(64)
                .index_result_cache_size(1024)
                .puffin_metadata_size(puffin_metadata_size as u64)
                .build(),
        );

        let bloom_cache = cache.bloom_filter_index_cache().unwrap().clone();
        let inverted_cache = cache.inverted_index_cache().unwrap().clone();
        let result_cache = cache.index_result_cache().unwrap();
        let puffin_metadata_cache = cache.puffin_metadata_cache().unwrap().clone();

        let bloom_key = (
            file_key.clone(),
            Arc::new(::index::target::IndexTarget::ColumnId(column_id)),
            Tag::Skipping,
        );
        bloom_cache
            .put_metadata(bloom_key.clone(), Arc::new(BloomFilterMeta::default()))
            .await;
        inverted_cache
            .put_metadata(file_key.clone(), Arc::new(InvertedIndexMetas::default()))
            .await;
        let predicate = PredicateKey::new_bloom(Arc::new(BTreeMap::new()));
        let selection = Arc::new(RowGroupSelection::default());
        result_cache
            .put(predicate.clone(), index_id.file_id(), selection)
            .await;
        let metadata = Arc::new(FileMetadata {
            blobs: Vec::new(),
            properties: HashMap::new(),
        });
        puffin_metadata_cache
            .put_metadata(metadata_key.clone(), metadata)
            .await;

        assert!(bloom_cache.get_metadata(bloom_key.clone()).await.is_some());
        assert!(
            inverted_cache
                .get_metadata(file_key.clone())
                .await
                .is_some()
        );
        assert!(
            result_cache
                .get(&predicate, index_id.file_id())
                .await
                .is_some()
        );
        assert!(
            puffin_metadata_cache
                .get_metadata(&metadata_key)
                .await
                .is_some()
        );

        // Retirement only has the immutable index handle, so matching scopes are
        // all invalidated while a different generation remains available.
        for key in [&other_scope_key, &newer_metadata_key] {
            puffin_metadata_cache
                .put_metadata(
                    key.clone(),
                    Arc::new(FileMetadata {
                        blobs: Vec::new(),
                        properties: HashMap::new(),
                    }),
                )
                .await;
            assert!(puffin_metadata_cache.get_metadata(key).await.is_some());
        }
        cache.evict_puffin_cache(index_id).await;
        assert!(
            puffin_metadata_cache
                .get_metadata(&other_scope_key)
                .await
                .is_none()
        );
        assert!(
            puffin_metadata_cache
                .get_metadata(&newer_metadata_key)
                .await
                .is_some()
        );

        assert!(bloom_cache.get_metadata(bloom_key.clone()).await.is_none());
        assert!(
            inverted_cache
                .get_metadata(file_key.clone())
                .await
                .is_none()
        );
        assert!(
            result_cache
                .get(&predicate, index_id.file_id())
                .await
                .is_none()
        );
        assert!(
            puffin_metadata_cache
                .get_metadata(&metadata_key)
                .await
                .is_none()
        );

        // Refill caches and evict via CacheStrategy to ensure delegation works.
        bloom_cache
            .put_metadata(bloom_key.clone(), Arc::new(BloomFilterMeta::default()))
            .await;
        inverted_cache
            .put_metadata(file_key.clone(), Arc::new(InvertedIndexMetas::default()))
            .await;
        result_cache
            .put(
                predicate.clone(),
                index_id.file_id(),
                Arc::new(RowGroupSelection::default()),
            )
            .await;
        puffin_metadata_cache
            .put_metadata(
                metadata_key.clone(),
                Arc::new(FileMetadata {
                    blobs: Vec::new(),
                    properties: HashMap::new(),
                }),
            )
            .await;

        let strategy = CacheStrategy::EnableAll(cache.clone());
        strategy.evict_puffin_cache(index_id).await;

        assert!(bloom_cache.get_metadata(bloom_key.clone()).await.is_none());
        assert!(
            inverted_cache
                .get_metadata(file_key.clone())
                .await
                .is_none()
        );
        assert!(
            result_cache
                .get(&predicate, index_id.file_id())
                .await
                .is_none()
        );
        assert!(
            puffin_metadata_cache
                .get_metadata(&metadata_key)
                .await
                .is_none()
        );
    }

    fn wide_region_metadata(column_count: u32) -> RegionMetadata {
        let region_id = RegionId::new(1024, 7);
        let mut builder = RegionMetadataBuilder::new(region_id);
        let mut primary_key = Vec::new();

        for column_id in 0..column_count {
            let semantic_type = if column_id < 32 {
                primary_key.push(column_id);
                SemanticType::Tag
            } else {
                SemanticType::Field
            };
            let mut column_schema = ColumnSchema::new(
                format!("wide_column_{column_id}"),
                ConcreteDataType::string_datatype(),
                true,
            );
            column_schema
                .mut_metadata()
                .insert(format!("cache_key_{column_id}"), "cache_value".repeat(4));
            builder.push_column_metadata(ColumnMetadata {
                column_schema,
                semantic_type,
                column_id,
            });
        }

        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: column_count,
        });
        builder.primary_key(primary_key);

        builder.build().unwrap()
    }
}
