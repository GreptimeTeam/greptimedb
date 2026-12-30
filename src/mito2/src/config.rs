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

//! Configurations.

use std::cmp;
use std::path::Path;
use std::time::Duration;

use common_base::memory_limit::MemoryLimit;
use common_base::readable_size::ReadableSize;
use common_memory_manager::OnExhaustedPolicy;
use common_stat::{get_total_cpu_cores, get_total_memory_readable};
use common_telemetry::warn;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

use crate::cache::file_cache::DEFAULT_INDEX_CACHE_PERCENT;
use crate::cache::preload::{DEFAULT_EDIT_PRELOAD_CONCURRENCY, MAX_EDIT_PRELOAD_CONCURRENCY};
use crate::error::Result;
use crate::gc::GcConfig;
use crate::sst::DEFAULT_WRITE_BUFFER_SIZE;

const MULTIPART_UPLOAD_MINIMUM_SIZE: ReadableSize = ReadableSize::mb(5);
const DEFAULT_SERIES_INDEX_MAINTENANCE_INTERVAL: Duration = Duration::from_secs(30 * 60);
/// Default budget of the series index cache. Off until an operator turns it on: it changes which
/// index rows a flush writes, so the switch belongs to whoever owns the workload.
const DEFAULT_SERIES_INDEX_CACHE_SIZE: ReadableSize = ReadableSize(0);
/// Default window a cached series index row stands for.
const DEFAULT_SERIES_INDEX_COVERAGE_BUCKET: Duration = Duration::from_secs(6 * 60 * 60);
/// Default maximum number of SST files to scan concurrently.
pub(crate) const DEFAULT_MAX_CONCURRENT_SCAN_FILES: usize = 384;

// Use `1/GLOBAL_WRITE_BUFFER_SIZE_FACTOR` of OS memory as global write buffer size in default mode
const GLOBAL_WRITE_BUFFER_SIZE_FACTOR: u64 = 8;
/// Use `1/SST_META_CACHE_SIZE_FACTOR` of OS memory size as SST meta cache size in default mode
const SST_META_CACHE_SIZE_FACTOR: u64 = 8;
/// SST meta cache sizes above 512MB are limited to `1/LARGE_SST_META_CACHE_SIZE_FACTOR` of OS memory
/// in default mode
const LARGE_SST_META_CACHE_SIZE_FACTOR: u64 = 64;
/// Use `1/PREFILTER_RESULT_CACHE_SIZE_FACTOR` of OS memory size as prefilter result cache size in default mode
const PREFILTER_RESULT_CACHE_SIZE_FACTOR: u64 = 32;
/// Use `1/INDEX_METADATA_CACHE_SIZE_FACTOR` of OS memory size as index metadata cache size in default mode
const INDEX_METADATA_CACHE_SIZE_FACTOR: u64 = 32;
/// Use `1/MEM_CACHE_SIZE_FACTOR` of OS memory size as mem cache size in default mode
const MEM_CACHE_SIZE_FACTOR: u64 = 16;
/// Use `1/PAGE_CACHE_SIZE_FACTOR` of OS memory size as page cache size in default mode
const PAGE_CACHE_SIZE_FACTOR: u64 = 8;
/// Use `1/INDEX_CREATE_MEM_THRESHOLD_FACTOR` of OS memory size as mem threshold for creating index
const INDEX_CREATE_MEM_THRESHOLD_FACTOR: u64 = 16;

/// Memory accounted against the shared scan limit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanMemoryMode {
    /// Count projected Parquet columns' uncompressed row-group sizes.
    #[default]
    Basic,
    /// Also count cumulative streamed batches.
    Extended,
}

/// Fetch option timeout
pub(crate) const FETCH_OPTION_TIMEOUT: Duration = Duration::from_secs(3);

/// Configuration for [MitoEngine](crate::engine::MitoEngine).
/// Before using the config, call [`MitoConfig::sanitize()`] to validate and normalize it.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
pub struct MitoConfig {
    // Worker configs:
    /// Number of region workers (default: 1/2 of cpu cores).
    /// Sets to 0 to use the default value.
    pub num_workers: usize,
    /// Request channel size of each worker (default 128).
    pub worker_channel_size: usize,
    /// Max batch size for a worker to handle requests (default 64).
    pub worker_request_batch_size: usize,

    // Manifest configs:
    /// Number of meta action updated to trigger a new checkpoint
    /// for the manifest (default 10).
    pub manifest_checkpoint_distance: u64,
    /// Whether to compress manifest and checkpoint file by gzip (default false).
    pub compress_manifest: bool,

    // Background job configs:
    /// Max number of running background index build jobs (default: 1/8 of cpu cores).
    pub max_background_index_builds: usize,
    /// Interval for periodic series-index maintenance. Zero uses the default of 30 minutes.
    #[serde(with = "humantime_serde")]
    pub experimental_series_index_maintenance_interval: Duration,
    /// Memory budget of the exact cache that omits series index rows already covered by a
    /// published index. Zero disables the cache (default: 0B, disabled).
    pub experimental_series_index_cache_size: ReadableSize,
    /// Time window a cached series stands for (default: 6 hours). Must be a multiple of 60
    /// seconds that divides the 5-day series-index merge window.
    #[serde(with = "humantime_serde")]
    pub experimental_series_index_coverage_bucket: Duration,
    /// Max number of running background flush jobs (default: 1/2 of cpu cores).
    pub max_background_flushes: usize,
    /// Max number of running background compaction jobs (default: 1/4 of cpu cores).
    ///
    /// The limit applies to the whole engine, not to each region worker. SST compaction
    /// and background bulk memtable compaction each have their own budget of this size.
    /// For SST compaction, the same limit bounds engine-wide admission of local compaction
    /// units and the merge-output budget of each automatic per-region pick. Outputs sharing
    /// inputs form one unit. Expired SSTs may add one expiration-only unit outside
    /// the merge-output budget; it still consumes a slot in the same admission limit.
    /// Manual compaction keeps using the request's `parallelism`.
    pub max_background_compactions: usize,
    /// Max number of running background purge jobs (default: number of cpu cores).
    pub max_background_purges: usize,
    /// Memory budget for compaction tasks.
    /// Supports absolute size (e.g., "2GiB", "512MB") or percentage of system memory (e.g., "50%").
    /// Setting it to 0 or "unlimited" disables the limit.
    pub experimental_compaction_memory_limit: MemoryLimit,
    /// Behavior when compaction cannot acquire memory from the budget.
    pub experimental_compaction_on_exhausted: OnExhaustedPolicy,
    /// Default per-output parallelism for input decoding and SST column encoding,
    /// bounded independently per stage. Values below 2 disable both.
    /// Tables can override it with `compaction.experimental_output_parallelism`.
    pub experimental_compaction_output_parallelism: usize,

    // Flush configs:
    /// Interval to auto flush a region if it has not flushed yet (default 10 min).
    #[serde(with = "humantime_serde")]
    pub auto_flush_interval: Duration,
    /// Global write buffer size threshold to trigger flush.
    pub global_write_buffer_size: ReadableSize,
    /// Global write buffer size threshold to reject write requests.
    pub global_write_buffer_reject_size: ReadableSize,
    /// Default write buffer size for each region. Regions stall at this size and
    /// reject writes at twice this size. Setting it to 0 disables both limits
    /// unless the table specifies `write_buffer_size`.
    pub default_region_write_buffer_size: ReadableSize,

    // Cache configs:
    /// Cache size for SST metadata. Setting it to 0 to disable the cache.
    pub sst_meta_cache_size: ReadableSize,
    /// Cache size for vectors and arrow arrays. Setting it to 0 to disable the cache.
    pub vector_cache_size: ReadableSize,
    /// Cache size for pages of SST row groups. Setting it to 0 to disable the cache.
    pub page_cache_size: ReadableSize,
    /// Cache size for time series selector (e.g. `last_value()`). Setting it to 0 to disable the cache.
    pub selector_result_cache_size: ReadableSize,
    /// Cache size for flat range scan results. Setting it to 0 to disable the cache.
    pub range_result_cache_size: ReadableSize,
    /// Cache size for prefilter results. Setting it to 0 to disable the cache.
    pub prefilter_result_cache_size: ReadableSize,
    /// Whether to enable the write cache.
    pub enable_write_cache: bool,
    /// File system path for write cache dir's root, defaults to `{data_home}`.
    pub write_cache_path: String,
    /// Capacity for the local write cache. Parquet files and index files share it according to
    /// `index_cache_percent`; least-recently-used entries are evicted when it is full, including
    /// files preloaded for ingested edits. Setting it to 0 disables caching.
    pub write_cache_size: ReadableSize,
    /// Idle time to live for write cache entries. `None` disables expiry.
    #[serde(with = "humantime_serde")]
    pub write_cache_ttl: Option<Duration>,
    /// Preload index (puffin) files into cache on region open (default: true).
    pub preload_index_cache: bool,
    /// Percentage of write cache capacity allocated for index (puffin) files (default: 20).
    /// The remaining capacity is used for data (parquet) files.
    /// Must be between 0 and 100 (exclusive).
    pub index_cache_percent: u8,
    /// Enable background downloading of files to the local cache when accessed during queries (default: true).
    /// When enabled, files will be asynchronously downloaded to improve performance for subsequent reads.
    pub enable_refill_cache_on_read: bool,
    /// Max number of ingested files a region edit preloads into the write cache at the same
    /// time (default: 16). Each added logical SST file (a Parquet file with its index, or one
    /// Narthex file with all its parts) is queued after the manifest edit succeeds; this bounds
    /// how many download at once. The queue holds up to eight times this many files; when it is
    /// full, the least recent data is evicted from the region with the most queued files, or the
    /// new file is dropped. Setting it to 0 disables the preload of ingested files.
    pub ingested_file_preload_concurrency: usize,
    /// Max network bandwidth the preload of ingested files may use per second
    /// (default: unlimited). Setting it to 0 disables the limit.
    /// Accepts a size, e.g. "100MiB".
    /// The limit accounts for the bytes each preload read requests from the object store;
    /// bytes an object store client retries after a failed request are not counted separately.
    pub ingested_file_preload_max_bandwidth: ReadableSize,
    /// Capacity for manifest cache (default: 256MB).
    pub manifest_cache_size: ReadableSize,

    // Other configs:
    /// Buffer size for SST writing.
    // TODO(#9240): Support per-object-store write buffer sizes for backend-specific tuning.
    pub sst_write_buffer_size: ReadableSize,
    /// Maximum number of SST files to scan concurrently when memory accounting
    /// does not cover the scan or the limit is disabled (default 384).
    pub max_concurrent_scan_files: usize,
    /// Whether to allow stale entries read during replay.
    pub allow_stale_entries: bool,
    /// Memory limit for table scans across all queries (default: 30% of system memory).
    /// 15% of it is set aside for reading row groups ahead of scans.
    /// Setting it to 0 or "unlimited" disables the limit.
    /// Supports absolute size (e.g., "2GB") or percentage of system memory (e.g., "50%").
    pub scan_memory_limit: MemoryLimit,
    /// Scan memory accounting: basic counts projected Parquet row groups;
    /// extended also counts cumulative streamed batches. Limited reservations round up to KB.
    /// Internal series merges use the query runtime pool in both modes.
    pub scan_memory_mode: ScanMemoryMode,
    /// Scan memory exhaustion always fails immediately (default: `fail`).
    /// Legacy `wait` and `wait(<duration>)` values are accepted but deprecated:
    /// sanitization warns and replaces them with [`OnExhaustedPolicy::Fail`].
    pub scan_memory_on_exhausted: OnExhaustedPolicy,

    /// Index configs.
    pub index: IndexConfig,
    /// Inverted index configs.
    pub inverted_index: InvertedIndexConfig,
    /// Full-text index configs.
    pub fulltext_index: FulltextIndexConfig,
    /// Bloom filter index configs.
    pub bloom_filter_index: BloomFilterConfig,
    /// JSON path index configs.
    pub json_path_index: JsonPathIndexConfig,

    /// Minimum time interval between two compactions.
    /// To align with the old behavior, the default value is 0 (no restrictions).
    #[serde(with = "humantime_serde")]
    pub min_compaction_interval: Duration,
    /// Whether to schedule compaction after applying a region edit.
    pub schedule_compaction_after_edit: bool,

    /// Whether to enable flat format as the default SST format.
    /// When enabled, forces using BulkMemtable and BulkMemtableBuilder.
    pub default_flat_format: bool,

    /// Uses SST metadata by default for eligible ungrouped `COUNT`, `MIN(ts)`,
    /// and `MAX(ts)` queries, where `ts` is the time index. Parquet footers can
    /// verify file bounds and manifest row counts. Non-append files also require
    /// proof of uniqueness and the absence of deletes. During planning, each
    /// region scan can fetch up to 128 footers missing from both in-memory
    /// metadata caches.
    ///
    /// The SST metadata cache
    /// (`region_engine.mito.sst_meta_cache_size`) is accounted separately from
    /// `region_engine.mito.scan_memory_limit` and `query.memory_pool_size`.
    /// Partial aggregates use captured source containers without a single-instant
    /// snapshot across partitions. Only sequential scans can combine metadata
    /// and scanned rows.
    pub experimental_metadata_aggr: bool,

    pub gc: GcConfig,
}

impl Default for MitoConfig {
    fn default() -> Self {
        let mut mito_config = MitoConfig {
            num_workers: divide_num_cpus(2),
            worker_channel_size: 128,
            worker_request_batch_size: 64,
            manifest_checkpoint_distance: 10,
            compress_manifest: false,
            max_background_index_builds: divide_num_cpus(8),

            experimental_series_index_maintenance_interval:
                DEFAULT_SERIES_INDEX_MAINTENANCE_INTERVAL,
            experimental_series_index_cache_size: DEFAULT_SERIES_INDEX_CACHE_SIZE,
            experimental_series_index_coverage_bucket: DEFAULT_SERIES_INDEX_COVERAGE_BUCKET,

            max_background_flushes: divide_num_cpus(2),
            max_background_compactions: divide_num_cpus(4),
            max_background_purges: get_total_cpu_cores(),
            experimental_compaction_memory_limit: MemoryLimit::Unlimited,
            experimental_compaction_on_exhausted: OnExhaustedPolicy::default(),
            experimental_compaction_output_parallelism: 1,
            auto_flush_interval: Duration::from_secs(10 * 60),
            global_write_buffer_size: ReadableSize::gb(1),
            global_write_buffer_reject_size: ReadableSize::gb(2),
            default_region_write_buffer_size: ReadableSize::mb(0),
            sst_meta_cache_size: ReadableSize::mb(128),
            vector_cache_size: ReadableSize::mb(512),
            page_cache_size: ReadableSize::mb(512),
            selector_result_cache_size: ReadableSize::mb(512),
            range_result_cache_size: ReadableSize::mb(512),
            prefilter_result_cache_size: ReadableSize::mb(128),
            enable_write_cache: false,
            write_cache_path: String::new(),
            write_cache_size: ReadableSize::gb(5),
            write_cache_ttl: None,
            preload_index_cache: true,
            index_cache_percent: DEFAULT_INDEX_CACHE_PERCENT,
            enable_refill_cache_on_read: true,
            ingested_file_preload_concurrency: DEFAULT_EDIT_PRELOAD_CONCURRENCY,
            ingested_file_preload_max_bandwidth: ReadableSize::mb(0),
            manifest_cache_size: ReadableSize::mb(256),
            sst_write_buffer_size: DEFAULT_WRITE_BUFFER_SIZE,
            max_concurrent_scan_files: DEFAULT_MAX_CONCURRENT_SCAN_FILES,
            allow_stale_entries: false,
            scan_memory_limit: MemoryLimit::Percentage(30),
            scan_memory_mode: ScanMemoryMode::Basic,
            scan_memory_on_exhausted: OnExhaustedPolicy::Fail,
            index: IndexConfig::default(),
            inverted_index: InvertedIndexConfig::default(),
            fulltext_index: FulltextIndexConfig::default(),
            bloom_filter_index: BloomFilterConfig::default(),
            json_path_index: JsonPathIndexConfig::default(),
            min_compaction_interval: Duration::from_secs(0),
            schedule_compaction_after_edit: true,
            default_flat_format: true,
            experimental_metadata_aggr: true,
            gc: GcConfig::default(),
        };

        // Adjust buffer and cache size according to system memory if we can.
        if let Some(sys_memory) = get_total_memory_readable() {
            mito_config.adjust_buffer_and_cache_size(sys_memory);
        }

        mito_config
    }
}

impl MitoConfig {
    /// Returns the create mode of every index type for the selected phase.
    pub(crate) fn create_modes(&self, compact: bool) -> [CreateMode; 4] {
        if compact {
            [
                self.inverted_index.create_on_compaction,
                self.fulltext_index.create_on_compaction,
                self.bloom_filter_index.create_on_compaction,
                self.json_path_index.create_on_compaction,
            ]
        } else {
            [
                self.inverted_index.create_on_flush,
                self.fulltext_index.create_on_flush,
                self.bloom_filter_index.create_on_flush,
                self.json_path_index.create_on_flush,
            ]
        }
    }

    /// Whether any index type builds synchronously in the selected phase.
    ///
    /// `compact` selects compaction when true and flush when false. A
    /// [`CreateMode::Auto`] index follows [`IndexConfig::build_mode`].
    pub fn has_sync_indexes(&self, compact: bool) -> bool {
        self.create_modes(compact)
            .into_iter()
            .any(|mode| mode.resolve(self.index.build_mode) == Some(IndexBuildMode::Sync))
    }

    /// Whether any index type builds asynchronously in the selected phase.
    ///
    /// `compact` selects compaction when true and flush when false. A
    /// [`CreateMode::Auto`] index follows [`IndexConfig::build_mode`].
    pub fn has_async_indexes(&self, compact: bool) -> bool {
        self.create_modes(compact)
            .into_iter()
            .any(|mode| mode.resolve(self.index.build_mode) == Some(IndexBuildMode::Async))
    }

    /// Whether the JSON path index builds synchronously in the selected phase.
    ///
    /// `compact` selects compaction when true and flush when false.
    pub fn sync_json_path_index(&self, compact: bool) -> bool {
        let create = if compact {
            self.json_path_index.create_on_compaction
        } else {
            self.json_path_index.create_on_flush
        };
        create.resolve(self.index.build_mode) == Some(IndexBuildMode::Sync)
    }

    /// Sanitize incorrect configurations.
    ///
    /// Returns an error if there is a configuration that unable to sanitize.
    pub fn sanitize(&mut self, data_home: &str) -> Result<()> {
        if matches!(
            self.scan_memory_on_exhausted,
            OnExhaustedPolicy::Wait { .. }
        ) {
            warn!(
                "scan_memory_on_exhausted = {:?} is deprecated and is treated as fail; \
                 scan memory exhaustion now fails immediately. Set scan_memory_on_exhausted = \"fail\"",
                self.scan_memory_on_exhausted
            );
            self.scan_memory_on_exhausted = OnExhaustedPolicy::Fail;
        }

        // Use default value if `num_workers` is 0.
        if self.num_workers == 0 {
            self.num_workers = divide_num_cpus(2);
        }

        // Sanitize channel size.
        if self.worker_channel_size == 0 {
            warn!("Sanitize channel size 0 to 1");
            self.worker_channel_size = 1;
        }

        if self.max_background_flushes == 0 {
            warn!(
                "Sanitize max background flushes 0 to {}",
                divide_num_cpus(2)
            );
            self.max_background_flushes = divide_num_cpus(2);
        }
        if self.max_background_compactions == 0 {
            warn!(
                "Sanitize max background compactions 0 to {}",
                divide_num_cpus(4)
            );
            self.max_background_compactions = divide_num_cpus(4);
        }
        if self.max_background_purges == 0 {
            let cpu_cores = get_total_cpu_cores();
            warn!("Sanitize max background purges 0 to {}", cpu_cores);
            self.max_background_purges = cpu_cores;
        }

        if self
            .experimental_series_index_maintenance_interval
            .is_zero()
        {
            warn!("Sanitize series-index maintenance interval 0 to five minutes");
            self.experimental_series_index_maintenance_interval =
                DEFAULT_SERIES_INDEX_MAINTENANCE_INTERVAL;
        }

        // An invalid bucket would either split a V2 time bound or cross a merge window. A
        // sub-second bucket is rejected rather than truncated: the configured value and the one
        // the writer uses would otherwise disagree.
        let bucket = self.experimental_series_index_coverage_bucket;
        let valid_bucket = bucket.subsec_nanos() == 0
            && i64::try_from(bucket.as_secs()).is_ok_and(|seconds| {
                crate::series_index::coverage::CoverageBucketConfig::new(seconds).is_ok()
            });
        if !valid_bucket {
            warn!(
                "Sanitize series index coverage bucket {:?} to {:?}",
                bucket, DEFAULT_SERIES_INDEX_COVERAGE_BUCKET
            );
            self.experimental_series_index_coverage_bucket = DEFAULT_SERIES_INDEX_COVERAGE_BUCKET;
        }

        // A budget below the shard floor cannot hold its own cache table, so the cache would
        // exceed the limit it was given. Disable it instead of overshooting.
        let cache_size = self.experimental_series_index_cache_size.as_bytes() as usize;
        if cache_size != 0 && cache_size < crate::series_index::cache::MIN_CACHE_BYTES {
            warn!(
                "Disable the series index cache: budget {}B is below the {}B minimum",
                cache_size,
                crate::series_index::cache::MIN_CACHE_BYTES
            );
            self.experimental_series_index_cache_size = ReadableSize(0);
        }

        if self.global_write_buffer_reject_size <= self.global_write_buffer_size {
            self.global_write_buffer_reject_size = self.global_write_buffer_size * 2;
            warn!(
                "Sanitize global write buffer reject size to {}",
                self.global_write_buffer_reject_size
            );
        }

        if self.sst_write_buffer_size < MULTIPART_UPLOAD_MINIMUM_SIZE {
            self.sst_write_buffer_size = MULTIPART_UPLOAD_MINIMUM_SIZE;
            warn!(
                "Sanitize sst write buffer size to {}",
                self.sst_write_buffer_size
            );
        }

        // Sets write cache path if it is empty.
        if self.write_cache_path.trim().is_empty() {
            self.write_cache_path = data_home.to_string();
        }

        // Validate index_cache_percent is within valid range (0, 100)
        if self.index_cache_percent == 0 || self.index_cache_percent >= 100 {
            warn!(
                "Invalid index_cache_percent {}, resetting to default {}",
                self.index_cache_percent, DEFAULT_INDEX_CACHE_PERCENT
            );
            self.index_cache_percent = DEFAULT_INDEX_CACHE_PERCENT;
        }

        if self.ingested_file_preload_concurrency > MAX_EDIT_PRELOAD_CONCURRENCY {
            warn!(
                "Sanitize ingested_file_preload_concurrency {} to {}",
                self.ingested_file_preload_concurrency, MAX_EDIT_PRELOAD_CONCURRENCY
            );
            self.ingested_file_preload_concurrency = MAX_EDIT_PRELOAD_CONCURRENCY;
        }

        self.index.sanitize(data_home, &self.inverted_index)?;

        Ok(())
    }

    fn adjust_buffer_and_cache_size(&mut self, sys_memory: ReadableSize) {
        // shouldn't be greater than 1G in default mode.
        let global_write_buffer_size = cmp::min(
            sys_memory / GLOBAL_WRITE_BUFFER_SIZE_FACTOR,
            ReadableSize::gb(1),
        );
        // Use 2x of global write buffer size as global write buffer reject size.
        let global_write_buffer_reject_size = global_write_buffer_size * 2;
        // Page-index-bearing SST metadata can be much larger than footers alone.
        // Keep the auto-sized default bounded, but let the bound grow on large machines.
        let sst_meta_cache_size = cmp::min(
            sys_memory / SST_META_CACHE_SIZE_FACTOR,
            cmp::max(
                ReadableSize::mb(512),
                sys_memory / LARGE_SST_META_CACHE_SIZE_FACTOR,
            ),
        );
        let prefilter_result_cache_size = cmp::min(
            sys_memory / PREFILTER_RESULT_CACHE_SIZE_FACTOR,
            ReadableSize::mb(128),
        );
        // shouldn't be greater than 512MB in default mode.
        let mem_cache_size = cmp::min(sys_memory / MEM_CACHE_SIZE_FACTOR, ReadableSize::mb(512));
        let page_cache_size = sys_memory / PAGE_CACHE_SIZE_FACTOR;

        self.global_write_buffer_size = global_write_buffer_size;
        self.global_write_buffer_reject_size = global_write_buffer_reject_size;
        self.sst_meta_cache_size = sst_meta_cache_size;
        self.vector_cache_size = mem_cache_size;
        self.page_cache_size = page_cache_size;
        self.selector_result_cache_size = mem_cache_size;
        self.range_result_cache_size = mem_cache_size;
        // Use a smaller cache size because prefilter result usually should be small.
        self.prefilter_result_cache_size = prefilter_result_cache_size;

        self.index.adjust_buffer_and_cache_size(sys_memory);
    }

    /// Enable write cache.
    #[cfg(test)]
    pub fn enable_write_cache(
        mut self,
        path: String,
        size: ReadableSize,
        ttl: Option<Duration>,
    ) -> Self {
        self.enable_write_cache = true;
        self.write_cache_path = path;
        self.write_cache_size = size;
        self.write_cache_ttl = ttl;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_scan_memory_policy_upgrade() {
        for policy in [
            None,
            Some("fail"),
            Some("skip"),
            Some("wait"),
            Some("wait(30s)"),
        ] {
            let input = policy
                .map(|policy| format!("scan_memory_on_exhausted = {policy:?}"))
                .unwrap_or_default();
            let mut config: MitoConfig = toml::from_str(&input).unwrap();
            let compaction_policy = config.experimental_compaction_on_exhausted;
            config.sanitize("/data").unwrap();
            assert_eq!(OnExhaustedPolicy::Fail, config.scan_memory_on_exhausted);
            assert_eq!(
                compaction_policy,
                config.experimental_compaction_on_exhausted
            );
            let serialized = toml::to_string(&config).unwrap();
            assert!(serialized.contains("scan_memory_on_exhausted = \"fail\""));
            config.sanitize("/data").unwrap();
            assert_eq!(serialized, toml::to_string(&config).unwrap());
        }
        for policy in ["unknown", "wait(invalid)", "wait()"] {
            assert!(
                toml::from_str::<MitoConfig>(&format!("scan_memory_on_exhausted = {policy:?}"))
                    .is_err()
            );
        }
    }

    #[test]
    fn test_sanitize_ingested_file_preload_concurrency() {
        let mut config: MitoConfig = toml::from_str(&format!(
            "ingested_file_preload_concurrency = {}",
            MAX_EDIT_PRELOAD_CONCURRENCY + 1
        ))
        .unwrap();

        config.sanitize("/data").unwrap();

        assert_eq!(
            MAX_EDIT_PRELOAD_CONCURRENCY,
            config.ingested_file_preload_concurrency
        );
    }

    #[test]
    fn test_default_auto_flush_interval() {
        assert_eq!(
            Duration::from_secs(10 * 60),
            MitoConfig::default().auto_flush_interval
        );
    }

    #[test]
    fn test_adjust_sst_metadata_and_prefilter_cache_caps_independently() {
        let mut config = MitoConfig::default();

        config.adjust_buffer_and_cache_size(ReadableSize::gb(1));
        assert_eq!(ReadableSize::mb(128), config.sst_meta_cache_size);
        assert_eq!(ReadableSize::mb(32), config.prefilter_result_cache_size);

        config.adjust_buffer_and_cache_size(ReadableSize::gb(32));
        assert_eq!(ReadableSize::mb(512), config.sst_meta_cache_size);

        config.adjust_buffer_and_cache_size(ReadableSize::gb(256));
        assert_eq!(ReadableSize::gb(4), config.sst_meta_cache_size);
        assert_eq!(ReadableSize::mb(128), config.prefilter_result_cache_size);
    }

    #[test]
    fn test_series_index_config() {
        assert_eq!(
            MitoConfig::default().experimental_series_index_maintenance_interval,
            Duration::from_secs(30 * 60)
        );
        let mut config: MitoConfig =
            toml::from_str("experimental_series_index_maintenance_interval = '30s'").unwrap();
        config.sanitize("/data").unwrap();
        assert_eq!(
            config.experimental_series_index_maintenance_interval,
            Duration::from_secs(30)
        );
        let restored: MitoConfig = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(config, restored);

        let mut config: MitoConfig =
            toml::from_str("experimental_series_index_maintenance_interval = '0s'").unwrap();
        config.sanitize("/data").unwrap();
        assert_eq!(
            config.experimental_series_index_maintenance_interval,
            MitoConfig::default().experimental_series_index_maintenance_interval
        );
    }

    #[test]
    fn test_series_index_cache_config() {
        let defaults = MitoConfig::default();
        // The cache changes what a flush writes, so it stays off until an operator asks for it.
        assert_eq!(
            defaults.experimental_series_index_cache_size,
            ReadableSize(0)
        );
        assert_eq!(
            defaults.experimental_series_index_coverage_bucket,
            Duration::from_secs(6 * 3600)
        );

        // A valid bucket and budget survive sanitizing unchanged.
        let mut config: MitoConfig = toml::from_str(
            "experimental_series_index_cache_size = '512MiB'\n\
             experimental_series_index_coverage_bucket = '1h'",
        )
        .unwrap();
        config.sanitize("/data").unwrap();
        assert_eq!(
            config.experimental_series_index_cache_size,
            ReadableSize::mb(512)
        );
        assert_eq!(
            config.experimental_series_index_coverage_bucket,
            Duration::from_secs(3600)
        );

        // Zero disables the cache and stays zero.
        let mut config: MitoConfig =
            toml::from_str("experimental_series_index_cache_size = '0B'").unwrap();
        config.sanitize("/data").unwrap();
        assert_eq!(config.experimental_series_index_cache_size, ReadableSize(0));

        // A sub-second bucket is rejected instead of being truncated to whole seconds.
        let mut config: MitoConfig =
            toml::from_str("experimental_series_index_coverage_bucket = '60500ms'").unwrap();
        config.sanitize("/data").unwrap();
        assert_eq!(
            config.experimental_series_index_coverage_bucket,
            MitoConfig::default().experimental_series_index_coverage_bucket
        );

        // A bucket that does not divide the merge window is rejected.
        let mut config: MitoConfig =
            toml::from_str("experimental_series_index_coverage_bucket = '7h'").unwrap();
        config.sanitize("/data").unwrap();
        assert_eq!(
            config.experimental_series_index_coverage_bucket,
            MitoConfig::default().experimental_series_index_coverage_bucket
        );

        // A budget that cannot hold the shard floor disables the cache rather than overshooting
        // it. The floor is twice the table the sets need, because the table is half the budget.
        for size in ["4KiB", "8KiB", "16KiB"] {
            let mut config: MitoConfig =
                toml::from_str(&format!("experimental_series_index_cache_size = '{size}'"))
                    .unwrap();
            config.sanitize("/data").unwrap();
            assert_eq!(
                config.experimental_series_index_cache_size,
                ReadableSize(0),
                "{size}"
            );
        }
        let mut config: MitoConfig =
            toml::from_str("experimental_series_index_cache_size = '17KiB'").unwrap();
        config.sanitize("/data").unwrap();
        assert_eq!(
            config.experimental_series_index_cache_size,
            ReadableSize::kb(17)
        );
    }

    #[test]
    fn test_create_mode_resolve_and_compatibility() {
        assert_eq!(
            CreateMode::Auto.resolve(IndexBuildMode::Sync),
            Some(IndexBuildMode::Sync)
        );
        assert_eq!(
            CreateMode::Auto.resolve(IndexBuildMode::Async),
            Some(IndexBuildMode::Async)
        );
        assert_eq!(
            CreateMode::Sync.resolve(IndexBuildMode::Async),
            Some(IndexBuildMode::Sync)
        );
        assert_eq!(
            CreateMode::Async.resolve(IndexBuildMode::Sync),
            Some(IndexBuildMode::Async)
        );
        assert_eq!(CreateMode::Disable.resolve(IndexBuildMode::Sync), None);

        for mode in [CreateMode::Auto, CreateMode::Sync, CreateMode::Async] {
            assert!(mode.auto(), "{mode:?}");
            assert!(!mode.disabled(), "{mode:?}");
        }
        assert!(!CreateMode::Disable.auto());
        assert!(CreateMode::Disable.disabled());
    }

    #[test]
    fn test_index_create_mode_config() {
        let defaults = MitoConfig::default();
        assert_eq!(defaults.json_path_index, JsonPathIndexConfig::default());
        assert_eq!(defaults.json_path_index.create_on_flush, CreateMode::Auto);
        assert_eq!(
            defaults.json_path_index.create_on_compaction,
            CreateMode::Auto
        );

        // Existing `auto`/`disable` spellings stay accepted, while the new
        // `sync`/`async` spellings select a concrete build mode per phase.
        let config: MitoConfig = toml::from_str(
            r#"
            [inverted_index]
            create_on_flush = "auto"
            create_on_compaction = "disable"
            apply_on_query = "disable"

            [fulltext_index]
            create_on_flush = "sync"
            create_on_compaction = "async"

            [bloom_filter_index]
            create_on_flush = "disable"
            create_on_compaction = "auto"

            [json_path_index]
            create_on_flush = "async"
            create_on_compaction = "sync"
            "#,
        )
        .unwrap();
        assert_eq!(config.inverted_index.create_on_flush, CreateMode::Auto);
        assert_eq!(
            config.inverted_index.create_on_compaction,
            CreateMode::Disable
        );
        assert_eq!(config.inverted_index.apply_on_query, Mode::Disable);
        assert_eq!(config.fulltext_index.create_on_flush, CreateMode::Sync);
        assert_eq!(
            config.fulltext_index.create_on_compaction,
            CreateMode::Async
        );
        assert_eq!(config.fulltext_index.apply_on_query, Mode::Auto);
        assert_eq!(
            config.bloom_filter_index.create_on_flush,
            CreateMode::Disable
        );
        assert_eq!(
            config.bloom_filter_index.create_on_compaction,
            CreateMode::Auto
        );
        assert_eq!(config.json_path_index.create_on_flush, CreateMode::Async);
        assert_eq!(
            config.json_path_index.create_on_compaction,
            CreateMode::Sync
        );

        let serialized = toml::to_string(&config).unwrap();
        let restored: MitoConfig = toml::from_str(&serialized).unwrap();
        assert_eq!(config, restored);
    }

    #[test]
    fn test_index_build_phase_modes() {
        let mut config = MitoConfig::default();
        // Auto follows the default Sync build mode.
        assert!(config.has_sync_indexes(false));
        assert!(config.has_sync_indexes(true));
        assert!(!config.has_async_indexes(false));
        assert!(!config.has_async_indexes(true));
        assert!(config.sync_json_path_index(false));
        assert!(config.sync_json_path_index(true));

        config.index.build_mode = IndexBuildMode::Async;
        assert!(!config.has_sync_indexes(false));
        assert!(!config.has_sync_indexes(true));
        assert!(config.has_async_indexes(false));
        assert!(config.has_async_indexes(true));
        assert!(!config.sync_json_path_index(false));
        assert!(!config.sync_json_path_index(true));

        // A phase-specific override changes only its phase.
        config.inverted_index.create_on_flush = CreateMode::Sync;
        assert!(config.has_sync_indexes(false));
        assert!(!config.has_sync_indexes(true));
        assert!(config.has_async_indexes(false));
        assert!(config.has_async_indexes(true));

        // The JSON path index has its own phase settings and contributes to
        // both aggregate helpers.
        config.inverted_index.create_on_flush = CreateMode::Disable;
        config.fulltext_index.create_on_flush = CreateMode::Disable;
        config.bloom_filter_index.create_on_flush = CreateMode::Disable;
        config.json_path_index.create_on_flush = CreateMode::Sync;
        assert!(config.has_sync_indexes(false));
        assert!(!config.has_async_indexes(false));
        assert!(config.sync_json_path_index(false));

        config.json_path_index.create_on_compaction = CreateMode::Async;
        assert!(!config.has_sync_indexes(true));
        assert!(config.has_async_indexes(true));
        assert!(!config.sync_json_path_index(true));

        config.json_path_index.create_on_flush = CreateMode::Disable;
        assert!(!config.has_sync_indexes(false));
        assert!(!config.has_async_indexes(false));
        assert!(!config.sync_json_path_index(false));
    }
}

/// Index build mode.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum IndexBuildMode {
    /// Build index synchronously.
    #[default]
    Sync,
    /// Build index asynchronously.
    Async,
}

/// When to create an index during a lifecycle phase.
///
/// Unlike [`Mode`], this selects whether the index is built synchronously with
/// the SST, asynchronously after it is written, or not at all. [`CreateMode::Auto`]
/// follows [`IndexConfig::build_mode`].
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum CreateMode {
    /// Follow the engine-wide [`IndexConfig::build_mode`].
    #[default]
    Auto,
    /// Build the index synchronously with the SST.
    Sync,
    /// Build the index in the background after the SST is written.
    Async,
    /// Never build the index in this phase.
    Disable,
}

impl CreateMode {
    /// Resolves this mode to a concrete build mode for a lifecycle phase.
    ///
    /// `default` is the engine-wide [`IndexConfig::build_mode`] that
    /// [`CreateMode::Auto`] follows. Returns `None` when creation is disabled.
    pub fn resolve(&self, default: IndexBuildMode) -> Option<IndexBuildMode> {
        match self {
            Self::Auto => Some(default),
            Self::Sync => Some(IndexBuildMode::Sync),
            Self::Async => Some(IndexBuildMode::Async),
            Self::Disable => None,
        }
    }

    /// Whether the index is created in this phase.
    ///
    /// Kept compatible with [`Mode::auto`] so callers that only ask whether an
    /// index is built keep working. [`CreateMode::Sync`] and [`CreateMode::Async`]
    /// both build the index; only [`CreateMode::Disable`] does not.
    pub fn auto(&self) -> bool {
        !self.disabled()
    }

    /// Whether creation is disabled in this phase.
    pub fn disabled(&self) -> bool {
        matches!(self, Self::Disable)
    }
}

#[serde_as]
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
pub struct IndexConfig {
    /// Auxiliary directory path for the index in filesystem, used to
    /// store intermediate files for creating the index and staging files
    /// for searching the index, defaults to `{data_home}/index_intermediate`.
    ///
    /// This path contains two subdirectories:
    /// - `__intm`: for storing intermediate files used during creating index.
    /// - `staging`: for storing staging files used during searching index.
    ///
    /// The default name for this directory is `index_intermediate` for backward compatibility.
    pub aux_path: String,

    /// The max capacity of the staging directory.
    pub staging_size: ReadableSize,
    /// The TTL of the staging directory.
    /// Defaults to 7 days.
    /// Setting it to "0s" to disable TTL.
    #[serde(with = "humantime_serde")]
    pub staging_ttl: Option<Duration>,

    /// Index Build Mode
    pub build_mode: IndexBuildMode,

    /// Write buffer size for creating the index.
    pub write_buffer_size: ReadableSize,

    /// Cache size for metadata of puffin files. Setting it to 0 to disable the cache.
    pub metadata_cache_size: ReadableSize,
    /// Cache size for inverted index content. Setting it to 0 to disable the cache.
    pub content_cache_size: ReadableSize,
    /// Page size for inverted index content.
    pub content_cache_page_size: ReadableSize,
    /// Cache size for index result. Setting it to 0 to disable the cache.
    pub result_cache_size: ReadableSize,
}

impl Default for IndexConfig {
    fn default() -> Self {
        Self {
            aux_path: String::new(),
            staging_size: ReadableSize::gb(2),
            staging_ttl: Some(Duration::from_secs(7 * 24 * 60 * 60)),
            build_mode: IndexBuildMode::default(),
            write_buffer_size: ReadableSize::mb(8),
            metadata_cache_size: ReadableSize::mb(64),
            content_cache_size: ReadableSize::mb(128),
            content_cache_page_size: ReadableSize::kb(64),
            result_cache_size: ReadableSize::mb(128),
        }
    }
}

impl IndexConfig {
    pub fn sanitize(
        &mut self,
        data_home: &str,
        inverted_index: &InvertedIndexConfig,
    ) -> Result<()> {
        #[allow(deprecated)]
        if self.aux_path.is_empty() && !inverted_index.intermediate_path.is_empty() {
            self.aux_path.clone_from(&inverted_index.intermediate_path);
            warn!(
                "`inverted_index.intermediate_path` is deprecated, use
                 `index.aux_path` instead. Set `index.aux_path` to {}",
                &inverted_index.intermediate_path
            )
        }
        if self.aux_path.is_empty() {
            let path = Path::new(data_home).join("index_intermediate");
            self.aux_path = path.as_os_str().to_string_lossy().to_string();
        }

        if self.write_buffer_size < MULTIPART_UPLOAD_MINIMUM_SIZE {
            self.write_buffer_size = MULTIPART_UPLOAD_MINIMUM_SIZE;
            warn!(
                "Sanitize index write buffer size to {}",
                self.write_buffer_size
            );
        }

        if self.staging_ttl.map(|ttl| ttl.is_zero()).unwrap_or(false) {
            self.staging_ttl = None;
        }

        Ok(())
    }

    pub fn adjust_buffer_and_cache_size(&mut self, sys_memory: ReadableSize) {
        let cache_size = cmp::min(sys_memory / MEM_CACHE_SIZE_FACTOR, ReadableSize::mb(128));
        self.result_cache_size = cmp::min(self.result_cache_size, cache_size);
        self.content_cache_size = cmp::min(self.content_cache_size, cache_size);

        let metadata_cache_size = cmp::min(
            sys_memory / INDEX_METADATA_CACHE_SIZE_FACTOR,
            ReadableSize::mb(64),
        );
        self.metadata_cache_size = cmp::min(self.metadata_cache_size, metadata_cache_size);
    }
}

/// Operational mode for certain actions.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// The action is performed automatically based on internal criteria.
    #[default]
    Auto,
    /// The action is explicitly disabled.
    Disable,
}

impl Mode {
    /// Whether the action is disabled.
    pub fn disabled(&self) -> bool {
        matches!(self, Mode::Disable)
    }

    /// Whether the action is automatic.
    pub fn auto(&self) -> bool {
        matches!(self, Mode::Auto)
    }
}

/// Memory threshold for performing certain actions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MemoryThreshold {
    /// Automatically determine the threshold based on internal criteria.
    #[default]
    Auto,
    /// Unlimited memory.
    Unlimited,
    /// Fixed memory threshold.
    #[serde(untagged)]
    Size(ReadableSize),
}

/// Configuration options for the inverted index.
#[serde_as]
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
pub struct InvertedIndexConfig {
    /// When to create the index on flush.
    pub create_on_flush: CreateMode,
    /// When to create the index on compaction.
    pub create_on_compaction: CreateMode,
    /// Whether to apply the index on query: automatically or never.
    pub apply_on_query: Mode,

    /// Memory threshold for performing an external sort during index creation.
    pub mem_threshold_on_create: MemoryThreshold,

    #[deprecated = "use [IndexConfig::aux_path] instead"]
    #[serde(skip_serializing)]
    pub intermediate_path: String,

    #[deprecated = "use [IndexConfig::write_buffer_size] instead"]
    #[serde(skip_serializing)]
    pub write_buffer_size: ReadableSize,
}

impl Default for InvertedIndexConfig {
    #[allow(deprecated)]
    fn default() -> Self {
        Self {
            create_on_flush: CreateMode::Auto,
            create_on_compaction: CreateMode::Auto,
            apply_on_query: Mode::Auto,
            mem_threshold_on_create: MemoryThreshold::Auto,
            write_buffer_size: ReadableSize::mb(8),
            intermediate_path: String::new(),
        }
    }
}

impl InvertedIndexConfig {
    pub fn mem_threshold_on_create(&self) -> Option<usize> {
        match self.mem_threshold_on_create {
            MemoryThreshold::Auto => {
                if let Some(sys_memory) = get_total_memory_readable() {
                    Some((sys_memory / INDEX_CREATE_MEM_THRESHOLD_FACTOR).as_bytes() as usize)
                } else {
                    Some(ReadableSize::mb(64).as_bytes() as usize)
                }
            }
            MemoryThreshold::Unlimited => None,
            MemoryThreshold::Size(size) => Some(size.as_bytes() as usize),
        }
    }
}

/// Configuration options for the full-text index.
#[serde_as]
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
pub struct FulltextIndexConfig {
    /// When to create the index on flush.
    pub create_on_flush: CreateMode,
    /// When to create the index on compaction.
    pub create_on_compaction: CreateMode,
    /// Whether to apply the index on query: automatically or never.
    pub apply_on_query: Mode,
    /// Memory threshold for creating the index.
    pub mem_threshold_on_create: MemoryThreshold,
    /// Whether to compress the index data.
    pub compress: bool,
}

impl Default for FulltextIndexConfig {
    fn default() -> Self {
        Self {
            create_on_flush: CreateMode::Auto,
            create_on_compaction: CreateMode::Auto,
            apply_on_query: Mode::Auto,
            mem_threshold_on_create: MemoryThreshold::Auto,
            compress: true,
        }
    }
}

impl FulltextIndexConfig {
    pub fn mem_threshold_on_create(&self) -> usize {
        match self.mem_threshold_on_create {
            MemoryThreshold::Auto => {
                if let Some(sys_memory) = get_total_memory_readable() {
                    (sys_memory / INDEX_CREATE_MEM_THRESHOLD_FACTOR).as_bytes() as _
                } else {
                    ReadableSize::mb(64).as_bytes() as _
                }
            }
            MemoryThreshold::Unlimited => usize::MAX,
            MemoryThreshold::Size(size) => size.as_bytes() as _,
        }
    }
}

/// Configuration options for the bloom filter.
#[serde_as]
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
pub struct BloomFilterConfig {
    /// When to create the index on flush.
    pub create_on_flush: CreateMode,
    /// When to create the index on compaction.
    pub create_on_compaction: CreateMode,
    /// Whether to apply the index on query: automatically or never.
    pub apply_on_query: Mode,
    /// Memory threshold for creating the index.
    pub mem_threshold_on_create: MemoryThreshold,
}

impl Default for BloomFilterConfig {
    fn default() -> Self {
        Self {
            create_on_flush: CreateMode::Auto,
            create_on_compaction: CreateMode::Auto,
            apply_on_query: Mode::Auto,
            mem_threshold_on_create: MemoryThreshold::Auto,
        }
    }
}

impl BloomFilterConfig {
    pub fn mem_threshold_on_create(&self) -> Option<usize> {
        match self.mem_threshold_on_create {
            MemoryThreshold::Auto => {
                if let Some(sys_memory) = get_total_memory_readable() {
                    Some((sys_memory / INDEX_CREATE_MEM_THRESHOLD_FACTOR).as_bytes() as usize)
                } else {
                    Some(ReadableSize::mb(64).as_bytes() as usize)
                }
            }
            MemoryThreshold::Unlimited => None,
            MemoryThreshold::Size(size) => Some(size.as_bytes() as usize),
        }
    }
}

/// Configuration options for the JSON path index.
#[serde_as]
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
pub struct JsonPathIndexConfig {
    /// When to create the JSON path index on flush.
    pub create_on_flush: CreateMode,
    /// When to create the JSON path index on compaction.
    pub create_on_compaction: CreateMode,
}

impl Default for JsonPathIndexConfig {
    fn default() -> Self {
        Self {
            create_on_flush: CreateMode::Auto,
            create_on_compaction: CreateMode::Auto,
        }
    }
}

/// Divide cpu num by a non-zero `divisor` and returns at least 1.
pub(crate) fn divide_num_cpus(divisor: usize) -> usize {
    debug_assert!(divisor > 0);
    let cores = get_total_cpu_cores();
    debug_assert!(cores > 0);

    cores.div_ceil(divisor)
}
