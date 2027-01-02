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

pub(crate) mod compaction_progress;
pub(crate) mod file_metadata;
pub(crate) mod manifest_size;

use std::time::{Duration, Instant};

use lazy_static::lazy_static;
use prometheus::*;
use puffin::puffin_manager::stager::StagerNotifier;

/// Stage label.
pub const STAGE_LABEL: &str = "stage";
/// Type label.
pub const TYPE_LABEL: &str = "type";
const CACHE_EVICTION_CAUSE: &str = "cause";
/// Reason to flush.
pub const FLUSH_REASON: &str = "reason";
/// Reason to wait for writes in flight.
const DRAIN_REASON: &str = "reason";
/// File type label.
pub const FILE_TYPE_LABEL: &str = "file_type";
/// Region worker id label.
pub const WORKER_LABEL: &str = "worker";
/// Partition label.
pub const PARTITION_LABEL: &str = "partition";
/// Staging dir type label.
pub const STAGING_TYPE: &str = "index_staging";
/// Recycle bin type label.
pub const RECYCLE_TYPE: &str = "recycle_bin";

/// Discard reason when a creator exceeds its retained-memory allowance.
pub(crate) const INDEX_DISCARD_MEMORY_BUDGET_EXCEEDED: &str = "memory_budget_exceeded";

// Write metrics.
lazy_static! {
    /// Wall time per Narthex pair written by the bulk Remote Write frontend.
    pub static ref NARTHEX_PAIR_STAGE_SECONDS: HistogramVec = register_histogram_vec!(
        "greptime_mito_narthex_pair_stage_seconds",
        concat!(
            "Inclusive wall time per FE Narthex pair. Total includes the optional row observer ",
            "but excludes publication and outer error cleanup. Sample time includes nested series ",
            "appends. Open, write and close cover both writers, including buffering and waiting. ",
            "Stages overlap."
        ),
        &[STAGE_LABEL],
        {
            let mut buckets = exponential_buckets(0.00001, 1.5, 23).unwrap();
            buckets.extend([0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 30.0, 60.0]);
            buckets
        },
    )
    .unwrap();

    /// Global write buffer size in bytes.
    pub static ref WRITE_BUFFER_BYTES: IntGauge =
        register_int_gauge!("greptime_mito_write_buffer_bytes", "mito write buffer bytes").unwrap();
    /// Gauge for open regions in each worker.
    pub static ref REGION_COUNT: IntGaugeVec =
        register_int_gauge_vec!(
            "greptime_mito_region_count",
            "mito region count in each worker",
            &[WORKER_LABEL],
        ).unwrap();
    /// Elapsed time to handle requests.
    pub static ref HANDLE_REQUEST_ELAPSED: HistogramVec = register_histogram_vec!(
            "greptime_mito_handle_request_elapsed",
            "mito handle request elapsed",
            &[TYPE_LABEL],
            // 0.01 ~ 10000
            exponential_buckets(0.01, 10.0, 7).unwrap(),
        )
        .unwrap();

    /// Queue timings are per request. Publication and apply timings are per edit.
    pub static ref EDIT_STAGE_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_mito_region_edit_stage_elapsed_seconds",
        "Direct Region edit elapsed seconds by stage",
        &[STAGE_LABEL],
        exponential_buckets(0.00001, 2.0, 25).unwrap(),
    ).unwrap();
    pub static ref NARTHEX_INGEST_PAIRS: Histogram = register_histogram!(
        "greptime_mito_narthex_ingest_pairs",
        "New samples and series pairs per successful manifest publication",
        exponential_buckets(1.0, 2.0, 8).unwrap(),
    ).unwrap();

    /// Close-time WAL releases that the log store failed to admit.
    pub static ref WAL_RELEASE_ADMISSION_FAILURE_TOTAL: IntCounter = register_int_counter!(
        "greptime_mito_wal_release_admission_failure_total",
        "Close-time WAL release admission failures"
    ).unwrap();

    // ------ Flush related metrics
    /// Counter of scheduled flush requests.
    /// Note that the flush scheduler may merge some flush requests.
    pub static ref FLUSH_REQUESTS_TOTAL: IntCounterVec = register_int_counter_vec!(
            "greptime_mito_flush_requests_total",
            "mito flush requests total",
            &[FLUSH_REASON]
        )
        .unwrap();
    /// Counter of scheduled failed flush jobs.
    pub static ref FLUSH_FAILURE_TOTAL: IntCounter =
        register_int_counter!("greptime_mito_flush_failure_total", "mito flush failure total").unwrap();
    /// Elapsed time of a flush job.
    pub static ref FLUSH_ELAPSED: HistogramVec = register_histogram_vec!(
            "greptime_mito_flush_elapsed",
            "mito flush elapsed",
            &[TYPE_LABEL],
            // 1 ~ 625
            exponential_buckets(1.0, 5.0, 6).unwrap(),
        )
        .unwrap();
    /// Histogram of flushed bytes.
    pub static ref FLUSH_BYTES_TOTAL: IntCounter =
        register_int_counter!("greptime_mito_flush_bytes_total", "mito flush bytes total").unwrap();
    /// Gauge for inflight flush tasks.
    pub static ref INFLIGHT_FLUSH_COUNT: IntGauge =
        register_int_gauge!(
            "greptime_mito_inflight_flush_count",
            "inflight flush count",
        ).unwrap();
    // ------ End of flush related metrics


    // ------ Write related metrics
    //
    /// Counter of rejected write requests.
    pub static ref WRITE_REJECT_TOTAL: IntCounter =
        register_int_counter!("greptime_mito_write_reject_total", "mito write reject total").unwrap();
    /// Elapsed time of each write stage. The `write_wal` stage runs from a batch's WAL
    /// submission until the worker applies the batch, after the batches submitted before it. A
    /// batch without WAL entries has no such stage.
    pub static ref WRITE_STAGE_ELAPSED: HistogramVec = register_histogram_vec!(
            "greptime_mito_write_stage_elapsed",
            "mito write stage elapsed",
            &[STAGE_LABEL],
            // 0.01 ~ 1000
            exponential_buckets(0.01, 10.0, 6).unwrap(),
        )
        .unwrap();
    /// Number of submitted write batches each worker has not applied yet.
    pub static ref WRITE_INFLIGHT_BATCHES: IntGaugeVec = register_int_gauge_vec!(
            "greptime_mito_write_inflight_batches",
            "mito submitted write batches waiting to be applied in each worker",
            &[WORKER_LABEL]
        ).unwrap();
    /// Number of write batches each round of memtable writes applies.
    pub static ref WRITE_APPLY_BATCHES: Histogram = register_histogram!(
            "greptime_mito_write_apply_batches",
            "mito write batches applied in one round of memtable writes",
            // 1 ~ 128
            exponential_buckets(1.0, 2.0, 8).unwrap(),
        )
        .unwrap();
    /// Elapsed time a worker waits for the appends of its writes in flight, by the reason it
    /// waits. It does not include applying them.
    pub static ref WRITE_DRAIN_ELAPSED: HistogramVec = register_histogram_vec!(
            "greptime_mito_write_drain_elapsed",
            "mito elapsed time waiting for the appends of writes in flight",
            &[DRAIN_REASON],
            // 0.001 ~ 100
            exponential_buckets(0.001, 10.0, 6).unwrap(),
        )
        .unwrap();
    /// Counter of rows to write.
    pub static ref WRITE_ROWS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_write_rows_total",
        "mito write rows total",
        &[TYPE_LABEL]
    )
    .unwrap();
}

// Compaction metrics.
lazy_static! {
    /// Timer of different stages in compaction.
    /// - pick
    /// - merge (in parallel)
    ///   - iter_source
    ///   - write_batch
    ///   - update_index
    ///   - upload_parquet
    ///   - upload puffin
    /// - write_manifest
    pub static ref COMPACTION_STAGE_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_mito_compaction_stage_elapsed",
        "mito compaction stage elapsed",
        &[STAGE_LABEL],
        // 1 ~ 100000
        exponential_buckets(1.0, 10.0, 6).unwrap(),
    )
    .unwrap();
    /// TWCS candidate planning wall time, including blocking-pool waits and
    /// empty/error attempts. `mode` is fair or stateless, never a region ID.
    pub static ref TWCS_PICK_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_mito_twcs_pick_elapsed_seconds",
        "twcs candidate planning wall time including blocking-pool waits",
        &["mode"],
        // 100us ~ 105s, so sub-second planning regressions are visible too.
        exponential_buckets(0.0001, 4.0, 11).unwrap(),
    ).unwrap();
    /// Windows whose candidate discovery actually started, including windows
    /// with no eligible candidates; excludes windows skipped by early exit.
    pub static ref TWCS_SCANNED_WINDOWS: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_twcs_scanned_windows_total",
        "twcs windows evaluated during candidate discovery",
        &["mode"],
    ).unwrap();
    /// Automatic seeds attempted within the output budget, including seeds
    /// absorbed by or rejected with a LastNonNull closure. Excludes work left
    /// behind by the budget; counts attempts, not admission or completion.
    /// Promoted means the seed reached the waiting threshold at selection time.
    pub static ref TWCS_SELECTED_CANDIDATES: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_twcs_selected_candidates_total",
        "automatic twcs seeds selected by class and normal or promoted priority",
        &["class", "priority"],
    ).unwrap();
    /// Elapsed time of each successfully published compaction unit, labeled by `type`.
    /// - local: one dependency unit, from task start through worker apply acknowledgement
    /// - remote: one remote job, from request start through publication
    pub static ref COMPACTION_ELAPSED_TOTAL: HistogramVec =
        register_histogram_vec!(
        "greptime_mito_compaction_total_elapsed",
        "mito compaction elapsed per published unit",
        &[TYPE_LABEL],
        // 1 ~ 100000
        exponential_buckets(1.0, 10.0, 6).unwrap(),
    ).unwrap();
    /// Counter of all requested compaction task.
    pub static ref COMPACTION_REQUEST_COUNT: IntCounter =
        register_int_counter!("greptime_mito_compaction_requests_total", "mito compaction requests total").unwrap();
    /// Counter of failed compaction task.
    pub static ref COMPACTION_FAILURE_COUNT: IntCounter =
        register_int_counter!("greptime_mito_compaction_failure_total", "mito compaction failure total").unwrap();

    /// Prepared compaction units waiting for global admission.
    pub static ref COMPACTION_READY_UNITS: IntGauge = register_int_gauge!(
        "greptime_mito_compaction_ready_units", "prepared units waiting for global admission"
    ).unwrap();
    /// Includes authorized work not yet polled, through task exit and lease release.
    pub static ref COMPACTION_ADMITTED_UNITS: IntGauge = register_int_gauge!(
        "greptime_mito_compaction_admitted_units", "compaction units holding global execution capacity"
    ).unwrap();
    pub static ref COMPACTION_ADMISSION_WAIT: Histogram = register_histogram!(
        "greptime_mito_compaction_admission_wait_seconds", "time prepared units wait for admission",
        exponential_buckets(0.001, 4.0, 10).unwrap()
    ).unwrap();
    /// Gauge for inflight compaction tasks: local units and remote jobs.
    pub static ref INFLIGHT_COMPACTION_COUNT: IntGauge =
        register_int_gauge!(
            "greptime_mito_inflight_compaction_count",
            "inflight compaction count",
        ).unwrap();

    /// Bytes reserved by compaction memory manager.
    pub static ref COMPACTION_MEMORY_IN_USE: IntGauge =
        register_int_gauge!(
            "greptime_mito_compaction_memory_in_use_bytes",
            "bytes currently reserved for compaction tasks",
        )
        .unwrap();
    /// Configured compaction memory limit.
    pub static ref COMPACTION_MEMORY_LIMIT: IntGauge =
        register_int_gauge!(
            "greptime_mito_compaction_memory_limit_bytes",
            "maximum bytes allowed for compaction tasks",
        )
        .unwrap();
    /// Wait time to obtain compaction memory.
    pub static ref COMPACTION_MEMORY_WAIT: Histogram = register_histogram!(
        "greptime_mito_compaction_memory_wait_seconds",
        "time waiting for compaction memory",
        // 0.01s ~ ~10s
        exponential_buckets(0.01, 2.0, 10).unwrap(),
    ).unwrap();
    /// Counter of rejected compaction memory allocations.
    pub static ref COMPACTION_MEMORY_REJECTED: IntCounterVec =
        register_int_counter_vec!(
            "greptime_mito_compaction_memory_rejected_total",
            "number of compaction tasks rejected due to memory limit",
            &[TYPE_LABEL]
        ).unwrap();
}

// Query metrics.
lazy_static! {
    /// Timer of different stages in query.
    pub static ref READ_STAGE_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_mito_read_stage_elapsed",
        "mito read stage elapsed",
        &[STAGE_LABEL],
        // 0.01 ~ 10000
        exponential_buckets(0.01, 10.0, 7).unwrap(),
    )
    .unwrap();
    pub static ref READ_STAGE_FETCH_PAGES: Histogram = READ_STAGE_ELAPSED.with_label_values(&["fetch_pages"]);
    /// Aggregated columnar reader work, published once per stream.
    pub static ref COLUMNAR_READ_COUNT: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_columnar_read_count", "Columnar read operations by kind", &[TYPE_LABEL]
    ).unwrap();
    /// Payload bytes requested and fetched, excluding metadata.
    pub static ref COLUMNAR_READ_BYTES: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_columnar_read_bytes", "Columnar payload bytes by kind", &[TYPE_LABEL]
    ).unwrap();
    /// Number of in-progress scan per partition.
    pub static ref IN_PROGRESS_SCAN: IntGaugeVec = register_int_gauge_vec!(
        "greptime_mito_in_progress_scan",
        "mito in progress scan per partition",
        &[TYPE_LABEL, PARTITION_LABEL]
    )
    .unwrap();
    /// Counter of rows read from different source.
    pub static ref READ_ROWS_TOTAL: IntCounterVec =
        register_int_counter_vec!("greptime_mito_read_rows_total", "mito read rows total", &[TYPE_LABEL]).unwrap();
    /// Counter of filtered rows during merge.
    pub static ref MERGE_FILTER_ROWS_TOTAL: IntCounterVec =
        register_int_counter_vec!("greptime_mito_merge_filter_rows_total", "mito merge filter rows total", &[TYPE_LABEL]).unwrap();
    /// Counter of row groups read.
    pub static ref READ_ROW_GROUPS_TOTAL: IntCounterVec =
        register_int_counter_vec!("greptime_mito_read_row_groups_total", "mito read row groups total", &[TYPE_LABEL]).unwrap();
    /// Counter of filtered rows by precise filter.
    pub static ref PRECISE_FILTER_ROWS_TOTAL: IntCounterVec =
        register_int_counter_vec!("greptime_mito_precise_filter_rows_total", "mito precise filter rows total", &[TYPE_LABEL]).unwrap();
    pub static ref READ_ROWS_IN_ROW_GROUP_TOTAL: IntCounterVec =
        register_int_counter_vec!("greptime_mito_read_rows_in_row_group_total", "mito read rows in row group total", &[TYPE_LABEL]).unwrap();
    /// Histogram for the number of SSTs to scan per query.
    pub static ref READ_SST_COUNT: Histogram = register_histogram!(
        "greptime_mito_read_sst_count",
        "Number of SSTs to scan in a scan task",
        vec![1.0, 4.0, 8.0, 16.0, 32.0, 64.0, 256.0, 1024.0],
    ).unwrap();
    /// Planned maximum concurrent sources per query scan limit evaluation or compaction reader.
    /// Includes memtables counted by the file limit, rejected scans, and memory-budgeted scans.
    pub static ref SCAN_MAX_CONCURRENT_FILES: HistogramVec = register_histogram_vec!(
        "greptime_mito_scan_max_concurrent_files",
        "Estimated maximum concurrent files (including memtable sources) per query scan limit evaluation or compaction reader",
        &[TYPE_LABEL],
        vec![0.0, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 384.0, 512.0, 1024.0, 2048.0, 4096.0, 8192.0],
    ).unwrap();
    /// Histogram for the number of rows returned per query.
    pub static ref READ_ROWS_RETURN: Histogram = register_histogram!(
        "greptime_mito_read_rows_return",
        "Number of rows returned in a scan task",
        exponential_buckets(100.0, 10.0, 8).unwrap(),
    ).unwrap();
    /// Histogram for the number of batches returned per query.
    pub static ref READ_BATCHES_RETURN: Histogram = register_histogram!(
        "greptime_mito_read_batches_return",
        "Number of rows returned in a scan task",
        exponential_buckets(100.0, 10.0, 7).unwrap(),
    ).unwrap();
    /// Gauge for scan memory usage in bytes.
    pub static ref SCAN_MEMORY_USAGE_BYTES: IntGauge = register_int_gauge!(
        "greptime_mito_scan_memory_usage_bytes",
        "current scan memory usage in bytes"
    ).unwrap();
    /// Counter of scan allocation attempts that could not acquire memory immediately.
    pub static ref SCAN_MEMORY_EXHAUSTED_TOTAL: IntCounter = register_int_counter!(
        "greptime_mito_scan_memory_exhausted_total",
        "total number of times scan memory was unavailable for immediate acquisition"
    ).unwrap();
    /// Counter of scan requests that ultimately failed due to memory pressure.
    pub static ref SCAN_REQUESTS_REJECTED_TOTAL: IntCounter = register_int_counter!(
        "greptime_mito_scan_requests_rejected_total",
        "total number of scan requests that ultimately failed due to memory limit"
    ).unwrap();
    /// Gauge for active file range builders in the pruner.
    pub static ref PRUNER_ACTIVE_BUILDERS: IntGauge = register_int_gauge!(
        "greptime_mito_pruner_active_builders",
        "number of active file range builders in the pruner"
    ).unwrap();
}

pub(crate) fn cache_loading_metrics(
    cache_type: &'static str,
) -> std::sync::Arc<common_cache::metrics::CacheMetrics> {
    use common_cache::metrics::{CacheMetrics, OperationMetrics};

    let operation = |stage| OperationMetrics {
        started: CACHE_NATIVE_LOAD_EVENTS.with_label_values(&[cache_type, stage, "started"]),
        succeeded: CACHE_NATIVE_LOAD_EVENTS.with_label_values(&[cache_type, stage, "success"]),
        failed: CACHE_NATIVE_LOAD_EVENTS.with_label_values(&[cache_type, stage, "error"]),
        cancelled: CACHE_NATIVE_LOAD_EVENTS.with_label_values(&[cache_type, stage, "cancelled"]),
        active: CACHE_NATIVE_LOAD_ACTIVE.with_label_values(&[cache_type, stage]),
        elapsed: CACHE_NATIVE_LOAD_ELAPSED.with_label_values(&[cache_type, stage]),
    };
    std::sync::Arc::new(CacheMetrics {
        requests: operation("request"),
        loads: operation("loader"),
    })
}

// Cache metrics.
lazy_static! {
    pub static ref RANGE_CACHE_STAGING_BYTES: IntGauge = register_int_gauge!(
        "greptime_mito_range_cache_staging_bytes",
        "Referenced batch bytes retained by active shared range buffers, including unread streaming batches"
    )
    .unwrap();
    pub static ref RANGE_CACHE_STREAMING_BYTES: IntGauge = register_int_gauge!(
        "greptime_mito_range_cache_streaming_bytes",
        "Referenced bytes retained for active readers after full-result cache admission stops"
    ).unwrap();
}

lazy_static! {
    /// Native cache request and actual loader lifecycle; request is not a waiter count.
    pub static ref CACHE_NATIVE_LOAD_EVENTS: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_cache_native_load_events_total",
        "Native cache request and executed loader outcomes; requests include hits and shared loads",
        &[TYPE_LABEL, STAGE_LABEL, "event"]
    ).unwrap();
    pub static ref CACHE_NATIVE_LOAD_ACTIVE: IntGaugeVec = register_int_gauge_vec!(
        "greptime_mito_cache_native_load_active",
        "Active native cache requests or executed loaders, not waiting requests",
        &[TYPE_LABEL, STAGE_LABEL]
    ).unwrap();
    pub static ref CACHE_NATIVE_LOAD_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_mito_cache_native_load_seconds",
        "Native cache request or executed loader wall time including suspension and cancellation, not CPU time",
        &[TYPE_LABEL, STAGE_LABEL], exponential_buckets(0.0001, 10.0, 6).unwrap()
    ).unwrap();

    /// Bytes scans read ahead of their readers, by whether a reader used them.
    pub static ref READ_AHEAD_BYTES: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_read_ahead_bytes_total",
        "Bytes read ahead of scan readers: read (fetched), and used (handed to the reader of their row group)",
        &["kind"]
    )
    .unwrap();
    /// Cache hit counter.
    pub static ref CACHE_HIT: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_cache_hit",
        "mito cache hit",
        &[TYPE_LABEL]
    )
    .unwrap();
    /// Cache miss counter.
    pub static ref CACHE_MISS: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_cache_miss",
        "mito cache miss",
        &[TYPE_LABEL]
    )
    .unwrap();
    /// Cache size in bytes.
    pub static ref CACHE_BYTES: common_cache::metrics::CacheSizeMetrics = {
        let metrics = common_cache::metrics::CacheSizeMetrics::new(
            prometheus::Opts::new("greptime_mito_cache_bytes", "mito cache bytes; backend cache weights are approximate"),
            &[TYPE_LABEL],
        ).unwrap();
        prometheus::register(Box::new(metrics.clone())).unwrap();
        metrics
    };
    /// Decoded SST metadata cache size by kind of entry.
    pub static ref SST_META_DECODED_BYTES: common_cache::metrics::CacheSizeMetrics = decoded_meta_metrics(
        "greptime_mito_sst_meta_decoded_bytes",
        "weight of decoded SST metadata cache entries by kind",
    );
    /// Decoded SST metadata cache entries by kind.
    pub static ref SST_META_DECODED_ENTRIES: common_cache::metrics::CacheSizeMetrics = decoded_meta_metrics(
        "greptime_mito_sst_meta_decoded_entries",
        "number of decoded SST metadata cache entries by kind",
    );
    /// Download bytes counter in the write cache.
    pub static ref WRITE_CACHE_DOWNLOAD_BYTES_TOTAL: IntCounter = register_int_counter!(
        "mito_write_cache_download_bytes_total",
        "mito write cache download bytes total",
    ).unwrap();
    /// Timer of the downloading task in the write cache.
    pub static ref WRITE_CACHE_DOWNLOAD_ELAPSED: HistogramVec = register_histogram_vec!(
        "mito_write_cache_download_elapsed",
        "mito write cache download elapsed",
        &[TYPE_LABEL],
        // 0.1 ~ 10000
        exponential_buckets(0.1, 10.0, 6).unwrap(),
    ).unwrap();
    /// Number of inflight download tasks.
    pub static ref WRITE_CACHE_INFLIGHT_DOWNLOAD: IntGauge = register_int_gauge!(
        "mito_write_cache_inflight_download_count",
        "mito write cache inflight download tasks",
    ).unwrap();
    /// Number of logical files waiting in the edit preload queue.
    pub static ref EDIT_PRELOAD_QUEUED_FILES: IntGauge = register_int_gauge!(
        "mito_edit_preload_queued_files",
        "mito edit preload queued files",
    ).unwrap();
    /// Number of edit preload files evicted from the queue to admit newer data.
    pub static ref EDIT_PRELOAD_EVICTED_FILES: IntCounter = register_int_counter!(
        "mito_edit_preload_evicted_files_total",
        "mito edit preload files evicted from the queue",
    ).unwrap();
    /// Number of edit preload files dropped because the queue is full or cancelled.
    pub static ref EDIT_PRELOAD_DROPPED_FILES: IntCounter = register_int_counter!(
        "mito_edit_preload_dropped_files_total",
        "mito edit preload files dropped before download",
    ).unwrap();
    /// Number of edit preload files skipped before downloading, by reason.
    pub static ref EDIT_PRELOAD_SKIPPED_FILES: IntCounterVec = register_int_counter_vec!(
        "mito_edit_preload_skipped_files_total",
        "mito edit preload files skipped before download",
        &["reason"],
    ).unwrap();
    /// Seconds edit preload reads spent waiting for bandwidth.
    pub static ref EDIT_PRELOAD_RATE_LIMIT_WAIT_SECONDS: Histogram = register_histogram!(
        "mito_edit_preload_rate_limit_wait_seconds",
        "mito edit preload seconds spent waiting for bandwidth",
        exponential_buckets(0.001, 10.0, 6).unwrap(),
    ).unwrap();
    /// Upload bytes counter.
    pub static ref UPLOAD_BYTES_TOTAL: IntCounter = register_int_counter!(
        "mito_upload_bytes_total",
        "mito upload bytes total",
    )
    .unwrap();
    /// Bounded event labels distinguish lookup misses from actual shared loads.
    pub static ref RANGE_CACHE_WORKER_EVENTS: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_range_cache_worker_events_total",
        "Range cache load coordination and SST retirement events",
        &["event"]
    )
    .unwrap();

    /// Cache eviction counter, labeled with cache type and eviction reason.
    pub static ref CACHE_EVICTION: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_cache_eviction",
        "mito cache eviction",
        &[TYPE_LABEL, CACHE_EVICTION_CAUSE]
    ).unwrap();

    /// Local file cache bytes by accounting state (`capacity`, `occupied`, `indexed`, `pinned_evicted`).
    pub static ref LOCAL_FILE_CACHE_BYTES: common_cache::metrics::CacheSizeMetrics = {
        let metrics = common_cache::metrics::CacheSizeMetrics::new(
            prometheus::Opts::new(
                "greptime_mito_local_file_cache_bytes",
                "Local file cache byte accounting by state",
            ),
            &["state"],
        )
        .unwrap();
        prometheus::register(Box::new(metrics.clone())).unwrap();
        metrics
    };
    /// Local file cache file and concurrency counts by state
    /// (`occupied`, `indexed`, `pinned_evicted`, `pending_unlink`, `active_readers`, `active_writers`).
    pub static ref LOCAL_FILE_CACHE_FILES: common_cache::metrics::CacheSizeMetrics = {
        let metrics = common_cache::metrics::CacheSizeMetrics::new(
            prometheus::Opts::new(
                "greptime_mito_local_file_cache_files",
                "Local file cache file and active reader/writer counts by state",
            ),
            &["state"],
        )
        .unwrap();
        prometheus::register(Box::new(metrics.clone())).unwrap();
        metrics
    };
    /// Duration of local file cache startup recovery.
    pub static ref LOCAL_FILE_CACHE_RECOVERY_DURATION_SECONDS: Histogram = register_histogram!(
        "greptime_mito_local_file_cache_recovery_duration_seconds",
        "Elapsed time spent recovering a local file cache on startup",
        vec![0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0],
    )
    .unwrap();
    /// Number of files recovered into the local file cache on startup, by file type.
    pub static ref LOCAL_FILE_CACHE_RECOVERED_FILES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_local_file_cache_recovered_files_total",
        "Number of cached files recovered on local file cache startup",
        &[FILE_TYPE_LABEL],
    )
    .unwrap();
    /// Bytes recovered into the local file cache on startup, by file type.
    pub static ref LOCAL_FILE_CACHE_RECOVERED_BYTES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_local_file_cache_recovered_bytes_total",
        "Bytes recovered on local file cache startup",
        &[FILE_TYPE_LABEL],
    )
    .unwrap();
    /// Abandoned staging files removed during local file cache startup.
    pub static ref LOCAL_FILE_CACHE_CLEANED_STAGED_FILES_TOTAL: IntCounter = register_int_counter!(
        "greptime_mito_local_file_cache_cleaned_staged_files_total",
        "Abandoned staging files removed on local file cache startup",
    )
    .unwrap();
    /// Local file cache lookup outcomes by file type (`hit`, `miss`, `invalidated`).
    pub static ref LOCAL_FILE_CACHE_LOOKUPS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_local_file_cache_lookups_total",
        "Local file cache open lookup outcomes",
        &[FILE_TYPE_LABEL, "result"],
    )
    .unwrap();
    /// Local file cache evictions by file type and cause (`capacity`, `expired`, `explicit`).
    pub static ref LOCAL_FILE_CACHE_EVICTIONS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_local_file_cache_evictions_total",
        "Files evicted from the local file cache index",
        &[FILE_TYPE_LABEL, CACHE_EVICTION_CAUSE],
    )
    .unwrap();
    /// Bytes evicted from the local file cache index by file type and cause.
    pub static ref LOCAL_FILE_CACHE_EVICTED_BYTES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_local_file_cache_evicted_bytes_total",
        "Bytes evicted from the local file cache index",
        &[FILE_TYPE_LABEL, CACHE_EVICTION_CAUSE],
    )
    .unwrap();
    /// Residence time of evicted local file cache objects since publication or recovery.
    pub static ref LOCAL_FILE_CACHE_EVICTED_OBJECT_AGE_SECONDS: HistogramVec = register_histogram_vec!(
        "greptime_mito_local_file_cache_evicted_object_age_seconds",
        "Residence time of evicted local file cache objects before eviction",
        &[FILE_TYPE_LABEL, CACHE_EVICTION_CAUSE],
        vec![
            1.0, 10.0, 30.0, 60.0, 300.0, 900.0, 3600.0, 10800.0, 21600.0, 43200.0, 86400.0,
            259200.0, 604800.0,
        ],
    )
    .unwrap();
    /// Lookup hit count of evicted local file cache objects before eviction.
    pub static ref LOCAL_FILE_CACHE_EVICTED_OBJECT_HITS: HistogramVec = register_histogram_vec!(
        "greptime_mito_local_file_cache_evicted_object_hits",
        "Number of opens served by a local file cache object before eviction",
        &[FILE_TYPE_LABEL, CACHE_EVICTION_CAUSE],
        vec![0.0, 1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0, 500.0, 1000.0, 10000.0],
    )
    .unwrap();
    /// Disk I/O latency of local file cache operations (`open`, `read`, `stage_open`, `stage_write`, `publish`, `discard`, `unlink`).
    pub static ref LOCAL_FILE_CACHE_IO_DURATION_SECONDS: HistogramVec = register_histogram_vec!(
        "greptime_mito_local_file_cache_io_duration_seconds",
        "Local file cache disk operation latency in seconds",
        &["op"],
        vec![
            0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25,
            0.5, 1.0, 2.5, 5.0, 10.0,
        ],
    )
    .unwrap();
    /// Bytes read from or written to local file cache storage (`read`, `write`).
    pub static ref LOCAL_FILE_CACHE_IO_BYTES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_local_file_cache_io_bytes_total",
        "Bytes transferred by local file cache disk operations",
        &["op"],
    )
    .unwrap();
    /// Local file cache disk I/O errors by operation.
    pub static ref LOCAL_FILE_CACHE_IO_ERRORS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_local_file_cache_io_errors_total",
        "Errors encountered during local file cache disk operations",
        &["op"],
    )
    .unwrap();
}

#[cfg(feature = "enterprise")]
lazy_static! {
    /// Remote cache read slices by object kind, slice kind, and result
    /// (`hit`, `miss`, `batch_size_mismatch`, `length_mismatch`).
    pub static ref REMOTE_CACHE_READ_SLICES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_remote_cache_read_slices_total",
        "Remote cache read slices by object kind, slice kind, and outcome",
        &["object_kind", "slice_kind", "result"],
    )
    .unwrap();
    /// Remote cache read bytes by object kind, slice kind, and result (`hit`, `miss`).
    pub static ref REMOTE_CACHE_READ_BYTES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_remote_cache_read_bytes_total",
        "Bytes served or missed by remote cache slice reads",
        &["object_kind", "slice_kind", "result"],
    )
    .unwrap();
    /// Remote cache batch read duration in seconds by object kind.
    pub static ref REMOTE_CACHE_READ_DURATION_SECONDS: HistogramVec = register_histogram_vec!(
        "greptime_mito_remote_cache_read_duration_seconds",
        "Remote cache slice batch read duration in seconds",
        &["object_kind"],
        vec![
            0.0001, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0,
        ],
    )
    .unwrap();
    /// Remote cache write bypass outcomes by object kind and outcome.
    pub static ref REMOTE_CACHE_WRITE_BYPASS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_remote_cache_write_bypass_total",
        "Remote cache write bypass streams by object kind and terminal engine-side outcome",
        &["object_kind", "outcome"],
    )
    .unwrap();
    /// Bytes queued or handed off with Finish by remote cache write bypass streams.
    pub static ref REMOTE_CACHE_WRITE_BYPASS_BYTES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_remote_cache_write_bypass_bytes_total",
        "Bytes queued or handed off with Finish by remote cache write bypass streams",
        &["object_kind", "outcome"],
    )
    .unwrap();
    /// Active remote cache write bypass forwarding tasks by object kind.
    pub static ref REMOTE_CACHE_WRITE_BYPASS_INFLIGHT: IntGaugeVec = register_int_gauge_vec!(
        "greptime_mito_remote_cache_write_bypass_inflight",
        "In-flight remote cache write bypass forwarding tasks",
        &["object_kind"],
    )
    .unwrap();
    /// Bytes currently charged to process-wide remote cache write bypass budgets (`streamed`, `resident`).
    pub static ref REMOTE_CACHE_WRITE_BYPASS_PENDING_BYTES: IntGaugeVec = register_int_gauge_vec!(
        "greptime_mito_remote_cache_write_bypass_pending_bytes",
        "Bytes currently retained by remote cache write bypass memory budgets",
        &["budget"],
    )
    .unwrap();
}

// Index metrics.
lazy_static! {
    /// Stale index publications rejected.
    pub static ref INDEX_PUBLICATION_STALE_TOTAL: IntCounterVec =
        register_int_counter_vec!(
            "greptime_mito_index_publication_stale_total",
            "stale index publications rejected",
            &[STAGE_LABEL],
        ).unwrap();
    /// Number of failures while cleaning local state for stale index artifacts.
    pub static ref INDEX_ARTIFACT_CLEANUP_FAILURE_TOTAL: IntCounter =
        register_int_counter!(
            "greptime_mito_index_artifact_cleanup_failure_total",
            "failures while cleaning local state for stale index artifacts",
        ).unwrap();
    /// Timer of index application.
    pub static ref INDEX_APPLY_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_index_apply_elapsed",
        "index apply elapsed",
        &[TYPE_LABEL],
        // 0.01 ~ 1000
        exponential_buckets(0.01, 10.0, 6).unwrap(),
    )
    .unwrap();
    /// Gauge of index apply memory usage.
    pub static ref INDEX_APPLY_MEMORY_USAGE: IntGauge = register_int_gauge!(
        "greptime_index_apply_memory_usage",
        "index apply memory usage",
    )
    .unwrap();
    /// Rows rejected by the ID-only sample writer's ordering check.
    pub static ref NARTHEX_OUT_OF_ORDER_SAMPLES_SKIPPED: IntCounter = register_int_counter!(
        "greptime_mito_narthex_out_of_order_samples_skipped_total",
        "Narthex samples skipped for timestamp or sequence order violations",
    ).unwrap();
    /// Column chunks written to sample blocks, without the timestamps that a block reuses. The Arrow IPC
    /// layout has no such chunks.
    pub static ref NARTHEX_SAMPLE_CHUNKS: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_narthex_sample_chunks_total",
        "Column chunks written to Narthex sample blocks",
        &["column", "encoding"],
    ).unwrap();
    /// Stored bytes of the chunks in `NARTHEX_SAMPLE_CHUNKS`.
    pub static ref NARTHEX_SAMPLE_CHUNK_BYTES: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_narthex_sample_chunk_bytes_total",
        "Stored bytes of column chunks written to Narthex sample blocks",
        &["column", "encoding"],
    ).unwrap();
    /// Blocks that refer to the timestamps of an earlier block.
    pub static ref NARTHEX_REUSED_TIMESTAMPS: IntCounter = register_int_counter!(
        "greptime_mito_narthex_reused_timestamps_total",
        "Narthex sample blocks that reuse the timestamps of an earlier block",
    ).unwrap();
    /// Stored bytes that the blocks in `NARTHEX_REUSED_TIMESTAMPS` did not write again.
    pub static ref NARTHEX_REUSED_TIMESTAMP_BYTES: IntCounter = register_int_counter!(
        "greptime_mito_narthex_reused_timestamp_bytes_total",
        "Stored bytes saved by reusing Narthex sample timestamps",
    ).unwrap();
    /// Series rows by the decision the series index cache returned for them.
    pub static ref NARTHEX_SERIES_CACHE_SERIES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_narthex_series_cache_series_total",
        "Narthex series index rows by cache decision",
        &["role", "result"],
    ).unwrap();
    /// Series index files by the action the cache chose for them.
    pub static ref NARTHEX_SERIES_CACHE_FILES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_narthex_series_cache_files_total",
        "Narthex series index files by cache action",
        &["role", "action"],
    ).unwrap();
    /// Series replaced in the cache before a bucket rolled over.
    pub static ref NARTHEX_SERIES_CACHE_EVICTIONS: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_narthex_series_cache_evictions_total",
        "Narthex series cache slot replacements",
        &["role", "kind"],
    ).unwrap();
    /// Deltas that stopped recording because the pending budget was exhausted.
    pub static ref NARTHEX_SERIES_CACHE_DROPPED_DELTAS: IntCounter = register_int_counter!(
        "greptime_mito_narthex_series_cache_dropped_deltas_total",
        "Narthex series cache deltas dropped for lack of pending budget",
    ).unwrap();
    /// Bytes held by series cache deltas that wait for their file to be published.
    pub static ref NARTHEX_SERIES_CACHE_PENDING_BYTES: IntGauge = register_int_gauge!(
        "greptime_mito_narthex_series_cache_pending_bytes",
        "Narthex series cache bytes waiting for a published file",
    ).unwrap();
    /// Occupied slots of the series index cache table, by whether a published row still backs them.
    ///
    /// A slot stays counted after its window is revoked and turns reusable only when a later row
    /// overwrites it, so `stale` is the part of the table that is not doing any work.
    pub static ref NARTHEX_SERIES_CACHE_SLOTS: IntGaugeVec = register_int_gauge_vec!(
        "greptime_mito_narthex_series_cache_slots",
        "Narthex series cache slots by state",
        &["role", "state"],
    ).unwrap();
    /// Slots the series index cache table was built with.
    pub static ref NARTHEX_SERIES_CACHE_CAPACITY_SLOTS: IntGaugeVec = register_int_gauge_vec!(
        "greptime_mito_narthex_series_cache_capacity_slots",
        "Narthex series cache slots in the table",
        &["role"],
    ).unwrap();
    /// Regions and windows the series index cache currently holds.
    pub static ref NARTHEX_SERIES_CACHE_OWNERS: IntGaugeVec = register_int_gauge_vec!(
        "greptime_mito_narthex_series_cache_owners",
        "Narthex series cache region owners",
        &["role"],
    ).unwrap();
    /// Windows of those owners, at most two per owner.
    pub static ref NARTHEX_SERIES_CACHE_SCOPES: IntGaugeVec = register_int_gauge_vec!(
        "greptime_mito_narthex_series_cache_scopes",
        "Narthex series cache windows",
        &["role"],
    ).unwrap();
    /// Flushes the series index cache stayed out of, by the gate that rejected them.
    ///
    /// Counted once per flush task, not once per file: it answers "how much of the write traffic
    /// never reaches the cache", which the per-file counters cannot.
    pub static ref NARTHEX_SERIES_CACHE_GATE_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_narthex_series_cache_gate_total",
        "Narthex flushes that bypass the series index cache by gate",
        &["role", "reason"],
    ).unwrap();
    /// Timer of index creation.
    pub static ref INDEX_CREATE_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_index_create_elapsed",
        "index create elapsed",
        &[STAGE_LABEL, TYPE_LABEL],
        // 0.1 ~ 10000
        exponential_buckets(0.1, 10.0, 6).unwrap(),
    )
    .unwrap();
    /// Wall time of successful Narthex series-index builds, merges, and stages.
    pub static ref SERIES_INDEX_BUILD_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_mito_series_index_build_elapsed_seconds",
        "Narthex series-index build and merge wall time in seconds",
        &["operation", STAGE_LABEL],
        exponential_buckets(0.001, 4.0, 11).unwrap(),
    )
    .unwrap();
    /// Number of background dispatches by per-region outstanding depth (including this attempt).
    pub static ref SERIES_INDEX_REMOTE_DISPATCHES: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_series_index_remote_dispatches_total",
        "Series-index remote attempts started by in-flight depth including this attempt",
        &["depth"],
    )
    .unwrap();
    /// Counter of failed Narthex series-index builds and merges.
    pub static ref SERIES_INDEX_FAILURES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_series_index_failures_total",
        "Failed Narthex series-index builds and merges",
        &["operation", STAGE_LABEL],
    )
    .unwrap();
    /// Counter of rows indexed.
    pub static ref INDEX_CREATE_ROWS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_index_create_rows_total",
        "index create rows total",
        &[TYPE_LABEL],
    )
    .unwrap();
    /// Counter of created index bytes.
    pub static ref INDEX_CREATE_BYTES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_index_create_bytes_total",
        "index create bytes total",
        &[TYPE_LABEL],
    )
    .unwrap();
    /// Optional index kinds discarded by a resource policy, not a build error.
    pub static ref INDEX_CREATE_DISCARDED_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_index_create_discarded_total",
        "index kinds omitted or discarded by resource policy",
        &[TYPE_LABEL, "reason"],
    ).unwrap();
    /// Gauge of index create memory usage. The `extension` type aggregates retained
    /// memory across optional creators, not individual algorithms: one creator may
    /// share state across several algorithms.
    pub static ref INDEX_CREATE_MEMORY_USAGE: IntGaugeVec = register_int_gauge_vec!(
        "greptime_index_create_memory_usage",
        "index create memory usage",
        &[TYPE_LABEL],
    ).unwrap();
    /// Counter of r/w bytes on index related IO operations.
    pub static ref INDEX_IO_BYTES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_index_io_bytes_total",
        "index io bytes total",
        &[TYPE_LABEL, FILE_TYPE_LABEL]
    )
    .unwrap();
    /// Counter of read bytes on puffin files.
    pub static ref INDEX_PUFFIN_READ_BYTES_TOTAL: IntCounter = INDEX_IO_BYTES_TOTAL
        .with_label_values(&["read", "puffin"]);
    /// Counter of write bytes on puffin files.
    pub static ref INDEX_PUFFIN_WRITE_BYTES_TOTAL: IntCounter = INDEX_IO_BYTES_TOTAL
        .with_label_values(&["write", "puffin"]);
    /// Counter of read bytes on intermediate files.
    pub static ref INDEX_INTERMEDIATE_READ_BYTES_TOTAL: IntCounter = INDEX_IO_BYTES_TOTAL
        .with_label_values(&["read", "intermediate"]);
    /// Counter of write bytes on intermediate files.
    pub static ref INDEX_INTERMEDIATE_WRITE_BYTES_TOTAL: IntCounter = INDEX_IO_BYTES_TOTAL
        .with_label_values(&["write", "intermediate"]);

    /// Counter of r/w operations on index related IO operations, e.g. read, write, seek and flush.
    pub static ref INDEX_IO_OP_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_index_io_op_total",
        "index io op total",
        &[TYPE_LABEL, FILE_TYPE_LABEL]
    )
    .unwrap();
    /// Counter of read operations on puffin files.
    pub static ref INDEX_PUFFIN_READ_OP_TOTAL: IntCounter = INDEX_IO_OP_TOTAL
        .with_label_values(&["read", "puffin"]);
    /// Counter of write operations on puffin files.
    pub static ref INDEX_PUFFIN_WRITE_OP_TOTAL: IntCounter = INDEX_IO_OP_TOTAL
        .with_label_values(&["write", "puffin"]);
    /// Counter of flush operations on puffin files.
    pub static ref INDEX_PUFFIN_FLUSH_OP_TOTAL: IntCounter = INDEX_IO_OP_TOTAL
        .with_label_values(&["flush", "puffin"]);
    /// Counter of read operations on intermediate files.
    pub static ref INDEX_INTERMEDIATE_READ_OP_TOTAL: IntCounter = INDEX_IO_OP_TOTAL
        .with_label_values(&["read", "intermediate"]);
    /// Counter of seek operations on intermediate files.
    pub static ref INDEX_INTERMEDIATE_SEEK_OP_TOTAL: IntCounter = INDEX_IO_OP_TOTAL
        .with_label_values(&["seek", "intermediate"]);
    /// Counter of write operations on intermediate files.
    pub static ref INDEX_INTERMEDIATE_WRITE_OP_TOTAL: IntCounter = INDEX_IO_OP_TOTAL
        .with_label_values(&["write", "intermediate"]);
    /// Counter of flush operations on intermediate files.
    pub static ref INDEX_INTERMEDIATE_FLUSH_OP_TOTAL: IntCounter = INDEX_IO_OP_TOTAL
        .with_label_values(&["flush", "intermediate"]);
}

lazy_static! {
    // Manifest related metrics:

    /// Elapsed time of manifest operation. Labeled with "op".
    pub static ref MANIFEST_OP_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_manifest_op_elapsed",
        "mito manifest operation elapsed",
        &["op"],
        // 0.01 ~ 1000
        exponential_buckets(0.01, 10.0, 6).unwrap(),
    ).unwrap();


    pub static ref REGION_WORKER_HANDLE_WRITE_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_region_worker_handle_write",
        "elapsed time for handling writes in region worker loop",
        &["stage"],
        exponential_buckets(0.001, 10.0, 5).unwrap()
    ).unwrap();

}

lazy_static! {
    pub(crate) static ref REMOTE_COMPACTION_L0_INPUT_FILES: IntCounter = register_int_counter!(
        "greptime_mito_remote_compaction_l0_input_files_total",
        "L0 files removed by successfully applied remote compaction edits, including expired files"
    ).unwrap();
    pub(crate) static ref REMOTE_COMPACTION_L0_INPUT_ROWS: IntCounter = register_int_counter!(
        "greptime_mito_remote_compaction_l0_input_rows_total",
        "Rows in L0 files removed by successfully applied remote compaction edits, including expired files"
    ).unwrap();
    pub(crate) static ref REMOTE_COMPACTION_L0_INPUT_BYTES: IntCounter = register_int_counter!(
        "greptime_mito_remote_compaction_l0_input_bytes_total",
        "Bytes in L0 files removed by successfully applied remote compaction edits, including expired files"
    ).unwrap();

    /// Counter for compaction input file size.
    pub static ref COMPACTION_INPUT_BYTES: Counter = register_counter!(
        "greptime_mito_compaction_input_bytes",
        "mito compaction input file size",
        ).unwrap();

    /// Counter for compaction output file size.
    pub static ref COMPACTION_OUTPUT_BYTES: Counter = register_counter!(
        "greptime_mito_compaction_output_bytes",
        "mito compaction output file size",
        ).unwrap();

    /// Active series count in TimeSeriesMemtable
    pub static ref MEMTABLE_ACTIVE_SERIES_COUNT: IntGauge = register_int_gauge!(
        "greptime_mito_memtable_active_series_count",
        "active time series count in TimeSeriesMemtable",
        ).unwrap();

    /// Active field builder count in TimeSeriesMemtable
    pub static ref MEMTABLE_ACTIVE_FIELD_BUILDER_COUNT: IntGauge = register_int_gauge!(
        "greptime_mito_memtable_field_builder_count",
        "active field builder count in TimeSeriesMemtable",
        ).unwrap();

    /// Number of stalling write requests in each worker.
    pub static ref WRITE_STALLING: IntGaugeVec = register_int_gauge_vec!(
            "greptime_mito_write_stalling_count",
            "mito stalled write request in each worker",
            &[WORKER_LABEL]
        ).unwrap();
    /// Number of ref files
    pub static ref GC_REF_FILE_CNT: IntGauge = register_int_gauge!(
            "greptime_gc_ref_file_count",
            "gc ref file count",
        ).unwrap();
    /// Total number of stalled write requests.
    pub static ref WRITE_STALL_TOTAL: IntCounter = register_int_counter!(
        "greptime_mito_write_stall_total",
        "Total number of stalled write requests"
    ).unwrap();
    /// Time waiting for requests to be handled by the region worker.
    pub static ref REQUEST_WAIT_TIME: HistogramVec = register_histogram_vec!(
            "greptime_mito_request_wait_time",
            "mito request wait time before being handled by region worker",
            &[WORKER_LABEL],
            // 0.001 ~ 10000
            exponential_buckets(0.001, 10.0, 8).unwrap(),
        )
        .unwrap();

    /// Counter for the number of files deleted by the GC worker.
    pub static ref GC_DELETE_FILE_CNT: IntCounter =
        register_int_counter!(
            "greptime_mito_gc_delete_file_count",
            "mito gc deleted file count",
        ).unwrap();

    /// Counter for the number of unparsable files skipped by GC.
    pub static ref GC_SKIPPED_UNPARSABLE_FILES: IntCounter =
        register_int_counter!(
            "greptime_mito_gc_skipped_unparsable_files",
            "mito gc skipped unparsable files count",
        ).unwrap();

    /// Counter for the number of orphaned index files found by GC.
    pub static ref GC_ORPHANED_INDEX_FILES: IntCounter =
        register_int_counter!(
            "greptime_mito_gc_orphaned_index_files",
            "mito gc orphaned index files count",
        ).unwrap();

    /// Histogram for GC operation duration by stage.
    pub static ref GC_DURATION_SECONDS: HistogramVec = register_histogram_vec!(
        "greptime_mito_gc_duration_seconds",
        "GC operation duration by stage",
        &[STAGE_LABEL],
        exponential_buckets(0.01, 10.0, 6).unwrap(),
    ).unwrap();

    /// Counter for GC runs by mode.
    pub static ref GC_RUNS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_gc_runs_total",
        "Total GC runs by mode",
        &["mode"],
    ).unwrap();

    /// Counter for GC errors by type.
    pub static ref GC_ERRORS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_gc_errors_total",
        "Total GC errors by type",
        &["error_type"],
    ).unwrap();

    /// Counter for total files deleted by GC, labeled by file type.
    pub static ref GC_FILES_DELETED_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_gc_files_deleted_total",
        "Total files deleted by GC",
        &[FILE_TYPE_LABEL],
    ).unwrap();

    /// Total number of files downloaded during cache fill on region open.
    pub static ref CACHE_FILL_DOWNLOADED_FILES: IntCounter = register_int_counter!(
        "mito_cache_fill_downloaded_files",
        "mito cache fill downloaded files count",
    ).unwrap();

    /// Number of files pending download during cache fill on region open.
    pub static ref CACHE_FILL_PENDING_FILES: IntGauge = register_int_gauge!(
        "mito_cache_fill_pending_files",
        "mito cache fill pending files count",
    ).unwrap();

    /// Counter of flush files.
    pub static ref FLUSH_FILE_TOTAL: IntCounter =
        register_int_counter!("greptime_mito_flush_file_total", "mito flushed file count").unwrap();

    /// Elapsed time of the SST writes of tail replays, by stage.
    pub static ref TAIL_REPLAY_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_mito_tail_replay_elapsed",
        "mito tail replay elapsed",
        &[TYPE_LABEL],
        // 1 ~ 3125
        exponential_buckets(1.0, 5.0, 6).unwrap(),
    )
    .unwrap();
    /// Bytes of SSTs from completed chunk writes of tail replays, including chunks of rounds
    /// that fail later.
    pub static ref TAIL_REPLAY_BYTES_TOTAL: IntCounter = register_int_counter!(
        "greptime_mito_tail_replay_bytes_total",
        "mito tail replay bytes total"
    )
    .unwrap();
    /// Count of SSTs written by tail replays, including SSTs of failed rounds that were deleted.
    pub static ref TAIL_REPLAY_FILE_TOTAL: IntCounter = register_int_counter!(
        "greptime_mito_tail_replay_file_total",
        "mito tail replay file count"
    )
    .unwrap();
    /// Count of failed tail replay rounds.
    pub static ref TAIL_REPLAY_FAILURE_TOTAL: IntCounter = register_int_counter!(
        "greptime_mito_tail_replay_failure_total",
        "mito tail replay failure total"
    )
    .unwrap();
}

#[cfg(feature = "hdfs-object-store")]
lazy_static! {
    /// Counter for the number of temporary files deleted by the sweeper.
    pub static ref SWEEP_FILES_DELETED_TOTAL: IntCounter = register_int_counter!(
        "greptime_mito_sweep_files_deleted_total",
        "Total temporary files deleted by the sweeper",
    ).unwrap();

    /// Counter for the number of failures while sweeping temporary files.
    pub static ref SWEEP_ERRORS_TOTAL: IntCounter = register_int_counter!(
        "greptime_mito_sweep_errors_total",
        "Total failures while sweeping temporary files",
    ).unwrap();

    /// Counter for the number of temporary file sweeps run.
    pub static ref SWEEP_RUNS_TOTAL: IntCounter = register_int_counter!(
        "greptime_mito_sweep_runs_total",
        "Total temporary file sweeps run",
    ).unwrap();
}

/// Stager notifier to collect metrics.
pub struct StagerMetrics {
    cache_hit: IntCounter,
    cache_miss: IntCounter,
    staging_cache_bytes: IntGauge,
    recycle_cache_bytes: IntGauge,
    cache_eviction: IntCounter,
    staging_miss_read: Histogram,
}

impl StagerMetrics {
    /// Creates a new stager notifier.
    pub fn new() -> Self {
        Self {
            cache_hit: CACHE_HIT.with_label_values(&[STAGING_TYPE]),
            cache_miss: CACHE_MISS.with_label_values(&[STAGING_TYPE]),
            staging_cache_bytes: CACHE_BYTES.with_label_values(&[STAGING_TYPE]),
            recycle_cache_bytes: CACHE_BYTES.with_label_values(&[RECYCLE_TYPE]),
            cache_eviction: CACHE_EVICTION.with_label_values(&[STAGING_TYPE, "size"]),
            staging_miss_read: READ_STAGE_ELAPSED.with_label_values(&["staging_miss_read"]),
        }
    }
}

impl Default for StagerMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl StagerNotifier for StagerMetrics {
    fn on_cache_hit(&self, _size: u64) {
        self.cache_hit.inc();
    }

    fn on_cache_miss(&self, _size: u64) {
        self.cache_miss.inc();
    }

    fn on_cache_insert(&self, size: u64) {
        self.staging_cache_bytes.add(size as i64);
    }

    fn on_load_dir(&self, duration: Duration) {
        self.staging_miss_read.observe(duration.as_secs_f64());
    }

    fn on_load_blob(&self, duration: Duration) {
        self.staging_miss_read.observe(duration.as_secs_f64());
    }

    fn on_cache_evict(&self, size: u64) {
        self.cache_eviction.inc();
        self.staging_cache_bytes.sub(size as i64);
    }

    fn on_recycle_insert(&self, size: u64) {
        self.recycle_cache_bytes.add(size as i64);
    }

    fn on_recycle_clear(&self, size: u64) {
        self.recycle_cache_bytes.sub(size as i64);
    }
}

pub(crate) fn columnar_timer(elapsed: &mut Duration) -> ColumnarStageTimer<'_> {
    ColumnarStageTimer {
        elapsed,
        started: Instant::now(),
    }
}

/// Records a stage's elapsed time even when an awaited operation fails or is cancelled.
/// The borrowed accumulator outlives this guard and flushes once with its owner.
pub(crate) struct ColumnarStageTimer<'a> {
    elapsed: &'a mut Duration,
    started: Instant,
}

impl Drop for ColumnarStageTimer<'_> {
    fn drop(&mut self) {
        *self.elapsed += self.started.elapsed();
    }
}

/// Adds a nonzero columnar event count to its Prometheus counter.
pub(crate) fn observe_count(label: &str, value: u64) {
    if value != 0 {
        COLUMNAR_READ_COUNT
            .with_label_values(&[label])
            .inc_by(value);
    }
}

/// Adds a nonzero columnar byte count to its Prometheus counter.
pub(crate) fn observe_bytes(label: &str, value: u64) {
    if value != 0 {
        COLUMNAR_READ_BYTES
            .with_label_values(&[label])
            .inc_by(value);
    }
}

/// Observes a nonzero stage duration in seconds in the Prometheus histogram.
pub(crate) fn observe_elapsed(label: &str, value: Duration) {
    if !value.is_zero() {
        READ_STAGE_ELAPSED
            .with_label_values(&[label])
            .observe(value.as_secs_f64());
    }
}

lazy_static! {
    pub static ref CACHE_PAGE_LOADED_BYTES: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_cache_page_loaded_bytes_total",
        "Bytes produced by successful page loaders, excluding waiters",
        &[TYPE_LABEL]
    )
    .unwrap();
    /// Configured capacity summed across live page caches in each category.
    pub static ref CACHE_CAPACITY_BYTES: common_cache::metrics::CacheSizeMetrics = {
        let metrics = common_cache::metrics::CacheSizeMetrics::new(
            prometheus::Opts::new("greptime_mito_cache_capacity_bytes", "Configured capacity of live page caches in bytes"),
            &[TYPE_LABEL],
        ).unwrap();
        prometheus::register(Box::new(metrics.clone())).unwrap();
        metrics
    };
}

/// Binds shared page/cache I/O metrics while retaining the business hit/miss labels.
pub(crate) fn cache_page_observer(
    cache_name_label: &'static str,
    cache_category_label: &'static str,
    lookup_counts: fn(usize, usize) -> (usize, usize),
) -> common_cache::paged::PageCacheObserver {
    use common_cache::paged::PageEvent;
    let hits = CACHE_HIT.with_label_values(&[cache_category_label]);
    let misses = CACHE_MISS.with_label_values(&[cache_category_label]);
    let loaded = CACHE_PAGE_LOADED_BYTES.with_label_values(&[cache_name_label]);
    common_cache::paged::PageCacheObserver {
        bytes: CACHE_BYTES.bind(&[cache_category_label]),
        capacity: CACHE_CAPACITY_BYTES.bind(&[cache_category_label]),
        loads: Some(cache_loading_metrics(cache_name_label)),
        events: std::sync::Arc::new(move |event| match event {
            PageEvent::Lookup {
                hits: count,
                misses: missing,
            } => {
                let (count, missing) = lookup_counts(count, missing);
                hits.inc_by(count as u64);
                misses.inc_by(missing as u64);
            }
            PageEvent::Loaded { bytes } => loaded.inc_by(bytes),
            PageEvent::Evicted { cause } => CACHE_EVICTION
                .with_label_values(&[cache_category_label, cause.as_str()])
                .inc(),
        }),
    }
}

lazy_static! {
    pub static ref CACHE_PAGE_BYTES: IntCounterVec = register_int_counter_vec!(
        "greptime_mito_cache_page_bytes_total",
        "Logical page fetch bytes by kind; not physical backend bytes",
        &[TYPE_LABEL, "kind"]
    )
    .unwrap();
}

/// Records logical byte amplification independently of physical batch reads.
pub(crate) fn cache_page_fetch_metrics(
    cache_type: &'static str,
    stats: &common_cache::paged::PageFetchStats,
) {
    for (kind, value) in [
        ("requested", stats.requested_bytes),
        ("aligned", stats.aligned_bytes),
        ("unique_requested", stats.unique_requested_bytes),
        ("cached", stats.cached_bytes),
    ] {
        CACHE_PAGE_BYTES
            .with_label_values(&[cache_type, kind])
            .inc_by(value);
    }
}

fn decoded_meta_metrics(name: &str, help: &str) -> common_cache::metrics::CacheSizeMetrics {
    let metrics =
        common_cache::metrics::CacheSizeMetrics::new(prometheus::Opts::new(name, help), &["kind"])
            .unwrap();
    prometheus::register(Box::new(metrics.clone())).unwrap();
    metrics
}

#[cfg(test)]
mod tests {
    use super::*;
    use common_cache::paged::{PageEvent, PageFetchStats};

    #[tokio::test]
    async fn stage_timer_retains_failed_and_cancelled_waits() {
        let mut elapsed = Duration::ZERO;
        let result = async {
            let mut timer = columnar_timer(&mut elapsed);
            // Backdate the clock to keep the lifetime test deterministic without sleeping.
            timer.started -= Duration::from_secs(1);
            std::future::ready(Err::<(), ()>(())).await?;
            Ok::<(), ()>(())
        }
        .await;
        assert!(result.is_err());
        let failed = elapsed;
        assert!(failed >= Duration::from_secs(1));

        let mut wait = Box::pin(async {
            let mut timer = columnar_timer(&mut elapsed);
            timer.started -= Duration::from_secs(1);
            std::future::pending::<()>().await;
        });
        assert!(futures::poll!(&mut wait).is_pending());
        drop(wait);
        // Dropping the suspended future must add to, rather than replace, earlier work.
        assert!(elapsed >= failed + Duration::from_secs(1));
    }

    #[test]
    fn page_cache_capacity_sums_live_instances_by_category() {
        use bytes::Bytes;
        use common_cache::paged::PagedCache;
        use prometheus::core::Collector;

        let category = "test_shared_page_category";
        let sample = || {
            CACHE_CAPACITY_BYTES
                .collect()
                .into_iter()
                .flat_map(|family| family.get_metric().to_vec())
                .find(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .any(|label| label.value() == category)
                })
                .unwrap()
                .get_gauge()
                .as_ref()
                .unwrap()
                .value()
        };
        let make_cache = |name, capacity| {
            PagedCache::<u64>::new(
                name,
                capacity,
                64,
                |_, bytes: &Bytes| bytes.len() as u32,
                cache_page_observer(name, category, |hits, misses| (hits, misses)),
            )
        };
        let first = make_cache("test_first_pages", 128);
        let second = make_cache("test_second_pages", 256);
        assert_eq!(sample(), 384.0);
        drop(first);
        assert_eq!(sample(), 256.0);
        drop(second);
        assert_eq!(sample(), 0.0);
    }

    #[test]
    fn test_page_observer_retains_business_lookup_units() {
        let page = cache_page_observer("test_page_unit", "test_page_unit", |hits, misses| {
            (hits, misses)
        });
        let request =
            cache_page_observer("test_request_unit", "test_request_unit", |hits, misses| {
                (usize::from(hits > 0), usize::from(misses > 0))
            });
        for observer in [&page, &request] {
            (observer.events)(PageEvent::Lookup { hits: 3, misses: 2 });
            (observer.events)(PageEvent::Loaded { bytes: 4096 });
        }
        assert_eq!(CACHE_HIT.with_label_values(&["test_page_unit"]).get(), 3);
        assert_eq!(CACHE_MISS.with_label_values(&["test_page_unit"]).get(), 2);
        assert_eq!(CACHE_HIT.with_label_values(&["test_request_unit"]).get(), 1);
        assert_eq!(
            CACHE_MISS.with_label_values(&["test_request_unit"]).get(),
            1
        );
        cache_page_fetch_metrics(
            "test_page_unit",
            &PageFetchStats {
                requested_bytes: 7,
                aligned_bytes: 12,
                unique_requested_bytes: 6,
                cached_bytes: 3,
                ..Default::default()
            },
        );
        for (kind, expected) in [
            ("requested", 7),
            ("aligned", 12),
            ("unique_requested", 6),
            ("cached", 3),
        ] {
            assert_eq!(
                CACHE_PAGE_BYTES
                    .with_label_values(&["test_page_unit", kind])
                    .get(),
                expected
            );
        }
    }
}
