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
    /// Global write buffer size in bytes.
    pub static ref WRITE_BUFFER_BYTES: IntGauge =
        register_int_gauge!("greptime_mito_write_buffer_bytes", "mito write buffer bytes").unwrap();
    /// Global memtable dictionary size in bytes.
    pub static ref MEMTABLE_DICT_BYTES: IntGauge =
        register_int_gauge!("greptime_mito_memtable_dict_bytes", "mito memtable dictionary size in bytes").unwrap();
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
    /// Counter of seek operations on puffin files.
    pub static ref INDEX_PUFFIN_SEEK_OP_TOTAL: IntCounter = INDEX_IO_OP_TOTAL
        .with_label_values(&["seek", "puffin"]);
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

/// A reader can explicitly record zero. Keep untouched measurements out of
/// verbose output and avoid publishing observations for stages that didn't run.
#[derive(Default)]
pub(crate) struct Measurement<T>(Option<T>);

impl<T> Measurement<T> {
    pub(crate) fn set(&mut self, value: T) {
        self.0 = Some(value);
    }
}

impl<T: Default + std::ops::AddAssign> std::ops::AddAssign<T> for Measurement<T> {
    fn add_assign(&mut self, value: T) {
        *self.0.get_or_insert_default() += value;
    }
}

#[cfg(test)]
impl<T: Copy> Measurement<T> {
    pub(crate) fn value(&self) -> Option<T> {
        self.0
    }
}

impl<T: Copy + Default + std::ops::AddAssign> Measurement<T> {
    fn merge(&mut self, other: &Self) {
        if let Some(value) = other.0 {
            *self += value;
        }
    }
}

impl Measurement<Duration> {
    pub(crate) fn timer(&mut self) -> ColumnarStageTimer<'_> {
        ColumnarStageTimer {
            elapsed: self.0.get_or_insert_default(),
            started: Instant::now(),
        }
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

/// Partition totals are plain data. Only a stream-local reporter publishes on drop.
#[derive(Default)]
pub(crate) struct NarthexMetrics {
    preparation: PreparationMetrics,
    series: SeriesReadMetrics,
    samples: SamplesReadMetrics,
}

impl std::fmt::Debug for NarthexMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(r#"{"counts":"#)?;
        let mut counts = f.debug_map();
        counts.entries(self.preparation.counts());
        counts.entries(self.series.counts());
        counts.entries(self.samples.counts());
        counts.finish()?;

        f.write_str(r#","bytes":"#)?;
        let mut bytes = f.debug_map();
        bytes.entries(self.preparation.bytes());
        bytes.entries(self.series.bytes());
        bytes.entries(self.samples.bytes());
        bytes.finish()?;

        f.write_str(r#","elapsed":"#)?;
        let mut elapsed = f.debug_map();
        for (label, value) in self
            .preparation
            .elapsed()
            .chain(self.series.elapsed())
            .chain(self.samples.elapsed())
        {
            elapsed.entry(&label, &format_args!("\"{value:?}\""));
        }
        elapsed.finish()?;
        f.write_str("}")
    }
}

pub(crate) trait ColumnarGroup: Default {
    fn merge_into(&self, totals: &mut NarthexMetrics);
    fn counts(&self) -> impl Iterator<Item = (&'static str, u64)>;
    fn bytes(&self) -> impl Iterator<Item = (&'static str, u64)>;
    fn elapsed(&self) -> impl Iterator<Item = (&'static str, Duration)>;
}

pub(crate) struct ColumnarReporter<T: ColumnarGroup> {
    pub(crate) data: T,
    partition: Option<crate::read::scan_util::PartitionMetrics>,
}

impl<T: ColumnarGroup> Drop for ColumnarReporter<T> {
    fn drop(&mut self) {
        if let Some(partition) = &self.partition {
            partition.report_columnar(|totals| self.data.merge_into(totals));
        }

        // Keep detailed reader diagnostics in verbose explain. Prometheus tracks
        // throughput, cache effectiveness, fallback work and major stage timings.
        for (label, value) in self.data.counts() {
            if matches!(
                label,
                "prepare_executions"
                    | "prepare_unique_series"
                    | "prepare_fallback_readers"
                    | "prepare_fallback_duplicate_keys"
                    | "series_rows_examined"
                    | "series_rows_output"
                    | "decoded_rows"
                    | "output_rows"
                    | "payload_reads"
                    | "payload_cache_hits"
                    | "payload_cache_misses"
            ) {
                COLUMNAR_READ_COUNT
                    .with_label_values(&[label])
                    .inc_by(value);
            }
        }
        for (label, value) in self.data.bytes() {
            COLUMNAR_READ_BYTES
                .with_label_values(&[label])
                .inc_by(value);
        }
        for (label, value) in self.data.elapsed() {
            if matches!(
                label,
                "columnar_prepare_wall"
                    | "columnar_prepare_acquire_wall"
                    | "columnar_prepare_discovery_wall"
                    | "columnar_series_fetch_wall"
                    | "columnar_series_decode"
                    | "columnar_metadata_wall"
                    | "columnar_payload_fetch_wall"
                    | "columnar_decode"
                    | "columnar_sample_adapt"
            ) {
                READ_STAGE_ELAPSED
                    .with_label_values(&[label])
                    .observe(value.as_secs_f64());
            }
        }
    }
}

// Byte labels are explicit because ipc_group_read is also a count.
macro_rules! columnar_metrics {
    ($name:ident, $group:ident {
        counts: [$($count:ident),* $(,)?],
        bytes: [$($bytes:ident => $label:literal),* $(,)?],
        elapsed: [$($time:ident),* $(,)?],
    }) => {
        #[derive(Default)]
        pub(crate) struct $name {
            $(pub(crate) $count: Measurement<u64>,)*
            $(pub(crate) $bytes: Measurement<u64>,)*
            $(pub(crate) $time: Measurement<Duration>,)*
        }

        impl $name {
            pub(crate) fn for_scan(metrics: Option<&crate::read::scan_util::PartitionMetrics>) -> ColumnarReporter<Self> {
                ColumnarReporter {
                    data: Self::default(),
                    partition: metrics.filter(|m| m.explain_verbose()).cloned(),
                }
            }
        }

        impl ColumnarGroup for $name {
            fn merge_into(&self, totals: &mut NarthexMetrics) {
                let group = &mut totals.$group;
                $(group.$count.merge(&self.$count);)*
                $(group.$bytes.merge(&self.$bytes);)*
                $(group.$time.merge(&self.$time);)*
            }

            fn counts(&self) -> impl Iterator<Item = (&'static str, u64)> {
                [$(self.$count.0.map(|v| (stringify!($count), v)),)*].into_iter().flatten()
            }

            fn bytes(&self) -> impl Iterator<Item = (&'static str, u64)> {
                [$(self.$bytes.0.map(|v| ($label, v)),)*].into_iter().flatten()
            }

            fn elapsed(&self) -> impl Iterator<Item = (&'static str, Duration)> {
                [$(self.$time.0.map(|v| (stringify!($time), v)),)*].into_iter().flatten()
            }
        }
    };
}

// Stream-local counters avoid contended metric updates for every tiny sample block.
// Stage durations sum elapsed work within a stream, not CPU time or query wall latency.
// Stages ending in `_wall` include awaits; concurrent streams can overlap.
// Preparation components partition the work inside `columnar_prepare_wall`; reader
// stages (`columnar_series_*`) are nested within preparation's discovery stage.
// `columnar_prepare_acquire_wall` is per caller and includes waiting for shared
// preparation, so overlapping caller times must not be summed as execution time.
// Series decode includes decompression and integrity validation; materialization
// includes dictionary expansion into projected Arrow arrays. Counters are aggregated
// per stream/preparation, never labeled by query, file, column name, or series ID.
columnar_metrics! {
    PreparationMetrics, preparation {
        counts: [
            prepare_batch_series,
            prepare_discovered_rows,
            prepare_discovery_batches,
            prepare_duplicate_rows,
            prepare_executions,
            prepare_fallback_duplicate_keys,
            prepare_fallback_readers,
            prepare_index_readers,
            prepare_retained_rows,
            prepare_sample_readers,
            prepare_selected_rows,
            prepare_series_indexes,
            prepare_tag_values,
            prepare_unique_series,
            prepare_unsorted_runs,
        ],
        bytes: [
            prepare_encoded_keys_bytes => "prepare_encoded_keys",
        ],
        elapsed: [
            columnar_prepare_acquire_wall,
            columnar_prepare_candidates,
            columnar_prepare_compile,
            columnar_prepare_coverage,
            columnar_prepare_discovery_wall,
            columnar_prepare_merge,
            columnar_prepare_residual,
            columnar_prepare_schema,
            columnar_prepare_sort,
            columnar_prepare_wall,
        ],
    }
}

columnar_metrics! {
    SeriesReadMetrics, series {
        counts: [
            series_block_projection,
            series_blocks_considered,
            series_blocks_read,
            series_column_reads,
            series_columns_served,
            series_filter_columns,
            series_parts,
            series_payload_reads,
            series_projection_columns,
            series_rows_examined,
            series_rows_output,
            series_time_pruned,
        ],
        bytes: [
            series_payload_fetched_bytes => "series_payload_fetched",
        ],
        elapsed: [
            columnar_series_decode,
            columnar_series_fetch_wall,
            columnar_series_filter,
            columnar_series_materialize,
            columnar_series_metadata_wall,
        ],
    }
}

columnar_metrics! {
    SamplesReadMetrics, samples {
        counts: [
            batches,
            blocks,
            column_ranges,
            decoded_rows,
            float_put_blocks,
            ipc_flat_batches,
            ipc_group_read,
            output_rows,
            payload_cache_hits,
            payload_cache_misses,
            payload_reads,
        ],
        bytes: [
            fetched_bytes => "fetched",
            ipc_group_read_bytes => "ipc_group_read",
            requested_bytes => "requested",
        ],
        elapsed: [
            columnar_decode,
            columnar_ipc_key_and_batch,
            columnar_key_page_decode,
            columnar_metadata_wall,
            columnar_payload_fetch_wall,
            columnar_sample_adapt,
            ipc_directory_prune,
            ipc_directory_unpack,
            ipc_group_range_wall,
            samples_part_footer_read,
            samples_part_index_decode,
            samples_part_reader,
        ],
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

#[cfg(test)]
mod tests {
    use super::*;
    use common_cache::paged::{PageEvent, PageFetchStats};

    #[tokio::test]
    async fn stage_timer_retains_failed_and_cancelled_waits() {
        let mut metrics = SeriesReadMetrics::default();
        let result = async {
            let mut timer = metrics.columnar_series_fetch_wall.timer();
            // Backdate the clock to keep the lifetime test deterministic without sleeping.
            timer.started -= Duration::from_secs(1);
            std::future::ready(Err::<(), ()>(())).await?;
            Ok::<(), ()>(())
        }
        .await;
        assert!(result.is_err());
        let failed = metrics.columnar_series_fetch_wall.value().unwrap();
        assert!(failed >= Duration::from_secs(1));

        let mut wait = Box::pin(async {
            let mut timer = metrics.columnar_series_fetch_wall.timer();
            timer.started -= Duration::from_secs(1);
            std::future::pending::<()>().await;
        });
        assert!(futures::poll!(&mut wait).is_pending());
        drop(wait);
        // Dropping the suspended future must add to, rather than replace, earlier work.
        assert!(
            metrics.columnar_series_fetch_wall.value().unwrap() >= failed + Duration::from_secs(1)
        );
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
