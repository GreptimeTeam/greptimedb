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

use std::fmt;
use std::time::{Duration, Instant};

use chrono::SecondsFormat;
use common_base::readable_size::ReadableSize;
use common_telemetry::{error, info, warn};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use tokio::time::MissedTickBehavior;

use crate::common::ObjectStoreConfig;
use crate::data::export_v2::data::{CopyOptions, build_copy_target, execute_copy_database};
use crate::data::export_v2::error::{Error, Result};
use crate::data::export_v2::manifest::{ChunkStatus, DataFormat, Manifest, TimeRange};
use crate::data::path::data_dir_for_schema_chunk;
use crate::data::progress::{ProgressPhase, ProgressReporter};
use crate::data::snapshot_storage::{SnapshotStorage, StorageScheme};
use crate::database::DatabaseClient;

/// Owned, manifest-independent context shared by all chunk export futures.
///
/// `catalog`/`schemas`/`format` are cloned from the manifest up front so the
/// export futures never borrow the manifest, leaving the coordinator free to
/// mutate and persist it while chunks are in flight.
pub(crate) struct ExportContext<'a> {
    pub(crate) storage: &'a dyn SnapshotStorage,
    pub(crate) database_client: &'a DatabaseClient,
    pub(crate) snapshot_uri: &'a str,
    pub(crate) storage_config: &'a ObjectStoreConfig,
    pub(crate) catalog: String,
    pub(crate) schemas: Vec<String>,
    pub(crate) format: DataFormat,
    pub(crate) parallelism: usize,
    pub(crate) packed: bool,
    pub(crate) resume: bool,
}

impl<'a> ExportContext<'a> {
    /// Collects what the exports of a snapshot's chunks have in common.
    pub(crate) fn new(
        storage: &'a dyn SnapshotStorage,
        database_client: &'a DatabaseClient,
        manifest: &Manifest,
        options: &ExportDataOptions<'a>,
    ) -> Self {
        Self {
            storage,
            database_client,
            snapshot_uri: options.snapshot_uri,
            storage_config: options.storage_config,
            catalog: manifest.catalog.clone(),
            schemas: manifest.schemas.clone(),
            format: manifest.format,
            packed: manifest.is_packed(),
            parallelism: options.parallelism,
            resume: options.resume,
        }
    }
}

pub struct ExportDataOptions<'a> {
    pub snapshot_uri: &'a str,
    pub storage_config: &'a ObjectStoreConfig,
    pub parallelism: usize,
    pub chunk_parallelism: usize,
    pub resume: bool,
}

pub async fn export_data(
    storage: &dyn SnapshotStorage,
    database_client: &DatabaseClient,
    manifest: &mut Manifest,
    options: ExportDataOptions<'_>,
    progress: &dyn ProgressReporter,
) -> Result<()> {
    if manifest.chunks.is_empty() {
        return Ok(());
    }

    let context = ExportContext::new(storage, database_client, manifest, &options);

    let already_done = manifest.completed_count() + manifest.skipped_count();
    let chunks_left = manifest.chunks.len() - already_done;
    if let Some(warning) = chunk_parallelism_warning(
        options.chunk_parallelism,
        chunks_left,
        manifest.chunks.len(),
    ) {
        warn!("{warning}");
    }
    // A chunk runs its schemas' COPYs one after another, so each chunk in
    // flight holds at most one COPY.
    let max_copies_in_flight = options.chunk_parallelism.max(1).min(chunks_left);

    // One progress unit per chunk. Already completed/skipped chunks from a
    // previous run count up front so the reported total matches the chunk plan
    // regardless of resume position; each chunk finalized in this run (completed,
    // skipped, or failed) then increments exactly once.
    let progress_phase = ProgressPhase::start(
        progress,
        "Export data chunks",
        Some(manifest.chunks.len() as u64),
    );
    if already_done > 0 {
        progress.inc(already_done as u64);
    }

    let started = Instant::now();
    let mut stats = Vec::new();
    let result = if options.chunk_parallelism <= 1 {
        export_data_serial(&context, storage, manifest, progress, &mut stats).await
    } else {
        export_data_concurrent(
            storage,
            manifest,
            options.chunk_parallelism,
            progress,
            &mut stats,
            |id, range| export_chunk(&context, id, range),
        )
        .await
    };

    progress_phase.finish();
    info!(
        "{}",
        summarize_data_phase(&stats, started.elapsed(), max_copies_in_flight)
    );
    result
}

/// Explains why `--chunk-parallelism` cannot run as many chunks at once as it
/// asks for, if it cannot.
fn chunk_parallelism_warning(
    chunk_parallelism: usize,
    chunks_left: usize,
    total_chunks: usize,
) -> Option<String> {
    if chunk_parallelism <= 1 || chunks_left == 0 || chunks_left >= chunk_parallelism {
        return None;
    }
    Some(if total_chunks == 1 {
        format!(
            "--chunk-parallelism {chunk_parallelism} has no effect because the export is one chunk; \
             split it with a --chunk-time-window shorter than the --start-time to --end-time range"
        )
    } else if chunks_left == 1 {
        format!(
            "--chunk-parallelism {chunk_parallelism} has no effect because only 1 chunk is left to export"
        )
    } else {
        format!(
            "--chunk-parallelism {chunk_parallelism} exceeds the {chunks_left} chunks left to export, \
             so at most {chunks_left} run at once"
        )
    })
}

/// Interval between logs that show one schema's COPY DATABASE is still running.
const COPY_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);

/// Number of slowest chunks the data phase summary names.
const SLOWEST_CHUNK_COUNT: usize = 5;

/// What the COPY requests of one schema reported.
pub(crate) struct SchemaCopy {
    pub(crate) schema: String,
    pub(crate) rows: u64,
    /// Execution time the server reported.
    pub(crate) server: Duration,
    /// Time the client waited for the response.
    pub(crate) wall: Duration,
    /// Hostname of the server that ran the COPY, if it reported one.
    pub(crate) host: Option<String>,
}

/// What one chunk export observed.
pub(crate) struct ChunkStats {
    pub(crate) id: u32,
    pub(crate) time_range: TimeRange,
    pub(crate) copies: Vec<SchemaCopy>,
    /// File listing plus packed index verification.
    pub(crate) finalize: Duration,
    /// Sum of the file lengths the chunk listing reported.
    pub(crate) bytes: u64,
    /// Time from the start of the chunk export to its end.
    pub(crate) wall: Duration,
}

impl fmt::Display for ChunkStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "chunk {} {} in {:.2?}:",
            self.id,
            format_time_range(&self.time_range),
            self.wall
        )?;
        for copy in &self.copies {
            write!(
                f,
                " {} (wall {:.2?}, server {:.2?}, rows {}",
                copy.schema, copy.wall, copy.server, copy.rows
            )?;
            if let Some(host) = &copy.host {
                write!(f, ", host {host}")?;
            }
            write!(f, "),")?;
        }
        write!(
            f,
            " finalize {:.2?}, {} ({}/s)",
            self.finalize,
            ReadableSize(self.bytes),
            ReadableSize(per_sec(self.bytes, self.wall) as u64)
        )
    }
}

/// Totals over the chunks one `export_data` call finished.
#[derive(Debug)]
pub(crate) struct DataPhaseSummary {
    chunks: usize,
    rows: u64,
    /// Wall time of the whole data phase.
    elapsed: Duration,
    rows_per_sec: f64,
    bytes: u64,
    bytes_per_sec: f64,
    /// Server time summed over all COPYs, which may overlap.
    server: Duration,
    /// COPY wall time summed over all COPYs, which may overlap.
    copy_wall: Duration,
    /// `copy_wall / elapsed`.
    avg_copies_in_flight: f64,
    max_copies_in_flight: usize,
    /// `(chunk id, time range, wall time)`, slowest first.
    slowest: Vec<(u32, TimeRange, Duration)>,
}

impl fmt::Display for DataPhaseSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Data phase: {} chunks this run, {} rows, {}; phase_wall {:.2?} ({:.0} rows/s, {}/s), \
             copy_wall_sum {:.2?}, server_time_sum {:.2?}, avg_copies_in_flight {:.2}, \
             max_copies_in_flight {}",
            self.chunks,
            self.rows,
            ReadableSize(self.bytes),
            self.elapsed,
            self.rows_per_sec,
            ReadableSize(self.bytes_per_sec as u64),
            self.copy_wall,
            self.server,
            self.avg_copies_in_flight,
            self.max_copies_in_flight
        )?;
        if !self.slowest.is_empty() {
            let slowest = self
                .slowest
                .iter()
                .map(|(id, range, wall)| format!("#{id} {} {wall:.2?}", format_time_range(range)))
                .collect::<Vec<_>>();
            write!(f, "; slowest: {}", slowest.join(", "))?;
        }
        Ok(())
    }
}

pub(crate) fn summarize_data_phase(
    stats: &[ChunkStats],
    elapsed: Duration,
    max_copies_in_flight: usize,
) -> DataPhaseSummary {
    let copies = || stats.iter().flat_map(|chunk| &chunk.copies);
    let rows = copies().map(|copy| copy.rows).sum();
    let bytes = stats.iter().map(|chunk| chunk.bytes).sum();
    let copy_wall: Duration = copies().map(|copy| copy.wall).sum();
    let mut slowest = stats
        .iter()
        .map(|chunk| (chunk.id, chunk.time_range.clone(), chunk.wall))
        .collect::<Vec<_>>();
    slowest.sort_by_key(|(_, _, wall)| std::cmp::Reverse(*wall));
    slowest.truncate(SLOWEST_CHUNK_COUNT);
    DataPhaseSummary {
        chunks: stats.len(),
        rows,
        elapsed,
        rows_per_sec: per_sec(rows, elapsed),
        bytes,
        bytes_per_sec: per_sec(bytes, elapsed),
        server: copies().map(|copy| copy.server).sum(),
        copy_wall,
        avg_copies_in_flight: if elapsed.is_zero() {
            0.0
        } else {
            copy_wall.div_duration_f64(elapsed)
        },
        max_copies_in_flight,
        slowest,
    }
}

/// Returns `amount / elapsed` per second, or 0 for a zero `elapsed`.
fn per_sec(amount: u64, elapsed: Duration) -> f64 {
    let secs = elapsed.as_secs_f64();
    if secs > 0.0 {
        amount as f64 / secs
    } else {
        0.0
    }
}

fn format_time_range(range: &TimeRange) -> String {
    let bound = |bound: Option<chrono::DateTime<chrono::Utc>>| {
        bound.map_or_else(
            || "unbounded".to_string(),
            |time| time.to_rfc3339_opts(SecondsFormat::Secs, true),
        )
    };
    format!("[{}, {})", bound(range.start), bound(range.end))
}

/// Exports chunks one at a time, preserving the original serial behavior.
async fn export_data_serial(
    context: &ExportContext<'_>,
    storage: &dyn SnapshotStorage,
    manifest: &mut Manifest,
    progress: &dyn ProgressReporter,
    stats: &mut Vec<ChunkStats>,
) -> Result<()> {
    for idx in 0..manifest.chunks.len() {
        if matches!(
            manifest.chunks[idx].status,
            ChunkStatus::Completed | ChunkStatus::Skipped
        ) {
            continue;
        }

        let (chunk_id, time_range) = mark_chunk_in_progress(manifest, idx);
        manifest.touch();
        storage.write_manifest(manifest).await?;

        let export_result = export_chunk(context, chunk_id, time_range).await;

        let result = match export_result {
            Ok((files, chunk_stats)) => {
                mark_chunk_completed(manifest, idx, files);
                stats.push(chunk_stats);
                Ok(())
            }
            Err(err) => {
                mark_chunk_failed(manifest, idx, err.to_string());
                Err(err)
            }
        };

        manifest.touch();
        let persistence = storage.write_manifest(manifest).await;
        if persistence.is_ok() {
            progress.inc(1);
        }
        if let Err(err) = result {
            if let Err(secondary) = persistence {
                error!(secondary; "Failed to persist failed export chunk");
            }
            return Err(err);
        }
        persistence?;
    }

    Ok(())
}

/// Exports up to `chunk_parallelism` chunks concurrently on the client.
///
/// The coordinator owns all manifest mutation/persistence: it marks chunks
/// `InProgress` and persists the manifest before polling their futures, then
/// applies each chunk result and persists again on completion. The export
/// futures only run COPY DATABASE and collect files; they never touch the
/// manifest, so manifest writes stay serialized in this task.
///
/// On the first chunk failure we stop scheduling new chunks but let already
/// in-flight chunks finish and persist their final status, then return the
/// first error.
async fn export_data_concurrent<F, Fut>(
    storage: &dyn SnapshotStorage,
    manifest: &mut Manifest,
    chunk_parallelism: usize,
    progress: &dyn ProgressReporter,
    stats: &mut Vec<ChunkStats>,
    export: F,
) -> Result<()>
where
    F: Fn(u32, TimeRange) -> Fut,
    Fut: std::future::Future<Output = Result<(Vec<String>, ChunkStats)>>,
{
    let mut pending = FuturesUnordered::new();
    let mut next_idx = 0;
    let mut first_error: Option<Error> = None;

    loop {
        let mut admitted = Vec::new();
        // Schedule eligible chunks in order up to the parallelism limit. Once a
        // failure is seen, stop scheduling but keep draining in-flight chunks.
        while first_error.is_none() && pending.len() + admitted.len() < chunk_parallelism {
            let Some(idx) = next_eligible_chunk(manifest, &mut next_idx) else {
                break;
            };

            let (chunk_id, time_range) = mark_chunk_in_progress(manifest, idx);
            admitted.push((idx, chunk_id, time_range));
        }
        if !admitted.is_empty() {
            manifest.touch();
            match storage.write_manifest(manifest).await {
                Ok(()) => {
                    for (idx, chunk_id, time_range) in admitted {
                        let export = &export;
                        pending.push(async move { (idx, export(chunk_id, time_range).await) });
                    }
                }
                Err(err) => first_error = Some(err),
            }
        }

        let Some((idx, export_result)) = pending.next().await else {
            break;
        };

        match export_result {
            Ok((files, chunk_stats)) => {
                mark_chunk_completed(manifest, idx, files);
                stats.push(chunk_stats);
            }
            Err(err) => {
                mark_chunk_failed(manifest, idx, err.to_string());
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
        }
        manifest.touch();
        match storage.write_manifest(manifest).await {
            Ok(()) => progress.inc(1),
            Err(err) if first_error.is_none() => first_error = Some(err),
            Err(err) => error!(err; "Failed to persist export chunk while draining"),
        }
    }

    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// Returns the index of the next chunk eligible for export, scanning forward
/// from `next_idx` and skipping already Completed/Skipped chunks. Advances
/// `next_idx` past the returned chunk so each chunk is scheduled at most once.
fn next_eligible_chunk(manifest: &Manifest, next_idx: &mut usize) -> Option<usize> {
    while *next_idx < manifest.chunks.len() {
        let idx = *next_idx;
        *next_idx += 1;
        if !matches!(
            manifest.chunks[idx].status,
            ChunkStatus::Completed | ChunkStatus::Skipped
        ) {
            return Some(idx);
        }
    }
    None
}

fn mark_chunk_in_progress(manifest: &mut Manifest, idx: usize) -> (u32, TimeRange) {
    let chunk = &mut manifest.chunks[idx];
    chunk.mark_in_progress();
    (chunk.id, chunk.time_range.clone())
}

fn mark_chunk_completed(manifest: &mut Manifest, idx: usize, files: Vec<String>) {
    let chunk = &mut manifest.chunks[idx];
    if files.is_empty() {
        chunk.mark_skipped();
    } else {
        chunk.mark_completed(files, None);
    }
}

fn mark_chunk_failed(manifest: &mut Manifest, idx: usize, error: String) {
    let chunk = &mut manifest.chunks[idx];
    chunk.mark_failed(error);
}

async fn export_chunk(
    context: &ExportContext<'_>,
    chunk_id: u32,
    time_range: TimeRange,
) -> Result<(Vec<String>, ChunkStats)> {
    let started = Instant::now();
    if context.packed {
        context
            .storage
            .prepare_export_chunk(&context.schemas, chunk_id, context.resume, context.packed)
            .await?;
    }
    let scheme = StorageScheme::from_uri(context.snapshot_uri)?;
    let needs_dir = matches!(scheme, StorageScheme::File);
    let copy_options = CopyOptions {
        format: context.format,
        time_range: time_range.clone(),
        parallelism: context.parallelism,
        packed: context.packed,
    };

    let mut copies = Vec::with_capacity(context.schemas.len());
    for schema in &context.schemas {
        let prefix = data_dir_for_schema_chunk(schema, chunk_id);
        if needs_dir {
            context.storage.create_dir_all(&prefix).await?;
        }
        copies.push(copy_schema(context, chunk_id, schema, &copy_options).await?);
    }

    let finalize_started = Instant::now();
    let (files, bytes) = list_chunk_files(context.storage, &context.schemas, chunk_id).await?;
    if context.packed {
        use common_datasource::packed_snapshot::{PACK_INDEX_FILE, PackIndex};
        let mut expected = Vec::new();
        for schema in &context.schemas {
            let prefix = data_dir_for_schema_chunk(schema, chunk_id);
            let index_path = format!("{prefix}{PACK_INDEX_FILE}");
            let text = context.storage.read_text(&index_path).await?;
            let index: PackIndex = serde_json::from_str(&text).map_err(|e| {
                crate::data::export_v2::error::InvalidUriSnafu {
                    uri: context.snapshot_uri,
                    reason: e.to_string(),
                }
                .build()
            })?;
            index.validate().map_err(|e| {
                crate::data::export_v2::error::InvalidUriSnafu {
                    uri: context.snapshot_uri,
                    reason: e.to_string(),
                }
                .build()
            })?;
            expected.push(index_path);
            expected.extend(index.objects.iter().map(|o| format!("{prefix}{}", o.path)));
        }
        expected.sort();
        if files != expected {
            return crate::data::export_v2::error::InvalidUriSnafu {
                uri: context.snapshot_uri,
                reason: "chunk inventory differs from packed indexes",
            }
            .fail();
        }
    }
    let stats = ChunkStats {
        id: chunk_id,
        time_range,
        copies,
        finalize: finalize_started.elapsed(),
        bytes,
        wall: started.elapsed(),
    };
    info!("Exported {stats}, {} files", files.len());
    Ok((files, stats))
}

/// Runs one schema's COPY DATABASE for a chunk.
pub(crate) async fn copy_schema(
    context: &ExportContext<'_>,
    chunk_id: u32,
    schema: &str,
    copy_options: &CopyOptions,
) -> Result<SchemaCopy> {
    let target = build_copy_target(
        context.snapshot_uri,
        context.storage_config,
        schema,
        chunk_id,
    )?;
    let started = Instant::now();
    let copy = execute_copy_database(
        context.database_client,
        &context.catalog,
        schema,
        &target,
        copy_options,
    );
    let output = with_heartbeat(chunk_id, schema, copy).await?;
    Ok(SchemaCopy {
        schema: schema.to_string(),
        rows: output.rows,
        server: output.server_time,
        wall: started.elapsed(),
        host: output.host,
    })
}

/// Waits for a chunk's copy of a schema, logging every [`COPY_HEARTBEAT_INTERVAL`]
/// until it ends.
pub(crate) async fn with_heartbeat<T>(
    chunk_id: u32,
    schema: &str,
    copy: impl Future<Output = T>,
) -> T {
    let started = Instant::now();
    tokio::pin!(copy);
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + COPY_HEARTBEAT_INTERVAL,
        COPY_HEARTBEAT_INTERVAL,
    );
    // The default `Burst` would log every missed heartbeat at once after a stall.
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            output = &mut copy => return output,
            _ = heartbeat.tick() => info!(
                "Chunk {chunk_id} schema {schema} still copying, elapsed {:.0?}",
                started.elapsed()
            ),
        }
    }
}

/// Returns the chunk's sorted file paths and the sum of their lengths.
pub(crate) async fn list_chunk_files(
    storage: &dyn SnapshotStorage,
    schemas: &[String],
    chunk_id: u32,
) -> Result<(Vec<String>, u64)> {
    let mut files = Vec::new();
    let mut bytes = 0;

    for schema in schemas {
        let prefix = data_dir_for_schema_chunk(schema, chunk_id);
        for (path, size) in storage.list_file_sizes_recursive(&prefix).await? {
            files.push(path);
            bytes += size;
        }
    }

    files.sort();
    Ok((files, bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::export_v2::manifest::ChunkMeta;

    fn chunk_stats(id: u32, wall_secs: u64) -> ChunkStats {
        ChunkStats {
            id,
            time_range: TimeRange::unbounded(),
            copies: Vec::new(),
            finalize: Duration::ZERO,
            bytes: 0,
            wall: Duration::from_secs(wall_secs),
        }
    }

    fn schema_copy(rows: u64, server_secs: u64, wall_secs: u64) -> SchemaCopy {
        SchemaCopy {
            schema: "public".to_string(),
            rows,
            server: Duration::from_secs(server_secs),
            wall: Duration::from_secs(wall_secs),
            host: None,
        }
    }

    #[test]
    fn test_summarize_data_phase_totals_and_slowest_chunks() {
        let walls = [3, 9, 1, 7, 5, 8, 2];
        let stats = walls
            .iter()
            .enumerate()
            .map(|(idx, wall)| {
                let mut stats = chunk_stats(idx as u32 + 1, *wall);
                stats.copies = vec![schema_copy(100, 1, 2), schema_copy(50, 2, 3)];
                stats.bytes = 1024;
                stats
            })
            .collect::<Vec<_>>();

        let summary = summarize_data_phase(&stats, Duration::from_secs(10), 4);

        assert_eq!(summary.chunks, 7);
        assert_eq!(summary.rows, 7 * 150);
        assert_eq!(summary.rows_per_sec, 105.0);
        assert_eq!(summary.bytes, 7 * 1024);
        assert_eq!(summary.bytes_per_sec, 716.8);
        assert_eq!(summary.server, Duration::from_secs(7 * 3));
        assert_eq!(summary.copy_wall, Duration::from_secs(7 * 5));
        assert_eq!(summary.avg_copies_in_flight, 3.5);
        assert_eq!(summary.max_copies_in_flight, 4);
        let slowest = summary
            .slowest
            .iter()
            .map(|(id, _, wall)| (*id, wall.as_secs()))
            .collect::<Vec<_>>();
        assert_eq!(slowest, vec![(2, 9), (6, 8), (4, 7), (5, 5), (1, 3)]);
    }

    #[test]
    fn test_summarize_data_phase_without_chunks_or_elapsed_time() {
        let summary = summarize_data_phase(&[chunk_stats(1, 4)], Duration::ZERO, 1);

        assert_eq!(summary.chunks, 1);
        assert_eq!(summary.rows, 0);
        assert_eq!(summary.rows_per_sec, 0.0);
        assert_eq!(summary.bytes_per_sec, 0.0);
        assert_eq!(summary.avg_copies_in_flight, 0.0);

        let summary = summarize_data_phase(&[], Duration::from_secs(1), 0);
        assert_eq!(summary.chunks, 0);
        assert!(summary.slowest.is_empty());
    }

    #[test]
    fn test_data_phase_summary_labels_sums_next_to_phase_wall() {
        let mut stats = chunk_stats(2, 4);
        stats.copies = vec![schema_copy(1000, 15, 16)];
        stats.bytes = 4 * 1024 * 1024;

        let summary = summarize_data_phase(&[stats], Duration::from_secs(8), 4);

        assert_eq!(
            summary.to_string(),
            "Data phase: 1 chunks this run, 1000 rows, 4.0MiB; phase_wall 8.00s (125 rows/s, \
             512.0KiB/s), copy_wall_sum 16.00s, server_time_sum 15.00s, avg_copies_in_flight 2.00, \
             max_copies_in_flight 4; slowest: #2 [unbounded, unbounded) 4.00s"
        );
    }

    #[test]
    fn test_chunk_stats_display_reports_bytes_and_throughput() {
        let mut stats = chunk_stats(3, 2);
        stats.copies = vec![schema_copy(10, 1, 2)];
        stats.bytes = 2048;

        assert_eq!(
            stats.to_string(),
            "chunk 3 [unbounded, unbounded) in 2.00s: public (wall 2.00s, server 1.00s, rows 10), \
             finalize 0.00ns, 2.0KiB (1.0KiB/s)"
        );

        stats.copies[0].host = Some("frontend-2".to_string());
        assert!(
            stats
                .to_string()
                .contains("public (wall 2.00s, server 1.00s, rows 10, host frontend-2), finalize")
        );
    }

    #[test]
    fn test_chunk_parallelism_warning() {
        assert_eq!(chunk_parallelism_warning(1, 1, 1), None);
        assert_eq!(chunk_parallelism_warning(4, 4, 10), None);
        assert_eq!(chunk_parallelism_warning(4, 0, 1), None);
        assert_eq!(
            chunk_parallelism_warning(4, 1, 1).unwrap(),
            "--chunk-parallelism 4 has no effect because the export is one chunk; split it with \
             a --chunk-time-window shorter than the --start-time to --end-time range"
        );
        assert_eq!(
            chunk_parallelism_warning(8, 3, 10).unwrap(),
            "--chunk-parallelism 8 exceeds the 3 chunks left to export, so at most 3 run at once"
        );
        assert_eq!(
            chunk_parallelism_warning(8, 1, 2).unwrap(),
            "--chunk-parallelism 8 has no effect because only 1 chunk is left to export"
        );
    }

    fn pending_manifest(n: u32) -> Manifest {
        let mut manifest = Manifest::new_full(
            "greptime".to_string(),
            vec!["public".to_string()],
            TimeRange::unbounded(),
            DataFormat::Parquet,
        );
        manifest.chunks = (1..=n)
            .map(|id| ChunkMeta::new(id, TimeRange::unbounded()))
            .collect();
        manifest
    }

    struct FailingManifest {
        fail_at: usize,
        writes: std::sync::atomic::AtomicUsize,
        release: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl SnapshotStorage for FailingManifest {
        async fn write_manifest(&self, manifest: &Manifest) -> Result<()> {
            use std::sync::atomic::Ordering;

            let write = self.writes.fetch_add(1, Ordering::SeqCst) + 1;
            if write == 1 {
                assert_eq!(manifest.in_progress_count(), 2);
            }
            if write == self.fail_at {
                self.release.notify_one();
                return crate::data::export_v2::error::IoSnafu {
                    operation: "injected manifest failure",
                    error: std::io::Error::other("manifest failure"),
                }
                .fail();
            }
            Ok(())
        }
        async fn exists(&self) -> Result<bool> {
            unreachable!()
        }
        async fn read_manifest(&self) -> Result<Manifest> {
            unreachable!()
        }
        async fn file_size(&self, _: &str) -> Result<Option<u64>> {
            unreachable!()
        }
        async fn write_schema(
            &self,
            _: &str,
            _: &crate::data::export_v2::schema::SchemaSnapshot,
        ) -> Result<()> {
            unreachable!()
        }
        async fn write_text(&self, _: &str, _: &str) -> Result<()> {
            unreachable!()
        }
        async fn read_text(&self, _: &str) -> Result<String> {
            unreachable!()
        }
        async fn create_dir_all(&self, _: &str) -> Result<()> {
            unreachable!()
        }
        async fn list_files_recursive(&self, _: &str) -> Result<Vec<String>> {
            unreachable!()
        }
        async fn list_file_sizes_recursive(&self, _: &str) -> Result<Vec<(String, u64)>> {
            unreachable!()
        }
        async fn list_id_dirs(&self, _: &str) -> Result<Vec<u32>> {
            unreachable!()
        }
        async fn copy_file(&self, _: &str, _: &str) -> Result<()> {
            unreachable!()
        }
        async fn delete_dir(&self, _: &str) -> Result<()> {
            unreachable!()
        }
        async fn delete_snapshot(&self) -> Result<()> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn test_manifest_failure_stops_admission_and_drains_started_chunks() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for fail_at in [1, 2, 3] {
            let storage = FailingManifest {
                fail_at,
                writes: AtomicUsize::new(0),
                release: tokio::sync::Notify::new(),
            };
            let started = AtomicUsize::new(0);
            let finished = AtomicUsize::new(0);
            let second_started = tokio::sync::Notify::new();
            let mut manifest = pending_manifest(4);
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                export_data_concurrent(
                    &storage,
                    &mut manifest,
                    2,
                    &crate::data::progress::NoopProgress,
                    &mut Vec::new(),
                    |id, _| {
                        let (started, finished, second_started, storage) =
                            (&started, &finished, &second_started, &storage);
                        async move {
                            started.fetch_add(1, Ordering::SeqCst);
                            match id {
                                1 => second_started.notified().await,
                                2 => {
                                    second_started.notify_one();
                                    storage.release.notified().await;
                                }
                                _ => panic!("new chunk started after manifest persistence failed"),
                            }
                            finished.fetch_add(1, Ordering::SeqCst);
                            Ok((
                                vec![format!("data/public/{id}/a.parquet")],
                                chunk_stats(id, 1),
                            ))
                        }
                    },
                ),
            )
            .await
            .unwrap();
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("injected manifest failure")
            );
            let expected = if fail_at == 1 { 0 } else { 2 };
            assert_eq!(started.load(Ordering::SeqCst), expected);
            assert_eq!(finished.load(Ordering::SeqCst), expected);
        }
    }

    struct PausedClose {
        inner: Option<object_store::layers::mock::oio::Writer>,
        started: std::sync::Arc<tokio::sync::Notify>,
        release: std::sync::Arc<tokio::sync::Notify>,
    }

    impl object_store::layers::mock::oio::Write for PausedClose {
        async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
            self.inner.as_mut().unwrap().write(bytes).await
        }

        async fn close(&mut self) -> object_store::Result<object_store::layers::mock::Metadata> {
            let mut inner = self.inner.take().unwrap();
            let (started, release) = (self.started.clone(), self.release.clone());
            // Model blocking storage I/O that survives dropping its caller.
            let (inner, result) = tokio::spawn(async move {
                started.notify_one();
                release.notified().await;
                let result = inner.close().await;
                (inner, result)
            })
            .await
            .unwrap();
            self.inner = Some(inner);
            result
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.inner.as_mut().unwrap().abort().await
        }
    }

    #[tokio::test]
    async fn packed_cancellation_drains_close_before_failing_chunk() {
        use std::sync::Arc;

        use common_datasource::packed_snapshot::PACK_INDEX_FILE;
        use common_datasource::packed_writer::{PackedTableWriter, PackedWriter};
        use common_datasource::parquet_writer::ParquetFileWriter;
        use datatypes::arrow::datatypes::{DataType, Field, Schema};
        use object_store::layers::mock::{MockLayerBuilder, MockWriterFactory};
        use tokio_util::sync::CancellationToken;

        use crate::data::snapshot_storage::OpenDalStorage;

        for paused_path in ["pack-000000.bin", PACK_INDEX_FILE] {
            let directory = tempfile::tempdir().unwrap();
            let uri = url::Url::from_directory_path(directory.path()).unwrap();
            let storage =
                OpenDalStorage::from_uri(uri.as_str(), &ObjectStoreConfig::default()).unwrap();
            let started = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let factory: MockWriterFactory = Arc::new({
                let (started, release) = (started.clone(), release.clone());
                move |path, _, inner| {
                    if path.trim_start_matches('/') == paused_path {
                        Box::new(PausedClose {
                            inner: Some(inner),
                            started: started.clone(),
                            release: release.clone(),
                        })
                    } else {
                        inner
                    }
                }
            });
            let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
                .unwrap()
                .build_operator()
                .layer(
                    MockLayerBuilder::default()
                        .writer_factory(factory)
                        .build()
                        .unwrap(),
                );
            let packed = PackedWriter::new(store.clone()).unwrap();
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                true,
            )]));
            let mut table = ParquetFileWriter::open_packed(
                schema,
                None,
                PackedTableWriter::new(packed.clone(), "empty".into(), 1, false),
            )
            .unwrap();
            table.finish(None).await.unwrap();
            let token = CancellationToken::new();
            let mut manifest = pending_manifest(1);
            manifest.version = 2;
            manifest.data_layout = Some(common_datasource::packed_snapshot::PACKED_LAYOUT.into());
            let mut stats = Vec::new();
            let export = export_data_concurrent(
                &storage,
                &mut manifest,
                2,
                &crate::data::progress::NoopProgress,
                &mut stats,
                |_, _| async {
                    let result = packed.finish(&token).await;
                    if result.is_err() {
                        packed.abort().await.unwrap();
                    }
                    result
                        .map(|files| (files, chunk_stats(1, 1)))
                        .map_err(|error| {
                            crate::data::export_v2::error::IoSnafu {
                                operation: "exporting packed chunk",
                                error: std::io::Error::other(error),
                            }
                            .build()
                        })
                },
            );
            tokio::pin!(export);
            tokio::select! {
                _ = started.notified() => {},
                result = &mut export => panic!("completed while close paused: {result:?}"),
            }
            token.cancel();
            assert!(futures::poll!(&mut export).is_pending());
            assert_eq!(
                storage.read_manifest().await.unwrap().chunks[0].status,
                ChunkStatus::InProgress
            );
            release.notify_one();
            assert!(export.await.unwrap_err().to_string().contains("cancelled"));
            let persisted = storage.read_manifest().await.unwrap();
            assert_eq!(persisted.chunks[0].status, ChunkStatus::Failed);
            assert!(!persisted.is_complete());
            assert!(persisted.chunks[0].files.is_empty());
            assert!(
                store
                    .stat("pack-000000.bin")
                    .await
                    .unwrap()
                    .content_length()
                    > 0
            );
            assert_eq!(
                store.exists(PACK_INDEX_FILE).await.unwrap(),
                paused_path == PACK_INDEX_FILE
            );
            if paused_path == PACK_INDEX_FILE {
                let index: common_datasource::packed_snapshot::PackIndex =
                    serde_json::from_slice(&store.read(PACK_INDEX_FILE).await.unwrap().to_bytes())
                        .unwrap();
                index.validate_membership(["empty"]).unwrap();
            }
        }
    }

    #[test]
    fn test_next_eligible_chunk_scans_in_order() {
        let manifest = pending_manifest(3);
        let mut next_idx = 0;

        assert_eq!(next_eligible_chunk(&manifest, &mut next_idx), Some(0));
        assert_eq!(next_eligible_chunk(&manifest, &mut next_idx), Some(1));
        assert_eq!(next_eligible_chunk(&manifest, &mut next_idx), Some(2));
        assert_eq!(next_eligible_chunk(&manifest, &mut next_idx), None);
    }

    #[test]
    fn test_next_eligible_chunk_skips_completed_and_skipped() {
        let mut manifest = pending_manifest(4);
        manifest.chunks[0].mark_completed(vec!["data/public/1/f.parquet".to_string()], None);
        manifest.chunks[2].mark_skipped();
        let mut next_idx = 0;

        // Chunk 0 (completed) and chunk 2 (skipped) are skipped; failed/pending eligible.
        assert_eq!(next_eligible_chunk(&manifest, &mut next_idx), Some(1));
        assert_eq!(next_eligible_chunk(&manifest, &mut next_idx), Some(3));
        assert_eq!(next_eligible_chunk(&manifest, &mut next_idx), None);
    }

    #[test]
    fn test_next_eligible_chunk_treats_failed_and_in_progress_as_eligible() {
        let mut manifest = pending_manifest(2);
        manifest.chunks[0].mark_failed("boom".to_string());
        manifest.chunks[1].mark_in_progress();
        let mut next_idx = 0;

        assert_eq!(next_eligible_chunk(&manifest, &mut next_idx), Some(0));
        assert_eq!(next_eligible_chunk(&manifest, &mut next_idx), Some(1));
        assert_eq!(next_eligible_chunk(&manifest, &mut next_idx), None);
    }
}
