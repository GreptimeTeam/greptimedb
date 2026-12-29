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

//! Exports the chunks of a pending run.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use common_telemetry::{error, info};
use futures::stream::FuturesUnordered;
use futures::{StreamExt, TryStreamExt};
use snafu::ensure;

use crate::data::export_v2::coordinator::{
    ChunkStats, ExportContext, ExportDataOptions, SchemaCopy, copy_schema, list_chunk_files,
    summarize_data_phase, with_heartbeat,
};
use crate::data::export_v2::data::{
    CopyOptions, build_copy_target, execute_copy_table, table_file_name,
};
use crate::data::export_v2::error::{ChunkFileMissingSnafu, IncrementalUnsupportedSnafu, Result};
use crate::data::export_v2::incremental::PendingChunk;
use crate::data::export_v2::manifest::{ChunkStatus, DataFormat, Manifest};
use crate::data::export_v2::source_tables::{SourceTables, file_names};
use crate::data::path::data_dir_for_schema_chunk;
use crate::data::progress::{ProgressPhase, ProgressReporter};
use crate::data::snapshot_storage::{SnapshotStorage, StorageScheme};
use crate::database::DatabaseClient;

/// Number of files that a chunk carries over at the same time.
const CARRY_OVER_CONCURRENCY: usize = 16;

/// Exports the chunks of the pending run that are not exported yet, and records
/// each of them in the manifest.
///
/// `ddl` holds the tables that the run publishes, and `source` those that can be
/// exported.
///
/// After the first failure no chunk is started anymore, but the running ones are
/// finished and recorded.
pub(crate) async fn export_pending_chunks(
    storage: &dyn SnapshotStorage,
    client: &DatabaseClient,
    manifest: &mut Manifest,
    ddl: &SourceTables,
    source: &SourceTables,
    options: ExportDataOptions<'_>,
    progress: &dyn ProgressReporter,
) -> Result<()> {
    let context = ExportContext::new(storage, client, manifest, &options);
    let Some(run) = manifest.pending_run() else {
        return Ok(());
    };
    let queue: Vec<_> = run
        .chunks
        .iter()
        .cloned()
        .enumerate()
        .filter(|(_, chunk)| chunk.status.is_none())
        .collect();
    let progress_phase = ProgressPhase::start(
        progress,
        "Export data chunks",
        Some(run.chunks.len() as u64),
    );
    progress.inc(run.exported_count() as u64);

    let started = Instant::now();
    let max_running = options.chunk_parallelism.min(queue.len());
    let mut queue = queue.into_iter();
    let mut running = FuturesUnordered::new();
    let mut stats = Vec::new();
    let mut first_error = None;
    loop {
        while first_error.is_none()
            && running.len() < options.chunk_parallelism
            && let Some((index, chunk)) = queue.next()
        {
            let context = &context;
            let published = manifest.chunks.iter();
            let published = published.filter(|c| Some(c.id) == chunk.carry_over_from);
            let published_files = published.map(|chunk| chunk.files.clone()).next();
            running.push(async move {
                let result = export_chunk(context, ddl, source, &chunk, published_files).await;
                (index, result)
            });
        }
        let Some((index, result)) = running.next().await else {
            break;
        };
        let result = match result {
            Ok((files, chunk_stats)) => {
                stats.push(chunk_stats);
                record_exported(manifest, index, files);
                storage.write_manifest(manifest).await
            }
            Err(error) => Err(error),
        };
        match result {
            Ok(()) => progress.inc(1),
            Err(error) if first_error.is_none() => first_error = Some(error),
            Err(error) => error!(error; "Failed to export another chunk"),
        }
    }

    progress_phase.finish();
    info!(
        "{}",
        summarize_data_phase(&stats, started.elapsed(), max_running)
    );
    first_error.map_or(Ok(()), Err)
}

fn record_exported(manifest: &mut Manifest, index: usize, files: Vec<String>) {
    if let Some(run) = manifest.pending_run_mut() {
        let chunk = &mut run.chunks[index];
        chunk.status = Some(if files.is_empty() {
            ChunkStatus::Skipped
        } else {
            ChunkStatus::Completed
        });
        chunk.files = Some(files);
    }
    manifest.touch();
}

/// Returns the files that a chunk can carry over. The manifest does not list the
/// files of an earlier export of the chunk by the same run.
async fn carry_over_files(
    context: &ExportContext<'_>,
    chunk: &PendingChunk,
    published_files: Option<Vec<String>>,
) -> Result<Vec<String>> {
    let Some(source) = chunk.carry_over_from else {
        return Ok(Vec::new());
    };
    if let Some(files) = published_files {
        return Ok(files);
    }
    let (files, _) = list_chunk_files(context.storage, &context.schemas, source).await?;
    ensure!(
        !files.is_empty(),
        IncrementalUnsupportedSnafu {
            reason: format!(
                "chunk {source}, which chunk {} needs, has no files",
                chunk.id
            ),
        }
    );
    Ok(files)
}

/// Fills the directories of a chunk with the data of the planned tables from the
/// source and the data of all other tables in `ddl` from the replaced chunk.
async fn export_chunk(
    context: &ExportContext<'_>,
    ddl: &SourceTables,
    source: &SourceTables,
    chunk: &PendingChunk,
    published_files: Option<Vec<String>>,
) -> Result<(Vec<String>, ChunkStats)> {
    let started = Instant::now();
    let storage = context.storage;
    storage
        .prepare_export_chunk(&context.schemas, chunk.id, false, false)
        .await?;
    let is_local = StorageScheme::from_uri(context.snapshot_uri)? == StorageScheme::File;
    let options = CopyOptions {
        format: context.format,
        time_range: chunk.time_range.clone(),
        parallelism: context.parallelism,
        packed: false,
    };

    let source_files = carry_over_files(context, chunk, published_files).await?;

    let mut copies = Vec::new();
    let mut written = Vec::new();
    for schema in &context.schemas {
        let dir = data_dir_for_schema_chunk(schema, chunk.id);
        if is_local {
            storage.create_dir_all(&dir).await?;
        }
        let all = source.exported(schema);
        let planned = match &chunk.tables {
            Some(plan) => source.planned(schema, plan),
            None => all.clone(),
        };
        if chunk.tables.is_none() || (planned == all && !all.is_empty()) {
            copies.push(copy_schema(context, chunk.id, schema, &options).await?);
        } else if !planned.is_empty() {
            let copy = copy_tables(context, chunk.id, schema, &planned, &options);
            let (copy, files) = with_heartbeat(chunk.id, schema, copy).await?;
            copies.push(copy);
            written.extend(files);
        }

        if let Some(replaced) = chunk.carry_over_from {
            // Data of a table that the DDL lacks could not be imported.
            let kept = ddl.exported(schema);
            let kept = kept.difference(&planned).copied();
            let kept = file_names(kept, context.snapshot_uri, context.format)?;
            let source_dir = data_dir_for_schema_chunk(schema, replaced);
            let carried: Vec<_> = source_files
                .iter()
                .filter_map(|path| Some((path, path.strip_prefix(&source_dir)?)))
                .filter(|(_, name)| kept.contains_key(*name))
                .map(|(path, name)| (path, format!("{dir}{name}")))
                .collect();
            let copies: Vec<_> = carried
                .iter()
                .map(|(from, to)| storage.copy_file(from, to))
                .collect();
            futures::stream::iter(copies)
                .buffer_unordered(CARRY_OVER_CONCURRENCY)
                .try_collect::<()>()
                .await?;
            written.extend(carried.into_iter().map(|(_, to)| to));
        }
    }

    let finalize_started = Instant::now();
    let (files, bytes) = list_chunk_files(storage, &context.schemas, chunk.id).await?;
    // On a case-insensitive file system, tables whose names differ by case only
    // overwrite each other's files.
    for path in written {
        ensure!(
            files.binary_search(&path).is_ok(),
            ChunkFileMissingSnafu {
                chunk_id: chunk.id,
                path,
            }
        );
    }
    let stats = ChunkStats {
        id: chunk.id,
        time_range: chunk.time_range.clone(),
        copies,
        finalize: finalize_started.elapsed(),
        bytes,
        wall: started.elapsed(),
    };
    info!("Exported {stats}, {} files", files.len());
    Ok((files, stats))
}

/// Runs a COPY for each table and returns the files that must exist afterwards.
async fn copy_tables(
    context: &ExportContext<'_>,
    chunk_id: u32,
    schema: &str,
    tables: &BTreeSet<&str>,
    options: &CopyOptions,
) -> Result<(SchemaCopy, Vec<String>)> {
    let started = Instant::now();
    let target = build_copy_target(
        context.snapshot_uri,
        context.storage_config,
        schema,
        chunk_id,
    )?;
    let target = &target;
    let copies: Vec<_> = tables
        .iter()
        .map(|table| async move {
            let file = table_file_name(context.snapshot_uri, table, context.format)?;
            let output = execute_copy_table(
                context.database_client,
                &context.catalog,
                schema,
                table,
                &file,
                target,
                options,
            )
            .await?;
            Ok((file, output))
        })
        .collect();
    let outputs: Vec<_> = futures::stream::iter(copies)
        .buffer_unordered(context.parallelism.max(1))
        .try_collect()
        .await?;

    let dir = data_dir_for_schema_chunk(schema, chunk_id);
    // CSV and JSON can lack the file of a table without rows.
    let files = outputs
        .iter()
        .filter(|(_, output)| output.rows > 0 || context.format == DataFormat::Parquet)
        .map(|(file, _)| format!("{dir}{file}"))
        .collect();
    let copy = SchemaCopy {
        schema: schema.to_string(),
        rows: outputs.iter().map(|(_, output)| output.rows).sum(),
        server: outputs
            .iter()
            .map(|(_, output)| output.server_time)
            .sum::<Duration>(),
        wall: started.elapsed(),
        host: None,
    };
    Ok((copy, files))
}
