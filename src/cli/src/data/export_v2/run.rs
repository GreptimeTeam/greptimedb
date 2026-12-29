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

//! Runs of an incremental export: the first one creates the snapshot, and each
//! later one brings it up to date.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, SubsecRound, Utc};
use common_error::ext::BoxedError;
use common_telemetry::{info, warn};
use snafu::{OptionExt, ensure};

use crate::Tool;
use crate::common::ObjectStoreConfig;
use crate::data::export_v2::command::{
    ensure_distinct_export_paths, format_schema_selection, resolve_schema_selection,
    schema_selection_matches,
};
use crate::data::export_v2::coordinator::ExportDataOptions;
use crate::data::export_v2::detect::{DirtyReason, DirtyRegion, detect};
use crate::data::export_v2::error::{
    IncrementalUnsupportedSnafu, NotIncrementalSnafu, Result, ResumeConfigMismatchSnafu,
};
use crate::data::export_v2::extractor::SchemaExtractor;
use crate::data::export_v2::incremental::{DroppedColumns, IncrementalState, PendingRun, publish};
use crate::data::export_v2::manifest::{
    DataFormat, INCREMENTAL_MANIFEST_VERSION, Manifest, TimeRange,
};
use crate::data::export_v2::pending::export_pending_chunks;
use crate::data::export_v2::plan::{Replanned, TableChanges, plan_run};
use crate::data::export_v2::schema::SCHEMA_DIR;
use crate::data::export_v2::source_tables::{SourceSchemas, SourceTables, list_names};
use crate::data::path::{data_dir_for_schema, data_dir_for_schema_chunk, schema_dir_for_run};
use crate::data::progress::{ProgressMode, build_progress_reporter};
use crate::data::snapshot_storage::SnapshotStorage;
use crate::database::DatabaseClient;

/// `export-v2 create --incremental`.
pub struct IncrementalExport {
    pub(crate) config: IncrementalConfig,
    pub(crate) storage: Box<dyn SnapshotStorage>,
    pub(crate) client: DatabaseClient,
}

/// The flags of a run. Later runs may omit those that the snapshot fixes.
pub(crate) struct IncrementalConfig {
    pub(crate) schemas: Option<Vec<String>>,
    pub(crate) time_range: TimeRange,
    pub(crate) chunk_time_window: Option<Duration>,
    pub(crate) format: Option<DataFormat>,
    pub(crate) force: bool,
    pub(crate) parallelism: usize,
    pub(crate) chunk_parallelism: usize,
    pub(crate) progress: ProgressMode,
    pub(crate) snapshot_uri: String,
    pub(crate) storage_config: ObjectStoreConfig,
}

#[async_trait]
impl Tool for IncrementalExport {
    async fn do_work(&self) -> std::result::Result<(), BoxedError> {
        self.run().await.map_err(BoxedError::new)
    }
}

impl IncrementalExport {
    async fn run(&self) -> Result<()> {
        let exists = self.storage.exists().await?;
        let mut replace_snapshot = exists && self.config.force;
        let mut manifest = if exists && !replace_snapshot {
            let mut manifest = self.storage.read_manifest().await?;
            validate_config(&manifest, &self.config)?;
            if manifest.pending_run().is_some() {
                self.resume_run(&mut manifest).await?;
            } else {
                self.delete_unused_dirs(&manifest).await?;
            }
            manifest
        } else {
            self.new_manifest().await?
        };
        while !self.start_run(&mut manifest, replace_snapshot).await? {
            replace_snapshot = false;
        }
        Ok(())
    }

    /// Returns the manifest of a snapshot without any run.
    async fn new_manifest(&self) -> Result<Manifest> {
        let (Some(start), Some(window)) =
            (self.config.time_range.start, self.config.chunk_time_window)
        else {
            return IncrementalUnsupportedSnafu {
                reason: "--start-time and --chunk-time-window are required to create a snapshot",
            }
            .fail();
        };
        let catalog = self.client.catalog();
        let schemas: Vec<_> = SchemaExtractor::new(&self.client, catalog)
            .extract(self.config.schemas.as_deref())
            .await?
            .schemas
            .into_iter()
            .map(|schema| schema.name)
            .collect();
        ensure_distinct_export_paths(&schemas)?;

        let mut manifest = Manifest::new_full(
            catalog.to_string(),
            schemas,
            TimeRange::new(Some(start), None),
            self.config.format.unwrap_or_default(),
        );
        manifest.version = INCREMENTAL_MANIFEST_VERSION;
        manifest.incremental = Some(IncrementalState {
            chunk_time_window_secs: window.as_secs(),
            next_chunk_id: 1,
            regions: BTreeMap::new(),
            dropped_columns: DroppedColumns::new(),
            pending: None,
        });
        Ok(manifest)
    }

    /// Plans a run, records the plan and executes it. Nothing is written before
    /// the plan is complete. A pending run in the manifest is discarded.
    ///
    /// Returns whether the run was published. If not, it has to be planned again.
    async fn start_run(&self, manifest: &mut Manifest, replace_snapshot: bool) -> Result<bool> {
        let range_end = self.range_end(manifest)?;
        let range = TimeRange::new(manifest.time_range.start, Some(range_end));
        let published = self.published_tables(manifest).await?;
        let state = manifest.incremental.as_mut().context(NotIncrementalSnafu)?;
        // The definitions are read last, so they include every detected table.
        let detection = detect(&self.client, &manifest.schemas, &state.regions).await?;
        let source = SourceSchemas::read(&self.client, &manifest.schemas).await?;
        let merged = published.merge(&state.dropped_columns, &source.tables);
        let plan = plan_run(
            &range,
            Duration::from_secs(state.chunk_time_window_secs),
            &manifest.chunks,
            state.next_chunk_id,
            &detection.dirty,
        );
        let discarded = state.pending.as_ref().map(|run| run.schema_id);
        let schema_id = discarded.or(manifest.schema_id).unwrap_or(0) + 1;
        let mut run = PendingRun {
            range_end,
            schema_id,
            regions: detection.regions,
            dropped_columns: merged.dropped_columns.clone(),
            chunks: plan.chunks,
        };
        state.next_chunk_id = plan.next_chunk_id;
        let changed = TableChanges::new(
            &manifest.chunks,
            &manifest.schemas,
            &merged,
            &source.tables,
            &self.config.snapshot_uri,
            manifest.format,
        )?
        .replan(&mut run, &mut state.next_chunk_id);
        println!("{}", describe_plan(&run, &detection.dirty, &changed));
        state.pending = Some(run);
        manifest.touch();

        if replace_snapshot {
            info!("Deleting existing snapshot (--force)");
            self.storage.delete_snapshot().await?;
        }
        let storage = self.storage.as_ref();
        source.write(storage, schema_id, &merged.tables).await?;
        storage.write_manifest(manifest).await?;
        self.finish_run(manifest, merged.tables, source.tables)
            .await
    }

    /// Executes the rest of an interrupted run. Returns whether it was published.
    async fn resume_run(&self, manifest: &mut Manifest) -> Result<bool> {
        let state = manifest.incremental.as_mut().context(NotIncrementalSnafu)?;
        let Some(run) = &state.pending else {
            return Ok(false);
        };
        println!(
            "Resuming the interrupted run up to {}: {} of {} chunk(s) left",
            format_time(run.range_end),
            run.chunks.len() - run.exported_count(),
            run.chunks.len()
        );
        let mut ddl = SourceTables::load(
            self.storage.as_ref(),
            &manifest.catalog,
            &manifest.schemas,
            run.schema_id,
        )
        .await?;
        state.renew_pending_ids();
        let source = SourceSchemas::read(&self.client, &manifest.schemas).await?;
        if !self.update_run(manifest, &mut ddl, &source).await? {
            return Ok(false);
        }
        self.delete_unused_dirs(manifest).await?;
        self.finish_run(manifest, ddl, source.tables).await
    }

    /// Exports the chunks of the pending run and publishes it. `ddl` holds the
    /// definitions that were written for the run, and `source` those that were read
    /// from the source before the export.
    ///
    /// Returns whether the run was published.
    async fn finish_run(
        &self,
        manifest: &mut Manifest,
        mut ddl: SourceTables,
        mut source: SourceTables,
    ) -> Result<bool> {
        while manifest
            .pending_run()
            .is_some_and(PendingRun::is_unfinished)
        {
            export_pending_chunks(
                self.storage.as_ref(),
                &self.client,
                manifest,
                &ddl,
                &source,
                ExportDataOptions {
                    snapshot_uri: &self.config.snapshot_uri,
                    storage_config: &self.config.storage_config,
                    parallelism: self.config.parallelism,
                    chunk_parallelism: self.config.chunk_parallelism,
                    resume: false,
                },
                build_progress_reporter(self.config.progress).as_ref(),
            )
            .await?;
            // Tables can change while the chunks are exported.
            let current = SourceSchemas::read(&self.client, &manifest.schemas).await?;
            if !self.update_run(manifest, &mut ddl, &current).await? {
                return Ok(false);
            }
            source = current.tables;
        }
        let Some(run) = manifest.pending_run() else {
            return Ok(false);
        };

        let covered = manifest.time_range.end;
        let added = run.chunks.iter().filter(|c| c.time_range.end > covered);
        let added = added.count();
        let summary = format!(
            "Published the run up to {}: {added} chunk(s) of the added range, {} chunk(s) exported again",
            format_time(run.range_end),
            run.chunks.len() - added
        );
        publish(manifest);
        self.storage.write_manifest(manifest).await?;
        println!("{summary}");

        if let Err(error) = self.delete_unused_dirs(manifest).await {
            warn!(error; "Failed to delete replaced files, the next run deletes them");
        }
        Ok(true)
    }

    /// Adapts the plan and the DDL of the pending run to the current definitions of
    /// the source, and records both.
    ///
    /// Returns false if the run cannot be finished anymore.
    async fn update_run(
        &self,
        manifest: &mut Manifest,
        ddl: &mut SourceTables,
        source: &SourceSchemas,
    ) -> Result<bool> {
        let published = self.published_tables(manifest).await?;
        let state = manifest.incremental.as_mut().context(NotIncrementalSnafu)?;
        let run = state.pending.as_mut().context(NotIncrementalSnafu)?;
        let merged = ddl.merge(&run.dropped_columns, &source.tables);
        let changes = TableChanges::new(
            &manifest.chunks,
            &manifest.schemas,
            &merged,
            &source.tables,
            &self.config.snapshot_uri,
            manifest.format,
        )?;
        let changed = changes.replan(run, &mut state.next_chunk_id);
        if !changed.chunks.is_empty() {
            println!(
                "Tables changed during the run, {} more chunk(s) to export: {}",
                changed.chunks.len(),
                list_names(&changed.tables)
            );
        }
        let published = published.merge(&state.dropped_columns, &merged.tables);
        let dropped = changes.dropped_too_early(run, &published.outdated);
        if !dropped.is_empty() {
            println!(
                "Planning the run again, because these tables changed and were then dropped: {}",
                list_names(&dropped)
            );
            return Ok(false);
        }

        // An interruption between the two writes leaves the older DDL, so the next
        // invocation finds the changes again.
        run.dropped_columns = merged.dropped_columns;
        let schema_id = run.schema_id;
        manifest.touch();
        self.storage.write_manifest(manifest).await?;
        source
            .write(self.storage.as_ref(), schema_id, &merged.tables)
            .await?;
        *ddl = merged.tables;
        Ok(true)
    }

    /// Returns the DDL of the published snapshot, or an empty one before the first
    /// run is published.
    async fn published_tables(&self, manifest: &Manifest) -> Result<SourceTables> {
        let Some(schema_id) = manifest.schema_id else {
            return Ok(SourceTables::default());
        };
        SourceTables::load(
            self.storage.as_ref(),
            &manifest.catalog,
            &manifest.schemas,
            schema_id,
        )
        .await
    }

    /// Returns the end of the time range that a new run covers.
    fn range_end(&self, manifest: &Manifest) -> Result<DateTime<Utc>> {
        let end = self.config.time_range.end.unwrap_or_else(|| {
            let now = Utc::now().trunc_subsecs(0);
            // The range never shrinks, also when the last run ended in the future.
            manifest.time_range.end.map_or(now, |end| end.max(now))
        });
        ensure!(
            manifest.time_range.start.is_none_or(|start| start < end),
            IncrementalUnsupportedSnafu {
                reason: format!(
                    "the end of the time range, {}, is not later than --start-time",
                    format_time(end)
                ),
            }
        );
        Ok(end)
    }

    /// Deletes the chunk and schema directories that neither the published state
    /// nor the pending run uses.
    async fn delete_unused_dirs(&self, manifest: &Manifest) -> Result<()> {
        let run = manifest.pending_run();
        let used: HashSet<_> = manifest
            .chunks
            .iter()
            .map(|chunk| chunk.id)
            .chain(run.into_iter().flat_map(PendingRun::chunk_ids))
            .collect();
        for schema in &manifest.schemas {
            let ids = self
                .storage
                .list_id_dirs(&data_dir_for_schema(schema))
                .await?;
            for id in ids.into_iter().filter(|id| !used.contains(id)) {
                self.storage
                    .delete_dir(&data_dir_for_schema_chunk(schema, id))
                    .await?;
            }
        }

        let used = [manifest.schema_id, run.map(|run| run.schema_id)];
        let ids = self.storage.list_id_dirs(&format!("{SCHEMA_DIR}/")).await?;
        for id in ids.into_iter().filter(|id| !used.contains(&Some(*id))) {
            self.storage
                .delete_dir(&format!("{}/", schema_dir_for_run(id)))
                .await?;
        }
        Ok(())
    }
}

/// Checks that a run with the given flags can continue the snapshot.
fn validate_config(manifest: &Manifest, config: &IncrementalConfig) -> Result<()> {
    if let Err(reason) = manifest.validate_layout() {
        return IncrementalUnsupportedSnafu { reason }.fail();
    }
    let state = manifest.incremental.as_ref().context(NotIncrementalSnafu)?;
    ensure!(
        !manifest.is_packed(),
        IncrementalUnsupportedSnafu {
            reason: "the packed layout is not supported yet",
        }
    );

    let mismatch = |field: &str, existing: String, requested: String| {
        ResumeConfigMismatchSnafu {
            field,
            existing,
            requested,
        }
        .fail()
    };
    if let Some(schemas) = &config.schemas
        && !resolve_schema_selection(&manifest.schemas, schemas)
            .is_ok_and(|resolved| schema_selection_matches(&manifest.schemas, &resolved))
    {
        return mismatch(
            "schemas",
            format_schema_selection(&manifest.schemas),
            format_schema_selection(schemas),
        );
    }
    if let (Some(existing), Some(start)) = (manifest.time_range.start, config.time_range.start)
        && existing != start
    {
        return mismatch("--start-time", format_time(existing), format_time(start));
    }
    let existing = Duration::from_secs(state.chunk_time_window_secs);
    if let Some(window) = config.chunk_time_window
        && existing != window
    {
        return mismatch(
            "--chunk-time-window",
            humantime::format_duration(existing).to_string(),
            humantime::format_duration(window).to_string(),
        );
    }
    if let Some(format) = config.format
        && manifest.format != format
    {
        return mismatch("--format", manifest.format.to_string(), format.to_string());
    }

    let covered = manifest
        .pending_run()
        .map(|run| run.range_end)
        .or(manifest.time_range.end);
    if let (Some(covered), Some(end)) = (covered, config.time_range.end) {
        ensure!(
            covered <= end,
            IncrementalUnsupportedSnafu {
                reason: format!(
                    "--end-time {} is earlier than the end of the last run, {}",
                    format_time(end),
                    format_time(covered)
                ),
            }
        );
    }
    Ok(())
}

/// Describes what a run is about to export and why.
fn describe_plan(run: &PendingRun, dirty: &[DirtyRegion], changed: &Replanned) -> String {
    let again: Vec<_> = run.chunks.iter().filter(|c| c.tables.is_some()).collect();
    let mut plan = format!(
        "Planned run up to {}:\n  {} chunk(s) of the added range\n  {} chunk(s) to export again",
        format_time(run.range_end),
        run.chunks.len() - again.len(),
        again.len()
    );

    let mut reasons: BTreeMap<DirtyReason, (BTreeSet<u32>, BTreeSet<String>)> = BTreeMap::new();
    for region in dirty {
        let touched: Vec<_> = again
            .iter()
            .filter(|chunk| {
                region
                    .ranges
                    .iter()
                    .any(|r| r.intersects(&chunk.time_range))
            })
            .map(|chunk| chunk.id)
            .collect();
        if !touched.is_empty() {
            let (chunks, tables) = reasons.entry(region.reason).or_default();
            chunks.extend(touched);
            tables.insert(format!("{}.{}", region.schema, region.table));
        }
    }
    for (reason, (chunks, tables)) in reasons {
        let reason = match reason {
            DirtyReason::Written => "late writes",
            DirtyReason::Renamed => "renamed table",
            DirtyReason::AppendModeChanged => "append_mode changed",
        };
        plan.push_str(&format!(
            "\n    {reason}: {} chunk(s), {}",
            chunks.len(),
            list_names(&tables)
        ));
    }
    if !changed.chunks.is_empty() {
        plan.push_str(&format!(
            "\n    changed definition: {} chunk(s), {}",
            changed.chunks.len(),
            list_names(&changed.tables)
        ));
    }
    plan
}

fn format_time(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;
    use crate::data::export_v2::detect::DirtyRange;
    use crate::data::export_v2::incremental::tests::{decode, sample_manifest};
    use crate::data::export_v2::incremental::{PendingChunk, TablesBySchema};

    fn at(hour: u32, minute: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 1, hour, minute, 0).unwrap()
    }

    fn config() -> IncrementalConfig {
        IncrementalConfig {
            schemas: None,
            time_range: TimeRange::unbounded(),
            chunk_time_window: None,
            format: None,
            force: false,
            parallelism: 1,
            chunk_parallelism: 1,
            progress: ProgressMode::Never,
            snapshot_uri: "file:///tmp/snapshot".to_string(),
            storage_config: ObjectStoreConfig::default(),
        }
    }

    #[test]
    fn flags_must_match_the_snapshot() {
        let manifest = decode(&sample_manifest()).unwrap();
        let start = manifest.time_range.start;
        let range_end = manifest.pending_run().unwrap().range_end;
        let check = |change: &dyn Fn(&mut IncrementalConfig)| {
            let mut config = config();
            change(&mut config);
            validate_config(&manifest, &config).map_err(|error| error.to_string())
        };
        check(&|_| {}).unwrap();
        check(&|config| {
            config.schemas = Some(manifest.schemas.clone());
            config.time_range = TimeRange::new(start, Some(range_end));
            config.chunk_time_window = Some(Duration::from_secs(3600));
            config.format = Some(manifest.format);
        })
        .unwrap();

        let second = chrono::TimeDelta::seconds(1);
        type Change<'a> = &'a dyn Fn(&mut IncrementalConfig);
        let changes: [(&str, Change); 5] = [
            ("schemas", &|c| c.schemas = Some(vec!["other".to_string()])),
            ("--start-time", &|c| {
                c.time_range.start = start.map(|start| start + second)
            }),
            ("--chunk-time-window", &|c| {
                c.chunk_time_window = Some(Duration::from_secs(60))
            }),
            ("--format", &|c| c.format = Some(DataFormat::Csv)),
            ("earlier than the end of the last run", &|c| {
                c.time_range.end = Some(range_end - second)
            }),
        ];
        for (message, change) in changes {
            let error = check(change).unwrap_err();
            assert!(error.contains(message), "{message}: {error}");
        }
    }

    #[test]
    fn other_snapshots_are_rejected() {
        let mut packed = decode(&sample_manifest()).unwrap();
        packed.data_layout = Some(common_datasource::packed_snapshot::PACKED_LAYOUT.into());
        packed.chunks[0].status = crate::data::export_v2::manifest::ChunkStatus::Completed;
        let error = validate_config(&packed, &config()).unwrap_err();
        assert!(error.to_string().contains("packed layout"), "{error}");

        let plain = Manifest::new_for_export(
            "greptime".to_string(),
            vec!["public".to_string()],
            false,
            TimeRange::unbounded(),
            DataFormat::Parquet,
            None,
        )
        .unwrap();
        let error = validate_config(&plain, &config()).unwrap_err();
        assert!(error.to_string().contains("created without it"), "{error}");
    }

    #[test]
    fn plan_names_the_tables_by_reason() {
        let chunk = |id, hour, tables: Option<TablesBySchema>| PendingChunk {
            id,
            time_range: TimeRange::new(Some(at(hour, 0)), Some(at(hour + 1, 0))),
            replaces: Vec::new(),
            carry_over_from: None,
            tables,
            status: None,
            files: None,
        };
        let dirty = |table: &str, reason, min, max| DirtyRegion {
            schema: "public".to_string(),
            table: table.to_string(),
            reason,
            ranges: vec![DirtyRange {
                min: Some(min),
                max: Some(max),
            }],
        };
        let tables = Some(TablesBySchema::new());
        let run = PendingRun {
            range_end: at(4, 0),
            schema_id: 2,
            regions: BTreeMap::new(),
            dropped_columns: DroppedColumns::new(),
            chunks: vec![
                chunk(5, 0, tables.clone()),
                chunk(6, 1, tables.clone()),
                chunk(7, 3, None),
                chunk(8, 2, tables),
            ],
        };
        let changed = Replanned {
            chunks: [6, 8].into(),
            tables: ["public.mem".to_string()].into(),
        };
        let plan = describe_plan(
            &run,
            &[
                dirty("cpu", DirtyReason::Written, at(0, 10), at(1, 10)),
                dirty("disk", DirtyReason::Written, at(1, 0), at(1, 0)),
                dirty("cpu", DirtyReason::Written, at(0, 10), at(0, 20)),
                dirty("log", DirtyReason::AppendModeChanged, at(0, 0), at(1, 30)),
                // Only in the added range.
                dirty("new", DirtyReason::Written, at(3, 0), at(3, 10)),
            ],
            &changed,
        );
        assert_eq!(
            plan,
            "Planned run up to 2026-11-01T04:00:00Z:
  1 chunk(s) of the added range
  3 chunk(s) to export again
    late writes: 2 chunk(s), public.cpu, public.disk
    append_mode changed: 2 chunk(s), public.log
    changed definition: 2 chunk(s), public.mem"
        );
    }
}
