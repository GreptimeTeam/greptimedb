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
use crate::data::export_v2::data::table_file_name;
use crate::data::export_v2::detect::{DirtyReason, DirtyRegion, detect};
use crate::data::export_v2::error::{
    IncrementalUnsupportedSnafu, NotIncrementalSnafu, Result, ResumeConfigMismatchSnafu,
    TableChangesUnsupportedSnafu,
};
use crate::data::export_v2::extractor::SchemaExtractor;
use crate::data::export_v2::incremental::{
    DroppedColumns, IncrementalState, PendingChunk, PendingRun, publish,
};
use crate::data::export_v2::manifest::{
    DataFormat, INCREMENTAL_MANIFEST_VERSION, Manifest, TimeRange,
};
use crate::data::export_v2::pending::export_pending_chunks;
use crate::data::export_v2::plan::plan_run;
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
        if !exists || self.config.force {
            let mut manifest = self.new_manifest().await?;
            return self.start_run(&mut manifest, exists).await;
        }

        let mut manifest = self.storage.read_manifest().await?;
        validate_config(&manifest, &self.config)?;
        if manifest.pending_run().is_some() {
            self.resume_run(&mut manifest).await?;
        } else {
            self.delete_unused_dirs(&manifest).await?;
        }
        self.start_run(&mut manifest, false).await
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
    /// the plan is complete.
    async fn start_run(&self, manifest: &mut Manifest, replace_snapshot: bool) -> Result<()> {
        let range_end = self.range_end(manifest)?;
        let range = TimeRange::new(manifest.time_range.start, Some(range_end));
        let state = manifest.incremental.as_mut().context(NotIncrementalSnafu)?;
        // The definitions are read last, so they include every detected table.
        let detection = detect(&self.client, &manifest.schemas, &state.regions).await?;
        let source = SourceSchemas::read(&self.client, &manifest.schemas).await?;
        if let Some(published) = manifest.schema_id {
            SourceTables::load(
                self.storage.as_ref(),
                &manifest.catalog,
                &manifest.schemas,
                published,
            )
            .await?
            .check_changes(&source.tables)?;
        }
        let plan = plan_run(
            &range,
            Duration::from_secs(state.chunk_time_window_secs),
            &manifest.chunks,
            state.next_chunk_id,
            &detection.dirty,
        );
        println!(
            "{}",
            describe_plan(range_end, &plan.chunks, &detection.dirty)
        );

        let schema_id = manifest.schema_id.unwrap_or(0) + 1;
        state.next_chunk_id = plan.next_chunk_id;
        state.pending = Some(PendingRun {
            range_end,
            schema_id,
            regions: detection.regions,
            dropped_columns: state.dropped_columns.clone(),
            chunks: plan.chunks,
        });
        manifest.touch();

        if replace_snapshot {
            info!("Deleting existing snapshot (--force)");
            self.storage.delete_snapshot().await?;
        }
        source.write(self.storage.as_ref(), schema_id).await?;
        self.storage.write_manifest(manifest).await?;
        self.finish_run(manifest, &source.tables).await
    }

    /// Executes the rest of an interrupted run.
    async fn resume_run(&self, manifest: &mut Manifest) -> Result<()> {
        let state = manifest.incremental.as_mut().context(NotIncrementalSnafu)?;
        let Some(run) = &state.pending else {
            return Ok(());
        };
        println!(
            "Resuming the interrupted run up to {}: {} of {} chunk(s) left",
            format_time(run.range_end),
            run.chunks.len() - run.exported_count(),
            run.chunks.len()
        );
        let staged = SourceTables::load(
            self.storage.as_ref(),
            &manifest.catalog,
            &manifest.schemas,
            run.schema_id,
        )
        .await?;
        let source = SourceSchemas::read(&self.client, &manifest.schemas).await?;
        staged.check_changes(&source.tables)?;

        state.renew_pending_ids();
        manifest.touch();
        self.storage.write_manifest(manifest).await?;
        self.delete_unused_dirs(manifest).await?;
        self.finish_run(manifest, &staged).await
    }

    /// Exports the chunks of the pending run and publishes it. `staged` holds the
    /// definitions that were written for the run.
    async fn finish_run(&self, manifest: &mut Manifest, staged: &SourceTables) -> Result<()> {
        export_pending_chunks(
            self.storage.as_ref(),
            &self.client,
            manifest,
            staged,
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
        let Some(run) = manifest.pending_run() else {
            return Ok(());
        };

        // Tables can be created or altered while the chunks are exported.
        let source = SourceSchemas::read(&self.client, &manifest.schemas).await?;
        staged.check_changes(&source.tables)?;
        check_exported_tables(
            &run.chunks,
            &manifest.schemas,
            &source.tables,
            &self.config.snapshot_uri,
            manifest.format,
        )?;
        if source.tables.ddl != staged.ddl {
            source.write(self.storage.as_ref(), run.schema_id).await?;
        }

        let again = run.chunks.iter().filter(|c| c.tables.is_some()).count();
        let summary = format!(
            "Published the run up to {}: {} chunk(s) of the added range, {again} chunk(s) exported again",
            format_time(run.range_end),
            run.chunks.len() - again
        );
        publish(manifest);
        self.storage.write_manifest(manifest).await?;
        println!("{summary}");

        if let Err(error) = self.delete_unused_dirs(manifest).await {
            warn!(error; "Failed to delete replaced files, the next run deletes them");
        }
        Ok(())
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

/// Checks that every file of the chunks belongs to a table that import creates.
fn check_exported_tables(
    chunks: &[PendingChunk],
    schemas: &[String],
    tables: &SourceTables,
    snapshot_uri: &str,
    format: DataFormat,
) -> Result<()> {
    let mut unknown = BTreeSet::new();
    for schema in schemas {
        let known = tables
            .exported(schema)
            .into_iter()
            .map(|table| table_file_name(snapshot_uri, table, format))
            .collect::<Result<HashSet<_>>>()?;
        for chunk in chunks {
            let dir = data_dir_for_schema_chunk(schema, chunk.id);
            let names = chunk.files.iter().flatten();
            unknown.extend(
                names
                    .filter_map(|path| path.strip_prefix(&dir))
                    .filter(|name| !known.contains(*name))
                    .map(|name| format!("the table of {schema}/{name} was dropped or renamed")),
            );
        }
    }
    ensure!(
        unknown.is_empty(),
        TableChangesUnsupportedSnafu {
            changes: list_names(&unknown),
        }
    );
    Ok(())
}

/// Describes what a run is about to export and why.
fn describe_plan(
    range_end: DateTime<Utc>,
    chunks: &[PendingChunk],
    dirty: &[DirtyRegion],
) -> String {
    let again: Vec<_> = chunks.iter().filter(|c| c.tables.is_some()).collect();
    let mut plan = format!(
        "Planned run up to {}:\n  {} chunk(s) of the added range\n  {} chunk(s) to export again",
        format_time(range_end),
        chunks.len() - again.len(),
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
    use crate::data::export_v2::incremental::TablesBySchema;
    use crate::data::export_v2::incremental::tests::{decode, sample_manifest};
    use crate::data::export_v2::source_tables::tests::tables;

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
        let plan = describe_plan(
            at(4, 0),
            &[
                chunk(5, 0, tables.clone()),
                chunk(6, 1, tables),
                chunk(7, 3, None),
            ],
            &[
                dirty("cpu", DirtyReason::Written, at(0, 10), at(1, 10)),
                dirty("disk", DirtyReason::Written, at(1, 0), at(1, 0)),
                dirty("cpu", DirtyReason::Written, at(0, 10), at(0, 20)),
                dirty("log", DirtyReason::AppendModeChanged, at(0, 0), at(3, 0)),
                // Only in the added range.
                dirty("new", DirtyReason::Written, at(3, 0), at(3, 10)),
            ],
        );
        assert_eq!(
            plan,
            "Planned run up to 2026-11-01T04:00:00Z:
  1 chunk(s) of the added range
  2 chunk(s) to export again
    late writes: 2 chunk(s), public.cpu, public.disk
    append_mode changed: 2 chunk(s), public.log"
        );
    }

    #[test]
    fn exported_files_must_belong_to_a_table() {
        let tables = tables("CREATE TABLE cpu (ts TIMESTAMP TIME INDEX);");
        let check = |files: &[&str]| {
            let chunk = PendingChunk {
                id: 3,
                time_range: TimeRange::unbounded(),
                replaces: Vec::new(),
                carry_over_from: None,
                tables: None,
                status: None,
                files: Some(files.iter().map(ToString::to_string).collect()),
            };
            check_exported_tables(
                &[chunk],
                &["public".to_string()],
                &tables,
                "file:///tmp/snapshot",
                DataFormat::Parquet,
            )
        };
        check(&["data/public/3/cpu.parquet"]).unwrap();
        let error = check(&["data/public/3/cpu.parquet", "data/public/3/gone.parquet"])
            .unwrap_err()
            .to_string();
        assert!(error.contains("public/gone.parquet"), "{error}");
    }
}
