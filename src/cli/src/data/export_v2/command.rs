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

//! Export V2 CLI commands.

use std::collections::HashSet;
use std::fmt;
use std::io::{self, Write};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::SecondsFormat;
use clap::{Parser, Subcommand};
use common_catalog::consts::DEFAULT_CATALOG_NAME;
use common_error::ext::BoxedError;
use common_telemetry::{info, warn};
use serde_json::Value;
use snafu::{ResultExt, ensure};

use crate::Tool;
use crate::common::ObjectStoreConfig;
use crate::data::export_v2::coordinator::{ExportDataOptions, export_data};
use crate::data::export_v2::error::{
    ChunkTimeWindowRequiresBoundsSnafu, DatabaseSnafu, IncrementalFlagMissingSnafu, IoSnafu,
    ManifestVersionMismatchSnafu, MetricExportRequiresParquetSnafu, Result,
    ResumeConfigMismatchSnafu, SchemaOnlyArgsNotAllowedSnafu, SchemaOnlyModeMismatchSnafu,
    SchemaPathCollisionSnafu, SnapshotVerifyFailedSnafu, UnexpectedValueTypeSnafu,
};
use crate::data::export_v2::extractor::SchemaExtractor;
use crate::data::export_v2::manifest::{
    ChunkMeta, ChunkStatus, DataFormat, MANIFEST_FILE, MANIFEST_VERSION, Manifest, TimeRange,
};
use crate::data::export_v2::run::{IncrementalConfig, IncrementalExport};
use crate::data::export_v2::schema::{DDL_DIR, SCHEMA_DIR, SCHEMAS_FILE, SchemaSnapshot};
use crate::data::path::{
    data_dir_for_schema, data_dir_for_schema_chunk, ddl_path_for_schema, ddl_path_in,
    encode_path_segment,
};
use crate::data::progress::{ProgressMode, build_progress_reporter};
use crate::data::resolve_requested_schema;
use crate::data::schema_export::append_schema_ddl;
use crate::data::snapshot_storage::{
    OpenDalStorage, SnapshotStorage, parse_id, validate_snapshot_uri, validate_uri,
};
use crate::data::sql::escape_sql_literal;
use crate::database::{DatabaseClient, parse_proxy_opts};
use crate::error::InvalidArgumentsSnafu;

/// Export V2 commands.
#[derive(Debug, Subcommand)]
pub enum ExportV2Command {
    /// Create a new snapshot.
    Create(ExportCreateCommand),
    /// List snapshots under a parent location.
    List(ExportListCommand),
    /// Verify snapshot integrity.
    Verify(ExportVerifyCommand),
    /// Delete a snapshot and all data under it.
    Delete(ExportDeleteCommand),
}

impl ExportV2Command {
    pub async fn build(&self) -> std::result::Result<Box<dyn Tool>, BoxedError> {
        match self {
            ExportV2Command::Create(cmd) => cmd.build().await,
            ExportV2Command::List(cmd) => cmd.build().await,
            ExportV2Command::Verify(cmd) => cmd.build().await,
            ExportV2Command::Delete(cmd) => cmd.build().await,
        }
    }
}

/// List snapshots under a parent location.
#[derive(Debug, Parser)]
pub struct ExportListCommand {
    /// Parent storage location whose direct subdirectories are snapshots.
    #[clap(long)]
    location: String,

    /// Object store configuration for remote storage backends.
    #[clap(flatten)]
    storage: ObjectStoreConfig,
}

impl ExportListCommand {
    pub async fn build(&self) -> std::result::Result<Box<dyn Tool>, BoxedError> {
        validate_uri(&self.location).map_err(BoxedError::new)?;
        let storage = OpenDalStorage::from_parent_uri(&self.location, &self.storage)
            .map_err(BoxedError::new)?;

        Ok(Box::new(ExportList {
            location: self.location.clone(),
            storage,
        }))
    }
}

/// Export list tool implementation.
pub struct ExportList {
    location: String,
    storage: OpenDalStorage,
}

#[async_trait]
impl Tool for ExportList {
    async fn do_work(&self) -> std::result::Result<(), BoxedError> {
        self.run().await.map_err(BoxedError::new)
    }
}

impl ExportList {
    async fn run(&self) -> Result<()> {
        let result = scan_snapshots(&self.storage).await?;

        println!("Scanning: {}", self.location);
        if result.snapshots.is_empty() {
            println!("No snapshots found.");
        } else {
            print_snapshot_list(&result.snapshots, result.unreadable.len());
        }
        print_unreadable_warnings(&result.unreadable);

        Ok(())
    }
}

/// Verify snapshot integrity.
#[derive(Debug, Parser)]
pub struct ExportVerifyCommand {
    /// Snapshot storage location (e.g., s3://bucket/path, file:///tmp/backup).
    #[clap(long)]
    snapshot: String,

    /// Object store configuration for remote storage backends.
    #[clap(flatten)]
    storage: ObjectStoreConfig,
}

impl ExportVerifyCommand {
    pub async fn build(&self) -> std::result::Result<Box<dyn Tool>, BoxedError> {
        validate_uri(&self.snapshot).map_err(BoxedError::new)?;
        let storage =
            OpenDalStorage::from_uri(&self.snapshot, &self.storage).map_err(BoxedError::new)?;

        Ok(Box::new(ExportVerify {
            snapshot: self.snapshot.clone(),
            storage,
        }))
    }
}

/// Export verify tool implementation.
pub struct ExportVerify {
    snapshot: String,
    storage: OpenDalStorage,
}

#[async_trait]
impl Tool for ExportVerify {
    async fn do_work(&self) -> std::result::Result<(), BoxedError> {
        self.run().await.map_err(BoxedError::new)
    }
}

impl ExportVerify {
    async fn run(&self) -> Result<()> {
        let report = verify_snapshot(&self.storage).await?;
        print_verify_report(&self.snapshot, &report);

        if report.has_problems() {
            return SnapshotVerifyFailedSnafu {
                errors: report.error_count(),
                warnings: report.warning_count(),
            }
            .fail();
        }

        Ok(())
    }
}

/// Delete a snapshot and all data under it.
#[derive(Debug, Parser)]
pub struct ExportDeleteCommand {
    /// Snapshot storage location (e.g., s3://bucket/path, file:///tmp/backup).
    #[clap(long)]
    snapshot: String,

    /// Skip interactive confirmation.
    #[clap(long = "no-confirm", alias = "yes")]
    skip_confirmation: bool,

    /// Object store configuration for remote storage backends.
    #[clap(flatten)]
    storage: ObjectStoreConfig,
}

impl ExportDeleteCommand {
    pub async fn build(&self) -> std::result::Result<Box<dyn Tool>, BoxedError> {
        validate_snapshot_uri(&self.snapshot).map_err(BoxedError::new)?;
        let storage =
            OpenDalStorage::from_uri(&self.snapshot, &self.storage).map_err(BoxedError::new)?;

        Ok(Box::new(ExportDelete {
            snapshot: self.snapshot.clone(),
            skip_confirmation: self.skip_confirmation,
            storage,
        }))
    }
}

/// Export delete tool implementation.
pub struct ExportDelete {
    snapshot: String,
    skip_confirmation: bool,
    storage: OpenDalStorage,
}

#[async_trait]
impl Tool for ExportDelete {
    async fn do_work(&self) -> std::result::Result<(), BoxedError> {
        self.run().await.map_err(BoxedError::new)
    }
}

impl ExportDelete {
    async fn run(&self) -> Result<()> {
        self.run_with_confirmation(confirm_delete).await
    }

    async fn run_with_confirmation<F>(&self, confirm: F) -> Result<()>
    where
        F: FnOnce(&str) -> Result<bool>,
    {
        let manifest = self.storage.read_manifest().await?;
        print_delete_summary(&self.snapshot, &manifest);

        if !self.skip_confirmation && !confirm(&self.snapshot)? {
            println!("Deletion cancelled.");
            return Ok(());
        }

        println!("Deleting snapshot...");
        self.storage.delete_snapshot().await?;
        println!("Snapshot deleted successfully.");

        Ok(())
    }
}

/// Create a new snapshot.
#[derive(Debug, Parser)]
pub struct ExportCreateCommand {
    /// Server address to connect (e.g., 127.0.0.1:4000).
    #[clap(long)]
    addr: String,

    /// Target storage location (e.g., s3://bucket/path, file:///tmp/backup).
    #[clap(long)]
    to: String,

    /// Catalog name.
    #[clap(long, default_value = "greptime")]
    catalog: String,

    /// Schema list to export (default: all non-system schemas).
    /// Can be specified multiple times or comma-separated.
    #[clap(long, value_delimiter = ',')]
    schemas: Vec<String>,

    /// Export schema only, no data.
    #[clap(long)]
    schema_only: bool,

    /// Create a snapshot that later runs of the same command bring up to date
    /// (experimental).
    ///
    /// Each run extends the snapshot to --end-time and exports the chunks again that
    /// received data since the previous run. An interrupted run is finished by the
    /// next one. Do not run two exports to one snapshot at the same time.
    #[clap(long, conflicts_with_all = ["schema_only", "pack_metric_data"])]
    incremental: bool,

    /// Time range start (ISO 8601 format, e.g., 2024-01-01T00:00:00Z).
    /// Required to create an incremental snapshot.
    #[clap(long)]
    start_time: Option<String>,

    /// Time range end (ISO 8601 format, e.g., 2024-12-31T23:59:59Z).
    /// An incremental run ends at the current time by default.
    #[clap(long)]
    end_time: Option<String>,

    /// Chunk time window (e.g., 1h, 6h, 1d, 7d).
    /// Requires both --start-time and --end-time when specified, except with
    /// --incremental. Required to create an incremental snapshot.
    #[clap(long, value_parser = humantime::parse_duration)]
    chunk_time_window: Option<Duration>,

    /// Data format: parquet (default), csv, json.
    /// Later runs of an incremental export use the format of the snapshot.
    #[clap(long, value_enum)]
    format: Option<DataFormat>,

    /// Use shared Metric physical scans and packed objects (Parquet only).
    /// Resume uses the manifest layout and requires that previous export and storage
    /// writes have ended; an HTTP timeout does not establish this.
    #[clap(long)]
    pack_metric_data: bool,

    /// Delete existing snapshot and recreate.
    #[clap(long)]
    force: bool,

    /// Parallelism for COPY DATABASE execution (server-side, per schema per chunk).
    #[clap(long, default_value = "1")]
    parallelism: usize,

    /// Number of export chunks to run concurrently on the client (1..=64).
    #[clap(long, default_value = "1", value_parser = parse_chunk_parallelism)]
    chunk_parallelism: usize,

    /// Basic authentication (user:password).
    #[clap(long)]
    auth_basic: Option<String>,

    /// Request timeout.
    #[clap(long, value_parser = humantime::parse_duration)]
    timeout: Option<Duration>,

    /// Proxy server address.
    ///
    /// If set, it overrides the system proxy unless `--no-proxy` is specified.
    /// If neither `--proxy` nor `--no-proxy` is set, system proxy (env) may be used.
    #[clap(long)]
    proxy: Option<String>,

    /// Disable all proxy usage (ignores `--proxy` and system proxy).
    ///
    /// When set and `--proxy` is not provided, this explicitly disables system proxy.
    #[clap(long)]
    no_proxy: bool,

    /// Progress reporting mode.
    #[clap(long, value_enum, default_value_t = ProgressMode::Auto)]
    progress: ProgressMode,

    /// Object store configuration for remote storage backends.
    #[clap(flatten)]
    storage: ObjectStoreConfig,
}

impl ExportCreateCommand {
    pub async fn build(&self) -> std::result::Result<Box<dyn Tool>, BoxedError> {
        // Validate URI format
        validate_uri(&self.to).map_err(BoxedError::new)?;

        let time_range = TimeRange::parse(self.start_time.as_deref(), self.end_time.as_deref())
            .map_err(BoxedError::new)?;
        if self.incremental {
            return self.build_incremental(time_range);
        }
        let format = self.format.unwrap_or_default();
        if self.pack_metric_data && time_range.is_bounded() && time_range.start == time_range.end {
            return InvalidArgumentsSnafu {
                msg: "Packed export requires --start-time to be earlier than --end-time",
            }
            .fail()
            .map_err(BoxedError::new);
        }
        if self.chunk_time_window.is_some() && !time_range.is_bounded() {
            return ChunkTimeWindowRequiresBoundsSnafu
                .fail()
                .map_err(BoxedError::new);
        }
        if self.schema_only {
            let mut invalid_args = Vec::new();
            if self.start_time.is_some() {
                invalid_args.push("--start-time");
            }
            if self.end_time.is_some() {
                invalid_args.push("--end-time");
            }
            if self.chunk_time_window.is_some() {
                invalid_args.push("--chunk-time-window");
            }
            if format != DataFormat::Parquet {
                invalid_args.push("--format");
            }
            if self.parallelism != 1 {
                invalid_args.push("--parallelism");
            }
            if self.chunk_parallelism != 1 {
                invalid_args.push("--chunk-parallelism");
            }
            if !invalid_args.is_empty() {
                return SchemaOnlyArgsNotAllowedSnafu {
                    args: invalid_args.join(", "),
                }
                .fail()
                .map_err(BoxedError::new);
            }
        }

        let database_client = self.database_client()?;

        // The filesystem storage constructor can create the snapshot root.
        if self.pack_metric_data {
            require_metric_export_format(format).map_err(BoxedError::new)?;
            if !self.schema_only {
                database_client
                    .require_packed_export()
                    .await
                    .context(DatabaseSnafu)
                    .map_err(BoxedError::new)?;
            }
        }
        let storage = OpenDalStorage::from_uri(&self.to, &self.storage).map_err(BoxedError::new)?;

        Ok(Box::new(ExportCreate {
            config: ExportConfig {
                catalog: self.catalog.clone(),
                schemas: self.schema_selection(),
                schema_only: self.schema_only,
                format,
                packed: self.pack_metric_data,
                force: self.force,
                time_range,
                chunk_time_window: self.chunk_time_window,
                parallelism: self.parallelism,
                chunk_parallelism: self.chunk_parallelism,
                progress: self.progress,
                snapshot_uri: self.to.clone(),
                storage_config: self.storage.clone(),
            },
            storage: Box::new(storage),
            database_client,
        }))
    }

    fn build_incremental(
        &self,
        time_range: TimeRange,
    ) -> std::result::Result<Box<dyn Tool>, BoxedError> {
        self.validate_incremental().map_err(BoxedError::new)?;
        let client = self.database_client()?;
        let storage = OpenDalStorage::from_uri(&self.to, &self.storage).map_err(BoxedError::new)?;
        Ok(Box::new(IncrementalExport {
            config: IncrementalConfig {
                schemas: self.schema_selection(),
                time_range,
                chunk_time_window: self.chunk_time_window,
                format: self.format,
                force: self.force,
                parallelism: self.parallelism,
                chunk_parallelism: self.chunk_parallelism,
                progress: self.progress,
                snapshot_uri: self.to.clone(),
                storage_config: self.storage.clone(),
            },
            storage: Box::new(storage),
            client,
        }))
    }

    fn validate_incremental(&self) -> crate::error::Result<()> {
        // Only this catalog has the system tables that list regions and files.
        ensure!(
            self.catalog == DEFAULT_CATALOG_NAME,
            InvalidArgumentsSnafu {
                msg: "--incremental requires the default catalog",
            }
        );
        ensure!(
            self.chunk_time_window
                .is_none_or(|window| !window.is_zero() && window.subsec_nanos() == 0),
            InvalidArgumentsSnafu {
                msg: "--incremental requires a --chunk-time-window of whole seconds",
            }
        );
        Ok(())
    }

    /// Returns the requested schemas, or `None` for all of them.
    fn schema_selection(&self) -> Option<Vec<String>> {
        (!self.schemas.is_empty()).then(|| self.schemas.clone())
    }

    fn database_client(&self) -> std::result::Result<DatabaseClient, BoxedError> {
        let proxy = parse_proxy_opts(self.proxy.clone(), self.no_proxy)?;
        Ok(DatabaseClient::new(
            self.addr.clone(),
            self.catalog.clone(),
            self.auth_basic.clone(),
            self.timeout.unwrap_or(Duration::from_secs(60)),
            proxy,
            self.no_proxy,
        ))
    }
}

/// Export tool implementation.
pub struct ExportCreate {
    config: ExportConfig,
    storage: Box<dyn SnapshotStorage>,
    database_client: DatabaseClient,
}

struct ExportConfig {
    catalog: String,
    schemas: Option<Vec<String>>,
    schema_only: bool,
    format: DataFormat,
    packed: bool,
    force: bool,
    time_range: TimeRange,
    chunk_time_window: Option<Duration>,
    parallelism: usize,
    chunk_parallelism: usize,
    progress: ProgressMode,
    snapshot_uri: String,
    storage_config: ObjectStoreConfig,
}

fn parse_chunk_parallelism(value: &str) -> std::result::Result<usize, String> {
    let parallelism = value
        .parse::<usize>()
        .map_err(|_| "chunk parallelism must be an integer between 1 and 64".to_string())?;
    if (1..=64).contains(&parallelism) {
        Ok(parallelism)
    } else {
        Err("chunk parallelism must be between 1 and 64".to_string())
    }
}

#[async_trait]
impl Tool for ExportCreate {
    async fn do_work(&self) -> std::result::Result<(), BoxedError> {
        self.run().await.map_err(BoxedError::new)
    }
}

/// Wall time of each export phase, for one line at the end of the export.
struct PhaseTimer {
    started: Instant,
    last: Instant,
    phases: Vec<(String, Duration)>,
}

impl PhaseTimer {
    fn new() -> Self {
        let now = Instant::now();
        Self {
            started: now,
            last: now,
            phases: Vec::new(),
        }
    }

    /// Records the time since the previous phase ended as phase `name`.
    fn record(&mut self, name: impl Into<String>) {
        let now = Instant::now();
        self.phases.push((name.into(), now - self.last));
        self.last = now;
    }
}

impl fmt::Display for PhaseTimer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:.2?}", self.started.elapsed())?;
        for (idx, (name, elapsed)) in self.phases.iter().enumerate() {
            let separator = if idx == 0 { ": " } else { ", " };
            write!(f, "{separator}{name} {elapsed:.2?}")?;
        }
        Ok(())
    }
}

impl ExportCreate {
    async fn run(&self) -> Result<()> {
        let mut timer = PhaseTimer::new();
        // 1. Check if snapshot exists
        let exists = self.storage.exists().await?;

        if exists && !self.config.force {
            // Resume mode - read existing manifest
            let mut manifest = self.storage.read_manifest().await?;

            // Check version compatibility
            if manifest.validate_layout().is_err() {
                return ManifestVersionMismatchSnafu {
                    expected: MANIFEST_VERSION,
                    found: manifest.version,
                }
                .fail();
            }
            if manifest.is_incremental() {
                return IncrementalFlagMissingSnafu.fail();
            }

            validate_resume_config(&manifest, &self.config)?;
            if manifest.is_packed() {
                require_metric_export_format(manifest.format)?;
                self.database_client
                    .require_packed_export()
                    .await
                    .context(DatabaseSnafu)?;
            }

            info!(
                "Resuming existing snapshot: {} (completed: {}/{} chunks)",
                manifest.snapshot_id,
                manifest.completed_count(),
                manifest.chunks.len()
            );

            if manifest.is_complete() {
                info!("Snapshot is already complete");
                return Ok(());
            }

            if manifest.schema_only {
                return Ok(());
            }

            // A snapshot created before this check may already hold colliding
            // schemas; refuse to keep writing into their shared directories.
            ensure_distinct_export_paths(&manifest.schemas)?;
            timer.record("resume checks");

            let progress = build_progress_reporter(self.config.progress);
            export_data(
                self.storage.as_ref(),
                &self.database_client,
                &mut manifest,
                ExportDataOptions {
                    snapshot_uri: &self.config.snapshot_uri,
                    storage_config: &self.config.storage_config,
                    parallelism: self.config.parallelism,
                    chunk_parallelism: self.config.chunk_parallelism,
                    resume: true,
                },
                progress.as_ref(),
            )
            .await?;
            timer.record("data export");
            info!("Export resume finished in {timer}");
            return Ok(());
        }

        // 2. Resolve the schema selection and reject colliding export paths before
        // `--force` discards the snapshot that is there now.
        let extractor = SchemaExtractor::new(&self.database_client, &self.config.catalog);
        let schema_snapshot = extractor.extract(self.config.schemas.as_deref()).await?;
        let schema_names: Vec<String> = schema_snapshot
            .schemas
            .iter()
            .map(|schema| schema.name.clone())
            .collect();
        ensure_distinct_export_paths(&schema_names)?;
        timer.record("schema extraction");

        if exists {
            info!("Deleting existing snapshot (--force)");
            self.storage.delete_snapshot().await?;
            timer.record("existing snapshot deletion");
        }

        self.create_snapshot(schema_snapshot, &mut timer).await?;
        info!("Export finished in {timer}");
        Ok(())
    }

    /// Writes the snapshot artifacts for the extracted schemas.
    ///
    /// Path collisions are rejected before the first write, so a rejected export
    /// leaves no partial output behind.
    async fn create_snapshot(
        &self,
        schema_snapshot: SchemaSnapshot,
        timer: &mut PhaseTimer,
    ) -> Result<()> {
        let schema_names: Vec<String> = schema_snapshot
            .schemas
            .iter()
            .map(|s| s.name.clone())
            .collect();
        ensure_distinct_export_paths(&schema_names)?;
        info!("Exporting schemas: {:?}", schema_names);

        // 3. Create manifest
        let mut manifest = Manifest::new_for_export(
            self.config.catalog.clone(),
            schema_names.clone(),
            self.config.schema_only,
            self.config.time_range.clone(),
            self.config.format,
            self.config.chunk_time_window,
        )?;

        if self.config.packed && !self.config.schema_only {
            manifest.version = 2;
            manifest.data_layout = Some(common_datasource::packed_snapshot::PACKED_LAYOUT.into());
        }
        if manifest.is_packed() {
            for chunk in &manifest.chunks {
                self.storage
                    .prepare_export_chunk(&schema_names, chunk.id, false, manifest.is_packed())
                    .await?;
            }
            timer.record("chunk preparation");
        }

        // 4. Write schema files
        self.storage
            .write_schema(SCHEMA_DIR, &schema_snapshot)
            .await?;
        info!("Exported {} schemas", schema_snapshot.schemas.len());

        // 5. Export DDL files for import recovery.
        let mut sorted_schemas = schema_names;
        sorted_schemas.sort();
        for schema in sorted_schemas {
            let ddl =
                build_schema_ddl(&self.database_client, &self.config.catalog, &schema).await?;
            let ddl_path = ddl_path_for_schema(&schema);
            self.storage.write_text(&ddl_path, &ddl).await?;
            info!("Exported DDL for schema {} to {}", schema, ddl_path);
        }
        timer.record(format!(
            "schema and DDL export ({} schemas)",
            schema_snapshot.schemas.len()
        ));

        // 6. Write manifest after schema artifacts and before any data export.
        //
        // The manifest is the snapshot commit point: only write it after the schema
        // index and all DDL files are durable, so a crash cannot leave a "valid"
        // snapshot that is missing required schema artifacts. For full exports we
        // still need the manifest before data copy starts, because chunk resume is
        // tracked by updating this manifest in place.
        self.storage.write_manifest(&manifest).await?;
        timer.record("manifest write");
        info!("Snapshot created: {}", manifest.snapshot_id);

        if !self.config.schema_only {
            let progress = build_progress_reporter(self.config.progress);
            export_data(
                self.storage.as_ref(),
                &self.database_client,
                &mut manifest,
                ExportDataOptions {
                    snapshot_uri: &self.config.snapshot_uri,
                    storage_config: &self.config.storage_config,
                    parallelism: self.config.parallelism,
                    chunk_parallelism: self.config.chunk_parallelism,
                    resume: false,
                },
                progress.as_ref(),
            )
            .await?;
            timer.record("data export");
        }

        Ok(())
    }
}

/// Returns the DDL of a schema in the order that import runs it.
pub(crate) async fn build_schema_ddl(
    client: &DatabaseClient,
    catalog: &str,
    schema: &str,
) -> Result<String> {
    let (mut physical_tables, mut tables, mut views) =
        get_schema_objects(client, catalog, schema).await?;
    physical_tables.sort();
    tables.sort();
    views.sort();
    let objects = std::iter::once(("DATABASE", None))
        .chain(
            physical_tables
                .iter()
                .chain(&tables)
                .map(|table| ("TABLE", Some(table.as_str()))),
        )
        .chain(views.iter().map(|view| ("VIEW", Some(view.as_str()))));
    let mut ddl = format!("-- Schema: {schema}\n");
    append_schema_ddl(client, catalog, schema, objects, &mut ddl)
        .await
        .context(DatabaseSnafu)?;
    ddl.push('\n');
    Ok(ddl)
}

async fn get_schema_objects(
    client: &DatabaseClient,
    catalog: &str,
    schema: &str,
) -> Result<(Vec<String>, Vec<String>, Vec<String>)> {
    let physical_tables = get_metric_physical_tables(client, catalog, schema).await?;
    let physical_set: HashSet<&str> = physical_tables.iter().map(String::as_str).collect();
    let sql = format!(
        "SELECT table_name, table_type FROM information_schema.tables \
         WHERE table_catalog = '{}' AND table_schema = '{}' \
         AND (table_type = 'BASE TABLE' OR table_type = 'VIEW')",
        escape_sql_literal(catalog),
        escape_sql_literal(schema)
    );
    let records: Option<Vec<Vec<Value>>> =
        client.sql_in_public(&sql).await.context(DatabaseSnafu)?;

    let mut tables = Vec::new();
    let mut views = Vec::new();
    if let Some(rows) = records {
        for row in rows {
            let name = match row.first() {
                Some(Value::String(name)) => name.clone(),
                _ => return UnexpectedValueTypeSnafu.fail(),
            };
            let table_type = match row.get(1) {
                Some(Value::String(table_type)) => table_type.as_str(),
                _ => return UnexpectedValueTypeSnafu.fail(),
            };
            if !physical_set.contains(name.as_str()) {
                if table_type == "VIEW" {
                    views.push(name);
                } else {
                    tables.push(name);
                }
            }
        }
    }

    Ok((physical_tables, tables, views))
}

/// Returns the names of the Metric physical tables of a schema.
pub(crate) async fn get_metric_physical_tables(
    client: &DatabaseClient,
    catalog: &str,
    schema: &str,
) -> Result<Vec<String>> {
    let sql = format!(
        "SELECT DISTINCT table_name FROM information_schema.columns \
         WHERE table_catalog = '{}' AND table_schema = '{}' AND column_name = '__tsid'",
        escape_sql_literal(catalog),
        escape_sql_literal(schema)
    );
    let records: Option<Vec<Vec<Value>>> =
        client.sql_in_public(&sql).await.context(DatabaseSnafu)?;

    let mut tables = HashSet::new();
    if let Some(rows) = records {
        for row in rows {
            let name = match row.first() {
                Some(Value::String(name)) => name.clone(),
                _ => return UnexpectedValueTypeSnafu.fail(),
            };
            tables.insert(name);
        }
    }

    Ok(tables.into_iter().collect())
}

fn require_metric_export_format(format: DataFormat) -> Result<()> {
    if format != DataFormat::Parquet {
        return MetricExportRequiresParquetSnafu.fail();
    }
    Ok(())
}

/// Rejects two distinct schemas whose export paths differ only by ASCII case.
///
/// Every per-schema export path embeds `encode_path_segment(schema)` verbatim, so
/// `Prod` and `prod` own the same DDL file and data directories on the
/// case-insensitive filesystems of macOS and Windows.
pub(crate) fn ensure_distinct_export_paths(schemas: &[String]) -> Result<()> {
    let mut collisions = Vec::new();
    for (index, schema) in schemas.iter().enumerate() {
        let segment = encode_path_segment(schema);
        for other in &schemas[index + 1..] {
            if segment.eq_ignore_ascii_case(&encode_path_segment(other)) {
                collisions.push(format!(
                    "'{}' and '{}' both write '{}' and 'data/{}/<chunk>/'",
                    schema,
                    other,
                    ddl_path_for_schema(schema).to_ascii_lowercase(),
                    segment.to_ascii_lowercase(),
                ));
            }
        }
    }

    if collisions.is_empty() {
        return Ok(());
    }
    SchemaPathCollisionSnafu {
        details: format!(
            "{} on a case-insensitive filesystem; export these schemas separately",
            collisions.join("; ")
        ),
    }
    .fail()
}

fn validate_resume_config(manifest: &Manifest, config: &ExportConfig) -> Result<()> {
    if config.packed && !manifest.schema_only && !manifest.is_packed() {
        return ResumeConfigMismatchSnafu {
            field: "data_layout",
            existing: "standalone".to_string(),
            requested: "packed".to_string(),
        }
        .fail();
    }
    if manifest.schema_only != config.schema_only {
        return SchemaOnlyModeMismatchSnafu {
            existing_schema_only: manifest.schema_only,
            requested_schema_only: config.schema_only,
        }
        .fail();
    }

    if manifest.catalog != config.catalog {
        return ResumeConfigMismatchSnafu {
            field: "catalog",
            existing: manifest.catalog.clone(),
            requested: config.catalog.clone(),
        }
        .fail();
    }

    // If no schema filter is provided on resume, inherit the existing snapshot
    // selection instead of reinterpreting the request as "all schemas". A filter
    // is compared by schema identity, not by the spelling the user typed.
    if let Some(requested_schemas) = &config.schemas
        && !resolve_schema_selection(&manifest.schemas, requested_schemas)
            .is_ok_and(|resolved| schema_selection_matches(&manifest.schemas, &resolved))
    {
        return ResumeConfigMismatchSnafu {
            field: "schemas",
            existing: format_schema_selection(&manifest.schemas),
            requested: format_schema_selection(requested_schemas),
        }
        .fail();
    }

    if manifest.time_range != config.time_range {
        return ResumeConfigMismatchSnafu {
            field: "time_range",
            existing: format!("{:?}", manifest.time_range),
            requested: format!("{:?}", config.time_range),
        }
        .fail();
    }

    if manifest.format != config.format {
        return ResumeConfigMismatchSnafu {
            field: "format",
            existing: manifest.format.to_string(),
            requested: config.format.to_string(),
        }
        .fail();
    }

    let expected_plan = Manifest::new_for_export(
        manifest.catalog.clone(),
        manifest.schemas.clone(),
        config.schema_only,
        config.time_range.clone(),
        config.format,
        config.chunk_time_window,
    )?;
    if !chunk_plan_matches(manifest, &expected_plan) {
        return ResumeConfigMismatchSnafu {
            field: "chunk plan",
            existing: format_chunk_plan(&manifest.chunks),
            requested: format_chunk_plan(&expected_plan.chunks),
        }
        .fail();
    }

    if let Some(warning) = packed_layout_warning(manifest, config) {
        warn!("{warning}");
    }
    Ok(())
}

/// Warns that a resume cannot switch a packed snapshot to the standalone layout.
fn packed_layout_warning(manifest: &Manifest, config: &ExportConfig) -> Option<String> {
    (manifest.is_packed() && !manifest.schema_only && !config.packed).then(|| {
        format!(
            "Resuming snapshot {} keeps its packed data layout although --pack-metric-data is not set. \
             To export standalone files, use a new --to directory, or --force to recreate the snapshot.",
            manifest.snapshot_id
        )
    })
}

/// Maps requested spellings onto the names the snapshot stores: an exact name
/// wins, otherwise a unique case-insensitive match is accepted.
pub(crate) fn resolve_schema_selection(
    existing: &[String],
    requested: &[String],
) -> std::result::Result<Vec<String>, Vec<String>> {
    let mut resolved = Vec::new();
    let mut seen = HashSet::new();

    for schema in requested {
        let (name, legacy_warning) =
            resolve_requested_schema(schema, existing, |stored, typed| {
                stored.eq_ignore_ascii_case(typed)
            })?;
        if let Some(warning) = legacy_warning {
            warn!("{warning}");
        }
        if seen.insert(name.clone()) {
            resolved.push(name.clone());
        }
    }

    Ok(resolved)
}

/// Returns whether two selections name the same schemas.
pub(crate) fn schema_selection_matches(existing: &[String], requested: &[String]) -> bool {
    canonical_schema_selection(existing) == canonical_schema_selection(requested)
}

fn canonical_schema_selection(schemas: &[String]) -> Vec<String> {
    let mut canonicalized = Vec::new();
    let mut seen = HashSet::new();

    for schema in schemas {
        if seen.insert(schema.clone()) {
            canonicalized.push(schema.clone());
        }
    }

    canonicalized.sort();
    canonicalized
}

/// Formats a schema selection for messages.
pub(crate) fn format_schema_selection(schemas: &[String]) -> String {
    format!("[{}]", schemas.join(", "))
}

fn chunk_plan_matches(existing: &Manifest, expected: &Manifest) -> bool {
    existing.chunks.len() == expected.chunks.len()
        && existing
            .chunks
            .iter()
            .zip(&expected.chunks)
            .all(|(left, right)| left.id == right.id && left.time_range == right.time_range)
}

fn format_chunk_plan(chunks: &[ChunkMeta]) -> String {
    let items = chunks
        .iter()
        .map(|chunk| format!("#{}:{:?}", chunk.id, chunk.time_range))
        .collect::<Vec<_>>();
    format!("[{}]", items.join(", "))
}

#[derive(Debug)]
struct SnapshotListEntry {
    path: String,
    manifest: Manifest,
}

#[derive(Debug, Default)]
struct SnapshotScanResult {
    snapshots: Vec<SnapshotListEntry>,
    unreadable: Vec<String>,
}

async fn scan_snapshots(storage: &OpenDalStorage) -> Result<SnapshotScanResult> {
    let mut result = SnapshotScanResult::default();
    for dir in storage.list_direct_child_dirs().await? {
        let manifest_path = format!("{}/{}", dir.trim_matches('/'), MANIFEST_FILE);
        let Some(data) = storage.read_file_if_exists(&manifest_path).await? else {
            continue;
        };

        match Manifest::from_json(&data) {
            Ok(manifest) => result.snapshots.push(SnapshotListEntry {
                path: format!("{}/", dir.trim_matches('/')),
                manifest,
            }),
            Err(_) => result
                .unreadable
                .push(format!("{}/", dir.trim_matches('/'))),
        }
    }

    result
        .snapshots
        .sort_by_key(|entry| std::cmp::Reverse(entry.manifest.created_at));
    result.unreadable.sort();
    Ok(result)
}

fn print_snapshot_list(snapshots: &[SnapshotListEntry], unreadable_count: usize) {
    if unreadable_count == 0 {
        println!("Found {} snapshots:", snapshots.len());
    } else {
        println!(
            "Found {} snapshots ({} {} skipped: unreadable manifest):",
            snapshots.len(),
            unreadable_count,
            directory_word(unreadable_count)
        );
    }
    println!();
    println!(
        "  {:<24}  {:<36}  {:<19}  {:<9}  {:<7}  {:<6}  Status",
        "Path", "ID", "Created", "Catalog", "Schemas", "Chunks"
    );
    println!(
        "  {:<24}  {:<36}  {:<19}  {:<9}  {:<7}  {:<6}  {:<10}",
        "-".repeat(24),
        "-".repeat(36),
        "-".repeat(19),
        "-".repeat(9),
        "-".repeat(7),
        "-".repeat(6),
        "-".repeat(10)
    );
    for entry in snapshots {
        let manifest = &entry.manifest;
        println!(
            "  {:<24}  {:<36}  {:<19}  {:<9}  {:<7}  {:<6}  {}",
            entry.path,
            manifest.snapshot_id,
            manifest.created_at.format("%Y-%m-%d %H:%M:%S"),
            manifest.catalog,
            manifest.schemas.len(),
            format_list_chunks(manifest),
            snapshot_status(manifest)
        );
    }
}

fn print_unreadable_warnings(unreadable: &[String]) {
    if unreadable.is_empty() {
        return;
    }

    println!();
    println!(
        "Warning: {} {} had corrupt/unreadable manifest.json:",
        unreadable.len(),
        directory_word(unreadable.len())
    );
    for path in unreadable {
        println!("  - {}", path);
    }
}

fn directory_word(count: usize) -> &'static str {
    if count == 1 {
        "directory"
    } else {
        "directories"
    }
}

fn snapshot_status(manifest: &Manifest) -> &'static str {
    if manifest.validate_layout().is_err() {
        "unsupported"
    } else if manifest.schema_only {
        "schema-only"
    } else if manifest.is_complete() {
        if manifest.pending_run().is_some() {
            "complete, run pending"
        } else {
            "complete"
        }
    } else {
        "incomplete"
    }
}

fn format_list_chunks(manifest: &Manifest) -> String {
    let total = manifest.chunks.len();
    if total == 0 {
        return "0".to_string();
    }

    format!(
        "{}/{}",
        manifest.completed_count() + manifest.skipped_count(),
        total
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VerifySeverity {
    Error,
    Warn,
}

impl VerifySeverity {
    fn as_str(self) -> &'static str {
        match self {
            VerifySeverity::Error => "ERROR",
            VerifySeverity::Warn => "WARN",
        }
    }
}

#[derive(Debug)]
struct VerifyProblem {
    severity: VerifySeverity,
    message: String,
}

#[derive(Debug, Default)]
struct VerifyChunkSummary {
    total: usize,
    completed: usize,
    skipped: usize,
    pending: usize,
    in_progress: usize,
    failed: usize,
}

#[derive(Debug)]
struct VerifyReport {
    manifest: Manifest,
    schema_index_exists: bool,
    ddl_file_count: usize,
    chunk_summary: VerifyChunkSummary,
    data_files_total: usize,
    data_files_verified: usize,
    /// Files in chunk directories that no run uses anymore.
    leftover_files: usize,
    problems: Vec<VerifyProblem>,
}

impl VerifyReport {
    fn error_count(&self) -> usize {
        self.problems
            .iter()
            .filter(|problem| problem.severity == VerifySeverity::Error)
            .count()
    }

    fn warning_count(&self) -> usize {
        self.problems
            .iter()
            .filter(|problem| problem.severity == VerifySeverity::Warn)
            .count()
    }

    fn has_problems(&self) -> bool {
        !self.problems.is_empty()
    }

    fn push_error(&mut self, message: impl Into<String>) {
        self.problems.push(VerifyProblem {
            severity: VerifySeverity::Error,
            message: message.into(),
        });
    }

    fn push_warn(&mut self, message: impl Into<String>) {
        self.problems.push(VerifyProblem {
            severity: VerifySeverity::Warn,
            message: message.into(),
        });
    }
}

async fn verify_snapshot(storage: &OpenDalStorage) -> Result<VerifyReport> {
    let manifest = storage.read_manifest().await?;
    let Some(schema_dir) = manifest.schema_dir() else {
        return Ok(verify_unpublished_snapshot(manifest));
    };
    let schema_index_path = format!("{}/{}", schema_dir, SCHEMAS_FILE);
    let ddl_prefix = format!("{}/{}/", schema_dir, DDL_DIR);
    let schema_index_exists = storage.file_exists(&schema_index_path).await?;
    let ddl_files: HashSet<_> = storage
        .list_files_recursive(&ddl_prefix)
        .await?
        .into_iter()
        .collect();
    let ddl_file_count = ddl_files
        .iter()
        .filter(|path| path.ends_with(".sql"))
        .count();

    let mut report = VerifyReport {
        manifest,
        schema_index_exists,
        ddl_file_count,
        chunk_summary: VerifyChunkSummary::default(),
        data_files_total: 0,
        data_files_verified: 0,
        leftover_files: 0,
        problems: Vec::new(),
    };

    if let Err(reason) = report.manifest.validate_layout() {
        report.push_error(reason);
    } else if report.manifest.is_packed()
        && let Err(error) = crate::data::import_v2::packed::validate_snapshot(
            storage,
            &report.manifest,
            &report.manifest.schemas,
        )
        .await
    {
        report.push_error(error.to_string());
    }

    if !report.schema_index_exists {
        report.push_warn(format!("Missing schema index '{}'", schema_index_path));
    }

    for schema in &report.manifest.schemas {
        let ddl_path = ddl_path_in(&schema_dir, schema);
        if !ddl_files.contains(ddl_path.as_str()) {
            report.problems.push(VerifyProblem {
                severity: VerifySeverity::Error,
                message: format!("Schema '{}': missing DDL file '{}'", schema, ddl_path),
            });
        }
    }

    report.chunk_summary = summarize_chunks(&report.manifest);
    if report.manifest.schema_only {
        let chunk_count = report.manifest.chunks.len();
        if chunk_count > 0 {
            report.push_error(format!(
                "Schema-only snapshot should not contain data chunks (found {})",
                chunk_count
            ));
        }
        let mut first_data_file: Option<String> = None;
        storage
            .for_each_file_recursive("data/", |path, _| {
                let should_update = match &first_data_file {
                    Some(current) => path.as_str() < current.as_str(),
                    None => true,
                };
                if should_update {
                    first_data_file = Some(path);
                }
                Ok(())
            })
            .await?;
        if let Some(path) = first_data_file {
            report.push_error(format!(
                "Schema-only snapshot should not contain data files (found '{}')",
                path
            ));
        }
    } else if report.manifest.chunks.is_empty() {
        report.push_error("Full snapshot should contain at least one data chunk");
    } else {
        verify_chunks_and_data_files(storage, &mut report).await?;
    }

    Ok(report)
}

/// Reports an incremental snapshot whose first run is not published: there is no
/// state to check against the storage yet.
fn verify_unpublished_snapshot(manifest: Manifest) -> VerifyReport {
    let layout = manifest.validate_layout();
    let mut report = VerifyReport {
        chunk_summary: summarize_chunks(&manifest),
        manifest,
        schema_index_exists: false,
        ddl_file_count: 0,
        data_files_total: 0,
        data_files_verified: 0,
        leftover_files: 0,
        problems: Vec::new(),
    };
    if let Err(reason) = layout {
        report.push_error(reason);
    }
    report.push_error("No run has been published; the snapshot cannot be imported");
    report
}

fn summarize_chunks(manifest: &Manifest) -> VerifyChunkSummary {
    VerifyChunkSummary {
        total: manifest.chunks.len(),
        completed: manifest.completed_count(),
        skipped: manifest.skipped_count(),
        pending: manifest.pending_count(),
        in_progress: manifest.in_progress_count(),
        failed: manifest.failed_count(),
    }
}

/// A data file declared by a completed chunk that is expected to exist in storage.
#[derive(Debug)]
struct ChunkFile {
    chunk_id: u32,
    path: String,
}

/// Expected snapshot contents derived purely from the manifest (no object-store IO).
///
/// Separating planning from scanning makes it obvious which problems come from
/// the manifest alone and which require comparing against actual storage.
#[derive(Debug, Default)]
struct VerifyPlan {
    /// Valid data files declared by completed chunks; each must exist in storage.
    files_to_check: Vec<ChunkFile>,
    /// All syntactically-safe data paths declared by any chunk, regardless of
    /// status. Used as the orphan-detection baseline so a listed-but-invalid
    /// file is not also reported as unexpected.
    claimed_data_files: HashSet<String>,
    /// Chunk directories of a pending run, whose files are not checked.
    pending_dirs: HashSet<String>,
    /// Total data-file references in completed chunks (valid + invalid).
    data_files_total: usize,
    /// Problems detectable from the manifest alone.
    problems: Vec<VerifyProblem>,
}

/// Data-file scan result. Claimed files are kept only when they are relevant to
/// manifest verification; unexpected files are kept separately for reporting.
#[derive(Debug)]
struct VerifyDataScan {
    existing_claimed_data_files: HashSet<String>,
    leftover_files: usize,
    unexpected_data_files: Vec<String>,
}

/// Result of reconciling the manifest plan against the storage scan.
#[derive(Debug, Default)]
struct VerifyOutcome {
    data_files_total: usize,
    data_files_verified: usize,
    problems: Vec<VerifyProblem>,
}

async fn verify_chunks_and_data_files(
    storage: &OpenDalStorage,
    report: &mut VerifyReport,
) -> Result<()> {
    let plan = build_verify_plan(&report.manifest);
    let scan = scan_data_files(storage, &report.manifest, &plan).await?;
    report.leftover_files = scan.leftover_files;
    let outcome = reconcile_plan_with_scan(plan, scan);

    report.data_files_total = outcome.data_files_total;
    report.data_files_verified = outcome.data_files_verified;
    report.problems.extend(outcome.problems);

    Ok(())
}

/// Builds the expected-state plan from the manifest. Pure; performs no IO.
fn build_verify_plan(manifest: &Manifest) -> VerifyPlan {
    let mut plan = VerifyPlan {
        pending_dirs: pending_chunk_dirs(manifest),
        ..Default::default()
    };
    let mut seen_chunk_ids = HashSet::new();

    for chunk in &manifest.chunks {
        if !seen_chunk_ids.insert(chunk.id) {
            plan.problems.push(VerifyProblem {
                severity: VerifySeverity::Error,
                message: format!("Chunk {}: duplicate chunk id", chunk.id),
            });
        }
        for file in &chunk.files {
            if let Some(path) = safe_manifest_data_file_path(file) {
                plan.claimed_data_files.insert(path.to_string());
            }
        }

        match chunk.status {
            ChunkStatus::Completed => {
                if chunk.files.is_empty() {
                    plan.problems.push(VerifyProblem {
                        severity: VerifySeverity::Error,
                        message: format!("Chunk {}: completed chunk has no data files", chunk.id),
                    });
                    continue;
                }
                let allowed_prefixes = manifest
                    .schemas
                    .iter()
                    .map(|schema| data_dir_for_schema_chunk(schema, chunk.id))
                    .collect::<Vec<_>>();
                for file in &chunk.files {
                    plan.data_files_total += 1;
                    match valid_manifest_data_file_path(file, &allowed_prefixes) {
                        Some(path) => plan.files_to_check.push(ChunkFile {
                            chunk_id: chunk.id,
                            path: path.to_string(),
                        }),
                        None => plan.problems.push(VerifyProblem {
                            severity: VerifySeverity::Error,
                            message: format!(
                                "Chunk {}: invalid data file path '{}'",
                                chunk.id, file
                            ),
                        }),
                    }
                }
            }
            ChunkStatus::Skipped => {
                if !chunk.files.is_empty() {
                    plan.problems.push(VerifyProblem {
                        severity: VerifySeverity::Error,
                        message: format!(
                            "Chunk {}: skipped chunk should not list data files",
                            chunk.id
                        ),
                    });
                }
            }
            ChunkStatus::Pending => {
                plan.problems.push(VerifyProblem {
                    severity: VerifySeverity::Error,
                    message: format!("Chunk {}: status is 'pending'", chunk.id),
                });
            }
            ChunkStatus::InProgress => {
                plan.problems.push(VerifyProblem {
                    severity: VerifySeverity::Error,
                    message: format!("Chunk {}: status is 'in_progress'", chunk.id),
                });
            }
            ChunkStatus::Failed => {
                let reason = chunk.error.as_deref().unwrap_or("unknown error");
                plan.problems.push(VerifyProblem {
                    severity: VerifySeverity::Error,
                    message: format!("Chunk {}: status is 'failed' (error: {})", chunk.id, reason),
                });
            }
        }
    }

    plan
}

/// Returns the directories that only a pending run refers to.
fn pending_chunk_dirs(manifest: &Manifest) -> HashSet<String> {
    let Some(pending) = manifest.pending_run() else {
        return HashSet::new();
    };
    let published: HashSet<_> = manifest.chunks.iter().map(|chunk| chunk.id).collect();
    pending
        .chunk_ids()
        .filter(|id| !published.contains(id))
        .flat_map(|id| {
            manifest
                .schemas
                .iter()
                .map(move |schema| data_dir_for_schema_chunk(schema, id))
        })
        .collect()
}

/// Returns the `data/<schema>/<chunk>/` prefix of a data file.
fn chunk_dir_of(path: &str) -> Option<&str> {
    path.match_indices('/')
        .nth(2)
        .map(|(index, _)| &path[..=index])
}

/// Returns whether a file is in a chunk directory that an incremental snapshot
/// no longer uses. The next run deletes such directories.
fn is_leftover_file(manifest: &Manifest, path: &str) -> bool {
    manifest.is_incremental()
        && manifest.schemas.iter().any(|schema| {
            path.strip_prefix(&data_dir_for_schema(schema))
                .and_then(|rest| rest.split_once('/'))
                .and_then(|(id, _)| parse_id(id))
                .is_some_and(|id| manifest.chunks.iter().all(|chunk| chunk.id != id))
        })
}

/// Streams data files under `data/` and classifies each path against the plan.
async fn scan_data_files(
    storage: &OpenDalStorage,
    manifest: &Manifest,
    plan: &VerifyPlan,
) -> Result<VerifyDataScan> {
    let mut scan = VerifyDataScan {
        existing_claimed_data_files: HashSet::new(),
        leftover_files: 0,
        unexpected_data_files: Vec::new(),
    };

    storage
        .for_each_file_recursive("data/", |path, _| {
            if plan.claimed_data_files.contains(&path) {
                scan.existing_claimed_data_files.insert(path);
            } else if chunk_dir_of(&path).is_some_and(|dir| plan.pending_dirs.contains(dir)) {
                // The pending run can still write here.
            } else if is_leftover_file(manifest, &path) {
                scan.leftover_files += 1;
            } else {
                scan.unexpected_data_files.push(path);
            }
            Ok(())
        })
        .await?;

    Ok(scan)
}

/// Reconciles the manifest plan against the storage scan. Pure; performs no IO.
///
/// Emits missing-file problems for expected files absent from storage and
/// unexpected-file problems for storage files no chunk claims. Unexpected files
/// are sorted by path so output is deterministic regardless of listing order.
fn reconcile_plan_with_scan(plan: VerifyPlan, mut scan: VerifyDataScan) -> VerifyOutcome {
    let mut problems = plan.problems;
    let mut data_files_verified = 0;

    for file in &plan.files_to_check {
        if scan.existing_claimed_data_files.contains(&file.path) {
            data_files_verified += 1;
        } else {
            problems.push(VerifyProblem {
                severity: VerifySeverity::Error,
                message: format!("Chunk {}: missing file '{}'", file.chunk_id, file.path),
            });
        }
    }

    scan.unexpected_data_files.sort();
    for path in scan.unexpected_data_files {
        problems.push(VerifyProblem {
            severity: VerifySeverity::Error,
            message: format!("Unexpected data file '{}' is not listed in manifest", path),
        });
    }

    VerifyOutcome {
        data_files_total: plan.data_files_total,
        data_files_verified,
        problems,
    }
}

fn valid_manifest_data_file_path<'a>(
    path: &'a str,
    allowed_prefixes: &[String],
) -> Option<&'a str> {
    let normalized = safe_manifest_data_file_path(path)?;

    if !allowed_prefixes
        .iter()
        .any(|prefix| normalized.starts_with(prefix))
    {
        return None;
    }

    Some(normalized)
}

fn safe_manifest_data_file_path(path: &str) -> Option<&str> {
    let normalized = path.trim_start_matches('/');
    if normalized.is_empty() || !normalized.starts_with("data/") {
        return None;
    }

    if normalized
        .split('/')
        .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return None;
    }

    Some(normalized)
}

fn print_verify_report(snapshot: &str, report: &VerifyReport) {
    println!("Verifying snapshot: {}", report.manifest.snapshot_id);
    println!("  Location:     {}", snapshot);
    if report.manifest.validate_layout().is_ok() {
        println!("  Manifest:     OK (version {})", report.manifest.version);
    } else {
        println!(
            "  Manifest:     ERROR (version {})",
            report.manifest.version
        );
    }
    if report.manifest.schema_dir().is_some() {
        println!(
            "  Schema files: {}",
            if report.schema_index_exists {
                format!("OK ({})", SCHEMAS_FILE)
            } else {
                format!("WARN (missing {})", SCHEMAS_FILE)
            }
        );
        if report.ddl_file_count > 0 {
            println!("  DDL files:    {} file(s) found", report.ddl_file_count);
        } else {
            println!("  DDL files:    not present");
        }
    }

    let chunks = &report.chunk_summary;
    println!(
        "  Chunks:       {} total ({} completed, {} skipped, {} pending, {} in_progress, {} failed)",
        chunks.total,
        chunks.completed,
        chunks.skipped,
        chunks.pending,
        chunks.in_progress,
        chunks.failed
    );

    if report.manifest.schema_only {
        println!("  Data files:   skipped (schema-only)");
    } else {
        println!(
            "  Data files:   {}/{} files verified",
            report.data_files_verified, report.data_files_total
        );
    }

    if let Some(pending) = report.manifest.pending_run() {
        println!(
            "  Pending run:  {}/{} chunks exported, up to {} (not verified)",
            pending.exported_count(),
            pending.chunks.len(),
            pending
                .range_end
                .to_rfc3339_opts(SecondsFormat::AutoSi, true)
        );
    }

    if report.leftover_files > 0 {
        println!(
            "  Leftovers:    {} file(s) of earlier runs, deleted by the next run",
            report.leftover_files
        );
    }

    if report.problems.is_empty() {
        println!();
        println!("Snapshot is valid.");
        return;
    }

    println!();
    println!("Problems found:");
    for problem in &report.problems {
        println!("  [{}] {}", problem.severity.as_str(), problem.message);
    }
    println!();
    println!(
        "Snapshot has {} error(s), {} warning(s).",
        report.error_count(),
        report.warning_count()
    );
}

fn print_delete_summary(snapshot: &str, manifest: &Manifest) {
    println!("Snapshot: {}", manifest.snapshot_id);
    println!("  Location: {}", snapshot);
    println!(
        "  Created:  {} UTC",
        manifest.created_at.format("%Y-%m-%d %H:%M:%S")
    );
    println!("  Catalog:  {}", manifest.catalog);
    println!("  Schemas:  {}", manifest.schemas.join(", "));
    println!("  Chunks:   {}", format_delete_chunks(manifest));
}

fn format_delete_chunks(manifest: &Manifest) -> String {
    if manifest.schema_only {
        return "0 (schema-only)".to_string();
    }

    let summary = summarize_chunks(manifest);
    let mut text = if manifest.is_complete() {
        format!("{} (all processed)", summary.total)
    } else {
        format!(
            "{} ({} completed, {} skipped, {} pending, {} in_progress, {} failed)",
            summary.total,
            summary.completed,
            summary.skipped,
            summary.pending,
            summary.in_progress,
            summary.failed
        )
    };
    if let Some(pending) = manifest.pending_run() {
        text.push_str(&format!(
            ", pending run: {}/{} chunks exported",
            pending.exported_count(),
            pending.chunks.len()
        ));
    }
    text
}

fn confirm_delete(snapshot: &str) -> Result<bool> {
    println!();
    println!(
        "Warning: this removes the entire snapshot directory/prefix, not only files listed in manifest."
    );
    println!("This will permanently delete all data under:");
    println!("  {}", display_snapshot_prefix(snapshot));
    print!("Type 'yes' to confirm deletion: ");
    io::stdout().flush().map_err(|error| {
        IoSnafu {
            operation: "flushing delete confirmation prompt",
            error,
        }
        .build()
    })?;

    let mut input = String::new();
    io::stdin().read_line(&mut input).map_err(|error| {
        IoSnafu {
            operation: "reading delete confirmation",
            error,
        }
        .build()
    })?;

    Ok(delete_confirmation_matches(&input))
}

fn delete_confirmation_matches(input: &str) -> bool {
    input.trim() == "yes"
}

fn display_snapshot_prefix(snapshot: &str) -> String {
    if snapshot.ends_with('/') {
        snapshot.to_string()
    } else {
        format!("{}/", snapshot)
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use clap::Parser;
    use tempfile::tempdir;
    use url::Url;

    use super::*;
    use crate::data::export_v2::incremental::tests::{
        decode, sample_manifest, unpublished_manifest,
    };
    use crate::data::export_v2::manifest::INCREMENTAL_MANIFEST_VERSION;
    use crate::data::path::ddl_path_for_schema;

    #[test]
    fn test_ddl_path_for_schema() {
        assert_eq!(ddl_path_for_schema("public"), "schema/ddl/public.sql");
        assert_eq!(
            ddl_path_for_schema("../evil"),
            "schema/ddl/%2E%2E%2Fevil.sql"
        );
    }

    #[tokio::test]
    async fn test_build_rejects_chunk_window_without_bounds() {
        let cmd = ExportCreateCommand::parse_from([
            "export-v2-create",
            "--addr",
            "127.0.0.1:4000",
            "--to",
            "file:///tmp/export-v2-test",
            "--chunk-time-window",
            "1h",
        ]);

        let result = cmd.build().await;
        assert!(result.is_err());
        let error = result.err().unwrap().to_string();

        assert!(error.contains("chunk_time_window requires both --start-time and --end-time"));
    }

    #[tokio::test]
    async fn test_incremental_flags() {
        let dir = tempdir().unwrap();
        let uri = Url::from_directory_path(dir.path()).unwrap().to_string();
        let parse = |args: &[&str]| {
            ExportCreateCommand::try_parse_from(
                [
                    "export-v2-create",
                    "--addr",
                    "127.0.0.1:1",
                    "--to",
                    &uri,
                    "--incremental",
                ]
                .iter()
                .chain(args),
            )
        };
        for conflict in ["--schema-only", "--pack-metric-data"] {
            assert!(parse(&[conflict]).is_err(), "{conflict}");
        }
        for (args, message) in [
            (["--catalog", "other"], "default catalog"),
            (["--chunk-time-window", "0s"], "whole seconds"),
            (["--chunk-time-window", "1500ms"], "whole seconds"),
        ] {
            let error = parse(&args).unwrap().build().await.err().unwrap();
            assert!(error.to_string().contains(message), "{args:?}: {error}");
        }
        // The other flags are optional once the snapshot exists.
        parse(&[]).unwrap().build().await.unwrap();
        parse(&["--chunk-time-window", "1h"])
            .unwrap()
            .build()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_build_rejects_data_export_args_in_schema_only_mode() {
        let cmd = ExportCreateCommand::parse_from([
            "export-v2-create",
            "--addr",
            "127.0.0.1:4000",
            "--to",
            "file:///tmp/export-v2-test",
            "--schema-only",
            "--start-time",
            "2024-01-01T00:00:00Z",
            "--end-time",
            "2024-01-02T00:00:00Z",
            "--chunk-time-window",
            "1h",
            "--format",
            "csv",
            "--parallelism",
            "2",
            "--chunk-parallelism",
            "2",
        ]);

        let error = cmd.build().await.err().unwrap().to_string();

        assert!(error.contains("--schema-only cannot be used with data export arguments"));
        assert!(error.contains("--start-time"));
        assert!(error.contains("--end-time"));
        assert!(error.contains("--chunk-time-window"));
        assert!(error.contains("--format"));
        assert!(error.contains("--parallelism"));
        assert!(error.contains("--chunk-parallelism"));
    }

    #[test]
    fn test_chunk_parallelism_defaults_to_one() {
        let cmd = ExportCreateCommand::parse_from([
            "export-v2-create",
            "--addr",
            "127.0.0.1:4000",
            "--to",
            "file:///tmp/export-v2-test",
        ]);

        assert_eq!(1, cmd.chunk_parallelism);
    }

    #[test]
    fn test_progress_mode_defaults_to_auto() {
        let cmd = ExportCreateCommand::parse_from([
            "export-v2-create",
            "--addr",
            "127.0.0.1:4000",
            "--to",
            "file:///tmp/export-v2-test",
        ]);

        assert_eq!(ProgressMode::Auto, cmd.progress);
    }

    #[test]
    fn test_progress_mode_parses_explicit_values() {
        for (value, expected) in [
            ("auto", ProgressMode::Auto),
            ("always", ProgressMode::Always),
            ("never", ProgressMode::Never),
        ] {
            let cmd = ExportCreateCommand::parse_from([
                "export-v2-create",
                "--addr",
                "127.0.0.1:4000",
                "--to",
                "file:///tmp/export-v2-test",
                "--progress",
                value,
            ]);

            assert_eq!(expected, cmd.progress);
        }
    }

    #[test]
    fn test_progress_mode_rejects_unknown_value() {
        assert!(
            ExportCreateCommand::try_parse_from([
                "export-v2-create",
                "--addr",
                "127.0.0.1:4000",
                "--to",
                "file:///tmp/export-v2-test",
                "--progress",
                "bogus",
            ])
            .is_err()
        );
    }

    #[tokio::test]
    async fn test_pack_metric_data_arguments() {
        let directory = tempfile::tempdir().unwrap();
        let snapshot = directory.path().join("snapshot");
        let uri = url::Url::from_file_path(&snapshot).unwrap();
        let args = [
            "export-v2-create",
            "--addr",
            "127.0.0.1:1",
            "--to",
            uri.as_str(),
        ];
        assert!(!ExportCreateCommand::parse_from(args).pack_metric_data);
        let packed =
            ExportCreateCommand::parse_from(args.into_iter().chain(["--pack-metric-data"]));
        assert!(packed.pack_metric_data);
        for removed in [
            &["--experimental-metric-export"][..],
            &["--metric-data-layout", "packed"][..],
        ] {
            let error = ExportCreateCommand::try_parse_from(
                args.into_iter().chain(removed.iter().copied()),
            )
            .unwrap_err();
            assert_eq!(error.kind(), clap::error::ErrorKind::UnknownArgument);
        }
        for format in ["csv", "json"] {
            let command = ExportCreateCommand::parse_from(args.into_iter().chain([
                "--pack-metric-data",
                "--format",
                format,
            ]));
            let error = command.build().await.err().unwrap();
            assert!(error.to_string().contains("Metric export requires Parquet"));
            assert!(!snapshot.exists());
        }
    }

    #[test]
    fn test_chunk_parallelism_parses_valid_value() {
        let cmd = ExportCreateCommand::parse_from([
            "export-v2-create",
            "--addr",
            "127.0.0.1:4000",
            "--to",
            "file:///tmp/export-v2-test",
            "--chunk-parallelism",
            "64",
        ]);

        assert_eq!(64, cmd.chunk_parallelism);
    }

    #[test]
    fn test_chunk_parallelism_rejects_out_of_range_values() {
        assert!(
            ExportCreateCommand::try_parse_from([
                "export-v2-create",
                "--addr",
                "127.0.0.1:4000",
                "--to",
                "file:///tmp/export-v2-test",
                "--chunk-parallelism",
                "0",
            ])
            .is_err()
        );
        assert!(
            ExportCreateCommand::try_parse_from([
                "export-v2-create",
                "--addr",
                "127.0.0.1:4000",
                "--to",
                "file:///tmp/export-v2-test",
                "--chunk-parallelism",
                "65",
            ])
            .is_err()
        );
    }

    #[test]
    fn test_schema_only_mode_mismatch_error_message() {
        let error = SchemaOnlyModeMismatchSnafu {
            existing_schema_only: false,
            requested_schema_only: true,
        }
        .build()
        .to_string();

        assert!(error.contains("existing: false"));
        assert!(error.contains("requested: true"));
    }

    #[test]
    fn test_validate_resume_config_rejects_catalog_mismatch() {
        let manifest = Manifest::new_for_export(
            "greptime".to_string(),
            vec!["public".to_string()],
            false,
            TimeRange::unbounded(),
            DataFormat::Parquet,
            None,
        )
        .unwrap();
        let config = ExportConfig {
            catalog: "other".to_string(),
            schemas: None,
            schema_only: false,
            format: DataFormat::Parquet,
            packed: false,
            force: false,
            time_range: TimeRange::unbounded(),
            chunk_time_window: None,
            parallelism: 1,
            chunk_parallelism: 1,
            progress: ProgressMode::Auto,
            snapshot_uri: "file:///tmp/snapshot".to_string(),
            storage_config: ObjectStoreConfig::default(),
        };

        let error = validate_resume_config(&manifest, &config)
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("catalog"));
    }

    #[test]
    fn test_validate_resume_config_accepts_schema_selection_with_different_order() {
        let mut manifest = Manifest::new_for_export(
            "greptime".to_string(),
            vec!["public".to_string(), "analytics".to_string()],
            false,
            TimeRange::unbounded(),
            DataFormat::Parquet,
            None,
        )
        .unwrap();
        let mut config = ExportConfig {
            catalog: "greptime".to_string(),
            schemas: Some(vec![
                "analytics".to_string(),
                "public".to_string(),
                "public".to_string(),
            ]),
            schema_only: false,
            format: DataFormat::Parquet,
            packed: false,
            force: false,
            time_range: TimeRange::unbounded(),
            chunk_time_window: None,
            parallelism: 1,
            chunk_parallelism: 1,
            progress: ProgressMode::Auto,
            snapshot_uri: "file:///tmp/snapshot".to_string(),
            storage_config: ObjectStoreConfig::default(),
        };

        assert!(validate_resume_config(&manifest, &config).is_ok());

        // Another spelling of a stored schema is the same selection on resume.
        config.schemas = Some(vec!["analytics".to_string(), "PUBLIC".to_string()]);
        assert!(validate_resume_config(&manifest, &config).is_ok());

        config.schemas = Some(vec!["analytics".to_string(), "missing".to_string()]);
        assert!(
            validate_resume_config(&manifest, &config)
                .unwrap_err()
                .to_string()
                .contains("schemas")
        );
        config.schemas = Some(vec![
            "analytics".to_string(),
            "public".to_string(),
            "public".to_string(),
        ]);

        config.packed = true;
        assert!(
            validate_resume_config(&manifest, &config)
                .unwrap_err()
                .to_string()
                .contains("data_layout")
        );
        manifest.version = 2;
        manifest.data_layout = Some(common_datasource::packed_snapshot::PACKED_LAYOUT.into());
        assert!(validate_resume_config(&manifest, &config).is_ok());
        config.packed = false;
        assert!(validate_resume_config(&manifest, &config).is_ok());
    }

    fn resume_config(schemas: Option<Vec<&str>>) -> ExportConfig {
        ExportConfig {
            catalog: "greptime".to_string(),
            schemas: schemas.map(|schemas| schemas.into_iter().map(str::to_string).collect()),
            schema_only: false,
            format: DataFormat::Parquet,
            packed: false,
            force: false,
            time_range: TimeRange::unbounded(),
            chunk_time_window: None,
            parallelism: 1,
            chunk_parallelism: 1,
            progress: ProgressMode::Auto,
            snapshot_uri: "file:///tmp/snapshot".to_string(),
            storage_config: ObjectStoreConfig::default(),
        }
    }

    fn capture_logs(f: impl FnOnce()) -> String {
        #[derive(Clone, Default)]
        struct Buffer(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

        impl std::io::Write for Buffer {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let buffer = Buffer::default();
        let writer = buffer.clone();
        let subscriber = common_telemetry::tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .finish();
        common_telemetry::tracing::subscriber::with_default(subscriber, f);
        let logs = buffer.0.lock().unwrap().clone();
        String::from_utf8(logs).unwrap()
    }

    #[test]
    fn test_validate_resume_config_warns_when_packed_layout_is_kept() {
        let validate = |packed_snapshot: bool, schema_only: bool, packed_flag: bool| {
            let mut manifest = Manifest::new_for_export(
                "greptime".to_string(),
                vec!["public".to_string()],
                schema_only,
                TimeRange::unbounded(),
                DataFormat::Parquet,
                None,
            )
            .unwrap();
            if packed_snapshot {
                manifest.version = 2;
                manifest.data_layout =
                    Some(common_datasource::packed_snapshot::PACKED_LAYOUT.into());
            }
            let mut config = resume_config(None);
            config.schema_only = schema_only;
            config.packed = packed_flag;
            capture_logs(|| validate_resume_config(&manifest, &config).unwrap())
        };

        let logs = validate(true, false, false);
        assert!(logs.contains("WARN"), "{logs}");
        assert!(logs.contains("keeps its packed data layout"), "{logs}");
        assert!(logs.contains("--to"), "{logs}");
        assert!(logs.contains("--force"), "{logs}");

        assert_eq!(validate(true, false, true), "");
        assert_eq!(validate(true, true, false), "");
        assert_eq!(validate(false, false, false), "");
    }

    /// The snapshot stores `Prod`; resuming with `--schemas prod` selects that
    /// schema, so the spelling alone must not reject the resume.
    #[test]
    fn test_validate_resume_config_accepts_a_schema_selection_in_another_case() {
        let manifest = Manifest::new_for_export(
            "greptime".to_string(),
            vec!["Prod".to_string()],
            false,
            TimeRange::unbounded(),
            DataFormat::Parquet,
            None,
        )
        .unwrap();

        assert!(validate_resume_config(&manifest, &resume_config(Some(vec!["prod"]))).is_ok());

        // A snapshot holding both spellings cannot tell which one `PROD` means.
        let ambiguous = Manifest::new_for_export(
            "greptime".to_string(),
            vec!["Prod".to_string(), "prod".to_string()],
            false,
            TimeRange::unbounded(),
            DataFormat::Parquet,
            None,
        )
        .unwrap();
        let error = validate_resume_config(&ambiguous, &resume_config(Some(vec!["PROD"])))
            .expect_err("an ambiguous spelling is not a schema selection")
            .to_string();
        assert!(error.contains("schemas"), "{error}");
    }

    #[test]
    fn test_validate_resume_config_rejects_chunk_plan_mismatch() {
        let start = chrono::Utc.with_ymd_and_hms(2025, 1, 1, 0, 0, 0).unwrap();
        let end = chrono::Utc.with_ymd_and_hms(2025, 1, 1, 2, 0, 0).unwrap();
        let time_range = TimeRange::new(Some(start), Some(end));
        let manifest = Manifest::new_for_export(
            "greptime".to_string(),
            vec!["public".to_string()],
            false,
            time_range.clone(),
            DataFormat::Parquet,
            None,
        )
        .unwrap();
        let config = ExportConfig {
            catalog: "greptime".to_string(),
            schemas: None,
            schema_only: false,
            format: DataFormat::Parquet,
            packed: false,
            force: false,
            time_range,
            chunk_time_window: Some(Duration::from_secs(3600)),
            parallelism: 1,
            chunk_parallelism: 1,
            progress: ProgressMode::Auto,
            snapshot_uri: "file:///tmp/snapshot".to_string(),
            storage_config: ObjectStoreConfig::default(),
        };

        let error = validate_resume_config(&manifest, &config)
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("chunk plan"));
    }

    #[test]
    fn test_validate_resume_config_rejects_format_mismatch() {
        let manifest = Manifest::new_for_export(
            "greptime".to_string(),
            vec!["public".to_string()],
            false,
            TimeRange::unbounded(),
            DataFormat::Parquet,
            None,
        )
        .unwrap();
        let config = ExportConfig {
            catalog: "greptime".to_string(),
            schemas: None,
            schema_only: false,
            format: DataFormat::Csv,
            packed: false,
            force: false,
            time_range: TimeRange::unbounded(),
            chunk_time_window: None,
            parallelism: 1,
            chunk_parallelism: 1,
            progress: ProgressMode::Auto,
            snapshot_uri: "file:///tmp/snapshot".to_string(),
            storage_config: ObjectStoreConfig::default(),
        };

        let error = validate_resume_config(&manifest, &config)
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("format"));
    }

    #[test]
    fn test_validate_resume_config_rejects_time_range_mismatch() {
        let start = chrono::Utc.with_ymd_and_hms(2025, 1, 1, 0, 0, 0).unwrap();
        let end = chrono::Utc.with_ymd_and_hms(2025, 1, 1, 1, 0, 0).unwrap();
        let manifest = Manifest::new_for_export(
            "greptime".to_string(),
            vec!["public".to_string()],
            false,
            TimeRange::new(Some(start), Some(end)),
            DataFormat::Parquet,
            None,
        )
        .unwrap();
        let config = ExportConfig {
            catalog: "greptime".to_string(),
            schemas: None,
            schema_only: false,
            format: DataFormat::Parquet,
            packed: false,
            force: false,
            time_range: TimeRange::new(Some(start), Some(start)),
            chunk_time_window: None,
            parallelism: 1,
            chunk_parallelism: 1,
            progress: ProgressMode::Auto,
            snapshot_uri: "file:///tmp/snapshot".to_string(),
            storage_config: ObjectStoreConfig::default(),
        };

        let error = validate_resume_config(&manifest, &config)
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("time_range"));
    }

    #[tokio::test]
    async fn test_scan_snapshots_sorts_and_tracks_unreadable_manifests() {
        let dir = tempdir().unwrap();
        write_test_manifest(
            dir.path(),
            "older",
            test_manifest(
                chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
                false,
                true,
            ),
        );
        write_test_manifest(
            dir.path(),
            "newer",
            test_manifest(
                chrono::Utc.with_ymd_and_hms(2026, 2, 1, 0, 0, 0).unwrap(),
                false,
                true,
            ),
        );

        std::fs::create_dir_all(dir.path().join("empty-dir")).unwrap();
        std::fs::create_dir_all(dir.path().join("not-snapshot")).unwrap();
        std::fs::write(dir.path().join("not-snapshot").join("data.txt"), "x").unwrap();
        std::fs::create_dir_all(dir.path().join("broken")).unwrap();
        std::fs::write(dir.path().join("broken").join(MANIFEST_FILE), "{not-json").unwrap();

        let uri = Url::from_directory_path(dir.path()).unwrap().to_string();
        let storage = OpenDalStorage::from_file_uri(&uri).unwrap();
        let result = scan_snapshots(&storage).await.unwrap();

        assert_eq!(result.snapshots.len(), 2);
        assert_eq!(
            result.snapshots[0].manifest.created_at,
            chrono::Utc.with_ymd_and_hms(2026, 2, 1, 0, 0, 0).unwrap()
        );
        assert_eq!(
            result.snapshots[1].manifest.created_at,
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()
        );
        assert_eq!(result.unreadable, vec!["broken/".to_string()]);
        assert_eq!(result.snapshots[0].path, "newer/");
        assert_eq!(result.snapshots[1].path, "older/");
    }

    #[tokio::test]
    async fn test_scan_snapshots_requires_the_files_of_incremental_chunks() {
        let dir = tempdir().unwrap();
        let mut value = sample_manifest();
        for name in ["complete", "missing-files"] {
            let snapshot = dir.path().join(name);
            std::fs::create_dir_all(&snapshot).unwrap();
            std::fs::write(snapshot.join(MANIFEST_FILE), value.to_string()).unwrap();
            value["chunks"][1].as_object_mut().unwrap().remove("files");
        }

        let result = scan_snapshots(&file_storage_for_dir(dir.path()))
            .await
            .unwrap();
        assert_eq!(result.snapshots.len(), 1);
        assert_eq!(result.snapshots[0].path, "complete/");
        assert_eq!(result.unreadable, ["missing-files/"]);
    }

    #[test]
    fn test_snapshot_list_status_and_chunk_summary() {
        let schema_only = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            true,
            true,
        );
        assert_eq!(snapshot_status(&schema_only), "schema-only");
        assert_eq!(format_list_chunks(&schema_only), "0");

        let complete = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        assert_eq!(snapshot_status(&complete), "complete");
        assert_eq!(format_list_chunks(&complete), "2/2");
        assert_eq!(format_delete_chunks(&complete), "2 (all processed)");

        let incomplete = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            false,
        );
        assert_eq!(snapshot_status(&incomplete), "incomplete");
        assert_eq!(format_list_chunks(&incomplete), "1/2");
        assert_eq!(
            format_delete_chunks(&incomplete),
            "2 (1 completed, 0 skipped, 1 pending, 0 in_progress, 0 failed)"
        );
    }

    #[test]
    fn test_delete_summary_shows_the_pending_run() {
        let mut manifest = decode(&sample_manifest()).unwrap();
        assert_eq!(
            format_delete_chunks(&manifest),
            "3 (all processed), pending run: 1/2 chunks exported"
        );
        manifest.incremental.as_mut().unwrap().pending = None;
        assert_eq!(format_delete_chunks(&manifest), "3 (all processed)");

        let unpublished = decode(&unpublished_manifest()).unwrap();
        assert_eq!(
            format_delete_chunks(&unpublished),
            "0 (0 completed, 0 skipped, 0 pending, 0 in_progress, 0 failed), \
             pending run: 1/2 chunks exported"
        );
    }

    #[tokio::test]
    async fn test_delete_build_rejects_bucket_root_uri() {
        let cmd = ExportDeleteCommand::parse_from([
            "export-v2-delete",
            "--snapshot",
            "s3://bucket",
            "--no-confirm",
        ]);

        let error = cmd.build().await.err().unwrap().to_string();
        assert!(error.contains("non-empty path"));
    }

    #[test]
    fn test_delete_skip_confirmation_aliases() {
        let no_confirm = ExportDeleteCommand::parse_from([
            "export-v2-delete",
            "--snapshot",
            "s3://bucket/snapshot",
            "--no-confirm",
        ]);
        assert!(no_confirm.skip_confirmation);

        let yes = ExportDeleteCommand::parse_from([
            "export-v2-delete",
            "--snapshot",
            "s3://bucket/snapshot",
            "--yes",
        ]);
        assert!(yes.skip_confirmation);
    }

    #[tokio::test]
    async fn test_delete_snapshot_with_no_confirm_removes_snapshot_contents() {
        let parent = tempdir().unwrap();
        let snapshot = parent.path().join("snapshot");
        let sibling = parent.path().join("sibling");
        std::fs::create_dir_all(&snapshot).unwrap();
        std::fs::create_dir_all(&sibling).unwrap();
        std::fs::write(sibling.join("keep.txt"), b"keep").unwrap();
        write_root_manifest(
            &snapshot,
            test_manifest(
                chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
                true,
                true,
            ),
        );
        write_snapshot_file(&snapshot, "schema/schemas.json", b"[]");

        let uri = Url::from_directory_path(&snapshot).unwrap().to_string();
        let delete = ExportDelete {
            snapshot: uri,
            skip_confirmation: true,
            storage: file_storage_for_dir(&snapshot),
        };

        delete
            .run_with_confirmation(|_| unreachable!())
            .await
            .unwrap();

        assert!(!snapshot.join(MANIFEST_FILE).exists());
        assert!(!snapshot.join("schema/schemas.json").exists());
        assert!(sibling.join("keep.txt").exists());
    }

    #[tokio::test]
    async fn test_delete_snapshot_requires_manifest() {
        let dir = tempdir().unwrap();
        let uri = Url::from_directory_path(dir.path()).unwrap().to_string();
        let delete = ExportDelete {
            snapshot: uri,
            skip_confirmation: true,
            storage: file_storage_for_dir(dir.path()),
        };

        let error = delete
            .run_with_confirmation(|_| unreachable!())
            .await
            .err()
            .unwrap()
            .to_string();

        assert!(error.contains("Snapshot not found"));
        assert!(dir.path().exists());
    }

    #[tokio::test]
    async fn test_delete_snapshot_cancels_without_exact_confirmation() {
        let dir = tempdir().unwrap();
        write_root_manifest(
            dir.path(),
            test_manifest(
                chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
                true,
                true,
            ),
        );
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        let uri = Url::from_directory_path(dir.path()).unwrap().to_string();
        let delete = ExportDelete {
            snapshot: uri.clone(),
            skip_confirmation: false,
            storage: file_storage_for_dir(dir.path()),
        };

        delete
            .run_with_confirmation(|snapshot| {
                assert_eq!(snapshot, uri);
                Ok(false)
            })
            .await
            .unwrap();

        assert!(dir.path().join(MANIFEST_FILE).exists());
        assert!(dir.path().join("schema/schemas.json").exists());
    }

    #[test]
    fn test_delete_confirmation_requires_exact_yes() {
        assert!(delete_confirmation_matches("yes"));
        assert!(delete_confirmation_matches(" yes\n"));
        assert!(!delete_confirmation_matches("YES"));
        assert!(!delete_confirmation_matches("y"));
        assert!(!delete_confirmation_matches("yes please"));
    }

    #[test]
    fn test_display_snapshot_prefix_adds_trailing_slash() {
        assert_eq!(
            display_snapshot_prefix("s3://bucket/snapshot"),
            "s3://bucket/snapshot/"
        );
        assert_eq!(
            display_snapshot_prefix("s3://bucket/snapshot/"),
            "s3://bucket/snapshot/"
        );
    }

    #[tokio::test]
    async fn test_verify_snapshot_accepts_valid_full_snapshot() {
        let dir = tempdir().unwrap();
        let manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());
        write_snapshot_file(dir.path(), "data/public/1/file.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 0);
        assert_eq!(report.warning_count(), 0);
        assert_eq!(report.data_files_total, 1);
        assert_eq!(report.data_files_verified, 1);
    }

    #[tokio::test]
    async fn test_verify_snapshot_reports_missing_data_file_and_failed_chunk() {
        let dir = tempdir().unwrap();
        let mut manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        manifest.chunks[1].mark_failed("copy failed".to_string());
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 2);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("missing file"))
        );
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("status is 'failed'"))
        );
    }

    #[tokio::test]
    async fn test_verify_snapshot_reports_missing_schema_index_as_warning() {
        let dir = tempdir().unwrap();
        let manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        write_root_manifest(dir.path(), manifest);
        write_default_ddl_files(dir.path());
        write_snapshot_file(dir.path(), "data/public/1/file.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 0);
        assert_eq!(report.warning_count(), 1);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("Missing schema index"))
        );
    }

    #[tokio::test]
    async fn test_verify_snapshot_rejects_schema_only_snapshot_with_chunks() {
        let dir = tempdir().unwrap();
        let mut manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            true,
            true,
        );
        let mut chunk = ChunkMeta::new(1, TimeRange::unbounded());
        chunk.mark_completed(vec!["data/public/1/file.parquet".to_string()], None);
        manifest.chunks.push(chunk);
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 1);
        assert_eq!(report.data_files_total, 0);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("should not contain data chunks"))
        );
    }

    #[tokio::test]
    async fn test_verify_snapshot_rejects_schema_only_snapshot_with_data_files() {
        let dir = tempdir().unwrap();
        let manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            true,
            true,
        );
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());
        write_snapshot_file(dir.path(), "data/public/1/file.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 1);
        assert_eq!(report.data_files_total, 0);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("should not contain data files"))
        );
    }

    #[tokio::test]
    async fn test_verify_snapshot_rejects_full_snapshot_without_chunks() {
        let dir = tempdir().unwrap();
        let mut manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        manifest.chunks.clear();
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 1);
        assert_eq!(report.data_files_total, 0);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("at least one data chunk"))
        );
    }

    #[tokio::test]
    async fn test_verify_snapshot_rejects_skipped_chunk_data_files() {
        let dir = tempdir().unwrap();
        let manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());
        write_snapshot_file(dir.path(), "data/public/1/file.parquet", b"data");
        write_snapshot_file(dir.path(), "data/public/2/file.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 1);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| { problem.message.contains("Unexpected data file") })
        );
    }

    #[tokio::test]
    async fn test_verify_snapshot_rejects_duplicate_chunk_ids() {
        let dir = tempdir().unwrap();
        let mut manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        let mut duplicate = ChunkMeta::new(1, TimeRange::unbounded());
        duplicate.mark_completed(vec!["data/public/1/file.parquet".to_string()], None);
        manifest.chunks.push(duplicate);
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());
        write_snapshot_file(dir.path(), "data/public/1/file.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 1);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("duplicate chunk id"))
        );
    }

    #[tokio::test]
    async fn test_verify_snapshot_requires_all_schema_ddl() {
        let dir = tempdir().unwrap();
        let manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            true,
            true,
        );
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_snapshot_file(
            dir.path(),
            "schema/ddl/public.sql",
            b"CREATE DATABASE public;",
        );

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 1);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("analytics"))
        );
    }

    #[tokio::test]
    async fn test_verify_snapshot_reports_missing_ddl_dir() {
        let dir = tempdir().unwrap();
        let manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_snapshot_file(dir.path(), "data/public/1/file.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 2);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("schema/ddl/public.sql"))
        );
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("schema/ddl/analytics.sql"))
        );
    }

    #[tokio::test]
    async fn test_verify_snapshot_reports_manifest_version_mismatch() {
        let dir = tempdir().unwrap();
        let mut manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        manifest.version = INCREMENTAL_MANIFEST_VERSION + 1;
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());
        write_snapshot_file(dir.path(), "data/public/1/file.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 1);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("Manifest version mismatch"))
        );
    }

    fn write_incremental_snapshot(root: &std::path::Path) {
        write_root_manifest(root, decode(&sample_manifest()).unwrap());
        for file in [
            "schema/41/schemas.json",
            "schema/41/ddl/public.sql",
            "schema/42/schemas.json",
            "data/public/2/cpu.parquet",
            "data/public/2/memory.parquet",
            "data/public/3/cpu.parquet",
            "data/public/4/cpu.parquet",
            "data/public/4/memory.parquet",
            "data/public/5/partial.parquet",
        ] {
            write_snapshot_file(root, file, b"data");
        }
    }

    #[tokio::test]
    async fn test_verify_incremental_snapshot_checks_the_published_state() {
        let dir = tempdir().unwrap();
        write_incremental_snapshot(dir.path());
        let storage = file_storage_for_dir(dir.path());

        let report = verify_snapshot(&storage).await.unwrap();
        assert!(!report.has_problems(), "{:?}", report.problems);
        assert_eq!(report.data_files_verified, 3);
        assert_eq!(snapshot_status(&report.manifest), "complete, run pending");
        assert_eq!(format_list_chunks(&report.manifest), "3/3");

        std::fs::remove_file(dir.path().join("schema/41/ddl/public.sql")).unwrap();
        std::fs::remove_file(dir.path().join("data/public/2/cpu.parquet")).unwrap();
        for path in [
            "data/public/9/cpu.parquet",
            "data/public/1/cpu.parquet",
            "data/public/3/disk.parquet",
            "data/other/9/cpu.parquet",
        ] {
            write_snapshot_file(dir.path(), path, b"data");
        }
        let report = verify_snapshot(&storage).await.unwrap();
        assert_eq!(report.leftover_files, 1);
        let messages = report
            .problems
            .into_iter()
            .map(|problem| problem.message)
            .collect::<Vec<_>>();
        assert_eq!(
            messages,
            [
                "Schema 'public': missing DDL file 'schema/41/ddl/public.sql'",
                "Chunk 2: missing file 'data/public/2/cpu.parquet'",
                "Unexpected data file 'data/other/9/cpu.parquet' is not listed in manifest",
                "Unexpected data file 'data/public/1/cpu.parquet' is not listed in manifest",
                "Unexpected data file 'data/public/3/disk.parquet' is not listed in manifest",
            ]
        );
    }

    #[tokio::test]
    async fn test_verify_rejects_incremental_snapshot_without_a_published_run() {
        let dir = tempdir().unwrap();
        write_root_manifest(dir.path(), decode(&unpublished_manifest()).unwrap());
        write_snapshot_file(dir.path(), "data/public/4/cpu.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 1);
        assert!(
            report.problems[0]
                .message
                .contains("No run has been published")
        );
        assert_eq!(snapshot_status(&report.manifest), "incomplete");
    }

    #[tokio::test]
    async fn test_create_without_the_flag_rejects_incremental_snapshot() {
        let dir = tempdir().unwrap();
        write_incremental_snapshot(dir.path());
        let manifest = std::fs::read(dir.path().join(MANIFEST_FILE)).unwrap();
        let uri = Url::from_directory_path(dir.path()).unwrap().to_string();

        let error = ExportCreateCommand::parse_from([
            "export-v2-create",
            "--addr",
            "127.0.0.1:1",
            "--to",
            &uri,
        ])
        .build()
        .await
        .unwrap()
        .do_work()
        .await
        .unwrap_err()
        .to_string();

        assert_eq!(
            error,
            "The snapshot is incremental. Use --incremental to extend it, or --force to recreate it."
        );
        assert_eq!(
            std::fs::read(dir.path().join(MANIFEST_FILE)).unwrap(),
            manifest
        );
        assert!(dir.path().join("data/public/5/partial.parquet").exists());
    }

    #[tokio::test]
    async fn test_delete_removes_incremental_snapshot() {
        let dir = tempdir().unwrap();
        let snapshot = dir.path().join("snapshot");
        std::fs::create_dir(&snapshot).unwrap();
        write_incremental_snapshot(&snapshot);
        let delete = ExportDelete {
            snapshot: Url::from_directory_path(&snapshot).unwrap().to_string(),
            skip_confirmation: true,
            storage: file_storage_for_dir(&snapshot),
        };

        delete
            .run_with_confirmation(|_| unreachable!())
            .await
            .unwrap();

        assert!(!snapshot.join(MANIFEST_FILE).exists());
        assert!(!snapshot.join("data/public/4/cpu.parquet").exists());
    }

    #[tokio::test]
    async fn test_verify_snapshot_rejects_invalid_data_file_paths() {
        let dir = tempdir().unwrap();
        let mut manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        manifest.chunks[0].files = vec!["data/public/1/../file.parquet".to_string()];
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 1);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("invalid data file path"))
        );
        assert_eq!(report.data_files_verified, 0);
    }

    #[tokio::test]
    async fn test_verify_snapshot_accepts_leading_slash_manifest_data_paths() {
        let dir = tempdir().unwrap();
        let mut manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        manifest.chunks[0].files = vec!["/data/public/1/file.parquet".to_string()];
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());
        write_snapshot_file(dir.path(), "data/public/1/file.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 0);
        assert_eq!(report.data_files_verified, 1);
    }

    #[tokio::test]
    async fn test_verify_snapshot_rejects_unlisted_files_under_completed_chunk_prefix() {
        let dir = tempdir().unwrap();
        let manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());
        write_snapshot_file(dir.path(), "data/public/1/file.parquet", b"data");
        write_snapshot_file(dir.path(), "data/public/1/extra.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 1);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("Unexpected data file"))
        );
        assert_eq!(report.data_files_verified, 1);
    }

    #[tokio::test]
    async fn test_verify_snapshot_rejects_orphan_data_files_outside_known_chunk_prefixes() {
        let dir = tempdir().unwrap();
        let manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());
        write_snapshot_file(dir.path(), "data/public/1/file.parquet", b"data");
        write_snapshot_file(dir.path(), "data/public/99/file.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 1);
        assert!(
            report
                .problems
                .iter()
                .any(|problem| problem.message.contains("Unexpected data file"))
        );
        assert_eq!(report.data_files_verified, 1);
    }

    #[tokio::test]
    async fn test_verify_snapshot_rejects_data_files_under_wrong_chunk_or_schema() {
        let dir = tempdir().unwrap();
        let mut manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        manifest.chunks[0].files = vec![
            "data/public/99/file.parquet".to_string(),
            "data/metrics/1/file.parquet".to_string(),
        ];
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());
        write_snapshot_file(dir.path(), "data/public/99/file.parquet", b"data");
        write_snapshot_file(dir.path(), "data/metrics/1/file.parquet", b"data");

        let storage = file_storage_for_dir(dir.path());
        let report = verify_snapshot(&storage).await.unwrap();

        assert_eq!(report.error_count(), 2);
        assert_eq!(report.data_files_verified, 0);
        assert!(
            report
                .problems
                .iter()
                .all(|problem| problem.message.contains("invalid data file path"))
        );
    }

    #[test]
    fn test_build_verify_plan_classifies_chunks_without_io() {
        let mut manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        // test_manifest(complete) gives: chunk 1 completed (1 file), chunk 2 skipped.
        let mut failed = ChunkMeta::new(3, TimeRange::unbounded());
        failed.mark_failed("boom".to_string());
        manifest.chunks.push(failed);
        manifest
            .chunks
            .push(ChunkMeta::new(4, TimeRange::unbounded()));

        let plan = build_verify_plan(&manifest);

        assert_eq!(plan.files_to_check.len(), 1);
        assert_eq!(plan.files_to_check[0].chunk_id, 1);
        assert_eq!(plan.files_to_check[0].path, "data/public/1/file.parquet");
        assert_eq!(plan.data_files_total, 1);
        assert!(
            plan.claimed_data_files
                .contains("data/public/1/file.parquet")
        );
        assert_eq!(plan.problems.len(), 2);
        assert!(
            plan.problems
                .iter()
                .any(|problem| problem.message.contains("status is 'failed'"))
        );
        assert!(
            plan.problems
                .iter()
                .any(|problem| problem.message.contains("status is 'pending'"))
        );
    }

    #[tokio::test]
    async fn test_verify_snapshot_produces_deterministic_problem_output() {
        let dir = tempdir().unwrap();
        let manifest = test_manifest(
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            false,
            true,
        );
        write_root_manifest(dir.path(), manifest);
        write_snapshot_file(dir.path(), "schema/schemas.json", b"[]");
        write_default_ddl_files(dir.path());
        write_snapshot_file(dir.path(), "data/public/1/file.parquet", b"data");
        // Many orphan files under a known chunk prefix to stress ordering.
        for i in 0..50 {
            write_snapshot_file(
                dir.path(),
                &format!("data/public/1/orphan_{:02}.parquet", i),
                b"x",
            );
        }

        let storage = file_storage_for_dir(dir.path());
        let messages = |report: &VerifyReport| {
            report
                .problems
                .iter()
                .map(|problem| problem.message.clone())
                .collect::<Vec<_>>()
        };
        let first = messages(&verify_snapshot(&storage).await.unwrap());
        let second = messages(&verify_snapshot(&storage).await.unwrap());

        // Output is identical across runs despite HashSet-based scanning.
        assert_eq!(first, second);

        let orphans = first
            .iter()
            .filter(|message| message.contains("Unexpected data file"))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(orphans.len(), 50);
        let mut sorted = orphans.clone();
        sorted.sort();
        assert_eq!(orphans, sorted);
    }

    fn write_test_manifest(root: &std::path::Path, dir: &str, manifest: Manifest) {
        let snapshot_dir = root.join(dir);
        std::fs::create_dir_all(&snapshot_dir).unwrap();
        std::fs::write(
            snapshot_dir.join(MANIFEST_FILE),
            serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();
    }

    fn write_root_manifest(root: &std::path::Path, manifest: Manifest) {
        std::fs::write(
            root.join(MANIFEST_FILE),
            serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();
    }

    fn write_snapshot_file(root: &std::path::Path, relative_path: &str, content: &[u8]) {
        let mut path = root.to_path_buf();
        for segment in relative_path.split('/') {
            path.push(segment);
        }
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }

    fn write_default_ddl_files(root: &std::path::Path) {
        write_snapshot_file(root, "schema/ddl/public.sql", b"CREATE DATABASE public;");
        write_snapshot_file(
            root,
            "schema/ddl/analytics.sql",
            b"CREATE DATABASE analytics;",
        );
    }

    fn file_storage_for_dir(root: &std::path::Path) -> OpenDalStorage {
        let uri = Url::from_directory_path(root).unwrap().to_string();
        OpenDalStorage::from_file_uri(&uri).unwrap()
    }

    fn test_manifest(
        created_at: chrono::DateTime<chrono::Utc>,
        schema_only: bool,
        complete: bool,
    ) -> Manifest {
        let mut manifest = Manifest::new_for_export(
            "greptime".to_string(),
            vec!["public".to_string(), "analytics".to_string()],
            schema_only,
            TimeRange::unbounded(),
            DataFormat::Parquet,
            None,
        )
        .unwrap();
        manifest.created_at = created_at;
        manifest.updated_at = created_at;

        if !schema_only {
            manifest.chunks.clear();
            let mut first = ChunkMeta::new(1, TimeRange::unbounded());
            first.mark_completed(vec!["data/public/1/file.parquet".to_string()], None);
            manifest.chunks.push(first);

            if complete {
                manifest
                    .chunks
                    .push(ChunkMeta::skipped(2, TimeRange::unbounded()));
            } else {
                manifest
                    .chunks
                    .push(ChunkMeta::new(2, TimeRange::unbounded()));
            }
        }

        manifest
    }

    /// Minimal SQL endpoint for export tests, so a full export needs no server.
    struct StubSqlServer {
        addr: String,
        handle: tokio::task::JoinHandle<()>,
    }

    impl Drop for StubSqlServer {
        fn drop(&mut self) {
            self.handle.abort();
        }
    }

    impl StubSqlServer {
        async fn start(available: Vec<&'static str>) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let handle = tokio::spawn(async move {
                while let Ok((mut stream, _)) = listener.accept().await {
                    let available = available.clone();
                    tokio::spawn(async move {
                        use tokio::io::AsyncWriteExt;

                        let Some(sql) = read_sql_request(&mut stream).await else {
                            return;
                        };
                        let body = stub_sql_response(&sql, &available).to_string();
                        let response = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(response.as_bytes()).await;
                        let _ = stream.shutdown().await;
                    });
                }
            });
            Self { addr, handle }
        }
    }

    async fn read_sql_request(stream: &mut tokio::net::TcpStream) -> Option<String> {
        use tokio::io::AsyncReadExt;

        let mut buffer = Vec::new();
        let mut chunk = [0u8; 4096];
        let header_end = loop {
            let read = stream.read(&mut chunk).await.ok()?;
            if read == 0 {
                return None;
            }
            buffer.extend_from_slice(&chunk[..read]);
            if let Some(header_end) = buffer
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .map(|position| position + 4)
            {
                break header_end;
            }
        };

        let headers = String::from_utf8_lossy(&buffer[..header_end]).to_ascii_lowercase();
        let content_length = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .and_then(|value| value.trim().parse::<usize>().ok())
            .unwrap_or(0);
        while buffer.len() < header_end + content_length {
            let read = stream.read(&mut chunk).await.ok()?;
            if read == 0 {
                break;
            }
            buffer.extend_from_slice(&chunk[..read]);
        }

        let body = String::from_utf8_lossy(&buffer[header_end..]).to_string();
        url::form_urlencoded::parse(body.as_bytes())
            .find(|(key, _)| key.as_ref() == "sql")
            .map(|(_, sql)| sql.into_owned())
    }

    fn records_output(columns: &[&str], rows: Vec<Vec<serde_json::Value>>) -> serde_json::Value {
        let total_rows = rows.len();
        serde_json::json!({
            "records": {
                "schema": {
                    "column_schemas": columns
                        .iter()
                        .map(|name| serde_json::json!({"name": name, "data_type": "String"}))
                        .collect::<Vec<_>>(),
                },
                "rows": rows,
                "total_rows": total_rows,
            }
        })
    }

    fn stub_sql_response(sql: &str, available: &[&str]) -> serde_json::Value {
        let outputs = if sql.contains("SELECT schema_name, options") {
            let schema = sql
                .split("schema_name = '")
                .nth(1)
                .and_then(|rest| rest.split('\'').next())
                .unwrap_or_default();
            vec![records_output(
                &["schema_name", "options"],
                vec![vec![serde_json::json!(schema), serde_json::json!("")]],
            )]
        } else if sql.contains("FROM information_schema.schemata") {
            vec![records_output(
                &["schema_name"],
                available
                    .iter()
                    .map(|name| vec![serde_json::json!(name)])
                    .collect(),
            )]
        } else if sql.contains("information_schema.columns") {
            vec![records_output(&["table_name"], vec![])]
        } else if sql.contains("information_schema.tables") {
            vec![records_output(&["table_name", "table_type"], vec![])]
        } else if sql.contains("SHOW CREATE") {
            sql.split(';')
                .filter(|statement| !statement.trim().is_empty())
                .map(|_| {
                    records_output(
                        &["name", "create"],
                        vec![vec![
                            serde_json::json!("object"),
                            serde_json::json!("CREATE DATABASE object;"),
                        ]],
                    )
                })
                .collect()
        } else {
            return serde_json::json!({ "error": format!("unexpected sql: {sql}") });
        };

        serde_json::json!({ "execution_time_ms": 0, "output": outputs })
    }

    fn export_create_for_test(
        addr: &str,
        root: &std::path::Path,
        schemas: &[&str],
    ) -> ExportCreate {
        let storage_config = ObjectStoreConfig::default();
        let snapshot_uri = Url::from_directory_path(root).unwrap().to_string();
        ExportCreate {
            config: ExportConfig {
                catalog: "greptime".to_string(),
                schemas: Some(schemas.iter().map(|schema| schema.to_string()).collect()),
                schema_only: true,
                format: DataFormat::Parquet,
                packed: false,
                force: false,
                time_range: TimeRange::unbounded(),
                chunk_time_window: None,
                parallelism: 1,
                chunk_parallelism: 1,
                progress: ProgressMode::Auto,
                snapshot_uri: snapshot_uri.clone(),
                storage_config: storage_config.clone(),
            },
            storage: Box::new(OpenDalStorage::from_uri(&snapshot_uri, &storage_config).unwrap()),
            database_client: DatabaseClient::new(
                addr.to_string(),
                "greptime".to_string(),
                None,
                Duration::from_secs(30),
                None,
                true,
            ),
        }
    }

    #[test]
    fn test_ensure_distinct_export_paths_only_rejects_cross_schema_case_conflicts() {
        assert!(ensure_distinct_export_paths(&["prod".to_string(), "prod2".to_string()]).is_ok());
        assert!(ensure_distinct_export_paths(&["Prod".to_string()]).is_ok());

        let error = ensure_distinct_export_paths(&["Prod".to_string(), "prod".to_string()])
            .expect_err("two schemas folding to one path must be rejected")
            .to_string();
        assert!(error.contains("'Prod'"), "{error}");
        assert!(error.contains("'prod'"), "{error}");
        assert!(error.contains("'schema/ddl/prod.sql'"), "{error}");
    }

    #[test]
    fn test_planned_export_paths_keep_schema_case() {
        // The planners keep both spellings; only the guard rejects the pair.
        assert_eq!(ddl_path_for_schema("Prod"), "schema/ddl/Prod.sql");
        assert_eq!(ddl_path_for_schema("prod"), "schema/ddl/prod.sql");
        assert_eq!(data_dir_for_schema_chunk("Prod", 1), "data/Prod/1/");
        assert_eq!(data_dir_for_schema_chunk("prod", 1), "data/prod/1/");
        assert!(ddl_path_for_schema("Prod").eq_ignore_ascii_case(&ddl_path_for_schema("prod")));
    }

    #[tokio::test]
    async fn test_export_create_rejects_ascii_case_colliding_schemas_before_writing() {
        let server = StubSqlServer::start(vec!["Prod", "prod"]).await;
        let root = tempdir().unwrap();
        let export = export_create_for_test(&server.addr, root.path(), &["Prod", "prod"]);

        let error = export
            .run()
            .await
            .expect_err("Prod and prod must not share one snapshot")
            .to_string();

        assert!(error.contains("'Prod'"), "{error}");
        assert!(error.contains("'prod'"), "{error}");
        assert!(error.contains("'schema/ddl/prod.sql'"), "{error}");
        assert!(error.contains("export these schemas separately"), "{error}");
        assert_eq!(
            std::fs::read_dir(root.path()).unwrap().count(),
            0,
            "a rejected export must leave no files behind"
        );
    }

    /// `--force` replaces the snapshot in place, so a selection that cannot be
    /// exported must be rejected before that snapshot is discarded.
    #[tokio::test]
    async fn test_force_keeps_the_existing_snapshot_when_the_selection_collides() {
        let server = StubSqlServer::start(vec!["Prod", "prod"]).await;
        let root = tempdir().unwrap();
        export_create_for_test(&server.addr, root.path(), &["Prod"])
            .run()
            .await
            .expect("the first export is valid");
        let manifest_before = std::fs::read(root.path().join("manifest.json")).unwrap();

        let mut forced = export_create_for_test(&server.addr, root.path(), &["Prod", "prod"]);
        forced.config.force = true;
        let error = forced
            .run()
            .await
            .expect_err("Prod and prod must not share one snapshot")
            .to_string();

        assert!(error.contains("export these schemas separately"), "{error}");
        assert_eq!(
            manifest_before,
            std::fs::read(root.path().join("manifest.json"))
                .expect("--force must not delete the snapshot before validating the selection")
        );
    }

    #[tokio::test]
    async fn test_export_create_allows_schemas_differing_by_more_than_case() {
        let server = StubSqlServer::start(vec!["prod", "prod2"]).await;
        let root = tempdir().unwrap();
        let export = export_create_for_test(&server.addr, root.path(), &["prod", "prod2"]);

        export
            .run()
            .await
            .expect("prod and prod2 do not share a path");

        assert!(root.path().join("schema/ddl/prod.sql").exists());
        assert!(root.path().join("schema/ddl/prod2.sql").exists());
        assert!(root.path().join("manifest.json").exists());
    }

    #[tokio::test]
    async fn test_export_create_allows_single_mixed_case_schema() {
        let server = StubSqlServer::start(vec!["Prod"]).await;
        let root = tempdir().unwrap();
        let export = export_create_for_test(&server.addr, root.path(), &["Prod"]);

        export
            .run()
            .await
            .expect("a schema's own case is no collision");

        assert!(root.path().join("schema/ddl/Prod.sql").exists());
    }
}
