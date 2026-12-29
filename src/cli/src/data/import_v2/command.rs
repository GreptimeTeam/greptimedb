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

//! Import V2 CLI command.

use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use clap::Parser;
use common_error::ext::BoxedError;
use common_telemetry::{info, warn};
use snafu::{OptionExt, ResultExt};

use crate::Tool;
use crate::common::ObjectStoreConfig;
use crate::data::export_v2::data::{build_copy_source, execute_copy_database_from};
use crate::data::export_v2::manifest::{ChunkMeta, ChunkStatus, Manifest};
use crate::data::import_v2::coordinator::{
    ImportResumeConfig, ImportTaskExecutor, build_import_tasks, chunk_has_schema_files,
    import_with_resume_session_with_progress, prepare_import_resume,
};
use crate::data::import_v2::error::{
    ChunkImportFailedSnafu, EmptyChunkManifestSnafu, ImportStatePathUnavailableSnafu,
    IncompleteSnapshotSnafu, MissingChunkDataSnafu, Result, SchemaNotInSnapshotSnafu,
    SnapshotNotPublishedSnafu, SnapshotStorageSnafu,
};
use crate::data::import_v2::executor::{DdlExecutor, DdlStatement};
use crate::data::import_v2::preflight::check_target_schemas;
use crate::data::import_v2::state::{ImportTaskKey, default_state_path, legacy_default_state_path};
use crate::data::path::{data_dir_for_schema_chunk, ddl_path_in};
use crate::data::progress::{ProgressMode, build_progress_reporter};
use crate::data::resolve_requested_schema;
use crate::data::snapshot_storage::{OpenDalStorage, SnapshotStorage, validate_uri};
use crate::database::{DatabaseClient, parse_proxy_opts};

/// Import from a snapshot.
#[derive(Debug, Parser)]
pub struct ImportV2Command {
    /// Server address to connect (e.g., 127.0.0.1:4000).
    #[clap(long)]
    addr: String,

    /// Source snapshot location (e.g., s3://bucket/path, file:///tmp/backup).
    #[clap(long)]
    from: String,

    /// Target catalog name.
    #[clap(long, default_value = "greptime")]
    catalog: String,

    /// Schema list to import (default: all in snapshot).
    /// Can be specified multiple times or comma-separated.
    #[clap(long, value_delimiter = ',')]
    schemas: Vec<String>,

    /// Print the import plan and check existing target schemas without importing.
    #[clap(long)]
    dry_run: bool,

    /// Progress reporting mode.
    #[clap(long, value_enum, default_value_t = ProgressMode::Auto)]
    progress: ProgressMode,

    /// Number of import data tasks to run concurrently on the client (1..=64).
    #[clap(long, default_value = "1", value_parser = parse_task_parallelism)]
    task_parallelism: usize,

    /// Override the import resume state file path.
    ///
    /// Defaults to a stable path under `~/.greptime/import_state`.
    #[clap(long)]
    state_path: Option<PathBuf>,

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

    /// Object store configuration for remote storage backends.
    #[clap(flatten)]
    storage: ObjectStoreConfig,
}

impl ImportV2Command {
    pub async fn build(&self) -> std::result::Result<Box<dyn Tool>, BoxedError> {
        // Validate URI format
        validate_uri(&self.from)
            .context(SnapshotStorageSnafu)
            .map_err(BoxedError::new)?;

        // Parse schemas (empty vec means all schemas)
        let schemas = if self.schemas.is_empty() {
            None
        } else {
            Some(self.schemas.clone())
        };

        // Build storage
        let storage = OpenDalStorage::from_uri(&self.from, &self.storage)
            .context(SnapshotStorageSnafu)
            .map_err(BoxedError::new)?;

        // Build database client
        let proxy = parse_proxy_opts(self.proxy.clone(), self.no_proxy)?;
        let database_client = DatabaseClient::new(
            self.addr.clone(),
            self.catalog.clone(),
            self.auth_basic.clone(),
            self.timeout.unwrap_or(Duration::from_secs(60)),
            proxy,
            self.no_proxy,
        );

        Ok(Box::new(Import {
            catalog: self.catalog.clone(),
            schemas,
            dry_run: self.dry_run,
            progress: self.progress,
            task_parallelism: self.task_parallelism,
            state_path: self.state_path.clone(),
            snapshot_uri: self.from.clone(),
            storage_config: self.storage.clone(),
            storage: Box::new(storage),
            database_client,
        }))
    }
}

/// Checkpoint paths an import may find.
#[derive(Debug, Clone, PartialEq, Eq)]
struct StatePaths {
    /// The checkpoint this run reads or creates.
    path: PathBuf,
    /// The default path the folding CLI derived, when it differs. Only set for
    /// default-path imports: `--state-path` selects a file.
    legacy_path: Option<PathBuf>,
}

/// Resolves the import resume state file paths. When `override_path` is set it
/// selects the file verbatim and no legacy candidate is considered; otherwise
/// the stable default under `~/.greptime/import_state` is derived from the
/// import identity, and so is the legacy default so that a checkpoint written
/// by the folding CLI can be refused instead of missed.
fn resolve_state_paths(
    override_path: Option<&Path>,
    snapshot_id: &str,
    target_addr: &str,
    catalog: &str,
    schemas: &[String],
) -> Result<StatePaths> {
    if let Some(path) = override_path {
        return Ok(StatePaths {
            path: path.to_path_buf(),
            legacy_path: None,
        });
    }
    let path = default_state_path(snapshot_id, target_addr, catalog, schemas).context(
        ImportStatePathUnavailableSnafu {
            snapshot_id: snapshot_id.to_string(),
        },
    )?;
    let legacy_path = legacy_default_state_path(snapshot_id, target_addr, catalog, schemas)
        .filter(|legacy| *legacy != path);
    Ok(StatePaths { path, legacy_path })
}

fn parse_task_parallelism(value: &str) -> std::result::Result<usize, String> {
    let parallelism = value
        .parse::<usize>()
        .map_err(|_| "task parallelism must be an integer between 1 and 64".to_string())?;
    if (1..=64).contains(&parallelism) {
        Ok(parallelism)
    } else {
        Err("task parallelism must be between 1 and 64".to_string())
    }
}

/// Import tool implementation.
pub struct Import {
    catalog: String,
    schemas: Option<Vec<String>>,
    dry_run: bool,
    progress: ProgressMode,
    task_parallelism: usize,
    state_path: Option<PathBuf>,
    snapshot_uri: String,
    storage_config: ObjectStoreConfig,
    storage: Box<dyn SnapshotStorage>,
    database_client: DatabaseClient,
}

#[async_trait]
impl Tool for Import {
    async fn do_work(&self) -> std::result::Result<(), BoxedError> {
        self.run().await.map_err(BoxedError::new)
    }
}

impl Import {
    async fn run(&self) -> Result<()> {
        self.run_with_output(|line| println!("{line}")).await
    }

    async fn run_with_output(&self, mut print_line: impl FnMut(&str)) -> Result<()> {
        // 1. Read manifest
        let manifest = self
            .storage
            .read_manifest()
            .await
            .context(SnapshotStorageSnafu)?;

        info!(
            "Loading snapshot: {} (version: {}, schema_only: {})",
            manifest.snapshot_id, manifest.version, manifest.schema_only
        );

        manifest.validate_layout().map_err(|reason| {
            crate::data::import_v2::error::InvalidPackedSnapshotSnafu { reason }.build()
        })?;
        let schema_dir = manifest.schema_dir().context(SnapshotNotPublishedSnafu)?;
        let capabilities = if manifest.is_packed() {
            let capabilities = self
                .database_client
                .capabilities()
                .await
                .context(crate::data::import_v2::error::DatabaseSnafu)?;
            capabilities
                .require("metric_packed_import")
                .context(crate::data::import_v2::error::DatabaseSnafu)?;
            Some(capabilities)
        } else {
            None
        };

        info!("Snapshot contains {} schema(s)", manifest.schemas.len());

        // 2. Determine schemas to import
        let schemas_to_import = match &self.schemas {
            Some(filter) => canonicalize_schema_filter(filter, &manifest.schemas)?,
            None => manifest.schemas.clone(),
        };

        info!("Importing schemas: {:?}", schemas_to_import);

        // 3. Read DDL statements
        let ddl_statements = self
            .read_ddl_statements(&schema_dir, &schemas_to_import)
            .await?;

        info!("Generated {} DDL statements", ddl_statements.len());

        let data_tasks = if !manifest.schema_only && !manifest.chunks.is_empty() {
            validate_data_snapshot(self.storage.as_ref(), &manifest.chunks, &schemas_to_import)
                .await?;
            build_import_tasks(&manifest.chunks, &schemas_to_import)
        } else {
            Vec::new()
        };

        if manifest.is_packed() {
            crate::data::import_v2::packed::validate_snapshot(
                self.storage.as_ref(),
                &manifest,
                &schemas_to_import,
            )
            .await?;
        }

        // 4. Print the local plan before attempting advisory target checks.
        if self.dry_run {
            info!("Dry-run mode - DDL statements to execute:");
            print_line("");
            for (i, stmt) in ddl_statements.iter().enumerate() {
                print_line(&format!("-- Statement {}", i + 1));
                print_line(&format!("{};", stmt.sql));
                print_line("");
            }
            if !manifest.schema_only && !manifest.chunks.is_empty() {
                for line in format_data_import_plan(&manifest.chunks, &schemas_to_import) {
                    print_line(&line);
                }
                print_line("");
            }
            check_target_schemas(&self.database_client, &ddl_statements, &mut print_line).await;
            return Ok(());
        }

        let capabilities = match capabilities {
            Some(capabilities) => capabilities,
            None => self
                .database_client
                .capabilities()
                .await
                .context(crate::data::import_v2::error::DatabaseSnafu)?,
        };

        let mut resume_session = if !data_tasks.is_empty() {
            let state_paths = resolve_state_paths(
                self.state_path.as_deref(),
                &manifest.snapshot_id.to_string(),
                self.database_client.addr(),
                &self.catalog,
                &schemas_to_import,
            )?;
            Some(
                prepare_import_resume(ImportResumeConfig {
                    snapshot_id: manifest.snapshot_id.to_string(),
                    target_addr: self.database_client.addr().to_string(),
                    catalog: self.catalog.clone(),
                    schemas: schemas_to_import.clone(),
                    state_path: state_paths.path,
                    legacy_state_path: state_paths.legacy_path,
                    tasks: data_tasks,
                    task_parallelism: self.task_parallelism,
                })
                .await?,
            )
        } else {
            None
        };

        let skip_ddl = resume_session
            .as_ref()
            .map(|session| session.should_skip_ddl())
            .unwrap_or(false);

        // 5. Execute DDL unless a previous run already completed it.
        let ddl_executed = if skip_ddl {
            info!(
                "Existing import state has DDL marked completed; skipping DDL execution and resuming data import"
            );
            false
        } else {
            let executor = DdlExecutor::new(&self.database_client);
            executor
                .execute_strict(&ddl_statements, capabilities.supports("metric_batch_ddl"))
                .await?;
            if let Some(session) = resume_session.as_mut() {
                session.mark_ddl_completed().await?;
            }
            true
        };

        if let Some(resume_session) = resume_session {
            let executor = CopyDatabaseImportTaskExecutor {
                import: self,
                manifest: &manifest,
            };
            let progress = build_progress_reporter(self.progress);
            import_with_resume_session_with_progress(resume_session, &executor, progress.as_ref())
                .await?;
        }

        if ddl_executed {
            info!(
                "Import completed: {} DDL statements executed",
                ddl_statements.len()
            );
        } else {
            info!("Import completed: DDL execution skipped");
        }

        Ok(())
    }

    async fn read_ddl_statements(
        &self,
        schema_dir: &str,
        schemas: &[String],
    ) -> Result<Vec<DdlStatement>> {
        let mut statements = Vec::new();
        for schema in schemas {
            let path = ddl_path_in(schema_dir, schema);
            let content = self
                .storage
                .read_text(&path)
                .await
                .context(SnapshotStorageSnafu)?;
            statements.extend(
                iter_ddl_statements(&content).map(|sql| ddl_statement_for_schema(schema, sql)),
            );
        }

        Ok(statements)
    }
}

struct CopyDatabaseImportTaskExecutor<'a> {
    import: &'a Import,
    manifest: &'a Manifest,
}

#[async_trait]
impl ImportTaskExecutor for CopyDatabaseImportTaskExecutor<'_> {
    async fn import_task(&self, task: &ImportTaskKey) -> Result<()> {
        let source = build_copy_source(
            &self.import.snapshot_uri,
            &self.import.storage_config,
            &task.schema,
            task.chunk_id,
        )
        .context(ChunkImportFailedSnafu {
            chunk_id: task.chunk_id,
            schema: task.schema.clone(),
        })?;

        execute_copy_database_from(
            &self.import.database_client,
            &self.import.catalog,
            &task.schema,
            &source,
            self.manifest.format,
            self.manifest.is_packed(),
        )
        .await
        .context(ChunkImportFailedSnafu {
            chunk_id: task.chunk_id,
            schema: task.schema.clone(),
        })
    }

    async fn removed_chunks(&self, tasks: &[ImportTaskKey]) -> Result<BTreeSet<u32>> {
        if !self.manifest.is_incremental() {
            return Ok(BTreeSet::new());
        }
        let current = self
            .import
            .storage
            .read_manifest()
            .await
            .context(SnapshotStorageSnafu)?;
        let mut chunks: BTreeSet<_> = tasks.iter().map(|task| task.chunk_id).collect();
        // `create --force` replaces the snapshot and starts again at chunk 1.
        if current.snapshot_id == self.manifest.snapshot_id {
            for chunk in &current.chunks {
                chunks.remove(&chunk.id);
            }
        }
        Ok(chunks)
    }
}

#[cfg(test)]
fn parse_ddl_statements(content: &str) -> Vec<String> {
    iter_ddl_statements(content).collect()
}

pub(crate) fn iter_ddl_statements(content: &str) -> impl Iterator<Item = String> + '_ {
    let mut chars = content.chars().peekable();
    let mut in_single_quote = false;
    let mut in_double_quote = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;

    std::iter::from_fn(move || {
        let mut current = String::new();
        while let Some(ch) = chars.next() {
            if in_line_comment {
                if ch == '\n' {
                    in_line_comment = false;
                    current.push('\n');
                }
                continue;
            }

            if in_block_comment {
                if ch == '*' && chars.peek() == Some(&'/') {
                    chars.next();
                    in_block_comment = false;
                }
                continue;
            }

            if in_single_quote {
                current.push(ch);
                if ch == '\'' {
                    if chars.peek() == Some(&'\'') {
                        current.push(chars.next().expect("peeked quote must exist"));
                    } else {
                        in_single_quote = false;
                    }
                }
                continue;
            }

            if in_double_quote {
                current.push(ch);
                if ch == '"' {
                    if chars.peek() == Some(&'"') {
                        current.push(chars.next().expect("peeked quote must exist"));
                    } else {
                        in_double_quote = false;
                    }
                }
                continue;
            }

            match ch {
                '-' if chars.peek() == Some(&'-') => {
                    chars.next();
                    in_line_comment = true;
                }
                '/' if chars.peek() == Some(&'*') => {
                    chars.next();
                    in_block_comment = true;
                }
                '\'' => {
                    in_single_quote = true;
                    current.push(ch);
                }
                '"' => {
                    in_double_quote = true;
                    current.push(ch);
                }
                ';' => {
                    let statement = current.trim();
                    if !statement.is_empty() {
                        return Some(statement.to_string());
                    }
                    current.clear();
                }
                _ => current.push(ch),
            }
        }

        let statement = current.trim();
        (!statement.is_empty()).then(|| statement.to_string())
    })
}

fn ddl_statement_for_schema(schema: &str, sql: String) -> DdlStatement {
    if is_schema_scoped_statement(&sql) {
        DdlStatement::with_execution_schema(sql, schema.to_string())
    } else {
        DdlStatement::new(sql)
    }
}

fn is_schema_scoped_statement(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    if !starts_with_keyword(trimmed, "CREATE") {
        return false;
    }

    let Some(rest) = trimmed.get("CREATE".len()..) else {
        return false;
    };
    let mut rest = rest.trim_start();
    if starts_with_keyword(rest, "OR") {
        let Some(next) = rest.get("OR".len()..) else {
            return false;
        };
        rest = next.trim_start();
        if !starts_with_keyword(rest, "REPLACE") {
            return false;
        }
        let Some(next) = rest.get("REPLACE".len()..) else {
            return false;
        };
        rest = next.trim_start();
    }

    if starts_with_keyword(rest, "EXTERNAL") {
        let Some(next) = rest.get("EXTERNAL".len()..) else {
            return false;
        };
        rest = next.trim_start();
    }

    starts_with_keyword(rest, "TABLE") || starts_with_keyword(rest, "VIEW")
}

fn starts_with_keyword(input: &str, keyword: &str) -> bool {
    input
        .get(0..keyword.len())
        .map(|s| s.eq_ignore_ascii_case(keyword))
        .unwrap_or(false)
        && input
            .as_bytes()
            .get(keyword.len())
            .map(|b| !b.is_ascii_alphanumeric() && *b != b'_')
            .unwrap_or(true)
}

fn canonicalize_schema_filter(
    filter: &[String],
    manifest_schemas: &[String],
) -> Result<Vec<String>> {
    let mut selected = Vec::new();
    let mut seen = HashSet::new();

    for schema in filter {
        match resolve_requested_schema(schema, manifest_schemas, |stored, requested| {
            stored.eq_ignore_ascii_case(requested)
        }) {
            Ok((name, legacy_warning)) => {
                if let Some(warning) = legacy_warning {
                    warn!("{warning}");
                }
                if seen.insert(name.clone()) {
                    selected.push(name.clone());
                }
            }
            Err(candidates) => {
                return SchemaNotInSnapshotSnafu {
                    schema: schema.clone(),
                    candidates,
                }
                .fail();
            }
        }
    }

    Ok(selected)
}

fn validate_chunk_statuses(chunks: &[ChunkMeta]) -> Result<()> {
    let invalid_chunk = chunks
        .iter()
        .find(|chunk| !matches!(chunk.status, ChunkStatus::Completed | ChunkStatus::Skipped));

    if let Some(chunk) = invalid_chunk {
        return IncompleteSnapshotSnafu {
            chunk_id: chunk.id,
            status: chunk.status,
        }
        .fail();
    }

    Ok(())
}

fn format_data_import_plan(chunks: &[ChunkMeta], schemas: &[String]) -> Vec<String> {
    let mut lines = vec!["-- Data import plan:".to_string()];
    for chunk in chunks {
        lines.push(format!("-- Chunk {}: {:?}", chunk.id, chunk.status));
        for schema in schemas {
            if chunk_has_schema_files(chunk, schema) {
                lines.push(format!("--   {} -> COPY DATABASE FROM", schema));
            }
        }
    }
    lines
}

async fn validate_data_snapshot(
    storage: &dyn SnapshotStorage,
    chunks: &[ChunkMeta],
    schemas: &[String],
) -> Result<()> {
    validate_chunk_statuses(chunks)?;
    let actual_prefixes = collect_chunk_data_prefixes(storage).await?;

    for chunk in chunks {
        if chunk.status == ChunkStatus::Skipped {
            continue;
        }
        if chunk.files.is_empty() {
            return EmptyChunkManifestSnafu { chunk_id: chunk.id }.fail();
        }
        for schema in schemas {
            validate_chunk_schema_files(chunk, schema, &actual_prefixes)?;
        }
    }

    Ok(())
}

async fn collect_chunk_data_prefixes(storage: &dyn SnapshotStorage) -> Result<HashSet<String>> {
    let files = storage
        .list_files_recursive("data/")
        .await
        .context(SnapshotStorageSnafu)?;
    let mut prefixes = HashSet::new();

    for path in files {
        let normalized = path.trim_start_matches('/');
        let mut parts = normalized.splitn(4, '/');
        let Some(root) = parts.next() else {
            continue;
        };
        let Some(schema) = parts.next() else {
            continue;
        };
        let Some(chunk_id) = parts.next() else {
            continue;
        };
        if root != "data" {
            continue;
        }
        prefixes.insert(format!("data/{schema}/{chunk_id}/"));
    }

    Ok(prefixes)
}

fn validate_chunk_schema_files(
    chunk: &ChunkMeta,
    schema: &str,
    actual_prefixes: &HashSet<String>,
) -> Result<bool> {
    if !chunk_has_schema_files(chunk, schema) {
        return Ok(false);
    }

    let prefix = data_dir_for_schema_chunk(schema, chunk.id);
    if !actual_prefixes.contains(&prefix) {
        return MissingChunkDataSnafu {
            chunk_id: chunk.id,
            schema: schema.to_string(),
            path: prefix,
        }
        .fail();
    }

    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use async_trait::async_trait;
    use serde_json::json;

    use super::*;
    use crate::data::export_v2::incremental::tests::{
        decode, sample_manifest, unpublished_manifest,
    };
    use crate::data::export_v2::manifest::{ChunkMeta, ChunkStatus, Manifest, TimeRange};
    use crate::data::export_v2::schema::SchemaSnapshot;
    use crate::data::schema_export::tests::{records, start_mock_sql_server};
    use crate::data::snapshot_storage::SnapshotStorage;

    struct StubStorage {
        manifest: Manifest,
        files_by_prefix: HashMap<String, Vec<String>>,
    }

    #[async_trait]
    impl SnapshotStorage for StubStorage {
        async fn exists(&self) -> crate::data::export_v2::error::Result<bool> {
            Ok(true)
        }

        async fn read_manifest(&self) -> crate::data::export_v2::error::Result<Manifest> {
            Ok(self.manifest.clone())
        }

        async fn file_size(
            &self,
            _path: &str,
        ) -> crate::data::export_v2::error::Result<Option<u64>> {
            unimplemented!("not needed in import_v2::command tests")
        }

        async fn write_manifest(
            &self,
            _manifest: &Manifest,
        ) -> crate::data::export_v2::error::Result<()> {
            unimplemented!("not needed in import_v2::command tests")
        }

        async fn read_text(&self, _path: &str) -> crate::data::export_v2::error::Result<String> {
            Ok("CREATE TABLE t (ts TIMESTAMP TIME INDEX);".to_string())
        }

        async fn write_text(
            &self,
            _path: &str,
            _content: &str,
        ) -> crate::data::export_v2::error::Result<()> {
            unimplemented!("not needed in import_v2::command tests")
        }

        async fn write_schema(
            &self,
            _schema_dir: &str,
            _snapshot: &SchemaSnapshot,
        ) -> crate::data::export_v2::error::Result<()> {
            unimplemented!("not needed in import_v2::command tests")
        }

        async fn create_dir_all(&self, _path: &str) -> crate::data::export_v2::error::Result<()> {
            unimplemented!("not needed in import_v2::command tests")
        }

        async fn list_files_recursive(
            &self,
            prefix: &str,
        ) -> crate::data::export_v2::error::Result<Vec<String>> {
            Ok(self
                .files_by_prefix
                .iter()
                .filter(|(candidate, _)| candidate.starts_with(prefix))
                .flat_map(|(_, files)| files.clone())
                .collect())
        }

        async fn list_file_sizes_recursive(
            &self,
            _prefix: &str,
        ) -> crate::data::export_v2::error::Result<Vec<(String, u64)>> {
            unimplemented!("not needed in import_v2::command tests")
        }

        async fn list_id_dirs(
            &self,
            _prefix: &str,
        ) -> crate::data::export_v2::error::Result<Vec<u32>> {
            unimplemented!("not needed in import_v2::command tests")
        }

        async fn copy_file(
            &self,
            _from: &str,
            _to: &str,
        ) -> crate::data::export_v2::error::Result<()> {
            unimplemented!("not needed in import_v2::command tests")
        }

        async fn delete_dir(&self, _path: &str) -> crate::data::export_v2::error::Result<()> {
            unimplemented!("not needed in import_v2::command tests")
        }

        async fn delete_snapshot(&self) -> crate::data::export_v2::error::Result<()> {
            unimplemented!("not needed in import_v2::command tests")
        }
    }

    async fn dry_run_output(mut import: Import) -> String {
        import.dry_run = true;
        let mut lines = Vec::new();
        import
            .run_with_output(|line| lines.push(line.to_owned()))
            .await
            .unwrap();
        lines.join("\n")
    }

    #[tokio::test]
    async fn dry_run_reports_dropped_column_without_importing() {
        let tables = json!({"records": {
            "schema": {"column_schemas": [{"name": "table_name", "data_type": "String"}]},
            "rows": [["metrics"], ["unrelated"], ["a.b"]], "total_rows": 3
        }});
        let targets = [
            records("a.b", r#"CREATE TABLE "a.b" (ts TIMESTAMP TIME INDEX)"#),
            records("metrics", "CREATE TABLE metrics (ts TIMESTAMP TIME INDEX)"),
        ];
        let (client, server) = start_mock_sql_server(vec![
            (
                200,
                json!({"output": [tables], "execution_time_ms": 0}).to_string(),
            ),
            (
                200,
                json!({"output": targets, "execution_time_ms": 0}).to_string(),
            ),
        ])
        .await;
        let dir = tempfile::tempdir().unwrap();
        let uri = url::Url::from_file_path(dir.path()).unwrap();
        let storage = OpenDalStorage::from_uri(uri.as_str(), &Default::default()).unwrap();
        let manifest = Manifest::new_schema_only("catalog".into(), vec!["public".into()]);
        storage.write_manifest(&manifest).await.unwrap();
        storage
            .write_text(
                &ddl_path_in("schema", "public"),
                r#"CREATE TABLE IF NOT EXISTS metrics (ts TIMESTAMP TIME INDEX, cpu DOUBLE);
                   CREATE TABLE new_table (ts TIMESTAMP TIME INDEX);
                   CREATE TABLE "public"."a.b" (ts TIMESTAMP TIME INDEX);
                   CREATE VIEW v AS SELECT * FROM metrics;"#,
            )
            .await
            .unwrap();

        let mut import = import_against(client.addr(), manifest, vec![], None);
        import.catalog = client.catalog().to_string();
        import.storage = Box::new(storage);
        import.database_client = client;
        let output = dry_run_output(import).await;
        assert!(
            output.contains(
                r#""public"."metrics": column "cpu" is missing on the target. Import does not add the column and drops any data for it."#
            ),
            "{output}"
        );
        assert_eq!(output.matches("-- Target schema").count(), 1);
        assert!(output.contains("CREATE TABLE new_table"));
        let queries = server.await.unwrap();
        assert_eq!(queries.len(), 2);
        assert!(queries[0].contains("information_schema.tables"));
        assert!(queries[0].contains("table_catalog = 'catalog' AND table_schema = 'public'"));
        assert_eq!(
            queries[1],
            "SHOW CREATE TABLE \"catalog\".\"public\".\"a.b\";\n\
             SHOW CREATE TABLE \"catalog\".\"public\".\"metrics\";\n"
        );
    }

    #[tokio::test]
    async fn dry_run_keeps_local_plan_when_target_query_fails() {
        let server = RecordingServer::start().await;
        let files = vec!["data/public/1/t.parquet".to_string()];
        let manifest = data_manifest(
            "01234567-89ab-cdef-0123-456789abcdef",
            vec!["public".into()],
            files.clone(),
        );
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        let mut import = import_against(&server.address, manifest, files, None);
        import.state_path = Some(state.clone());

        let output = dry_run_output(import).await;
        assert!(output.contains("CREATE TABLE t "));
        assert!(output.contains("public -> COPY DATABASE FROM"));
        assert!(output.contains("Target schema checks skipped"));
        assert_eq!(server.finish().await, ["POST /v1/sql HTTP/1.1"]);
        assert!(!state.exists());
    }

    #[tokio::test]
    async fn unpublished_snapshot_is_rejected_before_any_request() {
        use crate::data::import_v2::error::Error;

        let server = RecordingServer::start().await;
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        let mut import = import_against(
            &server.address,
            decode(&unpublished_manifest()).unwrap(),
            vec![],
            None,
        );
        import.state_path = Some(state.clone());

        let error = import.run().await.unwrap_err();
        assert!(
            matches!(error, Error::SnapshotNotPublished { .. }),
            "{error:?}"
        );
        assert!(server.finish().await.is_empty());
        assert!(!state.exists());
    }

    #[tokio::test]
    async fn pending_run_is_not_imported() {
        let dir = tempfile::tempdir().unwrap();
        let uri = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = OpenDalStorage::from_uri(uri.as_str(), &Default::default()).unwrap();
        let manifest = decode(&sample_manifest()).unwrap();
        storage.write_manifest(&manifest).await.unwrap();
        for (schema_id, table) in [(41, "published"), (42, "staged")] {
            storage
                .write_text(
                    &ddl_path_in(&format!("schema/{schema_id}"), "public"),
                    &format!("CREATE TABLE {table} (ts TIMESTAMP TIME INDEX);"),
                )
                .await
                .unwrap();
        }
        let pending = manifest.incremental.as_ref().unwrap().pending.as_ref();
        let pending_files = pending.unwrap().chunks.iter().flat_map(|c| &c.files);
        let published_files = manifest.chunks.iter().map(|c| &c.files);
        for file in published_files.chain(pending_files).flatten() {
            storage.write_text(file, "").await.unwrap();
        }

        let server = RecordingServer::start().await;
        let mut import = import_against(&server.address, manifest, vec![], None);
        import.storage = Box::new(storage);
        let output = dry_run_output(import).await;
        assert!(output.contains("CREATE TABLE published"), "{output}");
        assert!(!output.contains("CREATE TABLE staged"), "{output}");
        assert!(
            output.contains(
                "-- Chunk 1: Skipped\n\
                 -- Chunk 2: Completed\n--   public -> COPY DATABASE FROM\n\
                 -- Chunk 3: Completed\n--   public -> COPY DATABASE FROM\n\n"
            ),
            "{output}"
        );
    }

    #[tokio::test]
    async fn removed_chunks_compares_the_published_chunks() {
        let manifest = decode(&sample_manifest()).unwrap();
        let tasks = build_import_tasks(&manifest.chunks, &manifest.schemas);
        let removed = async |manifest: &Manifest, current: Manifest| {
            let import = import_against("127.0.0.1:0", current, vec![], None);
            let executor = CopyDatabaseImportTaskExecutor {
                import: &import,
                manifest,
            };
            let chunks = executor.removed_chunks(&tasks).await.unwrap();
            chunks.into_iter().collect::<Vec<_>>()
        };

        let mut current = manifest.clone();
        current.incremental.as_mut().unwrap().pending = None;
        let mut appended = ChunkMeta::new(4, TimeRange::unbounded());
        appended.status = ChunkStatus::Completed;
        current.chunks.push(appended);
        // No data was read from the skipped chunk 1.
        current.chunks.remove(0);
        assert!(removed(&manifest, current.clone()).await.is_empty());

        current.chunks.remove(0);
        assert_eq!(removed(&manifest, current.clone()).await, [2]);

        let mut recreated = manifest.clone();
        recreated.snapshot_id = uuid::Uuid::new_v4();
        assert_eq!(removed(&manifest, recreated).await, [2, 3]);

        let mut version_1 = manifest.clone();
        version_1.version = 1;
        assert!(removed(&version_1, current).await.is_empty());
    }

    #[tokio::test]
    async fn packed_capability_failure_precedes_ddl_reads_and_state_writes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 4096];
            let n = socket.read(&mut request).await.unwrap();
            assert!(String::from_utf8_lossy(&request[..n]).starts_with("GET /v1/capabilities "));
            socket
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                )
                .await
                .unwrap();
        });
        let dir = tempfile::tempdir().unwrap();
        let state_path = dir.path().join("state.json");
        let mut manifest = Manifest::new_schema_only("greptime".into(), vec!["public".into()]);
        manifest.version = 2;
        manifest.data_layout = Some("metric-parquet-packs".into());
        let import = Import {
            catalog: "greptime".into(),
            schemas: None,
            dry_run: false,
            progress: ProgressMode::default(),
            task_parallelism: 1,
            state_path: Some(state_path.clone()),
            snapshot_uri: "file:///unused".into(),
            storage_config: Default::default(),
            storage: Box::new(StubStorage {
                manifest,
                files_by_prefix: Default::default(),
            }),
            database_client: DatabaseClient::new(
                address.to_string(),
                "greptime".into(),
                None,
                std::time::Duration::from_secs(5),
                None,
                true,
            ),
        };
        assert!(import.run().await.is_err());
        assert!(!state_path.exists());
        server.await.unwrap();
    }

    /// Serializes tests that override or read `HOME`, which decides the default
    /// checkpoint directory.
    static HOME_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn use_home(home: &std::path::Path) {
        // Safety: nextest runs each test in its own process, and the tests that
        // touch `HOME` hold `HOME_LOCK` for their whole duration.
        unsafe { std::env::set_var("HOME", home) };
    }

    struct RecordingServer {
        address: String,
        requests: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        stop: tokio::sync::oneshot::Sender<()>,
        handle: tokio::task::JoinHandle<()>,
    }

    impl RecordingServer {
        async fn start() -> Self {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let recorded = requests.clone();
            let (stop, mut stopped) = tokio::sync::oneshot::channel();
            let handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut stopped => break,
                        accepted = listener.accept() => {
                            let Ok((mut socket, _)) = accepted else { break };
                            let mut buffer = vec![0; 4096];
                            let Ok(read) = socket.read(&mut buffer).await else { continue };
                            let request = String::from_utf8_lossy(&buffer[..read]).to_string();
                            let first_line = request.lines().next().unwrap_or_default().to_string();
                            recorded.lock().unwrap().push(first_line.clone());
                            // 404 tells the client "no capabilities", which is
                            // the empty set; everything else is unexpected and
                            // is recorded so the test can assert on it.
                            let response: &[u8] = if first_line
                                .starts_with("GET /v1/capabilities ")
                            {
                                b"HTTP/1.1 404 Not Found\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
                            } else {
                                b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
                            };
                            let _ = socket.write_all(response).await;
                        }
                    }
                }
            });
            Self {
                address,
                requests,
                stop,
                handle,
            }
        }

        async fn finish(self) -> Vec<String> {
            let _ = self.stop.send(());
            let _ = self.handle.await;
            self.requests.lock().unwrap().clone()
        }
    }

    fn import_against(
        address: &str,
        manifest: Manifest,
        data_files: Vec<String>,
        schemas: Option<Vec<String>>,
    ) -> Import {
        Import {
            catalog: "greptime".into(),
            schemas,
            dry_run: false,
            progress: ProgressMode::default(),
            task_parallelism: 1,
            state_path: None,
            snapshot_uri: "file:///unused".into(),
            storage_config: Default::default(),
            storage: Box::new(StubStorage {
                manifest,
                files_by_prefix: HashMap::from([("data/".to_string(), data_files)]),
            }),
            database_client: DatabaseClient::new(
                address.to_string(),
                "greptime".into(),
                None,
                std::time::Duration::from_secs(5),
                None,
                true,
            ),
        }
    }

    fn data_manifest(snapshot_id: &str, schemas: Vec<String>, files: Vec<String>) -> Manifest {
        let mut manifest = Manifest::new_schema_only("greptime".into(), schemas);
        manifest.snapshot_id = uuid::Uuid::parse_str(snapshot_id).unwrap();
        manifest.schema_only = false;
        let mut chunk = ChunkMeta::new(1, TimeRange::unbounded());
        chunk.status = ChunkStatus::Completed;
        chunk.files = files;
        manifest.chunks = vec![chunk];
        manifest
    }

    /// Freezes a checkpoint in the format the folding CLI wrote.
    fn freeze_parent_checkpoint(
        path: &std::path::Path,
        snapshot_id: &str,
        address: &str,
        schemas: Vec<&str>,
        tasks: Vec<(u32, &str, &str)>,
    ) -> Vec<u8> {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let tasks = tasks
            .into_iter()
            .map(|(chunk_id, schema, status)| {
                serde_json::json!({ "chunk_id": chunk_id, "schema": schema, "status": status })
            })
            .collect::<Vec<_>>();
        let bytes = serde_json::to_vec(&serde_json::json!({
            "snapshot_id": snapshot_id,
            "target_addr": address,
            "catalog": "greptime",
            "schemas": schemas,
            "ddl_completed": true,
            "updated_at": "2026-01-01T00:00:00Z",
            "tasks": tasks,
        }))
        .unwrap();
        std::fs::write(path, &bytes).unwrap();
        bytes
    }

    #[tokio::test]
    // The lock guards the process-global `HOME` for the whole test; an
    // async-aware mutex would not change that requirement.
    #[allow(clippy::await_holding_lock)]
    async fn parent_checkpoint_at_the_legacy_default_path_blocks_the_restore() {
        let _guard = HOME_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        let home = tempfile::tempdir().unwrap();
        use_home(home.path());

        let server = RecordingServer::start().await;
        let address = server.address.clone();
        let snapshot_id = "6f0d1a5c-2b7e-4a1e-9c1e-1b2c3d4e5f60";
        let legacy_path = crate::data::import_v2::state::legacy_default_state_path(
            snapshot_id,
            &address,
            "greptime",
            &["Prod".to_string()],
        )
        .unwrap();
        let frozen = freeze_parent_checkpoint(
            &legacy_path,
            snapshot_id,
            &address,
            vec!["prod"],
            vec![(1, "Prod", "completed"), (2, "Prod", "pending")],
        );

        let import = import_against(
            &address,
            data_manifest(
                snapshot_id,
                vec!["Prod".into()],
                vec!["data/Prod/1/file.parquet".into()],
            ),
            vec!["data/Prod/1/file.parquet".into()],
            Some(vec!["Prod".into()]),
        );
        let error = import
            .run()
            .await
            .expect_err("a legacy checkpoint must stop the restore")
            .to_string();

        let requests = server.finish().await;
        assert!(
            error.contains("Legacy checkpoint found; finish this restore with the old CLI."),
            "{error}"
        );
        assert_no_ddl_or_copy(&requests);
        assert_eq!(
            frozen,
            std::fs::read(&legacy_path).unwrap(),
            "the legacy checkpoint must be left untouched"
        );
        let exact_path =
            default_state_path(snapshot_id, &address, "greptime", &["Prod".to_string()]).unwrap();
        assert_ne!(legacy_path, exact_path);
        assert!(
            !exact_path.exists(),
            "no checkpoint may be created for this restore"
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn folded_task_keys_are_never_adopted_from_a_parent_checkpoint() {
        let _guard = HOME_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        let home = tempfile::tempdir().unwrap();
        use_home(home.path());

        let server = RecordingServer::start().await;
        let address = server.address.clone();
        let snapshot_id = "7f0d1a5c-2b7e-4a1e-9c1e-1b2c3d4e5f61";
        // `prod` folds to `prod`, so the exact and legacy identities coincide:
        // the parent file sits exactly where this run looks, and must not be
        // adopted because its tasks name `Prod`.
        let path =
            default_state_path(snapshot_id, &address, "greptime", &["prod".to_string()]).unwrap();
        let frozen = freeze_parent_checkpoint(
            &path,
            snapshot_id,
            &address,
            vec!["prod"],
            vec![(1, "Prod", "completed"), (2, "Prod", "pending")],
        );

        let import = import_against(
            &address,
            data_manifest(
                snapshot_id,
                vec!["prod".into()],
                vec!["data/prod/1/file.parquet".into()],
            ),
            vec!["data/prod/1/file.parquet".into()],
            Some(vec!["prod".into()]),
        );
        let error = import
            .run()
            .await
            .expect_err("folded task keys must not be adopted")
            .to_string();

        let requests = server.finish().await;
        assert!(error.contains("task set differs"), "{error}");
        assert_no_ddl_or_copy(&requests);
        assert_eq!(
            frozen,
            std::fs::read(&path).unwrap(),
            "the parent checkpoint must be left untouched"
        );
    }

    /// Proves the restore stopped before executing anything: the only request a
    /// non-packed import makes up to the checkpoint decision is the capability
    /// probe.
    fn assert_no_ddl_or_copy(requests: &[String]) {
        assert_eq!(
            vec!["GET /v1/capabilities HTTP/1.1".to_string()],
            requests,
            "no DDL/COPY may run before the checkpoint decision"
        );
    }

    fn parse_command(extra: &[&str]) -> ImportV2Command {
        let mut args = vec![
            "import-v2",
            "--addr",
            "127.0.0.1:4000",
            "--from",
            "file:///tmp/snapshot",
        ];
        args.extend_from_slice(extra);
        ImportV2Command::try_parse_from(args).expect("command should parse")
    }

    #[test]
    fn test_progress_mode_defaults_to_auto() {
        assert_eq!(parse_command(&[]).progress, ProgressMode::Auto);
    }

    #[test]
    fn test_progress_mode_parses_explicit_values() {
        assert_eq!(
            parse_command(&["--progress", "always"]).progress,
            ProgressMode::Always
        );
        assert_eq!(
            parse_command(&["--progress", "never"]).progress,
            ProgressMode::Never
        );
        assert_eq!(
            parse_command(&["--progress", "auto"]).progress,
            ProgressMode::Auto
        );
    }

    #[test]
    fn test_progress_mode_rejects_unknown_value() {
        assert!(
            ImportV2Command::try_parse_from([
                "import-v2",
                "--addr",
                "127.0.0.1:4000",
                "--from",
                "file:///tmp/snapshot",
                "--progress",
                "bogus",
            ])
            .is_err()
        );
    }

    #[test]
    fn test_task_parallelism_defaults_to_one() {
        assert_eq!(parse_command(&[]).task_parallelism, 1);
    }

    #[test]
    fn test_task_parallelism_parses_valid_values() {
        assert_eq!(
            parse_command(&["--task-parallelism", "2"]).task_parallelism,
            2
        );
        assert_eq!(
            parse_command(&["--task-parallelism", "64"]).task_parallelism,
            64
        );
    }

    #[test]
    fn test_state_path_defaults_to_none() {
        assert_eq!(parse_command(&[]).state_path, None);
    }

    #[test]
    fn test_state_path_parses_explicit_value() {
        assert_eq!(
            parse_command(&["--state-path", "/tmp/import_state.json"]).state_path,
            Some(PathBuf::from("/tmp/import_state.json"))
        );
    }

    #[test]
    fn test_resolve_state_path_prefers_override() {
        let override_path = PathBuf::from("/tmp/custom_import_state.json");
        let resolved = resolve_state_paths(
            Some(override_path.as_path()),
            "snapshot-1",
            "127.0.0.1:4000",
            "greptime",
            &["Prod".to_string()],
        )
        .unwrap();
        assert_eq!(resolved.path, override_path);
        assert_eq!(None, resolved.legacy_path);
    }

    #[test]
    fn test_resolve_state_path_uses_default_when_absent() {
        let _guard = HOME_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        let resolved = resolve_state_paths(
            None,
            "snapshot-1",
            "127.0.0.1:4000",
            "greptime",
            &["public".to_string()],
        )
        .unwrap();
        let expected = default_state_path(
            "snapshot-1",
            "127.0.0.1:4000",
            "greptime",
            &["public".to_string()],
        )
        .unwrap();
        assert_eq!(resolved.path, expected);
        // A selection without case variance derives one identity, so there is
        // no separate legacy path to check.
        assert_eq!(None, resolved.legacy_path);
    }

    #[test]
    fn test_resolve_state_paths_adds_legacy_candidate_only_when_it_differs() {
        let _guard = HOME_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        let resolved = resolve_state_paths(
            None,
            "snapshot-1",
            "127.0.0.1:4000",
            "greptime",
            &["Prod".to_string()],
        )
        .unwrap();
        let expected_path = default_state_path(
            "snapshot-1",
            "127.0.0.1:4000",
            "greptime",
            &["Prod".to_string()],
        )
        .unwrap();
        let expected_legacy = legacy_default_state_path(
            "snapshot-1",
            "127.0.0.1:4000",
            "greptime",
            &["Prod".to_string()],
        )
        .unwrap();

        assert_eq!(resolved.path, expected_path);
        assert_eq!(resolved.legacy_path, Some(expected_legacy));
        assert_ne!(
            resolved.path,
            resolved.legacy_path.clone().unwrap(),
            "the folded identity must live at a different checkpoint"
        );
    }

    #[test]
    fn test_task_parallelism_rejects_invalid_values() {
        for value in ["0", "65", "abc"] {
            assert!(
                ImportV2Command::try_parse_from([
                    "import-v2",
                    "--addr",
                    "127.0.0.1:4000",
                    "--from",
                    "file:///tmp/snapshot",
                    "--task-parallelism",
                    value,
                ])
                .is_err(),
                "value {value} should be rejected"
            );
        }
    }

    #[test]
    fn test_parse_ddl_statements() {
        let content = r#"
-- Schema: public
CREATE DATABASE public;
CREATE TABLE t (ts TIMESTAMP TIME INDEX, host STRING, PRIMARY KEY (host)) ENGINE=mito;

-- comment
CREATE VIEW v AS SELECT * FROM t;
"#;
        let statements = parse_ddl_statements(content);
        assert_eq!(statements.len(), 3);
        assert!(statements[0].starts_with("CREATE DATABASE public"));
        assert!(statements[1].starts_with("CREATE TABLE t"));
        assert!(statements[2].starts_with("CREATE VIEW v"));
    }

    #[test]
    fn test_parse_ddl_statements_preserves_semicolons_in_string_literals() {
        let content = r#"
CREATE TABLE t (
    host STRING DEFAULT 'a;b'
);
CREATE VIEW v AS SELECT ';' AS marker;
"#;

        let statements = parse_ddl_statements(content);

        assert_eq!(statements.len(), 2);
        assert!(statements[0].contains("'a;b'"));
        assert!(statements[1].contains("';' AS marker"));
    }

    #[test]
    fn test_parse_ddl_statements_handles_comments_without_splitting() {
        let content = r#"
-- leading comment
CREATE TABLE t (ts TIMESTAMP TIME INDEX); /* block; comment */
CREATE VIEW v AS SELECT 1;
"#;

        let statements = parse_ddl_statements(content);

        assert_eq!(statements.len(), 2);
        assert!(statements[0].starts_with("CREATE TABLE t"));
        assert!(statements[1].starts_with("CREATE VIEW v"));
    }

    #[test]
    fn test_canonicalize_schema_filter_selects_exact_names() {
        let filter = vec!["prod".to_string(), "Prod".to_string(), "prod".to_string()];
        let manifest_schemas = vec![
            "Prod".to_string(),
            "prod".to_string(),
            "test_db".to_string(),
        ];

        let canonicalized = canonicalize_schema_filter(&filter, &manifest_schemas).unwrap();

        assert_eq!(canonicalized, vec!["prod", "Prod"]);
    }

    #[test]
    fn test_canonicalize_schema_filter_accepts_a_unique_legacy_match() {
        let _guard = HOME_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        let filter = vec!["TEST_DB".to_string()];
        let manifest_schemas = vec!["test_db".to_string(), "public".to_string()];

        let selected = canonicalize_schema_filter(&filter, &manifest_schemas)
            .expect("a unique legacy match is accepted");

        assert_eq!(selected, vec!["test_db"]);

        // The resolved name is the stored spelling, so the import identity is
        // the same as the one an explicit `test_db` derives.
        assert_eq!(
            default_state_path("snapshot-1", "127.0.0.1:4000", "greptime", &selected),
            default_state_path(
                "snapshot-1",
                "127.0.0.1:4000",
                "greptime",
                &["test_db".to_string()]
            ),
        );
    }

    #[test]
    fn test_canonicalize_schema_filter_rejects_an_ambiguous_legacy_match() {
        let filter = vec!["PROD".to_string()];
        let manifest_schemas = vec!["Prod".to_string(), "prod".to_string()];

        let error = canonicalize_schema_filter(&filter, &manifest_schemas)
            .expect_err("an ambiguous match must not be guessed")
            .to_string();

        assert!(error.contains("PROD"), "{error}");
        assert!(error.contains("Prod, prod"), "{error}");
    }

    #[test]
    fn test_canonicalize_schema_filter_rejects_missing_schema() {
        let filter = vec!["missing".to_string()];
        let manifest_schemas = vec!["test_db".to_string()];

        let error = canonicalize_schema_filter(&filter, &manifest_schemas)
            .expect_err("missing schema should fail")
            .to_string();

        assert!(error.contains("missing"));
    }

    #[test]
    fn test_ddl_statement_for_schema_create_table_uses_execution_schema() {
        let stmt = ddl_statement_for_schema(
            "test_db",
            "CREATE TABLE metrics (ts TIMESTAMP TIME INDEX) ENGINE=mito".to_string(),
        );
        assert_eq!(stmt.execution_schema.as_deref(), Some("test_db"));
    }

    #[test]
    fn test_ddl_statement_for_schema_create_view_uses_execution_schema() {
        let stmt = ddl_statement_for_schema(
            "test_db",
            "CREATE VIEW metrics_view AS SELECT * FROM metrics".to_string(),
        );
        assert_eq!(stmt.execution_schema.as_deref(), Some("test_db"));
    }

    #[test]
    fn test_ddl_statement_for_schema_create_or_replace_view_uses_execution_schema() {
        let stmt = ddl_statement_for_schema(
            "test_db",
            "CREATE OR REPLACE VIEW metrics_view AS SELECT * FROM metrics".to_string(),
        );
        assert_eq!(stmt.execution_schema.as_deref(), Some("test_db"));
    }

    #[test]
    fn test_ddl_statement_for_schema_create_external_table_uses_execution_schema() {
        let stmt = ddl_statement_for_schema(
            "test_db",
            "CREATE EXTERNAL TABLE IF NOT EXISTS ext_metrics (ts TIMESTAMP TIME INDEX) ENGINE=file"
                .to_string(),
        );
        assert_eq!(stmt.execution_schema.as_deref(), Some("test_db"));
    }

    #[test]
    fn test_ddl_statement_for_schema_create_database_uses_public_context() {
        let stmt = ddl_statement_for_schema("test_db", "CREATE DATABASE test_db".to_string());
        assert_eq!(stmt.execution_schema, None);
    }

    #[test]
    fn test_starts_with_keyword_requires_word_boundary() {
        assert!(starts_with_keyword("CREATE TABLE t", "CREATE"));
        assert!(!starts_with_keyword("CREATED TABLE t", "CREATE"));
        assert!(!starts_with_keyword("TABLESPACE foo", "TABLE"));
    }

    #[test]
    fn test_validate_chunk_statuses_rejects_failed_chunk() {
        let mut failed = ChunkMeta::new(3, TimeRange::unbounded());
        failed.status = ChunkStatus::Failed;

        let error = validate_chunk_statuses(&[failed]).expect_err("failed chunk should error");
        assert!(error.to_string().contains("Incomplete snapshot"));
    }

    #[test]
    fn test_validate_chunk_statuses_accepts_completed_and_skipped_chunks() {
        let mut completed = ChunkMeta::new(1, TimeRange::unbounded());
        completed.status = ChunkStatus::Completed;
        let skipped = ChunkMeta::skipped(2, TimeRange::unbounded());

        assert!(validate_chunk_statuses(&[completed, skipped]).is_ok());
    }

    #[test]
    fn test_chunk_has_schema_files_matches_encoded_schema_prefix() {
        let mut chunk = ChunkMeta::new(7, TimeRange::unbounded());
        chunk.files = vec![
            "data/public/7/a.parquet".to_string(),
            "data/%E6%B5%8B%E8%AF%95/7/b.parquet".to_string(),
        ];

        assert!(chunk_has_schema_files(&chunk, "public"));
        assert!(chunk_has_schema_files(&chunk, "测试"));
        assert!(!chunk_has_schema_files(&chunk, "metrics"));
    }

    #[test]
    fn test_format_data_import_plan_includes_matching_schemas_only() {
        let mut completed = ChunkMeta::new(1, TimeRange::unbounded());
        completed.status = ChunkStatus::Completed;
        completed.files = vec![
            "data/public/1/a.parquet".to_string(),
            "data/%E6%B5%8B%E8%AF%95/1/b.parquet".to_string(),
        ];
        let skipped = ChunkMeta::skipped(2, TimeRange::unbounded());

        let lines = format_data_import_plan(
            &[completed, skipped],
            &[
                "public".to_string(),
                "测试".to_string(),
                "metrics".to_string(),
            ],
        );

        assert_eq!(lines[0], "-- Data import plan:");
        assert!(lines.contains(&"-- Chunk 1: Completed".to_string()));
        assert!(lines.contains(&"--   public -> COPY DATABASE FROM".to_string()));
        assert!(lines.contains(&"--   测试 -> COPY DATABASE FROM".to_string()));
        assert!(!lines.contains(&"--   metrics -> COPY DATABASE FROM".to_string()));
        assert!(lines.contains(&"-- Chunk 2: Skipped".to_string()));
    }

    #[tokio::test]
    async fn test_collect_chunk_data_prefixes_indexes_present_prefixes() {
        let storage = StubStorage {
            manifest: Manifest::new_schema_only("greptime".to_string(), vec!["public".to_string()]),
            files_by_prefix: HashMap::from([
                (
                    "data/public/7/".to_string(),
                    vec!["data/public/7/a.parquet".to_string()],
                ),
                (
                    "data/%E6%B5%8B%E8%AF%95/9/".to_string(),
                    vec!["data/%E6%B5%8B%E8%AF%95/9/b.parquet".to_string()],
                ),
            ]),
        };

        let prefixes = collect_chunk_data_prefixes(&storage).await.unwrap();

        assert!(prefixes.contains("data/public/7/"));
        assert!(prefixes.contains("data/%E6%B5%8B%E8%AF%95/9/"));
    }

    #[test]
    fn test_validate_chunk_schema_files_accepts_present_prefix() {
        let mut chunk = ChunkMeta::new(7, TimeRange::unbounded());
        chunk.files = vec!["data/public/7/a.parquet".to_string()];
        let actual_prefixes = HashSet::from(["data/public/7/".to_string()]);

        assert!(validate_chunk_schema_files(&chunk, "public", &actual_prefixes).unwrap());
    }

    #[test]
    fn test_validate_chunk_schema_files_rejects_missing_prefix() {
        let mut chunk = ChunkMeta::new(7, TimeRange::unbounded());
        chunk.files = vec!["data/public/7/a.parquet".to_string()];

        let error = validate_chunk_schema_files(&chunk, "public", &HashSet::new())
            .expect_err("missing chunk prefix should fail")
            .to_string();
        assert!(error.contains("marked completed but no files were found"));
    }

    #[test]
    fn test_validate_chunk_schema_files_skips_absent_schema() {
        let mut chunk = ChunkMeta::new(7, TimeRange::unbounded());
        chunk.files = vec!["data/public/7/a.parquet".to_string()];

        assert!(!validate_chunk_schema_files(&chunk, "metrics", &HashSet::new()).unwrap());
    }

    #[tokio::test]
    async fn test_validate_data_snapshot_rejects_failed_chunk_before_dry_run() {
        let mut failed = ChunkMeta::new(3, TimeRange::unbounded());
        failed.status = ChunkStatus::Failed;

        let storage = StubStorage {
            manifest: Manifest::new_schema_only("greptime".to_string(), vec!["public".to_string()]),
            files_by_prefix: HashMap::new(),
        };

        let error = validate_data_snapshot(&storage, &[failed], &["public".to_string()])
            .await
            .expect_err("failed chunk should reject dry-run validation")
            .to_string();
        assert!(error.contains("Incomplete snapshot"));
    }

    #[tokio::test]
    async fn test_validate_data_snapshot_rejects_missing_chunk_prefix_before_dry_run() {
        let mut completed = ChunkMeta::new(7, TimeRange::unbounded());
        completed.status = ChunkStatus::Completed;
        completed.files = vec!["data/public/7/a.parquet".to_string()];

        let storage = StubStorage {
            manifest: Manifest::new_schema_only("greptime".to_string(), vec!["public".to_string()]),
            files_by_prefix: HashMap::new(),
        };

        let error = validate_data_snapshot(&storage, &[completed], &["public".to_string()])
            .await
            .expect_err("missing chunk prefix should reject dry-run validation")
            .to_string();
        assert!(error.contains("marked completed but no files were found"));
    }

    #[tokio::test]
    async fn test_validate_data_snapshot_rejects_completed_chunk_with_empty_manifest() {
        let mut completed = ChunkMeta::new(7, TimeRange::unbounded());
        completed.status = ChunkStatus::Completed;

        let storage = StubStorage {
            manifest: Manifest::new_schema_only("greptime".to_string(), vec!["public".to_string()]),
            files_by_prefix: HashMap::new(),
        };

        let error = validate_data_snapshot(&storage, &[completed], &["public".to_string()])
            .await
            .expect_err("empty completed chunk should reject validation")
            .to_string();
        assert!(error.contains("file manifest is empty"));
    }
}
