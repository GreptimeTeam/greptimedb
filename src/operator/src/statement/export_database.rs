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

//! Request-scoped database export preparation. The frontend authorizes the entire
//! captured selection before preparation; these trusted methods do not check ACLs.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::time::Duration;

use common_datasource::file_format::Format;
use common_datasource::object_store::build_backend_for_write;
use common_datasource::packed_writer::{PackedTableWriter, PackedWriter, PackedWriterRef};
use common_meta::key::table_route::TableRouteValue;
use common_telemetry::{info, warn};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use object_store::ObjectStore;
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metric_engine_consts::{LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME};
use table::TableRef;
use table::metadata::TableType;
use table::requests::{CopyDatabaseRequest, CopyDirection, CopyTableRequest};
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::error::{self, InvalidDatabaseExportSnafu, Result};
use crate::statement::StatementExecutor;
use crate::statement::database_copy::{
    DatabaseExportFile, parse_parallelism_from_option_map, prepare_database_export_files,
    validate_database_directory, validate_database_export_layout,
};
use crate::statement::export_logical_tables::writers::{ExportWriteBudget, retain_error};
use crate::statement::export_logical_tables::{LogicalTableExport, LogicalTableExportLimits};
use crate::statement::export_timing::{format_export_summary, idle_parallelism_warning};

/// A validated request-scoped selection, not a metadata snapshot or an ACL token.
pub struct PreparedDatabaseExport {
    request: CopyDatabaseRequest,
    jobs: Vec<DatabaseExportJob>,
}

impl PreparedDatabaseExport {
    /// Inspect physical grouping through the integration testing adapter.
    #[cfg(feature = "testing")]
    pub fn job_count_for_test(&self) -> usize {
        self.jobs.len()
    }
}

fn is_packed_export(with: &HashMap<String, String>) -> bool {
    with.get("metric_data_layout")
        .is_some_and(|v| v == "packed")
}

enum DatabaseExportJob {
    Ordinary {
        table: TableRef,
        output: DatabaseExportFile,
    },
    Metric(LogicalTableExport),
}

impl StatementExecutor {
    /// Validate all jobs and destinations before executing any query or writer.
    /// Callers must authorize every captured table before calling this method.
    pub async fn prepare_database_export(
        &self,
        req: CopyDatabaseRequest,
        tables: Vec<TableRef>,
    ) -> Result<PreparedDatabaseExport> {
        if !is_packed_export(&req.with) {
            validate_database_export_layout(&req.with)?;
        }
        validate_database_directory(&req.location)?;
        let format = Format::try_from(&req.with).context(error::ParseFileFormatSnafu)?;
        ensure!(
            matches!(format, Format::Parquet(_)),
            error::UnsupportedFormatSnafu { format }
        );
        let outputs = prepare_database_export_files(
            &req.location,
            tables.iter().map(|table| table.table_info().name.clone()),
            ".parquet",
            is_packed_export(&req.with),
        )?;
        let mut logical = Vec::new();
        let mut jobs = Vec::new();
        for (table, output) in tables.into_iter().zip(outputs) {
            let info = table.table_info();
            ensure!(
                info.catalog_name == req.catalog_name
                    && info.schema_name == req.schema_name
                    && table.table_type() == TableType::Base,
                InvalidDatabaseExportSnafu {
                    reason: "expected base tables in the selected schema"
                }
            );
            if info.meta.engine == METRIC_ENGINE_NAME {
                ensure!(
                    info.meta
                        .options
                        .extra_options
                        .contains_key(LOGICAL_TABLE_METADATA_KEY),
                    InvalidDatabaseExportSnafu {
                        reason: "expected a Metric logical table"
                    }
                );
                logical.push(table);
            } else {
                jobs.push(DatabaseExportJob::Ordinary { table, output });
            }
        }
        let ids = logical
            .iter()
            .map(|t| t.table_info().table_id())
            .collect::<Vec<_>>();
        let routes = self
            .table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .batch_get(&ids)
            .await
            .context(error::TableMetadataManagerSnafu)?;
        let mut groups = BTreeMap::<_, Vec<TableRef>>::new();
        for (table, route) in logical.into_iter().zip(routes) {
            let Some(TableRouteValue::Logical(route)) = route else {
                return InvalidDatabaseExportSnafu {
                    reason: format!(
                        "missing or non-logical route for {}",
                        table.table_info().table_id()
                    ),
                }
                .fail();
            };
            groups
                .entry(route.physical_table_id())
                .or_default()
                .push(table);
        }
        let physical_ids = groups.keys().copied().collect::<Vec<_>>();
        let mut physical = self
            .catalog_manager
            .tables_by_ids(&req.catalog_name, &req.schema_name, &physical_ids)
            .await
            .context(error::CatalogSnafu)?
            .into_iter()
            .map(|t| (t.table_info().table_id(), t))
            .collect::<BTreeMap<_, _>>();
        for (id, tables) in groups {
            let table = physical
                .remove(&id)
                .with_context(|| InvalidDatabaseExportSnafu {
                    reason: format!("missing physical table {id} in the selected schema"),
                })?;
            jobs.push(DatabaseExportJob::Metric(
                LogicalTableExport::try_new_in_directory(table, &tables, &req.location)?,
            ));
        }
        build_backend_for_write(
            &req.location,
            &req.connection,
            &self.local_file_access,
            &self.remote_storage_access,
        )
        .await
        .context(error::BuildBackendSnafu)?;
        Ok(PreparedDatabaseExport { request: req, jobs })
    }
}

/// Returned only after every started job has closed or drained its owned I/O.
#[derive(Debug)]
pub struct DatabaseExportSummary {
    pub rows: usize,
    pub output_files: Vec<String>,
}

impl StatementExecutor {
    /// Execute with one job budget. The caller must keep this future alive until
    /// it returns, including after cooperative cancellation. Closed files remain
    /// owned by the caller's attempt; this method does not publish completion.
    pub async fn export_database(
        &self,
        plan: PreparedDatabaseExport,
        cancellation: &CancellationToken,
        ctx: QueryContextRef,
    ) -> Result<DatabaseExportSummary> {
        let mut output_files = Vec::new();
        for job in &plan.jobs {
            match job {
                DatabaseExportJob::Ordinary { output, .. } => {
                    output_files.push(output.location.clone())
                }
                DatabaseExportJob::Metric(unit) => {
                    output_files.extend(unit.output_files().map(|file| file.location.clone()))
                }
            }
        }
        output_files.sort();
        let req = &plan.request;
        let parallelism = parse_parallelism_from_option_map(&req.with)?;
        if let Some(warning) =
            idle_parallelism_warning(&req.location, &req.with, parallelism, plan.jobs.len())
        {
            warn!("{warning}");
        }
        let budget = ExportWriteBudget::new();
        let pack = if is_packed_export(&req.with) {
            // A request that waits for its pack has not opened its directory yet.
            let file = self.export_memory.reserve_pack(cancellation).await?;
            let store = build_backend_for_write(
                &req.location,
                &req.connection,
                &self.local_file_access,
                &self.remote_storage_access,
            )
            .await
            .context(error::BuildBackendSnafu)?;
            Some(RequestPack::try_new(store, file, &req.location)?)
        } else {
            None
        };
        let packed = pack.as_ref().map(|pack| pack.writer.clone());
        let started = Instant::now();
        let jobs = run_database_export_jobs(plan.jobs, parallelism, cancellation, |job, token| {
            let ctx = ctx.clone();
            let budget = budget.clone();
            let packed = packed.clone();
            async move {
                match job {
                    DatabaseExportJob::Metric(unit) => {
                        let (_, stats) = self
                            .export_logical_tables_managed(
                                &unit,
                                &req.location,
                                &req.connection,
                                req.time_range.as_ref(),
                                LogicalTableExportLimits::default(),
                                &token,
                                ctx,
                                packed,
                            )
                            .await?;
                        info!(
                            "Export job finished: {stats} (Metric group: write includes demux, conversion and export memory waits)"
                        );
                        Ok(stats)
                    }
                    DatabaseExportJob::Ordinary { table, output } => {
                        let info = table.table_info();
                        let copy = CopyTableRequest {
                            catalog_name: info.catalog_name.clone(),
                            schema_name: info.schema_name.clone(),
                            table_name: info.name.clone(),
                            location: if packed.is_some() {
                                req.location.clone()
                            } else {
                                output.location
                            },
                            with: req.with.clone(),
                            connection: req.connection.clone(),
                            pattern: None,
                            direction: CopyDirection::Export,
                            timestamp_range: req.time_range,
                            limit: None,
                        };
                        budget.check_cancelled(&token)?;
                        let destination = packed.map(|shared| {
                            PackedTableWriter::new(shared, info.name.clone(), info.table_id(), true)
                        });
                        let stats = self
                            .copy_captured_table_to_managed(
                                table,
                                copy,
                                ctx,
                                Some((&budget, &token)),
                                destination,
                            )
                            .await?;
                        info!("Export job finished: {stats}");
                        Ok(stats)
                    }
                }
            }
        })
        .await;
        let (jobs, output_files, pack_finish) = if let Some(pack) = pack {
            let (jobs, output_files, pack_finish) =
                pack.finish(jobs, &req.location, cancellation).await?;
            (jobs, output_files, Some(pack_finish))
        } else {
            (jobs?, output_files, None)
        };
        info!(
            "{}",
            format_export_summary(
                &req.location,
                &jobs,
                parallelism,
                started.elapsed(),
                pack_finish
            )
        );
        Ok(DatabaseExportSummary {
            rows: jobs.iter().map(|job| job.rows).sum(),
            output_files,
        })
    }
}

/// The pack that all jobs of a request share.
pub(crate) struct RequestPack {
    /// Holds the permit for its open file, since tasks that share the writer may outlive
    /// the request.
    pub(crate) writer: PackedWriterRef,
}

impl RequestPack {
    /// `file` comes from [`ExportMemory::reserve_pack`].
    ///
    /// [`ExportMemory::reserve_pack`]: crate::statement::export_logical_tables::memory::ExportMemory::reserve_pack
    pub(crate) fn try_new(
        store: ObjectStore,
        file: OwnedSemaphorePermit,
        location: &str,
    ) -> Result<Self> {
        let writer = PackedWriter::with_file_permit(store, file)
            .context(error::WriteStreamToFileSnafu { path: location })?;
        Ok(Self { writer })
    }

    /// Publishes the pack if all `jobs` have succeeded, and aborts it otherwise. Returns
    /// the jobs, the files of the pack and the time it took to finish it.
    pub(crate) async fn finish<T>(
        self,
        jobs: Result<T>,
        location: &str,
        cancellation: &CancellationToken,
    ) -> Result<(T, Vec<String>, Duration)> {
        let result = async {
            let jobs = jobs?;
            let started = Instant::now();
            let files = self
                .writer
                .finish(cancellation)
                .await
                .context(error::WriteStreamToFileSnafu { path: location })?;
            let pack_finish = started.elapsed();
            let output_files = files
                .into_iter()
                .map(|file| DatabaseExportFile::new(location, &file, "").map(|f| f.location))
                .collect::<Result<_>>()?;
            Ok((jobs, output_files, pack_finish))
        }
        .await;
        if result.is_err()
            && let Err(error) = self.writer.abort().await
        {
            warn!(error; "Failed to abort Metric pack");
        }
        result
    }
}

async fn run_database_export_jobs<J, T, F: Future<Output = Result<T>>>(
    jobs: impl IntoIterator<Item = J>,
    parallelism: usize,
    cancellation: &CancellationToken,
    mut run: impl FnMut(J, CancellationToken) -> F,
) -> Result<Vec<T>> {
    let token = CancellationToken::new();
    let mut jobs = jobs.into_iter();
    let mut active = FuturesUnordered::new();
    let mut first_error = None;
    let mut finished = Vec::new();
    loop {
        while first_error.is_none()
            && !cancellation.is_cancelled()
            && !token.is_cancelled()
            && active.len() < parallelism.max(1)
        {
            let Some(job) = jobs.next() else { break };
            active.push(run(job, token.clone()));
        }
        if first_error.is_none() && cancellation.is_cancelled() {
            first_error = Some(error::DatabaseExportCancelledSnafu.build());
            token.cancel();
        }
        if active.is_empty() {
            break;
        }
        let result = tokio::select! {
            biased;
            _ = cancellation.cancelled(), if first_error.is_none() => {
                first_error = Some(error::DatabaseExportCancelledSnafu.build());
                token.cancel();
                continue;
            }
            result = active.next() => result,
        };
        match result {
            Some(Ok(output)) => finished.push(output),
            Some(Err(err)) => {
                if !cancellation.is_cancelled() || first_error.is_none() {
                    retain_error(&mut first_error, err);
                }
                token.cancel();
            }
            None => break,
        }
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(finished),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use session::context::QueryContext;
    use tokio::sync::{Semaphore, mpsc};

    use super::*;
    use crate::statement::ddl::tests::database_ddl_fixture;

    #[tokio::test]
    async fn bounded_admission_and_drain() {
        for cancel in [false, true] {
            let cancellation = CancellationToken::new();
            let start_error = Arc::new(Semaphore::new(0));
            let finish_io = Arc::new(Semaphore::new(0));
            let (started, mut receiver) = mpsc::unbounded_channel();
            let finished = Arc::new(AtomicUsize::new(0));
            let task = tokio::spawn({
                let cancellation = cancellation.clone();
                let start_error = start_error.clone();
                let finish_io = finish_io.clone();
                let finished = finished.clone();
                async move {
                    run_database_export_jobs(0..4, 2, &cancellation, |job, token| {
                        let started = started.clone();
                        let start_error = start_error.clone();
                        let finish_io = finish_io.clone();
                        let finished = finished.clone();
                        async move {
                            started.send(job).unwrap();
                            if job == 0 {
                                if cancel {
                                    token.cancelled().await;
                                } else {
                                    start_error.acquire().await.unwrap().forget();
                                }
                                return InvalidDatabaseExportSnafu {
                                    reason: "first error",
                                }
                                .fail();
                            }
                            // Already-started ordinary I/O drains after cancellation.
                            token.cancelled().await;
                            started.send(10).unwrap();
                            finish_io.acquire().await.unwrap().forget();
                            finished.fetch_add(1, Ordering::SeqCst);
                            InvalidDatabaseExportSnafu {
                                reason: "drain error",
                            }
                            .fail::<()>()
                        }
                    })
                    .await
                }
            });
            assert_eq!(receiver.recv().await, Some(0));
            assert_eq!(receiver.recv().await, Some(1));
            assert!(receiver.try_recv().is_err());
            if cancel {
                cancellation.cancel();
            } else {
                start_error.add_permits(1);
            }
            assert_eq!(receiver.recv().await, Some(10));
            assert!(!task.is_finished());
            finish_io.add_permits(1);
            let err = task.await.unwrap().unwrap_err();
            if cancel {
                assert!(matches!(err, error::Error::DatabaseExportCancelled { .. }));
            } else {
                assert!(
                    matches!(err, error::Error::InvalidDatabaseExport { reason } if reason == "first error")
                );
            }
            assert_eq!(finished.load(Ordering::SeqCst), 1);
            assert_eq!(receiver.recv().await, None);
        }
    }

    #[tokio::test]
    async fn cancellation_before_admission_and_successful_refill() {
        let token = CancellationToken::new();
        token.cancel();
        let result: Result<Vec<()>> = run_database_export_jobs(0..4, 2, &token, |_, _| async {
            panic!("cancelled job admitted")
        })
        .await;
        assert!(matches!(
            result,
            Err(error::Error::DatabaseExportCancelled { .. })
        ));
        let started = AtomicUsize::new(0);
        let result = run_database_export_jobs(0..7, 2, &CancellationToken::new(), |job, _| {
            started.fetch_add(1, Ordering::SeqCst);
            async move { Ok(job) }
        })
        .await
        .unwrap();
        assert_eq!(result.into_iter().sum::<usize>(), 21);
        assert_eq!(started.load(Ordering::SeqCst), 7);
    }

    #[tokio::test]
    async fn export_database_rejects_invalid_parallelism() {
        let (executor, _, _) = database_ddl_fixture().await;
        let plan = PreparedDatabaseExport {
            request: CopyDatabaseRequest {
                catalog_name: "greptime".to_string(),
                schema_name: "mydb".to_string(),
                location: "/unused/".to_string(),
                with: HashMap::from([("parallelism".to_string(), "abc".to_string())]),
                connection: HashMap::new(),
                time_range: None,
            },
            jobs: vec![],
        };

        let result = executor
            .export_database(plan, &CancellationToken::new(), QueryContext::arc())
            .await;

        assert!(matches!(
            result,
            Err(error::Error::InvalidCopyParameter { key, .. }) if key == "parallelism"
        ));
    }
}
