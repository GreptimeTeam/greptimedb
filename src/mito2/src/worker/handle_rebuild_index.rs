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

//! Handles index build requests.

use std::collections::HashMap;
use std::sync::Arc;

use api::v1::region::build_index_request;
use common_telemetry::{debug, info, warn};
use snafu::{IntoError, ResultExt};
use store_api::metadata::RegionMetadataRef;
use store_api::region_request::RegionBuildIndexRequest;
use store_api::storage::{FileId, RegionId};
use tokio::sync::mpsc;

use crate::cache::CacheStrategy;
use crate::error::{
    BuildIndexAsyncSnafu, ExternalSnafu, IndexBuildIncompleteSnafu, InvalidRequestSnafu,
    RegionStateSnafu, Result, WorkerStoppedSnafu,
};
use crate::manifest::action::RegionEdit;
use crate::metrics::INDEX_PUBLICATION_STALE_TOTAL;
use crate::region::options::IndexOptions;
use crate::region::{IndexBuildSource, MitoRegionRef, RegionLeaderState, RegionRoleState};
use crate::request::{BuildIndexRequest, IndexBuildFinished, IndexBuildStopped, OptionOutputTx};
use crate::sst::file::{self, FileHandle, FileMeta, FileMetaRef, RegionFileId, RegionIndexId};
use crate::sst::index::handler::{IndexKindProviderRef, JsonIndexRebuildSource, PlanContext};
use crate::sst::index::kind::{ExtensionIndexKind, IndexKind};
use crate::sst::index::registry::{IndexRegistry, IndexRegistryRef};
use crate::sst::index::{
    IndexBuildOutcome, IndexBuildTask, IndexBuildType, IndexerBuilderImpl, ResultMpscSender,
    cleanup_stale_index_caches, has_json_path_indexes,
};
use crate::worker::{RegionWorkerLoop, index_registry};

/// Parts of a region version that index build tasks need.
///
/// Holding this instead of the whole version avoids pinning memtables and the
/// SST version while the worker awaits.
pub(crate) struct IndexBuildSnapshot {
    metadata: RegionMetadataRef,
    index_options: IndexOptions,
}

/// Returns whether a background build may replace the index of `file`: a file that already has
/// an extension index was indexed whole by its writer, and a replacement would erase those blobs.
pub(crate) fn needs_background_indexes(file: &FileMeta) -> bool {
    !ExtensionIndexKind::ALL.iter().any(|kind| {
        let index_type = IndexKind::Extension(*kind).index_type();
        file.available_indexes.contains(&index_type)
            || file
                .indexes
                .iter()
                .any(|column| column.created_indexes.contains(&index_type))
    })
}

/// Selects the files that a build of `build_type` for every file of a region builds, from the
/// region's files that its manifest records (`candidates`, each with the manifest's file meta).
/// A flush build, which the end of a wait for the Leader lease asks for, builds no extension
/// index, so it leaves the files that have one. Of the others it builds those whose index in the
/// version is not current for the plan of `build_type`: a publication committed to the manifest
/// but not yet applied is still invisible to queries, and its build still holds the file, so a
/// manual build waits for it.
fn select_whole_region_builds(
    candidates: Vec<(FileHandle, FileMetaRef)>,
    registry: &IndexRegistry,
    snapshot: &IndexBuildSnapshot,
    build_type: &IndexBuildType,
) -> Vec<(FileHandle, FileMetaRef)> {
    candidates
        .into_iter()
        .filter(|(_, file_meta)| {
            *build_type != IndexBuildType::Flush || needs_background_indexes(file_meta)
        })
        .filter(|(file, _)| {
            index_needs_rebuild(registry, snapshot, file.meta_ref(), build_type.clone())
        })
        .collect()
}

impl<S> RegionWorkerLoop<S> {
    pub(crate) fn new_index_build_task(
        &self,
        region: &MitoRegionRef,
        snapshot: &IndexBuildSnapshot,
        registry: IndexRegistryRef,
        source: (FileHandle, FileMeta),
        build_type: IndexBuildType,
        result_senders: Vec<ResultMpscSender>,
    ) -> IndexBuildTask {
        let (file, file_meta) = source;
        let access_layer = region.access_layer.clone();

        let puffin_manager = if let Some(write_cache) = self.cache_manager.write_cache() {
            write_cache.build_puffin_manager()
        } else {
            access_layer.build_puffin_manager()
        };

        let intermediate_manager = if let Some(write_cache) = self.cache_manager.write_cache() {
            write_cache.intermediate_manager().clone()
        } else {
            access_layer.intermediate_manager().clone()
        };

        let indexer_builder_ref = Arc::new(IndexerBuilderImpl {
            index_build_inputs: None,
            build_type: build_type.clone(),
            metadata: snapshot.metadata.clone(),
            registry: registry.clone(),
            index_options: snapshot.index_options.clone(),
            intermediate_manager,
            puffin_manager,
            write_cache_enabled: self.cache_manager.write_cache().is_some(),
        });

        IndexBuildTask {
            manual_request_id: None,
            region_id: region.region_id,
            file: file.clone(),
            target_region_metadata: snapshot.metadata.clone(),
            source: IndexBuildSource::new(file_meta, snapshot.metadata.schema_version),
            index_options: snapshot.index_options.clone(),
            reason: build_type,
            access_layer: access_layer.clone(),
            listener: self.listener.clone(),
            manifest_ctx: region.manifest_ctx.clone(),
            write_cache: self.cache_manager.write_cache().cloned(),
            cache_manager: Some(self.cache_manager.clone()),
            file_purger: file.file_purger(),
            request_sender: self.sender.clone(),
            indexer_builder: indexer_builder_ref.clone(),
            result_senders,
        }
    }

    /// Validates providers and the current plan before selecting or scheduling files.
    fn prepare_rebuild_registry(
        &self,
        snapshot: &IndexBuildSnapshot,
        build_type: IndexBuildType,
    ) -> Result<IndexRegistryRef> {
        // Post-flush/compaction tasks build the built-in indexes of a new SST.
        // Compaction extension construction belongs to the compaction writer.
        let provider = match build_type {
            IndexBuildType::Flush | IndexBuildType::Compact => None,
            IndexBuildType::Manual | IndexBuildType::SchemaChange => {
                self.plugins.get::<IndexKindProviderRef>()
            }
        };
        let registry = index_registry(&self.config, provider)?;
        validate_rebuild_plan(&registry, snapshot, build_type)?;
        Ok(registry)
    }

    /// Handles manual build index requests.
    pub(crate) async fn handle_build_index_request(
        &mut self,
        region_id: RegionId,
        req: RegionBuildIndexRequest,
        sender: OptionOutputTx,
    ) {
        match req.options {
            Some(build_index_request::Options::SeriesIndex(_)) => {
                self.handle_build_series_index_request(region_id, sender);
            }
            None | Some(build_index_request::Options::SstIndex(_)) => {
                self.handle_rebuild_index(
                    BuildIndexRequest {
                        region_id,
                        build_type: IndexBuildType::Manual,
                        file_metas: Vec::new(),
                        result_senders: Vec::new(),
                    },
                    sender,
                )
                .await;
            }
        }
    }

    /// Submits manual reconciliation without blocking the region worker on index I/O.
    fn handle_build_series_index_request(&self, region_id: RegionId, mut sender: OptionOutputTx) {
        let Some(region) = self.regions.writable_region_or(region_id, &mut sender) else {
            return;
        };
        if region.version().options.sst_format != Some(crate::sst::FormatType::Narthex) {
            sender.send(
                InvalidRequestSnafu {
                    region_id,
                    reason: "series indexes require Narthex storage",
                }
                .fail(),
            );
            return;
        }
        let Some(state) = &self.series_index_task_state else {
            sender.send(
                InvalidRequestSnafu {
                    region_id,
                    reason: "series index is disabled; enable experimental_enable_series_index",
                }
                .fail(),
            );
            return;
        };
        let receiver = match state.try_reconcile(region) {
            Ok(receiver) => receiver,
            Err(error) => {
                sender.send(Err(error));
                return;
            }
        };
        let worker_id = self.id;
        common_runtime::spawn_global(async move {
            let result = receiver
                .await
                .unwrap_or_else(|_| WorkerStoppedSnafu { id: worker_id }.fail());
            sender.send(result.map(|_| 0));
        });
    }

    /// Handles an index build request that is not a retry. Returns true if the state of the
    /// registered region stopped it before it scheduled every build.
    pub(crate) async fn handle_rebuild_index(
        &mut self,
        request: BuildIndexRequest,
        sender: OptionOutputTx,
    ) -> bool {
        self.handle_rebuild_index_inner(request, sender, false)
            .await
    }

    /// Handles an index build request, a retry if `is_retry`. Returns true if the state of the
    /// registered region stopped it before it scheduled every build.
    pub(crate) async fn handle_rebuild_index_inner(
        &mut self,
        request: BuildIndexRequest,
        mut sender: OptionOutputTx,
        is_retry: bool,
    ) -> bool {
        let region_id = request.region_id;
        // A retry has no caller to try again, so each check of the region's state below that
        // refuses one keeps it until the region is a writable leader with its Leader lease.
        let Some(region) = self.regions.writable_region_or(region_id, &mut sender) else {
            if is_retry {
                self.keep_index_build_retry(request);
            }
            return self.regions.get_region(region_id).is_some();
        };
        // Staging regions are writable but must not publish indexes.
        if region.should_abort_index() {
            if is_retry {
                self.keep_index_build_retry(request);
                return true;
            }
            sender.send(
                RegionStateSnafu {
                    region_id,
                    state: region.state(),
                    expect: RegionRoleState::Leader(RegionLeaderState::Writable),
                }
                .fail(),
            );
            return true;
        }
        // A region that awaits its Leader lease could not publish the index. In async build
        // mode it builds the missing indexes once it is a writable leader with its lease (see
        // `DeferredLeaseWork`).
        if let Err(e) = region
            .manifest_ctx
            .ensure_leader_lease_or_downgrading(region_id)
        {
            if is_retry {
                self.keep_index_build_retry(request);
                return true;
            }
            info!("Region {region_id} awaits its Leader lease, building no index");
            sender.send(Err(e));
            return true;
        }

        // Only keep the parts of the version that index builds need, so the
        // memtables and SST version are not pinned across the awaits below.
        let (snapshot, all_files) = {
            let version = region.version_control.current().version;
            let all_files: HashMap<FileId, FileHandle> = version
                .ssts
                .levels()
                .iter()
                .flat_map(|level| level.files.iter())
                .filter(|(_, handle)| {
                    !handle.is_deleted()
                        && !handle.compacting()
                        && handle.level() < file::LEVEL_SHARED
                })
                .map(|(id, handle)| (*id, handle.clone()))
                .collect();
            let snapshot = IndexBuildSnapshot {
                metadata: version.metadata.clone(),
                index_options: version.options.index_options.clone(),
            };
            (snapshot, all_files)
        };
        // A committed index publication may not have reached version control
        // yet. Use the manifest's FileMeta as the conditional publication
        // source while keeping the builder's schema generation from the version.
        self.listener.on_rebuild_index_admitted(region_id).await;
        let manifest = region.manifest_ctx.manifest().await;
        let current_file_meta = |file_id| {
            let file_meta = manifest.files.get(&file_id);
            if file_meta.is_none() {
                debug!(
                    "Skipping index build because file is absent from manifest, region: {}, file_id: {}",
                    region_id, file_id
                );
            }
            file_meta.cloned()
        };

        // Collect eligible inputs before currency selection.
        let candidates = if request.file_metas.is_empty() {
            all_files
                .values()
                .filter_map(|file| {
                    let file_meta = current_file_meta(file.meta_ref().file_id)?;
                    Some((file.clone(), file_meta))
                })
                .collect::<Vec<_>>()
        } else {
            request
                .file_metas
                .iter()
                .filter_map(|meta| {
                    let file = all_files.get(&meta.file_id)?;
                    let file_meta = current_file_meta(meta.file_id)?;
                    Some((file.clone(), file_meta))
                })
                .collect::<Vec<_>>()
        };

        let registry = match self.prepare_rebuild_registry(&snapshot, request.build_type.clone()) {
            Ok(registry) => registry,
            Err(err) => {
                warn!(err;
                    "Failed to prepare index build, region_id: {}, build_type: {:?}, candidate_files: {}",
                    region_id, request.build_type, candidates.len()
                );
                let err = Arc::new(err);
                for result_sender in &request.result_senders {
                    let _ = result_sender
                        .send(Err(
                            BuildIndexAsyncSnafu { region_id }.into_error(err.clone())
                        ))
                        .await;
                }
                sender.send(Err(BuildIndexAsyncSnafu { region_id }.into_error(err)));
                return false;
            }
        };
        let build_tasks = if request.file_metas.is_empty() {
            select_whole_region_builds(candidates, &registry, &snapshot, &request.build_type)
        } else {
            candidates
        };

        if build_tasks.is_empty() {
            debug!(
                "No files need to build index for region {}, request: {:?}",
                region_id, request
            );
            sender.send(Ok(0));
            return false;
        }

        let file_ids = build_tasks
            .iter()
            .map(|(_, meta)| meta.file_id)
            .collect::<Vec<_>>();
        let build_type = request.build_type.clone();
        let manual_request_id = (build_type == IndexBuildType::Manual).then(uuid::Uuid::new_v4);
        // Each task holds a sender and reports at most once, so sends never block.
        let (tx, mut rx) = mpsc::channel::<Result<IndexBuildOutcome>>(build_tasks.len());
        let mut stopped = false;
        for (file_handle, file_meta) in build_tasks {
            debug!(
                "Scheduling index build for region {}, file_id {}",
                region_id,
                file_handle.meta_ref().file_id
            );

            // `set_region_role` can change the state while tasks are scheduled.
            if region.should_abort_index() {
                warn!(
                    "Region {} is in state {:?}, abort index rebuild process for file_id {}",
                    region_id,
                    region.state(),
                    file_handle.meta_ref().file_id
                );
                // A role change outside the worker during the awaits above stops a retry,
                // which the region keeps until it is a writable leader again.
                if is_retry {
                    self.keep_index_build_retry(request);
                }
                stopped = true;
                break;
            }

            let mut result_senders = request.result_senders.clone();
            result_senders.push(tx.clone());
            let mut task = self.new_index_build_task(
                &region,
                &snapshot,
                registry.clone(),
                (file_handle, file_meta.as_ref().clone()),
                request.build_type.clone(),
                result_senders,
            );
            task.manual_request_id = manual_request_id;
            if is_retry {
                self.index_build_scheduler
                    .schedule_retry(&region.version_control, task)
                    .await;
            } else {
                self.index_build_scheduler
                    .schedule_build(&region.version_control, task)
                    .await;
            }
        }
        drop(tx);

        // Wait for all index build tasks to finish and notify the caller.
        common_runtime::spawn_global(async move {
            let mut abort_reasons = Vec::new();
            let mut verified_files = HashMap::new();
            // The channel closes once every task has reported or been dropped.
            while let Some(result) = rx.recv().await {
                match result {
                    Ok(IndexBuildOutcome::Finished) => {}
                    Ok(IndexBuildOutcome::Verified { request_id, file }) => {
                        if Some(request_id) == manual_request_id {
                            verified_files.insert(file.file_id, file);
                        }
                    }
                    Ok(IndexBuildOutcome::Aborted(reason)) => abort_reasons.push(reason),
                    Err(e) => {
                        warn!(e; "Index build task failed for region: {}", region_id);
                        sender.send(Err(e));
                        return;
                    }
                }
            }

            // The build covers the SSTs that existed when it was requested. A file
            // removed meanwhile, e.g. replaced by compaction, counts as done: its
            // replacement is indexed according to the compaction index options,
            // as any later compaction would be.
            let manifest = region.manifest_ctx.manifest().await;
            let (present, removed): (Vec<_>, Vec<_>) = file_ids
                .into_iter()
                .partition(|id| manifest.files.contains_key(id));
            if !removed.is_empty() && build_type == IndexBuildType::Manual {
                warn!(
                    "Files were removed during the manual index build, their replacements follow the compaction index options, region: {}, files: {:?}",
                    region_id, removed
                );
            }
            let mut incomplete = Vec::new();
            for id in present {
                let file = &manifest.files[&id];
                match published_indexes_are_current(
                    &registry,
                    &snapshot,
                    &region,
                    file,
                    verified_files.get(&id),
                    &build_type,
                )
                .await
                {
                    Ok(true) => {}
                    Ok(false) => incomplete.push(file.file_id),
                    Err(err) => {
                        sender.send(Err(err));
                        return;
                    }
                }
            }
            let result = if incomplete.is_empty() {
                Ok(0)
            } else {
                // Background builds have no caller, and files they leave
                // unindexed by configuration are expected.
                if build_type == IndexBuildType::Manual {
                    warn!(
                        "Manual index build did not complete, region: {}, files: {:?}, aborted: {:?}",
                        region_id, incomplete, abort_reasons
                    );
                }
                IndexBuildIncompleteSnafu {
                    region_id,
                    file_ids: incomplete,
                }
                .fail()
            };
            sender.send(result);
        });
        stopped
    }

    /// Keeps an index build retry that the state of its region refused until the region is a
    /// writable leader with its Leader lease. Its callers learn now that the build stopped,
    /// rather than wait for the region.
    fn keep_index_build_retry(&mut self, mut request: BuildIndexRequest) {
        for sender in std::mem::take(&mut request.result_senders) {
            let reason = "the region's state refused the retry".to_string();
            let _ = sender.try_send(Ok(IndexBuildOutcome::Aborted(reason)));
        }
        let region_id = request.region_id;
        let Some(region) = self.regions.get_region(region_id) else {
            return;
        };
        info!(
            "Region {region_id} is {:?} or awaits its Leader lease, keeping an index build retry",
            region.state()
        );
        self.defer_lease_work(&region).retries.push(request);
    }

    pub(crate) async fn handle_index_build_finished(
        &mut self,
        region_id: RegionId,
        request: IndexBuildFinished,
    ) {
        let region = match self.regions.get_region(region_id) {
            Some(region) => region,
            None => {
                warn!(
                    "Region not found for index build finished, region_id: {}",
                    region_id
                );
                return;
            }
        };

        let file_meta = request.file_meta;
        let region_file_id = RegionFileId::new(file_meta.region_id, file_meta.file_id);
        let index_id = RegionIndexId::new(region_file_id, file_meta.index_version);

        // Clean old puffin-related cache before making the new metadata visible.
        let cache_strategy = CacheStrategy::EnableAll(self.cache_manager.clone());
        cache_strategy.evict_puffin_cache(index_id).await;

        let manager = region.manifest_ctx.manifest_manager.read().await;
        let manifest = manager.manifest();
        let current_file = manifest
            .files
            .get(&file_meta.file_id)
            .filter(|&meta| meta.as_ref() == &file_meta)
            .cloned();
        if current_file.is_some() {
            region.version_control.apply_edit(
                Some(RegionEdit {
                    files_to_add: vec![file_meta.clone()],
                    files_to_remove: Vec::new(),
                    timestamp_ms: None,
                    flushed_sequence: None,
                    flushed_entry_id: None,
                    committed_sequence: None,
                    compaction_time_window: None,
                    ..Default::default()
                }),
                &[],
                region.file_purger.clone(),
            );
        }
        drop(manager);

        let outcome = if let Some(file) = current_file {
            self.listener.on_index_build_finish(region_file_id).await;
            match request.verified_request {
                Some(request_id) => IndexBuildOutcome::Verified { request_id, file },
                None => IndexBuildOutcome::Finished,
            }
        } else {
            INDEX_PUBLICATION_STALE_TOTAL
                .with_label_values(&["worker_apply"])
                .inc();
            warn!(
                "Ignores stale index build result, region: {}, file_id: {}, index_version: {}, committed manifest version: {}",
                region_id, file_meta.file_id, file_meta.index_version, request.manifest_version
            );
            cleanup_stale_index_caches(
                index_id,
                &region.access_layer,
                Some(&self.cache_manager),
                self.cache_manager.write_cache(),
            )
            .await;
            self.listener.on_index_build_abort(region_file_id).await;
            IndexBuildOutcome::Aborted(format!(
                "Index publication was superseded before worker apply, region: {}, file_id: {}",
                region_id, file_meta.file_id
            ))
        };
        // Notify waiters after the version is updated, so queries issued after a
        // manual build returns can use the new index. `try_send` keeps the worker
        // loop from waiting on a caller; a missing result is caught by the
        // waiter's manifest check.
        for sender in &request.result_senders {
            let _ = sender.try_send(Ok(outcome.clone()));
        }
    }

    pub(crate) async fn handle_index_build_stopped(
        &mut self,
        region_id: RegionId,
        request: IndexBuildStopped,
    ) {
        self.index_build_scheduler
            .on_task_stopped(region_id, request.file_id);
        self.listener
            .on_index_build_stopped(RegionFileId::new(region_id, request.file_id))
            .await;
    }
}

/// Rejects invalid current options before selecting files or scheduling any task.
fn validate_rebuild_plan(
    registry: &IndexRegistry,
    snapshot: &IndexBuildSnapshot,
    build_type: IndexBuildType,
) -> Result<()> {
    // New SSTs need built-in indexes even when optional providers are unavailable.
    // Explicit maintenance follows current options, allowing removed sketch options
    // to discard their historical descriptors without requiring a provider.
    if matches!(
        build_type,
        IndexBuildType::Manual | IndexBuildType::SchemaChange
    ) {
        registry
            .validate_schema_kinds(&snapshot.metadata)
            .with_context(|_| ExternalSnafu {
                context: "validating index handlers for rebuild".to_string(),
            })?;
    }
    let plan = registry.plan(&PlanContext {
        metadata: &snapshot.metadata,
        index_options: &snapshot.index_options,
        rebuild_source: (build_type == IndexBuildType::Manual)
            .then_some(JsonIndexRebuildSource::RegionHints),
        build_type,
        existing_indexes: &[],
    });
    plan.check_success().context(BuildIndexAsyncSnafu {
        region_id: snapshot.metadata.region_id,
    })
}

fn index_needs_rebuild(
    registry: &IndexRegistry,
    snapshot: &IndexBuildSnapshot,
    file: &FileMeta,
    build_type: IndexBuildType,
) -> bool {
    let source =
        (build_type == IndexBuildType::Manual).then_some(JsonIndexRebuildSource::RegionHints);
    index_needs_rebuild_with_source(registry, snapshot, file, build_type, source)
}

// A missing configured path can be valid for an older SST. Only read its schema
// when the manifest alone cannot confirm that a manual build completed.
async fn published_indexes_are_current(
    registry: &IndexRegistry,
    snapshot: &IndexBuildSnapshot,
    region: &MitoRegionRef,
    file: &FileMeta,
    verified: Option<&FileMetaRef>,
    build_type: &IndexBuildType,
) -> Result<bool> {
    if verified.is_some_and(|checked| {
        let checked = checked.as_ref();
        std::ptr::eq(checked, file) || checked == file
    }) {
        return Ok(true);
    }
    if !file.is_index_consistent_with_region(
        &snapshot.metadata.column_metadatas,
        &snapshot.index_options,
    ) {
        return Ok(false);
    }
    if !index_needs_rebuild(registry, snapshot, file, build_type.clone()) {
        return Ok(true);
    }
    if *build_type != IndexBuildType::Manual || !has_json_path_indexes(&snapshot.metadata)? {
        return Ok(false);
    }
    // Pin only this SST while checking its physical schema.
    let handle = region
        .version()
        .ssts
        .levels()
        .iter()
        .find_map(|level| level.files.get(&file.file_id))
        .cloned();
    let Some(handle) = handle else {
        // Compaction may have removed the file since we took the manifest snapshot.
        let manifest = region.manifest_ctx.manifest().await;
        return Ok(!manifest.files.contains_key(&file.file_id));
    };
    let reader = region
        .access_layer
        .read_sst(handle)
        .expected_metadata(Some(snapshot.metadata.clone()))
        .build()
        .await?;
    let Some(reader) = reader else {
        return Ok(false);
    };
    Ok(!index_needs_rebuild_with_source(
        registry,
        snapshot,
        file,
        build_type.clone(),
        Some(JsonIndexRebuildSource::Sst(
            reader.metadata(),
            reader.output_schema(),
        )),
    ))
}

fn index_needs_rebuild_with_source(
    registry: &IndexRegistry,
    snapshot: &IndexBuildSnapshot,
    file: &FileMeta,
    build_type: IndexBuildType,
    rebuild_source: Option<JsonIndexRebuildSource<'_>>,
) -> bool {
    let context = PlanContext {
        metadata: &snapshot.metadata,
        index_options: &snapshot.index_options,
        build_type,
        rebuild_source,
        existing_indexes: &file.indexes,
    };
    let plan = registry.plan(&context);
    !plan.is_current(file, &context)
}

#[cfg(test)]
mod tests {
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use store_api::metadata::RegionMetadataBuilder;

    use super::*;
    use crate::sst::file::ColumnIndexMetadata;
    use crate::sst::file_purger::NoopFilePurger;
    use crate::sst::index::handler::{
        BuildContext, IndexCreator, IndexKindHandler, PlanEntry, PlannedIndex,
    };
    use crate::sst::index::kind::{ExtensionIndexKind, IndexKind};
    use crate::test_util::CreateRequestBuilder;

    #[test]
    fn test_whole_region_flush_build_leaves_files_with_extension_indexes() {
        let request = CreateRequestBuilder::new().build_with_index();
        let mut metadata = RegionMetadataBuilder::new(RegionId::new(1, 1));
        metadata.primary_key(request.primary_key);
        for column in request.column_metadatas {
            metadata.push_column_metadata(column);
        }
        let snapshot = IndexBuildSnapshot {
            metadata: Arc::new(metadata.build().unwrap()),
            index_options: IndexOptions::default(),
        };
        let registry =
            IndexRegistry::new(Default::default(), Default::default(), Default::default());
        let sketched = FileMeta {
            file_id: FileId::random(),
            indexes: vec![ColumnIndexMetadata {
                column_id: 0,
                created_indexes: smallvec::smallvec![crate::sst::file::IndexType::HllIndex],
                ..Default::default()
            }],
            ..Default::default()
        };
        let plain = FileMeta {
            file_id: FileId::random(),
            ..Default::default()
        };
        let select = |build_type| {
            let candidates = [&sketched, &plain]
                .map(|file| {
                    let handle = FileHandle::new(file.clone(), Arc::new(NoopFilePurger));
                    (handle, FileMetaRef::from(file.clone()))
                })
                .to_vec();
            select_whole_region_builds(candidates, &registry, &snapshot, &build_type)
                .into_iter()
                .map(|(_, file)| file.file_id)
                .collect::<Vec<_>>()
        };

        assert_eq!(vec![plain.file_id], select(IndexBuildType::Flush));
        assert_eq!(
            vec![sketched.file_id, plain.file_id],
            select(IndexBuildType::Manual)
        );
    }

    #[tokio::test]
    async fn test_completion_check_preserves_latest_purge_version() {
        use std::time::Duration;

        use api::v1::SemanticType;
        use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
        use datatypes::json::{JsonSettings, JsonTypeHint};
        use datatypes::prelude::ConcreteDataType;
        use datatypes::schema::ColumnSchema;
        use datatypes::types::json_type::JsonNativeType;
        use store_api::metadata::ColumnMetadata;
        use store_api::region_engine::RegionEngine;
        use store_api::region_request::{RegionRequest, RegionTruncateRequest};

        use crate::engine::compaction_test::put_and_flush;
        use crate::sst::location::index_file_path;
        use crate::test_util::{TestEnv, rows_schema};

        let mut env = TestEnv::new().await;
        let engine = env.create_engine(Default::default()).await;
        let region_id = RegionId::new(1, 1);
        let create = CreateRequestBuilder::new().build_with_index();
        let schema = rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        put_and_flush(&engine, region_id, &schema, 0..2).await;
        let region = engine.get_region(region_id).unwrap();
        let mut file = region.all_manifest_files().await.0.pop().unwrap();
        assert!(file.exists_index());

        // A path added after flush forces completion to check the physical SST schema.
        let mut target = RegionMetadataBuilder::from_existing((*region.version().metadata).clone());
        let mut json = ColumnSchema::new(
            "payload",
            ConcreteDataType::json2(JsonNativeType::object()),
            true,
        );
        let hint = JsonTypeHint {
            path: vec!["message".into()],
            data_type: ConcreteDataType::string_datatype(),
            inverted_index: true,
            skipping_index: None,
            fulltext_index: None,
        };
        json.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            JsonSettings::try_new(vec![hint], Some(0)).unwrap(),
        ))));
        target.push_column_metadata(ColumnMetadata {
            column_schema: json,
            semantic_type: SemanticType::Field,
            column_id: 10,
        });
        let snapshot = IndexBuildSnapshot {
            metadata: Arc::new(target.build().unwrap()),
            index_options: IndexOptions::default(),
        };
        let registry =
            IndexRegistry::new(Default::default(), Default::default(), Default::default());

        // The check captured v1 before a concurrent publication installed v2.
        file.index_version = 1;
        let stale = FileMetaRef::from(file.clone());
        file.index_version = 2;
        let layer = &region.access_layer;
        let path = index_file_path(layer.table_dir(), file.index_id(), layer.path_type());
        layer.object_store().write(&path, "v2").await.unwrap();
        region.version_control.apply_edit(
            Some(RegionEdit {
                files_to_add: vec![file],
                ..Default::default()
            }),
            &[],
            region.file_purger.clone(),
        );
        assert!(index_needs_rebuild(
            &registry,
            &snapshot,
            &stale,
            IndexBuildType::Manual
        ));
        assert!(
            published_indexes_are_current(
                &registry,
                &snapshot,
                &region,
                &stale,
                None,
                &IndexBuildType::Manual
            )
            .await
            .unwrap()
        );

        // A replacement generation lost a required index after the earlier check.
        let mut replacement = stale.as_ref().clone();
        replacement.index_version += 1;
        replacement.indexes.clear();
        assert!(
            !published_indexes_are_current(
                &registry,
                &snapshot,
                &region,
                &replacement,
                Some(&stale),
                &IndexBuildType::Manual
            )
            .await
            .unwrap()
        );

        engine
            .handle_request(
                region_id,
                RegionRequest::Truncate(RegionTruncateRequest::All),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while layer.object_store().exists(&path).await.unwrap() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("purger must delete the latest index version");
    }

    #[derive(Debug)]
    struct MaintenanceHandler;

    impl IndexKindHandler for MaintenanceHandler {
        fn kinds(&self) -> &[IndexKind] {
            &[IndexKind::Extension(ExtensionIndexKind::Hll)]
        }

        fn validate(
            &self,
            _context: &PlanContext<'_>,
        ) -> std::result::Result<(), common_error::ext::BoxedError> {
            Ok(())
        }

        fn plan(
            &self,
            context: &PlanContext<'_>,
        ) -> std::result::Result<Option<Arc<dyn PlannedIndex>>, common_error::ext::BoxedError>
        {
            let existing = context.existing_indexes.iter().any(|column| {
                column
                    .created_indexes
                    .contains(&crate::sst::file::IndexType::HllIndex)
            });
            Ok((existing
                && matches!(
                    context.build_type,
                    IndexBuildType::Manual | IndexBuildType::SchemaChange
                ))
            .then(|| Arc::new(Self) as Arc<dyn PlannedIndex>))
        }
    }

    #[async_trait::async_trait]
    impl PlannedIndex for MaintenanceHandler {
        fn kinds(&self) -> &[IndexKind] {
            IndexKindHandler::kinds(self)
        }

        fn entries(&self) -> &[PlanEntry] {
            &[]
        }

        async fn build(
            &self,
            _context: &BuildContext<'_>,
        ) -> std::result::Result<Option<Box<dyn IndexCreator>>, common_error::ext::BoxedError>
        {
            Ok(None)
        }

        fn is_current(&self, _file: &FileMeta, _context: &PlanContext<'_>) -> bool {
            false
        }
    }

    fn snapshot_without_builtin_indexes() -> IndexBuildSnapshot {
        let request = CreateRequestBuilder::new().build();
        let mut metadata = RegionMetadataBuilder::new(RegionId::new(1, 1));
        metadata.primary_key(request.primary_key);
        for mut column in request.column_metadatas {
            column.column_schema.set_inverted_index(false);
            column.column_schema.unset_skipping_options().unwrap();
            metadata.push_column_metadata(column);
        }
        IndexBuildSnapshot {
            metadata: Arc::new(metadata.build().unwrap()),
            index_options: IndexOptions::default(),
        }
    }

    #[test]
    fn test_rebuild_selection_uses_registered_currency_and_empty_maintenance_plans() {
        let snapshot = snapshot_without_builtin_indexes();
        let builtin =
            IndexRegistry::new(Default::default(), Default::default(), Default::default());
        let mut registered = builtin.clone();
        registered.register(Arc::new(MaintenanceHandler)).unwrap();
        let empty = FileMeta::default();
        let mut existing = empty.clone();
        existing.indexes.push(ColumnIndexMetadata {
            column_id: 0,
            created_indexes: smallvec::smallvec![crate::sst::file::IndexType::HllIndex],
            ..Default::default()
        });
        // Missing owners are rejected before selection; currency only compares
        // the plans of registered handlers with the persisted indexes.
        assert!(
            builtin
                .validate_required_kinds(&snapshot.metadata, [&existing])
                .is_err()
        );
        for reason in [IndexBuildType::Manual, IndexBuildType::SchemaChange] {
            assert!(!index_needs_rebuild(
                &registered,
                &snapshot,
                &empty,
                reason.clone()
            ));
            assert!(
                index_needs_rebuild(&registered, &snapshot, &existing, reason),
                "an explicit empty maintenance plan still requests publication"
            );
        }
        for reason in [IndexBuildType::Flush, IndexBuildType::Compact] {
            assert!(!index_needs_rebuild(
                &registered,
                &snapshot,
                &existing,
                reason
            ));
        }
    }

    #[derive(Debug)]
    struct FailingPlanHandler;

    impl IndexKindHandler for FailingPlanHandler {
        fn kinds(&self) -> &[IndexKind] {
            &[IndexKind::Extension(ExtensionIndexKind::Hll)]
        }

        fn validate(
            &self,
            _context: &PlanContext<'_>,
        ) -> std::result::Result<(), common_error::ext::BoxedError> {
            Ok(())
        }

        fn plan(
            &self,
            _context: &PlanContext<'_>,
        ) -> std::result::Result<Option<Arc<dyn PlannedIndex>>, common_error::ext::BoxedError>
        {
            Err(common_error::ext::BoxedError::new(
                common_error::ext::PlainError::new(
                    "injected plan failure".into(),
                    common_error::status_code::StatusCode::Internal,
                ),
            ))
        }
    }

    #[test]
    fn test_failed_plan_requires_rebuild_even_without_planned_entries() {
        let snapshot = snapshot_without_builtin_indexes();
        let mut registry =
            IndexRegistry::new(Default::default(), Default::default(), Default::default());
        registry.register(Arc::new(FailingPlanHandler)).unwrap();
        let file = FileMeta {
            indexes: vec![ColumnIndexMetadata {
                column_id: 0,
                created_indexes: smallvec::smallvec![crate::sst::file::IndexType::HllIndex],
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(
            registry
                .validate_required_kinds(&snapshot.metadata, [&file])
                .is_ok()
        );
        for reason in [IndexBuildType::Manual, IndexBuildType::SchemaChange] {
            let plan = registry.plan(&PlanContext {
                metadata: &snapshot.metadata,
                index_options: &snapshot.index_options,
                build_type: reason.clone(),
                rebuild_source: None,
                existing_indexes: &file.indexes,
            });
            assert!(plan.entries().next().is_none());
            assert!(plan.check_success().is_err());
            assert!(index_needs_rebuild(&registry, &snapshot, &file, reason));
        }
    }

    #[derive(Debug)]
    struct DuplicateKindProvider;

    impl crate::sst::index::handler::IndexKindProvider for DuplicateKindProvider {
        fn handlers(&self) -> Vec<Arc<dyn IndexKindHandler>> {
            vec![Arc::new(MaintenanceHandler), Arc::new(MaintenanceHandler)]
        }
    }

    #[test]
    fn test_rebuild_registry_registration_failure_is_not_provider_absence() {
        let config = crate::config::MitoConfig::default();
        assert!(index_registry(&config, None).is_ok());
        let error = index_registry(&config, Some(Arc::new(DuplicateKindProvider))).unwrap_err();
        assert_eq!(error.status_code(), StatusCode::InvalidArguments);
        assert!(error.to_string().contains("registering index handlers"));
    }

    #[test]
    fn test_rebuild_preflight_rejects_plan_failure_before_file_selection() {
        let snapshot = snapshot_without_builtin_indexes();
        let mut registry =
            IndexRegistry::new(Default::default(), Default::default(), Default::default());
        assert!(validate_rebuild_plan(&registry, &snapshot, IndexBuildType::Manual).is_ok());
        registry.register(Arc::new(FailingPlanHandler)).unwrap();
        assert!(validate_rebuild_plan(&registry, &snapshot, IndexBuildType::Manual).is_err());
    }

    #[test]
    fn test_required_handlers_cover_schema_and_both_persisted_locations() {
        use crate::sst::file::IndexType;
        let registry =
            IndexRegistry::new(Default::default(), Default::default(), Default::default());
        for kind in [IndexType::HllIndex, IndexType::KllIndex, IndexType::MgIndex] {
            let mut snapshot = snapshot_without_builtin_indexes();
            let schema =
                &mut Arc::make_mut(&mut snapshot.metadata).column_metadatas[0].column_schema;
            let (key, value) = match kind {
                IndexType::HllIndex => (datatypes::schema::HLL_KEY, r#"{"precision":10}"#),
                IndexType::KllIndex => (datatypes::schema::KLL_KEY, r#"{"capacity":64}"#),
                IndexType::MgIndex => (datatypes::schema::MG_KEY, r#"{"capacity":64}"#),
                _ => unreachable!(),
            };
            schema.mut_metadata().insert(key.into(), value.into());
            assert!(
                registry
                    .validate_required_kinds(&snapshot.metadata, [])
                    .is_err()
            );
            assert!(validate_rebuild_plan(&registry, &snapshot, IndexBuildType::Manual).is_err());
            assert!(
                registry
                    .plan(&PlanContext {
                        metadata: &snapshot.metadata,
                        index_options: &snapshot.index_options,
                        build_type: IndexBuildType::Flush,
                        rebuild_source: None,
                        existing_indexes: &[],
                    })
                    .check_success()
                    .is_ok()
            );
            let snapshot = snapshot_without_builtin_indexes();
            for column_level in [false, true] {
                let mut file = FileMeta::default();
                if column_level {
                    file.indexes.push(ColumnIndexMetadata {
                        column_id: 0,
                        created_indexes: smallvec::smallvec![kind],
                        ..Default::default()
                    });
                } else {
                    file.available_indexes.push(kind);
                }
                // Historical descriptors alone do not require the provider.
                assert!(
                    validate_rebuild_plan(&registry, &snapshot, IndexBuildType::Manual).is_ok()
                );
                assert!(index_needs_rebuild(
                    &registry,
                    &snapshot,
                    &file,
                    IndexBuildType::Manual
                ));
                // Compaction's strict input validation remains available to its writer.
                assert!(
                    registry
                        .validate_required_kinds(&snapshot.metadata, [&file])
                        .is_err()
                );
            }
        }
        let snapshot = snapshot_without_builtin_indexes();
        let legacy = FileMeta {
            available_indexes: smallvec::smallvec![IndexType::VectorIndex],
            ..Default::default()
        };
        assert!(validate_rebuild_plan(&registry, &snapshot, IndexBuildType::Manual).is_ok());
        assert!(
            registry
                .validate_required_kinds(&snapshot.metadata, [&legacy])
                .is_ok()
        );
    }
}
