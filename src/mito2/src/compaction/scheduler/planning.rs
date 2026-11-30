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
use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use api::v1::region::compact_request;
use common_base::Plugins;
use common_meta::key::SchemaMetadataManagerRef;
use common_telemetry::{debug, error, info, warn};
use common_time::TimeToLive;
use common_time::range::TimestampRange;
use futures::FutureExt;
use snafu::ResultExt;
use store_api::storage::RegionId;
use tokio::sync::mpsc::{self, Sender};

use crate::access_layer::AccessLayerRef;
use crate::cache::CacheManagerRef;
use crate::compaction::compactor::{CompactionRegion, CompactionVersion};
use crate::compaction::last_non_null;
use crate::compaction::picker::{PickerOutput, new_picker, new_twcs_picker};
use crate::compaction::scheduler::history::{PickHistory, PickKey};
use crate::compaction::scheduler::state::{
    CompactingFiles, CompactionExecution, CompactionPhase, CompactionTaskState, CompactionTrigger,
};
use crate::compaction::scheduler::{CompactionScheduler, CompactionTransition};
use crate::compaction::unit::CompactionUnit;
use crate::compaction::{CompactionOutput, find_dynamic_options, format_panic_reason};
use crate::config::MitoConfig;
use crate::error::{CompactRegionSnafu, Error, RemoteCompactionSnafu, Result, UnexpectedSnafu};
use crate::metrics::{
    COMPACTION_MEMORY_REJECTED, COMPACTION_STAGE_ELAPSED, INFLIGHT_COMPACTION_COUNT,
};
use crate::region::ManifestContextRef;
use crate::region::options::{MergeMode, RegionOptions};
use crate::request::{BackgroundNotify, OutputTx, WorkerRequest, WorkerRequestWithTime};
use crate::schedule::remote_job_scheduler::{
    CompactionJob, DefaultNotifier, RemoteJob, RemoteJobSchedulerRef,
};
use crate::sst::file::FileHandle;
use crate::sst::version::SstVersion;
use crate::worker::WorkerListener;

/// Groups disjoint merge units into at most `limit` RPCs. Expiration retains its
/// original single-job ordering, as do plans with only one dependency group.
pub(super) fn remote_groups(output: &PickerOutput, limit: usize) -> Vec<PickerOutput> {
    if limit <= 1 || output.outputs.len() < 2 || !output.expired_ssts.is_empty() {
        return Vec::new();
    }
    let Some(units) = CompactionUnit::from_picker(output.clone()) else {
        return Vec::new();
    };
    if units.len() < 2 {
        return Vec::new();
    }
    let count = limit.min(units.len());
    let mut groups = vec![
        PickerOutput {
            time_window_size: output.time_window_size,
            max_file_size: output.max_file_size,
            ..Default::default()
        };
        count
    ];
    for (index, unit) in units.into_iter().rev().enumerate() {
        groups[index % count].outputs.extend(unit.outputs);
    }
    groups
}

/// Region compaction request.
pub struct CompactionRequest {
    /// Private snapshot for automatic regular planning; manual requests carry none.
    pub(crate) pick_history: Option<PickHistory>,
    pub(crate) engine_config: Arc<MitoConfig>,
    pub(crate) current_version: CompactionVersion,
    pub(crate) access_layer: AccessLayerRef,
    /// Sender to send notification to the region worker.
    pub(crate) request_sender: mpsc::Sender<WorkerRequestWithTime>,
    /// Start time of compaction task.
    pub(crate) start_time: Instant,
    pub(crate) cache_manager: CacheManagerRef,
    pub(crate) manifest_ctx: ManifestContextRef,
    pub(crate) listener: WorkerListener,
    pub(crate) schema_metadata_manager: SchemaMetadataManagerRef,
    pub(crate) max_parallelism: usize,
}

impl CompactionRequest {
    pub(crate) fn region_id(&self) -> RegionId {
        self.current_version.metadata.region_id
    }
}

/// Result returned to the worker after background compaction planning.
pub(crate) enum CompactionPlanningResult {
    Prepared(PreparedCompaction),
    /// Returns automatic history even for an empty plan, to prune stale eligibility.
    NoPlan(Option<PickHistory>),
    Error(Arc<Error>),
}

impl fmt::Debug for CompactionPlanningResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Prepared(prepared) => f
                .debug_tuple("Prepared")
                .field(&prepared.compaction_region.region_id)
                .finish(),
            Self::NoPlan(_) => f.write_str("NoPlan"),
            Self::Error(err) => f.debug_tuple("Error").field(err).finish(),
        }
    }
}

/// Pure planning completion sent back to the owning region worker.
#[derive(Debug)]
pub(crate) struct CompactionPickFinished {
    pub(crate) region_id: RegionId,
    pub(crate) plan_id: u64,
    pub(crate) result: CompactionPlanningResult,
}

pub(crate) struct PreparedCompaction {
    /// Updated automatic snapshot, installed only after the worker accepts the plan.
    /// Manual planning returns `None` and leaves resident waiting ages unchanged.
    pick_history: Option<PickHistory>,
    pub(super) compaction_region: CompactionRegion,
    pub(super) picker_output: PickerOutput,
    start_time: Instant,
    ttl: TimeToLive,
}

/// Scheduler policy applied between stateless discovery and semantic closure.
/// Runs on the planning runtime with a private history snapshot, never on the
/// worker or through a shared mutex. Stale results cannot mutate resident state.
async fn pick_automatic(
    region: &CompactionRegion,
    history: &mut PickHistory,
    max_outputs: Option<usize>,
    time_range: Option<TimestampRange>,
    remote_jobs: usize,
) -> Result<Option<PickerOutput>> {
    let picker = new_twcs_picker(&region.region_options, max_outputs, time_range, false);
    let mut candidates = picker.discover(region).await?;
    let last_non_null = region.region_options.merge_mode() == MergeMode::LastNonNull;
    let now = Instant::now();
    candidates.candidates = history.rank_candidates(candidates.candidates, now);
    if !last_non_null {
        candidates
            .candidates
            .truncate(max_outputs.unwrap_or(usize::MAX));
    }
    // finish() reverses candidates for the compactor's pop order. Keep seed
    // identities in that same order without retaining them in execution state.
    let keys: Vec<_> = candidates
        .candidates
        .iter()
        .rev()
        .map(PickKey::from)
        .collect();
    let output = if !last_non_null && remote_jobs > 1 {
        candidates
            .finish_with_active_l0_capacity(
                remote_jobs.min(max_outputs.unwrap_or(1)),
                picker.trigger_file_num,
            )
            .await?
    } else {
        candidates.finish().await?
    };
    if last_non_null {
        let (output, attempted_seeds) =
            last_non_null::close_outputs(region, output, max_outputs).await?;
        history.acknowledge(attempted_seeds.into_iter().map(|index| keys[index]), now);
        Ok(output)
    } else {
        history.acknowledge(keys.into_iter(), now);
        Ok((!output.outputs.is_empty() || !output.expired_ssts.is_empty()).then_some(output))
    }
}

/// Exercises automatic selection and closure from cross-module regression tests.
#[cfg(test)]
pub(crate) async fn pick_automatic_for_test(
    region: &CompactionRegion,
    history: &mut PickHistory,
    max_outputs: Option<usize>,
) -> Result<Option<PickerOutput>> {
    pick_automatic(region, history, max_outputs, None, 1).await
}

impl CompactionScheduler {
    pub(super) fn dispatch_compaction_planning(
        &mut self,
        plan_id: u64,
        request: CompactionRequest,
        options: compact_request::Options,
        time_range: Option<TimestampRange>,
        trigger: CompactionTrigger,
    ) {
        if let Some(status) = self.region_status.get_mut(&request.region_id()) {
            status.active.task_state.get_or_insert_with(|| {
                CompactionTaskState::new(
                    request.region_id(),
                    &options,
                    request.max_parallelism,
                    time_range,
                    trigger,
                )
            });
            status.publish_state();
        }
        let plugins = self.plugins.clone();
        let max_background_compactions = self.engine_config.max_background_compactions;
        let remote_jobs = self.remote_jobs_per_region;
        common_runtime::spawn_compact(async move {
            let region_id = request.region_id();
            let request_sender = request.request_sender.clone();
            let planning = Self::prepare_compaction(
                request,
                options,
                plugins,
                max_background_compactions,
                remote_jobs,
                time_range,
                trigger,
            );
            Self::notify_planning_result(region_id, plan_id, request_sender, planning).await;
        });
    }

    /// Runs the planning future and always sends the planning result back to
    /// the worker, even if the planning panics.
    ///
    /// The worker only leaves the picking phase after it receives the
    /// `CompactionPickFinished` notification. If a panicked planning task
    /// swallowed the notification, the region would be stuck in the picking
    /// phase forever, blocking all future compactions and pending DDLs (e.g.
    /// entering staging) of the region.
    pub(super) async fn notify_planning_result(
        region_id: RegionId,
        plan_id: u64,
        request_sender: Sender<WorkerRequestWithTime>,
        planning: impl Future<Output = CompactionPlanningResult> + Send,
    ) {
        // The idiomatic way to handle a panic result.
        let result = std::panic::AssertUnwindSafe(planning).catch_unwind().await.unwrap_or_else(|payload| {
            let reason = format_panic_reason(payload.as_ref());
            CompactionPlanningResult::Error(Arc::new(
                UnexpectedSnafu {
                    reason: format!(
                        "Compaction planning panicked for region {region_id}, plan_id {plan_id}: {reason}"
                    ),
                }
                    .build(),
            ))
        });
        if let CompactionPlanningResult::Error(err) = &result {
            error!(err; "Compaction planning failed for region {}, plan_id: {}", region_id, plan_id);
        }
        let request = WorkerRequestWithTime::new(WorkerRequest::Background {
            region_id,
            notify: BackgroundNotify::CompactionPickFinished(CompactionPickFinished {
                region_id,
                plan_id,
                result,
            }),
        });
        if request_sender.send(request).await.is_err() {
            warn!("Failed to send compaction planning result for region {region_id}");
        }
    }

    async fn prepare_compaction(
        request: CompactionRequest,
        options: compact_request::Options,
        plugins: Plugins,
        max_background_compactions: usize,
        remote_jobs: usize,
        time_range: Option<TimestampRange>,
        trigger: CompactionTrigger,
    ) -> CompactionPlanningResult {
        let region_id = request.region_id();
        let (dynamic_compaction_opts, ttl) = find_dynamic_options(
            region_id,
            &request.current_version.options,
            &request.schema_metadata_manager,
        )
        .await
        .unwrap_or_else(|e| {
            warn!(e; "Failed to find dynamic options for region: {}", region_id);
            (
                request.current_version.options.compaction.clone(),
                request.current_version.options.ttl.unwrap_or_default(),
            )
        });

        // Bound accepted work independently of discovery. Waiting compensation
        // persists across batches, including when automatic execution is serial.
        let max_picker_outputs = max_background_compactions.min(request.max_parallelism.max(1));
        let region_options = RegionOptions {
            compaction: dynamic_compaction_opts,
            ..request.current_version.options.clone()
        };
        let region_id = request.region_id();
        let CompactionRequest {
            pick_history,
            engine_config,
            current_version,
            access_layer,
            request_sender: _,
            start_time,
            cache_manager,
            manifest_ctx,
            listener,
            schema_metadata_manager: _,
            max_parallelism,
        } = request;

        let compaction_region = CompactionRegion {
            region_id,
            current_version: current_version.clone(),
            region_options,
            engine_config: engine_config.clone(),
            region_metadata: current_version.metadata.clone(),
            cache_manager: cache_manager.clone(),
            access_layer: access_layer.clone(),
            manifest_ctx: manifest_ctx.clone(),
            file_purger: None,
            ttl: Some(ttl),
            max_parallelism,
            plugins,
        };

        listener.on_compaction_pick_begin(region_id).await;
        let _pick_timer = COMPACTION_STAGE_ELAPSED
            .with_label_values(&["pick"])
            .start_timer();
        let mut history = pick_history;
        let picked = if let Some(history) = &mut history {
            pick_automatic(
                &compaction_region,
                history,
                Some(max_picker_outputs),
                time_range,
                if compaction_region
                    .region_options
                    .compaction
                    .remote_compaction()
                    && compaction_region
                        .plugins
                        .get::<RemoteJobSchedulerRef>()
                        .is_some()
                {
                    remote_jobs
                } else {
                    1
                },
            )
            .await
        } else {
            new_picker(
                &options,
                &compaction_region.region_options,
                Some(max_picker_outputs),
                time_range,
                trigger == CompactionTrigger::Manual,
            )
            .pick(&compaction_region)
            .await
        };
        let picker_output = match picked {
            Ok(Some(output)) => output,
            Ok(None) => return CompactionPlanningResult::NoPlan(history),
            Err(err) => return CompactionPlanningResult::Error(Arc::new(err)),
        };

        CompactionPlanningResult::Prepared(PreparedCompaction {
            pick_history: history,
            compaction_region,
            picker_output,
            start_time,
            ttl,
        })
    }

    /// Applies a background planning result to the current compaction lifecycle.
    ///
    /// # Returns
    ///
    /// Reports an automatic follow-up dispatched after Picking, or DDL requests
    /// released when Picking terminates without creating an execution. The
    /// owning worker must dispatch returned DDLs immediately because no
    /// execution callback will follow.
    pub(super) async fn handle_compaction_pick_finished_inner(
        &mut self,
        finished: CompactionPickFinished,
        manifest_ctx: &ManifestContextRef,
        schema_metadata_manager: SchemaMetadataManagerRef,
    ) -> CompactionTransition {
        let region_id = finished.region_id;
        let plan_id = finished.plan_id;
        let Some(status) = self.region_status.get_mut(&region_id) else {
            return CompactionTransition::NoAction;
        };

        if !status.is_picking(finished.plan_id) {
            return CompactionTransition::NoAction;
        }
        // Cancellation during Picking is completed by this notification. No
        // execution callback will follow, so return DDLs released by the fence.
        if !status.accept_plan(finished.plan_id) {
            return self.finish_cancelled_compaction(
                region_id,
                manifest_ctx,
                schema_metadata_manager,
            );
        }

        // Manual/error results retain the resident history. Automatic snapshots
        // replace it below only after passing the same lifecycle fence.
        match finished.result {
            CompactionPlanningResult::Prepared(mut prepared) => {
                if let Some(history) = prepared.pick_history.take() {
                    status.pick_history = history;
                }
                let current = status.version_control.current().version;
                let Some(picker_output) =
                    refresh_picker_output(prepared.picker_output, &current.ssts)
                else {
                    return self
                        .finish_compaction_planning(
                            region_id,
                            None,
                            manifest_ctx,
                            schema_metadata_manager,
                        )
                        .await;
                };
                let Some(files) = CompactingFiles::try_new(&picker_output) else {
                    return self
                        .finish_compaction_planning(
                            region_id,
                            None,
                            manifest_ctx,
                            schema_metadata_manager,
                        )
                        .await;
                };
                prepared.picker_output = picker_output;
                let Some(status) = self.region_status.get_mut(&region_id) else {
                    return CompactionTransition::NoAction;
                };
                if let Some(info) = &mut status.active.task_state {
                    info.accept_plan(&prepared.compaction_region, &prepared.picker_output);
                }
                status.publish_state();
                let waiters = status.take_waiters();
                match self
                    .prepare_or_submit_compaction(prepared, files, waiters, plan_id)
                    .await
                {
                    Ok(Some(phase)) => {
                        if let Some(status) = self.region_status.get_mut(&region_id) {
                            status.set_phase(phase);
                        }
                        self.dispatch_local_units(region_id);
                        // The execution now owns the terminal transition. Any
                        // fenced DDLs remain queued until its callback arrives.
                        self.finish_local_units(region_id, manifest_ctx, schema_metadata_manager)
                            .await
                    }
                    Ok(None) => {
                        self.finish_compaction_planning(
                            region_id,
                            None,
                            manifest_ctx,
                            schema_metadata_manager,
                        )
                        .await
                    }
                    Err(err) => {
                        self.fail_compaction(region_id, Arc::new(err));
                        CompactionTransition::NoAction
                    }
                }
            }
            // These paths never create an execution. Finish the Picking
            // lifecycle here and release DDLs if no follow-up was scheduled.
            CompactionPlanningResult::NoPlan(history) => {
                if let Some(history) = history {
                    status.pick_history = history;
                }
                self.finish_compaction_planning(
                    region_id,
                    None,
                    manifest_ctx,
                    schema_metadata_manager,
                )
                .await
            }
            CompactionPlanningResult::Error(err) => {
                self.finish_compaction_planning(
                    region_id,
                    Some(err),
                    manifest_ctx,
                    schema_metadata_manager,
                )
                .await
            }
        }
    }

    async fn finish_compaction_planning(
        &mut self,
        region_id: RegionId,
        err: Option<Arc<Error>>,
        manifest_ctx: &ManifestContextRef,
        schema_metadata_manager: SchemaMetadataManagerRef,
    ) -> CompactionTransition {
        let Some(status) = self.region_status.get_mut(&region_id) else {
            return CompactionTransition::NoAction;
        };
        for waiter in status.take_waiters() {
            if let Some(err) = &err {
                waiter.send(Err(err.clone()).context(CompactRegionSnafu { region_id }));
            } else {
                waiter.send(Ok(0));
            }
        }

        if let Some(ddls) = self.take_ready_ddls(region_id) {
            return CompactionTransition::DdlReady(ddls);
        }
        if self.handle_pending_compaction_request(
            region_id,
            manifest_ctx,
            schema_metadata_manager.clone(),
        ) {
            return CompactionTransition::NoAction;
        }

        let Some(status) = self.region_status.get_mut(&region_id) else {
            return CompactionTransition::NoAction;
        };

        if status.active.reset_automatic_followup()
            && self.schedule_automatic_followup(region_id, manifest_ctx, schema_metadata_manager)
        {
            return CompactionTransition::AutomaticFollowupScheduled;
        }

        if let Some(status) = self.region_status.get_mut(&region_id) {
            status.become_idle();
        }
        CompactionTransition::NoAction
    }

    /// Submits one job per input-disjoint group. Once a child is accepted the
    /// remaining callbacks own the round, including after partial submission.
    async fn submit_remote_groups(
        &mut self,
        scheduler: &RemoteJobSchedulerRef,
        prepared: &PreparedCompaction,
        groups: Vec<PickerOutput>,
        files: &CompactingFiles,
        plan_id: u64,
    ) -> Result<CompactionPhase> {
        let compaction_region = &prepared.compaction_region;
        let region_id = compaction_region.region_id;
        let start_time = prepared.start_time;
        let ttl = prepared.ttl;
        let mut requests = Vec::with_capacity(groups.len());
        let total = groups.len();
        for group in groups {
            let id = Self::next_plan_id(&mut self.next_plan_id);
            let inputs = group
                .outputs
                .iter()
                .flat_map(|o| &o.inputs)
                .cloned()
                .collect::<Vec<_>>();
            let leases = files.for_inputs(&inputs);
            let input_count = leases.len();
            let input_bytes = leases.input_bytes();
            let execution = CompactionExecution::new(id, leases);
            let notifier = DefaultNotifier::new(self.request_sender.clone(), execution.clone());
            let job = CompactionJob {
                compaction_region: compaction_region.clone(),
                picker_output: group,
                start_time,
                waiters: Vec::new(),
                ttl,
            };
            let scheduler = scheduler.clone();
            requests.push(async move {
                let result = scheduler
                    .schedule(RemoteJob::CompactionJob(job), Box::new(notifier))
                    .await;
                (execution, input_count, input_bytes, result)
            });
        }
        let mut remaining = std::collections::HashMap::new();
        let mut error = None;
        for (execution, input_count, input_bytes, result) in
            futures::future::join_all(requests).await
        {
            let child_id = execution.plan_id();
            match result {
                Ok(job_id) => {
                    info!(%region_id, plan_id, child_id, %job_id, total, input_count, input_bytes, "Scheduled remote compaction unit");
                    INFLIGHT_COMPACTION_COUNT.inc();
                    remaining.insert(child_id, execution);
                }
                Err(e) => {
                    warn!(%region_id, plan_id, child_id, reason = %e.reason, "Remote compaction unit submission failed");
                    error = Some(
                        RemoteCompactionSnafu {
                            region_id,
                            job_id: None,
                            reason: e.reason,
                        }
                        .build(),
                    );
                }
            }
        }

        crate::metrics::REMOTE_COMPACTION_JOBS_PER_PLAN.observe(remaining.len() as f64);
        if remaining.is_empty()
            && let Some(error) = error
        {
            return Err(error);
        }
        Ok(CompactionPhase::RemoteBatch {
            remaining,
            total,
            error: error.map(Arc::new),
            made_progress: false,
        })
    }

    /// Submits a remote job, or prepares local unit tasks without submitting them.
    /// The caller dispatches local units after installing the returned phase.
    async fn prepare_or_submit_compaction(
        &mut self,
        prepared: PreparedCompaction,
        files: CompactingFiles,
        waiters: Vec<OutputTx>,
        plan_id: u64,
    ) -> Result<Option<CompactionPhase>> {
        let region_id = prepared.compaction_region.region_id;
        let options = &prepared.compaction_region.region_options.compaction;
        if self.remote_jobs_per_region > 1
            && options.remote_compaction()
            && waiters.is_empty()
            && self
                .region_status
                .get(&region_id)
                .is_some_and(|s| !s.is_manual_compaction())
            && let Some(scheduler) = self.plugins.get::<RemoteJobSchedulerRef>()
        {
            let groups = remote_groups(&prepared.picker_output, self.remote_jobs_per_region);
            if !groups.is_empty() {
                match self
                    .submit_remote_groups(&scheduler, &prepared, groups, &files, plan_id)
                    .await
                {
                    Ok(phase) => return Ok(Some(phase)),
                    Err(err) if options.fallback_to_local() => {
                        warn!(err; "All remote submissions failed for region {region_id}, using local compaction");
                        // Only the local branch below may handle these files now.
                        return self.prepare_local_plan(
                            prepared.compaction_region,
                            prepared.picker_output,
                            files,
                            waiters,
                        );
                    }
                    Err(err) => return Err(err),
                }
            }
        }
        let PreparedCompaction {
            pick_history: _,
            compaction_region,
            picker_output,
            start_time,
            ttl,
        } = prepared;
        let region_id = compaction_region.region_id;
        let dynamic_compaction_opts = &compaction_region.region_options.compaction;

        // If specified to run compaction remotely, we schedule the compaction job remotely.
        // It will fall back to local compaction if there is no remote job scheduler.
        let waiters = if dynamic_compaction_opts.remote_compaction() {
            if let Some(remote_job_scheduler) = &self.plugins.get::<RemoteJobSchedulerRef>() {
                let execution = CompactionExecution::new(plan_id, files.clone());
                let remote_compaction_job = CompactionJob {
                    compaction_region: compaction_region.clone(),
                    picker_output: picker_output.clone(),
                    start_time,
                    waiters,
                    ttl,
                };

                let result = remote_job_scheduler
                    .schedule(
                        RemoteJob::CompactionJob(remote_compaction_job),
                        Box::new(DefaultNotifier::new(
                            self.request_sender.clone(),
                            execution.clone(),
                        )),
                    )
                    .await;

                match result {
                    Ok(job_id) => {
                        info!(
                            "Scheduled remote compaction job {} for region {}",
                            job_id, region_id
                        );
                        INFLIGHT_COMPACTION_COUNT.inc();
                        crate::metrics::REMOTE_COMPACTION_JOBS_PER_PLAN.observe(1.0);
                        return Ok(Some(CompactionPhase::Remote { execution }));
                    }
                    Err(e) => {
                        if !dynamic_compaction_opts.fallback_to_local() {
                            error!(e; "Failed to schedule remote compaction job for region {}", region_id);
                            if let Some(status) = self.region_status.get_mut(&region_id) {
                                status.extend_waiters(e.waiters);
                            }
                            return RemoteCompactionSnafu {
                                region_id,
                                job_id: None,
                                reason: e.reason,
                            }
                            .fail();
                        }

                        error!(e; "Failed to schedule remote compaction job for region {}, fallback to local compaction", region_id);
                        // An error may be ambiguous after the remote scheduler consumed
                        // the notifier. Fence a delayed remote callback from the local fallback.
                        e.waiters
                    }
                }
            } else {
                debug!(
                    "Remote compaction is not enabled, fallback to local compaction for region {}",
                    region_id
                );
                waiters
            }
        } else {
            waiters
        };

        self.prepare_local_plan(compaction_region, picker_output, files, waiters)
    }

    fn prepare_local_plan(
        &mut self,
        compaction_region: CompactionRegion,
        picker_output: PickerOutput,
        files: CompactingFiles,
        waiters: Vec<OutputTx>,
    ) -> Result<Option<CompactionPhase>> {
        let region_id = compaction_region.region_id;
        let units = CompactionUnit::from_picker(picker_output);
        if let Some(status) = self.region_status.get_mut(&region_id) {
            status.extend_waiters(waiters);
        }
        let Some(mut units) = units else {
            return UnexpectedSnafu {
                reason: "Compaction plan expires a merge input",
            }
            .fail();
        };
        units.retain(|unit| {
            let estimated_bytes =
compaction_region.estimated_memory_bytes(unit);
            let Some(limit_bytes) = self.exceeds_compaction_memory_limit(estimated_bytes) else { return true };
            COMPACTION_MEMORY_REJECTED
                .with_label_values(&["oversized"])
                .inc();
            warn!(
                "Skip compaction for region {} because estimated memory {} bytes exceeds compaction memory limit {} bytes",
                region_id, estimated_bytes, limit_bytes,
            );
            false
        });
        if units.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.prepare_local_units(
            compaction_region,
            units,
            files,
        )?))
    }

    fn exceeds_compaction_memory_limit(&self, estimated_bytes: u64) -> Option<u64> {
        let limit_bytes = self.memory_manager.limit_bytes();
        if limit_bytes > 0 && estimated_bytes > limit_bytes {
            Some(limit_bytes)
        } else {
            None
        }
    }
}

/// Rebuilds picker output with current SST handles while preserving the picker's grouping.
///
/// Picking runs in background on a version snapshot that may be stale by the
/// time the plan is accepted: a concurrent flush, compaction or index rebuild
/// can replace a selected file with a new handle carrying updated metadata
/// (e.g. `index_version`), or remove the file entirely. The handles in the
/// picker output therefore cannot be used as-is; re-resolving them against the
/// current version both detects gone files (aborting the plan) and ensures the
/// execution reads and reserves the up-to-date handle.
fn refresh_picker_output(output: PickerOutput, current: &SstVersion) -> Option<PickerOutput> {
    let refresh = |file: FileHandle| {
        current
            .file_for_compaction(&file)
            .filter(|current| !current.is_deleted() && !current.compacting())
            .cloned()
    };
    let outputs = output
        .outputs
        .into_iter()
        .map(|output| {
            let inputs = output
                .inputs
                .into_iter()
                .map(&refresh)
                .collect::<Option<Vec<_>>>()?;
            Some(CompactionOutput { inputs, ..output })
        })
        .collect::<Option<Vec<_>>>()?;
    let expired_ssts = output
        .expired_ssts
        .into_iter()
        .map(refresh)
        .collect::<Option<Vec<_>>>()?;

    Some(PickerOutput {
        outputs,
        expired_ssts,
        time_window_size: output.time_window_size,
        max_file_size: output.max_file_size,
    })
}
