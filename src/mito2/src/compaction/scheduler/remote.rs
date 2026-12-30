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
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use common_telemetry::{error, warn};
use common_time::TimeToLive;
use futures::FutureExt;
use snafu::ensure;
use tokio::sync::oneshot;

use crate::compaction::compactor::{CompactionRegion, RemotePublication};
use crate::compaction::format_panic_reason;
use crate::compaction::picker::PickerOutput;
use crate::compaction::scheduler::local::InflightCompaction;
use crate::compaction::task::{CompactionLocation, CompactionTask};
use crate::compaction::unit::CompactionUnit;
use crate::error::{CompactionCancelledSnafu, RemoteCompactionSnafu, Result, UnexpectedSnafu};
use crate::manifest::action::RegionEdit;
use crate::metrics::INFLIGHT_COMPACTION_COUNT;
use crate::request::OutputTx;
use crate::schedule::remote_job_scheduler::{
    CompactionJob, CompactionJobResult, Notifier, RemoteJob, RemoteJobResult, RemoteJobSchedulerRef,
};
use crate::schedule::scheduler::Job;
use crate::sst::version::SstVersion;

/// Dispatches independent units from one pick without occupying local execution slots.
pub(crate) struct RemoteUnitScheduler {
    region: CompactionRegion,
    scheduler: RemoteJobSchedulerRef,
    start_time: Instant,
    ttl: TimeToLive,
    /// Local merge budget re-checked before a rejected submission falls back.
    local_memory_limit: u64,
}

impl fmt::Debug for RemoteUnitScheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteUnitScheduler")
            .field("region_id", &self.region.region_id)
            .finish_non_exhaustive()
    }
}

impl RemoteUnitScheduler {
    /// Retains only the region resources needed to dispatch and publish a picked unit.
    pub(crate) fn new(
        mut region: CompactionRegion,
        scheduler: RemoteJobSchedulerRef,
        start_time: Instant,
        ttl: TimeToLive,
        local_memory_limit: u64,
    ) -> Self {
        // The job's picker output owns its inputs. Keeping the planning snapshot here
        // would pin the SSTs of unrelated units until the last callback returns.
        region.current_version.ssts = Arc::new(SstVersion::new(region.region_metadata.clone()));
        region.max_parallelism = 1;
        Self {
            region,
            scheduler,
            start_time,
            ttl,
            local_memory_limit,
        }
    }

    /// Returns the local merge budget for a rejected submission's fallback.
    pub(crate) fn local_memory_limit(&self) -> u64 {
        self.local_memory_limit
    }

    /// Runs `completion` once, after the remote task or its local fallback has exited.
    pub(crate) fn submit(
        self: &Arc<Self>,
        task: CompactionTask,
        enqueue_local: impl FnOnce(CompactionTask, Job) -> Result<()> + Send + 'static,
        completion: Job,
    ) {
        let remote = self.clone();
        let region_id = self.region.region_id;
        let plan_id = task.execution.plan_id();
        common_runtime::spawn_compact(async move {
            let mut local_exit = None;
            let run = async {
                let job = remote.run_remote(task);
                let Some(task) =
                    InflightCompaction::run(job, INFLIGHT_COMPACTION_COUNT.clone()).await
                else {
                    return;
                };
                // Arm the exit fence before handoff: even a scheduler that panics after
                // accepting the task must not release its inputs early.
                let (done, exit) = oneshot::channel();
                local_exit = Some(exit);
                let signal = Box::pin(async move {
                    let _ = done.send(());
                });
                if let Err(err) = enqueue_local(task, signal) {
                    error!(err; "Local fallback rejected for region {region_id}, plan_id {plan_id}");
                }
            };
            if let Err(panic) = AssertUnwindSafe(run).catch_unwind().await {
                error!(
                    "Compaction unit panicked for region {region_id}, plan_id {plan_id}: {}",
                    format_panic_reason(panic.as_ref())
                );
            }
            if let Some(exit) = local_exit {
                // The coordinator ran the signal after dropping the task, or rejected both.
                let _ = exit.await;
            }
            completion.await;
        });
    }

    /// Returns the still-leased task only if its remote submission can safely be retried locally.
    async fn run_remote(&self, task: CompactionTask) -> Option<CompactionTask> {
        task.state.mark_started();
        let cancellation = task.state.cancel_token();
        let outcome = tokio::select! {
            biased;
            _ = cancellation.cancelled() => CompactionCancelledSnafu.fail(),
            result = self.execute(&task) => result,
        };
        let Some(result) = outcome.transpose() else {
            return Some(task);
        };
        task.complete(result, self.start_time, CompactionLocation::Remote)
            .await;
        None
    }

    /// Submits one job and waits for its already-published edit. `Ok(None)` requests local fallback.
    async fn execute(&self, task: &CompactionTask) -> Result<Option<RegionEdit>> {
        let region_id = self.region.region_id;
        let permit = RevokeOnExit(RemotePublication::new(&task.unit, task.state.clone()));
        let (sender, receiver) = oneshot::channel();
        let create = async {
            let job = self.build_job(&task.unit, permit.0.clone());
            let notifier = Box::new(UnitNotifier(Mutex::new(Some(sender))));
            self.scheduler.schedule(job, notifier).await
        };
        let job_id = match AssertUnwindSafe(create).catch_unwind().await {
            Ok(Ok(id)) => Some(id),
            // CreateJob can fail after handing the job off. If the publisher won the
            // race, only its callback can finish this unit, even without a returned job ID.
            _ if !permit.0.revoke() => {
                warn!(
                    "Remote publication already claimed for region {region_id} after submission failed; waiting for callback"
                );
                None
            }
            Ok(Err(err)) if self.region.region_options.compaction.fallback_to_local() => {
                warn!(err; "Remote submission rejected for region {region_id}; retrying unit locally");
                return Ok(None);
            }
            Ok(Err(err)) => {
                return RemoteCompactionSnafu {
                    region_id,
                    job_id: None,
                    reason: err.reason,
                }
                .fail();
            }
            Err(panic) => {
                return UnexpectedSnafu {
                    reason: format!(
                        "Remote submission panicked for region {region_id}: {}",
                        format_panic_reason(panic.as_ref())
                    ),
                }
                .fail();
            }
        };
        let result = match receiver.await {
            Ok(result) => result,
            Err(_) => {
                // Revoking here is the only safe way to tell "no publisher can
                // write" from "the publisher already claimed". The drop guard
                // revokes too late to close that race.
                if !permit.0.revoke() {
                    self.fence_claimed_publication().await;
                }
                return RemoteCompactionSnafu {
                    region_id,
                    job_id,
                    reason: "Remote notifier dropped without a result",
                }
                .fail();
            }
        };
        if result.region_id != region_id || job_id.is_some_and(|id| result.job_id != id) {
            if !permit.0.revoke() {
                self.fence_claimed_publication().await;
            }
            return RemoteCompactionSnafu {
                region_id,
                job_id,
                reason: format!(
                    "Unexpected callback for job {} in region {}",
                    result.job_id, result.region_id
                ),
            }
            .fail();
        }
        let edit = result.region_edit?;
        // A guarded publisher has already crossed this boundary. Notifiers reporting
        // an already-published edit must pass the same worker apply fence.
        ensure!(task.state.mark_commit_started(), CompactionCancelledSnafu);
        Ok(Some(edit))
    }

    /// Fences the owning region after a claimed publication loses its callback.
    ///
    /// The claim is irreversible, so revoking the publication cannot stop the
    /// publisher. If its edit is persisted, the worker's live version does not
    /// include it; reloading the region from the manifest restores that state
    /// instead of trusting a failed callback.
    async fn fence_claimed_publication(&self) {
        let mut manager = self.region.manifest_ctx.manifest_manager.write().await;
        self.region
            .manifest_ctx
            .fence_for_reload(&mut manager, self.region.region_id)
            .await;
    }

    fn build_job(&self, unit: &CompactionUnit, permit: RemotePublication) -> RemoteJob {
        debug_assert!(unit.outputs.len() <= 1);
        RemoteJob::CompactionJob(CompactionJob {
            compaction_region: CompactionRegion {
                remote_publication: Some(permit),
                ..self.region.clone()
            },
            picker_output: PickerOutput {
                cache_window_start: unit.cache_window_start,
                outputs: unit.outputs.clone(),
                expired_ssts: if unit.outputs.is_empty() {
                    unit.inputs.clone()
                } else {
                    Vec::new()
                },
                time_window_size: unit.time_window_size,
                max_file_size: unit.max_file_size,
            },
            cache_window_start: unit.cache_window_start,
            start_time: self.start_time,
            ttl: self.ttl,
            waiters: Vec::new(),
        })
    }
}

/// A scheduler may retain the region after losing its notifier, or even after a panic.
/// It must not be able to start publishing once the unit has exited.
struct RevokeOnExit(RemotePublication);

impl Drop for RevokeOnExit {
    fn drop(&mut self) {
        let _ = self.0.revoke();
    }
}

/// Sends at most one callback to its unit, without holding any input lease or parent waiter.
struct UnitNotifier(Mutex<Option<oneshot::Sender<CompactionJobResult>>>);

#[async_trait::async_trait]
impl Notifier for UnitNotifier {
    async fn notify(&self, result: RemoteJobResult, _waiters: Vec<OutputTx>) {
        let RemoteJobResult::CompactionJobResult(result) = result;
        let sender = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(sender) = sender {
            let _ = sender.send(result);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use store_api::metadata::RegionMetadataRef;
    use store_api::storage::{FileId, RegionId};
    use tokio::sync::{Notify, mpsc, oneshot};
    use tokio::time::timeout;

    use super::*;
    use crate::compaction::CompactionOutput;
    use crate::compaction::compactor::{CompactionContext, MergeOutput, test_compaction_region_in};
    use crate::compaction::scheduler::state::{CompactingFiles, CompactionExecution};
    use crate::engine::region_hook::{RegionHook, RegionHookRef, SstFileInfo};
    use crate::error::Error;
    use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList};
    use crate::request::{
        BackgroundNotify, CompactionUnitNotification, WorkerRequest, WorkerRequestWithTime,
    };
    use crate::schedule::CancellableTaskState;
    use crate::schedule::remote_job_scheduler::{
        JobId, Notifier, RemoteJobScheduler, RemoteJobSchedulerError,
    };
    use crate::sst::file::{FileHandle, FileMeta, UncommittedSsts};
    use crate::test_util::new_noop_file_purger;
    use crate::test_util::scheduler_util::SchedulerEnv;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Fault {
        Panic,
        DropNotifier,
        RejectCreate,
    }

    /// Retains the region just like a late publisher, even if submission panics.
    struct FaultingScheduler(Fault, mpsc::UnboundedSender<CompactionRegion>);

    #[async_trait::async_trait]
    impl RemoteJobScheduler for FaultingScheduler {
        async fn schedule(
            &self,
            job: RemoteJob,
            _notifier: Box<dyn Notifier>,
        ) -> Result<JobId, RemoteJobSchedulerError> {
            let RemoteJob::CompactionJob(job) = job;
            assert!(self.1.send(job.compaction_region).is_ok());
            match self.0 {
                Fault::Panic => panic!("CreateJob panic fixture"),
                Fault::DropNotifier => {
                    Ok(JobId::parse_str("00000000-0000-0000-0000-000000000001").unwrap())
                }
                Fault::RejectCreate => Err(RemoteJobSchedulerError {
                    location: snafu::location!(),
                    reason: "rejected".into(),
                    waiters: job.waiters,
                }),
            }
        }
    }

    fn expiration_task(
        region: &CompactionRegion,
        file: FileHandle,
        request_sender: mpsc::Sender<WorkerRequestWithTime>,
    ) -> CompactionTask {
        let picked = PickerOutput {
            cache_window_start: None,
            expired_ssts: vec![file],
            time_window_size: 3600,
            ..Default::default()
        };
        CompactionTask {
            state: CancellableTaskState::new(),
            execution: CompactionExecution::new(1, CompactingFiles::try_new(&picked).unwrap()),
            compaction_context: CompactionContext::try_from(region).unwrap(),
            unit: CompactionUnit::from_picker(picked).unwrap().pop().unwrap(),
            request_sender,
            listener: Default::default(),
            memory_manager: Default::default(),
            memory_policy: Default::default(),
            estimated_memory_bytes: 0,
            uncommitted: UncommittedSsts::new(region.region_id, region.access_layer.clone(), None),
        }
    }

    #[rstest::rstest]
    #[case::panic(Fault::Panic)]
    #[case::dropped_notifier(Fault::DropNotifier)]
    #[case::closed_fallback(Fault::RejectCreate)]
    #[tokio::test]
    async fn test_failed_remote_exit_fences_publisher_and_releases(#[case] fault: Fault) {
        const TIMEOUT: Duration = Duration::from_secs(10);
        let env = SchedulerEnv::new().await;
        let region = test_compaction_region_in(&env).await;
        assert!(region.region_options.compaction.fallback_to_local());
        let meta = FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            ..Default::default()
        };
        // The proposed removal is otherwise valid: only revocation can reject it.
        region
            .manifest_ctx
            .update_manifest_for_compaction(RegionMetaActionList::with_action(
                RegionMetaAction::Edit(RegionEdit {
                    files_to_add: vec![meta.clone().into()],
                    ..Default::default()
                }),
            ))
            .await
            .unwrap();
        let file = FileHandle::new(meta.clone(), new_noop_file_purger());
        let (tx, mut worker) = mpsc::channel(1);
        let task = expiration_task(&region, file.clone(), tx);
        let (captured, mut late) = mpsc::unbounded_channel();
        let remote = Arc::new(RemoteUnitScheduler::new(
            region,
            Arc::new(FaultingScheduler(fault, captured)),
            Instant::now(),
            TimeToLive::default(),
            0,
        ));
        // A closed coordinator rejects the fallback and drops its task and exit signal.
        let (done, released) = oneshot::channel();
        let at_exit = file.clone();
        remote.submit(
            task,
            |_, _| crate::error::InvalidSchedulerStateSnafu.fail(),
            Box::pin(async move {
                done.send(at_exit.compacting()).unwrap();
            }),
        );
        let late = timeout(TIMEOUT, late.recv()).await.unwrap().unwrap();
        if fault != Fault::RejectCreate {
            let request = timeout(TIMEOUT, worker.recv()).await.unwrap().unwrap();
            let WorkerRequest::Background {
                notify:
                    BackgroundNotify::CompactionUnit(CompactionUnitNotification::Finished {
                        result,
                        applied,
                        ..
                    }),
                ..
            } = request.request
            else {
                panic!("expected Finished");
            };
            let err = result.unwrap_err();
            assert!(match fault {
                Fault::Panic =>
                    matches!(err.as_ref(), Error::Unexpected { reason, .. } if reason.contains("CreateJob panic fixture")),
                Fault::DropNotifier =>
                    matches!(err.as_ref(), Error::RemoteCompaction { reason, .. } if reason.contains("notifier dropped")),
                Fault::RejectCreate => unreachable!(),
            });
            assert!(file.compacting());
            applied.send(()).unwrap();
        }
        assert!(
            !timeout(TIMEOUT, released).await.unwrap().unwrap(),
            "Released preceded lease drop"
        );
        assert!(
            worker.try_recv().is_err(),
            "unexpected terminal notification"
        );
        assert!(
            !late.manifest_ctx.state_control.is_reload_pending(),
            "a submission without a claim must not fence"
        );
        let output = MergeOutput {
            files_to_remove: vec![meta],
            compaction_time_window: Some(3600),
            ..Default::default()
        };
        let err = late
            .remote_publication
            .as_ref()
            .unwrap()
            .publish(&late, output)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::StaleCompactionExecution { .. }));
    }

    #[derive(Debug, Default)]
    struct BlockingHook {
        entered: Notify,
        resume: Notify,
    }

    #[async_trait::async_trait]
    impl RegionHook for BlockingHook {
        async fn on_sst_files_written(
            &self,
            _: RegionId,
            _: &RegionMetadataRef,
            _: &[SstFileInfo<'_>],
        ) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
    }

    /// Captures the write authorization each submitted job carries.
    struct AuthorizationScheduler(mpsc::UnboundedSender<Option<i64>>);

    #[async_trait::async_trait]
    impl RemoteJobScheduler for AuthorizationScheduler {
        async fn schedule(
            &self,
            job: RemoteJob,
            _notifier: Box<dyn Notifier>,
        ) -> Result<JobId, RemoteJobSchedulerError> {
            let RemoteJob::CompactionJob(job) = job;
            self.0.send(job.cache_window_start).unwrap();
            Ok(JobId::parse_str("00000000-0000-0000-0000-0000000000a2").unwrap())
        }
    }

    struct HoldingScheduler(mpsc::UnboundedSender<(CompactionRegion, Box<dyn Notifier>)>);

    #[async_trait::async_trait]
    impl RemoteJobScheduler for HoldingScheduler {
        async fn schedule(
            &self,
            job: RemoteJob,
            notifier: Box<dyn Notifier>,
        ) -> Result<JobId, RemoteJobSchedulerError> {
            let RemoteJob::CompactionJob(job) = job;
            self.0.send((job.compaction_region, notifier)).unwrap();
            Ok(JobId::parse_str("00000000-0000-0000-0000-000000000010").unwrap())
        }
    }

    fn merge_task(
        region: &CompactionRegion,
        inputs: Vec<FileHandle>,
        request_sender: mpsc::Sender<WorkerRequestWithTime>,
    ) -> CompactionTask {
        let picked = PickerOutput {
            cache_window_start: None,
            outputs: vec![CompactionOutput {
                output_level: 1,
                inputs: inputs.clone(),
                filter_deleted: false,
                flushed_sequence: 0,
                output_time_range: None,
                unselected_ranges: None,
            }],
            time_window_size: 3600,
            ..Default::default()
        };
        CompactionTask {
            state: CancellableTaskState::new(),
            execution: CompactionExecution::new(1, CompactingFiles::try_new(&picked).unwrap()),
            compaction_context: CompactionContext::try_from(region).unwrap(),
            unit: CompactionUnit::from_picker(picked).unwrap().pop().unwrap(),
            request_sender,
            listener: Default::default(),
            memory_manager: Default::default(),
            memory_policy: Default::default(),
            estimated_memory_bytes: 0,
            uncommitted: UncommittedSsts::new(region.region_id, region.access_layer.clone(), None),
        }
    }

    #[rstest::rstest]
    #[case::blocked_in_hook(true)]
    #[case::after_commit(false)]
    #[tokio::test]
    async fn test_lost_callback_fences_a_claimed_publication(#[case] blocked: bool) {
        const TIMEOUT: Duration = Duration::from_secs(10);
        let env = SchedulerEnv::new().await;
        let region = test_compaction_region_in(&env).await;
        let a = FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            level: 0,
            ..Default::default()
        };
        let b = FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            level: 0,
            ..Default::default()
        };
        region
            .manifest_ctx
            .update_manifest_for_compaction(RegionMetaActionList::with_action(
                RegionMetaAction::Edit(RegionEdit {
                    files_to_add: vec![a.clone().into(), b.clone().into()],
                    ..Default::default()
                }),
            ))
            .await
            .unwrap();
        let hook = Arc::new(BlockingHook::default());
        if blocked {
            region.plugins.insert::<RegionHookRef>(hook.clone());
        }
        let inputs = vec![
            FileHandle::new(a.clone(), new_noop_file_purger()),
            FileHandle::new(b.clone(), new_noop_file_purger()),
        ];
        let (tx, mut worker) = mpsc::channel(2);
        let task = merge_task(&region, inputs, tx);
        let (captured, mut held) = mpsc::unbounded_channel();
        let remote = Arc::new(RemoteUnitScheduler::new(
            region.clone(),
            Arc::new(HoldingScheduler(captured)),
            Instant::now(),
            TimeToLive::default(),
            0,
        ));
        let (done, released) = oneshot::channel();
        remote.submit(
            task,
            |_, _| crate::error::InvalidSchedulerStateSnafu.fail(),
            Box::pin(async move {
                let _ = done.send(());
            }),
        );
        let (job_region, notifier) = timeout(TIMEOUT, held.recv()).await.unwrap().unwrap();
        let output_meta = FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            level: 1,
            ..Default::default()
        };
        let output = MergeOutput {
            files_to_add: vec![output_meta.clone()],
            files_to_remove: vec![a.clone(), b.clone()],
            compaction_time_window: Some(3600),
            ..Default::default()
        };
        let permit = job_region.remote_publication.as_ref().unwrap().clone();
        let publish_region = job_region.clone();
        let mut publish = Some(tokio::spawn(async move {
            permit.publish(&publish_region, output).await
        }));
        if blocked {
            timeout(TIMEOUT, hook.entered.notified()).await.unwrap();
            drop(notifier);
        } else {
            assert!(publish.take().unwrap().await.unwrap().is_ok());
            drop(notifier);
        }

        let request = timeout(TIMEOUT, worker.recv()).await.unwrap().unwrap();
        let WorkerRequest::Background {
            notify:
                BackgroundNotify::CompactionUnit(CompactionUnitNotification::Finished {
                    result,
                    applied,
                    ..
                }),
            ..
        } = request.request
        else {
            panic!("expected Finished");
        };
        let err = result.unwrap_err();
        assert!(
            matches!(err.as_ref(), Error::RemoteCompaction { reason, .. } if reason.contains("notifier dropped"))
        );
        assert!(region.manifest_ctx.state_control.is_reload_pending());

        if blocked {
            hook.resume.notify_one();
            assert!(publish.take().unwrap().await.unwrap().is_err());
        }
        let manifest = region.manifest_ctx.manifest().await;
        assert_eq!(
            blocked,
            manifest.files.keys().all(|id| *id != output_meta.file_id)
        );
        applied.send(()).unwrap();
        timeout(TIMEOUT, released).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_remote_job_carries_the_unit_write_authorization() {
        const TIMEOUT: Duration = Duration::from_secs(10);
        let env = SchedulerEnv::new().await;
        let region = test_compaction_region_in(&env).await;
        let file = FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            level: 0,
            ..Default::default()
        };
        let (tx, _worker) = mpsc::channel(2);
        let mut task = merge_task(
            &region,
            vec![FileHandle::new(file, new_noop_file_purger())],
            tx,
        );
        // The picker authorized the window the plan may write through.
        task.unit.cache_window_start = Some(3600);

        let (captured, mut jobs) = mpsc::unbounded_channel();
        let remote = Arc::new(RemoteUnitScheduler::new(
            region.clone(),
            Arc::new(AuthorizationScheduler(captured)),
            Instant::now(),
            TimeToLive::default(),
            0,
        ));
        let submit = tokio::spawn(async move {
            remote.submit(
                task,
                |_, _| crate::error::InvalidSchedulerStateSnafu.fail(),
                Box::pin(async {}),
            );
        });

        assert_eq!(
            Some(Some(3600)),
            timeout(TIMEOUT, jobs.recv()).await.unwrap()
        );
        submit.abort();
    }
}
