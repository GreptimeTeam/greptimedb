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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use common_telemetry::{error, info, warn};
use common_time::TimeToLive;
use futures::FutureExt;
use snafu::ensure;
use tokio::sync::oneshot;

use crate::compaction::compactor::{CompactionRegion, RemotePublication};
use crate::compaction::format_panic_reason;
use crate::compaction::picker::PickerOutput;
use crate::compaction::scheduler::local::InflightCompaction;
use crate::compaction::task::CompactionTask;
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
    plan_id: u64,
    total: usize,
    accepted: AtomicUsize,
}

impl Drop for RemoteUnitScheduler {
    fn drop(&mut self) {
        crate::metrics::REMOTE_COMPACTION_JOBS_PER_PLAN
            .observe(self.accepted.load(Ordering::Relaxed) as f64);
    }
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
        plan_id: u64,
        total: usize,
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
            plan_id,
            total,
            accepted: AtomicUsize::new(0),
        }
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
        task.complete(result, self.start_time, "remote").await;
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
            Ok(Ok(id)) => {
                self.accepted.fetch_add(1, Ordering::Relaxed);
                let input_bytes: u64 = task.unit.inputs.iter().map(|file| file.size()).sum();
                info!(%region_id, plan_id = self.plan_id, child_id = task.execution.plan_id(), job_id = %id,
                      total = self.total, input_count = task.unit.inputs.len(), input_bytes, "Scheduled remote compaction unit");
                Some(id)
            }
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
        let result = receiver.await.map_err(|_| {
            RemoteCompactionSnafu {
                region_id,
                job_id,
                reason: "Remote notifier dropped without a result",
            }
            .build()
        })?;
        ensure!(
            result.region_id == region_id && job_id.is_none_or(|id| result.job_id == id),
            RemoteCompactionSnafu {
                region_id,
                job_id,
                reason: format!(
                    "Unexpected callback for job {} in region {}",
                    result.job_id, result.region_id
                ),
            }
        );
        let edit = result.region_edit?;
        // A guarded publisher has already crossed this boundary. Notifiers reporting
        // an already-published edit must pass the same worker apply fence.
        ensure!(task.state.mark_commit_started(), CompactionCancelledSnafu);
        Ok(Some(edit))
    }

    fn build_job(&self, unit: &CompactionUnit, permit: RemotePublication) -> RemoteJob {
        debug_assert!(unit.outputs.len() <= 1);
        RemoteJob::CompactionJob(CompactionJob {
            compaction_region: CompactionRegion {
                remote_publication: Some(permit),
                ..self.region.clone()
            },
            picker_output: PickerOutput {
                outputs: unit.outputs.clone(),
                expired_ssts: if unit.outputs.is_empty() {
                    unit.inputs.clone()
                } else {
                    Vec::new()
                },
                time_window_size: unit.time_window_size,
                max_file_size: unit.max_file_size,
            },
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
    use std::time::Duration;

    use store_api::storage::FileId;
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use super::*;
    use crate::compaction::compactor::{CompactionContext, MergeOutput, test_compaction_region_in};
    use crate::compaction::scheduler::state::{CompactingFiles, CompactionExecution};
    use crate::error::Error;
    use crate::manifest::action::{RegionMetaAction, RegionMetaActionList};
    use crate::request::{
        BackgroundNotify, CompactionUnitNotification, WorkerRequest, WorkerRequestWithTime,
    };
    use crate::schedule::CancellableTaskState;
    use crate::schedule::remote_job_scheduler::{
        JobId, RemoteJobScheduler, RemoteJobSchedulerError,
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
                    files_to_add: vec![meta.clone()],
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
            1,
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
}
