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

use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use common_memory_manager::OnExhaustedPolicy;
use common_telemetry::error;
use futures::FutureExt;
use snafu::ResultExt;
use tokio::sync::{mpsc, oneshot};

use crate::compaction::compactor::{CompactionContext, DefaultCompactor, MergeOutput};
use crate::compaction::memory_manager::CompactionMemoryManager;
use crate::compaction::unit::CompactionUnit;
use crate::compaction::{CompactionExecution, format_panic_reason};
use crate::error::{self, CompactionCancelledSnafu, CompactionMemoryExhaustedSnafu, Result};
use crate::manifest::action::RegionEdit;
use crate::metrics::{
    COMPACTION_FAILURE_COUNT, COMPACTION_INPUT_BYTES, COMPACTION_OUTPUT_BYTES,
    COMPACTION_STAGE_ELAPSED,
};
use crate::request::{
    BackgroundNotify, CompactionUnitNotification, WorkerRequest, WorkerRequestWithTime,
};
use crate::schedule::CancellableTaskState;
use crate::sst::file::UncommittedSsts;
use crate::worker::WorkerListener;

/// Where the compaction unit executed, including local fallback after a rejected remote job.
#[derive(Clone, Copy, PartialEq, Eq, strum::AsRefStr)]
#[strum(serialize_all = "kebab-case")]
pub(crate) enum CompactionLocation {
    Local,
    Remote,
    RemoteFallback,
}

/// One atomic compaction unit. The region scheduler owns request waiters and sibling units.
pub(crate) struct CompactionTask {
    pub(crate) state: CancellableTaskState,
    pub(crate) execution: CompactionExecution,
    pub(crate) compaction_context: CompactionContext,
    pub(crate) request_sender: mpsc::Sender<WorkerRequestWithTime>,
    pub(crate) listener: WorkerListener,
    pub(crate) unit: CompactionUnit,
    pub(crate) memory_manager: Arc<CompactionMemoryManager>,
    pub(crate) memory_policy: OnExhaustedPolicy,
    /// Estimated memory bytes needed for this compaction.
    pub(crate) estimated_memory_bytes: u64,
    /// Finalized output SSTs not committed to the manifest yet.
    pub(crate) uncommitted: UncommittedSsts,
}

impl Debug for CompactionTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactionTask")
            .field("region_id", &self.compaction_context.region_id)
            .field("unit", &self.unit)
            .field(
                "append_mode",
                &self.compaction_context.region_options.append_mode,
            )
            .finish()
    }
}

impl CompactionTask {
    /// Executes one unit and retains its resources until worker apply or failure acknowledgement.
    pub(crate) async fn run(&mut self) {
        self.state.mark_started();
        let start = std::time::Instant::now();
        let result = std::panic::AssertUnwindSafe(self.run_once())
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| Err(self.panic_to_error(payload.as_ref())));
        self.complete(result, start, CompactionLocation::Local)
            .await;
    }

    /// Acquires the unit's memory budget and merges on the compaction runtime.
    async fn merge(&self) -> Result<MergeOutput> {
        let region_id = self.compaction_context.region_id;
        self.listener
            .on_compaction_unit_merge_begin(region_id, self.execution.plan_id())
            .await;
        let bytes = self.estimated_memory_bytes;
        let _memory_guard = if bytes == 0 {
            None
        } else {
            let _wait_timer = crate::metrics::COMPACTION_MEMORY_WAIT.start_timer();
            let cancellation = self.state.cancel_token();
            Some(
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return CompactionCancelledSnafu.fail(),
                    memory = self.memory_manager.acquire_with_policy(bytes, self.memory_policy) => memory,
                }
                    .context(CompactionMemoryExhaustedSnafu {
                        region_id,
                        policy: format!("{:?}", self.memory_policy),
                    })?,
            )
        };
        let _timer = COMPACTION_STAGE_ELAPSED
            .with_label_values(&["merge"])
            .start_timer();
        let compactor = DefaultCompactor::with_cancel_token(
            self.state.cancel_token(),
            self.uncommitted.clone(),
        );
        let context = self.compaction_context.clone();
        let unit = self.unit.clone();
        let output =
            common_runtime::spawn_compact(
                async move { compactor.merge_unit(&context, &unit).await },
            )
            .await
            .context(error::JoinSnafu)??;
        COMPACTION_INPUT_BYTES.inc_by(output.input_file_size() as f64);
        COMPACTION_OUTPUT_BYTES.inc_by(output.output_file_size() as f64);
        self.listener.on_merge_ssts_finished(region_id).await;
        Ok(output)
    }

    /// Commits this unit through the existing manifest path, independently of sibling applies.
    async fn publish(&self, output: MergeOutput) -> Result<RegionEdit> {
        if !self.state.mark_commit_started() {
            return CompactionCancelledSnafu.fail();
        }
        // Report this unit's SSTs before its manifest update; sibling units may progress independently.
        self.compaction_context.invoke_sst_hook(&output).await;
        self.listener
            .on_compaction_commit_begin(self.compaction_context.region_id)
            .await;
        let _timer = COMPACTION_STAGE_ELAPSED
            .with_label_values(&["write_manifest"])
            .start_timer();
        let (edit, _manifest_version) = self.compaction_context.update_manifest(output).await?;
        self.uncommitted.disarm_cleanup();
        self.listener
            .on_compaction_unit_committed(
                self.compaction_context.region_id,
                self.execution.plan_id(),
            )
            .await;
        Ok(edit)
    }

    /// Converts a caught panic into the unit's terminal error.
    fn panic_to_error(&self, payload: &(dyn std::any::Any + Send + 'static)) -> error::Error {
        let region_id = self.compaction_context.region_id;
        let plan_id = self.execution.plan_id();
        error::UnexpectedSnafu {
            reason: format!(
                "Compaction unit panicked for region {region_id}, plan_id {plan_id}: {}",
                format_panic_reason(payload)
            ),
        }
        .build()
    }

    /// Runs merge and publication.
    async fn run_once(&mut self) -> Result<RegionEdit> {
        let output = self.merge().await?;
        self.publish(output).await
    }

    /// Cleans up and reports a terminal result before task exit.
    pub(crate) async fn complete(
        &self,
        result: Result<RegionEdit>,
        start: std::time::Instant,
        location: CompactionLocation,
    ) {
        if let Err(err) = &result {
            if !matches!(err, error::Error::CompactionCancelled { .. }) {
                COMPACTION_FAILURE_COUNT.inc();
                error!(err; "Compaction unit failed, region: {}, plan_id: {}",
                    self.compaction_context.region_id, self.execution.plan_id());
            }
            if self.state.commit_started() && err.may_have_persisted_manifest_update() {
                self.uncommitted.disarm_cleanup();
            } else {
                self.uncommitted.cleanup().await;
            }
        }
        let succeeded = result.is_ok();
        let (applied, receiver) = oneshot::channel();
        let notify = CompactionUnitNotification::Finished {
            plan_id: self.execution.plan_id(),
            remote: location == CompactionLocation::Remote,
            result: result.map_err(Arc::new),
            applied,
        };
        if let Err(err) = self.notify_result(notify).await {
            error!(err; "Failed to notify compaction unit completion, region: {}", self.compaction_context.region_id);
            return;
        }
        // This keeps the execution slot and inputs alive through worker apply.
        if receiver.await.is_ok() && succeeded {
            crate::metrics::COMPACTION_ELAPSED_TOTAL
                .with_label_values(&[location.as_ref()])
                .observe(start.elapsed().as_secs_f64());
        }
    }

    /// Sends a unit lifecycle event to the owning region worker.
    async fn notify_result(&self, notify: CompactionUnitNotification) -> Result<()> {
        self.request_sender
            .send(WorkerRequestWithTime::new(WorkerRequest::Background {
                region_id: self.compaction_context.region_id,
                notify: BackgroundNotify::CompactionUnit(notify),
            }))
            .await
            .map_err(|_| error::InvalidSenderSnafu.build())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use store_api::storage::RegionId;

    use super::*;
    use crate::compaction::compactor::new_test_compaction_region;
    use crate::compaction::memory_manager::new_compaction_memory_manager;
    use crate::engine::listener::EventListener;
    use crate::error::Error;

    struct PanicOnUnitMergeBegin;

    #[async_trait::async_trait]
    impl EventListener for PanicOnUnitMergeBegin {
        async fn on_compaction_unit_merge_begin(&self, _region_id: RegionId, _plan_id: u64) {
            panic!("unit merge listener boom");
        }
    }

    #[tokio::test]
    async fn test_compaction_unit_panic_reports_terminal_error() {
        let region = new_test_compaction_region().await;
        let (request_sender, mut requests) = mpsc::channel(1);
        let mut task = CompactionTask {
            state: CancellableTaskState::new(),
            execution: CompactionExecution::for_test(7),
            compaction_context: CompactionContext::try_from(&region).unwrap(),
            request_sender,
            listener: WorkerListener::new(Some(Arc::new(PanicOnUnitMergeBegin))),
            unit: CompactionUnit {
                cache_window_start: None,
                inputs: Vec::new(),
                outputs: Vec::new(),
                time_window_size: 0,
                max_file_size: None,
            },
            memory_manager: Arc::new(new_compaction_memory_manager(0)),
            memory_policy: OnExhaustedPolicy::default(),
            estimated_memory_bytes: 0,
            uncommitted: UncommittedSsts::new(region.region_id, region.access_layer.clone(), None),
        };
        let task_handle = tokio::spawn(async move { task.run().await });

        let request = tokio::time::timeout(Duration::from_secs(5), requests.recv())
            .await
            .unwrap()
            .unwrap();
        let WorkerRequest::Background {
            notify:
                BackgroundNotify::CompactionUnit(CompactionUnitNotification::Finished {
                    plan_id,
                    result,
                    applied,
                    ..
                }),
            ..
        } = request.request
        else {
            panic!("expected unit terminal notification");
        };
        assert_eq!(7, plan_id);
        let err = result.unwrap_err();
        assert!(matches!(err.as_ref(), Error::Unexpected { .. }));
        assert!(err.to_string().contains("unit merge listener boom"));
        applied.send(()).unwrap();
        task_handle.await.unwrap();
    }
}
