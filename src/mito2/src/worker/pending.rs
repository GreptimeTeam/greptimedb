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

//! Pending DDLs and edits for the region worker.
//!
//! The worker decides when a region can run. These queues choose the next admitted
//! request. Stalled writes have their own retry triggers and memory accounting.

use std::collections::{HashMap, HashSet, VecDeque};

use common_telemetry::debug;
use store_api::logstore::LogStore;
use store_api::storage::RegionId;
use tokio::sync::oneshot;

use crate::error::{RegionBusySnafu, RegionNotFoundSnafu};
use crate::manifest::action::WalRecoveryEdit;
use crate::metrics::EDIT_STAGE_ELAPSED;
use crate::region::{MitoRegionRef, RegionOperation};
use crate::request::{
    DdlRequest, DdlWaiter, OptionOutputTx, RegionEditKind, RegionEditRequest, SenderDdlRequest,
};
use crate::sst::file;
use crate::worker::handle_manifest::RegionEditDispatch;
use crate::worker::{RegionWorkerLoop, handle_close};

/// Maximum number of pending DDL requests per region.
pub(crate) const MAX_PENDING_DDLS_PER_REGION: usize = 128;

const MAX_PENDING_EDITS_PER_REGION: usize = 128;

/// Requests waiting on a region worker, in dispatch order within each region.
#[derive(Default)]
pub(crate) struct RegionRequestQueue {
    regions: HashMap<RegionId, VecDeque<PendingRequest>>,
    applying_staging: HashSet<RegionId>,
}

/// One admitted DDL or a batch of adjacent compatible edits.
#[derive(Debug)]
pub(crate) enum PendingRequest {
    Ddl(SenderDdlRequest),
    Edit(RegionEditRequest),
    Waiting(DdlRequest, oneshot::Receiver<OptionOutputTx>),
}

impl PendingRequest {
    fn is_drop(&self) -> bool {
        matches!(self, Self::Ddl(ddl) if matches!(ddl.request, DdlRequest::Drop(_)))
    }

    fn reject(self, region_id: RegionId) {
        match self {
            Self::Waiting(_, mut ready) => {
                if let Ok(sender) = ready.try_recv() {
                    sender.send(RegionNotFoundSnafu { region_id }.fail());
                }
            }
            // Meta treats NotFound as a successful drop. Losing the instance before
            // writing its marker must instead prompt a retry.
            Self::Ddl(ddl) if matches!(ddl.request, DdlRequest::Drop(_)) => {
                ddl.sender.send(RegionBusySnafu { region_id }.fail())
            }
            Self::Ddl(ddl) => ddl.sender.send(RegionNotFoundSnafu { region_id }.fail()),
            Self::Edit(edit) => edit
                .waiters
                .reply_with(|| RegionNotFoundSnafu { region_id }.fail()),
        }
    }
}

impl RegionRequestQueue {
    /// Keeps the parent request ahead of other DDLs while it loads the staging manifest.
    pub(crate) fn begin_applying_staging(&mut self, region_id: RegionId) {
        let inserted = self.applying_staging.insert(region_id);
        debug_assert!(inserted);
    }

    /// Releases the parent request after its last staging step.
    pub(crate) fn finish_applying_staging(&mut self, region_id: RegionId) {
        self.applying_staging.remove(&region_id);
    }

    /// Keep the original operation ahead of later arrivals while its task runs.
    pub(crate) fn wait_for_task(&mut self, ddl: SenderDdlRequest) -> DdlWaiter {
        let queue = self.regions.entry(ddl.region_id).or_default();
        let (waiter, request, ready) = DdlWaiter::split(ddl);
        queue.push_front(PendingRequest::Waiting(request, ready));
        waiter
    }

    fn waiting_for_task(&self, region_id: RegionId) -> bool {
        matches!(
            self.regions.get(&region_id).and_then(|q| q.front()),
            Some(PendingRequest::Waiting(..))
        )
    }

    /// The first drop has a reserved slot even when the ordinary queue is full.
    fn enqueue_ddl(&mut self, ddl: SenderDdlRequest) -> Result<(), SenderDdlRequest> {
        let queue = self.regions.entry(ddl.region_id).or_default();
        if matches!(ddl.request, DdlRequest::Drop(_)) {
            if queue.front().is_some_and(PendingRequest::is_drop) {
                return Err(ddl);
            }
            queue.push_front(PendingRequest::Ddl(ddl));
            return Ok(());
        }
        if Self::ddl_limit_reached(queue) {
            return Err(ddl);
        }

        // ALTER precedes the edit backlog without crossing an earlier DDL or task wait.
        if matches!(ddl.request, DdlRequest::Alter(_)) {
            let pos = queue
                .iter()
                .rposition(|r| !matches!(r, PendingRequest::Edit(_)))
                .map_or(0, |i| i + 1);
            queue.insert(pos, PendingRequest::Ddl(ddl));
        } else {
            queue.push_back(PendingRequest::Ddl(ddl));
        }
        Ok(())
    }

    fn ddl_limit_reached(queue: &VecDeque<PendingRequest>) -> bool {
        queue
            .iter()
            .filter(|r| !matches!(r, PendingRequest::Edit(_)) && !r.is_drop())
            .count()
            >= MAX_PENDING_DDLS_PER_REGION
    }

    /// Queues an edit against its own per-region limit before batching.
    pub(crate) fn enqueue_edit(
        &mut self,
        edit: RegionEditRequest,
    ) -> Result<(), RegionEditRequest> {
        let queue = self.regions.entry(edit.region_id).or_default();
        if queue
            .iter()
            .filter(|r| matches!(r, PendingRequest::Edit(_)))
            .count()
            >= MAX_PENDING_EDITS_PER_REGION
        {
            return Err(edit);
        }
        queue.push_back(PendingRequest::Edit(edit));
        Ok(())
    }

    pub(crate) fn has_queued_requests(&self) -> bool {
        !self.regions.is_empty()
    }

    pub(crate) fn has_pending(&self, region_id: RegionId) -> bool {
        self.applying_staging.contains(&region_id) || self.regions.contains_key(&region_id)
    }

    pub(crate) fn has_drop(&self, region_id: RegionId) -> bool {
        self.regions
            .get(&region_id)
            .and_then(|q| q.front())
            .is_some_and(PendingRequest::is_drop)
    }

    fn has_ddl(&self, region_id: RegionId, matches: impl Fn(&DdlRequest) -> bool) -> bool {
        self.regions.get(&region_id).is_some_and(|queue| {
            queue.iter().any(|r| match r {
                PendingRequest::Ddl(ddl) => matches(&ddl.request),
                PendingRequest::Waiting(req, _) => matches(req),
                PendingRequest::Edit(_) => false,
            })
        })
    }

    pub(crate) fn has_close(&self, region_id: RegionId) -> bool {
        self.has_ddl(region_id, |r| matches!(r, DdlRequest::Close(_)))
    }

    pub(crate) fn has_enter_staging(&self, region_id: RegionId) -> bool {
        self.has_ddl(region_id, |r| matches!(r, DdlRequest::EnterStaging(_)))
    }

    pub(crate) fn pop_next(&mut self, region_id: RegionId) -> Option<PendingRequest> {
        self.take_from_region(region_id, |queue| {
            loop {
                if let Some(PendingRequest::Waiting(_, ready)) = queue.front_mut() {
                    match ready.try_recv() {
                        Ok(sender) => {
                            let Some(PendingRequest::Waiting(request, _)) = queue.pop_front()
                            else {
                                unreachable!()
                            };
                            return Some(PendingRequest::Ddl(SenderDdlRequest {
                                region_id,
                                request,
                                sender,
                            }));
                        }
                        Err(oneshot::error::TryRecvError::Empty) => return None,
                        // The dependency failed and already replied to the caller.
                        Err(oneshot::error::TryRecvError::Closed) => {
                            queue.pop_front();
                            continue;
                        }
                    }
                }
                return match queue.pop_front()? {
                    PendingRequest::Edit(edit) => {
                        Some(PendingRequest::Edit(Self::merge_edits(edit, queue)))
                    }
                    ddl => Some(ddl),
                };
            }
        })
    }

    /// A close can satisfy other closes only after their flush requirements are checked.
    pub(crate) fn take_closes(&mut self, region_id: RegionId) -> Vec<SenderDdlRequest> {
        self.take_from_region(region_id, |queue| {
            let mut closes = Vec::new();
            let mut remaining = VecDeque::new();
            for item in queue.drain(..) {
                match item {
                    PendingRequest::Ddl(ddl) if matches!(ddl.request, DdlRequest::Close(_)) => {
                        closes.push(ddl)
                    }
                    // A close waiting on an ordinary flush may have become ready
                    // just as Drop took the next turn.
                    PendingRequest::Waiting(request @ DdlRequest::Close(_), mut ready) => {
                        match ready.try_recv() {
                            Ok(sender) => closes.push(SenderDdlRequest {
                                region_id,
                                request,
                                sender,
                            }),
                            Err(oneshot::error::TryRecvError::Empty) => {
                                remaining.push_back(PendingRequest::Waiting(request, ready));
                            }
                            Err(oneshot::error::TryRecvError::Closed) => {}
                        }
                    }
                    other => remaining.push_back(other),
                }
            }
            *queue = remaining;
            closes
        })
    }

    pub(crate) fn reject_edits_as_not_found(&mut self, region_id: RegionId) {
        self.take_from_region(region_id, |queue| {
            let mut remaining = VecDeque::new();
            for item in queue.drain(..) {
                match item {
                    PendingRequest::Edit(_) => item.reject(region_id),
                    ddl => remaining.push_back(ddl),
                }
            }
            *queue = remaining;
        });
    }

    pub(crate) fn retire_region(&mut self, region_id: RegionId) {
        self.finish_applying_staging(region_id);
        if let Some(queue) = self.regions.remove(&region_id) {
            for request in queue {
                request.reject(region_id);
            }
        }
    }

    fn take_from_region<T: Default>(
        &mut self,
        region_id: RegionId,
        take: impl FnOnce(&mut VecDeque<PendingRequest>) -> T,
    ) -> T {
        let Some(queue) = self.regions.get_mut(&region_id) else {
            return T::default();
        };
        let result = take(queue);
        if queue.is_empty() {
            self.regions.remove(&region_id);
        }
        result
    }

    /// Batches consecutive compatible edits, keeping each Narthex sample with its index.
    fn merge_edits(
        mut merged: RegionEditRequest,
        queue: &mut VecDeque<PendingRequest>,
    ) -> RegionEditRequest {
        // Generic raw additions share a sequence. Paired Narthex ingests
        // preserve one sequence per original request, even in a single edit.
        fn merge_key(request: &RegionEditRequest) -> Option<(RegionEditKind, bool)> {
            let edit = &request.edit;
            let paired = !edit.series_indexes_to_add.is_empty();
            if paired {
                let ([sample], [index]) = (
                    edit.files_to_add.as_slice(),
                    edit.series_indexes_to_add.as_slice(),
                ) else {
                    return None;
                };
                if !matches!(request.kind, RegionEditKind::Ingest { .. })
                    || !matches!(sample.format, file::FileFormat::NarthexSamples(_))
                    || !matches!(index.format, file::FileFormat::NarthexSeriesIndex(_))
                    || !file::is_supported_level(sample.level)
                    || !sample.valid_inventory()
                    || !index.valid_inventory()
                {
                    return None;
                }
            }
            (edit.files_to_add.iter().all(|f| f.sequence.is_none())
                && edit.files_to_remove.is_empty()
                && edit.series_indexes_to_remove.is_empty()
                && edit.timestamp_ms.is_none()
                && edit.compaction_time_window.is_none()
                && edit.flushed_entry_id.is_none()
                && edit.flushed_sequence.is_none()
                && edit.committed_sequence.is_none()
                && edit.owner.is_none()
                && edit.wal_recovery == WalRecoveryEdit::default())
            .then_some((request.kind, paired))
        }

        let queue_time = EDIT_STAGE_ELAPSED.with_label_values(&["region_queue"]);
        queue_time.observe(merged.stage_started.elapsed().as_secs_f64());
        let Some(key) = merge_key(&merged) else {
            return merged;
        };

        while let Some(PendingRequest::Edit(request)) = queue.pop_front_if(|next| {
            let PendingRequest::Edit(request) = next else {
                return false;
            };
            merge_key(request) == Some(key)
                && request.staging_partition_expr == merged.staging_partition_expr
                && request.preload_sst_cache == merged.preload_sst_cache
        }) {
            queue_time.observe(request.stage_started.elapsed().as_secs_f64());
            merged.edit.files_to_add.extend(request.edit.files_to_add);
            merged
                .edit
                .series_indexes_to_add
                .extend(request.edit.series_indexes_to_add);
            merged.waiters.merge(request.waiters);
        }
        debug!(
            "the files to add: [{}] are merged in one edit",
            merged
                .edit
                .files_to_add
                .iter()
                .map(|x| x.file_id.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        );
        merged
    }
}

impl<S: LogStore> RegionWorkerLoop<S> {
    /// Independent flushes and compactions can overlap an edit. A task that
    /// holds a DDL reply keeps its turn through the final execution step.
    fn has_task_waiters(&self, region_id: RegionId) -> bool {
        self.flush_scheduler.has_ddl_waiters(region_id)
            || self.compaction_scheduler.has_ddl_fence(region_id)
    }

    fn has_pending_work(&self, region_id: RegionId) -> bool {
        self.request_queue.has_pending(region_id) || self.has_task_waiters(region_id)
    }

    pub(crate) fn wait_for_flush(&mut self, ddl: SenderDdlRequest) {
        self.flush_scheduler
            .add_ddl_waiter(self.request_queue.wait_for_task(ddl));
    }

    /// A truncate may need both cancellations. Keep its original turn while
    /// compaction releases its resources and only then cancel a running flush.
    pub(crate) fn wait_for_compaction(&mut self, ddl: SenderDdlRequest) {
        let id = ddl.region_id;
        self.compaction_scheduler
            .cancel_for_ddl(self.request_queue.wait_for_task(ddl));
        self.listener.on_compaction_cancel_requested(id);
    }

    pub(crate) fn admit_edit(&mut self, mut request: RegionEditRequest) {
        EDIT_STAGE_ELAPSED
            .with_label_values(&["worker_queue"])
            .observe(request.stage_started.elapsed().as_secs_f64());
        request.stage_started = std::time::Instant::now();
        let id = request.region_id;
        if self.request_queue.has_drop(id)
            || (request.staging_partition_expr.is_none()
                && self.request_queue.has_enter_staging(id))
        {
            request
                .waiters
                .reply_with(|| RegionBusySnafu { region_id: id }.fail());
            return;
        }
        self.handle_region_edit(request, false);
    }

    /// Only an incoming edit may join the queue. A staged child already owns
    /// its parent's turn. A resumed edit must never go back to the tail.
    pub(crate) fn should_queue_edit(&self, region: &MitoRegionRef) -> bool {
        matches!(
            region.state().operation(),
            Some(RegionOperation::Edit | RegionOperation::Alter)
        ) || (region.is_writable() && self.has_pending_work(region.region_id))
    }

    /// Resume only through the same dispatch loop as newly admitted requests.
    pub(crate) async fn resume_ddls(&mut self, region_id: RegionId, waiters: Vec<DdlWaiter>) {
        for waiter in waiters {
            waiter.resume();
        }
        self.dispatch_pending_region_requests(region_id).await;
    }

    /// Only a newly received request checks queue capacity. A resumed operation
    /// keeps its place while waiting for a prerequisite.
    pub(crate) async fn admit_ddl(&mut self, ddl: SenderDdlRequest) {
        let region_id = ddl.region_id;
        let dropping = matches!(ddl.request, DdlRequest::Drop(_));
        let drop_pending = self.request_queue.has_drop(region_id);
        if (dropping && self.flush_scheduler.has_close_time_flush(region_id))
            || (drop_pending && !matches!(ddl.request, DdlRequest::Close(_)))
        {
            ddl.sender.send(RegionBusySnafu { region_id }.fail());
            return;
        }
        let defer = drop_pending
            || self.regions.get_region(region_id).is_some_and(|region| {
                self.can_defer_ddl_request(&ddl, &region)
                    && (dropping || self.has_pending_work(region_id) || region.state().blocks_ddl())
            });
        if defer {
            if let Err(ddl) = self.request_queue.enqueue_ddl(ddl) {
                ddl.sender.send(RegionBusySnafu { region_id }.fail());
                return;
            }
        } else {
            self.execute_ddl_request(ddl).await;
        }
        self.dispatch_pending_region_requests(region_id).await;
    }

    /// Whether this request may wait for ongoing work in the current region state.
    /// Ineligible requests go directly to their handlers for normal validation.
    fn can_defer_ddl_request(&self, ddl: &SenderDdlRequest, region: &MitoRegionRef) -> bool {
        let state = region.state();
        // A migration flush must report a retry while staging ends. Only a
        // drop can wait for StagingEnded regardless of the staging result.
        if state.operation() == Some(RegionOperation::EndStaging) {
            return matches!(ddl.request, DdlRequest::Drop(_));
        }
        if !state.is_writable() && !state.blocks_ddl() {
            return false;
        }
        let version = region.version();
        match &ddl.request {
            DdlRequest::Drop(_)
            | DdlRequest::Compact(_)
            | DdlRequest::BuildIndex(_)
            | DdlRequest::Truncate(_)
            | DdlRequest::Alter(_)
            | DdlRequest::Flush(_)
            | DdlRequest::ApplyStagingManifest(_) => true,
            DdlRequest::EnterStaging(request) => {
                if version.has_pending_tails() {
                    return false;
                }
                // A different directive is not temporary contention with the active staging.
                if let Some(info) = region.manifest_ctx.staging_partition_info()
                    && info.partition_directive != request.partition_directive
                {
                    return false;
                }
                true
            }
            DdlRequest::Close(request) if !region.in_staging_session() => {
                // Another Close can take queued closes and reply without executing their
                // handlers, so reject invalid flush-on-close requests before that handoff.
                !self.flush_scheduler.has_close_time_flush(ddl.region_id)
                    && !(request.flush_on_close && version.has_pending_tails())
                    // A later close cannot bypass an earlier close's flush requirement.
                    && (handle_close::close_needs_flush(region, request)
                        || self.request_queue.has_close(ddl.region_id))
            }
            DdlRequest::Close(_)
            | DdlRequest::Catchup(_)
            | DdlRequest::Create(_)
            | DdlRequest::Open(_)
            | DdlRequest::OfflineCleanup(_) => false,
        }
    }

    /// Resumes admitted requests while the region and its schedulers allow progress.
    pub(crate) async fn dispatch_pending_region_requests(&mut self, region_id: RegionId) {
        while self.request_queue.has_pending(region_id) {
            let dropping = self.request_queue.has_drop(region_id);
            if self.regions.get_region(region_id).is_some_and(|region| {
                region.manifest_ctx.is_reload_pending() || region.state().blocks_ddl()
            }) {
                return;
            }
            if !dropping && self.request_queue.applying_staging.contains(&region_id) {
                return;
            }
            if dropping
                && self
                    .regions
                    .get_region(region_id)
                    .is_some_and(|region| region.is_writable())
            {
                if self.flush_scheduler.cancel_for_drop(region_id) {
                    self.listener.on_flush_cancel_requested(region_id);
                }
                if self.flush_scheduler.is_flush_requested(region_id) {
                    return;
                }
            } else if !dropping
                && !self.request_queue.waiting_for_task(region_id)
                && self.has_task_waiters(region_id)
            {
                return;
            }
            match self.request_queue.pop_next(region_id) {
                Some(PendingRequest::Ddl(ddl)) => {
                    self.execute_ddl_request(ddl).await;
                    if dropping && self.regions.is_region_exists(region_id) {
                        self.handle_region_stalled_requests(&region_id, false).await;
                    }
                }
                Some(PendingRequest::Edit(request)) => {
                    // Synchronous completions and rejections have no notification to resume the queue.
                    match self.handle_region_edit(request, true) {
                        RegionEditDispatch::Started | RegionEditDispatch::Queued => return,
                        RegionEditDispatch::Completed | RegionEditDispatch::Rejected => continue,
                    }
                }
                Some(PendingRequest::Waiting(..)) => unreachable!(),
                None => return,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use store_api::region_request::{EnterStagingRequest, RegionCloseRequest, RegionFlushRequest};
    use tokio::sync::oneshot;

    use super::*;
    use crate::error::{Error, Result};
    use crate::manifest::action::RegionEdit;
    use crate::test_util::owner_edit;

    fn ddl(region_id: RegionId, request: DdlRequest) -> SenderDdlRequest {
        SenderDdlRequest {
            region_id,
            request,
            sender: OptionOutputTx::none(),
        }
    }

    fn edit(region_id: RegionId) -> (RegionEditRequest, oneshot::Receiver<Result<()>>) {
        let (sender, receiver) = oneshot::channel();
        (
            RegionEditRequest::new(region_id, RegionEdit::default(), false, sender),
            receiver,
        )
    }

    fn pop_ddl(pending: &mut RegionRequestQueue, region_id: RegionId) -> DdlRequest {
        match pending.pop_next(region_id) {
            Some(PendingRequest::Ddl(ddl)) => ddl.request,
            other => panic!("expected a DDL, got {other:?}"),
        }
    }

    fn pop_edit(pending: &mut RegionRequestQueue, region_id: RegionId) -> RegionEditRequest {
        match pending.pop_next(region_id) {
            Some(PendingRequest::Edit(edit)) => edit,
            other => panic!("expected an edit, got {other:?}"),
        }
    }

    #[test]
    fn test_ddls_and_edits_follow_arrival_order() {
        let region_id = RegionId::new(1, 1);
        let mut pending = RegionRequestQueue::default();
        let flush = || ddl(region_id, DdlRequest::Flush(RegionFlushRequest::default()));
        let staging = ddl(
            region_id,
            DdlRequest::EnterStaging(EnterStagingRequest::with_partition_expr(
                "a > 1".to_string(),
            )),
        );

        pending.enqueue_edit(edit(region_id).0).unwrap();
        assert!(pending.has_pending(region_id));
        pending.enqueue_ddl(flush()).unwrap();
        pending.enqueue_ddl(staging).unwrap();
        pending.enqueue_ddl(flush()).unwrap();

        pop_edit(&mut pending, region_id);
        // Staging already blocks new imports, but the earlier flush retains its turn.
        assert!(pending.has_enter_staging(region_id));
        assert!(matches!(
            pop_ddl(&mut pending, region_id),
            DdlRequest::Flush(_)
        ));
        assert!(matches!(
            pop_ddl(&mut pending, region_id),
            DdlRequest::EnterStaging(_)
        ));
        assert!(!pending.has_enter_staging(region_id));
        assert!(pending.has_pending(region_id));
        assert!(matches!(
            pop_ddl(&mut pending, region_id),
            DdlRequest::Flush(_)
        ));
        assert!(pending.regions.is_empty());
    }

    #[test]
    fn test_alter_only_precedes_trailing_edits() {
        use store_api::region_request::{AlterKind, RegionAlterRequest};

        let id = RegionId::new(1, 1);
        let mut queue = RegionRequestQueue::default();
        queue.enqueue_edit(edit(id).0).unwrap();
        queue
            .enqueue_ddl(ddl(id, DdlRequest::Flush(RegionFlushRequest::default())))
            .unwrap();
        queue.enqueue_edit(edit(id).0).unwrap();
        queue
            .enqueue_ddl(ddl(
                id,
                DdlRequest::Alter(RegionAlterRequest {
                    kind: AlterKind::SetRegionOptions { options: vec![] },
                }),
            ))
            .unwrap();

        pop_edit(&mut queue, id);
        assert!(matches!(pop_ddl(&mut queue, id), DdlRequest::Flush(_)));
        assert!(matches!(pop_ddl(&mut queue, id), DdlRequest::Alter(_)));
        pop_edit(&mut queue, id);
    }

    #[test]
    fn test_taking_closes_and_rejecting_edits_preserve_other_requests() {
        let region_id = RegionId::new(1, 1);
        let other = RegionId::new(1, 2);
        let mut pending = RegionRequestQueue::default();
        let (request, mut reply) = edit(region_id);
        pending.enqueue_edit(request).unwrap();
        pending.enqueue_edit(edit(other).0).unwrap();
        let close = |flush_on_close| {
            ddl(
                region_id,
                DdlRequest::Close(RegionCloseRequest { flush_on_close }),
            )
        };
        let flush = ddl(region_id, DdlRequest::Flush(RegionFlushRequest::default()));
        pending.enqueue_ddl(close(true)).unwrap();
        pending.enqueue_ddl(flush).unwrap();
        pending.enqueue_ddl(close(false)).unwrap();
        assert!(pending.has_close(region_id));
        let closes = pending.take_closes(region_id);
        assert_eq!(closes.len(), 2);
        for (ddl, expected) in closes.into_iter().zip([true, false]) {
            let DdlRequest::Close(request) = ddl.request else {
                panic!("expected a close")
            };
            assert_eq!(expected, request.flush_on_close);
        }
        assert!(!pending.has_close(region_id));

        pending.reject_edits_as_not_found(region_id);
        let err = reply.try_recv().unwrap().unwrap_err();
        assert!(matches!(err, Error::RegionNotFound { region_id: id, .. } if id == region_id));
        assert!(matches!(
            pop_ddl(&mut pending, region_id),
            DdlRequest::Flush(_)
        ));
        assert!(!pending.regions.contains_key(&region_id));
        pop_edit(&mut pending, other);
        assert!(pending.regions.is_empty());
    }

    #[test]
    fn test_close_becomes_available_after_flush() {
        let id = RegionId::new(1, 1);
        let mut queue = RegionRequestQueue::default();
        let waiter = queue.wait_for_task(ddl(id, DdlRequest::Close(RegionCloseRequest::default())));
        assert!(queue.take_closes(id).is_empty());
        assert!(queue.has_close(id));
        waiter.resume();
        assert_eq!(queue.take_closes(id).len(), 1);
        assert!(!queue.has_pending(id));
    }

    #[test]
    fn test_retiring_uncommitted_drop_requires_retry() {
        let id = RegionId::new(1, 1);
        let mut queue = RegionRequestQueue::default();
        let (sender, mut reply) = oneshot::channel();
        queue
            .enqueue_ddl(SenderDdlRequest {
                region_id: id,
                request: DdlRequest::Drop(store_api::region_request::RegionDropRequest {
                    force: false,
                    partial_drop: false,
                    fast_path: false,
                }),
                sender: sender.into(),
            })
            .unwrap();
        queue.retire_region(id);
        assert!(
            matches!(reply.try_recv().unwrap(), Err(Error::RegionBusy { region_id, .. }) if region_id == id)
        );
    }

    #[test]
    fn test_drop_precedes_a_resumed_ddl() {
        use store_api::region_request::{RegionDropRequest, RegionTruncateRequest};
        let id = RegionId::new(1, 1);
        let mut queue = RegionRequestQueue::default();
        let waiter = queue.wait_for_task(ddl(id, DdlRequest::Truncate(RegionTruncateRequest::All)));
        let flush = || ddl(id, DdlRequest::Flush(RegionFlushRequest::default()));
        for _ in 1..MAX_PENDING_DDLS_PER_REGION {
            queue.enqueue_ddl(flush()).unwrap();
        }
        assert!(queue.enqueue_ddl(flush()).is_err());
        let drop_request = || {
            ddl(
                id,
                DdlRequest::Drop(RegionDropRequest {
                    force: false,
                    partial_drop: false,
                    fast_path: false,
                }),
            )
        };
        queue.enqueue_ddl(drop_request()).unwrap();
        assert!(queue.enqueue_ddl(drop_request()).is_err());
        waiter.resume();
        assert!(matches!(pop_ddl(&mut queue, id), DdlRequest::Drop(_)));
        assert!(matches!(pop_ddl(&mut queue, id), DdlRequest::Truncate(_)));
    }

    #[test]
    fn test_edit_batch_stops_at_ddl() {
        let id = RegionId::new(1, 1);
        let mut queue = RegionRequestQueue::default();
        queue.enqueue_edit(edit(id).0).unwrap();
        queue
            .enqueue_ddl(ddl(id, DdlRequest::Flush(RegionFlushRequest::default())))
            .unwrap();
        queue.enqueue_edit(edit(id).0).unwrap();
        pop_edit(&mut queue, id);
        assert!(matches!(pop_ddl(&mut queue, id), DdlRequest::Flush(_)));
        pop_edit(&mut queue, id);
        assert!(!queue.has_pending(id));
    }

    #[test]
    fn test_independent_queue_limits() {
        let region_id = RegionId::new(1, 1);
        let mut pending = RegionRequestQueue::default();
        let flush = || ddl(region_id, DdlRequest::Flush(RegionFlushRequest::default()));
        for _ in 0..MAX_PENDING_EDITS_PER_REGION {
            pending.enqueue_edit(edit(region_id).0).unwrap();
        }
        assert!(pending.enqueue_edit(edit(region_id).0).is_err());
        for _ in 0..MAX_PENDING_DDLS_PER_REGION {
            pending.enqueue_ddl(flush()).unwrap();
        }
        assert!(pending.enqueue_ddl(flush()).is_err());
        pending.retire_region(region_id);
        assert!(pending.regions.is_empty());
    }

    #[test]
    fn test_edit_queue_preserves_staging_bindings_and_import_source() {
        for (left, right) in [
            (None, None),
            (Some("a"), Some("a")),
            (None, Some("a")),
            (Some("a"), None),
            (Some("a"), Some("b")),
        ] {
            let external = RegionEditKind::Import { external: true };
            let internal = RegionEditKind::Import { external: false };
            let ingest = |partition_expr_version| RegionEditKind::Ingest {
                partition_expr_version,
            };
            for (left_kind, right_kind) in [
                (external, external),
                (internal, internal),
                (external, internal),
                (internal, external),
                (ingest(1), ingest(1)),
                (ingest(0), ingest(1)),
                (external, ingest(0)),
                (ingest(0), external),
            ] {
                let region_id = RegionId::new(1, 1);
                let mut pending = RegionRequestQueue::default();
                let mut receivers = Vec::new();
                for (binding, kind) in [(left, left_kind), (right, right_kind)] {
                    let (mut request, receiver) = edit(region_id);
                    request.kind = kind;
                    request.staging_partition_expr = binding.map(str::to_string);
                    pending.enqueue_edit(request).unwrap();
                    receivers.push(receiver);
                }
                let first = pop_edit(&mut pending, region_id);
                assert_eq!(left, first.staging_partition_expr.as_deref());
                assert_eq!(left_kind, first.kind);
                first.waiters.reply_with(|| Ok(()));
                assert!(receivers[0].try_recv().unwrap().is_ok());
                if left != right || left_kind != right_kind {
                    assert!(matches!(
                        receivers[1].try_recv(),
                        Err(oneshot::error::TryRecvError::Empty)
                    ));
                    let second = pop_edit(&mut pending, region_id);
                    assert_eq!(right, second.staging_partition_expr.as_deref());
                    assert_eq!(right_kind, second.kind);
                    second.waiters.reply_with(|| Ok(()));
                }
                assert!(receivers[1].try_recv().unwrap().is_ok());
                assert!(pending.regions.is_empty());
            }
        }
    }

    #[test]
    fn test_edit_with_owner_is_not_merged() {
        let region_id = RegionId::new(1, 1);
        let mut pending = RegionRequestQueue::default();
        pending.enqueue_edit(edit(region_id).0).unwrap();
        let mut request = edit(region_id).0;
        request.edit = owner_edit();
        pending.enqueue_edit(request).unwrap();

        assert_eq!(pop_edit(&mut pending, region_id).edit.owner, None);
        let second = pop_edit(&mut pending, region_id);
        assert_eq!(second.edit.owner, owner_edit().owner);
    }
}
