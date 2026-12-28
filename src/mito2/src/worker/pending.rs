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

use std::collections::{HashMap, VecDeque};

use common_telemetry::debug;
use store_api::storage::RegionId;

use crate::error::RegionNotFoundSnafu;
use crate::manifest::action::WalRecoveryEdit;
use crate::metrics::EDIT_STAGE_ELAPSED;
use crate::request::{DdlRequest, RegionEditKind, RegionEditRequest, SenderDdlRequest};
use crate::sst::file;

/// Maximum number of pending DDL requests per region.
pub(crate) const MAX_PENDING_DDLS_PER_REGION: usize = 128;

const MAX_PENDING_EDITS_PER_REGION: usize = 128;

/// Requests waiting for the worker to resume a region.
#[derive(Default)]
pub(crate) struct PendingRequests {
    regions: HashMap<RegionId, RegionQueue>,
}

/// One admitted DDL or a batch of compatible region edits.
#[derive(Debug)]
pub(crate) enum PendingRequest {
    Ddl(SenderDdlRequest),
    Edit(RegionEditRequest),
}

impl PendingRequests {
    /// Queues a DDL or returns it to the caller if the DDL queue is full.
    pub(crate) fn enqueue_ddl(&mut self, ddl: SenderDdlRequest) -> Result<(), SenderDdlRequest> {
        let region_id = ddl.region_id;
        let ddls = &mut self.regions.entry(region_id).or_default().ddls;
        if ddls.len() >= MAX_PENDING_DDLS_PER_REGION {
            return Err(ddl);
        }
        debug!(
            region_id = %region_id,
            request = ?ddl.request,
            queue_len = ddls.len() + 1,
            "Deferring DDL behind region manifest work"
        );
        ddls.push_back(ddl);
        Ok(())
    }

    /// Queues an edit or returns it to the caller if the edit queue is full.
    pub(crate) fn enqueue_edit(
        &mut self,
        request: RegionEditRequest,
    ) -> Result<(), RegionEditRequest> {
        let edits = &mut self.regions.entry(request.region_id).or_default().edits;
        if edits.len() >= MAX_PENDING_EDITS_PER_REGION {
            return Err(request);
        }
        edits.push_back(request);
        Ok(())
    }

    /// Whether a newly arrived DDL must wait for requests already in the worker.
    pub(crate) fn has_work_ahead_of_ddl(&self, ddl: &SenderDdlRequest) -> bool {
        self.regions
            .get(&ddl.region_id)
            .is_some_and(|queue| !queue.ddls.is_empty() || queue.ddl_waits_for_edits(&ddl.request))
    }

    /// Whether a later close must wait behind an earlier close.
    pub(crate) fn has_close(&self, region_id: RegionId) -> bool {
        self.regions.get(&region_id).is_some_and(|queue| {
            queue
                .ddls
                .iter()
                .any(|ddl| matches!(ddl.request, DdlRequest::Close(_)))
        })
    }

    /// Whether a queued [DdlRequest::EnterStaging] blocks new unbound imports.
    pub(crate) fn has_enter_staging(&self, region_id: RegionId) -> bool {
        self.regions.get(&region_id).is_some_and(|queue| {
            queue
                .ddls
                .iter()
                .any(|ddl| matches!(ddl.request, DdlRequest::EnterStaging(_)))
        })
    }

    /// Takes the next request once the worker and schedulers allow progress.
    pub(crate) fn pop_next(&mut self, region_id: RegionId) -> Option<PendingRequest> {
        self.take_from_region(region_id, RegionQueue::pop_next)
    }

    /// Takes closes that share the in-progress close's flush result.
    pub(crate) fn take_closes(&mut self, region_id: RegionId) -> Vec<SenderDdlRequest> {
        self.take_from_region(region_id, |queue| {
            let (closes, remaining): (Vec<_>, Vec<_>) = std::mem::take(&mut queue.ddls)
                .into_iter()
                .partition(|ddl| matches!(ddl.request, DdlRequest::Close(_)));
            queue.ddls = remaining.into();
            closes
        })
    }

    /// An abandoned staging session invalidates its edits but leaves queued DDLs intact.
    pub(crate) fn reject_edits_as_not_found(&mut self, region_id: RegionId) {
        self.take_from_region(region_id, RegionQueue::reject_edits_as_not_found);
    }

    /// Fails every DDL and edit waiting on a removed region instance.
    pub(crate) fn reject_all_as_not_found(&mut self, region_id: RegionId) {
        if let Some(mut queue) = self.regions.remove(&region_id) {
            for ddl in queue.ddls.drain(..) {
                ddl.sender.send(RegionNotFoundSnafu { region_id }.fail());
            }
            queue.reject_edits_as_not_found();
        }
    }

    /// Removes the region entry once both queues are empty.
    fn take_from_region<T: Default>(
        &mut self,
        region_id: RegionId,
        take: impl FnOnce(&mut RegionQueue) -> T,
    ) -> T {
        let Some(queue) = self.regions.get_mut(&region_id) else {
            return T::default();
        };
        let result = take(queue);
        if queue.ddls.is_empty() && queue.edits.is_empty() {
            self.regions.remove(&region_id);
        }
        result
    }
}

/// DDLs and edits retain separate ordering, capacity and batching rules.
#[derive(Default)]
struct RegionQueue {
    ddls: VecDeque<SenderDdlRequest>,
    edits: VecDeque<RegionEditRequest>,
}

impl RegionQueue {
    /// [DdlRequest::EnterStaging] must let accepted imports publish to the current manifest first.
    fn ddl_waits_for_edits(&self, request: &DdlRequest) -> bool {
        matches!(request, DdlRequest::EnterStaging(_)) && !self.edits.is_empty()
    }

    /// DDLs take priority over queued edits. Only the front DDL can yield to edits.
    fn pop_next(&mut self) -> Option<PendingRequest> {
        if let Some(ddl) = self.ddls.front()
            && !self.ddl_waits_for_edits(&ddl.request)
        {
            return self.ddls.pop_front().map(PendingRequest::Ddl);
        }
        self.pop_edit().map(PendingRequest::Edit)
    }

    fn reject_edits_as_not_found(&mut self) {
        for request in self.edits.drain(..) {
            let region_id = request.region_id;
            request
                .waiters
                .reply_with(|| RegionNotFoundSnafu { region_id }.fail());
        }
    }

    /// Batches consecutive compatible edits, keeping each Narthex sample with its index.
    fn pop_edit(&mut self) -> Option<RegionEditRequest> {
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

        let mut merged = self.edits.pop_front()?;
        let queue_time = EDIT_STAGE_ELAPSED.with_label_values(&["region_queue"]);
        queue_time.observe(merged.stage_started.elapsed().as_secs_f64());
        let Some(key) = merge_key(&merged) else {
            return Some(merged);
        };

        while let Some(request) = self.edits.pop_front_if(|request| {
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
        Some(merged)
    }
}

#[cfg(test)]
mod tests {
    use store_api::region_request::{EnterStagingRequest, RegionCloseRequest, RegionFlushRequest};
    use tokio::sync::oneshot;

    use super::*;
    use crate::error::{Error, Result};
    use crate::manifest::action::RegionEdit;
    use crate::request::OptionOutputTx;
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

    fn pop_ddl(pending: &mut PendingRequests, region_id: RegionId) -> DdlRequest {
        match pending.pop_next(region_id) {
            Some(PendingRequest::Ddl(ddl)) => ddl.request,
            other => panic!("expected a DDL, got {other:?}"),
        }
    }

    fn pop_edit(pending: &mut PendingRequests, region_id: RegionId) -> RegionEditRequest {
        match pending.pop_next(region_id) {
            Some(PendingRequest::Edit(edit)) => edit,
            other => panic!("expected an edit, got {other:?}"),
        }
    }

    #[test]
    fn test_only_enter_staging_waits_for_queued_edits() {
        let region_id = RegionId::new(1, 1);
        let mut pending = PendingRequests::default();
        let flush = || ddl(region_id, DdlRequest::Flush(RegionFlushRequest::default()));
        let staging = ddl(
            region_id,
            DdlRequest::EnterStaging(EnterStagingRequest::with_partition_expr(
                "a > 1".to_string(),
            )),
        );

        pending.enqueue_edit(edit(region_id).0).unwrap();
        assert!(!pending.has_work_ahead_of_ddl(&flush()));
        assert!(pending.has_work_ahead_of_ddl(&staging));
        pending.enqueue_ddl(flush()).unwrap();
        pending.enqueue_ddl(staging).unwrap();
        pending.enqueue_ddl(flush()).unwrap();

        // Staging already blocks new imports, but the earlier flush retains its turn.
        assert!(pending.has_enter_staging(region_id));
        assert!(matches!(
            pop_ddl(&mut pending, region_id),
            DdlRequest::Flush(_)
        ));
        pop_edit(&mut pending, region_id);
        assert!(matches!(
            pop_ddl(&mut pending, region_id),
            DdlRequest::EnterStaging(_)
        ));
        assert!(!pending.has_enter_staging(region_id));
        assert!(pending.has_work_ahead_of_ddl(&flush()));
        assert!(matches!(
            pop_ddl(&mut pending, region_id),
            DdlRequest::Flush(_)
        ));
        assert!(pending.regions.is_empty());
    }

    #[test]
    fn test_taking_closes_and_rejecting_edits_preserve_other_requests() {
        let region_id = RegionId::new(1, 1);
        let other = RegionId::new(1, 2);
        let mut pending = PendingRequests::default();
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
    fn test_independent_queue_limits() {
        let region_id = RegionId::new(1, 1);
        let mut pending = PendingRequests::default();
        let flush = || ddl(region_id, DdlRequest::Flush(RegionFlushRequest::default()));
        for _ in 0..MAX_PENDING_EDITS_PER_REGION {
            pending.enqueue_edit(edit(region_id).0).unwrap();
        }
        assert!(pending.enqueue_edit(edit(region_id).0).is_err());
        for _ in 0..MAX_PENDING_DDLS_PER_REGION {
            pending.enqueue_ddl(flush()).unwrap();
        }
        assert!(pending.enqueue_ddl(flush()).is_err());
        pending.reject_all_as_not_found(region_id);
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
                let mut pending = PendingRequests::default();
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
        let mut pending = PendingRequests::default();
        let (first, mut first_receiver) = edit(region_id);
        let (mut second, mut second_receiver) = edit(region_id);
        second.edit = owner_edit(5);
        pending.enqueue_edit(first).unwrap();
        pending.enqueue_edit(second).unwrap();

        let first = pop_edit(&mut pending, region_id);
        first.waiters.reply_with(|| Ok(()));
        assert!(first_receiver.try_recv().unwrap().is_ok());
        assert!(matches!(
            second_receiver.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        let second = pop_edit(&mut pending, region_id);
        assert_eq!(second.edit.owner, owner_edit(5).owner);
    }
}
