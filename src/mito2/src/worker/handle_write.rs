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

//! Handling write requests.

use std::collections::{HashMap, HashSet, VecDeque, hash_map};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use api::v1::OpType;
use common_runtime::JoinHandle;
use common_telemetry::{debug, error};
use futures::FutureExt;
use prometheus::IntGauge;
use snafu::ensure;
use store_api::codec::PrimaryKeyEncoding;
use store_api::logstore::{AppendBatchResponse, LogStore};
use store_api::storage::RegionId;

use crate::error::{
    Error, InvalidRequestSnafu, RegionLeaseExpiredSnafu, RegionNotFoundSnafu, RegionStateSnafu,
    RejectWriteInStagingSnafu, RejectWriteSnafu, Result, UnacknowledgedWriteSnafu,
    WorkerStoppedSnafu,
};
use crate::metrics;
use crate::metrics::{
    WRITE_APPLY_BATCHES, WRITE_DRAIN_ELAPSED, WRITE_REJECT_TOTAL, WRITE_ROWS_TOTAL,
    WRITE_STAGE_ELAPSED, WRITE_STALL_TOTAL,
};
use crate::region::{LeaderState, MitoRegionRef, RegionOperation, RegionState, WriteAdmission};
use crate::region_write_ctx::{ConvertedPart, RegionWriteCtx, WriteSource};
use crate::request::{
    SenderBulkRequest, SenderWriteRequest, WriteRequest, check_bulk_insert_batch,
};
use crate::sst::FormatType;
use crate::wal::{Wal, WalTicket};
use crate::worker::{RegionWorkerLoop, WorkerId};

/// Number of write batches in flight of a worker that convert their rows to columns at a time.
const MAX_CONVERSIONS: usize = 4;

/// Checks the lease and staging directive once when opening a write context.
/// Each request still checks the directive and partition version before enqueueing.
fn new_region_write_ctx(region: MitoRegionRef, lease_now: Option<u64>) -> Result<RegionWriteCtx> {
    let region_id = region.region_id;
    let leader_deadline = region.state_control().leader_deadline();
    ensure!(
        lease_now.is_none_or(|now| now < leader_deadline),
        RegionLeaseExpiredSnafu { region_id }
    );
    ensure!(
        !region.state_control().should_reject_writes_in_staging(),
        RejectWriteInStagingSnafu { region_id }
    );
    let mut ctx = RegionWriteCtx::new(
        region_id,
        &region.version_control,
        region.provider.clone(),
        Some(region.region_stats.written_bytes.clone()),
        WriteSource::Request,
    );
    ctx.lease = lease_now.map(|_| (region, leader_deadline));
    Ok(ctx)
}

impl<S: LogStore> RegionWorkerLoop<S> {
    /// Takes and handles all write requests. It answers the requests it does not stall or defer
    /// before it returns.
    pub(crate) async fn handle_write_requests(
        &mut self,
        write_requests: &mut Vec<SenderWriteRequest>,
        bulk_requests: &mut Vec<SenderBulkRequest>,
        allow_stall: bool,
    ) {
        self.submit_write_requests(
            write_requests,
            bulk_requests,
            WriteSubmission::Retry { allow_stall },
        )
        .await;
        self.drain_writes(DrainReason::Synchronous).await;
    }

    /// Takes the write requests of a batch without DDL requests and applies the writes that are
    /// ready. The others stay in flight.
    pub(crate) async fn pipeline_write_requests(
        &mut self,
        write_requests: &mut Vec<SenderWriteRequest>,
        bulk_requests: &mut Vec<SenderBulkRequest>,
    ) {
        #[cfg(test)]
        let regions: Vec<_> = write_region_ids(write_requests, bulk_requests)
            .into_iter()
            .filter_map(|region_id| self.regions.get_region(region_id))
            .collect();
        self.submit_write_requests(write_requests, bulk_requests, WriteSubmission::New)
            .await;
        self.apply_ready_writes().await;
        #[cfg(test)]
        test_hooks::maybe_pause(&regions, self.inflight_writes.queue.len()).await;
    }

    /// Waits for every write in flight and applies them in submission order. The worker calls
    /// it before it changes a region's state or schema, so a write applies to the schema it was
    /// prepared for. Staging may still end while a write is in flight, which keeps the columns,
    /// and the Leader lease may expire, which applying the write checks.
    pub(crate) async fn drain_writes(&mut self, reason: DrainReason) {
        if self.inflight_writes.is_empty() {
            return;
        }
        #[cfg(test)]
        test_hooks::signal_drain(&self.inflight_writes);
        debug!(
            "Worker {} waits for {} write batches in flight, reason: {}",
            self.id,
            self.inflight_writes.queue.len(),
            reason.as_str()
        );
        let mut waited = Duration::ZERO;
        while !self.inflight_writes.is_empty() {
            let start = Instant::now();
            let result = self.inflight_writes.wait_front().await;
            waited += start.elapsed();
            self.apply_front_write(result).await;
        }
        WRITE_DRAIN_ELAPSED
            .with_label_values(&[reason.as_str()])
            .observe(waited.as_secs_f64());
    }

    /// Applies the front write in flight, whose append completed with `result`, and the writes
    /// behind it that are ready.
    pub(crate) async fn apply_front_write(&mut self, result: Option<Result<AppendBatchResponse>>) {
        // Safety: the caller waited for the front write.
        let write = self.inflight_writes.queue.pop_front().unwrap();
        let mut writes = vec![(write, result)];
        self.inflight_writes.take_ready(&mut writes);
        self.apply_writes(writes).await;
        self.inflight_writes.start_conversions();
    }

    /// Applies the writes at the front of the queue that are ready.
    async fn apply_ready_writes(&mut self) {
        let mut writes = Vec::new();
        self.inflight_writes.take_ready(&mut writes);
        self.apply_writes(writes).await;
        self.inflight_writes.start_conversions();
    }

    /// Prepares the write requests and submits their WAL entries, in several appends if the log
    /// store asks for a size and the requests exceed it. The writes wait in flight until they are
    /// applied.
    pub(super) async fn submit_write_requests(
        &mut self,
        write_requests: &mut Vec<SenderWriteRequest>,
        bulk_requests: &mut Vec<SenderBulkRequest>,
        submission: WriteSubmission,
    ) {
        if write_requests.is_empty() && bulk_requests.is_empty() {
            return;
        }

        // Check the queue once per region, even when a batch has many writes to the same region.
        let mut write_region_ids = write_region_ids(write_requests, bulk_requests);
        let num_regions = write_region_ids.len();
        if self.request_queue.has_queued_requests() {
            write_region_ids.retain(|id| match submission {
                WriteSubmission::New => !self.request_queue.blocks_new_writes(*id),
                WriteSubmission::Retry { .. } => !self.request_queue.has_drop(*id),
            });
        }
        if write_region_ids.len() != num_regions {
            for write in
                write_requests.extract_if(.., |r| !write_region_ids.contains(&r.request.region_id))
            {
                write.sender.send(
                    crate::error::RegionBusySnafu {
                        region_id: write.request.region_id,
                    }
                    .fail(),
                );
            }
            for bulk in bulk_requests.extract_if(.., |r| !write_region_ids.contains(&r.region_id)) {
                bulk.sender.send(
                    crate::error::RegionBusySnafu {
                        region_id: bulk.region_id,
                    }
                    .fail(),
                );
            }
            if write_region_ids.is_empty() {
                return;
            }
        }

        let allow_stall = match submission {
            WriteSubmission::New => true,
            WriteSubmission::Retry { allow_stall } => allow_stall,
        };

        // Check region pressure before writes to match the global write buffer behavior.
        self.maybe_flush_worker();
        let pressure = self.maybe_flush_write_regions(write_region_ids);

        if self.should_reject_write() {
            // The memory pressure is still too high, reject write requests.
            reject_write_requests(write_requests, bulk_requests);
            // Also reject all stalled requests.
            self.reject_stalled_requests();
            return;
        }

        if !pressure.rejected_region_ids.is_empty() {
            reject_region_write_requests(
                &pressure.rejected_region_ids,
                write_requests,
                bulk_requests,
            );
            for region_id in &pressure.rejected_region_ids {
                self.reject_region_stalled_requests(region_id);
            }
            if write_requests.is_empty() && bulk_requests.is_empty() {
                return;
            }
        }

        if self.write_buffer_manager.should_stall() && allow_stall {
            let stalled_count = (write_requests.len() + bulk_requests.len()) as i64;
            self.stalling_count.add(stalled_count);
            WRITE_STALL_TOTAL.inc_by(stalled_count as u64);
            self.stalled_requests.append(write_requests, bulk_requests);
            self.listener.on_write_stall();
            return;
        }

        if allow_stall {
            self.stall_region_write_requests(
                &pressure.stalled_region_ids,
                write_requests,
                bulk_requests,
            );
            if write_requests.is_empty() && bulk_requests.is_empty() {
                return;
            }
        }

        let parts = match self.wal.store().max_append_bytes() {
            Some(max_bytes) => split_parts_before_last(write_requests, max_bytes),
            None => Vec::new(),
        };
        // All requests count from now on, as the submission of an earlier part may wait.
        let last_charge =
            (!parts.is_empty()).then(|| self.charge_requests(write_requests, bulk_requests));
        let charges = parts
            .iter()
            .map(|part| self.charge_requests(part, &[]))
            .collect::<Vec<_>>();
        for (mut part, charge) in parts.into_iter().zip(charges) {
            self.submit_part(&mut part, &mut Vec::new(), Some(charge))
                .await;
        }
        self.submit_part(write_requests, bulk_requests, last_charge)
            .await;
    }

    /// Counts requests toward the write buffer limits before their part is submitted.
    fn charge_requests(
        &self,
        write_requests: &[SenderWriteRequest],
        bulk_requests: &[SenderBulkRequest],
    ) -> Charge {
        let writes = write_requests.iter().map(|sender_req| {
            let request = &sender_req.request;
            (request.region_id, request.estimated_size())
        });
        let bulk = bulk_requests
            .iter()
            .map(|bulk_req| (bulk_req.region_id, bulk_req.request.estimated_size()));
        let regions = writes
            .chain(bulk)
            .filter_map(|(region_id, size)| Some((self.regions.get_region(region_id)?, size)))
            .collect();
        Charge::new(regions, self.inflight_writes.engine_bytes.clone())
    }

    /// Submits the WAL entries of one part of a round in one append. `waiting_charge` counted
    /// the requests of the part until now.
    async fn submit_part(
        &mut self,
        write_requests: &mut Vec<SenderWriteRequest>,
        bulk_requests: &mut Vec<SenderBulkRequest>,
        waiting_charge: Option<Charge>,
    ) {
        // Prepare write context.
        let (mut region_ctxs, region_bytes) = {
            let _timer = WRITE_STAGE_ELAPSED
                .with_label_values(&["prepare_ctx"])
                .start_timer();
            self.prepare_region_write_ctx(write_requests, bulk_requests)
        };
        // A context whose region took no request has nothing to write.
        region_ctxs.retain(|region_id, _| region_bytes.contains_key(region_id));
        if region_ctxs.is_empty() {
            return;
        }

        // The rows count from now on, as the submission may wait.
        let charge = Charge::new(
            region_bytes.into_values().collect(),
            self.inflight_writes.engine_bytes.clone(),
        );
        // Dropped after the rows count, so that the limits never miss them.
        drop(waiting_charge);
        let submitted_at = Instant::now();
        let ticket = match submit_wal(&self.wal, &mut region_ctxs).await {
            // Failed to submit to the WAL, all waiters are notified with the error.
            Submitted::Failed => {
                observe_write_wal(submitted_at);
                return;
            }
            Submitted::NoWal => None,
            Submitted::Ticket(ticket) => Some(ticket),
        };
        self.inflight_writes
            .push_back(region_ctxs, ticket, submitted_at, charge);
    }

    /// Applies `writes`, which are in submission order. The contexts of a region that have not
    /// failed become one, which is written to the memtable and then answers its waiters. A failed
    /// context answers its waiters before that. The sizes of the writes count toward the write
    /// buffer until it returns.
    async fn apply_writes(&mut self, mut writes: Vec<CompletedWrite>) {
        let stalled = &self.stalled_requests.requests;
        self.inflight_writes.retry_stalled |= writes
            .iter()
            .flat_map(|(write, _)| &write.charge.regions)
            .any(|(region, _)| stalled.contains_key(&region.region_id));
        let mut region_ctxs = HashMap::new();
        let mut batches = 0;
        for (write, result) in &mut writes {
            if let Some(result) = result.take() {
                observe_write_wal(write.submitted_at);
                if !complete_wal(result, &mut write.region_ctxs) {
                    continue;
                }
            }
            self.listener.on_write_wal_end().await;
            self.fail_writes_after_lease_expiry(&mut write.region_ctxs);
            // Dropping a failed context answers its waiters with the error.
            write
                .region_ctxs
                .retain(|_, region_ctx| !region_ctx.is_failed());
            batches += usize::from(!write.region_ctxs.is_empty());
            let completed = std::mem::take(&mut write.region_ctxs);
            if region_ctxs.is_empty() {
                region_ctxs = completed;
                continue;
            }
            for (region_id, region_ctx) in completed {
                match region_ctxs.entry(region_id) {
                    hash_map::Entry::Vacant(e) => {
                        e.insert(region_ctx);
                    }
                    hash_map::Entry::Occupied(mut e) => e.get_mut().absorb(region_ctx),
                }
            }
        }
        if batches == 0 {
            return;
        }
        WRITE_APPLY_BATCHES.observe(batches as f64);
        let engine_bytes = self.inflight_writes.engine_bytes.load(Ordering::Relaxed);
        for (region_id, region_ctx) in &mut region_ctxs {
            // A memtable freeze may have happened while the appends were in flight.
            region_ctx.refresh_version();
            if let Some(region) = self.regions.get_region(*region_id) {
                region_ctx.set_load(region.region_stats.inflight_write_bytes(), engine_bytes);
            }
        }

        let (mut put_rows, mut delete_rows) = (0, 0);
        // Write to memtables.
        {
            let _timer = WRITE_STAGE_ELAPSED
                .with_label_values(&["write_memtable"])
                .start_timer();
            if region_ctxs.len() == 1 {
                // fast path for single region.
                let mut region_ctx = region_ctxs.into_values().next().unwrap();
                region_ctx.write_memtables().await;
                put_rows += region_ctx.put_num;
                delete_rows += region_ctx.delete_num;
            } else {
                let region_write_task = region_ctxs
                    .into_values()
                    .map(|mut region_ctx| {
                        // use tokio runtime to schedule tasks.
                        common_runtime::spawn_global(async move {
                            region_ctx.write_memtables().await;
                            (region_ctx.put_num, region_ctx.delete_num)
                        })
                    })
                    .collect::<Vec<_>>();

                for result in futures::future::join_all(region_write_task).await {
                    match result {
                        Ok((put, delete)) => {
                            put_rows += put;
                            delete_rows += delete;
                        }
                        Err(e) => {
                            error!(e; "unexpected error when joining region write tasks");
                        }
                    }
                }
            }
        }
        // With retained data, a batch can reach the flush threshold before writes stall.
        if self.write_buffer_manager.has_retained_bytes() {
            self.maybe_flush_worker();
        }
        WRITE_ROWS_TOTAL
            .with_label_values(&["put"])
            .inc_by(put_rows as u64);
        WRITE_ROWS_TOTAL
            .with_label_values(&["delete"])
            .inc_by(delete_rows as u64);
    }

    /// Handles stalled write requests whose regions no longer need to stall. It answers the
    /// requests it does not stall or defer again before it returns.
    pub(crate) async fn handle_stalled_requests(&mut self) {
        self.pipeline_stalled_requests(false).await;
        self.drain_writes(DrainReason::Synchronous).await;
    }

    /// Retries queued writes. Worker notifications allow another stall, while
    /// synchronous flush and truncate handlers drain ready regions in order.
    pub(crate) async fn pipeline_stalled_requests(&mut self, allow_stall: bool) {
        let region_ids = self
            .stalled_requests
            .requests
            .keys()
            .copied()
            .collect::<HashSet<_>>();
        let pressure = self.maybe_flush_write_regions(region_ids);
        for region_id in &pressure.rejected_region_ids {
            self.reject_region_stalled_requests(region_id);
        }

        // Retirement can lower the staging cap without relieving global pressure.
        // Process region rejections first and keep the other writes queued unless
        // the hard limit requires the normal rejection check at submission.
        if allow_stall && self.write_buffer_manager.should_stall() && !self.should_reject_write() {
            return;
        }

        let ready_region_ids = self
            .stalled_requests
            .requests
            .keys()
            .filter(|region_id| {
                !pressure.stalled_region_ids.contains(region_id)
                    && !self.request_queue.has_drop(**region_id)
            })
            .copied()
            .collect::<Vec<_>>();

        // An earlier region's writes can exhaust the allowance before we retry the next one.
        for region_id in ready_region_ids {
            let (mut requests, mut bulk) = self.take_region_stalled_requests(&region_id);
            self.submit_write_requests(
                &mut requests,
                &mut bulk,
                WriteSubmission::Retry { allow_stall },
            )
            .await;
            self.apply_ready_writes().await;
        }
    }

    /// Rejects all stalled requests.
    pub(crate) fn reject_stalled_requests(&mut self) {
        let stalled = std::mem::take(&mut self.stalled_requests);
        self.stalling_count.sub(stalled.stalled_count() as i64);
        for (_, (_, mut requests, mut bulk)) in stalled.requests {
            reject_write_requests(&mut requests, &mut bulk);
        }
    }

    /// Rejects a specific region's stalled requests.
    pub(crate) fn reject_region_stalled_requests(&mut self, region_id: &RegionId) {
        debug!("Rejects stalled requests for region {}", region_id);
        let (mut requests, mut bulk) = self.stalled_requests.remove(region_id);
        self.stalling_count
            .sub((requests.len() + bulk.len()) as i64);
        reject_write_requests(&mut requests, &mut bulk);
    }

    /// Fails a specific region's stalled requests if the region no longer exists.
    pub(crate) fn fail_region_stalled_requests_as_not_found(&mut self, region_id: &RegionId) {
        debug!(
            "Fails stalled requests for region {} as region not found",
            region_id
        );
        let (requests, bulk) = self.stalled_requests.remove(region_id);
        self.stalling_count
            .sub((requests.len() + bulk.len()) as i64);

        for req in requests {
            req.sender.send(
                RegionNotFoundSnafu {
                    region_id: req.request.region_id,
                }
                .fail(),
            );
        }
        for req in bulk {
            req.sender.send(
                RegionNotFoundSnafu {
                    region_id: req.region_id,
                }
                .fail(),
            );
        }
    }

    /// Retries a region's stalled writes.
    ///
    /// Edit completion sets `allow_stall` to false so memory pressure cannot defer these writes
    /// until after the next edit reserves its sequence. Alter and staging completions allow
    /// another stall. Global and per-region rejection limits always apply.
    pub(crate) async fn handle_region_stalled_requests(
        &mut self,
        region_id: &RegionId,
        allow_stall: bool,
    ) {
        if self.request_queue.has_drop(*region_id) {
            return;
        }
        let (mut requests, mut bulk) = self.take_region_stalled_requests(region_id);
        self.handle_write_requests(&mut requests, &mut bulk, allow_stall)
            .await;
    }

    fn take_region_stalled_requests(
        &mut self,
        region_id: &RegionId,
    ) -> (Vec<SenderWriteRequest>, Vec<SenderBulkRequest>) {
        debug!("Handles stalled requests for region {}", region_id);
        let (requests, bulk) = self.stalled_requests.remove(region_id);
        self.stalling_count
            .sub((requests.len() + bulk.len()) as i64);
        (requests, bulk)
    }
}

impl<S> RegionWorkerLoop<S> {
    /// Validates and groups requests by region. Returns the contexts and the regions whose
    /// context took requests, with the estimated size of those requests.
    fn prepare_region_write_ctx(
        &mut self,
        write_requests: &mut Vec<SenderWriteRequest>,
        bulk_requests: &mut Vec<SenderBulkRequest>,
    ) -> (
        HashMap<RegionId, RegionWriteCtx>,
        HashMap<RegionId, (MitoRegionRef, usize)>,
    ) {
        // Initialize region write context map.
        let mut region_ctxs = HashMap::new();
        let mut bytes = HashMap::new();
        // One reading serves the batch, as preparing it does not wait.
        let lease_now = self.node_lease.is_enabled().then(|| self.node_lease.now());
        self.process_write_requests(&mut region_ctxs, &mut bytes, write_requests, lease_now);
        self.process_bulk_requests(&mut region_ctxs, &mut bytes, bulk_requests, lease_now);
        (region_ctxs, bytes)
    }

    fn process_write_requests(
        &mut self,
        region_ctxs: &mut HashMap<RegionId, RegionWriteCtx>,
        bytes: &mut HashMap<RegionId, (MitoRegionRef, usize)>,
        write_requests: &mut Vec<SenderWriteRequest>,
        lease_now: Option<u64>,
    ) {
        for mut sender_req in write_requests.drain(..) {
            let region_id = sender_req.request.region_id;

            // If region is waiting for alteration, add requests to pending writes.
            if self.flush_scheduler.has_ddl_waiters(region_id) {
                // TODO(yingwen): consider adding some metrics for this.
                // Safety: The region has pending ddls.
                self.flush_scheduler
                    .add_write_request_to_pending(sender_req);
                continue;
            }
            if self.stalled_requests.has_staging_drain(&region_id) {
                self.stalling_count.add(1);
                WRITE_STALL_TOTAL.inc();
                self.stalled_requests.push(sender_req);
                self.listener.on_write_stall();
                continue;
            }

            // Checks whether the region exists and is it stalling.
            if let hash_map::Entry::Vacant(e) = region_ctxs.entry(region_id) {
                let Some(region) = self
                    .regions
                    .get_region_or(region_id, &mut sender_req.sender)
                else {
                    // No such region.
                    continue;
                };
                let state = region.state();
                match state.write_admission() {
                    WriteAdmission::Proceed => match new_region_write_ctx(region, lease_now) {
                        Ok(ctx) => {
                            e.insert(ctx);
                        }
                        Err(e) => {
                            sender_req.sender.send(Err(e));
                            continue;
                        }
                    },
                    WriteAdmission::Stall(operation) => {
                        debug!(
                            "Region {} is {:?}, add request to pending writes",
                            region.region_id, state
                        );
                        self.stalled_requests.push(sender_req);
                        self.record_write_stall(region_id, operation);
                        continue;
                    }
                    WriteAdmission::Reject => {
                        // The region is not writable.
                        sender_req.sender.send(
                            RegionStateSnafu {
                                region_id,
                                state,
                                expect: RegionState::Leader(LeaderState::NORMAL),
                            }
                            .fail(),
                        );
                        continue;
                    }
                }
            }

            // Safety: Now we ensure the region exists.
            let region_ctx = region_ctxs.get_mut(&region_id).unwrap();
            let Some(region) = self
                .regions
                .get_region_or(region_id, &mut sender_req.sender)
            else {
                continue;
            };
            if region.state_control().should_reject_writes_in_staging() {
                sender_req
                    .sender
                    .send(RejectWriteInStagingSnafu { region_id }.fail());
                continue;
            }
            if let Err(e) =
                region.check_partition_expr_version(sender_req.request.partition_expr_version)
            {
                sender_req.sender.send(Err(e));
                continue;
            }

            if let Err(e) = check_op_type(
                region_ctx.version().options.append_mode,
                &sender_req.request,
            ) {
                // Do not allow non-put op under append mode.
                sender_req.sender.send(Err(e));

                continue;
            }

            if let Err(e) = sender_req
                .request
                .check_primary_key_encoding(&region_ctx.version().metadata)
            {
                sender_req.sender.send(Err(e));
                continue;
            }
            if let Err(e) = sender_req
                .request
                .check_sparse_time_index(&region_ctx.version().metadata)
            {
                sender_req.sender.send(Err(e));
                continue;
            }
            if region_ctx.version().options.sst_format == Some(FormatType::Narthex)
                && let Err(e) = crate::series_index::samples::check_histogram_rows(
                    &region_ctx.version().metadata,
                    &sender_req.request.rows,
                )
            {
                sender_req.sender.send(Err(e));
                continue;
            }

            // Double check the request schema
            let need_fill_missing_columns =
                if let Some(ref region_metadata) = sender_req.request.region_metadata {
                    region_ctx.version().metadata.schema_version != region_metadata.schema_version
                } else {
                    true
                };
            // Only fill missing columns if primary key is dense encoded.
            if need_fill_missing_columns
                && sender_req.request.primary_key_encoding() == PrimaryKeyEncoding::Dense
                && let Err(e) = sender_req
                    .request
                    .maybe_fill_missing_columns(&region_ctx.version().metadata)
            {
                sender_req.sender.send(Err(e));

                continue;
            }
            // After the last fill, as the time index may come from its default value.
            if let Err(e) = sender_req
                .request
                .check_time_index(&region_ctx.version().metadata)
            {
                sender_req.sender.send(Err(e));
                continue;
            }

            // The write buffer limits count estimated bytes, so a write without rows adds nothing
            // and must not wait in the queue of writes in flight.
            if sender_req.request.rows.rows.is_empty() {
                sender_req.sender.send(Ok(0));
                continue;
            }

            // Collect requests by region.
            bytes.entry(region_id).or_insert((region, 0)).1 += sender_req.request.estimated_size();
            region_ctx.push_mutation(
                sender_req.request.op_type as i32,
                Some(sender_req.request.rows),
                sender_req.request.hint,
                sender_req.sender,
                None,
                sender_req.request.skip_wal,
            );
        }
    }

    /// Processes bulk insert requests.
    fn process_bulk_requests(
        &mut self,
        region_ctxs: &mut HashMap<RegionId, RegionWriteCtx>,
        bytes: &mut HashMap<RegionId, (MitoRegionRef, usize)>,
        requests: &mut Vec<SenderBulkRequest>,
        lease_now: Option<u64>,
    ) {
        let _timer = metrics::REGION_WORKER_HANDLE_WRITE_ELAPSED
            .with_label_values(&["prepare_bulk_request"])
            .start_timer();
        for mut bulk_req in requests.drain(..) {
            let region_id = bulk_req.region_id;
            // If region is waiting for alteration, add requests to pending writes.
            if self.flush_scheduler.has_ddl_waiters(region_id) {
                // Safety: The region has pending ddls.
                self.flush_scheduler.add_bulk_request_to_pending(bulk_req);
                continue;
            }
            if self.stalled_requests.has_staging_drain(&region_id) {
                self.stalling_count.add(1);
                WRITE_STALL_TOTAL.inc();
                self.stalled_requests.push_bulk(bulk_req);
                self.listener.on_write_stall();
                continue;
            }

            // Checks whether the region exists and is it stalling.
            if let hash_map::Entry::Vacant(e) = region_ctxs.entry(region_id) {
                let Some(region) = self.regions.get_region_or(region_id, &mut bulk_req.sender)
                else {
                    continue;
                };
                let state = region.state();
                match state.write_admission() {
                    WriteAdmission::Proceed => match new_region_write_ctx(region, lease_now) {
                        Ok(ctx) => {
                            e.insert(ctx);
                        }
                        Err(e) => {
                            bulk_req.sender.send(Err(e));
                            continue;
                        }
                    },
                    WriteAdmission::Stall(operation) => {
                        debug!(
                            "Region {} is {:?}, add request to pending writes",
                            region.region_id, state
                        );
                        self.stalled_requests.push_bulk(bulk_req);
                        self.record_write_stall(region_id, operation);
                        continue;
                    }
                    WriteAdmission::Reject => {
                        // The region is not writable.
                        bulk_req.sender.send(
                            RegionStateSnafu {
                                region_id,
                                state,
                                expect: RegionState::Leader(LeaderState::NORMAL),
                            }
                            .fail(),
                        );
                        continue;
                    }
                }
            }

            // Safety: Now we ensure the region exists.
            let region_ctx = region_ctxs.get_mut(&region_id).unwrap();
            let Some(region) = self.regions.get_region_or(region_id, &mut bulk_req.sender) else {
                continue;
            };
            if region.state_control().should_reject_writes_in_staging() {
                bulk_req
                    .sender
                    .send(RejectWriteInStagingSnafu { region_id }.fail());
                continue;
            }
            if let Err(e) = region.check_partition_expr_version(bulk_req.partition_expr_version) {
                bulk_req.sender.send(Err(e));
                continue;
            }

            // Double-check the request schema
            let need_fill_missing_columns =
                !bulk_req.region_metadata.is_some_and(|aligned_schema| {
                    aligned_schema.schema_version == region_ctx.version().metadata.schema_version
                });

            // Fill missing columns if needed. The batch is checked again as the region
            // schema may have changed since the request was checked.
            if !need_fill_missing_columns
                && let Err(e) =
                    check_bulk_insert_batch(&region_ctx.version().metadata, &bulk_req.request.batch)
            {
                bulk_req.sender.send(Err(e));
                continue;
            }
            if need_fill_missing_columns {
                let metadata = &region_ctx.version().metadata;
                if let Err(e) = check_bulk_insert_batch(metadata, &bulk_req.request.batch)
                    .and_then(|_| bulk_req.request.fill_missing_columns(metadata))
                {
                    bulk_req.sender.send(Err(e));
                    continue;
                }
            }

            // Checked after the fill, which may add histogram columns from defaults.
            if region_ctx.version().options.sst_format == Some(FormatType::Narthex)
                && let Err(e) =
                    crate::series_index::samples::check_histogram_batch(&bulk_req.request.batch)
            {
                bulk_req.sender.send(Err(e));
                continue;
            }

            // Collect requests by region.
            let size = bulk_req.request.estimated_size();
            if region_ctx.push_bulk(bulk_req.sender, bulk_req.request, None, bulk_req.skip_wal) {
                bytes.entry(region_id).or_insert((region, 0)).1 += size;
            }
        }
    }

    /// Records a row or bulk write stalled by a region operation.
    ///
    /// Staging ends outside the worker. Later writes wait behind this one even if the
    /// region becomes writable before the worker handles
    /// [StagingEnded](crate::request::BackgroundNotify::StagingEnded).
    fn record_write_stall(&mut self, region_id: RegionId, operation: RegionOperation) {
        self.stalling_count.add(1);
        WRITE_STALL_TOTAL.inc();

        if operation == RegionOperation::EndStaging {
            self.stalled_requests.add_staging_drain(region_id);
            self.listener.on_write_stall();
        }
    }

    /// Fails the waiters of writes that the worker applies at or after their region's Leader
    /// deadline. Applying a write waits for its WAL append and its conversion, and a Leader grant
    /// that arrives before that counts. The writes still go to the memtables, as their entries are
    /// in the WAL.
    fn fail_writes_after_lease_expiry(&self, region_ctxs: &mut HashMap<RegionId, RegionWriteCtx>) {
        if !self.node_lease.is_enabled() {
            return;
        }
        let now = self.node_lease.now();
        for (region_id, region_ctx) in region_ctxs.iter_mut() {
            // A Leader grant may have extended the deadline while the write was in flight.
            let expired = region_ctx.lease.as_ref().is_some_and(|(region, deadline)| {
                now >= *deadline && now >= region.state_control().leader_deadline()
            });
            if !expired || region_ctx.is_failed() {
                continue;
            }
            region_ctx.fail_waiters(Arc::new(
                UnacknowledgedWriteSnafu {
                    region_id: *region_id,
                }
                .build(),
            ));
        }
    }

    /// Returns true if the engine needs to reject some write requests.
    pub(crate) fn should_reject_write(&self) -> bool {
        let inflight_bytes = self.inflight_writes.engine_bytes.load(Ordering::Acquire);
        self.write_buffer_manager.memory_usage()
            + self.stalled_requests.estimated_size
            + inflight_bytes
            >= self.config.global_write_buffer_reject_size.as_bytes() as usize
    }

    fn stall_region_write_requests(
        &mut self,
        stalled_region_ids: &HashSet<RegionId>,
        write_requests: &mut Vec<SenderWriteRequest>,
        bulk_requests: &mut Vec<SenderBulkRequest>,
    ) {
        let mut stalled_count = 0;
        let mut stalled_write_requests = write_requests
            .extract_if(.., |req| {
                stalled_region_ids.contains(&req.request.region_id)
            })
            .collect::<Vec<_>>();
        let mut stalled_bulk_requests = bulk_requests
            .extract_if(.., |req| stalled_region_ids.contains(&req.region_id))
            .collect::<Vec<_>>();

        stalled_count += stalled_write_requests.len() + stalled_bulk_requests.len();
        self.stalled_requests
            .append(&mut stalled_write_requests, &mut stalled_bulk_requests);

        if stalled_count > 0 {
            let stalled_count = stalled_count as i64;
            self.stalling_count.add(stalled_count);
            WRITE_STALL_TOTAL.inc_by(stalled_count as u64);
            self.listener.on_write_stall();
        }
    }
}

/// A stalled write was admitted before a later truncate and may still run ahead of it.
pub(super) enum WriteSubmission {
    New,
    Retry { allow_stall: bool },
}

/// Why a worker waits for its writes in flight, as a metric label.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DrainReason {
    /// A request other than a write may change a region's state.
    Request,
    /// The periodical tasks read the regions' last entry ids and memtables.
    Periodical,
    /// Work a region deferred until it had its Leader lease is due.
    DeferredLeaseWork,
    /// The worker stops.
    Stop,
    /// A caller needs its writes answered before it goes on.
    Synchronous,
}

impl DrainReason {
    fn as_str(&self) -> &'static str {
        match self {
            DrainReason::Request => "request",
            DrainReason::Periodical => "periodical",
            DrainReason::DeferredLeaseWork => "deferred_lease_work",
            DrainReason::Stop => "stop",
            DrainReason::Synchronous => "synchronous",
        }
    }
}

/// A write the worker has submitted, with its WAL entries if it has any, and has not written to
/// the memtables yet.
struct InFlightWrite {
    region_ctxs: HashMap<RegionId, RegionWriteCtx>,
    /// `None` if the write has no WAL entry.
    ticket: Option<WalTicket>,
    submitted_at: Instant,
    worker_id: WorkerId,
    charge: Arc<Charge>,
    conversion: Conversion,
    batches: IntGauge,
}

/// Conversion of the rows of a write to columns while it is in flight.
enum Conversion {
    /// No conversion was free for the write yet.
    Undecided,
    /// The conversion has started and the contexts of the write do not have its parts yet.
    Running(JoinHandle<ConvertedParts>),
    /// No conversion starts for the write, or its conversion has finished and the contexts have
    /// their parts.
    Settled,
}

/// Converted mutations of the contexts of a write.
type ConvertedParts = Vec<(RegionId, Vec<ConvertedPart>)>;

impl InFlightWrite {
    /// Starts to convert the rows that [RegionWriteCtx::start_conversion] allows. Returns whether
    /// a conversion started.
    fn start_conversion(&mut self) -> bool {
        self.conversion = Conversion::Settled;
        let conversions = self
            .region_ctxs
            .iter_mut()
            .filter_map(|(region_id, ctx)| Some((*region_id, ctx.start_conversion()?)))
            .collect::<Vec<_>>();
        if conversions.is_empty() {
            return false;
        }
        let charge = self.charge.clone();
        let conversion = common_runtime::spawn_blocking_global(move || {
            // The rows count until the conversion ends, even if the write is dropped before.
            let _charge = charge;
            conversions
                .into_iter()
                .map(|(region_id, convert)| (region_id, convert()))
                .collect()
        });
        self.conversion = Conversion::Running(conversion);
        true
    }

    /// Waits until the write is ready: its conversion has ended, if one has started, and its
    /// append has completed. Returns the result of the append, `None` if it has no WAL entry.
    ///
    /// The caller may drop the future before it completes and call this again.
    async fn wait_ready(&mut self) -> Option<Result<AppendBatchResponse>> {
        if let Conversion::Running(conversion) = &mut self.conversion {
            let parts = conversion.await.unwrap();
            self.conversion = Conversion::Settled;
            for (region_id, parts) in parts {
                // Safety: The conversion has parts of the contexts of this write only.
                let region_ctx = self.region_ctxs.get_mut(&region_id).unwrap();
                region_ctx.finish_conversion(parts);
            }
        }
        match self.ticket.as_mut() {
            None => None,
            Some(ticket) => Some(ticket.as_mut().await),
        }
    }
}

impl Drop for InFlightWrite {
    fn drop(&mut self) {
        // The worker stopped before it applied the write.
        if !self.region_ctxs.is_empty() {
            let e = Arc::new(WorkerStoppedSnafu { id: self.worker_id }.build());
            fail_region_ctxs(e, &mut self.region_ctxs);
        }
        self.batches.dec();
    }
}

/// A write taken from the queue with the result of its append, `None` if it has no WAL entry.
type CompletedWrite = (InFlightWrite, Option<Result<AppendBatchResponse>>);

/// What a write counts toward the write buffer limits until the write and its conversion are
/// dropped. A write is dropped after the memtables take its rows, and the limits read this before
/// the memtable usage, so they may count a row twice for a moment but never miss it.
struct Charge {
    /// The regions the write has requests of, with the estimated size of the requests.
    regions: Vec<(MitoRegionRef, usize)>,
    total: usize,
    engine_bytes: Arc<AtomicUsize>,
}

impl Charge {
    fn new(regions: Vec<(MitoRegionRef, usize)>, engine_bytes: Arc<AtomicUsize>) -> Charge {
        for (region, bytes) in &regions {
            let inflight_bytes = &region.region_stats.inflight_write_bytes;
            inflight_bytes.fetch_add(*bytes, Ordering::Relaxed);
        }
        let total = regions.iter().map(|(_, bytes)| bytes).sum();
        engine_bytes.fetch_add(total, Ordering::Relaxed);
        Charge {
            regions,
            total,
            engine_bytes,
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        for (region, bytes) in &self.regions {
            let inflight_bytes = &region.region_stats.inflight_write_bytes;
            inflight_bytes.fetch_sub(*bytes, Ordering::Release);
        }
        self.engine_bytes.fetch_sub(self.total, Ordering::Release);
    }
}

/// Writes in flight of a worker, in submission order. Only the worker reads and writes them.
pub(crate) struct InFlightWrites {
    queue: VecDeque<InFlightWrite>,
    worker_id: WorkerId,
    /// Estimated size of the writes in flight in all workers of the engine.
    engine_bytes: Arc<AtomicUsize>,
    /// Number of batches in flight.
    batches: IntGauge,
    /// Whether the worker applied a write of a region with stalled requests.
    retry_stalled: bool,
}

impl InFlightWrites {
    pub(crate) fn new(
        worker_id: WorkerId,
        engine_bytes: Arc<AtomicUsize>,
        batches: IntGauge,
    ) -> InFlightWrites {
        InFlightWrites {
            queue: VecDeque::new(),
            worker_id,
            engine_bytes,
            batches,
            retry_stalled: false,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Returns whether the worker applied a write of a region with stalled requests since the
    /// last call.
    pub(crate) fn take_retry_stalled(&mut self) -> bool {
        std::mem::take(&mut self.retry_stalled)
    }

    fn push_back(
        &mut self,
        region_ctxs: HashMap<RegionId, RegionWriteCtx>,
        mut ticket: Option<WalTicket>,
        submitted_at: Instant,
        charge: Charge,
    ) {
        let completed = ticket.as_mut().and_then(|ticket| ticket.now_or_never());
        let conversion = match completed {
            // There is no append to wait for, as for every write in the `enqueued` mode.
            Some(result) => {
                ticket = Some(Box::pin(std::future::ready(result)));
                Conversion::Settled
            }
            None => Conversion::Undecided,
        };
        self.batches.inc();
        self.queue.push_back(InFlightWrite {
            region_ctxs,
            ticket,
            submitted_at,
            worker_id: self.worker_id,
            charge: Arc::new(charge),
            conversion,
            batches: self.batches.clone(),
        });
        self.start_conversions();
    }

    /// Starts to convert the rows of the earliest undecided writes in flight, while fewer than
    /// [MAX_CONVERSIONS] conversions run.
    fn start_conversions(&mut self) {
        let mut num_running = 0;
        // The writes are decided in this order, so every running conversion is in front of the
        // first undecided write and has been counted there.
        for write in &mut self.queue {
            if num_running >= MAX_CONVERSIONS {
                break;
            }
            let is_running = match &write.conversion {
                Conversion::Undecided => write.start_conversion(),
                Conversion::Running(conversion) => !conversion.is_finished(),
                Conversion::Settled => false,
            };
            num_running += usize::from(is_running);
        }
    }

    /// Moves the writes at the front of the queue that are ready to `writes`.
    fn take_ready(&mut self, writes: &mut Vec<CompletedWrite>) {
        while let Some(front) = self.queue.front_mut() {
            let Some(result) = front.wait_ready().now_or_never() else {
                break;
            };
            writes.push((self.queue.pop_front().unwrap(), result));
        }
    }

    /// Waits until the front write is ready, and stays pending while the queue is empty.
    /// The front write stays in the queue.
    pub(crate) async fn wait_front(&mut self) -> Option<Result<AppendBatchResponse>> {
        match self.queue.front_mut() {
            None => std::future::pending().await,
            Some(write) => write.wait_ready().await,
        }
    }
}

/// Splits the requests, in order, into parts. A part takes the requests whose estimated sizes sum
/// to at most `max_bytes`, and at least one request. Returns the parts before the last, which stays
/// in `requests`.
fn split_parts_before_last(
    requests: &mut Vec<SenderWriteRequest>,
    max_bytes: usize,
) -> Vec<Vec<SenderWriteRequest>> {
    let mut part_lens = Vec::new();
    let (mut len, mut bytes) = (0, 0);
    for sender_req in requests.iter() {
        let size = sender_req.request.estimated_size();
        if len > 0 && bytes + size > max_bytes {
            part_lens.push(len);
            (len, bytes) = (0, 0);
        }
        len += 1;
        bytes += size;
    }
    let mut drained = requests.drain(..part_lens.iter().sum::<usize>());
    part_lens
        .into_iter()
        .map(|len| drained.by_ref().take(len).collect())
        .collect()
}

/// Observes the time from the WAL submission of a batch with WAL entries until the worker applies
/// it or the submission fails.
fn observe_write_wal(submitted_at: Instant) {
    WRITE_STAGE_ELAPSED
        .with_label_values(&["write_wal"])
        .observe(submitted_at.elapsed().as_secs_f64());
}

enum Submitted {
    /// The log store refused the batch at submission. All contexts are
    /// consumed and their waiters are notified with the error.
    Failed,
    /// No context has a WAL entry, so nothing was submitted.
    NoWal,
    /// The log store issued a ticket, which completes with the outcome of the
    /// append, possibly a refusal.
    Ticket(WalTicket),
}

/// Submits WAL entries of all region contexts to the WAL in one batch.
async fn submit_wal<S: LogStore>(
    wal: &Wal<S>,
    region_ctxs: &mut HashMap<RegionId, RegionWriteCtx>,
) -> Submitted {
    let mut wal_writer = wal.writer();
    let mut has_wal_entries = false;
    for region_ctx in region_ctxs.values_mut() {
        if region_ctx.skip_wal() {
            // Later writes may be prepared before this one is applied.
            region_ctx.reserve_sequences();
            continue;
        }
        if let Err(e) = region_ctx.add_wal_entry(&mut wal_writer).map_err(Arc::new) {
            region_ctx.set_error(e);
        } else {
            has_wal_entries = true;
        }
    }
    // All-skipped batches should not touch the log store, even with an empty append.
    if !has_wal_entries {
        return Submitted::NoWal;
    }
    match wal_writer.submit_to_wal().await.map_err(Arc::new) {
        Ok(ticket) => Submitted::Ticket(ticket),
        Err(e) => {
            fail_region_ctxs(e, region_ctxs);
            Submitted::Failed
        }
    }
}

/// Updates the next entry id of each region from the outcome of the submitted
/// WAL batch.
///
/// Returns `false` if the batch failed to be written to the WAL. In this case all
/// contexts are consumed and their waiters are notified with the error, so the
/// caller should skip the memtable phase.
fn complete_wal(
    result: Result<AppendBatchResponse>,
    region_ctxs: &mut HashMap<RegionId, RegionWriteCtx>,
) -> bool {
    match result.map_err(Arc::new) {
        Ok(response) => {
            for (region_id, region_ctx) in region_ctxs.iter_mut() {
                if region_ctx.skip_wal() {
                    continue;
                }
                // The entry of a failed region (e.g. failed to build its WAL entry) is
                // not in the batch so the response has no last entry id for it. Its
                // waiters are already notified with the error.
                if region_ctx.is_failed() {
                    continue;
                }

                // Safety: the log store implementation ensures that either the append fails and no
                // response is returned or the last entry ids for each region in the batch do exist.
                let last_entry_id = response.last_entry_ids.get(region_id).unwrap();
                region_ctx.set_next_entry_id(last_entry_id + 1);
            }
            true
        }
        Err(e) => {
            fail_region_ctxs(e, region_ctxs);
            false
        }
    }
}

/// Consumes all contexts and notifies their waiters with the WAL error.
fn fail_region_ctxs(e: Arc<Error>, region_ctxs: &mut HashMap<RegionId, RegionWriteCtx>) {
    for mut region_ctx in std::mem::take(region_ctxs).into_values() {
        region_ctx.set_error(e.clone());
    }
}

/// Send rejected error to all `write_requests`.
fn reject_write_requests(
    write_requests: &mut Vec<SenderWriteRequest>,
    bulk_requests: &mut Vec<SenderBulkRequest>,
) {
    WRITE_REJECT_TOTAL.inc_by(write_requests.len() as u64);

    for req in write_requests.drain(..) {
        req.sender.send(
            RejectWriteSnafu {
                region_id: req.request.region_id,
            }
            .fail(),
        );
    }
    for req in bulk_requests.drain(..) {
        let region_id = req.region_id;
        req.sender.send(RejectWriteSnafu { region_id }.fail());
    }
}

fn reject_region_write_requests(
    rejected_region_ids: &HashSet<RegionId>,
    write_requests: &mut Vec<SenderWriteRequest>,
    bulk_requests: &mut Vec<SenderBulkRequest>,
) {
    let mut rejected_write_requests = write_requests
        .extract_if(.., |req| {
            rejected_region_ids.contains(&req.request.region_id)
        })
        .collect::<Vec<_>>();
    let mut rejected_bulk_requests = bulk_requests
        .extract_if(.., |req| rejected_region_ids.contains(&req.region_id))
        .collect::<Vec<_>>();
    reject_write_requests(&mut rejected_write_requests, &mut rejected_bulk_requests);
}

fn write_region_ids(
    write_requests: &[SenderWriteRequest],
    bulk_requests: &[SenderBulkRequest],
) -> HashSet<RegionId> {
    write_requests
        .iter()
        .map(|req| req.request.region_id)
        .chain(bulk_requests.iter().map(|req| req.region_id))
        .collect()
}

/// Rejects delete request under append mode.
fn check_op_type(append_mode: bool, request: &WriteRequest) -> Result<()> {
    if append_mode {
        ensure!(
            request.op_type == OpType::Put,
            InvalidRequestSnafu {
                region_id: request.region_id,
                reason: "DELETE is not allowed under append mode",
            }
        );
    }

    Ok(())
}

/// Test-only hooks to observe what happens while writes are in flight.
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex, MutexGuard};
    use std::task::{Context, Poll};

    use tokio::sync::oneshot;

    use super::InFlightWrites;
    use crate::region::MitoRegionRef;
    use crate::region::version::VersionControlRef;

    /// A region (by the identity of its version control) whose next round pauses.
    struct Pause {
        id: u64,
        version_control: VersionControlRef,
        paused: oneshot::Sender<usize>,
        resume: oneshot::Receiver<()>,
    }

    /// A region (by the identity of its version control) whose next drain is reported.
    struct Drain {
        id: u64,
        version_control: VersionControlRef,
        started: oneshot::Sender<()>,
    }

    static PAUSES: Mutex<Vec<Pause>> = Mutex::new(Vec::new());
    static DRAINS: Mutex<Vec<Drain>> = Mutex::new(Vec::new());
    static NEXT_HOOK_ID: AtomicU64 = AtomicU64::new(1);

    fn lock<T>(hooks: &Mutex<T>) -> MutexGuard<'_, T> {
        // A panic in one test must not break unrelated ones.
        hooks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Resolves once its hook fires. Dropping it disarms the hook.
    pub(crate) struct ArmedHook<T> {
        id: u64,
        fired: oneshot::Receiver<T>,
    }

    impl<T> Future for ArmedHook<T> {
        type Output = Result<T, oneshot::error::RecvError>;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            Pin::new(&mut self.fired).poll(cx)
        }
    }

    impl<T> Drop for ArmedHook<T> {
        fn drop(&mut self) {
            lock(&PAUSES).retain(|pause| pause.id != self.id);
            lock(&DRAINS).retain(|drain| drain.id != self.id);
        }
    }

    /// Pauses the worker at the end of the next round of writes in its main loop that has a
    /// write request of `region`, whether or not the worker submitted it. Returns a hook
    /// that resolves to the number of batches in flight once the worker pauses, and a sender
    /// that resumes it.
    pub(crate) fn pause_after_round(
        region: &MitoRegionRef,
    ) -> (ArmedHook<usize>, oneshot::Sender<()>) {
        let (paused, fired) = oneshot::channel();
        let (resume_tx, resume) = oneshot::channel();
        let id = NEXT_HOOK_ID.fetch_add(1, Ordering::Relaxed);
        lock(&PAUSES).push(Pause {
            id,
            version_control: region.version_control.clone(),
            paused,
            resume,
        });
        (ArmedHook { id, fired }, resume_tx)
    }

    /// Returns a hook that resolves once the worker of `region` starts to wait for its
    /// writes in flight while one of them writes `region`.
    pub(crate) fn drain_started(region: &MitoRegionRef) -> ArmedHook<()> {
        let (started, fired) = oneshot::channel();
        let id = NEXT_HOOK_ID.fetch_add(1, Ordering::Relaxed);
        lock(&DRAINS).push(Drain {
            id,
            version_control: region.version_control.clone(),
            started,
        });
        ArmedHook { id, fired }
    }

    pub(super) fn signal_drain(writes: &InFlightWrites) {
        let mut drains = lock(&DRAINS);
        let started = drains.extract_if(.., |drain| {
            writes.queue.iter().any(|write| {
                write
                    .region_ctxs
                    .values()
                    .any(|ctx| Arc::ptr_eq(ctx.version_control(), &drain.version_control))
            })
        });
        for drain in started {
            let _ = drain.started.send(());
        }
    }

    pub(super) async fn maybe_pause(regions: &[MitoRegionRef], inflight: usize) {
        let pause = {
            let mut pauses = lock(&PAUSES);
            pauses
                .iter()
                .position(|pause| {
                    regions
                        .iter()
                        .any(|region| Arc::ptr_eq(&region.version_control, &pause.version_control))
                })
                .map(|i| pauses.swap_remove(i))
        };
        // A hook dropped meanwhile must not pause the worker.
        if let Some(pause) = pause
            && pause.paused.send(inflight).is_ok()
        {
            let _ = pause.resume.await;
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::AtomicU64;

    use api::v1::helper::{tag_column_schema, time_index_column_schema};
    use api::v1::value::ValueData;
    use api::v1::{ColumnDataType, Row, Rows};
    use common_error::ext::ErrorExt;
    use common_recordbatch::DfRecordBatch;
    use datatypes::arrow::array::{ArrayRef, StringArray, TimestampMillisecondArray};
    use datatypes::arrow::datatypes::{DataType, Field, Schema};
    use futures::{FutureExt, stream};
    use log_store::error::{
        Error as LogStoreError, IllegalStateSnafu, InvalidProviderSnafu, Result as LogStoreResult,
    };
    use store_api::logstore::entry::{Entry, NaiveEntry};
    use store_api::logstore::provider::Provider;
    use store_api::logstore::{AppendTicket, EntryId, SendableEntryStream};
    use store_api::region_request::AffectedRows;
    use tokio::sync::oneshot;

    use super::*;
    use crate::memtable::bulk::part::BulkPart;
    use crate::region_write_ctx::test_hooks::assert_interrupted;
    use crate::request::OptionOutputTx;
    use crate::test_util::ts_ms_value;
    use crate::test_util::version_util::VersionControlBuilder;

    fn new_bulk_part(num_rows: i64) -> BulkPart {
        let schema = Arc::new(Schema::new(vec![
            Field::new("tag_0", DataType::Utf8, true),
            Field::new(
                "ts",
                DataType::Timestamp(datatypes::arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let tag = Arc::new(StringArray::from_iter_values(
            (0..num_rows).map(|value| value.to_string()),
        )) as ArrayRef;
        let ts = Arc::new(TimestampMillisecondArray::from(
            (0..num_rows).collect::<Vec<_>>(),
        )) as ArrayRef;
        let batch = DfRecordBatch::try_new(schema, vec![tag, ts]).unwrap();

        BulkPart {
            batch,
            max_timestamp: num_rows - 1,
            min_timestamp: 0,
            sequence: 0,
            min_sequence: 0,
            timestamp_index: 1,
            raw_data: None,
        }
    }

    /// A log store that fails to build entries for `failing_region` and fails the
    /// whole batch when `fail_append` is true.
    #[derive(Debug, Default)]
    pub(crate) struct MockLogStore {
        pub(crate) failing_region: Option<RegionId>,
        /// If set, the store returns this limit and assigns each entry the id of its submission.
        pub(crate) max_append_bytes: Option<usize>,
        /// Number of submissions so far.
        pub(crate) submissions: AtomicU64,
        fail_append: bool,
        refuse_submit: bool,
        /// The next submission waits on this receiver first.
        pub(crate) held_submit: std::sync::Mutex<Option<oneshot::Receiver<()>>>,
        /// The next submission returns a ticket that waits on this receiver.
        pub(crate) pending_ticket:
            std::sync::Mutex<Option<oneshot::Receiver<LogStoreResult<AppendBatchResponse>>>>,
        /// The next submission without a `pending_ticket` completes this ticket.
        pub(crate) completed_by_submit: std::sync::Mutex<
            Option<(
                oneshot::Sender<LogStoreResult<AppendBatchResponse>>,
                AppendBatchResponse,
            )>,
        >,
    }

    #[async_trait::async_trait]
    impl LogStore for MockLogStore {
        type Error = LogStoreError;

        fn max_append_bytes(&self) -> Option<usize> {
            self.max_append_bytes
        }

        async fn stop(&self) -> LogStoreResult<()> {
            Ok(())
        }

        async fn append_batch(&self, entries: Vec<Entry>) -> LogStoreResult<AppendBatchResponse> {
            if self.fail_append {
                return IllegalStateSnafu {}.fail();
            }
            let mut last_entry_ids = HashMap::new();
            for entry in &entries {
                let last_entry_id = last_entry_ids.entry(entry.region_id()).or_insert(0);
                *last_entry_id = entry.entry_id().max(*last_entry_id);
            }
            Ok(AppendBatchResponse { last_entry_ids })
        }

        async fn submit_batch(
            &self,
            mut entries: Vec<Entry>,
        ) -> LogStoreResult<AppendTicket<Self::Error>> {
            assert!(!entries.is_empty(), "submitted an empty batch");
            let submission = self.submissions.fetch_add(1, Ordering::Relaxed) + 1;
            if self.max_append_bytes.is_some() {
                for entry in &mut entries {
                    entry.set_entry_id(submission);
                }
            }
            let held = self.held_submit.lock().unwrap().take();
            if let Some(held) = held {
                held.await.unwrap();
            }
            if self.refuse_submit {
                return IllegalStateSnafu {}.fail();
            }
            let pending = self.pending_ticket.lock().unwrap().take();
            if let Some(pending) = pending {
                return Ok(Box::pin(async move { pending.await.unwrap() }));
            }
            if let Some((ticket, response)) = self.completed_by_submit.lock().unwrap().take() {
                ticket.send(Ok(response)).unwrap();
            }
            let result = self.append_batch(entries).await;
            Ok(Box::pin(std::future::ready(result)))
        }

        async fn read(
            &self,
            _provider: &Provider,
            _entry_id: EntryId,
        ) -> LogStoreResult<SendableEntryStream<'static, Entry, Self::Error>> {
            Ok(Box::pin(stream::empty()))
        }

        async fn create_namespace(&self, _ns: &Provider) -> LogStoreResult<()> {
            Ok(())
        }

        async fn delete_namespace(&self, _ns: &Provider) -> LogStoreResult<()> {
            Ok(())
        }

        async fn list_namespaces(&self) -> LogStoreResult<Vec<Provider>> {
            Ok(vec![])
        }

        async fn obsolete(
            &self,
            _provider: &Provider,
            _region_id: RegionId,
            _entry_id: EntryId,
        ) -> LogStoreResult<()> {
            Ok(())
        }

        async fn obsolete_all(
            &self,
            _provider: &Provider,
            _region_id: RegionId,
        ) -> LogStoreResult<()> {
            Ok(())
        }

        fn entry(
            &self,
            data: Vec<u8>,
            entry_id: EntryId,
            region_id: RegionId,
            provider: &Provider,
        ) -> LogStoreResult<Entry> {
            if self.failing_region == Some(region_id) {
                return InvalidProviderSnafu {
                    expected: "raft_engine",
                    actual: "mock",
                }
                .fail();
            }
            Ok(Entry::Naive(NaiveEntry {
                provider: provider.clone(),
                region_id,
                entry_id,
                data,
            }))
        }

        fn latest_entry_id(&self, _provider: &Provider) -> LogStoreResult<EntryId> {
            Ok(0)
        }
    }

    async fn submit_ticket(
        wal: &Wal<MockLogStore>,
        region_ctxs: &mut HashMap<RegionId, RegionWriteCtx>,
    ) -> WalTicket {
        match submit_wal(wal, region_ctxs).await {
            Submitted::Ticket(ticket) => ticket,
            Submitted::Failed => panic!("the batch is refused"),
            Submitted::NoWal => panic!("the batch has no WAL entry"),
        }
    }

    fn new_region_ctx(
        region_id: RegionId,
        skip_wal: bool,
    ) -> (RegionWriteCtx, oneshot::Receiver<Result<AffectedRows>>) {
        let version_control = Arc::new(VersionControlBuilder::new().build());
        new_region_ctx_with_provider(
            region_id,
            &version_control,
            Provider::raft_engine_provider(region_id.as_u64()),
            skip_wal,
        )
    }

    fn new_region_ctx_with_provider(
        region_id: RegionId,
        version_control: &crate::region::version::VersionControlRef,
        provider: Provider,
        skip_wal: bool,
    ) -> (RegionWriteCtx, oneshot::Receiver<Result<AffectedRows>>) {
        let mut ctx = RegionWriteCtx::new(
            region_id,
            version_control,
            provider,
            None,
            WriteSource::Request,
        );
        let (tx, rx) = oneshot::channel();
        ctx.push_mutation(
            OpType::Put as i32,
            Some(Rows {
                schema: vec![
                    time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
                    tag_column_schema("tag_0", ColumnDataType::String),
                ],
                rows: vec![Row {
                    values: vec![
                        ts_ms_value(0),
                        api::v1::Value {
                            value_data: Some(ValueData::StringValue("a".to_string())),
                        },
                    ],
                }],
            }),
            None,
            OptionOutputTx::from(tx),
            None,
            skip_wal,
        );
        (ctx, rx)
    }

    #[tokio::test]
    async fn test_cancelled_submit_cannot_acknowledge_a_write() {
        let id = RegionId::new(1, 1);
        let (release, held) = oneshot::channel();
        let store = Arc::new(MockLogStore {
            held_submit: std::sync::Mutex::new(Some(held)),
            ..Default::default()
        });
        let wal = Wal::new(store.clone());
        let (ctx, row_rx) = new_region_ctx(id, false);
        let vc = ctx.version_control().clone();
        let other = RegionId::new(1, 2);
        let other_vc = Arc::new(VersionControlBuilder::new().build());
        let mut bulk = RegionWriteCtx::new(
            other,
            &other_vc,
            Provider::object_store_provider(other, "wal".into()),
            None,
            WriteSource::Request,
        );
        let (tx, bulk_rx) = oneshot::channel();
        assert!(bulk.push_bulk(OptionOutputTx::from(tx), new_bulk_part(2), None, false));
        let submission = async move {
            let mut contexts = HashMap::from([(id, ctx), (other, bulk)]);
            submit_wal(&wal, &mut contexts).await
        };
        // Poll up to the suspended submit and cancel the owner of both contexts.
        assert!(submission.now_or_never().is_none());
        assert!(store.held_submit.lock().unwrap().is_none());
        assert!(release.send(()).is_err());
        for v in [&vc, &other_vc] {
            assert_eq!(0, v.committed_sequence());
        }
        for result in [row_rx.await.unwrap(), bulk_rx.await.unwrap()] {
            assert_interrupted(result);
        }
    }

    #[tokio::test]
    async fn test_cancelled_install_cannot_acknowledge_a_write() {
        let id = RegionId::new(1, 1);
        let vc = Arc::new(VersionControlBuilder::new().build());
        let mut ctx = RegionWriteCtx::new(
            id,
            &vc,
            Provider::object_store_provider(id, "wal".into()),
            None,
            WriteSource::Request,
        );
        let (tx, rx) = oneshot::channel();
        assert!(ctx.push_bulk(OptionOutputTx::from(tx), new_bulk_part(2), None, false));
        let wal = Wal::new(Arc::new(MockLogStore::default()));
        let mut contexts = HashMap::from([(id, ctx)]);
        let ticket = submit_ticket(&wal, &mut contexts).await;
        assert!(complete_wal(ticket.await, &mut contexts));
        let _barrier =
            crate::region_write_ctx::test_hooks::arm_bulk_install_barrier(id, vc.clone());
        let mut ctx = contexts.remove(&id).unwrap();
        assert!(ctx.write_memtables().now_or_never().is_none());
        drop(ctx);
        assert_eq!(0, vc.committed_sequence());
        assert_interrupted(rx.await.unwrap());
    }

    #[tokio::test]
    async fn test_cancelled_object_wal_submit_does_not_reply_success() {
        use common_base::readable_size::ReadableSize;
        use common_wal::config::object_store::FIXED_DIRECTORY_GENERATION;
        use log_store::ObjectStoreLogStore;
        use object_store::ObjectStore;
        use object_store::services::Memory;

        use crate::engine::object_store_wal_test::{stored_entry_ids, wal_config};

        let mut config = wal_config();
        config.max_batch_bytes = ReadableSize(1);
        let prefix = config.node_prefix(0, FIXED_DIRECTORY_GENERATION);
        let backend = ObjectStore::new(Memory::default()).unwrap();
        let store =
            ObjectStoreLogStore::try_new(backend.clone(), &config, 0, FIXED_DIRECTORY_GENERATION)
                .await
                .unwrap();
        let wal = Wal::new(store.clone());
        store.hold_creates();
        // Submits writes until the store, which cannot upload, makes one wait.
        let mut controls = Vec::new();
        let mut cancelled = None;
        for region_number in 1..=1000 {
            let id = RegionId::new(1, region_number);
            let vc = Arc::new(VersionControlBuilder::new().build());
            let provider = Provider::object_store_provider(id, prefix.clone());
            let (ctx, mut rx) = new_region_ctx_with_provider(id, &vc, provider, false);
            let wal = &wal;
            // Unconstrained, so that only the store can suspend the submission.
            let mut owner = Box::pin(tokio::task::unconstrained(async move {
                let mut contexts = HashMap::from([(id, ctx)]);
                submit_wal(wal, &mut contexts).await
            }));
            match owner.as_mut().now_or_never() {
                Some(Submitted::Ticket(ticket)) => controls.push((id, ticket)),
                Some(_) => panic!("the write of region {id} is not submitted"),
                None => {
                    assert!(matches!(
                        rx.try_recv(),
                        Err(oneshot::error::TryRecvError::Empty)
                    ));
                    drop(owner);
                    cancelled = Some((id, vc, rx.await.unwrap()));
                    break;
                }
            }
        }
        let (id, vc, result) = cancelled.expect("the store never made a submission wait");
        assert!(!controls.is_empty());
        store.release_creates();
        let mut acknowledged = Vec::new();
        for (control, ticket) in controls {
            let response = tokio::time::timeout(Duration::from_secs(5), ticket)
                .await
                .unwrap()
                .unwrap();
            acknowledged.push((control, vec![response.last_entry_ids[&control]]));
        }
        assert_eq!(0, vc.committed_sequence());
        store.stop().await.unwrap();
        drop((wal, store));
        let reopened =
            ObjectStoreLogStore::try_new(backend, &config, 0, FIXED_DIRECTORY_GENERATION)
                .await
                .unwrap();
        let mut recovered = Vec::new();
        for (control, _) in &acknowledged {
            recovered.push((*control, stored_entry_ids(&reopened, *control).await));
        }
        let target = stored_entry_ids(&reopened, id).await;
        reopened.stop().await.unwrap();
        assert_eq!(acknowledged, recovered);
        assert!(target.is_empty());
        assert_interrupted(result);
    }

    #[tokio::test]
    async fn test_request_skip_wal_does_not_append_empty_batch() {
        // Only change the request flag. A failing log store demonstrates that
        // the all-skipped path never submits a batch, including empty ones.
        check_request_skip_wal_does_not_append_empty_batch(false, false).await;
        check_request_skip_wal_does_not_append_empty_batch(false, true).await;
        check_request_skip_wal_does_not_append_empty_batch(true, false).await;
        check_request_skip_wal_does_not_append_empty_batch(true, true).await;
    }

    async fn check_request_skip_wal_does_not_append_empty_batch(skip_wal: bool, bulk: bool) {
        let region_id = RegionId::new(1, 1);
        let wal = Wal::new(Arc::new(MockLogStore {
            fail_append: true,
            ..Default::default()
        }));
        let (ctx, rx) = if bulk {
            let version_control = Arc::new(VersionControlBuilder::new().build());
            let mut ctx = RegionWriteCtx::new(
                region_id,
                &version_control,
                Provider::raft_engine_provider(region_id.as_u64()),
                None,
                WriteSource::Request,
            );
            let (tx, rx) = oneshot::channel();
            assert!(ctx.push_bulk(OptionOutputTx::from(tx), new_bulk_part(1), None, skip_wal));
            (ctx, rx)
        } else {
            new_region_ctx(region_id, skip_wal)
        };
        let version_control = ctx.version_control().clone();
        let mut contexts = HashMap::from([(region_id, ctx)]);
        match submit_wal(&wal, &mut contexts).await {
            Submitted::NoWal => assert!(skip_wal),
            Submitted::Ticket(ticket) => {
                assert!(!skip_wal);
                assert!(!complete_wal(ticket.await, &mut contexts));
                assert!(contexts.is_empty());
            }
            Submitted::Failed => panic!("the batch is refused"),
        }
        if skip_wal {
            let ctx = contexts.get_mut(&region_id).unwrap();
            assert_eq!(ctx.next_entry_id(), 1);
            ctx.write_memtables().await;
            assert_eq!(version_control.committed_sequence(), 1);
            assert_eq!(version_control.current().last_entry_id, 0);
        }
        drop(contexts);
        assert_eq!(rx.await.unwrap().is_ok(), skip_wal);
    }

    #[tokio::test]
    async fn test_write_wal_skips_region_failed_to_build_entry() {
        let failing_region = RegionId::new(1, 1);
        let ok_region = RegionId::new(1, 2);
        let wal = Wal::new(Arc::new(MockLogStore {
            failing_region: Some(failing_region),
            ..Default::default()
        }));

        let mut region_ctxs = HashMap::new();
        let (ctx, failing_rx) = new_region_ctx(failing_region, false);
        let failing_committed_sequence = ctx.version_control().committed_sequence();
        region_ctxs.insert(failing_region, ctx);
        let (ctx, ok_rx) = new_region_ctx(ok_region, false);
        let ok_committed_sequence = ctx.version_control().committed_sequence();
        region_ctxs.insert(ok_region, ctx);
        let entry_id = region_ctxs[&ok_region].next_entry_id();

        // The failed region must not fail the batch.
        let ticket = submit_ticket(&wal, &mut region_ctxs).await;
        assert!(complete_wal(ticket.await, &mut region_ctxs));

        assert!(region_ctxs[&failing_region].is_failed());
        assert!(!region_ctxs[&ok_region].is_failed());
        assert_eq!(entry_id + 1, region_ctxs[&ok_region].next_entry_id());
        assert_eq!(
            region_ctxs[&failing_region]
                .version_control()
                .current()
                .last_sequence,
            1
        );

        for region_ctx in region_ctxs.values_mut() {
            region_ctx.write_memtables().await;
        }

        assert_eq!(
            failing_committed_sequence,
            region_ctxs[&failing_region]
                .version_control()
                .committed_sequence()
        );
        assert_eq!(
            ok_committed_sequence + 1,
            region_ctxs[&ok_region]
                .version_control()
                .committed_sequence()
        );

        drop(region_ctxs);
        check_build_entry_error(failing_rx, failing_region).await;
        assert_eq!(1, ok_rx.await.unwrap().unwrap());
    }

    #[tokio::test]
    async fn test_bulk_write_sequence_not_committed_before_install_worker_level() {
        check_bulk_write_sequence_not_committed_before_install_worker_level(false).await;
        check_bulk_write_sequence_not_committed_before_install_worker_level(true).await;
    }

    async fn check_bulk_write_sequence_not_committed_before_install_worker_level(skip_wal: bool) {
        let region_id = RegionId::new(1, 1);
        let version_control = Arc::new(VersionControlBuilder::new().build());
        version_control.update_last_sequence(2);

        let mut region_ctxs = HashMap::new();
        let mut ctx = RegionWriteCtx::new(
            region_id,
            &version_control,
            Provider::raft_engine_provider(region_id.as_u64()),
            None,
            WriteSource::Request,
        );
        let (tx, rx) = oneshot::channel();
        assert!(ctx.push_bulk(OptionOutputTx::from(tx), new_bulk_part(3), None, skip_wal));
        region_ctxs.insert(region_id, ctx);

        let wal = Wal::new(Arc::new(MockLogStore::default()));
        if skip_wal {
            assert!(matches!(
                submit_wal(&wal, &mut region_ctxs).await,
                Submitted::NoWal
            ));
        } else {
            let ticket = submit_ticket(&wal, &mut region_ctxs).await;
            assert!(complete_wal(ticket.await, &mut region_ctxs));
        }
        assert!(!region_ctxs[&region_id].is_failed());

        let mut barrier = crate::region_write_ctx::test_hooks::arm_bulk_install_barrier(
            region_id,
            version_control.clone(),
        );

        let write_handle = tokio::spawn(async move {
            let mut region_ctx = region_ctxs.remove(&region_id).unwrap();
            region_ctx.write_memtables().await;
        });

        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            barrier.wait_until_reached(),
        )
        .await
        .expect("bulk write never reached the install barrier");

        assert_eq!(version_control.current().last_sequence, 5);
        assert_eq!(version_control.current().last_entry_id, 0);

        assert_eq!(
            0,
            version_control.committed_sequence(),
            "committed sequence leaked before the bulk part was installed"
        );

        barrier.release();
        write_handle.await.expect("bulk write should complete");
        assert_eq!(
            5,
            version_control.committed_sequence(),
            "committed sequence must cover the installed bulk rows"
        );

        let current = version_control.current();
        assert_eq!(current.last_sequence, 5);
        assert_eq!(current.last_entry_id, u64::from(!skip_wal));
        assert_eq!(3, rx.await.unwrap().unwrap());
    }

    #[tokio::test]
    async fn test_write_wal_all_regions_failed_to_build_entries() {
        let failing_region = RegionId::new(1, 1);
        let wal = Wal::new(Arc::new(MockLogStore {
            failing_region: Some(failing_region),
            ..Default::default()
        }));

        let mut region_ctxs = HashMap::new();
        let (ctx, rx) = new_region_ctx(failing_region, false);
        region_ctxs.insert(failing_region, ctx);

        // Nothing is submitted, the failed region must not panic the worker.
        assert!(matches!(
            submit_wal(&wal, &mut region_ctxs).await,
            Submitted::NoWal
        ));

        assert!(region_ctxs[&failing_region].is_failed());
        drop(region_ctxs);
        check_build_entry_error(rx, failing_region).await;
    }

    #[tokio::test]
    async fn test_write_wal_append_batch_failure() {
        let region_id = RegionId::new(1, 1);
        let wal = Wal::new(Arc::new(MockLogStore {
            fail_append: true,
            ..Default::default()
        }));

        let mut region_ctxs = HashMap::new();
        let (ctx, rx) = new_region_ctx(region_id, false);
        let version_control = ctx.version_control().clone();
        region_ctxs.insert(region_id, ctx);
        // A region without a WAL entry shares the outcome of the batch.
        let skip_wal_region = RegionId::new(1, 2);
        let (ctx, skip_wal_rx) = new_region_ctx(skip_wal_region, true);
        let skip_wal_version = ctx.version_control().clone();
        region_ctxs.insert(skip_wal_region, ctx);

        let ticket = submit_ticket(&wal, &mut region_ctxs).await;
        assert!(!complete_wal(ticket.await, &mut region_ctxs));
        check_wal_failure(region_ctxs, rx, version_control).await;
        check_wal_error(skip_wal_rx).await;
        assert_eq!(0, skip_wal_version.committed_sequence());
    }

    #[tokio::test]
    async fn test_write_wal_submit_failure() {
        let region_id = RegionId::new(1, 1);
        let wal = Wal::new(Arc::new(MockLogStore {
            refuse_submit: true,
            ..Default::default()
        }));

        let mut region_ctxs = HashMap::new();
        let (ctx, rx) = new_region_ctx(region_id, false);
        let version_control = ctx.version_control().clone();
        region_ctxs.insert(region_id, ctx);
        // A region without a WAL entry shares the outcome of the batch.
        let skip_wal_region = RegionId::new(1, 2);
        let (ctx, skip_wal_rx) = new_region_ctx(skip_wal_region, true);
        let skip_wal_version = ctx.version_control().clone();
        region_ctxs.insert(skip_wal_region, ctx);

        assert!(matches!(
            submit_wal(&wal, &mut region_ctxs).await,
            Submitted::Failed
        ));
        check_wal_failure(region_ctxs, rx, version_control).await;
        check_wal_error(skip_wal_rx).await;
        assert_eq!(0, skip_wal_version.committed_sequence());
    }

    #[tokio::test]
    async fn test_write_wal_pending_ticket_failure() {
        let region_id = RegionId::new(1, 1);
        let (ticket_tx, ticket_rx) = oneshot::channel();
        let wal = Wal::new(Arc::new(MockLogStore {
            pending_ticket: std::sync::Mutex::new(Some(ticket_rx)),
            ..Default::default()
        }));

        let mut region_ctxs = HashMap::new();
        let (ctx, mut rx) = new_region_ctx(region_id, false);
        let version_control = ctx.version_control().clone();
        region_ctxs.insert(region_id, ctx);

        // Submitting does not wait for the ticket.
        let mut ticket = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            submit_ticket(&wal, &mut region_ctxs),
        )
        .await
        .unwrap();
        // The submitted batch keeps its waiters until the ticket completes.
        assert!((&mut ticket).now_or_never().is_none());
        assert!(rx.try_recv().is_err());
        assert_eq!(1, region_ctxs.len());

        ticket_tx.send(IllegalStateSnafu {}.fail()).unwrap();
        assert!(!complete_wal(ticket.await, &mut region_ctxs));
        check_wal_failure(region_ctxs, rx, version_control).await;
    }

    /// Dropping writes in flight unapplied, as a stopped worker does, fails their waiters.
    #[test]
    fn test_dropped_inflight_writes_fail_waiters() {
        let batches = IntGauge::new("test_inflight_batches", "test").unwrap();
        let engine_bytes = Arc::new(AtomicUsize::new(0));
        let mut writes = InFlightWrites::new(7, engine_bytes.clone(), batches.clone());
        let region_id = RegionId::new(1, 1);
        let (ctx, mut rx) = new_region_ctx(region_id, false);
        let charge = Charge::new(Vec::new(), engine_bytes);
        writes.push_back(
            HashMap::from([(region_id, ctx)]),
            None,
            Instant::now(),
            charge,
        );
        assert_eq!(1, batches.get());

        drop(writes);
        let error = rx.try_recv().unwrap().unwrap_err();
        let Error::WriteGroup { source, .. } = &error else {
            panic!("unexpected error: {error:?}");
        };
        assert!(
            matches!(source.as_ref(), Error::WorkerStopped { id: 7, .. }),
            "unexpected error: {source:?}"
        );
        assert_eq!(0, batches.get());
    }

    async fn check_build_entry_error(
        rx: oneshot::Receiver<Result<AffectedRows>>,
        failing_region: RegionId,
    ) {
        let error = rx.await.unwrap().unwrap_err();
        let Error::WriteGroup { source, .. } = &error else {
            panic!("unexpected error: {error:?}");
        };
        assert!(
            matches!(
                source.as_ref(),
                Error::BuildEntry { region_id, .. } if *region_id == failing_region
            ),
            "unexpected error: {source:?}"
        );
    }

    /// The rows of a conversion that outlives its write still count toward the write buffer.
    #[tokio::test]
    async fn test_dropped_write_counts_until_its_conversion_ends() {
        let engine_bytes = Arc::new(AtomicUsize::new(0));
        let batches = IntGauge::new("test_converting_batches", "test").unwrap();
        let mut writes = InFlightWrites::new(7, engine_bytes.clone(), batches);
        let region_id = RegionId::new(1, 1);
        let version_control = Arc::new(VersionControlBuilder::new().build());
        let mut barrier = crate::region_write_ctx::test_hooks::arm_conversion_barrier(
            region_id,
            version_control.clone(),
        );
        let provider = Provider::object_store_provider(region_id, "wal".to_string());
        let (ctx, mut rx) =
            new_region_ctx_with_provider(region_id, &version_control, provider, false);
        let mut charge = Charge::new(Vec::new(), engine_bytes.clone());
        charge.total = 100;
        engine_bytes.store(100, Ordering::Relaxed);
        let ctxs = HashMap::from([(region_id, ctx)]);
        let ticket: WalTicket = Box::pin(std::future::pending());
        writes.push_back(ctxs, Some(ticket), Instant::now(), charge);
        tokio::time::timeout(Duration::from_secs(10), barrier.wait_until_reached())
            .await
            .expect("no conversion started");

        drop(writes);
        assert!(rx.try_recv().unwrap().is_err());
        assert_eq!(100, engine_bytes.load(Ordering::Relaxed));
        barrier.release();
        tokio::time::timeout(Duration::from_secs(10), async {
            while engine_bytes.load(Ordering::Relaxed) != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }

    /// Free conversions go to the earliest writes that have rows to convert, also if their append
    /// has completed since their submission. Such a write is not ready before its conversion ends.
    #[tokio::test]
    async fn test_completed_append_starts_a_conversion() {
        let engine_bytes = Arc::new(AtomicUsize::new(0));
        let batches = IntGauge::new("test_undecided_batches", "test").unwrap();
        let mut writes = InFlightWrites::new(7, engine_bytes.clone(), batches);
        let [converting, completed, waiting] = [1, 2, 3].map(|number| RegionId::new(1, number));
        let version_control = Arc::new(VersionControlBuilder::new().build());
        let [mut converting_barrier, mut completed_barrier] =
            [converting, completed].map(|region_id| {
                crate::region_write_ctx::test_hooks::arm_conversion_barrier(
                    region_id,
                    version_control.clone(),
                )
            });
        let mut tickets = Vec::new();
        for region_id in [converting; MAX_CONVERSIONS]
            .into_iter()
            .chain([completed, waiting, waiting, waiting])
        {
            // The last write but one has nothing to convert.
            let provider = if tickets.len() == MAX_CONVERSIONS + 2 {
                Provider::raft_engine_provider(region_id.as_u64())
            } else {
                Provider::object_store_provider(region_id, "wal".to_string())
            };
            let (ctx, _) =
                new_region_ctx_with_provider(region_id, &version_control, provider, false);
            let (ticket, pending) = oneshot::channel();
            if tickets.len() == MAX_CONVERSIONS + 3 {
                // The append of the last write completes before its submission returns.
                assert!(ticket.send(Ok(AppendBatchResponse::default())).is_ok());
            } else {
                tickets.push(ticket);
            }
            writes.push_back(
                HashMap::from([(region_id, ctx)]),
                Some(Box::pin(async move { pending.await.unwrap() })),
                Instant::now(),
                Charge::new(Vec::new(), engine_bytes.clone()),
            );
        }

        let states = |writes: &InFlightWrites| {
            let state = |write: &InFlightWrite| match write.conversion {
                Conversion::Undecided => 'u',
                Conversion::Running(_) => 'r',
                Conversion::Settled => 's',
            };
            writes.queue.iter().map(state).collect::<String>()
        };
        for ticket in tickets.drain(..=MAX_CONVERSIONS) {
            assert!(ticket.send(Ok(AppendBatchResponse::default())).is_ok());
        }
        writes.start_conversions();
        assert_eq!("rrrruuus", states(&writes));

        converting_barrier.release();
        wait_conversions(&writes, MAX_CONVERSIONS).await;
        writes.start_conversions();
        assert_eq!("rrrrrrss", states(&writes));
        tokio::time::timeout(
            Duration::from_secs(10),
            completed_barrier.wait_until_reached(),
        )
        .await
        .expect("no conversion started");
        let mut ready = Vec::new();
        writes.take_ready(&mut ready);
        assert_eq!(MAX_CONVERSIONS, ready.len());

        completed_barrier.release();
        wait_conversions(&writes, 1).await;
        writes.take_ready(&mut ready);
        assert_eq!(MAX_CONVERSIONS + 1, ready.len());

        for ticket in tickets {
            assert!(ticket.send(Ok(AppendBatchResponse::default())).is_ok());
        }
        while !writes.is_empty() {
            let result = tokio::time::timeout(Duration::from_secs(10), writes.wait_front())
                .await
                .unwrap();
            ready.push((writes.queue.pop_front().unwrap(), result));
        }
        assert!(
            ready
                .iter()
                .all(|(_, result)| matches!(result, Some(Ok(_))))
        );
    }

    /// Waits until the conversions of the first `n` writes have ended.
    async fn wait_conversions(writes: &InFlightWrites, n: usize) {
        let is_finished = |write: &InFlightWrite| matches!(&write.conversion, Conversion::Running(conversion) if conversion.is_finished());
        tokio::time::timeout(Duration::from_secs(10), async {
            while !writes.queue.iter().take(n).all(is_finished) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }

    async fn check_wal_failure(
        region_ctxs: HashMap<RegionId, RegionWriteCtx>,
        rx: oneshot::Receiver<Result<AffectedRows>>,
        version_control: crate::region::version::VersionControlRef,
    ) {
        // All contexts are consumed and waiters are notified with the error
        // of the log store.
        assert!(region_ctxs.is_empty());
        check_wal_error(rx).await;
        let current = version_control.current();
        assert_eq!(current.last_sequence, 1);
        assert_eq!(current.committed_sequence, 0);
        assert_eq!(current.last_entry_id, 0);
        assert_eq!(current.version.flushed_sequence, 0);
        assert_eq!(current.version.flushed_entry_id, 0);
    }

    /// Checks that the waiter gets the error of the log store.
    async fn check_wal_error(rx: oneshot::Receiver<Result<AffectedRows>>) {
        let error = rx.await.unwrap().unwrap_err();
        let crate::error::Error::WriteGroup { source, .. } = &error else {
            panic!("unexpected error: {error:?}");
        };
        let crate::error::Error::WriteWal { source, .. } = source.as_ref() else {
            panic!("unexpected error: {source:?}");
        };
        assert!(
            matches!(
                source.as_any().downcast_ref::<LogStoreError>(),
                Some(LogStoreError::IllegalState { .. })
            ),
            "unexpected error: {source:?}"
        );
    }
}
