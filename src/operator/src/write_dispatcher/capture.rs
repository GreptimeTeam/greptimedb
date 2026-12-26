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

//! First-round capture for the write retry queue.
//!
//! Capture sends every peer batch exactly once, before any retry decision, and
//! records one [`FirstRoundEntry`] per original region attempt. It never
//! consults the legacy `write_retry` setting and never retries, so the report
//! always describes the first round.
//!
//! # Memory
//!
//! The `Datanode` RPC takes one `RegionRequest`, so a multi-attempt peer batch
//! necessarily owns a merged copy of its entries' payloads. A single-attempt
//! batch shares the attempt's request instead. The transient peak is therefore
//! bounded by twice the first-round payload: each attempt appears in exactly
//! one batch, and only multi-attempt batches add a merged copy. Once classified,
//! applied, terminal, and unadmittable entries release their payload; only
//! entries that can still become replay candidates retain a request. This
//! transient is not covered by the write queue's `MemoryLedger`, which accounts
//! only for admitted records and their retained request charge.

use std::collections::HashMap;
use std::sync::Arc;

use api::region::{BatchRegionResponse, RegionResponse};
use api::v1::region::{DeleteRequests, InsertRequests, RegionRequest, region_request::Body};
use common_error::ext::{BoxedError, ErrorExt, RetryHint, SubmissionDisposition};
use common_meta::error::{BatchRequestSnafu, Error, ExternalSnafu, Result, UnexpectedSnafu};
use common_meta::peer::{Peer, PeerRef};
use futures::future;
use session::write_progress::WriteProgress;
use snafu::{IntoError, ResultExt};
use store_api::storage::RegionId;

use super::{WriteAttribution, WriteDispatcher, get_peer, resolve_peers, split_request};
use crate::write_queue::FirstRoundOutcome as QueueOutcome;
use crate::write_request::{write_region_id, write_row_count};

/// One original region attempt and its first-round outcome.
///
/// Entries are ordered by [`ordinal`](Self::ordinal), which is assigned before
/// peer grouping. `peer_batch_slot` is the position of the attempt inside the
/// single peer batch that carried it.
#[derive(Debug)]
pub(crate) struct FirstRoundEntry {
    /// The ordinal of the original region attempt within the call.
    ordinal: u32,
    /// The region targeted by the attempt.
    region_id: RegionId,
    /// The peer that received the attempt.
    peer: Peer,
    /// The slot of the attempt within its peer batch.
    peer_batch_slot: u32,
    /// The immutable first-round outcome.
    outcome: FirstRoundOutcome,
    /// Transport evidence about whether the attempt was submitted.
    ///
    /// An applied attempt was submitted, so it carries
    /// [`SubmissionDisposition::PotentiallySubmitted`]; `NotSubmitted` is only
    /// produced from typed transport evidence.
    disposition: SubmissionDisposition,
    /// Row ownership retained for replay acknowledgement.
    attribution: WriteAttribution,
    /// The single-region request as submitted for this attempt.
    ///
    /// Only entries that may still become replay candidates (`Retryable` or
    /// `Unknown`) retain it; applied, terminal, and unadmittable entries release
    /// the payload once the first round is classified. Read it through
    /// [`Self::request`] or take ownership with [`Self::take_request`].
    request: Option<Arc<RegionRequest>>,
}

impl FirstRoundEntry {
    /// The ordinal of the original region attempt within the call.
    pub(crate) fn ordinal(&self) -> u32 {
        self.ordinal
    }

    /// The region targeted by the attempt.
    pub(crate) fn region_id(&self) -> RegionId {
        self.region_id
    }

    /// The peer that received the attempt.
    pub(crate) fn peer(&self) -> &Peer {
        &self.peer
    }

    /// The slot of the attempt within its peer batch.
    pub(crate) fn peer_batch_slot(&self) -> u32 {
        self.peer_batch_slot
    }

    /// The immutable first-round outcome.
    pub(crate) fn outcome(&self) -> FirstRoundOutcome {
        self.outcome
    }

    /// Transport evidence about whether the attempt was submitted.
    pub(crate) fn disposition(&self) -> SubmissionDisposition {
        self.disposition
    }

    /// Row ownership retained for replay acknowledgement.
    pub(crate) fn attribution(&self) -> &WriteAttribution {
        &self.attribution
    }

    /// Returns the retained single-region request, if this entry may still
    /// become a replay candidate.
    pub(crate) fn request(&self) -> Option<&RegionRequest> {
        self.request.as_deref()
    }

    /// Moves the retained request out of this entry.
    ///
    /// Returns `None` when the entry retains no request: an applied, terminal,
    /// or unadmittable entry can never become a replay candidate. When the
    /// `Arc` is still shared, the payload is cloned instead of panicking; right
    /// after [`WriteDispatcher::execute_first_round`] the allocation is unique,
    /// so the common path transfers ownership without copying.
    pub(crate) fn take_request(&mut self) -> Option<RegionRequest> {
        self.request
            .take()
            .map(|request| match Arc::try_unwrap(request) {
                Ok(request) => request,
                Err(shared) => (*shared).clone(),
            })
    }

    /// Maps the captured first-round facts to the write queue's first-round
    /// outcome.
    ///
    /// This is a pure fact mapping, not a queue-admission or replay-eligibility
    /// decision. It does not choose retry ownership or construct a record, and
    /// it never rewrites the recorded retry hint.
    ///
    /// The mapping reports [`QueueOutcome::RetryableFailure`](crate::write_queue::FirstRoundOutcome::RetryableFailure)
    /// for an observed retryable failure,
    /// [`QueueOutcome::NotSubmitted`](crate::write_queue::FirstRoundOutcome::NotSubmitted)
    /// for typed not-submitted evidence, and
    /// [`QueueOutcome::Unknown`](crate::write_queue::FirstRoundOutcome::Unknown)
    /// for an unconfirmed retryable failure. Applied, terminal, and unadmittable
    /// entries yield `None`. Callers must still check the recorded retry hint
    /// and replay budget before admitting a request.
    ///
    /// Not-submitted evidence is kept independent of the retry hint: a typed
    /// `NotSubmitted` attempt is mapped even when its hint is non-retryable.
    pub(crate) fn queue_disposition(&self) -> Option<QueueOutcome> {
        match self.outcome {
            FirstRoundOutcome::Applied { .. }
            | FirstRoundOutcome::Terminal { .. }
            | FirstRoundOutcome::Unadmittable { .. } => None,
            FirstRoundOutcome::Retryable { hint } | FirstRoundOutcome::Unknown { hint } => {
                if self.disposition == SubmissionDisposition::NotSubmitted {
                    Some(QueueOutcome::NotSubmitted)
                } else if !hint.is_retryable() {
                    None
                } else if matches!(self.outcome, FirstRoundOutcome::Retryable { .. }) {
                    Some(QueueOutcome::RetryableFailure)
                } else {
                    Some(QueueOutcome::Unknown)
                }
            }
        }
    }
}

/// The first-round outcome of one region attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FirstRoundOutcome {
    /// The server acknowledged the write.
    Applied {
        /// Rows acknowledged for this attempt.
        affected_rows: usize,
    },
    /// The server identified this attempt as a retryable failure.
    Retryable {
        /// The retry hint observed during the first round.
        hint: RetryHint,
    },
    /// The first round did not confirm a per-entry applied or terminal result
    /// for this attempt. This includes whole-peer-RPC failures and single-entry
    /// failures collapsed by the transport, including failures whose typed
    /// transport evidence reports the attempt as not submitted; a
    /// [`SubmissionDisposition::NotSubmitted`] entry still retains its request
    /// and records that evidence in its disposition.
    Unknown {
        /// The retry hint observed during the first round.
        hint: RetryHint,
    },
    /// The attempt failed with a non-retryable error.
    Terminal {
        /// The retry hint observed during the first round.
        hint: RetryHint,
    },
    /// The attempt cannot become a replay candidate because its provenance or
    /// acknowledgement is missing or ambiguous.
    Unadmittable {
        /// A stable description of why the attempt is not admissible.
        reason: &'static str,
    },
}

/// The complete first-round report for one call.
#[derive(Debug)]
pub(crate) struct FirstRoundReport {
    /// One entry per original region attempt, in ordinal order.
    entries: Vec<FirstRoundEntry>,
}

impl FirstRoundReport {
    /// Returns one entry per original region attempt, in ordinal order.
    pub(crate) fn entries(&self) -> &[FirstRoundEntry] {
        &self.entries
    }

    /// Consumes the report and returns its entries in ordinal order.
    pub(crate) fn into_entries(self) -> Vec<FirstRoundEntry> {
        self.entries
    }
}

/// The aggregated first-round result and its per-Region report.
#[derive(Debug)]
pub(crate) struct CapturedFirstRound {
    /// The first-round write result, before any retry.
    pub result: Result<RegionResponse>,
    /// The complete per-Region report.
    pub report: FirstRoundReport,
}

/// One original region attempt with its stable first-round provenance.
///
/// Ordinal, Region, peer, peer-batch slot, attribution and the original
/// single-region request are fixed during preparation and never recomputed.
#[derive(Debug)]
pub(crate) struct PreparedAttempt {
    ordinal: u32,
    region_id: RegionId,
    peer: PeerRef,
    peer_batch_slot: u32,
    attribution: WriteAttribution,
    request: Arc<RegionRequest>,
}

impl PreparedAttempt {
    /// The ordinal of the original region attempt within the call.
    pub(crate) fn ordinal(&self) -> u32 {
        self.ordinal
    }

    /// The region targeted by the attempt.
    pub(crate) fn region_id(&self) -> RegionId {
        self.region_id
    }

    /// The peer that will receive the attempt.
    pub(crate) fn peer(&self) -> &Peer {
        self.peer.as_ref()
    }

    /// The slot of the attempt within its peer batch.
    pub(crate) fn peer_batch_slot(&self) -> u32 {
        self.peer_batch_slot
    }

    /// Row ownership retained for replay acknowledgement.
    pub(crate) fn attribution(&self) -> &WriteAttribution {
        &self.attribution
    }

    /// The original single-region request.
    pub(crate) fn request(&self) -> &RegionRequest {
        &self.request
    }
}

/// One peer batch to send, with the attempt indices it carries in payload order.
#[derive(Debug)]
struct CaptureBatch {
    peer: PeerRef,
    /// A single-attempt batch shares the attempt's request allocation; a
    /// multi-attempt batch owns the merged payload.
    request: Arc<RegionRequest>,
    /// Indices into the attempts vector; the position in this vector is the
    /// peer batch slot.
    attempts: Vec<usize>,
}

/// A first round that has been split and peer-grouped but not sent.
///
/// Preparation assigns every original region attempt a stable ordinal, retains
/// its exact request and provenance, and sends no write RPC. Execution consumes
/// this value and never re-splits requests, recomputes ordinals, or re-derives
/// peers or batch slots.
#[derive(Debug)]
pub(crate) struct PreparedFirstRound {
    attempts: Vec<PreparedAttempt>,
    batches: Vec<CaptureBatch>,
    progress: Option<Arc<WriteProgress>>,
}

impl PreparedFirstRound {
    /// Returns every prepared attempt in ordinal order.
    pub(crate) fn attempts(&self) -> &[PreparedAttempt] {
        &self.attempts
    }
}

impl WriteDispatcher {
    /// Prepares a first round without sending any write RPC.
    ///
    /// Splits the requests, assigns each original region attempt a stable
    /// ordinal before peer grouping, resolves peers, and groups attempts into
    /// peer batches. The returned [`PreparedFirstRound`] retains the exact
    /// mapping from every attempt to its Region, peer, peer-batch slot,
    /// attribution, and original single-region request.
    pub(crate) async fn prepare_first_round(
        &self,
        requests: Vec<RegionRequest>,
        progress: Option<Arc<WriteProgress>>,
    ) -> Result<PreparedFirstRound> {
        let envelopes = requests
            .into_iter()
            .map(|request| {
                let header = request.header.clone();
                (header, split_request(request))
            })
            .collect::<Vec<_>>();
        let regions = envelopes
            .iter()
            .flat_map(|(_, requests)| requests)
            .map(write_region_id)
            .collect::<Result<Vec<_>>>()?;
        let peers = resolve_peers(&self.partition_manager, &regions)
            .await
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;

        let mut attempts = Vec::with_capacity(regions.len());
        let mut grouped = Vec::with_capacity(envelopes.len());
        for (header, requests) in envelopes {
            let mut indices = Vec::with_capacity(requests.len());
            for mut request in requests {
                let region_id = write_region_id(&request)?;
                let peer = get_peer(&peers, region_id)?;
                if is_row_write(&request) {
                    api::region::set_accept_partial_result(request.header.get_or_insert_default());
                }
                let ordinal = u32::try_from(attempts.len()).map_err(|_| {
                    UnexpectedSnafu {
                        err_msg: "too many region attempts to capture",
                    }
                    .build()
                })?;
                indices.push(attempts.len());
                attempts.push(PreparedAttempt {
                    ordinal,
                    region_id,
                    peer,
                    peer_batch_slot: 0,
                    attribution: capture_attribution(&request, progress.clone()),
                    request: Arc::new(request),
                });
            }
            grouped.push((header, indices));
        }

        let mut batches = Vec::new();
        // Preserve each original envelope and peer batching, as legacy prepare does.
        for (header, indices) in grouped {
            let mut by_peer: HashMap<PeerRef, Vec<usize>> = HashMap::new();
            for index in indices {
                let slots = by_peer
                    .entry(Arc::clone(&attempts[index].peer))
                    .or_default();
                let slot = u32::try_from(slots.len()).map_err(|_| {
                    UnexpectedSnafu {
                        err_msg: "too many attempts in one peer batch to capture",
                    }
                    .build()
                })?;
                attempts[index].peer_batch_slot = slot;
                slots.push(index);
            }
            for (peer, indices) in by_peer {
                let request = match indices.as_slice() {
                    // A single-attempt batch shares the attempt's retained
                    // allocation instead of copying the payload into a merged
                    // request.
                    [index] => Arc::clone(&attempts[*index].request),
                    _ => {
                        let mut header = header.clone();
                        let body = merge_capture_body(&attempts, &indices)?;
                        if matches!(&body, Some(Body::Inserts(_) | Body::Deletes(_))) {
                            api::region::set_accept_partial_result(header.get_or_insert_default());
                        }
                        Arc::new(RegionRequest { header, body })
                    }
                };
                batches.push(CaptureBatch {
                    peer,
                    request,
                    attempts: indices,
                });
            }
        }
        // The send order does not affect provenance, but it does decide which
        // response metadata becomes the aggregated one. Order the batches by
        // their lowest ordinal so aggregation is deterministic.
        batches.sort_by_key(|batch| {
            batch
                .attempts
                .iter()
                .map(|index| attempts[*index].ordinal)
                .min()
                .unwrap_or(u32::MAX)
        });
        Ok(PreparedFirstRound {
            attempts,
            batches,
            progress,
        })
    }

    /// Executes a prepared first round and classifies every attempt.
    ///
    /// Consumes the prepared provenance as-is: it never re-splits the original
    /// requests, reassigns ordinals, or re-derives peers or batch slots. This
    /// path never performs a legacy retry.
    pub(crate) async fn execute_first_round(
        &self,
        prepared: PreparedFirstRound,
    ) -> CapturedFirstRound {
        let PreparedFirstRound {
            attempts,
            batches,
            progress,
        } = prepared;
        let sends = future::join_all(batches.into_iter().map(|batch| async move {
            let requester = self.node_manager.datanode(&batch.peer).await;
            let result = requester.handle(batch.request).await;
            (batch.attempts, result)
        }))
        .await;
        classify_first_round(attempts, sends, progress)
    }

    /// Prepares and executes a first round in one call.
    ///
    /// Compatibility wrapper for callers that do not bind planning metadata
    /// between preparation and execution.
    pub(crate) async fn capture_first_round(
        &self,
        requests: Vec<RegionRequest>,
        progress: Option<Arc<WriteProgress>>,
    ) -> Result<CapturedFirstRound> {
        let prepared = self.prepare_first_round(requests, progress).await?;
        Ok(self.execute_first_round(prepared).await)
    }
}

/// Attribution retained for an attempt. Non-row writes keep the default, as the
/// legacy send path does, because their affected rows cannot be split per row.
fn capture_attribution(
    request: &RegionRequest,
    progress: Option<Arc<WriteProgress>>,
) -> WriteAttribution {
    if is_row_write(request) {
        WriteAttribution::new(write_row_count(request), progress)
    } else {
        WriteAttribution::default()
    }
}

fn is_row_write(request: &RegionRequest) -> bool {
    matches!(&request.body, Some(Body::Inserts(_) | Body::Deletes(_)))
}

/// Merges single-region attempt bodies into one peer batch body.
fn merge_capture_body(attempts: &[PreparedAttempt], indices: &[usize]) -> Result<Option<Body>> {
    let mut merged = None;
    for &index in indices {
        let body = attempts[index].request.body.as_ref().ok_or_else(|| {
            UnexpectedSnafu {
                err_msg: "captured write has no body",
            }
            .build()
        })?;
        merged = Some(match (merged.take(), body) {
            (None, Body::Inserts(inserts)) => Body::Inserts(InsertRequests {
                requests: inserts.requests.clone(),
            }),
            (Some(Body::Inserts(mut merged)), Body::Inserts(inserts)) => {
                merged.requests.extend(inserts.requests.iter().cloned());
                Body::Inserts(merged)
            }
            (None, Body::Deletes(deletes)) => Body::Deletes(DeleteRequests {
                requests: deletes.requests.clone(),
            }),
            (Some(Body::Deletes(mut merged)), Body::Deletes(deletes)) => {
                merged.requests.extend(deletes.requests.iter().cloned());
                Body::Deletes(merged)
            }
            (None, body) => body.clone(),
            (Some(_), _) => {
                return UnexpectedSnafu {
                    err_msg: "cannot combine different write kinds",
                }
                .fail();
            }
        });
    }
    Ok(merged)
}

/// Classifies every batch result back to the original region attempts.
fn classify_first_round(
    attempts: Vec<PreparedAttempt>,
    sends: Vec<(Vec<usize>, Result<RegionResponse>)>,
    progress: Option<Arc<WriteProgress>>,
) -> CapturedFirstRound {
    let mut capture = FirstRoundCapture {
        entries: (0..attempts.len()).map(|_| None).collect(),
        failures: Vec::new(),
        affected_rows: 0,
        extensions: HashMap::new(),
        metadata: Vec::new(),
        progress,
    };
    for (indices, result) in sends {
        capture.apply(&attempts, &indices, result);
    }
    // Every attempt must be classified exactly once. A missing entry means the
    // round cannot account for that attempt, so fail closed instead of panicking.
    for (index, entry) in capture.entries.iter_mut().enumerate() {
        if entry.is_none() {
            let reason = "the first round produced no outcome for this attempt";
            let attempt = &attempts[index];
            *entry = Some(entry_from(
                attempt,
                FirstRoundOutcome::Unadmittable { reason },
                SubmissionDisposition::PotentiallySubmitted,
            ));
            capture.failures.push(FirstRoundFailure {
                ordinal: attempt.ordinal,
                terminal: true,
                error: UnexpectedSnafu { err_msg: reason }.build(),
            });
        }
    }

    let result = match select_first_round_error(capture.failures) {
        Some(error) => Err(error),
        None => Ok(RegionResponse {
            affected_rows: capture.affected_rows,
            extensions: capture.extensions,
            metadata: capture.metadata,
            sketch: None,
        }),
    };
    CapturedFirstRound {
        result,
        report: FirstRoundReport {
            entries: capture
                .entries
                .into_iter()
                .map(|entry| entry.expect("every captured attempt is classified exactly once"))
                .collect(),
        },
    }
}

/// A first-round failure and its caller-visible selection class.
#[derive(Debug)]
struct FirstRoundFailure {
    ordinal: u32,
    /// Terminal-class failures are selected ahead of retryable failures,
    /// matching the legacy retry-enabled `merge_attempts`.
    terminal: bool,
    error: Error,
}

/// Selects the caller-visible first-round error.
///
/// Terminal-class failures — terminal errors, unadmittable provenance, and a
/// local attribution error attached to an observed success — take precedence
/// over retryable failures, matching the legacy retry-enabled `merge_attempts`
/// and the RFC's error-selection rule. Within a class the lowest ordinal wins,
/// so selection never depends on peer grouping or RPC completion order. Entry
/// classification is unaffected by this choice.
fn select_first_round_error(failures: Vec<FirstRoundFailure>) -> Option<Error> {
    let mut terminal: Option<FirstRoundFailure> = None;
    let mut retryable: Option<FirstRoundFailure> = None;
    for failure in failures {
        let slot = if failure.terminal {
            &mut terminal
        } else {
            &mut retryable
        };
        if slot
            .as_ref()
            .is_none_or(|current| failure.ordinal < current.ordinal)
        {
            *slot = Some(failure);
        }
    }
    terminal.or(retryable).map(|failure| failure.error)
}

/// Accumulates the deterministic aggregate for one first round.
struct FirstRoundCapture {
    entries: Vec<Option<FirstRoundEntry>>,
    failures: Vec<FirstRoundFailure>,
    affected_rows: usize,
    extensions: HashMap<String, Vec<u8>>,
    /// Metadata of the last successful peer response in ascending batch order.
    /// Every successful response overwrites it, including with empty metadata,
    /// matching the legacy `merge_response`. First-round metadata is
    /// informational and never feeds entry classification.
    metadata: Vec<u8>,
    /// Call-level progress. Per-entry attribution advances it on confirmed
    /// acknowledgements; branches that cannot attribute rows to entries record
    /// the server-reported aggregate here instead. Every acknowledgement must
    /// reach it exactly once: `WriteAttribution::record` only advances it after
    /// its row-count check passes, so falling back to
    /// `record_unattributed_acknowledgement` in its error arm cannot double
    /// count.
    progress: Option<Arc<WriteProgress>>,
}

impl FirstRoundCapture {
    fn apply(
        &mut self,
        attempts: &[PreparedAttempt],
        indices: &[usize],
        result: Result<RegionResponse>,
    ) {
        match result {
            Ok(response) => self.apply_success(attempts, indices, response),
            Err(Error::PartialRegion { response }) => {
                self.apply_partial(attempts, indices, *response)
            }
            Err(error) => self.apply_rpc_failure(attempts, indices, error),
        }
    }

    fn apply_success(
        &mut self,
        attempts: &[PreparedAttempt],
        indices: &[usize],
        response: RegionResponse,
    ) {
        let single = indices.len() == 1;
        let row_accounted = indices
            .iter()
            .all(|&index| is_row_write(&attempts[index].request));
        let expected = indices
            .iter()
            .map(|&index| write_row_count(&attempts[index].request))
            .sum::<usize>();
        if !single && !(row_accounted && response.affected_rows == expected) {
            // A multi-entry acknowledgement that does not add up cannot be
            // distributed to its entries without guessing. The RPC itself
            // succeeded, so its result stays `Ok` and its aggregate
            // acknowledgement is still counted once at the call level; only
            // the per-entry classification becomes unadmittable and no
            // per-Region attribution is recorded.
            let acknowledged = response.affected_rows;
            self.mark_unadmittable_entries(
                attempts,
                indices,
                "the first-round acknowledgement does not cover the peer batch",
            );
            self.affected_rows += acknowledged;
            self.record_unattributed_acknowledgement(acknowledged);
            self.extensions.extend(response.extensions);
            self.metadata = response.metadata;
            return;
        }
        for &index in indices {
            let attempt = &attempts[index];
            let acknowledged = if single {
                response.affected_rows
            } else {
                write_row_count(&attempt.request)
            };
            if let Err(error) = attempt.attribution.record(acknowledged) {
                // A local attribution error after an observed success is
                // terminal-class: the server applied the write, so it must not
                // be outranked by a retryable sibling.
                self.failures.push(FirstRoundFailure {
                    ordinal: attempt.ordinal,
                    terminal: true,
                    error,
                });
                // The server acknowledged these rows even though they cannot be
                // attributed per entry. `record` only advances progress on
                // success, so record the acknowledgement here to keep the
                // call-level count; it is still counted exactly once.
                self.record_unattributed_acknowledgement(acknowledged);
            }
            self.affected_rows += acknowledged;
            self.entries[index] = Some(entry_from(
                attempt,
                FirstRoundOutcome::Applied {
                    affected_rows: acknowledged,
                },
                SubmissionDisposition::PotentiallySubmitted,
            ));
        }
        self.extensions.extend(response.extensions);
        // A successful response overwrites metadata even when it is empty,
        // matching the legacy `merge_response`. Batch order is deterministic,
        // so this is the last successful response in ascending ordinal order.
        self.metadata = response.metadata;
    }

    fn apply_partial(
        &mut self,
        attempts: &[PreparedAttempt],
        indices: &[usize],
        response: BatchRegionResponse<Error>,
    ) {
        let BatchRegionResponse {
            affected_rows,
            extensions,
            failures,
        } = response;
        let mut failure_map = HashMap::with_capacity(failures.len());
        let mut ambiguous = false;
        for (slot, error) in failures {
            if slot >= indices.len() || failure_map.insert(slot, error).is_some() {
                ambiguous = true;
                break;
            }
        }
        if ambiguous {
            self.mark_unadmittable(
                attempts,
                indices,
                "the server reported an out-of-range or duplicate batch entry index",
            );
            // Rows cannot be mapped to entries, but the aggregate
            // acknowledgement remains a trustworthy call-level count.
            self.record_unattributed_acknowledgement(affected_rows);
            return;
        }

        let successful = (0..indices.len())
            .filter(|slot| !failure_map.contains_key(slot))
            .collect::<Vec<_>>();
        // The aggregate acknowledgement must be consistent with the entries the
        // server reported as successful, including the case where none were.
        // A non-zero acknowledgement with every entry reported failed means the
        // server acknowledged writes that no entry can claim, so no entry can be
        // proven applied or safely replayed.
        let all_failed_ack_conflict = successful.is_empty() && affected_rows != 0;
        if !successful.is_empty() {
            let row_accounted = successful
                .iter()
                .all(|&slot| is_row_write(&attempts[indices[slot]].request));
            let expected = successful
                .iter()
                .map(|&slot| write_row_count(&attempts[indices[slot]].request))
                .sum::<usize>();
            if row_accounted && affected_rows == expected {
                for slot in &successful {
                    let attempt = &attempts[indices[*slot]];
                    let acknowledged = write_row_count(&attempt.request);
                    if let Err(error) = attempt.attribution.record(acknowledged) {
                        // Same terminal-class local attribution error as
                        // `apply_success`.
                        self.failures.push(FirstRoundFailure {
                            ordinal: attempt.ordinal,
                            terminal: true,
                            error,
                        });
                        // Same as `apply_success`: the acknowledgement is
                        // per-entry here, but once `record` fails it has not
                        // advanced progress, so count it exactly once here.
                        self.record_unattributed_acknowledgement(acknowledged);
                    }
                    self.affected_rows += acknowledged;
                    self.entries[indices[*slot]] = Some(entry_from(
                        attempt,
                        FirstRoundOutcome::Applied {
                            affected_rows: acknowledged,
                        },
                        SubmissionDisposition::PotentiallySubmitted,
                    ));
                }
            } else {
                let reason = "the server acknowledgement does not match the successful entries";
                for slot in &successful {
                    let index = indices[*slot];
                    self.entries[index] = Some(entry_from(
                        &attempts[index],
                        FirstRoundOutcome::Unadmittable { reason },
                        SubmissionDisposition::PotentiallySubmitted,
                    ));
                }
                let successful_indices = successful
                    .iter()
                    .map(|&slot| indices[slot])
                    .collect::<Vec<_>>();
                self.failures.push(FirstRoundFailure {
                    ordinal: min_ordinal(attempts, &successful_indices),
                    // Unadmittable provenance is terminal-class: the call
                    // outcome cannot be a clean success even if a retryable
                    // sibling exists.
                    terminal: true,
                    error: UnexpectedSnafu { err_msg: reason }.build(),
                });
                // The successful entries stay unattributed, so the aggregate
                // acknowledgement is the only call-level progress recorded for
                // them. It is counted once.
                self.record_unattributed_acknowledgement(affected_rows);
            }
        }
        let ack_conflict_reason = "the server acknowledged rows but every batch entry failed";
        // Each failed entry carries its own retry hint, so its outcome does not
        // depend on the rest of the batch. A `PartialRegion` response proves the
        // entries reached the server, so their disposition is always
        // `PotentiallySubmitted`; entry errors never contribute submission
        // evidence here.
        for (slot, error) in failure_map {
            let attempt = &attempts[indices[slot]];
            let outcome = if all_failed_ack_conflict {
                FirstRoundOutcome::Unadmittable {
                    reason: ack_conflict_reason,
                }
            } else {
                classify_entry_outcome(&error)
            };
            // Preserve the original `PartialRegion` failure; an ack conflict
            // changes the entry classification but does not fabricate an RPC
            // failure. The failure keeps the error's own retry class.
            self.failures.push(FirstRoundFailure {
                ordinal: attempt.ordinal,
                terminal: !error.retry_hint().is_retryable(),
                error,
            });
            self.entries[indices[slot]] = Some(entry_from(
                attempt,
                outcome,
                SubmissionDisposition::PotentiallySubmitted,
            ));
        }
        if all_failed_ack_conflict {
            // Every entry failed, so no per-entry attribution can claim the
            // acknowledged rows. The legacy send path still counted the
            // server-reported aggregate, so keep that call-level count once.
            self.record_unattributed_acknowledgement(affected_rows);
        }
        self.extensions.extend(extensions);
    }

    fn apply_rpc_failure(&mut self, attempts: &[PreparedAttempt], indices: &[usize], error: Error) {
        let hint = error.retry_hint();
        let disposition = error
            .submission_disposition()
            .unwrap_or(SubmissionDisposition::PotentiallySubmitted);
        // A whole-RPC failure cannot confirm success for any entry. A retryable
        // hint means the write may have been submitted; only a non-retryable
        // hint lets the whole batch be treated as terminally rejected.
        let outcome = if disposition == SubmissionDisposition::NotSubmitted || hint.is_retryable() {
            FirstRoundOutcome::Unknown { hint }
        } else {
            FirstRoundOutcome::Terminal { hint }
        };
        let error = Arc::new(error);
        for &index in indices {
            let attempt = &attempts[index];
            self.entries[index] = Some(entry_from(attempt, outcome, disposition));
            self.failures.push(FirstRoundFailure {
                ordinal: attempt.ordinal,
                terminal: !hint.is_retryable(),
                error: BatchRequestSnafu.into_error(Arc::clone(&error)),
            });
        }
    }

    /// Marks entries unadmittable without recording a caller-visible failure.
    ///
    /// Used when the RPC succeeded but its acknowledgement cannot be attributed
    /// per entry: the RPC result must stay `Ok` while the entries stay out of
    /// the replay queue.
    fn mark_unadmittable_entries(
        &mut self,
        attempts: &[PreparedAttempt],
        indices: &[usize],
        reason: &'static str,
    ) {
        for &index in indices {
            self.entries[index] = Some(entry_from(
                &attempts[index],
                FirstRoundOutcome::Unadmittable { reason },
                SubmissionDisposition::PotentiallySubmitted,
            ));
        }
    }

    fn mark_unadmittable(
        &mut self,
        attempts: &[PreparedAttempt],
        indices: &[usize],
        reason: &'static str,
    ) {
        self.mark_unadmittable_entries(attempts, indices, reason);
        if !indices.is_empty() {
            self.failures.push(FirstRoundFailure {
                ordinal: min_ordinal(attempts, indices),
                terminal: true,
                error: UnexpectedSnafu { err_msg: reason }.build(),
            });
        }
    }

    /// Records a server-reported acknowledgement that cannot be attributed to
    /// individual entries.
    ///
    /// Per-Region attribution stays fail-closed: no entry becomes applied and no
    /// `WriteAttribution` is advanced, so no replay candidate gains provenance.
    /// The legacy send path still counted the aggregate `affected_rows` reported
    /// by the server, so that call-level count is kept. Callers use this on
    /// branches that skip per-entry attribution and in the error arm of a failed
    /// `WriteAttribution::record`, which only advances progress on success;
    /// either way the acknowledgement is counted exactly once.
    fn record_unattributed_acknowledgement(&self, affected_rows: usize) {
        if let Some(progress) = &self.progress {
            progress.add_written(affected_rows);
        }
    }
}

/// Classifies a server-reported per-entry failure by its retry hint.
///
/// A `PartialRegion` response proves the entry was submitted, so this never
/// produces a submission disposition. Callers pair the outcome with
/// [`SubmissionDisposition::PotentiallySubmitted`].
fn classify_entry_outcome(error: &Error) -> FirstRoundOutcome {
    let hint = error.retry_hint();
    if hint.is_retryable() {
        FirstRoundOutcome::Retryable { hint }
    } else {
        FirstRoundOutcome::Terminal { hint }
    }
}

fn entry_from(
    attempt: &PreparedAttempt,
    outcome: FirstRoundOutcome,
    disposition: SubmissionDisposition,
) -> FirstRoundEntry {
    FirstRoundEntry {
        ordinal: attempt.ordinal,
        region_id: attempt.region_id,
        peer: (*attempt.peer).clone(),
        peer_batch_slot: attempt.peer_batch_slot,
        outcome,
        disposition,
        attribution: attempt.attribution.clone(),
        request: retains_request(outcome).then(|| Arc::clone(&attempt.request)),
    }
}

/// Whether an entry with this outcome may still become a replay candidate and
/// therefore keeps its original request.
fn retains_request(outcome: FirstRoundOutcome) -> bool {
    matches!(
        outcome,
        FirstRoundOutcome::Retryable { .. } | FirstRoundOutcome::Unknown { .. }
    )
}

fn min_ordinal(attempts: &[PreparedAttempt], indices: &[usize]) -> u32 {
    indices
        .iter()
        .map(|index| attempts[*index].ordinal)
        .min()
        .unwrap_or(u32::MAX)
}
