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

//! Captures one round of distributed inserts without entering the legacy retry loop.

use std::collections::HashMap;
use std::sync::Arc;

use api::region::RegionResponse;
use api::v1::region::{
    InsertRequest, InsertRequests, RegionRequest, RegionRequestHeader, region_request::Body,
};
use common_error::ext::{BoxedError, ErrorExt, SubmissionDisposition};
use common_meta::error::{Error, ExternalSnafu, Result, UnexpectedSnafu};
use common_meta::peer::PeerRef;
use futures::future;
use session::write_progress::WriteProgress;
use snafu::ResultExt;
use store_api::storage::RegionId;

use crate::write_dispatcher::{WriteAttribution, WriteDispatcher, get_peer, split_request};
use crate::write_queue::FirstRoundOutcome;

/// Provenance fixed before dispatch and the evidence returned for one insert.
#[derive(Debug)]
pub(crate) struct FirstRoundEntry {
    pub(crate) ordinal: u32,
    pub(crate) region_id: RegionId,
    pub(crate) peer: PeerRef,
    pub(crate) peer_batch_slot: u32,
    pub(crate) attribution: WriteAttribution,
    /// Original failure or local accounting error, including non-selected errors.
    pub(crate) error: Option<Arc<Error>>,
    /// Only replay candidates retain a single-region request.
    pub(crate) candidate: Option<(FirstRoundOutcome, RegionRequest)>,
}

/// Entries stay in original input order regardless of peer completion order.
#[derive(Debug)]
pub(crate) struct CapturedFirstRound {
    pub(crate) result: std::result::Result<RegionResponse, Arc<Error>>,
    pub(crate) entries: Vec<FirstRoundEntry>,
    /// Rows from exactly acknowledged successful inserts.
    pub(crate) affected_rows: usize,
}

/// The materialized insert remains available for inspection before dispatch.
#[derive(Debug)]
pub(crate) struct PreparedAttempt {
    pub(crate) entry: FirstRoundEntry,
    pub(crate) request: InsertRequest,
    batch: usize,
}

#[derive(Debug)]
struct CaptureBatch {
    peer: PeerRef,
    header: RegionRequestHeader,
    indices: Vec<usize>,
    inserts: InsertRequests,
}

/// Routes and peer-local slots are fixed without issuing any write RPC.
#[derive(Debug)]
pub(crate) struct PreparedFirstRound {
    attempts: Vec<PreparedAttempt>,
    batches: Vec<CaptureBatch>,
    progress: Option<Arc<WriteProgress>>,
}

impl PreparedFirstRound {
    /// Returns the original inserts in ordinal order.
    pub(crate) fn attempts(&self) -> &[PreparedAttempt] {
        &self.attempts
    }
}

impl WriteDispatcher {
    /// Prepares ordinary inserts, preserving each envelope's header and batching boundary.
    pub(crate) async fn prepare_first_round(
        &self,
        requests: Vec<RegionRequest>,
        progress: Option<Arc<WriteProgress>>,
    ) -> Result<PreparedFirstRound> {
        let mut envelopes = Vec::with_capacity(requests.len());
        let mut regions = Vec::new();
        for request in requests {
            let Some(Body::Inserts(inserts)) = request.body else {
                return UnexpectedSnafu {
                    err_msg: "First-round capture requires insert requests",
                }
                .fail();
            };
            regions.extend(
                inserts
                    .requests
                    .iter()
                    .map(|insert| RegionId::from_u64(insert.region_id)),
            );
            let mut header = request.header.unwrap_or_default();
            api::region::set_accept_partial_result(&mut header);
            envelopes.push((header, inserts.requests));
        }
        let peers = self
            .resolve_peers(&regions)
            .await
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;
        let mut attempts = Vec::with_capacity(regions.len());
        let mut batches = Vec::new();
        for (header, inserts) in envelopes {
            // Append batches on first sight so extension merging follows input order.
            let mut by_peer = HashMap::new();
            for request in inserts {
                let index = attempts.len();
                let ordinal = u32::try_from(index).map_err(|_| {
                    UnexpectedSnafu {
                        err_msg: "Too many region attempts to capture",
                    }
                    .build()
                })?;
                let region_id = RegionId::from_u64(request.region_id);
                let peer = get_peer(&peers, region_id)?;
                let batch = *by_peer.entry(peer.clone()).or_insert_with(|| {
                    batches.push(CaptureBatch {
                        peer: peer.clone(),
                        header: header.clone(),
                        indices: Vec::new(),
                        inserts: InsertRequests::default(),
                    });
                    batches.len() - 1
                });
                let indices = &mut batches[batch].indices;
                // Each preceding slot has a smaller ordinal.
                let peer_batch_slot = indices.len() as u32;
                indices.push(index);
                let rows = request.rows.as_ref().map_or(0, |rows| rows.rows.len());
                attempts.push(PreparedAttempt {
                    entry: FirstRoundEntry {
                        ordinal,
                        region_id,
                        peer,
                        peer_batch_slot,
                        attribution: WriteAttribution::new(rows, progress.clone()),
                        error: None,
                        candidate: None,
                    },
                    request,
                    batch,
                });
            }
        }
        Ok(PreparedFirstRound {
            attempts,
            batches,
            progress,
        })
    }

    /// Moves the inserts into their batches and sends each batch once.
    pub(crate) async fn execute_first_round(
        &self,
        prepared: PreparedFirstRound,
    ) -> CapturedFirstRound {
        let PreparedFirstRound {
            attempts,
            mut batches,
            progress,
        } = prepared;
        let mut entries = Vec::with_capacity(attempts.len());
        for attempt in attempts {
            batches[attempt.batch]
                .inserts
                .requests
                .push(attempt.request);
            entries.push(attempt.entry);
        }
        let results = future::join_all(batches.into_iter().map(|batch| async move {
            let requester = self.node_manager.datanode(&batch.peer).await;
            let request = Arc::new(RegionRequest {
                header: Some(batch.header),
                body: Some(Body::Inserts(batch.inserts)),
            });
            let result = requester
                .handle(Arc::clone(&request))
                .await
                .map_err(|error| (error, request));
            (batch.indices, result)
        }))
        .await;

        let mut response = RegionResponse::new(0);
        for (indices, result) in results {
            let (affected_rows, extensions, retry_request) = match result {
                Ok(reply) => (reply.affected_rows, reply.extensions, None),
                Err((Error::PartialRegion { response }, request)) => {
                    // The decoder has already checked slot bounds and uniqueness.
                    let mut retryable = false;
                    for (slot, error) in response.failures {
                        retryable |= error.is_retryable();
                        entries[indices[slot]].error = Some(Arc::new(error));
                    }
                    (
                        response.affected_rows,
                        response.extensions,
                        retryable.then_some(request),
                    )
                }
                Err((error, request)) => {
                    let outcome =
                        if error.submission_disposition() == SubmissionDisposition::NotSubmitted {
                            Some(FirstRoundOutcome::NotSubmitted)
                        } else {
                            error.is_retryable().then_some(FirstRoundOutcome::Unknown)
                        };
                    let error = Arc::new(error);
                    for &index in &indices {
                        entries[index].error = Some(error.clone());
                    }
                    if let Some(outcome) = outcome {
                        for (index, original) in indices
                            .into_iter()
                            .zip(split_request(Arc::unwrap_or_clone(request)))
                        {
                            entries[index].candidate = Some((outcome, original));
                        }
                    }
                    continue;
                }
            };
            response.extensions.extend(extensions);
            let expected = indices
                .iter()
                .filter(|&&index| entries[index].error.is_none())
                .try_fold(0usize, |sum, &index| {
                    Ok::<_, Error>(sum + entries[index].attribution.try_row_count()?)
                });
            let error = match expected {
                Ok(expected) if expected == affected_rows => {
                    response.affected_rows += affected_rows;
                    if let Some(progress) = progress.as_deref() {
                        progress.add_written(affected_rows);
                    }
                    if let Some(request) = retry_request {
                        for (index, original) in indices
                            .into_iter()
                            .zip(split_request(Arc::unwrap_or_clone(request)))
                        {
                            if entries[index]
                                .error
                                .as_ref()
                                .is_some_and(|error| error.is_retryable())
                            {
                                entries[index].candidate =
                                    Some((FirstRoundOutcome::RetryableFailure, original));
                            }
                        }
                    }
                    continue;
                }
                Ok(expected) => UnexpectedSnafu {
                    err_msg: format!(
                        "Inconsistent first-round acknowledgement: expected {expected} rows, got {affected_rows}"
                    ),
                }
                .build(),
                Err(error) => error,
            };
            let error = Arc::new(error);
            for index in indices {
                entries[index].error.get_or_insert_with(|| error.clone());
            }
        }
        let affected_rows = response.affected_rows;
        let selected = entries
            .iter()
            .filter_map(|entry| {
                let error = entry.error.as_ref()?;
                Some(((entry.candidate.is_some(), entry.ordinal), error))
            })
            .min_by_key(|(key, _)| *key);
        CapturedFirstRound {
            result: selected.map_or(Ok(response), |(_, error)| Err(error.clone())),
            entries,
            affected_rows,
        }
    }
}
