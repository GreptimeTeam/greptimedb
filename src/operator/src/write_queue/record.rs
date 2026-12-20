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

//! Retry records and retained request ownership.
//!
//! [`Record::new`] accepts only a single-region insert. It derives the target
//! region from the request and keeps the original request, planning metadata
//! and row attribution. An attribution whose cumulative row count overflows
//! `usize` is rejected. When an attribution carries a `WriteProgress`, its row
//! count must match the request's row count. Carrying progress does not mean
//! the write is confirmed, and this module does not distinguish confirmed
//! from unconfirmed writes; an unconfirmed direct write such as Remote Write
//! v2 may still carry progress and keeps its attribution here.
//!
//! # Ownership and charges
//!
//! A [`Record`] owns its metadata, the original request allocation until
//! [`Record::retain_request`] transfers it, and caller-supplied [`SharedCharge`]
//! guards covering allocations reachable from the record or request. A
//! [`RetainedRequest`] owns the transferred request allocation, a clone of the
//! shared guards, and the supplied request [`ChargeGuard`]. Cloning a
//! [`SharedCharge`] shares one charge and does not reserve or bill it again;
//! the last clone releases it. Each owner keeps a shared-guard clone for as
//! long as it can reach a guarded allocation, so no lifetime ordering is
//! required between [`Record`] and [`RetainedRequest`]. Within a [`Record`],
//! metadata and the request allocation drop before its shared guards; within
//! a [`RetainedRequest`], the request allocation drops before its shared
//! guards and request charge.
//!
//! [`RecordCharge::Estimated`] splits the caller estimate into request-payload
//! and record-metadata bytes, both excluding allocations covered by a
//! [`SharedCharge`]. `exclusive_bytes` is the request-payload estimate and
//! also covers the shared-guard vector buffer cloned into [`RetainedRequest`];
//! `record_bytes` is the [`Record`] metadata estimate. This module stores these
//! estimates and the shared guards but reserves no byte charges. A caller that
//! reserves a request charge must pass it to [`Record::retain_request`], and a
//! caller that reserves a record charge must keep that guard alive while the
//! [`Record`] owns the metadata. The caller must hand over ownership of the
//! original request rather than a deep copy, supply shared guards covering
//! every guarded allocation, and keep its own clone while it can reach that
//! allocation. The ledger and these types do not measure allocations or verify
//! estimates, guard coverage, or destruction order. See
//! [`write_queue`](crate::write_queue) for the memory accounting model.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use api::v1::SemanticType;
use api::v1::region::{RegionRequest, region_request::Body};
use common_error::ext::RetryHint;
use common_meta::peer::Peer;
use datatypes::schema::ColumnSchema;
use store_api::codec::PrimaryKeyEncoding;
use store_api::storage::{ColumnId, RegionId};
use table::metadata::TableIdent;

use crate::write_queue::ledger::ChargeGuard;
use crate::write_request::{WriteAttribution, write_region_id, write_row_count};

/// The original submission outcome retained for a queue candidate.
///
/// This is first-round evidence, not a replay-stage settlement. [`Record::new`]
/// enforces the legal pairs with [`RetryHint`]: `RetryableFailure` and `Unknown`
/// require a retryable hint, while `NotSubmitted` accepts any hint. The type
/// does not verify provenance; `NotSubmitted` must come only from typed
/// non-submission evidence, and terminal failures must not become records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FirstRoundOutcome {
    /// The request was submitted and failed with a retryable error.
    RetryableFailure,
    /// The request was definitely not submitted, proven by typed transport
    /// evidence.
    NotSubmitted,
    /// The request may have been submitted, but its outcome is unknown.
    Unknown,
}

impl FirstRoundOutcome {
    /// Returns whether this outcome is compatible with `hint`.
    pub(crate) fn is_compatible_with(self, hint: RetryHint) -> bool {
        match self {
            Self::NotSubmitted => true,
            Self::RetryableFailure | Self::Unknown => hint.is_retryable(),
        }
    }
}

/// The planning-time flow decision retained by a queued record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FlowDecision {
    /// The region request does not belong to a flow.
    NonFlow,
    /// The region request belongs to a flow source.
    FlowSource,
}

/// Immutable planning decisions retained for replaying a region request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReplayPolicy {
    /// The region engine selected at planning time.
    pub(crate) engine: String,
    /// Whether the region uses append mode.
    pub(crate) append_mode: bool,
    /// Whether the table has instant TTL enabled.
    pub(crate) instant_ttl: bool,
    /// The primary-key encoding used by the planned request.
    pub(crate) primary_key_encoding: PrimaryKeyEncoding,
    /// Whether the request belongs to a flow source.
    pub(crate) flow_decision: FlowDecision,
}

/// The planning-time view of one column for replay compatibility checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnCompatibility {
    /// The column id observed at planning time.
    pub(crate) column_id: ColumnId,
    /// The planning-time column schema. Its `name` is the authoritative column
    /// name.
    pub(crate) schema: ColumnSchema,
    /// The semantic type retained separately from [`ColumnSchema`].
    pub(crate) semantic_type: SemanticType,
}

/// Planning-time schema and route identity retained with the request.
///
/// The request keeps the partition-expression version it was routed with; the
/// version is not duplicated here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlanMeta {
    /// The planning-time table identity. `version` is retained but not compared
    /// by [`Record::new`].
    pub(crate) table: TableIdent,
    /// The route version used to build the original region request.
    pub(crate) route_version: u64,
    /// Planning-time column compatibility in the table schema's natural order.
    pub(crate) columns: Vec<ColumnCompatibility>,
}

/// A charge for memory shared by several owners, held through an `Arc`.
///
/// Every owner that can reach the allocation must keep a clone for as long as
/// it can reach it. The shared charge must include the `Arc` control block;
/// cloning shares the same charge without reserving or billing it again, and
/// the last clone releases it.
pub(crate) type SharedCharge = Arc<ChargeGuard>;

/// The caller's retained-charge estimate for one record.
///
/// The values are caller-supplied estimates; the ledger bills them without
/// measuring allocations or verifying coverage.
#[derive(Debug)]
#[must_use = "dropping this value discards its byte estimates and releases any shared guards it still owns"]
pub(crate) enum RecordCharge {
    /// The caller can account for every retained allocation of this record.
    Estimated {
        /// Conservative caller-supplied estimate of memory owned exclusively
        /// by the request payload after [`Record::new`] wraps it in
        /// `Arc<RegionRequest>`: the control block, inline request, nested
        /// owned buffers not covered by a [`SharedCharge`], and the
        /// shared-guard vector buffer that [`Record::retain_request`] clones
        /// into the [`RetainedRequest`]. Size buffers by retained capacity and
        /// exclude allocations covered by `shared`.
        exclusive_bytes: u64,
        /// Conservative caller-supplied estimate of memory owned exclusively
        /// by the record's metadata: the `first_peer.addr` buffer, plan
        /// metadata and its column schemas, the replay-policy `engine` string,
        /// the attribution span vector, and the backing buffer of the record's
        /// `shared` guard vector. Size buffers by retained capacity and exclude
        /// allocations covered by `shared`.
        record_bytes: u64,
        /// Guards covering allocations shared by this record with other
        /// owners. The guarded allocations must be excluded from both byte
        /// estimates. On retain, clones are placed in [`RetainedRequest`]; the
        /// clones share the same charges, so each guarded allocation stays
        /// charged once until the last clone drops.
        shared: Vec<SharedCharge>,
    },
    /// The caller cannot provide a safe estimate for the retained charge.
    ///
    /// [`Record::new`] accepts this state, stores `None` for both estimates,
    /// and keeps no shared guards.
    Unmeasurable,
}

/// The record-side ownership of the original request allocation.
struct RecordRequest {
    /// Dropped before the record's shared guards so the request allocation is
    /// destroyed before guards covering anything it references are released.
    request: Arc<RegionRequest>,
}

/// A handle keeping one original request allocation, its shared guards, and its
/// request charge alive.
///
/// Cloning an `Arc<RetainedRequest>` shares this handle and its charges. The
/// handle never exposes the raw `Arc<RegionRequest>`.
#[must_use = "dropping this handle releases the retained request and its charges"]
pub(crate) struct RetainedRequest {
    /// Dropped before the shared guards and request charge.
    request: Arc<RegionRequest>,
    /// Clones of the record's shared guards. The record and the handle keep
    /// separate clones, so neither lifetime depends on the other.
    _shared: Vec<SharedCharge>,
    /// The guard supplied to [`Record::retain_request`], released last.
    _request_charge: ChargeGuard,
}

impl RetainedRequest {
    fn new(
        request: Arc<RegionRequest>,
        shared: Vec<SharedCharge>,
        request_charge: ChargeGuard,
    ) -> Self {
        Self {
            request,
            _shared: shared,
            _request_charge: request_charge,
        }
    }

    /// Returns a weak reference to the retained request allocation.
    ///
    /// Test-only: it lets lifecycle tests prove the allocation is destroyed
    /// when the last handle is dropped. The weak reference holds no ownership.
    #[cfg(test)]
    pub(crate) fn request_weak(&self) -> std::sync::Weak<RegionRequest> {
        Arc::downgrade(&self.request)
    }

    /// Returns the retained region request payload.
    ///
    /// The borrow transfers no ownership or charge. A ref-counted handle
    /// derived from this borrow, such as a `bytes::Bytes` clone, must not
    /// outlive this handle unless its owner keeps the matching
    /// [`SharedCharge`] alive.
    pub(crate) fn request(&self) -> &RegionRequest {
        &self.request
    }
}

/// One original region request and the state needed to replay it.
#[must_use = "dropping this record releases the request allocation, metadata and shared guards it owns"]
pub(crate) struct Record {
    /// The region targeted by the retained request.
    region_id: RegionId,
    /// The peer that received the original attempt.
    first_peer: Peer,
    /// The ordinal of the original region attempt within the call.
    first_round_ordinal: u32,
    /// The slot of the original attempt within its peer batch.
    peer_batch_slot: u32,
    /// The immutable first-round submission outcome.
    first_round_outcome: FirstRoundOutcome,
    /// The retry hint observed during the first round.
    retry_hint: RetryHint,
    /// Row ownership retained for replay acknowledgement.
    attribution: WriteAttribution,
    /// Planning-time identity retained for replay validation.
    plan_meta: PlanMeta,
    /// Planning decisions retained for replay.
    replay_policy: ReplayPolicy,
    /// The request payload's exclusive-byte estimate, or `None` when
    /// unmeasurable. This is a valuation, not a reservation or a [`ChargeGuard`].
    exclusive_bytes: Option<u64>,
    /// The record metadata's exclusive-byte estimate, or `None` when
    /// unmeasurable. This is a valuation, not a reservation or a [`ChargeGuard`].
    record_bytes: Option<u64>,
    /// The retry lifetime retained verbatim with the record.
    retry_budget: Duration,
    /// The original request allocation until [`Record::retain_request`]
    /// transfers it. Declared before the shared guards so it is dropped first.
    request: Option<RecordRequest>,
    /// Guards covering shared allocations reachable from the record metadata
    /// or request. Declared last so metadata and the request allocation drop
    /// before these guards release.
    shared: Vec<SharedCharge>,
}

impl fmt::Debug for Record {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Record")
            .field("region_id", &self.region_id)
            .field("first_peer_id", &self.first_peer.id)
            .field("first_round_ordinal", &self.first_round_ordinal)
            .field("peer_batch_slot", &self.peer_batch_slot)
            .field("first_round_outcome", &self.first_round_outcome)
            .field("retry_hint", &self.retry_hint)
            .field("attribution", &self.attribution)
            .field("plan_meta", &self.plan_meta)
            .field("replay_policy", &self.replay_policy)
            .field("exclusive_bytes", &self.exclusive_bytes)
            .field("record_bytes", &self.record_bytes)
            .field("retry_budget", &self.retry_budget)
            .field("request_retained", &self.request.is_some())
            .finish()
    }
}

/// The inputs that are fixed when a region request becomes a queue candidate.
pub(crate) struct RecordInit {
    /// The peer that received the original attempt.
    pub(crate) first_peer: Peer,
    /// The ordinal of the original region attempt within the call.
    pub(crate) first_round_ordinal: u32,
    /// The slot of the original attempt within its peer batch.
    pub(crate) peer_batch_slot: u32,
    /// The immutable first-round submission outcome. [`Record::new`] checks
    /// its compatibility with `retry_hint`.
    pub(crate) first_round_outcome: FirstRoundOutcome,
    /// The retry hint observed during the first round.
    pub(crate) retry_hint: RetryHint,
    /// Row ownership retained for replay acknowledgement.
    ///
    /// Its cumulative row count must fit in `usize`. When it carries at least
    /// one `WriteProgress`, its total row count must equal the request's row
    /// count; [write_row_count] supplies the request count. Without a progress
    /// owner, the row count is not compared with the request.
    ///
    /// Carrying a progress owner does not identify a confirmed write: an
    /// unconfirmed write can carry progress as well. The caller must build the
    /// attribution and payload from the same row mask.
    pub(crate) attribution: WriteAttribution,
    /// The original materialized region request. Ownership is transferred to
    /// the record; the caller must hand over the original allocation rather
    /// than a deep copy and must not retain a clone.
    pub(crate) request: RegionRequest,
    /// Planning-time identity retained for replay validation.
    pub(crate) plan_meta: PlanMeta,
    /// Planning decisions retained for replay.
    pub(crate) replay_policy: ReplayPolicy,
    /// The retry lifetime retained with the record. [`Record::new`] stores it
    /// verbatim and derives no absolute deadline.
    pub(crate) retry_budget: Duration,
    /// The retained-charge estimate for this record.
    ///
    /// Declared last so a rejected initializer drops the request, metadata and
    /// other fields before this estimate's shared guards are released.
    pub(crate) charge: RecordCharge,
}

/// A record cannot be created from its initial inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordInitError {
    /// A retryable failure or an unknown submission is paired with
    /// [`RetryHint::NonRetryable`].
    InconsistentRetryEvidence,
    /// The request is not an insert request; delete, bulk-insert, flush,
    /// empty and other request bodies are not supported.
    UnsupportedRequest,
    /// An insert body does not contain exactly one region request. A batch
    /// that still holds several regions must be split first.
    NotSingleRegionRequest,
    /// An attribution's row counts do not fit in `usize`, so the record cannot
    /// acknowledge or repartition it.
    AttributionRowCountOverflow,
    /// The row count carried by an attribution with a progress owner differs
    /// from the row count in the insert request.
    ///
    /// `expected` is the row count read from the request and `actual` is the
    /// row count the attribution covers.
    AttributionRowCountMismatch { expected: usize, actual: usize },
}

/// A record cannot transfer its request allocation to a retained-request
/// handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetainRequestError {
    /// [`Record::retain_request`] already transferred this record's request
    /// allocation. A record transfers its request at most once.
    RequestAlreadyRetained,
}

impl Record {
    /// Creates a record from its initial inputs.
    ///
    /// The region id is derived from the request. On rejection the consumed
    /// initializer drops its request and metadata before the shared guards in
    /// `charge`.
    pub(crate) fn new(init: RecordInit) -> Result<Self, RecordInitError> {
        // Validate through borrows so a rejection drops the initializer intact.
        if !init.first_round_outcome.is_compatible_with(init.retry_hint) {
            return Err(RecordInitError::InconsistentRetryEvidence);
        }
        let region_id = request_region_id(&init.request)?;
        let actual = init
            .attribution
            .try_row_count()
            .map_err(|_| RecordInitError::AttributionRowCountOverflow)?;
        if init.attribution.is_tracked() {
            let expected = write_row_count(&init.request);
            if actual != expected {
                return Err(RecordInitError::AttributionRowCountMismatch { expected, actual });
            }
        }

        let RecordInit {
            first_peer,
            first_round_ordinal,
            peer_batch_slot,
            first_round_outcome,
            retry_hint,
            attribution,
            request,
            plan_meta,
            replay_policy,
            retry_budget,
            charge,
        } = init;
        let (exclusive_bytes, record_bytes, shared) = match charge {
            RecordCharge::Estimated {
                exclusive_bytes,
                record_bytes,
                shared,
            } => (Some(exclusive_bytes), Some(record_bytes), shared),
            RecordCharge::Unmeasurable => (None, None, Vec::new()),
        };

        Ok(Self {
            region_id,
            first_peer,
            first_round_ordinal,
            peer_batch_slot,
            first_round_outcome,
            retry_hint,
            attribution,
            plan_meta,
            replay_policy,
            exclusive_bytes,
            record_bytes,
            retry_budget,
            request: Some(RecordRequest {
                request: Arc::new(request),
            }),
            shared,
        })
    }

    /// Returns the region targeted by the retained request.
    pub(crate) fn region_id(&self) -> RegionId {
        self.region_id
    }

    /// Returns the planning-time identity retained for replay validation.
    pub(crate) fn plan_meta(&self) -> &PlanMeta {
        &self.plan_meta
    }

    /// Returns the peer that received the original attempt.
    pub(crate) fn first_peer(&self) -> &Peer {
        &self.first_peer
    }

    /// Returns the ordinal of the original region attempt within the call.
    pub(crate) fn first_round_ordinal(&self) -> u32 {
        self.first_round_ordinal
    }

    /// Returns the slot of the original attempt within its peer batch.
    pub(crate) fn peer_batch_slot(&self) -> u32 {
        self.peer_batch_slot
    }

    /// Returns the immutable first-round submission outcome.
    pub(crate) fn first_round_outcome(&self) -> FirstRoundOutcome {
        self.first_round_outcome
    }

    /// Returns the retry hint observed during the first round.
    pub(crate) fn retry_hint(&self) -> RetryHint {
        self.retry_hint
    }

    /// Returns the row ownership retained for replay acknowledgement.
    pub(crate) fn attribution(&self) -> &WriteAttribution {
        &self.attribution
    }

    /// Returns the planning decisions retained for replay.
    pub(crate) fn replay_policy(&self) -> &ReplayPolicy {
        &self.replay_policy
    }

    /// Returns the retry lifetime retained with the record.
    pub(crate) fn retry_budget(&self) -> Duration {
        self.retry_budget
    }

    /// Transfers the request allocation, a clone of the shared guards, and
    /// `request_charge` into a retained-request handle.
    ///
    /// The record keeps its own shared guards for its metadata. The caller must
    /// supply a request charge covering the request estimate; this method does
    /// not verify its amount or coverage. A second call returns
    /// [`RetainRequestError::RequestAlreadyRetained`] and drops the unused
    /// `request_charge`, releasing its reservation.
    pub(crate) fn retain_request(
        &mut self,
        request_charge: ChargeGuard,
    ) -> Result<RetainedRequest, RetainRequestError> {
        let Some(owned) = self.request.take() else {
            return Err(RetainRequestError::RequestAlreadyRetained);
        };
        Ok(RetainedRequest::new(
            owned.request,
            self.shared.clone(),
            request_charge,
        ))
    }

    /// Returns the request payload's exclusive-byte estimate, or `None` if the
    /// caller marked the charge unmeasurable.
    pub(crate) fn exclusive_bytes(&self) -> Option<u64> {
        self.exclusive_bytes
    }

    /// Returns the record metadata's exclusive-byte estimate, or `None` if the
    /// caller marked the charge unmeasurable.
    pub(crate) fn record_bytes(&self) -> Option<u64> {
        self.record_bytes
    }

    /// Returns the shared guards held by this record for its metadata and
    /// request.
    ///
    /// The record keeps these guards after [`Self::retain_request`]; the handle
    /// receives its own clones.
    pub(crate) fn shared_charges(&self) -> &[SharedCharge] {
        &self.shared
    }
}

/// Extracts the region targeted by a supported single-region insert request.
fn request_region_id(request: &RegionRequest) -> Result<RegionId, RecordInitError> {
    if !matches!(&request.body, Some(Body::Inserts(_))) {
        return Err(RecordInitError::UnsupportedRequest);
    }
    write_region_id(request).map_err(|_| RecordInitError::NotSingleRegionRequest)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use api::v1::region::region_request::Body;
    use api::v1::region::{
        BulkInsertRequest, DeleteRequest, DeleteRequests, FlushRequest, InsertRequest,
        InsertRequests,
    };
    use api::v1::value::ValueData;
    use api::v1::{
        ColumnDataType, ColumnSchema as ApiColumnSchema, PartitionExprVersion, Row as ApiRow,
        Rows as ApiRows, Value as ApiValue,
    };
    use bytes::Bytes;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{COMMENT_KEY, ColumnDefaultConstraint, Metadata};
    use datatypes::value::Value;
    use session::write_progress::WriteProgress;

    use super::*;
    use crate::write_queue::ledger::{MemoryBudget, ReservedComponents};

    const TEST_TABLE_ID: u32 = 1024;

    /// Partition-expression version the standard fixture routes with, as
    /// partitioned production routing does. The request is the only copy.
    const TEST_PARTITION_EXPR_VERSION: u64 = 2;

    /// Flat allowances the admission layer would add to the split estimates.
    /// Their values are admission policy; tests use them only to keep the
    /// request and record charges distinguishable.
    const TEST_REQUEST_ALLOWANCE: u64 = 24;
    const TEST_RECORD_ALLOWANCE: u64 = 40;

    fn insert_request(region_ids: &[RegionId]) -> RegionRequest {
        insert_request_at_version(region_ids, Some(TEST_PARTITION_EXPR_VERSION))
    }

    fn insert_request_at_version(region_ids: &[RegionId], version: Option<u64>) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Inserts(InsertRequests {
                requests: region_ids
                    .iter()
                    .map(|region_id| InsertRequest {
                        region_id: region_id.as_u64(),
                        rows: None,
                        partition_expr_version: version.map(|value| PartitionExprVersion { value }),
                        skip_wal: false,
                    })
                    .collect(),
            })),
        }
    }

    fn delete_request(region_ids: &[RegionId]) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Deletes(DeleteRequests {
                requests: region_ids
                    .iter()
                    .map(|region_id| DeleteRequest {
                        region_id: region_id.as_u64(),
                        ..Default::default()
                    })
                    .collect(),
            })),
        }
    }

    /// Builds a bulk-insert request body that `Record::new` rejects as
    /// unsupported without inspecting its body.
    fn bulk_insert_request(region_id: RegionId) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::BulkInsert(BulkInsertRequest {
                region_id: region_id.as_u64(),
                ..Default::default()
            })),
        }
    }

    fn build_rows(values: &[i32]) -> ApiRows {
        ApiRows {
            schema: vec![ApiColumnSchema {
                column_name: "value".to_string(),
                datatype: ColumnDataType::Int32 as i32,
                ..Default::default()
            }],
            rows: values
                .iter()
                .map(|value| ApiRow {
                    values: vec![ApiValue {
                        value_data: Some(ValueData::I32Value(*value)),
                    }],
                })
                .collect(),
        }
    }

    fn insert_request_with_rows_at_version(
        region_ids: &[RegionId],
        row_counts: &[usize],
        version: Option<u64>,
    ) -> RegionRequest {
        assert_eq!(region_ids.len(), row_counts.len());
        RegionRequest {
            header: None,
            body: Some(Body::Inserts(InsertRequests {
                requests: region_ids
                    .iter()
                    .zip(row_counts)
                    .map(|(region_id, count)| InsertRequest {
                        region_id: region_id.as_u64(),
                        rows: Some(build_rows(&vec![0; *count])),
                        partition_expr_version: version.map(|value| PartitionExprVersion { value }),
                        skip_wal: false,
                    })
                    .collect(),
            })),
        }
    }

    fn insert_request_with_rows(region_ids: &[RegionId], row_counts: &[usize]) -> RegionRequest {
        insert_request_with_rows_at_version(
            region_ids,
            row_counts,
            Some(TEST_PARTITION_EXPR_VERSION),
        )
    }

    fn attribution_with_progress(rows: usize) -> WriteAttribution {
        WriteAttribution::new(rows, Some(Arc::new(WriteProgress::default())))
    }

    fn shared_guard_vec(shared: &SharedCharge) -> Vec<SharedCharge> {
        vec![Arc::clone(shared)]
    }

    fn insert_version(request: &RegionRequest) -> Option<u64> {
        match &request.body {
            Some(Body::Inserts(inserts)) => inserts.requests[0]
                .partition_expr_version
                .map(|version| version.value),
            _ => panic!("expected an insert request"),
        }
    }

    fn record_init_for(
        request: RegionRequest,
        charge: RecordCharge,
        retry_budget: Duration,
    ) -> RecordInit {
        RecordInit {
            first_peer: Peer {
                id: 1,
                addr: "127.0.0.1:4001".to_string(),
            },
            first_round_ordinal: 7,
            peer_batch_slot: 3,
            first_round_outcome: FirstRoundOutcome::RetryableFailure,
            retry_hint: RetryHint::Retryable,
            attribution: Default::default(),
            request,
            plan_meta: PlanMeta {
                table: TableIdent {
                    table_id: TEST_TABLE_ID,
                    version: 0,
                },
                route_version: 1,
                columns: Vec::new(),
            },
            replay_policy: ReplayPolicy {
                engine: "mito".to_string(),
                append_mode: false,
                instant_ttl: false,
                primary_key_encoding: PrimaryKeyEncoding::Dense,
                flow_decision: FlowDecision::NonFlow,
            },
            retry_budget,
            charge,
        }
    }

    fn record_init(charge: RecordCharge, retry_budget: Duration) -> RecordInit {
        record_init_for(
            insert_request(&[RegionId::new(TEST_TABLE_ID, 1)]),
            charge,
            retry_budget,
        )
    }

    fn estimated_charge(
        exclusive_bytes: u64,
        record_bytes: u64,
        shared: Vec<SharedCharge>,
    ) -> RecordCharge {
        RecordCharge::Estimated {
            exclusive_bytes,
            record_bytes,
            shared,
        }
    }

    fn record_with_shared(
        exclusive_bytes: u64,
        record_bytes: u64,
        shared: Vec<SharedCharge>,
    ) -> Record {
        record_with_charge(estimated_charge(exclusive_bytes, record_bytes, shared))
    }

    fn record_with_charge(charge: RecordCharge) -> Record {
        Record::new(record_init(charge, Duration::from_secs(60))).unwrap()
    }

    fn plan_meta_with_binary_default(payload: Bytes) -> PlanMeta {
        PlanMeta {
            table: TableIdent {
                table_id: TEST_TABLE_ID,
                version: 0,
            },
            route_version: 1,
            columns: vec![ColumnCompatibility {
                column_id: 1,
                schema: ColumnSchema::new("payload", ConcreteDataType::binary_datatype(), true)
                    .with_default_constraint(Some(ColumnDefaultConstraint::Value(Value::Binary(
                        payload.into(),
                    ))))
                    .unwrap(),
                semantic_type: SemanticType::Field,
            }],
        }
    }

    #[test]
    fn test_record_new_rejection_releases_shared_charges() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let cases = [
            (
                "inconsistent retry evidence",
                {
                    let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
                    init.first_round_outcome = FirstRoundOutcome::RetryableFailure;
                    init.retry_hint = RetryHint::NonRetryable;
                    init
                },
                RecordInitError::InconsistentRetryEvidence,
            ),
            (
                "unsupported request",
                record_init_for(
                    delete_request(&[region_id]),
                    RecordCharge::Unmeasurable,
                    Duration::from_secs(60),
                ),
                RecordInitError::UnsupportedRequest,
            ),
            (
                "attribution row-count mismatch",
                {
                    let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
                    init.request = insert_request_with_rows(&[region_id], &[3]);
                    init.attribution = attribution_with_progress(2);
                    init
                },
                RecordInitError::AttributionRowCountMismatch {
                    expected: 3,
                    actual: 2,
                },
            ),
        ];

        for (name, mut init, expected_error) in cases {
            let ledger = MemoryBudget::new(u64::MAX, 10);
            let shared = Arc::new(ledger.reserve(50).unwrap());
            init.charge = estimated_charge(10, 20, shared_guard_vec(&shared));

            assert_eq!(Record::new(init).unwrap_err(), expected_error, "{name}");
            // Rejection consumes the initializer, which drops its shared guard.
            assert_eq!(ledger.retained_bytes(), 50, "{name}");
            drop(shared);
            assert_eq!(ledger.retained_bytes(), 0, "{name}");
            assert_eq!(ledger.retained_records(), 0, "{name}");
        }
    }

    #[test]
    fn test_record_new_accepts_single_region_insert_and_preserves_request_version() {
        for (name, version) in [
            ("routed version", Some(TEST_PARTITION_EXPR_VERSION)),
            ("absent version", None),
        ] {
            let region_id = RegionId::new(TEST_TABLE_ID, 9);
            let init = record_init_for(
                insert_request_at_version(&[region_id], version),
                RecordCharge::Unmeasurable,
                Duration::from_secs(60),
            );

            let mut record = Record::new(init).unwrap();

            assert_eq!(record.region_id(), region_id, "{name}");
            let stored = record.request.as_ref().expect("record owns the request");
            assert_eq!(
                insert_version(&stored.request),
                version,
                "{name}: record must preserve the request it was given"
            );

            let ledger = MemoryBudget::new(u64::MAX, 10);
            let retained = record.retain_request(ledger.reserve(1).unwrap()).unwrap();
            drop(record);
            assert_eq!(insert_version(retained.request()), version, "{name}");
        }
    }

    #[test]
    fn test_record_new_rejects_unsupported_request_types() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let other_region_id = RegionId::new(TEST_TABLE_ID + 1, 2);
        let cases = [
            (
                "flush",
                RegionRequest {
                    header: None,
                    body: Some(Body::Flush(FlushRequest {
                        region_id: region_id.as_u64(),
                    })),
                },
            ),
            (
                "empty body",
                RegionRequest {
                    header: None,
                    body: None,
                },
            ),
            ("delete", delete_request(&[region_id])),
            (
                "multi-region delete",
                delete_request(&[region_id, other_region_id]),
            ),
            ("bulk insert", bulk_insert_request(region_id)),
        ];

        for (name, request) in cases {
            let init =
                record_init_for(request, RecordCharge::Unmeasurable, Duration::from_secs(60));
            assert_eq!(
                Record::new(init).unwrap_err(),
                RecordInitError::UnsupportedRequest,
                "{name}"
            );
        }
    }

    #[test]
    fn test_record_new_rejects_empty_or_multi_region_insert() {
        let regions = [
            RegionId::new(TEST_TABLE_ID, 1),
            RegionId::new(TEST_TABLE_ID, 2),
        ];
        let cases = [
            ("empty insert", insert_request(&[])),
            ("multi-region insert", insert_request(&regions)),
            (
                "duplicate-region insert",
                insert_request(&[regions[0], regions[0]]),
            ),
        ];

        for (name, request) in cases {
            let init =
                record_init_for(request, RecordCharge::Unmeasurable, Duration::from_secs(60));
            assert_eq!(
                Record::new(init).unwrap_err(),
                RecordInitError::NotSingleRegionRequest,
                "{name}"
            );
        }
    }

    /// A shared payload that reports the budget state observed at the moment
    /// it is dropped, so a test can check whether the shared charge covering
    /// it was still reserved.
    struct BudgetProbePayload {
        data: Vec<u8>,
        budget: MemoryBudget,
        dropped: Arc<AtomicBool>,
        expected_retained_bytes: u64,
    }

    impl AsRef<[u8]> for BudgetProbePayload {
        fn as_ref(&self) -> &[u8] {
            &self.data
        }
    }

    impl Drop for BudgetProbePayload {
        fn drop(&mut self) {
            // The shared charge covers this payload. Releasing the charge
            // first would make the budget look free while the payload still
            // exists.
            assert_eq!(
                self.budget.retained_bytes(),
                self.expected_retained_bytes,
                "shared payload dropped after a charge covering it was released"
            );
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn test_record_new_accepts_untracked_insert_without_row_count_check() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let cases = [
            ("default attribution", WriteAttribution::default(), 0),
            (
                "untracked spans without progress",
                WriteAttribution::new(2, None),
                2,
            ),
        ];

        for (name, attribution, row_count) in cases {
            let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
            init.request = insert_request_with_rows(&[region_id], &[3]);
            init.attribution = attribution;

            let record = Record::new(init).unwrap();

            assert!(!record.attribution().is_tracked(), "{name}");
            assert_eq!(record.attribution().row_count(), row_count, "{name}");
        }
    }

    #[test]
    fn test_record_new_accepts_unconfirmed_insert_with_write_progress() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let progress = Arc::new(WriteProgress::default());
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_with_rows(&[region_id], &[3]);
        // Remote Write v2 can carry progress through an untracked execution
        // path; progress presence alone is not a confirmed-write marker.
        init.attribution = WriteAttribution::new(3, Some(Arc::clone(&progress)));

        let record = Record::new(init).unwrap();

        assert!(record.attribution().is_tracked());
        assert_eq!(record.attribution().row_count(), 3);
        record.attribution().record(3).unwrap();
        assert_eq!(progress.written(), 3);
    }

    #[test]
    fn test_record_new_accepts_mixed_attribution_and_tracks_only_owned_rows() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let progress = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(2, Some(Arc::clone(&progress)));
        attribution.extend(WriteAttribution::new(1, None));
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_with_rows(&[region_id], &[3]);
        init.attribution = attribution;

        let record = Record::new(init).unwrap();

        assert!(record.attribution().is_tracked());
        assert_eq!(record.attribution().try_row_count().unwrap(), 3);
        record.attribution().record(3).unwrap();
        assert_eq!(progress.written(), 2);
    }

    #[test]
    fn test_record_new_rejects_row_count_mismatch_with_progress() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mixed_progress = Arc::new(WriteProgress::default());
        let mut mixed = WriteAttribution::new(2, Some(mixed_progress));
        mixed.extend(WriteAttribution::new(2, None));
        let cases = [
            ("fewer rows", attribution_with_progress(2), 3, 2),
            ("more rows", attribution_with_progress(5), 3, 5),
            ("mixed rows", mixed, 3, 4),
        ];

        for (name, attribution, expected, actual) in cases {
            let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
            init.request = insert_request_with_rows(&[region_id], &[3]);
            init.attribution = attribution;

            assert_eq!(
                Record::new(init).unwrap_err(),
                RecordInitError::AttributionRowCountMismatch { expected, actual },
                "{name}"
            );
        }
    }

    #[test]
    fn test_record_new_rejects_overflowing_attribution() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let first = Arc::new(WriteProgress::default());
        let second = Arc::new(WriteProgress::default());
        let untracked = {
            let mut attribution = WriteAttribution::new(usize::MAX, None);
            attribution.extend(WriteAttribution::new(1, None));
            attribution
        };
        let with_progress = {
            let mut attribution = WriteAttribution::new(usize::MAX, Some(Arc::clone(&first)));
            attribution.extend(WriteAttribution::new(1, Some(Arc::clone(&second))));
            attribution
        };
        let cases = [
            ("untracked attribution", untracked),
            ("attribution with progress", with_progress),
        ];

        for (name, attribution) in cases {
            let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
            init.request = insert_request_with_rows(&[region_id], &[3]);
            init.attribution = attribution;

            assert_eq!(
                Record::new(init).unwrap_err(),
                RecordInitError::AttributionRowCountOverflow,
                "{name}"
            );
        }
        // Construction never records progress.
        assert_eq!(first.written(), 0);
        assert_eq!(second.written(), 0);
    }

    #[test]
    fn test_record_preserves_planning_metadata() {
        let region_id = RegionId::new(2048, 5);
        let first_peer = Peer {
            id: 9,
            addr: "127.0.0.1:4011".to_string(),
        };
        let partition_expr_version = 13;
        let plan_meta = PlanMeta {
            table: TableIdent {
                table_id: 2048,
                version: 42,
            },
            route_version: 11,
            columns: vec![
                ColumnCompatibility {
                    column_id: 3,
                    schema: ColumnSchema::new("host", ConcreteDataType::string_datatype(), false)
                        .with_metadata(Metadata::from([(
                            COMMENT_KEY.to_string(),
                            "host tag".to_string(),
                        )])),
                    semantic_type: SemanticType::Tag,
                },
                ColumnCompatibility {
                    column_id: 4,
                    schema: ColumnSchema::new(
                        "ts",
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    )
                    .with_time_index(true),
                    semantic_type: SemanticType::Timestamp,
                },
                ColumnCompatibility {
                    column_id: 7,
                    schema: ColumnSchema::new("value", ConcreteDataType::float64_datatype(), true)
                        .with_default_constraint(Some(ColumnDefaultConstraint::Value(Value::from(
                            0.0_f64,
                        ))))
                        .unwrap(),
                    semantic_type: SemanticType::Field,
                },
            ],
        };
        let replay_policy = ReplayPolicy {
            engine: "metric".to_string(),
            append_mode: true,
            instant_ttl: true,
            primary_key_encoding: PrimaryKeyEncoding::Sparse,
            flow_decision: FlowDecision::FlowSource,
        };
        let progress = Arc::new(WriteProgress::default());
        let attribution = WriteAttribution::new(4, Some(Arc::clone(&progress)));

        // Every value below differs from the standard fixture, so a reset,
        // omission or overwrite during construction is observable.
        let init = RecordInit {
            first_peer: first_peer.clone(),
            first_round_ordinal: 5,
            peer_batch_slot: 2,
            first_round_outcome: FirstRoundOutcome::RetryableFailure,
            retry_hint: RetryHint::Retryable,
            attribution,
            // A non-default routed version, as partitioned production routing
            // produces. The record preserves it with the request.
            request: insert_request_with_rows_at_version(
                &[region_id],
                &[4],
                Some(partition_expr_version),
            ),
            plan_meta: plan_meta.clone(),
            replay_policy: replay_policy.clone(),
            retry_budget: Duration::from_secs(60),
            charge: estimated_charge(10, 20, Vec::new()),
        };

        let record = Record::new(init).unwrap();

        assert_eq!(record.region_id(), region_id);
        assert_eq!(record.first_peer(), &first_peer);
        assert_eq!(record.first_round_ordinal(), 5);
        assert_eq!(record.peer_batch_slot(), 2);
        assert_eq!(record.plan_meta(), &plan_meta);
        assert_eq!(record.replay_policy(), &replay_policy);
        assert_eq!(record.retry_budget(), Duration::from_secs(60));
        assert_eq!(record.exclusive_bytes(), Some(10));
        assert_eq!(record.record_bytes(), Some(20));
        // `WriteAttribution` is not `PartialEq`; its retained row count and the
        // presence of a progress owner distinguish it from the default.
        assert_eq!(record.attribution().row_count(), 4);
        assert!(record.attribution().is_tracked());
        // The record must retain the original progress owner, not a
        // replacement: a successful acknowledgement reaches the object the
        // caller created.
        record.attribution().record(4).unwrap();
        assert_eq!(progress.written(), 4);
    }

    #[test]
    fn test_unadmitted_record_drop_releases_shared_charge() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let shared = Arc::new(ledger.reserve(50).unwrap());
        let record = record_with_shared(10, 20, shared_guard_vec(&shared));
        assert_eq!(Arc::strong_count(&shared), 2);

        // The unadmitted record holds the shared charge; dropping the caller's
        // reference is not enough to release it.
        drop(shared);
        assert_eq!(ledger.retained_bytes(), 50);

        drop(record);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_unadmitted_record_drops_metadata_before_releasing_shared_charge() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let dropped = Arc::new(AtomicBool::new(false));
        let payload = Bytes::from_owner(BudgetProbePayload {
            data: vec![7_u8; 32],
            budget: ledger.clone(),
            dropped: Arc::clone(&dropped),
            // The shared guard is still reserved when the metadata payload
            // drops.
            expected_retained_bytes: 50,
        });
        let mut init = record_init(
            estimated_charge(
                10,
                20,
                // The passed charge is the guard's only owner. An extra clone
                // would keep the reservation alive and hide a wrong order.
                vec![Arc::new(ledger.reserve(50).unwrap())],
            ),
            Duration::from_secs(60),
        );
        init.plan_meta = plan_meta_with_binary_default(payload);

        let record = Record::new(init).unwrap();
        assert_eq!(ledger.retained_bytes(), 50);
        assert!(!dropped.load(Ordering::SeqCst));

        drop(record);

        // The metadata payload dropped while its shared charge was still
        // reserved, and the record's shared guard released the budget only
        // afterwards.
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_record_new_drops_metadata_before_releasing_shared_charge_on_error() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let dropped = Arc::new(AtomicBool::new(false));
        let payload = Bytes::from_owner(BudgetProbePayload {
            data: vec![7_u8; 32],
            budget: ledger.clone(),
            dropped: Arc::clone(&dropped),
            expected_retained_bytes: 50,
        });
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(
            estimated_charge(
                10,
                20,
                // The passed charge is the guard's only owner. An extra clone
                // would keep the reservation alive and hide a wrong order.
                vec![Arc::new(ledger.reserve(50).unwrap())],
            ),
            Duration::from_secs(60),
        );
        init.request = insert_request_with_rows(&[region_id], &[3]);
        init.attribution = attribution_with_progress(2);
        init.plan_meta = plan_meta_with_binary_default(payload);
        assert_eq!(ledger.retained_bytes(), 50);
        assert!(!dropped.load(Ordering::SeqCst));

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountMismatch {
                expected: 3,
                actual: 2,
            }
        );

        // The payload dropped while its shared charge was still reserved, and
        // the consumed guard released the budget only afterwards.
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_retain_request_transfers_request_and_shared_charges_once() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let shared = Arc::new(ledger.reserve(50).unwrap());
        let mut record = record_with_shared(10, 20, shared_guard_vec(&shared));
        assert_eq!(record.shared_charges().len(), 1);
        assert_eq!(record.exclusive_bytes(), Some(10));
        assert_eq!(record.record_bytes(), Some(20));
        assert_eq!(Arc::strong_count(&shared), 2);

        // Model admission: the request charge covers the request estimate plus
        // a flat request-handle allowance chosen by the admission layer.
        let request_charge = ledger.reserve(10 + TEST_REQUEST_ALLOWANCE).unwrap();
        let retained = Arc::new(record.retain_request(request_charge).unwrap());

        // The record keeps its shared guard for metadata; the handle gets its
        // own clone. The record no longer owns the request allocation.
        assert_eq!(record.shared_charges().len(), 1);
        assert_eq!(Arc::strong_count(&shared), 3);
        let request_weak = retained.request_weak();
        assert_eq!(request_weak.strong_count(), 1);
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);

        // A second transfer fails and builds no handle. The charge it was
        // given is dropped, releasing that reservation.
        let retry_charge = ledger.reserve(7).unwrap();
        assert!(matches!(
            record.retain_request(retry_charge),
            Err(RetainRequestError::RequestAlreadyRetained)
        ));
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);
        assert_eq!(record.exclusive_bytes(), Some(10));
        assert_eq!(record.record_bytes(), Some(20));
        assert_eq!(record.shared_charges().len(), 1);
        assert_eq!(Arc::strong_count(&shared), 3);

        let rpc_copy = Arc::clone(&retained);
        assert_eq!(request_weak.strong_count(), 1);
        // Drop the caller's shared reference; the record and handle each keep
        // one clone.
        drop(shared);
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);

        // Either lifetime can end first. Dropping the record leaves the
        // retained request and its guards charged and usable.
        drop(record);
        assert_eq!(request_weak.strong_count(), 1);
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);
        assert!(retained.request().body.is_some());

        // Dropping one handle keeps the charge while the clone still reaches
        // the request allocation.
        drop(retained);
        assert_eq!(request_weak.strong_count(), 1);
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);

        // The last handle destroys the request allocation and releases the
        // shared guard and request charge exactly once.
        drop(rpc_copy);
        assert_eq!(request_weak.strong_count(), 0);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_records_share_one_shared_charge_until_the_last_owner_drops() {
        const PAYLOAD_LEN: usize = 4096;
        let request_bytes = 10 + TEST_REQUEST_ALLOWANCE;
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let shared = Arc::new(ledger.reserve(PAYLOAD_LEN as u64).unwrap());
        let shared_weak = Arc::downgrade(&shared);
        let dropped = Arc::new(AtomicBool::new(false));
        // A v1 insert request owns its buffers directly, so the shared
        // ref-counted allocation lives in PlanMeta. Both records reach it
        // through a Bytes clone and its guards.
        let payload = Bytes::from_owner(BudgetProbePayload {
            data: vec![7_u8; PAYLOAD_LEN],
            budget: ledger.clone(),
            dropped: Arc::clone(&dropped),
            // The last record's metadata drops before its shared guard, while
            // the shared charge is still reserved.
            expected_retained_bytes: PAYLOAD_LEN as u64,
        });

        let mut first_init = record_init(
            estimated_charge(10, 20, shared_guard_vec(&shared)),
            Duration::from_secs(60),
        );
        first_init.plan_meta = plan_meta_with_binary_default(payload.clone());
        let mut first = Record::new(first_init).unwrap();
        let mut second_init = record_init(
            estimated_charge(10, 20, shared_guard_vec(&shared)),
            Duration::from_secs(60),
        );
        second_init.plan_meta = plan_meta_with_binary_default(payload);
        let mut second = Record::new(second_init).unwrap();

        // One caller guard plus one per record; both records clone the same
        // Bytes allocation.
        assert_eq!(shared_weak.strong_count(), 3);
        assert_eq!(ledger.retained_bytes(), PAYLOAD_LEN as u64);
        assert!(!dropped.load(Ordering::SeqCst));

        let first_charge = ledger.reserve(request_bytes).unwrap();
        let first_handle = first.retain_request(first_charge).unwrap();
        let second_charge = ledger.reserve(request_bytes).unwrap();
        let second_handle = second.retain_request(second_charge).unwrap();
        let second_request_weak = second_handle.request_weak();

        // Each retained handle adds a shared-guard clone without another
        // reservation for the payload.
        assert_eq!(shared_weak.strong_count(), 5);
        assert_eq!(
            ledger.retained_bytes(),
            PAYLOAD_LEN as u64 + 2 * request_bytes
        );
        drop(shared);

        // The records' metadata keeps the shared allocation alive after its
        // local owner is gone.
        assert_eq!(shared_weak.strong_count(), 4);
        assert!(!dropped.load(Ordering::SeqCst));

        // Releasing one handle releases only its request charge and shared
        // guard clone. Releasing the first record leaves the second record
        // and handle as owners.
        drop(first_handle);
        assert_eq!(shared_weak.strong_count(), 3);
        assert_eq!(ledger.retained_bytes(), PAYLOAD_LEN as u64 + request_bytes);
        assert!(!dropped.load(Ordering::SeqCst));
        drop(first);
        assert_eq!(shared_weak.strong_count(), 2);
        assert_eq!(ledger.retained_bytes(), PAYLOAD_LEN as u64 + request_bytes);
        assert!(!dropped.load(Ordering::SeqCst));

        // The last handle can go first: its request allocation and request
        // charge drop while the remaining record still owns metadata and the
        // one shared charge.
        drop(second_handle);
        assert_eq!(second_request_weak.strong_count(), 0);
        assert_eq!(shared_weak.strong_count(), 1);
        assert_eq!(ledger.retained_bytes(), PAYLOAD_LEN as u64);
        assert!(!dropped.load(Ordering::SeqCst));

        // The last record destroys the shared allocation while its guard is
        // still reserved, then releases the guard.
        drop(second);
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(shared_weak.strong_count(), 0);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_retained_request_keeps_shared_charge_alive_after_record_drops_metadata() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let dropped = Arc::new(AtomicBool::new(false));
        let request_bytes = 10 + TEST_REQUEST_ALLOWANCE;
        let record_bytes = 20 + TEST_RECORD_ALLOWANCE;
        let payload = Bytes::from_owner(BudgetProbePayload {
            data: vec![7_u8; 32],
            budget: ledger.clone(),
            dropped: Arc::clone(&dropped),
            // The shared guard, request charge and record charge are still
            // reserved when the metadata payload drops.
            expected_retained_bytes: 50 + request_bytes + record_bytes,
        });
        let mut init = record_init(
            estimated_charge(
                10,
                20,
                // The retained handle below becomes the guard's remaining owner
                // after the record drops.
                vec![Arc::new(ledger.reserve(50).unwrap())],
            ),
            Duration::from_secs(60),
        );
        init.plan_meta = plan_meta_with_binary_default(payload);
        let mut record = Record::new(init).unwrap();
        let request_charge = ledger.reserve(request_bytes).unwrap();
        let record_charge = ledger.reserve(record_bytes).unwrap();
        let retained = record.retain_request(request_charge).unwrap();
        assert_eq!(ledger.retained_bytes(), 50 + request_bytes + record_bytes);
        assert!(!dropped.load(Ordering::SeqCst));

        // Dropping the record destroys metadata while the retained handle
        // still owns the request allocation and its shared guards.
        drop(record);
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(ledger.retained_bytes(), 50 + request_bytes + record_bytes);
        assert!(retained.request().body.is_some());

        // The owner releases the record charge after the record is gone.
        drop(record_charge);
        assert_eq!(ledger.retained_bytes(), 50 + request_bytes);

        drop(retained);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_retained_request_drop_first_keeps_record_metadata_and_shared_charge() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let shared = Arc::new(ledger.reserve(50).unwrap());
        let request_bytes = 10 + TEST_REQUEST_ALLOWANCE;
        let record_bytes = 20 + TEST_RECORD_ALLOWANCE;
        let dropped = Arc::new(AtomicBool::new(false));
        let payload = Bytes::from_owner(BudgetProbePayload {
            data: vec![7_u8; 32],
            budget: ledger.clone(),
            dropped: Arc::clone(&dropped),
            expected_retained_bytes: 50 + record_bytes,
        });
        let mut init = record_init(
            estimated_charge(10, 20, shared_guard_vec(&shared)),
            Duration::from_secs(60),
        );
        init.plan_meta = plan_meta_with_binary_default(payload);
        let mut record = Record::new(init).unwrap();
        drop(shared);

        let ReservedComponents {
            request,
            record: record_charge,
            completion,
            record_slot,
        } = ledger
            .reserve_components(request_bytes, record_bytes, 0)
            .unwrap();
        drop(completion);
        drop(record_slot);
        let retained = record.retain_request(request).unwrap();
        let request_weak = retained.request_weak();
        assert_eq!(ledger.retained_bytes(), 50 + request_bytes + record_bytes);

        // The retained handle can end first: its request charge is released
        // while the record still owns its metadata and shared guard.
        drop(retained);
        assert_eq!(request_weak.strong_count(), 0);
        assert_eq!(ledger.retained_bytes(), 50 + record_bytes);
        assert!(!dropped.load(Ordering::SeqCst));

        // Dropping the record destroys metadata while its shared guard is
        // still reserved, then releases the record's shared guard.
        drop(record);
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(ledger.retained_bytes(), record_bytes);

        drop(record_charge);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_unmeasurable_record_retains_request_and_releases_on_last_handle() {
        let mut record = record_with_charge(RecordCharge::Unmeasurable);
        let request_weak = Arc::downgrade(
            &record
                .request
                .as_ref()
                .expect("record owns its request")
                .request,
        );
        assert_eq!(record.exclusive_bytes(), None);
        assert_eq!(record.record_bytes(), None);
        assert!(record.shared_charges().is_empty());
        assert_eq!(request_weak.strong_count(), 1);

        let ledger = MemoryBudget::new(u64::MAX, 10);
        let retained = record.retain_request(ledger.reserve(1).unwrap()).unwrap();
        assert!(record.request.is_none());
        assert_eq!(record.exclusive_bytes(), None);
        assert_eq!(record.record_bytes(), None);
        assert_eq!(ledger.retained_bytes(), 1);

        drop(record);
        assert_eq!(ledger.retained_bytes(), 1);
        assert_eq!(request_weak.strong_count(), 1);
        assert!(retained.request().body.is_some());

        drop(retained);
        assert_eq!(request_weak.strong_count(), 0);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_first_round_outcome_and_retry_hint_are_independent() {
        // Both facts are retained verbatim and can legitimately disagree; the
        // record layer does not derive one from the other.
        let accepted = [
            (FirstRoundOutcome::NotSubmitted, RetryHint::NonRetryable),
            (FirstRoundOutcome::NotSubmitted, RetryHint::Retryable),
            (
                FirstRoundOutcome::NotSubmitted,
                RetryHint::RetryAfterRouteRefresh,
            ),
            (FirstRoundOutcome::RetryableFailure, RetryHint::Retryable),
            (
                FirstRoundOutcome::RetryableFailure,
                RetryHint::RetryAfterRouteRefresh,
            ),
            (FirstRoundOutcome::Unknown, RetryHint::Retryable),
            (
                FirstRoundOutcome::Unknown,
                RetryHint::RetryAfterRouteRefresh,
            ),
        ];
        for (first_round_outcome, retry_hint) in accepted {
            let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
            init.first_round_outcome = first_round_outcome;
            init.retry_hint = retry_hint;
            let record = Record::new(init).unwrap();

            assert_eq!(record.first_round_outcome(), first_round_outcome);
            assert_eq!(record.retry_hint(), retry_hint);
        }

        // A retryable failure or an unknown submission with a non-retryable
        // hint is not a queue candidate; construction rejects it.
        let rejected = [
            (FirstRoundOutcome::RetryableFailure, RetryHint::NonRetryable),
            (FirstRoundOutcome::Unknown, RetryHint::NonRetryable),
        ];
        for (first_round_outcome, retry_hint) in rejected {
            let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
            init.first_round_outcome = first_round_outcome;
            init.retry_hint = retry_hint;
            assert_eq!(
                Record::new(init).unwrap_err(),
                RecordInitError::InconsistentRetryEvidence
            );
        }
    }
}
