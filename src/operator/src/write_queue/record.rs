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
use std::sync::Arc;
use std::time::{Duration, Instant};

use api::v1::SemanticType;
use api::v1::region::RegionRequest;
use common_error::ext::RetryHint;
use common_meta::peer::Peer;
use datatypes::schema::ColumnSchema;
use store_api::codec::PrimaryKeyEncoding;
use store_api::storage::{ColumnId, RegionId};
use table::metadata::TableIdent;

use crate::write_dispatcher::{WriteAttribution, write_region_id};
use crate::write_queue::ledger::ChargeGuard;
use crate::write_queue::settlement::FinalSettlement;

/// Identifies one queued record for the lifetime of the admission that
/// assigned it and that admission's clones.
///
/// Ids are unique within that admission and are never reused there; once its
/// counter is exhausted, admission is rejected instead of wrapping. Ids are
/// not global or process-wide identifiers: independently constructed
/// admissions allocate from separate counters, so ids assigned by different
/// admissions may collide, even when those admissions share one ledger.
pub type EntryId = u64;

/// The first-round outcome retained for a queue candidate.
///
/// This is evidence about the original RPC attempt only. It informs replay
/// routing and is not a replay-stage settlement: nothing here maps to
/// [`FinalSettlement`](crate::write_queue::FinalSettlement), and PR1, which
/// submits no replay, never promotes these states into one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstRoundDisposition {
    /// The request was definitely submitted and failed with a retryable error.
    ObservedRetryableFailure,
    /// The request was definitely not submitted.
    FirstRoundNotSubmitted,
    /// The request may have been submitted, but its outcome is unknown.
    FirstRoundUnknown,
}

/// The planning-time flow decision retained by a queued record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowDecision {
    /// The region request does not belong to a flow.
    NonFlow,
    /// The region request belongs to a flow source.
    FlowSource,
}

/// Immutable planning decisions needed to replay a region request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayPolicy {
    /// The region engine selected at planning time.
    pub engine: String,
    /// Whether the region uses append mode.
    pub append_mode: bool,
    /// Whether the table has instant TTL enabled.
    pub instant_ttl: bool,
    /// The primary-key encoding used by the planned request.
    pub primary_key_encoding: PrimaryKeyEncoding,
    /// Whether the request belongs to a flow source.
    pub flow_decision: FlowDecision,
}

/// The planning-time view of one column used by replay compatibility checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnCompatibility {
    /// The column id observed at planning time.
    pub column_id: ColumnId,
    /// The planning-time column schema. Its `name` is the authoritative column
    /// name.
    pub schema: ColumnSchema,
    /// The semantic type retained separately from [`ColumnSchema`].
    pub semantic_type: SemanticType,
}

/// Planning-time schema and route identity retained for same-region replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatibilitySidecar {
    /// The authoritative planning-time table identity. Admission requires its
    /// table id to match the record's [`Record::region_id`]; `version` is
    /// retained but not compared at admission.
    pub table: TableIdent,
    /// The route version used to build the original region request.
    pub route_version: u64,
    /// The partition-expression version used at planning time.
    pub partition_expr_version: u64,
    /// Planning-time column compatibility in the table schema's natural order.
    /// The column name is stored once, in [`ColumnCompatibility::schema`].
    pub columns: Vec<ColumnCompatibility>,
}

/// A charge reserved by the ledger and possibly shared by several records.
///
/// The reservation must cover the shared backing allocation and the
/// `Arc<ChargeGuard>` wrapper allocation; the wrapper is not free. Cloning the
/// `Arc` only increments its reference count and allocates nothing. The charge
/// is counted once and released only when the last reference is dropped.
pub type SharedCharge = Arc<ChargeGuard>;

/// The retained-charge estimate supplied when a record is constructed.
///
/// The estimate is caller-provided; the ledger accounts for the supplied value
/// but does not measure allocations or verify its accuracy. Under-reporting
/// can let retained memory exceed the byte budget.
#[derive(Debug)]
pub enum RecordCharge {
    /// The caller can account for every retained allocation of this record.
    Estimated {
        /// Conservative estimate of the dynamic memory owned exclusively by
        /// this record. [`Record::new`] wraps the caller's `RegionRequest` in
        /// an `Arc`, so the estimate covers the complete `Arc<RegionRequest>`
        /// allocation: the `Arc` control block (strong and weak counts), the
        /// inline `RegionRequest` value, and every nested heap allocation
        /// (insert and delete chains, bulk requests, and their row data). It
        /// also covers the record-only dynamic allocations: the
        /// `first_peer.addr` string buffer, the sidecar's column vector and
        /// the heap allocations inside each column schema, the planned
        /// policy's `engine` string, the row-attribution span vector, and the
        /// backing buffer of the `shared` guard vector. It excludes every
        /// allocation represented by a [`SharedCharge`], which is charged once
        /// through that shared guard instead.
        ///
        /// Estimate each dynamically sized buffer by its retained capacity,
        /// not by its current length: use `String::capacity` and
        /// `Vec::capacity`. Allocator metadata and usable-size rounding are
        /// outside this model and must not be added.
        ///
        /// The fixed overheads cover object layouts and no dynamic
        /// allocation; those layouts must not be counted here again. The
        /// per-record overhead covers the inline
        /// [`AdmittedRecord`](crate::write_queue::AdmittedRecord) value. The
        /// per-request overhead covers the `Arc<RetainedRequest>` allocation
        /// (control block plus inline [`RetainedRequest`] handle) but not the
        /// `Arc<RegionRequest>` allocation that handle references. The
        /// per-completion overhead covers the `Arc<CompletionEntry>`
        /// allocation (control block plus inline entry). Inline fields and
        /// `Vec` headers likewise must not be counted. A `WriteProgress` that
        /// the attribution shares with code outside the queue is not
        /// exclusively owned: the caller should not count it here, and may
        /// represent its backing allocation with a [`SharedCharge`] instead.
        ///
        /// This aggregate covers both request-owned allocations (the retained
        /// request and its nested body) and record-only allocations (the
        /// sidecar, policy string, attribution spans and guard buffer). The
        /// caller supplies one number, so the ledger does not split it: it is
        /// charged with the retained-request handle, the longer-lived owner,
        /// because that owner can keep the request allocation alive after the
        /// record is settled. This is conservative: record-only portions stay
        /// charged until the last request handle drops even though that memory
        /// is already freed, so the ledger may reject with
        /// [`RejectReason::FullBytes`](crate::write_queue::RejectReason::FullBytes)
        /// earlier than the actual retained bytes require. Splitting the
        /// aggregate by ownership is a later optimization; releasing part of
        /// it early could release a request-owned charge while the request is
        /// still reachable.
        ///
        /// The estimate is caller-provided and unverified: under-reporting can
        /// let retained memory exceed the byte budget. PR1 itself constructs
        /// no `RecordInit` outside tests, so the integration that does must
        /// supply a complete estimate; PR1 cannot prove completeness.
        exclusive_bytes: u64,
        /// Guards for allocations shared with other queue records. Each guard
        /// must belong to the admitting ledger. The reservation that created
        /// the guard covers the shared backing allocation and its
        /// `Arc<ChargeGuard>` wrapper; the shared charge is counted once for
        /// all holders, not in `exclusive_bytes`, and is released by the last
        /// reference. Cloning a guard does not allocate.
        shared: Vec<SharedCharge>,
    },
    /// The caller cannot provide a safe estimate for the retained charge;
    /// admission must fail closed.
    Unmeasurable,
}

impl RecordCharge {
    fn exclusive_bytes(&self) -> Option<u64> {
        match self {
            Self::Estimated {
                exclusive_bytes, ..
            } => Some(*exclusive_bytes),
            Self::Unmeasurable => None,
        }
    }
}

/// A retained request handle that keeps the request-owned charge alive with
/// the request allocation it charges.
///
/// The handle is the only way replay may obtain the request after admission;
/// the raw `Arc<RegionRequest>` is never exposed, so every owner of the
/// request allocation also owns its charge. Cloning an `Arc<RetainedRequest>`
/// shares one accounted allocation; dropping the last clone releases the
/// request reference before the charge, so the ledger cannot release the
/// request-owned charge while the request allocation is still retained.
///
/// The charge covers the caller's exclusive estimate and the per-request
/// overhead. The estimate includes the complete `Arc<RegionRequest>`
/// allocation this handle references: its control block, the inline
/// `RegionRequest`, and all nested heap data. The per-request overhead covers
/// only the `Arc<RetainedRequest>` allocation itself, not that referenced
/// request allocation. Record-owned overhead is released separately when the
/// record is settled.
///
/// The charge does not follow copies of the request data. [`Self::request`]
/// only borrows the retained allocation; a caller that deep-copies a
/// `RegionRequest` (for example to give a transport a distinct buffer) creates
/// memory owned by that caller, outside this charge. Transport-layer and
/// replay-time copies are outside PR1's accounting and must be bounded by the
/// component that creates them.
pub struct RetainedRequest {
    /// Declared before the charge so the last clone drops the request
    /// reference before releasing the charge.
    request: Arc<RegionRequest>,
    _request_charge: ChargeGuard,
}

impl RetainedRequest {
    fn new(request: Arc<RegionRequest>, request_charge: ChargeGuard) -> Self {
        Self {
            request,
            _request_charge: request_charge,
        }
    }

    /// Returns a weak reference to the retained request allocation.
    ///
    /// Test-only: it lets lifecycle tests prove the allocation is destroyed
    /// when the last handle is dropped. It grants no ownership, so it cannot
    /// bypass the charge contract.
    #[cfg(test)]
    pub(crate) fn request_weak(&self) -> std::sync::Weak<RegionRequest> {
        Arc::downgrade(&self.request)
    }

    /// Returns the retained region request payload.
    pub fn request(&self) -> &RegionRequest {
        &self.request
    }
}

/// One original region request and the state needed to replay it.
pub struct Record {
    /// The region targeted by the retained request.
    region_id: RegionId,
    /// The peer that received the original attempt.
    first_peer: Peer,
    /// The ordinal of the original region attempt within the call.
    first_round_ordinal: u32,
    /// The slot of the original attempt within its peer batch.
    peer_batch_slot: u32,
    /// The immutable first-round outcome.
    disposition: FirstRoundDisposition,
    /// The retry hint observed during the first round.
    retry_hint: RetryHint,
    /// Row ownership retained for replay acknowledgement.
    attribution: WriteAttribution,
    /// The original materialized region request.
    request: Arc<RegionRequest>,
    /// Planning-time identity used to validate same-region replay.
    sidecar: CompatibilitySidecar,
    /// Planning decisions that replay must not recompute.
    planned_policy: ReplayPolicy,
    /// The absolute deadline after which no replay may be authorized. Derived
    /// from the admission instant and the retry budget, so admission restarts
    /// it together with the window.
    deadline: Instant,
    /// The retained-charge estimate; taken by [`Record::take_charge`] at
    /// settlement.
    charge: Option<RecordCharge>,
    /// Assigned at admission; `None` before.
    entry_id: Option<EntryId>,
    /// The retry lifetime used to derive the deadline.
    retry_budget: Duration,
}

impl fmt::Debug for Record {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Record")
            .field("region_id", &self.region_id)
            .field("first_peer_id", &self.first_peer.id)
            .field("first_round_ordinal", &self.first_round_ordinal)
            .field("peer_batch_slot", &self.peer_batch_slot)
            .field("disposition", &self.disposition)
            .field("retry_hint", &self.retry_hint)
            .field("attribution", &self.attribution)
            .field("sidecar", &self.sidecar)
            .field("planned_policy", &self.planned_policy)
            .field("deadline", &self.deadline)
            .field("charge", &self.charge)
            .field("entry_id", &self.entry_id)
            .field("request_retained", &true)
            .finish()
    }
}

/// The inputs that are fixed when a region request becomes a queue candidate.
pub struct RecordInit {
    /// The region targeted by the retained request.
    pub region_id: RegionId,
    /// The peer that received the original attempt.
    pub first_peer: Peer,
    /// The ordinal of the original region attempt within the call.
    pub first_round_ordinal: u32,
    /// The slot of the original attempt within its peer batch.
    pub peer_batch_slot: u32,
    /// The immutable first-round outcome.
    pub disposition: FirstRoundDisposition,
    /// The retry hint observed during the first round.
    pub retry_hint: RetryHint,
    /// Row ownership retained for replay acknowledgement.
    pub attribution: WriteAttribution,
    /// The original materialized region request. Ownership is transferred to
    /// the record: the caller must not retain a clone, so the payload charge
    /// can follow the one retained request allocation.
    pub request: RegionRequest,
    /// Planning-time identity used to validate same-region replay.
    pub sidecar: CompatibilitySidecar,
    /// Planning decisions that replay must not recompute.
    pub planned_policy: ReplayPolicy,
    /// The retry lifetime measured from admission, not record construction.
    /// A zero budget closes the window at admission: the record is accepted
    /// but can never authorize a replay, so the queue owner settles it from the
    /// first-round history without sending an RPC.
    pub retry_budget: Duration,
    /// The retained-charge estimate for this record.
    pub charge: RecordCharge,
}

/// A record cannot be created from its initial inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordInitError {
    /// `now + retry_budget` is not representable as an [`Instant`].
    DeadlineOverflow,
}

impl fmt::Display for RecordInitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DeadlineOverflow => f.write_str("retry deadline is not representable"),
        }
    }
}

impl std::error::Error for RecordInitError {}

/// Computes `now + budget`, or an error when the instant is not representable.
fn try_deadline_after(now: Instant, budget: Duration) -> Result<Instant, RecordInitError> {
    now.checked_add(budget)
        .ok_or(RecordInitError::DeadlineOverflow)
}

impl Record {
    /// Creates a record before it is admitted. The retry window written here
    /// is provisional until admission restarts it.
    ///
    /// Returns [`RecordInitError::DeadlineOverflow`] without creating a record
    /// when `now + retry_budget` is not representable.
    pub fn new(init: RecordInit) -> Result<Self, RecordInitError> {
        let RecordInit {
            region_id,
            first_peer,
            first_round_ordinal,
            peer_batch_slot,
            disposition,
            retry_hint,
            attribution,
            request,
            sidecar,
            planned_policy,
            retry_budget,
            charge,
        } = init;
        let deadline = try_deadline_after(Instant::now(), retry_budget)?;

        Ok(Self {
            region_id,
            first_peer,
            first_round_ordinal,
            peer_batch_slot,
            disposition,
            retry_hint,
            attribution,
            request: Arc::new(request),
            sidecar,
            planned_policy,
            deadline,
            charge: Some(charge),
            entry_id: None,
            retry_budget,
        })
    }

    /// Starts the retry window at admission acceptance, the admission
    /// linearization point. It does not make the record part of a queue store
    /// or replay-eligible.
    ///
    /// Returns [`RecordInitError::DeadlineOverflow`] without changing the
    /// deadline when `now + retry_budget` is not representable.
    pub(crate) fn start_admission_window(&mut self, now: Instant) -> Result<(), RecordInitError> {
        let deadline = try_deadline_after(now, self.retry_budget)?;
        self.deadline = deadline;
        Ok(())
    }

    /// Returns the current absolute deadline.
    #[cfg(test)]
    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Overwrites the deadline, modelling a window that has already expired.
    #[cfg(test)]
    pub(crate) fn set_deadline(&mut self, deadline: Instant) {
        self.deadline = deadline;
    }

    /// Returns the queue entry id assigned at admission.
    pub fn entry_id(&self) -> Option<EntryId> {
        self.entry_id
    }

    /// Returns whether `now` is strictly before the record's absolute deadline.
    ///
    /// This is a read-only deadline check: it does not mean the record is
    /// eligible to execute a replay.
    pub fn is_before_deadline_at(&self, now: Instant) -> bool {
        now < self.deadline
    }

    /// Returns the region targeted by the retained request.
    pub(crate) fn region_id(&self) -> RegionId {
        self.region_id
    }

    /// Returns the planning-time identity used to validate same-region replay.
    pub(crate) fn sidecar(&self) -> &CompatibilitySidecar {
        &self.sidecar
    }

    /// Returns the region targeted by the retained request.
    ///
    /// The request must be a single-entry insert or delete, or a bulk insert.
    /// An absent body, an empty entry list, or a multi-entry request has no
    /// unambiguous target and returns `None`.
    pub(crate) fn request_region_id(&self) -> Option<RegionId> {
        write_region_id(&self.request).ok()
    }

    /// Returns a retained-request handle that carries `request_charge`.
    ///
    /// This is the only way to obtain the request shared with replay. The raw
    /// `Arc<RegionRequest>` is never exposed, so no caller can retain the
    /// request allocation while the ledger releases its request-owned charge:
    /// cloning the returned handle keeps the request and the charge alive
    /// together.
    pub(crate) fn retain_request(&self, request_charge: ChargeGuard) -> RetainedRequest {
        RetainedRequest::new(Arc::clone(&self.request), request_charge)
    }

    /// Returns the drop-fallback settlement for a record.
    ///
    /// PR1 submits no replay, so the fallback is always
    /// [`FinalSettlement::ReplayNotSent`]; the record's first-round
    /// disposition is never promoted into it. The value takes no record on
    /// purpose: it stays valid when settlement is interrupted after the record
    /// has been released. [`FinalSettlement`] documents the replay-stage
    /// semantics, and
    /// [`AdmittedRecord`](crate::write_queue::AdmittedRecord) documents the
    /// replay-submission evidence PR4b must derive this fallback from.
    pub(crate) fn implicit_settlement() -> FinalSettlement {
        FinalSettlement::ReplayNotSent
    }

    /// Returns the exclusive retained bytes, or `None` if unmeasurable.
    pub(crate) fn exclusive_bytes(&self) -> Option<u64> {
        self.charge.as_ref().and_then(RecordCharge::exclusive_bytes)
    }

    /// Returns the shared charges retained by this record.
    pub(crate) fn shared_charges(&self) -> &[SharedCharge] {
        match self.charge.as_ref() {
            Some(RecordCharge::Estimated { shared, .. }) => shared,
            Some(RecordCharge::Unmeasurable) | None => &[],
        }
    }

    /// Assigns the queue entry id during admission. `Admission::admit` is its
    /// only intended caller.
    pub(crate) fn assign_entry_id(&mut self, entry_id: EntryId) {
        self.entry_id = Some(entry_id);
    }

    /// Removes the retained-charge estimate from the record. Dropping the
    /// returned value releases the shared charges this record held.
    pub(crate) fn take_charge(&mut self) -> Option<RecordCharge> {
        self.charge.take()
    }
}

#[cfg(test)]
mod tests {
    use api::v1::region::region_request::Body;
    use api::v1::region::{InsertRequest, InsertRequests};

    use super::*;
    use crate::write_queue::admission::Admission;
    use crate::write_queue::ledger::{MemoryLedger, RejectReason};

    fn record() -> Record {
        let region_id = RegionId::new(1024, 1);
        Record::new(RecordInit {
            region_id,
            first_peer: Peer {
                id: 1,
                addr: "127.0.0.1:4001".to_string(),
            },
            first_round_ordinal: 0,
            peer_batch_slot: 0,
            disposition: FirstRoundDisposition::FirstRoundNotSubmitted,
            retry_hint: RetryHint::Retryable,
            attribution: Default::default(),
            request: RegionRequest::default(),
            sidecar: CompatibilitySidecar {
                table: TableIdent {
                    table_id: 1024,
                    version: 0,
                },
                route_version: 0,
                partition_expr_version: 0,
                columns: Vec::new(),
            },
            planned_policy: ReplayPolicy {
                engine: "mito".to_string(),
                append_mode: false,
                instant_ttl: false,
                primary_key_encoding: PrimaryKeyEncoding::Dense,
                flow_decision: FlowDecision::NonFlow,
            },
            retry_budget: Duration::from_secs(60),
            charge: RecordCharge::Unmeasurable,
        })
        .unwrap()
    }

    fn admissible_record() -> Record {
        let mut record = record();
        let region_id = record.region_id;
        record.request = Arc::new(RegionRequest {
            header: None,
            body: Some(Body::Inserts(InsertRequests {
                requests: vec![InsertRequest {
                    region_id: region_id.as_u64(),
                    rows: None,
                    partition_expr_version: None,
                    skip_wal: false,
                }],
            })),
        });
        record.charge = Some(RecordCharge::Estimated {
            exclusive_bytes: 0,
            shared: Vec::new(),
        });
        record
    }

    #[test]
    fn test_start_admission_window_overflow_leaves_window_unchanged() {
        let mut record = record();
        record.retry_budget = Duration::MAX;
        let before = record.deadline();

        assert_eq!(
            record.start_admission_window(Instant::now()),
            Err(RecordInitError::DeadlineOverflow)
        );
        assert_eq!(record.deadline(), before);
    }

    #[test]
    fn test_admit_deadline_overflow_restores_reservation_and_entry_id() {
        let ledger = MemoryLedger::new(u64::MAX, 1);
        let admission = Admission::new(ledger.clone());
        let mut record = admissible_record();
        record.retry_budget = Duration::MAX;

        assert!(matches!(
            admission.admit(record),
            Err(RejectReason::DeadlineOverflow)
        ));
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);

        let admitted = admission.admit(admissible_record()).unwrap();
        assert_eq!(admitted.record().entry_id(), Some(0));
        assert_eq!(ledger.retained_records(), 1);
        drop(admitted);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }
}
