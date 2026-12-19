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
//! # Guarantees provided by this module
//!
//! A [`Record`] holds planning metadata, row attribution, and one original
//! `RegionRequest` allocation together with the caller-supplied shared guards
//! for memory reachable from it. The request allocation and those shared
//! guards form one private ownership unit ([`RecordRequest`]). [`Record::new`]
//! creates that unit, and [`Record::retain_request`] moves it whole into a
//! [`RetainedRequest`]; the raw `Arc<RegionRequest>` is never exposed. Dropping
//! a [`RecordRequest`] or the last [`RetainedRequest`] clone drops the request
//! reference before the shared guards moved with it. A caller-supplied
//! `ChargeGuard` is owned by [`RetainedRequest`] and dropped after it.
//! [`Record`] keeps only a valuation of its exclusive estimate and never owns
//! that guard. The types do not verify guard coverage or estimate accuracy.
//!
//! # Caller obligations
//!
//! The ledger bills caller-supplied values and cannot measure allocations. A
//! caller must hand over ownership of the original request rather than a deep
//! copy, supply shared guards covering every shared allocation, and keep its
//! own clone while it can still reach that allocation. A successful
//! [`Record::retain_request`] also leaves a lifecycle obligation: keep at least
//! one [`RetainedRequest`] handle alive until the corresponding [`Record`] is
//! released, and drop that record before the last retained handle. Dropping
//! the last handle first releases both the request `ChargeGuard`, which covers
//! the record's whole exclusive estimate, and the shared guards, while the
//! record and its attribution can still be alive and reach shared memory
//! covered by those guards. This ordering is a caller contract, not a
//! type-level guarantee: the types do not verify coverage, estimates or
//! destruction order, and each input and handle below documents the obligation
//! attached to it.
//!
//! # Requirements on future integration
//!
//! This module implements records and retained request ownership only.
//! Admission, capture, replay workers and transport submission are not part of
//! this layer. The future capture layer must map typed first-round evidence
//! and original request ownership into [`RecordInit`]. The future admission
//! layer must start the retry window, assign an entry id, validate planning
//! identity by rejecting a [`PlanMeta`] whose `table.table_id` differs from the
//! record's [`Record::region_id`] table id (the table metadata version is not
//! compared), bill the exclusive estimate plus the request-handle allowance,
//! and fail closed for [`RecordCharge::Unmeasurable`]. Future replay and transport
//! integration must keep a clone of `Arc<RetainedRequest>` alive for the whole
//! asynchronous operation, publish terminal settlement through the queue's
//! settlement owner, and keep a retained handle alive while any record can
//! still reach shared memory covered by the guards moved into that handle
//! (for example, through the record's attribution). A transport that needs an
//! owned handle must clone the `Arc<RetainedRequest>` rather than deep-copy
//! the `RegionRequest`; allocations it adds are the component's own
//! responsibility. Callers must not start a replay from a retained request
//! alone: future admitted-record integration must keep its settlement owner
//! alive across the replay lifecycle. None of these requirements is enforced
//! by the types in this module.
//!
//! Future admission and queue integration must provide structured resource
//! ownership instead of relying on the caller destruction order above. The
//! intended direction is a shared resource lease (`SharedResourceLease`) that
//! owns the shared guards and is held by every object able to reach the shared
//! resources, combined with an admitted-record aggregate such as
//! `AdmittedRecord { record, retained_request }` that keeps the record and
//! retained request together. That layer must ensure the shared budget is
//! released only after the last valid owner releases it, request-exclusive
//! budget follows the actual payload owner, metadata does not unnecessarily
//! extend the payload's exclusive lifetime, admission construction failures,
//! cancellation and eviction release acquired charges, and no path depends on
//! implicit caller destruction order. These types and guarantees are not part
//! of this module.
//!
//! See [`write_queue`](crate::write_queue) for the memory accounting model.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use api::v1::SemanticType;
use api::v1::region::{RegionRequest, bulk_insert_request, region_request::Body};
use common_error::ext::RetryHint;
use common_meta::peer::Peer;
use datatypes::arrow::ipc;
use datatypes::schema::ColumnSchema;
use store_api::codec::PrimaryKeyEncoding;
use store_api::storage::{ColumnId, RegionId};
use table::metadata::TableIdent;

use crate::write_queue::ledger::ChargeGuard;
use crate::write_request::{WriteAttribution, write_row_count};

/// Stores an admission-local identifier assigned to a queued record.
///
/// [`Record::assign_entry_id`] only stores the value; this type does not
/// enforce uniqueness, counter exhaustion, or ordering. The future admission
/// layer must allocate ids unique within one admission without reusing them,
/// reject admission instead of wrapping an exhausted counter, and treat ids as
/// ordering admission within that admission only, not as global, FIFO or
/// replay ordering keys.
pub(crate) type EntryId = u64;

/// The first-round submission outcome retained for a queue candidate.
///
/// This is evidence about the original RPC attempt only. It informs replay
/// routing and is not a replay-stage settlement: no variant maps to or is
/// promoted into
/// [`FinalSettlement`](crate::write_queue::settlement::FinalSettlement).
///
/// The outcome and the record's `retry_hint` are two independent facts about
/// the same attempt: the outcome records what is known about submission, while
/// the hint records how the first-round error was classified. Neither is
/// derived from the other, and both are retained verbatim. Their legal
/// combinations are enforced by [`Record::new`], not by this enum alone:
///
/// - [`Self::RetryableFailure`] and [`Self::Unknown`] require a retryable hint
///   ([`RetryHint::Retryable`] or [`RetryHint::RetryAfterRouteRefresh`]). A
///   retryable failure and an unknown submission only become queue candidates
///   from a retryable first-round error.
/// - [`Self::NotSubmitted`] accepts any hint. Typed non-submission evidence is
///   independent of error classification, so even a
///   [`RetryHint::NonRetryable`] hint does not disqualify it.
///
/// [`Record::new`] rejects every other pair with
/// [`RecordInitError::InconsistentRetryEvidence`]. It cannot check provenance:
/// the future capture layer must produce [`Self::NotSubmitted`] only from
/// typed non-submission evidence and must not turn terminal failures into
/// records. That is a producer contract, not a check this type performs.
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
    ///
    /// See the type documentation for the legal pairs. Provenance is not
    /// checked here.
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

/// Immutable planning decisions needed to replay a region request.
///
/// Planning captures these values and the record stores them without
/// recomputing from refreshed routing or table metadata. Future replay
/// integration must use these retained values because the request was built
/// for this policy and a later view may describe a different target. This
/// obligation is not enforced by the type.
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

/// The planning-time view of one column for future replay compatibility
/// checks.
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

/// Planning-time schema and route identity retained for future same-region
/// replay.
///
/// The record stores this copy of the planning metadata. Future replay
/// integration compares against these values instead of rebuilding them from
/// refreshed routing state; neither replay nor this type enforces that check.
///
/// The partition-expression version is not duplicated here. The retained
/// request was routed with a version (or without one) and keeps it; that copy
/// is the authority future replay reads. Record construction does not decide
/// queue eligibility: the future capture layer must admit only the supported
/// subset, and this type preserves whatever version the request carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlanMeta {
    /// The authoritative planning-time table identity. Future admission must
    /// require its table id to match the record's [`Record::region_id`];
    /// `version` is retained but not compared at admission. This module
    /// performs neither check.
    pub(crate) table: TableIdent,
    /// The route version used to build the original region request.
    pub(crate) route_version: u64,
    /// Planning-time column compatibility in the table schema's natural order.
    /// The column name is stored once, in [`ColumnCompatibility::schema`].
    pub(crate) columns: Vec<ColumnCompatibility>,
}

/// A charge for memory shared by several records, owned through an `Arc`.
///
/// The reservation must cover the shared backing allocation, every other
/// allocation reachable through the shared owner, and the `Arc<ChargeGuard>`
/// wrapper itself. Every owner that can reach the allocation must hold a clone
/// for as long as it can reach it; the charge is released when the last clone
/// drops. An owner outside the queue must keep its own clone, which the API
/// cannot enforce. See [`write_queue`](crate::write_queue) for the
/// shared-allocation accounting contract.
pub(crate) type SharedCharge = Arc<ChargeGuard>;

/// The caller's retained-charge estimate for one record.
///
/// The estimate is caller-supplied: the ledger bills the supplied values and
/// does not measure allocations or verify accuracy. [`Record::new`] stores the
/// state and moves shared guards, but does not verify or bill the estimate.
/// See [`write_queue`](crate::write_queue) for the accounting model and the
/// over- and under-reporting boundaries of this estimate.
#[derive(Debug)]
#[must_use = "dropping this value discards its exclusive-byte valuation and releases any shared guards it still owns"]
pub(crate) enum RecordCharge {
    /// The caller can account for every retained allocation of this record.
    Estimated {
        /// Conservative estimate of the dynamic memory held exclusively by
        /// this record as a whole, not just the request or the record metadata.
        ///
        /// It covers the complete `Arc<RegionRequest>` allocation that
        /// [`Record::new`] builds: the control block, the inline request, and
        /// every nested heap allocation (insert and delete chains, bulk
        /// payloads, and their row data). It also covers the record metadata:
        /// the `first_peer.addr` buffer, the plan metadata and its column
        /// schemas, the policy `engine` string, the attribution span vector,
        /// and the backing buffer of `shared`. The caller must exclude
        /// allocations represented by a [`SharedCharge`]: those are billed once
        /// through that guard. [`Record::new`] only moves the guards and cannot
        /// verify that the caller excluded them.
        ///
        /// Caller obligation: size each dynamically sized buffer by its
        /// retained capacity (`String::capacity`, `Vec::capacity`). A
        /// `WriteProgress` that the attribution shares with code outside the
        /// queue is not exclusively owned and belongs in a [`SharedCharge`]
        /// instead.
        ///
        /// Future admission requirement: bill this single valuation together
        /// with the flat request-handle allowance, and pass the resulting guard
        /// to [`Record::retain_request`]. The guard then follows the request
        /// ownership into [`RetainedRequest`]; the metadata portion stays
        /// charged until the last retained handle drops, even after the record
        /// is gone. At least one retained handle must stay alive until the
        /// record is released, and the record must be dropped before the last
        /// handle, so the metadata portion is not uncharged while that metadata
        /// is still alive. The record does not create or verify that
        /// reservation. See [`write_queue`](crate::write_queue) for the
        /// accounting model.
        exclusive_bytes: u64,
        /// Guards for allocations shared with other queue records; their memory
        /// must not be part of `exclusive_bytes`. The caller is expected to
        /// obtain each guard from the future admitting ledger, which this type
        /// does not enforce.
        ///
        /// [`Record::new`] moves these guards into the record's request
        /// ownership, and [`Record::retain_request`] transfers them to the
        /// retained-request handle. A charge returned by
        /// [`Record::take_exclusive_estimate`] therefore has an empty list. All
        /// guards move with the request because the record cannot distinguish
        /// request-reachable allocations from record metadata.
        shared: Vec<SharedCharge>,
    },
    /// The caller cannot provide a safe estimate for the retained charge.
    ///
    /// [`Record::new`] accepts and preserves this state; it does not reject
    /// the record or prevent it from entering a queue. The future admission
    /// layer must fail closed and refuse admission for an `Unmeasurable`
    /// record. That admission check is not part of this module.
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

/// The record-side ownership of the original request allocation.
///
/// The allocation and the shared guards supplied with it are one ownership unit
/// (see the [module docs](self)). [`Record::new`] builds both together, and
/// [`Record::retain_request`] moves both, unsplit, into a [`RetainedRequest`].
/// Guard coverage is a caller obligation, not checked by the record.
struct RecordRequest {
    /// Declared before the shared guards so dropping this unit destroys the
    /// request allocation before releasing its charges.
    request: Arc<RegionRequest>,
    shared: Vec<SharedCharge>,
}

/// A retained request handle that keeps one original request allocation and
/// the charges transferred with it alive together.
///
/// The handle never exposes the raw `Arc<RegionRequest>`. Its request
/// `ChargeGuard` covers both the original request allocation and the record's
/// entire exclusive retained-memory estimate, not just the request allocation.
/// Cloning an `Arc<RetainedRequest>` shares one accounted allocation and the
/// same charge; dropping the last clone releases the request reference, the
/// shared guards moved with it, and the supplied request `ChargeGuard`, in that
/// order. The handle is not a settlement owner and starts no replay.
///
/// Caller obligation: this handle's charge must not be released while the
/// corresponding [`Record`] is still alive, because that charge also covers the
/// record's exclusive estimate. After [`Record::retain_request`] succeeds, keep
/// at least one handle alive until the record is released. When releasing both,
/// drop the [`Record`] before the last retained-request handle; clones share
/// one charge, so it is the last handle's release that must follow this order.
/// Dropping the last handle first also releases the shared guards while the
/// record and its attribution may still reach shared memory they cover. This
/// lifecycle constraint is a caller obligation that the types do not enforce.
///
/// Caller obligation: an independently allocated copy of the request is not
/// covered by the charge this handle holds. The component that copies must
/// estimate the new allocations itself and, while the copy still references
/// shared backing memory, retain the matching [`SharedCharge`] as well. The
/// type cannot prevent a caller from deep-copying through
/// [`Self::request`].
///
/// Requirements on future replay and transport integration using this handle
/// are described in the [module docs](self).
#[must_use = "dropping this handle releases the retained request and its charges"]
pub(crate) struct RetainedRequest {
    /// Declared before the charge and the shared guards so the last clone
    /// drops the request reference before releasing them.
    request: Arc<RegionRequest>,
    /// Every shared guard the record's request ownership carried, moved here
    /// when [`Record::retain_request`] transferred the request. The record
    /// cannot distinguish request-reachable allocations from record metadata,
    /// so all guards stay charged while this handle exists, even after the
    /// record itself is gone.
    _shared: Vec<SharedCharge>,
    /// The guard supplied to [`Record::retain_request`]. This handle owns it
    /// and releases it only when the last clone drops, after the request
    /// reference and shared guards. It is expected to cover both the original
    /// request allocation and the record's entire exclusive retained-memory
    /// estimate plus the flat request-handle allowance, and must not be
    /// released while that record is still alive. The future admission layer is
    /// responsible for making the guard cover that amount; this type does not
    /// verify its amount or enforce the lifecycle order.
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
    /// when the last handle is dropped. The weak reference holds no ownership;
    /// callers must not upgrade it into a strong reference that outlives this
    /// handle.
    #[cfg(test)]
    pub(crate) fn request_weak(&self) -> std::sync::Weak<RegionRequest> {
        Arc::downgrade(&self.request)
    }

    /// Returns the retained region request payload.
    ///
    /// The borrow transfers no ownership or charge and does not tell the queue
    /// whether an external caller used the request.
    ///
    /// Caller obligation: a ref-counted handle derived from this borrow that
    /// shares memory with the retained request, such as a `bytes::Bytes` clone,
    /// must not outlive this `RetainedRequest` unless the caller also keeps the
    /// matching [`SharedCharge`] alive outside this handle. The borrow
    /// transfers no charge, and the type cannot prevent an uncharged shared
    /// handle escaping and keeping shared memory alive after its charge is
    /// released.
    pub(crate) fn request(&self) -> &RegionRequest {
        &self.request
    }
}

/// One original region request and the state needed to replay it.
///
/// While the record owns the request, the allocation and the caller-supplied
/// shared guards form one ownership unit ([`RecordRequest`]).
/// [`Record::retain_request`] moves that unit, whole, into a
/// [`RetainedRequest`]; after that the record holds no part of the request.
#[must_use = "dropping this record releases the request ownership and charge estimate it carries"]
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
    /// The original materialized region request together with the
    /// caller-supplied shared guards; `None` once
    /// [`Record::retain_request`] transferred both.
    request: Option<RecordRequest>,
    /// Planning-time identity retained for future same-region replay
    /// validation.
    plan_meta: PlanMeta,
    /// Planning decisions future replay must not recompute.
    replay_policy: ReplayPolicy,
    /// The absolute deadline after which future replay authorization must not
    /// proceed. [`Record::new`] seeds it from construction time and the retry
    /// budget; [`Record::start_admission_window`] restarts it from the
    /// admission instant. This type only stores and compares the deadline; it
    /// does not authorize replay.
    deadline: Instant,
    /// The record's whole exclusive-charge estimate, kept for the settlement
    /// owner to consume. It never carries shared guards: [`Record::new`] moved
    /// those to the request ownership, where they stay until
    /// [`Record::retain_request`] transfers them. The estimate is a valuation,
    /// not a guard; [`Record::take_exclusive_estimate`] may remove it at any
    /// point, and a record dropped with the estimate still attached only
    /// discards that valuation. Nothing here enforces a settlement instant.
    charge: Option<RecordCharge>,
    /// Stores the id assigned by the future admission layer through
    /// [`Record::assign_entry_id`]; `None` before assignment. The type does not
    /// enforce uniqueness.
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
            .field("first_round_outcome", &self.first_round_outcome)
            .field("retry_hint", &self.retry_hint)
            .field("attribution", &self.attribution)
            .field("plan_meta", &self.plan_meta)
            .field("replay_policy", &self.replay_policy)
            .field("deadline", &self.deadline)
            .field("charge", &self.charge)
            .field("entry_id", &self.entry_id)
            .field("request_retained", &self.request.is_some())
            .finish()
    }
}

/// The inputs that are fixed when a region request becomes a queue candidate.
pub(crate) struct RecordInit {
    /// The region targeted by the retained request.
    pub(crate) region_id: RegionId,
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
    /// Row ownership retained for future replay acknowledgement.
    ///
    /// Its cumulative row count, across all spans, must be representable in
    /// `usize`; [`WriteAttribution::try_row_count`] and
    /// [`WriteAttribution::record`] reject an overflow, so [`Record::new`]
    /// rejects an overflowing attribution whether or not it is tracked.
    ///
    /// When the attribution is tracked, [`Record::new`] requires it to cover
    /// exactly the row count the request carries and compares only the total
    /// row counts, not per-row ownership masks. For a tracked bulk insert,
    /// that count is the Arrow IPC RecordBatch header's length when it
    /// converts to `usize`; the constructor does not decode the payload. A
    /// valid zero-row RecordBatch matches zero tracked attribution, while a
    /// missing or empty Arrow IPC body or header, a header that cannot be
    /// parsed as a RecordBatch, or a length that cannot be converted to
    /// `usize` rejects construction.
    ///
    /// When the attribution is untracked, [`Record::new`] does not require its
    /// row count to match the request and skips the strict tracked bulk-insert
    /// header validation, including for bulk inserts with missing or invalid
    /// headers. Strict IPC validation here exists for tracked attribution and
    /// payload consistency, not as general protocol validation; request
    /// acceptance remains the existing request processing path.
    ///
    /// Caller obligation: the future capture layer must build the attribution
    /// and payload from the same row mask.
    pub(crate) attribution: WriteAttribution,
    /// The original materialized region request. Ownership is transferred to
    /// the record, so the payload charge can follow the one retained request
    /// allocation and the caller must not retain a clone.
    ///
    /// Caller obligation: the caller must obtain ownership of the original
    /// allocation rather than deep-copying the request; `RegionRequest::clone()`
    /// allocates a second, uncharged request. If the caller cannot obtain
    /// ownership, it must fail closed or mark the candidate non-admissible
    /// instead of falling back to a copy. The record type cannot verify that
    /// the value handed in is the original allocation rather than a deep copy.
    ///
    /// Future capture and dispatch integration owns how the original allocation
    /// is handed to this field; the record only requires that value.
    pub(crate) request: RegionRequest,
    /// Planning-time identity retained for future same-region replay
    /// validation.
    pub(crate) plan_meta: PlanMeta,
    /// Planning decisions future replay must not recompute.
    pub(crate) replay_policy: ReplayPolicy,
    /// The retry lifetime measured from admission, not record construction.
    /// A zero budget closes the window at admission: [`Record::new`] accepts
    /// it, and the strict deadline check refuses replay authorization at the
    /// admission instant. Future queue integration must settle such a record
    /// from its first-round history without sending an RPC; the record itself
    /// does not settle it.
    pub(crate) retry_budget: Duration,
    /// The retained-charge estimate for this record.
    ///
    /// Declared after `request` so that a rejected initializer drops the
    /// request payload before this estimate's shared guards are released; see
    /// [`Record::new`].
    pub(crate) charge: RecordCharge,
}

/// A record cannot be created from its initial inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordInitError {
    /// `now + retry_budget` is not representable as an [`Instant`].
    DeadlineOverflow,
    /// A retryable failure or an unknown submission is paired with
    /// [`RetryHint::NonRetryable`].
    InconsistentRetryEvidence,
    /// The request is not an insert, delete or bulk-insert request.
    UnsupportedRequest,
    /// An insert or delete body does not contain exactly one region request. A
    /// batch that still holds several regions must be split first.
    NotSingleRegionRequest,
    /// The request targets a different region than [`RecordInit::region_id`].
    RegionMismatch,
    /// An attribution's row counts do not fit in `usize`, so the record cannot
    /// acknowledge or repartition it.
    AttributionRowCountOverflow,
    /// A tracked insert, delete or bulk-insert request's row count does not
    /// match the rows [`RecordInit::attribution`] covers.
    ///
    /// `expected` is the row count read from the request and `actual` is the
    /// row count the attribution covers. Bulk-insert header failures are
    /// reported separately as [`Self::MissingBulkInsertIpcHeader`] or
    /// [`Self::InvalidBulkInsertIpcHeader`].
    AttributionRowCountMismatch { expected: usize, actual: usize },
    /// A tracked bulk-insert request has no Arrow IPC body or its Arrow IPC
    /// header is empty.
    MissingBulkInsertIpcHeader,
    /// A tracked bulk-insert request's Arrow IPC header cannot be parsed as a
    /// RecordBatch, or its row length cannot be converted to `usize`.
    InvalidBulkInsertIpcHeader,
}

/// A record cannot transfer its request allocation to a retained-request
/// handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetainRequestError {
    /// [`Record::retain_request`] already moved this record's request
    /// allocation, together with its shared guards, to another handle. A
    /// record transfers its request at most once.
    RequestAlreadyRetained,
}

impl Record {
    /// Creates a record before it is admitted. The retry window written here
    /// is provisional until the future admission layer calls
    /// [`Record::start_admission_window`].
    ///
    /// The record is built only from a request that targets its own region: the
    /// request must be a single-region insert, delete or bulk insert, and the
    /// region it carries must equal [`RecordInit::region_id`]. A batch that
    /// still contains several regions must be split before it can become a
    /// record.
    ///
    /// Returns [`RecordInitError::InconsistentRetryEvidence`] when the
    /// first-round outcome requires a retryable hint but `retry_hint` is
    /// [`RetryHint::NonRetryable`], [`RecordInitError::DeadlineOverflow`] when
    /// `now + retry_budget` is not representable as an [`Instant`], one of
    /// [`RecordInitError::UnsupportedRequest`],
    /// [`RecordInitError::NotSingleRegionRequest`] or
    /// [`RecordInitError::RegionMismatch`] when the request does not belong to
    /// the record, [`RecordInitError::AttributionRowCountOverflow`] when an
    /// attribution's row counts do not fit in `usize`,
    /// [`RecordInitError::AttributionRowCountMismatch`] when a tracked
    /// attribution's row count differs from the request's row count,
    /// [`RecordInitError::MissingBulkInsertIpcHeader`] when a tracked bulk
    /// insert has no Arrow IPC body or header, and
    /// [`RecordInitError::InvalidBulkInsertIpcHeader`] when its header cannot
    /// be parsed as a RecordBatch or its row length cannot be converted to
    /// `usize`. For a bulk insert, the request row count is read from the
    /// Arrow IPC RecordBatch header without decoding the payload; a valid
    /// zero-row batch matches zero attribution. An untracked attribution still
    /// rejects overflowing row counts but skips this row-count consistency
    /// check and the strict bulk-insert header validation; request acceptance
    /// remains the existing request processing path.
    ///
    /// A rejection creates no record and drops the unused inputs, releasing
    /// the request payload before the shared guards covering it. Every
    /// fallible check runs before the initializer is destructured so that this
    /// drop order holds on every failure path.
    pub(crate) fn new(init: RecordInit) -> Result<Self, RecordInitError> {
        // Validate through borrows so a rejection drops the initializer intact.
        // `RecordInit` declares `request` before `charge`, and struct fields
        // drop in declaration order, so the request payload is released before
        // the shared charges covering it. Destructuring first would move both
        // into locals, which drop in reverse declaration order and would
        // release the charge while the payload still exists.
        if !init.first_round_outcome.is_compatible_with(init.retry_hint) {
            return Err(RecordInitError::InconsistentRetryEvidence);
        }
        let target_region_id = request_region_id(&init.request)?;
        if target_region_id != init.region_id {
            return Err(RecordInitError::RegionMismatch);
        }
        // Both tracked and untracked attributions must have representable
        // cumulative row counts: `WriteAttribution::record` calls
        // `try_row_count` before checking ownership, so an overflowing
        // untracked attribution could never be accepted later. Only tracked
        // rows belong to the acknowledged row count, so only a tracked
        // attribution must cover exactly the rows the request carries. For
        // bulk inserts the helper reads the Arrow IPC RecordBatch header
        // length without decoding the payload; a missing or unparsable
        // header, or a length that cannot be converted to `usize`, rejects
        // construction instead of being treated as zero rows. An untracked
        // attribution skips the row-count consistency check and the strict
        // bulk-insert header validation.
        let actual = init
            .attribution
            .try_row_count()
            .map_err(|_| RecordInitError::AttributionRowCountOverflow)?;
        if init.attribution.is_tracked() {
            let expected = request_row_count(&init.request)?;
            if actual != expected {
                return Err(RecordInitError::AttributionRowCountMismatch { expected, actual });
            }
        }
        let deadline = Instant::now()
            .checked_add(init.retry_budget)
            .ok_or(RecordInitError::DeadlineOverflow)?;

        // Every fallible check has passed; the initializer can be taken apart.
        let RecordInit {
            region_id,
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
        // The shared guards belong to the request allocation they cover, not
        // to the whole-record estimate that remains on the record.
        let (charge, shared) = match charge {
            RecordCharge::Estimated {
                exclusive_bytes,
                shared,
            } => (
                RecordCharge::Estimated {
                    exclusive_bytes,
                    shared: Vec::new(),
                },
                shared,
            ),
            RecordCharge::Unmeasurable => (RecordCharge::Unmeasurable, Vec::new()),
        };

        Ok(Self {
            region_id,
            first_peer,
            first_round_ordinal,
            peer_batch_slot,
            first_round_outcome,
            retry_hint,
            attribution,
            request: Some(RecordRequest {
                request: Arc::new(request),
                shared,
            }),
            plan_meta,
            replay_policy,
            deadline,
            charge: Some(charge),
            entry_id: None,
            retry_budget,
        })
    }

    /// Starts or restarts the retry window from `now`.
    ///
    /// The future admission layer is expected to call this at acceptance, the
    /// admission linearization point. This method only updates the deadline; it
    /// does not make the record part of a queue store or replay-eligible.
    ///
    /// This method does not return an error. [`Record::new`] rejects an
    /// overflow at construction, but adding the stored `retry_budget` to the
    /// later `now` can still overflow. If `now.checked_add(self.retry_budget)`
    /// returns `None`, the deadline is set to `now`. Because
    /// [`Self::is_before_deadline_at`] compares strictly, the window is then
    /// closed at and after `now`, so the record fails closed.
    pub(crate) fn start_admission_window(&mut self, now: Instant) {
        self.deadline = now.checked_add(self.retry_budget).unwrap_or(now);
    }

    /// Returns the stored absolute retry deadline.
    ///
    /// [`Record::new`] seeds it from construction time and the retry budget;
    /// [`Record::start_admission_window`] restarts it from the admission
    /// instant.
    pub(crate) fn retry_deadline(&self) -> Instant {
        self.deadline
    }

    /// Sets a deadline for deterministic boundary checks.
    #[cfg(test)]
    pub(crate) fn set_deadline(&mut self, deadline: Instant) {
        self.deadline = deadline;
    }

    /// Returns the stored queue entry id, if assigned.
    pub(crate) fn entry_id(&self) -> Option<EntryId> {
        self.entry_id
    }

    /// Returns whether `now` is strictly before the record's absolute deadline.
    ///
    /// This is a read-only deadline check: it does not mean the record is
    /// eligible to execute a replay.
    pub(crate) fn is_before_deadline_at(&self, now: Instant) -> bool {
        now < self.deadline
    }

    /// Returns the region targeted by the retained request.
    pub(crate) fn region_id(&self) -> RegionId {
        self.region_id
    }

    /// Returns the planning-time identity retained for future same-region
    /// replay validation.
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

    /// Returns the planning decisions future replay must not recompute.
    pub(crate) fn replay_policy(&self) -> &ReplayPolicy {
        &self.replay_policy
    }

    /// Transfers the record's request allocation, its shared guards and the
    /// supplied charge into a retained-request handle.
    ///
    /// The handle owns the supplied guard until its last clone drops. Future
    /// admission is expected to pass a guard billing the record's entire
    /// exclusive retained-memory estimate, not just the request allocation,
    /// plus the flat request-handle allowance; this method does not verify the
    /// guard's amount or that it covers the whole estimate. The record keeps
    /// its copy of the estimate for [`Self::take_exclusive_estimate`]; that
    /// copy is not a guard and releases nothing.
    ///
    /// Caller obligation: after a successful transfer, the caller must keep at
    /// least one [`RetainedRequest`] handle alive until this [`Record`] is
    /// released. When releasing both, the caller must release the record first
    /// and then the last retained-request handle, so the supplied request
    /// charge does not stop covering the record's still-live exclusive metadata
    /// and the shared guards are not released while the record's attribution
    /// can still reach memory they cover. This ordering is a caller contract;
    /// the types do not enforce drop order.
    ///
    /// After a successful transfer the record holds no part of the request and
    /// no shared guard. The shared guards now live only in the returned handle,
    /// so future integration must keep that handle alive while this record's
    /// attribution can still reach memory covered by one of those guards. A record
    /// transfers its request at most once. A second call returns
    /// [`RetainRequestError::RequestAlreadyRetained`] and leaves the record
    /// unchanged; it never builds a handle without the shared guards. The
    /// supplied charge is dropped on failure, releasing its reservation.
    pub(crate) fn retain_request(
        &mut self,
        request_charge: ChargeGuard,
    ) -> Result<RetainedRequest, RetainRequestError> {
        let Some(owned) = self.request.take() else {
            return Err(RetainRequestError::RequestAlreadyRetained);
        };
        Ok(RetainedRequest::new(
            owned.request,
            owned.shared,
            request_charge,
        ))
    }

    /// Returns the record's whole exclusive retained bytes, or `None` if
    /// unmeasurable or already taken.
    pub(crate) fn exclusive_bytes(&self) -> Option<u64> {
        self.charge.as_ref().and_then(RecordCharge::exclusive_bytes)
    }

    /// Returns the shared guards still attached to this record's request
    /// ownership.
    ///
    /// The slice is empty once [`Self::retain_request`] transferred them to a
    /// handle. The record's exclusive estimate never carries shared guards.
    pub(crate) fn shared_charges(&self) -> &[SharedCharge] {
        match self.request.as_ref() {
            Some(owned) => &owned.shared,
            None => &[],
        }
    }

    /// Stores the queue entry id assigned by the future admission layer.
    ///
    /// This type only stores the value; it does not enforce uniqueness or
    /// admission ordering.
    pub(crate) fn assign_entry_id(&mut self, entry_id: EntryId) {
        self.entry_id = Some(entry_id);
    }

    /// Removes and returns the record's exclusive-charge estimate.
    ///
    /// The returned value is an estimate, not a reservation and not a
    /// [`ChargeGuard`]. Dropping it releases no memory and changes no billing;
    /// the guard that actually reserves the exclusive bytes is the one supplied
    /// to [`Self::retain_request`] (expected from the future admission layer),
    /// and it follows the request ownership. Calling this method releases no
    /// retained bytes and does not change that billing; it may happen at any
    /// point and is not what settles the record. The returned estimate never
    /// carries shared guards: [`Record::new`] moved those to the request
    /// ownership, and they move only with [`Self::retain_request`].
    pub(crate) fn take_exclusive_estimate(&mut self) -> Option<RecordCharge> {
        self.charge.take()
    }
}

/// Extracts the region targeted by a supported single-region write request.
fn request_region_id(request: &RegionRequest) -> Result<RegionId, RecordInitError> {
    let region_id = match &request.body {
        Some(Body::Inserts(inserts)) => match inserts.requests.as_slice() {
            [request] => request.region_id,
            _ => return Err(RecordInitError::NotSingleRegionRequest),
        },
        Some(Body::Deletes(deletes)) => match deletes.requests.as_slice() {
            [request] => request.region_id,
            _ => return Err(RecordInitError::NotSingleRegionRequest),
        },
        Some(Body::BulkInsert(bulk)) => bulk.region_id,
        _ => return Err(RecordInitError::UnsupportedRequest),
    };
    Ok(RegionId::from_u64(region_id))
}

/// Counts the rows carried by a validated insert, delete or bulk-insert
/// request, rejecting missing or invalid Arrow IPC headers instead of treating
/// them as zero rows.
fn request_row_count(request: &RegionRequest) -> Result<usize, RecordInitError> {
    match &request.body {
        Some(Body::Inserts(_)) | Some(Body::Deletes(_)) => Ok(write_row_count(request)),
        Some(Body::BulkInsert(bulk)) => {
            let Some(bulk_insert_request::Body::ArrowIpc(data)) = &bulk.body else {
                return Err(RecordInitError::MissingBulkInsertIpcHeader);
            };
            if data.data_header.is_empty() {
                return Err(RecordInitError::MissingBulkInsertIpcHeader);
            }
            let message = ipc::root_as_message(&data.data_header)
                .map_err(|_| RecordInitError::InvalidBulkInsertIpcHeader)?;
            let batch = message
                .header_as_record_batch()
                .ok_or(RecordInitError::InvalidBulkInsertIpcHeader)?;
            usize::try_from(batch.length()).map_err(|_| RecordInitError::InvalidBulkInsertIpcHeader)
        }
        _ => Err(RecordInitError::UnsupportedRequest),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use api::v1::region::region_request::Body;
    use api::v1::region::{
        BulkInsertRequest, DeleteRequest, DeleteRequests, FlushRequest, InsertRequest,
        InsertRequests, bulk_insert_request,
    };
    use api::v1::value::ValueData;
    use api::v1::{
        ArrowIpc, ColumnDataType, ColumnSchema as ApiColumnSchema, PartitionExprVersion,
        Row as ApiRow, Rows as ApiRows, Value as ApiValue,
    };
    use bytes::Bytes;
    use common_grpc::flight::{FlightEncoder, record_batch_to_ipc};

    use super::*;
    use crate::write_queue::ledger::MemoryBudget;
    use crate::write_request::test_support::negative_record_batch_ipc_header;
    use datatypes::arrow::array::Int32Array;
    use datatypes::arrow::datatypes::{DataType, Field, Schema};
    use datatypes::arrow::ipc;
    use datatypes::arrow::record_batch::RecordBatch;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{COMMENT_KEY, ColumnDefaultConstraint, Metadata};
    use datatypes::value::Value;
    use session::write_progress::WriteProgress;

    const TEST_TABLE_ID: u32 = 1024;

    /// Partition-expression version the standard fixture routes with, as
    /// partitioned production routing does. The request is the only copy.
    const TEST_PARTITION_EXPR_VERSION: u64 = 2;

    /// Flat per-record allowance the admission layer would pass with the
    /// request charge. Its value is the admission layer's decision; the record
    /// layer only tracks the guard it is given.
    const TEST_REQUEST_ALLOWANCE: u64 = 24;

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

    /// Builds a bulk-insert request whose Arrow IPC payload is a clone of
    /// `payload`.
    ///
    /// The `ArrowIpc` fields are `bytes::Bytes`, so every clone shares one
    /// backing allocation. This is the real region request shape through which
    /// two candidates can reach the same shared payload allocation.
    fn bulk_insert_request(region_id: RegionId, payload: &Bytes) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::BulkInsert(BulkInsertRequest {
                region_id: region_id.as_u64(),
                partition_expr_version: Some(PartitionExprVersion {
                    value: TEST_PARTITION_EXPR_VERSION,
                }),
                aligned_schema_version: None,
                skip_wal: false,
                body: Some(bulk_insert_request::Body::ArrowIpc(ArrowIpc {
                    schema: Bytes::new(),
                    data_header: Bytes::new(),
                    payload: payload.clone(),
                })),
            })),
        }
    }

    /// Builds a bulk-insert request carrying a real Arrow IPC RecordBatch with
    /// `rows` rows.
    fn bulk_insert_request_with_ipc(region_id: RegionId, rows: usize) -> RegionRequest {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![0; rows]))],
        )
        .unwrap();
        let (schema, data_header, payload) = record_batch_to_ipc(batch).unwrap();
        RegionRequest {
            header: None,
            body: Some(Body::BulkInsert(BulkInsertRequest {
                region_id: region_id.as_u64(),
                partition_expr_version: Some(PartitionExprVersion {
                    value: TEST_PARTITION_EXPR_VERSION,
                }),
                aligned_schema_version: None,
                skip_wal: false,
                body: Some(bulk_insert_request::Body::ArrowIpc(ArrowIpc {
                    schema,
                    data_header,
                    payload,
                })),
            })),
        }
    }

    /// Replaces the Arrow IPC header of a bulk-insert request built by
    /// [`bulk_insert_request_with_ipc`].
    fn bulk_insert_request_with_header(region_id: RegionId, header: Bytes) -> RegionRequest {
        let mut request = bulk_insert_request_with_ipc(region_id, 3);
        let Some(Body::BulkInsert(bulk)) = &mut request.body else {
            panic!("fixture built a bulk insert request");
        };
        let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &mut bulk.body else {
            panic!("fixture built an arrow ipc body");
        };
        ipc.data_header = header;
        request
    }

    /// Builds a bulk-insert request with no Arrow IPC body.
    fn bulk_insert_request_without_ipc_body(region_id: RegionId) -> RegionRequest {
        let mut request = bulk_insert_request_with_ipc(region_id, 3);
        let Some(Body::BulkInsert(bulk)) = &mut request.body else {
            panic!("fixture built a bulk insert request");
        };
        bulk.body = None;
        request
    }

    /// Builds a bulk-insert request whose header is a valid Arrow IPC message
    /// that is not a RecordBatch.
    fn bulk_insert_request_with_non_record_batch_header(region_id: RegionId) -> RegionRequest {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let mut encoder = FlightEncoder::default();
        let header = encoder.encode_schema(&schema).data_header;
        assert!(
            ipc::root_as_message(&header)
                .unwrap()
                .header_as_record_batch()
                .is_none()
        );
        bulk_insert_request_with_header(region_id, header)
    }

    /// Returns the shared payload allocation a [`bulk_insert_request`] built.
    fn bulk_payload(request: &RegionRequest) -> &Bytes {
        let Some(Body::BulkInsert(bulk)) = &request.body else {
            panic!("fixture built a bulk insert request");
        };
        let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &bulk.body else {
            panic!("fixture built an arrow ipc body");
        };
        &ipc.payload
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

    fn delete_request_with_rows(region_id: RegionId, rows: usize) -> RegionRequest {
        RegionRequest {
            header: None,
            body: Some(Body::Deletes(DeleteRequests {
                requests: vec![DeleteRequest {
                    region_id: region_id.as_u64(),
                    rows: Some(build_rows(&vec![0; rows])),
                    partition_expr_version: Some(PartitionExprVersion {
                        value: TEST_PARTITION_EXPR_VERSION,
                    }),
                }],
            })),
        }
    }

    fn tracked_attribution(rows: usize) -> WriteAttribution {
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
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        RecordInit {
            region_id,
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

    /// Builds a record from the standard fixture with an exclusive charge.
    ///
    /// Shared with later write-queue tests, which need the same record shape.
    pub(crate) fn record(exclusive_bytes: u64) -> Record {
        record_with_charge(RecordCharge::Estimated {
            exclusive_bytes,
            shared: Vec::new(),
        })
    }

    fn record_with_shared(exclusive_bytes: u64, shared: Vec<SharedCharge>) -> Record {
        record_with_charge(RecordCharge::Estimated {
            exclusive_bytes,
            shared,
        })
    }

    fn record_with_request(
        request: RegionRequest,
        exclusive_bytes: u64,
        shared: Vec<SharedCharge>,
    ) -> Record {
        let init = record_init_for(
            request,
            RecordCharge::Estimated {
                exclusive_bytes,
                shared,
            },
            Duration::from_secs(60),
        );
        Record::new(init).unwrap()
    }

    fn record_with_charge(charge: RecordCharge) -> Record {
        Record::new(record_init(charge, Duration::from_secs(60))).unwrap()
    }

    #[test]
    fn test_entry_id_is_unassigned_until_admission_assigns_it() {
        let mut record = record(10);
        assert_eq!(record.entry_id(), None);

        record.assign_entry_id(9);
        assert_eq!(record.entry_id(), Some(9));
    }

    #[test]
    fn test_record_new_rejects_unrepresentable_retry_deadline() {
        // `Duration::MAX` overflows any current `Instant` on this platform, so
        // construction reaches the deadline check.
        assert!(Instant::now().checked_add(Duration::MAX).is_none());
        let init = record_init(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                shared: Vec::new(),
            },
            Duration::MAX,
        );

        // An unrepresentable deadline fails construction instead of producing
        // a record whose deadline is already expired.
        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::DeadlineOverflow
        );
    }

    #[test]
    fn test_record_new_overflow_releases_shared_charges() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let shared = Arc::new(ledger.reserve(50).unwrap());
        let init = record_init(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                shared: shared_guard_vec(&shared),
            },
            Duration::MAX,
        );

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::DeadlineOverflow
        );

        // Construction failed before producing a record, so the consumed
        // initializer dropped its shared guard. The caller's reference is all
        // that keeps the charge alive.
        assert_eq!(ledger.retained_bytes(), 50);
        drop(shared);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_record_new_rejects_inconsistent_retry_evidence_and_releases_shared_charges() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let shared = Arc::new(ledger.reserve(50).unwrap());
        let mut init = record_init(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                shared: shared_guard_vec(&shared),
            },
            Duration::from_secs(60),
        );
        init.first_round_outcome = FirstRoundOutcome::RetryableFailure;
        init.retry_hint = RetryHint::NonRetryable;

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::InconsistentRetryEvidence
        );

        // Rejection consumes the initializer, which drops its shared guard.
        assert_eq!(ledger.retained_bytes(), 50);
        drop(shared);
        assert_eq!(ledger.retained_bytes(), 0);
    }

    #[test]
    fn test_record_new_accepts_matching_request_target() {
        let region_id = RegionId::new(TEST_TABLE_ID, 9);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.region_id = region_id;
        // The request targets the record's region and carries the version it
        // was routed with.
        init.request = insert_request(&[region_id]);

        let mut record = Record::new(init).unwrap();

        assert_eq!(record.region_id(), region_id);
        // The request keeps the version it was routed with; the record stores
        // no second copy that could disagree with it.
        let stored = record.request.as_ref().expect("record owns the request");
        assert_eq!(
            insert_version(&stored.request),
            Some(TEST_PARTITION_EXPR_VERSION)
        );

        let ledger = MemoryBudget::new(u64::MAX, 10);
        let retained = record.retain_request(ledger.reserve(1).unwrap()).unwrap();
        assert_eq!(
            insert_version(retained.request()),
            Some(TEST_PARTITION_EXPR_VERSION)
        );
    }

    #[test]
    fn test_record_new_preserves_absent_partition_expr_version() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_at_version(&[region_id], None);

        // A versionless request is legitimate at construction: queue
        // eligibility belongs to capture, and the record preserves the absence
        // through the retained-request transfer.
        let mut record = Record::new(init).unwrap();
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let retained = record.retain_request(ledger.reserve(1).unwrap()).unwrap();
        assert_eq!(insert_version(retained.request()), None);
    }

    /// A bulk-insert payload that reports the budget state observed at the
    /// moment it is dropped, so a test can check whether the shared charge
    /// covering it was still reserved.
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
            // exists, which is exactly the wrong order this test rejects.
            assert_eq!(
                self.budget.retained_bytes(),
                self.expected_retained_bytes,
                "request payload dropped after a charge covering it was released"
            );
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn test_record_new_drops_request_before_releasing_shared_charge_on_error() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let dropped = Arc::new(AtomicBool::new(false));
        let payload = Bytes::from_owner(BudgetProbePayload {
            data: Vec::new(),
            budget: ledger.clone(),
            dropped: Arc::clone(&dropped),
            expected_retained_bytes: 50,
        });
        // Same table, different region: comparing table ids alone would accept
        // this request, but it targets a region the record does not own. The
        // request is the payload's only owner.
        let request = bulk_insert_request(RegionId::new(TEST_TABLE_ID, 2), &payload);
        drop(payload);
        let init = record_init_for(
            request,
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                // The passed charge is the guard's only owner. An extra clone
                // would keep the reservation alive and hide a wrong order.
                shared: vec![Arc::new(ledger.reserve(50).unwrap())],
            },
            Duration::from_secs(60),
        );
        assert_eq!(ledger.retained_bytes(), 50);
        assert!(!dropped.load(Ordering::SeqCst));

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::RegionMismatch
        );

        // The payload dropped while its shared charge was still reserved, and
        // the consumed guard released the budget only afterwards.
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_record_new_drops_request_before_releasing_shared_charge_on_deadline_overflow() {
        const ROWS: usize = 3;
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut request = bulk_insert_request_with_ipc(region_id, ROWS);
        let payload = bulk_payload(&request).to_vec();
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let dropped = Arc::new(AtomicBool::new(false));
        let probe_payload = Bytes::from_owner(BudgetProbePayload {
            data: payload,
            budget: ledger.clone(),
            dropped: Arc::clone(&dropped),
            expected_retained_bytes: 50,
        });
        let Some(Body::BulkInsert(bulk)) = &mut request.body else {
            panic!("fixture built a bulk insert request");
        };
        let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = &mut bulk.body else {
            panic!("fixture built an arrow ipc body");
        };
        ipc.payload = probe_payload.clone();
        drop(probe_payload);

        let mut init = record_init_for(
            request,
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                // The passed charge is the guard's only owner. An extra clone
                // would keep the reservation alive and hide a wrong order.
                shared: vec![Arc::new(ledger.reserve(50).unwrap())],
            },
            Duration::MAX,
        );
        init.attribution = tracked_attribution(ROWS);
        assert_eq!(ledger.retained_bytes(), 50);
        assert!(!dropped.load(Ordering::SeqCst));

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::DeadlineOverflow
        );

        // The payload dropped while its shared charge was still reserved, and
        // the consumed guard released the budget only afterwards.
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_record_new_rejects_non_single_region_request() {
        let regions = [
            RegionId::new(TEST_TABLE_ID, 1),
            RegionId::new(TEST_TABLE_ID, 2),
        ];
        for request in [
            insert_request(&[]),
            delete_request(&[]),
            insert_request(&regions),
            delete_request(&regions),
            insert_request(&[regions[0], regions[0]]),
            delete_request(&[regions[0], regions[0]]),
        ] {
            let init =
                record_init_for(request, RecordCharge::Unmeasurable, Duration::from_secs(60));
            assert_eq!(
                Record::new(init).unwrap_err(),
                RecordInitError::NotSingleRegionRequest
            );
        }
    }

    #[test]
    fn test_record_new_rejects_unsupported_request() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        for request in [
            RegionRequest {
                header: None,
                body: Some(Body::Flush(FlushRequest {
                    region_id: region_id.as_u64(),
                })),
            },
            RegionRequest {
                header: None,
                body: None,
            },
        ] {
            let init =
                record_init_for(request, RecordCharge::Unmeasurable, Duration::from_secs(60));
            assert_eq!(
                Record::new(init).unwrap_err(),
                RecordInitError::UnsupportedRequest
            );
        }
    }

    #[test]
    fn test_record_new_rejects_request_targeting_another_region() {
        let target = RegionId::new(TEST_TABLE_ID, 2);
        for request in [
            insert_request(&[target]),
            delete_request(&[target]),
            bulk_insert_request(target, &Bytes::new()),
        ] {
            let init =
                record_init_for(request, RecordCharge::Unmeasurable, Duration::from_secs(60));
            assert_eq!(
                Record::new(init).unwrap_err(),
                RecordInitError::RegionMismatch
            );
        }
    }

    #[test]
    fn test_record_new_rejects_request_targeting_another_table() {
        let target = RegionId::new(TEST_TABLE_ID + 1, 1);
        for request in [
            insert_request(&[target]),
            delete_request(&[target]),
            bulk_insert_request(target, &Bytes::new()),
        ] {
            let init =
                record_init_for(request, RecordCharge::Unmeasurable, Duration::from_secs(60));
            assert_eq!(
                Record::new(init).unwrap_err(),
                RecordInitError::RegionMismatch
            );
        }
    }

    #[test]
    fn test_record_new_accepts_matching_tracked_insert_row_count() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_with_rows(&[region_id], &[3]);
        init.attribution = tracked_attribution(3);

        let record = Record::new(init).unwrap();

        assert!(record.attribution().is_tracked());
        assert_eq!(record.attribution().row_count(), 3);
    }

    #[test]
    fn test_record_new_rejects_tracked_insert_with_fewer_attribution_rows() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_with_rows(&[region_id], &[3]);
        init.attribution = tracked_attribution(2);

        // A tracked attribution that covers fewer rows than the request cannot
        // acknowledge every written row.
        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountMismatch {
                expected: 3,
                actual: 2,
            }
        );
    }

    #[test]
    fn test_record_new_rejects_tracked_insert_with_more_attribution_rows() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_with_rows(&[region_id], &[3]);
        init.attribution = tracked_attribution(5);

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountMismatch {
                expected: 3,
                actual: 5,
            }
        );
    }

    #[test]
    fn test_record_new_accepts_matching_tracked_delete_row_count() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = delete_request_with_rows(region_id, 3);
        init.attribution = tracked_attribution(3);

        let record = Record::new(init).unwrap();

        assert!(record.attribution().is_tracked());
        assert_eq!(record.attribution().row_count(), 3);
    }

    #[test]
    fn test_record_new_rejects_tracked_delete_row_count_mismatch() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = delete_request_with_rows(region_id, 3);
        init.attribution = tracked_attribution(2);

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountMismatch {
                expected: 3,
                actual: 2,
            }
        );
    }

    #[test]
    fn test_record_new_rejects_tracked_delete_with_more_attribution_rows() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = delete_request_with_rows(region_id, 3);
        init.attribution = tracked_attribution(5);

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountMismatch {
                expected: 3,
                actual: 5,
            }
        );
    }

    #[test]
    fn test_record_new_accepts_untracked_insert_with_rows() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_with_rows(&[region_id], &[3]);
        // An untracked request carries no progress owner, so there is no
        // acknowledgement to reconcile with its row count.
        init.attribution = WriteAttribution::default();

        let record = Record::new(init).unwrap();

        assert!(!record.attribution().is_tracked());
        assert_eq!(record.attribution().row_count(), 0);
    }

    #[test]
    fn test_record_new_accepts_untracked_delete_with_rows() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = delete_request_with_rows(region_id, 3);
        init.attribution = WriteAttribution::default();

        let record = Record::new(init).unwrap();

        assert!(!record.attribution().is_tracked());
    }

    #[test]
    fn test_record_new_accepts_untracked_bulk_insert_without_strict_row_count_validation() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        for request in [
            bulk_insert_request_with_ipc(region_id, 3),
            bulk_insert_request_with_header(region_id, Bytes::new()),
            bulk_insert_request_without_ipc_body(region_id),
            bulk_insert_request_with_header(region_id, Bytes::from_static(b"invalid")),
            bulk_insert_request_with_non_record_batch_header(region_id),
            bulk_insert_request_with_header(region_id, negative_record_batch_ipc_header().into()),
        ] {
            let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
            init.request = request;
            init.attribution = WriteAttribution::default();

            let record = Record::new(init).unwrap();

            assert!(!record.attribution().is_tracked());
            assert_eq!(record.attribution().row_count(), 0);
        }
    }

    #[test]
    fn test_record_new_accepts_untracked_spans_without_owner() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_with_rows(&[region_id], &[3]);
        // An untracked attribution may cover a different number of rows: no
        // owner consumes the count, and the row-count comparison is skipped.
        init.attribution = WriteAttribution::new(2, None);

        let record = Record::new(init).unwrap();

        assert!(!record.attribution().is_tracked());
        assert_eq!(record.attribution().row_count(), 2);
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
    fn test_record_new_rejects_mixed_attribution_row_count_mismatch() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let progress = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(2, Some(progress));
        attribution.extend(WriteAttribution::new(2, None));
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_with_rows(&[region_id], &[3]);
        init.attribution = attribution;

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountMismatch {
                expected: 3,
                actual: 4,
            }
        );
    }

    #[test]
    fn test_record_new_rejects_overflowing_untracked_attribution() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_with_rows(&[region_id], &[3]);
        // `record()` computes the cumulative row count before checking
        // ownership, so an overflowing untracked attribution cannot be
        // acknowledged and must not enter a record.
        let mut attribution = WriteAttribution::new(usize::MAX, None);
        attribution.extend(WriteAttribution::new(1, None));
        init.attribution = attribution;

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountOverflow
        );
    }

    #[test]
    fn test_record_new_accepts_tracked_bulk_insert() {
        // A tracked bulk insert compares the Arrow IPC RecordBatch header's
        // row count, read by `request_row_count`, with the attribution row
        // count.
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = bulk_insert_request_with_ipc(region_id, 3);
        init.attribution = tracked_attribution(3);

        let record = Record::new(init).unwrap();

        assert!(record.attribution().is_tracked());
        assert_eq!(record.attribution().row_count(), 3);
    }

    #[test]
    fn test_record_new_rejects_tracked_bulk_insert_with_fewer_attribution_rows() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = bulk_insert_request_with_ipc(region_id, 3);
        init.attribution = tracked_attribution(2);

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountMismatch {
                expected: 3,
                actual: 2,
            }
        );
    }

    #[test]
    fn test_record_new_rejects_tracked_bulk_insert_with_more_attribution_rows() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = bulk_insert_request_with_ipc(region_id, 3);
        init.attribution = tracked_attribution(4);

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountMismatch {
                expected: 3,
                actual: 4,
            }
        );
    }

    #[test]
    fn test_record_new_accepts_zero_row_arrow_ipc_bulk_insert() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let request = bulk_insert_request_with_ipc(region_id, 0);
        assert_eq!(request_row_count(&request), Ok(0));
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = request;
        init.attribution = tracked_attribution(0);

        let record = Record::new(init).unwrap();

        assert!(record.attribution().is_tracked());
        assert_eq!(record.attribution().row_count(), 0);
    }

    #[test]
    fn test_record_new_rejects_zero_row_arrow_ipc_bulk_insert_with_nonzero_attribution() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let request = bulk_insert_request_with_ipc(region_id, 0);
        assert_eq!(request_row_count(&request), Ok(0));
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = request;
        init.attribution = tracked_attribution(2);

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountMismatch {
                expected: 0,
                actual: 2,
            }
        );
    }

    #[test]
    fn test_record_new_rejects_tracked_bulk_insert_with_missing_ipc_header() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        for request in [
            bulk_insert_request_with_header(region_id, Bytes::new()),
            bulk_insert_request_without_ipc_body(region_id),
        ] {
            for attribution_rows in [0, 2] {
                let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
                init.request = request.clone();
                init.attribution = tracked_attribution(attribution_rows);

                assert_eq!(
                    Record::new(init).unwrap_err(),
                    RecordInitError::MissingBulkInsertIpcHeader
                );
            }
        }
    }

    #[test]
    fn test_record_new_rejects_tracked_bulk_insert_with_negative_record_batch_length() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let request =
            bulk_insert_request_with_header(region_id, negative_record_batch_ipc_header().into());
        for attribution_rows in [0, 2] {
            let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
            init.request = request.clone();
            init.attribution = tracked_attribution(attribution_rows);

            assert_eq!(
                Record::new(init).unwrap_err(),
                RecordInitError::InvalidBulkInsertIpcHeader
            );
        }
    }

    #[test]
    fn test_record_new_rejects_tracked_bulk_insert_with_invalid_ipc_header() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        for request in [
            bulk_insert_request_with_header(region_id, Bytes::from_static(b"invalid")),
            bulk_insert_request_with_non_record_batch_header(region_id),
        ] {
            for attribution_rows in [0, 2] {
                let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
                init.request = request.clone();
                init.attribution = tracked_attribution(attribution_rows);

                assert_eq!(
                    Record::new(init).unwrap_err(),
                    RecordInitError::InvalidBulkInsertIpcHeader
                );
            }
        }
    }

    #[test]
    fn test_record_new_rejects_overflowing_tracked_attribution() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_with_rows(&[region_id], &[3]);
        let first = Arc::new(WriteProgress::default());
        let second = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(usize::MAX, Some(Arc::clone(&first)));
        attribution.extend(WriteAttribution::new(1, Some(Arc::clone(&second))));
        init.attribution = attribution;

        // The attribution's spans overflow `usize`, so no request could be
        // acknowledged from it and it must not enter a record.
        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountOverflow
        );
        // Construction never records progress.
        assert_eq!(first.written(), 0);
        assert_eq!(second.written(), 0);
    }

    #[test]
    fn test_record_new_rejects_overflowing_tracked_bulk_attribution() {
        // A bulk attribution is acknowledged the same way as an insert or
        // delete attribution, and its overflow check runs before reading the
        // request's row count, so an overflowing span vector is unusable.
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = bulk_insert_request_with_ipc(region_id, 3);
        let mut attribution = tracked_attribution(usize::MAX);
        attribution.extend(tracked_attribution(1));
        init.attribution = attribution;

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountOverflow
        );
    }

    #[test]
    fn test_record_new_row_count_mismatch_releases_shared_charges() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let shared = Arc::new(ledger.reserve(50).unwrap());
        let mut init = record_init(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                shared: shared_guard_vec(&shared),
            },
            Duration::from_secs(60),
        );
        init.request = insert_request_with_rows(&[RegionId::new(TEST_TABLE_ID, 1)], &[3]);
        init.attribution = tracked_attribution(2);

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::AttributionRowCountMismatch {
                expected: 3,
                actual: 2,
            }
        );

        // Rejection consumes the initializer, which drops its shared guard.
        assert_eq!(ledger.retained_bytes(), 50);
        drop(shared);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_admission_window_restarts_the_deadline() {
        let budget = Duration::from_secs(5);
        let init = record_init(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                shared: Vec::new(),
            },
            budget,
        );
        let mut record = Record::new(init).unwrap();
        let admission = Instant::now();

        record.start_admission_window(admission);

        assert_eq!(record.retry_deadline(), admission + budget);
        assert!(record.is_before_deadline_at(admission));
        assert!(record.is_before_deadline_at(admission + budget - Duration::from_nanos(1)));
        assert!(!record.is_before_deadline_at(admission + budget));
    }

    #[test]
    fn test_zero_retry_budget_closes_window_at_admission() {
        let budget = Duration::ZERO;
        let init = record_init(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                shared: Vec::new(),
            },
            budget,
        );
        let mut record = Record::new(init).unwrap();
        let admission = Instant::now();

        record.start_admission_window(admission);

        // The window opens and closes at the admission instant, and the
        // strict deadline check already fails there.
        assert_eq!(record.retry_deadline(), admission);
        assert!(!record.is_before_deadline_at(admission));
    }

    #[test]
    fn test_is_before_deadline_at_is_strict() {
        let mut record = record(10);
        let deadline = Instant::now() + Duration::from_secs(60);
        record.set_deadline(deadline);

        assert!(record.is_before_deadline_at(deadline - Duration::from_nanos(1)));
        assert!(!record.is_before_deadline_at(deadline));
        assert!(!record.is_before_deadline_at(deadline + Duration::from_nanos(1)));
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
            region_id,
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
            charge: RecordCharge::Estimated {
                exclusive_bytes: 10,
                shared: Vec::new(),
            },
        };

        let record = Record::new(init).unwrap();

        assert_eq!(record.region_id(), region_id);
        assert_eq!(record.first_peer(), &first_peer);
        assert_eq!(record.first_round_ordinal(), 5);
        assert_eq!(record.peer_batch_slot(), 2);
        assert_eq!(record.plan_meta(), &plan_meta);
        assert_eq!(record.replay_policy(), &replay_policy);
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
        let record = record_with_shared(10, shared_guard_vec(&shared));
        assert_eq!(Arc::strong_count(&shared), 2);

        // The unadmitted record holds the shared charge through its request
        // ownership; dropping the caller's reference is not enough to release
        // it.
        drop(shared);
        assert_eq!(ledger.retained_bytes(), 50);

        drop(record);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_unadmitted_record_drops_request_before_releasing_shared_charge() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let dropped = Arc::new(AtomicBool::new(false));
        let payload = Bytes::from_owner(BudgetProbePayload {
            data: Vec::new(),
            budget: ledger.clone(),
            dropped: Arc::clone(&dropped),
            expected_retained_bytes: 50,
        });
        let request = bulk_insert_request(RegionId::new(TEST_TABLE_ID, 1), &payload);
        drop(payload);
        let shared = Arc::new(ledger.reserve(50).unwrap());
        let record = record_with_request(request, 10, shared_guard_vec(&shared));
        assert_eq!(Arc::strong_count(&shared), 2);

        drop(shared);
        assert_eq!(ledger.retained_bytes(), 50);
        assert!(!dropped.load(Ordering::SeqCst));

        // Normal destruction of an untransferred request must release the
        // request payload before the shared charge covering it.
        drop(record);
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_retain_request_transfers_request_and_shared_charges_once() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let shared = Arc::new(ledger.reserve(50).unwrap());
        let mut record = record_with_shared(10, shared_guard_vec(&shared));
        assert_eq!(record.shared_charges().len(), 1);
        assert_eq!(record.exclusive_bytes(), Some(10));
        assert_eq!(Arc::strong_count(&shared), 2);

        // Model admission: the request charge covers the request allocation
        // plus a flat per-record allowance chosen by the admission layer.
        let request_charge = ledger.reserve(10 + TEST_REQUEST_ALLOWANCE).unwrap();
        let retained = Arc::new(record.retain_request(request_charge).unwrap());

        // The record no longer owns any part of the request allocation; the
        // handle holds the only strong reference to it.
        assert!(record.shared_charges().is_empty());
        let request_weak = retained.request_weak();
        assert_eq!(request_weak.strong_count(), 1);
        assert_eq!(Arc::strong_count(&shared), 2);
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);

        // A second transfer fails and builds no handle. The charge it was
        // given is dropped, releasing that reservation, and the record still
        // owns nothing of the request.
        let retry_charge = ledger.reserve(7).unwrap();
        assert!(matches!(
            record.retain_request(retry_charge),
            Err(RetainRequestError::RequestAlreadyRetained)
        ));
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);
        assert_eq!(record.exclusive_bytes(), Some(10));
        assert!(record.shared_charges().is_empty());

        // The record-only estimate stays retrievable and never carries shared
        // guards.
        match record
            .take_exclusive_estimate()
            .expect("record still owns its record-only charge")
        {
            RecordCharge::Estimated {
                exclusive_bytes,
                shared,
            } => {
                assert_eq!(exclusive_bytes, 10);
                assert!(shared.is_empty());
            }
            RecordCharge::Unmeasurable => panic!("fixture retained a measurable charge"),
        }
        assert!(record.take_exclusive_estimate().is_none());

        let rpc_copy = Arc::clone(&retained);
        assert_eq!(request_weak.strong_count(), 1);
        assert!(retained.request().body.is_some());

        // Dropping the record releases none of the request-owned charges.
        drop(record);
        assert_eq!(request_weak.strong_count(), 1);
        assert_eq!(Arc::strong_count(&shared), 2);
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);

        // Dropping one handle keeps the charge while the clone still reaches
        // the request allocation.
        drop(retained);
        assert_eq!(request_weak.strong_count(), 1);
        assert_eq!(Arc::strong_count(&shared), 2);
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);

        // The last handle destroys the request allocation and releases the
        // request charge exactly once; the shared guard is still held by the
        // test.
        drop(rpc_copy);
        assert_eq!(request_weak.strong_count(), 0);
        assert_eq!(Arc::strong_count(&shared), 1);
        assert_eq!(ledger.retained_bytes(), 50);

        drop(shared);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_retained_request_drops_request_before_releasing_shared_charge() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let dropped = Arc::new(AtomicBool::new(false));
        let payload = Bytes::from_owner(BudgetProbePayload {
            data: Vec::new(),
            budget: ledger.clone(),
            dropped: Arc::clone(&dropped),
            // The shared guard and the request charge are still reserved when
            // the payload drops.
            expected_retained_bytes: 50 + 10 + TEST_REQUEST_ALLOWANCE,
        });
        let request = bulk_insert_request(RegionId::new(TEST_TABLE_ID, 1), &payload);
        drop(payload);
        let mut record = record_with_request(
            request,
            10,
            // The retained handle below becomes the guard's only owner, so its
            // drop ends the reservation.
            vec![Arc::new(ledger.reserve(50).unwrap())],
        );
        let request_charge = ledger.reserve(10 + TEST_REQUEST_ALLOWANCE).unwrap();
        let retained = record.retain_request(request_charge).unwrap();
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);
        drop(record);
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);
        assert!(!dropped.load(Ordering::SeqCst));

        drop(retained);

        // The last handle dropped the request before releasing the charges
        // covering it, then released both guards.
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_take_exclusive_estimate_keeps_the_request_ownership_unit_intact() {
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let shared = Arc::new(ledger.reserve(50).unwrap());
        let mut record = record_with_shared(10, shared_guard_vec(&shared));

        // Taking the record-only charge first must not move the shared guards:
        // they belong to the request ownership unit.
        match record
            .take_exclusive_estimate()
            .expect("record owns its charge")
        {
            RecordCharge::Estimated {
                exclusive_bytes,
                shared: charge_shared,
            } => {
                assert_eq!(exclusive_bytes, 10);
                assert!(charge_shared.is_empty());
            }
            RecordCharge::Unmeasurable => panic!("fixture retained a measurable charge"),
        }
        assert_eq!(record.exclusive_bytes(), None);
        assert_eq!(record.shared_charges().len(), 1);
        assert_eq!(Arc::strong_count(&shared), 2);

        // The request can still be transferred with its shared guards.
        let request_charge = ledger.reserve(10 + TEST_REQUEST_ALLOWANCE).unwrap();
        let retained = record.retain_request(request_charge).unwrap();
        assert!(record.shared_charges().is_empty());
        assert_eq!(Arc::strong_count(&shared), 2);
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);

        drop(record);
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);
        drop(retained);
        assert_eq!(ledger.retained_bytes(), 50);
        drop(shared);
        assert_eq!(ledger.retained_bytes(), 0);
    }

    #[test]
    fn test_take_unmeasurable_exclusive_estimate() {
        let mut record = record_with_charge(RecordCharge::Unmeasurable);
        let request_weak = Arc::downgrade(
            &record
                .request
                .as_ref()
                .expect("record owns its request")
                .request,
        );
        assert!(record.request.is_some());
        assert_eq!(request_weak.strong_count(), 1);
        assert_eq!(record.exclusive_bytes(), None);

        let estimate = record
            .take_exclusive_estimate()
            .expect("record holds an unmeasurable estimate");
        assert!(matches!(estimate, RecordCharge::Unmeasurable));

        // Taking the estimate leaves request ownership intact, and dropping
        // the returned estimate releases nothing.
        assert!(record.request.is_some());
        assert_eq!(request_weak.strong_count(), 1);
        assert!(request_weak.upgrade().is_some());
        assert_eq!(record.exclusive_bytes(), None);
        assert!(record.take_exclusive_estimate().is_none());

        drop(estimate);
        assert!(record.request.is_some());
        assert_eq!(request_weak.strong_count(), 1);

        // The request can still be transferred through the normal ownership
        // path.
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let retained = record.retain_request(ledger.reserve(1).unwrap()).unwrap();
        assert!(record.request.is_none());
        assert_eq!(ledger.retained_bytes(), 1);
        drop(record);
        assert_eq!(ledger.retained_bytes(), 1);
        assert_eq!(request_weak.strong_count(), 1);
        drop(retained);
        assert_eq!(request_weak.strong_count(), 0);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_records_share_one_bytes_payload_until_the_last_handle_drops() {
        const PAYLOAD_LEN: usize = 4096;

        let payload = Bytes::from(vec![7_u8; PAYLOAD_LEN]);
        let ledger = MemoryBudget::new(u64::MAX, 10);
        let shared = Arc::new(ledger.reserve(PAYLOAD_LEN as u64).unwrap());
        let region_id = RegionId::new(TEST_TABLE_ID, 1);

        // Two real region requests clone the same `Bytes`, so both reference
        // one backing allocation, and both records hold a clone of the same
        // shared charge.
        let mut first = record_with_request(
            bulk_insert_request(region_id, &payload),
            10,
            shared_guard_vec(&shared),
        );
        let mut second = record_with_request(
            bulk_insert_request(region_id, &payload),
            10,
            shared_guard_vec(&shared),
        );
        assert_eq!(Arc::strong_count(&shared), 3);

        let first_charge = ledger.reserve(10 + TEST_REQUEST_ALLOWANCE).unwrap();
        let second_charge = ledger.reserve(10 + TEST_REQUEST_ALLOWANCE).unwrap();
        let first_handle = first.retain_request(first_charge).unwrap();
        let second_handle = second.retain_request(second_charge).unwrap();
        assert_eq!(
            ledger.retained_bytes(),
            PAYLOAD_LEN as u64 + 2 * (10 + TEST_REQUEST_ALLOWANCE)
        );

        // Both retained requests read the same backing allocation.
        let payload_ptr = payload.as_ptr();
        let first_bytes = bulk_payload(first_handle.request());
        let second_bytes = bulk_payload(second_handle.request());
        assert_eq!(first_bytes.as_ptr(), payload_ptr);
        assert_eq!(second_bytes.as_ptr(), payload_ptr);
        assert_eq!(first_bytes.len(), PAYLOAD_LEN);

        // The records no longer own a request; dropping them releases neither
        // a shared charge nor a request charge.
        drop((first, second));
        assert_eq!(Arc::strong_count(&shared), 3);
        assert_eq!(
            ledger.retained_bytes(),
            PAYLOAD_LEN as u64 + 2 * (10 + TEST_REQUEST_ALLOWANCE)
        );

        // The handles keep the payload allocation reachable after the test's
        // own reference is gone.
        drop(payload);
        assert_eq!(bulk_payload(second_handle.request()).as_ptr(), payload_ptr);
        assert_eq!(
            &bulk_payload(second_handle.request())[..],
            &vec![7_u8; PAYLOAD_LEN][..]
        );

        // Releasing one handle releases only its own request charge; the
        // other handle still reaches the payload and still holds a shared
        // guard.
        drop(first_handle);
        assert_eq!(Arc::strong_count(&shared), 2);
        assert_eq!(
            ledger.retained_bytes(),
            PAYLOAD_LEN as u64 + 10 + TEST_REQUEST_ALLOWANCE
        );
        assert_eq!(bulk_payload(second_handle.request()).as_ptr(), payload_ptr);

        // The last handle releases the second request charge. The shared
        // charge outlives both handles because the test still holds the
        // original guard.
        drop(second_handle);
        assert_eq!(Arc::strong_count(&shared), 1);
        assert_eq!(ledger.retained_bytes(), PAYLOAD_LEN as u64);

        drop(shared);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_first_round_outcome_and_retry_hint_are_independent() {
        // Both facts are retained verbatim and can legitimately disagree; the
        // record layer does not derive one from the other. These are the
        // pairs the capture mapping can produce: typed non-submission keeps
        // its hint even when the hint is non-retryable, and retryable
        // failures and unknown submissions keep a retryable hint.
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
