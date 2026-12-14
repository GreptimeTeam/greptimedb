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
//! A record holds one original `RegionRequest` allocation together with the
//! shared charges covering memory reachable from it. They form one ownership
//! unit: [`Record::retain_request`] moves the unit whole into a
//! [`RetainedRequest`], and no operation can release the request while a guard
//! covering it is alive, or release such a guard while the request is
//! reachable.
//!
//! Charges come in two parts. A [`SharedCharge`] bills memory shared with other
//! records and is released when its last clone drops. The record's exclusive
//! estimate covers allocations it owns alone. Admission bills that estimate
//! into a `ChargeGuard` together with a flat per-handle allowance; the guard
//! moves with the request ownership, so the estimate stays billed until the
//! last retained handle drops, even after the record itself is gone. The
//! accounting model for both parts lives in [`write_queue`](crate::write_queue).
//! The type documentation below states only each type's own responsibility.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use api::v1::SemanticType;
use api::v1::region::RegionRequest;
use api::v1::region::region_request::Body;
use common_error::ext::RetryHint;
use common_meta::peer::Peer;
use datatypes::schema::ColumnSchema;
use store_api::codec::PrimaryKeyEncoding;
use store_api::storage::{ColumnId, RegionId};
use table::metadata::TableIdent;

use crate::write_queue::ledger::ChargeGuard;
use crate::write_request::{
    WriteAttribution, WriteRequestTargetError, write_request_target, write_row_count,
};

/// Identifies one queued record for the lifetime of the admission that
/// assigned it and that admission's clones.
///
/// Ids are unique within that admission and are never reused there; once its
/// counter is exhausted, admission is rejected instead of wrapping. Ids are
/// not global or process-wide identifiers: independently constructed
/// admissions allocate from separate counters, so ids assigned by different
/// admissions may collide, even when those admissions share one budget. An id
/// orders admission within one admission only; it is not a FIFO or replay
/// ordering key.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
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
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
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
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) enum FlowDecision {
    /// The region request does not belong to a flow.
    NonFlow,
    /// The region request belongs to a flow source.
    FlowSource,
}

/// Immutable planning decisions needed to replay a region request.
///
/// These values are captured at planning time and retained on the record.
/// Replay must not recompute them from refreshed routing or table metadata:
/// the retained request was built for this policy, and a later view may
/// describe a different target.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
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

/// The planning-time view of one column used by replay compatibility checks.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) struct ColumnCompatibility {
    /// The column id observed at planning time.
    pub(crate) column_id: ColumnId,
    /// The planning-time column schema. Its `name` is the authoritative column
    /// name.
    pub(crate) schema: ColumnSchema,
    /// The semantic type retained separately from [`ColumnSchema`].
    pub(crate) semantic_type: SemanticType,
}

/// Planning-time schema and route identity retained for same-region replay.
///
/// This is the record's copy of the planning metadata. It is never
/// rebuilt from refreshed routing state: replay compares against these values
/// to decide whether the retained request still targets the same write target.
///
/// The partition-expression version is not duplicated here. The retained
/// request was routed with a version (or without one) and keeps it; that copy
/// is the authority replay reads. A record does not decide queue eligibility:
/// the capture layer admits only the supported subset, and this type preserves
/// whatever version the request carries.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) struct PlanMeta {
    /// The authoritative planning-time table identity. Admission requires its
    /// table id to match the record's [`Record::region_id`]; `version` is
    /// retained but not compared at admission.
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
/// wrapper itself. Cloning the `Arc` only increments a count; the charge is
/// released when the last reference drops.
///
/// Every owner that can reach the shared allocation must hold a clone for as
/// long as it can reach it. An owner outside the queue is invisible to
/// admission and must keep its own clone; the API cannot enforce that.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) type SharedCharge = Arc<ChargeGuard>;

/// The caller's retained-charge estimate for one record.
///
/// The estimate is caller-provided: the ledger bills the supplied values and
/// does not measure allocations or verify accuracy. The module documentation
/// describes the accounting model and the over- and under-reporting boundaries
/// of this estimate.
#[derive(Debug)]
#[must_use = "dropping this estimate releases its shared charges and discards the exclusive-byte valuation"]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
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
        /// and the backing buffer of `shared`. [`Record::new`] separates every
        /// allocation represented by a [`SharedCharge`] from this estimate;
        /// those are billed once through that guard and excluded here.
        ///
        /// Size each dynamically sized buffer by its retained capacity
        /// (`String::capacity`, `Vec::capacity`). A `WriteProgress` that the
        /// attribution shares with code outside the queue is not exclusively
        /// owned and belongs in a [`SharedCharge`] instead.
        ///
        /// This is one caller-supplied number, not an exact measurement of the
        /// record's objects, and the ledger cannot split it safely. Admission
        /// bills it together with the flat request-handle allowance, and the
        /// resulting guard follows the request ownership (see the
        /// [module docs](self)), so the metadata portion stays charged until
        /// the last retained request handle drops even after the record itself
        /// is gone. That conservatively over-charges the metadata rather than
        /// risk releasing a request-owned charge while the request is still
        /// reachable.
        exclusive_bytes: u64,
        /// Guards for allocations shared with other queue records. Each guard
        /// must come from the admitting ledger; shared memory is billed once
        /// for all holders and is not part of `exclusive_bytes`.
        ///
        /// [`Record::new`] moves these guards into the record's request
        /// ownership, and [`Record::retain_request`] transfers them to the
        /// retained-request handle. A charge returned by
        /// [`Record::take_exclusive_estimate`] therefore has an empty list.
        /// Admission moves every guard conservatively, including guards
        /// covering record metadata, because it cannot tell what the request
        /// can reach.
        shared: Vec<SharedCharge>,
    },
    /// The caller cannot provide a safe estimate for the retained charge;
    /// admission must fail closed.
    Unmeasurable,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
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
/// The allocation and the shared guards covering memory it can reach are one
/// ownership unit (see the [module docs](self)). [`Record::new`] builds both
/// together, and [`Record::retain_request`] moves both, unsplit, into a
/// [`RetainedRequest`].
struct RecordRequest {
    /// Declared before the shared guards so dropping this unit destroys the
    /// request allocation before releasing its charges.
    request: Arc<RegionRequest>,
    shared: Vec<SharedCharge>,
}

/// A retained request handle that keeps the request allocation and the
/// record's whole charge alive together.
///
/// After admission this handle is the only way to reach the request: the raw
/// `Arc<RegionRequest>` is never exposed, so every owner of the request
/// allocation also owns the charge that covers it. Cloning an
/// `Arc<RetainedRequest>` shares one accounted allocation; dropping the last
/// clone releases the request reference, the shared guards moved with it, and
/// the charge guard that bills the record's exclusive estimate, in that order.
///
/// The handle is not a settlement owner. The admitted-record owner added by
/// the admission layer is; it must stay alive across the whole replay
/// lifecycle and publish the terminal result. The settlement model, including
/// how an unresolved submission must be settled, is defined in the
/// [`write_queue`](crate::write_queue) module documentation. This layer starts
/// no replay from a retained request, and callers must not start one either.
///
/// An independently allocated copy of the request is not covered by the charge
/// this handle holds: the component that copies must estimate the new
/// allocations itself and, while the copy still references shared backing
/// memory, retain the matching [`SharedCharge`] as well.
///
/// # Transport contract
///
/// The component that submits the retained request must hold a clone of the
/// `Arc<RetainedRequest>` for the whole asynchronous operation, so the
/// allocation, the shared guards and the whole-record charge stay alive while
/// the RPC is in flight. [`Self::request`] borrows the retained allocation, so
/// encoding a borrowed request never copies the payload.
///
/// A transport that needs an owned handle must derive it from the same
/// allocation and keep it confined to the operation that holds this handle.
/// It must not deep-copy the `RegionRequest`: a copy allocates memory outside
/// this charge, and any such copy, like every other allocation the transport
/// adds, is the responsibility of the component that creates it. The concrete
/// hand-off belongs to future replay integration; this layer does not create
/// one.
#[must_use = "dropping this handle releases the retained request and its charges"]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) struct RetainedRequest {
    /// Declared before the charge and the shared guards so the last clone
    /// drops the request reference before releasing them.
    request: Arc<RegionRequest>,
    /// Every shared guard the record's request ownership carried, moved here
    /// when the request was transferred. Admission cannot distinguish
    /// request-reachable allocations from record metadata, so all guards stay
    /// charged while this handle exists, even after the record is settled.
    _shared: Vec<SharedCharge>,
    /// The admission-created guard that bills the record's whole exclusive
    /// estimate plus the flat request-handle allowance. It is released only
    /// when the last handle drops, after the record itself may be gone.
    _request_charge: ChargeGuard,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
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
    /// when the last handle is dropped. It grants no ownership, so it cannot
    /// bypass the charge contract.
    #[cfg(test)]
    pub(crate) fn request_weak(&self) -> std::sync::Weak<RegionRequest> {
        Arc::downgrade(&self.request)
    }

    /// Returns the retained region request payload.
    ///
    /// The borrow takes no ownership and does not tell the queue whether an
    /// external caller used the request. A caller that sends it must keep the
    /// admitted-record settlement owner alive through the whole RPC; that
    /// owner, not this handle, decides the terminal settlement.
    ///
    /// A ref-counted handle derived from this borrow that shares memory with
    /// the retained request, such as a `bytes::Bytes` clone, must not outlive
    /// this `RetainedRequest` unless the caller also retains the matching
    /// [`SharedCharge`]. The borrow transfers no charge, so an uncharged
    /// shared handle that escapes can keep shared memory alive after its
    /// charge is released.
    pub(crate) fn request(&self) -> &RegionRequest {
        &self.request
    }
}

/// One original region request and the state needed to replay it.
///
/// While the record owns the request, the allocation and the shared guards
/// covering memory it can reach form one ownership unit ([`RecordRequest`]).
/// [`Record::retain_request`] moves that unit, whole, into a
/// [`RetainedRequest`]; after that the record holds no part of the request.
#[must_use = "dropping this record releases the request ownership and charge estimate it carries"]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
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
    /// The original materialized region request together with the shared
    /// guards covering memory it can reach; `None` once
    /// [`Record::retain_request`] transferred both.
    request: Option<RecordRequest>,
    /// Planning-time identity used to validate same-region replay.
    plan_meta: PlanMeta,
    /// Planning decisions that replay must not recompute.
    replay_policy: ReplayPolicy,
    /// The absolute deadline after which no replay may be authorized. Derived
    /// from the admission instant and the retry budget, so admission restarts
    /// it together with the window.
    deadline: Instant,
    /// The record's whole exclusive-charge estimate, kept for the settlement
    /// owner to consume. It never carries shared guards: [`Record::new`] moved
    /// those to the request ownership, where they stay until
    /// [`Record::retain_request`] transfers them. The estimate is a valuation,
    /// not a guard; [`Record::take_exclusive_estimate`] may remove it at any
    /// point, and a record dropped with the estimate still attached only
    /// discards that valuation. Nothing here enforces a settlement instant.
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
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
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
    /// Row ownership retained for replay acknowledgement.
    ///
    /// For a bulk insert, the attribution must cover exactly the rows of the
    /// request's Arrow IPC payload: the capture layer builds both from the same
    /// row mask. [`Record::new`] does not decode the payload, so it cannot
    /// reject a mismatched bulk attribution at construction; the mismatch
    /// surfaces when the acknowledgement calls
    /// [`WriteAttribution::record`](crate::write_request::WriteAttribution::record).
    pub(crate) attribution: WriteAttribution,
    /// The original materialized region request. Ownership is transferred to
    /// the record, so the payload charge can follow the one retained request
    /// allocation and the caller must not retain a clone.
    ///
    /// The caller must obtain ownership of the original allocation rather
    /// than deep-copying the request: `RegionRequest::clone()` allocates a
    /// second, uncharged request. If the caller cannot obtain ownership, it
    /// must fail closed or mark the candidate non-admissible instead of
    /// falling back to a copy.
    ///
    /// How the capture and dispatch layers each hand the original allocation
    /// to this field is their own concern; the record only requires that the
    /// value handed in is the original request.
    pub(crate) request: RegionRequest,
    /// Planning-time identity used to validate same-region replay.
    pub(crate) plan_meta: PlanMeta,
    /// Planning decisions that replay must not recompute.
    pub(crate) replay_policy: ReplayPolicy,
    /// The retry lifetime measured from admission, not record construction.
    /// A zero budget closes the window at admission: the record is accepted
    /// but can never authorize a replay, so the queue owner settles it from
    /// the first-round history without sending an RPC.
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
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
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
    /// A tracked attribution's row counts do not fit in `usize`, so the record
    /// cannot acknowledge or repartition it.
    AttributionRowCountOverflow,
    /// A tracked insert or delete request carries a different number of rows
    /// than [`RecordInit::attribution`] covers.
    ///
    /// `expected` is the row count the request carries and `actual` is the row
    /// count the attribution covers. Bulk inserts are exempt: their rows live
    /// in the Arrow IPC payload and [`write_row_count`] does not count them.
    AttributionRowCountMismatch { expected: usize, actual: usize },
}

/// A record cannot transfer its request allocation to a retained-request
/// handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) enum RetainRequestError {
    /// [`Record::retain_request`] already moved this record's request
    /// allocation, together with its shared guards, to another handle. A
    /// record transfers its request at most once.
    RequestAlreadyRetained,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
impl Record {
    /// Creates a record before it is admitted. The retry window written here
    /// is provisional until admission restarts it.
    ///
    /// The record is built only from a request that targets its own region: the
    /// request must be a single-region insert, delete or bulk insert, and the
    /// region it carries must equal [`RecordInit::region_id`]. A batch that
    /// still contains several regions must be split before it can become a
    /// record.
    ///
    /// Returns [`RecordInitError::InconsistentRetryEvidence`] when the
    /// first-round outcome requires a retryable hint but `retry_hint` is
    /// [`RetryHint::NonRetryable`], one of
    /// [`RecordInitError::UnsupportedRequest`],
    /// [`RecordInitError::NotSingleRegionRequest`] or
    /// [`RecordInitError::RegionMismatch`] when the request does not belong to
    /// the record, [`RecordInitError::AttributionRowCountOverflow`] when a
    /// tracked attribution's row counts do not fit in `usize`,
    /// [`RecordInitError::AttributionRowCountMismatch`] when a tracked insert
    /// or delete attribution does not cover the request's rows, and
    /// [`RecordInitError::DeadlineOverflow`] when `now + retry_budget` is
    /// not representable. No path creates a record; a rejection drops the
    /// unused inputs, releasing the request payload before the shared guards
    /// covering it. Every fallible check runs before the initializer is
    /// destructured so that this drop order holds on every failure path.
    ///
    /// A tracked bulk insert is not row-count checked here: its rows live in
    /// the Arrow IPC payload, which this constructor does not decode. The
    /// caller must pass an attribution that covers the payload's `num_rows`;
    /// the capture layer builds both from the same row mask, and a mismatch
    /// is rejected when the acknowledgement cannot match the payload rows.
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
        let target = write_request_target(&init.request).map_err(|error| match error {
            WriteRequestTargetError::UnsupportedBody => RecordInitError::UnsupportedRequest,
            WriteRequestTargetError::NotSingleRegion => RecordInitError::NotSingleRegionRequest,
        })?;
        if target.region_id != init.region_id {
            return Err(RecordInitError::RegionMismatch);
        }
        // Every tracked row of an insert or delete belongs to the acknowledged
        // row count, so the attribution must cover exactly the request's rows.
        // Bulk inserts count rows in their Arrow payload, which
        // `write_row_count` does not read, and untracked requests have no
        // owner to acknowledge. A tracked attribution whose own spans overflow
        // is rejected first: it could not acknowledge any request.
        if init.attribution.is_tracked() {
            let actual = init
                .attribution
                .try_row_count()
                .map_err(|_| RecordInitError::AttributionRowCountOverflow)?;
            if matches!(
                &init.request.body,
                Some(Body::Inserts(_) | Body::Deletes(_))
            ) {
                let expected = write_row_count(&init.request);
                if actual != expected {
                    return Err(RecordInitError::AttributionRowCountMismatch { expected, actual });
                }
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

    /// Starts the retry window at admission acceptance, the admission
    /// linearization point. It does not make the record part of a queue store
    /// or replay-eligible.
    ///
    /// This cannot fail: [`Record::new`] already rejected a `retry_budget` that
    /// overflowed at construction, so only the later `now` can make the sum
    /// unrepresentable, and that requires a budget within nanoseconds of the
    /// `Instant` maximum. Such a deadline is not reachable in practice; if it
    /// were, writing the admission instant keeps the window closed
    /// (`is_before_deadline_at` is strictly less-than), so the record fails
    /// closed instead of becoming replay-eligible for an unbounded time.
    pub(crate) fn start_admission_window(&mut self, now: Instant) {
        self.deadline = now.checked_add(self.retry_budget).unwrap_or(now);
    }

    /// Returns the absolute retry deadline, derived from the admission instant
    /// and the retry budget.
    pub(crate) fn retry_deadline(&self) -> Instant {
        self.deadline
    }

    /// Sets a deadline for deterministic boundary checks.
    #[cfg(test)]
    pub(crate) fn set_deadline(&mut self, deadline: Instant) {
        self.deadline = deadline;
    }

    /// Returns the queue entry id assigned at admission.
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

    /// Returns the planning-time identity used to validate same-region replay.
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

    /// Returns the planning decisions replay must not recompute.
    pub(crate) fn replay_policy(&self) -> &ReplayPolicy {
        &self.replay_policy
    }

    /// Transfers the record's request allocation, its shared guards and the
    /// supplied charge into a retained-request handle.
    ///
    /// The supplied guard is admission's billing of the record's whole
    /// exclusive estimate plus the flat request-handle allowance; the handle
    /// keeps it until the last handle drops. The record keeps its copy of the
    /// estimate for [`Self::take_exclusive_estimate`]; that copy is not a
    /// guard and releases nothing.
    ///
    /// After a successful transfer the record holds no part of the request.
    /// A record transfers its request at most once. A second call returns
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

    /// Assigns the queue entry id during admission. The admission layer is its
    /// only intended caller.
    pub(crate) fn assign_entry_id(&mut self, entry_id: EntryId) {
        self.entry_id = Some(entry_id);
    }

    /// Removes the record's exclusive-charge estimate from the record.
    ///
    /// The estimate is a valuation, not a guard: the guard that bills the
    /// exclusive bytes is the one admission supplies to
    /// [`Self::retain_request`], and it follows the request ownership.
    /// Removing the estimate therefore releases no memory and does not change
    /// that billing. The call may happen at any point; calling it is not what
    /// settles the record. The returned estimate never carries shared guards:
    /// [`Record::new`] moved those to the request ownership, and they move
    /// only with [`Self::retain_request`].
    pub(crate) fn take_exclusive_estimate(&mut self) -> Option<RecordCharge> {
        self.charge.take()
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

    use super::*;
    use crate::write_queue::ledger::MemoryBudget;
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
        budget: MemoryBudget,
        dropped: Arc<AtomicBool>,
        expected_retained_bytes: u64,
    }

    impl AsRef<[u8]> for BudgetProbePayload {
        fn as_ref(&self) -> &[u8] {
            &[]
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
    fn test_record_new_rejects_multi_region_request() {
        let regions = [
            RegionId::new(TEST_TABLE_ID, 1),
            RegionId::new(TEST_TABLE_ID, 2),
        ];
        let init = record_init_for(
            insert_request(&regions),
            RecordCharge::Unmeasurable,
            Duration::from_secs(60),
        );

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::NotSingleRegionRequest
        );
    }

    #[test]
    fn test_record_new_rejects_unsupported_request() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let request = RegionRequest {
            header: None,
            body: Some(Body::Flush(FlushRequest {
                region_id: region_id.as_u64(),
            })),
        };
        let init = record_init_for(request, RecordCharge::Unmeasurable, Duration::from_secs(60));

        assert_eq!(
            Record::new(init).unwrap_err(),
            RecordInitError::UnsupportedRequest
        );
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
    fn test_record_new_accepts_overflowing_untracked_attribution() {
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = insert_request_with_rows(&[region_id], &[3]);
        // Untracked row totals are never aggregated for progress, so an
        // overflow cannot reject the record; record() accepts it as well.
        let mut attribution = WriteAttribution::new(usize::MAX, None);
        attribution.extend(WriteAttribution::new(1, None));
        init.attribution = attribution;

        let record = Record::new(init).unwrap();

        assert!(!record.attribution().is_tracked());
        assert!(record.attribution().try_row_count().is_err());
    }

    #[test]
    fn test_record_new_accepts_tracked_bulk_insert() {
        // Bulk insert rows live in the Arrow IPC payload, so a tracked bulk
        // attribution counts payload rows while `write_row_count` returns zero.
        // Applying the insert row-count rule would mis-reject it.
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let payload = Bytes::from_static(b"payload");
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = bulk_insert_request(region_id, &payload);
        init.attribution = tracked_attribution(5);

        let record = Record::new(init).unwrap();

        assert!(record.attribution().is_tracked());
        assert_eq!(record.attribution().row_count(), 5);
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
        // Bulk inserts skip the row-count comparison, but their attribution is
        // acknowledged the same way, so an overflowing span vector is still
        // unusable.
        let region_id = RegionId::new(TEST_TABLE_ID, 1);
        let payload = Bytes::from_static(b"payload");
        let mut init = record_init(RecordCharge::Unmeasurable, Duration::from_secs(60));
        init.request = bulk_insert_request(region_id, &payload);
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

        drop(record);
        assert_eq!(ledger.retained_bytes(), 50 + 10 + TEST_REQUEST_ALLOWANCE);
        drop(retained);
        assert_eq!(ledger.retained_bytes(), 50);
        drop(shared);
        assert_eq!(ledger.retained_bytes(), 0);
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
