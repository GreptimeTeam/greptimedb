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
/// routing and is not a replay-stage settlement: no state here maps to or is
/// promoted into a [`FinalSettlement`](crate::write_queue::FinalSettlement).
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
///
/// The reservation should cover every relevant heap allocation reachable
/// through the shared owner, not only an obvious payload buffer. For example,
/// a `bytes::Bytes::from_owner` payload keeps the owner value (and any `Vec`
/// header it contains) in a separate `Box` next to the bytes buffer; both
/// allocations are shared with every clone of the owner and both belong in the
/// reservation.
///
/// Every owner that can reach the shared allocation must keep a clone for the
/// whole time it can reach it, including owners outside the queue: admission
/// only moves the guards attached to a record into that record's
/// retained-request handle, so it cannot account for unrelated external
/// owners.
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
        /// backing buffer of the `shared` guard vector (which moves with the
        /// guards to the retained-request handle at admission). It excludes
        /// every allocation represented by a [`SharedCharge`], which is
        /// charged once through that shared guard instead.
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
        /// record is settled. Record-only portions therefore stay charged
        /// until the last request handle drops even though that memory is
        /// already freed, so the ledger may reject with
        /// [`RejectReason::FullBytes`](crate::write_queue::RejectReason::FullBytes)
        /// earlier than the actual retained bytes require. Releasing part of
        /// the aggregate early could release a request-owned charge while the
        /// request is still reachable.
        ///
        /// The estimate is caller-provided and unverified: under-reporting can
        /// let retained memory exceed the byte budget, and the ledger cannot
        /// prove completeness. Supplying a complete estimate is the caller's
        /// responsibility.
        exclusive_bytes: u64,
        /// Guards for allocations shared with other queue records. Each guard
        /// must belong to the admitting ledger. The reservation that created
        /// the guard covers the shared backing allocation and its
        /// `Arc<ChargeGuard>` wrapper; the shared charge is counted once for
        /// all holders, not in `exclusive_bytes`, and is released by the last
        /// reference. Cloning a guard does not allocate. The reservation
        /// should cover every relevant allocation reachable through the shared
        /// owner, not only the payload buffer: a `Bytes::from_owner` payload,
        /// for example, also owns a separate `Box` holding the owner value.
        ///
        /// Admission moves every shared guard into the retained-request handle
        /// conservatively: it cannot tell which guards cover memory reachable
        /// from the request, so a guard covering a record-only allocation also
        /// stays charged until the last request handle drops, even though that
        /// memory is freed with the record. This can make the ledger reject
        /// with
        /// [`RejectReason::FullBytes`](crate::write_queue::RejectReason::FullBytes)
        /// earlier than the actual retained bytes require. Transferring a guard
        /// into the handle protects the request path only: an owner outside the
        /// queue that can still reach the shared allocation must hold its own
        /// clone of the same `SharedCharge` for as long as it can reach it. The
        /// API cannot enforce that, so it is the caller's responsibility.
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
/// request reference, then the shared guards recorded with the record charge,
/// and finally the charge, so the ledger cannot release a request-owned charge
/// while the request allocation or an allocation its guards cover is still
/// retained.
///
/// Holding this handle does not confer settlement ownership, and it cannot
/// keep a settlement owner alive by itself.
/// [`AdmittedRecord`](crate::write_queue::AdmittedRecord) is the settlement
/// owner: it must remain alive and owned across the entire replay lifecycle,
/// and its `settle` publishes the terminal result and consumes the owner
/// instead of acquiring ownership. This core starts no replay from a retained
/// request, and callers must not start one either; a future replay runtime
/// must keep the owner through the invocation and settle an unresolved
/// submission as
/// [`FinalSettlement::IssueUnknown`](crate::write_queue::FinalSettlement::IssueUnknown).
/// It must also design its own invocation/evidence guard so a worker panic,
/// cancellation or exit cannot fall back to `ReplayNotSent`.
///
/// The charge here protects the retained request and the guards this handle
/// holds. It does not cover independently allocated copies of the request.
///
/// Ref-counted handles that share an allocation with the retained request,
/// such as `bytes::Bytes` clones, must not outlive this handle unless the
/// caller also retains the corresponding
/// [`SharedCharge`](crate::write_queue::SharedCharge). Such a handle does not
/// allocate new backing storage; it keeps the shared allocation reachable, so
/// that charge must stay alive until the last reachable handle is released.
/// The `SharedCharge` must cover the shared allocation and any wrapper
/// allocation the charge model includes.
///
/// Cloning the entire [`RegionRequest`] creates an independently owned
/// request object and may allocate additional protobuf and nested buffers.
/// Those allocations are outside this handle's charge and must be separately
/// estimated and accounted for by the component creating the clone. Holding
/// the original request's `SharedCharge` does not account for them. Any shared
/// backing allocation the clone still references still requires its
/// `SharedCharge` to remain alive.
///
/// The charge covers the caller's exclusive estimate and the per-request
/// overhead. The estimate includes the complete `Arc<RegionRequest>`
/// allocation this handle references: its control block, the inline
/// `RegionRequest`, and all nested heap data. The per-request overhead covers
/// only the `Arc<RetainedRequest>` allocation itself, not that referenced
/// request allocation. Record-owned overhead is released separately when the
/// record is settled.
///
/// # Transport contract
///
/// The replay transport must hold a clone of the `Arc<RetainedRequest>` for
/// the whole asynchronous operation. That clone keeps the request allocation,
/// the shared guards and the request-owned charge alive while the RPC is in
/// flight. [`Self::request`] borrows the retained allocation, so encoding a
/// borrowed request never copies the payload.
///
/// The downstream entry point is the `Datanode` trait object:
/// `handle_request(&self, request: Arc<RegionRequest>)`. The generic
/// `RegionRequester::handle<R: Borrow<RegionRequest>>` method that accepts a
/// borrowed request is an inherent method of that concrete client; it is not
/// reachable through a `DatanodeRef` trait object, so the trait-object path
/// always takes an owned `Arc<RegionRequest>`.
///
/// Future replay integration must therefore bridge the two with an
/// ownership-preserving adapter that:
///
/// - holds the `Arc<RetainedRequest>` across the whole RPC, so the charge
///   cannot be released while the request is in flight;
/// - obtains an `Arc<RegionRequest>` clone of the same allocation as the
///   retained request (through queue-crate code, not by exposing the raw
///   pointer) and passes that clone to `handle_request`;
/// - keeps the clone confined to the adapter until the RPC completes. It must
///   not escape to code that may outlive the handle, because the charge
///   protects only allocations reachable through `Arc<RetainedRequest>`
///   clones;
/// - never deep-copies the `RegionRequest` to give the transport its own
///   buffer. A deep copy allocates memory outside this charge, owned by
///   whoever copied it; any such buffer, and any other allocation the
///   transport adds, is the allocating component's responsibility to bound.
///
/// This adapter is not implemented in this queue core; it is part of future
/// replay integration.
pub struct RetainedRequest {
    /// Declared before the charge and the shared guards so the last clone
    /// drops the request reference before releasing them.
    request: Arc<RegionRequest>,
    /// Every shared guard the record charge carried, moved here at admission.
    /// Admission cannot distinguish request-reachable allocations from
    /// record-only ones, so all guards stay charged while this handle exists,
    /// even after the record is settled.
    _shared: Vec<SharedCharge>,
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
    /// when the last handle is dropped. It grants no ownership, so it cannot
    /// bypass the charge contract.
    #[cfg(test)]
    pub(crate) fn request_weak(&self) -> std::sync::Weak<RegionRequest> {
        Arc::downgrade(&self.request)
    }

    /// Returns the retained region request payload.
    ///
    /// The borrow does not take settlement ownership, and this handle does not
    /// tell the queue whether an external caller used the request. This core
    /// starts no replay from a retained request, and callers must not start
    /// one; a future caller that sends it must keep the
    /// [`AdmittedRecord`](crate::write_queue::AdmittedRecord) settlement owner
    /// alive through the whole RPC and settle an unresolved submission as
    /// [`FinalSettlement::IssueUnknown`](crate::write_queue::FinalSettlement::IssueUnknown);
    /// `settle` publishes the result and consumes the owner, it does not
    /// acquire ownership.
    ///
    /// Ref-counted handles derived from this borrow that share an allocation
    /// with the retained request, such as `bytes::Bytes` clones, must not
    /// outlive this `RetainedRequest` unless the caller also retains the
    /// matching [`SharedCharge`](crate::write_queue::SharedCharge). The borrow
    /// transfers no charge and grants no ownership, so an uncharged shared
    /// handle that escapes can keep the shared allocation alive after its
    /// charge is released.
    ///
    /// Cloning the entire [`RegionRequest`] creates independently owned
    /// request state and may allocate new protobuf and nested buffers. Those
    /// allocations are not covered by this handle or by the original
    /// `SharedCharge`; the component that creates the clone must estimate and
    /// account for them separately. Any shared backing allocation the clone
    /// still references still requires its `SharedCharge` to remain alive.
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
    ///
    /// A caller that holds an `Arc<RegionRequest>` must move the same
    /// allocation in with `Arc::try_unwrap`. When unwrapping fails because
    /// another owner still holds the request, the candidate must fail closed
    /// or be marked non-admissible; it must not fall back to
    /// `RegionRequest::clone()`, which would create a second, uncharged
    /// request allocation. The dispatcher's `RoutedWrite` retains its own
    /// `Arc` after the first-round RPC and already uses `Arc::try_unwrap` on
    /// several paths, so the first-failure hand-off should use the same
    /// pattern.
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

    /// Returns the absolute retry deadline, derived from the admission instant
    /// and the retry budget.
    // Exercised by tests in this PR; the future replay adapter reads it in
    // production. The lib-only build does not call it yet.
    #[allow(dead_code)]
    pub(crate) fn retry_deadline(&self) -> Instant {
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

    // Read-only metadata accessors exercised by tests in this PR and used by
    // the future replay adapter. The lib-only build does not call them yet.
    // Copy-typed fields are returned by value; owned aggregates by reference,
    // so no accessor clones or exposes internal state.

    /// Returns the peer that received the original attempt.
    #[allow(dead_code)]
    pub(crate) fn first_peer(&self) -> &Peer {
        &self.first_peer
    }

    /// Returns the ordinal of the original region attempt within the call.
    #[allow(dead_code)]
    pub(crate) fn first_round_ordinal(&self) -> u32 {
        self.first_round_ordinal
    }

    /// Returns the slot of the original attempt within its peer batch.
    #[allow(dead_code)]
    pub(crate) fn peer_batch_slot(&self) -> u32 {
        self.peer_batch_slot
    }

    /// Returns the immutable first-round outcome.
    #[allow(dead_code)]
    pub(crate) fn disposition(&self) -> FirstRoundDisposition {
        self.disposition
    }

    /// Returns the retry hint observed during the first round.
    #[allow(dead_code)]
    pub(crate) fn retry_hint(&self) -> RetryHint {
        self.retry_hint
    }

    /// Returns the row ownership retained for replay acknowledgement.
    #[allow(dead_code)]
    pub(crate) fn attribution(&self) -> &WriteAttribution {
        &self.attribution
    }

    /// Returns the planning decisions replay must not recompute.
    #[allow(dead_code)]
    pub(crate) fn planned_policy(&self) -> &ReplayPolicy {
        &self.planned_policy
    }

    /// Returns the region targeted by the retained request.
    ///
    /// The request must be a single-entry insert or delete, or a bulk insert.
    /// An absent body, an empty entry list, or a multi-entry request has no
    /// unambiguous target and returns `None`.
    pub(crate) fn request_region_id(&self) -> Option<RegionId> {
        write_region_id(&self.request).ok()
    }

    /// Returns a retained-request handle that carries `request_charge` and the
    /// record's shared charges.
    ///
    /// This is the only way to obtain the request shared with replay. The raw
    /// `Arc<RegionRequest>` is never exposed, so no caller can retain the
    /// request allocation while the ledger releases its request-owned charge:
    /// cloning the returned handle keeps the request and the charge alive
    /// together. Every shared charge attached to the record moves to the
    /// handle, including guards that cover only record-owned memory, because
    /// admission cannot tell which allocations the request can still reach
    /// after the record is settled.
    pub(crate) fn retain_request(&mut self, request_charge: ChargeGuard) -> RetainedRequest {
        RetainedRequest::new(
            Arc::clone(&self.request),
            self.take_shared_charges(),
            request_charge,
        )
    }

    /// Moves the shared charges out of the record charge for
    /// [`Self::retain_request`].
    ///
    /// Moving rather than cloning keeps the record from releasing a shared
    /// charge while the request handle can still reach the allocation it
    /// covers.
    fn take_shared_charges(&mut self) -> Vec<SharedCharge> {
        match self.charge.as_mut() {
            Some(RecordCharge::Estimated { shared, .. }) => std::mem::take(shared),
            Some(RecordCharge::Unmeasurable) | None => Vec::new(),
        }
    }

    /// Returns the drop-fallback settlement.
    ///
    /// Always [`FinalSettlement::ReplayNotSent`], without consulting replay
    /// authorization, invocation state or submission. The queue core starts no
    /// replay and tracks none of those facts, so it observed no submission.
    ///
    /// This is a caller contract, not a type-system guarantee: the retained
    /// request is reachable through [`RetainedRequest`], so an external caller
    /// could start a transport before the record is dropped. The core does not
    /// replay from a retained request. A future replay path must keep the
    /// settlement owner
    /// ([`AdmittedRecord`](crate::write_queue::AdmittedRecord)) alive across
    /// the whole lifecycle and settle from preserved invocation evidence:
    /// once an invocation may have entered the may-submit phase, or an
    /// abnormal exit leaves it unprovable whether it started, an unresolved
    /// submission must settle as [`FinalSettlement::IssueUnknown`], never as
    /// this variant. `settle` publishes the result and consumes the owner; it
    /// does not acquire ownership. Authorization alone would not invalidate
    /// the variant — an attempt reliably cancelled before its transport
    /// invocation is still not sent — but this core cannot prove that for an
    /// untracked attempt. The value takes no record on purpose: it stays valid
    /// when settlement is interrupted after the record has been released.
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

    /// Removes the retained-charge estimate from the record.
    ///
    /// Admission moves the shared charges to the retained-request handle, so a
    /// settled record no longer holds them and dropping this value releases no
    /// shared charge. A record that never reached admission still holds its
    /// shared charges, which dropping the returned value releases.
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
    fn test_metadata_accessors_match_init() {
        let first_peer = Peer {
            id: 42,
            addr: "10.0.0.7:4001".to_string(),
        };
        let sidecar = CompatibilitySidecar {
            table: TableIdent {
                table_id: 1024,
                version: 5,
            },
            route_version: 11,
            partition_expr_version: 13,
            columns: Vec::new(),
        };
        let planned_policy = ReplayPolicy {
            engine: "test-engine".to_string(),
            append_mode: true,
            instant_ttl: true,
            primary_key_encoding: PrimaryKeyEncoding::Sparse,
            flow_decision: FlowDecision::FlowSource,
        };
        let attribution = WriteAttribution::new(3, None);
        let record = Record::new(RecordInit {
            region_id: RegionId::new(1024, 7),
            first_peer: first_peer.clone(),
            first_round_ordinal: 7,
            peer_batch_slot: 3,
            disposition: FirstRoundDisposition::FirstRoundUnknown,
            retry_hint: RetryHint::RetryAfterRouteRefresh,
            attribution: attribution.clone(),
            request: RegionRequest::default(),
            sidecar: sidecar.clone(),
            planned_policy: planned_policy.clone(),
            retry_budget: Duration::from_secs(30),
            charge: RecordCharge::Unmeasurable,
        })
        .unwrap();

        assert_eq!(record.first_peer(), &first_peer);
        assert_eq!(record.first_round_ordinal(), 7);
        assert_eq!(record.peer_batch_slot(), 3);
        assert_eq!(
            record.disposition(),
            FirstRoundDisposition::FirstRoundUnknown
        );
        assert_eq!(record.retry_hint(), RetryHint::RetryAfterRouteRefresh);
        // `WriteAttribution` is not `PartialEq`; compare its observable shape.
        assert_eq!(record.attribution().row_count(), 3);
        assert!(!record.attribution().is_tracked());
        assert_eq!(record.sidecar(), &sidecar);
        assert_eq!(record.planned_policy(), &planned_policy);
        let now = Instant::now();
        assert!(record.retry_deadline() > now);
        assert!(record.retry_deadline() <= now + Duration::from_secs(30));
    }

    #[test]
    fn test_start_admission_window_overflow_leaves_window_unchanged() {
        let mut record = record();
        record.retry_budget = Duration::MAX;
        let before = record.retry_deadline();

        assert_eq!(
            record.start_admission_window(Instant::now()),
            Err(RecordInitError::DeadlineOverflow)
        );
        assert_eq!(record.retry_deadline(), before);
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
