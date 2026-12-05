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
use crate::write_queue::state::{RecordState, RecordStateError};

/// Identifies one queued record for the lifetime of the admission that
/// assigned it and that admission's clones.
///
/// Ids are unique within that admission and are never reused there; once its
/// counter is exhausted, publication is rejected instead of wrapping. Ids are
/// not global or process-wide identifiers: independently constructed
/// admissions allocate from separate counters, so ids assigned by different
/// admissions may collide, even when those admissions share one ledger.
pub type EntryId = u64;

/// The first-round outcome retained for a queue candidate.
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
        /// this record: the retained request, sidecar and other nested
        /// allocations, their retained capacities, and the backing buffer of
        /// the `shared` guard vector. It excludes every allocation represented
        /// by a [`SharedCharge`], which is charged once through that shared
        /// guard instead. The inline `Record` fields and `Vec` headers are
        /// covered by fixed overhead.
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

/// One original region request and the state needed to replay it.
pub struct Record {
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
    /// The original materialized region request.
    pub request: Arc<RegionRequest>,
    /// Planning-time identity used to validate same-region replay.
    pub sidecar: CompatibilitySidecar,
    /// Planning decisions that replay must not recompute.
    pub planned_policy: ReplayPolicy,
    /// The monotonic time at which the retry window starts. `Record::new` writes
    /// a provisional value; `Admission::publish` resets it at admission.
    admitted_at: Instant,
    /// The absolute deadline after which no replay may be authorized. Derived
    /// from [`Record::admitted_at`] and the retry budget, so publication
    /// restarts it together with the window.
    deadline: Instant,
    /// The retained-charge estimate; taken by [`Record::take_charge`] at
    /// settlement.
    charge: Option<RecordCharge>,
    /// Assigned at publication; `None` before.
    entry_id: Option<EntryId>,
    /// The retry lifetime used to derive the deadline.
    retry_budget: Duration,
    state: RecordState,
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
            .field("admitted_at", &self.admitted_at)
            .field("deadline", &self.deadline)
            .field("charge", &self.charge)
            .field("entry_id", &self.entry_id)
            .field("state", &self.state)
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
    /// The original materialized region request.
    pub request: Arc<RegionRequest>,
    /// Planning-time identity used to validate same-region replay.
    pub sidecar: CompatibilitySidecar,
    /// Planning decisions that replay must not recompute.
    pub planned_policy: ReplayPolicy,
    /// The retry lifetime measured from publication, not record construction.
    /// A zero budget closes the window at publication: the record is admitted
    /// but can never authorize a replay, so the queue owner settles it from the
    /// first-round history without sending an RPC.
    pub retry_budget: Duration,
    /// The retained-charge estimate for this record.
    pub charge: RecordCharge,
}

/// A record cannot be created from its initial inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordInitError {
    /// `admitted_at + retry_budget` is not representable as an [`Instant`].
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
    /// Creates a record in the admitted, not-yet-published state. The retry
    /// window written here is provisional until publication restarts it.
    ///
    /// Returns [`RecordInitError::DeadlineOverflow`] without creating a record
    /// when `admitted_at + retry_budget` is not representable.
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
        let admitted_at = Instant::now();
        let deadline = try_deadline_after(admitted_at, retry_budget)?;

        Ok(Self {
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
            admitted_at,
            deadline,
            charge: Some(charge),
            entry_id: None,
            retry_budget,
            state: RecordState::Admitted,
        })
    }

    /// Starts the retry window at publication, the queue's admission point.
    ///
    /// Returns [`RecordInitError::DeadlineOverflow`] without changing either
    /// window field when `now + retry_budget` is not representable.
    pub(crate) fn start_admission_window(&mut self, now: Instant) -> Result<(), RecordInitError> {
        let deadline = try_deadline_after(now, self.retry_budget)?;
        self.admitted_at = now;
        self.deadline = deadline;
        Ok(())
    }

    /// Returns the retry window as `(admitted_at, deadline)`.
    #[cfg(test)]
    pub(crate) fn retry_window(&self) -> (Instant, Instant) {
        (self.admitted_at, self.deadline)
    }

    /// Overwrites the retry window, modelling a record whose planning-time
    /// window has already expired.
    #[cfg(test)]
    pub(crate) fn set_retry_window(&mut self, admitted_at: Instant, deadline: Instant) {
        self.admitted_at = admitted_at;
        self.deadline = deadline;
    }

    /// Returns the current record lifecycle state.
    pub(crate) fn state(&self) -> RecordState {
        self.state
    }

    /// Returns the queue entry id assigned at publication.
    pub fn entry_id(&self) -> Option<EntryId> {
        self.entry_id
    }

    /// Returns whether `now` is strictly before the record's absolute deadline.
    ///
    /// This is a read-only deadline check: it does not inspect the record
    /// state, and `true` does not mean the record is eligible to execute a
    /// replay.
    pub fn is_before_deadline_at(&self, now: Instant) -> bool {
        now < self.deadline
    }

    /// Returns the region targeted by the retained request.
    ///
    /// The request must be a single-entry insert or delete, or a bulk insert.
    /// An absent body, an empty entry list, or a multi-entry request has no
    /// unambiguous target and returns `None`.
    pub(crate) fn request_region_id(&self) -> Option<RegionId> {
        write_region_id(&self.request).ok()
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

    /// Assigns the queue entry id before the record becomes runnable. Admission
    /// publication is its only intended caller.
    pub(crate) fn assign_entry_id(&mut self, entry_id: EntryId) {
        self.entry_id = Some(entry_id);
    }

    /// Removes the retained-charge estimate from the record. Dropping the
    /// returned value releases the shared charges this record held.
    pub(crate) fn take_charge(&mut self) -> Option<RecordCharge> {
        self.charge.take()
    }

    /// Applies one lifecycle transition.
    pub(crate) fn transition(&mut self, next: RecordState) -> Result<(), RecordStateError> {
        self.state = self.state.transition(next)?;
        Ok(())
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
            request: Arc::new(RegionRequest::default()),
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

    fn publishable_record() -> Record {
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
        let before = record.retry_window();

        assert_eq!(
            record.start_admission_window(Instant::now()),
            Err(RecordInitError::DeadlineOverflow)
        );
        assert_eq!(record.retry_window(), before);
    }

    #[test]
    fn test_publish_deadline_overflow_restores_reservation_and_entry_id() {
        let ledger = MemoryLedger::new(u64::MAX, 1);
        let admission = Admission::new(ledger.clone());
        let mut record = publishable_record();
        record.retry_budget = Duration::MAX;

        assert!(matches!(
            admission.publish(record),
            Err(RejectReason::DeadlineOverflow)
        ));
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);

        let admitted = admission.publish(publishable_record()).unwrap();
        assert_eq!(admitted.record().entry_id(), Some(0));
        assert_eq!(ledger.retained_records(), 1);
        drop(admitted);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }
}
