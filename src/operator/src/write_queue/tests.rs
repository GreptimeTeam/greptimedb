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

//! Cross-layer lifecycle tests for the write queue.
//!
//! These tests span admission, the budget, the record and completion layers.
//! Behavior owned by one module is tested there instead.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use api::v1::SemanticType;
use api::v1::region::region_request::Body;
use api::v1::region::{InsertRequest, InsertRequests, RegionRequest};
use bytes::Bytes;
use common_error::ext::RetryHint;
use common_meta::peer::Peer;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnDefaultConstraint, ColumnSchema};
use datatypes::value::Value;
use store_api::codec::PrimaryKeyEncoding;
use store_api::storage::RegionId;
use table::metadata::TableIdent;

use super::admission::{
    Admission, AdmissionError, COMPLETION_STATE_ALLOWANCE, RECORD_STATE_ALLOWANCE,
    REQUEST_HANDLE_ALLOWANCE,
};
use super::completion::CompletionWait;
use super::ledger::{MemoryBudget, RejectReason};
use super::record::{
    ColumnCompatibility, FirstRoundOutcome, FlowDecision, PlanMeta, Record, RecordCharge,
    RecordInit, ReplayPolicy, SharedCharge,
};
use super::settlement::FinalSettlement;

const TEST_TABLE_ID: u32 = 1024;

pub(crate) fn record_init(charge: RecordCharge, retry_budget: Duration) -> RecordInit {
    let region_id = RegionId::new(TEST_TABLE_ID, 1);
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
        request: insert_request(&[region_id]),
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

pub(crate) fn record(exclusive_bytes: u64) -> Record {
    record_with(
        RecordCharge::Estimated {
            exclusive_bytes,
            record_bytes: 0,
            shared: Vec::new(),
        },
        |_| {},
    )
}

pub(crate) fn record_with(charge: RecordCharge, customize: impl FnOnce(&mut RecordInit)) -> Record {
    let mut init = record_init(charge, Duration::from_secs(60));
    customize(&mut init);
    Record::new(init).unwrap()
}

fn insert_request(region_ids: &[RegionId]) -> RegionRequest {
    RegionRequest {
        header: None,
        body: Some(Body::Inserts(InsertRequests {
            requests: region_ids
                .iter()
                .map(|region_id| InsertRequest {
                    region_id: region_id.as_u64(),
                    rows: None,
                    partition_expr_version: None,
                    skip_wal: false,
                })
                .collect(),
        })),
    }
}

/// Retains a real shared payload in planning metadata.
///
/// The current record contract accepts single-region inserts, whose buffers
/// are owned directly by the request, so a ref-counted allocation shared by
/// several records lives in `PlanMeta` through a `Bytes` clone.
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

/// The real payload backing allocation with an observable destruction probe.
///
/// [`Bytes::from_owner`] drops the owner when the last clone of the resulting
/// `Bytes` is dropped, so the probe flips exactly when the shared payload
/// allocation is destroyed.
struct SharedPayloadOwner {
    data: Vec<u8>,
    dropped: Arc<AtomicBool>,
}

impl AsRef<[u8]> for SharedPayloadOwner {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for SharedPayloadOwner {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// Bytes one admission with the given record estimates reserves.
fn admitted_bytes_with_record(exclusive_bytes: u64, record_bytes: u64) -> u64 {
    exclusive_bytes
        + REQUEST_HANDLE_ALLOWANCE
        + record_bytes
        + RECORD_STATE_ALLOWANCE
        + COMPLETION_STATE_ALLOWANCE
}

/// Bytes one admission of a record with `exclusive_bytes` and zero metadata
/// estimate reserves.
fn admitted_bytes(exclusive_bytes: u64) -> u64 {
    admitted_bytes_with_record(exclusive_bytes, 0)
}

/// Completion observers use tokio's clock, distinct from the std clock used by
/// admission retry deadlines.
fn completion_deadline(after: Duration) -> tokio::time::Instant {
    tokio::time::Instant::now() + after
}

struct CountingWaker(AtomicBool);

impl Wake for CountingWaker {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Records the budget's retained state from inside a completion wake-up.
///
/// `Notify::notify_waiters` invokes registered wakers after publication has
/// written the terminal state and released its lock, so this observes
/// accounting at notification time. It proves the released charges are gone
/// before woken waiters are notified; it does not independently pin the exact
/// publication linearization point.
struct BudgetObservingWaker {
    budget: MemoryBudget,
    observed: Mutex<Option<(u64, u64)>>,
}

impl BudgetObservingWaker {
    fn observation(&self) -> Option<(u64, u64)> {
        *self
            .observed
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }
}

impl Wake for BudgetObservingWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let observation = (self.budget.retained_bytes(), self.budget.retained_records());
        *self
            .observed
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(observation);
    }
}

#[test]
fn test_admission_charges_components_and_drop_releases_all() {
    let budget = MemoryBudget::new(u64::MAX, 4);
    let admission = Admission::new(budget.clone());

    let admitted = admission
        .admit(record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                record_bytes: 20,
                shared: Vec::new(),
            },
            |_| {},
        ))
        .unwrap();
    assert_eq!(budget.retained_bytes(), admitted_bytes_with_record(10, 20));
    assert_eq!(budget.retained_records(), 1);
    assert_eq!(admitted.record().exclusive_bytes(), Some(10));
    assert_eq!(admitted.record().record_bytes(), Some(20));

    drop(admitted);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}

#[test]
fn test_admission_rejects_already_retained_request_and_rolls_back_reservation() {
    let budget = MemoryBudget::new(u64::MAX, 4);
    let admission = Admission::new(budget.clone());

    // Transfer the request to a handle before admission, as a concurrent
    // owner would, and keep that owner alive across the rejected call.
    let mut record_to_admit = record(10);
    let retained = record_to_admit
        .retain_request(budget.reserve(10 + REQUEST_HANDLE_ALLOWANCE).unwrap())
        .unwrap();
    assert_eq!(budget.retained_bytes(), 10 + REQUEST_HANDLE_ALLOWANCE);

    // The record no longer owns a request to transfer, so admission rejects
    // it. The failed call rolls back every guard it reserved and does not
    // release the charge the existing handle owns.
    assert_eq!(
        admission.admit(record_to_admit).err().unwrap(),
        AdmissionError::InvalidRecord
    );
    assert_eq!(budget.retained_bytes(), 10 + REQUEST_HANDLE_ALLOWANCE);
    assert_eq!(budget.retained_records(), 0);

    // Dropping the original owner releases only its own charge.
    drop(retained);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);

    // The rejected call did not consume the entry id: the next accepted
    // record is still the first of this admission.
    let admitted = admission.admit(record(10)).unwrap();
    assert_eq!(admitted.entry_id(), 0);
    assert_eq!(budget.retained_bytes(), admitted_bytes(10));
    assert_eq!(budget.retained_records(), 1);

    drop(admitted);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}

#[test]
fn test_admission_rejection_releases_the_consumed_records_last_shared_charge() {
    const SHARED_BYTES: u64 = 50;
    const EXCLUSIVE_BYTES: u64 = 10;

    // The failed reservation fits an empty budget, so the rejection comes from
    // the shared charge still retained while the record is offered, not from
    // the reservation being too large.
    let budget = MemoryBudget::new(SHARED_BYTES + admitted_bytes(EXCLUSIVE_BYTES) - 1, 4);
    let admission = Admission::new(budget.clone());

    let shared = Arc::new(budget.reserve(SHARED_BYTES).unwrap());
    let shared_weak = Arc::downgrade(&shared);
    let offered = record_with(
        RecordCharge::Estimated {
            exclusive_bytes: EXCLUSIVE_BYTES,
            record_bytes: 0,
            shared: vec![Arc::clone(&shared)],
        },
        |_| {},
    );
    // The record's request ownership is now the only owner of the shared
    // charge.
    drop(shared);
    assert_eq!(budget.retained_bytes(), SHARED_BYTES);
    assert_eq!(budget.retained_records(), 0);

    assert_eq!(
        admission.admit(offered).err().unwrap(),
        AdmissionError::Budget(RejectReason::FullBytes)
    );

    // Rejection consumed and dropped the record, and its clone was the last
    // owner of the shared charge, so the earlier reservation is released along
    // with everything this call would have reserved. The contract is "no new
    // charge survives", not "the budget is unchanged".
    assert!(shared_weak.upgrade().is_none());
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);

    // The failed call did not consume an entry id: the next accepted record is
    // still the first of this admission.
    let admitted = admission.admit(record(EXCLUSIVE_BYTES)).unwrap();
    assert_eq!(admitted.entry_id(), 0);
    assert_eq!(budget.retained_bytes(), admitted_bytes(EXCLUSIVE_BYTES));
    assert_eq!(budget.retained_records(), 1);

    drop(admitted);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}

#[test]
fn test_zero_retry_budget_closes_window_at_admission() {
    let budget = MemoryBudget::new(u64::MAX, 4);
    let admission = Admission::new(budget.clone());
    let record = record_with(
        RecordCharge::Estimated {
            exclusive_bytes: 10,
            record_bytes: 0,
            shared: Vec::new(),
        },
        |init| init.retry_budget = Duration::ZERO,
    );

    let admitted = admission.admit(record).unwrap();

    // A zero budget closes the window at acceptance: the record is accepted
    // but can never authorize a replay. The closed interval is empty, so even
    // the stored deadline itself is not strictly before the deadline.
    let deadline = admitted.retry_deadline();
    assert!(!admitted.is_before_retry_deadline_at(deadline));
    assert!(!admitted.is_before_retry_deadline_at(Instant::now()));
}

#[test]
fn test_retry_deadline_is_absolute_and_boundary_is_exclusive() {
    let budget = MemoryBudget::new(u64::MAX, 4);
    let admission = Admission::new(budget.clone());
    let record = record_with(
        RecordCharge::Estimated {
            exclusive_bytes: 10,
            record_bytes: 0,
            shared: Vec::new(),
        },
        |init| init.retry_budget = Duration::from_secs(30),
    );

    let admitted = admission.admit(record).unwrap();
    let deadline = admitted.retry_deadline();
    let before = deadline.checked_sub(Duration::from_nanos(1)).unwrap();
    let at = deadline;
    let after = deadline.checked_add(Duration::from_nanos(1)).unwrap();

    // Retrying does not recompute a relative budget: every comparison is
    // against the stored absolute deadline, and only instants strictly before
    // it remain inside the retry window.
    assert!(admitted.is_before_retry_deadline_at(before));
    assert!(!admitted.is_before_retry_deadline_at(at));
    assert!(!admitted.is_before_retry_deadline_at(after));
    assert_eq!(admitted.retry_deadline(), deadline);
}

#[tokio::test]
async fn test_retry_deadline_and_completion_deadline_are_independent() {
    let budget = MemoryBudget::new(u64::MAX, 1);
    let admission = Admission::new(budget.clone());
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();
    let retry_deadline = admitted.retry_deadline();

    // The explicit boundary between the two clocks: admission stores std
    // instants, completion observation takes tokio instants. Convert only
    // here, where the completion handle is called.
    let converted = tokio::time::Instant::from_std(retry_deadline);
    assert_eq!(converted.into_std(), retry_deadline);

    // An already-expired completion deadline times out without settling or
    // cancelling the record and without touching its retry deadline.
    let expired = tokio::time::Instant::from_std(Instant::now());
    assert_eq!(completion.wait(expired).await, CompletionWait::Timeout);
    assert_eq!(admitted.retry_deadline(), retry_deadline);
    assert!(admitted.is_before_retry_deadline_at(Instant::now()));

    // Settling publishes completion independently of the retry deadline.
    admitted.settle(FinalSettlement::Applied);
    let later = tokio::time::Instant::from_std(
        retry_deadline.checked_add(Duration::from_secs(60)).unwrap(),
    );
    assert_eq!(
        completion.wait(later).await,
        CompletionWait::Settled(FinalSettlement::Applied)
    );
    drop(completion);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}

#[tokio::test]
async fn test_drop_publishes_replay_not_sent_and_keeps_completion_charges() {
    let budget = MemoryBudget::new(u64::MAX, 1);
    let admission = Admission::new(budget.clone());
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();

    let deadline = completion_deadline(Duration::from_secs(60));
    let observer = Arc::new(BudgetObservingWaker {
        budget: budget.clone(),
        observed: Mutex::new(None),
    });
    let waker = Waker::from(Arc::clone(&observer));
    let mut wait = Box::pin(completion.wait(deadline));
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert_eq!(observer.observation(), None);

    // Dropping without an explicit settlement publishes the replay-stage
    // default. With no retained-request clone, the record-owned and
    // request-owned charges must be released before publication.
    drop(admitted);

    assert_eq!(
        observer.observation(),
        Some((COMPLETION_STATE_ALLOWANCE, 1))
    );
    assert_eq!(
        wait.as_mut().poll(&mut Context::from_waker(&waker)),
        Poll::Ready(CompletionWait::Settled(FinalSettlement::ReplayNotSent))
    );
    drop(wait);

    // The completion entry and record slot outlive the settled record.
    assert_eq!(budget.retained_bytes(), COMPLETION_STATE_ALLOWANCE);
    assert_eq!(budget.retained_records(), 1);
    assert_eq!(
        admission.admit(record(10)).err().unwrap(),
        AdmissionError::Budget(RejectReason::FullRecords)
    );

    drop(completion);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}

#[tokio::test]
async fn test_settle_releases_record_charges_before_publishing() {
    let budget = MemoryBudget::new(u64::MAX, 1);
    let admission = Admission::new(budget.clone());
    let mut admitted = admission
        .admit(record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                record_bytes: 20,
                shared: Vec::new(),
            },
            |_| {},
        ))
        .unwrap();
    let completion = admitted.take_completion().unwrap();

    let deadline = completion_deadline(Duration::from_secs(60));
    let observer = Arc::new(BudgetObservingWaker {
        budget: budget.clone(),
        observed: Mutex::new(None),
    });
    let waker = Waker::from(Arc::clone(&observer));
    let mut wait = Box::pin(completion.wait(deadline));
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    // The owner knows the outcome, so the drop fallback must not replace it.
    admitted.settle(FinalSettlement::Applied);

    // The waker runs during notification, after publication wrote the state
    // and released its lock. At that point the request and record charges
    // (including the metadata estimate) are already released, while the
    // entry's charges remain.
    assert_eq!(
        observer.observation(),
        Some((COMPLETION_STATE_ALLOWANCE, 1))
    );
    assert_eq!(
        wait.as_mut().poll(&mut Context::from_waker(&waker)),
        Poll::Ready(CompletionWait::Settled(FinalSettlement::Applied))
    );
    drop(wait);

    drop(completion);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}

#[tokio::test]
async fn test_drop_fallback_settles_replay_not_sent_for_every_first_round_outcome() {
    for outcome in [
        FirstRoundOutcome::NotSubmitted,
        FirstRoundOutcome::RetryableFailure,
        FirstRoundOutcome::Unknown,
    ] {
        let budget = MemoryBudget::new(u64::MAX, 1);
        let admission = Admission::new(budget.clone());
        let mut admitted = admission
            .admit(record_with(
                RecordCharge::Estimated {
                    exclusive_bytes: 10,
                    record_bytes: 0,
                    shared: Vec::new(),
                },
                |init| init.first_round_outcome = outcome,
            ))
            .unwrap();
        let completion = admitted.take_completion().unwrap();

        // Register a waiter before the drop publishes, so this exercises the
        // notification path rather than only an observation afterwards.
        let deadline = completion_deadline(Duration::from_secs(60));
        let wake_flag = Arc::new(CountingWaker(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake_flag));
        let mut wait = Box::pin(completion.wait(deadline));
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(!wake_flag.0.load(Ordering::SeqCst));

        drop(admitted);

        // First-round evidence describes a different stage than the replay
        // settlement, so every outcome yields ReplayNotSent; IssueUnknown
        // is reserved for a replay attempt that may have been submitted.
        assert!(wake_flag.0.load(Ordering::SeqCst));
        assert_eq!(
            wait.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Ready(CompletionWait::Settled(FinalSettlement::ReplayNotSent)),
            "drop fallback for {outcome:?}"
        );
        drop(wait);

        assert_eq!(
            completion.wait(deadline).await,
            CompletionWait::Settled(FinalSettlement::ReplayNotSent)
        );
        drop(completion);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }
}

#[tokio::test]
async fn test_settle_with_retained_clone_publishes_with_request_charge_retained() {
    let budget = MemoryBudget::new(u64::MAX, 1);
    let admission = Admission::new(budget.clone());
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();
    let retained = admitted.retained_request_for_test();
    let request_weak = retained.request_weak();

    let deadline = completion_deadline(Duration::from_secs(60));
    let observer = Arc::new(BudgetObservingWaker {
        budget: budget.clone(),
        observed: Mutex::new(None),
    });
    let waker = Waker::from(Arc::clone(&observer));
    let mut wait = Box::pin(completion.wait(deadline));
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    admitted.settle(FinalSettlement::Applied);

    // Record-owned charges are gone, but the external clone still reaches the
    // request allocation, so its charge stays retained when the settlement is
    // published. Publication and the final request-charge release are
    // separate events.
    assert_eq!(request_weak.strong_count(), 1);
    assert_eq!(
        observer.observation(),
        Some((
            10 + REQUEST_HANDLE_ALLOWANCE + COMPLETION_STATE_ALLOWANCE,
            1
        ))
    );
    assert_eq!(
        wait.as_mut().poll(&mut Context::from_waker(&waker)),
        Poll::Ready(CompletionWait::Settled(FinalSettlement::Applied))
    );
    drop(wait);

    // The external handle keeps the request allocation and its charge alive.
    assert_eq!(request_weak.strong_count(), 1);
    drop(retained);
    assert_eq!(request_weak.strong_count(), 0);
    assert_eq!(budget.retained_bytes(), COMPLETION_STATE_ALLOWANCE);
    assert_eq!(budget.retained_records(), 1);

    drop(completion);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}

#[test]
fn test_retained_request_handle_keeps_request_charge_after_settlement() {
    let budget = MemoryBudget::new(u64::MAX, 1);
    let admission = Admission::new(budget.clone());
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();
    let request = admitted.retained_request_for_test();
    let request_weak = request.request_weak();

    admitted.settle(FinalSettlement::ReplayNotSent);

    // The record charge is gone; the request handle still holds the request
    // charge and the request allocation, and the completion entry still holds
    // its charge and the slot.
    assert_eq!(request_weak.strong_count(), 1);
    assert_eq!(
        budget.retained_bytes(),
        10 + REQUEST_HANDLE_ALLOWANCE + COMPLETION_STATE_ALLOWANCE
    );
    assert_eq!(budget.retained_records(), 1);

    drop(request);
    assert_eq!(request_weak.strong_count(), 0);
    assert_eq!(budget.retained_bytes(), COMPLETION_STATE_ALLOWANCE);

    drop(completion);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}

#[test]
fn test_shared_charge_stays_charged_while_any_retained_handle_exists() {
    let budget = MemoryBudget::new(u64::MAX, 4);
    let admission = Admission::new(budget.clone());

    // One payload allocation shared by both records, charged once.
    let shared_bytes = 200;
    let shared = Arc::new(budget.reserve(shared_bytes).unwrap());
    let shared_weak = Arc::downgrade(&shared);
    let shared_guard = |shared: &SharedCharge| vec![Arc::clone(shared)];

    let first = admission
        .admit(record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                record_bytes: 0,
                shared: shared_guard(&shared),
            },
            |_| {},
        ))
        .unwrap();
    let second = admission
        .admit(record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 20,
                record_bytes: 0,
                shared: shared_guard(&shared),
            },
            |_| {},
        ))
        .unwrap();
    assert_eq!(
        budget.retained_bytes(),
        shared_bytes + admitted_bytes(10) + admitted_bytes(20)
    );

    let first_request = first.retained_request_for_test();
    let second_request = second.retained_request_for_test();
    first.settle(FinalSettlement::ReplayNotSent);
    second.settle(FinalSettlement::ReplayNotSent);
    drop(shared);

    // The records are gone, but each handle still holds a clone of the shared
    // guard, so its charge stays accounted.
    assert!(shared_weak.upgrade().is_some());
    assert_eq!(
        budget.retained_bytes(),
        shared_bytes + (10 + REQUEST_HANDLE_ALLOWANCE) + (20 + REQUEST_HANDLE_ALLOWANCE)
    );
    assert_eq!(budget.retained_records(), 0);

    // Dropping one handle releases only its own request charge and shared
    // guard clone.
    drop(first_request);
    assert!(shared_weak.upgrade().is_some());
    assert_eq!(
        budget.retained_bytes(),
        shared_bytes + 20 + REQUEST_HANDLE_ALLOWANCE
    );

    // The last handle releases the shared guard and its charge exactly once.
    drop(second_request);
    assert!(shared_weak.upgrade().is_none());
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}

#[test]
fn test_real_shared_payload_and_charge_lifetimes() {
    let budget = MemoryBudget::new(u64::MAX, 4);
    let admission = Admission::new(budget.clone());

    // One real payload allocation referenced by both records' planning
    // metadata through `Bytes` clones of the same owner. The shared estimate
    // is a flat conservative number; the budget does not verify it.
    let data = vec![7u8; 128];
    let dropped = Arc::new(AtomicBool::new(false));
    let payload = Bytes::from_owner(SharedPayloadOwner {
        data,
        dropped: Arc::clone(&dropped),
    });
    let shared_bytes = 512;
    let shared = Arc::new(budget.reserve(shared_bytes).unwrap());
    let shared_weak = Arc::downgrade(&shared);
    let exclusive_bytes = 64;

    let mut first = admission
        .admit(record_with(
            RecordCharge::Estimated {
                exclusive_bytes,
                record_bytes: 0,
                shared: vec![Arc::clone(&shared)],
            },
            |init| init.plan_meta = plan_meta_with_binary_default(payload.clone()),
        ))
        .unwrap();
    let mut second = admission
        .admit(record_with(
            RecordCharge::Estimated {
                exclusive_bytes,
                record_bytes: 0,
                shared: vec![Arc::clone(&shared)],
            },
            |init| init.plan_meta = plan_meta_with_binary_default(payload),
        ))
        .unwrap();

    // The shared allocation is charged once, not once per record, and each
    // record's own estimates are charged in addition.
    assert_eq!(
        budget.retained_bytes(),
        shared_bytes + admitted_bytes(exclusive_bytes) + admitted_bytes(exclusive_bytes)
    );
    assert!(!dropped.load(Ordering::SeqCst));

    let first_completion = first.take_completion().unwrap();
    let second_completion = second.take_completion().unwrap();
    let first_handle = first.retained_request_for_test();
    let second_handle = second.retained_request_for_test();
    let first_request_weak = first_handle.request_weak();
    let second_request_weak = second_handle.request_weak();
    first.settle(FinalSettlement::ReplayNotSent);
    second.settle(FinalSettlement::ReplayNotSent);
    drop(shared);

    // Retained requests own the transferred request allocation and clones of
    // the shared guards, but not the record's planning metadata; completion
    // handles own neither the metadata nor the requests. Settling both records
    // therefore destroys the metadata payload allocation even though both
    // handles and both completion owners are still alive. The handles keep
    // both request allocations and the shared charge alive, and the completion
    // entries keep their own charges and the record slots.
    assert!(dropped.load(Ordering::SeqCst));
    assert!(shared_weak.upgrade().is_some());
    assert_eq!(first_request_weak.strong_count(), 1);
    assert_eq!(second_request_weak.strong_count(), 1);
    assert_eq!(
        budget.retained_bytes(),
        shared_bytes
            + 2 * (exclusive_bytes + REQUEST_HANDLE_ALLOWANCE)
            + 2 * COMPLETION_STATE_ALLOWANCE
    );
    assert_eq!(budget.retained_records(), 2);

    // Dropping one handle releases only its own request allocation, request
    // charge and shared guard clone.
    drop(first_handle);
    assert_eq!(first_request_weak.strong_count(), 0);
    assert_eq!(second_request_weak.strong_count(), 1);
    assert!(shared_weak.upgrade().is_some());
    assert_eq!(
        budget.retained_bytes(),
        shared_bytes + exclusive_bytes + REQUEST_HANDLE_ALLOWANCE + 2 * COMPLETION_STATE_ALLOWANCE
    );

    // The last handle destroys the second request allocation and releases the
    // shared charge exactly once. The completion entries still hold their
    // charges and slots.
    drop(second_handle);
    assert_eq!(second_request_weak.strong_count(), 0);
    assert!(shared_weak.upgrade().is_none());
    assert_eq!(budget.retained_bytes(), 2 * COMPLETION_STATE_ALLOWANCE);
    assert_eq!(budget.retained_records(), 2);

    // Dropping the last completion owners restores the budget exactly.
    drop(first_completion);
    drop(second_completion);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}

#[tokio::test]
async fn test_completion_timeout_does_not_settle_or_cancel_the_record() {
    let budget = MemoryBudget::new(u64::MAX, 1);
    let admission = Admission::new(budget.clone());
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();

    // No settlement is published, so an already-passed deadline times out.
    assert_eq!(
        completion.wait(tokio::time::Instant::now()).await,
        CompletionWait::Timeout
    );

    // The timeout did not cancel or settle the record; the owner can still
    // publish its outcome and a later wait observes it.
    admitted.settle(FinalSettlement::Applied);
    assert_eq!(
        completion
            .wait(completion_deadline(Duration::from_secs(60)))
            .await,
        CompletionWait::Settled(FinalSettlement::Applied)
    );

    drop(completion);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}
