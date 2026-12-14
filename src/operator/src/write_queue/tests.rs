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

use api::v1::ArrowIpc;
use api::v1::region::region_request::Body;
use api::v1::region::{
    BulkInsertRequest, InsertRequest, InsertRequests, RegionRequest, bulk_insert_request,
};
use bytes::Bytes;
use common_error::ext::RetryHint;
use common_meta::peer::Peer;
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
    FirstRoundOutcome, FlowDecision, PlanMeta, Record, RecordCharge, RecordInit, ReplayPolicy,
    SharedCharge,
};
use super::settlement::FinalSettlement;

const TEST_TABLE_ID: u32 = 1024;

pub(crate) fn record_init(charge: RecordCharge, retry_budget: Duration) -> RecordInit {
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

fn record_with_request(charge: RecordCharge, request: RegionRequest) -> Record {
    record_with(charge, |init| init.request = request)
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

/// Builds a bulk-insert request carrying a real Arrow IPC payload.
fn arrow_ipc_bulk_request(region_id: RegionId, payload: Bytes) -> RegionRequest {
    RegionRequest {
        header: None,
        body: Some(Body::BulkInsert(BulkInsertRequest {
            region_id: region_id.as_u64(),
            partition_expr_version: None,
            aligned_schema_version: None,
            skip_wal: false,
            body: Some(bulk_insert_request::Body::ArrowIpc(ArrowIpc {
                schema: Bytes::new(),
                data_header: Bytes::new(),
                payload,
            })),
        })),
    }
}

/// Returns the Arrow IPC payload retained by a bulk-insert request.
fn bulk_payload(request: &RegionRequest) -> &Bytes {
    match request.body.as_ref() {
        Some(Body::BulkInsert(bulk)) => match bulk.body.as_ref() {
            Some(bulk_insert_request::Body::ArrowIpc(ipc)) => &ipc.payload,
            _ => panic!("expected an Arrow IPC bulk-insert body"),
        },
        _ => panic!("expected a bulk-insert request"),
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

/// Bytes one admission of a record with `exclusive_bytes` reserves.
fn admitted_bytes(exclusive_bytes: u64) -> u64 {
    exclusive_bytes + REQUEST_HANDLE_ALLOWANCE + RECORD_STATE_ALLOWANCE + COMPLETION_STATE_ALLOWANCE
}

struct CountingWaker(AtomicBool);

impl Wake for CountingWaker {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Records the budget's retained state from inside a completion wake-up.
///
/// `Notify::notify_waiters` invokes registered wakers before it returns, so
/// this observes accounting during settlement notification.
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

    let admitted = admission.admit(record(10)).unwrap();
    assert_eq!(budget.retained_bytes(), admitted_bytes(10));
    assert_eq!(budget.retained_records(), 1);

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
    assert_eq!(admitted.record().entry_id(), Some(0));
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
    assert_eq!(admitted.record().entry_id(), Some(0));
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
            shared: Vec::new(),
        },
        |init| init.retry_budget = Duration::ZERO,
    );

    let admitted = admission.admit(record).unwrap();

    // A zero budget closes the window at acceptance: the record is accepted
    // but can never authorize a replay.
    assert!(!admitted.record().is_before_deadline_at(Instant::now()));
}

#[tokio::test]
async fn test_drop_publishes_replay_not_sent_and_keeps_completion_charges() {
    let budget = MemoryBudget::new(u64::MAX, 1);
    let admission = Admission::new(budget.clone());
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();

    let deadline = Instant::now() + Duration::from_secs(60);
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
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();

    let deadline = Instant::now() + Duration::from_secs(60);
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

    // The waker runs synchronously inside settlement: the record and payload
    // charges are already released, while the entry's charges remain.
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
                    shared: Vec::new(),
                },
                |init| init.first_round_outcome = outcome,
            ))
            .unwrap();
        let completion = admitted.take_completion().unwrap();

        // Register a waiter before the drop publishes, so this exercises the
        // notification path rather than only an observation afterwards.
        let deadline = Instant::now() + Duration::from_secs(60);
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

    let deadline = Instant::now() + Duration::from_secs(60);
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

    drop(retained);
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

    admitted.settle(FinalSettlement::ReplayNotSent);

    // The record charge is gone; the request handle still holds the request
    // charge, and the completion entry still holds its charge and the slot.
    assert_eq!(
        budget.retained_bytes(),
        10 + REQUEST_HANDLE_ALLOWANCE + COMPLETION_STATE_ALLOWANCE
    );
    assert_eq!(budget.retained_records(), 1);

    drop(request);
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
                shared: shared_guard(&shared),
            },
            |_| {},
        ))
        .unwrap();
    let second = admission
        .admit(record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 20,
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

    // The records are gone, but each handle still reaches the shared
    // allocation, so its charge stays accounted.
    assert!(shared_weak.upgrade().is_some());
    assert_eq!(
        budget.retained_bytes(),
        shared_bytes + (10 + REQUEST_HANDLE_ALLOWANCE) + (20 + REQUEST_HANDLE_ALLOWANCE)
    );
    assert_eq!(budget.retained_records(), 0);

    // Dropping one handle releases only its own request charge.
    drop(first_request);
    assert!(shared_weak.upgrade().is_some());
    assert_eq!(
        budget.retained_bytes(),
        shared_bytes + 20 + REQUEST_HANDLE_ALLOWANCE
    );

    // The last handle destroys the shared allocation and releases its charge
    // exactly once.
    drop(second_request);
    assert!(shared_weak.upgrade().is_none());
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}

#[test]
fn test_real_shared_payload_outlives_records_until_last_retained_handle() {
    let budget = MemoryBudget::new(u64::MAX, 4);
    let admission = Admission::new(budget.clone());

    // One real bulk-insert payload allocation referenced by both requests
    // through `Bytes` clones of the same owner. The shared estimate is a flat
    // conservative number; the budget does not verify it.
    let data = vec![7u8; 128];
    let expected = data.clone();
    let dropped = Arc::new(AtomicBool::new(false));
    let payload = Bytes::from_owner(SharedPayloadOwner {
        data,
        dropped: Arc::clone(&dropped),
    });
    let shared_bytes = 512;
    let shared = Arc::new(budget.reserve(shared_bytes).unwrap());

    let region_id = RegionId::new(TEST_TABLE_ID, 1);
    let first_request = arrow_ipc_bulk_request(region_id, payload.clone());
    let second_request = arrow_ipc_bulk_request(region_id, payload.clone());
    drop(payload);

    let first = admission
        .admit(record_with_request(
            RecordCharge::Estimated {
                exclusive_bytes: 64,
                shared: vec![Arc::clone(&shared)],
            },
            first_request,
        ))
        .unwrap();
    let second = admission
        .admit(record_with_request(
            RecordCharge::Estimated {
                exclusive_bytes: 64,
                shared: vec![Arc::clone(&shared)],
            },
            second_request,
        ))
        .unwrap();

    let first_handle = first.retained_request_for_test();
    let second_handle = second.retained_request_for_test();
    first.settle(FinalSettlement::ReplayNotSent);
    second.settle(FinalSettlement::ReplayNotSent);
    drop(shared);

    // Both retained requests still reach the same live backing allocation.
    assert_eq!(bulk_payload(first_handle.request()).as_ref(), &expected[..]);
    assert_eq!(
        bulk_payload(second_handle.request()).as_ref(),
        &expected[..]
    );
    assert_eq!(
        bulk_payload(first_handle.request()).as_ptr(),
        bulk_payload(second_handle.request()).as_ptr(),
        "both requests reference one backing allocation"
    );
    assert!(!dropped.load(Ordering::SeqCst));

    // Dropping one handle releases its request charge; the other handle still
    // keeps the shared payload and its charge alive.
    drop(first_handle);
    assert!(!dropped.load(Ordering::SeqCst));
    assert_eq!(
        budget.retained_bytes(),
        shared_bytes + 64 + REQUEST_HANDLE_ALLOWANCE
    );

    // The last handle destroys the shared payload allocation and releases its
    // charge exactly once.
    drop(second_handle);
    assert!(dropped.load(Ordering::SeqCst));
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
        completion.wait(Instant::now()).await,
        CompletionWait::Timeout
    );

    // The timeout did not cancel or settle the record; the owner can still
    // publish its outcome and a later wait observes it.
    admitted.settle(FinalSettlement::Applied);
    assert_eq!(
        completion
            .wait(Instant::now() + Duration::from_secs(60))
            .await,
        CompletionWait::Settled(FinalSettlement::Applied)
    );

    drop(completion);
    assert_eq!(budget.retained_bytes(), 0);
    assert_eq!(budget.retained_records(), 0);
}
