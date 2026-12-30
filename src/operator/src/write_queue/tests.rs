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
use std::time::Duration;

use api::v1::region::region_request::Body;
use api::v1::region::{InsertRequest, InsertRequests, RegionRequest};
use api::v1::{PartitionExprVersion, SemanticType};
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
    RecordInit, ReplayPolicy,
};
use super::settlement::FinalSettlement;

const TEST_TABLE_ID: u32 = 1024;

pub(crate) fn record_init(
    charge: RecordCharge,
    retry_budget: Duration,
    partition_expr_version: Option<u64>,
) -> RecordInit {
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
        request: insert_request(&[region_id], partition_expr_version),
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
            record_bytes: BASE_RECORD_METADATA_BYTES,
            shared: Vec::new(),
        },
        |_| {},
    )
}

pub(crate) fn record_with(charge: RecordCharge, customize: impl FnOnce(&mut RecordInit)) -> Record {
    let mut init = record_init(charge, Duration::from_secs(60), None);
    customize(&mut init);
    Record::new(init).unwrap()
}

pub(crate) fn insert_request(region_ids: &[RegionId], version: Option<u64>) -> RegionRequest {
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

/// Retains a real shared payload in planning metadata.
///
/// The current record contract accepts single-region inserts, whose buffers
/// are owned directly by the request, so a ref-counted allocation shared by
/// several records lives in `PlanMeta` through a `Bytes` clone.
pub(crate) fn plan_meta_with_binary_default(payload: Bytes) -> PlanMeta {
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

/// Conservative estimate of the exclusive metadata allocations made by the
/// generic [`record_init`] fixture: the `first_peer.addr` and
/// `replay_policy.engine` heap strings, plus the backing buffer of the
/// fixture's one-element shared-guard vector when it has one. The fixture's
/// empty column vector, default attribution span vector and empty shared-guard
/// vector allocate nothing; fixed inline state is covered by admission's
/// `RECORD_STATE_ALLOWANCE`, not by this estimate. Allocations covered by a
/// `SharedCharge` and extra exclusive metadata added by a test are excluded.
pub(crate) const BASE_RECORD_METADATA_BYTES: u64 = 128;

/// Conservative estimate of the extra exclusive metadata allocations in one
/// value returned by [`plan_meta_with_binary_default`], beyond
/// [`BASE_RECORD_METADATA_BYTES`]: the column vector, the column schema and
/// its name. The shared binary payload allocation itself is accounted for
/// separately by a `SharedCharge`.
pub(crate) const BINARY_DEFAULT_METADATA_BYTES: u64 = 256;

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

/// Metadata backing allocation that observes the budget while it is dropped.
///
/// The probe checks the budget on the metadata destruction path, so a call
/// that releases the record charge before destroying the record metadata
/// fails here rather than only in a later budget snapshot.
struct MetadataDropProbe {
    data: Vec<u8>,
    budget: MemoryBudget,
    dropped: Arc<AtomicBool>,
    expected_retained_bytes: u64,
}

impl AsRef<[u8]> for MetadataDropProbe {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for MetadataDropProbe {
    fn drop(&mut self) {
        assert_eq!(
            self.budget.retained_bytes(),
            self.expected_retained_bytes,
            "record metadata was destroyed without its record charge still retained"
        );
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// Bytes one admission with the given request estimate and complete record
/// metadata estimate reserves.
pub(crate) fn admitted_bytes_with_record(exclusive_bytes: u64, record_bytes: u64) -> u64 {
    exclusive_bytes
        + REQUEST_HANDLE_ALLOWANCE
        + record_bytes
        + RECORD_STATE_ALLOWANCE
        + COMPLETION_STATE_ALLOWANCE
}

/// Bytes one admission of a record returned by [`record`] with
/// `exclusive_bytes` reserves.
pub(crate) fn admitted_bytes(exclusive_bytes: u64) -> u64 {
    admitted_bytes_with_record(exclusive_bytes, BASE_RECORD_METADATA_BYTES)
}

/// Completion observers and admission retry deadlines use the Tokio clock.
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

    // Symbolic estimates: this checks that the two caller-supplied estimates
    // are charged independently, not how the fixture is allocated.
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
    // owner would, and keep that owner alive across the rejected call. State
    // the budget the probe must observe while the record metadata is dropped:
    // the pre-existing request handle plus the admission's record and
    // completion charges are still alive, after the rejected request guard
    // was released.
    let existing_request_bytes = 10 + REQUEST_HANDLE_ALLOWANCE;
    // The probe's owner and backing buffer are exclusive to this record's
    // metadata, so its estimate adds a small conservative allowance to the
    // base and column fixtures.
    const METADATA_PROBE_BYTES: u64 = 128;
    let record_bytes =
        BASE_RECORD_METADATA_BYTES + BINARY_DEFAULT_METADATA_BYTES + METADATA_PROBE_BYTES;
    let metadata_expected_bytes =
        existing_request_bytes + record_bytes + RECORD_STATE_ALLOWANCE + COMPLETION_STATE_ALLOWANCE;
    let metadata_dropped = Arc::new(AtomicBool::new(false));
    let payload = Bytes::from_owner(MetadataDropProbe {
        data: vec![7; 32],
        budget: budget.clone(),
        dropped: Arc::clone(&metadata_dropped),
        expected_retained_bytes: metadata_expected_bytes,
    });
    let mut record_to_admit = record_with(
        RecordCharge::Estimated {
            exclusive_bytes: 10,
            record_bytes,
            shared: Vec::new(),
        },
        |init| init.plan_meta = plan_meta_with_binary_default(payload),
    );
    let retained = record_to_admit
        .retain_request(budget.reserve(existing_request_bytes).unwrap())
        .unwrap();
    assert_eq!(budget.retained_bytes(), existing_request_bytes);

    // The record no longer owns a request to transfer, so admission rejects
    // it. The failed call rolls back every guard it reserved and does not
    // release the charge the existing handle owns. It also destroys the
    // record metadata before releasing the corresponding record charge.
    assert_eq!(
        admission.admit(record_to_admit).err().unwrap(),
        AdmissionError::InvalidRecord
    );
    assert!(metadata_dropped.load(Ordering::SeqCst));
    assert_eq!(budget.retained_bytes(), existing_request_bytes);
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
            record_bytes: BASE_RECORD_METADATA_BYTES,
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

#[tokio::test(start_paused = true)]
async fn test_zero_retry_budget_closes_window_at_admission() {
    let budget = MemoryBudget::new(u64::MAX, 4);
    let admission = Admission::new(budget.clone());
    let record = record_with(
        RecordCharge::Estimated {
            exclusive_bytes: 10,
            record_bytes: BASE_RECORD_METADATA_BYTES,
            shared: Vec::new(),
        },
        |init| init.retry_budget = Duration::ZERO,
    );

    let now = tokio::time::Instant::now();
    let admitted = admission.admit(record).unwrap();

    // A zero retry budget sets the deadline to the admission instant; a positive
    // budget would move it past `now`.
    assert_eq!(admitted.retry_deadline(), now);
}

#[test]
fn test_retry_deadline_is_absolute_and_boundary_is_exclusive() {
    let budget = MemoryBudget::new(u64::MAX, 4);
    let admission = Admission::new(budget.clone());
    let record = record_with(
        RecordCharge::Estimated {
            exclusive_bytes: 10,
            record_bytes: BASE_RECORD_METADATA_BYTES,
            shared: Vec::new(),
        },
        |init| init.retry_budget = Duration::from_secs(30),
    );

    let admitted = admission.admit(record).unwrap();
    let deadline = admitted.retry_deadline();
    let before = deadline.checked_sub(Duration::from_nanos(1)).unwrap();
    let at = deadline;
    let after = deadline.checked_add(Duration::from_nanos(1)).unwrap();

    // Only instants strictly before the stored deadline remain inside the
    // retry window.
    assert!(admitted.is_before_retry_deadline_at(before));
    assert!(!admitted.is_before_retry_deadline_at(at));
    assert!(!admitted.is_before_retry_deadline_at(after));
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
                record_bytes: BASE_RECORD_METADATA_BYTES,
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
async fn test_settle_preserves_outcome_when_record_drop_panics() {
    struct PanicOnDropOwner {
        data: Vec<u8>,
    }

    impl AsRef<[u8]> for PanicOnDropOwner {
        fn as_ref(&self) -> &[u8] {
            &self.data
        }
    }

    impl Drop for PanicOnDropOwner {
        fn drop(&mut self) {
            panic!("record metadata destructor panicked");
        }
    }

    // Accounts for the payload owner and its backing allocation.
    const SHARED_PAYLOAD_CHARGE_BYTES: u64 = 128;
    let budget = MemoryBudget::new(u64::MAX, 1);
    let admission = Admission::new(budget.clone());
    let payload = Bytes::from_owner(PanicOnDropOwner { data: vec![7; 32] });
    let record_bytes = BASE_RECORD_METADATA_BYTES + BINARY_DEFAULT_METADATA_BYTES;
    let mut admitted = admission
        .admit(record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                record_bytes,
                shared: vec![Arc::new(
                    budget.reserve(SHARED_PAYLOAD_CHARGE_BYTES).unwrap(),
                )],
            },
            |init| init.plan_meta = plan_meta_with_binary_default(payload),
        ))
        .unwrap();
    let completion = admitted.take_completion().unwrap();

    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        admitted.settle(FinalSettlement::StaleTarget);
    }))
    .expect_err("record metadata destruction must panic during settle");
    let message = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str));
    assert_eq!(message, Some("record metadata destructor panicked"));

    assert_eq!(
        completion
            .wait(completion_deadline(Duration::from_secs(60)))
            .await,
        CompletionWait::Settled(FinalSettlement::StaleTarget)
    );
    assert_eq!(budget.retained_bytes(), COMPLETION_STATE_ALLOWANCE);
    assert_eq!(budget.retained_records(), 1);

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
                    record_bytes: BASE_RECORD_METADATA_BYTES,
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
    // The shared charge covers the binary payload allocation; each record
    // accounts for the generic fixture metadata plus its own exclusive column
    // metadata.
    let record_bytes = BASE_RECORD_METADATA_BYTES + BINARY_DEFAULT_METADATA_BYTES;

    let mut first = admission
        .admit(record_with(
            RecordCharge::Estimated {
                exclusive_bytes,
                record_bytes,
                shared: vec![Arc::clone(&shared)],
            },
            |init| init.plan_meta = plan_meta_with_binary_default(payload.clone()),
        ))
        .unwrap();
    let mut second = admission
        .admit(record_with(
            RecordCharge::Estimated {
                exclusive_bytes,
                record_bytes,
                shared: vec![Arc::clone(&shared)],
            },
            |init| init.plan_meta = plan_meta_with_binary_default(payload),
        ))
        .unwrap();

    // The shared allocation is charged once, not once per record, and each
    // record's own estimates are charged in addition.
    assert_eq!(
        budget.retained_bytes(),
        shared_bytes
            + admitted_bytes_with_record(exclusive_bytes, record_bytes)
            + admitted_bytes_with_record(exclusive_bytes, record_bytes)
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
