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

use std::mem::{align_of, size_of};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use api::v1::region::region_request::Body;
use api::v1::region::{
    BulkInsertRequest, DeleteRequest, DeleteRequests, InsertRequest, InsertRequests, RegionRequest,
};
use common_error::ext::RetryHint;
use common_meta::peer::Peer;
use store_api::codec::PrimaryKeyEncoding;
use store_api::storage::RegionId;
use table::metadata::TableIdent;

use super::completion::{AlreadySettled, CompletionEntry};
use super::ledger::{PER_COMPLETION_OVERHEAD, PER_RECORD_OVERHEAD, PER_REQUEST_OVERHEAD};
use super::*;

/// Ledger overhead contract asserted by these tests. The values are
/// object-layout estimates, not exact allocator footprints. The request and
/// completion expectations are re-derived independently of the production
/// constants from the modeled control-block layout: two machine-word counters
/// followed by the value, padded to the value's alignment. The production
/// constants are asserted equal to them by
/// `test_ledger_overhead_contract_matches_production`, and `ledger.rs` checks
/// the production values against `Layout::extend` independently. The record
/// value is the layout-based literal the production ledger charges, pinned by
/// a compile-time assertion in `admission.rs`.
const TEST_RECORD_OVERHEAD: u64 = 328;
const TEST_REQUEST_OVERHEAD: u64 = test_arc_overhead::<RetainedRequest>();
const TEST_COMPLETION_OVERHEAD: u64 = test_arc_overhead::<CompletionEntry>();

/// Size of the modeled control-block-plus-value allocation for `T`.
///
/// This is the project's billing model: two machine-word counters followed by
/// the value, padded to the value's alignment. It is not a guarantee about
/// `std::sync::Arc`'s private layout or the allocator's actual footprint.
/// Written with explicit rounding rather than the production layout probe, so
/// a mistake in either computation shows up as a mismatch instead of agreeing
/// with itself.
const fn test_arc_overhead<T>() -> u64 {
    const fn round_up(value: usize, align: usize) -> usize {
        // Alignments are powers of two.
        (value + align - 1) & !(align - 1)
    }

    let header = 2 * size_of::<usize>();
    let data_align = align_of::<T>();
    let data_offset = round_up(header, data_align);
    let block_align = if data_align > align_of::<usize>() {
        data_align
    } else {
        align_of::<usize>()
    };
    round_up(data_offset + size_of::<T>(), block_align) as u64
}
const TEST_TABLE_ID: u32 = 1024;

/// Real deadline for the completion wake tests. Settlement is published
/// immediately after registration; the margin only absorbs scheduling delay.
const TEST_WAKE_DEADLINE: Duration = Duration::from_secs(1);

fn expected_record_bytes(exclusive_bytes: u64) -> u64 {
    exclusive_bytes + TEST_RECORD_OVERHEAD + TEST_REQUEST_OVERHEAD + TEST_COMPLETION_OVERHEAD
}

struct CountingWaker(AtomicBool);

impl Wake for CountingWaker {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Records the ledger's retained state from inside a completion wake-up.
///
/// `Notify::notify_waiters` invokes registered wakers before it returns, so
/// this records ledger accounting during settlement notification.
struct LedgerObservingWaker {
    ledger: MemoryLedger,
    observed: Mutex<Option<(u64, u64)>>,
}

impl LedgerObservingWaker {
    fn observation(&self) -> Option<(u64, u64)> {
        *self
            .observed
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }
}

impl Wake for LedgerObservingWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let observation = (self.ledger.retained_bytes(), self.ledger.retained_records());
        *self
            .observed
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(observation);
    }
}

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

fn record_with_charge(charge: RecordCharge) -> Record {
    Record::new(record_init(charge, Duration::from_secs(60))).unwrap()
}

/// Builds a record from the standard fixture after applying `customize` to the
/// public construction inputs.
fn record_with(exclusive_bytes: u64, customize: impl FnOnce(&mut RecordInit)) -> Record {
    let mut init = record_init(
        RecordCharge::Estimated {
            exclusive_bytes,
            shared: Vec::new(),
        },
        Duration::from_secs(60),
    );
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

fn delete_request(region_ids: &[RegionId]) -> RegionRequest {
    RegionRequest {
        header: None,
        body: Some(Body::Deletes(DeleteRequests {
            requests: region_ids
                .iter()
                .map(|region_id| DeleteRequest {
                    region_id: region_id.as_u64(),
                    rows: None,
                    partition_expr_version: None,
                })
                .collect(),
        })),
    }
}

fn bulk_insert_request(region_id: RegionId) -> RegionRequest {
    RegionRequest {
        header: None,
        body: Some(Body::BulkInsert(BulkInsertRequest {
            region_id: region_id.as_u64(),
            partition_expr_version: None,
            aligned_schema_version: None,
            skip_wal: false,
            body: None,
        })),
    }
}

fn shared_guard_vec(shared: &SharedCharge) -> Vec<SharedCharge> {
    vec![Arc::clone(shared)]
}

// Shared-guard buffers are charged by retained capacity, not logical length.
fn shared_buffer_bytes(shared: &Vec<SharedCharge>) -> u64 {
    shared.capacity() as u64 * size_of::<SharedCharge>() as u64
}

fn record_init(charge: RecordCharge, retry_budget: Duration) -> RecordInit {
    let region_id = RegionId::new(TEST_TABLE_ID, 1);
    RecordInit {
        region_id,
        first_peer: Peer {
            id: 1,
            addr: "127.0.0.1:4001".to_string(),
        },
        first_round_ordinal: 7,
        peer_batch_slot: 3,
        disposition: FirstRoundDisposition::ObservedRetryableFailure,
        retry_hint: RetryHint::Retryable,
        attribution: Default::default(),
        request: insert_request(&[region_id]),
        sidecar: CompatibilitySidecar {
            table: TableIdent {
                table_id: TEST_TABLE_ID,
                version: 0,
            },
            route_version: 1,
            partition_expr_version: 2,
            columns: Vec::new(),
        },
        planned_policy: ReplayPolicy {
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

fn completion_entry_handle(ledger: &MemoryLedger) -> (Arc<CompletionEntry>, CompletionHandle) {
    // `Charge::Record` is private to the ledger, so a byte reservation stands
    // in for the record slot; these tests only exercise the entry lifetime.
    let record_slot = ledger.reserve(1).unwrap();
    let completion_charge = ledger.reserve_completion().unwrap();
    let entry = Arc::new(CompletionEntry::new(completion_charge, record_slot));
    let handle = CompletionHandle::new(Arc::clone(&entry));
    (entry, handle)
}

fn completion_entry_handles(
    ledger: &MemoryLedger,
) -> (Arc<CompletionEntry>, CompletionHandle, CompletionHandle) {
    // Both handles observe one completion entry, which owns the record slot.
    let record_slot = ledger.reserve(1).unwrap();
    let completion_charge = ledger.reserve_completion().unwrap();
    let entry = Arc::new(CompletionEntry::new(completion_charge, record_slot));
    let first = CompletionHandle::new(Arc::clone(&entry));
    let second = CompletionHandle::new(Arc::clone(&entry));
    (entry, first, second)
}

async fn wait_past_deadline(deadline: Instant) {
    // The timeout makes a stalled runtime fail the test instead of hanging.
    tokio::time::timeout(
        Duration::from_secs(5),
        tokio::time::sleep_until(tokio::time::Instant::from_std(
            deadline + Duration::from_millis(10),
        )),
    )
    .await
    .expect("deadline wait timed out");
    assert!(Instant::now() >= deadline);
}

#[test]
fn test_ledger_overhead_contract_matches_production() {
    // The ledger charges the production constants, while these tests assert
    // ledger bytes against independently derived expectations. Pin them equal
    // on the target under test so a target-specific under-estimate fails here
    // instead of surfacing as an unrelated accounting mismatch.
    assert_eq!(PER_RECORD_OVERHEAD, TEST_RECORD_OVERHEAD);
    assert_eq!(PER_REQUEST_OVERHEAD, TEST_REQUEST_OVERHEAD);
    assert_eq!(PER_COMPLETION_OVERHEAD, TEST_COMPLETION_OVERHEAD);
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

    // An unrepresentable deadline fails construction instead of producing a
    // record whose deadline is already expired.
    assert_eq!(
        Record::new(init).unwrap_err(),
        RecordInitError::DeadlineOverflow
    );
}

#[test]
fn test_queue_state_transitions() {
    assert_eq!(
        QueueState::Open.transition(QueueState::Draining),
        Ok(QueueState::Draining)
    );
    assert_eq!(
        QueueState::Draining.transition(QueueState::Closed),
        Ok(QueueState::Closed)
    );
    assert!(QueueState::Open.transition(QueueState::Closed).is_err());
    assert!(QueueState::Draining.transition(QueueState::Open).is_err());
    assert!(QueueState::Closed.transition(QueueState::Draining).is_err());
}

#[test]
fn test_admission_starts_retry_window() {
    let ledger = MemoryLedger::new(10_000, 10);
    let admission = Admission::new(ledger);
    // Simulate a record whose planning-time window has already expired;
    // admission acceptance must restart it.
    let mut stale_record = record(10);
    let stale = Instant::now() - Duration::from_secs(3_600);
    stale_record.set_deadline(stale);

    let mut first = admission.admit(stale_record).unwrap();
    let first_id = {
        let accepted = first.record();
        let after_admit = Instant::now();
        let deadline = accepted.deadline();
        // Acceptance restarts a full retry window.
        assert!(deadline > stale);
        assert!(deadline > after_admit + Duration::from_secs(59));
        assert!(deadline <= after_admit + Duration::from_secs(60));
        accepted
            .entry_id()
            .expect("accepted record has an entry id")
    };

    let second = admission.admit(record(10)).unwrap();
    assert!(
        second
            .record()
            .entry_id()
            .expect("accepted record has an entry id")
            > first_id
    );

    assert!(first.take_completion().is_some());
    assert!(first.take_completion().is_none());
}

#[test]
fn test_zero_retry_budget_closes_window_at_admission() {
    let ledger = MemoryLedger::new(10_000, 10);
    let admission = Admission::new(ledger);
    let init = record_init(
        RecordCharge::Estimated {
            exclusive_bytes: 10,
            shared: Vec::new(),
        },
        Duration::ZERO,
    );
    let admitted = admission.admit(Record::new(init).unwrap()).unwrap();

    let record = admitted.record();
    // A zero budget closes the window at acceptance: the deadline is not
    // after the moment admission returns.
    assert!(!record.is_before_deadline_at(Instant::now()));
    assert!(record.deadline() <= Instant::now());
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
fn test_entry_id_exhaustion_rejects_without_leaking_charge() {
    let ledger = MemoryLedger::new(10_000, 10);
    let admission = Admission::with_next_entry_id(ledger.clone(), EntryId::MAX - 1);

    let first = admission.admit(record(10)).unwrap();
    assert_eq!(first.record().entry_id(), Some(EntryId::MAX - 1));
    let second = admission.admit(record(10)).unwrap();
    assert_eq!(second.record().entry_id(), Some(EntryId::MAX));

    let retained = 2 * expected_record_bytes(10);
    assert_eq!(ledger.retained_bytes(), retained);
    assert_eq!(ledger.retained_records(), 2);

    // The counter stops instead of wrapping to zero.
    match admission.admit(record(10)) {
        Err(reason) => assert_eq!(reason, RejectReason::IdExhausted),
        Ok(_) => panic!("expected entry id exhaustion to reject admission"),
    }
    assert_eq!(ledger.retained_bytes(), retained);
    assert_eq!(ledger.retained_records(), 2);

    drop(first);
    drop(second);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);

    match admission.admit(record(10)) {
        Err(reason) => assert_eq!(reason, RejectReason::IdExhausted),
        Ok(_) => panic!("expected exhausted admission to stay exhausted"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_entry_id_scope_is_one_admission_and_its_clones() {
    let ledger = MemoryLedger::new(10_000, 10);
    let admission = Admission::new(ledger.clone());
    let clone = admission.clone();
    let other = Admission::new(ledger);

    let first = admission.admit(record(10)).unwrap();
    let cloned = clone.admit(record(10)).unwrap();
    let independent = other.admit(record(10)).unwrap();

    let first_id = first.record().entry_id().unwrap();
    assert!(cloned.record().entry_id().unwrap() > first_id);
    // A separately constructed admission has its own counter, even though it
    // shares the ledger: the same id is observable from both.
    assert_eq!(independent.record().entry_id(), Some(first_id));
}

#[test]
fn test_admission_rejects_closed_and_draining_without_charging() {
    let ledger = MemoryLedger::new(10_000, 10);
    let admission = Admission::new(ledger.clone());

    admission.transition(QueueState::Draining).unwrap();
    match admission.admit(record(10)) {
        Err(reason) => assert_eq!(reason, RejectReason::Unavailable),
        Ok(_) => panic!("expected Draining to reject admission"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);

    admission.transition(QueueState::Closed).unwrap();
    match admission.admit(record(10)) {
        Err(reason) => assert_eq!(reason, RejectReason::Closed),
        Ok(_) => panic!("expected Closed to reject admission"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admit_then_draining_rejects_later_admit() {
    let ledger = MemoryLedger::new(10_000, 10);
    let admission = Admission::new(ledger.clone());

    let admitted = admission.admit(record(10)).unwrap();
    assert_eq!(ledger.retained_records(), 1);

    admission.transition(QueueState::Draining).unwrap();
    match admission.admit(record(10)) {
        Err(reason) => assert_eq!(reason, RejectReason::Unavailable),
        Ok(_) => panic!("expected Draining to reject admission after a successful admit"),
    }
    assert_eq!(ledger.retained_bytes(), expected_record_bytes(10));
    assert_eq!(ledger.retained_records(), 1);

    drop(admitted);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admit_and_queue_transition_are_serialized() {
    let ledger = MemoryLedger::new(10_000, 10);
    let admission = Admission::new(ledger.clone());
    let barrier = Arc::new(Barrier::new(2));

    let admitter = {
        let admission = admission.clone();
        let barrier = Arc::clone(&barrier);
        thread::spawn(move || {
            barrier.wait();
            admission.admit(record(10))
        })
    };
    let transitioner = {
        let admission = admission.clone();
        let barrier = Arc::clone(&barrier);
        thread::spawn(move || {
            barrier.wait();
            admission.transition(QueueState::Draining)
        })
    };

    let admit_result = admitter.join().unwrap();
    assert!(transitioner.join().unwrap().is_ok());
    match admit_result {
        Ok(admitted) => {
            assert_eq!(ledger.retained_records(), 1);
            drop(admitted);
        }
        Err(reason) => {
            assert_eq!(reason, RejectReason::Unavailable);
            assert_eq!(ledger.retained_bytes(), 0);
            assert_eq!(ledger.retained_records(), 0);
        }
    }

    // Draining was entered after a successful admit, or won the race; either
    // way it rejects every later admission.
    match admission.admit(record(10)) {
        Err(reason) => assert_eq!(reason, RejectReason::Unavailable),
        Ok(_) => panic!("expected Draining to reject admission"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);

    admission.transition(QueueState::Closed).unwrap();
    match admission.admit(record(10)) {
        Err(reason) => assert_eq!(reason, RejectReason::Closed),
        Ok(_) => panic!("expected Closed to reject admission"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_unadmitted_record_drop_releases_shared_charge() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let shared = Arc::new(ledger.reserve(50).unwrap());
    let record = record_with_shared(10, shared_guard_vec(&shared));
    assert_eq!(Arc::strong_count(&shared), 2);

    // The unadmitted record holds the shared charge through its charge
    // estimate; dropping the caller's reference is not enough to release it.
    drop(shared);
    assert_eq!(ledger.retained_bytes(), 50);

    drop(record);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admission_rejects_unmeasurable_and_oversized_records() {
    let ledger = MemoryLedger::new(10_000, 10);
    let admission = Admission::new(ledger.clone());

    match admission.admit(record_with_charge(RecordCharge::Unmeasurable)) {
        Err(reason) => assert_eq!(reason, RejectReason::Unmeasurable),
        Ok(_) => panic!("expected an unmeasurable record to be rejected"),
    }
    assert_eq!(ledger.retained_bytes(), 0);

    let ledger = MemoryLedger::new(1, 10);
    let admission = Admission::new(ledger.clone());
    match admission.admit(record(0)) {
        Err(reason) => assert_eq!(reason, RejectReason::RecordTooLarge),
        Ok(_) => panic!("expected a record larger than the ledger to be rejected"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_record_too_large_when_completion_overhead_exceeds_budget() {
    // The exclusive payload fits, but the fixed request and completion charges
    // push the whole record past the budget of an empty ledger.
    let budget = 10 + TEST_RECORD_OVERHEAD + TEST_REQUEST_OVERHEAD + TEST_COMPLETION_OVERHEAD - 1;
    let ledger = MemoryLedger::new(budget, 10);
    let admission = Admission::new(ledger.clone());

    match admission.admit(record(10)) {
        Err(reason) => assert_eq!(reason, RejectReason::RecordTooLarge),
        Ok(_) => panic!("expected a record that cannot fit an empty ledger to be too large"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_arithmetic_overflow_is_record_too_large() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    // `exclusive_bytes + PER_REQUEST_OVERHEAD` overflows.
    match admission.admit(record(u64::MAX)) {
        Err(reason) => assert_eq!(reason, RejectReason::RecordTooLarge),
        Ok(_) => panic!("expected request-overhead arithmetic overflow to be too large"),
    }

    // The exclusive payload plus the request overhead fits below `u64::MAX`,
    // but adding the record overhead overflows.
    match admission.admit(record(u64::MAX - TEST_RECORD_OVERHEAD)) {
        Err(reason) => assert_eq!(reason, RejectReason::RecordTooLarge),
        Ok(_) => panic!("expected total arithmetic overflow to be too large"),
    }

    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admission_rejects_mismatched_table_identity_without_accounting_changes() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let other_table = TEST_TABLE_ID + 1;
    let mismatched = record_with(10, |init| {
        init.sidecar.table = TableIdent {
            table_id: other_table,
            version: 0,
        };
    });

    match admission.admit(mismatched) {
        Err(reason) => assert_eq!(reason, RejectReason::InvalidRecord),
        Ok(_) => panic!("expected a mismatched table identity to be rejected"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admission_rejection_releases_last_shared_charge_without_new_reservation() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let shared_bytes = 50;
    let shared: SharedCharge = Arc::new(ledger.reserve(shared_bytes).unwrap());
    assert_eq!(ledger.retained_bytes(), shared_bytes);

    // The record's retained request targets a different region than its own
    // id, so admission rejects it before reserving anything.
    let mut init = record_init(
        RecordCharge::Estimated {
            exclusive_bytes: 0,
            shared: vec![Arc::clone(&shared)],
        },
        Duration::from_secs(60),
    );
    init.request = insert_request(&[RegionId::new(TEST_TABLE_ID, 2)]);
    let candidate = Record::new(init).unwrap();

    // Only the record now references the shared charge.
    drop(shared);
    assert_eq!(ledger.retained_bytes(), shared_bytes);

    match admission.admit(candidate) {
        Err(RejectReason::InvalidRecord) => {}
        Err(reason) => panic!("unexpected rejection: {reason}"),
        Ok(_) => panic!("an invalid record was admitted"),
    }

    // Rejection committed no new charge, and dropping the consumed record
    // released the pre-existing shared charge because it held the last
    // reference. These are two separate effects: the ledger falls by the
    // shared charge while gaining no request, record or completion charge
    // and no record slot.
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
    assert_eq!(ledger.invariant_violations(), 0);

    // The ledger and admission remain usable after the release.
    drop(admission.admit(record(0)).unwrap());
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
    assert_eq!(ledger.invariant_violations(), 0);
}

#[test]
fn test_admission_accepts_consistent_table_identity() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let admitted = admission.admit(record(10)).unwrap();
    assert_eq!(
        admitted.record().region_id().table_id(),
        admitted.record().sidecar().table.table_id
    );
    assert_eq!(ledger.retained_records(), 1);

    drop(admitted);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admission_structurally_accepts_single_region_insert_request() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let admitted = admission.admit(record(10)).unwrap();
    let accepted = admitted.record();
    assert_eq!(accepted.request_region_id(), Some(accepted.region_id()));
    assert_eq!(ledger.retained_records(), 1);

    drop(admitted);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admission_structurally_accepts_single_target_delete_request() {
    // Structural validation only. RFC V1 does not admit Delete requests to the
    // production retry queue, so this does not assert production eligibility.
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let target = RegionId::new(TEST_TABLE_ID, 1);
    let candidate = record_with(10, |init| init.request = delete_request(&[target]));

    let admitted = admission.admit(candidate).unwrap();
    assert_eq!(
        admitted.record().request_region_id(),
        Some(admitted.record().region_id())
    );
    assert_eq!(ledger.retained_records(), 1);

    drop(admitted);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admission_structurally_accepts_single_target_bulk_insert_request() {
    // Structural validation only. RFC V1 does not admit BulkInsert requests to
    // the production retry queue, so this does not assert production eligibility.
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let target = RegionId::new(TEST_TABLE_ID, 1);
    let candidate = record_with(10, |init| init.request = bulk_insert_request(target));

    let admitted = admission.admit(candidate).unwrap();
    assert_eq!(
        admitted.record().request_region_id(),
        Some(admitted.record().region_id())
    );
    assert_eq!(ledger.retained_records(), 1);

    drop(admitted);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admission_rejects_multi_region_delete_request_without_accounting_changes() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let target = RegionId::new(TEST_TABLE_ID, 1);
    let multi = record_with(10, |init| {
        init.request = delete_request(&[target, RegionId::new(target.table_id(), 2)]);
    });

    match admission.admit(multi) {
        Err(reason) => assert_eq!(reason, RejectReason::InvalidRecord),
        Ok(_) => panic!("expected a multi-region delete request to be rejected"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admission_rejects_request_region_mismatch_without_accounting_changes() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let target = RegionId::new(TEST_TABLE_ID, 1);
    // The sidecar still matches the record's table; only the retained request
    // points at another region.
    let mismatched = record_with(10, |init| {
        init.request = insert_request(&[RegionId::new(target.table_id(), 2)]);
    });

    match admission.admit(mismatched) {
        Err(reason) => assert_eq!(reason, RejectReason::InvalidRecord),
        Ok(_) => panic!("expected a mismatched request target to be rejected"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admission_rejects_multi_region_request_without_accounting_changes() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let target = RegionId::new(TEST_TABLE_ID, 1);
    let multi = record_with(10, |init| {
        init.request = insert_request(&[target, RegionId::new(target.table_id(), 2)]);
    });

    match admission.admit(multi) {
        Err(reason) => assert_eq!(reason, RejectReason::InvalidRecord),
        Ok(_) => panic!("expected a multi-region request to be rejected"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admission_rejects_request_without_region_payload_without_accounting_changes() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let empty = record_with(10, |init| init.request = insert_request(&[]));
    let bodyless = record_with(10, |init| init.request = RegionRequest::default());

    for candidate in [empty, bodyless] {
        match admission.admit(candidate) {
            Err(reason) => assert_eq!(reason, RejectReason::InvalidRecord),
            Ok(_) => panic!("expected a request without a region payload to be rejected"),
        }
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }
}

#[test]
fn test_admission_accepts_same_table_with_different_version() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    // Admission compares the table id only; a metadata version change is not a
    // rejection condition.
    let original_version = 0;
    let versioned = record_with(10, |init| {
        init.sidecar.table.version = original_version + 1;
    });
    assert_eq!(
        versioned.region_id().table_id(),
        versioned.sidecar().table.table_id
    );

    let admitted = admission.admit(versioned).unwrap();
    assert_eq!(
        admitted.record().sidecar().table.version,
        original_version + 1
    );
    assert_eq!(ledger.retained_bytes(), expected_record_bytes(10));
    assert_eq!(ledger.retained_records(), 1);

    drop(admitted);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_byte_budget_is_exact_and_rejection_restores_reservation() {
    let total = expected_record_bytes(100);
    let ledger = MemoryLedger::new(total, 10);
    let admission = Admission::new(ledger.clone());

    let first = admission.admit(record(100)).unwrap();
    assert_eq!(ledger.retained_bytes(), total);
    assert_eq!(ledger.retained_records(), 1);

    match admission.admit(record(100)) {
        Err(reason) => assert_eq!(reason, RejectReason::FullBytes),
        Ok(_) => panic!("expected the byte budget to reject the second record"),
    }
    assert_eq!(ledger.retained_bytes(), total);
    assert_eq!(ledger.retained_records(), 1);

    drop(first);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);

    let second = admission.admit(record(100)).unwrap();
    drop(second);
}

#[test]
fn test_record_budget_is_exact_and_rejection_restores_reservation() {
    let total = expected_record_bytes(100);
    let ledger = MemoryLedger::new(total * 10, 1);
    let admission = Admission::new(ledger.clone());

    let first = admission.admit(record(100)).unwrap();
    assert_eq!(ledger.retained_records(), 1);

    match admission.admit(record(100)) {
        Err(reason) => assert_eq!(reason, RejectReason::FullRecords),
        Ok(_) => panic!("expected the record budget to reject the second record"),
    }
    assert_eq!(ledger.retained_bytes(), total);
    assert_eq!(ledger.retained_records(), 1);

    drop(first);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);

    let second = admission.admit(record(100)).unwrap();
    drop(second);
}

#[test]
fn test_charge_guard_releases_exactly_once() {
    let ledger = MemoryLedger::new(10_000, 10);
    let guard = ledger.reserve(100).unwrap();
    let retained = ledger.reserve(50).unwrap();
    assert_eq!(ledger.retained_bytes(), 150);

    // The second reservation stays charged, so a double release would drop
    // below it and fail the assertion.
    drop(guard);
    assert_eq!(ledger.retained_bytes(), 50);
    drop(retained);
    assert_eq!(ledger.retained_bytes(), 0);

    let completion = ledger.reserve_completion().unwrap();
    let retained = ledger.reserve(25).unwrap();
    assert_eq!(ledger.retained_bytes(), TEST_COMPLETION_OVERHEAD + 25);
    drop(completion);
    assert_eq!(ledger.retained_bytes(), 25);
    drop(retained);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_shared_charge_is_counted_once_and_released_after_last_record() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let shared = Arc::new(ledger.reserve(50).unwrap());
    let first_shared = shared_guard_vec(&shared);
    let first_buffer = shared_buffer_bytes(&first_shared);
    let first_total = expected_record_bytes(10 + first_buffer);
    let first = admission
        .admit(record_with_shared(10 + first_buffer, first_shared))
        .unwrap();
    assert_eq!(ledger.retained_bytes(), 50 + first_total);
    assert_eq!(ledger.retained_records(), 1);

    let second_shared = shared_guard_vec(&shared);
    let second_buffer = shared_buffer_bytes(&second_shared);
    let second_total = expected_record_bytes(20 + second_buffer);
    let second = admission
        .admit(record_with_shared(20 + second_buffer, second_shared))
        .unwrap();
    assert_eq!(ledger.retained_bytes(), 50 + first_total + second_total);
    assert_eq!(ledger.retained_records(), 2);

    drop(shared);
    assert_eq!(ledger.retained_bytes(), 50 + first_total + second_total);

    first.settle(FinalSettlement::Applied);
    assert_eq!(ledger.retained_bytes(), 50 + second_total);
    assert_eq!(ledger.retained_records(), 1);

    second.settle(FinalSettlement::Applied);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_admission_rejects_foreign_shared_charge_without_accounting_changes() {
    let foreign = MemoryLedger::new(u64::MAX, 10);
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let foreign_charge = Arc::new(foreign.reserve(50).unwrap());
    assert_eq!(foreign.retained_bytes(), 50);

    let foreign_shared = shared_guard_vec(&foreign_charge);
    let foreign_buffer = shared_buffer_bytes(&foreign_shared);
    match admission.admit(record_with_shared(10 + foreign_buffer, foreign_shared)) {
        Err(reason) => assert_eq!(reason, RejectReason::ForeignCharge),
        Ok(_) => panic!("expected a foreign-ledger shared charge to be rejected"),
    }
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
    assert_eq!(foreign.retained_bytes(), 50);

    let local_charge = Arc::new(ledger.reserve(25).unwrap());
    let local_shared = shared_guard_vec(&local_charge);
    let local_buffer = shared_buffer_bytes(&local_shared);
    let total = expected_record_bytes(10 + local_buffer);
    let admitted = admission
        .admit(record_with_shared(10 + local_buffer, local_shared))
        .unwrap();
    assert_eq!(ledger.retained_bytes(), 25 + total);
    assert_eq!(ledger.retained_records(), 1);

    drop(local_charge);
    assert_eq!(ledger.retained_bytes(), 25 + total);
    admitted.settle(FinalSettlement::Applied);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);

    drop(foreign_charge);
    assert_eq!(foreign.retained_bytes(), 0);
}

#[test]
fn test_admission_rejects_mixed_ledger_shared_charges_atomically() {
    let ledger_a = MemoryLedger::new(u64::MAX, 10);
    let ledger_b = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger_b.clone());

    let shared_a = Arc::new(ledger_a.reserve(40).unwrap());
    let shared_b = Arc::new(ledger_b.reserve(25).unwrap());
    assert_eq!(ledger_a.retained_bytes(), 40);
    assert_eq!(ledger_b.retained_bytes(), 25);

    let mixed_shared = vec![Arc::clone(&shared_a), Arc::clone(&shared_b)];
    let mixed_buffer = shared_buffer_bytes(&mixed_shared);
    match admission.admit(record_with_shared(10 + mixed_buffer, mixed_shared)) {
        Err(reason) => assert_eq!(reason, RejectReason::ForeignCharge),
        Ok(_) => panic!("expected a mixed-ledger shared charge to be rejected"),
    }
    assert_eq!(ledger_a.retained_bytes(), 40);
    assert_eq!(ledger_a.retained_records(), 0);
    assert_eq!(ledger_b.retained_bytes(), 25);
    assert_eq!(ledger_b.retained_records(), 0);

    drop(shared_a);
    assert_eq!(ledger_a.retained_bytes(), 0);
    assert_eq!(ledger_b.retained_bytes(), 25);

    drop(shared_b);
    assert_eq!(ledger_b.retained_bytes(), 0);
}

#[test]
fn test_shared_charge_and_vec_buffer_are_accounted_once() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    // The shared reservation covers the shared data and the Arc<ChargeGuard>
    // wrapper; the Vec backing buffer is exclusive to each record.
    let wrapper = 2 * size_of::<usize>() + size_of::<ChargeGuard>();
    let shared_bytes = 96 + wrapper as u64;
    let shared = Arc::new(ledger.reserve(shared_bytes).unwrap());
    assert_eq!(ledger.retained_bytes(), shared_bytes);

    let first_guards = shared_guard_vec(&shared);
    let first_buffer = first_guards.capacity() as u64 * size_of::<SharedCharge>() as u64;
    let second_guards = shared_guard_vec(&shared);
    let second_buffer = second_guards.capacity() as u64 * size_of::<SharedCharge>() as u64;

    let first = admission
        .admit(record_with_shared(10 + first_buffer, first_guards))
        .unwrap();
    let first_total = expected_record_bytes(10 + first_buffer);
    assert_eq!(ledger.retained_bytes(), shared_bytes + first_total);
    assert_eq!(ledger.retained_records(), 1);

    let second = admission
        .admit(record_with_shared(20 + second_buffer, second_guards))
        .unwrap();
    let second_total = expected_record_bytes(20 + second_buffer);
    assert_eq!(
        ledger.retained_bytes(),
        shared_bytes + first_total + second_total
    );
    assert_eq!(ledger.retained_records(), 2);

    drop(shared);
    assert_eq!(
        ledger.retained_bytes(),
        shared_bytes + first_total + second_total,
        "both records still hold the shared charge"
    );

    first.settle(FinalSettlement::Applied);
    assert_eq!(ledger.retained_bytes(), shared_bytes + second_total);
    assert_eq!(ledger.retained_records(), 1);

    second.settle(FinalSettlement::Applied);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_duplicate_shared_charge_arc_is_counted_once() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());

    let shared = Arc::new(ledger.reserve(50).unwrap());
    let shared_guards = vec![Arc::clone(&shared), Arc::clone(&shared)];
    let buffer = shared_buffer_bytes(&shared_guards);
    let total = expected_record_bytes(10 + buffer);
    let admitted = admission
        .admit(record_with_shared(10 + buffer, shared_guards))
        .unwrap();
    assert_eq!(ledger.retained_bytes(), 50 + total);
    assert_eq!(ledger.retained_records(), 1);

    drop(shared);
    assert_eq!(ledger.retained_bytes(), 50 + total);

    admitted.settle(FinalSettlement::Applied);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_completion_only_record_remains_counted_until_handle_drop() {
    let completion_bytes = TEST_COMPLETION_OVERHEAD;
    let ledger = MemoryLedger::new(u64::MAX, 1);
    let admission = Admission::new(ledger.clone());

    let mut first = admission.admit(record(10)).unwrap();
    let completion = first.take_completion().unwrap();
    first.settle(FinalSettlement::Applied);
    assert_eq!(ledger.retained_records(), 1);
    assert_eq!(ledger.retained_bytes(), completion_bytes);

    match admission.admit(record(10)) {
        Err(reason) => assert_eq!(reason, RejectReason::FullRecords),
        Ok(_) => panic!("completion-only record must still consume the record budget"),
    }

    drop(completion);
    assert_eq!(ledger.retained_records(), 0);
    assert_eq!(ledger.retained_bytes(), 0);

    let second = admission.admit(record(10)).unwrap();
    drop(second);
}

#[tokio::test]
async fn test_drop_settles_replay_not_sent_and_keeps_completion_charges_until_handle_drop() {
    let completion_bytes = TEST_COMPLETION_OVERHEAD;
    let ledger = MemoryLedger::new(u64::MAX, 1);
    let admission = Admission::new(ledger.clone());

    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();
    drop(admitted);

    // Dropping without an explicit settlement publishes the replay-stage
    // default. PR1 submits no replay, so waiters resolve as ReplayNotSent
    // instead of timing out, even though the fixture's first round failed
    // retryably.
    assert_eq!(
        completion.wait(Instant::now() + TEST_WAKE_DEADLINE).await,
        CompletionWait::Settled(FinalSettlement::ReplayNotSent)
    );

    // The completion entry and record slot outlive the settled record.
    assert_eq!(ledger.retained_records(), 1);
    assert_eq!(ledger.retained_bytes(), completion_bytes);

    match admission.admit(record(10)) {
        Err(reason) => assert_eq!(reason, RejectReason::FullRecords),
        Ok(_) => panic!("completion-only record must still consume the record budget"),
    }

    drop(completion);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
    assert_eq!(ledger.invariant_violations(), 0);
}

#[tokio::test]
async fn test_drop_without_clones_releases_payload_charge_before_publishing_completion() {
    let ledger = MemoryLedger::new(u64::MAX, 1);
    let admission = Admission::new(ledger.clone());
    let mut admitted = admission.admit(record(0)).unwrap();
    let completion = admitted.take_completion().unwrap();

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut wait = Box::pin(completion.wait(deadline));
    let observer = Arc::new(LedgerObservingWaker {
        ledger: ledger.clone(),
        observed: Mutex::new(None),
    });
    let waker = Waker::from(Arc::clone(&observer));
    let mut context = Context::from_waker(&waker);
    assert!(wait.as_mut().poll(&mut context).is_pending());
    assert_eq!(observer.observation(), None);

    // The drop path publishes the replay-stage default. With no
    // retained-request clone, it must release the record and payload charge
    // first, like the explicit settle path.
    drop(admitted);

    assert_eq!(observer.observation(), Some((TEST_COMPLETION_OVERHEAD, 1)));
    assert_eq!(
        wait.as_mut().poll(&mut context),
        Poll::Ready(CompletionWait::Settled(FinalSettlement::ReplayNotSent))
    );
    drop(wait);

    drop(completion);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
    assert_eq!(ledger.invariant_violations(), 0);
}

#[tokio::test]
async fn test_drop_fallback_settles_replay_not_sent_for_every_first_round_disposition() {
    for disposition in [
        FirstRoundDisposition::FirstRoundNotSubmitted,
        FirstRoundDisposition::ObservedRetryableFailure,
        FirstRoundDisposition::FirstRoundUnknown,
    ] {
        let ledger = MemoryLedger::new(u64::MAX, 1);
        let admission = Admission::new(ledger.clone());
        let mut admitted = admission
            .admit(record_with(10, |init| init.disposition = disposition))
            .unwrap();
        let completion = admitted.take_completion().unwrap();

        drop(admitted);

        // First-round evidence, including an unresolved submission, describes a
        // different stage than the replay settlement. PR1 submits no replay, so
        // every disposition yields ReplayNotSent; IssueUnknown is reserved for
        // a replay attempt that may have been submitted.
        let deadline = Instant::now() + TEST_WAKE_DEADLINE;
        assert_eq!(
            completion.wait(deadline).await,
            CompletionWait::Settled(FinalSettlement::ReplayNotSent),
            "drop fallback for {disposition:?}"
        );
        // A second observation sees the same single published settlement.
        assert_eq!(
            completion.wait(deadline).await,
            CompletionWait::Settled(FinalSettlement::ReplayNotSent)
        );

        drop(completion);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
        assert_eq!(ledger.invariant_violations(), 0);
    }
}

#[tokio::test]
async fn test_explicit_settle_outcome_survives_record_destruction() {
    let ledger = MemoryLedger::new(u64::MAX, 1);
    let admission = Admission::new(ledger.clone());
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();

    // The owner knows the outcome, so the drop fallback must not replace it.
    admitted.settle(FinalSettlement::Applied);

    assert_eq!(
        completion.wait(Instant::now() + TEST_WAKE_DEADLINE).await,
        CompletionWait::Settled(FinalSettlement::Applied)
    );
    drop(completion);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
    assert_eq!(ledger.invariant_violations(), 0);
}

#[test]
fn test_retained_request_lifecycle_keeps_only_request_owned_charges() {
    let ledger = MemoryLedger::new(u64::MAX, 1);
    let admission = Admission::new(ledger.clone());
    let mut admitted = admission.admit(record(0)).unwrap();
    let completion = admitted.take_completion().unwrap();

    // Replay obtains the request through the charged handle. Clones model a
    // later RPC holding the request while the owner settles.
    let retained = admitted.retained_request();
    let rpc_copy = Arc::clone(&retained);
    let request = retained.request_weak();
    let region_id = retained.request().body.as_ref().map(|body| match body {
        Body::Inserts(inserts) => inserts.requests[0].region_id,
        _ => panic!("fixture retains an insert request"),
    });
    assert_eq!(region_id, Some(admitted.record().region_id().as_u64()));

    // Before settlement every charge domain is present, and the request
    // allocation is reachable from both the record and the retained handle.
    assert_eq!(ledger.retained_bytes(), expected_record_bytes(0));
    assert_eq!(ledger.retained_records(), 1);
    assert_eq!(request.strong_count(), 2);

    admitted.settle(FinalSettlement::IssueUnknown);

    // The record-owned overhead, the completion entry and the record slot are
    // released; the request allocation and its request-owned charge survive.
    assert_eq!(
        ledger.retained_bytes(),
        TEST_REQUEST_OVERHEAD + TEST_COMPLETION_OVERHEAD
    );
    assert_eq!(ledger.retained_records(), 1);
    assert_eq!(request.strong_count(), 1);

    // Dropping one clone releases nothing: the last clone still reaches the
    // request allocation the charge covers.
    drop(retained);
    assert_eq!(
        ledger.retained_bytes(),
        TEST_REQUEST_OVERHEAD + TEST_COMPLETION_OVERHEAD
    );
    assert_eq!(request.strong_count(), 1);

    // The last clone destroys the RegionRequest and releases its charge. The
    // completion entry follows its own ownership, independent of the request.
    drop(rpc_copy);
    assert_eq!(request.strong_count(), 0);
    assert_eq!(ledger.retained_bytes(), TEST_COMPLETION_OVERHEAD);
    assert_eq!(ledger.retained_records(), 1);

    // The last completion handle releases the completion entry and record slot.
    drop(completion);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_retained_request_holds_exclusive_estimate_until_last_handle_drop() {
    let exclusive_bytes = 257;
    let ledger = MemoryLedger::new(u64::MAX, 1);
    let admission = Admission::new(ledger.clone());
    let admitted = admission.admit(record(exclusive_bytes)).unwrap();
    let retained = admitted.retained_request();

    // The caller's exclusive estimate includes the retained request
    // allocation, so it is charged with the request handle rather than
    // released with the record. The record-only portion of the estimate stays
    // conservatively charged until the last handle drops.
    admitted.settle(FinalSettlement::Applied);
    assert_eq!(
        ledger.retained_bytes(),
        exclusive_bytes + TEST_REQUEST_OVERHEAD
    );
    assert_eq!(ledger.retained_records(), 0);

    drop(retained);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_handle_drop_keeps_entry_charge_until_record_drop() {
    let ledger = MemoryLedger::new(u64::MAX, 2);
    let admission = Admission::new(ledger.clone());

    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();
    drop(completion);

    // The record still holds the completion entry, so dropping the observer
    // does not release the entry's completion charge.
    assert_eq!(ledger.retained_bytes(), expected_record_bytes(10));
    assert_eq!(ledger.retained_records(), 1);

    admitted.settle(FinalSettlement::Applied);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_shared_completion_handles_charge_and_release_once() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let (entry, first, second) = completion_entry_handles(&ledger);
    // The entry holds the completion charge and the record slot, which the
    // helper represents with a one-byte reservation.
    assert_eq!(ledger.retained_bytes(), TEST_COMPLETION_OVERHEAD + 1);

    drop(first);
    assert_eq!(ledger.retained_bytes(), TEST_COMPLETION_OVERHEAD + 1);
    drop(second);
    // The handles only keep the shared entry alive; the entry still holds both
    // charges.
    assert_eq!(ledger.retained_bytes(), TEST_COMPLETION_OVERHEAD + 1);
    drop(entry);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_exclusive_bytes_and_record_overhead_release_on_settlement() {
    let exclusive_bytes = 257;
    let ledger = MemoryLedger::new(u64::MAX, 1);
    let admission = Admission::new(ledger.clone());

    let mut admitted = admission.admit(record(exclusive_bytes)).unwrap();
    assert_eq!(
        ledger.retained_bytes(),
        expected_record_bytes(exclusive_bytes)
    );
    assert_eq!(ledger.retained_records(), 1);

    let completion = admitted.take_completion().unwrap();
    admitted.settle(FinalSettlement::Applied);
    assert_eq!(ledger.retained_bytes(), TEST_COMPLETION_OVERHEAD);
    assert_eq!(ledger.retained_records(), 1);

    drop(completion);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_settle_releases_charges_with_attached_handle() {
    let ledger = MemoryLedger::new(u64::MAX, 1);
    let admission = Admission::new(ledger.clone());

    let admitted = admission.admit(record(10)).unwrap();
    assert_eq!(ledger.retained_bytes(), expected_record_bytes(10));
    assert_eq!(ledger.retained_records(), 1);

    admitted.settle(FinalSettlement::Applied);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[tokio::test]
async fn test_settle_without_clones_releases_payload_charge_before_publishing_completion() {
    let ledger = MemoryLedger::new(u64::MAX, 1);
    let admission = Admission::new(ledger.clone());
    let mut admitted = admission.admit(record(0)).unwrap();
    let completion = admitted.take_completion().unwrap();

    assert_eq!(ledger.retained_bytes(), expected_record_bytes(0));
    assert_eq!(ledger.retained_records(), 1);

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut wait = Box::pin(completion.wait(deadline));
    let observer = Arc::new(LedgerObservingWaker {
        ledger: ledger.clone(),
        observed: Mutex::new(None),
    });
    let waker = Waker::from(Arc::clone(&observer));
    let mut context = Context::from_waker(&waker);
    assert!(wait.as_mut().poll(&mut context).is_pending());
    assert_eq!(observer.observation(), None);

    admitted.settle(FinalSettlement::Applied);

    // The waker runs synchronously inside settlement, before `settle` returns,
    // so this is the state a notified waiter can observe: no retained-request
    // clone exists, so the admitted handle was the last one and its payload
    // charge is already released, while completion-entry and record-slot
    // accounting remains.
    assert_eq!(observer.observation(), Some((TEST_COMPLETION_OVERHEAD, 1)));
    assert_eq!(ledger.retained_bytes(), TEST_COMPLETION_OVERHEAD);
    assert_eq!(ledger.retained_records(), 1);

    assert_eq!(
        wait.as_mut().poll(&mut context),
        Poll::Ready(CompletionWait::Settled(FinalSettlement::Applied))
    );
    drop(wait);

    // The final observer releases the remaining completion-entry and record-slot charges.
    drop(completion);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[tokio::test]
async fn test_settle_with_retained_clone_publishes_with_request_charge_retained() {
    let ledger = MemoryLedger::new(u64::MAX, 1);
    let admission = Admission::new(ledger.clone());
    let mut admitted = admission.admit(record(0)).unwrap();
    let completion = admitted.take_completion().unwrap();
    let retained = admitted.retained_request();

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut wait = Box::pin(completion.wait(deadline));
    let observer = Arc::new(LedgerObservingWaker {
        ledger: ledger.clone(),
        observed: Mutex::new(None),
    });
    let waker = Waker::from(Arc::clone(&observer));
    let mut context = Context::from_waker(&waker);
    assert!(wait.as_mut().poll(&mut context).is_pending());

    admitted.settle(FinalSettlement::Applied);

    // Record-owned charges are gone, but the external clone still reaches the
    // request allocation, so its charge stays retained when the settlement is
    // published. Publication and the final request-charge release are separate
    // events.
    assert_eq!(
        observer.observation(),
        Some((TEST_REQUEST_OVERHEAD + TEST_COMPLETION_OVERHEAD, 1))
    );
    assert_eq!(
        wait.as_mut().poll(&mut context),
        Poll::Ready(CompletionWait::Settled(FinalSettlement::Applied))
    );
    drop(wait);

    drop(retained);
    assert_eq!(ledger.retained_bytes(), TEST_COMPLETION_OVERHEAD);
    assert_eq!(ledger.retained_records(), 1);

    drop(completion);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_drop_admitted_releases_attached_charges() {
    let ledger = MemoryLedger::new(u64::MAX, 1);
    let admission = Admission::new(ledger.clone());

    let admitted = admission.admit(record(10)).unwrap();
    drop(admitted);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[tokio::test]
async fn test_concurrent_waiters_all_observe_settlement() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger);
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);

    let settle = tokio::spawn(async move { admitted.settle(FinalSettlement::IssueUnknown) });
    let (first, second) = tokio::join!(completion.wait(deadline), completion.wait(deadline),);
    settle.await.unwrap();

    let expected = CompletionWait::Settled(FinalSettlement::IssueUnknown);
    assert_eq!(first, expected);
    assert_eq!(second, expected);
}

#[tokio::test]
async fn test_wait_timeout_does_not_cancel_record() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();

    assert_eq!(
        completion.wait(Instant::now()).await,
        CompletionWait::Timeout
    );
    assert_eq!(ledger.retained_records(), 1);

    admitted.settle(FinalSettlement::Applied);
    assert_eq!(ledger.retained_records(), 1);
    // The earlier timeout did not cancel the record or its completion entry; a
    // later wait with a future completion deadline observes the settlement.
    let later_deadline = Instant::now() + Duration::from_secs(60);
    assert_eq!(
        completion.wait(later_deadline).await,
        CompletionWait::Settled(FinalSettlement::Applied)
    );
    drop(completion);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[tokio::test]
async fn test_completion_deadline_is_independent_of_expired_retry_deadline() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger);
    let init = record_init(
        RecordCharge::Estimated {
            exclusive_bytes: 10,
            shared: Vec::new(),
        },
        Duration::ZERO,
    );
    let mut admitted = admission.admit(Record::new(init).unwrap()).unwrap();
    // A zero retry budget closes the replay window at admission.
    assert!(!admitted.record().is_before_deadline_at(Instant::now()));

    let completion = admitted.take_completion().unwrap();
    let completion_deadline = Instant::now() + Duration::from_secs(60);
    admitted.settle(FinalSettlement::Applied);

    // The expired retry deadline does not invalidate the terminal settlement
    // or bound how long completion observation may wait.
    assert_eq!(
        completion.wait(completion_deadline).await,
        CompletionWait::Settled(FinalSettlement::Applied)
    );
}

#[tokio::test]
async fn test_dropping_registered_wait_future_does_not_cancel_record() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger.clone());
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);

    // Register the waiter before cancelling it: one poll enables the
    // notification and parks the future without observing a settlement.
    let mut wait = Box::pin(completion.wait(deadline));
    let wake_flag = Arc::new(CountingWaker(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&wake_flag));
    let mut context = Context::from_waker(&waker);
    assert!(wait.as_mut().poll(&mut context).is_pending());
    assert!(!wake_flag.0.load(Ordering::SeqCst));

    // Cancelling a registered waiter drops only that wait; it does not settle
    // or cancel the record, and its registration is removed.
    drop(wait);

    admitted.settle(FinalSettlement::Applied);
    // No notification reaches the cancelled waiter, because it deregistered on
    // drop instead of remaining a permanently unresolved waiter.
    assert!(!wake_flag.0.load(Ordering::SeqCst));
    // The record still settles terminally, and a fresh waiter observes it.
    assert_eq!(
        completion.wait(deadline).await,
        CompletionWait::Settled(FinalSettlement::Applied)
    );
    // Only the completion entry, which owns the record slot, remains charged.
    assert_eq!(ledger.retained_bytes(), TEST_COMPLETION_OVERHEAD);
    assert_eq!(ledger.retained_records(), 1);

    drop(completion);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[tokio::test]
async fn test_wait_wakes_from_pending_after_settlement() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let admission = Admission::new(ledger);
    let mut admitted = admission.admit(record(10)).unwrap();
    let completion = admitted.take_completion().unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);

    let mut wait = Box::pin(completion.wait(deadline));
    let wake_flag = Arc::new(CountingWaker(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&wake_flag));
    let mut context = Context::from_waker(&waker);

    assert!(wait.as_mut().poll(&mut context).is_pending());
    assert!(!wake_flag.0.load(Ordering::SeqCst));

    admitted.settle(FinalSettlement::Applied);
    assert!(wake_flag.0.load(Ordering::SeqCst));
    assert_eq!(
        wait.as_mut().poll(&mut context),
        Poll::Ready(CompletionWait::Settled(FinalSettlement::Applied))
    );
}

#[tokio::test]
async fn test_wait_wakes_for_settlement_recorded_before_deadline() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let (entry, completion) = completion_entry_handle(&ledger);
    let deadline = Instant::now() + TEST_WAKE_DEADLINE;

    let mut wait = Box::pin(completion.wait(deadline));
    let wake_flag = Arc::new(CountingWaker(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&wake_flag));
    let mut context = Context::from_waker(&waker);

    // The waiter is registered before `settle` publishes the settlement.
    assert!(wait.as_mut().poll(&mut context).is_pending());
    assert!(!wake_flag.0.load(Ordering::SeqCst));
    entry.settle(FinalSettlement::Applied).unwrap();
    assert!(wake_flag.0.load(Ordering::SeqCst));
    // `settle` samples the instant internally, and this check runs after it
    // returns, so the recorded instant was earlier than the deadline.
    assert!(Instant::now() < deadline);

    // The notified waiter stays unpolled until its deadline timer has fired.
    wait_past_deadline(deadline).await;
    assert_eq!(
        entry.settle(FinalSettlement::IssueUnknown),
        Err(AlreadySettled)
    );
    assert_eq!(
        wait.as_mut().poll(&mut context),
        Poll::Ready(CompletionWait::Settled(FinalSettlement::Applied))
    );
}

#[tokio::test]
async fn test_settlement_published_after_completion_deadline_times_out() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let (entry, completion) = completion_entry_handle(&ledger);
    let deadline = Instant::now();
    entry
        .settle_at(
            FinalSettlement::Applied,
            deadline + Duration::from_millis(1),
        )
        .unwrap();

    assert_eq!(completion.wait(deadline).await, CompletionWait::Timeout);
}

#[tokio::test]
async fn test_wait_uses_recorded_settlement_time_not_observation_time() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let (entry, completion) = completion_entry_handle(&ledger);
    let now = Instant::now();
    let deadline = now + Duration::from_secs(1);

    // The settlement is recorded after the deadline even though the waiter
    // observes it before the deadline: the recorded instant decides.
    entry
        .settle_at(FinalSettlement::Applied, now + Duration::from_secs(2))
        .unwrap();

    assert_eq!(completion.wait(deadline).await, CompletionWait::Timeout);
}

#[tokio::test]
async fn test_wait_times_out_for_applied_settlement_recorded_at_deadline() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let (entry, completion) = completion_entry_handle(&ledger);
    let deadline = Instant::now();
    entry.settle_at(FinalSettlement::Applied, deadline).unwrap();

    // Only settlements recorded strictly before the deadline count.
    assert_eq!(completion.wait(deadline).await, CompletionWait::Timeout);
}

#[tokio::test]
async fn test_concurrent_waiters_agree_on_settlement_recorded_before_deadline() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let (entry, first_handle, second_handle) = completion_entry_handles(&ledger);
    let deadline = Instant::now() + TEST_WAKE_DEADLINE;

    let mut first = Box::pin(first_handle.wait(deadline));
    let mut second = Box::pin(second_handle.wait(deadline));
    let first_flag = Arc::new(CountingWaker(AtomicBool::new(false)));
    let second_flag = Arc::new(CountingWaker(AtomicBool::new(false)));
    let first_waker = Waker::from(Arc::clone(&first_flag));
    let second_waker = Waker::from(Arc::clone(&second_flag));
    let mut first_context = Context::from_waker(&first_waker);
    let mut second_context = Context::from_waker(&second_waker);

    // Both waiters are registered before `settle` publishes the settlement.
    assert!(first.as_mut().poll(&mut first_context).is_pending());
    assert!(second.as_mut().poll(&mut second_context).is_pending());
    assert!(!first_flag.0.load(Ordering::SeqCst));
    assert!(!second_flag.0.load(Ordering::SeqCst));
    entry.settle(FinalSettlement::Applied).unwrap();
    assert!(first_flag.0.load(Ordering::SeqCst));
    assert!(second_flag.0.load(Ordering::SeqCst));
    // `settle` samples the instant internally, and this check runs after it
    // returns, so the recorded instant was earlier than the deadline.
    assert!(Instant::now() < deadline);

    // Both notified waiters stay unpolled until the deadline timer has fired.
    wait_past_deadline(deadline).await;
    assert_eq!(
        entry.settle(FinalSettlement::IssueUnknown),
        Err(AlreadySettled)
    );
    assert_eq!(
        first.as_mut().poll(&mut first_context),
        Poll::Ready(CompletionWait::Settled(FinalSettlement::Applied))
    );
    assert_eq!(
        second.as_mut().poll(&mut second_context),
        Poll::Ready(CompletionWait::Settled(FinalSettlement::Applied))
    );
}

#[tokio::test]
async fn test_wait_returns_applied_settled_before_deadline() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let (entry, completion) = completion_entry_handle(&ledger);
    let deadline = Instant::now();
    entry
        .settle_at(
            FinalSettlement::Applied,
            deadline - Duration::from_millis(1),
        )
        .unwrap();

    assert_eq!(
        completion.wait(deadline).await,
        CompletionWait::Settled(FinalSettlement::Applied)
    );
}

#[tokio::test]
async fn test_wait_returns_settled_outcomes_before_deadline() {
    for settlement in [
        FinalSettlement::IssueUnknown,
        FinalSettlement::StaleTarget,
        FinalSettlement::ObservedFailure,
        FinalSettlement::ReplayNotSent,
    ] {
        let ledger = MemoryLedger::new(u64::MAX, 10);
        let (entry, completion) = completion_entry_handle(&ledger);
        let deadline = Instant::now();
        entry
            .settle_at(settlement, deadline - Duration::from_millis(1))
            .unwrap();

        assert_eq!(
            completion.wait(deadline).await,
            CompletionWait::Settled(settlement)
        );
    }
}

#[tokio::test]
async fn test_wait_times_out_after_deadline_without_settlement() {
    let ledger = MemoryLedger::new(u64::MAX, 10);
    let (_, completion) = completion_entry_handle(&ledger);
    let deadline = Instant::now() - Duration::from_secs(1);

    assert_eq!(completion.wait(deadline).await, CompletionWait::Timeout);
}

#[test]
fn test_concurrent_admission_never_overcommits() {
    // Two records of 100 exclusive bytes fit, and nothing else does.
    let capacity = 2 * expected_record_bytes(100);
    let ledger = MemoryLedger::new(capacity, 8);
    let admission = Admission::new(ledger.clone());
    let barrier = Arc::new(Barrier::new(8));

    let handles = (0..8)
        .map(|_| {
            let admission = admission.clone();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                admission.admit(record(100))
            })
        })
        .collect::<Vec<_>>();

    let mut admitted = Vec::new();
    for handle in handles {
        match handle.join().unwrap() {
            Ok(record) => admitted.push(record),
            Err(reason) => assert_eq!(reason, RejectReason::FullBytes),
        }
    }

    assert_eq!(admitted.len(), 2);
    let mut ids = admitted
        .iter()
        .map(|admitted| {
            admitted
                .record()
                .entry_id()
                .expect("accepted record has an entry id")
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), admitted.len());
    assert_eq!(ledger.retained_bytes(), capacity);
    assert_eq!(ledger.retained_records(), 2);

    drop(admitted);
    assert_eq!(ledger.retained_bytes(), 0);
    assert_eq!(ledger.retained_records(), 0);
}

#[test]
fn test_settlement_priority_table() {
    // Exhaustive truth table over (applied, issue_unknown, stale_target,
    // observed_failure, expected): the precedence contract is what the queue
    // reports when several facts hold at once.
    let cases = [
        (false, false, false, false, FinalSettlement::ReplayNotSent),
        (true, false, false, false, FinalSettlement::Applied),
        (false, true, false, false, FinalSettlement::IssueUnknown),
        (true, true, false, false, FinalSettlement::Applied),
        (false, false, true, false, FinalSettlement::StaleTarget),
        (true, false, true, false, FinalSettlement::Applied),
        (false, true, true, false, FinalSettlement::IssueUnknown),
        (true, true, true, false, FinalSettlement::Applied),
        (false, false, false, true, FinalSettlement::ObservedFailure),
        (true, false, false, true, FinalSettlement::Applied),
        (false, true, false, true, FinalSettlement::IssueUnknown),
        (true, true, false, true, FinalSettlement::Applied),
        (false, false, true, true, FinalSettlement::StaleTarget),
        (true, false, true, true, FinalSettlement::Applied),
        (false, true, true, true, FinalSettlement::IssueUnknown),
        (true, true, true, true, FinalSettlement::Applied),
    ];

    for (applied, issue_unknown, stale_target, observed_failure, expected) in cases {
        let evidence = SettlementEvidence {
            applied,
            issue_unknown,
            stale_target,
            observed_failure,
        };
        assert_eq!(final_settlement(evidence), expected, "{evidence:?}");
    }
}

#[test]
fn test_default_evidence_derives_replay_not_sent() {
    // The default means "no replay submitted and no unresolved submission
    // evidence exists", not an unresolved submission outcome.
    assert_eq!(
        final_settlement(SettlementEvidence::default()),
        FinalSettlement::ReplayNotSent
    );
}
