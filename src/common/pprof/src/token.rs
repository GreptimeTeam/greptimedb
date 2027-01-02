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

//! Per-thread execution token observed by SIGPROF. Zero means unbound.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use uuid::Uuid;

thread_local! {
    // SIGPROF can interrupt a store. It reads only the token, not any data
    // published through it, so no acquire/release ordering is needed.
    static CURRENT: AtomicU64 = const { AtomicU64::new(0) };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Token(pub u64);

impl Token {
    #[inline]
    pub fn current() -> Self {
        CURRENT
            .try_with(|slot| Self(slot.load(Ordering::Relaxed)))
            .unwrap_or(Self(0))
    }

    /// Keep only a weak reference between captures. A second distinct plan
    /// makes this execution ambiguous, even if the earlier plan has expired.
    pub fn record_plan<T: ?Sized + Send + Sync + 'static>(
        self,
        plan: &Arc<T>,
        display: fn(&T) -> String,
    ) {
        if self.0 == 0 {
            return;
        }
        let mut registry = self.registry();
        let budget = registry.window.as_ref().map(|w| w.plan_budget.clone());
        let Some(meta) = registry
            .active
            .get_mut(self.index())
            .and_then(Option::as_mut)
            .filter(|m| m.token == self)
        else {
            return;
        };
        // The weak reference keeps the allocation address unique, but not its contents.
        let address = Arc::as_ptr(plan).cast::<()>() as usize;
        if let Some(previous) = &meta.plan {
            if previous.address != address {
                meta.plan = None;
                meta.conflicting = true;
            }
            return;
        }
        if meta.conflicting {
            return;
        }
        let weak = Arc::downgrade(plan);
        let mut lazy = Plan {
            address,
            display: Box::new(move || weak.upgrade().map(|p| display(&p))),
            snapshot: None,
        };
        let pending = budget.map(|budget| lazy.prepare(budget));
        meta.plan = Some(lazy);
        drop(registry);
        if let Some(pending) = pending {
            pending.run();
        }
    }

    #[inline]
    fn set(self) {
        CURRENT.with(|slot| slot.store(self.0, Ordering::Relaxed));
    }

    #[inline]
    pub fn enter<T>(self, f: impl FnOnce() -> T) -> T {
        struct Restore(Token);
        impl Drop for Restore {
            #[inline]
            fn drop(&mut self) {
                self.0.set();
            }
        }
        let _restore = Restore(Self::current());
        self.set();
        f()
    }
}

// Clone the weak plan handle only when starting a capture.
trait FormatPlan: Fn() -> Option<String> + Send + Sync {
    fn clone_box(&self) -> Box<dyn FormatPlan>;
}

impl<F: Fn() -> Option<String> + Clone + Send + Sync + 'static> FormatPlan for F {
    fn clone_box(&self) -> Box<dyn FormatPlan> {
        Box::new(self.clone())
    }
}

type Formatter = Box<dyn FormatPlan>;
type Snapshot = Arc<OnceLock<Option<Box<str>>>>;

// A formatter can outlive its capture. Keep the budget with the same window
// as the snapshot rather than charging a later capture through a global counter.
struct PendingPlan {
    format: Formatter,
    snapshot: Snapshot,
    budget: Arc<AtomicUsize>,
}

impl PendingPlan {
    fn run(self) {
        self.snapshot.get_or_init(|| {
            if self.budget.load(Ordering::Relaxed) == 0 {
                return None;
            }
            let text = (self.format)()?;
            self.budget
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(text.len())
                })
                .ok()?;
            Some(text.into_boxed_str())
        });
    }
}

struct Plan {
    address: usize,
    display: Formatter,
    snapshot: Option<Snapshot>,
}

impl Plan {
    // Each capture gets a new cell. A late formatter cannot write into a
    // later window, nor does it need to re-enter the registry.
    fn prepare(&mut self, budget: Arc<AtomicUsize>) -> PendingPlan {
        let snapshot = Snapshot::default();
        self.snapshot = Some(snapshot.clone());
        PendingPlan {
            format: self.display.clone_box(),
            snapshot,
            budget,
        }
    }
}

#[cfg_attr(not(all(unix, feature = "pprof")), allow(dead_code))]
struct Metadata {
    token: Token,
    query_id: Uuid,
    statement_number: usize,
    plan: Option<Plan>,
    conflicting: bool,
}
struct Window {
    finished: HashMap<u64, Metadata>,
    plan_budget: Arc<AtomicUsize>,
}

// Tokens encode a generation and a slot. Only the first and last owner
// touch a shard for lifecycle management. Its children share one atomic, not a registry lock.
const SHARDS: usize = 64;
// Reuse hot metadata for a short burst, then spread long-lived executions
// and completed samples across the per-shard budgets.
const SHARD_BATCH: usize = 32;
static CAPTURING: AtomicBool = AtomicBool::new(false);
const MAX_ENTRIES: usize = 1 << 16;
const PER_SHARD: usize = MAX_ENTRIES / SHARDS;
const COUNT_BITS: u32 = 24;
const COUNT_MASK: u64 = (1 << COUNT_BITS) - 1;

#[derive(Default)]
struct Registry {
    free: Vec<usize>,
    active: Vec<Option<Metadata>>,
    window: Option<Window>,
}

#[repr(align(64))]
struct Shard(Mutex<Registry>);
static REGISTRY: LazyLock<[Shard; SHARDS]> =
    LazyLock::new(|| std::array::from_fn(|_| Shard(Mutex::default())));
// Each word packs the slot generation (high 40 bits) and owner count (low 24).
// Registration publishes both together; zero owners means the slot is closed.
static OWNERS: [AtomicU64; MAX_ENTRIES] = [const { AtomicU64::new(0) }; MAX_ENTRIES];

impl Token {
    fn slot(self) -> usize {
        self.0 as usize % MAX_ENTRIES
    }
    fn index(self) -> usize {
        self.slot() % PER_SHARD
    }
    fn registry(self) -> std::sync::MutexGuard<'static, Registry> {
        REGISTRY[self.slot() / PER_SHARD].0.lock().unwrap()
    }
}

#[cfg(test)]
static TEST_REGISTRY: Mutex<()> = Mutex::new(());

#[cfg(test)]
fn reuse_slot(old: Token) -> Registration {
    (0..SHARDS * SHARD_BATCH)
        .map(|_| Registration::new(Uuid::default(), 2))
        .find(|r| r.token().slot() == old.slot())
        .unwrap()
}

pub struct Registration(Token);

impl Registration {
    pub fn new(query_id: Uuid, statement_number: usize) -> Self {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        thread_local! {
            static CURSOR: std::cell::Cell<usize> = std::cell::Cell::new(
                NEXT.fetch_add(1, Ordering::Relaxed).wrapping_mul(SHARD_BATCH + 1)
            );
        }
        let cursor = CURSOR.with(|cursor| cursor.replace(cursor.get().wrapping_add(1)));
        // During capture, distribute even short bursts across retention budgets.
        let start = if CAPTURING.load(Ordering::Relaxed) {
            cursor
        } else {
            cursor / SHARD_BATCH
        } % SHARDS;
        for offset in 0..SHARDS {
            let shard = (start + offset) % SHARDS;
            let mut registry = REGISTRY[shard].0.lock().unwrap();
            let slot = if let Some(slot) = registry.free.pop() {
                slot
            } else if registry.active.len() < PER_SHARD {
                let slot = shard * PER_SHARD + registry.active.len();
                registry.active.push(None);
                slot
            } else {
                continue;
            };
            let generation = (OWNERS[slot].load(Ordering::Relaxed) >> COUNT_BITS) + 1;
            let id = generation * MAX_ENTRIES as u64 + slot as u64;
            registry.active[Token(id).index()] = Some(Metadata {
                token: Token(id),
                query_id,
                statement_number,
                plan: None,
                conflicting: false,
            });
            OWNERS[slot].store((generation << COUNT_BITS) | 1, Ordering::Release);
            return Self(Token(id));
        }
        Self(Token(0))
    }

    pub fn inherit() -> Option<Self> {
        let token = Token::current();
        if token.0 == 0 {
            return None;
        }
        let generation = token.0 / MAX_ENTRIES as u64;
        // Match generation and increment the live count in one operation. A
        // stale token must never revive a released slot or join its successor.
        OWNERS[token.slot()]
            .try_update(Ordering::Acquire, Ordering::Relaxed, |state| {
                let count = state & COUNT_MASK;
                (state >> COUNT_BITS == generation && count != 0 && count < COUNT_MASK)
                    .then(|| state + 1)
            })
            .ok()?;
        Some(Self(token))
    }

    pub fn token(&self) -> Token {
        self.0
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        let token = self.0;
        if token.0 == 0 {
            return;
        }
        let slot = token.slot();
        let previous = OWNERS[slot].fetch_sub(1, Ordering::AcqRel);
        if previous & COUNT_MASK != 1 {
            return;
        }
        let mut registry = token.registry();
        // Retire rather than wrap a slot's generation.
        if previous >> COUNT_BITS < u64::MAX >> COUNT_BITS {
            registry.free.push(slot);
        }
        if let Some(labels) = registry.active[token.index()].take()
            && let Some(window) = registry.window.as_mut()
            && window.finished.len() < PER_SHARD
        {
            window.finished.insert(token.0, labels);
        }
    }
}

#[cfg(all(unix, feature = "pprof"))]
pub(crate) mod capture {
    use super::*;

    pub(crate) struct Capture(());
    impl Capture {
        pub(crate) fn begin() -> pprof::Result<Self> {
            Self::with_plan_budget(64 * 1024 * 1024)
        }

        fn with_plan_budget(bytes: usize) -> pprof::Result<Self> {
            if CAPTURING.swap(true, Ordering::Acquire) {
                return Err(pprof::Error::Running);
            }
            let guard = Self(());
            let budget = Arc::new(AtomicUsize::new(bytes));
            // Finish installing all windows before starting the sampler.
            for shard in REGISTRY.iter() {
                let pending = {
                    let mut registry = shard.0.lock().unwrap();
                    registry.window = Some(Window {
                        finished: HashMap::new(),
                        plan_budget: budget.clone(),
                    });
                    registry
                        .active
                        .iter_mut()
                        .flatten()
                        .filter_map(|meta| {
                            meta.plan.as_mut().map(|plan| plan.prepare(budget.clone()))
                        })
                        .collect::<Vec<_>>()
                };
                for plan in pending {
                    plan.run();
                }
            }
            // No samples exist yet. A busy shard may have filled its entire
            // retention budget while other shards were formatting plans.
            for shard in REGISTRY.iter() {
                let expired =
                    std::mem::take(&mut shard.0.lock().unwrap().window.as_mut().unwrap().finished);
                drop(expired);
            }
            Ok(guard)
        }

        pub(crate) fn resolve(&self, report: &mut pprof::Report) {
            let sampled: std::collections::HashSet<_> = report
                .data
                .keys()
                .map(|k| k.sample_context)
                .filter(|id| *id != 0)
                .collect();
            let labels = sampled
                .into_iter()
                .filter_map(|id| {
                    let (query_id, number, snapshot) = {
                        let registry = Token(id).registry();
                        let meta = registry
                            .active
                            .get(Token(id).index())
                            .and_then(Option::as_ref)
                            .filter(|m| m.token.0 == id)
                            .or_else(|| registry.window.as_ref()?.finished.get(&id))?;
                        (
                            meta.query_id,
                            meta.statement_number,
                            meta.plan.as_ref().and_then(|p| p.snapshot.clone()),
                        )
                    };
                    let mut fields = vec![("query_id", query_id.to_string())];
                    if number != 0 {
                        fields.push(("statement_number", number.to_string()));
                    }
                    if let Some(plan) = snapshot
                        .as_ref()
                        .and_then(|s| s.get())
                        .and_then(Option::as_ref)
                    {
                        fields.push(("physical_plan", plan.to_string()));
                    }
                    Some((id, fields))
                })
                .collect();
            report.context_labels = Some(labels);
        }
    }
    impl Drop for Capture {
        fn drop(&mut self) {
            for shard in REGISTRY.iter() {
                let mut registry = shard.0.lock().unwrap();
                let window = registry.window.take();
                for plan in registry
                    .active
                    .iter_mut()
                    .flatten()
                    .filter_map(|m| m.plan.as_mut())
                {
                    plan.snapshot = None;
                }
                drop(registry);
                drop(window);
            }
            CAPTURING.store(false, Ordering::Release);
        }
    }

    #[cfg(test)]
    fn sample_report(ids: &[Token]) -> pprof::Report {
        pprof::Report {
            data: ids
                .iter()
                .map(|id| {
                    (
                        pprof::Frames {
                            frames: vec![],
                            thread_name: "worker".into(),
                            thread_id: 1,
                            sample_timestamp: std::time::SystemTime::UNIX_EPOCH,
                            sample_context: id.0,
                        },
                        1,
                    )
                })
                .collect(),
            timing: Default::default(),
            sample_label: Some("query_id"),
            context_labels: None,
        }
    }

    #[cfg(test)]
    fn physical_plan(report: &pprof::Report, token: Token) -> Option<String> {
        report
            .context_labels
            .as_ref()?
            .get(&token.0)?
            .iter()
            .find_map(|(key, value)| (*key == "physical_plan").then(|| value.clone()))
    }

    #[test]
    fn plan_budget_is_shared_by_active_and_finished_across_shards() {
        let _test = TEST_REGISTRY.lock().unwrap();
        let active = Registration::new(Uuid::default(), 1);
        let plan = Arc::new(123);
        active.token().record_plan(&plan, ToString::to_string);
        let capture = Capture::with_plan_budget(4).unwrap();
        let finished = Registration::new(Uuid::default(), 2);
        let token = finished.token();
        token.record_plan(&plan, ToString::to_string);
        drop(finished);
        let mut report = sample_report(&[active.token(), token]);
        capture.resolve(&mut report);
        assert_eq!(
            physical_plan(&report, active.token()).as_deref(),
            Some("123")
        );
        assert_eq!(physical_plan(&report, token), None);
        let fields = &report.context_labels.unwrap()[&token.0];
        assert_eq!(fields[0], ("query_id", Uuid::default().to_string()));
        assert_eq!(fields[1], ("statement_number", "2".into()));
    }

    #[test]
    fn capture_spreads_short_bursts_across_shards() {
        let _test = TEST_REGISTRY.lock().unwrap();
        let _capture = Capture::begin().unwrap();
        let shards: std::collections::HashSet<_> = (0..SHARDS)
            .map(|_| Registration::new(Uuid::default(), 1).token().slot() / PER_SHARD)
            .collect();
        assert_eq!(shards.len(), SHARDS);
    }

    #[test]
    fn recycled_slot_keeps_finished_and_active_labels_separate() {
        let _test = TEST_REGISTRY.lock().unwrap();
        let capture = Capture::begin().unwrap();
        let old = Registration::new(Uuid::default(), 1).token();
        let replacement = reuse_slot(old);
        let new = replacement.token();
        old.record_plan(&Arc::new(1), ToString::to_string);
        new.record_plan(&Arc::new(2), ToString::to_string);
        let mut report = sample_report(&[old, new]);
        capture.resolve(&mut report);
        assert_eq!(physical_plan(&report, old), None);
        assert_eq!(physical_plan(&report, new).as_deref(), Some("2"));
        let labels = report.context_labels.unwrap();
        assert_eq!(labels[&old.0][1].1, "1");
        assert_eq!(labels[&new.0][1].1, "2");
    }

    #[test]
    fn capture_keeps_only_its_own_snapshots() {
        let _test = TEST_REGISTRY.lock().unwrap();
        let parent = Registration::new(Default::default(), 1);
        let token = parent.token();
        let child = token.enter(Registration::inherit).unwrap();
        drop(parent);
        let plan = Arc::new(AtomicU64::new(0));
        token.record_plan(&plan, |p| p.fetch_add(1, Ordering::Relaxed).to_string());
        assert_eq!(Arc::strong_count(&plan), 1);
        assert_eq!(plan.load(Ordering::Relaxed), 0);
        let cancelled = Capture::begin().unwrap();
        assert!(matches!(Capture::begin(), Err(pprof::Error::Running)));
        drop(cancelled);
        let capture = Capture::begin().unwrap();
        let weak = Arc::downgrade(&plan);
        drop(plan);
        assert!(weak.upgrade().is_none());
        drop(child);
        let second = Registration::new(Default::default(), 2);
        let live = Arc::new(42);
        second.token().record_plan(&live, ToString::to_string);
        let conflict = Registration::new(Default::default(), 3);
        conflict.token().record_plan(&live, ToString::to_string);
        conflict
            .token()
            .record_plan(&Arc::new(43), ToString::to_string);
        let mut report = sample_report(&[token, second.token(), conflict.token()]);
        capture.resolve(&mut report);
        assert_eq!(physical_plan(&report, token).as_deref(), Some("1"));
        assert_eq!(
            physical_plan(&report, second.token()).as_deref(),
            Some("42")
        );
        assert_eq!(physical_plan(&report, conflict.token()), None);
        let labels = report.context_labels.unwrap();
        assert_eq!(
            labels[&token.0][0],
            ("query_id", Uuid::default().to_string())
        );
        assert_eq!(
            labels[&second.token().0][1],
            ("statement_number", "2".into())
        );
        drop(capture);
        let next = Capture::begin().unwrap();
        let mut report = sample_report(&[token]);
        next.resolve(&mut report);
        assert!(report.context_labels.unwrap().is_empty());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_is_thread_local() {
        Token(7).enter(|| {
            std::thread::spawn(|| {
                assert_eq!(Token::current(), Token(0));
                Token(9).enter(|| assert_eq!(Token::current(), Token(9)));
                assert_eq!(Token::current(), Token(0));
            })
            .join()
            .unwrap();
            assert_eq!(Token::current(), Token(7));
        });
        assert_eq!(Token::current(), Token(0));
    }

    #[test]
    fn stale_token_cannot_inherit_reused_slot() {
        let _test = TEST_REGISTRY.lock().unwrap();
        let old = Registration::new(Uuid::default(), 1).token();
        // Register until the same slot is reused. Keep this test isolated
        // from concurrent registrations in the other tests.
        let replacement = reuse_slot(old);
        assert_ne!(old, replacement.token());
        assert!(old.enter(Registration::inherit).is_none());
        assert_eq!(
            replacement
                .token()
                .enter(Registration::inherit)
                .unwrap()
                .token(),
            replacement.token()
        );
    }

    #[test]
    fn last_release_races_with_inheritance() {
        let _test = TEST_REGISTRY.lock().unwrap();
        let barrier = std::sync::Barrier::new(2);
        let (tx, rx) = std::sync::mpsc::sync_channel::<Token>(0);
        std::thread::scope(|scope| {
            let gate = &barrier;
            scope.spawn(move || {
                for token in rx {
                    gate.wait();
                    if let Some(child) = token.enter(Registration::inherit) {
                        assert_eq!(child.token(), token);
                        assert!(token.registry().active[token.index()].is_some());
                    }
                    gate.wait();
                }
            });
            for _ in 0..SHARDS * 4 {
                let parent = Registration::new(Uuid::default(), 1);
                let token = parent.token();
                tx.send(token).unwrap();
                barrier.wait();
                drop(parent);
                barrier.wait();
                assert!(!token.registry().active[token.index()].is_some());
                assert!(token.enter(Registration::inherit).is_none());
            }
            drop(tx);
        });
    }

    #[test]
    fn children_need_no_metadata_lock() {
        let _test = TEST_REGISTRY.lock().unwrap();
        let parent = Registration::new(Uuid::default(), 1);
        let token = parent.token();
        let children = std::thread::scope(|scope| {
            let _lock = token.registry();
            let tasks: Vec<_> = (0..4)
                .map(|_| scope.spawn(|| token.enter(Registration::inherit).unwrap()))
                .collect();
            tasks
                .into_iter()
                .map(|t| t.join().unwrap())
                .collect::<Vec<_>>()
        });
        drop(parent);
        assert!(token.enter(Registration::inherit).is_some());
        drop(children);
        assert!(token.enter(Registration::inherit).is_none());
    }
}
