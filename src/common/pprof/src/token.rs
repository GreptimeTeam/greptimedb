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
use std::sync::atomic::{AtomicU64, Ordering};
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
        let capturing = registry.finished.is_some();
        let Some(meta) = registry.active.get_mut(&self.0) else {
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
            display: Arc::new(move || weak.upgrade().map(|p| display(&p))),
            snapshot: None,
        };
        let pending = capturing.then(|| lazy.prepare());
        meta.plan = Some(lazy);
        drop(registry);
        if let Some((format, snapshot)) = pending {
            snapshot.get_or_init(|| format());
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

type Formatter = Arc<dyn Fn() -> Option<String> + Send + Sync>;
type Snapshot = Arc<OnceLock<Option<String>>>;

struct Plan {
    address: usize,
    display: Formatter,
    snapshot: Option<Snapshot>,
}

impl Plan {
    // Each capture gets a new cell. A late formatter cannot write into a
    // later window, nor does it need to re-enter the registry.
    fn prepare(&mut self) -> (Formatter, Snapshot) {
        let snapshot = Snapshot::default();
        self.snapshot = Some(snapshot.clone());
        (self.display.clone(), snapshot)
    }
}

#[cfg_attr(not(all(unix, feature = "pprof")), allow(dead_code))]
struct Metadata {
    query_id: Uuid,
    statement_number: usize,
    plan: Option<Plan>,
    conflicting: bool,
}
type Statements = HashMap<u64, Metadata>;

// Tokens encode a generation and a slot. Only the first and last owner
// touch a shard for lifecycle management. Its children share one atomic, not a registry lock.
const SHARDS: usize = 64;
const MAX_ENTRIES: usize = 1 << 16;
const PER_SHARD: usize = MAX_ENTRIES / SHARDS;
const COUNT_BITS: u32 = 24;
const COUNT_MASK: u64 = (1 << COUNT_BITS) - 1;

#[derive(Default)]
struct Registry {
    allocated: usize,
    free: Vec<usize>,
    active: Statements,
    finished: Option<Statements>,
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
    fn registry(self) -> std::sync::MutexGuard<'static, Registry> {
        REGISTRY[self.slot() / PER_SHARD].0.lock().unwrap()
    }
}

#[cfg(test)]
static TEST_REGISTRY: Mutex<()> = Mutex::new(());

pub struct Registration(Token);

impl Registration {
    pub fn new(query_id: Uuid, statement_number: usize) -> Self {
        // Spread requests from one thread across shards too: their children
        // may be running on different workers and outlive the submitter.
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        thread_local! {
            static CURSOR: std::cell::Cell<usize> = std::cell::Cell::new(NEXT.fetch_add(1, Ordering::Relaxed));
        }
        let start =
            CURSOR.with(|cursor| cursor.replace(cursor.get().wrapping_add(1) % SHARDS) % SHARDS);
        for offset in 0..SHARDS {
            let shard = (start + offset) % SHARDS;
            let mut registry = REGISTRY[shard].0.lock().unwrap();
            let slot = if let Some(slot) = registry.free.pop() {
                slot
            } else if registry.allocated < PER_SHARD {
                let slot = shard * PER_SHARD + registry.allocated;
                registry.allocated += 1;
                slot
            } else {
                continue;
            };
            let generation = (OWNERS[slot].load(Ordering::Relaxed) >> COUNT_BITS) + 1;
            let id = generation * MAX_ENTRIES as u64 + slot as u64;
            registry.active.insert(
                id,
                Metadata {
                    query_id,
                    statement_number,
                    plan: None,
                    conflicting: false,
                },
            );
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
        if let Some(labels) = registry.active.remove(&token.0)
            && let Some(finished) = registry.finished.as_mut()
            && finished.len() < PER_SHARD
        {
            finished.insert(token.0, labels);
        }
    }
}

#[cfg(all(unix, feature = "pprof"))]
pub(crate) mod capture {
    use super::*;
    use std::sync::atomic::AtomicBool;

    static CAPTURING: AtomicBool = AtomicBool::new(false);
    pub(crate) struct Capture(());
    impl Capture {
        pub(crate) fn begin() -> pprof::Result<Self> {
            if CAPTURING.swap(true, Ordering::Acquire) {
                return Err(pprof::Error::Running);
            }
            let guard = Self(());
            // Finish installing all windows before starting the sampler.
            for shard in REGISTRY.iter() {
                let pending = {
                    let mut registry = shard.0.lock().unwrap();
                    registry.finished = Some(HashMap::new());
                    registry
                        .active
                        .values_mut()
                        .filter_map(|meta| meta.plan.as_mut().map(Plan::prepare))
                        .collect::<Vec<_>>()
                };
                for (format, snapshot) in pending {
                    snapshot.get_or_init(|| format());
                }
            }
            // No samples exist yet. A busy shard may have filled its entire
            // retention budget while other shards were formatting plans.
            for shard in REGISTRY.iter() {
                let expired = shard.0.lock().unwrap().finished.replace(HashMap::new());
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
                            .get(&id)
                            .or_else(|| registry.finished.as_ref()?.get(&id))?;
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
                        fields.push(("physical_plan", plan.clone()));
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
                let finished = registry.finished.take();
                for plan in registry.active.values_mut().filter_map(|m| m.plan.as_mut()) {
                    plan.snapshot = None;
                }
                drop(registry);
                drop(finished);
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
        let replacement = (0..SHARDS)
            .map(|_| Registration::new(Uuid::default(), 2))
            .find(|r| r.token().slot() == old.slot())
            .unwrap();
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
                        assert!(token.registry().active.contains_key(&token.0));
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
                assert!(!token.registry().active.contains_key(&token.0));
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
