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
use std::sync::{LazyLock, Mutex};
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

    /// Format outside the registry lock, and only for an attributed execution.
    pub fn record_plan(self, display: impl FnOnce() -> String) {
        if self.0 == 0 {
            return;
        }
        let plan = display();
        let mut registry = REGISTRY.lock().unwrap();
        let Some(meta) = registry.active.get_mut(&self.0) else {
            return;
        };
        // Never label a retry or subquery with another execution's plan.
        if !meta.conflicting {
            match &meta.plan {
                None => meta.plan = Some(plan),
                Some(previous) if *previous != plan => {
                    meta.plan = None;
                    meta.conflicting = true;
                }
                _ => {}
            }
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

// Bound metadata even if the user requests a very long profile. Never recycle
// a key or guess an identity when the budget is exhausted.
const MAX_ENTRIES: usize = 65536;
#[derive(Clone)]
struct Metadata {
    owners: usize,
    query_id: Uuid,
    statement_number: usize,
    plan: Option<String>,
    conflicting: bool,
}
type Statements = HashMap<u64, Metadata>;
#[derive(Default)]
struct Registry {
    next_id: u64,
    active: Statements,
    finished: Option<Statements>,
}
static REGISTRY: LazyLock<Mutex<Registry>> = LazyLock::new(Mutex::default);

/// Keep a statement registered through its result stream, including when it
/// started before the profiler. Neither polling nor SIGPROF touches this map.
pub struct Registration(Token);

impl Registration {
    pub fn new(query_id: Uuid, statement_number: usize) -> Self {
        let mut registry = REGISTRY.lock().unwrap();
        if registry.active.len() >= MAX_ENTRIES {
            return Self(Token(0));
        }
        let Some(id) = registry.next_id.checked_add(1) else {
            return Self(Token(0));
        };
        registry.next_id = id;
        registry.active.insert(
            id,
            Metadata {
                owners: 1,
                query_id,
                statement_number,
                plan: None,
                conflicting: false,
            },
        );
        Self(Token(id))
    }
    /// DataFusion children may outlive the result stream. Capture only a
    /// token in each child; update ownership at spawn/drop, never per poll.
    pub fn inherit() -> Option<Self> {
        let token = Token::current();
        if token.0 == 0 {
            return None;
        }
        REGISTRY.lock().unwrap().active.get_mut(&token.0)?.owners += 1;
        Some(Self(token))
    }

    pub fn token(&self) -> Token {
        self.0
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        let id = self.0.0;
        if id == 0 {
            return;
        }
        let mut registry = REGISTRY.lock().unwrap();
        let meta = registry.active.get_mut(&id).unwrap();
        meta.owners -= 1;
        if meta.owners != 0 {
            return;
        }
        if let Some(labels) = registry.active.remove(&id)
            && let Some(finished) = registry.finished.as_mut()
            && finished.len() < MAX_ENTRIES
        {
            finished.insert(id, labels);
        }
    }
}

#[cfg(unix)]
pub(crate) mod capture {
    use super::*;

    /// One owner, matching the process-wide profiler guard. Cancellation must also
    /// discard finished statements; there is no global query history.
    pub(crate) struct Capture;
    impl Capture {
        pub(crate) fn begin() -> pprof::Result<Self> {
            let mut registry = REGISTRY.lock().unwrap();
            if registry.finished.is_some() {
                return Err(pprof::Error::Running);
            }
            registry.finished = Some(HashMap::new());
            Ok(Self)
        }
        pub(crate) fn resolve(&self, report: &mut pprof::Report) {
            let sampled: std::collections::HashSet<_> = report
                .data
                .keys()
                .map(|k| k.sample_context)
                .filter(|id| *id != 0)
                .collect();
            let mut registry = REGISTRY.lock().unwrap();
            let mut finished = std::mem::take(registry.finished.as_mut().unwrap());
            for id in &sampled {
                if let Some(active) = registry.active.get(id) {
                    finished.insert(*id, active.clone());
                }
            }
            drop(registry);
            let labels = sampled
                .into_iter()
                .filter_map(|id| {
                    let meta = finished.remove(&id)?;
                    let mut fields = vec![("query_id", meta.query_id.to_string())];
                    if meta.statement_number != 0 {
                        fields.push(("statement_number", meta.statement_number.to_string()));
                    }
                    if let Some(plan) = meta.plan {
                        fields.push(("physical_plan", plan));
                    }
                    Some((id, fields))
                })
                .collect();
            report.context_labels = Some(labels);
        }
    }
    impl Drop for Capture {
        fn drop(&mut self) {
            let _finished = REGISTRY.lock().unwrap().finished.take();
        }
    }

    #[test]
    fn child_outlives_parent_and_cancelled_capture_releases_metadata() {
        let parent = Registration::new(Default::default(), 1);
        let token = parent.token();
        let child = token.enter(Registration::inherit).unwrap();
        drop(parent);
        let capture = Capture::begin().unwrap();
        assert!(REGISTRY.lock().unwrap().active.contains_key(&token.0));
        drop(child);
        assert!(
            REGISTRY
                .lock()
                .unwrap()
                .finished
                .as_ref()
                .unwrap()
                .contains_key(&token.0)
        );
        assert!(matches!(Capture::begin(), Err(pprof::Error::Running)));
        drop(capture);
        assert!(REGISTRY.lock().unwrap().finished.is_none());
        assert!(token.enter(Registration::inherit).is_none());

        // No history from the cancelled capture. Both statements below share
        // one request ID but only one has completed at report time.
        let query_id = Uuid::default();
        let first = Registration::new(query_id, 1);
        let first_id = first.token();
        let capture = Capture::begin().unwrap();
        first_id.record_plan(|| "EmptyExec".into());
        drop(first);
        let second = Registration::new(query_id, 2);
        let mut report = pprof::Report {
            data: [token, first_id, second.token()]
                .into_iter()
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
        };
        capture.resolve(&mut report);
        drop(capture);
        let labels = report.context_labels.unwrap();
        assert!(!labels.contains_key(&token.0));
        assert_eq!(
            labels[&first_id.0],
            vec![
                ("query_id", query_id.to_string()),
                ("statement_number", "1".to_string()),
                ("physical_plan", "EmptyExec".to_string())
            ]
        );
        assert_eq!(
            labels[&second.token().0],
            vec![
                ("query_id", query_id.to_string()),
                ("statement_number", "2".to_string())
            ]
        );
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
    fn conflicting_plans_do_not_mislabel_the_statement() {
        Token(0).record_plan(|| panic!("unbound plans must not be formatted"));
        let first = Registration::new(Default::default(), 1);
        let region = Registration::new(Default::default(), 1);
        let plan = |r: &Registration| REGISTRY.lock().unwrap().active[&r.token().0].plan.clone();
        first.token().enter(|| {
            Token::current().record_plan(|| "MergeScanExec".into());
            region
                .token()
                .enter(|| Token::current().record_plan(|| "SeqScan".into()));
            Token::current().record_plan(|| "MergeScanExec".into());
        });
        assert_eq!(plan(&first).as_deref(), Some("MergeScanExec"));
        assert_eq!(plan(&region).as_deref(), Some("SeqScan"));
        first.token().record_plan(|| "EmptyExec".into());
        first.token().record_plan(|| "MergeScanExec".into());
        assert_eq!(plan(&first), None);
    }
}
