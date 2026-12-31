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

//! Object-store Authority with one writer per node and monotonic local leases.

#[cfg(test)]
mod tests;
mod writer;

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use chrono::Utc;
use common_error::ext::ErrorExt;
use snafu::OptionExt;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

use crate::election::object_store::authority::writer::{Request, Resignation, Writer};
use crate::election::object_store::{AuthorityHead, AuthorityState, HeadStore, NodeIdentity};
use crate::error::{self, Error, Result};

const LEASE: Duration = Duration::from_secs(10);
const RENEW_INTERVAL: Duration = Duration::from_secs(5);
const CLOCK_GUARD: Duration = Duration::from_secs(2);
const GET_TIMEOUT: Duration = Duration::from_millis(500);
const QUEUE_CAPACITY: usize = 32;

/// A token authorizes mutations only in its original local term.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FencingToken {
    epoch: u64,
}

impl FencingToken {
    /// The logical epoch won by the takeover.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
}

/// Result of one takeover attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TakeoverOutcome {
    /// The Head PUT applied and the node can lead in this term.
    Acquired(FencingToken),
    /// The Head PUT applied after local eligibility was lost.
    AppliedButInactive,
    /// The observed Head still has a live owner.
    NotEligible,
}

/// Carries ownership across the oneshot until the caller receives the result.
struct TakeoverReply {
    outcome: TakeoverOutcome,
    inner: Option<Arc<Inner>>,
}

impl TakeoverReply {
    fn new(outcome: TakeoverOutcome, inner: &Arc<Inner>) -> Self {
        Self {
            outcome,
            inner: matches!(outcome, TakeoverOutcome::Acquired(_)).then(|| inner.clone()),
        }
    }

    fn receive(mut self) -> TakeoverOutcome {
        self.inner.take();
        self.outcome
    }
}

impl Drop for TakeoverReply {
    fn drop(&mut self) {
        if let (Some(inner), TakeoverOutcome::Acquired(token)) = (&self.inner, self.outcome) {
            inner.retire_leader(token.epoch());
        }
    }
}

/// The local lifecycle of the Authority writer.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum AuthorityStatus {
    /// Has no active local term and can attempt takeover.
    #[default]
    Follower,
    /// Holds a local term that can admit writes before its deadline.
    Leader { epoch: u64, deadline: Instant },
    /// Stops admitting new writes for the term while resignation is resolved.
    Resigning { epoch: u64, deadline: Instant },
    /// The official Head is missing or has conflicting history and requires operator recovery.
    RecoveryRequired,
    /// Rejects new operations after shutdown begins.
    Closed,
}

impl AuthorityStatus {
    fn term(self) -> Option<(u64, Instant)> {
        match self {
            Self::Leader { epoch, deadline } | Self::Resigning { epoch, deadline } => {
                Some((epoch, deadline))
            }
            _ => None,
        }
    }
}

/// Additional condition on the Head for a fenced mutation.
#[derive(Debug, Default, Clone, Copy)]
pub enum AuthorityPrecondition {
    /// Accepts any current Head write sequence.
    #[default]
    Any,
    /// Requires an exact match with the current Head write sequence.
    WriteSeq(u64),
}

impl AuthorityPrecondition {
    fn check(self, head: &AuthorityHead) -> Result<()> {
        let actual = head.write_seq();
        if let Self::WriteSeq(expected) = self
            && actual != expected
        {
            return error::AuthorityWriteSeqMismatchSnafu { expected, actual }.fail();
        }
        Ok(())
    }
}

/// Fenced Head updates supported by Head v1.
#[derive(Debug, Clone, Copy)]
pub enum AuthorityMutation {
    /// Renews the current lease while preserving the owner and epoch.
    Renew,
    /// Clears the current owner while preserving the epoch.
    Resign,
}

/// Current Head owner verified within the conservative routing window.
#[derive(Debug)]
pub(crate) struct ActiveLeader {
    pub(crate) owner: NodeIdentity,
    pub(crate) epoch: u64,
}

/// Node-local Authority. Share one instance and its writer across callers.
pub struct Authority {
    inner: Arc<Inner>,
    request_tx: mpsc::Sender<Request>,
    writer_task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl Authority {
    /// Starts the writer with the process identity generated once at startup.
    pub fn new(store: Arc<HeadStore>, identity: NodeIdentity) -> Self {
        Self::start(
            store,
            identity,
            utc_now_ns,
            QUEUE_CAPACITY,
            common_runtime::spawn_global,
        )
    }

    #[cfg(test)]
    pub(crate) fn new_for_election_test(
        store: Arc<HeadStore>,
        identity: NodeIdentity,
        wall_now_ns: impl Fn() -> i128 + Send + Sync + 'static,
    ) -> Self {
        Self::start(store, identity, wall_now_ns, QUEUE_CAPACITY, tokio::spawn)
    }

    fn start(
        store: Arc<HeadStore>,
        identity: NodeIdentity,
        wall_now_ns: impl Fn() -> i128 + Send + Sync + 'static,
        capacity: usize,
        spawn: impl FnOnce(Pin<Box<dyn Future<Output = ()> + Send>>) -> JoinHandle<()>,
    ) -> Self {
        let (status_tx, _) = watch::channel(AuthorityStatus::Follower);
        let inner = Arc::new(Inner {
            store,
            identity,
            wall_now_ns: Box::new(wall_now_ns),
            control: Mutex::default(),
            status_tx,
        });
        let (request_tx, request_rx) = mpsc::channel(capacity);
        let writer_task = spawn(Box::pin(Writer::new(inner.clone(), request_rx).run()));
        Self {
            inner,
            request_tx,
            writer_task: tokio::sync::Mutex::new(Some(writer_task)),
        }
    }

    /// Reads a coherent Head and its complete metadata in a single storage operation.
    pub async fn head(&self) -> Result<AuthorityState> {
        self.inner.read(Admission::Read, None).await
    }

    /// Returns the local state, accounting for any elapsed monotonic deadline.
    pub fn status(&self) -> AuthorityStatus {
        self.inner.update(|control, _| control.status)
    }

    /// Runs `f` while `epoch` remains the active local leader term before its deadline.
    pub(crate) fn if_active_epoch<T>(&self, epoch: u64, f: impl FnOnce() -> T) -> Option<T> {
        self.inner.update(|control, _| {
            matches!(
                control.status,
                AuthorityStatus::Leader { epoch: current, .. } if current == epoch
            )
            .then(f)
        })
    }

    /// Reads a coherent Head and returns its owner if still current and within the routing window.
    pub(crate) async fn active_leader(&self) -> Result<Option<ActiveLeader>> {
        let state = self.head().await?;
        let now = (self.inner.wall_now_ns)();
        if !self.is_current_owner(&state)? {
            return Ok(None);
        }
        let Some(owner) = state
            .head()
            .owner
            .as_ref()
            .filter(|owner| !owner.addr.is_empty())
        else {
            return Ok(None);
        };
        let modified = state
            .metadata()
            .last_modified()
            .context(error::AuthorityMetadataSnafu {
                reason: "read returned no last_modified",
            })?;
        if now >= modified.into_inner().as_nanosecond() + (LEASE - CLOCK_GUARD).as_nanos() as i128 {
            return Ok(None);
        }
        Ok(Some(ActiveLeader {
            owner: owner.clone(),
            epoch: state.head().epoch(),
        }))
    }

    pub(crate) fn subscribe_status(&self) -> watch::Receiver<AuthorityStatus> {
        self.inner.status_tx.subscribe()
    }

    /// Checks whether a coherent read is still usable for routing. Historical
    /// reads can help resolve writes, even after seeing a newer owner.
    fn is_current_owner(&self, state: &AuthorityState) -> Result<bool> {
        self.inner.update(|control, _| {
            Admission::Read.check(control.status)?;
            Ok(control.snapshot.as_ref().is_some_and(|floor| {
                floor.head().epoch() == state.head().epoch()
                    && floor.head().owner == state.head().owner
            }))
        })
    }

    pub(crate) async fn wait_closed(&self) {
        self.inner
            .wait_until(|status| status == AuthorityStatus::Closed)
            .await;
    }

    /// Stops a published epoch locally. A resignation already in flight keeps
    /// its frozen deadline and completes through the writer.
    pub(crate) fn retire_leader(&self, epoch: u64) {
        self.inner.retire_leader(epoch);
    }

    /// Attempts a single conditional takeover.
    pub async fn takeover(&self) -> Result<TakeoverOutcome> {
        let (response, result) = oneshot::channel();
        self.submit(Admission::Takeover, Request::Takeover(response))
            .await?;
        result
            .await
            .unwrap_or_else(|_| Err(closed()))
            .map(TakeoverReply::receive)
    }

    /// Requests a fenced Head update. Success confirms its PUT.
    pub async fn mutate(
        &self,
        token: &FencingToken,
        precondition: AuthorityPrecondition,
        mutation: AuthorityMutation,
    ) -> Result<()> {
        let epoch = token.epoch;
        let (response, result) = oneshot::channel();
        match (mutation, precondition) {
            (AuthorityMutation::Resign, AuthorityPrecondition::Any) => {
                self.inner.update(|control, _| {
                    Admission::Renew(epoch).check(control.status)?;
                    let AuthorityStatus::Leader { deadline, .. } = control.status else {
                        return Err(rejected("term is inactive"));
                    };
                    control.status = AuthorityStatus::Resigning { epoch, deadline };
                    control.resignation = Some(Resignation { epoch, response });
                    Ok(())
                })?;
            }
            (mutation, precondition) => {
                let admission = match mutation {
                    AuthorityMutation::Renew => Admission::Renew(epoch),
                    AuthorityMutation::Resign => Admission::ConditionalResign(epoch),
                };
                self.submit(
                    admission,
                    Request::Mutate {
                        epoch,
                        mutation,
                        precondition,
                        response,
                    },
                )
                .await?;
            }
        }
        result.await.unwrap_or_else(|_| Err(closed()))
    }

    /// Stops term admission and attempts to clear the owner before the frozen deadline.
    pub async fn resign(&self, token: &FencingToken) -> Result<()> {
        self.mutate(token, AuthorityPrecondition::Any, AuthorityMutation::Resign)
            .await
    }

    /// Stops the local term, cancels I/O waits and joins the writer.
    pub async fn shutdown(&self) {
        self.inner.close();
        let mut writer_task = self.writer_task.lock().await;
        if let Some(task) = writer_task.as_mut()
            && let Err(error) = task.await
        {
            common_telemetry::warn!("Authority writer exited with error: {error}");
        }
        writer_task.take();
    }

    async fn submit(&self, admission: Admission, request: Request) -> Result<()> {
        admission.check(self.status())?;
        tokio::select! {
            permit = self.request_tx.reserve() => {
                let permit = permit.map_err(|_| closed())?;
                self.inner.update(|control, _| {
                    admission.check(control.status)?;
                    permit.send(request);
                    Ok(())
                })
            }
            _ = self.inner.wait_until(|status| admission.check(status).is_err()) => {
                admission.check(self.status()).and_then(|()| Err(rejected("admission changed")))
            }
        }
    }
}

impl Drop for Authority {
    fn drop(&mut self) {
        self.inner.close();
    }
}

#[derive(Clone, Copy)]
enum Admission {
    Read,
    Takeover,
    Renew(u64),
    ConditionalResign(u64),
    Resign(u64),
}

impl Admission {
    fn check(self, status: AuthorityStatus) -> Result<()> {
        match (self, status) {
            (_, AuthorityStatus::Closed) => Err(closed()),
            (_, AuthorityStatus::RecoveryRequired) => error::AuthorityRecoveryRequiredSnafu.fail(),
            (Self::Read, _) | (Self::Takeover, AuthorityStatus::Follower) => Ok(()),
            (
                Self::Renew(expected) | Self::ConditionalResign(expected),
                AuthorityStatus::Leader { epoch, .. },
            )
            | (Self::Resign(expected), AuthorityStatus::Resigning { epoch, .. })
                if expected == epoch =>
            {
                Ok(())
            }
            _ => Err(rejected(
                "local state or fencing token does not authorize the operation",
            )),
        }
    }
}

#[derive(Default)]
struct Control {
    status: AuthorityStatus,
    resignation: Option<Resignation>,
    snapshot: Option<SnapshotFloor>,
    pending_put: Option<PendingPut>,
    pending_recovery_reason: Option<&'static str>,
}

// The single writer authorizes only one PUT at a time. Its target becomes
// evidence only on confirmation, even if a GET has already advanced the floor.
struct PendingPut {
    target: AuthorityHead,
    conflict: Option<&'static str>,
}

impl PendingPut {
    fn check_observation(&self, head: &AuthorityHead) -> std::result::Result<(), &'static str> {
        if self.target.write_seq() == head.write_seq() {
            if self.target != *head {
                return Err("Observed Head conflicts with PUT at the same write_seq");
            }
            return Ok(());
        }
        SnapshotFloor::check_commit_history(&self.target, head)
    }
}

impl Control {
    fn track_put(&mut self, target: &AuthorityHead) {
        debug_assert!(self.pending_put.is_none());
        self.pending_put = Some(PendingPut {
            target: target.clone(),
            conflict: None,
        });
    }

    fn record_observation(&mut self, head: &AuthorityHead) {
        if let Some(put) = &mut self.pending_put
            && put.conflict.is_none()
        {
            put.conflict = put.check_observation(head).err();
        }
    }

    fn expire(&mut self, now: Instant) {
        if self
            .status
            .term()
            .is_some_and(|(_, deadline)| now >= deadline)
        {
            self.status = AuthorityStatus::Follower;
        }
    }

    fn retire(&mut self, epoch: u64) {
        if self
            .status
            .term()
            .is_some_and(|(current, _)| current == epoch)
        {
            self.status = AuthorityStatus::Follower;
        }
    }

    fn enter_recovery(&mut self) -> bool {
        if matches!(
            self.status,
            AuthorityStatus::Closed | AuthorityStatus::RecoveryRequired
        ) {
            return false;
        }
        self.status = AuthorityStatus::RecoveryRequired;
        true
    }

    fn halt_on_history_conflict(&mut self, reason: &'static str) {
        if self.enter_recovery() {
            self.pending_recovery_reason = Some(reason);
        }
    }

    fn fail_history_conflict(&mut self, reason: &'static str) -> Error {
        self.halt_on_history_conflict(reason);
        error::AuthorityHistoryConflictSnafu { reason }.build()
    }

    fn validate_floor(&mut self, store: &HeadStore, state: &AuthorityState) -> Result<()> {
        let Some(floor) = &self.snapshot else {
            return Ok(());
        };
        let head = state.head();
        let floor_head = floor.head();
        if let Err(reason) = SnapshotFloor::check_commit_history(floor_head, head) {
            return Err(self.fail_history_conflict(reason));
        }
        if head.write_seq() == floor_head.write_seq() && head != floor_head {
            if self
                .pending_put
                .as_ref()
                .is_some_and(|put| put.target.write_seq() == head.write_seq())
                && floor.validate_version(store, state).is_ok()
            {
                self.record_observation(head);
            }
            return Err(invalid_snapshot(
                "Head moved behind an observed or applied write",
            ));
        }
        if head.epoch() < floor_head.epoch() || head.write_seq() < floor_head.write_seq() {
            return Err(invalid_snapshot(
                "Head moved behind an observed or applied write",
            ));
        }
        floor.validate_version(store, state)
    }
}

/// A confirmed PUT no longer has usable Metadata. Its base is retained solely
/// to rule out a stale conditional version when the next snapshot arrives.
enum SnapshotFloor {
    Observed(AuthorityState),
    Applied {
        head: AuthorityHead,
        base: AuthorityState,
    },
}

impl SnapshotFloor {
    fn head(&self) -> &AuthorityHead {
        match self {
            Self::Observed(state) => state.head(),
            Self::Applied { head, .. } => head,
        }
    }

    fn check_commit_history(
        left: &AuthorityHead,
        right: &AuthorityHead,
    ) -> std::result::Result<(), &'static str> {
        if left.write_seq() <= right.write_seq() {
            left.check_commit_history(right)
        } else {
            right.check_commit_history(left)
        }
    }

    fn validate_version(&self, store: &HeadStore, state: &AuthorityState) -> Result<()> {
        let (metadata, expect_same_version) = match self {
            Self::Observed(previous) => (previous.metadata(), state.head() == previous.head()),
            Self::Applied { base, .. } => (base.metadata(), false),
        };
        if store.same_version(metadata, state.metadata())? != expect_same_version {
            return Err(invalid_snapshot(
                "conditional version disagrees with Head write sequence",
            ));
        }
        Ok(())
    }
}

struct Inner {
    store: Arc<HeadStore>,
    identity: NodeIdentity,
    wall_now_ns: Box<dyn Fn() -> i128 + Send + Sync>,
    control: Mutex<Control>,
    status_tx: watch::Sender<AuthorityStatus>,
}

impl Inner {
    /// Runs the short state transitions and PUT authorization under the same lock.
    fn update<T>(&self, f: impl FnOnce(&mut Control, Instant) -> T) -> T {
        let mut control = self.control.lock().unwrap_or_else(PoisonError::into_inner);
        let before = control.status;
        let now = Instant::now();
        control.expire(now);
        let result = f(&mut control, now);
        // Publishing under the lock prevents stale updates from overwriting Closed.
        if control.status != before {
            if matches!(
                control.status,
                AuthorityStatus::RecoveryRequired | AuthorityStatus::Closed
            ) {
                control.pending_put = None;
            }
            self.status_tx.send_replace(control.status);
        }
        let recovery_reason = control.pending_recovery_reason.take();
        drop(control);
        if let Some(reason) = recovery_reason {
            common_telemetry::warn!(
                "Authority entered operator recovery due to Head history conflict: {reason}"
            );
        }
        result
    }

    async fn wait_until(&self, predicate: impl Fn(AuthorityStatus) -> bool) {
        let mut status = self.status_tx.subscribe();
        let _ = status.wait_for(|status| predicate(*status)).await;
    }

    fn retire_leader(&self, epoch: u64) {
        self.update(|control, _| {
            if matches!(control.status, AuthorityStatus::Leader { epoch: current, .. } if current == epoch) {
                control.retire(epoch);
            }
        });
    }

    fn close(&self) {
        self.update(|control, _| control.status = AuthorityStatus::Closed);
    }

    async fn read(
        &self,
        admission: Admission,
        deadline: Option<Instant>,
    ) -> Result<AuthorityState> {
        self.update(|control, _| admission.check(control.status))?;
        let now = Instant::now();
        let stop = deadline.map_or(now + GET_TIMEOUT, |end| end.min(now + GET_TIMEOUT));
        if now >= stop {
            return Err(timeout("read"));
        }
        let result = tokio::select! {
            biased;
            _ = self.wait_until(|status| admission.check(status).is_err()) => {
                return self.update(|control, _| {
                    admission.check(control.status)?;
                    Err(rejected("read admission changed"))
                });
            }
            result = self.store.read_head() => result,
            _ = sleep_until(stop) => return Err(timeout("read")),
        };
        if let Err(error) = &result {
            match error {
                Error::AuthorityMissing { .. } => {
                    if self.update(|control, _| control.enter_recovery()) {
                        common_telemetry::warn!(error; "Authority entered operator recovery");
                    }
                }
                Error::AuthorityReadHead { source, .. } => {
                    if let Some(Error::AuthorityHistoryConflict { reason, .. }) =
                        source.as_any().downcast_ref::<Error>()
                    {
                        return Err(self.update(|control, _| control.fail_history_conflict(reason)));
                    }
                }
                _ => {}
            }
        }
        let state = result?;
        if Instant::now() >= stop {
            return Err(timeout("read"));
        }
        self.observe(admission, &state)?;
        Ok(state)
    }

    fn observe(&self, admission: Admission, state: &AuthorityState) -> Result<()> {
        self.update(|control, _| {
            let head = state.head();
            if let Some(floor) = &control.snapshot
                && matches!(admission, Admission::Read)
                && head.write_seq() < floor.head().write_seq()
                && head.epoch() <= floor.head().epoch()
            {
                // A delayed read can return an earlier Head. Compatible history leaves
                // the floor unchanged, while conflicting history halts service.
                if let Err(reason) = head.check_commit_history(floor.head()) {
                    return Err(control.fail_history_conflict(reason));
                }
                control.record_observation(head);
                return Ok(());
            }
            control.validate_floor(&self.store, state)?;
            control.record_observation(head);
            if let Some((epoch, _)) = control.status.term()
                && head.epoch() >= epoch
                && (head.epoch() != epoch || head.owner.as_ref() != Some(&self.identity))
            {
                control.retire(epoch);
            }
            control.snapshot = Some(SnapshotFloor::Observed(state.clone()));
            Ok(())
        })
    }

    fn diagnostic_deadline(&self) -> u64 {
        let ns = (self.wall_now_ns)().saturating_add(LEASE.as_nanos() as i128);
        u64::try_from(ns / 1_000_000).unwrap_or(if ns < 0 { 0 } else { u64::MAX })
    }
}

fn closed() -> Error {
    error::AuthorityClosedSnafu.build()
}

fn rejected(reason: &'static str) -> Error {
    error::AuthorityRejectedSnafu { reason }.build()
}

fn invalid_snapshot(reason: &'static str) -> Error {
    error::AuthorityMetadataSnafu { reason }.build()
}

fn timeout(operation: &'static str) -> Error {
    error::AuthorityTimeoutSnafu { operation }.build()
}

pub(crate) fn utc_now_ns() -> i128 {
    let now = Utc::now();
    i128::from(now.timestamp()) * 1_000_000_000 + i128::from(now.timestamp_subsec_nanos())
}
