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

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::{self, Debug};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use object_store::layers::mock::{
    Buffer, BytesRange, Capability, Error, ErrorKind, Hints, Layer, Metadata, MetadataBuilder,
    OpCopy, OpCreateDir, OpDelete, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite,
    OperationContext, Result, RpCreateDir, RpPresign, RpRead, RpRename, RpStat, Service, Servicer,
    Timestamp, oio,
};
use object_store::{ObjectStore, ServiceInfo};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::Instant;

use crate::election::MetasrvNodeInfo;
use crate::election::object_store::head::{BatchRef, CommitTail};
use crate::election::object_store::{AuthorityHead, HeadStore};

pub(crate) const SAMPLE_SHA256: &str =
    "104c65f82a371ebde236dca0ebfc66bee250648f54539315bb55ae8d388be34f";
pub(crate) const ALT_SHA256: &str =
    "204c65f82a371ebde236dca0ebfc66bee250648f54539315bb55ae8d388be34f";

pub(crate) fn sample_tail(sequence: u64, epoch: u64, length: u64, sha256: &str) -> CommitTail {
    CommitTail::new(
        sequence,
        Some(BatchRef::new(sequence, epoch, length, sha256.into()).unwrap()),
    )
    .unwrap()
}

#[derive(Debug, Default, Clone)]
pub(crate) struct TestClock {
    ns: Arc<AtomicI64>,
}

impl TestClock {
    pub(crate) fn now_ns(&self) -> i128 {
        i128::from(self.ns.load(Ordering::Relaxed))
    }

    pub(crate) fn set_ns(&self, ns: i64) {
        self.ns.store(ns, Ordering::Relaxed);
    }

    pub(crate) fn set_secs(&self, secs: i64) {
        self.set_ns(secs * 1_000_000_000);
    }

    pub(crate) fn timestamp(&self) -> Timestamp {
        let ns = self.now_ns();
        let secs = i64::try_from(ns.div_euclid(1_000_000_000)).unwrap();
        let subsec_ns = i32::try_from(ns.rem_euclid(1_000_000_000)).unwrap();
        Timestamp::new(secs, subsec_ns).unwrap()
    }

    pub(crate) fn reader(&self) -> Arc<dyn Fn() -> i128 + Send + Sync> {
        let clock = self.clone();
        Arc::new(move || clock.now_ns())
    }
}

// Explicitly supplies coherent response metadata. This is a protocol simulator,
// not a claim about memory-service or real-backend semantics.
#[derive(Debug, Default)]
pub(crate) struct Data {
    pub(crate) calls: Vec<Call>,
    read_actions: VecDeque<ReadAction>,
    write_actions: VecDeque<WriteAction>,
    next_write_error: Option<Error>,
    pub(crate) objects: HashMap<String, (Vec<u8>, Metadata)>,
    seq: u64,
    pub(crate) writes: usize,
    pub(crate) ignore_conditions: bool,
    pub(crate) ignore_replace: bool,
    pub(crate) create_exists: bool,
    pub(crate) missing_metadata: bool,
    pub(crate) fail: Option<&'static str>,
    pub(crate) delete_fail: bool,
    pub(crate) deleted: Vec<String>,
    pub(crate) conflict_create: Option<ConflictMutation>,
    pub(crate) conflict_replace: Option<ConflictMutation>,
    pub(crate) corruptions: usize,
    pub(crate) write_barrier: Option<Arc<tokio::sync::Barrier>>,
    pub(crate) write_arrivals: usize,
    pub(crate) writes_in_flight: usize,
    pub(crate) max_writes_in_flight: usize,
    pub(crate) pause: Option<(Arc<Notify>, Arc<Notify>)>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum ConflictMutation {
    Body,
    Identity,
}

#[derive(Debug, Clone)]
pub(crate) struct Backend {
    pub(crate) data: Arc<Mutex<Data>>,
    pub(crate) scheme: &'static str,
    pub(crate) capability: Capability,
    pub(crate) clock: Option<TestClock>,
}

impl Default for Backend {
    fn default() -> Self {
        Self {
            data: Arc::default(),
            scheme: "s3",
            capability: Capability::new()
                .with_read(true)
                .with_write(true)
                .with_list(true)
                .with_delete(true)
                .with_write_with_if_not_exists(true)
                .with_write_with_if_match(true),
            clock: None,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Call {
    Get(Instant),
    Put(AuthorityHead),
}

#[derive(Debug)]
enum ReadAction {
    Pause(DeferredRead),
    PauseResponse(DeferredRead),
    Fail(Error),
}

#[derive(Debug, Clone)]
pub(crate) struct DeferredRead {
    pub(crate) arrived: Arc<Notify>,
    pub(crate) release: Arc<Notify>,
}

impl DeferredRead {
    pub(crate) fn new() -> Self {
        Self {
            arrived: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }
    }
}

type WriteReceipt = (Result<Metadata>, oneshot::Sender<Result<Metadata>>);

#[derive(Debug)]
struct WriteAction {
    arrived: Arc<Notify>,
    commit: oneshot::Receiver<bool>,
    committed: oneshot::Sender<WriteReceipt>,
}

pub(crate) struct DeferredWrite {
    pub(crate) arrived: Arc<Notify>,
    commit: Option<oneshot::Sender<bool>>,
    committed: oneshot::Receiver<WriteReceipt>,
    receipt: Option<WriteReceipt>,
}

impl DeferredWrite {
    pub(crate) async fn commit(&mut self, apply: bool) -> bool {
        self.commit.take().unwrap().send(apply).unwrap();
        let receipt = (&mut self.committed).await.unwrap();
        let applied = receipt.0.is_ok();
        self.receipt = Some(receipt);
        applied
    }

    pub(crate) fn respond(mut self) -> bool {
        let (result, response) = self.receipt.take().unwrap();
        response.send(result).is_ok()
    }
}

impl Backend {
    pub(crate) fn with_clock(clock: TestClock) -> Self {
        Self {
            clock: Some(clock),
            ..Default::default()
        }
    }

    pub(crate) fn pause_next_read(&self) -> DeferredRead {
        self.pause_read(ReadAction::Pause)
    }

    pub(crate) fn pause_next_read_response(&self) -> DeferredRead {
        self.pause_read(ReadAction::PauseResponse)
    }

    fn pause_read(&self, action: impl FnOnce(DeferredRead) -> ReadAction) -> DeferredRead {
        let gate = DeferredRead::new();
        self.data
            .lock()
            .unwrap()
            .read_actions
            .push_back(action(gate.clone()));
        gate
    }

    pub(crate) fn fail_next_read(&self) {
        self.fail_next_read_with(denied());
    }

    pub(crate) fn fail_next_read_with(&self, error: Error) {
        self.data
            .lock()
            .unwrap()
            .read_actions
            .push_back(ReadAction::Fail(error));
    }

    pub(crate) fn fail_next_write(&self, error: Error) {
        self.data.lock().unwrap().next_write_error = Some(error);
    }

    pub(crate) fn defer_next_write(&self) -> DeferredWrite {
        let arrived = Arc::new(Notify::new());
        let (commit_tx, commit) = oneshot::channel();
        let (committed, committed_rx) = oneshot::channel();
        self.data
            .lock()
            .unwrap()
            .write_actions
            .push_back(WriteAction {
                arrived: arrived.clone(),
                commit,
                committed,
            });
        DeferredWrite {
            arrived,
            commit: Some(commit_tx),
            committed: committed_rx,
            receipt: None,
        }
    }
}

impl Service for Backend {
    async fn create_dir(
        &self,
        _: &OperationContext,
        _: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        unreachable!()
    }

    async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
        unreachable!("Head must not stat")
    }

    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<()> {
        unreachable!()
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        unreachable!()
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        unreachable!()
    }

    type Reader = TestReader;
    type Writer = TestWriter;
    type Lister = TestLister;
    type Deleter = TestDeleter;
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        ServiceInfo::new(self.scheme, "/", "authority-test")
    }

    fn capability(&self) -> Capability {
        self.capability
    }

    fn hints(&self) -> Hints {
        Hints::new()
    }

    fn read(&self, _: &OperationContext, path: &str, _: OpRead) -> Result<Self::Reader> {
        Ok(TestReader {
            data: self.data.clone(),
            path: path.into(),
        })
    }

    fn write(&self, _: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        Ok(TestWriter {
            data: self.data.clone(),
            clock: self.clock.clone(),
            path: path.into(),
            args,
            body: Vec::new(),
        })
    }

    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        Ok(TestDeleter(self.data.clone()))
    }

    fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<TestLister> {
        if self.data.lock().unwrap().fail == Some("list") {
            return Err(denied());
        }
        Ok(TestLister)
    }
}

pub(crate) struct TestLister;

impl oio::List for TestLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        Ok(None)
    }
}

pub(crate) fn denied() -> Error {
    Error::new(ErrorKind::PermissionDenied, "injected permission failure")
}

pub(crate) struct TestReader {
    data: Arc<Mutex<Data>>,
    path: String,
}

impl oio::Read for TestReader {
    async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let action = {
            let mut data = self.data.lock().unwrap();
            data.calls.push(Call::Get(Instant::now()));
            data.read_actions.pop_front()
        };
        let pause_response = match action {
            Some(ReadAction::Pause(gate)) => {
                gate.arrived.notify_one();
                gate.release.notified().await;
                None
            }
            Some(ReadAction::PauseResponse(gate)) => Some((gate.arrived, gate.release)),
            Some(ReadAction::Fail(error)) => return Err(error),
            None => None,
        };
        let data = self.data.lock().unwrap();
        let (body, meta) = data
            .objects
            .get(&self.path)
            .ok_or_else(|| Error::new(ErrorKind::NotFound, "missing"))?;
        let rp = if data.missing_metadata {
            RpRead::default()
        } else {
            RpRead::new(meta.clone())
        };
        Ok((
            rp,
            Box::new(TestStream {
                body: Buffer::from(body.clone()),
                pause: pause_response.or_else(|| data.pause.clone()),
            }),
        ))
    }

    async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
        unreachable!("full read must use one stream")
    }
}

struct TestStream {
    body: Buffer,
    pause: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl oio::ReadStream for TestStream {
    async fn read(&mut self) -> Result<Buffer> {
        if let Some((opened, release)) = self.pause.take() {
            opened.notify_one();
            release.notified().await;
        }
        Ok(std::mem::take(&mut self.body))
    }
}

#[derive(Clone)]
pub(crate) struct TestWriter {
    data: Arc<Mutex<Data>>,
    clock: Option<TestClock>,
    path: String,
    args: OpWrite,
    body: Vec<u8>,
}

impl oio::Write for TestWriter {
    async fn write(&mut self, bytes: Buffer) -> Result<()> {
        self.body.extend(bytes.to_vec());
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        let barrier = {
            let mut data = self.data.lock().unwrap();
            let barrier = data.write_barrier.clone();
            if barrier.is_some() {
                data.write_arrivals += 1;
                data.writes_in_flight += 1;
                data.max_writes_in_flight = data.max_writes_in_flight.max(data.writes_in_flight);
            }
            barrier
        };
        if let Some(barrier) = barrier {
            barrier.wait().await;
        }
        let action = {
            let mut data = self.data.lock().unwrap();
            if data.write_barrier.is_some() {
                data.writes_in_flight -= 1;
            }
            data.writes += 1;
            data.calls
                .push(Call::Put(AuthorityHead::decode(&self.body).unwrap()));
            data.write_actions.pop_front()
        };
        if let Some(action) = action {
            let writer = self.clone();
            let (response, result) = oneshot::channel();
            // The server owns the conditional update even after the client stops waiting.
            tokio::spawn(async move {
                action.arrived.notify_one();
                let outcome = match action.commit.await {
                    Ok(true) => writer.commit(),
                    Ok(false) => Err(denied()),
                    Err(_) => return,
                };
                let _ = action.committed.send((outcome, response));
            });
            return result.await.unwrap_or_else(|_| {
                Err(Error::new(ErrorKind::Unexpected, "lost response").set_temporary())
            });
        }
        self.commit()
    }

    async fn abort(&mut self) -> Result<()> {
        Ok(())
    }
}

impl TestWriter {
    fn commit(&self) -> Result<Metadata> {
        let mut data = self.data.lock().unwrap();
        if let Some(error) = data.next_write_error.take() {
            return Err(error);
        }
        if data.fail == Some("write") {
            return Err(Error::new(ErrorKind::Unexpected, "lost response").set_temporary());
        }
        if data.fail == Some("plain")
            && !self.args.if_not_exists()
            && self.args.if_match().is_none()
        {
            return Err(denied());
        }
        if !data.ignore_conditions {
            if self.args.if_not_exists() && data.objects.contains_key(&self.path) {
                let mutation = data.conflict_create;
                corrupt_conflict(&mut data, &self.path, mutation);
                return Err(Error::new(
                    if data.create_exists {
                        ErrorKind::AlreadyExists
                    } else {
                        ErrorKind::ConditionNotMatch
                    },
                    "exists",
                ));
            }
            if !data.ignore_replace
                && let Some(version) = self.args.if_version_match()
                && data.objects.get(&self.path).and_then(|(_, m)| m.version()) != Some(version)
            {
                let mutation = data.conflict_replace;
                corrupt_conflict(&mut data, &self.path, mutation);
                return Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    "stale native version",
                ));
            }
            if !data.ignore_replace
                && let Some(etag) = self.args.if_match()
                && data.objects.get(&self.path).and_then(|(_, m)| m.etag()) != Some(etag)
            {
                let mutation = data.conflict_replace;
                corrupt_conflict(&mut data, &self.path, mutation);
                return Err(Error::new(ErrorKind::ConditionNotMatch, "stale"));
            }
        }
        data.seq += 1;
        let mut builder = MetadataBuilder::file(self.body.len() as u64);
        builder
            .etag(format!("\"{}\"", data.seq))
            .version(data.seq.to_string())
            .last_modified(
                self.clock
                    .as_ref()
                    .map_or_else(Timestamp::now, TestClock::timestamp),
            );
        let meta = builder.build();
        data.objects
            .insert(self.path.clone(), (self.body.clone(), meta.clone()));
        Ok(meta)
    }
}

fn corrupt_conflict(data: &mut Data, path: &str, mutation: Option<ConflictMutation>) {
    let Some(mutation) = mutation else {
        return;
    };
    let (body, metadata) = data.objects.get_mut(path).unwrap();
    match mutation {
        ConflictMutation::Body => {
            let mut head = AuthorityHead::decode(body).unwrap();
            head = head.with_next_write_seq().unwrap();
            *body = head.encode().unwrap();
        }
        ConflictMutation::Identity => {
            let mut builder = metadata.clone().into_builder();
            builder.etag("\"corrupt\"").version("corrupt");
            *metadata = builder.build();
        }
    }
    data.corruptions += 1;
}

pub(crate) struct TestDeleter(Arc<Mutex<Data>>);

impl oio::Delete for TestDeleter {
    async fn delete(&mut self, path: &str, _: OpDelete) -> Result<()> {
        let mut data = self.0.lock().unwrap();
        data.deleted.push(path.into());
        if data.delete_fail {
            return Err(denied());
        }
        data.objects.remove(path);
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

pub(crate) fn store(backend: &Backend) -> HeadStore {
    HeadStore::new_for_test(
        ObjectStore::from_parts(OperationContext::default(), Arc::new(backend.clone())),
        "cluster",
    )
}

pub(crate) fn node_info(addr: &str, start_time_ms: u64) -> MetasrvNodeInfo {
    MetasrvNodeInfo {
        addr: addr.into(),
        start_time_ms,
        version: "1.0".into(),
        git_commit: "test".into(),
        total_cpu_millicores: 0,
        total_memory_bytes: 0,
        cpu_usage_millicores: 0,
        memory_usage_bytes: 0,
        hostname: String::new(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CandidateWriteEvent {
    pub(crate) path: String,
    pub(crate) succeeded: bool,
}

#[derive(Default)]
struct CandidateState {
    objects: BTreeMap<String, (Vec<u8>, Metadata)>,
    seq: u64,
    writes: usize,
    reads: Vec<String>,
    write_errors: VecDeque<Error>,
    fail_list: Option<Error>,
    pause_list: Option<DeferredRead>,
    pause_reads: HashMap<String, DeferredRead>,
    pause_next_read: Option<DeferredRead>,
    pause_write: Option<DeferredRead>,
    write_listeners: Vec<mpsc::UnboundedSender<CandidateWriteEvent>>,
}

/// Independent OpenDAL layer for candidate storage observation, notification gates,
/// and fault injection without touching the Authority Head simulator.
#[derive(Clone)]
pub(crate) struct CandidateLayer {
    state: Arc<Mutex<CandidateState>>,
    clock: TestClock,
}

impl Debug for CandidateLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CandidateLayer").finish_non_exhaustive()
    }
}

impl CandidateLayer {
    pub(crate) fn new(clock: TestClock) -> Self {
        Self {
            state: Arc::default(),
            clock,
        }
    }

    pub(crate) fn subscribe_writes(&self) -> mpsc::UnboundedReceiver<CandidateWriteEvent> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.state.lock().unwrap().write_listeners.push(tx);
        rx
    }

    pub(crate) fn fail_next_write(&self, error: Error) {
        self.state.lock().unwrap().write_errors.push_back(error);
    }

    pub(crate) fn fail_list_with(&self, error: Error) {
        self.state.lock().unwrap().fail_list = Some(error);
    }

    pub(crate) fn pause_list(&self) -> DeferredRead {
        let gate = DeferredRead::new();
        self.state.lock().unwrap().pause_list = Some(gate.clone());
        gate
    }

    pub(crate) fn pause_read(&self, path: &str) -> DeferredRead {
        let gate = DeferredRead::new();
        self.state
            .lock()
            .unwrap()
            .pause_reads
            .insert(path.into(), gate.clone());
        gate
    }

    pub(crate) fn pause_next_read(&self) -> DeferredRead {
        let gate = DeferredRead::new();
        self.state.lock().unwrap().pause_next_read = Some(gate.clone());
        gate
    }

    pub(crate) fn pause_next_write(&self) -> DeferredRead {
        let gate = DeferredRead::new();
        self.state.lock().unwrap().pause_write = Some(gate.clone());
        gate
    }

    pub(crate) fn writes(&self) -> usize {
        self.state.lock().unwrap().writes
    }

    pub(crate) fn reads(&self) -> Vec<String> {
        self.state.lock().unwrap().reads.clone()
    }

    pub(crate) fn body(&self, path: &str) -> Vec<u8> {
        self.state.lock().unwrap().objects[path].0.clone()
    }

    pub(crate) fn contains(&self, path: &str) -> bool {
        self.state.lock().unwrap().objects.contains_key(path)
    }

    pub(crate) fn put_raw(&self, path: impl Into<String>, body: Vec<u8>, metadata: Metadata) {
        self.state
            .lock()
            .unwrap()
            .objects
            .insert(path.into(), (body, metadata));
    }

    pub(crate) fn remove_raw(&self, path: &str) {
        self.state.lock().unwrap().objects.remove(path);
    }
}

impl Layer for CandidateLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(CandidateService {
            inner,
            state: self.state.clone(),
            clock: self.clock.clone(),
        })
    }
}

struct CandidateService {
    inner: Servicer,
    state: Arc<Mutex<CandidateState>>,
    clock: TestClock,
}

impl Debug for CandidateService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CandidateService").finish_non_exhaustive()
    }
}

fn is_candidate_path(path: &str) -> bool {
    path == "candidates/" || path.starts_with("candidates/") || path.contains("/candidates/")
}

impl Service for CandidateService {
    type Reader = oio::Reader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner.stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        if !is_candidate_path(path) {
            return self.inner.read(ctx, path, args);
        }
        Ok(Box::new(CandidateReader {
            state: self.state.clone(),
            path: path.into(),
        }))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        if !is_candidate_path(path) {
            return self.inner.write(ctx, path, args);
        }
        Ok(Box::new(CandidateWriter {
            state: self.state.clone(),
            clock: self.clock.clone(),
            path: path.into(),
            body: Vec::new(),
        }))
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        self.inner.delete(ctx)
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        if !is_candidate_path(path) {
            return self.inner.list(ctx, path, args);
        }
        let mut state = self.state.lock().unwrap();
        if let Some(error) = state.fail_list.take() {
            return Err(error);
        }
        let entries = state
            .objects
            .iter()
            .filter(|(key, _)| key.starts_with(path))
            .map(|(key, (_, metadata))| oio::Entry::new(key, metadata.clone()))
            .collect::<Vec<_>>();
        Ok(Box::new(CandidateLister {
            entries: entries.into_iter(),
            pause: state.pause_list.take(),
        }))
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}

struct CandidateLister {
    entries: std::vec::IntoIter<oio::Entry>,
    pause: Option<DeferredRead>,
}

impl oio::List for CandidateLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        if let Some(gate) = self.pause.take() {
            gate.arrived.notify_one();
            gate.release.notified().await;
        }
        Ok(self.entries.next())
    }
}

struct CandidateReader {
    state: Arc<Mutex<CandidateState>>,
    path: String,
}

impl oio::Read for CandidateReader {
    async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let gate = {
            let mut state = self.state.lock().unwrap();
            state.reads.push(self.path.clone());
            state
                .pause_reads
                .remove(&self.path)
                .or_else(|| state.pause_next_read.take())
        };
        if let Some(gate) = gate {
            gate.arrived.notify_one();
            gate.release.notified().await;
        }
        let state = self.state.lock().unwrap();
        let (body, meta) = state
            .objects
            .get(&self.path)
            .ok_or_else(|| Error::new(ErrorKind::NotFound, "missing candidate"))?;
        Ok((
            RpRead::new(meta.clone()),
            Box::new(CandidateStream {
                body: Buffer::from(body.clone()),
            }),
        ))
    }

    async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
        unreachable!("full read must use one stream")
    }
}

struct CandidateStream {
    body: Buffer,
}

impl oio::ReadStream for CandidateStream {
    async fn read(&mut self) -> Result<Buffer> {
        Ok(std::mem::take(&mut self.body))
    }
}

struct CandidateWriter {
    state: Arc<Mutex<CandidateState>>,
    clock: TestClock,
    path: String,
    body: Vec<u8>,
}

impl oio::Write for CandidateWriter {
    async fn write(&mut self, bytes: Buffer) -> Result<()> {
        self.body.extend(bytes.to_vec());
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        let (error, gate) = {
            let mut state = self.state.lock().unwrap();
            state.writes += 1;
            (state.write_errors.pop_front(), state.pause_write.take())
        };
        if let Some(error) = error {
            self.notify_write(false);
            return Err(error);
        }
        if let Some(gate) = gate {
            gate.arrived.notify_one();
            gate.release.notified().await;
        }
        let meta = {
            let mut state = self.state.lock().unwrap();
            state.seq += 1;
            let mut builder = MetadataBuilder::file(self.body.len() as u64);
            builder
                .etag(format!("\"{}\"", state.seq))
                .version(state.seq.to_string())
                .last_modified(self.clock.timestamp());
            let meta = builder.build();
            state
                .objects
                .insert(self.path.clone(), (self.body.clone(), meta.clone()));
            meta
        };
        self.notify_write(true);
        Ok(meta)
    }

    async fn abort(&mut self) -> Result<()> {
        Ok(())
    }
}

impl CandidateWriter {
    fn notify_write(&self, succeeded: bool) {
        let mut state = self.state.lock().unwrap();
        let event = CandidateWriteEvent {
            path: self.path.clone(),
            succeeded,
        };
        state
            .write_listeners
            .retain(|tx| tx.send(event.clone()).is_ok());
    }
}
