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

//! Tests for the background replay of pending WAL tails.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use api::region::RegionResponse;
use api::v1::region::{StrictWindow, compact_request};
use api::v1::{Mutation, OpType, Rows, WalEntry};
use async_trait::async_trait;
use common_base::Plugins;
use common_base::readable_size::ReadableSize;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_recordbatch::RecordBatches;
use common_test_util::temp_dir::create_temp_dir;
use common_wal::config::object_store::FIXED_DIRECTORY_GENERATION;
use common_wal::options::{ObjectStoreWalOptions, WAL_OPTIONS_KEY, WalOptions};
use datatypes::arrow::array::Array;
use futures::FutureExt;
use log_store::ObjectStoreLogStore;
use log_store::object_store_wal::{NodeWalPrefix, ObjectStoreWalReaders};
use object_store::ObjectStore;
use object_store::layers::mock::{
    Buffer, Entry as ListEntry, Error as MockError, ErrorKind, List, Lister, Metadata, MockLayer,
    MockLayerBuilder, Result as MockResult, Write, Writer,
};
use object_store::services::Memory;
use rstest::rstest;
use store_api::logstore::LogStore;
use store_api::logstore::provider::Provider;
use store_api::region_engine::{
    RegionEngine, RegionManifestInfo, RegionRole, SetRegionRoleStateResponse,
    SettableRegionRoleState,
};
use store_api::region_request::{
    EnterStagingRequest, PathType, RegionAlterRequest, RegionBuildIndexRequest,
    RegionCatchupRequest, RegionCloseRequest, RegionCompactRequest,
    RegionDiscardPendingTailsRequest, RegionDropRequest, RegionFlushReason, RegionFlushRequest,
    RegionOpenRequest, RegionPutRequest, RegionRequest, RegionTruncateRequest,
    StagingPartitionDirective,
};
use store_api::storage::{FileId, RegionId, ScanRequest};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::cache::file_cache::{FileType, IndexKey};
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::flush_test::MockRegionHook;
use crate::engine::index_build_test::async_build_mode_config;
use crate::engine::listener::EventListener;
use crate::engine::object_store_wal_test::{
    CANDIDATE_LEASE_ID, count_rows, count_ssts, create_leased_region_at, create_leased_region_on,
    create_region, create_region_at, is_replaced, next_manifest_version, open_request, put_range,
    scan_rows, sorted_lines, stored_entry_ids, wait_until, wal_config, wal_options,
};
use crate::engine::pending_tail_test::{add_field, commit_edit, set_pending_tails};
use crate::engine::region_hook::RegionHookRef;
use crate::error::{Error, RegionBusySnafu};
use crate::manifest::action::{
    HandoffFloor, PendingTail, RegionEdit, RegionMetaAction, RegionMetaActionList, UptoKind,
    WalRecoveryEdit,
};
use crate::manifest::storage::delta_file;
use crate::region::catchup::{CatchupPreparation, TakeoverPrepared};
use crate::region::opener::RegionLoadCacheTask;
use crate::region::version::VersionRef;
use crate::region::{LeaderState, MitoRegion, RegionState};
use crate::request::{BackgroundNotify, WorkerRequest};
use crate::sst::file::RegionFileId;
use crate::sst::location::region_dir_from_table_dir;
use crate::test_util::{
    CheckpointTaskBlocker, CreateRequestBuilder, DeltaFaults, Gate, TestEnv, build_rows,
    build_rows_for_key, encode_delta, flush_region, nop_action, pending_tails_edit, publish_delta,
    put_rows, reopen_region, reopen_region_with, rows_schema, set_skip_wal_request,
};
use crate::time_provider::StdTimeProvider;
use crate::wal::{EntryId, Wal};

/// The node the engine's object store WAL runs as.
const NODE_ID: u64 = 0;
/// Another node sharing the WAL storage.
const REMOTE_NODE_ID: u64 = 1;

/// Records the tail replays of an engine, and holds their commits while asked to.
#[derive(Default)]
struct TailReplayListener {
    commits: AtomicUsize,
    /// Commit attempts numbered from it on wait until it changes; 0 holds none.
    held_from: AtomicUsize,
    /// Whether a committed replay waits before telling the worker.
    hold_commit_end: AtomicBool,
    commit_ends: AtomicUsize,
    discard_releases: AtomicUsize,
    failures: Mutex<Vec<(StatusCode, String)>>,
    ended: AtomicUsize,
    lease_checks: AtomicUsize,
    permit_waits: AtomicUsize,
    fence_begins: AtomicUsize,
    /// Index builds the worker learned stopped.
    index_builds_stopped: AtomicUsize,
    compactions_scheduled: AtomicUsize,
    leader_lease_wait_ends: AtomicUsize,
    became_writable: AtomicUsize,
    backfill_saves: AtomicUsize,
    park_flush: Gate,
    park_deferred_work: Gate,
    park_rebuild_admitted: Gate,
    park_backfill: Gate,
    /// Parks a committed compaction unit before it notifies the worker.
    park_unit_committed: Gate,
    /// Parks the worker after it handled a compaction result.
    park_result_notified: Gate,
}

#[async_trait]
impl EventListener for TailReplayListener {
    async fn on_tail_commit_begin(&self, _region_id: RegionId) {
        let attempt = self.commits.fetch_add(1, Ordering::Relaxed) + 1;
        while (1..=attempt).contains(&self.held_from.load(Ordering::Relaxed)) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn on_tail_commit_end(&self, _region_id: RegionId) {
        self.commit_ends.fetch_add(1, Ordering::Relaxed);
        while self.hold_commit_end.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn on_discarded_tails_wal_released(&self, _region_id: RegionId) {
        self.discard_releases.fetch_add(1, Ordering::Relaxed);
    }

    fn on_replay_permit_wait(&self, _region_id: RegionId) {
        self.permit_waits.fetch_add(1, Ordering::Relaxed);
    }

    fn on_tail_lease_check(&self, _region_id: RegionId) {
        self.lease_checks.fetch_add(1, Ordering::Relaxed);
    }

    fn on_leader_lease_wait_ended(&self, _region_id: RegionId) {
        // Releases the index build counts recorded before it.
        self.leader_lease_wait_ends.fetch_add(1, Ordering::Release);
    }

    fn on_region_became_writable(&self, _region_id: RegionId) {
        self.became_writable.fetch_add(1, Ordering::Release);
    }

    async fn on_flush_begin(&self, _: RegionId) {
        self.park_flush.pass().await;
    }

    async fn on_deferred_lease_work_begin(&self, _region_id: RegionId) {
        self.park_deferred_work.pass().await;
    }

    async fn on_persist_backfilled_metadata_lock_begin(&self, _region_id: RegionId) {
        self.park_backfill.pass().await;
    }

    fn on_persist_backfilled_metadata_begin(&self, _region_id: RegionId) {
        self.backfill_saves.fetch_add(1, Ordering::Relaxed);
    }

    async fn on_rebuild_index_admitted(&self, _region_id: RegionId) {
        self.park_rebuild_admitted.pass().await;
    }

    fn on_tail_fence_begin(&self, _region_id: RegionId) {
        self.fence_begins.fetch_add(1, Ordering::Relaxed);
    }

    fn on_tail_replay_failed(&self, _region_id: RegionId, error: &Error) {
        let failure = (error.status_code(), format!("{error:?}"));
        self.failures.lock().unwrap().push(failure);
    }

    fn on_tail_replay_ended(&self, _region_id: RegionId) {
        // A test that sees the end also sees the counts of the callbacks before it.
        self.ended.fetch_add(1, Ordering::Release);
    }

    async fn on_index_build_stopped(&self, _region_file_id: RegionFileId) {
        self.index_builds_stopped.fetch_add(1, Ordering::Relaxed);
    }

    fn on_compaction_scheduled(&self, _region_id: RegionId) {
        self.compactions_scheduled.fetch_add(1, Ordering::Relaxed);
    }

    async fn on_compaction_unit_committed(&self, _region_id: RegionId, _plan_id: u64) {
        self.park_unit_committed.pass().await;
    }

    async fn on_compaction_result_notified(&self, _region_id: RegionId) {
        self.park_result_notified.pass().await;
    }
}

impl TailReplayListener {
    fn hold_from(&self, attempt: usize) {
        self.held_from.store(attempt, Ordering::Relaxed);
    }

    fn hold_commit_end(&self, hold: bool) {
        self.hold_commit_end.store(hold, Ordering::Relaxed);
    }

    fn discard_releases(&self) -> usize {
        self.discard_releases.load(Ordering::Relaxed)
    }

    fn commit_ends(&self) -> usize {
        self.commit_ends.load(Ordering::Relaxed)
    }

    fn commits(&self) -> usize {
        self.commits.load(Ordering::Relaxed)
    }

    fn ended(&self) -> usize {
        self.ended.load(Ordering::Acquire)
    }

    fn failed(&self) -> bool {
        !self.failures.lock().unwrap().is_empty()
    }

    fn failed_with(&self, code: StatusCode) -> bool {
        let failures = self.failures.lock().unwrap();
        failures.iter().any(|(failed, _)| *failed == code)
    }

    /// Returns whether a failure's debug output names `cause`.
    fn failed_naming(&self, cause: &str) -> bool {
        let failures = self.failures.lock().unwrap();
        failures.iter().any(|(_, error)| error.contains(cause))
    }

    fn lease_checks(&self) -> usize {
        self.lease_checks.load(Ordering::Relaxed)
    }

    fn index_builds_stopped(&self) -> usize {
        self.index_builds_stopped.load(Ordering::Relaxed)
    }

    fn fence_begins(&self) -> usize {
        self.fence_begins.load(Ordering::Relaxed)
    }

    fn compactions_scheduled(&self) -> usize {
        self.compactions_scheduled.load(Ordering::Relaxed)
    }
}

struct TestRegion {
    env: TestEnv,
    /// The storage of the WAL of every node.
    wal_store: ObjectStore,
    log_store: Arc<ObjectStoreLogStore>,
    engine: MitoEngine,
    listener: Arc<TailReplayListener>,
    region_id: RegionId,
    table_dir: String,
    path_type: PathType,
    /// The WAL entries holding rows `[0, 3)` and `[3, 6)`.
    entries: [EntryId; 2],
}

impl TestRegion {
    /// Creates a region on the object store WAL of node [NODE_ID], with leases when
    /// `leased`, and writes rows `[0, 3)` and `[3, 6)` in two WAL entries.
    async fn new(prefix: &str, leased: bool, mock_layer: Option<MockLayer>) -> Self {
        let config = MitoConfig::default();
        Self::build(prefix, leased, mock_layer, None, config, Some(NODE_ID)).await
    }

    /// As [Self::new] with leases, for a region at a metadata path, as the metadata region of a
    /// metric engine table, with `wal_layer` over the WAL storage of every node.
    async fn metadata(prefix: &str, wal_layer: Option<MockLayer>) -> Self {
        Self::build_at(
            prefix,
            true,
            None,
            wal_layer,
            MitoConfig::default(),
            Some(NODE_ID),
            PathType::Metadata,
        )
        .await
    }

    /// As [Self::new], with `wal_layer` over the WAL storage of every node.
    async fn with_wal_layer(
        prefix: &str,
        leased: bool,
        mock_layer: Option<MockLayer>,
        wal_layer: Option<MockLayer>,
    ) -> Self {
        let config = MitoConfig::default();
        Self::build(prefix, leased, mock_layer, wal_layer, config, Some(NODE_ID)).await
    }

    /// As [Self::new] without leases, with an engine of `config`.
    async fn with_config(prefix: &str, mock_layer: Option<MockLayer>, config: MitoConfig) -> Self {
        Self::build(prefix, false, mock_layer, None, config, Some(NODE_ID)).await
    }

    async fn build(
        prefix: &str,
        leased: bool,
        mock_layer: Option<MockLayer>,
        wal_layer: Option<MockLayer>,
        config: MitoConfig,
        node_id: Option<u64>,
    ) -> Self {
        Self::build_at(
            prefix,
            leased,
            mock_layer,
            wal_layer,
            config,
            node_id,
            PathType::Bare,
        )
        .await
    }

    /// As [Self::build], for a region at a path of `path_type`.
    async fn build_at(
        prefix: &str,
        leased: bool,
        mock_layer: Option<MockLayer>,
        wal_layer: Option<MockLayer>,
        config: MitoConfig,
        node_id: Option<u64>,
        path_type: PathType,
    ) -> Self {
        let mut env = TestEnv::with_prefix(prefix).await;
        if let Some(node_id) = node_id {
            env = env.with_node_id(node_id);
        }
        if let Some(mock_layer) = mock_layer {
            env = env.with_mock_layer(mock_layer);
        }
        let mut wal_store = ObjectStore::new(Memory::default()).unwrap();
        if let Some(wal_layer) = wal_layer {
            wal_store = wal_store.layer(wal_layer);
        }
        let log_store = ObjectStoreLogStore::try_new(
            wal_store.clone(),
            &wal_config(),
            NODE_ID,
            FIXED_DIRECTORY_GENERATION,
        )
        .await
        .unwrap();
        let listener = Arc::new(TailReplayListener::default());
        let engine = env
            .create_engine_with_log_store_and_time(
                config,
                log_store.clone(),
                Arc::new(StdTimeProvider),
                Some(listener.clone()),
            )
            .await;
        let region_id = RegionId::new(1, 1);
        let (table_dir, schema) = if leased {
            let (table_dir, schema, _) =
                create_leased_region_at(&engine, region_id, path_type).await;
            (table_dir, schema)
        } else {
            create_region_at(&engine, region_id, path_type).await
        };
        let mut entries = [0; 2];
        for (i, entry) in entries.iter_mut().enumerate() {
            put_range(&engine, region_id, &schema, i * 3, i * 3 + 3).await;
            *entry = engine
                .get_region(region_id)
                .unwrap()
                .version_control
                .current()
                .last_entry_id;
        }
        Self {
            env,
            wal_store,
            log_store,
            engine,
            listener,
            region_id,
            table_dir,
            path_type,
            entries,
        }
    }

    /// Records `tails` and reopens the region as a Follower, which replays none of them.
    async fn reopen_with_tails(&self, tails: Vec<PendingTail>) {
        self.reopen_with_edit(pending_tails_edit(tails)).await;
    }

    /// Commits `edit`, which records tails, and reopens the region as a Follower.
    async fn reopen_with_edit(&self, edit: RegionEdit) {
        commit_edit(&self.engine, self.region_id, edit).await;
        // The close does not wait for a checkpoint the commit started, whose files the open could
        // then read half written or miss.
        let region = self.engine.get_region(self.region_id).unwrap();
        let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
        manager.wait_for_pending_checkpoint().await;
        drop(manager);
        self.reopen().await;
    }

    /// Reopens the region as a Follower.
    async fn reopen(&self) {
        reopen_region_with(
            &self.engine,
            self.region_id,
            self.table_dir.clone(),
            self.path_type,
            false,
            wal_options(),
            false,
        )
        .await;
    }

    /// Writes rows `[6, 9)` to the WAL of [REMOTE_NODE_ID] and reopens the region with a tail of
    /// this node over rows `[0, 6)` and a tail of [REMOTE_NODE_ID] over the new rows. Returns the
    /// two tails.
    async fn reopen_with_own_and_remote_tails(&self) -> (PendingTail, PendingTail) {
        let remote_upto = self.write_remote_rows(self.region_id, 6, 9).await;
        let own = own_tail(0, self.entries[1], UptoKind::Reported);
        let remote = remote_tail(0, remote_upto, UptoKind::Reported);
        self.reopen_with_tails(vec![own.clone(), remote.clone()])
            .await;
        (own, remote)
    }

    fn promote(&self) {
        self.engine
            .set_region_role(self.region_id, RegionRole::Leader)
            .unwrap();
    }

    fn promote_with_lease(&self) {
        let now = Instant::now();
        self.engine
            .set_region_role_with_lease(
                self.region_id,
                RegionRole::Leader,
                now,
                now + Duration::from_secs(10),
                None,
            )
            .unwrap();
    }

    /// Asks the worker to replay the tails, as a role change that makes the region writable does.
    async fn start_replay(&self) {
        let request = WorkerRequest::Background {
            region_id: self.region_id,
            notify: BackgroundNotify::RegionBecameWritable,
        };
        self.engine
            .inner
            .workers
            .submit_to_worker(self.region_id, request)
            .await
            .unwrap();
    }

    /// Reopens the follower region as a new instance, through a catchup that finds a manifest
    /// version another writer published.
    async fn replace_follower(&self) {
        let mito_region = self.engine.get_region(self.region_id).unwrap();
        let store = self.env.get_object_store().unwrap();
        let version = next_manifest_version(&mito_region).await;
        publish_delta(
            &store,
            &self.region_dir(),
            version,
            encode_delta(nop_action()).await,
        )
        .await;
        let catchup = RegionRequest::Catchup(RegionCatchupRequest::default());
        self.engine
            .handle_request(self.region_id, catchup)
            .await
            .unwrap();
        assert!(is_replaced(&self.engine, &mito_region));
    }

    async fn catchup(&self) {
        self.catchup_with_entry_id(None).await;
    }

    /// Makes the region writable through a catchup that carries `entry_id` as the last entry id
    /// its source reported.
    async fn catchup_with_entry_id(&self, entry_id: Option<EntryId>) {
        let catchup = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            entry_id,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            ..Default::default()
        });
        self.engine
            .handle_request(self.region_id, catchup)
            .await
            .unwrap();
    }

    /// Writes rows `[start, end)` of `region_id` to the WAL of [REMOTE_NODE_ID] in one entry
    /// with the sequence 100, and returns the entry id.
    async fn write_remote_rows(&self, region_id: RegionId, start: usize, end: usize) -> EntryId {
        self.write_remote_rows_after(region_id, start, end, None)
            .await
    }

    /// As [Self::write_remote_rows], first handing the region over to [REMOTE_NODE_ID] above
    /// `handoff` in the same log store session if it is set.
    async fn write_remote_rows_after(
        &self,
        region_id: RegionId,
        start: usize,
        end: usize,
        handoff: Option<EntryId>,
    ) -> EntryId {
        let store = ObjectStoreLogStore::try_new(
            self.wal_store.clone(),
            &wal_config(),
            REMOTE_NODE_ID,
            FIXED_DIRECTORY_GENERATION,
        )
        .await
        .unwrap();
        let provider = Provider::object_store_provider(region_id, remote_prefix());
        if let Some(entry_id) = handoff {
            store.handoff(&provider, entry_id).await.unwrap();
        }
        let request = CreateRequestBuilder::new().build();
        let entry = WalEntry {
            mutations: vec![Mutation {
                op_type: OpType::Put as i32,
                sequence: 100,
                rows: Some(Rows {
                    schema: rows_schema(&request),
                    rows: build_rows(start, end),
                }),
                write_hint: None,
            }],
            bulk_entries: vec![],
        };
        let mut writer = Wal::new(store.clone()).writer();
        writer.add_entry(region_id, 0, &entry, &provider).unwrap();
        let response = writer.write_to_wal().await.unwrap();
        store.stop().await.unwrap();
        response.last_entry_ids[&region_id]
    }

    /// Writes an entry of the region that does not decode to the WAL of [REMOTE_NODE_ID], and
    /// returns its id.
    async fn write_remote_garbage(&self) -> EntryId {
        let store = ObjectStoreLogStore::try_new(
            self.wal_store.clone(),
            &wal_config(),
            REMOTE_NODE_ID,
            FIXED_DIRECTORY_GENERATION,
        )
        .await
        .unwrap();
        let provider = Provider::object_store_provider(self.region_id, remote_prefix());
        let entry = store
            .entry(vec![0xff; 16], 0, self.region_id, &provider)
            .unwrap();
        let response = store.append_batch(vec![entry]).await.unwrap();
        store.stop().await.unwrap();
        response.last_entry_ids[&self.region_id]
    }

    /// Reopens the region with a tail in the WAL of [REMOTE_NODE_ID], deletes that WAL and
    /// promotes the region, so its replay keeps failing.
    async fn start_failing_remote_replay(&self) {
        let last = self.write_remote_rows(self.region_id, 6, 9).await;
        self.reopen_with_tails(vec![remote_tail(0, last, UptoKind::Reported)])
            .await;
        self.delete_remote_objects().await;
        self.catchup().await;
    }

    /// Deletes every object of the WAL of [REMOTE_NODE_ID], so reading it fails.
    async fn delete_remote_objects(&self) {
        let objects = self
            .wal_store
            .list(&format!("{}/objects/", remote_prefix()))
            .await
            .unwrap();
        for object in objects {
            self.wal_store.delete(object.path()).await.unwrap();
        }
    }

    /// Returns the bound a takeover would record for the WAL of [REMOTE_NODE_ID].
    async fn remote_listed_bound(&self) -> EntryId {
        let readers = ObjectStoreWalReaders::new(self.wal_store.clone());
        let prefix = NodeWalPrefix::try_new(&remote_prefix()).unwrap();
        readers
            .reader(&prefix)
            .unwrap()
            .list_upper_bound(self.region_id)
            .await
            .unwrap()
    }

    /// Writes 99 to the row of key "6", which [Self::write_remote_rows] also writes.
    async fn overwrite_remote_row(&self) {
        let rows = Rows {
            schema: rows_schema(&CreateRequestBuilder::new().build()),
            rows: build_rows_for_key("6", 6, 7, 99),
        };
        put_rows(&self.engine, self.region_id, rows).await;
    }

    /// Returns whether a scan sees the value [Self::overwrite_remote_row] wrote.
    async fn sees_overwrite(&self) -> bool {
        let request = ScanRequest::default();
        let stream = self.engine.scan_to_stream(self.region_id, request).await;
        let batches = RecordBatches::try_collect(stream.unwrap()).await.unwrap();
        batches.pretty_print().unwrap().contains("99.0")
    }

    async fn discard_pending_tails(&self, node_id: u64) -> Result<usize, BoxedError> {
        let request =
            RegionRequest::DiscardPendingTails(RegionDiscardPendingTailsRequest { node_id });
        let response = self.engine.handle_request(self.region_id, request).await?;
        Ok(response.affected_rows)
    }

    /// Flushes this node's rows, records a listed tail of [REMOTE_NODE_ID] whose bound lies
    /// above every entry of both nodes, loses that node's WAL and makes the region writable
    /// through a catchup that carries `reported_entry_id`, so the replay keeps failing. Returns
    /// the bound.
    async fn start_lost_listed_tail(&self, reported_entry_id: Option<EntryId>) -> EntryId {
        // Rows of the region stay readable after a reopen from a flushed entry id at the bound.
        flush_region(&self.engine, self.region_id, None).await;
        self.write_remote_rows(self.region_id, 6, 9).await;
        // A listed bound may name no entry. It lies many objects above every entry, so later
        // writes of this node reach it only once its sequence floor is raised past it.
        let upto = self.remote_listed_bound().await.max(self.entries[1]) + (1 << 30);
        self.reopen_with_tails(vec![remote_tail(0, upto, UptoKind::Listed)])
            .await;
        self.delete_remote_objects().await;
        self.catchup_with_entry_id(reported_entry_id).await;
        wait_until(|| self.listener.failed()).await;
        upto
    }

    /// Stops the engine and its log store as a crash of the process would, then opens the
    /// region on a new engine over a new log store on the same storage.
    async fn crash_and_open(self) -> Result<RegionResponse, BoxedError> {
        let TestRegion {
            mut env,
            wal_store,
            log_store,
            engine,
            region_id,
            table_dir,
            path_type,
            ..
        } = self;
        log_store.crash().await;
        engine.stop().await.unwrap();
        drop(engine);
        let released = Arc::downgrade(&log_store);
        drop(log_store);
        wait_until(|| released.strong_count() == 0).await;
        let log_store = ObjectStoreLogStore::try_new(
            wal_store,
            &wal_config(),
            NODE_ID,
            FIXED_DIRECTORY_GENERATION,
        )
        .await
        .unwrap();
        let engine = env
            .create_engine_with_log_store_and_time(
                MitoConfig::default(),
                log_store,
                Arc::new(StdTimeProvider),
                None,
            )
            .await;
        let request = RegionRequest::Open(RegionOpenRequest {
            engine: String::new(),
            table_dir,
            options: wal_options(),
            skip_wal_replay: false,
            path_type,
            checkpoint: None,
            requirements: Default::default(),
        });
        engine.handle_request(region_id, request).await
    }

    fn version(&self) -> VersionRef {
        self.engine.get_region(self.region_id).unwrap().version()
    }

    fn has_pending_tails(&self) -> bool {
        self.version().has_pending_tails()
    }

    async fn wait_until_replayed(&self) {
        wait_until(|| !self.has_pending_tails()).await;
    }

    fn region_dir(&self) -> String {
        region_dir_from_table_dir(&self.table_dir, self.region_id, self.path_type)
    }

    async fn stored_ssts(&self) -> usize {
        count_ssts(&self.env.get_object_store().unwrap(), &self.region_dir()).await
    }

    async fn stored_sst_names(&self) -> Vec<String> {
        let store = self.env.get_object_store().unwrap();
        let entries = store.list(&self.region_dir()).await.unwrap();
        entries
            .iter()
            .map(|entry| entry.name().to_string())
            .filter(|name| name.ends_with(".parquet"))
            .collect()
    }
}

fn own_tail(after: EntryId, upto: EntryId, upto_kind: UptoKind) -> PendingTail {
    PendingTail {
        node_id: NODE_ID,
        after,
        upto,
        upto_kind,
    }
}

fn remote_tail(after: EntryId, upto: EntryId, upto_kind: UptoKind) -> PendingTail {
    PendingTail {
        node_id: REMOTE_NODE_ID,
        ..own_tail(after, upto, upto_kind)
    }
}

fn remote_prefix() -> String {
    wal_config().node_prefix(REMOTE_NODE_ID, FIXED_DIRECTORY_GENERATION)
}

#[tokio::test]
async fn test_replays_own_tail_after_reopen() {
    let region = TestRegion::new("tail-replay-own", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    let version = region.version();
    assert_eq!(0, version.memtables.num_rows());

    region.promote();
    region.wait_until_replayed().await;

    let version = region.version();
    assert_eq!(1, version.ssts.levels()[0].files.len());
    assert!(
        !version.ssts.levels()[0]
            .files()
            .next()
            .unwrap()
            .dedup_marker_trusted()
    );
    assert_eq!(region.entries[1], version.flushed_entry_id);
    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
    // The commit released the replayed WAL.
    assert!(
        stored_entry_ids(&region.log_store, region.region_id)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn test_tail_commit_advances_flushed_sequence() {
    let region = TestRegion::new("tail-replay-sequence", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;

    region.promote();
    region.wait_until_replayed().await;

    let version = region.version();
    assert_eq!(6, version.flushed_sequence);
}

#[tokio::test]
async fn test_each_tail_has_its_own_ssts() {
    let region = TestRegion::new("tail-replay-two-tails", false, None).await;
    let [first, second] = region.entries;
    region
        .reopen_with_tails(vec![
            own_tail(0, first, UptoKind::Reported),
            own_tail(first, second, UptoKind::Reported),
        ])
        .await;

    region.promote();
    region.wait_until_replayed().await;

    let version = region.version();
    let files = &version.ssts.levels()[0].files;
    assert_eq!(2, files.len());
    let mut num_rows = files
        .values()
        .map(|file| file.meta_ref().num_rows)
        .collect::<Vec<_>>();
    num_rows.sort();
    assert_eq!(vec![3, 3], num_rows);
}

#[tokio::test]
async fn test_own_listed_tail_is_cleared_without_lease() {
    let region = TestRegion::new("tail-replay-own-listed", false, None).await;
    let upto = region.entries[1] + 1000;
    region
        .reopen_with_tails(vec![own_tail(0, upto, UptoKind::Listed)])
        .await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.state_control().promote_after_catchup(None));

    region.start_replay().await;
    region.wait_until_replayed().await;

    let version = region.version();
    assert_eq!(region.entries[1], version.flushed_entry_id);
    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
}

#[tokio::test]
async fn test_reported_tail_must_reach_its_upto() {
    let region = TestRegion::new("tail-replay-missing-upto", false, None).await;
    let upto = region.entries[1] + 1;
    region
        .reopen_with_tails(vec![own_tail(0, upto, UptoKind::Reported)])
        .await;

    region.promote();
    wait_until(|| region.listener.failed_with(StatusCode::StorageUnavailable)).await;

    assert!(region.has_pending_tails());
}

#[tokio::test]
async fn test_remote_tail_fails_on_log_store_reading_no_other_node() {
    let mut env = TestEnv::with_prefix("tail-replay-raft-engine")
        .await
        .with_node_id(NODE_ID);
    let listener = Arc::new(TailReplayListener::default());
    let engine = env
        .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
        .await;
    let region_id = RegionId::new(1, 1);
    let request = RegionRequest::Create(CreateRequestBuilder::new().build());
    engine.handle_request(region_id, request).await.unwrap();
    let tails = vec![remote_tail(0, 1, UptoKind::Listed)];
    set_pending_tails(&engine, region_id, tails.clone()).await;

    // The Raft engine log store cannot read another node's WAL.
    let notify = BackgroundNotify::RegionBecameWritable;
    let request = WorkerRequest::Background { region_id, notify };
    let workers = &engine.inner.workers;
    workers.submit_to_worker(region_id, request).await.unwrap();
    wait_until(|| listener.failed_with(StatusCode::Unsupported)).await;

    let region = engine.get_region(region_id).unwrap();
    assert_eq!(tails, region.version().pending_tails);
}

#[rstest]
#[case::reported(UptoKind::Reported)]
#[case::listed(UptoKind::Listed)]
#[tokio::test]
async fn test_tail_read_stops_at_its_upto(#[case] upto_kind: UptoKind) {
    let region = TestRegion::new("tail-replay-stop-at-upto", false, None).await;
    // The object store WAL keeps an entry's position in the low 20 bits, so the listed bound
    // is the last id of the first entry's object and names no entry.
    let upto = match upto_kind {
        UptoKind::Reported => region.entries[0],
        UptoKind::Listed => region.entries[0] | ((1 << 20) - 1),
    };
    region
        .reopen_with_tails(vec![own_tail(0, upto, upto_kind)])
        .await;
    // Makes the entry after the tail unreadable.
    let prefix = wal_config().node_prefix(NODE_ID, FIXED_DIRECTORY_GENERATION);
    let objects = region
        .wal_store
        .list(&format!("{prefix}/objects/"))
        .await
        .unwrap();
    let last = objects.iter().map(|entry| entry.path()).max().unwrap();
    region.wal_store.delete(last).await.unwrap();

    region.promote();
    region.wait_until_replayed().await;

    assert_eq!(region.entries[0], region.version().flushed_entry_id);
}

/// With write leases the replayed tail is published while the region awaits its Leader lease,
/// and the compaction its commit could not start starts when the lease ends the wait.
#[rstest]
#[case::without_write_lease(false)]
#[case::awaiting_leader_lease(true)]
#[tokio::test]
async fn test_catchup_replays_remote_reported_tail(#[case] leased: bool) {
    let region = TestRegion::new("tail-replay-remote-reported", leased, None).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    region
        .reopen_with_tails(vec![remote_tail(0, last, UptoKind::Reported)])
        .await;
    // The catchup lets the region write until the node's deadline.
    if leased {
        region
            .engine
            .renew_node_lease(Instant::now() + Duration::from_secs(10));
    }

    region.catchup().await;
    region.wait_until_replayed().await;

    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert_eq!(leased, mito_region.state_control().awaits_leader_lease());
    assert_eq!(last, region.version().flushed_entry_id);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
    if leased {
        // The worker reports the replay's end after it handled the commit and its compaction.
        wait_until(|| region.listener.ended() == 1).await;
        assert_eq!(0, region.listener.compactions_scheduled());
        region.promote_with_lease();
    }
    wait_until(|| region.listener.compactions_scheduled() == 1).await;
}

/// A tail replay that commits while the region awaits its Leader lease starts no checkpoint,
/// which could clean up versions the previous leader may still need.
#[tokio::test]
async fn test_tail_commit_awaiting_leader_lease_starts_no_checkpoint() {
    let config = MitoConfig {
        manifest_checkpoint_distance: 1,
        ..Default::default()
    };
    let region = TestRegion::build(
        "tail-replay-no-checkpoint",
        true,
        None,
        None,
        config,
        Some(NODE_ID),
    )
    .await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    region
        .reopen_with_tails(vec![remote_tail(0, last, UptoKind::Reported)])
        .await;
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(10));
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let manager = mito_region.region_ctx.manifest_lock_for_test().read().await;
    let (version, checkpoint) = (
        manager.last_version(),
        manager.checkpointer().last_checkpoint_version(),
    );
    drop(manager);

    region.catchup().await;
    region.wait_until_replayed().await;

    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.state_control().awaits_leader_lease());
    let manager = mito_region.region_ctx.manifest_lock_for_test().read().await;
    assert!(manager.last_version() > version);
    assert_eq!(checkpoint, manager.checkpointer().last_checkpoint_version());
    assert!(!manager.checkpointer().is_doing_checkpoint());
}

#[tokio::test]
async fn test_missing_reported_object_fails_until_restored() {
    let region = TestRegion::new("tail-replay-missing-object", false, None).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    region
        .reopen_with_tails(vec![remote_tail(0, last, UptoKind::Reported)])
        .await;
    let objects = region
        .wal_store
        .list(&format!("{}/objects/", remote_prefix()))
        .await
        .unwrap();
    let path = objects
        .iter()
        .map(|entry| entry.path())
        .max()
        .unwrap()
        .to_string();
    let bytes = region.wal_store.read(&path).await.unwrap();
    region.wal_store.delete(&path).await.unwrap();

    region.catchup().await;
    wait_until(|| {
        region
            .listener
            .failed_naming("does not hold the history of region")
    })
    .await;
    assert!(region.has_pending_tails());
    region.wal_store.write(&path, bytes).await.unwrap();
    region.wait_until_replayed().await;

    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

#[tokio::test]
async fn test_failed_round_deletes_chunks_of_earlier_tails() {
    let region = TestRegion::new("tail-replay-failed-round", false, None).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    region
        .reopen_with_tails(vec![
            own_tail(0, region.entries[1], UptoKind::Reported),
            remote_tail(0, last, UptoKind::Reported),
        ])
        .await;
    let objects = region
        .wal_store
        .list(&format!("{}/objects/", remote_prefix()))
        .await
        .unwrap();
    let path = objects[objects.len() - 1].path().to_string();
    let bytes = region.wal_store.read(&path).await.unwrap();
    region.wal_store.delete(&path).await.unwrap();

    region.catchup().await;
    // The round wrote the own tail's chunk before the remote read failed.
    wait_until(|| region.listener.failed()).await;
    assert_eq!(0, region.stored_ssts().await);
    region.wal_store.write(&path, bytes).await.unwrap();
    region.wait_until_replayed().await;

    assert_eq!(2, region.stored_ssts().await);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

#[tokio::test]
async fn test_remote_listed_tail_shrinks_until_leader_lease() {
    let region = TestRegion::new("tail-replay-remote-listed", false, None).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    let upto = region.remote_listed_bound().await;
    region
        .reopen_with_tails(vec![remote_tail(0, upto, UptoKind::Listed)])
        .await;

    region.catchup().await;
    let shrunk = vec![remote_tail(last, upto, UptoKind::Listed)];
    wait_until(|| region.version().pending_tails == shrunk).await;
    assert_eq!(last, region.version().flushed_entry_id);
    region.promote_with_lease();
    region.wait_until_replayed().await;

    assert_eq!(last, region.version().flushed_entry_id);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

#[tokio::test]
async fn test_unread_remote_listed_tail_waits_for_leader_lease() {
    let region = TestRegion::new("tail-replay-remote-idle", false, None).await;
    region.write_remote_rows(RegionId::new(1, 2), 0, 1).await;
    let upto = region.remote_listed_bound().await;
    region
        .reopen_with_tails(vec![remote_tail(0, upto, UptoKind::Listed)])
        .await;
    let version = next_manifest_version(&region.engine.get_region(region.region_id).unwrap()).await;

    region.catchup().await;
    // The catchup reopens the region.
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    // A second check means the empty read is done and the replay keeps waiting.
    wait_until(|| region.listener.lease_checks() >= 2).await;
    assert!(region.has_pending_tails());
    assert_eq!(version, next_manifest_version(&mito_region).await);
    // The replay waits for the lease instead of ending and starting again.
    assert_eq!(0, region.listener.ended());
    // Without write leases a StagingLeader lease is not the Leader lease the replay waits for.
    let now = Instant::now();
    region
        .engine
        .set_region_role_with_lease(
            region.region_id,
            RegionRole::StagingLeader,
            now,
            now + Duration::from_secs(10),
            None,
        )
        .unwrap();
    let checks = region.listener.lease_checks();
    wait_until(|| region.listener.lease_checks() >= checks + 2).await;
    assert!(region.has_pending_tails());
    assert_eq!(version, next_manifest_version(&mito_region).await);
    region.promote_with_lease();
    region.wait_until_replayed().await;

    assert_eq!(version + 1, next_manifest_version(&mito_region).await);
    assert_eq!(0, region.version().flushed_entry_id);
}

#[tokio::test]
async fn test_writes_after_replay_win_over_replayed_rows() {
    let region = TestRegion::new("tail-replay-later-writes", false, None).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    region
        .reopen_with_tails(vec![remote_tail(0, last, UptoKind::Reported)])
        .await;
    region.catchup().await;
    region.wait_until_replayed().await;

    region.overwrite_remote_row().await;

    assert!(region.sees_overwrite().await);
}

#[tokio::test]
async fn test_writes_during_replay_win_over_replayed_rows() {
    let region = TestRegion::new("tail-replay-earlier-writes", false, None).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    // Whatever records tails raises the committed sequence to theirs (100 to 102) and leaves
    // this node no unflushed entry at or below theirs: later writes win and stay in the WAL.
    flush_region(&region.engine, region.region_id, None).await;
    let edit = RegionEdit {
        committed_sequence: Some(102),
        ..pending_tails_edit(vec![remote_tail(0, last, UptoKind::Reported)])
    };
    region.reopen_with_edit(edit).await;
    region.listener.hold_from(1);
    region.catchup().await;
    wait_until(|| region.listener.commits() == 1).await;

    region.overwrite_remote_row().await;
    region.listener.hold_from(0);
    region.wait_until_replayed().await;

    assert!(region.sees_overwrite().await);
    region.reopen_with_tails(vec![]).await;
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
    assert!(region.sees_overwrite().await);
}

#[tokio::test]
async fn test_create_reopening_region_replays_tails() {
    let region = TestRegion::new("tail-replay-create", false, None).await;
    let tail = own_tail(0, region.entries[1], UptoKind::Reported);
    set_pending_tails(&region.engine, region.region_id, vec![tail]).await;
    let close = RegionRequest::Close(RegionCloseRequest::default());
    region
        .engine
        .handle_request(region.region_id, close)
        .await
        .unwrap();

    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .build();
    region
        .engine
        .handle_request(region.region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    region.wait_until_replayed().await;

    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
}

#[tokio::test]
async fn test_direct_promotion_counts_as_leader_lease() {
    let region = TestRegion::new("tail-replay-direct-promotion", false, None).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    let upto = region.remote_listed_bound().await;
    region
        .reopen_with_tails(vec![remote_tail(0, upto, UptoKind::Listed)])
        .await;
    region.catchup().await;
    let shrunk = vec![remote_tail(last, upto, UptoKind::Listed)];
    wait_until(|| region.version().pending_tails == shrunk).await;
    // Setting a leader to Leader promotes nothing, so it is no lease.
    region.promote();
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(
        mito_region
            .state_control()
            .has_unconfirmed_catchup_promotion()
    );

    region
        .engine
        .set_region_role(region.region_id, RegionRole::Follower)
        .unwrap();
    region.promote();
    region.wait_until_replayed().await;
}

#[tokio::test]
async fn test_leased_first_round_clears_remote_listed_tail() {
    let region = TestRegion::new("tail-replay-leased-listed", false, None).await;
    region.write_remote_rows(region.region_id, 6, 9).await;
    let upto = region.remote_listed_bound().await;
    region
        .reopen_with_tails(vec![remote_tail(0, upto, UptoKind::Listed)])
        .await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;

    // No catchup promoted this instance, so it counts as leased and no commit keeps part of
    // the tail.
    region.promote();
    region.wait_until_replayed().await;

    assert_eq!(version + 1, next_manifest_version(&mito_region).await);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

#[tokio::test]
async fn test_replay_fills_columns_added_after_the_tail() {
    let region = TestRegion::new("tail-replay-alter", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    // Writable without asking the worker to replay, so the ALTER runs first.
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    mito_region.set_role(RegionRole::Leader);
    let add_column = RegionRequest::Alter(RegionAlterRequest {
        kind: add_field(None),
    });
    region
        .engine
        .handle_request(region.region_id, add_column)
        .await
        .unwrap();

    region.start_replay().await;
    region.wait_until_replayed().await;

    let stream = region
        .engine
        .scan_to_stream(region.region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let nulls = batches
        .iter()
        .map(|batch| batch.column_by_name("field_1").unwrap().null_count())
        .sum::<usize>();
    assert_eq!(6, nulls);
}

#[tokio::test]
async fn test_truncate_after_tail_commit_keeps_flushed_entry_id() {
    let region = TestRegion::new("tail-replay-truncate", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    region.promote();
    region.wait_until_replayed().await;

    region
        .engine
        .handle_request(
            region.region_id,
            RegionRequest::Truncate(RegionTruncateRequest::All),
        )
        .await
        .unwrap();

    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let manifest = mito_region.region_ctx.manifest().await;
    assert_eq!(region.entries[1], manifest.flushed_entry_id);
}

#[tokio::test]
async fn test_tail_commit_conflict_reloads_region() {
    let region = TestRegion::new("tail-replay-conflict", true, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    let old = region.engine.get_region(region.region_id).unwrap();
    publish_delta(
        &region.env.get_object_store().unwrap(),
        &region.region_dir(),
        next_manifest_version(&old).await,
        encode_delta(nop_action()).await,
    )
    .await;

    region.promote_with_lease();
    wait_until(|| is_replaced(&region.engine, &old)).await;

    assert_eq!(1, region.listener.ended());
    assert!(region.has_pending_tails());
    assert_eq!(1, region.stored_ssts().await);
}

/// Lets the first write of a manifest delta land, then fails it as if its response was lost.
fn lose_delta_response(version: Arc<AtomicU64>) -> MockLayer {
    let armed = Arc::new(AtomicBool::new(true));
    MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _args, inner| {
            let target = delta_file(version.load(Ordering::Relaxed));
            if path.contains(&target) && armed.swap(false, Ordering::Relaxed) {
                Box::new(LostResponseWriter { inner })
            } else {
                inner
            }
        }))
        .build()
        .unwrap()
}

struct LostResponseWriter {
    inner: Writer,
}

impl Write for LostResponseWriter {
    async fn write(&mut self, bs: Buffer) -> MockResult<()> {
        self.inner.write(bs).await
    }

    async fn close(&mut self) -> MockResult<Metadata> {
        self.inner.close().await?;
        Err(MockError::new(ErrorKind::Unexpected, "response lost"))
    }

    async fn abort(&mut self) -> MockResult<()> {
        self.inner.abort().await
    }
}

#[tokio::test]
async fn test_tail_commit_with_unknown_result_is_retried() {
    let version = Arc::new(AtomicU64::new(u64::MAX));
    let region = TestRegion::new(
        "tail-replay-unknown-commit",
        true,
        Some(lose_delta_response(version.clone())),
    )
    .await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    version.store(next_manifest_version(&mito_region).await, Ordering::Relaxed);

    region.promote_with_lease();
    region.wait_until_replayed().await;

    assert_eq!(2, region.listener.commits());
    assert_eq!(1, region.stored_ssts().await);
    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
}

#[tokio::test]
async fn test_uncertain_commit_is_retried_after_expired_lease() {
    let version = Arc::new(AtomicU64::new(u64::MAX));
    let region = TestRegion::new(
        "tail-replay-uncertain-expired",
        true,
        Some(lose_delta_response(version.clone())),
    )
    .await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    version.store(next_manifest_version(&mito_region).await, Ordering::Relaxed);
    region.listener.hold_from(2);
    region.promote_with_lease();
    // The first attempt lands but reports an error.
    wait_until(|| region.listener.commits() == 2).await;
    let expired = Instant::now() + Duration::from_secs(60);
    region.engine.freeze_lease_clock(expired);
    region.listener.hold_from(3);

    wait_until(|| region.listener.commits() == 3).await;
    region.engine.freeze_lease_clock(Instant::now());
    region.listener.hold_from(0);
    region.wait_until_replayed().await;

    assert!(!region.listener.failed());
    assert_eq!(1, region.stored_ssts().await);
    assert!(Arc::ptr_eq(
        &mito_region,
        &region.engine.get_region(region.region_id).unwrap()
    ));
}

#[tokio::test]
async fn test_closed_replay_keeps_chunks_of_uncertain_commit() {
    let version = Arc::new(AtomicU64::new(u64::MAX));
    let region = TestRegion::new(
        "tail-replay-uncertain-closed",
        true,
        Some(lose_delta_response(version.clone())),
    )
    .await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    version.store(next_manifest_version(&mito_region).await, Ordering::Relaxed);
    region.listener.hold_from(2);
    region.promote_with_lease();
    // The first attempt lands but reports an error, and the region closes before a retry.
    wait_until(|| region.listener.commits() == 2).await;
    let close = RegionRequest::Close(RegionCloseRequest::default());
    region
        .engine
        .handle_request(region.region_id, close)
        .await
        .unwrap();
    region.listener.hold_from(0);
    wait_until(|| region.listener.ended() == 1).await;

    assert_eq!(1, region.stored_ssts().await);
    region.reopen().await;
    assert!(!region.has_pending_tails());
    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
}

#[tokio::test]
async fn test_tail_commit_after_deadline_deletes_chunks() {
    let region = TestRegion::new("tail-replay-deadline", true, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    region.listener.hold_from(1);
    region.promote_with_lease();
    wait_until(|| region.listener.commits() == 1).await;
    assert_eq!(1, region.stored_ssts().await);

    region
        .engine
        .freeze_lease_clock(Instant::now() + Duration::from_secs(60));
    region.listener.hold_from(0);
    wait_until(|| region.listener.failed_with(StatusCode::RegionNotReady)).await;
    region
        .engine
        .set_region_role(region.region_id, RegionRole::Follower)
        .unwrap();
    wait_until(|| region.listener.ended() == 1).await;

    assert!(region.has_pending_tails());
    assert_eq!(0, region.stored_ssts().await);
}

#[derive(Debug)]
enum Stop {
    Downgrade,
    Close,
    Drop,
}

#[rstest]
#[case::downgrade(Stop::Downgrade)]
#[case::close(Stop::Close)]
#[case::drop(Stop::Drop)]
#[tokio::test]
async fn test_stopping_region_cancels_replay(#[case] stop: Stop) {
    let region = TestRegion::new("tail-replay-cancel", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    region.listener.hold_from(1);
    region.promote();
    wait_until(|| region.listener.commits() == 1).await;

    match stop {
        Stop::Downgrade => {
            region
                .engine
                .set_region_role_state_gracefully(
                    region.region_id,
                    SettableRegionRoleState::Follower,
                )
                .await
                .unwrap();
        }
        Stop::Close => {
            region
                .engine
                .handle_request(
                    region.region_id,
                    RegionRequest::Close(RegionCloseRequest::default()),
                )
                .await
                .unwrap();
        }
        Stop::Drop => {
            region
                .engine
                .handle_request(
                    region.region_id,
                    RegionRequest::Drop(RegionDropRequest {
                        fast_path: false,
                        force: false,
                        partial_drop: false,
                    }),
                )
                .await
                .unwrap();
        }
    }
    region.listener.hold_from(0);
    wait_until(|| region.listener.ended() == 1).await;

    assert_eq!(1, region.listener.commits());
    assert_eq!(0, region.stored_ssts().await);
}

#[tokio::test]
async fn test_cancelled_replay_does_not_publish_after_promotion() {
    let region = TestRegion::new("tail-replay-cancel-promote", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    region.listener.hold_from(1);
    region.promote();
    wait_until(|| region.listener.commits() == 1).await;

    region
        .engine
        .set_region_role_state_gracefully(region.region_id, SettableRegionRoleState::Follower)
        .await
        .unwrap();
    region.promote();
    region.listener.hold_from(0);
    region.wait_until_replayed().await;

    assert_eq!(2, region.listener.commits());
}

/// A catchup of a writable region that awaits its Leader lease demotes it and cancels the tail
/// replay the first catchup started; the replay of the instance the catchup again replaced it
/// with commits instead.
#[tokio::test]
async fn test_catchup_again_cancels_replay_of_demoted_region() {
    let region = TestRegion::new("tail-replay-catchup-again", true, None).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    // The catchups replay nothing into the memtable, which stays empty.
    flush_region(&region.engine, region.region_id, None).await;
    region
        .reopen_with_tails(vec![remote_tail(0, last, UptoKind::Reported)])
        .await;
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(10));
    region.listener.hold_from(1);
    region.catchup().await;
    wait_until(|| region.listener.commits() == 1).await;
    let first = region.engine.get_region(region.region_id).unwrap();
    assert!(first.state_control().awaits_leader_lease());

    region.catchup().await;

    let caught_up = region.engine.get_region(region.region_id).unwrap();
    assert!(!Arc::ptr_eq(&first, &caught_up));
    region.listener.hold_from(0);
    region.wait_until_replayed().await;
    // The cancelled replay committed nothing, so the replay that the catchup again started did.
    assert_eq!(2, region.listener.commits());
}

#[rstest]
#[case::demoted(true)]
#[case::tails_changed(false)]
#[tokio::test]
async fn test_tail_commit_checks_role_and_tails_under_lock(#[case] demote: bool) {
    let region = TestRegion::new("tail-replay-locked-check", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    region.listener.hold_from(1);
    region.promote();
    wait_until(|| region.listener.commits() == 1).await;

    if demote {
        // The replay waits for the manifest lock while the region is demoted: a read held
        // here queues its write, which then fails a further read.
        let mito_region = region.engine.get_region(region.region_id).unwrap();
        let manager = mito_region.region_ctx.manifest_lock_for_test();
        let reading = manager.read().await;
        region.listener.hold_from(0);
        wait_until(|| manager.try_read().is_err()).await;
        region
            .engine
            .set_region_role(region.region_id, RegionRole::Follower)
            .unwrap();
        drop(reading);
    } else {
        set_pending_tails(&region.engine, region.region_id, vec![]).await;
        region.listener.hold_from(0);
    }
    wait_until(|| region.listener.ended() == 1).await;

    assert_eq!(1, region.listener.commits());
    assert_eq!(demote, region.has_pending_tails());
    assert_eq!(0, region.stored_ssts().await);
}

/// A commit notice that arrives after a sync rebuilt the version from a later manifest does
/// not bring back the tails that manifest cleared.
#[tokio::test]
async fn test_late_tail_commit_notice_keeps_synced_tails() {
    let region = TestRegion::new("tail-replay-late-notice", false, None).await;
    let replayed = vec![remote_tail(0, 10, UptoKind::Listed)];
    let shrunk = vec![remote_tail(5, 10, UptoKind::Listed)];
    // A sync expects a follower with empty memtables.
    flush_region(&region.engine, region.region_id, None).await;
    region.reopen_with_tails(shrunk.clone()).await;
    // A new leader clears the tails, and this node syncs its manifest.
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    let clear =
        RegionMetaActionList::with_action(RegionMetaAction::Edit(pending_tails_edit(vec![])));
    let store = region.env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region.region_dir(),
        version,
        encode_delta(clear).await,
    )
    .await;
    let manifest_info = RegionManifestInfo::mito(version, 0, 0);
    region
        .engine
        .sync_region(region.region_id, manifest_info.into())
        .await
        .unwrap();
    assert!(!region.has_pending_tails());

    // The notice of the replay that left `shrunk` arrives after the sync.
    let notify = BackgroundNotify::TailReplayCommitted {
        region: mito_region,
        edit: pending_tails_edit(shrunk),
        tails: replayed,
    };
    let request = WorkerRequest::Background {
        region_id: region.region_id,
        notify,
    };
    let workers = &region.engine.inner.workers;
    workers
        .submit_to_worker(region.region_id, request)
        .await
        .unwrap();
    // The worker handles the notice before this request, which keeps the version.
    region
        .engine
        .set_region_role_state_gracefully(region.region_id, SettableRegionRoleState::Follower)
        .await
        .unwrap();

    assert!(!region.has_pending_tails());
}

/// Parks every listing of a path `is_target` accepts once `stall` is set, and counts them.
fn stall_listings(
    is_target: fn(&str) -> bool,
    stall: Arc<AtomicBool>,
    stalled: Arc<AtomicUsize>,
) -> MockLayer {
    MockLayerBuilder::default()
        .lister_factory(Arc::new(move |path, _args, inner| {
            if is_target(path) && stall.load(Ordering::Relaxed) {
                stalled.fetch_add(1, Ordering::Relaxed);
                Box::new(StalledLister)
            } else {
                inner
            }
        }))
        .build()
        .unwrap()
}

/// Whether `path` is in the WAL of [REMOTE_NODE_ID].
fn is_remote_wal(path: &str) -> bool {
    path.starts_with(&remote_prefix())
}

/// Whether `path` is in a manifest directory.
fn is_manifest(path: &str) -> bool {
    path.contains("/manifest/")
}

struct StalledLister;

impl List for StalledLister {
    async fn next(&mut self) -> MockResult<Option<ListEntry>> {
        std::future::pending().await
    }
}

/// Counts the listings of the paths its layer targets and, while `held` is set, holds each until
/// `release` has a permit.
struct ListingGate {
    listed: AtomicUsize,
    held: AtomicBool,
    release: Semaphore,
}

impl ListingGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            listed: AtomicUsize::new(0),
            held: AtomicBool::new(false),
            release: Semaphore::new(0),
        })
    }

    fn layer(self: &Arc<Self>, is_target: fn(&str) -> bool) -> MockLayer {
        let gate = self.clone();
        MockLayerBuilder::default()
            .lister_factory(Arc::new(move |path, _args, inner| {
                if !is_target(path) {
                    return inner;
                }
                gate.listed.fetch_add(1, Ordering::Relaxed);
                if gate.held.load(Ordering::Relaxed) {
                    let gate = gate.clone();
                    Box::new(HeldLister { gate, inner })
                } else {
                    inner
                }
            }))
            .build()
            .unwrap()
    }

    fn listed(&self) -> usize {
        self.listed.load(Ordering::Relaxed)
    }
}

struct HeldLister {
    gate: Arc<ListingGate>,
    inner: Lister,
}

impl List for HeldLister {
    async fn next(&mut self) -> MockResult<Option<ListEntry>> {
        drop(self.gate.release.acquire().await);
        self.inner.next().await
    }
}

#[rstest]
#[case::close(false)]
#[case::engine_stop(true)]
#[tokio::test]
async fn test_stalled_remote_read_ends_when_region_stops(#[case] stop_engine: bool) {
    let stall = Arc::new(AtomicBool::new(false));
    let stalled = Arc::new(AtomicUsize::new(0));
    let layer = stall_listings(is_remote_wal, stall.clone(), stalled.clone());
    let region =
        TestRegion::with_wal_layer("tail-replay-stalled-read", false, None, Some(layer)).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    region
        .reopen_with_tails(vec![remote_tail(0, last, UptoKind::Reported)])
        .await;
    stall.store(true, Ordering::Relaxed);
    region.catchup().await;
    wait_until(|| stalled.load(Ordering::Relaxed) > 0).await;
    let replaying = Arc::downgrade(&region.engine.get_region(region.region_id).unwrap());

    if stop_engine {
        region.engine.stop().await.unwrap();
    } else {
        let close = RegionRequest::Close(RegionCloseRequest::default());
        region
            .engine
            .handle_request(region.region_id, close)
            .await
            .unwrap();
    }

    wait_until(|| replaying.strong_count() == 0).await;
}

#[tokio::test]
async fn test_replacing_region_cancels_its_replay() {
    let stall = Arc::new(AtomicBool::new(false));
    let stalled = Arc::new(AtomicUsize::new(0));
    let layer = stall_listings(is_remote_wal, stall.clone(), stalled.clone());
    let region = TestRegion::with_wal_layer("tail-replay-replaced", false, None, Some(layer)).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    region
        .reopen_with_tails(vec![remote_tail(0, last, UptoKind::Reported)])
        .await;
    stall.store(true, Ordering::Relaxed);
    region.promote();
    wait_until(|| stalled.load(Ordering::Relaxed) > 0).await;
    let replaying = Arc::downgrade(&region.engine.get_region(region.region_id).unwrap());

    // Demotes without telling the worker, so only the replacement cancels the replay.
    region
        .engine
        .get_region(region.region_id)
        .unwrap()
        .set_role(RegionRole::Follower);
    region.replace_follower().await;

    wait_until(|| replaying.strong_count() == 0).await;
}

#[tokio::test]
async fn test_commit_notice_of_replaced_instance_changes_nothing() {
    let region = TestRegion::new("tail-replay-replaced-notice", false, None).await;
    let tails = vec![own_tail(0, region.entries[1], UptoKind::Reported)];
    region.reopen_with_tails(tails.clone()).await;
    let old = region.engine.get_region(region.region_id).unwrap();
    region.replace_follower().await;

    let notify = BackgroundNotify::TailReplayCommitted {
        region: old.clone(),
        edit: pending_tails_edit(vec![]),
        tails: tails.clone(),
    };
    let request = WorkerRequest::Background {
        region_id: region.region_id,
        notify,
    };
    let workers = &region.engine.inner.workers;
    workers
        .submit_to_worker(region.region_id, request)
        .await
        .unwrap();
    // The worker handles the notice before this request, which keeps the version.
    region
        .engine
        .set_region_role_state_gracefully(region.region_id, SettableRegionRoleState::Follower)
        .await
        .unwrap();

    assert_eq!(tails, old.version().pending_tails);
    assert_eq!(tails, region.version().pending_tails);
}

/// Moves a writable leader to `busy`, Altering or Editing.
fn set_busy(region: &MitoRegion, busy: LeaderState) {
    match busy {
        LeaderState::ALTERING => region.state_control().begin_alter(),
        _ => region.state_control().begin_edit(false).map(|_| ()),
    }
    .unwrap();
}

#[rstest]
#[case::altering(LeaderState::ALTERING)]
#[case::editing(LeaderState::EDITING)]
#[tokio::test]
async fn test_replay_backs_off_while_busy(#[case] busy: LeaderState) {
    let region = TestRegion::new("tail-replay-busy", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    region.listener.hold_from(1);
    region.promote();
    wait_until(|| region.listener.commits() == 1).await;
    let chunks = region.stored_sst_names().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    set_busy(&mito_region, busy);

    region.listener.hold_from(0);
    wait_until(|| region.listener.commits() == 2).await;
    assert!(region.has_pending_tails());
    mito_region.state_control().finish_operation(busy);
    region.wait_until_replayed().await;

    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
    assert!(!region.listener.failed());
    // The retries commit the chunks written before the region became busy.
    assert_eq!(chunks, region.stored_sst_names().await);
}

#[tokio::test]
async fn test_replay_round_keeps_no_flushed_memtables() {
    let region = TestRegion::new("tail-replay-memtables", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    region.listener.hold_from(1);
    region.promote();
    wait_until(|| region.listener.commits() == 1).await;
    let memtables = Arc::downgrade(&region.version().memtables);

    region.overwrite_remote_row().await;
    flush_region(&region.engine, region.region_id, None).await;
    wait_until(|| memtables.strong_count() == 0).await;
    region.listener.hold_from(0);
    region.wait_until_replayed().await;
}

#[rstest]
#[case::altering(LeaderState::ALTERING)]
#[case::editing(LeaderState::EDITING)]
#[tokio::test]
async fn test_promotion_replays_tails_of_region_busy_meanwhile(#[case] busy: LeaderState) {
    let region = TestRegion::new("tail-replay-promote-busy", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    // The worker starts an ALTER or an edit between the promotion and its check of the role.
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    mito_region.set_role(RegionRole::Leader);
    set_busy(&mito_region, busy);
    region
        .engine
        .inner
        .notify_if_became_writable(&mito_region, Some(RegionState::Follower));

    wait_until(|| region.listener.commits() > 0).await;
    mito_region.state_control().finish_operation(busy);
    region.wait_until_replayed().await;
}

#[tokio::test]
async fn test_triggers_during_replay_start_no_second_one() {
    let region = TestRegion::new("tail-replay-repeated-trigger", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    region.listener.hold_from(1);
    region.promote();
    wait_until(|| region.listener.commits() == 1).await;
    // Every replay task holds the region.
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let holders = Arc::strong_count(&mito_region);

    region.start_replay().await;
    region.start_replay().await;
    // The worker handles both triggers before this request, which leaves the region writable.
    region
        .engine
        .set_region_role_state_gracefully(region.region_id, SettableRegionRoleState::Leader)
        .await
        .unwrap();
    // The graceful role change holds the region until its task ends.
    wait_until(|| Arc::strong_count(&mito_region) == holders).await;

    region.listener.hold_from(0);
    region.wait_until_replayed().await;
    assert_eq!(1, region.listener.commits());
}

#[tokio::test]
async fn test_replay_chunks_fire_sst_written_hook() {
    let mut env = TestEnv::with_prefix("tail-replay-hook")
        .await
        .with_node_id(NODE_ID);
    let wal_store = ObjectStore::new(Memory::default()).unwrap();
    let log_store = ObjectStoreLogStore::try_new(
        wal_store,
        &wal_config(),
        NODE_ID,
        FIXED_DIRECTORY_GENERATION,
    )
    .await
    .unwrap();
    let hook = Arc::new(MockRegionHook::new());
    let plugins = Plugins::new();
    plugins.insert(hook.clone() as RegionHookRef);
    let engine = env
        .create_engine_with_log_store_and_plugins(MitoConfig::default(), log_store, plugins)
        .await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_region(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let region = engine.get_region(region_id).unwrap();
    let last = region.version_control.current().last_entry_id;
    let tails = vec![own_tail(0, last, UptoKind::Reported)];
    commit_edit(&engine, region_id, pending_tails_edit(tails)).await;
    reopen_region(&engine, region_id, table_dir, false, wal_options()).await;

    let region = engine.get_region(region_id).unwrap();
    let registry = region.region_ctx.write_guard_registry.clone();
    let release = Arc::new(Semaphore::new(0));
    let written = hook.gate_next_sst_write(registry.clone(), release.clone());
    engine
        .set_region_role(region_id, RegionRole::Leader)
        .unwrap();
    let replayed: Vec<FileId> = tokio::time::timeout(Duration::from_secs(10), written)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(1, replayed.len());
    assert!(registry.is_registered(replayed[0]));
    assert!(
        region.version().ssts.levels()[0].files.is_empty(),
        "the replay must still be unpublished while the hook is parked"
    );

    release.add_permits(1);
    wait_until(|| region.version().ssts.levels()[0].files.len() == 1).await;
    assert!(
        region.version().ssts.levels()[0]
            .files
            .contains_key(&replayed[0])
    );
    // Nothing else wrote an SST: the region never flushed.
    assert_eq!(1, hook.sst_written_count.load(Ordering::Relaxed));
    assert!(
        !registry.is_registered(replayed[0]),
        "the published replay output releases its last write guard"
    );
}

#[tokio::test]
async fn test_replay_writes_chunk_when_memory_budget_is_exhausted() {
    // The replay budget is 8 KiB, whose 4 KiB pool a few hundred rows exceed. The engine flushes
    // at 32 KiB, above what the region itself writes.
    let config = MitoConfig {
        global_write_buffer_size: ReadableSize::kb(64),
        ..Default::default()
    };
    let region = TestRegion::with_config("tail-replay-chunk-budget", None, config).await;
    let first = region.write_remote_rows(region.region_id, 6, 300).await;
    let last = region.write_remote_rows(region.region_id, 300, 600).await;
    assert!(first < last);
    region
        .reopen_with_tails(vec![remote_tail(0, last, UptoKind::Reported)])
        .await;
    assert_eq!(0, region.stored_ssts().await);

    region.catchup().await;
    region.wait_until_replayed().await;

    // Each entry of the tail went to its own chunk.
    assert_eq!(2, region.version().ssts.levels()[0].files.len());
    assert_eq!(600, count_rows(&region.engine, region.region_id).await);
}

#[tokio::test]
async fn test_failed_replay_reloads_region_from_newer_manifest() {
    let region = TestRegion::new("tail-replay-failed-reload", false, None).await;
    region.start_failing_remote_replay().await;
    wait_until(|| region.listener.failed()).await;

    // Another writer clears the tails, which nothing can replay any more.
    let old = region.engine.get_region(region.region_id).unwrap();
    let action_list =
        RegionMetaActionList::with_action(RegionMetaAction::Edit(pending_tails_edit(vec![])));
    publish_delta(
        &region.env.get_object_store().unwrap(),
        &region.region_dir(),
        next_manifest_version(&old).await,
        encode_delta(action_list).await,
    )
    .await;
    wait_until(|| is_replaced(&region.engine, &old)).await;

    assert!(!region.has_pending_tails());
    assert_eq!(1, region.listener.ended());
    // The region's own rows survive the fence and the reload.
    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
}

/// With write leases the replay commits while the region awaits its Leader lease, and the lease
/// that ends the wait builds the index the replay could not publish. If the region is staging
/// then, the end of staging builds it.
#[rstest]
#[case::create_on_flush(true, false, false)]
#[case::no_create_on_flush(false, false, false)]
#[case::awaiting_leader_lease(true, true, false)]
#[case::leader_lease_in_staging(true, true, true)]
#[tokio::test]
async fn test_replayed_ssts_build_index_as_flushed(
    #[case] create_on_flush: bool,
    #[case] leased: bool,
    #[case] staging: bool,
) {
    let region = TestRegion::build(
        "tail-replay-index",
        leased,
        None,
        None,
        async_build_mode_config(create_on_flush),
        Some(NODE_ID),
    )
    .await;
    if leased {
        region
            .engine
            .renew_node_lease(Instant::now() + Duration::from_secs(10));
    }
    let region_id = RegionId::new(1, 2);
    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .build_with_index();
    let table_dir = request.table_dir.clone();
    region
        .engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let last = region.write_remote_rows(region_id, 0, 3).await;
    let tails = vec![remote_tail(0, last, UptoKind::Reported)];
    commit_edit(&region.engine, region_id, pending_tails_edit(tails)).await;
    reopen_region(&region.engine, region_id, table_dir, false, wal_options()).await;

    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    });
    region
        .engine
        .handle_request(region_id, catchup)
        .await
        .unwrap();
    let replayed = region.engine.get_region(region_id).unwrap();
    wait_until(|| !replayed.version().has_pending_tails()).await;
    if leased {
        assert!(replayed.state_control().awaits_leader_lease());
        // The worker handled the replay's commit before this request, and refused its build.
        let err = region
            .engine
            .handle_request(
                region_id,
                RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                err.as_any().downcast_ref::<Error>(),
                Some(Error::RegionLeaseNotReceived { .. })
            ),
            "{err:?}"
        );
        assert_eq!(region.listener.index_builds_stopped(), 0);
        let role = if staging {
            let request = RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::RejectAllWrites,
            });
            region
                .engine
                .handle_request(region_id, request)
                .await
                .unwrap();
            RegionRole::StagingLeader
        } else {
            RegionRole::Leader
        };
        let now = Instant::now();
        region
            .engine
            .set_region_role_with_lease(region_id, role, now, now + Duration::from_secs(10), None)
            .unwrap();
        if staging {
            // The end of the wait finds the region staging and builds nothing.
            wait_until(|| {
                region
                    .listener
                    .leader_lease_wait_ends
                    .load(Ordering::Acquire)
                    == 1
            })
            .await;
            assert_eq!(region.listener.index_builds_stopped(), 0);
            region
                .engine
                .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Leader)
                .await
                .unwrap();
        }
    }

    wait_until(|| region.listener.index_builds_stopped() == 1).await;
    let version = replayed.version();
    let files = &version.ssts.levels()[0].files;
    let has_index = files.values().any(|file| file.meta_ref().exists_index());
    assert_eq!(create_on_flush, has_index);
}

/// A role change outside the worker that stops the pass building the index the replay could not
/// publish, before it starts or after it admitted the build, and is undone before the save the
/// work ends with, leaves the pass due.
#[rstest]
#[case::before_pass(false)]
#[case::at_admission(true)]
#[tokio::test]
async fn test_missing_index_pass_stopped_by_role_change_stays_due(#[case] at_admission: bool) {
    let region = TestRegion::build(
        "tail-replay-index-role-change",
        true,
        None,
        None,
        async_build_mode_config(true),
        Some(NODE_ID),
    )
    .await;
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(10));
    let region_id = RegionId::new(1, 2);
    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .build_with_index();
    let table_dir = request.table_dir.clone();
    region
        .engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let last = region.write_remote_rows(region_id, 0, 3).await;
    let tails = vec![remote_tail(0, last, UptoKind::Reported)];
    commit_edit(&region.engine, region_id, pending_tails_edit(tails)).await;
    reopen_region(&region.engine, region_id, table_dir, false, wal_options()).await;
    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    });
    region
        .engine
        .handle_request(region_id, catchup)
        .await
        .unwrap();
    let replayed = region.engine.get_region(region_id).unwrap();
    wait_until(|| !replayed.version().has_pending_tails()).await;
    assert!(replayed.state_control().awaits_leader_lease());
    let listener = &region.listener;

    // The lease starts the work, and a demotion lands before the pass.
    let park = if at_admission {
        &listener.park_rebuild_admitted
    } else {
        &listener.park_deferred_work
    };
    park.arm();
    listener.park_backfill.arm();
    let now = Instant::now();
    region
        .engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            now,
            now + Duration::from_secs(10),
            None,
        )
        .unwrap();
    park.wait_entered().await;
    region
        .engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    park.release();
    // A request the worker handles after the stopped pass, which a follower refuses: no build,
    // no save.
    let build = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
    region
        .engine
        .handle_request(region_id, build)
        .await
        .unwrap_err();
    assert_eq!(listener.index_builds_stopped(), 0);
    assert_eq!(listener.backfill_saves.load(Ordering::Relaxed), 0);
    // A promotion before any save checks the region.
    let notified = listener.became_writable.load(Ordering::Acquire);
    region
        .engine
        .set_region_role(region_id, RegionRole::Leader)
        .unwrap();
    wait_until(|| listener.became_writable.load(Ordering::Acquire) > notified).await;
    listener.park_backfill.release();

    // The work runs once.
    wait_until(|| listener.index_builds_stopped() == 1).await;
    let version = replayed.version();
    let files = &version.ssts.levels()[0].files;
    assert!(files.values().any(|file| file.meta_ref().exists_index()));
    assert_eq!(listener.backfill_saves.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn test_stalled_manifest_check_ends_when_region_closes() {
    let stall = Arc::new(AtomicBool::new(false));
    let stalled = Arc::new(AtomicUsize::new(0));
    let layer = stall_listings(is_manifest, stall.clone(), stalled.clone());
    let region = TestRegion::new("tail-replay-stalled-check", false, Some(layer)).await;
    region.start_failing_remote_replay().await;
    // A failed round checks the manifest for an update, which stalls.
    stall.store(true, Ordering::Relaxed);
    wait_until(|| stalled.load(Ordering::Relaxed) > 0).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    // The stalled listing holds no manifest lock.
    let write = tokio::time::timeout(
        Duration::from_secs(5),
        mito_region.region_ctx.manifest_lock_for_test().write(),
    )
    .await
    .unwrap();
    drop(write);
    let replaying = Arc::downgrade(&mito_region);
    drop(mito_region);

    let close = RegionRequest::Close(RegionCloseRequest::default());
    tokio::time::timeout(
        Duration::from_secs(10),
        region.engine.handle_request(region.region_id, close),
    )
    .await
    .unwrap()
    .unwrap();

    wait_until(|| replaying.strong_count() == 0).await;
}

/// Parks the first SST write once `stall` is set, and counts the parked writes.
fn stall_first_sst_write(stall: Arc<AtomicBool>, stalled: Arc<AtomicUsize>) -> MockLayer {
    MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _args, inner| {
            if path.ends_with(".parquet") && stall.swap(false, Ordering::Relaxed) {
                stalled.fetch_add(1, Ordering::Relaxed);
                Box::new(StalledWriter)
            } else {
                inner
            }
        }))
        .build()
        .unwrap()
}

struct StalledWriter;

impl Write for StalledWriter {
    async fn write(&mut self, _bs: Buffer) -> MockResult<()> {
        std::future::pending().await
    }

    async fn close(&mut self) -> MockResult<Metadata> {
        std::future::pending().await
    }

    async fn abort(&mut self) -> MockResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn test_flush_runs_while_replay_writes_are_saturated() {
    let stall = Arc::new(AtomicBool::new(false));
    let stalled = Arc::new(AtomicUsize::new(0));
    let layer = stall_first_sst_write(stall.clone(), stalled.clone());
    // One replay SST write takes every replay write permit.
    let config = MitoConfig {
        max_background_flushes: 1,
        ..Default::default()
    };
    let region = TestRegion::with_config("tail-replay-saturated", Some(layer), config).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    region
        .reopen_with_tails(vec![remote_tail(0, last, UptoKind::Reported)])
        .await;
    stall.store(true, Ordering::Relaxed);
    region.catchup().await;
    wait_until(|| stalled.load(Ordering::Relaxed) == 1).await;

    // The memtable holds rows `[0, 6)`, which the reopen replayed from this node's WAL.
    tokio::time::timeout(
        Duration::from_secs(10),
        flush_region(&region.engine, region.region_id, None),
    )
    .await
    .unwrap();

    assert_eq!(1, region.stored_ssts().await);
    assert!(region.has_pending_tails());
}

#[tokio::test]
async fn test_replay_waiting_to_fence_ends_when_demoted() {
    let region = TestRegion::new("tail-replay-fence-wait", false, None).await;
    region.start_failing_remote_replay().await;
    wait_until(|| region.listener.failed()).await;

    // The next failed round finds the newer manifest and waits for the write lock behind
    // this read guard, unless the replay is cancelled.
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    let guard = mito_region.region_ctx.manifest_lock_for_test().read().await;
    publish_delta(
        &region.env.get_object_store().unwrap(),
        &region.region_dir(),
        version,
        encode_delta(nop_action()).await,
    )
    .await;
    wait_until(|| region.listener.fence_begins() == 1).await;
    // The worker cancels the replay before the downgrade waits for the manifest lock.
    let engine = region.engine.clone();
    let region_id = region.region_id;
    let downgrade = tokio::spawn(async move {
        engine
            .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
            .await
    });

    wait_until(|| region.listener.ended() == 1).await;
    drop(guard);
    downgrade.await.unwrap().unwrap();

    assert!(mito_region.is_follower());
}

#[rstest]
#[case::fences(false, false)]
#[case::version_changed(true, false)]
#[case::not_writable(false, true)]
#[tokio::test]
async fn test_fence_for_reload_rechecks_version_and_role(
    #[case] version_changed: bool,
    #[case] demoted: bool,
) {
    let region = TestRegion::new("tail-replay-fence-recheck", false, None).await;
    if demoted {
        region
            .engine
            .set_region_role(region.region_id, RegionRole::Follower)
            .unwrap();
    }
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let region_ctx = &mito_region.region_ctx;
    let installed = region_ctx.manifest_version().await + u64::from(version_changed);
    let fenced = region_ctx
        .fence_for_reload_if_unchanged(installed, Default::default())
        .await
        .unwrap();

    let expected = !version_changed && !demoted;
    assert_eq!(expected, fenced);
    assert_eq!(
        expected,
        region_ctx.state_control_for_test().is_reload_pending()
    );
}

#[rstest]
#[case::set_role(false)]
#[case::set_role_with_lease(true)]
#[tokio::test]
async fn test_direct_demotion_ends_stalled_replay(#[case] with_lease: bool) {
    let stall = Arc::new(AtomicBool::new(false));
    let stalled = Arc::new(AtomicUsize::new(0));
    let layer = stall_listings(is_remote_wal, stall.clone(), stalled.clone());
    let region =
        TestRegion::with_wal_layer("tail-replay-direct-demotion", false, None, Some(layer)).await;
    let last = region.write_remote_rows(region.region_id, 6, 9).await;
    region
        .reopen_with_tails(vec![remote_tail(0, last, UptoKind::Reported)])
        .await;
    stall.store(true, Ordering::Relaxed);
    region.catchup().await;
    wait_until(|| stalled.load(Ordering::Relaxed) > 0).await;

    if with_lease {
        let now = Instant::now();
        region
            .engine
            .set_region_role_with_lease(
                region.region_id,
                RegionRole::Follower,
                now,
                now + Duration::from_secs(10),
                None,
            )
            .unwrap();
    } else {
        region
            .engine
            .set_region_role(region.region_id, RegionRole::Follower)
            .unwrap();
    }
    wait_until(|| region.listener.ended() == 1).await;

    // A later promotion replays the tails again.
    stall.store(false, Ordering::Relaxed);
    region.promote();
    region.wait_until_replayed().await;
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

#[tokio::test]
async fn test_late_demotion_notice_of_replaced_instance_keeps_replay() {
    let region = TestRegion::new("tail-replay-stale-notice", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    let old = region.engine.get_region(region.region_id).unwrap();
    region.replace_follower().await;
    region.listener.hold_from(1);
    region.promote();
    wait_until(|| region.listener.commits() == 1).await;

    // A demotion notice of the replaced instance arrives late.
    let request = WorkerRequest::Background {
        region_id: region.region_id,
        notify: BackgroundNotify::RegionCannotReplay { region: old },
    };
    region
        .engine
        .inner
        .workers
        .submit_to_worker(region.region_id, request)
        .await
        .unwrap();
    // The worker handles the notice before this write.
    region.overwrite_remote_row().await;
    region.listener.hold_from(0);
    region.wait_until_replayed().await;

    assert_eq!(1, region.listener.commits());
}

#[tokio::test]
async fn test_failed_replay_reloads_region_after_failed_commit() {
    let faults = DeltaFaults::default();
    let region = TestRegion::new(
        "tail-replay-failed-commit-reload",
        false,
        Some(faults.layer()),
    )
    .await;
    region.start_failing_remote_replay().await;
    wait_until(|| region.listener.failed()).await;

    // A failed flush commit takes the next version number without installing it.
    let old = region.engine.get_region(region.region_id).unwrap();
    let next = next_manifest_version(&old).await;
    faults.fail_next_write();
    let flush = RegionRequest::Flush(RegionFlushRequest::default());
    assert!(
        region
            .engine
            .handle_request(region.region_id, flush)
            .await
            .is_err()
    );
    assert_eq!(
        next,
        old.region_ctx
            .manifest_lock_for_test()
            .read()
            .await
            .last_version()
    );

    // Another writer then publishes that version, clearing the tails.
    let action_list =
        RegionMetaActionList::with_action(RegionMetaAction::Edit(pending_tails_edit(vec![])));
    publish_delta(
        &region.env.get_object_store().unwrap(),
        &region.region_dir(),
        next,
        encode_delta(action_list).await,
    )
    .await;
    wait_until(|| is_replaced(&region.engine, &old)).await;

    assert!(!region.has_pending_tails());
}

#[tokio::test]
async fn test_discard_keeps_other_tails_and_their_wal() {
    let region = TestRegion::new("tail-discard-remote", false, None).await;
    let (own, remote) = region.reopen_with_own_and_remote_tails().await;
    region.listener.hold_from(1);
    region.catchup().await;
    // The replay read both tails and waits to commit them.
    wait_until(|| region.listener.commits() == 1).await;
    assert_eq!(
        region.entries.to_vec(),
        stored_entry_ids(&region.log_store, region.region_id).await
    );

    assert_eq!(
        1,
        region.discard_pending_tails(REMOTE_NODE_ID).await.unwrap()
    );

    let version = region.version();
    assert_eq!(vec![own], version.pending_tails);
    assert_eq!(remote.upto, version.flushed_entry_id);
    wait_until(|| region.listener.discard_releases() == 1).await;
    // The release kept the entries of the own tail, which the raised flushed entry id covers.
    assert_eq!(
        region.entries.to_vec(),
        stored_entry_ids(&region.log_store, region.region_id).await
    );
    assert_eq!(
        0,
        region.discard_pending_tails(REMOTE_NODE_ID).await.unwrap()
    );
    region.listener.hold_from(0);
    region.wait_until_replayed().await;
    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
}

#[tokio::test]
async fn test_discard_after_unapplied_replay_commit_is_busy() {
    let region = TestRegion::new("tail-discard-unapplied", false, None).await;
    let remote_upto = region.write_remote_rows(region.region_id, 6, 9).await;
    region
        .reopen_with_tails(vec![remote_tail(0, remote_upto, UptoKind::Reported)])
        .await;
    region.listener.hold_commit_end(true);
    region.catchup().await;
    // The replay committed and has not told the worker yet.
    wait_until(|| region.listener.commit_ends() == 1).await;

    let error = region
        .discard_pending_tails(REMOTE_NODE_ID)
        .await
        .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code());

    region.listener.hold_commit_end(false);
    region.wait_until_replayed().await;
    assert_eq!(1, region.stored_ssts().await);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

#[rstest]
#[case::follower(None)]
#[case::altering(Some(LeaderState::ALTERING))]
#[case::editing(Some(LeaderState::EDITING))]
#[tokio::test]
async fn test_discard_on_unwritable_region_changes_nothing(#[case] busy: Option<LeaderState>) {
    let region = TestRegion::new("tail-discard-unwritable", false, None).await;
    let tails = vec![own_tail(0, region.entries[1], UptoKind::Reported)];
    region.reopen_with_tails(tails.clone()).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    if let Some(busy) = busy {
        region.listener.hold_from(1);
        region.promote();
        wait_until(|| region.listener.commits() == 1).await;
        set_busy(&mito_region, busy);
    }
    let version = next_manifest_version(&mito_region).await;

    let error = region.discard_pending_tails(NODE_ID).await.unwrap_err();

    assert_eq!(StatusCode::RegionNotReady, error.status_code());
    assert_eq!(tails, region.version().pending_tails);
    assert_eq!(version, next_manifest_version(&mito_region).await);
}

#[tokio::test]
async fn test_discard_own_tails_releases_their_wal() {
    let region = TestRegion::new("tail-discard-own", false, None).await;
    let remote_upto = region.write_remote_rows(region.region_id, 6, 9).await;
    let remote = remote_tail(0, remote_upto, UptoKind::Reported);
    region
        .reopen_with_tails(vec![
            own_tail(0, region.entries[0], UptoKind::Reported),
            own_tail(region.entries[0], region.entries[1], UptoKind::Reported),
            remote.clone(),
        ])
        .await;
    region.listener.hold_from(1);
    region.promote();
    wait_until(|| region.listener.commits() == 1).await;

    assert_eq!(2, region.discard_pending_tails(NODE_ID).await.unwrap());

    let version = region.version();
    assert_eq!(vec![remote], version.pending_tails);
    assert_eq!(region.entries[1], version.flushed_entry_id);
    wait_until(|| region.listener.discard_releases() == 1).await;
    assert!(
        stored_entry_ids(&region.log_store, region.region_id)
            .await
            .is_empty()
    );
    region.listener.hold_from(0);
    region.wait_until_replayed().await;
    assert_eq!(3, count_rows(&region.engine, region.region_id).await);
}

/// A discard of pending tails is refused while the region awaits its Leader lease, and the same
/// discard succeeds after the lease.
#[tokio::test]
async fn test_discard_awaiting_leader_lease_succeeds_after_it() {
    let region = TestRegion::new("tail-discard-awaiting-lease", true, None).await;
    let tails = vec![
        own_tail(0, region.entries[0], UptoKind::Reported),
        own_tail(region.entries[0], region.entries[1], UptoKind::Reported),
    ];
    region.reopen_with_tails(tails.clone()).await;
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(10));
    region.listener.hold_from(1);
    region.catchup().await;
    wait_until(|| region.listener.commits() == 1).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.state_control().awaits_leader_lease());
    let flushed_entry_id = region.version().flushed_entry_id;

    let error = region.discard_pending_tails(NODE_ID).await.unwrap_err();

    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::RegionLeaseNotReceived { .. })
        ),
        "{error:?}"
    );
    assert_eq!(StatusCode::RegionNotReady, error.status_code());
    assert_eq!(tails, region.version().pending_tails);
    assert_eq!(flushed_entry_id, region.version().flushed_entry_id);

    region.promote_with_lease();
    assert_eq!(2, region.discard_pending_tails(NODE_ID).await.unwrap());
    let version = region.version();
    assert!(version.pending_tails.is_empty());
    assert_eq!(region.entries[1], version.flushed_entry_id);
    region.listener.hold_from(0);
}

#[tokio::test]
async fn test_discard_listed_tail_raises_flushed_entry_id_to_its_bound() {
    let region = TestRegion::new("tail-discard-listed", false, None).await;
    let upto = region.start_lost_listed_tail(None).await;

    assert_eq!(
        1,
        region.discard_pending_tails(REMOTE_NODE_ID).await.unwrap()
    );

    let current = region
        .engine
        .get_region(region.region_id)
        .unwrap()
        .version_control
        .current();
    assert_eq!(upto, current.version.flushed_entry_id);
    assert_eq!(upto, current.last_entry_id);
    region.reopen().await;
    assert!(!region.has_pending_tails());
    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
}

/// The caller retries a discard whose commit landed but reported an error. Under conditional
/// publication a retry with other content conflicts with the landed edit and fences the
/// region, which reloads from it.
#[tokio::test]
async fn test_discard_retry_after_unknown_result_reloads_region() {
    let version = Arc::new(AtomicU64::new(u64::MAX));
    let region = TestRegion::new(
        "tail-discard-uncertain",
        true,
        Some(lose_delta_response(version.clone())),
    )
    .await;
    let (own, _) = region.reopen_with_own_and_remote_tails().await;
    region.listener.hold_from(1);
    region.promote_with_lease();
    wait_until(|| region.listener.commits() == 1).await;
    let old = region.engine.get_region(region.region_id).unwrap();
    version.store(next_manifest_version(&old).await, Ordering::Relaxed);

    // The discard lands but its commit reports an error.
    region
        .discard_pending_tails(REMOTE_NODE_ID)
        .await
        .unwrap_err();
    assert!(region.has_pending_tails());
    // A discard of the other node's tails commits other content at the same version.
    let error = region.discard_pending_tails(NODE_ID).await.unwrap_err();

    assert_eq!(StatusCode::StorageUnavailable, error.status_code());
    wait_until(|| is_replaced(&region.engine, &old)).await;
    assert_eq!(vec![own], region.version().pending_tails);
    region.promote_with_lease();
    assert_eq!(
        0,
        region.discard_pending_tails(REMOTE_NODE_ID).await.unwrap()
    );
}

/// Without conditional publication, a replay's commit that landed but reported an error is
/// uncertain until the replay commits again; a discard meanwhile would commit on top of it and
/// record the replayed tails again.
#[tokio::test]
async fn test_discard_over_uncertain_replay_commit_is_busy() {
    let version = Arc::new(AtomicU64::new(u64::MAX));
    let region = TestRegion::new(
        "tail-discard-uncertain-replay",
        false,
        Some(lose_delta_response(version.clone())),
    )
    .await;
    region.reopen_with_own_and_remote_tails().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    version.store(next_manifest_version(&mito_region).await, Ordering::Relaxed);
    region.listener.hold_from(2);
    region.catchup().await;
    // The replay's commit lands but reports an error, and its retry waits.
    wait_until(|| region.listener.commits() == 2).await;

    let error = region
        .discard_pending_tails(REMOTE_NODE_ID)
        .await
        .unwrap_err();

    assert_eq!(StatusCode::RegionBusy, error.status_code());
    // A flush that commits meanwhile leaves the replay's update uncertain.
    let schema = rows_schema(&CreateRequestBuilder::new().build());
    put_range(&region.engine, region.region_id, &schema, 9, 12).await;
    flush_region(&region.engine, region.region_id, None).await;
    let error = region
        .discard_pending_tails(REMOTE_NODE_ID)
        .await
        .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code());
    region.listener.hold_from(0);
    region.wait_until_replayed().await;
    region.reopen().await;
    assert!(!region.has_pending_tails());
    assert_eq!(12, count_rows(&region.engine, region.region_id).await);
}

/// A replay that commits after a discard whose result is uncertain replays every tail, so no
/// row is lost and no tail is left.
#[tokio::test]
async fn test_replay_commit_over_uncertain_discard_replays_every_tail() {
    let version = Arc::new(AtomicU64::new(u64::MAX));
    let region = TestRegion::new(
        "tail-replay-uncertain-discard",
        false,
        Some(lose_delta_response(version.clone())),
    )
    .await;
    region.reopen_with_own_and_remote_tails().await;
    region.listener.hold_from(1);
    region.catchup().await;
    wait_until(|| region.listener.commits() == 1).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    version.store(next_manifest_version(&mito_region).await, Ordering::Relaxed);

    // The discard lands but reports an error.
    region
        .discard_pending_tails(REMOTE_NODE_ID)
        .await
        .unwrap_err();
    region.listener.hold_from(0);
    region.wait_until_replayed().await;
    region.reopen().await;

    assert!(!region.has_pending_tails());
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// A discard waiting for the manifest lock while the region is demoted answers the region
/// state error, not busy.
#[tokio::test]
async fn test_discard_demoted_before_its_commit_reports_region_state() {
    let region = TestRegion::new("tail-discard-demoted", false, None).await;
    let tails = vec![own_tail(0, region.entries[1], UptoKind::Reported)];
    region.reopen_with_tails(tails.clone()).await;
    region.listener.hold_from(1);
    region.promote();
    wait_until(|| region.listener.commits() == 1).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    let manager = mito_region.region_ctx.manifest_lock_for_test();
    let reading = manager.read().await;

    let (discarded, ()) = tokio::join!(region.discard_pending_tails(NODE_ID), async {
        // The discard's commit waits for the lock while the region is demoted.
        wait_until(|| manager.try_read().is_err()).await;
        region
            .engine
            .set_region_role(region.region_id, RegionRole::Follower)
            .unwrap();
        drop(reading);
    });

    let error = discarded.unwrap_err();
    assert_eq!(StatusCode::RegionNotReady, error.status_code());
    assert_eq!(tails, region.version().pending_tails);
    assert_eq!(version, next_manifest_version(&mito_region).await);
}

/// Lets the first write of the manifest delta `version` land as if its response was lost, and
/// fails the write of the next delta before it stores anything.
fn lose_delta_response_then_reject(version: Arc<AtomicU64>) -> MockLayer {
    let armed = Arc::new(AtomicBool::new(true));
    MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _args, inner| {
            let target = version.load(Ordering::Relaxed);
            if target == u64::MAX {
                return inner;
            }
            let (lost, rejected) = (delta_file(target), delta_file(target + 1));
            if path.contains(&lost) && armed.swap(false, Ordering::Relaxed) {
                Box::new(LostResponseWriter { inner })
            } else if path.contains(&rejected) {
                Box::new(RejectingWriter)
            } else {
                inner
            }
        }))
        .build()
        .unwrap()
}

struct RejectingWriter;

impl Write for RejectingWriter {
    async fn write(&mut self, _bs: Buffer) -> MockResult<()> {
        Err(MockError::new(ErrorKind::ConfigInvalid, "rejected"))
    }

    async fn close(&mut self) -> MockResult<Metadata> {
        Err(MockError::new(ErrorKind::ConfigInvalid, "rejected"))
    }

    async fn abort(&mut self) -> MockResult<()> {
        Ok(())
    }
}

/// A replay retry that fails without storing anything keeps the earlier attempt's uncertain
/// result, so a discard stays busy.
#[tokio::test]
async fn test_discard_stays_busy_after_a_rejected_replay_retry() {
    let version = Arc::new(AtomicU64::new(u64::MAX));
    let region = TestRegion::new(
        "tail-discard-rejected-retry",
        false,
        Some(lose_delta_response_then_reject(version.clone())),
    )
    .await;
    region.reopen_with_own_and_remote_tails().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    version.store(next_manifest_version(&mito_region).await, Ordering::Relaxed);
    region.listener.hold_from(3);
    region.catchup().await;
    // The first commit lands but reports an error, the second is rejected, the third waits.
    wait_until(|| region.listener.commits() == 3).await;

    let error = region
        .discard_pending_tails(REMOTE_NODE_ID)
        .await
        .unwrap_err();

    assert_eq!(StatusCode::RegionBusy, error.status_code());
    region.listener.hold_from(0);
    region.wait_until_replayed().await;
    region.reopen().await;
    assert!(!region.has_pending_tails());
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// The uncertain result of a cancelled replay keeps discards busy until a later replay of the
/// same instance publishes.
#[tokio::test]
async fn test_discard_stays_busy_after_an_uncertain_replay_ends() {
    let version = Arc::new(AtomicU64::new(u64::MAX));
    let region = TestRegion::new(
        "tail-discard-ended-uncertain",
        false,
        Some(lose_delta_response(version.clone())),
    )
    .await;
    region.reopen_with_own_and_remote_tails().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    version.store(next_manifest_version(&mito_region).await, Ordering::Relaxed);
    region.listener.hold_from(2);
    region.catchup().await;
    wait_until(|| region.listener.commits() == 2).await;
    // A demotion ends the replay while its update is uncertain.
    region
        .engine
        .set_region_role(region.region_id, RegionRole::Follower)
        .unwrap();
    region.listener.hold_from(3);
    wait_until(|| region.listener.ended() == 1).await;
    region.promote();
    wait_until(|| region.listener.commits() == 3).await;

    let error = region
        .discard_pending_tails(REMOTE_NODE_ID)
        .await
        .unwrap_err();

    assert_eq!(StatusCode::RegionBusy, error.status_code());
    region.listener.hold_from(0);
    region.wait_until_replayed().await;
    assert_eq!(
        0,
        region.discard_pending_tails(REMOTE_NODE_ID).await.unwrap()
    );
}

/// A replay's commit that succeeds after one with an uncertain result clears the uncertainty,
/// so a discard of the tail the replay keeps succeeds.
#[tokio::test]
async fn test_discard_succeeds_after_an_uncertain_replay_commit_is_retried() {
    let version = Arc::new(AtomicU64::new(u64::MAX));
    let region = TestRegion::new(
        "tail-discard-recommitted",
        false,
        Some(lose_delta_response(version.clone())),
    )
    .await;
    let remote_upto = region.write_remote_rows(region.region_id, 6, 9).await;
    // Another node's listed tail stays from its last entry read until the region is leased.
    let remote = remote_tail(0, remote_upto + 1, UptoKind::Listed);
    region
        .reopen_with_tails(vec![
            own_tail(0, region.entries[1], UptoKind::Reported),
            remote.clone(),
        ])
        .await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    version.store(next_manifest_version(&mito_region).await, Ordering::Relaxed);
    region.catchup().await;
    // The first commit lands but reports an error, and its retry commits.
    let kept = PendingTail {
        after: remote_upto,
        ..remote
    };
    wait_until(|| region.version().pending_tails == vec![kept.clone()]).await;
    assert_eq!(2, region.listener.commits());

    assert_eq!(
        1,
        region.discard_pending_tails(REMOTE_NODE_ID).await.unwrap()
    );
    assert!(!region.has_pending_tails());
}

/// With conditional publication, a discard over a replay's update that was saved but reported
/// an error conflicts with it, and the region reloads from storage without the tails.
#[tokio::test]
async fn test_conditional_discard_over_uncertain_replay_reloads_region() {
    let version = Arc::new(AtomicU64::new(u64::MAX));
    let region = TestRegion::new(
        "tail-discard-conditional-uncertain",
        true,
        Some(lose_delta_response(version.clone())),
    )
    .await;
    region.reopen_with_own_and_remote_tails().await;
    let old = region.engine.get_region(region.region_id).unwrap();
    version.store(next_manifest_version(&old).await, Ordering::Relaxed);
    region.listener.hold_from(2);
    region.promote_with_lease();
    wait_until(|| region.listener.commits() == 2).await;

    let error = region
        .discard_pending_tails(REMOTE_NODE_ID)
        .await
        .unwrap_err();

    assert_eq!(StatusCode::StorageUnavailable, error.status_code());
    wait_until(|| is_replaced(&region.engine, &old)).await;
    assert!(!region.has_pending_tails());
    region.listener.hold_from(0);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// A discard raises the flushed entry id to a listed tail's bound. After a crash, the
/// object-store WAL, which by default does not accept missing history, checks history, so the
/// region opens only if this node's WAL durably holds history through the bound, as whoever
/// records the tail ensures: a later write past the bound, or a catchup that carries the last
/// entry id the source reported and so hands the region over to this node's WAL.
#[rstest]
#[case::history_past_bound(BoundHistory::Written)]
#[case::history_below_bound(BoundHistory::Below)]
#[case::history_handed_over_past_bound(BoundHistory::HandedOver)]
#[tokio::test]
async fn test_discard_reopens_after_crash_with_history_past_bound(#[case] history: BoundHistory) {
    let region = TestRegion::new("tail-discard-crash", false, None).await;
    let reported_entry_id =
        (history == BoundHistory::HandedOver).then(|| region.version().flushed_entry_id);
    let upto = region.start_lost_listed_tail(reported_entry_id).await;
    if history == BoundHistory::Written {
        // Moves this node's next entry id past the bound and makes an entry there durable.
        let provider = region
            .engine
            .get_region(region.region_id)
            .unwrap()
            .provider
            .clone();
        region
            .log_store
            .obsolete(&provider, region.region_id, upto)
            .await
            .unwrap();
        let schema = rows_schema(&CreateRequestBuilder::new().build());
        put_range(&region.engine, region.region_id, &schema, 9, 10).await;
    }
    assert_eq!(
        1,
        region.discard_pending_tails(REMOTE_NODE_ID).await.unwrap()
    );

    let opened = region.crash_and_open().await;

    if history == BoundHistory::Below {
        let error = format!("{:?}", opened.unwrap_err());
        assert!(error.contains("does not hold the history"), "{error}");
    } else {
        opened.unwrap();
    }
}

/// How this node's WAL comes to hold history past a tail's bound before the tail is discarded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BoundHistory {
    Below,
    Written,
    HandedOver,
}

#[tokio::test]
async fn test_region_statistic_reports_pending_tails() {
    let region = TestRegion::new("tail-replay-statistic", false, None).await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    let statistic = region.engine.region_statistic(region.region_id).unwrap();
    assert!(statistic.has_pending_tails);

    region.promote();
    region.wait_until_replayed().await;

    let statistic = region.engine.region_statistic(region.region_id).unwrap();
    assert!(!statistic.has_pending_tails);
}

impl TestRegion {
    /// Flushes this node's rows and makes the region a Follower, as a migration leaves it on
    /// the node it moves to.
    async fn flush_and_demote(&self) {
        flush_region(&self.engine, self.region_id, None).await;
        self.engine
            .set_region_role(self.region_id, RegionRole::Follower)
            .unwrap();
    }

    /// Writes rows `[6, 9)` to the WAL of [REMOTE_NODE_ID] after a hand-off there above the
    /// entries the region wrote on this node, as the remote node does when it takes the region
    /// over, and returns the entry id.
    async fn write_handed_over_remote_rows(&self) -> EntryId {
        self.write_remote_rows_above(self.entries[1]).await
    }

    /// As [Self::write_handed_over_remote_rows], with a hand-off above `entry_id`.
    async fn write_remote_rows_above(&self, entry_id: EntryId) -> EntryId {
        let last = self
            .write_remote_rows_after(self.region_id, 6, 9, Some(entry_id))
            .await;
        assert!(last > entry_id);
        last
    }

    /// Spawns a catchup that makes the region writable and carries `entry_id` as the last entry
    /// its source `source_node_id` reported, letting the region write until the node's deadline
    /// once it is writable.
    fn spawn_catchup_from(
        &self,
        entry_id: EntryId,
        source_node_id: Option<u64>,
    ) -> JoinHandle<Result<RegionResponse, BoxedError>> {
        self.spawn_catchup_of(entry_id, source_node_id, CANDIDATE_LEASE_ID)
    }

    /// As [Self::spawn_catchup_from], for the migration of candidate `candidate_lease_id`.
    fn spawn_catchup_of(
        &self,
        entry_id: EntryId,
        source_node_id: Option<u64>,
        candidate_lease_id: u64,
    ) -> JoinHandle<Result<RegionResponse, BoxedError>> {
        self.engine
            .renew_node_lease(Instant::now() + Duration::from_secs(10));
        let engine = self.engine.clone();
        let region_id = self.region_id;
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            entry_id: Some(entry_id),
            source_node_id,
            candidate_lease_id: Some(candidate_lease_id),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    }

    async fn catchup_from(
        &self,
        entry_id: EntryId,
        source_node_id: Option<u64>,
    ) -> Result<RegionResponse, BoxedError> {
        self.spawn_catchup_from(entry_id, source_node_id)
            .await
            .unwrap()
    }

    /// Waits until a hand-off of the region is parked in the log store's create.
    async fn wait_for_parked_hand_off(&self) {
        tokio::time::timeout(
            Duration::from_secs(10),
            self.log_store.wait_for_parked_creates(1),
        )
        .await
        .unwrap()
        .unwrap();
    }

    /// Asserts that the region's version holds the SSTs its manifest records, and some.
    async fn assert_version_files_match_manifest(&self) {
        let manifest = self.manifest().await;
        let mut files = self
            .version()
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.keys().copied())
            .collect::<Vec<_>>();
        let mut expected = manifest.files.keys().copied().collect::<Vec<_>>();
        files.sort_unstable();
        expected.sort_unstable();
        assert!(!expected.is_empty());
        assert_eq!(expected, files);
    }

    /// Reopens the region as a Follower without replaying its WAL.
    async fn reopen_without_wal_replay(&self) {
        reopen_region_with(
            &self.engine,
            self.region_id,
            self.table_dir.clone(),
            self.path_type,
            false,
            wal_options(),
            true,
        )
        .await;
        assert!(self.version().memtables.is_empty());
    }

    async fn manifest(&self) -> Arc<crate::manifest::action::RegionManifest> {
        let region = self.engine.get_region(self.region_id).unwrap();
        region.region_ctx.manifest().await
    }

    /// Publishes the next manifest version as another node that took the region over does,
    /// recording this node's rows `[0, 6)` as its listed tail, without the region installing it.
    async fn publish_own_tail(&self) {
        let tail = own_tail(0, self.entries[1], UptoKind::Listed);
        let edit = pending_tails_edit(vec![tail]);
        self.publish_edit(self.region_id, edit).await;
    }

    /// Publishes `edit` as the version after the one `region_id` installed, in the table of the
    /// region, as another writer does, without the region installing it. The storage must hold
    /// no later version, or the edit overwrites it.
    async fn publish_edit(&self, region_id: RegionId, edit: RegionEdit) {
        let mito_region = self.engine.get_region(region_id).unwrap();
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit));
        publish_delta(
            &self.env.get_object_store().unwrap(),
            &region_dir_from_table_dir(&self.table_dir, region_id, PathType::Bare),
            next_manifest_version(&mito_region).await,
            encode_delta(action_list).await,
        )
        .await;
    }

    /// Asserts that a scan reads this node's rows `[0, 6)` and the remote rows `[6, 9)`, each
    /// with its own value.
    async fn assert_reads_handed_over_rows(&self) {
        let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
| 3     | 3.0     | 1970-01-01T00:00:03 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
| 8     | 8.0     | 1970-01-01T00:00:08 |
+-------+---------+---------------------+";
        let scanned = scan_rows(&self.engine, self.region_id).await;
        assert_eq!(sorted_lines(expected), sorted_lines(&scanned));
    }
}

/// A migration's catchup hands the region over from its source without replaying any WAL: it
/// records the source's entries after the flushed ones as a tail, this node's handoff floor and
/// a raised committed sequence, makes the region writable, and the tail is replayed in the
/// background. Writes accepted before the replay outrank the replayed rows.
#[tokio::test]
async fn test_handover_records_source_tail_and_replays_it() {
    let region = TestRegion::new("handover-records-tail", true, None).await;
    region.flush_and_demote().await;
    let flushed = region.version().flushed_entry_id;
    let last = region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    // Sequences this node allocated without committing them, as a failed write leaves.
    let sequence = mito_region.version_control.current().last_sequence + 5;
    mito_region.version_control.update_last_sequence(sequence);
    region.listener.hold_from(1);
    // The Leader deadline the region got as a leader has passed; once handed over, the region
    // writes until the deadline of the node.
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(60));
    region
        .engine
        .freeze_lease_clock(Instant::now() + Duration::from_secs(30));

    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();

    assert!(mito_region.is_writable());
    let tails = vec![remote_tail(flushed, last, UptoKind::Reported)];
    assert_eq!(tails, region.version().pending_tails);
    let manifest = region.manifest().await;
    assert_eq!(tails, manifest.pending_tails);
    assert!(manifest.handoff_floors[&NODE_ID] >= last);
    assert_eq!(Some(sequence + (1 << 40)), manifest.committed_sequence);
    assert_eq!(
        sequence + (1 << 40),
        mito_region.version_control.committed_sequence()
    );

    region.overwrite_remote_row().await;
    region.listener.hold_from(0);
    region.wait_until_replayed().await;
    assert_eq!(last, region.version().flushed_entry_id);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
    assert!(region.sees_overwrite().await);
}

/// A handover whose request names no source fails, before the log store hands anything over,
/// when the source has entries to recover, and leaves the region a Follower.
#[tokio::test]
async fn test_handover_without_source_fails() {
    let region = TestRegion::new("handover-without-source", true, None).await;
    region.flush_and_demote().await;
    let last = region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    // A hand-off would fail retryably.
    region.log_store.fail_creates();

    let error = region.catchup_from(last, None).await.unwrap_err();

    assert_eq!(
        StatusCode::InvalidArguments,
        error.status_code(),
        "{error:?}"
    );
    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
    assert!(!region.has_pending_tails());
    region.log_store.allow_creates();
    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();
    region.wait_until_replayed().await;
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// Where the rows of a region's memtable are when it is caught up.
#[derive(Clone, Copy, PartialEq)]
enum MemtableRows {
    Mutable,
    ImmutableOnly,
    WithoutWal,
    /// Written without the WAL, which the Follower then enabled.
    WithoutWalBeforeWalEnabled,
}

/// A region with rows in its memtable (mutable, only immutable, or written without the WAL) is
/// not handed over when the latest manifest does not cover their entries, which the handoff floor
/// would skip, or when they were written without the WAL, so that the memtable holds their only
/// copy, even if the manifest covers their entries. The refused catchup ends and keeps the rows
/// and this node's entries, so a Leader lease makes the region writable again. Without
/// conditional manifest publication the catchup reopens the region and replays the rows, as
/// before.
#[rstest]
#[case::mutable(true, MemtableRows::Mutable)]
#[case::immutable_only(true, MemtableRows::ImmutableOnly)]
#[case::without_wal(true, MemtableRows::WithoutWal)]
#[case::without_wal_before_wal_enabled(true, MemtableRows::WithoutWalBeforeWalEnabled)]
#[case::reopen(false, MemtableRows::Mutable)]
#[tokio::test]
async fn test_catchup_of_region_with_rows_in_memtable(
    #[case] leased: bool,
    #[case] rows: MemtableRows,
) {
    let region = TestRegion::new("handover-memtable-rows", leased, None).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let without_wal = matches!(
        rows,
        MemtableRows::WithoutWal | MemtableRows::WithoutWalBeforeWalEnabled
    );
    match rows {
        MemtableRows::Mutable => {}
        MemtableRows::ImmutableOnly => {
            mito_region.version_control.freeze_mutable().unwrap();
            assert!(mito_region.version().memtables.mutable.is_empty());
        }
        MemtableRows::WithoutWal | MemtableRows::WithoutWalBeforeWalEnabled => {
            flush_region(&region.engine, region.region_id, None).await;
            region
                .engine
                .handle_request(region.region_id, set_skip_wal_request(true))
                .await
                .unwrap();
            let schema = rows_schema(&CreateRequestBuilder::new().build());
            put_range(&region.engine, region.region_id, &schema, 6, 9).await;
        }
    }
    region
        .engine
        .set_region_role(region.region_id, RegionRole::Follower)
        .unwrap();
    if rows == MemtableRows::WithoutWalBeforeWalEnabled {
        region.set_skip_wal(false).await;
        assert!(!mito_region.skip_wal());
    }
    let version = next_manifest_version(&mito_region).await;

    let result = region
        .catchup_from(region.entries[1], Some(REMOTE_NODE_ID))
        .await;

    if leased {
        let error = result.unwrap_err();
        assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
        assert!(error.retry_hint().is_retryable());
        assert!(!is_replaced(&region.engine, &mito_region));
        assert!(mito_region.is_follower());
        assert_eq!(version, next_manifest_version(&mito_region).await);
        if !without_wal {
            assert_eq!(
                region.entries.to_vec(),
                stored_entry_ids(&region.log_store, region.region_id).await
            );
        }
        region.promote_with_lease();
        assert!(mito_region.is_writable());
    } else {
        result.unwrap();
        assert!(is_replaced(&region.engine, &mito_region));
        assert!(
            region
                .engine
                .get_region(region.region_id)
                .unwrap()
                .is_writable()
        );
    }
    let expected = if without_wal { 9 } else { 6 };
    assert_eq!(expected, count_rows(&region.engine, region.region_id).await);
}

/// A Follower that still holds the rows it wrote as a leader after another node took the region
/// over and flushed its own entries past them, as a missed close leaves it, is reopened from the
/// latest manifest, whose replay start for this node is then past the Follower's last entry, and
/// handed back. If that node recorded the rows as this node's tail, the tail replays them, so
/// every row is read once; otherwise they are dropped, as a restart of this node would skip them.
#[rstest]
#[case::own_tail(true)]
#[case::flushed_only(false)]
#[tokio::test]
async fn test_handover_reopens_follower_whose_rows_manifest_covers(#[case] own_tail_kept: bool) {
    let region = TestRegion::new("handover-covered-rows", true, None).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    region
        .engine
        .set_region_role(region.region_id, RegionRole::Follower)
        .unwrap();
    let flushed = region.entries[1] + 1;
    let tails = if own_tail_kept {
        vec![own_tail(0, region.entries[1], UptoKind::Listed)]
    } else {
        vec![]
    };
    let edit = RegionEdit {
        flushed_entry_id: Some(flushed),
        ..pending_tails_edit(tails)
    };
    region.publish_edit(region.region_id, edit).await;
    let last = region.write_remote_rows_above(flushed).await;

    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();

    assert!(is_replaced(&region.engine, &mito_region));
    region.promote_with_lease();
    region.wait_until_replayed().await;
    if own_tail_kept {
        region.assert_reads_handed_over_rows().await;
    } else {
        assert_eq!(3, count_rows(&region.engine, region.region_id).await);
    }
}

/// A handover of a Follower whose rows the latest manifest covers is refused while a flush of
/// the region, which would report to a reopened instance, is in flight, and is handed over once
/// the flush has reported.
#[tokio::test]
async fn test_handover_refused_while_flush_runs() {
    let region = TestRegion::new("handover-during-flush", true, None).await;
    let (engine, region_id) = (region.engine.clone(), region.region_id);
    let mito_region = engine.get_region(region_id).unwrap();
    region.listener.park_flush.arm();
    let flush = tokio::spawn(async move {
        let request = RegionRequest::Flush(RegionFlushRequest::default());
        engine.handle_request(region_id, request).await
    });
    region.listener.park_flush.wait_entered().await;
    region
        .engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    region.publish_own_tail().await;
    let last = region.write_handed_over_remote_rows().await;

    let error = tokio::time::timeout(
        Duration::from_secs(5),
        region.catchup_from(last, Some(REMOTE_NODE_ID)),
    )
    .await
    .expect("the handover waited for the running flush")
    .unwrap_err();

    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    assert!(!is_replaced(&region.engine, &mito_region));
    assert_eq!(6, count_rows(&region.engine, region_id).await);
    region.listener.park_flush.release();
    // The Follower cannot commit the flush.
    flush.await.unwrap().unwrap_err();
    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();
    assert!(is_replaced(&region.engine, &mito_region));
}

/// A handover that refuses the instance it reopened preloads no cache for it, and one that keeps
/// the reopened instance preloads its index cache.
#[tokio::test]
async fn test_handover_preloads_caches_of_kept_reopen_only() {
    let cache_dir = create_temp_dir("handover-preload-caches");
    let cache_path = cache_dir.path().to_string_lossy().into_owned();
    let config = MitoConfig::default().enable_write_cache(cache_path, ReadableSize::mb(64), None);
    let prefix = "handover-preload-caches";
    let region = TestRegion::build(prefix, true, None, None, config, Some(NODE_ID)).await;
    let (engine, region_id) = (&region.engine, RegionId::new(1, 2));
    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .build_with_index();
    let schema = rows_schema(&request);
    let create = RegionRequest::Create(request);
    engine.handle_request(region_id, create).await.unwrap();
    let now = Instant::now();
    let deadline = now + Duration::from_secs(10);
    engine
        .set_region_role_with_lease(region_id, RegionRole::Leader, now, deadline, None)
        .unwrap();
    put_range(engine, region_id, &schema, 0, 3).await;
    flush_region(engine, region_id, None).await;
    put_range(engine, region_id, &schema, 3, 6).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let old = engine.get_region(region_id).unwrap();
    let current = old.version_control.current();
    let file = current.version.ssts.levels()[0]
        .files
        .values()
        .next()
        .unwrap();
    let file = file.meta_ref();
    assert!(file.has_downloadable_index());
    let key = IndexKey::new(
        region_id,
        file.file_id,
        FileType::Puffin(file.index_version),
    );
    let file_cache = engine.cache_manager().write_cache().unwrap().file_cache();
    // The cache recovers its files before it runs queued tasks, so none comes back after this.
    wait_for_queued_cache_tasks(engine).await;
    file_cache.remove(key).await;
    let last = region
        .write_remote_rows_after(region_id, 6, 9, Some(current.last_entry_id))
        .await;
    let catchup = || {
        RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            entry_id: Some(last),
            source_node_id: Some(REMOTE_NODE_ID),
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            ..Default::default()
        })
    };
    engine.renew_node_lease(Instant::now() + Duration::from_secs(10));

    let error = engine
        .handle_request(region_id, catchup())
        .await
        .unwrap_err();

    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    wait_for_queued_cache_tasks(engine).await;
    assert!(!file_cache.contains_key(&key));
    let flushed = current.version.flushed_entry_id;
    let tail = own_tail(flushed, current.last_entry_id, UptoKind::Listed);
    let edit = pending_tails_edit(vec![tail]);
    region.publish_edit(region_id, edit).await;
    engine.handle_request(region_id, catchup()).await.unwrap();
    assert!(is_replaced(engine, &old));
    wait_for_queued_cache_tasks(engine).await;
    assert!(file_cache.contains_key(&key));
}

/// Waits until the write cache of `engine` has run the region cache tasks queued so far, which it
/// runs one at a time in order.
async fn wait_for_queued_cache_tasks(engine: &MitoEngine) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let task = RegionLoadCacheTask::Barrier(tx);
    let write_cache = engine.cache_manager().write_cache().unwrap().clone();
    write_cache.load_region_cache(task);
    let ran = tokio::time::timeout(Duration::from_secs(10), rx);
    ran.await.unwrap().unwrap();
}

/// Why a handover candidate keeps rows that the latest manifest covers.
#[derive(Clone, Copy, PartialEq)]
enum CoveredRowsKept {
    /// The candidate is a leader in a transitional state, which keeps committing.
    DowngradingLeader,
    /// The Follower skips the WAL, enabled after its rows were written.
    SkipWal,
    /// The node has no id.
    NoNodeId,
}

/// A handover is refused, and the candidate keeps its role and rows, even when the latest manifest
/// covers them: in a transitional leader state, while the Follower skips the WAL, or on a node
/// without an id, whose replay start is the flushed entry id.
#[rstest]
#[case::downgrading_leader(CoveredRowsKept::DowngradingLeader)]
#[case::skip_wal(CoveredRowsKept::SkipWal)]
#[case::no_node_id(CoveredRowsKept::NoNodeId)]
#[tokio::test]
async fn test_handover_keeps_covered_rows(#[case] kept: CoveredRowsKept) {
    let node_id = (kept != CoveredRowsKept::NoNodeId).then_some(NODE_ID);
    let config = MitoConfig::default();
    let prefix = "handover-keeps-covered-rows";
    let region = TestRegion::build(prefix, true, None, None, config, node_id).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let role = match kept {
        CoveredRowsKept::DowngradingLeader => RegionRole::DowngradingLeader,
        CoveredRowsKept::SkipWal | CoveredRowsKept::NoNodeId => RegionRole::Follower,
    };
    region
        .engine
        .set_region_role(region.region_id, role)
        .unwrap();
    match kept {
        CoveredRowsKept::DowngradingLeader => region.publish_own_tail().await,
        CoveredRowsKept::SkipWal => {
            region.publish_own_tail().await;
            region.set_skip_wal(true).await;
            assert!(!mito_region.version().memtables.has_skip_wal_writes());
        }
        CoveredRowsKept::NoNodeId => {
            let edit = RegionEdit {
                flushed_entry_id: Some(region.entries[1]),
                ..Default::default()
            };
            region.publish_edit(region.region_id, edit).await;
        }
    }
    let state = mito_region.state();
    let last = region.write_handed_over_remote_rows().await;

    let error = region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap_err();

    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    assert!(!is_replaced(&region.engine, &mito_region));
    assert_eq!(state, mito_region.state());
    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
}

/// Downgrades the region as a migration does and returns the last entry id it reports.
async fn downgrade(engine: &MitoEngine, region_id: RegionId) -> EntryId {
    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
        .await
        .unwrap();
    assert!(
        matches!(response, SetRegionRoleStateResponse::Success(_)),
        "{response:?}"
    );
    let flush = RegionFlushRequest {
        reason: Some(RegionFlushReason::Downgrading),
        ..Default::default()
    };
    engine
        .handle_request(region_id, RegionRequest::Flush(flush))
        .await
        .unwrap();
    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
        .await
        .unwrap();
    let SetRegionRoleStateResponse::Success(success) = response else {
        panic!("{response:?}");
    };
    success.last_entry_id().unwrap()
}

/// Rows still in the source's WAL when ALTER enables skip_wal survive a migration: the source's
/// downgrade does not flush them, and the candidate recovers them from the source's tail, by a
/// handover from the reported last entry or by a takeover once that report was lost.
#[rstest]
#[case::handover(UptoKind::Reported, 6, 0)]
#[case::handover_after_flush(UptoKind::Reported, 6, 3)]
#[case::takeover(UptoKind::Listed, 6, 0)]
#[case::start_only_takeover(UptoKind::Listed, 0, 0)]
#[tokio::test]
async fn test_migration_replays_pre_alter_skip_wal_rows(
    #[case] kind: UptoKind,
    #[case] rows: usize,
    #[case] flushed_rows: usize,
) {
    let wal_store = ObjectStore::new(Memory::default()).unwrap();
    let config = wal_config();
    let open_wal = |node_id| {
        ObjectStoreLogStore::try_new(
            wal_store.clone(),
            &config,
            node_id,
            FIXED_DIRECTORY_GENERATION,
        )
    };
    let mut env = TestEnv::with_prefix("migration-pre-alter-rows")
        .await
        .with_node_id(NODE_ID);
    let source = env
        .create_engine_with_log_store(MitoConfig::default(), open_wal(NODE_ID).await.unwrap())
        .await;
    let id = RegionId::new(1, 1);
    let (table_dir, schema, _) = create_leased_region_on(&source, id).await;
    let mut flushed_last = 0;
    if flushed_rows > 0 {
        put_range(&source, id, &schema, 0, flushed_rows).await;
        flushed_last = source
            .get_region(id)
            .unwrap()
            .version_control
            .current()
            .last_entry_id;
        flush_region(&source, id, None).await;
    }
    if rows > flushed_rows {
        put_range(&source, id, &schema, flushed_rows, rows).await;
    }
    source
        .handle_request(id, set_skip_wal_request(true))
        .await
        .unwrap();
    let source_region = source.get_region(id).unwrap();
    let last = source_region.version_control.current().last_entry_id;
    let flushed_entry_id = source_region.version().flushed_entry_id;
    assert_eq!(flushed_last, flushed_entry_id);
    assert!(flushed_rows == 0 || (0 < flushed_entry_id && flushed_entry_id < last));
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, id, PathType::Bare);
    let ssts = count_ssts(&store, &region_dir).await;
    assert_eq!(last, downgrade(&source, id).await);
    assert!(!source.has_skip_wal_writes(id));
    assert_eq!(ssts, count_ssts(&store, &region_dir).await);

    let mut env = env.with_node_id(REMOTE_NODE_ID);
    let listener = Arc::new(TailReplayListener::default());
    listener.hold_from(1);
    let dest = env
        .create_engine_with_log_store_and_time(
            MitoConfig::default(),
            open_wal(REMOTE_NODE_ID).await.unwrap(),
            Arc::new(StdTimeProvider),
            Some(listener.clone()),
        )
        .await;
    dest.require_write_lease();
    let mut open = open_request(table_dir.clone());
    let dest_wal = WalOptions::ObjectStore(ObjectStoreWalOptions::new(remote_prefix()));
    open.options.insert(
        WAL_OPTIONS_KEY.to_string(),
        serde_json::to_string(&dest_wal).unwrap(),
    );
    let options = open.options.clone();
    open.skip_wal_replay = true;
    dest.handle_request(id, RegionRequest::Open(open))
        .await
        .unwrap();
    dest.handle_request(id, set_skip_wal_request(true))
        .await
        .unwrap();

    let reported = kind == UptoKind::Reported;
    let request = RegionCatchupRequest {
        entry_id: reported.then_some(last),
        source_node_id: Some(NODE_ID),
        set_writable: true,
        candidate_lease_id: (!reported).then_some(CANDIDATE_LEASE_ID),
        ..Default::default()
    };
    let catchup = spawn_batch_catchup(&dest, vec![(id, request)]);
    if !reported {
        wait_until(|| dest.inner.workers.granted_leases().is_waiting(id)).await;
        dest.record_granted_lease(id, Instant::now(), Some(CANDIDATE_LEASE_ID));
    }
    let mut responses = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap();
    responses.pop().unwrap().1.unwrap();

    let region = dest.get_region(id).unwrap();
    if rows == 0 {
        // The source has only its start object. Replay has read it and is waiting for a Leader lease.
        wait_until(|| listener.lease_checks() >= 2).await;
    }
    let manifest = region.region_ctx.manifest().await;
    let [tail] = manifest.pending_tails.as_slice() else {
        panic!("expected a pending tail")
    };
    assert_eq!(
        (NODE_ID, flushed_entry_id, kind),
        (tail.node_id, tail.after, tail.upto_kind)
    );
    if reported {
        assert_eq!(last, tail.upto);
    } else {
        assert!(tail.upto >= last);
    }
    assert!(manifest.handoff_floors[&REMOTE_NODE_ID] >= tail.upto);
    assert!(region.is_writable());
    let now = Instant::now();
    dest.set_region_role_with_lease(
        id,
        RegionRole::Leader,
        now,
        now + Duration::from_secs(60),
        None,
    )
    .unwrap();
    listener.hold_from(0);
    wait_until(|| !region.version().has_pending_tails()).await;
    assert!(region.region_ctx.manifest().await.pending_tails.is_empty());
    assert_eq!(rows, count_rows(&dest, id).await);

    dest.handle_request(id, set_skip_wal_request(false))
        .await
        .unwrap();
    put_range(&dest, id, &schema, rows, rows + 1).await;
    reopen_region(&dest, id, table_dir, false, options).await;
    assert_eq!(rows + 1, count_rows(&dest, id).await);
    dest.stop().await.unwrap();
    source.stop().await.unwrap();
}

#[rstest]
#[case::named_source(Some(REMOTE_NODE_ID))]
#[case::unnamed_source(None)]
#[tokio::test]
async fn test_skip_wal_handover_with_zero_reported_bound(#[case] source: Option<u64>) {
    let region = TestRegion::new("handover-zero-bound", true, None).await;
    // The local WAL issued entries above zero, so its handoff floor is observable.
    region.reopen_without_wal_replay().await;
    region.set_skip_wal(true).await;
    let version = region.manifest().await.manifest_version;
    region.catchup_from(0, source).await.unwrap();
    let manifest = region.manifest().await;
    assert_eq!(version + 1, manifest.manifest_version);
    assert_eq!(region.entries[1], manifest.handoff_floors[&NODE_ID]);
    assert!(manifest.pending_tails.is_empty());
    assert!(
        region
            .engine
            .get_region(region.region_id)
            .unwrap()
            .is_writable()
    );
}

/// A handover releases this node's entries of the region up to its handoff floor, except those
/// a tail of this node still needs. The region opened without replaying its WAL, as a migration
/// opens it, so those entries are still held.
#[rstest]
#[case::without_own_tail(false)]
#[case::with_own_tail(true)]
#[tokio::test]
async fn test_handover_releases_wal_up_to_floor(#[case] own_tail_kept: bool) {
    let region = TestRegion::new("handover-releases", true, None).await;
    if own_tail_kept {
        let tail = own_tail(0, region.entries[1], UptoKind::Reported);
        set_pending_tails(&region.engine, region.region_id, vec![tail]).await;
    }
    region.reopen_without_wal_replay().await;
    let last = region.write_handed_over_remote_rows().await;
    region.listener.hold_from(1);

    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();

    let stored = stored_entry_ids(&region.log_store, region.region_id).await;
    if own_tail_kept {
        assert_eq!(region.entries.to_vec(), stored);
    } else {
        assert!(stored.is_empty(), "{stored:?}");
    }
    region.listener.hold_from(0);
}

/// A handover moves this node's entry ids above the flushed entry id and above every pending
/// tail, also when its source reported a smaller id: a tail commit raises the flushed entry id
/// to the tail's bound, and an open replays this node's WAL only above the flushed entry id.
#[rstest]
#[case::flushed_entry_id(false)]
#[case::pending_tail(true)]
#[tokio::test]
async fn test_handover_assigns_entry_ids_above_flushed_and_tails(#[case] tail: bool) {
    let region = TestRegion::new("handover-above-manifest", true, None).await;
    // Many objects above every entry of this node.
    let high = region.entries[1] + (1 << 30);
    let edit = if tail {
        pending_tails_edit(vec![remote_tail(0, high, UptoKind::Listed)])
    } else {
        // A tail of this node, which a flush passed while it waits for its replay, keeps the
        // release after the handover below the flushed entry id.
        RegionEdit {
            flushed_entry_id: Some(high),
            ..pending_tails_edit(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        }
    };
    commit_edit(&region.engine, region.region_id, edit).await;
    region.reopen_without_wal_replay().await;
    region.listener.hold_from(1);

    // The source took no writes since it took the region over, so it reports an old id.
    region
        .catchup_from(region.entries[1], Some(REMOTE_NODE_ID))
        .await
        .unwrap();

    let schema = rows_schema(&CreateRequestBuilder::new().build());
    put_range(&region.engine, region.region_id, &schema, 6, 9).await;
    let stored = stored_entry_ids(&region.log_store, region.region_id).await;
    assert!(*stored.last().unwrap() > high, "{stored:?}");
    region.listener.hold_from(0);
}

/// The floor a handover records is the bound its hand-off returned, which also covers the ids
/// this node assigned the region above the id its source reported, so an open replays none.
#[tokio::test]
async fn test_handover_floor_covers_own_entries_above_reported() {
    let region = TestRegion::new("handover-floor-own-entries", true, None).await;
    region.reopen_without_wal_replay().await;

    region.catchup_from(0, None).await.unwrap();

    assert_eq!(
        region.entries[1],
        region.manifest().await.handoff_floors[&NODE_ID]
    );
    assert!(
        stored_entry_ids(&region.log_store, region.region_id)
            .await
            .is_empty()
    );
    // The handover read none of the released entries.
    assert!(region.version().memtables.is_empty());
    assert_eq!(0, count_rows(&region.engine, region.region_id).await);
}

/// A catchup, and a catchup again of a region that awaits its Leader lease, replay this node's
/// WAL only after its handoff floor: entries at or below it were left by an earlier leader on
/// this node. The region opened without replaying its WAL, as a migration opens it, so those
/// entries are still held.
#[rstest]
#[case::catchup(false)]
#[case::catchup_again(true)]
#[tokio::test]
async fn test_catchup_replays_wal_after_handoff_floor(#[case] again: bool) {
    let region = TestRegion::new("catchup-after-floor", true, None).await;
    // The floor covers the first entry only.
    let floor = RegionEdit {
        wal_recovery: WalRecoveryEdit {
            pending_tails: None,
            handoff_floor: Some(HandoffFloor {
                node_id: NODE_ID,
                entry_id: region.entries[0],
            }),
        },
        ..Default::default()
    };
    commit_edit(&region.engine, region.region_id, floor).await;
    region.reopen_without_wal_replay().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    if again {
        mito_region
            .state_control()
            .start_leader_lease_wait_for_test(Some(CANDIDATE_LEASE_ID));
    }
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(10));

    region.catchup().await;

    assert_eq!(again, is_replaced(&region.engine, &mito_region));
    assert!(
        region
            .engine
            .get_region(region.region_id)
            .unwrap()
            .is_writable()
    );
    // Only the rows `[3, 6)` of the second entry are replayed.
    let stream = region
        .engine
        .scan_to_stream(region.region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 3     | 3.0     | 1970-01-01T00:00:03 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
| 5     | 5.0     | 1970-01-01T00:00:05 |
+-------+---------+---------------------+";
    assert_eq!(expected, batches.pretty_print().unwrap());
}

/// A catchup again of a region that awaits its Leader lease and carries its source's last entry
/// commits an empty edit: it records no handoff floor and no tail.
#[tokio::test]
async fn test_catchup_again_with_reported_entry_writes_no_floor() {
    let region = TestRegion::new("catchup-again-no-floor", true, None).await;
    // The flushed entry id stays below the reported one, so a floor would be kept.
    region.reopen_without_wal_replay().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    mito_region
        .state_control()
        .start_leader_lease_wait_for_test(Some(CANDIDATE_LEASE_ID));
    let manifest = region.manifest().await;

    region
        .catchup_from(region.entries[1], Some(REMOTE_NODE_ID))
        .await
        .unwrap();

    assert!(is_replaced(&region.engine, &mito_region));
    let caught_up = region.manifest().await;
    assert_eq!(manifest.manifest_version + 1, caught_up.manifest_version);
    assert!(caught_up.handoff_floors.is_empty());
    assert!(caught_up.pending_tails.is_empty());
    // The replacement replays this node's entries, which no floor covers.
    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
}

/// A catchup that replays this node's WAL releases it only up to the tails of this node, which
/// still need their entries.
#[tokio::test]
async fn test_catchup_keeps_wal_of_own_tails() {
    let region = TestRegion::new("catchup-keeps-own-tail-wal", true, None).await;
    let tail = own_tail(0, region.entries[1], UptoKind::Reported);
    set_pending_tails(&region.engine, region.region_id, vec![tail]).await;
    region.reopen_without_wal_replay().await;
    region.listener.hold_from(1);
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(10));

    region.catchup().await;

    assert_eq!(
        region.entries.to_vec(),
        stored_entry_ids(&region.log_store, region.region_id).await
    );
    region.listener.hold_from(0);
    region.wait_until_replayed().await;
    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
}

/// The worker applies the edit a handover committed, in order with a compaction's result, then
/// promotes the region and clears the catchup's registration.
#[tokio::test]
async fn test_handover_applies_its_edit_on_the_worker() {
    let region = TestRegion::new("handover-applies-on-worker", true, None).await;
    // Two SSTs to compact.
    flush_region(&region.engine, region.region_id, None).await;
    let schema = rows_schema(&CreateRequestBuilder::new().build());
    put_range(&region.engine, region.region_id, &schema, 10, 13).await;
    flush_region(&region.engine, region.region_id, None).await;
    // The compaction commits and waits before it notifies the worker.
    region.listener.park_unit_committed.arm();
    let compaction = {
        let engine = region.engine.clone();
        let region_id = region.region_id;
        let request = RegionRequest::Compact(RegionCompactRequest {
            options: compact_request::Options::StrictWindow(StrictWindow {
                window_seconds: 3600,
            }),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };
    region.listener.park_unit_committed.wait_entered().await;
    region
        .engine
        .set_region_role(region.region_id, RegionRole::Follower)
        .unwrap();
    let flushed = region.version().flushed_entry_id;
    let last = region.write_remote_rows_above(flushed).await;
    region.listener.hold_from(1);
    region.log_store.hold_creates();
    let handover = region.spawn_catchup_from(last, Some(REMOTE_NODE_ID));
    region.wait_for_parked_hand_off().await;
    // The worker handles the compaction's result, then waits.
    region.listener.park_result_notified.arm();
    region.listener.park_unit_committed.release();
    region.listener.park_result_notified.wait_entered().await;

    region.log_store.release_creates();
    let tails = vec![remote_tail(flushed, last, UptoKind::Reported)];
    tokio::time::timeout(Duration::from_secs(10), async {
        while region.manifest().await.pending_tails != tails {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // The handover committed, and the held worker has not applied its edit.
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(region.version().pending_tails.is_empty());
    assert!(!mito_region.is_writable());
    assert!(!handover.is_finished());
    region.listener.park_result_notified.release();
    tokio::time::timeout(Duration::from_secs(10), handover)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), compaction)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let worker = region.engine.inner.workers.worker(region.region_id);
    assert!(!worker.catchup_regions().is_region_exists(region.region_id));
    assert_eq!(tails, region.version().pending_tails);
    region.assert_version_files_match_manifest().await;
    assert_eq!(
        region.manifest().await.committed_sequence,
        Some(mito_region.version_control.committed_sequence())
    );
    assert!(mito_region.is_writable());
    region.listener.hold_from(0);
}

/// A handover whose region was removed before the worker applied its committed edit still releases
/// this node's entries up to its handoff floor, which a region opened without replaying its WAL
/// holds.
#[tokio::test]
async fn test_unapplied_handover_releases_wal_up_to_floor() {
    let region = TestRegion::new("handover-unapplied-releases", true, None).await;
    region.reopen_without_wal_replay().await;
    let last = region.write_handed_over_remote_rows().await;
    region.log_store.hold_creates();
    let handover = region.spawn_catchup_from(last, Some(REMOTE_NODE_ID));
    region.wait_for_parked_hand_off().await;
    let worker = region.engine.inner.workers.worker(region.region_id);
    worker.regions().remove_region(region.region_id);
    assert_eq!(
        region.entries.to_vec(),
        stored_entry_ids(&region.log_store, region.region_id).await
    );

    region.log_store.release_creates();
    let error = tokio::time::timeout(Duration::from_secs(10), handover)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();

    assert_eq!(StatusCode::RegionNotFound, error.status_code(), "{error:?}");
    assert!(!worker.catchup_regions().is_region_exists(region.region_id));
    let stored = stored_entry_ids(&region.log_store, region.region_id).await;
    assert!(stored.is_empty(), "{stored:?}");
}

/// A handover of a region whose own tail replay has not reported its end is refused retryably: the
/// replay may still have a committed edit for the worker to apply. A replay in its manifest
/// commit holds the manifest lock across the storage write, and the refusal does not wait for
/// it. Once the replay ends, a retry hands the region over and the version holds the replayed
/// SSTs.
#[rstest]
#[case::committed(false)]
#[case::in_commit(true)]
#[tokio::test]
async fn test_handover_refused_while_tail_replay_runs(#[case] in_commit: bool) {
    // The version the replay commits after the reopen below.
    const REPLAY_VERSION: u64 = 2;
    let (blocker, layer) = CheckpointTaskBlocker::block_delta_write(REPLAY_VERSION);
    blocker.set_armed(false);
    let region = TestRegion::new("handover-running-replay", true, in_commit.then_some(layer)).await;
    let last = region.write_handed_over_remote_rows().await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    if in_commit {
        let mito_region = region.engine.get_region(region.region_id).unwrap();
        assert_eq!(REPLAY_VERSION, next_manifest_version(&mito_region).await);
        blocker.set_armed(true);
        region.promote_with_lease();
        tokio::time::timeout(Duration::from_secs(10), blocker.wait_until_blocked())
            .await
            .unwrap();
        // The parked write is the replay's commit.
        assert_eq!(
            (1, 0),
            (region.listener.commits(), region.listener.commit_ends())
        );
    } else {
        // The replay commits its edit and waits before it tells the worker.
        region.listener.hold_commit_end(true);
        region.promote_with_lease();
        wait_until(|| region.listener.commit_ends() == 1).await;
    }
    region
        .engine
        .set_region_role(region.region_id, RegionRole::Follower)
        .unwrap();

    let error = tokio::time::timeout(
        Duration::from_secs(5),
        region.catchup_from(last, Some(REMOTE_NODE_ID)),
    )
    .await
    .expect("the handover waited for the running tail replay")
    .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");

    if in_commit {
        blocker.release();
    } else {
        region.listener.hold_commit_end(false);
    }
    wait_until(|| region.listener.ended() == 1).await;
    region.listener.hold_from(1);
    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();
    assert_eq!(
        region.manifest().await.pending_tails,
        region.version().pending_tails
    );
    region.assert_version_files_match_manifest().await;
    region.listener.hold_from(0);
}

/// A follower opened after a close hands over while the closed instance's tail replay has not
/// reported its end: that replay's edit cannot reach the new instance.
#[tokio::test]
async fn test_reopened_follower_hands_over_during_old_tail_replay() {
    let region = TestRegion::new("handover-old-replay", true, None).await;
    let last = region.write_handed_over_remote_rows().await;
    region
        .reopen_with_tails(vec![own_tail(0, region.entries[1], UptoKind::Reported)])
        .await;
    // The replay commits its edit and waits before it tells the worker.
    region.listener.hold_commit_end(true);
    region.promote_with_lease();
    wait_until(|| region.listener.commit_ends() == 1).await;

    tokio::time::timeout(Duration::from_secs(10), async {
        region.reopen().await;
        region
            .catchup_from(last, Some(REMOTE_NODE_ID))
            .await
            .unwrap();
    })
    .await
    .expect("the reopen or the handover waited for the old tail replay");
    assert_eq!(
        0,
        region.listener.ended(),
        "the old replay reported its end before the handover"
    );

    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.is_writable());
    assert_eq!(
        vec![remote_tail(region.entries[1], last, UptoKind::Reported)],
        region.version().pending_tails
    );
    region.listener.hold_commit_end(false);
    region.wait_until_replayed().await;
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// A handover whose commit conflicts with a version another writer published fails retryably
/// and records nothing; the retry reopens the region from that version and hands it over.
#[tokio::test]
async fn test_handover_commit_conflict_can_be_retried() {
    let region = TestRegion::new("handover-conflict", true, None).await;
    region.flush_and_demote().await;
    let flushed = region.version().flushed_entry_id;
    let last = region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    region.log_store.hold_creates();
    let handover = region.spawn_catchup_from(last, Some(REMOTE_NODE_ID));
    // The hand-off waits for the object that carries its record.
    region.wait_for_parked_hand_off().await;
    let store = region.env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region.region_dir(),
        version,
        encode_delta(nop_action()).await,
    )
    .await;
    region.log_store.release_creates();

    let error = handover.await.unwrap().unwrap_err();
    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(mito_region.is_follower());
    assert!(!region.has_pending_tails());

    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();
    assert!(is_replaced(&region.engine, &mito_region));
    assert_eq!(
        vec![remote_tail(flushed, last, UptoKind::Reported)],
        region.manifest().await.pending_tails
    );
    region.wait_until_replayed().await;
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

const TAKEOVER_TIMEOUT: Duration = Duration::from_secs(10);

/// Returns a takeover from [REMOTE_NODE_ID]: a catchup that makes the region writable and names
/// its source but no entry the source reported.
fn takeover_request(candidate_lease_id: Option<u64>) -> RegionCatchupRequest {
    RegionCatchupRequest {
        set_writable: true,
        source_node_id: Some(REMOTE_NODE_ID),
        candidate_lease_id,
        ..Default::default()
    }
}

/// Sends `requests` through the engine's batch entry, which prepares the takeovers among them,
/// after letting the regions write until the node's deadline once they are writable.
fn spawn_batch_catchup(
    engine: &MitoEngine,
    requests: Vec<(RegionId, RegionCatchupRequest)>,
) -> tokio::task::JoinHandle<Vec<(RegionId, Result<RegionResponse, BoxedError>)>> {
    engine.renew_node_lease(Instant::now() + Duration::from_secs(60));
    let engine = engine.clone();
    // Every region waits for its lease while it holds a permit.
    let parallelism = requests.len();
    tokio::spawn(async move {
        engine
            .handle_batch_catchup_requests(parallelism, requests)
            .await
            .unwrap()
    })
}

impl TestRegion {
    fn spawn_take_over(
        &self,
        request: RegionCatchupRequest,
    ) -> tokio::task::JoinHandle<Result<RegionResponse, BoxedError>> {
        let catchup = spawn_batch_catchup(&self.engine, vec![(self.region_id, request)]);
        tokio::spawn(async move {
            let mut responses = catchup.await.unwrap();
            assert_eq!(1, responses.len());
            responses.pop().unwrap().1
        })
    }

    /// Sends `request` through the engine's batch entry and returns the region's result.
    async fn take_over(&self, request: RegionCatchupRequest) -> Result<RegionResponse, BoxedError> {
        let catchup = self.spawn_take_over(request);
        tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
            .await
            .unwrap()
            .unwrap()
    }

    /// Sends a takeover of candidate [CANDIDATE_LEASE_ID], waits until it waits for its lease,
    /// then records a lease of candidate `granted` for a heartbeat sent now. Returns the result.
    async fn take_over_granting(&self, granted: u64) -> Result<RegionResponse, BoxedError> {
        let catchup = self.spawn_take_over(takeover_request(Some(CANDIDATE_LEASE_ID)));
        self.wait_until_lease_waited().await;
        assert!(!catchup.is_finished());
        self.record_lease(Some(granted));
        tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
            .await
            .unwrap()
            .unwrap()
    }

    fn is_waiting_for_lease(&self) -> bool {
        let workers = &self.engine.inner.workers;
        workers.granted_leases().is_waiting(self.region_id)
    }

    async fn wait_until_lease_waited(&self) {
        wait_until(|| self.is_waiting_for_lease()).await;
    }

    /// Records a lease of candidate `candidate_lease_id` for a heartbeat sent now, which is after
    /// every takeover that already waits for its lease began.
    fn record_lease(&self, candidate_lease_id: Option<u64>) {
        self.engine
            .record_granted_lease(self.region_id, Instant::now(), candidate_lease_id);
    }

    /// Submits a takeover with `prepared` to the worker directly and returns its result.
    async fn take_over_prepared(&self, prepared: TakeoverPrepared) -> crate::error::Result<usize> {
        self.take_over_with(CatchupPreparation::Takeover(Ok(prepared)))
            .await
    }

    /// Submits a takeover with `preparation` to the worker directly and returns its result.
    async fn take_over_with(&self, preparation: CatchupPreparation) -> crate::error::Result<usize> {
        let (request, response) = WorkerRequest::new_catchup_region_request(
            self.region_id,
            takeover_request(Some(CANDIDATE_LEASE_ID)),
            preparation,
        );
        let workers = &self.engine.inner.workers;
        workers
            .submit_to_worker(self.region_id, request)
            .await
            .unwrap();
        tokio::time::timeout(TAKEOVER_TIMEOUT, response)
            .await
            .unwrap()
            .unwrap()
    }

    async fn set_skip_wal(&self, skip_wal: bool) {
        self.engine
            .handle_request(self.region_id, set_skip_wal_request(skip_wal))
            .await
            .unwrap();
    }
}

fn takeover_prepared(version: u64, bound: EntryId) -> TakeoverPrepared {
    TakeoverPrepared {
        version,
        read_at: Instant::now(),
        bound,
        candidate_lease_id: CANDIDATE_LEASE_ID,
    }
}

fn assert_invalid_request(error: &BoxedError, expected: &str) {
    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::InvalidRequest { reason, .. }) if reason == expected
        ),
        "{error:?}"
    );
}

fn assert_candidate_lease_not_received(error: &BoxedError) {
    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::CandidateLeaseNotReceived { .. })
        ),
        "{error:?}"
    );
    assert!(error.retry_hint().is_retryable());
}

/// A takeover lists the source's WAL for a bound, waits for the lease of its candidate, then
/// records a listed tail of the source up to that bound and this node's handoff floor, without
/// replaying any WAL. The tail is replayed in the background, and its unread part stays until a
/// Leader lease arrives.
#[tokio::test]
async fn test_takeover_records_listed_tail_and_replays_it() {
    let region = TestRegion::new("takeover-records-tail", true, None).await;
    region.flush_and_demote().await;
    let flushed = region.version().flushed_entry_id;
    region.write_handed_over_remote_rows().await;
    let bound = region.remote_listed_bound().await;
    region.listener.hold_from(1);

    region.take_over_granting(CANDIDATE_LEASE_ID).await.unwrap();

    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.is_writable());
    let tails = vec![remote_tail(flushed, bound, UptoKind::Listed)];
    assert_eq!(tails, region.version().pending_tails);
    let manifest = region.manifest().await;
    assert_eq!(tails, manifest.pending_tails);
    assert!(manifest.handoff_floors[&NODE_ID] >= bound);

    region.listener.hold_from(0);
    region.promote_with_lease();
    region.wait_until_replayed().await;
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// The batch entry prepares each takeover on its own: one heartbeat request for the batch, one
/// listing per source, and a failure only for the region whose source cannot be listed. Neither
/// the heartbeat request nor a listing comes before every manifest version read returned. Other
/// catchups are left as they are.
#[tokio::test]
async fn test_batch_prepares_each_takeover_on_its_own() {
    let (manifests, wal) = (ListingGate::new(), ListingGate::new());
    let layers = (manifests.layer(is_manifest), wal.layer(is_remote_wal));
    let region =
        TestRegion::with_wal_layer("takeover-batch", true, Some(layers.0), Some(layers.1)).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    // B is taken over from the same source as A, C from a node whose WAL is empty, and D is
    // caught up as before.
    let [b, c, d] = [2, 3, 4].map(|number| RegionId::new(1, number));
    for region_id in [b, c, d] {
        create_leased_region_on(&region.engine, region_id).await;
        region
            .engine
            .set_region_role(region_id, RegionRole::Follower)
            .unwrap();
    }
    region
        .engine
        .handle_request(b, set_skip_wal_request(true))
        .await
        .unwrap();
    let requested = region.engine.heartbeat_request();
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = {
        let requests = requests.clone();
        tokio::spawn(async move {
            loop {
                requested.notified().await;
                requests.fetch_add(1, Ordering::Relaxed);
            }
        })
    };
    let (manifests_before, listed_before) = (manifests.listed(), wal.listed());
    manifests.held.store(true, Ordering::Relaxed);
    let takeover = takeover_request(Some(CANDIDATE_LEASE_ID));
    let catchup = spawn_batch_catchup(
        &region.engine,
        vec![
            (region.region_id, takeover),
            (b, takeover),
            (
                c,
                RegionCatchupRequest {
                    source_node_id: Some(REMOTE_NODE_ID + 8),
                    ..takeover
                },
            ),
            (
                d,
                RegionCatchupRequest {
                    set_writable: true,
                    candidate_lease_id: Some(CANDIDATE_LEASE_ID),
                    ..Default::default()
                },
            ),
        ],
    );
    // The version reads of the three takeovers are held.
    wait_until(|| manifests.listed() >= manifests_before + 3).await;
    assert_eq!(0, requests.load(Ordering::Relaxed));
    assert_eq!(listed_before, wal.listed());
    manifests.held.store(false, Ordering::Relaxed);
    manifests.release.add_permits(1);
    let leases = region.engine.inner.workers.granted_leases();
    wait_until(|| leases.is_waiting(region.region_id) && leases.is_waiting(b)).await;
    assert_eq!(listed_before + 1, wal.listed());
    for region_id in [region.region_id, b] {
        region
            .engine
            .record_granted_lease(region_id, Instant::now(), Some(CANDIDATE_LEASE_ID));
    }

    let results = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap()
        .into_iter()
        .collect::<HashMap<_, _>>();

    for region_id in [region.region_id, b, d] {
        results[&region_id].as_ref().unwrap();
        assert!(region.engine.get_region(region_id).unwrap().is_writable());
    }
    let error = results[&c].as_ref().unwrap_err();
    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::ListNodeWal { .. })
        ),
        "{error:?}"
    );
    assert!(region.engine.get_region(c).unwrap().is_follower());
    assert_eq!(1, requests.load(Ordering::Relaxed));
    counter.abort();
}

/// A takeover that names no candidate lease fails before it reads the manifest, asks for a
/// heartbeat or lists any WAL, and changes nothing.
#[tokio::test]
async fn test_takeover_without_candidate_lease_fails_before_it_starts() {
    let (manifests, wal) = (ListingGate::new(), ListingGate::new());
    let layers = (manifests.layer(is_manifest), wal.layer(is_remote_wal));
    let region = TestRegion::with_wal_layer(
        "takeover-no-candidate",
        true,
        Some(layers.0),
        Some(layers.1),
    )
    .await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    let listed = (manifests.listed(), wal.listed());

    let error = region.take_over(takeover_request(None)).await.unwrap_err();

    assert_invalid_request(&error, "a takeover must name its candidate lease");
    assert_eq!(listed, (manifests.listed(), wal.listed()));
    let requested = region.engine.heartbeat_request();
    assert!(requested.notified().now_or_never().is_none());
    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
}

/// Two takeovers of one region in a batch each take their own preparation: the one whose source
/// can be listed takes the region over from it, and the other fails, with its listing error or as
/// the region is busy.
#[tokio::test]
async fn test_batch_takeovers_of_one_region_keep_their_own_preparation() {
    let region = TestRegion::new("takeover-same-region", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    let takeover = takeover_request(Some(CANDIDATE_LEASE_ID));
    let empty_source = RegionCatchupRequest {
        source_node_id: Some(REMOTE_NODE_ID + 8),
        candidate_lease_id: Some(CANDIDATE_LEASE_ID + 1),
        ..takeover
    };
    let requests = vec![
        (region.region_id, takeover),
        (region.region_id, empty_source),
    ];
    let catchup = spawn_batch_catchup(&region.engine, requests);
    region.wait_until_lease_waited().await;
    region.record_lease(Some(CANDIDATE_LEASE_ID));

    let results = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap();

    let errors = results
        .iter()
        .filter_map(|(_, result)| result.as_ref().err())
        .collect::<Vec<_>>();
    assert_eq!(1, errors.len(), "{results:?}");
    assert!(
        matches!(
            errors[0].as_any().downcast_ref::<Error>(),
            Some(Error::ListNodeWal { .. } | Error::RegionBusy { .. })
        ),
        "{:?}",
        errors[0]
    );
    assert!(
        region
            .engine
            .get_region(region.region_id)
            .unwrap()
            .is_writable()
    );
}

/// A takeover that reaches the worker without what the engine prepares, as through the engine's
/// single-request entry, fails instead of replaying this node's WAL, and ends its catchup, so a
/// Leader lease promotes the region again. So does one that reaches a region awaiting its Leader
/// lease.
#[rstest]
#[case::follower(false)]
#[case::awaiting_leader_lease(true)]
#[tokio::test]
async fn test_takeover_sent_to_the_worker_directly_fails(#[case] awaiting: bool) {
    let region = TestRegion::new("takeover-not-prepared", true, None).await;
    region.flush_and_demote().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    if awaiting {
        let region_ctx = &mito_region.region_ctx;
        region_ctx
            .state_control_for_test()
            .start_leader_lease_wait_for_test(Some(CANDIDATE_LEASE_ID));
    }
    let catchup = RegionRequest::Catchup(takeover_request(Some(CANDIDATE_LEASE_ID)));

    let error = region
        .engine
        .handle_request(region.region_id, catchup)
        .await
        .unwrap_err();

    assert_invalid_request(&error, "a takeover must be prepared by the engine");
    assert!(!is_replaced(&region.engine, &mito_region));
    assert!(mito_region.is_follower());
    assert!(!region.has_pending_tails());
    region.promote_with_lease();
    assert!(mito_region.is_writable());
}

/// A takeover fails retryably when its region's manifest is not the version it began from: when
/// the region already holds a newer one, or when it is behind and its reopen finds yet another.
#[rstest]
#[case::past_version(false)]
#[case::reopened_past_version(true)]
#[tokio::test]
async fn test_takeover_of_region_not_at_its_version_is_busy(#[case] behind: bool) {
    let region = TestRegion::new("takeover-not-at-version", true, None).await;
    region.flush_and_demote().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let installed = mito_region.region_ctx.manifest_version().await;
    let version = if behind {
        // Two writers committed since the takeover read its version.
        let store = region.env.get_object_store().unwrap();
        for version in [installed + 1, installed + 2] {
            let delta = encode_delta(nop_action()).await;
            publish_delta(&store, &region.region_dir(), version, delta).await;
        }
        installed + 1
    } else {
        installed - 1
    };

    let error = region
        .take_over_prepared(takeover_prepared(version, region.entries[1]))
        .await
        .unwrap_err();

    assert!(matches!(error, Error::RegionBusy { .. }), "{error:?}");
    assert_eq!(behind, is_replaced(&region.engine, &mito_region));
    let current = region.engine.get_region(region.region_id).unwrap();
    assert!(current.is_follower());
    // The catchup ended, also on a reopened instance, so a Leader lease promotes it.
    region.promote_with_lease();
    assert!(current.is_writable());
}

#[rstest]
#[case::enable(true)]
#[case::disable(false)]
#[tokio::test]
async fn test_takeover_after_skip_wal_changed(#[case] skip_wal: bool) {
    let region = TestRegion::new("takeover-skip-wal-changed", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    region.set_skip_wal(!skip_wal).await;
    let requests = [(region.region_id, takeover_request(Some(CANDIDATE_LEASE_ID)))];
    let preparation = region
        .engine
        .inner
        .prepare_takeovers(1, &requests)
        .await
        .pop();
    let Some(CatchupPreparation::Takeover(Ok(prepared))) = preparation else {
        panic!("the takeover is not prepared: {preparation:?}");
    };
    region.set_skip_wal(skip_wal).await;
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(60));
    region.record_lease(Some(CANDIDATE_LEASE_ID));
    region.take_over_prepared(prepared).await.unwrap();
    assert!(
        region
            .engine
            .get_region(region.region_id)
            .unwrap()
            .is_writable()
    );
    region.promote_with_lease();
    region.wait_until_replayed().await;
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// A takeover reopens a region whose manifest is behind the version the takeover began from, and
/// commits the version after it.
#[tokio::test]
async fn test_takeover_reopens_region_behind_its_version() {
    let region = TestRegion::new("takeover-behind-version", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    let store = region.env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region.region_dir(),
        version,
        encode_delta(nop_action()).await,
    )
    .await;

    region.take_over_granting(CANDIDATE_LEASE_ID).await.unwrap();

    assert!(is_replaced(&region.engine, &mito_region));
    assert_eq!(version + 1, region.manifest().await.manifest_version);
}

/// What the latest manifest holds when a takeover reaches a Follower with rows.
#[derive(Clone, Copy, PartialEq)]
enum TakeoverManifest {
    /// The installed version, which the takeover began from, covers none of the rows.
    Installed,
    /// A later version, which the takeover began from, covers none of the rows, though it
    /// records another node's tail reaching this node's last entry.
    Behind,
    /// The latest stored version is past the installed one the takeover began from, and covers
    /// the rows.
    PastCovering,
}

/// A takeover of a Follower with rows is refused and keeps them, publishing nothing, when the
/// latest manifest replays this node's WAL from before them, as a restart would, whether the
/// region is at the version the takeover began from or behind it, and when the latest manifest
/// covers them but is past that version.
#[rstest]
#[case::uncovered_at_version(TakeoverManifest::Installed)]
#[case::uncovered_behind_version(TakeoverManifest::Behind)]
#[case::covered_past_version(TakeoverManifest::PastCovering)]
#[tokio::test]
async fn test_takeover_of_follower_keeping_rows_is_busy(#[case] latest: TakeoverManifest) {
    let region = TestRegion::new("takeover-keeping-rows", true, None).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    region
        .engine
        .set_region_role(region.region_id, RegionRole::Follower)
        .unwrap();
    let installed = mito_region.region_ctx.manifest_version().await;
    let version = match latest {
        TakeoverManifest::Installed => installed,
        TakeoverManifest::Behind => {
            let tail = remote_tail(0, region.entries[1], UptoKind::Listed);
            let edit = pending_tails_edit(vec![tail]);
            region.publish_edit(region.region_id, edit).await;
            installed + 1
        }
        TakeoverManifest::PastCovering => {
            region.publish_own_tail().await;
            installed
        }
    };
    let stored = mito_region
        .region_ctx
        .latest_stored_version()
        .await
        .unwrap();

    let error = region
        .take_over_prepared(takeover_prepared(version, region.entries[1]))
        .await
        .unwrap_err();

    assert!(matches!(error, Error::RegionBusy { .. }), "{error:?}");
    assert!(!is_replaced(&region.engine, &mito_region));
    assert!(mito_region.is_follower());
    assert_eq!(6, count_rows(&region.engine, region.region_id).await);
    let region_ctx = &mito_region.region_ctx;
    assert_eq!(stored, region_ctx.latest_stored_version().await.unwrap());
}

/// A takeover of a Follower whose rows the version it began from covers as this node's tail
/// reopens the region without them and hands it over, whether the region installed that version
/// or only the storage holds it; the tail replays them.
#[rstest]
#[case::installed(true)]
#[case::stored_only(false)]
#[tokio::test]
async fn test_takeover_reopens_follower_whose_rows_manifest_covers(#[case] installed: bool) {
    let region = TestRegion::new("takeover-covered-rows", true, None).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    if installed {
        let tail = own_tail(0, region.entries[1], UptoKind::Listed);
        set_pending_tails(&region.engine, region.region_id, vec![tail]).await;
    } else {
        region.publish_own_tail().await;
    }
    region
        .engine
        .set_region_role(region.region_id, RegionRole::Follower)
        .unwrap();
    region.write_handed_over_remote_rows().await;
    let stored = mito_region.region_ctx.latest_stored_version().await;

    region.take_over_granting(CANDIDATE_LEASE_ID).await.unwrap();

    assert!(is_replaced(&region.engine, &mito_region));
    let committed = region.manifest().await.manifest_version;
    assert_eq!(stored.unwrap() + 1, committed);
    region.promote_with_lease();
    region.wait_until_replayed().await;
    region.assert_reads_handed_over_rows().await;
}

/// A takeover fails retryably, committing nothing, when the lease that arrives after it began is
/// not its candidate's, also when that lease arrives after the wait ended but before the commit.
#[rstest]
#[case::during_wait(false)]
#[case::before_commit(true)]
#[tokio::test]
async fn test_takeover_fails_on_lease_of_another_candidate(
    #[case] before_commit: bool,
    #[values(false, true)] skip_wal: bool,
) {
    let region = TestRegion::new("takeover-other-candidate", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    region.set_skip_wal(skip_wal).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;

    let error = if before_commit {
        // The hand-off waits for the object that carries its record while the candidate's lease
        // ends the wait; a later lease then replaces it.
        region.log_store.hold_creates();
        let catchup = region.spawn_take_over(takeover_request(Some(CANDIDATE_LEASE_ID)));
        tokio::time::timeout(
            TAKEOVER_TIMEOUT,
            region.log_store.wait_for_parked_creates(1),
        )
        .await
        .unwrap()
        .unwrap();
        region.wait_until_lease_waited().await;
        region.record_lease(Some(CANDIDATE_LEASE_ID));
        wait_until(|| !region.is_waiting_for_lease()).await;
        region.engine.record_granted_lease(
            region.region_id,
            Instant::now() + Duration::from_millis(2),
            None,
        );
        region.log_store.release_creates();
        tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
    } else {
        region
            .take_over_granting(CANDIDATE_LEASE_ID + 1)
            .await
            .unwrap_err()
    };

    assert_candidate_lease_not_received(&error);
    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
}

/// A lease of the candidate sent before the takeover began does not complete it: the takeover
/// keeps waiting, here until the lease of this node expires.
#[tokio::test]
async fn test_takeover_ignores_candidate_lease_sent_before_it_began() {
    let region = TestRegion::new("takeover-early-lease", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    let sent_before = Instant::now();
    region
        .engine
        .record_granted_lease(region.region_id, sent_before, Some(CANDIDATE_LEASE_ID));
    region.log_store.hold_creates();
    let catchup = region.spawn_take_over(takeover_request(Some(CANDIDATE_LEASE_ID)));
    tokio::time::timeout(
        TAKEOVER_TIMEOUT,
        region.log_store.wait_for_parked_creates(1),
    )
    .await
    .unwrap()
    .unwrap();
    region.wait_until_lease_waited().await;

    // The lease of this node expires, and an older lease wakes the wait.
    region
        .engine
        .freeze_lease_clock(Instant::now() + Duration::from_secs(61));
    region.engine.record_granted_lease(
        region.region_id,
        sent_before - Duration::from_millis(1),
        Some(CANDIDATE_LEASE_ID),
    );
    let error = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();

    region.log_store.release_creates();
    assert_candidate_lease_not_received(&error);
    assert!(format!("{error:?}").contains("expired"), "{error:?}");
    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
}

/// A close while a takeover waits for its candidate lease ends the takeover, committing nothing.
#[tokio::test]
async fn test_close_ends_takeover_waiting_for_lease() {
    let region = TestRegion::new("takeover-closed", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    let store = region.env.get_object_store().unwrap();
    let manifest_dir = format!("{}/manifest/", region.region_dir());
    let manifests = store.list(&manifest_dir).await.unwrap().len();
    let catchup = region.spawn_take_over(takeover_request(Some(CANDIDATE_LEASE_ID)));
    region.wait_until_lease_waited().await;

    let close = RegionRequest::Close(RegionCloseRequest::default());
    region
        .engine
        .handle_request(region.region_id, close)
        .await
        .unwrap();
    let error = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();

    assert_eq!(StatusCode::RegionNotFound, error.status_code(), "{error:?}");
    assert_eq!(manifests, store.list(&manifest_dir).await.unwrap().len());
}

/// A takeover whose hand-off fails ends without waiting for its candidate lease.
#[tokio::test]
async fn test_takeover_whose_handoff_fails_ends_the_wait() {
    let region = TestRegion::new("takeover-handoff-fails", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    region.log_store.fail_creates();

    let error = region
        .take_over(takeover_request(Some(CANDIDATE_LEASE_ID)))
        .await
        .unwrap_err();

    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::HandoffWal { .. })
        ),
        "{error:?}"
    );
    assert!(error.retry_hint().is_retryable());
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.is_follower());
}

/// A takeover repeated before the Leader lease, as a retry of the same migration sends it, catches
/// the region up again into a replacement and promotes it. The listed tail of the first takeover
/// stays recorded and is replayed once the Leader lease arrives.
#[tokio::test]
async fn test_repeated_takeover_before_leader_lease_succeeds() {
    let region = TestRegion::new("takeover-repeated", true, None).await;
    region.flush_and_demote().await;
    let flushed = region.version().flushed_entry_id;
    region.write_handed_over_remote_rows().await;
    let bound = region.remote_listed_bound().await;
    region.listener.hold_from(1);
    region.take_over_granting(CANDIDATE_LEASE_ID).await.unwrap();
    let mito_region = region.engine.get_region(region.region_id).unwrap();

    region.take_over_granting(CANDIDATE_LEASE_ID).await.unwrap();

    assert!(is_replaced(&region.engine, &mito_region));
    let replacement = region.engine.get_region(region.region_id).unwrap();
    assert!(replacement.is_writable());
    let tails = vec![remote_tail(flushed, bound, UptoKind::Listed)];
    assert_eq!(tails, region.manifest().await.pending_tails);
    region.listener.hold_from(0);
    region.promote_with_lease();
    region.wait_until_replayed().await;
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// A takeover of a region that awaits its Leader lease commits nothing and keeps the region a
/// Follower when the lease after it began is another candidate's, or when a later lease of no
/// candidate arrives after the wait ended but before the commit.
#[rstest]
#[case::another_candidate(false)]
#[case::another_lease_before_commit(true)]
#[tokio::test]
async fn test_takeover_of_region_awaiting_leader_lease_fails_on_lease(#[case] before_commit: bool) {
    let region = TestRegion::new("takeover-awaiting-leader-lease", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    mito_region
        .state_control()
        .start_leader_lease_wait_for_test(Some(CANDIDATE_LEASE_ID));
    let version = mito_region
        .region_ctx
        .latest_stored_version()
        .await
        .unwrap();

    let catchup = region.spawn_take_over(takeover_request(Some(CANDIDATE_LEASE_ID)));
    region.wait_until_lease_waited().await;
    // The worker checks the lease again under the manifest lock of the region it replaces.
    let manager = mito_region
        .region_ctx
        .manifest_lock_for_test()
        .write()
        .await;
    if before_commit {
        region.record_lease(Some(CANDIDATE_LEASE_ID));
        wait_until(|| !region.is_waiting_for_lease()).await;
        region.engine.record_granted_lease(
            region.region_id,
            Instant::now() + Duration::from_millis(2),
            None,
        );
    } else {
        region.record_lease(Some(CANDIDATE_LEASE_ID + 1));
    }
    drop(manager);
    let result = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap();

    assert_candidate_lease_not_received(&result.unwrap_err());
    assert!(!is_replaced(&region.engine, &mito_region));
    assert!(mito_region.is_follower());
    let stored = mito_region.region_ctx.latest_stored_version().await;
    assert_eq!(version, stored.unwrap());
}

/// A takeover of a region that awaits its Leader lease fails retryably, committing nothing, when
/// its replacement opens a manifest past the version the takeover began from.
#[tokio::test]
async fn test_takeover_caught_up_again_past_its_version_is_busy() {
    let region = TestRegion::new("takeover-again-past-version", true, None).await;
    region.flush_and_demote().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let region_ctx = &mito_region.region_ctx;
    region_ctx
        .state_control_for_test()
        .start_leader_lease_wait_for_test(Some(CANDIDATE_LEASE_ID));
    let installed = region_ctx.manifest_version().await;
    // Another writer committed after the takeover read its version.
    let store = region.env.get_object_store().unwrap();
    let delta = encode_delta(nop_action()).await;
    publish_delta(&store, &region.region_dir(), installed + 1, delta).await;

    let prepared = takeover_prepared(installed, region.entries[1]);
    let deadline = Instant::now() + Duration::from_secs(60);
    region.engine.renew_node_lease(deadline);
    let (result, ()) = tokio::join!(region.take_over_prepared(prepared), async {
        region.wait_until_lease_waited().await;
        region.record_lease(Some(CANDIDATE_LEASE_ID));
    });

    let error = result.unwrap_err();
    assert!(matches!(error, Error::RegionBusy { .. }), "{error:?}");
    assert!(!is_replaced(&region.engine, &mito_region));
    assert!(mito_region.is_follower());
    let stored = region_ctx.latest_stored_version().await;
    assert_eq!(installed + 1, stored.unwrap());
}

/// A takeover of another migration (another candidate lease id) reaches a region that a takeover
/// promoted and that awaits its Leader lease, as a rolled-back migration leaves it: it is not a
/// repeat, so it takes the region over as one that awaits nothing does. The first attempt asks
/// the earlier takeover's tail replay, which waits for that Leader lease, to end and is refused;
/// the retry records a tail of what the source wrote since, raising the committed sequence. A
/// migration recovered after a metasrv leader change also registers a new id, and its takeover
/// records only a floor.
#[rstest]
#[case::another_migration(true)]
#[case::recovered_repeat(false)]
#[tokio::test]
async fn test_takeover_of_region_awaiting_another_promotion(#[case] source_writes: bool) {
    let region = TestRegion::new("takeover-another-promotion", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    let first_bound = region.remote_listed_bound().await;
    // The replay of the second takeover's tails commits only once `hold_from(0)` releases it.
    region.listener.hold_from(2);
    region.take_over_granting(CANDIDATE_LEASE_ID).await.unwrap();
    // The first takeover's replay waits for its Leader lease.
    wait_until(|| region.listener.lease_checks() > 0).await;
    let committed = region.manifest().await.committed_sequence;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    if source_writes {
        region
            .write_remote_rows_after(region.region_id, 9, 12, None)
            .await;
    }
    let bound = region.remote_listed_bound().await;
    let other = CANDIDATE_LEASE_ID + 1;

    let error = region
        .take_over(takeover_request(Some(other)))
        .await
        .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    wait_until(|| region.listener.ended() == 1).await;
    let catchup = region.spawn_take_over(takeover_request(Some(other)));
    region.wait_until_lease_waited().await;
    region.record_lease(Some(other));
    tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert!(!is_replaced(&region.engine, &mito_region));
    assert!(mito_region.is_writable());
    let manifest = region.manifest().await;
    let new_tail = remote_tail(first_bound, bound, UptoKind::Listed);
    assert_eq!(source_writes, manifest.pending_tails.contains(&new_tail));
    assert_eq!(source_writes, manifest.committed_sequence > committed);
    assert!(manifest.handoff_floors[&NODE_ID] >= bound);
    region.listener.hold_from(0);
    region.promote_with_lease();
    region.wait_until_replayed().await;
    let rows = if source_writes { 12 } else { 9 };
    assert_eq!(rows, count_rows(&region.engine, region.region_id).await);
}

/// A handover of another migration reaches a region that a handover promoted and that awaits its
/// Leader lease: it is not a repeat, so it records a tail of what the source wrote since and a
/// floor, without replaying, and is refused while the region holds rows it wrote meanwhile. One
/// of a migration recovered after a metasrv leader change records only a floor and raises no
/// sequence. A repeat, with the same candidate lease id, catches the region up again into a
/// replacement, and so does the next repeat on that replacement.
#[rstest]
#[case::another_migration(CANDIDATE_LEASE_ID + 1, true, false)]
#[case::recovered_repeat(CANDIDATE_LEASE_ID + 1, false, false)]
#[case::repeat(CANDIDATE_LEASE_ID, false, false)]
#[case::rows_written_while_awaiting(CANDIDATE_LEASE_ID + 1, true, true)]
#[tokio::test]
async fn test_handover_of_region_awaiting_another_promotion(
    #[case] candidate_lease_id: u64,
    #[case] source_writes: bool,
    #[case] local_write: bool,
) {
    let region = TestRegion::new("handover-another-promotion", true, None).await;
    region.flush_and_demote().await;
    let last = region.write_handed_over_remote_rows().await;
    // The replay of the second handover's tail commits only once `hold_from(0)` releases it.
    region.listener.hold_from(2);
    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();
    // The replay of the reported tail ends while the region awaits its Leader lease.
    wait_until(|| region.listener.ended() == 1).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    if local_write {
        let schema = rows_schema(&CreateRequestBuilder::new().build());
        put_range(&region.engine, region.region_id, &schema, 12, 15).await;
    }
    let upto = if source_writes {
        let entry_id = region.write_remote_rows_after(region.region_id, 9, 12, None);
        entry_id.await
    } else {
        last
    };
    let version = mito_region.region_ctx.manifest_version().await;
    let committed = region.manifest().await.committed_sequence;

    let catchup = region.spawn_catchup_of(upto, Some(REMOTE_NODE_ID), candidate_lease_id);
    let result = catchup.await.unwrap();

    if local_write {
        assert_eq!(StatusCode::RegionBusy, result.unwrap_err().status_code());
        assert!(!is_replaced(&region.engine, &mito_region));
        assert_eq!(version, region.manifest().await.manifest_version);
        return;
    }
    result.unwrap();
    let repeat = candidate_lease_id == CANDIDATE_LEASE_ID;
    assert_eq!(repeat, is_replaced(&region.engine, &mito_region));
    let manifest = region.manifest().await;
    let tails = if source_writes {
        vec![remote_tail(last, upto, UptoKind::Reported)]
    } else {
        vec![]
    };
    assert_eq!(tails, manifest.pending_tails);
    assert_eq!(source_writes, manifest.committed_sequence > committed);
    // This node's floor, or its flushed entry id where the floor is dropped, covers `upto`.
    assert!(manifest.wal_replay_start(Some(NODE_ID)) >= upto);
    if !source_writes {
        // The latest promotion recorded this catchup's id, so its retry is a repeat.
        let replacement = region.engine.get_region(region.region_id).unwrap();
        let retry = region.spawn_catchup_of(last, Some(REMOTE_NODE_ID), candidate_lease_id);
        retry.await.unwrap().unwrap();
        assert!(is_replaced(&region.engine, &replacement));
    }
    region.listener.hold_from(0);
    region.promote_with_lease();
    region.wait_until_replayed().await;
    let rows = if source_writes { 12 } else { 9 };
    assert_eq!(rows, count_rows(&region.engine, region.region_id).await);
}

/// A promoting catchup with a different or missing id demotes the waiting writable region.
/// With unconditional manifest publication, the Follower takes the plain catchup path. This
/// replaces the region only if it must reopen it, here for rows written after the promotion,
/// whose WAL it replays, instead of catching it up again. A repeat catches it up again into a
/// replacement. Each promotion records its catchup's id, none included, so a later catchup is a
/// repeat only if the latest promotion carried its id.
#[rstest]
#[case::repeat(Some(CANDIDATE_LEASE_ID), Some(CANDIDATE_LEASE_ID), false)]
#[case::another_migration(Some(CANDIDATE_LEASE_ID), Some(CANDIDATE_LEASE_ID + 1), false)]
#[case::without_id(None, None, false)]
#[case::id_less_after_promotion(Some(CANDIDATE_LEASE_ID), None, false)]
#[case::rows_written_while_awaiting(Some(CANDIDATE_LEASE_ID), Some(CANDIDATE_LEASE_ID + 1), true)]
#[tokio::test]
async fn test_catchup_of_unconditional_region_awaiting_another_promotion(
    #[case] promotion_candidate_lease_id: Option<u64>,
    #[case] request_id: Option<u64>,
    #[case] write: bool,
) {
    let region = TestRegion::new("unconditional-another-promotion", false, None).await;
    region.flush_and_demote().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let region_ctx = &mito_region.region_ctx;
    region_ctx
        .state_control_for_test()
        .start_leader_lease_wait_for_test(promotion_candidate_lease_id);
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(60));
    if write {
        let schema = rows_schema(&CreateRequestBuilder::new().build());
        put_range(&region.engine, region.region_id, &schema, 6, 9).await;
    }

    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: request_id,
        ..Default::default()
    });
    region
        .engine
        .handle_request(region.region_id, catchup)
        .await
        .unwrap();

    let repeat = request_id.is_some() && request_id == promotion_candidate_lease_id;
    assert_eq!(repeat || write, is_replaced(&region.engine, &mito_region));
    let current = region.engine.get_region(region.region_id).unwrap();
    assert!(current.is_writable());
    let rows = if write { 9 } else { 6 };
    assert_eq!(rows, count_rows(&region.engine, region.region_id).await);
    if !write {
        let catchup = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: promotion_candidate_lease_id,
            ..Default::default()
        });
        let handled = region.engine.handle_request(region.region_id, catchup);
        handled.await.unwrap();
        assert_eq!(repeat, is_replaced(&region.engine, &current));
    }
}

/// Appends rows 6..9 to this fixture's six persisted rows.
async fn put_skip_wal_rows(region: &TestRegion) {
    let request = RegionRequest::Put(RegionPutRequest {
        rows: Rows {
            schema: rows_schema(&CreateRequestBuilder::new().build()),
            rows: build_rows(6, 9),
        },
        hint: None,
        partition_expr_version: None,
        skip_wal: true,
    });
    let response = region
        .engine
        .handle_request(region.region_id, request)
        .await
        .unwrap();
    assert_eq!(3, response.affected_rows);
}

#[tokio::test]
async fn test_other_migration_preserves_in_flight_edit() {
    let region = TestRegion::new("awaiting-edit", false, None).await;
    region.flush_and_demote().await;
    let id = region.region_id;
    let owner = region.engine.get_region(id).unwrap();
    let ctx = &owner.region_ctx;
    assert!(!ctx.is_conditional_publication());
    ctx.state_control_for_test()
        .start_leader_lease_wait_for_test(Some(CANDIDATE_LEASE_ID));
    let edit = RegionEdit {
        files_to_remove: vec![crate::engine::staging_test::first_file(&owner).await],
        ..Default::default()
    };
    let guard = ctx.manifest_lock_for_test().write().await;
    let engine = region.engine.clone();
    let edit = tokio::spawn(async move { engine.edit_region(id, edit).await });
    let editing = RegionState::Leader(LeaderState::EDITING);
    wait_until(|| owner.state() == editing).await;

    let catchup = region.spawn_catchup_of(region.entries[1], None, CANDIDATE_LEASE_ID + 1);
    let error = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    assert!(!is_replaced(&region.engine, &owner));
    assert_eq!(editing, owner.state());
    assert!(!ctx.state_control_for_test().is_catching_up());
    assert_eq!(
        Some(crate::region::AwaitedPromotion::SameMigration),
        ctx.state_control_for_test()
            .begin_catchup(Some(CANDIDATE_LEASE_ID))
    );
    ctx.state_control_for_test().end_catchup();
    drop(guard);
    // The original edit still needs its Leader lease to commit.
    let error = edit.await.unwrap().unwrap_err();
    assert!(
        matches!(&error, Error::EditRegion { source, .. }
        if matches!(source.as_ref(), Error::RegionLeaseNotReceived { .. })),
        "{error:?}"
    );
    assert!(owner.is_writable());
}

#[tokio::test]
async fn test_other_migration_preserves_downgrade_flush() {
    let region = TestRegion::new("awaiting-downgrade-flush", true, None).await;
    region.flush_and_demote().await;
    let id = region.region_id;
    let owner = region.engine.get_region(id).unwrap();
    owner
        .state_control()
        .start_leader_lease_wait_for_test(Some(CANDIDATE_LEASE_ID));
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(60));
    put_skip_wal_rows(&region).await;
    region
        .engine
        .set_region_role_state_gracefully(id, SettableRegionRoleState::DowngradingLeader)
        .await
        .unwrap();
    region.listener.park_flush.arm();
    let engine = region.engine.clone();
    let flush = tokio::spawn(async move { flush_region(&engine, id, None).await });
    region.listener.park_flush.wait_entered().await;

    let catchup = region.spawn_catchup_of(
        region.entries[1],
        Some(REMOTE_NODE_ID),
        CANDIDATE_LEASE_ID + 1,
    );
    let error = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    assert_eq!(RegionState::Leader(LeaderState::DOWNGRADING), owner.state());
    region.listener.park_flush.release();
    flush.await.unwrap();
    region.reopen().await;
    assert_eq!(9, count_rows(&region.engine, id).await);
}

/// A catchup that does not make a region awaiting its Leader lease writable is caught up again
/// whatever its id, so a replay that falls short keeps the region with its rows.
#[tokio::test]
async fn test_catchup_not_making_awaiting_region_writable_is_caught_up_again() {
    let region = TestRegion::new("awaiting-not-writable", false, None).await;
    region.flush_and_demote().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let region_ctx = &mito_region.region_ctx;
    region_ctx
        .state_control_for_test()
        .start_leader_lease_wait_for_test(Some(CANDIDATE_LEASE_ID));
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(60));
    put_skip_wal_rows(&region).await;

    // An entry this node's WAL never reaches.
    let expected = u64::MAX >> 1;
    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        entry_id: Some(expected),
        ..Default::default()
    });
    let result = region
        .engine
        .handle_request(region.region_id, catchup)
        .await;

    let error = result.unwrap_err();
    let Some(Error::Unexpected { reason, .. }) = error.as_any().downcast_ref::<Error>() else {
        panic!("expected a short replay, got {error:?}");
    };
    assert!(
        reason.contains(&format!("expected to replay to {expected}")),
        "{reason}"
    );
    assert!(
        reason.ends_with(&format!("actually replayed to {}", region.entries[1])),
        "{reason}"
    );
    assert!(!is_replaced(&region.engine, &mito_region));
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// The catchup of another migration asks the earlier promotion's tail replay to end. Here that
/// replay is held in a listing of the source's WAL, which does not check the region's role, so
/// only that request ends it; the retry then succeeds.
#[tokio::test]
async fn test_catchup_of_another_migration_ends_held_tail_replay() {
    let stall = Arc::new(AtomicBool::new(false));
    let stalled = Arc::new(AtomicUsize::new(0));
    let layer = stall_listings(is_remote_wal, stall.clone(), stalled.clone());
    let region =
        TestRegion::with_wal_layer("another-migration-ends-replay", true, None, Some(layer)).await;
    region.flush_and_demote().await;
    let last = region.write_handed_over_remote_rows().await;
    stall.store(true, Ordering::Relaxed);
    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();
    wait_until(|| stalled.load(Ordering::Relaxed) > 0).await;
    let other = CANDIDATE_LEASE_ID + 1;

    let first = region.spawn_catchup_of(last, Some(REMOTE_NODE_ID), other);
    let error = first.await.unwrap().unwrap_err();

    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    wait_until(|| region.listener.ended() == 1).await;
    stall.store(false, Ordering::Relaxed);
    let retry = region.spawn_catchup_of(last, Some(REMOTE_NODE_ID), other);
    retry.await.unwrap().unwrap();
    region.promote_with_lease();
    region.wait_until_replayed().await;
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// A catchup that names a source but no entry, on a region whose manifest is not published
/// conditionally, is not a takeover: it replays this node's WAL, even if it carries what a takeover
/// needs or why that could not be prepared.
#[rstest]
#[case::through_the_engine(None)]
#[case::prepared(Some(Ok(takeover_prepared(1, 1))))]
#[case::failed(Some(RegionBusySnafu { region_id: RegionId::new(1, 1) }.fail()))]
#[tokio::test]
async fn test_catchup_naming_source_of_region_not_published_conditionally(
    #[case] takeover: Option<crate::error::Result<TakeoverPrepared>>,
) {
    let region = TestRegion::new("takeover-not-conditional", false, None).await;
    let region_id = region.region_id;
    region
        .engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();

    if let Some(takeover) = takeover {
        let preparation = CatchupPreparation::Takeover(takeover);
        region.take_over_with(preparation).await.unwrap();
    } else {
        region
            .take_over(takeover_request(Some(CANDIDATE_LEASE_ID)))
            .await
            .unwrap();
    }

    assert!(region.engine.get_region(region_id).unwrap().is_writable());
    assert_eq!(6, count_rows(&region.engine, region_id).await);
}

/// A takeover whose candidate lease arrived commits nothing if the lease of this node expired
/// before the commit.
#[tokio::test]
async fn test_takeover_after_node_lease_expired_commits_nothing() {
    let region = TestRegion::new("takeover-node-lease-expired", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    region.set_skip_wal(true).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    let catchup = region.spawn_take_over(takeover_request(Some(CANDIDATE_LEASE_ID)));
    region.wait_until_lease_waited().await;

    let manager = mito_region
        .region_ctx
        .manifest_lock_for_test()
        .write()
        .await;
    region.record_lease(Some(CANDIDATE_LEASE_ID));
    wait_until(|| !region.is_waiting_for_lease()).await;
    // The batch entry renewed the lease of this node for 60 seconds.
    region
        .engine
        .freeze_lease_clock(Instant::now() + Duration::from_secs(61));
    drop(manager);
    let error = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();

    assert_candidate_lease_not_received(&error);
    assert!(format!("{error:?}").contains("expired"), "{error:?}");
    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
}

/// A takeover whose preparation failed, here as the source's WAL holds no object, still gets the
/// answer every catchup of a writable region that awaits no Leader lease gets: it is skipped.
#[tokio::test]
async fn test_takeover_of_writable_leader_skips_failed_preparation() {
    let region = TestRegion::new("takeover-writable-leader", true, None).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.is_writable());
    assert!(!mito_region.state_control().awaits_leader_lease());

    region
        .take_over(takeover_request(Some(CANDIDATE_LEASE_ID)))
        .await
        .unwrap();

    assert!(!is_replaced(&region.engine, &mito_region));
    assert!(mito_region.is_writable());
}

/// A takeover whose source's WAL holds no object fails with the listing's status, as that region's
/// own result, before it hands anything over.
#[rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn test_takeover_of_empty_source_wal_fails(#[case] skip_wal: bool) {
    let region = TestRegion::new("takeover-empty-source", true, None).await;
    region.flush_and_demote().await;
    region.set_skip_wal(skip_wal).await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;

    let error = region
        .take_over(takeover_request(Some(CANDIDATE_LEASE_ID)))
        .await
        .unwrap_err();

    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::ListNodeWal { .. })
        ),
        "{error:?}"
    );
    assert_eq!(StatusCode::InvalidArguments, error.status_code());
    assert!(!error.retry_hint().is_retryable());
    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
}

/// A takeover whose listing of the source's WAL fails transiently fails with that listing's
/// status and retry hint.
#[tokio::test]
async fn test_takeover_whose_source_listing_fails_transiently_is_retryable() {
    let fail = Arc::new(AtomicBool::new(false));
    let failing = fail.clone();
    let layer = MockLayerBuilder::default()
        .lister_factory(Arc::new(move |path, _args, inner| {
            if is_remote_wal(path) && failing.load(Ordering::Relaxed) {
                Box::new(FailingLister)
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let region =
        TestRegion::with_wal_layer("takeover-listing-fails", true, None, Some(layer)).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    fail.store(true, Ordering::Relaxed);

    let error = region
        .take_over(takeover_request(Some(CANDIDATE_LEASE_ID)))
        .await
        .unwrap_err();

    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::ListNodeWal { .. })
        ),
        "{error:?}"
    );
    assert_eq!(StatusCode::StorageUnavailable, error.status_code());
    assert!(error.retry_hint().is_retryable());
}

struct FailingLister;

impl List for FailingLister {
    async fn next(&mut self) -> MockResult<Option<ListEntry>> {
        Err(MockError::new(ErrorKind::Unexpected, "listing failed").set_temporary())
    }
}

/// A takeover fails retryably, committing nothing, when the region's manifest moves past the
/// version it began from while it waits for its candidate lease.
#[tokio::test]
async fn test_takeover_whose_manifest_moves_during_the_wait_is_busy() {
    let region = TestRegion::new("takeover-moved-during-wait", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let catchup = region.spawn_take_over(takeover_request(Some(CANDIDATE_LEASE_ID)));
    region.wait_until_lease_waited().await;

    let mut manager = mito_region
        .region_ctx
        .manifest_lock_for_test()
        .write()
        .await;
    let version = manager.update(nop_action(), false).await.unwrap();
    drop(manager);
    region.record_lease(Some(CANDIDATE_LEASE_ID));
    let error = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();

    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    assert!(mito_region.is_follower());
    let stored = mito_region.region_ctx.latest_stored_version().await;
    assert_eq!(version, stored.unwrap());
}

/// A takeover whose reopen fails, here as the newer manifest it reopens cannot be read, ends its
/// catchup, so a Leader lease still makes the region writable.
#[tokio::test]
async fn test_takeover_whose_reopen_fails_leaves_region_promotable() {
    let region = TestRegion::new("takeover-reopen-fails", true, None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    let store = region.env.get_object_store().unwrap();
    publish_delta(&store, &region.region_dir(), version, b"corrupt".to_vec()).await;

    region
        .take_over(takeover_request(Some(CANDIDATE_LEASE_ID)))
        .await
        .unwrap_err();

    assert!(!is_replaced(&region.engine, &mito_region));
    region.promote_with_lease();
    assert!(mito_region.is_writable());
}

/// The handover of a region at a metadata path, as the metadata region of a metric engine table,
/// replays the source's entries before it makes the region writable: it commits their SSTs, the
/// reported entry as flushed and this node's handoff floor, and records no tail, so the region is
/// readable once the catchup ends. Writes after it outrank the replayed rows.
#[tokio::test]
async fn test_handover_of_metadata_region_replays_source_before_writable() {
    let region = TestRegion::metadata("handover-metadata", None).await;
    region.flush_and_demote().await;
    let ssts = region.stored_ssts().await;
    let last = region.write_handed_over_remote_rows().await;

    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();

    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.is_writable());
    assert!(!region.has_pending_tails());
    let manifest = region.manifest().await;
    assert!(manifest.pending_tails.is_empty());
    assert_eq!(last, manifest.flushed_entry_id);
    // A floor at or below the flushed entry id is dropped, so check where this node's WAL replay
    // starts.
    assert!(manifest.wal_replay_start(Some(NODE_ID)) >= last);
    assert_eq!(last, mito_region.version_control.current().last_entry_id);
    assert!(region.stored_ssts().await > ssts);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
    region.overwrite_remote_row().await;
    assert!(region.sees_overwrite().await);
}

/// The handover of a region at a metadata path whose source flushed up to its reported entry, as a
/// downgrade's flush does, replays nothing and commits only this node's handoff floor, which the
/// manifest drops as the flushed entry id covers it, so only the manifest version steps.
#[tokio::test]
async fn test_handover_of_flushed_metadata_region_commits_only_the_floor() {
    let region = TestRegion::metadata("handover-metadata-flushed", None).await;
    region.flush_and_demote().await;
    let ssts = region.stored_ssts().await;
    let before = region.manifest().await;
    let reported = region.entries[1];
    assert_eq!(before.flushed_entry_id, reported);

    region
        .catchup_from(reported, Some(REMOTE_NODE_ID))
        .await
        .unwrap();

    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.is_writable());
    let manifest = region.manifest().await;
    assert!(manifest.pending_tails.is_empty());
    assert_eq!(before.flushed_entry_id, manifest.flushed_entry_id);
    assert_eq!(before.committed_sequence, manifest.committed_sequence);
    // The edit carries the floor, which the manifest drops as the flushed entry id covers it.
    assert_eq!(before.manifest_version + 1, manifest.manifest_version);
    assert_eq!(ssts, region.stored_ssts().await);
}

/// A takeover of a region at a metadata path replays the source's WAL up to the listed bound while
/// it waits for the lease of its candidate, and commits only once the lease arrives. Only the last
/// entry it replayed is flushed, not the bound.
#[tokio::test]
async fn test_takeover_of_metadata_region_replays_listed_source() {
    let region = TestRegion::metadata("takeover-metadata", None).await;
    region.flush_and_demote().await;
    let last = region.write_handed_over_remote_rows().await;
    let bound = region.remote_listed_bound().await;
    assert!(bound > last);
    let mito_region = region.engine.get_region(region.region_id).unwrap();

    let catchup = region.spawn_take_over(takeover_request(Some(CANDIDATE_LEASE_ID)));
    region.wait_until_lease_waited().await;
    assert!(!catchup.is_finished());
    assert!(mito_region.is_follower());
    region.record_lease(Some(CANDIDATE_LEASE_ID));
    tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert!(mito_region.is_writable());
    let manifest = region.manifest().await;
    assert!(manifest.pending_tails.is_empty());
    assert_eq!(last, manifest.flushed_entry_id);
    assert!(manifest.handoff_floors[&NODE_ID] >= bound);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// A handover of a region at a metadata path that cannot read its source's WAL fails retryably,
/// keeps the region a Follower and leaves neither SSTs nor manifest changes behind; a retry once
/// the WAL is readable again hands the region over.
#[tokio::test]
async fn test_metadata_handover_failing_to_read_source_is_retried() {
    let region = TestRegion::metadata("handover-metadata-unreadable", None).await;
    region.flush_and_demote().await;
    let ssts = region.stored_ssts().await;
    let last = region.write_handed_over_remote_rows().await;
    let objects = region
        .wal_store
        .list(&format!("{}/objects/", remote_prefix()))
        .await
        .unwrap();
    let mut saved = Vec::with_capacity(objects.len());
    for object in objects {
        let bytes = region.wal_store.read(object.path()).await.unwrap();
        region.wal_store.delete(object.path()).await.unwrap();
        saved.push((object.path().to_string(), bytes));
    }
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;

    let error = region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap_err();

    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::ReplayNodeWal { source, .. }) if matches!(source.as_ref(), Error::ReadNodeWal { .. })
        ),
        "{error:?}"
    );
    assert!(error.retry_hint().is_retryable());
    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
    assert_eq!(ssts, region.stored_ssts().await);
    for (path, bytes) in saved {
        region.wal_store.write(&path, bytes).await.unwrap();
    }
    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();
    assert_eq!(last, region.manifest().await.flushed_entry_id);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// A handover of a region at a metadata path whose commit conflicts with a version another writer
/// published keeps its SSTs, which the commit may have persisted, and fails retryably; the retry
/// reopens the region from that version and replays the source again.
#[tokio::test]
async fn test_metadata_handover_commit_conflict_keeps_ssts_and_is_retried() {
    let region = TestRegion::metadata("handover-metadata-conflict", None).await;
    region.flush_and_demote().await;
    let ssts = region.stored_ssts().await;
    let last = region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    region.log_store.hold_creates();
    let handover = region.spawn_catchup_from(last, Some(REMOTE_NODE_ID));
    // The hand-off, after the replay, waits for the object that carries its record.
    region.wait_for_parked_hand_off().await;
    let replayed = region.stored_ssts().await;
    assert!(replayed > ssts);
    let store = region.env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region.region_dir(),
        version,
        encode_delta(nop_action()).await,
    )
    .await;
    region.log_store.release_creates();

    let error = handover.await.unwrap().unwrap_err();
    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(mito_region.is_follower());
    assert_eq!(replayed, region.stored_ssts().await);

    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();
    assert!(is_replaced(&region.engine, &mito_region));
    assert_eq!(last, region.manifest().await.flushed_entry_id);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// Closing a region at a metadata path ends its handover's replay of a source WAL whose reads
/// stall: the catchup ends as the region is not found, leaves no SSTs, and no longer blocks a
/// later catchup of the region.
#[tokio::test]
async fn test_close_ends_metadata_handover_stalled_on_source_read() {
    let stall = Arc::new(AtomicBool::new(false));
    let stalled = Arc::new(AtomicUsize::new(0));
    let layer = stall_listings(is_remote_wal, stall.clone(), stalled.clone());
    let region = TestRegion::metadata("handover-metadata-stalled", Some(layer)).await;
    region.flush_and_demote().await;
    let ssts = region.stored_ssts().await;
    let last = region.write_handed_over_remote_rows().await;
    stall.store(true, Ordering::Relaxed);
    let handover = region.spawn_catchup_from(last, Some(REMOTE_NODE_ID));
    wait_until(|| stalled.load(Ordering::Relaxed) > 0).await;

    let close = RegionRequest::Close(RegionCloseRequest::default());
    region
        .engine
        .handle_request(region.region_id, close)
        .await
        .unwrap();

    let error = tokio::time::timeout(Duration::from_secs(10), handover)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(StatusCode::RegionNotFound, error.status_code(), "{error:?}");
    let worker = region.engine.inner.workers.worker(region.region_id);
    assert!(!worker.catchup_regions().is_region_exists(region.region_id));
    assert_eq!(ssts, region.stored_ssts().await);
}

/// A takeover of a region at a metadata path that receives the lease of another candidate after
/// its replay fails retryably, deletes the replayed SSTs and keeps the region a Follower.
#[tokio::test]
async fn test_metadata_takeover_on_lease_of_another_candidate_deletes_replayed_ssts() {
    let region = TestRegion::metadata("takeover-metadata-other-candidate", None).await;
    region.flush_and_demote().await;
    let ssts = region.stored_ssts().await;
    region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    let catchup = region.spawn_take_over(takeover_request(Some(CANDIDATE_LEASE_ID)));
    region.wait_until_lease_waited().await;
    // The replay has ended once it gave its permit back after writing its SST.
    let limits = region.engine.inner.workers.tail_replay_limits();
    for _ in 0..1000 {
        if region.stored_ssts().await > ssts && limits.is_catchup_replay_idle() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(region.stored_ssts().await > ssts && limits.is_catchup_replay_idle());

    region.record_lease(Some(CANDIDATE_LEASE_ID + 1));
    let error = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();

    assert_candidate_lease_not_received(&error);
    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
    assert_eq!(ssts, region.stored_ssts().await);
}

/// A takeover of a region at a metadata path whose listed bound the manifest already covers
/// replays nothing, and still commits only once the lease of its candidate arrives.
#[tokio::test]
async fn test_metadata_takeover_with_nothing_to_replay_waits_for_candidate_lease() {
    let region = TestRegion::metadata("takeover-metadata-nothing", None).await;
    region.flush_and_demote().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let installed = mito_region.region_ctx.manifest_version().await;
    let prepared = takeover_prepared(installed, region.entries[1]);
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(60));

    let takeover = region.take_over_prepared(prepared);
    tokio::pin!(takeover);
    tokio::select! {
        result = &mut takeover => panic!("the takeover ended before its candidate lease: {result:?}"),
        () = region.wait_until_lease_waited() => {}
    }
    region.record_lease(Some(CANDIDATE_LEASE_ID));

    takeover.await.unwrap();
    assert!(mito_region.is_writable());
    assert_eq!(installed + 1, region.manifest().await.manifest_version);
}

/// A takeover of a region at a metadata path whose replay succeeded, and whose candidate lease
/// arrived, deletes the replayed SSTs when a later lease of no candidate arrives before the
/// commit.
#[tokio::test]
async fn test_metadata_takeover_on_later_lease_before_commit_deletes_replayed_ssts() {
    let region = TestRegion::metadata("takeover-metadata-later-lease", None).await;
    region.flush_and_demote().await;
    let ssts = region.stored_ssts().await;
    region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    // The hand-off, after the replay and the wait, waits for the object that carries its record.
    region.log_store.hold_creates();
    let catchup = region.spawn_take_over(takeover_request(Some(CANDIDATE_LEASE_ID)));
    region.wait_until_lease_waited().await;
    region.record_lease(Some(CANDIDATE_LEASE_ID));
    region.wait_for_parked_hand_off().await;
    assert!(region.stored_ssts().await > ssts);
    region.engine.record_granted_lease(
        region.region_id,
        Instant::now() + Duration::from_millis(2),
        None,
    );
    region.log_store.release_creates();

    let error = tokio::time::timeout(TAKEOVER_TIMEOUT, catchup)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();

    assert_candidate_lease_not_received(&error);
    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
    assert_eq!(ssts, region.stored_ssts().await);
}

/// A handover of a region at a metadata path that is closed while its hand-off waits, after the
/// replay, ends without the hand-off and deletes the replayed SSTs, as nothing was committed.
#[tokio::test]
async fn test_metadata_handover_closed_before_commit_deletes_replayed_ssts() {
    let region = TestRegion::metadata("handover-metadata-closed", None).await;
    region.flush_and_demote().await;
    let ssts = region.stored_ssts().await;
    let last = region.write_handed_over_remote_rows().await;
    region.log_store.hold_creates();
    let handover = region.spawn_catchup_from(last, Some(REMOTE_NODE_ID));
    region.wait_for_parked_hand_off().await;
    assert!(region.stored_ssts().await > ssts);
    let close = RegionRequest::Close(RegionCloseRequest::default());
    region
        .engine
        .handle_request(region.region_id, close)
        .await
        .unwrap();

    let error = tokio::time::timeout(Duration::from_secs(10), handover)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();

    assert_eq!(StatusCode::RegionNotFound, error.status_code(), "{error:?}");
    assert_eq!(ssts, region.stored_ssts().await);
    region.log_store.release_creates();
}

/// A handover of a region at a metadata path whose caller gives up after the replay commits
/// nothing and deletes the replayed SSTs. A retry of the handover succeeds.
#[tokio::test]
async fn test_abandoned_metadata_handover_deletes_replayed_ssts() {
    let region = TestRegion::metadata("handover-metadata-abandoned", None).await;
    region.flush_and_demote().await;
    let mut ssts = region.stored_sst_names().await;
    ssts.sort_unstable();
    let last = region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    region.log_store.hold_creates();
    let handover = region.spawn_catchup_from(last, Some(REMOTE_NODE_ID));
    region.wait_for_parked_hand_off().await;
    assert!(region.stored_ssts().await > ssts.len());
    handover.abort();
    assert!(handover.await.unwrap_err().is_cancelled());
    region.log_store.release_creates();

    wait_until(|| !region.engine.is_region_catching_up(region.region_id)).await;
    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
    let mut kept = region.stored_sst_names().await;
    kept.sort_unstable();
    assert_eq!(ssts, kept);

    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.is_writable());
    assert_eq!(version + 1, next_manifest_version(&mito_region).await);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// A handover of a region at a metadata path waits for a permit of the catchup replays while all
/// are taken, and replays once one is released.
#[tokio::test]
async fn test_metadata_handover_waits_for_a_catchup_replay_permit() {
    let region = TestRegion::metadata("handover-metadata-catchup-permits", None).await;
    region.flush_and_demote().await;
    let last = region.write_handed_over_remote_rows().await;
    let limits = region.engine.inner.workers.tail_replay_limits();
    let permits = limits.take_catchup_permits();

    let handover = region.spawn_catchup_from(last, Some(REMOTE_NODE_ID));
    wait_until(|| region.listener.permit_waits.load(Ordering::Relaxed) > 0).await;
    assert!(!handover.is_finished());
    drop(permits);

    tokio::time::timeout(TAKEOVER_TIMEOUT, handover)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(last, region.manifest().await.flushed_entry_id);
}

/// A takeover of a region at a metadata path that receives the lease of another candidate while
/// its read of the source stalls ends without the read, which it cancels.
#[tokio::test]
async fn test_metadata_takeover_on_lease_of_another_candidate_cancels_stalled_replay() {
    let stall = Arc::new(AtomicBool::new(false));
    let stalled = Arc::new(AtomicUsize::new(0));
    let layer = stall_listings(is_remote_wal, stall.clone(), stalled.clone());
    let region = TestRegion::metadata("takeover-metadata-stalled", Some(layer)).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    let bound = region.remote_listed_bound().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let installed = mito_region.region_ctx.manifest_version().await;
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(60));
    stall.store(true, Ordering::Relaxed);

    let (result, ()) = tokio::join!(
        region.take_over_prepared(takeover_prepared(installed, bound)),
        async {
            wait_until(|| stalled.load(Ordering::Relaxed) > 0).await;
            region.wait_until_lease_waited().await;
            region.record_lease(Some(CANDIDATE_LEASE_ID + 1));
        }
    );

    let error = result.unwrap_err();
    assert!(
        matches!(error, Error::CandidateLeaseNotReceived { .. }),
        "{error:?}"
    );
    assert!(mito_region.is_follower());
}

/// A takeover of a region at a metadata path whose replay fails ends at once, without waiting for
/// the lease of its candidate.
#[tokio::test]
async fn test_metadata_takeover_whose_replay_fails_ends_its_lease_wait() {
    let region = TestRegion::metadata("takeover-metadata-replay-fails", None).await;
    region.flush_and_demote().await;
    region.write_handed_over_remote_rows().await;
    let bound = region.remote_listed_bound().await;
    region.delete_remote_objects().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let installed = mito_region.region_ctx.manifest_version().await;
    region
        .engine
        .renew_node_lease(Instant::now() + Duration::from_secs(60));

    let error = region
        .take_over_prepared(takeover_prepared(installed, bound))
        .await
        .unwrap_err();

    assert!(matches!(error, Error::ReplayNodeWal { .. }), "{error:?}");
    assert!(mito_region.is_follower());
}

/// The handover of a region at a metadata path whose source's entries hold no rows of it flushes
/// the last of them, with no SSTs and unchanged sequences.
#[tokio::test]
async fn test_metadata_handover_of_entries_without_rows_flushes_them() {
    let region = TestRegion::metadata("handover-metadata-no-rows", None).await;
    region.flush_and_demote().await;
    let ssts = region.stored_ssts().await;
    let before = region.manifest().await;
    let last = region
        .write_remote_rows_after(region.region_id, 6, 6, Some(region.entries[1]))
        .await;
    assert!(last > before.flushed_entry_id);

    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();

    let manifest = region.manifest().await;
    assert_eq!(last, manifest.flushed_entry_id);
    assert_eq!(before.flushed_sequence, manifest.flushed_sequence);
    assert_eq!(before.committed_sequence, manifest.committed_sequence);
    assert_eq!(ssts, region.stored_ssts().await);
}

/// A handover of a region at a metadata path whose commit is refused before it writes anything
/// deletes the replayed SSTs and keeps the region a Follower.
#[tokio::test]
async fn test_metadata_handover_refused_commit_deletes_replayed_ssts() {
    let faults = DeltaFaults::default();
    let region = TestRegion::build_at(
        "handover-metadata-refused",
        true,
        Some(faults.layer()),
        None,
        MitoConfig::default(),
        Some(NODE_ID),
        PathType::Metadata,
    )
    .await;
    region.flush_and_demote().await;
    let ssts = region.stored_ssts().await;
    let last = region.write_handed_over_remote_rows().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    faults.reject_next_write();

    let error = region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap_err();
    assert!(
        format!("{error:?}").contains("mock failed write"),
        "{error:?}"
    );

    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
    assert_eq!(ssts, region.stored_ssts().await);
}

/// A takeover of a region at a metadata path that outlasts an attempt of the migration refuses
/// the next attempt as busy; once it commits, an attempt with the same candidate lease id catches
/// the region up again through `catch_up_again`, after the replayed handover raised the version's
/// last entry id, and succeeds.
#[tokio::test]
async fn test_metadata_takeover_outlasting_an_attempt_converges() {
    let region = TestRegion::metadata("takeover-metadata-repeat", None).await;
    region.flush_and_demote().await;
    let last = region.write_handed_over_remote_rows().await;
    let first = region.spawn_take_over(takeover_request(Some(CANDIDATE_LEASE_ID)));
    region.wait_until_lease_waited().await;

    let error = region
        .take_over(takeover_request(Some(CANDIDATE_LEASE_ID)))
        .await
        .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    region.record_lease(Some(CANDIDATE_LEASE_ID));
    tokio::time::timeout(TAKEOVER_TIMEOUT, first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.state_control().awaits_leader_lease());

    region.take_over_granting(CANDIDATE_LEASE_ID).await.unwrap();

    assert!(is_replaced(&region.engine, &mito_region));
    assert!(
        region
            .engine
            .get_region(region.region_id)
            .unwrap()
            .is_writable()
    );
    assert_eq!(last, region.manifest().await.flushed_entry_id);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

/// A handover of a region at a metadata path whose replay fails on an entry that does not decode,
/// after it wrote the chunk of an earlier entry, deletes that chunk and keeps the decode error.
#[tokio::test]
async fn test_metadata_handover_failing_after_a_chunk_deletes_it() {
    // A replay budget of 8 KiB writes each entry of a few hundred rows to its own chunk.
    let config = MitoConfig {
        global_write_buffer_size: ReadableSize::kb(64),
        ..Default::default()
    };
    let region = TestRegion::build_at(
        "handover-metadata-bad-entry",
        true,
        None,
        None,
        config,
        Some(NODE_ID),
        PathType::Metadata,
    )
    .await;
    region.flush_and_demote().await;
    let ssts = region.stored_ssts().await;
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    let version = next_manifest_version(&mito_region).await;
    region
        .write_remote_rows_after(region.region_id, 6, 300, Some(region.entries[1]))
        .await;
    let bad = region.write_remote_garbage().await;

    let error = region
        .catchup_from(bad, Some(REMOTE_NODE_ID))
        .await
        .unwrap_err();

    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::DecodeWal { .. })
        ),
        "{error:?}"
    );
    assert!(mito_region.is_follower());
    assert_eq!(version, next_manifest_version(&mito_region).await);
    assert_eq!(ssts, region.stored_ssts().await);
}

/// A handover of a region at a metadata path whose commit lands but loses its response keeps the
/// replayed SSTs, which the landed version references; the retry reopens the region from it.
#[tokio::test]
async fn test_metadata_handover_with_lost_commit_response_keeps_replayed_ssts() {
    let faults = DeltaFaults::default();
    let region = TestRegion::build_at(
        "handover-metadata-lost-response",
        true,
        Some(faults.layer()),
        None,
        MitoConfig::default(),
        Some(NODE_ID),
        PathType::Metadata,
    )
    .await;
    region.flush_and_demote().await;
    let last = region.write_handed_over_remote_rows().await;
    faults.lose_next_response();

    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap_err();
    let mito_region = region.engine.get_region(region.region_id).unwrap();
    assert!(mito_region.is_follower());

    region
        .catchup_from(last, Some(REMOTE_NODE_ID))
        .await
        .unwrap();
    assert!(is_replaced(&region.engine, &mito_region));
    assert_eq!(last, region.manifest().await.flushed_entry_id);
    assert_eq!(9, count_rows(&region.engine, region.region_id).await);
}

#[rstest]
#[case::normal(None, false)]
#[case::edit_before(Some(LeaderState::EDITING), false)]
#[case::edit_after(Some(LeaderState::EDITING), true)]
#[case::alter_before(Some(LeaderState::ALTERING), false)]
#[case::alter_after(Some(LeaderState::ALTERING), true)]
#[tokio::test]
async fn test_discard_rechecks_state_at_publication(
    #[case] busy: Option<LeaderState>,
    #[case] after: bool,
) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let region = TestRegion::new("tail-discard-timing", false, None).await;
        let tails = vec![own_tail(0, region.entries[1], UptoKind::Reported)];
        region.reopen_with_tails(tails.clone()).await;
        region.listener.hold_from(1);
        region.promote();
        wait_until(|| region.listener.commits() == 1).await;
        let owner = region.engine.get_region(region.region_id).unwrap();
        let manager = &owner.region_ctx.manifest_lock_for_test();
        let version = next_manifest_version(&owner).await;
        let guard = manager.read().await;
        if !after && let Some(state) = busy {
            set_busy(&owner, state);
        }
        let (result, ()) = tokio::join!(region.discard_pending_tails(NODE_ID), async {
            if after {
                wait_until(|| manager.try_read().is_err()).await;
                set_busy(&owner, busy.unwrap());
            }
            drop(guard);
        });
        if let Some(state) = busy {
            let code = result.unwrap_err().status_code();

            assert_eq!(
                code,
                if after {
                    StatusCode::RegionBusy
                } else {
                    StatusCode::RegionNotReady
                }
            );
            assert_eq!(region.version().pending_tails, tails);
            assert_eq!(next_manifest_version(&owner).await, version);
            owner.state_control().finish_operation(state);
            assert_eq!(region.discard_pending_tails(NODE_ID).await.unwrap(), 1);
        } else {
            assert_eq!(result.unwrap(), 1);
        }
        assert!(!region.has_pending_tails());
        region.listener.hold_from(0);
    })
    .await
    .unwrap();
}
