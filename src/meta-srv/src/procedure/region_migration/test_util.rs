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

use std::assert_matches;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use api::v1::meta::MailboxMessage;
use common_meta::DatanodeId;
use common_meta::ddl::NoopRegionFailureDetectorControl;
use common_meta::instruction::{CacheIdent, Instruction};
use common_meta::key::table_route::TableRouteValue;
use common_meta::key::test_utils::new_test_table_info;
use common_meta::key::{TableMetadataManager, TableMetadataManagerRef};
use common_meta::kv_backend::KvBackendRef;
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_meta::kv_backend::test_util::TxnObservingKvBackend;
use common_meta::peer::Peer;
use common_meta::region_keeper::{MemoryRegionKeeper, MemoryRegionKeeperRef, OperatingRegionGuard};
use common_meta::rpc::router::{LeaderState, Region, RegionRoute};
use common_meta::sequence::SequenceBuilder;
use common_meta::state_store::KvStateStore;
use common_procedure::local::{LocalManager, ManagerConfig};
use common_procedure::store::state_store::{KeyValueStream, StateStore};
use common_procedure::test_util::InMemoryPoisonStore;
use common_procedure::{
    Context as ProcedureContext, Procedure, ProcedureId, ProcedureManagerRef, ProcedureWithId,
    Status,
};
use common_procedure_test::MockContextProvider;
use common_telemetry::debug;
use futures::future::BoxFuture;
use store_api::storage::{RegionId, TableId};
use table::metadata::TableInfo;

use crate::cache_invalidator::MetasrvCacheInvalidator;
use crate::error::{self, Error, Result};
use crate::handler::HeartbeatMailbox;
use crate::metasrv::MetasrvInfo;
use crate::procedure::region_migration::close_downgraded_region::CloseDowngradedRegion;
use crate::procedure::region_migration::downgrade_leader_region::DowngradeLeaderRegion;
use crate::procedure::region_migration::flush_leader_region::PreFlushRegion;
use crate::procedure::region_migration::manager::{
    RegionFollowerMigrationProcedureFactory, RegionMigrationProcedureGuard,
    RegionMigrationProcedureTracker,
};
use crate::procedure::region_migration::migration_abort::RegionMigrationAbort;
use crate::procedure::region_migration::migration_end::RegionMigrationEnd;
use crate::procedure::region_migration::open_candidate_region::OpenCandidateRegion;
use crate::procedure::region_migration::update_metadata::UpdateMetadata;
use crate::procedure::region_migration::upgrade_candidate_region::UpgradeCandidateRegion;
use crate::procedure::region_migration::{
    Context, ContextFactory, DefaultContextFactory, PersistentContext, RegionMigrationTaskBatch,
    RegionMigrationTriggerReason, State, VolatileContext,
};
use crate::procedure::test_util::{MailboxContext, MockHeartbeatReceiver, send_mock_reply};
use crate::service::mailbox::Channel;

/// `TestingEnv` provides components during the tests.
pub struct TestingEnv {
    table_metadata_manager: TableMetadataManagerRef,
    mailbox_ctx: MailboxContext,
    opening_region_keeper: MemoryRegionKeeperRef,
    server_addr: String,
    procedure_manager: ProcedureManagerRef,
    tracker: RegionMigrationProcedureTracker,
    kv_backend: KvBackendRef,
}

impl Default for TestingEnv {
    fn default() -> Self {
        Self::new()
    }
}

impl TestingEnv {
    /// Returns an empty [TestingEnv].
    pub fn new() -> Self {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let table_metadata_manager = Arc::new(TableMetadataManager::new(kv_backend.clone()));

        let mailbox_sequence =
            SequenceBuilder::new("test_heartbeat_mailbox", kv_backend.clone()).build();

        let mailbox_ctx = MailboxContext::new(mailbox_sequence);
        let opening_region_keeper = Arc::new(MemoryRegionKeeper::default());

        let state_store = Arc::new(KvStateStore::new(kv_backend.clone()));
        let poison_manager = Arc::new(InMemoryPoisonStore::default());
        let procedure_manager = Arc::new(LocalManager::new(
            ManagerConfig::default(),
            state_store,
            poison_manager,
            None,
            None,
        ));

        Self {
            table_metadata_manager,
            opening_region_keeper,
            mailbox_ctx,
            server_addr: "localhost".to_string(),
            procedure_manager,
            tracker: Default::default(),
            kv_backend,
        }
    }

    /// Returns the [KvBackendRef].
    pub fn kv_backend(&self) -> KvBackendRef {
        self.kv_backend.clone()
    }

    /// Returns the [RegionMigrationProcedureTracker].
    pub(crate) fn tracker(&self) -> RegionMigrationProcedureTracker {
        self.tracker.clone()
    }

    /// Returns a context of region migration procedure.
    pub fn context_factory(&self) -> DefaultContextFactory {
        DefaultContextFactory {
            table_metadata_manager: self.table_metadata_manager.clone(),
            opening_region_keeper: self.opening_region_keeper.clone(),
            volatile_ctx: Default::default(),
            in_memory_key: Arc::new(MemoryKvBackend::default()),
            mailbox: self.mailbox_ctx.mailbox().clone(),
            server_addr: self.server_addr.clone(),
            region_failure_detector_controller: Arc::new(NoopRegionFailureDetectorControl),
            cache_invalidator: Arc::new(MetasrvCacheInvalidator::new(
                self.mailbox_ctx.mailbox().clone(),
                MetasrvInfo {
                    server_addr: self.server_addr.clone(),
                },
            )),
        }
    }

    /// Returns a context factory using the supplied metadata manager.
    pub(crate) fn context_factory_with_metadata(
        &self,
        table_metadata_manager: TableMetadataManagerRef,
    ) -> DefaultContextFactory {
        DefaultContextFactory {
            table_metadata_manager,
            ..self.context_factory()
        }
    }

    /// Returns the mutable [MailboxContext].
    pub fn mailbox_context(&mut self) -> &mut MailboxContext {
        &mut self.mailbox_ctx
    }

    /// Creates the table of a batch of two regions and returns their ids. The leader of the
    /// first region is neither peer 1 nor peer 2; the second region is led by
    /// `downgraded_leader` in the downgrading state.
    pub(crate) async fn create_batch_with_moved_leader(
        &self,
        downgraded_leader: DatanodeId,
    ) -> Vec<RegionId> {
        let moved = RegionId::new(1024, 1);
        let downgraded = RegionId::new(1024, 2);
        let region_routes = vec![
            RegionRoute {
                region: Region::new_test(moved),
                leader_peer: Some(Peer::empty(3)),
                ..Default::default()
            },
            RegionRoute {
                region: Region::new_test(downgraded),
                leader_peer: Some(Peer::empty(downgraded_leader)),
                leader_state: Some(LeaderState::Downgrading),
                ..Default::default()
            },
        ];
        self.create_physical_table_metadata(new_test_table_info(1024), region_routes)
            .await;
        vec![moved, downgraded]
    }

    /// Returns the receiver of the messages broadcast to a frontend.
    pub(crate) async fn frontend_receiver(&mut self) -> MockHeartbeatReceiver {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        self.mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Frontend(1), tx)
            .await;
        rx
    }

    /// Returns the [TableMetadataManagerRef]
    pub fn table_metadata_manager(&self) -> &TableMetadataManagerRef {
        &self.table_metadata_manager
    }

    /// Returns the [MemoryRegionKeeperRef]
    pub fn opening_region_keeper(&self) -> &MemoryRegionKeeperRef {
        &self.opening_region_keeper
    }

    /// Returns a [ProcedureContext] with a random [ProcedureId] and a [MockContextProvider].
    pub fn procedure_context() -> ProcedureContext {
        ProcedureContext {
            procedure_id: ProcedureId::random(),
            provider: Arc::new(MockContextProvider::default()),
            event_context: None,
        }
    }

    /// Returns the [ProcedureManagerRef].
    pub fn procedure_manager(&self) -> &ProcedureManagerRef {
        &self.procedure_manager
    }

    // Creates a table metadata with the physical table route.
    pub async fn create_physical_table_metadata(
        &self,
        table_info: TableInfo,
        region_routes: Vec<RegionRoute>,
    ) {
        self.table_metadata_manager
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(region_routes),
                HashMap::default(),
            )
            .await
            .unwrap();
    }
}

/// Generates a [PersistentContext].
pub fn new_persistent_context(from: u64, to: u64, region_id: RegionId) -> PersistentContext {
    PersistentContext::new(
        vec![("greptime".into(), "public".into())],
        Peer::empty(from),
        Peer::empty(to),
        vec![region_id],
        Duration::from_secs(10),
        RegionMigrationTriggerReason::Unknown,
    )
}

/// The test suite for region migration procedure.
pub(crate) struct ProcedureMigrationTestSuite {
    pub(crate) env: TestingEnv,
    context: Context,
    state: Box<dyn State>,
}

/// The hook is called before the test starts.
pub(crate) type BeforeTest =
    Arc<dyn Fn(&mut ProcedureMigrationTestSuite) -> BoxFuture<'_, ()> + Send + Sync>;

/// State assertion function.
pub(crate) type StateAssertion = Arc<dyn Fn(&dyn State) + Send + Sync>;

/// Status assertion function.
pub(crate) type StatusAssertion = Arc<dyn Fn(Status) + Send + Sync>;

/// Error assertion function.
pub(crate) type ErrorAssertion = Arc<dyn Fn(Error) + Send + Sync>;

/// The type of assertion.
#[derive(Clone)]
pub(crate) enum Assertion {
    Simple(StateAssertion, StatusAssertion),
    Error(ErrorAssertion),
}

impl Assertion {
    /// Returns an [Assertion::Simple].
    pub(crate) fn simple<
        T: Fn(&dyn State) + Send + Sync + 'static,
        U: Fn(Status) + Send + Sync + 'static,
    >(
        state: T,
        status: U,
    ) -> Self {
        Self::Simple(Arc::new(state), Arc::new(status))
    }

    /// Returns an [Assertion::Error].
    pub(crate) fn error<T: Fn(Error) + Send + Sync + 'static>(error_assert: T) -> Self {
        Self::Error(Arc::new(error_assert))
    }
}

impl ProcedureMigrationTestSuite {
    /// Returns a [ProcedureMigrationTestSuite].
    pub(crate) fn new(persistent_ctx: PersistentContext, start: Box<dyn State>) -> Self {
        let env = TestingEnv::new();
        let context = env.context_factory().new_context(persistent_ctx);

        Self {
            env,
            context,
            state: start,
        }
    }

    /// Mocks the `next` of [State] is called.
    pub(crate) async fn next(
        &mut self,
        name: &str,
        before: Option<BeforeTest>,
        assertion: Assertion,
    ) -> Result<()> {
        debug!("suite test: {name}");

        if let Some(before) = before {
            before(self).await;
        }

        debug!("suite test: {name} invoking next");
        let procedure_ctx = new_procedure_context();
        let result = self.state.next(&mut self.context, &procedure_ctx).await;

        match assertion {
            Assertion::Simple(state_assert, status_assert) => {
                let (next, status) = result?;
                state_assert(&*next);
                status_assert(status);
                self.state = next;
            }
            Assertion::Error(error_assert) => {
                let error = result.unwrap_err();
                error_assert(error);
            }
        }

        Ok(())
    }

    /// Initializes table metadata.
    pub(crate) async fn init_table_metadata(
        &self,
        table_info: TableInfo,
        region_routes: Vec<RegionRoute>,
    ) {
        self.env
            .table_metadata_manager()
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(region_routes),
                HashMap::default(),
            )
            .await
            .unwrap();
    }

    /// Verifies table metadata after region migration.
    pub(crate) async fn verify_table_metadata(&self) {
        for region_id in &self.context.persistent_ctx.region_ids {
            let table_route = self
                .env
                .table_metadata_manager
                .table_route_manager()
                .table_route_storage()
                .get(region_id.table_id())
                .await
                .unwrap()
                .unwrap();
            let region_routes = table_route.region_routes().unwrap();

            let expected_leader_id = self.context.persistent_ctx.to_peer.id;
            let removed_follower_id = self.context.persistent_ctx.from_peer.id;

            let region_route = region_routes
                .iter()
                .find(|route| route.region.id == *region_id)
                .unwrap();

            assert!(!region_route.is_leader_downgrading());
            assert_eq!(
                region_route.leader_peer.as_ref().unwrap().id,
                expected_leader_id
            );
            assert!(
                !region_route
                    .follower_peers
                    .iter()
                    .any(|route| route.id == removed_follower_id)
            )
        }
    }
}

/// The step of test.
#[derive(Clone)]
pub(crate) enum Step {
    Setup((String, BeforeTest)),
    Next((String, Option<BeforeTest>, Assertion)),
}

impl Step {
    /// Returns the [Step::Setup].
    pub(crate) fn setup(name: &str, before: BeforeTest) -> Self {
        Self::Setup((name.to_string(), before))
    }

    /// Returns the [Step::Next].
    pub(crate) fn next(name: &str, before: Option<BeforeTest>, assertion: Assertion) -> Self {
        Self::Next((name.to_string(), before, assertion))
    }
}

/// The test runner of [ProcedureMigrationTestSuite].
pub(crate) struct ProcedureMigrationSuiteRunner {
    pub(crate) suite: ProcedureMigrationTestSuite,
    steps: Vec<Step>,
}

impl ProcedureMigrationSuiteRunner {
    /// Returns the [ProcedureMigrationSuiteRunner]
    pub(crate) fn new(suite: ProcedureMigrationTestSuite) -> Self {
        Self {
            suite,
            steps: vec![],
        }
    }

    /// Sets [Step]s .
    pub(crate) fn steps(self, steps: Vec<Step>) -> Self {
        Self {
            suite: self.suite,
            steps,
        }
    }

    /// Consumes all steps and runs once.
    pub(crate) async fn run_once(mut self) -> Self {
        for step in self.steps.drain(..) {
            match step {
                Step::Setup((name, before)) => {
                    debug!("Running the before hook: {name}");
                    before(&mut self.suite).await;
                }
                Step::Next((name, before, assertion)) => {
                    self.suite.next(&name, before, assertion).await.unwrap();
                }
            }
        }

        self
    }

    /// Returns [TestingEnv] of [ProcedureMigrationTestSuite].
    pub(crate) fn env(&self) -> &TestingEnv {
        &self.suite.env
    }
}

/// Asserts the [Status] needs to be persistent.
pub(crate) fn assert_need_persist(status: Status) {
    assert!(status.need_persist());
}

/// Asserts the [Status] doesn't need to be persistent.
pub(crate) fn assert_no_persist(status: Status) {
    assert!(!status.need_persist());
}

/// Asserts the [Status] should be [Status::Done].
pub(crate) fn assert_done(status: Status) {
    assert!(status.is_done());
}

/// Asserts the [State] should be [OpenCandidateRegion].
pub(crate) fn assert_open_candidate_region(next: &dyn State) {
    let _ = next.as_any().downcast_ref::<OpenCandidateRegion>().unwrap();
}

/// Asserts the [State] should be [FlushLeaderRegion].
pub(crate) fn assert_flush_leader_region(next: &dyn State) {
    let _ = next.as_any().downcast_ref::<PreFlushRegion>().unwrap();
}

/// Asserts the [State] should be [UpdateMetadata::Downgrade].
pub(crate) fn assert_update_metadata_downgrade(next: &dyn State) {
    let state = next.as_any().downcast_ref::<UpdateMetadata>().unwrap();
    assert_matches!(state, UpdateMetadata::Downgrade);
}

/// Asserts the [State] should be [UpdateMetadata::Upgrade].
pub(crate) fn assert_update_metadata_upgrade(next: &dyn State) {
    let state = next.as_any().downcast_ref::<UpdateMetadata>().unwrap();
    assert_matches!(state, UpdateMetadata::Upgrade);
}

/// Asserts the [State] should be [UpdateMetadata::Rollback].
pub(crate) fn assert_update_metadata_rollback(next: &dyn State) {
    let state = next.as_any().downcast_ref::<UpdateMetadata>().unwrap();
    assert_matches!(state, UpdateMetadata::Rollback);
}

/// Asserts the [State] should be [RegionMigrationEnd].
pub(crate) fn assert_region_migration_end(next: &dyn State) {
    let _ = next.as_any().downcast_ref::<RegionMigrationEnd>().unwrap();
}

/// Asserts the [State] should be [CloseDowngradedRegion].
pub(crate) fn assert_close_downgraded_region(next: &dyn State) {
    let _ = next
        .as_any()
        .downcast_ref::<CloseDowngradedRegion>()
        .unwrap();
}

/// Asserts the [State] should be [RegionMigrationAbort].
pub(crate) fn assert_region_migration_abort(next: &dyn State) {
    let _ = next
        .as_any()
        .downcast_ref::<RegionMigrationAbort>()
        .unwrap();
}

/// Asserts the [State] should be [DowngradeLeaderRegion].
pub(crate) fn assert_downgrade_leader_region(next: &dyn State) {
    let _ = next
        .as_any()
        .downcast_ref::<DowngradeLeaderRegion>()
        .unwrap();
}

/// Asserts the [State] should be [UpgradeCandidateRegion].
pub(crate) fn assert_upgrade_candidate_region(next: &dyn State) {
    let _ = next
        .as_any()
        .downcast_ref::<UpgradeCandidateRegion>()
        .unwrap();
}

/// Mocks the reply from the datanode.
pub(crate) fn mock_datanode_reply(
    peer_id: DatanodeId,
    msg: Arc<dyn Fn(u64) -> Result<MailboxMessage> + Send + Sync>,
) -> BeforeTest {
    Arc::new(move |suite| {
        let msg_moved = msg.clone();
        Box::pin(async move {
            let mailbox_ctx = suite.env.mailbox_context();
            let mailbox = mailbox_ctx.mailbox().clone();
            let (tx, rx) = tokio::sync::mpsc::channel(1);

            mailbox_ctx
                .insert_heartbeat_response_receiver(Channel::Datanode(peer_id), tx)
                .await;

            send_mock_reply(mailbox, rx, move |id| msg_moved(id));
        })
    })
}

/// Setups the [State] of the [ProcedureMigrationTestSuite].
pub(crate) fn setup_state(
    state_factory: Arc<dyn Fn() -> Box<dyn State> + Send + Sync>,
) -> BeforeTest {
    Arc::new(move |suite| {
        let factory_moved = state_factory.clone();
        Box::pin(async move {
            suite.state = factory_moved();
        })
    })
}

/// Setups the [VolatileContext] of the [Context].
pub(crate) fn reset_volatile_ctx(suite: &mut ProcedureMigrationTestSuite) -> BoxFuture<'_, ()> {
    Box::pin(async {
        suite.context.volatile_ctx = VolatileContext::default();
    })
}

/// Merges the batch of [BeforeTest].
pub(crate) fn merge_before_test_fn(hooks: Vec<BeforeTest>) -> BeforeTest {
    Arc::new(move |suite| {
        let hooks_moved = hooks.clone();
        Box::pin(async move {
            for hook in hooks_moved {
                hook(suite).await;
            }
        })
    })
}

/// The factory of [MailboxMessage].
type MailboxMessageFactory = Arc<dyn Fn(u64) -> Result<MailboxMessage> + Send + Sync>;

/// Merges the batch of [MailboxMessageFactory] and all [MailboxMessageFactory] only will be executed once.
pub(crate) fn merge_mailbox_messages(msgs: Vec<MailboxMessageFactory>) -> MailboxMessageFactory {
    let counter = Arc::new(AtomicUsize::new(0));
    let l = msgs.len();

    Arc::new(move |id| {
        let cur = counter.fetch_add(1, Ordering::Relaxed) % l;

        debug!("Sending message id: {id} use message[{cur}]");
        msgs[cur](id)
    })
}

#[test]
fn test_merge_mailbox_messages() {
    let merged_factory = merge_mailbox_messages(vec![
        Arc::new(|_| error::UnexpectedSnafu { violated: "first" }.fail()),
        Arc::new(|_| error::UnexpectedSnafu { violated: "second" }.fail()),
    ]);

    if let error::Error::Unexpected { violated, .. } = merged_factory(0).unwrap_err() {
        assert_eq!(violated, "first");
    } else {
        unreachable!()
    }

    if let error::Error::Unexpected { violated, .. } = merged_factory(0).unwrap_err() {
        assert_eq!(violated, "second");
    } else {
        unreachable!()
    }
}

/// Asserts that the next message of `rx` invalidates the table caches of `table_ids`.
pub(crate) fn assert_table_cache_invalidated(
    rx: &mut MockHeartbeatReceiver,
    table_ids: &[TableId],
) {
    let msg = rx.try_recv().unwrap().unwrap().mailbox_message.unwrap();
    let Instruction::InvalidateCaches(mut cache_idents) =
        HeartbeatMailbox::json_instruction(&msg).unwrap()
    else {
        unreachable!()
    };
    cache_idents.sort_by_key(|ident| match ident {
        CacheIdent::TableId(table_id) => *table_id,
        _ => unreachable!(),
    });
    let expected = table_ids
        .iter()
        .map(|table_id| CacheIdent::TableId(*table_id))
        .collect::<Vec<_>>();
    assert_eq!(cache_idents, expected);
}

/// Returns a new [ProcedureContext].
pub fn new_procedure_context() -> ProcedureContext {
    ProcedureContext {
        procedure_id: ProcedureId::random(),
        provider: Arc::new(MockContextProvider::default()),
        event_context: None,
    }
}

/// A migration about to roll back: its region is led by the source peer in the downgrading state,
/// and registered on the target peer as the migration's candidate.
pub(crate) struct CandidateRollback {
    /// Creates contexts on the table metadata whose transactions are observed.
    pub(crate) context_factory: DefaultContextFactory,
    /// The candidate registration of the region on the target peer.
    pub(crate) guard: OperatingRegionGuard,
    /// Whether the keeper held no registration before each transaction since the setup.
    pub(crate) keeper_empty_at_txn: Arc<Mutex<Vec<bool>>>,
}

impl CandidateRollback {
    /// Creates the table of `persistent_ctx` and the candidate registration of its region.
    pub(crate) async fn new(env: &TestingEnv, persistent_ctx: &PersistentContext) -> Self {
        let (table_metadata_manager, keeper_empty_at_txn) =
            table_metadata_manager_observing_keeper(env.opening_region_keeper().clone());
        let region_id = persistent_ctx.region_ids[0];
        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(persistent_ctx.from_peer.clone()),
            leader_state: Some(LeaderState::Downgrading),
            ..Default::default()
        }];
        table_metadata_manager
            .create_table_metadata(
                new_test_table_info(region_id.table_id()),
                TableRouteValue::physical(region_routes),
                HashMap::default(),
            )
            .await
            .unwrap();
        keeper_empty_at_txn.lock().unwrap().clear();
        let guard = env
            .opening_region_keeper()
            .register_candidate_region(persistent_ctx.to_peer.id, region_id)
            .unwrap();
        Self {
            context_factory: env.context_factory_with_metadata(table_metadata_manager),
            guard,
            keeper_empty_at_txn,
        }
    }
}

/// Asserts that the table metadata was written at least once after the setup, and that the
/// candidate registration was gone before every such write.
pub(crate) fn assert_registration_dropped_before_route_write(
    keeper_empty_at_txn: &Mutex<Vec<bool>>,
) {
    let keeper_empty_at_txn = keeper_empty_at_txn.lock().unwrap();
    assert!(!keeper_empty_at_txn.is_empty());
    assert!(keeper_empty_at_txn.iter().all(|empty| *empty));
}

/// Returns a table metadata manager that records, before each of its transactions, whether
/// `keeper` holds no registration.
fn table_metadata_manager_observing_keeper(
    keeper: MemoryRegionKeeperRef,
) -> (TableMetadataManagerRef, Arc<Mutex<Vec<bool>>>) {
    let keeper_empty_at_txn = Arc::new(Mutex::new(Vec::new()));
    let recorded = keeper_empty_at_txn.clone();
    let kv_backend = Arc::new(TxnObservingKvBackend {
        inner: Arc::new(MemoryKvBackend::new()),
        before_txn: Box::new(move || recorded.lock().unwrap().push(keeper.is_empty())),
    });
    (
        Arc::new(TableMetadataManager::new(kv_backend)),
        keeper_empty_at_txn,
    )
}

struct TestFollowerMigration {
    _guards: Vec<RegionMigrationProcedureGuard>,
}

#[async_trait::async_trait]
impl Procedure for TestFollowerMigration {
    fn type_name(&self) -> &str {
        "test-follower-migration"
    }
    async fn execute(
        &mut self,
        _: &common_procedure::Context,
    ) -> common_procedure::Result<common_procedure::Status> {
        Ok(common_procedure::Status::done())
    }
    fn dump(&self) -> common_procedure::Result<String> {
        Ok("{}".into())
    }
    fn lock_key(&self) -> common_procedure::LockKey {
        common_procedure::LockKey::new(vec![])
    }
}

#[derive(Default)]
pub(crate) struct TestRegionFollowerMigrationProcedureFactory {
    pub(crate) task: Mutex<Option<RegionMigrationTaskBatch>>,
}

#[async_trait::async_trait]
impl RegionFollowerMigrationProcedureFactory for TestRegionFollowerMigrationProcedureFactory {
    async fn build(
        &self,
        context: common_procedure::ProcedureContext,
        task: RegionMigrationTaskBatch,
        guards: Vec<RegionMigrationProcedureGuard>,
    ) -> Result<ProcedureWithId> {
        *self.task.lock().unwrap() = Some(task);
        Ok(
            ProcedureWithId::with_random_id(Box::new(TestFollowerMigration { _guards: guards }))
                .with_context(context),
        )
    }
}

/// A [`StateStore`] that holds procedure recovery until `release` is notified.
pub struct RecoveryGate {
    store: KvStateStore,
    /// Notified when recovery starts loading procedures.
    pub entered: tokio::sync::Notify,
    /// Lets the held recovery continue.
    pub release: tokio::sync::Notify,
}

impl RecoveryGate {
    pub fn new(kv_backend: KvBackendRef) -> Self {
        Self {
            store: KvStateStore::new(kv_backend),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }
}

#[async_trait::async_trait]
impl StateStore for RecoveryGate {
    async fn put(&self, key: &str, value: Vec<u8>) -> common_procedure::Result<()> {
        self.store.put(key, value).await
    }

    async fn walk_top_down(&self, path: &str) -> common_procedure::Result<KeyValueStream> {
        if path == "procedure/" {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.store.walk_top_down(path).await
    }

    async fn batch_delete(&self, keys: &[String]) -> common_procedure::Result<()> {
        self.store.batch_delete(keys).await
    }

    async fn delete(&self, key: &str) -> common_procedure::Result<()> {
        self.store.delete(key).await
    }
}
