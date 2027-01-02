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

use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use api::region::RegionResponse;
use async_trait::async_trait;
use common_error::ext::BoxedError;
use common_function::function_factory::ScalarFunctionFactory;
use common_query::Output;
use common_runtime::Runtime;
use common_runtime::runtime::{BuilderBuild, RuntimeTrait};
use datafusion::catalog::TableFunction;
use datafusion::dataframe::DataFrame;
use datafusion_expr::{AggregateUDF, LogicalPlan, WindowUDF};
use query::planner::LogicalPlanner;
use query::query_engine::{DescribeResult, QueryEngineState};
use query::{QueryEngine, QueryEngineContext};
use servers_api::grpc::FlightCompression;
use session::context::QueryContextRef;
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::{
    RegionEngine, RegionRole, RegionScannerRef, RegionStatistic, RemapManifestsRequest,
    RemapManifestsResponse, SetRegionRoleStateResponse, SettableRegionRoleState,
    SyncRegionFromRequest, SyncRegionFromResponse,
};
use store_api::region_request::{AffectedRows, RegionRequest};
use store_api::storage::{RegionId, ScanRequest, SequenceNumber};
use table::TableRef;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::{Error, NotYetImplementedSnafu};
use crate::event_listener::NoopRegionServerEventListener;
use crate::region_server::RegionServer;

#[derive(Default)]
pub struct MockQueryEngine {
    pub execute: Option<fn() -> Output>,
    pub engine_context: Option<fn(QueryContextRef) -> QueryEngineContext>,
}

#[async_trait]
impl QueryEngine for MockQueryEngine {
    fn as_any(&self) -> &dyn Any {
        self as _
    }

    fn planner(&self) -> Arc<dyn LogicalPlanner> {
        unimplemented!()
    }

    fn name(&self) -> &str {
        "MockQueryEngine"
    }

    async fn describe(
        &self,
        _plan: LogicalPlan,
        _query_ctx: QueryContextRef,
    ) -> query::error::Result<DescribeResult> {
        unimplemented!()
    }

    async fn execute(
        &self,
        _plan: LogicalPlan,
        _query_ctx: QueryContextRef,
    ) -> query::error::Result<Output> {
        Ok(self.execute.expect("unexpected query execution")())
    }

    fn register_aggregate_function(&self, _func: AggregateUDF) {}

    fn register_scalar_function(&self, _func: ScalarFunctionFactory) {}

    fn register_table_function(&self, _func: Arc<TableFunction>) {}

    fn register_window_function(&self, _func: WindowUDF) {}

    fn read_table(&self, _table: TableRef) -> query::error::Result<DataFrame> {
        unimplemented!()
    }

    fn engine_context(
        &self,
        query_ctx: QueryContextRef,
    ) -> query::error::Result<QueryEngineContext> {
        match self.engine_context {
            Some(build) => Ok(build(query_ctx)),
            None => unimplemented!(),
        }
    }
    fn engine_state(&self) -> &QueryEngineState {
        unimplemented!()
    }
}

/// Create a region server without any engine
pub fn mock_region_server() -> RegionServer {
    RegionServer::new(
        Arc::new(MockQueryEngine::default()),
        Runtime::builder().build().unwrap(),
        Box::new(NoopRegionServerEventListener),
        FlightCompression::default(),
    )
}

pub type MockRequestHandler =
    Box<dyn Fn(RegionId, RegionRequest) -> Result<AffectedRows, Error> + Send + Sync>;

pub type MockSetReadonlyGracefullyHandler = Box<
    dyn Fn(RegionId, SettableRegionRoleState) -> Result<SetRegionRoleStateResponse, Error>
        + Send
        + Sync,
>;

pub type MockGetMetadataHandler =
    Box<dyn Fn(RegionId) -> Result<RegionMetadataRef, Error> + Send + Sync>;

pub type MockSyncRegionHandler = Box<
    dyn Fn(RegionId, SyncRegionFromRequest) -> Result<SyncRegionFromResponse, Error> + Send + Sync,
>;

pub type MockStopHandler = Box<dyn Fn() -> Result<(), Error> + Send + Sync>;

pub struct MockRegionEngine {
    sender: Sender<(RegionId, RegionRequest)>,
    pub(crate) handle_request_delay: Option<Duration>,
    pub(crate) handle_request_mock_fn: Option<MockRequestHandler>,
    pub(crate) handle_set_readonly_gracefully_mock_fn: Option<MockSetReadonlyGracefullyHandler>,
    pub(crate) handle_get_metadata_mock_fn: Option<MockGetMetadataHandler>,
    pub(crate) handle_sync_region_mock_fn: Option<MockSyncRegionHandler>,
    pub(crate) handle_stop_mock_fn: Option<MockStopHandler>,
    pub(crate) mock_role: Option<Option<RegionRole>>,
    pub(crate) mock_confirmed_leader: Option<bool>,
    pub(crate) mock_skip_wal_writes: bool,
    /// The candidate lease ids of the leases the engine received.
    pub(crate) candidate_lease_ids: Mutex<Vec<Option<u64>>>,
    /// How many times the backfilled metadata was persisted.
    pub(crate) persisted_backfills: AtomicUsize,
    engine: String,
}

impl MockRegionEngine {
    pub fn new(engine: &str) -> (Arc<Self>, Receiver<(RegionId, RegionRequest)>) {
        let (tx, rx) = tokio::sync::mpsc::channel(8);

        (
            Arc::new(Self {
                handle_request_delay: None,
                sender: tx,
                handle_request_mock_fn: None,
                handle_set_readonly_gracefully_mock_fn: None,
                handle_get_metadata_mock_fn: None,
                handle_sync_region_mock_fn: None,
                handle_stop_mock_fn: None,
                mock_role: None,
                mock_confirmed_leader: None,
                mock_skip_wal_writes: false,
                candidate_lease_ids: Mutex::default(),
                persisted_backfills: AtomicUsize::default(),
                engine: engine.to_string(),
            }),
            rx,
        )
    }

    pub fn with_mock_fn(
        engine: &str,
        mock_fn: MockRequestHandler,
    ) -> (Arc<Self>, Receiver<(RegionId, RegionRequest)>) {
        let (tx, rx) = tokio::sync::mpsc::channel(8);

        (
            Arc::new(Self {
                handle_request_delay: None,
                sender: tx,
                handle_request_mock_fn: Some(mock_fn),
                handle_set_readonly_gracefully_mock_fn: None,
                handle_get_metadata_mock_fn: None,
                handle_sync_region_mock_fn: None,
                handle_stop_mock_fn: None,
                mock_role: None,
                mock_confirmed_leader: None,
                mock_skip_wal_writes: false,
                candidate_lease_ids: Mutex::default(),
                persisted_backfills: AtomicUsize::default(),
                engine: engine.to_string(),
            }),
            rx,
        )
    }

    pub fn with_metadata_mock_fn(
        engine: &str,
        mock_fn: MockGetMetadataHandler,
    ) -> (Arc<Self>, Receiver<(RegionId, RegionRequest)>) {
        let (tx, rx) = tokio::sync::mpsc::channel(8);

        (
            Arc::new(Self {
                handle_request_delay: None,
                sender: tx,
                handle_request_mock_fn: None,
                handle_set_readonly_gracefully_mock_fn: None,
                handle_get_metadata_mock_fn: Some(mock_fn),
                handle_sync_region_mock_fn: None,
                handle_stop_mock_fn: None,
                mock_role: None,
                mock_confirmed_leader: None,
                mock_skip_wal_writes: false,
                candidate_lease_ids: Mutex::default(),
                persisted_backfills: AtomicUsize::default(),
                engine: engine.to_string(),
            }),
            rx,
        )
    }

    pub fn with_custom_apply_fn<F>(
        engine: &str,
        apply: F,
    ) -> (Arc<Self>, Receiver<(RegionId, RegionRequest)>)
    where
        F: FnOnce(&mut MockRegionEngine),
    {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let mut region_engine = Self {
            handle_request_delay: None,
            sender: tx,
            handle_request_mock_fn: None,
            handle_set_readonly_gracefully_mock_fn: None,
            handle_get_metadata_mock_fn: None,
            handle_sync_region_mock_fn: None,
            handle_stop_mock_fn: None,
            mock_role: None,
            mock_confirmed_leader: None,
            mock_skip_wal_writes: false,
            candidate_lease_ids: Mutex::default(),
            persisted_backfills: AtomicUsize::default(),
            engine: engine.to_string(),
        };

        apply(&mut region_engine);

        (Arc::new(region_engine), rx)
    }
}

#[async_trait::async_trait]
impl RegionEngine for MockRegionEngine {
    fn name(&self) -> &str {
        &self.engine
    }

    async fn handle_request(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> Result<RegionResponse, BoxedError> {
        if let Some(delay) = self.handle_request_delay {
            tokio::time::sleep(delay).await;
        }
        if let Some(mock_fn) = &self.handle_request_mock_fn {
            return mock_fn(region_id, request)
                .map_err(BoxedError::new)
                .map(RegionResponse::new);
        };

        let _ = self.sender.send((region_id, request)).await;
        Ok(RegionResponse::new(0))
    }

    async fn handle_query(
        &self,
        _region_id: RegionId,
        _request: ScanRequest,
    ) -> Result<RegionScannerRef, BoxedError> {
        Err(BoxedError::new(
            NotYetImplementedSnafu { what: "blah" }.build(),
        ))
    }

    async fn get_metadata(&self, region_id: RegionId) -> Result<RegionMetadataRef, BoxedError> {
        if let Some(mock_fn) = &self.handle_get_metadata_mock_fn {
            return mock_fn(region_id).map_err(BoxedError::new);
        };

        unimplemented!()
    }

    fn region_statistic(&self, _region_id: RegionId) -> Option<RegionStatistic> {
        unimplemented!()
    }

    async fn get_committed_sequence(&self, _: RegionId) -> Result<SequenceNumber, BoxedError> {
        unimplemented!()
    }

    async fn stop(&self) -> Result<(), BoxedError> {
        if let Some(mock_fn) = &self.handle_stop_mock_fn {
            return mock_fn().map_err(BoxedError::new);
        }
        Ok(())
    }

    fn set_region_role(&self, _region_id: RegionId, _role: RegionRole) -> Result<(), BoxedError> {
        Ok(())
    }

    fn set_region_role_with_lease(
        &self,
        _region_id: RegionId,
        role: RegionRole,
        _sent_at: std::time::Instant,
        _deadline: std::time::Instant,
        candidate_lease_id: Option<u64>,
    ) -> Result<bool, BoxedError> {
        self.candidate_lease_ids
            .lock()
            .unwrap()
            .push(candidate_lease_id);
        // A mocked role stays, so a grant of another role is not applied.
        Ok(self.mock_role.flatten().is_none_or(|mocked| mocked == role))
    }

    async fn persist_backfilled_metadata(&self, _region_id: RegionId) -> Result<(), BoxedError> {
        self.persisted_backfills.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn set_region_role_state_gracefully(
        &self,
        region_id: RegionId,
        region_role_state: SettableRegionRoleState,
    ) -> Result<SetRegionRoleStateResponse, BoxedError> {
        if let Some(mock_fn) = &self.handle_set_readonly_gracefully_mock_fn {
            return mock_fn(region_id, region_role_state).map_err(BoxedError::new);
        };

        unreachable!()
    }

    fn role(&self, _region_id: RegionId) -> Option<RegionRole> {
        if let Some(role) = self.mock_role {
            return role;
        }
        Some(RegionRole::Leader)
    }

    fn is_confirmed_leader(&self, region_id: RegionId) -> Option<bool> {
        self.role(region_id).map(|role| {
            self.mock_confirmed_leader
                .unwrap_or(role != RegionRole::Follower)
        })
    }

    fn has_skip_wal_writes(&self, _region_id: RegionId) -> bool {
        self.mock_skip_wal_writes
    }

    async fn sync_region(
        &self,
        region_id: RegionId,
        request: SyncRegionFromRequest,
    ) -> Result<SyncRegionFromResponse, BoxedError> {
        if let Some(mock_fn) = &self.handle_sync_region_mock_fn {
            return mock_fn(region_id, request).map_err(BoxedError::new);
        };

        Ok(SyncRegionFromResponse::Mito { synced: true })
    }

    async fn remap_manifests(
        &self,
        _request: RemapManifestsRequest,
    ) -> Result<RemapManifestsResponse, BoxedError> {
        unimplemented!()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
