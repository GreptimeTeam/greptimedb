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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common_meta::ddl::DdlContext;
use common_meta::key::table_route::TableRouteValue;
use common_meta::key::test_utils::{new_test_table_info, new_test_table_info_with_name};
use common_meta::key::{TableMetadataManager, TableMetadataManagerRef};
use common_meta::kv_backend::KvBackendRef;
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_meta::node_manager::NodeManagerRef;
use common_meta::peer::Peer;
use common_meta::region_registry::LeaderRegionRegistry;
use common_meta::rpc::router::{Region, RegionRoute};
use common_meta::sequence::SequenceBuilder;
use common_meta::test_util::MockDatanodeManager;
use common_meta::test_util::new_ddl_context_with_kv_backend;
use common_meta::wal_provider::RegionWalOptions;
use common_procedure::{Context as ProcedureContext, ProcedureId, Status};
use common_procedure_test::MockContextProvider;
use common_wal::options::WalOptions;
use datatypes::value::Value;
use partition::expr::{PartitionExpr, col};
use store_api::storage::{RegionId, TableId};
use table::table_name::TableName;
use uuid::Uuid;

use crate::cache_invalidator::MetasrvCacheInvalidator;
use crate::metasrv::MetasrvInfo;
use crate::procedure::repartition::group::{
    Context, PersistentContext, PrivateSplit, VolatileContext,
};
use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
use crate::procedure::repartition::{
    Context as ParentContext, PersistentContext as ParentPersistentContext, RepartitionProcedure,
};
pub use crate::procedure::test_util::test_region_wal_options;
use crate::procedure::test_util::{MailboxContext, new_leader_region};

/// `TestingEnv` provides components during the tests.
pub struct TestingEnv {
    pub kv_backend: KvBackendRef,
    pub table_metadata_manager: TableMetadataManagerRef,
    pub mailbox_ctx: MailboxContext,
    pub server_addr: String,
}

impl Default for TestingEnv {
    fn default() -> Self {
        Self::new()
    }
}

impl TestingEnv {
    pub fn new() -> Self {
        let kv_backend = Arc::new(MemoryKvBackend::new()) as KvBackendRef;
        let table_metadata_manager = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        let mailbox_sequence =
            SequenceBuilder::new("test_heartbeat_mailbox", kv_backend.clone()).build();
        let mailbox_ctx = MailboxContext::new(mailbox_sequence);

        Self {
            kv_backend,
            table_metadata_manager,
            mailbox_ctx,
            server_addr: "localhost".to_string(),
        }
    }

    pub fn create_context(&self, persistent_context: PersistentContext) -> Context {
        self.create_context_with_node_manager(
            persistent_context,
            Arc::new(MockDatanodeManager::new(())),
        )
    }

    pub fn create_context_with_node_manager(
        &self,
        persistent_context: PersistentContext,
        node_manager: NodeManagerRef,
    ) -> Context {
        let cache_invalidator = Arc::new(MetasrvCacheInvalidator::new(
            self.mailbox_ctx.mailbox().clone(),
            MetasrvInfo {
                server_addr: String::new(),
            },
        ));

        Context {
            persistent_ctx: persistent_context,
            table_metadata_manager: self.table_metadata_manager.clone(),
            cache_invalidator,
            node_manager,
            leader_region_registry: Arc::new(LeaderRegionRegistry::new()),
            mailbox: self.mailbox_ctx.mailbox().clone(),
            server_addr: self.server_addr.clone(),
            start_time: Instant::now(),
            volatile_ctx: VolatileContext::default(),
        }
    }

    pub fn procedure_context() -> ProcedureContext {
        ProcedureContext {
            procedure_id: ProcedureId::random(),
            provider: Arc::new(MockContextProvider::default()),
            event_context: None,
        }
    }

    pub async fn create_physical_table_metadata(
        &self,
        table_id: TableId,
        region_routes: Vec<RegionRoute>,
    ) {
        self.create_physical_table_metadata_with_wal_options(
            table_id,
            region_routes,
            HashMap::default(),
        )
        .await;
    }

    pub async fn create_physical_table_metadata_with_wal_options(
        &self,
        table_id: TableId,
        region_routes: Vec<RegionRoute>,
        region_wal_options: RegionWalOptions,
    ) {
        self.table_metadata_manager
            .create_table_metadata(
                new_test_table_info(table_id),
                TableRouteValue::physical(region_routes),
                region_wal_options,
            )
            .await
            .unwrap();
    }

    pub async fn create_physical_table_metadata_for_repartition(
        &self,
        table_id: TableId,
        region_routes: Vec<RegionRoute>,
        region_wal_options: RegionWalOptions,
    ) {
        let mut table_info = new_test_table_info_with_name(table_id, "test_table");
        table_info.meta.column_ids = vec![0, 1, 2];

        self.table_metadata_manager
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(region_routes),
                region_wal_options,
            )
            .await
            .unwrap();
    }

    pub fn ddl_context(&self, node_manager: NodeManagerRef) -> DdlContext {
        new_ddl_context_with_kv_backend(node_manager, self.kv_backend.clone())
    }
}

pub fn range_expr(col_name: &str, start: i64, end: i64) -> PartitionExpr {
    col(col_name)
        .gt_eq(Value::Int64(start))
        .and(col(col_name).lt(Value::Int64(end)))
}

pub fn new_persistent_context(
    table_id: TableId,
    sources: Vec<SourceRegionDescriptor>,
    targets: Vec<TargetRegionDescriptor>,
) -> PersistentContext {
    PersistentContext {
        group_id: Uuid::new_v4(),
        parent_procedure_id: Some(ProcedureId::random()),
        catalog_name: "test_catalog".to_string(),
        schema_name: "test_schema".to_string(),
        table_name: Some("test_table".to_string()),
        table_id,
        sources,
        targets,
        region_mapping: HashMap::new(),
        group_prepare_result: None,
        staging_manifest_paths: HashMap::new(),
        sync_region: false,
        allocated_region_ids: vec![],
        pending_deallocate_region_ids: vec![],
        timeout: Duration::from_secs(120),
    }
}

pub fn test_region_route(region_id: RegionId, partition_expr: &str) -> RegionRoute {
    RegionRoute {
        region: Region {
            id: region_id,
            partition_expr: partition_expr.to_string(),
            ..Default::default()
        },
        leader_peer: Some(Peer::empty(1)),
        ..Default::default()
    }
}

/// Creates a table with the regions 1 and 7, and returns a split of region 1 into the regions 2,
/// 3 and 4 with their placement.
pub(crate) async fn new_private_split(
    env: &TestingEnv,
    table_id: TableId,
) -> (PersistentContext, PrivateSplit) {
    let source = RegionId::new(table_id, 1);
    let source_expr = range_expr("x", 0, 100);
    let other_expr = range_expr("x", 100, 200).as_json_str().unwrap();
    let mut other = test_region_route(RegionId::new(table_id, 7), &other_expr);
    other.leader_peer = Some(Peer::empty(14));
    env.create_physical_table_metadata_for_repartition(
        table_id,
        vec![
            test_region_route(source, &source_expr.as_json_str().unwrap()),
            other,
        ],
        [1, 7].map(|n| (n, WalOptions::RaftEngine)).into(),
    )
    .await;
    let mut targets = vec![];
    let mut target_routes = vec![];
    for (number, datanode, start, end) in [(2, 1, 0, 50), (3, 12, 50, 80), (4, 14, 80, 100)] {
        let region_id = RegionId::new(table_id, number);
        let partition_expr = range_expr("x", start, end);
        let mut route = test_region_route(region_id, &partition_expr.as_json_str().unwrap());
        route.leader_peer = Some(Peer::empty(datanode));
        route.set_leader_staging();
        target_routes.push(route);
        targets.push(TargetRegionDescriptor {
            region_id,
            partition_expr,
        });
    }
    let target_ids: Vec<_> = targets.iter().map(|target| target.region_id).collect();
    let mut persistent_ctx = new_persistent_context(
        table_id,
        vec![SourceRegionDescriptor::partitioned(source, source_expr)],
        targets,
    );
    persistent_ctx.region_mapping = HashMap::from([(source, target_ids.clone())]);
    persistent_ctx.allocated_region_ids = target_ids;
    persistent_ctx.pending_deallocate_region_ids = vec![source];

    let manager = &env.table_metadata_manager;
    let table_info = manager.table_info_manager().get(table_id).await.unwrap();
    let (_, route) = manager
        .table_route_manager()
        .get_physical_table_route(table_id)
        .await
        .unwrap();
    let split = PrivateSplit {
        original_version: route.version(),
        table_info: table_info.unwrap().into_inner().table_info,
        target_routes,
        wal_options: [2, 3, 4].map(|n| (n, WalOptions::RaftEngine)).into(),
    };
    (persistent_ctx, split)
}

pub async fn current_parent_region_routes(ctx: &ParentContext) -> Vec<RegionRoute> {
    let table_route_value = ctx.get_table_route_value().await.unwrap().into_inner();
    table_route_value.region_routes().unwrap().clone()
}

pub fn new_parent_context(
    env: &TestingEnv,
    node_manager: NodeManagerRef,
    table_id: TableId,
) -> ParentContext {
    let ddl_ctx = env.ddl_context(node_manager);
    let persistent_ctx = ParentPersistentContext::new(
        TableName::new("test_catalog", "test_schema", "test_table"),
        table_id,
        None,
    );

    ParentContext::new(
        &ddl_ctx,
        env.mailbox_ctx.mailbox().clone(),
        env.server_addr.clone(),
        persistent_ctx,
    )
}

/// Records `region_ids` as leader regions that reported to this metasrv, with
/// `has_pending_tails`, as their heartbeats do.
pub fn report_leader_regions(
    ctx: &ParentContext,
    region_ids: &[RegionId],
    has_pending_tails: bool,
) {
    let leaders = region_ids
        .iter()
        .map(|region_id| (*region_id, new_leader_region(0, has_pending_tails)))
        .collect();
    ctx.leader_region_registry.batch_put(leaders);
}

pub fn assert_parent_state<T: 'static>(procedure: &RepartitionProcedure) {
    assert!(procedure.state.as_any().is::<T>());
}

pub fn extract_subprocedure_ids(status: Status) -> Vec<ProcedureId> {
    let Status::Suspended { subprocedures, .. } = status else {
        panic!("expected suspended status");
    };

    subprocedures
        .into_iter()
        .map(|procedure| procedure.id)
        .collect()
}
