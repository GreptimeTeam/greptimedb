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

use std::sync::Arc;

use api::region::RegionResponse;
use api::v1::region::region_request;
use common_meta::ddl::test_util::datanode_handler::DatanodeWatcher;
use common_meta::error::{Result as MetaResult, UnexpectedSnafu};
use common_meta::node_manager::NodeManagerRef;
use common_meta::rpc::router::RegionRoute;
use common_meta::test_util::MockDatanodeManager;
use common_procedure::Procedure;
use store_api::storage::{RegionId, TableId};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::procedure::repartition::RepartitionProcedure;
use crate::procedure::repartition::dispatch::Dispatch;
use crate::procedure::repartition::plan::{
    RepartitionPlanEntry, SourceRegionDescriptor, TargetRegionDescriptor,
};
use crate::procedure::repartition::test_util::{
    TestingEnv, current_parent_region_routes, new_parent_context, range_expr, test_region_route,
    test_region_wal_options,
};

fn allocated_3(table_id: TableId) -> RegionId {
    RegionId::new(table_id, 3)
}

fn allocated_4(table_id: TableId) -> RegionId {
    RegionId::new(table_id, 4)
}

/// Splits region 1 (`0..100`) into region 1 (`0..50`), region 3 (`50..75`) and region 4
/// (`75..100`), so rollback has two allocated regions to drop.
fn plan_with_two_allocated_regions(table_id: TableId) -> RepartitionPlanEntry {
    RepartitionPlanEntry {
        group_id: Uuid::new_v4(),
        source_regions: vec![SourceRegionDescriptor::partitioned(
            RegionId::new(table_id, 1),
            range_expr("x", 0, 100),
        )],
        target_regions: vec![
            TargetRegionDescriptor {
                region_id: RegionId::new(table_id, 1),
                partition_expr: range_expr("x", 0, 50),
            },
            TargetRegionDescriptor {
                region_id: allocated_3(table_id),
                partition_expr: range_expr("x", 50, 75),
            },
            TargetRegionDescriptor {
                region_id: allocated_4(table_id),
                partition_expr: range_expr("x", 75, 100),
            },
        ],
        allocated_region_ids: vec![allocated_3(table_id), allocated_4(table_id)],
        pending_deallocate_region_ids: vec![],
        transition_map: vec![vec![0, 1, 2]],
        original_target_routes: vec![],
    }
}

fn region_ids(routes: &[RegionRoute]) -> Vec<RegionId> {
    routes.iter().map(|route| route.region.id).collect()
}

fn dropped_region(request: &api::v1::region::RegionRequest) -> Option<RegionId> {
    match &request.body {
        Some(region_request::Body::Drop(drop_request)) => {
            Some(RegionId::from_u64(drop_request.region_id))
        }
        _ => None,
    }
}

#[tokio::test]
async fn test_rollback_keeps_route_on_drop_failure() {
    let env = TestingEnv::new();
    let table_id = 1024;
    env.create_physical_table_metadata_with_wal_options(
        table_id,
        vec![
            test_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
            ),
            test_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 50, 100).as_json_str().unwrap(),
            ),
            test_region_route(allocated_3(table_id), ""),
            test_region_route(allocated_4(table_id), ""),
        ],
        test_region_wal_options(&[1, 2]),
    )
    .await;

    // The datanode refuses every region request, so no physical drop can succeed.
    let (tx, mut rx) = mpsc::channel(8);
    let watcher =
        DatanodeWatcher::new(tx).with_handler(|peer, request| -> MetaResult<RegionResponse> {
            UnexpectedSnafu {
                err_msg: format!("physical drop failed for {request:?} on {peer:?}"),
            }
            .fail()
        });
    let node_manager: NodeManagerRef = Arc::new(MockDatanodeManager::new(watcher));

    let mut context = new_parent_context(&env, node_manager, table_id);
    context.persistent_ctx.plans = vec![plan_with_two_allocated_regions(table_id)];
    let mut procedure = RepartitionProcedure {
        state: Box::new(Dispatch),
        context,
    };

    procedure
        .rollback(&TestingEnv::procedure_context())
        .await
        .unwrap();

    // The rollback tried to drop both allocated regions.
    let mut dropped = Vec::new();
    while let Ok((_, request)) = rx.try_recv() {
        if let Some(region_id) = dropped_region(&request) {
            dropped.push(region_id);
        }
    }
    dropped.sort_by_key(|region_id| region_id.region_number());
    assert_eq!(
        vec![allocated_3(table_id), allocated_4(table_id)],
        dropped,
        "rollback must attempt to drop every allocated region"
    );

    // Both routes survive, so the regions stay addressable through the table route.
    assert_eq!(
        vec![
            RegionId::new(table_id, 1),
            RegionId::new(table_id, 2),
            allocated_3(table_id),
            allocated_4(table_id),
        ],
        region_ids(&current_parent_region_routes(&procedure.context).await)
    );
}

#[tokio::test]
async fn test_rollback_keeps_only_the_route_of_the_region_it_could_not_drop() {
    let env = TestingEnv::new();
    let table_id = 1024;
    env.create_physical_table_metadata_with_wal_options(
        table_id,
        vec![
            test_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
            ),
            test_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 50, 100).as_json_str().unwrap(),
            ),
            test_region_route(allocated_3(table_id), ""),
            test_region_route(allocated_4(table_id), ""),
        ],
        test_region_wal_options(&[1, 2]),
    )
    .await;

    // Only the drop of region 4 fails.
    let (tx, mut rx) = mpsc::channel(8);
    let watcher =
        DatanodeWatcher::new(tx).with_handler(move |peer, request| -> MetaResult<RegionResponse> {
            if dropped_region(&request) == Some(allocated_4(table_id)) {
                return UnexpectedSnafu {
                    err_msg: format!("physical drop failed for {request:?} on {peer:?}"),
                }
                .fail();
            }
            Ok(RegionResponse::new(0))
        });
    let node_manager: NodeManagerRef = Arc::new(MockDatanodeManager::new(watcher));

    let mut context = new_parent_context(&env, node_manager, table_id);
    context.persistent_ctx.plans = vec![plan_with_two_allocated_regions(table_id)];
    let mut procedure = RepartitionProcedure {
        state: Box::new(Dispatch),
        context,
    };

    procedure
        .rollback(&TestingEnv::procedure_context())
        .await
        .unwrap();

    let mut dropped = Vec::new();
    while let Ok((_, request)) = rx.try_recv() {
        if let Some(region_id) = dropped_region(&request) {
            dropped.push(region_id);
        }
    }
    assert!(
        dropped.contains(&allocated_3(table_id)) && dropped.contains(&allocated_4(table_id)),
        "rollback must attempt to drop every allocated region, got {dropped:?}"
    );

    // Region 3 was dropped, so its route goes; region 4 was not, so its route stays.
    assert_eq!(
        vec![
            RegionId::new(table_id, 1),
            RegionId::new(table_id, 2),
            allocated_4(table_id),
        ],
        region_ids(&current_parent_region_routes(&procedure.context).await)
    );
}
