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
use std::time::Duration;

use client::{Database, OutputData};
use common_meta::DatanodeId;
use common_meta::key::table_route::TableRouteManager;
use common_recordbatch::RecordBatches;
use datatypes::arrow::array::AsArray;
use frontend::instance::Instance;
use store_api::storage::RegionId;

use crate::test_util::execute_sql;

/// Triggers region migration through the authenticated public gRPC SQL endpoint.
pub async fn migrate_region(
    database: &Database,
    region_id: u64,
    from_peer_id: u64,
    to_peer_id: u64,
) -> String {
    let output = database
        .sql(format!(
            "admin migrate_region({region_id}, {from_peer_id}, {to_peer_id})"
        ))
        .await
        .unwrap();
    let recordbatches = match output.data {
        OutputData::RecordBatches(recordbatches) => recordbatches,
        OutputData::Stream(stream) => RecordBatches::try_collect(stream).await.unwrap(),
        OutputData::AffectedRows(_) => unreachable!(),
    };

    let record_batch = &recordbatches.take()[0];
    record_batch
        .column(0)
        .as_string::<i32>()
        .value(0)
        .to_string()
}

/// Polls `admin procedure_state` until the migration procedure reaches `Done`, and panics
/// with the last observed state on timeout.
pub async fn wait_for_migration(instance: &Arc<Instance>, pid: &str, timeout: Duration) {
    let mut state = String::new();
    tokio::time::timeout(timeout, async {
        loop {
            state = query_procedure_by_sql(instance, pid).await;
            if state == r#"{"status":"Done"}"# {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("migration {pid} timed out, last state: {state}"));
}

/// Returns the new leader of this region once the route has switched away from the source.
pub async fn wait_for_region_leader_change(
    routes: &TableRouteManager,
    region: RegionId,
    source: DatanodeId,
    timeout: Duration,
) -> DatanodeId {
    tokio::time::timeout(timeout, async {
        loop {
            let (_, route) = routes
                .get_physical_table_route(region.table_id())
                .await
                .unwrap();
            if let Some(leader) = route
                .region_routes
                .iter()
                .find(|r| r.region.id == region)
                .and_then(|r| r.leader_peer.as_ref())
                && leader.id != source
            {
                return leader.id;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("region {region} did not move away from datanode {source}"))
}

async fn query_procedure_by_sql(instance: &Arc<Instance>, pid: &str) -> String {
    let OutputData::RecordBatches(recordbatches) =
        execute_sql(instance, &format!("admin procedure_state('{pid}')"))
            .await
            .data
    else {
        unreachable!();
    };

    let record_batch = &recordbatches.take()[0];
    let column = record_batch.column(0);
    let column = column.as_string::<i32>();
    column.value(0).to_string()
}
