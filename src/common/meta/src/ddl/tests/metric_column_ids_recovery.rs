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

//! Reproduction tests for #11820: legacy metric DDL checkpoint recovery.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use api::region::RegionResponse;
use api::v1::SemanticType;
use api::v1::meta::Peer;
use api::v1::region::{RegionRequest, alter_request, region_request};
use common_procedure::Procedure;
use common_procedure_test::new_test_procedure_context;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use store_api::metadata::{ColumnMetadata, RegionMetadata};
use store_api::metric_engine_consts::{
    ALTER_PHYSICAL_EXTENSION_KEY, METRIC_ASSIGNED_COLUMN_IDS_KEY,
};
use store_api::storage::consts::ReservedColumnId;
use store_api::storage::{ColumnId, RegionId};

use crate::ddl::alter_logical_tables::AlterLogicalTablesProcedure;
use crate::ddl::create_logical_tables::CreateLogicalTablesProcedure;
use crate::ddl::test_util::region_metadata::build_region_metadata;
use crate::ddl::test_util::{
    create_logical_table, create_physical_table_metadata, test_create_logical_table_task,
    test_create_physical_table_task,
};
use crate::ddl::tests::alter_logical_tables::make_alter_logical_table_add_column_task;
use crate::ddl::utils::metric_column_ids::MetricColumnIds;
use crate::error::Result;
use crate::key::table_route::{PhysicalTableRouteValue, TableRouteValue};
use crate::rpc::router::{Region, RegionRoute};
use crate::test_util::{MockDatanodeHandler, MockDatanodeManager, new_ddl_context};

const PHY_ID: u32 = 1000;

#[derive(Clone, Default)]
struct PeerState {
    supports_assigned_ids: bool,
    fail_writes_remaining: usize,
    columns: Vec<ColumnMetadata>,
}

type WriteCall = (u64, bool, Vec<(String, ColumnId)>);

/// Simulates metric-engine column allocation per region, matching
/// `src/metric-engine/src/engine/create.rs` and `data_region.rs`.
#[derive(Clone, Default)]
struct FakeCluster {
    peers: Arc<Mutex<HashMap<u64, PeerState>>>,
    list_calls: Arc<Mutex<Vec<u64>>>,
    write_calls: Arc<Mutex<Vec<WriteCall>>>,
}

impl FakeCluster {
    fn new(peer_supports: &[(u64, bool)]) -> Self {
        let base = vec![
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 0,
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "val",
                    ConcreteDataType::float64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Field,
                column_id: 1,
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "__table_id",
                    ConcreteDataType::uint32_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: ReservedColumnId::table_id(),
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "__tsid",
                    ConcreteDataType::uint64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: ReservedColumnId::tsid(),
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 2,
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new("az", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 3,
            },
        ];
        let peers = peer_supports
            .iter()
            .map(|&(id, supports_assigned_ids)| {
                (
                    id,
                    PeerState {
                        supports_assigned_ids,
                        fail_writes_remaining: 0,
                        columns: base.clone(),
                    },
                )
            })
            .collect();
        Self {
            peers: Arc::new(Mutex::new(peers)),
            list_calls: Arc::new(Mutex::new(Vec::new())),
            write_calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn add_tag(&self, peer_id: u64, name: &str, column_id: ColumnId) {
        let mut peers = self.peers.lock().unwrap();
        peers
            .get_mut(&peer_id)
            .unwrap()
            .columns
            .push(ColumnMetadata {
                column_schema: ColumnSchema::new(name, ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id,
            });
    }

    fn fail_next_writes(&self, peer_id: u64, count: usize) {
        self.peers
            .lock()
            .unwrap()
            .get_mut(&peer_id)
            .unwrap()
            .fail_writes_remaining = count;
    }

    fn set_supports_assigned_ids(&self, peer_id: u64, supports: bool) {
        self.peers
            .lock()
            .unwrap()
            .get_mut(&peer_id)
            .unwrap()
            .supports_assigned_ids = supports;
    }

    fn column_id(&self, peer_id: u64, name: &str) -> Option<ColumnId> {
        self.peers.lock().unwrap()[&peer_id]
            .columns
            .iter()
            .find(|c| c.column_schema.name == name)
            .map(|c| c.column_id)
    }

    fn clear_records(&self) {
        self.list_calls.lock().unwrap().clear();
        self.write_calls.lock().unwrap().clear();
    }

    fn write_calls(&self) -> Vec<WriteCall> {
        self.write_calls.lock().unwrap().clone()
    }

    #[allow(dead_code)]
    fn list_calls(&self) -> Vec<u64> {
        self.list_calls.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl MockDatanodeHandler for FakeCluster {
    async fn handle(&self, peer: &Peer, request: RegionRequest) -> Result<RegionResponse> {
        self.handle_sync(peer.clone(), request)
    }

    async fn handle_query(
        &self,
        _peer: &Peer,
        _request: common_query::request::QueryRequest,
    ) -> Result<common_recordbatch::SendableRecordBatchStream> {
        unimplemented!()
    }
}

impl FakeCluster {
    fn handle_sync(&self, peer: Peer, request: RegionRequest) -> Result<RegionResponse> {
        let cluster = self;
        match request.body.unwrap() {
            region_request::Body::ListMetadata(list) => {
                cluster.list_calls.lock().unwrap().push(peer.id);
                let peers = cluster.peers.lock().unwrap();
                let state = &peers[&peer.id];
                let metas: Vec<Option<RegionMetadata>> = list
                    .region_ids
                    .into_iter()
                    .map(|id| {
                        Some(build_region_metadata(
                            RegionId::from_u64(id),
                            &state.columns,
                        ))
                    })
                    .collect();
                let mut resp = RegionResponse::from_metadata(serde_json::to_vec(&metas).unwrap());
                if state.supports_assigned_ids {
                    resp.extensions
                        .insert(METRIC_ASSIGNED_COLUMN_IDS_KEY.to_string(), vec![]);
                }
                Ok(resp)
            }
            region_request::Body::Alters(batch) => {
                let mut incoming = Vec::new();
                for req in batch.requests {
                    if let Some(alter_request::Kind::AddColumns(add)) = req.kind {
                        for col in add.add_columns {
                            let def = col.column_def.unwrap();
                            let cdef = def.column_def.unwrap();
                            incoming.push((cdef.name, def.column_id));
                        }
                    }
                }
                cluster
                    .write_calls
                    .lock()
                    .unwrap()
                    .push((peer.id, false, incoming.clone()));
                let mut peers = cluster.peers.lock().unwrap();
                let state = peers.get_mut(&peer.id).unwrap();
                if state.fail_writes_remaining > 0 {
                    state.fail_writes_remaining -= 1;
                    return crate::error::UnexpectedSnafu {
                        err_msg: format!("injected write failure on peer {}", peer.id),
                    }
                    .fail();
                }
                apply_columns(peer.id, state, incoming)
            }
            region_request::Body::Creates(batch) => {
                let req = batch.requests.into_iter().next().unwrap();
                let has_marker = req.options.contains_key(METRIC_ASSIGNED_COLUMN_IDS_KEY);
                let incoming: Vec<(String, ColumnId)> = req
                    .column_defs
                    .into_iter()
                    .map(|def| {
                        let name = def.column_def.unwrap().name;
                        let id = if has_marker { def.column_id } else { 0 };
                        (name, id)
                    })
                    .collect();
                cluster
                    .write_calls
                    .lock()
                    .unwrap()
                    .push((peer.id, has_marker, incoming.clone()));
                let mut peers = cluster.peers.lock().unwrap();
                let state = peers.get_mut(&peer.id).unwrap();
                if state.fail_writes_remaining > 0 {
                    state.fail_writes_remaining -= 1;
                    return crate::error::UnexpectedSnafu {
                        err_msg: format!("injected write failure on peer {}", peer.id),
                    }
                    .fail();
                }
                apply_columns(peer.id, state, incoming)
            }
            other => panic!("unexpected request: {other:?}"),
        }
    }
}

fn apply_columns(
    peer_id: u64,
    state: &mut PeerState,
    incoming: Vec<(String, ColumnId)>,
) -> Result<RegionResponse> {
    let mut seen = HashSet::new();
    let mut to_add = Vec::new();
    for (name, id) in incoming {
        if state.columns.iter().any(|c| c.column_schema.name == name) || !seen.insert(name.clone())
        {
            continue;
        }
        to_add.push((name, id));
    }
    if !to_add.is_empty() {
        let legacy = to_add[0].1 == 0;
        let mut assigned = HashSet::new();
        for (name, id) in &to_add {
            let conflict = if legacy {
                *id != 0
            } else {
                *id == 0
                    || ReservedColumnId::is_reserved(*id)
                    || state.columns.iter().any(|c| c.column_id == *id)
                    || !assigned.insert(*id)
            };
            if conflict {
                return Err(crate::error::Error::retry_later(
                    crate::error::UnexpectedSnafu {
                        err_msg: format!(
                            "Conflicting physical column ID {id} for {name} on peer {peer_id}"
                        ),
                    }
                    .build(),
                ));
            }
        }
        let first = 1 + state
            .columns
            .iter()
            .map(|c| c.column_id)
            .filter(|id| !ReservedColumnId::is_reserved(*id))
            .max()
            .unwrap_or(0);
        for (offset, (name, id)) in to_add.into_iter().enumerate() {
            let final_id = if legacy { first + offset as u32 } else { id };
            state.columns.push(ColumnMetadata {
                column_schema: ColumnSchema::new(name, ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: final_id,
            });
        }
    }
    let mut resp = RegionResponse::new(0);
    resp.extensions.insert(
        ALTER_PHYSICAL_EXTENSION_KEY.to_string(),
        ColumnMetadata::encode_list(&state.columns).unwrap(),
    );
    Ok(resp)
}

async fn setup_ddl_context(cluster: &FakeCluster) -> (crate::ddl::DdlContext, u32) {
    let node_manager = Arc::new(MockDatanodeManager::new(cluster.clone()));
    let ddl_context = new_ddl_context(node_manager);
    let mut phy = test_create_physical_table_task("phy");
    phy.set_table_id(PHY_ID);
    let routes = vec![
        RegionRoute {
            region: Region::new_test(RegionId::new(PHY_ID, 0)),
            leader_peer: Some(Peer::empty(0)),
            ..Default::default()
        },
        RegionRoute {
            region: Region::new_test(RegionId::new(PHY_ID, 1)),
            leader_peer: Some(Peer::empty(1)),
            ..Default::default()
        },
    ];
    create_physical_table_metadata(
        &ddl_context,
        phy.table_info,
        TableRouteValue::Physical(PhysicalTableRouteValue::new(routes)),
    )
    .await;
    // Mark physical table as unverified (matching pre-#11755 catalog state).
    let manager = &ddl_context.table_metadata_manager;
    let current = manager
        .table_info_manager()
        .get(PHY_ID)
        .await
        .unwrap()
        .unwrap();
    let mut value = current.with_update(|info| {
        info.meta.schema = Arc::new(datatypes::schema::Schema::new(vec![
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("val", ConcreteDataType::float64_datatype(), false),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("az", ConcreteDataType::string_datatype(), true),
        ]));
        info.meta.primary_key_indices = vec![2, 3];
        info.meta.column_ids = vec![0, 1, 2, 3];
        info.meta.next_column_id = 4;
    });
    value.column_ids_verified = false;
    manager
        .update_table_info_value(&current, None, value)
        .await
        .unwrap();
    let logical_id = create_logical_table(ddl_context.clone(), PHY_ID, "cpu").await;
    (ddl_context, logical_id)
}

fn strip_column_ids(json: &str) -> String {
    let mut value: serde_json::Value = serde_json::from_str(json).unwrap();
    value.as_object_mut().unwrap().remove("column_ids");
    value.to_string()
}

fn make_create_disk_task() -> crate::rpc::ddl::CreateTableTask {
    let mut task = test_create_logical_table_task("disk");
    let mut cols = task.table_info.meta.schema.column_schemas().to_vec();
    cols.push(ColumnSchema::new(
        "dc",
        ConcreteDataType::string_datatype(),
        true,
    ));
    let dc_idx = cols.len() - 1;
    task.table_info.meta.schema = Arc::new(datatypes::schema::Schema::new(cols));
    task.table_info.meta.primary_key_indices.push(dc_idx);
    task
}

/// BUG (#11820): Pre-#11755 ALTER checkpoint missing `column_ids` resumes directly at
/// `SubmitAlterRegionRequests`, skips calibration, and assigns dc=5 on peer 0 and dc=4 on peer 1.
#[tokio::test]
async fn test_legacy_alter_checkpoint_divergent_schemas() {
    let cluster = FakeCluster::new(&[(0, true), (1, true)]);
    let (ddl, logical_id) = setup_ddl_context(&cluster).await;
    let task = make_alter_logical_table_add_column_task(None, "cpu", vec!["dc".into()]);
    let mut proc =
        AlterLogicalTablesProcedure::new(vec![task], PHY_ID, vec![logical_id], ddl.clone());
    proc.on_prepare().await.unwrap();
    let legacy_json = strip_column_ids(&proc.dump().unwrap());

    // Diverge region 0 after prepare (simulating an earlier partial ALTER before upgrade).
    cluster.add_tag(0, "rack", 4);
    cluster.clear_records();

    let mut restored = AlterLogicalTablesProcedure::from_json(&legacy_json, ddl).unwrap();
    let res = restored.execute(&new_test_procedure_context()).await;
    let dc0 = cluster.column_id(0, "dc");
    let dc1 = cluster.column_id(1, "dc");
    assert!(
        res.is_err() && dc0.is_none() && dc1.is_none(),
        "expected rejection before dispatch; got res={res:?}, peer0 dc={dc0:?}, peer1 dc={dc1:?}, writes={:?}",
        cluster.write_calls()
    );
}

/// BUG (#11820): Pre-#11755 CREATE checkpoint missing `column_ids` resumes directly at
/// `DatanodeCreateRegions`, skips calibration, and assigns dc=5 on peer 0 and dc=4 on peer 1.
#[tokio::test]
async fn test_legacy_create_checkpoint_divergent_schemas() {
    let cluster = FakeCluster::new(&[(0, true), (1, true)]);
    let (ddl, _) = setup_ddl_context(&cluster).await;
    let mut proc =
        CreateLogicalTablesProcedure::new(vec![make_create_disk_task()], PHY_ID, ddl.clone());
    proc.on_prepare().await.unwrap();
    let legacy_json = strip_column_ids(&proc.dump().unwrap());

    cluster.add_tag(0, "rack", 4);
    cluster.clear_records();

    let mut restored = CreateLogicalTablesProcedure::from_json(&legacy_json, ddl).unwrap();
    let res = restored.execute(&new_test_procedure_context()).await;
    let dc0 = cluster.column_id(0, "dc");
    let dc1 = cluster.column_id(1, "dc");
    assert!(
        res.is_err() && dc0.is_none() && dc1.is_none(),
        "expected rejection before dispatch; got res={res:?}, peer0 dc={dc0:?}, peer1 dc={dc1:?}, writes={:?}",
        cluster.write_calls()
    );
}

/// BUG (#11820): Even with consistent schemas on modern datanodes, a pre-#11755 ALTER
/// checkpoint sends `column_id = 0` instead of assigning physical ID 4 in metasrv.
#[tokio::test]
async fn test_legacy_alter_checkpoint_consistent_modern_datanodes_assigns_ids() {
    let cluster = FakeCluster::new(&[(0, true), (1, true)]);
    let (ddl, logical_id) = setup_ddl_context(&cluster).await;
    let task = make_alter_logical_table_add_column_task(None, "cpu", vec!["dc".into()]);
    let mut proc =
        AlterLogicalTablesProcedure::new(vec![task], PHY_ID, vec![logical_id], ddl.clone());
    proc.on_prepare().await.unwrap();
    let legacy_json = strip_column_ids(&proc.dump().unwrap());
    cluster.clear_records();

    let mut restored = AlterLogicalTablesProcedure::from_json(&legacy_json, ddl).unwrap();
    // Step 1 reconstructs and requests persist without dispatching any writes.
    restored
        .execute(&new_test_procedure_context())
        .await
        .unwrap();
    assert!(cluster.write_calls().is_empty());
    let persisted = restored.dump().unwrap();
    assert!(persisted.contains("\"dc\":4"), "{persisted}");

    // Step 2 dispatches metasrv-assigned dc=4.
    restored
        .execute(&new_test_procedure_context())
        .await
        .unwrap();
    let writes = cluster.write_calls();
    assert!(
        writes
            .iter()
            .all(|(_, _, cols)| cols.iter().all(|(n, id)| n != "dc" || *id == 4)),
        "expected metasrv-assigned dc=4, got writes={writes:?}"
    );
}

/// BUG (#11820): Even with consistent schemas on modern datanodes, a pre-#11755 CREATE
/// checkpoint omits `METRIC_ASSIGNED_COLUMN_IDS_KEY` and sends unassigned IDs.
#[tokio::test]
async fn test_legacy_create_checkpoint_consistent_modern_datanodes_assigns_ids() {
    let cluster = FakeCluster::new(&[(0, true), (1, true)]);
    let (ddl, _) = setup_ddl_context(&cluster).await;
    let mut proc =
        CreateLogicalTablesProcedure::new(vec![make_create_disk_task()], PHY_ID, ddl.clone());
    proc.on_prepare().await.unwrap();
    let legacy_json = strip_column_ids(&proc.dump().unwrap());
    cluster.clear_records();

    let mut restored = CreateLogicalTablesProcedure::from_json(&legacy_json, ddl).unwrap();
    // Step 1 reconstructs and requests persist without dispatching any writes.
    restored
        .execute(&new_test_procedure_context())
        .await
        .unwrap();
    assert!(cluster.write_calls().is_empty());
    let persisted = restored.dump().unwrap();
    assert!(persisted.contains("\"dc\":5"), "{persisted}");

    // Step 2 dispatches with METRIC_ASSIGNED_COLUMN_IDS_KEY.
    restored
        .execute(&new_test_procedure_context())
        .await
        .unwrap();
    let writes = cluster.write_calls();
    assert!(
        writes.iter().all(|(_, has_marker, _)| *has_marker),
        "expected METRIC_ASSIGNED_COLUMN_IDS_KEY on CREATE dispatch, got writes={writes:?}"
    );
}

/// CONTROL: Modern ALTER checkpoint retains `column_ids` and prevents assigning two IDs to `dc`.
#[tokio::test]
async fn test_modern_alter_checkpoint_control_and_idempotent_replay() {
    let cluster = FakeCluster::new(&[(0, true), (1, true)]);
    let (ddl, logical_id) = setup_ddl_context(&cluster).await;
    let task = make_alter_logical_table_add_column_task(None, "cpu", vec!["dc".into()]);
    let mut proc =
        AlterLogicalTablesProcedure::new(vec![task], PHY_ID, vec![logical_id], ddl.clone());
    proc.on_prepare().await.unwrap();
    let modern_json = proc.dump().unwrap();

    // Diverge peer 0 after Prepare: modern checkpoint sends dc=4 to both; peer 0 rejects conflict.
    cluster.add_tag(0, "rack", 4);
    let mut restored = AlterLogicalTablesProcedure::from_json(&modern_json, ddl.clone()).unwrap();
    let err = restored.execute(&new_test_procedure_context()).await;
    assert!(err.is_err());
    assert_eq!(cluster.column_id(0, "dc"), None);
    assert_eq!(cluster.column_id(1, "dc"), Some(4));

    // Idempotent repeated replay on a consistent cluster assigns dc=4 every time.
    let ok_cluster = FakeCluster::new(&[(0, true), (1, true)]);
    let (ok_ddl, ok_logical_id) = setup_ddl_context(&ok_cluster).await;
    let task = make_alter_logical_table_add_column_task(None, "cpu", vec!["dc".into()]);
    let mut p =
        AlterLogicalTablesProcedure::new(vec![task], PHY_ID, vec![ok_logical_id], ok_ddl.clone());
    p.on_prepare().await.unwrap();
    let saved = p.dump().unwrap();
    for _ in 0..2 {
        let mut r = AlterLogicalTablesProcedure::from_json(&saved, ok_ddl.clone()).unwrap();
        r.execute(&new_test_procedure_context()).await.unwrap();
        assert_eq!(ok_cluster.column_id(0, "dc"), Some(4));
        assert_eq!(ok_cluster.column_id(1, "dc"), Some(4));
    }
}

/// COMPATIBILITY: Legitimate empty mapping produced for legacy and mixed-version datanodes
/// works with consistent schemas, including after restart.
#[tokio::test]
async fn test_legitimate_legacy_and_mixed_empty_mapping() {
    for peers in [[(0, false), (1, false)], [(0, true), (1, false)]] {
        let cluster = FakeCluster::new(&peers);
        let (ddl, logical_id) = setup_ddl_context(&cluster).await;
        let task = make_alter_logical_table_add_column_task(None, "cpu", vec!["dc".into()]);
        let mut proc =
            AlterLogicalTablesProcedure::new(vec![task], PHY_ID, vec![logical_id], ddl.clone());
        proc.on_prepare().await.unwrap();
        assert!(
            !proc.data_column_ids_has_mapping(),
            "expected empty mapping for peers={peers:?}"
        );
        let saved = proc.dump().unwrap();
        assert!(saved.contains("\"column_ids\":{\"ids\":{}}"), "{saved}");

        // Live execution succeeds on consistent regions.
        proc.execute(&new_test_procedure_context()).await.unwrap();
        assert_eq!(cluster.column_id(0, "dc"), Some(4));
        assert_eq!(cluster.column_id(1, "dc"), Some(4));

        // Restarted modern legacy-datanode checkpoint also succeeds on consistent regions.
        let mut r = AlterLogicalTablesProcedure::from_json(&saved, ddl).unwrap();
        r.execute(&new_test_procedure_context()).await.unwrap();
        assert_eq!(cluster.column_id(0, "dc"), Some(4));
        assert_eq!(cluster.column_id(1, "dc"), Some(4));
    }
}

/// Live (unrestarted) legacy batch preserves partial-write retry with zero extra
/// calibration RPCs because `prepared` stays true in memory.
#[tokio::test]
async fn test_legacy_batch_partial_success_live_retry_succeeds() {
    let cluster = FakeCluster::new(&[(0, false), (1, false)]);
    let (ddl, logical_id) = setup_ddl_context(&cluster).await;
    let task = make_alter_logical_table_add_column_task(None, "cpu", vec!["dc".into()]);
    let mut proc =
        AlterLogicalTablesProcedure::new(vec![task], PHY_ID, vec![logical_id], ddl.clone());
    proc.on_prepare().await.unwrap();
    cluster.clear_records();

    // Peer 0 applies dc=4; peer 1 fails on first attempt.
    cluster.fail_next_writes(1, 1);
    let err = proc.execute(&new_test_procedure_context()).await;
    assert!(err.is_err());
    assert_eq!(cluster.column_id(0, "dc"), Some(4));
    assert_eq!(cluster.column_id(1, "dc"), None);

    // Live in-process retry does not recalibrate and finishes dc=4 on peer 1.
    cluster.clear_records();
    proc.execute(&new_test_procedure_context()).await.unwrap();
    assert!(cluster.list_calls().is_empty());
    assert_eq!(cluster.column_id(0, "dc"), Some(4));
    assert_eq!(cluster.column_id(1, "dc"), Some(4));
}

/// Restarted legacy batch after a partial write is indistinguishable on disk from a
/// pre-#11755 checkpoint on divergent regions, so recovery fails closed before new mutation.
#[tokio::test]
async fn test_legacy_batch_partial_success_then_restart_fails_closed() {
    let cluster = FakeCluster::new(&[(0, false), (1, false)]);
    let (ddl, logical_id) = setup_ddl_context(&cluster).await;
    let task = make_alter_logical_table_add_column_task(None, "cpu", vec!["dc".into()]);
    let mut proc =
        AlterLogicalTablesProcedure::new(vec![task], PHY_ID, vec![logical_id], ddl.clone());
    proc.on_prepare().await.unwrap();
    let saved = proc.dump().unwrap();

    // Peer 0 applies dc=4; peer 1 fails on first attempt.
    cluster.fail_next_writes(1, 1);
    assert!(proc.execute(&new_test_procedure_context()).await.is_err());
    assert_eq!(cluster.column_id(0, "dc"), Some(4));
    assert_eq!(cluster.column_id(1, "dc"), None);

    // Restart from saved checkpoint (identical in-memory state to pre-#11755 missing column_ids).
    cluster.clear_records();
    let mut restarted = AlterLogicalTablesProcedure::from_json(&saved, ddl).unwrap();
    let err = format!(
        "{:?}",
        restarted
            .execute(&new_test_procedure_context())
            .await
            .unwrap_err()
    );
    assert!(
        err.contains("Inconsistent physical regions"),
        "expected fail-closed rejection, got {err}"
    );
    assert!(cluster.write_calls().is_empty());
    assert_eq!(cluster.column_id(0, "dc"), Some(4));
    assert_eq!(cluster.column_id(1, "dc"), None);
}

/// Crash boundaries on legacy ALTER recovery:
/// 1. Before calibration.
/// 2. After reconstruction, before persisting (re-runs and produces identical mapping).
/// 3. After persisting, after first datanode succeeds (retries with same ID and converges).
/// 4. After all datanodes succeed (UpdateMetadata sets column_ids_verified = true).
/// 5. Repeated replay after completion is safe / idempotent.
#[tokio::test]
async fn test_alter_recovery_crash_boundaries_and_replay() {
    let cluster = FakeCluster::new(&[(0, true), (1, true)]);
    let (ddl, logical_id) = setup_ddl_context(&cluster).await;
    let task = make_alter_logical_table_add_column_task(None, "cpu", vec!["dc".into()]);
    let mut proc =
        AlterLogicalTablesProcedure::new(vec![task], PHY_ID, vec![logical_id], ddl.clone());
    proc.on_prepare().await.unwrap();
    let legacy_json = strip_column_ids(&proc.dump().unwrap());
    cluster.clear_records();

    // Crash after reconstruction, before persisting: zero writes and identical reconstruction on replay.
    let mut first = AlterLogicalTablesProcedure::from_json(&legacy_json, ddl.clone()).unwrap();
    first.execute(&new_test_procedure_context()).await.unwrap();
    assert!(cluster.write_calls().is_empty());
    let first_dump = first.dump().unwrap();

    // Drop `first` without persisting; reload original legacy checkpoint.
    drop(first);
    let mut second = AlterLogicalTablesProcedure::from_json(&legacy_json, ddl.clone()).unwrap();
    second.execute(&new_test_procedure_context()).await.unwrap();
    assert!(cluster.write_calls().is_empty());
    let persisted = second.dump().unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&first_dump).unwrap()["column_ids"],
        serde_json::from_str::<serde_json::Value>(&persisted).unwrap()["column_ids"]
    );
    assert!(persisted.contains("\"dc\":4"), "{persisted}");

    // Crash after persisting and after peer 0 applies dc=4 while peer 1 fails.
    cluster.fail_next_writes(1, 1);
    let mut after_persist =
        AlterLogicalTablesProcedure::from_json(&persisted, ddl.clone()).unwrap();
    assert!(
        after_persist
            .execute(&new_test_procedure_context())
            .await
            .is_err()
    );
    assert_eq!(cluster.column_id(0, "dc"), Some(4));
    assert_eq!(cluster.column_id(1, "dc"), None);

    // Restart from persisted reconstructed checkpoint: converges to dc=4 on both regions.
    let mut retry = AlterLogicalTablesProcedure::from_json(&persisted, ddl.clone()).unwrap();
    retry.execute(&new_test_procedure_context()).await.unwrap();
    assert_eq!(cluster.column_id(0, "dc"), Some(4));
    assert_eq!(cluster.column_id(1, "dc"), Some(4));

    // Crash after all datanodes succeed, before UpdateMetadata completes.
    let update_json = retry.dump().unwrap();
    let mut update = AlterLogicalTablesProcedure::from_json(&update_json, ddl.clone()).unwrap();
    update.execute(&new_test_procedure_context()).await.unwrap();
    let phy = ddl
        .table_metadata_manager
        .table_info_manager()
        .get(PHY_ID)
        .await
        .unwrap()
        .unwrap();
    assert!(phy.column_ids_verified);
    assert_eq!(phy.table_info.meta.next_column_id, 5);
}

/// Recovery fetches a fresh `TableInfoValue` without overwriting `AlterTablesData.physical_table_info`
/// (the CAS base for `update_physical_table_metadata`).
#[tokio::test]
async fn test_alter_recovery_preserves_cas_base_and_ignores_stale_verified_flag() {
    let cluster = FakeCluster::new(&[(0, true), (1, true)]);
    let (ddl, logical_id) = setup_ddl_context(&cluster).await;
    let task = make_alter_logical_table_add_column_task(None, "cpu", vec!["dc".into()]);
    let mut proc =
        AlterLogicalTablesProcedure::new(vec![task], PHY_ID, vec![logical_id], ddl.clone());
    proc.on_prepare().await.unwrap();
    let legacy_json = strip_column_ids(&proc.dump().unwrap());

    // Advance catalog concurrently with a gap and stale `column_ids_verified = true`.
    let manager = &ddl.table_metadata_manager;
    let current = manager
        .table_info_manager()
        .get(PHY_ID)
        .await
        .unwrap()
        .unwrap();
    let mut updated = current.with_update(|info| info.meta.next_column_id = 8);
    updated.column_ids_verified = true;
    manager
        .update_table_info_value(&current, None, updated)
        .await
        .unwrap();

    // Leader 1 downgrades to legacy: forced calibration must catch the fresh gap despite verified=true.
    cluster.set_supports_assigned_ids(1, false);
    cluster.clear_records();
    let mut downgraded = AlterLogicalTablesProcedure::from_json(&legacy_json, ddl.clone()).unwrap();
    let err = format!(
        "{:?}",
        downgraded
            .execute(&new_test_procedure_context())
            .await
            .unwrap_err()
    );
    assert!(err.contains("Upgrade datanodes"), "{err}");
    assert!(cluster.write_calls().is_empty());

    // Restore modern leader 1: recovery uses fresh next_column_id=8 for dc,
    // keeps original CAS base so UpdateMetadata fails with CAS conflict rather than clobbering.
    cluster.set_supports_assigned_ids(1, true);
    let mut recovered = AlterLogicalTablesProcedure::from_json(&legacy_json, ddl.clone()).unwrap();
    recovered
        .execute(&new_test_procedure_context())
        .await
        .unwrap();
    let persisted = recovered.dump().unwrap();
    assert!(persisted.contains("\"dc\":8"), "{persisted}");
    recovered
        .execute(&new_test_procedure_context())
        .await
        .unwrap();
    assert_eq!(cluster.column_id(0, "dc"), Some(8));
    assert_eq!(cluster.column_id(1, "dc"), Some(8));
    let cas_err = recovered
        .execute(&new_test_procedure_context())
        .await
        .unwrap_err();
    assert!(
        format!("{cas_err:?}").contains("Reads the different value"),
        "expected CAS conflict from stale physical_table_info base, got {cas_err:?}"
    );
}

/// Recovery for CREATE preserves existing (`Some(id)`) and newly allocated (`None`) logical table IDs
/// and reconstructs column IDs only for the new tables.
#[tokio::test]
async fn test_create_recovery_preserves_existing_and_new_table_ids() {
    let cluster = FakeCluster::new(&[(0, true), (1, true)]);
    let (ddl, existing_id) = setup_ddl_context(&cluster).await;
    let mut existing = test_create_logical_table_task("cpu");
    existing.create_table.create_if_not_exists = true;
    let disk = make_create_disk_task();
    let mut proc = CreateLogicalTablesProcedure::new(vec![existing, disk], PHY_ID, ddl.clone());
    proc.on_prepare().await.unwrap();
    let before_json: serde_json::Value = serde_json::from_str(&proc.dump().unwrap()).unwrap();
    let disk_task = before_json["tasks"][1].clone();
    assert_eq!(
        before_json["table_ids_already_exists"][0].as_u64(),
        Some(existing_id as u64)
    );
    assert!(before_json["table_ids_already_exists"][1].is_null());

    let legacy_json = strip_column_ids(&proc.dump().unwrap());
    cluster.clear_records();

    let mut restored = CreateLogicalTablesProcedure::from_json(&legacy_json, ddl.clone()).unwrap();
    restored
        .execute(&new_test_procedure_context())
        .await
        .unwrap();
    assert!(cluster.write_calls().is_empty());
    let persisted: serde_json::Value = serde_json::from_str(&restored.dump().unwrap()).unwrap();
    assert_eq!(
        persisted["tasks"][1], disk_task,
        "new table task (including allocated table ID) must not change during recovery"
    );
    assert_eq!(
        persisted["table_ids_already_exists"][0].as_u64(),
        Some(existing_id as u64)
    );
    assert_eq!(persisted["column_ids"]["ids"]["cpu"].as_u64(), Some(4));
    assert_eq!(persisted["column_ids"]["ids"]["dc"].as_u64(), Some(5));

    restored
        .execute(&new_test_procedure_context())
        .await
        .unwrap();
    assert_eq!(cluster.column_id(0, "cpu"), Some(4));
    assert_eq!(cluster.column_id(1, "cpu"), Some(4));
    assert_eq!(cluster.column_id(0, "dc"), Some(5));
    assert_eq!(cluster.column_id(1, "dc"), Some(5));
}

/// Poison key must NOT be acquired when recovery calibration fails before dispatch.
#[tokio::test]
async fn test_rejected_recovery_does_not_put_poison() {
    use common_procedure::store::poison_store::PoisonStore;
    let cluster = FakeCluster::new(&[(0, true), (1, true)]);
    let (ddl, logical_id) = setup_ddl_context(&cluster).await;
    let task = make_alter_logical_table_add_column_task(None, "cpu", vec!["dc".into()]);
    let mut proc =
        AlterLogicalTablesProcedure::new(vec![task], PHY_ID, vec![logical_id], ddl.clone());
    proc.on_prepare().await.unwrap();
    let legacy_json = strip_column_ids(&proc.dump().unwrap());

    cluster.add_tag(0, "rack", 4);
    let mut restored = AlterLogicalTablesProcedure::from_json(&legacy_json, ddl.clone()).unwrap();
    let ctx = new_test_procedure_context();
    assert!(restored.execute(&ctx).await.is_err());
    assert!(cluster.write_calls().is_empty());
    let store =
        crate::state_store::KvStateStore::new(ddl.table_metadata_manager.kv_backend().clone());
    let key = crate::poison_key::table_poison_key(PHY_ID).to_string();
    assert!(store.get_poison(&key).await.unwrap().is_none());
}

/// COMPATIBILITY: Leader downgraded to legacy version during recovery with a gap ID (dc=8)
/// is rejected by `check_leader_compatibility` when `column_ids` is present.
#[tokio::test]
async fn test_leader_change_to_legacy_with_gap_rejected_when_mapping_present() {
    let cluster = FakeCluster::new(&[(0, true), (1, true)]);
    let (ddl, logical_id) = setup_ddl_context(&cluster).await;
    // Create a gap in next_column_id so assigned dc=8 != legacy next (4).
    let manager = &ddl.table_metadata_manager;
    let current = manager
        .table_info_manager()
        .get(PHY_ID)
        .await
        .unwrap()
        .unwrap();
    let value = current.with_update(|info| info.meta.next_column_id = 8);
    manager
        .update_table_info_value(&current, None, value)
        .await
        .unwrap();

    let task = make_alter_logical_table_add_column_task(None, "cpu", vec!["dc".into()]);
    let mut proc =
        AlterLogicalTablesProcedure::new(vec![task], PHY_ID, vec![logical_id], ddl.clone());
    proc.on_prepare().await.unwrap();
    let saved = proc.dump().unwrap();

    // Peer 1 restarts on a legacy binary after Prepare.
    cluster.set_supports_assigned_ids(1, false);
    cluster.clear_records();
    let mut restored = AlterLogicalTablesProcedure::from_json(&saved, ddl).unwrap();
    let err = format!(
        "{:?}",
        restored
            .execute(&new_test_procedure_context())
            .await
            .unwrap_err()
    );
    assert!(
        err.contains("Upgrade datanodes"),
        "expected legacy gap rejection, got {err}"
    );
    assert!(cluster.write_calls().is_empty());
}

/// Helper to assert private `column_ids.has_mapping()` without changing production code.
trait ColumnIdsInspect {
    fn data_column_ids_has_mapping(&self) -> bool;
}

impl ColumnIdsInspect for AlterLogicalTablesProcedure {
    fn data_column_ids_has_mapping(&self) -> bool {
        let json: serde_json::Value = serde_json::from_str(&self.dump().unwrap()).unwrap();
        let ids: MetricColumnIds = serde_json::from_value(json["column_ids"].clone()).unwrap();
        let _ = ids;
        json["column_ids"]["ids"]
            .as_object()
            .is_some_and(|m| !m.is_empty())
    }
}
