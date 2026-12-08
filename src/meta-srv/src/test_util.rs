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
use std::sync::atomic::{AtomicUsize, Ordering};

use api::v1::meta::DatanodeWorkloads;
use api::v1::meta::heartbeat_request::NodeWorkloads;
use common_meta::cluster::{DatanodeStatus, NodeInfo, NodeInfoKey, NodeStatus, Role};
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_meta::leadership_notifier::LeadershipChangeListener;
use common_meta::peer::Peer;
use common_meta::rpc::router::{Region, RegionRoute};
use common_time::util as time_util;
use common_workload::DatanodeWorkloadType;

use crate::cluster::{MetaPeerClientBuilder, MetaPeerClientRef};
use crate::discovery::node_scheduling::SchedulingAwarePeerDiscovery;
use crate::key::{DatanodeLeaseKey, LeaseValue};
use crate::node_scheduling::{NodeSchedulingManager, NodeSchedulingManagerRef};

pub(crate) fn new_region_route(region_id: u64, peers: &[Peer], leader_node: u64) -> RegionRoute {
    let region = Region {
        id: region_id.into(),
        ..Default::default()
    };

    let leader_peer = peers.iter().find(|peer| peer.id == leader_node).cloned();

    RegionRoute {
        region,
        leader_peer,
        follower_peers: vec![],
        leader_state: None,
        leader_down_since: None,
        write_route_policy: None,
    }
}

pub(crate) fn create_meta_peer_client() -> MetaPeerClientRef {
    let in_memory = Arc::new(MemoryKvBackend::new());
    MetaPeerClientBuilder::default()
        .election(None)
        .in_memory(in_memory)
        .build()
        .map(Arc::new)
        // Safety: all required fields set at initialization
        .unwrap()
}

/// Wraps `meta_peer_client` into the node scheduling discovery.
///
/// The manager shares the client's in-memory backend, so marks written through the returned
/// manager are visible to the discovery.
pub(crate) fn new_node_scheduling_discovery(
    meta_peer_client: &MetaPeerClientRef,
) -> (NodeSchedulingManagerRef, SchedulingAwarePeerDiscovery) {
    let manager = Arc::new(NodeSchedulingManager::new(
        meta_peer_client.memory_backend().as_kv_backend_ref(),
    ));
    let discovery = SchedulingAwarePeerDiscovery::new(manager.clone(), meta_peer_client.clone());
    (manager, discovery)
}

pub(crate) async fn put_datanodes(meta_peer_client: &MetaPeerClientRef, datanodes: Vec<Peer>) {
    let backend = meta_peer_client.memory_backend();
    for datanode in datanodes {
        let peer = datanode.clone();
        let lease_key = DatanodeLeaseKey {
            node_id: datanode.id,
        };
        let lease_value = LeaseValue {
            timestamp_millis: time_util::current_time_millis(),
            node_addr: datanode.addr,
            workloads: NodeWorkloads::Datanode(DatanodeWorkloads {
                types: vec![DatanodeWorkloadType::Hybrid.to_i32()],
            }),
        };
        let lease_key_bytes: Vec<u8> = lease_key.try_into().unwrap();
        let lease_value_bytes: Vec<u8> = lease_value.try_into().unwrap();
        backend
            .put(common_meta::rpc::store::PutRequest {
                key: lease_key_bytes,
                value: lease_value_bytes,
                ..Default::default()
            })
            .await
            .unwrap();

        let workloads = DatanodeWorkloads {
            types: vec![DatanodeWorkloadType::Hybrid.to_i32()],
        };
        let node_info = NodeInfo {
            peer,
            last_activity_ts: time_util::current_time_millis(),
            status: NodeStatus::Datanode(DatanodeStatus {
                rcus: 0,
                wcus: 0,
                leader_regions: 0,
                follower_regions: 0,
                workloads,
            }),
            version: String::new(),
            git_commit: String::new(),
            start_time_ms: 0,
            total_cpu_millicores: 0,
            total_memory_bytes: 0,
            cpu_usage_millicores: 0,
            memory_usage_bytes: 0,
            hostname: String::new(),
            env_vars: Default::default(),
            schedulable: None,
        };
        let node_info_key = NodeInfoKey {
            role: Role::Datanode,
            node_id: datanode.id,
        };
        let put_request = common_meta::rpc::store::PutRequest {
            key: (&node_info_key).into(),
            value: node_info.try_into().unwrap(),
            ..Default::default()
        };
        backend.put(put_request).await.unwrap();
    }
}

#[derive(Default)]
pub(crate) struct RecordingLeadershipListener {
    starts: AtomicUsize,
    stops: AtomicUsize,
}

impl RecordingLeadershipListener {
    pub(crate) fn starts(&self) -> usize {
        self.starts.load(Ordering::SeqCst)
    }

    pub(crate) fn stops(&self) -> usize {
        self.stops.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl LeadershipChangeListener for RecordingLeadershipListener {
    fn name(&self) -> &str {
        "RecordingLeadershipListener"
    }

    async fn on_leader_start(&self) -> common_meta::error::Result<()> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn on_leader_stop(&self) -> common_meta::error::Result<()> {
        self.stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
