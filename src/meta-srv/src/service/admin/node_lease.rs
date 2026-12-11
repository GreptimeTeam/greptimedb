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

use axum::extract::State;
use serde::{Deserialize, Serialize};

use crate::cluster::MetaPeerClientRef;
use crate::discovery::lease::{LeaseValueAccessor, LeaseValueType};
use crate::error::Result;
use crate::key::{DatanodeLeaseKey, LeaseValue};
use crate::service::admin::util::{AdminReply, AdminResult};

#[derive(Clone)]
pub struct NodeLeaseHandler {
    pub meta_peer_client: MetaPeerClientRef,
}

impl NodeLeaseHandler {
    async fn get_node_lease(&self) -> Result<LeaseValues> {
        let leases = self
            .meta_peer_client
            .lease_values(LeaseValueType::Datanode)
            .await?
            .into_iter()
            .collect::<HashMap<_, _>>();

        let leases = leases
            .into_iter()
            .map(|(k, v)| HumanLease {
                name: DatanodeLeaseKey { node_id: k },
                human_time: common_time::Timestamp::new_millisecond(v.timestamp_millis)
                    .to_local_string(),
                lease: v,
            })
            .collect::<Vec<_>>();
        Ok(LeaseValues { leases })
    }
}

/// Get the node lease handler.
pub(crate) async fn get(State(handler): State<NodeLeaseHandler>) -> AdminResult {
    Ok(AdminReply::new(handler.get_node_lease().await?))
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HumanLease {
    pub name: DatanodeLeaseKey,
    pub human_time: String,
    pub lease: LeaseValue,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LeaseValues {
    pub leases: Vec<HumanLease>,
}
