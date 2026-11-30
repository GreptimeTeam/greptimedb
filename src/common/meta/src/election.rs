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

pub mod etcd;
pub mod object_store;
#[cfg(any(feature = "pg_kvbackend", feature = "mysql_kvbackend"))]
pub mod rds;

use std::fmt::{self, Debug};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use common_telemetry::{error, info, warn};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::broadcast::{self, Receiver, Sender};
use uuid::Uuid;

use crate::error::Result;

pub const CANDIDATE_LEASE_SECS: u64 = 600;
const KEEP_ALIVE_INTERVAL_SECS: u64 = CANDIDATE_LEASE_SECS / 2;

/// The value of the leader. It is used to store the leader's address.
pub struct LeaderValue(pub String);

impl<T: AsRef<[u8]>> From<T> for LeaderValue {
    fn from(value: T) -> Self {
        let string = String::from_utf8_lossy(value.as_ref());
        Self(string.to_string())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetasrvNodeInfo {
    // The metasrv's address
    pub addr: String,
    // The node build version
    pub version: String,
    // The node build git commit hash
    pub git_commit: String,
    // The node start timestamp in milliseconds
    pub start_time_ms: u64,
    // The node total cpu millicores
    #[serde(default)]
    pub total_cpu_millicores: i64,
    // The node total memory bytes
    #[serde(default)]
    pub total_memory_bytes: i64,
    /// The node build cpu usage millicores
    #[serde(default)]
    pub cpu_usage_millicores: i64,
    /// The node build memory usage bytes
    #[serde(default)]
    pub memory_usage_bytes: i64,
    // The node hostname
    #[serde(default)]
    pub hostname: String,
}

// TODO(zyy17): Allow deprecated fields for backward compatibility. Remove this when the deprecated top-level fields are removed from the proto.
#[allow(deprecated)]
impl From<MetasrvNodeInfo> for api::v1::meta::MetasrvNodeInfo {
    fn from(node_info: MetasrvNodeInfo) -> Self {
        Self {
            peer: Some(api::v1::meta::Peer {
                addr: node_info.addr,
                ..Default::default()
            }),
            // TODO(zyy17): The following top-level fields are deprecated. They are kept for backward compatibility and will be removed in a future version.
            // New code should use the fields in `info.NodeInfo` instead.
            version: node_info.version.clone(),
            git_commit: node_info.git_commit.clone(),
            start_time_ms: node_info.start_time_ms,
            cpus: node_info.total_cpu_millicores as u32,
            memory_bytes: node_info.total_memory_bytes as u64,
            // The canonical location for node information.
            info: Some(api::v1::meta::NodeInfo {
                version: node_info.version,
                git_commit: node_info.git_commit,
                start_time_ms: node_info.start_time_ms,
                total_cpu_millicores: node_info.total_cpu_millicores,
                total_memory_bytes: node_info.total_memory_bytes,
                cpu_usage_millicores: node_info.cpu_usage_millicores,
                memory_usage_bytes: node_info.memory_usage_bytes,
                cpus: node_info.total_cpu_millicores as u32,
                memory_bytes: node_info.total_memory_bytes as u64,
                hostname: node_info.hostname,
            }),
        }
    }
}

/// Messages sent when the leader changes.
#[derive(Debug, Clone)]
pub enum LeaderChangeMessage {
    Elected(Arc<dyn LeaderKey>),
    StepDown(Arc<dyn LeaderKey>),
}

/// Identifies a published local lease across both restarts and re-elections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaderTerm {
    pub incarnation_id: Uuid,
    pub epoch: u64,
}

/// Lets Metasrv admit requests only after initializing a specific lease.
pub trait LeaderTermGate: Send + Sync {
    fn require_readiness(&self);

    /// Returns the locally published lease, including while it is being initialized.
    fn current_term(&self) -> Option<LeaderTerm>;

    /// Subscribes and snapshots the local lease without losing a transition between them.
    fn subscribe_with_current_term(&self) -> (Receiver<LeaderChangeMessage>, Option<LeaderTerm>);

    /// Opens admission only if this exact term still holds a valid lease.
    fn mark_ready(&self, term: LeaderTerm) -> bool;

    fn clear_readiness(&self);
}

/// LeaderKey is a key that represents the leader of metasrv.
/// The structure is corresponding to [etcd_client::LeaderKey].
pub trait LeaderKey: Send + Sync + Debug {
    /// The name in byte. name is the election identifier that corresponds to the leadership key.
    fn name(&self) -> &[u8];

    /// The key in byte. key is an opaque key representing the ownership of the election. If the key
    /// is deleted, then leadership is lost.
    fn key(&self) -> &[u8];

    /// A complete term identity, when the election supports term readiness.
    fn term(&self) -> Option<LeaderTerm> {
        None
    }

    /// The creation revision of the key.
    fn revision(&self) -> i64;

    /// The lease ID of the election leader.
    fn lease_id(&self) -> i64;
}

impl fmt::Display for LeaderChangeMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let leader_key = match self {
            LeaderChangeMessage::Elected(leader_key) => {
                write!(f, "Elected(")?;
                leader_key
            }
            LeaderChangeMessage::StepDown(leader_key) => {
                write!(f, "StepDown(")?;
                leader_key
            }
        };
        write!(f, "LeaderKey {{ ")?;
        write!(f, "name: {}", String::from_utf8_lossy(leader_key.name()))?;
        write!(f, ", key: {}", String::from_utf8_lossy(leader_key.key()))?;
        write!(f, ", rev: {}", leader_key.revision())?;
        write!(f, ", lease: {}", leader_key.lease_id())?;
        write!(f, " }})")
    }
}

fn listen_leader_change(leader_value: String) -> Sender<LeaderChangeMessage> {
    let (tx, mut rx) = broadcast::channel(100);
    let _handle = common_runtime::spawn_global(async move {
        loop {
            match rx.recv().await {
                Ok(msg) => match msg {
                    LeaderChangeMessage::Elected(key) => {
                        info!(
                            "[{leader_value}] is elected as leader: {:?}, lease: {}",
                            String::from_utf8_lossy(key.name()),
                            key.lease_id()
                        );
                    }
                    LeaderChangeMessage::StepDown(key) => {
                        warn!(
                            "[{leader_value}] is stepping down: {:?}, lease: {}",
                            String::from_utf8_lossy(key.name()),
                            key.lease_id()
                        );
                    }
                },
                Err(RecvError::Lagged(_)) => {
                    warn!("Log printing is too slow or leader changed too fast!");
                }
                Err(RecvError::Closed) => break,
            }
        }
    });
    tx
}

/// Sends a leader change message to the channel and sets the `is_leader` flag.
/// If a leader is elected, it will also set the `leader_infancy` flag to true.
fn send_leader_change_and_set_flags(
    is_leader: &AtomicBool,
    leader_infancy: &AtomicBool,
    tx: &Sender<LeaderChangeMessage>,
    msg: LeaderChangeMessage,
) {
    let is_elected = matches!(msg, LeaderChangeMessage::Elected(_));
    if is_leader
        .compare_exchange(!is_elected, is_elected, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
    {
        if is_elected {
            leader_infancy.store(true, Ordering::Release);
        }
        if let Err(e) = tx.send(msg) {
            error!(e; "Failed to send leader change message");
        }
    }
}

#[async_trait::async_trait]
pub trait Election: Send + Sync {
    type Leader;

    /// Returns `true` if current node is the leader.
    fn is_leader(&self) -> bool;

    /// Exposes opt-in initialization fencing for backends with local terms.
    fn leader_term_gate(&self) -> Option<&dyn LeaderTermGate> {
        None
    }

    /// When a new leader is born, it may need some initialization
    /// operations (asynchronous), this method tells us when these
    /// initialization operations can be performed.
    ///
    /// note: a new leader will only return true on the first call.
    fn in_leader_infancy(&self) -> bool;

    /// Registers a candidate for the election.
    async fn register_candidate(&self, node_info: &MetasrvNodeInfo) -> Result<()>;

    /// Gets all candidates in the election.
    async fn all_candidates(&self) -> Result<Vec<MetasrvNodeInfo>>;

    /// Campaign waits to acquire leadership in an election.
    ///
    /// Multiple sessions can participate in the election,
    /// but only one can be the leader at a time.
    async fn campaign(&self) -> Result<()>;

    /// Resets the campaign.
    ///
    /// Reset the client and the leader flag if needed.
    async fn reset_campaign(&self) {}

    /// Returns the leader value for the current election.
    async fn leader(&self) -> Result<Self::Leader>;

    /// Releases election leadership so other campaigners may
    /// acquire leadership on the election.
    async fn resign(&self) -> Result<()>;

    fn subscribe_leader_change(&self) -> Receiver<LeaderChangeMessage>;
}

pub type ElectionRef = Arc<dyn Election<Leader = LeaderValue>>;
