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
#[cfg(test)]
use std::sync::Arc;
#[cfg(test)]
use std::time::Duration;

#[cfg(test)]
use common_procedure::{
    Context, ContextProvider, LockKey, Procedure, ProcedureId, ProcedureManagerRef, ProcedureState,
    ProcedureWithId, Status,
};
#[cfg(test)]
use common_procedure_test::MockContextProvider;

use api::v1::meta::mailbox_message::Payload;
use api::v1::meta::{HeartbeatResponse, MailboxMessage};
use common_meta::instruction::{
    DowngradeRegionReply, DowngradeRegionsReply, EnterStagingRegionReply, EnterStagingRegionsReply,
    FlushRegionReply, Instruction, InstructionError, InstructionReply, SimpleReply,
    SyncRegionReply, SyncRegionsReply, UpgradeRegionReply, UpgradeRegionsReply,
};
use common_meta::key::TableMetadataManagerRef;
use common_meta::key::table_route::TableRouteValue;
use common_meta::key::test_utils::new_test_table_info;
use common_meta::key::topic_name::TopicNameKey;
use common_meta::kv_backend::KvBackendRef;
use common_meta::peer::Peer;
use common_meta::region_registry::{
    LeaderRegion, LeaderRegionManifestInfo, LeaderRegionRegistryRef,
};
use common_meta::rpc::router::{Region, RegionRoute};
use common_meta::sequence::Sequence;
use common_meta::state_store::KvStateStore;
use common_meta::wal_provider::RegionWalOptions;
use common_procedure::store::state_store::{KeyValueStream, StateStore};
use common_time::util::current_time_millis;
use common_wal::options::{KafkaWalOptions, WalOptions};
use store_api::logstore::EntryId;
use store_api::storage::RegionId;
#[cfg(test)]
use store_api::storage::RegionNumber;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::Result;
use crate::handler::{HeartbeatMailbox, Pusher, Pushers};
use crate::service::mailbox::{Channel, MailboxRef};

fn legacy_instruction_error(error: Option<String>) -> Option<InstructionError> {
    error.map(InstructionError::legacy_internal_retryable)
}

pub type MockHeartbeatReceiver = Receiver<std::result::Result<HeartbeatResponse, tonic::Status>>;

/// The context of mailbox.
pub struct MailboxContext {
    mailbox: MailboxRef,
    // The pusher is used in the mailbox.
    pushers: Pushers,
}

impl MailboxContext {
    pub fn new(sequence: Sequence) -> Self {
        let pushers = Pushers::default();
        let mailbox = HeartbeatMailbox::create(pushers.clone(), sequence);

        Self { mailbox, pushers }
    }

    /// Inserts a pusher for `datanode_id`
    pub async fn insert_heartbeat_response_receiver(
        &mut self,
        channel: Channel,
        tx: Sender<std::result::Result<HeartbeatResponse, tonic::Status>>,
    ) {
        let pusher_id = channel.pusher_id();
        let pusher = Pusher::new(tx);
        let _ = self.pushers.insert(pusher_id, pusher).await;
    }

    pub fn mailbox(&self) -> &MailboxRef {
        &self.mailbox
    }
}

/// Sends a mock reply.
pub fn send_mock_reply(
    mailbox: MailboxRef,
    mut rx: MockHeartbeatReceiver,
    msg: impl Fn(u64) -> Result<MailboxMessage> + Send + 'static,
) {
    common_runtime::spawn_global(async move {
        while let Some(Ok(resp)) = rx.recv().await {
            let reply_id = resp.mailbox_message.unwrap().id;
            mailbox.on_recv(reply_id, msg(reply_id)).await.unwrap();
        }
    });
}

/// Returns the reply of a datanode that carries out `instruction`, or `None` if the instruction
/// needs no reply.
pub fn mock_instruction_reply(id: u64, instruction: Instruction) -> Option<MailboxMessage> {
    let reply = match instruction {
        Instruction::OpenRegions(_) => {
            return Some(new_open_region_reply(id, true, None));
        }
        Instruction::CloseRegions(_) => InstructionReply::CloseRegions(SimpleReply {
            result: true,
            error: None,
        }),
        Instruction::FlushRegions(flush) => {
            InstructionReply::FlushRegions(FlushRegionReply::from_results(
                flush
                    .region_ids
                    .into_iter()
                    .map(|region_id| (region_id, Ok(())))
                    .collect(),
            ))
        }
        Instruction::DowngradeRegions(regions) => {
            InstructionReply::DowngradeRegions(DowngradeRegionsReply::new(
                regions
                    .into_iter()
                    .map(|region| DowngradeRegionReply {
                        region_id: region.region_id,
                        last_entry_id: Some(1),
                        metadata_last_entry_id: Some(1),
                        exists: true,
                        error: None,
                        has_skip_wal_writes: false,
                        write_fence_unconfirmed: false,
                    })
                    .collect(),
            ))
        }
        Instruction::UpgradeRegions(regions) => {
            InstructionReply::UpgradeRegions(UpgradeRegionsReply::new(
                regions
                    .into_iter()
                    .map(|region| UpgradeRegionReply {
                        region_id: region.region_id,
                        ready: true,
                        exists: true,
                        error: None,
                    })
                    .collect(),
            ))
        }
        // One-way instruction: the meta server does not await a reply.
        Instruction::InvalidateCaches(_) => return None,
        other => panic!("unexpected instruction: {other:?}"),
    };

    Some(MailboxMessage {
        id,
        subject: "mock".to_string(),
        from: "datanode".to_string(),
        to: "meta".to_string(),
        timestamp_millis: current_time_millis(),
        payload: Some(Payload::Json(serde_json::to_string(&reply).unwrap())),
        header: None,
    })
}

/// Generates a [InstructionReply::OpenRegion] reply.
pub fn new_open_region_reply(id: u64, result: bool, error: Option<String>) -> MailboxMessage {
    new_open_region_reply_with_error(id, result, legacy_instruction_error(error))
}

/// Generates a [InstructionReply::OpenRegion] reply with a structured error.
pub fn new_open_region_reply_with_error(
    id: u64,
    result: bool,
    error: Option<InstructionError>,
) -> MailboxMessage {
    MailboxMessage {
        id,
        subject: "mock".to_string(),
        from: "datanode".to_string(),
        to: "meta".to_string(),
        timestamp_millis: current_time_millis(),
        payload: Some(Payload::Json(
            serde_json::to_string(&InstructionReply::OpenRegions(SimpleReply {
                result,
                error,
            }))
            .unwrap(),
        )),
        header: None,
    }
}

/// Generates a [InstructionReply::FlushRegions] reply with a single region.
pub fn new_flush_region_reply(id: u64, result: bool, error: Option<String>) -> MailboxMessage {
    // Use RegionId(0, 0) as default for backward compatibility in tests
    let region_id = RegionId::new(0, 0);
    let flush_reply = if result {
        FlushRegionReply::success_single(region_id)
    } else {
        FlushRegionReply::error_single(
            region_id,
            InstructionError::legacy_internal_retryable(error.unwrap_or("Test error".to_string())),
        )
    };

    MailboxMessage {
        id,
        subject: "mock".to_string(),
        from: "datanode".to_string(),
        to: "meta".to_string(),
        timestamp_millis: current_time_millis(),
        payload: Some(Payload::Json(
            serde_json::to_string(&InstructionReply::FlushRegions(flush_reply)).unwrap(),
        )),
        header: None,
    }
}

/// Generates a [InstructionReply::FlushRegions] reply for a specific region.
pub fn new_flush_region_reply_for_region(
    id: u64,
    region_id: RegionId,
    result: bool,
    error: Option<String>,
) -> MailboxMessage {
    let flush_reply = if result {
        FlushRegionReply::success_single(region_id)
    } else {
        FlushRegionReply::error_single(
            region_id,
            InstructionError::legacy_internal_retryable(error.unwrap_or("Test error".to_string())),
        )
    };

    MailboxMessage {
        id,
        subject: "mock".to_string(),
        from: "datanode".to_string(),
        to: "meta".to_string(),
        timestamp_millis: current_time_millis(),
        payload: Some(Payload::Json(
            serde_json::to_string(&InstructionReply::FlushRegions(flush_reply)).unwrap(),
        )),
        header: None,
    }
}

/// Generates a [InstructionReply::CloseRegion] reply.
pub fn new_close_region_reply(id: u64) -> MailboxMessage {
    MailboxMessage {
        id,
        subject: "mock".to_string(),
        from: "datanode".to_string(),
        to: "meta".to_string(),
        timestamp_millis: current_time_millis(),
        payload: Some(Payload::Json(
            serde_json::to_string(&InstructionReply::CloseRegions(SimpleReply {
                result: false,
                error: None,
            }))
            .unwrap(),
        )),
        header: None,
    }
}

/// Generates a [InstructionReply::DowngradeRegion] reply.
pub fn new_downgrade_region_reply(
    id: u64,
    last_entry_id: Option<u64>,
    exist: bool,
    error: Option<String>,
) -> MailboxMessage {
    new_downgrade_regions_reply(
        id,
        vec![DowngradeRegionReply {
            region_id: RegionId::new(0, 0),
            last_entry_id,
            metadata_last_entry_id: None,
            exists: exist,
            error: legacy_instruction_error(error),
            has_skip_wal_writes: false,
            write_fence_unconfirmed: false,
        }],
    )
}

/// Generates a [InstructionReply::DowngradeRegions] reply for a batch of regions.
pub fn new_downgrade_regions_reply(id: u64, replies: Vec<DowngradeRegionReply>) -> MailboxMessage {
    MailboxMessage {
        id,
        subject: "mock".to_string(),
        from: "datanode".to_string(),
        to: "meta".to_string(),
        timestamp_millis: current_time_millis(),
        payload: Some(Payload::Json(
            serde_json::to_string(&InstructionReply::DowngradeRegions(
                DowngradeRegionsReply::new(replies),
            ))
            .unwrap(),
        )),
        header: None,
    }
}

/// Generates a [InstructionReply::UpgradeRegions] reply.
pub fn new_upgrade_region_reply(
    id: u64,
    ready: bool,
    exists: bool,
    error: Option<String>,
) -> MailboxMessage {
    new_upgrade_regions_reply(
        id,
        vec![UpgradeRegionReply {
            region_id: RegionId::new(0, 0),
            ready,
            exists,
            error: legacy_instruction_error(error),
        }],
    )
}

/// Generates a [InstructionReply::UpgradeRegions] reply with a reply for each region.
pub fn new_upgrade_regions_reply(id: u64, replies: Vec<UpgradeRegionReply>) -> MailboxMessage {
    MailboxMessage {
        id,
        subject: "mock".to_string(),
        from: "datanode".to_string(),
        to: "meta".to_string(),
        timestamp_millis: current_time_millis(),
        payload: Some(Payload::Json(
            serde_json::to_string(&InstructionReply::UpgradeRegions(UpgradeRegionsReply::new(
                replies,
            )))
            .unwrap(),
        )),
        header: None,
    }
}

/// Generates a [InstructionReply::EnterStagingRegions] reply.
pub fn new_enter_staging_region_reply(
    id: u64,
    region_id: RegionId,
    ready: bool,
    exists: bool,
    error: Option<String>,
) -> MailboxMessage {
    MailboxMessage {
        id,
        subject: "mock".to_string(),
        from: "datanode".to_string(),
        to: "meta".to_string(),
        timestamp_millis: current_time_millis(),
        payload: Some(Payload::Json(
            serde_json::to_string(&InstructionReply::EnterStagingRegions(
                EnterStagingRegionsReply::new(vec![EnterStagingRegionReply {
                    region_id,
                    ready,
                    exists,
                    error: legacy_instruction_error(error),
                }]),
            ))
            .unwrap(),
        )),
        header: None,
    }
}

/// Generates a [InstructionReply::SyncRegions] reply.
pub fn new_sync_region_reply(
    id: u64,
    region_id: RegionId,
    ready: bool,
    exists: bool,
    error: Option<String>,
) -> MailboxMessage {
    new_sync_region_reply_with_error(
        id,
        region_id,
        ready,
        exists,
        legacy_instruction_error(error),
    )
}

/// Generates a [InstructionReply::SyncRegions] reply with a structured error.
pub fn new_sync_region_reply_with_error(
    id: u64,
    region_id: RegionId,
    ready: bool,
    exists: bool,
    error: Option<InstructionError>,
) -> MailboxMessage {
    MailboxMessage {
        id,
        subject: "mock".to_string(),
        from: "datanode".to_string(),
        to: "meta".to_string(),
        timestamp_millis: current_time_millis(),
        payload: Some(Payload::Json(
            serde_json::to_string(&InstructionReply::SyncRegions(SyncRegionsReply::new(vec![
                SyncRegionReply {
                    region_id,
                    ready,
                    exists,
                    error,
                },
            ])))
            .unwrap(),
        )),
        header: None,
    }
}

/// Builds Kafka WAL options for regions sharing one topic.
#[cfg(test)]
pub fn test_region_wal_options(region_numbers: &[RegionNumber]) -> RegionWalOptions {
    let wal_options = WalOptions::Kafka(KafkaWalOptions::new("test_topic".to_string()));

    region_numbers
        .iter()
        .map(|region_number| (*region_number, wal_options.clone()))
        .collect()
}

/// Mock the test data for WAL pruning.
pub async fn new_wal_prune_metadata(
    table_metadata_manager: TableMetadataManagerRef,
    leader_region_registry: LeaderRegionRegistryRef,
    n_region: u32,
    n_table: u32,
    offsets: &[i64],
    topic: String,
) -> EntryId {
    let datanode_id = 1;
    let from_peer = Peer::empty(datanode_id);
    let mut min_prunable_entry_id = u64::MAX;
    let mut max_prunable_entry_id = 0;
    let mut region_entry_ids = HashMap::with_capacity(n_table as usize * n_region as usize);
    for table_id in 0..n_table {
        let region_ids = (0..n_region)
            .map(|i| RegionId::new(table_id, i))
            .collect::<Vec<_>>();
        let table_info = new_test_table_info(table_id);
        let region_routes = region_ids
            .iter()
            .map(|region_id| RegionRoute {
                region: Region::new_test(*region_id),
                leader_peer: Some(from_peer.clone()),
                ..Default::default()
            })
            .collect::<Vec<_>>();
        let wal_options = WalOptions::Kafka(KafkaWalOptions::new(topic.clone()));
        let region_wal_options: RegionWalOptions = (0..n_region)
            .map(|region_number| (region_number, wal_options.clone()))
            .collect();

        table_metadata_manager
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(region_routes),
                region_wal_options,
            )
            .await
            .unwrap();
        table_metadata_manager
            .topic_name_manager()
            .batch_put(vec![TopicNameKey::new(&topic)])
            .await
            .unwrap();

        let current_region_entry_ids = region_ids
            .iter()
            .map(|region_id| {
                let rand_n = rand::random::<u64>() as usize;
                let current_prunable_entry_id = offsets[rand_n % offsets.len()] as u64;
                min_prunable_entry_id = min_prunable_entry_id.min(current_prunable_entry_id);
                max_prunable_entry_id = max_prunable_entry_id.max(current_prunable_entry_id);
                (*region_id, current_prunable_entry_id)
            })
            .collect::<HashMap<_, _>>();
        region_entry_ids.extend(current_region_entry_ids.clone());
        update_in_memory_region_flushed_entry_id(&leader_region_registry, current_region_entry_ids)
            .await
            .unwrap();
    }

    min_prunable_entry_id
}

/// Returns a mito leader region as datanode 1 reports it.
pub fn new_leader_region(flushed_entry_id: u64, has_pending_tails: bool) -> LeaderRegion {
    LeaderRegion {
        datanode_id: 1,
        manifest: LeaderRegionManifestInfo::Mito {
            manifest_version: 0,
            flushed_entry_id,
            topic_latest_entry_id: 0,
        },
        has_pending_tails,
    }
}

pub async fn update_in_memory_region_flushed_entry_id(
    leader_region_registry: &LeaderRegionRegistryRef,
    region_entry_ids: HashMap<RegionId, u64>,
) -> Result<()> {
    let mut key_values = Vec::with_capacity(region_entry_ids.len());
    for (region_id, flushed_entry_id) in region_entry_ids {
        key_values.push((region_id, new_leader_region(flushed_entry_id, false)));
    }
    leader_region_registry.batch_put(key_values);

    Ok(())
}

/// Returns a receiver whose initial result is visible to [`common_procedure::watcher::wait`].
#[cfg(test)]
pub fn procedure_state_receiver(
    state: ProcedureState,
) -> tokio::sync::watch::Receiver<ProcedureState> {
    let (tx, rx) = tokio::sync::watch::channel(ProcedureState::Running);
    tx.send(state).unwrap();
    rx
}

/// Returns an execution context that resolves child state receivers by procedure id.
#[cfg(test)]
pub fn procedure_context_with_receivers(
    receivers: HashMap<ProcedureId, tokio::sync::watch::Receiver<ProcedureState>>,
) -> Context {
    Context {
        procedure_id: ProcedureId::random(),
        provider: Arc::new(ProcedureStateReceiverProvider {
            receivers,
            inner: MockContextProvider::default(),
        }),
        event_context: None,
    }
}

#[cfg(test)]
struct ProcedureStateReceiverProvider {
    receivers: HashMap<ProcedureId, tokio::sync::watch::Receiver<ProcedureState>>,
    inner: MockContextProvider,
}

#[cfg(test)]
#[async_trait::async_trait]
impl ContextProvider for ProcedureStateReceiverProvider {
    async fn procedure_state(
        &self,
        procedure_id: ProcedureId,
    ) -> common_procedure::Result<Option<ProcedureState>> {
        self.inner.procedure_state(procedure_id).await
    }

    async fn procedure_state_receiver(
        &self,
        procedure_id: ProcedureId,
    ) -> common_procedure::Result<Option<tokio::sync::watch::Receiver<ProcedureState>>> {
        Ok(self.receivers.get(&procedure_id).cloned())
    }

    async fn try_put_poison(
        &self,
        key: &common_procedure::PoisonKey,
        procedure_id: ProcedureId,
    ) -> common_procedure::Result<()> {
        self.inner.try_put_poison(key, procedure_id).await
    }

    async fn acquire_lock(
        &self,
        key: &common_procedure::StringKey,
    ) -> common_procedure::local::DynamicKeyLockGuard {
        self.inner.acquire_lock(key).await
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
    /// Wraps `kv_backend` and holds recovery until `release` is notified.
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

/// A procedure that holds `lock_key` until `release` is notified.
#[cfg(test)]
struct HoldLock {
    lock_key: LockKey,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

#[cfg(test)]
#[async_trait::async_trait]
impl Procedure for HoldLock {
    fn type_name(&self) -> &str {
        "test-hold-lock"
    }

    async fn execute(&mut self, _: &Context) -> common_procedure::Result<Status> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(Status::done())
    }

    fn dump(&self) -> common_procedure::Result<String> {
        Ok(String::new())
    }

    fn lock_key(&self) -> LockKey {
        self.lock_key.clone()
    }
}

/// Submits a procedure that holds `lock_key` and returns once it runs; notifying the
/// returned handle releases the lock.
#[cfg(test)]
pub async fn hold_lock(
    procedure_manager: &ProcedureManagerRef,
    lock_key: LockKey,
) -> Arc<tokio::sync::Notify> {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let procedure = HoldLock {
        lock_key,
        entered: entered.clone(),
        release: release.clone(),
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        procedure_manager
            .submit(ProcedureWithId::with_random_id(Box::new(procedure)))
            .await
            .unwrap();
        entered.notified().await;
    })
    .await
    .expect("the lock holder should be submitted and start running");
    release
}
