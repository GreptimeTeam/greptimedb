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

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::{Debug, Display};
use std::ops::Bound;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use api::v1::meta::mailbox_message::Payload;
use api::v1::meta::{
    HeartbeatConfig, HeartbeatRequest, HeartbeatResponse, MailboxMessage, PROTOCOL_VERSION,
    RegionLease, ResponseHeader, Role,
};
use check_leader_handler::CheckLeaderHandler;
use collect_cluster_info_handler::{
    CollectDatanodeClusterInfoHandler, CollectFlownodeClusterInfoHandler,
    CollectFrontendClusterInfoHandler,
};
use collect_leader_region_handler::CollectLeaderRegionHandler;
use collect_stats_handler::CollectStatsHandler;
use common_base::Plugins;
use common_meta::datanode::Stat;
use common_meta::instruction::InstructionReply;
use common_meta::sequence::Sequence;
use common_telemetry::{debug, info, warn};
use dashmap::DashMap;
use extract_stat_handler::ExtractStatHandler;
use failure_handler::RegionFailureHandler;
use filter_inactive_region_stats::FilterInactiveRegionStatsHandler;
use futures::future::join_all;
use keep_lease_handler::{DatanodeKeepLeaseHandler, FlownodeKeepLeaseHandler};
use mailbox_handler::MailboxHandler;
use on_leader_start_handler::OnLeaderStartHandler;
use publish_heartbeat_handler::PublishHeartbeatHandler;
use region_lease_handler::RegionLeaseHandler;
use remap_flow_peer_handler::RemapFlowPeerHandler;
use response_header_handler::ResponseHeaderHandler;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::storage::RegionId;
use tokio::sync::mpsc::Sender;
use tokio::sync::{Notify, OwnedMutexGuard, RwLock, oneshot, watch};

use crate::error::{self, DeserializeFromJsonSnafu, Result, UnexpectedInstructionReplySnafu};
use crate::handler::collect_topic_stats_handler::CollectTopicStatsHandler;
use crate::handler::flow_state_handler::FlowStateHandler;
use crate::handler::persist_stats_handler::PersistStatsHandler;
use crate::metasrv::Context;
use crate::metrics::{METRIC_META_HANDLER_EXECUTE, METRIC_META_HEARTBEAT_CONNECTION_NUM};
use crate::pubsub::PublisherRef;
use crate::service::mailbox::{
    BroadcastChannel, Channel, Mailbox, MailboxReceiver, MailboxRef, MessageId,
};

pub mod check_leader_handler;
pub mod collect_cluster_info_handler;
pub mod collect_leader_region_handler;
pub mod collect_stats_handler;
pub mod collect_topic_stats_handler;
pub mod extract_stat_handler;
pub mod failure_handler;
pub mod filter_inactive_region_stats;
pub mod flow_state_handler;
pub mod keep_lease_handler;
pub mod mailbox_handler;
pub mod on_leader_start_handler;
pub mod persist_stats_handler;
pub mod publish_heartbeat_handler;
pub mod region_lease_handler;
pub mod remap_flow_peer_handler;
pub mod response_header_handler;
mod utils;

#[cfg(test)]
pub mod test_utils;

#[async_trait::async_trait]
pub trait HeartbeatHandler: Send + Sync {
    fn is_acceptable(&self, role: Role) -> bool;

    fn name(&self) -> &'static str {
        let type_name = std::any::type_name::<Self>();
        // short name
        type_name.split("::").last().unwrap_or(type_name)
    }

    async fn handle(
        &self,
        req: &HeartbeatRequest,
        ctx: &mut Context,
        acc: &mut HeartbeatAccumulator,
    ) -> Result<HandleControl>;
}

/// HandleControl
///
/// Controls process of handling heartbeat request.
#[derive(PartialEq, Debug)]
pub enum HandleControl {
    Continue,
    Done,
}

#[derive(Debug, Default)]
pub struct HeartbeatAccumulator {
    pub header: Option<ResponseHeader>,
    mailbox_message: Option<MailboxMessage>,
    pub stat: Option<Stat>,
    pub inactive_region_ids: HashSet<RegionId>,
    pub region_lease: Option<RegionLease>,
    /// Generic heartbeat response extensions accumulated by handlers.
    pub extensions: HashMap<String, Vec<u8>>,
}

impl HeartbeatAccumulator {
    pub(crate) fn take_mailbox_message(&mut self) -> Option<MailboxMessage> {
        self.mailbox_message.take()
    }

    pub fn set_mailbox_message(&mut self, message: MailboxMessage) {
        let _ = self.mailbox_message.insert(message);
    }
}

#[derive(Copy, Clone)]
pub struct PusherId {
    pub role: Role,
    pub id: u64,
}

impl PartialEq for PusherId {
    fn eq(&self, other: &Self) -> bool {
        self.role as i32 == other.role as i32 && self.id == other.id
    }
}

impl Eq for PusherId {}

impl PartialOrd for PusherId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PusherId {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.role as i32, self.id).cmp(&(other.role as i32, other.id))
    }
}

impl Debug for PusherId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}-{}", self.role, self.id)
    }
}

impl Display for PusherId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}-{}", self.role, self.id)
    }
}

impl PusherId {
    pub fn new(role: Role, id: u64) -> Self {
        Self { role, id }
    }

    fn role_range(role: Role) -> (Bound<Self>, Bound<Self>) {
        (
            Bound::Included(Self::new(role, u64::MIN)),
            Bound::Included(Self::new(role, u64::MAX)),
        )
    }
}

/// The receiver of the deregister signal.
pub type DeregisterSignalReceiver = watch::Receiver<bool>;

/// The pusher of the heartbeat response.
pub struct Pusher {
    sender: Sender<std::result::Result<HeartbeatResponse, tonic::Status>>,
    // The sender of the deregister signal.
    // default is false, means the pusher is not deregistered.
    // when the pusher is deregistered, the sender will be notified.
    deregister_signal_sender: watch::Sender<bool>,
    deregister_signal_receiver: DeregisterSignalReceiver,

    res_header: ResponseHeader,
    /// The `node_epoch` of the datanode process that registered the pusher, or 0.
    node_epoch: u64,
}

impl Drop for Pusher {
    fn drop(&mut self) {
        // Ignore the error here.
        // if all the receivers have been dropped, means no body cares the deregister signal.
        let _ = self.deregister_signal_sender.send(true);
    }
}

impl Pusher {
    pub fn new(sender: Sender<std::result::Result<HeartbeatResponse, tonic::Status>>) -> Self {
        let res_header = ResponseHeader {
            protocol_version: PROTOCOL_VERSION,
            ..Default::default()
        };
        let (deregister_signal_sender, deregister_signal_receiver) = watch::channel(false);
        Self {
            sender,
            deregister_signal_sender,
            deregister_signal_receiver,
            res_header,
            node_epoch: 0,
        }
    }

    pub(crate) fn with_node_epoch(mut self, node_epoch: u64) -> Self {
        self.node_epoch = node_epoch;
        self
    }

    #[inline]
    pub fn header(&self) -> ResponseHeader {
        self.res_header.clone()
    }
}

/// An owned snapshot of the [`Pusher`] fields the push paths need, so a caller can drop
/// the [`Pushers`] read guard before awaiting the send. It must not hold a [`Pusher`]:
/// dropping one fires the deregister signal, which reads as a closed channel.
struct PusherHandle {
    sender: Sender<std::result::Result<HeartbeatResponse, tonic::Status>>,
    res_header: ResponseHeader,
    deregister_signal_receiver: DeregisterSignalReceiver,
}

impl PusherHandle {
    /// Snapshots `pusher`, which callers read under the [`Pushers`] guard.
    fn from_pusher(pusher: &Pusher) -> Self {
        Self {
            sender: pusher.sender.clone(),
            res_header: pusher.header(),
            deregister_signal_receiver: pusher.deregister_signal_receiver.clone(),
        }
    }

    /// Sends one mailbox message, consuming the handle.
    async fn push(self, mailbox_message: MailboxMessage) -> Result<()> {
        self.sender
            .send(Ok(HeartbeatResponse {
                header: Some(self.res_header),
                mailbox_message: Some(mailbox_message),
                ..Default::default()
            }))
            .await
            .map_err(|_| error::PushMessageSnafu.build())
    }

    #[inline]
    fn deregister_signal_receiver(&self) -> DeregisterSignalReceiver {
        self.deregister_signal_receiver.clone()
    }
}

/// The group of heartbeat pushers.
#[derive(Clone, Default)]
pub struct Pushers(Arc<RwLock<BTreeMap<PusherId, Pusher>>>);

impl Pushers {
    async fn push(
        &self,
        pusher_id: PusherId,
        mailbox_message: MailboxMessage,
    ) -> Result<DeregisterSignalReceiver> {
        // Releases the guard before the send below, which parks while the target's
        // channel is full. `PusherNotFound` is still reported from inside the guard.
        let handle = {
            let pushers = self.0.read().await;
            let pusher = pushers
                .get(&pusher_id)
                .with_context(|| error::PusherNotFoundSnafu {
                    pusher_id: pusher_id.to_string(),
                })?;
            PusherHandle::from_pusher(pusher)
        };

        let deregister_signal_receiver = handle.deregister_signal_receiver();
        handle.push(mailbox_message).await?;

        Ok(deregister_signal_receiver)
    }

    async fn broadcast(&self, role: Role, mailbox_message: &MailboxMessage) -> Result<()> {
        // Collects owned handles, releasing the guard before the sends below. Collecting
        // `&Pusher` would hold it for the whole `join_all`.
        let targets = {
            let pushers = self.0.read().await;
            pushers
                .range(PusherId::role_range(role))
                .map(|(_, pusher)| PusherHandle::from_pusher(pusher))
                .collect::<Vec<_>>()
        };

        let mut results = Vec::with_capacity(targets.len());
        for handle in targets {
            let mut mailbox_message = mailbox_message.clone();
            mailbox_message.id = 0; // one-way message

            results.push(handle.push(mailbox_message));
        }

        // Checks the error out of the loop.
        let _ = join_all(results)
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()?;

        Ok(())
    }

    /// Inserts the pusher unless the slot holds one with a higher node epoch, so an older
    /// datanode process cannot take over a newer one's pusher. A pusher of the same stream
    /// only takes the new epoch, keeping the messages waiting on it. Returns `None` if refused,
    /// otherwise whether the slot was empty.
    pub(crate) async fn insert(&self, pusher_id: PusherId, pusher: Pusher) -> Option<bool> {
        let mut pushers = self.0.write().await;
        match pushers.get_mut(&pusher_id) {
            None => {
                pushers.insert(pusher_id, pusher);
                return Some(true);
            }
            Some(current) if current.node_epoch > pusher.node_epoch => return None,
            Some(current) if current.sender.same_channel(&pusher.sender) => {
                current.node_epoch = pusher.node_epoch;
            }
            Some(current) => *current = pusher,
        }
        Some(false)
    }

    /// Removes the pusher if it pushes to `sender`'s channel, keeping one that another stream
    /// has registered since.
    async fn remove(
        &self,
        pusher_id: PusherId,
        sender: &Sender<std::result::Result<HeartbeatResponse, tonic::Status>>,
    ) -> bool {
        let mut pushers = self.0.write().await;
        let own = pushers
            .get(&pusher_id)
            .is_some_and(|pusher| pusher.sender.same_channel(sender));
        own && pushers.remove(&pusher_id).is_some()
    }
}

#[derive(Clone)]
pub struct NameCachedHandler {
    name: &'static str,
    handler: Arc<dyn HeartbeatHandler>,
}

impl NameCachedHandler {
    fn new(handler: impl HeartbeatHandler + 'static) -> Self {
        let name = handler.name();
        let handler = Arc::new(handler);
        Self { name, handler }
    }
}

pub type HeartbeatHandlerGroupRef = Arc<HeartbeatHandlerGroup>;

/// The group of heartbeat handlers.
#[derive(Default, Clone)]
pub struct HeartbeatHandlerGroup {
    handlers: Vec<NameCachedHandler>,
    pushers: Pushers,
    /// One lock per datanode id seen, kept for the life of the process.
    datanode_locks: DashMap<u64, Arc<tokio::sync::Mutex<()>>>,
}

impl HeartbeatHandlerGroup {
    /// Registers the heartbeat response [`Pusher`] with the given key to the group, unless the
    /// group holds one with a higher node epoch.
    pub async fn register_pusher(&self, pusher_id: PusherId, pusher: Pusher) {
        let Some(vacant) = self.pushers.insert(pusher_id, pusher).await else {
            return;
        };
        info!("Pusher register: {}", pusher_id);
        if vacant {
            METRIC_META_HEARTBEAT_CONNECTION_NUM.inc();
        }
    }

    /// Deregisters the heartbeat response [`Pusher`] with the given key from the group if
    /// `sender` registered it.
    pub async fn deregister_push(
        &self,
        pusher_id: PusherId,
        sender: &Sender<std::result::Result<HeartbeatResponse, tonic::Status>>,
    ) {
        if self.pushers.remove(pusher_id, sender).await {
            info!("Pusher unregister: {}", pusher_id);
            METRIC_META_HEARTBEAT_CONNECTION_NUM.dec();
        }
    }

    /// Locks the datanode with the given id until the guard is dropped, so its requests are
    /// checked and handled one at a time.
    pub(crate) async fn lock_datanode(&self, node_id: u64) -> OwnedMutexGuard<()> {
        let lock = self.datanode_locks.entry(node_id).or_default().clone();
        lock.lock_owned().await
    }

    #[cfg(test)]
    /// Returns whether the group contains the heartbeat response [`Pusher`] with the given key.
    pub async fn contains_pusher(&self, pusher_id: &PusherId) -> bool {
        let pushers = self.pushers.0.read().await;
        pushers.contains_key(pusher_id)
    }

    /// Returns the [`Pushers`] of the group.
    pub fn pushers(&self) -> Pushers {
        self.pushers.clone()
    }

    /// Handles the heartbeat request.
    pub async fn handle(
        &self,
        req: HeartbeatRequest,
        mut ctx: Context,
    ) -> Result<HeartbeatResponse> {
        let mut acc = HeartbeatAccumulator::default();
        let role = req
            .header
            .as_ref()
            .and_then(|h| Role::try_from(h.role).ok())
            .context(error::InvalidArgumentsSnafu {
                err_msg: format!("invalid role: {:?}", req.header),
            })?;

        let is_handshake = ctx.is_handshake;

        for NameCachedHandler { name, handler } in self.handlers.iter() {
            if !handler.is_acceptable(role) {
                continue;
            }

            let _timer = METRIC_META_HANDLER_EXECUTE
                .with_label_values(&[*name])
                .start_timer();

            if handler.handle(&req, &mut ctx, &mut acc).await? == HandleControl::Done {
                break;
            }
        }
        let header = std::mem::take(&mut acc.header);
        let mailbox_message = acc.take_mailbox_message();

        // Populate heartbeat_config during handshake
        let heartbeat_config = if is_handshake {
            let mut config: HeartbeatConfig = ctx.heartbeat_options_for(role).into();
            config.gc_enabled = ctx.gc_enabled;

            info!(
                "Handshake with {:?} node, sending config: {:?}",
                role, config
            );

            Some(config)
        } else {
            None
        };

        let res = HeartbeatResponse {
            header,
            region_lease: acc.region_lease,
            mailbox_message,
            heartbeat_config,
            extensions: std::mem::take(&mut acc.extensions),
        };
        Ok(res)
    }
}

pub struct HeartbeatMailbox {
    pushers: Pushers,
    sequence: Sequence,
    senders: DashMap<MessageId, oneshot::Sender<Result<MailboxMessage>>>,
    timeouts: DashMap<MessageId, Instant>,
    timeout_notify: Notify,
}

impl HeartbeatMailbox {
    pub fn json_reply(msg: &MailboxMessage) -> Result<InstructionReply> {
        let Payload::Json(payload) =
            msg.payload
                .as_ref()
                .with_context(|| UnexpectedInstructionReplySnafu {
                    mailbox_message: msg.to_string(),
                    reason: "empty JSON payload".to_string(),
                })?;
        serde_json::from_str(payload).context(DeserializeFromJsonSnafu {
            input_len: payload.len(),
        })
    }

    /// Parses the [Instruction] from [MailboxMessage].
    #[cfg(test)]
    pub(crate) fn json_instruction(
        msg: &MailboxMessage,
    ) -> Result<common_meta::instruction::Instruction> {
        let Payload::Json(payload) =
            msg.payload
                .as_ref()
                .with_context(|| UnexpectedInstructionReplySnafu {
                    mailbox_message: msg.to_string(),
                    reason: "empty JSON payload".to_string(),
                })?;
        serde_json::from_str(payload).context(DeserializeFromJsonSnafu {
            input_len: payload.len(),
        })
    }

    pub fn create(pushers: Pushers, sequence: Sequence) -> MailboxRef {
        let mailbox = Arc::new(Self::new(pushers, sequence));

        let timeout_checker = mailbox.clone();
        let _handle = common_runtime::spawn_global(async move {
            timeout_checker.check_timeout_bg(10).await;
        });

        mailbox
    }

    fn new(pushers: Pushers, sequence: Sequence) -> Self {
        Self {
            pushers,
            sequence,
            senders: DashMap::default(),
            timeouts: DashMap::default(),
            timeout_notify: Notify::new(),
        }
    }

    async fn check_timeout_bg(&self, interval_millis: u64) {
        let mut interval = tokio::time::interval(Duration::from_millis(interval_millis));

        loop {
            let _ = interval.tick().await;

            if self.timeouts.is_empty() {
                self.timeout_notify.notified().await;
            }

            let now = Instant::now();
            let timeout_ids = self
                .timeouts
                .iter()
                .filter_map(|entry| {
                    let (id, deadline) = entry.pair();
                    if deadline < &now { Some(*id) } else { None }
                })
                .collect::<Vec<_>>();

            for id in timeout_ids {
                let _ = self
                    .on_recv(id, Err(error::MailboxTimeoutSnafu { id }.build()))
                    .await;
            }
        }
    }

    #[inline]
    async fn next_message_id(&self) -> Result<u64> {
        // In this implementation, we pre-occupy the message_id of 0,
        // and we use `message_id = 0` to mark a Message as a one-way call.
        loop {
            let next = self
                .sequence
                .next()
                .await
                .context(error::NextSequenceSnafu)?;
            if next > 0 {
                return Ok(next);
            }
        }
    }
}

#[async_trait::async_trait]
impl Mailbox for HeartbeatMailbox {
    async fn send(
        &self,
        ch: &Channel,
        mut msg: MailboxMessage,
        timeout: Duration,
    ) -> Result<MailboxReceiver> {
        let message_id = self.next_message_id().await?;
        msg.id = message_id;

        let pusher_id = ch.pusher_id();
        let payload_len = msg
            .payload
            .as_ref()
            .map(|Payload::Json(payload)| payload.len())
            .unwrap_or_default();
        debug!(message_id, payload_len, %pusher_id, "Sending mailbox message");

        let (tx, rx) = oneshot::channel();
        let _ = self.senders.insert(message_id, tx);
        let deadline = Instant::now() + timeout;
        self.timeouts.insert(message_id, deadline);
        self.timeout_notify.notify_one();
        let deregister_signal_receiver = self.pushers.push(pusher_id, msg).await?;

        Ok(MailboxReceiver::new(
            message_id,
            rx,
            deregister_signal_receiver,
            *ch,
        ))
    }

    async fn send_oneway(&self, ch: &Channel, mut msg: MailboxMessage) -> Result<()> {
        let message_id = 0; // one-way message, same as `broadcast`
        msg.id = message_id;

        let pusher_id = ch.pusher_id();
        let payload_len = msg
            .payload
            .as_ref()
            .map(|Payload::Json(payload)| payload.len())
            .unwrap_or_default();
        debug!(message_id, payload_len, %pusher_id, "Sending one-way mailbox message");

        self.pushers.push(pusher_id, msg).await?;

        Ok(())
    }

    async fn broadcast(&self, ch: &BroadcastChannel, msg: &MailboxMessage) -> Result<()> {
        self.pushers.broadcast(ch.role(), msg).await
    }

    async fn on_recv(&self, id: MessageId, maybe_msg: Result<MailboxMessage>) -> Result<()> {
        let is_reply = maybe_msg.is_ok();
        let payload_len = maybe_msg
            .as_ref()
            .ok()
            .and_then(|msg| msg.payload.as_ref())
            .map(|Payload::Json(payload)| payload.len())
            .unwrap_or_default();
        debug!(
            message_id = id,
            payload_len,
            success = is_reply,
            "Received mailbox message"
        );

        let _ = self.timeouts.remove(&id);

        if let Some((_, tx)) = self.senders.remove(&id) {
            if tx.send(maybe_msg).is_ok() {
                return Ok(());
            }
            // A reconnect can wake the waiter before its reply arrives on the new stream.
            ensure!(is_reply, error::MailboxClosedSnafu { id });
        }
        if is_reply {
            warn!(
                message_id = id,
                payload_len, "The mailbox response arrived too late"
            );
        }

        Ok(())
    }
}

/// The builder to build the group of heartbeat handlers.
pub struct HeartbeatHandlerGroupBuilder {
    /// The handler to handle region failure.
    region_failure_handler: Option<RegionFailureHandler>,

    /// The handler to handle region lease.
    region_lease_handler: Option<RegionLeaseHandler>,

    /// The factor that determines how often statistics should be flushed,
    /// based on the number of received heartbeats. When the number of heartbeats
    /// reaches this factor, a flush operation is triggered.
    flush_stats_factor: Option<usize>,
    /// A simple handler for flow internal state report
    flow_state_handler: Option<FlowStateHandler>,

    /// The handler to persist stats.
    persist_stats_handler: Option<PersistStatsHandler>,

    /// The plugins.
    plugins: Option<Plugins>,

    /// The heartbeat response pushers.
    pushers: Pushers,

    /// The group of heartbeat handlers.
    handlers: Vec<NameCachedHandler>,
}

impl HeartbeatHandlerGroupBuilder {
    pub fn new(pushers: Pushers) -> Self {
        Self {
            region_failure_handler: None,
            region_lease_handler: None,
            flush_stats_factor: None,
            flow_state_handler: None,
            persist_stats_handler: None,
            plugins: None,
            pushers,
            handlers: vec![],
        }
    }

    pub fn with_flow_state_handler(mut self, handler: Option<FlowStateHandler>) -> Self {
        self.flow_state_handler = handler;
        self
    }

    pub fn with_region_lease_handler(mut self, handler: Option<RegionLeaseHandler>) -> Self {
        self.region_lease_handler = handler;
        self
    }

    /// Sets the [`RegionFailureHandler`].
    pub fn with_region_failure_handler(mut self, handler: Option<RegionFailureHandler>) -> Self {
        self.region_failure_handler = handler;
        self
    }

    /// Sets the flush stats factor.
    pub fn with_flush_stats_factor(mut self, flush_stats_factor: Option<usize>) -> Self {
        self.flush_stats_factor = flush_stats_factor;
        self
    }

    pub fn with_persist_stats_handler(mut self, handler: Option<PersistStatsHandler>) -> Self {
        self.persist_stats_handler = handler;
        self
    }

    /// Sets the [`Plugins`].
    pub fn with_plugins(mut self, plugins: Option<Plugins>) -> Self {
        self.plugins = plugins;
        self
    }

    /// Adds the default handlers.
    pub fn add_default_handlers(mut self) -> Self {
        // Extract the `PublishHeartbeatHandler` from the plugins.
        let publish_heartbeat_handler = if let Some(plugins) = self.plugins.as_ref() {
            plugins
                .get::<PublisherRef>()
                .map(|publish| PublishHeartbeatHandler::new(publish.clone()))
        } else {
            None
        };

        self.add_handler_last(ResponseHeaderHandler);
        self.add_handler_last(CheckLeaderHandler);
        self.add_handler_last(OnLeaderStartHandler);
        // Keep-lease handlers write to the leader-local store after admission.
        self.add_handler_last(DatanodeKeepLeaseHandler);
        self.add_handler_last(FlownodeKeepLeaseHandler);
        self.add_handler_last(ExtractStatHandler);
        self.add_handler_last(CollectDatanodeClusterInfoHandler);
        self.add_handler_last(CollectFrontendClusterInfoHandler);
        self.add_handler_last(CollectFlownodeClusterInfoHandler);
        self.add_handler_last(MailboxHandler);
        if let Some(region_lease_handler) = self.region_lease_handler.take() {
            self.add_handler_last(region_lease_handler);
        }
        self.add_handler_last(FilterInactiveRegionStatsHandler);
        if let Some(region_failure_handler) = self.region_failure_handler.take() {
            self.add_handler_last(region_failure_handler);
        }
        if let Some(publish_heartbeat_handler) = publish_heartbeat_handler {
            self.add_handler_last(publish_heartbeat_handler);
        }
        self.add_handler_last(CollectLeaderRegionHandler);
        self.add_handler_last(CollectTopicStatsHandler);
        // Persist stats handler should be in front of collect stats handler.
        // Because collect stats handler will consume the stats from the accumulator.
        if let Some(persist_stats_handler) = self.persist_stats_handler.take() {
            self.add_handler_last(persist_stats_handler);
        }
        self.add_handler_last(CollectStatsHandler::new(self.flush_stats_factor));
        self.add_handler_last(RemapFlowPeerHandler::default());

        if let Some(flow_state_handler) = self.flow_state_handler.take() {
            self.add_handler_last(flow_state_handler);
        }

        self
    }

    /// Builds the group of heartbeat handlers.
    ///
    /// Applies the customizer if it exists.
    pub fn build(mut self) -> Result<HeartbeatHandlerGroup> {
        if let Some(customizer) = self
            .plugins
            .as_ref()
            .and_then(|plugins| plugins.get::<HeartbeatHandlerGroupBuilderCustomizerRef>())
        {
            debug!("Customizing the heartbeat handler group builder");
            customizer.customize(&mut self)?;
        }

        Ok(HeartbeatHandlerGroup {
            handlers: self.handlers,
            pushers: self.pushers,
            datanode_locks: DashMap::new(),
        })
    }

    fn add_handler_after_inner(&mut self, target: &str, handler: NameCachedHandler) -> Result<()> {
        if let Some(pos) = self.handlers.iter().position(|x| x.name == target) {
            self.handlers.insert(pos + 1, handler);
            return Ok(());
        }

        error::HandlerNotFoundSnafu { name: target }.fail()
    }

    /// Adds the handler after the specified handler.
    pub fn add_handler_after(
        &mut self,
        target: &'static str,
        handler: impl HeartbeatHandler + 'static,
    ) -> Result<()> {
        self.add_handler_after_inner(target, NameCachedHandler::new(handler))
    }

    fn add_handler_before_inner(&mut self, target: &str, handler: NameCachedHandler) -> Result<()> {
        if let Some(pos) = self.handlers.iter().position(|x| x.name == target) {
            self.handlers.insert(pos, handler);
            return Ok(());
        }

        error::HandlerNotFoundSnafu { name: target }.fail()
    }

    /// Adds the handler before the specified handler.
    pub fn add_handler_before(
        &mut self,
        target: &'static str,
        handler: impl HeartbeatHandler + 'static,
    ) -> Result<()> {
        self.add_handler_before_inner(target, NameCachedHandler::new(handler))
    }

    fn replace_handler_inner(&mut self, target: &str, handler: NameCachedHandler) -> Result<()> {
        if let Some(pos) = self.handlers.iter().position(|x| x.name == target) {
            self.handlers[pos] = handler;
            return Ok(());
        }

        error::HandlerNotFoundSnafu { name: target }.fail()
    }

    /// Replaces the handler with the specified name.
    pub fn replace_handler(
        &mut self,
        target: &'static str,
        handler: impl HeartbeatHandler + 'static,
    ) -> Result<()> {
        self.replace_handler_inner(target, NameCachedHandler::new(handler))
    }

    fn add_handler_last_inner(&mut self, handler: NameCachedHandler) {
        self.handlers.push(handler);
    }

    fn add_handler_last(&mut self, handler: impl HeartbeatHandler + 'static) {
        self.add_handler_last_inner(NameCachedHandler::new(handler));
    }
}

pub type HeartbeatHandlerGroupBuilderCustomizerRef =
    Arc<dyn HeartbeatHandlerGroupBuilderCustomizer>;

pub enum CustomizeHeartbeatGroupAction {
    AddHandlerAfter {
        target: String,
        handler: NameCachedHandler,
    },
    AddHandlerBefore {
        target: String,
        handler: NameCachedHandler,
    },
    ReplaceHandler {
        target: String,
        handler: NameCachedHandler,
    },
    AddHandlerLast {
        handler: NameCachedHandler,
    },
}

impl CustomizeHeartbeatGroupAction {
    pub fn new_add_handler_after(
        target: &'static str,
        handler: impl HeartbeatHandler + 'static,
    ) -> Self {
        Self::AddHandlerAfter {
            target: target.to_string(),
            handler: NameCachedHandler::new(handler),
        }
    }

    pub fn new_add_handler_before(
        target: &'static str,
        handler: impl HeartbeatHandler + 'static,
    ) -> Self {
        Self::AddHandlerBefore {
            target: target.to_string(),
            handler: NameCachedHandler::new(handler),
        }
    }

    pub fn new_replace_handler(
        target: &'static str,
        handler: impl HeartbeatHandler + 'static,
    ) -> Self {
        Self::ReplaceHandler {
            target: target.to_string(),
            handler: NameCachedHandler::new(handler),
        }
    }

    pub fn new_add_handler_last(handler: impl HeartbeatHandler + 'static) -> Self {
        Self::AddHandlerLast {
            handler: NameCachedHandler::new(handler),
        }
    }
}

/// The customizer of the [`HeartbeatHandlerGroupBuilder`].
pub trait HeartbeatHandlerGroupBuilderCustomizer: Send + Sync {
    fn customize(&self, builder: &mut HeartbeatHandlerGroupBuilder) -> Result<()>;

    fn add_action(&self, action: CustomizeHeartbeatGroupAction);
}

#[derive(Default)]
pub struct DefaultHeartbeatHandlerGroupBuilderCustomizer {
    actions: Mutex<Vec<CustomizeHeartbeatGroupAction>>,
}

impl HeartbeatHandlerGroupBuilderCustomizer for DefaultHeartbeatHandlerGroupBuilderCustomizer {
    fn customize(&self, builder: &mut HeartbeatHandlerGroupBuilder) -> Result<()> {
        info!("Customizing the heartbeat handler group builder");
        let mut actions = self.actions.lock().unwrap();
        for action in actions.drain(..) {
            match action {
                CustomizeHeartbeatGroupAction::AddHandlerAfter { target, handler } => {
                    builder.add_handler_after_inner(&target, handler)?;
                }
                CustomizeHeartbeatGroupAction::AddHandlerBefore { target, handler } => {
                    builder.add_handler_before_inner(&target, handler)?;
                }
                CustomizeHeartbeatGroupAction::ReplaceHandler { target, handler } => {
                    builder.replace_handler_inner(&target, handler)?;
                }
                CustomizeHeartbeatGroupAction::AddHandlerLast { handler } => {
                    builder.add_handler_last_inner(handler);
                }
            }
        }
        Ok(())
    }

    fn add_action(&self, action: CustomizeHeartbeatGroupAction) {
        self.actions.lock().unwrap().push(action);
    }
}

#[cfg(test)]
mod tests {

    use std::assert_matches;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use api::v1::meta::{
        HeartbeatRequest, HeartbeatResponse, MailboxMessage, Peer, RequestHeader, Role,
    };
    use common_meta::election::{Election, LeaderChangeMessage, LeaderValue, MetasrvNodeInfo};
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::rpc::store::PutRequest;
    use common_meta::sequence::SequenceBuilder;
    use futures::future::poll_immediate;
    use store_api::storage::RegionId;
    use tokio::sync::{broadcast, mpsc, watch};

    use super::{
        HandleControl, HeartbeatAccumulator, HeartbeatHandler, HeartbeatHandlerGroupBuilder,
        PusherHandle, PusherId, Pushers,
    };
    use crate::error;
    use crate::handler::collect_stats_handler::CollectStatsHandler;
    use crate::handler::response_header_handler::ResponseHeaderHandler;
    use crate::handler::test_utils::TestEnv;
    use crate::handler::{HeartbeatHandlerGroup, HeartbeatMailbox, Pusher};
    use crate::key::{DatanodeLeaseKey, FlownodeLeaseKey, LeaseValue};
    use crate::metasrv::builder::MetasrvBuilder;
    use crate::metasrv::{Context, MetasrvOptions};
    use crate::procedure::test_util::new_leader_region;
    use crate::service::mailbox::{Channel, MailboxReceiver, MailboxRef};

    #[tokio::test]
    async fn test_mailbox() {
        let (mailbox, receiver) = push_msg_via_mailbox().await;
        let id = receiver.message_id();

        let resp_msg = MailboxMessage {
            id,
            subject: "resp-test".to_string(),
            timestamp_millis: 456,
            ..Default::default()
        };

        mailbox.on_recv(id, Ok(resp_msg)).await.unwrap();

        let recv_msg = receiver.await.unwrap();
        assert_eq!(recv_msg.id, id);
        assert_eq!(recv_msg.timestamp_millis, 456);
        assert_eq!(recv_msg.subject, "resp-test".to_string());
    }

    #[tokio::test]
    async fn test_mailbox_timeout() {
        let (_mailbox, receiver) = push_msg_via_mailbox().await;
        assert_matches!(receiver.await, Err(error::Error::MailboxTimeout { .. }));
    }

    #[tokio::test]
    async fn test_mailbox_timeout_after_receiver_dropped() {
        let (mailbox, receiver) = push_msg_via_mailbox().await;
        let id = receiver.message_id();
        drop(receiver);
        let result = mailbox
            .on_recv(id, error::MailboxTimeoutSnafu { id }.fail())
            .await;
        assert_matches!(result, Err(error::Error::MailboxClosed { .. }));
    }

    async fn push_msg_via_mailbox() -> (MailboxRef, MailboxReceiver) {
        let datanode_id = 12;
        let (pusher_tx, mut pusher_rx) = mpsc::channel(16);
        let pusher_id = PusherId::new(Role::Datanode, datanode_id);
        let pusher: Pusher = Pusher::new(pusher_tx);
        let handler_group = HeartbeatHandlerGroup::default();
        handler_group.register_pusher(pusher_id, pusher).await;

        let kv_backend = Arc::new(MemoryKvBackend::new());
        let seq = SequenceBuilder::new("test_seq", kv_backend).build();
        let mailbox = HeartbeatMailbox::create(handler_group.pushers(), seq);

        let msg = MailboxMessage {
            id: 0,
            subject: "req-test".to_string(),
            timestamp_millis: 123,
            ..Default::default()
        };
        let ch = Channel::Datanode(datanode_id);

        let receiver = mailbox
            .send(&ch, msg, Duration::from_secs(1))
            .await
            .unwrap();

        let recv_obj = pusher_rx.recv().await.unwrap().unwrap();
        let message = recv_obj.mailbox_message.unwrap();
        assert_eq!(message.timestamp_millis, 123);
        assert_eq!(message.subject, "req-test".to_string());

        (mailbox, receiver)
    }

    #[test]
    fn test_pusher_id_role_range() {
        let mut pushers = BTreeMap::new();
        pushers.insert(PusherId::new(Role::Datanode, u64::MAX), "datanode");
        pushers.insert(PusherId::new(Role::Frontend, u64::MIN), "frontend-min");
        pushers.insert(PusherId::new(Role::Frontend, u64::MAX), "frontend-max");
        pushers.insert(PusherId::new(Role::Flownode, u64::MIN), "flownode");

        let frontend_pushers = pushers
            .range(PusherId::role_range(Role::Frontend))
            .map(|(_, value)| *value)
            .collect::<Vec<_>>();

        assert_eq!(frontend_pushers, vec!["frontend-min", "frontend-max"]);
    }

    #[tokio::test]
    async fn test_pushers_broadcast_by_role() {
        let pushers = Pushers::default();
        let (datanode_tx, mut datanode_rx) = mpsc::channel(1);
        let (frontend_tx, mut frontend_rx) = mpsc::channel(1);
        let (flownode_tx, mut flownode_rx) = mpsc::channel(1);

        pushers
            .insert(
                PusherId::new(Role::Datanode, u64::MAX),
                Pusher::new(datanode_tx),
            )
            .await;
        pushers
            .insert(PusherId::new(Role::Frontend, 1), Pusher::new(frontend_tx))
            .await;
        pushers
            .insert(
                PusherId::new(Role::Flownode, u64::MIN),
                Pusher::new(flownode_tx),
            )
            .await;

        let msg = MailboxMessage {
            id: 42,
            subject: "broadcast-test".to_string(),
            timestamp_millis: 123,
            ..Default::default()
        };

        pushers.broadcast(Role::Frontend, &msg).await.unwrap();

        let received = frontend_rx.recv().await.unwrap().unwrap();
        let mailbox_message = received.mailbox_message.unwrap();
        assert_eq!(mailbox_message.id, 0);
        assert_eq!(mailbox_message.subject, "broadcast-test");
        assert!(datanode_rx.try_recv().is_err());
        assert!(flownode_rx.try_recv().is_err());
    }

    #[test]
    fn test_handler_group_builder() {
        let group = HeartbeatHandlerGroupBuilder::new(Pushers::default())
            .add_default_handlers()
            .build()
            .unwrap();

        let handlers = group.handlers;
        let names = [
            "ResponseHeaderHandler",
            "CheckLeaderHandler",
            "OnLeaderStartHandler",
            "DatanodeKeepLeaseHandler",
            "FlownodeKeepLeaseHandler",
            "ExtractStatHandler",
            "CollectDatanodeClusterInfoHandler",
            "CollectFrontendClusterInfoHandler",
            "CollectFlownodeClusterInfoHandler",
            "MailboxHandler",
            "FilterInactiveRegionStatsHandler",
            "CollectLeaderRegionHandler",
            "CollectTopicStatsHandler",
            "CollectStatsHandler",
            "RemapFlowPeerHandler",
        ];
        assert_eq!(names.len(), handlers.len());
        for (handler, name) in handlers.iter().zip(names) {
            assert_eq!(handler.name, name);
        }
    }

    #[test]
    fn test_handler_group_builder_add_before() {
        let mut builder =
            HeartbeatHandlerGroupBuilder::new(Pushers::default()).add_default_handlers();
        builder
            .add_handler_before(
                "FilterInactiveRegionStatsHandler",
                CollectStatsHandler::default(),
            )
            .unwrap();

        let group = builder.build().unwrap();
        let handlers = group.handlers;
        let names = [
            "ResponseHeaderHandler",
            "CheckLeaderHandler",
            "OnLeaderStartHandler",
            "DatanodeKeepLeaseHandler",
            "FlownodeKeepLeaseHandler",
            "ExtractStatHandler",
            "CollectDatanodeClusterInfoHandler",
            "CollectFrontendClusterInfoHandler",
            "CollectFlownodeClusterInfoHandler",
            "MailboxHandler",
            "CollectStatsHandler",
            "FilterInactiveRegionStatsHandler",
            "CollectLeaderRegionHandler",
            "CollectTopicStatsHandler",
            "CollectStatsHandler",
            "RemapFlowPeerHandler",
        ];
        assert_eq!(names.len(), handlers.len());
        for (handler, name) in handlers.iter().zip(names) {
            assert_eq!(handler.name, name);
        }
    }

    #[test]
    fn test_handler_group_builder_add_before_first() {
        let mut builder =
            HeartbeatHandlerGroupBuilder::new(Pushers::default()).add_default_handlers();
        builder
            .add_handler_before("ResponseHeaderHandler", CollectStatsHandler::default())
            .unwrap();

        let group = builder.build().unwrap();
        let handlers = group.handlers;
        let names = [
            "CollectStatsHandler",
            "ResponseHeaderHandler",
            "CheckLeaderHandler",
            "OnLeaderStartHandler",
            "DatanodeKeepLeaseHandler",
            "FlownodeKeepLeaseHandler",
            "ExtractStatHandler",
            "CollectDatanodeClusterInfoHandler",
            "CollectFrontendClusterInfoHandler",
            "CollectFlownodeClusterInfoHandler",
            "MailboxHandler",
            "FilterInactiveRegionStatsHandler",
            "CollectLeaderRegionHandler",
            "CollectTopicStatsHandler",
            "CollectStatsHandler",
            "RemapFlowPeerHandler",
        ];
        assert_eq!(names.len(), handlers.len());
        for (handler, name) in handlers.iter().zip(names) {
            assert_eq!(handler.name, name);
        }
    }

    #[test]
    fn test_handler_group_builder_add_after() {
        let mut builder =
            HeartbeatHandlerGroupBuilder::new(Pushers::default()).add_default_handlers();
        builder
            .add_handler_after("MailboxHandler", CollectStatsHandler::default())
            .unwrap();

        let group = builder.build().unwrap();
        let handlers = group.handlers;
        let names = [
            "ResponseHeaderHandler",
            "CheckLeaderHandler",
            "OnLeaderStartHandler",
            "DatanodeKeepLeaseHandler",
            "FlownodeKeepLeaseHandler",
            "ExtractStatHandler",
            "CollectDatanodeClusterInfoHandler",
            "CollectFrontendClusterInfoHandler",
            "CollectFlownodeClusterInfoHandler",
            "MailboxHandler",
            "CollectStatsHandler",
            "FilterInactiveRegionStatsHandler",
            "CollectLeaderRegionHandler",
            "CollectTopicStatsHandler",
            "CollectStatsHandler",
            "RemapFlowPeerHandler",
        ];
        assert_eq!(names.len(), handlers.len());
        for (handler, name) in handlers.iter().zip(names) {
            assert_eq!(handler.name, name);
        }
    }

    #[test]
    fn test_handler_group_builder_add_after_last() {
        let mut builder =
            HeartbeatHandlerGroupBuilder::new(Pushers::default()).add_default_handlers();
        builder
            .add_handler_after("CollectStatsHandler", ResponseHeaderHandler)
            .unwrap();

        let group = builder.build().unwrap();
        let handlers = group.handlers;
        let names = [
            "ResponseHeaderHandler",
            "CheckLeaderHandler",
            "OnLeaderStartHandler",
            "DatanodeKeepLeaseHandler",
            "FlownodeKeepLeaseHandler",
            "ExtractStatHandler",
            "CollectDatanodeClusterInfoHandler",
            "CollectFrontendClusterInfoHandler",
            "CollectFlownodeClusterInfoHandler",
            "MailboxHandler",
            "FilterInactiveRegionStatsHandler",
            "CollectLeaderRegionHandler",
            "CollectTopicStatsHandler",
            "CollectStatsHandler",
            "ResponseHeaderHandler",
            "RemapFlowPeerHandler",
        ];
        assert_eq!(names.len(), handlers.len());
        for (handler, name) in handlers.iter().zip(names) {
            assert_eq!(handler.name, name);
        }
    }

    #[test]
    fn test_handler_group_builder_replace() {
        let mut builder =
            HeartbeatHandlerGroupBuilder::new(Pushers::default()).add_default_handlers();
        builder
            .replace_handler("MailboxHandler", CollectStatsHandler::default())
            .unwrap();

        let group = builder.build().unwrap();
        let handlers = group.handlers;
        let names = [
            "ResponseHeaderHandler",
            "CheckLeaderHandler",
            "OnLeaderStartHandler",
            "DatanodeKeepLeaseHandler",
            "FlownodeKeepLeaseHandler",
            "ExtractStatHandler",
            "CollectDatanodeClusterInfoHandler",
            "CollectFrontendClusterInfoHandler",
            "CollectFlownodeClusterInfoHandler",
            "CollectStatsHandler",
            "FilterInactiveRegionStatsHandler",
            "CollectLeaderRegionHandler",
            "CollectTopicStatsHandler",
            "CollectStatsHandler",
            "RemapFlowPeerHandler",
        ];

        assert_eq!(names.len(), handlers.len());
        for (handler, name) in handlers.iter().zip(names) {
            assert_eq!(handler.name, name);
        }
    }

    #[test]
    fn test_handler_group_builder_replace_last() {
        let mut builder =
            HeartbeatHandlerGroupBuilder::new(Pushers::default()).add_default_handlers();
        builder
            .replace_handler("CollectStatsHandler", ResponseHeaderHandler)
            .unwrap();

        let group = builder.build().unwrap();
        let handlers = group.handlers;
        let names = [
            "ResponseHeaderHandler",
            "CheckLeaderHandler",
            "OnLeaderStartHandler",
            "DatanodeKeepLeaseHandler",
            "FlownodeKeepLeaseHandler",
            "ExtractStatHandler",
            "CollectDatanodeClusterInfoHandler",
            "CollectFrontendClusterInfoHandler",
            "CollectFlownodeClusterInfoHandler",
            "MailboxHandler",
            "FilterInactiveRegionStatsHandler",
            "CollectLeaderRegionHandler",
            "CollectTopicStatsHandler",
            "ResponseHeaderHandler",
            "RemapFlowPeerHandler",
        ];

        assert_eq!(names.len(), handlers.len());
        for (handler, name) in handlers.iter().zip(names) {
            assert_eq!(handler.name, name);
        }
    }

    #[test]
    fn test_handler_group_builder_replace_first() {
        let mut builder =
            HeartbeatHandlerGroupBuilder::new(Pushers::default()).add_default_handlers();
        builder
            .replace_handler("ResponseHeaderHandler", CollectStatsHandler::default())
            .unwrap();

        let group = builder.build().unwrap();
        let handlers = group.handlers;
        let names = [
            "CollectStatsHandler",
            "CheckLeaderHandler",
            "OnLeaderStartHandler",
            "DatanodeKeepLeaseHandler",
            "FlownodeKeepLeaseHandler",
            "ExtractStatHandler",
            "CollectDatanodeClusterInfoHandler",
            "CollectFrontendClusterInfoHandler",
            "CollectFlownodeClusterInfoHandler",
            "MailboxHandler",
            "FilterInactiveRegionStatsHandler",
            "CollectLeaderRegionHandler",
            "CollectTopicStatsHandler",
            "CollectStatsHandler",
            "RemapFlowPeerHandler",
        ];
        assert_eq!(names.len(), handlers.len());
        for (handler, name) in handlers.iter().zip(names) {
            assert_eq!(handler.name, name);
        }
    }

    #[test]
    fn test_handler_group_builder_handler_not_found() {
        let mut builder =
            HeartbeatHandlerGroupBuilder::new(Pushers::default()).add_default_handlers();
        let err = builder
            .add_handler_before("NotExists", CollectStatsHandler::default())
            .unwrap_err();
        assert_matches!(err, error::Error::HandlerNotFound { .. });

        let err = builder
            .add_handler_after("NotExists", CollectStatsHandler::default())
            .unwrap_err();
        assert_matches!(err, error::Error::HandlerNotFound { .. });

        let err = builder
            .replace_handler("NotExists", CollectStatsHandler::default())
            .unwrap_err();
        assert_matches!(err, error::Error::HandlerNotFound { .. });
    }

    #[tokio::test]
    async fn test_pusher_drop() {
        let (tx, _rx) = mpsc::channel(1);
        let pusher = Pusher::new(tx);
        let mut deregister_signal_tx = pusher.deregister_signal_receiver.clone();

        drop(pusher);
        deregister_signal_tx.changed().await.unwrap();
    }

    #[tokio::test]
    async fn test_custom_handler_extension_reaches_response() {
        struct CustomExtensionHandler;

        #[async_trait::async_trait]
        impl HeartbeatHandler for CustomExtensionHandler {
            fn is_acceptable(&self, role: Role) -> bool {
                role == Role::Frontend
            }

            async fn handle(
                &self,
                _req: &HeartbeatRequest,
                _ctx: &mut Context,
                acc: &mut HeartbeatAccumulator,
            ) -> crate::error::Result<HandleControl> {
                acc.extensions
                    .insert("custom.key".to_string(), b"custom-value".to_vec());
                Ok(HandleControl::Continue)
            }
        }

        let mut builder =
            HeartbeatHandlerGroupBuilder::new(Pushers::default()).add_default_handlers();
        builder.add_handler_last(CustomExtensionHandler);

        let group = builder.build().unwrap();

        let req = HeartbeatRequest {
            header: Some(RequestHeader::new(1, Role::Frontend, Default::default())),
            ..Default::default()
        };
        let ctx = TestEnv::new().ctx();

        let res = group.handle(req, ctx).await.unwrap();

        let extensions = res.extensions;
        assert_eq!(extensions.get("custom.key").unwrap(), b"custom-value");
    }

    async fn full_pusher(
        pushers: &Pushers,
        id: PusherId,
    ) -> mpsc::Receiver<std::result::Result<HeartbeatResponse, tonic::Status>> {
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(Ok(HeartbeatResponse::default())).unwrap();
        pushers.insert(id, Pusher::new(tx)).await;
        // Callers keep `rx` alive: dropping it would make the send fail instead of park.
        rx
    }

    fn test_mailbox_message(subject: &str) -> MailboxMessage {
        MailboxMessage {
            id: 0,
            subject: subject.to_string(),
            timestamp_millis: 123,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_pushers_push_does_not_fence_the_registry() {
        let pushers = Pushers::default();

        let full_id = PusherId::new(Role::Datanode, 1);
        let _full_rx = full_pusher(&pushers, full_id).await;

        let (healthy_tx, mut healthy_rx) = mpsc::channel(1);
        let healthy_id = PusherId::new(Role::Datanode, 2);
        pushers.insert(healthy_id, Pusher::new(healthy_tx)).await;

        let msg = test_mailbox_message("fence-test");

        let mut parked = Box::pin(pushers.push(full_id, msg.clone()));
        assert!(poll_immediate(parked.as_mut()).await.is_none());

        let (writer_tx, _writer_rx) = mpsc::channel(1);
        let mut writer =
            Box::pin(pushers.insert(PusherId::new(Role::Datanode, 3), Pusher::new(writer_tx)));
        assert!(poll_immediate(writer.as_mut()).await.is_some());

        let mut healthy = Box::pin(pushers.push(healthy_id, msg));
        assert!(poll_immediate(healthy.as_mut()).await.is_some());
        assert!(healthy_rx.try_recv().is_ok());
    }

    #[tokio::test]
    async fn test_pusher_insert_reports_an_empty_slot() {
        let pushers = Pushers::default();
        let id = PusherId::new(Role::Datanode, 1);
        let (tx1, _rx1) = mpsc::channel(1);
        let (tx2, _rx2) = mpsc::channel(1);
        assert_eq!(
            pushers.insert(id, Pusher::new(tx1.clone())).await,
            Some(true)
        );
        // Taking an epoch and replacing another stream's pusher fill no slot.
        let in_place = Pusher::new(tx1).with_node_epoch(2);
        assert_eq!(pushers.insert(id, in_place).await, Some(false));
        let lower = Pusher::new(tx2.clone()).with_node_epoch(1);
        assert_eq!(pushers.insert(id, lower).await, None);
        let other = Pusher::new(tx2).with_node_epoch(2);
        assert_eq!(pushers.insert(id, other).await, Some(false));
    }

    #[tokio::test]
    async fn test_pushers_broadcast_does_not_fence_the_registry() {
        let pushers = Pushers::default();

        let _full_rx = full_pusher(&pushers, PusherId::new(Role::Datanode, 1)).await;
        let (healthy_tx, _healthy_rx) = mpsc::channel(1);
        pushers
            .insert(PusherId::new(Role::Datanode, 2), Pusher::new(healthy_tx))
            .await;

        let msg = test_mailbox_message("broadcast-fence-test");
        let mut parked = Box::pin(pushers.broadcast(Role::Datanode, &msg));
        assert!(poll_immediate(parked.as_mut()).await.is_none());

        let (writer_tx, _writer_rx) = mpsc::channel(1);
        let mut writer =
            Box::pin(pushers.insert(PusherId::new(Role::Flownode, 1), Pusher::new(writer_tx)));
        assert!(poll_immediate(writer.as_mut()).await.is_some());
    }

    #[tokio::test]
    async fn test_pusher_handle_does_not_fire_the_deregister_signal() {
        let (tx, _rx) = mpsc::channel(1);
        let pusher = Pusher::new(tx);
        let mut signal = pusher.deregister_signal_receiver.clone();

        let handle = PusherHandle::from_pusher(&pusher);
        drop(handle);

        assert!(
            tokio::time::timeout(Duration::from_millis(100), signal.changed())
                .await
                .is_err()
        );

        // The real `Pusher` still owns the signal.
        drop(pusher);
        assert!(signal.changed().await.is_ok());
    }

    struct TestElection {
        is_leader: AtomicBool,
        in_infancy: AtomicBool,
        changes: broadcast::Sender<LeaderChangeMessage>,
        stopped: watch::Sender<bool>,
    }

    impl TestElection {
        async fn wait_for_stop(&self) {
            self.stopped
                .subscribe()
                .wait_for(|stopped| *stopped)
                .await
                .unwrap();
        }

        fn new_leader_in_infancy() -> Self {
            Self {
                is_leader: AtomicBool::new(true),
                in_infancy: AtomicBool::new(true),
                changes: broadcast::channel(4).0,
                stopped: watch::channel(false).0,
            }
        }
    }

    #[async_trait::async_trait]
    impl Election for TestElection {
        type Leader = LeaderValue;

        fn is_leader(&self) -> bool {
            self.is_leader.load(Ordering::Acquire)
        }

        fn in_leader_infancy(&self) -> bool {
            self.in_infancy.swap(false, Ordering::AcqRel)
        }

        async fn register_candidate(&self, _: &MetasrvNodeInfo) -> common_meta::error::Result<()> {
            self.wait_for_stop().await;
            Ok(())
        }

        async fn all_candidates(&self) -> common_meta::error::Result<Vec<MetasrvNodeInfo>> {
            Ok(vec![])
        }

        async fn campaign(&self) -> common_meta::error::Result<()> {
            self.wait_for_stop().await;
            Ok(())
        }

        async fn leader(&self) -> common_meta::error::Result<Self::Leader> {
            Ok(LeaderValue("127.0.0.1:3002".to_string()))
        }

        async fn resign(&self) -> common_meta::error::Result<()> {
            Ok(())
        }

        fn subscribe_leader_change(&self) -> broadcast::Receiver<LeaderChangeMessage> {
            self.changes.subscribe()
        }
    }

    fn keep_lease_cases() -> [(Role, HeartbeatRequest, Vec<u8>); 2] {
        let make_case = |role, node_id, addr: &str| {
            let lease_key = match role {
                Role::Datanode => DatanodeLeaseKey { node_id }.try_into().unwrap(),
                Role::Flownode => FlownodeLeaseKey { node_id }.try_into().unwrap(),
                other => panic!("unexpected role for keep-lease test: {other:?}"),
            };
            (
                role,
                HeartbeatRequest {
                    header: Some(RequestHeader::new(node_id, role, Default::default())),
                    peer: Some(Peer::new(node_id, addr)),
                    ..Default::default()
                },
                lease_key,
            )
        };
        [
            make_case(Role::Datanode, 1, "127.0.0.1:4001"),
            make_case(Role::Flownode, 2, "127.0.0.1:5001"),
        ]
    }

    #[tokio::test]
    async fn test_first_heartbeat_after_leader_election_keeps_lease() {
        for (role, req, lease_key) in keep_lease_cases() {
            let expected_addr = req.peer.as_ref().unwrap().addr.clone();
            let election = Arc::new(TestElection::new_leader_in_infancy());
            let builder = MetasrvBuilder::new()
                .options(MetasrvOptions {
                    enable_telemetry: false,
                    ..Default::default()
                })
                .election(Some(election.clone()));
            let builder = if role == Role::Flownode {
                builder.heartbeat_handler(
                    HeartbeatHandlerGroupBuilder::new(Pushers::default()).add_default_handlers(),
                )
            } else {
                builder
            };
            let metasrv = builder.build().await.unwrap();
            metasrv.try_start().await.unwrap();
            let group = metasrv.handler_group().unwrap();
            let ctx = metasrv.new_ctx();
            assert!(metasrv.leader_since().is_none());
            let region_id = RegionId::new(1, 1);
            ctx.in_memory
                .put(PutRequest::new().with_key(b"stale"))
                .await
                .unwrap();
            let res = group.handle(req.clone(), ctx.clone()).await.unwrap();
            assert!(res.is_not_leader());
            assert!(!ctx.in_memory.exists(&lease_key).await.unwrap());

            let key = Arc::new(etcd_client::LeaderKey::default());
            election
                .changes
                .send(LeaderChangeMessage::Elected(key))
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while ctx.in_memory.exists(b"stale").await.unwrap() {
                    tokio::task::yield_now().await;
                }
                // An old heartbeat can finish reporting regions after the reset.
                ctx.leader_region_registry
                    .batch_put(vec![(region_id, new_leader_region(1, false))]);
                // A concurrent heartbeat can already have written a lease.
                ctx.in_memory
                    .put(PutRequest::new().with_key(b"current"))
                    .await
                    .unwrap();
                while group
                    .handle(req.clone(), ctx.clone())
                    .await
                    .unwrap()
                    .is_not_leader()
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(metasrv.leader_since().is_some());
            assert!(ctx.in_memory.exists(b"current").await.unwrap());
            assert!(
                ctx.leader_region_registry
                    .batch_get([region_id].into_iter())
                    .is_empty()
            );

            let kv = ctx
                .in_memory
                .get(&lease_key)
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("expected {role:?} lease to survive leader-start reset"));
            let lease: LeaseValue = kv.value.try_into().unwrap();
            assert_eq!(lease.node_addr, expected_addr);
            // Later heartbeats must preserve reports from this term.
            let report = new_leader_region(2, false);
            ctx.leader_region_registry
                .batch_put(vec![(region_id, report)]);
            assert!(
                !group
                    .handle(req.clone(), ctx.clone())
                    .await
                    .unwrap()
                    .is_not_leader()
            );
            assert_eq!(
                ctx.leader_region_registry
                    .batch_get([region_id].into_iter())
                    .get(&region_id),
                Some(&report)
            );

            // The election clears its flag before broadcasting StepDown.
            election.is_leader.store(false, Ordering::Release);
            assert!(metasrv.leader_since().is_none());
            ctx.in_memory.delete(&lease_key, false).await.unwrap();
            assert!(
                group
                    .handle(req, ctx.clone())
                    .await
                    .unwrap()
                    .is_not_leader()
            );
            assert!(!ctx.in_memory.exists(&lease_key).await.unwrap());

            metasrv.shutdown().await.unwrap();
            election.stopped.send_replace(true);
        }
    }

    #[tokio::test]
    async fn test_heartbeat_waits_for_latest_election() {
        let builder = HeartbeatHandlerGroupBuilder::new(Pushers::default()).add_default_handlers();
        let group = builder.build().unwrap();
        let mut ctx = TestEnv::new().ctx();
        let state = ctx.state.clone();
        let election = Arc::new(TestElection::new_leader_in_infancy());
        ctx.election = Some(election.clone());
        let tx = &election.changes;
        let mut changes = election.subscribe_leader_change();
        let key = Arc::new(etcd_client::LeaderKey::default());
        let [(_, req, lease_key), _] = keep_lease_cases();
        state.write().unwrap().start_leader_term(&changes);

        // The election already reports leadership again, but the event loop
        // has not yet processed the previous term's step-down.
        for _ in 0..2 {
            tx.send(LeaderChangeMessage::StepDown(key.clone())).unwrap();
            tx.send(LeaderChangeMessage::Elected(key.clone())).unwrap();
        }
        assert!(
            group
                .handle(req.clone(), ctx.clone())
                .await
                .unwrap()
                .is_not_leader()
        );
        for pending in [true, false] {
            assert!(matches!(
                changes.recv().await.unwrap(),
                LeaderChangeMessage::StepDown(_)
            ));
            assert!(matches!(
                changes.recv().await.unwrap(),
                LeaderChangeMessage::Elected(_)
            ));
            state.write().unwrap().start_leader_term(&changes);
            let res = group.handle(req.clone(), ctx.clone()).await.unwrap();
            assert_eq!(res.is_not_leader(), pending);
            assert_eq!(
                ctx.in_memory.get(&lease_key).await.unwrap().is_none(),
                pending
            );
        }
    }
}
