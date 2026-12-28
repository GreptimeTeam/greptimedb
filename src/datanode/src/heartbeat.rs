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

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use api::v1::meta::heartbeat_request::NodeWorkloads;
use api::v1::meta::mailbox_message::Payload;
use api::v1::meta::{DatanodeWorkloads, HeartbeatRequest, NodeInfo, Peer, RegionRole, RegionStat};
use common_base::Plugins;
use common_meta::cache_invalidator::CacheInvalidatorRef;
use common_meta::datanode::{EnvVars, REGION_STATISTIC_KEY};
use common_meta::distributed_time_constants::BASE_HEARTBEAT_INTERVAL;
use common_meta::heartbeat::handler::invalidate_table_cache::InvalidateCacheHandler;
use common_meta::heartbeat::handler::parse_mailbox_message::ParseMailboxMessageHandler;
use common_meta::heartbeat::handler::suspend::SuspendHandler;
use common_meta::heartbeat::handler::{
    HandlerGroupExecutor, HeartbeatResponseHandlerContext, HeartbeatResponseHandlerExecutorRef,
};
use common_meta::heartbeat::mailbox::{HeartbeatMailbox, MailboxRef};
use common_meta::heartbeat::utils::outgoing_message_to_mailbox_message;
use common_meta::key::MetadataValue;
use common_meta::key::datanode_epoch::{DatanodeEpochKey, DatanodeEpochValue};
use common_meta::kv_backend::KvBackendRef;
use common_stat::ResourceStatRef;
use common_telemetry::{debug, error, info, trace, warn};
use common_workload::DatanodeWorkloadType;
use meta_client::MetaClientRef;
use meta_client::client::heartbeat::HeartbeatConfig;
use meta_client::client::{HeartbeatSender, HeartbeatStream, MetaClient};
use servers_api::addrs;
use snafu::{OptionExt as _, ResultExt};
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::Instant;

use self::handler::RegionHeartbeatResponseHandler;
use crate::alive_keeper::{CountdownTaskHandlerExtRef, RegionAliveKeeper};
use crate::config::DatanodeOptions;
use crate::error::{
    self, GetMetadataSnafu, MetaClientInitSnafu, RegionEngineNotFoundSnafu, Result,
};
use crate::event_listener::RegionServerEventReceiver;
use crate::metrics::{self, HEARTBEAT_RECV_COUNT, HEARTBEAT_SENT_COUNT};
use crate::region_server::RegionServer;

pub(crate) mod handler;
pub(crate) mod task_tracker;

/// Returns the epoch of this process: its start time, or one more than the epoch the metasrv has
/// recorded for the node when the record is not lower than the start time, as after a restart on
/// a slower clock or after the clock stepped back. The metasrv fences an epoch lower than the
/// recorded one.
async fn node_epoch_above_record(
    kv_backend: &KvBackendRef,
    node_id: u64,
    start_time_ms: u64,
) -> Result<u64> {
    let key = DatanodeEpochKey::new(node_id).to_bytes();
    let Some(kv) = kv_backend.get(&key).await.context(GetMetadataSnafu)? else {
        return Ok(start_time_ms);
    };
    let recorded = DatanodeEpochValue::try_from_raw_value(&kv.value).context(GetMetadataSnafu)?;
    Ok(start_time_ms.max(recorded.node_epoch + 1))
}

/// The datanode heartbeat task which sending `[HeartbeatRequest]` to Metasrv periodically in background.
pub struct HeartbeatTask {
    node_id: u64,
    workload_types: Vec<DatanodeWorkloadType>,
    node_epoch: u64,
    start_time_ms: u64,
    peer_addr: String,
    guard: Mutex<Option<HeartbeatTaskGuard>>,
    meta_client: MetaClientRef,
    region_server: RegionServer,
    resp_handler_executor: HeartbeatResponseHandlerExecutorRef,
    region_alive_keeper: Arc<RegionAliveKeeper>,
    resource_stat: ResourceStatRef,
    env_vars: EnvVars,
    #[cfg(test)]
    before_storage_stats_refresh: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// Wakes the heartbeat loops on drop. An in-flight refresh stops between regions.
struct HeartbeatTaskGuard {
    running: Arc<AtomicBool>,
    _shutdown_tx: watch::Sender<()>,
}

impl Drop for HeartbeatTaskGuard {
    fn drop(&mut self) {
        self.running.store(false, Ordering::Release);
    }
}

impl HeartbeatTask {
    /// Create a new heartbeat task instance.
    pub async fn try_new(
        opts: &DatanodeOptions,
        region_server: RegionServer,
        meta_client: MetaClientRef,
        kv_backend: KvBackendRef,
        cache_invalidator: CacheInvalidatorRef,
        plugins: Plugins,
        resource_stat: ResourceStatRef,
    ) -> Result<Self> {
        let node_id = opts.node_id.unwrap_or(0);
        let start_time_ms = common_time::util::current_time_millis() as u64;
        let node_epoch = node_epoch_above_record(&kv_backend, node_id, start_time_ms).await?;
        let countdown_task_handler_ext = plugins.get::<CountdownTaskHandlerExtRef>();
        let region_alive_keeper = Arc::new(RegionAliveKeeper::new(
            region_server.clone(),
            countdown_task_handler_ext,
            BASE_HEARTBEAT_INTERVAL,
        ));
        let resp_handler_executor = Arc::new(HandlerGroupExecutor::new(vec![
            region_alive_keeper.clone(),
            Arc::new(ParseMailboxMessageHandler),
            Arc::new(SuspendHandler::new(region_server.suspend_state())),
            Arc::new(
                RegionHeartbeatResponseHandler::new(region_server.clone(), kv_backend)
                    .with_open_region_parallelism(opts.init_regions_parallelism),
            ),
            Arc::new(InvalidateCacheHandler::new(cache_invalidator)),
        ]));

        Ok(Self {
            node_id,
            workload_types: opts.workload_types.clone(),
            node_epoch,
            start_time_ms,
            peer_addr: addrs::resolve_addr(&opts.grpc.bind_addr, Some(&opts.grpc.server_addr)),
            guard: Mutex::new(None),
            meta_client,
            region_server,
            resp_handler_executor,
            region_alive_keeper,
            resource_stat,
            env_vars: EnvVars::from_config(&opts.heartbeat_env_vars),
            #[cfg(test)]
            before_storage_stats_refresh: None,
        })
    }

    /// Opens a heartbeat stream and spawns the task that handles its responses.
    /// `leases_notifier` is notified after each handled response that carries a region lease.
    pub async fn create_streams(
        meta_client: &MetaClient,
        local_gc_enabled: bool,
        running: Arc<AtomicBool>,
        handler_executor: HeartbeatResponseHandlerExecutorRef,
        mailbox: MailboxRef,
        leases_notifier: Option<Arc<Notify>>,
        quit_signal: Arc<Notify>,
    ) -> Result<(HeartbeatSender, HeartbeatConfig)> {
        let streams = meta_client.heartbeat().await.context(MetaClientInitSnafu)?;
        Self::start_streams(
            streams,
            local_gc_enabled,
            running,
            handler_executor,
            mailbox,
            leases_notifier,
            quit_signal,
        )
    }

    fn start_streams(
        (tx, mut rx, config): (HeartbeatSender, HeartbeatStream, HeartbeatConfig),
        local_gc_enabled: bool,
        running: Arc<AtomicBool>,
        handler_executor: HeartbeatResponseHandlerExecutorRef,
        mailbox: MailboxRef,
        leases_notifier: Option<Arc<Notify>>,
        quit_signal: Arc<Notify>,
    ) -> Result<(HeartbeatSender, HeartbeatConfig)> {
        let client_id = rx.id();
        if config.gc_enabled != local_gc_enabled {
            return error::GcConfigMismatchSnafu {
                metasrv_gc_enabled: config.gc_enabled,
                datanode_gc_enabled: local_gc_enabled,
            }
            .fail();
        }

        let mut last_received_lease = Instant::now();

        let _handle = common_runtime::spawn_hb(async move {
            while let Some(res) = rx.message().await.unwrap_or_else(|e| {
                error!(e; "Error while reading heartbeat response");
                None
            }) {
                if let Some(msg) = res.mailbox_message.as_ref() {
                    let payload_len = msg
                        .payload
                        .as_ref()
                        .map(|Payload::Json(payload)| payload.len())
                        .unwrap_or_default();
                    info!(
                        message_id = msg.id,
                        payload_len, client_id, "Received mailbox message"
                    );
                }
                if let Some(lease) = res.region_lease.as_ref() {
                    metrics::LAST_RECEIVED_HEARTBEAT_ELAPSED
                        .set(last_received_lease.elapsed().as_millis() as i64);
                    // Resets the timer.
                    last_received_lease = Instant::now();

                    let mut leader_region_lease_count = 0;
                    let mut follower_region_lease_count = 0;
                    for lease in &lease.regions {
                        match lease.role() {
                            RegionRole::Leader
                            | RegionRole::StagingLeader
                            | RegionRole::DowngradingLeader => leader_region_lease_count += 1,
                            RegionRole::Follower => follower_region_lease_count += 1,
                        }
                    }

                    metrics::HEARTBEAT_REGION_LEASES
                        .with_label_values(&["leader"])
                        .set(leader_region_lease_count);
                    metrics::HEARTBEAT_REGION_LEASES
                        .with_label_values(&["follower"])
                        .set(follower_region_lease_count);
                }
                let has_lease = res.region_lease.is_some();
                let ctx = HeartbeatResponseHandlerContext::new(mailbox.clone(), res);
                if let Err(e) = Self::handle_response(ctx, handler_executor.clone()).await {
                    error!(e; "Error while handling heartbeat response");
                }
                // Every stream notifies on each lease; the startup wait consumes only the first,
                // later ones refill a permit nobody waits for.
                if has_lease && let Some(notify) = &leases_notifier {
                    notify.notify_one();
                }
                if !running.load(Ordering::Acquire) {
                    info!("Heartbeat task shutdown");
                    break;
                }
            }
            quit_signal.notify_one();
            info!("Heartbeat handling loop exit.");
        });
        Ok((tx, config))
    }

    async fn handle_response(
        ctx: HeartbeatResponseHandlerContext,
        handler_executor: HeartbeatResponseHandlerExecutorRef,
    ) -> Result<()> {
        let mailbox_message_id = ctx.response.mailbox_message.as_ref().map(|msg| msg.id);
        trace!(?mailbox_message_id, "Handling heartbeat response");
        handler_executor
            .handle(ctx)
            .await
            .context(error::HandleHeartbeatResponseSnafu)
    }

    #[allow(deprecated)]
    /// Start heartbeat task, spawn background task.
    pub async fn start(
        &self,
        event_receiver: RegionServerEventReceiver,
        leases_notifier: Option<Arc<Notify>>,
    ) -> Result<()> {
        let Some((running, mut shutdown)) = self.try_mark_running() else {
            warn!("Heartbeat task started multiple times");
            return Ok(());
        };
        let node_id = self.node_id;
        let node_epoch = self.node_epoch;
        let start_time_ms = self.start_time_ms;
        let addr = &self.peer_addr;

        let meta_client = self.meta_client.clone();
        let region_server_clone = self.region_server.clone();

        let handler_executor = self.resp_handler_executor.clone();

        let (outgoing_tx, mut outgoing_rx) = mpsc::channel(16);
        let mailbox = Arc::new(HeartbeatMailbox::new(outgoing_tx));

        let quit_signal = Arc::new(Notify::new());
        let local_gc_enabled = self
            .region_server
            .mito_engine()
            .context(RegionEngineNotFoundSnafu { name: "mito" })?
            .mito_config()
            .gc
            .enable;

        let (mut tx, config) = Self::create_streams(
            &meta_client,
            local_gc_enabled,
            running.clone(),
            handler_executor.clone(),
            mailbox.clone(),
            leases_notifier.clone(),
            quit_signal.clone(),
        )
        .await?;

        let interval = config.interval.as_millis() as u64;
        let mut retry_interval = config.retry_interval;

        // Update RegionAliveKeeper with the interval from Metasrv
        self.region_alive_keeper.update_heartbeat_interval(interval);

        info!(
            "Starting heartbeat to Metasrv with config: {}. My node id is {}, address is {}.",
            config, node_id, addr
        );

        let self_peer = Some(Peer {
            id: node_id,
            addr: addr.clone(),
        });
        let epoch = self.region_alive_keeper.epoch();
        let workload_types = self.workload_types.clone();

        self.region_alive_keeper.start(Some(event_receiver)).await?;
        let mut last_sent = Instant::now();
        let total_cpu_millicores = self.resource_stat.get_total_cpu_millicores();
        let total_memory_bytes = self.resource_stat.get_total_memory_bytes();
        let resource_stat = self.resource_stat.clone();
        let region_alive_keeper = self.region_alive_keeper.clone();
        let mito_engine = self
            .region_server
            .mito_engine()
            .context(RegionEngineNotFoundSnafu { name: "mito" })?;
        let gc_limiter = mito_engine.gc_limiter();
        let mut env_var_extensions = HashMap::new();
        self.env_vars.into_extensions(&mut env_var_extensions);
        let requested_heartbeat = mito_engine.heartbeat_request();

        metrics::HEARTBEAT_STORAGE_STATS_SNAPSHOT_TIMESTAMP.set(0);
        let refresh_running = running.clone();
        let mut refresh_shutdown = shutdown.clone();
        let refresh_keeper = region_alive_keeper.clone();
        #[cfg(test)]
        let before_refresh = self.before_storage_stats_refresh.clone();
        common_runtime::spawn_hb(async move {
            while refresh_running.load(Ordering::Acquire) {
                let engine = mito_engine.clone();
                let running = refresh_running.clone();
                #[cfg(test)]
                let before_refresh = before_refresh.clone();
                let submitted_at = Instant::now();
                let refresh = common_runtime::spawn_blocking_global(move || {
                    if !running.load(Ordering::Acquire) {
                        return None;
                    }
                    metrics::HEARTBEAT_STAGE_ELAPSED
                        .with_label_values(&["refresh_queue"])
                        .observe(submitted_at.elapsed().as_secs_f64());
                    let _timer = metrics::HEARTBEAT_STAGE_ELAPSED
                        .with_label_values(&["refresh_scan"])
                        .start_timer();
                    #[cfg(test)]
                    if let Some(before_refresh) = before_refresh {
                        before_refresh();
                    }
                    let sampled_at = common_time::util::current_time_millis() / 1000;
                    engine
                        .refresh_region_storage_stats_while(|| running.load(Ordering::Acquire))
                        .then_some(sampled_at)
                });
                tokio::select! {
                    biased;
                    _ = refresh_shutdown.changed() => return,
                    result = refresh => match result {
                        Ok(Some(sampled_at)) => metrics::HEARTBEAT_STORAGE_STATS_SNAPSHOT_TIMESTAMP.set(sampled_at),
                        Ok(None) => return,
                        Err(e) => error!(e; "Failed to refresh heartbeat storage usage"),
                    },
                }
                tokio::select! {
                    _ = refresh_shutdown.changed() => return,
                    _ = tokio::time::sleep(refresh_keeper.heartbeat_interval()) => {}
                }
            }
        });
        let send_heartbeats = async move {
            let mut last_region_report_at = None;
            let sleep = tokio::time::sleep(Duration::from_millis(0));
            tokio::pin!(sleep);

            let build_info = common_version::build_info();

            let heartbeat_request = HeartbeatRequest {
                peer: self_peer,
                node_epoch,
                info: Some(NodeInfo {
                    version: build_info.version.to_string(),
                    git_commit: build_info.commit_short.to_string(),
                    start_time_ms,
                    total_cpu_millicores,
                    total_memory_bytes,
                    cpu_usage_millicores: 0,
                    memory_usage_bytes: 0,
                    // TODO(zyy17): Remove these deprecated fields when the deprecated fields are removed from the proto.
                    cpus: total_cpu_millicores as u32,
                    memory_bytes: total_memory_bytes as u64,
                    hostname: hostname::get()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .to_string(),
                }),
                node_workloads: Some(NodeWorkloads::Datanode(DatanodeWorkloads {
                    types: workload_types.iter().map(|w| w.to_i32()).collect(),
                })),
                ..Default::default()
            };

            // Whether the task waits to reconnect, which a requested heartbeat must not shorten.
            let mut in_backoff = false;
            // Whether a requested heartbeat must follow the next one, see requested_heartbeat_at.
            let mut pending_followup = false;
            loop {
                if !running.load(Ordering::Relaxed) {
                    info!("shutdown heartbeat task");
                    break;
                }
                let mut is_region_report = false;
                let req = tokio::select! {
                    // The engine needs the leases of a heartbeat sent from now on.
                    _ = requested_heartbeat.notified() => {
                        let (at, followup) =
                            requested_heartbeat_at(Instant::now(), sleep.deadline(), in_backoff);
                        sleep.as_mut().reset(at);
                        pending_followup |= followup;
                        None
                    }
                    message = outgoing_rx.recv() => {
                        if let Some(message) = message {
                            match outgoing_message_to_mailbox_message(message) {
                                Ok(message) => {
                                    let mut extensions = env_var_extensions.clone();
                                    let gc_stat = gc_limiter.gc_stat();
                                    gc_stat.into_extensions(&mut extensions);

                                    let req = HeartbeatRequest {
                                        mailbox_message: Some(message),
                                        extensions,
                                        ..heartbeat_request.clone()
                                    };
                                    HEARTBEAT_RECV_COUNT.with_label_values(&["success"]).inc();
                                    Some(req)
                                }
                                Err(e) => {
                                    error!(e; "Failed to encode mailbox messages!");
                                    HEARTBEAT_RECV_COUNT.with_label_values(&["error"]).inc();
                                    None
                                }
                            }
                        } else {
                            None
                        }
                    }
                    _ = &mut sleep => {
                        metrics::HEARTBEAT_STAGE_ELAPSED.with_label_values(&["timer_lag"])
                            .observe(sleep.deadline().elapsed().as_secs_f64());
                        let build_timer = metrics::HEARTBEAT_STAGE_ELAPSED.with_label_values(&["build_report"]).start_timer();
                        // Read opening first so a completed open is covered by either snapshot.
                        let opening_regions = region_server_clone.opening_regions();
                        let region_server = region_server_clone.clone();
                        let submitted_at = Instant::now();
                        let region_stats = match common_runtime::spawn_blocking_hb(move || {
                            metrics::HEARTBEAT_STAGE_ELAPSED.with_label_values(&["report_queue"])
                                .observe(submitted_at.elapsed().as_secs_f64());
                            let _timer = metrics::HEARTBEAT_STAGE_ELAPSED
                                .with_label_values(&["region_stats"]).start_timer();
                            Self::load_region_stats(&region_server)
                        }).await {
                            Ok(stats) => stats,
                            Err(e) => {
                                error!(e; "Failed to collect region statistics for heartbeat");
                                sleep.as_mut().reset(Instant::now() + region_alive_keeper.heartbeat_interval());
                                continue;
                            }
                        };
                        let opening_regions = if opening_regions.is_empty() {
                            Vec::new()
                        } else {
                            let reported_regions: HashSet<_> = region_stats.iter()
                                .map(|stat| stat.region_id)
                                .collect();
                            opening_regions.into_iter()
                                .filter(|region_id| !reported_regions.contains(&region_id.as_u64()))
                                .map(|region_id| api::v1::meta::OpeningRegion {
                                    region_id: region_id.as_u64(),
                                })
                                .collect()
                        };
                        let topic_stats = region_server_clone.topic_stats();
                        let now = Instant::now();
                        let duration_since_epoch = (now - epoch).as_millis() as u64;

                        let mut extensions = env_var_extensions.clone();
                        let gc_stat = gc_limiter.gc_stat();
                        gc_stat.into_extensions(&mut extensions);

                        let mut req = HeartbeatRequest {
                            opening_regions,
                            region_stats,
                            topic_stats,
                            duration_since_epoch,
                            extensions,
                            ..heartbeat_request.clone()
                        };

                        if let Some(info) = req.info.as_mut() {
                            info.cpu_usage_millicores = resource_stat.get_cpu_usage_millicores();
                            info.memory_usage_bytes = resource_stat.get_memory_usage_bytes();
                        }

                        let next = if std::mem::take(&mut pending_followup) {
                            now + Duration::from_millis(1)
                        } else {
                            next_periodic_report_at(sleep.deadline(), now, region_alive_keeper.heartbeat_interval())
                        };
                        sleep.as_mut().reset(next);
                        build_timer.observe_duration();
                        is_region_report = true;
                        Some(req)
                    }
                    // If the heartbeat stream is broken, send a dummy heartbeat request to re-create the heartbeat stream.
                    _ = quit_signal.notified() => {
                        let req = HeartbeatRequest::default();
                        Some(req)
                    }
                };
                if let Some(req) = req {
                    metrics::LAST_SENT_HEARTBEAT_ELAPSED
                        .set(last_sent.elapsed().as_millis() as i64);
                    // Resets the timer.
                    last_sent = Instant::now();
                    let mailbox_message_id = req.mailbox_message.as_ref().map(|msg| msg.id);
                    debug!(?mailbox_message_id, "Sending heartbeat request");
                    let enqueue_timer = metrics::HEARTBEAT_STAGE_ELAPSED
                        .with_label_values(&["enqueue"])
                        .start_timer();
                    let result = tx.send(req).await;
                    enqueue_timer.observe_duration();
                    if let Err(e) = result {
                        error!(e; "Failed to send heartbeat to metasrv");
                        // Startup can race the first election. On reconnect, a rejected
                        // stream would wake the sender again if its receiver started.
                        let reconnect = meta_client
                            .heartbeat()
                            .await
                            .context(MetaClientInitSnafu)
                            .and_then(|(tx, rx, config)| {
                                rx.check_handshake().context(MetaClientInitSnafu)?;
                                Self::start_streams(
                                    (tx, rx, config),
                                    local_gc_enabled,
                                    running.clone(),
                                    handler_executor.clone(),
                                    mailbox.clone(),
                                    leases_notifier.clone(),
                                    quit_signal.clone(),
                                )
                            });
                        match reconnect {
                            Ok((new_tx, new_config)) => {
                                info!("Reconnected to metasrv, heartbeat config: {}", new_config);
                                tx = new_tx;
                                // Update retry_interval from new config
                                retry_interval = new_config.retry_interval;
                                // Update region_alive_keeper's heartbeat interval
                                region_alive_keeper.update_heartbeat_interval(
                                    new_config.interval.as_millis() as u64,
                                );
                                // Triggers to send heartbeat immediately.
                                sleep.as_mut().reset(Instant::now());
                                in_backoff = false;
                            }
                            Err(e) => {
                                // Before the META_LEASE_SECS expires,
                                // any retries are meaningless, it always reads the old meta leader address.
                                // Triggers to retry after retry_interval from Metasrv config.
                                sleep.as_mut().reset(Instant::now() + retry_interval);
                                in_backoff = true;
                                error!(e; "Failed to reconnect to metasrv!");
                            }
                        }
                    } else {
                        if is_region_report {
                            let now = Instant::now();
                            if let Some(previous) = last_region_report_at.replace(now) {
                                metrics::HEARTBEAT_REGION_REPORT_INTERVAL
                                    .observe(now.duration_since(previous).as_secs_f64());
                            }
                        }
                        HEARTBEAT_SENT_COUNT.inc();
                    }
                }
            }
        };
        common_runtime::spawn_hb(async move {
            tokio::select! {
                biased;
                _ = shutdown.changed() => {}
                _ = send_heartbeats => {}
            }
        });

        Ok(())
    }

    fn load_region_stats(region_server: &RegionServer) -> Vec<RegionStat> {
        region_server
            .reportable_regions()
            .into_iter()
            .map(|stat| {
                let region_stat = region_server
                    .heartbeat_statistic(stat.region_id)
                    .unwrap_or_default();
                let mut extensions = HashMap::new();
                if let Some(serialized) = region_stat.serialize_to_vec() {
                    extensions.insert(REGION_STATISTIC_KEY.to_string(), serialized);
                }
                RegionStat {
                    region_id: stat.region_id.as_u64(),
                    engine: stat.engine,
                    role: RegionRole::from(stat.role).into(),
                    rcus: 0,
                    wcus: 0,
                    approximate_bytes: region_stat.estimated_disk_size() as i64,
                    extensions,
                }
            })
            .collect()
    }

    /// Marks the task as running and returns its running flag and shutdown receiver.
    /// Returns `None` if the task is already running.
    pub(crate) fn try_mark_running(&self) -> Option<(Arc<AtomicBool>, watch::Receiver<()>)> {
        let mut guard = self.guard.lock().unwrap();
        if guard.is_some() {
            return None;
        }
        let running = Arc::new(AtomicBool::new(true));
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        *guard = Some(HeartbeatTaskGuard {
            running: running.clone(),
            _shutdown_tx: shutdown_tx,
        });
        Some((running, shutdown_rx))
    }

    pub fn close(&self) -> Result<()> {
        if self.guard.lock().unwrap().take().is_none() {
            warn!("Call close heartbeat task multiple times");
        }
        Ok(())
    }
}

/// Returns the next deadline one interval after `scheduled`, or one interval after `now`
/// if the next deadline was missed while building the report.
fn next_periodic_report_at(scheduled: Instant, now: Instant, interval: Duration) -> Instant {
    let next = scheduled + interval;
    if next > now { next } else { now + interval }
}

/// Returns when to send the next heartbeat once one is requested at `now`, given the one
/// `scheduled`, and whether another must follow it. A heartbeat due later is brought forward to a
/// millisecond after the request, so its send time, kept in whole milliseconds, is after the
/// request. One due sooner is kept, so requests never postpone a heartbeat; as its send time may
/// not be after the request, another follows it a millisecond after it is sent. While the task
/// waits to reconnect, the scheduled time is kept.
fn requested_heartbeat_at(now: Instant, scheduled: Instant, in_backoff: bool) -> (Instant, bool) {
    let soon = now + Duration::from_millis(1);
    if in_backoff {
        (scheduled, false)
    } else if scheduled > soon {
        (soon, false)
    } else {
        (scheduled, true)
    }
}

#[cfg(test)]
mod tests {
    use common_meta::cache_invalidator::DummyCacheInvalidator;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::rpc::store::PutRequest;
    use common_stat::ResourceStatImpl;
    use meta_client::client::MetaClientBuilder;

    use super::*;
    use crate::tests::mock_region_server;

    #[test]
    fn test_requested_heartbeat_is_sent_after_the_request_and_not_during_backoff() {
        let now = Instant::now();
        let soon = now + Duration::from_millis(1);
        let scheduled = now + Duration::from_secs(3);
        assert_eq!((soon, false), requested_heartbeat_at(now, scheduled, false));
        assert_eq!(
            (scheduled, false),
            requested_heartbeat_at(now, scheduled, true)
        );
        // A heartbeat due sooner, as one an earlier request brought forward, is not postponed;
        // another follows it.
        assert_eq!((now, true), requested_heartbeat_at(now, now, false));
        let later = now + Duration::from_micros(500);
        assert_eq!((soon, true), requested_heartbeat_at(later, soon, false));
    }

    #[test]
    fn test_next_periodic_report_at() {
        let tick = Instant::now();
        let period = Duration::from_secs(3);
        assert_eq!(
            next_periodic_report_at(tick, tick + Duration::from_millis(250), period),
            tick + period
        );
        let late = tick + Duration::from_secs(10);
        assert_eq!(next_periodic_report_at(tick, late, period), late + period);
    }

    const NODE_ID: u64 = 7;

    async fn kv_backend_with_record(node_epoch: Option<u64>) -> KvBackendRef {
        let kv_backend: KvBackendRef = Arc::new(MemoryKvBackend::new());
        if let Some(node_epoch) = node_epoch {
            let key = DatanodeEpochKey::new(NODE_ID).to_bytes();
            let value = DatanodeEpochValue { node_epoch }
                .try_as_raw_value()
                .unwrap();
            let req = PutRequest::new().with_key(key).with_value(value);
            kv_backend.put(req).await.unwrap();
        }
        kv_backend
    }

    #[tokio::test]
    async fn test_region_reports_continue_during_storage_stats_refresh() {
        use api::v1::meta::heartbeat_server::{Heartbeat, HeartbeatServer};
        use api::v1::meta::{
            AskLeaderRequest, AskLeaderResponse, HeartbeatResponse, ResponseHeader,
        };
        use futures::stream::{BoxStream, unfold};
        use mito2::test_util::{CreateRequestBuilder, TestEnv, build_rows, put_rows, rows_schema};
        use store_api::region_engine::{RegionEngine, RegionStatistic};
        use store_api::region_request::RegionRequest;
        use store_api::storage::RegionId;
        use tonic::{Request, Response, Status, Streaming};

        struct RecordingHeartbeatServer {
            addr: String,
            reports_tx: mpsc::UnboundedSender<HeartbeatRequest>,
        }

        #[async_trait::async_trait]
        impl Heartbeat for RecordingHeartbeatServer {
            type HeartbeatStream =
                BoxStream<'static, std::result::Result<HeartbeatResponse, Status>>;

            async fn ask_leader(
                &self,
                _: Request<AskLeaderRequest>,
            ) -> std::result::Result<Response<AskLeaderResponse>, Status> {
                Ok(Response::new(AskLeaderResponse {
                    header: Some(ResponseHeader::success()),
                    leader: Some(Peer {
                        addr: self.addr.clone(),
                        ..Default::default()
                    }),
                }))
            }

            async fn heartbeat(
                &self,
                request: Request<Streaming<HeartbeatRequest>>,
            ) -> std::result::Result<Response<Self::HeartbeatStream>, Status> {
                let mut requests = request.into_inner();
                let reports_tx = self.reports_tx.clone();
                Ok(Response::new(Box::pin(async_stream::try_stream! {
                    while let Some(request) = requests.message().await? {
                        if !request.region_stats.is_empty() {
                            let _ = reports_tx.send(request);
                        }
                        yield HeartbeatResponse {
                            header: Some(ResponseHeader::success()),
                            heartbeat_config: Some(api::v1::meta::HeartbeatConfig {
                                heartbeat_interval_ms: 20,
                                retry_interval_ms: 20,
                                gc_enabled: false,
                            }),
                            ..Default::default()
                        };
                    }
                })))
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (reports_tx, mut reports_rx) = mpsc::unbounded_channel();
        let server = RecordingHeartbeatServer {
            addr: addr.clone(),
            reports_tx,
        };
        let incoming = unfold(listener, |listener| async move {
            let stream = listener.accept().await.map(|(stream, _)| stream);
            Some((stream, listener))
        });
        let service =
            HeartbeatServer::new(server).accept_compressed(tonic::codec::CompressionEncoding::Zstd);
        let grpc = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(incoming),
        );
        let mut client = MetaClientBuilder::datanode_default_options(NODE_ID).build();
        client.start(&[addr]).await.unwrap();

        let mut env = TestEnv::new().await;
        let engine = Arc::new(env.create_engine(Default::default()).await);
        let id = RegionId::new(1024, 27);
        let create = CreateRequestBuilder::new().build();
        let rows = api::v1::Rows {
            schema: rows_schema(&create),
            rows: build_rows(0, 1),
        };
        engine
            .handle_request(id, RegionRequest::Create(create))
            .await
            .unwrap();
        let mut server = mock_region_server();
        server.register_engine(engine.clone());
        server.register_test_region(id, engine.clone());
        let mut task = HeartbeatTask::try_new(
            &DatanodeOptions {
                node_id: Some(NODE_ID),
                ..Default::default()
            },
            server,
            Arc::new(client),
            kv_backend_with_record(None).await,
            Arc::new(DummyCacheInvalidator),
            Plugins::default(),
            Arc::new(ResourceStatImpl::default()),
        )
        .await
        .unwrap();

        let refresh_started = Arc::new(Notify::new());
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        task.before_storage_stats_refresh = Some(Arc::new({
            let refresh_started = refresh_started.clone();
            move || {
                refresh_started.notify_one();
                let _ = release_rx.lock().unwrap().recv();
            }
        }));
        let (_events, receiver) = crate::event_listener::new_region_server_event_channel();
        tokio::time::timeout(Duration::from_secs(10), async {
            task.start(receiver, None).await.unwrap();
            refresh_started.notified().await;
            put_rows(&engine, id, rows).await;
            assert_eq!(engine.region_statistic(id).unwrap().num_rows, 1);
            // Ignore any report already received before the refresh started.
            while reports_rx.try_recv().is_ok() {}
            for _ in 0..2 {
                let report = reports_rx.recv().await.unwrap();
                assert_eq!(report.region_stats.len(), 1);
                let stat = &report.region_stats[0];
                assert_eq!(stat.region_id, id.as_u64());
                let usage =
                    RegionStatistic::deserialize_from_slice(&stat.extensions[REGION_STATISTIC_KEY])
                        .unwrap();
                assert_eq!(usage.num_rows, 0);
            }
        })
        .await
        .unwrap();
        task.close().unwrap();
        drop(release_tx);
        grpc.abort();
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_node_epoch_above_record() {
        for (record, expected) in [
            (None, 1000),
            (Some(500), 1000),
            (Some(1000), 1001),
            (Some(5000), 5001),
        ] {
            let kv_backend = kv_backend_with_record(record).await;
            let node_epoch = node_epoch_above_record(&kv_backend, NODE_ID, 1000).await;
            assert_eq!(node_epoch.unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn test_start_time_stays_local_above_a_record() {
        let now = common_time::util::current_time_millis() as u64;
        let record = now + 60_000;
        let task = HeartbeatTask::try_new(
            &DatanodeOptions {
                node_id: Some(NODE_ID),
                ..Default::default()
            },
            mock_region_server(),
            Arc::new(MetaClientBuilder::datanode_default_options(NODE_ID).build()),
            kv_backend_with_record(Some(record)).await,
            Arc::new(DummyCacheInvalidator),
            Plugins::default(),
            Arc::new(ResourceStatImpl::default()),
        )
        .await
        .unwrap();
        assert_eq!(task.node_epoch, record + 1);
        assert!(task.start_time_ms >= now && task.start_time_ms < record);
    }

    #[tokio::test]
    async fn test_leases_notifier_survives_reconnect() {
        use std::sync::Mutex;

        use api::v1::meta::heartbeat_server::{Heartbeat, HeartbeatServer};
        use api::v1::meta::{
            AskLeaderRequest, AskLeaderResponse, Error as MetaError, HeartbeatResponse,
            MailboxMessage, PROTOCOL_VERSION, RegionLease, ResponseHeader,
        };
        use common_meta::instruction::Instruction;
        use futures::FutureExt;
        use futures::stream::{BoxStream, unfold};
        use mito2::test_util::TestEnv;
        use store_api::region_engine::RegionEngine;
        use tonic::{Request, Response, Status, Streaming};

        // The server rejects startup and two reconnects before granting the lease.
        const RETRY_MS: u64 = 100;
        struct ReconnectingHeartbeatServer {
            addr: String,
            connections: Arc<Mutex<Vec<Instant>>>,
            non_lease_handled: mpsc::UnboundedSender<()>,
            release_lease: Arc<Notify>,
        }

        fn response(header: ResponseHeader) -> HeartbeatResponse {
            HeartbeatResponse {
                header: Some(header),
                heartbeat_config: Some(api::v1::meta::HeartbeatConfig {
                    heartbeat_interval_ms: 20,
                    retry_interval_ms: RETRY_MS,
                    gc_enabled: false,
                }),
                ..Default::default()
            }
        }

        #[async_trait::async_trait]
        impl Heartbeat for ReconnectingHeartbeatServer {
            type HeartbeatStream =
                BoxStream<'static, std::result::Result<HeartbeatResponse, Status>>;

            async fn ask_leader(
                &self,
                _: Request<AskLeaderRequest>,
            ) -> std::result::Result<Response<AskLeaderResponse>, Status> {
                Ok(Response::new(AskLeaderResponse {
                    header: Some(ResponseHeader::success()),
                    leader: Some(Peer {
                        addr: self.addr.clone(),
                        ..Default::default()
                    }),
                }))
            }

            async fn heartbeat(
                &self,
                request: Request<Streaming<HeartbeatRequest>>,
            ) -> std::result::Result<Response<Self::HeartbeatStream>, Status> {
                let mut requests = request.into_inner();
                let connection = {
                    let mut connections = self.connections.lock().unwrap();
                    connections.push(Instant::now());
                    connections.len()
                };
                let non_lease_handled = self.non_lease_handled.clone();
                let release_lease = self.release_lease.clone();
                Ok(Response::new(Box::pin(async_stream::try_stream! {
                    requests.message().await?;
                    if connection <= 3 {
                        yield response(ResponseHeader {
                            protocol_version: PROTOCOL_VERSION,
                            error: Some(MetaError::is_not_leader()),
                        });
                        Err(Status::aborted("not leader"))?;
                    }
                    yield response(ResponseHeader::success());
                    requests.message().await?;
                    yield response(ResponseHeader::success());
                    // The datanode handles the responses of a stream in order, so its reply to
                    // this instruction means the response before it has been handled.
                    let marker = MailboxMessage::json_message(
                        "marker",
                        "metasrv",
                        "datanode",
                        0,
                        &Instruction::CloseRegions(vec![]),
                        None,
                    )
                    .unwrap();
                    yield HeartbeatResponse {
                        mailbox_message: Some(marker),
                        ..response(ResponseHeader::success())
                    };
                    while let Some(request) = requests.message().await? {
                        if request.mailbox_message.is_some() {
                            break;
                        }
                    }
                    let _ = non_lease_handled.send(());
                    release_lease.notified().await;
                    yield HeartbeatResponse {
                        region_lease: Some(RegionLease {
                            lease_seconds: 20,
                            ..Default::default()
                        }),
                        ..response(ResponseHeader::success())
                    };
                    while requests.message().await?.is_some() {
                        yield response(ResponseHeader::success());
                    }
                })))
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let connections = Arc::new(Mutex::new(Vec::new()));
        let (non_lease_handled, mut non_lease_rx) = mpsc::unbounded_channel();
        let release_lease = Arc::new(Notify::new());
        let server = ReconnectingHeartbeatServer {
            addr: addr.clone(),
            connections: connections.clone(),
            non_lease_handled,
            release_lease: release_lease.clone(),
        };
        let incoming = unfold(listener, |listener| async move {
            let stream = listener.accept().await.map(|(stream, _)| stream);
            Some((stream, listener))
        });
        let service =
            HeartbeatServer::new(server).accept_compressed(tonic::codec::CompressionEncoding::Zstd);
        let grpc = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(incoming),
        );
        let mut client = MetaClientBuilder::datanode_default_options(NODE_ID).build();
        client.start(&[addr]).await.unwrap();

        let mut env = TestEnv::new().await;
        let engine = Arc::new(env.create_engine(Default::default()).await);
        let mut server = mock_region_server();
        server.register_engine(engine.clone());
        let task = HeartbeatTask::try_new(
            &DatanodeOptions {
                node_id: Some(NODE_ID),
                ..Default::default()
            },
            server,
            Arc::new(client),
            kv_backend_with_record(None).await,
            Arc::new(DummyCacheInvalidator),
            Plugins::default(),
            Arc::new(ResourceStatImpl::default()),
        )
        .await
        .unwrap();

        let notifier = Arc::new(Notify::new());
        let (_events, receiver) = crate::event_listener::new_region_server_event_channel();
        task.start(receiver, Some(notifier.clone())).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), non_lease_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(notifier.notified().now_or_never().is_none());

        release_lease.notify_one();
        tokio::time::timeout(Duration::from_secs(10), notifier.notified())
            .await
            .unwrap();
        {
            let connections = connections.lock().unwrap();
            assert_eq!(connections.len(), 4);
            // The initial receiver can wake one retry early when it exits.
            assert!(connections[3] - connections[1] >= Duration::from_millis(RETRY_MS));
        }

        task.close().unwrap();
        grpc.abort();
        engine.stop().await.unwrap();
    }
}
