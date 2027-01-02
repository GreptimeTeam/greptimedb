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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use api::v1::meta::GrantedRegion as PbGrantedRegion;
use async_trait::async_trait;
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_meta::error::InvalidProtoMsgSnafu;
use common_meta::heartbeat::handler::{
    HandleControl, HeartbeatResponseHandler, HeartbeatResponseHandlerContext,
};
use common_telemetry::{debug, error, info, trace, warn};
use snafu::OptionExt;
use store_api::region_engine::{GrantedRegion, RegionRole};
use store_api::region_request::{RegionCloseRequest, RegionRequest};
use store_api::storage::RegionId;
#[cfg(test)]
use tokio::sync::oneshot;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio::time::{Duration, Instant};

use crate::error::{self, Result};
use crate::event_listener::{RegionServerEvent, RegionServerEventReceiver};
use crate::region_server::RegionServer;

/// [RegionAliveKeeper] manages all [CountdownTaskHandle]s.
///
/// [RegionAliveKeeper] starts a [CountdownTask] for each region. When the deadline is reached,
/// the status of region be set to "readonly", ensures there is no side-effect in the entity system.
///
/// The deadline is controlled by the meta server. Datanode will send its opened regions info to meta sever
/// via heartbeat. If the meta server decides some region could be resided in this Datanode,
/// it will renew the lease of region, a deadline of [CountdownTask] will be reset.
pub struct RegionAliveKeeper {
    region_server: RegionServer,
    tasks: Arc<Mutex<HashMap<RegionId, Arc<CountdownTaskHandle>>>>,
    heartbeat_interval_millis: Arc<AtomicU64>,
    started: Arc<AtomicBool>,

    /// The epoch when [RegionAliveKeeper] is created. It's used to get a monotonically non-decreasing
    /// elapsed time when submitting heartbeats to the meta server (because [Instant] is monotonically
    /// non-decreasing). The heartbeat requests will carry the duration since this epoch, and the
    /// duration acts like an "invariant point" for region's keep alive lease.
    epoch: Instant,

    countdown_task_handler_ext: Option<CountdownTaskHandlerExtRef>,
}

impl RegionAliveKeeper {
    /// Returns an empty [RegionAliveKeeper].
    pub fn new(
        region_server: RegionServer,
        countdown_task_handler_ext: Option<CountdownTaskHandlerExtRef>,
        heartbeat_interval: Duration,
    ) -> Self {
        Self {
            region_server,
            tasks: Arc::new(Mutex::new(HashMap::new())),
            heartbeat_interval_millis: Arc::new(AtomicU64::new(
                heartbeat_interval.as_millis() as u64
            )),
            started: Arc::new(AtomicBool::new(false)),
            epoch: Instant::now(),
            countdown_task_handler_ext,
        }
    }

    /// Returns the heartbeat interval negotiated with Metasrv.
    pub(crate) fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(self.heartbeat_interval_millis.load(Ordering::Relaxed))
    }

    /// Update the heartbeat interval with the value received from Metasrv.
    pub fn update_heartbeat_interval(&self, heartbeat_interval_millis: u64) {
        self.heartbeat_interval_millis
            .store(heartbeat_interval_millis, Ordering::Relaxed);
    }

    async fn find_handle(&self, region_id: RegionId) -> Option<Arc<CountdownTaskHandle>> {
        self.tasks.lock().await.get(&region_id).cloned()
    }

    /// Add the countdown task for a specific region.
    /// It will be ignored if the task exists.
    pub async fn register_region(&self, region_id: RegionId) {
        let handle = Arc::new(CountdownTaskHandle::new(
            self.region_server.clone(),
            self.countdown_task_handler_ext.clone(),
            region_id,
        ));

        let should_start = {
            let mut handles = self.tasks.lock().await;

            // Check if already exists, return early if so
            if handles.contains_key(&region_id) {
                return;
            }

            // Insert new handle
            handles.insert(region_id, handle.clone());

            // Return whether we should start (check state inside lock)
            self.started.load(Ordering::Relaxed)
        };

        if should_start {
            handle
                .start(self.heartbeat_interval_millis.load(Ordering::Relaxed))
                .await;
            info!("Region alive countdown for region {region_id} is started!");
        } else {
            info!(
                "Region alive countdown for region {region_id} is registered but not started yet!"
            );
        }
    }

    /// Removes the countdown task for a specific region.
    pub async fn deregister_region(&self, region_id: RegionId) {
        if self.tasks.lock().await.remove(&region_id).is_some() {
            info!("Deregister alive countdown for region {region_id}")
        }
    }

    /// Renews the lease of regions to `deadline`, granted for a heartbeat sent at `sent_at`.
    async fn renew_region_leases(
        &self,
        regions: &[PbGrantedRegion],
        sent_at: Instant,
        deadline: Instant,
    ) {
        for region in regions {
            let region = GrantedRegion::from(region.clone());
            let region_id = region.region_id;
            if let Some(handle) = self.find_handle(region_id).await {
                handle
                    .reset_deadline(ResetLease {
                        role: region.region_role,
                        sent_at,
                        deadline,
                        candidate_lease_id: region.candidate_lease_id,
                        extensions: region.extensions,
                    })
                    .await;
            } else {
                warn!(
                    "Trying to renew the lease for region {region_id}, the keeper handler is not found!"
                );
                // Else the region alive keeper might be triggered by lagging messages, we can safely ignore it.
            }
        }
    }

    async fn close_staled_region(&self, region_id: RegionId) {
        info!("Closing staled region: {region_id}");
        let request = RegionRequest::Close(RegionCloseRequest::default());
        if let Err(e) = self.region_server.handle_request(region_id, request).await
            && e.status_code() != StatusCode::RegionNotFound
        {
            let _ = self
                .region_server
                .set_region_role(region_id, RegionRole::Follower);
            error!(e; "Failed to close staled region {}, convert region to follower.", region_id);
        }
    }

    /// Closes staled regions.
    async fn close_staled_regions(&self, regions: &[u64]) {
        for region_id in regions {
            self.close_staled_region(RegionId::from_u64(*region_id))
                .await;
        }
    }

    #[cfg(test)]
    async fn deadline(&self, region_id: RegionId) -> Option<Instant> {
        let mut deadline = None;
        if let Some(handle) = self.find_handle(region_id).await {
            let (s, r) = oneshot::channel();
            if handle.tx.send(CountdownCommand::Deadline(s)).await.is_ok() {
                deadline = r.await.ok()
            }
        }
        deadline
    }

    pub async fn start(
        self: &Arc<Self>,
        event_receiver: Option<RegionServerEventReceiver>,
    ) -> Result<()> {
        self.started.store(true, Ordering::Relaxed);

        if let Some(mut event_receiver) = event_receiver {
            let keeper = self.clone();
            // Initializers region alive keeper.
            // It makes sure all opened regions are registered to `RegionAliveKeeper.`
            loop {
                match event_receiver.0.try_recv() {
                    Ok(RegionServerEvent::Registered(region_id)) => {
                        keeper.register_region(region_id).await;
                    }
                    Ok(RegionServerEvent::Deregistered(region_id)) => {
                        keeper.deregister_region(region_id).await;
                    }
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        return error::UnexpectedSnafu {
                            violated: "RegionServerEventSender closed",
                        }
                        .fail();
                    }
                    Err(mpsc::error::TryRecvError::Empty) => {
                        break;
                    }
                }
            }
            let running = self.started.clone();

            // Watches changes
            common_runtime::spawn_global(async move {
                loop {
                    if !running.load(Ordering::Relaxed) {
                        info!("RegionAliveKeeper stopped! Quits the watch loop!");
                        break;
                    }

                    match event_receiver.0.recv().await {
                        Some(RegionServerEvent::Registered(region_id)) => {
                            keeper.register_region(region_id).await;
                        }
                        Some(RegionServerEvent::Deregistered(region_id)) => {
                            keeper.deregister_region(region_id).await;
                        }
                        None => {
                            info!("RegionServerEventSender closed! Quits the watch loop!");
                            break;
                        }
                    }
                }
            });
        }

        let tasks = self.tasks.lock().await;
        let interval = self.heartbeat_interval_millis.load(Ordering::Relaxed);
        for task in tasks.values() {
            task.start(interval).await;
        }

        info!(
            "RegionAliveKeeper is started with region {:?}",
            tasks.keys().map(|x| x.to_string()).collect::<Vec<_>>(),
        );

        Ok(())
    }

    pub fn epoch(&self) -> Instant {
        self.epoch
    }
}

#[async_trait]
impl HeartbeatResponseHandler for RegionAliveKeeper {
    fn is_acceptable(&self, ctx: &HeartbeatResponseHandlerContext) -> bool {
        ctx.response.region_lease.is_some()
    }

    async fn handle(
        &self,
        ctx: &mut HeartbeatResponseHandlerContext,
    ) -> common_meta::error::Result<HandleControl> {
        let region_lease = ctx
            .response
            .region_lease
            .as_ref()
            .context(InvalidProtoMsgSnafu {
                err_msg: "'region_lease' is missing in heartbeat response",
            })?;
        let start_instant = self.epoch + Duration::from_millis(region_lease.duration_since_epoch);
        let deadline = start_instant + Duration::from_secs(region_lease.lease_seconds);

        if let Some(mito) = self.region_server.mito_engine() {
            mito.renew_node_lease(deadline.into_std());
        }
        self.renew_region_leases(&region_lease.regions, start_instant, deadline)
            .await;
        self.close_staled_regions(&region_lease.closeable_region_ids)
            .await;

        Ok(HandleControl::Continue)
    }
}

#[derive(Debug)]
enum CountdownCommand {
    /// Start this countdown task. The first deadline will be set to
    /// 4 * `heartbeat_interval_millis`
    Start(u64),
    /// Reset countdown deadline to the given instance.
    Reset(ResetLease),
    /// Returns the current deadline of the countdown task.
    #[cfg(test)]
    Deadline(oneshot::Sender<Instant>),
}

/// A region lease received in a heartbeat response.
#[derive(Debug)]
struct ResetLease {
    role: RegionRole,
    /// When the heartbeat was sent.
    sent_at: Instant,
    deadline: Instant,
    candidate_lease_id: Option<u64>,
    extensions: HashMap<String, Vec<u8>>,
}

pub type CountdownTaskHandlerExtRef = Arc<dyn CountdownTaskHandlerExt>;

/// Extension trait for [CountdownTaskHandlerExt] to reset deadline of a region.
#[async_trait]
pub trait CountdownTaskHandlerExt: Send + Sync {
    async fn reset_deadline(
        &self,
        region_server: &RegionServer,
        region_id: RegionId,
        role: RegionRole,
        deadline: Instant,
        extensions: HashMap<String, Vec<u8>>,
    );
}

struct CountdownTaskHandle {
    tx: mpsc::Sender<CountdownCommand>,
    handler: JoinHandle<()>,
    region_id: RegionId,
}

impl CountdownTaskHandle {
    /// Creates a new [CountdownTaskHandle] and starts the countdown task.
    fn new(
        region_server: RegionServer,
        handler_ext: Option<CountdownTaskHandlerExtRef>,
        region_id: RegionId,
    ) -> Self {
        let (tx, rx) = mpsc::channel(1024);

        let mut countdown_task = CountdownTask {
            region_server,
            handler_ext,
            region_id,
            rx,
        };
        let handler = common_runtime::spawn_hb(async move {
            countdown_task.run().await;
        });

        Self {
            tx,
            handler,
            region_id,
        }
    }

    /// Starts the [CountdownTask],
    /// it will be ignored if the task started.
    async fn start(&self, heartbeat_interval_millis: u64) {
        if let Err(e) = self
            .tx
            .send(CountdownCommand::Start(heartbeat_interval_millis))
            .await
        {
            warn!(
                "Failed to start region alive keeper countdown: {e}. \
                Maybe the task is stopped due to region been closed."
            );
        }
    }

    #[cfg(test)]
    async fn deadline(&self) -> Option<Instant> {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(CountdownCommand::Deadline(tx)).await.is_ok() {
            return rx.await.ok();
        }
        None
    }

    async fn reset_deadline(&self, lease: ResetLease) {
        if let Err(e) = self.tx.send(CountdownCommand::Reset(lease)).await {
            warn!(
                "Failed to reset region alive keeper deadline: {e}. \
                Maybe the task is stopped due to region been closed."
            );
        }
    }
}

impl Drop for CountdownTaskHandle {
    fn drop(&mut self) {
        debug!(
            "Aborting region alive countdown task for region {}",
            self.region_id
        );
        self.handler.abort();
    }
}

struct CountdownTask {
    region_server: RegionServer,
    region_id: RegionId,
    handler_ext: Option<CountdownTaskHandlerExtRef>,
    rx: mpsc::Receiver<CountdownCommand>,
}

impl CountdownTask {
    async fn run(&mut self) {
        // 30 years. See `Instant::far_future`.
        let far_future = Instant::now() + Duration::from_secs(86400 * 365 * 30);

        // Make sure the alive countdown is not gonna happen before heartbeat task is started (the
        // "start countdown" command will be sent from heartbeat task).
        let countdown = tokio::time::sleep_until(far_future);
        tokio::pin!(countdown);
        let region_id = self.region_id;

        let mut started = false;
        loop {
            tokio::select! {
                command = self.rx.recv() => {
                    match command {
                        Some(CountdownCommand::Start(heartbeat_interval_millis)) => {
                            if !started {
                                // Set first deadline in 4 heartbeats (roughly after 12 seconds from now if heartbeat
                                // interval is set to default 3 seconds), to make Datanode and Metasrv more tolerable to
                                // network or other jitters during startup.
                                let first_deadline = Instant::now() + Duration::from_millis(heartbeat_interval_millis) * 4;
                                countdown.set(tokio::time::sleep_until(first_deadline));
                                started = true;
                            }
                        },
                        Some(CountdownCommand::Reset(ResetLease { role, sent_at, deadline, candidate_lease_id, extensions })) => {
                            let prev_role_leader = self.region_server.is_region_leader(self.region_id).unwrap_or(false);
                            let applied = match self.region_server.set_region_role_with_lease(self.region_id, role, sent_at.into_std(), deadline.into_std(), candidate_lease_id) {
                                Ok(applied) => applied,
                                Err(err) => {
                                    if err.status_code() == StatusCode::RegionNotFound {
                                        // Table metadata in metasrv is deleted after its regions are dropped.
                                        // The datanode may still receive lease renewal responses that depend on the metadata
                                        // during the short period before it is removed.
                                        warn!(err; "Failed to set region role to {role} for region {region_id}");
                                    } else {
                                        error!(err; "Failed to set region role to {role} for region {region_id}");
                                    }
                                    false
                                }
                            };

                            // Finalize leadership if the grant was applied: persist backfilled metadata.
                            // This only saves metadata: a staging entry that finished since the grant
                            // must not be ended here.
                            if applied && !prev_role_leader && role == RegionRole::Leader
                                && let Err(err) = self
                                    .region_server
                                    .persist_backfilled_metadata(self.region_id)
                                    .await
                            {
                                error!(err; "Failed to persist backfilled metadata for region {region_id}");
                            }

                            if let Some(ext_handler) = self.handler_ext.as_ref() {
                                ext_handler.reset_deadline(
                                    &self.region_server,
                                    self.region_id,
                                    role,
                                    deadline,
                                    extensions,
                                ).await;
                            }
                            trace!(
                                "Reset deadline of region {region_id} to approximately {} seconds later.",
                                (deadline - Instant::now()).as_secs_f32(),
                            );
                            countdown.set(tokio::time::sleep_until(deadline));
                        },
                        None => {
                            info!(
                                "The handle of countdown task for region {region_id}\
                                is dropped, RegionAliveKeeper out."
                            );
                            break;
                        },
                        #[cfg(test)]
                        Some(CountdownCommand::Deadline(tx)) => {
                            let _ = tx.send(countdown.deadline());
                        }
                    }
                }
                () = &mut countdown => {
                    warn!("The region {region_id} lease is expired, convert region to follower.");
                    if let Err(err) = self.region_server.set_region_role(self.region_id, RegionRole::Follower) {
                        error!(err; "Failed to set region role to follower for region {region_id}");
                    }
                    // resets the countdown.
                    let far_future = Instant::now() + Duration::from_secs(86400 * 365 * 30);
                    countdown.as_mut().reset(far_future);
                }
            }
        }
    }
}

#[cfg(test)]
mod test {
    use api::v1::Rows;
    use api::v1::meta::{HeartbeatResponse, RegionLease};
    use common_meta::heartbeat::mailbox::HeartbeatMailbox;
    use mito2::config::MitoConfig;
    use mito2::engine::MITO_ENGINE_NAME;
    use mito2::test_util::{CreateRequestBuilder, TestEnv, build_rows, rows_schema};
    use store_api::region_engine::{RegionEngine, SettableRegionRoleState};
    use store_api::region_request::{
        EnterStagingRequest, RegionPutRequest, StagingPartitionDirective,
    };

    use super::*;
    use crate::tests::{MockRegionEngine, mock_region_server};

    /// Handles a heartbeat response that grants `regions` for a heartbeat sent now.
    async fn handle_lease_response(
        alive_keeper: &RegionAliveKeeper,
        regions: Vec<PbGrantedRegion>,
    ) {
        let sent_at = alive_keeper.epoch().elapsed();
        handle_lease_response_sent_at(alive_keeper, sent_at, regions).await;
    }

    /// Handles a heartbeat response that grants `regions` for a heartbeat sent at `sent_at`
    /// after the epoch.
    async fn handle_lease_response_sent_at(
        alive_keeper: &RegionAliveKeeper,
        sent_at: Duration,
        regions: Vec<PbGrantedRegion>,
    ) {
        let (tx, _rx) = mpsc::channel(1);
        let response = HeartbeatResponse {
            region_lease: Some(RegionLease {
                regions,
                duration_since_epoch: sent_at.as_millis() as u64,
                // The countdown of a granted region does not expire during the test.
                lease_seconds: 86400,
                closeable_region_ids: vec![],
            }),
            ..Default::default()
        };
        let mut ctx =
            HeartbeatResponseHandlerContext::new(Arc::new(HeartbeatMailbox::new(tx)), response);
        alive_keeper.handle(&mut ctx).await.unwrap();
    }

    /// Grants Leader to a follower whose engine reports `mock_role`, and returns how many times
    /// the datanode finalized the promotion.
    async fn finalizations_after_leader_grant(mock_role: Option<RegionRole>) -> usize {
        let region_server = mock_region_server();
        let (engine, _) = MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |engine| {
            engine.mock_role = Some(mock_role);
        });
        let region_id = RegionId::new(1024, 1);
        region_server.register_test_region(region_id, engine.clone());
        let alive_keeper =
            RegionAliveKeeper::new(region_server.clone(), None, Duration::from_millis(100));
        alive_keeper.register_region(region_id).await;
        let grant = PbGrantedRegion {
            region_id: region_id.as_u64(),
            role: api::v1::meta::RegionRole::Leader.into(),
            candidate_lease_id: 0,
            ownership: None,
            extensions: HashMap::new(),
        };
        handle_lease_response(&alive_keeper, vec![grant]).await;
        // The countdown task has handled the grant once it answers.
        alive_keeper.deadline(region_id).await.unwrap();
        engine.persisted_backfills.load(Ordering::Relaxed)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn only_applied_leader_grant_finalizes_leadership() {
        common_telemetry::init_default_ut_logging();
        // The engine ignores the grant and the region stays a follower.
        assert_eq!(
            0,
            finalizations_after_leader_grant(Some(RegionRole::Follower)).await
        );
        // The engine applies the grant to a region that was not a leader.
        assert_eq!(1, finalizations_after_leader_grant(None).await);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn lease_response_passes_candidate_lease_id_to_engine() {
        common_telemetry::init_default_ut_logging();
        let region_server = mock_region_server();
        let (engine, _) = MockRegionEngine::new(MITO_ENGINE_NAME);
        let region_id = RegionId::new(1024, 1);
        region_server.register_test_region(region_id, engine.clone());
        let alive_keeper =
            RegionAliveKeeper::new(region_server.clone(), None, Duration::from_millis(100));
        alive_keeper.register_region(region_id).await;
        let grant = PbGrantedRegion {
            region_id: region_id.as_u64(),
            role: api::v1::meta::RegionRole::Follower.into(),
            candidate_lease_id: 7,
            ownership: None,
            extensions: HashMap::new(),
        };
        handle_lease_response(&alive_keeper, vec![grant]).await;
        // The countdown task has handled the grant once it answers.
        alive_keeper.deadline(region_id).await.unwrap();
        assert_eq!(*engine.candidate_lease_ids.lock().unwrap(), vec![Some(7)]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn lease_responses_let_regions_write() {
        common_telemetry::init_default_ut_logging();
        let mut region_server = mock_region_server();
        let mut engine_env = TestEnv::with_prefix("region-alive-keeper-write-lease").await;
        let engine = engine_env.create_engine(MitoConfig::default()).await;
        engine.require_write_lease();
        // The clock of the lease checks stands still, so only the lease propagation matters.
        engine.freeze_lease_clock(std::time::Instant::now());
        region_server.register_engine(Arc::new(engine));
        let alive_keeper =
            RegionAliveKeeper::new(region_server.clone(), None, Duration::from_millis(100));
        let create = |region_id| {
            let request = RegionRequest::Create(CreateRequestBuilder::new().build());
            region_server.handle_request(region_id, request)
        };
        let schema = rows_schema(&CreateRequestBuilder::new().build());
        let put = |region_id| {
            let rows = Rows {
                schema: schema.clone(),
                rows: build_rows(0, 1),
            };
            let request = RegionRequest::Put(RegionPutRequest {
                rows,
                hint: None,
                partition_expr_version: None,
                skip_wal: false,
            });
            region_server.handle_request(region_id, request)
        };

        // Created before any heartbeat response, the region has no lease.
        let region_id = RegionId::new(1024, 1);
        create(region_id).await.unwrap();
        assert!(put(region_id).await.unwrap_err().is_retryable());

        // A response renews the lease of the node, under which regions created later write.
        handle_lease_response(&alive_keeper, vec![]).await;
        let created_region_id = RegionId::new(1024, 2);
        create(created_region_id).await.unwrap();
        put(created_region_id).await.unwrap();

        // A Leader grant renews the lease of the region.
        alive_keeper.register_region(region_id).await;
        let grant = PbGrantedRegion {
            region_id: region_id.as_u64(),
            role: api::v1::meta::RegionRole::Leader.into(),
            candidate_lease_id: 0,
            ownership: None,
            extensions: HashMap::new(),
        };
        handle_lease_response(&alive_keeper, vec![grant.clone()]).await;
        // The countdown task has applied the grant once it answers.
        alive_keeper.deadline(region_id).await.unwrap();
        put(region_id).await.unwrap();

        // A grant for a heartbeat sent before a downgrade does not make the region a leader again.
        let sent_before = alive_keeper.epoch().elapsed();
        region_server
            .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
            .await
            .unwrap();
        handle_lease_response_sent_at(&alive_keeper, sent_before, vec![grant.clone()]).await;
        alive_keeper.deadline(region_id).await.unwrap();
        assert_eq!(region_server.is_region_leader(region_id), Some(false));

        // Send times have millisecond precision, so the next heartbeat is sent after the downgrade.
        tokio::time::sleep(Duration::from_millis(2)).await;
        handle_lease_response(&alive_keeper, vec![grant]).await;
        alive_keeper.deadline(region_id).await.unwrap();
        put(region_id).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn region_alive_keeper() {
        common_telemetry::init_default_ut_logging();
        let mut region_server = mock_region_server();
        let mut engine_env = TestEnv::with_prefix("region-alive-keeper").await;
        let engine = engine_env.create_engine(MitoConfig::default()).await;
        let engine = Arc::new(engine);
        region_server.register_engine(engine.clone());

        let alive_keeper = Arc::new(RegionAliveKeeper::new(
            region_server.clone(),
            None,
            Duration::from_millis(100),
        ));

        let region_id = RegionId::new(1024, 1);
        let builder = CreateRequestBuilder::new();
        region_server
            .handle_request(region_id, RegionRequest::Create(builder.build()))
            .await
            .unwrap();
        region_server
            .set_region_role(region_id, RegionRole::Leader)
            .unwrap();

        // Register a region before starting.
        alive_keeper.register_region(region_id).await;
        assert!(alive_keeper.find_handle(region_id).await.is_some());

        info!("Start the keeper");
        alive_keeper.start(None).await.unwrap();

        // The started alive keeper should assign deadline to this region.
        let deadline = alive_keeper.deadline(region_id).await.unwrap();
        assert!(deadline >= Instant::now());
        assert_eq!(engine.role(region_id).unwrap(), RegionRole::Leader);

        info!("Wait for lease expired");
        // Sleep to wait lease expired.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(alive_keeper.find_handle(region_id).await.is_some());
        assert_eq!(engine.role(region_id).unwrap(), RegionRole::Follower);

        info!("Renew the region lease");
        // Renew lease then sleep.
        alive_keeper
            .renew_region_leases(
                &[PbGrantedRegion {
                    region_id: region_id.as_u64(),
                    role: api::v1::meta::RegionRole::Leader.into(),
                    candidate_lease_id: 0,
                    ownership: None,
                    extensions: HashMap::new(),
                }],
                Instant::now(),
                Instant::now() + Duration::from_millis(200),
            )
            .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(alive_keeper.find_handle(region_id).await.is_some());
        let deadline = alive_keeper.deadline(region_id).await.unwrap();
        assert!(deadline >= Instant::now());
        assert_eq!(engine.role(region_id).unwrap(), RegionRole::Leader);

        info!("Wait for lease expired");
        // Sleep to wait lease expired.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(alive_keeper.find_handle(region_id).await.is_some());
        assert_eq!(engine.role(region_id).unwrap(), RegionRole::Follower);

        let deadline = alive_keeper.deadline(region_id).await.unwrap();
        assert!(deadline > Instant::now() + Duration::from_secs(86400 * 365 * 29));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn countdown_task() {
        let region_server = mock_region_server();

        let countdown_handle =
            CountdownTaskHandle::new(region_server, None, RegionId::new(9999, 2));

        // If countdown task is not started, its deadline is set to far future.
        assert!(
            countdown_handle.deadline().await.unwrap()
                > Instant::now() + Duration::from_secs(86400 * 365 * 29)
        );

        // The first deadline should be set to 4 * heartbeat_interval_millis.
        // We assert it to be greater than 3 * heartbeat_interval_millis to avoid flaky test.
        let heartbeat_interval_millis = 100;
        countdown_handle.start(heartbeat_interval_millis).await;
        assert!(
            countdown_handle.deadline().await.unwrap()
                > Instant::now() + Duration::from_millis(heartbeat_interval_millis * 3)
        );
        tokio::time::sleep(Duration::from_millis(heartbeat_interval_millis * 5)).await;

        // No effect.
        countdown_handle.start(heartbeat_interval_millis).await;
        assert!(
            countdown_handle.deadline().await.unwrap()
                > Instant::now() + Duration::from_secs(86400 * 365 * 29)
        );

        // Reset deadline.
        countdown_handle
            .reset_deadline(ResetLease {
                role: RegionRole::Leader,
                sent_at: Instant::now(),
                deadline: Instant::now() + Duration::from_millis(heartbeat_interval_millis * 5),
                candidate_lease_id: None,
                extensions: HashMap::new(),
            })
            .await;
        assert!(
            countdown_handle.deadline().await.unwrap()
                > Instant::now() + Duration::from_millis(heartbeat_interval_millis * 4)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn renew_staging_leader_keeps_region_in_staging() {
        let mut region_server = mock_region_server();
        let mut engine_env = TestEnv::with_prefix("region-alive-keeper-staging").await;
        let engine = engine_env.create_engine(MitoConfig::default()).await;
        let engine = Arc::new(engine);
        region_server.register_engine(engine.clone());

        let alive_keeper = Arc::new(RegionAliveKeeper::new(
            region_server.clone(),
            None,
            Duration::from_millis(100),
        ));

        let region_id = RegionId::new(1024, 2);
        region_server
            .handle_request(
                region_id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
        region_server
            .handle_request(
                region_id,
                RegionRequest::EnterStaging(EnterStagingRequest {
                    partition_directive: StagingPartitionDirective::RejectAllWrites,
                }),
            )
            .await
            .unwrap();

        alive_keeper.register_region(region_id).await;
        alive_keeper
            .renew_region_leases(
                &[PbGrantedRegion {
                    region_id: region_id.as_u64(),
                    role: api::v1::meta::RegionRole::StagingLeader.into(),
                    candidate_lease_id: 0,
                    ownership: None,
                    extensions: HashMap::new(),
                }],
                Instant::now(),
                Instant::now() + Duration::from_millis(3000),
            )
            .await;

        assert_eq!(engine.role(region_id).unwrap(), RegionRole::StagingLeader);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn renew_staging_leader_exit_into_leader() {
        common_telemetry::init_default_ut_logging();
        let mut region_server = mock_region_server();
        let mut engine_env = TestEnv::with_prefix("region-alive-keeper-staging-exit").await;
        let engine = engine_env.create_engine(MitoConfig::default()).await;
        let engine = Arc::new(engine);
        region_server.register_engine(engine.clone());

        let alive_keeper = Arc::new(RegionAliveKeeper::new(
            region_server.clone(),
            None,
            Duration::from_millis(100),
        ));

        let region_id = RegionId::new(1024, 2);
        region_server
            .handle_request(
                region_id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
        region_server
            .handle_request(
                region_id,
                RegionRequest::EnterStaging(EnterStagingRequest {
                    partition_directive: StagingPartitionDirective::RejectAllWrites,
                }),
            )
            .await
            .unwrap();

        alive_keeper.register_region(region_id).await;
        alive_keeper
            .renew_region_leases(
                &[PbGrantedRegion {
                    region_id: region_id.as_u64(),
                    role: api::v1::meta::RegionRole::Leader.into(),
                    candidate_lease_id: 0,
                    ownership: None,
                    extensions: HashMap::new(),
                }],
                Instant::now(),
                Instant::now() + Duration::from_millis(3000),
            )
            .await;

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(engine.role(region_id).unwrap(), RegionRole::Leader);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn renew_staging_leader_does_not_promote_normal_leader_into_staging() {
        let mut region_server = mock_region_server();
        let mut engine_env = TestEnv::with_prefix("region-alive-keeper-non-staging").await;
        let engine = engine_env.create_engine(MitoConfig::default()).await;
        let engine = Arc::new(engine);
        region_server.register_engine(engine.clone());

        let alive_keeper = Arc::new(RegionAliveKeeper::new(
            region_server.clone(),
            None,
            Duration::from_millis(100),
        ));

        let region_id = RegionId::new(1024, 4);
        region_server
            .handle_request(
                region_id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
        region_server
            .set_region_role(region_id, RegionRole::Leader)
            .unwrap();

        alive_keeper.register_region(region_id).await;
        alive_keeper
            .renew_region_leases(
                &[PbGrantedRegion {
                    region_id: region_id.as_u64(),
                    role: api::v1::meta::RegionRole::StagingLeader.into(),
                    candidate_lease_id: 0,
                    ownership: None,
                    extensions: HashMap::new(),
                }],
                Instant::now(),
                Instant::now() + Duration::from_millis(3000),
            )
            .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(engine.role(region_id).unwrap(), RegionRole::Leader);
    }
}
