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

//! impl `FlowNode` trait for FlowNodeManager so standalone can call them
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use api::v1::flow::{
    AdminFlow, CreateRequest, DirtyWindowRequests, DropRequest, FlowRequest, FlowResponse,
    FlushFlow, flow_request,
};
use api::v1::region::InsertRequests;
use catalog::CatalogManager;
use common_base::Plugins;
use common_error::ext::BoxedError;
use common_meta::ddl::create_flow::{
    FlowType, INTERNAL_EVAL_SCHEDULE_KEY, effective_eval_schedule_from_flow_info,
};
use common_meta::error::Result as MetaResult;
use common_meta::key::flow::FlowMetadataManager;
use common_meta::key::flow::flow_info::FlowScheduleConfig;
use common_meta::key::flow::flow_state::FlowStat;
use common_runtime::JoinHandle;
use common_telemetry::{error, info, warn};
use futures::TryStreamExt;
use itertools::Itertools;
use operator::utils::try_to_session_query_context;
use session::context::QueryContextBuilder;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::storage::{RegionId, TableId};
use tokio::sync::{Mutex, RwLock};

use crate::adapter::{CreateFlowArgs, StreamingEngine};
use crate::batching_mode::engine::BatchingEngine;
use crate::engine::{FlowEngine, FlowStatProvider};
use crate::error::{
    CreateFlowSnafu, ExternalSnafu, FlowNotFoundSnafu, FlowNotRecoveredSnafu,
    IllegalCheckTaskStateSnafu, InternalSnafu, InvalidQuerySnafu, JoinTaskSnafu, ListFlowsSnafu,
    NoAvailableFrontendSnafu, SyncCheckTaskSnafu, UnsupportedSnafu,
};
use crate::flow_admin::{AdminArg, FlowAdminRegistryRef, FlowAdminRequest};
use crate::metrics::{METRIC_FLOW_ROWS, METRIC_FLOW_TASK_COUNT};
use crate::utils::StateReportHandler;
use crate::{Error, FlowId};

/// Ref to [`FlowDualEngine`]
pub type FlowDualEngineRef = Arc<FlowDualEngine>;

/// Extension key every flow-admin call answers with: the result of whichever
/// function ran, read back by the admin function that routed the call.
const FLOW_ADMIN_RESULT_KEY: &str = "flow_admin_result";

/// Manage both streaming and batching mode engine
///
/// including create/drop/flush flow
/// and redirect insert requests to the appropriate engine
pub struct FlowDualEngine {
    streaming_engine: Arc<StreamingEngine>,
    batching_engine: Arc<BatchingEngine>,
    /// receive a oneshot sender to send state report
    state_report_handler: RwLock<Option<StateReportHandler>>,
    /// helper struct for faster query flow by table id or vice versa
    src_table2flow: RwLock<SrcTableToFlow>,
    flow_metadata_manager: Arc<FlowMetadataManager>,
    catalog_manager: Arc<dyn CatalogManager>,
    check_task: tokio::sync::Mutex<Option<ConsistentCheckTask>>,
    plugins: Plugins,
    done_recovering: AtomicBool,
}

impl FlowDualEngine {
    pub fn new(
        streaming_engine: Arc<StreamingEngine>,
        batching_engine: Arc<BatchingEngine>,
        flow_metadata_manager: Arc<FlowMetadataManager>,
        catalog_manager: Arc<dyn CatalogManager>,
        plugins: Plugins,
    ) -> Self {
        Self {
            streaming_engine,
            batching_engine,
            state_report_handler: Default::default(),
            src_table2flow: RwLock::new(SrcTableToFlow::default()),
            flow_metadata_manager,
            catalog_manager,
            check_task: Mutex::new(None),
            plugins,
            done_recovering: AtomicBool::new(false),
        }
    }

    /// Set `done_recovering` to true
    /// indicate that we are ready to handle requests
    pub fn set_done_recovering(&self) {
        info!("FlowDualEngine done recovering");
        self.done_recovering
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Check if `done_recovering` is true
    pub fn is_recover_done(&self) -> bool {
        self.done_recovering
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// wait for recovering to be done, this will only happen when flownode just started
    async fn wait_for_all_flow_recover(&self, waiting_req_cnt: usize) -> Result<(), Error> {
        if self.is_recover_done() {
            return Ok(());
        }

        warn!(
            "FlowDualEngine is not done recovering, {} request waiting for recovery",
            waiting_req_cnt
        );
        // wait 3 seconds, check every 1 second
        // TODO(discord9): make this configurable
        let mut retry = 0;
        let max_retry = 3;
        while retry < max_retry && !self.is_recover_done() {
            warn!(
                "FlowDualEngine is not done recovering, retry {} in 1s",
                retry
            );
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            retry += 1;
        }
        if retry == max_retry {
            return FlowNotRecoveredSnafu.fail();
        } else {
            info!("FlowDualEngine is done recovering");
        }
        // TODO(discord9): also put to centralized logging for flow once it implemented
        Ok(())
    }

    pub fn plugins(&self) -> &Plugins {
        &self.plugins
    }

    /// Determine if the engine is in distributed mode
    pub fn is_distributed(&self) -> bool {
        self.streaming_engine.node_id.is_some()
    }

    pub fn streaming_engine(&self) -> Arc<StreamingEngine> {
        self.streaming_engine.clone()
    }

    pub fn batching_engine(&self) -> Arc<BatchingEngine> {
        self.batching_engine.clone()
    }

    pub async fn set_state_report_handler(&self, handler: StateReportHandler) {
        *self.state_report_handler.write().await = Some(handler);
    }

    pub async fn gen_state_report(&self) -> FlowStat {
        self.batching_engine.flow_stat().await
    }

    /// Start state report task, which receives a sender from heartbeat task and sends report back.
    ///
    /// if heartbeat task is shutdown, this future exits too.
    pub async fn start_state_report_task(self: Arc<Self>) -> Option<JoinHandle<()>> {
        let state_report_handler = self.state_report_handler.write().await.take();
        if let Some(mut handler) = state_report_handler {
            let zelf = self.clone();
            let handler = common_runtime::spawn_global(async move {
                while let Some(ret_handler) = handler.recv().await {
                    let state_report = zelf.gen_state_report().await;
                    ret_handler.send(state_report).unwrap_or_else(|err| {
                        common_telemetry::error!(err; "Send state report error");
                    });
                }
            });
            Some(handler)
        } else {
            None
        }
    }

    /// In distributed mode, scan periodically(1s) until all advertised frontends
    /// accept unauthenticated queries, or timeout. In standalone mode, return
    /// immediately.
    async fn wait_for_available_frontend(&self, timeout: std::time::Duration) -> Result<(), Error> {
        if !self.is_distributed() {
            return Ok(());
        }
        let frontend_client = self.batching_engine().frontend_client.clone();
        let sleep_duration = std::time::Duration::from_millis(1_000);
        let now = std::time::Instant::now();
        loop {
            let frontend_list = frontend_client.scan_for_frontend().await?;
            if !frontend_list.is_empty() {
                let fe_list = frontend_list
                    .iter()
                    .map(|peer| &peer.addr)
                    .collect::<Vec<_>>();
                let probe_failures = frontend_client
                    .check_all_frontends_without_auth(&frontend_list)
                    .await?;
                if probe_failures.is_empty() {
                    info!(
                        "Available frontend found and unauthenticated probe succeeded: {:?}",
                        fe_list
                    );
                    return Ok(());
                }
                warn!(
                    "Unauthenticated frontend probe failed, will retry. frontends={:?}, failures={:?}",
                    fe_list, probe_failures
                );
            }
            let elapsed = now.elapsed();
            tokio::time::sleep(sleep_duration).await;
            info!("Waiting for available frontend, elapsed={:?}", elapsed);
            if elapsed >= timeout {
                return NoAvailableFrontendSnafu {
                    timeout,
                    context: "No frontend accepted unauthenticated flownode probe",
                }
                .fail();
            }
        }
    }

    /// Try to sync with check task, this is only used in drop flow&flush flow, so a flow id is required
    ///
    /// the need to sync is to make sure flush flow actually get called
    async fn try_sync_with_check_task(
        &self,
        flow_id: FlowId,
        allow_drop: bool,
    ) -> Result<(), Error> {
        // this function rarely get called so adding some log is helpful
        info!("Try to sync with check task for flow {}", flow_id);
        let mut retry = 0;
        let max_retry = 10;
        // keep trying to trigger consistent check
        while retry < max_retry {
            let trigger_tx = self
                .check_task
                .lock()
                .await
                .as_ref()
                .map(|task| task.trigger_tx.clone());
            if let Some(trigger_tx) = trigger_tx {
                let (done_tx, done_rx) = tokio::sync::oneshot::channel();
                trigger_tx
                    .send((false, allow_drop, done_tx))
                    .await
                    .map_err(|_| {
                        IllegalCheckTaskStateSnafu {
                            reason: "Failed to send trigger signal",
                        }
                        .build()
                    })?;
                done_rx.await.map_err(|_| {
                    IllegalCheckTaskStateSnafu {
                        reason: "Failed to receive trigger signal",
                    }
                    .build()
                })?;
                break;
            }
            retry += 1;
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }

        if retry == max_retry {
            error!(
                "Can't sync with check task for flow {} with allow_drop={}",
                flow_id, allow_drop
            );
            return SyncCheckTaskSnafu {
                flow_id,
                allow_drop,
            }
            .fail();
        }
        info!("Successfully sync with check task for flow {}", flow_id);

        Ok(())
    }

    /// Spawn a task to consistently check if all flow tasks in metasrv is created on flownode,
    /// so on startup, this will create all missing flow tasks, and constantly check at a interval
    async fn check_flow_consistent(
        &self,
        allow_create: bool,
        allow_drop: bool,
    ) -> Result<(), Error> {
        // use nodeid to determine if this is standalone/distributed mode, and retrieve all flows in this node(in distributed mode)/or all flows(in standalone mode)
        let nodeid = self.streaming_engine.node_id;
        let should_exists: Vec<_> = if let Some(nodeid) = nodeid {
            // nodeid is available, so we only need to check flows on this node
            // which also means we are in distributed mode
            let to_be_recover = self
                .flow_metadata_manager
                .flownode_flow_manager()
                .flows(nodeid.into())
                .try_collect::<Vec<_>>()
                .await
                .context(ListFlowsSnafu {
                    id: Some(nodeid.into()),
                })?;
            to_be_recover.into_iter().map(|(id, _)| id).collect()
        } else {
            // nodeid is not available, so we need to check all flows
            // which also means we are in standalone mode
            let all_catalogs = self
                .catalog_manager
                .catalog_names()
                .await
                .map_err(BoxedError::new)
                .context(ExternalSnafu)?;
            let mut all_flow_ids = vec![];
            for catalog in all_catalogs {
                let flows = self
                    .flow_metadata_manager
                    .flow_name_manager()
                    .flow_names(&catalog)
                    .await
                    .try_collect::<Vec<_>>()
                    .await
                    .map_err(BoxedError::new)
                    .context(ExternalSnafu)?;

                all_flow_ids.extend(flows.into_iter().map(|(_, id)| id.flow_id()));
            }
            all_flow_ids
        };
        let should_exists = should_exists
            .into_iter()
            .map(|i| i as FlowId)
            .collect::<HashSet<_>>();
        let actual_exists = self.list_flows().await?.into_iter().collect::<HashSet<_>>();
        let to_be_created = should_exists
            .iter()
            .filter(|id| !actual_exists.contains(id))
            .collect::<Vec<_>>();
        let to_be_dropped = actual_exists
            .iter()
            .filter(|id| !should_exists.contains(id))
            .collect::<Vec<_>>();

        if !to_be_created.is_empty() {
            if allow_create {
                info!(
                    "Recovering {} flows: {:?}",
                    to_be_created.len(),
                    to_be_created
                );
                let mut errors = vec![];
                for flow_id in to_be_created.clone() {
                    let flow_id = *flow_id;
                    let info = self
                        .flow_metadata_manager
                        .flow_info_manager()
                        .get(flow_id as u32)
                        .await
                        .map_err(BoxedError::new)
                        .context(ExternalSnafu)?
                        .context(FlowNotFoundSnafu { id: flow_id })?;

                    let sink_table_name = [
                        info.sink_table_name().catalog_name.clone(),
                        info.sink_table_name().schema_name.clone(),
                        info.sink_table_name().table_name.clone(),
                    ];
                    let args = CreateFlowArgs {
                        flow_id,
                        sink_table_name,
                        source_table_ids: info.source_table_ids().to_vec(),
                        // because recover should only happen on restart the `create_if_not_exists` and `or_replace` can be arbitrary value(since flow doesn't exist)
                        // but for the sake of consistency and to make sure recover of flow actually happen, we set both to true
                        // (which is also fine since checks for not allow both to be true is on metasrv and we already pass that)
                        create_if_not_exists: true,
                        or_replace: true,
                        expire_after: info.expire_after(),
                        eval_interval: info.eval_interval(),
                        comment: Some(info.comment().clone()),
                        sql: info.raw_sql().clone(),
                        flow_options: {
                            let mut flow_options = info.options().clone();
                            if !info.allow_sink_create() {
                                flow_options.insert(
                                    common_meta::ddl::create_flow::INTERNAL_ALLOW_SINK_CREATE_KEY
                                        .to_string(),
                                    "false".to_string(),
                                );
                            }
                            flow_options
                        },
                        eval_schedule: effective_eval_schedule_from_flow_info(&info)
                            .map_err(BoxedError::new)
                            .context(ExternalSnafu)?,
                        query_ctx: info
                            .query_context()
                            .clone()
                            .map(|ctx| {
                                try_to_session_query_context(ctx)
                                    .map_err(BoxedError::new)
                                    .context(ExternalSnafu)
                            })
                            .transpose()?
                            // or use default QueryContext with catalog_name from info
                            // to keep compatibility with old version
                            .or_else(|| {
                                Some(
                                    QueryContextBuilder::default()
                                        .current_catalog(info.catalog_name().clone())
                                        .build(),
                                )
                            }),
                    };
                    if let Err(err) = self
                        .create_flow(args)
                        .await
                        .map_err(BoxedError::new)
                        .with_context(|_| CreateFlowSnafu {
                            sql: info.raw_sql().clone(),
                        })
                    {
                        errors.push((flow_id, err));
                    }
                }
                if errors.is_empty() {
                    info!("Recover flows successfully, flows: {:?}", to_be_created);
                }

                for (flow_id, err) in errors {
                    warn!("Failed to recreate flow {}, err={:#?}", flow_id, err);
                }
            } else {
                warn!(
                    "Flows do not exist in flownode for node {:?}, flow_ids={:?}",
                    nodeid, to_be_created
                );
            }
        }
        if !to_be_dropped.is_empty() {
            if allow_drop {
                info!("Dropping flows: {:?}", to_be_dropped);
                let mut errors = vec![];
                for flow_id in to_be_dropped {
                    let flow_id = *flow_id;
                    if let Err(err) = self.remove_flow_from_engines(flow_id).await {
                        errors.push((flow_id, err));
                    }
                }
                for (flow_id, err) in errors {
                    warn!("Failed to drop flow {}, err={:#?}", flow_id, err);
                }
            } else {
                warn!(
                    "Flows do not exist in metadata for node {:?}, flow_ids={:?}",
                    nodeid, to_be_dropped
                );
            }
        }
        Ok(())
    }

    // TODO(discord9): consider sync this with heartbeat(might become necessary in the future)
    pub async fn start_flow_consistent_check_task(self: &Arc<Self>) -> Result<(), Error> {
        let mut check_task = self.check_task.lock().await;
        ensure!(
            check_task.is_none(),
            IllegalCheckTaskStateSnafu {
                reason: "Flow consistent check task already exists",
            }
        );
        let task = ConsistentCheckTask::start_check_task(self).await?;
        *check_task = Some(task);
        Ok(())
    }

    pub async fn stop_flow_consistent_check_task(&self) -> Result<(), Error> {
        info!("Stopping flow consistent check task");
        let mut check_task = self.check_task.lock().await;

        ensure!(
            check_task.is_some(),
            IllegalCheckTaskStateSnafu {
                reason: "Flow consistent check task does not exist",
            }
        );

        check_task.take().unwrap().stop().await?;
        info!("Stopped flow consistent check task");
        Ok(())
    }

    /// Reconciles in-memory flow tasks from persisted metadata.
    pub async fn reconcile_flows_from_metadata(&self) -> Result<(), Error> {
        self.check_flow_consistent(true, true).await
    }

    async fn remove_flow_from_engines(&self, flow_id: FlowId) -> Result<(), Error> {
        let mut error = None;
        for result in [
            self.streaming_engine.remove_flow(flow_id).await,
            self.batching_engine.remove_flow(flow_id).await,
        ] {
            if let Err(err) = result
                && !matches!(&err, Error::FlowNotFound { .. })
                && error.is_none()
            {
                error = Some(err);
            }
        }
        self.src_table2flow.write().await.remove_flow(flow_id);
        match error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// TODO(discord9): also add a `exists` api using flow metadata manager's `exists` method
    async fn flow_exist_in_metadata(&self, flow_id: FlowId) -> Result<bool, Error> {
        self.flow_metadata_manager
            .flow_info_manager()
            .get(flow_id as u32)
            .await
            .map_err(BoxedError::new)
            .context(ExternalSnafu)
            .map(|info| info.is_some())
    }
}

struct ConsistentCheckTask {
    handle: JoinHandle<()>,
    shutdown_tx: tokio::sync::mpsc::Sender<()>,
    trigger_tx: tokio::sync::mpsc::Sender<(bool, bool, tokio::sync::oneshot::Sender<()>)>,
}

impl ConsistentCheckTask {
    async fn start_check_task(engine: &Arc<FlowDualEngine>) -> Result<Self, Error> {
        let engine = engine.clone();
        let min_refresh_duration = engine
            .batching_engine()
            .batch_opts
            .experimental_min_refresh_duration;
        let frontend_scan_timeout = engine
            .batching_engine()
            .batch_opts
            .experimental_frontend_scan_timeout;
        engine
            .wait_for_available_frontend(frontend_scan_timeout)
            .await?;
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (trigger_tx, mut trigger_rx) =
            tokio::sync::mpsc::channel::<(bool, bool, tokio::sync::oneshot::Sender<()>)>(10);
        let handle = common_runtime::spawn_global(async move {
            // Recover flows after the startup frontend probe succeeds.
            let mut recover_retry = 0;
            while let Err(err) = engine.check_flow_consistent(true, false).await {
                recover_retry += 1;
                error!(
                    "Failed to recover flows:\n {err:?}, retry {} in {}s",
                    recover_retry,
                    min_refresh_duration.as_secs()
                );
                tokio::time::sleep(min_refresh_duration).await;
            }

            engine.set_done_recovering();

            // then do check flows, with configurable allow_create and allow_drop
            let (mut allow_create, mut allow_drop) = (false, false);
            let mut ret_signal: Option<tokio::sync::oneshot::Sender<()>> = None;
            loop {
                if let Err(err) = engine.check_flow_consistent(allow_create, allow_drop).await {
                    error!(err; "Failed to check flow consistent");
                }
                if let Some(done) = ret_signal.take() {
                    let _ = done.send(());
                }
                tokio::select! {
                    _ = rx.recv() => break,
                    incoming = trigger_rx.recv() => if let Some(incoming) = incoming {
                        (allow_create, allow_drop) = (incoming.0, incoming.1);
                        ret_signal = Some(incoming.2);
                    },
                    _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => {
                        (allow_create, allow_drop) = (false, false);
                    },
                }
            }
        });
        Ok(ConsistentCheckTask {
            handle,
            shutdown_tx: tx,
            trigger_tx,
        })
    }

    async fn stop(self) -> Result<(), Error> {
        self.shutdown_tx.send(()).await.map_err(|_| {
            IllegalCheckTaskStateSnafu {
                reason: "Failed to send shutdown signal",
            }
            .build()
        })?;
        // abort so no need to wait
        self.handle.abort();
        Ok(())
    }
}

#[derive(Default)]
struct SrcTableToFlow {
    /// mapping of table ids to flow ids for streaming mode
    stream: HashMap<TableId, HashSet<FlowId>>,
    /// mapping of table ids to flow ids for batching mode
    batch: HashMap<TableId, HashSet<FlowId>>,
    /// mapping of flow ids to (flow type, source table ids)
    flow_infos: HashMap<FlowId, (FlowType, Vec<TableId>)>,
}

impl SrcTableToFlow {
    fn in_stream(&self, table_id: TableId) -> bool {
        self.stream.contains_key(&table_id)
    }
    fn in_batch(&self, table_id: TableId) -> bool {
        self.batch.contains_key(&table_id)
    }
    fn add_flow(&mut self, flow_id: FlowId, flow_type: FlowType, src_table_ids: Vec<TableId>) {
        if let Some((_, old_source_ids)) = self.flow_infos.remove(&flow_id) {
            for source_id in old_source_ids {
                for mapping in [&mut self.stream, &mut self.batch] {
                    let is_empty = mapping.get_mut(&source_id).is_some_and(|flows| {
                        flows.remove(&flow_id);
                        flows.is_empty()
                    });
                    if is_empty {
                        mapping.remove(&source_id);
                    }
                }
            }
        }
        let mapping = match flow_type {
            FlowType::Streaming => &mut self.stream,
            FlowType::Batching => &mut self.batch,
        };

        for src_table in src_table_ids.clone() {
            mapping
                .entry(src_table)
                .and_modify(|flows| {
                    flows.insert(flow_id);
                })
                .or_insert_with(|| {
                    let mut set = HashSet::new();
                    set.insert(flow_id);
                    set
                });
        }
        self.flow_infos.insert(flow_id, (flow_type, src_table_ids));
    }

    fn remove_flow(&mut self, flow_id: FlowId) {
        self.stream.retain(|_, flows| {
            flows.remove(&flow_id);
            !flows.is_empty()
        });
        self.batch.retain(|_, flows| {
            flows.remove(&flow_id);
            !flows.is_empty()
        });
        self.flow_infos.remove(&flow_id);
    }

    fn get_flow_type(&self, flow_id: FlowId) -> Option<FlowType> {
        self.flow_infos
            .get(&flow_id)
            .map(|(flow_type, _)| flow_type)
            .cloned()
    }
}

impl FlowEngine for FlowDualEngine {
    async fn create_flow(&self, args: CreateFlowArgs) -> Result<Option<FlowId>, Error> {
        let flow_type = args
            .flow_options
            .get(FlowType::FLOW_TYPE_KEY)
            .map(|s| s.as_str());

        let flow_type = match flow_type {
            Some(FlowType::BATCHING) => FlowType::Batching,
            Some(FlowType::STREAMING) => FlowType::Streaming,
            None => FlowType::Batching,
            Some(flow_type) => {
                return InternalSnafu {
                    reason: format!("Invalid flow type: {}", flow_type),
                }
                .fail();
            }
        };

        let flow_id = args.flow_id;
        let src_table_ids = args.source_table_ids.clone();

        let created = match flow_type {
            FlowType::Batching => self.batching_engine.create_flow(args).await?,
            FlowType::Streaming => self.streaming_engine.create_flow(args).await?,
        };
        if created.is_none() {
            if self
                .src_table2flow
                .read()
                .await
                .flow_infos
                .contains_key(&flow_id)
            {
                return Ok(None);
            }

            let source_table_ids = match flow_type {
                FlowType::Batching => self.batching_engine.source_table_ids(flow_id).await?,
                FlowType::Streaming => self.streaming_engine.source_table_ids(flow_id).await?,
            };
            let mut routing = self.src_table2flow.write().await;
            if !routing.flow_infos.contains_key(&flow_id) {
                routing.add_flow(flow_id, flow_type, source_table_ids);
            }
            return Ok(None);
        }

        let opposite_result = match flow_type {
            FlowType::Batching => self.streaming_engine.remove_flow(flow_id).await,
            FlowType::Streaming => self.batching_engine.remove_flow(flow_id).await,
        };
        self.src_table2flow
            .write()
            .await
            .add_flow(flow_id, flow_type, src_table_ids);

        match opposite_result {
            Err(Error::FlowNotFound { .. }) | Ok(()) => Ok(created),
            Err(err) => Err(err),
        }
    }

    async fn remove_flow(&self, flow_id: FlowId) -> Result<(), Error> {
        let recovering = !self.is_recover_done();
        let batching_exists = self.batching_engine.flow_exist(flow_id).await?;
        let streaming_exists = self.streaming_engine.flow_exist(flow_id).await?;
        if recovering || (!batching_exists && !streaming_exists) {
            self.try_sync_with_check_task(flow_id, true).await?;
        }
        self.remove_flow_from_engines(flow_id).await
    }

    async fn flush_flow(&self, flow_id: FlowId) -> Result<usize, Error> {
        // sync with check task
        self.try_sync_with_check_task(flow_id, false).await?;
        let flow_type = self.src_table2flow.read().await.get_flow_type(flow_id);
        match flow_type {
            Some(FlowType::Batching) => self.batching_engine.flush_flow(flow_id).await,
            Some(FlowType::Streaming) => self.streaming_engine.flush_flow(flow_id).await,
            None => {
                warn!(
                    "Currently flow={flow_id} doesn't exist in flownode, ignore flush_flow request"
                );
                Ok(0)
            }
        }
    }

    async fn flow_exist(&self, flow_id: FlowId) -> Result<bool, Error> {
        let flow_type = self.src_table2flow.read().await.get_flow_type(flow_id);
        // Check the underlying registry so stateless flows survive a missing
        // routing-map entry during recovery.
        match flow_type {
            Some(FlowType::Batching) => self.batching_engine.flow_exist(flow_id).await,
            Some(FlowType::Streaming) => self.streaming_engine.flow_exist(flow_id).await,
            None => Ok(self.streaming_engine.flow_exist(flow_id).await?
                || self.batching_engine.flow_exist(flow_id).await?),
        }
    }

    async fn list_flows(&self) -> Result<impl IntoIterator<Item = FlowId>, Error> {
        let stream_flows = self.streaming_engine.list_flows().await?;
        let batch_flows = self.batching_engine.list_flows().await?;

        Ok(stream_flows.into_iter().chain(batch_flows))
    }

    async fn handle_flow_inserts(
        &self,
        request: api::v1::region::InsertRequests,
    ) -> Result<(), Error> {
        self.wait_for_all_flow_recover(request.requests.len())
            .await?;
        // TODO(discord9): make as little clone as possible
        let mut to_stream_engine = Vec::with_capacity(request.requests.len());
        let mut to_batch_engine = request.requests;

        let mut batching_row_cnt = 0;
        let mut streaming_row_cnt = 0;

        {
            // not locking this, or recover flows will be starved when also handling flow inserts
            let src_table2flow = self.src_table2flow.read().await;
            to_batch_engine.retain(|req| {
                let region_id = RegionId::from(req.region_id);
                let table_id = region_id.table_id();
                let is_in_stream = src_table2flow.in_stream(table_id);
                let is_in_batch = src_table2flow.in_batch(table_id);
                if is_in_stream {
                    streaming_row_cnt += req.rows.as_ref().map(|rs| rs.rows.len()).unwrap_or(0);
                    to_stream_engine.push(req.clone());
                }
                if is_in_batch {
                    batching_row_cnt += req.rows.as_ref().map(|rs| rs.rows.len()).unwrap_or(0);
                    return true;
                }
                if !is_in_batch && !is_in_stream {
                    // TODO(discord9): also put to centralized logging for flow once it implemented
                    warn!("Table {} is not any flow's source table", table_id)
                }
                false
            });
            // drop(src_table2flow);
            // can't use drop due to https://github.com/rust-lang/rust/pull/128846
        }

        METRIC_FLOW_ROWS
            .with_label_values(&["in-streaming"])
            .inc_by(streaming_row_cnt as u64);

        METRIC_FLOW_ROWS
            .with_label_values(&["in-batching"])
            .inc_by(batching_row_cnt as u64);

        let streaming_engine = self.streaming_engine.clone();
        let stream_handler: JoinHandle<Result<(), Error>> =
            common_runtime::spawn_global(async move {
                streaming_engine
                    .handle_flow_inserts(api::v1::region::InsertRequests {
                        requests: to_stream_engine,
                    })
                    .await?;
                Ok(())
            });
        self.batching_engine
            .handle_flow_inserts(api::v1::region::InsertRequests {
                requests: to_batch_engine,
            })
            .await?;
        stream_handler.await.context(JoinTaskSnafu)??;

        Ok(())
    }

    async fn handle_mark_window_dirty(
        &self,
        req: api::v1::flow::DirtyWindowRequests,
    ) -> Result<(), Error> {
        self.batching_engine.handle_mark_window_dirty(req).await
    }
}

#[async_trait::async_trait]
impl common_meta::node_manager::Flownode for FlowDualEngine {
    async fn handle(&self, request: FlowRequest) -> MetaResult<FlowResponse> {
        let query_ctx = request
            .header
            .and_then(|h| h.query_context)
            .map(session::context::QueryContext::try_from)
            .transpose()
            .map_err(|err| {
                to_meta_err(snafu::location!())(
                    crate::error::InvalidQuerySnafu {
                        reason: err.to_string(),
                    }
                    .build(),
                )
            })?;
        match request.body {
            Some(flow_request::Body::Create(CreateRequest {
                flow_id: Some(task_id),
                source_table_ids,
                sink_table_name: Some(sink_table_name),
                create_if_not_exists,
                expire_after,
                eval_interval,
                comment,
                sql,
                mut flow_options,
                or_replace,
            })) => {
                let source_table_ids = source_table_ids.into_iter().map(|id| id.id).collect_vec();
                let sink_table_name = [
                    sink_table_name.catalog_name,
                    sink_table_name.schema_name,
                    sink_table_name.table_name,
                ];
                let expire_after = expire_after.map(|e| e.value);

                let eval_schedule = decode_internal_eval_schedule(&mut flow_options)
                    .map_err(to_meta_err(snafu::location!()))?;

                let args = CreateFlowArgs {
                    flow_id: task_id.id as u64,
                    sink_table_name,
                    source_table_ids,
                    create_if_not_exists,
                    or_replace,
                    expire_after,
                    eval_interval: eval_interval.map(|e| e.seconds),
                    comment: Some(comment),
                    sql: sql.clone(),
                    flow_options,
                    query_ctx,
                    eval_schedule,
                };
                self.wait_for_all_flow_recover(1)
                    .await
                    .map_err(to_meta_err(snafu::location!()))?;
                let ret = self
                    .create_flow(args)
                    .await
                    .map_err(BoxedError::new)
                    .with_context(|_| CreateFlowSnafu { sql: sql.clone() })
                    .map_err(to_meta_err(snafu::location!()))?;
                METRIC_FLOW_TASK_COUNT.inc();
                Ok(FlowResponse {
                    affected_flows: ret
                        .map(|id| greptime_proto::v1::FlowId { id: id as u32 })
                        .into_iter()
                        .collect_vec(),
                    ..Default::default()
                })
            }
            Some(flow_request::Body::Drop(DropRequest {
                flow_id: Some(flow_id),
            })) => {
                self.remove_flow(flow_id.id as u64)
                    .await
                    .map_err(to_meta_err(snafu::location!()))?;
                METRIC_FLOW_TASK_COUNT.dec();
                Ok(Default::default())
            }
            Some(flow_request::Body::Flush(FlushFlow {
                flow_id: Some(flow_id),
            })) => {
                let row = self
                    .flush_flow(flow_id.id as u64)
                    .await
                    .map_err(to_meta_err(snafu::location!()))?;
                Ok(FlowResponse {
                    affected_flows: vec![flow_id],
                    affected_rows: row as u64,
                    ..Default::default()
                })
            }
            Some(flow_request::Body::Admin(AdminFlow {
                catalog,
                flow,
                function,
                args,
                flow_id,
            })) => {
                let Some(flow_id) = flow_id else {
                    return InvalidQuerySnafu {
                        reason: "flow admin request is missing its resolved flow id",
                    }
                    .fail()
                    .map_err(to_meta_err(snafu::location!()));
                };
                // Nothing on this path authenticates or authorizes the caller; the
                // listener is internal to the cluster.
                let args = decode_admin_args(args);
                let result = serve_flow_admin(
                    &self.flow_metadata_manager,
                    &self.plugins,
                    &function,
                    FlowAdminRequest {
                        flow_id: flow_id.id,
                        catalog: &catalog,
                        flow: &flow,
                        args: &args,
                    },
                )
                .await
                .map_err(to_meta_err(snafu::location!()))?;

                Ok(FlowResponse {
                    extensions: HashMap::from([(
                        FLOW_ADMIN_RESULT_KEY.to_string(),
                        result.into_bytes(),
                    )]),
                    ..Default::default()
                })
            }
            other => common_meta::error::InvalidFlowRequestBodySnafu { body: other }.fail(),
        }
    }

    async fn handle_inserts(&self, request: InsertRequests) -> MetaResult<FlowResponse> {
        FlowEngine::handle_flow_inserts(self, request)
            .await
            .map(|_| Default::default())
            .map_err(to_meta_err(snafu::location!()))
    }

    async fn handle_mark_window_dirty(&self, req: DirtyWindowRequests) -> MetaResult<FlowResponse> {
        self.batching_engine()
            .handle_mark_dirty_time_window(req)
            .await
            .map(|_| FlowResponse::default())
            .map_err(to_meta_err(snafu::location!()))
    }
}

/// Decode typed schedule config from the internal transient key emitted by metasrv.
/// Malformed JSON is an internal error rather than a reason to silently fall back.
fn decode_internal_eval_schedule(
    flow_options: &mut HashMap<String, String>,
) -> Result<Option<FlowScheduleConfig>, Error> {
    match flow_options.remove(INTERNAL_EVAL_SCHEDULE_KEY) {
        Some(json) => serde_json::from_str::<FlowScheduleConfig>(&json)
            .map(Some)
            .map_err(|err| {
                InternalSnafu {
                    reason: format!("Invalid internal eval schedule payload: {err}"),
                }
                .build()
            }),
        None => Ok(None),
    }
}

async fn serve_flow_admin(
    flow_metadata_manager: &FlowMetadataManager,
    plugins: &Plugins,
    function: &str,
    request: FlowAdminRequest<'_>,
) -> Result<String, Error> {
    fence_flow_identity(
        flow_metadata_manager,
        request.catalog,
        request.flow,
        request.flow_id,
    )
    .await?;

    let Some(registry) = plugins.get::<FlowAdminRegistryRef>() else {
        return UnsupportedSnafu {
            reason: format!(
                "flow admin function `{function}` is not supported: this flownode installs no \
                 flow admin registry"
            ),
        }
        .fail();
    };

    registry.dispatch(function, request).await
}

/// Refuses a call that names a flow id `catalog.flow` does not resolve to now.
///
/// The request was routed with an id its sender resolved, so a name that was
/// dropped and created again under the same name would otherwise let a call
/// routed for the old flow reach the new one.
async fn fence_flow_identity(
    flow_metadata_manager: &FlowMetadataManager,
    catalog: &str,
    flow: &str,
    flow_id: u32,
) -> Result<(), Error> {
    let current = flow_metadata_manager
        .flow_name_manager()
        .get(catalog, flow)
        .await
        .map_err(BoxedError::new)
        .context(ExternalSnafu)?
        .map(|resolved| resolved.flow_id());

    ensure!(
        current == Some(flow_id),
        InvalidQuerySnafu {
            reason: format!(
                "flow admin request for `{catalog}.{flow}` states flow id {flow_id}, but that \
                 name {}",
                match current {
                    Some(current) => format!("resolves to flow id {current}"),
                    None => "resolves to no flow".to_string(),
                }
            ),
        }
    );

    Ok(())
}

/// Decodes the arguments of one flow-admin call: a position is always present,
/// and an unset `text` is an explicit `NULL`.
fn decode_admin_args(args: Vec<api::v1::flow::AdminArg>) -> Vec<AdminArg> {
    args.into_iter()
        .map(|a| a.text.map_or(AdminArg::Null, AdminArg::Value))
        .collect()
}

/// return a function to convert `crate::error::Error` to `common_meta::error::Error`
fn to_meta_err(
    location: snafu::Location,
) -> impl FnOnce(crate::error::Error) -> common_meta::error::Error {
    move |err: crate::error::Error| -> common_meta::error::Error {
        match err {
            crate::error::Error::FlowNotFound { id, .. } => {
                common_meta::error::Error::FlowNotFound {
                    flow_name: format!("flow_id={id}"),
                    location,
                }
            }
            _ => common_meta::error::Error::External {
                location,
                source: BoxedError::new(err),
            },
        }
    }
}

impl FlowEngine for StreamingEngine {
    async fn create_flow(&self, args: CreateFlowArgs) -> Result<Option<FlowId>, Error> {
        self.create_flow_inner(args).await
    }

    async fn remove_flow(&self, flow_id: FlowId) -> Result<(), Error> {
        self.remove_flow_inner(flow_id).await
    }

    async fn flush_flow(&self, flow_id: FlowId) -> Result<usize, Error> {
        self.flush_flow_inner(flow_id).await
    }

    async fn flow_exist(&self, flow_id: FlowId) -> Result<bool, Error> {
        self.flow_exist_inner(flow_id).await
    }

    async fn list_flows(&self) -> Result<impl IntoIterator<Item = FlowId>, Error> {
        Ok(self.stateless_flow_ids().await)
    }

    async fn handle_flow_inserts(
        &self,
        request: api::v1::region::InsertRequests,
    ) -> Result<(), Error> {
        self.handle_inserts_inner(request).await
    }

    async fn handle_mark_window_dirty(
        &self,
        _req: api::v1::flow::DirtyWindowRequests,
    ) -> Result<(), Error> {
        UnsupportedSnafu {
            reason: "handle_mark_window_dirty in streaming engine",
        }
        .fail()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use api::v1::flow::AdminArg as WireAdminArg;
    use api::v1::flow::{CreateRequest, FlowRequest, FlowRequestHeader, flow_request};
    use api::v1::{FlowId as ProtoFlowId, TableId as ProtoTableId, TableName};
    use common_base::Plugins;
    use common_error::ext::{ErrorExt as _, RetryHint};
    use common_meta::ddl::create_flow::{FlowType, INTERNAL_EVAL_SCHEDULE_KEY};
    use common_meta::key::TableMetadataManager;
    use common_meta::key::flow::FlowMetadataManager;
    use common_meta::key::flow::flow_info::{FlowInfoValue, FlowScheduleConfig, FlowStatus};
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::key::test_utils::new_test_table_info_with_name;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use query::options::QueryOptions;
    use session::context::QueryContext;
    use table::table_name::TableName;
    use table::table_name::TableName as MetaTableName;
    use tokio::sync::oneshot;

    use super::{
        ConsistentCheckTask, FlowDualEngine, SrcTableToFlow, decode_admin_args,
        decode_internal_eval_schedule, serve_flow_admin,
    };
    use crate::adapter::tests::{StreamingHarness, mirror_request};
    use crate::batching_mode::BatchingModeOptions;
    use crate::batching_mode::engine::BatchingEngine;
    use crate::batching_mode::frontend_client::FrontendClient;
    use crate::engine::FlowEngine;
    use crate::error::Error;
    use crate::flow_admin::{
        AdminArg, FlowAdminHandler, FlowAdminRegistry, FlowAdminRegistryRef, FlowAdminRequest,
    };
    use crate::test_utils::create_test_query_engine;
    use crate::{CreateFlowArgs, adapter::StreamingEngine};

    #[test]
    fn test_source_flow_mapping_replaces_only_indexed_routes() {
        let mut mapping = SrcTableToFlow::default();
        mapping.add_flow(7, FlowType::Batching, vec![10, 11]);
        mapping.add_flow(8, FlowType::Batching, vec![10]);
        // A divergent association at the old recorded source must be cleaned in both modes.
        mapping.stream.entry(10).or_default().insert(7);
        mapping.add_flow(7, FlowType::Streaming, vec![13]);

        assert!(!mapping.in_batch(11));
        assert_eq!(mapping.batch.get(&10), Some(&HashSet::from([8])));
        assert!(!mapping.in_stream(10));
        assert_eq!(mapping.get_flow_type(8), Some(FlowType::Batching));
        assert!(mapping.in_stream(13));
        assert_eq!(mapping.get_flow_type(7), Some(FlowType::Streaming));
    }

    #[test]
    fn test_source_flow_mapping_full_remove_clears_orphaned_routes() {
        let mut mapping = SrcTableToFlow::default();
        mapping.add_flow(7, FlowType::Streaming, vec![10]);
        mapping.add_flow(8, FlowType::Batching, vec![11]);
        mapping.stream.entry(12).or_default().insert(7);
        mapping.flow_infos.remove(&7);
        mapping.remove_flow(7);
        assert!(!mapping.in_stream(10));
        assert!(!mapping.in_stream(12));
        assert!(mapping.in_batch(11));
        assert_eq!(mapping.get_flow_type(8), Some(FlowType::Batching));
    }

    #[test]
    fn test_source_flow_mapping_add_many_distinct_sources() {
        let mut mapping = SrcTableToFlow::default();
        for source in 0..4096 {
            mapping.add_flow(source as u64 + 1, FlowType::Streaming, vec![source]);
        }
        assert!(mapping.in_stream(0));
        assert!(mapping.in_stream(4095));
        mapping.add_flow(1, FlowType::Batching, vec![4096]);
        assert!(!mapping.in_stream(0));
        assert!(mapping.in_batch(4096));
        assert!(mapping.in_stream(4095));
    }

    async fn batch_startup_fixture() -> (Arc<FlowDualEngine>, Arc<BatchingEngine>, CreateFlowArgs) {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let table_meta = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        table_meta.init().await.unwrap();
        table_meta
            .create_table_metadata(
                new_test_table_info_with_name(1, "numbers_with_ts"),
                TableRouteValue::physical(vec![]),
                HashMap::new(),
            )
            .await
            .unwrap();
        let flow_metadata_manager = Arc::new(FlowMetadataManager::new(kv_backend));
        let query_engine = create_test_query_engine();
        let catalog_manager = query_engine.engine_state().catalog_manager().clone();
        let (frontend_client, _handler) =
            FrontendClient::from_empty_grpc_handler(QueryOptions::default());
        let frontend_client = Arc::new(frontend_client);
        let batching_engine = Arc::new(BatchingEngine::new(
            frontend_client.clone(),
            query_engine.clone(),
            flow_metadata_manager.clone(),
            table_meta.clone(),
            catalog_manager.clone(),
            BatchingModeOptions::default(),
        ));
        let streaming_engine = Arc::new(StreamingEngine::new(
            None,
            query_engine,
            table_meta,
            frontend_client,
        ));
        let dual_engine = Arc::new(FlowDualEngine::new(
            streaming_engine,
            batching_engine.clone(),
            flow_metadata_manager,
            catalog_manager,
            Plugins::new(),
        ));
        let args = CreateFlowArgs {
            flow_id: 9424,
            sink_table_name: [
                "greptime".to_string(),
                "public".to_string(),
                "numbers_with_ts".to_string(),
            ],
            source_table_ids: vec![1],
            create_if_not_exists: false,
            or_replace: false,
            expire_after: None,
            eval_interval: Some(10),
            comment: None,
            sql: "SELECT number, ts FROM numbers_with_ts".to_string(),
            flow_options: HashMap::new(),
            query_ctx: Some(QueryContext::arc().as_ref().clone()),
            eval_schedule: None,
        };
        (dual_engine, batching_engine, args)
    }

    #[tokio::test]
    async fn test_noop_create_preserves_and_repairs_batching_routes() {
        let (dual_engine, batching_engine, args) = batch_startup_fixture().await;
        dual_engine.set_done_recovering();
        batching_engine.create_flow(args.clone()).await.unwrap();
        dual_engine
            .src_table2flow
            .write()
            .await
            .add_flow(9424, FlowType::Batching, vec![1]);
        let noop_args = CreateFlowArgs {
            create_if_not_exists: true,
            source_table_ids: vec![999],
            ..args.clone()
        };
        assert!(
            FlowEngine::create_flow(dual_engine.as_ref(), noop_args)
                .await
                .unwrap()
                .is_none()
        );
        {
            let routing = dual_engine.src_table2flow.read().await;
            assert_eq!(
                routing.flow_infos.get(&9424),
                Some(&(FlowType::Batching, vec![1]))
            );
            assert!(!routing.in_batch(999));
        }
        dual_engine.src_table2flow.write().await.remove_flow(9424);
        let replay_args = CreateFlowArgs {
            create_if_not_exists: true,
            source_table_ids: vec![999],
            ..args
        };
        assert!(
            FlowEngine::create_flow(dual_engine.as_ref(), replay_args)
                .await
                .unwrap()
                .is_none()
        );
        let routing = dual_engine.src_table2flow.read().await;
        assert_eq!(
            routing.flow_infos.get(&9424),
            Some(&(FlowType::Batching, vec![1]))
        );
        assert!(routing.in_batch(1));
        assert!(!routing.in_batch(999));
    }

    #[tokio::test]
    async fn test_drop_waits_for_startup_recovery_before_cleaning_visible_batching_flow() {
        const TEST_TIMEOUT: Duration = Duration::from_secs(5);

        let (dual_engine, batching_engine, args) = batch_startup_fixture().await;
        assert!(!dual_engine.is_recover_done());
        batching_engine.create_flow(args).await.unwrap();
        assert!(batching_engine.flow_exist(9424).await.unwrap());
        // DROP begins with a visible engine flow and no published routing entry.
        assert!(
            !dual_engine
                .src_table2flow
                .read()
                .await
                .flow_infos
                .contains_key(&9424)
        );

        let (shutdown_tx, mut shutdown_rx) = tokio::sync::mpsc::channel(1);
        let (trigger_tx, mut trigger_rx) =
            tokio::sync::mpsc::channel::<(bool, bool, oneshot::Sender<()>)>(1);
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let checker_engine = dual_engine.clone();
        let checker_handle = common_runtime::spawn_global(async move {
            let Some((allow_create, allow_drop, done_tx)) = trigger_rx.recv().await else {
                return;
            };
            assert!(!allow_create);
            assert!(allow_drop);
            let _ = entered_tx.send(());
            if release_rx.await.is_ok() {
                checker_engine.src_table2flow.write().await.add_flow(
                    9424,
                    FlowType::Batching,
                    vec![1],
                );
                checker_engine.set_done_recovering();
                let _ = done_tx.send(());
            }
            let _ = shutdown_rx.recv().await;
        });
        *dual_engine.check_task.lock().await = Some(ConsistentCheckTask {
            handle: checker_handle,
            shutdown_tx,
            trigger_tx,
        });

        let mut drop_flow = tokio::spawn({
            let dual_engine = dual_engine.clone();
            async move { FlowEngine::remove_flow(dual_engine.as_ref(), 9424).await }
        });
        tokio::time::timeout(TEST_TIMEOUT, entered_rx)
            .await
            .expect("DROP should trigger the checker during startup recovery")
            .expect("checker should acknowledge trigger entry");
        assert!(!dual_engine.is_recover_done());
        assert!(
            !drop_flow.is_finished(),
            "DROP must wait for checker trigger"
        );
        let check_task_guard = tokio::time::timeout(TEST_TIMEOUT, dual_engine.check_task.lock())
            .await
            .expect("DROP must release the checker mutex while awaiting its trigger");
        drop(check_task_guard);

        release_tx.send(()).unwrap();
        tokio::time::timeout(TEST_TIMEOUT, &mut drop_flow)
            .await
            .expect("DROP should finish after recovery checker release")
            .unwrap()
            .unwrap();
        assert!(dual_engine.is_recover_done());
        assert!(!batching_engine.flow_exist(9424).await.unwrap());
        let routing = dual_engine.src_table2flow.read().await;
        assert!(!routing.flow_infos.contains_key(&9424));
        assert!(!routing.in_batch(1));
        drop(routing);

        dual_engine.stop_flow_consistent_check_task().await.unwrap();
    }

    /// External CREATE must wait until startup recovery has registered the persisted flow.
    #[tokio::test]
    async fn test_external_create_waits_for_startup_recovery() {
        const TEST_TIMEOUT: Duration = Duration::from_secs(10);
        const FLOW_ID: u64 = 9426;
        let h = StreamingHarness::new().await;
        h.table(1, "old_source").await;
        h.table(2, "new_source").await;
        h.table(3, "old_sink").await;
        h.table(4, "new_sink").await;
        let metadata = Arc::new(FlowMetadataManager::new(Arc::new(MemoryKvBackend::new())));
        let catalog_manager: catalog::CatalogManagerRef = h.catalog.clone();
        let batching = Arc::new(BatchingEngine::new(
            h.engine.frontend_client.clone(),
            h.engine.query_engine.clone(),
            metadata.clone(),
            h.metadata.clone(),
            catalog_manager.clone(),
            BatchingModeOptions::default(),
        ));
        let dual = Arc::new(FlowDualEngine::new(
            h.engine.clone(),
            batching,
            metadata.clone(),
            catalog_manager,
            Plugins::new(),
        ));
        let old_info = FlowInfoValue {
            source_table_ids: vec![1],
            all_source_table_names: vec![],
            unresolved_source_table_names: vec![],
            sink_table_name: MetaTableName {
                catalog_name: "greptime".into(),
                schema_name: "public".into(),
                table_name: "old_sink".into(),
            },
            flownode_ids: Default::default(),
            catalog_name: "greptime".into(),
            query_context: None,
            flow_name: "old_flow".into(),
            raw_sql: "SELECT number, ts FROM old_source".into(),
            expire_after: None,
            eval_interval_secs: Some(3600),
            comment: String::new(),
            options: HashMap::from([(
                FlowType::FLOW_TYPE_KEY.to_string(),
                FlowType::BATCHING.to_string(),
            )]),
            status: FlowStatus::Active,
            created_time: chrono::Utc::now(),
            updated_time: chrono::Utc::now(),
            eval_schedule: Some(FlowScheduleConfig::default_with_start(
                0,
                ((chrono::Utc::now().timestamp() + 7200) / 3600) * 3600,
                3600,
            )),
        };
        metadata
            .create_flow_metadata(FLOW_ID as u32, old_info, vec![])
            .await
            .unwrap();
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let checker_dual = dual.clone();
        let checker_metadata = metadata.clone();
        let checker = common_runtime::spawn_global(async move {
            let info = checker_metadata
                .flow_info_manager()
                .get(FLOW_ID as u32)
                .await
                .unwrap()
                .unwrap();
            let _ = entered_tx.send(());
            let _ = release_rx.await;
            let args = CreateFlowArgs {
                flow_id: FLOW_ID,
                source_table_ids: info.source_table_ids,
                sink_table_name: [
                    info.sink_table_name.catalog_name,
                    info.sink_table_name.schema_name,
                    info.sink_table_name.table_name,
                ],
                create_if_not_exists: true,
                or_replace: true,
                expire_after: info.expire_after,
                eval_interval: info.eval_interval_secs,
                comment: Some(info.comment),
                sql: info.raw_sql,
                flow_options: info.options,
                query_ctx: Some(QueryContext::arc().as_ref().clone()),
                eval_schedule: info.eval_schedule,
            };
            FlowEngine::create_flow(checker_dual.as_ref(), args)
                .await
                .unwrap();
            checker_dual.set_done_recovering();
        });
        tokio::time::timeout(TEST_TIMEOUT, entered_rx)
            .await
            .unwrap()
            .unwrap();
        let request = FlowRequest {
            header: Some(FlowRequestHeader {
                query_context: Some(QueryContext::arc().as_ref().clone().into()),
                ..Default::default()
            }),
            body: Some(flow_request::Body::Create(CreateRequest {
                flow_id: Some(ProtoFlowId { id: FLOW_ID as u32 }),
                source_table_ids: vec![ProtoTableId { id: 2 }],
                sink_table_name: Some(TableName {
                    catalog_name: "greptime".into(),
                    schema_name: "public".into(),
                    table_name: "new_sink".into(),
                }),
                create_if_not_exists: true,
                expire_after: None,
                eval_interval: None,
                comment: String::new(),
                sql: "SELECT number, ts FROM new_source".into(),
                flow_options: HashMap::from([(
                    FlowType::FLOW_TYPE_KEY.to_string(),
                    FlowType::STREAMING.to_string(),
                )]),
                or_replace: true,
            })),
        };
        let err = tokio::time::timeout(
            TEST_TIMEOUT,
            common_meta::node_manager::Flownode::handle(dual.as_ref(), request.clone()),
        )
        .await
        .expect("CREATE must refuse while recovery is held")
        .unwrap_err();
        assert_eq!(err.retry_hint(), RetryHint::Retryable);
        assert!(!dual.is_recover_done());
        assert!(!h.engine.flow_exist_inner(FLOW_ID).await.unwrap());
        assert!(!dual.batching_engine.flow_exist(FLOW_ID).await.unwrap());
        release_tx.send(()).unwrap();
        tokio::time::timeout(TEST_TIMEOUT, checker)
            .await
            .unwrap()
            .unwrap();
        assert!(dual.is_recover_done());
        assert!(dual.batching_engine.flow_exist(FLOW_ID).await.unwrap());
        common_meta::node_manager::Flownode::handle(dual.as_ref(), request)
            .await
            .unwrap();
        assert!(
            dual.streaming_engine
                .flow_exist_inner(FLOW_ID)
                .await
                .unwrap()
        );
        assert!(!dual.batching_engine.flow_exist(FLOW_ID).await.unwrap());
        let routing = dual.src_table2flow.read().await;
        assert_eq!(
            routing.flow_infos.get(&FLOW_ID),
            Some(&(FlowType::Streaming, vec![2]))
        );
        assert!(!routing.in_stream(1));
        assert!(!routing.in_batch(1));
        assert!(routing.in_stream(2));
        assert!(!routing.in_batch(2));
        drop(routing);
        FlowEngine::handle_flow_inserts(
            dual.as_ref(),
            api::v1::region::InsertRequests {
                requests: vec![mirror_request(2, 0, &[7])],
            },
        )
        .await
        .unwrap();
        assert_eq!(h.take_numbers(), vec![("new_sink".into(), vec![7])]);
    }

    /// A streaming create that is cancelled after the streaming engine published the flow, but
    /// before the dual engine recorded the source route, leaves the flow visible while mirror
    /// input for its source table is dropped. Replaying the create is a no-op for the engine, so
    /// it must repair the route from the engine's flow rather than from the request args.
    #[tokio::test]
    async fn test_streaming_create_replay_repairs_route_after_cancellation() {
        const TEST_TIMEOUT: Duration = Duration::from_secs(5);
        const FLOW_ID: u64 = 9425;

        for replay_source in [1u32, 2u32] {
            let h = StreamingHarness::new().await;
            h.table(1, "source_original").await;
            h.table(2, "source_replay").await;
            h.table(3, "sink").await;

            let flow_metadata_manager =
                Arc::new(FlowMetadataManager::new(Arc::new(MemoryKvBackend::new())));
            let catalog_manager: catalog::CatalogManagerRef = h.catalog.clone();
            let batching_engine = Arc::new(BatchingEngine::new(
                h.engine.frontend_client.clone(),
                h.engine.query_engine.clone(),
                flow_metadata_manager.clone(),
                h.metadata.clone(),
                catalog_manager.clone(),
                BatchingModeOptions::default(),
            ));
            let dual_engine = Arc::new(FlowDualEngine::new(
                h.engine.clone(),
                batching_engine,
                flow_metadata_manager,
                catalog_manager,
                Plugins::new(),
            ));
            dual_engine.set_done_recovering();

            let args = CreateFlowArgs {
                flow_id: FLOW_ID,
                sink_table_name: ["greptime".into(), "public".into(), "sink".into()],
                source_table_ids: vec![1],
                create_if_not_exists: true,
                or_replace: false,
                expire_after: None,
                eval_interval: None,
                comment: None,
                sql: "SELECT number, ts FROM source_original".to_string(),
                flow_options: HashMap::from([(
                    FlowType::FLOW_TYPE_KEY.to_string(),
                    FlowType::STREAMING.to_string(),
                )]),
                query_ctx: Some(QueryContext::arc().as_ref().clone()),
                eval_schedule: None,
            };

            // Cancel the create while it waits for the routing write lock: the streaming engine
            // has published the flow, but no route is ever installed.
            let guard = dual_engine.src_table2flow.write().await;
            let mut cancelled = tokio::spawn({
                let dual_engine = dual_engine.clone();
                let args = args.clone();
                async move { FlowEngine::create_flow(dual_engine.as_ref(), args).await }
            });
            tokio::time::timeout(TEST_TIMEOUT, async {
                while !h.engine.flow_exist_inner(FLOW_ID).await.unwrap() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("create should publish the flow before blocking on the routing lock");
            assert!(
                !cancelled.is_finished(),
                "create must still be blocked on the routing write guard"
            );
            assert!(!guard.flow_infos.contains_key(&FLOW_ID));
            cancelled.abort();
            let join_err = tokio::time::timeout(TEST_TIMEOUT, &mut cancelled)
                .await
                .expect("aborted create should settle")
                .expect_err("aborted create must not return a flow");
            assert!(join_err.is_cancelled());
            assert!(h.engine.flow_exist_inner(FLOW_ID).await.unwrap());
            drop(guard);

            // Replaying the create is a no-op for the engine and must restore the route.
            let replay_args = if replay_source == 1 {
                args.clone()
            } else {
                CreateFlowArgs {
                    source_table_ids: vec![replay_source],
                    sql: "SELECT number, ts FROM source_replay".to_string(),
                    ..args.clone()
                }
            };
            assert!(
                FlowEngine::create_flow(dual_engine.as_ref(), replay_args)
                    .await
                    .unwrap()
                    .is_none()
            );

            // Routing is the only path to the engine, so the mirror input must land in the sink.
            FlowEngine::handle_flow_inserts(
                dual_engine.as_ref(),
                api::v1::region::InsertRequests {
                    requests: vec![mirror_request(1, 0, &[7])],
                },
            )
            .await
            .unwrap();
            assert_eq!(h.take_numbers(), vec![("sink".into(), vec![7])]);
            {
                let routing = dual_engine.src_table2flow.read().await;
                assert_eq!(
                    routing.flow_infos.get(&FLOW_ID),
                    Some(&(FlowType::Streaming, vec![1])),
                    "the replay must restore the original source route"
                );
                assert!(routing.in_stream(1));
                assert!(!routing.in_batch(1));
                if replay_source != 1 {
                    assert!(!routing.in_stream(replay_source));
                    assert!(!routing.in_batch(replay_source));
                }
            }
            assert!(
                FlowEngine::flow_exist(dual_engine.as_ref(), FLOW_ID)
                    .await
                    .unwrap()
            );

            // A later full create of the same flow from another valid source is still a no-op and
            // must leave the original route intact.
            let noop_args = CreateFlowArgs {
                source_table_ids: vec![2],
                sql: "SELECT number, ts FROM source_replay".to_string(),
                ..args.clone()
            };
            assert!(
                FlowEngine::create_flow(dual_engine.as_ref(), noop_args)
                    .await
                    .unwrap()
                    .is_none()
            );
            {
                let routing = dual_engine.src_table2flow.read().await;
                assert_eq!(
                    routing.flow_infos.get(&FLOW_ID),
                    Some(&(FlowType::Streaming, vec![1]))
                );
                assert!(!routing.in_stream(2));
            }
            FlowEngine::handle_flow_inserts(
                dual_engine.as_ref(),
                api::v1::region::InsertRequests {
                    requests: vec![mirror_request(1, 0, &[8])],
                },
            )
            .await
            .unwrap();
            assert_eq!(h.take_numbers(), vec![("sink".into(), vec![8])]);
        }
    }

    #[test]
    fn test_malformed_internal_eval_schedule_json_is_error() {
        let mut flow_options = HashMap::new();
        flow_options.insert(
            INTERNAL_EVAL_SCHEDULE_KEY.to_string(),
            "not-json".to_string(),
        );

        let err = decode_internal_eval_schedule(&mut flow_options).unwrap_err();
        assert!(matches!(
            err,
            Error::Internal { reason, .. }
                if reason.contains("Invalid internal eval schedule payload")
        ));
        assert!(!flow_options.contains_key(INTERNAL_EVAL_SCHEDULE_KEY));
    }

    struct RecordingHandler {
        name: &'static str,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl FlowAdminHandler for RecordingHandler {
        fn name(&self) -> &'static str {
            self.name
        }

        async fn handle(&self, request: FlowAdminRequest<'_>) -> crate::Result<String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(format!(
                "{}.{}#{}",
                request.catalog, request.flow, request.flow_id
            ))
        }
    }

    #[tokio::test]
    async fn test_admin_refuses_a_function_this_flownode_does_not_serve() {
        let flow_metadata_manager = FlowMetadataManager::new(Arc::new(MemoryKvBackend::new()));
        flow_metadata_manager
            .create_flow_metadata(42, demo_flow_info(), vec![])
            .await
            .unwrap();

        let err = serve_flow_admin(
            &flow_metadata_manager,
            &Plugins::new(),
            "flow_demo",
            demo_admin_request(42),
        )
        .await
        .unwrap_err();

        assert!(matches!(err, Error::Unsupported { .. }), "{err}");
        assert!(err.to_string().contains("`flow_demo`"), "{err}");
        assert!(err.to_string().contains("no flow admin registry"), "{err}");

        let calls = Arc::new(AtomicUsize::new(0));
        let err = serve_flow_admin(
            &flow_metadata_manager,
            &plugin_serving_flow_demo(&calls),
            "flow_other",
            demo_admin_request(42),
        )
        .await
        .unwrap_err();

        assert!(matches!(err, Error::Unsupported { .. }), "{err}");
        assert!(err.to_string().contains("`flow_other`"), "{err}");
        assert_eq!(0, calls.load(Ordering::SeqCst));
    }

    fn plugin_serving_flow_demo(calls: &Arc<AtomicUsize>) -> Plugins {
        let plugin = Plugins::new();
        plugin.insert::<FlowAdminRegistryRef>(Arc::new(
            FlowAdminRegistry::try_new(vec![Arc::new(RecordingHandler {
                name: "flow_demo",
                calls: calls.clone(),
            })])
            .unwrap(),
        ));
        plugin
    }

    fn demo_flow_info() -> FlowInfoValue {
        FlowInfoValue {
            source_table_ids: vec![],
            all_source_table_names: vec![],
            unresolved_source_table_names: vec![],
            sink_table_name: TableName::new("greptime", "public", "demo_sink"),
            flownode_ids: Default::default(),
            catalog_name: "greptime".to_string(),
            query_context: None,
            flow_name: "demo".to_string(),
            raw_sql: "SELECT 1".to_string(),
            expire_after: None,
            eval_interval_secs: None,
            comment: String::new(),
            options: Default::default(),
            status: Default::default(),
            created_time: Default::default(),
            updated_time: Default::default(),
            eval_schedule: None,
            allow_sink_create: true,
        }
    }

    fn demo_admin_request(flow_id: u32) -> FlowAdminRequest<'static> {
        FlowAdminRequest {
            flow_id,
            catalog: "greptime",
            flow: "demo",
            args: &[],
        }
    }

    #[tokio::test]
    async fn test_admin_refuses_a_flow_name_that_resolves_to_no_flow() {
        let calls = Arc::new(AtomicUsize::new(0));
        let flow_metadata_manager = FlowMetadataManager::new(Arc::new(MemoryKvBackend::new()));

        let err = serve_flow_admin(
            &flow_metadata_manager,
            &plugin_serving_flow_demo(&calls),
            "flow_demo",
            demo_admin_request(42),
        )
        .await
        .unwrap_err();

        assert!(matches!(err, Error::InvalidQuery { .. }), "{err}");
        assert!(err.to_string().contains("`greptime.demo`"), "{err}");
        assert!(err.to_string().contains("resolves to no flow"), "{err}");
        assert_eq!(0, calls.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn test_admin_refuses_a_flow_id_the_name_no_longer_resolves_to() {
        let calls = Arc::new(AtomicUsize::new(0));
        let plugin = plugin_serving_flow_demo(&calls);
        let flow_metadata_manager = FlowMetadataManager::new(Arc::new(MemoryKvBackend::new()));
        let info = demo_flow_info();
        flow_metadata_manager
            .create_flow_metadata(42, info.clone(), vec![])
            .await
            .unwrap();

        let answer = serve_flow_admin(
            &flow_metadata_manager,
            &plugin,
            "flow_demo",
            demo_admin_request(42),
        )
        .await
        .unwrap();
        assert_eq!("greptime.demo#42", answer);

        flow_metadata_manager
            .destroy_flow_metadata(42, &info)
            .await
            .unwrap();
        flow_metadata_manager
            .create_flow_metadata(43, info, vec![])
            .await
            .unwrap();

        let err = serve_flow_admin(
            &flow_metadata_manager,
            &plugin,
            "flow_demo",
            demo_admin_request(42),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::InvalidQuery { .. }), "{err}");
        assert!(err.to_string().contains("flow id 43"), "{err}");
        assert_eq!(1, calls.load(Ordering::SeqCst));
    }

    fn text(value: &str) -> WireAdminArg {
        WireAdminArg {
            text: Some(value.to_string()),
        }
    }

    fn null() -> WireAdminArg {
        WireAdminArg { text: None }
    }

    #[test]
    fn test_admin_args_keep_their_own_text_and_their_null_positions() {
        assert_eq!(
            vec![
                AdminArg::value("n:"),
                AdminArg::value("v:x"),
                AdminArg::value("-1000"),
                AdminArg::value(""),
                AdminArg::Null,
            ],
            decode_admin_args(vec![
                text("n:"),
                text("v:x"),
                text("-1000"),
                text(""),
                null(),
            ])
        );
        assert!(decode_admin_args(vec![]).is_empty());
    }
}
