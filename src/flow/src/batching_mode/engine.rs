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

//! Batching mode engine

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use api::v1::flow::DirtyWindowRequests;
use catalog::CatalogManagerRef;
use common_error::ext::BoxedError;
use common_meta::ddl::create_flow::{
    FLOW_EXPERIMENTAL_ENABLE_INCREMENTAL_READ_KEY,
    FLOW_EXPERIMENTAL_ENABLE_INCREMENTAL_READ_SEQUENCE_RANGE, FLOW_MAX_MEMORY_OPTION_KEY, FlowType,
};
use common_meta::key::TableMetadataManagerRef;
use common_meta::key::flow::FlowMetadataManagerRef;
use common_meta::key::flow::flow_state::FlowStat;
use common_meta::key::table_info::{TableInfoManager, TableInfoValue};
use common_runtime::JoinHandle;
use common_telemetry::tracing::warn;
use common_telemetry::{debug, info};
use common_time::TimeToLive;
use datafusion_common::tree_node::{TreeNodeRecursion, TreeNodeVisitor};
use datafusion_expr::LogicalPlan;
use datatypes::prelude::ConcreteDataType;
use query::QueryEngineRef;
use session::context::QueryContext;
use snafu::{OptionExt, ResultExt, ensure};
use sql::parsers::utils::is_tql;
use store_api::metric_engine_consts::is_metric_engine_internal_column;
use store_api::mito_engine_options::APPEND_MODE_KEY;
use store_api::storage::{RegionId, TableId};
use table::table_reference::TableReference;
use tokio::sync::{RwLock, oneshot};

use crate::batching_mode::BatchingModeOptions;
use crate::batching_mode::eval_schedule::EvalSchedule;
use crate::batching_mode::frontend_client::FrontendClient;
use crate::batching_mode::state::{DRAIN_ALL_WINDOWS, DirtyTimeWindows};
use crate::batching_mode::task::{BatchingTask, TaskArgs};
use crate::batching_mode::time_window::{TimeWindowExpr, find_time_window_expr};
use crate::batching_mode::utils::{sql_to_df_plan, sql_to_df_plan_for_sink};
use crate::df_optimizer::apply_df_optimizer;
use crate::engine::{FlowEngine, FlowStatProvider};
use crate::error::{
    CreateFlowSnafu, DatafusionSnafu, ExternalSnafu, FlowAlreadyExistSnafu, FlowNotFoundSnafu,
    InvalidQuerySnafu, JoinTaskSnafu, TableNotFoundMetaSnafu, UnexpectedSnafu, UnsupportedSnafu,
};
use crate::metrics::{METRIC_FLOW_BATCHING_ENGINE_BULK_MARK_TIME_WINDOW, METRIC_FLOW_TASK_COUNT};
use crate::{CreateFlowArgs, Error, FlowId, TableName};

/// Batching mode Engine, responsible for driving all the batching mode tasks
///
/// TODO(discord9): determine how to configure refresh rate
pub struct BatchingEngine {
    runtime: RwLock<FlowRuntimeRegistry>,
    /// frontend client for insert request
    pub(crate) frontend_client: Arc<FrontendClient>,
    flow_metadata_manager: FlowMetadataManagerRef,
    table_meta: TableMetadataManagerRef,
    catalog_manager: CatalogManagerRef,
    query_engine: QueryEngineRef,
    /// Batching mode options for control how batching mode query works
    ///
    pub(crate) batch_opts: Arc<BatchingModeOptions>,
    execution_factory: Option<Arc<dyn crate::BatchingExecutionFactory>>,
}

#[derive(Default)]
struct FlowRuntimeRegistry {
    tasks: BTreeMap<FlowId, BatchingTask>,
    shutdown_txs: BTreeMap<FlowId, oneshot::Sender<()>>,
}

impl FlowRuntimeRegistry {
    fn insert(
        &mut self,
        flow_id: FlowId,
        task: BatchingTask,
        shutdown_tx: oneshot::Sender<()>,
    ) -> (Option<BatchingTask>, Option<oneshot::Sender<()>>) {
        let replaced = (
            self.tasks.insert(flow_id, task),
            self.shutdown_txs.insert(flow_id, shutdown_tx),
        );
        METRIC_FLOW_TASK_COUNT.set(self.tasks.len() as i64);
        replaced
    }

    fn remove(&mut self, flow_id: FlowId) -> Option<(BatchingTask, Option<oneshot::Sender<()>>)> {
        let task = self.tasks.remove(&flow_id)?;
        let shutdown_tx = self.shutdown_txs.remove(&flow_id);
        METRIC_FLOW_TASK_COUNT.set(self.tasks.len() as i64);
        Some((task, shutdown_tx))
    }

    fn remove_if_current(
        &mut self,
        flow_id: FlowId,
        task: &BatchingTask,
    ) -> (Option<BatchingTask>, Option<oneshot::Sender<()>>) {
        if self
            .tasks
            .get(&flow_id)
            .is_some_and(|current| Arc::ptr_eq(&current.state, &task.state))
        {
            let Some((removed_task, removed_shutdown_tx)) = self.remove(flow_id) else {
                return (None, None);
            };
            (Some(removed_task), removed_shutdown_tx)
        } else {
            (None, None)
        }
    }
}

impl BatchingEngine {
    pub fn new(
        frontend_client: Arc<FrontendClient>,
        query_engine: QueryEngineRef,
        flow_metadata_manager: FlowMetadataManagerRef,
        table_meta: TableMetadataManagerRef,
        catalog_manager: CatalogManagerRef,
        batch_opts: BatchingModeOptions,
    ) -> Self {
        Self::new_with_execution(
            frontend_client,
            query_engine,
            flow_metadata_manager,
            table_meta,
            catalog_manager,
            batch_opts,
            None,
        )
    }

    pub fn new_with_execution(
        frontend_client: Arc<FrontendClient>,
        query_engine: QueryEngineRef,
        flow_metadata_manager: FlowMetadataManagerRef,
        table_meta: TableMetadataManagerRef,
        catalog_manager: CatalogManagerRef,
        batch_opts: BatchingModeOptions,
        execution_factory: Option<Arc<dyn crate::BatchingExecutionFactory>>,
    ) -> Self {
        Self {
            runtime: Default::default(),
            frontend_client,
            flow_metadata_manager,
            table_meta,
            catalog_manager,
            query_engine,
            batch_opts: Arc::new(batch_opts),
            execution_factory,
        }
    }

    /// Returns the query engine this engine runs its flow SQL with.
    pub fn query_engine(&self) -> QueryEngineRef {
        self.query_engine.clone()
    }

    /// Returns last execution timestamps (millisecond) for all batching flows.
    pub async fn get_last_exec_time_map(&self) -> BTreeMap<FlowId, i64> {
        let runtime = self.runtime.read().await;
        runtime
            .tasks
            .iter()
            .filter_map(|(flow_id, task)| {
                task.last_execution_time_millis()
                    .map(|timestamp| (*flow_id, timestamp))
            })
            .collect()
    }

    /// Mark dirty time windows for batching flows.
    ///
    /// Both `timestamps` and `time_ranges` (`[start_inclusive, end_exclusive)`)
    /// in each `DirtyWindowRequest` are bare `i64`s interpreted in the source
    /// table's time index column native unit, resolved via table metadata.
    pub async fn handle_mark_dirty_time_window(
        &self,
        reqs: DirtyWindowRequests,
    ) -> Result<(), Error> {
        let table_info_mgr = self.table_meta.table_info_manager();

        let mut group_by_table_id: HashMap<u32, (Vec<i64>, Vec<api::v1::flow::TimeRange>)> =
            HashMap::new();
        for r in reqs.requests {
            let tid = TableId::from(r.table_id);
            let entry = group_by_table_id.entry(tid).or_default();
            entry.0.extend(r.timestamps);
            entry.1.extend(r.time_ranges);
        }
        let tids = group_by_table_id.keys().cloned().collect::<Vec<TableId>>();
        let table_infos =
            table_info_mgr
                .batch_get(&tids)
                .await
                .with_context(|_| TableNotFoundMetaSnafu {
                    msg: format!("Failed to get table info for table ids: {:?}", tids),
                })?;

        let group_by_table_name = group_by_table_id
            .into_iter()
            .filter_map(|(id, (timestamps, time_ranges))| {
                let table_name = table_infos.get(&id).map(|info| info.table_name());
                let Some(table_name) = table_name else {
                    warn!("Failed to get table infos for table id: {:?}", id);
                    return None;
                };
                let table_name = [
                    table_name.catalog_name,
                    table_name.schema_name,
                    table_name.table_name,
                ];
                let schema = &table_infos.get(&id).unwrap().table_info.meta.schema;
                let time_index_unit = schema.column_schemas()[schema.timestamp_index().unwrap()]
                    .data_type
                    .as_timestamp()
                    .unwrap()
                    .unit();
                Some((table_name, (timestamps, time_ranges, time_index_unit)))
            })
            .collect::<HashMap<_, _>>();

        let group_by_table_name = Arc::new(group_by_table_name);

        let tasks = self
            .runtime
            .read()
            .await
            .tasks
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let mut handles = Vec::new();

        for task in tasks {
            let src_table_names = &task.config.source_table_names;

            if src_table_names
                .iter()
                .all(|name| !group_by_table_name.contains_key(name))
            {
                continue;
            }

            let group_by_table_name = group_by_table_name.clone();
            let task = task.clone();
            let handle: JoinHandle<Result<(), Error>> = tokio::spawn(async move {
                let src_table_names = &task.config.source_table_names;
                let mut all_dirty_windows = HashSet::new();
                let mut all_dirty_ranges = Vec::new();
                let mut is_dirty = false;
                for src_table_name in src_table_names {
                    if let Some((timestamps, time_ranges, unit)) =
                        group_by_table_name.get(src_table_name)
                    {
                        let Some(expr) = &task.config.time_window_expr else {
                            is_dirty = true;
                            continue;
                        };
                        let timestamps = timestamps
                            .iter()
                            .map(|timestamp| common_time::Timestamp::new(*timestamp, *unit))
                            .collect::<Vec<_>>();
                        all_dirty_windows.extend(expr.eval_lower_bounds(&timestamps)?);
                        for time_range in time_ranges {
                            if time_range.end_exclusive <= time_range.start_inclusive {
                                warn!(
                                    "Ignoring invalid dirty time range with start_inclusive={} >= end_exclusive={}",
                                    time_range.start_inclusive, time_range.end_exclusive
                                );
                                continue;
                            }
                            let (align_start, align_end) = DirtyTimeWindows::align_time_window(
                                common_time::Timestamp::new(time_range.start_inclusive, *unit),
                                Some(common_time::Timestamp::new(time_range.end_exclusive, *unit)),
                                expr,
                            )?;
                            all_dirty_ranges.push((align_start, align_end));
                        }
                    }
                }
                let mut state = task.state.write().unwrap();
                if is_dirty {
                    state.dirty_time_windows.set_dirty();
                }
                let flow_id_label = task.config.flow_id.to_string();
                for timestamp in all_dirty_windows {
                    state.dirty_time_windows.add_window(timestamp, None);
                }
                for (start, end) in all_dirty_ranges {
                    state.dirty_time_windows.add_window(start, end);
                }

                METRIC_FLOW_BATCHING_ENGINE_BULK_MARK_TIME_WINDOW
                    .with_label_values(&[&flow_id_label])
                    .set(state.dirty_time_windows.len() as f64);
                Ok(())
            });
            handles.push(handle);
        }
        for handle in handles {
            handle.await.context(JoinTaskSnafu)??;
        }

        Ok(())
    }

    pub async fn handle_inserts_inner(
        &self,
        request: api::v1::region::InsertRequests,
    ) -> Result<(), Error> {
        let table_info_mgr = self.table_meta.table_info_manager();
        let mut group_by_table_id: HashMap<TableId, Vec<api::v1::Rows>> = HashMap::new();

        for r in request.requests {
            let tid = RegionId::from(r.region_id).table_id();
            let entry = group_by_table_id.entry(tid).or_default();
            if let Some(rows) = r.rows {
                entry.push(rows);
            }
        }

        let tids = group_by_table_id.keys().cloned().collect::<Vec<TableId>>();
        let table_infos =
            table_info_mgr
                .batch_get(&tids)
                .await
                .with_context(|_| TableNotFoundMetaSnafu {
                    msg: format!("Failed to get table info for table ids: {:?}", tids),
                })?;

        let missing_tids = tids
            .iter()
            .filter(|id| !table_infos.contains_key(id))
            .collect::<Vec<_>>();
        if !missing_tids.is_empty() {
            warn!(
                "Failed to get all the table info for table ids, expected table ids: {:?}, those table doesn't exist: {:?}",
                tids, missing_tids
            );
        }

        let group_by_table_name = group_by_table_id
            .into_iter()
            .filter_map(|(id, rows)| {
                let table_name = table_infos.get(&id).map(|info| info.table_name());
                let Some(table_name) = table_name else {
                    warn!("Failed to get table infos for table id: {:?}", id);
                    return None;
                };
                let table_name = [
                    table_name.catalog_name,
                    table_name.schema_name,
                    table_name.table_name,
                ];
                Some((table_name, rows))
            })
            .collect::<HashMap<_, _>>();

        let group_by_table_name = Arc::new(group_by_table_name);

        let tasks = self
            .runtime
            .read()
            .await
            .tasks
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let mut handles = Vec::new();
        for task in tasks {
            let src_table_names = &task.config.source_table_names;

            if src_table_names
                .iter()
                .all(|name| !group_by_table_name.contains_key(name))
            {
                continue;
            }

            let group_by_table_name = group_by_table_name.clone();
            let task = task.clone();

            let handle: JoinHandle<Result<(), Error>> = tokio::spawn(async move {
                let src_table_names = &task.config.source_table_names;

                let mut is_dirty = false;

                for src_table_name in src_table_names {
                    if let Some(entry) = group_by_table_name.get(src_table_name) {
                        let Some(expr) = &task.config.time_window_expr else {
                            is_dirty = true;
                            continue;
                        };
                        let involved_time_windows = expr.handle_rows(entry.clone()).await?;
                        let mut state = task.state.write().unwrap();
                        state
                            .dirty_time_windows
                            .add_lower_bounds(involved_time_windows.into_iter());
                    }
                }
                if is_dirty {
                    task.state.write().unwrap().dirty_time_windows.set_dirty();
                }

                Ok(())
            });
            handles.push(handle);
        }

        for handle in handles {
            match handle.await {
                Err(e) => {
                    warn!("Failed to handle inserts: {e}");
                }
                Ok(Ok(())) => (),
                Ok(Err(e)) => {
                    warn!("Failed to handle inserts: {e}");
                }
            }
        }
        Ok(())
    }
}

impl FlowStatProvider for BatchingEngine {
    async fn flow_stat(&self) -> FlowStat {
        let runtime = self.runtime.read().await;
        let mut last_exec_time_map = BTreeMap::new();
        let mut start_time_map = BTreeMap::new();

        for (flow_id, task) in runtime.tasks.iter() {
            let id = *flow_id as u32;
            if let Some(ts) = task.last_execution_time_millis() {
                last_exec_time_map.insert(id, ts);
            }
            if let Some(ts) = task.start_time_millis() {
                start_time_map.insert(id, ts);
            }
        }

        FlowStat {
            state_size: BTreeMap::new(),
            last_exec_time_map,
            start_time_map,
        }
    }
}

async fn get_table_name(
    table_info: &TableInfoManager,
    table_id: &TableId,
) -> Result<TableName, Error> {
    get_table_info(table_info, table_id).await.map(|info| {
        let name = info.table_name();
        [name.catalog_name, name.schema_name, name.table_name]
    })
}

async fn get_table_info(
    table_info: &TableInfoManager,
    table_id: &TableId,
) -> Result<TableInfoValue, Error> {
    table_info
        .get(*table_id)
        .await
        .map_err(BoxedError::new)
        .context(ExternalSnafu)?
        .with_context(|| UnexpectedSnafu {
            reason: format!("Table id = {:?}, couldn't found table name", table_id),
        })
        .map(|info| info.into_inner())
}

impl BatchingEngine {
    fn batch_opts_for_flow_options(
        &self,
        flow_options: &HashMap<String, String>,
        exact_sequence_range_required: bool,
    ) -> Result<Arc<BatchingModeOptions>, Error> {
        let mut batch_opts = (*self.batch_opts).clone();
        if let Some(enable_incremental_read) =
            flow_options.get(FLOW_EXPERIMENTAL_ENABLE_INCREMENTAL_READ_KEY)
        {
            batch_opts.experimental_enable_incremental_read = if exact_sequence_range_required {
                true
            } else {
                enable_incremental_read.parse::<bool>().map_err(|_| {
                    InvalidQuerySnafu {
                        reason: format!(
                            "Invalid flow option {FLOW_EXPERIMENTAL_ENABLE_INCREMENTAL_READ_KEY}: {enable_incremental_read}"
                        ),
                    }
                    .build()
                })?
            };
        }

        Ok(Arc::new(batch_opts))
    }

    /// Parse the per-flow `max_memory` option into the resolved byte budget
    /// carried with every query this flow issues.
    ///
    /// Meta already validates the option with the same rule
    /// ([`common_meta::ddl::create_flow::validate_max_memory_budget`]); this is
    /// defense in depth: an unparsable or non-positive value fails flow creation
    /// instead of being silently dropped.
    ///
    /// # Enterprise gating
    ///
    /// `max_memory` is an enterprise flow option. A build without the
    /// `enterprise` feature must not start the flow unbudgeted either: a flownode
    /// can be handed persisted flow options directly when it recreates flows
    /// after a restart, which bypasses the meta validator, so the option is
    /// refused with [`Error::Unsupported`] here. The refusal surfaces as that
    /// flow's recovery error instead of as a running flow whose declared limit is
    /// silently ignored.
    pub(crate) fn max_memory_bytes_for_flow_options(
        flow_options: &HashMap<String, String>,
    ) -> Result<Option<u64>, Error> {
        #[cfg(not(feature = "enterprise"))]
        {
            if flow_options.contains_key(FLOW_MAX_MEMORY_OPTION_KEY) {
                return UnsupportedSnafu {
                    reason: common_meta::ddl::create_flow::FLOW_MAX_MEMORY_UNSUPPORTED_MSG
                        .to_string(),
                }
                .fail();
            }
            Ok(None)
        }
        #[cfg(feature = "enterprise")]
        {
            let Some(value) = flow_options.get(FLOW_MAX_MEMORY_OPTION_KEY) else {
                return Ok(None);
            };
            common_meta::ddl::create_flow::validate_max_memory_budget(value)
                .map(Some)
                .map_err(|reason| InvalidQuerySnafu { reason }.build())
        }
    }

    fn table_options_enable_append_mode(extra_options: &HashMap<String, String>) -> bool {
        extra_options
            .get(APPEND_MODE_KEY)
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    }

    /// SQL flows without a usable time-window expression can only run as an
    /// explicit full-query flow, so require `EVAL INTERVAL` at creation time.
    fn ensure_sql_flow_has_twe_or_eval_interval(
        eval_interval: Option<i64>,
        has_time_window_expr: bool,
    ) -> Result<(), Error> {
        ensure!(
            eval_interval.is_some() || has_time_window_expr,
            InvalidQuerySnafu {
                reason: "SQL batching flow without a time-window expression must specify EVAL INTERVAL to run as an explicit full-query flow"
                    .to_string(),
            }
        );
        Ok(())
    }

    fn ensure_incremental_source_append_only(
        batch_opts: &BatchingModeOptions,
        table_name: &[String; 3],
        extra_options: &HashMap<String, String>,
    ) -> Result<(), Error> {
        if batch_opts.experimental_enable_incremental_read {
            ensure!(
                Self::table_options_enable_append_mode(extra_options),
                UnsupportedSnafu {
                    reason: format!(
                        "Flow incremental read requires append-only source table, but source table `{}` is not append-only. Consider setting append_mode='true' on the source table or disabling experimental_enable_incremental_read",
                        table_name.join(".")
                    ),
                }
            );
        }

        Ok(())
    }

    pub async fn create_flow_inner(&self, args: CreateFlowArgs) -> Result<Option<FlowId>, Error> {
        let CreateFlowArgs {
            flow_id,
            sink_table_name,
            source_table_ids,
            create_if_not_exists,
            or_replace,
            expire_after,
            eval_interval,
            comment: _,
            sql,
            flow_options,
            query_ctx,
            eval_schedule: eval_schedule_config,
        } = args;

        // or replace logic
        {
            let is_exist = self.runtime.read().await.tasks.contains_key(&flow_id);
            match (create_if_not_exists, or_replace, is_exist) {
                // if replace, ignore that old flow exists
                (_, true, true) => {
                    info!("Replacing flow with id={}", flow_id);
                }
                (false, false, true) => FlowAlreadyExistSnafu { id: flow_id }.fail()?,
                // already exists, and not replace, return None
                (true, false, true) => {
                    info!("Flow with id={} already exists, do nothing", flow_id);
                    return Ok(None);
                }

                // continue as normal
                (_, _, false) => (),
            }
        }

        let query_ctx = query_ctx.context({
            UnexpectedSnafu {
                reason: "Query context is None".to_string(),
            }
        })?;
        let query_ctx = Arc::new(query_ctx);
        let is_tql = is_tql(query_ctx.sql_dialect(), &sql)
            .map_err(BoxedError::new)
            .context(CreateFlowSnafu { sql: &sql })?;

        // optionally set a eval interval for the flow
        if eval_interval.is_none() && is_tql {
            InvalidQuerySnafu {
                reason: "TQL query requires EVAL INTERVAL to be set".to_string(),
            }
            .fail()?;
        }

        let flow_type = flow_options.get(FlowType::FLOW_TYPE_KEY);

        ensure!(
            match flow_type {
                None => true,
                Some(ty) if ty == FlowType::BATCHING => true,
                _ => false,
            },
            UnexpectedSnafu {
                reason: format!("Flow type is not batching nor None, got {flow_type:?}")
            }
        );

        // The meta layer validates this reserved sentinel before it reaches the
        // flownode. Derive the requirement once and pass it directly to task
        // config; query-context extensions are irrelevant.
        let exact_sequence_range_required = flow_options
            .get(FLOW_EXPERIMENTAL_ENABLE_INCREMENTAL_READ_KEY)
            .is_some_and(|value| value == FLOW_EXPERIMENTAL_ENABLE_INCREMENTAL_READ_SEQUENCE_RANGE);
        let batch_opts =
            self.batch_opts_for_flow_options(&flow_options, exact_sequence_range_required)?;
        // Resolved from this create request's flow options only, so an OR
        // REPLACE picks up the new value and never inherits the old task's.
        let max_memory_bytes = Self::max_memory_bytes_for_flow_options(&flow_options)?;

        let mut source_table_names = Vec::with_capacity(2);
        for src_id in source_table_ids {
            // also check table option to see if ttl!=instant
            let table_name = get_table_name(self.table_meta.table_info_manager(), &src_id).await?;
            let table_info = get_table_info(self.table_meta.table_info_manager(), &src_id).await?;
            ensure!(
                table_info.table_info.meta.options.ttl != Some(TimeToLive::Instant),
                UnsupportedSnafu {
                    reason: format!(
                        "Source table `{}`(id={}) has instant TTL, Instant TTL is not supported under batching mode. Consider using a TTL longer than flush interval",
                        table_name.join("."),
                        src_id
                    ),
                }
            );
            Self::ensure_incremental_source_append_only(
                &batch_opts,
                &table_name,
                &table_info.table_info.meta.options.extra_options,
            )?;

            source_table_names.push(table_name);
        }

        let (tx, rx) = oneshot::channel();

        let sink = if is_tql {
            self.catalog_manager
                .table(
                    &sink_table_name[0],
                    &sink_table_name[1],
                    &sink_table_name[2],
                    None,
                )
                .await
                .map_err(BoxedError::new)
                .context(ExternalSnafu)?
        } else {
            None
        };
        // Flows without a recorded route use the flownode default.
        let plan = if let Some(sink) = sink {
            sql_to_df_plan_for_sink(
                query_ctx.clone(),
                self.query_engine.clone(),
                &sql,
                &sink.schema(),
            )
            .await?
        } else {
            sql_to_df_plan(query_ctx.clone(), self.query_engine.clone(), &sql, false).await?
        };
        let plan = apply_df_optimizer(plan, &query_ctx).await?;

        if is_tql {
            self.check_is_tql_table(&plan, &query_ctx).await?;
        }

        let phy_expr = if !is_tql {
            let (column_name, time_window_expr, _, df_schema) = find_time_window_expr(
                &plan,
                self.query_engine.engine_state().catalog_manager().clone(),
                query_ctx.clone(),
            )
            .await?;
            time_window_expr
                .map(|expr| {
                    TimeWindowExpr::from_expr(
                        &expr,
                        &column_name,
                        &df_schema,
                        &self.query_engine.engine_state().session_state(),
                    )
                })
                .transpose()?
        } else {
            // tql control by `EVAL INTERVAL`, no need to find time window expr
            None
        };

        debug!(
            "Flow id={}, found time window expr={}",
            flow_id,
            phy_expr
                .as_ref()
                .map(|phy_expr| phy_expr.to_string())
                .unwrap_or("None".to_string())
        );

        if !is_tql {
            Self::ensure_sql_flow_has_twe_or_eval_interval(eval_interval, phy_expr.is_some())?;
        }

        // Compute typed EvalSchedule from FlowScheduleConfig.
        let eval_schedule = {
            let interval = eval_interval;
            let config = eval_schedule_config.as_ref();
            match EvalSchedule::from_config(interval, config) {
                Ok(s) => s,
                Err(e) => {
                    return UnexpectedSnafu {
                        reason: format!(
                            "Failed to build eval schedule for flow {}: {}",
                            flow_id, e
                        ),
                    }
                    .fail();
                }
            }
        };

        let task_args = TaskArgs {
            flow_id,
            query: &sql,
            plan,
            time_window_expr: phy_expr,
            expire_after,
            sink_table_name,
            source_table_names,
            query_ctx,
            catalog_manager: self.catalog_manager.clone(),
            shutdown_rx: rx,
            batch_opts,
            flow_eval_interval: eval_interval.map(|secs| Duration::from_secs(secs as u64)),
            eval_schedule,
            max_memory_bytes,
        };

        let allow_sink_create = flow_options
            .get(common_meta::ddl::create_flow::INTERNAL_ALLOW_SINK_CREATE_KEY)
            .map(String::as_str)
            != Some("false");
        let task = BatchingTask::try_new_with_exact_sequence_range_required(
            task_args,
            exact_sequence_range_required,
        )?
        .with_allow_sink_create(allow_sink_create);

        if task.config.exact_sequence_range_required {
            ensure!(
                task.sequence_range_capable().await?,
                UnsupportedSnafu {
                    reason: format!(
                        "Flow {flow_id} requires exact sequence-range reads, but a source table lacks the Mito preserve_row_sequence capability"
                    ),
                }
            );
        }

        let engine = self.query_engine.clone();
        let frontend = self.frontend_client.clone();

        // Create the sink before asking an optional extension to own execution.
        // The default path retains the OSS schema validation.
        let table = task.check_or_create_sink_table(&engine, &frontend).await?;
        let execution = if let Some(factory) = &self.execution_factory {
            factory.create(&task, table, &engine, &frontend).await?
        } else {
            None
        };
        if execution.is_none() {
            task.validate_sink_table_schema(&engine).await?;
        }
        let task = task.with_execution(execution);
        let task_inner = task.clone();

        let (start_tx, start_rx) = oneshot::channel();

        // TODO(discord9): use time wheel or what for better
        let handle = common_runtime::spawn_global(async move {
            if start_rx.await.is_ok() {
                task_inner.start_executing_loop(engine, frontend).await;
            }
        });
        task.state.write().unwrap().task_handle = Some(handle);
        let task_for_rollback = task.clone();

        // Only replace here, not earlier, because we want the old one intact if
        // something went wrong before this line. Keep the task and shutdown
        // sender in one registry lock so create/remove can't observe one
        // without the other.
        let (replaced_old_task_opt, replaced_old_shutdown_tx) = {
            let mut runtime = self.runtime.write().await;

            let is_exist = runtime.tasks.contains_key(&flow_id);
            match (create_if_not_exists, or_replace, is_exist) {
                (_, true, true) => {
                    info!(
                        "Replacing flow with id={} after final registry check",
                        flow_id
                    );
                }
                (false, false, true) => {
                    abort_flow_task(flow_id, Some(task), "unregistered");
                    return FlowAlreadyExistSnafu { id: flow_id }.fail();
                }
                (true, false, true) => {
                    info!(
                        "Flow with id={} already exists at final registry check, do nothing",
                        flow_id
                    );
                    abort_flow_task(flow_id, Some(task), "unregistered");
                    return Ok(None);
                }
                (_, _, false) => (),
            }

            runtime.insert(flow_id, task, tx)
        };

        notify_flow_shutdown(flow_id, replaced_old_shutdown_tx, "replaced");
        abort_flow_task(flow_id, replaced_old_task_opt, "replaced");
        if start_tx.send(()).is_err() {
            self.rollback_flow_runtime_if_current(flow_id, &task_for_rollback)
                .await;
            UnexpectedSnafu {
                reason: format!("Failed to start flow {flow_id} due to task already dropped"),
            }
            .fail()?;
        }

        Ok(Some(flow_id))
    }

    async fn check_is_tql_table(
        &self,
        query: &LogicalPlan,
        query_ctx: &QueryContext,
    ) -> Result<(), Error> {
        struct CollectTableRef {
            table_refs: HashSet<datafusion_common::TableReference>,
        }

        impl TreeNodeVisitor<'_> for CollectTableRef {
            type Node = LogicalPlan;
            fn f_down(
                &mut self,
                node: &Self::Node,
            ) -> datafusion_common::Result<TreeNodeRecursion> {
                if let LogicalPlan::TableScan(scan) = node {
                    self.table_refs.insert(scan.table_name.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            }
        }
        let mut table_refs = CollectTableRef {
            table_refs: HashSet::new(),
        };
        query
            .visit_with_subqueries(&mut table_refs)
            .context(DatafusionSnafu {
                context: "Checking if all source tables are TQL tables",
            })?;

        let default_catalog = query_ctx.current_catalog();
        let default_schema = query_ctx.current_schema();
        let default_schema = &default_schema;

        for table_ref in table_refs.table_refs {
            let table_ref = match &table_ref {
                datafusion_common::TableReference::Bare { table } => {
                    TableReference::full(default_catalog, default_schema, table)
                }
                datafusion_common::TableReference::Partial { schema, table } => {
                    TableReference::full(default_catalog, schema, table)
                }
                datafusion_common::TableReference::Full {
                    catalog,
                    schema,
                    table,
                } => TableReference::full(catalog, schema, table),
            };

            let table_id = self
                .table_meta
                .table_name_manager()
                .get(table_ref.into())
                .await
                .map_err(BoxedError::new)
                .context(ExternalSnafu)?
                .with_context(|| UnexpectedSnafu {
                    reason: format!("Failed to get table id for table: {}", table_ref),
                })?
                .table_id();
            let table_info =
                get_table_info(self.table_meta.table_info_manager(), &table_id).await?;
            // first check if it's only one f64 value column
            let value_cols = table_info
                .table_info
                .meta
                .schema
                .column_schemas()
                .iter()
                .filter(|col| col.data_type == ConcreteDataType::float64_datatype())
                .collect::<Vec<_>>();
            ensure!(
                value_cols.len() == 1,
                InvalidQuerySnafu {
                    reason: format!(
                        "TQL query only supports one f64 value column, table `{}`(id={}) has {} f64 value columns, columns are: {:?}",
                        table_ref,
                        table_id,
                        value_cols.len(),
                        value_cols
                    ),
                }
            );
            // TODO(discord9): do need to check rest columns is string and is tag column?
            let pk_idxs = table_info
                .table_info
                .meta
                .primary_key_indices
                .iter()
                .collect::<HashSet<_>>();

            for (idx, col) in table_info
                .table_info
                .meta
                .schema
                .column_schemas()
                .iter()
                .enumerate()
            {
                if is_metric_engine_internal_column(&col.name) {
                    continue;
                }
                // three cases:
                // 1. val column
                // 2. timestamp column
                // 3. tag column (string)

                let is_pk: bool = pk_idxs.contains(&&idx);

                ensure!(
                    col.data_type == ConcreteDataType::float64_datatype()
                        || col.data_type.is_timestamp()
                        || (col.data_type == ConcreteDataType::string_datatype() && is_pk),
                    InvalidQuerySnafu {
                        reason: format!(
                            "TQL query only supports f64 value column, timestamp column and string tag columns, table `{}`(id={}) has column `{}` with type {:?} which is not supported",
                            table_ref, table_id, col.name, col.data_type
                        ),
                    }
                );
            }
        }
        Ok(())
    }

    pub async fn remove_flow_inner(&self, flow_id: FlowId) -> Result<(), Error> {
        let (task, shutdown_tx) = {
            let mut runtime = self.runtime.write().await;
            let Some((task, shutdown_tx)) = runtime.remove(flow_id) else {
                warn!("Flow {flow_id} not found in tasks");
                FlowNotFoundSnafu { id: flow_id }.fail()?
            };
            (task, shutdown_tx)
        };

        let had_shutdown_tx = notify_flow_shutdown(flow_id, shutdown_tx, "removed");
        abort_flow_task(flow_id, Some(task), "removed");

        if !had_shutdown_tx {
            UnexpectedSnafu {
                reason: format!("Can't found shutdown tx for flow {flow_id}"),
            }
            .fail()?
        }

        Ok(())
    }

    /// Only flush the dirty windows of the flow task with given flow id, by running the query on it.
    /// As flush the whole time range is usually prohibitively expensive.
    pub async fn flush_flow_inner(&self, flow_id: FlowId) -> Result<usize, Error> {
        debug!("Try flush flow {flow_id}");
        // need to wait a bit to ensure previous mirror insert is handled
        // this is only useful for the case when we are flushing the flow right after inserting data into it
        // TODO(discord9): find a better way to ensure the data is ready, maybe inform flownode from frontend?
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let task = self.runtime.read().await.tasks.get(&flow_id).cloned();
        let task = task.with_context(|| FlowNotFoundSnafu { id: flow_id })?;

        let res = task
            .execute_once_serialized(
                &self.query_engine,
                &self.frontend_client,
                Some(DRAIN_ALL_WINDOWS),
            )
            .await?;

        let affected_rows = res.map(|(r, _)| r).unwrap_or_default();
        debug!(
            "Successfully flush flow {flow_id}, affected rows={}",
            affected_rows
        );
        Ok(affected_rows)
    }

    /// Determine if the batching mode flow task exists with given flow id
    pub async fn flow_exist_inner(&self, flow_id: FlowId) -> bool {
        self.runtime.read().await.tasks.contains_key(&flow_id)
    }

    async fn rollback_flow_runtime_if_current(&self, flow_id: FlowId, task: &BatchingTask) {
        let (removed_task, removed_shutdown_tx) = {
            let mut runtime = self.runtime.write().await;
            runtime.remove_if_current(flow_id, task)
        };

        notify_flow_shutdown(flow_id, removed_shutdown_tx, "rolled back");
        abort_flow_task(flow_id, removed_task, "rolled back");
    }
}

fn notify_flow_shutdown(flow_id: FlowId, tx: Option<oneshot::Sender<()>>, action: &str) -> bool {
    let Some(tx) = tx else {
        return false;
    };

    if tx.send(()).is_err() {
        warn!(
            "Fail to shutdown {action} flow {flow_id} due to receiver already dropped, maybe flow {flow_id} is already dropped?"
        );
    }

    true
}

fn abort_flow_task(flow_id: FlowId, task: Option<BatchingTask>, action: &str) -> bool {
    let Some(task) = task else {
        return false;
    };

    task.stop_execution();

    if let Some(handle) = task.state.write().unwrap().task_handle.take() {
        handle.abort();
        debug!("Aborted {action} flow task {flow_id}");
        return true;
    }

    false
}

impl FlowEngine for BatchingEngine {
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
        Ok(self.flow_exist_inner(flow_id).await)
    }
    async fn list_flows(&self) -> Result<impl IntoIterator<Item = FlowId>, Error> {
        Ok(self
            .runtime
            .read()
            .await
            .tasks
            .keys()
            .cloned()
            .collect::<Vec<_>>())
    }
    async fn handle_flow_inserts(
        &self,
        request: api::v1::region::InsertRequests,
    ) -> Result<(), Error> {
        self.handle_inserts_inner(request).await
    }
    async fn handle_mark_window_dirty(
        &self,
        req: api::v1::flow::DirtyWindowRequests,
    ) -> Result<(), Error> {
        self.handle_mark_dirty_time_window(req).await
    }
}

#[cfg(test)]
mod tests {
    use crate::batching_mode::utils::sql_to_df_plan;
    use api::v1::flow::{DirtyWindowRequest, TimeRange};
    use catalog::RegisterTableRequest;
    use catalog::memory::{MemoryCatalogManager, new_memory_catalog_manager};
    use common_meta::key::TableMetadataManager;
    use common_meta::key::flow::FlowMetadataManager;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::key::test_utils::new_test_table_info_with_name;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_recordbatch::RecordBatch;
    use common_time::timestamp::TimeUnit;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{TimestampMillisecondVector, UInt32Vector, VectorRef};
    use query::options::QueryOptions;
    use session::context::QueryContext;
    use tokio::sync::Notify;

    use super::*;
    use crate::ExecuteOnceOutcome;
    use crate::test_utils::create_test_query_engine;

    struct DropNotify(Option<oneshot::Sender<()>>);

    impl Drop for DropNotify {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }

    /// `max_memory` is resolved from the flow options at creation time; an
    /// absent option yields no budget, an unparsable or non-positive value
    /// fails creation instead of silently dropping the limit.
    #[cfg(feature = "enterprise")]
    #[test]
    fn test_max_memory_bytes_for_flow_options() {
        assert_eq!(
            BatchingEngine::max_memory_bytes_for_flow_options(&HashMap::new()).unwrap(),
            None
        );

        for (value, expected) in [
            ("512MB", 536_870_912_u64),
            ("512MiB", 536_870_912),
            ("1073741824", 1_073_741_824),
            ("1GB", 1_073_741_824),
        ] {
            assert_eq!(
                BatchingEngine::max_memory_bytes_for_flow_options(&HashMap::from([(
                    FLOW_MAX_MEMORY_OPTION_KEY.to_string(),
                    value.to_string(),
                )]))
                .unwrap(),
                Some(expected),
                "unexpected byte budget for {value}"
            );
        }

        for value in ["not-a-size", "0", "0B", "-1MB"] {
            let err = BatchingEngine::max_memory_bytes_for_flow_options(&HashMap::from([(
                FLOW_MAX_MEMORY_OPTION_KEY.to_string(),
                value.to_string(),
            )]))
            .unwrap_err();
            assert!(
                matches!(err, Error::InvalidQuery { .. }),
                "unexpected error for {value}: {err:?}"
            );
        }
    }

    /// A default build does not support the enterprise-only `max_memory` option:
    /// an absent option still yields no budget, a declared one is refused instead
    /// of dropping the limit.
    #[cfg(not(feature = "enterprise"))]
    #[test]
    fn test_max_memory_bytes_for_flow_options_requires_enterprise() {
        assert_eq!(
            BatchingEngine::max_memory_bytes_for_flow_options(&HashMap::new()).unwrap(),
            None
        );

        for value in ["512MB", "not-a-size", "0"] {
            let err = BatchingEngine::max_memory_bytes_for_flow_options(&HashMap::from([(
                FLOW_MAX_MEMORY_OPTION_KEY.to_string(),
                value.to_string(),
            )]))
            .unwrap_err();
            assert!(
                matches!(err, Error::Unsupported { .. }),
                "unexpected error for {value}: {err:?}"
            );
            assert_eq!(
                "Unsupported: flow option `max_memory` requires the enterprise edition",
                err.to_string()
            );
        }
    }

    /// The flownode can be handed persisted flow options directly - flow recovery
    /// recreates each flow from its `FlowInfoValue.options` - so the create path
    /// itself must refuse the unsupported option rather than start the flow
    /// without its budget.
    #[cfg(not(feature = "enterprise"))]
    #[tokio::test]
    async fn test_create_flow_rejects_max_memory_on_default_build() {
        let engine = new_test_engine().await;
        let mut args = flow_create_args(11, "max_memory_rejected");
        args.flow_options
            .insert(FLOW_MAX_MEMORY_OPTION_KEY.to_string(), "512MB".to_string());

        let err = engine.create_flow_inner(args).await.unwrap_err();
        assert!(
            matches!(err, Error::Unsupported { .. }),
            "unexpected error: {err:?}"
        );
        assert_eq!(
            "Unsupported: flow option `max_memory` requires the enterprise edition",
            err.to_string()
        );
    }

    async fn new_test_engine() -> BatchingEngine {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let table_meta = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        table_meta.init().await.unwrap();
        let flow_meta = Arc::new(FlowMetadataManager::new(kv_backend));
        let catalog_manager = new_memory_catalog_manager().unwrap();
        let query_engine = create_test_query_engine();
        let (frontend_client, _handler) =
            FrontendClient::from_empty_grpc_handler(QueryOptions::default());

        BatchingEngine::new(
            Arc::new(frontend_client),
            query_engine,
            flow_meta,
            table_meta,
            catalog_manager,
            BatchingModeOptions::default(),
        )
    }

    async fn new_test_engine_with_execution(
        execution_factory: Option<Arc<dyn crate::BatchingExecutionFactory>>,
    ) -> BatchingEngine {
        new_test_engine_with_execution_and_options(execution_factory, None).await
    }

    async fn new_test_engine_with_execution_and_options(
        execution_factory: Option<Arc<dyn crate::BatchingExecutionFactory>>,
        query_options: Option<QueryOptions>,
    ) -> BatchingEngine {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let table_meta = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        table_meta.init().await.unwrap();
        let flow_meta = Arc::new(FlowMetadataManager::new(kv_backend));
        let query_engine = match query_options {
            Some(query_options) => query::QueryEngineFactory::new(
                new_memory_catalog_manager().unwrap(),
                None,
                None,
                None,
                None,
                false,
                query_options,
            )
            .query_engine(),
            None => create_test_query_engine(),
        };
        let catalog_manager = query_engine.engine_state().catalog_manager().clone();
        let (frontend_client, _handler) =
            FrontendClient::from_empty_grpc_handler(QueryOptions::default());

        let engine = BatchingEngine::new_with_execution(
            Arc::new(frontend_client),
            query_engine,
            flow_meta,
            table_meta,
            catalog_manager,
            BatchingModeOptions::default(),
            execution_factory,
        );
        engine
            .table_meta
            .create_table_metadata(
                new_test_table_info_with_name(1, "numbers_with_ts"),
                TableRouteValue::physical(vec![]),
                HashMap::new(),
            )
            .await
            .unwrap();
        engine
    }

    fn register_sink_with_schema(engine: &BatchingEngine, name: &str) {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), false),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        ]));
        let recordbatch = RecordBatch::new(
            schema,
            vec![
                Arc::new(UInt32Vector::from_slice([1_u32])) as VectorRef,
                Arc::new(TimestampMillisecondVector::from_slice([0_i64])) as VectorRef,
            ],
        )
        .unwrap();
        engine
            .catalog_manager
            .as_any()
            .downcast_ref::<MemoryCatalogManager>()
            .unwrap()
            .register_table_sync(RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "public".to_string(),
                table_name: name.to_string(),
                table_id: 9000,
                table: table::test_util::MemTable::table(name, recordbatch),
            })
            .unwrap();
    }

    fn register_number_only_sink(engine: &BatchingEngine, name: &str) {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "number",
            ConcreteDataType::uint32_datatype(),
            false,
        )]));
        let recordbatch = RecordBatch::new(
            schema,
            vec![Arc::new(UInt32Vector::from_slice([1_u32])) as VectorRef],
        )
        .unwrap();
        engine
            .catalog_manager
            .as_any()
            .downcast_ref::<MemoryCatalogManager>()
            .unwrap()
            .register_table_sync(RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "public".to_string(),
                table_name: name.to_string(),
                table_id: 9001,
                table: table::test_util::MemTable::table(name, recordbatch),
            })
            .unwrap();
    }

    fn flow_create_args(flow_id: FlowId, sink: &str) -> CreateFlowArgs {
        CreateFlowArgs {
            flow_id,
            sink_table_name: [
                "greptime".to_string(),
                "public".to_string(),
                sink.to_string(),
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
        }
    }

    struct TestExecution {
        manual_calls: std::sync::atomic::AtomicUsize,
        stops: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl crate::BatchingExecution for TestExecution {
        async fn execute_once(
            self: Arc<Self>,
            _guard: crate::BatchingExecutionGuard,
            task: &BatchingTask,
            _engine: &QueryEngineRef,
            _frontend: &Arc<FrontendClient>,
            _max_window_cnt: Option<usize>,
        ) -> ExecuteOnceOutcome {
            if task
                .state
                .read()
                .unwrap()
                .query_ctx
                .extension(query::options::FLOW_SCHEDULED_TIME_MILLIS)
                .is_none()
            {
                self.manual_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            ExecuteOnceOutcome {
                new_query: None,
                result: Ok(None),
            }
        }

        fn stop(&self) {
            self.stops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    type TestExecutionResult = crate::Result<Option<Arc<dyn crate::BatchingExecution>>>;

    struct TestExecutionFactory {
        entered: Option<Arc<Notify>>,
        release: Option<Arc<Notify>>,
        result: std::sync::Mutex<Option<TestExecutionResult>>,
    }

    #[async_trait::async_trait]
    impl crate::BatchingExecutionFactory for TestExecutionFactory {
        async fn create(
            &self,
            _task: &BatchingTask,
            _sink: table::TableRef,
            _engine: &QueryEngineRef,
            _frontend: &Arc<FrontendClient>,
        ) -> crate::Result<Option<Arc<dyn crate::BatchingExecution>>> {
            if let Some(entered) = &self.entered {
                entered.notify_one();
            }
            if let Some(release) = &self.release {
                release.notified().await;
            }
            self.result
                .lock()
                .unwrap()
                .take()
                .expect("execution factory should only be called once")
        }
    }

    #[tokio::test]
    async fn test_execution_factory_finishes_before_task_publication() {
        const GATE_TIMEOUT: Duration = Duration::from_secs(1);

        let execution = Arc::new(TestExecution {
            manual_calls: Default::default(),
            stops: Default::default(),
        });
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let factory = Arc::new(TestExecutionFactory {
            entered: Some(entered.clone()),
            release: Some(release.clone()),
            result: std::sync::Mutex::new(Some(Ok(Some(execution.clone())))),
        });
        let engine = Arc::new(new_test_engine_with_execution(Some(factory)).await);
        register_sink_with_schema(&engine, "factory_sink");

        let entered_wait = entered.notified();
        let mut args = flow_create_args(6, "factory_sink");
        args.eval_interval = Some(86_400);
        let mut create = tokio::spawn({
            let engine = engine.clone();
            async move { engine.create_flow_inner(args).await }
        });
        if tokio::time::timeout(GATE_TIMEOUT, entered_wait)
            .await
            .is_err()
        {
            release.notify_one();
            if tokio::time::timeout(GATE_TIMEOUT, &mut create)
                .await
                .is_err()
            {
                create.abort();
            }
            panic!("execution factory should be entered");
        }
        let unpublished = {
            let runtime = engine.runtime.read().await;
            !runtime.tasks.contains_key(&6) && !runtime.shutdown_txs.contains_key(&6)
        };

        release.notify_one();
        assert!(unpublished);
        let created = tokio::time::timeout(GATE_TIMEOUT, &mut create)
            .await
            .expect("flow creation should finish after factory release");
        created.unwrap().unwrap();
        assert!(engine.flow_exist_inner(6).await);
        let calls_before_flush = execution
            .manual_calls
            .load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(engine.flush_flow_inner(6).await.unwrap(), 0);
        assert_eq!(
            execution
                .manual_calls
                .load(std::sync::atomic::Ordering::SeqCst),
            calls_before_flush + 1
        );
        engine.remove_flow_inner(6).await.unwrap();
    }

    #[tokio::test]
    async fn test_execution_factory_result_controls_sink_validation_and_publication() {
        let no_factory_engine = new_test_engine_with_execution(None).await;
        register_number_only_sink(&no_factory_engine, "no_factory_sink");
        assert!(
            no_factory_engine
                .create_flow_inner(flow_create_args(7, "no_factory_sink"))
                .await
                .is_err()
        );
        assert!(!no_factory_engine.flow_exist_inner(7).await);

        let declined_engine =
            new_test_engine_with_execution(Some(Arc::new(TestExecutionFactory {
                entered: None,
                release: None,
                result: std::sync::Mutex::new(Some(Ok(None))),
            })))
            .await;
        register_number_only_sink(&declined_engine, "declined_factory_sink");
        assert!(
            declined_engine
                .create_flow_inner(flow_create_args(8, "declined_factory_sink"))
                .await
                .is_err()
        );
        assert!(!declined_engine.flow_exist_inner(8).await);

        let accepted_engine =
            new_test_engine_with_execution(Some(Arc::new(TestExecutionFactory {
                entered: None,
                release: None,
                result: std::sync::Mutex::new(Some(Ok(Some(Arc::new(TestExecution {
                    manual_calls: Default::default(),
                    stops: Default::default(),
                }))))),
            })))
            .await;
        register_number_only_sink(&accepted_engine, "accepted_factory_sink");
        accepted_engine
            .create_flow_inner(flow_create_args(9, "accepted_factory_sink"))
            .await
            .unwrap();
        assert!(accepted_engine.flow_exist_inner(9).await);
        accepted_engine.remove_flow_inner(9).await.unwrap();

        let error_engine = new_test_engine_with_execution(Some(Arc::new(TestExecutionFactory {
            entered: None,
            release: None,
            result: std::sync::Mutex::new(Some(
                UnexpectedSnafu {
                    reason: "test execution factory failure".to_string(),
                }
                .fail(),
            )),
        })))
        .await;
        register_sink_with_schema(&error_engine, "error_factory_sink");
        assert!(
            error_engine
                .create_flow_inner(flow_create_args(10, "error_factory_sink"))
                .await
                .is_err()
        );
        assert!(!error_engine.flow_exist_inner(10).await);
    }

    #[tokio::test]
    async fn test_flow_option_overrides_incremental_read_switch() {
        let engine = new_test_engine().await;

        let default_opts = engine
            .batch_opts_for_flow_options(&HashMap::new(), false)
            .unwrap();
        assert!(!default_opts.experimental_enable_incremental_read);

        let enabled_opts = engine
            .batch_opts_for_flow_options(
                &HashMap::from([(
                    FLOW_EXPERIMENTAL_ENABLE_INCREMENTAL_READ_KEY.to_string(),
                    "true".to_string(),
                )]),
                false,
            )
            .unwrap();
        assert!(enabled_opts.experimental_enable_incremental_read);

        let exact_opts = engine
            .batch_opts_for_flow_options(
                &HashMap::from([(
                    FLOW_EXPERIMENTAL_ENABLE_INCREMENTAL_READ_KEY.to_string(),
                    FLOW_EXPERIMENTAL_ENABLE_INCREMENTAL_READ_SEQUENCE_RANGE.to_string(),
                )]),
                true,
            )
            .unwrap();
        assert!(exact_opts.experimental_enable_incremental_read);
    }

    #[test]
    fn test_table_options_enable_append_mode() {
        assert!(!BatchingEngine::table_options_enable_append_mode(
            &HashMap::new()
        ));
        assert!(!BatchingEngine::table_options_enable_append_mode(
            &HashMap::from([(APPEND_MODE_KEY.to_string(), "false".to_string())])
        ));
        assert!(BatchingEngine::table_options_enable_append_mode(
            &HashMap::from([(APPEND_MODE_KEY.to_string(), "TRUE".to_string())])
        ));
    }

    #[test]
    fn test_sql_flow_requires_time_window_or_eval_interval() {
        BatchingEngine::ensure_sql_flow_has_twe_or_eval_interval(None, true)
            .expect("SQL flow with a time-window expression should be accepted");
        BatchingEngine::ensure_sql_flow_has_twe_or_eval_interval(Some(10), false).expect(
            "SQL flow with EVAL INTERVAL should be accepted as an explicit full-query flow",
        );

        let err = BatchingEngine::ensure_sql_flow_has_twe_or_eval_interval(None, false)
            .expect_err("SQL flow without a time-window expression or EVAL INTERVAL should fail");
        assert!(matches!(err, Error::InvalidQuery { .. }), "{err}");
        assert!(
            err.to_string().contains("must specify EVAL INTERVAL"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_complex_sql_without_eval_interval_is_rejected_as_no_twe() {
        let query_engine = create_test_query_engine();
        let ctx = QueryContext::arc();
        let plan = sql_to_df_plan(
            ctx.clone(),
            query_engine.clone(),
            r#"
SELECT
    l.number,
    date_bin('5 minutes', l.ts) AS time_window
FROM numbers_with_ts l
JOIN numbers_with_ts r ON l.number = r.number
GROUP BY l.number, time_window
"#,
            true,
        )
        .await
        .unwrap();

        let (_, time_window_expr, _, _) = find_time_window_expr(
            &plan,
            query_engine.engine_state().catalog_manager().clone(),
            ctx,
        )
        .await
        .unwrap();
        assert!(
            time_window_expr.is_none(),
            "complex SQL should be classified as having no safe TWE"
        );

        BatchingEngine::ensure_sql_flow_has_twe_or_eval_interval(Some(10), false)
            .expect("complex SQL can run as an explicit full-query flow when EVAL INTERVAL is set");
        let err = BatchingEngine::ensure_sql_flow_has_twe_or_eval_interval(None, false)
            .expect_err("complex SQL without EVAL INTERVAL should fail creation");
        assert!(matches!(err, Error::InvalidQuery { .. }), "{err}");
    }

    #[test]
    fn test_incremental_source_append_only_enforcement() {
        let table_name = [
            "greptime".to_string(),
            "public".to_string(),
            "numbers".to_string(),
        ];
        let disabled_opts = BatchingModeOptions::default();
        let enabled_opts = BatchingModeOptions {
            experimental_enable_incremental_read: true,
            ..Default::default()
        };
        let non_append_options = HashMap::new();
        let append_options = HashMap::from([(APPEND_MODE_KEY.to_string(), "true".to_string())]);

        BatchingEngine::ensure_incremental_source_append_only(
            &disabled_opts,
            &table_name,
            &non_append_options,
        )
        .expect("disabled incremental read should not require append-only source");
        BatchingEngine::ensure_incremental_source_append_only(
            &enabled_opts,
            &table_name,
            &append_options,
        )
        .expect("append-only source should be accepted when incremental read is enabled");

        let err = BatchingEngine::ensure_incremental_source_append_only(
            &enabled_opts,
            &table_name,
            &non_append_options,
        )
        .expect_err("non-append source should be rejected when incremental read is enabled");
        assert!(
            err.to_string()
                .contains("Flow incremental read requires append-only source table"),
            "{err}"
        );
    }

    async fn new_test_task(flow_id: FlowId) -> (BatchingTask, oneshot::Sender<()>) {
        new_test_task_for_source(flow_id, "numbers_with_ts", None).await
    }

    async fn new_test_task_with_time_window_expr(
        flow_id: FlowId,
        time_window_expr: Option<TimeWindowExpr>,
    ) -> (BatchingTask, oneshot::Sender<()>) {
        new_test_task_for_source(flow_id, "numbers_with_ts", time_window_expr).await
    }

    fn test_table_info_with_ts_unit(
        table_id: TableId,
        table_name: &str,
        unit: TimeUnit,
    ) -> table::metadata::TableInfo {
        use datatypes::schema::{ColumnSchema, SchemaBuilder};
        use table::metadata::{TableInfoBuilder, TableMetaBuilder};

        let ts_type = match unit {
            TimeUnit::Second => ConcreteDataType::timestamp_second_datatype(),
            TimeUnit::Millisecond => ConcreteDataType::timestamp_millisecond_datatype(),
            TimeUnit::Microsecond => ConcreteDataType::timestamp_microsecond_datatype(),
            TimeUnit::Nanosecond => ConcreteDataType::timestamp_nanosecond_datatype(),
        };
        let column_schemas = vec![
            ColumnSchema::new("col1", ConcreteDataType::int32_datatype(), true),
            ColumnSchema::new("ts", ts_type, false).with_time_index(true),
        ];
        let schema = SchemaBuilder::try_from(column_schemas)
            .unwrap()
            .build()
            .unwrap();
        let meta = TableMetaBuilder::empty()
            .schema(Arc::new(schema))
            .primary_key_indices(vec![0])
            .engine("engine")
            .next_column_id(3)
            .build()
            .unwrap();
        TableInfoBuilder::default()
            .table_id(table_id)
            .table_version(0)
            .name(table_name)
            .catalog_name("greptime")
            .schema_name("public")
            .meta(meta)
            .build()
            .unwrap()
    }

    /// A 5-second `date_bin` time window expr over the test table's `ts` column.
    async fn test_time_window_expr() -> TimeWindowExpr {
        let query_engine = create_test_query_engine();
        let ctx = QueryContext::arc();
        let plan = sql_to_df_plan(
            ctx.clone(),
            query_engine.clone(),
            "SELECT date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window",
            true,
        )
        .await
        .unwrap();
        let (column_name, time_window_expr, _, df_schema) = find_time_window_expr(
            &plan,
            query_engine.engine_state().catalog_manager().clone(),
            ctx,
        )
        .await
        .unwrap();
        TimeWindowExpr::from_expr(
            &time_window_expr.unwrap(),
            &column_name,
            &df_schema,
            &query_engine.engine_state().session_state(),
        )
        .unwrap()
    }

    async fn new_test_task_for_source(
        flow_id: FlowId,
        source_table_name: &str,
        time_window_expr: Option<TimeWindowExpr>,
    ) -> (BatchingTask, oneshot::Sender<()>) {
        let query_engine = create_test_query_engine();
        let ctx = QueryContext::arc();
        let plan = sql_to_df_plan(
            ctx.clone(),
            query_engine.clone(),
            "SELECT number, ts FROM numbers_with_ts",
            true,
        )
        .await
        .unwrap();
        let (tx, rx) = oneshot::channel();

        let task = BatchingTask::try_new(TaskArgs {
            flow_id,
            query: "SELECT number, ts FROM numbers_with_ts",
            plan,
            time_window_expr,
            expire_after: None,
            sink_table_name: [
                "greptime".to_string(),
                "public".to_string(),
                "sink".to_string(),
            ],
            source_table_names: vec![[
                "greptime".to_string(),
                "public".to_string(),
                source_table_name.to_string(),
            ]],
            query_ctx: ctx,
            catalog_manager: query_engine.engine_state().catalog_manager().clone(),
            shutdown_rx: rx,
            batch_opts: Arc::new(BatchingModeOptions::default()),
            flow_eval_interval: None,
            eval_schedule: None,
            max_memory_bytes: None,
        })
        .unwrap();

        (task, tx)
    }

    #[tokio::test]
    async fn test_handle_mark_dirty_time_window_with_time_ranges() {
        let engine = new_test_engine().await;

        // Register the source table info so the engine can resolve the table
        // name and the time index unit (millisecond).
        let mut table_info = new_test_table_info_with_name(1, "numbers_with_ts");
        table_info.catalog_name = "greptime".to_string();
        table_info.schema_name = "public".to_string();
        engine
            .table_meta
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(vec![]),
                HashMap::new(),
            )
            .await
            .unwrap();

        // Build a task with a 5-second time window expr.
        let (task, shutdown_tx) =
            new_test_task_with_time_window_expr(1, Some(test_time_window_expr().await)).await;
        let task_identity = task.clone();
        engine.runtime.write().await.insert(1, task, shutdown_tx);

        engine
            .handle_mark_dirty_time_window(DirtyWindowRequests {
                requests: vec![DirtyWindowRequest {
                    table_id: 1,
                    timestamps: vec![],
                    time_ranges: vec![
                        // [3s, 11s) aligns to window start 0s and window end 15s.
                        TimeRange {
                            start_inclusive: 3_000,
                            end_exclusive: 11_000,
                        },
                        // Empty and reversed ranges are invalid and skipped.
                        TimeRange {
                            start_inclusive: 5_000,
                            end_exclusive: 5_000,
                        },
                        TimeRange {
                            start_inclusive: 9_000,
                            end_exclusive: 4_000,
                        },
                    ],
                }],
            })
            .await
            .unwrap();

        let state = task_identity.state.read().unwrap();
        assert_eq!(1, state.dirty_time_windows.len());
        assert_eq!(
            Duration::from_secs(15),
            state.dirty_time_windows.window_size()
        );
    }

    /// Dirty timestamps and time ranges are interpreted in the source table's
    /// time index native unit. The same physical range [3s, 11s) expressed in
    /// second/millisecond/microsecond/nanosecond units must align to the same
    /// dirty window [0s, 15s).
    #[tokio::test]
    async fn test_handle_mark_dirty_time_window_time_index_units() {
        let engine = new_test_engine().await;

        let cases = [
            (TimeUnit::Second, 1u32, "t_sec", 3i64, 11i64),
            (TimeUnit::Millisecond, 2, "t_ms", 3_000, 11_000),
            (TimeUnit::Microsecond, 3, "t_us", 3_000_000, 11_000_000),
            (
                TimeUnit::Nanosecond,
                4,
                "t_ns",
                3_000_000_000,
                11_000_000_000,
            ),
        ];

        let mut task_identities = vec![];
        let mut requests = vec![];
        for (unit, table_id, table_name, start_inclusive, end_exclusive) in cases {
            engine
                .table_meta
                .create_table_metadata(
                    test_table_info_with_ts_unit(table_id, table_name, unit),
                    TableRouteValue::physical(vec![]),
                    HashMap::new(),
                )
                .await
                .unwrap();

            let (task, shutdown_tx) = new_test_task_for_source(
                table_id as FlowId,
                table_name,
                Some(test_time_window_expr().await),
            )
            .await;
            task_identities.push((table_id, task.clone()));
            engine
                .runtime
                .write()
                .await
                .insert(table_id as FlowId, task, shutdown_tx);

            requests.push(DirtyWindowRequest {
                table_id,
                timestamps: vec![],
                time_ranges: vec![TimeRange {
                    start_inclusive,
                    end_exclusive,
                }],
            });
        }

        engine
            .handle_mark_dirty_time_window(DirtyWindowRequests { requests })
            .await
            .unwrap();

        for (table_id, task) in task_identities {
            let state = task.state.read().unwrap();
            assert_eq!(1, state.dirty_time_windows.len(), "table id = {table_id}");
            assert_eq!(
                Duration::from_secs(15),
                state.dirty_time_windows.window_size(),
                "table id = {table_id}"
            );
        }
    }

    #[tokio::test]
    async fn test_handle_mark_dirty_time_window_returns_error_on_alignment_failure() {
        let engine = new_test_engine().await;
        let table_id = 10;
        let table_name = "t_bad_timestamp";

        engine
            .table_meta
            .create_table_metadata(
                test_table_info_with_ts_unit(table_id, table_name, TimeUnit::Second),
                TableRouteValue::physical(vec![]),
                HashMap::new(),
            )
            .await
            .unwrap();

        let (task, shutdown_tx) = new_test_task_for_source(
            table_id as FlowId,
            table_name,
            Some(test_time_window_expr().await),
        )
        .await;
        engine
            .runtime
            .write()
            .await
            .insert(table_id as FlowId, task, shutdown_tx);

        let result = engine
            .handle_mark_dirty_time_window(DirtyWindowRequests {
                requests: vec![DirtyWindowRequest {
                    table_id,
                    timestamps: vec![i64::MAX],
                    time_ranges: vec![],
                }],
            })
            .await;

        assert!(
            result.is_err(),
            "invalid timestamp alignment should be returned to the caller"
        );
    }

    async fn install_abort_observed_handle(task: &BatchingTask) -> oneshot::Receiver<()> {
        let (drop_tx, drop_rx) = oneshot::channel();
        let (entered_tx, entered_rx) = oneshot::channel();
        let handle = tokio::spawn(async move {
            let _guard = DropNotify(Some(drop_tx));
            let _ = entered_tx.send(());
            std::future::pending::<()>().await;
        });
        task.state.write().unwrap().task_handle = Some(handle);
        tokio::time::timeout(Duration::from_secs(1), entered_rx)
            .await
            .expect("test task handle should start")
            .expect("test task handle should report start");
        drop_rx
    }

    #[tokio::test]
    async fn test_notify_flow_shutdown_sends_signal() {
        let (tx, rx) = oneshot::channel();

        assert!(notify_flow_shutdown(42, Some(tx), "test"));

        rx.await.expect("replaced flow should receive shutdown");
    }

    #[test]
    fn test_notify_flow_shutdown_accepts_missing_sender() {
        assert!(!notify_flow_shutdown(42, None, "test"));
    }

    #[tokio::test]
    async fn test_abort_flow_task_stops_execution_without_loop_handle() {
        let (task, _shutdown_tx) = new_test_task(42).await;
        let execution = Arc::new(TestExecution {
            manual_calls: Default::default(),
            stops: Default::default(),
        });
        let task = task.with_execution(Some(execution.clone()));

        assert!(!abort_flow_task(42, Some(task), "test"));
        assert_eq!(execution.stops.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_abort_flow_task_stops_execution_before_aborting_handle() {
        let (task, _shutdown_tx) = new_test_task(42).await;
        let execution = Arc::new(TestExecution {
            manual_calls: Default::default(),
            stops: Default::default(),
        });
        let task = task.with_execution(Some(execution.clone()));
        let drop_rx = install_abort_observed_handle(&task).await;

        assert!(abort_flow_task(42, Some(task), "test"));
        assert_eq!(execution.stops.load(std::sync::atomic::Ordering::SeqCst), 1);

        tokio::time::timeout(Duration::from_secs(1), drop_rx)
            .await
            .expect("aborted task should be dropped")
            .expect("drop notifier should fire");
    }

    #[tokio::test]
    async fn test_remove_flow_inner_aborts_registered_task() {
        let engine = new_test_engine().await;
        let (task, shutdown_tx) = new_test_task(42).await;
        let drop_rx = install_abort_observed_handle(&task).await;

        engine.runtime.write().await.insert(42, task, shutdown_tx);

        engine.remove_flow_inner(42).await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), drop_rx)
            .await
            .expect("removed task should be dropped")
            .expect("drop notifier should fire");
        assert!(!engine.flow_exist_inner(42).await);
        assert!(!engine.runtime.read().await.shutdown_txs.contains_key(&42));
    }

    #[tokio::test]
    async fn test_or_replace_flow_runtime_replaces_old_handles_and_keeps_new_task() {
        let engine = new_test_engine().await;
        let (old_task, old_shutdown_tx) = new_test_task(42).await;
        let old_task_identity = old_task.clone();
        let old_drop_rx = install_abort_observed_handle(&old_task).await;
        let (new_task, new_shutdown_tx) = new_test_task(42).await;
        let new_task_identity = new_task.clone();

        engine
            .runtime
            .write()
            .await
            .insert(42, old_task, old_shutdown_tx);
        let (replaced_old_task, replaced_old_shutdown_tx) =
            engine
                .runtime
                .write()
                .await
                .insert(42, new_task, new_shutdown_tx);

        let replaced_old_task = replaced_old_task.expect("old task should be returned");
        assert!(Arc::ptr_eq(
            &replaced_old_task.state,
            &old_task_identity.state
        ));
        assert!(notify_flow_shutdown(
            42,
            replaced_old_shutdown_tx,
            "replaced"
        ));
        old_task_identity
            .state
            .write()
            .unwrap()
            .shutdown_rx
            .try_recv()
            .expect("old shutdown receiver should receive signal");
        assert!(abort_flow_task(42, Some(replaced_old_task), "replaced"));

        tokio::time::timeout(Duration::from_secs(1), old_drop_rx)
            .await
            .expect("replaced task should be dropped")
            .expect("drop notifier should fire");

        let runtime = engine.runtime.read().await;
        assert_eq!(1, runtime.tasks.len());
        assert_eq!(1, runtime.shutdown_txs.len());
        let registered_task = runtime.tasks.get(&42).expect("new task should remain");
        assert!(Arc::ptr_eq(
            &registered_task.state,
            &new_task_identity.state
        ));
        assert!(runtime.shutdown_txs.contains_key(&42));
        assert!(matches!(
            new_task_identity
                .state
                .write()
                .unwrap()
                .shutdown_rx
                .try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }

    /// Recovery and the consistency checker register and remove tasks without going
    /// through the flow request handler, so the gauge must follow the registry.
    #[tokio::test]
    async fn test_flow_task_count_follows_registered_tasks() {
        let engine = new_test_engine().await;
        let (task, shutdown_tx) = new_test_task(42).await;
        engine.runtime.write().await.insert(42, task, shutdown_tx);
        assert_eq!(1, METRIC_FLOW_TASK_COUNT.get());

        let (replacement, shutdown_tx) = new_test_task(42).await;
        let _ = engine
            .runtime
            .write()
            .await
            .insert(42, replacement, shutdown_tx);
        assert_eq!(1, METRIC_FLOW_TASK_COUNT.get());

        engine.remove_flow_inner(42).await.unwrap();
        assert_eq!(0, METRIC_FLOW_TASK_COUNT.get());
    }

    #[tokio::test]
    async fn test_rollback_flow_runtime_if_current_removes_matching_task_only() {
        let engine = new_test_engine().await;
        let (old_task, _old_shutdown_tx) = new_test_task(42).await;
        let (current_task, current_shutdown_tx) = new_test_task(42).await;
        let current_task_identity = current_task.clone();

        engine
            .runtime
            .write()
            .await
            .insert(42, current_task, current_shutdown_tx);

        engine.rollback_flow_runtime_if_current(42, &old_task).await;

        let registered_task = engine.runtime.read().await.tasks.get(&42).cloned().unwrap();
        assert!(Arc::ptr_eq(
            &registered_task.state,
            &current_task_identity.state
        ));
        assert!(engine.runtime.read().await.shutdown_txs.contains_key(&42));

        engine
            .rollback_flow_runtime_if_current(42, &current_task_identity)
            .await;
        assert!(!engine.flow_exist_inner(42).await);
        assert!(!engine.runtime.read().await.shutdown_txs.contains_key(&42));
    }

    fn tql_ts_column() -> ColumnSchema {
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true)
    }

    fn tql_string_column(name: &str) -> ColumnSchema {
        ColumnSchema::new(name, ConcreteDataType::string_datatype(), true)
    }

    fn tql_f64_column(name: &str) -> ColumnSchema {
        ColumnSchema::new(name, ConcreteDataType::float64_datatype(), true)
    }

    fn test_execution_factory() -> Option<Arc<dyn crate::BatchingExecutionFactory>> {
        Some(Arc::new(TestExecutionFactory {
            entered: None,
            release: None,
            result: std::sync::Mutex::new(Some(Ok(Some(Arc::new(TestExecution {
                manual_calls: Default::default(),
                stops: Default::default(),
            }))))),
        }))
    }

    fn register_tql_table(
        engine: &BatchingEngine,
        table_id: TableId,
        info: &table::metadata::TableInfo,
    ) {
        engine
            .catalog_manager
            .as_any()
            .downcast_ref::<MemoryCatalogManager>()
            .unwrap()
            .register_table_sync(RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "public".to_string(),
                table_name: info.name.clone(),
                table_id,
                table: table::test_util::EmptyTable::from_table_info(info),
            })
            .unwrap();
    }

    fn tql_flow_test_table_info(
        table_id: TableId,
        name: &str,
        columns: Vec<ColumnSchema>,
        primary_key_indices: Vec<usize>,
        value_indices: Vec<usize>,
    ) -> table::metadata::TableInfo {
        use table::metadata::{TableInfoBuilder, TableMetaBuilder};

        let meta = TableMetaBuilder::empty()
            .schema(Arc::new(Schema::new(columns)))
            .primary_key_indices(primary_key_indices)
            .value_indices(value_indices)
            .engine("mito".to_string())
            .next_column_id(8)
            .build()
            .unwrap();
        TableInfoBuilder::default()
            .table_id(table_id)
            .table_version(0)
            .name(name)
            .meta(meta)
            .build()
            .unwrap()
    }

    /// A sink created by an older native flow carries `__name__`, but the flow recorded no route.
    /// Recovery keeps the persisted context and lets the native engine default plan it instead of
    /// rewriting a route into the task.
    #[tokio::test]
    async fn test_legacy_tql_flow_without_route_extension_recovers_against_native_sink() {
        const QUERY: &str = r#"label_replace(some_metric, "__name__", "same", "__name__", "(.*)")"#;

        let engine = new_test_engine_with_execution_and_options(
            test_execution_factory(),
            Some(QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            }),
        )
        .await;
        assert!(
            engine
                .query_engine()
                .engine_state()
                .experimental_native_promql()
        );

        let source_info = tql_flow_test_table_info(
            2048,
            "some_metric",
            vec![
                tql_ts_column(),
                ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
                ColumnSchema::new("val", ConcreteDataType::float64_datatype(), true),
            ],
            vec![1],
            vec![2],
        );
        engine
            .table_meta
            .create_table_metadata(
                source_info.clone(),
                TableRouteValue::physical(vec![]),
                HashMap::new(),
            )
            .await
            .unwrap();

        let sink_info = tql_flow_test_table_info(
            2049,
            "some_metric_sink",
            vec![
                tql_ts_column(),
                ColumnSchema::new(QUERY, ConcreteDataType::float64_datatype(), true),
                ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
                ColumnSchema::new("__name__", ConcreteDataType::string_datatype(), true),
            ],
            vec![2, 3],
            vec![1],
        );

        register_tql_table(&engine, 2048, &source_info);
        register_tql_table(&engine, 2049, &sink_info);

        let query_ctx = QueryContext::arc();
        assert!(
            query_ctx
                .extension(query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY)
                .is_none()
        );
        let mut args = flow_create_args(12, "some_metric_sink");
        args.sql = format!("TQL EVAL (0, 15, '5s') {QUERY}");
        args.source_table_ids = vec![2048];
        args.eval_interval = Some(300);
        args.query_ctx = Some(query_ctx.as_ref().clone());

        assert_eq!(Some(12), engine.create_flow_inner(args).await.unwrap());
        assert!(engine.flow_exist_inner(12).await);
        let task = engine.runtime.read().await.tasks.get(&12).cloned().unwrap();
        assert_eq!(
            task.query_context_snapshot()
                .extension(query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY),
            None,
            "recovery must not guess a route for a flow that recorded none"
        );
        task.validate_sink_table_schema(&engine.query_engine())
            .await
            .unwrap();
        engine.remove_flow_inner(12).await.unwrap();
    }

    #[tokio::test]
    async fn test_tql_flow_without_route_does_not_guess_the_route() {
        struct Case {
            native_default: bool,
            sink: &'static str,
            sink_columns: Vec<ColumnSchema>,
            query: &'static str,
        }

        let cases = [
            Case {
                native_default: false,
                sink: "named_label_sink",
                sink_columns: vec![
                    tql_f64_column("count(code_metric.val)"),
                    tql_ts_column(),
                    tql_string_column("__name__"),
                ],
                query: r#"TQL EVAL (0, 15, '5s') count_values("__name__", code_metric)"#,
            },
            Case {
                native_default: true,
                sink: "code_sink",
                sink_columns: vec![
                    tql_f64_column("count(code_metric.val)"),
                    tql_ts_column(),
                    tql_string_column("code"),
                ],
                query: r#"TQL EVAL (0, 15, '5s') count_values("code", code_metric)"#,
            },
        ];

        for (index, case) in cases.into_iter().enumerate() {
            let query_options = case.native_default.then(|| QueryOptions {
                experimental_native_promql: true,
                ..Default::default()
            });
            let engine =
                new_test_engine_with_execution_and_options(test_execution_factory(), query_options)
                    .await;
            assert_eq!(
                case.native_default,
                engine
                    .query_engine()
                    .engine_state()
                    .experimental_native_promql()
            );

            let source_id = 2050 + 2 * index as TableId;
            let sink_id = source_id + 1;
            let source_info = tql_flow_test_table_info(
                source_id,
                "code_metric",
                vec![
                    tql_ts_column(),
                    tql_f64_column("val"),
                    tql_string_column("code"),
                ],
                vec![2],
                vec![1],
            );
            engine
                .table_meta
                .create_table_metadata(
                    source_info.clone(),
                    TableRouteValue::physical(vec![]),
                    HashMap::new(),
                )
                .await
                .unwrap();
            let sink_info =
                tql_flow_test_table_info(sink_id, case.sink, case.sink_columns, vec![2], vec![0]);
            register_tql_table(&engine, source_id, &source_info);
            register_tql_table(&engine, sink_id, &sink_info);

            let flow_id = 20 + index as FlowId;
            let mut args = flow_create_args(flow_id, case.sink);
            args.sql = case.query.to_string();
            args.source_table_ids = vec![source_id];
            args.eval_interval = Some(300);
            args.query_ctx = Some(QueryContext::arc().as_ref().clone());

            assert_eq!(Some(flow_id), engine.create_flow_inner(args).await.unwrap());
            let task = engine
                .runtime
                .read()
                .await
                .tasks
                .get(&flow_id)
                .cloned()
                .unwrap();
            assert_eq!(
                task.query_context_snapshot()
                    .extension(query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY),
                None,
                "{}: the sink must not select a route",
                case.sink
            );
            task.validate_sink_table_schema(&engine.query_engine())
                .await
                .unwrap();
            engine.remove_flow_inner(flow_id).await.unwrap();
        }
    }

    /// Recovery keeps the route already recorded in the persisted context and writes nothing when
    /// none is recorded; an explicit request route still wins, even when the native planner refuses
    /// the statement.
    #[tokio::test]
    async fn test_legacy_tql_flow_without_route_extension_recovers_against_existing_sink() {
        let engine = new_test_engine_with_execution(None).await;
        let source_info = tql_flow_test_table_info(
            2048,
            "old_metric",
            vec![
                tql_ts_column(),
                ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
                ColumnSchema::new("val", ConcreteDataType::float64_datatype(), true),
            ],
            vec![1],
            vec![2],
        );
        engine
            .table_meta
            .create_table_metadata(
                source_info.clone(),
                TableRouteValue::physical(vec![]),
                HashMap::new(),
            )
            .await
            .unwrap();
        let sink_info = tql_flow_test_table_info(
            2049,
            "old_sink",
            vec![
                ColumnSchema::new(
                    "count(old_metric.val)",
                    ConcreteDataType::float64_datatype(),
                    true,
                ),
                tql_ts_column(),
                ColumnSchema::new("status_code", ConcreteDataType::string_datatype(), true),
            ],
            vec![2],
            vec![0],
        );
        register_tql_table(&engine, 2048, &source_info);
        register_tql_table(&engine, 2049, &sink_info);
        let query_ctx = QueryContext::arc();
        query_ctx
            .configuration_parameter()
            .set_query_option(query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY, "true")
            .unwrap();
        let mut args = flow_create_args(13, "old_sink");
        args.sql = r#"TQL EVAL (0, 15, '5s') count_values("status_code", old_metric)"#.to_string();
        args.source_table_ids = vec![2048];
        args.eval_interval = Some(300);
        args.query_ctx = Some(query_ctx.as_ref().clone());
        assert_eq!(Some(13), engine.create_flow_inner(args).await.unwrap());
        let task = engine.runtime.read().await.tasks.get(&13).cloned().unwrap();
        assert_eq!(
            task.query_context_snapshot()
                .extension(query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY),
            None,
            "the recorded session route must not be rewritten"
        );
        task.validate_sink_table_schema(&engine.query_engine())
            .await
            .unwrap();
        engine.remove_flow_inner(13).await.unwrap();

        let source_info = tql_flow_test_table_info(
            2050,
            "named_source",
            vec![
                tql_ts_column(),
                ColumnSchema::new("__name__", ConcreteDataType::string_datatype(), true),
                ColumnSchema::new("val", ConcreteDataType::float64_datatype(), true),
            ],
            vec![1],
            vec![2],
        );
        engine
            .table_meta
            .create_table_metadata(
                source_info.clone(),
                TableRouteValue::physical(vec![]),
                HashMap::new(),
            )
            .await
            .unwrap();
        let sink_info = tql_flow_test_table_info(
            2051,
            "named_sink",
            vec![
                ColumnSchema::new("__name__", ConcreteDataType::string_datatype(), true),
                tql_ts_column(),
                ColumnSchema::new("val", ConcreteDataType::float64_datatype(), true),
            ],
            vec![0],
            vec![2],
        );
        register_tql_table(&engine, 2050, &source_info);
        register_tql_table(&engine, 2051, &sink_info);
        // No route at all: the flownode default (legacy here) plans the plain selector. A sink
        // with `__name__` must not be read as a native request, and a source tag named `__name__`
        // makes the native route refuse the statement, so this also guards against a false.
        let no_route_ctx = QueryContext::arc();
        let mut args = flow_create_args(14, "named_sink");
        args.sql = "TQL EVAL (0, 15, '5s') named_source".to_string();
        args.source_table_ids = vec![2050];
        args.eval_interval = Some(300);
        args.query_ctx = Some(no_route_ctx.as_ref().clone());
        assert_eq!(Some(14), engine.create_flow_inner(args).await.unwrap());
        let task = engine.runtime.read().await.tasks.get(&14).cloned().unwrap();
        assert_eq!(
            task.query_context_snapshot()
                .extension(query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY),
            None
        );
        task.validate_sink_table_schema(&engine.query_engine())
            .await
            .unwrap();
        engine.remove_flow_inner(14).await.unwrap();
        let mut explicit_ctx = query_ctx.as_ref().clone();
        explicit_ctx.set_extension(query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY, "true");
        let mut explicit_args = flow_create_args(15, "named_sink");
        explicit_args.sql = "TQL EVAL (0, 15, '5s') named_source".to_string();
        explicit_args.source_table_ids = vec![2050];
        explicit_args.eval_interval = Some(300);
        explicit_args.query_ctx = Some(explicit_ctx);
        assert!(engine.create_flow_inner(explicit_args).await.is_err());
    }
}
