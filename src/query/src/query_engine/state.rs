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
use std::fmt;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use catalog_api::CatalogManagerRef;
use catalog_api::information_schema::InformationExtensionRef;
use common_base::Plugins;
use common_function::aggrs::aggr_wrapper::fix_order::FixStateUdafOrderingAnalyzer;
use common_function::function_factory::ScalarFunctionFactory;
use common_function::function_registry::FUNCTION_REGISTRY;
use common_function::handlers::{
    FlowServiceHandlerRef, ProcedureServiceHandlerRef, TableMutationHandlerRef,
};
use common_function::state::FunctionState;
use common_stat::get_total_memory_bytes;
use common_telemetry::warn;
use datafusion::catalog::{Session, TableFunction};
use datafusion::config::ConfigOptions;
use datafusion::dataframe::DataFrame;
use datafusion::error::Result as DfResult;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::{QueryPlanner, SessionConfig, SessionContext, SessionState};
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};
use datafusion_expr::{AggregateUDF, LogicalPlan as DfLogicalPlan, WindowUDF};
use datafusion_optimizer::Analyzer;
use datafusion_optimizer::analyzer::function_rewrite::ApplyFunctionRewrites;
use datafusion_optimizer::optimizer::Optimizer;
use partition::manager::PartitionRuleManagerRef;
use promql::extension_plan::PromExtensionPlanner;
use session::context::QueryContextRef;
use table::TableRef;
use table::table::adapter::DfTableProviderAdapter;
use table::table::scan::{AdaptiveScanParallelism, DEFAULT_MIN_ROWS_PER_SCAN_PARTITION};

use crate::QueryEngineContext;
use crate::dist_plan::{
    DistExtensionPlanner, DistPlannerAnalyzer, DistPlannerOptions, DynFilterRegistryManager,
    MergeSortExtensionPlanner, RemoteDynFilterReceiverExtensionPlanner,
    RemoteDynFilterRegistryLease, build_join_scan_bounds_query_scope,
};
use crate::error::InvalidQueryContextExtensionSnafu;
use crate::metrics::{QUERY_MEMORY_POOL_REJECTED_TOTAL, QUERY_MEMORY_POOL_USAGE_BYTES};
use crate::optimizer::ExtensionAnalyzerRule;
use crate::optimizer::const_normalization::ConstNormalizationRule;
use crate::optimizer::constant_term::MatchesConstantTermOptimizer;
use crate::optimizer::count_nest_aggr::CountNestAggrRule;
use crate::optimizer::count_wildcard::CountWildcardToTimeIndexRule;
use crate::optimizer::dictionary_group::DictionaryGroupPhysicalRule;
use crate::optimizer::enforce_sorting::EnforceSorting;
use crate::optimizer::expr_depth;
use crate::optimizer::factorized_join_agg::FactorizedJoinAggRule;
use crate::optimizer::global_limit::EnsureGlobalLimitForFetch;
use crate::optimizer::global_topk::GlobalTopKOverFilteredScan;
use crate::optimizer::infer_aggregate_input_bounds::InferAggregateInputBoundsRule;
use crate::optimizer::json_schema_concretize::JsonSchemaConcretizeRule;
use crate::optimizer::json_type_concretize::{JsonTypeConcretizeRule, project_json_keys};
use crate::optimizer::merge_scan_projection::MergeScanProjection;
use crate::optimizer::parallelize_scan::{
    ParallelizeScan, ParallelizeScanOptions, adaptive_scan_row_budget_target,
    single_input_region_scan,
};
use crate::optimizer::promql_tsid_narrow_join::PromqlTsidNarrowJoin;
use crate::optimizer::remove_duplicate::RemoveDuplicate;
use crate::optimizer::reorder_partitioned_join::ReorderPartitionedJoin;
use crate::optimizer::scan_hint::ScanHintRule;
use crate::optimizer::series_frame_output::SeriesFrameOutput;
use crate::optimizer::slice_agg_cache::SliceAggCache;
use crate::optimizer::sst_manifest_aggregate::{
    SstManifestAggregatePlanner, SstManifestAggregateRule,
};
use crate::optimizer::string_normalization::StringNormalizationRule;
use crate::optimizer::time_range_chunk::TimeRangeJoinChunk;
use crate::optimizer::topk_filter_batch::TopKFilterBatchSize;
use crate::optimizer::transcribe_atat::TranscribeAtatRule;
use crate::optimizer::type_conversion::TypeConversionRule;
use crate::optimizer::windowed_sort::WindowedSortPhysicalRule;
use crate::options::{
    FactorizedJoinAggOptions, NativePromqlExtension, QueryMemoryPoolPolicy,
    QueryOptions as QueryOptionsNew, SliceAggCacheExtension, TimeRangeChunkOptions,
};
use crate::promql::planner::NATIVE_PROMQL_EXTENSION_KEY;
use crate::promql::planner::native::native_promql_requested;
use crate::query_engine::DefaultSerializer;
use crate::query_engine::greedy_pool::StockedGreedyPool;
use crate::query_engine::options::QueryOptions;
use crate::query_engine::runtime::{
    DefaultQueryRuntimeProvider, QueryRuntimeContext, QueryRuntimeProvider, QueryRuntimeProviderRef,
};
use crate::query_engine::tracked_pool::ShardedTrackConsumersPool;
use crate::range_select::planner::RangeSelectPlanner;
use crate::region_query::RegionQueryHandlerRef;

/// Query engine global state
#[derive(Clone)]
pub struct QueryEngineState {
    df_context: SessionContext,
    /// Runtime environment the engine was built with. Kept so a single logical
    /// unit of work can run against the same disk/cache/object-store resources
    /// with a different memory pool. See [`QueryEngineState::runtime_env_with_memory_pool`].
    runtime_env: Arc<RuntimeEnv>,
    catalog_manager: CatalogManagerRef,
    partition_rule_manager: Option<PartitionRuleManagerRef>,
    pub(crate) dist_planner: Option<Arc<DistExtensionPlanner>>,
    dyn_filter_registry_manager: Arc<DynFilterRegistryManager>,
    function_state: Arc<FunctionState>,
    scalar_functions: Arc<RwLock<HashMap<String, ScalarFunctionFactory>>>,
    aggr_functions: Arc<RwLock<HashMap<String, AggregateUDF>>>,
    table_functions: Arc<RwLock<HashMap<String, Arc<TableFunction>>>>,
    extension_rules: Vec<Arc<dyn ExtensionAnalyzerRule + Send + Sync>>,
    plugins: Plugins,
    experimental_native_promql: bool,
    experimental_slice_agg_cache: bool,
    experimental_time_range_join_chunk: bool,
    experimental_group_key_bucket: bool,
    /// Whether this engine plans distributed statements.
    with_dist_planner: bool,
    /// Allocation policy of the engine's memory pool, kept so a scoped pool can
    /// be built with the same policy as the pool it is nested in.
    memory_pool_policy: QueryMemoryPoolPolicy,
}

impl fmt::Debug for QueryEngineState {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("QueryEngineState")
            .field("state", &self.df_context.state())
            .finish()
    }
}

impl QueryEngineState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        catalog_list: CatalogManagerRef,
        partition_rule_manager: Option<PartitionRuleManagerRef>,
        region_query_handler: Option<RegionQueryHandlerRef>,
        table_mutation_handler: Option<TableMutationHandlerRef>,
        procedure_service_handler: Option<ProcedureServiceHandlerRef>,
        flow_service_handler: Option<FlowServiceHandlerRef>,
        with_dist_planner: bool,
        plugins: Plugins,
        options: QueryOptionsNew,
    ) -> Self {
        Self::try_new(
            catalog_list,
            partition_rule_manager,
            region_query_handler,
            table_mutation_handler,
            procedure_service_handler,
            flow_service_handler,
            with_dist_planner,
            plugins,
            options,
        )
        .expect("Failed to build query engine state")
    }

    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        catalog_list: CatalogManagerRef,
        partition_rule_manager: Option<PartitionRuleManagerRef>,
        region_query_handler: Option<RegionQueryHandlerRef>,
        table_mutation_handler: Option<TableMutationHandlerRef>,
        procedure_service_handler: Option<ProcedureServiceHandlerRef>,
        flow_service_handler: Option<FlowServiceHandlerRef>,
        with_dist_planner: bool,
        plugins: Plugins,
        options: QueryOptionsNew,
    ) -> DfResult<Self> {
        let total_memory = get_total_memory_bytes().max(0) as u64;
        let memory_pool_size = options.memory_pool_size.resolve(total_memory) as usize;
        let runtime_provider = plugins.get::<QueryRuntimeProviderRef>();
        let mut session_config = SessionConfig::new().with_create_default_catalog_and_schema(false);
        if options.parallelism > 0 {
            session_config = session_config.with_target_partitions(options.parallelism);
        } else {
            // Only the default parallelism lets EnsureRequirements follow the scan's own budget.
            let mut adaptive = AdaptiveScanParallelism::default();
            adaptive.enabled = true;
            session_config.options_mut().extensions.insert(adaptive);
        }
        if options.experimental_enable_factorized_join_agg {
            session_config
                .options_mut()
                .extensions
                .insert(FactorizedJoinAggOptions { enabled: true });
        }
        if options.allow_query_fallback {
            session_config
                .options_mut()
                .extensions
                .insert(DistPlannerOptions {
                    allow_query_fallback: true,
                });
        }

        // todo(hl): This serves as a workaround for https://github.com/GreptimeTeam/greptimedb/issues/5659
        // and we can add that check back once we upgrade datafusion.
        session_config
            .options_mut()
            .execution
            .skip_physical_aggregate_schema_check = true;

        let runtime_context = QueryRuntimeContext::new(&options, memory_pool_size);
        let default_runtime_provider = DefaultQueryRuntimeProvider;
        default_runtime_provider.configure_session_config(runtime_context, &mut session_config);
        if let Some(provider) = runtime_provider.as_ref() {
            provider.configure_session_config(runtime_context, &mut session_config);
        }
        let runtime_builder = DefaultQueryRuntimeProvider::runtime_env_builder(runtime_context);
        let runtime_env = match runtime_provider {
            Some(provider) => provider.build_runtime_env(runtime_context, runtime_builder)?,
            None => default_runtime_provider.build_runtime_env(runtime_context, runtime_builder)?,
        };

        // Apply extension rules
        let mut extension_rules = Vec::new();

        // The [`TypeConversionRule`] must be at first
        extension_rules.insert(0, Arc::new(TypeConversionRule) as _);
        extension_rules.push(Arc::new(CountNestAggrRule) as _);

        // Apply the datafusion rules
        let mut analyzer = Analyzer::new();
        analyzer.rules.insert(0, Arc::new(TranscribeAtatRule));
        analyzer.rules.insert(0, Arc::new(StringNormalizationRule));
        analyzer
            .rules
            .insert(0, Arc::new(CountWildcardToTimeIndexRule));
        analyzer.rules.push(Arc::new(ConstNormalizationRule));

        // Add ApplyFunctionRewrites rule,
        // Note we cannot use `analyzer.add_function_rewrite`
        // because only rules are copied into session_state
        analyzer.rules.insert(
            0,
            Arc::new(ApplyFunctionRewrites::new(
                FUNCTION_REGISTRY.function_rewrites(),
            )),
        );
        if inspect_query_extension(&catalog_list).is_some() {
            analyzer.rules.push(Arc::new(SstManifestAggregateRule));
        }
        if with_dist_planner {
            analyzer
                .rules
                .push(Arc::new(DistPlannerAnalyzer::default()));
            analyzer.rules.push(Arc::new(JsonSchemaConcretizeRule));
        }
        analyzer.rules.push(Arc::new(FixStateUdafOrderingAnalyzer));
        analyzer.rules.push(Arc::new(expr_depth::ExprDepthRule));

        // Note: Postgres oid-alias string coercion (`'x'::regclass`,
        // `'public'::regnamespace`, ...) is handled by the
        // `PostgresCompatibilityParser`'s built-in `RewriteRegCastToSubquery`
        // rule at SQL-parse time, so no analyzer rule is registered here. The
        // implicit `oid_col = 'name'` form is not resolved (it needs schema
        // awareness the parser lacks); the few client queries that use it are
        // handled by the parser's blacklist.

        let mut optimizer = Optimizer::new();
        // Constants must be simplified, but CASE arguments must not yet be
        // hidden by common-subexpression extraction.
        let filter_pushdown_index = optimizer
            .rules
            .iter()
            .position(|rule| rule.name() == "push_down_filter")
            .ok_or_else(|| {
                datafusion_common::internal_datafusion_err!("Missing PushDownFilter rule")
            })?;
        optimizer.rules.insert(
            filter_pushdown_index,
            Arc::new(InferAggregateInputBoundsRule),
        );
        if with_dist_planner {
            optimizer.rules.push(Arc::new(MergeScanProjection));
        }
        optimizer.rules.push(Arc::new(ScanHintRule));
        optimizer.rules.push(Arc::new(JsonTypeConcretizeRule));
        optimizer.rules.push(Arc::new(FactorizedJoinAggRule));

        // add physical optimizer
        let mut physical_optimizer = PhysicalOptimizer::new();
        // Change TableScan's partition right before enforcing distribution
        physical_optimizer
            .rules
            .insert(5, Arc::new(ParallelizeScan));
        // Prefer collecting narrow PromQL build sides over repartitioning wide label streams.
        physical_optimizer
            .rules
            .insert(6, Arc::new(PromqlTsidNarrowJoin));
        // Decide the join mode first. Reorder before enforcing distribution
        // and before post-optimization pushdown wires filters to the probe.
        if with_dist_planner {
            physical_optimizer
                .rules
                .insert(7, Arc::new(ReorderPartitionedJoin));
        }
        // Re-enforce sorting after custom rules update scan partitioning and distribution.
        // Keep it immediately before DataFusion's default EnsureRequirements.
        let ensure_requirements_index = physical_optimizer
            .rules
            .iter()
            .position(|rule| rule.name() == "EnsureRequirements")
            .ok_or_else(|| {
                datafusion_common::internal_datafusion_err!("Missing EnsureRequirements rule")
            })?;
        physical_optimizer
            .rules
            .insert(ensure_requirements_index, Arc::new(EnforceSorting));
        // Add rule for windowed sort
        physical_optimizer
            .rules
            .push(Arc::new(WindowedSortPhysicalRule));
        // explicitly not do filter pushdown for windowed sort&part sort
        // benchmark shows it can cause performance regression due to useless filtering and extra shuffle.
        // We can add a rule to do filter pushdown for windowed sort in the future if we find a way to avoid the performance regression.
        physical_optimizer
            .rules
            .push(Arc::new(MatchesConstantTermOptimizer));
        physical_optimizer
            .rules
            .push(Arc::new(EnsureGlobalLimitForFetch));
        physical_optimizer.rules.push(Arc::new(TopKFilterBatchSize));
        physical_optimizer
            .rules
            .push(Arc::new(GlobalTopKOverFilteredScan));
        physical_optimizer
            .rules
            .push(Arc::new(SliceAggCache::new(&options)));
        // Fold complete statistics first. AggregateStatistics traverses unary
        // nodes looking for a partial aggregate and could otherwise replace
        // the wrapped COUNT using only the residual scan's statistics.
        let aggregate_statistics_index = physical_optimizer
            .rules
            .iter()
            .position(|rule| rule.name() == "aggregate_statistics")
            .ok_or_else(|| {
                datafusion_common::internal_datafusion_err!("Missing AggregateStatistics rule")
            })?;
        physical_optimizer.rules.insert(
            aggregate_statistics_index + 1,
            Arc::new(table::table::scan::PartialStatAggrRule::new(
                common_function::aggrs::aggr_wrapper::classify_builtin_stat_aggr,
            )),
        );
        physical_optimizer.rules.insert(
            aggregate_statistics_index + 2,
            Arc::new(table::table::scan::TermSelectionRule),
        );
        // Let DataFusion select fused and bounded aggregates before specializing partial groups.
        physical_optimizer
            .rules
            .push(Arc::new(DictionaryGroupPhysicalRule));
        // Add rule to remove duplicate nodes generated by other rules. Run this in the last.
        physical_optimizer.rules.push(Arc::new(RemoveDuplicate));
        // Place SanityCheckPlan at the end of the list to ensure that it runs after all other rules.
        Self::remove_physical_optimizer_rule(
            &mut physical_optimizer.rules,
            SanityCheckPlan {}.name(),
        );
        physical_optimizer.rules.push(Arc::new(SeriesFrameOutput));
        // Chunk joins after partition and sort requirements settle, before the final sanity check.
        physical_optimizer.rules.push(Arc::new(TimeRangeJoinChunk));
        physical_optimizer.rules.push(Arc::new(SanityCheckPlan {}));
        // Wrap the default rule in place so every other rule keeps its position.
        let ensure_requirements_index = physical_optimizer
            .rules
            .iter()
            .position(|rule| rule.name() == "EnsureRequirements")
            .ok_or_else(|| {
                datafusion_common::internal_datafusion_err!("Missing EnsureRequirements rule")
            })?;
        let ensure_requirements = physical_optimizer.rules.remove(ensure_requirements_index);
        physical_optimizer.rules.insert(
            ensure_requirements_index,
            Arc::new(AdaptiveEnsureRequirements {
                inner: ensure_requirements,
            }),
        );

        let dist_planner = partition_rule_manager
            .clone()
            .zip(region_query_handler)
            .map(|(partitions, handler)| {
                Arc::new(DistExtensionPlanner::new(
                    catalog_list.clone(),
                    partitions,
                    handler,
                    options.enable_per_region_metrics,
                ))
            });
        let session_state = SessionStateBuilder::new()
            .with_config(session_config)
            .with_runtime_env(runtime_env.clone())
            .with_default_features()
            .with_analyzer_rules(analyzer.rules)
            .with_serializer_registry(Arc::new(DefaultSerializer))
            .with_query_planner(Arc::new(DfQueryPlanner::new(
                catalog_list.clone(),
                dist_planner.clone(),
            )))
            .with_optimizer_rules(optimizer.rules)
            .with_physical_optimizer_rules(physical_optimizer.rules)
            .build();
        let df_context = SessionContext::new_with_state(session_state);
        register_function_aliases(&df_context);
        register_pg_catalog_compat(&df_context);

        Ok(Self {
            df_context,
            runtime_env,
            catalog_manager: catalog_list,
            partition_rule_manager,
            dist_planner,
            dyn_filter_registry_manager: Arc::new(DynFilterRegistryManager::default()),
            function_state: Arc::new(FunctionState {
                plugins: plugins.clone(),
                table_mutation_handler,
                procedure_service_handler,
                flow_service_handler,
            }),
            aggr_functions: Arc::new(RwLock::new(HashMap::new())),
            table_functions: Arc::new(RwLock::new(HashMap::new())),
            extension_rules,
            plugins,
            experimental_native_promql: options.experimental_native_promql,
            experimental_slice_agg_cache: options.experimental_slice_agg_cache,
            experimental_time_range_join_chunk: options.experimental_time_range_join_chunk,
            experimental_group_key_bucket: options.experimental_group_key_bucket,
            with_dist_planner,
            memory_pool_policy: options.experimental_memory_pool_policy,
            scalar_functions: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    fn remove_physical_optimizer_rule(
        rules: &mut Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
        name: &str,
    ) {
        rules.retain(|rule| rule.name() != name);
    }

    /// Applies validated query options to one per-query DataFusion configuration.
    pub fn apply_query_options(
        &self,
        state: &mut SessionState,
        query_ctx: QueryContextRef,
    ) -> crate::error::Result<QueryContextRef> {
        let query_ctx = Arc::new(query_ctx.query_option_snapshot().map_err(|error| {
            InvalidQueryContextExtensionSnafu {
                reason: error.to_string(),
            }
            .build()
        })?);
        let options = query_ctx.extensions();
        const MASTER: &str = "datafusion.optimizer.enable_dynamic_filter_pushdown";
        // The master switch cascades to children, so apply explicit child overrides afterward.
        for (key, value) in options
            .get_key_value(MASTER)
            .into_iter()
            .chain(options.iter().filter(|(key, _)| key.as_str() != MASTER))
        {
            if key.starts_with("datafusion.") {
                state
                    .config_mut()
                    .options_mut()
                    .set(key, value)
                    .map_err(|error| {
                        InvalidQueryContextExtensionSnafu {
                            reason: error.to_string(),
                        }
                        .build()
                    })?;
            }
        }
        if let Some(partitions) = options.get("query.parallelism") {
            let partitions = partitions.parse::<usize>().map_err(|error| {
                InvalidQueryContextExtensionSnafu {
                    reason: error.to_string(),
                }
                .build()
            })?;
            *state.config_mut() = state.config().clone().with_target_partitions(partitions);
            state
                .config_mut()
                .options_mut()
                .extensions
                .insert(AdaptiveScanParallelism::default());
        }
        let slice_agg_cache = options
            .get("query.experimental_slice_agg_cache")
            .map_or(self.experimental_slice_agg_cache, |enabled| {
                enabled == "true"
            });
        state
            .config_mut()
            .options_mut()
            .extensions
            .insert(SliceAggCacheExtension {
                enabled: slice_agg_cache,
            });
        let time_range_join_chunk = options
            .get("query.experimental_time_range_join_chunk")
            .map_or(self.experimental_time_range_join_chunk, |enabled| {
                enabled == "true"
            });
        let group_key_bucket = options
            .get("query.experimental_group_key_bucket")
            .map_or(self.experimental_group_key_bucket, |enabled| {
                enabled == "true"
            });
        let bucket_budget_bytes = if group_key_bucket {
            let engine_pool = &self.runtime_env.memory_pool;
            let session_pool = &state.runtime_env().memory_pool;
            let finite = |pool: &Arc<dyn MemoryPool>| match pool.memory_limit() {
                MemoryLimit::Finite(limit) if limit > 0 => Some(limit),
                _ => None,
            };
            // A session state without a memory scope runs on the engine pool; count that pool once.
            if Arc::ptr_eq(engine_pool, session_pool) {
                finite(engine_pool)
            } else {
                match (finite(engine_pool), finite(session_pool)) {
                    (Some(engine), Some(session)) => Some(engine.min(session)),
                    (engine, session) => engine.or(session),
                }
            }
        } else {
            None
        };
        state
            .config_mut()
            .options_mut()
            .extensions
            .insert(TimeRangeChunkOptions {
                join: time_range_join_chunk,
                group_key_bucket,
                bucket_budget_bytes,
            });
        if let Some(fallback) = options.get("query.allow_query_fallback") {
            state
                .config_mut()
                .options_mut()
                .extensions
                .insert(DistPlannerOptions {
                    allow_query_fallback: fallback == "true",
                });
        }
        // The native PromQL route resolves like the other query options: a request value over a
        // session `SET` over the engine-wide default. It is recorded here, once, so that planning
        // and `SHOW query.experimental_native_promql` read the same value instead of each resolving
        // the sources again.
        let native_promql = match query_ctx.extension(NATIVE_PROMQL_EXTENSION_KEY) {
            // The snapshot states the option: the request value, or the session `SET` it inherits.
            Some(_) => native_promql_requested(&query_ctx),
            // Neither source states it, so the engine-wide default answers.
            None => self.experimental_native_promql(),
        };
        state
            .config_mut()
            .options_mut()
            .extensions
            .insert(NativePromqlExtension {
                requested: native_promql,
            });
        if let Some(enabled) = options.get("query.experimental_enable_factorized_join_agg") {
            state
                .config_mut()
                .options_mut()
                .extensions
                .insert(FactorizedJoinAggOptions {
                    enabled: enabled == "true",
                });
        }
        if let Some(enabled) =
            options.get(crate::options::QUERY_EXPERIMENTAL_ENABLE_JOIN_SCAN_BOUNDS)
        {
            let extensions = &mut state.config_mut().options_mut().extensions;
            let mut bounds = extensions
                .get::<crate::dist_plan::JoinScanBoundsOptions>()
                .cloned()
                .unwrap_or_default();
            bounds.enabled = enabled == "true";
            extensions.insert(bounds);
        }
        Ok(query_ctx)
    }

    /// Optimize the logical plan using registered extension analyzer rules.
    pub fn optimize_by_extension_rules(
        &self,
        plan: DfLogicalPlan,
        context: &QueryEngineContext,
    ) -> DfResult<DfLogicalPlan> {
        expr_depth::validate_plan(&plan)?;
        self.extension_rules
            .iter()
            .try_fold(plan, |acc_plan, rule| {
                let plan = rule.analyze(acc_plan, context, context.state().config_options())?;
                expr_depth::validate_plan(&plan)?;
                Ok(plan)
            })
    }

    /// Run the full logical plan optimize phase for the given plan.
    pub fn optimize_logical_plan(&self, plan: DfLogicalPlan) -> DfResult<DfLogicalPlan> {
        expr_depth::validate_plan(&plan)?;
        self.session_state().optimize(&plan)
    }

    /// Retrieve the scalar function by name
    pub fn scalar_function(&self, function_name: &str) -> Option<ScalarFunctionFactory> {
        self.scalar_functions
            .read()
            .unwrap()
            .get(function_name)
            .cloned()
    }

    /// Retrieve scalar function names.
    pub fn scalar_names(&self) -> Vec<String> {
        self.scalar_functions
            .read()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }

    /// Retrieve the aggregate function by name
    pub fn aggr_function(&self, function_name: &str) -> Option<AggregateUDF> {
        self.aggr_functions
            .read()
            .unwrap()
            .get(function_name)
            .cloned()
    }

    /// Retrieve aggregate function names.
    pub fn aggr_names(&self) -> Vec<String> {
        self.aggr_functions
            .read()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }

    /// Retrieve table function by name
    pub fn table_function(&self, function_name: &str) -> Option<Arc<TableFunction>> {
        self.table_functions
            .read()
            .unwrap()
            .get(function_name)
            .cloned()
    }

    /// Register an scalar function.
    /// Will override if the function with same name is already registered.
    pub fn register_scalar_function(&self, func: ScalarFunctionFactory) {
        let name = func.name().to_string();
        let x = self
            .scalar_functions
            .write()
            .unwrap()
            .insert(name.clone(), func);

        if x.is_some() {
            warn!("Already registered scalar function '{name}'");
        }
    }

    /// Register an aggregate function.
    ///
    /// # Panics
    /// Will panic if the function with same name is already registered.
    ///
    /// Panicking consideration: currently the aggregated functions are all statically registered,
    /// user cannot define their own aggregate functions on the fly. So we can panic here. If that
    /// invariant is broken in the future, we should return an error instead of panicking.
    pub fn register_aggr_function(&self, func: AggregateUDF) {
        let name = func.name().to_string();
        let x = self
            .aggr_functions
            .write()
            .unwrap()
            .insert(name.clone(), func);
        assert!(
            x.is_none(),
            "Already registered aggregate function '{name}'"
        );
    }

    pub fn register_table_function(&self, func: Arc<TableFunction>) {
        let name = func.name();
        let x = self
            .table_functions
            .write()
            .unwrap()
            .insert(name.to_string(), func.clone());

        if x.is_some() {
            warn!("Already registered table function '{name}'");
        }
    }

    /// Register a window function (UDWF) directly on the DataFusion SessionContext.
    ///
    /// This makes the function visible via `session_state.window_functions()`,
    /// which is used by `DfContextProviderAdapter::get_window_meta`.
    pub fn register_window_function(&self, func: WindowUDF) {
        self.df_context.register_udwf(func);
    }

    /// The engine-wide default of the native PromQL route, which a query states over.
    pub fn experimental_native_promql(&self) -> bool {
        self.experimental_native_promql
    }

    /// Whether this engine plans distributed statements.
    pub(crate) fn with_dist_planner(&self) -> bool {
        self.with_dist_planner
    }

    pub fn catalog_manager(&self) -> &CatalogManagerRef {
        &self.catalog_manager
    }

    pub(crate) fn partition_rule_manager(&self) -> Option<&PartitionRuleManagerRef> {
        self.partition_rule_manager.as_ref()
    }

    pub fn dyn_filter_registry_manager(&self) -> Arc<DynFilterRegistryManager> {
        self.dyn_filter_registry_manager.clone()
    }

    pub fn acquire_remote_dyn_filter_registry_lease(
        &self,
        query_ctx: &QueryContextRef,
    ) -> Option<RemoteDynFilterRegistryLease> {
        let query_id = query_ctx.remote_query_id_value()?;
        Some(
            self.dyn_filter_registry_manager
                .clone()
                .acquire_lease(query_id),
        )
    }

    pub fn function_state(&self) -> Arc<FunctionState> {
        self.function_state.clone()
    }

    /// Returns the [`TableMutationHandlerRef`] in state.
    pub fn table_mutation_handler(&self) -> Option<&TableMutationHandlerRef> {
        self.function_state.table_mutation_handler.as_ref()
    }

    /// Returns the [`ProcedureServiceHandlerRef`] in state.
    pub fn procedure_service_handler(&self) -> Option<&ProcedureServiceHandlerRef> {
        self.function_state.procedure_service_handler.as_ref()
    }

    /// Returns the catalog table-function binder installed on this engine, if any.
    pub fn table_function_binder(&self) -> Option<super::TableFunctionBinderRef> {
        self.plugins.get()
    }

    pub(crate) fn disallow_cross_catalog_query(&self) -> bool {
        self.plugins
            .map::<QueryOptions, _, _>(|x| x.disallow_cross_catalog_query)
            .unwrap_or(false)
    }

    pub fn session_state(&self) -> SessionState {
        self.df_context.state()
    }

    /// Allocation policy the engine's memory pool was built with.
    pub fn memory_pool_policy(&self) -> QueryMemoryPoolPolicy {
        self.memory_pool_policy
    }

    /// Returns the engine's runtime environment with `flow_pool` nested on top
    /// of the engine-configured memory pool.
    ///
    /// The scope never replaces the node-wide pool: every tracked reservation a
    /// scoped query makes is charged to both `flow_pool` and the pool built from
    /// `query.memory_pool_size`. Under the default `Greedy` policy that keeps the
    /// node's total within its limit; the experimental `Fair` policy keeps its own
    /// pre-existing fair-share semantics, so it does not bound the node's absolute
    /// total. See [`NestedMemoryPool`].
    ///
    /// `flow_pool` must be a pool that does not itself forward to the node pool:
    /// nesting one that does registers every consumer twice and charges a growth
    /// of `n` as `2n`. A caller that hands in the node pool itself gets the
    /// engine runtime back unchanged instead of such a nested wrapper.
    ///
    /// All other runtime components (disk manager, cache manager, object store
    /// registry) are shared with the engine-configured environment instead of
    /// being rebuilt, so a scoped runtime neither acquires a second spill budget
    /// nor loses the engine's registered object stores.
    pub fn runtime_env_with_memory_pool(&self, flow_pool: Arc<dyn MemoryPool>) -> Arc<RuntimeEnv> {
        if Arc::ptr_eq(&self.runtime_env.memory_pool, &flow_pool) {
            return self.runtime_env.clone();
        }
        let mut runtime_env = (*self.runtime_env).clone();
        runtime_env.memory_pool = Arc::new(NestedMemoryPool::new(
            self.runtime_env.memory_pool.clone(),
            flow_pool,
        ));
        Arc::new(runtime_env)
    }

    /// Create a DataFrame for a table
    pub fn read_table(&self, table: TableRef) -> DfResult<DataFrame> {
        self.df_context
            .read_table(Arc::new(DfTableProviderAdapter::new(table)))
    }
}

#[derive(Debug)]
struct AdaptiveEnsureRequirements {
    inner: Arc<dyn PhysicalOptimizerRule + Send + Sync>,
}

impl PhysicalOptimizerRule for AdaptiveEnsureRequirements {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let Some(target_partitions) = adaptive_target_partitions(&plan, config) else {
            return self.inner.optimize(plan, config);
        };
        let mut config = config.clone();
        config.execution.target_partitions = target_partitions;
        self.inner.optimize(plan, &config)
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema_check(&self) -> bool {
        self.inner.schema_check()
    }
}

// DataFusion re-expands a shrunk scan up to `target_partitions`. Give this rule
// the scan's own target when the plan is a single-input chain to one assigned scan.
fn adaptive_target_partitions(
    plan: &Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Option<usize> {
    if !config
        .extensions
        .get::<AdaptiveScanParallelism>()
        .is_some_and(|adaptive| adaptive.enabled)
    {
        return None;
    }
    let scan = single_input_region_scan(plan)?;
    if !scan.is_partition_set() {
        return None;
    }
    let leaf_partitions = scan
        .properties()
        .output_partitioning()
        .partition_count()
        .max(1);
    let original = config.execution.target_partitions;
    let scanner_type = scan.scanner_type();
    let row_budget_target = if scanner_type == "SeriesScan"
        && scan.distribution() == Some(store_api::storage::TimeSeriesDistribution::PerSeries)
    {
        scan.scanner_target_partitions().min(original)
    } else {
        let ranges = scan.get_partition_ranges();
        let min_rows_per_partition = config
            .extensions
            .get::<ParallelizeScanOptions>()
            .map_or(DEFAULT_MIN_ROWS_PER_SCAN_PARTITION, |options| {
                options.min_rows_per_scan_partition
            });
        adaptive_scan_row_budget_target(&ranges, min_rows_per_partition, original, leaf_partitions)
    };
    let target = row_budget_target.max(leaf_partitions).min(original);
    (target < original).then_some(target)
}

struct DfQueryPlanner {
    physical_planner: DefaultPhysicalPlanner,
}

impl fmt::Debug for DfQueryPlanner {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("DfQueryPlanner").finish()
    }
}

#[async_trait]
impl QueryPlanner for DfQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &DfLogicalPlan,
        session: &dyn Session,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let projected = project_json_keys(logical_plan)?;
        let logical_plan = projected.as_ref().unwrap_or(logical_plan);
        if let Some(session_state) = session.as_any().downcast_ref::<SessionState>()
            && let Some(scope) = build_join_scan_bounds_query_scope(logical_plan, session_state)
        {
            let mut scoped_state = session_state.clone();
            scoped_state.config_mut().set_extension(scope);
            return self
                .physical_planner
                .create_physical_plan(logical_plan, &scoped_state)
                .await;
        }
        self.physical_planner
            .create_physical_plan(logical_plan, session)
            .await
    }
}

/// MySQL-compatible scalar function aliases: (target_name, alias)
const SCALAR_FUNCTION_ALIASES: &[(&str, &str)] = &[
    ("upper", "ucase"),
    ("lower", "lcase"),
    ("ceil", "ceiling"),
    ("substr", "mid"),
    ("random", "rand"),
];

/// MySQL-compatible aggregate function aliases: (target_name, alias)
const AGGREGATE_FUNCTION_ALIASES: &[(&str, &str)] =
    &[("stddev_pop", "std"), ("var_pop", "variance")];

/// Register function aliases.
///
/// This function adds aliases like `ucase` -> `upper`, `lcase` -> `lower`, etc.
/// to make GreptimeDB more compatible with MySQL syntax.
fn register_function_aliases(ctx: &SessionContext) {
    let state = ctx.state();

    for (target, alias) in SCALAR_FUNCTION_ALIASES {
        if let Some(func) = state.scalar_functions().get(*target) {
            let aliased = func.as_ref().clone().with_aliases([*alias]);
            ctx.register_udf(aliased);
        }
    }

    for (target, alias) in AGGREGATE_FUNCTION_ALIASES {
        if let Some(func) = state.aggregate_functions().get(*target) {
            let aliased = func.as_ref().clone().with_aliases([*alias]);
            ctx.register_udaf(aliased);
        }
    }
}

/// Register the session-level (not function-registry) Postgres-compatibility
/// extension sourced from `datafusion-pg-catalog`: widen Postgres `int4`
/// bounds to `int8` for `generate_series`/`range` (their stock implementations
/// require `int8` literals, and DF invokes them at planning time, before any
/// analyzer rule can run).
///
/// The oid-alias type planner is supplied per SQL-planner context by
/// [`DfContextProviderAdapter::get_type_planner`](crate::datafusion::planner::DfContextProviderAdapter::get_type_planner).
/// Forward oid-alias name->oid resolution is handled at SQL-parse time by the
/// `PostgresCompatibilityParser`'s built-in rewrite rule, not here.
fn register_pg_catalog_compat(ctx: &SessionContext) {
    datafusion_pg_catalog::pg_catalog::generate_series_arg_coercion::CoerceIntArgsToBigInt::widen(
        ctx,
    );
}

fn inspect_query_extension(catalog_manager: &CatalogManagerRef) -> Option<InformationExtensionRef> {
    catalog_manager
        .information_extension()
        .filter(|extension| extension.supports_inspect_query_plan())
}

impl DfQueryPlanner {
    fn new(
        catalog_manager: CatalogManagerRef,
        dist_planner: Option<Arc<DistExtensionPlanner>>,
    ) -> Self {
        let mut planners: Vec<Arc<dyn ExtensionPlanner + Send + Sync>> = vec![
            Arc::new(PromExtensionPlanner),
            Arc::new(RangeSelectPlanner),
            Arc::new(RemoteDynFilterReceiverExtensionPlanner),
        ];
        if let Some(extension) = inspect_query_extension(&catalog_manager) {
            planners.push(Arc::new(SstManifestAggregatePlanner::new(extension)));
        }
        if let Some(dist_planner) = dist_planner {
            planners.push(dist_planner);
            planners.push(Arc::new(MergeSortExtensionPlanner {}));
        }
        Self {
            physical_planner: DefaultPhysicalPlanner::with_extension_planners(planners),
        }
    }
}

/// Number of top memory consumers reported in OOM errors of bounded pools.
const POOL_TOP_CONSUMERS: usize = 5;

/// Builds a bounded memory pool of `limit` bytes that honours `policy` and
/// reports the top consumers in exhaustion errors.
///
/// The single builder behind both pools the engine installs: the metric-wrapped
/// node-wide pool ([`MetricsMemoryPool`]) and the process-local pool a single
/// logical unit of work (for example one Flow) runs against. The two differ only
/// in that wrapper - a scoped pool must not publish the process-global gauges,
/// or several scopes would overwrite each other's usage metric.
///
/// `limit` is a hard byte budget: `0` yields a zero-byte pool, not an unbounded
/// one. Callers that want the engine-wide pool should leave the query context's
/// memory scope unset instead of building a pool with `0`.
///
/// The bound is only as strict as the policy's `try_grow`: `Greedy` rejects any
/// growth that would push the tracked total past `limit`, `Fair` rejects a
/// spillable growth past the consumer's fair share (so the total can exceed
/// `limit`), and the infallible `grow` is never rejected by either. The budget
/// therefore bounds tracked, spill-checkable reservations rather than RSS. See
/// [`NestedMemoryPool`].
pub(crate) fn bounded_memory_pool(
    limit: usize,
    policy: QueryMemoryPoolPolicy,
) -> Arc<dyn MemoryPool> {
    match policy {
        QueryMemoryPoolPolicy::Greedy => Arc::new(ShardedTrackConsumersPool::new(
            StockedGreedyPool::new(limit),
            POOL_TOP_CONSUMERS,
        )),
        QueryMemoryPoolPolicy::Fair => Arc::new(ShardedTrackConsumersPool::new(
            FairSpillPool::new(limit),
            POOL_TOP_CONSUMERS,
        )),
    }
}

/// A [`MemoryPool`] charging every tracked reservation to a node-wide pool and
/// to a narrower per-flow budget at the same time.
///
/// A scoped query must not bypass the node-wide pool built from
/// `query.memory_pool_size`: if the flow budget replaced it, N flows could each
/// reserve their whole budget while ordinary queries kept reserving from the
/// node pool, and the process could exceed the node limit. Charging both pools
/// keeps these bounds:
///
/// ```text
/// each scoped query <= its flow budget
/// Greedy (default): sum of flow reserves + ordinary reserves <= node limit
/// ```
///
/// The node-wide bound is a property of the *Greedy* policy (the default), where
/// `try_grow` is checked against the pool total: every tracked reservation is
/// charged to both pools, so their sum stays within the node limit. The
/// experimental *Fair* policy (DataFusion's `FairSpillPool`) keeps its own
/// pre-existing semantics - a spillable consumer's growth is checked against its
/// current fair share, `(pool_size - unspillable) / num_spill`, not against the
/// pool total - so a spillable consumer can exceed the node's total when that
/// share grows or shrinks. This wrapper only forwards to that policy; it neither
/// introduces nor tightens the behaviour, so the node's absolute total is not
/// guaranteed under `Fair`.
///
/// In both policies only [`MemoryPool::try_grow`] is enforced, because that is
/// the only place DataFusion consults the pool before allocating. The infallible
/// [`MemoryPool::grow`] is forwarded to both pools without any check or rollback
/// (`StockedGreedyPool::grow` and `FairSpillPool::grow` both add unconditionally),
/// so it is charged but never rejected: the budget bounds tracked,
/// spill-checkable reservations, not process RSS.
///
/// The flow pool is the reporting side: [`MemoryPool::name`],
/// [`MemoryPool::memory_limit`] and [`MemoryPool::reserved`] report the flow
/// scope, because that is the tighter bound a single scoped query runs under.
/// Note that [`MemoryPool::reserved`] is the flow's reservation, which is
/// *also* counted in the node pool's `reserved()`.
#[derive(Debug)]
pub(super) struct NestedMemoryPool {
    /// Node-wide pool of the engine (`query.memory_pool_size`), shared by every
    /// query of this process.
    node: Arc<dyn MemoryPool>,
    /// Budget of the single flow the scoped query belongs to.
    flow: Arc<dyn MemoryPool>,
}

impl NestedMemoryPool {
    /// Nests `flow` inside `node`.
    pub(super) fn new(node: Arc<dyn MemoryPool>, flow: Arc<dyn MemoryPool>) -> Self {
        Self { node, flow }
    }
}

impl fmt::Display for NestedMemoryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(node: {}, flow: {})",
            self.name(),
            self.node,
            self.flow
        )
    }
}

impl MemoryPool for NestedMemoryPool {
    fn name(&self) -> &str {
        "flow-scoped"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        // A consumer must be known to both pools, otherwise the pool that
        // misses the registration cannot account for its reservations (or, for
        // `FairSpillPool`, cannot compute a fair share).
        self.node.register(consumer);
        self.flow.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.flow.unregister(consumer);
        self.node.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.node.grow(reservation, additional);
        self.flow.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.flow.shrink(reservation, shrink);
        self.node.shrink(reservation, shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DfResult<()> {
        // Node first: when the node is out of budget no flow gets the memory,
        // and the node's own error (with its top consumers) is reported.
        self.node.try_grow(reservation, additional)?;
        if let Err(error) = self.flow.try_grow(reservation, additional) {
            // The node charge was already taken but the flow refused, so give
            // the node reservation back before reporting the flow error, which
            // names the (tighter) limit the caller actually hit.
            self.node.shrink(reservation, additional);
            return Err(error);
        }
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.flow.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.flow.memory_limit()
    }
}

/// A wrapper around a memory pool that records metrics.
///
/// This wrapper intercepts all memory pool operations and updates
/// Prometheus metrics for monitoring query memory usage and rejections.
///
/// The inner pool is a [`bounded_memory_pool`], so it preserves top-consumer
/// error context on rejection.
#[derive(Debug)]
pub(super) struct MetricsMemoryPool {
    inner: Arc<dyn MemoryPool>,
}

impl MetricsMemoryPool {
    /// Create a new metrics-wrapped memory pool with the given size limit and
    /// allocation policy.
    pub(super) fn new(limit: usize, policy: QueryMemoryPoolPolicy) -> Self {
        Self {
            inner: bounded_memory_pool(limit, policy),
        }
    }
}

impl fmt::Display for MetricsMemoryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(inner_pool: {})", self.name(), self.inner)
    }
}

impl MemoryPool for MetricsMemoryPool {
    fn name(&self) -> &str {
        "metrics"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }

    // A request for no bytes asks the pool for nothing: it is not a reservation, so it is not
    // admitted, refused or recorded. Passing it on is what turns "the pool is oversubscribed"
    // into a refusal of a call that would not have changed the figure.

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        if additional == 0 {
            return;
        }
        self.inner.grow(reservation, additional);
        // Move the gauge by the granted delta instead of setting it from `reserved()`: two
        // threads that each read `reserved()` and then set the gauge can publish a stale figure
        // after the other published the newer one, and no later read can tell that happened.
        QUERY_MEMORY_POOL_USAGE_BYTES.add(additional as i64);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        if shrink == 0 {
            return;
        }
        self.inner.shrink(reservation, shrink);
        QUERY_MEMORY_POOL_USAGE_BYTES.sub(shrink as i64);
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion_common::Result<()> {
        if additional == 0 {
            return Ok(());
        }
        let result = self.inner.try_grow(reservation, additional);
        match &result {
            Ok(()) => QUERY_MEMORY_POOL_USAGE_BYTES.add(additional as i64),
            Err(_) => QUERY_MEMORY_POOL_REJECTED_TOTAL.inc(),
        }
        result
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

#[cfg(test)]
mod tests {
    mod factorized_join_agg_tests;

    use std::sync::atomic::{AtomicBool, Ordering};

    use common_base::Plugins;
    use common_base::memory_limit::MemoryLimit;
    use common_base::readable_size::ReadableSize;
    use common_error::ext::BoxedError;
    use common_function::aggrs::aggr_wrapper::StateWrapper;
    use common_recordbatch::{RecordBatch, RecordBatches, SendableRecordBatchStream};
    use common_time::Timestamp;
    use common_time::timestamp::TimeUnit;
    use datafusion::error::DataFusionError;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryLimit as DfMemoryLimit};
    use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
    use datafusion::functions_aggregate::count::{Count, count_udaf};
    use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion::physical_plan::Partitioning;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::display::{DisplayAs, DisplayFormatType};
    use datafusion::physical_plan::expressions::lit;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::sorts::partial_sort::PartialSortExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
    use datafusion::physical_plan::{PhysicalExpr, collect, displayable};
    use datafusion_common::ScalarValue;
    use datafusion_common::config::SpillCompression;
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_expr::{Accumulator, Operator, Volatility, create_udaf};
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::{BinaryExpr, Column as PhysicalColumn};
    use datafusion_physical_expr::{LexOrdering, PhysicalSortExpr};
    use datatypes::arrow::array::{ArrayRef, AsArray};
    use datatypes::arrow::compute::SortOptions;
    use datatypes::arrow::datatypes::{DataType, Int64Type, TimestampMillisecondType};
    use datatypes::schema::SchemaRef;
    use datatypes::vectors::{Float64Vector, StringVector, TimestampMillisecondVector, VectorRef};
    use promql::extension_plan::{FusedSeries, RawSeriesSource};
    use session::context::{QueryContext, QueryContextBuilder};
    use store_api::metadata::RegionMetadataRef;
    use store_api::region_engine::{
        PartitionRange, PrepareRequest, QueryScanContext, RegionScanner, ScanSplit, ScanSplitKind,
        ScannerProperties,
    };
    use store_api::storage::{RegionId, ScanReadPolicy, ScanRequest, TimeSeriesDistribution};
    use table::table::scan::{PartialStatAggrExec, PartialStatAggrRule, RegionScanExec};

    use super::*;
    use crate::dist_plan::{MergeScanExec, MergeScanLogicalPlan};
    use crate::optimizer::test_util::{
        body_is_not_null, log_region_metadata, metadata_aggr_scanner, mock_table_provider,
        unassigned_log_region_scan,
    };
    use crate::options::{QueryOptions, QuerySpillCompression, QuerySpillMode};
    use crate::query_engine::runtime::{
        DefaultQueryRuntimeProvider, QueryRuntimeContext, QueryRuntimeProvider,
        QueryRuntimeProviderRef,
    };
    use datafusion_expr::UserDefinedLogicalNode;

    #[derive(Default)]
    struct TestRawMergePlanner {
        disjoint: bool,
    }

    #[async_trait]
    impl ExtensionPlanner for TestRawMergePlanner {
        async fn plan_extension(
            &self,
            _planner: &dyn PhysicalPlanner,
            node: &dyn UserDefinedLogicalNode,
            _logical_inputs: &[&DfLogicalPlan],
            _physical_inputs: &[Arc<dyn ExecutionPlan>],
            session: &dyn Session,
            _planning_ctx: &PhysicalPlanningContext,
        ) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
            let Some(scan) = node.as_any().downcast_ref::<MergeScanLogicalPlan>() else {
                return Ok(None);
            };
            let session = session.as_any().downcast_ref::<SessionState>().unwrap();
            let merge = MergeScanExec::new(
                session,
                table::table_name::TableName::new("c", "s", "metric"),
                vec![
                    store_api::storage::RegionId::new(1, 1),
                    store_api::storage::RegionId::new(1, 2),
                ],
                scan.input().clone(),
                scan.schema().as_arrow(),
                Arc::new(crate::region_query::tests::PlanningOnlyRegionQueryHandler),
                QueryContext::arc(),
                session.config().target_partitions(),
                None,
                false,
            )?
            .with_raw_series_disjoint(self.disjoint)?;
            Ok(Some(Arc::new(merge)))
        }
    }

    /// Run the real analyzer and normal DataFusion optimizer pipeline, not a hand-built projection.
    #[tokio::test]
    async fn analyzer_to_fused_reconciles_only_fragmented_raw_frames() {
        use common_query::series_frame::series_frame_ordering;
        use datafusion::datasource::DefaultTableSource;
        use datafusion_expr::{Extension, LogicalPlanBuilder};
        use datafusion_optimizer::analyzer::AnalyzerRule;
        use datatypes::series::SeriesOrdering;
        use datatypes::series::samples::{FieldSpec, SeriesSchema};
        use datatypes::series::time::{EvalGrid, GridSpec};
        use promql::extension_plan::{FusedSeriesBinding, SeriesRepartitionExec};
        use promql::native::plan::{
            BoundInput, BoundInstant, InstantValue, NativeExpr, NativeNode, NativeTree, NativeType,
        };
        use store_api::storage::RegionId;

        let table = LogicalPlanBuilder::scan(
            "metric",
            Arc::new(DefaultTableSource::new(Arc::new(
                crate::optimizer::test_util::mock_table_provider(RegionId::new(1, 1)),
            ))),
            None,
        )
        .unwrap()
        .build()
        .unwrap();
        let raw = RawSeriesSource::try_new(
            Arc::from("metric"),
            vec!["host".into()],
            vec!["v0".into()],
            table,
        )
        .unwrap();
        let grid = Arc::new(EvalGrid::try_new(GridSpec::try_new(0, 1, 1).unwrap()).unwrap());
        let raw_type = NativeType::Samples(Arc::new(SeriesSchema {
            fields: vec![FieldSpec { name: "v0".into() }].into(),
            eval_grid: None,
        }));
        let evaluated = NativeType::Samples(Arc::new(SeriesSchema {
            fields: vec![FieldSpec { name: "v0".into() }].into(),
            eval_grid: Some(Arc::clone(&grid)),
        }));
        let tree = NativeTree::try_new(NativeNode {
            expr: NativeExpr::Instant {
                input: Box::new(NativeNode {
                    expr: NativeExpr::Input(BoundInput {
                        source_index: 0,
                        output: raw_type.clone(),
                        ordering: SeriesOrdering::Contiguous,
                        time_unit: Default::default(),
                    }),
                    output: raw_type,
                }),
                op: BoundInstant {
                    lookback_ms: 0,
                    offset_ms: 0,
                    at_ms: None,
                    value: InstantValue::Sample,
                    output_grid: Arc::clone(&grid),
                },
            },
            output: evaluated,
        })
        .unwrap();
        let output = datafusion_common::DFSchema::from_unqualified_fields(
            vec![
                arrow_schema::Field::new(
                    "time",
                    arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                    false,
                ),
                arrow_schema::Field::new("v0", arrow_schema::DataType::Float64, true),
                arrow_schema::Field::new("host", arrow_schema::DataType::Utf8, true),
            ]
            .into(),
            Default::default(),
        )
        .unwrap();
        let raw_plan = DfLogicalPlan::Extension(Extension {
            node: Arc::new(raw),
        });
        for (disjoint, needs_router) in [(true, true), (false, true)] {
            let fused = FusedSeries::try_new(
                Arc::from("metric"),
                tree.clone(),
                FusedSeriesBinding {
                    grid: Arc::clone(&grid),
                    time_index: "time".into(),
                    tags: vec!["host".into()],
                    metric_name: Some(Arc::from("metric")),
                },
                vec![raw_plan.clone()],
                Arc::new(output.clone()),
            )
            .unwrap();
            let logical = DfLogicalPlan::Extension(Extension {
                node: Arc::new(fused),
            });
            let analyzed = DistPlannerAnalyzer::default()
                .analyze(
                    logical,
                    &datafusion_common::config::ConfigOptions::default(),
                )
                .unwrap();
            let session = SessionStateBuilder::new().with_default_features().build();
            let physical = DefaultPhysicalPlanner::with_extension_planners(vec![
                Arc::new(PromExtensionPlanner),
                Arc::new(TestRawMergePlanner { disjoint }),
            ])
            .create_physical_plan(&analyzed, &session)
            .await
            .unwrap();
            let child = physical.children()[0];
            assert_eq!(
                child.downcast_ref::<SeriesRepartitionExec>().is_some(),
                needs_router,
                "disjoint={disjoint}: {analyzed}"
            );
            if let Some(router) = child.downcast_ref::<SeriesRepartitionExec>() {
                // A router by the raw primary key reconciles interleaved frames into contiguous
                // series; the ordering below it is whatever the region's read declared.
                assert!(matches!(
                    series_frame_ordering(router.children()[0].schema().as_ref()).unwrap(),
                    SeriesOrdering::Contiguous | SeriesOrdering::Interleaved
                ));
            }
            assert_eq!(
                series_frame_ordering(child.schema().as_ref()).unwrap(),
                SeriesOrdering::Contiguous
            );
        }
    }

    fn new_query_engine_state() -> QueryEngineState {
        new_query_engine_state_with(Plugins::default(), QueryOptions::default())
    }

    fn new_query_engine_state_with(plugins: Plugins, options: QueryOptions) -> QueryEngineState {
        QueryEngineState::new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            None,
            None,
            None,
            None,
            None,
            false,
            plugins,
            options,
        )
    }

    #[tokio::test]
    async fn test_metadata_aggr_optimizer_preserves_exact_and_residual_counts() {
        use datafusion::physical_plan::PhysicalExpr;
        use datafusion::physical_plan::expressions::BinaryExpr;
        use datafusion::physical_plan::projection::ProjectionExec;
        use datafusion_expr::Operator;

        let session = new_query_engine_state().session_state();
        let rules: Vec<_> = session
            .physical_optimizers()
            .iter()
            .filter(|rule| matches!(rule.name(), "aggregate_statistics" | "partial_stat_aggr"))
            .collect();
        assert_eq!(rules.len(), 2);

        let projections: [(Option<Arc<dyn PhysicalExpr>>, bool); 4] = [
            (None, true),
            (Some(lit(1_i64)), true),
            (
                Some(Arc::new(BinaryExpr::new(
                    lit(1_i64),
                    Operator::Plus,
                    lit(1_i64),
                ))),
                false,
            ),
            (Some(lit(ScalarValue::Int64(None))), false),
        ];
        for (projection, expect_split) in projections {
            let scan = metadata_aggr_scan();
            let input: Arc<dyn ExecutionPlan> = match projection {
                Some(expr) => Arc::new(
                    ProjectionExec::try_new(vec![(expr, "value".to_owned())], scan).unwrap(),
                ),
                None => scan,
            };
            let mut plan: Arc<dyn ExecutionPlan> =
                metadata_aggr_aggregate(input, AggregateMode::Single, count_udaf());
            for rule in &rules {
                plan = rule.optimize(plan, session.config().options()).unwrap();
            }
            let text = displayable(plan.as_ref()).indent(true).to_string();
            let result = collect(plan, session.task_ctx()).await.unwrap();
            assert_eq!(
                ScalarValue::try_from_array(result[0].column(0), 0).unwrap(),
                ScalarValue::Int64(Some(17)),
                "{text}"
            );
            assert_eq!(
                text.contains("PartialStatAggrExec: exact_rows=10"),
                expect_split,
                "{text}"
            );
        }
    }

    #[tokio::test]
    async fn test_metadata_aggr_optimizer_checks_function_identity() {
        let session = new_query_engine_state().session_state();
        let rule = PartialStatAggrRule::new(
            common_function::aggrs::aggr_wrapper::classify_builtin_stat_aggr,
        );
        let user_aggregate = |name| {
            Arc::new(create_udaf(
                name,
                vec![DataType::Int64],
                Arc::new(DataType::Int64),
                Volatility::Immutable,
                Arc::new(|_| Ok(Box::new(CountTwice::default()))),
                Arc::new(vec![DataType::Int64]),
            ))
        };
        let user_count = user_aggregate("count");
        for (function, expect_split, expected) in [
            (count_udaf(), true, 17),
            (user_count.clone(), false, 34),
            (user_aggregate("__count_state"), false, 34),
        ] {
            let aggregate =
                metadata_aggr_aggregate(metadata_aggr_scan(), AggregateMode::Single, function);
            let plan = rule
                .optimize(aggregate, session.config().options())
                .unwrap();
            let text = displayable(plan.as_ref()).indent(true).to_string();
            assert_eq!(text.contains("PartialStatAggrExec"), expect_split, "{text}");
            assert_eq!(
                aggregate_result(plan, &session).await,
                ScalarValue::Int64(Some(expected)),
                "{text}"
            );
        }

        let state = AggregateUDF::from(StateWrapper::new(user_count.as_ref().clone()).unwrap());
        assert_eq!(state.name(), "__count_state");
        let wrapper = state.inner().downcast_ref::<StateWrapper>().unwrap();
        assert!(!wrapper.inner().inner().is::<Count>());
        let aggregate =
            metadata_aggr_aggregate(metadata_aggr_scan(), AggregateMode::Single, Arc::new(state));
        let plan = rule
            .optimize(aggregate, session.config().options())
            .unwrap();
        let text = displayable(plan.as_ref()).indent(true).to_string();
        assert!(!text.contains("PartialStatAggrExec"), "{text}");
        let ScalarValue::Struct(state) = aggregate_result(plan, &session).await else {
            panic!("expected a distributed aggregate state");
        };
        assert_eq!(state.num_columns(), 1);
        assert_eq!(
            ScalarValue::try_from_array(state.column(0), 0).unwrap(),
            ScalarValue::Int64(Some(34))
        );
    }

    #[tokio::test]
    async fn test_metadata_aggr_optimizer_ignores_partitioned_scan() {
        let session = new_query_engine_state().session_state();
        let scan = metadata_aggr_scan();
        let ranges = scan.get_partition_ranges();
        assert_eq!(ranges.len(), 3);
        let partitions = vec![ranges[..1].to_vec(), ranges[1..].to_vec()];
        let mut scanner = metadata_aggr_scanner(10, [3, 4]);
        scanner
            .prepare(PrepareRequest::default().with_ranges(partitions.clone()))
            .unwrap();
        let Some(ScanSplit::Statistics(split)) = scanner.take_split(ScanSplitKind::Statistics)
        else {
            panic!("the partitioned scanner keeps its split");
        };
        assert_eq!(split.exact_rows(), Some(10));

        let scan = Arc::new(scan.with_new_partitions(partitions, 2).unwrap());
        assert!(scan.is_partition_set());
        let partial = metadata_aggr_aggregate(scan, AggregateMode::Partial, count_udaf());
        let rule = PartialStatAggrRule::new(
            common_function::aggrs::aggr_wrapper::classify_builtin_stat_aggr,
        );
        let checked = rule
            .optimize(partial.clone(), session.config().options())
            .unwrap();
        let text = displayable(checked.as_ref()).indent(true).to_string();
        assert!(!text.contains("PartialStatAggrExec"), "{text}");
        let plan = finish_count(checked, &partial);
        assert_eq!(
            aggregate_result(plan, &session).await,
            ScalarValue::Int64(Some(17))
        );
    }

    #[tokio::test]
    async fn test_metadata_aggr_parallelizes_residual_ranges() {
        let session = new_query_engine_state().session_state();
        let partial =
            metadata_aggr_aggregate(metadata_aggr_scan(), AggregateMode::Partial, count_udaf());
        let mut config = session.config().options().as_ref().clone();
        config.execution.target_partitions = 2;
        config
            .extensions
            .insert(crate::optimizer::parallelize_scan::ParallelizeScanOptions {
                min_rows_per_scan_partition: 1,
            });
        let rule = PartialStatAggrRule::new(
            common_function::aggrs::aggr_wrapper::classify_builtin_stat_aggr,
        );
        let wrapped = rule.optimize(partial.clone(), &config).unwrap();
        assert!(wrapped.is::<PartialStatAggrExec>());
        let plan = ParallelizeScan.optimize(wrapped, &config).unwrap();
        assert_eq!(plan.properties().output_partitioning().partition_count(), 2);
        let children = plan.children();
        let residual_partial = children[0].downcast_ref::<AggregateExec>().unwrap();
        let residual_scan = residual_partial
            .input()
            .downcast_ref::<RegionScanExec>()
            .unwrap();
        assert!(residual_scan.is_partition_set());

        let mut states = Vec::new();
        for partition in 0..2 {
            let batches = datafusion::physical_plan::common::collect(
                plan.execute(partition, session.task_ctx()).unwrap(),
            )
            .await
            .unwrap();
            let mut rows = Vec::new();
            for batch in batches {
                rows.extend(
                    batch
                        .column(0)
                        .as_primitive::<Int64Type>()
                        .values()
                        .iter()
                        .copied(),
                );
            }
            states.push(rows);
        }
        assert_eq!(states[0].len(), 2);
        assert_eq!(states[0][1], 10);
        assert_eq!(states[1].len(), 1);
        let mut residual_states = [states[0][0], states[1][0]];
        residual_states.sort_unstable();
        assert_eq!(residual_states, [3, 4]);
        assert_eq!(
            aggregate_result(finish_count(plan, &partial), &session).await,
            ScalarValue::Int64(Some(17))
        );
    }

    #[tokio::test]
    async fn test_metadata_aggr_optimizer_rebinds_multi_state_and_preserves_unmatched_split() {
        use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
        use datafusion::physical_plan::expressions::Column as PhysicalColumn;
        use datafusion::physical_plan::projection::ProjectionExec;
        use store_api::region_engine::{ExactColumnStats, ExactValueStat, MetadataAggrStats};

        use crate::optimizer::test_util::metadata_aggr_ts_scanner;

        let session = new_query_engine_state().session_state();
        let rule = PartialStatAggrRule::new(
            common_function::aggrs::aggr_wrapper::classify_builtin_stat_aggr,
        );

        let mut columns = std::collections::HashMap::new();
        columns.insert(
            2,
            ExactColumnStats {
                null_count: Some(0),
                min_value: ExactValueStat::Value(ScalarValue::TimestampMillisecond(
                    Some(100),
                    None,
                )),
                max_value: ExactValueStat::Value(ScalarValue::TimestampMillisecond(
                    Some(500),
                    None,
                )),
            },
        );
        let stats = MetadataAggrStats {
            exact_rows: Some(4),
            columns,
        };

        // First: an unsupported sibling aggregate (`MAX(body)`) must leave the
        // shared scanner's one-shot split unconsumed.
        let scan = Arc::new(
            RegionScanExec::new(
                metadata_aggr_ts_scanner(stats.clone(), Some(vec![250, 800])),
                ScanRequest::default(),
                None,
            )
            .unwrap(),
        );
        let scan_schema = scan.schema();
        let count_expr = AggregateExprBuilder::new(count_udaf(), vec![lit(1_i64)])
            .schema(scan_schema.clone())
            .alias("cnt")
            .build()
            .unwrap();
        let unsupported_max_body = AggregateExprBuilder::new(
            max_udaf(),
            vec![Arc::new(PhysicalColumn::new("body", 0)) as _],
        )
        .schema(scan_schema.clone())
        .alias("max_body")
        .build()
        .unwrap();
        let mixed_agg: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(vec![]),
                vec![Arc::new(count_expr), Arc::new(unsupported_max_body)],
                vec![None, None],
                scan.clone(),
                scan_schema,
            )
            .unwrap(),
        );
        let untouched = rule
            .optimize(mixed_agg, session.config().options())
            .unwrap();
        let text = displayable(untouched.as_ref()).indent(true).to_string();
        assert!(!text.contains("PartialStatAggrExec"), "{text}");
        assert!(
            scan.peek_statistics_split_stats().is_some(),
            "failed rewrite must not consume shared scanner split"
        );

        // Now place a reordered + aliased projection (`ts AS event_ts`, `1 AS one`)
        // over the same unconsumed scan and merge `COUNT(one), MIN(event_ts), MAX(event_ts)`.
        let projected: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![
                    (
                        Arc::new(PhysicalColumn::new("ts", 1)) as _,
                        "event_ts".to_owned(),
                    ),
                    (lit(1_i64), "one".to_owned()),
                ],
                scan,
            )
            .unwrap(),
        );
        let proj_schema = projected.schema();
        let cnt = AggregateExprBuilder::new(
            count_udaf(),
            vec![Arc::new(PhysicalColumn::new("one", 1)) as _],
        )
        .schema(proj_schema.clone())
        .alias("cnt")
        .build()
        .unwrap();
        let min_ts = AggregateExprBuilder::new(
            min_udaf(),
            vec![Arc::new(PhysicalColumn::new("event_ts", 0)) as _],
        )
        .schema(proj_schema.clone())
        .alias("min_ts")
        .build()
        .unwrap();
        let max_ts = AggregateExprBuilder::new(
            max_udaf(),
            vec![Arc::new(PhysicalColumn::new("event_ts", 0)) as _],
        )
        .schema(proj_schema.clone())
        .alias("max_ts")
        .build()
        .unwrap();
        let multi_agg: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(vec![]),
                vec![Arc::new(cnt), Arc::new(min_ts), Arc::new(max_ts)],
                vec![None, None, None],
                projected,
                proj_schema,
            )
            .unwrap(),
        );
        let optimized = rule
            .optimize(multi_agg, session.config().options())
            .unwrap();
        let text = displayable(optimized.as_ref()).indent(true).to_string();
        assert!(text.contains("PartialStatAggrExec: exact_rows=4"), "{text}");
        let batches = collect(optimized, session.task_ctx()).await.unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            ScalarValue::Int64(Some(6))
        );
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(1), 0).unwrap(),
            ScalarValue::TimestampMillisecond(Some(100), None)
        );
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(2), 0).unwrap(),
            ScalarValue::TimestampMillisecond(Some(800), None)
        );
    }

    #[tokio::test]
    async fn test_metadata_aggr_extrema_only_resists_aggregate_statistics_rerun() {
        use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
        use datafusion::physical_plan::expressions::Column as PhysicalColumn;
        use store_api::region_engine::{ExactColumnStats, ExactValueStat, MetadataAggrStats};

        use crate::optimizer::test_util::metadata_aggr_ts_scanner;

        let session = new_query_engine_state().session_state();
        let rules: Vec<_> = session
            .physical_optimizers()
            .iter()
            .filter(|rule| matches!(rule.name(), "aggregate_statistics" | "partial_stat_aggr"))
            .collect();

        let mut columns = std::collections::HashMap::new();
        columns.insert(
            2,
            ExactColumnStats {
                null_count: None,
                min_value: ExactValueStat::Value(ScalarValue::TimestampMillisecond(Some(42), None)),
                max_value: ExactValueStat::Value(ScalarValue::TimestampMillisecond(
                    Some(777),
                    None,
                )),
            },
        );
        let extrema_only = MetadataAggrStats {
            exact_rows: None,
            columns,
        };
        let scan: Arc<dyn ExecutionPlan> = Arc::new(
            RegionScanExec::new(
                metadata_aggr_ts_scanner(extrema_only, None),
                ScanRequest::default(),
                None,
            )
            .unwrap(),
        );
        let schema = scan.schema();
        let min_ts = AggregateExprBuilder::new(
            min_udaf(),
            vec![Arc::new(PhysicalColumn::new("ts", 1)) as _],
        )
        .schema(schema.clone())
        .alias("min_ts")
        .build()
        .unwrap();
        let max_ts = AggregateExprBuilder::new(
            max_udaf(),
            vec![Arc::new(PhysicalColumn::new("ts", 1)) as _],
        )
        .schema(schema.clone())
        .alias("max_ts")
        .build()
        .unwrap();
        let mut plan: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(vec![]),
                vec![Arc::new(min_ts), Arc::new(max_ts)],
                vec![None, None],
                scan,
                schema,
            )
            .unwrap(),
        );
        // Run both physical optimizer rules twice to verify that the first
        // pass removes the residual scan before `AggregateStatistics` runs again.
        for _ in 0..2 {
            for rule in &rules {
                plan = rule.optimize(plan, session.config().options()).unwrap();
            }
        }
        let text = displayable(plan.as_ref()).indent(true).to_string();
        assert!(!text.contains("RegionScanExec"), "{text}");
        let batches = collect(plan, session.task_ctx()).await.unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            ScalarValue::TimestampMillisecond(Some(42), None)
        );
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(1), 0).unwrap(),
            ScalarValue::TimestampMillisecond(Some(777), None)
        );
    }

    fn metadata_aggr_scan() -> Arc<RegionScanExec> {
        let scanner = metadata_aggr_scanner(10, [3, 4]);
        Arc::new(RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap())
    }

    fn metadata_aggr_aggregate(
        input: Arc<dyn ExecutionPlan>,
        mode: AggregateMode,
        function: Arc<AggregateUDF>,
    ) -> Arc<AggregateExec> {
        let schema = input.schema();
        let aggregate = AggregateExprBuilder::new(function, vec![lit(1_i64)])
            .schema(schema.clone())
            .alias("count")
            .build()
            .unwrap();
        Arc::new(
            AggregateExec::try_new(
                mode,
                PhysicalGroupBy::new_single(vec![]),
                vec![Arc::new(aggregate)],
                vec![None],
                input,
                schema,
            )
            .unwrap(),
        )
    }

    fn finish_count(plan: Arc<dyn ExecutionPlan>, partial: &AggregateExec) -> Arc<AggregateExec> {
        Arc::new(
            AggregateExec::try_new(
                AggregateMode::Final,
                partial.group_expr().clone(),
                partial.aggr_expr().to_vec(),
                partial.filter_expr().to_vec(),
                Arc::new(CoalescePartitionsExec::new(plan)),
                partial.input_schema(),
            )
            .unwrap(),
        )
    }

    async fn aggregate_result(plan: Arc<dyn ExecutionPlan>, session: &SessionState) -> ScalarValue {
        let batches = collect(plan, session.task_ctx()).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap()
    }

    #[derive(Debug, Default)]
    struct CountTwice(i64);

    impl Accumulator for CountTwice {
        fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
            self.0 += 2 * values[0].len() as i64;
            Ok(())
        }

        fn evaluate(&mut self) -> DfResult<ScalarValue> {
            Ok(ScalarValue::Int64(Some(self.0)))
        }

        fn size(&self) -> usize {
            std::mem::size_of_val(self)
        }

        fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
            Ok(vec![self.evaluate()?])
        }

        fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
            self.0 += states[0]
                .as_primitive::<Int64Type>()
                .iter()
                .flatten()
                .sum::<i64>();
            Ok(())
        }
    }

    struct TestRuntimeProvider {
        build_called: AtomicBool,
        configure_called: AtomicBool,
    }

    impl TestRuntimeProvider {
        fn new() -> Self {
            Self {
                build_called: AtomicBool::new(false),
                configure_called: AtomicBool::new(false),
            }
        }
    }

    impl QueryRuntimeProvider for TestRuntimeProvider {
        fn configure_session_config(
            &self,
            ctx: QueryRuntimeContext<'_>,
            config: &mut SessionConfig,
        ) {
            assert_eq!(ctx.resolved_memory_pool_size, 1024);
            self.configure_called.store(true, Ordering::SeqCst);
            *config = config.clone().with_target_partitions(7);
        }

        fn build_runtime_env(
            &self,
            ctx: QueryRuntimeContext<'_>,
            builder: RuntimeEnvBuilder,
        ) -> DfResult<Arc<RuntimeEnv>> {
            assert_eq!(ctx.resolved_memory_pool_size, 1024);
            self.build_called.store(true, Ordering::SeqCst);
            builder
                .with_memory_pool(Arc::new(GreedyMemoryPool::new(2048)))
                .build()
                .map(Arc::new)
        }
    }

    struct ErrorRuntimeProvider;

    impl QueryRuntimeProvider for ErrorRuntimeProvider {
        fn build_runtime_env(
            &self,
            _ctx: QueryRuntimeContext<'_>,
            _builder: RuntimeEnvBuilder,
        ) -> DfResult<Arc<RuntimeEnv>> {
            Err(DataFusionError::Execution("runtime provider error".into()))
        }
    }

    #[test]
    fn query_runtime_default_provider_keeps_bounded_memory_pool() {
        let state = new_query_engine_state_with(
            Plugins::default(),
            QueryOptions {
                memory_pool_size: MemoryLimit::Size(ReadableSize(1024)),
                ..Default::default()
            },
        );

        assert!(matches!(
            state
                .session_state()
                .runtime_env()
                .memory_pool
                .memory_limit(),
            DfMemoryLimit::Finite(1024)
        ));
    }

    #[test]
    fn runtime_env_with_memory_pool_swaps_only_the_pool() {
        let state = new_query_engine_state_with(
            Plugins::default(),
            QueryOptions {
                memory_pool_size: MemoryLimit::Size(ReadableSize(1024)),
                ..Default::default()
            },
        );

        let pool = bounded_memory_pool(4096, QueryMemoryPoolPolicy::Fair);
        // A scoped pool must not publish the node-wide query memory metrics.
        assert!(!pool.is::<MetricsMemoryPool>());
        let scoped = state.runtime_env_with_memory_pool(pool.clone());

        // The scoped runtime reports the flow bound: the installed pool is a
        // `NestedMemoryPool` wrapping the flow pool, not the flow pool itself.
        assert!(matches!(
            scoped.memory_pool.memory_limit(),
            DfMemoryLimit::Finite(4096)
        ));
        assert_eq!(0, pool.reserved());
        assert_eq!(0, scoped.memory_pool.reserved());
        // ...while every other runtime component stays shared with the engine
        // instead of being rebuilt (no second spill budget, same object stores).
        assert!(Arc::ptr_eq(
            &scoped.disk_manager,
            &state.runtime_env.disk_manager
        ));
        assert!(Arc::ptr_eq(
            &scoped.cache_manager,
            &state.runtime_env.cache_manager
        ));
        assert!(Arc::ptr_eq(
            &scoped.object_store_registry,
            &state.runtime_env.object_store_registry
        ));
        // The engine-configured state keeps its own pool.
        assert!(matches!(
            state
                .session_state()
                .runtime_env()
                .memory_pool
                .memory_limit(),
            DfMemoryLimit::Finite(1024)
        ));
    }

    /// A caller that installs the engine's own pool as a scope must not get a
    /// wrapper that charges every reservation twice.
    #[test]
    fn runtime_env_with_memory_pool_reuses_the_engine_pool_when_it_is_the_node_pool() {
        let state = new_query_engine_state_with(
            Plugins::default(),
            QueryOptions {
                memory_pool_size: MemoryLimit::Size(ReadableSize(1024)),
                ..Default::default()
            },
        );
        let node_pool = state.runtime_env.memory_pool.clone();

        let scoped = state.runtime_env_with_memory_pool(node_pool.clone());
        assert!(Arc::ptr_eq(&scoped.memory_pool, &node_pool));
        assert!(Arc::ptr_eq(
            &scoped.disk_manager,
            &state.runtime_env.disk_manager
        ));

        // One registration, one charge: a nested wrapper around the same pool
        // would register the consumer twice and charge `2n`.
        let reservation = MemoryConsumer::new("same_pool").register(&scoped.memory_pool);
        reservation.try_grow(1024).unwrap();
        assert_eq!(1024, reservation.size());
        assert_eq!(1024, node_pool.reserved());
        // The limit is still the engine's, and the pool is exhausted now.
        assert!(matches!(
            scoped.memory_pool.memory_limit(),
            DfMemoryLimit::Finite(1024)
        ));
        reservation.try_grow(1).unwrap_err();
        assert_eq!(1024, node_pool.reserved());
    }

    /// `apply_query_options` derives bucket-plan admission from the request switch and the finite
    /// planning budget, and every request recomputes it over the same session.
    #[test]
    fn apply_query_options_recomputes_bucket_plan_admission_per_request() {
        let state = new_query_engine_state_with(
            Plugins::default(),
            QueryOptions {
                memory_pool_size: MemoryLimit::Size(ReadableSize(1024)),
                ..Default::default()
            },
        );
        let bucket_ctx = |enabled: bool| {
            Arc::new(
                QueryContextBuilder::default()
                    .set_extension(
                        "query.experimental_group_key_bucket".to_string(),
                        enabled.to_string(),
                    )
                    .build(),
            )
        };
        let chunk_options = |session: &SessionState| {
            session
                .config_options()
                .extensions
                .get::<TimeRangeChunkOptions>()
                .copied()
                .expect("apply_query_options records the chunk options")
        };

        // Default off with a finite engine pool: bucket planning is not admitted and no budget
        // is extracted.
        let mut session = state.session_state();
        state
            .apply_query_options(&mut session, QueryContext::arc())
            .unwrap();
        assert!(!chunk_options(&session).bucket_plan_admitted());
        assert_eq!(None, chunk_options(&session).bucket_budget_bytes);

        // The same session turns the switch on, off and on again; each request recomputes the
        // admission instead of keeping an earlier value.
        state
            .apply_query_options(&mut session, bucket_ctx(true))
            .unwrap();
        assert!(chunk_options(&session).bucket_plan_admitted());
        assert_eq!(Some(1024), chunk_options(&session).bucket_budget_bytes);

        state
            .apply_query_options(&mut session, bucket_ctx(false))
            .unwrap();
        assert!(!chunk_options(&session).bucket_plan_admitted());
        assert_eq!(None, chunk_options(&session).bucket_budget_bytes);

        state
            .apply_query_options(&mut session, bucket_ctx(true))
            .unwrap();
        assert!(chunk_options(&session).bucket_plan_admitted());
        assert_eq!(Some(1024), chunk_options(&session).bucket_budget_bytes);
    }

    #[test]
    fn nested_memory_pool_rejects_scoped_reservation_over_the_node_limit() {
        // Node pool of 100B and a looser 4KB flow budget: only the node pool can
        // reject, so a scoped query cannot spend more than the node allows.
        let node: Arc<dyn MemoryPool> = bounded_memory_pool(100, QueryMemoryPoolPolicy::Greedy);
        let flow = bounded_memory_pool(4096, QueryMemoryPoolPolicy::Fair);
        let pool: Arc<dyn MemoryPool> = Arc::new(NestedMemoryPool::new(node.clone(), flow.clone()));

        // Name and limit report the scope, which is the tighter bound a scoped
        // query runs under.
        assert!(matches!(pool.memory_limit(), DfMemoryLimit::Finite(4096)));
        assert!(format!("{pool}").starts_with("flow-scoped(node: "));

        let reservation = MemoryConsumer::new("scoped").register(&pool);
        let error = reservation.try_grow(101).unwrap_err();
        assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
        // The node pool rejected and its error is reported unchanged (the flow
        // budget was never reached).
        assert!(format!("{error}").contains("100.0 B"));
        assert!(!format!("{error}").contains("4.0 KB"));
        // Neither pool keeps a charge and the reservation did not grow.
        assert_eq!(0, node.reserved());
        assert_eq!(0, flow.reserved());
        assert_eq!(0, reservation.size());

        // Exactly at the node limit both pools are charged.
        reservation.try_grow(100).unwrap();
        assert_eq!(100, node.reserved());
        assert_eq!(100, flow.reserved());
        assert_eq!(100, pool.reserved());
        assert_eq!(100, reservation.size());
    }

    #[test]
    fn nested_memory_pools_share_the_node_budget_across_flows() {
        // One 100B node pool, two independent flows with 4KB budgets each.
        let node: Arc<dyn MemoryPool> = bounded_memory_pool(100, QueryMemoryPoolPolicy::Greedy);
        let flow_a = bounded_memory_pool(4096, QueryMemoryPoolPolicy::Fair);
        let flow_b = bounded_memory_pool(4096, QueryMemoryPoolPolicy::Fair);
        let scope_a: Arc<dyn MemoryPool> =
            Arc::new(NestedMemoryPool::new(node.clone(), flow_a.clone()));
        let scope_b: Arc<dyn MemoryPool> =
            Arc::new(NestedMemoryPool::new(node.clone(), flow_b.clone()));

        let a = MemoryConsumer::new("flow_a").register(&scope_a);
        let b = MemoryConsumer::new("flow_b").register(&scope_b);

        // Flow A takes 60 of the node's 100 bytes...
        a.try_grow(60).unwrap();
        // ...so flow B only gets the remaining 40 even though its own budget is
        // 4KB. Without nesting, both flows could take 4KB each.
        b.try_grow(41).unwrap_err();
        assert_eq!(0, b.size());
        b.try_grow(40).unwrap();

        assert_eq!(100, node.reserved());
        assert_eq!(60, flow_a.reserved());
        assert_eq!(40, flow_b.reserved());
        assert_eq!(60, scope_a.reserved());
        assert_eq!(40, scope_b.reserved());

        // With the node pool full, even one more byte of flow A is refused.
        let error = a.try_grow(1).unwrap_err();
        assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
        assert_eq!(100, node.reserved());
        assert_eq!(60, flow_a.reserved());
    }

    #[test]
    fn nested_memory_pool_rolls_back_the_node_charge_when_the_flow_refuses() {
        // Node pool of 1KB and a tight 100B flow budget: the flow is the
        // binding limit, so the node charge must be undone on rejection.
        let node: Arc<dyn MemoryPool> = bounded_memory_pool(1024, QueryMemoryPoolPolicy::Greedy);
        let flow = bounded_memory_pool(100, QueryMemoryPoolPolicy::Fair);
        let pool: Arc<dyn MemoryPool> = Arc::new(NestedMemoryPool::new(node.clone(), flow.clone()));

        let reservation = MemoryConsumer::new("scoped").register(&pool);
        reservation.try_grow(60).unwrap();
        assert_eq!(60, node.reserved());
        assert_eq!(60, flow.reserved());

        // The node would accept 41 more bytes, the flow refuses them.
        let error = reservation.try_grow(41).unwrap_err();
        assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
        // The flow's error (and its limit) is reported, not the node's.
        assert!(format!("{error}").contains("100.0 B"));
        assert!(!format!("{error}").contains("1.0 KB"));

        // Rollback: the node keeps only what both pools granted.
        assert_eq!(60, node.reserved());
        assert_eq!(60, flow.reserved());
        assert_eq!(60, pool.reserved());
        assert_eq!(60, reservation.size());
    }

    #[test]
    fn nested_memory_pool_with_unbounded_node_pool_enforces_only_the_flow_budget() {
        // `query.memory_pool_size = 0` leaves the engine on an
        // unbounded pool; the wrapper must then enforce nothing at node level
        // while still accounting every byte there.
        let node: Arc<dyn MemoryPool> =
            Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
        let flow = bounded_memory_pool(100, QueryMemoryPoolPolicy::Greedy);
        let pool: Arc<dyn MemoryPool> = Arc::new(NestedMemoryPool::new(node.clone(), flow.clone()));
        assert!(matches!(pool.memory_limit(), DfMemoryLimit::Finite(100)));

        let reservation = MemoryConsumer::new("scoped").register(&pool);
        reservation.try_grow(101).unwrap_err();
        assert_eq!(0, node.reserved());
        assert_eq!(0, flow.reserved());

        reservation.try_grow(100).unwrap();
        assert_eq!(100, node.reserved());
        assert_eq!(100, flow.reserved());
    }

    #[test]
    fn query_runtime_provider_from_plugins_builds_runtime_env() {
        let plugins = Plugins::default();
        let provider = Arc::new(TestRuntimeProvider::new());
        plugins.insert::<QueryRuntimeProviderRef>(provider.clone());

        let state = new_query_engine_state_with(
            plugins,
            QueryOptions {
                memory_pool_size: MemoryLimit::Size(ReadableSize(1024)),
                ..Default::default()
            },
        );

        assert!(provider.build_called.load(Ordering::SeqCst));
        assert!(matches!(
            state
                .session_state()
                .runtime_env()
                .memory_pool
                .memory_limit(),
            DfMemoryLimit::Finite(2048)
        ));
    }

    #[test]
    fn query_runtime_provider_from_plugins_configures_session_config() {
        let plugins = Plugins::default();
        let provider = Arc::new(TestRuntimeProvider::new());
        plugins.insert::<QueryRuntimeProviderRef>(provider.clone());

        let state = new_query_engine_state_with(
            plugins,
            QueryOptions {
                memory_pool_size: MemoryLimit::Size(ReadableSize(1024)),
                experimental_spill_mode: QuerySpillMode::Custom,
                experimental_spill_compression: QuerySpillCompression::Zstd,
                ..Default::default()
            },
        );

        assert!(provider.configure_called.load(Ordering::SeqCst));
        assert_eq!(7, state.session_state().config().target_partitions());
        assert_eq!(
            SpillCompression::Zstd,
            state
                .session_state()
                .config()
                .options()
                .execution
                .spill_compression
        );
    }

    #[test]
    fn query_runtime_provider_error_is_returned_by_try_new() {
        let plugins = Plugins::default();
        plugins.insert::<QueryRuntimeProviderRef>(Arc::new(ErrorRuntimeProvider));

        let err = match QueryEngineState::try_new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            None,
            None,
            None,
            None,
            None,
            false,
            plugins,
            QueryOptions::default(),
        ) {
            Err(err) => err,
            Ok(_) => panic!("expected runtime provider error"),
        };

        assert!(
            matches!(err, DataFusionError::Execution(message) if message == "runtime provider error")
        );
    }

    #[test]
    fn query_engine_state_reuses_query_scoped_dyn_filter_registry_lease() {
        let state = new_query_engine_state();
        let query_ctx = QueryContext::arc();

        let first = state
            .acquire_remote_dyn_filter_registry_lease(&query_ctx)
            .unwrap();
        let second = state
            .acquire_remote_dyn_filter_registry_lease(&query_ctx)
            .unwrap();

        assert!(first.ptr_eq(&second));
        assert_eq!(state.dyn_filter_registry_manager().registry_count(), 1);
        assert_eq!(
            first.registry().query_id(),
            query_ctx.remote_query_id_value().unwrap()
        );
    }

    #[test]
    fn query_engine_state_relies_on_query_context_remote_query_id_contract() {
        let state = new_query_engine_state();
        let query_ctx = QueryContext::arc();

        assert!(query_ctx.remote_query_id_value().is_some());

        let lease = state
            .acquire_remote_dyn_filter_registry_lease(&query_ctx)
            .unwrap();

        assert_eq!(
            lease.registry().query_id(),
            query_ctx.remote_query_id_value().unwrap()
        );
        assert_eq!(state.dyn_filter_registry_manager().registry_count(), 1);
    }

    #[test]
    fn query_engine_state_separates_registries_for_different_query_contexts() {
        let state = new_query_engine_state();
        let first_query_ctx = QueryContext::arc();
        let second_query_ctx = QueryContext::arc();

        let first = state
            .acquire_remote_dyn_filter_registry_lease(&first_query_ctx)
            .unwrap();
        let second = state
            .acquire_remote_dyn_filter_registry_lease(&second_query_ctx)
            .unwrap();

        assert!(!first.ptr_eq(&second));
        assert_eq!(state.dyn_filter_registry_manager().registry_count(), 2);
        assert_eq!(
            first.registry().query_id(),
            first_query_ctx.remote_query_id_value().unwrap()
        );
        assert_eq!(
            second.registry().query_id(),
            second_query_ctx.remote_query_id_value().unwrap()
        );
    }

    /// Builds a runtime env through the default provider seam, mirroring what
    /// [`QueryEngineState::try_new`] does.
    fn build_runtime_env(options: &QueryOptions, memory_pool_size: usize) -> Arc<RuntimeEnv> {
        let ctx = QueryRuntimeContext::new(options, memory_pool_size);
        let builder = DefaultQueryRuntimeProvider::runtime_env_builder(ctx);
        DefaultQueryRuntimeProvider
            .build_runtime_env(ctx, builder)
            .expect("Failed to build RuntimeEnv")
    }

    #[test]
    fn test_build_runtime_env_custom_mode_with_path() {
        // Use a temp directory managed manually so we don't need the `tempfile` crate.
        let spill_dir = std::env::temp_dir().join(format!("df_spill_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&spill_dir);
        let opts = QueryOptions {
            experimental_spill_mode: QuerySpillMode::Custom,
            experimental_spill_path: Some(spill_dir.clone()),
            experimental_spill_max_temp_directory_size: ReadableSize::gb(1),
            ..Default::default()
        };
        let env = build_runtime_env(&opts, 0);

        assert!(env.disk_manager.tmp_files_enabled());
        let tmp_file = env.disk_manager.create_tmp_file("test spill");
        assert!(tmp_file.is_ok());
        assert!(spill_dir.exists());

        let _ = std::fs::remove_dir_all(&spill_dir);
    }

    #[test]
    fn test_build_runtime_env_disabled_mode() {
        let opts = QueryOptions {
            experimental_spill_mode: QuerySpillMode::Disabled,
            ..Default::default()
        };
        let env = build_runtime_env(&opts, 0);

        assert!(!env.disk_manager.tmp_files_enabled());
        let result = env.disk_manager.create_tmp_file("test spill");
        assert!(result.is_err());
        if let Err(error) = result {
            assert!(format!("{error}").contains("DiskManager is disabled"));
        }
    }

    // These tests read and move the process-wide pool gauges, as do tests outside this module,
    // so they rely on `cargo nextest` running each test in its own process.

    #[test]
    fn test_metrics_memory_pool_does_not_refuse_or_record_zero_bytes() {
        let baseline = QUERY_MEMORY_POOL_USAGE_BYTES.get();
        let metrics_pool = Arc::new(MetricsMemoryPool::new(100, QueryMemoryPoolPolicy::Greedy));
        let pool: Arc<dyn MemoryPool> = metrics_pool.clone();
        let reservation = MemoryConsumer::new("zero").register(&pool);
        // `MemoryPool::grow` is the infallible path and always grants, so a pool can hold more than
        // its limit. A request for nothing must not turn that into a refusal.
        reservation.grow(120);
        assert_eq!(pool.reserved(), 120);
        assert_eq!(
            QUERY_MEMORY_POOL_USAGE_BYTES.get(),
            baseline + 120,
            "the granted 120 bytes are published"
        );
        let exported = prometheus::gather()
            .iter()
            .find(|family| family.name() == "greptime_query_memory_pool_usage_bytes")
            .map(|family| family.get_metric()[0].get_gauge().value());
        assert_eq!(exported, Some((baseline + 120) as f64));

        reservation.try_grow(0).expect("a no-op reserves nothing");
        reservation
            .try_shrink(0)
            .expect("a no-op gives back nothing");
        reservation
            .try_resize(120)
            .expect("the figure does not move");
        assert_eq!(pool.reserved(), 120);
        assert_eq!(
            QUERY_MEMORY_POOL_USAGE_BYTES.get(),
            baseline + 120,
            "a zero-byte call leaves the gauge where it was"
        );

        // The pool still refuses what would not fit, and still counts the refusal.
        let rejected = QUERY_MEMORY_POOL_REJECTED_TOTAL.get();
        let error = reservation
            .try_grow(1)
            .expect_err("a real request is still refused");
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "{error:?}"
        );
        assert!(QUERY_MEMORY_POOL_REJECTED_TOTAL.get() > rejected);
        assert_eq!(pool.reserved(), 120);
        assert_eq!(
            QUERY_MEMORY_POOL_USAGE_BYTES.get(),
            baseline + 120,
            "a refusal does not move the gauge"
        );

        drop(reservation);
        assert_eq!(
            QUERY_MEMORY_POOL_USAGE_BYTES.get(),
            baseline,
            "draining the reservation returns the gauge"
        );
    }

    #[test]
    fn test_metrics_memory_pool_moves_the_gauge_by_the_granted_delta() {
        let baseline = QUERY_MEMORY_POOL_USAGE_BYTES.get();
        let metrics_pool = Arc::new(MetricsMemoryPool::new(1000, QueryMemoryPoolPolicy::Greedy));
        let pool: Arc<dyn MemoryPool> = metrics_pool.clone();
        let reservation = MemoryConsumer::new("gauge").register(&pool);

        reservation.try_grow(300).unwrap();
        assert_eq!(QUERY_MEMORY_POOL_USAGE_BYTES.get(), baseline + 300);
        reservation.grow(200);
        assert_eq!(QUERY_MEMORY_POOL_USAGE_BYTES.get(), baseline + 500);
        reservation.try_shrink(100).unwrap();
        assert_eq!(QUERY_MEMORY_POOL_USAGE_BYTES.get(), baseline + 400);
        // `try_resize` reaches the pool as a growth or a release of the difference, so the gauge
        // follows it in both directions.
        reservation.try_resize(700).unwrap();
        assert_eq!(QUERY_MEMORY_POOL_USAGE_BYTES.get(), baseline + 700);
        reservation.try_resize(150).unwrap();
        assert_eq!(QUERY_MEMORY_POOL_USAGE_BYTES.get(), baseline + 150);
        reservation.try_shrink(150).unwrap();
        assert_eq!(pool.reserved(), 0);
        assert_eq!(QUERY_MEMORY_POOL_USAGE_BYTES.get(), baseline);
    }

    #[test]
    fn test_metrics_memory_pool_gauge_survives_concurrent_reservations() {
        let baseline = QUERY_MEMORY_POOL_USAGE_BYTES.get();
        let pool: Arc<dyn MemoryPool> = Arc::new(MetricsMemoryPool::new(
            1 << 20,
            QueryMemoryPoolPolicy::Greedy,
        ));
        let threads: Vec<_> = (0..4)
            .map(|worker| {
                let pool = Arc::clone(&pool);
                std::thread::spawn(move || {
                    let reservation =
                        MemoryConsumer::new(format!("gauge-{worker}")).register(&pool);
                    for _ in 0..50 {
                        reservation.try_grow(64).unwrap();
                        reservation.try_shrink(64).unwrap();
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(pool.reserved(), 0);
        assert_eq!(
            QUERY_MEMORY_POOL_USAGE_BYTES.get(),
            baseline,
            "concurrent grow/shrink pairs cancel out in the gauge"
        );
    }

    #[test]
    fn test_metrics_memory_pool_policy_differs_with_multiple_spillable_consumers() {
        for (policy, greedy) in [
            (QueryMemoryPoolPolicy::Greedy, true),
            (QueryMemoryPoolPolicy::Fair, false),
        ] {
            let pool: Arc<dyn MemoryPool> = Arc::new(MetricsMemoryPool::new(100, policy));
            let first = MemoryConsumer::new("first")
                .with_can_spill(true)
                .register(&pool);
            let second = MemoryConsumer::new("second")
                .with_can_spill(true)
                .register(&pool);

            let first_result = first.try_grow(75);
            assert_eq!(first_result.is_ok(), greedy);
            if greedy {
                assert!(second.try_grow(26).is_err());
            } else {
                first.try_grow(50).unwrap();
                second.try_grow(50).unwrap();
            }
        }
    }

    /// Builds a runtime with custom spill configuration and a bounded memory
    /// pool, then runs sort queries that probe spill-to-disk behaviour:
    ///
    /// - A pool large enough for merge chunks but still much smaller
    ///   than the total data.  Executes the physical plan directly so we can
    ///   walk the plan tree afterwards and sum `spill_count` / `spilled_rows` /
    ///   `spilled_bytes` on `SortExec` nodes.  All three must be > 0.
    #[tokio::test]
    async fn test_sort_spill_smoke_with_custom_runtime() {
        use arrow::array::Int32Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use datafusion::datasource::MemTable;
        use datafusion::physical_plan::collect as df_collect;

        let spill_dir =
            std::env::temp_dir().join(format!("greptime_spill_smoke_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&spill_dir);

        let opts = QueryOptions {
            experimental_spill_mode: QuerySpillMode::Custom,
            experimental_spill_path: Some(spill_dir.clone()),
            experimental_spill_max_temp_directory_size: ReadableSize::gb(1),
            experimental_memory_pool_policy: QueryMemoryPoolPolicy::Greedy,
            ..Default::default()
        };

        let session_config = SessionConfig::new()
            .with_target_partitions(1)
            .with_sort_in_place_threshold_bytes(0)
            .with_sort_spill_reservation_bytes(64 * 1024);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Int32, false),
        ]));
        let n_rows: i32 = 200_000;
        let batch_size: i32 = 5_000;
        let partitions = 1usize;

        let mut table_partitions: Vec<Vec<RecordBatch>> = Vec::with_capacity(partitions);
        for _ in 0..partitions {
            let mut batches = Vec::new();
            let mut row_offset: i32 = 0;
            while row_offset < n_rows {
                let chunk_end = (row_offset + batch_size).min(n_rows);
                let chunk_len = (chunk_end - row_offset) as usize;
                let mut id_builder = Int32Array::builder(chunk_len);
                let mut val_builder = Int32Array::builder(chunk_len);
                for i in row_offset..chunk_end {
                    id_builder.append_value(i);
                    val_builder.append_value(n_rows - 1 - i);
                }
                batches.push(
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![
                            Arc::new(id_builder.finish()),
                            Arc::new(val_builder.finish()),
                        ],
                    )
                    .unwrap(),
                );
                row_offset = chunk_end;
            }
            table_partitions.push(batches);
        }

        fn build_ctx(
            session_config: &SessionConfig,
            runtime: &Arc<RuntimeEnv>,
            schema: &Arc<Schema>,
            partitions: &[Vec<RecordBatch>],
        ) -> SessionContext {
            let session_state = SessionStateBuilder::new()
                .with_config(session_config.clone())
                .with_runtime_env(Arc::clone(runtime))
                .with_default_features()
                .build();
            let ctx = SessionContext::new_with_state(session_state);
            let table = MemTable::try_new(Arc::clone(schema), partitions.to_vec()).unwrap();
            ctx.register_table("t", Arc::new(table)).unwrap();
            ctx
        }

        {
            let mem_limit: usize = 512 * 1024; // 512 KB pool, 64 KB reserved for merge

            let runtime = build_runtime_env(&opts, mem_limit);
            assert_eq!(runtime.memory_pool.reserved(), 0);
            let ctx = build_ctx(&session_config, &runtime, &schema, &table_partitions);

            let df = ctx
                .sql("SELECT val FROM t ORDER BY val ASC")
                .await
                .expect("planning ORDER BY");
            let plan = df
                .create_physical_plan()
                .await
                .expect("creating physical plan");
            let task_ctx = ctx.task_ctx();

            let batches = df_collect(Arc::clone(&plan), task_ctx)
                .await
                .expect("executing ORDER BY");

            let (spill_count, spilled_rows, spilled_bytes) = sum_sort_spill_metrics(&plan);
            assert!(
                spill_count > 0,
                "expected SortExec spill_count > 0 (pool={} KB, reservation=64 KB), got 0",
                mem_limit / 1024,
            );
            assert!(
                spilled_rows > 0,
                "expected SortExec spilled_rows > 0, got 0 \
                 (spill_count={spill_count}, spilled_bytes={spilled_bytes})",
            );
            assert!(
                spilled_bytes > 0,
                "expected SortExec spilled_bytes > 0, got 0 \
                 (spill_count={spill_count}, spilled_rows={spilled_rows})",
            );

            let vals: Vec<i32> = batches
                .iter()
                .flat_map(|b| {
                    let col = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                    (0..b.num_rows()).map(move |i| col.value(i))
                })
                .collect();
            assert_eq!(vals.len(), n_rows as usize);
            for w in vals.windows(2) {
                assert!(w[0] <= w[1], "sort order violation: {} > {}", w[0], w[1]);
            }

            assert!(
                std::fs::read_dir(&spill_dir)
                    .ok()
                    .map(|mut entries| entries.any(|e| {
                        e.as_ref()
                            .map(|de| de.file_name().to_string_lossy().starts_with("datafusion-"))
                            .unwrap_or(false)
                    }))
                    .unwrap_or(false),
                "Expected 'datafusion-*' directory in spill path {:?} \
                 (DiskManager should create it on build).",
                spill_dir,
            );

            assert_eq!(runtime.memory_pool.reserved(), 0);
        }

        let _ = std::fs::remove_dir_all(&spill_dir);
    }

    /// Walk a physical plan tree, summing spill metrics for every node whose
    /// name starts with `"SortExec"`.
    fn sum_sort_spill_metrics(plan: &Arc<dyn ExecutionPlan>) -> (usize, usize, usize) {
        let mut spill_count = 0usize;
        let mut spilled_rows = 0usize;
        let mut spilled_bytes = 0usize;

        fn walk(plan: &Arc<dyn ExecutionPlan>, sc: &mut usize, sr: &mut usize, sb: &mut usize) {
            let name = plan.name();
            if name.starts_with("SortExec")
                && let Some(m) = plan.metrics()
            {
                *sc += m.spill_count().unwrap_or(0);
                *sr += m.spilled_rows().unwrap_or(0);
                *sb += m.spilled_bytes().unwrap_or(0);
            }
            for child in plan.children() {
                walk(child, sc, sr, sb);
            }
        }

        walk(
            plan,
            &mut spill_count,
            &mut spilled_rows,
            &mut spilled_bytes,
        );
        (spill_count, spilled_rows, spilled_bytes)
    }

    fn time_ranges(rows: &[usize]) -> Vec<PartitionRange> {
        rows.iter()
            .enumerate()
            .map(|(i, &num_rows)| PartitionRange {
                start: Timestamp::new(i as i64 * 10, TimeUnit::Millisecond),
                end: Timestamp::new(i as i64 * 10 + 10, TimeUnit::Millisecond),
                num_rows,
                identifier: i,
                num_rows_unknown: false,
            })
            .collect()
    }

    #[derive(Debug)]
    struct AdaptiveTestScanner {
        name: &'static str,
        metadata: RegionMetadataRef,
        properties: ScannerProperties,
        partitions: Vec<Vec<RecordBatch>>,
    }

    impl DisplayAs for AdaptiveTestScanner {
        fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.name)
        }
    }

    impl RegionScanner for AdaptiveTestScanner {
        fn name(&self) -> &str {
            self.name
        }

        fn properties(&self) -> &ScannerProperties {
            &self.properties
        }

        fn schema(&self) -> SchemaRef {
            self.metadata.schema.clone()
        }

        fn metadata(&self) -> RegionMetadataRef {
            self.metadata.clone()
        }

        fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
            self.properties.prepare(request);
            Ok(())
        }

        fn scan_partition(
            &self,
            _ctx: &QueryScanContext,
            _metrics: &ExecutionPlanMetricsSet,
            partition: usize,
        ) -> Result<SendableRecordBatchStream, BoxedError> {
            assert!(partition < self.properties.num_partitions());
            let batches = self.partitions.get(partition).cloned().unwrap_or_default();
            Ok(RecordBatches::try_new(self.schema(), batches)
                .unwrap()
                .as_stream())
        }

        fn has_predicate_without_region(&self) -> bool {
            false
        }

        fn add_dyn_filter_to_predicate(
            &mut self,
            filters: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Vec<bool> {
            vec![false; filters.len()]
        }

        fn set_logical_region(&mut self, logical_region: bool) {
            self.properties.set_logical_region(logical_region);
        }

        fn set_query_load_region_id(&mut self, region_id: RegionId) {
            self.properties.set_query_load_region_id(region_id);
        }
    }

    fn optimize_physical_pipeline(
        session: &SessionState,
        mut plan: Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        let config = session.config().options().clone();
        for rule in session.physical_optimizers() {
            plan = rule.optimize(plan, &config).unwrap();
        }
        plan
    }

    fn filtered_scan_pipeline(
        session: &SessionState,
        ranges: Vec<PartitionRange>,
    ) -> (Vec<usize>, Vec<Partitioning>) {
        let plan = optimize_physical_pipeline(
            session,
            body_is_not_null(unassigned_log_region_scan(ranges, ScanReadPolicy::Default)),
        );
        let mut leaf_partitions = Vec::new();
        let mut repartitions = Vec::new();
        plan.apply(|node| {
            if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
                leaf_partitions.push(scan.properties().output_partitioning().partition_count());
            }
            if let Some(repartition) = node.downcast_ref::<RepartitionExec>() {
                repartitions.push(repartition.partitioning().clone());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        (leaf_partitions, repartitions)
    }

    fn adaptive_enabled(session: &SessionState) -> bool {
        session
            .config()
            .options()
            .extensions
            .get::<AdaptiveScanParallelism>()
            .is_some_and(|adaptive| adaptive.enabled)
    }

    #[test]
    fn adaptive_parallelism_keeps_known_big_and_unknown_scans_expanded() {
        let engine_state = new_query_engine_state();
        let mut session = engine_state.session_state();
        assert!(adaptive_enabled(&session));
        *session.config_mut() = session.config().clone().with_target_partitions(184);

        let unknown = vec![PartitionRange {
            start: Timestamp::new_millisecond(0),
            end: Timestamp::new_millisecond(10),
            num_rows: 0,
            identifier: 0,
            num_rows_unknown: true,
        }];
        let (leaf_partitions, repartitions) =
            filtered_scan_pipeline(&session, time_ranges(&[1_000_000]));
        assert_eq!(leaf_partitions, vec![1]);
        assert!(
            repartitions
                .iter()
                .any(|partitioning| matches!(partitioning, Partitioning::RoundRobinBatch(123))),
            "{repartitions:?}"
        );

        let (leaf_partitions, repartitions) = filtered_scan_pipeline(&session, unknown);
        assert_eq!(leaf_partitions, vec![1]);
        assert!(
            repartitions
                .iter()
                .any(|partitioning| matches!(partitioning, Partitioning::RoundRobinBatch(184))),
            "{repartitions:?}"
        );
    }

    #[test]
    fn adaptive_parallelism_collapses_many_small_disjoint_ranges() {
        let mut session = new_query_engine_state().session_state();
        assert!(adaptive_enabled(&session));
        *session.config_mut() = session.config().clone().with_target_partitions(184);

        let ranges = time_ranges(&[100; 64]);
        assert_eq!(ranges.len(), 64);
        assert!(ranges.windows(2).all(|pair| pair[0].end <= pair[1].start));
        let (leaf_partitions, repartitions) = filtered_scan_pipeline(&session, ranges);
        assert_eq!(leaf_partitions, vec![1]);
        assert!(repartitions.is_empty(), "{repartitions:?}");
    }

    #[test]
    fn adaptive_parallelism_keeps_overlapping_sst_scanner_budget_without_round_robin() {
        let mut session = new_query_engine_state().session_state();
        assert!(adaptive_enabled(&session));
        *session.config_mut() = session.config().clone().with_target_partitions(184);

        let ranges = time_ranges(&[200]);
        let scanner = Box::new(AdaptiveTestScanner {
            name: "SeqScan",
            metadata: log_region_metadata(),
            properties: ScannerProperties::new(vec![ranges.clone()], false, 200)
                .with_num_sst_files(64),
            partitions: vec![],
        });
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap());
        let plan = optimize_physical_pipeline(&session, body_is_not_null(scan));
        let text = displayable(plan.as_ref()).indent(true).to_string();
        let mut leaf_count = 0;
        let mut round_robin = false;
        plan.apply(|node| {
            if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
                leaf_count += 1;
                assert!(scan.is_partition_set(), "{text}");
                assert_eq!(scan.num_sst_files(), 64, "{text}");
                assert_eq!(scan.get_partition_ranges(), ranges, "{text}");
                assert_eq!(scan.scanner_target_partitions(), 64, "{text}");
                assert_eq!(
                    scan.properties().output_partitioning().partition_count(),
                    1,
                    "{text}"
                );
            }
            if let Some(repartition) = node.downcast_ref::<RepartitionExec>() {
                round_robin |=
                    matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(leaf_count, 1, "{text}");
        assert!(!round_robin, "{text}");
    }

    #[tokio::test]
    async fn adaptive_ordered_filtered_series_scan_preserves_merge() {
        let mut session = new_query_engine_state().session_state();
        assert!(adaptive_enabled(&session));
        *session.config_mut() = session.config().clone().with_target_partitions(184);

        let metadata = mock_table_provider(RegionId::new(1, 1)).region_metadata();
        let make_batch = |keys: Vec<Option<&str>>, times: Vec<i64>, values: Vec<f64>| {
            let columns: Vec<VectorRef> = vec![
                Arc::new(StringVector::from(keys)),
                Arc::new(TimestampMillisecondVector::from_vec(times)),
                Arc::new(Float64Vector::from_vec(values)),
            ];
            RecordBatch::new(metadata.schema.clone(), columns).unwrap()
        };
        let partitions = vec![
            vec![make_batch(
                vec![Some("a"), Some("a"), Some("c"), Some("c"), Some("e")],
                vec![1, 4, 1, 3, 2],
                vec![1.0, 2.0, 3.0, 4.0, 5.0],
            )],
            vec![make_batch(
                vec![Some("b"), Some("b"), Some("d"), Some("d")],
                vec![2, 3, 1, 4],
                vec![6.0, 0.0, 8.0, 9.0],
            )],
        ];
        let ranges = time_ranges(&[9]);
        let scanner = Box::new(AdaptiveTestScanner {
            name: "SeriesScan",
            metadata,
            properties: ScannerProperties::new(vec![ranges.clone()], false, 9)
                .with_num_sst_files(1),
            partitions,
        });
        let request = ScanRequest {
            distribution: Some(TimeSeriesDistribution::PerSeries),
            ..Default::default()
        };
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(RegionScanExec::new(scanner, request, None).unwrap());
        let options = SortOptions {
            descending: false,
            nulls_first: true,
        };
        let ordering = LexOrdering::new(vec![
            PhysicalSortExpr::new(Arc::new(PhysicalColumn::new("k0", 0)), options),
            PhysicalSortExpr::new(Arc::new(PhysicalColumn::new("ts", 1)), options),
        ])
        .unwrap();
        assert!(
            scan.properties()
                .equivalence_properties()
                .ordering_satisfy(ordering.clone())
                .unwrap()
        );
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(PhysicalColumn::new("v0", 2)),
            Operator::Gt,
            lit(2.0_f64),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, scan).unwrap());
        let plan: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(ordering.clone(), filter));
        let plan = optimize_physical_pipeline(&session, plan);
        let text = displayable(plan.as_ref()).indent(true).to_string();
        let mut leaf_count = 0;
        let mut merge_count = 0;
        let mut filter_count = 0;
        let mut sort_count = 0;
        let mut round_robin = false;
        plan.apply(|node| {
            if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
                leaf_count += 1;
                assert!(scan.is_partition_set(), "{text}");
                assert_eq!(scan.scanner_type(), "SeriesScan", "{text}");
                assert_eq!(
                    scan.distribution(),
                    Some(TimeSeriesDistribution::PerSeries),
                    "{text}"
                );
                assert_eq!(scan.num_sst_files(), 1, "{text}");
                assert_eq!(scan.get_partition_ranges(), ranges, "{text}");
                assert_eq!(scan.scanner_target_partitions(), 2, "{text}");
                assert_eq!(
                    scan.properties().output_partitioning().partition_count(),
                    2,
                    "{text}"
                );
            }
            if let Some(merge) = node.downcast_ref::<SortPreservingMergeExec>() {
                merge_count += 1;
                assert_eq!(merge.expr(), &ordering, "{text}");
            }
            filter_count += usize::from(node.is::<FilterExec>());
            sort_count += usize::from(
                node.is::<SortExec>()
                    || node.is::<PartialSortExec>()
                    || node.is::<crate::part_sort::PartSortExec>()
                    || node.is::<crate::window_sort::WindowedSortExec>(),
            );
            if let Some(repartition) = node.downcast_ref::<RepartitionExec>() {
                round_robin |=
                    matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(leaf_count, 1, "{text}");
        assert_eq!(merge_count, 1, "{text}");
        assert_eq!(filter_count, 1, "{text}");
        assert_eq!(sort_count, 0, "{text}");
        assert!(!round_robin, "{text}");
        assert_eq!(
            plan.properties().output_partitioning().partition_count(),
            1,
            "{text}"
        );
        assert!(
            plan.properties()
                .equivalence_properties()
                .ordering_satisfy(ordering)
                .unwrap(),
            "{text}"
        );

        let batches = collect(plan, session.task_ctx()).await.unwrap();
        let mut rows = Vec::new();
        for batch in &batches {
            let keys = batch.column(0).as_string::<i32>();
            let times = batch.column(1).as_primitive::<TimestampMillisecondType>();
            let values = batch
                .column(2)
                .as_primitive::<datatypes::arrow::datatypes::Float64Type>();
            for row in 0..batch.num_rows() {
                rows.push((
                    keys.value(row).to_string(),
                    times.value(row),
                    values.value(row),
                ));
            }
        }
        assert_eq!(
            rows,
            vec![
                ("b".to_string(), 2, 6.0),
                ("c".to_string(), 1, 3.0),
                ("c".to_string(), 3, 4.0),
                ("d".to_string(), 1, 8.0),
                ("d".to_string(), 4, 9.0),
                ("e".to_string(), 2, 5.0),
            ],
            "{text}"
        );
    }

    #[test]
    fn explicit_parallelism_hint_disables_adaptive_scan_parallelism() {
        let engine_state = new_query_engine_state();
        let mut session = engine_state.session_state();
        let mut query_ctx = (*QueryContext::arc()).clone();
        query_ctx.set_extension("query.parallelism", "8");
        engine_state
            .apply_query_options(&mut session, Arc::new(query_ctx))
            .unwrap();
        assert_eq!(session.config().target_partitions(), 8);
        assert!(!adaptive_enabled(&session));
        let (leaf_partitions, repartitions) = filtered_scan_pipeline(&session, time_ranges(&[100]));
        assert_eq!(leaf_partitions, vec![1]);
        assert!(
            repartitions
                .iter()
                .any(|partitioning| matches!(partitioning, Partitioning::RoundRobinBatch(8))),
            "{repartitions:?}"
        );
    }
}
